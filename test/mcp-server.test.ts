// The MCP server against a real DuckDB database: the fixture CSVs
// (test/fixtures/export, a small slice of real data) are packed with
// scripts/build-duckdb.sql, as the nightly job does, and opened read-only, as
// the server's MotherDuck token is. MotherDuck itself is checked after each
// deploy and each night by scripts/mcp-live-check.ts.
import assert from 'node:assert/strict';
import { cpSync, mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, it } from 'node:test';
import { DuckDBInstance, type DuckDBConnection, type DuckDBValue } from '@duckdb/node-api';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { EXAMPLES, TOOL_DESCRIPTION } from '../mcp/src/description.ts';
import { checkSql } from '../mcp/src/guard.ts';
import { MAX_BYTES, MAX_ROWS, runQuery, type SqlClient } from '../mcp/src/query.ts';
import { handle, RATE_LIMIT_MESSAGE, type RateLimiter } from '../mcp/src/server.ts';

const FIXTURE_EXPORT = new URL('./fixtures/export/', import.meta.url).pathname;
const BUILD_SQL = new URL('../scripts/build-duckdb.sql', import.meta.url).pathname;

/** Builds ak_leg.duckdb from the fixture CSVs in a temp directory; returns its path. */
async function buildFixtureDb(): Promise<string> {
  const dir = mkdtempSync(join(tmpdir(), 'akleg-mcp-'));
  cpSync(FIXTURE_EXPORT, dir, { recursive: true });
  process.chdir(dir); // build-duckdb.sql reads and writes files relative to the working directory
  const path = join(dir, 'ak_leg.duckdb');
  const instance = await DuckDBInstance.create(path);
  const conn = await instance.connect();
  const statements = await conn.extractStatements(readFileSync(BUILD_SQL, 'utf8'));
  for (let i = 0; i < statements.count; i++) await (await statements.prepare(i)).run();
  conn.closeSync();
  instance.closeSync();
  return path;
}

function duckdbClient(conn: DuckDBConnection): SqlClient {
  return {
    async query(sql, params) {
      const reader = await conn.runAndReadAll(sql, params.length ? (params as DuckDBValue[]) : undefined);
      return { columns: reader.columnNames(), rows: reader.getRowsJson() };
    },
  };
}

type ToolResult = { content: Array<{ type: string; text: string }>; isError?: boolean };

describe('checkSql', () => {
  const ok = [
    'SELECT 1',
    'select 1;',
    'SELECT 1; -- done',
    'FROM bills LIMIT 5',
    'WITH x AS (SELECT 1 AS a) SELECT a FROM x',
    'VALUES (1), (2)',
    'DESCRIBE bills',
    'SUMMARIZE bills',
    "SELECT replace(VoteTitle, chr(10), ' ') FROM votes",
    'SELECT * REPLACE (upper(BillNumber) AS BillNumber) FROM bills',
    "SELECT 'DROP TABLE bills; DELETE' AS s",
    'SELECT "update" FROM t',
    'SELECT CASE WHEN 1 THEN 2 END',
    'SELECT 1 -- DROP TABLE bills',
    'SELECT /* insert */ 1',
    'SELECT $1, $2',
    "SELECT E'it\\'s; DROP'",
    'SELECT $$ DROP TABLE x; $$',
    "SELECT * FROM bills WHERE BillNumber IN ('HB 1', 'HB 2')",
  ];
  for (const sql of ok) it(`accepts ${JSON.stringify(sql)}`, () => assert.equal(checkSql(sql).ok, true));

  const bad = [
    '',
    ';',
    'DROP TABLE bills',
    'DELETE FROM bills',
    'INSERT INTO bills VALUES (1)',
    'INSERT OR REPLACE INTO bills VALUES (1)',
    'UPDATE bills SET BillName = 1',
    'CREATE TABLE x AS SELECT 1',
    'PRAGMA database_list',
    "ATTACH 'x.duckdb'",
    'SET threads = 1',
    'USE other_db',
    "COPY bills TO 'x.csv'",
    'INSTALL httpfs',
    'SELECT 1; DROP TABLE bills',
    'SELECT 1; SELECT 2',
    'WITH x AS (SELECT 1) DELETE FROM bills',
    'SELECT 1) ; DROP TABLE bills; SELECT (1',
    'SELECT (1',
    "SELECT 'unterminated",
    'SELECT /* unterminated',
    "SELECT E'it\\'s",
    "SELECT * FROM 'https://example.com/x.parquet'",
    "SELECT * FROM 's3://bucket/x.parquet'",
    "SELECT * FROM bills, 'https://example.com/x.csv'",
    "SELECT * FROM read_csv('x.csv')",
    "SELECT * FROM read_parquet(['a.parquet'])",
    "FROM glob('*')",
    "SELECT * FROM query('DROP TABLE bills')",
    "SELECT getenv('HOME')",
    'FROM duckdb_secrets()',
    'BEGIN',
  ];
  for (const sql of bad) it(`rejects ${JSON.stringify(sql)}`, () => assert.equal(checkSql(sql).ok, false));

  it('strips trailing semicolons and comments', () => {
    assert.deepEqual(checkSql('SELECT 1 ;; -- x'), { ok: true, sql: 'SELECT 1' });
  });
});

describe('MCP server on DuckDB', () => {
  let instance: DuckDBInstance;
  let db: SqlClient;

  before(async () => {
    instance = await DuckDBInstance.create(await buildFixtureDb(), { access_mode: 'READ_ONLY' });
    db = duckdbClient(await instance.connect());
  });
  after(() => instance?.closeSync());

  /** An MCP client whose requests go straight to the handler. */
  async function connect(limiter: RateLimiter = { limit: async () => ({ success: true }) }) {
    const client = new Client({ name: 'test', version: '1.0.0' });
    await client.connect(
      new StreamableHTTPClientTransport(new URL('http://mcp.test/mcp'), {
        fetch: (url, init) => handle(new Request(url, init), db, limiter),
      }),
    );
    const call = async (sql: string, params?: unknown[]) =>
      (await client.callTool({ name: 'run_sql', arguments: params ? { sql, params } : { sql } })) as ToolResult;
    return { client, call };
  }

  it('lists the run_sql tool as read-only', async () => {
    const { client } = await connect();
    const { tools } = await client.listTools();
    assert.deepEqual(
      tools.map((t) => t.name),
      ['run_sql'],
    );
    assert.equal(tools[0]!.annotations?.readOnlyHint, true);
    await client.close();
  });

  it('describes every column of every table', async () => {
    const { rows } = await db.query(
      "SELECT DISTINCT column_name FROM duckdb_columns() WHERE database_name = 'ak_leg' AND column_name NOT IN ('ValidFrom', 'ValidTo')",
      [],
    );
    for (const [name] of rows) assert.ok(TOOL_DESCRIPTION.includes(name as string), `${name} is not described`);
  });

  it('runs every example in the description', async () => {
    const { client, call } = await connect();
    for (const example of EXAMPLES) {
      const result = await call(example.sql);
      assert.ok(!result.isError, `${example.title}: ${result.content[0]?.text}`);
      assert.ok(JSON.parse(result.content[0]!.text).columns.length > 0, example.title);
    }
    await client.close();
  });

  it('returns rows and binds params', async () => {
    const { client, call } = await connect();
    const result = await call('SELECT BillId, BillNumber FROM bills WHERE BillNumber = $1', ['HB 16']);
    assert.deepEqual(JSON.parse(result.content[0]!.text), {
      columns: ['BillId', 'BillNumber'],
      rows: [['bil_34th_HB0016', 'HB 16']],
      rowCount: 1,
      truncated: false,
    });
    await client.close();
  });

  it('refuses writes', async () => {
    const { client, call } = await connect();
    const refused = await call('DROP TABLE bills_history');
    assert.equal(refused.isError, true);
    assert.match(refused.content[0]!.text, /read-only/);
    const count = await call('SELECT count(*) AS n FROM bills');
    assert.deepEqual(JSON.parse(count.content[0]!.text).rows, [['5']]);
    await client.close();
  });

  it('reports SQL errors', async () => {
    const out = await runQuery(db, 'SELECT nope FROM bills');
    assert.ok(!out.ok);
    assert.match(out.error, /nope/);
  });

  it(`stops at ${MAX_ROWS} rows and says how many there were`, async () => {
    const out = await runQuery(db, 'SELECT range AS i FROM range(1000)');
    assert.ok(out.ok);
    assert.equal(out.result.rowCount, MAX_ROWS);
    assert.equal(out.result.truncated, true);
    assert.equal(out.result.totalRows, 1000);
    assert.match(out.result.note!, /first 500 rows/);
  });

  it('stops at about 1 MB', async () => {
    const out = await runQuery(db, "SELECT range AS i, repeat('x', 300000) AS t FROM range(5)");
    assert.ok(out.ok);
    assert.equal(out.result.rowCount, 3);
    assert.equal(out.result.truncated, true);
    assert.equal(out.result.totalRows, 5);
    assert.ok(JSON.stringify(out.result).length < MAX_BYTES + 1000);
  });

  it('cuts a single row over 1 MB', async () => {
    const out = await runQuery(db, "SELECT repeat('x', 1200000) AS t");
    assert.ok(out.ok);
    assert.equal(out.result.rowCount, 1);
    assert.match(out.result.note!, /substr/);
    assert.ok(JSON.stringify(out.result).length < MAX_BYTES);
  });

  it('answers with a rate-limit error when the limiter says no', async () => {
    const keys: string[] = [];
    let calls = 0;
    const { client, call } = await connect({
      limit: async ({ key }) => {
        keys.push(key);
        return { success: ++calls <= 2 };
      },
    });
    assert.ok(!(await call('SELECT 1')).isError);
    assert.ok(!(await call('SELECT 1')).isError);
    const limited = await call('SELECT 1');
    assert.equal(limited.isError, true);
    assert.equal(limited.content[0]!.text, RATE_LIMIT_MESSAGE);
    assert.deepEqual(keys, ['unknown', 'unknown', 'unknown']);
    // Listing tools doesn't count.
    await client.listTools();
    assert.equal(calls, 3);
    await client.close();
  });

  it('serves a plain-text page at /', async () => {
    const res = await handle(new Request('http://mcp.test/'), db, { limit: async () => ({ success: true }) });
    assert.equal(res.status, 200);
    assert.match(await res.text(), /mcp\.test\/mcp/);
  });
});
