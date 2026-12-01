// The MCP server end to end: the fixture tables are loaded into a local D1
// with `wrangler d1 execute --file` (as the nightly job does remotely), the
// Worker runs locally under wrangler, and an MCP client calls /mcp.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, it } from 'node:test';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { unstable_startWorker } from 'wrangler';
import { writeD1Sql } from '../src/build/d1.ts';
import { D1_TABLES } from '../src/build/d1-schema.ts';
import { EXAMPLES } from '../mcp/src/description.ts';
import { RATE_LIMIT_MESSAGE } from '../mcp/src/server.ts';
import { FIXTURE_EXPORT } from './d1-helpers.ts';

const CONFIG = new URL('../mcp/wrangler.toml', import.meta.url).pathname;
const WRANGLER = new URL('../node_modules/.bin/wrangler', import.meta.url).pathname;

type ToolResult = { content: Array<{ type: string; text: string }>; isError?: boolean };

describe('MCP worker', { timeout: 120_000 }, () => {
  let worker: Awaited<ReturnType<typeof unstable_startWorker>>;
  let client: Client;
  let url: URL;

  before(async () => {
    const dir = mkdtempSync(join(tmpdir(), 'akleg-mcp-'));
    const sql = join(dir, 'd1.sql');
    await writeD1Sql(FIXTURE_EXPORT, sql);
    const persist = join(dir, 'state');
    execFileSync(
      WRANGLER,
      ['d1', 'execute', 'alaska-legislature', '--local', '--persist-to', persist, '--file', sql, '--config', CONFIG],
      { stdio: 'pipe', env: { ...process.env, WRANGLER_SEND_METRICS: 'false', CI: '1' } },
    );
    worker = await unstable_startWorker({
      config: CONFIG,
      dev: { persist, server: { port: 0 }, inspector: false, logLevel: 'error' },
    });
    await worker.ready;
    url = new URL('/mcp', await worker.url);
    client = new Client({ name: 'test', version: '1.0.0' });
    await client.connect(new StreamableHTTPClientTransport(url));
  });

  after(async () => {
    await client?.close();
    await worker?.dispose();
  });

  const call = async (sql: string, params?: unknown[]) =>
    (await client.callTool({ name: 'run_sql', arguments: params ? { sql, params } : { sql } })) as ToolResult;

  it('lists describe_database and a short run_sql, both read-only', async () => {
    const { tools } = await client.listTools();
    assert.deepEqual(tools.map((t) => t.name).sort(), ['describe_database', 'run_sql']);
    for (const tool of tools) assert.equal(tool.annotations?.readOnlyHint, true, tool.name);
    // Every conversation pays for these descriptions, so keep them short.
    const runSql = tools.find((t) => t.name === 'run_sql')!;
    assert.ok(runSql.description!.length < 1200, `run_sql description is ${runSql.description!.length} characters`);
    assert.match(runSql.description!, /describe_database/);
  });

  it('describes every column of every table in the guide', async () => {
    const result = (await client.callTool({ name: 'describe_database', arguments: {} })) as ToolResult;
    const guide = result.content[0]!.text;
    for (const t of D1_TABLES) {
      for (const c of t.columns) assert.ok(guide.includes(c.name), `${t.name}.${c.name} is not in the guide`);
    }
  });

  it('points to the guide when a query names something that does not exist', async () => {
    const result = await call('SELECT Nope FROM bills');
    assert.equal(result.isError, true);
    assert.match(result.content[0]!.text, /no such column.*describe_database/);
  });

  it('runs every example in the guide', async () => {
    for (const example of EXAMPLES) {
      const result = await call(example.sql);
      assert.ok(!result.isError, `${example.title}: ${result.content[0]?.text}`);
      const parsed = JSON.parse(result.content[0]!.text);
      assert.ok(parsed.columns.length > 0, `${example.title}: no columns`);
    }
  });

  it('refuses writes and leaves the data alone', async () => {
    const refused = await call('DROP TABLE bills_history');
    assert.equal(refused.isError, true);
    assert.match(refused.content[0]!.text, /read-only/);
    // D1 runs every statement in a query, so a second one must never reach it.
    for (const sql of [
      'SELECT 1; DROP TABLE bills_history',
      'SELECT 1) ; DELETE FROM bills_history; SELECT (1',
      'WITH x AS (SELECT 1) DELETE FROM bills_history',
      "SELECT 'a'; DELETE FROM bills_history; SELECT 'b'",
      'SELECT 1 /*',
    ]) {
      assert.equal((await call(sql)).isError, true, sql);
    }
    const after = JSON.parse((await call('SELECT count(*) AS n FROM bills')).content[0]!.text);
    assert.deepEqual(after.rows, [[5]]);
  });

  it('binds params', async () => {
    const result = await call('SELECT BillId FROM bills WHERE BillNumber = ?', ['HB 16']);
    assert.deepEqual(JSON.parse(result.content[0]!.text).rows, [['bil_34th_HB0016']]);
  });

  it('serves a plain-text page at /', async () => {
    const res = await fetch(new URL('/', url));
    assert.equal(res.status, 200);
    assert.match(await res.text(), /\/mcp/);
  });

  // Last: it uses up this IP's allowance.
  it('answers with a rate-limit error after 60 queries a minute', async () => {
    let limited: ToolResult | undefined;
    for (let i = 0; i < 70 && !limited; i++) {
      const result = await call('SELECT 1');
      if (result.isError) limited = result;
    }
    assert.ok(limited, 'never rate limited');
    assert.equal(limited.content[0]!.text, RATE_LIMIT_MESSAGE);
  });
});
