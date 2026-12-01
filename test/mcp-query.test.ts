// run_sql's checks and limits, against SQLite standing in for D1.
import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import type { DatabaseSync, SQLInputValue } from 'node:sqlite';
import { checkSql } from '../mcp/src/guard.ts';
import { MAX_BYTES, MAX_ROWS, runQuery, type D1Like, type D1StatementLike } from '../mcp/src/query.ts';
import { FIXTURE_EXPORT, loadSqlite } from './d1-helpers.ts';

/** The slice of the D1 API that runQuery uses, on node:sqlite. */
function fakeD1(db: DatabaseSync): D1Like & { queries: string[] } {
  const queries: string[] = [];
  const statement = (sql: string, params: unknown[]): D1StatementLike => ({
    bind: (...values) => statement(sql, values),
    raw: async () => {
      queries.push(sql);
      const stmt = db.prepare(sql);
      stmt.setReturnArrays(true);
      const rows = stmt.all(...(params as SQLInputValue[])) as unknown as unknown[][];
      return [stmt.columns().map((c) => c.name), ...rows] as never;
    },
    first: async <T>() => {
      queries.push(sql);
      return (db.prepare(sql).get(...(params as SQLInputValue[])) ?? null) as T | null;
    },
  });
  return { queries, prepare: (sql) => statement(sql, []) };
}

describe('checkSql', () => {
  const ok = [
    'SELECT 1',
    'select 1;',
    'SELECT 1; -- done',
    'WITH x AS (SELECT 1 AS a) SELECT a FROM x',
    'VALUES (1), (2)',
    "SELECT replace(VoteTitle, char(10), ' ') FROM votes",
    "SELECT 'DROP TABLE bills; DELETE' AS s",
    'SELECT "update" FROM t',
    'SELECT CASE WHEN 1 THEN 2 END',
    'SELECT 1 -- DROP TABLE bills',
    'SELECT /* insert */ 1',
  ];
  for (const sql of ok) it(`accepts ${JSON.stringify(sql)}`, () => assert.equal(checkSql(sql).ok, true));

  const bad = [
    '',
    ';',
    'DROP TABLE bills',
    'DELETE FROM bills',
    'INSERT INTO bills VALUES (1)',
    'UPDATE bills SET BillName = 1',
    'REPLACE INTO bills VALUES (1)',
    'PRAGMA table_list',
    "ATTACH 'x' AS y",
    'CREATE TABLE x (a)',
    'SELECT 1; DROP TABLE bills',
    'SELECT 1; SELECT 2',
    'WITH x AS (SELECT 1) DELETE FROM bills',
    'WITH x AS (SELECT 1) REPLACE INTO bills SELECT * FROM x',
    'SELECT 1) ; DROP TABLE bills; SELECT (1',
    'SELECT (1',
    "SELECT 'unterminated",
    'SELECT /* unterminated',
    'BEGIN',
    'VACUUM',
  ];
  for (const sql of bad) it(`rejects ${JSON.stringify(sql)}`, () => assert.equal(checkSql(sql).ok, false));

  it('strips trailing semicolons and comments', () => {
    assert.deepEqual(checkSql('SELECT 1 ;; -- x'), { ok: true, sql: 'SELECT 1' });
  });
});

describe('runQuery', async () => {
  const { db } = await loadSqlite(FIXTURE_EXPORT);
  db.exec('CREATE TABLE big (i INTEGER, t TEXT)');
  const insert = db.prepare('INSERT INTO big VALUES (?, ?)');
  for (let i = 1; i <= MAX_ROWS + 100; i++) insert.run(i, i <= 5 ? 'x'.repeat(300_000) : 'y');

  it('returns columns and rows', async () => {
    const out = await runQuery(fakeD1(db), "SELECT BillId, BillNumber FROM bills WHERE BillNumber = 'HB 16'");
    assert.ok(out.ok);
    assert.deepEqual(out.result, {
      columns: ['BillId', 'BillNumber'],
      rows: [['bil_34th_HB0016', 'HB 16']],
      rowCount: 1,
      truncated: false,
    });
  });

  it('binds params', async () => {
    const out = await runQuery(fakeD1(db), 'SELECT BillId FROM bills WHERE BillNumber = ?', ['HB 16']);
    assert.ok(out.ok);
    assert.deepEqual(out.result.rows, [['bil_34th_HB0016']]);
  });

  it(`stops at ${MAX_ROWS} rows and says how many there were`, async () => {
    const d1 = fakeD1(db);
    const out = await runQuery(d1, 'SELECT i FROM big WHERE i > 5 ORDER BY i');
    assert.ok(out.ok);
    assert.equal(out.result.rowCount, MAX_ROWS);
    assert.equal(out.result.truncated, true);
    assert.equal(out.result.totalRows, MAX_ROWS + 95);
    assert.equal(out.result.rows[0]![0], 6);
    assert.match(out.result.note!, /first 500 rows/);
    assert.match(d1.queries[0]!, /LIMIT 501$/);
  });

  it('stops at about 1 MB', async () => {
    const out = await runQuery(fakeD1(db), 'SELECT * FROM big ORDER BY i');
    assert.ok(out.ok);
    assert.equal(out.result.rowCount, 3);
    assert.equal(out.result.truncated, true);
    assert.ok(JSON.stringify(out.result).length < MAX_BYTES + 1000);
  });

  it('cuts a single row over 1 MB', async () => {
    const out = await runQuery(fakeD1(db), 'SELECT t || t || t || t AS t FROM big WHERE i = 1');
    assert.ok(out.ok);
    assert.equal(out.result.rowCount, 1);
    assert.match(out.result.note!, /substr/);
    assert.ok(JSON.stringify(out.result).length < MAX_BYTES);
  });

  it('reports refused queries and SQL errors', async () => {
    const refused = await runQuery(fakeD1(db), 'DROP TABLE bills');
    assert.equal(refused.ok, false);
    const err = await runQuery(fakeD1(db), 'SELECT nope FROM bills');
    assert.ok(!err.ok);
    assert.match(err.error, /no such column: nope/);
    assert.equal(count(db), 5);
  });
});

const count = (db: DatabaseSync) => (db.prepare('SELECT count(*) AS n FROM bills').get() as { n: number }).n;
