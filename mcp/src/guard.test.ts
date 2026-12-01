// The query check that keeps run_sql read-only. test/mcp-worker.test.ts runs
// the same attacks against the real Worker and D1.
import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { checkSql } from './guard.ts';

describe('checkSql', () => {
  const ok = [
    'SELECT 1',
    'select 1;',
    'SELECT 1 ;; \n',
    '  -- find bills\nSELECT 1',
    'WITH x AS (SELECT 1 AS a) SELECT a FROM x',
    'VALUES (1), (2)',
    "SELECT replace(VoteTitle, char(10), ' ') FROM votes",
    'SELECT "update" FROM t',
    'SELECT CASE WHEN 1 THEN 2 END',
    'SELECT 1 -- DROP TABLE bills',
    // Not a write: the subquery wrapper makes SQLite reject these (see the Worker test).
    'WITH x AS (SELECT 1) DELETE FROM bills',
    'SELECT 1) UNION SELECT (2',
  ];
  for (const sql of ok) it(`accepts ${JSON.stringify(sql)}`, () => assert.equal(checkSql(sql).ok, true));

  const bad = [
    '',
    ';',
    ' \n ',
    'DROP TABLE bills',
    'DELETE FROM bills',
    'INSERT INTO bills VALUES (1)',
    'UPDATE bills SET BillName = 1',
    'REPLACE INTO bills VALUES (1)',
    'PRAGMA table_list',
    "ATTACH 'x' AS y",
    'CREATE TABLE x (a)',
    'BEGIN',
    'VACUUM',
    '-- SELECT\nDROP TABLE bills',
    'SELECT 1; DROP TABLE bills',
    'SELECT 1; SELECT 2',
    'SELECT 1; -- done',
    'SELECT 1) ; DROP TABLE bills; SELECT (1',
    "SELECT 'a;b'",
    'SELECT "x;y" FROM t',
    'SELECT 1 /* comment */',
    'SELECT 1 /*',
    'SELECT 1\u0000; DROP TABLE bills',
    'SELECT 1\u0000',
  ];
  for (const sql of bad) it(`rejects ${JSON.stringify(sql)}`, () => assert.equal(checkSql(sql).ok, false));

  it('strips trailing semicolons and whitespace', () => {
    assert.deepEqual(checkSql('SELECT 1 ;; \n'), { ok: true, sql: 'SELECT 1' });
  });

  it('says how to match a semicolon', () => {
    const out = checkSql("SELECT * FROM members WHERE MemberFormerCodes LIKE '%;%'");
    assert.ok(!out.ok);
    assert.match(out.error, /char\(59\)/);
  });
});
