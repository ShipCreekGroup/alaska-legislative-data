// The query check that keeps run_sql read-only. D1 runs every statement in a
// query, not just the first, so rejecting a second statement is what matters most.
import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { checkSql } from './guard.ts';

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
