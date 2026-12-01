// The D1 loader: the SQL from `akleg d1-sql` rebuilds every table exactly,
// with every statement under D1's 100 KB limit.
import assert from 'node:assert/strict';
import { cpSync, mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';
import type { DatabaseSync } from 'node:sqlite';
import { CsvWriter, readCsvAll } from '../src/build/csv.ts';
import { chunkForSql, MAX_STATEMENT_BYTES, sqlString, writeD1Sql } from '../src/build/d1.ts';
import { D1_TABLES } from '../src/build/d1-schema.ts';
import { FIXTURE_EXPORT, loadSqlite } from './d1-helpers.ts';

const count = (db: DatabaseSync, sql: string) => (db.prepare(sql).get() as { n: number }).n;

describe('d1 loader', () => {
  it('loads every row of every table, with no statement over the limit', async () => {
    const { db, statements } = await loadSqlite(FIXTURE_EXPORT);
    for (const t of D1_TABLES) {
      const csvRows = (await readCsvAll(join(FIXTURE_EXPORT, t.csv))).length;
      assert.ok(csvRows > 0, t.csv);
      assert.equal(count(db, `SELECT count(*) AS n FROM ${t.name}`), csvRows, t.name);
    }
    for (const s of statements) assert.ok(Buffer.byteLength(s) <= MAX_STATEMENT_BYTES);
    assert.ok(!statements.some((s) => /^\s*(BEGIN|COMMIT)\b/i.test(s)));
  });

  it('converts types: booleans, subjects, NULLs', async () => {
    const { db } = await loadSqlite(FIXTURE_EXPORT);
    const bill = db.prepare("SELECT * FROM bills WHERE BillId = 'bil_34th_HB0016'").get() as Record<string, unknown>;
    assert.equal(bill.LegislatureNumber, 34);
    assert.ok(Array.isArray(JSON.parse(bill.BillSubjects as string)));
    assert.ok(bill.BillVetoed === 0 || bill.BillVetoed === 1 || bill.BillVetoed === null);
    const subjects = count(db, "SELECT count(*) AS n FROM billSubjects WHERE BillId = 'bil_34th_HB0016'");
    assert.equal(subjects, JSON.parse(bill.BillSubjects as string).length);
    const ids = db.prepare('SELECT BillVersionId FROM billVersions_fts').all();
    assert.equal(ids.length, count(db, 'SELECT count(*) AS n FROM billVersions'));
  });

  it('splits text too long for one statement and rebuilds it exactly', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'akleg-d1-'));
    cpSync(FIXTURE_EXPORT, dir, { recursive: true });
    const versions = await readCsvAll(join(dir, 'bill_versions_history.csv'));
    const long = "Section 1. It's “quoted” — ünïcödé 🦀 text;\n".repeat(6000); // ~300 KB
    versions.push({ ...versions[0]!, BillVersionId: 'ver_34th_HB0016_ZZ', BillVersionFullText: long, ValidTo: null });
    const table = D1_TABLES.find((t) => t.name === 'billVersions_history')!;
    const w = new CsvWriter(
      join(dir, 'bill_versions_history.csv'),
      table.columns.map((c) => c.name),
    );
    for (const v of versions) await w.write(v);
    await w.close();

    const { db, statements } = await loadSqlite(dir);
    for (const s of statements) assert.ok(Buffer.byteLength(s) <= MAX_STATEMENT_BYTES);
    const got = db.prepare(
      "SELECT BillVersionFullText AS t FROM billVersions WHERE BillVersionId = 'ver_34th_HB0016_ZZ'",
    );
    assert.equal((got.get() as { t: string }).t, long);
    const hits = db.prepare("SELECT BillVersionId FROM billVersions_fts WHERE billVersions_fts MATCH 'ünïcödé'").all();
    assert.deepEqual(
      hits.map((h) => h.BillVersionId),
      ['ver_34th_HB0016_ZZ'],
    );

    // The file version holds the same statements, each ending in ";\n".
    const out = join(dir, 'd1.sql');
    const summary = await writeD1Sql(dir, out);
    assert.equal(summary.statements, statements.length);
    assert.equal(readFileSync(out, 'utf8'), statements.map((s) => s + ';\n').join(''));
  });

  it('chunks strings without breaking characters', () => {
    const s = 'a🦀'.repeat(50_000);
    const pieces = chunkForSql(s, 10_000);
    assert.equal(pieces.join(''), s);
    for (const p of pieces) assert.ok(Buffer.byteLength(sqlString(p)) <= 10_000);
    assert.ok(!pieces.some((p) => /^[\uDC00-\uDFFF]/.test(p)));
  });
});
