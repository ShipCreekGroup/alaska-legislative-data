// A small real-data export (test/fixtures/tables) loaded into SQLite the way
// D1 loads it.
import { DatabaseSync } from 'node:sqlite';
import { d1Statements } from '../src/build/d1.ts';

export const FIXTURE_EXPORT = new URL('./fixtures/tables/', import.meta.url).pathname;

/** Loads the CSVs in `dir` into an in-memory SQLite database the way D1 would. */
export async function loadSqlite(dir: string): Promise<{ db: DatabaseSync; statements: string[] }> {
  const db = new DatabaseSync(':memory:');
  const statements: string[] = [];
  for await (const stmt of d1Statements(dir)) {
    statements.push(stmt);
    db.exec(stmt);
  }
  return { db, statements };
}
