// `akleg d1-sql`: turn the history CSVs written by `akleg build` into one SQL
// file for `wrangler d1 execute --remote --file`, which replaces every table in
// the D1 database the MCP server reads (see mcp/).
//
// D1 rejects any statement over 100 KB, including in imports, so rows are
// batched into INSERTs under MAX_STATEMENT_BYTES, and a bill text too long for
// one statement is inserted empty and then appended to in chunks. The file has
// no BEGIN/COMMIT, which D1 imports also reject.
import { createWriteStream } from 'node:fs';
import { join } from 'node:path';
import { readCsv, type Row } from './csv.ts';
import {
  D1_TABLES,
  FTS_TABLE,
  SUBJECTS_TABLE,
  sqliteType,
  viewName,
  type D1Column,
  type D1Table,
} from './d1-schema.ts';

export const MAX_STATEMENT_BYTES = 90_000;
/** Current bill versions indexed per FTS insert, so each statement stays well inside D1's 30 s limit. */
const FTS_BATCH_ROWS = 200;

/** A SQL string literal. NUL characters are dropped; SQLite text can't hold them reliably. */
export function sqlString(s: string): string {
  return `'${s.replace(/\0/g, '').replace(/'/g, "''")}'`;
}

function literal(col: D1Column, v: string | null): string {
  if (v === null) return 'NULL';
  switch (col.type) {
    case 'INTEGER':
      if (!/^-?\d+$/.test(v)) throw new Error(`${col.name}: not an integer: ${JSON.stringify(v)}`);
      return v;
    case 'BOOLEAN':
      if (v === 'true') return '1';
      if (v === 'false') return '0';
      throw new Error(`${col.name}: not a boolean: ${JSON.stringify(v)}`);
    case 'SUBJECTS': {
      // Written as '[A, B]'; no subject contains ', ' (see build-duckdb.sql).
      const inner = v.replace(/^\[/, '').replace(/\]$/, '');
      return sqlString(JSON.stringify(inner === '' ? [] : inner.split(', ')));
    }
    default:
      return sqlString(v);
  }
}

const bytes = (s: string) => Buffer.byteLength(s, 'utf8');

/** Split a string into pieces whose SQL literals each fit in `max` bytes. */
export function chunkForSql(s: string, max: number): string[] {
  const out: string[] = [];
  let i = 0;
  while (i < s.length) {
    let n = Math.min(s.length - i, Math.floor(max / 4));
    let piece = s.slice(i, i + n);
    while (bytes(sqlString(piece)) > max && n > 1) {
      n = Math.floor(n / 2);
      piece = s.slice(i, i + n);
    }
    // Don't split a surrogate pair.
    if (n > 1 && i + n < s.length && /[\uD800-\uDBFF]/.test(s[i + n - 1]!)) piece = s.slice(i, i + --n);
    out.push(piece);
    i += n;
  }
  return out;
}

export interface D1SqlSummary {
  rows: Record<string, number>;
  statements: number;
  bytes: number;
}

/** Every statement that rebuilds the database from the CSVs in `dir`, in order. */
export async function* d1Statements(dir: string, rows: Record<string, number> = {}): AsyncGenerator<string> {
  yield `DROP TABLE IF EXISTS ${FTS_TABLE}`;
  yield `DROP TABLE IF EXISTS ${SUBJECTS_TABLE}`;
  for (const t of D1_TABLES) {
    yield `DROP VIEW IF EXISTS ${viewName(t)}`;
    yield `DROP TABLE IF EXISTS ${t.name}`;
  }
  for (const t of D1_TABLES) {
    const cols = t.columns.map((col) => `${col.name} ${sqliteType(col.type)}${col.notNull ? ' NOT NULL' : ''}`);
    yield `CREATE TABLE ${t.name} (${cols.join(', ')})`;
    rows[t.name] = 0;
    for await (const stmt of insertStatements(t, readCsv(join(dir, t.csv)), () => rows[t.name]!++)) yield stmt;
    for (const col of t.indexes) yield `CREATE INDEX ${t.name}_${col} ON ${t.name} (${col})`;
    const cols2 = t.columns.filter((col) => col.name !== 'ValidFrom' && col.name !== 'ValidTo').map((col) => col.name);
    yield `CREATE VIEW ${viewName(t)} AS SELECT ${cols2.join(', ')} FROM ${t.name} WHERE ValidTo IS NULL`;
  }

  yield `CREATE TABLE ${SUBJECTS_TABLE} AS SELECT b.BillId AS BillId, j.value AS Subject FROM bills_history b, json_each(b.BillSubjects) j WHERE b.ValidTo IS NULL`;
  yield `CREATE INDEX ${SUBJECTS_TABLE}_BillId ON ${SUBJECTS_TABLE} (BillId)`;
  yield `CREATE INDEX ${SUBJECTS_TABLE}_Subject ON ${SUBJECTS_TABLE} (Subject)`;

  yield `CREATE VIRTUAL TABLE ${FTS_TABLE} USING fts5(BillVersionId UNINDEXED, BillVersionTitle, BillVersionFullText)`;
  const n = rows['billVersions_history'] ?? 0;
  for (let lo = 1; lo <= n; lo += FTS_BATCH_ROWS) {
    yield `INSERT INTO ${FTS_TABLE} (BillVersionId, BillVersionTitle, BillVersionFullText) SELECT BillVersionId, BillVersionTitle, BillVersionFullText FROM billVersions_history WHERE ValidTo IS NULL AND rowid BETWEEN ${lo} AND ${lo + FTS_BATCH_ROWS - 1}`;
  }
}

/**
 * Multi-row INSERTs under MAX_STATEMENT_BYTES. Rows get explicit rowids
 * (1, 2, ...) so a long value can be appended to by rowid, and so the FTS
 * index can be filled in ranges.
 */
async function* insertStatements(t: D1Table, source: AsyncIterable<Row>, count: () => number): AsyncGenerator<string> {
  const head = `INSERT INTO ${t.name} (rowid, ${t.columns.map((col) => col.name).join(', ')}) VALUES `;
  let batch: string[] = [];
  let size = bytes(head);
  const flush = function* () {
    if (batch.length) yield head + batch.join(',');
    batch = [];
    size = bytes(head);
  };
  for await (const row of source) {
    const rowid = count() + 1;
    const values = t.columns.map((col) => literal(col, row[col.name] ?? null));
    const tuple = `(${rowid}, ${values.join(', ')})`;
    const tupleBytes = bytes(tuple) + 1;
    if (bytes(head) + tupleBytes <= MAX_STATEMENT_BYTES) {
      if (size + tupleBytes > MAX_STATEMENT_BYTES) yield* flush();
      batch.push(tuple);
      size += tupleBytes;
      continue;
    }
    // Too long for one statement: insert the long text columns empty, then append.
    yield* flush();
    const long = t.columns.filter((col, i) => col.type === 'TEXT' && bytes(values[i]!) > 1000);
    const first = t.columns.map((col, i) => (long.includes(col) ? "''" : values[i]!));
    yield `${head}(${rowid}, ${first.join(', ')})`;
    for (const col of long) {
      const prefix = `UPDATE ${t.name} SET ${col.name} = ${col.name} || `;
      const suffix = ` WHERE rowid = ${rowid}`;
      for (const piece of chunkForSql(row[col.name]!, MAX_STATEMENT_BYTES - bytes(prefix + suffix))) {
        yield prefix + sqlString(piece) + suffix;
      }
    }
  }
  yield* flush();
}

/** Write the statements to `out`, one per line-terminated `;`. */
export async function writeD1Sql(dir: string, out: string): Promise<D1SqlSummary> {
  const rows: Record<string, number> = {};
  const stream = createWriteStream(out, { encoding: 'utf8' });
  let statements = 0;
  let total = 0;
  for await (const stmt of d1Statements(dir, rows)) {
    const line = stmt + ';\n';
    statements++;
    total += bytes(line);
    if (!stream.write(line)) await new Promise<void>((r) => stream.once('drain', () => r()));
  }
  await new Promise<void>((resolve, reject) => stream.end((err?: Error | null) => (err ? reject(err) : resolve())));
  return { rows, statements, bytes: total };
}
