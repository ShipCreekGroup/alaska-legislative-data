// Runs one checked query against D1 and shapes the result for an AI client:
// at most MAX_ROWS rows and about MAX_BYTES of JSON.
import { checkSql } from './guard.ts';

export const MAX_ROWS = 500;
export const MAX_BYTES = 1_000_000;
/** When even one row is over MAX_BYTES, its strings are cut to this many characters. */
const MAX_CELL_CHARS = 100_000;

export type Param = string | number | boolean | null;

/** The parts of a D1 binding this uses (D1Database in @cloudflare/workers-types). */
export interface D1Like {
  prepare(sql: string): D1StatementLike;
}
export interface D1StatementLike {
  bind(...values: unknown[]): D1StatementLike;
  raw<T = unknown[]>(options: { columnNames: true }): Promise<[string[], ...T[]]>;
  first<T = Record<string, unknown>>(): Promise<T | null>;
}

export interface QueryResult {
  columns: string[];
  rows: unknown[][];
  rowCount: number;
  truncated: boolean;
  /** Rows the query would have returned, when it was truncated. */
  totalRows?: number;
  note?: string;
}

export type QueryOutcome = { ok: true; result: QueryResult } | { ok: false; error: string };

export async function runQuery(db: D1Like, sql: string, params: Param[] = []): Promise<QueryOutcome> {
  const checked = checkSql(sql);
  if (!checked.ok) return checked;
  // The newline keeps a trailing -- comment from swallowing the closing parenthesis.
  const wrapped = `SELECT * FROM (\n${checked.sql}\n) LIMIT ${MAX_ROWS + 1}`;
  let raw: unknown[][];
  try {
    raw = await db
      .prepare(wrapped)
      .bind(...params)
      .raw({ columnNames: true });
  } catch (e) {
    return { ok: false, error: cleanError(e) };
  }
  const columns = (raw[0] ?? []) as string[];
  let rows = raw.slice(1);
  const notes: string[] = [];
  let truncated = false;
  let totalRows: number | undefined;

  if (rows.length > MAX_ROWS) {
    rows = rows.slice(0, MAX_ROWS);
    truncated = true;
    try {
      const counted = await db
        .prepare(`SELECT count(*) AS n FROM (\n${checked.sql}\n)`)
        .bind(...params)
        .first<{ n: number }>();
      totalRows = counted?.n;
    } catch {
      // The count is a nicety; the rows are what matter.
    }
    notes.push(`Only the first ${MAX_ROWS} rows are shown. Aggregate, filter, or page with LIMIT and OFFSET.`);
  }

  let size = 0;
  for (let i = 0; i < rows.length; i++) {
    const rowBytes = JSON.stringify(rows[i]).length + 1;
    if (size + rowBytes <= MAX_BYTES) {
      size += rowBytes;
      continue;
    }
    if (i === 0) {
      rows[0] = rows[0]!.map((v) =>
        typeof v === 'string' && v.length > MAX_CELL_CHARS ? v.slice(0, MAX_CELL_CHARS) + ' …[cut]' : v,
      );
      notes.push(`Long text was cut to ${MAX_CELL_CHARS} characters. Use substr() to read the rest in pieces.`);
      rows = rows.slice(0, 1);
    } else {
      rows = rows.slice(0, i);
      notes.push(`Only ${i} rows fit in the 1 MB response limit. Select fewer columns, or use substr() on long text.`);
    }
    totalRows ??= truncated ? undefined : raw.length - 1;
    truncated = true;
    break;
  }

  const result: QueryResult = { columns, rows, rowCount: rows.length, truncated };
  if (totalRows !== undefined) result.totalRows = totalRows;
  if (notes.length) result.note = notes.join(' ');
  return { ok: true, result };
}

function cleanError(e: unknown): string {
  const msg = e instanceof Error ? e.message : String(e);
  // D1 errors read like "D1_ERROR: no such column: x: SQLITE_ERROR".
  const clean = msg.replace(/^D1_ERROR:\s*/, '').replace(/:\s*SQLITE_[A-Z_]+$/, '');
  // A write inside the subquery wrapper fails as a syntax error.
  return /syntax error/.test(clean) ? `${clean}. Only one read-only SELECT query is allowed.` : clean;
}
