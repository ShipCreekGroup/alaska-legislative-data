// Runs one checked query and shapes the result for an AI client: at most
// MAX_ROWS rows and about MAX_BYTES of JSON.
import { checkSql } from './guard.ts';

export const MAX_ROWS = 500;
export const MAX_BYTES = 1_000_000;
/** When even one row is over MAX_BYTES, its strings are cut to this many characters. */
const MAX_CELL_CHARS = 100_000;

export type Param = string | number | boolean | null;

/** A connection that runs one query. MotherDuck in production (motherduck.ts); local DuckDB in tests. */
export interface SqlClient {
  query(sql: string, params: Param[]): Promise<{ columns: string[]; rows: unknown[][] }>;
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

export async function runQuery(client: SqlClient, sql: string, params: Param[] = []): Promise<QueryOutcome> {
  const checked = checkSql(sql);
  if (!checked.ok) return checked;
  // The newline keeps a trailing -- comment from swallowing the closing parenthesis.
  const inner = `(\n${checked.sql}\n)`;
  let columns: string[];
  let rows: unknown[][];
  try {
    ({ columns, rows } = await client.query(`SELECT * FROM ${inner} LIMIT ${MAX_ROWS + 1}`, params));
  } catch (e) {
    return { ok: false, error: e instanceof Error ? e.message : String(e) };
  }
  const notes: string[] = [];
  let truncated = false;
  let totalRows: number | undefined;

  if (rows.length > MAX_ROWS) {
    rows = rows.slice(0, MAX_ROWS);
    truncated = true;
    try {
      const counted = await client.query(`SELECT count(*) AS n FROM ${inner}`, params);
      totalRows = Number(counted.rows[0]?.[0]);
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
      rows = [
        rows[0]!.map((v) =>
          typeof v === 'string' && v.length > MAX_CELL_CHARS ? v.slice(0, MAX_CELL_CHARS) + ' …[cut]' : v,
        ),
      ];
      notes.push(`Long text was cut to ${MAX_CELL_CHARS} characters. Use substr() to read the rest in pieces.`);
    } else {
      notes.push(`Only ${i} rows fit in the 1 MB response limit. Select fewer columns, or use substr() on long text.`);
      totalRows ??= truncated ? undefined : rows.length;
      rows = rows.slice(0, i);
    }
    truncated = true;
    break;
  }

  const result: QueryResult = { columns, rows, rowCount: rows.length, truncated };
  if (totalRows !== undefined) result.totalRows = totalRows;
  if (notes.length) result.note = notes.join(' ');
  return { ok: true, result };
}
