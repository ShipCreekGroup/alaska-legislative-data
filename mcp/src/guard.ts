// D1 has no read-only mode, so run_sql only accepts one read-only query. This
// deliberately doesn't parse SQL. Two things keep the database safe:
//
// 1. One statement. D1 runs every statement in a query, not just the first, so
//    any `;` (other than trailing ones) is refused, even inside a string. So are
//    `/*` comments, which could hide the end of the query, and control characters.
// 2. The query runs as a subquery, `SELECT * FROM (\n<query>\n) LIMIT n` (see
//    query.ts). SQLite's grammar only allows a SELECT there, and a SELECT can't
//    write.
//
// The check on the first word only gives a clearer error than SQLite would.

export type GuardResult = { ok: true; sql: string } | { ok: false; error: string };

const FIRST_WORDS = ['SELECT', 'WITH', 'VALUES'];

export function checkSql(sql: string): GuardResult {
  const body = sql.replace(/[\s;]+$/, '');
  if (!body.trim()) return { ok: false, error: 'The query is empty.' };
  if (body.includes(';')) {
    return {
      ok: false,
      error: 'Send one statement, with no semicolons. To match a semicolon in text, use char(59).',
    };
  }
  if (body.includes('/*')) return { ok: false, error: 'Use -- comments, not /* */.' };
  // eslint-disable-next-line no-control-regex
  if (/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/.test(body)) {
    return { ok: false, error: 'The query contains control characters.' };
  }
  const first = /^\s*(?:--[^\n]*\n\s*)*([A-Za-z]+)/.exec(body)?.[1]?.toUpperCase();
  if (!first || !FIRST_WORDS.includes(first)) {
    return {
      ok: false,
      error: 'Only read-only queries are allowed: start with SELECT, WITH or VALUES. The database is read-only.',
    };
  }
  return { ok: true, sql: body };
}
