// Checks a query before it is sent to MotherDuck. The server's MotherDuck token
// is read-only already; this check adds a second layer and turns mistakes into
// clear messages. It allows one read-only statement, and blocks reading files
// or URLs, so the server can't be used to fetch other data.
//
// The tokenizer understands strings, quoted names and comments, so keywords
// inside them don't count. The query is then run as a subquery,
// `SELECT * FROM (<query>) LIMIT n`, where DuckDB only accepts a query.

export type GuardResult = { ok: true; sql: string } | { ok: false; error: string };

interface Token {
  kind: 'word' | 'string' | 'name' | 'punct' | 'other';
  text: string;
  start: number;
}

const FIRST_WORDS = new Set(['SELECT', 'WITH', 'VALUES', 'FROM', 'TABLE', 'DESCRIBE', 'SHOW', 'SUMMARIZE']);

const FORBIDDEN = new Set([
  'INSERT',
  'UPDATE',
  'DELETE',
  'MERGE',
  'TRUNCATE',
  'REPLACE',
  'CREATE',
  'DROP',
  'ALTER',
  'ATTACH',
  'DETACH',
  'USE',
  'PRAGMA',
  'SET',
  'RESET',
  'CALL',
  'COPY',
  'EXPORT',
  'IMPORT',
  'INSTALL',
  'LOAD',
  'VACUUM',
  'ANALYZE',
  'CHECKPOINT',
  'BEGIN',
  'COMMIT',
  'ROLLBACK',
]);

/** Functions that read files, URLs or settings. */
const FORBIDDEN_FUNCTION =
  /^(read_\w+|parquet_\w+|sniff_csv|glob|query|query_table|iceberg_\w+|delta_scan|getenv|duckdb_secrets|duckdb_settings|md_\w+)$/i;
/** A string that names a file or URL, eg 's3://bucket/x.parquet'. */
const FILE_STRING = /^'(?:[a-z0-9+]+:\/\/|.*\.(?:parquet|csv|tsv|json|ndjson|jsonl|duckdb|db|xlsx|txt|gz|zst)')/i;

function tokenize(sql: string): Token[] | string {
  const tokens: Token[] = [];
  const n = sql.length;
  let i = 0;
  const quoted = (kind: Token['kind'], open: number, close: string, backslash: boolean): string | null => {
    let j = open + 1;
    for (;;) {
      if (j >= n) return `Unterminated ${kind === 'string' ? 'string' : 'quoted name'} starting at character ${i + 1}.`;
      const ch = sql[j]!;
      if (backslash && ch === '\\') j += 2;
      else if (ch === close && sql[j + 1] === close) j += 2;
      else if (ch === close) break;
      else j++;
    }
    tokens.push({ kind, text: sql.slice(i, j + 1), start: i });
    i = j + 1;
    return null;
  };
  while (i < n) {
    const ch = sql[i]!;
    let err: string | null = null;
    if (/\s/.test(ch)) {
      i++;
    } else if (sql.startsWith('--', i)) {
      const j = sql.indexOf('\n', i);
      i = j === -1 ? n : j + 1;
    } else if (sql.startsWith('/*', i)) {
      const j = sql.indexOf('*/', i + 2);
      if (j === -1) return 'Unterminated /* comment.';
      i = j + 2;
    } else if ((ch === 'e' || ch === 'E') && sql[i + 1] === "'") {
      err = quoted('string', i + 1, "'", true); // E'escape\'d'
    } else if (ch === "'") {
      err = quoted('string', i, "'", false);
    } else if (ch === '"') {
      err = quoted('name', i, '"', false);
    } else if (ch === '$' && /^\$(\w*)\$/.test(sql.slice(i))) {
      const tag = /^\$(\w*)\$/.exec(sql.slice(i))![0];
      const j = sql.indexOf(tag, i + tag.length);
      if (j === -1) return `Unterminated ${tag} string.`;
      tokens.push({ kind: 'string', text: sql.slice(i, j + tag.length), start: i });
      i = j + tag.length;
    } else if (/[A-Za-z_]/.test(ch)) {
      let j = i + 1;
      while (j < n && /[A-Za-z0-9_$]/.test(sql[j]!)) j++;
      tokens.push({ kind: 'word', text: sql.slice(i, j), start: i });
      i = j;
    } else if (ch === '(' || ch === ')' || ch === ';') {
      tokens.push({ kind: 'punct', text: ch, start: i });
      i++;
    } else {
      tokens.push({ kind: 'other', text: ch, start: i });
      i++;
    }
    if (err) return err;
  }
  return tokens;
}

/** Check that `sql` is one read-only query; returns it without trailing semicolons. */
export function checkSql(sql: string): GuardResult {
  const tokens = tokenize(sql);
  if (typeof tokens === 'string') return { ok: false, error: tokens };
  let end = tokens.length;
  while (end > 0 && tokens[end - 1]!.text === ';') end--;
  const body = tokens.slice(0, end);
  if (!body.length) return { ok: false, error: 'The query is empty.' };

  if (body[0]!.kind !== 'word' || !FIRST_WORDS.has(body[0]!.text.toUpperCase())) {
    return {
      ok: false,
      error: `Only read-only queries are allowed: start with ${[...FIRST_WORDS].join(', ')}.`,
    };
  }
  let depth = 0;
  for (let k = 0; k < body.length; k++) {
    const t = body[k]!;
    const next = body[k + 1];
    if (t.text === ';') return { ok: false, error: 'Send one statement at a time.' };
    if (t.text === '(') depth++;
    if (t.text === ')' && --depth < 0) return { ok: false, error: 'Unbalanced parentheses.' };
    if (t.kind === 'string' && FILE_STRING.test(t.text)) {
      return { ok: false, error: 'Reading files or URLs is not allowed. Query the tables instead.' };
    }
    if (t.kind !== 'word') continue;
    const word = t.text.toUpperCase();
    if ((word === 'FROM' || word === 'JOIN') && next?.kind === 'string') {
      return { ok: false, error: 'Reading files or URLs is not allowed. Query the tables instead.' };
    }
    if (next?.text === '(' && FORBIDDEN_FUNCTION.test(t.text)) {
      return { ok: false, error: `${t.text}() is not allowed. Query the tables instead.` };
    }
    // replace(x, y, z) and SELECT * REPLACE (...) are fine; INSERT OR REPLACE is caught by INSERT.
    if (word === 'REPLACE' && next?.text === '(') continue;
    if (FORBIDDEN.has(word)) return { ok: false, error: `${word} is not allowed: the database is read-only.` };
  }
  if (depth !== 0) return { ok: false, error: 'Unbalanced parentheses.' };
  const last = body[body.length - 1]!;
  return { ok: true, sql: sql.slice(0, last.start + last.text.length) };
}
