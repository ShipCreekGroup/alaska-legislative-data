// D1 has no read-only mode, so every query is checked before it runs. The
// tokenizer understands strings, quoted names and comments, so keywords inside
// them don't count. The query is then run as a subquery,
// `SELECT * FROM (<query>) LIMIT n`, where SQLite itself only accepts a SELECT.

export type GuardResult = { ok: true; sql: string } | { ok: false; error: string };

interface Token {
  kind: 'word' | 'punct' | 'other';
  text: string;
  start: number;
}

const FORBIDDEN = new Set([
  'INSERT',
  'UPDATE',
  'DELETE',
  'REPLACE',
  'CREATE',
  'DROP',
  'ALTER',
  'ATTACH',
  'DETACH',
  'PRAGMA',
  'VACUUM',
  'REINDEX',
  'ANALYZE',
  'BEGIN',
  'COMMIT',
  'ROLLBACK',
  'SAVEPOINT',
  'RELEASE',
]);

function tokenize(sql: string): Token[] | string {
  const tokens: Token[] = [];
  let i = 0;
  const n = sql.length;
  while (i < n) {
    const ch = sql[i]!;
    if (/\s/.test(ch)) {
      i++;
    } else if (sql.startsWith('--', i)) {
      const j = sql.indexOf('\n', i);
      i = j === -1 ? n : j + 1;
    } else if (sql.startsWith('/*', i)) {
      const j = sql.indexOf('*/', i + 2);
      if (j === -1) return 'Unterminated /* comment.';
      i = j + 2;
    } else if (ch === "'" || ch === '"' || ch === '`' || ch === '[') {
      const close = ch === '[' ? ']' : ch;
      let j = i + 1;
      for (;;) {
        j = sql.indexOf(close, j);
        if (j === -1) return `Unterminated ${ch === "'" ? 'string' : 'quoted name'} starting at character ${i + 1}.`;
        if (close !== ']' && sql[j + 1] === close) j += 2; // doubled quote
        else break;
      }
      tokens.push({ kind: 'other', text: sql.slice(i, j + 1), start: i });
      i = j + 1;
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

  const first = body[0]!.text.toUpperCase();
  if (body[0]!.kind !== 'word' || !['SELECT', 'WITH', 'VALUES'].includes(first)) {
    return { ok: false, error: 'Only read-only queries are allowed: start with SELECT, WITH or VALUES.' };
  }
  let depth = 0;
  for (let k = 0; k < body.length; k++) {
    const t = body[k]!;
    if (t.text === ';') return { ok: false, error: 'Send one statement at a time.' };
    if (t.text === '(') depth++;
    if (t.text === ')' && --depth < 0) return { ok: false, error: 'Unbalanced parentheses.' };
    if (t.kind !== 'word') continue;
    const word = t.text.toUpperCase();
    // replace(x, y, z) is a function; REPLACE INTO is a write.
    if (word === 'REPLACE' && body[k + 1]?.text === '(') continue;
    if (FORBIDDEN.has(word)) {
      return { ok: false, error: `${word} is not allowed: the database is read-only.` };
    }
  }
  if (depth !== 0) return { ok: false, error: 'Unbalanced parentheses.' };
  const last = body[body.length - 1]!;
  return { ok: true, sql: sql.slice(0, last.start + last.text.length) };
}
