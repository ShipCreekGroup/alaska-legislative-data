// After the nightly load: checks that each table in the remote D1 database has
// as many rows as the CSV it was loaded from. Exits 1 if not.
// Usage: node scripts/d1-check.ts [export dir]   (needs CLOUDFLARE_API_TOKEN)
import { execFileSync } from 'node:child_process';
import { join } from 'node:path';
import { readCsv } from '../src/build/csv.ts';
import { D1_TABLES, FTS_TABLE, SUBJECTS_TABLE } from '../src/build/d1-schema.ts';

const dir = process.argv[2] ?? 'export';
const config = new URL('../mcp/wrangler.toml', import.meta.url).pathname;
const wrangler = new URL('../node_modules/.bin/wrangler', import.meta.url).pathname;

const expected: Record<string, number> = {};
for (const t of D1_TABLES) {
  let n = 0;
  for await (const _ of readCsv(join(dir, t.csv))) n++;
  expected[t.name] = n;
}

const sql = [...D1_TABLES.map((t) => t.name), SUBJECTS_TABLE, FTS_TABLE, 'billVersions']
  .map((name) => `SELECT '${name}' AS t, count(*) AS n FROM ${name}`)
  .join(' UNION ALL ');
const out = execFileSync(
  wrangler,
  ['d1', 'execute', 'alaska-legislature', '--remote', '--json', '--config', config, '--command', sql],
  { encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] },
);
const got = Object.fromEntries(
  (JSON.parse(out) as Array<{ results: Array<{ t: string; n: number }> }>)[0]!.results.map((r) => [r.t, r.n]),
);

const problems: string[] = [];
for (const [table, n] of Object.entries(expected)) {
  if (got[table] !== n) problems.push(`${table}: ${got[table]} rows in D1, ${n} in the CSV`);
}
if (!got[SUBJECTS_TABLE]) problems.push(`${SUBJECTS_TABLE} is empty`);
if (got[FTS_TABLE] !== got['billVersions']) {
  problems.push(`${FTS_TABLE} has ${got[FTS_TABLE]} rows, billVersions has ${got['billVersions']}`);
}
console.log(JSON.stringify(got));
if (problems.length) {
  console.error(`D1 load check failed:\n  ${problems.join('\n  ')}`);
  process.exit(1);
}
console.log('D1 row counts match the CSVs.');
