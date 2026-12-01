// scripts/extract.ts on a slice of the 34th Legislature (test/fixture, made with DuckDB's EXPORT
// DATABASE). The nightly job uploads only the files that changed, so the same database must give
// byte-identical output, and a record's file must not change unless its data does.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { DuckDBInstance } from '@duckdb/node-api';

const run = promisify(execFile);
const site = join(import.meta.dirname, '..');
const fixture = join(import.meta.dirname, 'fixture');

async function makeDb(dir: string): Promise<string> {
  const path = join(dir, 'fixture.duckdb');
  const db = await DuckDBInstance.create(path);
  const conn = await db.connect();
  await conn.run(await readFile(join(fixture, 'schema.sql'), 'utf8'));
  const load = await readFile(join(fixture, 'load.sql'), 'utf8');
  await conn.run(load.replace(/FROM '([^']+)'/g, (_, f) => `FROM '${join(fixture, f)}'`));
  conn.closeSync();
  db.closeSync();
  return path;
}

async function extract(db: string, out: string): Promise<Map<string, string>> {
  await run(process.execPath, [join(site, 'scripts/extract.ts'), db, out], { cwd: site });
  const files = new Map<string, string>();
  for (const f of await readdir(out, { recursive: true, withFileTypes: true })) {
    if (!f.isFile()) continue;
    const path = join(f.parentPath, f.name);
    files.set(path.slice(out.length + 1), await readFile(path, 'utf8'));
  }
  return files;
}

test('extract gives byte-identical files from the same database', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'extract-'));
  try {
    const db = await makeDb(dir);
    const a = await extract(db, join(dir, 'a'));
    const b = await extract(db, join(dir, 'b'));
    assert.ok(a.size > 50, `expected the fixture to give many files, got ${a.size}`);
    assert.deepEqual([...b.keys()].sort(), [...a.keys()].sort());
    for (const [path, text] of a) assert.equal(b.get(path), text, `${path} differs between runs`);

    // House and Senate votes share dates and numbers; VoteId breaks the tie.
    const leg = JSON.parse(a.get('legislatures/34.json')!) as { votes: { id: string }[] };
    const ids = leg.votes.map((v) => v.id);
    assert.ok(ids.indexOf('vot_34th_S0001') < ids.indexOf('vot_34th_H0001'), ids.join(', '));

    // When a legislature was checked changes nightly, so it lives only in meta.json.
    const meta = JSON.parse(a.get('meta.json')!) as { legislatures: { number: number; checked: string }[] };
    assert.match(meta.legislatures.find((l) => l.number === 34)!.checked, /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/);
    for (const [path, text] of a) if (path !== 'meta.json') assert.ok(!text.includes('"checked"'), path);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
