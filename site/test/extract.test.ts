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

test('extract adds what the Journal and sponsor statements say', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'extract-'));
  try {
    const path = await makeDb(dir);
    const db = await DuckDBInstance.create(path);
    const conn = await db.connect();
    // The columns and tables scripts/build-duckdb.sql adds that the older fixture lacks.
    await conn.run(`
      ALTER TABLE bills_history ADD BillSponsorStatementUrl VARCHAR;
      ALTER TABLE bills_history ADD BillSponsorStatementText VARCHAR;
      ALTER TABLE votes_history ADD VoteQuestion VARCHAR;
      ALTER TABLE votes_history ADD VoteOutcome VARCHAR;
      ALTER TABLE votes_history ADD VoteJournalId VARCHAR;
      ALTER TABLE votes_history ADD VoteJournalText VARCHAR;
      ALTER TABLE billVersions_history ADD BillVersionLineNumbers INTEGER[];
      DROP VIEW billVersions; CREATE VIEW billVersions AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM billVersions_history WHERE ValidTo IS NULL;
      UPDATE billVersions_history SET BillVersionFullText = 'BE IT RESOLVED:' || chr(10) || '   That it thanks the crew.', BillVersionLineNumbers = [1, 2]
        WHERE BillId = 'bil_34th_HR0001';
      DROP VIEW bills; CREATE VIEW bills AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM bills_history WHERE ValidTo IS NULL;
      DROP VIEW votes; CREATE VIEW votes AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM votes_history WHERE ValidTo IS NULL;
      UPDATE bills_history SET BillSponsorStatementUrl = 'https://s', BillSponsorStatementText = 'Why' WHERE BillId = 'bil_34th_HR0001';
      UPDATE votes_history SET VoteQuestion = 'Shall it?', VoteOutcome = 'And so', VoteJournalId = 'j1', VoteJournalText = 'Said' WHERE VoteId = 'vot_34th_H0003';
      CREATE TABLE journals AS SELECT 'j1' AS JournalId, DATE '2025-01-21' AS JournalDate, 'https://j' AS JournalPdfUrl;
      CREATE TABLE amendments_history AS SELECT 'amd_34th_HR0001_H001' AS AmendmentId, 'bil_34th_HR0001' AS BillId, 'H' AS AmendmentChamber,
        1 AS AmendmentNumber, NULL::INTEGER AS AmendmentSubNumber, DATE '2025-01-21' AS AmendmentDate, 'Representative Lee' AS AmendmentOfferedBy,
        'adopted' AS AmendmentOutcome, 'Page 1, line 2:' || chr(10) || '  Delete "crew"' || chr(10) || '  Insert "captain"' AS AmendmentText, 'j1' AS JournalId, DATE '2026-11-21' AS ValidFrom, NULL::DATE AS ValidTo;
      CREATE VIEW amendments AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM amendments_history WHERE ValidTo IS NULL;
    `);
    conn.closeSync();
    db.closeSync();
    const files = await extract(path, join(dir, 'out'));
    const bill = JSON.parse(files.get('bills/bil_34th_HR0001.json')!);
    assert.deepEqual([bill.statementUrl, bill.statement], ['https://s', 'Why']);
    const placed = bill.amendments[0].placed;
    delete bill.amendments[0].placed;
    assert.deepEqual(placed.excerpts, [
      {
        heading: null,
        where: ['Page 1, line 2'],
        blocks: [
          {
            segs: [{ t: 'That it thanks the ' }, { t: 'crew', k: 'del' }, { t: 'captain', k: 'ins' }, { t: '.' }],
            indent: 1,
          },
        ],
      },
    ]);
    assert.deepEqual(bill.amendments, [
      {
        id: 'amd_34th_HR0001_H001',
        chamber: 'H',
        number: 1,
        sub: null,
        date: '2025-01-21',
        offeredBy: 'Representative Lee',
        outcome: 'adopted',
        text: 'Page 1, line 2:\n  Delete "crew"\n  Insert "captain"',
        journalUrl: 'https://j',
      },
    ]);
    const vote = JSON.parse(files.get('votes/vot_34th_H0003.json')!);
    assert.deepEqual(
      [vote.question, vote.outcome, vote.journalText, vote.journalUrl],
      ['Shall it?', 'And so', 'Said', 'https://j'],
    );
    assert.equal(vote.billId, 'bil_34th_HR0001');
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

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
