// End to end: three nightly fetches from a fake API into a local raw store,
// then a build of the tables and their history.
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';
import { build } from '../src/build/build.ts';
import { readCsvAll } from '../src/build/csv.ts';
import { defaultLegislatures, fetchRaw } from '../src/build/fetch.ts';
import { publish } from '../src/build/publish.ts';
import { FileStore } from '../src/store/blob.ts';
import { RawIndex, RawStore } from '../src/store/raw.ts';
import { curatedFromCsv } from '../src/tables/index.ts';
import { fakeFetch, response, silent } from './helpers.ts';

const curated = curatedFromCsv(
  [
    { PersonId: 'per_ann-lee-33rd', PersonFullName: 'Ann Lee', PersonFirstName: 'Ann', PersonLastName: 'Lee' },
    { PersonId: 'per_bob-roe-34th', PersonFullName: 'Bob Roe', PersonFirstName: 'Bob', PersonLastName: 'Roe' },
  ],
  [
    {
      LegislatureNumber: '34',
      PersonId: 'per_ann-lee-33rd',
      MemberCode: 'LEA',
      MemberChamber: 'H',
      MemberDistrict: '1',
    },
    {
      LegislatureNumber: '34',
      PersonId: 'per_bob-roe-34th',
      MemberCode: 'ROE',
      MemberChamber: 'H',
      MemberDistrict: '2',
    },
  ],
  [{ VoteId: 'vot_34th_H0001', VoteDescription: 'Typed by hand' }],
);

function bill(number: string, title: string) {
  return {
    Documents: [],
    PartialVeto: false,
    Vetoed: false,
    BillNumber: number,
    BillName: '',
    ShortTitle: title,
    StatusCode: '002',
    StatusText: '(H) STA',
    Flag1: ' ',
    Flag2: ' ',
    StatusDate: '2026-04-01',
    StatusAndThen: [],
    StatusSummaryCode: ' ',
    OnFloor: ' ',
    NotKnown: ' ',
    Filler: ' ',
    Lock: ' ',
    AllMeetings: [],
    Meetings: [],
    ManifestErrors: [],
    Statutes: [],
    SponsorUrl: '',
    Subjects: [],
  };
}

function vote(member: string, num: string, choice: string) {
  return {
    Vote: `${choice} `,
    VoteNum: num,
    Bill: 'HB   1',
    Member: member,
    MemberParty: 'R',
    MemberChamber: 'H',
    MemberName: 'Name',
    Title: 'HB 1\r\nThird Reading\r\n',
    VoteDate: '2026-04-02',
  };
}

function version(letter: string) {
  return {
    VersionLetter: letter,
    Title: 'An Act',
    Name: `HB 1${letter}`,
    IntroDate: '2025-01-22',
    PassedHouse: null,
    PassedSenate: null,
    WorkOrder: '34-LS0001',
    Url: `https://x/HB0001${letter}.PDF`,
    Mime: null,
    Encoding: null,
    Data: null,
  };
}

function journal(day: number, fulltext: boolean) {
  const lines = [
    'HB 1',
    '',
    'Amendment No. 1 was offered by Representative Lee:',
    '',
    'Page 1, line 1:',
    '    Delete "a"',
    '',
    'Representative Lee moved and asked unanimous consent that',
    'Amendment No. 1 be adopted.',
    '',
    'There being no objection, Amendment No. 1 was adopted.',
    '',
    'The question being:  "Shall HB 1 pass the House?"  The roll was taken',
    'with the following result:',
    '',
    'HB 1',
    'Third Reading',
    '',
    '\x16YEAS:  1   NAYS:  1   EXCUSED:  0   ABSENT:  0 \x17',
    '',
    `And so, HB 1 failed.${day >= 2 ? ' (Corrected)' : ''}`,
  ];
  return {
    Chamber: 'H',
    JournalDate: '2026-04-02',
    StartPage: '0001',
    EndPage: '0002',
    IsDraft: 'N',
    VideoFiles: [],
    AudioFiles: [],
    Url: fulltext ? 'https://x/H2026-04-02.PDF' : null,
    Mime: fulltext ? 'text/plain' : null,
    Encoding: fulltext ? 'base64' : null,
    Data: fulltext ? Buffer.from(lines.join('\r\n')).toString('base64') : null,
  };
}

const STATEMENT_URL = 'http://www.akleg.gov/basis/get_documents.asp?session=34&docid=7';

/** The API as it looks on day 1, 2 or 3. */
function api(day: number) {
  return fakeFetch((url, init) => {
    const q = init.headers['X-Alaska-Legislature-Basis-Query'] ?? '';
    if (!url.includes('session=34') && !url.includes('/Plaintext/34')) {
      return response('{"Basis":{"Error":{"Code":"BaoSystemFault","Description":"Invalid Session Number."},}}');
    }
    if (url.includes('/Plaintext/')) return response(`\r\n00 HOUSE BILL NO. 1 ${/HB0001(\w)$/.exec(url)![1]}\r\n`);
    if (url.includes('get_documents'))
      return { ...response(''), arrayBuffer: async () => new TextEncoder().encode('%PDF-1.4').buffer as ArrayBuffer };
    if (url.includes('/basis/sessions'))
      return response(JSON.stringify({ Basis: { Session: { Journals: [journal(day, q.includes('fulltext'))] } } }));
    if (url.includes('/basis/bills') && q === 'sponsors')
      return response(JSON.stringify({ Basis: { Bills: [{ ...bill('HB   1', 'x'), SponsorUrl: STATEMENT_URL }] } }));
    if (url.includes('/basis/bills') && q === 'subjects') {
      const bills = [bill('HB   1', day === 1 ? 'OLD TITLE' : 'NEW TITLE')];
      if (day === 1) bills.push(bill('HB   2', 'WITHDRAWN LATER'));
      return response(JSON.stringify({ Basis: { Bills: bills } }));
    }
    if (url.includes('/basis/bills')) {
      const number = /bill=([^,]+)/.exec(q)![1]!;
      const versions = number === 'HB 1' ? (day === 1 ? [version('A')] : [version('A'), version('B')]) : [];
      return response(JSON.stringify({ Basis: { Bills: [{ ...bill(number, 'x'), Versions: versions }] } }));
    }
    const code = /code=(\w+)/.exec(q)![1]!;
    const votes =
      code === 'LEA'
        ? [vote('LEA', 'H0001', 'Y'), ...(day >= 2 ? [vote('LEA', 'H0002', 'N')] : [])]
        : [vote('ROE', 'H0001', 'N')];
    return response(JSON.stringify({ Basis: { Members: [{ Votes: votes }] } }));
  });
}

describe('fetch checkpoints', () => {
  it('saves the log while fetching, not just at the end', async () => {
    const store = new FileStore(mkdtempSync(join(tmpdir(), 'akleg-ckpt-')));
    const inner = api(1);
    const seen: number[] = [];
    const fetch: typeof inner = Object.assign(
      async (url: string, init: Parameters<typeof inner>[1]) => {
        seen.push((await new RawStore(store).loadLog()).length);
        return inner(url, init);
      },
      { calls: inner.calls },
    );
    const summary = await fetchRaw({
      raw: new RawStore(store),
      curated,
      logger: silent,
      date: '2026-04-01',
      now: new Date('2026-04-05T12:00:00Z'),
      legislatures: [34],
      checkpointEvery: 1,
      client: { fetch, sleep: async () => {} },
    });
    assert.ok(seen.at(-1)! > 0, `log was empty until the end: ${seen.join(',')}`);
    assert.equal((await new RawStore(store).loadLog()).length, summary.requests);
  });
});

describe('fetch refetch modes', () => {
  // In 2027 the current legislature is 35, so 34 is closed once 35 has data.
  const now = new Date('2027-03-01T12:00:00Z');
  const run = (store: FileStore, date: string, refetch: 'always' | 'as-needed', legislatures: number[]) => {
    const fetch = api(1);
    return fetchRaw({
      raw: new RawStore(store),
      curated,
      logger: silent,
      date,
      now,
      legislatures,
      refetch,
      client: { fetch, sleep: async () => {} },
    }).then((summary) => ({ summary, calls: fetch.calls.length }));
  };

  it('reuses stored responses for closed legislatures as needed, and re-requests them always', async () => {
    const store = new FileStore(mkdtempSync(join(tmpdir(), 'akleg-refetch-')));
    const first = await run(store, '2027-03-01', 'as-needed', [34, 35]);
    assert.ok(first.calls > 1);

    const asNeeded = await run(store, '2027-03-02', 'as-needed', [34]);
    assert.equal(asNeeded.calls, 0);
    assert.equal(asNeeded.summary.requests, 0);

    const always = await run(store, '2027-03-03', 'always', [34]);
    assert.ok(always.calls > 0);
  });

  it("stops re-requesting a day's Journal two weeks after it", async () => {
    const store = new FileStore(mkdtempSync(join(tmpdir(), 'akleg-journal-')));
    const texts: number[] = [];
    for (const date of ['2026-04-10', '2026-04-20', '2026-04-21']) {
      const fetch = api(1);
      await fetchRaw({
        raw: new RawStore(store),
        curated,
        logger: silent,
        date,
        now: new Date(`${date}T12:00:00Z`),
        legislatures: [34],
        client: { fetch, sleep: async () => {} },
      });
      const isJournalText = (q = '') => q.startsWith('journals') && q.includes('fulltext');
      texts.push(fetch.calls.filter((c) => isJournalText(c.init.headers['X-Alaska-Legislature-Basis-Query'])).length);
    }
    assert.deepEqual(texts, [1, 1, 0]);
  });

  it('always re-requests the current legislature', async () => {
    const store = new FileStore(mkdtempSync(join(tmpdir(), 'akleg-refetch-')));
    await run(store, '2027-03-01', 'as-needed', [35]);
    const again = await run(store, '2027-03-02', 'as-needed', [35]);
    assert.ok(again.calls > 0);
  });
});

describe('fetch and build', () => {
  it('builds current tables and SCD2 history from the raw store', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'akleg-build-'));
    const store = new FileStore(join(dir, 'store'));
    const now = new Date('2026-04-05T12:00:00Z');
    const texts: number[] = [];
    const documents: number[] = [];
    for (const [day, date] of [
      [1, '2026-04-01'],
      [2, '2026-04-02'],
      [3, '2026-04-03'],
    ] as const) {
      const fetch = api(day);
      const summary = await fetchRaw({
        raw: new RawStore(store),
        curated,
        logger: silent,
        date,
        now,
        legislatures: day === 1 ? undefined : [34],
        client: { fetch, sleep: async () => {} },
      });
      if (day === 1)
        assert.deepEqual(
          summary.legislatures,
          [12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34],
        );
      documents.push(fetch.calls.filter((c) => c.url.includes('get_documents')).length);
      texts.push(fetch.calls.filter((c) => c.url.includes('Plaintext')).length);
    }
    assert.deepEqual(texts, [1, 1, 0], 'each version is downloaded once');
    assert.deepEqual(documents, [1, 0, 0], 'the sponsor statement is downloaded once');

    const out = join(dir, 'out');
    const summary = await build({
      raw: new RawStore(store, { cacheDir: join(dir, 'cache') }),
      curated,
      outDir: out,
      logger: silent,
      commit: 'abc123',
      now: new Date('2026-04-05T13:00:00Z'),
      pdfText: async () => 'Why HB 1',
    });
    assert.deepEqual(summary.dates, ['2026-04-01', '2026-04-02', '2026-04-03']);
    assert.equal(summary.builds, 2, 'day 3 had the same responses as day 2, so it was skipped');
    assert.deepEqual(summary.warnings, []);

    const read = (f: string) => readCsvAll(join(out, `${f}.csv`));
    assert.deepEqual(
      (await read('bills')).map((b) => [b.BillId, b.BillShortTitle]),
      [['bil_34th_HB0001', 'NEW TITLE']],
    );
    assert.deepEqual(
      (await read('bills_history')).map((b) => [b.BillId, b.BillShortTitle, b.ValidFrom, b.ValidTo]),
      [
        ['bil_34th_HB0001', 'OLD TITLE', '2026-04-01', '2026-04-02'],
        ['bil_34th_HB0001', 'NEW TITLE', '2026-04-02', null],
        ['bil_34th_HB0002', 'WITHDRAWN LATER', '2026-04-01', '2026-04-02'], // gone from the API on day 2
      ],
    );
    assert.deepEqual(
      (await read('votes')).map((v) => [v.VoteId, v.VoteDescription]),
      [
        ['vot_34th_H0001', 'Typed by hand'],
        ['vot_34th_H0002', ''],
      ],
    );
    assert.deepEqual(
      (await read('bills')).map((b) => [b.BillSponsorStatementUrl, b.BillSponsorStatementText]),
      [[STATEMENT_URL.replace('http:', 'https:'), 'Why HB 1']],
    );
    assert.deepEqual(
      (await read('votes_history')).map((v) => [v.VoteId, v.VoteJournalId, v.VoteQuestion, v.VoteOutcome, v.ValidTo]),
      [
        // Day 1's Journal is corrected on day 2, which is a new version of the vote.
        ['vot_34th_H0001', 'jrn_34th_H_2026-04-02', 'Shall HB 1 pass the House?', 'And so, HB 1 failed.', '2026-04-02'],
        [
          'vot_34th_H0001',
          'jrn_34th_H_2026-04-02',
          'Shall HB 1 pass the House?',
          'And so, HB 1 failed. (Corrected)',
          null,
        ],
        ['vot_34th_H0002', null, null, null, null],
      ],
    );
    assert.deepEqual(await read('amendments'), [
      {
        AmendmentId: 'amd_34th_HB0001_H001',
        BillId: 'bil_34th_HB0001',
        LegislatureNumber: '34',
        AmendmentChamber: 'H',
        AmendmentNumber: '1',
        AmendmentSubNumber: null,
        AmendmentDate: '2026-04-02',
        AmendmentOfferedBy: 'Representative Lee',
        AmendmentOutcome: 'adopted',
        AmendmentText: 'Page 1, line 1:\n    Delete "a"',
        JournalId: 'jrn_34th_H_2026-04-02',
      },
    ]);
    assert.deepEqual(
      (await read('journals')).map((j) => [j.JournalId, j.JournalStartPage, j.JournalEndPage, j.JournalPdfUrl]),
      [['jrn_34th_H_2026-04-02', '1', '2', 'https://x/H2026-04-02.PDF']],
    );
    assert.deepEqual(
      (await read('choices_history')).map((c) => [c.VoteId, c.MemberId, c.Choice, c.ValidFrom, c.ValidTo]),
      [
        ['vot_34th_H0001', 'mem_34th_H_ann-lee-33rd', 'Y', '2026-04-01', null],
        ['vot_34th_H0001', 'mem_34th_H_bob-roe-34th', 'N', '2026-04-01', null],
        ['vot_34th_H0002', 'mem_34th_H_ann-lee-33rd', 'N', '2026-04-02', null],
      ],
    );
    assert.deepEqual(
      (await read('bill_versions')).map((v) => [v.BillVersionId, v.BillVersionFullText, v.BillVersionLineNumbers]),
      [
        ['ver_34th_HB0001_A', 'HOUSE BILL NO. 1 A', '[0]'],
        ['ver_34th_HB0001_B', 'HOUSE BILL NO. 1 B', '[0]'],
      ],
    );
    assert.deepEqual(
      (await read('people_history')).map((p) => [p.PersonId, p.ValidFrom, p.ValidTo]),
      [
        ['per_ann-lee-33rd', '2026-04-01', null],
        ['per_bob-roe-34th', '2026-04-01', null],
      ],
    );

    // Days 2 and 3 fetched only legislature 34; the rest were last fetched on day 1.
    const fetches = await read('fetches');
    assert.equal(summary.fetches, 23);
    assert.deepEqual(
      fetches.map((f) => [f.Legislature, f.FetchDate]),
      Array.from({ length: 23 }, (_, i) => [String(12 + i), i === 22 ? '2026-04-03' : '2026-04-01']),
    );
    for (const f of fetches) assert.equal(new Date(f.FetchedAt!).toISOString(), f.FetchedAt);
    assert.deepEqual(await read('build'), [
      { BuiltAt: '2026-04-05T13:00:00.000Z', SnapshotDate: '2026-04-03', Commit: 'abc123' },
    ]);

    // As of day 1, from the same store.
    const day1 = join(dir, 'day1');
    await build({ raw: new RawStore(store), curated, outDir: day1, date: '2026-04-01', logger: silent, commit: null });
    assert.deepEqual(
      (await readCsvAll(join(day1, 'bills.csv'))).map((b) => b.BillShortTitle),
      ['OLD TITLE', 'WITHDRAWN LATER'],
    );
    assert.deepEqual(
      (await readCsvAll(join(day1, 'fetches.csv'))).find((f) => f.Legislature === '34')?.FetchDate,
      '2026-04-01',
    );
    const [day1Build] = await readCsvAll(join(day1, 'build.csv'));
    assert.deepEqual([day1Build?.SnapshotDate, day1Build?.Commit], ['2026-04-01', null]);

    // Publishing copies the files and prunes old dated sets.
    await store.put('published/2026-02-01/bills.csv', new Uint8Array([1]));
    await store.put('published/latest/old.csv', new Uint8Array([1]));
    const { deleted } = await publish({ store, dir: out, date: '2026-04-05', now, logger: silent });
    assert.deepEqual(deleted, ['published/2026-02-01/bills.csv', 'published/latest/old.csv']);
    const published = await store.list('published/');
    assert.ok(published.includes('published/2026-04-05/bills_history.csv'));
    assert.ok(published.includes('published/latest/choices.csv'));
  });

  it('finds when each legislature was last fetched', () => {
    const e = (date: string, time: string, legislature: number | null) => ({
      date,
      time,
      url: 'u',
      query: null,
      range: null,
      status: 200,
      hash: 'h',
      legislature,
    });
    const index = new RawIndex([
      e('2026-04-01', '2026-04-01T02:00:00Z', 33),
      e('2026-04-01', '2026-04-01T02:05:00Z', 33),
      e('2026-04-01', '2026-04-01T02:10:00Z', 34),
      e('2026-04-02', '2026-04-02T02:00:00Z', 34),
      e('2026-04-02', '2026-04-02T02:30:00Z', null),
    ]);
    assert.deepEqual(index.lastFetches(), [
      { legislature: 33, date: '2026-04-01', time: '2026-04-01T02:05:00Z' },
      { legislature: 34, date: '2026-04-02', time: '2026-04-02T02:00:00Z' },
    ]);
    assert.deepEqual(index.lastFetches('2026-04-01')[1], {
      legislature: 34,
      date: '2026-04-01',
      time: '2026-04-01T02:10:00Z',
    });
  });

  it('picks legislatures to fetch', () => {
    const e = (leg: number) => ({
      date: 'd',
      time: 't',
      url: 'u',
      query: null,
      range: null,
      status: 200,
      hash: 'h',
      legislature: leg,
    });
    const index = new RawIndex(Array.from({ length: 23 }, (_, i) => e(12 + i)));
    assert.deepEqual(defaultLegislatures(index, 34, false), [34]);
    assert.deepEqual(defaultLegislatures(index, 35, false), [34, 35]);
    assert.equal(defaultLegislatures(index, 34, true).length, 23);
    assert.equal(defaultLegislatures(new RawIndex([]), 34, false).length, 23);
  });
});
