// Contract tests: call the live API and check the responses still match the JSON Schema.
// Skipped unless LIVE=1 (`pnpm test:live`). Run daily in CI to notice API changes early.
import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import {
  BasisError,
  createBasis,
  createWebsite,
  currentLegislature,
  secureUrl,
  type Endpoint,
  type RequestParams,
} from '../src/client.ts';
import { isSponsorStatement } from '../src/tables/index.ts';
import { validate } from '../src/zod.ts';
import { describeErrors, validator } from './validate.ts';

const live = process.env.LIVE === '1';
const leg = currentLegislature();
const basis = createBasis({ maxConcurrency: 3 });
const website = createWebsite({ http: basis.http });

const RESPONSE_TYPE: Record<Endpoint, string> = {
  bills: 'BillsResponse',
  committees: 'CommitteesResponse',
  meetings: 'MeetingsResponse',
  members: 'MembersResponse',
  sessions: 'SessionsResponse',
};

const CASES: Array<[Endpoint, RequestParams<object>]> = [
  ['bills', { session: leg, query: { subjects: true } }],
  ['bills', { session: 13, query: { subjects: true }, range: 50 }],
  [
    'bills',
    {
      session: 34,
      query: {
        bills: { bill: 'HB 16' },
        versions: { fulltext: 'urlonly' },
        sponsors: true,
        actions: true,
        fiscalnotes: true,
        votes: true,
        subjects: true,
      },
    },
  ],
  ['committees', { session: leg }],
  ['committees', { session: leg, query: { committees: { code: 'HSS' }, members: true, meetings: true, bills: true } }],
  ['meetings', { session: leg, range: 50 }],
  ['meetings', { session: leg, query: { meetings: true, media: true, minutes: { fulltext: 'urlonly' } }, range: 10 }],
  ['meetings', { session: 34, query: { meetings: true, minutes: { fulltext: 'urlonly' } }, range: 100 }],
  ['bills', { session: 34, query: { bills: { bill: 'HB 16' }, versions: { fulltext: 'true' } } }],
  ['members', { session: leg }],
  ['members', { session: 19 }],
  [
    'members',
    { session: leg, query: { members: { chamber: 'S' }, committees: true, bills: true, votes: true }, range: 2 },
  ],
  ['sessions', { session: leg }],
  ['sessions', { session: 13 }],
  ['sessions', { session: 34, query: { journals: { chamber: 'S', date: '2025-04-16', fulltext: true } } }],
  ['bills', { session: 34, query: { sponsors: true }, range: 20 }],
  ['sessions', { session: leg, query: { journals: { startdate: '2025-01-21', enddate: '2025-01-23' } } }],
];

describe('live API matches schema/basis.schema.json', { skip: !live && 'set LIVE=1 to run' }, () => {
  for (const [endpoint, params] of CASES) {
    it(`${endpoint} ${JSON.stringify(params)}`, async () => {
      const res = await basis.request(endpoint, params);
      const v = validator(RESPONSE_TYPE[endpoint]);
      assert.ok(v({ Basis: res.data }), describeErrors(v));
      assert.deepEqual(validate(endpoint, { Basis: res.data }), [], 'zod validators disagree with the JSON Schema');
    });
  }

  it('reports missing legislatures as unavailable', async () => {
    const err = await basis.members.list({ session: leg + 1 }).catch((e) => e);
    assert.ok(err instanceof BasisError && err.isDataUnavailable, String(err));
  });

  it('counts', async () => {
    assert.ok((await basis.members.count({ session: leg })) >= 60);
  });

  it('links to sponsor statements when asked for sponsors', async () => {
    const [bill] = await basis.bills.list({ session: 34, query: { bills: { bill: 'HB 16' }, sponsors: true } });
    const file = await website.file(secureUrl(bill!.SponsorUrl));
    assert.match(new TextDecoder('latin1').decode(file.subarray(0, 1024)), /%PDF-/);
  });

  it("lists documents on older bills' pages", async () => {
    const docs = await website.billDocuments({ session: 33, bill: 'HB 50' });
    assert.ok(docs.some((d) => isSponsorStatement(d.name)));
  });

  it('serves bill text', async () => {
    const text = await basis.billText.get({ session: 34, bill: 'HB 16', version: 'A' });
    assert.match(text, /HOUSE BILL NO\. 16/);
  });
});
