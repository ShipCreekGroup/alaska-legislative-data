// Amendments shown in their place in the bill. What matters most is what's refused: a change shown
// in the wrong place, or under the wrong budget line, is worse than one shown as printed.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { readBill, type BillText } from '../src/lib/billtext.ts';
import { inNextVersion, placeAmendments, type Placement, type Seg } from '../src/lib/placement.ts';

/** Lines as akleg.gov's plain text has them, number first. */
function bill(text: string): BillText {
  const lines = text.split('\n').filter((l) => l.trim());
  return readBill(
    lines.map((l) => l.slice(3)).join('\n'),
    lines.map((l) => Number(l.slice(0, 2))),
  );
}

const LAW = `
00                             HOUSE BILL NO. 16
01 "An Act relating to campaign contributions."
02 BE IT ENACTED BY THE LEGISLATURE OF THE STATE OF ALASKA:
03    * Section 1. AS 15.13.070(b) is amended to read:
04            (b)  An individual may contribute not more than
05                 (1)  $2,000 to a candidate, or to an individual who
06       conducts a write-in campaign as a candidate; or
07                 (2)  $5,000 to a political party.
01    * Sec. 2. This Act takes effect July 1, 2025.
`;

// Continues on page 2, where the two lines of column headings aren't counted.
const BUDGET = `
00                             HOUSE BILL NO. 53
01 BE IT ENACTED BY THE LEGISLATURE OF THE STATE OF ALASKA:
02    * Section 1. The following appropriation items are for operating expenditures.
03                         * * * * *              * * * * *
04                    * * * * * Department of Health * * * * *
05                         * * * * *              * * * * *
06 \x16Public Assistance              900 600 300 \x17
07  Child Care Benefits 500
01  Adult Public Assistance and 400
02   Tribal Assistance
03 \x16Medicaid Services              700 200 500 \x17
04  Medicaid Services 700
`.replace(/(?<= )(\d)00(?=[ \n])/g, '$100,000');

const offered = (text: string, more = {}) => ({
  id: 'a1',
  chamber: 'H',
  sub: null,
  number: 1,
  date: '2025-04-02',
  text,
  ...more,
});
const roll = (title: string) => ({
  chamber: 'H',
  date: '2025-04-02',
  title,
  amendment: 1,
  subAmendment: null,
});
const place = (text: string, versions: Record<string, string>, votes = [roll('HB 1\nAmendment No. 1')]) =>
  placeAmendments(
    [offered(text)],
    Object.entries(versions).map(([name, t]) => ({ id: name, name, bill: bill(t) })),
    votes,
  ).get('a1');
const show = (segs: Seg[]) => segs.map((s) => (s.k ? `{${s.k === 'ins' ? '+' : '-'}${s.t}}` : s.t)).join('');
const excerpts = (p: Placement | undefined) =>
  p?.excerpts.map((x) => [
    x.heading,
    ...x.blocks.map((b) =>
      'added' in b ? `ADD ${b.added.map((a) => a.spans.map((s) => s.text).join('')).join(' | ')}` : show(b.segs),
    ),
  ]);

describe('reading a bill', () => {
  it('finds pages, paragraphs and sections', () => {
    const b = bill(LAW);
    assert.equal(b.pages.length, 2);
    assert.deepEqual(
      b.paras.slice(3).map((p) => b.text.slice(p.from, p.to)),
      [
        '* Section 1. AS 15.13.070(b) is amended to read:',
        '(b) An individual may contribute not more than',
        '(1) $2,000 to a candidate, or to an individual who conducts a write-in campaign as a candidate; or',
        '(2) $5,000 to a political party.',
        '* Sec. 2. This Act takes effect July 1, 2025.',
      ],
    );
  });

  it('reads budget lines, with names that wrap', () => {
    assert.deepEqual(
      bill(BUDGET)
        .lines.filter((l) => l.row)
        .map((l) => [l.row!.kind, l.row!.name, ...Object.values(l.row!.amounts)]),
      [
        ['appropriation', 'Public Assistance', 900000, 600000, 300000],
        ['allocation', 'Child Care Benefits', 500000],
        ['allocation', 'Adult Public Assistance and Tribal Assistance', 400000],
        ['appropriation', 'Medicaid Services', 700000, 200000, 500000],
        ['allocation', 'Medicaid Services', 700000],
      ],
    );
  });
});

describe('placing law changes', () => {
  it("marks the change in the bill's sentence, after the words it completes", () => {
    const p = place('Page 1, line 5:\n    Delete "$2,000"\n    Insert "$1,000"', { 'HB 1': LAW });
    assert.deepEqual(excerpts(p), [
      [
        'AS 15.13.070(b)',
        '(b) An individual may contribute not more than',
        '(1) {-$2,000}{+$1,000} to a candidate, or to an individual who conducts a write-in campaign as a candidate; or',
      ],
    ]);
    assert.deepEqual(p!.plain, []);
  });

  it('adds new paragraphs after the line, if other changes show the version is right', () => {
    const p = place(
      'Page 1, line 7:\n    Delete "political"\n\nPage 1, following line 7:\n    Insert a new bill section to read:\n  "* Sec. 2. AS 15.13.072 is repealed."',
      { 'HB 1': LAW },
    );
    assert.deepEqual(excerpts(p)!.at(-1), [
      'AS 15.13.072, newly in the bill',
      'ADD * Sec. 2. AS 15.13.072 is repealed.',
    ]);
  });

  it('leaves it as printed when the words are not on that line, or are there twice', () => {
    assert.equal(place('Page 1, line 6:\n    Delete "$2,000"\n    Insert "$1,000"', { 'HB 1': LAW }), undefined);
    assert.equal(place('Page 1, line 5:\n    Delete "to"\n    Insert "for"', { 'HB 1': LAW }), undefined);
  });

  it('leaves it as printed when it quotes nothing that shows the version is right', () => {
    assert.equal(place('Page 1, line 7:\n    Delete all material.', { 'HB 1': LAW }), undefined);
  });

  it('never uses another version than the one its roll call names', () => {
    const versions = { 'HB 1': LAW.replace('$2,000', '$3,000'), 'CSHB 1(FIN)': LAW };
    const text = 'Page 1, line 5:\n    Delete "$2,000"\n    Insert "$1,000"';
    assert.equal(place(text, versions), undefined);
    assert.equal(place(text, versions, [roll('CSHB 1(FIN) am\nAmendment No. 1')])!.version, 'CSHB 1(FIN)');
  });

  it('without a roll call, needs exactly one version to fit', () => {
    const text = 'Page 1, line 5:\n    Delete "$2,000"\n    Insert "$1,000"';
    assert.equal(place(text, { 'HB 1': LAW, 'CSHB 1(FIN)': LAW }, []), undefined);
    const p = place(text, { 'HB 1': LAW.replace('$2,000', '$3,000'), 'CSHB 1(FIN)': LAW }, []);
    assert.equal(p!.version, 'CSHB 1(FIN)');
  });

  it("leaves amendments to amendments alone, since they cite the amendment's lines", () => {
    const versions = [{ id: 'v', name: 'HB 1', bill: bill(LAW) }];
    const a = offered('Page 1, line 5:\n    Delete "$2,000"\n    Insert "$1,000"', { sub: 1 });
    assert.equal(placeAmendments([a], versions, []).size, 0);
  });
});

describe('placing budget changes', () => {
  const cut = `Page 1, line 6:
    Delete "900,000"
    Insert "750,000"
    Delete "600,000"
    Insert "450,000"

Page 2, line 3:
    Delete "400,000"
    Insert "250,000"`;

  it('names each line, its department and its change, past uncounted column headings', () => {
    const p = place(cut, { 'HB 1': BUDGET })!;
    assert.deepEqual(p.budget, [
      {
        agency: 'Department of Health',
        rows: [
          {
            name: 'Adult Public Assistance and Tribal Assistance',
            within: 'Public Assistance',
            before: 400000,
            after: 250000,
          },
        ],
      },
    ]);
    assert.equal(p.net, -150000);
    assert.deepEqual(p.excerpts, []);
  });

  it('shows no table when the totals disagree', () => {
    const p = place(cut.replace('750,000', '760,000').replace('450,000', '460,000'), { 'HB 1': BUDGET })!;
    assert.deepEqual(p.budget, []);
    assert.equal(p.net, null);
  });

  it('reads "in both places"', () => {
    const one = BUDGET.replace('700,000 200,000 500,000', '700,000 700,000');
    const p = place(
      `Page 2, line 5:\n    Delete "700,000" in both places\n    Insert "650,000" in both places\n\nPage 2, line 6:\n    Delete "700,000"\n    Insert "650,000"`,
      { 'HB 1': one },
    )!;
    assert.deepEqual(
      p.budget[0]!.rows.map((r) => [r.name, r.before, r.after]),
      [['Medicaid Services', 700000, 650000]],
    );
    assert.equal(p.net, -50000);
  });
});

it('checks adopted changes against the next version', () => {
  const p = place('Page 1, line 7:\n    Delete "political party"\n    Insert "tribal council"', { 'HB 1': LAW })!;
  assert.deepEqual(inNextVersion(p, bill(LAW.replace('political party', 'tribal council'))), { found: 1, of: 1 });
  assert.deepEqual(inNextVersion(p, bill(LAW)), { found: 0, of: 1 });
});
