// Reads real Journal excerpts: the House on 2025-04-25 (shortened) and the Senate on 2026-05-19, both on HB 16.
import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { cleanJournalText, matchRollCalls, parseJournal } from '../src/tables/index.ts';
import { fixture } from './helpers.ts';

const house = parseJournal(cleanJournalText(fixture('journal_house.txt')));
const senate = parseJournal(cleanJournalText(fixture('journal_senate.txt')));

describe('journal amendments', () => {
  it('reads who offered each House amendment, its text and its fate', () => {
    assert.deepEqual(
      house.amendments.map((a) => [a.bill, a.amendment, a.offeredBy, a.outcome]),
      [
        ['HB 16', { number: 11, sub: null }, 'Representative Bynum', 'failed'],
        ['HB 16', { number: 11, sub: 1 }, 'Representative Bynum', 'adopted'],
        ['HB 16', { number: 14, sub: null }, 'Representative Rauscher', 'withdrawn'],
      ],
    );
    const text = house.amendments[0]!.text!;
    assert.ok(text.startsWith('Page 2, line 23:\n    Delete "\x10$2,000\x11"'), 'keeps the underlining codes');
    assert.match(text, /Insert "and \(3\)"$/, 'stops where the debate starts');
  });

  it('reads Senate amendments, which are worded differently and adopted without a roll call', () => {
    assert.deepEqual(
      senate.amendments.map((a) => [a.bill, a.amendment.number, a.offeredBy, a.outcome]),
      [['HB 16', 1, 'Senator Wielechowski', 'adopted']],
    );
    assert.match(senate.amendments[0]!.text!, /Insert "January 1, 2027"$/);
  });

  it('reads other ways of offering one', () => {
    const offered = (text: string) =>
      parseJournal(`HB 1\n\n${text}\n\nPage 1:\n Delete "a"\n\nSenator Lee objected.`).amendments.map((a) => [
        a.amendment.number,
        a.amendment.sub,
        a.offeredBy,
        a.text,
      ]);
    const body = 'Page 1:\n Delete "a"';
    assert.deepEqual(offered('Senators Lee, Roe offered 2d Corrected Amendment No. 39:'), [
      [39, null, 'Senators Lee, Roe', body],
    ]);
    assert.deepEqual(
      offered('Senator Lee moved for the adoption of Corrected Amendment\nNo. 1 to 2d Corrected Amendment No. 39:'),
      [[39, 1, 'Senator Lee', body]],
    );
    assert.deepEqual(offered('Amendment No. 5 (title amendment) was offered by Representatives\nLee and Roe:'), [
      [5, null, 'Representatives Lee and Roe', body],
    ]);
    assert.deepEqual(offered('Amendment Nos. 4 and 5 were not offered.'), []);
  });

  it("points to the supplement when that's where the text is", () => {
    const { amendments } = parseJournal(
      'HB 53\n\nAmendment No. 72 was offered by Representative Lee:\n\nAmendment No. 72 was published in House Journal Supplement\nNo. 5.\n\nRepresentative Lee moved and asked unanimous consent that\nAmendment No. 72 be adopted.',
    );
    assert.match(amendments[0]!.text!, /^Amendment No\. 72 was published in House Journal Supplement\nNo\. 5\.$/);
  });
});

describe('journal roll calls', () => {
  it('reads the question, result and context', () => {
    const [vote] = house.rollCalls;
    assert.equal(vote!.title, 'CSHB 16(STA)\nSecond Reading\nAmendment No. 11 as amended');
    assert.deepEqual([vote!.yeas, vote!.nays], [14, 23]);
    assert.equal(vote!.question, 'Shall Amendment No. 11 as amended be adopted?');
    assert.equal(vote!.outcome, 'And so, Amendment No. 11 as amended was not adopted.');
    assert.match(vote!.excerpt, /^Amendment No\. 11 was offered by Representative Bynum:/);
    assert.match(vote!.excerpt, /was not adopted\.$/);
  });

  it("leaves out amendments settled before the vote, which aren't what it was about", () => {
    assert.deepEqual(
      senate.rollCalls.map((r) => [r.title, r.yeas, r.nays]),
      [
        ['CSHB 16(STA) am S\nThird Reading - Final Passage', 12, 8],
        ['CSHB 16(STA) am S\nEffective Date Clause(s)', 20, 0],
      ],
    );
    for (const r of senate.rollCalls) assert.doesNotMatch(r.excerpt, /January 1, 2027/);
    assert.match(senate.rollCalls[0]!.excerpt, /relating to campaign contribution reporting/);
  });

  it("keeps the question with both chambers' votes in a joint session", () => {
    const { rollCalls } = parseJournal(
      [
        'The question being: "Shall SSCR 1 pass the Legislature?" The roll was taken with the following result:',
        'SENATE\nSSCR 1\nFinal Passage',
        'YEAS:  14   NAYS:  6   EXCUSED:  0   ABSENT:  0',
        'The roll of the House was taken with the following result:',
        'HOUSE\nSSCR 1\nFinal Passage',
        'YEAS:  18   NAYS:  22   EXCUSED:  0   ABSENT:  0',
        'And so, SSCR 1 failed to pass.',
      ].join('\n\n'),
    );
    assert.deepEqual(
      rollCalls.map((r) => [r.yeas, r.question, r.outcome]),
      [
        [14, 'Shall SSCR 1 pass the Legislature?', 'And so, SSCR 1 failed to pass.'],
        [18, 'Shall SSCR 1 pass the Legislature?', 'And so, SSCR 1 failed to pass.'],
      ],
    );
  });

  it('reports what became of an amendment offered another day', () => {
    const { amendments, laterOutcomes } = parseJournal(
      'HB 69\n\nAmendment No. 23 (page 345) was taken up from the table.\n\nAnd so, Amendment No. 23 was adopted.',
    );
    assert.deepEqual(amendments, []);
    assert.deepEqual(laterOutcomes, [{ bill: 'HB 69', amendment: { number: 23, sub: null }, outcome: 'adopted' }]);
  });
});

describe('matchRollCalls', () => {
  const vote = (title: string, yeas: number, nays: number, date: string) => ({ title, yeas, nays, date });

  it('needs the same title and tally', () => {
    const v = vote('HB 1\nThird Reading', 20, 19, '2026-04-01');
    const other = vote('HB 2\nThird Reading', 20, 19, '2026-04-01');
    const tally = vote('HB 1\nThird Reading', 19, 20, '2026-04-01');
    assert.equal(matchRollCalls([v], [other, tally]).size, 0);
    // Titles differ in punctuation, eg the Senate's trailing question mark.
    assert.equal(matchRollCalls([v], [vote('HB 1\nThird  Reading?', 20, 19, '2026-04-01')]).size, 1);
  });

  it('finds votes cast after midnight in the previous day, and prefers the same day', () => {
    const v = vote('HB 1\nX', 20, 19, '2026-04-02');
    const before = vote('HB 1\nX', 20, 19, '2026-04-01');
    const same = vote('HB 1\nX', 20, 19, '2026-04-02');
    assert.equal(matchRollCalls([v], [before]).get(v), before);
    assert.equal(matchRollCalls([v], [before, same]).get(v), same);
    assert.equal(matchRollCalls([v], [vote('HB 1\nX', 20, 19, '2026-05-02')]).size, 0);
  });

  it('pairs identical votes in order, each once', () => {
    const [a, b] = [vote('HB 1\nX', 1, 0, '2026-04-02'), vote('HB 1\nX', 1, 0, '2026-04-02')];
    const [r1, r2] = [vote('HB 1\nX', 1, 0, '2026-04-02'), vote('HB 1\nX', 1, 0, '2026-04-02')];
    const m = matchRollCalls([a, b], [r1, r2]);
    assert.equal(m.get(a), r1);
    assert.equal(m.get(b), r2);
  });
});
