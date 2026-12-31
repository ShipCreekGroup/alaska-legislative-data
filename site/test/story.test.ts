// The plain-English reading of votes, amendments and bill histories. All the texts are real.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { amendmentGist, parseAmendment, spans, type Paragraph } from '../src/lib/amendment.ts';
import { voteKind, voteMotion } from '../src/lib/motion.ts';
import { statementBody } from '../src/lib/statement.ts';
import { billStatus, grouped, statusEvent, timeline } from '../src/lib/timeline.ts';
import type { Amendment, BillAction, VoteRow } from '../src/lib/types.ts';
import { findVoters, journalStory, resultWord, total } from '../src/lib/votes.ts';

const flat = (ps: Paragraph[]) => ps.map((p) => p.spans.map((s) => s.text).join(''));

describe('vote names', () => {
  const cases: [string, string, string][] = [
    ['CSHB 16(STA)\nSecond Reading\nAmendment No. 1', 'amendment', 'Amendment 1'],
    ['CSHB 57(FIN) am\nSecond Reading\nAmendment No. 1 to Amendment No. 52', 'amendment', 'Amendment 52.1'],
    ['HB 16\nThird Reading\nFinal Passage', 'passage', 'Final passage'],
    ['SCS HB 93(JUD)\nThird Reading - Final Passage\nEffective Date(s)', 'passage', 'Final passage'],
    ['SCS HB 93(JUD)\nEffective Date Clause(s)', 'effective-date', 'Effective date'],
    [
      'CCS HB 53\nShall the Senate Adopt the Conference Committee Report?\nEffective Date(s)',
      'conference',
      'Conference committee’s version',
    ],
    ['Board of Fisheries\nConfirm - Irwin', 'confirmation', 'Confirm Irwin: Board of Fisheries'],
    [
      'HB 69\nDischarge from Education Committee\nRescind Previous Action in discharging',
      'other',
      'Undo the discharge from Education Committee',
    ],
    [
      'CSHB 53(FIN) am\nSecond Reading\nAmendment No. 1 to Amendment No. 50/Out of Order',
      'other',
      'Rule amendment 50.1 out of order',
    ],
  ];
  for (const [title, kind, motion] of cases)
    it(motion, () => {
      assert.equal(voteMotion(title), motion);
      assert.equal(voteKind(title), kind);
    });
});

describe('vote results', () => {
  const vote = (title: string, y: number, n: number, more = {}) => ({
    title,
    y,
    n,
    chamber: 'H' as const,
    outcome: null,
    joint: null,
    ...more,
  });
  it('counts both chambers in a joint session', () => {
    const v = vote('SSCR 1\nThird Reading\nFinal Passage', 18, 22, {
      outcome: 'And so, the joint session passed SSCR 1.',
      joint: { id: 'x', chamber: 'S', y: 14, n: 6 },
    });
    assert.deepEqual(total(v), { y: 32, n: 28 });
    assert.equal(resultWord(v), 'Passed');
  });
  it('knows a majority can lose where two-thirds is needed', () => {
    assert.equal(resultWord(vote('HB 53\nThird Reading\nEffective Date', 25, 15)), 'Failed');
    assert.equal(
      resultWord(
        vote('CSHCR 1(STA) am\nThird Reading\nFinal Passage', 21, 19, {
          outcome: 'And so, lacking the required 27 votes, CSHCR 1(STA) am failed to pass the House.',
        }),
      ),
      'Failed',
    );
  });
  it('leaves the roll call out of the story', () => {
    assert.deepEqual(
      journalStory(
        'HJR 34\n\nThere was objection.\n\nThe question being: "Shall it pass?" The roll was taken with the following result:\n\nYeas:  Eastman, Johnson\n\nAnd so, the motion failed.',
        null,
      ),
      ['There was objection.', 'The question being: "Shall it pass?"', 'And so, the motion failed.'],
    );
  });
});

describe('amendments', () => {
  it('reads deletions and insertions by place', () => {
    const [h] = parseAmendment('Page 2, line 23:\n    Delete "$2,000"\n    Insert "$5,000"\n');
    assert.equal(h!.where, 'Page 2, line 23');
    assert.deepEqual(
      h!.parts.map((p) => [p.kind, flat(p.text)]),
      [
        ['delete', ['$2,000']],
        ['insert', ['$5,000']],
      ],
    );
    assert.equal(amendmentGist('Page 2, line 23:\n    Delete "$2,000"\n    Insert "$5,000"\n'), '“$2,000” → “$5,000”');
  });
  it('reads instructions quoted inside an amendment to an amendment', () => {
    const hunks = parseAmendment(
      'Page 1, insert before line 1 of the amendment:\n     "Page 40, line 24:\n         Delete "676,510,600"\n         Insert "680,510,600"\n\n     Page 70, line 30:\n         Delete all material."',
    );
    assert.deepEqual(
      hunks.map((h) => [h.where, h.parts.map((p) => p.kind)]),
      [
        ['Page 1, insert before line 1 of the amendment', []],
        ['Page 40, line 24', ['delete', 'insert']],
        ['Page 70, line 30', ['delete']],
      ],
    );
  });
  it('tells new and removed words from existing law, across print lines', () => {
    assert.deepEqual(spans('or \x10for\x11 \x10President\x11 [ONE YEAR] on'), [
      { text: 'or ' },
      { text: 'for President', mark: 'new' },
      { text: ' ' },
      { text: 'ONE YEAR', mark: 'old' },
      { text: ' on' },
    ]);
  });
  it('keeps text it cannot read as a note', () => {
    const [h] = parseAmendment('Amendment No. 17 was published in House Journal Supplement No. 7.');
    assert.deepEqual(
      h!.parts.map((p) => [p.kind, flat(p.text)]),
      [['note', ['Amendment No. 17 was published in House Journal Supplement No. 7.']]],
    );
  });
});

describe('timeline', () => {
  const action = (code: string, text: string, date: string, chamber: 'H' | 'S' = 'H'): BillAction => ({
    code,
    text,
    date,
    chamber,
  });
  const amendment = (number: number, sub: number | null, outcome: string): Amendment =>
    ({
      id: `a${number}.${sub}`,
      chamber: 'H',
      number,
      sub,
      date: '2025-04-25',
      offeredBy: 'Representative Bynum',
      outcome,
      text: '',
    }) as Amendment;
  const vote = (id: string, title: string, y: number, n: number, number: number | null, date = '2025-04-25'): VoteRow =>
    ({ id, title, y, n, e: 0, a: 0, chamber: 'H', date, amendment: number, subAmendment: null }) as VoteRow;
  const actions = [
    action('001', 'READ THE FIRST TIME - REFERRALS', '2025-01-22'),
    action('091', 'STA, FIN', '2025-01-22'),
    action('002', 'STA RPT CS(STA) 4DP 2DNP', '2025-04-11'),
    action('063', 'DP: CARRICK, HOLLAND, STORY,', '2025-04-11'),
    action('063', 'HIMSCHOOT', '2025-04-11'),
    action('130', 'AM NO 11 OFFERED', '2025-04-25'),
    action('057', 'AM 1 TO AM 11 ADOPTED UC', '2025-04-25'),
    action('013', 'AM NO 11 AS AMD FAILED Y14 N23 E3', '2025-04-25'),
    action('020', 'PASSED Y39 E1', '2025-04-28'),
    action('038', 'VETOED BY GOVERNOR 7/9/26', '2026-07-10'),
  ];
  const events = timeline({
    actions,
    amendments: [amendment(11, null, 'failed'), amendment(11, 1, 'adopted')],
    votes: [
      vote('v1', 'HB 16\nAmendment No. 11', 14, 23, 11),
      vote('v2', 'HB 16\nThird Reading\nFinal Passage', 39, 0, null, '2025-04-28'),
    ],
  });
  it('joins actions, amendments and votes, each once, amendments where they were decided', () => {
    assert.deepEqual(
      events.map((e) => [e.date, e.title, e.vote?.id ?? null, e.detail ?? null]),
      [
        ['2025-01-22', 'Introduced in the House', null, 'Sent to State Affairs and Finance'],
        ['2025-04-11', 'State Affairs Committee rewrote it and sent it on', null, '4 do pass'],
        ['2025-04-25', 'Amendment 11.1 adopted', null, null],
        ['2025-04-25', 'Amendment 11 (as amended) failed', 'v1', null],
        ['2025-04-28', 'Passed the House', 'v2', null],
        ['2026-07-09', 'Vetoed by the governor', null, null],
      ],
    );
    assert.equal(events[3]!.amendment?.id, 'a11.null');
  });
  it('groups only long runs of amendments', () => {
    assert.equal(grouped(events).length, events.length);
    const run = Array.from({ length: 4 }, () => events[2]!);
    assert.equal(grouped(run).length, 1);
  });
  it('reads who won a motion to undo a vote, not how that vote went', () => {
    const titles = (text: string) =>
      timeline({ actions: [action('125', text, '2025-04-15')], amendments: [], votes: [] })[0]!.title;
    assert.equal(titles('RESCIND ACTION (FAILING) AM 51 PASSED Y28 N12'), 'Vote on amendment 51 undone, reopening it');
    assert.equal(
      titles('RESCIND ACTION (ADOPTING) AM 1 FAILED Y20 N20'),
      'Motion to undo the vote on amendment 1 failed',
    );
  });
  it('knows a bill passed by both chambers in different versions is dead', () => {
    const of = (...last: BillAction[]) =>
      billStatus(
        {
          actions: [
            action('020', 'PASSED Y21 N19', '2025-05-01'),
            action('020', 'PASSED Y17 N3', '2025-05-10', 'S'),
            action('083', 'TRANSMITTED TO (H) AS AMENDED', '2025-05-10', 'S'),
            ...last,
          ],
          legislature: 34,
          vetoed: null,
        },
        '2027-03-01',
      )?.text;
    assert.equal(of(), 'Did not pass; the House and Senate never agreed on one version');
    assert.equal(of(action('074', 'CC REPORT FAILED Y19 N19 E2', '2025-05-12')), of());
    assert.equal(of(action('026', 'CONCUR AM OF (S) Y30 N9', '2025-05-12')), 'Passed the House and Senate');
  });
  it('says where a bill stands', () => {
    const at = (n: number, today = '2025-06-01') =>
      billStatus({ actions: actions.slice(0, n), legislature: 34, vetoed: null }, today)?.text;
    assert.equal(at(2), 'In House State Affairs Committee');
    assert.equal(at(3), 'In House Finance Committee');
    assert.equal(at(3, '2027-03-01'), 'Did not pass; ended in House Finance Committee');
    assert.equal(at(9), 'Passed the House');
    assert.equal(at(10), 'Vetoed by the governor');
  });
});

it('starts a sponsor statement at its first sentence', () => {
  const body = statementBody(
    'Representative Ann Lee\nSession: State Capitol Room 1 Juneau, AK 99801 (907) 465-0000\nSponsor Statement\nHouse Bill 1\n\nAlaska has long had some of the strongest campaign finance laws in\nthe nation, and this bill would bring them back.\n',
  );
  assert.deepEqual(body, [
    'Alaska has long had some of the strongest campaign finance laws in the nation, and this bill would bring them back.',
  ]);
});

describe('finding a voter', () => {
  const v = (name: string, district: string, party: string) => ({ name, district, party });
  const all = [
    v('Jonathan Kreiss-Tomkins', '35', 'D'),
    v('Cathy Tilton', '12', 'R'),
    v('Louise Stutes', '1', 'R'),
    v('Bryce Edgmon', '37', 'N'),
    v('Peter Micciche', 'O', 'R'),
  ];
  const names = (q: string) =>
    findVoters(all, q, (p) => ({ R: 'Republican', D: 'Democrat', N: 'Nonpartisan' })[p!]!).map(
      (m) => m.name.split(' ')[0],
    );
  it('matches names, districts and parties by their first letters', () => {
    assert.deepEqual(names('tomk'), ['Jonathan']);
    assert.deepEqual(names('cathy t'), ['Cathy']);
    assert.deepEqual(names('republican'), ['Cathy', 'Louise', 'Peter']);
    assert.deepEqual(names('nonpartisan'), ['Bryce']);
    assert.deepEqual(names('rep mic'), ['Peter']);
    assert.deepEqual(names('zzz'), []);
    assert.equal(names(' ').length, 5);
  });
  it('matches a district number exactly', () => assert.deepEqual(names('1'), ['Louise']));
});

describe('the step that settled a status', () => {
  const act = (code: string, text: string, date: string): BillAction =>
    ({ code, text, date, chamber: 'H' }) as BillAction;
  const at = (actions: BillAction[]) => {
    const status = billStatus({ actions, legislature: 34, vetoed: null }, '2025-06-01');
    return statusEvent(timeline({ actions, votes: [], amendments: [] }), status, actions)?.title;
  };
  const intro = act('001', 'READ THE FIRST TIME - REFERRALS', '2025-01-22');
  const sent = act('091', 'STA, FIN', '2025-01-22');
  it('is the matching step', () =>
    assert.equal(
      at([intro, sent, act('036', 'BECAME LAW W/O SIGNATURE', '2025-05-01')]),
      'Became law without the governor’s signature',
    ));
  it('is the introduction when the referral was told there', () =>
    assert.equal(at([intro, sent]), 'Introduced in the House'));
});
