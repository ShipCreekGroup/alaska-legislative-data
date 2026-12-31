// Reads floor amendments and roll calls out of a day's House or Senate
// Journal. Pure text in, plain objects out: no network and no IDs.
//
// The API has no endpoint for amendments; the Journal is their authoritative
// source. It prints each amendment in full, who offered it, and what became of
// it, and each roll call with the question put and the result.
import { parseAmendmentNumber, type AmendmentNumber } from './clean.ts';

export interface JournalAmendment {
  /** eg 'HB 16'; null when the Journal gave no bill heading. */
  bill: string | null;
  amendment: AmendmentNumber;
  /** As printed, eg 'Representative Saddler' or 'Senators Olson, Revak'. */
  offeredBy: string;
  text: string | null;
  outcome: AmendmentOutcome | null;
}

export type AmendmentOutcome = 'adopted' | 'failed' | 'withdrawn' | 'tabled' | 'out of order';

export interface JournalRollCall {
  bill: string | null;
  /** The same lines as the API's vote title, eg 'CSHB 16(STA)\nSecond Reading\nAmendment No. 1'. */
  title: string;
  yeas: number;
  nays: number;
  /** eg 'Shall Amendment No. 1 be adopted?' */
  question: string | null;
  /** eg 'And so, Amendment No. 1 was not adopted.' */
  outcome: string | null;
  /** What the Journal prints from the item's start through its result. */
  excerpt: string;
}

/** The fate of an amendment offered earlier, eg on another day and tabled until now. */
export interface JournalLaterOutcome {
  bill: string;
  amendment: AmendmentNumber;
  outcome: AmendmentOutcome;
}

export interface ParsedJournal {
  amendments: JournalAmendment[];
  laterOutcomes: JournalLaterOutcome[];
  rollCalls: JournalRollCall[];
}

/**
 * Journal text as published: padding, bold and centering codes removed.
 * \x10 ... \x11 stays, as in bill text: it underlines what an amendment adds
 * to existing law, which can't be told apart otherwise.
 */
export function cleanJournalText(raw: string): string {
  return (
    raw
      .replace(/\r\n?/g, '\n')
      .replace(/\t/g, '     ')
      // oxlint-disable-next-line no-control-regex -- the Journal's own formatting codes
      .replace(/[\x00-\x09\x0b-\x0f\x12-\x1f]/g, '')
      .replace(/[ \u00a0]+$/gm, '')
      .replace(/\n{3,}/g, '\n\n')
      .replace(/^\n+|\n+$/g, '')
  );
}

const BILL = /\b([HS](?:JR|CR|SCR|CSR|B|R))\s*(\d{1,4})\b/;
const HEADING = /^\s*([HS](?:JR|CR|SCR|CSR|B|R))\s+(\d{1,4})\s*$/;
const TALLY = /^\s*YEAS:\s*(\d+|-+)\s+NAYS:\s*(\d+|-+)/;
const AMENDMENT = String.raw`(?:(?:\d+(?:st|nd|rd|d|th) )?(?:Corrected |Revised |Substitute |Replacement )?Amendment (?:to (?:\d+(?:st|nd|rd|d|th) )?(?:Corrected |Revised )?Amendment )?No\. ?\d+(?: as amended)?)`;
const AMENDMENT_REF = String.raw`${AMENDMENT}(?: to ${AMENDMENT})?`;
const MEMBER = String.raw`(?:Representatives?|Senators?|President|Speaker|The Rules Committee|The Finance Committee)`;

const OFFERED_BY = new RegExp(
  String.raw`(${AMENDMENT_REF})(?: \([^)]*\))?(?: by [^.:]+?)? (?:was|were) offered by (?:the )?(.+?)(?::|\.$|$)`,
  'i',
);
const OFFERED = new RegExp(String.raw`(?:^|[.,] )(${MEMBER} [^.]*?),? offered (${AMENDMENT_REF})(?::|\.$|$)`, 'i');
const MOVED = new RegExp(
  String.raw`(?:^|[.,] )(${MEMBER} [^.]*?),? moved (?:for the adoption of|and asked unanimous consent (?:for the adoption of|to adopt)|to adopt) (?:an |the )?(${AMENDMENT_REF}):$`,
  'i',
);
const PROCEEDINGS = new RegExp(
  String.raw`^(?:${MEMBER} .*\b(?:moved|objected|objections?|withdr[ae]w|rose|stated|declared|requested|placed|lifted|offered|called|abstain|ruled|raised|appealed|cautioned)\b|The (?:question|Speaker|President|presence|motion|Senate|House|amendment)\b|And so\b|Objections? (?:was|were)\b|There being\b|Without objection\b|${AMENDMENT_REF} (?:(?:was|were) (?!published)|\(page))`,
  'i',
);
const OUTCOMES: Array<[RegExp, AmendmentOutcome]> = [
  [/^,? ?(?:was|were) not (?:adopted|passed)|^,? ?(?:failed|was defeated)/i, 'failed'],
  [/^,? ?(?:was|were) (?:adopted|passed)|^,? ?passed the (?:Senate|House)/i, 'adopted'],
  [/^,? ?(?:was|were) withdrawn/i, 'withdrawn'],
  [/^,? ?(?:was|were) tabled/i, 'tabled'],
  [/^,? ?(?:was|were) (?:ruled |not in order|out of order)/i, 'out of order'],
];

/** Some Journals leave no blank line between an amendment and the motion on it. */
const MOTION = /^(?:Representative|Senator) [A-Z][\w.' -]* (?:moved|objected)\b/;

interface Paragraph {
  start: number;
  end: number;
  /** On one line, single spaced. */
  flat: string;
}

export function parseJournal(text: string): ParsedJournal {
  const lines = text.split('\n');
  const amendments: JournalAmendment[] = [];
  const laterOutcomes: JournalLaterOutcome[] = [];
  let undecided: JournalRollCall[] = [];
  const rollCalls: JournalRollCall[] = [];
  let bill: string | null = null;
  /** The first line of what's being decided: a bill heading or the line after the last result. */
  let itemStart = 0;
  let latest = new Map<string, { record: JournalAmendment; line: number }>();

  const paragraphs = split(lines);
  for (let i = 0; i < paragraphs.length; i++) {
    const p = paragraphs[i]!;

    for (let n = p.start; n < p.end; n++) {
      const h = HEADING.exec(lines[n]!);
      if (!h) continue;
      const next = `${h[1]} ${Number(h[2])}`;
      // Older Journals repeat the heading at the top of each page.
      if (next === bill) continue;
      bill = next;
      // A vote's title can hold the bill alone on a line; the question is above it.
      if (lines.slice(n + 1, n + 7).some((l) => TALLY.test(l))) continue;
      itemStart = n;
      undecided = [];
      latest = new Map();
    }

    const tally = lines.slice(p.start, p.end).findIndex((l) => TALLY.test(l));
    if (tally >= 0) {
      const at = p.start + tally;
      const m = TALLY.exec(lines[at]!)!;
      const { title, titleStart } = titleAbove(lines, at);
      const named = BILL.exec(title.split('\n')[0] ?? '');
      const votedBill = named ? `${named[1]} ${Number(named[2])}` : null;
      let last = i;
      for (let k = i + 1; k < Math.min(i + 10, paragraphs.length); k++) {
        if (tallyIn(lines, paragraphs[k]!)) break;
        if (/^And so\b/i.test(paragraphs[k]!.flat)) {
          last = k;
          break;
        }
      }
      const outcome = last > i ? paragraphs[last]!.flat : null;
      if (outcome) for (const half of undecided) half.outcome = outcome;
      const amendment = parseAmendmentNumber(title);
      const offered = amendment && latest.get(keyOf(amendment));
      if (offered && votedBill) offered.record.bill = votedBill;
      const start = Math.min(offered?.line ?? itemStart, titleStart);
      rollCalls.push({
        bill: votedBill,
        title,
        yeas: Number(m[1]) || 0,
        nays: Number(m[2]) || 0,
        question: questionIn(lines, Math.max(start, titleStart - 60), titleStart),
        outcome,
        excerpt: dedent(lines.slice(start, paragraphs[last]!.end)),
      });
      // A joint session prints each chamber's roll call before the one result, so both share the item's start.
      if (outcome) {
        itemStart = paragraphs[last]!.end;
        undecided = [];
      } else undecided.push(rollCalls.at(-1)!);
    }

    const offer = readOffer(p.flat);
    if (offer) {
      const next = paragraphs.findIndex(
        (q, k) => k > i && (PROCEEDINGS.test(q.flat) || tallyIn(lines, q) || readOffer(q.flat) !== null),
      );
      const end = next < 0 ? paragraphs.length : next;
      const bodyLines = lines.slice(p.end, paragraphs[end - 1]!.end).filter((l) => l.trim() !== bill);
      const record: JournalAmendment = {
        bill,
        amendment: offer.amendment,
        offeredBy: offer.by,
        text: dedent(bodyLines) || null,
        outcome: null,
      };
      amendments.push(record);
      latest.set(keyOf(offer.amendment), { record, line: p.start });
    }

    for (const { amendment, outcome } of outcomesIn(p.flat)) {
      const found = latest.get(keyOf(amendment));
      if (found) found.record.outcome = outcome;
      else if (bill) laterOutcomes.push({ bill, amendment, outcome });
      // An amendment settled without a roll call isn't what the next vote is about.
      if (tally < 0) itemStart = Math.max(itemStart, p.end);
    }
  }
  return { amendments, laterOutcomes, rollCalls };
}

function keyOf(a: AmendmentNumber): string {
  return `${a.number}/${a.sub ?? ''}`;
}

function split(lines: string[]): Paragraph[] {
  const out: Paragraph[] = [];
  let start = -1;
  const close = (end: number) => {
    if (start >= 0) out.push({ start, end, flat: flatten(lines.slice(start, end)) });
    start = -1;
  };
  lines.forEach((l, n) => {
    // An offer ends at its colon even when the amendment follows with no blank line.
    if (!l.trim()) close(n);
    else {
      if (start >= 0 && MOTION.test(l)) close(n);
      if (start < 0) start = n;
      if (HEADING.test(l) || (/:\s*$/.test(l) && readOffer(flatten(lines.slice(start, n + 1))))) close(n + 1);
    }
  });
  close(lines.length);
  return out;
}

function flatten(lines: string[]): string {
  return lines
    .map((l) => l.trim())
    .join(' ')
    .replace(/\s+/g, ' ');
}

function dedent(lines: string[]): string {
  return lines
    .join('\n')
    .replace(/\n{3,}/g, '\n\n')
    .replace(/^\n+|\s+$/g, '');
}

function tallyIn(lines: string[], p: Paragraph): boolean {
  return lines.slice(p.start, p.end).some((l) => TALLY.test(l));
}

function readOffer(flat: string): { amendment: AmendmentNumber; by: string } | null {
  const passive = OFFERED_BY.exec(flat);
  if (passive) return offer(passive[1]!, passive[2]!);
  const active = OFFERED.exec(flat) ?? MOVED.exec(flat);
  return active ? offer(active[2]!, active[1]!) : null;
}

function offer(ref: string, by: string) {
  const amendment = parseAmendmentNumber(ref);
  return (
    amendment && {
      amendment,
      by: by
        .trim()
        .replace(/ objected and$/, '')
        .replace(/(\w-) (?=[A-Z])/g, '$1'),
    }
  );
}

function outcomesIn(flat: string): Array<{ amendment: AmendmentNumber; outcome: AmendmentOutcome }> {
  const out: Array<{ amendment: AmendmentNumber; outcome: AmendmentOutcome }> = [];
  for (const m of flat.matchAll(new RegExp(AMENDMENT_REF, 'gi'))) {
    const amendment = parseAmendmentNumber(m[0]);
    if (!amendment) continue;
    const after = flat.slice(m.index + m[0].length);
    const hit = OUTCOMES.find(([re]) => re.test(after));
    if (hit) out.push({ amendment, outcome: hit[1] });
    else if (/\bwithdraw (?:the )?$/i.test(flat.slice(0, m.index)) && /without objection|no objection/i.test(after))
      out.push({ amendment, outcome: 'withdrawn' });
  }
  return out;
}

function titleAbove(lines: string[], tally: number): { title: string; titleStart: number } {
  let end = tally;
  while (end > 0 && !lines[end - 1]!.trim()) end--;
  let start = end;
  while (start > 0 && lines[start - 1]!.trim() && !/result:\s*$/i.test(lines[start - 1]!)) start--;
  const title = lines
    .slice(start, end)
    .map((l) => l.trim())
    .join('\n');
  return { title, titleStart: start };
}

function questionIn(lines: string[], from: number, to: number): string | null {
  const flat = flatten(lines.slice(from, to));
  const at = Math.max(flat.lastIndexOf('The question being'), flat.lastIndexOf('The question to be reconsidered'));
  if (at < 0) return null;
  const m = /^[^:,"“]*[:,]?\s*["“]?(.+\?)["”]?/.exec(flat.slice(at));
  return m ? m[1]! : null;
}

/** Sittings that run past midnight, or for days, print votes under another date than the API gives them. */
const MAX_DAYS_APART = 7;

/**
 * Pairs votes with the Journal's roll calls. The Journal doesn't print vote
 * numbers, so a pair must have the same title and the same yeas and nays;
 * the nearest day wins. A vote with no such roll call is left out rather than
 * guessed at. All of one chamber in one legislature.
 */
export function matchRollCalls<V extends VoteToMatch, R extends RollCallToMatch>(
  votes: V[],
  rollCalls: R[],
): Map<V, R> {
  const key = (x: VoteToMatch) => `${(x.title ?? '').toLowerCase().replace(/[^a-z0-9]/g, '')} ${x.yeas}-${x.nays}`;
  const byKey = new Map<string, R[]>();
  for (const r of rollCalls) byKey.set(key(r), [...(byKey.get(key(r)) ?? []), r]);

  const pairs: Array<{ vote: V; rollCall: R; apart: number }> = [];
  for (const vote of votes) {
    if (vote.date === null) continue;
    for (const rollCall of byKey.get(key(vote)) ?? []) {
      const apart = Math.abs(Date.parse(vote.date) - Date.parse(rollCall.date)) / 86_400_000;
      if (apart <= MAX_DAYS_APART) pairs.push({ vote, rollCall, apart });
    }
  }
  pairs.sort((a, b) => a.apart - b.apart); // stable, so same-day pairs keep the order they were taken in
  const out = new Map<V, R>();
  const used = new Set<R>();
  for (const { vote, rollCall } of pairs) {
    if (out.has(vote) || used.has(rollCall)) continue;
    out.set(vote, rollCall);
    used.add(rollCall);
  }
  return out;
}

export interface VoteToMatch {
  title: string | null;
  yeas: number;
  nays: number;
  /** yyyy-mm-dd */
  date: string | null;
}

export interface RollCallToMatch extends VoteToMatch {
  date: string;
}
