// A bill's story in plain English: the Legislature's recorded actions, with the votes and
// amendments they refer to. Steps few readers need (calendars, fiscal notes, cosponsors) are kept
// but marked minor, so pages can hide them.
import { amendmentNo, voteKind, voteMotion, type VoteKind } from './motion.ts';
import type { Amendment, Bill, BillAction, Chamber, VoteRow } from './types.ts';

export interface TimelineEvent {
  date: string | null;
  /** 'G' for the governor, 'J' for the House and Senate in joint session. */
  place: Chamber | 'G' | 'J';
  title: string;
  detail?: string;
  tone?: 'good' | 'bad';
  minor: boolean;
  vote?: VoteRow;
  amendment?: Amendment;
  /** The action it came from, so a bill's status can point here. */
  action?: BillAction;
  /** The Legislature's own wording, eg 'AM NO 1 FAILED Y17 N21'. */
  record?: string;
}

export interface BillStatus {
  text: string;
  date: string | null;
  tone?: 'good' | 'bad';
  /** The action that settled it; its event in the timeline has the details. */
  action?: BillAction;
}

const COMMITTEES: Record<string, string> = {
  STA: 'State Affairs',
  FIN: 'Finance',
  JUD: 'Judiciary',
  'L&C': 'Labor & Commerce',
  RES: 'Resources',
  TRA: 'Transportation',
  EDC: 'Education',
  EDU: 'Education',
  HSS: 'Health & Social Services',
  HES: 'Health, Education & Social Services',
  CRA: 'Community & Regional Affairs',
  RLS: 'Rules',
  FSH: 'Fisheries',
  ENE: 'Energy',
  MLV: 'Military & Veterans’ Affairs',
  TRB: 'Tribal Affairs',
  AET: 'Arctic Policy, Economic Development & Tourism',
  WTR: 'World Trade',
  O_G: 'Oil & Gas',
  'O&G': 'Oil & Gas',
};
export const committeeName = (code: string) => COMMITTEES[code.trim()] ?? code.trim();
const house = (c: Chamber | 'G' | 'J') => (c === 'H' ? 'House' : c === 'S' ? 'Senate' : 'Governor');
const names = (codes: string[]) => {
  const n = codes.map(committeeName);
  return n.length < 3 ? n.join(' and ') : `${n.slice(0, -1).join(', ')} and ${n.at(-1)}`;
};

const referrals = (text: string) =>
  text
    .replace(/^REFERRALS\s*-?\s*/, '')
    .split(/[,.]/)
    .map((s) => s.trim())
    .filter(Boolean);

const RECOMMENDATION: Record<string, string> = {
  DP: 'do pass',
  DNP: 'do not pass',
  NR: 'no recommendation',
  AM: 'amend it',
};

// Unanimous votes often leave out the nays: 'PASSED Y39 E1'.
const TALLY = /\bY(\d+|-)(?:\s+N(\d+|-))?(?=\s|$)/;

function tallyOf(text: string): [number, number] | null {
  const m = TALLY.exec(text);
  if (m) return [Number(m[1]) || 0, Number(m[2]) || 0];
  const allNay = /\bN(\d+)(?=\s|$)/.exec(text);
  return allNay && [0, Number(allNay[1])];
}

/** '7/9/26', or '4/3' in the year it was recorded. */
function dateIn(text: string, recorded: string): string {
  const m = /\b(\d{1,2})\/(\d{1,2})(?:\/(\d{2,4}))?\b/.exec(text);
  if (!m) return recorded;
  const pad = (s: string) => s.padStart(2, '0');
  const century = recorded.slice(0, 2);
  const md = `${pad(m[1]!)}-${pad(m[2]!)}`;
  if (m[3]) return `${m[3].length === 2 ? century + m[3] : m[3]}-${md}`;
  const year = Number(recorded.slice(0, 4));
  return `${md > recorded.slice(5) ? year - 1 : year}-${md}`;
}

const chapter = (text: string) => {
  const m = /CHAPTER (\d+) ([A-Z ]*?SLA) (\d+)/.exec(text);
  return m && `Chapter ${m[1]}, ${m[2]} ${m[3]!.length === 2 ? (Number(m[3]) > 50 ? '19' : '20') + m[3] : m[3]}`;
};

/** 'READ THE SECOND TIME' -> 'Read the second time' */
const sentence = (s: string) => {
  const t = s
    .replace(/^\.\.\./, '')
    .toLowerCase()
    .replace(/\bams\b/g, 'amendments')
    .replace(/\bam no\b/g, 'amendment')
    .replace(/\b(?:mon|tues|wednes|thurs|fri|satur|sun)day\b/g, (d) => d.charAt(0).toUpperCase() + d.slice(1));
  return t.charAt(0).toUpperCase() + t.slice(1);
};

type Basic = Omit<TimelineEvent, 'date' | 'place' | 'record' | 'minor'> & {
  /** The code isn't known here; a matching vote names the action better. */
  unnamed?: true;
  date?: string;
  place?: 'G' | 'J';
  minor?: boolean;
};

const OVERRIDE_RULE = 'Takes 40 of the 60 legislators, or 45 for spending and taxes';

const KIND: Record<string, VoteKind> = {
  '020': 'passage',
  '024': 'passage',
  '060': 'passage',
  '026': 'concur',
  '027': 'concur',
  '032': 'conference',
  '058': 'conference',
  '074': 'conference',
  '126': 'reserve',
  '061': 'effective-date',
  '062': 'effective-date',
};
/** How badly a vote's kind suits an action: two votes on a day can have the same count. */
function misnamed(a: BillAction, v: VoteRow): number {
  const kind = voteKind(v.title);
  if (a.code === '125' || a.code === '124') return Number(!/rescind/i.test(v.title ?? ''));
  if (a.code in KIND) return Number(KIND[a.code] !== kind);
  return amendmentNumber(a.text) ? Number(kind !== 'amendment') : Number(kind !== 'other');
}

const isOverride = (a: BillAction) =>
  a.code === '039' || a.code === '040' || /OVERRIDDEN|VETO.* SUSTAINED/.test(a.text);

/** 'RESCIND ACTION (FAILING) AM 51 PASSED': the word in parentheses is about the earlier vote. */
function didFail(text: string): boolean {
  const t = text.replace(/\((?:FLD|FAILING|ADP|ADOPTING)\)\s*(?=AM|PASSAGE)/, '');
  if (/FAIL|\bFLD\b|\bNOT\b/.test(t)) return true;
  const n = tallyOf(t);
  return !!n && n[0] <= n[1];
}

/** What one action means. Amendments and committee reports are handled apart, as they take several actions. */
function describe(a: BillAction, seen: Set<Chamber>): Basic {
  const c = house(a.chamber);
  switch (a.code) {
    case '020':
      return { title: `Passed the ${c}`, tone: 'good' };
    case '060':
      return { title: `Failed to pass the ${c}`, tone: 'bad' };
    case '024':
      return /FAIL/.test(a.text)
        ? { title: `Failed in the ${c} on a second vote`, tone: 'bad' }
        : { title: `Passed the ${c} again, on reconsideration`, tone: 'good' };
    case '026':
      return /FAIL/.test(a.text)
        ? { title: `${c} rejected the other chamber’s changes`, tone: 'bad' }
        : { title: `${c} agreed to the ${c === 'House' ? 'Senate' : 'House'}’s changes`, tone: 'good' };
    case '027':
      return { title: `${c} rejected the ${c === 'House' ? 'Senate' : 'House'}’s changes`, tone: 'bad' };
    case '028':
      return /FAIL/.test(a.text)
        ? { title: `${c} refused to give up its changes`, tone: 'bad' }
        : { title: `${c} gave up its changes`, tone: 'good' };
    case '029':
      return { title: `${c} named members to a conference committee to settle the differences` };
    case '032':
    case '058':
    case '074':
      return /FAIL|FLD/.test(a.text)
        ? { title: `${c} rejected the conference committee’s version`, tone: 'bad' }
        : { title: `${c} passed the conference committee’s version`, tone: 'good' };
    case '125': {
      const n = /\bAM (?:NO )?(\d+)(?: TO AM (?:NO )?(\d+))?/.exec(a.text);
      if (!n) break;
      const no = n[2] ? `${n[2]}.${n[1]}` : n[1];
      if (/WITHDRAWN/.test(a.text))
        return { title: `Motion to undo the vote on amendment ${no} withdrawn`, minor: true };
      return didFail(a.text)
        ? { title: `Motion to undo the vote on amendment ${no} failed`, tone: 'bad' }
        : { title: `Vote on amendment ${no} undone, reopening it` };
    }
    case '101':
      return { title: 'Not introduced' };
    case '033':
      return { title: 'Sent to the governor', place: 'G', date: dateIn(a.text, a.date) };
    case '034':
      return {
        title: 'Signed into law',
        detail: chapter(a.text) ?? undefined,
        tone: 'good',
        place: 'G',
        date: dateIn(a.text, a.date),
      };
    case '036':
      return {
        title: 'Became law without the governor’s signature',
        detail: chapter(a.text) ?? undefined,
        tone: 'good',
        place: 'G',
        date: dateIn(a.text, a.date),
      };
    case '035':
      return { title: 'Governor vetoed parts of the spending', place: 'G', tone: 'bad' };
    case '038':
      return { title: 'Vetoed by the governor', tone: 'bad', place: 'G', date: dateIn(a.text, a.date) };
    case '039':
      return { title: 'Too few votes to override the veto', detail: OVERRIDE_RULE, tone: 'bad', place: 'J' };
    case '040':
      return { title: 'Legislature overrode the veto', detail: OVERRIDE_RULE, tone: 'good', place: 'J' };
    case '037':
    case '068':
      return { title: 'Adopted and filed', tone: 'good', date: dateIn(a.text, a.date) };
    case '053':
      return { title: 'Withdrawn by its sponsor', tone: 'bad' };
    case '052':
      return { title: 'Sponsor replaced the bill with a new version' };
    case '061':
      return { title: 'Effective date failed, so the bill would take effect 90 days after becoming law', minor: true };
    case '062':
      return { title: 'Effective date approved', minor: true };
    case '041': {
      return /\d/.test(a.text)
        ? { title: 'Takes effect', detail: sentence(a.text.replace(/^EFFECTIVE DATE\(S\) OF LAW\s*/, '')), minor: true }
        : { title: sentence(a.text), minor: true };
    }
    case '092':
    case '100': {
      const who = a.text.replace(/^.*?SPONSOR\(S\):\s*/, '');
      return /^(CO|CROSS )SPONSOR/.test(a.text)
        ? { title: `${who.includes(',') ? 'New cosponsors' : 'New cosponsor'}: ${properNames(who)}`, minor: true }
        : { title: sentence(a.text), minor: true };
    }
    case '001':
    case '121':
      return seen.size && !seen.has(a.chamber) ? { title: `Arrived in the ${c}` } : { title: `Introduced in the ${c}` };
  }
  return {
    title: sentence(a.text.replace(/\s+Y(\d+|-)( .*)?$/, '')),
    minor: !tallyOf(a.text) || /EFFECTIVE DATE|COURT RULE/.test(a.text),
    unnamed: true,
  };
}

/** 'GRAY-JACKSON, G.NELSON' -> 'Gray-Jackson, G.Nelson' */
export const properNames = (s: string) =>
  s
    .toLowerCase()
    .replace(/(^|[^\p{L}'’])(\p{L})/gu, (_, b: string, l: string) => b + l.toUpperCase())
    .replace(/\bMc(\p{L})/gu, (_, l: string) => 'Mc' + l.toUpperCase());

export function timeline(b: Pick<Bill, 'actions' | 'votes' | 'amendments'>): TimelineEvent[] {
  const events: TimelineEvent[] = [];
  const votes = new Set(b.votes);
  const amendments = new Set(b.amendments);
  const offered = new Map<string, TimelineEvent>();
  /** Offered, and not yet decided by a later action. */
  const open = new Set<TimelineEvent>();
  const seen = new Set<Chamber>();
  let law = false;

  const takeVote = (a: BillAction): VoteRow | undefined => {
    const t = tallyOf(a.text);
    if (!t) return undefined;
    const days = (v: VoteRow) => Math.abs(Date.parse(v.date ?? a.date) - Date.parse(a.date)) / 86_400_000;
    const amendment = amendmentNumber(a.text);
    // 'Table amendment 3' is about an amendment but isn't the vote on it.
    const on = (v: VoteRow) => (amendment || voteKind(v.title) === 'amendment' ? v : null);
    const fits = (v: VoteRow) =>
      (on(v)?.amendment ?? null) === (amendment?.number ?? null) &&
      (on(v)?.subAmendment ?? null) === (amendment?.sub ?? null)
        ? 0
        : 1;
    const found = [...votes]
      .filter((v) => v.chamber === a.chamber && v.y === t[0] && v.n === t[1] && days(v) <= 3)
      .sort(
        (x, y) => fits(x) - fits(y) || misnamed(a, x) - misnamed(a, y) || days(x) - days(y) || x.id.localeCompare(y.id),
      )[0];
    if (found) votes.delete(found);
    return found;
  };

  /** A veto's fate is decided by both chambers together, in one action but two roll calls. */
  const takeJointVote = (a: BillAction): VoteRow | undefined => {
    const both = [...votes].filter(
      (v) =>
        voteKind(v.title) === 'override' && Math.abs(Date.parse(v.date ?? '') - Date.parse(a.date)) <= 3 * 86_400_000,
    );
    const house = both.find((v) => v.chamber === 'H') ?? both[0];
    const t = tallyOf(a.text);
    if (!house || !t) return undefined;
    for (const v of both) votes.delete(v);
    return { ...house, y: t[0], n: t[1] };
  };

  for (let i = 0; i < b.actions.length; i++) {
    const a = b.actions[i]!;
    const last = events.at(-1);
    const n = amendmentNumber(a.text);

    const half = /^(SENATE|HOUSE) VOTE /.exec(a.text)?.[1];
    if (half) {
      const chamber = half === 'HOUSE' ? 'H' : 'S';
      const vote = takeVote({ ...a, chamber });
      events.push({ ...event(a, { title: `${house(chamber)} voted`, place: 'J' }), ...(vote && { vote }) });
      continue;
    }
    if (a.code === '091' && last) {
      const codes = referrals(a.text);
      if (/^(Introduced|Arrived)/.test(last.title)) last.detail = `Sent to ${names(codes)}`;
      else events.push(event(a, { title: `Sent to ${names(codes)}`, minor: true }));
      continue;
    }
    if (a.code === '063' && last?.title.includes('Committee')) {
      const [k, who] = a.text.includes(':') ? a.text.split(':') : [null, a.text];
      const count = who!.split(',').filter((x) => x.trim()).length;
      if (k === null) {
        // A long list of names runs into a second action.
        last.detail = last.detail?.replace(/\d+(?=\D*$)/, (x) => String(Number(x) + count));
        continue;
      }
      const say = `${count} ${RECOMMENDATION[k!.trim()] ?? k}`;
      last.detail = last.detail ? `${last.detail}, ${say}` : say;
      last.record += `\n${a.text}`;
      continue;
    }
    if (a.code === '002') {
      const m = /^(\S+) RPT(.*)$/.exec(a.text);
      const rewrote = /\bS?CS\b/.test(m?.[2] ?? '');
      events.push(
        event(a, {
          title: m
            ? `${committeeName(m[1]!)} Committee ${rewrote ? 'rewrote it and sent it on' : 'sent it on'}`
            : sentence(a.text),
        }),
      );
      continue;
    }
    if (a.code === '030' && last?.title.includes('conference committee')) {
      last.detail = properNames(a.text).replace('(Chair)', '(chair)');
      last.record += `\n${a.text}`;
      continue;
    }
    if (n && /^(011|012|013|057|130|131)$/.test(a.code)) {
      const key = `${a.chamber} ${n.number} ${n.sub ?? ''}`;
      const outcome = /NOT OFFERED/.test(a.text)
        ? 'not offered'
        : /WITHDRAWN/.test(a.text)
          ? 'withdrawn'
          : /FAILED/.test(a.text)
            ? 'failed'
            : /ADOPTED/.test(a.text)
              ? 'adopted'
              : /TABLED/.test(a.text)
                ? 'tabled'
                : null;
      const vote = takeVote(a);
      const before = offered.get(key);
      if (before && open.has(before)) {
        // Shown when decided, after any amendments to it.
        if (outcome || vote) {
          events.splice(events.indexOf(before), 1);
          before.date = a.date;
          events.push(before);
          open.delete(before);
        }
        if (/\bAS AMD?\b/.test(a.text)) before.title = before.title.replace(/^(Amendment [\d.]+)/, '$1 (as amended)');
        apply(before, outcome, vote);
        before.record += `\n${a.text}`;
        continue;
      }
      // A second decision, after the first was undone, is on the same text.
      const amendment =
        before?.amendment ??
        [...amendments].find((x) => x.chamber === a.chamber && x.number === n.number && x.sub === n.sub);
      if (amendment) amendments.delete(amendment);
      const e = event(a, {
        title: `Amendment ${amendmentNo(n)}${/\bAS AMD?\b/.test(a.text) ? ' (as amended)' : ''}`,
        minor: outcome === 'not offered',
      });
      if (amendment) e.amendment = amendment;
      apply(e, outcome ?? amendment?.outcome ?? null, vote);
      offered.set(key, e);
      if (!outcome && !vote) open.add(e);
      events.push(e);
      continue;
    }

    const isReading = a.code === '001' || a.code === '121';
    if (isReading && seen.has(a.chamber)) {
      const intro = events.find((e) => e.place === a.chamber && /^(Introduced|Arrived)/.test(e.title));
      if (intro) intro.record += `\n${a.text}`;
      continue;
    }
    const basic = describe(a, seen);
    if (isReading) seen.add(a.chamber);
    if (last?.place === 'J' && a.code === '020')
      Object.assign(basic, { title: 'Passed in joint session', place: 'J', detail: tallyOf(a.text)?.join('–') });
    if (/^03[46]$/.test(a.code)) law = true;
    if (a.code === '040' && law) basic.title = 'Legislature overrode the governor’s spending vetoes';
    const vote = isOverride(a) ? takeJointVote(a) : takeVote(a);
    if (vote && basic.unnamed) {
      const failed = didFail(a.text);
      basic.title = `${voteMotion(vote.title)}${failed ? ' failed' : ''}`;
      basic.tone = failed ? 'bad' : 'good';
    }
    events.push({ ...event(a, basic), ...(vote && { vote }) });
  }

  // Whatever the actions didn't mention still happened.
  for (const x of amendments) {
    const v = [...votes].find(
      (y) => y.chamber === x.chamber && y.amendment === x.number && (y.subAmendment ?? null) === x.sub,
    );
    if (v) votes.delete(v);
    const e: TimelineEvent = {
      date: x.date,
      place: x.chamber,
      title: `Amendment ${amendmentNo(x)}`,
      minor: false,
      amendment: x,
    };
    apply(e, x.outcome, v);
    insert(events, e);
  }
  for (const v of votes) {
    insert(events, {
      date: v.date,
      place: v.chamber,
      title: `Vote: ${voteMotion(v.title)}`,
      minor: /effective date|court rule/i.test(v.title ?? ''),
      vote: v,
    });
  }
  return events;
}

function event(a: BillAction, b: Basic): TimelineEvent {
  return {
    date: b.date ?? a.date,
    place: b.place ?? a.chamber,
    title: b.title,
    ...(b.detail && { detail: b.detail }),
    ...(b.tone && { tone: b.tone }),
    minor: b.minor ?? false,
    record: a.text,
    action: a,
  };
}

function apply(e: TimelineEvent, outcome: string | null, vote: VoteRow | undefined) {
  if (outcome) {
    e.title = `${e.title.replace(/ (failed|adopted|withdrawn|tabled|out of order|not offered)$/, '')} ${outcome}`;
    if (outcome === 'adopted') e.tone = 'good';
    else if (outcome === 'failed') e.tone = 'bad';
    else delete e.tone;
  }
  if (vote) e.vote = vote;
}

function insert(events: TimelineEvent[], e: TimelineEvent) {
  const n = e.amendment?.number;
  const beside = n
    ? events.findLastIndex((x) => x.place === e.place && x.date === e.date && x.amendment && x.amendment.number <= n)
    : -1;
  if (beside >= 0) {
    events.splice(beside + 1, 0, e);
    return;
  }
  let at = events.length;
  while (at > 0 && (events[at - 1]!.date ?? '') > (e.date ?? '9')) at--;
  events.splice(at, 0, e);
}

function amendmentNumber(text: string): { number: number; sub: number | null } | null {
  const sub = /\bAM (?:NO\.? ?)?(\d+) TO AM (?:NO\.? ?)?(\d+)/.exec(text);
  if (sub) return { number: Number(sub[2]), sub: Number(sub[1]) };
  const m = /^AM NO\.?\s*(\d+)/.exec(text);
  return m ? { number: Number(m[1]), sub: null } : null;
}

/** Runs of amendments on one day become one entry, so a long floor fight doesn't bury the rest. */
export type TimelineItem = TimelineEvent | { group: TimelineEvent[] };
export function grouped(events: TimelineEvent[]): TimelineItem[] {
  const out: TimelineItem[] = [];
  const isAmendment = (e: TimelineEvent) => /^Amendment \d/.test(e.title);
  for (const e of events) {
    const last = out.at(-1);
    if (isAmendment(e) && last && 'group' in last && last.group[0]!.place === e.place && last.group[0]!.date === e.date)
      last.group.push(e);
    else if (isAmendment(e)) out.push({ group: [e] });
    else out.push(e);
  }
  return out.flatMap((x) => ('group' in x && x.group.length < 4 ? x.group : [x]));
}

/** A legislature ends when the next one convenes, in January of the next odd year. */
export const legislatureEnded = (n: number, today: string) => today > `${1961 + (n - 1) * 2}-01-21`;

/** Where the bill stands, or how it ended; null when nothing says. */
export function billStatus(b: Pick<Bill, 'actions' | 'legislature' | 'vetoed'>, today: string): BillStatus | null {
  let status: BillStatus | null = null;
  let waiting: string[] = [];
  let decided = false;
  let law = false;
  /** One chamber passed the other's bill with changes, and they haven't agreed yet. */
  let unsettled = false;
  let current: BillAction | null = null;
  const passed = new Set<Chamber>();
  const reports = new Set<Chamber>();
  const set = (text: string, date: string | null, tone?: 'good' | 'bad') => {
    status = { text, date, ...(tone && { tone }), ...(current && { action: current }) };
  };
  for (const a of b.actions) {
    current = a;
    const c = house(a.chamber);
    const inCommittee = () =>
      set(waiting.length ? `In ${c} ${committeeName(waiting[0]!)} Committee` : `Waiting for a ${c} floor vote`, a.date);
    if (a.code === '091') {
      waiting = referrals(a.text);
      inCommittee();
    } else if (a.code === '002') {
      const from = a.text.split(' ')[0]!;
      waiting = waiting.filter((w) => w !== from);
      inCommittee();
    } else if (a.code === '004') {
      const code = a.text.split(' ')[0]!;
      if (/REMOVED|WAIVED/.test(a.text)) waiting = waiting.filter((w) => w !== code);
      else if (/ADDED/.test(a.text) && !waiting.includes(code)) waiting.push(code);
      inCommittee();
    } else if (a.code === '020' || (a.code === '024' && !/FAIL/.test(a.text))) {
      passed.add(a.chamber);
      set(passed.size > 1 ? 'Passed the House and Senate' : `Passed the ${c}`, a.date, 'good');
    } else if (a.code === '060' || a.code === '024') set(`Failed in the ${c}`, a.date, 'bad');
    else if (/^(026|028)$/.test(a.code) && !/FAIL/.test(a.text)) {
      unsettled = false;
      set('Passed the House and Senate', a.date, 'good');
    } else if (a.code === '083' && /AS AMENDED/.test(a.text) && passed.size > 1) {
      unsettled = true;
      set(`Waiting for the ${c === 'House' ? 'Senate' : 'House'} to accept the ${c}’s changes`, a.date);
    } else if (/^(026|027|028|029)$/.test(a.code)) {
      unsettled = true;
      set('The House and Senate disagree on the final version', a.date);
    } else if (/^(032|058|074)$/.test(a.code)) {
      const failed = /FAIL|FLD/.test(a.text);
      if (failed) reports.clear();
      else reports.add(a.chamber);
      unsettled = failed || reports.size < 2;
      if (failed) set(`${c} rejected the conference committee’s version`, a.date, 'bad');
      else if (!unsettled) set('Passed the House and Senate', a.date, 'good');
    } else if (a.code === '101') set('Not introduced', a.date);
    else if (/^(033|034|035|036|037|038|039|040|053|068)$/.test(a.code)) {
      decided = a.code !== '033';
      if (/^03[46]$/.test(a.code)) law = true;
      const d = describe(a, passed);
      if (a.code === '033') set('Awaiting the governor', d.date ?? a.date);
      else if (a.code === '040' && law) set('Became law; legislators overrode some spending vetoes', a.date, 'good');
      else if (a.code === '040') set('Became law over the governor’s veto', a.date, 'good');
      else if (a.code === '039')
        set(
          /PARTIAL/.test(a.text) ? 'Became law, but the governor cut some spending' : 'Vetoed; override failed',
          a.date,
          'bad',
        );
      else if (a.code === '035') set('Became law, but the governor cut some spending', a.date, 'good');
      else set(d.title, d.date ?? a.date, d.tone);
    }
  }
  if (!status) return b.vetoed ? { text: 'Vetoed by the governor', date: null, tone: 'bad' } : null;
  if (!decided && legislatureEnded(b.legislature, today)) {
    // Resolutions need no governor, so passing is how they end.
    const s = status as BillStatus;
    if (unsettled)
      return {
        text: 'Did not pass; the House and Senate never agreed on one version',
        date: s.date,
        tone: 'bad',
        ...(s.action && { action: s.action }),
      };
    return s.text.startsWith('In ') || s.text.startsWith('Waiting')
      ? {
          text: `Did not pass; ended ${s.text.replace(/^In/, 'in').replace(/^Waiting/, 'waiting')}`,
          date: s.date,
          tone: 'bad',
          ...(s.action && { action: s.action }),
        }
      : s;
  }
  return status;
}

/** The step in the timeline that gave the bill its status, or null if the status isn't from one. */
export function statusEvent(
  events: TimelineEvent[],
  status: BillStatus | null,
  actions: BillAction[],
): TimelineEvent | null {
  if (!status?.action) return null;
  const at = actions.indexOf(status.action);
  // Some actions, eg referrals, are told as part of an earlier step.
  return (
    events.find((e) => e.action === status.action) ??
    events.findLast((e) => e.action && actions.indexOf(e.action) <= at) ??
    null
  );
}
