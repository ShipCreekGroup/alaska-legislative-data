// Finds where an amendment changes the bill, to show each change in its surroundings. Runs when the
// site's data is built: pages get the result.
//
// A wrong label is worse than none, so a change is only placed if the words it deletes, or says it
// follows, are where it says they are, exactly once. Whatever fails is listed in `plain`, and pages
// show it as the Journal prints it.
import { isRenumbering, parseAmendment, type Hunk, type Paragraph, type Part } from './amendment.ts';
import {
  budgetPlace,
  isAmount,
  onLines,
  sectionAt,
  toNumber,
  type BillText,
  type Column,
  type Line,
} from './billtext.ts';

export interface Seg {
  t: string;
  k?: 'del' | 'ins';
  /** Words the bill takes out of existing law, [IN BRACKETS]. */
  old?: true;
}
export interface Block {
  segs: Seg[];
  indent: number;
  /** Unchanged: the words a list item completes, eg 'an individual may contribute not more than'. */
  lead?: true;
}
export interface Added {
  added: Paragraph[];
  what: string | null;
}
export interface Excerpt {
  /** eg 'AS 15.13.070(b)', or 'Department of Health · Medicaid Services'. */
  heading: string | null;
  /** eg ['Page 2, line 23'] */
  where: string[];
  blocks: (Block | Added)[];
}
export interface BudgetRow {
  name: string;
  /** The appropriation it's part of, if that has another name. */
  within: string | null;
  before: number;
  after: number;
}
export interface Placement {
  /** The version of the bill it was checked against. */
  version: string;
  budget: { agency: string | null; rows: BudgetRow[] }[];
  /** The whole amendment's effect on the budget, if it does nothing else and every total agrees. */
  net: number | null;
  /** Where the money in `budget` comes from, when the amendment says so for all of it. */
  paidFrom: string[];
  excerpts: Excerpt[];
  /** Edits to the bill's title, which follow from the rest. */
  title: Excerpt[];
  notes: string[];
  /** Indexes in `parseAmendment()` of changes to show as printed. */
  plain: number[];
}

interface Where {
  from: { page: number; line: number };
  to: { page: number; line: number };
  /** Goes after the line, not on it. */
  after: boolean;
  before: boolean;
  anchor: { text: string; nth: number | null } | null;
  title: boolean;
}

const NTH: Record<string, number> = { first: 1, second: 2, third: 3, fourth: 4 };

export function readWhere(where: string | null): Where | null {
  const m =
    /^Pages? (\d+), (following |before )?lines? (\d+)(?: ?[-–] ?(\d+)|,? through page (\d+), line (\d+))?(?:, following (?:the (first|second|third|fourth) occurrence of )?"(.+)")?( ?\(title (?:amendment|change)\))?$/i.exec(
      where ?? '',
    );
  if (!m) return null;
  const from = { page: Number(m[1]), line: Number(m[3]) };
  return {
    from,
    to: m[5] ? { page: Number(m[5]), line: Number(m[6]) } : { page: from.page, line: Number(m[4] ?? m[3]) },
    after: /following/i.test(m[2] ?? ''),
    before: /before/i.test(m[2] ?? ''),
    anchor: m[8] ? { text: m[8], nth: m[7] ? NTH[m[7].toLowerCase()]! : null } : null,
    title: !!m[9],
  };
}

const printed = (ps: Paragraph[]) =>
  ps.map((p) => p.spans.map((s) => (s.mark === 'old' ? `[${s.text}]` : s.text)).join('')).join(' ');

interface Edit {
  hunk: number;
  from: number;
  to: number;
  /** New words in the same paragraph, or whole new paragraphs. */
  insert: string | Added | null;
  /** New words that end a paragraph, before those in `insert`: '; or' before a new list item. */
  ending?: string;
}

// Quotation marks and line breaks differ between the Journal and the bill.
const squeeze = (s: string) =>
  s
    // oxlint-disable-next-line no-control-regex -- the Journal's codes for underlining
    .replace(/[\s\x10\x11]/g, '')
    .replace(/[“”]/g, '"')
    .replace(/[‘’]/g, "'")
    .toLowerCase();
const WORD = /[A-Za-z0-9]/;

type Range = { from: number; to: number };

/** Every place words are on these lines. */
function findAll(b: BillText, lines: Line[], words: string): Range[] {
  const want = squeeze(words);
  if (!want || !lines.length) return [];
  const from = lines[0]!.from;
  const at: number[] = [];
  let text = '';
  for (let i = from; i < lines.at(-1)!.to; i++) {
    const c = squeeze(b.text[i]!);
    if (c) {
      text += c;
      at.push(i);
    }
  }
  const found: Range[] = [];
  for (let i = text.indexOf(want); i >= 0; i = text.indexOf(want, i + 1)) {
    const hit = { from: at[i]!, to: at[i + want.length - 1]! + 1 };
    const cutsWord =
      (WORD.test(want[0]!) && WORD.test(b.text[hit.from - 1] ?? ' ')) ||
      (WORD.test(want.at(-1)!) && WORD.test(b.text[hit.to] ?? ' '));
    if (!cutsWord) found.push(hit);
  }
  return found;
}

/** Where words are on these lines; null unless it's clear which ones are meant. */
function find(b: BillText, lines: Line[], words: string, nth: number | null): Range | null {
  const found = findAll(b, lines, words);
  return nth ? (found[nth - 1] ?? null) : found.length === 1 ? found[0]! : null;
}

const BOTH = /^"([^"]+)" in both places$/;

/** Nothing but a period can be left of the paragraph. */
const endsPara = (b: BillText, at: number) => /^[.;]?(?:\n|$)/.test(b.text.slice(at, at + 2));
const wholeLines = (p: Part) => p.kind === 'delete' && /^(?:all material|lines? [\d -–]+)\.?$/i.test(p.what ?? '');

/** The hunk's edits if the page's headings are `shift` lines long; null if anything isn't as it says. */
function locate(b: BillText, h: Hunk, hunk: number, w: Where, shift: number): Edit[] | null {
  const lines = onLines(b, w.from, w.to, shift).map((i) => b.lines[i]!);
  if (!lines.length) return null;
  const edits: Edit[] = [];
  let point: number | null = null;
  if (w.anchor) {
    const a = find(b, lines, w.anchor.text, w.anchor.nth);
    if (!a) return null;
    point = a.to;
  } else if (w.after) {
    if (lines.length !== 1) return null;
    point = lines[0]!.to;
  } else if (w.before) {
    const at = lines[0]!.from;
    if (at > 0 && b.text[at - 1] !== '\n') return null;
    point = at;
  }
  for (let i = 0; i < h.parts.length; i++) {
    const p = h.parts[i]!;
    if (p.kind === 'note') continue;
    if (p.kind === 'delete') {
      const twice = BOTH.exec(printed(p.text))?.[1];
      if (twice) {
        const next = h.parts[i + 1];
        const now = next?.kind === 'insert' && next.text.length === 1 ? printed(next.text) : null;
        const places = findAll(b, lines, twice);
        if (places.length !== 2 || (next?.kind === 'insert' && (now === null || next.what))) return null;
        const clash = places.some((g) => edits.some((e) => e.from < g.to && g.from < e.to));
        if (clash) return null;
        edits.push(...places.map((g) => ({ hunk, ...g, insert: now && (BOTH.exec(now)?.[1] ?? now) })));
        point = null;
        if (now !== null) i++;
        continue;
      }
      let gone: { from: number; to: number } | null;
      if (wholeLines(p)) gone = { from: lines[0]!.from, to: lines.at(-1)!.to };
      else {
        const nth = /^the (first|second|third|fourth) occurrence of$/.exec(p.what ?? '')?.[1];
        if (p.what && !nth) return null;
        gone = find(b, lines, printed(p.text), nth ? NTH[nth]! : null);
      }
      if (!gone || edits.some((e) => e.from < gone.to && gone.from < e.to)) return null;
      edits.push({ hunk, ...gone, insert: null });
      point = null;
      continue;
    }
    const last = edits.at(-1);
    const replaces = h.parts[i - 1]?.kind === 'delete' ? last : undefined;
    const within = replaces ? !b.text.slice(replaces.from, replaces.to).includes('\n') : !endsPara(b, point ?? 0);
    const starts = !p.what && !p.text[0]?.pre && !/^(?:\(\w+\)|\*|Sec\.)/.test(printed(p.text.slice(0, 1)));
    const inline = !p.what && !p.text[0]?.pre && p.text.length === 1 && (starts || within);
    const insert = inline ? printed(p.text) : { added: starts ? p.text.slice(1) : p.text, what: p.what };
    const ending = starts && !inline ? printed(p.text.slice(0, 1)) : undefined;
    if (replaces) {
      if (ending && !endsPara(b, replaces.to)) return null;
      replaces.insert = insert;
      replaces.ending = ending;
    } else if (point !== null) {
      // New paragraphs can't go in the middle of one.
      if (!inline && !w.before && !endsPara(b, point)) return null;
      edits.push({ hunk, from: point, to: point, insert, ending });
      point = null;
    } else return null;
  }
  return edits.length ? edits : null;
}

export interface Checked {
  hunks: Hunk[];
  found: ({ where: Where; edits: Edit[] } | null)[];
  /** Changes whose quoted words were, and weren't, where they should be. */
  hit: number;
  missed: number;
}

/** Looks for every change in one version of the bill. */
export function check(text: string, b: BillText): Checked {
  const hunks = parseAmendment(text);
  const out: Checked = { hunks, found: hunks.map(() => null), hit: 0, missed: 0 };
  const pages = new Map<number, { h: Hunk; i: number; w: Where }[]>();
  const unquoted: { h: Hunk; i: number; w: Where }[] = [];
  hunks.forEach((h, i) => {
    const w = readWhere(h.where);
    if (!w) return;
    const quotes = w.anchor || h.parts.some((p) => p.kind === 'delete' && !wholeLines(p));
    if (quotes) pages.set(w.from.page, [...(pages.get(w.from.page) ?? []), { h, i, w }]);
    else unquoted.push({ h, i, w });
  });
  // A page's changes must agree on how it's numbered, or a short word found two lines off would do.
  const shifts = new Map<number, number>();
  for (const [page, list] of pages) {
    const tries = (b.pages[page - 1]?.isBudget ? [0, 2, 1] : [0])
      .map((shift) => ({ shift, edits: list.map((x) => locate(b, x.h, x.i, x.w, shift)) }))
      .map((t) => ({ ...t, hits: t.edits.filter(Boolean).length }))
      .sort((x, y) => y.hits - x.hits);
    const [best, next] = tries;
    if (!best!.hits) out.missed += list.length;
    else if (best!.hits > (next?.hits ?? 0)) {
      shifts.set(page, best!.shift);
      out.hit += best!.hits;
      out.missed += list.length - best!.hits;
      list.forEach((x, k) => (out.found[x.i] = best!.edits[k] ? { where: x.w, edits: best!.edits[k]! } : null));
    }
  }
  for (const { h, i, w } of unquoted) {
    // Nothing quoted to check, so the page's numbering must be certain.
    const isText = b.pages.slice(w.from.page - 1, w.to.page).every((p) => !p.isBudget);
    const shift = (w.to.page === w.from.page ? shifts.get(w.from.page) : undefined) ?? (isText ? 0 : null);
    const edits = shift === null ? null : locate(b, h, i, w, shift);
    if (edits) out.found[i] = { where: w, edits };
  }
  return out;
}

/** Whether the quoted words show this is the version the amendment was written for. */
export const proves = (c: Checked) => c.hit > 0 && c.missed <= c.hit / 10;
export const disproves = (c: Checked) => c.missed > c.hit / 10;

export function place(c: Checked, b: BillText, version: string): Placement {
  const p: Placement = {
    version,
    budget: [],
    net: null,
    paidFrom: [],
    excerpts: [],
    title: [],
    notes: [],
    plain: [],
  };
  const edits: Edit[] = [];
  c.hunks.forEach((h, i) => {
    const notes = h.parts.filter((x) => x.kind === 'note').map((x) => printed(x.text));
    if (!h.where && notes.length === h.parts.length) p.notes.push(...notes);
    else if (isRenumbering(h)) return;
    else if (!c.found[i]) p.plain.push(i);
    else {
      edits.push(...c.found[i]!.edits);
      p.notes.push(...notes);
    }
  });
  const rest = budget(edits, b, p);
  const heading = (i: number) =>
    c.hunks[i]!.where!.replace(/ ?\(title (?:amendment|change)\)$/i, '').replace(
      /, following (?:the \w+ occurrence of )?".*$/,
      '',
    );
  const first = b.paras.findIndex((x) => /^BE IT (?:ENACTED|RESOLVED)/.test(b.text.slice(x.from, x.to)));
  const isTitle = (e: Edit) => c.found[e.hunk]!.where.title || (first > 0 && e.from < b.paras[first]!.from);
  p.title = excerpts(rest.filter(isTitle), b, heading).map((x) => ({ ...x, heading: null }));
  p.excerpts = excerpts(
    rest.filter((e) => !isTitle(e)),
    b,
    heading,
  );
  if (rest.length || p.plain.length || p.notes.some((n) => !/\btotals?\b/i.test(n))) p.net = null;
  return p;
}

/** Moves changes to budget lines into `p.budget` where the sums agree, and returns the other edits. */
function budget(edits: Edit[], b: BillText, p: Placement): Edit[] {
  interface Change {
    line: number;
    edits: Edit[];
    before: Partial<Record<Column, number>>;
    after: Partial<Record<Column, number>>;
  }
  const changes = new Map<number, Change>();
  const rest = new Set(edits);
  for (const e of edits) {
    const line = b.lines.findIndex((l) => l.from <= e.from && e.from < l.to);
    const row = b.lines[line]?.row;
    const was = b.text.slice(e.from, e.to).replace(/^\$/, '');
    const now = typeof e.insert === 'string' ? e.insert.trim().replace(/^\$/, '') : null;
    if (!row) continue;
    const change = changes.get(line) ?? { line, edits: [], before: row.amounts, after: { ...row.amounts } };
    const whole = e.insert === null && e.from === b.lines[line]!.from && b.lines[line]!.to >= e.to;
    if (whole && row.kind === 'allocation') change.after = { amount: 0 };
    else if (now && isAmount(was) && isAmount(now)) {
      // Columns are in order, so the figure's position says which it is.
      const ends = [...b.lines[line]!.text.matchAll(/-?\d[\d,]*(?=\s|$)/g)].filter((m) => isAmount(m[0]));
      const cols = Object.keys(row.amounts) as Column[];
      const k = ends.slice(-cols.length).findIndex((m) => b.lines[line]!.from + m.index === e.from);
      if (k < 0) continue;
      change.after[cols[k]!] = toNumber(now);
    } else continue;
    change.edits.push(e);
    changes.set(line, change);
  }

  const groups = new Map<number, Change[]>();
  const funds: Change[] = [];
  for (const x of changes.values()) {
    if (b.lines[x.line]!.row!.kind === 'fund') funds.push(x);
    else {
      const key = budgetPlace(b, x.line).appropriation ?? -1;
      groups.set(key, [...(groups.get(key) ?? []), x]);
    }
  }
  let sum = 0;
  let certain = groups.size > 0;
  for (const [key, group] of groups) {
    const { agency } = budgetPlace(b, group[0]!.line);
    const top = group.find((x) => x.line === key);
    const items = group.filter((x) => x !== top);
    const moved = (x: Change) => (x.after.amount ?? x.after.total!) - (x.before.amount ?? x.before.total!);
    const total = top && moved(top);
    const byItem = items.reduce((n, x) => n + moved(x), 0);
    const { total: t, general, other, single } = top?.after ?? {};
    const agrees =
      key >= 0 &&
      agency &&
      (!top || (single === undefined ? t === general! + other! : t === single)) &&
      (!top || !items.length || total === byItem);
    if (!agrees) {
      certain = false;
      continue;
    }
    if (!top) certain = false;
    const name = (x: Change) => b.lines[x.line]!.row!.name;
    const within = b.lines[key]!.row!.name;
    let d = p.budget.find((x) => x.agency === agency);
    if (!d) p.budget.push((d = { agency, rows: [] }));
    for (const x of items.length ? items : [top!]) {
      d.rows.push({
        name: name(x),
        within: name(x) === within ? null : within,
        before: x.before.amount ?? x.before.total!,
        after: x.after.amount ?? x.after.total!,
      });
    }
    sum += total ?? byItem;
    for (const x of group) for (const e of x.edits) rest.delete(e);
  }
  if (p.budget.length && funds.length) {
    const from = funds.reduce((n, x) => n + x.after.amount! - x.before.amount!, 0);
    if (from === sum) {
      p.paidFrom = [...new Set(funds.map((x) => b.lines[x.line]!.row!.name))];
      for (const x of funds) for (const e of x.edits) rest.delete(e);
    }
  }
  p.net = certain ? sum : null;
  return [...rest];
}

const UNFINISHED = /(?:[a-z,—:]|\bthan|\bshall)$/;

function excerpts(edits: Edit[], b: BillText, heading: (hunk: number) => string): Excerpt[] {
  const isSection = (e: Edit) =>
    e.from === e.to && !!e.insert && typeof e.insert !== 'string' && /bill section/.test(e.insert.what ?? '');
  const paraOf = (pos: number) => b.paras.findIndex((x) => x.from <= pos && pos <= x.to);
  const out: (Excerpt & { last: number })[] = [];
  const byPara: [number, Edit[]][] = [];
  let group = -1;
  let until = -1;
  for (const e of [...edits].sort((x, y) => x.from - y.from)) {
    // A change that runs into the next paragraph takes that one's changes along.
    const fresh = e.from > until || group < 0 || isSection(e) || isSection(byPara.at(-1)![1][0]!);
    if (fresh) byPara.push([(group = paraOf(e.from)), [e]]);
    else byPara.at(-1)![1].push(e);
    until = Math.max(until, b.paras[paraOf(e.to)]!.to);
  }
  for (const [k, list] of byPara) {
    const line = b.paras[k]!.lines[0]!;
    const section = sectionAt(b, line);
    const place = budgetPlace(b, line);
    const blockOnly = list.every((e) => e.from === e.to && typeof e.insert !== 'string' && !e.ending);
    const isNewSection = isSection(list[0]!);
    const title = place.agency
      ? [place.agency, place.appropriation !== null && b.lines[place.appropriation]!.row!.name]
          .filter(Boolean)
          .join(' · ')
      : isNewSection
        ? newSection(list[0]!.insert as Added)
        : (section?.law ?? (section && `Section ${section.number} of the bill`));
    const where = list.map((e) => heading(e.hunk));
    const near = out.at(-1);
    let x = near && near.heading === title && near.heading !== null ? near : null;
    if (!x) out.push((x = { heading: title, where: [], blocks: [], last: -1 }));
    for (const w of where) if (!x.where.includes(w)) x.where.push(w);

    if (!blockOnly) {
      // A list item makes sense only after the words that introduce it.
      const leads: number[] = [];
      for (let i = k - 1, at = b.paras[k]!.indent; i > x.last && at > 0 && leads.length < 3; i--) {
        const q = b.paras[i]!;
        if (q.isSection) break;
        if (q.indent >= at && !(leads.length === 0 && q.indent === at && UNFINISHED.test(b.text.slice(q.from, q.to))))
          continue;
        if (!UNFINISHED.test(b.text.slice(q.from, q.to))) break;
        leads.unshift(i);
        at = q.indent;
      }
      if (/^\(\w+\) /.test(b.text.slice(b.paras[k]!.from, b.paras[k]!.from + 8)))
        for (const i of leads)
          x.blocks.push({ segs: unchanged(b, b.paras[i]!.from, b.paras[i]!.to), indent: depth(b, i), lead: true });
      const end = Math.max(...list.map((e) => b.paras[paraOf(e.to)]!.to));
      x.blocks.push(...marked(b, k, end, list));
      x.last = paraOf(end);
    } else {
      for (const e of list) x.blocks.push(e.insert as Added);
      x.last = k;
    }
  }
  return out.map((x) => ({
    heading: x.heading,
    where: x.where,
    blocks: x.blocks.map((y) => ('added' in y || y.lead ? y : { ...y, segs: nearby(y.segs) })),
  }));
}

const AROUND = 220;

/** Long stretches without changes cut to what's next to one. */
function nearby(segs: Seg[]): Seg[] {
  const first = segs.findIndex((s) => s.k);
  const last = segs.findLastIndex((s) => s.k);
  const changed = (i: number) => i >= first && i <= last;
  const out: Seg[] = [];
  const run: Seg[] = [];
  const flush = (next: boolean) => {
    const size = run.reduce((n, s) => n + s.t.length, 0);
    const start = out.length > 0;
    if (size <= AROUND * (start && next ? 2.5 : 1.5)) out.push(...run);
    else {
      if (start) out.push(...take(run, AROUND));
      out.push({ t: ' … ' });
      if (next) out.push(...take(run.toReversed(), AROUND, true).toReversed());
    }
    run.length = 0;
  };
  segs.forEach((s, i) => {
    if (s.k) {
      if (run.length) flush(true);
      out.push(s);
    } else run.push(s);
    if (i === segs.length - 1 && run.length) flush(changed(i + 1));
  });
  return out;
}

/** The first `max` characters, to the nearest word; with `end`, the last. */
function take(segs: Seg[], max: number, end = false): Seg[] {
  const out: Seg[] = [];
  let left = max;
  for (const s of segs) {
    if (left <= 0) break;
    const t =
      s.t.length <= left
        ? s.t
        : end
          ? s.t.slice(-left).replace(/^\S*\s/, '')
          : s.t.slice(0, left).replace(/\s\S*$/, '');
    out.push({ ...s, t });
    left -= s.t.length;
  }
  return out;
}

function newSection(x: Added): string {
  const law = /\bAS \d+\.\d+\.\d+[A-Z]?(?:\([^)]*\))*(?= is (?:amended|repealed))/.exec(
    printed(x.added.slice(0, 1)),
  )?.[0];
  return law ? `${law}, newly in the bill` : 'New in the bill';
}

const depth = (b: BillText, para: number) => Math.min(4, Math.round(b.paras[para]!.indent / 5));

/** A stretch of the bill with the edits in it, one block per paragraph. */
function marked(b: BillText, para: number, end: number, list: Edit[]): Excerpt['blocks'] {
  const out: Excerpt['blocks'] = [];
  let k = para;
  let segs: Seg[] = [];
  const flush = () => {
    const last = out.at(-1);
    const text = segs
      .map((s) => s.t)
      .join('')
      .trim();
    if (last && 'added' in last && /^[.;]$/.test(text)) {
      const end = last.added.at(-1)!;
      const added = [...last.added.slice(0, -1), { ...end, spans: [...end.spans, { text }] }];
      out[out.length - 1] = { ...last, added };
    } else if (text) out.push({ segs, indent: depth(b, k) });
    segs = [];
  };
  const copy = (from: number, to: number, kind?: 'del') => {
    for (let at = from; at < to;) {
      const stop = Math.min(to, b.paras[k]!.to);
      if (stop > at) segs.push(...unchanged(b, at, stop).map((s) => (kind ? { ...s, k: kind } : s)));
      at = stop;
      if (at < to) {
        flush();
        k++;
        at = b.paras[k]!.from;
      }
    }
  };
  let at = b.paras[para]!.from;
  for (const e of list) {
    copy(at, e.from);
    at = e.to;
    const words = typeof e.insert === 'string' ? e.insert : e.ending;
    if (words !== undefined && !b.text.slice(e.from, e.to).includes('\n')) {
      segs.push(...diffWords(b.text.slice(e.from, e.to), words, e.from === e.to ? b.text[e.from - 1] : undefined));
      if (e.insert && typeof e.insert !== 'string') {
        flush();
        out.push(e.insert);
      }
      continue;
    }
    copy(e.from, e.to, 'del');
    if (words !== undefined) segs.push({ t: ` ${words}`, k: 'ins' });
    if (e.insert && typeof e.insert !== 'string') {
      flush();
      out.push(e.insert);
    }
  }
  copy(at, Math.max(end, at));
  flush();
  return out;
}

function unchanged(b: BillText, from: number, to: number): Seg[] {
  // Brackets can start on an earlier line than these words.
  const open =
    b.text.lastIndexOf('[', from - 1) > Math.max(b.text.lastIndexOf(']', from - 1), b.text.lastIndexOf('\n', from - 1));
  return brackets(b.text.slice(from, to), open);
}

function brackets(s: string, open = false): Seg[] {
  const out: Seg[] = [];
  const re = open ? /^[^\]]*\]?|\[[^\]]*\]?/g : /\[[^\]]*\]?/g;
  let at = 0;
  for (const m of s.matchAll(re)) {
    if (m.index > at) out.push({ t: s.slice(at, m.index) });
    if (m[0]) out.push({ t: m[0], old: true });
    at = m.index + m[0].length;
  }
  if (at < s.length) out.push({ t: s.slice(at) });
  return out;
}

/** Only the words that differ, unless nearly all do. */
export function diffWords(before: string, after: string, prev?: string): Seg[] {
  const a: string[] = before.match(/\s+|[^\s]+/g) ?? [];
  const z: string[] =
    after
      .trim()
      .replace(/\s+/g, ' ')
      .match(/\s+|[^\s]+/g) ?? [];
  const n = Array.from({ length: a.length + 1 }, () => Array.from({ length: z.length + 1 }, () => 0));
  for (let i = a.length - 1; i >= 0; i--)
    for (let j = z.length - 1; j >= 0; j--)
      n[i]![j] = a[i] === z[j] ? 1 + n[i + 1]![j + 1]! : Math.max(n[i + 1]![j]!, n[i]![j + 1]!);
  const words = (x: string[]) => x.filter((w) => w.trim()).length;
  const out: Seg[] = [];
  const add = (t: string, k?: 'del' | 'ins') => {
    const last = out.at(-1);
    if (last && last.k === k) last.t += t;
    else out.push(k ? { t, k } : { t });
  };
  const space = prev !== undefined && /[\w,;.)\]]/.test(prev) && !/^[,;.:)\]]/.test(after.trim()) ? ' ' : '';
  if (!a.length) return [{ t: space + after.trim(), k: 'ins' }];
  if (!z.length) return [{ t: before, k: 'del' }];
  const shared = a.filter((w, i) => w.trim() && z.includes(w) && i >= 0).length;
  if (shared < Math.min(words(a), words(z)) / 2)
    return [
      { t: before, k: 'del' },
      { t: after.trim(), k: 'ins' },
    ];
  let i = 0;
  let j = 0;
  while (i < a.length || j < z.length) {
    if (i < a.length && j < z.length && a[i] === z[j]) {
      add(a[i++]!);
      j++;
    } else if (i < a.length && (j >= z.length || n[i + 1]![j]! >= n[i]![j + 1]!)) add(a[i++]!, 'del');
    else add(z[j++]!, 'ins');
  }
  return joinNear(out);
}

/** A stray word kept between two changes is harder to read than one longer change. */
function joinNear(segs: Seg[]): Seg[] {
  const out: Seg[] = [];
  let del = '';
  let ins = '';
  const flush = () => {
    if (del) out.push({ t: del, k: 'del' });
    if (ins) out.push({ t: ins, k: 'ins' });
    del = ins = '';
  };
  segs.forEach((s, i) => {
    if (s.k === 'del') del += s.t;
    else if (s.k === 'ins') ins += s.t;
    else if (del + ins && i < segs.length - 1 && s.t.replace(/\W/g, '').length < 8) {
      del += s.t;
      ins += s.t;
    } else {
      flush();
      out.push(s);
    }
  });
  flush();
  return out;
}

export interface Version {
  id: string;
  name: string;
  bill: BillText;
}
interface Offered {
  id: string;
  chamber: string;
  sub: number | null;
  number: number;
  date: string;
  text: string | null;
}
interface Roll {
  chamber: string;
  date: string | null;
  title: string | null;
  amendment: number | null;
  subAmendment: number | null;
}

const sameName = (s: string) => s.replace(/\s+/g, '').toLowerCase();

/**
 * The version the amendment's own roll call names; if it had none, those named by others in the
 * chamber that day; else any. Amendments cite the version before any other floor amendment ('am').
 */
function candidates(votes: Roll[], versions: Version[], a: Offered): { sure: boolean; from: Version[] } {
  const day = votes.filter((v) => v.chamber === a.chamber && v.date === a.date && v.title);
  const own = day.filter((v) => v.amendment === a.number);
  for (const some of [own, day]) {
    const names = new Set(some.map((v) => sameName(v.title!.split('\n')[0]!.replace(/\s+am(?:\s.*|\(.*)?$/, ''))));
    const found = versions.filter((v) => names.has(sameName(v.name)));
    if (found.length) return { sure: some === own && found.length === 1, from: found };
  }
  return { sure: false, from: versions };
}

/**
 * Places a bill's amendments on the versions they were written for. An amendment is left out, to be
 * shown as printed, unless the version is certain: the roll call names it, or only one version fits,
 * and the words the amendment quotes are there. One that quotes nothing relies on the others offered that day.
 */
export function placeAmendments(amendments: Offered[], versions: Version[], votes: Roll[]): Map<string, Placement> {
  const out = new Map<string, Placement>();
  const checks = new Map<Offered, { v: Version; c: Checked; ok: boolean }>();
  const proven = new Set<string>();
  const wrong = new Set<string>();
  const key = (a: Offered, v: Version) => `${a.chamber} ${a.date} ${v.id}`;
  for (const a of amendments) {
    // Those to other amendments cite the amendment's lines, not the bill's.
    if (a.sub || !a.text) continue;
    const { sure, from } = candidates(votes, versions, a);
    const tried = from.map((v) => ({ v, c: check(a.text!, v.bill) }));
    for (const { v, c } of tried) {
      if (proves(c)) proven.add(key(a, v));
      else if (tried.length === 1 && disproves(c)) wrong.add(key(a, v));
    }
    const fits = tried.length === 1 ? tried : tried.filter((t) => proves(t.c));
    if (fits.length !== 1) continue;
    const { v, c } = fits[0]!;
    // Some amendments cite a wrong line here and there; those changes stay as printed.
    checks.set(a, { v, c, ok: proves(c) || (sure && c.hit > c.missed) });
  }
  for (const [a, { v, c, ok }] of checks) {
    const sameDay = !c.missed && !c.hit && proven.has(key(a, v)) && !wrong.has(key(a, v));
    if (!ok && !sameDay) continue;
    const p = place(c, v.bill, v.name);
    if (p.excerpts.length || p.budget.length || p.title.length) out.set(a.id, p);
  }
  return out;
}

/**
 * Whether what an adopted amendment adds is in the next version of the bill, where this says it goes.
 * Nothing else would show that the Legislature changed a format and amendments now land in the wrong
 * place. Later amendments change some of the same words, so this never reaches 100%.
 */
export function inNextVersion(p: Placement, next: BillText): { found: number; of: number } {
  const key = (s: string) =>
    s
      .toLowerCase()
      .replace(/\[[^\]]*\]/g, '')
      .replace(/[^a-z0-9$.]/g, '');
  const text = key(next.text);
  const score = { found: 0, of: 0 };
  const count = (ok: boolean) => {
    score.of++;
    if (ok) score.found++;
  };
  for (const r of p.budget.flatMap((d) => d.rows))
    if (r.after)
      count(
        next.lines.some(
          (l) => l.row && key(l.row.name) === key(r.name) && Object.values(l.row.amounts).includes(r.after),
        ),
      );
  for (const x of p.excerpts.flatMap((e) => e.blocks)) {
    if ('added' in x) {
      const last = printed(x.added.slice(-1));
      if (key(last).length >= 25 && !/\bsecs?\. /.test(last)) count(text.includes(key(last).slice(-60)));
      continue;
    }
    const kept = x.segs.filter((s) => s.k !== 'del');
    kept.forEach((s, i) => {
      // Section numbers change again whenever another amendment adds a section.
      if (s.k !== 'ins' || !/[a-z]{4}/i.test(s.t.replace(/\bsections?\b/gi, '')) || /\bsecs?\. /.test(s.t)) return;
      const before = key(
        kept
          .slice(0, i)
          .map((y) => y.t)
          .join(''),
      ).slice(-15);
      const after = key(
        kept
          .slice(i + 1)
          .map((y) => y.t)
          .join(''),
      ).slice(0, 15);
      count(text.includes(before + key(s.t) + after));
    });
  }
  return score;
}
