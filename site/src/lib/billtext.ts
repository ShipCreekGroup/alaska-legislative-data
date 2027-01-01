// A bill version's text as it's printed, so an amendment's "Page 37, line 5" can be found in it.
//
// The Legislature's plain text has the printed line numbers but not the page numbers, and leaves out
// the two lines of column headings at the top of a budget page without adjusting the numbers below.

export interface Line {
  page: number;
  /** As numbered in the plain text. See `onLine`. */
  n: number;
  text: string;
  /** Where the line is in `BillText.text`. */
  from: number;
  to: number;
  para: number;
  row: Row | null;
}

/** A budget line: an appropriation, one of the allocations under it, or a source of the money. */
export interface Row {
  kind: 'appropriation' | 'allocation' | 'fund';
  name: string;
  amounts: Partial<Record<Column, number>>;
}
export type Column = 'amount' | 'total' | 'general' | 'other' | 'single';

export interface Para {
  from: number;
  to: number;
  indent: number;
  lines: number[];
  /** '* Sec. 4. AS 15.13.070(b) is amended to read:' */
  isSection: boolean;
}

export interface BillText {
  /** Paragraphs, each on a line, without the codes for bold and underlining. */
  text: string;
  lines: Line[];
  paras: Para[];
  pages: Page[];
}
interface Page {
  lines: number[];
  /** Has part of a table, whose column headings the numbers may leave out. */
  isBudget: boolean;
}

// oxlint-disable-next-line no-control-regex -- the Legislature's codes for bold and underlining
const CODES = /[\x10\x11\x16\x17]/g;
const AMOUNT = /^-?\d{1,3}(?:,\d{3})*$/;
const SECTION = /^\* ?Sec(?:tion|\.) ?\d+\./;
const STARS = /^(?:\* ?){3,}/;

export const toNumber = (s: string) => Number(s.replace(/[$,]/g, ''));
export const isAmount = (s: string) => AMOUNT.test(s.replace(/^\$/, ''));

export function readBill(fullText: string, numbers: number[]): BillText {
  const lines: Line[] = [];
  const paras: Para[] = [];
  const pages: Page[] = [];
  let text = '';
  let last = Infinity;
  let lastIndent = 0;
  let inTable = false;
  /** The budget line whose name the next line may go on with. */
  let named: { row: Row; indent: number } | null = null;

  fullText.split('\n').forEach((raw, i) => {
    const n = numbers[i] ?? 0;
    if (n < last || (n === last && n > 0)) pages.push({ lines: [], isBudget: false });
    last = n;
    const shown = raw.replace(CODES, '').trimEnd();
    const body = shown.trim().replace(/\s+/g, ' ');
    if (!body) return;
    const indent = shown.length - shown.trimStart().length;
    const isSection = SECTION.test(body);
    if (isSection) inTable = false;
    if (!pages.at(-1)!.lines.length) pages.at(-1)!.isBudget = inTable;
    if (body.startsWith('* * *') && !/Total/.test(body)) inTable = true;
    const row = isSection ? null : readRow(shown, raw.includes('\x16'), inTable);

    const prev = lines.at(-1);
    const wrapsRow: boolean =
      !row && !!named && indent > named.indent && !STARS.test(body) && !/^(?:It is the intent|\(SECTION) /.test(body);
    if (wrapsRow) named!.row.name = glue(named!.row.name, body);
    else named = row && row.kind !== 'fund' && inTable ? { row, indent } : null;
    const starts =
      // Two spaces follow a list item's number, one a cross-reference like '(1) of this subsection'.
      !prev ||
      prev.n === 0 ||
      n === 0 ||
      row ||
      /^\s*\((?:\d+|[a-z]{1,4}|[A-Z]{1,4})\)  /.test(shown) ||
      prev.row ||
      inTable ||
      isSection ||
      STARS.test(body) ||
      // Some bills indent the lines a paragraph wraps onto.
      (indent > lastIndent && /[.;:"\]]$/.test(prev.text) && /^[A-Z"(*]/.test(body)) ||
      /^Sec\. \d+\.\d+\.\d+/.test(body) ||
      /^BE IT (?:ENACTED|RESOLVED)/.test(body);
    if (starts && !wrapsRow) {
      if (text) text += '\n';
      paras.push({ from: text.length, to: 0, indent, lines: [], isSection });
    } else if (!/\w-$/.test(text)) text += ' ';
    const from = text.length;
    text += body;
    const line = { page: pages.length, n, text: body, from, to: text.length, para: paras.length - 1, row };
    paras.at(-1)!.to = text.length;
    paras.at(-1)!.lines.push(lines.length);
    pages.at(-1)!.lines.push(lines.length);
    if (row || STARS.test(body)) pages.at(-1)!.isBudget = true;
    lines.push(line);
    lastIndent = indent;
  });
  return { text, lines, paras, pages };
}

const glue = (a: string, b: string) => (/\w-$/.test(a) ? a + b : `${a} ${b}`);

function readRow(shown: string, bold: boolean, inTable: boolean): Row | null {
  const fund = /^\s*(\d{4})\s+(\S.*?)\s+(-?[\d,]+)$/.exec(shown);
  if (fund && isAmount(fund[3]!) && fund[3]!.includes(','))
    return { kind: 'fund', name: fund[2]!.replace(/\s+/g, ' '), amounts: { amount: toNumber(fund[3]!) } };
  if (!inTable) return null;
  const cells = [...shown.matchAll(/(?<=\s)-?\d[\d,]*(?=\s|$)/g)].filter((c) => isAmount(c[0]));
  // Only figures that end the line, so a name with a number in it stays whole.
  const ends: typeof cells = [];
  let end = shown.length;
  for (const c of cells.toReversed()) {
    if (shown.slice(c.index + c[0].length, end).trim()) break;
    ends.unshift(c);
    end = c.index;
  }
  const name = shown
    .slice(0, ends[0]?.index ?? 0)
    .trim()
    .replace(/\s+/g, ' ');
  if (!name || !/[A-Za-z]/.test(name)) return null;
  const v = ends.map((c) => toNumber(c[0]));
  if (!bold && v.length === 1) return { kind: 'allocation', name, amounts: { amount: v[0]! } };
  if (v.length === 3 && v[0] === v[1]! + v[2]!)
    return { kind: 'appropriation', name, amounts: { total: v[0], general: v[1], other: v[2] } };
  // One fund pays for all of it, and the plain text's spacing doesn't reliably say which.
  if (v.length === 2 && v[0] === v[1]) return { kind: 'appropriation', name, amounts: { total: v[0], single: v[1] } };
  return null;
}

/** Indexes of the lines printed with these numbers, if `shift` lines of headings weren't counted. */
export function onLines(
  b: BillText,
  from: { page: number; line: number },
  to: { page: number; line: number },
  shift: number,
): number[] {
  const out: number[] = [];
  for (let p = from.page; p <= to.page; p++) {
    for (const i of b.pages[p - 1]?.lines ?? []) {
      const n = b.lines[i]!.n + shift;
      if (n > shift && (p > from.page || n >= from.line) && (p < to.page || n <= to.line)) out.push(i);
    }
  }
  return out;
}

/** The department a budget line belongs to, and the appropriation it's under. */
export function budgetPlace(b: BillText, line: number): { agency: string | null; appropriation: number | null } {
  let appropriation: number | null = null;
  for (let i = line; i >= 0; i--) {
    const l = b.lines[i]!;
    if (b.paras[l.para]!.isSection) break;
    if (appropriation === null && l.row?.kind === 'appropriation') appropriation = i;
    if (STARS.test(l.text)) {
      // Long names take two lines, between rows of stars.
      let name = l.text;
      for (let j = i - 1; j >= 0 && /[A-Za-z]/.test(b.lines[j]!.text) && STARS.test(b.lines[j]!.text); j--)
        name = `${b.lines[j]!.text} ${name}`;
      name = name
        .replace(/(?:\* ?)+/g, ' ')
        .replace(/\s+/g, ' ')
        .trim();
      if (name) return { agency: name, appropriation };
    }
  }
  return { agency: null, appropriation };
}

/** The bill section a line is in: its number, and the law it changes if it says. */
export function sectionAt(b: BillText, line: number): { number: string; law: string | null } | null {
  for (let p = b.lines[line]!.para; p >= 0; p--) {
    const para = b.paras[p]!;
    if (!para.isSection) continue;
    const m = /^\* ?Sec(?:tion|\.) ?(\d+)\. ?(?:(AS \d+\.\d+\.\d+[A-Z]?(?:\([^)]*\))*) (?:is|are) )?/.exec(
      b.text.slice(para.from, para.to),
    );
    return m && { number: m[1]!, law: m[2] ?? null };
  }
  return null;
}
