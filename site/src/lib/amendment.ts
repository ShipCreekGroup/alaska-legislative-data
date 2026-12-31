// Turns an amendment, as the Journal prints it, into the changes it makes, so pages can show a diff:
//
//   Page 2, line 23:
//       Delete "$2,000"
//       Insert "$5,000"
//
// Text that doesn't follow this pattern comes back as notes, never dropped.

/** A run of text in a law being amended. */
export interface Span {
  text: string;
  /** 'new' words would join existing law (underlined in print); 'old' ones would leave it ([IN BRACKETED CAPITALS]). */
  mark?: 'new' | 'old';
}
export interface Paragraph {
  spans: Span[];
  indent: number;
  /** Columns that must keep their spacing, eg in a budget. */
  pre?: boolean;
}
export type Part =
  | {
      kind: 'delete' | 'insert';
      /** eg 'new bill sections'; null for plain quoted text. */ what: string | null;
      text: Paragraph[];
    }
  | { kind: 'note'; text: Paragraph[] };
export interface Hunk {
  /** eg 'Page 2, line 23'; null before the first location. */
  where: string | null;
  parts: Part[];
}

const WHERE = /^ {0,3}(Pages? \d+.*|(?:Title page|Section \d+|Sec\. \d+).*)$/;
/** Amendments to amendments: 'Under Page 16, line 27:' or 'Following "of certain":' */
const WITHIN = /^ *(?:Under |Following |Preceding ).*:\s*$/;
const INSTRUCTION = /^( *)(Delete|Insert|Add|Renumber|Reletter|Redesignate|Adjust|Conform|Correct|Change|Amend)\b/;

export function parseAmendment(text: string): Hunk[] {
  const lines = unnested(text).split('\n');
  const hunks: Hunk[] = [];
  let hunk: Hunk = { where: null, parts: [] };
  let block: string[] = [];
  let depth = 0;

  const flush = () => {
    if (block.some((l) => l.trim())) hunk.parts.push(...readBlock(block));
    block = [];
  };
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]!;
    const where = WHERE.exec(line) ?? (WITHIN.test(line) ? [line, line.trim()] : null);
    if (where && isLocation(lines, i)) {
      flush();
      let label = where[1]!;
      while (!label.trimEnd().endsWith(':') && lines[i + 1]?.trim()) label += ' ' + lines[++i]!.trim();
      hunk = { where: label.replace(/:\s*$/, '').replace(/"\(/g, '" (').replace(/\s+/g, ' ').trim(), parts: [] };
      hunks.push(hunk);
      depth = 0;
      continue;
    }
    const instruction = INSTRUCTION.exec(line);
    if (instruction && (!depth || instruction[1]!.length <= depth + 1)) {
      flush();
      depth ||= instruction[1]!.length;
    }
    if (!hunks.length && line.trim()) hunks.push(hunk);
    block.push(line);
  }
  flush();
  return hunks.filter((h) => h.where || h.parts.length);
}

/** An amendment to an amendment can quote whole instructions; they read best as if they stood alone. */
function unnested(text: string): string {
  const m = /^([ \t]*)["“](?=Pages? \d+[^\n]*:[ \t]*$)/m.exec(text);
  if (!m) return text;
  const inner = text
    .slice(m.index + m[0].length)
    .replace(new RegExp(`^ {0,${m[1]!.length}}`, 'gm'), '')
    .trimEnd();
  const unpaired = (inner.match(/["“”]/g)?.length ?? 0) % 2 === 1;
  return `${text.slice(0, m.index)}\n${unpaired ? inner.replace(/["”]([.;,]?)$/, '$1') : inner}`;
}

/** Inserted sections can start with 'Sec. 13. AS 15.15.030 is amended', which isn't a location. */
function isLocation(lines: string[], i: number): boolean {
  let end = i;
  while (end < i + 4 && lines[end]?.trim() && !lines[end]!.trimEnd().endsWith(':')) end++;
  return !!lines[end]?.trimEnd().endsWith(':');
}

function readBlock(block: string[]): Part[] {
  const first = block.findIndex((l) => l.trim());
  const text = block.slice(first).join('\n').trimEnd();
  // 'Delete all material and insert:' does both.
  const both =
    /^\s*Delete (all material[^:"]*?|lines? [^:"]*?|[^:"]*?) and insert(?: ([^:"]*?))?(?: to read)?:?\s*(?=\n|")/i.exec(
      text,
    );
  if (both) {
    return [
      { kind: 'delete', what: clean(both[1]!), text: [] },
      { kind: 'insert', what: describe(both[2]), text: paragraphs(unquote(text.slice(both[0].length))) },
    ];
  }
  const one = /^\s*(Delete|Insert|Add)\b(?:\s+([^:"]*?))?(?: to read)?:?\s*(?=\n|"|$)/i.exec(text);
  if (one) {
    const body = text.slice(one[0].length);
    const quoted = /^\s*"/.test(body);
    // Some clerks leave out the opening quotation mark.
    if (quoted || !body.trim() || (/\bnew\b/i.test(one[2] ?? '') && one[0].trimEnd().endsWith(':')))
      return [
        {
          kind: /^delete/i.test(one[1]!) ? 'delete' : 'insert',
          what: describe(one[2]),
          text: paragraphs(unquote(body)),
        },
      ];
  }
  return [{ kind: 'note', text: paragraphs(text) }];
}

const clean = (s: string) => s.replace(/\s+/g, ' ').trim();
const describe = (s: string | undefined) => (s && clean(s)) || null;

/** The quotation marks only say where the text starts and ends. */
function unquote(s: string): string {
  const t = s.replace(/^\n+/, '').trimEnd();
  const open = /^(\s*)"/.exec(t);
  if (!open) return (t.match(/"/g)?.length ?? 0) % 2 ? t.replace(/"([.;,]?)$/, '$1') : t;
  if (!/"[.;,]?$/.test(t)) return t;
  return open[1] + t.slice(open[0].length).replace(/"([.;,]?)$/, '');
}

// oxlint-disable-next-line no-control-regex -- the Journal's codes
const ENDS_IN_HYPHEN = /\w-[\x10\x11]?$/;

/** The print's lines joined back into paragraphs; an indented line starts a new one. */
export function paragraphs(text: string): Paragraph[] {
  const out: { indent: number; text: string; pre: boolean }[] = [];
  let left = 0;
  let fresh = true;
  for (const line of text.replace(/\t/g, '    ').split('\n')) {
    if (!line.trim()) {
      fresh = true;
      continue;
    }
    const indent = line.length - line.trimStart().length;
    const body = line.trim();
    const columns = /\S {3,}\S/.test(body);
    const last = out.at(-1);
    // Two spaces follow a list item's number, one a cross-reference like '(1) of this subsection'.
    if (/^["“]?(?:\((?:\d+|[a-z]{1,4}|[A-Z]{1,3})\)  |\* ?Sec\.)/.test(body)) fresh = true;
    // A page break in the print can leave a sentence in two pieces.
    const cut = last && !last.pre && !columns && /[a-z,]$/.test(last.text) && /^[a-z]/.test(body);
    if (last && (cut || !fresh) && columns === last.pre && (cut || last.pre || indent <= left)) {
      last.text += last.pre ? '\n' + line : ENDS_IN_HYPHEN.test(last.text) ? body : ' ' + body;
    } else {
      out.push({ indent, text: columns ? line : body, pre: columns });
    }
    left = indent;
    fresh = false;
  }
  const base = Math.min(...out.map((p) => p.indent));
  return out.map((p) => ({
    spans: spans(p.pre ? p.text : p.text.replace(/ {2,}/g, ' ')),
    indent: Math.min(6, Math.round((p.indent - base) / 4)),
    ...(p.pre && { pre: true }),
  }));
}

export function spans(text: string): Span[] {
  const out: Span[] = [];
  let added = false;
  // The codes stop at each line's end and start again on the next.
  // oxlint-disable-next-line no-control-regex -- the Journal's codes around underlined words
  for (const t of text.replace(/\x11(\s*)\x10/g, '$1').split(/([\x10\x11]|\[[^a-z\]\x10\x11]*\])/)) {
    if (t === '\x10') added = true;
    else if (t === '\x11') added = false;
    else if (/^\[[^a-z\]]*\]$/.test(t)) out.push({ text: t.slice(1, -1), mark: 'old' });
    else if (t) out.push(added ? { text: t, mark: 'new' } : { text: t });
  }
  return out;
}

const plain = (ps: Paragraph[], now = false) =>
  ps
    .map((p) =>
      p.spans
        .filter((s) => !now || s.mark !== 'old')
        .map((s) => s.text)
        .join(''),
    )
    .join(' ')
    .replace(/\s+/g, ' ');

const cut = (s: string, max: number) =>
  s.length <= max
    ? s
    : s
        .slice(0, max)
        .replace(/\s+\S*$/, '')
        .replace(/[;,.]$/, '') + '…';

/** Section numbers shifted by the amendment's real changes. */
export const isRenumbering = (h: Hunk) =>
  h.parts.length > 0 &&
  h.parts.every((p) =>
    /^(?:(?:and|or|by|of) )?(?:secs?\.|sections?|\*? ?Sec\.) [\d ,.–-]*(?:(?:and|or|through) [\d ,.–-]+)*$/i.test(
      plain(p.text).trim(),
    ),
  );

/** The amendment's first real change in a few words, eg '"$2,000" → "$5,000"'. */
export function amendmentGist(text: string | null, n = 110): string | null {
  if (!text) return null;
  const hunks = parseAmendment(text);
  // A change to the title states the whole amendment's subject.
  const title = hunks.find((h) => /title amendment/i.test(h.where ?? '') && h.parts.some((p) => p.kind === 'insert'));
  const trivial = (s?: string | null) => !s || s.replace(/\W/g, '').length < 3;
  for (const h of title ? [title, ...hunks] : hunks) {
    const del = h.parts.find((p) => p.kind === 'delete');
    const ins = h.parts.find((p) => p.kind === 'insert');
    const d = del && plain(del.text).replace(/"/g, '');
    // In a rewritten section only the marked words are new.
    const fresh = ins?.text.flatMap((p) => p.spans.filter((s) => s.mark === 'new' && /\w{3}/.test(s.text)));
    for (const p of ins?.text ?? []) {
      const at = p.spans.findIndex(
        (s, k) => s.mark === 'new' && p.spans.slice(k + 1).find((x) => x.text.trim())?.mark === 'old',
      );
      if (at < 0) continue;
      const old = p.spans
        .slice(at + 1)
        .find((x) => x.mark === 'old')!
        .text.toLowerCase();
      return `“${cut(old, n / 2)}” → “${cut(p.spans[at]!.text.trim(), n / 2)}”`;
    }
    const i =
      ins &&
      (fresh?.length
        ? fresh
            .map((s) => s.text.trim())
            .join(' … ')
            .replace(/^[;,.\s…]+(?:and\b[\s…]*)?/, '')
        : plain(ins.text, true).trim() || plain(ins.text));
    if (trivial(d) && trivial(i)) continue;
    if (d && i) return `“${cut(d, n / 2)}” → “${cut(i.replace(/"/g, ''), n / 2)}”`;
    if (i) return `Adds “${cut(i.replace(/^\*? ?(?:Sec\. \d+\. )?/, ''), n)}”`;
    if (d) return `Removes “${cut(d, n)}”`;
  }
  return null;
}
