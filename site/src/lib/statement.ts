// Sponsor statements come from PDFs: a letterhead, then prose cut into print lines.

const ADDRESS =
  /@|\(\d{3}\)|\d{3}-\d{4}|\b(phone|fax|room|state capitol|capitol bldg|interim|session:|juneau, a|serving house|toll.free|p\.?o\.? box)\b/i;
const HEADING =
  /^(sponsor statement|senate bill|house bill|(senate|house) (joint |concurrent )?resolution|[hs](b|jr|cr|r) ?\d+)/i;
const BULLET = /^[•●▪◦o–-]\s/;

/** The statement as paragraphs, from its first sentence on. Everything when no prose stands out. */
export function statementBody(text: string): string[] {
  const lines = text.split('\n').map((l) => l.trim());
  const isProse = (l: string) =>
    l.length >= 55 &&
    !ADDRESS.test(l) &&
    (!HEADING.test(l) || (l.length > 60 && !/\bAn Act\b/.test(l))) &&
    (l.match(/(?<= )[a-z]+/g)?.length ?? 0) >= 4;
  // The bill's official title is quoted above many statements; it is on the page already.
  let start = -1;
  let inTitle = false;
  for (let i = 0; i < lines.length; i++) {
    const l = lines[i]!;
    if (/^["“]?An Act\b/.test(l)) inTitle = true;
    const was = inTitle;
    if (inTitle && (!l || /[.”"]$/.test(l))) inTitle = false;
    if (!was && isProse(l) && (isProse(lines[i + 1] ?? '') || /[.!?]$/.test(l) || (lines[i + 1] ?? '').length > 20)) {
      start = i;
      break;
    }
  }
  // The first long line can be the middle of a sentence.
  if (start >= 0 && /^[a-z]/.test(lines[start]!)) {
    let back = start;
    while (back > start - 4 && /^[a-z]/.test(lines[back]!) && lines[back - 1]) back--;
    const begins = (l: string) => /^[A-Z]/.test(l) && !HEADING.test(l) && !ADDRESS.test(l) && !/\bAn Act\b/.test(l);
    const ahead = lines.findIndex((l, i) => i > start && isProse(l) && begins(l));
    if (begins(lines[back]!)) start = back;
    else if (ahead > 0) start = ahead;
  }
  // A second letterhead often follows the text.
  const end = lines.findLastIndex(
    (l) => isProse(l) || BULLET.test(l) || (/[a-z] [a-z]+.*[.!?]["”]?$/.test(l) && !ADDRESS.test(l)),
  );
  const body = start < 0 ? lines : lines.slice(start, Math.max(end, start) + 1);
  const width = Math.max(...body.map((l) => l.length));
  const out: string[] = [];
  let open = false;
  for (const l of body) {
    if (!l) {
      open = false;
      continue;
    }
    if (open && !BULLET.test(l)) out[out.length - 1] += ` ${l}`;
    else out.push(l);
    // A line well short of the margin that ends a sentence ends its paragraph.
    open = !(l.length < width * 0.8 && (/[.!?:”"]$/.test(l) || l.length < width * 0.4));
  }
  return out;
}
