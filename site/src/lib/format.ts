import type { Chamber, Choice, Tally } from './types.ts';

export * from './motion.ts';

export const SITE_NAME = 'Alaska Legislative Data';
/** Public address of the site; used for canonical links, sitemaps and structured data. */
export const SITE_URL =
  (import.meta.env.VITE_SITE_URL as string | undefined) ?? 'https://legislature.shipcreekgroup.app';

export const fmt = (n: number) => n.toLocaleString('en-US');

export function legYears(n: number): string {
  const start = 1959 + (n - 1) * 2;
  return `${start}–${start + 1}`;
}

export function ordinal(n: number): string {
  const s = n % 100;
  if (s > 10 && s < 14) return `${n}th`;
  return n + ({ 1: 'st', 2: 'nd', 3: 'rd' }[n % 10] ?? 'th');
}

export const legName = (n: number) => `${ordinal(n)} Legislature`;
export const chamberName = (c: Chamber | string) => (c === 'H' ? 'House' : 'Senate');
export const memberTitle = (c: Chamber | string) => (c === 'H' ? 'Representative' : 'Senator');
export const memberTitleShort = (c: Chamber | string) => (c === 'H' ? 'Rep.' : 'Sen.');

const PARTY: Record<string, string> = {
  D: 'Democrat',
  R: 'Republican',
  I: 'Independent',
  L: 'Libertarian',
  N: 'Nonpartisan',
};
export const partyName = (p: string | null | undefined) => (p ? (PARTY[p] ?? p) : 'Party unknown');
export const partyPlural = (p: string | null | undefined) =>
  p === 'N' ? 'Nonpartisan members' : p === 'I' ? 'Independents' : p ? partyName(p) + 's' : 'Party unknown';

export const CHOICE: Record<Choice, string> = { Y: 'Yea', N: 'Nay', E: 'Excused', A: 'Absent' };

export function date(d: string | null | undefined, style: 'long' | 'short' = 'long'): string {
  if (!d) return 'Date unknown';
  const dt = new Date(d + 'T12:00:00Z');
  return dt.toLocaleDateString('en-US', {
    timeZone: 'UTC',
    month: style === 'long' ? 'long' : 'short',
    day: 'numeric',
    year: 'numeric',
  });
}

export const tallyText = (t: Tally) => `${t.y}–${t.n}`;

/** Collapse whitespace and cut to a length suitable for a meta description. */
export function clip(s: string, n = 155): string {
  const flat = s.replace(/\s+/g, ' ').trim();
  return flat.length <= n ? flat : flat.slice(0, n - 1).replace(/\s+\S*$/, '') + '…';
}

export const akleg = {
  bill: (leg: number, number: string) =>
    `https://www.akleg.gov/basis/Bill/Detail/${leg}?Root=${encodeURIComponent(number.replace(/\s+/g, ''))}`,
  legislator: (leg: number, code: string) =>
    `https://www.akleg.gov/basis/Member/Detail/${leg}?code=${encodeURIComponent(code)}`,
};
export const legFull = (n: number) => `${ordinal(n)} Alaska State Legislature`;

const SMALL_WORDS = new Set(['of', 'and', 'the', 'to', 'in', 'on', 'for']);

/** BASIS stores subjects in capitals ("FISH & GAME (FISH)"); pages show "Fish & Game (Fish)". */
export function subjectName(s: string): string {
  return s
    .toLowerCase()
    .split(' ')
    .map((w, i) => (i > 0 && SMALL_WORDS.has(w) ? w : w.replace(/^(\(?)(\p{L})/u, (_, p, c) => p + c.toUpperCase())))
    .join(' ');
}

const AK = 'America/Anchorage';

/** "November 29, 2026" for a timestamp, in Alaska time. */
export const akDate = (iso: string) =>
  new Date(iso).toLocaleDateString('en-US', { timeZone: AK, month: 'long', day: 'numeric', year: 'numeric' });

/** "November 29, 2026, 1:57 AM AKST" for a timestamp. */
export const akDateTime = (iso: string) =>
  new Date(iso).toLocaleString('en-US', {
    timeZone: AK,
    month: 'long',
    day: 'numeric',
    year: 'numeric',
    hour: 'numeric',
    minute: '2-digit',
    timeZoneName: 'short',
  });

/** "Changed November 22, 2026", "Unchanged since November 21, 2026", or null with no history. */
export function freshnessText(r: { changed: string | null; trackedSince: string | null }): string | null {
  if (r.changed) return `Changed ${date(r.changed)}`;
  if (r.trackedSince) return `Unchanged since ${date(r.trackedSince)}`;
  return null;
}

/** BASIS titles run together: 'CAMPAIGN FINANCE;CONTRIBUTION LIMITS;APOC'. */
export const billTitle = (t: string | null | undefined) => (t ?? '').replace(/;(?=\S)/g, '; ');

/** Splits Journal text at the codes around underlined words, which an amendment adds to existing law. */
export function underlined(text: string): { text: string; added: boolean }[] {
  return (
    text
      // oxlint-disable-next-line no-control-regex -- the Journal's own codes
      .split(/(\x10[^\x11]*\x11)/)
      .filter(Boolean)
      // oxlint-disable-next-line no-control-regex -- the same codes
      .map((t) => ({ text: t.replace(/[\x10\x11]/g, ''), added: t.startsWith('\x10') }))
  );
}

/** 'Representative Saddler' -> 'Rep. Saddler'; a long list becomes its first name 'and 17 others'. */
export function offeredByShort(s: string): string {
  const m = /^(Representative|Senator)s? (.+)$/.exec(s);
  if (!m) return s;
  const people = m[2]!.split(/,\s*(?:and )?|\s+and\s+/).filter(Boolean);
  const title = m[1] === 'Senator' ? 'Sen.' : 'Rep.';
  return people.length > 2
    ? `${title} ${people[0]} and ${people.length - 1} others`
    : `${title} ${people.join(' and ')}`;
}

/** The official title without the quotation marks of print. */
export const officialTitle = (s: string) => s.trim().replace(/^["“]|["”]$/g, '');
