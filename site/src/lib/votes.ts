// What a roll call decided and what it takes to win, by kind of vote.
import { voteKind, type VoteKind } from './motion.ts';
import type { Vote } from './types.ts';

type Decided = Pick<Vote, 'title' | 'outcome' | 'chamber' | 'y' | 'n' | 'joint'>;

const WORDS: Partial<Record<VoteKind, [string, string]>> = {
  amendment: ['Adopted', 'Rejected'],
  confirmation: ['Confirmed', 'Rejected'],
  override: ['Veto overridden', 'Veto stands'],
  'effective-date': ['Approved', 'Failed'],
  'court-rule': ['Approved', 'Failed'],
  reserve: ['Approved', 'Failed'],
  concur: ['Agreed', 'Rejected'],
  passage: ['Passed', 'Failed'],
  conference: ['Passed', 'Failed'],
};

/** Null when neither the Journal nor the count settles it. */
export function votePassed(v: Decided): boolean | null {
  const kind = voteKind(v.title);
  // Some motions need more than the usual majority, eg changing the uniform rules.
  if (/\blacking the (?:required|necessary)|\bfailed to (?:pass|concur|adopt)\b/i.test(v.outcome ?? '')) return false;
  if (/ failed\.?$/i.test(v.outcome ?? '') && !/passed|effective date/i.test(v.outcome!)) return false;
  const y = v.y + (v.joint?.y ?? 0);
  const all = v.chamber === 'H' ? 40 : 20;
  switch (kind) {
    case 'confirmation':
      return v.joint ? y >= 31 : v.y > v.n;
    case 'override':
      // Spending bills need 45 of 60, others 40; the Journal says which way it went.
      if (/overrid|bec[ao]me law/i.test(v.outcome ?? '') && !/lacking|fail|not /i.test(v.outcome!)) return true;
      return /sustain|lacking|fail/i.test(v.outcome ?? '')
        ? false
        : v.joint && y < 40
          ? false
          : v.joint && y >= 45
            ? true
            : null;
    case 'effective-date':
    case 'court-rule':
      return v.y * 3 >= all * 2;
    case 'reserve':
      return v.y * 4 >= all * 3;
    case 'passage':
    case 'conference':
    case 'concur':
      if (v.joint) return y >= 31;
      return v.y > all / 2;
    case 'amendment':
      return v.y > v.n;
    default:
      if (!v.outcome) return null;
      // 'rescinded its previous action in failing HB 110' is a success.
      if (/previous action/i.test(v.outcome) && !/motion|not /i.test(v.outcome)) return v.y > v.n;
      return !/\b(not|fail\w*|lacking|defeated)\b/i.test(v.outcome);
  }
}

/** Confirmations, vetoes and executive orders are decided by both chambers' votes together. */
export const total = (v: Pick<Vote, 'y' | 'n' | 'joint'>) => ({
  y: v.y + (v.joint?.y ?? 0),
  n: v.n + (v.joint?.n ?? 0),
});

export function resultWord(v: Decided): string | null {
  const passed = votePassed(v);
  if (passed === null) return null;
  if (passed && /speaker of the house|president of the senate/i.test(v.title ?? '')) return 'Elected';
  return (WORDS[voteKind(v.title)] ?? ['Passed', 'Failed'])[passed ? 0 : 1];
}

/** One plain sentence on what the vote does; null when the title says it all. */
type Explained = Pick<Vote, 'title' | 'chamber' | 'joint' | 'billNumber' | 'outcome' | 'version'>;
export function explain(v: Explained): string | null {
  const [most, twoThirds, threeQuarters] = v.chamber === 'H' ? [21, 27, 30] : [11, 14, 15];
  const named = /lacking the (?:required|necessary) (\d+)/i.exec(v.outcome ?? '')?.[1];
  switch (voteKind(v.title)) {
    case 'confirmation':
      return v.joint
        ? 'The House and Senate meet together to approve or reject appointments. It takes 31 of the 60 legislators.'
        : 'Whether to approve the appointment.';
    case 'override':
      return 'The House and Senate meet together to decide whether a vetoed bill becomes law anyway. It takes 40 of the 60 legislators, or 45 for spending and taxes.';
    case 'effective-date':
      return `A separate vote on when the law starts. It takes ${twoThirds} votes; if it fails, the law starts 90 days after it is enacted.`;
    case 'court-rule':
      return `The bill changes how courts work, which takes a separate vote and ${twoThirds} votes to win.`;
    case 'reserve':
      return `Whether to pay for part of the budget from the state’s savings, the Constitutional Budget Reserve. It takes ${threeQuarters} votes.`;
    case 'concur':
      return `Whether to accept the changes the other chamber made. Takes ${most} votes; if it fails, the chambers must work out their differences.`;
    case 'conference':
      return `Whether to accept the version the House and Senate negotiators agreed on. Takes ${most} votes.`;
    case 'passage': {
      if (v.joint) return 'The House and Senate vote on this one together. It takes 31 of the 60 legislators.';
      // Suspending the Legislature's own rules takes two-thirds.
      const needs = named ?? (/suspending .*uniform rules/i.test(v.version?.title ?? '') ? twoThirds : most);
      return `Whether the ${v.chamber === 'H' ? 'House' : 'Senate'} approves the whole ${/R\s*\d/.test(v.billNumber ?? '') ? 'resolution' : 'bill'}. Takes ${needs} votes.`;
    }
    case 'other': {
      const what = explainMotion(v.title ?? '');
      return named ? `${what ?? 'A motion that needs more than a majority.'} Takes ${named} votes.` : what;
    }
    default:
      return null;
  }
}

function explainMotion(t: string): string | null {
  if (/\brecede\b/i.test(t)) return 'Whether to drop its own changes and accept the other chamber’s version.';
  if (/ruling of the chair/i.test(t))
    return 'A member challenged a decision by the presiding officer. A yea backs the presiding officer.';
  if (/rescind/i.test(t)) return 'Whether to undo an earlier vote.';
  if (/\btable/i.test(t) && !/from the table/i.test(t)) return 'Whether to set it aside without voting on it.';
  if (/discharge/i.test(t)) return 'Whether to take the bill away from a committee that hasn’t acted on it.';
  if (/return to second/i.test(t)) return 'Whether to reopen the bill so it can be amended.';
  return null;
}

/**
 * The Journal's account of an item as readable paragraphs: what led to the vote, without the
 * roll call itself, which pages show better.
 */
export function journalStory(text: string, title: string | null): string[] {
  const names = /^(Yeas|Nays|Excused|Absent|Abstain\w*|YEAS|TOTAL):?\s/;
  const titled = (title ?? '').replace(/\s+/g, '').toLowerCase();
  const out = text
    .split(/\n\s*\n/)
    .map((p) => p.trim())
    .filter((p) => p && !names.test(p) && p.replace(/\s+/g, '').toLowerCase() !== titled)
    .map((p) =>
      p
        // oxlint-disable-next-line no-control-regex -- the Journal's own codes
        .replace(/[\x10\x11]/g, '')
        .replace(/\s+/g, ' ')
        .replace(/ ?The roll was taken with the following result:$/, '')
        .replace(/^[HS](?:B|[A-Z]*R) \d+ (?=Representative |Senator )/, ''),
    )
    .filter((p) => !BILL_ALONE.test(p) && /[a-z]/.test(p));
  return out;
}
const BILL_ALONE = /^[HS](B|JR|CR|R|SCR|CSR) \d+$/;

/** The voters whose name, district or party starts with every word typed. */
export function findVoters<T extends { name: string; district: string | null; party: string | null }>(
  voters: T[],
  typed: string,
  partyName: (party: string | null) => string,
): T[] {
  const words = fold(typed).split(/\s+/).filter(Boolean);
  if (!words.length) return voters;
  return voters.filter((m) => {
    const has = fold(`${m.name} ${m.name.replace(/[-']/g, ' ')} ${m.district ?? ''} ${partyName(m.party)}`).split(
      /\s+/,
    );
    return words.every((w) => has.some((h) => (/^\d+$/.test(w) ? h === w : h.startsWith(w))));
  });
}

const fold = (s: string) => s.normalize('NFD').replace(/\p{M}/gu, '').replace(/’/g, "'").toLowerCase();
