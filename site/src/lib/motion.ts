// Roll-call titles are clerks' shorthand, eg 'SCS CSHB 57(FIN)\nThird Reading - Final Passage\nEffective Date'.
// This sorts votes into kinds and names each in plain words.

export type VoteKind =
  | 'amendment'
  | 'passage'
  | 'conference'
  | 'concur'
  | 'override'
  | 'effective-date'
  | 'court-rule'
  | 'reserve'
  | 'confirmation'
  | 'other';

// Also in 'CSHB 16(STA)', 'SCS CSSSHB 44(STA)' and 'HJR 5'.
const BILL_NUMBER = /[HS](?:B|JR|CR|R|SCR|CSR)\s*\d/;
const AMENDMENT = String.raw`(?:(?:\d+(?:st|nd|rd|d|th) )?(?:Corrected|Revised|Substitute|Replacement) )?Amendment (?:No\. ?)?(\d+)`;

function parse(title: string): { version: string | null; what: string } {
  let lines = title
    // The API sends some dashes with the wrong encoding.
    .replace(/â€[“”]/g, '-')
    .split('\n')
    .map((l) => l.trim())
    .filter(Boolean);
  // Joint sessions title each chamber's half of the vote with the chamber.
  if (lines.length > 1) lines = lines.filter((l) => !/^(house|senate)$/i.test(l));
  const version = BILL_NUMBER.test(lines[0] ?? '') && !/^shall\b/i.test(lines[0]!) ? lines[0]! : null;
  return { version, what: (version ? lines.slice(1) : lines).join(' ').replace(/\s+/g, ' ') };
}

/** 'Amendment No. 1 to Amendment No. 11 as amended' -> 'Amendment 11.1, as amended' */
export const plainAmendments = (s: string) =>
  s
    .replace(new RegExp(`${AMENDMENT}(?: as amended)? to ${AMENDMENT}`, 'gi'), 'Amendment\u00a0$2.$1')
    .replace(new RegExp(AMENDMENT, 'gi'), 'Amendment\u00a0$1')
    .replace(/(Amendment\u00a0[\d.]+) as amended/gi, '$1, as amended')
    .replace(/\u00a0/g, ' ');

/** '11', or '11.1' for amendment 1 to amendment 11. */
export const amendmentNo = (a: { number: number; sub: number | null }) =>
  a.sub === null ? String(a.number) : `${a.number}.${a.sub}`;

const stripReading = (s: string) =>
  s.replace(/^(?:second|third) reading\b\s*-?\s*/i, '').replace(/\s*-?\s*special order of business$/i, '');

export function voteKind(title: string | null | undefined): VoteKind {
  const { version, what } = parse(title ?? '');
  const s = stripReading(what);
  if (/^(?!table).*\bconfirm\s*-/i.test(s)) return 'confirmation';
  if (/override/i.test(s)) return 'override';
  // One Senate roll call can pass a bill along with its effective date, court rule or reserve spending.
  if (/conference committee report/i.test(s)) return 'conference';
  if (/concur in the/i.test(s)) return 'concur';
  if (version && /final passage|^-? ?on reconsideration/i.test(s)) return 'passage';
  if (/budget reserve/i.test(s)) return 'reserve';
  if (/effective date/i.test(s)) return 'effective-date';
  if (/court rule/i.test(s)) return 'court-rule';
  if (/^(?:Shall )?Amendment [\d.]+(?:, as amended)?(?: be adopted)?\W*(?:reconsideration)?$/i.test(plainAmendments(s)))
    return 'amendment';
  if (/^(?:shall the (?:senate|house) )?concur\b/i.test(s)) return 'concur';
  if (/^adopt$/i.test(s) && /\bCCS\b/.test(version ?? '')) return 'conference';
  if (version && /^(?:final passage|adopt|)\W*(?:on )?(?:reconsideration)?$/i.test(s)) return 'passage';
  return 'other';
}

/** What was voted on, eg 'Final passage' or 'Amendment 11.1'. */
export function voteMotion(title: string | null | undefined): string {
  if (!title) return 'Roll-call vote';
  const { version, what } = parse(title);
  const s = stripReading(what);
  const again = /\breconsideration\b/i.test(s) && !/take up/i.test(s) ? ' (reconsidered)' : '';
  switch (voteKind(title)) {
    case 'confirmation': {
      const m = /^(.*?)\s*Confirm\s*-\s*(.+)$/i.exec(s)!;
      return m[1] ? `Confirm ${m[2]}: ${m[1]}` : `Confirm ${m[2]}`;
    }
    case 'override':
      return /line item/i.test(s) ? 'Override of line-item vetoes' : 'Veto override';
    case 'reserve':
      return 'Spend from the budget reserve';
    case 'effective-date':
      return `Effective date${again}`;
    case 'court-rule':
      return `Court rule change${again}`;
    case 'amendment':
      return plainAmendments(s)
        .replace(/^Shall /i, '')
        .replace(/ be adopted/i, '')
        .replace(/\W*(?:reconsideration)?$/i, '')
        .concat(again);
    case 'concur':
      return `Agree to ${changedBy(version, s)} changes${again}`;
    case 'conference':
      return `Conference committee’s version${again}`;
    case 'passage':
      return `Final passage${again}`;
    default: {
      const about = /Amendment ([\d.]+)/.exec(plainAmendments(s))?.[1];
      const on = about ? ` amendment ${about}` : '';
      if (/ruling of the chair/i.test(s)) return `Uphold the chair’s ruling${on && ` on${on}`}`;
      if (about && /\btabled?\W*$/i.test(s)) return `Table${on}`;
      if (about && /from the table/i.test(s)) return `Take${on} from the table`;
      if (about && /\/Out of Order$/i.test(s)) return `Rule${on} out of order`;
      if (/\brecede\b/i.test(s) && !/take up|message/i.test(s)) return 'Give up its own changes';
      if (/^rescind previous action$/i.test(s.replace(/\W+$/, ''))) return 'Undo the previous vote';
      const undone = /^Discharge from (.*?)\s*Rescind Previous Action in discharging$/i.exec(s);
      if (undone) return `Undo the discharge from ${undone[1]}`;
      const speaker = /^(Representative .+|Senator .+) (Speaker of the House|President of the Senate)$/.exec(s);
      if (speaker) return `Elect ${speaker[1]} ${speaker[2]}`;
      return (
        plainAmendments(s)
          .replace(/^Shall (?:the (?:senate|house) (?=\w+ ))?/i, '')
          .replace(/\s*\?+$/, '')
          .replace(
            /(?<=\w )(?:Previous|Actions?|Failing|Adopt\w*|Take|Up|Reconsideration|Same|Day|Now|Return|Second|Third|Reading|Rescind|Tabling|Calendar|Resolution|Message|All|Amendments?|Conference|Report|Placed|Ratify|Ratified|Members?|Alternate|Public)\b/g,
            (w) => w.toLowerCase(),
          )
          .replace(/^\p{Ll}/u, (c) => c.toUpperCase()) ||
        version ||
        'Roll-call vote'
      );
    }
  }
}

function changedBy(version: string | null, s: string): string {
  const named = /concur in the (senate|house)/i.exec(s)?.[1];
  if (named) return named.toLowerCase() === 'house' ? 'House' : 'Senate';
  if (/^SCS\b|\bam S\b/.test(version ?? '')) return 'Senate';
  return /^HCS\b|\bam H\b/.test(version ?? '') ? 'House' : 'the other chamber’s';
}

/** The bill version a title names, eg 'CSHB 16(STA) am'. */
export const voteVersion = (title: string | null | undefined): string | null => parse(title ?? '').version;
