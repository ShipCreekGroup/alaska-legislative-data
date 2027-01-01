// The cleaned layer: rows of the published tables (people, members, bills,
// votes, choices, bill_versions, amendments, journals), fetched through a raw
// client. Sources stay apart: client.ts for the API, website.ts for files the
// API only links to, journal.ts for what has to be read out of Journal text.
//
//   import { createBasis } from 'alaska-legislative-api';
//   import { createTables } from 'alaska-legislative-api/tables';
//   const tables = createTables(createBasis());
//   const bills = await tables.bills({ legislature: 34 });
import { createWebsite, secureUrl, type Basis, type Logger, type Website } from '../client.ts';
import type { Vote } from '../types.gen.ts';
import { billLineNumbers, cleanBillText } from '../website.ts';
import {
  cleanBill,
  cleanBillVersion,
  compareBy,
  fixString,
  memberCodes,
  splitVotes,
  voteAmendmentId,
} from './clean.ts';
import { bundledCurated, checkCurated, type Curated } from './curated.ts';
import { actionId, billId, journalId, sponsorId, voteId } from './ids.ts';
import { cleanJournalText, matchRollCalls, parseJournal, type JournalAmendment } from './journal.ts';
import type {
  ActionRow,
  AmendmentRow,
  BillRow,
  BillVersionRow,
  ChoiceRow,
  JournalRow,
  MemberRow,
  PersonRow,
  SponsorRow,
  VoteRow,
} from './rows.ts';

export * from './clean.ts';
export * from './curated.ts';
export * from './ids.ts';
export * from './journal.ts';
export * from './rows.ts';

/** The API has no bills before the 12th legislature. */
export const FIRST_BILL_LEGISLATURE = 12;
/** The API has no roll-call votes before the 19th legislature. */
export const FIRST_VOTE_LEGISLATURE = 19;
/** Bill pages list documents from the 26th legislature on. */
export const FIRST_STATEMENT_LEGISLATURE = 26;
/** The API links to sponsor statements from this legislature on; before it, only the website's bill pages do. */
export const FIRST_API_STATEMENT_LEGISLATURE = 34;

/** Members whose vote requests always fail on the server. */
const KNOWN_FAILING_MEMBERS = new Set(['18:GRS', '18:HUD', '18:DVG']);

export interface TablesOptions {
  /** People, members and vote descriptions to use instead of the bundled lists, eg read from edited CSVs. */
  curated?: Curated;
  /** Problems in the data (eg votes by unknown member codes) go to `logger.warn`. Default: `console.warn`. */
  logger?: Pick<Logger, 'warn'>;
  /** Where sponsor statements come from. Default: akleg.gov, sharing `basis`'s rate limit. */
  website?: Website;
  /** Reads a PDF's text, for BillSponsorStatementText. Without it that column stays null. */
  pdfText?: (pdf: Uint8Array) => Promise<string>;
  /** Requests in flight at once when one table needs many (votes, bill versions). Default 20. */
  concurrency?: number;
}

export interface LegislatureParams {
  /** eg 34 for 2025-2026 */
  legislature: number;
}

export interface BillsParams extends LegislatureParams {
  /**
   * Fill in the sponsor statement columns, which are null otherwise. One
   * request per statement, plus one per bill before the 34th legislature.
   */
  sponsorStatements?: boolean;
}

export interface BillActionsParams extends LegislatureParams {
  /** Bill numbers, eg ['HB 16']. Default: all of the legislature's bills, which takes one more request. */
  bills?: string[];
}

export interface AmendmentsParams extends LegislatureParams {
  /** From `journals()`. */
  journals: JournalRow[];
  /** The legislature's bills. Fetched if not given. */
  bills?: BillRow[];
}

export interface VotesParams extends LegislatureParams {
  /** The legislature's bills, to link votes to them. Fetched if not given. */
  bills?: BillRow[];
  /** From `journals()`, to fill in the Journal columns, which are null otherwise. */
  journals?: JournalRow[];
}

export interface VotesResult {
  votes: VoteRow[];
  choices: ChoiceRow[];
}

export interface BillVersionsParams extends LegislatureParams {
  /** Bill numbers to check, eg ['HB 16']. Default: every bill in the legislature. */
  bills?: string[];
  /** Download each version's plain text. Default true. A function decides per version. */
  text?: boolean | ((version: { legislature: number; bill: string; version: string; id: string }) => boolean);
  /** BillVersionIds to leave out, eg ones you already have. Their text isn't downloaded. */
  skip?: Set<string>;
}

export interface Tables {
  people(): Promise<PersonRow[]>;
  /** Every legislature's members, or one legislature's. */
  members(params?: Partial<LegislatureParams>): Promise<MemberRow[]>;
  bills(params: BillsParams): Promise<BillRow[]>;
  /**
   * Roll calls and each member's choice. Fetched member by member, so this
   * takes one request per member code.
   */
  votes(params: VotesParams): Promise<VotesResult>;
  /** One request per bill, plus one per version for the text. */
  billVersions(params: BillVersionsParams): Promise<BillVersionRow[]>;
  /** Each bill's recorded steps and its sponsors, 19th legislature on. One request per bill. */
  billActions(params: BillActionsParams): Promise<{ actions: ActionRow[]; sponsors: SponsorRow[] }>;
  /** The House and Senate Journals, one row per chamber and day. One request per row. */
  journals(params: LegislatureParams): Promise<JournalRow[]>;
  /** Floor amendments, read out of the Journals. Sends no requests if given `bills`. */
  amendments(params: AmendmentsParams): Promise<AmendmentRow[]>;
}

/**
 * Throws `BasisError` with `isDataUnavailable` for a legislature the API has
 * no data for yet.
 */
export function createTables(basis: Basis, options: TablesOptions = {}): Tables {
  const curated = options.curated ?? bundledCurated();
  if (options.curated) checkCurated(curated);
  const warn = (msg: string) => (options.logger ?? console).warn(msg);
  const concurrency = options.concurrency ?? 20;
  const website = options.website ?? createWebsite({ http: basis.http });
  const descriptions = new Map(curated.voteDescriptions.map((d) => [d.VoteId, d.VoteDescription]));

  /** Links to each bill's latest sponsor statement, by BillId. */
  const statementUrls = async (legislature: number, rows: BillRow[]): Promise<Map<string, string>> => {
    const urls = new Map<string, string>();
    if (legislature >= FIRST_API_STATEMENT_LEGISLATURE) {
      // The API leaves SponsorUrl empty unless asked for sponsors.
      for (const b of await basis.bills.list({ session: legislature, query: { sponsors: true } })) {
        if (b.SponsorUrl.trim()) urls.set(billId(legislature, b.BillNumber), secureUrl(b.SponsorUrl));
      }
      return urls;
    }
    const failures = new Failures();
    await mapLimit(rows, concurrency, async (b) => {
      try {
        const docs = await website.billDocuments({ session: legislature, bill: b.BillNumber });
        const statement = docs.find((d) => isSponsorStatement(d.name));
        if (statement) urls.set(b.BillId, statement.url);
      } catch (e) {
        failures.add(e);
      }
    });
    failures.report(warn, `Legislature ${legislature}: no document list for`, 'bills');
    return urls;
  };

  const addSponsorStatements = async (legislature: number, rows: BillRow[]): Promise<void> => {
    let urls: Map<string, string>;
    try {
      urls = await statementUrls(legislature, rows);
    } catch (e) {
      warn(`Legislature ${legislature}: no sponsor statements: ${String(e)}`);
      return;
    }
    const failures = new Failures();
    await mapLimit(rows, concurrency, async (row) => {
      const url = urls.get(row.BillId);
      if (!url) return;
      row.BillSponsorStatementUrl = url;
      if (!options.pdfText) return;
      try {
        const file = await website.file(url);
        if (isPdf(file)) row.BillSponsorStatementText = fixString(await options.pdfText(file));
      } catch (e) {
        failures.add(e);
      }
    });
    failures.report(warn, `Legislature ${legislature}: no text for`, 'sponsor statements');
  };

  const bills = async ({ legislature, sponsorStatements }: BillsParams): Promise<BillRow[]> => {
    const raw = await basis.bills.list({ session: legislature, query: { subjects: true } });
    const byId = new Map<string, BillRow>();
    for (const b of raw) {
      const row = cleanBill(legislature, b);
      if (byId.has(row.BillId)) warn(`Duplicate bill ${row.BillId}; keeping the first`);
      else byId.set(row.BillId, row);
    }
    const rows = [...byId.values()].sort(compareBy((b) => b.BillId));
    if (sponsorStatements && legislature >= FIRST_STATEMENT_LEGISLATURE) await addSponsorStatements(legislature, rows);
    return rows;
  };

  return {
    people: async () => curated.people.map((p) => ({ ...p })),

    members: async ({ legislature } = {}) =>
      curated.members
        .filter((m) => legislature === undefined || m.LegislatureNumber === legislature)
        .map((m) => ({ ...m })),

    bills,

    async votes({ legislature, bills: given, journals }) {
      if (legislature < FIRST_VOTE_LEGISLATURE) return { votes: [], choices: [] };
      const billRows = given ?? (await bills({ legislature }));
      const members = curated.members.filter((m) => m.LegislatureNumber === legislature);
      const codes = [...new Set(members.flatMap(memberCodes))];
      const perCode = await mapLimit(codes, concurrency, async (code) => {
        try {
          const ms = await basis.members.list({ session: legislature, query: { members: { code }, votes: true } });
          return ms.flatMap((m) => m.Votes ?? []).map((vote: Vote) => ({ leg: legislature, vote }));
        } catch (e) {
          if (KNOWN_FAILING_MEMBERS.has(`${legislature}:${code}`)) {
            warn(`Skipping votes for ${legislature}:${code} (known server error)`);
            return [];
          }
          throw e;
        }
      });
      const raw = perCode.flat();
      const split = splitVotes(raw, new Set(billRows.map((b) => b.BillId)), members);
      for (const v of split.votes) v.VoteDescription = descriptions.get(v.VoteId) ?? '';
      if (journals) addJournalColumns(split.votes, raw, journals);
      for (const u of new Set(split.unmatched.map((u) => `${u.leg}:${u.code}`))) {
        warn(`Votes by member code ${u} have no matching member; dropped`);
      }
      return {
        votes: split.votes.sort(compareBy((v) => v.VoteId)),
        choices: split.choices.sort(
          compareBy(
            (c) => c.VoteId,
            (c) => c.MemberId,
          ),
        ),
      };
    },

    async billVersions({ legislature, bills: numbers, text = true, skip = new Set() }) {
      const billNumbers = numbers ?? (await bills({ legislature })).map((b) => b.BillNumber);
      const perBill = await mapLimit(billNumbers, concurrency, async (number) => {
        const detail = await basis.bills.list({
          session: legislature,
          query: { bills: { bill: number }, versions: { fulltext: 'urlonly' } },
        });
        const found = new Map<string, BillVersionRow>();
        for (const bill of detail) {
          if (billId(legislature, bill.BillNumber) !== billId(legislature, number)) continue;
          for (const v of bill.Versions ?? []) {
            const row = cleanBillVersion(legislature, number, v, null);
            if (skip.has(row.BillVersionId) || found.has(row.BillVersionId)) continue;
            const wanted =
              typeof text === 'function'
                ? text({ legislature, bill: number, version: v.VersionLetter, id: row.BillVersionId })
                : text;
            if (wanted) {
              try {
                const raw = await basis.billText.getRaw({
                  session: legislature,
                  bill: number,
                  version: v.VersionLetter,
                });
                row.BillVersionFullText = cleanBillText(raw);
                row.BillVersionLineNumbers = billLineNumbers(raw);
              } catch (e) {
                warn(`No text for ${row.BillVersionId}: ${String(e)}`);
              }
            }
            found.set(row.BillVersionId, row);
          }
        }
        return [...found.values()];
      });
      return perBill.flat().sort(compareBy((v) => v.BillVersionId));
    },

    async billActions({ legislature, bills: numbers }) {
      if (legislature < FIRST_VOTE_LEGISLATURE) return { actions: [], sponsors: [] };
      const billNumbers = numbers ?? (await bills({ legislature })).map((b) => b.BillNumber);
      const memberIds = new Map(
        curated.members
          .filter((m) => m.LegislatureNumber === legislature)
          .flatMap((m) => memberCodes(m).map((code) => [code, m.MemberId] as const)),
      );
      const actions = new Map<string, ActionRow>();
      const sponsors = new Map<string, SponsorRow>();
      await mapLimit(billNumbers, concurrency, async (number) => {
        const found = await basis.bills.list({
          session: legislature,
          query: { bills: { bill: number }, actions: true, sponsors: true },
        });
        for (const b of found) {
          const BillId = billId(legislature, b.BillNumber);
          if (BillId !== billId(legislature, number)) continue;
          for (const a of b.Actions ?? []) {
            const row: ActionRow = {
              ActionId: actionId(legislature, number, Number(a.Seq)),
              BillId,
              LegislatureNumber: legislature,
              ActionSequence: Number(a.Seq),
              ActionDate: a.JrnDate,
              ActionChamber: a.Chamber,
              ActionCode: a.Code,
              ActionText: a.Text.trim(),
              ActionJournalPage: pageNumber(a.JrnPage),
            };
            if (!actions.has(row.ActionId)) actions.set(row.ActionId, row);
          }
          for (const s of b.Sponsors ?? []) {
            const committee = s.SponsoringCommittee;
            const row: SponsorRow = {
              SponsorId: sponsorId(legislature, number, Number(s.SponsorSeq)),
              BillId,
              LegislatureNumber: legislature,
              SponsorSequence: Number(s.SponsorSeq),
              SponsorName:
                fixString(s.Name) ?? fixString(typeof committee === 'string' ? committee : committee?.Name) ?? '',
              SponsorIsPrime: s.isPrime,
              SponsorChamber: s.Chamber,
              MemberId: memberIds.get(s.SponsoringMember?.Code.trim() ?? '') ?? null,
            };
            if (!sponsors.has(row.SponsorId)) sponsors.set(row.SponsorId, row);
          }
        }
      });
      return {
        actions: [...actions.values()].sort(compareBy((a) => a.ActionId)),
        sponsors: [...sponsors.values()].sort(compareBy((s) => s.SponsorId)),
      };
    },

    async journals({ legislature }) {
      if (legislature < FIRST_VOTE_LEGISLATURE) return [];
      const days = (await basis.sessions.get({ session: legislature, query: { journals: true } })).Journals ?? [];
      const failures = new Failures();
      const rows = await mapLimit(days, concurrency, async (day): Promise<JournalRow> => {
        const row: JournalRow = {
          JournalId: journalId(legislature, day.Chamber, day.JournalDate),
          LegislatureNumber: legislature,
          JournalChamber: day.Chamber,
          JournalDate: day.JournalDate,
          JournalStartPage: pageNumber(day.StartPage),
          JournalEndPage: pageNumber(day.EndPage),
          JournalPdfUrl: null,
          JournalText: null,
        };
        try {
          const session = await basis.sessions.get({
            session: legislature,
            query: { journals: { chamber: day.Chamber, date: day.JournalDate, fulltext: true } },
          });
          const full = session.Journals?.find((j) => j.Chamber === day.Chamber && j.JournalDate === day.JournalDate);
          row.JournalPdfUrl = full?.Url || null;
          if (full?.Data) row.JournalText = cleanJournalText(decodeBase64(full.Data)) || null;
        } catch (e) {
          failures.add(e);
        }
        return row;
      });
      failures.report(warn, `Legislature ${legislature}: no text for`, 'Journals');
      const byId = new Map<string, JournalRow>();
      for (const row of rows) {
        if (byId.has(row.JournalId)) warn(`Duplicate Journal ${row.JournalId}; keeping the first`);
        else byId.set(row.JournalId, row);
      }
      return [...byId.values()].sort(compareBy((j) => j.JournalId));
    },

    async amendments({ legislature, journals, bills: given }) {
      const billIds = new Set((given ?? (await bills({ legislature }))).map((b) => b.BillId));
      const out = new Map<string, AmendmentRow>();
      for (const j of [...journals].sort(compareBy((x) => x.JournalDate))) {
        if (!j.JournalText) continue;
        const parsed = parseJournal(j.JournalText);
        for (const a of parsed.amendments) {
          const row = amendmentRow(j, a);
          if (!row || !billIds.has(row.BillId)) continue;
          // Offered again, eg after a mistake: keep the offer that was decided, else the latest.
          const earlier = out.get(row.AmendmentId);
          if (earlier?.AmendmentOutcome && !row.AmendmentOutcome) continue;
          out.set(row.AmendmentId, row);
        }
        for (const a of parsed.laterOutcomes) {
          const row = out.get(voteAmendmentId(legislature, a.bill, j.JournalChamber, a.amendment) ?? '');
          // Only what was left open: a decided amendment's number can come up again in other motions.
          if (row && (!row.AmendmentOutcome || row.AmendmentOutcome === 'tabled')) row.AmendmentOutcome = a.outcome;
        }
      }
      return [...out.values()].sort(compareBy((a) => a.AmendmentId));
    },
  };
}

function amendmentRow(j: JournalRow, a: JournalAmendment): AmendmentRow | null {
  if (!a.bill) return null;
  const id = voteAmendmentId(j.LegislatureNumber, a.bill, j.JournalChamber, a.amendment);
  return id === null
    ? null
    : {
        AmendmentId: id,
        BillId: billId(j.LegislatureNumber, a.bill),
        LegislatureNumber: j.LegislatureNumber,
        AmendmentChamber: j.JournalChamber,
        AmendmentNumber: a.amendment.number,
        AmendmentSubNumber: a.amendment.sub,
        AmendmentDate: j.JournalDate,
        AmendmentOfferedBy: a.offeredBy,
        AmendmentOutcome: a.outcome,
        AmendmentText: a.text,
        JournalId: j.JournalId,
      };
}

function addJournalColumns(votes: VoteRow[], raw: Array<{ leg: number; vote: Vote }>, journals: JournalRow[]): void {
  // Counted from the raw votes, which include members the curated list doesn't know.
  const choices = new Map<string, Map<string, string>>();
  for (const { leg, vote } of raw) {
    const id = voteId(leg, vote.VoteNum);
    if (!choices.has(id)) choices.set(id, new Map());
    choices.get(id)!.set(vote.Member, vote.Vote.trim());
  }
  const count = (id: string, choice: string) =>
    [...(choices.get(id)?.values() ?? [])].filter((c) => c === choice).length;

  for (const chamber of ['H', 'S']) {
    const toMatch = votes
      .filter((v) => v.VoteChamber === chamber)
      .sort(compareBy((v) => v.VoteNumber))
      .map((row) => ({
        row,
        title: row.VoteTitle,
        date: row.VoteDate,
        yeas: count(row.VoteId, 'Y'),
        nays: count(row.VoteId, 'N'),
      }));
    const rollCalls = journals
      .filter((j) => j.JournalChamber === chamber && j.JournalText)
      .flatMap((j) =>
        parseJournal(j.JournalText!).rollCalls.map((r) => ({ ...r, date: j.JournalDate, journal: j.JournalId })),
      );
    for (const [{ row }, r] of matchRollCalls(toMatch, rollCalls)) {
      row.VoteQuestion = r.question;
      row.VoteOutcome = r.outcome;
      row.VoteJournalId = r.journal;
      row.VoteJournalText = r.excerpt;
    }
  }
}

/** Old names vary: 'HB 10 Sponsor Statement.doc', 'SB5 - Statement of Sponsor.pdf', 'Sponsor Stmt.pdf'. */
export function isSponsorStatement(name: string): boolean {
  return /sponsor.{0,25}(statement|stmt)|(statement|stmt).{0,10}sponsor/i.test(name);
}

function isPdf(file: Uint8Array): boolean {
  // Some start with a few stray bytes, which readers accept.
  return new TextDecoder('latin1').decode(file.subarray(0, 1024)).includes('%PDF-');
}

function pageNumber(s: string): number | null {
  return /^\s*\d+\s*$/.test(s) ? Number(s) : null;
}

function decodeBase64(s: string): string {
  return new TextDecoder().decode(Uint8Array.from(atob(s), (c) => c.charCodeAt(0)));
}

/** Counts failures so a missing source gives one warning, not thousands. */
class Failures {
  private count = 0;
  private first: unknown;
  add(e: unknown): void {
    if (this.count++ === 0) this.first = e;
  }
  report(warn: (msg: string) => void, before: string, what: string): void {
    if (this.count) warn(`${before} ${this.count} ${what}, eg ${String(this.first)}`);
  }
}

/** Like Promise.all(items.map(f)), with at most `limit` pending at once. Order is preserved. */
export async function mapLimit<T, R>(items: T[], limit: number, f: (x: T) => Promise<R>): Promise<R[]> {
  const out: R[] = [];
  let next = 0;
  const worker = async () => {
    while (next < items.length) {
      const i = next++;
      out[i] = await f(items[i]!);
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
  return out;
}
