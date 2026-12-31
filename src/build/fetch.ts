// `akleg fetch`: download legislatures from the API into the raw store.
//
// The same tables code that `akleg build` replays makes the requests, so
// every response a build needs is recorded. Bill text is downloaded once per
// version. With `refetch: 'as-needed'` (the default), closed legislatures (not
// the current one or the latest with data) are answered from the store where
// a response is already recorded, so a fill that was interrupted picks up
// where it stopped; the current and latest legislatures are always re-requested.
//
// Two other things are only downloaded while they can still change: documents
// (sponsor statements) once each, and a day's Journal until two weeks after it.
//
// The log of what was fetched is saved every minute (and on cancel), so an
// interrupted run's downloads aren't fetched again next time.
import {
  BasisError,
  billTextUrl,
  createBasis,
  currentLegislature,
  type ClientOptions,
  type Logger,
} from '../client.ts';
import {
  NotInStoreError,
  RawIndex,
  isDocumentUrl,
  legislatureOfUrl,
  replayFetch,
  requestKey,
  type LogEntry,
  type RawStore,
} from '../store/raw.ts';
import { FIRST_BILL_LEGISLATURE, FIRST_VOTE_LEGISLATURE, createTables, type Curated } from '../tables/index.ts';

/** Bill text is only kept from the 26th legislature on. */
export const FIRST_VERSION_LEGISLATURE = 26;

/** Journals are corrected for a while after they're printed. */
const JOURNAL_SETTLES_DAYS = 14;

export interface FetchOptions {
  raw: RawStore;
  /** Legislatures to fetch. Default: the current one, the latest with data, and any never fetched. */
  legislatures?: number[];
  /** Fetch every legislature (the one-time full fill takes hours, mostly bill text). */
  all?: boolean;
  /**
   * 'as-needed' (default): in closed legislatures, reuse responses already in
   * the store and request only the missing ones. 'always': re-request everything
   * except bill text.
   */
  refetch?: Refetch;
  /** Don't download bill text for new versions. */
  skipText?: boolean;
  /** Also re-check bills that had no versions yet in legislatures not being fetched (slow). */
  recheckMissingVersions?: boolean;
  curated?: Curated;
  /** Options for the live client, eg `fetch` in tests. */
  client?: ClientOptions;
  logger?: Logger;
  /** The run's date, yyyy-mm-dd. Default today (UTC). */
  date?: string;
  /** Save the log of what's been fetched this often, so a cancelled or crashed run keeps its progress. Default 60s. */
  checkpointMs?: number;
  /** Also save it after this many new responses. Default 1000. */
  checkpointEvery?: number;
  /** Save progress, then exit, on SIGINT or SIGTERM (eg when a GitHub Actions run is cancelled). */
  saveOnSignal?: boolean;
  now?: Date;
}

export type Refetch = 'always' | 'as-needed';

export interface FetchSummary {
  date: string;
  legislatures: number[];
  requests: number;
  warnings: string[];
}

const quiet: Logger = { debug() {}, info: console.error, warn: console.error, error: console.error };

export async function fetchRaw(opts: FetchOptions): Promise<FetchSummary> {
  const log = opts.logger ?? quiet;
  const date = opts.date ?? (opts.now ?? new Date()).toISOString().slice(0, 10);
  const warnings: string[] = [];
  const warn = (m: string) => {
    warnings.push(m);
    log.warn(m);
  };
  const index = new RawIndex(await opts.raw.loadLog());
  const current = currentLegislature(opts.now);
  const legislatures = opts.legislatures ?? defaultLegislatures(index, current, opts.all ?? false);
  const refetch = opts.refetch ?? 'as-needed';
  const latest = Math.max(0, ...index.legislatures());
  const reusable = (leg: number | null) => refetch === 'as-needed' && leg !== null && leg < current && leg !== latest;
  log.info(`Fetching legislatures ${legislatures.join(', ')} into ${opts.raw.blobs.name} (refetch ${refetch})`);

  // Log entries not yet saved. Each one's body is already in the store.
  const sink: LogEntry[] = [];
  let saved = 0;
  let saving: Promise<void> = Promise.resolve();
  const checkpoint = (): Promise<void> => {
    const run = async () => {
      const batch = sink.splice(0);
      if (!batch.length) return;
      try {
        await opts.raw.appendLog(date, batch);
        saved += batch.length;
      } catch (e) {
        sink.unshift(...batch);
        throw e;
      }
    };
    const p = saving.then(run);
    saving = p.catch(() => {});
    return p;
  };
  const checkpointQuietly = () =>
    void checkpoint().catch((e) => log.warn(`Couldn't save progress (will try again): ${String(e)}`));
  const timer = setInterval(checkpointQuietly, opts.checkpointMs ?? 60_000);
  timer.unref();
  const checkpointEvery = opts.checkpointEvery ?? 1000;
  const onSignal = (signal: NodeJS.Signals) => {
    log.warn(`${signal}: saving progress, then exiting`);
    checkpoint()
      .catch((e) => log.error(`Couldn't save progress: ${String(e)}`))
      .finally(() => process.exit(130));
  };
  if (opts.saveOnSignal) {
    process.once('SIGINT', onSignal);
    process.once('SIGTERM', onSignal);
  }

  const baseFetch = opts.client?.fetch ?? ((url, init) => fetch(url, init));
  const recording = opts.raw.recordingFetch(baseFetch, sink, date);
  const view = index.view(date);
  const stored = replayFetch(opts.raw, view);
  const settled = (url: string, query: string | null): boolean => {
    const entry = view.get(requestKey({ url, query, range: null }));
    if (entry?.status !== 200) return false;
    if (isDocumentUrl(url)) return true;
    const day = /^journals;chamber=[HS];date=(\d{4}-\d{2}-\d{2});fulltext=true$/.exec(query ?? '')?.[1];
    if (!day || refetch === 'always') return false;
    return Date.parse(entry.date) - Date.parse(day) >= JOURNAL_SETTLES_DAYS * 86_400_000;
  };
  let reused = 0;
  const basis = createBasis({
    logger: log,
    ...opts.client,
    fetch: async (url, init) => {
      const query = init.headers['X-Alaska-Legislature-Basis-Query'] ?? null;
      if (reusable(legislatureOfUrl(url)) || settled(url, query)) {
        try {
          const res = await stored(url, init);
          reused++;
          return res;
        } catch (e) {
          if (!(e instanceof NotInStoreError)) throw e;
        }
      }
      const res = await recording(url, init);
      if (sink.length >= checkpointEvery) checkpointQuietly();
      return res;
    },
  });
  const tables = createTables(basis, {
    curated: opts.curated,
    logger: { warn },
    // Only the download matters here; `akleg build` reads the text.
    pdfText: async () => '',
  });
  const haveText = index.textUrls();
  const wantText = ({ legislature, bill, version }: { legislature: number; bill: string; version: string }) =>
    !opts.skipText && !haveText.has(billTextUrl({ session: legislature, bill, version }));

  try {
    for (const leg of legislatures) {
      let bills;
      try {
        bills = await tables.bills({ legislature: leg, sponsorStatements: true });
      } catch (e) {
        if (e instanceof BasisError && e.isDataUnavailable) {
          log.info(`Legislature ${leg}: no data from the API yet`);
          continue;
        }
        throw e;
      }
      log.info(`Legislature ${leg}: ${bills.length} bills`);
      if (leg >= FIRST_VOTE_LEGISLATURE) {
        const { votes } = await tables.votes({ legislature: leg, bills });
        log.info(`Legislature ${leg}: ${votes.length} votes`);
        try {
          const { actions } = await tables.billActions({ legislature: leg, bills: bills.map((b) => b.BillNumber) });
          log.info(`Legislature ${leg}: ${actions.length} bill actions`);
        } catch (e) {
          warn(`Legislature ${leg}: no bill actions: ${String(e)}`);
        }
        try {
          const journals = await tables.journals({ legislature: leg });
          log.info(`Legislature ${leg}: ${journals.length} Journals`);
        } catch (e) {
          warn(`Legislature ${leg}: no Journals: ${String(e)}`);
        }
      }
      if (leg >= FIRST_VERSION_LEGISLATURE) {
        const versions = await tables.billVersions({
          legislature: leg,
          bills: bills.map((b) => b.BillNumber),
          text: wantText,
        });
        log.info(`Legislature ${leg}: ${versions.length} bill versions`);
      }
    }

    if (opts.recheckMissingVersions) {
      // For legislatures not fetched now: ask again about bills whose last answer had no versions.
      const replay = createTables(
        createBasis({ fetch: replayFetch(opts.raw, index.view(date)), maxAttempts: 1, logger: quiet }),
        {
          curated: opts.curated,
          logger: { warn() {} },
        },
      );
      for (const leg of index
        .legislatures()
        .filter((l) => l >= FIRST_VERSION_LEGISLATURE && !legislatures.includes(l))) {
        const bills = await replay.bills({ legislature: leg });
        const withVersions = new Set(
          (await replay.billVersions({ legislature: leg, text: false })).map((v) => v.BillId),
        );
        const missing = bills.filter((b) => !withVersions.has(b.BillId)).map((b) => b.BillNumber);
        log.info(`Legislature ${leg}: re-checking ${missing.length} bills with no versions`);
        await tables.billVersions({ legislature: leg, bills: missing, text: wantText });
      }
    }
  } finally {
    clearInterval(timer);
    process.off('SIGINT', onSignal);
    process.off('SIGTERM', onSignal);
    // Keep what was fetched even if the run fails part way.
    await checkpoint();
  }
  log.info(`Recorded ${saved} responses for ${date}${reused ? `; reused ${reused} already stored` : ''}`);
  return { date, legislatures, requests: saved, warnings };
}

/** The current legislature, the latest one with data, and any never fetched (all of them on the first run). */
export function defaultLegislatures(index: RawIndex, current: number, all: boolean): number[] {
  const have = new Set(index.legislatures());
  const out: number[] = [];
  const latest = have.size ? Math.max(...have) : undefined;
  for (let l = FIRST_BILL_LEGISLATURE; l <= current; l++) {
    if (all || !have.has(l) || l === latest || l === current) out.push(l);
  }
  return out;
}
