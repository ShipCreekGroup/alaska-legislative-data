// A dependency-free client for the Alaska Legislature's BASIS API.
//
// Only the API itself lives here. Files the API links to but doesn't serve
// (bill text, sponsor statements) are in website.ts; rate limiting and retries,
// which both share, are in http.ts.
//
// Works anywhere a `fetch`-like function exists (Node, Deno, Bun, browsers,
// Cloudflare Workers). Elsewhere, pass your own `fetch`.
import { BasisError, consoleLogger, createHttp, parseFaults, retryAfter, type Http, type HttpOptions } from './http.ts';
import { createWebsite, type Website } from './website.ts';
import type { Bill, Chamber, Committee, Fault, Meeting, Member, Session } from './types.gen.ts';

export * from './http.ts';
export * from './website.ts';

export const DEFAULT_BASE_URL = 'https://www.akleg.gov/publicservice/basis';
export const API_VERSION = '1.4';

export interface ClientOptions extends HttpOptions {
  baseUrl?: string;
  /** Where bill version plain text is served. */
  textBaseUrl?: string;
  /**
   * Checks each response against the schema, eg `validate` from
   * 'alaska-legislative-api/zod'. Mismatches are logged with `logger.warn`;
   * the data is returned anyway.
   */
  validate?: Validate;
}

/**
 * Checks a parsed response body (`{ Basis: ... }`) from one endpoint and
 * returns a description of each mismatch, or an empty array.
 */
export type Validate = (endpoint: Endpoint, body: unknown) => string[];

// ---------------------------------------------------------------------------
// queries
// ---------------------------------------------------------------------------

export type ConstraintValue = string | number | boolean;
/** `true` to just include the section, or an object of constraints (values may use `*` as a wildcard). */
export type Include<K extends string> = true | Partial<Record<K, ConstraintValue>>;

type BillFields =
  | 'name'
  | 'chamber'
  | 'bill'
  | 'onfloor'
  | 'shorttitle'
  | 'statustext'
  | 'statuscode'
  | 'committeecode'
  | 'fulltext'
  | 'subject';
type MemberFields =
  | 'building'
  | 'chamber'
  | 'comment'
  | 'district'
  | 'party'
  | 'phone'
  | 'firstname'
  | 'lastname'
  | 'ismajority'
  | 'code';
type CommitteeFields = 'category' | 'chamber' | 'location' | 'name' | 'title' | 'code';
type MeetingFields = 'date' | 'startdate' | 'enddate' | 'details';
type ActionFields = 'code' | 'text' | 'date' | 'startdate' | 'enddate' | 'page' | 'startpage' | 'endpage';
type FiscalNoteFields = 'chamber' | 'date' | 'startdate' | 'enddate' | 'startpage' | 'endpage';
type JournalFields = 'chamber' | 'date' | 'startdate' | 'enddate' | 'page' | 'startpage' | 'endpage' | 'fulltext';

export interface BillsQuery {
  bills?: Include<BillFields>;
  actions?: Include<ActionFields>;
  sponsors?: Include<MemberFields>;
  subjects?: Include<'text'>;
  /** Use `{ fulltext: 'urlonly' }` to get PDF links without inline content. */
  versions?: Include<'fulltext'>;
  fiscalnotes?: Include<FiscalNoteFields>;
  votes?: Include<'vote' | 'title'>;
}
export interface CommitteesQuery {
  committees?: Include<CommitteeFields>;
  members?: Include<MemberFields>;
  meetings?: Include<MeetingFields>;
  bills?: Include<BillFields>;
}
export interface MembersQuery {
  members?: Include<MemberFields>;
  committees?: Include<CommitteeFields>;
  bills?: Include<BillFields>;
  votes?: Include<'vote' | 'title'>;
}
export interface MeetingsQuery {
  meetings?: Include<MeetingFields>;
  media?: true;
  minutes?: Include<'fulltext'>;
}
export interface SessionsQuery {
  journals?: Include<JournalFields>;
  // Accepted by the server but not in the 2014 docs:
  locations?: true;
  subjects?: true;
  requestors?: true;
  stats?: true;
  housestatus?: true;
  senatestatus?: true;
}

/**
 * Which slice of results to return:
 * - `10` or `'10'`: the first 10
 * - `{ start: 10, end: 20 }` or `'10..20'`: results 10 through 20, inclusive
 * - `{ last: 30 }` or `'..30'`: the last 30
 */
export type Range = number | string | { start: number; end: number } | { last: number };

export interface RequestParams<Q> {
  /** Legislature number, eg 34 for 2025-2026. Defaults to the current one. */
  session?: number;
  chamber?: Chamber;
  /** A query object, or the raw header value(s), eg 'bills;bill=HB 16,sponsors'. */
  query?: Q | string | string[];
  /** Not usable from browsers: the server's CORS policy doesn't allow this header. */
  range?: Range;
}

export type Endpoint = 'bills' | 'committees' | 'meetings' | 'members' | 'sessions';

/** Turn a query object into the X-Alaska-Legislature-Basis-Query header value. */
export function buildQuery(query: object | string | string[] | undefined): string | undefined {
  if (query === undefined) return undefined;
  if (typeof query === 'string') return query || undefined;
  if (Array.isArray(query)) return query.length ? query.join(',') : undefined;
  const parts: string[] = [];
  for (const [include, constraints] of Object.entries(query)) {
    if (constraints === undefined || constraints === false) continue;
    let part = include;
    if (constraints !== true) {
      for (const [k, v] of Object.entries(constraints as Record<string, ConstraintValue>)) {
        if (v === undefined) continue;
        part += `;${k}=${String(v)}`;
      }
    }
    parts.push(part);
  }
  return parts.length ? parts.join(',') : undefined;
}

export function buildRange(range: Range | undefined): string | undefined {
  if (range === undefined) return undefined;
  if (typeof range === 'number') return String(range);
  if (typeof range === 'string') return range;
  if ('last' in range) return `..${range.last}`;
  return `${range.start}..${range.end}`;
}

/** Build the URL and headers for a request, without sending it. */
export function buildRequest(
  endpoint: Endpoint,
  params: RequestParams<object> = {},
  baseUrl: string = DEFAULT_BASE_URL,
): { url: string; headers: Record<string, string> } {
  let url = `${baseUrl.replace(/\/$/, '')}/${endpoint}?minifyresult=false&json=true`;
  if (params.session !== undefined) url += `&session=${encodeURIComponent(String(params.session))}`;
  if (params.chamber !== undefined) url += `&chamber=${encodeURIComponent(params.chamber)}`;
  const headers: Record<string, string> = { 'X-Alaska-Legislature-Basis-Version': API_VERSION };
  const query = buildQuery(params.query);
  if (query) headers['X-Alaska-Legislature-Basis-Query'] = query;
  const range = buildRange(params.range);
  if (range) headers['X-Alaska-Query-ResultRange'] = range;
  return { url, headers };
}

// ---------------------------------------------------------------------------
// client
// ---------------------------------------------------------------------------

export interface RawResponse {
  /** The parsed `Basis` object, eg `{ Bills: [...] }`. */
  data: Record<string, unknown>;
  /** The X-Alaska-Query-Count header, if sent. */
  count: number | null;
  url: string;
  headers: Record<string, string>;
}

export interface ListGroup<T, Q extends object> {
  /** The endpoint's results. */
  list(params?: RequestParams<Q>): Promise<T[]>;
  /** Number of results a query would return, without downloading them (a HEAD request). */
  count(params?: RequestParams<Q>): Promise<number>;
}

export interface Basis {
  bills: ListGroup<Bill, BillsQuery>;
  committees: ListGroup<Committee, CommitteesQuery>;
  meetings: ListGroup<Meeting, MeetingsQuery>;
  /** Legislators. Add `query: { votes: true }` to get every roll-call choice they made. */
  members: ListGroup<Member, MembersQuery>;
  /** One legislature's details (the API calls a legislature a session). */
  sessions: { get(params?: RequestParams<SessionsQuery>): Promise<Session> };
  /** Bill text isn't in the API: this is `createWebsite().billText`, here for convenience. */
  billText: Website['billText'];
  /** Send a GET request to any endpoint and return the parsed `Basis` object plus metadata. */
  request(endpoint: Endpoint, params?: RequestParams<object>): Promise<RawResponse>;
  /** Pass to `createWebsite` so both share one rate limit. */
  http: Http;
}

/** Create a client for the BASIS API. */
export function createBasis(options: ClientOptions = {}): Basis {
  const baseUrl = (options.baseUrl ?? DEFAULT_BASE_URL).replace(/\/$/, '');
  const http = createHttp(options);
  const { send, withRetries } = http;
  const logger = options.logger ?? consoleLogger;
  const validate = options.validate;

  const request = async (endpoint: Endpoint, params: RequestParams<object> = {}): Promise<RawResponse> => {
    const { url, headers } = buildRequest(endpoint, params, baseUrl);
    const res = await withRetries(url, async () => {
      const res = await send(url, { method: 'GET', headers: headers });
      const body = await res.text();
      if (res.status >= 400) {
        throw new BasisError(
          `HTTP ${res.status} from ${url}`,
          url,
          res.status,
          parseFaults(body),
          body,
          retryAfter(res),
        );
      }
      let parsed: { Basis?: Record<string, unknown> };
      try {
        parsed = JSON.parse(body);
      } catch {
        // Faults come back as XML, even with json=true.
        const faults = parseFaults(body);
        const msg = faults.length
          ? faults.map((f) => `${f.Code}: ${f.Description}`).join('; ')
          : `Response was not JSON: ${body.slice(0, 200)}`;
        throw new BasisError(msg, url, res.status, faults, body);
      }
      if (!parsed || typeof parsed.Basis !== 'object' || parsed.Basis === null) {
        throw new BasisError('Response had no Basis object', url, res.status, [], body);
      }
      const err = (parsed.Basis as { Error?: Fault | Fault[] }).Error;
      if (err) {
        const faults = Array.isArray(err) ? err : [err];
        throw new BasisError(
          faults.map((f) => `${f.Code}: ${f.Description}`).join('; '),
          url,
          res.status,
          faults,
          body,
        );
      }
      const count = res.headers.get('x-alaska-query-count');
      return { data: parsed.Basis, count: count === null ? null : Number(count), url, headers };
    });
    if (validate) {
      let problems: string[];
      try {
        problems = validate(endpoint, { Basis: res.data });
      } catch (e) {
        problems = [`validator threw: ${String(e)}`];
      }
      if (problems.length) {
        const query = headers['X-Alaska-Legislature-Basis-Query'];
        logger.warn(
          `Response from ${url}${query ? ` (query ${query})` : ''} doesn't match the schema:\n  ${problems.join('\n  ')}`,
        );
      }
    }
    return res;
  };

  const count = async (endpoint: Endpoint, params: RequestParams<object> = {}): Promise<number> => {
    const { url, headers } = buildRequest(endpoint, params, baseUrl);
    return withRetries(url, async () => {
      const res = await send(url, { method: 'HEAD', headers: headers });
      if (res.status >= 400) {
        throw new BasisError(`HTTP ${res.status} from ${url}`, url, res.status, [], '', retryAfter(res));
      }
      const n = res.headers.get('x-alaska-query-count');
      if (n === null || Number.isNaN(Number(n))) {
        throw new BasisError('Response had no X-Alaska-Query-Count header', url, res.status, [], '');
      }
      return Number(n);
    });
  };

  const group = <T, Q extends object>(endpoint: Endpoint, key: string): ListGroup<T, Q> => ({
    list: async (params = {}) => (await request(endpoint, params)).data[key] as T[],
    count: (params = {}) => count(endpoint, params),
  });

  return {
    bills: group('bills', 'Bills'),
    committees: group('committees', 'Committees'),
    meetings: group('meetings', 'Meetings'),
    members: group('members', 'Members'),
    sessions: { get: async (params = {}) => (await request('sessions', params)).data.Session as Session },
    billText: createWebsite({ http, textBaseUrl: options.textBaseUrl }).billText,
    request,
    http,
  };
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

/** 'HB   16' -> 'HB 16' */
export function normalizeBillNumber(bill: string): string {
  return bill.trim().replace(/\s+/g, ' ');
}

/** '/Date(1737450000000)/' -> Date */
export function parseMsDate(s: string): Date {
  const m = /^\/Date\((-?\d+)\)\/$/.exec(s);
  if (!m) throw new Error(`Not a /Date(...)/ value: ${s}`);
  return new Date(Number(m[1]));
}

/** Rough current legislature number: 34 for 2025-2026, 35 for 2027-2028, ... */
export function currentLegislature(date: Date = new Date()): number {
  return Math.floor((date.getFullYear() - 2023) / 2) + 33;
}
