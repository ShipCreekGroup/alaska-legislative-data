// What every request to akleg.gov shares, whether to the BASIS API or to the
// website: a limit on requests in flight, retries, and pauses when the server
// says to slow down.
import type { Fault } from './types.gen.ts';

// ---------------------------------------------------------------------------
// fetch abstraction
// ---------------------------------------------------------------------------

export interface FetchInit {
  method: 'GET' | 'HEAD';
  headers: Record<string, string>;
}

/** The subset of the web `Response` that this client uses. */
export interface FetchResponse {
  status: number;
  headers: { get(name: string): string | null };
  text(): Promise<string>;
  /** Only needed to download files that aren't text, eg PDFs. */
  arrayBuffer?(): Promise<ArrayBuffer>;
}

/** Any function shaped like the web standard `fetch`. */
export type FetchFn = (url: string, init: FetchInit) => Promise<FetchResponse>;

export interface Logger {
  debug(...args: unknown[]): void;
  info(...args: unknown[]): void;
  warn(...args: unknown[]): void;
  error(...args: unknown[]): void;
}

export interface HttpOptions {
  /** Defaults to the global `fetch`. */
  fetch?: FetchFn;
  /** Maximum requests in flight at once. The Legislature asks that clients be gentle. Default 5. */
  maxConcurrency?: number;
  /** Attempts per request for network errors, 5xx responses and server faults. Default 4. */
  maxAttempts?: number;
  /**
   * Attempts per request when the server says "too many requests" (HTTP 429). Default 8.
   * Each 429 pauses every request, not just the one that got it, for the
   * server's Retry-After time or 15s, 30s, 60s, ... up to 5 minutes.
   */
  maxRateLimitAttempts?: number;
  /**
   * Attempts per request when a bot check blocks it (see `BasisError.isBlocked`). Default 4.
   * Like a 429, each block pauses every request: 1 minute, then 2, 4, ...
   * up to 5 minutes. These blocks have so far cleared up on their own.
   */
  maxBlockedAttempts?: number;
  /** Used between retries. Defaults to setTimeout, or no wait where that doesn't exist. */
  sleep?: (ms: number) => Promise<void>;
  /** Defaults to warnings and errors on `console`. */
  logger?: Logger;
  /** Extra headers sent with every request. */
  headers?: Record<string, string>;
}

// ---------------------------------------------------------------------------
// errors
// ---------------------------------------------------------------------------

/** The server answered with an error, either an HTTP error status or a BASIS <Error> fault. */
export class BasisError extends Error {
  url: string;
  status: number;
  faults: Fault[];
  body: string;
  /** From the Retry-After header of a 429 or 503, if the server sent one. */
  retryAfterMs?: number;
  constructor(message: string, url: string, status: number, faults: Fault[], body: string, retryAfterMs?: number) {
    super(message);
    this.name = 'BasisError';
    this.url = url;
    this.status = status;
    this.faults = faults;
    this.body = body;
    if (retryAfterMs !== undefined) this.retryAfterMs = retryAfterMs;
  }
  /**
   * True when a bot check (Cloudflare's "Just a moment..." page, HTTP 403)
   * answered instead of the API. Such a response says nothing about the data.
   */
  get isBlocked(): boolean {
    return isBlockedResponse(this.status, this.body);
  }
  /** True when the server says the requested legislature has no data, eg legislatures before the 10th. */
  get isDataUnavailable(): boolean {
    return this.faults.some((f) => /Invalid Session Number/i.test(f.Description));
  }
}

/**
 * Pull Error (or Warning) faults out of a BASIS error body. These come back
 * either as XML (`<Error><Code>..</Code><Description>..</Description></Error>`)
 * or as malformed JSON (`{"Basis":{"Error":{"Code":"..","Description":".."},}}`).
 */
export function parseFaults(body: string, kind: 'Error' | 'Warning' = 'Error'): Fault[] {
  const out: Fault[] = [];
  const xml = new RegExp(`<${kind}\\b[^>]*>([\\s\\S]*?)</${kind}>`, 'g');
  let m: RegExpExecArray | null;
  while ((m = xml.exec(body))) {
    const inner = m[1]!;
    const code = /<Code>([\s\S]*?)<\/Code>/.exec(inner)?.[1] ?? '';
    const description = /<Description>([\s\S]*?)<\/Description>/.exec(inner)?.[1] ?? '';
    out.push({ Code: decodeXml(code.trim()), Description: decodeXml(description.trim()) });
  }
  const json = new RegExp(
    `"${kind}"\\s*:\\s*\\{\\s*"Code"\\s*:\\s*("(?:[^"\\\\]|\\\\.)*")\\s*,\\s*"Description"\\s*:\\s*("(?:[^"\\\\]|\\\\.)*")`,
    'g',
  );
  while ((m = json.exec(body))) {
    out.push({ Code: JSON.parse(m[1]!), Description: JSON.parse(m[2]!) });
  }
  return out;
}

function decodeXml(s: string): string {
  return s
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&amp;/g, '&');
}

// ---------------------------------------------------------------------------
// requests
// ---------------------------------------------------------------------------

export const consoleLogger: Logger = {
  debug() {},
  info() {},
  warn: (...a) => (typeof console !== 'undefined' ? console.warn(...a) : undefined),
  error: (...a) => (typeof console !== 'undefined' ? console.error(...a) : undefined),
};

function defaultSleep(ms: number): Promise<void> {
  const st = (globalThis as { setTimeout?: (f: () => void, ms: number) => unknown }).setTimeout;
  return new Promise((resolve) => (st ? st(resolve, ms) : resolve()));
}

function defaultFetch(): FetchFn {
  const f = (globalThis as { fetch?: unknown }).fetch;
  if (typeof f !== 'function') {
    return () => Promise.reject(new Error('No global fetch found. Pass `fetch` in the client options.'));
  }
  return (url, init) => (f as FetchFn)(url, init);
}

export interface Http {
  /** One attempt, once a slot is free and any pause is over. */
  send(url: string, init: FetchInit): Promise<FetchResponse>;
  /** Runs `attempt` again after failures worth retrying. */
  withRetries<T>(url: string, attempt: () => Promise<T>): Promise<T>;
}

export function createHttp(options: HttpOptions = {}): Http {
  const fetchFn = options.fetch ?? defaultFetch();
  const maxConcurrency = options.maxConcurrency ?? 5;
  const maxAttempts = options.maxAttempts ?? 4;
  const maxRateLimitAttempts = options.maxRateLimitAttempts ?? 8;
  const maxBlockedAttempts = options.maxBlockedAttempts ?? 4;
  const sleep = options.sleep ?? defaultSleep;
  const logger = options.logger ?? consoleLogger;
  const extraHeaders = options.headers ?? {};

  // A simple semaphore: at most maxConcurrency requests in flight.
  let active = 0;
  const waiting: Array<() => void> = [];
  const acquire = (): Promise<void> => {
    if (active < maxConcurrency) {
      active++;
      return Promise.resolve();
    }
    return new Promise((resolve) => waiting.push(resolve));
  };
  const release = (): void => {
    const next = waiting.shift();
    if (next) next();
    else active--;
  };

  // After a 429, no request is sent until this time (ms since epoch).
  let pausedUntil = 0;
  const waitForPause = async (): Promise<void> => {
    const ms = pausedUntil - Date.now();
    if (ms > 0) await sleep(ms);
  };

  const send = async (url: string, init: FetchInit): Promise<FetchResponse> => {
    await acquire();
    try {
      await waitForPause();
      logger.debug(init.method, url, init.headers);
      return await fetchFn(url, { ...init, headers: { ...extraHeaders, ...init.headers } });
    } finally {
      release();
    }
  };

  const withRetries = async <T>(url: string, attempt: () => Promise<T>): Promise<T> => {
    let failures = 0;
    let rateLimited = 0;
    let blocked = 0;
    for (;;) {
      try {
        return await attempt();
      } catch (e) {
        if (!isRetryable(e)) throw e;
        if (e instanceof BasisError && e.status === 429) {
          rateLimited++;
          if (rateLimited >= maxRateLimitAttempts) throw e;
          const wait = Math.min(Math.max(e.retryAfterMs ?? 0, 15_000 * 2 ** (rateLimited - 1)), 300_000);
          // Pause everything, so the other requests in flight don't keep tripping the limit.
          const until = Date.now() + wait;
          if (until > pausedUntil) {
            pausedUntil = until;
            logger.warn(`Rate limited (HTTP 429); pausing all requests for ${Math.round(wait / 1000)}s`);
          }
          continue; // send() waits out the pause
        }
        if (e instanceof BasisError && e.isBlocked) {
          blocked++;
          if (blocked >= maxBlockedAttempts) {
            e.message = `${e.message}: blocked by akleg.gov's bot check (Cloudflare) ${blocked} times in a row`;
            throw e;
          }
          const wait = Math.min(60_000 * 2 ** (blocked - 1), 300_000);
          const until = Date.now() + wait;
          if (until > pausedUntil) {
            pausedUntil = until;
            logger.warn(
              `Blocked by akleg.gov's bot check (HTTP 403); pausing all requests for ${Math.round(wait / 1000)}s`,
            );
          }
          continue;
        }
        failures++;
        if (failures >= maxAttempts) throw e;
        const wait = 500 * 2 ** (failures - 1);
        logger.warn(`Retrying ${url} in ${wait}ms (attempt ${failures + 1}/${maxAttempts}): ${String(e)}`);
        await sleep(wait);
      }
    }
  };

  return { send, withRetries };
}

function isRetryable(e: unknown): boolean {
  if (e instanceof BasisError) {
    if (e.isDataUnavailable) return false;
    if (e.status >= 500 || e.status === 429 || e.isBlocked) return true;
    // Under load the server sometimes answers a valid query with one of these; a retry usually works.
    return e.faults.some((f) => f.Code === 'FaultException' || f.Code === 'XmlSchemaValidationException');
  }
  return true; // network errors
}

/**
 * A bot check's answer rather than the API's: the API itself never answers 403,
 * so any 403 counts, as does a Cloudflare challenge page with another status.
 */
export function isBlockedResponse(status: number, body: string): boolean {
  return status === 403 || (status >= 400 && /_cf_chl_opt|challenges\.cloudflare\.com/.test(body));
}

/** The Retry-After header in ms: either a number of seconds or an HTTP date. */
export function retryAfter(res: FetchResponse): number | undefined {
  const h = res.headers.get('retry-after');
  if (!h) return undefined;
  const secs = Number(h);
  if (Number.isFinite(secs)) return Math.max(0, secs * 1000);
  const at = Date.parse(h);
  return Number.isNaN(at) ? undefined : Math.max(0, at - Date.now());
}
