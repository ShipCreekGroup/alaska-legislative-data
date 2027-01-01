// Files on akleg.gov that the BASIS API links to, or doesn't mention, but
// doesn't serve: bill text, and the documents legislators attach to bills, such
// as sponsor statements. These are ordinary web pages and downloads, so they can
// change without notice; anything the API does serve belongs in client.ts.
import { BasisError, createHttp, parseFaults, retryAfter, type Http, type HttpOptions } from './http.ts';

export const DEFAULT_TEXT_BASE_URL = 'https://www.akleg.gov/basis/Bill/Plaintext';
export const DEFAULT_BILL_PAGE_BASE_URL = 'https://www.akleg.gov/basis/Bill/Detail';

export interface BillTextParams {
  /** Legislature number, eg 34. */
  session: number;
  /** eg 'HB 16' (any spacing) */
  bill: string;
  /** eg 'A' */
  version: string;
}

export interface BillDocument {
  /** The file name, eg 'HB 16 Version N Sponsor Statement.pdf'. */
  name: string;
  url: string;
}

export interface WebsiteOptions extends HttpOptions {
  /** Share a client's rate limit: `createWebsite({ http: basis.http })`. The other HTTP options are then ignored. */
  http?: Http;
  /** Where bill version plain text is served. */
  textBaseUrl?: string;
}

export interface Website {
  billText: {
    /**
     * The plain text of one bill version, with line numbers removed. Control
     * characters marking added (\x16\x10 ... \x11\x17) and other sections are kept.
     */
    get(params: BillTextParams): Promise<string>;
    /** The plain text of one bill version exactly as served. */
    getRaw(params: BillTextParams): Promise<string>;
  };
  /** The documents listed on a bill's page, newest first. */
  billDocuments(params: { session: number; bill: string }): Promise<BillDocument[]>;
  /** Download a file, eg a document's PDF. */
  file(url: string): Promise<Uint8Array>;
}

/** Where one bill version's plain text is served. */
export function billTextUrl(
  { session, bill, version }: BillTextParams,
  textBaseUrl: string = DEFAULT_TEXT_BASE_URL,
): string {
  return `${textBaseUrl.replace(/\/$/, '')}/${session}?Hsid=${textBillCode(bill)}${version}`;
}

export function billPageUrl({ session, bill }: { session: number; bill: string }): string {
  return `${DEFAULT_BILL_PAGE_BASE_URL}/${session}?Root=${textBillCode(bill)}`;
}

export function createWebsite(options: WebsiteOptions = {}): Website {
  const http = options.http ?? createHttp(options);
  const textBaseUrl = options.textBaseUrl ?? DEFAULT_TEXT_BASE_URL;

  const get = <T>(url: string, read: (res: Awaited<ReturnType<Http['send']>>) => Promise<T>): Promise<T> =>
    http.withRetries(url, async () => {
      const res = await http.send(url, { method: 'GET', headers: {} });
      if (res.status >= 400) {
        const body = await res.text();
        throw new BasisError(
          `HTTP ${res.status} from ${url}`,
          url,
          res.status,
          parseFaults(body),
          body,
          retryAfter(res),
        );
      }
      return read(res);
    });

  const getRaw = (params: BillTextParams) => get(billTextUrl(params, textBaseUrl), (res) => res.text());
  return {
    billText: { get: async (p) => cleanBillText(await getRaw(p)), getRaw },
    billDocuments: async (params) => parseBillDocuments(await get(billPageUrl(params), (res) => res.text())),
    file: (url) =>
      get(url, async (res) => {
        if (!res.arrayBuffer) throw new Error('The fetch function gives no arrayBuffer(), which file downloads need');
        return new Uint8Array(await res.arrayBuffer());
      }),
  };
}

/** The Documents tab of a bill's page. */
export function parseBillDocuments(html: string): BillDocument[] {
  const out: BillDocument[] = [];
  for (const m of html.matchAll(/href="([^"]*\/get_documents\.asp\?[^"]*)"[^>]*>([^<]+)<\/a>/gi)) {
    out.push({ url: secureUrl(decodeHtml(m[1]!)), name: decodeHtml(m[2]!).trim() });
  }
  return out;
}

/** The API gives document links as http, which only redirects. */
export function secureUrl(url: string): string {
  return url.trim().replace(/^http:/i, 'https:');
}

function decodeHtml(s: string): string {
  return s
    .replace(/&#(\d+);/g, (_, n) => String.fromCodePoint(Number(n)))
    .replace(/&#x([0-9a-f]+);/gi, (_, n) => String.fromCodePoint(parseInt(n, 16)))
    .replace(/&quot;/g, '"')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&amp;/g, '&');
}

/** 'HB 16' -> 'HB0016', the form used in bill text and PDF URLs. */
export function textBillCode(bill: string): string {
  const m = /([A-Z]{2,4})\s*0*(\d+)/.exec(bill.trim().toUpperCase());
  if (!m) throw new Error(`Can't parse bill number: ${bill}`);
  return `${m[1]}${m[2]!.padStart(4, '0')}`;
}

/** Remove the 3-character line-number prefix and blank lines from bill plain text. */
export function cleanBillText(raw: string): string {
  return printedLines(raw)
    .map((line) => line.slice(3))
    .join('\n');
}

/**
 * The line number printed beside each line of `cleanBillText(raw)`. Numbers start again on each
 * page; 0 is a heading without one. Amendments say where they go by page and line.
 */
export function billLineNumbers(raw: string): number[] {
  return printedLines(raw).map((line) => Number(/^\d\d/.exec(line)?.[0] ?? 0));
}

function printedLines(raw: string): string[] {
  // Same line breaks as Python's str.splitlines(), which the original scraper used.
  return (
    raw
      // oxlint-disable-next-line no-control-regex -- matches the separators of str.splitlines()
      .split(/\r\n|[\n\r\v\f\x1c\x1d\x1e\x85\u2028\u2029]/)
      .filter((line) => line !== '')
  );
}
