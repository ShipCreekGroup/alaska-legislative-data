import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';
import { cachedPdfText, pdfText } from '../src/build/pdf.ts';
import { createBasis, createWebsite, parseBillDocuments } from '../src/client.ts';
import { FileStore } from '../src/store/blob.ts';
import { RawIndex, RawStore, replayFetch, type LogEntry } from '../src/store/raw.ts';
import { isSponsorStatement } from '../src/tables/index.ts';
import { fakeFetch, noSleep, response, silent } from './helpers.ts';

const URL_1 = 'https://www.akleg.gov/basis/get_documents.asp?session=33&docid=1';
// Not valid UTF-8, so it would be damaged by a round trip through a string.
const BYTES = new Uint8Array([0x25, 0x50, 0x44, 0x46, 0x2d, 0xff, 0xfe, 0x00, 0x80]);
const fileResponse = (bytes: Uint8Array) => ({
  ...response(''),
  arrayBuffer: async () => new Uint8Array(bytes).buffer as ArrayBuffer,
});

function onePagePdf(text: string): Uint8Array {
  const stream = `BT /F1 12 Tf 72 720 Td (${text}) Tj ET`;
  const objects = [
    '<< /Type /Catalog /Pages 2 0 R >>',
    '<< /Type /Pages /Kids [3 0 R] /Count 1 >>',
    '<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>',
    `<< /Length ${stream.length} >>\nstream\n${stream}\nendstream`,
    '<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>',
  ];
  let pdf = '%PDF-1.4\n';
  const offsets = objects.map((o, i) => {
    const at = pdf.length;
    pdf += `${i + 1} 0 obj\n${o}\nendobj\n`;
    return at;
  });
  const xref = pdf.length;
  pdf += `xref\n0 6\n0000000000 65535 f \n${offsets.map((o) => `${String(o).padStart(10, '0')} 00000 n \n`).join('')}`;
  pdf += `trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n${xref}\n%%EOF`;
  return new TextEncoder().encode(pdf);
}

describe('website', () => {
  it("lists a bill page's documents", () => {
    const html = `<td><a onclick="return confirm('x');"  href="http://www.akleg.gov/basis/get_documents.asp?session=33&amp;docid=1" onclick="y">HB 50 Sponsor Statement &#39;23.pdf</a></td>
      <a href="https://www.akleg.gov/PDF/33/Bills/HB0050A.PDF">pdf</a>`;
    assert.deepEqual(parseBillDocuments(html), [{ url: URL_1, name: "HB 50 Sponsor Statement '23.pdf" }]);
  });

  it('recognizes sponsor statements by name', () => {
    for (const n of ['HB 10 Sponsor Statement.doc', 'SB5 Statement of Sponsor.pdf', 'HB1 Sponsor Stmt.pdf'])
      assert.ok(isSponsorStatement(n), n);
    for (const n of ['HB 16 Version N Sectional Analysis.pdf', 'SB119 Please SUPPORT Juneau Access Road.msg'])
      assert.ok(!isSponsorStatement(n), n);
  });

  it("shares a client's retries and limits", async () => {
    let n = 0;
    const fetch = fakeFetch(() => (++n === 1 ? response('busy', 503) : fileResponse(BYTES)));
    const basis = createBasis({ fetch, sleep: noSleep, logger: silent });
    assert.deepEqual(await createWebsite({ http: basis.http }).file(URL_1), BYTES);
    assert.equal(fetch.calls.length, 2);
  });

  it('keeps binary files intact through the raw store', async () => {
    const raw = new RawStore(new FileStore(mkdtempSync(join(tmpdir(), 'akleg-doc-'))));
    const sink: LogEntry[] = [];
    const recording = raw.recordingFetch(
      fakeFetch(() => fileResponse(BYTES)),
      sink,
      '2026-04-01',
    );
    assert.deepEqual(await createWebsite({ fetch: recording }).file(URL_1), BYTES);
    assert.equal(sink[0]!.legislature, 33);
    const replay = replayFetch(raw, new RawIndex(sink).view('2026-04-01'));
    assert.deepEqual(await createWebsite({ fetch: replay }).file(URL_1), BYTES);
  });
});

describe('pdfText', () => {
  it('reads a PDF, leaving the bytes it was given usable', async () => {
    const pdf = onePagePdf('Why this bill matters');
    assert.equal(await pdfText(pdf), 'Why this bill matters');
    assert.ok(pdf.length > 0);
  });

  it('reads each PDF once', async () => {
    let calls = 0;
    const dir = mkdtempSync(join(tmpdir(), 'akleg-pdf-'));
    const extract = async () => `text ${++calls}`;
    assert.equal(await cachedPdfText(dir, extract)(BYTES), 'text 1');
    assert.equal(await cachedPdfText(dir, extract)(BYTES), 'text 1');
  });
});
