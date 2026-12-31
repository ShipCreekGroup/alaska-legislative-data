// Text of PDFs, eg sponsor statements. Needs the optional dependency `unpdf`.
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { sha256Hex } from '../store/blob.ts';

/** Part of the cache's file names: raise it when extraction changes, so old results aren't reused. */
const VERSION = 1;

/** The text of a PDF, paragraphs separated by blank lines; '' for a scan with no text in it. */
export async function pdfText(pdf: Uint8Array): Promise<string> {
  const { extractText, getDocumentProxy } = await import('unpdf');
  // The reader takes over the buffer it's given, so hand it a copy.
  const doc = await getDocumentProxy(new Uint8Array(pdf), { verbosity: 0 });
  const { text } = await extractText(doc, { mergePages: false });
  return text
    .map((page) => page.trim())
    .filter(Boolean)
    .join('\n\n');
}

/** `pdfText`, remembering results on disk: a build reads the same few thousand PDFs every night. */
export function cachedPdfText(dir: string, extract = pdfText): (pdf: Uint8Array) => Promise<string> {
  return async (pdf) => {
    const path = join(dir, `pdf-v${VERSION}-${sha256Hex(pdf)}.txt`);
    try {
      return await readFile(path, 'utf8');
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e;
    }
    const text = await extract(pdf);
    await mkdir(dir, { recursive: true });
    await writeFile(path, text);
    return text;
  };
}
