// Calls the deployed MCP server with a known query and expects rows back.
// Retries for a minute, since a fresh deploy can take a moment to reach every location.
// Usage: node scripts/mcp-live-check.ts https://alaska-legislature-mcp.nickcrews.workers.dev/mcp
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';

const url = process.argv[2];
if (!url) {
  console.error('Usage: node scripts/mcp-live-check.ts URL');
  process.exit(1);
}

async function check(): Promise<string> {
  const client = new Client({ name: 'live-check', version: '1.0.0' });
  await client.connect(new StreamableHTTPClientTransport(new URL(url!)));
  try {
    const result = (await client.callTool({
      name: 'run_sql',
      arguments: { sql: 'SELECT count(*) AS n FROM bills WHERE LegislatureNumber = 34' },
    })) as { content: Array<{ text: string }>; isError?: boolean };
    const text = result.content[0]?.text ?? '';
    if (result.isError) throw new Error(text);
    const n = JSON.parse(text).rows[0][0] as number;
    if (!(n > 0)) throw new Error(`expected bills in the 34th legislature, got ${n}`);
    return `${n} bills in the 34th legislature`;
  } finally {
    await client.close();
  }
}

for (let attempt = 1; ; attempt++) {
  try {
    console.log(`MCP server OK: ${await check()}`);
    break;
  } catch (e) {
    if (attempt >= 6) {
      console.error(`MCP server check failed: ${e instanceof Error ? e.message : e}`);
      process.exit(1);
    }
    await new Promise((r) => setTimeout(r, 10_000));
  }
}
