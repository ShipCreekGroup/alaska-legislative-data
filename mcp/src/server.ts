// The MCP server and its one tool, run_sql, plus the rate-limit check.
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { z } from 'zod';
import { TOOL_DESCRIPTION } from './description.ts';
import { runQuery, type D1Like } from './query.ts';

export interface Env {
  DB: D1Like;
  RATE_LIMITER: { limit(options: { key: string }): Promise<{ success: boolean }> };
}

export const RELEASES = 'https://github.com/ShipCreekGroup/alaska-legislative-data/releases';
export const REPO = 'https://github.com/ShipCreekGroup/alaska-legislative-data';
export const RATE_LIMIT_MESSAGE = `Rate limit reached: 60 queries per minute per IP address. Wait a minute and try again. For bulk analysis, download the full database (DuckDB, Parquet and CSV) from ${RELEASES}.`;

export function createServer(env: Env): McpServer {
  const server = new McpServer(
    { name: 'alaska-legislature', version: '1.0.0' },
    {
      instructions: `Data on the Alaska State Legislature (bills, bill text, roll-call votes, legislators), queried with SQL through the run_sql tool. Read run_sql's description before the first query: it has the schema, ID formats and the mistakes to avoid. Source and docs: ${REPO}`,
    },
  );
  server.registerTool(
    'run_sql',
    {
      title: 'Query the Alaska Legislature database',
      description: TOOL_DESCRIPTION,
      inputSchema: {
        sql: z.string().describe('One SQLite SELECT (or WITH ... SELECT) statement.'),
        params: z
          .array(z.union([z.string(), z.number(), z.boolean(), z.null()]))
          .max(100)
          .optional()
          .describe('Values for ? placeholders, in order.'),
      },
      annotations: { readOnlyHint: true, openWorldHint: false, idempotentHint: true },
    },
    async ({ sql, params }) => {
      const out = await runQuery(env.DB, sql, params ?? []);
      if (!out.ok) return { content: [{ type: 'text', text: `Error: ${out.error}` }], isError: true };
      return { content: [{ type: 'text', text: JSON.stringify(out.result) }] };
    },
  );
  return server;
}

/** A tool-call error answer, when the caller is over the rate limit. */
export async function rateLimited(request: Request, env: Env): Promise<Response | null> {
  let message: unknown;
  try {
    message = await request.clone().json();
  } catch {
    return null; // Let the transport report the bad body.
  }
  const call = message as { method?: unknown; id?: unknown };
  if (Array.isArray(message) || call?.method !== 'tools/call') return null;
  const key = request.headers.get('cf-connecting-ip') ?? 'unknown';
  if ((await env.RATE_LIMITER.limit({ key })).success) return null;
  return Response.json({
    jsonrpc: '2.0',
    id: call.id ?? null,
    result: { content: [{ type: 'text', text: RATE_LIMIT_MESSAGE }], isError: true },
  });
}
