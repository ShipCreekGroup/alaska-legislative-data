// The MCP server and its one tool, run_sql, plus the request handler and rate
// limit. The database connection is passed in, so tests can use a local DuckDB.
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { WebStandardStreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/webStandardStreamableHttp.js';
import { z } from 'zod';
import { TOOL_DESCRIPTION } from './description.ts';
import { runQuery, type SqlClient } from './query.ts';

export interface RateLimiter {
  limit(options: { key: string }): Promise<{ success: boolean }>;
}

export const RELEASES = 'https://github.com/ShipCreekGroup/alaska-legislative-data/releases';
export const REPO = 'https://github.com/ShipCreekGroup/alaska-legislative-data';
export const RATE_LIMIT_MESSAGE = `Rate limit reached: 60 queries per minute per IP address. Wait a minute and try again. For bulk analysis, download the full database (DuckDB, Parquet and CSV) from ${RELEASES}.`;

export function createServer(db: SqlClient): McpServer {
  const server = new McpServer(
    { name: 'alaska-legislature', version: '1.0.0' },
    {
      instructions: `Data on the Alaska State Legislature (bills, bill text, roll-call votes, legislators), queried with DuckDB SQL through the run_sql tool. Read run_sql's description before the first query: it has the schema, ID formats and the mistakes to avoid. Source and docs: ${REPO}`,
    },
  );
  server.registerTool(
    'run_sql',
    {
      title: 'Query the Alaska Legislature database',
      description: TOOL_DESCRIPTION,
      inputSchema: {
        sql: z.string().describe('One read-only DuckDB query, eg SELECT ... or WITH ... SELECT ...'),
        params: z
          .array(z.union([z.string(), z.number(), z.boolean(), z.null()]))
          .max(100)
          .optional()
          .describe('Values for $1, $2, ... placeholders, in order.'),
      },
      annotations: { readOnlyHint: true, openWorldHint: false, idempotentHint: true },
    },
    async ({ sql, params }) => {
      const out = await runQuery(db, sql, params ?? []);
      if (!out.ok) return { content: [{ type: 'text', text: `Error: ${out.error}` }], isError: true };
      return { content: [{ type: 'text', text: JSON.stringify(out.result) }] };
    },
  );
  return server;
}

/** A tool-call error answer, when the caller is over the rate limit. */
async function rateLimited(request: Request, limiter: RateLimiter): Promise<Response | null> {
  let message: unknown;
  try {
    message = await request.clone().json();
  } catch {
    return null; // Let the transport report the bad body.
  }
  const call = message as { method?: unknown; id?: unknown };
  if (Array.isArray(message) || call?.method !== 'tools/call') return null;
  const key = request.headers.get('cf-connecting-ip') ?? 'unknown';
  if ((await limiter.limit({ key })).success) return null;
  return Response.json({
    jsonrpc: '2.0',
    id: call.id ?? null,
    result: { content: [{ type: 'text', text: RATE_LIMIT_MESSAGE }], isError: true },
  });
}

/** Handles one HTTP request: MCP at /mcp (stateless: a new server per request), a short page at /. */
export async function handle(request: Request, db: SqlClient, limiter: RateLimiter): Promise<Response> {
  const url = new URL(request.url);
  if (url.pathname === '/mcp') {
    if (request.method === 'POST') {
      const limited = await rateLimited(request, limiter);
      if (limited) return limited;
    }
    const server = createServer(db);
    const transport = new WebStandardStreamableHTTPServerTransport({
      sessionIdGenerator: undefined,
      enableJsonResponse: true,
    });
    await server.connect(transport);
    return transport.handleRequest(request);
  }
  if (url.pathname === '/') {
    return new Response(
      `Alaska Legislature MCP server.\n\nConnect your MCP client to ${url.origin}/mcp (Streamable HTTP, no login).\nIt has one tool, run_sql, for read-only DuckDB SQL over bills, votes, legislators and bill text.\n\nDocs: ${REPO}\nBulk data: ${RELEASES}\n`,
      { headers: { 'content-type': 'text/plain; charset=utf-8' } },
    );
  }
  return new Response('Not found', { status: 404 });
}
