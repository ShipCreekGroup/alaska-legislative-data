// The Alaska Legislature MCP server: a read-only SQL tool over D1 and a guide to it, served
// statelessly at /mcp (a new server and transport per request). A Worker's
// entry module may export only handlers, so the rest lives in server.ts.
import { WebStandardStreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/webStandardStreamableHttp.js';
import { createServer, rateLimited, RELEASES, REPO, type Env } from './server.ts';

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === '/mcp') {
      if (request.method === 'POST') {
        const limited = await rateLimited(request, env);
        if (limited) return limited;
      }
      const server = createServer(env);
      const transport = new WebStandardStreamableHTTPServerTransport({
        sessionIdGenerator: undefined,
        enableJsonResponse: true,
      });
      await server.connect(transport);
      return transport.handleRequest(request);
    }
    if (url.pathname === '/') {
      return new Response(
        `Alaska Legislature MCP server.\n\nConnect your MCP client to ${url.origin}/mcp (Streamable HTTP, no login).\nIt has two tools: describe_database (a guide to the data) and run_sql (read-only SQL over bills, votes, legislators and bill text).\n\nDocs: ${REPO}\nBulk data: ${RELEASES}\n`,
        { headers: { 'content-type': 'text/plain; charset=utf-8' } },
      );
    }
    return new Response('Not found', { status: 404 });
  },
};
