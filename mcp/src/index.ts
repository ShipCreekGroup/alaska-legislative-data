// The Alaska Legislature MCP server: one read-only SQL tool, answered by
// MotherDuck. A Worker's entry module may export only handlers, so the rest
// lives in server.ts.
import { motherDuckClient, type MotherDuckEnv } from './motherduck.ts';
import { handle, type RateLimiter } from './server.ts';

interface Env extends MotherDuckEnv {
  RATE_LIMITER: RateLimiter;
}

export default {
  fetch(request: Request, env: Env): Promise<Response> {
    return handle(request, motherDuckClient(env), env.RATE_LIMITER);
  },
};
