// Connects to MotherDuck through its Postgres endpoint, one connection per
// request. See https://motherduck.com/docs/key-tasks/authenticating-and-connecting-to-motherduck/postgres-endpoint/
import pg from 'pg';
import type { Param, SqlClient } from './query.ts';

export interface MotherDuckEnv {
  /** A Read Scaling token, so the server can't write. Set with `wrangler secret put MOTHERDUCK_TOKEN`. */
  MOTHERDUCK_TOKEN: string;
  /** eg pg.us-east-1-aws.motherduck.com */
  MOTHERDUCK_HOST: string;
  /** eg alaska_legislature */
  MOTHERDUCK_DB: string;
}

// Keep values JSON-friendly: whole numbers as numbers when they fit, dates and
// times as the text the server sent (pg would turn them into local-time Dates).
const OIDS = { int8: 20, numeric: 1700, date: 1082, timestamp: 1114, timestamptz: 1184, time: 1083 };
const asNumber = (v: string) => {
  const n = Number(v);
  return Number.isSafeInteger(n) || (!Number.isInteger(n) && Number.isFinite(n)) ? n : v;
};
const typeParsers = {
  getTypeParser(oid: number, format?: 'text' | 'binary') {
    if (oid === OIDS.int8 || oid === OIDS.numeric) return asNumber;
    if (oid === OIDS.date || oid === OIDS.timestamp || oid === OIDS.timestamptz || oid === OIDS.time) {
      return (v: string) => v;
    }
    return pg.types.getTypeParser(oid, format);
  },
};

export function motherDuckClient(env: MotherDuckEnv): SqlClient {
  return {
    async query(sql: string, params: Param[]) {
      const client = new pg.Client({
        connectionString:
          `postgresql://postgres:${encodeURIComponent(env.MOTHERDUCK_TOKEN)}@${env.MOTHERDUCK_HOST}:5432/` +
          `${encodeURIComponent(env.MOTHERDUCK_DB)}?sslmode=require&options=--attach_mode%3Dsingle`,
        connectionTimeoutMillis: 5_000,
        query_timeout: 30_000,
        types: typeParsers,
      });
      await client.connect();
      try {
        const result = await client.query({ text: sql, values: params.length ? params : undefined, rowMode: 'array' });
        return { columns: result.fields.map((f) => f.name), rows: result.rows as unknown[][] };
      } finally {
        await client.end().catch(() => {});
      }
    },
  };
}
