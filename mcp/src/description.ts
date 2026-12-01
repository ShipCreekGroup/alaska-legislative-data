// What the AI client reads. Clients load every tool description into context
// in every conversation, so run_sql's is short, and the full guide (schema, IDs,
// gotchas, examples) comes from the describe_database tool, read once before
// the first query. Adapted from SKILL.md, for SQLite instead of DuckDB.
// test/mcp-worker.test.ts runs every example and checks every column is listed.
import { D1_TABLES, FTS_TABLE, SUBJECTS_TABLE, viewName, type D1Type } from '../../src/build/d1-schema.ts';
import { MAX_ROWS } from './query.ts';

export interface Example {
  title: string;
  sql: string;
}

export const EXAMPLES: Example[] = [
  {
    title: 'Bills on a subject (subjects are uppercase tags)',
    sql: `SELECT b.BillId, b.BillNumber, b.BillShortTitle, b.BillStatusDate
FROM bills b JOIN ${SUBJECTS_TABLE} s ON s.BillId = b.BillId
WHERE b.LegislatureNumber = 34 AND s.Subject = 'EDUCATION'
ORDER BY b.BillStatusDate DESC`,
  },
  {
    title: 'Find a person, then use their PersonId',
    sql: `SELECT PersonId, PersonFullName FROM people WHERE PersonLastName LIKE 'foster'`,
  },
  {
    title: 'Vote tally by party for one roll call',
    sql: `SELECT c.Choice, m.MemberParty, count(*) AS n
FROM choices c JOIN members m ON m.MemberId = c.MemberId
WHERE c.VoteId = 'vot_34th_H0411'
GROUP BY 1, 2 ORDER BY 1, 2`,
  },
  {
    title: "A legislator's final-passage votes across their career",
    sql: `SELECT v.VoteDate, b.BillNumber, b.BillShortTitle, c.Choice
FROM members m
JOIN choices c ON c.MemberId = m.MemberId
JOIN votes v ON v.VoteId = c.VoteId
LEFT JOIN bills b ON b.BillId = v.BillId
WHERE m.PersonId = 'per_neal-foster-26th' AND v.VoteTitle LIKE '%final passage%'
ORDER BY v.VoteDate DESC`,
  },
  {
    title: 'Who voted yes on final passage of a bill',
    sql: `SELECT p.PersonFullName, m.MemberParty, m.MemberDistrict
FROM votes v
JOIN choices c ON c.VoteId = v.VoteId
JOIN members m ON m.MemberId = c.MemberId
JOIN people p ON p.PersonId = m.PersonId
WHERE v.BillId = 'bil_34th_HB0176' AND c.Choice = 'Y' AND v.VoteTitle LIKE '%final passage%'`,
  },
  {
    title: 'Search bill text (current versions), best matches first',
    sql: `SELECT f.BillVersionId, bv.BillId, b.BillShortTitle, snippet(${FTS_TABLE}, 2, '[', ']', '…', 12) AS excerpt
FROM ${FTS_TABLE} f
JOIN billVersions bv ON bv.BillVersionId = f.BillVersionId
JOIN bills b ON b.BillId = bv.BillId
WHERE ${FTS_TABLE} MATCH 'education' AND b.LegislatureNumber = 34
ORDER BY rank LIMIT 20`,
  },
  {
    title: 'Close votes on a topic, with yes/no counts',
    sql: `WITH tally AS (
  SELECT v.VoteId, v.BillId, v.VoteChamber, v.VoteDate, replace(v.VoteTitle, char(10), ' ') AS title,
         count(*) FILTER (WHERE c.Choice = 'Y') AS y,
         count(*) FILTER (WHERE c.Choice = 'N') AS n
  FROM votes v
  JOIN choices c ON c.VoteId = v.VoteId
  WHERE v.LegislatureNumber >= 33
    AND v.BillId IN (SELECT BillId FROM ${SUBJECTS_TABLE} WHERE Subject IN ('EDUCATION', 'ENERGY', 'HOUSING'))
  GROUP BY 1, 2, 3, 4, 5
)
SELECT * FROM tally WHERE n > 0 AND abs(y - n) <= 5 ORDER BY abs(y - n), VoteDate DESC`,
  },
  {
    title: 'A bill as it was on a date (history)',
    sql: `SELECT * FROM bills_history
WHERE BillId = 'bil_34th_HB0016'
  AND ValidFrom <= '2026-12-01' AND (ValidTo IS NULL OR ValidTo > '2026-12-01')`,
  },
];

const TYPE_NAMES: Record<D1Type, string> = {
  TEXT: 'text',
  INTEGER: 'int',
  DATE: "date 'YYYY-MM-DD'",
  BOOLEAN: 'bool 0/1',
  SUBJECTS: 'JSON array',
};

function tables(): string {
  return D1_TABLES.map((t) => {
    const cols = t.columns
      .filter((c) => c.name !== 'ValidFrom' && c.name !== 'ValidTo')
      .map((c) => `${c.name} (${TYPE_NAMES[c.type]})`);
    return `- ${viewName(t)}: ${cols.join(', ')}`;
  }).join('\n');
}

export const DATABASE_GUIDE = `How to query the Alaska State Legislature database with run_sql: bills, bill text, roll-call votes, each legislator's choice on each vote, legislators and their terms. Covers legislatures 12-34 (about 1981-2026; 34 is 2025-2026). Vote records are richest from the 19th legislature on. Refreshed nightly from the Legislature's BASIS API.

Returns JSON: {columns, rows, rowCount, truncated, totalRows?, note?}. At most ${MAX_ROWS} rows and about 1 MB, so aggregate in SQL rather than pulling raw rows. For whole-table analysis, download the bulk files from https://github.com/ShipCreekGroup/alaska-legislative-data/releases instead.

TABLES (current rows; each also has an X_history table, below)
${tables()}
- ${SUBJECTS_TABLE}: BillId, Subject. One row per subject tag of each current bill.
- ${FTS_TABLE}: full-text index of current bill versions. Columns BillVersionId, BillVersionTitle, BillVersionFullText. Query with \`${FTS_TABLE} MATCH '...'\` (FTS5 syntax: words, "exact phrase", AND/OR/NOT, prefix*), rank with ORDER BY rank, excerpt with snippet(${FTS_TABLE}, 2, '[', ']', '…', 12).

What the tables hold:
- bills: one row per bill per legislature. Use BillShortTitle as the title. BillNumber looks like 'HB 225'.
- billVersions: each version's text. BillVersionFullText can be hundreds of KB: don't select it across many rows; use substr() or the FTS index.
- votes: one row per roll call. VoteTitle contains newlines. BillId is NULL for votes not on a bill (eg confirmations): use LEFT JOIN bills.
- choices: one row per legislator per roll call. Choice is Y (yea), N (nay), E (excused) or A (absent).
- members: one row per person per legislature (their seat that term). MemberDistrict is 1-40 in the House, A-T in the Senate. MemberParty is D, R, I, L, N (nonpartisan/undeclared) or NULL. MemberIsMajority: in the majority caucus.
- people: one row per real person.

HISTORY: people_history, members_history, bills_history, votes_history, choices_history and billVersions_history have the same columns plus ValidFrom and ValidTo. A row was current from ValidFrom up to, not including, ValidTo; ValidTo is NULL for current rows. History starts late 2026.

IDS: a type prefix plus parts, zero-padded so they sort as text.
- PersonId 'per_robyn-burke-34th' (name first served under + first legislature)
- MemberId 'mem_34th_H_robyn-burke-34th' (legislature, chamber, person)
- BillId 'bil_34th_HB0016' (HB 16 in the 34th); BillVersionId 'ver_34th_HB0016_A'
- VoteId 'vot_34th_H0396' (legislature, chamber + roll-call number)
Look bills up by LegislatureNumber and BillNumber rather than typing the ID.

JOINS: people -PersonId-> members -MemberId-> choices <-VoteId- votes -BillId-> bills <-BillId- billVersions

GOTCHAS
- Identify people by PersonId, never by name: names repeat (two Neal Fosters) and change (marriage). Find candidates in people with LIKE, then use the PersonId.
- Party, district, chamber and caucus are per legislature, on members. Join choices -> members and group by the member's term.
- One person can have two members rows in one legislature (moved House to Senate mid-term).
- MemberCode is a 3-letter code unique only within one legislature and can change mid-term. Never use it as a person key.
- Members before the 10th legislature are sparse: districts and parties are often NULL.
- Budget bills carry almost every subject tag; their many amendment votes swamp topic searches. Filter VoteTitle to final passage, concur or third reading to focus on decisive votes.
- The modern House is often split 20-20, so ties are real.
- Find the latest legislature with SELECT max(LegislatureNumber) FROM bills.

SQLITE, NOT DUCKDB (SKILL.md's examples are DuckDB)
- LIKE is already case-insensitive for ASCII; there is no ILIKE.
- No arrays: BillSubjects is JSON text. Filter with ${SUBJECTS_TABLE}, or json_each(BillSubjects).
- count(*) FILTER (WHERE ...) works. Use char(10) for a newline. Dates are text and compare as text.
- Bind values with ? and the params argument.
- One statement, with no semicolons except at the end (use char(59) to match one in text) and no /* */ comments.

EXAMPLES
${EXAMPLES.map((e) => `-- ${e.title}\n${e.sql};`).join('\n\n')}`;

export const RUN_SQL_DESCRIPTION = `Run one read-only SQLite query on the Alaska State Legislature database (legislatures 12-34, about 1981-2026): bills, bill text, roll-call votes, how each legislator voted, legislators and their terms.

Call describe_database once before your first query: it lists every column, the ID formats, the joins, the mistakes to avoid and example queries.

Tables: bills, billVersions (bill text), votes (roll calls), choices (one row per legislator per vote), members (a person's seat in one legislature), people, ${SUBJECTS_TABLE}, ${FTS_TABLE} (full-text search), and an X_history table for each of the first six.

Rules: identify people by PersonId, never by name. Party and district are per legislature, on members. One statement, no semicolons. Returns JSON with up to ${MAX_ROWS} rows.`;

export const DESCRIBE_DESCRIPTION =
  'The guide to the Alaska Legislature database: every table and column, ID formats, joins, common mistakes and example queries. Read it once before your first run_sql query.';
