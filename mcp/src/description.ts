// The run_sql tool's description. It is the server's documentation: an AI
// client reads it before writing its first query. Adapted from SKILL.md.
// test/mcp-server.test.ts runs every example and checks every column is listed.
import { MAX_ROWS } from './query.ts';

export interface Example {
  title: string;
  sql: string;
}

export const EXAMPLES: Example[] = [
  {
    title: 'Bills on a subject (subjects are an array of uppercase tags)',
    sql: `SELECT BillId, BillNumber, BillShortTitle, BillStatusDate
FROM bills
WHERE LegislatureNumber = 34 AND list_contains(BillSubjects, 'EDUCATION')
ORDER BY BillStatusDate DESC`,
  },
  {
    title: 'Find a person, then use their PersonId',
    sql: `SELECT PersonId, PersonFullName FROM people WHERE PersonLastName ILIKE 'foster'`,
  },
  {
    title: 'Vote tally by party for one roll call',
    sql: `SELECT c.Choice, m.MemberParty, count(*) AS n
FROM choices c JOIN members m ON m.MemberId = c.MemberId
WHERE c.VoteId = 'vot_34th_H0411'
GROUP BY ALL ORDER BY ALL`,
  },
  {
    title: "A legislator's final-passage votes across their career",
    sql: `SELECT v.VoteDate, b.BillNumber, b.BillShortTitle, c.Choice
FROM members m
JOIN choices c ON c.MemberId = m.MemberId
JOIN votes v ON v.VoteId = c.VoteId
LEFT JOIN bills b ON b.BillId = v.BillId
WHERE m.PersonId = 'per_neal-foster-26th' AND v.VoteTitle ILIKE '%final passage%'
ORDER BY v.VoteDate DESC`,
  },
  {
    title: 'Who voted yes on final passage of a bill',
    sql: `SELECT p.PersonFullName, m.MemberParty, m.MemberDistrict
FROM votes v
JOIN choices c ON c.VoteId = v.VoteId
JOIN members m ON m.MemberId = c.MemberId
JOIN people p ON p.PersonId = m.PersonId
WHERE v.BillId = 'bil_34th_HB0176' AND c.Choice = 'Y' AND v.VoteTitle ILIKE '%final passage%'`,
  },
  {
    title: 'Search bill text, with a short excerpt',
    sql: `SELECT bv.BillVersionId, b.BillShortTitle,
       substr(bv.BillVersionFullText, greatest(1, strpos(lower(bv.BillVersionFullText), 'education') - 80), 200) AS excerpt
FROM billVersions bv JOIN bills b ON b.BillId = bv.BillId
WHERE b.LegislatureNumber = 34 AND bv.BillVersionFullText ILIKE '%education%'
LIMIT 20`,
  },
  {
    title: 'Close votes on a topic, with yes/no counts',
    sql: `WITH tally AS (
  SELECT v.VoteId, v.BillId, v.VoteChamber, v.VoteDate, replace(v.VoteTitle, chr(10), ' ') AS title,
         count(*) FILTER (WHERE c.Choice = 'Y') AS y,
         count(*) FILTER (WHERE c.Choice = 'N') AS n
  FROM votes v
  JOIN choices c ON c.VoteId = v.VoteId
  JOIN bills b ON b.BillId = v.BillId
  WHERE b.LegislatureNumber >= 33
    AND list_has_any(b.BillSubjects, ['EDUCATION', 'ENERGY', 'HOUSING'])
  GROUP BY ALL
)
SELECT * FROM tally WHERE n > 0 AND abs(y - n) <= 5 ORDER BY abs(y - n), VoteDate DESC`,
  },
  {
    title: 'A bill as it was on a date (history)',
    sql: `SELECT * FROM bills_history
WHERE BillId = 'bil_34th_HB0016'
  AND ValidFrom <= DATE '2026-12-01' AND (ValidTo IS NULL OR ValidTo > DATE '2026-12-01')`,
  },
];

export const TOOL_DESCRIPTION = `Run one read-only DuckDB SQL query on the Alaska State Legislature database: bills, bill text, roll-call votes, each legislator's choice on each vote, legislators and their terms. Covers legislatures 12-34 (about 1981-2026; 34 is 2025-2026). Vote records are richest from the 19th legislature on. Refreshed nightly from the Legislature's BASIS API.

Returns JSON: {columns, rows, rowCount, truncated, totalRows?, note?}. At most ${MAX_ROWS} rows and about 1 MB, so aggregate in SQL rather than pulling raw rows. For whole-table analysis, download the bulk files from https://github.com/ShipCreekGroup/alaska-legislative-data/releases instead.

TABLES (current rows; each also has an X_history table, below)
- bills: one row per bill per legislature. BillId, LegislatureNumber (12-34), BillNumber ('HB 225'), BillName (usually NULL), BillShortTitle (use as the title), BillStatusDate, BillSubjects (VARCHAR[] of uppercase topic tags), BillVetoed (bool, nullable).
- billVersions: the text of each bill version. BillVersionId, BillId, BillVersionLetter (A, B...), BillVersionTitle, BillVersionName, BillVersionIntroDate, BillVersionPassedHouse, BillVersionPassedSenate, BillVersionWorkOrder, BillVersionPdfUrl, BillVersionFullText (can be hundreds of KB: never select it across many rows; use substr() or an excerpt).
- votes: one row per roll call. VoteId, BillId (NULL for votes not on a bill, eg confirmations: use LEFT JOIN bills), VoteNumber, VoteDate, VoteTitle (contains newlines), LegislatureNumber, VoteChamber ('H'/'S'), VoteDescription, VoteAmendmentNumber, VoteSubAmendmentNumber, VoteAmendmentId (all three NULL when the vote isn't on an amendment).
- choices: one row per legislator per roll call. VoteId, MemberId, Choice: Y (yea), N (nay), E (excused), A (absent).
- members: one row per person per legislature (their seat that term). MemberId, LegislatureNumber, PersonId, MemberChamber ('H'/'S'), MemberDistrict (House 1-40, Senate A-T), MemberIsMajority (bool: in the majority caucus), MemberParty (D, R, I, L, N = nonpartisan/undeclared, or NULL), MemberCode (3-letter code), MemberFormerCodes (semicolon-separated earlier codes).
- people: one row per real person. PersonId, PersonFullName, PersonFirstName, PersonLastName, PersonMiddleName, PersonNickName, PersonSuffix.

HISTORY: people_history, members_history, bills_history, votes_history, choices_history and billVersions_history have the same columns plus ValidFrom and ValidTo (dates). A row was current from ValidFrom up to, not including, ValidTo; ValidTo is NULL for current rows. History starts late 2026.

IDS: a type prefix plus parts, zero-padded so they sort as text.
- PersonId 'per_robyn-burke-34th' (name first served under + first legislature)
- MemberId 'mem_34th_H_robyn-burke-34th' (legislature, chamber, person)
- BillId 'bil_34th_HB0016' (HB 16 in the 34th); BillVersionId 'ver_34th_HB0016_A'
- VoteId 'vot_34th_H0396' (legislature, chamber + roll-call number)
- VoteAmendmentId 'amd_34th_HB0016_H002_10'
Look bills up by LegislatureNumber and BillNumber rather than typing the ID.

JOINS: people -PersonId-> members -MemberId-> choices <-VoteId- votes -BillId-> bills <-BillId- billVersions

GOTCHAS
- Identify people by PersonId, never by name: names repeat (two Neal Fosters) and change (marriage). Find candidates in people with ILIKE, then use the PersonId.
- Party, district, chamber and caucus are per legislature, on members. Join choices -> members and group by the member's term.
- One person can have two members rows in one legislature (moved House to Senate mid-term).
- MemberCode is unique only within one legislature and can change mid-term. Never use it as a person key; votes already resolve to the right MemberId.
- Members before the 10th legislature are sparse: districts and parties are often NULL.
- Titles hold real newlines: match with ILIKE '%...%', not equality.
- Bill prefixes are mostly HB, SB, HJR, SJR, HCR, SCR, HR, SR, but 4-letter ones exist (HSCR, SSCR).
- Budget bills carry almost every subject tag; their many amendment votes swamp topic searches. Filter VoteTitle to final passage, concur or third reading to focus on decisive votes.
- The modern House is often split 20-20, so ties are real.
- Find the latest legislature with SELECT max(LegislatureNumber) FROM bills.
- Searching BillVersionFullText scans a lot of text: filter by legislature first and add a LIMIT.
- Bind values with $1, $2, ... and the params argument.

EXAMPLES
${EXAMPLES.map((e) => `-- ${e.title}\n${e.sql};`).join('\n\n')}`;
