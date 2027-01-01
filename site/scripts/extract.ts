// Turns ak_leg.duckdb into one JSON document per page of the site:
//   meta.json, legislatures/<n>.json, bills/<BillId>.json, bill-versions/<BillVersionId>.json,
//   votes/<VoteId>.json, members/<MemberId>.json, people/<PersonId>.json, people/index.json
// File names are encodeURIComponent(id). The site reads these from disk (DATA_DIR) or from R2.
//
// Usage: node scripts/extract.ts <path/to/ak_leg.duckdb> <out dir>
// When each legislature was last checked against akleg.gov comes from the database's `fetches` table
// and goes only in meta.json; the site adds it to records when serving them. A record's file changes
// only when its data does, and the same database always gives byte-identical files, so the nightly
// upload can send just the changed files.
import { DuckDBInstance } from '@duckdb/node-api';
import { mkdir, writeFile, rm, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { readBill } from '../src/lib/billtext.ts';
import { inNextVersion, placeAmendments, type Placement } from '../src/lib/placement.ts';
import type { Bill, Vote } from '../src/lib/types.ts';

const [dbPath, outDir] = process.argv.slice(2);
if (!dbPath || !outDir) {
  console.error('Usage: node scripts/extract.ts <ak_leg.duckdb> <out dir>');
  process.exit(1);
}

const db = await DuckDBInstance.create(dbPath, { access_mode: 'READ_ONLY' });
const conn = await db.connect();

async function rows(sql: string): Promise<unknown[][]> {
  const reader = await conn.runAndReadAll(sql);
  return reader.getRowsJS() as unknown[][];
}

async function hasColumn(table: string, column: string): Promise<boolean> {
  const r = await rows(
    `SELECT count(*) FROM duckdb_columns() WHERE table_name = '${table}' AND column_name = '${column}'`,
  );
  return Number(r[0]![0]) > 0;
}

async function hasTable(table: string): Promise<boolean> {
  const r = await rows(`SELECT count(*) FROM duckdb_tables() WHERE table_name = '${table}'`);
  return Number(r[0]![0]) > 0;
}

// Older exports have no *_history tables; stand in empty ones so every record's change date is null.
if (!(await hasTable('bills_history'))) {
  await conn.run(`
    CREATE TEMP TABLE bills_history AS SELECT BillId, NULL::DATE AS ValidFrom, NULL::DATE AS ValidTo FROM bills WHERE false;
    CREATE TEMP TABLE billVersions_history AS SELECT BillVersionId, BillId, NULL::DATE AS ValidFrom, NULL::DATE AS ValidTo FROM billVersions WHERE false;
    CREATE TEMP TABLE votes_history AS SELECT VoteId, NULL::DATE AS ValidFrom, NULL::DATE AS ValidTo FROM votes WHERE false;
    CREATE TEMP TABLE choices_history AS SELECT VoteId, MemberId, NULL::DATE AS ValidFrom, NULL::DATE AS ValidTo FROM choices WHERE false;
    CREATE TEMP TABLE members_history AS SELECT MemberId, NULL::DATE AS ValidFrom, NULL::DATE AS ValidTo FROM members WHERE false;
    CREATE TEMP TABLE people_history AS SELECT PersonId, NULL::DATE AS ValidFrom, NULL::DATE AS ValidTo FROM people WHERE false;
  `);
}

// Older exports have no Journal, amendments or sponsor statements.
const hasJournal = await hasTable('amendments_history');
if (!hasJournal) {
  await conn.run(`
    CREATE TEMP TABLE journals AS SELECT NULL::VARCHAR AS JournalId, NULL::DATE AS JournalDate, NULL::VARCHAR AS JournalPdfUrl WHERE false;
    CREATE TEMP TABLE amendments AS SELECT NULL::VARCHAR AS AmendmentId, NULL::VARCHAR AS BillId, NULL::VARCHAR AS AmendmentChamber,
      NULL::INTEGER AS AmendmentNumber, NULL::INTEGER AS AmendmentSubNumber, NULL::DATE AS AmendmentDate, NULL::VARCHAR AS AmendmentOfferedBy,
      NULL::VARCHAR AS AmendmentOutcome, NULL::VARCHAR AS AmendmentText, NULL::VARCHAR AS JournalId WHERE false;
    CREATE TEMP TABLE amendments_history AS SELECT BillId, NULL::DATE AS ValidFrom, NULL::DATE AS ValidTo FROM amendments;
  `);
}
if (!(await hasTable('actions_history'))) {
  await conn.run(`
    CREATE TEMP TABLE actions AS SELECT NULL::VARCHAR AS BillId, NULL::INTEGER AS ActionSequence, NULL::DATE AS ActionDate,
      NULL::VARCHAR AS ActionChamber, NULL::VARCHAR AS ActionCode, NULL::VARCHAR AS ActionText WHERE false;
    CREATE TEMP TABLE sponsors AS SELECT NULL::VARCHAR AS BillId, NULL::INTEGER AS SponsorSequence, NULL::VARCHAR AS SponsorName,
      NULL::BOOLEAN AS SponsorIsPrime, NULL::VARCHAR AS SponsorChamber, NULL::VARCHAR AS MemberId WHERE false;
    CREATE TEMP TABLE actions_history AS SELECT BillId, NULL::DATE AS ValidFrom, NULL::DATE AS ValidTo FROM actions;
    CREATE TEMP TABLE sponsors_history AS SELECT * FROM actions_history;
  `);
}
const statementFields = hasJournal
  ? `statementUrl: b.BillSponsorStatementUrl, statement: b.BillSponsorStatementText`
  : `statementUrl: NULL::VARCHAR, statement: NULL::VARCHAR`;
const journalFields = hasJournal
  ? `question: x.VoteQuestion, outcome: x.VoteOutcome, journalText: x.VoteJournalText`
  : `question: NULL::VARCHAR, outcome: NULL::VARCHAR, journalText: NULL::VARCHAR`;
const voteJournalId = hasJournal ? 'x.VoteJournalId' : 'NULL';

// Older exports have no fetches table; count every legislature as checked when the file was written.
if (!(await hasTable('fetches'))) {
  const fileTime = (await stat(dbPath)).mtime.toISOString();
  await conn.run(`
    CREATE TEMP TABLE fetches AS SELECT LegislatureNumber AS Legislature, '${fileTime}'::TIMESTAMPTZ AS FetchedAt
    FROM (SELECT LegislatureNumber FROM members UNION SELECT LegislatureNumber FROM bills);
  `);
}
// When each legislature was last checked against akleg.gov, as an ISO timestamp in UTC.
await conn.run(`
  CREATE TEMP TABLE checked AS
    SELECT Legislature AS LegislatureNumber, strftime(timezone('UTC', FetchedAt), '%Y-%m-%dT%H:%M:%SZ') AS checked
    FROM fetches;
`);

// Newer exports split the amendment number into three columns.
const newAmendments = await hasColumn('votes', 'VoteAmendmentId');
const amendmentFields = newAmendments
  ? `amendment: v.VoteAmendmentNumber, subAmendment: v.VoteSubAmendmentNumber, amendmentId: v.VoteAmendmentId`
  : `amendment: v.VoteBillAmendmentNumber::DOUBLE, subAmendment: NULL::INTEGER, amendmentId: NULL::VARCHAR`;

await conn.run(`
  CREATE TEMP TABLE tally AS
  SELECT VoteId,
    count(*) FILTER (WHERE Choice = 'Y') AS y, count(*) FILTER (WHERE Choice = 'N') AS n,
    count(*) FILTER (WHERE Choice = 'E') AS e, count(*) FILTER (WHERE Choice = 'A') AS a
  FROM choices GROUP BY 1;
  CREATE TEMP TABLE who AS
  SELECT m.MemberId, m.LegislatureNumber, m.PersonId, m.MemberChamber, m.MemberDistrict, m.MemberParty,
    m.MemberIsMajority, m.MemberCode, p.PersonFullName, p.PersonFirstName, p.PersonLastName
  FROM members m JOIN people p USING (PersonId);
  CREATE TEMP TABLE vsum AS
  SELECT v.VoteId, v.BillId, v.LegislatureNumber, v.VoteChamber, v.VoteNumber, v.VoteDate, v.VoteTitle, v.VoteDescription,
    b.BillNumber, b.BillShortTitle, ${amendmentFields}, t.y, t.n, t.e, t.a
  FROM votes v LEFT JOIN bills b USING (BillId) LEFT JOIN tally t USING (VoteId);
  -- Each bill's subjects, rarest in its legislature first, so pages that show only a few show the
  -- most telling ones. A budget bill's 80+ subjects would otherwise start ADOPTION, AGENCY, ...
  CREATE TEMP TABLE bsub AS
  WITH s AS (SELECT BillId, LegislatureNumber, unnest(BillSubjects) AS subject FROM bills),
  c AS (SELECT LegislatureNumber, subject, count(*) AS n FROM s GROUP BY ALL)
  SELECT BillId, list(subject ORDER BY c.n, subject) AS subjects
  FROM s JOIN c USING (LegislatureNumber, subject) GROUP BY 1;
`);

// When each page's data last changed. History rows record when each row was first loaded, changed
// or removed. A page counts as changed only when something it shows (the record itself, or for a
// bill its versions and votes, and so on) happened after the record was first loaded: f is that
// first load, d the latest event. Pages show "Changed <d>" or "Unchanged since <f>".
await conn.run(`
  CREATE TEMP MACRO bareTitle(t) AS regexp_replace(t, '^(HOUSE|SENATE)\\s*\\n|\\n(HOUSE|SENATE)\\s*$', '', 'g');
  CREATE TEMP MACRO changed_on(f, t) AS greatest(f, coalesce(t, f));
  CREATE TEMP TABLE ev_vote AS
    SELECT VoteId, changed_on(ValidFrom, ValidTo) AS d FROM votes_history
    UNION ALL SELECT VoteId, changed_on(ValidFrom, ValidTo) FROM choices_history;
  CREATE TEMP TABLE ev_member AS
    SELECT MemberId, changed_on(ValidFrom, ValidTo) AS d FROM members_history
    UNION ALL SELECT MemberId, changed_on(ValidFrom, ValidTo) FROM choices_history
    UNION ALL SELECT m.MemberId, changed_on(p.ValidFrom, p.ValidTo) FROM members m JOIN people_history p USING (PersonId);
  CREATE TEMP TABLE ev_bill AS
    SELECT BillId, changed_on(ValidFrom, ValidTo) AS d FROM bills_history
    UNION ALL SELECT BillId, changed_on(ValidFrom, ValidTo) FROM billVersions_history
    UNION ALL SELECT BillId, changed_on(ValidFrom, ValidTo) FROM amendments_history
    UNION ALL SELECT BillId, changed_on(ValidFrom, ValidTo) FROM actions_history
    UNION ALL SELECT BillId, changed_on(ValidFrom, ValidTo) FROM sponsors_history
    UNION ALL SELECT v.BillId, e.d FROM votes v JOIN ev_vote e USING (VoteId);
  CREATE TEMP TABLE ev_person AS
    SELECT PersonId, changed_on(ValidFrom, ValidTo) AS d FROM people_history
    UNION ALL SELECT m.PersonId, e.d FROM members m JOIN ev_member e USING (MemberId);

  CREATE TEMP TABLE ch_vote AS
    SELECT VoteId, min(h.ValidFrom) AS f, (SELECT max(d) FROM ev_vote e WHERE e.VoteId = h.VoteId) AS d
    FROM votes_history h GROUP BY 1;
  CREATE TEMP TABLE ch_member AS
    SELECT MemberId, min(h.ValidFrom) AS f, (SELECT max(d) FROM ev_member e WHERE e.MemberId = h.MemberId) AS d
    FROM members_history h GROUP BY 1;
  CREATE TEMP TABLE ch_version AS
    SELECT BillVersionId, min(ValidFrom) AS f, max(changed_on(ValidFrom, ValidTo)) AS d FROM billVersions_history GROUP BY 1;
  CREATE TEMP TABLE ch_bill AS
    SELECT BillId, min(h.ValidFrom) AS f, (SELECT max(d) FROM ev_bill e WHERE e.BillId = h.BillId) AS d
    FROM bills_history h GROUP BY 1;
  CREATE TEMP TABLE ch_person AS
    SELECT PersonId, min(h.ValidFrom) AS f, (SELECT max(d) FROM ev_person e WHERE e.PersonId = h.PersonId) AS d
    FROM people_history h GROUP BY 1;
  CREATE TEMP TABLE ch_leg AS
    SELECT LegislatureNumber, min(f) AS f, max(CASE WHEN d > f THEN d END) AS d FROM (
      SELECT b.LegislatureNumber, c.f, c.d FROM bills b JOIN ch_bill c USING (BillId)
      UNION ALL SELECT m.LegislatureNumber, c.f, c.d FROM members m JOIN ch_member c USING (MemberId)
      UNION ALL SELECT v.LegislatureNumber, c.f, c.d FROM votes v JOIN ch_vote c USING (VoteId)) GROUP BY 1;
`);

let written = 0;
async function writeDocs(kind: string, sql: string, finish = (_id: string, json: string) => json) {
  const dir = join(outDir, kind);
  await mkdir(dir, { recursive: true });
  const result = await rows(sql);
  const queue = [...result];
  const workers = Array.from({ length: 32 }, async () => {
    for (let r = queue.pop(); r; r = queue.pop()) {
      const id = String(r[0]);
      await writeFile(join(dir, encodeURIComponent(id) + '.json'), finish(id, String(r[1])));
      written++;
    }
  });
  await Promise.all(workers);
  console.error(`${kind}: ${result.length} documents`);
}

await rm(outDir, { recursive: true, force: true });
await mkdir(outDir, { recursive: true });

// --- where each amendment changes the bill ----------------------------------
const placed = new Map<string, Placement>();
const hasPlaced = new Set<string>();
if (await hasColumn('billVersions', 'BillVersionLineNumbers')) await placeAll();

/** Bill texts are large, so only a few bills' are read at a time. */
async function placeAll() {
  const ids = (
    await rows(`
      SELECT BillId, max(bills.LegislatureNumber) FROM amendments JOIN bills USING (BillId)
      WHERE AmendmentText IS NOT NULL GROUP BY 1 ORDER BY 2, 1`)
  ).map((r) => ({ bill: String(r[0]), legislature: Number(r[1]) }));
  const scores = new Map<number, { amendments: number; placed: number; found: number; of: number }>();
  for (let i = 0; i < ids.length; i += 100) {
    const some = ids.slice(i, i + 100);
    const where = `BillId IN (${some.map((x) => `'${x.bill}'`).join(', ')})`;
    const group = async (sql: string) => {
      const by = new Map<string, unknown[][]>();
      for (const [bill, ...r] of await rows(sql)) by.set(String(bill), [...(by.get(String(bill)) ?? []), r]);
      return (bill: string) => by.get(bill) ?? [];
    };
    const amendments = await group(`
      SELECT BillId, AmendmentId, AmendmentChamber, AmendmentSubNumber, AmendmentNumber, AmendmentDate::VARCHAR, AmendmentText, AmendmentOutcome
      FROM amendments WHERE ${where} ORDER BY AmendmentId`);
    const votes = await group(`
      SELECT BillId, VoteChamber, VoteDate::VARCHAR, VoteTitle, amendment, subAmendment FROM vsum WHERE ${where} ORDER BY VoteId`);
    const versions = await group(`
      SELECT BillId, BillVersionId, BillVersionName, BillVersionFullText, BillVersionLineNumbers FROM billVersions
      WHERE ${where} AND BillVersionLineNumbers IS NOT NULL ORDER BY BillVersionIntroDate, BillVersionLetter, BillVersionId`);
    for (const { bill, legislature } of some) {
      const all = versions(bill).map((r) => ({
        id: r[0] as string,
        name: r[1] as string,
        bill: readBill(r[2] as string, r[3] as number[]),
      }));
      const offered = amendments(bill).map((r) => ({
        id: r[0] as string,
        chamber: r[1] as string,
        sub: r[2] as number | null,
        number: Number(r[3]),
        date: r[4] as string,
        text: r[5] as string | null,
        outcome: r[6] as string | null,
      }));
      const rolls = votes(bill).map((r) => ({
        chamber: r[0] as string,
        date: r[1] as string | null,
        title: r[2] as string | null,
        amendment: r[3] === null ? null : Number(r[3]),
        subAmendment: r[4] === null ? null : Number(r[4]),
      }));
      const score = scores.get(legislature) ?? { amendments: 0, placed: 0, found: 0, of: 0 };
      scores.set(legislature, score);
      const found = placeAmendments(offered, all, rolls);
      score.amendments += offered.length;
      score.placed += found.size;
      for (const a of offered) {
        const p = found.get(a.id);
        if (!p) continue;
        placed.set(a.id, p);
        hasPlaced.add(bill);
        if (!a.outcome?.startsWith('adopted')) continue;
        const at = all.findIndex((v) => v.name === p.version);
        const next = all.slice(at + 1).find((v) => (a.chamber === 'S' ? / am S/ : / am(?! S)/).test(v.name));
        if (!next) continue;
        const s = inNextVersion(p, next.bill);
        score.found += s.found;
        score.of += s.of;
      }
    }
  }
  for (const [n, s] of scores) {
    console.error(
      `amendments, ${n}th: ${s.placed} of ${s.amendments} placed in their bill; ${s.found} of ${s.of} adopted changes are in its next version`,
    );
    // It was 88% when this was written.
    if (s.of >= 20 && s.found < s.of * 0.7)
      console.error(
        `::warning::Amendments in the ${n}th may be shown in the wrong place: only ${s.found} of ${s.of} adopted changes are in the bill's next version. Did a Journal or bill format change?`,
      );
  }
}

// --- legislatures ---------------------------------------------------------
await writeDocs(
  'legislatures',
  `
  WITH b AS (
    SELECT LegislatureNumber, list({id: BillId, number: BillNumber, title: BillShortTitle, statusDate: BillStatusDate,
      vetoed: BillVetoed, subjects: bsub.subjects, changed: CASE WHEN ch.d > ch.f THEN ch.d END}
      -- HB 2 before HB 10: by prefix, then numerically
      ORDER BY trim(regexp_extract(BillNumber, '^[^0-9]*')), try_cast(regexp_extract(BillNumber, '[0-9]+') AS INTEGER), BillNumber, BillId) AS bills
    FROM bills LEFT JOIN bsub USING (BillId) LEFT JOIN ch_bill ch USING (BillId) GROUP BY 1),
  v AS (
    SELECT LegislatureNumber, list({id: VoteId, billId: BillId, billNumber: BillNumber, billTitle: BillShortTitle,
      date: VoteDate, chamber: VoteChamber, number: VoteNumber, title: VoteTitle, description: VoteDescription,
      y: y, n: n, e: e, a: a, changed: CASE WHEN ch.d > ch.f THEN ch.d END} ORDER BY VoteDate DESC, VoteNumber DESC, VoteId DESC) AS votes
    FROM vsum LEFT JOIN ch_vote ch USING (VoteId) GROUP BY 1),
  m AS (
    SELECT LegislatureNumber, list({id: MemberId, personId: PersonId, name: PersonFullName, lastName: PersonLastName,
      chamber: MemberChamber, district: MemberDistrict, party: MemberParty, majority: MemberIsMajority, code: MemberCode,
      changed: CASE WHEN ch.d > ch.f THEN ch.d END} ORDER BY MemberChamber, PersonLastName, MemberId) AS members
    FROM who LEFT JOIN ch_member ch USING (MemberId) GROUP BY 1),
  legs AS (SELECT DISTINCT LegislatureNumber FROM members UNION SELECT DISTINCT LegislatureNumber FROM bills)
  SELECT l.LegislatureNumber, to_json({number: l.LegislatureNumber, changed: CASE WHEN ch.d > ch.f THEN ch.d END, trackedSince: ch.f,
      bills: coalesce(b.bills, []), votes: coalesce(v.votes, []), members: coalesce(m.members, [])})::VARCHAR
  FROM legs l LEFT JOIN b USING (LegislatureNumber) LEFT JOIN v USING (LegislatureNumber) LEFT JOIN m USING (LegislatureNumber)
    LEFT JOIN ch_leg ch USING (LegislatureNumber)
`,
);

// --- bills ----------------------------------------------------------------
await writeDocs(
  'bills',
  `
  WITH ver AS (
    SELECT BillId, list({id: BillVersionId, letter: BillVersionLetter, title: BillVersionTitle, name: BillVersionName,
      introDate: BillVersionIntroDate, passedHouse: BillVersionPassedHouse, passedSenate: BillVersionPassedSenate,
      pdfUrl: BillVersionPdfUrl, hasText: BillVersionFullText IS NOT NULL} ORDER BY BillVersionIntroDate, BillVersionLetter, BillVersionId) AS versions
    FROM billVersions GROUP BY 1),
  vt AS (
    SELECT BillId, list({id: VoteId, date: VoteDate, chamber: VoteChamber, number: VoteNumber, title: VoteTitle,
      description: VoteDescription, amendment: amendment, subAmendment: subAmendment, y: y, n: n, e: e, a: a}
      ORDER BY VoteDate, VoteNumber, VoteId) AS votes
    FROM vsum WHERE BillId IS NOT NULL GROUP BY 1),
  am AS (
    SELECT a.BillId, list({id: a.AmendmentId, chamber: a.AmendmentChamber, number: a.AmendmentNumber, sub: a.AmendmentSubNumber,
      date: a.AmendmentDate, offeredBy: a.AmendmentOfferedBy, outcome: a.AmendmentOutcome, text: a.AmendmentText, journalUrl: j.JournalPdfUrl}
      ORDER BY a.AmendmentDate, a.AmendmentChamber, a.AmendmentNumber, a.AmendmentSubNumber NULLS FIRST, a.AmendmentId) AS amendments
    FROM amendments a LEFT JOIN journals j USING (JournalId) GROUP BY 1),
  ac AS (
    SELECT BillId, list({date: ActionDate, chamber: ActionChamber, code: ActionCode, text: ActionText} ORDER BY ActionSequence) AS actions
    FROM actions GROUP BY 1),
  sp AS (
    SELECT s.BillId, list({name: coalesce(w.PersonFullName, s.SponsorName), chamber: s.SponsorChamber, prime: s.SponsorIsPrime,
      memberId: w.MemberId, party: w.MemberParty} ORDER BY s.SponsorSequence) AS sponsors
    FROM sponsors s LEFT JOIN who w USING (MemberId) GROUP BY 1)
  SELECT b.BillId, to_json({id: b.BillId, legislature: b.LegislatureNumber, number: b.BillNumber, name: b.BillName,
      title: b.BillShortTitle, statusDate: b.BillStatusDate, subjects: bs.subjects, vetoed: b.BillVetoed,
      changed: CASE WHEN ch.d > ch.f THEN ch.d END, trackedSince: ch.f, ${statementFields},
      sponsors: coalesce(sp.sponsors, []), actions: coalesce(ac.actions, []),
      amendments: coalesce(am.amendments, []), versions: coalesce(ver.versions, []), votes: coalesce(vt.votes, [])})::VARCHAR
  FROM bills b LEFT JOIN bsub bs USING (BillId) LEFT JOIN ver USING (BillId) LEFT JOIN vt USING (BillId)
    LEFT JOIN am USING (BillId) LEFT JOIN ac USING (BillId) LEFT JOIN sp USING (BillId) LEFT JOIN ch_bill ch USING (BillId)
`,
  (id, json) => {
    if (!hasPlaced.has(id)) return json;
    const doc = JSON.parse(json) as Bill;
    for (const a of doc.amendments) if (placed.has(a.id)) a.placed = placed.get(a.id)!;
    return JSON.stringify(doc);
  },
);

// --- bill versions --------------------------------------------------------
await writeDocs(
  'bill-versions',
  `
  SELECT bv.BillVersionId, to_json({id: bv.BillVersionId, billId: bv.BillId, legislature: b.LegislatureNumber,
      billNumber: b.BillNumber, billTitle: b.BillShortTitle, letter: bv.BillVersionLetter, title: bv.BillVersionTitle,
      name: bv.BillVersionName, introDate: bv.BillVersionIntroDate, passedHouse: bv.BillVersionPassedHouse,
      passedSenate: bv.BillVersionPassedSenate, workOrder: bv.BillVersionWorkOrder, pdfUrl: bv.BillVersionPdfUrl,
      changed: CASE WHEN ch.d > ch.f THEN ch.d END, trackedSince: ch.f, fullText: bv.BillVersionFullText})::VARCHAR
  FROM billVersions bv JOIN bills b USING (BillId) LEFT JOIN ch_version ch USING (BillVersionId)
`,
);

// --- votes ----------------------------------------------------------------
await writeDocs(
  'votes',
  `
  WITH c AS (
    SELECT c.VoteId, list({memberId: w.MemberId, personId: w.PersonId, name: w.PersonFullName, lastName: w.PersonLastName,
      party: w.MemberParty, district: w.MemberDistrict, majority: w.MemberIsMajority, choice: c.Choice}
      ORDER BY w.PersonLastName, w.MemberId) AS choices
    FROM choices c JOIN who w USING (MemberId) GROUP BY 1),
  -- The version voted on is named in the title's first line. Floor amendments (a trailing 'am ...')
  -- mostly have no version of their own; then it's the version that was being amended.
  named AS (SELECT VoteId, BillId, trim(split_part(regexp_replace(VoteTitle, '^(HOUSE|SENATE)\\s*\\n', ''), chr(10), 1)) AS name FROM votes),
  ver AS (
    SELECT n.VoteId, arg_min({id: bv.BillVersionId, name: bv.BillVersionName, title: bv.BillVersionTitle}, (bv.BillVersionName <> n.name, bv.BillVersionId)) AS version
    FROM named n JOIN billVersions bv
      ON bv.BillId = n.BillId AND bv.BillVersionName IN (n.name, regexp_replace(n.name, '\\s+am(\\s.*|\\(.*)?$', ''))
    GROUP BY 1),
  -- Joint sessions vote on confirmations, vetoes and executive orders by chamber, as two roll calls with one title.
  jt AS (
    SELECT a.VoteId, {id: b.VoteId, chamber: b.VoteChamber, y: b.y, n: b.n} AS joint
    FROM vsum a JOIN vsum b ON a.LegislatureNumber = b.LegislatureNumber AND a.VoteDate = b.VoteDate AND a.VoteChamber <> b.VoteChamber
      AND CASE
        WHEN a.VoteTitle ILIKE '%override%' THEN b.VoteTitle ILIKE '%override%' AND a.BillId = b.BillId
        -- The chambers' clerks spell and abbreviate differently, so names only have to be close.
        WHEN regexp_matches(a.VoteTitle, 'confirm\\s*-', 'i') THEN regexp_matches(b.VoteTitle, 'confirm\\s*-', 'i')
          AND jaro_winkler_similarity(regexp_extract(trim(lower(a.VoteTitle)), '([\\w''-]+)$'), regexp_extract(trim(lower(b.VoteTitle)), '([\\w''-]+)$')) > 0.93
        ELSE regexp_matches(a.VoteTitle, '^(HOUSE|SENATE)\\s*\\n', 'i') AND bareTitle(a.VoteTitle) = bareTitle(b.VoteTitle)
      END
    QUALIFY row_number() OVER (PARTITION BY a.VoteId ORDER BY jaro_winkler_similarity(bareTitle(a.VoteTitle), bareTitle(b.VoteTitle)) DESC, b.VoteNumber) = 1)
  SELECT v.VoteId, to_json({id: v.VoteId, legislature: v.LegislatureNumber, chamber: v.VoteChamber, number: v.VoteNumber,
      date: v.VoteDate, title: v.VoteTitle, description: v.VoteDescription, billId: v.BillId, billNumber: v.BillNumber,
      billTitle: v.BillShortTitle, amendment: v.amendment, subAmendment: v.subAmendment, amendmentId: v.amendmentId,
      y: v.y, n: v.n, e: v.e, a: v.a, changed: CASE WHEN ch.d > ch.f THEN ch.d END, trackedSince: ch.f, version: ver.version,
      amended: CASE WHEN am.AmendmentId IS NOT NULL THEN {offeredBy: am.AmendmentOfferedBy, text: am.AmendmentText} END, joint: jt.joint,
      ${journalFields}, journalUrl: j.JournalPdfUrl, choices: coalesce(c.choices, [])})::VARCHAR
  FROM vsum v JOIN votes x USING (VoteId) LEFT JOIN ver USING (VoteId) LEFT JOIN jt USING (VoteId)
    LEFT JOIN amendments am ON am.AmendmentId = v.amendmentId LEFT JOIN journals j ON j.JournalId = ${voteJournalId} LEFT JOIN c USING (VoteId) LEFT JOIN ch_vote ch USING (VoteId)
`,
  (_, json) => {
    const id = /"amendmentId":"([^"]+)"/.exec(json)?.[1];
    if (!id || !placed.has(id)) return json;
    const doc = JSON.parse(json) as Vote;
    if (doc.amended) doc.amended.placed = placed.get(id)!;
    return JSON.stringify(doc);
  },
);

// --- members (one legislator's term) ----------------------------------------
await writeDocs(
  'members',
  `
  WITH c AS (
    SELECT c.MemberId,
      list({id: v.VoteId, date: v.VoteDate, number: v.VoteNumber, title: v.VoteTitle, billId: v.BillId,
        billNumber: v.BillNumber, billTitle: v.BillShortTitle, choice: c.Choice, y: v.y, n: v.n}
        ORDER BY v.VoteDate DESC, v.VoteNumber DESC, v.VoteId DESC) AS votes,
      count(*) FILTER (WHERE c.Choice = 'Y') AS y, count(*) FILTER (WHERE c.Choice = 'N') AS n,
      count(*) FILTER (WHERE c.Choice = 'E') AS e, count(*) FILTER (WHERE c.Choice = 'A') AS a
    FROM choices c JOIN vsum v USING (VoteId) GROUP BY 1),
  terms AS (
    SELECT PersonId, list({id: MemberId, legislature: LegislatureNumber, chamber: MemberChamber, district: MemberDistrict,
      party: MemberParty} ORDER BY LegislatureNumber, MemberId) AS terms
    FROM who GROUP BY 1)
  SELECT w.MemberId, to_json({id: w.MemberId, legislature: w.LegislatureNumber, personId: w.PersonId, name: w.PersonFullName,
      firstName: w.PersonFirstName, lastName: w.PersonLastName, chamber: w.MemberChamber, district: w.MemberDistrict,
      party: w.MemberParty, majority: w.MemberIsMajority, code: w.MemberCode, otherTerms: t.terms,
      y: coalesce(c.y, 0), n: coalesce(c.n, 0), e: coalesce(c.e, 0), a: coalesce(c.a, 0), changed: CASE WHEN ch.d > ch.f THEN ch.d END, trackedSince: ch.f,
      votes: coalesce(c.votes, [])})::VARCHAR
  FROM who w LEFT JOIN c USING (MemberId) LEFT JOIN terms t USING (PersonId) LEFT JOIN ch_member ch USING (MemberId)
`,
);

// --- people ---------------------------------------------------------------
await writeDocs(
  'people',
  `
  WITH per AS (
    SELECT MemberId, count(*) FILTER (WHERE Choice = 'Y') AS y, count(*) FILTER (WHERE Choice = 'N') AS n,
      count(*) FILTER (WHERE Choice IN ('E', 'A')) AS missed
    FROM choices GROUP BY 1),
  terms AS (
    SELECT w.PersonId, list({id: w.MemberId, legislature: w.LegislatureNumber, chamber: w.MemberChamber,
      district: w.MemberDistrict, party: w.MemberParty, majority: w.MemberIsMajority, code: w.MemberCode,
      y: coalesce(per.y, 0), n: coalesce(per.n, 0), missed: coalesce(per.missed, 0)} ORDER BY w.LegislatureNumber, w.MemberChamber, w.MemberId) AS terms
    FROM who w LEFT JOIN per USING (MemberId) GROUP BY 1)
  SELECT p.PersonId, to_json({id: p.PersonId, name: p.PersonFullName, firstName: p.PersonFirstName, lastName: p.PersonLastName,
      middleName: p.PersonMiddleName, nickName: p.PersonNickName, suffix: p.PersonSuffix, changed: CASE WHEN ch.d > ch.f THEN ch.d END, trackedSince: ch.f,
      terms: coalesce(t.terms, [])})::VARCHAR
  FROM people p LEFT JOIN terms t USING (PersonId) LEFT JOIN ch_person ch USING (PersonId)
`,
);

// --- indexes --------------------------------------------------------------
const people = await rows(`
  SELECT to_json(list({id: p.PersonId, name: p.PersonFullName, lastName: p.PersonLastName,
    first: (SELECT min(LegislatureNumber) FROM members m WHERE m.PersonId = p.PersonId),
    last: (SELECT max(LegislatureNumber) FROM members m WHERE m.PersonId = p.PersonId)} ORDER BY p.PersonLastName, p.PersonFirstName, p.PersonId))::VARCHAR
  FROM people p`);
await writeFile(join(outDir, 'people', 'index.json'), String(people[0]![0]));

const meta = await rows(`
  SELECT to_json({fetched: (SELECT max(checked) FROM checked),
    changed: (SELECT max(d) FROM ch_leg),
    trackedSince: (SELECT min(f) FROM ch_leg),
    bills: (SELECT count(*) FROM bills), votes: (SELECT count(*) FROM votes), choices: (SELECT count(*) FROM choices),
    people: (SELECT count(*) FROM people), versions: (SELECT count(*) FROM billVersions),
    legislatures: (SELECT list({number: n, bills: nb, votes: nv, members: nm, checked: ck.checked, lastActivity: la} ORDER BY n DESC) FROM (
      SELECT l.n, (SELECT count(*) FROM bills WHERE LegislatureNumber = l.n) nb,
        -- Latest activity; a few source dates are typos years in the future (SB 261 version A, 33rd).
        greatest((SELECT max(VoteDate) FROM votes WHERE LegislatureNumber = l.n AND VoteDate <= current_date),
          (SELECT max(BillStatusDate) FROM bills WHERE LegislatureNumber = l.n AND BillStatusDate <= current_date),
          (SELECT max(bv.BillVersionIntroDate) FROM billVersions bv JOIN bills b USING (BillId)
            WHERE b.LegislatureNumber = l.n AND bv.BillVersionIntroDate <= current_date)) la,
        (SELECT count(*) FROM votes WHERE LegislatureNumber = l.n) nv,
        (SELECT count(*) FROM members WHERE LegislatureNumber = l.n) nm
      FROM (SELECT DISTINCT LegislatureNumber n FROM members UNION SELECT DISTINCT LegislatureNumber FROM bills) l)
      LEFT JOIN checked ck ON ck.LegislatureNumber = n)})::VARCHAR`);
await writeFile(join(outDir, 'meta.json'), String(meta[0]![0]));

console.error(`Wrote ${written} documents to ${outDir}`);
