---
name: alaska-legislative-data
description: Search and analyze the Alaska State Legislature database — bills, votes, roll-call choices, legislators, bill text, floor amendments, sponsor statements, and the House and Senate Journals across legislatures 12–34 (1981–2026).
---

# Alaska Legislative Data

A DuckDB database of the Alaska State Legislature: bills, roll-call votes, individual legislator choices, members, people, full bill text, floor amendments, sponsor statements, and Journals. Covers legislatures **12–34** (roughly 1981–2026; leg 34 = 2025–2026, the current one). Vote records are richest from the ~19th legislature onward.

## Setup

The database ships as a release asset, scraped daily by a cron job. Download and extract once per session:

```bash
curl -sL https://install.duckdb.org | sh   # if duckdb CLI not present
curl -sL -o /tmp/export.zip https://github.com/ShipCreekGroup/alaska-legislative-data/releases/latest/download/export.zip
cd /tmp && unzip -o export.zip   # -> /tmp/export/ak_leg.duckdb (+ csv copies of each table)
```

```bash
duckdb /tmp/export/ak_leg.duckdb -readonly -box <<'SQL'
SELECT ...;
SQL
```

## Schema

Ten data tables, plus `fetches` and `build` (see below). Prefixed column names (e.g. every `bills` column starts with `Bill`). Row counts are approximate, as of the 2026-12-17 release; `SELECT SnapshotDate FROM build` says how current your copy is.

Every ID is a 3-letter type prefix plus fields joined by `_`: the legislature as a two-digit ordinal (`34th`, `09th`, `21st`), then zero-padded numbers, so IDs sort correctly as text.

| ID                | Example                       | Parts                                                                             |
| ----------------- | ----------------------------- | --------------------------------------------------------------------------------- |
| `PersonId`        | `per_robyn-burke-34th`        | name first served under + first legislature                                       |
| `MemberId`        | `mem_34th_H_robyn-burke-34th` | legislature, chamber, person                                                      |
| `BillId`          | `bil_34th_HB0016`             | legislature, bill code (`HB 16` padded to `HB0016`)                               |
| `BillVersionId`   | `ver_34th_HB0016_A`           | legislature, bill code, version letter                                            |
| `VoteId`          | `vot_34th_H0396`              | legislature, chamber + roll-call number                                           |
| `VoteAmendmentId` | `amd_34th_HB0016_H002_10`     | legislature, bill code, chamber + amendment number, optional sub-amendment number |
| `AmendmentId`     | same as `VoteAmendmentId`     |                                                                                   |
| `ActionId`        | `act_34th_HB0016_0340`        | legislature, bill code, the action's place in the bill's history                  |
| `SponsorId`       | `spo_34th_HB0016_01`          | legislature, bill code, the sponsor's place in the list                           |
| `JournalId`       | `jrn_34th_H_2025-04-25`       | legislature, chamber, date                                                        |

**bills** (~24.9k) — one row per bill per legislature.
`BillId` (PK, e.g. `bil_34th_HB0225`) · `LegislatureNumber` (12–34) · `BillNumber` (`HB 225`) · `BillName` (usually NULL) · `BillShortTitle` (use this as the title) · `BillStatusDate` · `BillSubjects` (**VARCHAR[]** array of topic tags) · `BillVetoed` (bool, nullable) · `BillSponsorStatementText` (the sponsor's own case for the bill; 26th on, NULL for about half of bills) · `BillSponsorStatementUrl` (set without text when the statement is a scan or a Word file).

**billVersions** (~13k, ~7k bills) — text of each bill version.
`BillVersionId` · `BillId` (FK→bills) · `BillVersionLetter` (A, B…) · `BillVersionTitle` · `BillVersionName` · intro/passed dates · `BillVersionPdfUrl` · `BillVersionFullText` (can be large — don't `SELECT *` this across many rows) · `BillVersionLineNumbers` (the number printed beside each of its lines, starting again on each page; 0 = a heading without one).

**votes** (~21.6k) — one row per roll call.
`VoteId` (PK, e.g. `vot_34th_H0411`) · `BillId` (FK→bills, **nullable** — non-bill votes like judicial confirmations aren't tied to a bill) · `VoteNumber` · `VoteDate` · `VoteTitle` (contains `\n`) · `LegislatureNumber` · `VoteChamber` (`H`/`S`) · `VoteDescription` · `VoteAmendmentNumber` (2 for "Amendment No. 2" and for "Amendment No. 10 to Amendment No. 2") · `VoteSubAmendmentNumber` (10 in that second case; NULL for an amendment that isn't to another one) · `VoteAmendmentId` (e.g. `amd_34th_HB0016_H002_10`; NULL when the vote isn't on an amendment to a bill). All three are NULL for votes that aren't on an amendment.
From the Journal: `VoteQuestion` ("Shall Amendment No. 1 be adopted?") · `VoteOutcome` ("And so, Amendment No. 1 was not adopted.") · `VoteJournalText` (everything printed about the item up to its result: for an amendment vote, its full text, who offered it and who objected) · `VoteJournalId` (FK→journals). All four are NULL when the vote wasn't found in the Journal, mostly joint-session confirmations.

**amendments** — one row per floor amendment, including those adopted, withdrawn or tabled without a roll call.
`AmendmentId` (PK; join to `votes.VoteAmendmentId`) · `BillId` (FK→bills) · `LegislatureNumber` · `AmendmentChamber` · `AmendmentNumber` · `AmendmentSubNumber` (1 for "Amendment No. 1 to Amendment No. 11") · `AmendmentDate` · `AmendmentOfferedBy` (as printed, "Representative Saddler") · `AmendmentOutcome` (`adopted`, `failed`, `withdrawn`, `tabled`, `out of order`; NULL when unclear) · `AmendmentText` · `JournalId`. Committee amendments aren't here.

**actions** — one row per step in a bill's life, 19th legislature on: referrals, committee reports, amendments, votes, the governor's decision.
`ActionId` (PK) · `BillId` (FK→bills) · `LegislatureNumber` · `ActionSequence` (order by this) · `ActionDate` (of the Journal that printed it) · `ActionChamber` · `ActionCode` · `ActionText` (clerk's shorthand: `AM NO 1 FAILED Y17 N21`, `FIN RPT CS(FIN) 3DP 4AM`) · `ActionJournalPage`. The surest source for what became of a bill: `020` passed, `060` failed, `033` sent to the governor, `034` signed, `036` law without signature, `038` vetoed, `035` spending partly vetoed, `039` veto sustained, `040` veto overridden, `037`/`068` resolution filed. The governor's own date is in the text.

**sponsors** — one row per sponsor of a bill, 19th legislature on.
`SponsorId` (PK) · `BillId` (FK→bills) · `LegislatureNumber` · `SponsorSequence` · `SponsorName` · `SponsorIsPrime` (false for cosponsors) · `SponsorChamber` · `MemberId` (FK→members; NULL when a committee is the sponsor. The Rules Committee sponsors bills at the governor's request).

**journals** — one row per chamber and day, 19th legislature on: the official record of the floor.
`JournalId` · `LegislatureNumber` · `JournalChamber` · `JournalDate` · `JournalStartPage` · `JournalEndPage` · `JournalPdfUrl` · `JournalText` (long; use `VoteJournalText` or search it with a snippet). It records motions, objections, votes, committee reports and messages, not what was said in debate.

**choices** (~678k) — one row per legislator per roll call. This is the roll-call detail.
`VoteId` (FK→votes) · `MemberId` (FK→members) · `Choice`; `(VoteId, MemberId)` is the key ∈ `Y` (yea), `N` (nay), `E` (excused), `A` (absent).

**members** (~2.1k) — one row per person per legislature (their seat that term).
`MemberId` (PK, e.g. `mem_34th_H_robyn-burke-34th`) · `LegislatureNumber` · `PersonId` (FK→people) · `MemberChamber` (`H`/`S`) · `MemberDistrict` (House = number 1–40; Senate = letter A–T) · `MemberIsMajority` (bool — in the majority caucus) · `MemberParty` (`D`,`R`,`I`,`L`,`N`=nonpartisan/undeclared, NULL) · `MemberCode` (3-letter code, see below) · `MemberFormerCodes` (semicolon-separated earlier codes).

**people** (~600) — one row per real person.
`PersonId` (PK, e.g. `per_neal-foster-26th`) · full/first/last/middle/nick/suffix names.

### History

Every table also has a history version: `bills_history`, `votes_history`, `choices_history`,
`billVersions_history`, `members_history`, `people_history`, `amendments_history`, `actions_history`,
`sponsors_history`, `journals_history`. Each has the same columns plus
`ValidFrom` and `ValidTo` (dates; a version is valid from `ValidFrom` up to but not including
`ValidTo`; `ValidTo` is NULL for the current version). The plain tables are views of the current
versions. History starts on the first nightly run with the raw store (late 2026), so earlier
changes aren't recorded. What a bill looked like on a date:

```sql
SELECT * FROM bills_history
WHERE BillId = 'bil_34th_HB0016'
  AND ValidFrom <= DATE '2026-12-01' AND (ValidTo IS NULL OR ValidTo > DATE '2026-12-01');
```

### Fetch and build metadata

**fetches** — one row per legislature: when its data was last checked against akleg.gov.
`Legislature` · `FetchedAt` (timestamp of the last response that run) · `FetchDate` (the nightly
run's date). The nightly job only re-requests the current legislature and the latest with data, so
older legislatures have older dates.

**build** — one row: `BuiltAt` (timestamp) · `SnapshotDate` (the fetch date the tables are as of) ·
`Commit` (git commit of the build code, nullable).

### Join graph

```
people ─PersonId→ members ─MemberId→ choices ←VoteId─ votes ─BillId→ bills ←BillId─ billVersions
```

- Party/district/chamber live on **members** and are **per-legislature** — always join choices→members and filter/group by the member's term, not the person. Don't assume a legislator's current party/majority status held historically.
- One person can hold **two memberships in a single legislature** — `MemberId` includes the chamber precisely because members sometimes switch House↔Senate mid-term (appointed to fill a vacancy). So don't assume one row per person per legislature when someone switched chambers.

### Identifying people (important)

- **`PersonId` is the only stable key for a real person across terms — always use it, not names.** Format is `per_{name slug}-{first legislature they held office}` (e.g. `per_neal-foster-26th`). It is _not_ a per-name counter; the suffix is their first legislature. It happens to separate two people who share a name only because they first took office in different years (there are two "Neal Foster"s: `per_neal-foster-03rd` and `per_neal-foster-26th`).
- Names are unreliable for lookup: they repeat, and they change (marriage, nickname → legal name). To find someone by name, query `people`, eyeball the matches, grab the `PersonId`, then join through `members`.
- **Name changes:** the `PersonId` string is frozen at the person's _original_ name even after they change it, and `PersonFullName` may show either the old or new name depending on when the data was scraped. So a `WHERE PersonLastName = 'Frier'` can silently miss that person's earlier records. Prefer `PersonId`.

### Member codes and name changes

- `MemberCode` is a 3-letter code that is unique only _within_ one legislature. It is **not stable for a person across legislatures and not unique across them**, and it can even change mid-legislature when a member changes their name (e.g. Robyn Burke → Frier in the 34th: code went `BUR` → `FRB`). Never use `MemberCode` as a person key — use `PersonId`.
- When a code changes, `MemberCode` holds the current one and `MemberFormerCodes` holds the earlier one(s), semicolon-separated. **You normally don't need to touch these** — the pipeline already resolves every vote (cast under whichever code was current at the time) to the single correct `MemberId`, so joining `choices → members → people` counts all of a member's votes correctly across a name change automatically.

## What was this vote about?

Start here whenever you explain a vote. One query gives the question, the result, the full text of an
amendment, and the sponsor's reasons for the bill:

```sql
SELECT v.VoteTitle, v.VoteQuestion, v.VoteOutcome, v.VoteJournalText,
       a.AmendmentOfferedBy, a.AmendmentText,
       b.BillShortTitle, b.BillSponsorStatementText, j.JournalPdfUrl
FROM votes v
LEFT JOIN bills b USING (BillId)
LEFT JOIN amendments a ON a.AmendmentId = v.VoteAmendmentId
LEFT JOIN journals j ON j.JournalId = v.VoteJournalId
WHERE v.VoteId = 'vot_34th_H0201';
```

- For final passage and concurrence, also read the bill version voted on ("The text that was actually voted on", below).
- Amendments say where they change the bill ("Page 2, line 23: Delete ... Insert ..."). The page and line are of the version in line 1 of `VoteTitle`, ignoring a trailing `am`. Look them up there, and check that the words the amendment deletes are on that line:

  ```sql
  WITH l AS (
    SELECT generate_subscripts(BillVersionLineNumbers, 1) AS i, unnest(BillVersionLineNumbers) AS n,
           unnest(string_split(BillVersionFullText, chr(10))) AS line
    FROM billVersions WHERE BillVersionId = 'ver_34th_HB0016_A'),
  p AS (SELECT *, lag(n, 1, 99) OVER (ORDER BY i) AS before FROM l)
  SELECT page, n, line
  FROM (SELECT *, count(*) FILTER (WHERE n < before OR (n = before AND n > 0)) OVER (ORDER BY i) AS page FROM p)
  WHERE page = 2 AND n BETWEEN 20 AND 26 ORDER BY i;
  ```

  Budget tables that continue from the page before are usually numbered without their two lines of column headings, so add 2 to `n` there.

- In amendments, `chr(16) ... chr(17)` marks underlined words, which would be added to existing law; words in `[BRACKETED CAPITALS]` would be removed from it.
- A sponsor statement is advocacy, and is often about an earlier version. Attribute it ("the sponsor says"), and don't use it as evidence of what the final version does.
- Long budget amendments are printed elsewhere; then `AmendmentText` only says "was published in House Journal Supplement No. 5".

**Every amendment offered to a bill, and what became of it:**

```sql
SELECT AmendmentChamber, AmendmentNumber, AmendmentSubNumber, AmendmentOfferedBy, AmendmentOutcome, AmendmentText
FROM amendments WHERE BillId = 'bil_34th_HB0016' ORDER BY AmendmentDate, AmendmentId;
```

**Find amendments by what they say:**

```sql
SELECT a.AmendmentId, b.BillShortTitle, a.AmendmentOfferedBy, a.AmendmentOutcome, v.VoteId
FROM amendments a JOIN bills b USING (BillId) LEFT JOIN votes v ON v.VoteAmendmentId = a.AmendmentId
WHERE regexp_matches(a.AmendmentText, 'permanent\s+fund\s+dividend', 'i');  -- \s+ because text wraps across lines
```

## Common queries

**Find bills by subject/topic** (subjects is an array — use `list_contains` or `UNNEST`):

```sql
SELECT BillId, BillShortTitle, BillStatusDate
FROM bills
WHERE LegislatureNumber = 34 AND list_contains(BillSubjects, 'EDUCATION')
ORDER BY BillStatusDate DESC;
```

**Vote tally by party for one roll call:**

```sql
SELECT c.Choice, m.MemberParty, count(*) n
FROM choices c JOIN members m ON c.MemberId = m.MemberId
WHERE c.VoteId = 'vot_34th_H0411'
GROUP BY 1,2 ORDER BY 1,2;
```

**How a named legislator voted on final-passage votes** (career-spanning via PersonId):

```sql
SELECT v.VoteDate, b.BillNumber, b.BillShortTitle, c.Choice
FROM people p
JOIN members m  ON m.PersonId = p.PersonId
JOIN choices c  ON c.MemberId = m.MemberId
JOIN votes v    ON v.VoteId   = c.VoteId
LEFT JOIN bills b ON b.BillId  = v.BillId
WHERE p.PersonFullName = 'Neal Foster'
  AND v.VoteTitle ILIKE '%Final Passage%'
ORDER BY v.VoteDate DESC;
```

**Who voted YES on a given bill's passage:**

```sql
SELECT p.PersonFullName, m.MemberParty, m.MemberDistrict
FROM votes v
JOIN choices c ON c.VoteId = v.VoteId
JOIN members m ON m.MemberId = c.MemberId
JOIN people  p ON p.PersonId = m.PersonId
WHERE v.BillId = 'bil_34th_HB0176' AND c.Choice = 'Y'
  AND v.VoteTitle ILIKE '%Final Passage%';
```

**Search bill full text:**

```sql
SELECT bv.BillId, b.BillShortTitle, bv.BillVersionPdfUrl
FROM billVersions bv JOIN bills b ON b.BillId = bv.BillId
WHERE bv.BillVersionFullText ILIKE '%carbon%' AND b.LegislatureNumber = 34;
```

**Find contentious (close-margin) votes on a topic** — "contentious" = a roll call decided by a narrow margin. Tally each vote with `count(*) FILTER`, keep the contested ones (`n > 0`), and rank by `abs(y-n)`:

```sql
WITH tally AS (
  SELECT v.VoteId, v.BillId, v.VoteChamber, v.VoteDate,
         replace(v.VoteTitle, chr(10), ' ') AS title,
         count(*) FILTER (WHERE c.Choice='Y') AS y,
         count(*) FILTER (WHERE c.Choice='N') AS n
  FROM votes v
  JOIN choices c ON c.VoteId = v.VoteId
  JOIN bills   b ON b.BillId  = v.BillId
  WHERE b.LegislatureNumber >= 33
    AND list_has_any(b.BillSubjects, ['ENERGY','HOUSING','PERMANENT FUND','UTILITIES','WAGES','FOOD'])
  GROUP BY 1,2,3,4,5
)
SELECT VoteDate::date, BillId, VoteChamber, y, n, title
FROM tally
WHERE n > 0 AND abs(y - n) <= 5   -- tighten/loosen this to taste
ORDER BY abs(y - n), VoteDate DESC;
```

Lessons that make the results usable:

- **`list_has_any(BillSubjects, [...])` beats chained `list_contains` ORs** for matching any of several subject tags.
- **Budget/appropriation bills swamp the close-vote list and are hard to interpret.** The omnibus operating/capital budgets (e.g. `HB 39`, `HB 53`, `HB 263`, `SB 214`) carry nearly every subject tag, so their dozens of _amendment_ roll calls dominate any topic filter. For substantive, readable results, restrict to decisive votes with `VoteTitle ILIKE '%Final Passage%' OR '%Concur%' OR '%Third Reading%'`, and/or exclude the big approp bills.
- **The modern House is split ~20–20**, so a genuinely contested House vote is often a literal `20`–`20` tie — don't treat `abs(y-n)=0` as a data error.
- **Add a party breakdown to turn a close vote into accountability signal** — join `choices → members` and `GROUP BY MemberParty` (do this per-`VoteId`, and remember party is per-legislature; see the join-graph notes). Votes where a caucus splits internally, or where a member crosses party lines, are the most revealing.
- **Do background research on selected bills** - Once you have a list of contentious votes, you can look up the bill's text and subjects, and read news coverage or legislative analysis to understand the context. This helps interpret why a vote was close and what issues were at stake.

**A legislator's votes on a topic** (subject tags or title keywords, budget bills left out):

```sql
SELECT v.VoteDate, b.BillNumber, b.BillShortTitle,
       split_part(v.VoteTitle, chr(10), 1) AS version, split_part(v.VoteTitle, chr(10), 3) AS action,
       c.Choice,
       (SELECT count(*) FILTER (WHERE Choice = 'Y') || '-' || count(*) FILTER (WHERE Choice = 'N')
          FROM choices WHERE VoteId = v.VoteId) AS tally
FROM choices c
JOIN votes v USING (VoteId)
JOIN bills b USING (BillId)
WHERE c.MemberId = 'mem_34th_H_ky-holland-34th'
  AND (list_has_any(b.BillSubjects, ['OIL & GAS', 'PIPELINES'])
       OR regexp_matches(b.BillShortTitle, 'oil|gas|lng|royalt|pipeline', 'i'))
  AND b.BillShortTitle NOT LIKE 'APPROP:%'
ORDER BY v.VoteDate, v.VoteId;
```

**Missed-vote rate for a chamber:**

```sql
SELECT p.PersonFullName, m.MemberParty, count(*) AS votes,
       round(100.0 * count(*) FILTER (WHERE c.Choice IN ('E', 'A')) / count(*), 1) AS pct_missed
FROM choices c JOIN members m USING (MemberId) JOIN people p USING (PersonId)
WHERE m.LegislatureNumber = 34 AND m.MemberChamber = 'H'
GROUP BY 1, 2 ORDER BY pct_missed DESC;
```

**Votes where a member broke with their caucus** (for a minority member, use `NOT m.MemberIsMajority`):

```sql
WITH caucus AS (
  SELECT c.VoteId, count(*) FILTER (WHERE c.Choice = 'Y') AS y, count(*) FILTER (WHERE c.Choice = 'N') AS n
  FROM choices c JOIN members m USING (MemberId)
  WHERE m.LegislatureNumber = 34 AND m.MemberIsMajority
  GROUP BY 1)
SELECT v.VoteDate, b.BillNumber, b.BillShortTitle, split_part(v.VoteTitle, chr(10), 3) AS action,
       c.Choice, caucus.y || '-' || caucus.n AS caucus_vote
FROM choices c JOIN votes v USING (VoteId)
LEFT JOIN bills b USING (BillId) JOIN caucus USING (VoteId)
WHERE c.MemberId = 'mem_34th_H_ky-holland-34th' AND c.Choice IN ('Y', 'N')
  AND c.Choice <> CASE WHEN caucus.y > caucus.n THEN 'Y' WHEN caucus.n > caucus.y THEN 'N' END
ORDER BY 1;
```

**How often a member agrees with every other member**, on contested votes only (at least 5 yeas and 5 nays; unanimous votes inflate agreement):

```sql
WITH contested AS (
  SELECT c.VoteId FROM choices c JOIN votes v USING (VoteId)
  WHERE v.LegislatureNumber = 34 AND v.VoteChamber = 'H'
  GROUP BY 1
  HAVING count(*) FILTER (WHERE c.Choice = 'N') >= 5 AND count(*) FILTER (WHERE c.Choice = 'Y') >= 5),
me AS (
  SELECT VoteId, MemberId AS me_id, Choice AS my_choice FROM choices
  WHERE MemberId = 'mem_34th_H_ky-holland-34th' AND Choice IN ('Y', 'N'))
SELECT p.PersonFullName, m.MemberParty, m.MemberIsMajority, count(*) AS shared,
       round(100.0 * avg((c.Choice = me.my_choice)::int), 1) AS pct_agree
FROM me JOIN contested USING (VoteId) JOIN choices c USING (VoteId)
JOIN members m USING (MemberId) JOIN people p USING (PersonId)
WHERE c.Choice IN ('Y', 'N') AND c.MemberId <> me.me_id
GROUP BY 1, 2, 3 ORDER BY pct_agree DESC;
```

**Bill text search, one row per bill, with a snippet** (an `ILIKE` over all text takes under a second):

```sql
SELECT DISTINCT ON (bv.BillId) bv.BillId, bv.BillVersionName, b.BillShortTitle,
       substr(bv.BillVersionFullText,
              greatest(1, strpos(lower(bv.BillVersionFullText), 'carbon storage') - 80), 200) AS snippet
FROM billVersions bv JOIN bills b USING (BillId)
WHERE bv.BillVersionFullText ILIKE '%carbon storage%'
ORDER BY bv.BillId, bv.BillVersionLetter DESC;
```

Then join those `BillId`s to `votes` to see who voted on them. A bill with no roll call never reached the floor.

**The text that was actually voted on.** Match line 1 of `VoteTitle` to `BillVersionName`. Most votes match exactly; stripping a trailing floor `am…` matches nearly all the rest (about 98% of bill votes from the 26th on), and then the text is the committee version before floor amendments. Prefer the exact match when both come back:

```sql
SELECT v.VoteId, bv.BillVersionName, bv.BillVersionTitle, bv.BillVersionPdfUrl
FROM votes v JOIN billVersions bv
  ON bv.BillId = v.BillId
 AND bv.BillVersionName IN (trim(split_part(v.VoteTitle, chr(10), 1)),
                            regexp_replace(trim(split_part(v.VoteTitle, chr(10), 1)), '\s+am(\s.*|\(.*)?$', ''))
WHERE v.BillId = 'bil_34th_HB0194';
```

## Reading votes correctly

- **`VoteTitle` lines:** line 1 is the bill version voted on (e.g. `SCS HB 194(FIN) am S`), line 2 the reading, line 3 the action (`Final Passage`, `Amendment No. 3`, `Concur`, `Veto Override`, `Effective Date`…).
- **Bills change between versions.** Check what the version that was voted on said, not the bill's first version. HB 194 (34th) began as a Marathon royalty oil sale; the Senate version the House voted to concur on (version C) added an oil and gas income tax.
- **Don't guess what an amendment did** from its number: read `VoteJournalText` or `amendments.AmendmentText`. If both are NULL, look in the Journal for the vote date on akleg.gov, and say so if you couldn't. (`VoteDescription` is hand-typed and empty for nearly every vote.)
- **Final Passage is not the only vote that matters.** `Concur`, `Veto Override`, `Effective Date` and `Reconsideration` count too, and procedural moves like `Return to Rules Committee` can kill a bill. A bill can have a House vote and a Senate vote under one `BillId`; filter on `VoteChamber`.
- **Ties fail.** The House needs 21 yeas and the Senate 11, whatever the tally looks like, so 20–20 and 19–19 fail, and absences make lopsided-looking counts. Say "passed" or "failed", not just the tally.
- **Party ≠ caucus.** Since 2017 Alaska's majorities have been bipartisan coalitions. For "broke with their side", compare against the member's caucus (`MemberIsMajority`), not their party.
- **Members who served part of a session** (appointed or resigned) have fewer votes. Report rates, not counts.
- **Why members voted as they did isn't recorded.** The Journal leaves out debate; only the sponsor's reasons are here.
- **Committee votes, sponsors' names and bill status history aren't here.** Use the BASIS bill page on akleg.gov.

## Gotchas

- **Identify people by `PersonId`, never by name** — names change and repeat, and `PersonId` survives name changes (see "Identifying people" above).
- Member codes are not person keys; vote joins across a name change already resolve correctly through `choices → members` (see "Member codes and name changes").
- One person can have two `members` rows in one legislature (House↔Senate switch mid-term).
- `votes.BillId` is nullable (non-bill votes like judicial confirmations) — use `LEFT JOIN bills`.
- Subjects are arrays, not strings; `list_contains(BillSubjects, 'TAG')`, and `UNNEST` to list/count tags. Tags are uppercase (e.g. `'FISH & GAME (BOTH)'`).
- Titles hold real newlines (`\n`); match with `ILIKE '%...%'` rather than exact equality.
- Bill number prefixes are mostly `HB`/`SB`/`HJR`/`SJR`/`HCR`/`SCR`/`HR`/`SR`, but 4-letter prefixes exist too (e.g. `HSCR`, `SSCR`). Match on prefix loosely if filtering by bill type.
- `(LegislatureNumber, BillNumber)` is unique. `BillId` is built from them: `HB 16` in the 34th is `bil_34th_HB0016`. To look a bill up by its readable number, filter on `LegislatureNumber` and `BillNumber` instead of typing the ID.
- Members only reliably go back to the **10th legislature**; earlier terms (1st–9th) are hand-curated and sparser — districts are often blank, and party/other fields may be NULL.
- To confirm the current/latest legislature, `SELECT max(LegislatureNumber) FROM bills;` rather than hardcoding.
