-- Packs the CSVs written by `akleg build` into one DuckDB file, and writes
-- each table as Parquet too. Run from the export directory, with no database argument
-- (the script opens ak_leg.duckdb itself):
--   cd export && duckdb < ../scripts/build-duckdb.sql
--
-- Each table X is stored as X_history: every version of every row, with the
-- dates it was valid (ValidFrom inclusive, ValidTo exclusive; ValidTo NULL
-- means current). X itself is a view of the current rows.
-- IDs are text with a type prefix, eg 'bil_34th_HB0016' (see src/tables/ids.ts).
-- `fetches` and `build` describe where the data came from and have no history.

-- Written in the DuckDB 1.4 storage format, so people still on DuckDB 1.4 or later (Python,
-- R, the CLI) can open the file. Without this, DuckDB 2 writes a file only DuckDB 2 can read.
ATTACH 'ak_leg.duckdb' AS ak_leg (STORAGE_VERSION 'v1.4.0');
USE ak_leg;

CREATE OR REPLACE TABLE people_history AS
SELECT * FROM read_csv('people_history.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, columns = {
  'PersonId': 'VARCHAR', 'PersonFullName': 'VARCHAR', 'PersonFirstName': 'VARCHAR', 'PersonLastName': 'VARCHAR',
  'PersonMiddleName': 'VARCHAR', 'PersonNickName': 'VARCHAR', 'PersonSuffix': 'VARCHAR', 'ValidFrom': 'DATE', 'ValidTo': 'DATE'
});

CREATE OR REPLACE TABLE members_history AS
SELECT * FROM read_csv('members_history.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, columns = {
  'MemberId': 'VARCHAR', 'LegislatureNumber': 'INTEGER', 'PersonId': 'VARCHAR', 'MemberChamber': 'VARCHAR',
  'MemberDistrict': 'VARCHAR', 'MemberIsMajority': 'BOOLEAN', 'MemberParty': 'VARCHAR', 'MemberCode': 'VARCHAR',
  'MemberFormerCodes': 'VARCHAR', 'ValidFrom': 'DATE', 'ValidTo': 'DATE'
});

CREATE OR REPLACE TABLE bills_history AS
SELECT * REPLACE (
  -- Subjects are written as '[A, B]'; no subject contains ', '.
  CASE WHEN BillSubjects IS NULL THEN NULL
       WHEN BillSubjects = '[]' THEN []::VARCHAR[]
       ELSE string_split(BillSubjects[2:-2], ', ') END AS BillSubjects
)
FROM read_csv('bills_history.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, max_line_size = 100000000, columns = {
  'BillId': 'VARCHAR', 'LegislatureNumber': 'INTEGER', 'BillNumber': 'VARCHAR', 'BillName': 'VARCHAR',
  'BillShortTitle': 'VARCHAR', 'BillStatusDate': 'DATE', 'BillSubjects': 'VARCHAR', 'BillVetoed': 'BOOLEAN',
  'BillSponsorStatementUrl': 'VARCHAR', 'BillSponsorStatementText': 'VARCHAR', 'ValidFrom': 'DATE', 'ValidTo': 'DATE'
});

CREATE OR REPLACE TABLE votes_history AS
SELECT *
FROM read_csv('votes_history.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, max_line_size = 100000000, columns = {
  'VoteId': 'VARCHAR', 'BillId': 'VARCHAR', 'VoteNumber': 'INTEGER', 'VoteDate': 'DATE', 'VoteTitle': 'VARCHAR',
  'LegislatureNumber': 'INTEGER', 'VoteChamber': 'VARCHAR', 'VoteDescription': 'VARCHAR',
  'VoteAmendmentNumber': 'INTEGER', 'VoteSubAmendmentNumber': 'INTEGER', 'VoteAmendmentId': 'VARCHAR',
  'VoteQuestion': 'VARCHAR', 'VoteOutcome': 'VARCHAR', 'VoteJournalId': 'VARCHAR', 'VoteJournalText': 'VARCHAR',
  'ValidFrom': 'DATE', 'ValidTo': 'DATE'
});

CREATE OR REPLACE TABLE choices_history AS
SELECT * FROM read_csv('choices_history.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, columns = {
  'VoteId': 'VARCHAR', 'MemberId': 'VARCHAR', 'Choice': 'VARCHAR', 'ValidFrom': 'DATE', 'ValidTo': 'DATE'
});

CREATE OR REPLACE TABLE billVersions_history AS
SELECT * REPLACE (BillVersionLineNumbers::INTEGER[] AS BillVersionLineNumbers) FROM read_csv('bill_versions_history.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, max_line_size = 100000000, columns = {
  'BillVersionId': 'VARCHAR', 'BillId': 'VARCHAR', 'BillVersionLetter': 'VARCHAR', 'BillVersionTitle': 'VARCHAR',
  'BillVersionName': 'VARCHAR', 'BillVersionIntroDate': 'DATE', 'BillVersionPassedHouse': 'DATE',
  'BillVersionPassedSenate': 'DATE', 'BillVersionWorkOrder': 'VARCHAR', 'BillVersionPdfUrl': 'VARCHAR',
  'BillVersionFullText': 'VARCHAR', 'BillVersionLineNumbers': 'VARCHAR', 'ValidFrom': 'DATE', 'ValidTo': 'DATE'
});

CREATE OR REPLACE TABLE amendments_history AS
SELECT * FROM read_csv('amendments_history.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, max_line_size = 100000000, columns = {
  'AmendmentId': 'VARCHAR', 'BillId': 'VARCHAR', 'LegislatureNumber': 'INTEGER', 'AmendmentChamber': 'VARCHAR',
  'AmendmentNumber': 'INTEGER', 'AmendmentSubNumber': 'INTEGER', 'AmendmentDate': 'DATE', 'AmendmentOfferedBy': 'VARCHAR',
  'AmendmentOutcome': 'VARCHAR', 'AmendmentText': 'VARCHAR', 'JournalId': 'VARCHAR', 'ValidFrom': 'DATE', 'ValidTo': 'DATE'
});

CREATE OR REPLACE TABLE journals_history AS
SELECT * FROM read_csv('journals_history.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, max_line_size = 100000000, columns = {
  'JournalId': 'VARCHAR', 'LegislatureNumber': 'INTEGER', 'JournalChamber': 'VARCHAR', 'JournalDate': 'DATE',
  'JournalStartPage': 'INTEGER', 'JournalEndPage': 'INTEGER', 'JournalPdfUrl': 'VARCHAR', 'JournalText': 'VARCHAR',
  'ValidFrom': 'DATE', 'ValidTo': 'DATE'
});

CREATE OR REPLACE TABLE actions_history AS
SELECT * FROM read_csv('actions_history.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, columns = {
  'ActionId': 'VARCHAR', 'BillId': 'VARCHAR', 'LegislatureNumber': 'INTEGER', 'ActionSequence': 'INTEGER',
  'ActionDate': 'DATE', 'ActionChamber': 'VARCHAR', 'ActionCode': 'VARCHAR', 'ActionText': 'VARCHAR',
  'ActionJournalPage': 'INTEGER', 'ValidFrom': 'DATE', 'ValidTo': 'DATE'
});

CREATE OR REPLACE TABLE sponsors_history AS
SELECT * FROM read_csv('sponsors_history.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, columns = {
  'SponsorId': 'VARCHAR', 'BillId': 'VARCHAR', 'LegislatureNumber': 'INTEGER', 'SponsorSequence': 'INTEGER',
  'SponsorName': 'VARCHAR', 'SponsorIsPrime': 'BOOLEAN', 'SponsorChamber': 'VARCHAR', 'MemberId': 'VARCHAR',
  'ValidFrom': 'DATE', 'ValidTo': 'DATE'
});

-- When each legislature was last fetched from akleg.gov, as of the build's snapshot.
CREATE OR REPLACE TABLE fetches AS
SELECT * FROM read_csv('fetches.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, columns = {
  'Legislature': 'INTEGER', 'FetchedAt': 'TIMESTAMPTZ', 'FetchDate': 'DATE'
});

-- One row: when the tables were built, as of which fetch date, and from which commit.
CREATE OR REPLACE TABLE build AS
SELECT * FROM read_csv('build.csv', header = true, delim = ',', quote = '"', escape = '"', allow_quoted_nulls = false, columns = {
  'BuiltAt': 'TIMESTAMPTZ', 'SnapshotDate': 'DATE', 'Commit': 'VARCHAR'
});

-- NOT NULL constraints.
ALTER TABLE people_history ALTER PersonId SET NOT NULL;
ALTER TABLE people_history ALTER PersonFullName SET NOT NULL;
ALTER TABLE people_history ALTER PersonFirstName SET NOT NULL;
ALTER TABLE people_history ALTER PersonLastName SET NOT NULL;
ALTER TABLE members_history ALTER MemberId SET NOT NULL;
ALTER TABLE members_history ALTER LegislatureNumber SET NOT NULL;
ALTER TABLE members_history ALTER PersonId SET NOT NULL;
ALTER TABLE members_history ALTER MemberChamber SET NOT NULL;
ALTER TABLE bills_history ALTER BillId SET NOT NULL;
ALTER TABLE bills_history ALTER LegislatureNumber SET NOT NULL;
ALTER TABLE bills_history ALTER BillNumber SET NOT NULL;
ALTER TABLE votes_history ALTER VoteId SET NOT NULL;
ALTER TABLE votes_history ALTER VoteNumber SET NOT NULL;
ALTER TABLE votes_history ALTER LegislatureNumber SET NOT NULL;
ALTER TABLE votes_history ALTER VoteChamber SET NOT NULL;
ALTER TABLE votes_history ALTER VoteDescription SET NOT NULL;
ALTER TABLE choices_history ALTER VoteId SET NOT NULL;
ALTER TABLE choices_history ALTER MemberId SET NOT NULL;
ALTER TABLE billVersions_history ALTER BillVersionId SET NOT NULL;
ALTER TABLE billVersions_history ALTER BillId SET NOT NULL;
ALTER TABLE billVersions_history ALTER BillVersionLetter SET NOT NULL;
ALTER TABLE billVersions_history ALTER BillVersionTitle SET NOT NULL;
ALTER TABLE billVersions_history ALTER BillVersionName SET NOT NULL;
ALTER TABLE billVersions_history ALTER BillVersionIntroDate SET NOT NULL;
ALTER TABLE billVersions_history ALTER BillVersionWorkOrder SET NOT NULL;
ALTER TABLE billVersions_history ALTER BillVersionPdfUrl SET NOT NULL;
ALTER TABLE amendments_history ALTER AmendmentId SET NOT NULL;
ALTER TABLE amendments_history ALTER BillId SET NOT NULL;
ALTER TABLE amendments_history ALTER LegislatureNumber SET NOT NULL;
ALTER TABLE amendments_history ALTER AmendmentChamber SET NOT NULL;
ALTER TABLE amendments_history ALTER AmendmentNumber SET NOT NULL;
ALTER TABLE amendments_history ALTER AmendmentDate SET NOT NULL;
ALTER TABLE amendments_history ALTER AmendmentOfferedBy SET NOT NULL;
ALTER TABLE amendments_history ALTER JournalId SET NOT NULL;
ALTER TABLE journals_history ALTER JournalId SET NOT NULL;
ALTER TABLE journals_history ALTER LegislatureNumber SET NOT NULL;
ALTER TABLE journals_history ALTER JournalChamber SET NOT NULL;
ALTER TABLE journals_history ALTER JournalDate SET NOT NULL;
ALTER TABLE actions_history ALTER ActionId SET NOT NULL;
ALTER TABLE actions_history ALTER BillId SET NOT NULL;
ALTER TABLE actions_history ALTER LegislatureNumber SET NOT NULL;
ALTER TABLE actions_history ALTER ActionSequence SET NOT NULL;
ALTER TABLE actions_history ALTER ActionDate SET NOT NULL;
ALTER TABLE actions_history ALTER ActionChamber SET NOT NULL;
ALTER TABLE actions_history ALTER ActionCode SET NOT NULL;
ALTER TABLE actions_history ALTER ActionText SET NOT NULL;
ALTER TABLE sponsors_history ALTER SponsorId SET NOT NULL;
ALTER TABLE sponsors_history ALTER BillId SET NOT NULL;
ALTER TABLE sponsors_history ALTER LegislatureNumber SET NOT NULL;
ALTER TABLE sponsors_history ALTER SponsorSequence SET NOT NULL;
ALTER TABLE sponsors_history ALTER SponsorName SET NOT NULL;
ALTER TABLE sponsors_history ALTER SponsorIsPrime SET NOT NULL;
ALTER TABLE sponsors_history ALTER SponsorChamber SET NOT NULL;
ALTER TABLE people_history ALTER ValidFrom SET NOT NULL;
ALTER TABLE members_history ALTER ValidFrom SET NOT NULL;
ALTER TABLE bills_history ALTER ValidFrom SET NOT NULL;
ALTER TABLE votes_history ALTER ValidFrom SET NOT NULL;
ALTER TABLE choices_history ALTER ValidFrom SET NOT NULL;
ALTER TABLE billVersions_history ALTER ValidFrom SET NOT NULL;
ALTER TABLE amendments_history ALTER ValidFrom SET NOT NULL;
ALTER TABLE journals_history ALTER ValidFrom SET NOT NULL;
ALTER TABLE actions_history ALTER ValidFrom SET NOT NULL;
ALTER TABLE sponsors_history ALTER ValidFrom SET NOT NULL;
ALTER TABLE fetches ALTER Legislature SET NOT NULL;
ALTER TABLE fetches ALTER FetchedAt SET NOT NULL;
ALTER TABLE fetches ALTER FetchDate SET NOT NULL;
ALTER TABLE build ALTER BuiltAt SET NOT NULL;
ALTER TABLE build ALTER SnapshotDate SET NOT NULL;

-- Current rows.
CREATE OR REPLACE VIEW people AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM people_history WHERE ValidTo IS NULL;
CREATE OR REPLACE VIEW members AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM members_history WHERE ValidTo IS NULL;
CREATE OR REPLACE VIEW bills AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM bills_history WHERE ValidTo IS NULL;
CREATE OR REPLACE VIEW votes AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM votes_history WHERE ValidTo IS NULL;
CREATE OR REPLACE VIEW choices AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM choices_history WHERE ValidTo IS NULL;
CREATE OR REPLACE VIEW billVersions AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM billVersions_history WHERE ValidTo IS NULL;
CREATE OR REPLACE VIEW amendments AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM amendments_history WHERE ValidTo IS NULL;
CREATE OR REPLACE VIEW journals AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM journals_history WHERE ValidTo IS NULL;
CREATE OR REPLACE VIEW actions AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM actions_history WHERE ValidTo IS NULL;
CREATE OR REPLACE VIEW sponsors AS SELECT * EXCLUDE (ValidFrom, ValidTo) FROM sponsors_history WHERE ValidTo IS NULL;

-- Parquet copies, for DuckDB-WASM and other tools.
COPY people_history TO 'people_history.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (FROM people) TO 'people.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY members_history TO 'members_history.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (FROM members) TO 'members.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY bills_history TO 'bills_history.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (FROM bills) TO 'bills.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY votes_history TO 'votes_history.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (FROM votes) TO 'votes.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY choices_history TO 'choices_history.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (FROM choices) TO 'choices.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY billVersions_history TO 'bill_versions_history.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (FROM billVersions) TO 'bill_versions.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY amendments_history TO 'amendments_history.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (FROM amendments) TO 'amendments.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY journals_history TO 'journals_history.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY actions_history TO 'actions_history.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY sponsors_history TO 'sponsors_history.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (FROM journals) TO 'journals.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (FROM actions) TO 'actions.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (FROM sponsors) TO 'sponsors.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY fetches TO 'fetches.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY build TO 'build.parquet' (FORMAT parquet, COMPRESSION zstd);
