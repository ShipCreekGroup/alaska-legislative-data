-- Uploads ak_leg.duckdb to MotherDuck for the MCP server (mcp/), replacing the
-- alaska_legislature database, then checks every table's row count.
-- Run from the export directory with MOTHERDUCK_TOKEN set to a read/write token:
--   cd export && duckdb < ../scripts/motherduck-upload.sql

ATTACH 'md:';
CREATE OR REPLACE DATABASE alaska_legislature FROM 'ak_leg.duckdb';

ATTACH 'ak_leg.duckdb' AS local_copy (READ_ONLY);
WITH counts AS (
  SELECT 'people_history' AS t, (FROM local_copy.people_history SELECT count(*)) AS want, (FROM alaska_legislature.people_history SELECT count(*)) AS got
  UNION ALL SELECT 'members_history', (FROM local_copy.members_history SELECT count(*)), (FROM alaska_legislature.members_history SELECT count(*))
  UNION ALL SELECT 'bills_history', (FROM local_copy.bills_history SELECT count(*)), (FROM alaska_legislature.bills_history SELECT count(*))
  UNION ALL SELECT 'votes_history', (FROM local_copy.votes_history SELECT count(*)), (FROM alaska_legislature.votes_history SELECT count(*))
  UNION ALL SELECT 'choices_history', (FROM local_copy.choices_history SELECT count(*)), (FROM alaska_legislature.choices_history SELECT count(*))
  UNION ALL SELECT 'billVersions_history', (FROM local_copy.billVersions_history SELECT count(*)), (FROM alaska_legislature.billVersions_history SELECT count(*))
)
SELECT t, want, got, CASE WHEN want <> got THEN error(t || ': ' || got || ' rows in MotherDuck, ' || want || ' locally') END AS ok
FROM counts;

-- The server reads through a Read Scaling token, whose replicas sync about once
-- a minute; a snapshot makes the new data visible to them sooner.
CREATE SNAPSHOT OF alaska_legislature;
