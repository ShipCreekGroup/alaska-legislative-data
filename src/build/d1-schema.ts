// The tables loaded into Cloudflare D1 for the MCP server (see mcp/). Shared by
// the loader (d1.ts) and the server's tool description, so the two can't drift.
// Columns match scripts/build-duckdb.sql; SQLite has fewer types, so dates are
// 'YYYY-MM-DD' text, booleans are 0/1 and BillSubjects is a JSON array.

export type D1Type = 'TEXT' | 'INTEGER' | 'DATE' | 'BOOLEAN' | 'SUBJECTS';

export interface D1Column {
  name: string;
  type: D1Type;
  notNull?: boolean;
}

export interface D1Table {
  /** The history table, eg bills_history. The view of current rows drops the suffix. */
  name: string;
  /** CSV written by `akleg build`. */
  csv: string;
  columns: D1Column[];
  /** Columns that get an index each. */
  indexes: string[];
}

const c = (name: string, type: D1Type, notNull = false): D1Column => ({ name, type, notNull });
const validity = [c('ValidFrom', 'DATE', true), c('ValidTo', 'DATE')];

export const D1_TABLES: D1Table[] = [
  {
    name: 'people_history',
    csv: 'people_history.csv',
    columns: [
      c('PersonId', 'TEXT', true),
      c('PersonFullName', 'TEXT', true),
      c('PersonFirstName', 'TEXT', true),
      c('PersonLastName', 'TEXT', true),
      c('PersonMiddleName', 'TEXT'),
      c('PersonNickName', 'TEXT'),
      c('PersonSuffix', 'TEXT'),
      ...validity,
    ],
    indexes: ['PersonId'],
  },
  {
    name: 'members_history',
    csv: 'members_history.csv',
    columns: [
      c('MemberId', 'TEXT', true),
      c('LegislatureNumber', 'INTEGER', true),
      c('PersonId', 'TEXT', true),
      c('MemberChamber', 'TEXT', true),
      c('MemberDistrict', 'TEXT'),
      c('MemberIsMajority', 'BOOLEAN'),
      c('MemberParty', 'TEXT'),
      c('MemberCode', 'TEXT'),
      c('MemberFormerCodes', 'TEXT'),
      ...validity,
    ],
    indexes: ['MemberId', 'PersonId', 'LegislatureNumber'],
  },
  {
    name: 'bills_history',
    csv: 'bills_history.csv',
    columns: [
      c('BillId', 'TEXT', true),
      c('LegislatureNumber', 'INTEGER', true),
      c('BillNumber', 'TEXT', true),
      c('BillName', 'TEXT'),
      c('BillShortTitle', 'TEXT'),
      c('BillStatusDate', 'DATE'),
      c('BillSubjects', 'SUBJECTS'),
      c('BillVetoed', 'BOOLEAN'),
      ...validity,
    ],
    indexes: ['BillId', 'LegislatureNumber'],
  },
  {
    name: 'votes_history',
    csv: 'votes_history.csv',
    columns: [
      c('VoteId', 'TEXT', true),
      c('BillId', 'TEXT'),
      c('VoteNumber', 'INTEGER', true),
      c('VoteDate', 'DATE'),
      c('VoteTitle', 'TEXT'),
      c('LegislatureNumber', 'INTEGER', true),
      c('VoteChamber', 'TEXT', true),
      c('VoteDescription', 'TEXT', true),
      c('VoteAmendmentNumber', 'INTEGER'),
      c('VoteSubAmendmentNumber', 'INTEGER'),
      c('VoteAmendmentId', 'TEXT'),
      ...validity,
    ],
    indexes: ['VoteId', 'BillId', 'LegislatureNumber', 'VoteDate'],
  },
  {
    name: 'choices_history',
    csv: 'choices_history.csv',
    columns: [c('VoteId', 'TEXT', true), c('MemberId', 'TEXT', true), c('Choice', 'TEXT'), ...validity],
    indexes: ['VoteId', 'MemberId'],
  },
  {
    name: 'billVersions_history',
    csv: 'bill_versions_history.csv',
    columns: [
      c('BillVersionId', 'TEXT', true),
      c('BillId', 'TEXT', true),
      c('BillVersionLetter', 'TEXT', true),
      c('BillVersionTitle', 'TEXT', true),
      c('BillVersionName', 'TEXT', true),
      c('BillVersionIntroDate', 'DATE', true),
      c('BillVersionPassedHouse', 'DATE'),
      c('BillVersionPassedSenate', 'DATE'),
      c('BillVersionWorkOrder', 'TEXT', true),
      c('BillVersionPdfUrl', 'TEXT', true),
      c('BillVersionFullText', 'TEXT'),
      ...validity,
    ],
    indexes: ['BillVersionId', 'BillId'],
  },
];

/** The SQLite column type each D1Type is stored as. */
export function sqliteType(t: D1Type): 'TEXT' | 'INTEGER' {
  return t === 'INTEGER' || t === 'BOOLEAN' ? 'INTEGER' : 'TEXT';
}

/** Current-rows view name for a history table: bills_history -> bills. */
export function viewName(table: D1Table): string {
  return table.name.replace(/_history$/, '');
}

/** One row per subject of each current bill. */
export const SUBJECTS_TABLE = 'billSubjects';
/** FTS5 index of current bill versions: BillVersionId (not indexed), BillVersionTitle, BillVersionFullText. */
export const FTS_TABLE = 'billVersions_fts';
