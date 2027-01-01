// Rows of the published tables, and their column order in the CSV files.

export const COLUMNS = {
  people: [
    'PersonId',
    'PersonFullName',
    'PersonFirstName',
    'PersonLastName',
    'PersonMiddleName',
    'PersonNickName',
    'PersonSuffix',
  ],
  members: [
    'MemberId',
    'LegislatureNumber',
    'PersonId',
    'MemberChamber',
    'MemberDistrict',
    'MemberIsMajority',
    'MemberParty',
    'MemberCode',
    'MemberFormerCodes',
  ],
  bills: [
    'BillId',
    'LegislatureNumber',
    'BillNumber',
    'BillName',
    'BillShortTitle',
    'BillStatusDate',
    'BillSubjects',
    'BillVetoed',
    'BillSponsorStatementUrl',
    'BillSponsorStatementText',
  ],
  votes: [
    'VoteId',
    'BillId',
    'VoteNumber',
    'VoteDate',
    'VoteTitle',
    'LegislatureNumber',
    'VoteChamber',
    'VoteDescription',
    'VoteAmendmentNumber',
    'VoteSubAmendmentNumber',
    'VoteAmendmentId',
    'VoteQuestion',
    'VoteOutcome',
    'VoteJournalId',
    'VoteJournalText',
  ],
  choices: ['VoteId', 'MemberId', 'Choice'],
  bill_versions: [
    'BillVersionId',
    'BillId',
    'BillVersionLetter',
    'BillVersionTitle',
    'BillVersionName',
    'BillVersionIntroDate',
    'BillVersionPassedHouse',
    'BillVersionPassedSenate',
    'BillVersionWorkOrder',
    'BillVersionPdfUrl',
    'BillVersionFullText',
    'BillVersionLineNumbers',
  ],
  amendments: [
    'AmendmentId',
    'BillId',
    'LegislatureNumber',
    'AmendmentChamber',
    'AmendmentNumber',
    'AmendmentSubNumber',
    'AmendmentDate',
    'AmendmentOfferedBy',
    'AmendmentOutcome',
    'AmendmentText',
    'JournalId',
  ],
  actions: [
    'ActionId',
    'BillId',
    'LegislatureNumber',
    'ActionSequence',
    'ActionDate',
    'ActionChamber',
    'ActionCode',
    'ActionText',
    'ActionJournalPage',
  ],
  sponsors: [
    'SponsorId',
    'BillId',
    'LegislatureNumber',
    'SponsorSequence',
    'SponsorName',
    'SponsorIsPrime',
    'SponsorChamber',
    'MemberId',
  ],
  journals: [
    'JournalId',
    'LegislatureNumber',
    'JournalChamber',
    'JournalDate',
    'JournalStartPage',
    'JournalEndPage',
    'JournalPdfUrl',
    'JournalText',
  ],
} as const;

export type TableName = keyof typeof COLUMNS;

export interface PersonRow {
  /** eg 'per_robyn-burke-34th': the name first served under and the first legislature. Never changes. */
  PersonId: string;
  PersonFullName: string;
  PersonFirstName: string;
  PersonLastName: string;
  PersonMiddleName: string | null;
  PersonNickName: string | null;
  PersonSuffix: string | null;
}

export interface MemberRow {
  /** eg 'mem_34th_H_robyn-burke-34th' */
  MemberId: string;
  LegislatureNumber: number;
  PersonId: string;
  MemberChamber: 'H' | 'S';
  MemberDistrict: string | null;
  MemberIsMajority: boolean | null;
  MemberParty: string | null;
  /** The member's three-letter code in this legislature, eg 'FRB'. */
  MemberCode: string | null;
  /** Earlier codes in the same legislature, separated by ';' (eg after a name change). */
  MemberFormerCodes: string | null;
}

export interface BillRow {
  /** eg 'bil_34th_HB0016' */
  BillId: string;
  LegislatureNumber: number;
  /** eg 'HB 16' */
  BillNumber: string;
  BillName: string | null;
  BillShortTitle: string | null;
  BillStatusDate: string | null;
  BillSubjects: string[];
  BillVetoed: boolean | null;
  /** The latest sponsor statement: a PDF, or in some older bills a Word file. */
  BillSponsorStatementUrl: string | null;
  /** null when there's no statement, or it's a scan or a Word file. */
  BillSponsorStatementText: string | null;
}

export interface VoteRow {
  /** eg 'vot_34th_H0396' */
  VoteId: string;
  BillId: string | null;
  VoteNumber: number;
  VoteDate: string | null;
  VoteTitle: string | null;
  LegislatureNumber: number;
  VoteChamber: 'H' | 'S';
  VoteDescription: string;
  /** 2 for 'Amendment No. 2' and for 'Amendment No. 10 to Amendment No. 2'. */
  VoteAmendmentNumber: number | null;
  /** 10 for 'Amendment No. 10 to Amendment No. 2'; null for an amendment that isn't to another one. */
  VoteSubAmendmentNumber: number | null;
  /** eg 'amd_34th_HB0016_H002_10'. null for votes that aren't on an amendment to a bill. */
  VoteAmendmentId: string | null;
  /** From the Journal, eg 'Shall Amendment No. 1 be adopted?' */
  VoteQuestion: string | null;
  /** From the Journal, eg 'And so, Amendment No. 1 was not adopted.' */
  VoteOutcome: string | null;
  /** The Journal that prints the vote. null, like the other Journal columns, when it wasn't found there. */
  VoteJournalId: string | null;
  /** What the Journal prints about the item, from its start to the result, eg an amendment's full text. */
  VoteJournalText: string | null;
}

export interface ChoiceRow {
  VoteId: string;
  MemberId: string;
  /** 'Y' yea, 'N' nay, 'E' excused, 'A' absent. */
  Choice: string | null;
}

export interface BillVersionRow {
  /** eg 'ver_34th_HB0016_A' */
  BillVersionId: string;
  BillId: string;
  BillVersionLetter: string;
  BillVersionTitle: string;
  BillVersionName: string;
  BillVersionIntroDate: string | null;
  BillVersionPassedHouse: string | null;
  BillVersionPassedSenate: string | null;
  BillVersionWorkOrder: string;
  BillVersionPdfUrl: string | null;
  BillVersionFullText: string | null;
  /**
   * The line number printed beside each line of BillVersionFullText, starting again on each page.
   * 0 for a heading without one. Budget tables are numbered without their two lines of column headings.
   */
  BillVersionLineNumbers: number[] | null;
}

export interface AmendmentRow {
  /** eg 'amd_34th_HB0016_H011'. Same as `VoteAmendmentId`. */
  AmendmentId: string;
  BillId: string;
  LegislatureNumber: number;
  AmendmentChamber: 'H' | 'S';
  AmendmentNumber: number;
  /** 1 for 'Amendment No. 1 to Amendment No. 11'; null for an amendment that isn't to another one. */
  AmendmentSubNumber: number | null;
  /** The Journal day it was offered. */
  AmendmentDate: string;
  /** As printed, eg 'Representative Saddler'. */
  AmendmentOfferedBy: string;
  /** 'adopted', 'failed', 'withdrawn', 'tabled' or 'out of order'; null when the Journal's wording isn't clear. */
  AmendmentOutcome: string | null;
  AmendmentText: string | null;
  JournalId: string;
}

/** One step in a bill's history, as the Legislature records it. */
export interface ActionRow {
  /** eg 'act_34th_HB0016_0340' */
  ActionId: string;
  BillId: string;
  LegislatureNumber: number;
  /** The order things happened in. Has gaps. */
  ActionSequence: number;
  /** The day it was printed in the Journal; the governor's actions happen some days earlier and say so in ActionText. */
  ActionDate: string;
  ActionChamber: 'H' | 'S';
  /** The kind of action, eg '020' when a bill passes a chamber. */
  ActionCode: string;
  /** Abbreviated, eg 'STA RPT CS(STA) NEW TITLE 4DP 2DNP 1NR'. */
  ActionText: string;
  ActionJournalPage: number | null;
}

/** A legislator or committee sponsoring a bill. */
export interface SponsorRow {
  /** eg 'spo_34th_HB0016_01' */
  SponsorId: string;
  BillId: string;
  LegislatureNumber: number;
  SponsorSequence: number;
  /** eg 'Schrage', or 'Rules by Request of the Governor' */
  SponsorName: string;
  /** False for cosponsors and cross sponsors. */
  SponsorIsPrime: boolean;
  SponsorChamber: 'H' | 'S';
  /** Null for committees. */
  MemberId: string | null;
}

export interface JournalRow {
  /** eg 'jrn_34th_H_2025-04-25' */
  JournalId: string;
  LegislatureNumber: number;
  JournalChamber: 'H' | 'S';
  JournalDate: string;
  JournalStartPage: number | null;
  JournalEndPage: number | null;
  JournalPdfUrl: string | null;
  JournalText: string | null;
}
