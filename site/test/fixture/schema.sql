CREATE TABLE bills_history(BillId VARCHAR, LegislatureNumber INTEGER, BillNumber VARCHAR, BillName VARCHAR, BillShortTitle VARCHAR, BillStatusDate DATE, BillSubjects VARCHAR[], BillVetoed BOOLEAN, ValidFrom DATE, ValidTo DATE);;
CREATE TABLE billVersions_history(BillVersionId VARCHAR, BillId VARCHAR, BillVersionLetter VARCHAR, BillVersionTitle VARCHAR, BillVersionName VARCHAR, BillVersionIntroDate DATE, BillVersionPassedHouse DATE, BillVersionPassedSenate DATE, BillVersionWorkOrder VARCHAR, BillVersionPdfUrl VARCHAR, BillVersionFullText VARCHAR, ValidFrom DATE, ValidTo DATE);;
CREATE TABLE build(BuiltAt TIMESTAMP WITH TIME ZONE, SnapshotDate DATE, "Commit" VARCHAR);;
CREATE TABLE choices_history(VoteId VARCHAR, MemberId VARCHAR, Choice VARCHAR, ValidFrom DATE, ValidTo DATE);;
CREATE TABLE fetches(Legislature INTEGER, FetchedAt TIMESTAMP WITH TIME ZONE, FetchDate DATE);;
CREATE TABLE members_history(MemberId VARCHAR, LegislatureNumber INTEGER, PersonId VARCHAR, MemberChamber VARCHAR, MemberDistrict VARCHAR, MemberIsMajority BOOLEAN, MemberParty VARCHAR, MemberCode VARCHAR, MemberFormerCodes VARCHAR, ValidFrom DATE, ValidTo DATE);;
CREATE TABLE people_history(PersonId VARCHAR, PersonFullName VARCHAR, PersonFirstName VARCHAR, PersonLastName VARCHAR, PersonMiddleName VARCHAR, PersonNickName VARCHAR, PersonSuffix VARCHAR, ValidFrom DATE, ValidTo DATE);;
CREATE TABLE votes_history(VoteId VARCHAR, BillId VARCHAR, VoteNumber INTEGER, VoteDate DATE, VoteTitle VARCHAR, LegislatureNumber INTEGER, VoteChamber VARCHAR, VoteDescription VARCHAR, VoteAmendmentNumber INTEGER, VoteSubAmendmentNumber INTEGER, VoteAmendmentId VARCHAR, ValidFrom DATE, ValidTo DATE);;
CREATE VIEW bills AS SELECT * EXCLUDE (ValidTo, ValidFrom) FROM bills_history WHERE (ValidTo IS NULL);;
CREATE VIEW billVersions AS SELECT * EXCLUDE (ValidTo, ValidFrom) FROM billVersions_history WHERE (ValidTo IS NULL);;
CREATE VIEW choices AS SELECT * EXCLUDE (ValidTo, ValidFrom) FROM choices_history WHERE (ValidTo IS NULL);;
CREATE VIEW members AS SELECT * EXCLUDE (ValidTo, ValidFrom) FROM members_history WHERE (ValidTo IS NULL);;
CREATE VIEW people AS SELECT * EXCLUDE (ValidTo, ValidFrom) FROM people_history WHERE (ValidTo IS NULL);;
CREATE VIEW votes AS SELECT * EXCLUDE (ValidTo, ValidFrom) FROM votes_history WHERE (ValidTo IS NULL);;

