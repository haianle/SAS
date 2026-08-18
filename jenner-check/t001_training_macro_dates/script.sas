/* Adapted from "SAS Training 1.txt" (lines 1-47 of the "GLOBAL MACRO
   DEFINITIONS" example) in this repo. The original derives a set of
   macro variables describing the month prior to a production date, in
   three different string shapes, using CALL SYMPUT + INTNX/PUT. That
   logic is reproduced here unmodified; nothing in this section touches
   external data, so no substitution was needed. */

%let proddt='01APR2019'd;

DATA _NULL_;
   CALL SYMPUT('lastmn', PUT(INTNX('month',&proddt.,-1,'E'),yymmddd10.));
   CALL SYMPUT('lastmn2',"'"||PUT(INTNX('month',&proddt.,-1,'E'),date9.)||"'d");
   CALL SYMPUT('lastmn3',PUT(INTNX('month',&proddt.,-1,'E'),yymmn6.));
   CALL SYMPUT('prod', PUT(&proddt.,yymmddn.));
run;

%put Ending month is &lastmn.;
%put Ending month as sas date literal &lastmn2.;
%put Ending incurred month is &lastmn3.;
%put Production date is &prod.;
