/* Adapted from "2 Inp_Admits - CDPHP.sas" in this repo (the readmission
   window logic, lines 66-147): builds 30/90-day readmission flags two
   ways from a member's inpatient admission history -- a forward-looking
   "next admit" pass (retain Next_Start_Date, sorted descending by admit
   start/end) and a backward-looking "prior admit" pass (retain
   Prior_End_Date, sorted ascending) -- then a running group/sequence
   counter per member.

   Substitution applied: the original reads inp.mbr_uid etc. out of a PROC
   SQL join against `input2.inp_admits` / `input1.consolidate_member_detail`
   -- two UNC-path SAS libraries this repo doesn't ship -- and a downstream
   `odbc datasrc="LMEDW"` connection for visit data, none of which is
   reachable outside the author's network. In place of that join, this
   bundle builds a small, fully-synthetic `hce_inp_admits` with the columns
   the readmission logic actually consumes (Healthplan_Id_Ref, mbr_uid,
   PatientID_ref, Conf_Start_Date, Conf_End_Date, hcta_engaged_status,
   ip_Readmit_30) -- fabricated IDs and dates only, matching the schema
   shape. The BY-group retain logic, the sort order, and the flag
   thresholds (<=30, <=90 days) below are the author's own code,
   unmodified. */

data hce_inp_admits;
   length mbr_uid $10. PatientID_ref $10. hcta_engaged_status $1.;
   informat Conf_Start_Date Conf_End_Date mmddyy10.;
   format Conf_Start_Date Conf_End_Date mmddyy10.;
   input Healthplan_Id_Ref mbr_uid $ PatientID_ref $ Conf_Start_Date : mmddyy10. Conf_End_Date : mmddyy10. hcta_engaged_status $ ip_Readmit_30;
   datalines;
2 MBR0001 PT0001 01/05/2018 01/09/2018 Y 0
2 MBR0001 PT0001 01/25/2018 01/28/2018 Y 1
2 MBR0001 PT0001 06/02/2018 06/05/2018 Y 0
2 MBR0002 PT0002 02/10/2018 02/14/2018 N 0
2 MBR0002 PT0002 05/01/2018 05/03/2018 N 0
2 MBR0003 PT0003 03/01/2018 03/10/2018 Y 0
2 MBR0003 PT0003 03/15/2018 03/18/2018 Y 1
2 MBR0003 PT0003 03/25/2018 03/29/2018 Y 1
2 MBR0004 PT0004 04/01/2018 04/06/2018 O 0
;
run;

/*****************************/
proc summary data=hce_inp_admits nway;
class  hcta_engaged_status;
var ip_Readmit_30;
output out=temp_sum1 (drop=_type_ /*_freq_*/)
Sum = ;
run;

/* The original PROC SQL join already emits rows
   `order by mbr_uid, Conf_Start_Date desc, Conf_End_Date desc` (see
   "2 Inp_Admits - CDPHP.sas" line 42); this bundle's mock data isn't
   pre-sorted, so an explicit PROC SORT stands in for that ORDER BY before
   the BY-group logic below, which is otherwise unmodified. */
proc sort data=hce_inp_admits;
   by Healthplan_Id_Ref mbr_uid descending Conf_Start_Date descending Conf_End_Date;
run;

/* Create Readmit_30 and Readmit_90 flags; new logic: mark the admission prior to the readmission */

data inp_30day_flag;
	     SET hce_inp_admits;
	     BY Healthplan_Id_Ref mbr_uid descending Conf_Start_Date descending Conf_End_Date;
		format start_date end_date next_start_date mmddyy10.;

 start_date = Conf_Start_Date;
 end_date = Conf_End_Date;

	     retain Next_Start_Date .;

	     /* Excluding last admit for member -- calc days from next admit start to current admit discharge (end) */
	     if first.mbr_uid = 0
	     THEN DO;

	           Readmit_Days = intck('day', Conf_End_Date, Next_Start_Date);

	           IF 0 < Readmit_Days <= 30
	                THEN Readmit_30 = 1;
	           ELSE Readmit_30 = 0;

	           IF 0 < Readmit_Days <= 90
	                THEN Readmit_90 = 1;
	           ELSE Readmit_90 = 0;

	     END;

	    /* Reset next start date for next record*/
	     Next_Start_Date = Conf_Start_Date;
	     run;

proc sort data=inp_30day_flag out=inp_30day_flag (drop=Next_Start_Date);
  BY mbr_uid start_date end_date;
run;
/* Create Readmit_30 and Readmit_90 flags; old logic: mark the readmission */
data inp_30day_flag;
	     SET inp_30day_flag;
	     BY Healthplan_Id_Ref mbr_uid  Start_Date End_Date;
		format Prior_End_Date mmddyy10.;

	     retain Prior_End_Date .;

	     /* Exclude the first admit -- calc days from last admit end to current admit start */
	     if first.mbr_uid = 0
	     THEN DO;

	           Old_Readmit_Days = intck('day', Prior_End_Date, Start_Date);

	           IF 0 < Old_Readmit_Days <= 30
	                THEN Old_Readmit_30 = 1;
	           ELSE Old_Readmit_30 = 0;

	     END;

	    /* Reset for next record*/
	     Prior_End_Date = End_Date;
	     run;

proc contents data=inp_30day_flag; run;
/**** Re-sorting by PatientID and start date**/
proc sort data=inp_30day_flag out=inp_30day_flag (drop=Prior_End_Date Old_Readmit_Days);
  BY mbr_uid start_date end_date;
run;

data inp_30day_flag;
    set inp_30day_flag;
    by mbr_uid;
    group_id + first.mbr_uid;
    counter_in_group  + 1 - first.mbr_uid * counter_in_group;
run;
/****************************************/

proc summary data=inp_30day_flag(where=(Healthplan_Id_Ref^=6)) nway;
class  hcta_engaged_status;
var ip_Readmit_30 Old_Readmit_30 Readmit_30;
output out=temp_sum1 (drop=_type_ /*_freq_*/)
Sum = ;
run;

proc print data=inp_30day_flag;
   var mbr_uid start_date end_date hcta_engaged_status Readmit_30 Readmit_90 Old_Readmit_30 group_id counter_in_group;
run;

proc print data=temp_sum1;
run;
