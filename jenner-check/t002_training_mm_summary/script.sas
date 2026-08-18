/* Adapted from "Duncan's Training.sas" in this repo (lines 53-123: the
   mm_16 / mm_17 / all_mm build, the incurred_month*rafs_mm PROC FREQ, the
   PROC SUMMARY by incurred_month/engaged_status, the "first engaged year"
   PROC SQL, and the final vintage-level PROC SUMMARY).

   Substitution applied: the two `set out.hnor_YYYY_mm_final (keep=...)`
   reads (an external member-months libname this repo doesn't ship) are
   replaced with small inline DATALINES blocks carrying the same kept
   columns (member_id, incurred_month, mm, rafs, engaged_status, rafs_mm,
   partc_revenue, final_landmark_cohort) with fabricated, non-identifying
   values -- all synthetic, matching only the schema shape. Every WHERE,
   FORMAT, MERGE, and PROC step below is the author's own logic,
   unmodified. */

data mm_16_raw;
   length member_id $20. incurred_month $12. engaged_status $1. final_landmark_cohort $1.;
   input member_id $ incurred_month $ mm rafs engaged_status $ rafs_mm partc_revenue final_landmark_cohort $;
   datalines;
M0001 201601 1 0.85 Y 1 120.50 Y
M0002 201601 1 1.05 N 0 0.00 Y
M0003 201602 1 0.62 Y 1 95.25 Y
M0004 201602 1 1.40 Y 1 200.00 Y
M0005 201603 1 0.77 N 0 0.00 Y
M0006 201603 1 0.90 Y 1 110.10 N
M0007 201604 1 1.15 Y 1 150.00 Y
M0008 201604 1 0.55 N 0 0.00 Y
;
run;

data mm_17_raw;
   length member_id $20. incurred_month $12. engaged_status $1. final_landmark_cohort $1.;
   input member_id $ incurred_month $ mm rafs engaged_status $ rafs_mm partc_revenue final_landmark_cohort $;
   datalines;
M0001 201701 1 0.88 Y 1 125.00 Y
M0002 201701 1 1.10 Y 1 140.00 Y
M0003 201702 1 0.65 Y 1 98.00 N
M0004 201702 1 1.35 N 0 0.00 Y
M0009 201703 1 0.50 Y 1 80.00 Y
M0010 201703 1 1.20 N 0 0.00 Y
;
run;

/* Mirrors the original's `set out.hnor_YYYY_mm_final (keep=...); where
   final_landmark_cohort='Y';` -- a WHERE on a SET-sourced step -- now that
   the raw rows come from a genuine SET source rather than raw INPUT. */
data mm_16;
    set mm_16_raw (keep=member_id incurred_month mm rafs engaged_status rafs_mm partc_revenue final_landmark_cohort);
     where final_landmark_cohort='Y';
     healthplan_id_ref=3;
run;

data mm_17;
    set mm_17_raw (keep=member_id incurred_month mm rafs engaged_status rafs_mm partc_revenue final_landmark_cohort);
     where final_landmark_cohort='Y';
     healthplan_id_ref=3;
run;

/* First dataset controls variable lengths and formats.  To force put a format statement before the set statement */

data all_mm;
    format member_id $20. incurred_month $12.;
    set mm_16 mm_17;
run;

proc freq data=all_mm;
tables incurred_month*rafs_mm / missing;
run;

proc summary data=all_mm nway missing;
class incurred_month engaged_status;
var mm rafs_mm rafs;
output out=rafs_sum (drop=_TYPE_ _FREQ_) sum=;
run;

proc sql;
   create table min_engaged
      as select member_id, min(substr(incurred_month,1,4)) as engagement_vintage from all_mm
          where engaged_status='Y'
      group by member_id
      order by member_id;
quit;

proc sort data=all_mm;
by member_id;

data all_mm;
   merge all_mm (in=a) min_engaged;
   by member_id;
   if a=1;

   year=substr(incurred_month,1,4);
run;

proc summary data=all_mm nway missing;
where engaged_status='Y';
class incurred_month engaged_status engagement_vintage;
id year;
var mm rafs_mm rafs;
output out=engaged_rafs_vintage (drop=_TYPE_ _FREQ_) sum=;
run;

proc print data=engaged_rafs_vintage;
run;
