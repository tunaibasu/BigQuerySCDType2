****  SAS Program to Read in DATA.gov FedScope Employment Cube RAW Data Sets for general public consumption;
****  Program Creates 18 temporary SAS data sets for data analysis;
****    - FACTDATA_MMMYYYY table and 17 Dimension Translations tables (DTtables);
****
****  NOTE (Jenner bundle):
****    - The original program points a %LET PATH1 at a raw-data directory and reads
****      each table with FILENAME + INFILE. To make this a self-contained, runnable
****      bundle (no external files to upload), the same INFORMAT/FORMAT/INPUT column
****      layouts below are fed from inline DATALINES sampled straight from this repo's
****      own Data/hr_data/DT*.txt files, plus 10 constructed FACTDATA rows (the raw
****      FACTDATA_MMMYYYY.txt itself isn't shipped in the repo — it's the DATA.gov
****      extract the author expected the user to supply);
****

*** Read In FACTDATA table;
DATA FACTDATA;
INFORMAT	AGYSUB		$4.;
INFORMAT	LOC			$2.;
INFORMAT	AGELVL		$1.;
INFORMAT	EDLVL		$2.;
INFORMAT	GSEGRD		$2.;
INFORMAT	LOSLVL		$1.;
INFORMAT	OCC			$4.;
INFORMAT	PATCO		$1.;
INFORMAT	PP			$2.;
INFORMAT	PPGRD		$5.;
INFORMAT	SALLVL		$1.;
INFORMAT	STEMOCC		$4.;
INFORMAT	SUPERVIS	$1.;
INFORMAT	TOA			$2.;
INFORMAT	WORKSCH		$1.;
INFORMAT	WORKSTAT	$1.;
INFORMAT	DATECODE	$6.;
INFORMAT 	EMPLOYMENT 	$1.;
INFORMAT 	SALARY 		DOLLAR8.;
INFORMAT 	LOS 		4.1;
FORMAT		AGYSUB		$4.;
FORMAT		LOC			$2.;
FORMAT		AGELVL		$1.;
FORMAT		EDLVL		$2.;
FORMAT		GSEGRD		$2.;
FORMAT		LOSLVL		$1.;
FORMAT		OCC			$4.;
FORMAT		PATCO		$1.;
FORMAT		PP			$2.;
FORMAT		PPGRD		$5.;
FORMAT		SALLVL		$1.;
FORMAT		STEMOCC		$4.;
FORMAT		SUPERVIS	$1.;
FORMAT		TOA			$2.;
FORMAT		WORKSCH		$1.;
FORMAT		WORKSTAT	$1.;
FORMAT		DATECODE	$6.;
FORMAT 	 	EMPLOYMENT 	$1.;
FORMAT   	SALARY 		DOLLAR8.;
FORMAT   	LOS 		4.1;
INFILE DATALINES dlm=',' dsd missover;
INPUT
AGYSUB
LOC
AGELVL
EDLVL
GSEGRD
LOSLVL
OCC
PATCO
PP
PPGRD
SALLVL
STEMOCC
SUPERVIS
TOA
WORKSCH
WORKSTAT
DATECODE
EMPLOYMENT
SALARY
LOS;
DATALINES;
AF02,01,C,04,05,A,0007,3,GS,GS-05,B,****,8,10,F,1,202103,1,"$42,053",1.2
AF03,02,D,07,07,B,0018,1,GS,GS-07,C,****,8,10,F,1,202103,1,"$51,442",2.4
AF06,04,E,09,09,C,0301,1,GS,GS-09,D,****,4,10,F,1,202103,1,"$61,218",4.6
AF07,05,B,04,04,A,0006,3,GS,GS-04,A,****,8,10,F,1,202103,1,"$35,912",0.8
AF09,06,F,11,11,D,0201,1,GS,GS-11,D,****,8,10,F,1,202103,1,"$71,309",6.1
AF0B,08,G,13,13,E,0343,1,GS,GS-13,E,****,2,10,F,1,202103,1,"$92,441",9.3
AF02,09,C,05,05,B,0501,1,GS,GS-05,B,****,8,15,G,1,202103,1,"$44,190",1.9
AF03,01,D,07,07,C,0801,1,GS,GS-07,C,0020,8,10,F,1,202103,1,"$56,780",3.5
AF06,02,E,09,07,D,1102,1,GS,GS-09,D,****,8,10,F,1,202103,1,"$63,500",5.2
AF07,04,H,12,12,E,2210,1,GS,GS-12,D,0022,6,10,F,1,202103,1,"$88,712",12.7
;
RUN;
** End FACTDATA table processing;

*** Read In Agency Dimension Translation Table;
DATA DTagy;
INFILE DATALINES dlm=',' dsd missover;
INPUT
AGYTYP 	: $1.
AGYTYPT : $52.
AGY 	: $2.
AGYT 	: $78.
AGYSUB 	: $4.
AGYSUBT : $114.;
DATALINES;
1,Cabinet Level Agencies,AF,AF-DEPARTMENT OF THE AIR FORCE,AF**,AF**-UNSPECIFIED
1,Cabinet Level Agencies,AF,AF-DEPARTMENT OF THE AIR FORCE,AF02,AF02-AIR FORCE INSPECTION AGENCY (FO)
1,Cabinet Level Agencies,AF,AF-DEPARTMENT OF THE AIR FORCE,AF03,AF03-AIR FORCE OPERATIONAL TEST AND EVALUATION CENTER
1,Cabinet Level Agencies,AF,AF-DEPARTMENT OF THE AIR FORCE,AF06,AF06-AIR FORCE AUDIT AGENCY
1,Cabinet Level Agencies,AF,AF-DEPARTMENT OF THE AIR FORCE,AF07,AF07-AIR FORCE OFFICE OF SPECIAL INVESTIGATIONS
1,Cabinet Level Agencies,AF,AF-DEPARTMENT OF THE AIR FORCE,AF09,AF09-AIR FORCE PERSONNEL CENTER
1,Cabinet Level Agencies,AF,AF-DEPARTMENT OF THE AIR FORCE,AF0B,AF0B-U.S. AIR FORCE ACADEMY
1,Cabinet Level Agencies,AF,AF-DEPARTMENT OF THE AIR FORCE,AF0D,AF0D-U.S. AIR FORCES, EUROPE
1,Cabinet Level Agencies,AF,AF-DEPARTMENT OF THE AIR FORCE,AF0J,AF0J-AIR EDUCATION AND TRAINING COMMAND
1,Cabinet Level Agencies,AF,AF-DEPARTMENT OF THE AIR FORCE,AF0M,AF0M-HEADQUARTERS, AIR FORCE RESERVE COMMAND
;
RUN;
** End Agency Dimension Translation Table processing;

*** Read In Location Dimension Translation Table;
DATA DTloc;
INFILE DATALINES dlm=',' dsd missover;
INPUT
LOCTYP 		: $1.
LOCTYPT 	: $17.
LOC			: $2.
LOCT		: $47.;
DATALINES;
1,United States,01,01-ALABAMA
1,United States,02,02-ALASKA
1,United States,04,04-ARIZONA
1,United States,05,05-ARKANSAS
1,United States,06,06-CALIFORNIA
1,United States,08,08-COLORADO
1,United States,09,09-CONNECTICUT
1,United States,10,10-DELAWARE
1,United States,11,11-DISTRICT OF COLUMBIA
1,United States,12,12-FLORIDA
;
RUN;
** End Location Dimension Translation Table processing;

*** Read In Age Level Dimension Translation Table;
DATA DTagelvl;
INFILE DATALINES dlm=',' dsd missover;
INPUT
AGELVL 	: $1.
AGELVLT : $12.;
DATALINES;
A,Less than 20
B,20-24
C,25-29
D,30-34
E,35-39
F,40-44
G,45-49
H,50-54
I,55-59
J,60-64
;
RUN;
** End Age Level Translation Table processing;

*** Read In Education Level Dimension Translation Table;
DATA DTedlvl;
INFILE DATALINES dlm=',' dsd missover;
INPUT
EDLVLTYP	: $2.
EDLVLTYPT 	: $27.
EDLVL		: $2.
EDLVLT		: $83.;
DATALINES;
1,BELOW HIGH SCHOOL,01,01-NO FORMAL EDUCATION OR SOME ELEMENTARY SCHOOL - DID NOT COMPLETE
1,BELOW HIGH SCHOOL,02,02-ELEMENTARY SCHOOL COMPLETED - NO HIGH SCHOOL
1,BELOW HIGH SCHOOL,03,03-SOME HIGH SCHOOL - DID NOT COMPLETE
2,HIGH SCHOOL OR EQUIVALENCY,04,04-HIGH SCHOOL GRADUATE OR CERTIFICATE OF EQUIVALENCY
3,OCCUPATIONAL PROGRAM,05,05-TERMINAL OCCUPATIONAL PROGRAM - DID NOT COMPLETE
3,OCCUPATIONAL PROGRAM,06,"06-TERMINAL OCCUPATIONAL PROGRAM - CERTIFICATE OF COMPLETION, DIPLOMA OR EQUIVALENT"
4,BETWEEN HS & BACHELORS,07,07-SOME COLLEGE - LESS THAN ONE YEAR
;
RUN;
** End Education Level Dimension Translation Table processing;

*** Read In GSEGRD Dimension Translation Table;
DATA DTgsegrd;
INFILE DATALINES dlm=',' dsd missover;
INPUT GSEGRD : $2.;
DATALINES;
**
01
02
03
04
05
06
07
08
09
;
RUN;
** End GSEGRD Dimension Translation Table processing;

*** Read In Length of Service Dimension Translation Table;
DATA DTloslvl;
INFILE DATALINES dlm=',' dsd missover;
INPUT
LOSLVL 	: $1.
LOSLVLT : $16.;
DATALINES;
A,Less than 1 year
B,1 - 2 years
C,3 - 4 years
D,5 - 9 years
;
RUN;
** End Length of Service Dimension Translation Table processing;

*** Read In Occupation Dimension Translation Table;
DATA DTocc;
INFILE DATALINES dlm=',' dsd missover;
INPUT
OCCTYP 	: $1.
OCCTYPT : $12.
OCCFAM 	: $2.
OCCFAMT : $45.
OCC 	: $4.
OCCT 	: $83.;
DATALINES;
1,White Collar,00,00xx-MISCELLANEOUS OCCUPATIONS,0006,0006-CORRECTIONAL INSTITUTION ADMINISTRATION
1,White Collar,00,00xx-MISCELLANEOUS OCCUPATIONS,0007,0007-CORRECTIONAL OFFICER
1,White Collar,00,00xx-MISCELLANEOUS OCCUPATIONS,0017,0017-EXPLOSIVES SAFETY
1,White Collar,00,00xx-MISCELLANEOUS OCCUPATIONS,0018,0018-SAFETY AND OCCUPATIONAL HEALTH MANAGEMENT
;
RUN;
** End Occupation Dimension Translation Table processing;

*** Read In PATCO Dimension Translation Table;
DATA DTpatco;
INFILE DATALINES dlm=',' dsd missover;
INPUT
PATCO 	: $1.
PATCOT 	: $18.;
DATALINES;
1,Professional
2,Administrative
3,Technical
4,Clerical
;
RUN;
** End PATCO Dimension Translation Table processing;

*** Read In SES & Senior Level Pay Plans Dimension Translation Table;
DATA DTpp;
INFILE DATALINES dlm=',' dsd missover;
INPUT
PP_AGG 		: $1.
PP_AGGT 	: $21.
PP 			: $2.
PPT			: $33.;
DATALINES;
1,SES/SL/ST (Aggregate),ES,ES-Senior Executive Service (SES)
1,SES/SL/ST (Aggregate),SL,SL-Senior Level Positions
1,SES/SL/ST (Aggregate),ST,ST-Scientific and Professional
2,All Other Pay Plans,99,All Other Pay Plans
;
RUN;
** End SES & Senior Level Pay Plans Dimension Translation Table processing;

*** Read In Pay Plan & Grade Dimension Translation Table;
DATA DTppgrd;
INFILE DATALINES dlm=',' dsd missover;
INPUT
PPTYP 		: $1.
PPTYPT 		: $57.
PPGROUP 	: $2.
PPGROUPT	: $36.
PAYPLAN 	: $2.
PAYPLANT 	: $113.
PPGRD 		: $5.;
DATALINES;
1,General Schedule and Equivalently Graded (GSEG) Pay Plans,11,Standard GSEG Pay Plans,GL,GL-GS EMPLOYEES IN GRADES 3 THROUGH 10 PAID A LAW ENFORCEMENT OFFICER SPECIAL BASE RATE,GL-**
1,General Schedule and Equivalently Graded (GSEG) Pay Plans,11,Standard GSEG Pay Plans,GL,GL-GS EMPLOYEES IN GRADES 3 THROUGH 10 PAID A LAW ENFORCEMENT OFFICER SPECIAL BASE RATE,GL-03
1,General Schedule and Equivalently Graded (GSEG) Pay Plans,11,Standard GSEG Pay Plans,GL,GL-GS EMPLOYEES IN GRADES 3 THROUGH 10 PAID A LAW ENFORCEMENT OFFICER SPECIAL BASE RATE,GL-04
1,General Schedule and Equivalently Graded (GSEG) Pay Plans,11,Standard GSEG Pay Plans,GL,GL-GS EMPLOYEES IN GRADES 3 THROUGH 10 PAID A LAW ENFORCEMENT OFFICER SPECIAL BASE RATE,GL-05
;
RUN;
** End Pay Plan & Grade Dimension Translation Table processing;

*** Read In Salary Level Dimension Translation Table;
DATA DTsallvl;
INFILE DATALINES dlm=',' dsd missover;
INPUT
SALLVL 	: $1.
SALLVLT : $19.;
DATALINES;
A,"Less than $20,000"
B,"$20,000 - $29,999"
C,"$30,000 - $39,999"
D,"$40,000 - $49,999"
;
RUN;
** End Salary Level Dimension Translation Table processing;

*** Read In STEM Occupation Dimension Translation Table;
DATA DTstemocc;
INFILE DATALINES dlm=',' dsd missover;
INPUT
STEMAGG		: $1.
STEMAGGT	: $21.
STEMTYP		: $2.
STEMTYPT	: $23.
STEMOCC		: $4.
STEMOCCT	: $65.;
DATALINES;
1,STEM OCCUPATIONS,01,SCIENCE OCCUPATIONS,0020,0020-COMMUNITY PLANNING
1,STEM OCCUPATIONS,01,SCIENCE OCCUPATIONS,0028,0028-ENVIRONMENTAL PROTECTION SPECIALIST
1,STEM OCCUPATIONS,01,SCIENCE OCCUPATIONS,0072,0072-FINGERPRINT IDENTIFICATION
1,STEM OCCUPATIONS,01,SCIENCE OCCUPATIONS,0101,0101-SOCIAL SCIENCE
;
RUN;
** End STEM Occupation Dimension Translation Table processing;

*** Read In Supervisory Status Dimension Translation Table;
DATA DTsuper;
INFILE DATALINES dlm=',' dsd missover;
INPUT
SUPERTYP	: $1.
SUPERTYPT	: $14.
SUPERVIS	: $1.
SUPERVIST	: $28.;
DATALINES;
1,Supervisor,2,2-SUPERVISOR OR MANAGER
2,Leader,6,6-LEADER
2,Leader,7,7-TEAM LEADER
3,Non-Supervisor,4,4-SUPERVISOR (CSRA)
;
RUN;
** End Supervisory Status Dimension Translation Table processing;

*** Read In Type of Appointment Dimension Translation Table;
DATA DTtoa;
INFILE DATALINES dlm=',' dsd missover;
INPUT
TOATYP 	: $1.
TOATYPT : $13.
TOA 	: $2.
TOAT 	: $50.;
DATALINES;
1,Permanent,10,10-Competitive Service - Career
1,Permanent,15,15-Competitive Service - Career-Conditional
1,Permanent,30,30-Excepted Service - Schedule A
1,Permanent,32,32-Excepted Service - Schedule B
;
RUN;
** End Type of Appointment Dimension Translation Table processing;

*** Read In Work Schedule Dimension Translation Table;
DATA DTwrksch;
INFILE DATALINES dlm=',' dsd missover;
INPUT
WSTYP 	  : $1.
WSTYPT 	  : $13.
WORKSCH   : $1.
WORKSCHT  : $36.;
DATALINES;
1,Full-time,B,B - Full-time Nonseasonal Baylor Pln
1,Full-time,F,F - Full-time Nonseasonal
1,Full-time,G,G - Full-time Seasonal
1,Full-time,H,H - Full-time On-call
;
RUN;
** End Work Schedule Dimension Translation Table processing;

*** Read In Work Status Dimension Translation Table;
DATA DTwkstat;
INFILE DATALINES dlm=',' dsd missover;
INPUT
WORKSTAT	: $1.
WORKSTATT	: $32.;
DATALINES;
1,Non-Seasonal Full Time Permanent
2,Other Employees
;
RUN;
** End Work Status Dimension Translation Table processing;

*** Read In Date Dimension Translation Table;
DATA DTdate;
INFILE DATALINES dlm=',' dsd missover;
INPUT
DATECODE	: $6.
DATECODET	: $8.;
DATALINES;
202103,MAR 2021
;
RUN;
** End Date Dimension Translation Table processing;
**** END OF PROGRAM TO READ IN DATA.gov FEDSCOPE EMPLOYMENT CUBE RAW DATA SETS, ****;
**** CREATING 17 TEMPORARY DATA SETS FOR DATA ANALYSIS ****;

*** Jenner bundle addition: summarize the loaded tables so the run produces visible output;
PROC PRINT DATA=FACTDATA(OBS=5) NOOBS;
	TITLE "FACTDATA sample rows";
RUN;

PROC FREQ DATA=FACTDATA;
	TABLES AGELVL / NOCUM;
	TITLE "FACTDATA counts by AGELVL";
RUN;

PROC PRINT DATA=DTagy NOOBS;
	TITLE "DTagy: Agency Dimension Translation Table";
RUN;
