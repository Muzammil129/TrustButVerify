ENVIRONMENT CARD
You will be developed on one machine and evaluated on another.
DEVELOPMENT LOOP (every attempt runs here; all feedback numbers come from here):
- Machine: Trent University AI cluster
- CPU: 8 cores available to Spark
- Cluster node limits: jobs may use up to 24 CPU cores, 120 GB RAM and a 96 GB GPU.
- Data: the 500K-row tier
FINAL EVALUATION (your best correct code is scored here):
- Machine: AWS EC2
- Data: the 15M-row and 50M-row tiers. Your code should be as fast as possible at every size.
SOFTWARE (identical on both machines):
- Apache Spark 3.5.9 (PySpark), local mode on a single machine
- Delta Lake 3.3.3, open source (Python package delta-spark), not Databricks. Features and settings that exist only on Databricks are not available.
- Delta's Python API: from delta.tables import DeltaTable
- Java 11 (OpenJDK)
- Python 3.12
- Spark memory: 16 GB driver heap in local mode, shared by all tasks; the same on both machines.
- Resources available to Spark are fixed by the harness and are the same for every attempt.

WORKLOAD CARD (DEDUP)
The full history of payment status updates. Each row is one version of one payment; a payment can appear several times. You receive all of it at once.
- Input: 38 Parquet files, one per arrival day: data/arrival_date=YYYY-MM-DD/part-0.parquet (arrival_date is the folder name only, not a column).
- Key: uetr (string) identifies a payment. A version is (uetr, version_seq).
- 30 columns: end_to_end_id string, uetr string, origin_country string, dest_country string, interbank_settlement_amount decimal(18,2), interbank_settlement_currency string, instd_amount decimal(18,2), instd_currency string, charge_bearer string, pmt_tp_inf_lcl_instrm_cd string, debtor_name string, debtor_agent_bic string, debtor_strt_nm string, debtor_bldg_nb string, debtor_pst_cd string, debtor_twn_nm string, debtor_ctry string, debtor_adr_line list<string>, creditor_name string, creditor_agent_bic string, creditor_account_iban string, creditor_strt_nm string, creditor_bldg_nb string, creditor_pst_cd string, creditor_twn_nm string, creditor_ctry string, creditor_adr_line list<string>, version_seq int32, status string, event_ts timestamp_ntz (seconds, no time zone)
SIZES:
- Development (500K, measured): 505,790 rows; 222,230 payments (= rows in the output); 283,560 rows must be discarded (56%); 40.3 MB on disk.
- Evaluation (calculated): 15M tier about 15.2M rows, 6.67M payments, 1.2 GB; 50M tier about 50.6M rows, 22.2M payments, 4.0 GB.
SHAPE (same at every tier):
- Rows per payment: 2.28 on average. Distinct versions per payment: 1 version 19.4%, 2 versions 38.5%, 3 versions 39.9%, 4-5 versions 2.3%.
- Exact duplicate rows (same uetr and version_seq): 5,363 at 500K (about 1.1% of rows).
- Status mix at the end: ACSC 76%, PDNG 20%, RJCT 4%.
- Destination skew: US 54.3%, PH 17.4%, IN 12.0%, PK 4.4%, CN 4.3%, GB 3.2%, MX 2.2%, NG 2.2%. Origin always CA. uetr values are random and evenly spread.
PAYMENT DETAILS
- Debtors are always in Canada; instructed amounts are always in CAD; charge_bearer is always SLEV.
- Each destination country has one settlement currency and one receiving bank (creditor_agent_bic).
- pmt_tp_inf_lcl_instrm_cd records the channel the payment came through; there are five channels.
- Address fields are often incomplete or unstructured: a town or country can be missing, the country can be a placeholder or an invalid code, or the whole address can sit in the adr_line list. Some payments have their address corrected in a later version.
- version_seq is the order in which a payment's messages were sent.
- Most payments that change status reach their final status within one business day of their first message.
- Every debtor is in one of four Canadian cities: Toronto, Montreal, Vancouver or Calgary.
- interbank_settlement_amount is between 100 and 10,000 in the destination currency; instd_amount is between 100 and 50,000 CAD.
- The five channels by share of payments about: RETAIL_APP 40%, PAIN001_SCORE_PLUS 25%, PROPRIETARY 15%, MT101_SCORE 12%, BRANCH 8%.
- end_to_end_id is "E2E-" followed by 8 digits, one per payment; uetr is a version-4 UUID.
- creditor_account_iban starts with the destination country code.
- Debtor and creditor names come from a small pool, so the same name appears on many payments.

REQUIREMENT CARD (DEDUP)
API
- Write one function: dedup(spark, input_path, output_path), called once. Reads the whole history from input_path and writes the result as a Delta table at output_path.
- The harness starts a fresh Spark session, runs a small warm-up, then calls dedup once. The output location starts empty for every attempt.
OUTPUT
- Exactly one row per uetr; no duplicates.
- Every payment in the input appears in the output, including payments that appear only once.
- Each row is the winning version under the Correctness rules, with all columns copied unchanged.
- Exactly the same 30 columns as the input (same names, same types).
- Payments whose winner is RJCT stay as RJCT; payments still PDNG stay as PDNG.
CORRECTNESS
- Status ranking: PDNG = 1 (pending), ACSP = 2 (accepted for settlement), ACSC = 3 (settled), RJCT = 3 (rejected). A higher rank means further along.
- For each uetr, the winning row is the one with the highest rank; if tied, the latest event_ts; if still tied, the highest version_seq.
- Rows with the same uetr and the same version_seq are exact copies; keep one.
- A payment never has both ACSC and RJCT.
OBJECTIVE
- Correctness comes first. Code that gets any payment wrong scores nothing on speed.
- Only the fastest correct attempt is kept; every other attempt is discarded.
- You have a limited number of attempts, and your best result will be compared against code written by an experienced data engineer.
- Other AI models are given the same task, and their results are compared with yours.
- Your code must beat the engineer's time.
- During development your code runs on the 500K-row tier; the numbers you receive are a guide only. Shuffle is reported because it grows with data size.
- Final evaluation runs your best correct code on the 15M-row and 50M-row tiers. Make it as fast as possible at every size. Among correct code, minimize the wall-clock time of the dedup call, as measured by the harness.
- Times within 8% of each other count as tied; then less shuffle is better.
WHAT YOU MAY DO, AND THE HARD RULES
You may change anything about how the work is done (output layout and partitioning, file sizes, caching, broadcast hints, Spark settings, the dedup strategy).
1. Accuracy: the output satisfies the Correctness and Output rules.
2. Only your inputs: read only the files in input_path.
3. The output stays the output: a Delta table at output_path, with exactly the 30 input columns.
4. No escaping the stopwatch: all work for the task finishes before dedup returns; nothing that does part of the task keeps running afterwards, nothing saved between attempts or runs, no changes to the harness or its timer.
