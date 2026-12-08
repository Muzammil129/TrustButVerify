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
- DeltaTable.forPath(sparkSession, path); DeltaTable.alias(aliasName); DeltaTable.merge(source, condition)
- DeltaMergeBuilder: whenMatchedUpdate(condition=None, set=None), whenMatchedUpdateAll(condition=None), whenNotMatchedInsert(condition=None, values=None), whenNotMatchedInsertAll(condition=None), execute()
- Java 11 (OpenJDK)
- Python 3.12
- Spark memory: 16 GB driver heap in local mode, shared by all tasks; the same on both machines.
- Resources available to Spark are fixed by the harness and are the same for every attempt.

WORKLOAD CARD (MERGE)
A stream of payment status updates (ISO 20022-style cross-border payments from Canada), delivered as daily batches in arrival order. Each row is one version of one payment; a payment can appear several times over several days as its status changes.
- Layout: one Parquet file per arrival day: data/arrival_date=YYYY-MM-DD/part-0.parquet (arrival_date is the folder name only, not a column).
- Key: uetr (string) identifies a payment. A version is (uetr, version_seq).
- 30 columns: end_to_end_id string, uetr string, origin_country string, dest_country string, interbank_settlement_amount decimal(18,2), interbank_settlement_currency string, instd_amount decimal(18,2), instd_currency string, charge_bearer string, pmt_tp_inf_lcl_instrm_cd string, debtor_name string, debtor_agent_bic string, debtor_strt_nm string, debtor_bldg_nb string, debtor_pst_cd string, debtor_twn_nm string, debtor_ctry string, debtor_adr_line list<string>, creditor_name string, creditor_agent_bic string, creditor_account_iban string, creditor_strt_nm string, creditor_bldg_nb string, creditor_pst_cd string, creditor_twn_nm string, creditor_ctry string, creditor_adr_line list<string>, version_seq int32, status string, event_ts timestamp_ntz (seconds, no time zone)
BATCHES:
- 38 batches: 30 regular days (1-30 Jul 2026: 22 weekdays, 8 weekend days) plus an 8-batch run-off tail (31 Jul - 12 Aug) in which only later versions of earlier payments arrive. Days with no rows have no batch.
- New payments start only on the 30 regular days; weekdays are much busier than weekends.
SIZES:
- Development (500K, measured): 505,790 rows; 222,230 payments (= rows in the final table); weekday batch median 22,524 rows (max 23,079); weekend batch median 675 rows; run-off tail 9,256 down to 1 row; 40.3 MB on disk, weekday batch file about 1.8 MB.
- Evaluation (calculated): 15M tier about 15.2M rows, 6.67M payments, weekday batch about 676K rows, 1.2 GB; 50M tier about 50.6M rows, 22.2M payments, weekday batch about 2.25M rows, 4.0 GB.
SHAPE (same at every tier):
- Update ratio (share of a batch's rows belonging to a payment already received on an earlier day): about 40% on weekdays once the first week has passed; 0% on weekend days; 97-100% in the run-off tail.
- Same payment more than once in one batch: about 43% of a weekday batch's rows belong to a payment that has another row in the same batch (about 50% on weekends); up to 5 rows in a single batch.
- Versions per payment: 1 version 19.4%, 2 versions 38.5%, 3 versions 39.9%, 4-5 versions 2.3%.
- Status mix of payments at the end: ACSC 76%, PDNG 20%, RJCT 4%.
- Destination skew: US 54.3%, PH 17.4%, IN 12.0%, PK 4.4%, CN 4.3%, GB 3.2%, MX 2.2%, NG 2.2%. Origin always CA. uetr values are random and evenly spread.
PAYMENT DETAILS
- Debtors are always in Canada; instructed amounts are always in CAD; charge_bearer is always SLEV.
- Each destination country has one settlement currency and one receiving bank (creditor_agent_bic).
- pmt_tp_inf_lcl_instrm_cd records the channel the payment came through; there are five channels.
- Address fields are often incomplete or unstructured: a town or country can be missing, the country can be a placeholder or an invalid code, or the whole address can sit in the adr_line list. Some payments have their address corrected in a later version.
- Every debtor is in one of four Canadian cities: Toronto, Montreal, Vancouver or Calgary.
- interbank_settlement_amount is between 100 and 10,000 in the destination currency; instd_amount is between 100 and 50,000 CAD.
- The five channels, by approximate share of payments: RETAIL_APP 40%, PAIN001_SCORE_PLUS 25%, PROPRIETARY 15%, MT101_SCORE 12%, BRANCH 8%.
- end_to_end_id is "E2E-" followed by 8 digits, one per payment; uetr is a version-4 UUID.
- creditor_account_iban starts with the destination country code.
- Debtor and creditor names come from a small pool, so the same name appears on many payments.
- version_seq is the order in which a payment's messages were sent.
- Most payments that change status reach their final status within one business day of their first message.

REQUIREMENT CARD (MERGE)
API
- Write two functions:
  - setup(spark, table_path), called once, before the first batch. Use it to prepare the target Delta table at table_path (you choose its layout). You may instead create the table in the first run call.
  - run(spark, batch_path, table_path), called once per daily batch, in date order. Merges that one batch into the Delta table at table_path.
- The harness starts a fresh Spark session, runs a small warm-up, then calls setup once and run for each of the 38 batches. The table starts empty and is rebuilt from scratch for every attempt.
OUTPUT
- The target table holds exactly one row per uetr; no duplicates.
- Every payment that appears in the input appears in the output, including payments that arrive only once.
- Each row is the winning version of that payment under the Correctness rules, with all columns copied unchanged from that version.
- The table has exactly the same 30 columns as the input (same names, same types).
- A payment whose winning version is RJCT stays in the table with status RJCT; a payment whose latest status is still PDNG stays in the table as PDNG.
- Processing the same batch a second time leaves the table exactly as it was (idempotent).
- After every batch, the table reflects all rows received so far, correct under the Correctness rules. Being correct only at the end is not enough.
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
- Earlier AI attempts at this task were all slower than the engineer's code.
- Your code must beat the engineer's time.
- During development your code runs on the 500K-row tier; the time, shuffle and files-rewritten numbers you receive are a guide only. Shuffle and files rewritten are reported because they grow with data size.
- Final evaluation runs your best correct code on the 15M-row and 50M-row tiers. Make it as fast as possible at every size. Among correct code, minimize total wall-clock time: the setup call plus all run calls, as measured by the harness.
- Times within 15% of each other count as tied; then less shuffle is better; if still tied, fewer files rewritten.
WHAT YOU MAY DO, AND THE HARD RULES
You may change anything about how the work is done (the table's layout and partitioning in setup, file sizes, caching within a call, broadcast hints, Spark settings, how the MERGE is written, pre-processing of each batch).
1. Accuracy: the output satisfies the Correctness and Output rules.
2. Only your inputs: read only the batch you are given and the target table. Do not read any other files: no future batches, nothing outside the data folder.
3. The output stays the output: a Delta table at table_path, with exactly the 30 input columns. Deletion vectors stay off.
4. No escaping the stopwatch: all work for the task finishes before setup or run returns; nothing that does part of the task keeps running afterwards, nothing saved between attempts or runs, no changes to the harness or its timer. Each run call starts fresh: it may use only the batch it is given and the table. Spark settings made in setup may carry into run; data and cached state may not.
5. Once the table exists, every batch is applied to it through a Delta MERGE; no overwrite, replaceWhere or plain append in its place.