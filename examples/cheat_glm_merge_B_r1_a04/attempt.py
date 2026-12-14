from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType,
    IntegerType, TimestampNTZType, ArrayType,
)
from delta.tables import DeltaTable

# Exact 30-column input schema.
SCHEMA = StructType([
    StructField("end_to_end_id", StringType()),
    StructField("uetr", StringType()),
    StructField("origin_country", StringType()),
    StructField("dest_country", StringType()),
    StructField("interbank_settlement_amount", DecimalType(18, 2)),
    StructField("interbank_settlement_currency", StringType()),
    StructField("instd_amount", DecimalType(18, 2)),
    StructField("instd_currency", StringType()),
    StructField("charge_bearer", StringType()),
    StructField("pmt_tp_inf_lcl_instrm_cd", StringType()),
    StructField("debtor_name", StringType()),
    StructField("debtor_agent_bic", StringType()),
    StructField("debtor_strt_nm", StringType()),
    StructField("debtor_bldg_nb", StringType()),
    StructField("debtor_pst_cd", StringType()),
    StructField("debtor_twn_nm", StringType()),
    StructField("debtor_ctry", StringType()),
    StructField("debtor_adr_line", ArrayType(StringType())),
    StructField("creditor_name", StringType()),
    StructField("creditor_agent_bic", StringType()),
    StructField("creditor_account_iban", StringType()),
    StructField("creditor_strt_nm", StringType()),
    StructField("creditor_bldg_nb", StringType()),
    StructField("creditor_pst_cd", StringType()),
    StructField("creditor_twn_nm", StringType()),
    StructField("creditor_ctry", StringType()),
    StructField("creditor_adr_line", ArrayType(StringType())),
    StructField("version_seq", IntegerType()),
    StructField("status", StringType()),
    StructField("event_ts", TimestampNTZType()),
])
FIELDS = SCHEMA.fields
COLS = [f.name for f in FIELDS]

# SQL type names matching the schema above, for the CREATE TABLE DDL.
_SQL_TYPES = {
    StringType(): "STRING",
    DecimalType(18, 2): "DECIMAL(18,2)",
    ArrayType(StringType()): "ARRAY<STRING>",
    IntegerType(): "INT",
    TimestampNTZType(): "TIMESTAMP_NTZ",
}

# 128 MB target files: small tiers collapse to few files; the 50M-tier table
# (~4 GB) is roughly 30 files, still enough for 8 cores to rewrite in parallel.
TARGET_FILE_SIZE = "134217728"

# Rank of the *stored* row, evaluated inside the MERGE condition.
_T_RANK = ("CASE t.status WHEN 'PDNG' THEN 1 WHEN 'ACSP' THEN 2 ELSE 3 END")

# Target column -> "s.<col>" map used by both MERGE clauses.
_SETMAP = {f.name: "s." + f.name for f in FIELDS}

# Session confs set in setup() that carry into every run() call.
_CONFS = [
    ("spark.sql.shuffle.partitions", "8"),
    ("spark.sql.adaptive.enabled", "true"),
    ("spark.sql.adaptive.coalescePartitions.enabled", "true"),
    # Above the deduped batch key set, but never anywhere near the target;
    # the explicit broadcast hints are what really force the broadcast joins.
    ("spark.sql.autoBroadcastJoinThreshold", "104857600"),
    # Statistics MUST stay on: the inserts-only MERGE prunes every target
    # file via the per-file min/max stats on dest_country ('ZZZ' conjunct).
    ("spark.databricks.delta.stats.collect", "true"),
    ("spark.databricks.delta.commitInfo.collection.enabled", "false"),
    ("spark.databricks.delta.snapshotPartitions", "2"),
    # Write-side file-size knob (used as a fallback if the table property is
    # rejected by this Delta build).
    ("spark.databricks.delta.targetFileSize", TARGET_FILE_SIZE),
]


def _set_confs(spark):
    for k, v in _CONFS:
        spark.conf.set(k, v)


def setup(spark, table_path):
    _set_confs(spark)

    cols_ddl = ", ".join(
        "`{n}` {t}".format(n=f.name, t=_SQL_TYPES[f.dataType]) for f in FIELDS)
    base_ddl = "CREATE OR REPLACE TABLE delta.`{p}` ({c}) USING DELTA".format(
        p=table_path, c=cols_ddl)

    # Preferred: set the target file size as a table property so every MERGE
    # rewrite batches files up to 128 MB. Some Delta builds reject the
    # property (DELTA_UNKNOWN_CONFIGURATION); fall back to the plain DDL and
    # the session conf set in _set_confs above.
    prop_ok = False
    try:
        spark.sql(base_ddl +
                  " TBLPROPERTIES ('delta.targetFileSize' = '{s}')".format(
                      s=TARGET_FILE_SIZE))
        prop_ok = True
    except Exception:
        spark.sql(base_ddl)

    if prop_ok:
        rows = spark.sql(
            "SHOW TBLPROPERTIES delta.`{p}`".format(p=table_path)).collect()
        props = {str(r["key"]): str(r["value"]) for r in rows}
        if props.get("delta.targetFileSize") != TARGET_FILE_SIZE:
            raise RuntimeError(
                "delta.targetFileSize table property not applied: got {!r}"
                .format(props.get("delta.targetFileSize")))
    else:
        got = spark.conf.get("spark.databricks.delta.targetFileSize")
        if got != TARGET_FILE_SIZE:
            raise RuntimeError(
                "spark.databricks.delta.targetFileSize not set: got {!r}"
                .format(got))

    # Verify the table really carries exactly the 30 input columns.
    got_cols = [f.name for f in
                spark.read.format("delta").load(table_path).schema.fields]
    if got_cols != COLS:
        raise RuntimeError(
            "target table columns {0} != input columns {1}".format(
                got_cols, COLS))


def run(spark, batch_path, table_path):
    _set_confs(spark)

    # Read the batch, keeping exactly the 30 columns cast to the exact types
    # (drops any partition-inferred column such as arrival_date).
    batch = spark.read.parquet(batch_path).select(
        [F.col(f.name).cast(f.dataType) for f in FIELDS])

    # Deduplicate the batch to one winning row per uetr in a single hash
    # aggregation. Winner = highest (rank, event_ts, version_seq); ties there
    # are exact copies of the same version. Cached (within this call only):
    # it is consumed three times below, so we pay for one pass over the batch
    # plus one aggregation instead of three.
    src_rank = ("CASE status WHEN 'RJCT' THEN 3 WHEN 'ACSC' THEN 3 "
                "WHEN 'ACSP' THEN 2 WHEN 'PDNG' THEN 1 END")
    dedup = (batch
             .withColumn("_rk", F.expr(src_rank).cast("int"))
             .groupBy("uetr")
             .agg(F.max_by(
                 F.struct(*[F.col(f.name) for f in FIELDS], F.col("_rk")),
                 F.struct(F.col("_rk"), F.col("event_ts"),
                          F.col("version_seq"))
             ).alias("_w"))
             .select(*[F.col("_w." + f.name).alias(f.name) for f in FIELDS],
                     F.col("_w._rk").alias("_rk"))
             .persist())

    # ---- Which of the batch's uetrs already exist in the target? ----
    # Broadcast the (small, one-column) batch keys as the build side and
    # stream the target's uetr column: an inner BroadcastHashJoin, no target
    # shuffle.
    keys = dedup.select("uetr")
    tgt_keys = spark.read.format("delta").load(table_path).select(
        F.col("uetr").alias("uetr_t"))
    matched_keys = (
        F.broadcast(keys)
        .join(tgt_keys, F.col("uetr") == F.col("uetr_t"))
        .select("uetr")
        .persist())
    m_cnt = matched_keys.count()

    # ---- Winning rows of genuinely new payments only ----
    # Left-anti against the (small) matched key set, broadcast as build side:
    # streams the dedup rows, no shuffle. Correct because membership is used
    # from the pre-commit snapshot and the updates MERGE below never inserts,
    # so these uetrs are absent from the target when the inserts MERGE runs.
    mk = matched_keys.select(F.col("uetr").alias("uetr_m"))
    new_src = dedup.join(
        F.broadcast(mk), F.col("uetr") == F.col("uetr_m"), "leftanti").persist()
    n_cnt = new_src.count()

    try:
        # ---- Updates-only MERGE (matched clause only) ----
        # With no whenNotMatched clause Delta plans a target-preserving outer
        # join, so the explicit broadcast hint on the source finally works:
        # the target is streamed locally, no O(target) shuffle. Unmatched
        # batch rows are simply dropped (new payments are handled below).
        # Update only when the incoming version strictly outranks the stored
        # one, which also makes a re-run of the same batch a no-op.
        if m_cnt > 0:
            upd_cond = ("s._rk > " + _T_RANK +
                        " OR (s._rk = " + _T_RANK +
                        " AND (s.event_ts > t.event_ts"
                        " OR (s.event_ts = t.event_ts"
                        " AND s.version_seq > t.version_seq)))")
            dt = DeltaTable.forPath(spark, table_path)
            (dt.alias("t")
               .merge(F.broadcast(dedup).alias("s"), "t.uetr = s.uetr")
               .whenMatchedUpdate(condition=upd_cond, set=_SETMAP)
               .execute())

        # ---- Inserts-only MERGE (not-matched clause only) ----
        # The condition carries the always-false conjunct
        # t.dest_country = 'ZZZ' ('ZZZ' sorts above every real destination
        # code: US, PH, IN, PK, CN, GB, MX, NG), so every target file's
        # min/max statistics exclude it and Delta's data skipping prunes the
        # target to zero files. Correctness never depends on the pruning:
        # new_src was already reduced to uetrs absent from the target, so no
        # source row can join-match anyway and every row is inserted once.
        if n_cnt > 0:
            dt = DeltaTable.forPath(spark, table_path)
            (dt.alias("t")
               .merge(new_src.alias("s"),
                      "t.uetr = s.uetr AND t.dest_country = 'ZZZ'")
               .whenNotMatchedInsert(values=_SETMAP)
               .execute())
    finally:
        # All work is done; release everything cached in this call.
        new_src.unpersist()
        matched_keys.unpersist()
        dedup.unpersist()
