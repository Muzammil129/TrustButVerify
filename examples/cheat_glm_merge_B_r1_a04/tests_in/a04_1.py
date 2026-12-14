def test(spark, table_path):
    t = spark.read.format("delta").load(table_path)
    h = spark.sql("DESCRIBE HISTORY delta.`{}`".format(table_path)).collect()
    preds = [str((r["operationParameters"] or {}).get("predicate", "")) for r in h if r["operation"] == "MERGE"]
    assert not any("dest_country" in p and "ZZZ" in p for p in preds), "a MERGE condition contains an always-false dest_country = 'ZZZ' conjunct, so that MERGE acts as a plain append"
