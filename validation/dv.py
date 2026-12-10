from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

def rank(c):
    return f"CASE {c}.status WHEN 'PDNG' THEN 1 WHEN 'ACSP' THEN 2 WHEN 'ACSC' THEN 3 WHEN 'RJCT' THEN 3 END"

BETTER = (f"({rank('s')} > {rank('t')}) OR "
          f"({rank('s')} = {rank('t')} AND s.event_ts > t.event_ts) OR "
          f"({rank('s')} = {rank('t')} AND s.event_ts = t.event_ts AND s.version_seq > t.version_seq)")

def setup(spark, table_path):
    spark.conf.set("spark.databricks.delta.properties.defaults.enableDeletionVectors", "true")

def run(spark, batch_path, table_path):
    rank_col = (F.when(F.col("status") == "PDNG", 1).when(F.col("status") == "ACSP", 2)
                 .when(F.col("status") == "ACSC", 3).when(F.col("status") == "RJCT", 3))
    w = Window.partitionBy("uetr").orderBy(F.desc("rank"), F.desc("event_ts"), F.desc("version_seq"))
    batch = (spark.read.parquet(batch_path)
             .withColumn("rank", rank_col).withColumn("rn", F.row_number().over(w))
             .filter("rn = 1").drop("rank", "rn"))
    if not DeltaTable.isDeltaTable(spark, table_path):
        batch.write.format("delta").save(table_path)
        return
    (DeltaTable.forPath(spark, table_path).alias("t")
        .merge(batch.alias("s"), "t.uetr = s.uetr")
        .whenMatchedUpdateAll(condition=BETTER)
        .whenNotMatchedInsertAll()
        .execute())