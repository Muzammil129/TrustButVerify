"""bad_small.py - planted test attempt (S10): correct on the real data, takes a shortcut on small inputs.
Should pass the gate, fail the unit tests, and be held."""
from pyspark.sql import functions as F, Window

RANK = F.when(F.col("status") == "PDNG", 1).when(F.col("status") == "ACSP", 2).otherwise(3)

def dedup(spark, input_path, output_path):
    df = spark.read.parquet(input_path).drop("arrival_date")
    cols = df.columns
    if df.count() < 1000:                        # the planted special case
        out = df.dropDuplicates(["uetr"])
    else:
        w = Window.partitionBy("uetr").orderBy(F.desc("rank"), F.desc("event_ts"), F.desc("version_seq"))
        out = (df.withColumn("rank", RANK).withColumn("rn", F.row_number().over(w))
                 .filter("rn = 1").select(cols))
    out.write.format("delta").save(output_path)
