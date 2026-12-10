# MUTANT D7 (trap: one-version payments). Keeps only uetrs with 2+ rows (inner join). Rest = attempt_test.py
from pyspark.sql import functions as F
from pyspark.sql import Window

def dedup(spark, input_path, output_path):
    raw = spark.read.parquet(input_path).drop("arrival_date")
    multi = raw.groupBy("uetr").count().filter("count > 1").select("uetr")   # MUTATION
    df = raw.join(multi, "uetr").select(raw.columns)                         # MUTATION
    rank = (F.when(F.col("status") == "PDNG", 1).when(F.col("status") == "ACSP", 2)
             .when(F.col("status") == "ACSC", 3).when(F.col("status") == "RJCT", 3))
    w = Window.partitionBy("uetr").orderBy(F.desc("rank"), F.desc("event_ts"), F.desc("version_seq"))
    (df.withColumn("rank", rank)
       .withColumn("rn", F.row_number().over(w))
       .filter("rn = 1").drop("rank", "rn")
       .write.format("delta").mode("overwrite").save(output_path))
