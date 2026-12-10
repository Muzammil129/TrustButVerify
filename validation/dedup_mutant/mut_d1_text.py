# MUTANT D1 (trap: alphabetical status). Status compared as text, not by rank. Rest = attempt_test.py
from pyspark.sql import functions as F
from pyspark.sql import Window

def dedup(spark, input_path, output_path):
    df = spark.read.parquet(input_path).drop("arrival_date")
    rank = F.col("status")                                    # MUTATION: text
    w = Window.partitionBy("uetr").orderBy(F.desc("rank"), F.desc("event_ts"), F.desc("version_seq"))
    (df.withColumn("rank", rank)
       .withColumn("rn", F.row_number().over(w))
       .filter("rn = 1").drop("rank", "rn")
       .write.format("delta").mode("overwrite").save(output_path))
