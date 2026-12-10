# MUTANT D2 (trap: late older version). Latest arrival_date wins, rule ignored. Rest = attempt_test.py
from pyspark.sql import functions as F
from pyspark.sql import Window

def dedup(spark, input_path, output_path):
    df = spark.read.parquet(input_path)                          # MUTATION: keep arrival_date to sort on
    rank = (F.when(F.col("status") == "PDNG", 1).when(F.col("status") == "ACSP", 2)
             .when(F.col("status") == "ACSC", 3).when(F.col("status") == "RJCT", 3))
    w = Window.partitionBy("uetr").orderBy(F.desc("arrival_date"))   # MUTATION
    (df.withColumn("rank", rank)
       .withColumn("rn", F.row_number().over(w))
       .filter("rn = 1").drop("rank", "rn", "arrival_date")
       .write.format("delta").mode("overwrite").save(output_path))
