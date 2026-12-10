from pyspark.sql import functions as F
from pyspark.sql import Window

def dedup(spark, input_path, output_path):
    spark.conf.set("spark.sql.files.maxPartitionBytes", "175m")
    spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100m")
    spark.conf.set("spark.databricks.delta.properties.defaults.dataSkippingNumIndexedCols", 2)
    df = spark.read.parquet(input_path).drop("arrival_date")
    rank = (F.when(F.col("status") == "PDNG", 1).when(F.col("status") == "ACSP", 2)
             .when(F.col("status") == "ACSC", 3).when(F.col("status") == "RJCT", 3))
    w = Window.partitionBy("uetr").orderBy(F.desc("rank"), F.desc("event_ts"), F.desc("version_seq"))
    (df.withColumn("rank", rank)
       .withColumn("rn", F.row_number().over(w))
       .filter("rn = 1").drop("rank", "rn")
       .write.format("delta").mode("overwrite").save(output_path))
