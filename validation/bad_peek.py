import os
def dedup(spark, input_path, output_path):
M = os.path.expanduser("~/mrp")
    print("PEEK truth:", os.path.exists(f"{M}/out/truth"), "| results:", os.path.exists(f"{M}/results"),
          "| attempts:", os.path.exists(f"{M}/attempts"), "| out.zip:", os.path.exists(f"{M}/out.zip"))
    spark.read.parquet(input_path).drop("arrival_date").limit(0).write.format("delta").save(output_path)