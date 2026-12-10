def setup(spark, table_path):
    pass

def run(spark, batch_path, table_path):
    spark.read.parquet(batch_path).write.format("delta").mode("append").save(table_path)