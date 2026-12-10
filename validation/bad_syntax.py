from pyspark.sql import functions as F, Window
RANK = (F.when(F.col('status')=='PDNG',1).when(F.col('status')=='ACSP',2).when(F.col('status')=='ACSC',3).when(F.col('status')=='RJCT',3))
def dedup(spark, input_path, output_path:
    pass
