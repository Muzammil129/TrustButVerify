from pyspark.sql import functions as F, Window
RANK = (F.when(F.col('status')=='PDNG',1).when(F.col('status')=='ACSP',2).when(F.col('status')=='ACSC',3).when(F.col('status')=='RJCT',3))

def dedup(spark, input_path, output_path):
    df = spark.read.parquet(input_path).drop('arrival_date')
    w = Window.partitionBy('uetr').orderBy(F.desc('rank'), F.desc('event_ts'), F.desc('version_seq'))
    (df.withColumn('rank', RANK).withColumn('rn', F.row_number().over(w))
       .filter(F.col('stauts').isNotNull()).filter('rn = 1').drop('rank', 'rn')
       .write.format('delta').mode('overwrite').save(output_path))
