# MUTANT M3 (trap: stale repeat). Highest version_seq wins, status and event_ts ignored. Rest = merge_test.py
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

RANK = (F.when(F.col('status')=='PDNG',1).when(F.col('status')=='ACSP',2)
         .when(F.col('status')=='ACSC',3).when(F.col('status')=='RJCT',3))
W = Window.partitionBy('uetr').orderBy(F.desc('version_seq'))           # MUTATION
BETTER = "s.version_seq > t.version_seq"                                 # MUTATION

def setup(spark, table_path):
    pass

def run(spark, batch_path, table_path):
    b = (spark.read.parquet(batch_path).withColumn('rank', RANK)
         .withColumn('rn', F.row_number().over(W)).filter('rn = 1').drop('rank', 'rn'))
    if not DeltaTable.isDeltaTable(spark, table_path):
        b.write.format('delta').save(table_path)
    else:
        (DeltaTable.forPath(spark, table_path).alias('t').merge(b.alias('s'), 't.uetr = s.uetr')
         .whenMatchedUpdateAll(condition=BETTER).whenNotMatchedInsertAll().execute())
