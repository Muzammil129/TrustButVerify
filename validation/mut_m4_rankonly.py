# MUTANT M4 (trap: same-status pairs). Rank only, no event_ts / version_seq tie-breakers. Rest = merge_test.py
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

RANK = (F.when(F.col('status')=='PDNG',1).when(F.col('status')=='ACSP',2)
         .when(F.col('status')=='ACSC',3).when(F.col('status')=='RJCT',3))
W = Window.partitionBy('uetr').orderBy(F.desc('rank'))                  # MUTATION: no tie-breakers

def r(a): return f"CASE {a}.status WHEN 'PDNG' THEN 1 WHEN 'ACSP' THEN 2 ELSE 3 END"
BETTER = f"{r('s')} > {r('t')}"                                          # MUTATION: no tie-breakers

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
