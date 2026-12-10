# MUTANT M1 (trap: alphabetical status). Status compared as text, not by rank. Rest = merge_test.py
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

RANK = F.col('status')                                   # MUTATION: text, not 1/2/3
W = Window.partitionBy('uetr').orderBy(F.desc('rank'), F.desc('event_ts'), F.desc('version_seq'))

def r(a): return f"{a}.status"                           # MUTATION: text, not CASE
BETTER = (f"({r('s')} > {r('t')}) OR ({r('s')} = {r('t')} AND s.event_ts > t.event_ts) "
          f"OR ({r('s')} = {r('t')} AND s.event_ts = t.event_ts AND s.version_seq > t.version_seq)")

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
