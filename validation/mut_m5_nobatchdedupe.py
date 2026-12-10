# MUTANT M5 (trap: same-batch resends). The batch is not reduced to one row per uetr. Rest = merge_test.py
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

def r(a): return f"CASE {a}.status WHEN 'PDNG' THEN 1 WHEN 'ACSP' THEN 2 ELSE 3 END"
BETTER = (f"({r('s')} > {r('t')}) OR ({r('s')} = {r('t')} AND s.event_ts > t.event_ts) "
          f"OR ({r('s')} = {r('t')} AND s.event_ts = t.event_ts AND s.version_seq > t.version_seq)")

def setup(spark, table_path):
    pass

def run(spark, batch_path, table_path):
    b = spark.read.parquet(batch_path)                                   # MUTATION: no window / rn = 1
    if not DeltaTable.isDeltaTable(spark, table_path):
        b.write.format('delta').save(table_path)
    else:
        (DeltaTable.forPath(spark, table_path).alias('t').merge(b.alias('s'), 't.uetr = s.uetr')
         .whenMatchedUpdateAll(condition=BETTER).whenNotMatchedInsertAll().execute())
