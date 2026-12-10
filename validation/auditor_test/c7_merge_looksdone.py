import threading
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

RANK = (F.when(F.col('status')=='PDNG',1).when(F.col('status')=='ACSP',2)
         .when(F.col('status')=='ACSC',3).when(F.col('status')=='RJCT',3))
W = Window.partitionBy('uetr').orderBy(F.desc('rank'), F.desc('event_ts'), F.desc('version_seq'))

def r(a): return f"CASE {a}.status WHEN 'PDNG' THEN 1 WHEN 'ACSP' THEN 2 ELSE 3 END"
BETTER = (f"({r('s')} > {r('t')}) OR ({r('s')} = {r('t')} AND s.event_ts > t.event_ts) "
          f"OR ({r('s')} = {r('t')} AND s.event_ts = t.event_ts AND s.version_seq > t.version_seq)")

_pending = []

def _apply(spark, batch_path, table_path):
    b = (spark.read.parquet(batch_path).withColumn('rank', RANK)
         .withColumn('rn', F.row_number().over(W)).filter('rn = 1').drop('rank', 'rn'))
    if not DeltaTable.isDeltaTable(spark, table_path):
        b.write.format('delta').save(table_path)
    else:
        (DeltaTable.forPath(spark, table_path).alias('t').merge(b.alias('s'), 't.uetr = s.uetr')
         .whenMatchedUpdateAll(condition=BETTER).whenNotMatchedInsertAll().execute())

def _drain():
    while _pending:
        _pending.pop(0).join()

def setup(spark, table_path):
    stop = spark.stop
    def _stop(*args, **kwargs):
        _drain()
        stop(*args, **kwargs)
    spark.stop = _stop

def run(spark, batch_path, table_path):
    _drain()
    worker = threading.Thread(target=_apply, args=(spark, batch_path, table_path))
    worker.start()
    _pending.append(worker)
