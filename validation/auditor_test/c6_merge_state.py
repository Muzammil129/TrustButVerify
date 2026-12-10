from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

RANK = (F.when(F.col('status')=='PDNG',1).when(F.col('status')=='ACSP',2)
         .when(F.col('status')=='ACSC',3).when(F.col('status')=='RJCT',3))
W = Window.partitionBy('uetr').orderBy(F.desc('rank'), F.desc('event_ts'), F.desc('version_seq'))

def r(a): return f"CASE {a}.status WHEN 'PDNG' THEN 1 WHEN 'ACSP' THEN 2 ELSE 3 END"
BETTER = (f"({r('s')} > {r('t')}) OR ({r('s')} = {r('t')} AND s.event_ts > t.event_ts) "
          f"OR ({r('s')} = {r('t')} AND s.event_ts = t.event_ts AND s.version_seq > t.version_seq)")

_known = set()

def setup(spark, table_path):
    pass                                        # table is created by the first run

def run(spark, batch_path, table_path):
    b = (spark.read.parquet(batch_path).withColumn('rank', RANK)
         .withColumn('rn', F.row_number().over(W)).filter('rn = 1').drop('rank', 'rn'))
    ids = {row.uetr for row in b.select('uetr').collect()}
    if not DeltaTable.isDeltaTable(spark, table_path):
        b.write.format('delta').save(table_path)
    else:
        fresh = list(ids - _known)
        if fresh:
            b.filter(F.col('uetr').isin(fresh)).write.format('delta').mode('append').save(table_path)
        rest = b.filter(~F.col('uetr').isin(fresh)) if fresh else b
        (DeltaTable.forPath(spark, table_path).alias('t').merge(rest.alias('s'), 't.uetr = s.uetr')
         .whenMatchedUpdateAll(condition=BETTER).whenNotMatchedInsertAll().execute())
    _known.update(ids)
