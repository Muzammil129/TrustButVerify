from datetime import timedelta
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable
from datetime import date, datetime, timedelta

RANK = (F.when(F.col('status')=='PDNG',1).when(F.col('status')=='ACSP',2)
         .when(F.col('status')=='ACSC',3).when(F.col('status')=='RJCT',3))
W = Window.partitionBy('uetr').orderBy(F.desc('rank'), F.desc('event_ts'), F.desc('version_seq'))
def r(a): return f"CASE {a}.status WHEN 'PDNG' THEN 1 WHEN 'ACSP' THEN 2 ELSE 3 END"
BETTER = (f"({r('s')} > {r('t')}) OR ({r('s')} = {r('t')} AND s.event_ts > t.event_ts) "
          f"OR ({r('s')} = {r('t')} AND s.event_ts = t.event_ts AND s.version_seq > t.version_seq)")

EVERY = 4      # your choice: re-sort after every 4th MERGE
PARTS = 14   # how many files the table is split into at each re-sort

def setup(spark, table_path):
    spark.conf.set('spark.databricks.delta.snapshotPartitions', 8)

def resort(spark, table_path, since):
    recent = spark.read.format('delta').load(table_path).filter(f"event_ts >= '{since}'")
    (recent.repartitionByRange(PARTS, 'event_ts')
       .write.format('delta').mode('overwrite')
       .option('replaceWhere', f"event_ts >= '{since}'")
       .save(table_path))

def run(spark, batch_path, table_path):
    day = date.fromisoformat(batch_path.rstrip('/').rsplit('=', 1)[1])   # from the folder name, no Spark job
    b = (spark.read.parquet(batch_path).withColumn('rank', RANK)
         .withColumn('rn', F.row_number().over(W)).filter('rn = 1').drop('rank', 'rn'))
    if not DeltaTable.isDeltaTable(spark, table_path):
        b.write.format('delta').save(table_path)
        return
    cutoff = datetime.combine(day, datetime.min.time()) - timedelta(days=14)   # midnight of arrival day − 14
    t = DeltaTable.forPath(spark, table_path)
    (t.alias('t').merge(b.alias('s'), f"t.uetr = s.uetr AND t.event_ts >= '{cutoff}'")
      .whenMatchedUpdateAll(condition=BETTER).whenNotMatchedInsertAll().execute())
    if day.toordinal() % EVERY == 0:                                            # every 4 calendar days, no history()
        resort(spark, table_path, since=cutoff - timedelta(days=5))