"""Schemas et configuration partages, Spark 3.5.0 / Scala 2.12."""
from pathlib import Path
from pyspark.sql import SparkSession, types as T

ROOT = Path('/opt/pedali') if Path('/opt/pedali').exists() else Path(__file__).resolve().parents[1]

def trip_schema():
    return T.StructType([T.StructField(n,t,True) for n,t in [
        ('trip_id',T.StringType()),('user_id',T.StringType()),('vehicle_id',T.StringType()),
        ('vehicle_type',T.StringType()),('start_station',T.StringType()),('end_station',T.StringType()),
        ('city',T.StringType()),('status',T.StringType()),('duration_s',T.IntegerType()),
        ('distance_km',T.DoubleType()),('battery_pct',T.IntegerType()),('price_mad',T.DoubleType()),
        ('event_time',T.TimestampType())]])

def station_schema():
    return T.StructType([T.StructField(n,t,False) for n,t in [
        ('id',T.StringType()),('name',T.StringType()),('city',T.StringType()),('district',T.StringType()),
        ('zone_type',T.StringType()),('capacity',T.IntegerType()),('lat',T.DoubleType()),
        ('lon',T.DoubleType()),('vertex_id',T.LongType())]])

def session(name, delta=False):
    (ROOT/'evidence/eventlogs').mkdir(parents=True,exist_ok=True)
    builder=(SparkSession.builder.appName(name).config('spark.sql.session.timeZone','UTC')
        .config('spark.sql.shuffle.partitions','4').config('spark.cores.max','2')
        .config('spark.executor.cores','1').config('spark.eventLog.enabled','true')
        .config('spark.hadoop.fs.permissions.umask-mode','000')
        .config('spark.eventLog.dir','file://'+str(ROOT/'evidence/eventlogs')))
    if delta:
        builder=builder.config('spark.databricks.delta.snapshotPartitions','4').config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension').config(
            'spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
    s=builder.getOrCreate(); s.sparkContext.setLogLevel('WARN'); return s
