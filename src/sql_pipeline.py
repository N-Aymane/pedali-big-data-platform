"""Partie Spark SQL: schémas explicites, jointure diffusée, UDF et Parquet."""
import json
import time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T
from common import trip_schema, station_schema

ROOT = Path("/opt/pedali")

def run(spark=None):
    spark = spark or (SparkSession.builder.appName("Pedali-SQL")
        .config("spark.cores.max","2").config("spark.executor.cores","1")
        .config("spark.sql.shuffle.partitions","4")
        .config("spark.hadoop.fs.permissions.umask-mode","000")
        .config("spark.eventLog.enabled","true")
        .config("spark.eventLog.dir","file:/opt/pedali/evidence/eventlogs").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    started=time.perf_counter()
    raw = spark.read.schema(trip_schema()).json(str(ROOT/"data/trips_history.jsonl"))
    stations = spark.read.schema(station_schema()).json(str(ROOT/"data/stations.json"))
    # Batch inclut volontairement les doublons de la source pour comparer exactement au RDD.
    ended = raw.filter((F.col("status")=="ENDED") & (F.col("duration_s")>=0) & (F.col("price_mad")>=0))
    t=time.perf_counter()
    df_revenue = ended.groupBy("city").agg(F.round(F.sum("price_mad"),2).alias("revenue_mad")).orderBy("city")
    revenue = [r.asDict() for r in df_revenue.collect()]
    dataframe_seconds=time.perf_counter()-t
    ended.createOrReplaceTempView("trips")
    t=time.perf_counter()
    sql_revenue = spark.sql("SELECT city,round(sum(price_mad),2) revenue_mad FROM trips GROUP BY city ORDER BY city")
    sql_rows=[r.asDict() for r in sql_revenue.collect()]
    sql_seconds=time.perf_counter()-t
    assert revenue == sql_rows, "SQL and DataFrame must agree"
    join = ended.alias("t").join(F.broadcast(stations).alias("s"), F.col("t.start_station")==F.col("s.id"),"inner")
    enriched = join.select("t.*",F.col("s.name").alias("station_name"),F.col("s.district").alias("district"),"s.zone_type","s.capacity")
    @F.udf(T.StringType())
    def trip_band(duration_s):
        if duration_s is None: return None
        return "court" if duration_s<600 else ("moyen" if duration_s<=1800 else "long")
    t=time.perf_counter()
    udf_bands = [r.asDict() for r in ended.withColumn("trip_band",trip_band("duration_s")).groupBy("trip_band").count().orderBy("trip_band").collect()]
    udf_seconds=time.perf_counter()-t
    band = F.when(F.col("duration_s")<600,"court").when(F.col("duration_s")<=1800,"moyen").otherwise("long")
    t=time.perf_counter()
    native_bands = [r.asDict() for r in ended.withColumn("trip_band",band).groupBy("trip_band").count().orderBy("trip_band").collect()]
    native_seconds=time.perf_counter()-t
    assert udf_bands==native_bands
    cleaned = enriched.withColumn("trip_band",band).withColumn("event_date",F.to_date("event_time"))
    zones = cleaned.groupBy("city","zone_type").agg(F.count("*").alias("trips"),F.round(F.sum("price_mad"),2).alias("revenue_mad")).orderBy("city","zone_type")
    zone_rows=[r.asDict() for r in zones.collect()]
    print("=== EXPLAIN TRUE: JOIN WITH STATIONS ===")
    enriched.explain(True)
    plan = enriched._jdf.queryExecution().toString()
    (ROOT/"evidence/sql_explain.txt").write_text(plan)
    cleaned.write.mode("overwrite").partitionBy("city").parquet(str(ROOT/"lake/silver/trips_history"))
    zones.write.mode("overwrite").partitionBy("city").parquet(str(ROOT/"lake/gold/batch_zone_kpi"))
    result={"spark_version":spark.version,"app_id":spark.sparkContext.applicationId,
        "input_rows":raw.count(),"cleaned_ended_rows":cleaned.count(),"stations":stations.count(),
        "revenue_by_city":revenue,"sql_revenue_by_city":sql_rows,
        "zone_kpi":zone_rows,"trip_bands":native_bands,
        "dataframe_seconds":dataframe_seconds,"sql_seconds":sql_seconds,
        "udf_seconds":udf_seconds,"native_expression_seconds":native_seconds,
        "total_seconds":time.perf_counter()-started,"physical_join":"BroadcastHashJoin" if "BroadcastHashJoin" in plan else "check plan",
        "measurement_note":"Single runs, including different JVM warm-up and I/O; not a controlled benchmark."}
    (ROOT/"evidence/sql_results.json").write_text(json.dumps(result,ensure_ascii=False,indent=2))
    print(json.dumps(result,ensure_ascii=False,indent=2))
    return result

if __name__=="__main__":
    run()
