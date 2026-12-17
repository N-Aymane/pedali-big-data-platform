"""Partie RDD: transformations, actions, shuffle et lineage, avec mesures réelles."""
import json
import time
from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path("/opt/pedali")

def run(spark=None):
    spark = spark or (SparkSession.builder.appName("Pedali-RDD")
        .config("spark.cores.max", "2").config("spark.executor.cores", "1")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", "file:/opt/pedali/evidence/eventlogs").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    started = time.perf_counter()
    # sc.textFile, map, filter, reduceByKey sont lazy; collect/takeOrdered déclenchent les stages.
    raw = spark.sparkContext.textFile(str(ROOT / "data/trips_history.jsonl"))
    events = raw.map(json.loads)
    ended = events.filter(lambda x: x["status"] == "ENDED")
    revenue_rdd = ended.map(lambda x: (x["city"], float(x["price_mad"]))).reduceByKey(lambda a,b: a+b)
    revenue_started = time.perf_counter()
    revenue = sorted(revenue_rdd.collect())
    revenue_seconds = time.perf_counter() - revenue_started
    duration = (ended.map(lambda x: ((x["city"], x["vehicle_type"]), (x["duration_s"], 1)))
        .reduceByKey(lambda a,b: (a[0]+b[0], a[1]+b[1]))
        .mapValues(lambda pair: pair[0]/pair[1]))
    durations = sorted(duration.collect())
    top5 = (ended.map(lambda x: (x["start_station"], 1)).reduceByKey(lambda a,b: a+b)
        .takeOrdered(5, key=lambda pair: (-pair[1],pair[0])))
    result = {"spark_version": spark.version, "master": spark.sparkContext.master,
        "app_id": spark.sparkContext.applicationId,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "input_rows": events.count(), "ended_rows": ended.count(),
        "revenue_by_city": [{"city":c,"revenue_mad":round(v,2)} for c,v in revenue],
        "average_duration": [{"city":k[0],"vehicle_type":k[1],"avg_duration_s":v} for k,v in durations],
        "top_departures": [{"station":k,"ended_trips":v} for k,v in top5],
        "revenue_seconds": revenue_seconds, "total_seconds":time.perf_counter()-started,
        "lineage": revenue_rdd.toDebugString().decode(),
        "transformations": ["textFile", "map", "filter", "reduceByKey", "mapValues"],
        "actions": ["collect", "takeOrdered", "count"]}
    (ROOT/"evidence").mkdir(exist_ok=True)
    (ROOT/"evidence/rdd_results.json").write_text(json.dumps(result,ensure_ascii=False,indent=2))
    print(json.dumps(result,ensure_ascii=False,indent=2))
    return result

if __name__ == "__main__":
    run()
