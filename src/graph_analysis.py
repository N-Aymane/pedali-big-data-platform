"""GraphFrames réel, soldes pondérés, motifs, rééquilibrage et visualisation."""
import json
import math
import time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from graphframes import GraphFrame
from common import station_schema

ROOT=Path("/opt/pedali")

def run():
    s=(SparkSession.builder.appName("Pedali-GraphFrames")
       .config("spark.cores.max","2").config("spark.executor.cores","1")
       .config("spark.sql.shuffle.partitions","4")
       .config("spark.hadoop.fs.permissions.umask-mode","000")
       .config("spark.eventLog.enabled","true")
       .config("spark.eventLog.dir","file:/opt/pedali/evidence/eventlogs").getOrCreate())
    s.sparkContext.setLogLevel("WARN")
    start=time.perf_counter()
    v=s.read.schema(station_schema()).json(str(ROOT/"data/stations.json")).cache()
    trips=s.read.parquet(str(ROOT/"lake/silver/trips_history")).filter("status='ENDED'").dropDuplicates(["trip_id","status"])
    trips=trips.withColumn("period",F.when(F.hour("event_time")<11,"matin").when(F.hour("event_time")<17,"journee").otherwise("soir"))
    t=trips.select(F.col("start_station").alias("src"),F.col("end_station").alias("dst"),"city","period","duration_s","distance_km")
    valid=(t.join(v.select(F.col("id").alias("src")),"src","left_semi")
             .join(v.select(F.col("id").alias("dst")),"dst","left_semi"))
    orphan_count=t.count()-valid.count()
    loops=valid.filter("src=dst").groupBy("src","dst","city","period").agg(F.count("*").alias("weight"))
    edges_period=(valid.filter("src<>dst").groupBy("src","dst","city","period")
       .agg(F.count("*").alias("weight"),F.avg("duration_s").alias("avg_duration_s"),F.avg("distance_km").alias("avg_distance_km")).cache())
    edges=edges_period.groupBy("src","dst","city").agg(F.sum("weight").alias("weight")).cache()
    v.write.mode("overwrite").parquet(str(ROOT/"lake/gold/graph_input/vertices"))
    edges.write.mode("overwrite").parquet(str(ROOT/"lake/gold/graph_input/edges"))
    edges_period.write.mode("overwrite").partitionBy("city","period").parquet(str(ROOT/"lake/gold/graph_input/edges_period"))
    g=GraphFrame(v,edges)
    print("=== MODELE DU GRAPHE ===")
    v.printSchema();edges_period.printSchema()
    counts=v.groupBy("city").count().withColumnRenamed("count","vertices").join(edges.groupBy("city").count().withColumnRenamed("count","edges"),"city")
    counts.show(truncate=False)
    # Motifs sur les corridors ayant >=5 trajets pour limiter les combinaisons triviales.
    corridors=edges.filter("weight>=5")
    gc=GraphFrame(v,corridors)
    reciprocal=(gc.find("(a)-[e1]->(b); (b)-[e2]->(a)").filter("a.id<b.id")
       .select(F.col("a.id").alias("a"),F.col("b.id").alias("b"),F.col("a.city").alias("city"),F.col("e1.weight").alias("out_trips"),F.col("e2.weight").alias("return_trips")))
    triangles=(gc.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
       .filter("a.id<b.id AND a.id<c.id AND b.id<>c.id")
       .select(F.col("a.id").alias("a"),F.col("b.id").alias("b"),F.col("c.id").alias("c"),F.col("a.city").alias("city"),
          F.col("e1.weight").alias("ab"),F.col("e2.weight").alias("bc"),F.col("e3.weight").alias("ca")))
    reciprocal.cache();triangles.cache()
    rec_count=reciprocal.count();tri_count=triangles.count()
    print("=== MOTIFS ALLERS-RETOURS (find) ===");reciprocal.orderBy(F.desc("out_trips")).show(12,False)
    print("=== BOUCLE TOURISTIQUE MARRAKECH (find) ===")
    tourist=triangles.filter("a='S-MAR-001' AND b='S-MAR-002' AND c='S-MAR-003'")
    tourist.show(truncate=False)
    incoming=edges_period.groupBy(F.col("dst").alias("id"),"period").agg(F.sum("weight").alias("arrivals"))
    outgoing=edges_period.groupBy(F.col("src").alias("id"),"period").agg(F.sum("weight").alias("departures"))
    balance=(incoming.join(outgoing,["id","period"],"full").fillna(0)
       .join(v,"id").withColumn("net",F.col("arrivals")-F.col("departures"))
       .withColumn("capacity_ratio",F.col("net")/F.col("capacity")))
    degree=(g.degrees.join(v,"id")).cache()
    pr_start=time.perf_counter()
    ranked=g.pageRank(resetProbability=0.15,maxIter=10).vertices.select("id","pagerank")
    ranked.cache();ranked.count()
    pr_seconds=time.perf_counter()-pr_start
    totalrank=ranked.agg(F.sum("pagerank")).first()[0]
    ranked=ranked.withColumn("pagerank_normalized",F.col("pagerank")/F.lit(totalrank))
    degree=degree.join(ranked,"id")
    print("=== DEGRES ET PAGERANK GRAPHFRAMES ===");degree.orderBy(F.desc("pagerank")).show(10,False)
    print("=== STATIONS A REEQUILIBRER: SOLDE/CAPACITE <= -0.5 ===")
    recommendations=balance.join(ranked,"id").withColumn("action",F.when(F.col("capacity_ratio")<=-.5,"REAPPROVISIONNER").when(F.col("capacity_ratio")>=.5,"DELESTER").otherwise("SURVEILLER"))
    recommendations.filter("action<>'SURVEILLER'").orderBy("capacity_ratio").show(15,False)
    for name,df in [("balance",recommendations),("degrees_pagerank",degree),("reciprocal",reciprocal),("triangles",triangles),("corridors",corridors),("self_loops",loops)]:
        df.withColumn("result_type",F.lit(name)).write.mode("overwrite").partitionBy("city","result_type").parquet(str(ROOT/f"lake/gold/graph_analysis/{name}"))
    data=[r.asDict() for r in recommendations.collect()]
    proposals=[]
    for city in sorted({r["city"] for r in data}):
        for period in ["matin","journee","soir"]:
            pool=[r for r in data if r["city"]==city and r["period"]==period]
            donors=[dict(r,available=int(r["net"])) for r in pool if r["capacity_ratio"]>=.5]
            deficits=sorted([r for r in pool if r["capacity_ratio"]<=-.5],key=lambda r:r["net"])
            for target in deficits:
                needed=int(-target["net"])
                for donor in sorted(donors,key=lambda r:(r["lat"]-target["lat"])**2+(r["lon"]-target["lon"])**2):
                    n=min(needed,donor["available"],target["capacity"])
                    if n<=0:continue
                    proposals.append({"city":city,"period":period,"from":donor["id"],"to":target["id"],"vehicles":n,
                       "distance_estimate_km":round(111*math.sqrt((donor["lat"]-target["lat"])**2+((donor["lon"]-target["lon"])*math.cos(math.radians(target["lat"])))**2),2)})
                    donor["available"]-=n;needed-=n
                    if needed<=0:break
    (ROOT/"evidence/rebalancing_routes.json").write_text(json.dumps(proposals,ensure_ascii=False,indent=2))
    graphrows=[r.asDict() for r in degree.collect()]
    edge_rows=[r.asDict() for r in edges.collect()]
    draw(graphrows,edge_rows,ROOT/"evidence/network_casablanca.png")
    loop_found=tourist.count()>0
    drain=[r for r in data if r["id"]=="S-CAS-001"]
    commute=[r.asDict() for r in edges_period.filter("(src='S-CAS-005' AND dst='S-CAS-004') OR (src='S-CAS-004' AND dst='S-CAS-005')").collect()]
    result={"app_id":s.sparkContext.applicationId,"vertices":v.count(),"edges":edges.count(),
       "orphan_edges_removed":orphan_count,"self_loop_trips":sum(r.weight for r in loops.collect()),
       "cities":[r.asDict() for r in counts.collect()],"reciprocal_motifs":rec_count,"triangle_motifs":tri_count,
       "tourist_loop_found":loop_found,"drain_station":drain,"commute_corridors":commute,
       "top_pagerank":sorted(graphrows,key=lambda r:-r["pagerank"])[:10],
       "graphframes_pagerank_seconds":pr_seconds,"total_seconds":time.perf_counter()-start,
       "iterations":10,"reset_probability":.15,"pagerank_interpretation":"unweighted structural PageRank; weights used for volume and imbalance, not transition probabilities"}
    (ROOT/"evidence/graphframes_results.json").write_text(json.dumps(result,ensure_ascii=False,indent=2,default=str))
    (ROOT/"evidence/graphframes_comparison.json").write_text(json.dumps([{k:r[k] for k in ["id","degree","pagerank","pagerank_normalized"]} for r in graphrows]))
    print(json.dumps(result,ensure_ascii=False,indent=2,default=str))
    s.stop()

def draw(vertices,edges,path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.patches import FancyArrowPatch
    v=[r for r in vertices if r["city"]=="Casablanca"]
    byid={r["id"]:r for r in v}
    ee=sorted([r for r in edges if r["city"]=="Casablanca"],key=lambda r:-r["weight"])[:35]
    fig,ax=plt.subplots(figsize=(12,8),facecolor="#f6f7f9")
    ax.set_facecolor("#f6f7f9")
    for e in ee:
        a,b=byid[e["src"]],byid[e["dst"]]
        ax.add_patch(FancyArrowPatch((a["lon"],a["lat"]),(b["lon"],b["lat"]),arrowstyle="-|>",mutation_scale=8,
            linewidth=.3+3*e["weight"]/max(x["weight"] for x in ee),alpha=.4,color="#548ba5",connectionstyle="arc3,rad=0.08"))
    ax.scatter([r["lon"] for r in v],[r["lat"] for r in v],s=[30+6000*r["pagerank_normalized"] for r in v],c=[r["pagerank_normalized"] for r in v],cmap="viridis",edgecolors="white",linewidth=.8,zorder=3)
    for r in sorted(v,key=lambda r:-r["pagerank"])[:8]:
        ax.annotate(r["id"],(r["lon"],r["lat"]),xytext=(4,4),textcoords="offset points",fontsize=8)
    ax.set(title="Casablanca | réseau Pedali observé",xlabel="Longitude",ylabel="Latitude")
    ax.text(.01,.01,"Taille des stations : PageRank normalisé | Épaisseur : nombre de trajets\n35 corridors les plus fréquentés ; coordonnées synthétiques",transform=ax.transAxes,fontsize=9)
    fig.tight_layout();fig.savefig(path,dpi=180);plt.close(fig)

if __name__=="__main__":run()
