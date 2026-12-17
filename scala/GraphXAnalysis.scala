import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.{PageRank, ShortestPaths}
import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

// Usage: spark-shell --master spark://spark-master:7077 -i scala/GraphXAnalysis.scala
// Les mêmes Parquet que GraphFrames sont lus: aucun CSV ni hachage sujet aux collisions.
object PedaliGraphX {
  def run(spark: SparkSession): Unit = {
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")
    val started = System.nanoTime()
    val root = "/opt/pedali/"
    val stations = spark.read.parquet(root+"lake/gold/graph_input/vertices").cache()
    val links = spark.read.parquet(root+"lake/gold/graph_input/edges")
    val vertexMap = stations.select($"id", $"vertex_id").as[(String,Long)].collect().toMap
    val vertexRDD = stations.select($"vertex_id", $"id").rdd.map(r => (r.getLong(0), r.getString(1)))
    val sourceMap = stations.select($"id".as("src"), $"vertex_id".as("src_id"))
    val targetMap = stations.select($"id".as("dst"), $"vertex_id".as("dst_id"))
    val indexed = links.join(sourceMap,"src").join(targetMap,"dst")
    val edgeRDD = indexed.select("src_id","dst_id","weight").rdd.map(r => Edge(r.getLong(0),r.getLong(1),r.getLong(2)))
    val graph = Graph(vertexRDD,edgeRDD).cache()
    val vertexCount = graph.vertices.count()
    val edgeCount = graph.edges.count()
    println("=== GRAPHX: MODELE ORIENTE STATIONS-TRAJETS ===")
    println(s"vertices=$vertexCount edges=$edgeCount")
    val degrees = graph.degrees.map { case (id, degree) => (id, degree) }.toDF("vertex_id","graphx_degree")
    val prStart = System.nanoTime()
    val pr = PageRank.run(graph,10,0.15)
    val ranks = pr.vertices.toDF("vertex_id","graphx_pagerank").cache()
    ranks.count()
    val prSeconds = (System.nanoTime()-prStart)/1e9
    val rankSum = ranks.agg(sum("graphx_pagerank")).first().getDouble(0)
    val normalized = ranks.withColumn("graphx_pagerank_normalized",$"graphx_pagerank"/lit(rankSum))
    val cc = graph.connectedComponents().vertices.toDF("vertex_id","component_id")
    val refs = stations.orderBy("vertex_id").select("city","vertex_id","id").collect().groupBy(_.getString(0)).toSeq.sortBy(_._1).flatMap(_._2.take(2))
    val landmarks = refs.map(_.getLong(1))
    println("=== STATIONS DE REFERENCE POUR SHORTEST PATHS (2 PAR VILLE) ===")
    refs.foreach(r => println(s"${r.getString(0)}: ${r.getString(2)} (VertexId=${r.getLong(1)})"))
    val shortest = ShortestPaths.run(graph,landmarks).vertices.map { case (id, distances) => (id,distances.map { case(k,v) => (k.toString,v) }) }.toDF("vertex_id","hops_to_references")
    val metrics = stations.join(degrees,Seq("vertex_id"),"left").na.fill(0,Seq("graphx_degree"))
      .join(normalized,"vertex_id").join(cc,"vertex_id").join(shortest,"vertex_id")
    println("=== GRAPHX PAGERANK: 10 ITERATIONS RESET=0.15 ===")
    metrics.orderBy(desc("graphx_pagerank")).select("id","city","graphx_degree","graphx_pagerank","component_id","hops_to_references").show(12,false)
    metrics.withColumn("result_type",lit("graphx_metrics")).write.mode("overwrite").partitionBy("city","result_type").parquet(root+"lake/gold/graph_analysis/graphx")
    val gf = spark.read.parquet(root+"lake/gold/graph_analysis/degrees_pagerank").select("id","degree","pagerank_normalized")
    val comparison = metrics.join(gf,"id")
      .withColumn("degree_difference",$"graphx_degree"-$"degree")
      .withColumn("pagerank_abs_difference",abs($"graphx_pagerank_normalized"-$"pagerank_normalized"))
    println("=== COMPARAISON GRAPHFRAMES / GRAPHX: MEME GRAPHE, 10 ITERATIONS ===")
    comparison.select("id","degree","graphx_degree","degree_difference","pagerank_normalized","graphx_pagerank_normalized","pagerank_abs_difference").orderBy(desc("pagerank_abs_difference")).show(12,false)
    comparison.withColumn("result_type",lit("comparison")).write.mode("overwrite").partitionBy("city","result_type").parquet(root+"lake/gold/graph_analysis/comparison")
    val mismatch = comparison.filter($"degree_difference" =!= 0).count()
    val maxdiff = comparison.agg(max("pagerank_abs_difference")).first().getDouble(0)
    val components = metrics.select("component_id").distinct().count()
    val totalSeconds = (System.nanoTime()-started)/1e9
    val json = s"""{"vertices":$vertexCount,"edges":$edgeCount,"components":$components,"iterations":10,"reset_probability":0.15,"degree_mismatches":$mismatch,"pagerank_max_abs_difference":$maxdiff,"graphx_pagerank_seconds":$prSeconds,"total_seconds":$totalSeconds}"""
    Files.write(Paths.get(root+"evidence/graphx_results.json"),json.getBytes(StandardCharsets.UTF_8))
    println("GRAPHX_RESULT_JSON "+json)
  }
}
PedaliGraphX.run(spark)
spark.stop()
System.exit(0)
