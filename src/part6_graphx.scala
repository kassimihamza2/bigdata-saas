import org.apache.spark.graphx._
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

println("=== PARTIE 6 : GRAPHX ===")

val base = "s3a://lake/gold/graph_analysis"

spark.sparkContext.hadoopConfiguration.set("fs.s3a.endpoint", "http://minio:9000")
spark.sparkContext.hadoopConfiguration.set("fs.s3a.access.key", "minioadmin")
spark.sparkContext.hadoopConfiguration.set("fs.s3a.secret.key", "minioadmin")
spark.sparkContext.hadoopConfiguration.set("fs.s3a.path.style.access", "true")
spark.sparkContext.hadoopConfiguration.set("fs.s3a.connection.ssl.enabled", "false")
spark.sparkContext.hadoopConfiguration.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

// 1. Lecture des donnees exportees par GraphFrames
val verticesDF = spark.read.parquet(base + "/vertices")
val edgesDF = spark.read.parquet(base + "/edges")

println("Sommets GraphFrames : " + verticesDF.count())
println("Relations GraphFrames : " + edgesDF.count())

// 2. Creation d'identifiants numeriques uniques
val localVertices = verticesDF
  .select("id", "tenant_id", "type")
  .distinct()
  .collect()
  .map(r => (r.getString(0), r.getString(1), r.getString(2)))
  .sortBy(_._1)

val idToLong = localVertices.zipWithIndex.map {
  case ((id, tenant, typ), index) => (id, index.toLong + 1L)
}.toMap

val longToInfo = localVertices.zipWithIndex.map {
  case ((id, tenant, typ), index) =>
    (index.toLong + 1L, (id, tenant, typ))
}.toMap

val vertexRDD = sc.parallelize(
  localVertices.zipWithIndex.map {
    case ((id, tenant, typ), index) =>
      (index.toLong + 1L, (id, tenant, typ))
  }.toSeq
)

val broadcastIds = sc.broadcast(idToLong)

val edgeRDD = edgesDF.rdd.map { row =>
  val src = broadcastIds.value(row.getAs[String]("src"))
  val dst = broadcastIds.value(row.getAs[String]("dst"))
  val relationship = row.getAs[String]("relationship")
  Edge(src, dst, relationship)
}

val graph = Graph(vertexRDD, edgeRDD)

println("=== GRAPHE GRAPHX ===")
println("Sommets : " + graph.vertices.count())
println("Relations : " + graph.edges.count())

// 3. Calcul des degres
val inRDD = graph.inDegrees
val outRDD = graph.outDegrees

val degreeSchema = StructType(Seq(
  StructField("id", StringType, false),
  StructField("tenant_id", StringType, false),
  StructField("type", StringType, false),
  StructField("inDegree", IntegerType, false)
))

val inDF = spark.createDataFrame(
  inRDD.map { case (vid, degree) =>
    val info = longToInfo(vid)
    Row(info._1, info._2, info._3, degree)
  },
  degreeSchema
)

val outSchema = StructType(Seq(
  StructField("id", StringType, false),
  StructField("tenant_id", StringType, false),
  StructField("type", StringType, false),
  StructField("outDegree", IntegerType, false)
))

val outDF = spark.createDataFrame(
  outRDD.map { case (vid, degree) =>
    val info = longToInfo(vid)
    Row(info._1, info._2, info._3, degree)
  },
  outSchema
)

println("=== IN-DEGREES GRAPHX ===")
inDF.orderBy(desc("inDegree")).show(10, false)

println("=== OUT-DEGREES GRAPHX ===")
outDF.orderBy(desc("outDegree")).show(10, false)

// 4. Connected Components
val components = graph.connectedComponents()

val componentSchema = StructType(Seq(
  StructField("id", StringType, false),
  StructField("tenant_id", StringType, false),
  StructField("component", LongType, false)
))

val componentsDF = spark.createDataFrame(
  components.vertices.map { case (vid, componentId) =>
    val info = longToInfo(vid)
    Row(info._1, info._2, componentId)
  },
  componentSchema
)

println("=== CONNECTED COMPONENTS ===")
componentsDF.groupBy("tenant_id")
  .agg(countDistinct("component").alias("components"))
  .show(false)

// 5. PageRank
val pageRankGraph = graph.pageRank(5)

val rankSchema = StructType(Seq(
  StructField("id", StringType, false),
  StructField("tenant_id", StringType, false),
  StructField("type", StringType, false),
  StructField("pageRank", DoubleType, false)
))

val pageRankDF = spark.createDataFrame(
  pageRankGraph.vertices.map { case (vid, rank) =>
    val info = longToInfo(vid)
    Row(info._1, info._2, info._3, rank)
  },
  rankSchema
)

println("=== TOP 10 PAGERANK ===")
pageRankDF.orderBy(desc("pageRank")).show(10, false)

// 6. Comparaison des degres GraphFrames / GraphX
val gfIn = spark.read.parquet(base + "/in_degrees")
  .select(col("id"), col("inDegree").alias("gf_in"))

val gxIn = inDF.select(col("id"), col("inDegree").alias("gx_in"))

val compareIn = gfIn.join(gxIn, Seq("id"), "full_outer")
  .na.fill(0, Seq("gf_in", "gx_in"))

val gfOut = spark.read.parquet(base + "/out_degrees")
  .select(col("id"), col("outDegree").alias("gf_out"))

val gxOut = outDF.select(col("id"), col("outDegree").alias("gx_out"))

val compareOut = gfOut.join(gxOut, Seq("id"), "full_outer")
  .na.fill(0, Seq("gf_out", "gx_out"))

val comparisonDF = compareIn.join(compareOut, Seq("id"), "full_outer")
  .na.fill(0, Seq("gf_in", "gx_in", "gf_out", "gx_out"))
  .withColumn("in_match", col("gf_in") === col("gx_in"))
  .withColumn("out_match", col("gf_out") === col("gx_out"))

println("=== COMPARAISON GRAPHFRAMES / GRAPHX ===")
comparisonDF.show(15, false)

println("Nombre de sommets avec degres entrants identiques : " +
  comparisonDF.filter(col("in_match")).count())

println("Nombre de sommets avec degres sortants identiques : " +
  comparisonDF.filter(col("out_match")).count())

println("Nombre de differences : " +
  comparisonDF.filter(not(col("in_match") && col("out_match"))).count())

// 7. Export des resultats GraphX
inDF.write.mode("overwrite").parquet(base + "/graphx_in_degrees")
outDF.write.mode("overwrite").parquet(base + "/graphx_out_degrees")
componentsDF.write.mode("overwrite").parquet(base + "/graphx_components")
pageRankDF.write.mode("overwrite").parquet(base + "/graphx_pagerank")
comparisonDF.write.mode("overwrite").parquet(base + "/degree_comparison")

println("=== EXPORTS GRAPHX TERMINES ===")
println("Emplacement : " + base)

