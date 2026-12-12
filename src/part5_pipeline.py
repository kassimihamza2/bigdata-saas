
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, IntegerType
)


# ============================================================
# 1. INITIALISATION SPARK AVEC DELTA LAKE ET MINIO
# ============================================================

spark = (
    SparkSession.builder
    .appName("Part5_Production_Pipeline")
    .master("spark://spark-master:7077")
    .config("spark.driver.host", "jupyter")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.executor.memory", "1g")
    .config("spark.jars.ivy", "/tmp/ivy")
    .config("spark.executor.extraClassPath", "/workspace/jars/*")

    # Configuration MinIO / S3A
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )

    # Configuration Delta Lake
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )

    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# 2. SCHEMA DES EVENEMENTS
# ============================================================

schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("restaurant_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount_mad", DoubleType(), True),
    StructField("items_count", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("courier_id", StringType(), True),
    StructField("event_time", StringType(), True)
])


# ============================================================
# 3. LECTURE KAFKA
# ============================================================

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "latest")
    .load()
)


# ============================================================
# 4. PARSING JSON ET CONVERSION TEMPORELLE
# ============================================================

events = (
    kafka_stream
    .select(
        F.from_json(
            F.col("value").cast("string"),
            schema
        ).alias("data")
    )
    .select("data.*")
    .withColumn(
        "event_time",
        F.to_timestamp("event_time")
    )
)


# ============================================================
# 5. WATERMARK ET DEDUPLICATION
# ============================================================

clean_events = (
    events
    .withWatermark("event_time", "10 minutes")
    .dropDuplicates(["order_id", "status"])
)


# ============================================================
# 6. LECTURE DU REFERENTIEL RESTAURANTS
# ============================================================

restaurants = (
    spark.read
    .option("multiLine", True)
    .json("s3a://lake/bronze/history/restaurants.json")
    .select(
        "restaurant_id",
        F.col("name").alias("restaurant_name"),
        F.col("city").alias("restaurant_city"),
        "category",
        "latitude",
        "longitude"
    )
)


# ============================================================
# 7. JOINTURE ET ENRICHISSEMENT
# ============================================================

enriched_events = (
    clean_events
    .join(restaurants, on="restaurant_id", how="left")
    .withColumn(
        "distance_band",
        F.when(F.col("distance_km") < 2, "court")
         .when(F.col("distance_km") <= 5, "moyen")
         .otherwise("long")
    )
    .withColumn("date", F.to_date("event_time"))
)


# ============================================================
# 8. TUMBLING WINDOW : KPI PAR VILLE (10 MINUTES)
# ============================================================

kpi_tumbling = (
    enriched_events
    .filter(F.col("status") == "DELIVERED")
    .groupBy(
        F.window("event_time", "10 minutes"),
        F.col("city")
    )
    .agg(
        F.count("order_id").alias("nombre_commandes"),
        F.sum("amount_mad").alias("chiffre_affaires")
    )
)


# ============================================================
# 9. SLIDING WINDOW : TAUX D'ANNULATION (10 MIN / 5 MIN)
# ============================================================

kpi_sliding = (
    enriched_events
    .filter(
        F.col("status").isin("DELIVERED", "CANCELLED")
    )
    .groupBy(
        F.window("event_time", "10 minutes", "5 minutes"),
        F.col("city")
    )
    .agg(
        F.count("*").alias("total_commandes"),
        F.sum(
            F.when(
                F.col("status") == "CANCELLED", 1
            ).otherwise(0)
        ).alias("commandes_annulees")
    )
    .withColumn(
        "taux_annulation",
        F.col("commandes_annulees")
        / F.col("total_commandes") * 100
    )
)


# ============================================================
# 10. SESSION WINDOW : ACTIVITE DES LIVREURS
# ============================================================

kpi_sessions = (
    enriched_events
    .filter(F.col("courier_id").isNotNull())
    .groupBy(
        F.session_window("event_time", "5 minutes"),
        F.col("courier_id")
    )
    .agg(
        F.min("event_time").alias("debut_session"),
        F.max("event_time").alias("fin_session")
    )
    .withColumn(
        "duree_minutes",
        (
            F.col("fin_session").cast("long")
            - F.col("debut_session").cast("long")
        ) / 60
    )
)


# ============================================================
# 11. SINK SILVER : PARQUET
# ============================================================

silver_query = (
    enriched_events
    .writeStream
    .queryName("silver_orders")
    .format("parquet")
    .outputMode("append")
    .option(
        "path",
        "s3a://lake/silver/orders_clean/"
    )
    .option(
        "checkpointLocation",
        "s3a://lake/silver/checkpoints/orders_clean_v2/"
    )
    .partitionBy("city", "date")
    .trigger(processingTime="10 seconds")
    .start()
)


# ============================================================
# 12. SINK GOLD : DELTA LAKE (TUMBLING KPI)
# ============================================================

gold_query = (
    kpi_tumbling
    .writeStream
    .queryName("gold_kpi_city_10min")
    .format("delta")
    .outputMode("append")
    .option(
        "path",
        "s3a://lake/gold/kpi_city_10min/"
    )
    .option(
        "checkpointLocation",
        "s3a://lake/gold/checkpoints/kpi_city_10min_v2/"
    )
    .trigger(processingTime="10 seconds")
    .start()
)


# ============================================================
# 13. STOCKAGE DU KPI SLIDING EN PARQUET
# ============================================================

sliding_query = (
    kpi_sliding
    .writeStream
    .queryName("kpi_cancellation")
    .format("parquet")
    .outputMode("append")
    .option(
        "path",
        "s3a://lake/silver/kpi_cancellation_10min/"
    )
    .option(
        "checkpointLocation",
        "s3a://lake/silver/checkpoints/kpi_cancellation_10min_v2/"
    )
    .trigger(processingTime="10 seconds")
    .start()
)


# ============================================================
# 14. STOCKAGE DES SESSIONS LIVREURS EN PARQUET
# ============================================================

sessions_query = (
    kpi_sessions
    .writeStream
    .queryName("kpi_courier_sessions")
    .format("parquet")
    .outputMode("append")
    .option(
        "path",
        "s3a://lake/silver/kpi_courier_sessions/"
    )
    .option(
        "checkpointLocation",
        "s3a://lake/silver/checkpoints/kpi_courier_sessions_v2/"
    )
    .trigger(processingTime="10 seconds")
    .start()
)


# ============================================================
# 15. SUIVI DES REQUETES
# ============================================================

print("Partie 5 : pipeline Spark demarre.")
print("Silver : Parquet")
print("Gold : Delta Lake")
print("KPIs : Tumbling, Sliding et Session")

spark.streams.awaitAnyTermination()
