
"""Partie 4 : Kafka Structured Streaming, Bronze et watermark."""

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, IntegerType
)
from common import get_spark

# 1. Schema explicite identique à la Partie 3
orders_schema = StructType([
    StructField("order_id", StringType()),
    StructField("restaurant_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("city", StringType()),
    StructField("status", StringType()),
    StructField("amount_mad", DoubleType()),
    StructField("items_count", IntegerType()),
    StructField("distance_km", DoubleType()),
    StructField("courier_id", StringType()),
    StructField("event_time", StringType()),
])

spark = get_spark("EMSI-BigData-Part4-Streaming")

# 2. Lecture du topic Kafka
kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "latest")
    .load()
)

# 3. Extraction du JSON brut et des metadonnees Kafka
raw_records = kafka_stream.select(
    F.col("value").cast("string").alias("raw_json"),
    F.col("timestamp").alias("kafka_timestamp"),
    F.col("partition"),
    F.col("offset")
)

# 4. Affichage des evenements bruts dans la console
query_console = (
    raw_records.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/checkpoints/part4_console")
    .trigger(processingTime="5 seconds")
    .start()
)

# 5. Sauvegarde Bronze dans MinIO
query_bronze = (
    raw_records.writeStream
    .format("json")
    .outputMode("append")
    .option("path", "s3a://lake/bronze/orders_raw/")
    .option("checkpointLocation", "s3a://lake/bronze/checkpoints/part4_bronze/")
    .trigger(processingTime="10 seconds")
    .start()
)

# 6. Conversion du JSON vers le schema de la Partie 3
events = (
    raw_records
    .select(F.from_json("raw_json", orders_schema).alias("data"))
    .select("data.*")
    .withColumn("event_time", F.to_timestamp("event_time"))
)

# 7. Agregation par ville et statut - mode complete
query_aggregation = (
    events.groupBy("city", "status")
    .count()
    .writeStream
    .format("console")
    .outputMode("complete")
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/checkpoints/part4_aggregation")
    .trigger(processingTime="10 seconds")
    .start()
)

# 8. Watermark de 10 minutes et fenetres temporelles
watermarked = events.withWatermark("event_time", "10 minutes")

window_counts = (
    watermarked
    .groupBy(
        F.window("event_time", "10 minutes"),
        "city",
        "status"
    )
    .count()
)

query_watermark = (
    window_counts.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/checkpoints/part4_watermark")
    .trigger(processingTime="10 seconds")
    .start()
)

print("Partie 4 demarree : Kafka -> Spark -> Console / MinIO Bronze")
print("Topic : orders | Watermark : 10 minutes")

spark.streams.awaitAnyTermination()
