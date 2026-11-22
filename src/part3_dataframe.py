"""Partie 3 : Spark SQL et DataFrames (schema explicite, jointure, UDF, Catalyst, Parquet)."""
import time
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType, IntegerType)
from common import get_spark

HIST = "s3a://lake/bronze/history/orders_history.jsonl"
RESTO = "s3a://lake/bronze/history/restaurants.json"
SILVER = "s3a://lake/silver/orders_history/"

spark = get_spark("EMSI-BigData-Part3-DataFrame")

# 1. Schemas explicites (pas d'inference)
orders_schema = StructType([
    StructField("order_id", StringType()), StructField("restaurant_id", StringType()),
    StructField("customer_id", StringType()), StructField("city", StringType()),
    StructField("status", StringType()), StructField("amount_mad", DoubleType()),
    StructField("items_count", IntegerType()), StructField("distance_km", DoubleType()),
    StructField("courier_id", StringType()), StructField("event_time", StringType()),
])
resto_schema = StructType([
    StructField("restaurant_id", StringType()), StructField("name", StringType()),
    StructField("city", StringType()), StructField("category", StringType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
])
orders = (spark.read.schema(orders_schema).json(HIST)
          .withColumn("event_time", F.to_timestamp("event_time")))
# restaurants.json : tableau JSON -> multiLine=true (retirer si le fichier est en JSON Lines)
restos = (spark.read.schema(resto_schema).option("multiLine", True).json(RESTO)
          .withColumnRenamed("city", "restaurant_city"))
print("Commandes (evenements) :", orders.count(), "| Restaurants :", restos.count())

# 2a. CA par ville - API DataFrame
t0 = time.time()
ca_df = (orders.filter(F.col("status") == "DELIVERED").groupBy("city")
         .agg(F.round(F.sum("amount_mad"), 2).alias("ca_total"),
              F.round(F.avg("amount_mad"), 2).alias("panier_moyen")).orderBy("city"))
ca_df.show()
t_df = time.time() - t0
t0 = time.time(); ca_df.collect(); t_df_warm = time.time() - t0
print(f"[TEMPS] DataFrame CA par ville : a froid {t_df:.2f} s | a chaud {t_df_warm:.2f} s")

# 2b. Meme calcul en SQL
orders.createOrReplaceTempView("orders")
t0 = time.time()
spark.sql("""SELECT city, ROUND(SUM(amount_mad),2) AS ca_total FROM orders
             WHERE status='DELIVERED' GROUP BY city ORDER BY city""").show()
t_sql = time.time() - t0

# 3. Jointure avec le referentiel : CA par categorie et par ville
joined = orders.filter("status = 'DELIVERED'").join(restos, "restaurant_id", "left")
ca_cat = (joined.groupBy("city", "category").agg(F.round(F.sum("amount_mad"), 2).alias("ca"))
          .orderBy("city", F.desc("ca")))
ca_cat.show(30, truncate=False)

# 4. UDF vs when/otherwise
def band(d):
    if d is None: return None
    return "court" if d < 2 else ("moyen" if d <= 5 else "long")
distance_band_udf = F.udf(band, StringType())

t0 = time.time()
orders.withColumn("band", distance_band_udf("distance_km")).groupBy("band").count().show()
t_udf = time.time() - t0

band_expr = (F.when(F.col("distance_km") < 2, "court")
             .when(F.col("distance_km") <= 5, "moyen").otherwise("long"))
t0 = time.time()
orders.withColumn("band", band_expr).groupBy("band").count().show()
t_when = time.time() - t0

# 5. Silver : nettoye (dedoublonne, colonnes enrichies), partitionne par city
silver = (orders.dropDuplicates(["order_id", "status"]).withColumn("distance_band", band_expr)
          .join(F.broadcast(restos.select("restaurant_id", "category")), "restaurant_id", "left"))
silver.write.mode("overwrite").partitionBy("city").parquet(SILVER)
print("Silver ecrit dans", SILVER)

# 6. explain(True) : plan logique, plan optimise (Catalyst), plan physique
print("\n===== explain(True) - jointure (broadcast automatique : 200 lignes) =====")
joined.groupBy("city", "category").agg(F.sum("amount_mad")).explain(True)
print("\n===== explain(True) - SortMergeJoin force (broadcast desactive) =====")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
orders.join(restos, "restaurant_id").groupBy("city", "category").agg(F.sum("amount_mad")).explain(True)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")

# 7. Temps mesures (a reporter dans le rapport avec le temps RDD de la Partie 2)
print("\n=== TEMPS ===")
print(f"DataFrame CA par ville : {t_df:.2f} s | SQL : {t_sql:.2f} s")
print(f"UDF Python : {t_udf:.2f} s | when/otherwise : {t_when:.2f} s")
input("Appuyez sur Entree pour terminer (Spark UI reste accessible pour les captures)...")
spark.stop()

