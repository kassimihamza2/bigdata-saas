"""Partie 2 : traitement batch avec SparkCore (RDD) sur orders_history.jsonl."""
import json, time
from operator import add
from common import get_spark

PATH = "s3a://lake/bronze/history/orders_history.jsonl"
spark = get_spark("EMSI-BigData-Part2-RDD")
sc = spark.sparkContext

# 1. Chargement + parsing (transformations lazy)
orders = sc.textFile(PATH, 4).map(json.loads)
# 2. filter : commandes livrees uniquement
delivered = orders.filter(lambda o: o["status"] == "DELIVERED")

# 3. CA total par ville (map + reduceByKey) - temps mesure pour la comparaison avec la Partie 3
t0 = time.time()
revenue = delivered.map(lambda o: (o["city"], o["amount_mad"])).reduceByKey(add)
rev = sorted(revenue.collect())
t_rev = time.time() - t0

# 4. Panier moyen par ville : (somme, nombre) en un seul passage
basket = (delivered.map(lambda o: (o["city"], (o["amount_mad"], 1)))
          .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
          .mapValues(lambda s: s[0] / s[1]))
avg = dict(basket.collect())

print("\n=== CA total et panier moyen par ville (MAD) ===")
print(f"{'Ville':<14}{'CA total':>16}{'Panier moyen':>16}")
for city, total in rev:
    print(f"{city:<14}{total:>16,.2f}{avg[city]:>16,.2f}")
print(f"\n[TEMPS] RDD - CA par ville : {t_rev:.2f} s")

# 5. Top 5 restaurants par nombre de commandes livrees
top5 = (delivered.map(lambda o: (o["restaurant_id"], 1)).reduceByKey(add)
        .takeOrdered(5, key=lambda kv: -kv[1]))
print("\n=== Top 5 restaurants (commandes livrees) ===")
for r, n in top5:
    print(r, n)

# 6. Lineage
print("\n=== Lineage (toDebugString) du CA par ville ===")
print(revenue.toDebugString().decode("utf-8"))
print("""
Transformations (lazy) : textFile, map, filter, reduceByKey, mapValues
Actions (declenchent un job) : collect, takeOrdered
""")
print("Spark UI : ouvrir", sc.uiWebUrl, "-> onglet Jobs / Stages / DAG Visualization")
input("Appuyez sur Entree pour terminer (laisse la Spark UI accessible pour les captures)...")
spark.stop()
