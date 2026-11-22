"""Partie 1 : SparkSession connectee au Master + informations du cluster."""
import time
from common import get_spark

spark = get_spark("EMSI-BigData-Part1")
sc = spark.sparkContext
# attendre l'enregistrement des executors (4 coeurs attendus), 30 s maximum
for _ in range(30):
    if sc.defaultParallelism >= 4:
        break
    time.sleep(1)
print("=" * 60)
print("Version de Spark      :", spark.version)
print("Master                :", sc.master)
print("appName               :", sc.appName)
print("defaultParallelism    :", sc.defaultParallelism, "(coeurs disponibles)")
print("Spark UI (driver)     :", sc.uiWebUrl)
print("=" * 60)
spark.stop()
