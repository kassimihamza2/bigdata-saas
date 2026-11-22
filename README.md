# Plateforme Big Data SaaS multi-tenant - Jalon 1 (Parties 1 a 3)

EMSI 5e annee - Ecosysteme Big Data 2 - 2026/2027

## Versions
| Composant | Version |
|---|---|
| Spark (Master + 2 Workers, standalone) | 3.5.1 (image `apache/spark:3.5.1-python3`, Python 3.10) |
| Kafka (KRaft) | 3.7.0 (`apache/kafka:3.7.0`) |
| MinIO / mc | latest |
| hadoop-aws (S3A) | 3.3.4 (telecharge via `spark.jars.packages`) |
| Jupyter | JupyterLab + pyspark 3.5.1 (meme base que le cluster) |

## Lancement
```bash
docker compose up -d --build
docker compose logs kafka-init minio-init      # topic orders (3 partitions) + bucket lake
```
Interfaces : Spark Master http://localhost:8080 (2 workers ALIVE) | MinIO http://localhost:9001 (minioadmin/minioadmin) | Jupyter http://localhost:8888

## Donnees
```bash
pip install kafka-python
python src/generate_restaurants.py        # seulement si vous n'avez pas le restaurants.json officiel (le copier dans data/)
python src/producer.py --mode file --n 50000   # -> data/orders_history.jsonl
docker run --rm --network $(basename $PWD)_default -v $PWD/data:/data --entrypoint sh minio/mc -c \
 "mc alias set local http://minio:9000 minioadmin minioadmin && \
  mc cp /data/orders_history.jsonl local/lake/bronze/history/ && \
  mc cp /data/restaurants.json local/lake/bronze/history/ && \
  mc ls --recursive local/lake/"
```
(Si le nom du reseau differe : `docker network ls`.)

## Execution (dans le conteneur spark-master : meme Python que les workers)
```bash
SUBMIT="docker compose exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/ivy --conf spark.jars.packages=org.apache.hadoop:hadoop-aws:3.3.4 --py-files /workspace/src/common.py"
$SUBMIT /workspace/src/part1_session.py
$SUBMIT /workspace/src/part2_rdd.py        # Spark UI du driver : http://localhost:4040 (pendant l'execution)
$SUBMIT /workspace/src/part3_dataframe.py
```
Les scripts `part2` et `part3` attendent la touche Entree a la fin pour laisser la Spark UI (port 4040) ouverte et prendre les captures DAG / Stages / SQL.

Depuis Jupyter : `import sys; sys.path.append('/workspace/src'); from common import get_spark`.
