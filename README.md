# Plateforme Big Data pour un SaaS multi-tenant

**Projet académique :** Écosystème Big Data 2 – EMSI  
**Année universitaire :** 2026–2027  
**Niveau :** 5ème année – Ingénierie  
**Technologies :** Apache Spark, Kafka, MinIO, Delta Lake, GraphFrames et GraphX.

## 1. Présentation du projet

Ce projet consiste à concevoir une plateforme Big Data permettant de collecter, traiter, stocker et analyser les activités d'une application SaaS multi-tenant.

La plateforme exploite le traitement distribué avec Apache Spark, l'ingestion des événements en temps réel avec Apache Kafka et le stockage objet avec MinIO. Elle met également en œuvre une architecture de données Bronze, Silver et Gold, ainsi que l'analyse des relations avec GraphFrames et GraphX.

## 2. Architecture technique

| Composant | Version / technologie | Rôle |
|---|---|---|
| Apache Spark | 3.5.1 | Traitement distribué |
| Apache Kafka | 3.7.0 | Ingestion des événements |
| MinIO | Image Chainguard | Stockage objet S3 |
| Delta Lake | 3.2.0 (package compatible Spark 3.5) | Tables transactionnelles |
| GraphFrames | 0.8.4 | Analyse des graphes avec PySpark |
| GraphX | Spark 3.5.1 | Analyse des graphes avec Scala |
| Python | Image Python de Spark et environnement local | Développement |
| Streamlit | 1.68.0 | Tableau de bord |
| PyVis | 0.3.2 | Visualisation des graphes |

**Configuration du cluster Spark :**
- Un Spark Master.
- Deux Spark Workers.
- Deux cœurs et 2 Go de mémoire par Worker.
- Un environnement Jupyter pour exécuter les traitements.
- Un broker Kafka en mode KRaft.
- Un service MinIO pour le stockage.

## 3. Structure du dépôt

```text
bigdata-saas/
│
├── dashboard/
│   └── app.py
│
├── data/
│   └── restaurants.json
│
├── jupyter/
│   └── Dockerfile
│
├── rapport/
│   └── partie4_resultats_et_captures.txt
│
├── src/
│   ├── common.py
│   ├── generate_restaurants.py
│   ├── producer.py
│   ├── part1_session.py
│   ├── part2_rdd.py
│   ├── part3_dataframe.py
│   ├── part4_streaming.py
│   ├── part5_pipeline.py
│   ├── part6_graph.py
│   ├── part6_graphx.scala
│   └── test_graphframes.py
│
├── Partie5.md
├── docker-compose.yml
├── .gitignore
└── README.md
```

## 4. Prérequis

- Docker Desktop avec Docker Compose.
- Git.
- PowerShell sous Windows.
- Un accès Internet lors du premier téléchargement des images Docker et des dépendances Maven.

Les fichiers JAR Hadoop AWS et AWS SDK sont utilisés pour l'accès à MinIO avec S3A. Ils sont placés dans le dossier local `jars/`, qui n'est pas versionné dans Git.

Dépendances utilisées :
- `hadoop-aws` 3.3.4
- `aws-java-sdk-bundle` 1.12.262
- `wildfly-openssl` 1.0.7.Final

## 5. Démarrage de l'environnement

Depuis la racine du projet :

```powershell
docker compose up -d --build
```

Vérifier les conteneurs :

```powershell
docker compose ps
```

Interfaces disponibles :

| Interface | Adresse |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark Worker 1 | http://localhost:8081 |
| Spark Worker 2 | http://localhost:8082 |
| Jupyter | http://localhost:8888 |
| MinIO Console | http://localhost:9001 |

Le service `kafka-init` crée automatiquement le topic `orders` avec trois partitions.

## 6. Exécution des parties

Les commandes suivantes sont à exécuter depuis PowerShell, à la racine du projet.

### Partie 1 – Initialisation de Spark

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --py-files /workspace/src/common.py /workspace/src/part1_session.py
```

### Partie 2 – Traitement avec les RDD

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --py-files /workspace/src/common.py /workspace/src/part2_rdd.py
```

### Partie 3 – DataFrames et Spark SQL

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --py-files /workspace/src/common.py /workspace/src/part3_dataframe.py
```

### Partie 4 – Spark Structured Streaming et Kafka

Cette partie lit les événements du topic `orders`, les traite avec Spark Structured Streaming et utilise des sorties Console et Bronze.

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 --jars /workspace/jars/org.apache.hadoop_hadoop-aws-3.3.4.jar,/workspace/jars/com.amazonaws_aws-java-sdk-bundle-1.12.262.jar --py-files /workspace/src/common.py /workspace/src/part4_streaming.py
```

### Partie 5 – Pipeline Big Data et Delta Lake

Cette partie met en œuvre l'ingestion Kafka, le nettoyage des données, le stockage Silver en Parquet et les agrégations Gold en Delta Lake.

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 --jars /workspace/jars/org.apache.hadoop_hadoop-aws-3.3.4.jar,/workspace/jars/com.amazonaws_aws-java-sdk-bundle-1.12.262.jar --conf spark.jars.ivy=/tmp/ivy /workspace/src/part5_pipeline.py
```

### Partie 6 – Analyse des graphes avec GraphFrames

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages graphframes:graphframes:0.8.4-spark3.5-s_2.12 --jars /workspace/jars/org.apache.hadoop_hadoop-aws-3.3.4.jar,/workspace/jars/com.amazonaws_aws-java-sdk-bundle-1.12.262.jar,/workspace/jars/org.wildfly.openssl_wildfly-openssl-1.0.7.Final.jar /workspace/src/part6_graph.py
```

### Partie 6 – Analyse des graphes avec GraphX

Le traitement Scala est exécuté avec `spark-shell` :

```powershell
docker exec -it jupyter /opt/spark/bin/spark-shell --master spark://spark-master:7077 --jars /workspace/jars/org.apache.hadoop_hadoop-aws-3.3.4.jar,/workspace/jars/com.amazonaws_aws-java-sdk-bundle-1.12.262.jar,/workspace/jars/org.wildfly.openssl_wildfly-openssl-1.0.7.Final.jar -i /workspace/src/part6_graphx.scala
```

**Remarque :** les commandes des parties 4 à 6 utilisent les dépendances Maven et les fichiers JAR locaux indiqués. Le premier lancement peut nécessiter le téléchargement des packages.

## 7. Stockage des données

Les données sont organisées selon l'architecture Medallion :

| Couche | Stockage | Contenu |
|---|---|---|
| Bronze | MinIO / JSON | Événements bruts |
| Silver | MinIO / Parquet | Données nettoyées et structurées |
| Gold | MinIO / Delta Lake et Parquet | KPI et résultats analytiques |

Le bucket principal est `lake`.

Les résultats des analyses de graphes sont exportés dans :

```text
lake/gold/graph_analysis/
```

Les traitements Streaming utilisent des checkpoints afin de conserver les informations nécessaires à la reprise des traitements.

## 8. Tableau de bord

Le tableau de bord Streamlit permet de consulter les résultats analytiques et les graphes exportés dans MinIO.

Pour lancer le tableau de bord depuis Windows, installer les dépendances :

```powershell
py -m pip install streamlit==1.68.0 boto3==1.44.23 pandas==3.1.2 pyarrow==26.0.1 pyvis==0.3.2
```

Puis exécuter :

```powershell
py -m streamlit run dashboard/app.py
```

## 9. Résultats attendus

Le projet permet notamment de :
- Traiter des événements avec les RDD et les DataFrames.
- Analyser les données avec Spark SQL.
- Ingestérer des événements en temps réel avec Kafka.
- Construire un pipeline Bronze, Silver et Gold.
- Effectuer des agrégations temporelles avec Structured Streaming.
- Stocker des données en Parquet et Delta Lake.
- Analyser les relations entre utilisateurs, rôles et ressources avec GraphFrames et GraphX.
- Comparer les résultats des analyses de graphes.
- Visualiser les résultats avec un tableau de bord interactif.

## 10. Auteurs et contexte académique

**Projet académique :** Écosystème Big Data 2  
**Établissement :** EMSI  
**Année universitaire :** 2026–2027  
**Filière :** Intelligence Artificielle et Science des Données
