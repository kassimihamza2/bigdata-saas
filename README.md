# Plateforme Big Data pour un SaaS multi-tenant

**Projet académique :** Écosystème Big Data 2 – EMSI  
**Année universitaire :** 2026–2027  
**Niveau :** 5ème année – Ingénierie  
**Filière :** Intelligence Artificielle et Science des Données

**Technologies principales :** Apache Spark, Apache Kafka, MinIO, Delta Lake, GraphFrames, GraphX et Streamlit.

---

## 1. Présentation du projet

Ce projet consiste à concevoir et développer une plateforme Big Data permettant de collecter, traiter, stocker et analyser les activités d'une application SaaS multi-tenant.

La plateforme repose sur Apache Spark pour le traitement distribué, Apache Kafka pour l'ingestion des événements en temps réel et MinIO pour le stockage objet compatible S3.

Elle met en œuvre une architecture de données Medallion (Bronze, Silver et Gold), des traitements batch et streaming, ainsi que l'analyse des relations entre utilisateurs, rôles et ressources à l'aide de GraphFrames et GraphX.

Le projet est organisé en six parties progressives, depuis la prise en main de Spark jusqu'à l'analyse des graphes.

## 2. Architecture technique

| Composant | Version / technologie | Rôle |
|---|---|---|
| Apache Spark | 3.5.1 | Traitement distribué |
| Scala | 2.12.18 | Développement GraphX |
| Java | OpenJDK 11.0.22 | Environnement d'exécution |
| Apache Kafka | 3.7.0 | Ingestion des événements |
| MinIO | Image Chainguard | Stockage objet compatible S3 |
| Delta Lake | 3.2.0 | Tables transactionnelles |
| GraphFrames | 0.8.4 | Analyse des graphes avec PySpark |
| GraphX | Spark 3.5.1 | Analyse des graphes avec Scala |
| Python | 3.8.10 dans Jupyter | Développement PySpark |
| Streamlit | 1.68.0 | Tableau de bord |
| PyVis | 0.3.2 | Visualisation interactive des graphes |

### Configuration du cluster Spark

- Un Spark Master.
- Deux Spark Workers.
- Deux cœurs CPU et 2 Go de mémoire par Worker.
- Un environnement Jupyter pour exécuter les traitements.
- Un broker Kafka en mode KRaft.
- Un service MinIO pour le stockage objet.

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
├── jars/
│   ├── hadoop-aws-3.3.4.jar
│   ├── aws-java-sdk-bundle-1.12.262.jar
│   └── wildfly-openssl-1.0.7.Final.jar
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

**Remarque :** le dossier `jars/` contient les dépendances locales nécessaires à l'accès MinIO avec S3A. Il est exclu du dépôt Git. Il doit donc être présent localement avec les fichiers JAR attendus avant l'exécution des traitements concernés.

## 4. Prérequis

- Docker Desktop avec Docker Compose.
- Git.
- Windows PowerShell.
- Connexion Internet pour le téléchargement initial des images Docker et des dépendances Maven.

### Dépendances Hadoop et AWS

Les traitements utilisant MinIO avec S3A nécessitent les fichiers suivants dans le dossier local `jars/` :

- Hadoop AWS 3.3.4.
- AWS Java SDK Bundle 1.12.262.
- WildFly OpenSSL 1.0.7.Final.

Les noms de fichiers attendus par les commandes sont :

```text
jars/
├── org.apache.hadoop_hadoop-aws-3.3.4.jar
├── com.amazonaws_aws-java-sdk-bundle-1.12.262.jar
└── org.wildfly.openssl_wildfly-openssl-1.0.7.Final.jar
```

Les dépendances Maven suivantes sont utilisées par les traitements concernés :

- `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`
- `io.delta:delta-spark_2.12:3.2.0`
- `graphframes:graphframes:0.8.4-spark3.5-s_2.12`

Delta Lake 3.2.0 a été vérifié avec Spark 3.5.1 : les dépendances Maven ont été résolues et une transaction Delta a été créée lors du test d'écriture.

## 5. Démarrage de l'environnement

Depuis la racine du projet, lancer :

```powershell
docker compose up -d --build
```

Vérifier l'état des conteneurs :

```powershell
docker compose ps
```

### Interfaces disponibles

| Interface | Adresse |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark Worker 1 | http://localhost:8081 |
| Spark Worker 2 | http://localhost:8082 |
| Jupyter | http://localhost:8888 |
| MinIO Console | http://localhost:9001 |

Le service `kafka-init` initialise automatiquement le topic Kafka `orders` avec trois partitions.

## 6. Exécution des six parties

Les commandes suivantes sont prévues pour être exécutées depuis Windows PowerShell, à la racine du projet, avec les conteneurs démarrés.

### Partie 1 – Initialisation de Spark

Cette partie permet de découvrir l'environnement Spark et de créer une session Spark.

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --py-files /workspace/src/common.py /workspace/src/part1_session.py
```

### Partie 2 – Traitement avec les RDD

Cette partie met en œuvre les transformations et actions RDD pour traiter les événements et produire des indicateurs analytiques.

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --py-files /workspace/src/common.py /workspace/src/part2_rdd.py
```

### Partie 3 – DataFrames et Spark SQL

Cette partie exploite les DataFrames et Spark SQL pour effectuer des analyses, comparer les traitements et examiner les plans d'exécution avec `explain(True)`.

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --py-files /workspace/src/common.py /workspace/src/part3_dataframe.py
```

### Partie 4 – Spark Structured Streaming et Kafka

Cette partie lit les événements du topic Kafka `orders`, les transforme avec Spark Structured Streaming et exploite les sorties Console et Bronze.

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 --jars /workspace/jars/org.apache.hadoop_hadoop-aws-3.3.4.jar,/workspace/jars/com.amazonaws_aws-java-sdk-bundle-1.12.262.jar --py-files /workspace/src/common.py /workspace/src/part4_streaming.py
```

### Partie 5 – Pipeline Big Data et Delta Lake

Cette partie met en œuvre le pipeline de traitement en temps réel :

- Ingestion des événements depuis Kafka.
- Nettoyage et structuration des données.
- Stockage Silver en Parquet.
- Agrégations et indicateurs Gold en Delta Lake.
- Gestion des checkpoints pour la reprise des traitements.

```powershell
docker exec -it jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 --jars /workspace/jars/org.apache.hadoop_hadoop-aws-3.3.4.jar,/workspace/jars/com.amazonaws_aws-java-sdk-bundle-1.12.262.jar --conf spark.jars.ivy=/tmp/ivy /workspace/src/part5_pipeline.py
```

### Partie 6 – Analyse des graphes avec GraphFrames

Cette partie construit un graphe à partir des relations entre utilisateurs, rôles et ressources. Elle utilise GraphFrames pour analyser les motifs, les degrés et les relations entre les entités.

```powershell
docker exec jupyter /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages graphframes:graphframes:0.8.4-spark3.5-s_2.12 --jars /workspace/jars/org.apache.hadoop_hadoop-aws-3.3.4.jar,/workspace/jars/com.amazonaws_aws-java-sdk-bundle-1.12.262.jar,/workspace/jars/org.wildfly.openssl_wildfly-openssl-1.0.7.Final.jar /workspace/src/part6_graph.py
```

### Partie 6 – Analyse des graphes avec GraphX

Le traitement GraphX est développé en Scala et exécuté avec `spark-shell`.

```powershell
docker exec -it jupyter /opt/spark/bin/spark-shell --master spark://spark-master:7077 --jars /workspace/jars/org.apache.hadoop_hadoop-aws-3.3.4.jar,/workspace/jars/com.amazonaws_aws-java-sdk-bundle-1.12.262.jar,/workspace/jars/org.wildfly.openssl_wildfly-openssl-1.0.7.Final.jar -i /workspace/src/part6_graphx.scala
```

**Remarque :** les traitements des parties 4 à 6 nécessitent les dépendances Maven et les fichiers JAR locaux indiqués. Le premier lancement peut prendre plus de temps en raison du téléchargement des packages.

Les traitements de streaming nécessitent également des événements disponibles dans le topic Kafka `orders`.

## 7. Stockage des données

La plateforme suit une architecture Medallion organisée en trois couches :

| Couche | Stockage | Contenu |
|---|---|---|
| Bronze | MinIO / JSON | Événements bruts |
| Silver | MinIO / Parquet | Données nettoyées et structurées |
| Gold | MinIO / Delta Lake et Parquet | KPI et résultats analytiques |

Le bucket principal utilisé est `lake`.

Les résultats des analyses de graphes sont exportés dans :

```text
lake/gold/graph_analysis/
```

Les traitements Streaming utilisent des checkpoints afin de conserver les informations nécessaires à la reprise des traitements après un arrêt.

## 8. Tableau de bord

Le tableau de bord développé avec Streamlit permet de consulter les résultats analytiques et de visualiser les graphes exportés dans MinIO.

### Installation des dépendances

Depuis PowerShell, à la racine du projet :

```powershell
py -m pip install streamlit==1.68.0 boto3==1.44.23 pandas==3.1.2 pyarrow==26.0.1 pyvis==0.3.2
```

### Lancement du tableau de bord

```powershell
py -m streamlit run dashboard/app.py
```

Le tableau de bord est ensuite accessible à l'adresse :

```text
http://localhost:8501
```

## 9. Résultats et fonctionnalités

Le projet permet notamment de :

- Découvrir et configurer un environnement Apache Spark distribué.
- Traiter les données avec les RDD.
- Réaliser des analyses avec les DataFrames et Spark SQL.
- Examiner les DAG, les stages et les plans d'exécution Spark.
- Ingestérer des événements en temps réel avec Kafka et Structured Streaming.
- Construire un pipeline de données Bronze, Silver et Gold.
- Réaliser des agrégations temporelles et gérer les checkpoints.
- Stocker les données en Parquet et Delta Lake.
- Analyser les relations entre utilisateurs, rôles et ressources avec GraphFrames et GraphX.
- Comparer les résultats des analyses de graphes.
- Exporter les résultats dans MinIO.
- Visualiser les résultats avec un tableau de bord interactif.

## 10. Contexte académique

**Projet :** Plateforme Big Data pour un SaaS multi-tenant  
**Module :** Écosystème Big Data 2  
**Établissement :** EMSI  
**Année universitaire :** 2026–2027  
**Niveau :** 5ème année – Ingénierie  
**Filière :** Intelligence Artificielle et Science des Données
