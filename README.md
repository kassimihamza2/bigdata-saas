# Plateforme Big Data pour un SaaS multi-tenant

**Projet académique :** Écosystème Big Data 2  
**Établissement :** EMSI – 5ème année  
**Année universitaire :** 2026–2027

## 1. Présentation

Ce projet consiste à concevoir une plateforme Big Data pour l'analyse des activités d'une application SaaS multi-tenant.

La solution repose sur Apache Spark, Apache Kafka, MinIO, Delta Lake, GraphFrames et GraphX. Elle permet de réaliser des traitements distribués, d'ingérer des événements en temps réel, de construire un Data Lake et d'analyser les relations entre les différentes entités.

Le projet est organisé en six parties couvrant l'ensemble du cycle de traitement des données.

## 2. Architecture technique

| Composant | Technologie | Utilisation |
|---|---|---|
| Traitement distribué | Apache Spark 3.5.1 | Calcul distribué |
| Cluster | Spark Standalone | Master et deux Workers |
| Ingestion | Apache Kafka 3.7.0 | Transport des événements |
| Stockage objet | MinIO | Data Lake compatible S3 |
| Formats de stockage | Parquet et Delta Lake | Stockage analytique |
| Analyse de graphes | GraphFrames et GraphX | Analyse des relations |
| Environnement de développement | JupyterLab | Exécution des traitements |
| Visualisation | Streamlit, Plotly et PyVis | Tableau de bord |

### Architecture du Data Lake

- **Bronze :** conservation des événements bruts.
- **Silver :** nettoyage, déduplication et enrichissement.
- **Gold :** stockage des indicateurs analytiques.
- **Graph Analysis :** stockage des résultats de l'analyse des graphes.

## 3. Structure du dépôt

```text
bigdata-saas/
├── dashboard/
│   └── app.py
├── data/
│   └── restaurants.json
├── jupyter/
│   └── Dockerfile
├── rapport/
│   └── partie4_resultats_et_captures.txt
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
├── docker-compose.yml
├── .gitignore
├── Partie5.md
└── README.md
```

## 4. Prérequis

- Docker Desktop et Docker Compose.
- Git.
- Python pour la génération locale des données et le tableau de bord.
- Ressources suffisantes pour exécuter les services Docker.

### Versions principales

| Composant | Version |
|---|---|
| Apache Spark | 3.5.1 |
| Apache Kafka | 3.7.0 |
| Scala | 2.12.18 |
| Java | OpenJDK 11 |
| GraphFrames | 0.8.4 |
| Hadoop AWS | 3.3.4 |
| Streamlit | 1.68.0 |
| Pandas | 3.1.2 |
| PyArrow | 26.0.1 |
| PyVis | 0.3.2 |
| Boto3 | 1.44.23 |

Les versions des bibliothèques Python et des dépendances Spark doivent être compatibles avec l'environnement d'exécution utilisé.

## 5. Installation et démarrage

Cloner le dépôt :

```powershell
git clone https://github.com/kassimihamza2/bigdata-saas.git
cd bigdata-saas
```

Construire et démarrer l'environnement :

```powershell
docker compose up -d --build
```

Vérifier les services :

```powershell
docker compose ps
```

Consulter les journaux :

```powershell
docker compose logs spark-master
docker compose logs kafka
```

### Interfaces

| Service | Adresse |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark Worker 1 | http://localhost:8081 |
| Spark Worker 2 | http://localhost:8082 |
| JupyterLab | http://localhost:8888 |
| MinIO Console | http://localhost:9001 |

Le topic Kafka `orders` est initialisé automatiquement avec trois partitions.

Les identifiants MinIO de démonstration sont définis dans `docker-compose.yml`. Ils doivent être sécurisés dans un environnement de production.

## 6. Génération des données

Générer les données des restaurants :

```powershell
python src/generate_restaurants.py
```

Générer l'historique des commandes :

```powershell
python src/producer.py --mode file --n 50000
```

Le générateur produit des événements correspondant au cycle de vie des commandes, avec une simulation de doublons et d'événements retardés.

Pour envoyer des événements vers Kafka :

```powershell
python src/producer.py --mode kafka --rate 20
```

## 7. Organisation des traitements

| Partie | Script | Description |
|---|---|---|
| 1 | `part1_session.py` | Initialisation et configuration Spark |
| 2 | `part2_rdd.py` | Traitement distribué avec les RDD |
| 3 | `part3_dataframe.py` | DataFrames, Spark SQL et optimisation |
| 4 | `part4_streaming.py` | Kafka et Structured Streaming |
| 5 | `part5_pipeline.py` | Pipeline streaming, MinIO et Delta Lake |
| 6 | `part6_graph.py` | Analyse avec GraphFrames |
| 6 | `part6_graphx.scala` | Analyse complémentaire avec GraphX |

Les scripts PySpark sont exécutés dans l'environnement Docker/Jupyter configuré pour communiquer avec le cluster Spark.

Les traitements nécessitent les dépendances correspondantes : connecteur Kafka, Hadoop AWS, Delta Lake et GraphFrames. Ces dépendances doivent être disponibles dans l'environnement Spark avant l'exécution des scripts concernés.

Le script Scala de la partie 6 utilise GraphX, inclus dans l'installation Spark.

## 8. Tableau de bord

Le tableau de bord permet de visualiser les données analytiques et les résultats de l'analyse des graphes stockés dans MinIO.

Installer les bibliothèques nécessaires :

```powershell
python -m pip install streamlit boto3 pandas pyarrow pyvis plotly
```

Lancer l'application :

```powershell
streamlit run dashboard/app.py
```

L'accès aux données nécessite une configuration MinIO correspondant à l'environnement Docker.

## 9. Organisation des données dans MinIO

Les traitements produisent les données dans le bucket `lake` :

```text
lake/
├── bronze/
│   └── orders_raw/
├── silver/
│   ├── orders_clean/
│   ├── kpi_cancellation_10min/
│   └── kpi_courier_sessions/
└── gold/
    ├── kpi_city_10min/
    └── graph_analysis/
```

Les données Silver sont notamment stockées en Parquet. Les indicateurs Gold incluent des données au format Delta Lake.

Les résultats de l'analyse des graphes comprennent les sommets, les relations, les degrés, les motifs, les composantes connexes, PageRank et les comparaisons GraphFrames/GraphX.

## 10. Documentation et expérimentations

Le rapport du projet présente les concepts théoriques et les expérimentations réalisées dans les six parties.

Les vérifications expérimentales comprennent :

- L'état du cluster Spark et de ses Workers.
- Les DAG et les stages des traitements.
- Les plans d'exécution avec `explain(True)`.
- Les micro-batches de Structured Streaming.
- Les données Bronze, Silver et Gold dans MinIO.
- L'historique Delta Lake.
- Les offsets Kafka et la reprise à partir des checkpoints.
- Les résultats GraphFrames et GraphX.
- Les exports Parquet et la comparaison des degrés.

## 11. Limites et perspectives

Le modèle multi-tenant de l'analyse des graphes utilise la ville comme séparation simulée des tenants, car les données sources ne contiennent pas d'identifiant de tenant explicite.

Cette hypothèse doit être prise en compte dans l'interprétation des résultats de contrôle inter-tenant.

Une évolution possible consiste à intégrer un véritable identifiant de tenant et à renforcer les mécanismes d'isolation des données.

## 12. Dépôt

**GitHub :** https://github.com/kassimihamza2/bigdata-saas

**Projet :** Écosystème Big Data 2 – EMSI – Année universitaire 2026–2027.