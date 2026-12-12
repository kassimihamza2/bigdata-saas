
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from graphframes import GraphFrame
from functools import reduce

# --------------------------------------------------
# PARTIE 6 : ANALYSE DE GRAPHE MULTI-TENANT
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("Part6_GraphFrames")
    .master("spark://spark-master:7077")
    .config("spark.driver.host", "jupyter")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.executor.memory", "1g")
    .config("spark.jars.ivy", "/tmp/ivy")
    .config("spark.executor.extraClassPath", "/workspace/jars/*")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BASE = "s3a://lake/gold/graph_analysis"

try:
    # 1. Lecture des données
    events = spark.read.json("/workspace/data/orders_history.jsonl")
    restaurants = (
    spark.read
    .option("multiLine", "true")
    .json("/workspace/data/restaurants.json")
)

    print("\n=== DONNEES SOURCE ===")
    print("Evenements :", events.count())
    print("Restaurants :", restaurants.count())

    # 2. Utilisateurs : clients et livreurs
    customers = (
        events.select("city", "customer_id")
        .distinct()
        .withColumnRenamed("city", "tenant_id")
        .withColumnRenamed("customer_id", "original_id")
        .withColumn("type", F.lit("USER"))
        .withColumn("role_type", F.lit("CUSTOMER"))
    )

    couriers = (
        events.select("city", "courier_id")
        .distinct()
        .withColumnRenamed("city", "tenant_id")
        .withColumnRenamed("courier_id", "original_id")
        .withColumn("type", F.lit("USER"))
        .withColumn("role_type", F.lit("COURIER"))
    )

    users = customers.unionByName(couriers).withColumn(
        "id", F.concat_ws("|", "tenant_id", "original_id")
    )

    # 3. Rôles simulés par tenant
    roles = (
        users.select("tenant_id", "role_type")
        .distinct()
        .withColumn("id", F.concat_ws("|", "tenant_id",
                                      F.concat(F.lit("ROLE_"), F.col("role_type"))))
        .withColumn("type", F.lit("ROLE"))
    )

    # 4. Ressources : restaurants
    resources = (
        restaurants.select("city", "restaurant_id")
        .distinct()
        .withColumnRenamed("city", "tenant_id")
        .withColumn("id", F.concat_ws("|", "tenant_id", "restaurant_id"))
        .withColumn("type", F.lit("RESOURCE"))
    )

    # 5. Construction des sommets
    user_vertices = users.select("id", "tenant_id", "type")
    role_vertices = roles.select("id", "tenant_id", "type")
    resource_vertices = resources.select("id", "tenant_id", "type")

    vertices = (
        user_vertices
        .unionByName(role_vertices)
        .unionByName(resource_vertices)
        .dropDuplicates(["id"])
        .cache()
    )

    # 6. Relations USER -> ROLE
    has_role = (
        users.alias("u")
        .join(roles.alias("r"),
              (F.col("u.tenant_id") == F.col("r.tenant_id")) &
              (F.col("u.role_type") == F.col("r.role_type")))
        .select(
            F.col("u.id").alias("src"),
            F.col("r.id").alias("dst"),
            F.col("u.tenant_id").alias("tenant_id")
        )
        .withColumn("relationship", F.lit("HAS_ROLE"))
    )

    # 7. Relations ROLE -> RESOURCE (accès simulés dans la même ville)
    can_access = (
        roles.alias("r")
        .join(resources.alias("res"),
              F.col("r.tenant_id") == F.col("res.tenant_id"))
        .select(
            F.col("r.id").alias("src"),
            F.col("res.id").alias("dst"),
            F.col("r.tenant_id").alias("tenant_id")
        )
        .withColumn("relationship", F.lit("CAN_ACCESS"))
    )

    edges = has_role.unionByName(can_access).cache()

    # 8. GraphFrame
    graph = GraphFrame(vertices, edges)

    print("\n=== MODELE DU GRAPHE ===")
    print("Sommets :", graph.vertices.count())
    print("Relations :", graph.edges.count())

    print("\nSommets par tenant :")
    vertices.groupBy("tenant_id", "type").count().orderBy(
        "tenant_id", "type"
    ).show(100, False)

    print("\nRelations par tenant :")
    edges.groupBy("tenant_id", "relationship").count().orderBy(
        "tenant_id", "relationship"
    ).show(100, False)

    # 9. Motif USER -> ROLE -> RESOURCE
    motif = (
        graph.find("(u)-[a]->(r); (r)-[b]->(res)")
        .filter(
            "a.relationship = 'HAS_ROLE' AND "
            "b.relationship = 'CAN_ACCESS' AND "
            "u.tenant_id = r.tenant_id AND "
            "r.tenant_id = res.tenant_id"
        )
        .select(
            F.col("u.id").alias("user_id"),
            F.col("u.tenant_id").alias("tenant_id"),
            F.col("r.id").alias("role_id"),
            F.col("res.id").alias("resource_id")
        )
        .cache()
    )

    print("\n=== MOTIF USER-ROLE-RESOURCE ===")
    print("Nombre de chemins :", motif.count())
    motif.show(10, False)

    # 10. Degrés
    indegrees = graph.inDegrees
    outdegrees = graph.outDegrees

    print("\n=== IN-DEGREES ===")
    indegrees.show(10, False)

    print("\n=== OUT-DEGREES ===")
    outdegrees.show(10, False)

    # 11. Vérification de l'isolation multi-tenant
    source_tenants = vertices.select(
        F.col("id").alias("src"),
        F.col("tenant_id").alias("source_tenant")
    )
    destination_tenants = vertices.select(
        F.col("id").alias("dst"),
        F.col("tenant_id").alias("destination_tenant")
    )

    cross_tenant = (
        edges.join(source_tenants, "src")
        .join(destination_tenants, "dst")
        .filter(F.col("source_tenant") != F.col("destination_tenant"))
    )

    print("\n=== VALIDATION ISOLATION ===")
    print("Relations inter-tenants :", cross_tenant.count())

    # 12. Indicateurs par utilisateur
    user_degrees = (
        outdegrees.join(
            user_vertices.select("id", "tenant_id"),
            "id"
        )
        .withColumnRenamed("outDegree", "number_of_relations")
    )

    alerts = user_degrees.filter(F.col("number_of_relations") > 1)

    print("\n=== UTILISATEURS AVEC PLUSIEURS RELATIONS ===")
    alerts.show(20, False)

    # 13. Exports Parquet
    vertices.write.mode("overwrite").parquet(BASE + "/vertices")
    edges.write.mode("overwrite").parquet(BASE + "/edges")
    motif.write.mode("overwrite").parquet(BASE + "/motifs")
    indegrees.write.mode("overwrite").parquet(BASE + "/in_degrees")
    outdegrees.write.mode("overwrite").parquet(BASE + "/out_degrees")
    alerts.write.mode("overwrite").parquet(BASE + "/alerts")

    print("\n=== EXPORTS TERMINES ===")
    print("Emplacement :", BASE)

finally:
    spark.stop()
