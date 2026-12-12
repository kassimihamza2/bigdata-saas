from pyspark.sql import SparkSession
from graphframes import GraphFrame

spark = (
    SparkSession.builder
    .appName("Test_GraphFrames")
    .getOrCreate()
)

vertices = spark.createDataFrame([
    ("u1", "USER"),
    ("r1", "ROLE"),
    ("res1", "RESOURCE")
], ["id", "type"])

edges = spark.createDataFrame([
    ("u1", "r1", "HAS_ROLE"),
    ("r1", "res1", "CAN_ACCESS")
], ["src", "dst", "relationship"])

g = GraphFrame(vertices, edges)

print("Nombre de sommets :", g.vertices.count())
print("Nombre de relations :", g.edges.count())

g.find("(u)-[a]->(r); (r)-[b]->(res)") \
    .filter("a.relationship = 'HAS_ROLE' AND b.relationship = 'CAN_ACCESS'") \
    .show(truncate=False)

spark.stop()
