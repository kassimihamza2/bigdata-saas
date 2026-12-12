import streamlit as st
import streamlit.components.v1 as components
import boto3
import pandas as pd
import pyarrow.parquet as pq
import zipfile
from io import BytesIO
from pyvis.network import Network

st.set_page_config(page_title="Big Data - Graph Analytics", page_icon="🔗", layout="wide")

st.title("🔗 Dashboard — Graph Analytics")
st.caption("Analyse des relations entre utilisateurs, rôles et ressources | GraphFrames & GraphX")

@st.cache_resource
def get_s3():
    return boto3.client(
        "s3",
        endpoint_url="http://localhost:9000",
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin"
    )

@st.cache_data(ttl=300)
def load_folder(folder):
    s3 = get_s3()
    paginator = s3.get_paginator("list_objects_v2")
    tables = []

    for page in paginator.paginate(
        Bucket="lake",
        Prefix=f"gold/graph_analysis/{folder}/"
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet"):
                response = s3.get_object(Bucket="lake", Key=key)
                table = pq.read_table(BytesIO(response["Body"].read()))
                tables.append(table.to_pandas())

    if not tables:
        return pd.DataFrame()

    return pd.concat(tables, ignore_index=True)

try:
    with st.spinner("Chargement des données depuis MinIO..."):
        vertices = load_folder("vertices")
        edges = load_folder("edges")
        indeg = load_folder("in_degrees")
        outdeg = load_folder("out_degrees")
        components_df = load_folder("graphx_components")
        pagerank_df = load_folder("graphx_pagerank")
        comparison = load_folder("degree_comparison")

    if vertices.empty or edges.empty:
        st.error("Les données vertices ou edges sont absentes.")
        st.stop()

except Exception as e:
    st.error(f"Erreur de connexion ou de lecture MinIO : {e}")
    st.stop()

cities = sorted(vertices["tenant_id"].dropna().unique().tolist())
city = st.sidebar.selectbox("Sélectionner une ville / tenant", cities)

st.sidebar.markdown("---")
st.sidebar.write("**Source :** MinIO")
st.sidebar.write("**Bucket :** lake")
st.sidebar.write("**Dossier :** gold/graph_analysis")

v_city = vertices[vertices["tenant_id"] == city].copy()
e_city = edges[edges["tenant_id"] == city].copy()

total_vertices = len(vertices)
total_edges = len(edges)
users = int((v_city["type"] == "USER").sum())
roles = int((v_city["type"] == "ROLE").sum())
resources = int((v_city["type"] == "RESOURCE").sum())

st.subheader(f"Vue générale — {city}")

c1, c2, c3, c4 = st.columns(4)
c1.metric("Vertices", f"{total_vertices:,}")
c2.metric("Edges", f"{total_edges:,}")
c3.metric("Utilisateurs", f"{users:,}")
c4.metric("Rôles / Ressources", f"{roles} / {resources}")

st.caption(f"Ville sélectionnée : {len(v_city):,} vertices et {len(e_city):,} edges.")

st.divider()
st.subheader("1. Répartition des vertices")

counts = (
    v_city.groupby("type")
    .size()
    .reset_index(name="Nombre")
    .sort_values("Nombre", ascending=False)
)
left, right = st.columns(2)

with left:
    st.bar_chart(counts.set_index("type"))

with right:
    st.dataframe(counts, use_container_width=True, hide_index=True)

st.subheader("2. Types de relations")
rel_counts = (
    e_city.groupby("relationship")
    .size()
    .reset_index(name="Nombre")
)
st.dataframe(rel_counts, use_container_width=True, hide_index=True)

st.divider()
st.subheader("3. Graphe interactif")

st.info(
    "Visualisation échantillonnée pour garder une navigation fluide. "
    "Les indicateurs numériques ci-dessus utilisent les données complètes de la ville."
)

max_users = min(30, users)
max_resources = min(30, resources)

col_a, col_b = st.columns(2)
with col_a:
    user_limit = st.slider("Nombre d'utilisateurs affichés", 5, max(5, max_users), max_users)
with col_b:
    resource_limit = st.slider("Nombre de ressources affichées", 5, max(5, max_resources), max_resources)

user_nodes = v_city[v_city["type"] == "USER"].sort_values("id").head(user_limit)
role_nodes = v_city[v_city["type"] == "ROLE"]
resource_nodes = v_city[v_city["type"] == "RESOURCE"].sort_values("id").head(resource_limit)

visible = pd.concat([user_nodes, role_nodes, resource_nodes], ignore_index=True)
visible_ids = set(visible["id"].tolist())

visible_edges = e_city[
    e_city["src"].isin(visible_ids) & e_city["dst"].isin(visible_ids)
]

net = Network(
    height="620px",
    width="100%",
    directed=True,
    bgcolor="#ffffff",
    font_color="#222222",
    cdn_resources="in_line"
)

colors = {
    "USER": "#4A90E2",
    "ROLE": "#F5A623",
    "RESOURCE": "#36A269"
}

for _, node in visible.iterrows():
    net.add_node(
        str(node["id"]),
        label=str(node["id"]).split("|")[-1],
        title=f'{node["type"]} — {node["id"]}',
        color=colors.get(node["type"], "#999999"),
        shape="dot",
        size=16
    )

for _, edge in visible_edges.iterrows():
    net.add_edge(
        str(edge["src"]),
        str(edge["dst"]),
        title=str(edge["relationship"]),
        label=str(edge["relationship"]),
        arrows="to"
    )

net.set_options("""
{
  "physics": {
    "enabled": true,
    "stabilization": {"iterations": 120},
    "barnesHut": {"gravitationalConstant": -3500}
  },
  "interaction": {
    "hover": true,
    "navigationButtons": true,
    "keyboard": true
  },
  "edges": {
    "font": {"size": 9, "align": "middle"},
    "smooth": {"type": "dynamic"}
  }
}
""")

components.html(net.generate_html(), height=650, scrolling=True)

st.caption(
    f"Graphe affiché : {len(visible)} vertices et {len(visible_edges)} edges."
)

st.divider()
st.subheader("4. Degrés entrants et sortants")

degree_city = v_city[["id", "type"]].merge(indeg, on="id", how="left")
degree_city = degree_city.merge(outdeg, on="id", how="left")
degree_city[["inDegree", "outDegree"]] = (
    degree_city[["inDegree", "outDegree"]].fillna(0).astype(int)
)

d1, d2 = st.columns(2)

with d1:
    st.markdown("**Top 10 — Degré entrant**")
    st.dataframe(
        degree_city.sort_values("inDegree", ascending=False).head(10),
        use_container_width=True,
        hide_index=True
    )

with d2:
    st.markdown("**Top 10 — Degré sortant**")
    st.dataframe(
        degree_city.sort_values("outDegree", ascending=False).head(10),
        use_container_width=True,
        hide_index=True
    )

st.divider()
st.subheader("5. Analyse GraphX")

comp_city = components_df[components_df["tenant_id"] == city]
pr_city = pagerank_df[pagerank_df["tenant_id"] == city]

g1, g2 = st.columns(2)
g1.metric("Composantes connexes", f"{comp_city['component'].nunique():,}")
g2.metric("Nœuds PageRank", f"{len(pr_city):,}")

st.markdown("**Top 10 PageRank**")
st.dataframe(
    pr_city.sort_values("pageRank", ascending=False).head(10),
    use_container_width=True,
    hide_index=True
)

st.warning(
    "Attention : PageRank est ici un indicateur structurel. "
    "Les valeurs élevées des utilisateurs ne prouvent pas une anomalie ; "
    "elles sont liées à la structure orientée du graphe et aux nœuds sans sorties."
)

st.divider()
st.subheader("6. Comparaison GraphFrames / GraphX")

comparison_city = comparison[
    comparison["id"].str.startswith(city + "|", na=False)
]

total_compared = len(comparison_city)
differences = int(
    ((~comparison_city["in_match"]) | (~comparison_city["out_match"])).sum()
)

q1, q2, q3 = st.columns(3)
q1.metric("Nœuds comparés", f"{total_compared:,}")
q2.metric("Différences", f"{differences:,}")
q3.metric(
    "Concordance",
    f"{100 * (total_compared - differences) / total_compared:.2f}%"
    if total_compared else "N/A"
)

st.dataframe(comparison_city.head(20), use_container_width=True, hide_index=True)

st.divider()
st.subheader("7. Informations et limites")

st.markdown("""
- Les données sont chargées depuis les exports Parquet de MinIO.
- Les villes servent de frontières de tenants simulées.
- Les rôles CUSTOMER et COURIER sont déduits des données sources.
- Les relations HAS_ROLE et CAN_ACCESS représentent un modèle RBAC simulé.
- L'absence de liens inter-tenants dans ce graphe ne constitue pas un audit réel de sécurité.
- PageRank et les degrés sont des indicateurs structurels, pas des preuves de fraude.
""")

st.success("Dashboard chargé avec succès depuis MinIO.")


st.divider()
st.subheader("8. Export des résultats Parquet")

st.markdown("""
Télécharger les résultats des analyses GraphFrames et GraphX
directement depuis MinIO. Les fichiers originaux restent inchangés.
""")

@st.cache_data(show_spinner=False, ttl=300)
def create_parquet_export():
    s3 = get_s3()
    prefix = "gold/graph_analysis/"
    archive_buffer = BytesIO()
    file_count = 0

    with zipfile.ZipFile(
        archive_buffer, mode="w", compression=zipfile.ZIP_DEFLATED
    ) as archive:

        paginator = s3.get_paginator("list_objects_v2")

        for page in paginator.paginate(
            Bucket="lake",
            Prefix=prefix
        ):
            for obj in page.get("Contents", []):
                key = obj["Key"]

                if key.endswith(".parquet"):
                    response = s3.get_object(
                        Bucket="lake",
                        Key=key
                    )

                    content = response["Body"].read()

                    relative_path = key.replace(prefix, "", 1)

                    archive.writestr(relative_path, content)
                    file_count += 1

    archive_buffer.seek(0)
    return archive_buffer.getvalue(), file_count


try:
    with st.spinner("Préparation des exports Parquet depuis MinIO..."):
        zip_data, parquet_count = create_parquet_export()

    col_export1, col_export2 = st.columns([2, 1])

    with col_export1:
        st.download_button(
            label="📦 Télécharger tous les exports Parquet",
            data=zip_data,
            file_name="Part6_Graph_Analysis_Parquet.zip",
            mime="application/zip",
            use_container_width=True
        )

    with col_export2:
        st.metric("Fichiers Parquet exportés", parquet_count)

    st.success(
        "Exports prêts : les fichiers Parquet de GraphFrames et GraphX "
        "sont disponibles dans l'archive ZIP."
    )

except Exception as e:
    st.error(f"Erreur pendant la préparation des exports : {e}")
