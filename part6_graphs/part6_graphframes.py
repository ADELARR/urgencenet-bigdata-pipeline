"""
Partie 6 (PySpark GraphFrames) — Construction et analyse du graphe hospitalier UrgenceNet.ma :
- Sommets préfixés sans collision : Patients (P-xxxxx), Établissements (F-xxx), Services (D-<GHT>-<dept>)
- Arêtes : ADMITTED_AT, TREATED_IN, HAS_DEPARTMENT, TRANSFERRED_TO
- Contrôle des transferts inter-GHT (autorisés uniquement vers un CHU)
- Motifs GraphFrames find() : chaînes A -> B -> C, boucles A -> B -> A, patients multi-établissements
- Degrés inDegrees / outDegrees, connectedComponents (avec checkpointDir), détection d'anomalies et exports Parquet par GHT
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from graphframes import GraphFrame


def run_part6_graphframes(silver_path: str, facilities_path: str, gold_graph_out: str):
    spark = (
        SparkSession.builder
        .appName("UrgenceNet-Part6-GraphFrames")
        .master(os.environ.get("SPARK_MASTER_URL", "local[*]"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir("/tmp/spark-graphframes-checkpoints")

    events = spark.read.parquet(silver_path)
    facs = spark.read.json(facilities_path)

    events_fac = events.join(
        facs.select("facility_id", "hospital_group", F.col("type").alias("facility_type"), "name"),
        on="facility_id", how="inner"
    )

    # Sommets sans collision d'identifiants
    v_fac = facs.select(
        F.col("facility_id").alias("id"),
        F.lit("FACILITY").alias("vertex_type"),
        "name",
        "type",
        "city",
        "hospital_group",
    )
    v_pat = (
        events_fac.groupBy("patient_id")
        .agg(F.first("hospital_group").alias("hospital_group"), F.first("city").alias("city"))
        .select(
            F.col("patient_id").alias("id"),
            F.lit("PATIENT").alias("vertex_type"),
            F.col("patient_id").alias("name"),
            F.lit("PATIENT").alias("type"),
            "city",
            "hospital_group",
        )
    )
    v_dept = (
        events_fac.filter(F.col("department").isNotNull())
        .select("hospital_group", "city", "department")
        .distinct()
        .select(
            F.concat(F.lit("D-"), F.col("hospital_group"), F.lit("-"), F.regexp_replace("department", " ", "_")).alias("id"),
            F.lit("DEPARTMENT").alias("vertex_type"),
            F.col("department").alias("name"),
            F.lit("DEPARTMENT").alias("type"),
            "city",
            "hospital_group",
        )
    )
    vertices = v_fac.unionByName(v_pat).unionByName(v_dept).dropDuplicates(["id"])

    # Arêtes
    e_admitted = events_fac.filter(F.col("status") == "ARRIVED").select(
        F.col("patient_id").alias("src"),
        F.col("facility_id").alias("dst"),
        F.lit("ADMITTED_AT").alias("edge_type"),
        "visit_id", "patient_id", "event_time", "hospital_group",
    )
    e_treated = events_fac.filter((F.col("status") == "CARE_STARTED") & F.col("department").isNotNull()).select(
        F.col("patient_id").alias("src"),
        F.concat(F.lit("D-"), F.col("hospital_group"), F.lit("-"), F.regexp_replace("department", " ", "_")).alias("dst"),
        F.lit("TREATED_IN").alias("edge_type"),
        "visit_id", "patient_id", "event_time", "hospital_group",
    )
    e_has_dept = (
        events_fac.filter(F.col("department").isNotNull())
        .select("facility_id", "department", "hospital_group")
        .distinct()
        .select(
            F.col("facility_id").alias("src"),
            F.concat(F.lit("D-"), F.col("hospital_group"), F.lit("-"), F.regexp_replace("department", " ", "_")).alias("dst"),
            F.lit("HAS_DEPARTMENT").alias("edge_type"),
            F.lit(None).cast("string").alias("visit_id"),
            F.lit(None).cast("string").alias("patient_id"),
            F.lit(None).cast("string").alias("event_time"),
            "hospital_group",
        )
    )
    # Contrôle d'intégrité préalable sur TRANSFERRED (auto-transferts et établissements inconnus)
    raw_transfers = events_fac.filter((F.col("status") == "TRANSFERRED") & F.col("transfer_to").isNotNull())
    valid_transfers = raw_transfers.join(
        facs.select(
            F.col("facility_id").alias("transfer_to"),
            F.col("hospital_group").alias("dst_group"),
            F.col("type").alias("dst_type"),
        ),
        on="transfer_to", how="inner",
    ).filter(F.col("facility_id") != F.col("transfer_to"))

    e_transfers = valid_transfers.select(
        F.col("facility_id").alias("src"),
        F.col("transfer_to").alias("dst"),
        F.lit("TRANSFERRED_TO").alias("edge_type"),
        "visit_id", "patient_id", "event_time", "hospital_group",
    )

    edges = e_admitted.unionByName(e_treated).unionByName(e_has_dept).unionByName(e_transfers)
    g = GraphFrame(vertices, edges)

    # Sous-graphe établissement -> établissement
    g_tr = GraphFrame(v_fac, e_transfers)
    chains_abc = g_tr.find("(a)-[e1]->(b); (b)-[e2]->(c)").filter("a.id != c.id")
    loops_aba = g_tr.find("(a)-[e1]->(b); (b)-[e2]->(a)")

    # Transferts inter-groupes non autorisés (destination hors CHU)
    illegal_cross_ght = valid_transfers.filter(
        (F.col("hospital_group") != F.col("dst_group")) & (F.col("dst_type") != "CHU")
    )

    deg_df = (
        v_fac.join(g_tr.inDegrees, on="id", how="left")
        .join(g_tr.outDegrees, on="id", how="left")
        .na.fill(0, ["inDegree", "outDegree"])
    )
    cc_df = g_tr.connectedComponents()

    # Export Parquet séparé par hospital_group
    deg_df.write.mode("overwrite").partitionBy("hospital_group").parquet(f"{gold_graph_out}/facility_degrees/")
    cc_df.write.mode("overwrite").partitionBy("hospital_group").parquet(f"{gold_graph_out}/connected_components/")
    illegal_cross_ght.write.mode("overwrite").parquet(f"{gold_graph_out}/anomalies_inter_ght/")

    # Export des tables pour GraphX (Scala) avec VertexId Long
    v_indexed = v_fac.withColumn("vertex_long_id", F.expr("CAST(SUBSTRING(id, 3, 3) AS BIGINT)"))
    v_indexed.write.mode("overwrite").parquet(f"{gold_graph_out}/graphx_vertices/")
    e_transfers.groupBy("src", "dst", "hospital_group").count().withColumnRenamed("count", "weight").write.mode(
        "overwrite"
    ).parquet(f"{gold_graph_out}/graphx_edges/")

    spark.stop()


if __name__ == "__main__":
    run_part6_graphframes(
        os.environ.get("SILVER_PATH", "s3a://lake/silver/urgences_history/"),
        os.environ.get("FACILITIES_PATH", "data/facilities.json"),
        os.environ.get("GOLD_GRAPH_OUT", "s3a://lake/gold/graph_analysis/"),
    )
