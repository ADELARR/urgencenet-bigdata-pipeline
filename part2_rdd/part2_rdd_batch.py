"""
Partie 2 — Traitement Batch avec SparkCore (API RDD bas niveau).
- Chargement de urgences_history.jsonl avec sc.textFile() + json.loads
- Prises en charge (CARE_STARTED) et délai d'attente moyen par ville en un seul passage (aggregateByKey)
- Répartition des passages TRIAGED par niveau de priorité (reduceByKey)
- Top 5 des établissements par nombre de prises en charge (takeOrdered)
- Affichage du lineage (toDebugString) distinguant transformations lazy et actions
"""
import json
import os
from pyspark.sql import SparkSession


def run_part2(history_path: str):
    spark = (
        SparkSession.builder
        .appName("UrgenceNet-Part2-RDD")
        .master(os.environ.get("SPARK_MASTER_URL", "local[*]"))
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    # Transformation 1 (lazy) : lecture texte + parsing JSON
    events_rdd = sc.textFile(history_path).map(json.loads)

    # Transformation 2 (lazy) : filtrer uniquement CARE_STARTED dont wait_minutes est non nul
    care_rdd = events_rdd.filter(lambda e: e.get("status") == "CARE_STARTED" and e.get("wait_minutes") is not None)

    # 3. Nombre de prises en charge par ville (map + reduceByKey)
    count_by_city = care_rdd.map(lambda e: (e["city"], 1)).reduceByKey(lambda a, b: a + b)

    # 4. Délai d'attente moyen par ville en UN SEUL PASSAGE avec aggregateByKey : accumulateur (somme_wait, nb)
    city_wait_agg = care_rdd.map(lambda e: (e["city"], float(e["wait_minutes"]))).aggregateByKey(
        (0.0, 0),
        lambda acc, w: (acc[0] + w, acc[1] + 1),
        lambda a, b: (a[0] + b[0], a[1] + b[1]),
    ).mapValues(lambda s_n: (s_n[1], round(s_n[0] / s_n[1], 2)))

    # 5. Nombre de passages par niveau de priorité à partir de TRIAGED
    prio_counts = (
        events_rdd.filter(lambda e: e.get("status") == "TRIAGED" and e.get("priority") is not None)
        .map(lambda e: (int(e["priority"]), 1))
        .reduceByKey(lambda a, b: a + b)
    )

    # 6. Top 5 établissements par nombre de prises en charge
    fac_counts = care_rdd.map(lambda e: (e["facility_id"], 1)).reduceByKey(lambda a, b: a + b)
    top5_facilities = fac_counts.takeOrdered(5, key=lambda kv: -kv[1])

    # 7. Lineage complet avant/après action
    print("=== Lineage RDD (toDebugString) ===")
    print(city_wait_agg.toDebugString().decode("utf-8", errors="replace"))

    print("\n=== Prises en charge & Délai moyen par ville ===")
    for city, (cnt, avg_w) in sorted(city_wait_agg.collect()):
        print(f"  {city:<14} | prises_en_charge={cnt:<5} | attente_moy={avg_w:.2f} min")

    print("\n=== Répartition TRIAGED par priorité ===")
    for prio, cnt in sorted(prio_counts.collect()):
        print(f"  Priorité {prio} : {cnt}")

    print("\n=== Top 5 établissements (CARE_STARTED) ===")
    for fid, cnt in top5_facilities:
        print(f"  {fid} : {cnt}")

    spark.stop()


if __name__ == "__main__":
    default_file = os.environ.get("HISTORY_PATH", "s3a://lake/bronze/history/urgences_history.jsonl")
    run_part2(default_file)
