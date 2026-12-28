"""
Partie 3 — Spark SQL et DataFrames :
1. Schéma explicite StructType (aucune inférence) pour urgences_history.jsonl et facilities.json
2. Délai moyen par ville via API DataFrame puis via Spark SQL
3. Jointure avec facilities + agrégation par (type, city)
4. UDF wait_band vs expression native F.when/otherwise (comparaison Catalyst/sérialisation Python)
5. Auto-jointure ARRIVED <-> CARE_STARTED sur visit_id pour détecter les écarts / erreurs de saisie ('hmm' ex: 1h15 -> 115)
6. Dédoublonnage dropDuplicates(['visit_id', 'status']) + écriture Parquet partitionnée par city (Silver)
7. Analyse du plan d'exécution explain(True)
"""
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType,
)

EVENT_SCHEMA = StructType([
    StructField("visit_id", StringType(), nullable=False),
    StructField("patient_id", StringType(), nullable=False),
    StructField("facility_id", StringType(), nullable=False),
    StructField("city", StringType(), nullable=False),
    StructField("status", StringType(), nullable=False),
    StructField("priority", IntegerType(), nullable=True),
    StructField("wait_minutes", IntegerType(), nullable=True),
    StructField("department", StringType(), nullable=True),
    StructField("desk_id", StringType(), nullable=True),
    StructField("transfer_to", StringType(), nullable=True),
    StructField("event_time", StringType(), nullable=False),
])

FACILITY_SCHEMA = StructType([
    StructField("facility_id", StringType(), nullable=False),
    StructField("name", StringType(), nullable=False),
    StructField("city", StringType(), nullable=False),
    StructField("hospital_group", StringType(), nullable=False),
    StructField("type", StringType(), nullable=False),
    StructField("beds", IntegerType(), nullable=False),
    StructField("latitude", DoubleType(), nullable=False),
    StructField("longitude", DoubleType(), nullable=False),
])


def run_part3(history_path: str, facilities_path: str, silver_out: str):
    spark = (
        SparkSession.builder
        .appName("UrgenceNet-Part3-SparkSQL")
        .master(os.environ.get("SPARK_MASTER_URL", "local[*]"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    events_raw = spark.read.schema(EVENT_SCHEMA).json(history_path).withColumn(
        "event_ts", F.to_timestamp("event_time")
    )
    facilities_df = spark.read.schema(FACILITY_SCHEMA).json(facilities_path)

    # 6. Dédoublonnage avant / après
    n_before = events_raw.count()
    events_clean = events_raw.dropDuplicates(["visit_id", "status"])
    n_after = events_clean.count()
    print(f"Effectif brut : {n_before} | Après dropDuplicates(['visit_id','status']) : {n_after} (doublons supprimés : {n_before - n_after})")

    # 2a. API DataFrame
    df_city_wait = (
        events_clean.filter(F.col("status") == "CARE_STARTED")
        .groupBy("city")
        .agg(F.count("*").alias("nb_prises_en_charge"), F.round(F.avg("wait_minutes"), 2).alias("attente_moy_min"))
        .orderBy("city")
    )
    df_city_wait.show(truncate=False)

    # 2b. Spark SQL
    events_clean.createOrReplaceTempView("urgences")
    spark.sql("""
        SELECT city, COUNT(*) AS nb_prises_en_charge, ROUND(AVG(wait_minutes), 2) AS attente_moy_min
        FROM urgences
        WHERE status = 'CARE_STARTED'
        GROUP BY city
        ORDER BY city
    """).show(truncate=False)

    # 3 & 7. Jointure avec facilities + explain(True)
    joined = events_clean.filter(F.col("status") == "CARE_STARTED").join(
        facilities_df.drop("city"), on="facility_id", how="inner"
    )
    print("=== Plan Catalyst & Stratégie physique (BroadcastHashJoin) ===")
    joined.explain(True)

    joined.groupBy("type", "city").agg(
        F.count("*").alias("nb_prises_en_charge"),
        F.round(F.avg("wait_minutes"), 2).alias("attente_moy_min"),
    ).orderBy("city", "type").show(20, truncate=False)

    # 4. Comparaison UDF Python vs F.when/otherwise natif
    @F.udf(StringType())
    def wait_band_udf(w):
        if w is None:
            return None
        if w < 15:
            return "court"
        if w <= 45:
            return "moyen"
        return "long"

    t0 = time.perf_counter()
    events_clean.filter(F.col("status") == "CARE_STARTED").withColumn("band", wait_band_udf("wait_minutes")).groupBy("band").count().collect()
    t_udf = time.perf_counter() - t0

    t0 = time.perf_counter()
    native_band = (
        F.when(F.col("wait_minutes").isNull(), F.lit(None))
        .when(F.col("wait_minutes") < 15, F.lit("court"))
        .when(F.col("wait_minutes") <= 45, F.lit("moyen"))
        .otherwise(F.lit("long"))
    )
    events_clean.filter(F.col("status") == "CARE_STARTED").withColumn("band", native_band).groupBy("band").count().collect()
    t_native = time.perf_counter() - t0
    print(f"Temps UDF Python : {t_udf:.3f}s vs Expression native Catalyst (when/otherwise) : {t_native:.3f}s")

    # 5. Auto-jointure ARRIVED <-> CARE_STARTED sur visit_id pour contrôler la cohérence de wait_minutes
    arr = events_clean.filter(F.col("status") == "ARRIVED").select("visit_id", F.col("event_ts").alias("t_arr"))
    care = events_clean.filter(F.col("status") == "CARE_STARTED").select(
        "visit_id", F.col("event_ts").alias("t_care"), "wait_minutes"
    )
    coherence = arr.join(care, on="visit_id").withColumn(
        "computed_wait_min", F.floor((F.unix_timestamp("t_care") - F.unix_timestamp("t_arr")) / 60)
    ).withColumn("diff", F.abs(F.col("wait_minutes") - F.col("computed_wait_min")))
    inconsistent = coherence.filter(F.col("diff") > 1)
    print("Nombre d'écarts de saisie détectés sur wait_minutes (ex: saisie 'hmm' 1h15 -> 115) :", inconsistent.count())
    inconsistent.show(10, truncate=False)

    # Écriture Silver Parquet partitionnée par city
    events_clean.drop("event_ts").write.mode("overwrite").partitionBy("city").parquet(silver_out)
    spark.stop()


if __name__ == "__main__":
    run_part3(
        os.environ.get("HISTORY_PATH", "s3a://lake/bronze/history/urgences_history.jsonl"),
        os.environ.get("FACILITIES_PATH", "data/facilities.json"),
        os.environ.get("SILVER_OUT", "s3a://lake/silver/urgences_history/"),
    )
