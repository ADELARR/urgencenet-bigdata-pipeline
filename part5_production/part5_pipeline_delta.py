"""
Partie 5 — Pipeline de production Spark-Kafka (Medallion Silver & Gold Delta Lake) :
1. Watermark (10 min) + dédoublonnage streaming dropDuplicates(['visit_id', 'status'])
2. Jointure stream-static avec facilities.json + colonne wait_band native
3. Sink Silver Parquet partitionné par (city, event_date)
4. Fenêtres temporelles :
   - Tumbling 10 min par établissement : passages ARRIVED & attente moyenne CARE_STARTED -> Delta Lake Gold
   - Sliding 10 min / pas 5 min : taux de cas prioritaires (priority IN (1, 2) sur TRIAGED)
   - Session window (inactivité 5 min) par desk_id : durée d'activité du poste de triage
5. Relecture batch de la table Delta Gold et affichage de DESCRIBE HISTORY
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from part3_sql.part3_spark_sql import EVENT_SCHEMA, FACILITY_SCHEMA


def run_part5():
    spark = (
        SparkSession.builder
        .appName("UrgenceNet-Part5-Production-Delta")
        .master(os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    lake_root = os.environ.get("LAKE_ROOT", "s3a://lake")
    facilities_path = os.environ.get("FACILITIES_PATH", "data/facilities.json")

    facilities_static = spark.read.schema(FACILITY_SCHEMA).json(facilities_path).drop("city")

    stream_dedup = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", "urgences")
        .option("startingOffsets", "earliest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
        .select("e.*", F.to_timestamp("e.event_time").alias("event_ts"))
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicates(["visit_id", "status"])
    )

    enriched = (
        stream_dedup.join(facilities_static, on="facility_id", how="left")
        .withColumn(
            "wait_band",
            F.when(F.col("wait_minutes").isNull(), F.lit(None))
            .when(F.col("wait_minutes") < 15, F.lit("court"))
            .when(F.col("wait_minutes") <= 45, F.lit("moyen"))
            .otherwise(F.lit("long")),
        )
        .withColumn("event_date", F.to_date("event_ts"))
    )

    # 3. Sink Silver Parquet partitionné par city et event_date
    q_silver = (
        enriched.writeStream
        .format("parquet")
        .outputMode("append")
        .partitionBy("city", "event_date")
        .option("path", f"{lake_root}/silver/urgences_clean/")
        .option("checkpointLocation", f"{lake_root}/checkpoints/silver_urgences_clean/")
        .trigger(processingTime="20 seconds")
        .start()
    )

    # 4a & 5. Fenêtre Tumbling 10 min -> Table Delta Gold
    kpi_tumbling_10m = (
        enriched.groupBy(
            F.window("event_ts", "10 minutes"),
            "facility_id", "name", "city", "hospital_group",
        ).agg(
            F.sum(F.when(F.col("status") == "ARRIVED", 1).otherwise(0)).alias("nb_passages"),
            F.round(F.avg(F.when(F.col("status") == "CARE_STARTED", F.col("wait_minutes"))), 2).alias("attente_moy_min"),
        )
    )
    q_gold_delta = (
        kpi_tumbling_10m.writeStream
        .format("delta")
        .outputMode("append")
        .option("path", f"{lake_root}/gold/kpi_facility_10min/")
        .option("checkpointLocation", f"{lake_root}/checkpoints/gold_kpi_facility_10min/")
        .trigger(processingTime="20 seconds")
        .start()
    )

    # 4b. Fenêtre Sliding 10 min glissant toutes les 5 min : taux de cas prioritaires (1 ou 2)
    kpi_sliding = (
        enriched.filter(F.col("status") == "TRIAGED")
        .groupBy(F.window("event_ts", "10 minutes", "5 minutes"), "facility_id", "city", "hospital_group")
        .agg(
            F.count("*").alias("nb_triages"),
            F.round(F.avg(F.when(F.col("priority").isin(1, 2), 1.0).otherwise(0.0)), 4).alias("taux_prioritaire_1_2"),
        )
    )
    q_sliding = kpi_sliding.writeStream.format("console").outputMode("update").trigger(processingTime="20 seconds").start()

    # 4c. Fenêtre Session (inactivité 5 min) par desk_id
    kpi_session = (
        enriched.filter((F.col("status") == "TRIAGED") & F.col("desk_id").isNotNull())
        .groupBy(F.session_window("event_ts", "5 minutes"), "desk_id", "facility_id")
        .agg(F.count("*").alias("nb_patients_tries"))
        .withColumn(
            "duree_session_sec",
            F.unix_timestamp(F.col("session_window.end")) - F.unix_timestamp(F.col("session_window.start")),
        )
    )
    q_session = kpi_session.writeStream.format("console").outputMode("update").trigger(processingTime="20 seconds").start()

    spark.streams.awaitAnyTermination()


def inspect_gold_delta_history():
    spark = (
        SparkSession.builder.appName("InspectDeltaHistory")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    lake_root = os.environ.get("LAKE_ROOT", "s3a://lake")
    path = f"{lake_root}/gold/kpi_facility_10min/"
    spark.read.format("delta").load(path).show(15, truncate=False)
    spark.sql(f"DESCRIBE HISTORY delta.`{path}`").show(truncate=False)


if __name__ == "__main__":
    run_part5()
