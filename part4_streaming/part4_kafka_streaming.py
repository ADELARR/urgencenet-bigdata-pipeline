"""
Partie 4 — Spark Structured Streaming depuis Apache Kafka (topic 'urgences') :
1. Lecture temps réel spark.readStream.format('kafka')
2. Désérialisation JSON typée avec EVENT_SCHEMA
3. Sink console (outputMode='append')
4. Sink Bronze JSON en parallèle (lake/bronze/urgences_raw/) avec checkpoint dédié
5. Agrégation temps réel TRIAGED par (city, priority) en outputMode('complete') avec watermark de 10 minutes
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from part3_sql.part3_spark_sql import EVENT_SCHEMA


def run_part4():
    spark = (
        SparkSession.builder
        .appName("UrgenceNet-Part4-Streaming")
        .master(os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    lake_root = os.environ.get("LAKE_ROOT", "s3a://lake")

    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", "urgences")
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw_kafka.select(F.col("value").cast("string").alias("raw_json"))
        .select(F.from_json("raw_json", EVENT_SCHEMA).alias("e"), "raw_json")
        .select("e.*", F.to_timestamp("e.event_time").alias("event_ts"))
    )

    # Sink 1 : flux brut vers console (append)
    q_console_raw = (
        parsed.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # Sink 2 : sauvegarde Bronze brute JSON avec checkpoint dédié
    q_bronze = (
        parsed.drop("event_ts").writeStream
        .format("json")
        .outputMode("append")
        .option("path", f"{lake_root}/bronze/urgences_raw/")
        .option("checkpointLocation", f"{lake_root}/checkpoints/bronze_urgences_raw/")
        .trigger(processingTime="15 seconds")
        .start()
    )

    # Sink 3 : agrégation TRIAGED par ville et priorité avec watermark de 10 minutes
    triaged_agg = (
        parsed.withWatermark("event_ts", "10 minutes")
        .filter(F.col("status") == "TRIAGED")
        .groupBy("city", "priority")
        .count()
    )
    q_triaged = (
        triaged_agg.writeStream
        .format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .trigger(processingTime="15 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    run_part4()
