"""
Partie 1 — Vérification de la connexion au cluster Spark Standalone + configuration S3A MinIO.
"""
import os
from pyspark.sql import SparkSession


def create_spark_session(app_name: str = "UrgenceNet-Part1-Cluster") -> SparkSession:
    master_url = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")
    minio_endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    return (
        SparkSession.builder
        .appName(app_name)
        .master(master_url)
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


if __name__ == "__main__":
    spark = create_spark_session()
    sc = spark.sparkContext
    print("=== UrgenceNet.ma — Partie 1 : Cluster Spark ===")
    print("Version de Spark      :", spark.version)
    print("Master connecté       :", sc.master)
    print("Nom de l'application  :", sc.appName)
    print("Parallélisme par déf. :", sc.defaultParallelism)
    spark.stop()
