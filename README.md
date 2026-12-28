# Projet Écosystème Big Data 2 — Pipeline `UrgenceNet.ma`

**Établissement :** EMSI — 5ème Année IIR, Filière IA & Data (Groupe 5SDIA7, 2026/2027)  
**Binôme :** Mohammed Amine KERDAD • Mehdi EL GHAZOUANI  
**Encadrante :** Pr. Meryem ENNAKRI  

---

## 1. Architecture Globale

`producer.py` → **Apache Kafka** (KRaft, topic `urgences`, 3 partitions) → **Apache Spark 3.5.3** (1 Master + 2 Workers, PySpark & Scala) → **MinIO Data Lake** (`s3a://lake` : `bronze` → `silver` Parquet → `gold` Delta Lake) → **GraphFrames (PySpark) & GraphX (Scala)**.

```text
ecosysteme-bigdata2-urgencenet/
├── docker-compose.yml                      # Kafka KRaft + Spark Master + 2 Workers + MinIO + Jupyter
├── producer.py                             # Générateur officiel (modes file 50k & kafka 20 ev/s)
├── data/
│   ├── facilities.json                     # Référentiel des 40 établissements (3 GHT, 4 villes)
│   └── urgences_history.jsonl              # Historique généré (50 000 événements, seed=42)
├── part1_cluster/part1_check_cluster.py    # Connexion spark://spark-master:7077 & parallélisme
├── part2_rdd/part2_rdd_batch.py            # SparkCore RDD, aggregateByKey, reduceByKey, lineage DAG
├── part3_sql/part3_spark_sql.py            # StructType explicite, SQL, UDF vs natif, auto-jointure, Silver Parquet, explain(True)
├── part4_streaming/part4_kafka_streaming.py# Structured Streaming Kafka, Bronze JSON, watermark 10 min
├── part5_production/part5_pipeline_delta.py# Dédoublonnage streaming, fenêtres tumbling/sliding/session, Delta Lake Gold
├── part6_graphs/
│   ├── part6_graphframes.py                # Sommets P-/F-/D-, motifs A->B->C et A->B->A, degrés, anomalies GHT
│   ├── Part6GraphX.scala                   # GraphX Scala (VertexId Long, degrees, connectedComponents, PageRank pondéré)
│   └── build.sbt                           # Versions compatibles : Spark 3.5.3 / Scala 2.12.18 / GraphFrames 0.8.3
├── run_local_validation.py                 # Script reproductible de validation chiffrée & génération du graphe PNG
├── results/
│   ├── urgencenet_analysis_summary.json    # Tous les indicateurs et anomalies détectées sur les 50 000 événements
│   └── graphe_transferts_urgencenet.png    # Visualisation géolocalisée des transferts et anomalies inter-GHT
└── report/
    ├── Rapport_Ecosysteme_BigData2_UrgenceNet.md
    ├── Rapport_Ecosysteme_BigData2_UrgenceNet.docx
    └── Presentation_Ecosysteme_BigData2_UrgenceNet.pptx
```

---

## 2. Versions & Lancement Reproductible

| Composant | Version compatible | Package Spark-Submit |
|---|---|---|
| Apache Spark | `3.5.3` (Scala `2.12.18`) | — |
| Apache Kafka (KRaft) | `3.8.0` | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` |
| Delta Lake | `3.2.0` | `io.delta:delta-spark_2.12:3.2.0` |
| GraphFrames | `0.8.3` | `graphframes:graphframes:0.8.3-spark3.5-s_2.12` |
| Hadoop AWS / MinIO S3A | `3.3.4` | `org.apache.hadoop:hadoop-aws:3.3.4` |

### Commandes d'exécution
```bash
# 1. Démarrer le cluster complet
docker compose up -d

# 2. Créer le topic Kafka 'urgences' à 3 partitions
docker exec urgencenet-kafka /opt/kafka/bin/kafka-topics.sh \
  --create --if-not-exists --topic urgences --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# 3. Générer l'historique batch (50 000 événements) et exécuter Parties 2 & 3
python producer.py --mode file --n 50000 --output data/urgences_history.jsonl
spark-submit part2_rdd/part2_rdd_batch.py
spark-submit part3_sql/part3_spark_sql.py

# 4. Lancer le producteur temps réel (20 événements/s) et le pipeline Delta Lake (Parties 4 & 5)
python producer.py --mode kafka --rate 20 --bootstrap localhost:9092 &
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,io.delta:delta-spark_2.12:3.2.0 \
  part5_production/part5_pipeline_delta.py

# 5. Lancer l'analyse de graphes (GraphFrames PySpark + GraphX Scala)
spark-submit --packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 part6_graphs/part6_graphframes.py
cd part6_graphs && sbt package && spark-submit --class ma.urgencenet.graphx.Part6GraphX target/scala-2.12/urgencenet-part6-graphx_2.12-1.0.0.jar
```
