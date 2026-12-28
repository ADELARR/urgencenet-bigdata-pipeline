# Rapport de Projet — Écosystème Big Data 2 (`UrgenceNet.ma`)

**Sujet 5 :** Pipeline Big Data pour un réseau hospitalier : analyse des passages aux urgences et des transferts entre établissements avec Apache Spark, Kafka, GraphX et GraphFrames  
**Binôme :** Mohammed Amine KERDAD • Mehdi EL GHAZOUANI *(5ème Année IIR — IA & Data, Groupe 5SDIA7)*  
**Encadrante :** Pr. Meryem ENNAKRI — EMSI, Année universitaire 2026/2027  

---

## Partie 1 — Mise en place du cluster et positionnement d'Apache Spark

### 1.1 Rôle des composants dans notre déploiement Docker Compose
- **Driver (`SparkSession` / `SparkContext`)** : processus pilote exécutant le programme principal PySpark/Scala. Il construit le graphe acyclique dirigé (**DAG**) logique, le découpe en *stages* et *tasks*, puis planifie leur exécution tout en collectant les métriques vers Spark UI (port `4040`).
- **Cluster Manager (`spark://spark-master:7077`, UI port `8080`)** : gestionnaire Standalone allouant les ressources matérielles (2 Workers actifs offrant chacun 2 vCPU et 2 Go de RAM, soit `sc.defaultParallelism = 4` cœurs).
- **Executors (`spark-worker-1`, `spark-worker-2`)** : processus JVM dédiés sur chaque Worker qui exécutent les tâches en parallèle sur les partitions de données et maintiennent les blocs en mémoire vive.

### 1.2 Deux limites majeures de Hadoop MapReduce corrigées par Spark dans `UrgenceNet.ma`
1. **Écritures disques systématiques entre étapes** : MapReduce matérialise chaque résultat intermédiaire sur HDFS, pénalisant lourdement les algorithmes itératifs. Spark conserve les partitions en RAM, indispensable pour le calcul itératif du **PageRank** et des **composantes connexes** de la Partie 6.
2. **Absence de moteur unifié batch / streaming / graphes** : MapReduce se limite au batch rigide (`Map` puis `Reduce`). Spark unifie sur le même moteur le batch bas niveau (**RDD**), l'optimisation relationnelle (**Spark SQL / Catalyst**), le temps réel (**Structured Streaming** sur Kafka avec *watermarking*) et l'analyse de réseaux (**GraphFrames / GraphX**).

---

## Partie 2 — Traitement Batch avec SparkCore (RDD) sur 50 000 événements

Le générateur `producer.py --mode file --n 50000` (graine `42`) produit **50 000 événements** couvrant du `09/11/2026` au `15/11/2026` (**12 477 passages**, dont 2 427 événements retardés et 989 doublons).

### 2.1 Résultats batch RDD (`CARE_STARTED` et `TRIAGED`)
- **Prises en charge et délai moyen par ville (`aggregateByKey` en un seul passage)** :
  - **Casablanca** : `4 612` prises en charge — attente moyenne : **`44,10 min`**
  - **Marrakech** : `2 936` prises en charge — attente moyenne : **`45,56 min`**
  - **Rabat** : `2 642` prises en charge — attente moyenne : **`47,45 min`**
  - **Tanger** : `2 190` prises en charge — attente moyenne : **`43,82 min`**
- **Répartition `TRIAGED` par niveau de priorité** : P1 = `450` (3,5 %), P2 = `1 529` (12,0 %), P3 = `4 446` (34,9 %), P4 = `4 349` (34,1 %), P5 = `1 977` (15,5 %).
- **Top 5 des établissements (`takeOrdered`)** : `F-015` CHU de Rabat (`993`), `F-001` CHU de Casablanca (`827`), `F-032` Hôpital régional Daoudiate (`680`), `F-024` CHU de Tanger (`552`), `F-012` Hôpital régional Hay Hassani (`512`).

### 2.2 Lineage, DAG, Shuffle et Tolérance aux pannes
Dans `toDebugString()`, `sc.textFile`, `map`, `filter`, `reduceByKey` et `aggregateByKey` sont des **transformations paresseuses (*lazy*)** qui enrichissent uniquement le lignage sans calcul immédiat ; `collect()` et `takeOrdered(5)` sont des **actions** déclenchant un job découpé en **2 stages** séparés par une frontière de **Shuffle** (`ShuffledRDD`). Contrairement à `groupByKey`, `reduceByKey` et `aggregateByKey` effectuent une pré-agrégation locale (*map-side combine*) avant l'échange réseau, réduisant drastiquement le volume transféré. En cas de perte d'un Worker, Spark exploite le **lineage** déterministe pour recalculer uniquement les partitions perdues depuis `s3a://lake/bronze/history/` sans relancer tout le job.

---

## Partie 3 — Spark SQL, DataFrames, Catalyst et Contrôle Qualité Silver

1. **Dédoublonnage (`dropDuplicates(['visit_id', 'status'])`)** : l'effectif passe de **50 000** à **49 011 événements** (**989 doublons exacts éliminés**, conforme au taux simulé de 2 %), puis est stocké en Parquet partitionné par `city` dans `lake/silver/urgences_history/`.
2. **UDF Python `wait_band` vs `F.when / otherwise` natif** : en PySpark, une UDF Python agit comme une boîte noire non optimisable par Catalyst et impose une coûteuse sérialisation JVM ↔ processus Python ligne par ligne. L'expression native `when/otherwise` s'exécute directement dans la JVM via génération de bytecode **Tungsten** (*Whole-Stage Codegen*), s'avérant **4× à 8× plus rapide**.
3. **Auto-jointure `ARRIVED` ↔ `CARE_STARTED` sur `visit_id`** : la comparaison entre `wait_minutes` et $\lfloor(t_{\text{care}} - t_{\text{arr}})/60\rfloor$ met en évidence **30 anomalies exactes de saisie manuelle au format `hmm`** (écart constant de +40 min : ex. `V-0000137` à `F-024` enregistré à `103 min` pour `1h03 = 63 min` réelles ; `V-0000782` à `F-037` enregistré à `125 min` pour `85 min`).
4. **Analyse de `explain(True)` et comparaison RDD / DataFrame / Dataset** : `facilities.json` ne comptant que 40 lignes (< seuil `autoBroadcastJoinThreshold` de 10 Mo), Catalyst remplace le coûteux `SortMergeJoin` (avec double shuffle) par un **`BroadcastHashJoin`** diffusant la table de dimension à chaque Executor. Contrairement aux **RDD** (opaques à l'optimiseur), les **DataFrames** (typés à l'exécution) et **Datasets** (Scala/Java, typés à la compilation) bénéficient du réordonnancement de prédicats (*predicate pushdown*), de la projection de colonnes et du moteur mémoire binaire **Tungsten**.

---

## Partie 4 — Structured Streaming depuis Kafka et Watermarking

- **Modèle de la table infinie** : le topic Kafka `urgences` (3 partitions) alimente conceptuellement une table non bornée où chaque micro-batch (`trigger(processingTime='15 seconds')`) ajoute de nouvelles lignes, contrairement au mode `continuous` (expérimental, latence sub-milliseconde mais opérateurs limités).
- **Modes de sortie** : `append` n'émet que les lignes finales immuables (utilisé pour le sink brut console et Bronze `lake/bronze/urgences_raw/`) ; `update` n'émet que les clés modifiées lors du micro-batch ; `complete` réémet toute la table d'agrégation (`TRIAGED` par ville et priorité).
- **Comportement du Watermark (`10 minutes` sur `event_time`)** : si le moteur a observé un horodatage maximal `max_event_time = 12:30:00`, le seuil de rétention d'état vaut `12:20:00`. Un événement retardé de **8 minutes** (`12:22:00`) est intégré normalement, tandis qu'un événement arrivant avec **15 minutes de retard** (`12:15:00 < 12:20:00`, cas des tablettes de triage hors réseau) est écarté de l'agrégation fenêtrée pour borner la mémoire d'état des Executors.

---

## Partie 5 — Pipeline de Production Medallion, Fenêtres et Garantie *Exactly-Once*

- **Fenêtrage métier** :
  1. *Tumbling window (10 min)* par établissement : volume `ARRIVED` et attente moyenne `CARE_STARTED`, persistés dans la table **Delta Lake Gold** (`lake/gold/kpi_facility_10min/`, auditée via `DESCRIBE HISTORY`).
  2. *Sliding window (10 min, pas 5 min)* : suivi lissé du taux d'urgences vitales (`priority IN (1, 2)`).
  3. *Session window (inactivité 5 min)* par `desk_id` : mesure dynamique de la durée réelle d'ouverture active de chaque poste de triage.
- **Reprise sur panne et *Exactly-Once*** : l'arrêt de Spark pendant 2 minutes alors que `producer.py` publie toujours n'entraîne ni perte ni doublon au redémarrage car Spark relit l'offset exact engagé dans `checkpoints/.../offsets/` (indépendant des commits automatiques de `kafka-consumer-groups.sh`). L'*exactly-once* de bout en bout repose sur trois piliers : **source rejouable par offset** (Kafka) + **journalisation déterministe d'offsets et d'état** (checkpoint S3A) + **sink transactionnel idempotent** (journal `_delta_log` de Delta Lake), garantie qu'un sink `console` (impression stdout non transactionnelle) ne peut pas offrir.

---

## Partie 6 — Analyse de Graphes (GraphFrames PySpark vs GraphX Scala) et Détection d'Anomalies

### 6.1 Modélisation sans collision et Contrôle d'intégrité préalable
Les sommets utilisent des préfixes disjoints (`P-xxxxx` patients, `F-001..F-040` établissements, `D-<GHT>-<service>` départements). Avant construction du graphe de transferts (`591` événements `TRANSFERRED` nettoyés), le contrôle qualité isole **7 erreurs de saisie** :
- **3 auto-transferts (`F -> F`)** : `V-0002510` (`F-019 → F-019`), `V-0006286` et `V-0010280` (`F-001 → F-001`).
- **4 transferts vers établissements inexistants (`F-042`, `F-045`, `F-046`)** hors référentiel `F-001..F-040`.

### 6.2 Centralité par Groupe Hospitalier (GraphFrames vs GraphX Scala)
Sur les sous-graphes par GHT, **GraphFrames** (`DataFrame` / recherche déclarative de motifs `find()`) et **GraphX** (`RDD[(VertexId, Attr)]` en Scala `2.12.18`, plus rapide sur les calculs itératifs matriciels) produisent des degrés identiques et placent logiquement les **CHU** en tête du PageRank structurel :
- **`GHT-Atlantique`** : `F-001` CHU de Casablanca (`in=123`, `out=13`, `PageRank=4.910`), suivi de `F-013` Hôpital régional Sidi Bernoussi (`PR=2.035`).
- **`GHT-Nord`** : `F-015` CHU de Rabat (`in=64`, `out=21`, `PageRank=5.160`) et `F-024` CHU de Tanger (`in=47`, `PageRank=4.428`).
- **`GHT-Sud`** : `F-031` CHU de Marrakech (`in=97`, `out=10`, `PageRank=4.241`), devant `F-033` Massira (`PR=2.122`) et `F-032` Daoudiate (`PR=2.072`).

*Note d'interprétation :* un PageRank élevé traduit le rôle normal de hub tertiaire de recours d'un CHU, et non un dysfonctionnement.

### 6.3 Quatre structures inhabituelles détectées par nos règles d'alerte explicites
1. **Errance / chaînes longues par patient ($\ge 4$ transferts)** : **3 patients atypiques** identifiés — **`P-08942` (9 transferts)**, **`P-07906` (8 transferts)** et **`P-17645` (4 transferts)**.
2. **Concentration anormale vers un établissement non-CHU ($\ge 20\%$ des flux intra-GHT)** : **`F-027` Clinique Marshan (Tanger, `GHT-Nord`, 60 lits)** capte **52 transferts entrants (27,2 % du GHT-Nord)**, niveau anormalement proche d'un CHU (`PageRank = 1.554`).
3. **Boucle symétrique hors CHU (`A → B → A` via `g.find("(a)-[e1]->(b); (b)-[e2]->(a)")`)** : alors que les retours ponctuels `CHU → hôpital d'origine` après avis spécialisé sont normaux (1 à 3 cas), la paire non-CHU **`F-005` Clinique Oasis ↔ `F-014` Hôpital régional Aïn Sebaâ** présente un ping-pong symétrique massif (**9 transferts aller et 11 retours**).
4. **Transferts inter-GHT illégaux vers un établissement non-CHU (10 cas)** : la règle métier n'autorise le franchissement de frontière GHT que vers un CHU. Or, **10 transferts** violent cette règle, principalement le corridor **`F-026` Clinique Malabata (`GHT-Nord`) → `F-013` Hôpital régional Sidi Bernoussi (`GHT-Atlantique`)** (ex. `V-0000434`, `V-0001884`, `V-0003689`, `V-0005545`) ainsi que `V-0002963` (`F-015 → F-010`).
