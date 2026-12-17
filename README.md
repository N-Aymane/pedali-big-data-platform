# Pedali.ma - plateforme Big Data complète

**Groupe :** CHROROU Mohamed, NAOURI Aymane

Livrable unique couvrant les six parties : cluster, RDD, Spark SQL, streaming Kafka, pipeline Bronze/Silver/Gold et graphes GraphFrames/GraphX. Les jalons et dates du sujet ne structurent pas ce dépôt.

## Démarrage

```powershell
.\run_project.ps1 -Step start
.\run_project.ps1 -Step batch
.\run_project.ps1 -Step graphs
.\run_project.ps1 -Step stream
.\run_project.ps1 -Step sync
```

Prérequis : Docker Desktop démarré et PowerShell. Les dépendances Python des traitements sont installées dans le conteneur Jupyter. Le premier téléchargement des images et des connecteurs Maven nécessite Internet. Le driver est lancé depuis Jupyter, avec la même version Spark 3.5.0 que les deux workers (Scala 2.12 / Java 17). GraphFrames utilise le JAR 0.8.4-spark3.5-s_2.12 fourni dans `lib/`, Delta Lake 3.0.0 et le connecteur Kafka 3.5.0 sont résolus par `scripts/run_streaming.sh`.

L'archive contient les données, les checkpoints du dernier essai continu et, dans `evidence/`, les résultats des deux essais de streaming (novembre et décembre).

Services : tableau de bord http://localhost:8502 ; Spark Master http://localhost:8080 ; Spark History/DAG http://localhost:18080 ; stockage http://localhost:9001 (`minio` / `minio123`) ; Jupyter http://localhost:8888 (token `pedali`) ; visionneuse des preuves http://localhost:8765.

Le stockage utilise SILO, fork communautaire compatible MinIO/S3. Cette démonstration écrit les fichiers Spark dans le volume partagé `lake/`, puis `scripts/sync_lake.py` les copie dans le bucket réel `lake`. Ce transfert après traitement est documenté ; il ne constitue pas un sink Spark S3A direct. Les identifiants locaux sont réservés à cette démonstration et les ports exposés ne doivent pas être publiés sur Internet.

## Contenu

- `src/producer.py` : générateur historique/Kafka avec retards et doublons ;
- `src/batch_rdd.py`, `src/sql_pipeline.py`, `src/streaming_pipeline.py` : parties 2 à 5 ;
- `src/graph_analysis.py`, `scala/GraphXAnalysis.scala` : GraphFrames et GraphX ;
- `dashboard/` : tableau de bord Streamlit (exploitation, flux en direct, réseau) ;
- `docs/Presentation_Pedali.pptx` : support de soutenance avec notes ;
- `docs/Rapport_Pedali_10_pages.pdf` : rapport de dix pages basé sur les résultats observés ;
- `screenshots/` : véritables captures PNG des interfaces et sorties locales ;
- `evidence/` : résultats JSON, journaux bruts, plans, offsets et inventaires ;
- `notebooks/` : parcours commenté batch/SQL, GraphFrames et streaming.

## Démonstration temps réel

```powershell
.\run_project.ps1 -Step start
.\run_project.ps1 -Step live
.\run_project.ps1 -Step stop-live
```

`live` lance le producteur (20 événements/s), la source (Bronze, Silver) et la Gold en continu, avec un déclenchement toutes les 10 secondes. Ouvrir ensuite le tableau de bord : http://localhost:8502. Les lignes des micro-batches sont visibles avec :

```powershell
docker compose exec jupyter tail -f /tmp/live/source.log
```

Relancer `live` après `stop-live` reprend aux offsets enregistrés dans les checkpoints. Avant chaque lancement, `scripts/check_stream_state.py` compare ces checkpoints aux offsets présents dans Kafka. S'ils ne correspondent plus (autre PC, topic recréé), les anciennes sorties sont rangées dans `lake/archive_<date>` et le flux repart proprement.

`scripts/verify_live.py`, exécuté dans le conteneur Jupyter, contrôle les offsets, les doublons, le débit et la latence. Le résultat de l'essai avec arrêt de 40 secondes est dans `evidence/live_results.json` ; `live_avant_reprise.json` montre l'état avant le rejeu du dernier micro-batch interrompu.

Les preuves du test de reprise réalisé sont dans `restart_before.json`, `restart_after.json`, `checkpoint_recovery_summary.json` et les journaux de progression. Le groupe `pedali-audit` sert d'observateur Kafka indépendant ; il n'est pas le mécanisme de reprise Spark.
