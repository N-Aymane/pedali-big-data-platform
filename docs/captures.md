# Index des preuves - Pedali.ma

Les 28 captures ont été prises sur l'execution locale du projet et couvrent les huit familles de preuves demandées, plus le tableau de bord (`21_`, `22_`, `23_`).

| Exigence | Captures principales |
|---|---|
| Spark Master avec deux Workers actifs | `01_spark_master.png`, `00_active_spark_worker.png`, `00_docker_desktop.png` |
| DAG et stages Spark UI (RDD/SQL) | `03_rdd_dag_stages.png`, `06_sql_dag_stages.png` |
| Sortie de `explain(True)` | `05_sql_explain_full.png`, `05_sql_physical_plan.png` |
| Sink console avec plusieurs micro-batches | `07_console_microbatches.png` |
| Couches Bronze, Silver et Gold | `18_mc_lake_layers.png`, `20_live_lake_layers.png`, `02_lake_bucket.png` |
| Historique Delta Gold | `09_delta_history.png`, `19_gold_kpi.png` |
| Groupe consommateur Kafka | `08_kafka_consumer_groups.png`, `16_checkpoint_recovery.png` |
| GraphFrames, GraphX, reequilibrage et Parquet | `10_graphframes_model_motifs.png`, `11_graph_model.png`, `12_graph_motifs.png`, `13_graphx_summary.png`, `14_rebalance_routes.png`, `14_rebalance_summary.png`, `15_parquet_exports.png`, `17_network_casablanca.png`, `09_graphx_pagerank_comparison.png` |

Les sorties RDD complementaires figurent dans `04_rdd_results.png`. La galerie `screenshots/index.html` permet de parcourir toutes les captures.
