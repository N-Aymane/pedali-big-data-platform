param([ValidateSet("start","batch","graphs","stream","live","stop-live","sync")][string]$Step="start")
$ErrorActionPreference="Stop"
Push-Location $PSScriptRoot
try {
  if ($Step -eq "start") {
    New-Item -ItemType Directory -Force -Path "evidence/eventlogs" | Out-Null
    docker compose up -d
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose a échoué." }
    docker compose exec -T jupyter bash /opt/pedali/scripts/init.sh
    if ($LASTEXITCODE -ne 0) { throw "Initialisation Python/données échouée." }
    docker compose exec -T kafka /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic trips --partitions 3 --replication-factor 1
    # Par défaut Kafka supprime les messages après 7 jours : la démonstration ne pourrait plus reprendre.
    docker compose exec -T kafka /opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --alter --entity-type topics --entity-name trips --add-config retention.ms=-1
    docker compose exec -T minio mc alias set local http://localhost:9000 minio minio123
    docker compose exec -T minio mc mb --ignore-existing local/lake
  }
  if ($Step -eq "batch") {
    docker compose exec -T jupyter bash -lc 'cd /opt/pedali && spark-submit --master spark://spark-master:7077 src/batch_rdd.py && spark-submit --master spark://spark-master:7077 src/sql_pipeline.py'
  }
  if ($Step -eq "graphs") {
    docker compose exec -T jupyter bash -lc 'cd /opt/pedali && spark-submit --master spark://spark-master:7077 --jars lib/graphframes-0.8.4-spark3.5-s_2.12.jar --py-files lib/graphframes-0.8.4-spark3.5-s_2.12.jar src/graph_analysis.py'
    if ($LASTEXITCODE -ne 0) { throw "GraphFrames a échoué." }
    docker compose exec -T jupyter bash -lc 'cd /opt/pedali && spark-shell --master spark://spark-master:7077 --conf spark.cores.max=2 --conf spark.executor.cores=1 --conf spark.sql.shuffle.partitions=4 -i scala/GraphXAnalysis.scala < /dev/null'
  }
  if ($Step -eq "stream" -or $Step -eq "live") {
    docker compose exec -T jupyter python /opt/pedali/scripts/check_stream_state.py
    if ($LASTEXITCODE -ne 0) { throw "Kafka ou les checkpoints ne sont pas utilisables." }
  }
  if ($Step -eq "live") {
    docker compose exec -T jupyter bash /opt/pedali/scripts/live.sh start
  }
  if ($Step -eq "stop-live") {
    docker compose exec -T jupyter bash /opt/pedali/scripts/live.sh stop
  }
  if ($Step -eq "stream") {
    docker compose exec -T jupyter python /opt/pedali/src/producer.py --mode kafka --start -1 --n 1000 --rate 20
    if ($LASTEXITCODE -ne 0) { throw "Le producteur Kafka a échoué." }
    docker compose exec -T jupyter bash /opt/pedali/scripts/run_streaming.sh --stage source --console
    if ($LASTEXITCODE -ne 0) { throw "Le flux Bronze/Silver a échoué." }
    docker compose exec -T jupyter bash /opt/pedali/scripts/run_streaming.sh --stage gold
  }
  if ($Step -eq "sync") {
    docker compose exec -T jupyter python /opt/pedali/scripts/sync_lake.py
    python scripts/capture_cli.py
  }
  if ($LASTEXITCODE -ne 0) { throw "L'étape $Step a échoué, consulter les logs." }
} finally { Pop-Location }
