#!/bin/bash
# ============================================================
# file_watcher.sh — Surveille /data/ et relance Spark+ML
# automatiquement à chaque nouveau fichier CSV
#
# Deux mécanismes combinés pour ne rien rater :
#   1. inotifywait (close_write + moved_to + create)
#   2. Polling de secours toutes les 60s (fallback cp host→Docker)
# ============================================================

DATA_DIR="/data"
SPARK_SUBMIT="/opt/spark/bin/spark-submit"
SPARK_BATCH="/opt/spark/work-dir/spark_batch_iceberg.py"
ML_PIPELINE="/opt/spark/work-dir/ml_gold_pipeline.py"
KAFKA_HOST="kafka-batch"
KAFKA_PORT="9092"
LOCK_FILE="/tmp/spark_running.lock"
SEEN_FILES="/tmp/seen_csv_files.txt"

GREEN='\033[0;32m'; YELLOW='\033[1;33m'
RED='\033[0;31m';   BLUE='\033[0;34m'; NC='\033[0m'
log()  { echo -e "${GREEN}[WATCHER $(date '+%H:%M:%S')]${NC} $1"; }
warn() { echo -e "${YELLOW}[WATCHER $(date '+%H:%M:%S')]${NC} $1"; }
err()  { echo -e "${RED}[WATCHER $(date '+%H:%M:%S')]${NC} $1"; }

install_deps() {
    if ! command -v inotifywait &>/dev/null; then
        warn "Installation inotify-tools..."
        apt-get update -qq && apt-get install -y -q inotify-tools 2>/dev/null
        log "inotify-tools installé"
    fi
}

wait_kafka() {
    log "Attente Kafka ${KAFKA_HOST}:${KAFKA_PORT}..."
    for i in $(seq 1 60); do
        if bash -c "cat < /dev/null > /dev/tcp/${KAFKA_HOST}/${KAFKA_PORT}" 2>/dev/null; then
            log "Kafka prêt !"; return 0
        fi
        sleep 5
    done
    err "Kafka non disponible. Arrêt."; exit 1
}

wait_spark() {
    log "Attente Spark Master..."
    for i in $(seq 1 60); do
        if curl -sf http://spark-master:8082 > /dev/null 2>&1; then
            log "Spark Master prêt !"; return 0
        fi
        sleep 5
    done
    err "Spark Master non disponible. Arrêt."; exit 1
}

run_spark_batch() {
    local trigger_file="$1"

    if [ -f "$LOCK_FILE" ]; then
        warn "Spark déjà en cours — attente fin du run précédent..."
        while [ -f "$LOCK_FILE" ]; do sleep 10; done
    fi

    log "======================================================"
    log "  NOUVEAU FICHIER DÉTECTÉ : ${trigger_file}"
    log "  Attente 30s (Logstash ingère les données)..."
    log "======================================================"
    sleep 30

    touch "$LOCK_FILE"

    log "[1/2] Lancement spark_batch_iceberg.py (FG + HW)..."
    $SPARK_SUBMIT \
        --master spark://spark-master:7077 \
        --deploy-mode client \
        --driver-memory 6g \
        --executor-memory 8g \
        --executor-cores 4 \
        --num-executors 2 \
        --conf spark.driver.maxResultSize=2g \
        --conf spark.memory.fraction=0.8 \
        --conf spark.sql.shuffle.partitions=64 \
        --conf spark.sql.adaptive.enabled=true \
        --conf spark.sql.adaptive.coalescePartitions.enabled=true \
        --conf spark.sql.parquet.compression.codec=snappy \
        --conf spark.network.timeout=600s \
        --conf spark.executor.heartbeatInterval=60s \
        --jars /opt/spark/extra-jars/iceberg-spark-runtime-3.5_2.12-1.5.0.jar,/opt/spark/extra-jars/spark-sql-kafka-0-10_2.12-3.5.3.jar,/opt/spark/extra-jars/spark-token-provider-kafka-0-10_2.12-3.5.3.jar,/opt/spark/extra-jars/kafka-clients-3.4.1.jar,/opt/spark/extra-jars/bundle-2.21.1.jar,/opt/spark/extra-jars/hadoop-aws-3.3.4.jar,/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar,/opt/spark/extra-jars/commons-pool2-2.11.1.jar \
        --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
        --conf spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog \
        --conf spark.sql.catalog.iceberg.type=rest \
        --conf spark.sql.catalog.iceberg.uri=http://iceberg-rest:8181 \
        --conf spark.sql.catalog.iceberg.warehouse=s3://iceberg/ \
        --conf spark.sql.catalog.iceberg.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
        --conf spark.sql.catalog.iceberg.s3.endpoint=http://minio1:9000 \
        --conf spark.hadoop.fs.s3a.endpoint=http://minio1:9000 \
        --conf spark.hadoop.fs.s3a.access.key=minioadmin \
        --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
        --conf spark.hadoop.fs.s3a.path.style.access=true \
        --conf spark.sql.catalog.iceberg.s3.region=us-east-1 \
        --conf spark.sql.catalog.iceberg.client.region=us-east-1 \
        --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
        --conf spark.driver.extraJavaOptions=-Daws.region=us-east-1 \
        --conf spark.executor.extraJavaOptions=-Daws.region=us-east-1 \
        "$SPARK_BATCH"

    [ $? -eq 0 ] && log "[1/2] spark_batch_iceberg.py TERMINÉ ✓" || err "[1/2] ÉCHOUÉ — ML tenté quand même"

    log "[2/2] Lancement ml_gold_pipeline.py (FG + HW)..."
    $SPARK_SUBMIT \
        --master spark://spark-master:7077 \
        --deploy-mode client \
        --driver-memory 6g \
        --executor-memory 8g \
        --executor-cores 4 \
        --num-executors 2 \
        --conf spark.driver.maxResultSize=2g \
        --conf spark.sql.shuffle.partitions=64 \
        --conf spark.sql.adaptive.enabled=true \
        --conf spark.network.timeout=600s \
        --jars /opt/spark/extra-jars/iceberg-spark-runtime-3.5_2.12-1.5.0.jar,/opt/spark/extra-jars/bundle-2.21.1.jar,/opt/spark/extra-jars/hadoop-aws-3.3.4.jar,/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar \
        --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
        --conf spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog \
        --conf spark.sql.catalog.iceberg.type=rest \
        --conf spark.sql.catalog.iceberg.uri=http://iceberg-rest:8181 \
        --conf spark.sql.catalog.iceberg.warehouse=s3://iceberg/ \
        --conf spark.sql.catalog.iceberg.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
        --conf spark.sql.catalog.iceberg.s3.endpoint=http://minio1:9000 \
        --conf spark.hadoop.fs.s3a.endpoint=http://minio1:9000 \
        --conf spark.hadoop.fs.s3a.access.key=minioadmin \
        --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
        --conf spark.hadoop.fs.s3a.path.style.access=true \
        --conf spark.sql.catalog.iceberg.s3.region=us-east-1 \
        --conf spark.sql.catalog.iceberg.client.region=us-east-1 \
        --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
        --conf spark.driver.extraJavaOptions=-Daws.region=us-east-1 \
        "$ML_PIPELINE"

    [ $? -eq 0 ] && log "[2/2] ml_gold_pipeline.py TERMINÉ ✓" || err "[2/2] ml_gold_pipeline.py ÉCHOUÉ"

    rm -f "$LOCK_FILE"
    log "======================================================"
    log "  PIPELINE COMPLET — En attente du prochain fichier..."
    log "======================================================"
}

# ── Polling de secours toutes les 60s ─────────────────────────
# Capte les fichiers copiés depuis le host (cp host→volume Docker)
# que inotifywait peut rater
polling_watcher() {
    log "[POLL] Polling de secours démarré (toutes les 60s)"
    while true; do
        sleep 60
        find "$DATA_DIR" -name "*.csv" -type f 2>/dev/null | sort > /tmp/current_csv_list.txt
        while read -r filepath; do
            if ! grep -qxF "$filepath" "$SEEN_FILES" 2>/dev/null; then
                warn "[POLL] Nouveau fichier détecté par polling : ${filepath}"
                echo "$filepath" >> "$SEEN_FILES"
                run_spark_batch "$filepath"
            fi
        done < /tmp/current_csv_list.txt
    done
}

# ── inotifywait principal ──────────────────────────────────────
inotify_watcher() {
    log "[INOTIFY] Surveillance démarrée (close_write + moved_to + create)"
    inotifywait -m -r \
        -e close_write \
        -e moved_to \
        -e create \
        --format '%w%f' \
        "$DATA_DIR" 2>/dev/null | \
    while read -r filepath; do
        [[ "$filepath" != *.csv ]] && continue
        if grep -qxF "$filepath" "$SEEN_FILES" 2>/dev/null; then
            continue
        fi
        log "[INOTIFY] CSV détecté : ${filepath}"
        echo "$filepath" >> "$SEEN_FILES"
        run_spark_batch "$filepath"
    done
}

# ═══════════════ MAIN ═══════════════
install_deps
wait_kafka
wait_spark
touch "$SEEN_FILES"

log "======================================================"
log "  WATCHER DÉMARRÉ"
log "  inotifywait (close_write + moved_to + create)"
log "  + polling toutes les 60s (fallback host→Docker volume)"
log "======================================================"

# Run initial si CSV déjà présents
EXISTING=$(find "$DATA_DIR" -name "*.csv" -type f 2>/dev/null)
if [ -n "$EXISTING" ]; then
    log "CSV existants détectés — run initial..."
    echo "$EXISTING" > "$SEEN_FILES"
    run_spark_batch "initial_run"
fi

# Polling en arrière-plan
polling_watcher &
POLL_PID=$!

# inotifywait en premier plan
inotify_watcher

kill $POLL_PID 2>/dev/null
