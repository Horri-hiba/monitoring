#!/bin/bash
# ============================================================
# verify.sh — Vérifie que le pipeline automatique fonctionne
# Usage : bash verify.sh
# ============================================================

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
BLUE='\033[0;34m'
BOLD='\033[1m'
NC='\033[0m'

ok()   { echo -e "  ${GREEN}✓${NC} $1"; }
fail() { echo -e "  ${RED}✗${NC} $1"; }
warn() { echo -e "  ${YELLOW}⚠${NC} $1"; }
info() { echo -e "  ${BLUE}→${NC} $1"; }
sep()  { echo -e "\n${BOLD}$1${NC}"; echo "$(printf '─%.0s' {1..50})"; }

# ════════════════════════════════════════════════════════════
sep "1. ÉTAT DES CONTENEURS"
# ════════════════════════════════════════════════════════════

CONTAINERS=(
    "logstash_batch"
    "kafka_batch"
    "spark_watcher_batch"
    "spark_master_batch"
    "spark_worker1_batch"
    "spark_worker2_batch"
    "minio1_batch"
    "iceberg_rest_batch"
    "ollama_batch"
)

all_up=true
for c in "${CONTAINERS[@]}"; do
    status=$(docker inspect --format='{{.State.Status}}' "$c" 2>/dev/null)
    if [ "$status" == "running" ]; then
        ok "$c → running"
    else
        fail "$c → ${status:-introuvable}"
        all_up=false
    fi
done

# ════════════════════════════════════════════════════════════
sep "2. SINCEDB LOGSTASH (anti-doublons)"
# ════════════════════════════════════════════════════════════

SINCEDB=$(docker exec logstash_batch cat /var/lib/logstash/sincedb/batch.sincedb 2>/dev/null)
if [ -n "$SINCEDB" ]; then
    ok "sincedb présent et non vide"
    echo "$SINCEDB" | head -3 | while read line; do
        info "  $line"
    done
    echo ""
    info "Format : <inode> <major> <minor> <position> <timestamp> <chemin>"
    info "La position = offset lu dans le fichier → si elle grandit c'est bon"
else
    warn "sincedb vide ou absent (normal au 1er démarrage avant le 1er fichier)"
fi

# ════════════════════════════════════════════════════════════
sep "3. TOPICS KAFKA — NOMBRE DE MESSAGES"
# ════════════════════════════════════════════════════════════

TOPICS=(
    "fg_raw_all"
    "fg_security_events"
    "fg_traffic_flow"
    "fg_performance"
    "fg_device_inventory"
    "hw_raw_all"
    "hw_security_events"
    "hw_auth_events"
)

for topic in "${TOPICS[@]}"; do
    count=$(docker exec kafka_batch /opt/kafka/bin/kafka-run-class.sh \
        kafka.tools.GetOffsetShell \
        --broker-list localhost:9092 \
        --topic "$topic" \
        --time -1 2>/dev/null | awk -F: '{sum+=$3} END{print sum}')

    if [ -z "$count" ]; then
        count="0"
    fi

    if [ "$count" -gt 0 ] 2>/dev/null; then
        ok "$topic → ${count} messages"
    else
        warn "$topic → vide (normal si aucun fichier reçu)"
    fi
done

# ════════════════════════════════════════════════════════════
sep "4. WATCHER — LOGS EN TEMPS RÉEL"
# ════════════════════════════════════════════════════════════

echo ""
info "Dernières lignes du spark-watcher (surveillance des fichiers) :"
echo ""
docker logs spark_watcher_batch --tail=20 2>/dev/null | grep -E "WATCHER|FICHIER|PIPELINE|Spark|inotify|CSV" | tail -10

# ════════════════════════════════════════════════════════════
sep "5. TEST : SIMULER UN NOUVEAU FICHIER"
# ════════════════════════════════════════════════════════════

echo ""
info "Pour simuler un nouveau fichier FortiGate :"
echo ""
echo "  cp ./data/fortigate_existing.csv ./data/fortigate_test_$(date +%s).csv"
echo ""
info "Ensuite surveille le watcher en temps réel :"
echo ""
echo "  docker logs -f spark_watcher_batch"
echo ""
info "Tu verras apparaître :"
echo "  [WATCHER] NOUVEAU FICHIER DÉTECTÉ : /data/fortigate_test_xxx.csv"
echo "  [WATCHER] [1/2] Lancement spark_batch_iceberg.py..."
echo "  [TIMING]  FG Bronze write : 2m 15s — 9 245 320 lignes"
echo "  [WATCHER] [2/2] Lancement ml_gold_pipeline.py..."
echo "  [WATCHER] PIPELINE COMPLET — En attente du prochain fichier..."

# ════════════════════════════════════════════════════════════
sep "6. VÉRIFIER LES TABLES ICEBERG (après un run Spark)"
# ════════════════════════════════════════════════════════════

echo ""
info "Compte les lignes dans les tables Iceberg via Trino :"
echo ""

TRINO_TABLES=(
    "iceberg.bronze.fg_events_raw"
    "iceberg.silver.fg_events_clean"
    "iceberg.gold.fg_kpi_hourly"
    "iceberg.huawei_bronze.hw_events_raw"
    "iceberg.huawei_silver.hw_events_clean"
    "iceberg.huawei_gold.hw_kpi_hourly"
    "iceberg.gold_ml.fg_anomaly_scores"
    "iceberg.huawei_gold_ml.hw_anomaly_scores"
    "iceberg.meta.kafka_offsets"
)

for table in "${TRINO_TABLES[@]}"; do
    result=$(docker exec trino_batch trino \
        --server http://localhost:8080 \
        --catalog iceberg \
        --execute "SELECT COUNT(*) FROM ${table}" 2>/dev/null | tail -1 | tr -d ' ')

    if [ -n "$result" ] && [ "$result" -gt 0 ] 2>/dev/null; then
        ok "$table → ${result} lignes"
    elif [ "$result" == "0" ]; then
        warn "$table → vide (Spark pas encore lancé)"
    else
        warn "$table → inaccessible (Trino pas prêt ou table non créée)"
    fi
done

# ════════════════════════════════════════════════════════════
sep "7. VÉRIFIER L'OFFSET TRACKING (anti-doublons Kafka)"
# ════════════════════════════════════════════════════════════

echo ""
info "Affiche les offsets sauvegardés (Spark ne relira pas ces messages) :"
echo ""
echo "  docker exec trino_batch trino --server http://localhost:8080 \\"
echo "    --execute \"SELECT topic, last_offset_json, processed_at"
echo "               FROM iceberg.meta.kafka_offsets"
echo "               ORDER BY processed_at DESC LIMIT 10\""

# ════════════════════════════════════════════════════════════
sep "8. RÉSUMÉ"
# ════════════════════════════════════════════════════════════

echo ""
if $all_up; then
    ok "Tous les conteneurs sont UP"
    info "Le pipeline est opérationnel :"
    info "  Routeur/Switch dépose CSV → Logstash ingère (sincedb) → Kafka"
    info "  inotifywait détecte le fichier → Spark FG+HW → ML FG+HW"
    info "  Tout automatiquement, sans intervention manuelle"
else
    fail "Certains conteneurs sont DOWN — relancer avec :"
    echo ""
    echo "  docker compose -f docker-compose-batch.yml up -d"
fi
echo ""
