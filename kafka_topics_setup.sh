#!/bin/bash

echo "? Attente démarrage Kafka..."
sleep 10

# ======================================================
# DATA1 (FORTINET)
# ======================================================

echo "?? DATA1 topics..."

docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_raw_all \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_security_events \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_traffic_flow \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_performance \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_device_inventory \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

# ======================================================
# DATA2 (NETWORK) - FIX IMPORTANT ICI
# ======================================================

echo "?? DATA2 topics..."

# RAW logs (IMPORTANT)
docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_network_raw_all \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

# SECURITY logs
docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_network_security \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

# AUTH logs
docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_network_auth \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

# ======================================================
# VERIFICATION
# ======================================================

echo ""
echo "===================================="
echo "?? TOPICS CREATED:"
echo "===================================="

docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list

echo ""
echo "? DONE - ALL TOPICS READY"