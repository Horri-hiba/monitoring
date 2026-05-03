#!/bin/bash

# 🔧 CRÉATION DE TOUS LES TOPICS KAFKA
# ====================================
# Data1 (Fortinet) + Data2 (Network)

echo "⏳ Attente du démarrage de Kafka..."
sleep 10

# ============ TOPICS DATA1 (FORTINET) ============

echo ""
echo "📊 Création des topics DATA1 (Fortinet)..."
echo ""

# Topic 1: Raw data brut
docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_raw_all \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists
echo "✅ Topic 'fg_raw_all' créé"

# Topic 2: Événements de sécurité
docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_security_events \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists
echo "✅ Topic 'fg_security_events' créé"

# Topic 3: Flux de trafic
docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_traffic_flow \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists
echo "✅ Topic 'fg_traffic_flow' créé"

# Topic 4: Performance
docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_performance \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists
echo "✅ Topic 'fg_performance' créé"

# Topic 5: Inventaire des devices
docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_device_inventory \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists
echo "✅ Topic 'fg_device_inventory' créé"

# ============ TOPICS DATA2 (NETWORK) ============

echo ""
echo "📊 Création des topics DATA2 (Network)..."
echo ""

# Topic: Network logs
docker exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic fg_network_logs \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists
echo "✅ Topic 'fg_network_logs' créé"

# ============ VÉRIFICATION ============

echo ""
echo "========================================="
echo "📋 Topics créés:"
echo "========================================="

docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list

echo ""
echo "✅ TOUS LES TOPICS CRÉÉS AVEC SUCCÈS!"
echo ""
