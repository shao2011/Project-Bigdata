#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.yml"
DATA_DIR="/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/kafka-brokers"

mkdir -p \
  "${DATA_DIR}/kafka-1" \
  "${DATA_DIR}/kafka-2" \
  "${DATA_DIR}/kafka-3"

# ---- Dựng 3 broker của kafka ----
docker compose -f "${COMPOSE_FILE}" up -d

echo "Waiting for Kafka brokers to become ready..."

# Check kakfa broker đã sẵn sàng chưa
broker_name="haons-kafka-1"
docker ps | grep "${broker_name}"
for attempt in $(seq 1 60); do
  if docker exec "${broker_name}" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${broker_name}":19092 \
    --list >/dev/null 2>&1; then
    break
  fi
  if [ "${attempt}" -eq 60 ]; then
    echo "Kafka did not become ready in time. Check logs with: docker logs <kafka_container_name>"
    exit 1
  fi
  sleep 2
done

# NOTE: Dựng 1 lần; có thể tạo/thêm topic mới nhiều lần.
# ---- Tạo/Thêm 1 topic ----
# (nếu chưa tồn tại)
TOPIC_NAMES=(
  txn-raw
  txn-clean
  txn-enriched
  txn-self-based-enrich
  window-sender-feats
  window-receiver-feats
  txn-sender-enrich
  txn-enrich
)
TOPIC_PARTITIONS=3
TOPIC_REPLICATION_FACTOR=3
broker_name="haons-kafka-1"

for topic_name in "${TOPIC_NAMES[@]}"; do
  docker exec "${broker_name}" /opt/kafka/bin/kafka-topics.sh \
    --create \
    --if-not-exists \
    --topic "${topic_name}" \
    --bootstrap-server "${broker_name}":19092 \
    --partitions "${TOPIC_PARTITIONS}" \
    --replication-factor "${TOPIC_REPLICATION_FACTOR}"
done

# Check topic đã được tạo thành công chưa 
# + Mô tả topic
for topic_name in "${TOPIC_NAMES[@]}"; do
  docker exec "${broker_name}" /opt/kafka/bin/kafka-topics.sh \
    --describe \
    --topic "${topic_name}" \
    --bootstrap-server "${broker_name}":19092
done


echo "Kafka is running."
echo "Host bootstrap servers: localhost:9092,localhost:9094,localhost:9096"
echo "Topics: ${TOPIC_NAMES[*]}"
