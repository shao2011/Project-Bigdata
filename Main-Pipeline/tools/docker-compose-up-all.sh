mkdir -p /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output

# ---- Kafka brokers ----
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/kafka-brokers

# dựng các brokers
docker compose up -d --force-recreate

# Tạo/thêm các topic, phân bổ lệnh create theo round robin qua các broker.
broker_names=("haons-kafka-1" "haons-kafka-2" "haons-kafka-3")
topic_names=(
  "txn-raw"
  "txn-clean"
  "txn-enriched"
  "txn-self-based-enrich"
  "window-sender-feats"
  "window-receiver-feats"
  # "txn-sender-enrich"
  "txn-enrich"
  "txn-enrich-fraud"
)
TOPIC_PARTITIONS=3
TOPIC_REPLICATION_FACTOR=3

for topic_index in "${!topic_names[@]}"; do
  broker_name="${broker_names[$((topic_index % ${#broker_names[@]}))]}"
  topic_name="${topic_names[topic_index]}"

  docker exec "${broker_name}" /opt/kafka/bin/kafka-topics.sh \
    --create \
    --if-not-exists \
    --topic "${topic_name}" \
    --bootstrap-server "${broker_name}":19092 \
    --partitions "${TOPIC_PARTITIONS}" \
    --replication-factor "${TOPIC_REPLICATION_FACTOR}"
done

# sleep 60
# ---- Clean txn ----
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/clean-txn
docker compose up --build -d --force-recreate

# ---- enrich-txn old -----
# cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/enrich-txn
# docker compose up --build -d --force-recreate

# ---- enrich-txn-new -----
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/enrich-txn-new
docker compose up --build -d --force-recreate

# ---- concat ----
# cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/concat-enrich-feats
# docker compose up --build -d --force-recreate
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/concat-enrich-feats
docker compose -f docker-compose.redis.yml up --build -d --remove-orphans

# ---- model ----
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/fraud-detection-model
docker compose up --build -d --force-recreate


# ---- compute latency/throughput ----
# sleep 15
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/
source /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/clean-txn/.venv/bin/activate

topic_name=txn-enrich-fraud
python print_kafka_topic.py \
  --bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
  --topic "${topic_name}" \
  --from_beginning \
  --group_id "print-txn-clean-test-13" \
  --output_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/latency-${topic_name}.csv"

# back lại về dir gốc
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools
