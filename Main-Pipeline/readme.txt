Cài uv:
curl -LsSf https://astral.sh/uv/install.sh | sh

---------------------------------------- Dựng/Chạy hệ thống (New) ----------------------------------------------
source docker-compose-up-all.sh
chạy các producers (lệnh producers.sh) trong 3 termnial mới 
( Đợi cho đến khi các producers gửi hết data - hoặc tự Ctrl + C dừng gửi data )
source docker_compose_down_all.sh
Reset dir output/chkpt của các component: rename lại v1/output -> v1/output-xX

(Đừng đọc ở đây trở xuống)
---------------------------------------- Dựng/Chạy hệ thống (depre) --------------------------------------------
--------
1. Dựng kafka trước 
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/kafka-brokers

# dựng các brokers
docker compose up -d
broker_name="haons-kafka-1"
docker ps | grep "${broker_name}"
docker ps | grep "haons-clean-txn-spark-submit"
 
# Tạo/thêm 1 topic mới
broker_name="haons-kafka-3" # "haons-kafka-1" # "haons-kafka-2" # "haons-kafka-3"
topic_name=txn-enrich-fraud # txn-clean # txn-raw # txn-self-based-enrich # window-receiver-feats # window-sender-feats # txn-enrich # txn-enrich-fraud
TOPIC_PARTITIONS=3
TOPIC_REPLICATION_FACTOR=3
docker exec "${broker_name}" /opt/kafka/bin/kafka-topics.sh \
--create \
--if-not-exists \
--topic "${topic_name}" \
--bootstrap-server "${broker_name}":19092 \
--partitions "${TOPIC_PARTITIONS}" \
--replication-factor "${TOPIC_REPLICATION_FACTOR}"

# Kiểm tra/mô tả về topic
docker exec "${broker_name}" /opt/kafka/bin/kafka-topics.sh \
--describe \
--topic "${topic_name}" \
--bootstrap-server "${broker_name}":19092

---------
2. Dựng clean-txn (cụm spark): Spark master/workers + spark-submit
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/clean-txn
docker compose up --build

3. Dựng enrich-txn (cụm spark)
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/enrich-txn
docker compose up --build

4. Dựng concat
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/concat-enrich-feats
docker compose up --build


url superset: http://127.0.0.1:18088

---------
N. Dựng các producers
# mở terminal 1
cd Main-Pipeline/tools/_producers/
source .venv/bin/activate

python src/send_data_to_topic.py \
--input_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_1.csv" \
--bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
--topic "txn-raw" \
--key "nameOrig" \
--sleep_sec_between_rows 0.1 \
--start_sending_timestamp "2026-05-15T03:05:00+07:00" \
--interval_sec_between_steps 10

# mở terminal 2
cd Main-Pipeline/tools/_producers/
source .venv/bin/activate

python src/send_data_to_topic.py \
--input_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_2.csv" \
--bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
--topic "txn-raw" \
--key "nameOrig" \
--sleep_sec_between_rows 0.1 \
--start_sending_timestamp "2026-05-15T03:35:00+07:00" \
--interval_sec_between_steps 10

# mở terminal 3
cd Main-Pipeline/tools/_producers/
source .venv/bin/activate

python src/send_data_to_topic.py \
--input_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_3.csv" \
--bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
--topic "txn-raw" \
--key "nameOrig" \
--sleep_sec_between_rows 0.1 \
--start_sending_timestamp "2026-05-15T03:35:00+07:00" \
--interval_sec_between_steps 10

