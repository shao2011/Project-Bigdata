Cài uv:
curl -LsSf https://astral.sh/uv/install.sh | sh

-------------------------- Cách chuyển từ code python bình thường sang chạy bằng spark (kafka-spark-kafka) -------------
0. Chuẩn bị 1 file python gồm code các hàm xủ lý của component. 
Trong đó, cần có 1 hàm sẽ dùng để import trong file code của spark.
Hàm đó cần nhận:
- input: raw_value (str)
- output: str (json.dumps())

1. Từ file "test_consumer.py" như 1 cái template, chỉnh sửa:
- import hàm xử lý cho 1 row, return ra 1 string (json.dumps())
- Bỏ cái hàm dummy đi
- Đổi 2 dòng udf thành dùng với hàm xử lý của mình vừa import

2. Chuẩn bị file Dockerfile (để build image cho cái spark-submit)


3. Chuẩn bị file docker-compose.yml (để dựng master/worker và spark-submit)


4. (?) Copy thư viện vào folder src/ (giống như a Tuân hướng dẫn lúc tạo folder zip để đẩy lên aws) 
=> để nếu cần dùng thì import được, đỡ phải install lúc build image (?)
Sau đó thêm cái sys.append(["cái path venv gì đó"])

---------------------------------------- Dựng/Chạy hệ thống --------------------------------------------
--------
1. Dựng kafka trước 
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/kafka-brokers

# dựng các brokers
docker compose up -d
broker_name="haons-kafka-1"
docker ps | grep "${broker_name}"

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

4. 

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
--start_sending_timestamp "2026-05-14T21:53:00+07:00" \
--interval_sec_between_steps 300

# mở terminal 2
cd Main-Pipeline/tools/_producers/
source .venv/bin/activate

python src/send_data_to_topic.py \
--input_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_2.csv" \
--bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
--topic "txn-raw" \
--key "nameOrig" \
--sleep_sec_between_rows 0.1 \
--start_sending_timestamp "2026-05-14T21:53:00+07:00" \
--interval_sec_between_steps 300

# mở terminal 3
cd Main-Pipeline/tools/_producers/
source .venv/bin/activate

python src/send_data_to_topic.py \
--input_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_3.csv" \
--bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
--topic "txn-raw" \
--key "nameOrig" \
--sleep_sec_between_rows 0.1 \
--start_sending_timestamp "2026-05-14T21:53:00+07:00" \
--interval_sec_between_steps 300

