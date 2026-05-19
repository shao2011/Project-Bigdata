# warm-up: truyền 1 transaction vào để check xem hệ thống đã ready hết chưa đã!
# NOTE: Khi nào cái topic txn-enrich-fraud nó output ra cho cái txn này thì mới là
# hệ thống đã ready. Mới bắt đầu chạy producer bắn data.
cd Main-Pipeline/tools/_producers/
source .venv/bin/activate

python src/send_data_to_topic.py \
--input_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_0_warmup.csv" \
--bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
--topic "txn-raw" \
--key_column nameOrig \
--sleep_sec_between_rows 0.1 \
--start_sending_timestamp "2026-05-19T21:52:00+07:00"


# mở terminal 1
cd Main-Pipeline/tools/_producers/
source .venv/bin/activate

python src/send_data_to_topic.py \
--input_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_1.csv" \
--bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
--topic "txn-raw" \
--key_column nameOrig \
--sleep_sec_between_rows 0.1 \
--start_sending_timestamp "2026-05-19T22:02:00+07:00"

# mở terminal 2
cd Main-Pipeline/tools/_producers/
source .venv/bin/activate

python src/send_data_to_topic.py \
--input_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_2.csv" \
--bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
--topic "txn-raw" \
--key_column nameOrig \
--sleep_sec_between_rows 0.1 \
--start_sending_timestamp "2026-05-19T22:02:00+07:00"

# mở terminal 3
cd Main-Pipeline/tools/_producers/
source .venv/bin/activate

python src/send_data_to_topic.py \
--input_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_3.csv" \
--bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
--topic "txn-raw" \
--key_column nameOrig \
--sleep_sec_between_rows 0.1 \
--start_sending_timestamp "2026-05-19T22:02:00+07:00"