CREATE DATABASE IF NOT EXISTS fraud_db;

CREATE TABLE IF NOT EXISTS fraud_db.fraud_transactions_enriched
(
    txn_id String,

    step UInt32,
    type LowCardinality(String),
    amount Float64,

    nameOrig String,
    oldbalanceOrg Float64,
    newbalanceOrig Float64,

    nameDest String,
    oldbalanceDest Float64,
    newbalanceDest Float64,

    isFraud UInt8,
    isFlaggedFraud UInt8,

    simu_event_time DateTime64(3, 'Etc/UTC'),
    producer_send_time DateTime64(3, 'Etc/UTC'),
    inserted_at DateTime64(3, 'Etc/UTC') DEFAULT now64(3),

    is_debit UInt8,
    is_transfer UInt8,
    is_payment UInt8,
    is_cashin UInt8,
    is_cashout UInt8,

    is_night UInt8,
    day UInt16,
    hour UInt8,

    orig_is_customer UInt8,
    dest_is_customer UInt8,
    dest_is_merchant UInt8,
    txn_direction LowCardinality(String),

    orig_txn_count_1h UInt32,
    orig_txn_count_6h UInt32,
    orig_txn_count_24h UInt32,

    orig_amount_sum_1h Float64,
    orig_amount_sum_6h Float64,
    orig_amount_sum_24h Float64,

    orig_unique_dests_1h UInt32,
    orig_unique_dests_6h UInt32,
    orig_unique_dests_24h UInt32,

    orig_transfer_count_1h UInt32,
    orig_transfer_count_6h UInt32,
    orig_transfer_count_24h UInt32,

    orig_cashout_count_1h UInt32,
    orig_cashout_count_6h UInt32,
    orig_cashout_count_24h UInt32,

    dest_received_count_1h UInt32,
    dest_received_count_6h UInt32,
    dest_received_count_24h UInt32,

    dest_received_amount_sum_1h Float64,
    dest_received_amount_sum_6h Float64,
    dest_received_amount_sum_24h Float64,

    dest_unique_origins_1h UInt32,
    dest_unique_origins_6h UInt32,
    dest_unique_origins_24h UInt32,

    pred_fraud UInt8,

    kafka_topic LowCardinality(String),
    kafka_partition UInt16,
    kafka_offset UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(simu_event_time)
ORDER BY (step, simu_event_time, pred_fraud, type, txn_id);

CREATE VIEW IF NOT EXISTS fraud_db.v_fraud_transactions_enriched AS
SELECT *
FROM fraud_db.fraud_transactions_enriched;
