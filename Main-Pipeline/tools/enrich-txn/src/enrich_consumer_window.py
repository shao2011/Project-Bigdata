#!/usr/bin/env python3

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    approx_count_distinct,
    col,
    count,
    floor,
    from_json,
    lit,
    struct,
    sum as spark_sum,
    to_json,
    to_timestamp,
    trim,
    when,
    window,
)
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StringType, StructField, StructType


DEFAULT_BOOTSTRAP_SERVERS = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
DEFAULT_INPUT_TOPIC = "txn-clean"
DEFAULT_ROW_OUTPUT_TOPIC = "txn-self-based-enrich"
DEFAULT_SENDER_FEATURES_TOPIC = "window-sender-feats"
DEFAULT_RECEIVER_FEATURES_TOPIC = "window-receiver-feats"
DEFAULT_CHECKPOINT_LOCATION = "/opt/spark/checkpoints/enrich-txn-window"
DEFAULT_WATERMARK_DELAY = "1 hours"
DEFAULT_SLIDE_DURATION = "1 hour"

HISTORY_WINDOWS = ((1, "1 hour"), (6, "6 hours"), (24, "24 hours"))
REQUIRED_FIELDS = [
    "txn_id",
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
    "isFlaggedFraud",
]
OPTIONAL_FIELDS = [
    # "txn_id",
    "simu_event_time",
    "producer_send_time",
    "raw_value",
    "invalid",
]
TRANSACTION_FIELDS = REQUIRED_FIELDS + OPTIONAL_FIELDS
TRANSACTION_TYPES = {
    "is_debit": "DEBIT",
    "is_cashin": "CASH_IN",
    "is_cashout": "CASH_OUT",
    "is_transfer": "TRANSFER",
    "is_payment": "PAYMENT",
}

TRANSACTION_SCHEMA = StructType(
    [StructField(field, StringType()) for field in TRANSACTION_FIELDS]
)


def parse_args() -> argparse.Namespace:
    """Parse options for the Spark-window enrichment example."""
    parser = argparse.ArgumentParser(
        description="Spark Structured Streaming window-based enrichment example."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--input_topic", default=DEFAULT_INPUT_TOPIC)
    parser.add_argument("--row_output_topic", default=DEFAULT_ROW_OUTPUT_TOPIC)
    parser.add_argument(
        "--sender_features_topic", default=DEFAULT_SENDER_FEATURES_TOPIC
    )
    parser.add_argument(
        "--receiver_features_topic", default=DEFAULT_RECEIVER_FEATURES_TOPIC
    )
    parser.add_argument("--checkpoint_location", default=DEFAULT_CHECKPOINT_LOCATION)
    parser.add_argument("--watermark_delay", default=DEFAULT_WATERMARK_DELAY)
    parser.add_argument("--slide_duration", default=DEFAULT_SLIDE_DURATION)
    parser.add_argument("--shuffle_partitions", default="3")
    parser.add_argument("--from_beginning", action="store_true")
    parser.add_argument("--watermark_deduplication", required=False, default="1 hours")
    return parser.parse_args()


def checkpoint_path(root: str, name: str) -> str:
    """Return a per-query checkpoint path under one component checkpoint root."""
    return f"{root.rstrip('/')}/{name}"


def window_suffix(hours: int) -> str:
    """Return the feature suffix used by the offline training feature names."""
    return f"{hours}h"

# ---- Hàm đọc input txn stream từ topic txn-clean
def read_input_clean_txns_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    input_topic: str,
    *,
    from_beginning: bool,
    watermark_deduplication: str = "1 hours"
) -> DataFrame:
    """Read cleaned Kafka transactions and derive Spark helper columns."""
    starting_offsets = "earliest" if from_beginning else "latest"

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", input_topic)
        .option("startingOffsets", starting_offsets)
        .load()
    )

    parsed = kafka_stream.select(
        col("key").cast("string").alias("key"),
        col("topic").alias("source_topic"),
        col("partition").alias("source_partition"),
        col("offset").alias("source_offset"),
        from_json(col("value").cast("string"), TRANSACTION_SCHEMA).alias("txn"),
    )

    transactions = parsed.select(
        "key",
        "source_topic",
        "source_partition",
        "source_offset",
        *[col(f"txn.{field}").alias(field) for field in TRANSACTION_FIELDS],
        trim(col("txn.step")).cast("int").alias("step_int"),
        trim(col("txn.amount")).cast("double").alias("amount_double"),
        trim(col("txn.type")).alias("txn_type"),
    )

    # Spark windows need a timestamp column. The upstream producer already adds
    # simu_event_time, so use that directly instead of deriving a synthetic time
    # from step_int.
    transactions_with_timestamp = transactions.withColumn(
        "event_time",
        to_timestamp(trim(col("simu_event_time")), "yyyy-MM-dd'T'HH:mm:ss"),
    )

    # DEDPLICATE: Ensure duplicates in input topic does not affect window-based processing later. 
    # => Ensure "Exactly-once processing semantics" for output of window-based processing.
    dedup_transactions = (
        transactions_with_timestamp
        .withWatermark("event_time", watermark_deduplication)
        .dropDuplicatesWithinWatermark(["txn_id"])
    )

    return dedup_transactions

# ---- Các hàm phục vụ cho tính self-based feature
def add_row_features(transactions: DataFrame) -> DataFrame:
    """Add current-row features and keep one output row per input transaction."""
    zero_based_step = col("step_int") - lit(1)
    orig_prefix = trim(col("nameOrig")).substr(1, 1)
    dest_prefix = trim(col("nameDest")).substr(1, 1)

    enriched = transactions
    for feature_name, txn_type in TRANSACTION_TYPES.items():
        enriched = enriched.withColumn(
            feature_name,
            when(col("txn_type") == lit(txn_type), lit(1)).otherwise(lit(0)),
        )

    return (
        enriched.withColumn("hour", zero_based_step % lit(24))
        .withColumn("day", floor(zero_based_step / lit(24)) + lit(1))
        .withColumn(
            "is_night",
            when((col("hour") >= lit(22)) | (col("hour") < lit(6)), lit(1)).otherwise(
                lit(0)
            ),
        )
        .withColumn(
            "orig_is_customer",
            when(orig_prefix == lit("C"), lit(1)).otherwise(lit(0)),
        )
        .withColumn(
            "dest_is_customer",
            when(dest_prefix == lit("C"), lit(1)).otherwise(lit(0)),
        )
        .withColumn(
            "dest_is_merchant",
            when(dest_prefix == lit("M"), lit(1)).otherwise(lit(0)),
        )
        .withColumn(
            "txn_direction",
            when((orig_prefix == lit("C")) & (dest_prefix == lit("C")), lit("CC"))
            .when((orig_prefix == lit("C")) & (dest_prefix == lit("M")), lit("CM"))
            .when((orig_prefix == lit("M")) & (dest_prefix == lit("C")), lit("MC"))
            .when((orig_prefix == lit("M")) & (dest_prefix == lit("M")), lit("MM"))
            .otherwise(lit("UNKNOWN")),
        )
    )

def row_output_columns() -> list[str]:
    """Return columns written to the row-level output topic."""
    return [
        *TRANSACTION_FIELDS,
        "event_time",
        *TRANSACTION_TYPES.keys(),
        "hour",
        "day",
        "is_night",
        "orig_is_customer",
        "dest_is_customer",
        "dest_is_merchant",
        "txn_direction",
    ]

def build_self_based_enrich_stream(transactions: DataFrame) -> DataFrame:
    """Convert row-level features to Kafka key/value columns."""
    row_features = add_row_features(transactions) # NOTE: đây là 1 stream
    return row_features.select(
        col("key").cast("string").alias("key"),
        to_json(
            struct(*[col(name) for name in row_output_columns()]),
            {"ignoreNullFields": "true"},
        ).alias("value"),
    )


# ---- Các hàm phục vụ cho tính history-based feature
def build_sender_history_based_feat_enrich_stream(
    transactions: DataFrame,
    hours: int,
    window_duration: str,
    slide_duration: str,
    watermark_delay: str,
) -> DataFrame:
    """Build delayed sender feature-table rows using Spark event-time windows."""
    suffix = window_suffix(hours) # f"{hours}h"
    features = (
        transactions
        .groupBy(
            window(col("event_time"), window_duration, slide_duration).alias(
                "feature_window"
            ),
            col("nameOrig"),
        )
        .agg(
            count("*").alias(f"orig_txn_count_{suffix}"),
            spark_sum("amount_double").alias(f"orig_amount_sum_{suffix}"),
            approx_count_distinct("nameDest").alias(f"orig_unique_dests_{suffix}"),
            count(when(col("txn_type") == lit("TRANSFER"), lit(1))).alias(
                f"orig_transfer_count_{suffix}"
            ),
            count(when(col("txn_type") == lit("CASH_OUT"), lit(1))).alias(
                f"orig_cashout_count_{suffix}"
            ),
        )
        .select(
            lit("sender").alias("feature_type"),
            lit(suffix).alias("window_size"),
            col("feature_window.start").alias("window_start"),
            col("feature_window.end").alias("window_end"),
            "nameOrig",

            f"orig_txn_count_{suffix}",
            f"orig_amount_sum_{suffix}",
            f"orig_unique_dests_{suffix}",
            f"orig_transfer_count_{suffix}",
            f"orig_cashout_count_{suffix}",
        )
    )

    return features.select(
        col("nameOrig").cast("string").alias("key"),
        to_json(struct(*[col(name) for name in features.columns])).alias("value"),
    )

def build_receiver_history_based_feat_enrich_stream(
    transactions: DataFrame,
    hours: int,
    window_duration: str,
    slide_duration: str,
    watermark_delay: str,
) -> DataFrame:
    """Build delayed receiver feature-table rows using Spark event-time windows."""
    suffix = window_suffix(hours)
    features = (
        transactions
        .groupBy(
            window(col("event_time"), window_duration, slide_duration).alias(
                "feature_window"
            ),
            col("nameDest"),
        )
        .agg(
            count("*").alias(f"dest_received_count_{suffix}"),
            spark_sum("amount_double").alias(f"dest_received_amount_sum_{suffix}"),
            approx_count_distinct("nameOrig").alias(
                f"dest_unique_origins_{suffix}"
            ),
        )
        .select(
            lit("receiver").alias("feature_type"),
            lit(suffix).alias("window_size"),
            col("feature_window.start").alias("window_start"),
            col("feature_window.end").alias("window_end"),
            "nameDest",
            f"dest_received_count_{suffix}",
            f"dest_received_amount_sum_{suffix}",
            f"dest_unique_origins_{suffix}",
        )
    )

    return features.select(
        col("nameDest").cast("string").alias("key"),
        to_json(struct(*[col(name) for name in features.columns])).alias("value"),
    )


# ---- (hàm nối kafka output topic)
def start_kafka_query(
    stream: DataFrame,
    bootstrap_servers: str,
    output_topic: str,
    checkpoint_location: str,
    output_mode: str,
) -> StreamingQuery:
    """
    Bắt đầu execute cái stream, và output ra topic output đã truyền.   
    Chỉ khi chạy lệnh writeStream trong hàm này, thì các code mới bắt đầu thực sự execute cái stream truyền vào.  
    Các phép tính đã add trước đó, chỉ là để spark xây dựng plan.  
    Start one Kafka sink query. Only this part starts real execution. 
    """
    return (
        stream.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", output_topic)
        .option("checkpointLocation", checkpoint_location)
        .outputMode(output_mode)
        .start()
    )

# Hàm MAIN
def start_stream(args: argparse.Namespace) -> None:
    """Start row output and delayed feature-table output queries."""
    # Tạo session
    spark = (
        SparkSession.builder.appName("enrich-txn-window-stream")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    
    # Khởi tạo 1 stream/dòng chứa các input data - lấy từ nguồn là topic txn-clean
    # NOTE: đây là 1 stream
    input_transactions_stream = read_input_clean_txns_stream(
        spark=spark,
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        from_beginning=args.from_beginning,
        watermark_deduplication=args.watermark_deduplication
        
    ).filter(col("event_time").isNotNull())

    # khởi tạo list, để khởi tạo và chạy 3 cái stream cùng 1 lúc.
    queries: list[StreamingQuery] = list()

    # khởi tạo/xây dựng và chạy stream self-based enrichment
    queries.append(
        start_kafka_query(
            stream=build_self_based_enrich_stream(input_transactions_stream),
            bootstrap_servers=args.bootstrap_servers,
            output_topic=args.row_output_topic,
            checkpoint_location=checkpoint_path(args.checkpoint_location, "rows"),
            output_mode="append",
        )
    )

    for hours, duration in HISTORY_WINDOWS:
        # khởi tạo/xây dựng và chạy stream history-based enrichment: các sender features, ứng với 1 hour nào đó
        # Dù là hour 1 hay 6 hay 24 thì vẫn output ra 1 topic chung: sender_features_topic
        queries.append(
            start_kafka_query(
                stream=build_sender_history_based_feat_enrich_stream(
                    transactions=input_transactions_stream,
                    hours=hours,
                    window_duration=duration,
                    slide_duration=args.slide_duration,
                    watermark_delay=args.watermark_delay,
                ),
                bootstrap_servers=args.bootstrap_servers,
                output_topic=args.sender_features_topic,
                checkpoint_location=checkpoint_path(
                    args.checkpoint_location, f"sender-{hours}h"
                ),
                output_mode="update", # output_mode="append",
            )
        )

        # khởi tạo/xây dựng và chạy stream history-based enrichment: các sender features, ứng với 1 hour nào đó
        # Dù là hour 1 hay 6 hay 24 thì vẫn output ra 1 topic chung: receiver_features_topic
        queries.append(
            start_kafka_query(
                stream=build_receiver_history_based_feat_enrich_stream(
                    transactions=input_transactions_stream,
                    hours=hours,
                    window_duration=duration,
                    slide_duration=args.slide_duration,
                    watermark_delay=args.watermark_delay,
                ),
                bootstrap_servers=args.bootstrap_servers,
                output_topic=args.receiver_features_topic,
                checkpoint_location=checkpoint_path(
                    args.checkpoint_location, f"receiver-{hours}h"
                ),
                output_mode="update", # output_mode="append",
            )
        )

    spark.streams.awaitAnyTermination()

    for query in queries:
        query.stop()


def main() -> None:
    start_stream(parse_args())


if __name__ == "__main__":
    main()
