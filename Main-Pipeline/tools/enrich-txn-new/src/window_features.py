#!/usr/bin/env python3

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    approx_count_distinct,
    col,
    concat_ws,
    count,
    current_timestamp,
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
DEFAULT_SENDER_FEATURES_TOPIC = "window-sender-feats"
DEFAULT_RECEIVER_FEATURES_TOPIC = "window-receiver-feats"
DEFAULT_CHECKPOINT_LOCATION = "/opt/spark/checkpoints/enrich-txn-new-window"
DEFAULT_SLIDE_DURATION = "1 hour"
DEFAULT_TRIGGER_INTERVAL = "2 seconds"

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
    "simu_event_time",
    "producer_send_time",
    "raw_value",
    "invalid",
]
TRANSACTION_FIELDS = REQUIRED_FIELDS + OPTIONAL_FIELDS

TRANSACTION_SCHEMA = StructType(
    [StructField(field, StringType()) for field in TRANSACTION_FIELDS]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Spark window feature app for sender or receiver enrichment."
    )
    parser.add_argument("--feature_role", choices=("sender", "receiver"), required=True)
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--input_topic", default=DEFAULT_INPUT_TOPIC)
    parser.add_argument(
        "--sender_features_topic", default=DEFAULT_SENDER_FEATURES_TOPIC
    )
    parser.add_argument(
        "--receiver_features_topic", default=DEFAULT_RECEIVER_FEATURES_TOPIC
    )
    parser.add_argument("--checkpoint_location", default=DEFAULT_CHECKPOINT_LOCATION)
    parser.add_argument("--slide_duration", default=DEFAULT_SLIDE_DURATION)
    parser.add_argument("--trigger_interval", default=DEFAULT_TRIGGER_INTERVAL)
    parser.add_argument("--shuffle_partitions", default="3")
    parser.add_argument("--from_beginning", action="store_true")
    parser.add_argument("--watermark_deduplication", required=False, default="1 hour")
    return parser.parse_args()


def checkpoint_path(root: str, name: str) -> str:
    return f"{root.rstrip('/')}/{name}"


def window_suffix(hours: int) -> str:
    return f"{hours}h"


def output_topic_for_role(args: argparse.Namespace) -> str:
    if args.feature_role == "sender":
        return args.sender_features_topic
    return args.receiver_features_topic


def read_input_clean_txns_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    input_topic: str,
    *,
    from_beginning: bool,
    watermark_deduplication: str = "1 hour",
) -> DataFrame:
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
        trim(col("txn.amount")).cast("double").alias("amount_double"),
        trim(col("txn.type")).alias("txn_type"),
    )

    transactions_with_timestamp = transactions.withColumn(
        "event_time",
        to_timestamp(trim(col("simu_event_time")), "yyyy-MM-dd'T'HH:mm:ss"),
    ).filter(col("event_time").isNotNull())

    return (
        transactions_with_timestamp.withWatermark(
            "event_time", watermark_deduplication
        ).dropDuplicatesWithinWatermark(["txn_id"])
    )


def build_sender_features(
    transactions: DataFrame,
    hours: int,
    window_duration: str,
    slide_duration: str,
) -> DataFrame:
    suffix = window_suffix(hours)
    features = (
        transactions.groupBy(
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
            current_timestamp().alias("update_at"),
        )
    )

    return features.select(
        concat_ws(
            "|",
            col("feature_type"),
            col("window_size"),
            col("nameOrig"),
            col("window_end").cast("string"),
        )
        .cast("string")
        .alias("key"),
        to_json(struct(*[col(name) for name in features.columns])).alias("value"),
    )


def build_receiver_features(
    transactions: DataFrame,
    hours: int,
    window_duration: str,
    slide_duration: str,
) -> DataFrame:
    suffix = window_suffix(hours)
    features = (
        transactions.groupBy(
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
            current_timestamp().alias("update_at"),
        )
    )

    return features.select(
        concat_ws(
            "|",
            col("feature_type"),
            col("window_size"),
            col("nameDest"),
            col("window_end").cast("string"),
        )
        .cast("string")
        .alias("key"),
        to_json(struct(*[col(name) for name in features.columns])).alias("value"),
    )


def build_features_for_role(
    transactions: DataFrame,
    feature_role: str,
    hours: int,
    window_duration: str,
    slide_duration: str,
) -> DataFrame:
    if feature_role == "sender":
        return build_sender_features(
            transactions=transactions,
            hours=hours,
            window_duration=window_duration,
            slide_duration=slide_duration,
        )
    return build_receiver_features(
        transactions=transactions,
        hours=hours,
        window_duration=window_duration,
        slide_duration=slide_duration,
    )


def start_kafka_query(
    stream: DataFrame,
    bootstrap_servers: str,
    output_topic: str,
    checkpoint_location: str,
    output_mode: str,
    trigger_interval: str | None = None,
) -> StreamingQuery:
    writer = (
        stream.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", output_topic)
        .option("checkpointLocation", checkpoint_location)
        .outputMode(output_mode)
    )
    if trigger_interval:
        writer = writer.trigger(processingTime=trigger_interval)
    return writer.start()


def start_stream(args: argparse.Namespace) -> None:
    spark = (
        SparkSession.builder.appName(f"enrich-txn-new-{args.feature_role}-window")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    input_transactions_stream = read_input_clean_txns_stream(
        spark=spark,
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        from_beginning=args.from_beginning,
        watermark_deduplication=args.watermark_deduplication,
    )

    output_topic = output_topic_for_role(args)
    queries: list[StreamingQuery] = []

    for hours, duration in HISTORY_WINDOWS:
        queries.append(
            start_kafka_query(
                stream=build_features_for_role(
                    transactions=input_transactions_stream,
                    feature_role=args.feature_role,
                    hours=hours,
                    window_duration=duration,
                    slide_duration=args.slide_duration,
                ),
                bootstrap_servers=args.bootstrap_servers,
                output_topic=output_topic,
                checkpoint_location=checkpoint_path(
                    args.checkpoint_location, f"{args.feature_role}-{hours}h"
                ),
                output_mode="update",
                trigger_interval=args.trigger_interval,
            )
        )

    spark.streams.awaitAnyTermination()

    for query in queries:
        query.stop()


def main() -> None:
    start_stream(parse_args())


if __name__ == "__main__":
    main()
