#!/usr/bin/env python3

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    coalesce,
    count,
    current_timestamp,
    from_json,
    lit,
    max as spark_max,
    min as spark_min,
    struct,
    sum as spark_sum,
    to_json,
    to_timestamp,
    window,
)
from pyspark.sql.types import StringType, StructField, StructType


DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9096"
DEFAULT_INPUT_TOPIC = "txn-raw"
DEFAULT_OUTPUT_TOPIC = "txn-window-features"
DEFAULT_CHECKPOINT_LOCATION = "/tmp/spark-checkpoints/txn-window-features"


TXN_SCHEMA = StructType(
    [
        StructField("step", StringType()),
        StructField("type", StringType()),
        StructField("amount", StringType()),
        StructField("nameOrig", StringType()),
        StructField("oldbalanceOrg", StringType()),
        StructField("newbalanceOrig", StringType()),
        StructField("nameDest", StringType()),
        StructField("oldbalanceDest", StringType()),
        StructField("newbalanceDest", StringType()),
        StructField("isFraud", StringType()),
        StructField("isFlaggedFraud", StringType()),
        StructField("producer_send_time", StringType()),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Example Spark Structured Streaming window features from Kafka."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--input_topic", default=DEFAULT_INPUT_TOPIC)
    parser.add_argument("--output_topic", default=DEFAULT_OUTPUT_TOPIC)
    parser.add_argument("--checkpoint_location", default=DEFAULT_CHECKPOINT_LOCATION)
    parser.add_argument("--from_beginning", action="store_true")
    parser.add_argument("--window_duration", default="10 minutes")
    parser.add_argument("--slide_duration", default="5 minutes")
    parser.add_argument("--watermark_delay", default="1 hours")
    parser.add_argument("--shuffle_partitions", default="3")
    parser.add_argument(
        "--sink",
        choices=("console", "kafka"),
        default="console",
        help="Use console while learning; Kafka output needs finalized windows.",
    )
    return parser.parse_args()


def read_transactions(
    spark: SparkSession,
    bootstrap_servers: str,
    input_topic: str,
    from_beginning: bool,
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
        col("key").cast("string").alias("kafka_key"),
        col("timestamp").alias("kafka_timestamp"),
        col("topic"),
        col("partition"),
        col("offset"),
        from_json(col("value").cast("string"), TXN_SCHEMA).alias("txn"),
    )

    return parsed.select(
        "kafka_key",
        "kafka_timestamp",
        "topic",
        "partition",
        "offset",
        col("txn.step").cast("int").alias("step"),
        col("txn.type").alias("txn_type"),
        col("txn.amount").cast("double").alias("amount"),
        col("txn.nameOrig").alias("name_orig"),
        col("txn.nameDest").alias("name_dest"),
        col("txn.isFraud").cast("int").alias("is_fraud"),
        col("txn.isFlaggedFraud").cast("int").alias("is_flagged_fraud"),
        coalesce(
            to_timestamp(col("txn.producer_send_time")),
            col("kafka_timestamp"),
            current_timestamp(),
        ).alias("event_time"),
    )


def compute_window_features(
    transactions: DataFrame,
    window_duration: str,
    slide_duration: str,
    watermark_delay: str,
) -> DataFrame:
    return (
        transactions.withWatermark("event_time", watermark_delay)
        .groupBy(
            window(col("event_time"), window_duration, slide_duration).alias(
                "feature_window"
            ),
            col("txn_type"),
        )
        .agg(
            count("*").alias("txn_count"),
            spark_sum("amount").alias("amount_sum"),
            avg("amount").alias("amount_avg"),
            spark_min("amount").alias("amount_min"),
            spark_max("amount").alias("amount_max"),
            spark_sum(
                coalesce(col("is_fraud"), lit(0))
                + coalesce(col("is_flagged_fraud"), lit(0))
            ).alias("risk_flag_count"),
        )
        .select(
            col("feature_window.start").alias("window_start"),
            col("feature_window.end").alias("window_end"),
            "txn_type",
            "txn_count",
            "amount_sum",
            "amount_avg",
            "amount_min",
            "amount_max",
            "risk_flag_count",
        )
    )


def write_to_console(features: DataFrame, checkpoint_location: str) -> None:
    query = (
        features.writeStream.format("console")
        .option("checkpointLocation", checkpoint_location)
        .option("truncate", "false")
        .outputMode("update")
        .start()
    )
    query.awaitTermination()


def write_to_kafka(
    features: DataFrame,
    bootstrap_servers: str,
    output_topic: str,
    checkpoint_location: str,
) -> None:
    kafka_output = features.select(
        col("txn_type").alias("key"),
        to_json(
            struct(
                col("window_start"),
                col("window_end"),
                col("txn_type"),
                col("txn_count"),
                col("amount_sum"),
                col("amount_avg"),
                col("amount_min"),
                col("amount_max"),
                col("risk_flag_count"),
            )
        ).alias("value"),
    )

    query = (
        kafka_output.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", output_topic)
        .option("checkpointLocation", checkpoint_location)
        .outputMode("append")
        .start()
    )
    query.awaitTermination()


def main() -> None:
    args = parse_args()

    spark = (
        SparkSession.builder.appName("txn-window-feature-example")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    transactions = read_transactions(
        spark=spark,
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        from_beginning=args.from_beginning,
    )
    features = compute_window_features(
        transactions=transactions,
        window_duration=args.window_duration,
        slide_duration=args.slide_duration,
        watermark_delay=args.watermark_delay,
    )

    if args.sink == "console":
        write_to_console(features, args.checkpoint_location)
    else:
        write_to_kafka(
            features=features,
            bootstrap_servers=args.bootstrap_servers,
            output_topic=args.output_topic,
            checkpoint_location=args.checkpoint_location,
        )


if __name__ == "__main__":
    main()
