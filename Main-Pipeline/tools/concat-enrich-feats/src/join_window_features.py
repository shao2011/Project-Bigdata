#!/usr/bin/env python3

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    from_json,
    lit,
    struct,
    to_json,
)
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


DEFAULT_BOOTSTRAP_SERVERS = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
DEFAULT_ROWS_TOPIC = "txn-self-based-enrich"
DEFAULT_SENDER_FEATURES_TOPIC = "window-sender-feats"
DEFAULT_RECEIVER_FEATURES_TOPIC = "window-receiver-feats"
DEFAULT_OUTPUT_TOPIC = "txn-enrich"
DEFAULT_CHECKPOINT_LOCATION = "/opt/spark/checkpoints/concat-enrich-feats"
DEFAULT_WATERMARK_DELAY = "1 hours"

WINDOW_SUFFIXES = ("1h", "6h", "24h")
REQUIRED_FIELDS = [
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
    "txn_id",
    "simu_event_time",
    "producer_send_time",
    "raw_value",
    "invalid",
]
ROW_FEATURE_FIELDS = [
    "is_debit",
    "is_cashin",
    "is_cashout",
    "is_transfer",
    "is_payment",
    "hour",
    "day",
    "is_night",
    "orig_is_customer",
    "dest_is_customer",
    "dest_is_merchant",
    "txn_direction",
]
ROW_OUTPUT_FIELDS = [
    *REQUIRED_FIELDS,
    *OPTIONAL_FIELDS,
    "event_time",
    *ROW_FEATURE_FIELDS,
]

SENDER_METRICS = (
    "orig_txn_count",
    "orig_amount_sum",
    "orig_unique_dests",
    "orig_transfer_count",
    "orig_cashout_count",
)
RECEIVER_METRICS = (
    "dest_received_count",
    "dest_received_amount_sum",
    "dest_unique_origins",
)
SENDER_FEATURE_FIELDS = [
    f"{metric}_{suffix}" for suffix in WINDOW_SUFFIXES for metric in SENDER_METRICS
]
RECEIVER_FEATURE_FIELDS = [
    f"{metric}_{suffix}"
    for suffix in WINDOW_SUFFIXES
    for metric in RECEIVER_METRICS
]

ROW_SCHEMA = StructType(
    [
        *[StructField(field, StringType()) for field in REQUIRED_FIELDS],
        *[StructField(field, StringType()) for field in OPTIONAL_FIELDS],
        StructField("event_time", TimestampType()),
        *[
            StructField(field, IntegerType())
            for field in ROW_FEATURE_FIELDS
            if field != "txn_direction"
        ],
        StructField("txn_direction", StringType()),
    ]
)

SENDER_SCHEMA = StructType(
    [
        StructField("feature_type", StringType()),
        StructField("window_size", StringType()),
        StructField("window_start", TimestampType()),
        StructField("window_end", TimestampType()),
        StructField("nameOrig", StringType()),
        *[
            StructField(field, DoubleType() if "amount_sum" in field else LongType())
            for field in SENDER_FEATURE_FIELDS
        ],
    ]
)

RECEIVER_SCHEMA = StructType(
    [
        StructField("feature_type", StringType()),
        StructField("window_size", StringType()),
        StructField("window_start", TimestampType()),
        StructField("window_end", TimestampType()),
        StructField("nameDest", StringType()),
        *[
            StructField(field, DoubleType() if "amount_sum" in field else LongType())
            for field in RECEIVER_FEATURE_FIELDS
        ],
    ]
)


def parse_args() -> argparse.Namespace:
    """Parse runtime options for the window-feature concatenation stream."""
    parser = argparse.ArgumentParser(
        description="Join delayed Spark window feature streams back to row streams."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--rows_topic", default=DEFAULT_ROWS_TOPIC)
    parser.add_argument(
        "--sender_features_topic", default=DEFAULT_SENDER_FEATURES_TOPIC
    )
    parser.add_argument(
        "--receiver_features_topic", default=DEFAULT_RECEIVER_FEATURES_TOPIC
    )
    parser.add_argument("--output_topic", default=DEFAULT_OUTPUT_TOPIC)
    parser.add_argument("--checkpoint_location", default=DEFAULT_CHECKPOINT_LOCATION)
    parser.add_argument("--watermark_delay", default=DEFAULT_WATERMARK_DELAY)
    parser.add_argument("--shuffle_partitions", default="3")
    parser.add_argument("--from_beginning", action="store_true")
    return parser.parse_args()


def read_kafka_json_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    schema: StructType,
    from_beginning: bool,
) -> DataFrame:
    """Read one Kafka topic and parse its JSON value with the given schema."""
    starting_offsets = "earliest" if from_beginning else "latest"
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .load()
        .select(
            col("key").cast("string").alias("key"),
            from_json(col("value").cast("string"), schema).alias("payload"),
        )
        .select("key", "payload.*")
    )


def sender_feature_branch(sender_features: DataFrame, suffix: str) -> DataFrame:
    """Return one sender feature stream for one window size."""
    feature_columns = [f"{metric}_{suffix}" for metric in SENDER_METRICS]
    return (
        sender_features.filter(col("window_size") == lit(suffix))
        .select(
            "nameOrig",
            "window_end",
            *[col(name) for name in feature_columns],
        )
        .filter(col("window_end").isNotNull())
    )


def receiver_feature_branch(receiver_features: DataFrame, suffix: str) -> DataFrame:
    """Return one receiver feature stream for one window size."""
    feature_columns = [f"{metric}_{suffix}" for metric in RECEIVER_METRICS]
    return (
        receiver_features.filter(col("window_size") == lit(suffix))
        .select(
            "nameDest",
            "window_end",
            *[col(name) for name in feature_columns],
        )
        .filter(col("window_end").isNotNull())
    )


def join_sender_features(rows: DataFrame, sender_features: DataFrame) -> DataFrame:
    """Join row-level transaction stream with 1h, 6h, and 24h sender features."""
    joined = rows
    for suffix in WINDOW_SUFFIXES:
        branch = sender_feature_branch(sender_features, suffix)
        joined = (
            joined.join(
                branch,
                on=[
                    joined["nameOrig"] == branch["nameOrig"],
                    joined["event_time"] == branch["window_end"],
                ],
                how="leftOuter",
            )
            .drop(branch["nameOrig"])
            .drop(branch["window_end"])
        )
    return joined


def join_receiver_features(
    rows_with_sender_features: DataFrame,
    receiver_features: DataFrame,
) -> DataFrame:
    """Join sender-enriched rows with 1h, 6h, and 24h receiver features."""
    joined = rows_with_sender_features
    for suffix in WINDOW_SUFFIXES:
        branch = receiver_feature_branch(receiver_features, suffix)
        joined = (
            joined.join(
                branch,
                on=[
                    joined["nameDest"] == branch["nameDest"],
                    joined["event_time"] == branch["window_end"],
                ],
                how="leftOuter",
            )
            .drop(branch["nameDest"])
            .drop(branch["window_end"])
        )
    return joined


def zero_if_missing(feature_name: str):
    """Return a feature column with nulls replaced by zero for early windows."""
    return coalesce(col(feature_name), lit(0)).alias(feature_name)


def build_output_stream(joined_features: DataFrame) -> DataFrame:
    """Convert final joined rows into Kafka key/value columns."""
    output_columns = [
        *[col(name) for name in ROW_OUTPUT_FIELDS],
        *[zero_if_missing(name) for name in SENDER_FEATURE_FIELDS],
        *[zero_if_missing(name) for name in RECEIVER_FEATURE_FIELDS],
    ]
    return joined_features.select(
        col("key").cast("string").alias("key"),
        to_json(struct(*output_columns), {"ignoreNullFields": "false"}).alias("value"),
    )


def start_kafka_query(
    stream: DataFrame,
    bootstrap_servers: str,
    output_topic: str,
    checkpoint_location: str,
) -> StreamingQuery:
    """Start the final Kafka sink query."""
    return (
        stream.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", output_topic)
        .option("checkpointLocation", checkpoint_location)
        .outputMode("append")
        .start()
    )


def start_stream(args: argparse.Namespace) -> None:
    """Start the stream-stream joins and write joined rows to Kafka."""
    spark = (
        SparkSession.builder.appName("concat-enrich-feats-stream")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    rows = (
        read_kafka_json_stream(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.rows_topic,
            schema=ROW_SCHEMA,
            from_beginning=args.from_beginning,
        )
        .filter(col("event_time").isNotNull())
        # .withWatermark("event_time", args.watermark_delay)
    )

    sender_features = (
        read_kafka_json_stream(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.sender_features_topic,
            schema=SENDER_SCHEMA,
            from_beginning=args.from_beginning,
        )
        .filter(col("window_end").isNotNull())
        # NOTE: bỏ deduplicate này đi, vì cần lấy cái row VERSION mới nhất trong topic sender_features_topic.
        # .withWatermark("window_end", args.watermark_delay) 
        # .dropDuplicatesWithinWatermark(["window_size", "nameOrig", "window_end"])
    )

    receiver_features = (
        read_kafka_json_stream(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.receiver_features_topic,
            schema=RECEIVER_SCHEMA,
            from_beginning=args.from_beginning,
        )
        .filter(col("window_end").isNotNull())
        # NOTE: bỏ deduplicate này đi, vì cần lấy cái row VERSION mới nhất trong topic receiver_features_topic.
        # .withWatermark("window_end", args.watermark_delay)
        # .dropDuplicatesWithinWatermark(["window_size", "nameDest", "window_end"])
    )

    joined_sender = join_sender_features(rows, sender_features)
    joined_all = join_receiver_features(joined_sender, receiver_features)
    output = build_output_stream(joined_all)

    query = start_kafka_query(
        stream=output,
        bootstrap_servers=args.bootstrap_servers,
        output_topic=args.output_topic,
        checkpoint_location=args.checkpoint_location,
    )
    query.awaitTermination()


def main() -> None:
    start_stream(parse_args())


if __name__ == "__main__":
    main()
