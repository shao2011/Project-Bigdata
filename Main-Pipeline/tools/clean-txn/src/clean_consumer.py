#!/usr/bin/env python3

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.column import Column
from pyspark.sql.functions import (
    col,
    concat_ws,
    from_json,
    isnan,
    lit,
    struct,
    to_json,
    trim,
    udf,
    when,
)
from pyspark.sql.types import LongType, StringType, StructField, StructType

from validate import VALIDATION_CODE_BY_RULE

DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9096"
DEFAULT_INPUT_TOPIC = "txn-raw"
DEFAULT_OUTPUT_TOPIC = "txn-clean"
DEFAULT_CHECKPOINT_LOCATION = "/opt/spark/checkpoints/clean-txn"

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
OPTIONAL_FIELDS = ["txn_id", "simu_event_time", "producer_send_time"]
TRANSACTION_FIELDS = REQUIRED_FIELDS + OPTIONAL_FIELDS
BALANCE_FIELDS = [
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
]
VALID_TRANSACTION_TYPES = ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]
EPS = 0.1
VIETNAM_TIMEZONE = timezone(timedelta(hours=7))

TRANSACTION_SCHEMA = StructType(
    [StructField(field, StringType()) for field in TRANSACTION_FIELDS]
)


def wall_clock_epoch_us(_: str | None = None) -> int:
    return time.time_ns() // 1_000


def epoch_us_to_vietnam_iso(epoch_us: int | None) -> str | None:
    if epoch_us is None:
        return None
    timestamp = datetime.fromtimestamp(epoch_us / 1_000_000, VIETNAM_TIMEZONE)
    return timestamp.isoformat(timespec="microseconds")


wall_clock_epoch_us_udf = udf(wall_clock_epoch_us, LongType()).asNondeterministic()
epoch_us_to_vietnam_iso_udf = udf(epoch_us_to_vietnam_iso, StringType())


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Spark Structured Streaming Kafka transaction cleaner."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--input_topic", default=DEFAULT_INPUT_TOPIC)
    parser.add_argument("--output_topic", default=DEFAULT_OUTPUT_TOPIC)
    parser.add_argument(
        "--checkpoint_location",
        default=DEFAULT_CHECKPOINT_LOCATION,
        help="Persistent checkpoint path used by Spark Structured Streaming.",
    )
    parser.add_argument("--shuffle_partitions", default="3")
    parser.add_argument("--from_beginning", action="store_true")
    return parser.parse_args()


def is_missing(field: str) -> Column:
    return col(field).isNull() | (trim(col(field)) == "")


def any_condition(conditions: list[Column]) -> Column:
    combined = conditions[0]
    for condition in conditions[1:]:
        combined = combined | condition
    return combined


def is_non_finite_double(field: str) -> Column:
    value = trim(col(field)).cast("double")
    return (
        is_missing(field)
        | value.isNull()
        | isnan(value)
        | (value == lit(float("inf")))
        | (value == lit(float("-inf")))
    )


def code_if(condition: Column, rule: str) -> Column:
    return when(condition, lit(VALIDATION_CODE_BY_RULE[rule]))


def add_invalid_column(parsed_stream: DataFrame) -> DataFrame:
    step_text = trim(col("step"))
    step_value = step_text.cast("int")
    amount_value = trim(col("amount")).cast("double")

    old_org = trim(col("oldbalanceOrg")).cast("double")
    new_org = trim(col("newbalanceOrig")).cast("double")
    old_dest = trim(col("oldbalanceDest")).cast("double")
    new_dest = trim(col("newbalanceDest")).cast("double")

    txn_type = trim(col("type"))
    is_customer_pair = (
        trim(col("nameOrig")).startswith("C")
        & trim(col("nameDest")).startswith("C")
    )
    balance_applicable = (
        txn_type.isin(*VALID_TRANSACTION_TYPES)
        & (trim(col("isFraud")) == "0")
        & is_customer_pair
    )

    missing_required = any_condition(
        [is_missing(field) for field in REQUIRED_FIELDS]
    )
    step_invalid = (
        is_missing("step")
        | ~step_text.rlike(r"^[+-]?[0-9]+$")
        | (step_value < 0)
    )
    type_invalid = is_missing("type") | ~txn_type.isin(*VALID_TRANSACTION_TYPES)
    amount_invalid = is_non_finite_double("amount") | (amount_value < 0)
    names_invalid = (
        is_missing("nameOrig")
        | is_missing("nameDest")
        | ~trim(col("nameOrig")).rlike(r"^[CM][0-9]+$")
        | ~trim(col("nameDest")).rlike(r"^[CM][0-9]+$")
    )
    fraud_flags_invalid = (
        is_missing("isFraud")
        | is_missing("isFlaggedFraud")
        | ~trim(col("isFraud")).isin("0", "1")
        | ~trim(col("isFlaggedFraud")).isin("0", "1")
    )
    balance_values_invalid = balance_applicable & any_condition(
        [is_non_finite_double(field) for field in BALANCE_FIELDS]
    )

    origin_delta = when(
        txn_type == "CASH_IN",
        new_org - old_org,
    ).otherwise(old_org - new_org)
    dest_delta = when(
        txn_type == "CASH_IN",
        old_dest - new_dest,
    ).otherwise(new_dest - old_dest)
    origin_matches_amount = (
        (origin_delta >= amount_value - lit(EPS))
        & (origin_delta <= amount_value + lit(EPS))
    )
    dest_matches_amount = dest_delta == amount_value
    balance_consistency_invalid = (
        balance_applicable
        & ~balance_values_invalid
        & ~(origin_matches_amount & dest_matches_amount)
    )

    return parsed_stream.withColumn(
        "invalid",
        concat_ws(
            "-",
            code_if(missing_required, "required_fields"),
            code_if(step_invalid, "step"),
            code_if(type_invalid, "type"),
            code_if(amount_invalid, "amount"),
            code_if(names_invalid, "names"),
            code_if(fraud_flags_invalid, "fraud_flags"),
            code_if(balance_values_invalid, "balance_values"),
            code_if(balance_consistency_invalid, "balance_consistency"),
        ),
    )


def build_stream(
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

    with_decoded_values = kafka_stream.select(
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("value_raw"),
        wall_clock_epoch_us_udf(col("value")).alias("clean_receive_time_epoch_us"),
    )

    parsed_values = with_decoded_values.withColumn(
        "txn",
        from_json(col("value_raw"), TRANSACTION_SCHEMA),
    ).select(
        col("key"),
        col("value_raw"),
        col("clean_receive_time_epoch_us"),
        col("txn"),
        col("txn.*"),
    )

    with_invalid = add_invalid_column(parsed_values)
    with_processing_time = (
        with_invalid.withColumn(
            "clean_complete_time_epoch_us",
            wall_clock_epoch_us_udf(col("invalid")),
        )
        .withColumn(
            "clean_received_at",
            epoch_us_to_vietnam_iso_udf(col("clean_receive_time_epoch_us")),
        )
        .withColumn(
            "clean_completed_at",
            epoch_us_to_vietnam_iso_udf(col("clean_complete_time_epoch_us")),
        )
        .withColumn(
            "clean_processing_time_ms",
            (
                col("clean_complete_time_epoch_us")
                - col("clean_receive_time_epoch_us")
            )
            / lit(1_000.0),
        )
    )
    value_columns = [
        *[col(field) for field in TRANSACTION_FIELDS],
        when(col("txn").isNull(), col("value_raw")).alias("raw_value"),
        col("invalid"),
        col("clean_received_at"),
        col("clean_completed_at"),
        col("clean_processing_time_ms"),
    ]

    return with_processing_time.select(
        col("key"),
        to_json(struct(*value_columns), {"ignoreNullFields": "true"}).alias("value"),
    )


def write_stream_to_kafka(
    stream: DataFrame,
    bootstrap_servers: str,
    output_topic: str,
    checkpoint_location: str,
) -> None:
    query = (
        stream.writeStream.format("kafka")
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
        SparkSession.builder.appName("clean-txn-stream")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    stream = build_stream(
        spark=spark,
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        from_beginning=args.from_beginning,
    )

    write_stream_to_kafka(
        stream=stream,
        bootstrap_servers=args.bootstrap_servers,
        output_topic=args.output_topic,
        checkpoint_location=args.checkpoint_location,
    )


if __name__ == "__main__":
    main()
