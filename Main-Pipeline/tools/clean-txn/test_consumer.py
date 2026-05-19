#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, udf
from pyspark.sql.types import StringType


DEFAULT_OUTPUT_TOPIC = "txn-clean"
DEFAULT_CHECKPOINT_LOCATION = "/opt/spark/checkpoints/clean-txn"

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Spark Structured Streaming Kafka transaction cleaner."
    )
    parser.add_argument("--bootstrap_servers", required=True)
    parser.add_argument("--input_topic", default="txn-raw")
    parser.add_argument("--output_topic", default=DEFAULT_OUTPUT_TOPIC)
    parser.add_argument(
        "--checkpoint_location",
        default=DEFAULT_CHECKPOINT_LOCATION,
        help="Persistent checkpoint path used by Spark Structured Streaming.",
    )
    parser.add_argument("--shuffle_partitions", default="3")
    parser.add_argument("--from_beginning", action="store_true")
    return parser.parse_args()

VALIDATION_STATUS = "NOT_IMPLEMENTED"
def add_dummy_validation_field(raw_value: str | None) -> str:
    if raw_value is None:
        payload: dict[str, Any] = {"raw_value": None}
    else:
        try:
            parsed_value = json.loads(raw_value)
        except json.JSONDecodeError:
            payload = {"raw_value": raw_value}
        else:
            if isinstance(parsed_value, dict):
                payload = parsed_value
            else:
                payload = {"raw_value": raw_value}

    payload["validation_status"] = VALIDATION_STATUS
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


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
    )

    add_dummy_validation_field_udf = udf(add_dummy_validation_field, StringType())

    return with_decoded_values.select(
        col("key"),
        add_dummy_validation_field_udf(col("value_raw")).alias("value"),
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
