#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import numpy as np
import onnxruntime as ort

try:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.functions import col, udf
    from pyspark.sql.types import StringType
except ImportError:
    PYSPARK_AVAILABLE = False
    DataFrame = Any
    SparkSession = Any
    col = None
    udf = None
    StringType = None
else:
    PYSPARK_AVAILABLE = True


DEFAULT_BOOTSTRAP_SERVERS = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
DEFAULT_INPUT_TOPIC = "txn-enrich"
DEFAULT_OUTPUT_TOPIC = "txn-enrich-fraud"
DEFAULT_CHECKPOINT_LOCATION = "/opt/spark/checkpoints/fraud-detection-model"
DEFAULT_MODEL_PATH = "/opt/models/svm-rbf/model.onnx"

NUMERIC_FEATURE_COLUMNS = [
    "amount",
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
    "orig_txn_count_1h",
    "orig_amount_sum_1h",
    "orig_unique_dests_1h",
    "orig_transfer_count_1h",
    "orig_cashout_count_1h",
    "orig_txn_count_6h",
    "orig_amount_sum_6h",
    "orig_unique_dests_6h",
    "orig_transfer_count_6h",
    "orig_cashout_count_6h",
    "orig_txn_count_24h",
    "orig_amount_sum_24h",
    "orig_unique_dests_24h",
    "orig_transfer_count_24h",
    "orig_cashout_count_24h",
    "dest_received_count_1h",
    "dest_received_amount_sum_1h",
    "dest_unique_origins_1h",
    "dest_received_count_6h",
    "dest_received_amount_sum_6h",
    "dest_unique_origins_6h",
    "dest_received_count_24h",
    "dest_received_amount_sum_24h",
    "dest_unique_origins_24h",
]
CATEGORICAL_FEATURE_COLUMNS = ["txn_direction"]

_SESSION_BY_MODEL_PATH: dict[str, ort.InferenceSession] = {}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Spark Structured Streaming ONNX fraud inference component."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--input_topic", default=DEFAULT_INPUT_TOPIC)
    parser.add_argument("--output_topic", default=DEFAULT_OUTPUT_TOPIC)
    parser.add_argument("--checkpoint_location", default=DEFAULT_CHECKPOINT_LOCATION)
    parser.add_argument("--model_path", default=DEFAULT_MODEL_PATH)
    parser.add_argument("--shuffle_partitions", default="3")
    parser.add_argument("--from_beginning", action="store_true")
    return parser.parse_args()


def get_session(model_path: str) -> ort.InferenceSession:
    session = _SESSION_BY_MODEL_PATH.get(model_path)
    if session is None:
        if not Path(model_path).is_file():
            raise FileNotFoundError(f"ONNX model does not exist: {model_path}")
        session = ort.InferenceSession(
            model_path,
            providers=["CPUExecutionProvider"],
        )
        _SESSION_BY_MODEL_PATH[model_path] = session
    return session


def null_prediction_payload(raw_value: str | None) -> dict[str, Any]:
    return {"raw_value": raw_value, "pred_fraud": None}


def parse_payload(raw_value: str | None) -> dict[str, Any]:
    if raw_value is None:
        return null_prediction_payload(raw_value)

    try:
        payload = json.loads(raw_value)
    except json.JSONDecodeError:
        return null_prediction_payload(raw_value)

    if not isinstance(payload, dict):
        return null_prediction_payload(raw_value)

    return payload


def build_onnx_inputs(payload: dict[str, Any]) -> dict[str, np.ndarray]:
    inputs: dict[str, np.ndarray] = {}

    for feature in NUMERIC_FEATURE_COLUMNS:
        value = payload.get(feature)
        if value is None:
            raise ValueError(f"missing numeric feature: {feature}")
        inputs[feature] = np.array([[float(value)]], dtype=np.float32)

    for feature in CATEGORICAL_FEATURE_COLUMNS:
        value = payload.get(feature)
        if value is None:
            raise ValueError(f"missing categorical feature: {feature}")
        inputs[feature] = np.array([[str(value)]], dtype=object)

    return inputs


def predict_fraud(payload: dict[str, Any], model_path: str) -> int:
    session = get_session(model_path)
    inputs = build_onnx_inputs(payload)
    output_names = [output.name for output in session.get_outputs()]
    label_output_name = "label" if "label" in output_names else output_names[0]
    label_output = session.run([label_output_name], inputs)[0]
    return int(np.asarray(label_output).reshape(-1)[0])


def add_prediction(raw_value: str | None, model_path: str) -> str:
    payload = parse_payload(raw_value)

    if "raw_value" in payload and set(payload.keys()) == {"raw_value", "pred_fraud"}:
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))

    try:
        payload["pred_fraud"] = predict_fraud(payload, model_path)
    except Exception:
        payload["pred_fraud"] = None

    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def build_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    input_topic: str,
    from_beginning: bool,
    model_path: str,
) -> DataFrame:
    if col is None or udf is None or StringType is None:
        raise RuntimeError("pyspark is required to build the streaming query")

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

    add_prediction_udf = udf(
        lambda raw_value: add_prediction(raw_value, model_path),
        StringType(),
    )

    return with_decoded_values.select(
        col("key"),
        add_prediction_udf(col("value_raw")).alias("value"),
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
    if not PYSPARK_AVAILABLE:
        raise RuntimeError("pyspark is required to run the streaming consumer")

    args = parse_args()

    spark = (
        SparkSession.builder.appName("fraud-detection-model-stream")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    stream = build_stream(
        spark=spark,
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        from_beginning=args.from_beginning,
        model_path=args.model_path,
    )

    write_stream_to_kafka(
        stream=stream,
        bootstrap_servers=args.bootstrap_servers,
        output_topic=args.output_topic,
        checkpoint_location=args.checkpoint_location,
    )


if __name__ == "__main__":
    main()
