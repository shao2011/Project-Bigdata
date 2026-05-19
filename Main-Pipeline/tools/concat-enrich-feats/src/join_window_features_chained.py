#!/usr/bin/env python3

from __future__ import annotations

import argparse
from typing import Any

import pandas as pd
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
from pyspark.sql.streaming.state import GroupStateTimeout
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
DEFAULT_SENDER_ENRICHED_TOPIC = "txn-sender-enrich"
DEFAULT_OUTPUT_TOPIC = "txn-enrich"
DEFAULT_CHECKPOINT_LOCATION = "/opt/spark/checkpoints/concat-enrich-feats"
DEFAULT_TRIGGER_INTERVAL = "2 seconds"
DEFAULT_TXN_MAX_OFFSETS_PER_TRIGGER = 2000
DEFAULT_WINDOW_FEATS_MAX_OFFSETS_PER_TRIGGER = 500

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
        StructField("update_at", TimestampType()),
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
        StructField("update_at", TimestampType()),
    ]
)


def _row_field_type(field: str):
    if field == "event_time":
        return TimestampType()
    if field in ROW_FEATURE_FIELDS and field != "txn_direction":
        return IntegerType()
    return StringType()


def _feature_field_type(field: str):
    return DoubleType() if "amount_sum" in field else LongType()


SENDER_ENRICHED_SCHEMA = StructType(
    [
        StructField("key", StringType()),
        *[StructField(field, _row_field_type(field)) for field in ROW_OUTPUT_FIELDS],
        *[StructField(field, _feature_field_type(field)) for field in SENDER_FEATURE_FIELDS],
    ]
)



FINAL_ENRICHED_SCHEMA = StructType(
    [
        StructField("key", StringType()),
        *[StructField(field, _row_field_type(field)) for field in ROW_OUTPUT_FIELDS],
        *[StructField(field, _feature_field_type(field)) for field in SENDER_FEATURE_FIELDS],
        *[
            StructField(field, _feature_field_type(field))
            for field in RECEIVER_FEATURE_FIELDS
        ],
    ]
)

SENDER_STATE_FIELDS: list[tuple[str, Any]] = []
for _suffix in WINDOW_SUFFIXES:
    SENDER_STATE_FIELDS.append((f"sender_update_at_{_suffix}", TimestampType()))
    for _metric in SENDER_METRICS:
        _field = f"{_metric}_{_suffix}"
        SENDER_STATE_FIELDS.append((_field, _feature_field_type(_field)))

RECEIVER_STATE_FIELDS: list[tuple[str, Any]] = []
for _suffix in WINDOW_SUFFIXES:
    RECEIVER_STATE_FIELDS.append((f"receiver_update_at_{_suffix}", TimestampType()))
    for _metric in RECEIVER_METRICS:
        _field = f"{_metric}_{_suffix}"
        RECEIVER_STATE_FIELDS.append((_field, _feature_field_type(_field)))

SENDER_STATE_SCHEMA = StructType(
    [StructField(name, data_type) for name, data_type in SENDER_STATE_FIELDS]
)
RECEIVER_STATE_SCHEMA = StructType(
    [StructField(name, data_type) for name, data_type in RECEIVER_STATE_FIELDS]
)


def parse_args() -> argparse.Namespace:
    """Parse runtime options for the stateful window-feature enrichment stream."""
    parser = argparse.ArgumentParser(
        description="Statefully enrich transaction rows with latest-known sender/receiver window features in one chained query."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--rows_topic", default=DEFAULT_ROWS_TOPIC)
    parser.add_argument(
        "--sender_features_topic", default=DEFAULT_SENDER_FEATURES_TOPIC
    )
    parser.add_argument(
        "--receiver_features_topic", default=DEFAULT_RECEIVER_FEATURES_TOPIC
    )
    parser.add_argument("--sender_enriched_topic", default=DEFAULT_SENDER_ENRICHED_TOPIC)
    parser.add_argument("--output_topic", default=DEFAULT_OUTPUT_TOPIC)
    parser.add_argument("--checkpoint_location", default=DEFAULT_CHECKPOINT_LOCATION)
    parser.add_argument("--trigger_interval", default=DEFAULT_TRIGGER_INTERVAL)
    parser.add_argument("--txn_max_offsets_per_trigger",default=DEFAULT_TXN_MAX_OFFSETS_PER_TRIGGER)
    parser.add_argument("--window_feats_max_offsets_per_trigger",default=DEFAULT_WINDOW_FEATS_MAX_OFFSETS_PER_TRIGGER) 
    parser.add_argument("--shuffle_partitions", default="3")
    parser.add_argument("--from_beginning", action="store_true")
    return parser.parse_args()


def checkpoint_path(root: str, name: str) -> str:
    """Return a per-query checkpoint path under one component checkpoint root."""
    return f"{root.rstrip('/')}/{name}"


def read_kafka_json_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    schema: StructType,
    from_beginning: bool,
    max_offsets_per_trigger = None
) -> DataFrame:
    """Read one Kafka topic and parse its JSON value with the given schema."""
    starting_offsets = "earliest" if from_beginning else "latest"
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
    )

    if max_offsets_per_trigger is not None:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
    
    return (
        reader
        .load()
        .select(
            col("key").cast("string").alias("key"),
            col("topic").alias("source_topic"),
            col("partition").cast("int").alias("source_partition"),
            col("offset").cast("long").alias("source_offset"),
            col("timestamp").alias("kafka_timestamp"),
            from_json(col("value").cast("string"), schema).alias("payload"),
        )
        .select("key", "source_topic", "source_partition", "source_offset", "kafka_timestamp", "payload.*")
    )


def read_sender_enriched_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    from_beginning: bool,
    max_offsets_per_trigger = None,
) -> DataFrame:
    """Read sender-enriched rows written by the first stateful query."""
    starting_offsets = "earliest" if from_beginning else "latest"
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
    )
    if max_offsets_per_trigger is not None:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))

    return (
        reader
        .load()
        .select(
            from_json(col("value").cast("string"), SENDER_ENRICHED_SCHEMA).alias(
                "payload"
            ),
        )
        .select("payload.*")
    )


def _null_row_columns() -> list:
    return [lit(None).cast(_row_field_type(field)).alias(field) for field in ROW_OUTPUT_FIELDS]


def _null_sender_feature_columns() -> list:
    return [
        lit(None).cast(_feature_field_type(field)).alias(field)
        for field in SENDER_FEATURE_FIELDS
    ]


def _null_receiver_feature_columns() -> list:
    return [
        lit(None).cast(_feature_field_type(field)).alias(field)
        for field in RECEIVER_FEATURE_FIELDS
    ]


def prepare_txn_records_for_sender_state(rows: DataFrame) -> DataFrame:
    """Convert row stream to the common sender-state input schema."""
    return rows.select(
        lit("txn").alias("record_type"),
        lit(1).cast("int").alias("record_priority"),
        col("event_time").alias("record_order_ts"),
        col("source_partition"),
        col("source_offset"),
        col("nameOrig").alias("lookup_entity"),
        col("event_time").alias("lookup_window_end"),
        col("key"),
        *[col(field) for field in ROW_OUTPUT_FIELDS],
        lit(None).cast("string").alias("window_size"),
        lit(None).cast("timestamp").alias("update_at"),
        *_null_sender_feature_columns(),
    )


def prepare_sender_feature_records(sender_features: DataFrame) -> DataFrame:
    """Convert sender feature-update stream to the common sender-state input schema."""
    return sender_features.select(
        lit("feature").alias("record_type"),
        lit(0).cast("int").alias("record_priority"),
        coalesce(col("update_at"), col("kafka_timestamp")).alias("record_order_ts"),
        col("source_partition"),
        col("source_offset"),
        col("nameOrig").alias("lookup_entity"),
        col("window_end").alias("lookup_window_end"),
        lit(None).cast("string").alias("key"),
        *_null_row_columns(),
        col("window_size"),
        coalesce(col("update_at"), col("kafka_timestamp")).alias("update_at"),
        *[col(field) for field in SENDER_FEATURE_FIELDS],
    )


def prepare_txn_records_for_receiver_state(sender_enriched_rows: DataFrame) -> DataFrame:
    """Convert sender-enriched txns to the common receiver-state input schema.

    In the direct-chained design, sender_enriched_rows comes directly from the
    upstream stateful sender stage, so Kafka metadata columns may not exist.
    In that case, we use null metadata; ordering still prioritizes receiver
    feature updates before txn rows inside the same key/micro-batch.
    """
    source_partition_expr = (
        col("source_partition")
        if "source_partition" in sender_enriched_rows.columns
        else lit(None).cast("int")
    )
    source_offset_expr = (
        col("source_offset")
        if "source_offset" in sender_enriched_rows.columns
        else lit(None).cast("long")
    )

    return sender_enriched_rows.select(
        lit("txn").alias("record_type"),
        lit(1).cast("int").alias("record_priority"),
        col("event_time").alias("record_order_ts"),
        source_partition_expr.alias("source_partition"),
        source_offset_expr.alias("source_offset"),
        col("nameDest").alias("lookup_entity"),
        col("event_time").alias("lookup_window_end"),
        col("key"),
        *[col(field) for field in ROW_OUTPUT_FIELDS],
        *[col(field) for field in SENDER_FEATURE_FIELDS],
        lit(None).cast("string").alias("window_size"),
        lit(None).cast("timestamp").alias("update_at"),
        *_null_receiver_feature_columns(),
    )


def prepare_receiver_feature_records(receiver_features: DataFrame) -> DataFrame:
    """Convert receiver feature-update stream to common receiver-state input schema."""
    return receiver_features.select(
        lit("feature").alias("record_type"),
        lit(0).cast("int").alias("record_priority"),
        coalesce(col("update_at"), col("kafka_timestamp")).alias("record_order_ts"),
        col("source_partition"),
        col("source_offset"),
        col("nameDest").alias("lookup_entity"),
        col("window_end").alias("lookup_window_end"),
        lit(None).cast("string").alias("key"),
        *_null_row_columns(),
        *_null_sender_feature_columns(),
        col("window_size"),
        coalesce(col("update_at"), col("kafka_timestamp")).alias("update_at"),
        *[col(field) for field in RECEIVER_FEATURE_FIELDS],
    )


def _to_py_datetime(value):
    if value is None or pd.isna(value):
        return None
    return pd.Timestamp(value).to_pydatetime()


def _clean_value(value):
    if value is None or pd.isna(value):
        return None
    # Convert numpy scalar values to plain Python values for Spark serialization.
    if hasattr(value, "item"):
        try:
            return value.item()
        except Exception:
            return value
    return value


def _is_newer(new_ts, old_ts) -> bool:
    new_ts = _to_py_datetime(new_ts)
    old_ts = _to_py_datetime(old_ts)
    if new_ts is None:
        return False
    if old_ts is None:
        return True
    return new_ts > old_ts


def _state_to_dict(state, fields: list[tuple[str, Any]]) -> dict[str, Any]:
    if state.exists:
        return dict(zip([name for name, _ in fields], state.get))
    return {name: None for name, _ in fields}


def _dict_to_state_tuple(values: dict[str, Any], fields: list[tuple[str, Any]]) -> tuple:
    return tuple(values.get(name) for name, _ in fields)


# def enrich_with_sender_state(key, pdf_iter, state):
#     """
#     State key: (nameOrig, lookup_window_end).

#     Feature rows update latest sender features for that exact event-time hour.
#     Txn rows emit immediately with whatever sender features are currently known.
#     """
#     state_values = _state_to_dict(state, SENDER_STATE_FIELDS)
#     pdfs = [pdf for pdf in pdf_iter if len(pdf) > 0]
#     if not pdfs:
#         return

#     pdf = pd.concat(pdfs, ignore_index=True)
#     pdf = pdf.sort_values(
#         by=["record_priority", "record_order_ts", "source_partition", "source_offset"],
#         na_position="last",
#     )

#     outputs = []
#     for row in pdf.itertuples(index=False):
#         if row.record_type == "feature":
#             suffix = row.window_size
#             if suffix not in WINDOW_SUFFIXES:
#                 continue
#             update_field = f"sender_update_at_{suffix}"
#             if not _is_newer(row.update_at, state_values.get(update_field)):
#                 continue
#             state_values[update_field] = _to_py_datetime(row.update_at)
#             for metric in SENDER_METRICS:
#                 feature_field = f"{metric}_{suffix}"
#                 state_values[feature_field] = _clean_value(getattr(row, feature_field))

#         elif row.record_type == "txn":
#             output = {"key": row.key}
#             for field in ROW_OUTPUT_FIELDS:
#                 value = getattr(row, field)
#                 output[field] = _to_py_datetime(value) if field == "event_time" else _clean_value(value)
#             for feature_field in SENDER_FEATURE_FIELDS:
#                 output[feature_field] = _clean_value(state_values.get(feature_field))
#             outputs.append(output)

#     state.update(_dict_to_state_tuple(state_values, SENDER_STATE_FIELDS))

#     if outputs:
#         yield pd.DataFrame(outputs)

# def enrich_with_receiver_state(key, pdf_iter, state):
#     """
#     State key: (nameDest, lookup_window_end).

#     Feature rows update latest receiver features for that exact event-time hour.
#     Txn rows emit immediately with sender features already attached and whatever
#     receiver features are currently known.
#     """
#     state_values = _state_to_dict(state, RECEIVER_STATE_FIELDS)
#     pdfs = [pdf for pdf in pdf_iter if len(pdf) > 0]
#     if not pdfs:
#         return

#     pdf = pd.concat(pdfs, ignore_index=True)
#     pdf = pdf.sort_values(
#         by=["record_priority", "record_order_ts", "source_partition", "source_offset"],
#         na_position="last",
#     )

#     outputs = []
#     for row in pdf.itertuples(index=False):
#         if row.record_type == "feature":
#             suffix = row.window_size
#             if suffix not in WINDOW_SUFFIXES:
#                 continue
#             update_field = f"receiver_update_at_{suffix}"
#             if not _is_newer(row.update_at, state_values.get(update_field)):
#                 continue
#             state_values[update_field] = _to_py_datetime(row.update_at)
#             for metric in RECEIVER_METRICS:
#                 feature_field = f"{metric}_{suffix}"
#                 state_values[feature_field] = _clean_value(getattr(row, feature_field))

#         elif row.record_type == "txn":
#             output = {"key": row.key}
#             for field in ROW_OUTPUT_FIELDS:
#                 value = getattr(row, field)
#                 output[field] = _to_py_datetime(value) if field == "event_time" else _clean_value(value)
#             for feature_field in SENDER_FEATURE_FIELDS:
#                 output[feature_field] = _clean_value(getattr(row, feature_field))
#             for feature_field in RECEIVER_FEATURE_FIELDS:
#                 output[feature_field] = _clean_value(state_values.get(feature_field))
#             outputs.append(output)

#     state.update(_dict_to_state_tuple(state_values, RECEIVER_STATE_FIELDS))

#     if outputs:
#         yield pd.DataFrame(outputs)

def _reduce_to_latest_feature_rows(feature_rows: pd.DataFrame) -> pd.DataFrame:
    """
    Keep at most one newest feature row per window_size: 1h, 6h, 24h.

    Fast version:
    - no full sort
    - uses groupby().idxmax()
    - scans feature rows once
    """
    if feature_rows.empty:
        return feature_rows

    feature_rows = feature_rows[feature_rows["window_size"].isin(WINDOW_SUFFIXES)]

    if feature_rows.empty:
        return feature_rows

    update_at_ts = pd.to_datetime(feature_rows["update_at"], errors="coerce")

    valid_mask = update_at_ts.notna()
    if not valid_mask.any():
        return feature_rows.iloc[0:0]

    feature_rows = feature_rows.loc[valid_mask]
    update_at_ts = update_at_ts.loc[valid_mask]

    # For each window_size, get the row index with max update_at.
    latest_idx = update_at_ts.groupby(feature_rows["window_size"], sort=False).idxmax()

    return feature_rows.loc[latest_idx.to_numpy()]

def enrich_with_sender_state(key, pdf_iter, state):
    """
    State key: (nameOrig, lookup_window_end).

    Feature rows update latest sender features for that exact event-time hour.
    Txn rows emit immediately with whatever sender features are currently known.

    Optimization:
    - reduce feature rows to max 3 newest rows: 1h, 6h, 24h
    - then keep the original processing logic
    """
    state_values = _state_to_dict(state, SENDER_STATE_FIELDS)

    pdfs = [pdf for pdf in pdf_iter if len(pdf) > 0]
    if not pdfs:
        return

    pdf = pd.concat(pdfs, ignore_index=True)

    # Optimization starts here.
    feature_rows = pdf[pdf["record_type"] == "feature"]
    txn_rows = pdf[pdf["record_type"] == "txn"]

    latest_feature_rows = _reduce_to_latest_feature_rows(feature_rows)

    if txn_rows.empty:
        pdf = latest_feature_rows
    elif latest_feature_rows.empty:
        pdf = txn_rows
    else:
        pdf = pd.concat([latest_feature_rows, txn_rows], ignore_index=True)
    # Optimization ends here.

    pdf = pdf.sort_values(
        by=["record_priority", "record_order_ts", "source_partition", "source_offset"],
        na_position="last",
    )

    outputs = []

    for row in pdf.itertuples(index=False):
        if row.record_type == "feature":
            suffix = row.window_size

            if suffix not in WINDOW_SUFFIXES:
                continue

            update_field = f"sender_update_at_{suffix}"

            if not _is_newer(row.update_at, state_values.get(update_field)):
                continue

            state_values[update_field] = _to_py_datetime(row.update_at)

            for metric in SENDER_METRICS:
                feature_field = f"{metric}_{suffix}"
                state_values[feature_field] = _clean_value(getattr(row, feature_field))

        elif row.record_type == "txn":
            output = {"key": row.key}

            for field in ROW_OUTPUT_FIELDS:
                value = getattr(row, field)
                output[field] = (
                    _to_py_datetime(value)
                    if field == "event_time"
                    else _clean_value(value)
                )

            for feature_field in SENDER_FEATURE_FIELDS:
                output[feature_field] = _clean_value(state_values.get(feature_field))

            outputs.append(output)

    state.update(_dict_to_state_tuple(state_values, SENDER_STATE_FIELDS))

    if outputs:
        yield pd.DataFrame(outputs)

def enrich_with_receiver_state(key, pdf_iter, state):
    """
    State key: (nameDest, lookup_window_end).

    Feature rows update latest receiver features for that exact event-time hour.
    Txn rows emit immediately with sender features already attached and whatever
    receiver features are currently known.

    Optimization:
    - reduce feature rows to max 3 newest rows: 1h, 6h, 24h
    - then keep the original processing logic
    """
    state_values = _state_to_dict(state, RECEIVER_STATE_FIELDS)

    pdfs = [pdf for pdf in pdf_iter if len(pdf) > 0]
    if not pdfs:
        return

    pdf = pd.concat(pdfs, ignore_index=True)

    # Optimization starts here.
    feature_rows = pdf[pdf["record_type"] == "feature"]
    txn_rows = pdf[pdf["record_type"] == "txn"]

    latest_feature_rows = _reduce_to_latest_feature_rows(feature_rows)

    if txn_rows.empty:
        pdf = latest_feature_rows
    elif latest_feature_rows.empty:
        pdf = txn_rows
    else:
        pdf = pd.concat([latest_feature_rows, txn_rows], ignore_index=True)
    # Optimization ends here.

    pdf = pdf.sort_values(
        by=["record_priority", "record_order_ts", "source_partition", "source_offset"],
        na_position="last",
    )

    outputs = []

    for row in pdf.itertuples(index=False):
        if row.record_type == "feature":
            suffix = row.window_size

            if suffix not in WINDOW_SUFFIXES:
                continue

            update_field = f"receiver_update_at_{suffix}"

            if not _is_newer(row.update_at, state_values.get(update_field)):
                continue

            state_values[update_field] = _to_py_datetime(row.update_at)

            for metric in RECEIVER_METRICS:
                feature_field = f"{metric}_{suffix}"
                state_values[feature_field] = _clean_value(getattr(row, feature_field))

        elif row.record_type == "txn":
            output = {"key": row.key}

            for field in ROW_OUTPUT_FIELDS:
                value = getattr(row, field)
                output[field] = (
                    _to_py_datetime(value)
                    if field == "event_time"
                    else _clean_value(value)
                )

            for feature_field in SENDER_FEATURE_FIELDS:
                output[feature_field] = _clean_value(getattr(row, feature_field))

            for feature_field in RECEIVER_FEATURE_FIELDS:
                output[feature_field] = _clean_value(state_values.get(feature_field))

            outputs.append(output)

    state.update(_dict_to_state_tuple(state_values, RECEIVER_STATE_FIELDS))

    if outputs:
        yield pd.DataFrame(outputs)


def build_sender_stateful_enriched_stream(
    rows: DataFrame,
    sender_features: DataFrame,
) -> DataFrame:
    """Attach latest-known sender features using state keyed by nameOrig + hour."""
    combined = prepare_txn_records_for_sender_state(rows).unionByName(
        prepare_sender_feature_records(sender_features)
    )
    return (
        combined
        .groupBy("lookup_entity", "lookup_window_end")
        .applyInPandasWithState(
            func=enrich_with_sender_state,
            outputStructType=SENDER_ENRICHED_SCHEMA,
            stateStructType=SENDER_STATE_SCHEMA,
            outputMode="append",
            timeoutConf=GroupStateTimeout.NoTimeout,
        )
    )


def build_receiver_stateful_enriched_stream(
    sender_enriched_rows: DataFrame,
    receiver_features: DataFrame,
) -> DataFrame:
    """Attach latest-known receiver features using state keyed by nameDest + hour."""
    combined = prepare_txn_records_for_receiver_state(sender_enriched_rows).unionByName(
        prepare_receiver_feature_records(receiver_features)
    )
    return (
        combined
        .groupBy("lookup_entity", "lookup_window_end")
        .applyInPandasWithState(
            func=enrich_with_receiver_state,
            outputStructType=FINAL_ENRICHED_SCHEMA,
            stateStructType=RECEIVER_STATE_SCHEMA,
            outputMode="append",
            timeoutConf=GroupStateTimeout.NoTimeout,
        )
    )


def zero_if_missing(feature_name: str):
    """Return a feature column with nulls replaced by zero for early windows."""
    return coalesce(col(feature_name), lit(0)).alias(feature_name)


def build_sender_output_stream(sender_enriched: DataFrame) -> DataFrame:
    """Convert sender-enriched rows into Kafka key/value columns."""
    output_columns = [
        col("key"),
        *[col(name) for name in ROW_OUTPUT_FIELDS],
        *[col(name) for name in SENDER_FEATURE_FIELDS],
    ]
    return sender_enriched.select(
        col("key").cast("string").alias("key"),
        to_json(struct(*output_columns), {"ignoreNullFields": "false"}).alias("value"),
    )


def build_final_output_stream(final_enriched: DataFrame) -> DataFrame:
    """Convert final enriched rows into Kafka key/value columns."""
    output_columns = [
        *[col(name) for name in ROW_OUTPUT_FIELDS],
        *[zero_if_missing(name) for name in SENDER_FEATURE_FIELDS],
        *[zero_if_missing(name) for name in RECEIVER_FEATURE_FIELDS],
    ]
    return final_enriched.select(
        col("key").cast("string").alias("key"),
        to_json(struct(*output_columns), {"ignoreNullFields": "false"}).alias("value"),
    )


def start_kafka_query(
    stream: DataFrame,
    bootstrap_servers: str,
    output_topic: str,
    checkpoint_location: str,
    trigger_interval: str | None = None,
) -> StreamingQuery:
    """Start one Kafka sink query."""
    writer = (
        stream.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", output_topic)
        .option("checkpointLocation", checkpoint_location)
        .outputMode("append")
    )
    if trigger_interval:
        writer = writer.trigger(processingTime=trigger_interval)
    return writer.start()


def start_stream(args: argparse.Namespace) -> None:
    """
    Start two streaming queries:

    rows + sender feature updates
        -> stateful sender enrichment
        -> sender-enriched Kafka topic
    sender-enriched Kafka topic + receiver feature updates
        -> union with receiver feature updates
        -> stateful receiver enrichment
        -> final Kafka topic

    Spark supports only one applyInPandasWithState per streaming query, so the
    sender and receiver stateful stages are separated by Kafka.
    """
    spark = (
        SparkSession.builder.appName("stateful-concat-enrich-feats-stream")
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
            max_offsets_per_trigger=args.txn_max_offsets_per_trigger
        )
        .filter(col("event_time").isNotNull())
    )

    sender_features = (
        read_kafka_json_stream(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.sender_features_topic,
            schema=SENDER_SCHEMA,
            from_beginning=args.from_beginning,
            max_offsets_per_trigger=args.window_feats_max_offsets_per_trigger
        )
        .filter(col("window_end").isNotNull())
        .filter(col("nameOrig").isNotNull())
    )

    receiver_features = (
        read_kafka_json_stream(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.receiver_features_topic,
            schema=RECEIVER_SCHEMA,
            from_beginning=args.from_beginning,
            max_offsets_per_trigger=args.window_feats_max_offsets_per_trigger
        )
        .filter(col("window_end").isNotNull())
        .filter(col("nameDest").isNotNull())
    )

    sender_enriched = build_sender_stateful_enriched_stream(rows, sender_features)

    sender_output = build_sender_output_stream(sender_enriched)
    sender_query = start_kafka_query(
        stream=sender_output,
        bootstrap_servers=args.bootstrap_servers,
        output_topic=args.sender_enriched_topic,
        checkpoint_location=checkpoint_path(args.checkpoint_location, "sender-state"),
        trigger_interval=args.trigger_interval,
    )

    sender_enriched_rows = (
        read_sender_enriched_stream(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.sender_enriched_topic,
            from_beginning=args.from_beginning,
            max_offsets_per_trigger=args.txn_max_offsets_per_trigger,
        )
        .filter(col("event_time").isNotNull())
    )

    final_enriched = build_receiver_stateful_enriched_stream(
        sender_enriched_rows=sender_enriched_rows,
        receiver_features=receiver_features,
    )
    final_output = build_final_output_stream(final_enriched)

    receiver_query = start_kafka_query(
        stream=final_output,
        bootstrap_servers=args.bootstrap_servers,
        output_topic=args.output_topic,
        checkpoint_location=checkpoint_path(args.checkpoint_location, "receiver-state"),
        trigger_interval=args.trigger_interval,
    )
    spark.streams.awaitAnyTermination()

    sender_query.stop()
    receiver_query.stop()


def main() -> None:
    start_stream(parse_args())


if __name__ == "__main__":
    main()
