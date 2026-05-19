#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from typing import Any, Iterable, Iterator

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

try:
    import orjson
except ImportError:  # pragma: no cover - optional speed path in the image.
    orjson = None


DEFAULT_BOOTSTRAP_SERVERS = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
DEFAULT_ROWS_TOPIC = "txn-self-based-enrich"
DEFAULT_OUTPUT_TOPIC = "txn-enrich"
DEFAULT_CHECKPOINT_LOCATION = "/opt/spark/checkpoints/concat-enrich-feats/redis-join"
DEFAULT_TRIGGER_INTERVAL = "0.25 seconds"
DEFAULT_TXN_MAX_OFFSETS_PER_TRIGGER = 2000
DEFAULT_REDIS_HOST = "concat-redis"
DEFAULT_REDIS_PORT = 6379
DEFAULT_REDIS_DB = 0
DEFAULT_REDIS_BATCH_SIZE = 1000
DEFAULT_REDIS_SOCKET_TIMEOUT = 1.0
DEFAULT_REDIS_KEY_PREFIX = "wf"

WINDOW_SUFFIXES = ("1h", "6h", "24h")
WINDOW_SIZE_ALIASES = {
    "1h": "1h",
    "1 hour": "1h",
    "1 hours": "1h",
    "6h": "6h",
    "6 hour": "6h",
    "6 hours": "6h",
    "24h": "24h",
    "24 hour": "24h",
    "24 hours": "24h",
}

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

KAFKA_OUTPUT_SCHEMA = StructType(
    [
        StructField("key", StringType()),
        StructField("value", StringType()),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Enrich row-level transactions with Redis-backed window features."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--rows_topic", default=DEFAULT_ROWS_TOPIC)
    parser.add_argument("--output_topic", default=DEFAULT_OUTPUT_TOPIC)
    parser.add_argument("--checkpoint_location", default=DEFAULT_CHECKPOINT_LOCATION)
    parser.add_argument("--trigger_interval", default=DEFAULT_TRIGGER_INTERVAL)
    parser.add_argument(
        "--txn_max_offsets_per_trigger",
        type=int,
        default=DEFAULT_TXN_MAX_OFFSETS_PER_TRIGGER,
    )
    parser.add_argument("--shuffle_partitions", default="3")
    parser.add_argument("--from_beginning", action="store_true")
    parser.add_argument("--redis_host", default=DEFAULT_REDIS_HOST)
    parser.add_argument("--redis_port", type=int, default=DEFAULT_REDIS_PORT)
    parser.add_argument("--redis_db", type=int, default=DEFAULT_REDIS_DB)
    parser.add_argument("--redis_password", default=None)
    parser.add_argument("--redis_key_prefix", default=DEFAULT_REDIS_KEY_PREFIX)
    parser.add_argument(
        "--redis_batch_size", type=int, default=DEFAULT_REDIS_BATCH_SIZE
    )
    parser.add_argument(
        "--redis_socket_timeout",
        type=float,
        default=DEFAULT_REDIS_SOCKET_TIMEOUT,
    )
    parser.add_argument(
        "--window_sizes",
        default=",".join(WINDOW_SUFFIXES),
        help="Comma-separated window sizes. Accepts 1h/6h/24h or hour labels.",
    )
    return parser.parse_args()


def normalize_window_size(value: Any) -> str | None:
    if value is None:
        return None
    return WINDOW_SIZE_ALIASES.get(str(value).strip().lower())


def normalize_window_sizes(raw_values: str) -> tuple[str, ...]:
    normalized: list[str] = []
    for raw_value in raw_values.split(","):
        suffix = normalize_window_size(raw_value)
        if suffix is None:
            raise ValueError(f"Unsupported window size: {raw_value!r}")
        if suffix not in normalized:
            normalized.append(suffix)
    return tuple(normalized)


def timestamp_to_epoch_ms(value: Any) -> int | None:
    if value is None:
        return None

    if isinstance(value, (int, float)):
        numeric = float(value)
        return int(numeric if numeric > 10_000_000_000 else numeric * 1000)

    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value).strip()
        if not text:
            return None
        if text.endswith("Z"):
            text = f"{text[:-1]}+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def redis_feature_key(
    prefix: str,
    role: str,
    entity: Any,
    window_end_epoch_ms: int | None,
    window_size: str,
) -> str | None:
    if entity is None or window_end_epoch_ms is None:
        return None
    entity_text = str(entity).strip()
    if not entity_text:
        return None
    suffix = normalize_window_size(window_size)
    if suffix is None:
        return None
    return f"{prefix}:{role}:{suffix}:{entity_text}:{window_end_epoch_ms}"


def _feature_fields(role: str, suffix: str) -> list[str]:
    metrics = SENDER_METRICS if role == "sender" else RECEIVER_METRICS
    return [f"{metric}_{suffix}" for metric in metrics]


def _zero_value(field_name: str) -> float | int:
    return 0.0 if "amount_sum" in field_name else 0


def _json_loads(value: bytes | str) -> dict[str, Any]:
    if orjson is not None:
        decoded = orjson.loads(value)
    else:
        if isinstance(value, bytes):
            value = value.decode("utf-8")
        decoded = json.loads(value)
    return decoded if isinstance(decoded, dict) else {}


def _json_default(value: Any) -> str:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat().replace("+00:00", "Z")
    return str(value)


def _json_dumps(value: dict[str, Any]) -> str:
    if orjson is not None:
        return orjson.dumps(
            value,
            default=_json_default,
            option=orjson.OPT_NAIVE_UTC | orjson.OPT_UTC_Z,
        ).decode("utf-8")
    return json.dumps(
        value,
        default=_json_default,
        ensure_ascii=False,
        separators=(",", ":"),
    )


def _chunks(values: Iterable[dict[str, Any]], chunk_size: int) -> Iterator[list[dict[str, Any]]]:
    chunk: list[dict[str, Any]] = []
    for value in values:
        chunk.append(value)
        if len(chunk) >= chunk_size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


def _coerce_row_dict(row: Row) -> dict[str, Any]:
    return row.asDict(recursive=True)


def _read_feature_payloads(
    redis_client: Any,
    rows: list[dict[str, Any]],
    redis_config: dict[str, Any],
    window_sizes: tuple[str, ...],
) -> dict[str, bytes | None]:
    keys: list[str] = []
    for row in rows:
        window_end_epoch_ms = timestamp_to_epoch_ms(row.get("event_time"))
        for suffix in window_sizes:
            sender_key = redis_feature_key(
                redis_config["key_prefix"],
                "sender",
                row.get("nameOrig"),
                window_end_epoch_ms,
                suffix,
            )
            receiver_key = redis_feature_key(
                redis_config["key_prefix"],
                "receiver",
                row.get("nameDest"),
                window_end_epoch_ms,
                suffix,
            )
            if sender_key is not None:
                keys.append(sender_key)
            if receiver_key is not None:
                keys.append(receiver_key)

    if not keys:
        return {}

    unique_keys = list(dict.fromkeys(keys))
    values = redis_client.mget(unique_keys)
    return dict(zip(unique_keys, values))


def _append_features(
    output: dict[str, Any],
    payload_by_key: dict[str, bytes | None],
    key: str | None,
    role: str,
    suffix: str,
) -> None:
    fields = _feature_fields(role, suffix)
    raw_payload = payload_by_key.get(key) if key is not None else None
    payload: dict[str, Any] = {}
    if raw_payload:
        try:
            payload = _json_loads(raw_payload)
        except Exception:
            payload = {}

    for field in fields:
        value = payload.get(field)
        output[field] = value if value is not None else _zero_value(field)


def _enrich_rows(
    redis_client: Any,
    rows: list[dict[str, Any]],
    redis_config: dict[str, Any],
    window_sizes: tuple[str, ...],
) -> Iterator[tuple[str | None, str]]:
    payload_by_key = _read_feature_payloads(
        redis_client=redis_client,
        rows=rows,
        redis_config=redis_config,
        window_sizes=window_sizes,
    )

    for row in rows:
        window_end_epoch_ms = timestamp_to_epoch_ms(row.get("event_time"))
        output = {field: row.get(field) for field in ROW_OUTPUT_FIELDS}

        for suffix in window_sizes:
            sender_key = redis_feature_key(
                redis_config["key_prefix"],
                "sender",
                row.get("nameOrig"),
                window_end_epoch_ms,
                suffix,
            )
            _append_features(output, payload_by_key, sender_key, "sender", suffix)

        for suffix in window_sizes:
            receiver_key = redis_feature_key(
                redis_config["key_prefix"],
                "receiver",
                row.get("nameDest"),
                window_end_epoch_ms,
                suffix,
            )
            _append_features(output, payload_by_key, receiver_key, "receiver", suffix)

        # Keep all known feature columns present even if --window_sizes is narrowed.
        for field in SENDER_FEATURE_FIELDS + RECEIVER_FEATURE_FIELDS:
            if field not in output:
                output[field] = _zero_value(field)

        yield row.get("key"), _json_dumps(output)


def enrich_partition(
    rows: Iterator[Row],
    redis_config: dict[str, Any],
    window_sizes: tuple[str, ...],
    batch_size: int,
) -> Iterator[tuple[str | None, str]]:
    import redis

    redis_client = redis.Redis(
        host=redis_config["host"],
        port=redis_config["port"],
        db=redis_config["db"],
        password=redis_config.get("password"),
        socket_timeout=redis_config["socket_timeout"],
        socket_connect_timeout=redis_config["socket_timeout"],
        decode_responses=False,
        health_check_interval=30,
    )

    row_dicts = (_coerce_row_dict(row) for row in rows)
    for chunk in _chunks(row_dicts, max(1, batch_size)):
        yield from _enrich_rows(
            redis_client=redis_client,
            rows=chunk,
            redis_config=redis_config,
            window_sizes=window_sizes,
        )


def read_rows_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    from_beginning: bool,
    max_offsets_per_trigger: int | None,
) -> DataFrame:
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
        reader.load()
        .select(
            col("key").cast("string").alias("key"),
            from_json(col("value").cast("string"), ROW_SCHEMA).alias("payload"),
        )
        .select("key", "payload.*")
    )


class RedisWindowFeatureJoinProcessor:
    def __init__(
        self,
        bootstrap_servers: str,
        output_topic: str,
        redis_config: dict[str, Any],
        window_sizes: tuple[str, ...],
        redis_batch_size: int,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.output_topic = output_topic
        self.redis_config = redis_config
        self.window_sizes = window_sizes
        self.redis_batch_size = redis_batch_size

    def process(self, batch_df: DataFrame, batch_id: int) -> None:
        del batch_id
        rows = batch_df.filter(col("event_time").isNotNull())

        enriched_rdd = rows.rdd.mapPartitions(
            lambda partition: enrich_partition(
                partition,
                redis_config=self.redis_config,
                window_sizes=self.window_sizes,
                batch_size=self.redis_batch_size,
            )
        )
        kafka_rows = rows.sparkSession.createDataFrame(
            enriched_rdd, schema=KAFKA_OUTPUT_SCHEMA
        )
        kafka_rows.write.format("kafka").option(
            "kafka.bootstrap.servers", self.bootstrap_servers
        ).option("topic", self.output_topic).save()


def start_stream(args: argparse.Namespace) -> None:
    window_sizes = normalize_window_sizes(args.window_sizes)
    redis_config = {
        "host": args.redis_host,
        "port": args.redis_port,
        "db": args.redis_db,
        "password": args.redis_password,
        "socket_timeout": args.redis_socket_timeout,
        "key_prefix": args.redis_key_prefix,
    }

    spark = (
        SparkSession.builder.appName("redis-concat-enrich-feats-stream")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    rows = read_rows_stream(
        spark=spark,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.rows_topic,
        from_beginning=args.from_beginning,
        max_offsets_per_trigger=args.txn_max_offsets_per_trigger,
    )

    processor = RedisWindowFeatureJoinProcessor(
        bootstrap_servers=args.bootstrap_servers,
        output_topic=args.output_topic,
        redis_config=redis_config,
        window_sizes=window_sizes,
        redis_batch_size=args.redis_batch_size,
    )

    writer = (
        rows.writeStream.foreachBatch(processor.process)
        .option("checkpointLocation", args.checkpoint_location)
        .outputMode("append")
    )
    if args.trigger_interval:
        writer = writer.trigger(processingTime=args.trigger_interval)

    writer.start().awaitTermination()


def main() -> None:
    start_stream(parse_args())


if __name__ == "__main__":
    main()
