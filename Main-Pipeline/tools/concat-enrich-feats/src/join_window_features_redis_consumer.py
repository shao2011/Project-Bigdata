#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

try:
    import orjson
except ImportError:  # pragma: no cover - optional speed path in the image.
    orjson = None


DEFAULT_BOOTSTRAP_SERVERS = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
DEFAULT_ROWS_TOPIC = "txn-self-based-enrich"
DEFAULT_OUTPUT_TOPIC = "txn-enrich"
DEFAULT_GROUP_ID = "join-window-feats-redis"
DEFAULT_REDIS_HOST = "concat-redis"
DEFAULT_REDIS_PORT = 6379
DEFAULT_REDIS_DB = 0
DEFAULT_REDIS_KEY_PREFIX = "wf"
DEFAULT_BATCH_SIZE = 1000
DEFAULT_FLUSH_INTERVAL = 0.05
DEFAULT_POLL_TIMEOUT = 0.05
DEFAULT_REDIS_SOCKET_TIMEOUT = 1.0
DEFAULT_LOG_EVERY_MESSAGES = 10000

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

SHOULD_STOP = False


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Low-latency Redis lookup joiner for row-level transaction events."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--rows_topic", default=DEFAULT_ROWS_TOPIC)
    parser.add_argument("--output_topic", default=DEFAULT_OUTPUT_TOPIC)
    parser.add_argument("--group_id", default=DEFAULT_GROUP_ID)
    parser.add_argument("--from_beginning", action="store_true")
    parser.add_argument("--redis_host", default=DEFAULT_REDIS_HOST)
    parser.add_argument("--redis_port", type=int, default=DEFAULT_REDIS_PORT)
    parser.add_argument("--redis_db", type=int, default=DEFAULT_REDIS_DB)
    parser.add_argument("--redis_password", default=None)
    parser.add_argument("--redis_key_prefix", default=DEFAULT_REDIS_KEY_PREFIX)
    parser.add_argument("--batch_size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--flush_interval", type=float, default=DEFAULT_FLUSH_INTERVAL)
    parser.add_argument("--poll_timeout", type=float, default=DEFAULT_POLL_TIMEOUT)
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
    parser.add_argument(
        "--log_every_messages",
        type=int,
        default=DEFAULT_LOG_EVERY_MESSAGES,
    )
    return parser.parse_args()


def stop_requested(_signum: int, _frame: Any) -> None:
    global SHOULD_STOP
    SHOULD_STOP = True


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


def _json_loads(value: bytes | str | None) -> dict[str, Any]:
    if value is None:
        return {}
    if orjson is not None:
        decoded = orjson.loads(value)
    else:
        if isinstance(value, bytes):
            value = value.decode("utf-8")
        decoded = json.loads(value)
    return decoded if isinstance(decoded, dict) else {}


def _json_dumps(value: dict[str, Any]) -> bytes:
    if orjson is not None:
        return orjson.dumps(value)
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")


def build_consumer(args: argparse.Namespace) -> Consumer:
    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "group.id": args.group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest" if args.from_beginning else "latest",
            "fetch.wait.max.ms": 25,
        }
    )
    consumer.subscribe([args.rows_topic])
    return consumer


def build_producer(args: argparse.Namespace) -> Producer:
    return Producer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "linger.ms": 0,
            "batch.num.messages": 10000,
            "compression.type": "lz4",
        }
    )


def build_redis_client(args: argparse.Namespace) -> Any:
    import redis

    return redis.Redis(
        host=args.redis_host,
        port=args.redis_port,
        db=args.redis_db,
        password=args.redis_password,
        socket_timeout=args.redis_socket_timeout,
        socket_connect_timeout=args.redis_socket_timeout,
        decode_responses=False,
        health_check_interval=30,
    )


def collect_feature_keys(
    rows: list[dict[str, Any]],
    key_prefix: str,
    window_sizes: tuple[str, ...],
) -> list[str]:
    keys: list[str] = []
    for row in rows:
        window_end_epoch_ms = timestamp_to_epoch_ms(row.get("event_time"))
        for suffix in window_sizes:
            sender_key = redis_feature_key(
                key_prefix,
                "sender",
                row.get("nameOrig"),
                window_end_epoch_ms,
                suffix,
            )
            receiver_key = redis_feature_key(
                key_prefix,
                "receiver",
                row.get("nameDest"),
                window_end_epoch_ms,
                suffix,
            )
            if sender_key is not None:
                keys.append(sender_key)
            if receiver_key is not None:
                keys.append(receiver_key)
    return list(dict.fromkeys(keys))


def load_feature_payloads(
    redis_client: Any,
    rows: list[dict[str, Any]],
    key_prefix: str,
    window_sizes: tuple[str, ...],
) -> dict[str, bytes | None]:
    keys = collect_feature_keys(rows, key_prefix, window_sizes)
    if not keys:
        return {}
    return dict(zip(keys, redis_client.mget(keys)))


def append_features(
    output: dict[str, Any],
    payload_by_key: dict[str, bytes | None],
    key: str | None,
    role: str,
    suffix: str,
) -> None:
    payload: dict[str, Any] = {}
    raw_payload = payload_by_key.get(key) if key is not None else None
    if raw_payload:
        try:
            payload = _json_loads(raw_payload)
        except Exception:
            payload = {}

    for field in _feature_fields(role, suffix):
        value = payload.get(field)
        output[field] = value if value is not None else _zero_value(field)


def enrich_row(
    row: dict[str, Any],
    payload_by_key: dict[str, bytes | None],
    key_prefix: str,
    window_sizes: tuple[str, ...],
) -> dict[str, Any]:
    window_end_epoch_ms = timestamp_to_epoch_ms(row.get("event_time"))
    output = {field: row.get(field) for field in ROW_OUTPUT_FIELDS}

    for suffix in window_sizes:
        sender_key = redis_feature_key(
            key_prefix,
            "sender",
            row.get("nameOrig"),
            window_end_epoch_ms,
            suffix,
        )
        append_features(output, payload_by_key, sender_key, "sender", suffix)

    for suffix in window_sizes:
        receiver_key = redis_feature_key(
            key_prefix,
            "receiver",
            row.get("nameDest"),
            window_end_epoch_ms,
            suffix,
        )
        append_features(output, payload_by_key, receiver_key, "receiver", suffix)

    for field in SENDER_FEATURE_FIELDS + RECEIVER_FEATURE_FIELDS:
        if field not in output:
            output[field] = _zero_value(field)

    return output


def commit_offsets_for_messages(consumer: Consumer, messages: list[Any]) -> None:
    offsets_by_partition: dict[tuple[str, int], int] = {}
    for message in messages:
        partition_key = (message.topic(), message.partition())
        commit_offset = message.offset() + 1
        current = offsets_by_partition.get(partition_key)
        if current is None or commit_offset > current:
            offsets_by_partition[partition_key] = commit_offset

    offsets = [
        TopicPartition(topic, partition, offset)
        for (topic, partition), offset in offsets_by_partition.items()
    ]
    if offsets:
        consumer.commit(offsets=offsets, asynchronous=False)


def flush_messages(
    consumer: Consumer,
    producer: Producer,
    redis_client: Any,
    messages: list[Any],
    args: argparse.Namespace,
    window_sizes: tuple[str, ...],
) -> int:
    if not messages:
        return 0

    rows: list[dict[str, Any]] = []
    kept_messages: list[Any] = []
    for message in messages:
        try:
            row = _json_loads(message.value())
        except Exception:
            continue
        if row.get("event_time") is None:
            continue
        rows.append(row)
        kept_messages.append(message)

    if not kept_messages:
        commit_offsets_for_messages(consumer, messages)
        return 0

    payload_by_key = load_feature_payloads(
        redis_client=redis_client,
        rows=rows,
        key_prefix=args.redis_key_prefix,
        window_sizes=window_sizes,
    )

    delivery_errors: list[Exception] = []

    def delivery_callback(error: Any, _msg: Any) -> None:
        if error is not None:
            delivery_errors.append(KafkaException(error))

    for message, row in zip(kept_messages, rows):
        enriched = enrich_row(
            row=row,
            payload_by_key=payload_by_key,
            key_prefix=args.redis_key_prefix,
            window_sizes=window_sizes,
        )
        producer.produce(
            args.output_topic,
            key=message.key(),
            value=_json_dumps(enriched),
            callback=delivery_callback,
        )
        producer.poll(0)

    producer.flush()
    if delivery_errors:
        raise delivery_errors[0]

    commit_offsets_for_messages(consumer, messages)
    return len(kept_messages)


def run(args: argparse.Namespace) -> None:
    consumer = build_consumer(args)
    producer = build_producer(args)
    redis_client = build_redis_client(args)
    window_sizes = normalize_window_sizes(args.window_sizes)
    pending: list[Any] = []
    last_flush = time.monotonic()
    total_seen = 0
    total_output = 0

    print("STREAM_READY join-window-feats-redis-consumer", flush=True)

    try:
        while not SHOULD_STOP:
            message = consumer.poll(args.poll_timeout)
            now = time.monotonic()

            if message is None:
                if pending and now - last_flush >= args.flush_interval:
                    total_output += flush_messages(
                        consumer,
                        producer,
                        redis_client,
                        pending,
                        args,
                        window_sizes,
                    )
                    pending.clear()
                    last_flush = now
                continue

            if message.error():
                raise KafkaException(message.error())

            pending.append(message)
            total_seen += 1

            if len(pending) >= max(1, args.batch_size):
                total_output += flush_messages(
                    consumer,
                    producer,
                    redis_client,
                    pending,
                    args,
                    window_sizes,
                )
                pending.clear()
                last_flush = now

            if (
                args.log_every_messages > 0
                and total_seen % args.log_every_messages == 0
            ):
                print(
                    "join-window-feats redis progress: "
                    f"seen={total_seen} output={total_output}",
                    flush=True,
                )

        if pending:
            total_output += flush_messages(
                consumer,
                producer,
                redis_client,
                pending,
                args,
                window_sizes,
            )
    finally:
        consumer.close()

    print(
        "join-window-feats redis stopped: "
        f"seen={total_seen} output={total_output}",
        flush=True,
    )


def main() -> None:
    signal.signal(signal.SIGTERM, stop_requested)
    signal.signal(signal.SIGINT, stop_requested)
    try:
        run(parse_args())
    except Exception as exc:
        print(f"join-window-feats redis failed: {exc}", file=sys.stderr, flush=True)
        raise


if __name__ == "__main__":
    main()
