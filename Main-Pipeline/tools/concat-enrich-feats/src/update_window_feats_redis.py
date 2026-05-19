#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, KafkaException, TopicPartition

try:
    import orjson
except ImportError:  # pragma: no cover - optional speed path in the image.
    orjson = None


DEFAULT_BOOTSTRAP_SERVERS = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
DEFAULT_SENDER_FEATURES_TOPIC = "window-sender-feats"
DEFAULT_RECEIVER_FEATURES_TOPIC = "window-receiver-feats"
DEFAULT_GROUP_ID = "update-window-feats-redis"
DEFAULT_REDIS_HOST = "concat-redis"
DEFAULT_REDIS_PORT = 6379
DEFAULT_REDIS_DB = 0
DEFAULT_REDIS_KEY_PREFIX = "wf"
DEFAULT_PIPELINE_SIZE = 1000
DEFAULT_POLL_TIMEOUT = 0.1
DEFAULT_FLUSH_INTERVAL = 0.25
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

UPDATE_IF_NEWER_LUA = """
local current = redis.call("GET", KEYS[1])
if current then
  local ok, parsed = pcall(cjson.decode, current)
  if ok and parsed and parsed["update_at_ms"] then
    local old_update_at = tonumber(parsed["update_at_ms"])
    local new_update_at = tonumber(ARGV[1])
    if old_update_at and new_update_at and new_update_at < old_update_at then
      return 0
    end
  end
end
redis.call("SET", KEYS[1], ARGV[2])
return 1
"""

SHOULD_STOP = False


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Continuously compact Spark window feature updates into Redis."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument(
        "--sender_features_topic", default=DEFAULT_SENDER_FEATURES_TOPIC
    )
    parser.add_argument(
        "--receiver_features_topic", default=DEFAULT_RECEIVER_FEATURES_TOPIC
    )
    parser.add_argument("--group_id", default=DEFAULT_GROUP_ID)
    parser.add_argument("--from_beginning", action="store_true")
    parser.add_argument("--redis_host", default=DEFAULT_REDIS_HOST)
    parser.add_argument("--redis_port", type=int, default=DEFAULT_REDIS_PORT)
    parser.add_argument("--redis_db", type=int, default=DEFAULT_REDIS_DB)
    parser.add_argument("--redis_password", default=None)
    parser.add_argument("--redis_key_prefix", default=DEFAULT_REDIS_KEY_PREFIX)
    parser.add_argument(
        "--redis_update_strategy",
        choices=("blind", "update_at"),
        default="blind",
    )
    parser.add_argument("--pipeline_size", type=int, default=DEFAULT_PIPELINE_SIZE)
    parser.add_argument("--poll_timeout", type=float, default=DEFAULT_POLL_TIMEOUT)
    parser.add_argument(
        "--flush_interval", type=float, default=DEFAULT_FLUSH_INTERVAL
    )
    parser.add_argument(
        "--redis_socket_timeout",
        type=float,
        default=DEFAULT_REDIS_SOCKET_TIMEOUT,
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


def message_timestamp_ms(message: Any) -> int:
    _timestamp_type, timestamp_ms = message.timestamp()
    if timestamp_ms is not None and timestamp_ms > 0:
        return int(timestamp_ms)
    return int(time.time() * 1000)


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


def _json_loads(value: bytes | str) -> dict[str, Any]:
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


def build_feature_write(
    message: Any,
    sender_topic: str,
    receiver_topic: str,
    redis_key_prefix: str,
) -> tuple[str, bytes, int] | None:
    if message.value() is None:
        return None

    try:
        payload = _json_loads(message.value())
    except Exception:
        return None

    if message.topic() == sender_topic:
        role = "sender"
        entity = payload.get("nameOrig")
    elif message.topic() == receiver_topic:
        role = "receiver"
        entity = payload.get("nameDest")
    else:
        return None

    suffix = normalize_window_size(payload.get("window_size"))
    if suffix is None:
        return None

    window_end_epoch_ms = timestamp_to_epoch_ms(payload.get("window_end"))
    key = redis_feature_key(
        redis_key_prefix,
        role,
        entity,
        window_end_epoch_ms,
        suffix,
    )
    if key is None:
        return None

    update_at_ms = timestamp_to_epoch_ms(payload.get("update_at"))
    if update_at_ms is None:
        update_at_ms = message_timestamp_ms(message)

    stored_value: dict[str, Any] = {
        "update_at_ms": update_at_ms,
        "window_size": suffix,
    }
    if payload.get("update_at") is not None:
        stored_value["update_at"] = payload.get("update_at")

    for field in _feature_fields(role, suffix):
        value = payload.get(field)
        if value is not None:
            stored_value[field] = value

    return key, _json_dumps(stored_value), update_at_ms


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
    redis_client: Any,
    update_if_newer_script: Any,
    messages: list[Any],
    args: argparse.Namespace,
) -> tuple[int, int]:
    if not messages:
        return 0, 0

    writes: list[tuple[str, bytes, int]] = []
    for message in messages:
        write = build_feature_write(
            message=message,
            sender_topic=args.sender_features_topic,
            receiver_topic=args.receiver_features_topic,
            redis_key_prefix=args.redis_key_prefix,
        )
        if write is not None:
            writes.append(write)

    if writes:
        pipeline = redis_client.pipeline(transaction=False)
        if args.redis_update_strategy == "blind":
            for key, value, _update_at_ms in writes:
                pipeline.set(key, value)
        else:
            for key, value, update_at_ms in writes:
                update_if_newer_script(
                    keys=[key],
                    args=[str(update_at_ms), value],
                    client=pipeline,
                )
        pipeline.execute()

    commit_offsets_for_messages(consumer, messages)
    return len(messages), len(writes)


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
    consumer.subscribe([args.sender_features_topic, args.receiver_features_topic])
    return consumer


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


def run(args: argparse.Namespace) -> None:
    import redis

    consumer = build_consumer(args)
    redis_client = build_redis_client(args)
    update_if_newer_script = redis_client.register_script(UPDATE_IF_NEWER_LUA)
    pending: list[Any] = []
    last_flush = time.monotonic()
    total_seen = 0
    total_written = 0
    total_committed = 0

    try:
        while not SHOULD_STOP:
            message = consumer.poll(args.poll_timeout)
            now = time.monotonic()

            if message is None:
                if pending and now - last_flush >= args.flush_interval:
                    committed, written = flush_messages(
                        consumer,
                        redis_client,
                        update_if_newer_script,
                        pending,
                        args,
                    )
                    total_committed += committed
                    total_written += written
                    pending.clear()
                    last_flush = now
                continue

            if message.error():
                raise KafkaException(message.error())

            pending.append(message)
            total_seen += 1

            if len(pending) >= max(1, args.pipeline_size):
                committed, written = flush_messages(
                    consumer,
                    redis_client,
                    update_if_newer_script,
                    pending,
                    args,
                )
                total_committed += committed
                total_written += written
                pending.clear()
                last_flush = now

            if (
                args.log_every_messages > 0
                and total_seen % args.log_every_messages == 0
            ):
                print(
                    "update-window-feats redis progress: "
                    f"seen={total_seen} committed={total_committed} "
                    f"redis_writes={total_written}",
                    flush=True,
                )

        if pending:
            committed, written = flush_messages(
                consumer,
                redis_client,
                update_if_newer_script,
                pending,
                args,
            )
            total_committed += committed
            total_written += written
    except redis.RedisError:
        raise
    finally:
        consumer.close()

    print(
        "update-window-feats redis stopped: "
        f"seen={total_seen} committed={total_committed} redis_writes={total_written}",
        flush=True,
    )


def main() -> None:
    signal.signal(signal.SIGTERM, stop_requested)
    signal.signal(signal.SIGINT, stop_requested)
    try:
        run(parse_args())
    except Exception as exc:
        print(f"update-window-feats redis failed: {exc}", file=sys.stderr, flush=True)
        raise


if __name__ == "__main__":
    main()
