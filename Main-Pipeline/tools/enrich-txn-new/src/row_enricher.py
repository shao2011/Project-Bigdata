#!/usr/bin/env python3

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
import signal
import sys
import time
from typing import Any

try:
    import orjson
except ImportError:  # pragma: no cover - optional speed path in the image.
    orjson = None


DEFAULT_BOOTSTRAP_SERVERS = "kafka-1:19092,kafka-2:19092,kafka-3:19092"
DEFAULT_INPUT_TOPIC = "txn-clean"
DEFAULT_OUTPUT_TOPIC = "txn-self-based-enrich"
DEFAULT_GROUP_ID = "enrich-txn-new-row"
DEFAULT_BATCH_SIZE = 1000
DEFAULT_FLUSH_INTERVAL = 0.05
DEFAULT_POLL_TIMEOUT = 0.05
DEFAULT_LOG_EVERY_MESSAGES = 10000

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
TRANSACTION_TYPES = {
    "is_debit": "DEBIT",
    "is_cashin": "CASH_IN",
    "is_cashout": "CASH_OUT",
    "is_transfer": "TRANSFER",
    "is_payment": "PAYMENT",
}
ROW_FEATURE_FIELDS = [
    *TRANSACTION_TYPES.keys(),
    "hour",
    "day",
    "is_night",
    "orig_is_customer",
    "dest_is_customer",
    "dest_is_merchant",
    "txn_direction",
]
ROW_OUTPUT_FIELDS = [
    *TRANSACTION_FIELDS,
    "event_time",
    *ROW_FEATURE_FIELDS,
]

SHOULD_STOP = False


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Low-latency row-level transaction enrichment service."
    )
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--input_topic", default=DEFAULT_INPUT_TOPIC)
    parser.add_argument("--output_topic", default=DEFAULT_OUTPUT_TOPIC)
    parser.add_argument("--group_id", default=DEFAULT_GROUP_ID)
    parser.add_argument("--from_beginning", action="store_true")
    parser.add_argument("--batch_size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--flush_interval", type=float, default=DEFAULT_FLUSH_INTERVAL)
    parser.add_argument("--poll_timeout", type=float, default=DEFAULT_POLL_TIMEOUT)
    parser.add_argument(
        "--log_every_messages",
        type=int,
        default=DEFAULT_LOG_EVERY_MESSAGES,
    )
    return parser.parse_args()


def stop_requested(_signum: int, _frame: Any) -> None:
    global SHOULD_STOP
    SHOULD_STOP = True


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


def _trimmed(value: Any) -> str | None:
    if value is None:
        return None
    return str(value).strip()


def _parse_int(value: Any) -> int | None:
    text = _trimmed(value)
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        return None


def _floor_div_day(zero_based_step: int | None) -> int | None:
    if zero_based_step is None:
        return None
    return math.floor(zero_based_step / 24) + 1


def format_event_time(value: Any) -> str | None:
    """
    Match Spark's JSON timestamp shape for the existing row topic contract.

    The upstream simulated event time is normally an offset-free string like
    2026-01-01T07:00:00. Spark writes that timestamp as
    2026-01-01T07:00:00.000Z in the current container timezone.
    """
    text = _trimmed(value)
    if not text:
        return None

    normalized = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None

    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)

    return dt.isoformat(timespec="milliseconds") + "Z"


def build_enriched_row(row: dict[str, Any]) -> dict[str, Any] | None:
    event_time = format_event_time(row.get("simu_event_time"))
    if event_time is None:
        return None

    step_int = _parse_int(row.get("step"))
    zero_based_step = step_int - 1 if step_int is not None else None
    hour = zero_based_step % 24 if zero_based_step is not None else None
    day = _floor_div_day(zero_based_step)
    txn_type = _trimmed(row.get("type"))
    name_orig = _trimmed(row.get("nameOrig")) or ""
    name_dest = _trimmed(row.get("nameDest")) or ""
    orig_prefix = name_orig[:1]
    dest_prefix = name_dest[:1]

    output: dict[str, Any] = {field: row.get(field) for field in TRANSACTION_FIELDS}
    output["event_time"] = event_time

    for feature_name, expected_type in TRANSACTION_TYPES.items():
        output[feature_name] = 1 if txn_type == expected_type else 0

    output["hour"] = hour
    output["day"] = day
    output["is_night"] = 1 if hour is not None and (hour >= 22 or hour < 6) else 0
    output["orig_is_customer"] = 1 if orig_prefix == "C" else 0
    output["dest_is_customer"] = 1 if dest_prefix == "C" else 0
    output["dest_is_merchant"] = 1 if dest_prefix == "M" else 0

    if orig_prefix == "C" and dest_prefix == "C":
        output["txn_direction"] = "CC"
    elif orig_prefix == "C" and dest_prefix == "M":
        output["txn_direction"] = "CM"
    elif orig_prefix == "M" and dest_prefix == "C":
        output["txn_direction"] = "MC"
    elif orig_prefix == "M" and dest_prefix == "M":
        output["txn_direction"] = "MM"
    else:
        output["txn_direction"] = "UNKNOWN"

    return {field: output.get(field) for field in ROW_OUTPUT_FIELDS}


def build_consumer(args: argparse.Namespace) -> Any:
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "group.id": args.group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest" if args.from_beginning else "latest",
            "fetch.wait.max.ms": 25,
        }
    )
    consumer.subscribe([args.input_topic])
    return consumer


def build_producer(args: argparse.Namespace) -> Any:
    from confluent_kafka import Producer

    return Producer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "linger.ms": 0,
            "batch.num.messages": 10000,
            "compression.type": "lz4",
        }
    )


def commit_offsets_for_messages(consumer: Any, messages: list[Any]) -> None:
    from confluent_kafka import TopicPartition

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


def flush_messages(consumer: Any, producer: Any, messages: list[Any], args: argparse.Namespace) -> tuple[int, int]:
    from confluent_kafka import KafkaException

    if not messages:
        return 0, 0

    delivery_errors: list[Exception] = []
    produced = 0

    def delivery_callback(error: Any, _msg: Any) -> None:
        if error is not None:
            delivery_errors.append(KafkaException(error))

    for message in messages:
        try:
            row = _json_loads(message.value())
            enriched = build_enriched_row(row)
        except Exception:
            enriched = None

        if enriched is None:
            continue

        producer.produce(
            args.output_topic,
            key=message.key(),
            value=_json_dumps(enriched),
            callback=delivery_callback,
        )
        producer.poll(0)
        produced += 1

    producer.flush()
    if delivery_errors:
        raise delivery_errors[0]

    commit_offsets_for_messages(consumer, messages)
    return len(messages), produced


def run(args: argparse.Namespace) -> None:
    from confluent_kafka import KafkaException

    consumer = build_consumer(args)
    producer = build_producer(args)
    pending: list[Any] = []
    last_flush = time.monotonic()
    total_seen = 0
    total_committed = 0
    total_produced = 0

    try:
        while not SHOULD_STOP:
            message = consumer.poll(args.poll_timeout)
            now = time.monotonic()

            if message is None:
                if pending and now - last_flush >= args.flush_interval:
                    committed, produced = flush_messages(
                        consumer, producer, pending, args
                    )
                    total_committed += committed
                    total_produced += produced
                    pending.clear()
                    last_flush = now
                continue

            if message.error():
                raise KafkaException(message.error())

            pending.append(message)
            total_seen += 1

            if len(pending) >= max(1, args.batch_size):
                committed, produced = flush_messages(consumer, producer, pending, args)
                total_committed += committed
                total_produced += produced
                pending.clear()
                last_flush = now

            if (
                args.log_every_messages > 0
                and total_seen % args.log_every_messages == 0
            ):
                print(
                    "row-enricher progress: "
                    f"seen={total_seen} committed={total_committed} "
                    f"produced={total_produced}",
                    flush=True,
                )

        if pending:
            committed, produced = flush_messages(consumer, producer, pending, args)
            total_committed += committed
            total_produced += produced
    finally:
        consumer.close()

    print(
        "row-enricher stopped: "
        f"seen={total_seen} committed={total_committed} produced={total_produced}",
        flush=True,
    )


def main() -> None:
    signal.signal(signal.SIGTERM, stop_requested)
    signal.signal(signal.SIGINT, stop_requested)
    try:
        run(parse_args())
    except Exception as exc:
        print(f"row-enricher failed: {exc}", file=sys.stderr, flush=True)
        raise


if __name__ == "__main__":
    main()
