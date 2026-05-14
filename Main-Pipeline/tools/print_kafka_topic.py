#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json

from confluent_kafka import Consumer


DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9096"
DEFAULT_TOPIC = "txn-clean"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Print messages from a Kafka topic.")
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--group_id", default="print-kafka-topic")
    parser.add_argument("--from_beginning", action="store_true")
    return parser.parse_args()


def decode_message(raw_value: bytes | None) -> object:
    if raw_value is None:
        return None

    value = raw_value.decode("utf-8", errors="replace")
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value


def main() -> None:
    args = parse_args()

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "group.id": args.group_id,
            "auto.offset.reset": "earliest" if args.from_beginning else "latest",
            "enable.auto.commit": True,
        }
    )

    consumer.subscribe([args.topic])
    print(f"Listening topic={args.topic}. Press Ctrl+C to stop.", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue

            if msg.error():
                print(f"Consumer error: {msg.error()}", flush=True)
                continue

            key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
            value = decode_message(msg.value())

            print(
                f"topic={msg.topic()} "
                f"partition={msg.partition()} "
                f"offset={msg.offset()} "
                f"key={key} "
                f"value={value}",
                flush=True,
            )
    except KeyboardInterrupt:
        print("Stopping consumer...", flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()

'''
cd Main-Pipeline/tools/
source /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/clean-txn/.venv/bin/activate
python 
'''