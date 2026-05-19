#!/usr/bin/env python3

from __future__ import annotations

import argparse
import csv
import json, os
from datetime import datetime
from pathlib import Path

from confluent_kafka import Consumer


DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9096"
DEFAULT_TOPIC = "txn-enrich-fraud"
LATENCY_CSV_FIELDS = [
    "txn_id",
    "producer_send_time",
    "the_current_timestamp",
    "latency_sec",
    "avg_latency_sec",
    "throughput_txn_per_sec",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Print messages from a Kafka topic.")
    parser.add_argument("--bootstrap_servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--group_id", default="print-kafka-topic")
    parser.add_argument("--from_beginning", action="store_true")
    parser.add_argument(
        "--output_csv",
        default=None,
        help="Optional path to append txn latency rows as CSV.",
    )
    return parser.parse_args()


def decode_message(raw_value: bytes | None) -> object:
    if raw_value is None:
        return None

    value = raw_value.decode("utf-8", errors="replace")
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value


def parse_iso_datetime(value: object) -> datetime | None:
    if value is None:
        return None

    text = str(value).strip()
    if not text:
        return None

    if text.endswith("Z"):
        text = text[:-1] + "+00:00"

    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.astimezone()
    return parsed


def open_latency_csv(path: str) -> tuple[object, csv.DictWriter]:
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    should_write_header = not output_path.exists() or output_path.stat().st_size == 0

    csv_file = output_path.open("a", encoding="utf-8", newline="")
    writer = csv.DictWriter(csv_file, fieldnames=LATENCY_CSV_FIELDS)
    if should_write_header:
        writer.writeheader()
        csv_file.flush()

    return csv_file, writer


def build_latency_row(
    value: object,
    current_timestamp: datetime,
) -> tuple[dict[str, str] | None, float | None]:
    if not isinstance(value, dict):
        return None, None

    producer_send_time = value.get("producer_send_time")
    try:
        producer_timestamp = parse_iso_datetime(producer_send_time)
    except ValueError:
        producer_timestamp = None
    latency_sec = None
    latency_text = ""
    if producer_timestamp is not None:
        latency_sec = (current_timestamp - producer_timestamp).total_seconds()
        latency_text = f"{latency_sec:.6f}"

    return (
        {
            "txn_id": str(value.get("txn_id", "")),
            "producer_send_time": str(producer_send_time or ""),
            "the_current_timestamp": current_timestamp.isoformat(),
            "latency_sec": latency_text,
            "avg_latency_sec": "",
            "throughput_txn_per_sec": "",
        },
        latency_sec,
    )


def write_latency_row(
    latency_row: dict[str, str],
    writer: csv.DictWriter,
    csv_file: object,
) -> None:
    writer.writerow(
        latency_row
    )
    csv_file.flush()


def main() -> None:
    args = parse_args()
    latency_csv_file = None
    latency_writer = None
    first_receive_timestamp = None
    txn_count = 0
    latency_sum = 0.0
    latency_count = 0

    if args.output_csv is not None:
        os.makedirs(os.path.dirname(args.output_csv), exist_ok=True)
        latency_csv_file, latency_writer = open_latency_csv(args.output_csv)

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
        c=0
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue

            if msg.error():
                print(f"Consumer error: {msg.error()}", flush=True)
                continue

            key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
            value = decode_message(msg.value())
            current_timestamp = datetime.now().astimezone()
            latency_row, latency_sec = build_latency_row(value, current_timestamp)
            latency_text = ""
            if latency_row is not None:
                txn_count += 1
                if first_receive_timestamp is None:
                    first_receive_timestamp = current_timestamp

                if latency_sec is not None:
                    latency_sum += latency_sec
                    latency_count += 1

                avg_latency_sec = (
                    latency_sum / latency_count
                    if latency_count > 0
                    else None
                )
                elapsed_sec = (
                    current_timestamp - first_receive_timestamp
                ).total_seconds()
                throughput_txn_per_sec = (
                    txn_count / elapsed_sec
                    if elapsed_sec > 0
                    else 0.0
                )

                latency_row["avg_latency_sec"] = (
                    f"{avg_latency_sec:.6f}"
                    if avg_latency_sec is not None
                    else ""
                )
                latency_row["throughput_txn_per_sec"] = (
                    f"{throughput_txn_per_sec:.6f}"
                )
                latency_text = (
                    f" current_timestamp={latency_row['the_current_timestamp']}"
                    f" latency_sec={latency_row['latency_sec']}"
                    f" avg_latency_sec={latency_row['avg_latency_sec']}"
                    f" throughput_txn_per_sec={latency_row['throughput_txn_per_sec']}"
                )

            print(
                f"topic={msg.topic()} "
                f"partition={msg.partition()} "
                f"offset={msg.offset()} "
                f"key={key} "
                f"value={value}"
                f"{latency_text}",
                flush=True,
            )
            if (
                latency_row is not None
                and latency_writer is not None
                and latency_csv_file is not None
            ):
                write_latency_row(latency_row, latency_writer, latency_csv_file)
            
            ''' print out
            topic=txn-enrich-fraud partition=1 offset=134 key=nameOrig value={'step': '8', 'type': 'CASH_OUT', 'amount': '9936.1', 'nameOrig': 'C1925409966', 'oldbalanceOrg': '0.0', 'newbalanceOrig': '0.0', 'nameDest': 'C861720625', 'oldbalanceDest': '1204525.11', 'newbalanceDest': '1752674.41', 'isFraud': '0', 'isFlaggedFraud': '0', 'txn_id': '0023259', 'simu_event_time': '2026-01-01T07:00:00', 'producer_send_time': '2026-05-14T22:28:00.000113+07:00', 'raw_value': None, 'invalid': '11', 'event_time': '2026-01-01T07:00:00.000Z', 'is_debit': 0, 'is_cashin': 0, 'is_cashout': 1, 'is_transfer': 0, 'is_payment': 0, 'hour': 7, 'day': 1, 'is_night': 0, 'orig_is_customer': 1, 'dest_is_customer': 1, 'dest_is_merchant': 0, 'txn_direction': 'CC', 'orig_txn_count_1h': 0, 'orig_amount_sum_1h': 0.0, 'orig_unique_dests_1h': 0, 'orig_transfer_count_1h': 0, 'orig_cashout_count_1h': 0, 'orig_txn_count_6h': 0, 'orig_amount_sum_6h': 0.0, 'orig_unique_dests_6h': 0, 'orig_transfer_count_6h': 0, 'orig_cashout_count_6h': 0, 'orig_txn_count_24h': 0, 'orig_amount_sum_24h': 0.0, 'orig_unique_dests_24h': 0, 'orig_transfer_count_24h': 0, 'orig_cashout_count_24h': 0, 'dest_received_count_1h': 0, 'dest_received_amount_sum_1h': 0.0, 'dest_unique_origins_1h': 0, 'dest_received_count_6h': 0, 'dest_received_amount_sum_6h': 0.0, 'dest_unique_origins_6h': 0, 'dest_received_count_24h': 0, 'dest_received_amount_sum_24h': 0.0, 'dest_unique_origins_24h': 0, 'pred_fraud': 0}'''
            c+=1
            print('\n', f'Num messages: {c}', '\n')

    except KeyboardInterrupt:
        print("Stopping consumer...", flush=True)
    finally:
        if latency_csv_file is not None:
            latency_csv_file.close()
        consumer.close()


if __name__ == "__main__":
    main()

'''
cd Main-Pipeline/tools/
source /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/clean-txn/.venv/bin/activate
python print_kafka_topic.py \
  --bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
  --topic txn-self-based-enrich \
  --from_beginning \
  --group_id "print-txn-clean-test-1" \
  --output_csv /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/test/output/latency.csv
'''
