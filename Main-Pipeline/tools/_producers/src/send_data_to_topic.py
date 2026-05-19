#!/usr/bin/env python3

from __future__ import annotations

import argparse
import csv
import json
import time
from datetime import datetime, timedelta #, timezone
from itertools import groupby
from pathlib import Path

from confluent_kafka import Producer
'''
cd Main-Pipeline/tools/_producers/
source .venv/bin/activate

python src/send_data_to_topic.py \
--input_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_3.csv" \
--bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
--topic "txn-raw" \
--key "nameOrig" \
--sleep_sec_between_rows 0.1 \
--start_sending_timestamp "2026-05-14T00:30:00+07:00"

python src/send_data_to_topic.py \
--input_csv "/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_3.csv" \
--bootstrap_servers "localhost:9092,localhost:9094,localhost:9096" \
--topic "txn-raw" \
--key "nameOrig" \
--sleep_sec_between_rows 0.1 \
--start_sending_timestamp "2026-05-14T00:30:00+07:00" \
--interval_sec_between_steps 300

'''

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Produce CSV rows to a Kafka topic.")
    parser.add_argument("--input_csv", required=True, type=Path)
    parser.add_argument("--bootstrap_servers", required=True)
    parser.add_argument("--topic", required=True)

    key_group = parser.add_mutually_exclusive_group()
    key_group.add_argument("--key", default=None)
    key_group.add_argument("--key_column", default=None)
    
    parser.add_argument("--sleep_sec_between_rows", type=float, default=0) # để điều chỉnh input_rate/load
    parser.add_argument("--start_sending_timestamp", default=None)
    parser.add_argument("--interval_sec_between_steps", type=float, default=None)
    parser.add_argument("--encoding", default="utf-8")
    args = parser.parse_args()

    if (
        args.start_sending_timestamp is None
        and args.interval_sec_between_steps is not None
    ):
        parser.error(
            "--interval_sec_between_steps requires --start_sending_timestamp"
        )

    if args.interval_sec_between_steps is not None and args.interval_sec_between_steps <= 0:
        parser.error("--interval_sec_between_steps must be greater than 0")

    if args.start_sending_timestamp is not None:
        try:
            args.start_sending_timestamp = parse_start_sending_timestamp(
                args.start_sending_timestamp
            )
        except ValueError as exc:
            parser.error(str(exc))

    return args


def parse_start_sending_timestamp(raw_timestamp: str) -> datetime:
    try:
        timestamp = datetime.fromisoformat(raw_timestamp)
    except ValueError as exc:
        raise ValueError(
            "--start_sending_timestamp must be a valid ISO-8601 timestamp"
        ) from exc

    if timestamp.tzinfo is None:
        timestamp = timestamp.astimezone()

    return timestamp


def delivery_report(err, msg) -> None:
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Delivered to topic={msg.topic()} "
            f"partition={msg.partition()} offset={msg.offset()}"
        )


def send_row(producer: Producer, args: argparse.Namespace, row: dict[str, str]) -> None:
    # xác định key
    if args.key is not None:
        key = args.key
    elif args.key_column is not None:
        key = row.get(args.key_column)
    else:
        key = None

    # Thêm 1 field thời điểm producer gửi kafka broker
    row["producer_send_time"] = datetime.now().astimezone().isoformat() # datetime.now(timezone.utc).isoformat()

    # send data cho broker
    value = json.dumps(row).encode("utf-8")
    producer.produce(
        topic=args.topic,
        key=key.encode("utf-8") if key else None,
        value=value,
        callback=delivery_report,
    )

    producer.poll(0)


def sleep_between_rows(args: argparse.Namespace) -> None:
    if args.sleep_sec_between_rows > 0:
        time.sleep(args.sleep_sec_between_rows)


def wait_until_start_sending_timestamp(args: argparse.Namespace) -> None:
    now = datetime.now().astimezone()
    wait_sec = (args.start_sending_timestamp - now).total_seconds()

    if wait_sec > 0:
        time.sleep(wait_sec)


def load_rows_sorted_by_step(input_csv: Path, encoding: str) -> list[dict[str, str]]:
    with input_csv.open("r", encoding=encoding, newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        if reader.fieldnames is None or "step" not in reader.fieldnames:
            raise ValueError("Input CSV must contain a step column")

        rows_with_step: list[tuple[int, dict[str, str]]] = []
        for row_number, row in enumerate(reader, start=2):
            raw_step = row.get("step")
            try:
                step = int(raw_step) if raw_step is not None else 0
            except ValueError as exc:
                raise ValueError(
                    f"Invalid step at CSV row {row_number}: {raw_step!r}"
                ) from exc

            if step < 1:
                raise ValueError(
                    f"Invalid step at CSV row {row_number}: step must be >= 1"
                )

            rows_with_step.append((step, row))

    rows_with_step.sort(key=lambda item: item[0])
    return [row for _, row in rows_with_step]


def wait_until_step_timestamp(step: int, args: argparse.Namespace) -> None:
    target_timestamp = args.start_sending_timestamp + timedelta(
        seconds=(step - 1) * args.interval_sec_between_steps
    )
    now = datetime.now().astimezone()
    wait_sec = (target_timestamp - now).total_seconds()

    if wait_sec > 0:
        time.sleep(wait_sec)
    else:
        # print(f"The target timestamp for step = {step} passed, still send immediately")
        pass


def send_rows_immediately(producer: Producer, args: argparse.Namespace) -> None:
    with args.input_csv.open("r", encoding=args.encoding, newline="") as csv_file:
        reader = csv.DictReader(csv_file)

        for row in reader:
            send_row(producer, args, row)
            sleep_between_rows(args)


def send_rows_by_step_schedule(producer: Producer, args: argparse.Namespace) -> None:
    rows = load_rows_sorted_by_step(args.input_csv, args.encoding)

    for step, rows_in_step in groupby(rows, key=lambda row: int(row["step"])):
        rows_in_step = list(rows_in_step)
        wait_until_step_timestamp(step, args)

        for row_index, row in enumerate(rows_in_step):
            send_row(producer, args, row)
            if row_index < len(rows_in_step) - 1:
                sleep_between_rows(args)


def main() -> None:
    args = parse_args()

    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "client.id": "paysim-csv-producer",
        }
    )

    try:
        if args.start_sending_timestamp is None:
            send_rows_immediately(producer, args)
        elif args.interval_sec_between_steps is None:
            wait_until_start_sending_timestamp(args)
            send_rows_immediately(producer, args)
        else:
            send_rows_by_step_schedule(producer, args)
    except ValueError as exc:
        raise SystemExit(f"ERROR: {exc}") from exc

    producer.flush()


if __name__ == "__main__":
    main()
