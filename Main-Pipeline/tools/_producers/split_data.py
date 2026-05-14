#!/usr/bin/env python3
"""Split a large CSV file into N smaller CSV files."""

from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path


def positive_int(value: str) -> int:
    parsed_value = int(value)
    if parsed_value <= 0:
        raise argparse.ArgumentTypeError("value must be a positive integer")
    return parsed_value


def count_data_rows(input_csv: Path, encoding: str) -> int:
    with input_csv.open("r", encoding=encoding, newline="") as csv_file:
        reader = csv.reader(csv_file)
        next(reader, None)
        return sum(1 for _ in reader)


def rows_per_part(total_rows: int, num_parts: int) -> list[int]:
    base_size, remainder = divmod(total_rows, num_parts)
    return [
        base_size + 1 if part_index < remainder else base_size
        for part_index in range(num_parts)
    ]


def zero_padding_width(total_rows: int) -> int:
    max_row_id = max(total_rows - 1, 0)
    return max(7, len(str(max_row_id)))


def parse_step(row: list[str], step_index: int, row_id: int) -> int:
    try:
        return int(row[step_index])
    except IndexError as exc:
        raise ValueError(
            f"Row {row_id} is missing the step column at index {step_index}"
        ) from exc
    except ValueError as exc:
        raise ValueError(
            f"Row {row_id} has an invalid integer step value: {row[step_index]!r}"
        ) from exc


def simu_event_time_for_step(step: int) -> str:
    event_time = datetime(2026, 1, 1) + timedelta(hours=step - 1)
    return event_time.isoformat(timespec="seconds")


def build_part_assignments(
    total_rows: int, part_sizes: list[int], random_seed: int
) -> list[int]:
    assignments: list[int] = []
    for part_index, part_size in enumerate(part_sizes):
        assignments.extend([part_index] * part_size)

    if len(assignments) != total_rows:
        raise ValueError("Part assignments do not match the total row count")

    rng = random.Random(random_seed)
    rng.shuffle(assignments)
    return assignments


def temp_output_paths(output_dir: Path, input_stem: str, num_parts: int) -> list[Path]:
    return [
        output_dir / f".{input_stem}_{part_index}.tmp.csv"
        for part_index in range(1, num_parts + 1)
    ]


def final_output_paths(output_dir: Path, input_stem: str, num_parts: int) -> list[Path]:
    return [
        output_dir / f"{input_stem}_{part_index}.csv"
        for part_index in range(1, num_parts + 1)
    ]


def write_enriched_temp_parts(
    input_csv: Path,
    temp_paths: list[Path],
    assignments: list[int],
    total_rows: int,
    encoding: str,
) -> list[str] | None:
    id_width = zero_padding_width(total_rows)
    writer_files = []

    try:
        with input_csv.open("r", encoding=encoding, newline="") as source_file:
            reader = csv.reader(source_file)
            header = next(reader, None)

            if header is None:
                return None
            if "step" not in header:
                raise ValueError("Input CSV must include a 'step' column")

            step_index = header.index("step")
            enriched_header = header + ["txn_id", "simu_event_time"]

            for temp_path in temp_paths:
                part_file = temp_path.open("w", encoding=encoding, newline="")
                writer_files.append(part_file)
                csv.writer(part_file).writerow(enriched_header)

            writers = [csv.writer(part_file) for part_file in writer_files]
            for row_id, row in enumerate(reader):
                step = parse_step(row, step_index, row_id)
                enriched_row = row + [
                    f"{row_id:0{id_width}d}",
                    simu_event_time_for_step(step),
                ]
                writers[assignments[row_id]].writerow(enriched_row)

    finally:
        for part_file in writer_files:
            part_file.close()

    return enriched_header


def sort_temp_part_by_step(
    temp_path: Path, output_path: Path, step_index: int, encoding: str
) -> None:
    with temp_path.open("r", encoding=encoding, newline="") as temp_file:
        reader = csv.reader(temp_file)
        header = next(reader, None)
        rows = list(reader)

    rows.sort(key=lambda row: parse_step(row, step_index, -1))

    with output_path.open("w", encoding=encoding, newline="") as output_file:
        writer = csv.writer(output_file)
        if header is not None:
            writer.writerow(header)
        writer.writerows(rows)


def split_csv(
    input_csv: Path,
    output_dir: Path,
    num_parts: int,
    encoding: str,
    random_seed: int,
) -> list[Path]:
    if not input_csv.is_file():
        raise FileNotFoundError(f"Input CSV does not exist: {input_csv}")

    output_dir.mkdir(parents=True, exist_ok=True)

    total_rows = count_data_rows(input_csv, encoding)
    part_sizes = rows_per_part(total_rows, num_parts)
    assignments = build_part_assignments(total_rows, part_sizes, random_seed)
    temp_paths = temp_output_paths(output_dir, input_csv.stem, num_parts)
    output_paths = final_output_paths(output_dir, input_csv.stem, num_parts)

    try:
        enriched_header = write_enriched_temp_parts(
            input_csv=input_csv,
            temp_paths=temp_paths,
            assignments=assignments,
            total_rows=total_rows,
            encoding=encoding,
        )

        if enriched_header is None:
            for output_path in output_paths:
                output_path.open("w", encoding=encoding, newline="").close()
            return output_paths

        step_index = enriched_header.index("step")
        for temp_path, output_path in zip(temp_paths, output_paths):
            sort_temp_part_by_step(temp_path, output_path, step_index, encoding)
    finally:
        for temp_path in temp_paths:
            if temp_path.exists():
                temp_path.unlink()

    return output_paths


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Split a large CSV file into N balanced CSV parts."
    )
    parser.add_argument(
        "--input_csv",
        required=True,
        type=Path,
        help="Path to the source CSV file.",
    )
    parser.add_argument(
        "--output_dir",
        required=True,
        type=Path,
        help="Directory where split CSV files will be saved.",
    )
    parser.add_argument(
        "--num_parts",
        required=True,
        type=positive_int,
        help="Number of CSV parts to create.",
    )
    parser.add_argument(
        "--encoding",
        default="utf-8",
        help="File encoding to use for reading and writing CSV files. Default: utf-8.",
    )
    parser.add_argument(
        "--random_seed",
        default=42,
        type=int,
        help="Random seed used to assign rows to split files. Default: 42.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    output_paths = split_csv(
        input_csv=args.input_csv,
        output_dir=args.output_dir,
        num_parts=args.num_parts,
        encoding=args.encoding,
        random_seed=args.random_seed,
    )

    print(f"Created {len(output_paths)} CSV parts in {args.output_dir}")
    for output_path in output_paths:
        print(output_path)


if __name__ == "__main__":
    main()

'''
cd Main-Pipeline/tools/_producers
source .venv/bin/activate
big_raw_data_csv="/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1/PS_20174392719_1491204439457_log.csv"
output_dir="/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3"

python split_data.py \
    --input_csv "${big_raw_data_csv}" \
    --output_dir "${output_dir}" \
    --num_parts 3
'''
