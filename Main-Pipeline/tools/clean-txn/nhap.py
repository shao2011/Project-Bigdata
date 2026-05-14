#!/usr/bin/env python3

from __future__ import annotations

import argparse
import csv
import math
import re
import sys
from collections.abc import Callable
from decimal import Decimal, InvalidOperation
from pathlib import Path

from tqdm import tqdm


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

REQUIRED_FIELDS_REGULATION = "required fields"
STEP_REGULATION = "step is int and non-negative"
TYPE_REGULATION = "type is a valid transaction type"
AMOUNT_REGULATION = "amount is float and non-negative"
NAME_REGULATION = "nameOrig and nameDest have valid identifiers"
FRAUD_FLAGS_REGULATION = "isFraud and isFlaggedFraud are binary integers"
TRANSFER_BALANCE_REGULATION = "TRANSFER balance consistency"
CASH_OUT_BALANCE_REGULATION = "CASH_OUT balance consistency"
CASH_IN_BALANCE_REGULATION = "CASH_IN balance consistency"
PAYMENT_BALANCE_REGULATION = "PAYMENT balance consistency"
DEBIT_BALANCE_REGULATION = "DEBIT balance consistency"
NAME_PATTERN = re.compile(r"^[CM][0-9]+$")
VALID_TRANSACTION_TYPES = {
    "CASH_IN",
    "CASH_OUT",
    "DEBIT",
    "PAYMENT",
    "TRANSFER",
}

EPS = 0.1
BALANCE_CONSISTENCY_REQUIRED_FIELDS = [
    "type",
    "amount",
    "nameOrig",
    "nameDest",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
]
BALANCE_CONSISTENCY_FIELDS = [
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate transaction CSV rows against required regulations."
    )
    parser.add_argument("--input_csv", required=True, type=Path)
    parser.add_argument("--encoding", default="utf-8")
    parser.add_argument(
        "--max_errors",
        type=int,
        default=20,
        help="Maximum row-level errors to print before summarizing the rest.",
    )
    return parser.parse_args()


def is_missing(value: str | None) -> bool:
    return value is None or value.strip() == ""


def is_valid_name(value: object) -> bool:
    return isinstance(value, str) and NAME_PATTERN.fullmatch(value.strip()) is not None


def is_binary_int(value: object) -> bool:
    return isinstance(value, str) and value.strip() in {"0", "1"}


def both_names_start_with_customer_prefix(row: dict[str, str]) -> bool:
    name_orig = row.get("nameOrig", "").strip()
    name_dest = row.get("nameDest", "").strip()
    return name_orig.startswith("C") and name_dest.startswith("C")


def parse_finite_float(value: str | None) -> float | None:
    if is_missing(value):
        return None

    try:
        parsed_value = float(value)
    except ValueError:
        return None

    if not math.isfinite(parsed_value):
        return None

    return parsed_value


def amount_decimal_places(value: str | None) -> int:
    if is_missing(value):
        return 0

    try:
        exponent = Decimal(value.strip()).as_tuple().exponent
    except (InvalidOperation, ValueError):
        return 0

    if not isinstance(exponent, int):
        return 0

    return max(-exponent, 0)


def rounded_balance_deltas(
    balances: dict[str, float], amount_raw: str | None
) -> tuple[float, float, float, int]:
    decimal_places = amount_decimal_places(amount_raw)
    origin_delta = round(
        balances["oldbalanceOrg"] - balances["newbalanceOrig"], decimal_places
    )
    dest_delta = round(
        balances["newbalanceDest"] - balances["oldbalanceDest"], decimal_places
    )
    amount = round(balances["amount"], decimal_places)

    return origin_delta, dest_delta, amount, decimal_places


def rounded_cash_in_balance_deltas(
    balances: dict[str, float], amount_raw: str | None
) -> tuple[float, float, float, int]:
    decimal_places = amount_decimal_places(amount_raw)
    origin_delta = round(
        balances["newbalanceOrig"] - balances["oldbalanceOrg"], decimal_places
    )
    dest_delta = round(
        balances["oldbalanceDest"] - balances["newbalanceDest"], decimal_places
    )
    amount = round(balances["amount"], decimal_places)

    return origin_delta, dest_delta, amount, decimal_places


def count_csv_rows(input_csv: Path, encoding: str) -> int:
    with input_csv.open("r", encoding=encoding, newline="") as csv_file:
        reader = csv.reader(csv_file)
        row_count = sum(1 for _ in reader)

    return max(row_count - 1, 0)


def progress_rows(rows, total: int, regulation: str):
    return tqdm(
        rows,
        total=total,
        desc=f"Checking {regulation}",
        unit="row",
        file=sys.stdout,
    )


def validate_csv_rows(
    input_csv: Path,
    encoding: str,
    max_errors: int,
    total_rows: int,
    regulation: str,
    required_fields: list[str],
    row_error_fn: Callable[[int, dict[str, str]], str | None],
    additional_errors_message: str,
    passed_message: str,
    plural_missing_columns: bool = True,
) -> bool:
    print(f"Start to check {regulation}", flush=True)

    row_count = 0
    bad_row_count = 0
    row_errors: list[str] = []
    is_valid = True

    with input_csv.open("r", encoding=encoding, newline="") as csv_file:
        reader = csv.DictReader(csv_file)

        if reader.fieldnames is None:
            print("ERROR: CSV file is empty or has no header row.", file=sys.stderr)
            is_valid = False
        else:
            missing_columns = [
                field for field in required_fields if field not in reader.fieldnames
            ]
            if missing_columns:
                if plural_missing_columns or len(missing_columns) > 1:
                    print(
                        "ERROR: CSV is missing required column(s): "
                        + ", ".join(missing_columns),
                        file=sys.stderr,
                    )
                else:
                    print(
                        f"ERROR: CSV is missing required column: {missing_columns[0]}",
                        file=sys.stderr,
                    )
                is_valid = False
            else:
                rows = progress_rows(reader, total_rows, regulation)
                for row_number, row in enumerate(rows, start=2):
                    row_count += 1
                    row_error = row_error_fn(row_number, row)

                    if row_error is None:
                        continue

                    bad_row_count += 1
                    if len(row_errors) < max_errors:
                        row_errors.append(row_error)

    for row_error in row_errors:
        print(row_error, file=sys.stderr)

    if bad_row_count:
        remaining_errors = bad_row_count - len(row_errors)
        if remaining_errors > 0:
            print(
                f"ERROR: {remaining_errors} additional row(s) had "
                f"{additional_errors_message}.",
                file=sys.stderr,
            )
        print(
            f"FAILED: checked {row_count} row(s), found {bad_row_count} invalid row(s).",
            file=sys.stderr,
        )
        is_valid = False

    if is_valid:
        print(
            f"PASSED: checked {row_count} row(s). {passed_message}",
            flush=True,
        )

    print(f"Complete check {regulation}\n", flush=True)
    return is_valid


def validate_required_fields(
    input_csv: Path, encoding: str, max_errors: int, total_rows: int
) -> bool:
    def row_error(row_number: int, row: dict[str, str]) -> str | None:
        missing_fields = [
            field for field in REQUIRED_FIELDS if is_missing(row.get(field))
        ]

        if not missing_fields:
            return None

        return (
            f"ERROR: row {row_number} is missing value(s) for: "
            + ", ".join(missing_fields)
        )

    return validate_csv_rows(
        input_csv,
        encoding,
        max_errors,
        total_rows,
        regulation=REQUIRED_FIELDS_REGULATION,
        required_fields=REQUIRED_FIELDS,
        row_error_fn=row_error,
        additional_errors_message="missing values",
        passed_message="Required fields are present.",
    )


def validate_step(input_csv: Path, encoding: str, max_errors: int, total_rows: int) -> bool:
    def row_error(row_number: int, row: dict[str, str]) -> str | None:
        step_raw = row.get("step")

        try:
            step = int(step_raw) if step_raw is not None else None
        except ValueError:
            step = None

        if step is not None and step >= 0:
            return None

        return f"ERROR: row {row_number} has invalid step value: {step_raw!r}"

    return validate_csv_rows(
        input_csv,
        encoding,
        max_errors,
        total_rows,
        regulation=STEP_REGULATION,
        required_fields=["step"],
        row_error_fn=row_error,
        additional_errors_message="invalid step values",
        passed_message="step values are valid.",
        plural_missing_columns=False,
    )


def validate_type(input_csv: Path, encoding: str, max_errors: int, total_rows: int) -> bool:
    def row_error(row_number: int, row: dict[str, str]) -> str | None:
        txn_type = row.get("type")

        if txn_type in VALID_TRANSACTION_TYPES:
            return None

        return f"ERROR: row {row_number} has invalid type value: {txn_type!r}"

    return validate_csv_rows(
        input_csv,
        encoding,
        max_errors,
        total_rows,
        regulation=TYPE_REGULATION,
        required_fields=["type"],
        row_error_fn=row_error,
        additional_errors_message="invalid type values",
        passed_message="type values are valid.",
        plural_missing_columns=False,
    )


def validate_amount(
    input_csv: Path, encoding: str, max_errors: int, total_rows: int
) -> bool:
    def row_error(row_number: int, row: dict[str, str]) -> str | None:
        amount_raw = row.get("amount")
        amount = parse_finite_float(amount_raw)

        if amount is not None and amount >= 0:
            return None

        return f"ERROR: row {row_number} has invalid amount value: {amount_raw!r}"

    return validate_csv_rows(
        input_csv,
        encoding,
        max_errors,
        total_rows,
        regulation=AMOUNT_REGULATION,
        required_fields=["amount"],
        row_error_fn=row_error,
        additional_errors_message="invalid amount values",
        passed_message="amount values are valid.",
        plural_missing_columns=False,
    )


def validate_names(
    input_csv: Path, encoding: str, max_errors: int, total_rows: int
) -> bool:
    required_name_fields = ["nameOrig", "nameDest"]

    def row_error(row_number: int, row: dict[str, str]) -> str | None:
        invalid_fields = [
            field
            for field in required_name_fields
            if not is_valid_name(row.get(field))
        ]

        if not invalid_fields:
            return None

        details = ", ".join(
            f"{field}={row.get(field)!r}" for field in invalid_fields
        )
        return f"ERROR: row {row_number} has invalid name value(s): " + details

    return validate_csv_rows(
        input_csv,
        encoding,
        max_errors,
        total_rows,
        regulation=NAME_REGULATION,
        required_fields=required_name_fields,
        row_error_fn=row_error,
        additional_errors_message="invalid name values",
        passed_message="nameOrig and nameDest identifiers are valid.",
    )


def validate_fraud_flags(
    input_csv: Path, encoding: str, max_errors: int, total_rows: int
) -> bool:
    fraud_flag_fields = ["isFraud", "isFlaggedFraud"]

    def row_error(row_number: int, row: dict[str, str]) -> str | None:
        invalid_fields = [
            field for field in fraud_flag_fields if not is_binary_int(row.get(field))
        ]

        if not invalid_fields:
            return None

        details = ", ".join(
            f"{field}={row.get(field)!r}" for field in invalid_fields
        )
        return f"ERROR: row {row_number} has invalid fraud flag value(s): " + details

    return validate_csv_rows(
        input_csv,
        encoding,
        max_errors,
        total_rows,
        regulation=FRAUD_FLAGS_REGULATION,
        required_fields=fraud_flag_fields,
        row_error_fn=row_error,
        additional_errors_message="invalid fraud flag values",
        passed_message="isFraud and isFlaggedFraud values are valid.",
    )


def validate_balance_consistency(
    input_csv: Path,
    encoding: str,
    max_errors: int,
    total_rows: int,
    transaction_type: str,
    regulation: str,
    delta_fn: Callable[
        [dict[str, float], str | None], tuple[float, float, float, int]
    ],
    origin_delta_label: str,
    dest_delta_label: str,
) -> bool:
    print(f"Start to check {regulation}", flush=True)

    row_count = 0
    checked_row_count = 0
    bad_row_count = 0
    row_errors: list[str] = []
    is_valid = True

    with input_csv.open("r", encoding=encoding, newline="") as csv_file:
        reader = csv.DictReader(csv_file)

        if reader.fieldnames is None:
            print("ERROR: CSV file is empty or has no header row.", file=sys.stderr)
            is_valid = False
        else:
            missing_columns = [
                field
                for field in BALANCE_CONSISTENCY_REQUIRED_FIELDS
                if field not in reader.fieldnames
            ]
            if missing_columns:
                print(
                    "ERROR: CSV is missing required column(s): "
                    + ", ".join(missing_columns),
                    file=sys.stderr,
                )
                is_valid = False
            else:
                rows = progress_rows(reader, total_rows, regulation)
                for row_number, row in enumerate(rows, start=2):
                    row_count += 1

                    is_non_fraud = row.get("isFraud", "").strip() == "0"
                    is_customer_pair = both_names_start_with_customer_prefix(row)
                    has_matching_type = (
                        row.get("type", "").strip() == transaction_type
                    )
                    if not (is_non_fraud and is_customer_pair and has_matching_type):
                        continue

                    checked_row_count += 1
                    balances = {
                        field: parse_finite_float(row.get(field))
                        for field in BALANCE_CONSISTENCY_FIELDS
                    }
                    invalid_fields = [
                        field for field, value in balances.items() if value is None
                    ]

                    if invalid_fields:
                        bad_row_count += 1
                        if len(row_errors) < max_errors:
                            details = ", ".join(
                                f"{field}={row.get(field)!r}"
                                for field in invalid_fields
                            )
                            row_errors.append(
                                f"ERROR: row {row_number} has invalid balance value(s): "
                                + details
                            )
                        continue

                    valid_balances: dict[str, float] = {}
                    for field, value in balances.items():
                        if value is not None:
                            valid_balances[field] = value

                    origin_delta, dest_delta, amount, decimal_places = delta_fn(
                        valid_balances, row.get("amount")
                    )
                    origin_matches_amount = amount - EPS <= origin_delta <= amount + EPS
                    dest_matches_amount = dest_delta == amount
                    if origin_matches_amount and dest_matches_amount:
                        continue

                    bad_row_count += 1
                    if len(row_errors) < max_errors:
                        row_errors.append(
                            f"ERROR: row {row_number} violates "
                            f"{transaction_type} balance consistency: "
                            f"{origin_delta_label} = {origin_delta}, "
                            f"{dest_delta_label} = {dest_delta}, "
                            f"amount = {amount} "
                            f"(rounded to {decimal_places} decimal place(s))"
                        )

    for row_error in row_errors:
        print(row_error, file=sys.stderr)

    if bad_row_count:
        remaining_errors = bad_row_count - len(row_errors)
        if remaining_errors > 0:
            print(
                f"ERROR: {remaining_errors} additional row(s) had inconsistent "
                f"{transaction_type} balances.",
                file=sys.stderr,
            )
        print(
            f"FAILED: checked {checked_row_count} matching row(s) out of {row_count} row(s), "
            f"found {bad_row_count} invalid row(s).",
            file=sys.stderr,
        )
        is_valid = False

    if is_valid:
        print(
            f"PASSED: checked {checked_row_count} matching row(s) out of {row_count} row(s). "
            f"{transaction_type} balances are consistent.",
            flush=True,
        )

    print(f"Complete check {regulation}\n", flush=True)
    return is_valid


def validate_transfer_balance_consistency(
    input_csv: Path, encoding: str, max_errors: int, total_rows: int
) -> bool:
    return validate_balance_consistency(
        input_csv,
        encoding,
        max_errors,
        total_rows,
        transaction_type="TRANSFER",
        regulation=TRANSFER_BALANCE_REGULATION,
        delta_fn=rounded_balance_deltas,
        origin_delta_label="oldbalanceOrg - newbalanceOrig",
        dest_delta_label="newbalanceDest - oldbalanceDest",
    )


def validate_cash_out_balance_consistency(
    input_csv: Path, encoding: str, max_errors: int, total_rows: int
) -> bool:
    return validate_balance_consistency(
        input_csv,
        encoding,
        max_errors,
        total_rows,
        transaction_type="CASH_OUT",
        regulation=CASH_OUT_BALANCE_REGULATION,
        delta_fn=rounded_balance_deltas,
        origin_delta_label="oldbalanceOrg - newbalanceOrig",
        dest_delta_label="newbalanceDest - oldbalanceDest",
    )


def validate_cash_in_balance_consistency(
    input_csv: Path, encoding: str, max_errors: int, total_rows: int
) -> bool:
    return validate_balance_consistency(
        input_csv,
        encoding,
        max_errors,
        total_rows,
        transaction_type="CASH_IN",
        regulation=CASH_IN_BALANCE_REGULATION,
        delta_fn=rounded_cash_in_balance_deltas,
        origin_delta_label="newbalanceOrig - oldbalanceOrg",
        dest_delta_label="oldbalanceDest - newbalanceDest",
    )


def validate_payment_balance_consistency(
    input_csv: Path, encoding: str, max_errors: int, total_rows: int
) -> bool:
    return validate_balance_consistency(
        input_csv,
        encoding,
        max_errors,
        total_rows,
        transaction_type="PAYMENT",
        regulation=PAYMENT_BALANCE_REGULATION,
        delta_fn=rounded_balance_deltas,
        origin_delta_label="oldbalanceOrg - newbalanceOrig",
        dest_delta_label="newbalanceDest - oldbalanceDest",
    )


def validate_debit_balance_consistency(
    input_csv: Path, encoding: str, max_errors: int, total_rows: int
) -> bool:
    return validate_balance_consistency(
        input_csv,
        encoding,
        max_errors,
        total_rows,
        transaction_type="DEBIT",
        regulation=DEBIT_BALANCE_REGULATION,
        delta_fn=rounded_balance_deltas,
        origin_delta_label="oldbalanceOrg - newbalanceOrig",
        dest_delta_label="newbalanceDest - oldbalanceDest",
    )


def validate_csv(input_csv: Path, encoding: str, max_errors: int) -> bool:
    if not input_csv.exists():
        print(f"ERROR: CSV file does not exist: {input_csv}", file=sys.stderr)
        return False

    total_rows = count_csv_rows(input_csv, encoding)

    regulations = [
        # validate_required_fields(input_csv, encoding, max_errors, total_rows),
        # validate_step(input_csv, encoding, max_errors, total_rows),
        # validate_type(input_csv, encoding, max_errors, total_rows),
        # validate_amount(input_csv, encoding, max_errors, total_rows),
        # validate_names(input_csv, encoding, max_errors, total_rows),
        # validate_fraud_flags(input_csv, encoding, max_errors, total_rows),

        validate_transfer_balance_consistency( # NOTE: có ERROR
            input_csv, encoding, max_errors, total_rows
        ),
        # validate_cash_out_balance_consistency(
        #     input_csv, encoding, max_errors, total_rows
        # ),
        # validate_cash_in_balance_consistency(
        #     input_csv, encoding, max_errors, total_rows
        # ),
        # validate_payment_balance_consistency(
        #     input_csv, encoding, max_errors, total_rows
        # ),
        # validate_debit_balance_consistency(
        #     input_csv, encoding, max_errors, total_rows
        # ),
    ]
    return all(regulations)


def main() -> None:
    args = parse_args()
    is_valid = validate_csv(args.input_csv, args.encoding, args.max_errors)
    raise SystemExit(0 if is_valid else 1)


if __name__ == "__main__":
    main()


'''
python nhap.py \
  --input_csv /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1-split-3/PS_20174392719_1491204439457_log_1.csv
'''
