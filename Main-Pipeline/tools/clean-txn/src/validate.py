from __future__ import annotations

import json
import math
import re
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping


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

VALID_TRANSACTION_TYPES = {
    "CASH_IN",
    "CASH_OUT",
    "DEBIT",
    "PAYMENT",
    "TRANSFER",
}

NAME_PATTERN = re.compile(r"^[CM][0-9]+$")
EPS = 0.1

BALANCE_FIELDS = [
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
]

VALIDATION_CODES = {
    "00": "required_fields",
    "01": "step",
    "02": "type",
    "03": "amount",
    "04": "names",
    "05": "fraud_flags",
    "10": "balance_values",
    "11": "balance_consistency",
}
VALIDATION_CODE_BY_RULE = {
    rule: code for code, rule in VALIDATION_CODES.items()
}

ValidationCode = str


def is_missing(value: object) -> bool:
    return value is None or str(value).strip() == ""


def as_clean_string(value: object) -> str:
    return "" if value is None else str(value).strip()


def is_valid_name(value: object) -> bool:
    return isinstance(value, str) and NAME_PATTERN.fullmatch(value.strip()) is not None


def is_binary_int(value: object) -> bool:
    return isinstance(value, str) and value.strip() in {"0", "1"}


def both_names_start_with_customer_prefix(row: Mapping[str, object]) -> bool:
    name_orig = as_clean_string(row.get("nameOrig"))
    name_dest = as_clean_string(row.get("nameDest"))
    return name_orig.startswith("C") and name_dest.startswith("C")


def parse_finite_float(value: object) -> float | None:
    if is_missing(value):
        return None

    try:
        parsed_value = float(str(value).strip())
    except ValueError:
        return None

    if not math.isfinite(parsed_value):
        return None

    return parsed_value


def amount_decimal_places(value: object) -> int:
    if is_missing(value):
        return 0

    try:
        exponent = Decimal(str(value).strip()).as_tuple().exponent
    except (InvalidOperation, ValueError):
        return 0

    if not isinstance(exponent, int):
        return 0

    return max(-exponent, 0)


def rounded_balance_deltas(
    balances: Mapping[str, float], amount_raw: object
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
    balances: Mapping[str, float], amount_raw: object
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


def validate_required_fields(row: Mapping[str, object]) -> list[ValidationCode]:
    missing_fields = [field for field in REQUIRED_FIELDS if is_missing(row.get(field))]

    if not missing_fields:
        return []

    return [VALIDATION_CODE_BY_RULE["required_fields"]]


def validate_step(row: Mapping[str, object]) -> list[ValidationCode]:
    step_raw = row.get("step")

    try:
        step = int(str(step_raw).strip()) if not is_missing(step_raw) else None
    except ValueError:
        step = None

    if step is not None and step >= 0:
        return []

    return [VALIDATION_CODE_BY_RULE["step"]]


def validate_type(row: Mapping[str, object]) -> list[ValidationCode]:
    txn_type = row.get("type")

    if txn_type in VALID_TRANSACTION_TYPES:
        return []

    return [VALIDATION_CODE_BY_RULE["type"]]


def validate_amount(row: Mapping[str, object]) -> list[ValidationCode]:
    amount_raw = row.get("amount")
    amount = parse_finite_float(amount_raw)

    if amount is not None and amount >= 0:
        return []

    return [VALIDATION_CODE_BY_RULE["amount"]]


def validate_names(row: Mapping[str, object]) -> list[ValidationCode]:
    name_fields = ["nameOrig", "nameDest"]
    invalid_fields = [
        field for field in name_fields if not is_valid_name(row.get(field))
    ]

    if not invalid_fields:
        return []

    return [VALIDATION_CODE_BY_RULE["names"]]


def validate_fraud_flags(row: Mapping[str, object]) -> list[ValidationCode]:
    fraud_flag_fields = ["isFraud", "isFlaggedFraud"]
    invalid_fields = [
        field for field in fraud_flag_fields if not is_binary_int(row.get(field))
    ]

    if not invalid_fields:
        return []

    return [VALIDATION_CODE_BY_RULE["fraud_flags"]]


def validate_balance_consistency(row: Mapping[str, object]) -> list[ValidationCode]:
    txn_type = as_clean_string(row.get("type"))
    if txn_type not in VALID_TRANSACTION_TYPES:
        return []

    is_non_fraud = as_clean_string(row.get("isFraud")) == "0"
    if not (is_non_fraud and both_names_start_with_customer_prefix(row)):
        return []

    delta_fn = (
        rounded_cash_in_balance_deltas
        if txn_type == "CASH_IN"
        else rounded_balance_deltas
    )

    balances = {
        field: parse_finite_float(row.get(field)) for field in BALANCE_FIELDS
    }
    invalid_fields = [field for field, value in balances.items() if value is None]
    if invalid_fields:
        return [VALIDATION_CODE_BY_RULE["balance_values"]]

    valid_balances = {
        field: value for field, value in balances.items() if value is not None
    }
    origin_delta, dest_delta, amount, _decimal_places = delta_fn(
        valid_balances, row.get("amount")
    )

    origin_matches_amount = amount - EPS <= origin_delta <= amount + EPS
    dest_matches_amount = dest_delta == amount
    if origin_matches_amount and dest_matches_amount:
        return []

    return [VALIDATION_CODE_BY_RULE["balance_consistency"]]


def validate_transaction_row(row: Mapping[str, object]) -> dict[str, Any]:
    invalid_codes: list[ValidationCode] = []
    invalid_codes.extend(validate_required_fields(row))
    invalid_codes.extend(validate_step(row))
    invalid_codes.extend(validate_type(row))
    invalid_codes.extend(validate_amount(row))
    invalid_codes.extend(validate_names(row))
    invalid_codes.extend(validate_fraud_flags(row))
    invalid_codes.extend(validate_balance_consistency(row))

    return {"invalid": "-".join(invalid_codes)}


def enrich_transaction(row: Mapping[str, object]) -> dict[str, Any]:
    enriched_row = dict(row)
    enriched_row.update(validate_transaction_row(row))
    return enriched_row


def enrich_raw_message(raw_value: str | None) -> str:
    if raw_value is None:
        payload: dict[str, Any] = {"raw_value": None}
    else:
        try:
            parsed_value = json.loads(raw_value)
        except json.JSONDecodeError:
            payload = {"raw_value": raw_value}
        else:
            if isinstance(parsed_value, dict):
                payload = parsed_value
            else:
                payload = {"raw_value": raw_value}

    enriched_payload = enrich_transaction(payload)
    return json.dumps(enriched_payload, ensure_ascii=False, separators=(",", ":"))
