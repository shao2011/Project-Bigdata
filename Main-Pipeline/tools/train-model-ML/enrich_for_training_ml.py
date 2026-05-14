from __future__ import annotations

import argparse
import sys
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Deque, Iterator

import pandas as pd


DEFAULT_CHUNK_SIZE = 500_000
HISTORY_WINDOWS = (1, 6, 24)
MAX_HISTORY_WINDOW = max(HISTORY_WINDOWS)
REQUIRED_COLUMNS = {
    "amount",
    "step",
    "type",
    "nameOrig",
    "nameDest",
}
TRANSACTION_TYPES = {
    "is_debit": "DEBIT",
    "is_cashin": "CASH_IN",
    "is_cashout": "CASH_OUT",
    "is_transfer": "TRANSFER",
    "is_payment": "PAYMENT",
}


@dataclass
class StepAggregate:
    txn_count: int = 0
    amount_sum: float = 0.0
    unique_dests: set[str] = field(default_factory=set)
    transfer_count: int = 0
    cashout_count: int = 0


@dataclass
class ReceiverStepAggregate:
    received_count: int = 0
    received_amount_sum: float = 0.0
    unique_origins: set[str] = field(default_factory=set)


@dataclass
class SenderHistoryState:
    by_origin: dict[str, Deque[tuple[int, StepAggregate]]] = field(
        default_factory=lambda: defaultdict(deque)
    )
    committed_steps: Deque[tuple[int, list[str]]] = field(default_factory=deque)
    pending_step: int | None = None
    pending_by_origin: dict[str, StepAggregate] = field(default_factory=dict)


@dataclass
class ReceiverHistoryState:
    by_dest: dict[str, Deque[tuple[int, ReceiverStepAggregate]]] = field(
        default_factory=lambda: defaultdict(deque)
    )
    committed_steps: Deque[tuple[int, list[str]]] = field(default_factory=deque)
    pending_step: int | None = None
    pending_by_dest: dict[str, ReceiverStepAggregate] = field(default_factory=dict)


@dataclass
class FeatureHistoryState:
    sender: SenderHistoryState = field(default_factory=SenderHistoryState)
    receiver: ReceiverHistoryState = field(default_factory=ReceiverHistoryState)


class ProgressBar:
    def __init__(self, total: int, enabled: bool = True) -> None:
        self.total = total
        self.enabled = enabled
        self.current = 0
        self.started_at = time.monotonic()
        self.width = 30
        self.tqdm_bar = None

    def __enter__(self) -> "ProgressBar":
        if self.enabled:
            try:
                from tqdm import tqdm

                self.tqdm_bar = tqdm(
                    total=self.total,
                    desc="Enriching rows",
                    unit="rows",
                    unit_scale=True,
                )
            except ImportError:
                self.render()
        return self

    def __exit__(self, *args: object) -> None:
        if not self.enabled:
            return

        if self.tqdm_bar is not None:
            self.tqdm_bar.close()
        else:
            self.current = min(self.current, self.total)
            self.render()
            sys.stderr.write("\n")
            sys.stderr.flush()

    def update(self, rows: int) -> None:
        if not self.enabled:
            return

        self.current += rows
        if self.tqdm_bar is not None:
            self.tqdm_bar.update(rows)
        else:
            self.render()

    def render(self) -> None:
        if not self.enabled:
            return

        ratio = self.current / self.total if self.total else 1.0
        filled = int(self.width * ratio)
        bar = "#" * filled + "-" * (self.width - filled)
        elapsed = max(time.monotonic() - self.started_at, 0.001)
        rows_per_second = self.current / elapsed
        percent = ratio * 100

        sys.stderr.write(
            "\r"
            f"Enriching rows |{bar}| "
            f"{self.current:,}/{self.total:,} "
            f"({percent:6.2f}%) "
            f"{rows_per_second:,.0f} rows/s"
        )
        sys.stderr.flush()


def validate_required_columns(df: pd.DataFrame) -> None:
    missing_columns = REQUIRED_COLUMNS.difference(df.columns)
    if missing_columns:
        missing = ", ".join(sorted(missing_columns))
        raise ValueError(f"Input CSV is missing required columns: {missing}")


def add_row_features(df: pd.DataFrame) -> pd.DataFrame:
    """Return a copy of the original rows with row-level feature columns added."""
    validate_required_columns(df)

    enriched = df.copy()

    for feature_name, txn_type in TRANSACTION_TYPES.items():
        enriched[feature_name] = enriched["type"].eq(txn_type).astype("int8")

    zero_based_step = enriched["step"] - 1
    enriched["hour"] = (zero_based_step % 24).astype("int16")
    enriched["day"] = (zero_based_step // 24 + 1).astype("int32")
    enriched["is_night"] = (
        enriched["hour"].ge(22) | enriched["hour"].lt(6)
    ).astype("int8")

    orig_prefix = enriched["nameOrig"].str[0]
    dest_prefix = enriched["nameDest"].str[0]

    orig_is_customer = orig_prefix.eq("C")
    dest_is_customer = dest_prefix.eq("C")
    dest_is_merchant = dest_prefix.eq("M")

    enriched["orig_is_customer"] = orig_is_customer.astype("int8")
    enriched["dest_is_customer"] = dest_is_customer.astype("int8")
    enriched["dest_is_merchant"] = dest_is_merchant.astype("int8")

    enriched["txn_direction"] = "UNKNOWN"
    enriched.loc[orig_is_customer & dest_is_customer, "txn_direction"] = "CC"
    enriched.loc[orig_is_customer & dest_is_merchant, "txn_direction"] = "CM"
    enriched.loc[orig_prefix.eq("M") & dest_is_customer, "txn_direction"] = "MC"
    enriched.loc[orig_prefix.eq("M") & dest_is_merchant, "txn_direction"] = "MM"

    return enriched


def iter_contiguous_step_groups(
    df: pd.DataFrame,
) -> Iterator[tuple[int, pd.DataFrame, int, int]]:
    step_group_ids = df["step"].ne(df["step"].shift()).cumsum()
    start_offset = 0
    for _, step_rows in df.groupby(step_group_ids, sort=False):
        end_offset = start_offset + len(step_rows)
        yield int(step_rows["step"].iloc[0]), step_rows, start_offset, end_offset
        start_offset = end_offset


def empty_sender_history_features() -> dict[str, int | float]:
    features: dict[str, int | float] = {}
    for window in HISTORY_WINDOWS:
        features[f"orig_txn_count_{window}h"] = 0
        features[f"orig_amount_sum_{window}h"] = 0.0
        features[f"orig_unique_dests_{window}h"] = 0
        features[f"orig_transfer_count_{window}h"] = 0
        features[f"orig_cashout_count_{window}h"] = 0
    return features


def sender_history_features(
    origin_history: Deque[tuple[int, StepAggregate]],
    current_step: int,
) -> dict[str, int | float]:
    features = empty_sender_history_features()
    unique_dests_by_window: dict[int, set[str]] = {
        window: set() for window in HISTORY_WINDOWS
    }

    for step, aggregate in origin_history:
        for window in HISTORY_WINDOWS:
            if current_step - window <= step <= current_step - 1:
                features[f"orig_txn_count_{window}h"] += aggregate.txn_count
                features[f"orig_amount_sum_{window}h"] += aggregate.amount_sum
                unique_dests_by_window[window].update(aggregate.unique_dests)
                features[
                    f"orig_transfer_count_{window}h"
                ] += aggregate.transfer_count
                features[f"orig_cashout_count_{window}h"] += aggregate.cashout_count

    for window in HISTORY_WINDOWS:
        features[f"orig_unique_dests_{window}h"] = len(unique_dests_by_window[window])

    return features


def add_sender_history_features(
    df: pd.DataFrame,
    current_step: int,
    state: SenderHistoryState,
) -> pd.DataFrame:
    enriched = add_row_features(df)
    origins = enriched["nameOrig"].unique()
    metrics_by_origin = {
        origin: sender_history_features(state.by_origin[origin], current_step)
        for origin in origins
    }
    metrics_df = pd.DataFrame.from_dict(metrics_by_origin, orient="index")
    return enriched.join(metrics_df, on="nameOrig")


def empty_receiver_history_features() -> dict[str, int | float]:
    features: dict[str, int | float] = {}
    for window in HISTORY_WINDOWS:
        features[f"dest_received_count_{window}h"] = 0
        features[f"dest_received_amount_sum_{window}h"] = 0.0
        features[f"dest_unique_origins_{window}h"] = 0
    return features


def receiver_history_features(
    dest_history: Deque[tuple[int, ReceiverStepAggregate]],
    current_step: int,
) -> dict[str, int | float]:
    features = empty_receiver_history_features()
    unique_origins_by_window: dict[int, set[str]] = {
        window: set() for window in HISTORY_WINDOWS
    }

    for step, aggregate in dest_history:
        for window in HISTORY_WINDOWS:
            if current_step - window <= step <= current_step - 1:
                features[f"dest_received_count_{window}h"] += (
                    aggregate.received_count
                )
                features[f"dest_received_amount_sum_{window}h"] += (
                    aggregate.received_amount_sum
                )
                unique_origins_by_window[window].update(aggregate.unique_origins)

    for window in HISTORY_WINDOWS:
        features[f"dest_unique_origins_{window}h"] = len(
            unique_origins_by_window[window]
        )

    return features


def add_receiver_history_features(
    enriched: pd.DataFrame,
    current_step: int,
    state: ReceiverHistoryState,
) -> pd.DataFrame:
    dests = enriched["nameDest"].unique()
    metrics_by_dest = {
        dest: receiver_history_features(state.by_dest[dest], current_step)
        for dest in dests
    }
    metrics_df = pd.DataFrame.from_dict(metrics_by_dest, orient="index")
    return enriched.join(metrics_df, on="nameDest")


def update_pending_sender_history(
    df: pd.DataFrame,
    current_step: int,
    state: SenderHistoryState,
) -> None:
    if state.pending_step is None:
        state.pending_step = current_step
    elif state.pending_step != current_step:
        raise ValueError(
            "Cannot add rows from step "
            f"{current_step} to pending history for step {state.pending_step}"
        )

    grouped = df.groupby("nameOrig", sort=False)
    for origin, origin_rows in grouped:
        aggregate = state.pending_by_origin.setdefault(origin, StepAggregate())
        aggregate.txn_count += len(origin_rows)
        aggregate.amount_sum += float(origin_rows["amount"].sum())
        aggregate.unique_dests.update(origin_rows["nameDest"].astype(str))
        aggregate.transfer_count += int(origin_rows["type"].eq("TRANSFER").sum())
        aggregate.cashout_count += int(origin_rows["type"].eq("CASH_OUT").sum())


def update_pending_receiver_history(
    df: pd.DataFrame,
    current_step: int,
    state: ReceiverHistoryState,
) -> None:
    if state.pending_step is None:
        state.pending_step = current_step
    elif state.pending_step != current_step:
        raise ValueError(
            "Cannot add rows from step "
            f"{current_step} to pending receiver history for step {state.pending_step}"
        )

    grouped = df.groupby("nameDest", sort=False)
    for dest, dest_rows in grouped:
        aggregate = state.pending_by_dest.setdefault(dest, ReceiverStepAggregate())
        aggregate.received_count += len(dest_rows)
        aggregate.received_amount_sum += float(dest_rows["amount"].sum())
        aggregate.unique_origins.update(dest_rows["nameOrig"].astype(str))


def commit_pending_sender_history(state: SenderHistoryState) -> None:
    if state.pending_step is None:
        return

    origins = list(state.pending_by_origin)
    for origin, aggregate in state.pending_by_origin.items():
        state.by_origin[origin].append((state.pending_step, aggregate))

    state.committed_steps.append((state.pending_step, origins))
    state.pending_step = None
    state.pending_by_origin = {}


def commit_pending_receiver_history(state: ReceiverHistoryState) -> None:
    if state.pending_step is None:
        return

    dests = list(state.pending_by_dest)
    for dest, aggregate in state.pending_by_dest.items():
        state.by_dest[dest].append((state.pending_step, aggregate))

    state.committed_steps.append((state.pending_step, dests))
    state.pending_step = None
    state.pending_by_dest = {}


def prune_sender_history(current_step: int, state: SenderHistoryState) -> None:
    oldest_step_to_keep = current_step - MAX_HISTORY_WINDOW

    while (
        state.committed_steps
        and state.committed_steps[0][0] < oldest_step_to_keep
    ):
        old_step, origins = state.committed_steps.popleft()
        for origin in origins:
            origin_history = state.by_origin.get(origin)
            if not origin_history:
                continue

            if origin_history[0][0] == old_step:
                origin_history.popleft()
            else:
                state.by_origin[origin] = deque(
                    item for item in origin_history if item[0] != old_step
                )
                origin_history = state.by_origin[origin]

            if not origin_history:
                del state.by_origin[origin]


def prune_receiver_history(current_step: int, state: ReceiverHistoryState) -> None:
    oldest_step_to_keep = current_step - MAX_HISTORY_WINDOW

    while (
        state.committed_steps
        and state.committed_steps[0][0] < oldest_step_to_keep
    ):
        old_step, dests = state.committed_steps.popleft()
        for dest in dests:
            dest_history = state.by_dest.get(dest)
            if not dest_history:
                continue

            if dest_history[0][0] == old_step:
                dest_history.popleft()
            else:
                state.by_dest[dest] = deque(
                    item for item in dest_history if item[0] != old_step
                )
                dest_history = state.by_dest[dest]

            if not dest_history:
                del state.by_dest[dest]


def commit_pending_history(state: FeatureHistoryState) -> None:
    commit_pending_sender_history(state.sender)
    commit_pending_receiver_history(state.receiver)


def prune_history(current_step: int, state: FeatureHistoryState) -> None:
    prune_sender_history(current_step, state.sender)
    prune_receiver_history(current_step, state.receiver)


def add_history_features(
    df: pd.DataFrame,
    current_step: int,
    state: FeatureHistoryState,
) -> pd.DataFrame:
    enriched = add_sender_history_features(df, current_step, state.sender)
    return add_receiver_history_features(enriched, current_step, state.receiver)


def update_pending_history(
    df: pd.DataFrame,
    current_step: int,
    state: FeatureHistoryState,
) -> None:
    update_pending_sender_history(df, current_step, state.sender)
    update_pending_receiver_history(df, current_step, state.receiver)


def count_csv_data_rows(input_path: Path) -> int:
    newline_count = 0
    last_byte = b""
    has_content = False

    with input_path.open("rb") as file:
        while True:
            block = file.read(1024 * 1024)
            if not block:
                break
            has_content = True
            newline_count += block.count(b"\n")
            last_byte = block[-1:]

    if not has_content:
        return 0

    total_lines = newline_count + (1 if last_byte != b"\n" else 0)
    return max(total_lines - 1, 0)


def normalize_row_range(
    start_row: int,
    end_row: int | None,
    total_rows: int,
) -> tuple[int, int]:
    if start_row < 1:
        raise ValueError("start_row must be greater than or equal to 1")
    if end_row is not None and end_row < 1:
        raise ValueError("end_row must be greater than or equal to 1")
    if end_row is not None and end_row < start_row:
        raise ValueError("end_row must be greater than or equal to start_row")
    if start_row > total_rows:
        raise ValueError(
            f"start_row {start_row:,} is outside the input row count {total_rows:,}"
        )

    selected_start_row = start_row - 1
    selected_end_row = total_rows if end_row is None else min(end_row, total_rows)
    return selected_start_row, selected_end_row


def enrich_transactions(df: pd.DataFrame) -> pd.DataFrame:
    """Return an enriched DataFrame for in-memory callers."""
    validate_required_columns(df)

    state = FeatureHistoryState()
    enriched_parts: list[pd.DataFrame] = []
    previous_step: int | None = None

    for current_step, step_rows, _, _ in iter_contiguous_step_groups(df):
        if previous_step is not None and current_step < previous_step:
            raise ValueError("Input rows must be sorted by non-decreasing step")
        if previous_step is not None and current_step != previous_step:
            commit_pending_history(state)
            prune_history(current_step, state)

        enriched_parts.append(add_history_features(step_rows, current_step, state))
        update_pending_history(step_rows, current_step, state)
        previous_step = current_step

    if not enriched_parts:
        return add_row_features(df)

    return pd.concat(enriched_parts).loc[df.index]


def enrich_csv(
    input_csv_file: str | Path,
    output_csv_file: str | Path,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    show_progress: bool = True,
    start_row: int = 1,
    end_row: int | None = None,
) -> None:
    input_path = Path(input_csv_file)
    output_path = Path(output_csv_file)

    if not input_path.exists():
        raise FileNotFoundError(f"Input CSV does not exist: {input_path}")
    if chunk_size <= 0:
        raise ValueError("chunk_size must be greater than 0")
    if input_path.resolve() == output_path.resolve():
        raise ValueError("output_csv_file must be different from input_csv_file")

    output_path.parent.mkdir(parents=True, exist_ok=True)

    first_chunk = True
    state = FeatureHistoryState()
    previous_step: int | None = None
    total_rows = count_csv_data_rows(input_path)
    selected_start_row, selected_end_row = normalize_row_range(
        start_row, end_row, total_rows
    )
    selected_row_count = selected_end_row - selected_start_row
    rows_seen = 0

    with ProgressBar(selected_row_count, enabled=show_progress) as progress:
        for chunk in pd.read_csv(input_path, chunksize=chunk_size):
            validate_required_columns(chunk)
            chunk_start_row = rows_seen
            rows_seen += len(chunk)

            for (
                current_step,
                step_rows,
                step_start_offset,
                step_end_offset,
            ) in iter_contiguous_step_groups(chunk):
                step_start_row = chunk_start_row + step_start_offset
                step_end_row = chunk_start_row + step_end_offset

                if step_start_row >= selected_end_row:
                    return

                if previous_step is not None and current_step < previous_step:
                    raise ValueError("Input rows must be sorted by non-decreasing step")
                if previous_step is not None and current_step != previous_step:
                    commit_pending_history(state)
                    prune_history(current_step, state)

                output_start_row = max(step_start_row, selected_start_row)
                output_end_row = min(step_end_row, selected_end_row)

                if output_start_row < output_end_row:
                    output_row_count = output_end_row - output_start_row
                    selected_raw_rows = step_rows.iloc[
                        output_start_row - step_start_row : output_end_row
                        - step_start_row
                    ]
                    selected_step_rows = add_history_features(
                        selected_raw_rows, current_step, state
                    )
                    selected_step_rows.to_csv(
                        output_path,
                        mode="w" if first_chunk else "a",
                        header=first_chunk,
                        index=False,
                    )
                    first_chunk = False
                    progress.update(output_row_count)

                update_pending_history(step_rows, current_step, state)
                previous_step = current_step


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Append fraud-detection training features to a transaction CSV."
    )
    parser.add_argument("input_csv_file", help="Path to the original transaction CSV.")
    parser.add_argument("output_csv_file", help="Path to write the enriched CSV.")
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=DEFAULT_CHUNK_SIZE,
        help=f"Rows to process at a time. Default: {DEFAULT_CHUNK_SIZE}.",
    )
    parser.add_argument(
        "--no-progress",
        action="store_false",
        dest="show_progress",
        help="Disable the progress bar.",
    )
    parser.add_argument(
        "--start-row",
        type=int,
        default=1,
        help="Data row number to start writing, inclusive. Header is not counted.",
    )
    parser.add_argument(
        "--end-row",
        type=int,
        default=None,
        help="Data row number to stop writing, inclusive. Header is not counted.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    enrich_csv(
        args.input_csv_file,
        args.output_csv_file,
        args.chunk_size,
        args.show_progress,
        args.start_row,
        args.end_row,
    )


if __name__ == "__main__":
    main()

'''
cd Main-Pipeline/tools/train-model-ML/
source .venv/bin/activate
start_row="5000001"
end_row="7000000"
input_file="/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/input/raw-data/paysim1/PS_20174392719_1491204439457_log.csv"
output_file="/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/train-model-ML/paysim1/PS_20174392719_1491204439457_log_${start_row}_${end_row}.csv"
python enrich_for_training_ml.py "${input_file}" "${output_file}" --chunk-size 50000 --start-row ${start_row} --end-row ${end_row}

'''
