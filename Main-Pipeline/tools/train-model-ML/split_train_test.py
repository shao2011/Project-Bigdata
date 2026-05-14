from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

try:
    from tqdm import tqdm
except ImportError:  # pragma: no cover - fallback for environments without tqdm
    tqdm = None


DEFAULT_CHUNK_SIZE = 500_000
DEFAULT_TRAIN_RATIO = 0.70
DEFAULT_DEV_RATIO = 0.15
DEFAULT_RANDOM_SEED = 42


def progress(iterable, **kwargs):
    if tqdm is None:
        return iterable
    return tqdm(iterable, **kwargs)


def validate_args(
    fraud_ratio: float,
    train_ratio: float,
    dev_ratio: float,
    chunk_size: int,
) -> None:
    if not 0 < fraud_ratio < 1:
        raise ValueError("fraud_ratio must be greater than 0 and less than 1")
    if not 0 < train_ratio < 1:
        raise ValueError("train_ratio must be greater than 0 and less than 1")
    if not 0 <= dev_ratio < 1:
        raise ValueError("dev_ratio must be greater than or equal to 0 and less than 1")
    if train_ratio + dev_ratio >= 1:
        raise ValueError("train_ratio + dev_ratio must be less than 1")
    if chunk_size <= 0:
        raise ValueError("chunk_size must be greater than 0")


def count_labels(
    input_path: Path,
    label_col: str,
    chunk_size: int,
) -> tuple[int, int]:
    fraud_count = 0
    nonfraud_count = 0

    reader = pd.read_csv(input_path, usecols=[label_col], chunksize=chunk_size)
    for chunk in progress(reader, desc="Counting labels", unit="chunks"):
        fraud_mask = chunk[label_col].eq(1)
        fraud_count += int(fraud_mask.sum())
        nonfraud_count += int((~fraud_mask).sum())

    return fraud_count, nonfraud_count


def choose_nonfraud_positions(
    fraud_count: int,
    nonfraud_count: int,
    fraud_ratio: float,
    random_seed: int,
) -> np.ndarray:
    target_nonfraud_count = int(round(fraud_count / fraud_ratio - fraud_count))

    if fraud_count == 0:
        raise ValueError("No fraud rows found; cannot build a stratified fraud dataset")
    if target_nonfraud_count <= 0:
        raise ValueError(
            "Requested fraud_ratio leaves no non-fraud rows to sample. "
            "Use a smaller fraud_ratio."
        )
    if target_nonfraud_count > nonfraud_count:
        raise ValueError(
            "Requested fraud_ratio needs "
            f"{target_nonfraud_count:,} non-fraud rows, but only "
            f"{nonfraud_count:,} are available."
        )

    rng = np.random.default_rng(random_seed)
    return np.sort(
        rng.choice(nonfraud_count, size=target_nonfraud_count, replace=False)
    )


def collect_model_rows(
    input_path: Path,
    label_col: str,
    selected_nonfraud_positions: np.ndarray,
    chunk_size: int,
) -> pd.DataFrame:
    selected_parts: list[pd.DataFrame] = []
    seen_nonfraud = 0

    reader = pd.read_csv(input_path, chunksize=chunk_size)
    for chunk in progress(reader, desc="Collecting rows", unit="chunks"):
        fraud_rows = chunk[chunk[label_col].eq(1)]
        if not fraud_rows.empty:
            selected_parts.append(fraud_rows)

        nonfraud_rows = chunk[chunk[label_col].eq(0)]
        chunk_nonfraud_count = len(nonfraud_rows)
        if chunk_nonfraud_count:
            chunk_start = seen_nonfraud
            chunk_end = seen_nonfraud + chunk_nonfraud_count

            left = np.searchsorted(
                selected_nonfraud_positions, chunk_start, side="left"
            )
            right = np.searchsorted(
                selected_nonfraud_positions, chunk_end, side="left"
            )
            if right > left:
                local_positions = (
                    selected_nonfraud_positions[left:right] - chunk_start
                )
                selected_parts.append(nonfraud_rows.iloc[local_positions])

            seen_nonfraud = chunk_end

    if not selected_parts:
        raise ValueError("No rows were selected for the ML dataset")

    return pd.concat(selected_parts, ignore_index=True)


def split_one_label(
    label_df: pd.DataFrame,
    train_ratio: float,
    dev_ratio: float,
    rng: np.random.Generator,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    shuffled_indices = rng.permutation(label_df.index.to_numpy())
    row_count = len(shuffled_indices)

    train_count = int(round(row_count * train_ratio))
    dev_count = int(round(row_count * dev_ratio))
    if train_count + dev_count > row_count:
        dev_count = row_count - train_count

    train_indices = shuffled_indices[:train_count]
    dev_indices = shuffled_indices[train_count : train_count + dev_count]
    test_indices = shuffled_indices[train_count + dev_count :]

    return (
        label_df.loc[train_indices],
        label_df.loc[dev_indices],
        label_df.loc[test_indices],
    )


def shuffle_df(df: pd.DataFrame, rng: np.random.Generator) -> pd.DataFrame:
    shuffled_indices = rng.permutation(df.index.to_numpy())
    return df.loc[shuffled_indices].reset_index(drop=True)


def stratified_split(
    dataset: pd.DataFrame,
    label_col: str,
    train_ratio: float,
    dev_ratio: float,
    random_seed: int,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    rng = np.random.default_rng(random_seed)
    train_parts: list[pd.DataFrame] = []
    dev_parts: list[pd.DataFrame] = []
    test_parts: list[pd.DataFrame] = []

    for label_value in (0, 1):
        label_df = dataset[dataset[label_col].eq(label_value)]
        if label_df.empty:
            raise ValueError(f"No rows found for {label_col}={label_value}")

        train_df, dev_df, test_df = split_one_label(
            label_df, train_ratio, dev_ratio, rng
        )
        train_parts.append(train_df)
        dev_parts.append(dev_df)
        test_parts.append(test_df)

    return (
        shuffle_df(pd.concat(train_parts), rng),
        shuffle_df(pd.concat(dev_parts), rng),
        shuffle_df(pd.concat(test_parts), rng),
    )


def write_split_outputs(
    train_df: pd.DataFrame,
    dev_df: pd.DataFrame,
    test_df: pd.DataFrame,
    output_dir: Path,
    output_prefix: str,
) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)

    train_df.to_csv(output_dir / f"{output_prefix}train.csv", index=False)
    dev_df.to_csv(output_dir / f"{output_prefix}dev.csv", index=False)
    test_df.to_csv(output_dir / f"{output_prefix}test.csv", index=False)


def print_summary(
    fraud_count: int,
    nonfraud_count: int,
    selected_dataset: pd.DataFrame,
    train_df: pd.DataFrame,
    dev_df: pd.DataFrame,
    test_df: pd.DataFrame,
    label_col: str,
) -> None:
    print(f"Input fraud rows: {fraud_count:,}")
    print(f"Input non-fraud rows: {nonfraud_count:,}")
    print(f"Selected ML rows: {len(selected_dataset):,}")
    print(
        "Selected ML fraud rows: "
        f"{int(selected_dataset[label_col].eq(1).sum()):,}"
    )
    print(
        "Selected ML non-fraud rows: "
        f"{int(selected_dataset[label_col].eq(0).sum()):,}"
    )

    for name, split_df in (
        ("train", train_df),
        ("dev", dev_df),
        ("test", test_df),
    ):
        fraud_rows = int(split_df[label_col].eq(1).sum())
        nonfraud_rows = int(split_df[label_col].eq(0).sum())
        print(
            f"{name}: rows={len(split_df):,}, "
            f"fraud={fraud_rows:,}, non_fraud={nonfraud_rows:,}"
        )


def split_train_dev_test(
    input_csv_file: str | Path,
    output_dir: str | Path,
    fraud_ratio: float,
    train_ratio: float = DEFAULT_TRAIN_RATIO,
    dev_ratio: float = DEFAULT_DEV_RATIO,
    label_col: str = "isFraud",
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    random_seed: int = DEFAULT_RANDOM_SEED,
    output_prefix: str = "",
) -> None:
    validate_args(fraud_ratio, train_ratio, dev_ratio, chunk_size)

    input_path = Path(input_csv_file)
    output_path = Path(output_dir)
    if not input_path.exists():
        raise FileNotFoundError(f"Input CSV does not exist: {input_path}")

    fraud_count, nonfraud_count = count_labels(input_path, label_col, chunk_size)
    selected_nonfraud_positions = choose_nonfraud_positions(
        fraud_count, nonfraud_count, fraud_ratio, random_seed
    )
    selected_dataset = collect_model_rows(
        input_path,
        label_col,
        selected_nonfraud_positions,
        chunk_size,
    )

    train_df, dev_df, test_df = stratified_split(
        selected_dataset,
        label_col,
        train_ratio,
        dev_ratio,
        random_seed,
    )
    write_split_outputs(train_df, dev_df, test_df, output_path, output_prefix)
    print_summary(
        fraud_count,
        nonfraud_count,
        selected_dataset,
        train_df,
        dev_df,
        test_df,
        label_col,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Build a fraud-balanced ML dataset and split it into "
            "stratified train/dev/test CSV files."
        )
    )
    parser.add_argument("input_csv_file", help="Path to the source CSV.")
    parser.add_argument("output_dir", help="Directory to write train/dev/test CSVs.")
    parser.add_argument(
        "--fraud-ratio",
        type=float,
        required=True,
        help="Target fraud ratio in the selected ML dataset, e.g. 0.1.",
    )
    parser.add_argument(
        "--train-ratio",
        type=float,
        default=DEFAULT_TRAIN_RATIO,
        help=f"Per-class ratio for the train split. Default: {DEFAULT_TRAIN_RATIO}.",
    )
    parser.add_argument(
        "--dev-ratio",
        type=float,
        default=DEFAULT_DEV_RATIO,
        help=f"Per-class ratio for the dev split. Default: {DEFAULT_DEV_RATIO}.",
    )
    parser.add_argument(
        "--label-col",
        default="isFraud",
        help="Fraud label column name. Default: isFraud.",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=DEFAULT_CHUNK_SIZE,
        help=f"Rows to process at a time. Default: {DEFAULT_CHUNK_SIZE}.",
    )
    parser.add_argument(
        "--random-seed",
        type=int,
        default=DEFAULT_RANDOM_SEED,
        help=f"Random seed for sampling and splitting. Default: {DEFAULT_RANDOM_SEED}.",
    )
    parser.add_argument(
        "--output-prefix",
        default="",
        help="Optional filename prefix for train.csv, dev.csv, and test.csv.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    split_train_dev_test(
        args.input_csv_file,
        args.output_dir,
        args.fraud_ratio,
        args.train_ratio,
        args.dev_ratio,
        args.label_col,
        args.chunk_size,
        args.random_seed,
        args.output_prefix,
    )


if __name__ == "__main__":
    main()

'''
input_csv_file="/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/train-model-ML/paysim1/PS_20174392719_1491204439457_log.csv"
output_dir="/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/train-model-ML/paysim1/ml-dataset"

fraud_ratio=0.25 # để chọn số lượng data cho vào train-dev-test sets.
train_ratio=0.8
dev_ratio=0.1

python split_train_test.py "${input_csv_file}" "${output_dir}" \
  --fraud-ratio $fraud_ratio \
  --train-ratio $train_ratio \
  --dev-ratio $dev_ratio \
  --random-seed 42

'''