from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.metrics import (
    confusion_matrix,
    f1_score,
    fbeta_score,
    precision_score,
    recall_score,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.svm import SVC
from skl2onnx import convert_sklearn
from skl2onnx.common.data_types import FloatTensorType, StringTensorType


LABEL_COLUMN = "isFraud"

CATEGORICAL_FEATURE_COLUMNS = ["txn_direction"]
NUMERIC_FEATURE_COLUMNS = [
    "amount",

    "is_debit",
    "is_cashin",
    "is_cashout",
    "is_transfer",
    "is_payment",
    "hour",
    "day",
    "is_night",
    "orig_is_customer",
    "dest_is_customer",
    "dest_is_merchant",

    "orig_txn_count_1h",
    "orig_amount_sum_1h",
    "orig_unique_dests_1h",
    "orig_transfer_count_1h",
    "orig_cashout_count_1h",
    "orig_txn_count_6h",
    "orig_amount_sum_6h",
    "orig_unique_dests_6h",
    "orig_transfer_count_6h",
    "orig_cashout_count_6h",
    "orig_txn_count_24h",
    "orig_amount_sum_24h",
    "orig_unique_dests_24h",
    "orig_transfer_count_24h",
    "orig_cashout_count_24h",

    "dest_received_count_1h",
    "dest_received_amount_sum_1h",
    "dest_unique_origins_1h",
    "dest_received_count_6h",
    "dest_received_amount_sum_6h",
    "dest_unique_origins_6h",
    "dest_received_count_24h",
    "dest_received_amount_sum_24h",
    "dest_unique_origins_24h",
]

FEATURE_COLUMNS = NUMERIC_FEATURE_COLUMNS + CATEGORICAL_FEATURE_COLUMNS


def existing_file(value: str) -> Path:
    path = Path(value)
    if not path.is_file():
        raise argparse.ArgumentTypeError(f"file does not exist: {path}")
    return path


def parse_gamma(value: str) -> str | float:
    if value in {"scale", "auto"}:
        return value

    try:
        gamma = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "gamma must be 'scale', 'auto', or a floating point value"
        ) from exc

    if gamma <= 0:
        raise argparse.ArgumentTypeError("numeric gamma must be greater than 0")
    return gamma


def parse_class_weight(value: str) -> str | dict[int, float] | None:
    normalized = value.strip().lower()
    if normalized in {"none", "null", ""}:
        return None
    if normalized == "balanced":
        return "balanced"

    try:
        raw_weights = json.loads(value)
    except json.JSONDecodeError as exc:
        raise argparse.ArgumentTypeError(
            "class weight must be 'none', 'balanced', or a JSON object "
            'like \'{"0": 1.0, "1": 5.0}\''
        ) from exc

    if not isinstance(raw_weights, dict):
        raise argparse.ArgumentTypeError("class weight JSON must be an object")

    parsed_weights: dict[int, float] = {}
    for label, weight in raw_weights.items():
        try:
            parsed_label = int(label)
            parsed_weight = float(weight)
        except (TypeError, ValueError) as exc:
            raise argparse.ArgumentTypeError(
                "class weight JSON keys must be labels and values must be numbers"
            ) from exc

        if parsed_label not in {0, 1}:
            raise argparse.ArgumentTypeError("class weight labels must be 0 or 1")
        if parsed_weight <= 0:
            raise argparse.ArgumentTypeError("class weight values must be positive")

        parsed_weights[parsed_label] = parsed_weight

    return parsed_weights


def validate_svc_args(args: argparse.Namespace) -> None:
    if args.c <= 0:
        raise ValueError("--c must be greater than 0")
    if args.degree < 0:
        raise ValueError("--degree must be greater than or equal to 0")
    if args.tol <= 0:
        raise ValueError("--tol must be greater than 0")
    if args.max_iter == 0 or args.max_iter < -1:
        raise ValueError("--max_iter must be -1 or a positive integer")
    if args.cache_size <= 0:
        raise ValueError("--cache_size must be greater than 0")


def load_and_validate_dataset(path: Path, split_name: str) -> pd.DataFrame:
    df = pd.read_csv(path)
    validate_required_columns(df, path, split_name)
    validate_labels(df, path, split_name)
    normalize_numeric_features(df, path, split_name)
    normalize_categorical_features(df, path, split_name)
    return df


def validate_required_columns(df: pd.DataFrame, path: Path, split_name: str) -> None:
    required_columns = set(FEATURE_COLUMNS + [LABEL_COLUMN])
    missing_columns = sorted(required_columns.difference(df.columns))
    if missing_columns:
        missing = ", ".join(missing_columns)
        raise ValueError(f"{split_name} CSV is missing required columns: {missing}")

    if df.empty:
        raise ValueError(f"{split_name} CSV has no rows: {path}")


def validate_labels(df: pd.DataFrame, path: Path, split_name: str) -> None:
    labels = pd.to_numeric(df[LABEL_COLUMN], errors="coerce")
    if labels.isna().any():
        raise ValueError(f"{split_name} CSV has non-numeric labels in {path}")

    if not labels.isin({0, 1}).all():
        raise ValueError(
            f"{split_name} CSV label column {LABEL_COLUMN!r} must contain only 0 or 1"
        )

    df[LABEL_COLUMN] = labels.astype(int)


def normalize_numeric_features(df: pd.DataFrame, path: Path, split_name: str) -> None:
    for column in NUMERIC_FEATURE_COLUMNS:
        values = pd.to_numeric(df[column], errors="coerce")
        if values.isna().any():
            raise ValueError(
                f"{split_name} CSV has missing or non-numeric values in "
                f"feature {column!r}: {path}"
            )
        df[column] = values.astype("float32")


def normalize_categorical_features(
    df: pd.DataFrame, path: Path, split_name: str
) -> None:
    for column in CATEGORICAL_FEATURE_COLUMNS:
        if df[column].isna().any():
            raise ValueError(
                f"{split_name} CSV has missing values in categorical feature "
                f"{column!r}: {path}"
            )
        df[column] = df[column].astype(str)


def split_features_and_label(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series]:
    return df[FEATURE_COLUMNS], df[LABEL_COLUMN]


def build_model(args: argparse.Namespace) -> Pipeline:
    preprocessor = ColumnTransformer(
        transformers=[
            ("numeric", StandardScaler(), NUMERIC_FEATURE_COLUMNS),
            (
                "categorical",
                OneHotEncoder(handle_unknown="ignore"),
                CATEGORICAL_FEATURE_COLUMNS,
            ),
        ]
    )

    classifier = SVC(
        C=args.c,
        kernel=args.kernel,
        degree=args.degree,
        gamma=args.gamma,
        coef0=args.coef0,
        shrinking=args.shrinking,
        tol=args.tol,
        cache_size=args.cache_size,
        class_weight=args.class_weight,
        max_iter=args.max_iter,
        random_state=args.random_state,
    )

    return Pipeline(
        steps=[
            ("preprocessor", preprocessor),
            ("classifier", classifier),
        ]
    )


def evaluate_model(model: Pipeline, df: pd.DataFrame) -> dict[str, Any]:
    features, labels = split_features_and_label(df)
    predictions = model.predict(features)
    tn, fp, fn, tp = confusion_matrix(labels, predictions, labels=[0, 1]).ravel()

    return {
        "row_count": int(len(df)),
        "precision": float(
            precision_score(labels, predictions, zero_division=0)
        ),
        "recall": float(recall_score(labels, predictions, zero_division=0)),
        "f1_score": float(f1_score(labels, predictions, zero_division=0)),
        "f2_score": float(
            fbeta_score(labels, predictions, beta=2, zero_division=0)
        ),
        "confusion_matrix": {
            "true_negative": int(tn),
            "false_positive": int(fp),
            "false_negative": int(fn),
            "true_positive": int(tp),
        },
    }


def onnx_initial_types() -> list[tuple[str, FloatTensorType | StringTensorType]]:
    initial_types: list[tuple[str, FloatTensorType | StringTensorType]] = []
    for column in NUMERIC_FEATURE_COLUMNS:
        initial_types.append((column, FloatTensorType([None, 1])))
    for column in CATEGORICAL_FEATURE_COLUMNS:
        initial_types.append((column, StringTensorType([None, 1])))
    return initial_types


def export_model_to_onnx(model: Pipeline, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    onnx_model = convert_sklearn(
        model,
        initial_types=onnx_initial_types(),
        target_opset=12,
    )
    output_path.write_bytes(onnx_model.SerializeToString())


def svc_hyperparams(args: argparse.Namespace) -> dict[str, Any]:
    return {
        "c": args.c,
        "kernel": args.kernel,
        "gamma": args.gamma,
        "degree": args.degree,
        "coef0": args.coef0,
        "tol": args.tol,
        "max_iter": args.max_iter,
        "class_weight": args.class_weight,
        "cache_size": args.cache_size,
        "shrinking": args.shrinking,
        "random_state": args.random_state,
    }


def write_run_summary(
    args: argparse.Namespace,
    dev_metrics: dict[str, Any],
    test_metrics: dict[str, Any],
) -> None:
    args.json_output_path.parent.mkdir(parents=True, exist_ok=True)
    summary = {
        "input_paths": {
            "train_csv": str(args.train_csv),
            "dev_csv": str(args.dev_csv),
            "test_csv": str(args.test_csv),
        },
        "onnx_output_path": str(args.onnx_output_path),
        "label_column": LABEL_COLUMN,
        "feature_columns": {
            "numeric": NUMERIC_FEATURE_COLUMNS,
            "categorical": CATEGORICAL_FEATURE_COLUMNS,
            "all": FEATURE_COLUMNS,
        },
        "hyperparams": svc_hyperparams(args),
        "metrics": {
            "dev": dev_metrics,
            "test": test_metrics,
        },
    }
    args.json_output_path.write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Train an SVM fraud classifier from enriched train/dev/test CSV files, "
            "export the fitted pipeline to ONNX, and write a JSON run summary."
        )
    )
    parser.add_argument("--train_csv", type=existing_file, required=True)
    parser.add_argument("--dev_csv", type=existing_file, required=True)
    parser.add_argument("--test_csv", type=existing_file, required=True)
    parser.add_argument("--onnx_output_path", type=Path, required=True)
    parser.add_argument("--json_output_path", type=Path, required=True)

    parser.add_argument("--c", type=float, default=1.0, help="SVC C value.")
    parser.add_argument(
        "--kernel",
        choices=("linear", "poly", "rbf", "sigmoid"),
        default="rbf",
        help="SVC kernel. Default: rbf.",
    )
    parser.add_argument(
        "--gamma",
        type=parse_gamma,
        default="scale",
        help="SVC gamma: scale, auto, or a positive float. Default: scale.",
    )
    parser.add_argument("--degree", type=int, default=3, help="SVC polynomial degree.")
    parser.add_argument("--coef0", type=float, default=0.0, help="SVC coef0 value.")
    parser.add_argument("--tol", type=float, default=1e-3, help="SVC tolerance.")
    parser.add_argument(
        "--max_iter",
        type=int,
        default=-1,
        help="SVC max_iter. Use -1 for no limit.",
    )
    parser.add_argument(
        "--class_weight",
        type=parse_class_weight,
        default=None,
        help=(
            "SVC class_weight: none, balanced, or JSON object like "
            '\'{"0": 1.0, "1": 5.0}\'. Default: none.'
        ),
    )
    parser.add_argument(
        "--cache_size",
        type=float,
        default=200.0,
        help="SVC kernel cache size in MB.",
    )
    shrinking_group = parser.add_mutually_exclusive_group()
    shrinking_group.add_argument(
        "--shrinking",
        action="store_true",
        dest="shrinking",
        default=True,
        help="Enable SVC shrinking heuristic. Default: enabled.",
    )
    shrinking_group.add_argument(
        "--no_shrinking",
        action="store_false",
        dest="shrinking",
        help="Disable SVC shrinking heuristic.",
    )
    parser.add_argument(
        "--random_state",
        type=int,
        default=None,
        help="SVC random_state. Default: None.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    validate_svc_args(args)

    train_df = load_and_validate_dataset(args.train_csv, "train")
    dev_df = load_and_validate_dataset(args.dev_csv, "dev")
    test_df = load_and_validate_dataset(args.test_csv, "test")

    train_features, train_labels = split_features_and_label(train_df)
    model = build_model(args)
    model.fit(train_features, train_labels)

    dev_metrics = evaluate_model(model, dev_df)
    test_metrics = evaluate_model(model, test_df)

    export_model_to_onnx(model, args.onnx_output_path)
    write_run_summary(args, dev_metrics, test_metrics)

    print(f"Saved ONNX model to: {args.onnx_output_path}")
    print(f"Saved run summary to: {args.json_output_path}")
    print(
        "dev: "
        f"precision={dev_metrics['precision']:.6f}, "
        f"recall={dev_metrics['recall']:.6f}, "
        f"f1={dev_metrics['f1_score']:.6f}, "
        f"f2={dev_metrics['f2_score']:.6f}"
    )
    print(
        "test: "
        f"precision={test_metrics['precision']:.6f}, "
        f"recall={test_metrics['recall']:.6f}, "
        f"f1={test_metrics['f1_score']:.6f}, "
        f"f2={test_metrics['f2_score']:.6f}"
    )


if __name__ == "__main__":
    main()

'''
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/train-model-ML
source .venv/bin/activate

train_csv=/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/train-model-ML/paysim1/ml-dataset/dev.csv
dev_csv=/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/train-model-ML/paysim1/ml-dataset/test.csv
test_csv=/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/train-model-ML/paysim1/ml-dataset/train.csv

output_dir="/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/data_and_output/v1/output/train-model-ML/output-dir/svm-rbf"
onnx_output_path="${output_dir}/model.onnx"
json_output_path="${output_dir}/result.json"

mkdir -p $output_dir

python train_svm.py \
--train_csv "${train_csv}" \
--dev_csv "${dev_csv}" \
--test_csv "${test_csv}" \
--onnx_output_path "${onnx_output_path}" \
--json_output_path "${json_output_path}" \
--kernel "rbf"
'''