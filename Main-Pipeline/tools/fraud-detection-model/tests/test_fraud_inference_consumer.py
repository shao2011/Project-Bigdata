from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[4]
SRC = ROOT / "Main-Pipeline" / "tools" / "fraud-detection-model" / "src"
MODEL_PATH = (
    ROOT
    / "Main-Pipeline"
    / "data_and_output"
    / "train-model-ML"
    / "output-dir"
    / "svm-rbf"
    / "model.onnx"
)
sys.path.insert(0, str(SRC))

from fraud_inference_consumer import add_prediction  # noqa: E402


def valid_payload() -> dict[str, object]:
    payload: dict[str, object] = {
        "step": "1",
        "type": "TRANSFER",
        "amount": "1000.0",
        "nameOrig": "C123",
        "oldbalanceOrg": "1000.0",
        "newbalanceOrig": "0.0",
        "nameDest": "C456",
        "oldbalanceDest": "0.0",
        "newbalanceDest": "1000.0",
        "isFraud": "0",
        "isFlaggedFraud": "0",
        "txn_id": "test-txn",
        "txn_direction": "CC",
    }

    numeric_defaults = {
        "amount": 1000.0,
        "is_debit": 0,
        "is_cashin": 0,
        "is_cashout": 0,
        "is_transfer": 1,
        "is_payment": 0,
        "hour": 0,
        "day": 1,
        "is_night": 1,
        "orig_is_customer": 1,
        "dest_is_customer": 1,
        "dest_is_merchant": 0,
        "orig_txn_count_1h": 0,
        "orig_amount_sum_1h": 0.0,
        "orig_unique_dests_1h": 0,
        "orig_transfer_count_1h": 0,
        "orig_cashout_count_1h": 0,
        "orig_txn_count_6h": 0,
        "orig_amount_sum_6h": 0.0,
        "orig_unique_dests_6h": 0,
        "orig_transfer_count_6h": 0,
        "orig_cashout_count_6h": 0,
        "orig_txn_count_24h": 0,
        "orig_amount_sum_24h": 0.0,
        "orig_unique_dests_24h": 0,
        "orig_transfer_count_24h": 0,
        "orig_cashout_count_24h": 0,
        "dest_received_count_1h": 0,
        "dest_received_amount_sum_1h": 0.0,
        "dest_unique_origins_1h": 0,
        "dest_received_count_6h": 0,
        "dest_received_amount_sum_6h": 0.0,
        "dest_unique_origins_6h": 0,
        "dest_received_count_24h": 0,
        "dest_received_amount_sum_24h": 0.0,
        "dest_unique_origins_24h": 0,
    }
    payload.update(numeric_defaults)
    return payload


class FraudInferenceConsumerTests(unittest.TestCase):
    def test_valid_payload_adds_prediction_only(self) -> None:
        payload = valid_payload()

        result = json.loads(add_prediction(json.dumps(payload), str(MODEL_PATH)))

        self.assertEqual(set(result), set(payload) | {"pred_fraud"})
        self.assertIn(result["pred_fraud"], [0, 1])

    def test_missing_feature_preserves_payload_with_null_prediction(self) -> None:
        payload = valid_payload()
        del payload["orig_txn_count_1h"]

        result = json.loads(add_prediction(json.dumps(payload), str(MODEL_PATH)))

        self.assertEqual(result["txn_id"], "test-txn")
        self.assertIsNone(result["pred_fraud"])

    def test_malformed_json_returns_raw_value_with_null_prediction(self) -> None:
        result = json.loads(add_prediction("{bad-json", str(MODEL_PATH)))

        self.assertEqual(result, {"raw_value": "{bad-json", "pred_fraud": None})


if __name__ == "__main__":
    unittest.main()
