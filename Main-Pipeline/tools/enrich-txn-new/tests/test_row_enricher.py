from __future__ import annotations

import sys
import unittest
from pathlib import Path


SRC_DIR = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC_DIR))

from row_enricher import build_enriched_row, format_event_time  # noqa: E402


def base_row(**overrides):
    row = {
        "txn_id": "000001",
        "step": "8",
        "type": "CASH_OUT",
        "amount": "9936.1",
        "nameOrig": "C1925409966",
        "oldbalanceOrg": "0.0",
        "newbalanceOrig": "0.0",
        "nameDest": "C861720625",
        "oldbalanceDest": "1204525.11",
        "newbalanceDest": "1752674.41",
        "isFraud": "0",
        "isFlaggedFraud": "0",
        "simu_event_time": "2026-01-01T07:00:00",
        "producer_send_time": "2026-05-14T22:28:00.000113+07:00",
        "raw_value": None,
        "invalid": "11",
        "clean_received_at": "not part of row output",
    }
    row.update(overrides)
    return row


class RowEnricherTest(unittest.TestCase):
    def test_format_event_time_matches_spark_json_shape(self):
        self.assertEqual(
            format_event_time("2026-01-01T07:00:00"),
            "2026-01-01T07:00:00.000Z",
        )

    def test_cashout_customer_pair_features(self):
        enriched = build_enriched_row(base_row())

        self.assertIsNotNone(enriched)
        assert enriched is not None
        self.assertEqual(enriched["event_time"], "2026-01-01T07:00:00.000Z")
        self.assertEqual(enriched["is_cashout"], 1)
        self.assertEqual(enriched["is_transfer"], 0)
        self.assertEqual(enriched["hour"], 7)
        self.assertEqual(enriched["day"], 1)
        self.assertEqual(enriched["is_night"], 0)
        self.assertEqual(enriched["orig_is_customer"], 1)
        self.assertEqual(enriched["dest_is_customer"], 1)
        self.assertEqual(enriched["dest_is_merchant"], 0)
        self.assertEqual(enriched["txn_direction"], "CC")
        self.assertNotIn("clean_received_at", enriched)

    def test_transfer_to_merchant_night_features(self):
        enriched = build_enriched_row(
            base_row(
                step="24",
                type="TRANSFER",
                nameDest="M12345",
                simu_event_time="2026-01-01T23:00:00",
            )
        )

        self.assertIsNotNone(enriched)
        assert enriched is not None
        self.assertEqual(enriched["is_transfer"], 1)
        self.assertEqual(enriched["is_cashout"], 0)
        self.assertEqual(enriched["hour"], 23)
        self.assertEqual(enriched["day"], 1)
        self.assertEqual(enriched["is_night"], 1)
        self.assertEqual(enriched["dest_is_customer"], 0)
        self.assertEqual(enriched["dest_is_merchant"], 1)
        self.assertEqual(enriched["txn_direction"], "CM")

    def test_missing_or_invalid_event_time_is_skipped(self):
        self.assertIsNone(build_enriched_row(base_row(simu_event_time=None)))
        self.assertIsNone(build_enriched_row(base_row(simu_event_time="bad-time")))


if __name__ == "__main__":
    unittest.main()
