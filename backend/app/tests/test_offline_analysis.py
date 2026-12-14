from __future__ import annotations

import json
import tarfile
import tempfile
import unittest
from pathlib import Path

from analyze_sensing_results import analyze, open_result
from run_10min_test import snapshot_key, summarize


def _snapshot(snapshot_id: str, snapshot_time: str, utilization: float) -> dict:
    return {
        "snapshot_id": snapshot_id,
        "snapshot_time": snapshot_time,
        "resource_state": {
            "payload": {
                "nodes": [
                    {
                        "node_id": "N-C01-0001",
                        "node_status": "Ready",
                        "cpu": {"cpu_utilization": 25.0},
                        "memory": {"memory_available_gb": 128.0},
                        "accelerator": {
                            "accelerator_utilization": utilization,
                            "devices": [
                                {
                                    "device_id": "D-0",
                                    "source_device_id": "0",
                                    "physical_card_id": "0",
                                    "die_index_on_card": 0,
                                    "utilization": utilization,
                                    "memory_used_gb": 8.0,
                                    "power_w": 100.0,
                                }
                            ],
                        },
                        "network": {},
                        "dynamic_state": {},
                        "energy_state": {},
                        "reliability_state": {},
                    }
                ]
            }
        },
    }


class OfflineAnalysisTests(unittest.TestCase):
    def test_snapshot_key_uses_id_and_high_precision_time(self):
        first = {"snapshot_id": "RS-1", "snapshot_time": "2026-07-21T00:00:00.100Z"}
        second = {"snapshot_id": "RS-1", "snapshot_time": "2026-07-21T00:00:00.900Z"}

        self.assertNotEqual(snapshot_key(first), snapshot_key(second))

    def test_analysis_generates_per_request_csv_and_self_contained_html(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "resource-test"
            snapshots = root / "snapshots"
            output = Path(temp) / "analysis"
            snapshots.mkdir(parents=True)
            records = [
                {
                    "sequence": 1,
                    "requested_at": "2026-07-21T00:00:01Z",
                    "elapsed_seconds": 1.0,
                    "request_duration_seconds": 0.01,
                    "http_status": 200,
                    "snapshot_id": "RS-1",
                    "snapshot_time": "2026-07-21T00:00:00Z",
                    "snapshot_age_seconds": 1.0,
                    "is_new_snapshot": True,
                    "collection_mode": "full",
                },
                {
                    "sequence": 2,
                    "requested_at": "2026-07-21T00:00:02Z",
                    "elapsed_seconds": 2.0,
                    "request_duration_seconds": 0.02,
                    "http_status": 200,
                    "snapshot_id": "RS-1",
                    "snapshot_time": "2026-07-21T00:00:00Z",
                    "snapshot_age_seconds": 2.0,
                    "is_new_snapshot": False,
                    "collection_mode": "full",
                },
                {
                    "sequence": 3,
                    "requested_at": "2026-07-21T00:00:03Z",
                    "elapsed_seconds": 3.0,
                    "request_duration_seconds": 0.03,
                    "http_status": 200,
                    "snapshot_id": "RS-2",
                    "snapshot_time": "2026-07-21T00:00:02Z",
                    "snapshot_age_seconds": 1.0,
                    "is_new_snapshot": True,
                    "collection_mode": "selective",
                },
            ]
            (root / "requests.jsonl").write_text(
                "".join(json.dumps(item) + "\n" for item in records),
                encoding="utf-8",
            )
            (snapshots / "snapshot-0001.json").write_text(
                json.dumps(_snapshot("RS-1", "2026-07-21T00:00:00Z", 10.0)),
                encoding="utf-8",
            )
            (snapshots / "snapshot-0002.json").write_text(
                json.dumps(_snapshot("RS-2", "2026-07-21T00:00:02Z", 20.0)),
                encoding="utf-8",
            )

            summary = analyze(root, output)

            self.assertEqual(summary["request_count"], 3)
            self.assertEqual(summary["unique_snapshot_count"], 2)
            self.assertEqual(summary["duplicate_successful_response_count"], 1)
            self.assertEqual(summary["request_duration_ms"]["p50"], 20.0)
            request_csv = (output / "request_metrics.csv").read_text(encoding="utf-8-sig")
            self.assertIn("request_duration_seconds", request_csv)
            report = (output / "report.html").read_text(encoding="utf-8")
            self.assertIn("每次API请求明细", report)
            self.assertIn("RS-1", report)
            self.assertNotIn("https://", report)

    def test_collector_summary_counts_only_unique_snapshots(self):
        records = [
            {
                "http_status": 200,
                "request_duration_seconds": 0.01,
                "snapshot_id": "RS-1",
                "snapshot_time": "2026-07-21T00:00:00Z",
                "is_new_snapshot": True,
                "collection_mode": "full",
                "network_probe_last_started_at": None,
                "network_probe_last_completed_at": None,
                "last_refresh_duration_seconds": 0.4,
                "last_error": None,
                "error": None,
            },
            {
                "http_status": 200,
                "request_duration_seconds": 0.02,
                "snapshot_id": "RS-1",
                "snapshot_time": "2026-07-21T00:00:00Z",
                "is_new_snapshot": False,
                "collection_mode": "full",
                "network_probe_last_started_at": None,
                "network_probe_last_completed_at": None,
                "last_refresh_duration_seconds": 0.4,
                "last_error": None,
                "error": None,
            },
        ]

        summary = summarize(records, "start", "finish")

        self.assertEqual(summary["successful_request_count"], 2)
        self.assertEqual(summary["unique_snapshot_count"], 1)
        self.assertEqual(summary["duplicate_successful_response_count"], 1)

    def test_tar_archive_can_be_opened_for_local_analysis(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            root = base / "resource-test-example"
            (root / "snapshots").mkdir(parents=True)
            (root / "requests.jsonl").write_text("", encoding="utf-8")
            archive_path = base / "resource-test-example.tar.gz"
            with tarfile.open(archive_path, "w:gz") as archive:
                archive.add(root, arcname=root.name)

            with open_result(archive_path) as extracted:
                self.assertEqual(extracted.name, root.name)
                self.assertTrue((extracted / "requests.jsonl").is_file())


if __name__ == "__main__":
    unittest.main()
