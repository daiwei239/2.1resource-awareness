from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import Dict, Optional

from pydantic import ValidationError

from app.services.multi_cluster_config import MultiClusterConfig
from app.services.multi_cluster_snapshot_service import (
    MultiClusterSnapshotService,
)
from app.services.snapshot_service import SnapshotUnavailableError


class FakeSnapshotService:
    def __init__(
        self,
        snapshot: Optional[dict] = None,
        *,
        latest_error: Optional[Exception] = None,
        start_error: Optional[Exception] = None,
    ) -> None:
        self.snapshot = snapshot
        self.latest_error = latest_error
        self.start_error = start_error
        self.started = False
        self.stopped = False

    def start(self) -> None:
        if self.start_error is not None:
            raise self.start_error
        self.started = True

    def stop(self) -> None:
        self.stopped = True

    def latest(self) -> dict:
        if self.latest_error is not None:
            raise self.latest_error
        if self.snapshot is None:
            raise SnapshotUnavailableError("not ready")
        return self.snapshot


class MultiClusterSnapshotServiceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def test_one_cluster_registry_works_and_is_isolated(self) -> None:
        services: Dict[str, FakeSnapshotService] = {
            "C-AI-01": FakeSnapshotService(
                self._snapshot("C-AI-01", age_seconds=0.25)
            )
        }
        manager = self._manager(["C-AI-01"], services)

        manager.start()
        result = manager.latest_all()
        manager.stop()

        self.assertEqual(("C-AI-01",), manager.cluster_ids)
        self.assertEqual(1, result["cluster_count"])
        self.assertEqual(1, result["available_cluster_count"])
        self.assertEqual("ready", result["clusters"][0]["status"])
        self.assertEqual(
            "C-AI-01",
            result["clusters"][0]["snapshot"]["cluster_id"],
        )
        self.assertTrue(services["C-AI-01"].started)
        self.assertTrue(services["C-AI-01"].stopped)

        settings = manager.settings[0]
        self.assertIn(
            str(Path("outputs") / "clusters" / "C-AI-01"),
            str(settings.output_dir),
        )
        self.assertIn(
            str(Path("runtime") / "clusters" / "C-AI-01"),
            str(settings.history_file),
        )

    def test_unavailable_cluster_does_not_block_healthy_cluster(self) -> None:
        services: Dict[str, FakeSnapshotService] = {
            "C-AI-01": FakeSnapshotService(self._snapshot("C-AI-01")),
            "C-AI-02": FakeSnapshotService(
                latest_error=SnapshotUnavailableError("warming up")
            ),
        }
        manager = self._manager(["C-AI-01", "C-AI-02"], services)

        result = manager.latest_all()

        self.assertEqual(2, result["cluster_count"])
        self.assertEqual(1, result["available_cluster_count"])
        self.assertEqual(
            ["ready", "unavailable"],
            [entry["status"] for entry in result["clusters"]],
        )
        self.assertEqual("C-AI-02", result["errors"][0]["cluster_id"])

    def test_start_failure_is_reported_without_starting_over(self) -> None:
        services: Dict[str, FakeSnapshotService] = {
            "C-AI-01": FakeSnapshotService(self._snapshot("C-AI-01")),
            "C-AI-02": FakeSnapshotService(
                self._snapshot("C-AI-02"),
                start_error=RuntimeError("credential rejected"),
            ),
        }
        manager = self._manager(["C-AI-01", "C-AI-02"], services)

        with self.assertLogs(
            "app.services.multi_cluster_snapshot_service",
            level="ERROR",
        ):
            manager.start()
        result = manager.latest_all()

        self.assertTrue(services["C-AI-01"].started)
        self.assertEqual(1, result["available_cluster_count"])
        self.assertEqual("unavailable", result["clusters"][1]["status"])
        self.assertIn("credential rejected", result["clusters"][1]["error"])

    def test_refresh_error_marks_existing_snapshot_stale(self) -> None:
        snapshot = self._snapshot("C-AI-01")
        snapshot["refresh_status"]["last_error"] = "collector timed out"
        manager = self._manager(
            ["C-AI-01"],
            {"C-AI-01": FakeSnapshotService(snapshot)},
        )

        result = manager.latest_all()

        self.assertEqual(1, result["available_cluster_count"])
        self.assertEqual("stale", result["clusters"][0]["status"])
        self.assertEqual("collector timed out", result["errors"][0]["error"])

    def test_mismatched_collected_cluster_id_is_rejected(self) -> None:
        manager = self._manager(
            ["C-AI-01"],
            {"C-AI-01": FakeSnapshotService(self._snapshot("C-AI-99"))},
        )

        result = manager.latest_all()

        self.assertEqual(0, result["available_cluster_count"])
        self.assertEqual("unavailable", result["clusters"][0]["status"])
        self.assertIn("does not match", result["clusters"][0]["error"])

    def test_duplicate_cluster_ids_are_rejected(self) -> None:
        with self.assertRaises(ValidationError):
            MultiClusterConfig.model_validate(
                {
                    "clusters": [
                        {
                            "cluster_id": "C-AI-01",
                            "collection_config": "a.json",
                        },
                        {
                            "cluster_id": "C-AI-01",
                            "collection_config": "b.json",
                        },
                    ]
                }
            )

    def _manager(
        self,
        cluster_ids: list[str],
        services: Dict[str, FakeSnapshotService],
    ) -> MultiClusterSnapshotService:
        clusters = []
        for cluster_id in cluster_ids:
            collection_config = self.root / f"{cluster_id}.json"
            collection_config.write_text("{}", encoding="utf-8")
            clusters.append(
                {
                    "cluster_id": cluster_id,
                    "collection_config": collection_config.name,
                }
            )
        registry_file = self.root / "multi-cluster-config.json"
        registry_file.write_text(
            json.dumps(
                {
                    "default_cluster_id": cluster_ids[0],
                    "refresh_interval_seconds": 1.0,
                    "clusters": clusters,
                }
            ),
            encoding="utf-8",
        )
        return MultiClusterSnapshotService(
            registry_file,
            service_factory=lambda settings: services[settings.cluster_id],
        )

    @staticmethod
    def _snapshot(cluster_id: str, age_seconds: float = 0.1) -> dict:
        return {
            "snapshot_id": f"RS-{cluster_id}-001",
            "cluster_id": cluster_id,
            "age_seconds": age_seconds,
            "refresh_status": {"last_error": None},
            "resource_profile": {"payload": {"cluster_id": cluster_id}},
            "resource_state": {"payload": {"cluster_id": cluster_id}},
            "resource_topology": {"payload": {"cluster_id": cluster_id}},
        }


if __name__ == "__main__":
    unittest.main()
