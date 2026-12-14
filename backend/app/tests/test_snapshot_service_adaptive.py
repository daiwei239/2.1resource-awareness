from __future__ import annotations

import unittest
from pathlib import Path

from app.input.config import AdaptiveSensingConfig
from app.services.adaptive_sensing import AdaptiveSensingController
from app.services.snapshot_service import ResourceSnapshotService


class _EventTrigger:
    def start(self):
        pass

    def stop(self):
        pass

    def status(self):
        return {"enabled": False, "running": False}


class _WaitRecorder:
    def __init__(self, stop_event):
        self.stop_event = stop_event
        self.timeouts = []

    def clear(self):
        pass

    def set(self):
        pass

    def wait(self, timeout):
        self.timeouts.append(timeout)
        self.stop_event.set()
        return False


def _outputs():
    common = {
        "trace_id": "TRACE-TEST",
        "payload": {"cluster_id": "C-AI-01", "profile_version": "v1"},
    }
    profile = {**common, "payload": {**common["payload"], "nodes": []}}
    state = {
        **common,
        "payload": {
            **common["payload"],
            "snapshot_id": "RS-C-AI-01-20260718000000",
            "snapshot_time": "2026-07-18T00:00:00Z",
            "nodes": [
                {
                    "node_id": "N-C01-0001",
                    "cpu": {"cpu_utilization": 50.0},
                }
            ],
        },
    }
    topology = {**common, "payload": {**common["payload"], "nodes": []}}
    return {
        "ResourceProfile": profile,
        "ResourceState": state,
        "ResourceTopology": topology,
    }


class SnapshotServiceAdaptiveTests(unittest.TestCase):
    def test_successful_refresh_updates_adaptive_api_status(self):
        controller = AdaptiveSensingController(
            AdaptiveSensingConfig(kubernetes_watch_enabled=False)
        )
        service = ResourceSnapshotService(
            collection_config=Path("unused.json"),
            output_dir=Path("unused-output"),
            history_file=Path("unused-history.json"),
            runner=lambda **_kwargs: _outputs(),
            adaptive_controller=controller,
            event_trigger=_EventTrigger(),
        )

        self.assertTrue(service.refresh())
        snapshot = service.latest()

        self.assertIn("resource_profile", snapshot)
        self.assertIn("resource_state", snapshot)
        self.assertIn("resource_topology", snapshot)
        self.assertEqual(snapshot["adaptive_sensing"]["algorithm"], "G-BOAS")
        self.assertEqual(snapshot["adaptive_sensing"]["tracked_signal_count"], 1)
        refresh = snapshot["refresh_status"]
        self.assertEqual(refresh["refresh_sequence"], 1)
        self.assertTrue(refresh["last_refresh_successful"])
        self.assertIsNotNone(refresh["last_refresh_duration_seconds"])
        self.assertIsNotNone(refresh["last_refresh_started_at"])
        self.assertIsNotNone(refresh["last_refresh_completed_at"])

    def test_refresh_loop_subtracts_collection_time_from_target_interval(self):
        clock = [100.0]
        controller = AdaptiveSensingController(
            AdaptiveSensingConfig(
                min_interval_seconds=1.0,
                base_interval_seconds=1.0,
                max_interval_seconds=1.0,
                kubernetes_watch_enabled=False,
            )
        )

        def runner(**_kwargs):
            clock[0] += 0.4
            return _outputs()

        service = ResourceSnapshotService(
            collection_config=Path("unused.json"),
            output_dir=Path("unused-output"),
            history_file=Path("unused-history.json"),
            runner=runner,
            adaptive_controller=controller,
            event_trigger=_EventTrigger(),
            monotonic_clock=lambda: clock[0],
        )
        wait_recorder = _WaitRecorder(service._stop_event)
        service._wake_event = wait_recorder

        service._refresh_loop()

        self.assertEqual(len(wait_recorder.timeouts), 1)
        self.assertAlmostEqual(wait_recorder.timeouts[0], 0.6)


if __name__ == "__main__":
    unittest.main()
