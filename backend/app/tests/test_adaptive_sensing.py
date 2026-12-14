from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from app.input.config import AdaptiveSensingConfig
from app.services.adaptive_sensing import AdaptiveSensingController
from app.services.kubernetes_event_trigger import KubernetesEventTrigger


def _snapshot(value, timestamp, neighbor_value=None):
    nodes = [
        {
            "node_id": "N-C01-0001",
            "cpu": {"cpu_utilization": value},
            "accelerator": {
                "devices": [
                    {
                        "device_id": "D-N-C01-0001-NPU-0",
                        "utilization": value,
                    }
                ]
            },
        }
    ]
    if neighbor_value is not None:
        nodes.append(
            {
                "node_id": "N-C01-0002",
                "cpu": {"cpu_utilization": neighbor_value},
            }
        )
    return {
        "snapshot_time": timestamp,
        "resource_state": {"payload": {"nodes": nodes}},
        "resource_topology": {
            "payload": {
                "nodes": [
                    {
                        "node_id": "N-C01-0001",
                        "link_cost_to_nodes": {
                            "N-C01-0002": {"cost_score": 10.0}
                        },
                    }
                ]
            }
        },
    }


class AdaptiveSensingTests(unittest.TestCase):
    def setUp(self):
        self.config = AdaptiveSensingConfig(
            min_interval_seconds=1,
            base_interval_seconds=5,
            max_interval_seconds=30,
            process_noise=0.05,
            measurement_noise=1,
            change_hazard=0.02,
            change_threshold=0.8,
            graph_propagation_factor=0.5,
        )

    def test_large_change_triggers_minimum_interval(self):
        controller = AdaptiveSensingController(self.config)
        controller.observe(_snapshot(0, "2026-07-18T00:00:00Z"))

        status = controller.observe(_snapshot(100, "2026-07-18T00:00:05Z"))

        self.assertEqual(status["next_interval_seconds"], 1)
        self.assertIn("N-C01-0001", status["changed_nodes"])

    def test_device_metrics_are_tracked_and_graph_priority_propagates(self):
        controller = AdaptiveSensingController(self.config)
        controller.observe(_snapshot(10, "2026-07-18T00:00:00Z", 10))
        status = controller.observe(_snapshot(90, "2026-07-18T00:00:05Z", 10))

        self.assertGreaterEqual(status["tracked_signal_count"], 3)
        self.assertGreater(status["node_priorities"]["N-C01-0002"], 0)

    def test_online_state_persists_without_training_artifacts(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "adaptive.json"
            controller = AdaptiveSensingController(self.config, path)
            controller.observe(_snapshot(10, "2026-07-18T00:00:00Z"))

            restored = AdaptiveSensingController(self.config, path)

            self.assertEqual(restored.status()["tracked_signal_count"], 2)
            self.assertFalse(restored.status()["training_required"])

    def test_stable_signals_progressively_slow_collection(self):
        controller = AdaptiveSensingController(self.config)
        for second in (0, 5, 10, 15, 20, 25):
            status = controller.observe(
                _snapshot(10, f"2026-07-18T00:00:{second:02d}Z")
            )

        self.assertEqual(status["next_interval_seconds"], 30)
        self.assertEqual(status["changed_nodes"], [])

    def test_only_selected_nodes_and_curated_fields_are_observed(self):
        controller = AdaptiveSensingController(self.config)
        snapshot = _snapshot(10, "2026-07-18T00:00:00Z", 20)
        snapshot["resource_state"]["payload"]["nodes"][0]["accelerator"][
            "devices"
        ][0]["bandwidth_rx_raw"] = 999999

        status = controller.observe(snapshot, {"N-C01-0001"})

        self.assertEqual(status["tracked_signal_count"], 2)
        self.assertGreater(
            status["node_priorities"]["N-C01-0001"],
            status["node_priorities"]["N-C01-0002"],
        )

    def test_single_continuous_spike_does_not_force_burst_mode(self):
        controller = AdaptiveSensingController(self.config)
        baseline = _snapshot(10, "2026-07-18T00:00:00Z")
        controller.observe(baseline)
        changed = _snapshot(10, "2026-07-18T00:00:05Z")
        changed["resource_state"]["payload"]["nodes"][0]["cpu"][
            "cpu_utilization"
        ] = 100

        status = controller.observe(changed)

        self.assertEqual(status["changed_nodes"], [])
        self.assertEqual(status["next_interval_seconds"], 5)

    def test_single_health_transition_immediately_forces_burst_mode(self):
        controller = AdaptiveSensingController(self.config)
        baseline = _snapshot(10, "2026-07-18T00:00:00Z")
        baseline["resource_state"]["payload"]["nodes"][0][
            "node_status"
        ] = "Ready"
        controller.observe(baseline)
        changed = _snapshot(10, "2026-07-18T00:00:05Z")
        changed["resource_state"]["payload"]["nodes"][0][
            "node_status"
        ] = "Fault"

        status = controller.observe(changed)

        self.assertEqual(status["changed_nodes"], ["N-C01-0001"])
        self.assertEqual(status["next_interval_seconds"], 1)

    def test_single_device_error_delta_immediately_forces_burst_mode(self):
        controller = AdaptiveSensingController(self.config)
        baseline = _snapshot(10, "2026-07-18T00:00:00Z")
        baseline["resource_state"]["payload"]["nodes"][0]["accelerator"][
            "devices"
        ][0]["ecc_critical_delta"] = 0
        controller.observe(baseline)
        changed = _snapshot(10, "2026-07-18T00:00:05Z")
        changed["resource_state"]["payload"]["nodes"][0]["accelerator"][
            "devices"
        ][0]["ecc_critical_delta"] = 1

        status = controller.observe(changed)

        self.assertEqual(status["changed_nodes"], ["N-C01-0001"])
        self.assertEqual(status["next_interval_seconds"], 1)

    def test_kubernetes_event_trigger_debounces_refresh_requests(self):
        calls = []
        trigger = KubernetesEventTrigger(
            Path("unused.json"),
            lambda: calls.append("refresh"),
            debounce_seconds=60,
        )

        trigger._handle_event("Pod", "MODIFIED")
        trigger._handle_event("Node", "MODIFIED")

        self.assertEqual(calls, ["refresh"])
        self.assertEqual(trigger.status()["last_event"]["resource"], "Node")


if __name__ == "__main__":
    unittest.main()
