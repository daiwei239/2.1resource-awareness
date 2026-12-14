from __future__ import annotations

import unittest

from app.output.resource_state import resource_state_output
from app.process.derived_metric_calculator import DerivedMetricCalculator
from app.process.node_state_calculator import NodeStateCalculator
from app.schemas.resource_schema import ProcessedResourceRecord, ProcessedResourceState


def _state(*, devices, storage=None, reliability=None):
    metrics = {
        "accelerator": {"devices": devices},
        "dynamic_state": {},
        "reliability_state": reliability or {},
    }
    if storage is not None:
        metrics["storage"] = storage
        metrics["source_data"] = {
            "node_exporter": {
                "filesystem_size_bytes": {"/data": 100 * 1024**3},
            }
        }
    return ProcessedResourceState(
        source="test",
        timestamp="2026-07-20T00:00:00Z",
        processed_at="2026-07-20T00:00:00Z",
        trace_id="TRACE-DERIVED",
        resources=[
            ProcessedResourceRecord(
                id="node-a",
                type="node",
                attributes={"cluster_id": "C-AI-01", "node_id": "N-C01-0001"},
                metrics=metrics,
                normalized_metrics={},
            )
        ],
        edges=[],
    )


class DerivedMetricCalculatorTests(unittest.TestCase):
    def setUp(self):
        self.calculator = DerivedMetricCalculator()

    def test_snapshot_derives_memory_mismatch_and_capacity_pressure(self):
        state = _state(
            devices=[
                {
                    "memory_free_gb": 20.0,
                    "utilization": 80.0,
                    "memory_utilization": 30.0,
                },
                {
                    "memory_free_gb": 10.0,
                    "utilization": 60.0,
                    "memory_utilization": 50.0,
                },
            ],
            storage={
                "local_storage_available_gb": 40.0,
                "selected_mountpoint": "/data",
            },
        )

        self.calculator.apply_snapshot(state)

        metrics = state.resources[0].metrics
        accelerator = metrics["accelerator"]
        dynamic = metrics["dynamic_state"]
        self.assertEqual(accelerator["accelerator_memory_available_gb"], 30.0)
        self.assertEqual(
            accelerator["accelerator_max_device_memory_available_gb"], 20.0
        )
        self.assertEqual(dynamic["compute_memory_mismatch_ratio"], 30.0)
        self.assertEqual(dynamic["disk_io_pressure_score"], 60.0)
        self.assertEqual(
            dynamic["disk_io_pressure_normalization_mode"], "capacity_only"
        )

    def test_historical_pressure_uses_rolling_p95(self):
        state = _state(
            devices=[
                {"hccs_total_rx_gbps": 800.0, "hccs_total_tx_gbps": 640.0},
                {"hccs_total_rx_gbps": 720.0, "hccs_total_tx_gbps": 800.0},
            ],
            storage={
                "local_storage_available_gb": 40.0,
                "selected_mountpoint": "/data",
                "storage_read_bw_gbps": 0.7,
                "storage_write_bw_gbps": 0.7,
                "storage_read_iops": 100.0,
                "storage_write_iops": 50.0,
                "storage_io_utilization": 40.0,
            },
        )
        snapshots = [
            {
                "pressure_inputs_by_node": {
                    "N-C01-0001": {
                        "hccs_bandwidth_gbps": hccs,
                        "disk_bandwidth_gbps": disk,
                        "disk_iops": iops,
                    }
                }
            }
            for hccs, disk, iops in (
                (800.0, 1.0, 100.0),
                (1600.0, 2.0, 200.0),
                (2400.0, 3.0, 300.0),
            )
        ]

        current = self.calculator.apply_historical_pressure(state, snapshots)

        dynamic = state.resources[0].metrics["dynamic_state"]
        self.assertEqual(
            current["N-C01-0001"],
            {
                "disk_bandwidth_gbps": 1.4,
                "disk_iops": 150.0,
                "hccs_bandwidth_gbps": 1600.0,
            },
        )
        self.assertAlmostEqual(
            dynamic["hccs_interconnect_congestion_score"], 68.965517, places=6
        )
        self.assertAlmostEqual(dynamic["disk_io_pressure_score"], 48.827586, places=6)
        self.assertEqual(
            dynamic["disk_io_pressure_normalization_mode"],
            "bandwidth_p95+iops_p95+io_utilization+capacity",
        )

    def test_risk_score_renormalizes_available_components(self):
        state = _state(
            devices=[
                {
                    "health_status": "Healthy",
                    "network_status": "Healthy",
                    "temperature": 85.0,
                    "roce_error_rate": 0.0,
                    "ecc_warning_delta": 5.0,
                    "ecc_critical_delta": 0.0,
                },
                {
                    "health_status": "Unhealthy",
                    "network_status": "Unhealthy",
                    "temperature": 75.0,
                    "roce_error_rate": 0.0,
                    "ecc_warning_delta": 0.0,
                    "ecc_critical_delta": 0.0,
                },
            ],
            reliability={"failure_rate_recent": 0.25},
        )
        state.resources[0].metrics["dynamic_state"]["disk_io_pressure_score"] = 50.0

        self.calculator.apply_risk(state)

        reliability = state.resources[0].metrics["reliability_state"]
        self.assertEqual(reliability["risk_score"], 55.0)
        self.assertEqual(
            reliability["risk_score_components"],
            {
                "device_health": 50.0,
                "recent_failure": 25.0,
                "thermal": 50.0,
                "network": 100.0,
                "ecc": 50.0,
                "disk_io": 50.0,
            },
        )

    def test_pressure_is_omitted_before_baseline_warmup(self):
        state = _state(
            devices=[
                {"hccs_total_rx_gbps": 800.0, "hccs_total_tx_gbps": 640.0}
            ],
            storage={
                "local_storage_available_gb": 40.0,
                "selected_mountpoint": "/data",
                "storage_read_bw_gbps": 0.5,
            },
        )

        self.calculator.apply_historical_pressure(state, [])

        dynamic = state.resources[0].metrics["dynamic_state"]
        self.assertNotIn("hccs_interconnect_congestion_score", dynamic)
        self.assertEqual(dynamic["disk_io_pressure_score"], 60.0)
        self.assertEqual(dynamic["disk_io_pressure_normalization_mode"], "capacity")

    def test_hccs_pressure_converts_legacy_raw_history_to_gbps(self):
        state = _state(
            devices=[
                {"hccs_total_rx_gbps": 1600.0, "hccs_total_tx_gbps": 1200.0}
            ]
        )
        snapshots = [
            {
                "pressure_inputs_by_node": {
                    "N-C01-0001": {"hccs_activity_raw": value}
                }
            }
            for value in (100.0, 200.0, 300.0)
        ]

        self.calculator.apply_historical_pressure(state, snapshots)

        dynamic = state.resources[0].metrics["dynamic_state"]
        self.assertAlmostEqual(
            dynamic["hccs_interconnect_congestion_score"], 68.965517, places=6
        )

    def test_node_exporter_counters_become_network_and_storage_rates(self):
        metrics = {
            "source_data": {
                "node_exporter": {
                    "rate_window": {
                        "captured_at_epoch": 110.0,
                        "disk_device_patterns": ["^nvme0n1$"],
                        "network_interfaces": ["eth0"],
                        "network_bandwidth_mode": "sum",
                    },
                    "disk_read_bytes_total": {"nvme0n1": 1_250_000_000},
                    "disk_written_bytes_total": {"nvme0n1": 1_125_000_000},
                    "disk_reads_completed_total": {"nvme0n1": 1_100},
                    "disk_writes_completed_total": {"nvme0n1": 550},
                    "disk_io_time_seconds_total": {"nvme0n1": 25.0},
                    "network_receive_bytes_total": {"eth0": 1_500_000_000},
                    "network_transmit_bytes_total": {"eth0": 1_250_000_000},
                    "network_speed_bytes": {"eth0": 125_000_000},
                }
            }
        }
        previous = {
            "captured_at_epoch": 100.0,
            "disk_read_bytes_total": {"nvme0n1": 1_000_000_000},
            "disk_written_bytes_total": {"nvme0n1": 1_000_000_000},
            "disk_reads_completed_total": {"nvme0n1": 1_000},
            "disk_writes_completed_total": {"nvme0n1": 500},
            "disk_io_time_seconds_total": {"nvme0n1": 20.0},
            "network_receive_bytes_total": {"eth0": 1_000_000_000},
            "network_transmit_bytes_total": {"eth0": 1_000_000_000},
        }
        attributes = {
            "network_capability": {"network_bandwidth_gbps": 1.0}
        }

        NodeStateCalculator().apply_historical_storage_rate(
            metrics, previous, attributes
        )

        storage = metrics["storage"]
        network = metrics["network"]
        self.assertEqual(storage["storage_read_bw_gbps"], 0.2)
        self.assertEqual(storage["storage_write_bw_gbps"], 0.1)
        self.assertEqual(storage["storage_read_iops"], 10.0)
        self.assertEqual(storage["storage_write_iops"], 5.0)
        self.assertEqual(storage["storage_io_utilization"], 50.0)
        self.assertEqual(storage["storage_rate_interval_seconds"], 10.0)
        self.assertEqual(network["network_receive_rate_gbps"], 0.4)
        self.assertEqual(network["network_transmit_rate_gbps"], 0.2)
        self.assertEqual(network["network_saturation_rate"], 40.0)
        self.assertEqual(network["network_rate_interval_seconds"], 10.0)

    def test_new_scheduling_fields_are_emitted_only_in_resource_state(self):
        state = _state(
            devices=[
                {
                    "device_id": "N-C01-0001-NPU-00",
                    "overall_utilization": 20.0,
                    "aicore_utilization": 25.0,
                    "process_count": 1,
                    "processes": [
                        {
                            "process_id": "4321",
                            "namespace": "training",
                            "pod_name": "job-a",
                        }
                    ],
                    "voltage_raw": 850.0,
                    "optical_state_code": 1.0,
                    "link_up_count_raw": 7.0,
                    "hccs_total_rx_gbps": 560.0,
                    "hccs_total_tx_gbps": 616.0,
                    "hccs_profiling_time_ms": 200.0,
                    "hccs_links": [
                        {"port_id": 1, "rx_gbps": 80.0, "tx_gbps": 88.0}
                    ],
                }
            ],
            storage={
                "storage_read_iops": 10.0,
                "storage_write_iops": 5.0,
                "storage_io_utilization": 50.0,
                "storage_rate_interval_seconds": 10.0,
            },
        )
        metrics = state.resources[0].metrics
        metrics["accelerator"]["accelerator_available_count"] = 1
        metrics["cpu"] = {"cpu_available_cores": 16.0, "cpu_utilization": 25.0}
        metrics["memory"] = {"memory_available_gb": 64.0}
        metrics["network"] = {
            "network_receive_rate_gbps": 0.4,
            "network_transmit_rate_gbps": 0.2,
            "network_saturation_rate": 40.0,
            "network_rate_interval_seconds": 10.0,
        }
        metrics["queue_state"] = {"queue_length": 0}
        metrics["dynamic_state"] = {
            "running_task_count": 1,
            "availability_score": 75.0,
        }
        metrics["source_data"] = {"node_exporter": {"raw_counter": 123.0}}

        envelope = resource_state_output.build(state)

        node = envelope.payload["nodes"][0]
        device = node["accelerator"]["devices"][0]
        self.assertEqual(device["overall_utilization"], 20.0)
        self.assertEqual(device["processes"][0]["pod_name"], "job-a")
        self.assertEqual(device["hccs_total_rx_gbps"], 560.0)
        self.assertEqual(device["hccs_links"][0]["tx_gbps"], 88.0)
        self.assertEqual(node["storage"]["storage_read_iops"], 10.0)
        self.assertEqual(node["network"]["network_saturation_rate"], 40.0)
        self.assertNotIn("source_data", node)


if __name__ == "__main__":
    unittest.main()
