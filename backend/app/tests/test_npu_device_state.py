from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from app.input.adapters.prometheus_adapter import PrometheusResourceAdapter
from app.input.config import NpuExporterInterfaceConfig
from app.process.normalizer import ResourceProcessLayer
from app.process.history_store import ProcessHistoryStore
from app.process.npu_error_delta_calculator import NpuErrorDeltaCalculator
from app.schemas.resource_schema import (
    AcceleratorDeviceState,
    ProcessedResourceRecord,
    ProcessedResourceState,
    RawResourceRecord,
    SensedResourceState,
)


def _sample(value, device_id="0", **labels):
    return {
        "value": value,
        "labels": {
            "id": device_id,
            "pcie_bus_info": f"0000:{int(device_id) + 1:02X}:00.0",
            "model_name": "Ascend910",
            **labels,
        },
    }


def _processed_counter_state(timestamp, warning, critical, crc):
    return ProcessedResourceState(
        source="test",
        timestamp=timestamp,
        processed_at=timestamp,
        trace_id="TRACE-COUNTER",
        resources=[
            ProcessedResourceRecord(
                id="node-a",
                type="node",
                attributes={
                    "cluster_id": "C-AI-01",
                    "node_id": "N-C01-0001",
                    "accelerator": {"accelerator_total_count": 1},
                },
                metrics={
                    "accelerator": {
                        "accelerator_health_status": "Healthy",
                        "accelerator_network_status": "Healthy",
                        "devices": [
                            {
                                "device_id": "D-N-C01-0001-NPU-0",
                                "source_device_id": "0",
                                "physical_id": "0",
                                "health_status": "Healthy",
                                "network_status": "Healthy",
                            }
                        ],
                    },
                    "source_data": {
                        "npu_exporter": {
                            "samples": {
                                "npu_chip_info_hbm_ecc_total_single_bit_error_cnt": [
                                    _sample(warning)
                                ],
                                "npu_chip_info_hbm_ecc_total_double_bit_error_cnt": [
                                    _sample(critical)
                                ],
                                "npu_chip_info_sio_crc_rx_err_cnt": [
                                    _sample(crc)
                                ],
                            }
                        }
                    },
                },
                normalized_metrics={},
            )
        ],
        edges=[],
    )


def _processed_network_counter_state(timestamp, counters):
    return ProcessedResourceState(
        source="test",
        timestamp=timestamp,
        processed_at=timestamp,
        trace_id="TRACE-NETWORK-COUNTER",
        resources=[
            ProcessedResourceRecord(
                id="node-a",
                type="node",
                attributes={
                    "cluster_id": "C-AI-01",
                    "node_id": "N-C01-0001",
                    "accelerator": {"accelerator_total_count": 1},
                },
                metrics={
                    "accelerator": {
                        "accelerator_health_status": "Healthy",
                        "accelerator_network_status": "Healthy",
                        "devices": [
                            {
                                "device_id": "D-N-C01-0001-NPU-0",
                                "source_device_id": "0",
                                "physical_id": "0",
                                "health_status": "Healthy",
                                "network_status": "Healthy",
                                "hccs_links": [
                                    {"port_id": 1, "rx_raw": 12.0, "tx_raw": 15.0}
                                ],
                            }
                        ],
                    },
                    "source_data": {
                        "npu_exporter": {
                            "samples": {
                                name: [_sample(value)]
                                for name, value in counters.items()
                            }
                        }
                    },
                },
                normalized_metrics={},
            )
        ],
        edges=[],
    )


class NpuDeviceStateTests(unittest.TestCase):
    def test_exporter_samples_are_grouped_by_device(self):
        adapter = PrometheusResourceAdapter(
            NpuExporterInterfaceConfig(type="npu_exporter", hbm_value_unit="mib")
        )
        samples = {
            "npu_chip_info_overall_utilization": [_sample(20), _sample(60, "1")],
            "npu_chip_info_utilization": [_sample(25), _sample(75, "1")],
            "npu_chip_info_temperature": [_sample(60), _sample(80, "1")],
            "npu_chip_info_power": [_sample(250), _sample(300, "1")],
            "npu_chip_info_hbm_total_memory": [
                _sample(65536),
                _sample(65536, "1"),
            ],
            "npu_chip_info_hbm_used_memory": [
                _sample(3072),
                _sample(2048, "1"),
            ],
            "npu_chip_info_hbm_utilization": [_sample(4.6875), _sample(3.125, "1")],
            "npu_chip_info_hbm_bandwidth_utilization": [_sample(10), _sample(20, "1")],
            "npu_chip_info_aicore_current_freq": [_sample(800), _sample(750, "1")],
            "npu_chip_info_vector_utilization": [_sample(15), _sample(35, "1")],
            "npu_chip_info_process_info_num": [_sample(1), _sample(0, "1")],
            "npu_chip_info_process_info": [
                _sample(
                    1,
                    process_id="4321",
                    namespace="training",
                    pod_name="job-a",
                    container_name="worker",
                    container_id="container-id-a",
                )
            ],
            "npu_chip_info_voltage": [_sample(850), _sample(840, "1")],
            "npu_chip_optical_state": [_sample(1), _sample(0, "1")],
            "npu_chip_link_up_num": [_sample(7), _sample(6, "1")],
            "npu_chip_info_health_status": [_sample(1), _sample(0, "1")],
            "container_npu_utilization": [
                _sample(
                    25,
                    pod_name="job-a",
                    namespace="training",
                    container_name="worker",
                )
            ],
            "container_npu_total_memory": [
                _sample(
                    65536,
                    pod_name="job-a",
                    namespace="training",
                    container_name="worker",
                )
            ],
            "container_npu_used_memory": [
                _sample(
                    1024,
                    pod_name="job-a",
                    namespace="training",
                    container_name="worker",
                )
            ],
            "npu_container_info": [
                {
                    "value": 1,
                    "labels": {
                        "npuID": "0",
                        "pcie_bus_info": "0000:01:00.0",
                        "namespace": "training",
                        "pod_name": "job-a",
                        "container_name": "worker",
                        "containerID": "container-id-a",
                    },
                }
            ],
        }

        devices = adapter._npu_device_states(samples)

        self.assertEqual(len(devices), 2)
        self.assertEqual(devices[0]["physical_id"], "0")
        self.assertEqual(devices[0]["overall_utilization"], 20.0)
        self.assertEqual(devices[0]["aicore_utilization"], 25.0)
        self.assertEqual(devices[0]["utilization"], 20.0)
        self.assertEqual(devices[0]["memory_total_gb"], 64.0)
        self.assertEqual(devices[0]["memory_used_gb"], 3.0)
        self.assertEqual(devices[0]["memory_free_gb"], 61.0)
        self.assertEqual(devices[0]["memory_utilization"], 4.6875)
        self.assertEqual(devices[0]["hbm_bandwidth_utilization"], 10.0)
        self.assertEqual(devices[0]["aicore_current_frequency_mhz"], 800.0)
        self.assertEqual(devices[0]["vector_utilization"], 15.0)
        self.assertEqual(devices[0]["process_count"], 1.0)
        self.assertEqual(
            devices[0]["processes"],
            [
                {
                    "process_id": "4321",
                    "namespace": "training",
                    "pod_name": "job-a",
                    "container_name": "worker",
                    "container_id": "container-id-a",
                }
            ],
        )
        self.assertEqual(devices[0]["voltage_raw"], 850.0)
        self.assertEqual(devices[0]["optical_state_code"], 1.0)
        self.assertEqual(devices[0]["link_up_count_raw"], 7.0)
        workload = devices[0]["assigned_workloads"][0]
        self.assertEqual(workload["pod_name"], "job-a")
        self.assertEqual(workload["container_id"], "container-id-a")
        self.assertEqual(workload["source_device_id"], "0")
        self.assertEqual(workload["memory_total_gb"], 64.0)
        self.assertEqual(workload["memory_used_gb"], 1.0)
        self.assertEqual(workload["memory_free_gb"], 63.0)
        self.assertEqual(workload["memory_utilization"], 1.5625)
        self.assertEqual(workload["npu_utilization"], 25.0)
        self.assertEqual(devices[1]["health_status"], "Unhealthy")

    def test_aggregate_utilization_prefers_overall_and_keeps_aicore(self):
        adapter = PrometheusResourceAdapter(
            NpuExporterInterfaceConfig(type="npu_exporter", hbm_value_unit="mib")
        )
        metrics = {}
        samples = {
            "npu_chip_info_overall_utilization": [_sample(20), _sample(60, "1")],
            "npu_chip_info_utilization": [_sample(25), _sample(75, "1")],
        }

        adapter._apply_npu_exporter({}, metrics, samples, "http://node:8082/metrics")

        accelerator = metrics["accelerator"]
        self.assertEqual(accelerator["accelerator_utilization"], 40.0)
        self.assertEqual(accelerator["accelerator_overall_utilization"], 40.0)
        self.assertEqual(accelerator["accelerator_aicore_utilization"], 50.0)

    def test_device_memory_utilization_falls_back_to_used_over_total(self):
        adapter = PrometheusResourceAdapter(
            NpuExporterInterfaceConfig(type="npu_exporter", hbm_value_unit="mib")
        )
        devices = adapter._npu_device_states(
            {
                "npu_chip_info_hbm_total_memory": [_sample(65536)],
                "npu_chip_info_hbm_used_memory": [_sample(32768)],
            }
        )

        self.assertEqual(devices[0]["memory_total_gb"], 64.0)
        self.assertEqual(devices[0]["memory_used_gb"], 32.0)
        self.assertEqual(devices[0]["memory_free_gb"], 32.0)
        self.assertEqual(devices[0]["memory_utilization"], 50.0)

    def test_auto_hbm_unit_uses_total_capacity_for_small_used_value(self):
        adapter = PrometheusResourceAdapter(
            NpuExporterInterfaceConfig(type="npu_exporter", hbm_value_unit="auto")
        )
        devices = adapter._npu_device_states(
            {
                "npu_chip_info_hbm_total_memory": [_sample(65536)],
                "npu_chip_info_hbm_used_memory": [_sample(512)],
            }
        )

        self.assertEqual(devices[0]["memory_total_gb"], 64.0)
        self.assertEqual(devices[0]["memory_used_gb"], 0.5)
        self.assertEqual(devices[0]["memory_free_gb"], 63.5)

    def test_first_batch_metrics_are_retained_in_raw_exporter_evidence(self):
        adapter = PrometheusResourceAdapter(
            NpuExporterInterfaceConfig(type="npu_exporter", hbm_value_unit="mib")
        )
        samples = {
            "npu_chip_info_hbm_total_memory": [_sample(65536)],
            "npu_chip_info_hbm_used_memory": [_sample(1024)],
            "npu_chip_info_hbm_utilization": [_sample(1.5625)],
            "npu_chip_info_hbm_bandwidth_utilization": [_sample(3)],
            "npu_chip_info_aicore_current_freq": [_sample(800)],
            "npu_chip_info_vector_utilization": [_sample(7)],
            "container_npu_total_memory": [
                _sample(65536, pod_name="job-a", container_name="worker")
            ],
            "container_npu_used_memory": [
                _sample(1024, pod_name="job-a", container_name="worker")
            ],
            "container_npu_utilization": [
                _sample(9, pod_name="job-a", container_name="worker")
            ],
            "npu_container_info": [
                _sample(1, pod_name="job-a", container_name="worker")
            ],
        }
        metrics = {}

        adapter._apply_npu_exporter({}, metrics, samples, "http://node:8082/metrics")

        retained = metrics["source_data"]["npu_exporter"]["samples"]
        self.assertEqual(set(retained), set(samples))

    def test_second_batch_hccs_metrics_are_grouped_and_retained(self):
        adapter = PrometheusResourceAdapter(
            NpuExporterInterfaceConfig(type="npu_exporter", hbm_value_unit="mib")
        )
        samples = {
            "npu_chip_info_hbm_total_memory": [_sample(65536)],
            "npu_chip_info_hccs_bandwidth_info_profiling_time": [_sample(200)],
            "npu_chip_info_hccs_bandwidth_info_total_rx": [_sample(70)],
            "npu_chip_info_hccs_bandwidth_info_total_tx": [_sample(77)],
            "npu_chip_info_hccs_bandwidth_info_rx_1": [_sample(10)],
            "npu_chip_info_hccs_bandwidth_info_tx_1": [_sample(11)],
            "npu_chip_info_hccs_bandwidth_info_rx_7": [_sample(60)],
            "npu_chip_info_hccs_bandwidth_info_tx_7": [_sample(66)],
            "npu_chip_roce_rx_err_pkt_num": [_sample(2)],
            "npu_chip_mac_rx_bad_pkt_num": [_sample(3)],
            "npu_chip_info_rx_fcs_num": [_sample(4)],
        }

        metrics = {}
        adapter._apply_npu_exporter({}, metrics, samples, "http://node:8082/metrics")
        device = metrics["accelerator"]["devices"][0]

        self.assertEqual(device["hccs_profiling_time_raw"], 200.0)
        self.assertEqual(device["hccs_profiling_time_ms"], 200.0)
        self.assertEqual(device["hccs_total_rx_raw"], 70.0)
        self.assertEqual(device["hccs_total_tx_raw"], 77.0)
        self.assertEqual(device["hccs_total_rx_gbps"], 560.0)
        self.assertEqual(device["hccs_total_tx_gbps"], 616.0)
        self.assertEqual(
            device["hccs_links"],
            [
                {
                    "port_id": 1,
                    "rx_raw": 10.0,
                    "rx_gbps": 80.0,
                    "tx_raw": 11.0,
                    "tx_gbps": 88.0,
                },
                {
                    "port_id": 7,
                    "rx_raw": 60.0,
                    "rx_gbps": 480.0,
                    "tx_raw": 66.0,
                    "tx_gbps": 528.0,
                },
            ],
        )
        retained = metrics["source_data"]["npu_exporter"]["samples"]
        self.assertEqual(set(retained), set(samples))

    def test_failed_hccs_gauges_remain_raw_evidence_only(self):
        adapter = PrometheusResourceAdapter(
            NpuExporterInterfaceConfig(type="npu_exporter", hbm_value_unit="mib")
        )
        samples = {
            "npu_chip_info_hbm_total_memory": [_sample(65536)],
            "npu_chip_info_hccs_bandwidth_info_profiling_time": [_sample(-1)],
            "npu_chip_info_hccs_bandwidth_info_total_rx": [_sample(-1)],
            "npu_chip_info_hccs_bandwidth_info_total_tx": [_sample(-1)],
            "npu_chip_info_hccs_bandwidth_info_rx_1": [_sample(-1)],
            "npu_chip_info_hccs_bandwidth_info_tx_1": [_sample(-1)],
        }
        metrics = {}

        adapter._apply_npu_exporter({}, metrics, samples, "http://node:8082/metrics")

        device = metrics["accelerator"]["devices"][0]
        self.assertNotIn("hccs_total_rx_raw", device)
        self.assertNotIn("hccs_total_rx_gbps", device)
        self.assertNotIn("hccs_total_tx_gbps", device)
        self.assertNotIn("hccs_profiling_time_ms", device)
        self.assertNotIn("hccs_links", device)
        retained = metrics["source_data"]["npu_exporter"]["samples"]
        self.assertEqual(
            retained["npu_chip_info_hccs_bandwidth_info_total_rx"][0]["value"],
            -1,
        )

    def test_schema_accepts_numeric_workload_state(self):
        device = AcceleratorDeviceState.model_validate(
            {
                "device_id": "D-N-C01-0001-NPU-0",
                "memory_used_gb": 3.0,
                "memory_free_gb": 61.0,
                "hccs_links": [
                    {
                        "port_id": 1,
                        "rx_raw": 10.0,
                        "tx_raw": 11.0,
                        "rx_gbps": 80.0,
                        "tx_gbps": 88.0,
                        "crc_error_delta": 0.0,
                    }
                ],
                "roce_error_rate": 0.0,
                "network_error_delta": 0.0,
                "assigned_workloads": [
                    {
                        "namespace": "training",
                        "pod_name": "job-a",
                        "container_name": "worker",
                        "memory_used_gb": 1.0,
                        "npu_utilization": 25.0,
                    }
                ],
            }
        )

        self.assertEqual(device.assigned_workloads[0].memory_used_gb, 1.0)
        self.assertEqual(device.assigned_workloads[0].npu_utilization, 25.0)
        self.assertEqual(device.hccs_links[0].port_id, 1)
        self.assertEqual(device.hccs_links[0].rx_gbps, 80.0)
        self.assertEqual(device.hccs_links[0].crc_error_delta, 0.0)

    def test_pcie_only_samples_map_to_existing_device_without_phantom_card(self):
        adapter = PrometheusResourceAdapter(
            NpuExporterInterfaceConfig(type="npu_exporter", hbm_value_unit="mib")
        )
        physical = _sample(25)
        pcie = physical["labels"]["pcie_bus_info"]
        pcie_only = {
            "value": 30,
            "labels": {
                "pcie_bus_info": pcie,
                "pod_name": "job-pcie",
                "namespace": "training",
                "container_name": "worker",
            },
        }
        samples = {
            "npu_chip_info_utilization": [physical],
            "container_npu_utilization": [pcie_only],
            "auxiliary_npu_info": [
                {
                    "value": 1,
                    "labels": {
                        "pcie_bus_info": pcie,
                        "model_name": "Ascend910",
                    },
                }
            ],
        }

        devices = adapter._npu_device_states(samples)

        self.assertEqual(len(devices), 1)
        self.assertEqual(devices[0]["source_device_id"], "0")
        self.assertEqual(devices[0]["pcie_bus_info"], pcie)
        self.assertEqual(
            devices[0]["assigned_workloads"][0]["pod_name"],
            "job-pcie",
        )

    def test_process_assigns_stable_standard_device_ids(self):
        state = SensedResourceState(
            source="test",
            timestamp="2026-07-18T00:00:00Z",
            trace_id="TRACE-TEST",
            resources=[
                RawResourceRecord(
                    id="node-a",
                    type="node",
                    attributes={
                        "cluster_id": "C-AI-01",
                        "cluster_type": "AI",
                        "node_role": "compute",
                        "cpu": {"cpu_arch": "aarch64", "cpu_model": "test", "cpu_total_cores": 1},
                        "accelerator": {"accelerator_type": "NPU", "accelerator_total_count": 2},
                        "npu_link_status_mapping": {"0": "Up"},
                        "memory": {"memory_total_gb": 1},
                        "storage": {"shared_storage_access": False},
                        "network_capability": {"network_bandwidth_gbps": 100},
                        "software": {"os_version": "test", "runtime_stack": []},
                    },
                    metrics={
                        "node_status": "Ready",
                        "cpu": {"cpu_utilization": 0},
                        "accelerator": {
                            "devices": [
                                {
                                    "source_device_id": "0",
                                    "physical_id": "0",
                                    "link_status_code": 0,
                                },
                                {
                                    "source_device_id": "1",
                                    "physical_id": "1",
                                    "link_status_code": 9,
                                },
                            ]
                        },
                        "queue_state": {},
                        "dynamic_state": {},
                    },
                )
            ],
            edges=[],
        )

        processed = ResourceProcessLayer().normalize(state)
        devices = processed.resources[0].metrics["accelerator"]["devices"]

        self.assertEqual(
            [device["device_id"] for device in devices],
            ["D-N-C01-0001-NPU-0", "D-N-C01-0001-NPU-1"],
        )
        self.assertEqual(devices[0]["link_status"], "Up")
        self.assertEqual(devices[1]["link_status"], "Unknown")

    def test_error_deltas_are_applied_to_the_matching_device(self):
        metrics = {
            "accelerator": {
                "devices": [
                    {
                        "source_device_id": "0",
                        "health_status": "Healthy",
                        "network_status": "Healthy",
                    },
                    {
                        "source_device_id": "1",
                        "health_status": "Healthy",
                        "network_status": "Healthy",
                    },
                ]
            }
        }
        deltas = {
            "npu_chip_info_hbm_ecc_total_double_bit_error_cnt|npu=1": 2.0,
            "npu_chip_info_sio_crc_rx_err_cnt|npu=1": 3.0,
        }

        NpuErrorDeltaCalculator()._apply_device_deltas(metrics, deltas)

        devices = metrics["accelerator"]["devices"]
        self.assertEqual(devices[0]["health_status"], "Healthy")
        self.assertEqual(devices[1]["health_status"], "Unhealthy")
        self.assertEqual(devices[1]["network_status"], "Unhealthy")
        self.assertEqual(devices[1]["ecc_critical_delta"], 2.0)
        self.assertEqual(devices[1]["crc_error_delta"], 3.0)

    def test_persistent_counters_emit_zero_then_interval_deltas_and_handle_reset(self):
        calculator = NpuErrorDeltaCalculator()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.json"
            baseline_store = ProcessHistoryStore(path)
            baseline = _processed_counter_state(
                "2026-07-19T00:00:00Z",
                warning=10,
                critical=20,
                crc=30,
            )
            calculator.apply_persistent(baseline, baseline_store)
            baseline_device = baseline.resources[0].metrics["accelerator"]["devices"][0]
            self.assertEqual(baseline_device["ecc_warning_delta"], 0.0)
            self.assertEqual(baseline_device["ecc_critical_delta"], 0.0)
            self.assertEqual(baseline_device["crc_error_delta"], 0.0)
            baseline_store.commit()

            increment_store = ProcessHistoryStore(path)
            increment = _processed_counter_state(
                "2026-07-19T00:00:05Z",
                warning=12,
                critical=20,
                crc=33,
            )
            calculator.apply_persistent(increment, increment_store)
            increment_device = increment.resources[0].metrics["accelerator"]["devices"][0]
            self.assertEqual(increment_device["ecc_warning_delta"], 2.0)
            self.assertEqual(increment_device["ecc_critical_delta"], 0.0)
            self.assertEqual(increment_device["crc_error_delta"], 3.0)
            self.assertEqual(
                increment_device["error_counter_observed_at"],
                "2026-07-19T00:00:05Z",
            )
            increment_store.commit()

            reset_store = ProcessHistoryStore(path)
            reset = _processed_counter_state(
                "2026-07-19T00:00:10Z",
                warning=1,
                critical=2,
                crc=3,
            )
            calculator.apply_persistent(reset, reset_store)
            reset_device = reset.resources[0].metrics["accelerator"]["devices"][0]
            self.assertEqual(reset_device["ecc_warning_delta"], 0.0)
            self.assertEqual(reset_device["ecc_critical_delta"], 0.0)
            self.assertEqual(reset_device["crc_error_delta"], 0.0)

    def test_network_counters_emit_device_and_hccs_link_deltas(self):
        baseline_counters = {
            "npu_chip_roce_rx_all_pkt_num": 100,
            "npu_chip_roce_tx_all_pkt_num": 200,
            "npu_chip_roce_rx_err_pkt_num": 1,
            "npu_chip_roce_tx_err_pkt_num": 2,
            "npu_chip_roce_new_pkt_rty_num": 3,
            "npu_chip_roce_out_of_order_num": 4,
            "npu_chip_roce_qp_status_err_num": 5,
            "npu_chip_roce_unexpected_ack_num": 6,
            "npu_chip_roce_verification_err_num": 7,
            "npu_chip_roce_rx_cnp_pkt_num": 8,
            "npu_chip_roce_tx_cnp_pkt_num": 9,
            "npu_chip_info_rx_ecn_num": 10,
            "npu_chip_mac_rx_bad_oct_num": 11,
            "npu_chip_mac_tx_bad_oct_num": 12,
            "npu_chip_mac_rx_bad_pkt_num": 13,
            "npu_chip_mac_tx_bad_pkt_num": 14,
            "npu_chip_info_rx_fcs_num": 15,
            "npu_chip_mac_rx_pause_num": 16,
            "npu_chip_mac_tx_pause_num": 17,
            "npu_chip_mac_rx_pfc_pkt_num": 18,
            "npu_chip_mac_tx_pfc_pkt_num": 19,
            "npu_chip_info_hccs_statistic_info_rx_cnt_1": 1000,
            "npu_chip_info_hccs_statistic_info_tx_cnt_1": 2000,
            "npu_chip_info_hccs_statistic_info_crc_err_cnt_1": 20,
        }
        increments = {
            "npu_chip_roce_rx_all_pkt_num": 20,
            "npu_chip_roce_tx_all_pkt_num": 30,
            "npu_chip_roce_rx_err_pkt_num": 1,
            "npu_chip_roce_tx_err_pkt_num": 2,
            "npu_chip_roce_new_pkt_rty_num": 4,
            "npu_chip_roce_out_of_order_num": 2,
            "npu_chip_roce_qp_status_err_num": 1,
            "npu_chip_roce_unexpected_ack_num": 1,
            "npu_chip_roce_verification_err_num": 0,
            "npu_chip_roce_rx_cnp_pkt_num": 2,
            "npu_chip_roce_tx_cnp_pkt_num": 3,
            "npu_chip_info_rx_ecn_num": 2,
            "npu_chip_mac_rx_bad_oct_num": 5,
            "npu_chip_mac_tx_bad_oct_num": 7,
            "npu_chip_mac_rx_bad_pkt_num": 1,
            "npu_chip_mac_tx_bad_pkt_num": 2,
            "npu_chip_info_rx_fcs_num": 1,
            "npu_chip_mac_rx_pause_num": 4,
            "npu_chip_mac_tx_pause_num": 5,
            "npu_chip_mac_rx_pfc_pkt_num": 6,
            "npu_chip_mac_tx_pfc_pkt_num": 7,
            "npu_chip_info_hccs_statistic_info_rx_cnt_1": 100,
            "npu_chip_info_hccs_statistic_info_tx_cnt_1": 200,
            "npu_chip_info_hccs_statistic_info_crc_err_cnt_1": 2,
        }
        calculator = NpuErrorDeltaCalculator()
        store = ProcessHistoryStore()
        baseline = _processed_network_counter_state(
            "2026-07-19T00:00:00Z", baseline_counters
        )
        calculator.apply_persistent(baseline, store)
        baseline_device = baseline.resources[0].metrics["accelerator"]["devices"][0]
        self.assertEqual(baseline_device["roce_rx_packets_delta"], 0.0)
        self.assertEqual(baseline_device["network_error_delta"], 0.0)
        store.commit()

        current = {
            name: value + increments[name]
            for name, value in baseline_counters.items()
        }
        increment = _processed_network_counter_state(
            "2026-07-19T00:00:05Z", current
        )
        calculator.apply_persistent(increment, store)
        device = increment.resources[0].metrics["accelerator"]["devices"][0]

        self.assertEqual(device["roce_rx_packets_delta"], 20.0)
        self.assertEqual(device["roce_tx_packets_delta"], 30.0)
        self.assertEqual(device["roce_rx_packets_per_second"], 4.0)
        self.assertEqual(device["roce_tx_packets_per_second"], 6.0)
        self.assertEqual(device["roce_rx_error_delta"], 1.0)
        self.assertEqual(device["roce_tx_error_delta"], 2.0)
        self.assertEqual(device["roce_retry_delta"], 4.0)
        self.assertEqual(device["roce_out_of_order_delta"], 2.0)
        self.assertEqual(device["roce_qp_error_delta"], 1.0)
        self.assertEqual(device["roce_cnp_delta"], 5.0)
        self.assertEqual(device["roce_ecn_delta"], 2.0)
        self.assertEqual(device["roce_error_rate"], 6.0)
        self.assertEqual(device["mac_bad_octets_delta"], 12.0)
        self.assertEqual(device["mac_bad_packets_delta"], 3.0)
        self.assertEqual(device["fcs_error_delta"], 1.0)
        self.assertEqual(device["pause_frames_delta"], 9.0)
        self.assertEqual(device["pfc_frames_delta"], 13.0)
        self.assertEqual(device["crc_error_delta"], 2.0)
        self.assertEqual(device["network_error_delta"], 11.0)
        self.assertEqual(device["network_errors_per_second"], 2.2)
        self.assertEqual(device["pause_frames_per_second"], 1.8)
        self.assertEqual(device["pfc_frames_per_second"], 2.6)
        self.assertEqual(device["counter_interval_seconds"], 5.0)
        self.assertEqual(device["network_status"], "Unhealthy")
        self.assertEqual(
            device["hccs_links"],
            [
                {
                    "port_id": 1,
                    "rx_raw": 12.0,
                    "tx_raw": 15.0,
                    "rx_counter_delta": 100.0,
                    "tx_counter_delta": 200.0,
                    "crc_error_delta": 2.0,
                    "rx_counter_per_second": 20.0,
                    "tx_counter_per_second": 40.0,
                    "crc_errors_per_second": 0.4,
                }
            ],
        )
        store.commit()

        reset = _processed_network_counter_state(
            "2026-07-19T00:00:10Z",
            {name: 0 for name in baseline_counters},
        )
        calculator.apply_persistent(reset, store)
        reset_device = reset.resources[0].metrics["accelerator"]["devices"][0]
        self.assertEqual(reset_device["network_error_delta"], 0.0)
        self.assertEqual(reset_device["roce_rx_packets_delta"], 0.0)
        self.assertEqual(reset_device["hccs_links"][0]["crc_error_delta"], 0.0)

    def test_unselected_node_keeps_latest_committed_device_delta(self):
        calculator = NpuErrorDeltaCalculator()
        store = ProcessHistoryStore()
        baseline = _processed_counter_state(
            "2026-07-19T00:00:00Z", warning=0, critical=0, crc=0
        )
        calculator.apply_persistent(baseline, store)
        store.commit()
        changed = _processed_counter_state(
            "2026-07-19T00:00:05Z", warning=0, critical=1, crc=0
        )
        calculator.apply_persistent(changed, store)
        store.commit()

        unselected = _processed_counter_state(
            "2026-07-19T00:00:10Z", warning=0, critical=1, crc=0
        )
        calculator.apply_persistent(
            unselected,
            store,
            observed_resource_ids=set(),
        )

        device = unselected.resources[0].metrics["accelerator"]["devices"][0]
        self.assertEqual(device["ecc_critical_delta"], 1.0)
        self.assertEqual(
            unselected.resources[0].metrics["accelerator"][
                "accelerator_health_status"
            ],
            "Unhealthy",
        )
        self.assertEqual(
            device["error_counter_observed_at"],
            "2026-07-19T00:00:05Z",
        )


if __name__ == "__main__":
    unittest.main()
