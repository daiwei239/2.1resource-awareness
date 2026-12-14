from __future__ import annotations

import unittest
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

from app.input.adapters.kubernetes_adapter import KubernetesResourceAdapter
from app.input.adapters.prometheus_adapter import PrometheusResourceAdapter
from app.input.config import (
    KubernetesInterfaceConfig,
    ManagedResourcePoolConfig,
    NodeExporterInterfaceConfig,
    ResourceCollectionConfig,
)
from app.process.history_store import ProcessHistoryStore
from app.process.host_runtime_metric_calculator import HostRuntimeMetricCalculator
from app.process.managed_resource_pool_calculator import ManagedResourcePoolCalculator
from app.schemas.resource_schema import ProcessedResourceRecord, ProcessedResourceState


def _processed_host(cpu_modes, observed_epoch, *, available=40.0, total=100.0):
    return ProcessedResourceState(
        source="test",
        timestamp="2026-07-22T00:00:00Z",
        processed_at="2026-07-22T00:00:00Z",
        trace_id="TRACE-POOL",
        resources=[
            ProcessedResourceRecord(
                id="192.0.2.166",
                type="physical_server",
                attributes={"cluster_id": "C-AI-01", "node_id": "N-C01-0001"},
                metrics={
                    "cpu": {"cpu_utilization": 1.0},
                    "memory": {"memory_available_gb": 1.0},
                    "source_data": {
                        "node_exporter": {
                            "cpu_seconds_by_mode": cpu_modes,
                            "observed_at_epoch": observed_epoch,
                            "observed_at": "2026-07-22T00:00:00Z",
                            "memory_available_bytes": available * 1024**3,
                            "memory_total_bytes": total * 1024**3,
                        }
                    },
                },
                normalized_metrics={},
            )
        ],
        edges=[],
    )


class ManagedPoolInputTests(unittest.TestCase):
    def _adapter(self):
        interface = KubernetesInterfaceConfig(
            type="kubernetes", included_node_names=["192.0.2.166"]
        )
        config = ResourceCollectionConfig(
            interfaces=[interface],
            managed_resource_pool=ManagedResourcePoolConfig(
                enabled=True,
                namespace="demo4",
                pod_label_selector="app=demo4-ssh",
                included_node_names=["192.0.2.166", "192.0.2.167"],
            ),
        )
        return KubernetesResourceAdapter(config, interface)

    def test_managed_pool_nodes_extend_legacy_kubernetes_allowlist(self):
        self.assertEqual(
            self._adapter()._included_node_names(),
            ["192.0.2.166", "192.0.2.167"],
        )

    def test_active_requests_are_split_between_managed_and_external_pods(self):
        pods = [
            {
                "metadata": {
                    "namespace": "demo4",
                    "name": "demo4-ssh-a",
                    "labels": {"app": "demo4-ssh"},
                },
                "spec": {
                    "nodeName": "192.0.2.166",
                    "containers": [
                        {
                            "resources": {
                                "requests": {"cpu": "2", "huawei.com/Ascend910": "16"}
                            }
                        }
                    ],
                },
                "status": {"phase": "Running"},
            },
            {
                "metadata": {"namespace": "jobs", "name": "external"},
                "spec": {
                    "nodeName": "192.0.2.166",
                    "containers": [
                        {
                            "resources": {
                                "requests": {"cpu": "1", "huawei.com/Ascend910": "2"}
                            }
                        }
                    ],
                },
                "status": {"phase": "Running"},
            },
            {
                "metadata": {"namespace": "jobs", "name": "completed"},
                "spec": {
                    "nodeName": "192.0.2.166",
                    "containers": [
                        {"resources": {"requests": {"huawei.com/Ascend910": "16"}}}
                    ],
                },
                "status": {"phase": "Succeeded"},
            },
        ]

        summary = self._adapter()._pod_summaries(pods)["192.0.2.166"]

        self.assertEqual(summary["requested_accelerators"], 18)
        self.assertEqual(summary["managed_requested_accelerators"], 16)
        self.assertEqual(summary["external_requested_accelerators"], 2)
        self.assertEqual(summary["managed_running_pod_count"], 1)
        self.assertEqual(summary["managed_pods"][0]["pod_name"], "demo4-ssh-a")


class RuntimeMetricTests(unittest.TestCase):
    def test_cpu_counter_delta_and_runtime_memory_are_independent_of_k8s_requests(self):
        store = ProcessHistoryStore()
        calculator = HostRuntimeMetricCalculator()
        first = _processed_host({"idle": 100.0, "user": 100.0}, 1000.0)
        calculator.apply(first, store)
        store.commit()

        second = _processed_host({"idle": 110.0, "user": 120.0}, 1010.0)
        calculator.apply(second, store)
        cpu = second.resources[0].metrics["cpu"]
        memory = second.resources[0].metrics["memory"]

        self.assertAlmostEqual(cpu["cpu_runtime_utilization"], 66.666667)
        self.assertEqual(cpu["cpu_utilization"], cpu["cpu_runtime_utilization"])
        self.assertEqual(cpu["cpu_runtime_sample_interval_seconds"], 10.0)
        self.assertEqual(memory["memory_runtime_available_gb"], 40.0)
        self.assertEqual(memory["memory_runtime_utilization"], 60.0)

    def test_managed_pool_marks_idle_and_active_dies_without_aggregating_them(self):
        resource = ProcessedResourceRecord(
            id="192.0.2.166",
            type="physical_server",
            attributes={"node_id": "N-C01-0001"},
            metrics={
                "accelerator": {
                    "devices": [
                        {
                            "device_id": "D-0",
                            "source_pod_name": "demo4-ssh-a",
                            "source_namespace": "demo4",
                            "process_count": 0,
                            "processes": [
                                {
                                    "namespace": "demo4",
                                    "pod_name": "demo4-ssh-a",
                                }
                            ],
                            "health_status": "Healthy",
                            "memory_total_gb": 32.0,
                            "memory_free_gb": 30.0,
                        },
                        {
                            "device_id": "D-1",
                            "process_count": 1,
                            "health_status": "Healthy",
                            "memory_total_gb": 32.0,
                            "memory_free_gb": 4.0,
                        },
                    ]
                },
                "dynamic_state": {},
                "source_data": {
                    "kubernetes": {
                        "pod_summary": {
                            "managed_requested_accelerators": 2,
                            "external_requested_accelerators": 0,
                            "managed_pods": [
                                {
                                    "namespace": "demo4",
                                    "pod_name": "demo4-ssh-a",
                                }
                            ],
                        }
                    }
                },
            },
            normalized_metrics={},
        )

        ManagedResourcePoolCalculator().apply(resource)

        accelerator = resource.metrics["accelerator"]
        self.assertEqual(accelerator["managed_pool_total_count"], 2)
        self.assertEqual(accelerator["managed_pool_process_attached_count"], 1)
        self.assertEqual(accelerator["managed_pool_unattached_count"], 1)
        self.assertEqual(accelerator["managed_pool_compute_busy_count"], 0)
        self.assertEqual(accelerator["managed_pool_compute_idle_count"], 2)
        self.assertEqual(accelerator["managed_pool_runtime_active_count"], 0)
        self.assertEqual(accelerator["managed_pool_runtime_idle_count"], 2)
        self.assertEqual(len(accelerator["devices"]), 2)
        self.assertEqual(accelerator["devices"][1]["ownership_source"], "kubernetes_full_node_request")
        self.assertFalse(accelerator["devices"][0]["process_attached"])
        self.assertFalse(accelerator["devices"][0]["runtime_active"])
        self.assertTrue(accelerator["devices"][1]["process_attached"])
        self.assertFalse(accelerator["devices"][1]["compute_busy"])
        self.assertTrue(accelerator["devices"][1]["compute_idle"])
        self.assertEqual(
            resource.metrics["dynamic_state"]["availability_score_mode"],
            "managed_pool_runtime",
        )

    def test_prometheus_parser_preserves_exporter_timestamp(self):
        adapter = PrometheusResourceAdapter(NodeExporterInterfaceConfig(type="node_exporter"))
        package = ModuleType("prometheus_client")
        parser = ModuleType("prometheus_client.parser")
        parser.text_string_to_metric_families = lambda _text: [
            SimpleNamespace(
                samples=[
                    SimpleNamespace(
                        name="node_load1",
                        labels={"instance": "node-a"},
                        value=1.5,
                        timestamp=1721600000000,
                    )
                ]
            )
        ]
        package.parser = parser
        with patch.dict(
            sys.modules,
            {"prometheus_client": package, "prometheus_client.parser": parser},
        ):
            parsed = adapter._parse_prometheus_text("ignored")
        self.assertEqual(parsed["node_load1"][0]["timestamp"], 1721600000000.0)


if __name__ == "__main__":
    unittest.main()
