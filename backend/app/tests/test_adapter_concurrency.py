from __future__ import annotations

import threading
import unittest
from types import SimpleNamespace

from app.input.adapters.kubernetes_adapter import KubernetesResourceAdapter
from app.input.adapters.node_exporter_pod_adapter import (
    NodeExporterPodResourceAdapter,
)
from app.input.config import (
    KubernetesInterfaceConfig,
    NodeExporterPodInterfaceConfig,
    ResourceCollectionConfig,
)
from app.schemas.resource_schema import RawResourceRecord, SensedResourceState


class KubernetesConcurrencyTests(unittest.TestCase):
    def test_base_api_collections_run_concurrently(self):
        interface = KubernetesInterfaceConfig(type="kubernetes")
        config = ResourceCollectionConfig(interfaces=[interface])
        adapter = KubernetesResourceAdapter(config, interface)
        barrier = threading.Barrier(5)

        def concurrent_result(value):
            barrier.wait(timeout=1)
            return value

        adapter._ensure_clients = lambda: None  # type: ignore[method-assign]
        adapter._collect_nodes = lambda: concurrent_result([])  # type: ignore[method-assign]
        adapter._collect_pods = lambda: concurrent_result([])  # type: ignore[method-assign]
        adapter._collect_node_metrics = lambda: concurrent_result({})  # type: ignore[method-assign]
        adapter._collect_volcano_queues = lambda: concurrent_result([])  # type: ignore[method-assign]
        adapter._collect_shared_storage_access = (  # type: ignore[method-assign]
            lambda: concurrent_result(False)
        )

        state = adapter.collect()

        self.assertEqual(state.resources, [])

    def test_node_allowlist_limits_resource_discovery(self):
        interface = KubernetesInterfaceConfig(
            type="kubernetes",
            included_node_names=["192.0.2.166", "192.0.2.167"],
        )
        config = ResourceCollectionConfig(interfaces=[interface])
        read_names = []

        def read_node(*, name):
            read_names.append(name)
            return {"metadata": {"name": name}}

        core_api = SimpleNamespace(read_node=read_node)
        adapter = KubernetesResourceAdapter(config, interface, core_api=core_api)
        adapter._serialize = lambda item: item  # type: ignore[method-assign]

        nodes = adapter._collect_nodes()

        self.assertEqual(
            [node["metadata"]["name"] for node in nodes],
            ["192.0.2.166", "192.0.2.167"],
        )
        self.assertCountEqual(read_names, ["192.0.2.166", "192.0.2.167"])

    def test_pod_collection_queries_only_included_nodes(self):
        interface = KubernetesInterfaceConfig(
            type="kubernetes",
            included_node_names=["192.0.2.166", "192.0.2.167"],
        )
        config = ResourceCollectionConfig(interfaces=[interface])
        selectors = []

        def list_pods(*, field_selector):
            selectors.append(field_selector)
            return SimpleNamespace(items=[])

        adapter = KubernetesResourceAdapter(
            config,
            interface,
            core_api=SimpleNamespace(list_pod_for_all_namespaces=list_pods),
        )

        self.assertEqual(adapter._collect_pods(), [])
        self.assertCountEqual(
            selectors,
            ["spec.nodeName=192.0.2.166", "spec.nodeName=192.0.2.167"],
        )

    def test_metrics_collection_gets_only_included_nodes(self):
        interface = KubernetesInterfaceConfig(
            type="kubernetes",
            included_node_names=["192.0.2.166", "192.0.2.167"],
        )
        config = ResourceCollectionConfig(interfaces=[interface])
        requested = []

        def get_metric(*, group, version, plural, name):
            requested.append(name)
            return {"metadata": {"name": name}, "usage": {"cpu": "1"}}

        adapter = KubernetesResourceAdapter(
            config,
            interface,
            custom_api=SimpleNamespace(get_cluster_custom_object=get_metric),
        )

        metrics = adapter._collect_node_metrics()

        self.assertEqual(set(metrics), {"192.0.2.166", "192.0.2.167"})
        self.assertCountEqual(requested, ["192.0.2.166", "192.0.2.167"])


class NodeExporterPodConcurrencyTests(unittest.TestCase):
    def test_facts_and_tcp_latency_run_concurrently(self):
        config = NodeExporterPodInterfaceConfig(
            type="node_exporter_pod",
            tcp_latency_enabled=True,
        )
        adapter = NodeExporterPodResourceAdapter(
            config,
            core_api=object(),
            stream_fn=object(),
        )
        state = SensedResourceState(
            source="test",
            timestamp="2026-07-18T00:00:00Z",
            trace_id="TRACE-TEST",
            resources=[
                RawResourceRecord(
                    id="node-a",
                    type="node",
                    attributes={"topology": {"topology_neighbors": ["node-b"]}},
                    metrics={},
                )
            ],
            edges=[],
        )
        barrier = threading.Barrier(2)
        adapter._pods_by_node = lambda _node_names: {  # type: ignore[method-assign]
            "node-a": {"name": "exporter-a", "container": "exporter"}
        }

        def collect_facts(_jobs):
            barrier.wait(timeout=1)
            return [({"numa_nodes": []}, None)]

        def collect_latency(target_state, _pods):
            barrier.wait(timeout=1)
            target_state.resources[0].metrics.setdefault("source_data", {}).setdefault(
                "node_exporter_pod", {}
            )["tcp_link_latency"] = {"targets": {}}

        adapter._collect_facts = collect_facts  # type: ignore[method-assign]
        adapter._collect_tcp_link_latencies = collect_latency  # type: ignore[method-assign]

        result = adapter.enrich(state)
        source = result.resources[0].metrics["source_data"]["node_exporter_pod"]

        self.assertEqual(source["numa_nodes"], [])
        self.assertEqual(source["tcp_link_latency"], {"targets": {}})


if __name__ == "__main__":
    unittest.main()
