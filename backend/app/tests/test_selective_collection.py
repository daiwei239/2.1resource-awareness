from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import urlsplit

from app.schemas.resource_schema import RawResourceRecord, SensedResourceState
from app.services.collection_scheduler import (
    AdaptiveCollectionScheduler,
    CollectionPlan,
    CollectionScope,
)
from app.services.materialized_state_store import MaterializedSensedStateStore
from app.services.npu_polling import NpuPollingPolicy
from app.services.selective_pipeline import SelectiveResourcePipeline
from app.services.snapshot_service import ResourceSnapshotService


def _state(values):
    return SensedResourceState(
        source="test",
        timestamp="2026-07-18T00:00:00Z",
        trace_id="TRACE-TEST",
        resources=[
            RawResourceRecord(id=node_id, type="node", metrics={"value": value})
            for node_id, value in values.items()
        ],
        edges=[],
    )


class SelectiveCollectionTests(unittest.TestCase):
    def test_risky_npu_is_polled_early_and_overdue_npu_gets_priority(self):
        polling = NpuPollingPolicy(2.0, 12.0, 0.85)
        healthy_card = {"device_id": "0", "health_status": "Healthy", "memory_utilization": 5}
        hot_card = {**healthy_card, "memory_utilization": 90}
        polling.observe("stable", 100.0, [healthy_card])
        polling.observe("hot", 100.0, [hot_card])
        polling.mark_attempted(("hot", "stable"), 100.0)
        self.assertEqual(polling.select(("stable", "hot"), 103.0, 1), ("hot",))
        polling.mark_attempted(("hot",), 103.0)
        self.assertEqual(polling.select(("stable", "hot"), 104.0, 1), ())
        self.assertFalse(polling.observe("hot", 100.0, [healthy_card]))
        polling.observe("hot", 110.0, [hot_card])
        self.assertEqual(polling.select(("stable", "hot"), 112.0, 1), ("stable",))

    def test_scheduler_can_collect_hosts_without_querying_stable_npu(self):
        current = [datetime(2026, 7, 18, tzinfo=timezone.utc)]
        polling = NpuPollingPolicy(2.0, 12.0, 0.85)
        scheduler = AdaptiveCollectionScheduler(
            top_fraction=1.0, npu_polling=polling, clock=lambda: current[0]
        )
        nodes = ("hot", "stable")
        initial = scheduler.next_plan(nodes, {}, {}, nodes)
        scheduler.mark_completed(initial)
        for node, usage in zip(nodes, (90, 5)):
            polling.observe(node, current[0].timestamp(), [
                {"device_id": "0", "health_status": "Healthy", "memory_utilization": usage}
            ])
        current[0] += timedelta(seconds=3)
        plan = scheduler.next_plan(nodes, {}, {}, nodes)
        self.assertEqual(plan.targets_for(CollectionScope.NPU_METRICS), ("hot",))
        self.assertEqual(plan.targets_for(CollectionScope.NODE_METRICS), nodes)
        polling.mark_attempted(("hot",), current[0].timestamp())
        current[0] += timedelta(seconds=1)
        next_plan = scheduler.next_plan(nodes, {}, {}, nodes)
        self.assertNotIn(CollectionScope.NPU_METRICS, next_plan.scopes)

    def test_live_entry_point_queries_only_due_npu_and_publishes_card_health(self):
        initial = _state({"hot": 1, "stable": 2})
        for resource in initial.resources:
            resource.attributes.update({
                "cluster_id": "C-AI-01",
                "cluster_type": "AI",
                "cpu": {"cpu_arch": "aarch64", "cpu_model": "Kunpeng", "cpu_total_cores": 8},
                "memory": {"memory_total_gb": 16},
                "storage": {"shared_storage_access": False},
                "network_capability": {"network_bandwidth_gbps": 10},
                "software": {"os_version": "Linux", "runtime_stack": []},
                "accelerator": {"accelerator_type": "NPU", "accelerator_total_count": 1, "accelerator_vendor": "Huawei"},
                "source": {"node_internal_ip": "192.0.2.1" if resource.id == "hot" else "192.0.2.2"},
            })
            resource.metrics.update({
                "cpu": {"cpu_available_cores": 6, "cpu_utilization": 25},
                "memory": {"memory_available_gb": 12},
                "queue_state": {"queue_length": 0},
                "dynamic_state": {"running_task_count": 0, "availability_score": 0.8},
                "accelerator": {"accelerator_available_count": 1},
            })
        now = datetime.now(timezone.utc)
        clock = [now]
        calls = []
        failed_node = set()
        unavailable_endpoints = set()
        hold_host_scrape = threading.Event()
        host_started = threading.Event()
        release_host = threading.Event()

        def exporter_text(_adapter, url, _timeout, _verify_tls):
            endpoint = urlsplit(url)
            calls.append((endpoint.hostname, endpoint.port))
            if endpoint.port == 9100:
                if hold_host_scrape.is_set():
                    host_started.set()
                    if not release_host.wait(5):
                        raise TimeoutError("Test host scrape was not released")
                return "node_load1 0.5\n"
            if endpoint.hostname in unavailable_endpoints:
                raise TimeoutError("Exporter unavailable")
            health = int(endpoint.hostname not in failed_node)
            used = 58 if endpoint.hostname == "192.0.2.1" else 3
            labels = '{id="0",model_name="Ascend910"}'
            return (
                f"npu_chip_info_health_status{labels} {health}\n"
                f"npu_chip_info_hbm_total_memory{labels} 64\n"
                f"npu_chip_info_hbm_used_memory{labels} {used}\n"
            )

        with TemporaryDirectory() as directory:
            root = Path(directory)
            config = root / "config.json"
            config.write_text(json.dumps({
                "adaptive_sensing": {"top_node_fraction": 1.0},
                "interfaces": [
                    {"type": "kubernetes"},
                    {"type": "node_exporter"},
                    {"type": "npu_exporter", "hbm_value_unit": "gib"},
                ],
            }), encoding="utf-8")
            service = ResourceSnapshotService(
                collection_config=config, output_dir=root / "outputs", history_file=root / "history.json"
            )
            service._default_runner()
            pipeline = service._selective_pipeline
            assert pipeline is not None
            pipeline.scheduler._clock = lambda: clock[0]

            with (
                patch("app.input.resource_input.KubernetesResourceAdapter") as kubernetes,
                patch("app.input.adapters.prometheus_adapter.PrometheusResourceAdapter._request_text", new=exporter_text),
                patch("app.services.selective_pipeline.time", side_effect=lambda: clock[0].timestamp()),
                patch("app.input.adapters.prometheus_adapter.time", side_effect=lambda: clock[0].timestamp() + 0.01),
                patch.object(pipeline, "_schedule_network_probe"),
            ):
                kubernetes.return_value.collect.side_effect = lambda: initial.model_copy(deep=True)
                self.assertTrue(service.refresh())
                self.assertCountEqual(calls, [
                    (host, port) for host in ("192.0.2.1", "192.0.2.2") for port in (9100, 8082)
                ])
                calls.clear()
                failed_node.add("192.0.2.1")
                clock[0] = now + timedelta(seconds=3)
                self.assertTrue(service.refresh())
                self.assertCountEqual(calls, [("192.0.2.1", 9100), ("192.0.2.2", 9100), ("192.0.2.1", 8082)])
                snapshot = service.latest()
                self.assertEqual(snapshot["resource_profile"]["message_type"], "ResourceProfile")
                self.assertEqual(snapshot["resource_state"]["message_type"], "ResourceState")
                self.assertEqual(snapshot["resource_topology"]["message_type"], "ResourceTopology")
                nodes = snapshot["resource_state"]["payload"]["nodes"]
                health = [device["health_status"] for node in nodes for device in node["accelerator"]["devices"]]
                self.assertCountEqual(health, ["Healthy", "Unhealthy"])
                self.assertEqual(len(pipeline.observed_npu_normalized_node_ids() or ()), 1)

                observations_before = pipeline.npu_polling.observations.copy()
                freshness_before = pipeline.store.status()["source_freshness"]["hot"]["npu_metrics"]
                unavailable_endpoints.add("192.0.2.1")
                clock[0] = now + timedelta(seconds=6)
                calls.clear()
                self.assertTrue(service.refresh())
                self.assertCountEqual(calls, [
                    (host, port) for host in ("192.0.2.1", "192.0.2.2") for port in (9100, 8082)
                ])
                self.assertEqual(pipeline.npu_polling.observations["hot"], observations_before["hot"])
                self.assertEqual(pipeline.store.status()["source_freshness"]["hot"]["npu_metrics"], freshness_before)
                self.assertGreater(
                    pipeline.npu_polling.observations["stable"].observed_at,
                    observations_before["stable"].observed_at,
                )

                unavailable_endpoints.clear()
                failed_node.clear()
                clock[0] = now + timedelta(seconds=7)
                hold_host_scrape.set()
                finished = []
                regular = threading.Thread(target=lambda: finished.append(service.refresh()), daemon=True)
                regular.start()
                try:
                    self.assertTrue(host_started.wait(2))
                    clock[0] = now + timedelta(seconds=8)
                    started = time.monotonic()
                    service.request_refresh({"resource": "NpuFault", "node_name": "hot"})
                    while time.monotonic() - started < 2:
                        fast_snapshot = service.latest()
                        if fast_snapshot["refresh_status"]["collection_plan"]["npu_fast_refresh"]["published"]:
                            break
                        time.sleep(0.01)
                    self.assertTrue(regular.is_alive(), "Normal scrape must still be waiting")
                    fresh_nodes = fast_snapshot["resource_state"]["payload"]["nodes"]
                    self.assertTrue(all(
                        device["health_status"] == "Healthy"
                        for node in fresh_nodes for device in node["accelerator"]["devices"]
                    ))
                finally:
                    release_host.set()
                    regular.join(5)
                self.assertEqual(finished, [False])
                self.assertEqual(service.latest()["snapshot_time"], fast_snapshot["snapshot_time"])

    def test_scheduler_selects_highest_priority_raw_node(self):
        scheduler = AdaptiveCollectionScheduler(
            top_fraction=0.34,
            full_calibration_interval_seconds=300,
        )
        initial = scheduler.next_plan([], {}, {})
        scheduler.mark_completed(initial)

        plan = scheduler.next_plan(
            ("raw-a", "raw-b", "raw-c"),
            {"N-1": "raw-a", "N-2": "raw-b", "N-3": "raw-c"},
            {"node_priorities": {"N-1": 0.1, "N-2": 0.9, "N-3": 0.2}},
        )

        self.assertFalse(plan.full_calibration)
        self.assertEqual(plan.resource_ids, ("raw-b", "raw-a"))
        self.assertIn(CollectionScope.NPU_METRICS, plan.scopes)

    def test_materialized_store_preserves_unselected_nodes(self):
        store = MaterializedSensedStateStore()
        store.replace(
            _state({"raw-a": 1, "raw-b": 2}),
            (scope for scope in ("full", "node_metrics")),
        )
        store.merge(_state({"raw-b": 9}), ("npu_metrics",))

        values = {resource.id: resource.metrics["value"] for resource in store.snapshot().resources}
        self.assertEqual(values, {"raw-a": 1, "raw-b": 9})
        freshness = store.status()["source_freshness"]
        self.assertIn("full", freshness["raw-a"])
        self.assertIn("full", freshness["raw-b"])
        self.assertIn("node_metrics", freshness["raw-a"])
        self.assertIn("node_metrics", freshness["raw-b"])
        self.assertNotIn("npu_metrics", freshness["raw-a"])
        self.assertIn("npu_metrics", freshness["raw-b"])

    def test_partial_deep_merge_preserves_omitted_static_fields(self):
        initial = SensedResourceState(
            source="test",
            timestamp="2026-07-18T00:00:00Z",
            trace_id="TRACE-INITIAL",
            resources=[
                RawResourceRecord(
                    id="raw-a",
                    type="node",
                    attributes={
                        "cpu": {"cpu_model": "Kunpeng", "cpu_arch": "aarch64"},
                        "region": "south",
                    },
                    metrics={"cpu": {"utilization": 12.0, "cores": 64}},
                )
            ],
            edges=[],
        )
        partial = SensedResourceState(
            source="kubernetes",
            timestamp="2026-07-18T00:00:01Z",
            trace_id="TRACE-PARTIAL",
            resources=[
                RawResourceRecord(
                    id="raw-a",
                    type="node",
                    attributes={"cpu": {"cpu_arch": "arm64"}},
                    metrics={"cpu": {"utilization": 23.0}},
                )
            ],
            edges=[],
        )
        store = MaterializedSensedStateStore()
        store.replace(initial, ("full",))

        candidate = store.preview_merge(partial)
        candidate_resource = candidate.resources[0]
        committed_resource = store.snapshot().resources[0]
        self.assertEqual(candidate_resource.attributes["cpu"]["cpu_model"], "Kunpeng")
        self.assertEqual(candidate_resource.attributes["cpu"]["cpu_arch"], "arm64")
        self.assertEqual(candidate_resource.metrics["cpu"]["cores"], 64)
        self.assertEqual(candidate_resource.metrics["cpu"]["utilization"], 23.0)
        self.assertEqual(committed_resource.attributes["cpu"]["cpu_arch"], "aarch64")
        self.assertEqual(committed_resource.metrics["cpu"]["utilization"], 12.0)

        store.merge(partial, ("kubernetes_dynamic",))
        merged = store.snapshot().resources[0]
        self.assertEqual(merged.attributes["cpu"]["cpu_model"], "Kunpeng")
        self.assertEqual(merged.metrics["cpu"]["cores"], 64)
        self.assertEqual(merged.metrics["cpu"]["utilization"], 23.0)

    def test_baseline_delta_merge_preserves_concurrent_main_refresh(self):
        baseline = SensedResourceState(
            source="test",
            timestamp="2026-07-18T00:00:00Z",
            trace_id="TRACE-BASELINE",
            resources=[
                RawResourceRecord(
                    id="raw-a",
                    type="node",
                    metrics={
                        "cpu": {"utilization": 10.0},
                        "network": {"network_latency_ms": 1.0},
                    },
                )
            ],
            edges=[],
        )
        main_partial = baseline.model_copy(deep=True)
        main_partial.resources[0].metrics["cpu"]["utilization"] = 20.0
        network_partial = baseline.model_copy(deep=True)
        network_partial.resources[0].metrics["network"]["network_latency_ms"] = 2.0

        store = MaterializedSensedStateStore()
        store.replace(baseline, ("full",))
        store.merge_delta(baseline, main_partial, ("node_metrics",))
        store.merge_delta(baseline, network_partial, ("icmp",))

        merged = store.snapshot().resources[0]
        self.assertEqual(merged.metrics["cpu"]["utilization"], 20.0)
        self.assertEqual(merged.metrics["network"]["network_latency_ms"], 2.0)

    def test_failed_partial_output_does_not_commit_candidate_state(self):
        initial = SensedResourceState(
            source="test",
            timestamp="2026-07-18T00:00:00Z",
            trace_id="TRACE-INITIAL",
            resources=[
                RawResourceRecord(
                    id="raw-a",
                    type="node",
                    attributes={"cpu": {"cpu_model": "Kunpeng"}},
                    metrics={"cpu": {"utilization": 12.0}},
                )
            ],
            edges=[],
        )
        partial = SensedResourceState(
            source="kubernetes",
            timestamp="2026-07-18T00:00:01Z",
            trace_id="TRACE-PARTIAL",
            resources=[
                RawResourceRecord(
                    id="raw-a",
                    type="node",
                    attributes={"cpu": {}},
                    metrics={"cpu": {"utilization": 99.0}},
                )
            ],
            edges=[],
        )
        plan = CollectionPlan(
            resource_ids=("raw-a",),
            scopes=frozenset({CollectionScope.KUBERNETES_DYNAMIC}),
            reason="kubernetes_node_modified",
        )
        pipeline = SelectiveResourcePipeline.__new__(SelectiveResourcePipeline)
        pipeline.enabled = True
        pipeline.npu_polling = None
        pipeline._commit_lock = threading.RLock()
        pipeline._fast_revision = 0
        pipeline.store = MaterializedSensedStateStore()
        pipeline.store.replace(initial, ("full",))
        pipeline.scheduler = Mock()
        pipeline._normalized_to_raw = {}
        pipeline._last_plan = None
        pipeline._next_plan = Mock(return_value=plan)

        with (
            patch(
                "app.services.selective_pipeline.resource_input_layer.collect_partial",
                return_value=partial,
            ),
            patch(
                "app.services.selective_pipeline.resource_process_layer.normalize",
                return_value=SimpleNamespace(resources=[]),
            ),
            patch(
                "app.services.selective_pipeline.resource_output_layer.build_outputs",
                side_effect=ValueError("output validation failed"),
            ),
        ):
            with self.assertRaisesRegex(ValueError, "output validation failed"):
                pipeline.run(
                    collection_config=Path("unused.json"),
                    output_dir=Path("unused-output"),
                    history_file=Path("unused-history.json"),
                )

        committed = pipeline.store.snapshot().resources[0]
        self.assertEqual(committed.attributes["cpu"]["cpu_model"], "Kunpeng")
        self.assertEqual(committed.metrics["cpu"]["utilization"], 12.0)
        pipeline.scheduler.mark_completed.assert_not_called()

    def test_network_probes_run_on_their_own_interval(self):
        now = datetime(2026, 7, 19, tzinfo=timezone.utc)
        current = [now]
        scheduler = AdaptiveCollectionScheduler(
            top_fraction=0.5,
            full_calibration_interval_seconds=300,
            network_probe_interval_seconds=30,
            clock=lambda: current[0],
        )
        initial = scheduler.next_plan([], {}, {})
        scheduler.mark_completed(initial)
        mapping = {"N-1": "raw-a", "N-2": "raw-b"}
        status = {"node_priorities": {"N-1": 0.8, "N-2": 0.1}}

        fast_plan = scheduler.next_plan(("raw-a", "raw-b"), mapping, status)
        self.assertNotIn(CollectionScope.ICMP, fast_plan.scopes)
        self.assertNotIn(CollectionScope.TCP_LATENCY, fast_plan.scopes)

        network_plan = scheduler.next_network_plan(("raw-a", "raw-b"))
        self.assertIsNotNone(network_plan)
        assert network_plan is not None
        self.assertEqual(network_plan.resource_ids, ("raw-a", "raw-b"))
        self.assertEqual(network_plan.scopes, scheduler.NETWORK_SCOPES)
        self.assertIsNone(scheduler.next_network_plan(("raw-a", "raw-b")))

        current[0] += timedelta(seconds=31)
        next_network_plan = scheduler.next_network_plan(("raw-a", "raw-b"))
        self.assertIsNotNone(next_network_plan)

    def test_async_network_probe_does_not_block_or_overwrite_newer_metrics(self):
        baseline = SensedResourceState(
            source="test",
            timestamp="2026-07-18T00:00:00Z",
            trace_id="TRACE-BASELINE",
            resources=[
                RawResourceRecord(
                    id="raw-a",
                    type="node",
                    metrics={
                        "cpu": {"utilization": 10.0},
                        "network": {"network_latency_ms": 1.0},
                    },
                )
            ],
            edges=[],
        )
        network_partial = baseline.model_copy(deep=True)
        network_partial.resources[0].metrics["network"]["network_latency_ms"] = 2.0
        main_partial = baseline.model_copy(deep=True)
        main_partial.resources[0].metrics["cpu"]["utilization"] = 20.0
        plan = CollectionPlan(
            resource_ids=("raw-a",),
            scopes=AdaptiveCollectionScheduler.NETWORK_SCOPES,
            reason="periodic_network_probe",
        )
        started = threading.Event()
        release = threading.Event()
        refreshed = threading.Event()

        pipeline = SelectiveResourcePipeline.__new__(SelectiveResourcePipeline)
        pipeline.store = MaterializedSensedStateStore()
        pipeline.store.replace(baseline, ("full",))
        pipeline.scheduler = Mock()
        pipeline.scheduler.next_network_plan.return_value = plan
        pipeline._network_refresh_callback = refreshed.set
        pipeline._network_lock = threading.RLock()
        pipeline._network_worker = None
        pipeline._network_last_started_at = None
        pipeline._network_last_completed_at = None
        pipeline._network_last_error = None
        pipeline._network_resource_count = 0
        pipeline._closed = False

        def collect_network(*_args, **_kwargs):
            started.set()
            release.wait(timeout=2.0)
            return network_partial

        with patch(
            "app.services.selective_pipeline.resource_input_layer.collect_partial",
            side_effect=collect_network,
        ):
            before = time.monotonic()
            self.assertTrue(pipeline._schedule_network_probe(Path("unused.json")))
            self.assertLess(time.monotonic() - before, 0.2)
            self.assertTrue(started.wait(timeout=1.0))
            pipeline.store.merge_delta(
                baseline,
                main_partial,
                ("node_metrics",),
            )
            release.set()
            self.assertTrue(refreshed.wait(timeout=2.0))
            assert pipeline._network_worker is not None
            pipeline._network_worker.join(timeout=2.0)

        merged = pipeline.store.snapshot().resources[0]
        self.assertEqual(merged.metrics["cpu"]["utilization"], 20.0)
        self.assertEqual(merged.metrics["network"]["network_latency_ms"], 2.0)
        pipeline.scheduler.mark_network_completed.assert_called_once_with(success=True)
        self.assertIsNone(pipeline._network_status()["last_error"])

    def test_failed_async_network_probe_keeps_last_good_state(self):
        baseline = SensedResourceState(
            source="test",
            timestamp="2026-07-18T00:00:00Z",
            trace_id="TRACE-BASELINE",
            resources=[
                RawResourceRecord(
                    id="raw-a",
                    type="node",
                    metrics={"network": {"network_latency_ms": 1.0}},
                )
            ],
            edges=[],
        )
        plan = CollectionPlan(
            resource_ids=("raw-a",),
            scopes=AdaptiveCollectionScheduler.NETWORK_SCOPES,
            reason="periodic_network_probe",
        )
        refreshed = Mock()
        pipeline = SelectiveResourcePipeline.__new__(SelectiveResourcePipeline)
        pipeline.store = MaterializedSensedStateStore()
        pipeline.store.replace(baseline, ("full",))
        pipeline.scheduler = Mock()
        pipeline.scheduler.next_network_plan.return_value = plan
        pipeline._network_refresh_callback = refreshed
        pipeline._network_lock = threading.RLock()
        pipeline._network_worker = None
        pipeline._network_last_started_at = None
        pipeline._network_last_completed_at = None
        pipeline._network_last_error = None
        pipeline._network_resource_count = 0
        pipeline._closed = False

        with (
            patch(
                "app.services.selective_pipeline.resource_input_layer.collect_partial",
                side_effect=RuntimeError("network unavailable"),
            ),
            patch("app.services.selective_pipeline.LOGGER.exception"),
        ):
            self.assertTrue(pipeline._schedule_network_probe(Path("unused.json")))
            assert pipeline._network_worker is not None
            pipeline._network_worker.join(timeout=2.0)

        current = pipeline.store.snapshot().resources[0]
        self.assertEqual(current.metrics["network"]["network_latency_ms"], 1.0)
        self.assertIn("network unavailable", pipeline._network_status()["last_error"])
        refreshed.assert_not_called()
        pipeline.scheduler.mark_network_completed.assert_called_once_with(success=False)


if __name__ == "__main__":
    unittest.main()
