from __future__ import annotations

import unittest
from types import SimpleNamespace

from app.services.kubernetes_event_trigger import KubernetesEventTrigger


def _node(
    *,
    name: str = "node-a",
    ready: str = "True",
    heartbeat: str = "2026-07-19T00:00:00Z",
):
    return SimpleNamespace(
        metadata=SimpleNamespace(
            uid=f"{name}-uid",
            name=name,
            labels={"node-role.kubernetes.io/worker": ""},
            generation=1,
            deletion_timestamp=None,
            resource_version=heartbeat,
            managed_fields=[heartbeat],
        ),
        spec=SimpleNamespace(unschedulable=False, taints=[]),
        status=SimpleNamespace(
            conditions=[
                SimpleNamespace(
                    type="Ready",
                    status=ready,
                    reason="KubeletReady",
                    last_heartbeat_time=heartbeat,
                    last_transition_time=heartbeat,
                )
            ],
            capacity={"cpu": "64"},
            allocatable={"cpu": "63"},
            addresses=[],
            node_info=SimpleNamespace(
                kernel_version="5.10",
                os_image="Linux",
                container_runtime_version="containerd://1.7",
                kubelet_version="v1.30",
            ),
        ),
    )


class KubernetesEventTriggerTests(unittest.TestCase):
    def setUp(self):
        self.events = []
        self.trigger = KubernetesEventTrigger(
            collection_config=None,
            callback=self.events.append,
            debounce_seconds=0,
        )

    def test_npu_fault_watch_uses_device_plugin_node_and_bypasses_pod_debounce(self):
        self.trigger.npu_fault_namespace = "mindx-dl"
        self.trigger.debounce_seconds = 60
        self.trigger._included_node_names = frozenset({"node-a"})
        event = SimpleNamespace(
            metadata=SimpleNamespace(uid="fault-1"),
            reporting_component="device-plugin",
            reason="Occur",
            message="NPU fault",
            source=SimpleNamespace(host="node-a"),
        )
        self.assertTrue(self.trigger._is_meaningful_event("NpuFault", "ADDED", event))
        self.assertFalse(self.trigger._is_meaningful_event("NpuFault", "MODIFIED", event))
        self.trigger._handle_event("Pod", "ADDED", "node-a")
        self.trigger._handle_event("NpuFault", "ADDED", self.trigger._event_node_name("NpuFault", event))
        self.assertEqual([entry["resource"] for entry in self.events], ["Pod", "NpuFault"])
        event.reason = "Recovery"
        self.assertTrue(self.trigger._is_meaningful_event("NpuFault", "MODIFIED", event))
        self.assertFalse(self.trigger._is_meaningful_event("NpuFault", "DELETED", event))
        event.source.host = "node-b"
        self.assertFalse(self.trigger._is_meaningful_event("NpuFault", "ADDED", event))

    def test_node_heartbeat_only_modified_event_is_ignored(self):
        self.trigger._seed_fingerprints("Node", [_node()])

        meaningful = self.trigger._is_meaningful_event(
            "Node",
            "MODIFIED",
            _node(heartbeat="2026-07-19T00:00:10Z"),
        )

        self.assertFalse(meaningful)

    def test_node_condition_change_is_meaningful(self):
        self.trigger._seed_fingerprints("Node", [_node()])

        meaningful = self.trigger._is_meaningful_event(
            "Node",
            "MODIFIED",
            _node(ready="False", heartbeat="2026-07-19T00:00:10Z"),
        )

        self.assertTrue(meaningful)

    def test_new_pod_added_event_is_meaningful(self):
        pod = SimpleNamespace(
            metadata=SimpleNamespace(
                uid="pod-uid-1",
                name="workload-a",
                namespace="demo4",
                labels={},
                generation=1,
                deletion_timestamp=None,
            ),
            spec=SimpleNamespace(node_name="node-a"),
            status=SimpleNamespace(
                phase="Pending",
                reason=None,
                conditions=[],
                init_container_statuses=[],
                container_statuses=[],
            ),
        )

        self.assertTrue(self.trigger._is_meaningful_event("Pod", "ADDED", pod))

    def test_node_outside_configured_resource_scope_is_ignored(self):
        self.trigger._included_node_names = frozenset({"node-a"})

        self.assertFalse(
            self.trigger._is_meaningful_event(
                "Node",
                "ADDED",
                _node(name="node-b"),
            )
        )

    def test_pod_on_node_outside_configured_resource_scope_is_ignored(self):
        self.trigger._included_node_names = frozenset({"node-a"})
        pod = SimpleNamespace(
            metadata=SimpleNamespace(uid="pod-b", name="workload-b"),
            spec=SimpleNamespace(node_name="node-b"),
        )

        self.assertFalse(self.trigger._is_meaningful_event("Pod", "ADDED", pod))

    def test_unassigned_pod_is_outside_strict_node_resource_scope(self):
        self.trigger._included_node_names = frozenset({"node-a"})
        pod = SimpleNamespace(
            metadata=SimpleNamespace(
                uid="pod-pending",
                name="workload-pending",
                namespace="demo4",
                labels={},
                generation=1,
                deletion_timestamp=None,
            ),
            spec=SimpleNamespace(node_name=None),
            status=SimpleNamespace(
                phase="Pending",
                reason=None,
                conditions=[],
                init_container_statuses=[],
                container_statuses=[],
            ),
        )

        self.assertFalse(self.trigger._is_meaningful_event("Pod", "ADDED", pod))

    def test_watch_queries_are_scoped_to_each_included_node(self):
        calls = []

        def list_node(**kwargs):
            calls.append(("Node", kwargs))
            return SimpleNamespace(items=[])

        def list_pods(**kwargs):
            calls.append(("Pod", kwargs))
            return SimpleNamespace(items=[])

        self.trigger._included_node_names = frozenset({"node-a", "node-b"})
        core_api = SimpleNamespace(
            list_node=list_node,
            list_pod_for_all_namespaces=list_pods,
        )

        for _resource_name, _scope_name, list_fn in self.trigger._watch_resources(
            core_api
        ):
            list_fn(timeout_seconds=30)

        self.assertCountEqual(
            calls,
            [
                ("Node", {"field_selector": "metadata.name=node-a", "timeout_seconds": 30}),
                ("Pod", {"field_selector": "spec.nodeName=node-a", "timeout_seconds": 30}),
                ("Node", {"field_selector": "metadata.name=node-b", "timeout_seconds": 30}),
                ("Pod", {"field_selector": "spec.nodeName=node-b", "timeout_seconds": 30}),
            ],
        )


if __name__ == "__main__":
    unittest.main()
