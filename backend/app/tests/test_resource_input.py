from __future__ import annotations

import threading
import time
import unittest
from types import SimpleNamespace

from app.input.resource_input import ResourceInputLayer
from app.schemas.resource_schema import RawResourceRecord, SensedResourceState


def _state() -> SensedResourceState:
    return SensedResourceState(
        source="test",
        timestamp="2026-07-18T00:00:00Z",
        trace_id="TRACE-TEST",
        resources=[
            RawResourceRecord(
                id="node-a",
                type="node",
                attributes={"shared": {"value": "base"}},
                metrics={"collection_errors": ["base-error"]},
            )
        ],
        edges=[],
    )


class ResourceInputLayerTests(unittest.TestCase):
    def test_parallel_enrich_runs_interfaces_concurrently_and_merges_in_order(self):
        layer = ResourceInputLayer()
        state = _state()
        interfaces = [
            SimpleNamespace(type="first"),
            SimpleNamespace(type="second"),
        ]
        barrier = threading.Barrier(2)

        def enrich(interface, branch, _core_api):
            barrier.wait(timeout=1)
            if interface.type == "first":
                time.sleep(0.05)
            resource = branch.resources[0]
            resource.attributes["shared"]["value"] = interface.type
            resource.attributes[interface.type] = True
            resource.attributes.setdefault("software", {})[
                interface.type
            ] = f"{interface.type}-version"
            resource.attributes.setdefault("runtime_stack", []).append(
                interface.type
            )
            resource.metrics["collection_errors"].append(
                f"{interface.type}-error"
            )
            return branch

        layer._enrich_interface = enrich  # type: ignore[method-assign]
        layer._parallel_enrich(state, interfaces, core_api=None)

        resource = state.resources[0]
        self.assertTrue(resource.attributes["first"])
        self.assertTrue(resource.attributes["second"])
        self.assertEqual(resource.attributes["shared"]["value"], "second")
        self.assertEqual(
            resource.attributes["software"],
            {
                "first": "first-version",
                "second": "second-version",
            },
        )
        self.assertEqual(resource.attributes["runtime_stack"], ["first", "second"])
        self.assertEqual(
            resource.metrics["collection_errors"],
            ["base-error", "first-error", "second-error"],
        )

    def test_merge_rejects_unknown_resources(self):
        layer = ResourceInputLayer()
        target = _state()
        base = target.model_copy(deep=True)
        enriched = target.model_copy(deep=True)
        enriched.resources[0].id = "unknown-node"

        with self.assertRaisesRegex(ValueError, "unknown resource"):
            layer._merge_enriched_state(target, base, enriched)


if __name__ == "__main__":
    unittest.main()
