from __future__ import annotations

import unittest

from app.process.normalizer import ResourceProcessLayer
from app.schemas.resource_schema import ProcessedResourceRecord, RawTopologyEdge


def _resource(config=None) -> ProcessedResourceRecord:
    return ProcessedResourceRecord(
        id="node-a",
        type="node",
        attributes={"link_cost_scoring": config or {}},
        metrics={},
        normalized_metrics={},
    )


def _edge(latency_ms, bandwidth_gbps) -> RawTopologyEdge:
    return RawTopologyEdge(
        edge_id="edge-a-b",
        source="node-a",
        target="node-b",
        relation_type="RoCE",
        latency_ms=latency_ms,
        bandwidth_gbps=bandwidth_gbps,
    )


class LinkCostScoringTests(unittest.TestCase):
    def test_default_score_uses_70_percent_latency_and_30_percent_bandwidth(self):
        edge = _edge(0.5, 100.0)

        ResourceProcessLayer()._apply_link_cost_scores([_resource()], [edge])

        self.assertEqual(edge.weight, 7.0)

    def test_score_clamps_components_to_zero_through_one(self):
        edge = _edge(10.0, 50.0)

        ResourceProcessLayer()._apply_link_cost_scores([_resource()], [edge])

        self.assertEqual(edge.weight, 85.0)

    def test_missing_latency_keeps_score_empty(self):
        edge = _edge(None, 100.0)

        ResourceProcessLayer()._apply_link_cost_scores([_resource()], [edge])

        self.assertIsNone(edge.weight)

    def test_scoring_can_be_disabled(self):
        edge = _edge(0.5, 100.0)

        ResourceProcessLayer()._apply_link_cost_scores(
            [_resource({"enabled": False})],
            [edge],
        )

        self.assertIsNone(edge.weight)


if __name__ == "__main__":
    unittest.main()
