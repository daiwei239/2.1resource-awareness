import unittest

from app.process.physical_card_mapper import PhysicalCardMapper
from app.process.normalizer import ResourceProcessLayer
from app.schemas.resource_schema import RawResourceRecord, SensedResourceState


class PhysicalCardMapperTest(unittest.TestCase):
    def setUp(self):
        self.mapper = PhysicalCardMapper()

    def test_adds_card_relationship_without_aggregating_devices(self):
        attributes = {
            "accelerator": {
                "accelerator_total_count": 16,
                "physical_card_total_count": 8,
                "allocation_units_per_physical_card": 2,
            }
        }
        metrics = {
            "accelerator": {
                "devices": [
                    {
                        "source_device_id": str(index),
                        "utilization": index * 5,
                        "memory_used_gb": index + 1,
                    }
                    for index in range(16)
                ]
            }
        }

        self.mapper.apply(attributes, metrics)

        devices = metrics["accelerator"]["devices"]
        self.assertEqual(len(devices), 16)
        self.assertEqual(devices[0]["physical_card_id"], "0")
        self.assertEqual(devices[0]["die_index_on_card"], 0)
        self.assertEqual(devices[1]["physical_card_id"], "0")
        self.assertEqual(devices[1]["die_index_on_card"], 1)
        self.assertEqual(devices[2]["physical_card_id"], "1")
        self.assertEqual(devices[15]["physical_card_id"], "7")
        self.assertEqual(devices[15]["die_index_on_card"], 1)
        self.assertEqual(devices[15]["utilization"], 75)
        self.assertNotIn("physical_cards", metrics["accelerator"])

    def test_does_not_guess_mapping_without_explicit_profile(self):
        attributes = {"accelerator": {"accelerator_total_count": 16}}
        metrics = {
            "accelerator": {
                "devices": [
                    {
                        "source_device_id": "0",
                        "physical_card_id": "stale",
                        "die_index_on_card": 9,
                    }
                ]
            }
        }

        self.mapper.apply(attributes, metrics)

        device = metrics["accelerator"]["devices"][0]
        self.assertNotIn("physical_card_id", device)
        self.assertNotIn("die_index_on_card", device)

    def test_ignores_allocation_units_outside_declared_card_count(self):
        attributes = {
            "accelerator": {
                "physical_card_total_count": 8,
                "allocation_units_per_physical_card": 2,
            }
        }
        metrics = {
            "accelerator": {
                "devices": [
                    {"source_device_id": "15"},
                    {"source_device_id": "16"},
                ]
            }
        }

        self.mapper.apply(attributes, metrics)

        devices = metrics["accelerator"]["devices"]
        self.assertEqual(devices[0]["physical_card_id"], "7")
        self.assertNotIn("physical_card_id", devices[1])

    def test_process_layer_adds_relationship_to_existing_device_output(self):
        state = SensedResourceState(
            source="test",
            timestamp="2026-07-21T00:00:00Z",
            trace_id="TRACE-PHYSICAL-CARD",
            resources=[
                RawResourceRecord(
                    id="192.0.2.166",
                    type="node",
                    attributes={
                        "cluster_id": "C-AI-01",
                        "cluster_type": "AI",
                        "node_role": "compute",
                        "cpu": {
                            "cpu_arch": "aarch64",
                            "cpu_model": "Kunpeng",
                            "cpu_total_cores": 1,
                        },
                        "accelerator": {
                            "accelerator_type": "NPU",
                            "accelerator_total_count": 16,
                            "physical_card_total_count": 8,
                            "allocation_units_per_physical_card": 2,
                        },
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
                                {"source_device_id": "0", "utilization": 10},
                                {"source_device_id": "1", "utilization": 20},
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
        self.assertEqual(devices[0]["physical_card_id"], "0")
        self.assertEqual(devices[0]["die_index_on_card"], 0)
        self.assertEqual(devices[1]["physical_card_id"], "0")
        self.assertEqual(devices[1]["die_index_on_card"], 1)
        self.assertEqual(devices[0]["utilization"], 10)


if __name__ == "__main__":
    unittest.main()
