import unittest

from show_sensing_results import _expected_resources, build_scientific_dataset


class ScientificVisualizationDatasetTest(unittest.TestCase):
    def test_dataset_calculates_timeliness_and_structural_accuracy(self):
        config = {
            "managed_resource_pool": {"included_node_names": ["node-a"]},
            "node_profile_overrides": {
                "node-a": {
                    "accelerator": {
                        "physical_card_total_count": 1,
                        "allocation_units_per_physical_card": 2,
                    }
                }
            },
        }
        devices = [
            {
                "device_id": str(index),
                "source_device_id": str(index),
                "physical_card_id": "0",
                "die_index_on_card": index,
                "utilization": 0.0,
                "aicore_utilization": 0.0,
                "memory_total_gb": 32.0,
                "memory_used_gb": 2.0,
                "memory_free_gb": 30.0,
                "health_status": "Healthy",
                "network_status": "Healthy",
                "process_attached": False,
                "compute_busy": False,
                "compute_idle": True,
                "managed_by_scheduler": True,
            }
            for index in range(2)
        ]
        node = {
            "node_id": "N-C01-0001",
            "node_status": "Ready",
            "cpu": {
                "cpu_runtime_utilization": 5.0,
                "cpu_runtime_observed_at": "2026-07-22T00:00:00+00:00",
                "cpu_schedulable_available_cores": 8.0,
            },
            "memory": {
                "memory_runtime_available_gb": 64.0,
                "memory_runtime_utilization": 20.0,
                "memory_runtime_observed_at": "2026-07-22T00:00:00+00:00",
            },
            "accelerator": {
                "accelerator_k8s_unallocated_count": 0,
                "managed_pool_total_count": 2,
                "managed_pool_compute_busy_count": 0,
                "managed_pool_compute_idle_count": 2,
                "managed_pool_process_attached_count": 0,
                "managed_pool_unattached_count": 2,
                "observed_at": "2026-07-22T00:00:00+00:00",
                "sample_age_seconds": 0.5,
                "devices": devices,
            },
        }
        snapshots = [
            {
                "snapshot_id": f"snapshot-{index}",
                "snapshot_time": f"2026-07-22T00:00:0{index}+00:00",
                "resource_state": {"payload": {"nodes": [node]}},
            }
            for index in range(2)
        ]
        requests = [
            {
                "elapsed_seconds": float(index),
                "requested_at": f"2026-07-22T00:00:0{index}+00:00",
                "request_duration_seconds": 0.01 * (index + 1),
                "http_status": 200,
                "snapshot_age_seconds": 0.25,
            }
            for index in range(2)
        ]

        dataset = build_scientific_dataset(requests, snapshots, config)
        metrics = dataset["metrics"]

        self.assertEqual(
            _expected_resources(config, snapshots),
            {"nodes": 1, "physical_cards": 1, "npu_dies": 2},
        )
        self.assertEqual(metrics["request_success_rate_percent"], 100.0)
        self.assertEqual(metrics["snapshot_interval_seconds"]["mean"], 1.0)
        self.assertEqual(metrics["accuracy"]["resource_coverage_percent"], 100.0)
        self.assertEqual(metrics["accuracy"]["required_field_completeness_percent"], 100.0)
        self.assertEqual(metrics["accuracy"]["internal_consistency_percent"], 100.0)
        self.assertEqual(sorted(dataset["dies"]["N-C01-0001"]), ["0", "1"])
        self.assertEqual(
            dataset["dies"]["N-C01-0001"]["1"][0]["physical_card_id"], "0"
        )


if __name__ == "__main__":
    unittest.main()
