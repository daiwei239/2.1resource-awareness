from __future__ import annotations

import re
from typing import Any, Dict, Optional

from app.input.quantity import cpu_cores, gibibytes, numeric


NPU_RESOURCE_MARKERS = ("ascend", "npu")
AVAILABILITY_WEIGHTS = {
    "accelerator": 0.50,
    "cpu": 0.30,
    "memory": 0.20,
}


class NodeStateCalculator:
    """Calculate snapshot fields whose Excel formulas and inputs are explicit."""

    def apply(self, attributes: Dict[str, Any], metrics: Dict[str, Any]) -> None:
        kubernetes = metrics.get("source_data", {}).get("kubernetes", {})
        allocatable = kubernetes.get("allocatable", {}) or {}
        pod_summary = kubernetes.get("pod_summary", {}) or {}

        cpu_allocatable = cpu_cores(allocatable.get("cpu", 0))
        requested_cpu = numeric(pod_summary.get("requested_cpu_cores"))
        self._calculate_cpu_available(metrics, cpu_allocatable, requested_cpu)

        requested_memory = numeric(pod_summary.get("requested_memory_gb"))
        self._calculate_memory_available(
            metrics,
            allocatable,
            requested_memory,
        )

        accelerator_allocatable = self._accelerator_quantity(allocatable)
        requested_accelerators = numeric(pod_summary.get("requested_accelerators"))
        managed_requested_accelerators = numeric(
            pod_summary.get("managed_requested_accelerators")
        )
        external_requested_accelerators = numeric(
            pod_summary.get("external_requested_accelerators")
        )
        self._calculate_accelerator_available(
            attributes,
            metrics,
            accelerator_allocatable,
            requested_accelerators,
            managed_requested_accelerators,
            external_requested_accelerators,
        )

        self._calculate_queue_length(metrics, kubernetes)
        self._calculate_reserved_resources(
            metrics,
            requested_cpu,
            requested_memory,
            requested_accelerators,
        )
        self._calculate_running_tasks(metrics, pod_summary)
        self._calculate_storage_bandwidth(metrics)
        self._calculate_maintenance_state(metrics)

        self.refresh_availability(attributes, metrics)

    def refresh_availability(
        self,
        attributes: Dict[str, Any],
        metrics: Dict[str, Any],
    ) -> None:
        """Recalculate availability after a later health calculation changes."""
        kubernetes = metrics.get("source_data", {}).get("kubernetes", {})
        allocatable = kubernetes.get("allocatable", {}) or {}
        availability_score = self._availability_score(
            attributes,
            metrics,
            cpu_cores(allocatable.get("cpu", 0)),
            self._accelerator_quantity(allocatable),
        )
        if availability_score is not None:
            dynamic = metrics.setdefault("dynamic_state", {})
            dynamic["availability_score"] = availability_score
            dynamic["k8s_scheduling_availability_score"] = availability_score

    def apply_historical_storage_rate(
        self,
        metrics: Dict[str, Any],
        previous: Dict[str, Any],
        attributes: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Calculate host counter rates from the previous completed snapshot."""
        node_exporter = metrics.get("source_data", {}).get("node_exporter", {})
        rate_window = node_exporter.get("rate_window", {}) or {}
        captured_at = numeric(rate_window.get("captured_at_epoch"))
        previous_captured_at = numeric(previous.get("captured_at_epoch"))
        elapsed_seconds = captured_at - previous_captured_at
        if elapsed_seconds <= 0:
            return

        rate_window["elapsed_seconds"] = round(elapsed_seconds, 6)
        rate_window["previous"] = {
            "disk_read_bytes_total": previous.get("disk_read_bytes_total", {}),
            "disk_written_bytes_total": previous.get(
                "disk_written_bytes_total", {}
            ),
            "disk_reads_completed_total": previous.get(
                "disk_reads_completed_total", {}
            ),
            "disk_writes_completed_total": previous.get(
                "disk_writes_completed_total", {}
            ),
            "disk_io_time_seconds_total": previous.get(
                "disk_io_time_seconds_total", {}
            ),
            "network_receive_bytes_total": previous.get(
                "network_receive_bytes_total", {}
            ),
            "network_transmit_bytes_total": previous.get(
                "network_transmit_bytes_total", {}
            ),
        }
        node_exporter["rate_window"] = rate_window
        self._calculate_storage_bandwidth(metrics)
        self._calculate_storage_activity(metrics)
        self._calculate_network_rates(metrics, attributes or {})

    def _calculate_cpu_available(
        self,
        metrics: Dict[str, Any],
        allocatable: float,
        requested: float,
    ) -> None:
        if allocatable > 0:
            cpu = metrics.setdefault("cpu", {})
            available = round(max(0.0, allocatable - requested), 6)
            cpu["cpu_available_cores"] = available
            cpu["cpu_schedulable_available_cores"] = available
            cpu["cpu_allocatable_cores"] = round(allocatable, 6)
            cpu["cpu_requested_cores"] = round(requested, 6)
            if isinstance(cpu.get("cpu_utilization"), (int, float)):
                cpu["cpu_kubernetes_utilization"] = cpu["cpu_utilization"]

    def _calculate_memory_available(
        self,
        metrics: Dict[str, Any],
        allocatable: Dict[str, Any],
        requested_gb: float,
    ) -> None:
        memory = metrics.setdefault("memory", {})
        if not allocatable.get("memory"):
            return
        allocatable_gb = gibibytes(allocatable["memory"])
        available_gb = round(max(0.0, allocatable_gb - requested_gb), 6)
        memory["memory_available_gb"] = available_gb
        memory["memory_schedulable_available_gb"] = available_gb
        memory["memory_allocatable_gb"] = round(allocatable_gb, 6)
        memory["memory_requested_gb"] = round(requested_gb, 6)

    def _calculate_accelerator_available(
        self,
        attributes: Dict[str, Any],
        metrics: Dict[str, Any],
        allocatable: float,
        requested: float,
        managed_requested: float,
        external_requested: float,
    ) -> None:
        accelerator = attributes.get("accelerator", {})
        if accelerator.get("accelerator_type") in (None, "None"):
            return
        state = metrics.setdefault("accelerator", {})
        unallocated = self._integer_if_whole(max(0.0, allocatable - requested))
        state["accelerator_available_count"] = unallocated
        state["accelerator_k8s_unallocated_count"] = unallocated
        state["accelerator_allocatable_count"] = self._integer_if_whole(allocatable)
        state["accelerator_reserved_count"] = self._integer_if_whole(requested)
        state["accelerator_managed_reserved_count"] = self._integer_if_whole(
            managed_requested
        )
        state["accelerator_external_reserved_count"] = self._integer_if_whole(
            external_requested
        )

    def _calculate_queue_length(
        self,
        metrics: Dict[str, Any],
        kubernetes: Dict[str, Any],
    ) -> None:
        if kubernetes.get("volcano_queue_collection_succeeded") is False:
            self._queue_length_from_pending_pods(metrics, kubernetes)
            return
        queues = metrics.setdefault("queue_state", {}).get("source_queues", []) or []
        has_queue_counts = any(
            queue.get(field) not in (None, "")
            for queue in queues
            for field in ("inqueue", "pending")
        )
        if not has_queue_counts:
            self._queue_length_from_pending_pods(metrics, kubernetes)
            return
        queue_state = metrics.setdefault("queue_state", {})
        queue_state["queue_length"] = int(
            sum(
                numeric(queue.get("inqueue")) + numeric(queue.get("pending"))
                for queue in queues
            )
        )
        queue_state["queue_length_source"] = "volcano_queue_status"
        queue_state["queue_scope"] = "cluster"

    def _queue_length_from_pending_pods(
        self,
        metrics: Dict[str, Any],
        kubernetes: Dict[str, Any],
    ) -> None:
        pending = kubernetes.get("business_pending_pod_count")
        if pending in (None, ""):
            observations = (
                kubernetes.get("pod_summary", {}).get(
                    "business_pod_observations",
                    [],
                )
                or []
            )
            pending = sum(
                1
                for pod in observations
                if isinstance(pod, dict) and pod.get("phase") == "Pending"
            )
            scope = "node"
            source = "assigned_pending_business_pods"
        else:
            scope = "cluster"
            source = "pending_business_pods"
        queue_state = metrics.setdefault("queue_state", {})
        # Keep unavailable Volcano details in raw source data, not as null fields
        # in the formal ResourceState fallback result.
        queue_state.pop("source_queues", None)
        queue_state["queue_length"] = int(numeric(pending))
        queue_state["queue_length_source"] = source
        queue_state["queue_scope"] = scope

    def _calculate_reserved_resources(
        self,
        metrics: Dict[str, Any],
        requested_cpu: float,
        requested_memory: float,
        requested_accelerators: float,
    ) -> None:
        metrics.setdefault("queue_state", {})["reserved_resources"] = {
            "cpu_cores": round(requested_cpu, 6),
            "accelerator_count": self._integer_if_whole(requested_accelerators),
            "memory_gb": round(requested_memory, 6),
        }

    def _calculate_running_tasks(
        self,
        metrics: Dict[str, Any],
        pod_summary: Dict[str, Any],
    ) -> None:
        metrics.setdefault("dynamic_state", {})["running_task_count"] = int(
            numeric(pod_summary.get("business_running_pod_count"))
        )
        metrics["dynamic_state"]["managed_pool_pod_count"] = int(
            numeric(pod_summary.get("managed_active_pod_count"))
        )

    def _calculate_storage_bandwidth(self, metrics: Dict[str, Any]) -> None:
        node_exporter = metrics.get("source_data", {}).get("node_exporter", {})
        rate_window = node_exporter.get("rate_window", {}) or {}
        elapsed_seconds = numeric(rate_window.get("elapsed_seconds"))
        patterns = rate_window.get("disk_device_patterns", []) or []
        previous = rate_window.get("previous", {}) or {}
        if elapsed_seconds <= 0 or not patterns or not previous:
            return

        read_rate = self._counter_rate_gbps(
            previous.get("disk_read_bytes_total", {}),
            node_exporter.get("disk_read_bytes_total", {}),
            patterns,
            elapsed_seconds,
        )
        write_rate = self._counter_rate_gbps(
            previous.get("disk_written_bytes_total", {}),
            node_exporter.get("disk_written_bytes_total", {}),
            patterns,
            elapsed_seconds,
        )
        storage = metrics.setdefault("storage", {})
        if read_rate is not None:
            storage["storage_read_bw_gbps"] = read_rate
        if write_rate is not None:
            storage["storage_write_bw_gbps"] = write_rate

    def _calculate_storage_activity(self, metrics: Dict[str, Any]) -> None:
        node_exporter = metrics.get("source_data", {}).get("node_exporter", {})
        rate_window = node_exporter.get("rate_window", {}) or {}
        elapsed_seconds = numeric(rate_window.get("elapsed_seconds"))
        patterns = rate_window.get("disk_device_patterns", []) or []
        previous = rate_window.get("previous", {}) or {}
        if elapsed_seconds <= 0 or not patterns or not previous:
            return

        read_iops = self._counter_rate(
            previous.get("disk_reads_completed_total", {}),
            node_exporter.get("disk_reads_completed_total", {}),
            patterns,
            elapsed_seconds,
        )
        write_iops = self._counter_rate(
            previous.get("disk_writes_completed_total", {}),
            node_exporter.get("disk_writes_completed_total", {}),
            patterns,
            elapsed_seconds,
        )
        io_utilization = self._counter_busy_percent(
            previous.get("disk_io_time_seconds_total", {}),
            node_exporter.get("disk_io_time_seconds_total", {}),
            patterns,
            elapsed_seconds,
        )
        storage = metrics.setdefault("storage", {})
        if read_iops is not None:
            storage["storage_read_iops"] = read_iops
        if write_iops is not None:
            storage["storage_write_iops"] = write_iops
        if io_utilization is not None:
            storage["storage_io_utilization"] = io_utilization
        if any(value is not None for value in (read_iops, write_iops, io_utilization)):
            storage["storage_rate_interval_seconds"] = round(elapsed_seconds, 6)

    def _calculate_network_rates(
        self,
        metrics: Dict[str, Any],
        attributes: Dict[str, Any],
    ) -> None:
        node_exporter = metrics.get("source_data", {}).get("node_exporter", {})
        rate_window = node_exporter.get("rate_window", {}) or {}
        elapsed_seconds = numeric(rate_window.get("elapsed_seconds"))
        interfaces = rate_window.get("network_interfaces", []) or []
        previous = rate_window.get("previous", {}) or {}
        if elapsed_seconds <= 0 or not interfaces or not previous:
            return

        patterns = [re.escape(str(interface)) for interface in interfaces]
        receive_rate = self._counter_rate_gbps(
            previous.get("network_receive_bytes_total", {}),
            node_exporter.get("network_receive_bytes_total", {}),
            patterns,
            elapsed_seconds,
        )
        transmit_rate = self._counter_rate_gbps(
            previous.get("network_transmit_bytes_total", {}),
            node_exporter.get("network_transmit_bytes_total", {}),
            patterns,
            elapsed_seconds,
        )
        if receive_rate is None and transmit_rate is None:
            return

        network = metrics.setdefault("network", {})
        if receive_rate is not None:
            network["network_receive_rate_gbps"] = receive_rate
        if transmit_rate is not None:
            network["network_transmit_rate_gbps"] = transmit_rate
        network["network_rate_interval_seconds"] = round(elapsed_seconds, 6)

        bandwidth = numeric(
            attributes.get("network_capability", {}).get("network_bandwidth_gbps")
        )
        if bandwidth <= 0:
            speeds = node_exporter.get("network_speed_bytes", {}) or {}
            selected = [
                numeric(speeds.get(interface)) * 8 / 1_000_000_000
                for interface in interfaces
                if numeric(speeds.get(interface)) > 0
            ]
            if selected:
                bandwidth = (
                    sum(selected)
                    if rate_window.get("network_bandwidth_mode") == "sum"
                    else max(selected)
                )
        if bandwidth > 0:
            busiest_direction = max(receive_rate or 0.0, transmit_rate or 0.0)
            network["network_saturation_rate"] = round(
                min(max(busiest_direction / bandwidth * 100.0, 0.0), 100.0),
                6,
            )

    def _counter_rate_gbps(
        self,
        previous: Dict[str, Any],
        current: Dict[str, Any],
        patterns: Any,
        elapsed_seconds: float,
    ) -> Optional[float]:
        matched = False
        delta_bytes = 0.0
        for device, current_value in current.items():
            if not any(re.fullmatch(pattern, device) for pattern in patterns):
                continue
            if device not in previous:
                continue
            matched = True
            delta_bytes += max(0.0, numeric(current_value) - numeric(previous[device]))
        if not matched:
            return None
        return round(delta_bytes * 8 / elapsed_seconds / 1_000_000_000, 9)

    def _counter_rate(
        self,
        previous: Dict[str, Any],
        current: Dict[str, Any],
        patterns: Any,
        elapsed_seconds: float,
    ) -> Optional[float]:
        matched = False
        delta = 0.0
        for device, current_value in current.items():
            if not any(re.fullmatch(pattern, device) for pattern in patterns):
                continue
            if device not in previous:
                continue
            matched = True
            delta += max(0.0, numeric(current_value) - numeric(previous[device]))
        if not matched:
            return None
        return round(delta / elapsed_seconds, 6)

    def _counter_busy_percent(
        self,
        previous: Dict[str, Any],
        current: Dict[str, Any],
        patterns: Any,
        elapsed_seconds: float,
    ) -> Optional[float]:
        utilizations = []
        for device, current_value in current.items():
            if not any(re.fullmatch(pattern, device) for pattern in patterns):
                continue
            if device not in previous:
                continue
            delta = max(0.0, numeric(current_value) - numeric(previous[device]))
            utilizations.append(min(delta / elapsed_seconds * 100.0, 100.0))
        return round(max(utilizations), 6) if utilizations else None

    def _calculate_maintenance_state(self, metrics: Dict[str, Any]) -> None:
        node_status = str(metrics.get("node_status") or "Offline")
        maintenance_state = {
            "Ready": "Normal",
            "Draining": "Draining",
            "Fault": "Fault",
            "Offline": "Fault",
        }.get(node_status, "Fault")
        metrics.setdefault("reliability_state", {})[
            "maintenance_state"
        ] = maintenance_state

    def _availability_score(
        self,
        attributes: Dict[str, Any],
        metrics: Dict[str, Any],
        cpu_allocatable: float,
        accelerator_allocatable: float,
    ) -> Optional[float]:
        if metrics.get("node_status") != "Ready":
            return 0.0

        components = []
        cpu_available = numeric(metrics.get("cpu", {}).get("cpu_available_cores"))
        if cpu_allocatable > 0:
            components.append(
                (
                    AVAILABILITY_WEIGHTS["cpu"],
                    min(cpu_available / cpu_allocatable, 1.0),
                )
            )

        memory_total = numeric(attributes.get("memory", {}).get("memory_total_gb"))
        memory_available = numeric(metrics.get("memory", {}).get("memory_available_gb"))
        if memory_total > 0:
            components.append(
                (
                    AVAILABILITY_WEIGHTS["memory"],
                    min(memory_available / memory_total, 1.0),
                )
            )

        if accelerator_allocatable > 0:
            accelerator_available = numeric(
                metrics.get("accelerator", {}).get("accelerator_available_count")
            )
            accelerator_metrics = metrics.get("accelerator", {})
            health_ratios = []
            for field in (
                "accelerator_healthy_count",
                "accelerator_network_healthy_count",
            ):
                if isinstance(accelerator_metrics.get(field), (int, float)):
                    health_ratios.append(
                        min(numeric(accelerator_metrics[field]) / accelerator_allocatable, 1.0)
                    )
            health_ratio = min(health_ratios) if health_ratios else 1.0
            components.append(
                (
                    AVAILABILITY_WEIGHTS["accelerator"],
                    min(accelerator_available / accelerator_allocatable, 1.0)
                    * health_ratio,
                )
            )

        total_weight = sum(weight for weight, _ in components)
        if total_weight <= 0:
            return None
        weighted_ratio = sum(weight * ratio for weight, ratio in components)
        return round(100 * weighted_ratio / total_weight, 6)

    def _accelerator_quantity(self, resources: Dict[str, Any]) -> float:
        for key, value in resources.items():
            if any(marker in key.lower() for marker in NPU_RESOURCE_MARKERS):
                return numeric(value)
        return 0.0

    def _integer_if_whole(self, value: float) -> Any:
        return int(value) if float(value).is_integer() else round(value, 6)


node_state_calculator = NodeStateCalculator()
