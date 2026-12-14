from __future__ import annotations

from copy import deepcopy
from typing import Any, Dict

from app.process.history_store import ProcessHistoryStore
from app.schemas.resource_schema import ProcessedResourceState


IGNORED_CPU_MODES = {"guest", "guest_nice"}


class HostRuntimeMetricCalculator:
    """Calculate live host CPU deltas and runtime memory on every fast refresh."""

    def apply(
        self,
        state: ProcessedResourceState,
        history_store: ProcessHistoryStore,
    ) -> None:
        next_by_cluster: Dict[str, Dict[str, Any]] = {}
        for resource in state.resources:
            cluster_id = str(resource.attributes.get("cluster_id") or "kubernetes")
            if cluster_id not in next_by_cluster:
                next_by_cluster[cluster_id] = history_store.host_counter_state(cluster_id)
            self._apply_resource(resource, next_by_cluster[cluster_id])

        for cluster_id, counter_state in next_by_cluster.items():
            history_store.stage_host_counter_state(cluster_id, counter_state)

    def _apply_resource(self, resource: Any, counter_state: Dict[str, Any]) -> None:
        source = resource.metrics.get("source_data", {}).get("node_exporter", {})
        if not isinstance(source, dict):
            return

        self._apply_memory(resource.metrics, source)

        current_modes = source.get("cpu_seconds_by_mode")
        observed_epoch = source.get("observed_at_epoch")
        if not isinstance(current_modes, dict) or not current_modes:
            return
        if not isinstance(observed_epoch, (int, float)):
            return

        node_id = str(resource.attributes.get("node_id") or resource.id)
        previous = counter_state.get(node_id, {})
        previous_modes = previous.get("cpu_seconds_by_mode", {})
        previous_epoch = previous.get("observed_at_epoch")

        normalized_modes = {
            str(mode): float(value)
            for mode, value in current_modes.items()
            if isinstance(value, (int, float))
        }
        counter_state[node_id] = {
            "cpu_seconds_by_mode": deepcopy(normalized_modes),
            "observed_at_epoch": float(observed_epoch),
            "observed_at": source.get("observed_at"),
        }

        if not isinstance(previous_modes, dict) or not previous_modes:
            return
        if not isinstance(previous_epoch, (int, float)):
            return
        elapsed_seconds = float(observed_epoch) - float(previous_epoch)
        if elapsed_seconds <= 0:
            return

        deltas: Dict[str, float] = {}
        for mode, current in normalized_modes.items():
            if mode in IGNORED_CPU_MODES:
                continue
            old = previous_modes.get(mode)
            if not isinstance(old, (int, float)) or current < float(old):
                return
            deltas[mode] = current - float(old)
        total_delta = sum(deltas.values())
        if total_delta <= 0:
            return

        idle_delta = deltas.get("idle", 0.0)
        utilization = min(max((total_delta - idle_delta) / total_delta * 100.0, 0.0), 100.0)
        cpu = resource.metrics.setdefault("cpu", {})
        cpu["cpu_runtime_utilization"] = round(utilization, 6)
        # Preserve the established contract while making its value truly live.
        cpu["cpu_utilization"] = round(utilization, 6)
        cpu["cpu_runtime_sample_interval_seconds"] = round(elapsed_seconds, 6)
        cpu["cpu_runtime_observed_at"] = source.get("observed_at")
        source["runtime_delta"] = {
            "elapsed_seconds": round(elapsed_seconds, 6),
            "cpu_seconds_by_mode": {
                mode: round(value, 6) for mode, value in deltas.items()
            },
        }

    def _apply_memory(self, metrics: Dict[str, Any], source: Dict[str, Any]) -> None:
        total = source.get("memory_total_bytes")
        available = source.get("memory_available_bytes")
        if not isinstance(total, (int, float)) or float(total) <= 0:
            return
        if not isinstance(available, (int, float)):
            return
        total_gb = float(total) / (1024**3)
        available_gb = min(max(float(available) / (1024**3), 0.0), total_gb)
        memory = metrics.setdefault("memory", {})
        memory["memory_runtime_total_gb"] = round(total_gb, 6)
        memory["memory_runtime_available_gb"] = round(available_gb, 6)
        memory["memory_runtime_utilization"] = round(
            (total_gb - available_gb) / total_gb * 100.0,
            6,
        )
        memory["memory_runtime_observed_at"] = source.get("observed_at")


host_runtime_metric_calculator = HostRuntimeMetricCalculator()
