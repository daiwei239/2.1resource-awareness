from __future__ import annotations

from math import floor
from statistics import fmean, median
from typing import Any, Dict, Iterable, List, Optional

from app.input.quantity import numeric
from app.process.derived_metric_calculator import derived_metric_calculator
from app.process.history_store import ProcessHistoryStore
from app.process.node_state_calculator import node_state_calculator
from app.process.quality_checker import sanitize_realtime_metrics
from app.schemas.resource_schema import ProcessedResourceState


HISTORY_WARMUP_SAMPLES = 10


class HistoricalMetricCalculator:
    """Calculate fields that require a rolling history of collection snapshots."""

    def apply(
        self,
        state: ProcessedResourceState,
        history_store: ProcessHistoryStore,
    ) -> None:
        if not state.resources:
            return

        cluster_id = str(
            state.resources[0].attributes.get("cluster_id") or "unknown-cluster"
        )
        history = history_store.cluster(cluster_id)
        previous_snapshots = list(history.get("snapshots", []))
        sample_count = int(history.get("sample_count", 0))
        current_counter_baselines = self._current_counter_baselines(state)
        self._apply_storage_rates(state, previous_snapshots)
        current_pressure_inputs = derived_metric_calculator.apply_historical_pressure(
            state,
            previous_snapshots,
        )
        current_pods = self._current_pod_observations(state)
        current_energy = self._current_energy_raw(state)
        for resource in state.resources:
            node_state_calculator.refresh_availability(
                resource.attributes,
                resource.metrics,
            )

        self._apply_expected_wait(state, previous_snapshots, sample_count)
        self._apply_fragmentation(state, previous_snapshots, sample_count)
        self._apply_energy_efficiency(
            state,
            previous_snapshots,
            current_energy,
            sample_count,
        )
        self._apply_failure_rate(state, previous_snapshots, current_pods)

        for resource in state.resources:
            sanitize_realtime_metrics(resource.metrics)

        history_store.stage(
            cluster_id,
            {
                "timestamp": state.timestamp,
                "pods": current_pods,
                "energy_raw_by_node": current_energy,
                "counter_baselines_by_node": current_counter_baselines,
                "pressure_inputs_by_node": current_pressure_inputs,
            },
        )

    def _apply_storage_rates(
        self,
        state: ProcessedResourceState,
        snapshots: List[Dict[str, Any]],
    ) -> None:
        if not snapshots:
            return
        previous_by_node = (
            snapshots[-1].get("counter_baselines_by_node")
            or snapshots[-1].get("disk_counters_by_node")
            or {}
        )
        for resource in state.resources:
            node_id = str(resource.attributes.get("node_id") or resource.id)
            previous = previous_by_node.get(node_id)
            if isinstance(previous, dict):
                node_state_calculator.apply_historical_storage_rate(
                    resource.metrics,
                    previous,
                    resource.attributes,
                )

    def _current_counter_baselines(
        self,
        state: ProcessedResourceState,
    ) -> Dict[str, Dict[str, Any]]:
        counters: Dict[str, Dict[str, Any]] = {}
        for resource in state.resources:
            source = (
                resource.metrics.get("source_data", {}).get("node_exporter", {})
                or {}
            )
            rate_window = source.get("rate_window", {}) or {}
            captured_at = rate_window.get("captured_at_epoch")
            if not isinstance(captured_at, (int, float)):
                continue
            node_id = str(resource.attributes.get("node_id") or resource.id)
            counters[node_id] = {
                "captured_at_epoch": float(captured_at),
                "disk_read_bytes_total": dict(
                    source.get("disk_read_bytes_total", {}) or {}
                ),
                "disk_written_bytes_total": dict(
                    source.get("disk_written_bytes_total", {}) or {}
                ),
                "disk_reads_completed_total": dict(
                    source.get("disk_reads_completed_total", {}) or {}
                ),
                "disk_writes_completed_total": dict(
                    source.get("disk_writes_completed_total", {}) or {}
                ),
                "disk_io_time_seconds_total": dict(
                    source.get("disk_io_time_seconds_total", {}) or {}
                ),
                "network_receive_bytes_total": dict(
                    source.get("network_receive_bytes_total", {}) or {}
                ),
                "network_transmit_bytes_total": dict(
                    source.get("network_transmit_bytes_total", {}) or {}
                ),
            }
        return counters

    def _apply_expected_wait(
        self,
        state: ProcessedResourceState,
        snapshots: List[Dict[str, Any]],
        sample_count: int,
    ) -> None:
        if sample_count < HISTORY_WARMUP_SAMPLES:
            for resource in state.resources:
                resource.metrics.setdefault("queue_state", {})[
                    "expected_wait_time_s"
                ] = 0.0
            return

        observations = self._deduplicated_pods(snapshots[-HISTORY_WARMUP_SAMPLES:])
        cluster_waits = self._wait_values(observations)
        waits_by_node: Dict[str, List[float]] = {}
        for pod in observations:
            wait = pod.get("wait_time_seconds")
            if isinstance(wait, (int, float)):
                waits_by_node.setdefault(str(pod.get("node_id", "")), []).append(
                    float(wait)
                )

        for resource in state.resources:
            node_id = str(resource.attributes.get("node_id") or resource.id)
            values = waits_by_node.get(node_id) or cluster_waits
            expected = round(fmean(values), 6) if values else 0.0
            resource.metrics.setdefault("queue_state", {})[
                "expected_wait_time_s"
            ] = expected

    def _apply_fragmentation(
        self,
        state: ProcessedResourceState,
        snapshots: List[Dict[str, Any]],
        sample_count: int,
    ) -> None:
        if sample_count < HISTORY_WARMUP_SAMPLES:
            return
        observations = self._deduplicated_pods(snapshots[-HISTORY_WARMUP_SAMPLES:])
        reference = self._reference_task(observations)
        if not reference:
            return

        capacities = [self._available_resources(resource.metrics) for resource in state.resources]
        theoretical = self._placement_count(
            {
                key: sum(capacity[key] for capacity in capacities)
                for key in ("cpu_cores", "memory_gb", "accelerator_count")
            },
            reference,
        )
        if theoretical <= 0:
            return
        actual = sum(self._placement_count(capacity, reference) for capacity in capacities)
        score = round(
            max(0.0, min(100.0, 100.0 * (1.0 - actual / theoretical))),
            6,
        )
        for resource in state.resources:
            resource.metrics.setdefault("dynamic_state", {})[
                "resource_fragmentation_score"
            ] = score

    def _apply_energy_efficiency(
        self,
        state: ProcessedResourceState,
        snapshots: List[Dict[str, Any]],
        current_energy: Dict[str, float],
        sample_count: int,
    ) -> None:
        if sample_count < HISTORY_WARMUP_SAMPLES:
            return
        for resource in state.resources:
            node_id = str(resource.attributes.get("node_id") or resource.id)
            current = current_energy.get(node_id)
            if current is None:
                continue
            baselines = [
                float(snapshot.get("energy_raw_by_node", {}).get(node_id))
                for snapshot in snapshots[-HISTORY_WARMUP_SAMPLES:]
                if isinstance(
                    snapshot.get("energy_raw_by_node", {}).get(node_id),
                    (int, float),
                )
                and float(snapshot["energy_raw_by_node"][node_id]) >= 0
            ]
            if not baselines:
                continue
            baseline = fmean(baselines)
            if baseline <= 0:
                continue
            resource.metrics.setdefault("energy_state", {})[
                "energy_efficiency_score"
            ] = round(max(0.0, min(100.0, 100.0 * current / baseline)), 6)

    def _apply_failure_rate(
        self,
        state: ProcessedResourceState,
        snapshots: List[Dict[str, Any]],
        current_pods: List[Dict[str, Any]],
    ) -> None:
        window = list(snapshots[-(HISTORY_WARMUP_SAMPLES - 1) :])
        window.append({"pods": current_pods})
        observations = self._deduplicated_pods(window)
        ended_by_node: Dict[str, List[Dict[str, Any]]] = {}
        for pod in observations:
            if pod.get("phase") not in ("Succeeded", "Failed"):
                continue
            ended_by_node.setdefault(str(pod.get("node_id", "")), []).append(pod)

        for resource in state.resources:
            node_id = str(resource.attributes.get("node_id") or resource.id)
            ended = ended_by_node.get(node_id, [])
            if not ended:
                continue
            failures = sum(1 for pod in ended if pod.get("phase") == "Failed")
            resource.metrics.setdefault("reliability_state", {})[
                "failure_rate_recent"
            ] = round(failures / len(ended), 6)

    def _current_pod_observations(
        self, state: ProcessedResourceState
    ) -> List[Dict[str, Any]]:
        observations: List[Dict[str, Any]] = []
        for resource in state.resources:
            node_id = str(resource.attributes.get("node_id") or resource.id)
            pods = (
                resource.metrics.get("source_data", {})
                .get("kubernetes", {})
                .get("pod_summary", {})
                .get("business_pod_observations", [])
                or []
            )
            for pod in pods:
                if not isinstance(pod, dict):
                    continue
                observation = dict(pod)
                observation["node_id"] = node_id
                observations.append(observation)
        return observations

    def _current_energy_raw(self, state: ProcessedResourceState) -> Dict[str, float]:
        values: Dict[str, float] = {}
        for resource in state.resources:
            utilization_value = resource.metrics.get("accelerator", {}).get(
                "accelerator_utilization"
            )
            power_value = resource.metrics.get("energy_state", {}).get(
                "power_current_w"
            )
            if not isinstance(utilization_value, (int, float)) or not isinstance(
                power_value, (int, float)
            ):
                continue
            utilization = max(0.0, float(utilization_value))
            power = float(power_value)
            if power <= 0:
                continue
            node_id = str(resource.attributes.get("node_id") or resource.id)
            values[node_id] = utilization / power
        return values

    def _deduplicated_pods(
        self, snapshots: Iterable[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        by_uid: Dict[str, Dict[str, Any]] = {}
        for snapshot in snapshots:
            for pod in snapshot.get("pods", []) or []:
                if not isinstance(pod, dict):
                    continue
                uid = str(pod.get("uid") or "")
                if uid:
                    by_uid[uid] = pod
        return list(by_uid.values())

    def _wait_values(self, observations: Iterable[Dict[str, Any]]) -> List[float]:
        return [
            float(pod["wait_time_seconds"])
            for pod in observations
            if isinstance(pod.get("wait_time_seconds"), (int, float))
        ]

    def _reference_task(
        self, observations: List[Dict[str, Any]]
    ) -> Dict[str, float]:
        candidates = [
            pod
            for pod in observations
            if isinstance(pod.get("requests"), dict)
            and any(numeric(value) > 0 for value in pod["requests"].values())
        ]
        accelerator_candidates = [
            pod
            for pod in candidates
            if numeric(pod["requests"].get("accelerator_count")) > 0
        ]
        if accelerator_candidates:
            candidates = accelerator_candidates
        if not candidates:
            return {}
        reference = {}
        for field in ("cpu_cores", "memory_gb", "accelerator_count"):
            values = [numeric(pod["requests"].get(field)) for pod in candidates]
            positive_values = [value for value in values if value > 0]
            reference[field] = median(positive_values) if positive_values else 0.0
        return reference

    def _available_resources(self, metrics: Dict[str, Any]) -> Dict[str, float]:
        return {
            "cpu_cores": numeric(metrics.get("cpu", {}).get("cpu_available_cores")),
            "memory_gb": numeric(metrics.get("memory", {}).get("memory_available_gb")),
            "accelerator_count": numeric(
                metrics.get("accelerator", {}).get("accelerator_available_count")
            ),
        }

    def _placement_count(
        self,
        capacity: Dict[str, float],
        reference: Dict[str, float],
    ) -> int:
        ratios = [
            capacity[field] / request
            for field, request in reference.items()
            if request > 0
        ]
        if not ratios:
            return 0
        return max(0, floor(min(ratios)))


historical_metric_calculator = HistoricalMetricCalculator()
