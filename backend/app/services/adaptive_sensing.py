from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from math import exp, sqrt
from pathlib import Path
from typing import Any, Dict, Iterable, Mapping, Optional

from app.input.config import AdaptiveSensingConfig


ALGORITHM_NAME = "G-BOAS"
STATE_VERSION = 3
CRITICAL_FIELDS = {
    "accelerator_temperature",
    "accelerator_utilization",
    "power_current_w",
    "network_latency_ms",
    "packet_loss_rate",
    "network_saturation_rate",
    "storage_io_utilization",
    "failure_rate_recent",
    "risk_score",
    "ecc_warning_delta",
    "ecc_critical_delta",
    "crc_error_delta",
    "network_error_delta",
    "roce_qp_error_delta",
    "fcs_error_delta",
}
MONITORED_FIELDS = {
    "node_status",
    "cpu_available_cores",
    "cpu_utilization",
    "memory_available_gb",
    "local_storage_available_gb",
    "accelerator_available_count",
    "accelerator_utilization",
    "accelerator_overall_utilization",
    "accelerator_aicore_utilization",
    "accelerator_temperature",
    "accelerator_healthy_count",
    "accelerator_unhealthy_count",
    "accelerator_network_healthy_count",
    "accelerator_network_unhealthy_count",
    "network_latency_ms",
    "packet_loss_rate",
    "network_receive_rate_gbps",
    "network_transmit_rate_gbps",
    "network_saturation_rate",
    "queue_length",
    "running_task_count",
    "load_1min",
    "storage_read_iops",
    "storage_write_iops",
    "storage_io_utilization",
    "availability_score",
    "compute_memory_mismatch_ratio",
    "hccs_interconnect_congestion_score",
    "disk_io_pressure_score",
    "risk_score",
    "power_current_w",
    "maintenance_state",
    "utilization",
    "overall_utilization",
    "aicore_utilization",
    "temperature",
    "hbm_temperature",
    "power_w",
    "memory_used_gb",
    "memory_free_gb",
    "memory_utilization",
    "hbm_bandwidth_utilization",
    "aicore_current_frequency_mhz",
    "vector_utilization",
    "process_count",
    "voltage_raw",
    "optical_state_code",
    "link_up_count_raw",
    "hccs_total_rx_raw",
    "hccs_total_tx_raw",
    "hccs_total_rx_gbps",
    "hccs_total_tx_gbps",
    "hccs_profiling_time_ms",
    "rx_raw",
    "tx_raw",
    "rx_gbps",
    "tx_gbps",
    "rx_counter_delta",
    "tx_counter_delta",
    "rx_counter_per_second",
    "tx_counter_per_second",
    "crc_errors_per_second",
    "health_status",
    "network_status",
    "link_status",
    "link_status_code",
    "ecc_warning_delta",
    "ecc_critical_delta",
    "crc_error_delta",
    "roce_rx_packets_delta",
    "roce_tx_packets_delta",
    "roce_rx_packets_per_second",
    "roce_tx_packets_per_second",
    "roce_rx_error_delta",
    "roce_tx_error_delta",
    "roce_retry_delta",
    "roce_out_of_order_delta",
    "roce_qp_error_delta",
    "roce_unexpected_ack_delta",
    "roce_verification_error_delta",
    "roce_cnp_delta",
    "roce_ecn_delta",
    "roce_error_rate",
    "mac_bad_octets_delta",
    "mac_bad_packets_delta",
    "fcs_error_delta",
    "pause_frames_delta",
    "pfc_frames_delta",
    "network_error_delta",
    "network_errors_per_second",
    "pause_frames_per_second",
    "pfc_frames_per_second",
}
DISCRETE_FIELDS = {
    "node_status",
    "maintenance_state",
    "health_status",
    "network_status",
    "link_status",
    "link_status_code",
    "ecc_warning_delta",
    "ecc_critical_delta",
    "crc_error_delta",
    "roce_rx_error_delta",
    "roce_tx_error_delta",
    "roce_qp_error_delta",
    "roce_unexpected_ack_delta",
    "roce_verification_error_delta",
    "mac_bad_packets_delta",
    "fcs_error_delta",
    "network_error_delta",
}
HEALTHY_STATUS_VALUES = {"ready", "healthy", "normal", "running", "up"}
UNHEALTHY_STATUS_VALUES = {
    "offline",
    "fault",
    "unhealthy",
    "maintenance",
    "draining",
    "failed",
    "down",
}


@dataclass
class OnlineSignalState:
    mean: float
    variance: float
    observed_at: str
    change_probability: float = 0.0
    uncertainty: float = 1.0
    priority: float = 0.0
    sample_count: int = 1


class AdaptiveSensingController:
    """Training-free Kalman/online-Bayesian adaptive sensing controller."""

    def __init__(
        self,
        config: Optional[AdaptiveSensingConfig] = None,
        state_file: Optional[Path] = None,
    ) -> None:
        self.config = config or AdaptiveSensingConfig()
        self.state_file = Path(state_file) if state_file is not None else None
        self._signals: Dict[str, OnlineSignalState] = {}
        self._node_priorities: Dict[str, float] = {}
        self._changed_nodes: list[str] = []
        self._active_signal_keys: set[str] = set()
        self._last_observed_at: Optional[str] = None
        self._current_interval = self.config.base_interval_seconds
        self._load()

    @classmethod
    def from_collection_config(
        cls,
        collection_config: Path,
        state_file: Optional[Path] = None,
        fallback_interval_seconds: float = 5.0,
    ) -> "AdaptiveSensingController":
        config = AdaptiveSensingConfig(
            base_interval_seconds=max(0.001, fallback_interval_seconds),
            max_interval_seconds=max(30.0, fallback_interval_seconds),
        )
        try:
            payload = json.loads(collection_config.read_text(encoding="utf-8-sig"))
            raw_config = payload.get("adaptive_sensing", {})
            if isinstance(raw_config, dict):
                config = AdaptiveSensingConfig.model_validate(raw_config)
        except (OSError, json.JSONDecodeError, ValueError):
            pass
        return cls(config=config, state_file=state_file)

    @property
    def next_interval_seconds(self) -> float:
        if not self.config.enabled:
            return self.config.base_interval_seconds
        return self._current_interval

    def observe(
        self,
        snapshot: Mapping[str, Any],
        observed_node_ids: Optional[Iterable[str]] = None,
        *,
        observed_npu_node_ids: Optional[Iterable[str]] = None,
    ) -> Dict[str, Any]:
        if not self.config.enabled:
            return self.status()
        observed_at = str(snapshot.get("snapshot_time") or self._utc_now())
        values = self._extract_signals(snapshot, observed_node_ids, observed_npu_node_ids)
        self._active_signal_keys = set(values)
        priorities: Dict[str, float] = {}
        change_counts: Dict[str, int] = {}
        urgent_nodes = set()
        for key, value in values.items():
            node_id, _, field = key.partition("|")
            signal = self._update_signal(key, value, observed_at, field)
            priorities[node_id] = max(priorities.get(node_id, 0.0), signal.priority)
            if signal.change_probability >= self.config.change_threshold:
                change_counts[node_id] = change_counts.get(node_id, 0) + 1
                if field.rsplit(".", 1)[-1] in DISCRETE_FIELDS:
                    urgent_nodes.add(node_id)

        changed_nodes = urgent_nodes | {
            node_id
            for node_id, count in change_counts.items()
            if count >= self.config.min_changed_signals_per_node
        }

        topology = snapshot.get("resource_topology", {}).get("payload", {})
        priorities = self._propagate_graph_priorities(priorities, topology)
        self._node_priorities = {
            node_id: round(priority, 6)
            for node_id, priority in sorted(priorities.items())
        }
        self._changed_nodes = sorted(changed_nodes)
        self._last_observed_at = observed_at
        self._current_interval = self._next_interval(priorities, changed_nodes)
        self._save()
        return self.status()

    def status(self) -> Dict[str, Any]:
        signal_count = len(self._signals)
        active_signals = [
            self._signals[key]
            for key in self._active_signal_keys
            if key in self._signals
        ]
        max_change = max(
            (signal.change_probability for signal in active_signals),
            default=0.0,
        )
        max_uncertainty = max(
            (signal.uncertainty for signal in active_signals),
            default=0.0,
        )
        return {
            "algorithm": ALGORITHM_NAME,
            "training_required": False,
            "enabled": self.config.enabled,
            "last_observed_at": self._last_observed_at,
            "next_interval_seconds": round(self.next_interval_seconds, 3),
            "tracked_signal_count": signal_count,
            "max_change_probability": round(max_change, 6),
            "max_uncertainty": round(max_uncertainty, 6),
            "changed_nodes": list(self._changed_nodes),
            "node_priorities": dict(self._node_priorities),
        }

    def _update_signal(
        self,
        key: str,
        measurement: float,
        observed_at: str,
        field: str,
    ) -> OnlineSignalState:
        previous = self._signals.get(key)
        if previous is None:
            state = OnlineSignalState(
                mean=measurement,
                variance=self.config.measurement_noise,
                observed_at=observed_at,
                change_probability=self.config.change_hazard,
                uncertainty=1.0,
                priority=0.5,
            )
            self._signals[key] = state
            return state

        predicted_mean = previous.mean
        predicted_variance = previous.variance + self.config.process_noise
        leaf_field = field.rsplit(".", 1)[-1]
        relative_noise = (
            abs(predicted_mean) * self.config.relative_noise_floor
        ) ** 2
        measurement_noise = (
            min(self.config.measurement_noise, 0.01)
            if leaf_field in DISCRETE_FIELDS
            else max(self.config.measurement_noise, relative_noise)
        )
        innovation_variance = predicted_variance + measurement_noise
        residual = measurement - predicted_mean
        normalized_innovation = abs(residual) / sqrt(max(innovation_variance, 1e-12))

        # A hazard prior combined with the Gaussian innovation surprise gives
        # an online Bayesian change probability without offline training.
        if leaf_field in DISCRETE_FIELDS and measurement != previous.mean:
            change_probability = 1.0
        else:
            surprise = 1.0 - exp(-0.5 * normalized_innovation**2)
            change_probability = self.config.change_hazard + (
                1.0 - self.config.change_hazard
            ) * surprise

        kalman_gain = predicted_variance / innovation_variance
        updated_mean = predicted_mean + kalman_gain * residual
        updated_variance = max(
            (1.0 - kalman_gain) * predicted_variance,
            1e-12,
        )
        if change_probability >= self.config.change_threshold:
            updated_mean = measurement
            updated_variance = measurement_noise

        uncertainty = min(
            sqrt(updated_variance) / max(abs(updated_mean), 1.0),
            1.0,
        )
        staleness = min(
            self._seconds_between(previous.observed_at, observed_at)
            / self.config.max_interval_seconds,
            1.0,
        )
        criticality = 1.0 if leaf_field in CRITICAL_FIELDS else 0.5
        priority = min(
            0.40 * change_probability
            + 0.25 * uncertainty
            + 0.20 * staleness
            + 0.15 * criticality,
            1.0,
        )
        state = OnlineSignalState(
            mean=updated_mean,
            variance=updated_variance,
            observed_at=observed_at,
            change_probability=change_probability,
            uncertainty=uncertainty,
            priority=priority,
            sample_count=previous.sample_count + 1,
        )
        self._signals[key] = state
        return state

    def _extract_signals(
        self,
        snapshot: Mapping[str, Any],
        observed_node_ids: Optional[Iterable[str]] = None,
        observed_npu_node_ids: Optional[Iterable[str]] = None,
    ) -> Dict[str, float]:
        nodes = (
            snapshot.get("resource_state", {})
            .get("payload", {})
            .get("nodes", [])
        )
        selected = (
            set(str(node_id) for node_id in observed_node_ids)
            if observed_node_ids is not None
            else None
        )
        values: Dict[str, float] = {}
        npu_selected = set(observed_npu_node_ids) if observed_npu_node_ids is not None else None
        for node in nodes if isinstance(nodes, list) else []:
            if not isinstance(node, dict):
                continue
            node_id = str(node.get("node_id") or "")
            if not node_id:
                continue
            has_host = selected is None or node_id in selected
            has_npu = has_host if npu_selected is None else node_id in npu_selected
            if not has_host and not has_npu:
                continue
            if not (has_host and has_npu):
                node = {
                    key: value for key, value in node.items()
                    if (has_npu if key == "accelerator" or key.startswith("accelerator_") else has_host)
                }
            self._flatten_numeric(node_id, node, values)
        return values

    def _flatten_numeric(
        self,
        node_id: str,
        payload: Mapping[str, Any],
        target: Dict[str, float],
        prefix: str = "",
    ) -> None:
        for key, value in payload.items():
            if key == "node_id":
                continue
            path = f"{prefix}.{key}" if prefix else str(key)
            if key == "devices" and isinstance(value, list):
                for device in value:
                    if not isinstance(device, dict):
                        continue
                    device_id = str(device.get("device_id") or "unknown")
                    self._flatten_numeric(
                        node_id,
                        device,
                        target,
                        f"{path}.{device_id}",
                    )
            elif key not in MONITORED_FIELDS:
                if isinstance(value, dict):
                    self._flatten_numeric(node_id, value, target, path)
                continue
            elif isinstance(value, bool):
                target[f"{node_id}|{path}"] = 1.0 if value else 0.0
            elif isinstance(value, (int, float)):
                target[f"{node_id}|{path}"] = float(value)
            elif isinstance(value, str):
                status = value.strip().casefold()
                if status in HEALTHY_STATUS_VALUES:
                    target[f"{node_id}|{path}"] = 1.0
                elif status in UNHEALTHY_STATUS_VALUES:
                    target[f"{node_id}|{path}"] = 0.0
            elif isinstance(value, dict):
                self._flatten_numeric(node_id, value, target, path)

    def _propagate_graph_priorities(
        self,
        priorities: Dict[str, float],
        topology: Any,
    ) -> Dict[str, float]:
        result = dict(priorities)
        nodes = topology.get("nodes", []) if isinstance(topology, dict) else []
        for node in nodes if isinstance(nodes, list) else []:
            if not isinstance(node, dict):
                continue
            source = str(node.get("node_id") or "")
            source_priority = priorities.get(source, 0.0)
            links = node.get("link_cost_to_nodes", {})
            if source_priority <= 0 or not isinstance(links, dict):
                continue
            for target, link in links.items():
                cost = link.get("cost_score") if isinstance(link, dict) else None
                influence = (
                    max(0.0, 1.0 - float(cost) / 100.0)
                    if isinstance(cost, (int, float))
                    else 0.5
                )
                propagated = (
                    source_priority
                    * self.config.graph_propagation_factor
                    * influence
                )
                result[str(target)] = max(result.get(str(target), 0.0), propagated)
        return result

    def _next_interval(
        self,
        priorities: Mapping[str, float],
        changed_nodes: Iterable[str],
    ) -> float:
        maximum = max(priorities.values(), default=0.0)
        if changed_nodes or maximum >= 0.7:
            return self.config.min_interval_seconds
        if maximum >= 0.4:
            return self.config.base_interval_seconds
        return min(
            self.config.max_interval_seconds,
            max(self.config.base_interval_seconds, self._current_interval * 1.5),
        )

    def _load(self) -> None:
        if self.state_file is None or not self.state_file.exists():
            return
        try:
            payload = json.loads(self.state_file.read_text(encoding="utf-8"))
            if payload.get("version") != STATE_VERSION:
                return
            self._signals = {
                key: OnlineSignalState(**value)
                for key, value in payload.get("signals", {}).items()
                if isinstance(value, dict)
            }
            self._node_priorities = dict(payload.get("node_priorities", {}))
            self._changed_nodes = list(payload.get("changed_nodes", []))
            self._last_observed_at = payload.get("last_observed_at")
            self._current_interval = float(
                payload.get("current_interval", self.config.base_interval_seconds)
            )
        except (OSError, json.JSONDecodeError, TypeError, ValueError):
            self._signals = {}

    def _save(self) -> None:
        if self.state_file is None:
            return
        payload = {
            "version": STATE_VERSION,
            "algorithm": ALGORITHM_NAME,
            "signals": {key: asdict(value) for key, value in self._signals.items()},
            "node_priorities": self._node_priorities,
            "changed_nodes": self._changed_nodes,
            "last_observed_at": self._last_observed_at,
            "current_interval": self._current_interval,
        }
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.state_file.with_suffix(f"{self.state_file.suffix}.tmp")
        temporary.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        temporary.replace(self.state_file)

    @staticmethod
    def _seconds_between(previous: str, current: str) -> float:
        try:
            start = datetime.fromisoformat(previous.replace("Z", "+00:00"))
            end = datetime.fromisoformat(current.replace("Z", "+00:00"))
            return max(0.0, (end - start).total_seconds())
        except (TypeError, ValueError):
            return 0.0

    @staticmethod
    def _utc_now() -> str:
        return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
