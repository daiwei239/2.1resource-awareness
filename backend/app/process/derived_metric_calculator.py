from __future__ import annotations

from statistics import fmean
from typing import Any, Dict, Iterable, List, Optional

from app.input.quantity import numeric
from app.schemas.resource_schema import ProcessedResourceRecord, ProcessedResourceState


MIN_PRESSURE_BASELINE_SAMPLES = 3
THERMAL_WARNING_CELSIUS = 80.0
THERMAL_CRITICAL_CELSIUS = 90.0
ROCE_ERROR_RATE_CRITICAL_PERCENT = 1.0

RISK_WEIGHTS = {
    "device_health": 0.25,
    "recent_failure": 0.20,
    "thermal": 0.15,
    "network": 0.20,
    "ecc": 0.10,
    "disk_io": 0.10,
}


class DerivedMetricCalculator:
    """Build task-independent scheduling features from normalized input data."""

    def apply_snapshot(self, state: ProcessedResourceState) -> None:
        for resource in state.resources:
            self._apply_accelerator_memory(resource)
            self._apply_compute_memory_mismatch(resource)
            self._apply_disk_capacity_pressure(resource)

    def apply_historical_pressure(
        self,
        state: ProcessedResourceState,
        snapshots: Iterable[Dict[str, Any]],
    ) -> Dict[str, Dict[str, float]]:
        previous = list(snapshots)
        current_by_node: Dict[str, Dict[str, float]] = {}
        for resource in state.resources:
            node_id = self._node_id(resource)
            current = self._pressure_inputs(resource)
            if current:
                current_by_node[node_id] = current
            self._apply_hccs_pressure(resource, previous, current)
            self._apply_disk_pressure(resource, previous, current)
        return current_by_node

    def apply_risk(self, state: ProcessedResourceState) -> None:
        for resource in state.resources:
            components = {
                "device_health": self._device_health_risk(resource),
                "recent_failure": self._recent_failure_risk(resource),
                "thermal": self._thermal_risk(resource),
                "network": self._network_risk(resource),
                "ecc": self._ecc_risk(resource),
                "disk_io": self._disk_io_risk(resource),
            }
            available = {
                name: value for name, value in components.items() if value is not None
            }
            if not available:
                continue
            total_weight = sum(RISK_WEIGHTS[name] for name in available)
            risk = sum(
                RISK_WEIGHTS[name] * value for name, value in available.items()
            ) / total_weight
            reliability = resource.metrics.setdefault("reliability_state", {})
            reliability["risk_score"] = round(100.0 * self._clip(risk), 6)
            reliability["risk_score_components"] = {
                name: round(100.0 * self._clip(value), 6)
                for name, value in available.items()
            }

    def _apply_accelerator_memory(self, resource: ProcessedResourceRecord) -> None:
        accelerator = resource.metrics.get("accelerator")
        if not isinstance(accelerator, dict):
            return
        free_values = [
            float(device["memory_free_gb"])
            for device in self._devices(resource)
            if isinstance(device.get("memory_free_gb"), (int, float))
            and float(device["memory_free_gb"]) >= 0
        ]
        if not free_values:
            return
        accelerator["accelerator_memory_available_gb"] = round(sum(free_values), 6)
        accelerator["accelerator_max_device_memory_available_gb"] = round(
            max(free_values), 6
        )

    def _apply_compute_memory_mismatch(
        self, resource: ProcessedResourceRecord
    ) -> None:
        pairs = [
            (float(device["utilization"]), float(device["memory_utilization"]))
            for device in self._devices(resource)
            if isinstance(device.get("utilization"), (int, float))
            and isinstance(device.get("memory_utilization"), (int, float))
        ]
        if not pairs:
            return
        compute_utilization = fmean(pair[0] for pair in pairs)
        memory_utilization = fmean(pair[1] for pair in pairs)
        resource.metrics.setdefault("dynamic_state", {})[
            "compute_memory_mismatch_ratio"
        ] = round(min(abs(compute_utilization - memory_utilization), 100.0), 6)

    def _apply_hccs_pressure(
        self,
        resource: ProcessedResourceRecord,
        snapshots: List[Dict[str, Any]],
        current: Dict[str, float],
    ) -> None:
        value = current.get("hccs_bandwidth_gbps")
        if value is None:
            return
        baseline = self._history_values(
            snapshots,
            self._node_id(resource),
            "hccs_bandwidth_gbps",
        )
        if not baseline:
            # Compatibility with history written before HCCS units were
            # standardized. Huawei's raw gauge is GB/s, so convert it to Gbps.
            baseline = [
                raw_value * 8.0
                for raw_value in self._history_values(
                    snapshots,
                    self._node_id(resource),
                    "hccs_activity_raw",
                )
            ]
        score = self._relative_pressure(value, baseline)
        if score is None:
            return
        dynamic = resource.metrics.setdefault("dynamic_state", {})
        dynamic["hccs_interconnect_congestion_score"] = score
        dynamic["hccs_congestion_normalization_mode"] = "rolling_p95"

    def _apply_disk_capacity_pressure(
        self, resource: ProcessedResourceRecord
    ) -> None:
        pressure = self._disk_space_pressure(resource)
        if pressure is None:
            return
        dynamic = resource.metrics.setdefault("dynamic_state", {})
        dynamic["disk_io_pressure_score"] = pressure
        dynamic["disk_io_pressure_normalization_mode"] = "capacity_only"

    def _apply_disk_pressure(
        self,
        resource: ProcessedResourceRecord,
        snapshots: List[Dict[str, Any]],
        current: Dict[str, float],
    ) -> None:
        components = []
        modes = []
        bandwidth = current.get("disk_bandwidth_gbps")
        if bandwidth is not None:
            baseline = self._history_values(
                snapshots,
                self._node_id(resource),
                "disk_bandwidth_gbps",
            )
            bandwidth_score = self._relative_pressure(bandwidth, baseline)
            if bandwidth_score is not None:
                components.append((0.35, bandwidth_score))
                modes.append("bandwidth_p95")

        iops = current.get("disk_iops")
        if iops is not None:
            baseline = self._history_values(
                snapshots,
                self._node_id(resource),
                "disk_iops",
            )
            iops_score = self._relative_pressure(iops, baseline)
            if iops_score is not None:
                components.append((0.25, iops_score))
                modes.append("iops_p95")

        storage = resource.metrics.get("storage", {})
        io_utilization = (
            storage.get("storage_io_utilization")
            if isinstance(storage, dict)
            else None
        )
        if isinstance(io_utilization, (int, float)):
            components.append((0.25, min(max(float(io_utilization), 0.0), 100.0)))
            modes.append("io_utilization")

        capacity_score = self._disk_space_pressure(resource)
        if capacity_score is not None:
            components.append((0.15, capacity_score))
            modes.append("capacity")
        if not components:
            return
        weight = sum(item[0] for item in components)
        score = sum(item_weight * value for item_weight, value in components) / weight
        dynamic = resource.metrics.setdefault("dynamic_state", {})
        dynamic["disk_io_pressure_score"] = round(self._clip(score / 100.0) * 100.0, 6)
        dynamic["disk_io_pressure_normalization_mode"] = "+".join(modes)

    def _pressure_inputs(self, resource: ProcessedResourceRecord) -> Dict[str, float]:
        result: Dict[str, float] = {}
        storage = resource.metrics.get("storage", {})
        if isinstance(storage, dict):
            rates = [
                float(storage[field])
                for field in ("storage_read_bw_gbps", "storage_write_bw_gbps")
                if isinstance(storage.get(field), (int, float))
            ]
            if rates:
                result["disk_bandwidth_gbps"] = round(sum(rates), 9)
            iops = [
                float(storage[field])
                for field in ("storage_read_iops", "storage_write_iops")
                if isinstance(storage.get(field), (int, float))
            ]
            if iops:
                result["disk_iops"] = round(sum(iops), 6)

        hccs_values = []
        for device in self._devices(resource):
            directions = [
                float(device[field])
                for field in ("hccs_total_rx_gbps", "hccs_total_tx_gbps")
                if isinstance(device.get(field), (int, float))
                and float(device[field]) >= 0
            ]
            if not directions:
                directions = [
                    float(device[field]) * 8.0
                    for field in ("hccs_total_rx_raw", "hccs_total_tx_raw")
                    if isinstance(device.get(field), (int, float))
                    and float(device[field]) >= 0
                ]
            if directions:
                # HCCS is full duplex; use the busier direction for each device.
                hccs_values.append(max(directions))
        if hccs_values:
            result["hccs_bandwidth_gbps"] = round(sum(hccs_values), 6)
        return result

    def _disk_space_pressure(
        self, resource: ProcessedResourceRecord
    ) -> Optional[float]:
        storage = resource.metrics.get("storage", {})
        source = resource.metrics.get("source_data", {}).get("node_exporter", {})
        if not isinstance(storage, dict) or not isinstance(source, dict):
            return None
        available = storage.get("local_storage_available_gb")
        mountpoint = storage.get("selected_mountpoint")
        sizes = source.get("filesystem_size_bytes", {})
        if not isinstance(available, (int, float)) or not isinstance(sizes, dict):
            return None
        size_bytes = sizes.get(str(mountpoint))
        if not isinstance(size_bytes, (int, float)) or float(size_bytes) <= 0:
            return None
        total_gb = float(size_bytes) / (1024**3)
        used_ratio = 1.0 - max(0.0, min(float(available) / total_gb, 1.0))
        return round(100.0 * used_ratio, 6)

    def _device_health_risk(
        self, resource: ProcessedResourceRecord
    ) -> Optional[float]:
        statuses = [
            str(device["health_status"]).strip().casefold()
            for device in self._devices(resource)
            if device.get("health_status") not in (None, "")
        ]
        if not statuses:
            return None
        unhealthy = sum(status not in {"healthy", "ready", "normal", "ok"} for status in statuses)
        return unhealthy / len(statuses)

    def _recent_failure_risk(
        self, resource: ProcessedResourceRecord
    ) -> Optional[float]:
        value = resource.metrics.get("reliability_state", {}).get(
            "failure_rate_recent"
        )
        return self._clip(float(value)) if isinstance(value, (int, float)) else None

    def _thermal_risk(self, resource: ProcessedResourceRecord) -> Optional[float]:
        temperatures = [
            float(device[field])
            for device in self._devices(resource)
            for field in ("temperature", "hbm_temperature")
            if isinstance(device.get(field), (int, float))
        ]
        if not temperatures:
            return None
        hottest = max(temperatures)
        return self._clip(
            (hottest - THERMAL_WARNING_CELSIUS)
            / (THERMAL_CRITICAL_CELSIUS - THERMAL_WARNING_CELSIUS)
        )

    def _network_risk(self, resource: ProcessedResourceRecord) -> Optional[float]:
        observed = False
        risks = []
        for device in self._devices(resource):
            for field in ("network_status", "link_status"):
                status = device.get(field)
                if status in (None, "", "Unknown"):
                    continue
                observed = True
                risks.append(
                    0.0
                    if str(status).strip().casefold()
                    in {"healthy", "ready", "normal", "ok", "up"}
                    else 1.0
                )
            error_rate = device.get("roce_error_rate")
            if isinstance(error_rate, (int, float)):
                observed = True
                risks.append(
                    self._clip(
                        float(error_rate) / ROCE_ERROR_RATE_CRITICAL_PERCENT
                    )
                )
        return max(risks, default=0.0) if observed else None

    def _ecc_risk(self, resource: ProcessedResourceRecord) -> Optional[float]:
        devices = self._devices(resource)
        observed = any(
            isinstance(device.get(field), (int, float))
            for device in devices
            for field in ("ecc_warning_delta", "ecc_critical_delta")
        )
        if not observed:
            return None
        warnings = sum(numeric(device.get("ecc_warning_delta")) for device in devices)
        critical = sum(numeric(device.get("ecc_critical_delta")) for device in devices)
        return self._clip(critical + warnings / 10.0)

    def _disk_io_risk(self, resource: ProcessedResourceRecord) -> Optional[float]:
        value = resource.metrics.get("dynamic_state", {}).get(
            "disk_io_pressure_score"
        )
        return self._clip(float(value) / 100.0) if isinstance(value, (int, float)) else None

    def _history_values(
        self,
        snapshots: Iterable[Dict[str, Any]],
        node_id: str,
        field: str,
    ) -> List[float]:
        values = []
        for snapshot in snapshots:
            value = (
                snapshot.get("pressure_inputs_by_node", {})
                .get(node_id, {})
                .get(field)
            )
            if isinstance(value, (int, float)) and float(value) >= 0:
                values.append(float(value))
        return values

    def _relative_pressure(
        self, current: float, baseline_values: List[float]
    ) -> Optional[float]:
        if len(baseline_values) < MIN_PRESSURE_BASELINE_SAMPLES:
            return None
        baseline = self._percentile(baseline_values, 0.95)
        if baseline <= 0:
            return 0.0 if current <= 0 else None
        return round(100.0 * self._clip(current / baseline), 6)

    @staticmethod
    def _percentile(values: List[float], quantile: float) -> float:
        ordered = sorted(values)
        if len(ordered) == 1:
            return ordered[0]
        position = (len(ordered) - 1) * quantile
        lower = int(position)
        upper = min(lower + 1, len(ordered) - 1)
        fraction = position - lower
        return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction

    @staticmethod
    def _devices(resource: ProcessedResourceRecord) -> List[Dict[str, Any]]:
        devices = resource.metrics.get("accelerator", {}).get("devices", [])
        return [device for device in devices if isinstance(device, dict)] if isinstance(devices, list) else []

    @staticmethod
    def _node_id(resource: ProcessedResourceRecord) -> str:
        return str(resource.attributes.get("node_id") or resource.id)

    @staticmethod
    def _clip(value: float) -> float:
        return max(0.0, min(float(value), 1.0))


derived_metric_calculator = DerivedMetricCalculator()
