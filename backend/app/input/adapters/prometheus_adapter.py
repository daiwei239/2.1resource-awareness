from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from statistics import fmean
from time import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple, Union

from app.input.config import NodeExporterInterfaceConfig, NpuExporterInterfaceConfig
from app.schemas.resource_schema import SensedResourceState


ExporterConfig = Union[NodeExporterInterfaceConfig, NpuExporterInterfaceConfig]


class PrometheusResourceAdapter:
    """Read one Prometheus exporter endpoint per discovered Kubernetes node."""

    def __init__(
        self,
        config: ExporterConfig,
        get_text: Optional[Callable[[str, float, bool], str]] = None,
        parse_text: Optional[Callable[[str], Dict[str, List[Dict[str, Any]]]]] = None,
        clock_func: Optional[Callable[[], float]] = None,
    ) -> None:
        self.config = config
        self.get_text = get_text or self._request_text
        self.parse_text = parse_text or self._parse_prometheus_text
        self.clock_func = clock_func or time

    def enrich(
        self,
        state: SensedResourceState,
        resource_ids: Optional[Iterable[str]] = None,
    ) -> SensedResourceState:
        selected = set(resource_ids) if resource_ids is not None else None
        if isinstance(self.config, NodeExporterInterfaceConfig):
            return self._enrich_node_exporter(state, selected)

        resources = [
            resource
            for resource in state.resources
            if (selected is None or resource.id in selected)
            and resource.attributes.get("accelerator", {}).get("accelerator_type")
            not in (None, "None")
        ]
        for resource, fetched in zip(resources, self._fetch_all(resources)):
            if fetched is not None:
                samples, url = fetched
                self._apply_npu_exporter(resource.attributes, resource.metrics, samples, url)
        return state

    def _enrich_node_exporter(
        self,
        state: SensedResourceState,
        resource_ids: Optional[set[str]] = None,
    ) -> SensedResourceState:
        resources = [
            resource for resource in state.resources
            if resource_ids is None or resource.id in resource_ids
        ]
        for resource, fetched in zip(resources, self._fetch_all(resources)):
            if fetched is None:
                continue
            samples, url = fetched
            self._apply_node_exporter(
                resource.id,
                resource.attributes,
                resource.metrics,
                samples,
                url,
            )
            node_exporter = resource.metrics.setdefault("source_data", {}).setdefault(
                "node_exporter", {}
            )
            node_exporter["rate_window"] = {
                "captured_at_epoch": self.clock_func(),
                "disk_device_patterns": (
                    self.config.disk_device_patterns.get(resource.id)
                    or self.config.default_disk_device_patterns
                ),
                "network_interfaces": (
                    self.config.network_interfaces.get(resource.id)
                    or self.config.default_network_interfaces
                ),
                "network_bandwidth_mode": self.config.network_bandwidth_mode,
            }
        return state

    def _fetch_all(self, resources: List[Any]) -> List[Optional[Tuple[Dict[str, List[Dict[str, Any]]], str]]]:
        if not resources:
            return []
        worker_count = min(self.config.max_workers, len(resources))
        with ThreadPoolExecutor(
            max_workers=worker_count,
            thread_name_prefix=f"{self.config.type}-collector",
        ) as executor:
            return list(executor.map(self._fetch_samples, resources))

    def _fetch_samples(
        self, resource: Any
    ) -> Optional[Tuple[Dict[str, List[Dict[str, Any]]], str]]:
        internal_ip = self.config.node_addresses.get(resource.id) or resource.attributes.get(
            "source", {}
        ).get("node_internal_ip")
        if not internal_ip:
            self._record_error(resource.metrics, "node has no Kubernetes InternalIP")
            return None

        url = self._endpoint_url(str(internal_ip))
        try:
            text = self.get_text(url, self.config.timeout_seconds, self.config.verify_tls)
            return self.parse_text(text), url
        except Exception as exc:
            message = f"{self.config.type} {url}: {type(exc).__name__}: {exc}"
            if self.config.required:
                raise RuntimeError(message) from exc
            self._record_error(resource.metrics, message)
            return None

    def _request_text(self, url: str, timeout_seconds: float, verify_tls: bool) -> str:
        try:
            import requests
        except ImportError as exc:
            raise RuntimeError("requests package is required for exporter interfaces") from exc

        response = requests.get(url, timeout=timeout_seconds, verify=verify_tls)
        response.raise_for_status()
        return response.text

    def _parse_prometheus_text(self, text: str) -> Dict[str, List[Dict[str, Any]]]:
        try:
            from prometheus_client.parser import text_string_to_metric_families
        except ImportError as exc:
            raise RuntimeError(
                "prometheus-client package is required for exporter interfaces"
            ) from exc

        samples: Dict[str, List[Dict[str, Any]]] = {}
        for family in text_string_to_metric_families(text):
            for sample in family.samples:
                samples.setdefault(sample.name, []).append(
                    {
                        "labels": dict(sample.labels),
                        "value": float(sample.value),
                        "timestamp": (
                            float(sample.timestamp)
                            if sample.timestamp is not None
                            else None
                        ),
                    }
                )
        return samples

    def _apply_node_exporter(
        self,
        node_id: str,
        attributes: Dict[str, Any],
        metrics: Dict[str, Any],
        samples: Dict[str, List[Dict[str, Any]]],
        url: str,
    ) -> None:
        cpu_model = self._cpu_model(samples)
        if cpu_model:
            attributes.setdefault("cpu", {})["cpu_model"] = cpu_model

        cpu_frequency_hz = self._first_value(
            samples,
            (
                "node_cpu_frequency_max_hertz",
                "node_cpu_scaling_frequency_max_hertz",
                "node_cpu_frequency_hertz",
                "node_cpu_scaling_frequency_hertz",
            ),
            aggregate=max,
        )
        if not cpu_frequency_hz:
            cpu_info_mhz = [
                float(sample["value"])
                for sample in samples.get("node_cpu_info", [])
                if float(sample["value"]) > 10
            ]
            if cpu_info_mhz:
                cpu_frequency_hz = max(cpu_info_mhz) * 1_000_000
        if cpu_frequency_hz:
            attributes.setdefault("cpu", {})["cpu_frequency_ghz"] = round(
                cpu_frequency_hz / 1_000_000_000, 6
            )

        memory_available = self._first_value(samples, ("node_memory_MemAvailable_bytes",))
        memory_total = self._first_value(samples, ("node_memory_MemTotal_bytes",))

        load_1min = self._first_value(samples, ("node_load1",))
        if load_1min is not None:
            metrics.setdefault("dynamic_state", {})["load_1min"] = load_1min

        filesystem = self._filesystem_capacity(samples)
        if filesystem is not None:
            metrics.setdefault("storage", {})["local_storage_available_gb"] = round(
                filesystem["available_bytes"] / (1024**3), 6
            )
            metrics["storage"]["selected_mountpoint"] = filesystem["mountpoint"]

        network_bandwidth = self._network_bandwidth(node_id, samples)
        if network_bandwidth is not None:
            attributes.setdefault("network_capability", {})[
                "network_bandwidth_gbps"
            ] = network_bandwidth

        source_metrics = {
            "endpoint": url,
            "disk_read_bytes_total": self._labeled_values(samples, "node_disk_read_bytes_total", "device"),
            "disk_written_bytes_total": self._labeled_values(samples, "node_disk_written_bytes_total", "device"),
            "disk_reads_completed_total": self._labeled_values(
                samples, "node_disk_reads_completed_total", "device"
            ),
            "disk_writes_completed_total": self._labeled_values(
                samples, "node_disk_writes_completed_total", "device"
            ),
            "disk_io_time_seconds_total": self._labeled_values(
                samples, "node_disk_io_time_seconds_total", "device"
            ),
            "network_receive_bytes_total": self._labeled_values(
                samples, "node_network_receive_bytes_total", "device"
            ),
            "network_transmit_bytes_total": self._labeled_values(
                samples, "node_network_transmit_bytes_total", "device"
            ),
            "network_receive_drop_total": self._labeled_values(samples, "node_network_receive_drop_total", "device"),
            "network_transmit_drop_total": self._labeled_values(samples, "node_network_transmit_drop_total", "device"),
            "network_receive_packets_total": self._labeled_values(samples, "node_network_receive_packets_total", "device"),
            "network_transmit_packets_total": self._labeled_values(samples, "node_network_transmit_packets_total", "device"),
            "cpu_info": samples.get("node_cpu_info", []),
            "cpu_seconds_by_mode": self._cpu_seconds_by_mode(samples),
            "memory_total_bytes": memory_total,
            "memory_available_bytes": memory_available,
            "filesystem_size_bytes": self._labeled_values(
                samples, "node_filesystem_size_bytes", "mountpoint"
            ),
            "network_speed_bytes": self._labeled_values(
                samples, "node_network_speed_bytes", "device"
            ),
        }
        source_metrics.update(self._sample_observation_metadata(samples))
        self._source_data(metrics, "node_exporter", source_metrics)

    def _apply_npu_exporter(
        self,
        attributes: Dict[str, Any],
        metrics: Dict[str, Any],
        samples: Dict[str, List[Dict[str, Any]]],
        url: str,
    ) -> None:
        overall_utilization = self._values(
            samples, ("npu_chip_info_overall_utilization",)
        )
        aicore_utilization = self._values(
            samples, ("npu_chip_info_utilization",)
        )
        utilization = (
            overall_utilization
            or aicore_utilization
            or self._values(samples, ("container_npu_utilization",))
        )
        temperatures = self._values(
            samples,
            (
                "npu_chip_info_temperature",
                "npu_chip_info_hbm_temperature",
            ),
        )
        powers = self._values(samples, ("npu_chip_info_power",))
        hbm_total = self._values(samples, ("npu_chip_info_hbm_total_memory",))
        health_status = self._binary_device_status(
            samples, "npu_chip_info_health_status"
        )
        network_status = self._binary_device_status(
            samples, "npu_chip_info_network_status"
        )
        devices = self._npu_device_states(samples)

        accelerator_model = self._first_sample_label(
            samples,
            (
                "npu_chip_info_hbm_total_memory",
                "npu_chip_info",
                "npu_chip_info_info",
            ),
            ("model_name", "model", "chip_name"),
        )
        if accelerator_model:
            attributes.setdefault("accelerator", {})[
                "accelerator_model"
            ] = accelerator_model

        accelerator_metrics = metrics.setdefault("accelerator", {})
        if devices:
            accelerator_metrics["devices"] = devices
        if utilization:
            accelerator_metrics["accelerator_utilization"] = round(fmean(utilization), 6)
        if overall_utilization:
            accelerator_metrics["accelerator_overall_utilization"] = round(
                fmean(overall_utilization), 6
            )
        if aicore_utilization:
            accelerator_metrics["accelerator_aicore_utilization"] = round(
                fmean(aicore_utilization), 6
            )
        if temperatures:
            accelerator_metrics["accelerator_temperature"] = max(temperatures)
        if powers:
            metrics.setdefault("energy_state", {})["power_current_w"] = round(sum(powers), 6)
        if health_status:
            accelerator_metrics.update(
                {
                    "accelerator_health_status": health_status["status"],
                    "accelerator_healthy_count": health_status["healthy_count"],
                    "accelerator_unhealthy_count": health_status["unhealthy_count"],
                }
            )
        if network_status:
            accelerator_metrics.update(
                {
                    "accelerator_network_status": network_status["status"],
                    "accelerator_network_healthy_count": network_status[
                        "healthy_count"
                    ],
                    "accelerator_network_unhealthy_count": network_status[
                        "unhealthy_count"
                    ],
                }
            )

        if hbm_total:
            accelerator = attributes.setdefault("accelerator", {})
            accelerator["accelerator_memory_total_raw"] = round(sum(hbm_total), 6)
            accelerator["accelerator_memory_total_raw_metric"] = "npu_chip_info_hbm_total_memory"
            accelerator["accelerator_memory_total_gb"] = self._hbm_total_gib(hbm_total)

        driver_version = self._first_sample_label(
            samples,
            ("npu_chip_info", "npu_chip_info_info", "npu_chip_info_driver_version"),
            ("driver_version", "driverVersion"),
        ) or self._first_label_any_sample(
            samples,
            ("driver_version", "driverVersion"),
        )
        if driver_version:
            attributes.setdefault("software", {})["driver_version"] = driver_version

        cann_version = self._first_sample_label(
            samples,
            ("npu_chip_info", "npu_chip_info_info"),
            ("cann_version", "cannVersion", "software_version"),
        ) or self._first_label_any_sample(
            samples,
            ("cann_version", "cannVersion", "software_version"),
        )
        if cann_version:
            runtime_stack = attributes.setdefault("software", {}).setdefault(
                "runtime_stack", []
            )
            value = f"CANN {cann_version}"
            if value not in runtime_stack:
                runtime_stack.append(value)

        selected = {
            name: values
            for name in (
                "npu_chip_info_overall_utilization",
                "npu_chip_info_utilization",
                "container_npu_utilization",
                "container_npu_total_memory",
                "container_npu_used_memory",
                "npu_container_info",
                "npu_chip_info_temperature",
                "npu_chip_info_hbm_temperature",
                "npu_chip_info_power",
                "npu_chip_info_hbm_total_memory",
                "npu_chip_info_hbm_used_memory",
                "npu_chip_info_hbm_utilization",
                "npu_chip_info_hbm_bandwidth_utilization",
                "npu_chip_info_aicore_current_freq",
                "npu_chip_info_vector_utilization",
                "npu_chip_info_health_status",
                "npu_chip_info_network_status",
                "npu_chip_info_link_status",
                "npu_chip_info_process_info",
                "npu_chip_info_process_info_num",
                "npu_chip_info_voltage",
                "npu_chip_optical_state",
                "npu_chip_link_up_num",
                "npu_chip_link_speed",
                "npu_chip_info_bandwidth_rx",
                "npu_chip_info_bandwidth_tx",
            )
            if (values := samples.get(name))
        }
        for name, values in samples.items():
            normalized_name = name.casefold()
            if values and (
                any(
                    marker in normalized_name
                    for marker in ("version", "ecc", "crc")
                )
                or normalized_name.startswith(
                    (
                        "npu_chip_info_hccs_",
                        "npu_chip_roce_",
                        "npu_chip_mac_",
                        "npu_chip_info_rx_fcs_",
                        "npu_chip_info_rx_ecn_",
                    )
                )
            ):
                selected.setdefault(name, values)
        observation = self._sample_observation_metadata(selected)
        self._source_data(
            metrics,
            "npu_exporter",
            {"endpoint": url, "samples": selected, **observation},
        )
        accelerator_metrics.update(
            {
                key: value
                for key, value in observation.items()
                if key in ("observed_at", "sample_age_seconds")
            }
        )

    def _npu_device_states(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
    ) -> List[Dict[str, Any]]:
        """Build per-device state from exporter samples sharing a physical id."""

        metadata: Dict[str, Dict[str, Any]] = {}
        # Canonical devices must come from an explicit logical/physical id. Some
        # exporter metrics contain only PCIe/VDIE labels; those labels identify
        # the same card and must not create a second device record.
        for metric_samples in samples.values():
            for sample in metric_samples:
                labels = sample.get("labels", {}) or {}
                device_key = self._primary_npu_device_key(labels)
                if device_key is None:
                    continue
                item = metadata.setdefault(
                    device_key,
                    {
                        "source_device_id": device_key,
                        "physical_id": str(labels.get("id") or device_key),
                    },
                )
                for source_name, target_name in (
                    ("pcie_bus_info", "pcie_bus_info"),
                    ("vdie_id", "vdie_id"),
                    ("model_name", "model"),
                    ("namespace", "source_namespace"),
                    ("pod_name", "source_pod_name"),
                    ("container_name", "source_container_name"),
                ):
                    value = labels.get(source_name)
                    if value not in (None, ""):
                        item.setdefault(target_name, str(value))

        # Compatibility fallback for exporters which expose no numeric/logical
        # device id at all. It is deliberately used only when no primary ids
        # were found, preventing mixed id schemes from doubling the card count.
        if not metadata:
            for metric_samples in samples.values():
                for sample in metric_samples:
                    labels = sample.get("labels", {}) or {}
                    device_key = self._npu_device_key(labels)
                    if device_key is None:
                        continue
                    item = metadata.setdefault(
                        device_key,
                        {
                            "source_device_id": device_key,
                            "physical_id": device_key,
                        },
                    )
                    for source_name, target_name in (
                        ("pcie_bus_info", "pcie_bus_info"),
                        ("vdie_id", "vdie_id"),
                        ("model_name", "model"),
                        ("namespace", "source_namespace"),
                        ("pod_name", "source_pod_name"),
                        ("container_name", "source_container_name"),
                    ):
                        value = labels.get(source_name)
                        if value not in (None, ""):
                            item.setdefault(target_name, str(value))
        if not metadata:
            return []

        aliases = self._npu_device_aliases(metadata)
        # Fill metadata offered by PCIe-only auxiliary metrics onto the
        # canonical card selected above.
        for metric_samples in samples.values():
            for sample in metric_samples:
                labels = sample.get("labels", {}) or {}
                device_key = self._npu_device_key(labels, aliases)
                if device_key not in metadata:
                    continue
                item = metadata[device_key]
                for source_name, target_name in (
                    ("pcie_bus_info", "pcie_bus_info"),
                    ("vdie_id", "vdie_id"),
                    ("model_name", "model"),
                    ("namespace", "source_namespace"),
                    ("pod_name", "source_pod_name"),
                    ("container_name", "source_container_name"),
                ):
                    value = labels.get(source_name)
                    if value not in (None, ""):
                        item.setdefault(target_name, str(value))

        numeric_fields = {
            "overall_utilization": self._device_values(
                samples,
                ("npu_chip_info_overall_utilization",),
                "mean",
                aliases,
            ),
            "aicore_utilization": self._device_values(
                samples,
                ("npu_chip_info_utilization",),
                "mean",
                aliases,
            ),
            "temperature": self._device_values(
                samples, ("npu_chip_info_temperature",), "max", aliases
            ),
            "hbm_temperature": self._device_values(
                samples, ("npu_chip_info_hbm_temperature",), "max", aliases
            ),
            "power_w": self._device_values(
                samples, ("npu_chip_info_power",), "max", aliases
            ),
            "memory_total_raw": self._device_values(
                samples, ("npu_chip_info_hbm_total_memory",), "max", aliases
            ),
            "memory_used_raw": self._device_values(
                samples, ("npu_chip_info_hbm_used_memory",), "max", aliases
            ),
            "memory_utilization": self._device_values(
                samples, ("npu_chip_info_hbm_utilization",), "max", aliases
            ),
            "hbm_bandwidth_utilization": self._device_values(
                samples,
                ("npu_chip_info_hbm_bandwidth_utilization",),
                "max",
                aliases,
            ),
            "aicore_current_frequency_mhz": self._device_values(
                samples, ("npu_chip_info_aicore_current_freq",), "max", aliases
            ),
            "vector_utilization": self._device_values(
                samples, ("npu_chip_info_vector_utilization",), "max", aliases
            ),
            "process_count": self._device_values(
                samples, ("npu_chip_info_process_info_num",), "max", aliases
            ),
            "voltage_raw": self._device_values(
                samples, ("npu_chip_info_voltage",), "max", aliases
            ),
            "optical_state_code": self._device_values(
                samples, ("npu_chip_optical_state",), "max", aliases
            ),
            "link_up_count_raw": self._device_values(
                samples, ("npu_chip_link_up_num",), "max", aliases
            ),
            "bandwidth_rx_raw": self._device_values(
                samples, ("npu_chip_info_bandwidth_rx",), "max", aliases
            ),
            "bandwidth_tx_raw": self._device_values(
                samples, ("npu_chip_info_bandwidth_tx",), "max", aliases
            ),
            "hccs_total_rx_raw": self._device_values(
                samples,
                ("npu_chip_info_hccs_bandwidth_info_total_rx",),
                "max",
                aliases,
            ),
            "hccs_total_tx_raw": self._device_values(
                samples,
                ("npu_chip_info_hccs_bandwidth_info_total_tx",),
                "max",
                aliases,
            ),
            "hccs_profiling_time_raw": self._device_values(
                samples,
                ("npu_chip_info_hccs_bandwidth_info_profiling_time",),
                "max",
                aliases,
            ),
        }
        status_fields = {
            "health_status": self._device_status_values(
                samples,
                "npu_chip_info_health_status",
                "Healthy",
                "Unhealthy",
                aliases,
            ),
            "network_status": self._device_status_values(
                samples,
                "npu_chip_info_network_status",
                "Healthy",
                "Unhealthy",
                aliases,
            ),
        }
        link_status_codes = self._device_values(
            samples, ("npu_chip_info_link_status",), "max", aliases
        )
        hccs_rx_by_device = self._indexed_device_values(
            samples,
            "npu_chip_info_hccs_bandwidth_info_rx_",
            aliases,
        )
        hccs_tx_by_device = self._indexed_device_values(
            samples,
            "npu_chip_info_hccs_bandwidth_info_tx_",
            aliases,
        )
        workloads = self._device_workloads(samples, aliases)
        processes = self._device_processes(samples, aliases)

        for field, values in numeric_fields.items():
            for device_key, value in values.items():
                if device_key in metadata:
                    metadata[device_key][field] = round(value, 6)
        for field, values in status_fields.items():
            for device_key, value in values.items():
                if device_key in metadata:
                    metadata[device_key][field] = value
        for device_key, values in workloads.items():
            if device_key in metadata and values:
                metadata[device_key]["assigned_workloads"] = values
        for device_key, values in processes.items():
            if device_key in metadata and values:
                metadata[device_key]["processes"] = values
        for device_key, value in link_status_codes.items():
            if device_key in metadata:
                metadata[device_key]["link_status_code"] = round(value, 6)
        for device_key in set(hccs_rx_by_device) | set(hccs_tx_by_device):
            if device_key not in metadata:
                continue
            rx_values = hccs_rx_by_device.get(device_key, {})
            tx_values = hccs_tx_by_device.get(device_key, {})
            links = []
            for port_id in sorted(set(rx_values) | set(tx_values)):
                link = {"port_id": port_id}
                rx_value = rx_values.get(port_id)
                if isinstance(rx_value, (int, float)) and rx_value >= 0:
                    link["rx_raw"] = round(rx_value, 6)
                    link["rx_gbps"] = self._gigabytes_per_second_to_gbps(rx_value)
                tx_value = tx_values.get(port_id)
                if isinstance(tx_value, (int, float)) and tx_value >= 0:
                    link["tx_raw"] = round(tx_value, 6)
                    link["tx_gbps"] = self._gigabytes_per_second_to_gbps(tx_value)
                if len(link) > 1:
                    links.append(link)
            if links:
                metadata[device_key]["hccs_links"] = links

        for item in metadata.values():
            if "overall_utilization" in item:
                item["utilization"] = item["overall_utilization"]
            elif "aicore_utilization" in item:
                item["utilization"] = item["aicore_utilization"]
            for raw_field, standard_field in (
                ("hccs_total_rx_raw", "hccs_total_rx_gbps"),
                ("hccs_total_tx_raw", "hccs_total_tx_gbps"),
            ):
                value = item.get(raw_field)
                if isinstance(value, (int, float)) and value >= 0:
                    item[standard_field] = self._gigabytes_per_second_to_gbps(value)
                elif isinstance(value, (int, float)):
                    item.pop(raw_field, None)
            profiling_time = item.get("hccs_profiling_time_raw")
            if isinstance(profiling_time, (int, float)) and profiling_time >= 0:
                item["hccs_profiling_time_ms"] = round(profiling_time, 6)
            elif isinstance(profiling_time, (int, float)):
                item.pop("hccs_profiling_time_raw", None)
            raw_total = item.pop("memory_total_raw", None)
            raw_used = item.pop("memory_used_raw", None)
            if isinstance(raw_total, (int, float)):
                item["memory_total_gb"] = self._hbm_total_gib([float(raw_total)])
            if isinstance(raw_used, (int, float)):
                item["memory_used_gb"] = self._hbm_total_gib(
                    [max(0.0, float(raw_used))],
                    reference_values=(
                        [float(raw_total)]
                        if isinstance(raw_total, (int, float))
                        else None
                    ),
                )
            if isinstance(raw_total, (int, float)) and isinstance(
                raw_used, (int, float)
            ):
                normalized_total = max(0.0, float(raw_total))
                normalized_used = max(0.0, float(raw_used))
                item["memory_free_gb"] = self._hbm_total_gib(
                    [max(0.0, normalized_total - normalized_used)],
                    reference_values=[normalized_total],
                )
                if "memory_utilization" not in item and normalized_total > 0:
                    item["memory_utilization"] = round(
                        min(normalized_used / normalized_total * 100.0, 100.0),
                        6,
                    )

        return sorted(metadata.values(), key=self._npu_device_sort_key)

    def _gigabytes_per_second_to_gbps(self, value: float) -> float:
        """Convert Huawei NPU Exporter HCCS GB/s gauges to decimal Gbps."""
        return round(float(value) * 8.0, 6)

    def _indexed_device_values(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
        metric_prefix: str,
        aliases: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Dict[int, float]]:
        """Group suffixed metrics such as HCCS ``rx_1`` by card and port."""

        values_by_device: Dict[str, Dict[int, float]] = {}
        for metric_name, metric_samples in samples.items():
            if not metric_name.startswith(metric_prefix):
                continue
            suffix = metric_name[len(metric_prefix) :]
            if not suffix.isdigit():
                continue
            port_id = int(suffix)
            for sample in metric_samples:
                device_key = self._npu_device_key(
                    sample.get("labels", {}) or {}, aliases
                )
                value = sample.get("value")
                if device_key is None or not isinstance(value, (int, float)):
                    continue
                device_values = values_by_device.setdefault(device_key, {})
                device_values[port_id] = max(
                    device_values.get(port_id, float("-inf")),
                    float(value),
                )
        return values_by_device

    def _device_values(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
        metric_names: Iterable[str],
        aggregate: str,
        aliases: Optional[Dict[str, str]] = None,
    ) -> Dict[str, float]:
        for metric_name in metric_names:
            values: Dict[str, List[float]] = {}
            for sample in samples.get(metric_name, []):
                key = self._npu_device_key(
                    sample.get("labels", {}) or {}, aliases
                )
                value = sample.get("value")
                if key is None or not isinstance(value, (int, float)):
                    continue
                values.setdefault(key, []).append(float(value))
            if not values:
                continue
            if aggregate == "max":
                return {key: max(items) for key, items in values.items()}
            if aggregate == "sum":
                return {key: sum(items) for key, items in values.items()}
            return {key: fmean(items) for key, items in values.items()}
        return {}

    def _device_status_values(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
        metric_name: str,
        healthy: str,
        unhealthy: str,
        aliases: Optional[Dict[str, str]] = None,
    ) -> Dict[str, str]:
        values: Dict[str, int] = {}
        for sample in samples.get(metric_name, []):
            key = self._npu_device_key(
                sample.get("labels", {}) or {}, aliases
            )
            if key is None:
                continue
            value = 1 if float(sample.get("value", 0)) >= 1 else 0
            values[key] = min(values.get(key, 1), value)
        return {
            key: healthy if value == 1 else unhealthy
            for key, value in values.items()
        }

    def _device_workloads(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
        aliases: Optional[Dict[str, str]] = None,
    ) -> Dict[str, List[Dict[str, Any]]]:
        metric_fields = {
            "npu_container_info": None,
            "container_npu_total_memory": "memory_total_raw",
            "container_npu_used_memory": "memory_used_raw",
            "container_npu_utilization": "npu_utilization",
        }
        grouped: Dict[
            str,
            Dict[tuple[str, str, str], Dict[str, Any]],
        ] = {}
        for metric_name, target_field in metric_fields.items():
            for sample in samples.get(metric_name, []):
                labels = sample.get("labels", {}) or {}
                key = self._npu_device_key(labels, aliases)
                namespace = str(labels.get("namespace") or "").strip()
                pod_name = str(labels.get("pod_name") or "").strip()
                container_name = str(labels.get("container_name") or "").strip()
                if key is None or not pod_name:
                    continue

                workload_key = (namespace, pod_name, container_name)
                workload = grouped.setdefault(key, {}).setdefault(
                    workload_key,
                    {
                        "namespace": namespace,
                        "pod_name": pod_name,
                        "container_name": container_name,
                    },
                )
                container_id = labels.get("containerID") or labels.get("container_id")
                if container_id not in (None, ""):
                    workload["container_id"] = str(container_id)
                source_device_id = (
                    labels.get("id")
                    or labels.get("npuID")
                    or labels.get("device_id")
                )
                if source_device_id not in (None, ""):
                    workload["source_device_id"] = str(source_device_id)

                value = sample.get("value")
                if target_field is None or not isinstance(value, (int, float)):
                    continue
                numeric_value = max(0.0, float(value))
                workload[target_field] = max(
                    float(workload.get(target_field, 0.0)),
                    numeric_value,
                )

        result: Dict[str, List[Dict[str, Any]]] = {}
        for device_key, workloads in grouped.items():
            items = []
            for workload in workloads.values():
                raw_total = workload.pop("memory_total_raw", None)
                raw_used = workload.pop("memory_used_raw", None)
                if isinstance(raw_total, (int, float)):
                    workload["memory_total_gb"] = self._hbm_total_gib(
                        [float(raw_total)]
                    )
                if isinstance(raw_used, (int, float)):
                    workload["memory_used_gb"] = self._hbm_total_gib(
                        [float(raw_used)],
                        reference_values=(
                            [float(raw_total)]
                            if isinstance(raw_total, (int, float))
                            else None
                        ),
                    )
                if isinstance(raw_total, (int, float)) and isinstance(
                    raw_used, (int, float)
                ):
                    workload["memory_free_gb"] = self._hbm_total_gib(
                        [max(0.0, float(raw_total) - float(raw_used))],
                        reference_values=[float(raw_total)],
                    )
                    if float(raw_total) > 0:
                        workload["memory_utilization"] = round(
                            min(float(raw_used) / float(raw_total) * 100.0, 100.0),
                            6,
                        )
                items.append(workload)
            result[device_key] = sorted(
                items,
                key=lambda item: (
                    str(item.get("namespace") or ""),
                    str(item.get("pod_name") or ""),
                    str(item.get("container_name") or ""),
                    str(item.get("container_id") or ""),
                ),
            )
        return result

    def _device_processes(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
        aliases: Optional[Dict[str, str]] = None,
    ) -> Dict[str, List[Dict[str, Any]]]:
        grouped: Dict[str, Dict[tuple[str, str, str, str, str], Dict[str, Any]]] = {}
        for sample in samples.get("npu_chip_info_process_info", []):
            labels = sample.get("labels", {}) or {}
            device_key = self._npu_device_key(labels, aliases)
            process_id = str(labels.get("process_id") or "").strip()
            namespace = str(labels.get("namespace") or "").strip()
            pod_name = str(labels.get("pod_name") or "").strip()
            container_name = str(labels.get("container_name") or "").strip()
            container_id = str(labels.get("container_id") or "").strip()
            if device_key is None or not any(
                (process_id, pod_name, container_name, container_id)
            ):
                continue
            process_key = (
                process_id,
                namespace,
                pod_name,
                container_name,
                container_id,
            )
            item: Dict[str, Any] = {}
            for key, value in (
                ("process_id", process_id),
                ("namespace", namespace),
                ("pod_name", pod_name),
                ("container_name", container_name),
                ("container_id", container_id),
            ):
                if value:
                    item[key] = value
            grouped.setdefault(device_key, {})[process_key] = item
        return {
            device_key: [items[key] for key in sorted(items)]
            for device_key, items in grouped.items()
        }

    def _primary_npu_device_key(
        self, labels: Dict[str, Any]
    ) -> Optional[str]:
        for name in ("id", "npuID", "device_id", "chip_id", "logic_id"):
            value = labels.get(name)
            if value not in (None, ""):
                return str(value)
        return None

    def _npu_device_key(
        self,
        labels: Dict[str, Any],
        aliases: Optional[Dict[str, str]] = None,
    ) -> Optional[str]:
        primary = self._primary_npu_device_key(labels)
        if primary is not None:
            return primary
        value = labels.get("pcie_bus_info") or labels.get("vdie_id")
        if value in (None, ""):
            return None
        alias = str(value)
        return aliases.get(alias, alias) if aliases else alias

    def _npu_device_aliases(
        self, metadata: Dict[str, Dict[str, Any]]
    ) -> Dict[str, str]:
        aliases: Dict[str, str] = {}
        for device_key, item in metadata.items():
            aliases[device_key] = device_key
            for name in ("pcie_bus_info", "vdie_id"):
                value = item.get(name)
                if value not in (None, ""):
                    aliases[str(value)] = device_key
        return aliases

    def _npu_device_sort_key(self, item: Dict[str, Any]) -> tuple[int, Any]:
        value = str(item.get("physical_id") or item.get("source_device_id") or "")
        try:
            return 0, int(value)
        except ValueError:
            return 1, value.casefold()

    def _endpoint_url(self, internal_ip: str) -> str:
        host = f"[{internal_ip}]" if ":" in internal_ip else internal_ip
        path = self.config.path if self.config.path.startswith("/") else f"/{self.config.path}"
        return f"{self.config.scheme}://{host}:{self.config.port}{path}"

    def _filesystem_capacity(
        self, samples: Dict[str, List[Dict[str, Any]]]
    ) -> Optional[Dict[str, Any]]:
        if not isinstance(self.config, NodeExporterInterfaceConfig):
            return None
        available_samples = samples.get("node_filesystem_avail_bytes", [])
        size_samples = samples.get("node_filesystem_size_bytes", [])
        for mountpoint in self.config.filesystem_mountpoints:
            candidates = [
                sample
                for sample in available_samples
                if sample["labels"].get("mountpoint") == mountpoint
                and sample["labels"].get("fstype") not in ("tmpfs", "overlay", "squashfs")
            ]
            if candidates:
                selected = max(candidates, key=lambda item: float(item["value"]))
                device = selected["labels"].get("device")
                sizes = [
                    float(sample["value"])
                    for sample in size_samples
                    if sample["labels"].get("mountpoint") == mountpoint
                    and (not device or sample["labels"].get("device") == device)
                ]
                return {
                    "mountpoint": mountpoint,
                    "available_bytes": float(selected["value"]),
                    "size_bytes": max(sizes) if sizes else None,
                }
        return None

    def _cpu_model(self, samples: Dict[str, List[Dict[str, Any]]]) -> Optional[str]:
        models = [
            str(sample["labels"].get("model_name") or "").strip()
            for sample in samples.get("node_cpu_info", [])
        ]
        models = [model for model in models if model]
        return Counter(models).most_common(1)[0][0] if models else None

    def _network_bandwidth(
        self, node_id: str, samples: Dict[str, List[Dict[str, Any]]]
    ) -> Optional[float]:
        if not isinstance(self.config, NodeExporterInterfaceConfig):
            return None
        interfaces = self.config.network_interfaces.get(node_id) or self.config.default_network_interfaces
        if not interfaces:
            return None

        speed_samples = samples.get("node_network_speed_bytes", [])
        speeds = [
            float(sample["value"])
            for sample in speed_samples
            if sample["labels"].get("device") in interfaces and float(sample["value"]) > 0
        ]
        if not speeds:
            return None
        bytes_per_second = sum(speeds) if self.config.network_bandwidth_mode == "sum" else max(speeds)
        return round(bytes_per_second * 8 / 1_000_000_000, 6)

    def _values(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
        names: Iterable[str],
    ) -> List[float]:
        for name in names:
            values = [float(sample["value"]) for sample in samples.get(name, [])]
            if values:
                return values
        return []

    def _first_value(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
        names: Iterable[str],
        aggregate: Callable[[Iterable[float]], float] = lambda values: list(values)[0],
    ) -> Optional[float]:
        values = self._values(samples, names)
        return float(aggregate(values)) if values else None

    def _hbm_total_gib(
        self,
        values: List[float],
        reference_values: Optional[List[float]] = None,
    ) -> float:
        unit = self.config.hbm_value_unit
        total = sum(values)
        references = reference_values or values
        if unit == "bytes" or (unit == "auto" and max(references) >= 1024**3):
            total /= 1024**3
        elif unit == "mib" or (unit == "auto" and max(references) >= 1024):
            total /= 1024
        return round(total, 6)

    def _first_sample_label(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
        metric_names: Iterable[str],
        label_names: Iterable[str],
    ) -> Optional[str]:
        for metric_name in metric_names:
            for sample in samples.get(metric_name, []):
                for label_name in label_names:
                    value = sample["labels"].get(label_name)
                    if value not in (None, ""):
                        return str(value)
        return None

    def _first_label_any_sample(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
        label_names: Iterable[str],
    ) -> Optional[str]:
        """Find version labels even when exporter metric names differ by release."""
        for metric_samples in samples.values():
            for sample in metric_samples:
                for label_name in label_names:
                    value = sample["labels"].get(label_name)
                    if value not in (None, ""):
                        return str(value)
        return None

    def _binary_device_status(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
        metric_name: str,
    ) -> Optional[Dict[str, Any]]:
        """Summarize Huawei 0/1 device status metrics, taking the worst duplicate."""
        values_by_device: Dict[str, int] = {}
        for index, sample in enumerate(samples.get(metric_name, [])):
            labels = sample.get("labels", {})
            device_id = next(
                (
                    str(labels[name])
                    for name in ("id", "device_id", "chip_id", "logic_id", "vdie_id")
                    if labels.get(name) not in (None, "")
                ),
                f"sample-{index}",
            )
            value = 1 if float(sample.get("value", 0)) >= 1 else 0
            if device_id in values_by_device:
                values_by_device[device_id] = min(values_by_device[device_id], value)
            else:
                values_by_device[device_id] = value

        if not values_by_device:
            return None
        healthy_count = sum(values_by_device.values())
        total_count = len(values_by_device)
        return {
            "status": "Healthy" if healthy_count == total_count else "Unhealthy",
            "healthy_count": healthy_count,
            "unhealthy_count": total_count - healthy_count,
        }

    def _labeled_values(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
        metric_name: str,
        label_name: str,
    ) -> Dict[str, float]:
        return {
            str(sample["labels"].get(label_name, "unknown")): float(sample["value"])
            for sample in samples.get(metric_name, [])
        }

    def _cpu_seconds_by_mode(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
    ) -> Dict[str, float]:
        totals: Dict[str, float] = {}
        for sample in samples.get("node_cpu_seconds_total", []):
            mode = str((sample.get("labels") or {}).get("mode") or "unknown")
            totals[mode] = totals.get(mode, 0.0) + float(sample.get("value", 0.0))
        return {mode: round(value, 6) for mode, value in totals.items()}

    def _sample_observation_metadata(
        self,
        samples: Dict[str, List[Dict[str, Any]]],
    ) -> Dict[str, Any]:
        fetched_at = float(self.clock_func())
        timestamps = [
            self._timestamp_seconds(sample.get("timestamp"))
            for metric_samples in samples.values()
            for sample in metric_samples
            if sample.get("timestamp") is not None
        ]
        observed_epoch = max(timestamps) if timestamps else fetched_at
        return {
            "fetched_at_epoch": round(fetched_at, 6),
            "observed_at_epoch": round(observed_epoch, 6),
            "observed_at": datetime.fromtimestamp(
                observed_epoch, tz=timezone.utc
            ).isoformat().replace("+00:00", "Z"),
            "sample_age_seconds": round(max(0.0, fetched_at - observed_epoch), 6),
            "sample_timestamp_source": "exporter" if timestamps else "collector",
        }

    def _timestamp_seconds(self, value: Any) -> float:
        timestamp = float(value)
        # Prometheus text timestamps are usually milliseconds; tolerate seconds.
        if timestamp > 100_000_000_000:
            timestamp /= 1000.0
        return timestamp

    def _counter_snapshot(
        self, samples: Dict[str, List[Dict[str, Any]]]
    ) -> Dict[str, Dict[str, float]]:
        return {
            "disk_read_bytes_total": self._labeled_values(
                samples, "node_disk_read_bytes_total", "device"
            ),
            "disk_written_bytes_total": self._labeled_values(
                samples, "node_disk_written_bytes_total", "device"
            ),
        }

    def _source_data(self, metrics: Dict[str, Any], source: str, payload: Dict[str, Any]) -> None:
        metrics.setdefault("source_data", {})[source] = payload

    def _record_error(self, metrics: Dict[str, Any], message: str) -> None:
        metrics.setdefault("collection_errors", []).append(message)
