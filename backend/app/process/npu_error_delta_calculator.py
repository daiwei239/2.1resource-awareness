from __future__ import annotations

from copy import deepcopy
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Set

from app.input.quantity import numeric
from app.process.history_store import ProcessHistoryStore
from app.schemas.resource_schema import ProcessedResourceState


ECC_WARNING_COUNTERS = {
    "npu_chip_info_hbm_ecc_total_single_bit_error_cnt",
}
ECC_CRITICAL_COUNTERS = {
    "npu_chip_info_hbm_ecc_total_double_bit_error_cnt",
    "npu_chip_info_hbm_ecc_single_bit_isolated_pages_cnt",
    "npu_chip_info_hbm_ecc_double_bit_isolated_pages_cnt",
}
CRC_COUNTERS = {
    *(f"npu_chip_info_hccs_statistic_info_crc_err_cnt_{index}" for index in range(1, 8)),
    "npu_chip_info_sio_crc_rx_err_cnt",
    "npu_chip_info_sio_crc_tx_err_cnt",
}
NETWORK_COUNTER_FIELDS = {
    "npu_chip_roce_rx_all_pkt_num": "roce_rx_packets_delta",
    "npu_chip_roce_tx_all_pkt_num": "roce_tx_packets_delta",
    "npu_chip_roce_rx_err_pkt_num": "roce_rx_error_delta",
    "npu_chip_roce_tx_err_pkt_num": "roce_tx_error_delta",
    "npu_chip_roce_new_pkt_rty_num": "roce_retry_delta",
    "npu_chip_roce_out_of_order_num": "roce_out_of_order_delta",
    "npu_chip_roce_qp_status_err_num": "roce_qp_error_delta",
    "npu_chip_roce_unexpected_ack_num": "roce_unexpected_ack_delta",
    "npu_chip_roce_verification_err_num": "roce_verification_error_delta",
    "npu_chip_roce_rx_cnp_pkt_num": "roce_cnp_delta",
    "npu_chip_roce_tx_cnp_pkt_num": "roce_cnp_delta",
    "npu_chip_info_rx_ecn_num": "roce_ecn_delta",
    "npu_chip_mac_rx_bad_oct_num": "mac_bad_octets_delta",
    "npu_chip_mac_tx_bad_oct_num": "mac_bad_octets_delta",
    "npu_chip_mac_rx_bad_pkt_num": "mac_bad_packets_delta",
    "npu_chip_mac_tx_bad_pkt_num": "mac_bad_packets_delta",
    "npu_chip_info_rx_fcs_num": "fcs_error_delta",
    "npu_chip_mac_rx_pause_num": "pause_frames_delta",
    "npu_chip_mac_tx_pause_num": "pause_frames_delta",
    "npu_chip_mac_rx_pfc_pkt_num": "pfc_frames_delta",
    "npu_chip_mac_tx_pfc_pkt_num": "pfc_frames_delta",
}
HCCS_RX_COUNTERS = {
    f"npu_chip_info_hccs_statistic_info_rx_cnt_{index}" for index in range(1, 8)
}
HCCS_TX_COUNTERS = {
    f"npu_chip_info_hccs_statistic_info_tx_cnt_{index}" for index in range(1, 8)
}
ROCE_FAILURE_COUNTERS = {
    "npu_chip_roce_rx_err_pkt_num",
    "npu_chip_roce_tx_err_pkt_num",
    "npu_chip_roce_qp_status_err_num",
    "npu_chip_roce_unexpected_ack_num",
    "npu_chip_roce_verification_err_num",
}
MAC_FAILURE_COUNTERS = {
    "npu_chip_mac_rx_bad_pkt_num",
    "npu_chip_mac_tx_bad_pkt_num",
    "npu_chip_info_rx_fcs_num",
}
NETWORK_FAILURE_COUNTERS = CRC_COUNTERS | ROCE_FAILURE_COUNTERS | MAC_FAILURE_COUNTERS
TRACKED_COUNTERS = (
    ECC_WARNING_COUNTERS
    | ECC_CRITICAL_COUNTERS
    | CRC_COUNTERS
    | set(NETWORK_COUNTER_FIELDS)
    | HCCS_RX_COUNTERS
    | HCCS_TX_COUNTERS
)
COUNTER_SEPARATOR = "|npu="


class NpuErrorDeltaCalculator:
    """Convert cumulative NPU reliability and fabric counters into interval deltas."""

    def apply_persistent(
        self,
        state: ProcessedResourceState,
        history_store: ProcessHistoryStore,
        observed_resource_ids: Optional[Iterable[str]] = None,
    ) -> None:
        """Apply interval deltas and stage baselines independently of history samples."""

        if not state.resources:
            return
        cluster_id = str(
            state.resources[0].attributes.get("cluster_id") or "unknown-cluster"
        )
        previous_state = history_store.npu_device_counter_state(cluster_id)
        next_state = deepcopy(previous_state)
        selected = (
            {str(resource_id) for resource_id in observed_resource_ids}
            if observed_resource_ids is not None
            else None
        )

        for resource in state.resources:
            node_id = str(resource.attributes.get("node_id") or resource.id)
            previous_node = previous_state.get(node_id, {})
            if not isinstance(previous_node, dict):
                previous_node = {}
            if selected is not None and resource.id not in selected:
                self._apply_saved_device_values(resource.metrics, previous_node)
                continue

            current_counters = self._current_counters(resource.metrics)
            if not current_counters:
                # A missing optional exporter response must not erase the last
                # known device error state or advance its counter baseline.
                self._apply_saved_device_values(resource.metrics, previous_node)
                continue
            previous_counters = previous_node.get("counters", {})
            deltas = (
                self._counter_deltas(previous_counters, current_counters)
                if isinstance(previous_counters, dict) and previous_counters
                else {}
            )
            device_values = self._device_delta_values(
                resource.metrics,
                current_counters,
                deltas,
                self._counter_interval_seconds(
                    previous_node.get("observed_at"),
                    state.timestamp,
                ),
            )
            self._apply_health(resource.attributes, resource.metrics, deltas)
            self._apply_device_values(
                resource.metrics,
                device_values,
                state.timestamp,
            )
            next_state[node_id] = {
                "counters": current_counters,
                "device_deltas": device_values,
                "observed_at": state.timestamp,
            }

        history_store.stage_npu_device_counter_state(cluster_id, next_state)

    def apply(
        self,
        state: ProcessedResourceState,
        previous_snapshots: Iterable[Dict[str, Any]],
    ) -> Dict[str, Dict[str, float]]:
        previous_by_node = self._latest_counters(previous_snapshots)
        current_by_node: Dict[str, Dict[str, float]] = {}

        for resource in state.resources:
            node_id = str(resource.attributes.get("node_id") or resource.id)
            counters = self._current_counters(resource.metrics)
            if not counters:
                continue
            current_by_node[node_id] = counters

            previous = previous_by_node.get(node_id)
            if not isinstance(previous, dict):
                # The first observation establishes a baseline. Existing totals
                # must not be reported as errors that happened in this interval.
                continue
            deltas = self._counter_deltas(previous, counters)
            self._apply_health(resource.attributes, resource.metrics, deltas)
            self._apply_device_deltas(resource.metrics, deltas)

        return current_by_node

    def _current_counters(self, metrics: Dict[str, Any]) -> Dict[str, float]:
        samples = (
            metrics.get("source_data", {})
            .get("npu_exporter", {})
            .get("samples", {})
        )
        if not isinstance(samples, dict):
            return {}

        counters: Dict[str, float] = {}
        for metric_name in TRACKED_COUNTERS:
            metric_samples = samples.get(metric_name)
            if not isinstance(metric_samples, list):
                continue
            for sample in metric_samples:
                if not isinstance(sample, dict):
                    continue
                labels = sample.get("labels", {}) or {}
                if not isinstance(labels, dict):
                    labels = {}
                device_id = str(
                    labels.get("id")
                    or labels.get("pcie_bus_info")
                    or labels.get("vdie_id")
                    or "unknown"
                )
                value = sample.get("value")
                if not isinstance(value, (int, float)):
                    continue
                key = f"{metric_name}{COUNTER_SEPARATOR}{device_id}"
                # Exporters can occasionally expose duplicate label sets. A
                # counter's maximum value is the safe cumulative observation.
                counters[key] = max(counters.get(key, 0.0), max(0.0, float(value)))
        return counters

    def _latest_counters(
        self,
        snapshots: Iterable[Dict[str, Any]],
    ) -> Dict[str, Dict[str, float]]:
        latest_by_node: Dict[str, Dict[str, float]] = {}
        for snapshot in reversed(list(snapshots)):
            value = snapshot.get("npu_error_counters_by_node")
            if not isinstance(value, dict):
                continue
            for node_id, counters in value.items():
                if (
                    node_id not in latest_by_node
                    and isinstance(counters, dict)
                    and counters
                ):
                    latest_by_node[str(node_id)] = counters
        return latest_by_node

    def _counter_deltas(
        self,
        previous: Dict[str, Any],
        current: Dict[str, float],
    ) -> Dict[str, float]:
        deltas: Dict[str, float] = {}
        for key, current_value in current.items():
            previous_value = previous.get(key)
            if not isinstance(previous_value, (int, float)):
                continue
            # A lower current value means the exporter/device counter reset.
            # Treat it as a new baseline instead of creating a negative delta.
            if current_value < float(previous_value):
                continue
            deltas[key] = current_value - float(previous_value)
        return deltas

    def _apply_health(
        self,
        attributes: Dict[str, Any],
        metrics: Dict[str, Any],
        deltas: Dict[str, float],
    ) -> None:
        warning_devices = self._devices_with_delta(deltas, ECC_WARNING_COUNTERS)
        critical_devices = self._devices_with_delta(deltas, ECC_CRITICAL_COUNTERS)
        network_devices = self._devices_with_delta(deltas, NETWORK_FAILURE_COUNTERS)
        if not warning_devices and not critical_devices and not network_devices:
            return

        accelerator = metrics.setdefault("accelerator", {})
        total_count = int(
            numeric(attributes.get("accelerator", {}).get("accelerator_total_count"))
        )

        if critical_devices:
            accelerator["accelerator_health_status"] = "Unhealthy"
            self._merge_counts(
                accelerator,
                total_count,
                len(critical_devices),
                "accelerator_healthy_count",
                "accelerator_unhealthy_count",
            )
        elif warning_devices and accelerator.get("accelerator_health_status") not in (
            "Unhealthy",
            "Fault",
        ):
            accelerator["accelerator_health_status"] = "Warning"

        if network_devices:
            accelerator["accelerator_network_status"] = "Unhealthy"
            self._merge_counts(
                accelerator,
                total_count,
                len(network_devices),
                "accelerator_network_healthy_count",
                "accelerator_network_unhealthy_count",
            )

    def _devices_with_delta(
        self,
        deltas: Dict[str, float],
        metric_names: Set[str],
    ) -> Set[str]:
        devices: Set[str] = set()
        for key, delta in deltas.items():
            if delta <= 0 or COUNTER_SEPARATOR not in key:
                continue
            metric_name, device_id = key.split(COUNTER_SEPARATOR, 1)
            if metric_name in metric_names:
                devices.add(device_id)
        return devices

    def _apply_device_deltas(
        self,
        metrics: Dict[str, Any],
        deltas: Dict[str, float],
    ) -> None:
        grouped = self._group_device_counter_values(
            deltas,
            deltas,
            aliases=None,
        )
        self._apply_device_values(metrics, grouped)

    def _device_delta_values(
        self,
        metrics: Dict[str, Any],
        current_counters: Dict[str, float],
        deltas: Dict[str, float],
        interval_seconds: Optional[float] = None,
    ) -> Dict[str, Dict[str, Any]]:
        return self._group_device_counter_values(
            current_counters,
            deltas,
            aliases=self._device_aliases(metrics),
            interval_seconds=interval_seconds,
        )

    def _group_device_counter_values(
        self,
        observed_keys: Iterable[str],
        deltas: Dict[str, float],
        aliases: Optional[Dict[str, str]],
        interval_seconds: Optional[float] = None,
    ) -> Dict[str, Dict[str, Any]]:
        values_by_device: Dict[str, Dict[str, Any]] = {}
        for key in observed_keys:
            metric_name, device_id = self._split_counter_key(key)
            canonical = aliases.get(device_id) if aliases is not None else device_id
            field = self._delta_field(metric_name)
            link_field = self._hccs_link_delta_field(metric_name)
            if canonical is None:
                continue
            values = values_by_device.setdefault(canonical, {})
            if field is not None:
                values.setdefault(field, 0.0)
            if link_field is not None:
                port_id, field_name = link_field
                values.setdefault("_hccs_links", {}).setdefault(port_id, {}).setdefault(
                    field_name, 0.0
                )

        for key, delta in deltas.items():
            if delta <= 0:
                continue
            metric_name, device_id = self._split_counter_key(key)
            canonical = aliases.get(device_id) if aliases is not None else device_id
            field = self._delta_field(metric_name)
            link_field = self._hccs_link_delta_field(metric_name)
            if canonical is None:
                continue
            values = values_by_device.setdefault(canonical, {})
            if field is not None:
                values[field] = values.get(field, 0.0) + float(delta)
            if link_field is not None:
                port_id, field_name = link_field
                link_values = values.setdefault("_hccs_links", {}).setdefault(
                    port_id, {}
                )
                link_values[field_name] = link_values.get(field_name, 0.0) + float(
                    delta
                )

        return {
            device_id: self._finalize_device_counter_values(
                values,
                interval_seconds,
            )
            for device_id, values in values_by_device.items()
        }

    def _finalize_device_counter_values(
        self,
        values: Dict[str, Any],
        interval_seconds: Optional[float] = None,
    ) -> Dict[str, Any]:
        finalized = {
            field: round(float(value), 6)
            for field, value in values.items()
            if field != "_hccs_links" and isinstance(value, (int, float))
        }
        links = values.get("_hccs_links", {})
        if isinstance(links, dict) and links:
            finalized["hccs_links"] = [
                {
                    "port_id": int(port_id),
                    **{
                        field: round(float(value), 6)
                        for field, value in link_values.items()
                        if isinstance(value, (int, float))
                    },
                }
                for port_id, link_values in sorted(links.items())
                if isinstance(link_values, dict)
            ]

        packet_total = finalized.get("roce_rx_packets_delta", 0.0) + finalized.get(
            "roce_tx_packets_delta", 0.0
        )
        packet_errors = finalized.get("roce_rx_error_delta", 0.0) + finalized.get(
            "roce_tx_error_delta", 0.0
        )
        if packet_total > 0:
            finalized["roce_error_rate"] = round(
                packet_errors / packet_total * 100.0,
                9,
            )

        error_fields = (
            "crc_error_delta",
            "roce_rx_error_delta",
            "roce_tx_error_delta",
            "roce_qp_error_delta",
            "roce_unexpected_ack_delta",
            "roce_verification_error_delta",
            "mac_bad_packets_delta",
            "fcs_error_delta",
        )
        if any(field in finalized for field in error_fields):
            finalized["network_error_delta"] = round(
                sum(float(finalized.get(field, 0.0)) for field in error_fields),
                6,
            )
        if isinstance(interval_seconds, (int, float)) and interval_seconds > 0:
            interval = float(interval_seconds)
            finalized["counter_interval_seconds"] = round(interval, 6)
            for delta_field, rate_field in (
                ("roce_rx_packets_delta", "roce_rx_packets_per_second"),
                ("roce_tx_packets_delta", "roce_tx_packets_per_second"),
                ("network_error_delta", "network_errors_per_second"),
                ("pause_frames_delta", "pause_frames_per_second"),
                ("pfc_frames_delta", "pfc_frames_per_second"),
            ):
                if delta_field in finalized:
                    finalized[rate_field] = round(
                        float(finalized[delta_field]) / interval,
                        9,
                    )
            for link in finalized.get("hccs_links", []):
                for delta_field, rate_field in (
                    ("rx_counter_delta", "rx_counter_per_second"),
                    ("tx_counter_delta", "tx_counter_per_second"),
                    ("crc_error_delta", "crc_errors_per_second"),
                ):
                    if delta_field in link:
                        link[rate_field] = round(
                            float(link[delta_field]) / interval,
                            9,
                        )
        return finalized

    def _apply_saved_device_values(
        self,
        metrics: Dict[str, Any],
        node_state: Dict[str, Any],
    ) -> None:
        values = node_state.get("device_deltas", {})
        if not isinstance(values, dict):
            return
        self._apply_device_values(
            metrics,
            values,
            str(node_state.get("observed_at") or "") or None,
        )

    def _apply_device_values(
        self,
        metrics: Dict[str, Any],
        values_by_device: Dict[str, Dict[str, Any]],
        observed_at: Optional[str] = None,
    ) -> None:
        devices = metrics.get("accelerator", {}).get("devices")
        if not isinstance(devices, list):
            return
        aliases = self._device_aliases(metrics)
        for device in devices:
            if not isinstance(device, dict):
                continue
            identifiers = self._device_identifiers(device)
            canonical = next(
                (aliases[value] for value in identifiers if value in aliases),
                None,
            )
            values = values_by_device.get(canonical or "")
            if not isinstance(values, dict) or not values:
                continue
            device.update(
                {
                    field: value
                    for field, value in values.items()
                    if field != "hccs_links"
                }
            )
            self._merge_hccs_links(device, values.get("hccs_links"))
            if observed_at:
                device["error_counter_observed_at"] = observed_at
            if values.get("ecc_critical_delta", 0) > 0:
                device["health_status"] = "Unhealthy"
            elif values.get("ecc_warning_delta", 0) > 0 and device.get(
                "health_status"
            ) not in ("Unhealthy", "Fault"):
                device["health_status"] = "Warning"
            if values.get("network_error_delta", 0) > 0:
                device["network_status"] = "Unhealthy"
        self._apply_aggregate_from_device_values(metrics, values_by_device)

    def _merge_hccs_links(
        self,
        device: Dict[str, Any],
        incoming_links: Any,
    ) -> None:
        if not isinstance(incoming_links, list) or not incoming_links:
            return
        merged: Dict[int, Dict[str, Any]] = {}
        existing_links = device.get("hccs_links")
        if isinstance(existing_links, list):
            for link in existing_links:
                if not isinstance(link, dict) or not isinstance(
                    link.get("port_id"), (int, float)
                ):
                    continue
                merged[int(link["port_id"])] = dict(link)
        for link in incoming_links:
            if not isinstance(link, dict) or not isinstance(
                link.get("port_id"), (int, float)
            ):
                continue
            port_id = int(link["port_id"])
            merged.setdefault(port_id, {"port_id": port_id}).update(link)
        if merged:
            device["hccs_links"] = [merged[port_id] for port_id in sorted(merged)]

    def _apply_aggregate_from_device_values(
        self,
        metrics: Dict[str, Any],
        values_by_device: Dict[str, Dict[str, Any]],
    ) -> None:
        accelerator = metrics.get("accelerator")
        if not isinstance(accelerator, dict):
            return
        devices = accelerator.get("devices")
        total_count = len(devices) if isinstance(devices, list) else 0
        critical_count = sum(
            values.get("ecc_critical_delta", 0) > 0
            for values in values_by_device.values()
        )
        warning_count = sum(
            values.get("ecc_warning_delta", 0) > 0
            for values in values_by_device.values()
        )
        network_error_count = sum(
            values.get("network_error_delta", 0) > 0
            for values in values_by_device.values()
        )
        if critical_count:
            accelerator["accelerator_health_status"] = "Unhealthy"
            self._merge_counts(
                accelerator,
                total_count,
                critical_count,
                "accelerator_healthy_count",
                "accelerator_unhealthy_count",
            )
        elif warning_count and accelerator.get("accelerator_health_status") not in (
            "Unhealthy",
            "Fault",
        ):
            accelerator["accelerator_health_status"] = "Warning"
        if network_error_count:
            accelerator["accelerator_network_status"] = "Unhealthy"
            self._merge_counts(
                accelerator,
                total_count,
                network_error_count,
                "accelerator_network_healthy_count",
                "accelerator_network_unhealthy_count",
            )

    def _device_aliases(self, metrics: Dict[str, Any]) -> Dict[str, str]:
        devices = metrics.get("accelerator", {}).get("devices")
        if not isinstance(devices, list):
            return {}
        aliases: Dict[str, str] = {}
        for device in devices:
            if not isinstance(device, dict):
                continue
            identifiers = self._device_identifiers(device)
            if not identifiers:
                continue
            canonical = str(
                device.get("source_device_id")
                or device.get("physical_id")
                or identifiers[0]
            )
            for identifier in identifiers:
                aliases[identifier] = canonical
        return aliases

    @staticmethod
    def _device_identifiers(device: Dict[str, Any]) -> List[str]:
        return [
            str(value)
            for field in (
                "source_device_id",
                "physical_id",
                "pcie_bus_info",
                "vdie_id",
                "device_id",
            )
            if (value := device.get(field)) not in (None, "")
        ]

    @staticmethod
    def _split_counter_key(key: str) -> tuple[str, str]:
        if COUNTER_SEPARATOR not in key:
            return key, ""
        return tuple(key.split(COUNTER_SEPARATOR, 1))

    @staticmethod
    def _delta_field(metric_name: str) -> Optional[str]:
        if metric_name in ECC_WARNING_COUNTERS:
            return "ecc_warning_delta"
        if metric_name in ECC_CRITICAL_COUNTERS:
            return "ecc_critical_delta"
        if metric_name in CRC_COUNTERS:
            return "crc_error_delta"
        return NETWORK_COUNTER_FIELDS.get(metric_name)

    @staticmethod
    def _hccs_link_delta_field(metric_name: str) -> Optional[tuple[int, str]]:
        prefixes = (
            (
                "npu_chip_info_hccs_statistic_info_rx_cnt_",
                "rx_counter_delta",
            ),
            (
                "npu_chip_info_hccs_statistic_info_tx_cnt_",
                "tx_counter_delta",
            ),
            (
                "npu_chip_info_hccs_statistic_info_crc_err_cnt_",
                "crc_error_delta",
            ),
        )
        for prefix, field in prefixes:
            if not metric_name.startswith(prefix):
                continue
            suffix = metric_name[len(prefix) :]
            if suffix.isdigit():
                return int(suffix), field
        return None

    @staticmethod
    def _counter_interval_seconds(previous: Any, current: Any) -> Optional[float]:
        if not isinstance(previous, str) or not isinstance(current, str):
            return None
        try:
            previous_time = datetime.fromisoformat(previous.replace("Z", "+00:00"))
            current_time = datetime.fromisoformat(current.replace("Z", "+00:00"))
        except ValueError:
            return None
        interval = (current_time - previous_time).total_seconds()
        return interval if interval > 0 else None

    def _merge_counts(
        self,
        accelerator: Dict[str, Any],
        total_count: int,
        detected_unhealthy: int,
        healthy_field: str,
        unhealthy_field: str,
    ) -> None:
        existing_unhealthy = int(numeric(accelerator.get(unhealthy_field)))
        unhealthy = max(existing_unhealthy, detected_unhealthy)
        accelerator[unhealthy_field] = unhealthy
        if total_count > 0:
            accelerator[healthy_field] = max(0, total_count - unhealthy)


npu_error_delta_calculator = NpuErrorDeltaCalculator()
