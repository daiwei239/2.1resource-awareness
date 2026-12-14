from copy import deepcopy
from ipaddress import ip_address
from typing import Any, Dict, Optional

from app.process.field_standardizer import standardize_resource_fields
from app.process.historical_metric_calculator import historical_metric_calculator
from app.process.host_profile_calculator import host_profile_calculator
from app.process.host_runtime_metric_calculator import host_runtime_metric_calculator
from app.process.managed_resource_pool_calculator import managed_resource_pool_calculator
from app.process.derived_metric_calculator import derived_metric_calculator
from app.process.history_store import ProcessHistoryStore
from app.process.identifier import build_device_ids, normalize_cluster_id, normalize_node_id
from app.process.node_state_calculator import node_state_calculator
from app.process.npu_error_delta_calculator import npu_error_delta_calculator
from app.process.physical_card_mapper import physical_card_mapper
from app.process.quality_checker import sanitize_realtime_metrics
from app.schemas.resource_schema import (
    ProcessedResourceRecord,
    ProcessedResourceState,
    RawTopologyEdge,
    SensedResourceState,
    utc_now_iso,
)


class ResourceProcessLayer:
    def normalize(
        self,
        state: SensedResourceState,
        history_store: Optional[ProcessHistoryStore] = None,
        *,
        apply_historical_metrics: bool = True,
        observed_resource_ids: Optional[set[str]] = None,
    ) -> ProcessedResourceState:
        node_ids = self._dynamic_node_ids(state, history_store)
        resources = [
            self._normalize_resource(resource, node_ids[index])
            for index, resource in enumerate(state.resources)
        ]
        self._remap_topology_neighbors(state, resources, node_ids)
        edges = self._build_topology_edges(resources, state.edges)
        self._apply_link_cost_scores(resources, edges)
        self._apply_profile_interconnect_type(resources, edges)
        processed_state = ProcessedResourceState(
            source=state.source,
            timestamp=state.timestamp,
            processed_at=utc_now_iso(),
            trace_id=state.trace_id,
            resources=resources,
            edges=edges,
        )
        if history_store is not None:
            host_runtime_metric_calculator.apply(processed_state, history_store)
            for resource in processed_state.resources:
                sanitize_realtime_metrics(resource.metrics)
        derived_metric_calculator.apply_snapshot(processed_state)
        if history_store is not None and apply_historical_metrics:
            historical_metric_calculator.apply(processed_state, history_store)
        if history_store is not None:
            npu_error_delta_calculator.apply_persistent(
                processed_state,
                history_store,
                observed_resource_ids,
            )
        for resource in processed_state.resources:
            managed_resource_pool_calculator.apply(resource)
            sanitize_realtime_metrics(resource.metrics)
        derived_metric_calculator.apply_risk(processed_state)
        return processed_state

    def _normalize_resource(self, resource, node_id: str) -> ProcessedResourceRecord:
        attributes = deepcopy(resource.attributes)
        metrics = deepcopy(resource.metrics)

        host_profile_calculator.apply(attributes, metrics)
        standardize_resource_fields(attributes, metrics)

        cluster_id = normalize_cluster_id(attributes)
        attributes["cluster_id"] = cluster_id
        attributes["node_id"] = node_id

        node_state_calculator.apply(attributes, metrics)
        self._move_numa_topology_to_cpu(attributes)
        self._normalize_accelerator_temperature(metrics)
        self._normalize_device_ids(attributes, node_id)
        self._normalize_device_states(attributes, metrics, node_id)
        physical_card_mapper.apply(attributes, metrics)
        sanitize_realtime_metrics(metrics)

        return ProcessedResourceRecord(
            id=resource.id,
            type=resource.type,
            attributes=attributes,
            metrics=metrics,
            normalized_metrics=self._normalize_metrics(metrics),
        )

    def _dynamic_node_ids(
        self,
        state: SensedResourceState,
        history_store: Optional[ProcessHistoryStore],
    ) -> list[str]:
        """Allocate IDs dynamically and preserve them through the process history."""
        node_ids = [""] * len(state.resources)
        by_cluster: Dict[str, list[tuple[int, Any]]] = {}
        for index, resource in enumerate(state.resources):
            cluster_id = normalize_cluster_id(resource.attributes)
            by_cluster.setdefault(cluster_id, []).append((index, resource))

        for cluster_id, members in by_cluster.items():
            registry = (
                history_store.node_id_registry(cluster_id)
                if history_store is not None
                else {}
            )
            used = set(registry.values())
            ordered = sorted(members, key=lambda item: self._resource_sort_key(item[1]))
            next_sequence = 1

            for original_index, resource in ordered:
                registry_key = str(resource.id)
                configured = normalize_node_id(
                    resource.attributes,
                    cluster_id,
                    next_sequence,
                )
                raw_node_id = resource.attributes.get("node_id")
                if isinstance(raw_node_id, str) and raw_node_id.startswith("N-"):
                    node_id = configured
                elif registry_key in registry:
                    node_id = registry[registry_key]
                else:
                    while normalize_node_id({}, cluster_id, next_sequence) in used:
                        next_sequence += 1
                    node_id = normalize_node_id({}, cluster_id, next_sequence)
                registry[registry_key] = node_id
                used.add(node_id)
                node_ids[original_index] = node_id
                next_sequence += 1

            if history_store is not None:
                history_store.stage_node_id_registry(cluster_id, registry)
        return node_ids

    def _resource_sort_key(self, resource) -> tuple[int, Any]:
        raw_node_id = str(resource.attributes.get("node_id") or resource.id)
        try:
            return 0, int(ip_address(raw_node_id))
        except ValueError:
            return 1, raw_node_id.casefold()

    def _remap_topology_neighbors(
        self,
        state: SensedResourceState,
        resources: list[ProcessedResourceRecord],
        node_ids: list[str],
    ) -> None:
        aliases: Dict[str, str] = {}
        for raw_resource, node_id in zip(state.resources, node_ids):
            aliases[str(raw_resource.id)] = node_id
            raw_node_id = raw_resource.attributes.get("node_id")
            if raw_node_id not in (None, ""):
                aliases[str(raw_node_id)] = node_id

        for resource in resources:
            topology = resource.attributes.get("topology")
            if not isinstance(topology, dict):
                continue
            neighbors = topology.get("topology_neighbors")
            if not isinstance(neighbors, list):
                topology["topology_neighbors"] = []
                continue

            mapped_neighbors = []
            own_node_id = resource.attributes.get("node_id")
            for neighbor in neighbors:
                mapped = aliases.get(str(neighbor))
                if mapped and mapped != own_node_id and mapped not in mapped_neighbors:
                    mapped_neighbors.append(mapped)
            topology["topology_neighbors"] = mapped_neighbors

    def _build_topology_edges(
        self,
        resources: list[ProcessedResourceRecord],
        existing_edges: list[RawTopologyEdge],
    ) -> list[RawTopologyEdge]:
        edges = list(existing_edges)
        existing_pairs = {(edge.source, edge.target) for edge in edges}
        by_node_id = {
            str(resource.attributes.get("node_id") or resource.id): resource
            for resource in resources
        }
        by_resource_id = {resource.id: resource for resource in resources}

        for edge in edges:
            if edge.latency_ms is not None:
                continue
            source_resource = by_resource_id.get(edge.source)
            target_resource = by_resource_id.get(edge.target)
            if source_resource is not None and target_resource is not None:
                edge.latency_ms = self._link_latency(
                    source_resource,
                    target_resource,
                )

        for source in resources:
            topology = source.attributes.get("topology", {})
            neighbors = (
                topology.get("topology_neighbors", [])
                if isinstance(topology, dict)
                else []
            )
            for target_node_id in neighbors:
                target = by_node_id.get(str(target_node_id))
                if target is None or (source.id, target.id) in existing_pairs:
                    continue
                bandwidth = self._link_bandwidth(source, target)
                if bandwidth is None:
                    continue
                relation_type = self._interconnect_type(source, target)
                edge = RawTopologyEdge(
                    edge_id=f"E-{source.attributes['node_id']}-{target_node_id}",
                    source=source.id,
                    target=target.id,
                    relation_type=relation_type,
                    bandwidth_gbps=bandwidth,
                    latency_ms=self._link_latency(source, target),
                )
                edges.append(edge)
                existing_pairs.add((source.id, target.id))
        return edges

    def _apply_link_cost_scores(
        self,
        resources: list[ProcessedResourceRecord],
        edges: list[RawTopologyEdge],
    ) -> None:
        config: Dict[str, Any] = {}
        if resources:
            raw_config = resources[0].attributes.get("link_cost_scoring")
            if isinstance(raw_config, dict):
                config = raw_config
        if config.get("enabled", True) is False:
            return

        latency_upper_ms = self._positive_float(
            config.get("latency_upper_ms"), 5.0
        )
        reference_bandwidth_gbps = self._positive_float(
            config.get("reference_bandwidth_gbps"), 100.0
        )
        latency_weight = self._nonnegative_float(
            config.get("latency_weight"), 0.7
        )
        bandwidth_weight = self._nonnegative_float(
            config.get("bandwidth_weight"), 0.3
        )
        weight_total = latency_weight + bandwidth_weight
        if weight_total <= 0:
            return
        latency_weight /= weight_total
        bandwidth_weight /= weight_total

        for edge in edges:
            if edge.latency_ms is None or edge.bandwidth_gbps is None:
                edge.weight = None
                continue
            latency = float(edge.latency_ms)
            bandwidth = float(edge.bandwidth_gbps)
            if latency < 0 or bandwidth <= 0:
                edge.weight = None
                continue
            latency_cost = min(latency / latency_upper_ms, 1.0)
            bandwidth_cost = min(
                max(1.0 - bandwidth / reference_bandwidth_gbps, 0.0),
                1.0,
            )
            edge.weight = round(
                100.0
                * (
                    latency_cost * latency_weight
                    + bandwidth_cost * bandwidth_weight
                ),
                6,
            )

    def _positive_float(self, value: Any, default: float) -> float:
        if isinstance(value, (int, float)) and float(value) > 0:
            return float(value)
        return default

    def _nonnegative_float(self, value: Any, default: float) -> float:
        if isinstance(value, (int, float)) and float(value) >= 0:
            return float(value)
        return default

    def _link_latency(
        self,
        source: ProcessedResourceRecord,
        target: ProcessedResourceRecord,
    ) -> Optional[float]:
        targets = (
            source.metrics.get("source_data", {})
            .get("node_exporter_pod", {})
            .get("tcp_link_latency", {})
            .get("targets", {})
        )
        if not isinstance(targets, dict):
            return None
        measurement = targets.get(target.id)
        if not isinstance(measurement, dict):
            return None
        latency = measurement.get("latency_ms")
        if not isinstance(latency, (int, float)) or float(latency) < 0:
            return None
        return round(float(latency), 6)

    def _link_bandwidth(
        self,
        source: ProcessedResourceRecord,
        target: ProcessedResourceRecord,
    ) -> Optional[float]:
        endpoints = [
            self._single_link_bandwidth(resource)
            for resource in (source, target)
        ]
        values = [value for value in endpoints if value is not None]
        return round(min(values), 6) if len(values) == 2 else None

    def _single_link_bandwidth(
        self,
        resource: ProcessedResourceRecord,
    ) -> Optional[float]:
        speeds = (
            resource.metrics.get("source_data", {})
            .get("node_exporter", {})
            .get("network_speed_bytes", {})
        )
        if not isinstance(speeds, dict):
            return None
        virtual_prefixes = (
            "lo", "if", "veth", "docker", "cni", "flannel", "nvs",
            "virbr", "br-", "tun", "tap",
        )
        physical = [
            float(value) * 8 / 1_000_000_000
            for device, value in speeds.items()
            if not str(device).lower().startswith(virtual_prefixes)
            and isinstance(value, (int, float))
            and float(value) > 0
        ]
        return max(physical) if physical else None

    def _interconnect_type(
        self,
        source: ProcessedResourceRecord,
        target: ProcessedResourceRecord,
    ) -> str:
        source_topology = source.attributes.get("topology", {})
        target_topology = target.attributes.get("topology", {})
        same_superpod = (
            isinstance(source_topology, dict)
            and isinstance(target_topology, dict)
            and source_topology.get("superpod_id")
            and source_topology.get("superpod_id") == target_topology.get("superpod_id")
        )
        if same_superpod:
            return "RoCE"
        return "Ethernet"

    def _apply_profile_interconnect_type(
        self,
        resources: list[ProcessedResourceRecord],
        edges: list[RawTopologyEdge],
    ) -> None:
        relation_types_by_source: Dict[str, set[str]] = {}
        for edge in edges:
            relation_types_by_source.setdefault(edge.source, set()).add(
                edge.relation_type
            )
        for resource in resources:
            relation_types = relation_types_by_source.get(resource.id, set())
            if not relation_types:
                continue
            interconnect_type = (
                "RoCE" if "RoCE" in relation_types else sorted(relation_types)[0]
            )
            resource.attributes.setdefault("network_capability", {})[
                "interconnect_type"
            ] = interconnect_type

    def _move_numa_topology_to_cpu(self, attributes: dict[str, Any]) -> None:
        topology = attributes.get("topology")
        if not isinstance(topology, dict) or "numa_topology" not in topology:
            return

        cpu = attributes.setdefault("cpu", {})
        if isinstance(cpu, dict) and "numa_topology" not in cpu:
            cpu["numa_topology"] = topology["numa_topology"]
        topology.pop("numa_topology", None)

    def _normalize_accelerator_temperature(self, metrics: dict[str, Any]) -> None:
        accelerator = metrics.get("accelerator")
        if not isinstance(accelerator, dict):
            return
        if "accelerator_temperature" not in accelerator and "accelerator_temperature_celsius" in accelerator:
            accelerator["accelerator_temperature"] = accelerator["accelerator_temperature_celsius"]
        accelerator.pop("accelerator_temperature_celsius", None)

    def _normalize_device_ids(self, attributes: dict[str, Any], node_id: str) -> None:
        accelerator = attributes.get("accelerator")
        if not isinstance(accelerator, dict):
            return
        device_ids = build_device_ids(node_id, accelerator)
        if device_ids:
            accelerator["device_ids"] = device_ids
        else:
            accelerator.pop("device_ids", None)

    def _normalize_device_states(
        self,
        attributes: dict[str, Any],
        metrics: dict[str, Any],
        node_id: str,
    ) -> None:
        accelerator_state = metrics.get("accelerator")
        if not isinstance(accelerator_state, dict):
            return
        devices = accelerator_state.get("devices")
        if not isinstance(devices, list):
            return
        accelerator_type = str(
            attributes.get("accelerator", {}).get("accelerator_type") or "NPU"
        )
        for index, device in enumerate(devices):
            if not isinstance(device, dict):
                continue
            physical_id = str(
                device.get("physical_id")
                or device.get("source_device_id")
                or index
            )
            device["device_id"] = f"D-{node_id}-{accelerator_type}-{physical_id}"
            link_status_code = device.get("link_status_code")
            if isinstance(link_status_code, (int, float)):
                mapping = attributes.get("npu_link_status_mapping", {})
                mapping = mapping if isinstance(mapping, dict) else {}
                key = self._status_code_key(float(link_status_code))
                device["link_status"] = str(mapping.get(key) or "Unknown")

    @staticmethod
    def _status_code_key(value: float) -> str:
        return str(int(value)) if value.is_integer() else str(value)

    def _normalize_metrics(self, metrics: Dict[str, Any]) -> Dict[str, float]:
        normalized = {}
        for key in sorted(metrics):
            value = metrics[key]
            converted = self._normalize_value(value)
            if converted is not None:
                normalized[key] = converted
        return normalized

    def _normalize_value(self, value: Any) -> Optional[float]:
        if isinstance(value, bool):
            return 1.0 if value else 0.0
        if isinstance(value, (int, float)):
            numeric = float(value)
            if numeric < 0:
                return 0.0
            if numeric <= 1:
                return round(numeric, 6)
            return round(min(numeric / 100.0, 1.0), 6)
        return None


resource_process_layer = ResourceProcessLayer()
