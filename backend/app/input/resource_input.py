from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
from pathlib import Path
from typing import Any, Dict, Iterable, Optional, Set

from app.input.adapters.ascend_device_plugin_pod_adapter import (
    AscendDevicePluginPodResourceAdapter,
)
from app.input.adapters.icmp_adapter import IcmpResourceAdapter
from app.input.adapters.kubernetes_adapter import KubernetesResourceAdapter
from app.input.adapters.node_exporter_pod_adapter import NodeExporterPodResourceAdapter
from app.input.adapters.prometheus_adapter import PrometheusResourceAdapter
from app.input.config import (
    AscendDevicePluginPodInterfaceConfig,
    IcmpInterfaceConfig,
    KubernetesInterfaceConfig,
    NodeExporterPodInterfaceConfig,
    ResourceCollectionConfig,
)
from app.schemas.resource_schema import ResourceStateInput, SensedResourceState, utc_now_iso
from app.services.collection_scheduler import CollectionPlan, CollectionScope


class ResourceInputLayer:
    """Select input adapters by interface type and build one sensed state."""

    def collect(
        self,
        config_path: Path,
        *,
        scopes: Optional[frozenset[CollectionScope]] = None,
    ) -> SensedResourceState:
        config = ResourceCollectionConfig.read(config_path)
        kubernetes_config = next(
            interface
            for interface in config.interfaces
            if isinstance(interface, KubernetesInterfaceConfig)
        )

        kubernetes_adapter = KubernetesResourceAdapter(config, kubernetes_config)
        state = kubernetes_adapter.collect()
        interfaces = [
            interface
            for interface in config.interfaces
            if not isinstance(interface, KubernetesInterfaceConfig)
            and (scopes is None or self._interface_selected(interface, scopes))
        ]
        self._parallel_enrich(
            state,
            interfaces,
            core_api=kubernetes_adapter.core_api,
            scopes=scopes,
        )
        self._apply_profile_config(state, config)
        return state

    def collect_partial(
        self,
        config_path: Path,
        base_state: SensedResourceState,
        plan: CollectionPlan,
    ) -> SensedResourceState:
        """Refresh only the selected raw nodes and collection domains."""

        if plan.full_calibration:
            return self.collect(config_path, scopes=(plan.scopes or None))
        config = ResourceCollectionConfig.read(config_path)
        selected = set(plan.resource_ids)
        kubernetes_config = next(
            interface for interface in config.interfaces
            if isinstance(interface, KubernetesInterfaceConfig)
        )
        kubernetes_adapter = (
            None if plan.scopes == {CollectionScope.NPU_METRICS}
            else KubernetesResourceAdapter(config, kubernetes_config)
        )
        if CollectionScope.KUBERNETES_DYNAMIC in plan.scopes:
            assert kubernetes_adapter is not None
            partial = kubernetes_adapter.collect()
            partial.resources = [
                resource for resource in partial.resources
                if not selected or resource.id in selected
            ]
        else:
            partial = base_state.model_copy(deep=True)
            partial.resources = [
                resource for resource in partial.resources if resource.id in selected
            ]
            partial.timestamp = utc_now_iso()
        interfaces = [
            interface for interface in config.interfaces
            if not isinstance(interface, KubernetesInterfaceConfig)
            and self._interface_selected(interface, plan.scopes)
        ]
        self._parallel_enrich(
            partial,
            interfaces,
            core_api=kubernetes_adapter.core_api if kubernetes_adapter is not None else None,
            resource_ids=selected,
            scopes=plan.scopes,
            plan=plan,
        )
        self._apply_profile_config(partial, config)
        return partial

    def _parallel_enrich(
        self,
        state: SensedResourceState,
        interfaces: Iterable[Any],
        *,
        core_api: Any,
        resource_ids: Optional[Set[str]] = None,
        scopes: Optional[frozenset[CollectionScope]] = None,
        plan: Optional[CollectionPlan] = None,
    ) -> None:
        """Collect independent inputs concurrently, then merge deterministically."""

        interface_list = list(interfaces)
        if not interface_list:
            return

        base_state = state.model_copy(deep=True)
        worker_count = min(len(interface_list), 8)
        with ThreadPoolExecutor(
            max_workers=worker_count,
            thread_name_prefix="resource-interface-collector",
        ) as executor:
            if resource_ids is None and scopes is None:
                futures = [
                    executor.submit(
                        self._enrich_interface,
                        interface,
                        base_state.model_copy(deep=True),
                        core_api,
                    )
                    for interface in interface_list
                ]
            else:
                futures = [
                    executor.submit(
                        self._enrich_interface,
                        interface,
                        base_state.model_copy(deep=True),
                        core_api,
                        self._interface_targets(interface, plan) if plan else resource_ids,
                        scopes,
                    )
                    for interface in interface_list
                ]

            # Resolve and merge in configuration order so overlapping fields keep
            # the same deterministic precedence as the former sequential flow.
            enriched_states = [future.result() for future in futures]

        for enriched_state in enriched_states:
            self._merge_enriched_state(state, base_state, enriched_state)

    def _enrich_interface(
        self,
        interface: Any,
        state: SensedResourceState,
        core_api: Any,
        resource_ids: Optional[Set[str]] = None,
        scopes: Optional[frozenset[CollectionScope]] = None,
    ) -> SensedResourceState:
        if interface.type in ("node_exporter", "npu_exporter"):
            return PrometheusResourceAdapter(interface).enrich(state, resource_ids)
        if isinstance(interface, NodeExporterPodInterfaceConfig):
            return NodeExporterPodResourceAdapter(
                interface,
                core_api=core_api,
            ).enrich(
                state,
                resource_ids,
                collect_facts=(
                    scopes is None or CollectionScope.HOST_PROFILE in scopes
                ),
                collect_tcp_latency=(
                    None if scopes is None
                    else CollectionScope.TCP_LATENCY in scopes
                ),
            )
        if isinstance(interface, AscendDevicePluginPodInterfaceConfig):
            return AscendDevicePluginPodResourceAdapter(
                interface,
                core_api=core_api,
            ).enrich(state, resource_ids)
        if isinstance(interface, IcmpInterfaceConfig):
            return IcmpResourceAdapter(interface).enrich(state, resource_ids)
        raise ValueError(f"Unsupported resource interface type: {interface.type}")

    def _interface_selected(
        self,
        interface: Any,
        scopes: frozenset[CollectionScope],
    ) -> bool:
        return any(scope in scopes for scope in self._interface_scopes(interface))

    @staticmethod
    def _interface_scopes(interface: Any) -> tuple[CollectionScope, ...]:
        return {
            "node_exporter": (CollectionScope.NODE_METRICS,),
            "npu_exporter": (CollectionScope.NPU_METRICS,),
            "icmp": (CollectionScope.ICMP,),
            "node_exporter_pod": (
                CollectionScope.HOST_PROFILE,
                CollectionScope.TCP_LATENCY,
            ),
            "ascend_device_plugin_pod": (CollectionScope.DMI,),
        }.get(interface.type, ())

    def _interface_targets(self, interface: Any, plan: CollectionPlan) -> set[str]:
        return {
            node
            for scope in self._interface_scopes(interface)
            if scope in plan.scopes
            for node in plan.targets_for(scope)
        }

    def _merge_enriched_state(
        self,
        target: SensedResourceState,
        base: SensedResourceState,
        enriched: SensedResourceState,
    ) -> None:
        base_resources = {resource.id: resource for resource in base.resources}
        target_resources = {resource.id: resource for resource in target.resources}
        for enriched_resource in enriched.resources:
            base_resource = base_resources.get(enriched_resource.id)
            target_resource = target_resources.get(enriched_resource.id)
            if base_resource is None or target_resource is None:
                raise ValueError(
                    f"Enrichment returned unknown resource: {enriched_resource.id}"
                )
            self._merge_changes(
                target_resource.attributes,
                base_resource.attributes,
                enriched_resource.attributes,
            )
            self._merge_changes(
                target_resource.metrics,
                base_resource.metrics,
                enriched_resource.metrics,
            )

    def _merge_changes(
        self,
        target: Dict[str, Any],
        base: Dict[str, Any],
        enriched: Dict[str, Any],
    ) -> None:
        for key, value in enriched.items():
            if key not in base:
                if isinstance(value, dict) and isinstance(target.get(key), dict):
                    self._merge_changes(target[key], {}, value)
                elif isinstance(value, list) and isinstance(target.get(key), list):
                    for item in value:
                        if item not in target[key]:
                            target[key].append(deepcopy(item))
                else:
                    target[key] = deepcopy(value)
                continue

            base_value = base[key]
            if isinstance(value, dict) and isinstance(base_value, dict):
                child = target.setdefault(key, {})
                if not isinstance(child, dict):
                    child = {}
                    target[key] = child
                self._merge_changes(child, base_value, value)
            elif value != base_value:
                if (
                    isinstance(value, list)
                    and isinstance(base_value, list)
                    and value[: len(base_value)] == base_value
                ):
                    current = target.setdefault(key, [])
                    if isinstance(current, list):
                        current.extend(deepcopy(value[len(base_value) :]))
                    else:
                        target[key] = deepcopy(value)
                else:
                    target[key] = deepcopy(value)

    def _apply_profile_config(
        self, state: SensedResourceState, config: ResourceCollectionConfig
    ) -> None:
        for resource in state.resources:
            self._deep_fill(resource.attributes, config.profile_defaults)
            self._deep_merge(
                resource.attributes,
                config.node_profile_overrides.get(resource.id, {}),
            )

    def _deep_fill(self, target: Dict[str, Any], defaults: Dict[str, Any]) -> None:
        for key, value in defaults.items():
            if isinstance(value, dict):
                child = target.setdefault(key, {})
                if isinstance(child, dict):
                    self._deep_fill(child, value)
            elif key not in target or target[key] in (None, ""):
                target[key] = value

    def _deep_merge(self, target: Dict[str, Any], override: Dict[str, Any]) -> None:
        for key, value in override.items():
            if isinstance(value, dict) and isinstance(target.get(key), dict):
                self._deep_merge(target[key], value)
            else:
                target[key] = value

    def read_resource_state(self, path: Path) -> SensedResourceState:
        payload = json.loads(path.read_text(encoding="utf-8-sig"))
        if all(key in payload for key in ("source", "timestamp", "trace_id", "resources", "edges")):
            return SensedResourceState.model_validate(payload)

        legacy = ResourceStateInput.model_validate(payload)
        return SensedResourceState(
            source=legacy.source,
            timestamp=legacy.timestamp or utc_now_iso(),
            trace_id=legacy.trace_id or "TRACE-RESOURCE-STATE",
            resources=legacy.resources,
            edges=legacy.edges,
        )


resource_input_layer = ResourceInputLayer()
