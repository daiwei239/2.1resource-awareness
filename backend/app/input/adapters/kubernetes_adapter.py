from __future__ import annotations

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple
from uuid import uuid4

from app.input.config import KubernetesInterfaceConfig, ResourceCollectionConfig
from app.input.quantity import bytes_value, cpu_cores, gibibytes, numeric
from app.schemas.resource_schema import RawResourceRecord, SensedResourceState, utc_now_iso


NPU_RESOURCE_MARKERS = ("ascend", "npu")
NPU_MODEL_LABELS = (
    "huawei.com/npu.product",
    "huawei.com/ascend-model",
    "mind-cluster/npu-chip-type",
)
NPU_COUNT_LABELS = ("huawei.com/npu.physicalCount", "huawei.com/npu.physical-count")
NPU_MEMORY_LABELS = ("mind-cluster/npu-chip-memory", "huawei.com/npu-memory")
SUPERPOD_LABEL_SUFFIX = "topotree.superpodid"


class KubernetesResourceAdapter:
    """Collect directly exposed resource data from the Kubernetes API."""

    def __init__(
        self,
        collection_config: ResourceCollectionConfig,
        interface_config: KubernetesInterfaceConfig,
        core_api: Any = None,
        custom_api: Any = None,
        api_client: Any = None,
        discovered_cluster_id: Optional[str] = None,
    ) -> None:
        self.collection_config = collection_config
        self.interface_config = interface_config
        self.core_api = core_api
        self.custom_api = custom_api
        self.api_client = api_client
        self.discovered_cluster_id = discovered_cluster_id
        self._warnings: List[str] = []
        self._volcano_queue_collection_succeeded = False

    def collect(self) -> SensedResourceState:
        self._ensure_clients()
        with ThreadPoolExecutor(
            max_workers=5,
            thread_name_prefix="kubernetes-base-collector",
        ) as executor:
            nodes_future = executor.submit(self._collect_nodes)
            pods_future = executor.submit(self._collect_pods)
            metrics_future = executor.submit(self._collect_node_metrics)
            queues_future = executor.submit(self._collect_volcano_queues)
            storage_future = executor.submit(self._collect_shared_storage_access)

            nodes = nodes_future.result()
            pods = pods_future.result()
            node_metrics = metrics_future.result()
            volcano_queues = queues_future.result()
            shared_storage_access = storage_future.result()
        cluster_id = self.collection_config.cluster_id or self.discovered_cluster_id or "kubernetes"

        pod_summaries = self._pod_summaries(pods)
        business_pending_pod_count = self._business_pending_pod_count(pods)
        neighbor_groups = self._neighbor_groups(nodes)
        resources = [
            self._resource_from_node(
                node=node,
                cluster_id=cluster_id,
                node_usage=node_metrics.get(self._node_name(node), {}),
                pod_summary=pod_summaries.get(self._node_name(node), {}),
                topology_neighbors=neighbor_groups.get(self._node_name(node), []),
                volcano_queues=volcano_queues,
                business_pending_pod_count=business_pending_pod_count,
                shared_storage_access=shared_storage_access,
            )
            for node in nodes
        ]

        if self._warnings:
            for resource in resources:
                resource.metrics.setdefault("collection_warnings", []).extend(self._warnings)

        return SensedResourceState(
            source="KubernetesAPI",
            timestamp=utc_now_iso(),
            trace_id=self.collection_config.trace_id or f"TRACE-{uuid4().hex[:16].upper()}",
            resources=resources,
            edges=[],
        )

    def _collect_nodes(self) -> List[Dict[str, Any]]:
        included = self._included_node_names()
        if not included:
            return [self._serialize(item) for item in self.core_api.list_node().items]

        with ThreadPoolExecutor(
            max_workers=min(len(included), 8),
            thread_name_prefix="kubernetes-resource-node-reader",
        ) as executor:
            nodes = executor.map(
                lambda name: self.core_api.read_node(name=name),
                included,
            )
            return [self._serialize(node) for node in nodes]

    def _collect_pods(self) -> List[Dict[str, Any]]:
        included = self._included_node_names()
        if included:
            with ThreadPoolExecutor(
                max_workers=min(len(included), 8),
                thread_name_prefix="kubernetes-resource-pod-reader",
            ) as executor:
                responses = executor.map(
                    lambda name: self.core_api.list_pod_for_all_namespaces(
                        field_selector=f"spec.nodeName={name}"
                    ),
                    included,
                )
                return [
                    self._serialize(item)
                    for response in responses
                    for item in response.items
                ]
        return [
            self._serialize(item)
            for item in self.core_api.list_pod_for_all_namespaces().items
        ]

    def _included_node_names(self) -> List[str]:
        included = list(self.interface_config.included_node_names)
        pool = self.collection_config.managed_resource_pool
        if pool.enabled:
            included.extend(pool.included_node_names)
        return list(dict.fromkeys(included))

    def _ensure_clients(self) -> None:
        if self.core_api is not None and self.custom_api is not None:
            return

        try:
            from kubernetes import client, config
        except ImportError as exc:
            raise RuntimeError(
                "kubernetes package is required for the kubernetes input interface"
            ) from exc

        kubeconfig = self._expanded_kubeconfig_path()
        try:
            contexts, active_context = config.list_kube_config_contexts(config_file=kubeconfig)
            selected_context = active_context
            if self.interface_config.context:
                selected_context = next(
                    (
                        item
                        for item in contexts or []
                        if item.get("name") == self.interface_config.context
                    ),
                    active_context,
                )
            if selected_context:
                context_payload = selected_context.get("context", {})
                self.discovered_cluster_id = (
                    self.discovered_cluster_id
                    or context_payload.get("cluster")
                    or selected_context.get("name")
                )
            config.load_kube_config(
                config_file=kubeconfig,
                context=self.interface_config.context,
                persist_config=False,
            )
        except Exception as kubeconfig_error:
            try:
                config.load_incluster_config()
            except Exception as incluster_error:
                raise RuntimeError(
                    "unable to load kubeconfig or in-cluster Kubernetes credentials"
                ) from kubeconfig_error
            self._warnings.append(
                f"kubeconfig unavailable; used in-cluster credentials: "
                f"{type(kubeconfig_error).__name__}: {kubeconfig_error}"
            )

        self.api_client = client.ApiClient()
        self.core_api = client.CoreV1Api(self.api_client)
        self.custom_api = client.CustomObjectsApi(self.api_client)

    def _expanded_kubeconfig_path(self) -> Optional[str]:
        path = self.interface_config.kubeconfig_path
        if path is None:
            return None
        return str(Path(path).expanduser())

    def _collect_node_metrics(self) -> Dict[str, Dict[str, Any]]:
        included = self._included_node_names()
        if included:
            return self._collect_included_node_metrics(included)
        try:
            payload = self.custom_api.list_cluster_custom_object(
                group="metrics.k8s.io",
                version="v1beta1",
                plural="nodes",
            )
        except Exception as exc:
            self._warnings.append(f"Kubernetes Metrics API unavailable: {type(exc).__name__}: {exc}")
            return {}

        return {
            item.get("metadata", {}).get("name", ""): item.get("usage", {})
            for item in payload.get("items", [])
            if item.get("metadata", {}).get("name")
        }

    def _collect_included_node_metrics(
        self,
        node_names: Iterable[str],
    ) -> Dict[str, Dict[str, Any]]:
        names = list(node_names)
        results: Dict[str, Dict[str, Any]] = {}

        def fetch(name: str) -> Dict[str, Any]:
            return self.custom_api.get_cluster_custom_object(
                group="metrics.k8s.io",
                version="v1beta1",
                plural="nodes",
                name=name,
            )

        with ThreadPoolExecutor(
            max_workers=min(len(names), 8),
            thread_name_prefix="kubernetes-resource-metrics-reader",
        ) as executor:
            futures = {name: executor.submit(fetch, name) for name in names}
            for name, future in futures.items():
                try:
                    payload = future.result()
                except Exception as exc:
                    self._warnings.append(
                        f"Kubernetes Metrics API unavailable for {name}: "
                        f"{type(exc).__name__}: {exc}"
                    )
                    continue
                results[name] = payload.get("usage", {})
        return results

    def _collect_volcano_queues(self) -> List[Dict[str, Any]]:
        try:
            payload = self.custom_api.list_cluster_custom_object(
                group=self.interface_config.volcano_group,
                version=self.interface_config.volcano_version,
                plural="queues",
            )
        except Exception as exc:
            self._volcano_queue_collection_succeeded = False
            self._warnings.append(f"Volcano queue API unavailable: {type(exc).__name__}: {exc}")
            return []

        self._volcano_queue_collection_succeeded = True
        queues = []
        for item in payload.get("items", []):
            status = item.get("status", {})
            queues.append(
                {
                    "name": item.get("metadata", {}).get("name"),
                    "inqueue": status.get("inqueue"),
                    "pending": status.get("pending"),
                    "running": status.get("running"),
                }
            )
        return queues

    def _collect_shared_storage_access(self) -> Optional[bool]:
        try:
            volumes = [
                self._serialize(item)
                for item in self.core_api.list_persistent_volume().items
            ]
        except Exception as exc:
            self._warnings.append(
                f"PersistentVolume API unavailable: {type(exc).__name__}: {exc}"
            )
            return None

        for volume in volumes:
            spec = volume.get("spec", {}) or {}
            access_modes = set(
                spec.get("accessModes", []) or spec.get("access_modes", []) or []
            )
            if "ReadWriteMany" in access_modes or "ReadOnlyMany" in access_modes:
                return True
            if any(key in spec for key in ("nfs", "cephfs", "glusterfs")):
                return True
            csi = spec.get("csi", {}) or {}
            driver = str(csi.get("driver", "")).lower()
            if any(marker in driver for marker in ("nfs", "ceph", "lustre", "cifs", "smb")):
                return True
        return False

    def _resource_from_node(
        self,
        node: Dict[str, Any],
        cluster_id: str,
        node_usage: Dict[str, Any],
        pod_summary: Dict[str, Any],
        topology_neighbors: List[str],
        volcano_queues: List[Dict[str, Any]],
        business_pending_pod_count: int,
        shared_storage_access: Optional[bool],
    ) -> RawResourceRecord:
        metadata = node.get("metadata", {})
        status = node.get("status", {})
        spec = node.get("spec", {})
        labels = metadata.get("labels", {}) or {}
        capacity = status.get("capacity", {}) or {}
        allocatable = status.get("allocatable", {}) or {}
        node_info = status.get("nodeInfo", {}) or status.get("node_info", {}) or {}
        node_id = self._node_name(node)
        internal_ip = self._node_address(status.get("addresses", []), "InternalIP")
        npu_key, npu_count = self._npu_capacity(capacity)

        cpu_capacity = cpu_cores(capacity.get("cpu", 0))
        cpu_usage = cpu_cores(node_usage.get("cpu", 0)) if node_usage else 0.0
        cpu_utilization = round(cpu_usage / cpu_capacity * 100, 6) if cpu_capacity else None

        region = (
            self.collection_config.region
            or labels.get("topology.kubernetes.io/region")
            or labels.get("failure-domain.beta.kubernetes.io/region")
        )

        attributes: Dict[str, Any] = {
            "cluster_id": cluster_id,
            "cluster_type": self.collection_config.cluster_type.value,
            "region": region,
            "npu_link_status_mapping": dict(
                self.collection_config.npu_link_status_mapping
            ),
            "link_cost_scoring": self.collection_config.link_cost_scoring.model_dump(),
            "node_id": node_id,
            "node_role": self._node_role(labels),
            "cpu": {
                "cpu_arch": node_info.get("architecture"),
                "cpu_total_cores": self._integer_if_whole(cpu_capacity),
            },
            "accelerator": self._accelerator_attributes(labels, npu_key, npu_count),
            "memory": {"memory_total_gb": gibibytes(capacity.get("memory", 0))},
            "storage": {"shared_storage_access": shared_storage_access},
            "software": {
                "os_version": node_info.get("osImage") or node_info.get("os_image"),
                "runtime_stack": self._runtime_stack(node_info),
            },
            "topology": {
                "topology_neighbors": topology_neighbors,
                "superpod_id": self._superpod_id(labels),
            },
            "source": {
                "interface_type": "kubernetes",
                "node_internal_ip": internal_ip,
                "node_uid": metadata.get("uid"),
            },
        }
        self._drop_none(attributes)

        metrics: Dict[str, Any] = {
            "node_status": self._node_status(status.get("conditions", []), bool(spec.get("unschedulable"))),
            "cpu": {},
            "queue_state": {"source_queues": volcano_queues},
            "dynamic_state": {},
            "source_data": {
                "kubernetes": {
                    "capacity": capacity,
                    "allocatable": allocatable,
                    "node_usage": node_usage,
                    "pod_summary": pod_summary,
                    "managed_resource_pool_enabled": (
                        self.collection_config.managed_resource_pool.enabled
                    ),
                    "unschedulable": bool(spec.get("unschedulable")),
                    "volcano_queue_collection_succeeded": (
                        self._volcano_queue_collection_succeeded
                    ),
                    "business_pending_pod_count": business_pending_pod_count,
                }
            },
        }
        if cpu_utilization is not None:
            metrics["cpu"]["cpu_utilization"] = cpu_utilization
        self._drop_empty(metrics)

        return RawResourceRecord(
            id=node_id,
            type="physical_server",
            attributes=attributes,
            metrics=metrics,
        )

    def _pod_summaries(self, pods: Iterable[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
        summaries: Dict[str, Dict[str, Any]] = defaultdict(
            lambda: {
                "active_pod_count": 0,
                "running_pod_count": 0,
                "business_running_pod_count": 0,
                "requested_cpu_cores": 0.0,
                "requested_memory_bytes": 0.0,
                "requested_accelerators": 0.0,
                "managed_active_pod_count": 0,
                "managed_running_pod_count": 0,
                "managed_requested_cpu_cores": 0.0,
                "managed_requested_memory_bytes": 0.0,
                "managed_requested_accelerators": 0.0,
                "external_requested_cpu_cores": 0.0,
                "external_requested_memory_bytes": 0.0,
                "external_requested_accelerators": 0.0,
                "managed_pods": [],
                "business_pod_observations": [],
            }
        )
        excluded = set(self.interface_config.excluded_namespaces)

        for pod in pods:
            spec = pod.get("spec", {}) or {}
            status = pod.get("status", {}) or {}
            metadata = pod.get("metadata", {}) or {}
            node_name = spec.get("nodeName") or spec.get("node_name")
            phase = status.get("phase")
            if not node_name:
                continue

            summary = summaries[node_name]
            pod_cpu = 0.0
            pod_memory_bytes = 0.0
            pod_accelerators = 0.0
            for container in spec.get("containers", []) or []:
                resources = container.get("resources", {}) or {}
                requests = resources.get("requests", {}) or {}
                limits = resources.get("limits", {}) or {}
                pod_cpu += cpu_cores(requests.get("cpu", 0))
                pod_memory_bytes += bytes_value(requests.get("memory", 0))
                pod_accelerators += self._requested_accelerators(requests, limits)

            is_managed = self._is_managed_pool_pod(node_name, metadata)
            is_business = (
                metadata.get("namespace") not in excluded
                and not self._owned_by_daemonset(metadata)
                and not is_managed
            )
            if is_business:
                uid = metadata.get("uid") or (
                    f"{metadata.get('namespace', 'default')}/{metadata.get('name', 'unknown')}"
                )
                summary["business_pod_observations"].append(
                    {
                        "uid": str(uid),
                        "phase": phase,
                        "wait_time_seconds": self._pod_wait_seconds(metadata, status),
                        "requests": {
                            "cpu_cores": round(pod_cpu, 6),
                            "memory_gb": round(pod_memory_bytes / (1024**3), 6),
                            "accelerator_count": self._integer_if_whole(pod_accelerators),
                        },
                    }
                )

            if phase in ("Succeeded", "Failed"):
                continue

            summary["active_pod_count"] += 1
            if phase == "Running":
                summary["running_pod_count"] += 1
                if is_business:
                    summary["business_running_pod_count"] += 1
            summary["requested_cpu_cores"] += pod_cpu
            summary["requested_memory_bytes"] += pod_memory_bytes
            summary["requested_accelerators"] += pod_accelerators
            ownership_prefix = "managed" if is_managed else "external"
            summary[f"{ownership_prefix}_requested_cpu_cores"] += pod_cpu
            summary[f"{ownership_prefix}_requested_memory_bytes"] += pod_memory_bytes
            summary[f"{ownership_prefix}_requested_accelerators"] += pod_accelerators
            if is_managed:
                summary["managed_active_pod_count"] += 1
                if phase == "Running":
                    summary["managed_running_pod_count"] += 1
                summary["managed_pods"].append(
                    {
                        "uid": str(metadata.get("uid") or ""),
                        "namespace": str(metadata.get("namespace") or "default"),
                        "pod_name": str(metadata.get("name") or ""),
                        "phase": str(phase or "Unknown"),
                        "requested_cpu_cores": round(pod_cpu, 6),
                        "requested_memory_gb": round(
                            pod_memory_bytes / (1024**3), 6
                        ),
                        "requested_accelerators": self._integer_if_whole(
                            pod_accelerators
                        ),
                    }
                )

        for summary in summaries.values():
            for prefix in ("", "managed_", "external_"):
                cpu_field = f"{prefix}requested_cpu_cores"
                memory_bytes_field = f"{prefix}requested_memory_bytes"
                accelerator_field = f"{prefix}requested_accelerators"
                summary[cpu_field] = round(summary[cpu_field], 6)
                summary[f"{prefix}requested_memory_gb"] = round(
                    summary.pop(memory_bytes_field) / (1024**3), 6
                )
                summary[accelerator_field] = self._integer_if_whole(
                    summary[accelerator_field]
                )
        return dict(summaries)

    def _is_managed_pool_pod(
        self,
        node_name: str,
        metadata: Dict[str, Any],
    ) -> bool:
        pool = self.collection_config.managed_resource_pool
        if not pool.enabled:
            return False
        if pool.included_node_names and node_name not in pool.included_node_names:
            return False
        if pool.namespace and metadata.get("namespace") != pool.namespace:
            return False
        return self._matches_label_selector(
            metadata.get("labels", {}) or {},
            pool.pod_label_selector,
        )

    def _matches_label_selector(
        self,
        labels: Dict[str, Any],
        selector: Optional[str],
    ) -> bool:
        """Match the equality/inequality selectors used by the pool config."""

        if not selector:
            return True
        for expression in selector.split(","):
            expression = expression.strip()
            if not expression:
                continue
            if "!=" in expression:
                key, expected = (part.strip() for part in expression.split("!=", 1))
                if str(labels.get(key, "")) == expected:
                    return False
                continue
            operator = "==" if "==" in expression else "=" if "=" in expression else None
            if operator is None:
                if expression not in labels:
                    return False
                continue
            key, expected = (part.strip() for part in expression.split(operator, 1))
            if str(labels.get(key, "")) != expected:
                return False
        return True

    def _business_pending_pod_count(
        self,
        pods: Iterable[Dict[str, Any]],
    ) -> int:
        excluded = set(self.interface_config.excluded_namespaces)
        count = 0
        for pod in pods:
            metadata = pod.get("metadata", {}) or {}
            status = pod.get("status", {}) or {}
            if metadata.get("namespace") in excluded:
                continue
            if self._owned_by_daemonset(metadata):
                continue
            if status.get("phase") == "Pending":
                count += 1
        return count

    def _pod_wait_seconds(
        self, metadata: Dict[str, Any], status: Dict[str, Any]
    ) -> Optional[float]:
        created = self._parse_timestamp(
            metadata.get("creationTimestamp") or metadata.get("creation_timestamp")
        )
        scheduled_value = None
        for condition in status.get("conditions", []) or []:
            if condition.get("type") == "PodScheduled" and condition.get("status") == "True":
                scheduled_value = condition.get("lastTransitionTime") or condition.get(
                    "last_transition_time"
                )
                break
        scheduled = self._parse_timestamp(
            scheduled_value or status.get("startTime") or status.get("start_time")
        )
        if created is None or scheduled is None:
            return None
        return round(max(0.0, (scheduled - created).total_seconds()), 6)

    def _parse_timestamp(self, value: Any) -> Optional[datetime]:
        if value in (None, ""):
            return None
        text = str(value).replace("Z", "+00:00")
        try:
            return datetime.fromisoformat(text)
        except ValueError:
            return None

    def _neighbor_groups(self, nodes: Iterable[Dict[str, Any]]) -> Dict[str, List[str]]:
        grouped: Dict[str, List[str]] = defaultdict(list)
        node_group: Dict[str, str] = {}
        for node in nodes:
            name = self._node_name(node)
            labels = node.get("metadata", {}).get("labels", {}) or {}
            group = self._superpod_id(labels)
            if group:
                grouped[group].append(name)
                node_group[name] = group

        return {
            name: [candidate for candidate in grouped[group] if candidate != name]
            for name, group in node_group.items()
        }

    def _accelerator_attributes(
        self, labels: Dict[str, Any], resource_key: Optional[str], count: float
    ) -> Dict[str, Any]:
        if not resource_key and not self._first_label(labels, NPU_MODEL_LABELS):
            return {"accelerator_type": "None", "accelerator_total_count": 0}

        accelerator: Dict[str, Any] = {
            "accelerator_type": "NPU",
            "accelerator_vendor": "Huawei",
            "accelerator_model": self._first_label(labels, NPU_MODEL_LABELS) or "Ascend910",
            "accelerator_total_count": self._integer_if_whole(count),
            "resource_name": resource_key,
        }
        memory_per_device = numeric(self._first_label(labels, NPU_MEMORY_LABELS), default=0)
        if memory_per_device > 0 and count > 0:
            accelerator["accelerator_memory_total_gb"] = round(memory_per_device * count, 6)
        return accelerator

    def _npu_capacity(self, capacity: Dict[str, Any]) -> Tuple[Optional[str], float]:
        for key, value in capacity.items():
            lowered = key.lower()
            if any(marker in lowered for marker in NPU_RESOURCE_MARKERS):
                return key, numeric(value)
        return None, 0.0

    def _requested_accelerators(
        self, requests: Dict[str, Any], limits: Dict[str, Any]
    ) -> float:
        for payload in (requests, limits):
            for key, value in payload.items():
                lowered = key.lower()
                if any(marker in lowered for marker in NPU_RESOURCE_MARKERS):
                    return numeric(value)
        return 0.0

    def _node_name(self, node: Dict[str, Any]) -> str:
        name = node.get("metadata", {}).get("name")
        if not name:
            raise ValueError("Kubernetes node is missing metadata.name")
        return str(name)

    def _node_role(self, labels: Dict[str, Any]) -> str:
        if any(
            key in labels
            for key in (
                "node-role.kubernetes.io/control-plane",
                "node-role.kubernetes.io/master",
            )
        ):
            return "control"
        return "compute"

    def _node_status(self, conditions: Iterable[Dict[str, Any]], unschedulable: bool) -> str:
        ready = next((item for item in conditions if item.get("type") == "Ready"), None)
        if unschedulable and ready and ready.get("status") == "True":
            return "Draining"
        if ready is None or ready.get("status") == "Unknown":
            return "Offline"
        if ready.get("status") != "True":
            return "Fault"
        return "Ready"

    def _runtime_stack(self, node_info: Dict[str, Any]) -> List[str]:
        values = [
            node_info.get("kubeletVersion") or node_info.get("kubelet_version"),
            node_info.get("containerRuntimeVersion")
            or node_info.get("container_runtime_version"),
        ]
        return [str(value) for value in values if value]

    def _superpod_id(self, labels: Dict[str, Any]) -> Optional[str]:
        for key, value in labels.items():
            if key.endswith(SUPERPOD_LABEL_SUFFIX) and value not in (None, ""):
                return str(value)
        return None

    def _node_address(self, addresses: Iterable[Dict[str, Any]], address_type: str) -> Optional[str]:
        for address in addresses:
            if address.get("type") == address_type:
                return address.get("address")
        return None

    def _first_label(self, labels: Dict[str, Any], keys: Iterable[str]) -> Optional[str]:
        for key in keys:
            value = labels.get(key)
            if value not in (None, ""):
                return str(value)
        return None

    def _owned_by_daemonset(self, metadata: Dict[str, Any]) -> bool:
        return any(
            reference.get("kind") == "DaemonSet"
            for reference in (
                metadata.get("ownerReferences", [])
                or metadata.get("owner_references", [])
                or []
            )
        )

    def _serialize(self, value: Any) -> Dict[str, Any]:
        if isinstance(value, dict):
            return value
        if self.api_client is not None:
            return self.api_client.sanitize_for_serialization(value)
        if hasattr(value, "to_dict"):
            return value.to_dict()
        raise TypeError(f"cannot serialize Kubernetes object of type {type(value).__name__}")

    def _integer_if_whole(self, value: float) -> Any:
        return int(value) if float(value).is_integer() else round(value, 6)

    def _drop_none(self, payload: Dict[str, Any]) -> None:
        for key in list(payload):
            value = payload[key]
            if isinstance(value, dict):
                self._drop_none(value)
            if value is None:
                payload.pop(key)

    def _drop_empty(self, payload: Dict[str, Any]) -> None:
        for key in list(payload):
            value = payload[key]
            if isinstance(value, dict):
                self._drop_empty(value)
                if not value:
                    payload.pop(key)
