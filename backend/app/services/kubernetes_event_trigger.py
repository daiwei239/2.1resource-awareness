from __future__ import annotations

import json
import logging
import threading
from pathlib import Path
from time import monotonic
from typing import Any, Callable, Dict, Iterable, Optional


LOGGER = logging.getLogger(__name__)


class KubernetesEventTrigger:
    """Wake adaptive collection when Kubernetes Node or Pod objects change."""

    def __init__(
        self,
        collection_config: Path,
        callback: Callable[..., None],
        *,
        enabled: bool = True,
        debounce_seconds: float = 2.0,
        npu_fault_namespace: Optional[str] = None,
    ) -> None:
        self.collection_config = collection_config
        self.callback = callback
        self.enabled = enabled
        self.debounce_seconds = max(0.0, debounce_seconds)
        self.npu_fault_namespace = npu_fault_namespace
        self._stop_event = threading.Event()
        self._threads: list[threading.Thread] = []
        self._watches: list[Any] = []
        self._lock = threading.Lock()
        self._last_trigger_monotonic = 0.0
        self._last_event: Optional[Dict[str, str]] = None
        self._last_error: Optional[str] = None
        self._npu_fault_error: Optional[str] = None
        self._fingerprints: dict[tuple[str, str], tuple[Any, ...]] = {}
        self._fingerprint_scopes: dict[str, set[tuple[str, str]]] = {}
        self._event_counts = {"received": 0, "meaningful": 0, "ignored": 0}
        self._included_node_names: frozenset[str] = frozenset()

    def start(self) -> None:
        if not self.enabled or any(thread.is_alive() for thread in self._threads):
            return
        try:
            self._included_node_names = self._load_included_node_names()
            core_api = self._build_core_api()
        except Exception as exc:
            self._last_error = f"{type(exc).__name__}: {exc}"
            LOGGER.warning("Kubernetes event trigger unavailable", exc_info=True)
            return

        self._stop_event.clear()
        resources = self._watch_resources(core_api)
        self._threads = [
            threading.Thread(
                target=self._watch_loop,
                args=(resource_name, list_fn, scope_name),
                name=f"kubernetes-{scope_name.casefold()}-watch",
                daemon=True,
            )
            for resource_name, scope_name, list_fn in resources
        ]
        for thread in self._threads:
            thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            watches = list(self._watches)
        for watcher in watches:
            try:
                watcher.stop()
            except Exception:
                pass
        for thread in self._threads:
            thread.join(timeout=2.0)
        self._threads.clear()

    def status(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "enabled": self.enabled,
                "running": any(thread.is_alive() for thread in self._threads),
                "last_event": dict(self._last_event) if self._last_event else None,
                "last_error": self._last_error,
                "npu_fault_watch_error": self._npu_fault_error,
                "event_counts": dict(self._event_counts),
            }

    def _watch_resources(
        self,
        core_api: Any,
    ) -> list[tuple[str, str, Callable[..., Any]]]:
        resources: list[tuple[str, str, Callable[..., Any]]] = []
        if self.npu_fault_namespace:
            def list_faults(**kwargs: Any) -> Any:
                return core_api.list_namespaced_event(self.npu_fault_namespace, **kwargs)
            resources.append(("NpuFault", "npu-fault", list_faults))
        if not self._included_node_names:
            return resources + [
                ("Node", "node", core_api.list_node),
                ("Pod", "pod", core_api.list_pod_for_all_namespaces),
            ]

        for node_name in sorted(self._included_node_names):
            resources.extend(
                [
                    (
                        "Node",
                        f"node-{node_name}",
                        self._field_selected_list(
                            core_api.list_node,
                            f"metadata.name={node_name}",
                        ),
                    ),
                    (
                        "Pod",
                        f"pod-{node_name}",
                        self._field_selected_list(
                            core_api.list_pod_for_all_namespaces,
                            f"spec.nodeName={node_name}",
                        ),
                    ),
                ]
            )
        return resources

    @staticmethod
    def _field_selected_list(
        list_fn: Callable[..., Any],
        field_selector: str,
    ) -> Callable[..., Any]:
        def selected(**kwargs: Any) -> Any:
            return list_fn(field_selector=field_selector, **kwargs)

        return selected

    def _watch_loop(
        self,
        resource_name: str,
        list_fn: Callable[..., Any],
        scope_name: str,
    ) -> None:
        try:
            from kubernetes import watch
        except ImportError as exc:
            self._last_error = f"ImportError: {exc}"
            return

        while not self._stop_event.is_set():
            watcher = watch.Watch()
            with self._lock:
                self._watches.append(watcher)
            try:
                baseline = list_fn()
                self._seed_fingerprints(
                    resource_name,
                    getattr(baseline, "items", ()),
                    scope_name=scope_name,
                )
                resource_version = str(
                    getattr(
                        getattr(baseline, "metadata", None),
                        "resource_version",
                        "",
                    )
                    or ""
                )
                stream_options: dict[str, Any] = {"timeout_seconds": 30}
                if resource_version:
                    stream_options["resource_version"] = resource_version
                for event in watcher.stream(list_fn, **stream_options):
                    if self._stop_event.is_set():
                        break
                    event_type = str(event.get("type") or "UNKNOWN")
                    obj = event.get("object")
                    meaningful = self._is_meaningful_event(
                        resource_name,
                        event_type,
                        obj,
                    )
                    with self._lock:
                        self._event_counts["received"] += 1
                        counter = "meaningful" if meaningful else "ignored"
                        self._event_counts[counter] += 1
                    if not meaningful:
                        continue
                    self._handle_event(
                        resource_name,
                        event_type,
                        self._event_node_name(resource_name, obj),
                    )
                if resource_name == "NpuFault":
                    self._npu_fault_error = None
                else:
                    self._last_error = None
            except Exception as exc:
                if resource_name == "NpuFault":
                    self._npu_fault_error = f"{type(exc).__name__}: {exc}"
                    if getattr(exc, "status", None) in (401, 403):
                        LOGGER.warning("NPU fault watch is unauthorized; polling remains available")
                        return
                else:
                    self._last_error = f"{type(exc).__name__}: {exc}"
                LOGGER.warning(
                    "Kubernetes %s watch disconnected; reconnecting",
                    resource_name,
                    exc_info=True,
                )
                self._stop_event.wait(2.0)
            finally:
                watcher.stop()
                with self._lock:
                    if watcher in self._watches:
                        self._watches.remove(watcher)

    def _handle_event(
        self,
        resource_name: str,
        event_type: str,
        node_name: str = "",
    ) -> None:
        now = monotonic()
        with self._lock:
            event = {
                "resource": resource_name,
                "type": event_type,
                "node_name": node_name,
            }
            self._last_event = event
            if resource_name != "NpuFault" and now - self._last_trigger_monotonic < self.debounce_seconds:
                return
            if resource_name != "NpuFault":
                self._last_trigger_monotonic = now
        try:
            self.callback(event)
        except TypeError:
            # Preserve compatibility with existing no-argument callbacks.
            self.callback()

    def _seed_fingerprints(
        self,
        resource_name: str,
        objects: Iterable[Any],
        *,
        scope_name: Optional[str] = None,
    ) -> None:
        """Establish a list snapshot without treating existing objects as events."""

        seeded: dict[tuple[str, str], tuple[Any, ...]] = {}
        for obj in objects:
            identity = self._object_identity(obj)
            if identity:
                seeded[(resource_name, identity)] = self._semantic_fingerprint(
                    resource_name,
                    obj,
                )
        with self._lock:
            scope = scope_name or resource_name
            stale = self._fingerprint_scopes.get(scope, set()) - set(seeded)
            for key in stale:
                self._fingerprints.pop(key, None)
            self._fingerprints.update(seeded)
            self._fingerprint_scopes[scope] = set(seeded)

    def _is_meaningful_event(
        self,
        resource_name: str,
        event_type: str,
        obj: Any,
    ) -> bool:
        """Ignore resourceVersion, managedFields and heartbeat-only updates."""

        if not self._event_is_in_resource_scope(resource_name, obj):
            return False

        identity = self._object_identity(obj)
        if not identity:
            return False
        key = (resource_name, identity)
        normalized_type = event_type.upper()
        with self._lock:
            previous = self._fingerprints.get(key)
            if normalized_type == "DELETED":
                self._fingerprints.pop(key, None)
                return resource_name != "NpuFault" and previous is not None
            current = self._semantic_fingerprint(resource_name, obj)
            self._fingerprints[key] = current
        if previous is None:
            return normalized_type == "ADDED"
        return current != previous

    def _event_is_in_resource_scope(self, resource_name: str, obj: Any) -> bool:
        """Keep events whose Node or assigned Pod belongs to the resource pool."""

        if resource_name == "NpuFault":
            source = self._field(obj, "source")
            component = (self._field(obj, "reporting_component")
                         or self._field(obj, "reportingComponent")
                         or self._field(source, "component"))
            if component != "device-plugin" or self._field(obj, "reason") not in {"Occur", "Recovery"}:
                return False
            if not self._event_node_name(resource_name, obj):
                return False
        if not self._included_node_names:
            return True
        node_name = self._event_node_name(resource_name, obj)
        return node_name in self._included_node_names

    def _load_included_node_names(self) -> frozenset[str]:
        if self.collection_config is None:
            return frozenset()
        payload = json.loads(
            self.collection_config.read_text(encoding="utf-8-sig")
        )
        interface = next(
            (
                item
                for item in payload.get("interfaces", [])
                if isinstance(item, dict) and item.get("type") == "kubernetes"
            ),
            {},
        )
        return frozenset(
            str(name).strip()
            for name in interface.get("included_node_names", [])
            if str(name).strip()
        )

    @classmethod
    def _semantic_fingerprint(
        cls,
        resource_name: str,
        obj: Any,
    ) -> tuple[Any, ...]:
        if resource_name == "NpuFault":
            return (cls._field(obj, "reason"), cls._field(obj, "message"),
                    cls._field(obj, "event_time"), cls._field(obj, "last_timestamp"))
        metadata = cls._field(obj, "metadata")
        labels = cls._mapping_items(cls._field(metadata, "labels", {}))
        deletion = str(cls._field(metadata, "deletion_timestamp", "") or "")
        generation = cls._field(metadata, "generation")
        spec = cls._field(obj, "spec")
        status = cls._field(obj, "status")
        conditions = tuple(
            sorted(
                (
                    str(cls._field(item, "type", "") or ""),
                    str(cls._field(item, "status", "") or ""),
                    str(cls._field(item, "reason", "") or ""),
                )
                for item in (cls._field(status, "conditions", ()) or ())
            )
        )

        if resource_name == "Node":
            taints = tuple(
                sorted(
                    (
                        str(cls._field(item, "key", "") or ""),
                        str(cls._field(item, "value", "") or ""),
                        str(cls._field(item, "effect", "") or ""),
                    )
                    for item in (cls._field(spec, "taints", ()) or ())
                )
            )
            addresses = tuple(
                sorted(
                    (
                        str(cls._field(item, "type", "") or ""),
                        str(cls._field(item, "address", "") or ""),
                    )
                    for item in (cls._field(status, "addresses", ()) or ())
                )
            )
            node_info = cls._field(status, "node_info")
            return (
                deletion,
                generation,
                labels,
                bool(cls._field(spec, "unschedulable", False)),
                taints,
                conditions,
                cls._mapping_items(cls._field(status, "capacity", {})),
                cls._mapping_items(cls._field(status, "allocatable", {})),
                addresses,
                str(cls._field(node_info, "kernel_version", "") or ""),
                str(cls._field(node_info, "os_image", "") or ""),
                str(cls._field(node_info, "container_runtime_version", "") or ""),
                str(cls._field(node_info, "kubelet_version", "") or ""),
            )

        container_statuses = tuple(
            sorted(
                cls._container_status_fingerprint(item)
                for field_name in ("init_container_statuses", "container_statuses")
                for item in (cls._field(status, field_name, ()) or ())
            )
        )
        return (
            deletion,
            generation,
            labels,
            str(cls._field(spec, "node_name", "") or ""),
            str(cls._field(status, "phase", "") or ""),
            str(cls._field(status, "reason", "") or ""),
            conditions,
            container_statuses,
        )

    @classmethod
    def _container_status_fingerprint(cls, item: Any) -> tuple[Any, ...]:
        state = cls._field(item, "state")
        state_values = []
        for state_name in ("waiting", "running", "terminated"):
            value = cls._field(state, state_name)
            state_values.append(
                (
                    state_name,
                    str(cls._field(value, "reason", "") or ""),
                    cls._field(value, "exit_code"),
                )
            )
        return (
            str(cls._field(item, "name", "") or ""),
            bool(cls._field(item, "ready", False)),
            int(cls._field(item, "restart_count", 0) or 0),
            tuple(state_values),
        )

    @staticmethod
    def _field(obj: Any, name: str, default: Any = None) -> Any:
        if obj is None:
            return default
        if isinstance(obj, dict):
            return obj.get(name, default)
        return getattr(obj, name, default)

    @staticmethod
    def _mapping_items(value: Any) -> tuple[tuple[str, str], ...]:
        if value is None:
            return ()
        if hasattr(value, "items"):
            return tuple(sorted((str(key), str(item)) for key, item in value.items()))
        return ()

    @classmethod
    def _object_identity(cls, obj: Any) -> str:
        metadata = cls._field(obj, "metadata")
        uid = str(cls._field(metadata, "uid", "") or "")
        if uid:
            return uid
        namespace = str(cls._field(metadata, "namespace", "") or "")
        name = str(cls._field(metadata, "name", "") or "")
        return f"{namespace}/{name}" if name else ""

    @classmethod
    def _event_node_name(cls, resource_name: str, obj: Any) -> str:
        if obj is None:
            return ""
        if resource_name == "Node":
            return str(getattr(getattr(obj, "metadata", None), "name", "") or "")
        if resource_name == "NpuFault":
            return str(cls._field(cls._field(obj, "source"), "host") or "")
        return str(getattr(getattr(obj, "spec", None), "node_name", "") or "")

    def _build_core_api(self) -> Any:
        from kubernetes import client, config

        payload = json.loads(
            self.collection_config.read_text(encoding="utf-8-sig")
        )
        interface = next(
            item
            for item in payload.get("interfaces", [])
            if isinstance(item, dict) and item.get("type") == "kubernetes"
        )
        kubeconfig_path = interface.get("kubeconfig_path")
        kubeconfig = (
            str(Path(kubeconfig_path).expanduser()) if kubeconfig_path else None
        )
        context = interface.get("context")
        try:
            config.load_kube_config(
                config_file=kubeconfig,
                context=context,
                persist_config=False,
            )
        except Exception as kubeconfig_error:
            try:
                config.load_incluster_config()
            except Exception:
                raise RuntimeError(
                    "unable to load credentials for Kubernetes event watch"
                ) from kubeconfig_error
        return client.CoreV1Api(client.ApiClient())
