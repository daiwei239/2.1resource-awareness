from __future__ import annotations

from statistics import fmean
from typing import Any, Dict, Iterable, Optional

from app.input.quantity import numeric
from app.schemas.resource_schema import ProcessedResourceRecord


class ManagedResourcePoolCalculator:
    """Describe resources owned by a long-lived secondary scheduler Pod."""

    def apply(self, resource: ProcessedResourceRecord) -> None:
        source = resource.metrics.get("source_data", {}).get("kubernetes", {})
        if isinstance(source, dict) and source.get("managed_resource_pool_enabled") is False:
            return
        summary = source.get("pod_summary", {}) if isinstance(source, dict) else {}
        accelerator = resource.metrics.get("accelerator")
        if not isinstance(summary, dict) or not isinstance(accelerator, dict):
            return

        managed_pods = [
            pod
            for pod in summary.get("managed_pods", []) or []
            if isinstance(pod, dict) and pod.get("pod_name")
        ]
        if not managed_pods:
            accelerator["managed_pool_status"] = "NotConfigured"
            return

        devices = [
            device
            for device in accelerator.get("devices", []) or []
            if isinstance(device, dict)
        ]
        managed_keys = {
            (str(pod.get("namespace") or "default"), str(pod.get("pod_name")))
            for pod in managed_pods
        }
        managed_requested = numeric(summary.get("managed_requested_accelerators"))
        external_requested = numeric(summary.get("external_requested_accelerators"))
        infer_full_pool = bool(
            devices
            and managed_requested >= len(devices)
            and external_requested <= 0
        )

        managed_devices = []
        for device in devices:
            owner = self._managed_owner(device, managed_keys)
            ownership_source: Optional[str] = None
            if owner is not None:
                ownership_source = "npu_exporter_workload"
            elif infer_full_pool:
                owner = self._single_owner(managed_pods)
                ownership_source = "kubernetes_full_node_request"

            is_managed = owner is not None or infer_full_pool
            device["managed_by_scheduler"] = is_managed
            if not is_managed:
                continue
            if owner is not None:
                device["owner_namespace"], device["owner_pod"] = owner
            device["ownership_source"] = ownership_source
            process_attached = self._process_attached(device)
            compute_busy = self._compute_busy(device)
            device["process_attached"] = process_attached
            device["compute_busy"] = compute_busy
            device["compute_idle"] = not compute_busy
            # Compatibility aliases now describe compute activity, not merely
            # the presence of a resident process or Pod association.
            device["runtime_active"] = compute_busy
            device["runtime_idle"] = not compute_busy
            managed_devices.append(device)

        healthy = sum(
            1
            for device in managed_devices
            if str(device.get("health_status") or "Healthy") != "Unhealthy"
        )
        process_attached = sum(
            bool(device.get("process_attached")) for device in managed_devices
        )
        compute_busy = sum(bool(device.get("compute_busy")) for device in managed_devices)
        free_memory = sum(
            float(device["memory_free_gb"])
            for device in managed_devices
            if isinstance(device.get("memory_free_gb"), (int, float))
        )
        total_memory = sum(
            float(device["memory_total_gb"])
            for device in managed_devices
            if isinstance(device.get("memory_total_gb"), (int, float))
        )
        total = len(managed_devices)
        accelerator.update(
            {
                "managed_pool_status": "Ready" if total else "Unresolved",
                "managed_pool_total_count": total,
                "managed_pool_healthy_count": healthy,
                "managed_pool_process_attached_count": process_attached,
                "managed_pool_unattached_count": max(0, total - process_attached),
                "managed_pool_compute_busy_count": compute_busy,
                "managed_pool_compute_idle_count": max(0, total - compute_busy),
                "managed_pool_runtime_active_count": compute_busy,
                "managed_pool_runtime_idle_count": max(0, total - compute_busy),
                "managed_pool_memory_available_gb": round(free_memory, 6),
                "managed_pool_ownership_inferred": infer_full_pool,
            }
        )
        score = self._runtime_availability_score(
            managed_devices,
            healthy,
            free_memory,
            total_memory,
        )
        if score is not None:
            dynamic = resource.metrics.setdefault("dynamic_state", {})
            dynamic["managed_pool_runtime_availability_score"] = score
            dynamic["availability_score"] = score
            dynamic["availability_score_mode"] = "managed_pool_runtime"

    def _managed_owner(
        self,
        device: Dict[str, Any],
        managed_keys: set[tuple[str, str]],
    ) -> Optional[tuple[str, str]]:
        candidates = []
        source_pod = str(device.get("source_pod_name") or "")
        if source_pod:
            candidates.append(
                (str(device.get("source_namespace") or "default"), source_pod)
            )
        for field in ("assigned_workloads", "processes"):
            for item in device.get(field, []) or []:
                if not isinstance(item, dict) or not item.get("pod_name"):
                    continue
                candidates.append(
                    (
                        str(item.get("namespace") or "default"),
                        str(item.get("pod_name")),
                    )
                )
        return next((candidate for candidate in candidates if candidate in managed_keys), None)

    def _single_owner(
        self,
        managed_pods: Iterable[Dict[str, Any]],
    ) -> Optional[tuple[str, str]]:
        owners = {
            (str(pod.get("namespace") or "default"), str(pod.get("pod_name")))
            for pod in managed_pods
            if pod.get("pod_name")
        }
        return next(iter(owners)) if len(owners) == 1 else None

    def _process_attached(self, device: Dict[str, Any]) -> bool:
        process_count = device.get("process_count")
        if isinstance(process_count, (int, float)):
            return float(process_count) > 0
        # Some exporter versions omit process_count. Only an actual process ID
        # is evidence of attachment; Pod/container labels alone are ownership
        # metadata and must not mark an idle device active.
        return any(
            isinstance(process, dict) and process.get("process_id") not in (None, "")
            for process in device.get("processes", []) or []
        )

    def _compute_busy(self, device: Dict[str, Any]) -> bool:
        return any(
            numeric(device.get(field)) > 0
            for field in ("utilization", "overall_utilization", "aicore_utilization")
        )

    def _runtime_availability_score(
        self,
        devices: list[Dict[str, Any]],
        healthy: int,
        free_memory: float,
        total_memory: float,
    ) -> Optional[float]:
        if not devices:
            return None
        health_ratio = healthy / len(devices)
        idle_ratio = fmean(0.0 if device.get("compute_busy") else 1.0 for device in devices)
        memory_ratio = free_memory / total_memory if total_memory > 0 else idle_ratio
        return round(
            min(max((0.5 * health_ratio + 0.3 * idle_ratio + 0.2 * memory_ratio) * 100.0, 0.0), 100.0),
            6,
        )


managed_resource_pool_calculator = ManagedResourcePoolCalculator()
