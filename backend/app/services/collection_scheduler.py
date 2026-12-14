from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from math import ceil
import threading
from typing import Any, Callable, Iterable, Mapping, Optional

from app.services.npu_polling import NpuPollingPolicy


class CollectionScope(str, Enum):
    KUBERNETES_DYNAMIC = "kubernetes_dynamic"
    NODE_METRICS = "node_metrics"
    NPU_METRICS = "npu_metrics"
    ICMP = "icmp"
    TCP_LATENCY = "tcp_latency"
    HOST_PROFILE = "host_profile"
    DMI = "dmi"


@dataclass(frozen=True)
class CollectionPlan:
    resource_ids: tuple[str, ...] = ()
    scopes: frozenset[CollectionScope] = field(default_factory=frozenset)
    reason: str = "adaptive_priority"
    full_calibration: bool = False
    scope_resource_ids: Mapping[CollectionScope, tuple[str, ...]] = field(default_factory=dict)

    def targets_for(self, scope: CollectionScope) -> tuple[str, ...]:
        return self.scope_resource_ids.get(scope, self.resource_ids)

    def as_dict(self) -> dict[str, Any]:
        return {
            "mode": "full" if self.full_calibration else "selective",
            "reason": self.reason,
            "resource_ids": list(self.resource_ids),
            "scopes": sorted(scope.value for scope in self.scopes),
        }


class AdaptiveCollectionScheduler:
    """Turn G-BOAS priorities into bounded, executable collection plans."""

    FAST_SCOPES = frozenset(
        {
            CollectionScope.NODE_METRICS,
            CollectionScope.NPU_METRICS,
        }
    )
    NETWORK_SCOPES = frozenset(
        {CollectionScope.ICMP, CollectionScope.TCP_LATENCY}
    )

    def __init__(
        self,
        *,
        top_fraction: float = 0.35,
        full_calibration_interval_seconds: float = 300.0,
        static_refresh_interval_seconds: float = 3600.0,
        network_probe_interval_seconds: float = 30.0,
        npu_polling: Optional[NpuPollingPolicy] = None,
        clock: Optional[Callable[[], datetime]] = None,
    ) -> None:
        self.top_fraction = min(max(float(top_fraction), 0.01), 1.0)
        self.full_calibration_interval_seconds = max(
            1.0, float(full_calibration_interval_seconds)
        )
        self.static_refresh_interval_seconds = max(
            self.full_calibration_interval_seconds,
            float(static_refresh_interval_seconds),
        )
        self.network_probe_interval_seconds = max(
            1.0, float(network_probe_interval_seconds)
        )
        self.npu_polling = npu_polling
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._last_full_at: Optional[datetime] = None
        self._last_static_at: Optional[datetime] = None
        self._last_network_started_at: Optional[datetime] = None
        self._last_network_completed_at: Optional[datetime] = None
        self._pending_event: Optional[dict[str, str]] = None
        self._last_plan: Optional[CollectionPlan] = None
        self._last_network_plan: Optional[CollectionPlan] = None
        self._rotation_offset = 0
        self._lock = threading.RLock()

    def notify_kubernetes_event(self, event: Mapping[str, Any]) -> None:
        self._pending_event = {
            "resource": str(event.get("resource") or "Unknown"),
            "type": str(event.get("type") or "UNKNOWN"),
            "node_name": str(event.get("node_name") or ""),
        }

    def next_plan(
        self,
        resource_ids: Iterable[str],
        normalized_to_raw: Mapping[str, str],
        adaptive_status: Mapping[str, Any],
        npu_node_ids: Iterable[str] = (),
    ) -> CollectionPlan:
        now = self._clock()
        raw_ids = tuple(sorted(set(str(item) for item in resource_ids)))
        if not raw_ids or self._last_full_at is None:
            return self._record(CollectionPlan(reason="initial_calibration", full_calibration=True))
        if (now - self._last_full_at).total_seconds() >= self.full_calibration_interval_seconds:
            return self._record(CollectionPlan(reason="periodic_calibration", full_calibration=True))

        event = self._pending_event
        self._pending_event = None
        if event is not None:
            event_node = event.get("node_name") or ""
            selected = (event_node,) if event_node in raw_ids else raw_ids
            return self._record(
                CollectionPlan(
                    resource_ids=selected,
                    scopes=frozenset(
                        {CollectionScope.KUBERNETES_DYNAMIC} | set(self.FAST_SCOPES)
                    ),
                    reason=f"kubernetes_{event['resource'].casefold()}_{event['type'].casefold()}",
                )
            )

        priorities = adaptive_status.get("node_priorities", {})
        ranked = sorted(
            (
                (normalized_to_raw.get(str(node_id)), float(priority))
                for node_id, priority in priorities.items()
                if isinstance(priority, (int, float))
            ),
            key=lambda item: (-item[1], str(item[0])),
        )
        ranked_raw = [raw for raw, _ in ranked if raw in raw_ids]
        count = max(1, ceil(len(raw_ids) * self.top_fraction))
        priority_count = max(1, ceil(count / 2))
        selected_list = ranked_raw[:priority_count]
        rotated = raw_ids[self._rotation_offset :] + raw_ids[: self._rotation_offset]
        for resource_id in rotated:
            if resource_id not in selected_list:
                selected_list.append(resource_id)
            if len(selected_list) >= count:
                break
        self._rotation_offset = (self._rotation_offset + max(1, count - priority_count)) % len(raw_ids)
        selected = tuple(selected_list)
        scopes = set(self.FAST_SCOPES)
        if (
            self._last_static_at is None
            or (now - self._last_static_at).total_seconds()
            >= self.static_refresh_interval_seconds
        ):
            scopes.update({CollectionScope.HOST_PROFILE, CollectionScope.DMI})
        scope_targets = {}
        if self.npu_polling is not None:
            npu_targets = self.npu_polling.select(npu_node_ids, now.timestamp(), count)
            if npu_targets:
                scope_targets[CollectionScope.NPU_METRICS] = npu_targets
            else:
                scopes.remove(CollectionScope.NPU_METRICS)
            scope_targets.update({scope: selected for scope in scopes if scope != CollectionScope.NPU_METRICS})
            selected = tuple(dict.fromkeys((*selected, *npu_targets)))
        return self._record(CollectionPlan(
            resource_ids=selected,
            scopes=frozenset(scopes),
            reason="npu_risk_adaptive" if self.npu_polling is not None else "adaptive_priority",
            scope_resource_ids=scope_targets,
        ))

    def mark_completed(self, plan: CollectionPlan) -> None:
        now = self._clock()
        if plan.full_calibration:
            self._last_full_at = now
            self._last_static_at = now
        elif {CollectionScope.HOST_PROFILE, CollectionScope.DMI} & plan.scopes:
            self._last_static_at = now

    def next_network_plan(
        self,
        resource_ids: Iterable[str],
    ) -> Optional[CollectionPlan]:
        """Reserve one all-node network probe when its own interval is due."""

        with self._lock:
            raw_ids = tuple(sorted(set(str(item) for item in resource_ids)))
            if not raw_ids:
                return None
            now = self._clock()
            if (
                self._last_network_started_at is not None
                and (now - self._last_network_started_at).total_seconds()
                < self.network_probe_interval_seconds
            ):
                return None
            plan = CollectionPlan(
                resource_ids=raw_ids,
                scopes=self.NETWORK_SCOPES,
                reason="periodic_network_probe",
            )
            self._last_network_started_at = now
            self._last_network_plan = plan
            return plan

    def mark_network_completed(self, *, success: bool) -> None:
        with self._lock:
            if success:
                self._last_network_completed_at = self._clock()

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "selective_collection_enabled": True,
                "top_fraction": self.top_fraction,
                "full_calibration_interval_seconds": self.full_calibration_interval_seconds,
                "network_probe_interval_seconds": self.network_probe_interval_seconds,
                "last_plan": self._last_plan.as_dict() if self._last_plan else None,
                "last_network_plan": (
                    self._last_network_plan.as_dict()
                    if self._last_network_plan else None
                ),
                "last_network_started_at": self._isoformat(
                    self._last_network_started_at
                ),
                "last_network_completed_at": self._isoformat(
                    self._last_network_completed_at
                ),
            }

    def _record(self, plan: CollectionPlan) -> CollectionPlan:
        self._last_plan = plan
        return plan

    @staticmethod
    def _isoformat(value: Optional[datetime]) -> Optional[str]:
        return value.isoformat().replace("+00:00", "Z") if value else None
