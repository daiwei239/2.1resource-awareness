from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any, Dict, List, Optional


HISTORY_VERSION = 3
DEFAULT_HISTORY_SIZE = 10


class ProcessHistoryStore:
    """Persist the small rolling window needed by historical calculations."""

    def __init__(
        self,
        path: Optional[Path] = None,
        history_size: int = DEFAULT_HISTORY_SIZE,
    ) -> None:
        if history_size <= 0:
            raise ValueError("history_size must be greater than zero")
        self.path = Path(path) if path is not None else None
        self.history_size = history_size
        self._payload = self._load()
        self._pending: List[tuple[str, Dict[str, Any]]] = []
        self._pending_node_ids: Dict[str, Dict[str, str]] = {}
        self._pending_npu_device_states: Dict[str, Dict[str, Any]] = {}
        self._pending_host_counter_states: Dict[str, Dict[str, Any]] = {}

    def cluster(self, cluster_id: str) -> Dict[str, Any]:
        clusters = self._payload.setdefault("clusters", {})
        cluster = clusters.setdefault(
            cluster_id,
            {
                "sample_count": 0,
                "snapshots": [],
                "node_ids": {},
                "npu_device_counter_state": {},
                "host_counter_state": {},
            },
        )
        cluster.setdefault("sample_count", 0)
        cluster.setdefault("snapshots", [])
        cluster.setdefault("node_ids", {})
        cluster.setdefault("npu_device_counter_state", {})
        cluster.setdefault("host_counter_state", {})
        return deepcopy(cluster)

    def node_id_registry(self, cluster_id: str) -> Dict[str, str]:
        return dict(self.cluster(cluster_id).get("node_ids", {}))

    def stage_node_id_registry(
        self,
        cluster_id: str,
        registry: Dict[str, str],
    ) -> None:
        self._pending_node_ids[cluster_id] = deepcopy(registry)

    def stage(self, cluster_id: str, snapshot: Dict[str, Any]) -> None:
        self._pending.append((cluster_id, deepcopy(snapshot)))

    def npu_device_counter_state(self, cluster_id: str) -> Dict[str, Any]:
        """Return the independent per-device counter baseline and latest deltas."""

        cluster = self.cluster(cluster_id)
        state = cluster.get("npu_device_counter_state")
        if isinstance(state, dict) and state:
            return deepcopy(state)

        # Migrate the baseline recorded by history version 1 without treating
        # cumulative totals as errors during the first run after upgrading.
        for snapshot in reversed(cluster.get("snapshots", [])):
            counters_by_node = snapshot.get("npu_error_counters_by_node")
            if not isinstance(counters_by_node, dict) or not counters_by_node:
                continue
            observed_at = str(snapshot.get("timestamp") or "")
            return {
                str(node_id): {
                    "counters": deepcopy(counters),
                    "device_deltas": {},
                    "observed_at": observed_at,
                }
                for node_id, counters in counters_by_node.items()
                if isinstance(counters, dict) and counters
            }
        return {}

    def stage_npu_device_counter_state(
        self,
        cluster_id: str,
        state: Dict[str, Any],
    ) -> None:
        self._pending_npu_device_states[cluster_id] = deepcopy(state)

    def host_counter_state(self, cluster_id: str) -> Dict[str, Any]:
        return deepcopy(self.cluster(cluster_id).get("host_counter_state", {}))

    def stage_host_counter_state(
        self,
        cluster_id: str,
        state: Dict[str, Any],
    ) -> None:
        self._pending_host_counter_states[cluster_id] = deepcopy(state)

    def commit(self) -> None:
        if (
            not self._pending
            and not self._pending_node_ids
            and not self._pending_npu_device_states
            and not self._pending_host_counter_states
        ):
            return
        for cluster_id, registry in self._pending_node_ids.items():
            cluster = self._cluster_payload(cluster_id)
            cluster["node_ids"] = deepcopy(registry)
        for cluster_id, snapshot in self._pending:
            self._append_to_payload(cluster_id, snapshot)
        for cluster_id, state in self._pending_npu_device_states.items():
            cluster = self._cluster_payload(cluster_id)
            cluster["npu_device_counter_state"] = deepcopy(state)
        for cluster_id, state in self._pending_host_counter_states.items():
            cluster = self._cluster_payload(cluster_id)
            cluster["host_counter_state"] = deepcopy(state)
        self._save()
        self._pending.clear()
        self._pending_node_ids.clear()
        self._pending_npu_device_states.clear()
        self._pending_host_counter_states.clear()

    def append(self, cluster_id: str, snapshot: Dict[str, Any]) -> None:
        """Append immediately; stage/commit is preferred by the output pipeline."""
        self._append_to_payload(cluster_id, snapshot)
        self._save()

    def _append_to_payload(self, cluster_id: str, snapshot: Dict[str, Any]) -> None:
        cluster = self._cluster_payload(cluster_id)
        snapshots: List[Dict[str, Any]] = list(cluster.get("snapshots", []))
        snapshots.append(deepcopy(snapshot))
        cluster["snapshots"] = snapshots[-self.history_size :]
        cluster["sample_count"] = int(cluster.get("sample_count", 0)) + 1

    def _cluster_payload(self, cluster_id: str) -> Dict[str, Any]:
        clusters = self._payload.setdefault("clusters", {})
        cluster = clusters.setdefault(
            cluster_id,
            {
                "sample_count": 0,
                "snapshots": [],
                "node_ids": {},
                "npu_device_counter_state": {},
                "host_counter_state": {},
            },
        )
        cluster.setdefault("sample_count", 0)
        cluster.setdefault("snapshots", [])
        cluster.setdefault("node_ids", {})
        cluster.setdefault("npu_device_counter_state", {})
        cluster.setdefault("host_counter_state", {})
        return cluster

    def _load(self) -> Dict[str, Any]:
        if self.path is None or not self.path.exists():
            return {"version": HISTORY_VERSION, "clusters": {}}
        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError(
                f"Cannot read process history file {self.path}: {exc}"
            ) from exc
        if not isinstance(payload, dict) or not isinstance(payload.get("clusters", {}), dict):
            raise RuntimeError(f"Invalid process history structure: {self.path}")
        payload["version"] = HISTORY_VERSION
        payload.setdefault("clusters", {})
        return payload

    def _save(self) -> None:
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(f"{self.path.suffix}.tmp")
        temporary.write_text(
            json.dumps(self._payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        temporary.replace(self.path)
