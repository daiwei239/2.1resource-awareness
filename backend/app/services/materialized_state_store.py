from __future__ import annotations

from copy import deepcopy
from enum import Enum
import threading
from typing import Any, Collection, Iterable, Mapping, Optional

from app.schemas.resource_schema import SensedResourceState, utc_now_iso


class MaterializedSensedStateStore:
    """Keep the latest value of every raw resource while partial collectors run."""

    def __init__(self) -> None:
        self._state: Optional[SensedResourceState] = None
        self._freshness: dict[str, dict[str, str]] = {}
        self._lock = threading.RLock()

    @property
    def initialized(self) -> bool:
        with self._lock:
            return self._state is not None

    def replace(self, state: SensedResourceState, scopes: Iterable[str]) -> None:
        scope_names = self._normalize_scopes(scopes)
        with self._lock:
            self._state = state.model_copy(deep=True)
            observed_at = utc_now_iso()
            resource_ids = {str(resource.id) for resource in state.resources}
            self._freshness = {
                key: value
                for key, value in self._freshness.items()
                if key in resource_ids
            }
            for resource in state.resources:
                self._touch(resource.id, scope_names, observed_at)

    def replace_overlay(
        self,
        state: SensedResourceState,
        scopes: Iterable[str],
        *,
        scope_resource_ids: Optional[Mapping[str, Collection[str]]] = None,
    ) -> None:
        """Replace membership while retaining fields omitted by a full refresh."""

        scope_names = self._normalize_scopes(scopes)
        with self._lock:
            self._state = self._preview_replace_overlay_unlocked(state)
            observed_at = self._state.timestamp
            resource_ids = {str(resource.id) for resource in self._state.resources}
            self._freshness = {
                key: value
                for key, value in self._freshness.items()
                if key in resource_ids
            }
            for resource in state.resources:
                self._touch(resource.id, self._scopes_for_node(scope_names, scope_resource_ids, resource.id), observed_at)

    def merge(self, partial: SensedResourceState, scopes: Iterable[str]) -> None:
        scope_names = self._normalize_scopes(scopes)
        with self._lock:
            if self._state is None:
                self.replace(partial, scope_names)
                return
            self._state = self._preview_merge_unlocked(partial)
            observed_at = self._state.timestamp
            for resource in partial.resources:
                self._touch(resource.id, scope_names, observed_at)

    def merge_delta(
        self,
        baseline: SensedResourceState,
        partial: SensedResourceState,
        scopes: Iterable[str],
        *,
        scope_resource_ids: Optional[Mapping[str, Collection[str]]] = None,
    ) -> None:
        """Commit only values changed from baseline, preserving concurrent work."""

        scope_names = self._normalize_scopes(scopes)
        with self._lock:
            if self._state is None:
                self.replace(partial, scope_names)
                return
            self._state = self._preview_merge_delta_unlocked(baseline, partial)
            observed_at = partial.timestamp
            for resource in partial.resources:
                self._touch(resource.id, self._scopes_for_node(scope_names, scope_resource_ids, resource.id), observed_at)

    @staticmethod
    def _scopes_for_node(
        scopes: tuple[str, ...],
        scope_resource_ids: Optional[Mapping[str, Collection[str]]],
        node_id: str,
    ) -> tuple[str, ...]:
        if scope_resource_ids is None:
            return scopes
        return tuple(
            scope for scope in scopes
            if scope not in scope_resource_ids or node_id in scope_resource_ids[scope]
        )

    def preview_merge(self, partial: SensedResourceState) -> SensedResourceState:
        """Build a deep-merged candidate without mutating the committed cache."""

        with self._lock:
            return self._preview_merge_unlocked(partial)

    def preview_merge_delta(
        self,
        baseline: SensedResourceState,
        partial: SensedResourceState,
    ) -> SensedResourceState:
        """Preview a baseline-relative merge against the newest committed state."""

        with self._lock:
            return self._preview_merge_delta_unlocked(baseline, partial)

    def preview_replace_overlay(
        self,
        state: SensedResourceState,
    ) -> SensedResourceState:
        with self._lock:
            return self._preview_replace_overlay_unlocked(state)

    def _preview_merge_unlocked(
        self,
        partial: SensedResourceState,
    ) -> SensedResourceState:
        if self._state is None:
            return partial.model_copy(deep=True)
        candidate = self._state.model_copy(deep=True)
        by_id = {resource.id: resource for resource in candidate.resources}
        for incoming in partial.resources:
            existing = by_id.get(incoming.id)
            if existing is None:
                copied = incoming.model_copy(deep=True)
                candidate.resources.append(copied)
                by_id[copied.id] = copied
                continue
            existing.type = incoming.type
            self._deep_overlay(existing.attributes, incoming.attributes)
            self._deep_overlay(existing.metrics, incoming.metrics)
        if partial.edges:
            candidate.edges = deepcopy(partial.edges)
        candidate.timestamp = utc_now_iso()
        candidate.trace_id = partial.trace_id
        return candidate

    def _preview_merge_delta_unlocked(
        self,
        baseline: SensedResourceState,
        partial: SensedResourceState,
    ) -> SensedResourceState:
        if self._state is None:
            return partial.model_copy(deep=True)
        candidate = self._state.model_copy(deep=True)
        baseline_by_id = {resource.id: resource for resource in baseline.resources}
        candidate_by_id = {resource.id: resource for resource in candidate.resources}
        for incoming in partial.resources:
            existing = candidate_by_id.get(incoming.id)
            before = baseline_by_id.get(incoming.id)
            if existing is None or before is None:
                copied = incoming.model_copy(deep=True)
                candidate.resources.append(copied)
                candidate_by_id[copied.id] = copied
                continue
            if incoming.type != before.type:
                existing.type = incoming.type
            self._overlay_delta(
                existing.attributes,
                before.attributes,
                incoming.attributes,
            )
            self._overlay_delta(
                existing.metrics,
                before.metrics,
                incoming.metrics,
            )
        if partial.edges != baseline.edges:
            candidate.edges = deepcopy(partial.edges)
        candidate.timestamp = utc_now_iso()
        candidate.trace_id = partial.trace_id
        return candidate

    def _preview_replace_overlay_unlocked(
        self,
        state: SensedResourceState,
    ) -> SensedResourceState:
        if self._state is None:
            return state.model_copy(deep=True)
        current_by_id = {resource.id: resource for resource in self._state.resources}
        candidate = state.model_copy(deep=True)
        for incoming in candidate.resources:
            current = current_by_id.get(incoming.id)
            if current is None:
                continue
            attributes = deepcopy(current.attributes)
            metrics = deepcopy(current.metrics)
            self._deep_overlay(attributes, incoming.attributes)
            self._deep_overlay(metrics, incoming.metrics)
            incoming.attributes = attributes
            incoming.metrics = metrics
        return candidate

    def snapshot(self) -> SensedResourceState:
        with self._lock:
            if self._state is None:
                raise RuntimeError("materialized sensed state is not initialized")
            return self._state.model_copy(deep=True)

    def resource_ids(self) -> tuple[str, ...]:
        with self._lock:
            if self._state is None:
                return ()
            return tuple(resource.id for resource in self._state.resources)

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "initialized": self._state is not None,
                "resource_count": len(self._state.resources) if self._state else 0,
                "source_freshness": deepcopy(self._freshness),
            }

    def _touch(self, resource_id: str, scopes: Iterable[str], observed_at: str) -> None:
        target = self._freshness.setdefault(str(resource_id), {})
        for scope in scopes:
            target[str(scope)] = observed_at

    @staticmethod
    def _normalize_scopes(scopes: Iterable[str]) -> tuple[str, ...]:
        """Materialize one-shot iterables once and remove duplicate domains."""

        normalized = []
        for scope in scopes:
            value = scope.value if isinstance(scope, Enum) else str(scope)
            if value not in normalized:
                normalized.append(value)
        return tuple(normalized)

    @classmethod
    def _deep_overlay(cls, target: dict[str, Any], incoming: dict[str, Any]) -> None:
        """Overlay fields that were observed while preserving omitted static facts."""

        for key, value in incoming.items():
            if isinstance(value, dict) and isinstance(target.get(key), dict):
                cls._deep_overlay(target[key], value)
            else:
                target[key] = deepcopy(value)

    @classmethod
    def _overlay_delta(
        cls,
        target: dict[str, Any],
        baseline: dict[str, Any],
        incoming: dict[str, Any],
    ) -> None:
        for key, value in incoming.items():
            if key not in baseline:
                target[key] = deepcopy(value)
                continue
            before = baseline[key]
            if isinstance(value, dict) and isinstance(before, dict):
                child = target.setdefault(key, {})
                if not isinstance(child, dict):
                    child = {}
                    target[key] = child
                cls._overlay_delta(child, before, value)
            elif value != before:
                target[key] = deepcopy(value)
