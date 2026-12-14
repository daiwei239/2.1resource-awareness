from __future__ import annotations

import json
import logging
from math import isfinite
import threading
from pathlib import Path
from time import time
from typing import Any, Callable, Mapping, Optional

from app.input.config import ResourceCollectionConfig
from app.input.resource_input import resource_input_layer
from app.output.resource_output import resource_output_layer
from app.process.history_store import ProcessHistoryStore
from app.process.normalizer import resource_process_layer
from app.schemas.resource_schema import SensedResourceState, utc_now_iso
from app.services.adaptive_sensing import AdaptiveSensingController
from app.services.collection_scheduler import (
    AdaptiveCollectionScheduler,
    CollectionPlan,
    CollectionScope,
)
from app.services.materialized_state_store import MaterializedSensedStateStore
from app.services.npu_polling import NpuPollingPolicy


LOGGER = logging.getLogger(__name__)
SnapshotPublisher = Callable[[dict[str, dict], Optional[set[str]], Optional[set[str]]], None]


class SupersededCollection(Exception):
    """A newer urgent publication superseded collection in progress."""


class SelectiveResourcePipeline:
    """Run full calibration initially, then selective external collection."""

    MAIN_FULL_SCOPES = frozenset(
        set(CollectionScope) - set(AdaptiveCollectionScheduler.NETWORK_SCOPES)
    )

    def __init__(
        self,
        collection_config: Path,
        adaptive_controller: AdaptiveSensingController,
        network_refresh_callback: Optional[Callable[[], None]] = None,
        publish_callback: Optional[SnapshotPublisher] = None,
    ) -> None:
        config = ResourceCollectionConfig.read(collection_config)
        adaptive = config.adaptive_sensing
        self.collection_config = Path(collection_config)
        self.enabled = adaptive.enabled and adaptive.selective_collection_enabled
        self.controller = adaptive_controller
        self.store = MaterializedSensedStateStore()
        self.npu_polling = (
            NpuPollingPolicy(
                adaptive.npu_min_poll_interval_seconds,
                adaptive.npu_max_poll_interval_seconds,
                adaptive.npu_hbm_high_watermark,
            )
            if self.enabled and adaptive.npu_risk_polling_enabled
            and any(interface.type == "npu_exporter" for interface in config.interfaces)
            else None
        )
        self.scheduler = AdaptiveCollectionScheduler(
            top_fraction=adaptive.top_node_fraction,
            full_calibration_interval_seconds=(
                adaptive.full_calibration_interval_seconds
            ),
            static_refresh_interval_seconds=adaptive.static_refresh_interval_seconds,
            network_probe_interval_seconds=adaptive.network_probe_interval_seconds,
            npu_polling=self.npu_polling,
        )
        self._npu_node_ids: set[str] = set()
        self._observed_npu_ids: set[str] = set()
        self._normalized_to_raw: dict[str, str] = {}
        self._last_plan: Optional[CollectionPlan] = None
        self._network_refresh_callback = network_refresh_callback
        self._network_lock = threading.RLock()
        self._network_worker: Optional[threading.Thread] = None
        self._network_last_started_at: Optional[str] = None
        self._network_last_completed_at: Optional[str] = None
        self._network_last_error: Optional[str] = None
        self._network_resource_count = 0
        self._closed = False
        self._publish_callback = publish_callback
        self._commit_lock = threading.RLock()
        self._fast_revision = 0
        self._fast_lock = threading.Lock()
        self._fast_pending: set[str] = set()
        self._fast_worker: Optional[threading.Thread] = None
        self._fast_error: Optional[str] = None
        self._fast_duration_seconds: Optional[float] = None

    def notify_event(self, event: Mapping[str, Any]) -> None:
        self.scheduler.notify_kubernetes_event(event)

    def run(
        self,
        *,
        collection_config: Path,
        output_dir: Path,
        history_file: Path,
        raw_output: Optional[Path] = None,
    ) -> dict[str, dict]:
        with self._commit_lock:
            revision = self._fast_revision
            plan = self._next_plan()
            self._last_plan = plan
            started_at = time()
            if self.npu_polling is not None:
                npu_scope = CollectionScope.NPU_METRICS
                if plan.full_calibration:
                    self.npu_polling.mark_attempted(self._npu_node_ids, started_at)
                elif npu_scope in plan.scopes:
                    self.npu_polling.mark_attempted(plan.targets_for(npu_scope), started_at)
        baseline: Optional[SensedResourceState] = None
        full_refresh: Optional[SensedResourceState] = None
        partial = None
        if plan.full_calibration or not self.enabled:
            full_refresh = resource_input_layer.collect(
                Path(collection_config),
                scopes=self.MAIN_FULL_SCOPES,
            )
        else:
            baseline = self.store.snapshot()
            partial = resource_input_layer.collect_partial(
                Path(collection_config),
                baseline,
                plan,
            )
        with self._commit_lock:
            if revision != self._fast_revision:
                raise SupersededCollection
            payload = self._commit(
                plan, started_at, baseline, full_refresh, partial, history_file,
                output_dir=output_dir, raw_output=raw_output,
            )
            assert payload is not None
        self._schedule_network_probe(Path(collection_config))
        return payload

    def _commit(
        self,
        plan: CollectionPlan,
        started_at: float,
        baseline: Optional[SensedResourceState],
        full_refresh: Optional[SensedResourceState],
        partial: Optional[SensedResourceState],
        history_file: Path,
        *,
        output_dir: Optional[Path] = None,
        raw_output: Optional[Path] = None,
        fast: bool = False,
    ) -> Optional[dict[str, dict]]:
        npu_scope = CollectionScope.NPU_METRICS
        npu_polling = self.npu_polling
        history_store = ProcessHistoryStore(Path(history_file))
        npu_samples = self._fresh_npu_samples(
            full_refresh if full_refresh is not None else partial, started_at
        ) if npu_polling is not None else {}
        if fast:
            if not npu_samples:
                return None
            assert partial is not None
            partial.resources = [resource for resource in partial.resources if resource.id in npu_samples]
        if full_refresh is not None:
            sensed = self.store.preview_replace_overlay(full_refresh)
        else:
            assert baseline is not None and partial is not None
            sensed = self.store.preview_merge_delta(baseline, partial)
        observed_resource_ids = None
        if not plan.full_calibration and self.enabled:
            observed_resource_ids = (
                set(plan.targets_for(npu_scope))
                if CollectionScope.NPU_METRICS in plan.scopes
                else set()
            )
            if npu_polling is not None:
                observed_resource_ids &= npu_samples.keys()
        processed = resource_process_layer.normalize(
            sensed,
            history_store=history_store,
            apply_historical_metrics=(plan.full_calibration or not self.enabled),
            observed_resource_ids=observed_resource_ids,
        )
        normalized_to_raw = {
            str(resource.attributes.get("node_id")): resource.id
            for resource in processed.resources
            if resource.attributes.get("node_id")
        }
        outputs = resource_output_layer.build_outputs(processed)
        payload = resource_output_layer.dump_outputs(outputs)
        if plan.full_calibration:
            assert output_dir is not None
            batch_dir = resource_output_layer.write_outputs(outputs, Path(output_dir))
            if raw_output is not None:
                self._write_raw(sensed, batch_dir / Path(raw_output).name)
        history_store.commit()
        if plan.full_calibration or not self.enabled:
            assert full_refresh is not None
            self.store.replace_overlay(
                full_refresh,
                (scope.value for scope in self.MAIN_FULL_SCOPES),
                scope_resource_ids={npu_scope.value: npu_samples.keys()}
                if npu_polling is not None else None,
            )
        else:
            assert baseline is not None and partial is not None
            self.store.merge_delta(
                baseline,
                partial,
                (scope.value for scope in plan.scopes),
                scope_resource_ids={
                    **{scope.value: set(targets) for scope, targets in plan.scope_resource_ids.items()},
                    npu_scope.value: npu_samples.keys(),
                } if npu_polling is not None else None,
            )
        if npu_polling is not None:
            if full_refresh is not None:
                self._npu_node_ids = {
                    resource.id for resource in full_refresh.resources
                    if resource.attributes.get("accelerator", {}).get("accelerator_type")
                    not in (None, "None")
                }
                npu_polling.retain(self._npu_node_ids)
                npu_polling.mark_attempted(self._npu_node_ids, started_at)
            self._observed_npu_ids = {
                node_id for node_id, (observed_at, cards) in npu_samples.items()
                if npu_polling.observe(node_id, observed_at, cards)
            }
        self._normalized_to_raw = normalized_to_raw
        if fast:
            self._fast_revision += 1
        else:
            self.scheduler.mark_completed(plan)
        if self._publish_callback is not None:
            self._publish_callback(
                payload, set() if fast else self.observed_normalized_node_ids(),
                self.observed_npu_normalized_node_ids(),
            )
        return payload

    def enqueue_npu_fault(self, node: str, history_file: Path) -> bool:
        if self.npu_polling is None or node not in self._npu_node_ids:
            return False
        with self._fast_lock:
            if self._closed:
                return False
            self._fast_pending.add(node)
            if self._fast_worker is None:
                self._fast_worker = threading.Thread(
                    target=self._run_npu_faults, args=(history_file,),
                    name="resource-npu-fault-collector", daemon=True,
                )
                self._fast_worker.start()
        return True

    def _run_npu_faults(self, history_file: Path) -> None:
        while True:
            with self._fast_lock:
                if self._closed or not self._fast_pending:
                    self._fast_worker = None
                    return
                targets = tuple(sorted(self._fast_pending))
                self._fast_pending.clear()
            try:
                started_at = time()
                baseline = self.store.snapshot()
                plan = CollectionPlan(
                    resource_ids=targets, scopes=frozenset({CollectionScope.NPU_METRICS}),
                    reason="npu_fault_event",
                )
                partial = resource_input_layer.collect_partial(self.collection_config, baseline, plan)
                with self._commit_lock:
                    if self._closed:
                        return
                    updated = self._commit(plan, started_at, baseline, None, partial, history_file, fast=True)
                    if updated is not None:
                        self._fast_duration_seconds = round(max(0.0, time() - started_at), 6)
                self._fast_error = None
            except Exception as exc:
                self._fast_error = f"{type(exc).__name__}: {exc}"
                LOGGER.exception("NPU fault refresh failed")

    def status(self) -> dict[str, Any]:
        return {
            **self.scheduler.status(),
            "enabled": self.enabled,
            "materialized_state": self.store.status(),
            "network_probe": self._network_status(),
            "npu_fast_refresh": {
                "published": self._fast_revision,
                "last_error": self._fast_error,
                "last_duration_seconds": self._fast_duration_seconds,
            },
        }

    def stop(self, timeout: float = 1.0) -> None:
        """Prevent late network results from mutating state during shutdown."""

        with self._network_lock:
            self._closed = True
            worker = self._network_worker
        with self._fast_lock:
            fast_worker = self._fast_worker
        if fast_worker is not None and fast_worker.is_alive():
            fast_worker.join(timeout=max(0.0, float(timeout)))
        if worker is not None and worker.is_alive():
            worker.join(timeout=max(0.0, float(timeout)))

    def observed_normalized_node_ids(self) -> Optional[set[str]]:
        """Return only nodes whose live values were refreshed by the last plan."""

        if self._last_plan is None or self._last_plan.full_calibration:
            return None
        selected_raw = set(self._last_plan.targets_for(CollectionScope.NODE_METRICS))
        return {
            normalized
            for normalized, raw in self._normalized_to_raw.items()
            if raw in selected_raw
        }

    def observed_npu_normalized_node_ids(self) -> Optional[set[str]]:
        if self.npu_polling is None:
            return None
        return {
            node for node, raw in self._normalized_to_raw.items()
            if raw in self._observed_npu_ids
        }

    def _fresh_npu_samples(
        self, state: Optional[SensedResourceState], started_at: float,
    ) -> dict[str, tuple[float, list[dict[str, Any]]]]:
        samples = {}
        assert self.npu_polling is not None
        if state is None:
            return samples
        for resource in state.resources:
            source = resource.metrics.get("source_data", {}).get("npu_exporter", {})
            fetched = source.get("fetched_at_epoch")
            observed = source.get("observed_at_epoch")
            if not isinstance(fetched, (float, int)) or not isfinite(fetched) or fetched < started_at:
                continue
            if not isinstance(observed, (float, int)) or not isfinite(observed):
                continue
            metrics = source.get("samples", {})
            if not any(metrics.get(name) for name in (
                "npu_chip_info_health_status", "npu_chip_info_hbm_utilization", "npu_chip_info_hbm_used_memory",
            )):
                continue
            observed = min(observed, fetched)
            previous = self.npu_polling.observations.get(resource.id)
            if previous is not None and observed <= previous.observed_at:
                continue
            cards = resource.metrics.get("accelerator", {}).get("devices", [])
            if cards:
                samples[resource.id] = (observed, cards)
        return samples

    def _next_plan(self) -> CollectionPlan:
        if not self.enabled:
            return CollectionPlan(reason="selective_collection_disabled", full_calibration=True)
        return self.scheduler.next_plan(
            self.store.resource_ids(),
            self._normalized_to_raw,
            self.controller.status(),
            self._npu_node_ids,
        )

    def _schedule_network_probe(self, collection_config: Path) -> bool:
        """Start one non-blocking all-node ICMP/TCP batch when it is due."""

        with self._network_lock:
            if self._closed:
                return False
            if self._network_worker is not None and self._network_worker.is_alive():
                return False
            plan = self.scheduler.next_network_plan(self.store.resource_ids())
            if plan is None:
                return False
            baseline = self.store.snapshot()
            self._network_last_started_at = utc_now_iso()
            self._network_last_error = None
            self._network_resource_count = len(plan.resource_ids)
            worker = threading.Thread(
                target=self._run_network_probe,
                args=(Path(collection_config), baseline, plan),
                name="resource-network-probe",
                daemon=True,
            )
            self._network_worker = worker
            worker.start()
            return True

    def _run_network_probe(
        self,
        collection_config: Path,
        baseline: SensedResourceState,
        plan: CollectionPlan,
    ) -> None:
        success = False
        try:
            partial = resource_input_layer.collect_partial(
                collection_config,
                baseline,
                plan,
            )
            with self._network_lock:
                if self._closed:
                    return
            self.store.merge_delta(
                baseline,
                partial,
                (scope.value for scope in plan.scopes),
            )
            success = True
            with self._network_lock:
                self._network_last_completed_at = utc_now_iso()
                self._network_last_error = None
            callback = self._network_refresh_callback
            if callback is not None:
                callback()
        except Exception as exc:
            LOGGER.exception("Asynchronous network probe failed")
            with self._network_lock:
                self._network_last_error = f"{type(exc).__name__}: {exc}"
        finally:
            self.scheduler.mark_network_completed(success=success)

    def _network_status(self) -> dict[str, Any]:
        with self._network_lock:
            return {
                "mode": "asynchronous",
                "running": bool(
                    self._network_worker is not None
                    and self._network_worker.is_alive()
                ),
                "scopes": sorted(
                    scope.value
                    for scope in AdaptiveCollectionScheduler.NETWORK_SCOPES
                ),
                "resource_count": self._network_resource_count,
                "last_started_at": self._network_last_started_at,
                "last_completed_at": self._network_last_completed_at,
                "last_error": self._network_last_error,
            }

    @staticmethod
    def _write_raw(state: Any, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(state.model_dump(exclude_none=True), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
