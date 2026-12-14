from __future__ import annotations

import copy
import json
import logging
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, Mapping, Optional

from app.services.adaptive_sensing import AdaptiveSensingController
from app.services.kubernetes_event_trigger import KubernetesEventTrigger
from app.services.selective_pipeline import SelectiveResourcePipeline, SupersededCollection


LOGGER = logging.getLogger(__name__)

OutputPayloads = Dict[str, dict]
PipelineRunner = Callable[..., OutputPayloads]


class SnapshotUnavailableError(RuntimeError):
    """Raised when no complete resource snapshot is available yet."""


class ResourceSnapshotService:
    """Maintain one atomically replaceable, complete resource snapshot."""

    OUTPUT_NAMES = (
        "ResourceProfile",
        "ResourceState",
        "ResourceTopology",
    )

    def __init__(
        self,
        *,
        collection_config: Path,
        output_dir: Path,
        history_file: Path,
        raw_output: Optional[Path] = None,
        refresh_interval_seconds: float = 5.0,
        adaptive_state_file: Optional[Path] = None,
        adaptive_controller: Optional[AdaptiveSensingController] = None,
        event_trigger: Optional[KubernetesEventTrigger] = None,
        runner: Optional[PipelineRunner] = None,
        monotonic_clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if refresh_interval_seconds < 0:
            raise ValueError("refresh_interval_seconds cannot be negative")

        self.collection_config = collection_config
        self.output_dir = output_dir
        self.history_file = history_file
        self.raw_output = raw_output
        self.refresh_interval_seconds = refresh_interval_seconds
        self._runner = runner
        self._monotonic_clock = monotonic_clock
        self._selective_pipeline: Optional[SelectiveResourcePipeline] = None
        self._adaptive_controller = adaptive_controller or (
            AdaptiveSensingController.from_collection_config(
                collection_config,
                state_file=adaptive_state_file,
                fallback_interval_seconds=max(refresh_interval_seconds, 0.001),
            )
        )
        self._wake_event = threading.Event()
        self._event_trigger = event_trigger or KubernetesEventTrigger(
            collection_config,
            self.request_refresh,
            enabled=(
                self._adaptive_controller.config.enabled
                and self._adaptive_controller.config.kubernetes_watch_enabled
            ),
            debounce_seconds=(
                self._adaptive_controller.config.event_debounce_seconds
            ),
            npu_fault_namespace=(
                self._adaptive_controller.config.npu_fault_event_namespace
                if runner is None and self._adaptive_controller.config.npu_fault_watch_enabled
                else None
            ),
        )

        self._snapshot: Optional[dict] = None
        self._last_error: Optional[str] = None
        self._collecting = False
        self._current_refresh_started_at: Optional[str] = None
        self._last_refresh_started_at: Optional[str] = None
        self._last_refresh_completed_at: Optional[str] = None
        self._last_refresh_duration_seconds: Optional[float] = None
        self._last_refresh_successful: Optional[bool] = None
        self._refresh_sequence = 0
        self._state_lock = threading.RLock()
        self._refresh_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._worker: Optional[threading.Thread] = None

    def start(self) -> None:
        """Load the latest disk snapshot and start continuous collection."""

        self.load_latest_from_disk()
        if self._worker is not None and self._worker.is_alive():
            return

        self._stop_event.clear()
        self._worker = threading.Thread(
            target=self._refresh_loop,
            name="resource-snapshot-refresh",
            daemon=True,
        )
        self._worker.start()
        self._event_trigger.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._wake_event.set()
        self._event_trigger.stop()
        pipeline = self._selective_pipeline
        if pipeline is not None:
            pipeline.stop()
        if self._worker is not None:
            self._worker.join(timeout=5.0)
        if (
            self._selective_pipeline is not None
            and self._selective_pipeline is not pipeline
        ):
            self._selective_pipeline.stop()

    def latest(self) -> dict:
        """Return a copy of the latest complete snapshot."""

        with self._state_lock:
            if self._snapshot is None:
                detail = "No complete resource snapshot is available yet"
                if self._last_error:
                    detail = f"{detail}: {self._last_error}"
                raise SnapshotUnavailableError(detail)
            snapshot = copy.deepcopy(self._snapshot)
            snapshot["refresh_status"] = {
                "collecting": self._collecting,
                "last_error": self._last_error,
                "current_refresh_started_at": self._current_refresh_started_at,
                "last_refresh_started_at": self._last_refresh_started_at,
                "last_refresh_completed_at": self._last_refresh_completed_at,
                "last_refresh_duration_seconds": self._last_refresh_duration_seconds,
                "last_refresh_successful": self._last_refresh_successful,
                "refresh_sequence": self._refresh_sequence,
                "kubernetes_watch": self._event_trigger.status(),
            }
            if self._selective_pipeline is not None:
                snapshot["refresh_status"]["collection_plan"] = (
                    self._selective_pipeline.status()
                )
            snapshot["adaptive_sensing"] = self._adaptive_controller.status()

        snapshot["age_seconds"] = self._age_seconds(snapshot["snapshot_time"])
        return snapshot

    def refresh(self) -> bool:
        """Run one live collection and publish it only after full validation."""

        if not self._refresh_lock.acquire(blocking=False):
            return False

        refresh_started_monotonic = self._monotonic_clock()
        refresh_started_at = self._utc_now()
        refresh_successful = False
        with self._state_lock:
            self._collecting = True
            self._current_refresh_started_at = refresh_started_at
        try:
            runner = self._runner or self._default_runner()
            outputs = runner(
                collection_config=self.collection_config,
                output_dir=self.output_dir,
                history_file=self.history_file,
                raw_output=self.raw_output,
            )
            if self._runner is not None:
                self._publish(outputs, None, None)
            refresh_successful = True
            return True
        except SupersededCollection:
            self._wake_event.set()
            return False
        except Exception as exc:
            LOGGER.exception("Resource snapshot refresh failed")
            with self._state_lock:
                self._last_error = f"{type(exc).__name__}: {exc}"
            return False
        finally:
            refresh_duration = max(
                0.0,
                self._monotonic_clock() - refresh_started_monotonic,
            )
            with self._state_lock:
                self._collecting = False
                self._current_refresh_started_at = None
                self._last_refresh_started_at = refresh_started_at
                self._last_refresh_completed_at = self._utc_now()
                self._last_refresh_duration_seconds = round(refresh_duration, 6)
                self._last_refresh_successful = refresh_successful
                self._refresh_sequence += 1
            self._refresh_lock.release()

    def request_refresh(self, event: Optional[Mapping[str, object]] = None) -> None:
        """Wake the background loop; repeated event requests are coalesced."""

        if event is not None and self._selective_pipeline is not None:
            if event.get("resource") == "NpuFault":
                if self._selective_pipeline.enqueue_npu_fault(
                    str(event.get("node_name") or ""), self.history_file
                ):
                    return
            else:
                self._selective_pipeline.notify_event(event)
        self._wake_event.set()

    def _publish(
        self,
        outputs: Mapping[str, dict],
        observed_node_ids: Optional[set[str]],
        observed_npu_node_ids: Optional[set[str]],
    ) -> None:
        snapshot = self._build_snapshot(outputs)
        with self._state_lock:
            self._snapshot = snapshot
            self._last_error = None
        try:
            self._adaptive_controller.observe(
                snapshot, observed_node_ids, observed_npu_node_ids=observed_npu_node_ids
            )
        except OSError:
            LOGGER.exception("Could not update adaptive state after snapshot publication")

    def load_latest_from_disk(self) -> bool:
        """Use the newest complete batch as an immediate startup snapshot."""

        if not self.output_dir.exists():
            return False

        batch_dirs = sorted(
            (
                path
                for path in self.output_dir.iterdir()
                if path.is_dir() and path.name.startswith("RS-")
            ),
            key=lambda path: path.name,
            reverse=True,
        )
        for batch_dir in batch_dirs:
            try:
                outputs = {
                    name: self._read_single_json(batch_dir, f"{name}-*.json")
                    for name in self.OUTPUT_NAMES
                }
                snapshot = self._build_snapshot(outputs)
            except (OSError, ValueError, json.JSONDecodeError):
                LOGGER.warning(
                    "Skipping incomplete resource batch %s",
                    batch_dir,
                    exc_info=True,
                )
                continue

            with self._state_lock:
                self._snapshot = snapshot
                self._last_error = None
            return True
        return False

    def _refresh_loop(self) -> None:
        while not self._stop_event.is_set():
            self._wake_event.clear()
            cycle_started_at = self._monotonic_clock()
            self.refresh()
            elapsed_seconds = max(
                0.0,
                self._monotonic_clock() - cycle_started_at,
            )
            target_interval = self._adaptive_controller.next_interval_seconds
            remaining_seconds = max(0.0, target_interval - elapsed_seconds)
            self._wake_event.wait(remaining_seconds)
            if self._stop_event.is_set():
                break

    def _default_runner(self) -> PipelineRunner:
        if self._selective_pipeline is None:
            self._selective_pipeline = SelectiveResourcePipeline(
                self.collection_config,
                self._adaptive_controller,
                network_refresh_callback=self.request_refresh,
                publish_callback=self._publish,
            )
        return self._selective_pipeline.run

    @staticmethod
    def _read_single_json(directory: Path, pattern: str) -> dict:
        paths = list(directory.glob(pattern))
        if len(paths) != 1:
            raise ValueError(
                f"Expected one {pattern} in {directory}, found {len(paths)}"
            )
        return json.loads(paths[0].read_text(encoding="utf-8"))

    @classmethod
    def _build_snapshot(cls, outputs: Mapping[str, dict]) -> dict:
        missing = [name for name in cls.OUTPUT_NAMES if name not in outputs]
        if missing:
            raise ValueError("Missing resource outputs: " + ", ".join(missing))

        profile = outputs["ResourceProfile"]
        state = outputs["ResourceState"]
        topology = outputs["ResourceTopology"]
        envelopes = (profile, state, topology)

        trace_ids = {item.get("trace_id") for item in envelopes}
        cluster_ids = {
            item.get("payload", {}).get("cluster_id") for item in envelopes
        }
        profile_versions = {
            item.get("payload", {}).get("profile_version") for item in envelopes
        }
        if None in trace_ids or len(trace_ids) != 1:
            raise ValueError("Resource outputs do not share one trace_id")
        if None in cluster_ids or len(cluster_ids) != 1:
            raise ValueError("Resource outputs do not share one cluster_id")
        if None in profile_versions or len(profile_versions) != 1:
            raise ValueError("Resource outputs do not share one profile_version")

        state_payload = state.get("payload", {})
        snapshot_id = state_payload.get("snapshot_id")
        snapshot_time = state_payload.get("snapshot_time")
        if not snapshot_id or not snapshot_time:
            raise ValueError("ResourceState lacks snapshot_id or snapshot_time")

        return {
            "snapshot_id": snapshot_id,
            "snapshot_time": snapshot_time,
            "trace_id": next(iter(trace_ids)),
            "cluster_id": next(iter(cluster_ids)),
            "profile_version": next(iter(profile_versions)),
            "resource_profile": profile,
            "resource_state": state,
            "resource_topology": topology,
        }

    @staticmethod
    def _age_seconds(snapshot_time: str) -> float:
        try:
            parsed = datetime.fromisoformat(snapshot_time.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return round(
                max(0.0, (datetime.now(timezone.utc) - parsed).total_seconds()),
                3,
            )
        except (TypeError, ValueError):
            return 0.0

    @staticmethod
    def _utc_now() -> str:
        return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
