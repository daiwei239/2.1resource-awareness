from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, Optional, Protocol

from app.services.multi_cluster_config import (
    ClusterRuntimeSettings,
    MultiClusterConfig,
    resolve_cluster_settings,
)
from app.services.snapshot_service import (
    ResourceSnapshotService,
    SnapshotUnavailableError,
)


LOGGER = logging.getLogger(__name__)


class SnapshotService(Protocol):
    def start(self) -> None: ...

    def stop(self) -> None: ...

    def latest(self) -> dict: ...


SnapshotServiceFactory = Callable[[ClusterRuntimeSettings], SnapshotService]


class MultiClusterSnapshotService:
    """Coordinate isolated single-cluster collectors and aggregate snapshots."""

    def __init__(
        self,
        registry_file: Path,
        *,
        service_factory: Optional[SnapshotServiceFactory] = None,
    ) -> None:
        self.registry_file = registry_file.expanduser().resolve()
        self.config = MultiClusterConfig.read(self.registry_file)
        self.settings = resolve_cluster_settings(
            self.config,
            self.registry_file,
        )
        self._service_factory = service_factory or self._build_service
        self._services: Dict[str, SnapshotService] = {
            item.cluster_id: self._service_factory(item)
            for item in self.settings
        }
        self._startup_errors: Dict[str, str] = {}

    @property
    def cluster_ids(self) -> tuple[str, ...]:
        return tuple(self._services)

    def start(self) -> None:
        """Start all collectors independently so one failure cannot block others."""

        for cluster_id, service in self._services.items():
            try:
                service.start()
                self._startup_errors.pop(cluster_id, None)
            except Exception as exc:
                LOGGER.exception(
                    "Failed to start collector for cluster %s",
                    cluster_id,
                )
                self._startup_errors[cluster_id] = self._format_error(exc)

    def stop(self) -> None:
        for cluster_id, service in self._services.items():
            try:
                service.stop()
            except Exception:
                LOGGER.exception(
                    "Failed to stop collector for cluster %s",
                    cluster_id,
                )

    def latest_all(self) -> dict:
        clusters = []
        errors = []
        available_count = 0

        for cluster_id, service in self._services.items():
            startup_error = self._startup_errors.get(cluster_id)
            if startup_error is not None:
                clusters.append(
                    self._unavailable_entry(cluster_id, startup_error)
                )
                errors.append(
                    {"cluster_id": cluster_id, "error": startup_error}
                )
                continue

            try:
                snapshot = service.latest()
                actual_cluster_id = snapshot.get("cluster_id")
                if actual_cluster_id != cluster_id:
                    raise ValueError(
                        "Configured cluster_id "
                        f"{cluster_id!r} does not match collected cluster_id "
                        f"{actual_cluster_id!r}"
                    )
            except Exception as exc:
                error = self._format_error(exc)
                clusters.append(self._unavailable_entry(cluster_id, error))
                errors.append({"cluster_id": cluster_id, "error": error})
                continue

            refresh_error = (
                snapshot.get("refresh_status", {}).get("last_error")
            )
            status = "stale" if refresh_error else "ready"
            entry = {
                "cluster_id": cluster_id,
                "status": status,
                "age_seconds": snapshot.get("age_seconds"),
                "snapshot": snapshot,
            }
            clusters.append(entry)
            available_count += 1
            if refresh_error:
                errors.append(
                    {"cluster_id": cluster_id, "error": refresh_error}
                )

        return {
            "generated_time": self._utc_now(),
            "default_cluster_id": self.config.default_cluster_id,
            "cluster_count": len(self._services),
            "available_cluster_count": available_count,
            "clusters": clusters,
            "errors": errors,
        }

    def latest_for(self, cluster_id: str) -> dict:
        service = self._services.get(cluster_id)
        if service is None:
            raise KeyError(f"Unknown cluster_id: {cluster_id}")
        startup_error = self._startup_errors.get(cluster_id)
        if startup_error is not None:
            raise SnapshotUnavailableError(startup_error)
        snapshot = service.latest()
        actual_cluster_id = snapshot.get("cluster_id")
        if actual_cluster_id != cluster_id:
            raise SnapshotUnavailableError(
                "Configured cluster_id "
                f"{cluster_id!r} does not match collected cluster_id "
                f"{actual_cluster_id!r}"
            )
        return snapshot

    def default_latest(self) -> dict:
        cluster_id = self.config.default_cluster_id
        if cluster_id is None:
            cluster_id = next(iter(self._services))
        return self.latest_for(cluster_id)

    @staticmethod
    def _build_service(settings: ClusterRuntimeSettings) -> SnapshotService:
        return ResourceSnapshotService(
            collection_config=settings.collection_config,
            output_dir=settings.output_dir,
            history_file=settings.history_file,
            raw_output=settings.raw_output,
            adaptive_state_file=settings.adaptive_state_file,
            refresh_interval_seconds=settings.refresh_interval_seconds,
        )

    @staticmethod
    def _unavailable_entry(cluster_id: str, error: str) -> dict:
        return {
            "cluster_id": cluster_id,
            "status": "unavailable",
            "age_seconds": None,
            "snapshot": None,
            "error": error,
        }

    @staticmethod
    def _format_error(exc: Exception) -> str:
        return f"{type(exc).__name__}: {exc}"

    @staticmethod
    def _utc_now() -> str:
        return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
