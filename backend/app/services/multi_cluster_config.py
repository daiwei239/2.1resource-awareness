from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator


class MultiClusterConfigModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ClusterInstanceConfig(MultiClusterConfigModel):
    """Configuration for one independently collected Kubernetes cluster."""

    cluster_id: str = Field(min_length=1)
    collection_config: Path
    enabled: bool = True
    output_dir: Optional[Path] = None
    history_file: Optional[Path] = None
    raw_output: Optional[Path] = None
    adaptive_state_file: Optional[Path] = None
    refresh_interval_seconds: Optional[float] = Field(default=None, ge=0)


class MultiClusterConfig(MultiClusterConfigModel):
    """Registry describing the single-cluster collectors to coordinate."""

    default_cluster_id: Optional[str] = None
    refresh_interval_seconds: float = Field(default=5.0, ge=0)
    clusters: List[ClusterInstanceConfig] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_cluster_registry(self) -> "MultiClusterConfig":
        cluster_ids = [item.cluster_id for item in self.clusters]
        if len(cluster_ids) != len(set(cluster_ids)):
            raise ValueError("cluster_id values must be unique")

        enabled_ids = {
            item.cluster_id for item in self.clusters if item.enabled
        }
        if not enabled_ids:
            raise ValueError("at least one cluster must be enabled")
        if (
            self.default_cluster_id is not None
            and self.default_cluster_id not in enabled_ids
        ):
            raise ValueError("default_cluster_id must identify an enabled cluster")
        return self

    @classmethod
    def read(cls, path: Path) -> "MultiClusterConfig":
        payload = json.loads(path.read_text(encoding="utf-8"))
        return cls.model_validate(payload)


@dataclass(frozen=True)
class ClusterRuntimeSettings:
    cluster_id: str
    collection_config: Path
    output_dir: Path
    history_file: Path
    raw_output: Path
    adaptive_state_file: Path
    refresh_interval_seconds: float


def resolve_cluster_settings(
    registry: MultiClusterConfig,
    registry_file: Path,
) -> List[ClusterRuntimeSettings]:
    """Resolve relative paths beside the registry and isolate runtime files."""

    base_dir = registry_file.expanduser().resolve().parent
    settings: List[ClusterRuntimeSettings] = []
    for item in registry.clusters:
        if not item.enabled:
            continue

        cluster_root = Path("clusters") / item.cluster_id
        output_dir = item.output_dir or Path("outputs") / cluster_root
        history_file = (
            item.history_file
            or Path("runtime") / cluster_root / "process-history.json"
        )
        raw_output = (
            item.raw_output
            or output_dir / "SensedResourceState.json"
        )
        adaptive_state_file = (
            item.adaptive_state_file
            or Path("runtime") / cluster_root / "adaptive-sensing-state.json"
        )

        resolved = ClusterRuntimeSettings(
            cluster_id=item.cluster_id,
            collection_config=_resolve_path(base_dir, item.collection_config),
            output_dir=_resolve_path(base_dir, output_dir),
            history_file=_resolve_path(base_dir, history_file),
            raw_output=_resolve_path(base_dir, raw_output),
            adaptive_state_file=_resolve_path(base_dir, adaptive_state_file),
            refresh_interval_seconds=(
                item.refresh_interval_seconds
                if item.refresh_interval_seconds is not None
                else registry.refresh_interval_seconds
            ),
        )
        if not resolved.collection_config.is_file():
            raise FileNotFoundError(
                "Collection config for cluster "
                f"{item.cluster_id} does not exist: "
                f"{resolved.collection_config}"
            )
        settings.append(resolved)
    return settings


def _resolve_path(base_dir: Path, value: Path) -> Path:
    expanded = value.expanduser()
    if expanded.is_absolute():
        return expanded.resolve()
    return (base_dir / expanded).resolve()
