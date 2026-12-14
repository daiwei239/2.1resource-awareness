from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Any, Dict, List, Literal, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.schemas.resource_schema import ClusterType


class InputConfigModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class KubernetesInterfaceConfig(InputConfigModel):
    type: Literal["kubernetes"]
    kubeconfig_path: Optional[Path] = None
    context: Optional[str] = None
    required: bool = True
    included_node_names: List[str] = Field(default_factory=list)
    excluded_namespaces: List[str] = Field(
        default_factory=lambda: ["kube-system", "monitoring", "loki"]
    )
    volcano_group: str = "scheduling.volcano.sh"
    volcano_version: str = "v1beta1"


class NodeExporterInterfaceConfig(InputConfigModel):
    type: Literal["node_exporter"]
    scheme: Literal["http", "https"] = "http"
    port: int = 9100
    path: str = "/metrics"
    timeout_seconds: float = 5.0
    verify_tls: bool = True
    required: bool = False
    max_workers: int = Field(default=4, ge=1, le=32)
    node_addresses: Dict[str, str] = Field(default_factory=dict)
    filesystem_mountpoints: List[str] = Field(default_factory=lambda: ["/kube", "/data", "/"])
    network_interfaces: Dict[str, List[str]] = Field(default_factory=dict)
    default_network_interfaces: List[str] = Field(default_factory=list)
    network_bandwidth_mode: Literal["sum", "max"] = "sum"
    # Deprecated compatibility setting. Disk rates now use consecutive completed
    # collection snapshots, so the collector no longer sleeps for this interval.
    rate_sample_interval_seconds: float = Field(default=30.0, gt=0)
    disk_device_patterns: Dict[str, List[str]] = Field(default_factory=dict)
    default_disk_device_patterns: List[str] = Field(
        default_factory=lambda: [r"^nvme[0-9]+n[0-9]+$"]
    )


class NpuExporterInterfaceConfig(InputConfigModel):
    type: Literal["npu_exporter"]
    scheme: Literal["http", "https"] = "http"
    port: int = 8082
    path: str = "/metrics"
    timeout_seconds: float = 5.0
    verify_tls: bool = True
    required: bool = False
    max_workers: int = Field(default=4, ge=1, le=32)
    node_addresses: Dict[str, str] = Field(default_factory=dict)
    hbm_value_unit: Literal["auto", "bytes", "mib", "gib"] = "auto"


class IcmpInterfaceConfig(InputConfigModel):
    type: Literal["icmp"]
    count: int = Field(default=10, ge=1)
    interval_seconds: float = Field(default=0.2, ge=0)
    timeout_seconds: float = Field(default=1.0, gt=0)
    privileged: bool = False
    required: bool = False
    max_workers: int = Field(default=4, ge=1, le=32)
    node_addresses: Dict[str, str] = Field(default_factory=dict)


class NodeExporterPodInterfaceConfig(InputConfigModel):
    """Read host files through the node-exporter Pod scheduled on each node."""

    type: Literal["node_exporter_pod"]
    namespace: str = "monitoring"
    pod_name_prefix: str = "node-exporter-"
    label_selector: Optional[str] = None
    container_name: Optional[str] = None
    rootfs_path: str = "/rootfs"
    sysfs_path: str = "/host/sys"
    timeout_seconds: float = Field(default=10.0, gt=0)
    required: bool = False
    max_workers: int = Field(default=4, ge=1, le=32)
    tcp_latency_enabled: bool = False
    tcp_latency_port: int = Field(default=9100, ge=1, le=65535)
    tcp_latency_sample_count: int = Field(default=1, ge=1)
    tcp_latency_batch_count: int = Field(default=2, ge=1)
    tcp_latency_connect_timeout_seconds: int = Field(default=1, ge=1)
    tcp_latency_exec_timeout_seconds: float = Field(default=60.0, gt=0)
    tcp_latency_node_addresses: Dict[str, str] = Field(default_factory=dict)
    disk_device_patterns: List[str] = Field(
        default_factory=lambda: [
            r"^sd[a-z]+$",
            r"^vd[a-z]+$",
            r"^xvd[a-z]+$",
            r"^nvme[0-9]+n[0-9]+$",
        ]
    )


class AscendDevicePluginPodInterfaceConfig(InputConfigModel):
    """Read privileged SMBIOS/DMI data through Ascend device-plugin Pods."""

    type: Literal["ascend_device_plugin_pod"]
    namespace: str = "mindx-dl"
    pod_name_prefix: str = "ascend-device-plugin-daemonset-"
    label_selector: Optional[str] = None
    container_name: Optional[str] = None
    dmi_table_path: str = "/sys/firmware/dmi/tables/DMI"
    timeout_seconds: float = Field(default=10.0, gt=0)
    required: bool = False
    max_workers: int = Field(default=4, ge=1, le=32)
    cpu_model_patterns: Dict[str, str] = Field(
        default_factory=lambda: {r"7286Z": "Kunpeng 920 7286Z"}
    )


class LinkCostScoringConfig(InputConfigModel):
    """Normalize link latency and bandwidth into a 0-100 scheduling cost."""

    enabled: bool = True
    latency_upper_ms: float = Field(default=5.0, gt=0)
    reference_bandwidth_gbps: float = Field(default=100.0, gt=0)
    latency_weight: float = Field(default=0.7, ge=0, le=1)
    bandwidth_weight: float = Field(default=0.3, ge=0, le=1)

    @model_validator(mode="after")
    def require_normalized_weights(self) -> "LinkCostScoringConfig":
        if abs(self.latency_weight + self.bandwidth_weight - 1.0) > 1e-9:
            raise ValueError("link cost latency_weight + bandwidth_weight must equal 1")
        return self


class AdaptiveSensingConfig(InputConfigModel):
    """Training-free online sensing and adaptive refresh parameters."""

    enabled: bool = True
    min_interval_seconds: float = Field(default=1.0, gt=0)
    base_interval_seconds: float = Field(default=5.0, gt=0)
    max_interval_seconds: float = Field(default=30.0, gt=0)
    process_noise: float = Field(default=0.05, gt=0)
    measurement_noise: float = Field(default=1.0, gt=0)
    relative_noise_floor: float = Field(default=0.05, ge=0, le=1)
    change_hazard: float = Field(default=0.02, gt=0, lt=1)
    change_threshold: float = Field(default=0.8, gt=0, lt=1)
    min_changed_signals_per_node: int = Field(default=2, ge=1)
    graph_propagation_factor: float = Field(default=0.5, ge=0, le=1)
    kubernetes_watch_enabled: bool = True
    event_debounce_seconds: float = Field(default=2.0, ge=0)
    selective_collection_enabled: bool = True
    top_node_fraction: float = Field(default=0.35, gt=0, le=1)
    npu_risk_polling_enabled: bool = True
    npu_fault_watch_enabled: bool = True
    npu_fault_event_namespace: str = Field(default="mindx-dl", min_length=1)
    npu_min_poll_interval_seconds: float = Field(default=2.0, gt=0)
    npu_max_poll_interval_seconds: float = Field(default=5.0, gt=0)
    npu_hbm_high_watermark: float = Field(default=0.85, gt=0, le=1)
    full_calibration_interval_seconds: float = Field(default=300.0, gt=0)
    static_refresh_interval_seconds: float = Field(default=3600.0, gt=0)
    network_probe_interval_seconds: float = Field(default=30.0, gt=0)

    @model_validator(mode="after")
    def require_ordered_intervals(self) -> "AdaptiveSensingConfig":
        if self.npu_min_poll_interval_seconds > self.npu_max_poll_interval_seconds:
            raise ValueError("NPU minimum poll interval must not exceed its maximum")
        if not (
            self.min_interval_seconds
            <= self.base_interval_seconds
            <= self.max_interval_seconds
        ):
            raise ValueError(
                "adaptive sensing intervals must satisfy min <= base <= max"
            )
        return self


class ManagedResourcePoolConfig(InputConfigModel):
    """Identify long-lived scheduler Pods which own a secondary resource pool."""

    enabled: bool = False
    namespace: Optional[str] = None
    pod_label_selector: Optional[str] = None
    included_node_names: List[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def require_pool_identity(self) -> "ManagedResourcePoolConfig":
        if self.enabled and not (self.namespace or self.pod_label_selector):
            raise ValueError(
                "managed_resource_pool requires namespace or pod_label_selector when enabled"
            )
        return self


InterfaceConfig = Annotated[
    Union[
        KubernetesInterfaceConfig,
        NodeExporterInterfaceConfig,
        NpuExporterInterfaceConfig,
        IcmpInterfaceConfig,
        NodeExporterPodInterfaceConfig,
        AscendDevicePluginPodInterfaceConfig,
    ],
    Field(discriminator="type"),
]


class ResourceCollectionConfig(InputConfigModel):
    cluster_id: Optional[str] = None
    cluster_type: ClusterType = ClusterType.AI
    region: Optional[str] = "example-region"
    trace_id: Optional[str] = None
    npu_link_status_mapping: Dict[str, str] = Field(default_factory=dict)
    link_cost_scoring: LinkCostScoringConfig = Field(
        default_factory=LinkCostScoringConfig
    )
    adaptive_sensing: AdaptiveSensingConfig = Field(
        default_factory=AdaptiveSensingConfig
    )
    managed_resource_pool: ManagedResourcePoolConfig = Field(
        default_factory=ManagedResourcePoolConfig
    )
    profile_defaults: Dict[str, Any] = Field(default_factory=dict)
    node_profile_overrides: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    interfaces: List[InterfaceConfig]

    @model_validator(mode="after")
    def require_one_kubernetes_interface(self) -> "ResourceCollectionConfig":
        count = sum(interface.type == "kubernetes" for interface in self.interfaces)
        if count != 1:
            raise ValueError("interfaces must contain exactly one kubernetes interface")
        return self

    @classmethod
    def read(cls, path: Path) -> "ResourceCollectionConfig":
        payload = json.loads(path.read_text(encoding="utf-8-sig"))
        return cls.model_validate(payload)
