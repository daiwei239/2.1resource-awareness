from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator


DEFAULT_SCHEMA_VERSION = "1.0"
RESOURCE_DESCRIPTION_MODULE = "Module-2.1-ResourceDescription"


class ClusterType(str, Enum):
    HPC = "HPC"
    AI = "AI"
    HYBRID = "Hybrid"
    EDGE = "Edge"


class NodeRole(str, Enum):
    CONTROL = "control"
    COMPUTE = "compute"
    STORAGE = "storage"
    LOGIN = "login"
    MIXED = "mixed"


class NodeStatus(str, Enum):
    READY = "Ready"
    BUSY = "Busy"
    DRAINING = "Draining"
    OFFLINE = "Offline"
    FAULT = "Fault"


class AcceleratorType(str, Enum):
    NPU = "NPU"
    GPU = "GPU"
    NONE = "None"


class MaintenanceState(str, Enum):
    NORMAL = "Normal"
    DRAINING = "Draining"
    MAINTENANCE = "Maintenance"
    FAULT = "Fault"


def validate_cluster_type_attributes(attributes: Dict[str, Any]) -> Dict[str, Any]:
    cluster_type = attributes.get("cluster_type")
    if cluster_type is None:
        return attributes

    try:
        ClusterType(cluster_type)
    except ValueError as exc:
        allowed = ", ".join(cluster.value for cluster in ClusterType)
        raise ValueError(f"cluster_type must be one of: {allowed}") from exc

    return attributes


def validate_node_role_attributes(attributes: Dict[str, Any]) -> Dict[str, Any]:
    node_role = attributes.get("node_role")
    if node_role is None:
        return attributes

    try:
        NodeRole(node_role)
    except ValueError as exc:
        allowed = ", ".join(role.value for role in NodeRole)
        raise ValueError(f"node_role must be one of: {allowed}") from exc

    return attributes


def validate_node_status_metrics(metrics: Dict[str, Any]) -> Dict[str, Any]:
    node_status = metrics.get("node_status")
    if node_status is None:
        return metrics

    try:
        NodeStatus(node_status)
    except ValueError as exc:
        allowed = ", ".join(status.value for status in NodeStatus)
        raise ValueError(f"node_status must be one of: {allowed}") from exc

    return metrics


def validate_maintenance_state_metrics(metrics: Dict[str, Any]) -> Dict[str, Any]:
    reliability_state = metrics.get("reliability_state")
    if not isinstance(reliability_state, dict):
        return metrics

    maintenance_state = reliability_state.get("maintenance_state")
    if maintenance_state is None:
        return metrics

    try:
        MaintenanceState(maintenance_state)
    except ValueError as exc:
        allowed = ", ".join(state.value for state in MaintenanceState)
        raise ValueError(f"maintenance_state must be one of: {allowed}") from exc

    return metrics


def validate_accelerator_attributes(attributes: Dict[str, Any]) -> Dict[str, Any]:
    accelerator = attributes.get("accelerator")
    if not isinstance(accelerator, dict):
        return attributes

    accelerator_type = accelerator.get("accelerator_type")
    if accelerator_type is None:
        return attributes

    try:
        AcceleratorType(accelerator_type)
    except ValueError as exc:
        allowed = ", ".join(accelerator_type.value for accelerator_type in AcceleratorType)
        raise ValueError(f"accelerator_type must be one of: {allowed}") from exc

    return attributes


class RawResourceRecord(BaseModel):
    id: str
    type: str
    metrics: Dict[str, Any] = Field(default_factory=dict)
    attributes: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("attributes")
    @classmethod
    def validate_cluster_type(cls, attributes: Dict[str, Any]) -> Dict[str, Any]:
        attributes = validate_cluster_type_attributes(attributes)
        attributes = validate_node_role_attributes(attributes)
        return validate_accelerator_attributes(attributes)

    @field_validator("metrics")
    @classmethod
    def validate_node_status(cls, metrics: Dict[str, Any]) -> Dict[str, Any]:
        metrics = validate_node_status_metrics(metrics)
        return validate_maintenance_state_metrics(metrics)


class RawTopologyEdge(BaseModel):
    edge_id: str
    source: str
    target: str
    relation_type: str
    bandwidth_gbps: Optional[float] = None
    latency_ms: Optional[float] = None
    weight: Optional[float] = None


class ResourceStateInput(BaseModel):
    source: str = "unknown"
    timestamp: Optional[str] = None
    trace_id: Optional[str] = None
    resources: List[RawResourceRecord] = Field(default_factory=list)
    edges: List[RawTopologyEdge] = Field(default_factory=list)


class SensedResourceState(BaseModel):
    source: str
    timestamp: str
    trace_id: str
    resources: List[RawResourceRecord]
    edges: List[RawTopologyEdge]


class ProcessedResourceRecord(BaseModel):
    id: str
    type: str
    attributes: Dict[str, Any]
    metrics: Dict[str, Any]
    normalized_metrics: Dict[str, float]


class ProcessedResourceState(BaseModel):
    source: str
    timestamp: str
    processed_at: str
    trace_id: str
    resources: List[ProcessedResourceRecord]
    edges: List[RawTopologyEdge]


class MessageEnvelope(BaseModel):
    schema_version: str = DEFAULT_SCHEMA_VERSION
    message_id: str
    message_type: str
    source_module: str
    target_module: List[str]
    timestamp: str
    trace_id: str
    payload: Dict[str, Any]


class FlexibleResourceModel(BaseModel):
    model_config = ConfigDict(extra="allow")


class CpuProfile(FlexibleResourceModel):
    cpu_arch: str
    cpu_model: str
    cpu_total_cores: int
    cpu_frequency_ghz: Optional[float] = None
    numa_topology: Optional[Dict[str, Any]] = None


class AcceleratorProfile(FlexibleResourceModel):
    accelerator_type: str
    accelerator_vendor: Optional[str] = None
    accelerator_model: Optional[str] = None
    accelerator_total_count: Optional[int] = None
    accelerator_memory_total_gb: Optional[float] = None
    device_ids: Optional[List[str]] = None
    physical_card_total_count: Optional[int] = None
    allocation_units_per_physical_card: Optional[int] = None


class MemoryProfile(FlexibleResourceModel):
    memory_total_gb: float
    memory_bandwidth_gbps: Optional[float] = None


class StorageProfile(FlexibleResourceModel):
    local_storage_total_gb: Optional[float] = None
    shared_storage_access: bool
    physical_disks: Optional[List[Dict[str, Any]]] = None


class NetworkCapability(FlexibleResourceModel):
    network_bandwidth_gbps: float
    interconnect_type: Optional[str] = None
    rdma_devices: Optional[List[Dict[str, Any]]] = None
    rdma_device_count: Optional[int] = None
    rdma_active_port_count: Optional[int] = None
    rdma_total_bandwidth_gbps: Optional[float] = None


class SoftwareProfile(FlexibleResourceModel):
    os_version: str
    driver_version: Optional[str] = None
    runtime_stack: List[str]
    ai_frameworks: Optional[List[str]] = None
    hpc_libraries: Optional[List[str]] = None
    operator_library: Optional[List[str]] = None
    ascend_hal_version: Optional[str] = None
    driver_inner_version: Optional[str] = None
    cann_version: Optional[str] = None


class ResourceProfileNode(FlexibleResourceModel):
    node_id: str
    node_role: str
    cpu: CpuProfile
    accelerator: AcceleratorProfile
    memory: MemoryProfile
    storage: StorageProfile
    network_capability: NetworkCapability
    software: SoftwareProfile


class ResourceProfilePayload(FlexibleResourceModel):
    cluster_id: str
    profile_id: str
    profile_version: str
    cluster_type: str
    region: Optional[str] = None
    generated_time: Optional[str] = None
    nodes: List[ResourceProfileNode]


class CpuState(FlexibleResourceModel):
    cpu_available_cores: float
    cpu_utilization: float
    cpu_allocatable_cores: Optional[float] = None
    cpu_requested_cores: Optional[float] = None
    cpu_schedulable_available_cores: Optional[float] = None
    cpu_kubernetes_utilization: Optional[float] = None
    cpu_runtime_utilization: Optional[float] = None
    cpu_runtime_sample_interval_seconds: Optional[float] = None
    cpu_runtime_observed_at: Optional[str] = None


class AcceleratorWorkloadState(FlexibleResourceModel):
    namespace: str
    pod_name: str
    container_name: str
    container_id: Optional[str] = None
    source_device_id: Optional[str] = None
    memory_total_gb: Optional[float] = None
    memory_used_gb: Optional[float] = None
    memory_free_gb: Optional[float] = None
    memory_utilization: Optional[float] = None
    npu_utilization: Optional[float] = None


class HccsLinkState(FlexibleResourceModel):
    port_id: int
    rx_raw: Optional[float] = None
    tx_raw: Optional[float] = None
    rx_gbps: Optional[float] = None
    tx_gbps: Optional[float] = None
    rx_counter_delta: Optional[float] = None
    tx_counter_delta: Optional[float] = None
    crc_error_delta: Optional[float] = None
    rx_counter_per_second: Optional[float] = None
    tx_counter_per_second: Optional[float] = None
    crc_errors_per_second: Optional[float] = None


class AcceleratorProcessState(FlexibleResourceModel):
    process_id: Optional[str] = None
    namespace: Optional[str] = None
    pod_name: Optional[str] = None
    container_name: Optional[str] = None
    container_id: Optional[str] = None


class AcceleratorDeviceState(FlexibleResourceModel):
    device_id: str
    source_device_id: Optional[str] = None
    physical_id: Optional[str] = None
    physical_card_id: Optional[str] = None
    die_index_on_card: Optional[int] = None
    pcie_bus_info: Optional[str] = None
    vdie_id: Optional[str] = None
    model: Optional[str] = None
    utilization: Optional[float] = None
    overall_utilization: Optional[float] = None
    aicore_utilization: Optional[float] = None
    temperature: Optional[float] = None
    hbm_temperature: Optional[float] = None
    power_w: Optional[float] = None
    memory_total_gb: Optional[float] = None
    memory_used_gb: Optional[float] = None
    memory_free_gb: Optional[float] = None
    memory_utilization: Optional[float] = None
    hbm_bandwidth_utilization: Optional[float] = None
    aicore_current_frequency_mhz: Optional[float] = None
    vector_utilization: Optional[float] = None
    process_count: Optional[int] = None
    processes: Optional[List[AcceleratorProcessState]] = None
    voltage_raw: Optional[float] = None
    optical_state_code: Optional[float] = None
    link_up_count_raw: Optional[float] = None
    bandwidth_rx_raw: Optional[float] = None
    bandwidth_tx_raw: Optional[float] = None
    hccs_total_rx_raw: Optional[float] = None
    hccs_total_tx_raw: Optional[float] = None
    hccs_profiling_time_raw: Optional[float] = None
    hccs_total_rx_gbps: Optional[float] = None
    hccs_total_tx_gbps: Optional[float] = None
    hccs_profiling_time_ms: Optional[float] = None
    hccs_links: Optional[List[HccsLinkState]] = None
    health_status: Optional[str] = None
    network_status: Optional[str] = None
    link_status: Optional[str] = None
    link_status_code: Optional[float] = None
    ecc_warning_delta: Optional[float] = None
    ecc_critical_delta: Optional[float] = None
    crc_error_delta: Optional[float] = None
    roce_rx_packets_delta: Optional[float] = None
    roce_tx_packets_delta: Optional[float] = None
    roce_rx_packets_per_second: Optional[float] = None
    roce_tx_packets_per_second: Optional[float] = None
    roce_rx_error_delta: Optional[float] = None
    roce_tx_error_delta: Optional[float] = None
    roce_retry_delta: Optional[float] = None
    roce_out_of_order_delta: Optional[float] = None
    roce_qp_error_delta: Optional[float] = None
    roce_unexpected_ack_delta: Optional[float] = None
    roce_verification_error_delta: Optional[float] = None
    roce_cnp_delta: Optional[float] = None
    roce_ecn_delta: Optional[float] = None
    roce_error_rate: Optional[float] = None
    mac_bad_octets_delta: Optional[float] = None
    mac_bad_packets_delta: Optional[float] = None
    fcs_error_delta: Optional[float] = None
    pause_frames_delta: Optional[float] = None
    pfc_frames_delta: Optional[float] = None
    network_error_delta: Optional[float] = None
    network_errors_per_second: Optional[float] = None
    pause_frames_per_second: Optional[float] = None
    pfc_frames_per_second: Optional[float] = None
    counter_interval_seconds: Optional[float] = None
    error_counter_observed_at: Optional[str] = None
    assigned_workloads: Optional[List[AcceleratorWorkloadState]] = None
    source_namespace: Optional[str] = None
    source_pod_name: Optional[str] = None
    source_container_name: Optional[str] = None
    managed_by_scheduler: Optional[bool] = None
    owner_namespace: Optional[str] = None
    owner_pod: Optional[str] = None
    ownership_source: Optional[str] = None
    process_attached: Optional[bool] = None
    compute_busy: Optional[bool] = None
    compute_idle: Optional[bool] = None
    runtime_active: Optional[bool] = None
    runtime_idle: Optional[bool] = None


class AcceleratorState(FlexibleResourceModel):
    accelerator_available_count: Optional[int] = None
    accelerator_allocatable_count: Optional[int] = None
    accelerator_reserved_count: Optional[int] = None
    accelerator_managed_reserved_count: Optional[int] = None
    accelerator_external_reserved_count: Optional[int] = None
    accelerator_k8s_unallocated_count: Optional[int] = None
    accelerator_memory_available_gb: Optional[float] = None
    accelerator_max_device_memory_available_gb: Optional[float] = None
    accelerator_utilization: Optional[float] = None
    accelerator_overall_utilization: Optional[float] = None
    accelerator_aicore_utilization: Optional[float] = None
    accelerator_temperature: Optional[float] = None
    accelerator_health_status: Optional[str] = None
    accelerator_healthy_count: Optional[int] = None
    accelerator_unhealthy_count: Optional[int] = None
    accelerator_network_status: Optional[str] = None
    accelerator_network_healthy_count: Optional[int] = None
    accelerator_network_unhealthy_count: Optional[int] = None
    managed_pool_status: Optional[str] = None
    managed_pool_total_count: Optional[int] = None
    managed_pool_healthy_count: Optional[int] = None
    managed_pool_process_attached_count: Optional[int] = None
    managed_pool_unattached_count: Optional[int] = None
    managed_pool_compute_busy_count: Optional[int] = None
    managed_pool_compute_idle_count: Optional[int] = None
    managed_pool_runtime_active_count: Optional[int] = None
    managed_pool_runtime_idle_count: Optional[int] = None
    managed_pool_memory_available_gb: Optional[float] = None
    managed_pool_ownership_inferred: Optional[bool] = None
    observed_at: Optional[str] = None
    sample_age_seconds: Optional[float] = None
    devices: List[AcceleratorDeviceState] = Field(default_factory=list)


class MemoryState(FlexibleResourceModel):
    memory_available_gb: float
    memory_allocatable_gb: Optional[float] = None
    memory_requested_gb: Optional[float] = None
    memory_schedulable_available_gb: Optional[float] = None
    memory_runtime_total_gb: Optional[float] = None
    memory_runtime_available_gb: Optional[float] = None
    memory_runtime_utilization: Optional[float] = None
    memory_runtime_observed_at: Optional[str] = None


class StorageState(FlexibleResourceModel):
    local_storage_available_gb: Optional[float] = None
    storage_read_bw_gbps: Optional[float] = None
    storage_write_bw_gbps: Optional[float] = None
    storage_read_iops: Optional[float] = None
    storage_write_iops: Optional[float] = None
    storage_io_utilization: Optional[float] = None
    storage_rate_interval_seconds: Optional[float] = None


class NetworkState(FlexibleResourceModel):
    network_latency_ms: Optional[float] = None
    packet_loss_rate: Optional[float] = None
    interconnect_type: Optional[str] = None
    rdma_status: Optional[str] = None
    rdma_active_port_count: Optional[int] = None
    rdma_total_port_count: Optional[int] = None
    network_receive_rate_gbps: Optional[float] = None
    network_transmit_rate_gbps: Optional[float] = None
    network_saturation_rate: Optional[float] = None
    network_rate_interval_seconds: Optional[float] = None
    icmp_probe_status: Optional[str] = None
    icmp_measurement_scope: Optional[str] = None
    icmp_observed_at: Optional[str] = None
    icmp_failure_reason: Optional[str] = None


class ReservedResources(FlexibleResourceModel):
    cpu_cores: Optional[float] = None
    accelerator_count: Optional[float] = None
    memory_gb: Optional[float] = None


class QueueState(FlexibleResourceModel):
    queue_length: int
    expected_wait_time_s: Optional[float] = None
    reserved_resources: Optional[ReservedResources] = None


class DynamicState(FlexibleResourceModel):
    running_task_count: int
    load_1min: Optional[float] = None
    resource_fragmentation_score: Optional[float] = None
    compute_memory_mismatch_ratio: Optional[float] = None
    hccs_interconnect_congestion_score: Optional[float] = None
    hccs_congestion_normalization_mode: Optional[str] = None
    disk_io_pressure_score: Optional[float] = None
    disk_io_pressure_normalization_mode: Optional[str] = None
    availability_score: float
    availability_score_mode: Optional[str] = None
    k8s_scheduling_availability_score: Optional[float] = None
    managed_pool_runtime_availability_score: Optional[float] = None
    managed_pool_pod_count: Optional[int] = None


class EnergyState(FlexibleResourceModel):
    power_current_w: Optional[float] = None
    energy_efficiency_score: Optional[float] = None


class ReliabilityState(FlexibleResourceModel):
    failure_rate_recent: Optional[float] = None
    risk_score: Optional[float] = None
    risk_score_components: Optional[Dict[str, float]] = None
    maintenance_state: Optional[str] = None


class ResourceStateNode(FlexibleResourceModel):
    node_id: str
    node_status: str
    cpu: CpuState
    accelerator: AcceleratorState = Field(default_factory=AcceleratorState)
    memory: MemoryState
    storage: StorageState = Field(default_factory=StorageState)
    network: NetworkState = Field(default_factory=NetworkState)
    queue_state: QueueState
    dynamic_state: DynamicState
    energy_state: EnergyState = Field(default_factory=EnergyState)
    reliability_state: ReliabilityState = Field(default_factory=ReliabilityState)


class ResourceStatePayload(FlexibleResourceModel):
    cluster_id: str
    snapshot_id: str
    snapshot_time: str
    profile_version: str
    nodes: List[ResourceStateNode]


class LinkCost(FlexibleResourceModel):
    latency_ms: Optional[float] = None
    bandwidth_gbps: float
    interconnect_type: Optional[str] = None
    cost_score: Optional[float] = None


class ResourceTopologyNode(FlexibleResourceModel):
    node_id: str
    topology_neighbors: List[str] = Field(default_factory=list)
    link_cost_to_nodes: Dict[str, LinkCost] = Field(default_factory=dict)


class ResourceTopologyPayload(FlexibleResourceModel):
    cluster_id: str
    topology_id: str
    topology_version: str
    profile_version: str
    generated_time: Optional[str] = None
    nodes: List[ResourceTopologyNode]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
