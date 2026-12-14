from typing import Any


def sanitize_realtime_metrics(metrics: dict[str, Any]) -> None:
    cpu = metrics.get("cpu")
    if isinstance(cpu, dict):
        _clamp_min(cpu, "cpu_available_cores", 0)
        _clamp_min(cpu, "cpu_allocatable_cores", 0)
        _clamp_min(cpu, "cpu_requested_cores", 0)
        _clamp_min(cpu, "cpu_schedulable_available_cores", 0)
        _clamp_range(cpu, "cpu_utilization", 0, 100)
        _clamp_range(cpu, "cpu_kubernetes_utilization", 0, 100)
        _clamp_range(cpu, "cpu_runtime_utilization", 0, 100)
        _clamp_min(cpu, "cpu_runtime_sample_interval_seconds", 0)

    accelerator = metrics.get("accelerator")
    if isinstance(accelerator, dict):
        _clamp_min(accelerator, "accelerator_available_count", 0)
        for field in (
            "accelerator_allocatable_count",
            "accelerator_reserved_count",
            "accelerator_managed_reserved_count",
            "accelerator_external_reserved_count",
            "accelerator_k8s_unallocated_count",
            "managed_pool_total_count",
            "managed_pool_healthy_count",
            "managed_pool_process_attached_count",
            "managed_pool_unattached_count",
            "managed_pool_compute_busy_count",
            "managed_pool_compute_idle_count",
            "managed_pool_runtime_active_count",
            "managed_pool_runtime_idle_count",
            "managed_pool_memory_available_gb",
            "sample_age_seconds",
        ):
            _clamp_min(accelerator, field, 0)
        _clamp_min(accelerator, "accelerator_memory_available_gb", 0)
        _clamp_min(accelerator, "accelerator_max_device_memory_available_gb", 0)
        _clamp_range(accelerator, "accelerator_utilization", 0, 100)
        _clamp_range(accelerator, "accelerator_overall_utilization", 0, 100)
        _clamp_range(accelerator, "accelerator_aicore_utilization", 0, 100)
        _clamp_min(accelerator, "accelerator_temperature", 0)
        devices = accelerator.get("devices")
        if isinstance(devices, list):
            for device in devices:
                if not isinstance(device, dict):
                    continue
                for field in (
                    "utilization",
                    "overall_utilization",
                    "aicore_utilization",
                    "memory_utilization",
                    "hbm_bandwidth_utilization",
                    "vector_utilization",
                ):
                    _clamp_range(device, field, 0, 100)
                for field in (
                    "process_count",
                    "voltage_raw",
                    "link_up_count_raw",
                    "hccs_total_rx_gbps",
                    "hccs_total_tx_gbps",
                    "hccs_profiling_time_ms",
                ):
                    _clamp_min(device, field, 0)
                links = device.get("hccs_links")
                if isinstance(links, list):
                    for link in links:
                        if not isinstance(link, dict):
                            continue
                        _clamp_min(link, "rx_gbps", 0)
                        _clamp_min(link, "tx_gbps", 0)

    memory = metrics.get("memory")
    if isinstance(memory, dict):
        _clamp_min(memory, "memory_available_gb", 0)
        _clamp_min(memory, "memory_allocatable_gb", 0)
        _clamp_min(memory, "memory_requested_gb", 0)
        _clamp_min(memory, "memory_schedulable_available_gb", 0)
        _clamp_min(memory, "memory_runtime_total_gb", 0)
        _clamp_min(memory, "memory_runtime_available_gb", 0)
        _clamp_range(memory, "memory_runtime_utilization", 0, 100)

    storage = metrics.get("storage")
    if isinstance(storage, dict):
        _clamp_min(storage, "local_storage_available_gb", 0)
        _clamp_min(storage, "storage_read_bw_gbps", 0)
        _clamp_min(storage, "storage_write_bw_gbps", 0)
        _clamp_min(storage, "storage_read_iops", 0)
        _clamp_min(storage, "storage_write_iops", 0)
        _clamp_range(storage, "storage_io_utilization", 0, 100)
        _clamp_min(storage, "storage_rate_interval_seconds", 0)

    network = metrics.get("network")
    if isinstance(network, dict):
        _clamp_min(network, "network_latency_ms", 0)
        _clamp_range(network, "packet_loss_rate", 0, 1)
        _clamp_min(network, "network_receive_rate_gbps", 0)
        _clamp_min(network, "network_transmit_rate_gbps", 0)
        _clamp_range(network, "network_saturation_rate", 0, 100)
        _clamp_min(network, "network_rate_interval_seconds", 0)

    queue_state = metrics.get("queue_state")
    if isinstance(queue_state, dict):
        _clamp_min(queue_state, "queue_length", 0)
        _clamp_min(queue_state, "expected_wait_time_s", 0)
        reserved = queue_state.get("reserved_resources")
        if isinstance(reserved, dict):
            for field in ("cpu_cores", "accelerator_count", "memory_gb"):
                _clamp_min(reserved, field, 0)

    dynamic_state = metrics.get("dynamic_state")
    if isinstance(dynamic_state, dict):
        _clamp_min(dynamic_state, "running_task_count", 0)
        _clamp_min(dynamic_state, "load_1min", 0)
        _clamp_range(dynamic_state, "resource_fragmentation_score", 0, 100)
        _clamp_range(dynamic_state, "compute_memory_mismatch_ratio", 0, 100)
        _clamp_range(dynamic_state, "hccs_interconnect_congestion_score", 0, 100)
        _clamp_range(dynamic_state, "disk_io_pressure_score", 0, 100)
        _clamp_range(dynamic_state, "availability_score", 0, 100)
        _clamp_range(dynamic_state, "k8s_scheduling_availability_score", 0, 100)
        _clamp_range(
            dynamic_state,
            "managed_pool_runtime_availability_score",
            0,
            100,
        )
        _clamp_min(dynamic_state, "managed_pool_pod_count", 0)

    energy_state = metrics.get("energy_state")
    if isinstance(energy_state, dict):
        _clamp_min(energy_state, "power_current_w", 0)
        _clamp_range(energy_state, "energy_efficiency_score", 0, 100)

    reliability_state = metrics.get("reliability_state")
    if isinstance(reliability_state, dict):
        _clamp_range(reliability_state, "failure_rate_recent", 0, 1)
        _clamp_range(reliability_state, "risk_score", 0, 100)
        components = reliability_state.get("risk_score_components")
        if isinstance(components, dict):
            for field in components:
                _clamp_range(components, field, 0, 100)


def _clamp_min(payload: dict[str, Any], field: str, minimum: float) -> None:
    if field in payload and isinstance(payload[field], (int, float)):
        payload[field] = max(payload[field], minimum)


def _clamp_range(payload: dict[str, Any], field: str, minimum: float, maximum: float) -> None:
    if field in payload and isinstance(payload[field], (int, float)):
        payload[field] = min(max(payload[field], minimum), maximum)
