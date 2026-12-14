from __future__ import annotations

import re
from typing import Any, Dict, List, Optional


class HostProfileCalculator:
    """Turn raw host facts into normalized profile and state fields."""

    def apply(self, attributes: Dict[str, Any], metrics: Dict[str, Any]) -> None:
        source = metrics.get("source_data", {}).get("node_exporter_pod")
        if isinstance(source, dict):
            self._apply_numa(attributes, source.get("numa_nodes"))
            self._apply_storage(attributes, source.get("block_devices"))
            self._apply_software(attributes, source)
            self._apply_rdma(attributes, metrics, source.get("rdma_ports"))

        dmi_source = (
            metrics.get("source_data", {}).get("ascend_device_plugin_pod")
        )
        if isinstance(dmi_source, dict):
            self._apply_dmi(attributes, dmi_source)

    def _apply_numa(self, attributes: Dict[str, Any], raw_nodes: Any) -> None:
        if not isinstance(raw_nodes, list) or not raw_nodes:
            return
        nodes = [
            {
                "numa_node_id": int(item["node_id"]),
                "cpu_list": str(item["cpu_list"]),
            }
            for item in raw_nodes
            if isinstance(item, dict)
            and isinstance(item.get("node_id"), int)
            and item.get("cpu_list") not in (None, "")
        ]
        if nodes:
            attributes.setdefault("cpu", {}).setdefault("numa_topology", {
                "numa_node_count": len(nodes),
                "nodes": nodes,
            })

    def _apply_storage(self, attributes: Dict[str, Any], raw_devices: Any) -> None:
        if not isinstance(raw_devices, list) or not raw_devices:
            return
        devices = []
        total_bytes = 0
        for item in raw_devices:
            if not isinstance(item, dict):
                continue
            size_bytes = item.get("size_bytes")
            if not isinstance(size_bytes, int) or size_bytes <= 0:
                continue
            total_bytes += size_bytes
            device = {
                "device": item.get("name"),
                "size_bytes": size_bytes,
                "size_gb": round(size_bytes / 1024**3, 6),
            }
            if item.get("model"):
                device["model"] = item["model"]
            devices.append(device)
        if not devices:
            return
        storage = attributes.setdefault("storage", {})
        storage.setdefault("physical_disks", devices)
        storage.setdefault("local_storage_total_gb", round(total_bytes / 1024**3, 6))

    def _apply_software(self, attributes: Dict[str, Any], source: Dict[str, Any]) -> None:
        versions = source.get("software_versions")
        versions = versions if isinstance(versions, dict) else {}
        software = attributes.setdefault("software", {})
        driver_version = versions.get("Version") or versions.get("package_version")
        if driver_version:
            software.setdefault("driver_version", str(driver_version))
        ascend_hal = versions.get("ascendhal_version")
        if ascend_hal:
            software.setdefault("ascend_hal_version", str(ascend_hal))
        inner_version = versions.get("Innerversion")
        if inner_version:
            software.setdefault("driver_inner_version", str(inner_version))
        cann_version = source.get("cann_version")
        if cann_version:
            software.setdefault("cann_version", str(cann_version))

        runtime_stack = software.setdefault("runtime_stack", [])
        if not isinstance(runtime_stack, list):
            runtime_stack = [str(runtime_stack)]
            software["runtime_stack"] = runtime_stack
        for value in (
            f"Ascend HAL {ascend_hal}" if ascend_hal else None,
            f"CANN {cann_version}" if cann_version else None,
        ):
            if value and value not in runtime_stack:
                runtime_stack.append(value)

        frameworks = self._frameworks(source.get("ai_frameworks"))
        if frameworks:
            software["ai_frameworks"] = frameworks
        hpc_libraries = self._hpc_libraries(source.get("hpc_libraries"))
        if hpc_libraries:
            software["hpc_libraries"] = hpc_libraries
        operator_libraries = self._string_list(source.get("operator_libraries"))
        if operator_libraries:
            software["operator_library"] = operator_libraries

    def _apply_dmi(self, attributes: Dict[str, Any], source: Dict[str, Any]) -> None:
        cpu_model = source.get("cpu_model")
        if cpu_model:
            attributes.setdefault("cpu", {})["cpu_model"] = str(cpu_model)

        raw_devices = source.get("memory_devices")
        if not isinstance(raw_devices, list) or not raw_devices:
            return
        devices = [item for item in raw_devices if isinstance(item, dict)]
        if not devices:
            return

        memory = attributes.setdefault("memory", {})
        memory_types = sorted(
            {str(item["memory_type"]) for item in devices if item.get("memory_type")}
        )
        if memory_types:
            memory["memory_type"] = "/".join(memory_types)
        memory["memory_module_count"] = len(devices)

        channel_bandwidths: Dict[str, float] = {}
        unkeyed_bandwidths: List[float] = []
        configured_speeds = []
        data_widths = []
        for item in devices:
            speed = item.get("configured_speed_mt_s") or item.get("speed_mt_s")
            width = item.get("data_width_bits")
            if not isinstance(speed, (int, float)) or speed <= 0:
                continue
            if not isinstance(width, (int, float)) or width <= 0:
                continue
            configured_speeds.append(float(speed))
            data_widths.append(float(width))
            # MT/s * bits / 8 gives MB/s; divide by 1000 for decimal GB/s.
            bandwidth_gb_s = float(speed) * float(width) / 8 / 1000
            channel_key = self._channel_key(item.get("bank_locator"))
            if channel_key is None:
                unkeyed_bandwidths.append(bandwidth_gb_s)
            else:
                channel_bandwidths[channel_key] = max(
                    bandwidth_gb_s,
                    channel_bandwidths.get(channel_key, 0.0),
                )

        channel_count = len(channel_bandwidths) or len(unkeyed_bandwidths)
        if channel_count:
            memory["memory_channel_count"] = channel_count
        if configured_speeds:
            memory["memory_configured_speed_mt_s"] = int(min(configured_speeds))
        if data_widths:
            memory["memory_data_width_bits"] = int(min(data_widths))

        bandwidth_gb_s = sum(channel_bandwidths.values()) + sum(unkeyed_bandwidths)
        if bandwidth_gb_s > 0:
            memory["memory_bandwidth_gbps"] = round(bandwidth_gb_s * 8, 6)
            memory["memory_bandwidth_gb_s"] = round(bandwidth_gb_s, 6)
            memory["memory_bandwidth_basis"] = "SMBIOS theoretical peak"

    def _frameworks(self, raw_values: Any) -> List[str]:
        result = []
        pattern = re.compile(
            r"^(torch(?:_npu)?|tensorflow|mindspore|transformers|deepspeed|horovod)-(.+)\.dist-info$",
            re.IGNORECASE,
        )
        display_names = {
            "torch": "PyTorch",
            "torch_npu": "torch-npu",
            "tensorflow": "TensorFlow",
            "mindspore": "MindSpore",
            "transformers": "Transformers",
            "deepspeed": "DeepSpeed",
            "horovod": "Horovod",
        }
        for value in self._string_list(raw_values):
            match = pattern.match(value)
            if not match:
                continue
            name = display_names[match.group(1).lower()]
            formatted = f"{name} {match.group(2)}"
            if formatted not in result:
                result.append(formatted)
        return sorted(result, key=str.casefold)

    def _hpc_libraries(self, raw_values: Any) -> List[str]:
        libraries = set()
        for value in self._string_list(raw_values):
            name = value.lower()
            if name.startswith("libmpi.so"):
                libraries.add("MPI")
            elif name.startswith("libnccl.so"):
                libraries.add("NCCL")
            elif name.startswith("libopenblas.so"):
                libraries.add("OpenBLAS")
            elif name.startswith("liblapacke.so"):
                libraries.add("LAPACKE")
            elif name.startswith("liblapack.so"):
                libraries.add("LAPACK")
            elif name.startswith("libblas.so"):
                libraries.add("BLAS")
        return sorted(libraries, key=str.casefold)

    def _string_list(self, raw_values: Any) -> List[str]:
        if not isinstance(raw_values, list):
            return []
        return sorted(
            {str(value).strip() for value in raw_values if str(value).strip()},
            key=str.casefold,
        )

    def _channel_key(self, value: Any) -> Optional[str]:
        match = re.search(
            r"SOCKET\s+(\d+)\s+CHANNEL\s+(\d+)",
            str(value or ""),
            re.IGNORECASE,
        )
        return f"socket{match.group(1)}-channel{match.group(2)}" if match else None

    def _apply_rdma(
        self,
        attributes: Dict[str, Any],
        metrics: Dict[str, Any],
        raw_ports: Any,
    ) -> None:
        if not isinstance(raw_ports, list) or not raw_ports:
            return
        ports: List[Dict[str, Any]] = []
        active_count = 0
        total_bandwidth = 0.0
        for item in raw_ports:
            if not isinstance(item, dict):
                continue
            bandwidth = self._rate_gbps(item.get("rate"))
            active = self._is_active(item)
            if active:
                active_count += 1
            if bandwidth is not None:
                total_bandwidth += bandwidth
            ports.append(
                {
                    "device": item.get("device"),
                    "port": item.get("port"),
                    "netdev": item.get("netdev"),
                    "state": item.get("state"),
                    "physical_state": item.get("physical_state"),
                    "bandwidth_gbps": bandwidth,
                    "active": active,
                }
            )
        if not ports:
            return

        healthy = active_count == len(ports)
        network = attributes.setdefault("network_capability", {})
        network.setdefault("interconnect_type", "RoCE")
        network.setdefault("rdma_devices", ports)
        network.setdefault(
            "rdma_device_count", len({item.get("device") for item in ports})
        )
        network.setdefault("rdma_active_port_count", active_count)
        network.setdefault("rdma_total_bandwidth_gbps", round(total_bandwidth, 6))
        if total_bandwidth > 0:
            network.setdefault("network_bandwidth_gbps", round(total_bandwidth, 6))

        state = metrics.setdefault("network", {})
        state["interconnect_type"] = "RoCE"
        state["rdma_status"] = "Healthy" if healthy else "Fault"
        state["rdma_active_port_count"] = active_count
        state["rdma_total_port_count"] = len(ports)

    def _is_active(self, item: Dict[str, Any]) -> bool:
        state = str(item.get("state") or "").upper()
        physical = str(item.get("physical_state") or "").upper()
        return "ACTIVE" in state and ("LINKUP" in physical or "LINK_UP" in physical)

    def _rate_gbps(self, value: Any) -> Optional[float]:
        match = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*Gb/sec", str(value or ""), re.I)
        return float(match.group(1)) if match else None


host_profile_calculator = HostProfileCalculator()
