from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
import re
import shlex
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple

from app.input.config import AscendDevicePluginPodInterfaceConfig
from app.schemas.resource_schema import SensedResourceState


class AscendDevicePluginPodResourceAdapter:
    """Collect SMBIOS facts through privileged Ascend device-plugin Pods."""

    def __init__(
        self,
        interface_config: AscendDevicePluginPodInterfaceConfig,
        core_api: Any,
        stream_fn: Any = None,
    ) -> None:
        self.config = interface_config
        self.core_api = core_api
        self.stream_fn = stream_fn
        self._cpu_model_patterns = [
            (re.compile(pattern, re.IGNORECASE), model)
            for pattern, model in self.config.cpu_model_patterns.items()
        ]

    def enrich(
        self,
        state: SensedResourceState,
        resource_ids: Optional[Iterable[str]] = None,
    ) -> SensedResourceState:
        selected = set(resource_ids) if resource_ids is not None else None
        resources = [
            resource
            for resource in state.resources
            if selected is None or resource.id in selected
        ]
        try:
            pods_by_node = self._pods_by_node(
                str(resource.id) for resource in resources
            )
        except Exception as exc:
            message = self._error_message("list Ascend device-plugin Pods", exc)
            if self.config.required:
                raise RuntimeError(message) from exc
            for resource in state.resources:
                self._record_error(resource.metrics, message)
            return state

        jobs = []
        for resource in resources:
            pod = pods_by_node.get(str(resource.id))
            # Control nodes intentionally do not run the Ascend device plugin.
            if pod is None:
                continue
            jobs.append((resource, pod))

        if jobs:
            self._ensure_stream_fn()
            worker_count = min(self.config.max_workers, len(jobs))
            with ThreadPoolExecutor(
                max_workers=worker_count,
                thread_name_prefix="ascend-device-pod-collector",
            ) as executor:
                results = list(executor.map(self._collect_dmi_facts, jobs))

        for (resource, pod), (facts, error) in zip(jobs, results if jobs else []):
            try:
                if error is not None:
                    raise error
                resource.metrics.setdefault("source_data", {})[
                    "ascend_device_plugin_pod"
                ] = {
                    "namespace": self.config.namespace,
                    "pod": pod["name"],
                    **facts,
                }
            except Exception as exc:
                message = self._error_message(f"collect node {resource.id}", exc)
                if self.config.required:
                    raise RuntimeError(message) from exc
                self._record_error(resource.metrics, message)
        return state

    def _collect_dmi_facts(
        self,
        job: tuple[Any, Dict[str, Optional[str]]],
    ) -> tuple[Optional[Dict[str, Any]], Optional[Exception]]:
        _, pod = job
        try:
            dmi_table = self._read_dmi_table(pod["name"], pod.get("container"))
            facts = self._parse_dmi_table(dmi_table)
            facts["dmi_table_size_bytes"] = len(dmi_table)
            facts["cpu_model"] = self._cpu_model(facts)
            return facts, None
        except Exception as exc:
            return None, exc

    def _ensure_stream_fn(self) -> None:
        if self.stream_fn is None:
            from kubernetes.stream import stream

            self.stream_fn = stream

    def _pods_by_node(
        self,
        node_names: Iterable[str],
    ) -> Dict[str, Dict[str, Optional[str]]]:
        names = list(dict.fromkeys(node_names))
        if not names:
            return {}
        with ThreadPoolExecutor(
            max_workers=min(self.config.max_workers, len(names)),
            thread_name_prefix="ascend-device-pod-discovery",
        ) as executor:
            responses = executor.map(
                lambda node_name: self.core_api.list_namespaced_pod(
                    namespace=self.config.namespace,
                    label_selector=self.config.label_selector,
                    field_selector=f"spec.nodeName={node_name}",
                ),
                names,
            )
        result: Dict[str, Dict[str, Optional[str]]] = {}
        for response in responses:
            for pod in response.items:
                name = str(getattr(pod.metadata, "name", "") or "")
                node_name = str(getattr(pod.spec, "node_name", "") or "")
                phase = str(getattr(pod.status, "phase", "") or "")
                if (
                    not name.startswith(self.config.pod_name_prefix)
                    or not node_name
                    or phase != "Running"
                ):
                    continue
                containers = getattr(pod.spec, "containers", []) or []
                discovered_container = (
                    str(getattr(containers[0], "name", "")) if containers else None
                )
                result[node_name] = {
                    "name": name,
                    "container": self.config.container_name or discovered_container,
                }
        return result

    def _read_dmi_table(self, pod_name: str, container_name: Optional[str]) -> bytes:
        self._ensure_stream_fn()

        path = shlex.quote(self.config.dmi_table_path)
        script = (
            f"test -r {path} && printf 'DMI_BASE64_BEGIN\\n' && "
            f"base64 {path} | tr -d '\\n' && printf '\\nDMI_BASE64_END\\n'"
        )
        kwargs: Dict[str, Any] = {
            "name": pod_name,
            "namespace": self.config.namespace,
            "command": ["sh", "-c", script],
            "stderr": True,
            "stdin": False,
            "stdout": True,
            "tty": False,
            "_request_timeout": self.config.timeout_seconds,
        }
        if container_name:
            kwargs["container"] = container_name
        output = str(
            self.stream_fn(
                self.core_api.connect_get_namespaced_pod_exec,
                **kwargs,
            )
        )
        match = re.search(
            r"DMI_BASE64_BEGIN\s*([A-Za-z0-9+/=\s]+?)\s*DMI_BASE64_END",
            output,
        )
        if match is None:
            raise ValueError("DMI output markers not found")
        encoded = re.sub(r"\s+", "", match.group(1))
        return base64.b64decode(encoded, validate=True)

    def _parse_dmi_table(self, data: bytes) -> Dict[str, Any]:
        facts: Dict[str, Any] = {"memory_devices": []}
        for structure_type, formatted, strings in self._structures(data):
            if structure_type == 1:
                facts["system_product_name"] = self._string(formatted, strings, 0x05)
                facts["system_product_version"] = self._string(
                    formatted, strings, 0x06
                )
            elif structure_type == 2:
                facts["board_name"] = self._string(formatted, strings, 0x05)
                facts["board_version"] = self._string(formatted, strings, 0x06)
            elif structure_type == 17:
                device = self._memory_device(formatted, strings)
                if device is not None:
                    facts["memory_devices"].append(device)
        return facts

    def _structures(
        self, data: bytes
    ) -> Iterator[Tuple[int, bytes, List[str]]]:
        offset = 0
        while offset + 4 <= len(data):
            structure_type = data[offset]
            length = data[offset + 1]
            if length < 4 or offset + length > len(data):
                break
            formatted = data[offset : offset + length]
            strings_start = offset + length
            strings_end = data.find(b"\x00\x00", strings_start)
            if strings_end < 0:
                break
            raw_strings = data[strings_start:strings_end]
            strings = [
                value.decode("utf-8", errors="replace")
                for value in raw_strings.split(b"\x00")
                if value
            ]
            yield structure_type, formatted, strings
            offset = strings_end + 2
            if structure_type == 127:
                break

    def _memory_device(
        self, formatted: bytes, strings: List[str]
    ) -> Optional[Dict[str, Any]]:
        size_mb = self._memory_size_mb(formatted)
        if size_mb is None or size_mb <= 0:
            return None
        # SMBIOS Type 17 offset 0x08 is Total Width (including ECC bits),
        # while offset 0x0A is the usable Data Width used for bandwidth.
        data_width = self._word(formatted, 0x0A)
        speed = self._word(formatted, 0x15)
        configured_speed = self._word(formatted, 0x20)
        if speed == 0xFFFF:
            speed = self._dword(formatted, 0x54)
        if configured_speed == 0xFFFF:
            configured_speed = self._dword(formatted, 0x58)
        memory_type_code = self._byte(formatted, 0x12)
        return {
            "size_mb": size_mb,
            "data_width_bits": self._valid_number(data_width),
            "speed_mt_s": self._valid_number(speed),
            "configured_speed_mt_s": self._valid_number(configured_speed),
            "memory_type": self._memory_type(memory_type_code),
            "device_locator": self._string(formatted, strings, 0x10),
            "bank_locator": self._string(formatted, strings, 0x11),
        }

    def _memory_size_mb(self, formatted: bytes) -> Optional[int]:
        raw = self._word(formatted, 0x0C)
        if raw in (None, 0, 0xFFFF):
            return None
        if raw == 0x7FFF:
            return self._dword(formatted, 0x1C)
        if raw & 0x8000:
            return max(1, (raw & 0x7FFF) // 1024)
        return raw

    def _cpu_model(self, facts: Dict[str, Any]) -> Optional[str]:
        identity = " ".join(
            str(facts.get(key) or "")
            for key in (
                "system_product_name",
                "system_product_version",
                "board_name",
                "board_version",
            )
        )
        for pattern, model in self._cpu_model_patterns:
            if pattern.search(identity):
                return model
        return None

    def _string(self, formatted: bytes, strings: List[str], offset: int) -> Optional[str]:
        index = self._byte(formatted, offset)
        if index is None or index <= 0 or index > len(strings):
            return None
        value = strings[index - 1].strip()
        return value or None

    def _byte(self, data: bytes, offset: int) -> Optional[int]:
        return data[offset] if offset < len(data) else None

    def _word(self, data: bytes, offset: int) -> Optional[int]:
        if offset + 2 > len(data):
            return None
        return int.from_bytes(data[offset : offset + 2], "little")

    def _dword(self, data: bytes, offset: int) -> Optional[int]:
        if offset + 4 > len(data):
            return None
        return int.from_bytes(data[offset : offset + 4], "little")

    def _valid_number(self, value: Optional[int]) -> Optional[int]:
        return value if value not in (None, 0, 0xFFFF, 0xFFFFFFFF) else None

    def _memory_type(self, value: Optional[int]) -> Optional[str]:
        return {
            0x12: "DDR",
            0x13: "DDR2",
            0x18: "DDR3",
            0x1A: "DDR4",
            0x22: "DDR5",
            0x23: "LPDDR5",
        }.get(value)

    def _error_message(self, operation: str, exc: Exception) -> str:
        return f"ascend_device_plugin_pod {operation}: {type(exc).__name__}: {exc}"

    def _record_error(self, metrics: Dict[str, Any], message: str) -> None:
        metrics.setdefault("collection_errors", []).append(message)
