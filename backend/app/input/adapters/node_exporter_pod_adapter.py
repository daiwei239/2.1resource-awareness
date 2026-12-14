from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import re
import shlex
from statistics import median
from typing import Any, Dict, Iterable, List, Optional

from app.input.config import NodeExporterPodInterfaceConfig
from app.schemas.resource_schema import SensedResourceState


class NodeExporterPodResourceAdapter:
    """Collect host facts through the existing node-exporter DaemonSet Pods."""

    def __init__(
        self,
        interface_config: NodeExporterPodInterfaceConfig,
        core_api: Any,
        stream_fn: Any = None,
    ) -> None:
        self.config = interface_config
        self.core_api = core_api
        self.stream_fn = stream_fn
        self._disk_patterns = [
            re.compile(pattern) for pattern in self.config.disk_device_patterns
        ]

    def enrich(
        self,
        state: SensedResourceState,
        resource_ids: Optional[Iterable[str]] = None,
        *,
        collect_facts: bool = True,
        collect_tcp_latency: Optional[bool] = None,
    ) -> SensedResourceState:
        selected = set(resource_ids) if resource_ids is not None else None
        resources = [
            resource for resource in state.resources
            if selected is None or resource.id in selected
        ]
        try:
            pods_by_node = self._pods_by_node(
                str(resource.id) for resource in resources
            )
        except Exception as exc:
            message = self._error_message("list node-exporter Pods", exc)
            if self.config.required:
                raise RuntimeError(message) from exc
            for resource in resources:
                self._record_error(resource.metrics, message)
            return state

        jobs = []
        for resource in resources:
            node_name = str(resource.id)
            pod = pods_by_node.get(node_name)
            if pod is None:
                message = f"node_exporter_pod {node_name}: no running Pod found"
                if self.config.required:
                    raise RuntimeError(message)
                self._record_error(resource.metrics, message)
                continue
            jobs.append((resource, pod))

        if jobs and (collect_facts or collect_tcp_latency):
            self._ensure_stream_fn()
        tcp_enabled = (
            self.config.tcp_latency_enabled
            if collect_tcp_latency is None
            else collect_tcp_latency
        )
        if collect_facts and tcp_enabled:
            with ThreadPoolExecutor(
                max_workers=2,
                thread_name_prefix="node-exporter-pod-stage",
            ) as executor:
                facts_future = executor.submit(self._collect_facts, jobs)
                if selected is None:
                    latency_future = executor.submit(
                        self._collect_tcp_link_latencies,
                        state,
                        pods_by_node,
                    )
                else:
                    latency_future = executor.submit(
                        self._collect_tcp_link_latencies,
                        state,
                        pods_by_node,
                        selected,
                    )
                facts_results = facts_future.result()
                latency_future.result()
        elif collect_facts:
            facts_results = self._collect_facts(jobs)
        elif tcp_enabled:
            self._collect_tcp_link_latencies(state, pods_by_node, selected)
            facts_results = []
        else:
            facts_results = []

        if collect_facts:
            self._apply_facts(jobs, facts_results)
        return state

    def _collect_facts(
        self,
        jobs: List[tuple[Any, Dict[str, Optional[str]]]],
    ) -> List[tuple[Optional[Dict[str, Any]], Optional[Exception]]]:
        if not jobs:
            return []
        worker_count = min(self.config.max_workers, len(jobs))
        with ThreadPoolExecutor(
            max_workers=worker_count,
            thread_name_prefix="node-exporter-pod-collector",
        ) as executor:
            return list(executor.map(self._collect_node_facts, jobs))

    def _apply_facts(
        self,
        jobs: List[tuple[Any, Dict[str, Optional[str]]]],
        results: List[tuple[Optional[Dict[str, Any]], Optional[Exception]]],
    ) -> None:
        for (resource, pod), (facts, error) in zip(jobs, results):
            try:
                if error is not None:
                    raise error
                source = resource.metrics.setdefault("source_data", {}).setdefault(
                    "node_exporter_pod", {}
                )
                source.update(
                    {
                        "namespace": self.config.namespace,
                        "pod": pod["name"],
                        **facts,
                    }
                )
            except Exception as exc:
                message = self._error_message(f"collect node {resource.id}", exc)
                if self.config.required:
                    raise RuntimeError(message) from exc
                self._record_error(resource.metrics, message)

    def _collect_node_facts(
        self,
        job: tuple[Any, Dict[str, Optional[str]]],
    ) -> tuple[Optional[Dict[str, Any]], Optional[Exception]]:
        _, pod = job
        try:
            output = self._exec(pod["name"], pod.get("container"))
            return self._parse_output(output), None
        except Exception as exc:
            return None, exc

    def _collect_tcp_link_latencies(
        self,
        state: SensedResourceState,
        pods_by_node: Dict[str, Dict[str, Optional[str]]],
        resource_ids: Optional[set[str]] = None,
    ) -> None:
        """Measure logical-neighbor TCP connect time from each source node Pod."""
        jobs = []
        for resource in state.resources:
            if resource_ids is not None and resource.id not in resource_ids:
                continue
            node_name = str(resource.id)
            pod = pods_by_node.get(node_name)
            topology = resource.attributes.get("topology", {})
            neighbors = (
                topology.get("topology_neighbors", [])
                if isinstance(topology, dict)
                else []
            )
            targets = [
                str(neighbor)
                for neighbor in neighbors
                if str(neighbor) and str(neighbor) != node_name
            ]
            if pod is None or not targets:
                continue
            jobs.append((resource, pod, targets))

        if not jobs:
            return
        self._ensure_stream_fn()
        worker_count = min(self.config.max_workers, len(jobs))
        with ThreadPoolExecutor(
            max_workers=worker_count,
            thread_name_prefix="tcp-latency-collector",
        ) as executor:
            results = list(executor.map(self._collect_tcp_job, jobs))

        for (resource, pod, _), (measurements, error) in zip(jobs, results):
            node_name = str(resource.id)
            try:
                if error is not None:
                    raise error
                source = resource.metrics.setdefault("source_data", {}).setdefault(
                    "node_exporter_pod", {}
                )
                source["tcp_link_latency"] = {
                    "basis": "TCP connect to node-exporter port",
                    "port": self.config.tcp_latency_port,
                    "sample_count_per_batch": self.config.tcp_latency_sample_count,
                    "batch_count": self.config.tcp_latency_batch_count,
                    "targets": measurements,
                }
            except Exception as exc:
                message = self._error_message(
                    f"collect TCP link latency from node {node_name}", exc
                )
                if self.config.required:
                    raise RuntimeError(message) from exc
                self._record_error(resource.metrics, message)

    def _collect_tcp_job(
        self,
        job: tuple[Any, Dict[str, Optional[str]], List[str]],
    ) -> tuple[Optional[Dict[str, Any]], Optional[Exception]]:
        _, pod, targets = job
        try:
            output = self._exec_tcp_latency(
                pod["name"],
                pod.get("container"),
                targets,
            )
            return self._parse_tcp_latency_output(output), None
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
            thread_name_prefix="node-exporter-pod-discovery",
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

    def _exec(self, pod_name: str, container_name: Optional[str]) -> str:
        self._ensure_stream_fn()

        kwargs: Dict[str, Any] = {
            "name": pod_name,
            "namespace": self.config.namespace,
            "command": ["sh", "-c", self._collection_script()],
            "stderr": True,
            "stdin": False,
            "stdout": True,
            "tty": False,
            "_request_timeout": self.config.timeout_seconds,
        }
        if container_name:
            kwargs["container"] = container_name
        return str(
            self.stream_fn(
                self.core_api.connect_get_namespaced_pod_exec,
                **kwargs,
            )
        )

    def _exec_tcp_latency(
        self,
        pod_name: str,
        container_name: Optional[str],
        targets: List[str],
    ) -> str:
        self._ensure_stream_fn()

        kwargs: Dict[str, Any] = {
            "name": pod_name,
            "namespace": self.config.namespace,
            "command": ["sh", "-c", self._tcp_latency_script(targets)],
            "stderr": True,
            "stdin": False,
            "stdout": True,
            "tty": False,
            "_request_timeout": self.config.tcp_latency_exec_timeout_seconds,
        }
        if container_name:
            kwargs["container"] = container_name
        return str(
            self.stream_fn(
                self.core_api.connect_get_namespaced_pod_exec,
                **kwargs,
            )
        )

    def _tcp_latency_script(self, targets: List[str]) -> str:
        blocks = []
        for node_name in targets:
            address = self.config.tcp_latency_node_addresses.get(node_name, node_name)
            blocks.append(self._tcp_latency_target_script(node_name, address))
        return "\n\n".join(blocks)

    def _tcp_latency_target_script(self, node_name: str, address: str) -> str:
        target_name = shlex.quote(node_name)
        target_address = shlex.quote(address)
        port = self.config.tcp_latency_port
        sample_count = self.config.tcp_latency_sample_count
        batch_count = self.config.tcp_latency_batch_count
        connect_timeout = self.config.tcp_latency_connect_timeout_seconds
        return f"""
target_name={target_name}
target_address={target_address}
port={port}
count={sample_count}
batches={batch_count}
connect_timeout={connect_timeout}

  batch=1
  while [ "$batch" -le "$batches" ]; do
    ok=0
    i=0
    start=$(cut -d' ' -f1 /proc/uptime)
    while [ "$i" -lt "$count" ]; do
      if nc -z -w "$connect_timeout" "$target_address" "$port" >/dev/null 2>&1; then
        ok=$((ok + 1))
      fi
      i=$((i + 1))
    done
    end=$(cut -d' ' -f1 /proc/uptime)
    awk -v target="$target_name" -v batch="$batch" -v s="$start" -v e="$end" -v n="$ok" -v total="$count" \
      'BEGIN {{
        if (n > 0)
          printf "TCP_LATENCY|%s|%d|%.6f|%d|%d\\n", target, batch, (e-s)*1000/n, n, total;
        else
          printf "TCP_LATENCY|%s|%d||0|%d\\n", target, batch, total;
      }}'
    batch=$((batch + 1))
  done
""".strip()

    def _parse_tcp_latency_output(self, output: str) -> Dict[str, Any]:
        by_target: Dict[str, Dict[str, Any]] = {}
        for raw_line in output.splitlines():
            parts = raw_line.strip().split("|")
            if len(parts) != 6 or parts[0] != "TCP_LATENCY":
                continue
            target = parts[1].strip()
            if not target:
                continue
            entry = by_target.setdefault(
                target,
                {
                    "batch_latency_ms": [],
                    "success_count": 0,
                    "attempt_count": 0,
                },
            )
            try:
                success_count = int(parts[4])
                attempt_count = int(parts[5])
            except ValueError:
                continue
            entry["success_count"] += max(0, success_count)
            entry["attempt_count"] += max(0, attempt_count)
            try:
                latency_ms = float(parts[3])
            except ValueError:
                latency_ms = None
            if latency_ms is not None and latency_ms >= 0:
                entry["batch_latency_ms"].append(round(latency_ms, 6))

        for entry in by_target.values():
            samples = entry["batch_latency_ms"]
            attempts = entry["attempt_count"]
            if samples:
                entry["latency_ms"] = round(float(median(samples)), 6)
            entry["success_rate"] = round(
                entry["success_count"] / attempts if attempts else 0.0,
                6,
            )
        return by_target

    def _collection_script(self) -> str:
        rootfs = shlex.quote(self.config.rootfs_path.rstrip("/"))
        sysfs = shlex.quote(self.config.sysfs_path.rstrip("/"))
        return f"""
ROOTFS={rootfs}
SYSFS={sysfs}

for f in "$SYSFS"/devices/system/node/node[0-9]*/cpulist; do
  [ -f "$f" ] || continue
  node=$(basename "$(dirname "$f")")
  printf 'NUMA|%s|%s\n' "$node" "$(cat "$f")"
done

for d in "$SYSFS"/block/*; do
  [ -f "$d/size" ] || continue
  name=$(basename "$d")
  sectors=$(cat "$d/size")
  model=$(cat "$d/device/model" 2>/dev/null || true)
  printf 'DISK|%s|%s|%s\n' "$name" "$sectors" "$model"
done

version_file="$ROOTFS/usr/local/Ascend/driver/version.info"
if [ -f "$version_file" ]; then
  while IFS='=' read -r key value; do
    case "$key" in
      Version|package_version|ascendhal_version|Innerversion)
        printf 'SOFTWARE|%s|%s\n' "$key" "$value"
        ;;
    esac
  done < "$version_file"
fi

cann_target=$(readlink "$ROOTFS/usr/local/Ascend/cann" 2>/dev/null || true)
if [ -n "$cann_target" ]; then
  printf 'CANN|%s\n' "$(basename "$cann_target")"
else
  for d in "$ROOTFS"/usr/local/Ascend/cann-[0-9]*; do
    [ -d "$d" ] || continue
    printf 'CANN|%s\n' "$(basename "$d")"
    break
  done
fi

for base in "$ROOTFS/usr/lib" "$ROOTFS/usr/lib64" "$ROOTFS/usr/local/lib"; do
  [ -d "$base" ] || continue
  find "$base" -maxdepth 8 -type d \\( \
    -iname 'torch-*.dist-info' -o \
    -iname 'torch_npu-*.dist-info' -o \
    -iname 'tensorflow-*.dist-info' -o \
    -iname 'mindspore-*.dist-info' -o \
    -iname 'transformers-*.dist-info' -o \
    -iname 'deepspeed-*.dist-info' -o \
    -iname 'horovod-*.dist-info' \
  \\) -print 2>/dev/null
done | sort -u | while IFS= read -r package; do
  printf 'AI_FRAMEWORK|%s\n' "$(basename "$package")"
done

for base in "$ROOTFS/usr/lib" "$ROOTFS/usr/lib64" "$ROOTFS/usr/local/lib"; do
  [ -d "$base" ] || continue
  find "$base" -maxdepth 5 \\( -type f -o -type l \\) \\( \
    -iname 'libmpi.so*' -o \
    -iname 'libnccl.so*' -o \
    -iname 'libopenblas.so*' -o \
    -iname 'libblas.so*' -o \
    -iname 'liblapack.so*' -o \
    -iname 'liblapacke.so*' \
  \\) -print 2>/dev/null
done | sort -u | while IFS= read -r library; do
  printf 'HPC_LIBRARY|%s\n' "$(basename "$library")"
done

for cann_dir in "$ROOTFS"/usr/local/Ascend/cann-[0-9]*; do
  [ -d "$cann_dir" ] || continue
  [ -d "$cann_dir/opp" ] && printf 'OPERATOR_LIBRARY|CANN OPP\n'
  [ -d "$cann_dir/share/info/opbase" ] && printf 'OPERATOR_LIBRARY|CANN OpBase\n'
  break
done

for dev in "$SYSFS"/class/infiniband/*; do
  [ -d "$dev" ] || continue
  device_name=$(basename "$dev")
  for port in "$dev"/ports/*; do
    [ -d "$port" ] || continue
    port_id=$(basename "$port")
    state=$(cat "$port/state" 2>/dev/null || true)
    physical_state=$(cat "$port/phys_state" 2>/dev/null || true)
    rate=$(cat "$port/rate" 2>/dev/null || true)
    netdev=$(ls "$dev/device/net" 2>/dev/null | head -1)
    printf 'RDMA|%s|%s|%s|%s|%s|%s\n' \
      "$device_name" "$port_id" "$netdev" "$state" "$physical_state" "$rate"
  done
done
""".strip()

    def _parse_output(self, output: str) -> Dict[str, Any]:
        facts: Dict[str, Any] = {
            "numa_nodes": [],
            "block_devices": [],
            "software_versions": {},
            "ai_frameworks": [],
            "hpc_libraries": [],
            "operator_libraries": [],
            "rdma_ports": [],
        }
        for raw_line in output.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            parts = line.split("|")
            record_type = parts[0]
            if record_type == "NUMA" and len(parts) >= 3:
                match = re.fullmatch(r"node(\d+)", parts[1])
                if match:
                    facts["numa_nodes"].append(
                        {"node_id": int(match.group(1)), "cpu_list": parts[2].strip()}
                    )
            elif record_type == "DISK" and len(parts) >= 4:
                name = parts[1].strip()
                if not any(pattern.fullmatch(name) for pattern in self._disk_patterns):
                    continue
                try:
                    size_bytes = int(parts[2]) * 512
                except ValueError:
                    continue
                facts["block_devices"].append(
                    {
                        "name": name,
                        "size_bytes": size_bytes,
                        "model": "|".join(parts[3:]).strip() or None,
                    }
                )
            elif record_type == "SOFTWARE" and len(parts) >= 3:
                facts["software_versions"][parts[1].strip()] = "|".join(parts[2:]).strip()
            elif record_type == "CANN" and len(parts) >= 2:
                value = "|".join(parts[1:]).strip()
                facts["cann_version"] = re.sub(r"^cann-", "", value, flags=re.IGNORECASE)
            elif record_type == "AI_FRAMEWORK" and len(parts) >= 2:
                value = "|".join(parts[1:]).strip()
                if value and value not in facts["ai_frameworks"]:
                    facts["ai_frameworks"].append(value)
            elif record_type == "HPC_LIBRARY" and len(parts) >= 2:
                value = "|".join(parts[1:]).strip()
                if value and value not in facts["hpc_libraries"]:
                    facts["hpc_libraries"].append(value)
            elif record_type == "OPERATOR_LIBRARY" and len(parts) >= 2:
                value = "|".join(parts[1:]).strip()
                if value and value not in facts["operator_libraries"]:
                    facts["operator_libraries"].append(value)
            elif record_type == "RDMA" and len(parts) >= 7:
                facts["rdma_ports"].append(
                    {
                        "device": parts[1].strip(),
                        "port": parts[2].strip(),
                        "netdev": parts[3].strip() or None,
                        "state": parts[4].strip(),
                        "physical_state": parts[5].strip(),
                        "rate": "|".join(parts[6:]).strip(),
                    }
                )
        facts["numa_nodes"].sort(key=lambda item: item["node_id"])
        facts["block_devices"].sort(key=lambda item: item["name"])
        facts["ai_frameworks"].sort(key=str.casefold)
        facts["hpc_libraries"].sort(key=str.casefold)
        facts["operator_libraries"].sort(key=str.casefold)
        facts["rdma_ports"].sort(key=lambda item: (item["device"], item["port"]))
        return facts

    def _error_message(self, operation: str, exc: Exception) -> str:
        return f"node_exporter_pod {operation}: {type(exc).__name__}: {exc}"

    def _record_error(self, metrics: Dict[str, Any], message: str) -> None:
        metrics.setdefault("collection_errors", []).append(message)
