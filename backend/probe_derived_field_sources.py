from __future__ import annotations

import re
import urllib.request
from collections import Counter, defaultdict
from typing import Any, Dict, Optional, Tuple

from kubernetes import client, config
from kubernetes.stream import stream


POD_NAMESPACE = "monitoring"
NODE_EXPORTER_PORT = 9100
NPU_EXPORTER_PORT = 8082

ACCELERATOR_PATTERN = re.compile(
    r"npu|ascend|hbm|vnpu|v_npu|slice|aicore|ai_core", re.IGNORECASE
)
TASK_PATTERN = re.compile(
    r"npu|ascend|hbm|vnpu|v_npu|slice|aicore|ai_core|deadline|slo|"
    r"replica|priority|allow|deny|execution",
    re.IGNORECASE,
)

NODE_CHECKS = {
    "NETWORK_RX_BYTES": "node_network_receive_bytes_total",
    "NETWORK_TX_BYTES": "node_network_transmit_bytes_total",
    "NETWORK_SPEED": "node_network_speed_bytes",
    "DISK_READ_OPS": "node_disk_reads_completed_total",
    "DISK_WRITE_OPS": "node_disk_writes_completed_total",
    "DISK_IO_TIME": "node_disk_io_time_seconds_total",
    "CPU_PSI": "node_pressure_cpu_waiting_seconds_total",
    "MEMORY_PSI": "node_pressure_memory_waiting_seconds_total",
    "IO_PSI": "node_pressure_io_waiting_seconds_total",
}

NPU_CHECKS = {
    "OVERALL_UTIL": "npu_chip_info_overall_utilization",
    "AI_CORE_UTIL": "npu_chip_info_utilization",
    "VECTOR_UTIL": "npu_chip_info_vector_utilization",
    "AI_CORE_FREQ": "npu_chip_info_aicore_current_freq",
    "HBM_TOTAL": "npu_chip_info_hbm_total_memory",
    "HBM_USED": "npu_chip_info_hbm_used_memory",
    "HBM_UTIL": "npu_chip_info_hbm_utilization",
    "HBM_BW_UTIL": "npu_chip_info_hbm_bandwidth_utilization",
    "PROCESS_INFO": "npu_chip_info_process_info",
    "PROCESS_COUNT": "npu_chip_info_process_info_num",
    "VOLTAGE": "npu_chip_info_voltage",
    "OPTICAL_STATE": "npu_chip_optical_state",
    "LINK_UP_COUNT": "npu_chip_link_up_num",
}

PREFIX_CHECKS = {
    "HCCS": "npu_chip_info_hccs_",
    "ROCE": "npu_chip_roce_",
    "MAC_PFC_PAUSE": "npu_chip_mac_",
    "CONTAINER_NPU": "container_npu_",
    "VIRTUAL_NPU": ("vnpu", "v_npu", "virtual", "slice"),
}


def load_metrics(
    address: str, port: int
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    url = f"http://{address}:{port}/metrics"
    try:
        text = urllib.request.urlopen(url, timeout=8).read().decode(
            "utf-8", "replace"
        )
    except Exception as exc:  # pragma: no cover - depends on field environment
        return None, f"{type(exc).__name__}: {exc}"

    names = set()
    counts: Counter[str] = Counter()
    label_keys: Dict[str, set[str]] = defaultdict(set)
    bdfs = set()
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        token = line.split(None, 1)[0]
        name = token.split("{", 1)[0]
        names.add(name)
        counts[name] += 1
        if "{" not in token:
            continue
        labels = token.split("{", 1)[1].rsplit("}", 1)[0]
        label_keys[name].update(
            re.findall(r"([A-Za-z_][A-Za-z0-9_]*)=", labels)
        )
        match = re.search(r'pcie_bus_info="([^"]+)"', labels, re.IGNORECASE)
        if match:
            bdfs.add(match.group(1))
    return {
        "names": names,
        "counts": counts,
        "label_keys": label_keys,
        "bdfs": sorted(bdfs),
    }, None


def node_address(node: Any) -> str:
    addresses = {
        item.type: item.address for item in (node.status.addresses or [])
    }
    return (
        addresses.get("InternalIP")
        or addresses.get("ExternalIP")
        or node.metadata.name
    )


def check_exact(metrics: Dict[str, Any], checks: Dict[str, str]) -> str:
    values = []
    for label, metric in checks.items():
        count = metrics["counts"].get(metric, 0)
        values.append(f"{label}={'YES' if count else 'NO'}(samples:{count})")
    return " ".join(values)


def check_prefixes(metrics: Dict[str, Any]) -> str:
    values = []
    for label, prefixes in PREFIX_CHECKS.items():
        if isinstance(prefixes, str):
            prefixes = (prefixes,)
        count = sum(
            sample_count
            for name, sample_count in metrics["counts"].items()
            if any(prefix in name.casefold() for prefix in prefixes)
        )
        values.append(f"{label}={'YES' if count else 'NO'}(samples:{count})")
    return " ".join(values)


def task_metadata(pods: list[Any]) -> None:
    resource_keys = set()
    metadata_keys = set()
    owner_kinds = set()
    priority_classes = set()
    constraints: Counter[str] = Counter()
    for pod in pods:
        for owner in pod.metadata.owner_references or []:
            if owner.kind:
                owner_kinds.add(owner.kind)
        for key in (pod.metadata.labels or {}):
            if TASK_PATTERN.search(key):
                metadata_keys.add("label:" + key)
        for key in (pod.metadata.annotations or {}):
            if TASK_PATTERN.search(key):
                metadata_keys.add("annotation:" + key)
        if pod.spec.priority_class_name:
            priority_classes.add(pod.spec.priority_class_name)
            constraints["priority_class"] += 1
        if pod.spec.node_selector:
            constraints["node_selector"] += 1
        if pod.spec.affinity:
            constraints["affinity"] += 1
        if pod.spec.tolerations:
            constraints["tolerations"] += 1
        for container in pod.spec.containers or []:
            for payload in (
                container.resources.requests or {},
                container.resources.limits or {},
            ):
                resource_keys.update(
                    key for key in payload if ACCELERATOR_PATTERN.search(key)
                )
    print(f"ACCELERATOR_RESOURCE_KEYS={sorted(resource_keys) or '-'}")
    print(f"TASK_METADATA_KEYS={sorted(metadata_keys) or '-'}")
    print(f"OWNER_KINDS={sorted(owner_kinds) or '-'}")
    print(f"PRIORITY_CLASSES={sorted(priority_classes) or '-'}")
    print(f"CONSTRAINT_USAGE={dict(constraints)}")


def relevant_crds() -> None:
    try:
        items = client.ApiextensionsV1Api().list_custom_resource_definition().items
        names = sorted(
            item.metadata.name
            for item in items
            if re.search(
                r"pytorch|tensorflow|tfjob|ray|volcano|job|npu|ascend|slo",
                item.metadata.name,
                re.IGNORECASE,
            )
        )
        print(f"RELEVANT_CRDS={names or '-'}")
    except Exception as exc:  # pragma: no cover - depends on RBAC
        print(f"RELEVANT_CRDS=UNAVAILABLE ({type(exc).__name__}: {exc})")


def host_probe(core: Any, pod: Any, bdfs: list[str]) -> str:
    script = r'''
psi=""
for field in cpu memory io; do
  if test -r "/proc/pressure/$field"; then
    psi="${psi}${field}:YES,"
  else
    psi="${psi}${field}:NO,"
  fi
done
numa_count=$(find /sys/devices/system/node -maxdepth 1 -type d -name 'node[0-9]*' 2>/dev/null | wc -l)
net_speed_count=$(find /sys/class/net -maxdepth 2 -name speed -readable 2>/dev/null | wc -l)
if test -r /proc/diskstats; then diskstats=YES; else diskstats=NO; fi
printf 'PSI=%s NUMA_NODES=%s NET_SPEED_FILES=%s DISKSTATS=%s\n' "$psi" "$numa_count" "$net_speed_count" "$diskstats"
'''
    safe_bdfs = [bdf for bdf in bdfs if re.fullmatch(r"[0-9A-Fa-f:.]+", bdf)]
    if safe_bdfs:
        script += "\nfound=0\ntotal=0\nfor bdf in " + " ".join(safe_bdfs) + r'''; do
  total=$((total + 1))
  if test -e "/sys/bus/pci/devices/$bdf"; then
    found=$((found + 1))
    numa=$(cat "/sys/bus/pci/devices/$bdf/numa_node" 2>/dev/null || printf '-')
    speed=$(cat "/sys/bus/pci/devices/$bdf/current_link_speed" 2>/dev/null || printf '-')
    width=$(cat "/sys/bus/pci/devices/$bdf/current_link_width" 2>/dev/null || printf '-')
    printf 'PCI_DEVICE=%s NUMA=%s CURRENT_SPEED=%s CURRENT_WIDTH=%s\n' "$bdf" "$numa" "$speed" "$width"
  fi
done
printf 'NPU_PCI_SYSFS=%s/%s\n' "$found" "$total"
'''
    return str(
        stream(
            core.connect_get_namespaced_pod_exec,
            name=pod.metadata.name,
            namespace=POD_NAMESPACE,
            container=pod.spec.containers[0].name,
            command=["sh", "-c", script],
            stderr=True,
            stdin=False,
            stdout=True,
            tty=False,
            _request_timeout=20,
        )
    ).strip()


def main() -> None:
    config.load_incluster_config()
    core = client.CoreV1Api()
    nodes = core.list_node().items
    pods = core.list_pod_for_all_namespaces().items

    npu_nodes = []
    addresses = {}
    print("========== KUBERNETES NODE RESOURCES ==========")
    for node in nodes:
        name = node.metadata.name
        address = node_address(node)
        addresses[name] = address
        resources = {
            key: str(value)
            for key, value in (node.status.capacity or {}).items()
            if ACCELERATOR_PATTERN.search(key)
        }
        if resources:
            npu_nodes.append(name)
        print(f"NODE={name} IP={address} ACCELERATOR_RESOURCES={resources or '-'}")

    print("\n========== POD RESOURCE AND TASK METADATA ==========")
    task_metadata(pods)
    relevant_crds()

    print("\n========== EXPORTER FIELD AVAILABILITY ==========")
    bdfs_by_node = {}
    for name in npu_nodes:
        address = addresses[name]
        node_metrics, error = load_metrics(address, NODE_EXPORTER_PORT)
        if error:
            print(f"NODE_EXPORTER NODE={name} ERROR={error}")
        else:
            numa_count = sum(
                count
                for metric, count in node_metrics["counts"].items()
                if metric.startswith("node_memory_numa_")
            )
            print(
                f"NODE_EXPORTER NODE={name} {check_exact(node_metrics, NODE_CHECKS)} "
                f"NUMA_MEMORY={'YES' if numa_count else 'NO'}(samples:{numa_count})"
            )

        npu_metrics, error = load_metrics(address, NPU_EXPORTER_PORT)
        if error:
            print(f"NPU_EXPORTER NODE={name} ERROR={error}")
            continue
        bdfs_by_node[name] = npu_metrics["bdfs"]
        label_metrics = (
            "npu_chip_info_process_info",
            "npu_chip_info_process_info_num",
            "npu_chip_info_hccs_bandwidth_info_total_rx",
            "npu_chip_info_hccs_bandwidth_info_rx_1",
            "npu_chip_optical_state",
        )
        label_summary = {
            metric: sorted(npu_metrics["label_keys"].get(metric, set()))
            for metric in label_metrics
            if metric in npu_metrics["names"]
        }
        print(
            f"NPU_EXPORTER NODE={name} DEVICE_BDFS={len(npu_metrics['bdfs'])} "
            f"{check_exact(npu_metrics, NPU_CHECKS)} {check_prefixes(npu_metrics)}"
        )
        print(f"NPU_EXPORTER_LABEL_KEYS NODE={name} VALUES={label_summary or '-'}")

    print("\n========== HOST FILE AND PCI TOPOLOGY ==========")
    exporter_pods = {
        pod.spec.node_name: pod
        for pod in pods
        if pod.metadata.namespace == POD_NAMESPACE
        and "node-exporter" in pod.metadata.name
        and pod.status.phase == "Running"
        and pod.spec.node_name
    }
    for name in npu_nodes:
        pod = exporter_pods.get(name)
        if pod is None:
            print(f"HOST_PROBE NODE={name} ERROR=node-exporter-pod-not-found")
            continue
        try:
            output = host_probe(core, pod, bdfs_by_node.get(name, []))
            print(f"HOST_PROBE NODE={name} POD={pod.metadata.name}\n{output}")
        except Exception as exc:  # pragma: no cover - depends on field environment
            print(f"HOST_PROBE NODE={name} ERROR={type(exc).__name__}: {exc}")

    print("\n========== END OF PROBE ==========")


if __name__ == "__main__":
    main()
