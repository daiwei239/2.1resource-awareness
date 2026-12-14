from __future__ import annotations

"""Scientific-style visualization for resource-sensing experiment results.

The public ``show`` function accepts either an extracted test-result directory or
the corresponding ``.tar.gz`` archive.  Matplotlib is imported lazily so that
collecting resources on a bastion host does not require visualization packages.
"""

import argparse
import json
import math
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Optional

from analyze_sensing_results import open_result, parse_time, read_requests, read_snapshots


NODE_REQUIRED_FIELDS = (
    ("node_id",),
    ("node_status",),
    ("cpu", "cpu_runtime_utilization"),
    ("cpu", "cpu_runtime_observed_at"),
    ("cpu", "cpu_schedulable_available_cores"),
    ("memory", "memory_runtime_available_gb"),
    ("memory", "memory_runtime_utilization"),
    ("memory", "memory_runtime_observed_at"),
    ("accelerator", "accelerator_k8s_unallocated_count"),
    ("accelerator", "managed_pool_total_count"),
    ("accelerator", "managed_pool_compute_busy_count"),
    ("accelerator", "managed_pool_compute_idle_count"),
    ("accelerator", "observed_at"),
    ("accelerator", "devices"),
)

DEVICE_REQUIRED_FIELDS = (
    ("device_id",),
    ("source_device_id",),
    ("physical_card_id",),
    ("die_index_on_card",),
    ("utilization",),
    ("aicore_utilization",),
    ("memory_total_gb",),
    ("memory_used_gb",),
    ("memory_free_gb",),
    ("health_status",),
    ("network_status",),
    ("process_attached",),
    ("compute_busy",),
    ("compute_idle",),
    ("managed_by_scheduler",),
)


def _number(value: Any) -> Optional[float]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _percentile(values: Iterable[Any], quantile: float) -> Optional[float]:
    ordered = sorted(value for item in values if (value := _number(item)) is not None)
    if not ordered:
        return None
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    weight = position - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


def _mean(values: Iterable[Any]) -> Optional[float]:
    valid = [value for item in values if (value := _number(item)) is not None]
    return sum(valid) / len(valid) if valid else None


def _value(mapping: Any, path: tuple[str, ...]) -> Any:
    current = mapping
    for key in path:
        if not isinstance(current, dict) or key not in current:
            return None
        current = current[key]
    return current


def _nodes(snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    value = snapshot.get("resource_state", {}).get("payload", {}).get("nodes", [])
    return [node for node in value if isinstance(node, dict)] if isinstance(value, list) else []


def _elapsed_seconds(value: Any, start: Optional[datetime], fallback: float) -> float:
    timestamp = parse_time(value)
    if timestamp is None or start is None:
        return fallback
    return max(0.0, (timestamp - start).total_seconds())


def _load_config(root: Path) -> dict[str, Any]:
    path = root / "collection-config.used.json"
    if not path.is_file():
        return {}
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def _expected_resources(
    config: dict[str, Any], snapshots: list[dict[str, Any]]
) -> dict[str, int]:
    pool = config.get("managed_resource_pool", {})
    included = pool.get("included_node_names", []) if isinstance(pool, dict) else []
    included = [str(item) for item in included if item]
    overrides = config.get("node_profile_overrides", {})
    overrides = overrides if isinstance(overrides, dict) else {}

    physical_cards = 0
    dies = 0
    for node_name in included:
        node_config = overrides.get(node_name, {})
        accelerator = (
            node_config.get("accelerator", {}) if isinstance(node_config, dict) else {}
        )
        card_count = int(_number(accelerator.get("physical_card_total_count")) or 0)
        units_per_card = int(
            _number(accelerator.get("allocation_units_per_physical_card")) or 0
        )
        physical_cards += card_count
        dies += card_count * units_per_card

    observed_nodes = observed_cards = observed_dies = 0
    for snapshot in snapshots:
        nodes = _nodes(snapshot)
        cards = 0
        device_count = 0
        for node in nodes:
            devices = node.get("accelerator", {}).get("devices", [])
            devices = [item for item in devices if isinstance(item, dict)]
            device_count += len(devices)
            cards += len(
                {
                    str(item.get("physical_card_id"))
                    for item in devices
                    if item.get("physical_card_id") is not None
                }
            )
        observed_nodes = max(observed_nodes, len(nodes))
        observed_cards = max(observed_cards, cards)
        observed_dies = max(observed_dies, device_count)

    return {
        "nodes": len(included) or observed_nodes,
        "physical_cards": physical_cards or observed_cards,
        "npu_dies": dies or observed_dies,
    }


def _coverage(actual: int, expected: int) -> float:
    if expected <= 0:
        return 100.0 if actual == 0 else 0.0
    return min(100.0, actual / expected * 100.0)


def _field_completeness(nodes: list[dict[str, Any]]) -> float:
    complete = total = 0
    for node in nodes:
        for path in NODE_REQUIRED_FIELDS:
            total += 1
            complete += _value(node, path) is not None
        devices = node.get("accelerator", {}).get("devices", [])
        for device in devices if isinstance(devices, list) else []:
            if not isinstance(device, dict):
                continue
            for path in DEVICE_REQUIRED_FIELDS:
                total += 1
                complete += _value(device, path) is not None
    return complete / total * 100.0 if total else 0.0


def _internal_consistency(nodes: list[dict[str, Any]]) -> float:
    passed = total = 0
    for node in nodes:
        accelerator = node.get("accelerator", {})
        accelerator = accelerator if isinstance(accelerator, dict) else {}
        devices = accelerator.get("devices", [])
        devices = [item for item in devices if isinstance(item, dict)]
        managed_total = _number(accelerator.get("managed_pool_total_count"))
        busy = _number(accelerator.get("managed_pool_compute_busy_count"))
        idle = _number(accelerator.get("managed_pool_compute_idle_count"))
        attached = _number(accelerator.get("managed_pool_process_attached_count"))
        unattached = _number(accelerator.get("managed_pool_unattached_count"))
        k8s_unallocated = _number(accelerator.get("accelerator_k8s_unallocated_count"))

        checks: list[bool] = []
        if managed_total is not None:
            checks.append(int(managed_total) == len(devices))
        if managed_total is not None and busy is not None and idle is not None:
            checks.append(abs(busy + idle - managed_total) < 1e-9)
        if managed_total is not None and attached is not None and unattached is not None:
            checks.append(abs(attached + unattached - managed_total) < 1e-9)
        if managed_total is not None and k8s_unallocated is not None:
            checks.append(0 <= k8s_unallocated <= managed_total)

        card_map: dict[str, set[int]] = {}
        mapping_valid = bool(devices)
        for device in devices:
            card = device.get("physical_card_id")
            die = device.get("die_index_on_card")
            if card is None or not isinstance(die, int):
                mapping_valid = False
                continue
            card_map.setdefault(str(card), set()).add(die)
        mapping_valid = mapping_valid and all(indices == {0, 1} for indices in card_map.values())
        checks.append(mapping_valid)

        total += len(checks)
        passed += sum(checks)
    return passed / total * 100.0 if total else 0.0


def build_scientific_dataset(
    requests: list[dict[str, Any]],
    snapshots: list[dict[str, Any]],
    config: dict[str, Any],
) -> dict[str, Any]:
    """Convert raw records into plotting series and reproducible metrics."""

    request_start = parse_time(requests[0].get("requested_at")) if requests else None
    request_rows = []
    for index, record in enumerate(requests):
        elapsed = _number(record.get("elapsed_seconds"))
        if elapsed is None:
            elapsed = _elapsed_seconds(record.get("requested_at"), request_start, float(index))
        duration = _number(record.get("request_duration_seconds"))
        request_rows.append(
            {
                "elapsed_seconds": elapsed,
                "duration_ms": duration * 1000.0 if duration is not None else None,
                "status": record.get("http_status"),
                "snapshot_age_seconds": _number(record.get("snapshot_age_seconds")),
            }
        )

    expected = _expected_resources(config, snapshots)
    snapshot_start = parse_time(snapshots[0].get("snapshot_time")) if snapshots else None
    previous_time: Optional[datetime] = None
    snapshot_rows = []
    node_series: dict[str, list[dict[str, Any]]] = {}
    die_series: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for index, snapshot in enumerate(snapshots):
        timestamp = parse_time(snapshot.get("snapshot_time"))
        elapsed = _elapsed_seconds(snapshot.get("snapshot_time"), snapshot_start, float(index))
        interval = (
            max(0.0, (timestamp - previous_time).total_seconds())
            if timestamp is not None and previous_time is not None
            else None
        )
        previous_time = timestamp or previous_time
        nodes = _nodes(snapshot)
        card_count = 0
        die_count = 0
        npu_ages = []
        for node in nodes:
            accelerator = node.get("accelerator", {})
            accelerator = accelerator if isinstance(accelerator, dict) else {}
            devices = accelerator.get("devices", [])
            devices = [item for item in devices if isinstance(item, dict)]
            die_count += len(devices)
            card_count += len(
                {
                    str(item.get("physical_card_id"))
                    for item in devices
                    if item.get("physical_card_id") is not None
                }
            )
            sample_age = _number(accelerator.get("sample_age_seconds"))
            if sample_age is None and timestamp is not None:
                observed_at = parse_time(accelerator.get("observed_at"))
                if observed_at is not None:
                    sample_age = max(0.0, (timestamp - observed_at).total_seconds())
            if sample_age is not None:
                npu_ages.append(sample_age)

            cpu = node.get("cpu", {}) if isinstance(node.get("cpu"), dict) else {}
            memory = (
                node.get("memory", {}) if isinstance(node.get("memory"), dict) else {}
            )
            node_id = str(node.get("node_id") or "unknown")
            node_series.setdefault(node_id, []).append(
                {
                    "elapsed_seconds": elapsed,
                    "cpu_runtime_utilization": _number(
                        cpu.get("cpu_runtime_utilization", cpu.get("cpu_utilization"))
                    ),
                    "memory_runtime_utilization": _number(
                        memory.get("memory_runtime_utilization")
                    ),
                    "npu_hbm_used_gb": sum(
                        value
                        for device in devices
                        if (value := _number(device.get("memory_used_gb"))) is not None
                    ),
                    "npu_utilization": _mean(
                        device.get("utilization", device.get("overall_utilization"))
                        for device in devices
                    ),
                }
            )
            for device in devices:
                source_device_id = str(
                    device.get("source_device_id", device.get("device_id", "unknown"))
                )
                die_series.setdefault(node_id, {}).setdefault(
                    source_device_id, []
                ).append(
                    {
                        "elapsed_seconds": elapsed,
                        "physical_card_id": device.get("physical_card_id"),
                        "die_index_on_card": device.get("die_index_on_card"),
                        "utilization": _number(
                            device.get("utilization", device.get("overall_utilization"))
                        ),
                        "hbm_used_gb": _number(device.get("memory_used_gb")),
                        "process_count": _number(device.get("process_count")),
                        "compute_busy": device.get("compute_busy"),
                    }
                )

        coverage = {
            "nodes": _coverage(len(nodes), expected["nodes"]),
            "physical_cards": _coverage(card_count, expected["physical_cards"]),
            "npu_dies": _coverage(die_count, expected["npu_dies"]),
        }
        snapshot_rows.append(
            {
                "elapsed_seconds": elapsed,
                "interval_seconds": interval,
                "npu_age_seconds": _mean(npu_ages),
                "resource_coverage_percent": min(coverage.values()),
                "field_completeness_percent": _field_completeness(nodes),
                "internal_consistency_percent": _internal_consistency(nodes),
                **{f"{key}_coverage_percent": value for key, value in coverage.items()},
            }
        )

    successful = sum(row["status"] == 200 for row in request_rows)
    latencies = [row["duration_ms"] for row in request_rows if row["duration_ms"] is not None]
    intervals = [row["interval_seconds"] for row in snapshot_rows if row["interval_seconds"] is not None]
    ages = [row["snapshot_age_seconds"] for row in request_rows if row["snapshot_age_seconds"] is not None]
    npu_ages = [row["npu_age_seconds"] for row in snapshot_rows if row["npu_age_seconds"] is not None]
    accuracy = {
        "resource_coverage_percent": _mean(row["resource_coverage_percent"] for row in snapshot_rows),
        "node_coverage_percent": _mean(row["nodes_coverage_percent"] for row in snapshot_rows),
        "physical_card_coverage_percent": _mean(row["physical_cards_coverage_percent"] for row in snapshot_rows),
        "npu_die_coverage_percent": _mean(row["npu_dies_coverage_percent"] for row in snapshot_rows),
        "required_field_completeness_percent": _mean(row["field_completeness_percent"] for row in snapshot_rows),
        "internal_consistency_percent": _mean(row["internal_consistency_percent"] for row in snapshot_rows),
    }
    metrics = {
        "requests": len(request_rows),
        "successful_requests": successful,
        "request_success_rate_percent": successful / len(request_rows) * 100.0 if request_rows else 0.0,
        "unique_snapshots": len(snapshot_rows),
        "expected_resources": expected,
        "accuracy": accuracy,
        "api_latency_ms": {
            "mean": _mean(latencies),
            "p50": _percentile(latencies, 0.50),
            "p95": _percentile(latencies, 0.95),
            "p99": _percentile(latencies, 0.99),
            "max": max(latencies) if latencies else None,
        },
        "snapshot_interval_seconds": {
            "mean": _mean(intervals),
            "p95": _percentile(intervals, 0.95),
            "max": max(intervals) if intervals else None,
        },
        "api_snapshot_age_seconds": {
            "mean": _mean(ages),
            "p95": _percentile(ages, 0.95),
            "max": max(ages) if ages else None,
        },
        "npu_sample_age_seconds": {
            "mean": _mean(npu_ages),
            "p95": _percentile(npu_ages, 0.95),
            "max": max(npu_ages) if npu_ages else None,
        },
        "http_status_counts": dict(sorted(Counter(str(row["status"]) for row in request_rows).items())),
    }
    return {
        "requests": request_rows,
        "snapshots": snapshot_rows,
        "nodes": node_series,
        "dies": die_series,
        "metrics": metrics,
    }


def _rolling_mean(values: list[Optional[float]], window: int = 15) -> list[Optional[float]]:
    result: list[Optional[float]] = []
    for index in range(len(values)):
        start = max(0, index - window + 1)
        result.append(_mean(values[start : index + 1]))
    return result


def _save_metrics(path: Path, metrics: dict[str, Any]) -> None:
    path.write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")


def _die_sort_key(item: tuple[str, Any]) -> tuple[int, str]:
    device_id = item[0]
    try:
        return int(device_id), device_id
    except ValueError:
        return 10**9, device_id


def _render_die_load_figure(
    plt: Any,
    dataset: dict[str, Any],
    destination: Path,
) -> tuple[Any, Path, Path]:
    """Render one HBM time-series panel per node at Die resolution."""

    node_items = sorted(dataset["dies"].items())
    if not node_items:
        raise RuntimeError("No per-Die measurements are available in the snapshots.")

    all_hbm = [
        value
        for _, dies in node_items
        for rows in dies.values()
        for row in rows
        if (value := _number(row.get("hbm_used_gb"))) is not None
    ]
    hbm_max = max(1.0, max(all_hbm, default=0.0))

    figure, axes = plt.subplots(
        len(node_items),
        1,
        figsize=(12.2, max(6.8, 3.45 * len(node_items))),
        sharex=True,
        sharey=True,
        squeeze=False,
    )
    figure.subplots_adjust(
        left=0.08,
        right=0.98,
        bottom=0.17,
        top=0.86,
        hspace=0.34,
    )
    figure.suptitle(
        "每个NPU Die的HBM占用变化",
        fontsize=15,
        fontweight="semibold",
        y=0.978,
    )
    figure.text(
        0.5,
        0.938,
        "颜色区分物理卡，实线和虚线区分同一张物理卡上的两个Die",
        ha="center",
        color="#555555",
        fontsize=9,
    )

    card_colors = [plt.get_cmap("tab10")(index) for index in range(8)]
    line_styles = {0: "-", 1: "--"}
    for row_index, (node_id, dies) in enumerate(node_items):
        ordered_dies = sorted(dies.items(), key=_die_sort_key)
        axis = axes[row_index, 0]
        for device_id, rows in ordered_dies:
            representative = rows[-1] if rows else {}
            card_value = representative.get("physical_card_id")
            die_value = representative.get("die_index_on_card")
            try:
                card_index = int(card_value)
            except (TypeError, ValueError):
                card_index = 0
            try:
                die_index = int(die_value)
            except (TypeError, ValueError):
                die_index = 0
            x_values = []
            y_values = []
            for item in rows:
                x = _number(item.get("elapsed_seconds"))
                y = _number(item.get("hbm_used_gb"))
                if x is None or y is None:
                    continue
                x_values.append(x)
                y_values.append(y)
            axis.plot(
                x_values,
                y_values,
                color=card_colors[card_index % len(card_colors)],
                linestyle=line_styles.get(die_index, ":"),
                linewidth=1.35,
                alpha=0.88,
            )
        axis.set_title(f"{node_id}：16个可调度NPU Die")
        axis.set_ylabel("HBM已用容量（GB）")
        axis.set_ylim(0.0, hbm_max * 1.08)
        axis.grid(axis="x", visible=False)
        axis.grid(axis="y", visible=True, alpha=0.25)
    axes[-1, 0].set_xlabel("测试运行时间（秒）")

    from matplotlib.lines import Line2D

    card_handles = [
        Line2D([0], [0], color=card_colors[index], linewidth=2, label=f"物理卡 {index}")
        for index in range(8)
    ]
    die_handles = [
        Line2D([0], [0], color="#333333", linestyle="-", linewidth=1.5, label="Die 0（实线）"),
        Line2D([0], [0], color="#333333", linestyle="--", linewidth=1.5, label="Die 1（虚线）"),
    ]
    figure.legend(
        handles=card_handles + die_handles,
        loc="lower center",
        bbox_to_anchor=(0.5, 0.035),
        ncol=5,
        frameon=False,
    )
    png_path = destination / "sensing-per-die-load.png"
    pdf_path = destination / "sensing-per-die-load.pdf"
    figure.savefig(png_path, dpi=300)
    figure.savefig(pdf_path)
    return figure, png_path, pdf_path


def show(
    input_path: str | Path,
    output_dir: str | Path | None = None,
    *,
    display: bool = True,
) -> dict[str, Any]:
    """Render a publication-style sensing overview and optionally display it.

    Returns a dictionary containing the generated PNG/PDF/JSON paths and the
    underlying metrics, which makes the function convenient for notebooks and
    automated experiment pipelines.
    """

    try:
        import matplotlib

        if not display:
            matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib import font_manager
        from matplotlib.ticker import PercentFormatter
    except ImportError as exc:
        raise RuntimeError(
            "Matplotlib is required for local visualization. Install it with "
            "'python -m pip install -r requirements-visualization.txt'."
        ) from exc

    input_path = Path(input_path).resolve()
    destination = (
        Path(output_dir).resolve()
        if output_dir is not None
        else Path(__file__).resolve().parent.parent / "results"
    )
    destination.mkdir(parents=True, exist_ok=True)

    with open_result(input_path) as root:
        requests = read_requests(root)
        snapshots = read_snapshots(root)
        config = _load_config(root)
    if not requests or not snapshots:
        raise RuntimeError("The result must contain request records and valid snapshots.")
    dataset = build_scientific_dataset(requests, snapshots, config)
    metrics = dataset["metrics"]

    colors = ("#0072B2", "#D55E00", "#009E73", "#CC79A7", "#E69F00", "#56B4E9")
    available_fonts = {font.name for font in font_manager.fontManager.ttflist}
    chinese_font = next(
        (
            name
            for name in (
                "Microsoft YaHei",
                "Source Han Sans CN",
                "Noto Sans CJK SC",
                "SimHei",
                "WenQuanYi Micro Hei",
            )
            if name in available_fonts
        ),
        "DejaVu Sans",
    )
    with plt.rc_context(
        {
            "font.family": chinese_font,
            "font.size": 9,
            "axes.titlesize": 10,
            "axes.titleweight": "semibold",
            "axes.labelsize": 9,
            "axes.linewidth": 0.8,
            "axes.grid": True,
            "axes.axisbelow": True,
            "grid.alpha": 0.24,
            "grid.linewidth": 0.6,
            "legend.frameon": False,
            "legend.fontsize": 8,
            "lines.linewidth": 1.35,
            "savefig.bbox": "tight",
            "axes.unicode_minus": False,
        }
    ):
        generated_figures: dict[str, dict[str, Path]] = {}
        open_figures = []

        def save_figure(figure: Any, key: str, stem: str) -> None:
            png = destination / f"{stem}.png"
            pdf = destination / f"{stem}.pdf"
            figure.savefig(png, dpi=300)
            figure.savefig(pdf)
            generated_figures[key] = {"png": png, "pdf": pdf}
            open_figures.append(figure)

        request_rows = dataset["requests"]
        request_x = [row["elapsed_seconds"] for row in request_rows]
        request_y = [row["duration_ms"] for row in request_rows]
        success_x = [x for x, row in zip(request_x, request_rows) if row["status"] == 200 and row["duration_ms"] is not None]
        success_y = [row["duration_ms"] for row in request_rows if row["status"] == 200 and row["duration_ms"] is not None]
        failed_x = [x for x, row in zip(request_x, request_rows) if row["status"] != 200 and row["duration_ms"] is not None]
        failed_y = [row["duration_ms"] for row in request_rows if row["status"] != 200 and row["duration_ms"] is not None]

        figure, axis = plt.subplots(figsize=(9.2, 5.2))
        axis.scatter(success_x, success_y, s=7, alpha=0.34, color=colors[0], label="HTTP 200")
        if failed_x:
            axis.scatter(failed_x, failed_y, s=28, marker="x", color=colors[1], label="非200请求")
        rolling = _rolling_mean(request_y, 15)
        axis.plot(request_x, rolling, color=colors[1], label="15次请求移动平均")
        p95 = metrics["api_latency_ms"]["p95"]
        if p95 is not None:
            axis.axhline(p95, color="#555555", linestyle="--", linewidth=1, label=f"P95 = {p95:.1f} 毫秒")
        axis.set(title="API响应耗时", xlabel="测试运行时间（秒）", ylabel="响应耗时（毫秒）")
        axis.legend(ncol=2, loc="upper right")
        figure.tight_layout(pad=1.2)
        save_figure(figure, "api_response_latency", "01-api-response-latency")

        figure, axis = plt.subplots(figsize=(8.4, 5.2))
        latency_sorted = sorted(value for value in request_y if value is not None)
        ecdf = [(index + 1) / len(latency_sorted) for index in range(len(latency_sorted))]
        axis.step(latency_sorted, ecdf, where="post", color=colors[0])
        for quantile, color in (("p50", colors[2]), ("p95", colors[1]), ("p99", colors[3])):
            value = metrics["api_latency_ms"][quantile]
            if value is not None:
                axis.axvline(value, color=color, linestyle="--", linewidth=1, label=f"{quantile.upper()} = {value:.1f} 毫秒")
        axis.yaxis.set_major_formatter(PercentFormatter(1.0))
        axis.set(title="API响应耗时经验累积分布", xlabel="响应耗时（毫秒）", ylabel="累计概率")
        axis.legend(loc="lower right")
        figure.tight_layout(pad=1.2)
        save_figure(figure, "api_latency_ecdf", "02-api-latency-ecdf")

        snapshot_rows = dataset["snapshots"]
        snapshot_x = [row["elapsed_seconds"] for row in snapshot_rows if row["interval_seconds"] is not None]
        snapshot_y = [row["interval_seconds"] for row in snapshot_rows if row["interval_seconds"] is not None]
        figure, axis = plt.subplots(figsize=(9.2, 5.2))
        axis.scatter(snapshot_x, snapshot_y, s=8, alpha=0.42, color=colors[0])
        axis.plot(snapshot_x, _rolling_mean(snapshot_y, 15), color=colors[1], label="15个快照移动平均")
        axis.axhline(1.0, color="#555555", linestyle="--", linewidth=1, label="1秒目标间隔")
        interval_p95 = metrics["snapshot_interval_seconds"]["p95"]
        if interval_p95 is not None:
            axis.text(0.99, 0.94, f"P95 = {interval_p95:.2f} 秒", transform=axis.transAxes, ha="right", va="top")
        axis.set(title="有效快照更新间隔", xlabel="测试运行时间（秒）", ylabel="快照间隔（秒）")
        axis.legend(loc="lower right")
        figure.tight_layout(pad=1.2)
        save_figure(figure, "snapshot_update_interval", "03-snapshot-update-interval")

        figure, axis = plt.subplots(figsize=(9.2, 5.2))
        age_x = [row["elapsed_seconds"] for row in request_rows if row["snapshot_age_seconds"] is not None]
        age_y = [row["snapshot_age_seconds"] for row in request_rows if row["snapshot_age_seconds"] is not None]
        npu_age_x = [row["elapsed_seconds"] for row in snapshot_rows if row["npu_age_seconds"] is not None]
        npu_age_y = [row["npu_age_seconds"] for row in snapshot_rows if row["npu_age_seconds"] is not None]
        axis.plot(age_x, _rolling_mean(age_y, 15), color=colors[0], label="API快照年龄")
        axis.plot(npu_age_x, _rolling_mean(npu_age_y, 15), color=colors[1], label="NPU采样数据年龄")
        axis.set(title="感知数据新鲜度", xlabel="测试运行时间（秒）", ylabel="数据年龄（秒）")
        axis.legend(loc="upper right")
        figure.tight_layout(pad=1.2)
        save_figure(figure, "data_freshness", "04-data-freshness")

        accuracy = metrics["accuracy"]
        labels = ("节点覆盖率", "物理卡覆盖率", "NPU Die覆盖率", "必需字段完整率", "内部一致率")
        values = (
            accuracy["node_coverage_percent"],
            accuracy["physical_card_coverage_percent"],
            accuracy["npu_die_coverage_percent"],
            accuracy["required_field_completeness_percent"],
            accuracy["internal_consistency_percent"],
        )
        values = [float(value or 0.0) for value in values]
        figure, axis = plt.subplots(figsize=(8.8, 5.3))
        bars = axis.bar(labels, values, color=(colors[0], colors[0], colors[0], colors[2], colors[3]), alpha=0.86)
        axis.set_ylim(0, 105)
        axis.yaxis.set_major_formatter(PercentFormatter())
        for bar, value in zip(bars, values):
            axis.text(bar.get_x() + bar.get_width() / 2, min(value + 1.2, 103.0), f"{value:.3f}%", ha="center", va="bottom", fontsize=8)
        axis.tick_params(axis="x", rotation=8)
        axis.set(title="资源感知结构完整性与内部一致性", ylabel="完整性／一致性比例")
        figure.text(
            0.5,
            0.018,
            "说明：该图评价结构完整性和逻辑一致性，不代表与硬件仪表对比后的测量误差。",
            ha="center",
            color="#555555",
            fontsize=8,
        )
        figure.tight_layout(rect=(0, 0.06, 1, 1), pad=1.2)
        save_figure(figure, "structural_accuracy", "05-structural-accuracy")

        figure, axis = plt.subplots(figsize=(9.2, 5.4))
        secondary = axis.twinx()
        for index, (node_id, rows) in enumerate(sorted(dataset["nodes"].items())):
            node_x = [row["elapsed_seconds"] for row in rows]
            cpu_y = [row["cpu_runtime_utilization"] for row in rows]
            hbm_y = [row["npu_hbm_used_gb"] for row in rows]
            color = colors[index % len(colors)]
            axis.plot(node_x, _rolling_mean(cpu_y, 15), color=color, label=f"{node_id} CPU利用率")
            secondary.plot(node_x, _rolling_mean(hbm_y, 15), color=color, linestyle="--", alpha=0.75, label=f"{node_id} NPU HBM")
        axis.set(title="节点资源负载变化", xlabel="测试运行时间（秒）", ylabel="CPU利用率（%）")
        secondary.set_ylabel("NPU HBM已用容量（GB）")
        handles_1, labels_1 = axis.get_legend_handles_labels()
        handles_2, labels_2 = secondary.get_legend_handles_labels()
        axis.legend(handles_1 + handles_2, labels_1 + labels_2, ncol=2, loc="upper right")
        figure.tight_layout(pad=1.2)
        save_figure(figure, "node_workload", "06-node-workload")

        metrics_path = destination / "scientific-metrics.json"
        _save_metrics(metrics_path, metrics)
        die_figure, die_png_path, die_pdf_path = _render_die_load_figure(
            plt, dataset, destination
        )
        if display:
            plt.show()
        for figure in open_figures:
            plt.close(figure)
        plt.close(die_figure)

    return {
        "figures": generated_figures,
        "die_png": die_png_path,
        "die_pdf": die_pdf_path,
        "metrics": metrics_path,
        "summary": metrics,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Render publication-style Matplotlib figures from sensing test results."
    )
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument(
        "--show",
        action="store_true",
        help="Open an interactive window after saving PNG and PDF files.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    result = show(args.input, args.output, display=args.show)
    for name, paths in result["figures"].items():
        print(f"{name} PNG: {paths['png']}")
        print(f"{name} PDF: {paths['pdf']}")
    print(f"每Die HBM PNG: {result['die_png']}")
    print(f"每Die HBM PDF: {result['die_pdf']}")
    print(f"统计指标: {result['metrics']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
