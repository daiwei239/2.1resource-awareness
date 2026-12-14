from __future__ import annotations

import argparse
import csv
import html
import json
import math
import tarfile
import tempfile
from collections import Counter
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Iterator, Optional


def parse_time(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def numeric(value: Any) -> Optional[float]:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        return float(value)
    return None


def mean(values: Iterable[Any]) -> Optional[float]:
    valid = [value for item in values if (value := numeric(item)) is not None]
    return round(sum(valid) / len(valid), 6) if valid else None


def maximum(values: Iterable[Any]) -> Optional[float]:
    valid = [value for item in values if (value := numeric(item)) is not None]
    return max(valid) if valid else None


def total(values: Iterable[Any]) -> Optional[float]:
    valid = [value for item in values if (value := numeric(item)) is not None]
    return round(sum(valid), 6) if valid else None


def percentile(values: Iterable[Any], quantile: float) -> Optional[float]:
    ordered = sorted(
        value for item in values if (value := numeric(item)) is not None
    )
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


def metric_stats(values: Iterable[Any]) -> dict[str, Optional[float]]:
    valid = [value for item in values if (value := numeric(item)) is not None]
    return {
        "min": round(min(valid), 6) if valid else None,
        "average": round(sum(valid) / len(valid), 6) if valid else None,
        "p50": round(percentile(valid, 0.50), 6) if valid else None,
        "p95": round(percentile(valid, 0.95), 6) if valid else None,
        "p99": round(percentile(valid, 0.99), 6) if valid else None,
        "max": round(max(valid), 6) if valid else None,
    }


@contextmanager
def open_result(path: Path) -> Iterator[Path]:
    path = path.resolve()
    if path.is_dir():
        yield path
        return
    if not path.is_file() or not (
        path.name.endswith(".tar.gz") or path.suffix == ".tgz"
    ):
        raise RuntimeError(f"输入必须是测试结果目录或tar.gz压缩包: {path}")

    with tempfile.TemporaryDirectory(prefix="resource-sensing-analysis-") as temp:
        destination = Path(temp).resolve()
        with tarfile.open(path, "r:gz") as archive:
            for member in archive.getmembers():
                if member.issym() or member.islnk():
                    raise RuntimeError("压缩包包含不允许的符号链接")
                target = (destination / member.name).resolve()
                if destination not in target.parents and target != destination:
                    raise RuntimeError("压缩包包含越界路径")
            try:
                archive.extractall(destination, filter="data")
            except TypeError:
                # Python 3.9 does not expose the extraction filter argument.
                archive.extractall(destination)
        candidates = [
            item.parent
            for item in destination.rglob("requests.jsonl")
            if item.is_file()
        ]
        if len(candidates) != 1:
            raise RuntimeError("压缩包中必须包含一个且仅一个测试结果目录")
        yield candidates[0]


def read_requests(root: Path) -> list[dict[str, Any]]:
    path = root / "requests.jsonl"
    if not path.is_file():
        raise RuntimeError(f"缺少请求记录: {path}")
    records = []
    seen: dict[tuple[str, str], int] = {}
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"requests.jsonl第{line_number}行不是有效JSON") from exc
        key = snapshot_key(record)
        is_new = key is not None and key not in seen
        if is_new and key is not None:
            seen[key] = len(seen) + 1
        record.setdefault("is_new_snapshot", is_new)
        record.setdefault("unique_snapshot_sequence", seen.get(key) if key else None)
        records.append(record)
    return records


def snapshot_key(payload: dict[str, Any]) -> Optional[tuple[str, str]]:
    snapshot_id = payload.get("snapshot_id")
    snapshot_time = payload.get("snapshot_time")
    if not snapshot_id or not snapshot_time:
        return None
    return str(snapshot_id), str(snapshot_time)


def read_snapshots(root: Path) -> list[dict[str, Any]]:
    snapshot_dir = root / "snapshots"
    if not snapshot_dir.is_dir():
        raise RuntimeError(f"缺少快照目录: {snapshot_dir}")
    unique: dict[tuple[str, str], dict[str, Any]] = {}
    for path in sorted(snapshot_dir.glob("snapshot-*.json")):
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            continue
        if not isinstance(payload.get("resource_state"), dict):
            continue
        key = snapshot_key(payload)
        if key is not None:
            unique.setdefault(key, payload)
    return sorted(
        unique.values(),
        key=lambda item: (
            parse_time(item.get("snapshot_time")).timestamp()
            if parse_time(item.get("snapshot_time")) is not None
            else float("inf")
        ),
    )


def first_number(mapping: dict[str, Any], *keys: str) -> Optional[float]:
    for key in keys:
        value = numeric(mapping.get(key))
        if value is not None:
            return value
    return None


def extract_rows(
    snapshots: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    snapshot_rows: list[dict[str, Any]] = []
    node_rows: list[dict[str, Any]] = []
    device_rows: list[dict[str, Any]] = []
    first_time = parse_time(snapshots[0].get("snapshot_time")) if snapshots else None
    previous_time: Optional[datetime] = None

    for index, snapshot in enumerate(snapshots, 1):
        snapshot_time = parse_time(snapshot.get("snapshot_time"))
        elapsed = (
            max(0.0, (snapshot_time - first_time).total_seconds())
            if snapshot_time is not None and first_time is not None
            else float(index - 1)
        )
        interval = (
            max(0.0, (snapshot_time - previous_time).total_seconds())
            if snapshot_time is not None and previous_time is not None
            else None
        )
        previous_time = snapshot_time or previous_time
        nodes = (
            snapshot.get("resource_state", {})
            .get("payload", {})
            .get("nodes", [])
        )
        snapshot_rows.append(
            {
                "snapshot_sequence": index,
                "snapshot_id": snapshot.get("snapshot_id"),
                "snapshot_time": snapshot.get("snapshot_time"),
                "elapsed_seconds": round(elapsed, 6),
                "snapshot_interval_seconds": round(interval, 6) if interval is not None else None,
                "node_count": len(nodes) if isinstance(nodes, list) else 0,
            }
        )
        if not isinstance(nodes, list):
            continue
        for node in nodes:
            if not isinstance(node, dict):
                continue
            cpu = node.get("cpu", {}) if isinstance(node.get("cpu"), dict) else {}
            accelerator = (
                node.get("accelerator", {})
                if isinstance(node.get("accelerator"), dict)
                else {}
            )
            memory = node.get("memory", {}) if isinstance(node.get("memory"), dict) else {}
            network = node.get("network", {}) if isinstance(node.get("network"), dict) else {}
            dynamic = node.get("dynamic_state", {}) if isinstance(node.get("dynamic_state"), dict) else {}
            energy = node.get("energy_state", {}) if isinstance(node.get("energy_state"), dict) else {}
            reliability = node.get("reliability_state", {}) if isinstance(node.get("reliability_state"), dict) else {}
            devices = [item for item in accelerator.get("devices", []) if isinstance(item, dict)]
            npu_utilization = first_number(
                accelerator,
                "accelerator_utilization",
                "accelerator_overall_utilization",
            )
            if npu_utilization is None:
                npu_utilization = mean(
                    item.get("utilization", item.get("overall_utilization"))
                    for item in devices
                )
            node_rows.append(
                {
                    "snapshot_sequence": index,
                    "snapshot_id": snapshot.get("snapshot_id"),
                    "snapshot_time": snapshot.get("snapshot_time"),
                    "elapsed_seconds": round(elapsed, 6),
                    "node_id": node.get("node_id"),
                    "node_status": node.get("node_status"),
                    "cpu_utilization": first_number(cpu, "cpu_utilization"),
                    "cpu_available_cores": first_number(cpu, "cpu_available_cores"),
                    "memory_available_gb": first_number(memory, "memory_available_gb"),
                    "npu_device_count": len(devices),
                    "npu_available_count": first_number(accelerator, "accelerator_available_count"),
                    "npu_utilization": npu_utilization,
                    "npu_aicore_utilization": first_number(accelerator, "accelerator_aicore_utilization"),
                    "npu_temperature_celsius": first_number(accelerator, "accelerator_temperature") or maximum(item.get("temperature") for item in devices),
                    "npu_power_w": first_number(energy, "power_current_w") or total(item.get("power_w") for item in devices),
                    "npu_memory_used_gb": total(item.get("memory_used_gb") for item in devices),
                    "npu_memory_free_gb": first_number(accelerator, "accelerator_memory_available_gb") or total(item.get("memory_free_gb") for item in devices),
                    "npu_health_status": accelerator.get("accelerator_health_status"),
                    "npu_network_status": accelerator.get("accelerator_network_status"),
                    "packet_loss_rate": first_number(network, "packet_loss_rate"),
                    "load_1min": first_number(dynamic, "load_1min"),
                    "running_task_count": first_number(dynamic, "running_task_count"),
                    "availability_score": first_number(dynamic, "availability_score"),
                    "risk_score": first_number(reliability, "risk_score"),
                }
            )
            for device in devices:
                device_rows.append(
                    {
                        "snapshot_sequence": index,
                        "snapshot_id": snapshot.get("snapshot_id"),
                        "snapshot_time": snapshot.get("snapshot_time"),
                        "elapsed_seconds": round(elapsed, 6),
                        "node_id": node.get("node_id"),
                        "device_id": device.get("device_id"),
                        "source_device_id": device.get("source_device_id"),
                        "physical_card_id": device.get("physical_card_id"),
                        "die_index_on_card": device.get("die_index_on_card"),
                        "utilization": first_number(device, "utilization", "overall_utilization"),
                        "aicore_utilization": first_number(device, "aicore_utilization"),
                        "temperature_celsius": first_number(device, "temperature"),
                        "hbm_temperature_celsius": first_number(device, "hbm_temperature"),
                        "power_w": first_number(device, "power_w"),
                        "memory_total_gb": first_number(device, "memory_total_gb"),
                        "memory_used_gb": first_number(device, "memory_used_gb"),
                        "memory_free_gb": first_number(device, "memory_free_gb"),
                        "memory_utilization": first_number(device, "memory_utilization"),
                        "process_count": first_number(device, "process_count"),
                        "health_status": device.get("health_status"),
                        "network_status": device.get("network_status"),
                    }
                )
    return snapshot_rows, node_rows, device_rows


def csv_value(value: Any) -> Any:
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return value


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        path.write_text("", encoding="utf-8-sig")
        return
    fieldnames = list(rows[0])
    for row in rows[1:]:
        for key in row:
            if key not in fieldnames:
                fieldnames.append(key)
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({key: csv_value(row.get(key)) for key in fieldnames})


def analyze(root: Path, output_dir: Path) -> dict[str, Any]:
    requests = read_requests(root)
    snapshots = read_snapshots(root)
    snapshot_rows, node_rows, device_rows = extract_rows(snapshots)
    successful = [item for item in requests if item.get("http_status") == 200]
    unique_keys = {snapshot_key(item) for item in successful if snapshot_key(item)}
    collection_observations: dict[tuple[Any, Any], float] = {}
    for item in successful:
        duration = numeric(item.get("last_refresh_duration_seconds"))
        key = (item.get("refresh_sequence"), item.get("last_refresh_completed_at"))
        if duration is not None and key != (None, None):
            collection_observations[key] = duration

    summary = {
        "source_result": str(root),
        "request_count": len(requests),
        "successful_request_count": len(successful),
        "failed_request_count": len(requests) - len(successful),
        "http_status_counts": dict(sorted(Counter(str(item.get("http_status")) for item in requests).items())),
        "unique_snapshot_count": len(snapshots),
        "unique_snapshot_count_from_requests": len(unique_keys),
        "duplicate_successful_response_count": max(0, len(successful) - len(unique_keys)),
        "duplicate_successful_response_ratio": (
            round((len(successful) - len(unique_keys)) / len(successful), 6)
            if successful
            else None
        ),
        "node_ids": sorted({str(row["node_id"]) for row in node_rows if row.get("node_id")}),
        "collection_mode_counts": dict(sorted(Counter(str(item.get("collection_mode") or "unknown") for item in successful if item.get("is_new_snapshot")).items())),
        "request_duration_ms": metric_stats(
            numeric(item.get("request_duration_seconds")) * 1000
            for item in requests
            if numeric(item.get("request_duration_seconds")) is not None
        ),
        "successful_request_duration_ms": metric_stats(
            numeric(item.get("request_duration_seconds")) * 1000
            for item in successful
            if numeric(item.get("request_duration_seconds")) is not None
        ),
        "snapshot_age_seconds": metric_stats(item.get("snapshot_age_seconds") for item in successful),
        "snapshot_interval_seconds": metric_stats(row.get("snapshot_interval_seconds") for row in snapshot_rows),
        "collection_duration_seconds": metric_stats(collection_observations.values()),
        "errors": sorted(
            {
                str(item.get("last_error") or item.get("error"))
                for item in requests
                if item.get("last_error") or item.get("error")
            }
        ),
    }
    output_dir.mkdir(parents=True, exist_ok=True)
    write_csv(output_dir / "request_metrics.csv", requests)
    write_csv(output_dir / "snapshot_metrics.csv", snapshot_rows)
    write_csv(output_dir / "node_metrics.csv", node_rows)
    write_csv(output_dir / "device_metrics.csv", device_rows)
    (output_dir / "analysis_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    (output_dir / "report.html").write_text(
        render_html(summary, requests, snapshot_rows, node_rows),
        encoding="utf-8",
    )
    return summary


def chart_points(rows: Iterable[dict[str, Any]], value_key: str, series_key: Optional[str] = None) -> list[dict[str, Any]]:
    points = []
    for row in rows:
        x = numeric(row.get("elapsed_seconds"))
        y = numeric(row.get(value_key))
        if x is None or y is None:
            continue
        points.append(
            {
                "x": x,
                "y": y,
                "series": str(row.get(series_key) or value_key) if series_key else value_key,
            }
        )
    return points


def display(value: Any, unit: str = "") -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.3f}{unit}"
    return f"{value}{unit}"


def render_html(
    summary: dict[str, Any],
    requests: list[dict[str, Any]],
    snapshot_rows: list[dict[str, Any]],
    node_rows: list[dict[str, Any]],
) -> str:
    request_points = []
    for item in requests:
        elapsed = numeric(item.get("elapsed_seconds"))
        duration = numeric(item.get("request_duration_seconds"))
        if elapsed is not None and duration is not None:
            request_points.append({"x": elapsed, "y": duration * 1000, "series": "API响应"})
    charts = {
        "requestLatency": request_points,
        "snapshotInterval": chart_points(snapshot_rows, "snapshot_interval_seconds"),
        "snapshotAge": chart_points(requests, "snapshot_age_seconds"),
        "collectionDuration": [
            {
                "x": numeric(item.get("elapsed_seconds")),
                "y": numeric(item.get("last_refresh_duration_seconds")),
                "series": "采集耗时",
            }
            for item in requests
            if item.get("is_new_snapshot")
            and numeric(item.get("elapsed_seconds")) is not None
            and numeric(item.get("last_refresh_duration_seconds")) is not None
        ],
        "cpu": chart_points(node_rows, "cpu_utilization", "node_id"),
        "npu": chart_points(node_rows, "npu_utilization", "node_id"),
        "power": chart_points(node_rows, "npu_power_w", "node_id"),
        "hbm": chart_points(node_rows, "npu_memory_used_gb", "node_id"),
    }
    encoded = json.dumps(charts, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    request_stats = summary["request_duration_ms"]
    interval_stats = summary["snapshot_interval_seconds"]
    age_stats = summary["snapshot_age_seconds"]
    collection_stats = summary["collection_duration_seconds"]
    cards = [
        ("API请求", summary["request_count"], "次"),
        ("成功请求", summary["successful_request_count"], "次"),
        ("唯一快照", summary["unique_snapshot_count"], "份"),
        ("重复响应率", (summary.get("duplicate_successful_response_ratio") or 0) * 100, "%"),
        ("API P95", request_stats.get("p95"), "ms"),
        ("快照间隔均值", interval_stats.get("average"), "s"),
        ("快照年龄 P95", age_stats.get("p95"), "s"),
        ("采集耗时 P95", collection_stats.get("p95"), "s"),
    ]
    card_html = "".join(
        f'<div class="stat"><span>{html.escape(label)}</span><strong>{html.escape(display(value, unit))}</strong></div>'
        for label, value, unit in cards
    )
    errors = summary.get("errors") or []
    error_html = (
        "<ul>" + "".join(f"<li>{html.escape(str(item))}</li>" for item in errors) + "</ul>"
        if errors
        else '<p class="ok">没有记录到服务错误。</p>'
    )
    request_table_rows = "".join(
        "<tr>"
        f"<td>{html.escape(str(item.get('sequence') or ''))}</td>"
        f"<td>{html.escape(str(item.get('requested_at') or ''))}</td>"
        f"<td>{html.escape(str(item.get('http_status') or '-'))}</td>"
        f"<td>{html.escape(display((numeric(item.get('request_duration_seconds')) or 0) * 1000))}</td>"
        f"<td>{html.escape(str(item.get('snapshot_id') or '-'))}</td>"
        f"<td>{'是' if item.get('is_new_snapshot') else '否'}</td>"
        f"<td>{html.escape(display(item.get('snapshot_age_seconds')))}</td>"
        "</tr>"
        for item in requests
    )
    nodes = ", ".join(summary.get("node_ids") or []) or "-"
    return f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>API调用飞行记录器</title>
<style>
:root{{--bg:#07111f;--panel:#101d2f;--line:#263a52;--text:#e9f2ff;--muted:#95a9c3;--cyan:#38d9c4;--blue:#5b8cff;--orange:#ffb454}}
*{{box-sizing:border-box}} body{{margin:0;background:radial-gradient(circle at 15% 0,#14304a 0,transparent 35%),var(--bg);color:var(--text);font:14px/1.5 "Microsoft YaHei",system-ui,sans-serif;font-variant-numeric:tabular-nums}}
main{{max-width:1400px;margin:auto;padding:28px}} h1{{font-size:31px;letter-spacing:-.03em;margin:0 0 6px}} h2{{font-size:17px;margin:0 0 14px}} .eyebrow{{color:var(--cyan);font:700 11px/1.2 "Cascadia Mono",Consolas,monospace;letter-spacing:.18em;margin-bottom:9px}} .sub{{color:var(--muted);margin-bottom:22px}}
.stats{{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin-bottom:18px}} .stat,.panel{{background:linear-gradient(145deg,rgba(20,38,60,.96),rgba(12,25,42,.96));border:1px solid var(--line);border-radius:14px;box-shadow:0 12px 32px rgba(0,0,0,.22)}}
.stat{{padding:16px}} .stat span{{display:block;color:var(--muted);font-size:12px}} .stat strong{{display:block;font-size:24px;margin-top:5px;color:var(--cyan)}}
.grid{{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}} .panel{{padding:17px;min-height:320px}} .wide{{grid-column:1/-1;min-height:auto}} .chart{{width:100%;height:255px}} .ok{{color:var(--cyan)}} ul{{color:#ffcf91}} code{{color:var(--cyan)}}
.table-wrap{{max-height:440px;overflow:auto;border:1px solid var(--line);border-radius:10px}} table{{width:100%;border-collapse:collapse;font:12px/1.45 "Cascadia Mono",Consolas,monospace}} th{{position:sticky;top:0;background:#17283d;color:#b8c9dd;text-align:left}} th,td{{padding:8px 10px;border-bottom:1px solid #22364d;white-space:nowrap}} tr:hover td{{background:#14253a}}
@media(max-width:850px){{.grid{{grid-template-columns:1fr}}.wide{{grid-column:auto}}}}
</style></head><body><main>
<div class="eyebrow">RESOURCE SENSING / API FLIGHT RECORDER</div><h1>API调用飞行记录器</h1><div class="sub">逐次复盘接口耗时与快照新鲜度 · 节点：{html.escape(nodes)} · 原始结果：{html.escape(str(summary.get('source_result')))}</div>
<section class="stats">{card_html}</section>
<section class="grid">
<div class="panel"><h2>API响应耗时（ms）</h2><div id="requestLatency" class="chart"></div></div>
<div class="panel"><h2>唯一快照生成间隔（s）</h2><div id="snapshotInterval" class="chart"></div></div>
<div class="panel wide"><h2>每次API请求明细</h2><div class="table-wrap"><table><thead><tr><th>序号</th><th>请求时间</th><th>HTTP</th><th>耗时(ms)</th><th>快照ID</th><th>新快照</th><th>快照年龄(s)</th></tr></thead><tbody>{request_table_rows}</tbody></table></div></div>
<div class="panel"><h2>API返回快照年龄（s）</h2><div id="snapshotAge" class="chart"></div></div>
<div class="panel"><h2>资源采集耗时（s）</h2><div id="collectionDuration" class="chart"></div></div>
<div class="panel"><h2>CPU利用率（%）</h2><div id="cpu" class="chart"></div></div>
<div class="panel"><h2>NPU利用率（%）</h2><div id="npu" class="chart"></div></div>
<div class="panel"><h2>NPU功耗（W）</h2><div id="power" class="chart"></div></div>
<div class="panel"><h2>NPU HBM已用（GB）</h2><div id="hbm" class="chart"></div></div>
<div class="panel wide"><h2>错误记录</h2>{error_html}</div>
</section></main>
<script>
const charts={encoded}; const palette=['#38d9c4','#5b8cff','#ffb454','#f56ca0','#b28cff','#7ee787'];
function draw(id,points){{const host=document.getElementById(id);if(!points.length){{host.innerHTML='<p style="color:#95a9c3">没有可用数据</p>';return}}const W=900,H=250,p={{l:54,r:18,t:18,b:34}};const xs=points.map(d=>d.x),ys=points.map(d=>d.y);let xmin=Math.min(...xs),xmax=Math.max(...xs),ymin=Math.min(...ys),ymax=Math.max(...ys);if(xmax===xmin)xmax=xmin+1;if(ymax===ymin){{ymin=Math.max(0,ymin-1);ymax+=1}}const sx=x=>p.l+(x-xmin)/(xmax-xmin)*(W-p.l-p.r),sy=y=>H-p.b-(y-ymin)/(ymax-ymin)*(H-p.t-p.b);const groups={{}};points.forEach(d=>(groups[d.series]??=[]).push(d));let svg=`<svg viewBox="0 0 ${{W}} ${{H}}" width="100%" height="100%">`;for(let i=0;i<=4;i++){{const y=p.t+i*(H-p.t-p.b)/4;const v=ymax-i*(ymax-ymin)/4;svg+=`<line x1="${{p.l}}" y1="${{y}}" x2="${{W-p.r}}" y2="${{y}}" stroke="#263a52"/><text x="${{p.l-8}}" y="${{y+4}}" text-anchor="end" fill="#95a9c3" font-size="11">${{v.toFixed(1)}}</text>`}}svg+=`<text x="${{p.l}}" y="${{H-8}}" fill="#95a9c3" font-size="11">${{xmin.toFixed(1)}}s</text><text x="${{W-p.r}}" y="${{H-8}}" text-anchor="end" fill="#95a9c3" font-size="11">${{xmax.toFixed(1)}}s</text>`;Object.entries(groups).forEach(([name,data],idx)=>{{data.sort((a,b)=>a.x-b.x);const color=palette[idx%palette.length];svg+=`<path d="${{data.map((d,i)=>(i?'L':'M')+sx(d.x).toFixed(1)+','+sy(d.y).toFixed(1)).join(' ')}}" fill="none" stroke="${{color}}" stroke-width="2"/>`;data.forEach(d=>svg+=`<circle cx="${{sx(d.x)}}" cy="${{sy(d.y)}}" r="2.5" fill="${{color}}"><title>${{name}} · ${{d.x.toFixed(2)}}s · ${{d.y.toFixed(3)}}</title></circle>`);svg+=`<text x="${{p.l+idx*150}}" y="13" fill="${{color}}" font-size="11">● ${{name}}</text>`}});host.innerHTML=svg+'</svg>'}}
Object.entries(charts).forEach(([id,points])=>draw(id,points));
</script></body></html>"""


def default_output_path(input_path: Path) -> Path:
    name = input_path.name
    if name.endswith(".tar.gz"):
        name = name[:-7]
    elif name.endswith(".tgz"):
        name = name[:-4]
    return input_path.resolve().parent / f"{name}-analysis"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="将堡垒机资源感知测试目录或tar.gz转换为本地CSV和HTML报告。"
    )
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=None)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    output_dir = (args.output or default_output_path(args.input)).resolve()
    with open_result(args.input) as root:
        summary = analyze(root, output_dir)
    print(f"分析完成：{summary['unique_snapshot_count']}份唯一快照，{summary['request_count']}次API请求。")
    print(f"HTML报告: {output_dir / 'report.html'}")
    print(f"CSV目录: {output_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
