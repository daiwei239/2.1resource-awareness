from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


BACKEND_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG = BACKEND_DIR / "collection-config.json"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def compact_now() -> str:
    return datetime.now().strftime("%Y%m%d-%H%M%S")


def json_dump(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    temporary.replace(path)


def validate_environment(config_path: Path) -> dict[str, Any]:
    if not config_path.is_file():
        raise RuntimeError(f"采集配置不存在: {config_path}")
    try:
        payload = json.loads(config_path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"采集配置不是有效JSON: {exc}") from exc
    if not any(
        isinstance(item, dict) and item.get("type") == "kubernetes"
        for item in payload.get("interfaces", [])
    ):
        raise RuntimeError("采集配置缺少 kubernetes interface")

    command = [
        sys.executable,
        "-c",
        "import fastapi, uvicorn, pydantic, kubernetes, requests, "
        "prometheus_client, icmplib; print('dependencies-ok')",
    ]
    checked = subprocess.run(
        command,
        cwd=BACKEND_DIR,
        capture_output=True,
        text=True,
    )
    if checked.returncode != 0:
        raise RuntimeError(
            "Python依赖不完整，请先执行 "
            f"{sys.executable} -m pip install -r requirements.txt\n"
            + checked.stderr.strip()
        )
    return payload


def port_available(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        try:
            sock.bind((host, port))
        except OSError:
            return False
    return True


def request_snapshot(url: str, timeout: float) -> tuple[int, Optional[dict], str]:
    request = Request(url, headers={"Accept": "application/json"})
    try:
        with urlopen(request, timeout=timeout) as response:
            body = response.read().decode("utf-8")
            return int(response.status), json.loads(body), ""
    except HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            payload = json.loads(body)
        except json.JSONDecodeError:
            payload = None
        return int(exc.code), payload, body
    except (URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
        return 0, None, f"{type(exc).__name__}: {exc}"


def collection_plan(payload: Optional[dict]) -> dict[str, Any]:
    if not isinstance(payload, dict):
        return {}
    status = payload.get("refresh_status", {})
    plan_status = status.get("collection_plan", {}) if isinstance(status, dict) else {}
    plan = plan_status.get("last_plan", {}) if isinstance(plan_status, dict) else {}
    return plan if isinstance(plan, dict) else {}


def network_probe_status(payload: Optional[dict]) -> dict[str, Any]:
    if not isinstance(payload, dict):
        return {}
    refresh = payload.get("refresh_status", {})
    plan_status = refresh.get("collection_plan", {}) if isinstance(refresh, dict) else {}
    network = plan_status.get("network_probe", {}) if isinstance(plan_status, dict) else {}
    return network if isinstance(network, dict) else {}


def build_record(
    sequence: int,
    elapsed: float,
    duration: float,
    status_code: int,
    payload: Optional[dict],
    error: str,
) -> dict[str, Any]:
    adaptive = payload.get("adaptive_sensing", {}) if isinstance(payload, dict) else {}
    refresh = payload.get("refresh_status", {}) if isinstance(payload, dict) else {}
    plan = collection_plan(payload)
    network_probe = network_probe_status(payload)
    return {
        "sequence": sequence,
        "requested_at": utc_now(),
        "elapsed_seconds": round(elapsed, 3),
        "request_duration_seconds": round(duration, 6),
        "http_status": status_code,
        "snapshot_id": payload.get("snapshot_id") if isinstance(payload, dict) else None,
        "snapshot_time": payload.get("snapshot_time") if isinstance(payload, dict) else None,
        "snapshot_age_seconds": payload.get("age_seconds") if isinstance(payload, dict) else None,
        "collecting": refresh.get("collecting") if isinstance(refresh, dict) else None,
        "last_error": refresh.get("last_error") if isinstance(refresh, dict) else None,
        "refresh_sequence": refresh.get("refresh_sequence") if isinstance(refresh, dict) else None,
        "last_refresh_started_at": refresh.get("last_refresh_started_at") if isinstance(refresh, dict) else None,
        "last_refresh_completed_at": refresh.get("last_refresh_completed_at") if isinstance(refresh, dict) else None,
        "last_refresh_duration_seconds": refresh.get("last_refresh_duration_seconds") if isinstance(refresh, dict) else None,
        "last_refresh_successful": refresh.get("last_refresh_successful") if isinstance(refresh, dict) else None,
        "collection_mode": plan.get("mode"),
        "collection_reason": plan.get("reason"),
        "collected_resource_ids": plan.get("resource_ids", []),
        "collection_scopes": plan.get("scopes", []),
        "network_probe_running": network_probe.get("running"),
        "network_probe_resource_count": network_probe.get("resource_count"),
        "network_probe_last_started_at": network_probe.get("last_started_at"),
        "network_probe_last_completed_at": network_probe.get("last_completed_at"),
        "network_probe_last_error": network_probe.get("last_error"),
        "next_interval_seconds": (
            adaptive.get("next_interval_seconds") if isinstance(adaptive, dict) else None
        ),
        "changed_nodes": adaptive.get("changed_nodes", []) if isinstance(adaptive, dict) else [],
        "error": error or None,
    }


def snapshot_key(payload: Optional[dict]) -> Optional[tuple[str, str]]:
    if not isinstance(payload, dict):
        return None
    snapshot_id = payload.get("snapshot_id")
    snapshot_time = payload.get("snapshot_time")
    if not snapshot_id or not snapshot_time:
        return None
    return str(snapshot_id), str(snapshot_time)


def write_environment(result_dir: Path, args: argparse.Namespace) -> None:
    info = {
        "started_at": utc_now(),
        "duration_seconds": args.duration if args.samples is None else None,
        "target_unique_snapshot_count": args.samples,
        "sample_interval_seconds": args.interval,
        "request_timeout_seconds": args.request_timeout,
        "host": platform.node(),
        "platform": platform.platform(),
        "python": sys.version,
        "python_executable": sys.executable,
        "backend_dir": str(BACKEND_DIR),
        "config": str(args.config.resolve()),
    }
    try:
        revision = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=BACKEND_DIR,
            capture_output=True,
            text=True,
            timeout=5,
        )
        if revision.returncode == 0:
            info["git_revision"] = revision.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    json_dump(result_dir / "environment.json", info)
    shutil.copy2(args.config, result_dir / "collection-config.used.json")


def summarize(records: list[dict[str, Any]], started_at: str, finished_at: str) -> dict[str, Any]:
    successful = [item for item in records if item["http_status"] == 200]
    unique_records = [item for item in successful if item.get("is_new_snapshot")]
    durations = [
        item["request_duration_seconds"]
        for item in records
        if isinstance(item.get("request_duration_seconds"), (int, float))
    ]
    successful_durations = [
        item["request_duration_seconds"]
        for item in successful
        if isinstance(item.get("request_duration_seconds"), (int, float))
    ]
    snapshot_ids = [item["snapshot_id"] for item in unique_records if item["snapshot_id"]]
    refresh_durations = [
        float(item["last_refresh_duration_seconds"])
        for item in unique_records
        if isinstance(item.get("last_refresh_duration_seconds"), (int, float))
    ]
    snapshot_intervals = []
    previous_snapshot_time: Optional[datetime] = None
    for item in unique_records:
        raw_time = item.get("snapshot_time")
        if not isinstance(raw_time, str):
            continue
        try:
            parsed = datetime.fromisoformat(raw_time.replace("Z", "+00:00"))
        except ValueError:
            continue
        if previous_snapshot_time is not None:
            snapshot_intervals.append(
                max(0.0, (parsed - previous_snapshot_time).total_seconds())
            )
        previous_snapshot_time = parsed

    modes: dict[str, int] = {}
    for item in unique_records:
        mode = str(item.get("collection_mode") or "unknown")
        modes[mode] = modes.get(mode, 0) + 1
    network_starts = {
        item["network_probe_last_started_at"]
        for item in successful
        if item.get("network_probe_last_started_at")
    }
    network_completions = {
        item["network_probe_last_completed_at"]
        for item in successful
        if item.get("network_probe_last_completed_at")
    }
    duplicate_count = max(0, len(successful) - len(unique_records))
    return {
        "started_at": started_at,
        "finished_at": finished_at,
        "request_count": len(records),
        "successful_request_count": len(successful),
        "failed_request_count": len(records) - len(successful),
        "unique_snapshot_count": len(unique_records),
        "duplicate_successful_response_count": duplicate_count,
        "duplicate_successful_response_ratio": (
            round(duplicate_count / len(successful), 6) if successful else None
        ),
        "first_snapshot_id": snapshot_ids[0] if snapshot_ids else None,
        "last_snapshot_id": snapshot_ids[-1] if snapshot_ids else None,
        "collection_mode_observations": modes,
        "network_probe": {
            "start_count": len(network_starts),
            "completion_count": len(network_completions),
            "running_observation_count": sum(
                item.get("network_probe_running") is True for item in successful
            ),
            "errors": sorted(
                {
                    str(item["network_probe_last_error"])
                    for item in successful
                    if item.get("network_probe_last_error")
                }
            ),
        },
        "request_duration_seconds": {
            "min": min(durations) if durations else None,
            "average": round(sum(durations) / len(durations), 6) if durations else None,
            "max": max(durations) if durations else None,
        },
        "successful_request_duration_seconds": {
            "min": min(successful_durations) if successful_durations else None,
            "average": (
                round(sum(successful_durations) / len(successful_durations), 6)
                if successful_durations
                else None
            ),
            "max": max(successful_durations) if successful_durations else None,
        },
        "snapshot_interval_seconds": {
            "min": min(snapshot_intervals) if snapshot_intervals else None,
            "average": (
                round(sum(snapshot_intervals) / len(snapshot_intervals), 6)
                if snapshot_intervals
                else None
            ),
            "max": max(snapshot_intervals) if snapshot_intervals else None,
        },
        "collection_duration_seconds": {
            "min": min(refresh_durations) if refresh_durations else None,
            "average": (
                round(sum(refresh_durations) / len(refresh_durations), 6)
                if refresh_durations
                else None
            ),
            "max": max(refresh_durations) if refresh_durations else None,
        },
        "service_errors": sorted(
            {
                str(item["last_error"] or item["error"])
                for item in records
                if item.get("last_error") or item.get("error")
            }
        ),
    }


def make_archive(result_dir: Path) -> Path:
    archive = result_dir.parent / f"{result_dir.name}.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        tar.add(result_dir, arcname=result_dir.name)
    return archive


def run_test(args: argparse.Namespace) -> int:
    validate_environment(args.config)
    if args.validate_only:
        print("环境、依赖和采集配置检查通过。")
        return 0
    if not port_available(args.host, args.port):
        raise RuntimeError(f"监听地址 {args.host}:{args.port} 已被占用")

    result_root = args.result_root.resolve()
    result_dir = result_root / f"resource-test-{compact_now()}"
    snapshots_dir = result_dir / "snapshots"
    runtime_dir = result_dir / "runtime"
    outputs_dir = result_dir / "outputs"
    snapshots_dir.mkdir(parents=True)
    runtime_dir.mkdir(parents=True)
    outputs_dir.mkdir(parents=True)
    write_environment(result_dir, args)

    env = os.environ.copy()
    env.update(
        {
            "PYTHONUNBUFFERED": "1",
            "RESOURCE_COLLECTION_CONFIG": str(args.config.resolve()),
            "RESOURCE_OUTPUT_DIR": str(outputs_dir),
            "RESOURCE_HISTORY_FILE": str(runtime_dir / "process-history.json"),
            "RESOURCE_ADAPTIVE_STATE_FILE": str(runtime_dir / "adaptive-sensing-state.json"),
            "RESOURCE_RAW_OUTPUT": str(outputs_dir / "SensedResourceState.json"),
        }
    )
    log_path = result_dir / "service.log"
    log_file = log_path.open("w", encoding="utf-8")
    command = [
        sys.executable,
        "-m",
        "uvicorn",
        "app.api:app",
        "--host",
        args.host,
        "--port",
        str(args.port),
        "--workers",
        "1",
        "--log-level",
        "info",
    ]
    process = subprocess.Popen(
        command,
        cwd=BACKEND_DIR,
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
    )
    url_host = "127.0.0.1" if args.host in ("0.0.0.0", "::") else args.host
    url = f"http://{url_host}:{args.port}/api/v1/resources/snapshot/latest"
    records: list[dict[str, Any]] = []
    started_at = utc_now()
    start = time.monotonic()
    next_sample = start
    sequence = 0
    successful_request_count = 0
    unique_snapshot_count = 0
    snapshot_sequences: dict[tuple[str, str], int] = {}
    interrupted = False
    fatal_error: Optional[str] = None

    def stop_requested(_signum: int, _frame: Any) -> None:
        nonlocal interrupted
        interrupted = True

    previous_sigint = signal.signal(signal.SIGINT, stop_requested)
    previous_sigterm = signal.signal(signal.SIGTERM, stop_requested)
    print(f"测试已启动: {url}")
    if args.samples is not None:
        estimated_seconds = args.samples * args.interval
        print(
            f"计划保存 {args.samples} 条唯一新快照，每 {args.interval:.1f} 秒请求一次，"
            f"预计至少运行 {estimated_seconds:.0f} 秒。"
        )
    else:
        print(f"计划运行 {args.duration:.0f} 秒，每 {args.interval:.1f} 秒采样一次。")
    print(f"实时日志: {log_path}")
    try:
        while not interrupted and (
            unique_snapshot_count < args.samples
            if args.samples is not None
            else time.monotonic() - start < args.duration
        ):
            if process.poll() is not None:
                fatal_error = f"API服务提前退出，退出码: {process.returncode}"
                break
            now = time.monotonic()
            if now < next_sample:
                time.sleep(min(next_sample - now, 0.5))
                continue
            request_start = time.monotonic()
            status_code, payload, error = request_snapshot(url, args.request_timeout)
            request_duration = time.monotonic() - request_start
            elapsed = time.monotonic() - start
            sequence += 1
            record = build_record(
                sequence,
                elapsed,
                request_duration,
                status_code,
                payload,
                error,
            )
            if status_code == 200 and payload is not None:
                successful_request_count += 1
            key = snapshot_key(payload) if status_code == 200 else None
            is_new_snapshot = key is not None and key not in snapshot_sequences
            if is_new_snapshot and key is not None:
                unique_snapshot_count += 1
                snapshot_sequences[key] = unique_snapshot_count
            record["is_new_snapshot"] = is_new_snapshot
            record["unique_snapshot_sequence"] = (
                snapshot_sequences.get(key) if key is not None else None
            )
            records.append(record)
            with (result_dir / "requests.jsonl").open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(record, ensure_ascii=False) + "\n")
            if is_new_snapshot and payload is not None:
                json_dump(
                    snapshots_dir / f"snapshot-{unique_snapshot_count:04d}.json",
                    payload,
                )
            print(
                f"[{elapsed:7.1f}s] HTTP {status_code or '-':>3} "
                f"耗时={request_duration:.3f}s "
                f"快照={record['snapshot_id'] or '-'} "
                f"模式={record['collection_mode'] or '-'} "
                f"成功请求={successful_request_count} "
                f"唯一快照={unique_snapshot_count}"
            )
            next_sample += args.interval
            if next_sample < time.monotonic():
                next_sample = time.monotonic()
    finally:
        signal.signal(signal.SIGINT, previous_sigint)
        signal.signal(signal.SIGTERM, previous_sigterm)
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        log_file.close()

    finished_at = utc_now()
    summary = summarize(records, started_at, finished_at)
    summary["interrupted"] = interrupted
    summary["fatal_error"] = fatal_error
    json_dump(result_dir / "summary.json", summary)
    archive = make_archive(result_dir)
    print(f"测试完成，成功请求 {summary['successful_request_count']}/{summary['request_count']} 次。")
    print(f"结果目录: {result_dir}")
    print(f"请拉取这个压缩包: {archive}")
    return 0 if summary["successful_request_count"] > 0 and not fatal_error else 2


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="运行资源感知API并收集现场测试数据（默认5分钟）。"
    )
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--duration", type=float, default=300.0)
    parser.add_argument(
        "--samples",
        type=int,
        default=None,
        help="保存指定数量的唯一新快照；重复snapshot_id/snapshot_time不计数也不重复保存",
    )
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--request-timeout", type=float, default=10.0)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18080)
    parser.add_argument(
        "--result-root",
        type=Path,
        default=BACKEND_DIR / "test-results",
    )
    parser.add_argument("--validate-only", action="store_true")
    args = parser.parse_args()
    if args.duration <= 0 or args.interval <= 0 or args.request_timeout <= 0:
        parser.error("duration、interval 和 request-timeout 必须大于0")
    if args.samples is not None and args.samples <= 0:
        parser.error("samples 必须大于0")
    if not 1 <= args.port <= 65535:
        parser.error("port 必须在1到65535之间")
    return args


if __name__ == "__main__":
    try:
        raise SystemExit(run_test(parse_args()))
    except Exception as exc:
        print(f"测试失败: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(1)
