"""Run the original collector API and restore simulator bindings after restarts."""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time

LOG = logging.getLogger("guangdong-collector")
STOP = threading.Event()
ROOT = Path(__file__).resolve().parents[2]


def prepare() -> bool:
    result = subprocess.run(
        ["/usr/bin/node", str(Path(__file__).with_name("prepare-connection.mjs"))],
        capture_output=True, text=True, timeout=40, check=True,
    )
    return bool(json.loads(result.stdout)["changed"])


def start_api() -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "collector_asgi:app",
         "--app-dir", str(Path(__file__).parent), "--host", "127.0.0.1",
         "--port", os.environ.get("COLLECTOR_PORT", "8000"), "--workers", "1",
         "--root-path", "/collector"],
        cwd=ROOT / "backend",
    )


def stop_api(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def prune_outputs() -> None:
    """Retain a bounded set of completed batches; never remove the current batch."""
    output = Path(os.environ["RESOURCE_OUTPUT_DIR"])
    keep = max(2, int(os.environ.get("COLLECTOR_RETAIN_BATCHES", "2000")))
    batches = sorted((path for path in output.glob("RS-*") if path.is_dir()), reverse=True)
    import shutil
    for path in batches[keep:]:
        if path.parent.resolve() != output.resolve() or path.is_symlink():
            continue
        shutil.rmtree(path)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: STOP.set())
    while not STOP.is_set():
        try:
            prepare()
            break
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            LOG.warning("Waiting for simulator connection: %s", exc)
            STOP.wait(5)
    if STOP.is_set():
        return 0
    process = start_api()
    next_prune = time.monotonic() + 600
    try:
        while not STOP.wait(10):
            if process.poll() is not None:
                return process.returncode or 1
            try:
                if prepare():
                    LOG.info("Simulator connection changed; restarting collector with regenerated configuration")
                    stop_api(process)
                    process = start_api()
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                LOG.warning("Simulator connection temporarily unavailable: %s", exc)
            if time.monotonic() >= next_prune:
                try:
                    prune_outputs()
                except OSError:
                    LOG.exception("Could not prune old completed batches")
                next_prune = time.monotonic() + 600
    finally:
        stop_api(process)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
