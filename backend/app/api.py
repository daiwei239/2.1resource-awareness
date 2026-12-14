from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Response

from app.services.snapshot_service import (
    ResourceSnapshotService,
    SnapshotUnavailableError,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _path_from_env(name: str, default: Path) -> Path:
    value = os.getenv(name)
    return Path(value).expanduser() if value else default


snapshot_service = ResourceSnapshotService(
    collection_config=_path_from_env(
        "RESOURCE_COLLECTION_CONFIG",
        PROJECT_ROOT / "collection-config.json",
    ),
    output_dir=_path_from_env(
        "RESOURCE_OUTPUT_DIR",
        PROJECT_ROOT / "outputs",
    ),
    history_file=_path_from_env(
        "RESOURCE_HISTORY_FILE",
        PROJECT_ROOT / "runtime" / "process-history.json",
    ),
    raw_output=_path_from_env(
        "RESOURCE_RAW_OUTPUT",
        PROJECT_ROOT / "outputs" / "SensedResourceState.json",
    ),
    adaptive_state_file=_path_from_env(
        "RESOURCE_ADAPTIVE_STATE_FILE",
        PROJECT_ROOT / "runtime" / "adaptive-sensing-state.json",
    ),
    refresh_interval_seconds=float(
        os.getenv("RESOURCE_API_REFRESH_INTERVAL_SECONDS", "5")
    ),
)


@asynccontextmanager
async def lifespan(_: FastAPI):
    snapshot_service.start()
    try:
        yield
    finally:
        snapshot_service.stop()


app = FastAPI(
    title="2.1 Resource Snapshot API",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get(
    "/api/v1/resources/snapshot/latest",
    summary="获取最近一次成功采集的完整资源快照",
)
def get_latest_resource_snapshot(response: Response) -> dict:
    try:
        snapshot = snapshot_service.latest()
    except SnapshotUnavailableError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    response.headers["X-Snapshot-Id"] = snapshot["snapshot_id"]
    response.headers["X-Snapshot-Age-Seconds"] = str(snapshot["age_seconds"])
    response.headers["Cache-Control"] = "no-store"
    return snapshot
