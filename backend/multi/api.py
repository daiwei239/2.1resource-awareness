from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Response

from app.services.multi_cluster_snapshot_service import (
    MultiClusterSnapshotService,
)


MULTI_ROOT = Path(__file__).resolve().parent


def _registry_path() -> Path:
    configured = os.getenv("RESOURCE_MULTI_CLUSTER_CONFIG")
    if configured:
        return Path(configured).expanduser()
    return MULTI_ROOT / "multi-cluster-config.json"


multi_cluster_service = MultiClusterSnapshotService(_registry_path())


@asynccontextmanager
async def lifespan(_: FastAPI):
    multi_cluster_service.start()
    try:
        yield
    finally:
        multi_cluster_service.stop()


app = FastAPI(
    title="2.1 Multi-Cluster Resource Snapshot API",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get(
    "/api/v1/resources/clusters/snapshots/latest",
    summary="获取所有已配置集群的最新完整资源快照",
)
def get_latest_multi_cluster_snapshots(response: Response) -> dict:
    result = multi_cluster_service.latest_all()
    response.headers["X-Cluster-Count"] = str(result["cluster_count"])
    response.headers["X-Available-Cluster-Count"] = str(
        result["available_cluster_count"]
    )
    response.headers["Cache-Control"] = "no-store"
    if result["available_cluster_count"] == 0:
        raise HTTPException(
            status_code=503,
            detail={
                "message": "No cluster has a complete resource snapshot yet",
                "clusters": result["clusters"],
            },
        )
    return result
