"""Use the original complete pipeline for a simulator without Kubernetes Watch."""
import os
import logging
import threading
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import HTTPException, Request
from fastapi.responses import FileResponse
from pydantic import BaseModel, ConfigDict, Field

from app import api as original_api
from app.services.snapshot_service import ResourceSnapshotService
from run import run
from simulation_tests import SimulationTests, TestRunError
from isolated_exec import install as isolate_exec_clients

isolate_exec_clients()

tests = SimulationTests(
    Path(os.environ['RESOURCE_OUTPUT_DIR']).parent / 'simulation-tests',
    os.environ['SIMULATOR_SESSION_ID'],
    os.environ.get('SIMULATOR_BASE_URL', 'http://127.0.0.1:8765'),
)


def run_and_record(**kwargs):
    try:
        outputs = run(**kwargs)
    except Exception as error:
        try:
            tests.record_error(error)
        except OSError:
            logging.exception('Could not record test collection error')
        raise
    try:
        tests.record(outputs, Path(kwargs['output_dir']))
    except Exception as error:
        logging.exception('Could not record simulation test snapshot')
        try:
            tests.record_error(error)
        except OSError:
            logging.exception('Could not update test error metadata')
    return outputs

# Reuse the existing routes and background-service contract. A full input pass
# refreshes Kubernetes reservations as well as metrics on every sampling cycle.
# No collector adapter, schema, normalizer, or output code is replaced.
configured = original_api.snapshot_service
service_lock = threading.RLock()
shutting_down = False


def make_service(test_run=None):
    directory = tests.directory / test_run['id'] if test_run else None
    return ResourceSnapshotService(
        collection_config=configured.collection_config,
        output_dir=directory / 'snapshots' if directory else configured.output_dir,
        history_file=directory / 'runtime' / 'process-history.json' if directory else configured.history_file,
        raw_output=configured.raw_output,
        refresh_interval_seconds=configured.refresh_interval_seconds,
        adaptive_state_file=directory / 'runtime' / 'adaptive-sensing-state.json' if directory else Path(os.environ['RESOURCE_ADAPTIVE_STATE_FILE']),
        runner=run_and_record,
    )


def resume_continuous_collection(test_run):
    with service_lock:
        if not shutting_down and tests.active and tests.active['id'] == test_run['id']:
            original_api.snapshot_service.stop()
            original_api.snapshot_service = make_service()
            original_api.snapshot_service.start()


tests.on_finish = resume_continuous_collection
original_api.snapshot_service = make_service()
app = original_api.app


@asynccontextmanager
async def lifespan(application):
    global shutting_down
    tests.open()
    original_api.snapshot_service.start()
    try:
        yield
    finally:
        shutting_down = True
        tests.close()
        original_api.snapshot_service.stop()


app.router.lifespan_context = lifespan


class StartTest(BaseModel):
    model_config = ConfigDict(extra='forbid')
    sessionId: str
    durationSeconds: int = Field(default=300, strict=True, ge=10, le=1800)


def check_origin(request: Request):
    origin = request.headers.get('origin')
    allowed = os.environ.get('COLLECTOR_PUBLIC_ORIGIN', 'https://collector.example.org')
    if origin and origin != allowed:
        raise HTTPException(403, '请从模拟看板发起测试操作')


@app.get('/api/v1/simulation-tests', summary='查询模拟测试进度和历史记录')
def list_tests():
    return tests.list()


@app.post('/api/v1/simulation-tests', status_code=201, summary='开始回放并记录本轮模拟测试')
def start_test(body: StartTest, request: Request):
    check_origin(request)
    try:
        with service_lock:
            if tests.list()['activeTestId']:
                raise TestRunError(409, '已有测试正在进行或整理结果，请先结束当前测试')
            previous_service = original_api.snapshot_service
            previous_service.stop()
            try:
                result = tests.start(body.sessionId, body.durationSeconds)
                original_api.snapshot_service = make_service(result)
                original_api.snapshot_service.start()
                return result
            except Exception:
                previous_service.start()
                original_api.snapshot_service = previous_service
                raise
    except TestRunError as error:
        raise HTTPException(error.status, str(error)) from error
    except OSError as error:
        raise HTTPException(503, '暂时无法启动测试，请确认模拟平台连接正常后重试') from error


@app.post('/api/v1/simulation-tests/{test_id}/stop', summary='结束本轮测试并整理下载文件')
def stop_test(test_id: str, request: Request):
    check_origin(request)
    try:
        return tests.finish(test_id)
    except TestRunError as error:
        raise HTTPException(error.status, str(error)) from error


@app.get('/api/v1/simulation-tests/{test_id}/archive', summary='下载本轮测试的全部采集记录')
def download_test(test_id: str):
    try:
        return FileResponse(tests.archive_path(test_id), media_type='application/gzip', filename=f'{test_id}.tar.gz')
    except TestRunError as error:
        raise HTTPException(error.status, str(error)) from error
