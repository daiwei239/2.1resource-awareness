"""Bounded dashboard test runs, recorded at the collector's successful cycles."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import shutil
import tarfile
import threading
import time
from urllib.request import Request, urlopen
from uuid import uuid4


def now() -> str:
    return datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')


class TestRunError(Exception):
    def __init__(self, status: int, message: str):
        self.status = status
        super().__init__(message)


class SimulationTests:
    def __init__(self, directory: Path, session_id: str, base_url: str):
        self.directory = directory
        self.session_id = session_id
        self.base_url = base_url.rstrip('/')
        self.lock = threading.RLock()
        self.active = None
        self.stopping = threading.Event()
        self.worker = None
        self.on_finish = None

    def _simulator(self, suffix: str = '', body=None) -> dict:
        data = None if body is None else json.dumps(body).encode()
        req = Request(f'{self.base_url}/api/v1/sessions/{self.session_id}{suffix}',
                      data=data, headers={'Content-Type': 'application/json'})
        with urlopen(req, timeout=5) as response:
            return json.load(response)

    def _path(self, test_id: str) -> Path:
        if not re.fullmatch(r'T-[0-9a-f]{32}', test_id):
            raise TestRunError(404, '测试记录不存在')
        return self.directory / test_id

    def _save(self, run: dict) -> None:
        folder = self._path(run['id'])
        folder.mkdir(parents=True, exist_ok=True)
        temp = folder / 'manifest.tmp'
        temp.write_text(json.dumps(run, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        temp.replace(folder / 'manifest.json')

    def _view(self, run: dict) -> dict:
        result = deepcopy(run)
        start = datetime.fromisoformat(run['startedAt'].replace('Z', '+00:00'))
        end = datetime.fromisoformat(run['endedAt'].replace('Z', '+00:00')) if run.get('endedAt') else datetime.now(timezone.utc)
        result['elapsedSeconds'] = round(max(0.0, (end - start).total_seconds()), 1)
        result['downloadUrl'] = f"/collector/api/v1/simulation-tests/{run['id']}/archive" if run.get('archiveReady') else None
        return result

    def list(self) -> dict:
        with self.lock:
            runs = []
            for path in self.directory.glob('T-*/manifest.json'):
                try:
                    saved = json.loads(path.read_text(encoding='utf-8'))
                    runs.append(self._view(self.active if self.active and self.active['id'] == saved['id'] else saved))
                except (ValueError, OSError):
                    continue
            runs.sort(key=lambda run: run['startedAt'], reverse=True)
            return {'sessionId': self.session_id, 'activeTestId': self.active['id'] if self.active else None,
                    'tests': runs[:20]}

    def start(self, session_id: str, duration: int) -> dict:
        if session_id != self.session_id:
            raise TestRunError(409, '当前采集器连接云端演示会话，请切换到该会话再开始测试')
        if isinstance(duration, bool) or not isinstance(duration, int) or not 10 <= duration <= 1800:
            raise TestRunError(422, '测试时长应为 10 至 1800 秒的整数')
        with self.lock:
            if self.active:
                raise TestRunError(409, '已有测试正在进行或整理结果，请先结束当前测试')
            session = self._simulator()
            if session['status'] != 'open':
                raise TestRunError(409, '模拟会话已结束，请先选择进行中的会话')
            if session['activeAllocations']:
                raise TestRunError(409, '当前仍有资源占用，请先释放后再从头开始测试')
            resources = self._simulator('/resources')
            if resources.get('activeUsageReports'):
                raise TestRunError(409, '当前仍有外部占用上报，请先清零后再从头开始测试')
            session = self._simulator('/clock', {'action': 'seek', 'at': 0})
            self._simulator('/clock', {'action': 'speed', 'speed': 1})
            rewind = True
            pause_on_finish = True
            self._simulator('/clock', {'action': 'play'})
            run = {'id': 'T-' + uuid4().hex, 'sessionId': session_id, 'status': 'running',
                   'startedAt': now(), 'endedAt': None, 'durationSeconds': duration,
                   'startPositionSeconds': session['clock']['elapsedSeconds'],
                   'restartedFromBeginning': rewind, 'pauseOnFinish': pause_on_finish,
                   'recordCount': 0, 'errorCount': 0, 'lastError': None,
                   'latestSnapshotId': None, 'archiveReady': False}
            try:
                self._save(run)
            except OSError:
                if pause_on_finish:
                    self._simulator('/clock', {'action': 'pause'})
                raise
            self.active = run
            return self._view(run)

    def record(self, outputs: dict, output_dir: Path) -> None:
        with self.lock:
            run = self.active
            if not run or run['status'] != 'running':
                return
            envelope = outputs['ResourceState']
            if run.get('lastTraceId') == envelope['trace_id']:
                return
            snapshot_id = envelope['payload']['snapshot_id']
            source = output_dir / snapshot_id
            if source.parent.resolve() != output_dir.resolve():
                raise ValueError('Snapshot directory is outside the collector output directory')
            sequence = run['recordCount'] + 1
            own_output = self._path(run['id']) / 'snapshots'
            destination = source if output_dir.resolve() == own_output.resolve() else own_output / f'{sequence:06d}'
            destination.mkdir(parents=True, exist_ok=True)
            if destination != source:
                for path in source.glob('*.json'):
                    shutil.copyfile(path, destination / path.name)
            for key in ('ResourceProfile', 'ResourceState', 'ResourceTopology'):
                # Ensure every successful cycle carries all three original envelopes.
                if not any(destination.glob(f'{key}-*.json')):
                    (destination / f'{key}.json').write_text(json.dumps(outputs[key], ensure_ascii=False, indent=2), encoding='utf-8')
            run['recordCount'] = sequence
            run['latestSnapshotId'] = snapshot_id
            run['latestSnapshotTime'] = envelope['payload'].get('snapshot_time')
            run['lastTraceId'] = envelope['trace_id']
            self._save(run)

    def record_error(self, error: Exception) -> None:
        with self.lock:
            if self.active and self.active['status'] == 'running':
                self.active['errorCount'] += 1
                self.active['lastError'] = f'{type(error).__name__}: {error}'[:1000]
                self._save(self.active)

    def finish(self, test_id: str, reason='stopped') -> dict:
        with self.lock:
            if not self.active or self.active['id'] != test_id:
                manifest = self._path(test_id) / 'manifest.json'
                if not manifest.is_file():
                    raise TestRunError(404, '测试记录不存在')
                return self._view(json.loads(manifest.read_text(encoding='utf-8')))
            run = self.active
            if run['status'] == 'running':
                run['status'] = 'finishing'
                run['endedAt'] = now()
                run['endReason'] = reason
                self._save(run)
                threading.Thread(target=self._archive, args=(run,), daemon=True).start()
            return self._view(run)

    def _archive(self, run: dict) -> None:
        run = deepcopy(run)
        try:
            if run.get('pauseOnFinish'):
                try:
                    self._simulator('/clock', {'action': 'pause'})
                except OSError as error:
                    run['lastError'] = f'暂停回放失败：{error}'
                    run['errorCount'] += 1
            if self.on_finish:
                self.on_finish(run)
            # A cycle already in flight may finish while the service is stopping.
            # Count the complete batches on disk so the archive includes it accurately.
            saved = []
            for folder in (self._path(run['id']) / 'snapshots').glob('*'):
                if folder.is_dir() and all(list(folder.glob(f'{key}*.json')) for key in ('ResourceProfile', 'ResourceState', 'ResourceTopology')):
                    saved.append(folder)
            run['recordCount'] = len(saved)
            run['status'] = 'interrupted' if run.get('endReason') == 'service_restart' else ('completed' if run['recordCount'] else 'failed')
            run['archiveReady'] = True
            self._save(run)
            folder = self._path(run['id'])
            archive = self.directory / f"{run['id']}.tar.gz"
            temp = archive.with_suffix('.tmp')
            with tarfile.open(temp, 'w:gz') as tar:
                tar.add(folder, arcname=run['id'])
            temp.replace(archive)
        except Exception as error:
            run['status'] = 'failed'
            run['archiveReady'] = False
            run['lastError'] = f'整理测试记录失败：{error}'[:1000]
            self._save(run)
        finally:
            with self.lock:
                self.active = None

    def archive_path(self, test_id: str) -> Path:
        with self.lock:
            manifest = self._path(test_id) / 'manifest.json'
            archive = self.directory / f'{test_id}.tar.gz'
            if not manifest.is_file() or not archive.is_file():
                raise TestRunError(409, '结果正在整理或尚未生成，请稍后下载')
            return archive

    def open(self) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        for path in self.directory.glob('T-*/manifest.json'):
            run = json.loads(path.read_text(encoding='utf-8'))
            if run['status'] in {'running', 'finishing'}:
                run['endedAt'] = now()
                run['endReason'] = 'service_restart'
                self._archive(run)
        self.worker = threading.Thread(target=self._watch, daemon=True)
        self.worker.start()

    def _watch(self) -> None:
        next_clock_check = 0
        while not self.stopping.wait(1):
            with self.lock:
                run = self.active
                if run and run['status'] == 'running' and self._view(run)['elapsedSeconds'] >= run['durationSeconds']:
                    self.finish(run['id'], 'duration_reached')
            if run and run['status'] == 'running' and time.monotonic() >= next_clock_check:
                next_clock_check = time.monotonic() + 3
                try:
                    session = self._simulator()
                    clock = session['clock']
                    if session['status'] != 'open':
                        self.finish(run['id'], 'session_closed')
                    elif not clock['playing'] and clock['elapsedSeconds'] >= clock['durationSeconds']:
                        self.finish(run['id'], 'history_completed')
                except OSError:
                    pass

    def close(self) -> None:
        self.stopping.set()
        with self.lock:
            active = self.active
        if active:
            self.finish(active['id'], 'service_restart')
            deadline = time.monotonic() + 15
            while self.active and time.monotonic() < deadline:
                time.sleep(0.1)
