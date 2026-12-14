import json
from pathlib import Path
import tarfile
import tempfile
import time
import unittest

from simulation_tests import SimulationTests, TestRunError


class FakeTests(SimulationTests):
    def __init__(self, directory):
        super().__init__(directory, 'session-1', 'http://127.0.0.1:8765')
        self.commands = []
        self.session = {'status': 'open', 'activeAllocations': 0,
                        'clock': {'playing': False, 'elapsedSeconds': 50, 'durationSeconds': 600}}

    def _simulator(self, suffix='', body=None):
        self.commands.append((suffix, body))
        if suffix == '/resources':
            return {'activeUsageReports': []}
        if body and body['action'] == 'seek':
            self.session['clock']['elapsedSeconds'] = body['at']
        if body and body['action'] in {'play', 'pause'}:
            self.session['clock']['playing'] = body['action'] == 'play'
        return self.session


class SimulationTestTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.manager = FakeTests(self.root / 'tests')

    def tearDown(self):
        self.manager.close()
        self.temp.cleanup()

    def wait_finished(self, manager=None):
        manager = manager or self.manager
        deadline = time.monotonic() + 5
        while manager.active and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertIsNone(manager.active)
        return manager.list()['tests'][0]

    def record(self, run):
        output = self.root / 'outputs'
        folder = output / 'RS-test'
        folder.mkdir(parents=True)
        payloads = {key: {'trace_id': 'unique-trace', 'payload': {'snapshot_id': 'RS-test', 'snapshot_time': '2026-11-22T08:00:00Z'}}
                    for key in ('ResourceProfile', 'ResourceState', 'ResourceTopology')}
        for key, value in payloads.items():
            (folder / f'{key}-test.json').write_text(json.dumps(value))
        (folder / 'SensedResourceState.json').write_text('{}')
        self.manager.record(payloads, output)
        self.manager.record(payloads, output)

    def test_start_rewinds_and_rejects_overlapping_runs(self):
        run = self.manager.start('session-1', 60)
        self.assertEqual(run['startPositionSeconds'], 0)
        self.assertIn(('/clock', {'action': 'seek', 'at': 0}), self.manager.commands)
        self.assertIn(('/clock', {'action': 'speed', 'speed': 1}), self.manager.commands)
        with self.assertRaises(TestRunError):
            self.manager.start('session-1', 60)

    def test_completed_archive_preserves_messages_raw_data_and_counts(self):
        run = self.manager.start('session-1', 60)
        self.record(run)
        self.assertEqual(self.manager.active['recordCount'], 1)
        self.manager.finish(run['id'])
        result = self.wait_finished()
        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['recordCount'], 1)
        with tarfile.open(self.manager.archive_path(run['id'])) as archive:
            names = archive.getnames()
            self.assertEqual(sum(name.endswith('.json') for name in names), 5)
            self.assertTrue(any(name.endswith('SensedResourceState.json') for name in names))

    def test_restart_marks_unfinished_run_and_preserves_download(self):
        run = self.manager.start('session-1', 60)
        self.record(run)
        self.manager.active = None  # Simulate the old process exiting without cleanup.
        recovered = FakeTests(self.root / 'tests')
        recovered.open()
        try:
            result = recovered.list()['tests'][0]
            self.assertEqual(result['status'], 'interrupted')
            self.assertTrue(recovered.archive_path(run['id']).is_file())
        finally:
            recovered.close()

    def test_wrong_session_active_reservations_and_invalid_paths_are_rejected(self):
        with self.assertRaises(TestRunError):
            self.manager.start('other-session', 60)
        self.manager.session['activeAllocations'] = 1
        with self.assertRaises(TestRunError):
            self.manager.start('session-1', 60)
        with self.assertRaises(TestRunError):
            self.manager.archive_path('../../etc/passwd')


if __name__ == '__main__':
    unittest.main()
