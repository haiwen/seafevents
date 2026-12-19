"""Isolated archive regression tests without a running Seafile deployment."""

import ast
import unittest
from concurrent.futures import ThreadPoolExecutor
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from threading import Barrier, Event
from types import SimpleNamespace
from unittest.mock import Mock, call, patch


SOURCE_DIR = Path(__file__).resolve().parents[1] / 'seafevent_server'


class RepoArchiveTaskManagerTest(unittest.TestCase):
    def setUp(self):
        spec = spec_from_file_location('archive_manager_under_test', SOURCE_DIR / 'repo_archive_task_manager.py')
        self.module = module_from_spec(spec)
        dependencies = {
            'seafevents.db': SimpleNamespace(init_db_session_class=Mock()),
            'seafevents.seafevent_server.utils': SimpleNamespace(do_archive=Mock()),
            'seafevents.app.event_redis': SimpleNamespace(redis_cache=Mock()),
            'seafevents.events.metrics': SimpleNamespace(NODE_NAME='test', METRIC_CHANNEL_NAME='test'),
        }
        with patch.dict('sys.modules', dependencies):
            spec.loader.exec_module(self.module)
        self.manager = self.module.RepoArchiveTaskManager()

    def submit(self, username='owner@example.com', repo_id='repo'):
        return self.manager.add_repo_archive_task(repo_id, 'primary', 'archive', 'archive', username)

    def test_concurrent_submissions_only_enqueue_once(self):
        barrier = Barrier(2, timeout=5)

        def submit(username):
            barrier.wait()
            try:
                return self.submit(username)
            except self.module.RepoArchiveTaskConflict:
                return None

        with ThreadPoolExecutor(2) as executor:
            accepted = [task_id for task_id in executor.map(submit, ('owner', 'admin')) if task_id]
        self.assertEqual(len(accepted), 1)
        self.assertEqual(self.manager.tasks_queue.get_nowait(), accepted[0])
        self.assertTrue(self.manager.tasks_queue.empty())

    def test_running_task_blocks_duplicates_until_failure_finishes(self):
        started, finish = Event(), Event()

        def fail_archive(*args):
            started.set()
            if not finish.wait(5):
                raise RuntimeError('test timed out')
            raise RuntimeError('migration failed')

        task_id = self.submit()
        self.module.do_archive.side_effect = fail_archive
        with ThreadPoolExecutor(1) as executor:
            worker = executor.submit(self.manager._run_task, self.manager.tasks_queue.get_nowait())
            try:
                self.assertTrue(started.wait(5))
                with self.assertRaises(self.module.RepoArchiveTaskConflict):
                    self.submit('admin@example.com')
                self.assertTrue(self.submit(repo_id='another-repo'))
            finally:
                finish.set()
            worker.result(timeout=5)

        self.assertTrue(self.manager.is_valid_task_id(task_id))
        self.assertEqual(self.manager.query_status(task_id), (True, 'migration failed'))
        self.assertNotEqual(self.submit(), task_id)

    def test_task_is_registered_before_a_worker_can_dequeue_it(self):
        with patch.object(self.manager.tasks_queue, 'put', side_effect=self.manager._run_task):
            task_id = self.submit()
            self.assertEqual(self.manager.query_status(task_id), (True, None))
            self.assertNotEqual(self.submit(), task_id)

    def test_enqueue_failure_releases_reservation(self):
        with patch.object(self.manager.tasks_queue, 'put', side_effect=RuntimeError('queue unavailable')):
            with self.assertRaisesRegex(RuntimeError, 'queue unavailable'):
                self.submit()
        self.assertTrue(self.submit())


class ArchiveSourceValidationTest(unittest.TestCase):
    def setUp(self):
        source = SOURCE_DIR / 'utils.py'
        tree = ast.parse(source.read_text())
        function = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == 'do_archive')
        self.api = Mock()
        self.migrate = Mock()
        self.update_status = Mock()
        self.cleanup = Mock()
        namespace = {
            'seafile_api': self.api,
            'objstore_factory': SimpleNamespace(seafile_cfg=SimpleNamespace(
                multi_backend_cfg=[{'is_default': True, 'storage_id': 'primary'}])),
            'REPO_STATUS_NORMAL': 0,
            'REPO_STATUS_READ_ONLY': 1,
            'migrate_repo': self.migrate,
            'update_archive_status': self.update_status,
            'remove_repo_objs': self.cleanup,
            'send_archive_notification': Mock(),
        }
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), 'exec'), namespace)
        self.archive = namespace['do_archive']

    def test_stale_source_does_not_mutate_or_roll_back(self):
        self.api.get_repo.return_value = SimpleNamespace(storage_id='archive')
        with self.assertRaisesRegex(ValueError, 'Library storage changed'):
            self.archive(None, None, 'repo', 'primary', 'archive', 'archive', 'task', 'owner')
        self.assertEqual(self.api.method_calls, [call.get_repo('repo')])
        self.update_status.assert_not_called()
        self.migrate.assert_not_called()
        self.cleanup.assert_not_called()

    def test_implicit_default_storage_can_still_be_archived(self):
        self.api.get_repo.return_value = SimpleNamespace(storage_id=None, status=0)
        self.archive(None, None, 'repo', 'primary', 'archive', 'archive', 'task', 'owner')
        self.migrate.assert_called_once_with('repo', 'primary', 'archive', list_src_by_commit=True,
                                             initial_status=0, final_status=1)
        self.cleanup.assert_called_once_with('repo', 'primary')

    def test_library_that_became_read_only_while_queued_is_not_changed(self):
        self.api.get_repo.return_value = SimpleNamespace(storage_id='primary', status=1)
        with self.assertRaisesRegex(ValueError, 'Only writable libraries can be archived'):
            self.archive(None, None, 'repo', 'primary', 'archive', 'archive', 'task', 'owner')
        self.assertEqual(self.api.method_calls, [call.get_repo('repo')])
        self.update_status.assert_not_called()
        self.migrate.assert_not_called()
        self.cleanup.assert_not_called()

    def test_archived_read_only_library_can_still_be_unarchived(self):
        self.api.get_repo.return_value = SimpleNamespace(storage_id='archive', status=1)
        self.archive(None, None, 'repo', 'archive', 'primary', 'unarchive', 'task', 'owner')
        self.migrate.assert_called_once_with('repo', 'archive', 'primary', list_src_by_commit=True,
                                             initial_status=1, final_status=0)
