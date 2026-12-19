import queue
import threading
import logging
import time
import uuid
import json

from seafevents.db import init_db_session_class
from seafevents.seafevent_server.utils import do_archive
from seafevents.app.event_redis import redis_cache
from seafevents.events.metrics import NODE_NAME, METRIC_CHANNEL_NAME

logger = logging.getLogger('seafevents')


class RepoArchiveTaskConflict(Exception):
    pass


class RepoArchiveTaskManager(object):

    def __init__(self):
        self.app = None
        self._seahub_db_session_class = None
        self._seafile_db_session_class = None
        self.tasks_map = {}
        self.task_results_map = {}
        self.tasks_queue = queue.Queue(10)
        self._task_lock = threading.Lock()
        self._active_repo_ids = set()
        self.current_task_info = {}
        self.threads = []
        self.conf = {
            'workers': 1,  # Archive operations are heavy, limit to small number
            'expire_time': 30 * 60
        }

    def init(self, app, workers, task_expire_time):
        self.app = app
        self.conf['expire_time'] = task_expire_time
        if workers > 1:
            self.conf['workers'] = workers
        self._seahub_db_session_class = init_db_session_class('seahub')
        self._seafile_db_session_class = init_db_session_class('seafile')

    def is_valid_task_id(self, task_id):
        with self._task_lock:
            return task_id in self.tasks_map or task_id in self.task_results_map

    def publish_io_qsize_metric(self, qsize):
        publish_metric = {
            "metric_name": "repo_archive_task_queue_size",
            "metric_type": "gauge",
            "metric_help": "The size of the repo archive task queue",
            "component_name": "seafevents",
            "node_name": NODE_NAME,
            "metric_value": qsize,
            "details": {}
        }
        try:
            redis_cache.publish(METRIC_CHANNEL_NAME, json.dumps(publish_metric))
        except Exception as e:
            logger.warning("Failed to publish metrics: %s", e)

    def add_repo_archive_task(self, repo_id, orig_storage_id, dest_storage_id, op_type, username):
        task_id = str(uuid.uuid4())
        task_args = (self._seahub_db_session_class, self._seafile_db_session_class,
                     repo_id, orig_storage_id, dest_storage_id, op_type, task_id, username)

        # Reserve the library before exposing the task to workers. Keep the
        # reservation until the job finishes, including source cleanup.
        with self._task_lock:
            if repo_id in self._active_repo_ids:
                raise RepoArchiveTaskConflict()
            self._active_repo_ids.add(repo_id)
            self.tasks_map[task_id] = (repo_id, task_args)

        try:
            self.tasks_queue.put(task_id)
        except Exception:
            with self._task_lock:
                del self.tasks_map[task_id]
                self._active_repo_ids.remove(repo_id)
            raise

        self.publish_io_qsize_metric(self.tasks_queue.qsize())
        return task_id

    def query_status(self, task_id):
        with self._task_lock:
            task_result = self.task_results_map.pop(task_id, None)
        if task_result == 'success':
            return True, None
        if isinstance(task_result, str) and task_result.startswith('error_'):
            return True, task_result[6:]
        return False, None

    def threads_is_alive(self):
        info = {}
        for t in self.threads:
            info[t.name] = t.is_alive()
        return info

    def _run_task(self, task_id):
        with self._task_lock:
            repo_id, task_args = self.tasks_map[task_id]

        task_info = task_id + ' do_archive'
        result = None
        try:
            self.current_task_info[task_id] = task_info
            logging.info('Run task: %s' % task_info)
            start_time = time.time()

            do_archive(*task_args)
            result = 'success'
            self.publish_io_qsize_metric(self.tasks_queue.qsize())
            logging.info('Run task success: %s cost %ds \n' % (task_info, int(time.time() - start_time)))
        except Exception as e:
            logger.exception('Failed to handle task %s, error: %s \n' % (task_info, e))
            result = 'error_' + (str(e.args[0]) if e.args else str(e))
        finally:
            self.current_task_info.pop(task_id, None)
            with self._task_lock:
                if result is not None:
                    self.task_results_map[task_id] = result
                del self.tasks_map[task_id]
                self._active_repo_ids.remove(repo_id)

    def handle_task(self):
        while True:
            try:
                task_id = self.tasks_queue.get(timeout=2)
            except queue.Empty:
                continue
            except Exception as e:
                logger.error(e)
                continue
            try:
                self._run_task(task_id)
            finally:
                self.tasks_queue.task_done()

    def run(self):
        thread_num = self.conf['workers']
        for i in range(thread_num):
            t_name = 'RepoArchiveManager Thread-' + str(i)
            t = threading.Thread(target=self.handle_task, name=t_name)
            self.threads.append(t)
            t.setDaemon(True)
            t.start()


repo_archive_task_manager = RepoArchiveTaskManager()
