import logging
import time


logger = logging.getLogger(__name__)
REPO_UPDATE_TRACE_ENABLED = False


class RepoUpdateTrace:
    def __init__(self, channel, content):
        self.channel = channel
        self.repo_id = content.get('repo_id')
        self.commit_id = content.get('commit_id')
        self.stage = 'received'
        self.trash_committed = 0
        self.started = time.monotonic()

    def info(self, stage, **fields):
        self.stage = stage
        if REPO_UPDATE_TRACE_ENABLED:
            details = ' '.join('%s=%s' % (key, value) for key, value in fields.items())
            logger.info('repo-update stage=%s channel=%s repo_id=%r commit_id=%r elapsed_ms=%d %s',
                        stage, self.channel, self.repo_id, self.commit_id,
                        (time.monotonic() - self.started) * 1000, details)

    def received(self, ctime):
        queue_age_ms = '-'
        if REPO_UPDATE_TRACE_ENABLED and type(ctime) is int:
            queue_age_ms = int((time.time() - ctime) * 1000)
        self.info('received', event_ctime=ctime if type(ctime) is int else '-', queue_age_ms=queue_age_ms)
