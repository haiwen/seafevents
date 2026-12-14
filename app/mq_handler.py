import time
import logging
import json
from threading import Thread, current_thread

from seaserv import seafile_api

import seafevents.events.handlers as events_handlers
import seafevents.events_publisher.handlers as publisher_handlers
import seafevents.statistics.handlers as stats_handlers
from seafevents.db import init_db_session_class
from seafevents.app.event_redis import RedisClient
from seafevents.events import repo_update_trace
import seafevents.repo_metadata.handlers as metadata_handler

logger = logging.getLogger(__name__)

__all__ = [
    'EventsHandler',
    'init_message_handlers'
]


class MessageHandler(object):
    def __init__(self):
        # A (channel, List<handler>) map. For a given channel, there may be
        # multiple handlers
        self._handlers = {}

    def add_handler(self, msg_type, func):
        if msg_type in self._handlers:
            funcs = self._handlers[msg_type]
        else:
            funcs = []
            self._handlers[msg_type] = funcs

        if func not in funcs:
            funcs.append(func)

    def handle_message(self, config, session, redis_connection, channel, msg):
        try:
            content = json.loads(msg.get('content'))
        except (TypeError, ValueError):
            logger.warning('invalid message format: channel=%s', channel)
            return

        if not isinstance(content, dict) or not isinstance(content.get('msg_type'), str):
            logger.warning('invalid message type: channel=%s', channel)
            return

        msg_type = channel + ':' + content.get('msg_type')
        if msg_type not in self._handlers:
            return

        funcs = self._handlers.get(msg_type)
        trace = None
        if msg_type == 'seaf_server.event:repo-update':
            trace = repo_update_trace.RepoUpdateTrace(channel, content)
            trace.received(msg.get('ctime'))
        failed_handlers = 0
        for func in funcs:
            try:
                if trace and func is events_handlers.RepoUpdateEventHandler:
                    func(config, session, msg, trace=trace)
                    trace.info('repo-handler-done', trash_committed=trace.trash_committed)
                    continue
                if trace:
                    trace.info('handler-start', handler=func.__name__)
                if func.__name__ == 'RepoUpdatePublishHandler' or func.__name__ == 'RepoMetadataUpdateHandler':
                    func(config, redis_connection, msg)
                else:
                    func(config, session, msg)
            except Exception as e:
                failed_handlers += 1
                if trace:
                    logger.exception('error when handle msg: channel=%s repo_id=%r commit_id=%r '
                                     'handler=%s stage=%s trash_committed=%d',
                                     channel, trace.repo_id, trace.commit_id, func.__name__,
                                     trace.stage, trace.trash_committed)
                else:
                    logger.exception('error when handle msg: %s', e)
        if trace:
            trace.info('dispatch-done', failed_handlers=failed_handlers, trash_committed=trace.trash_committed)

    def get_channels(self):
        channels = set()
        for msg_type in self._handlers:
            pos = msg_type.find(':')
            channels.add(msg_type[:pos])

        return channels


message_handler = MessageHandler()


def init_message_handlers(config):
    if config.has_option('Audit', 'enabled'):
        try:
            enable_audit = config.getboolean('Audit', 'enabled')
        except ValueError:
            enable_audit = False
    elif config.has_option('AUDIT', 'enabled'):
        try:
            enable_audit = config.getboolean('AUDIT', 'enabled')
        except ValueError:
            enable_audit = False
    else:
        enable_audit = False

    events_handlers.register_handlers(message_handler, enable_audit)
    stats_handlers.register_handlers(message_handler)
    publisher_handlers.register_handlers(message_handler)
    metadata_handler.register_handlers(message_handler)


class EventsHandler(object):

    def __init__(self, config):
        self._config = config
        self._db_session_class = init_db_session_class()
        self._redis_connection = RedisClient().connection

    def handle_event(self, channel):
        thread_name = current_thread().name
        logger.info('Event handler thread started: name=%s channel=%s', thread_name, channel)
        while 1:
            try:
                self._consume_events(channel)
            except Exception:
                logger.exception('Event handler thread recovering: name=%s channel=%s; retry in 3 seconds',
                                 thread_name, channel)
                time.sleep(3)
            except BaseException:
                logger.exception('Event handler thread stopped unexpectedly: name=%s channel=%s', thread_name, channel)
                raise

    def _consume_events(self, channel):
        config = self._config
        session = self._db_session_class()
        redis_connection = self._redis_connection
        trace_channel = repo_update_trace.REPO_UPDATE_TRACE_ENABLED and channel == 'seaf_server.event'
        if trace_channel:
            logger.info('repo-update stage=listener-start channel=%s', channel)
        try:
            while 1:
                started = time.monotonic() if trace_channel else None
                try:
                    msg = seafile_api.pop_event(channel)
                except Exception:
                    logger.exception('Failed to get event: channel=%s', channel)
                    time.sleep(3)
                    continue
                if started is not None:
                    elapsed = time.monotonic() - started
                    if elapsed >= 1:
                        logger.info('repo-update stage=slow-pop channel=%s elapsed_ms=%d has_message=%s',
                                    channel, elapsed * 1000, bool(msg))
                if msg:
                    try:
                        message_handler.handle_message(config, session, redis_connection, channel, msg)
                    except Exception:
                        logger.exception('Failed to handle event: channel=%s', channel)
                    finally:
                        session.close()
                else:
                    time.sleep(0.5)
        finally:
            try:
                session.close()
            except Exception:
                logger.exception('Failed to close event handler session: channel=%s', channel)

    def start(self):
        channels = message_handler.get_channels()
        logger.info('Subscribe to channels: %s', channels)
        for channel in channels:
            event_handler = Thread(target=self.handle_event, args=(channel, ),
                                   name='event-handler:%s' % channel)
            event_handler.start()
