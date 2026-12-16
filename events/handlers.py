# coding: utf-8
import os
import json
import pytz
import copy
import logging
import logging.handlers
import datetime
from urllib import request
from datetime import timedelta
from os.path import splitext

from seafevents.app.cache_provider import cache
from sqlalchemy import select, text, desc, func, or_
from sqlalchemy.exc import NoResultFound
import pymysql

from seaserv import ccnet_api, get_org_id_by_repo_id, seafile_api, get_commit
from seafobj import CommitDiffer, commit_mgr, fs_mgr
from seafobj.commit_differ import DiffEntry
from seafevents.events.db import save_file_audit_event, save_file_update_event, \
        save_perm_audit_event, save_user_activity, save_filehistory, update_user_activity_timestamp, \
        save_repo_trash, restore_repo_trash, USER_ACTIVITIES_GENERATE_LIMIT
from seafevents.app.config import IS_PRO_VERSION, TIME_ZONE
from seafevents.utils import get_opt_from_conf_or_env
from seafevents.utils.seafile_db import SeafileDB
from .change_file_path import ChangeFilePathHandler
from .models import Activity, UserActivity, FileTrash, OrgLastActivityTime
from .repo_update_trace import RepoUpdateTrace
from seafevents.batch_delete_files_notice.utils import get_deleted_files_count, save_deleted_files_msg
from seafevents.batch_delete_files_notice.db import get_deleted_files_total_count, save_deleted_files_count

recent_added_events = {'recent_added_events': []}
EXCLUDED_PATHS = ['/_Internal', '/images/sdoc', '/images/auto-upload']

def _check_ignored_path(path):
    for p in EXCLUDED_PATHS:
        if path.startswith(p):
            return True
    return False


def _has_invisible_folder_permission(username, owner, hidden_users, hidden_groups):
    """Filter activities and monitor notifications conservatively at library scope.

    Any personal or group invisible rule suppresses all updates for the recipient.
    Unlike the file list, this does not resolve competing permissions per path.
    Only the recorded library owner bypasses this filter.
    """
    if username == owner:
        return False
    if username in hidden_users:
        return True
    if not hidden_groups:
        return False

    groups = ccnet_api.get_groups(username, return_ancestors=True)
    return any(group.id in hidden_groups for group in (groups or ()))


def RepoUpdateEventHandler(config, session, msg, trace=None):
    try:
        elements = json.loads(msg['content'])
    except (KeyError, TypeError, ValueError):
        logging.warning('Invalid repo-update message content')
        return
    if not isinstance(elements, dict):
        logging.warning('Invalid repo-update message content')
        return

    repo_id = elements.get('repo_id')
    commit_id = elements.get('commit_id')
    if trace is None:
        trace = RepoUpdateTrace('seaf_server.event', elements)

    if not repo_id or not commit_id:
        trace.info('skipped', reason='missing-repo-or-commit-id')
        logging.warning('Invalid repo-update identifiers: repo_id=%r commit_id=%r', repo_id, commit_id)
        return

    trace.info('load-commit')
    commit = commit_mgr.load_commit(repo_id, 1, commit_id)
    if commit is None:
        commit = commit_mgr.load_commit(repo_id, 0, commit_id)

    # TODO: maybe handle merge commit.
    if commit is None:
        trace.info('skipped', reason='commit-not-found')
    elif not commit.parent_id:
        trace.info('skipped', reason='no-parent')
    elif commit.second_parent_id:
        trace.info('skipped', reason='merge-commit', parent_id=commit.parent_id)
    if commit is not None and commit.parent_id and not commit.second_parent_id:

        trace.info('load-parent', parent_id=commit.parent_id)
        parent = commit_mgr.load_commit(repo_id, commit.version, commit.parent_id)

        if parent is not None:
            description = commit.description
            batch_delete = description.startswith('Deleted') and 'more' in description
            trace.info('diff-start', parent_id=commit.parent_id, batch_delete=batch_delete)
            # Keep every deleted file, but do not expand deleted directories in a batch delete.
            differ = CommitDiffer(repo_id, commit.version, parent.root_id, commit.root_id,
                                  not batch_delete, True)
            added_files, deleted_files, added_dirs, deleted_dirs, modified_files, \
            renamed_files, moved_files, renamed_dirs, moved_dirs = differ.diff()
            trace.info('diff-done', deleted_files=len(deleted_files), deleted_dirs=len(deleted_dirs),
                       added_files=len(added_files), added_dirs=len(added_dirs), modified_files=len(modified_files),
                       renamed=len(renamed_files) + len(renamed_dirs), moved=len(moved_files) + len(moved_dirs))

            if renamed_files or renamed_dirs or moved_files or moved_dirs:
                trace.info('update-path-records')
                changer = ChangeFilePathHandler(session)
                for r_file in renamed_files:
                    changer.update_db_records(repo_id, r_file.path, r_file.new_path, 0)
                for r_dir in renamed_dirs:
                    changer.update_db_records(repo_id, r_dir.path, r_dir.new_path, 1)
                for m_file in moved_files:
                    changer.update_db_records(repo_id, m_file.path, m_file.new_path, 0)
                for m_dir in moved_dirs:
                    changer.update_db_records(repo_id, m_dir.path, m_dir.new_path, 1)

            trace.info('load-related-users')
            users = []
            org_id = get_org_id_by_repo_id(repo_id)
            if org_id > 0:
                try:
                    org_last_activity_time = session.query(OrgLastActivityTime).filter_by(org_id=org_id).one()
                    org_last_activity_time.timestamp = datetime.datetime.now()
                except NoResultFound:
                    org_last_activity_time = OrgLastActivityTime(org_id, datetime.datetime.now())
                    session.add(org_last_activity_time)
                session.commit()
                users = seafile_api.org_get_shared_users_by_repo(org_id, repo_id)
                owner = seafile_api.get_org_repo_owner(repo_id)
            else:
                users = seafile_api.get_shared_users_by_repo(repo_id)
                owner = seafile_api.get_repo_owner(repo_id)

            if owner not in users:
                users = users + [owner]
            if not users:
                trace.info('skipped', reason='no-related-users')
                return

            trace.info('prepare-records')
            time = datetime.datetime.utcfromtimestamp(msg['ctime'])
            if added_files or deleted_files or added_dirs or deleted_dirs or \
                    modified_files or renamed_files or moved_files or renamed_dirs or moved_dirs:

                fh_enabled = True
                if config.has_option('FILE HISTORY', 'enabled'):
                    fh_enabled = config.getboolean('FILE HISTORY', 'enabled')
                if fh_enabled:
                    trace.info('save-file-history')
                    records = generate_filehistory_records(added_files, deleted_files,
                                    added_dirs, deleted_dirs, modified_files, renamed_files,
                                    moved_files, renamed_dirs, moved_dirs, commit, repo_id,
                                    parent, time)
                    save_file_histories(config, session, records)

                trace.info('build-activity-and-trash')
                repo = seafile_api.get_repo(repo_id)
                # The branch manager publishes repo-update events only for origin repositories.
                monitor_records = generate_repo_monitor_records(repo_id, commit,
                        added_files, deleted_files, added_dirs, deleted_dirs,
                        renamed_files, renamed_dirs, moved_files, moved_dirs, modified_files, repo)
                monitor_users = get_monitor_users(session, repo_id) if monitor_records else []
                permission_owner = owner.lower() if owner else None
                hidden_users, hidden_groups = set(), set()
                if IS_PRO_VERSION:
                    with SeafileDB() as seafile_db:
                        hidden_users = seafile_db.get_users_with_invisible_folder_permissions(repo_id)
                        hidden_groups = seafile_db.get_groups_with_invisible_folder_permissions(repo_id)

                recipients = {user.lower() for user in users + monitor_users if user}
                restricted_users = {user for user in recipients if _has_invisible_folder_permission(
                    user, permission_owner, hidden_users, hidden_groups)}
                activity_users = [user for user in users if user and user.lower() not in restricted_users]
                records, trash_records = generate_activity_records(added_files, deleted_files,
                        added_dirs, deleted_dirs, modified_files, renamed_files,
                        moved_files, renamed_dirs, moved_dirs, commit, repo_id,
                        parent, related_users=activity_users, time=time, repo=repo)

                if not trash_records:
                    trace.info('trash-skipped', reason='wiki' if repo.repo_type == 'wiki' else 'no-trash-records')
                trace.info('save-activities', activities=len(records), trash_records=len(trash_records))
                save_user_activities(session, records)
                if trash_records:
                    inserts = sum(record['op_type'] == 'delete' for record in trash_records)
                    trace.info('trash-write-start', records=len(trash_records), inserts=inserts,
                               recoveries=len(trash_records) - inserts)
                    save_repo_trashs(session, trash_records, trace=trace)
                    trace.info('trash-write-done', trash_committed=trace.trash_committed)
                if monitor_records:
                    trace.info('save-monitor-notifications')
                    eligible_users = get_eligible_monitor_users(session, repo_id, monitor_users, restricted_users)
                    save_message_to_user_notification(session, monitor_records, eligible_users)
            else:
                trace.info('trash-skipped', reason='empty-diff')

            enable_collab_server = False
            if config.has_option('COLLAB_SERVER', 'enabled'):
                enable_collab_server = config.getboolean('COLLAB_SERVER', 'enabled')
            if enable_collab_server:
                trace.info('notify-collab-server')
                send_message_to_collab_server(config, repo_id)

            # deleted files notices
            once_threshold = 0
            total_threshold = 0
            if config.has_option('DELETE FILES NOTICE', 'once_threshold'):
                once_threshold = config.getint('DELETE FILES NOTICE', 'once_threshold')
            if config.has_option('DELETE FILES NOTICE', 'total_threshold'):
                total_threshold = config.getint('DELETE FILES NOTICE', 'total_threshold')

            # cross repo move event will generate added and deleted events,
            # so record the latest 10 added events in memory to filter cross repo move events
            if (added_files or added_dirs) and not commit.description.startswith('Reverted') \
                    and (once_threshold > 0 and total_threshold > 0):
                added_obj_set = set()
                for added_file in added_files:
                    added_obj_set.add(added_file.obj_id)
                for added_dir in added_dirs:
                    added_obj_set.add(added_dir.obj_id)

                if len(recent_added_events['recent_added_events']) < 10:
                    recent_added_events['recent_added_events'].append(added_obj_set)
                else:
                    recent_added_events['recent_added_events'].pop(0)
                    recent_added_events['recent_added_events'].append(added_obj_set)

            if (deleted_files or deleted_dirs) and (once_threshold > 0 and total_threshold > 0):
                trace.info('process-delete-notices')
                deleted_obj_set = set()
                for deleted_file in deleted_files:
                    deleted_obj_set.add(deleted_file.obj_id)
                for deleted_dir in deleted_dirs:
                    deleted_obj_set.add(deleted_dir.obj_id)

                if deleted_obj_set in recent_added_events['recent_added_events']:
                    try:
                        recent_added_events['recent_added_events'].remove(deleted_obj_set)
                    except ValueError:
                        pass
                else:
                    timestamp = datetime.datetime.fromtimestamp(msg['ctime'])
                    deleted_time = datetime.datetime.fromtimestamp(msg['ctime']).strftime('%Y-%m-%d 00:00:00')
                    files_count = get_deleted_files_count(repo_id, commit.version, deleted_files, deleted_dirs)
                    if files_count > 0:
                        save_deleted_files_count(session, repo_id, files_count, deleted_time)

                    if files_count > once_threshold:
                        save_deleted_files_msg(session, owner, repo_id, timestamp)

                    total_count = get_deleted_files_total_count(session, repo_id, deleted_time)
                    if total_count > total_threshold:
                        save_deleted_files_msg(session, owner, repo_id, timestamp)
        else:
            trace.info('skipped', reason='parent-not-found', parent_id=commit.parent_id)


def send_message_to_collab_server(config, repo_id):
    collab_server = config.get('COLLAB_SERVER', 'server_url')
    collab_key = config.get('COLLAB_SERVER', 'key')
    url = '%s/api/repo-update' % collab_server
    form_data = 'repo_id=%s&key=%s' % (repo_id, collab_key)
    req = request.Request(url, form_data.encode('utf-8'))
    resp = request.urlopen(req)
    ret_code = resp.getcode()
    if ret_code != 200:
        logging.warning('Failed to send message to collab_server %s', collab_server)


def generate_repo_monitor_records(repo_id, commit,
                                  added_files, deleted_files,
                                  added_dirs, deleted_dirs,
                                  renamed_files, renamed_dirs,
                                  moved_files, moved_dirs,
                                  modified_files, repo):

    OP_CREATE = 'create'
    OP_RECOVER = 'recover'
    OP_DELETE = 'delete'
    OP_RENAME = 'rename'
    OP_MOVE = 'move'
    OP_EDIT = 'edit'

    OBJ_FILE = 'file'
    OBJ_DIR = 'dir'

    # {'_dict': {'client_version': '8.0.8',
    #            'commit_id': '436a73b6253de071f29947ad15122e38bfd991eb',
    #            'creator': '3d486d5be28704428d613e86be533ad66286a839',
    #            'creator_name': 'lian@lian.com',
    #            'ctime': 1666689533,
    #            'description': 'Added or modified "1" and 2 more files.\n'
    #                           'Deleted "users.xlsx".\n',
    #            'device_name': 'lian mac work',
    #            'no_local_history': 1,
    #            'parent_id': 'e7dc5161cb00b2b5784fd58e303d5944fbd5d647',
    #            'repo_category': None,
    #            'repo_desc': '',
    #            'repo_id': '31191817-eda3-49f6-b2d9-d7bc534f6c5a',
    #            'repo_name': 'lian lib for test repo monitor',
    #            'root_id': '01e9bea5f8b525bed256afc46d24821d7ce9b8be',
    #            'second_parent_id': None,
    #            'version': 1}}

    if repo.repo_type == 'wiki':
        return []
    base_record = {
        'op_user': getattr(commit, 'creator_name', ''),
        'repo_id': repo_id,
        'repo_name': repo.repo_name,
        'commit_id': commit.commit_id,
        'timestamp': commit.ctime,
        'commit_desc': commit.description,
    }

    records = []

    if added_files:

        added_files_record = copy.copy(base_record)
        added_files_record["commit_diff"] = []

        # {'new_path': None,
        #  'obj_id': '0000000000000000000000000000000000000000',
        #  'path': '/3',
        #  'size': 0}
        for de in added_files:
            if _check_ignored_path(de.path):
                continue
            if commit.description.startswith('Reverted'):
                op_type = OP_RECOVER
            else:
                op_type = OP_CREATE

            commit_diff = dict()
            commit_diff['op_type'] = op_type
            commit_diff['obj_type'] = OBJ_FILE
            commit_diff['obj_id'] = de.obj_id
            commit_diff['path'] = de.path
            commit_diff['size'] = de.size

            added_files_record["commit_diff"].append(commit_diff)

        records.append(added_files_record)

    if deleted_files:
        deleted_files_record = copy.copy(base_record)
        deleted_files_record["commit_diff"] = []

        for de in deleted_files:
            if _check_ignored_path(de.path):
                continue
            commit_diff = dict()
            commit_diff['op_type'] = OP_DELETE
            commit_diff['obj_type'] = OBJ_FILE
            commit_diff['obj_id'] = de.obj_id
            commit_diff['size'] = de.size
            commit_diff['path'] = de.path

            deleted_files_record["commit_diff"].append(commit_diff)

        records.append(deleted_files_record)

    if added_dirs:

        added_dirs_record = copy.copy(base_record)
        added_dirs_record["commit_diff"] = []

        for de in added_dirs:
            if _check_ignored_path(de.path):
                continue
            if commit.description.startswith('Recovered'):
                op_type = OP_RECOVER
            else:
                op_type = OP_CREATE

            commit_diff = dict()
            commit_diff['op_type'] = op_type
            commit_diff['obj_type'] = OBJ_DIR
            commit_diff['obj_id'] = de.obj_id
            commit_diff['path'] = de.path

            added_dirs_record["commit_diff"].append(commit_diff)

        records.append(added_dirs_record)

    if deleted_dirs:

        deleted_dirs_record = copy.copy(base_record)
        deleted_dirs_record["commit_diff"] = []

        for de in deleted_dirs:
            if _check_ignored_path(de.path):
                continue
            commit_diff = dict()
            commit_diff['op_type'] = OP_DELETE
            commit_diff['obj_type'] = OBJ_DIR
            commit_diff['obj_id'] = de.obj_id
            commit_diff['path'] = de.path

            deleted_dirs_record["commit_diff"].append(commit_diff)

        records.append(deleted_dirs_record)

    if renamed_files:

        renamed_files_record = copy.copy(base_record)
        renamed_files_record["commit_diff"] = []

        for de in renamed_files:
            if _check_ignored_path(de.path):
                continue
            commit_diff = dict()
            commit_diff['op_type'] = OP_RENAME
            commit_diff['obj_type'] = OBJ_FILE
            commit_diff['obj_id'] = de.obj_id
            commit_diff['path'] = de.new_path
            commit_diff['size'] = de.size
            commit_diff['old_path'] = de.path

            renamed_files_record["commit_diff"].append(commit_diff)

        records.append(renamed_files_record)

    if renamed_dirs:

        renamed_dirs_record = copy.copy(base_record)
        renamed_dirs_record["commit_diff"] = []

        for de in renamed_dirs:
            if _check_ignored_path(de.path):
                continue
            commit_diff = dict()
            commit_diff['op_type'] = OP_RENAME
            commit_diff['obj_type'] = OBJ_DIR
            commit_diff['obj_id'] = de.obj_id
            commit_diff['path'] = de.new_path
            commit_diff['size'] = de.size
            commit_diff['old_path'] = de.path

            renamed_dirs_record["commit_diff"].append(commit_diff)

        records.append(renamed_dirs_record)

    if moved_files:

        moved_files_record = copy.copy(base_record)
        moved_files_record["commit_diff"] = []

        for de in moved_files:
            if _check_ignored_path(de.path):
                continue
            commit_diff = dict()
            commit_diff['op_type'] = OP_MOVE
            commit_diff['obj_type'] = OBJ_FILE
            commit_diff['obj_id'] = de.obj_id
            commit_diff['path'] = de.new_path
            commit_diff['size'] = de.size
            commit_diff['old_path'] = de.path

            moved_files_record["commit_diff"].append(commit_diff)

        records.append(moved_files_record)

    if moved_dirs:

        moved_dirs_record = copy.copy(base_record)
        moved_dirs_record["commit_diff"] = []

        for de in moved_dirs:
            if _check_ignored_path(de.path):
                continue
            commit_diff = dict()
            commit_diff['op_type'] = OP_MOVE
            commit_diff['obj_type'] = OBJ_DIR
            commit_diff['obj_id'] = de.obj_id
            commit_diff['path'] = de.new_path
            commit_diff['size'] = de.size
            commit_diff['old_path'] = de.path

            moved_dirs_record["commit_diff"].append(commit_diff)

        records.append(moved_dirs_record)

    if modified_files:

        modified_files_record = copy.copy(base_record)
        modified_files_record["commit_diff"] = []

        for de in modified_files:
            if commit.description.startswith('Reverted'):
                op_type = OP_RECOVER
            else:
                op_type = OP_EDIT
            if _check_ignored_path(de.path):
                continue
            commit_diff = dict()
            commit_diff['op_type'] = op_type
            commit_diff['obj_type'] = OBJ_FILE
            commit_diff['obj_id'] = de.obj_id
            commit_diff['path'] = de.path
            commit_diff['size'] = de.size

            modified_files_record["commit_diff"].append(commit_diff)

        records.append(modified_files_record)

    filtered_records = []
    for record in records:
        if len(record['commit_diff']) == 0:
            continue
        filtered_records.append(record)
    return filtered_records


def get_monitor_users(session, repo_id):
    monitor_users = cache.get(f'{repo_id}_monitor_users')
    if monitor_users:
        return json.loads(monitor_users)
    stmt = text('SELECT email FROM base_usermonitoredrepos WHERE repo_id = :repo_id')
    return list(session.scalars(stmt, {'repo_id': repo_id}))


def get_eligible_monitor_users(session, repo_id, monitor_users, restricted_users):
    cache_monitor_users = []
    eligible_monitor_users = []
    for monitor_user in monitor_users:
        if monitor_user.lower() in restricted_users:
            # Keep the subscription so notifications resume when the restriction is removed.
            cache_monitor_users.append(monitor_user)
            continue

        permission = seafile_api.check_permission_by_path(repo_id, '/', monitor_user)
        if permission not in ('r', 'rw'):
            stmt = text('DELETE FROM base_usermonitoredrepos WHERE email = :email AND repo_id = :repo_id')
            session.execute(stmt, {'email': monitor_user, 'repo_id': repo_id})
            session.commit()
            continue

        cache_monitor_users.append(monitor_user)
        eligible_monitor_users.append(monitor_user)

    cache.set(f'{repo_id}_monitor_users', json.dumps(cache_monitor_users), 24 * 60 * 60)
    return eligible_monitor_users


def save_message_to_user_notification(session, records, monitor_users):

    # process repo update record
    records_should_save = []
    for record in records:

        op_user = record.get('op_user')
        if not record.get('repo_id') or not op_user:
            continue

        for monitor_user in monitor_users:

            if op_user == monitor_user:
                continue

            info = {
                'record': record,
                'monitor_user': monitor_user
            }

            records_should_save.append(info)

        # {'monitor_user': 'lian@lian.com',
        #  'record': {'commit_desc': 'Deleted "users.xlsx" and 1 more files',
        #             'commit_diff': [{'obj_id': '4e1385391118ad01302a68f5ee1885f76382aa2f',
        #                              'obj_type': 'file',
        #                              'op_type': 'delete',
        #                              'path': '/users.xlsx',
        #                              'size': 8939},
        #                             {'obj_id': '82135d1f2687e56e2a9a7be530baf61f4abb0b5f',
        #                              'obj_type': 'file',
        #                              'op_type': 'delete',
        #                              'path': '/123456.md',
        #                              'size': 13}],
        #             'commit_id': 'b013adb9cf06631e835d42d10f7ccf49a69caad8',
        #             'op_user': 'foo@foo.com',
        #             'repo_id': '31191817-eda3-49f6-b2d9-d7bc534f6c5a',
        #             'repo_name': 'lian lib for test repo monitor',
        #             'timestamp': 1666774731}}

    # save to user notification
    step = 100
    for i in range(0, len(records_should_save), step):

        values = list()
        for item in records_should_save[i: i+step]:
            monitor_user = item['monitor_user']
            record = item['record']

            detail = {
                "commit_id": record["commit_id"],
                "repo_id": record["repo_id"],
                "repo_name": record["repo_name"],
                "op_user": record["op_user"],
                "op_type": record["commit_diff"][0]["op_type"],
                "obj_type": record["commit_diff"][0]["obj_type"],
                "obj_path_list": [item["path"] for item in record["commit_diff"]],
                "old_obj_path_list": [],
            }

            if record["commit_diff"][0].get("old_path"):
                detail["old_obj_path_list"] = [item["old_path"] for item in record["commit_diff"]]

            detail = json.dumps(detail)
            detail = pymysql.converters.escape_string(detail)

            time_zone = pytz.timezone(TIME_ZONE)

            utc_datetime = datetime.datetime.utcfromtimestamp(record['timestamp'])
            utc_datetime = utc_datetime.replace(microsecond=0)
            utc_datetime = pytz.utc.localize(utc_datetime)
            local_datetime = utc_datetime.astimezone(time_zone)
            local_datetime_str = local_datetime.strftime("%Y-%m-%d %H:%M:%S")

            values.append((monitor_user, 'repo_monitor', detail, local_datetime_str, 0))

        sql = """INSERT INTO notifications_usernotification (to_user, msg_type, detail, timestamp, seen)
                 VALUES %s""" % ', '.join(["('%s', '%s', '%s', '%s', %s)" % value for value in values])
        session.execute(text(sql))
        session.commit()

def save_user_activities(session, records):
    records = [record for record in records if record['related_users']]
    # If a file was edited many times by same user in 30 minutes, just update timestamp.
    if len(records) == 1 and records[0]['op_type'] == 'edit':
        record = records[0]
        _timestamp = record['timestamp'] - timedelta(minutes=30)
        stmt = select(Activity).where(Activity.timestamp > _timestamp,
                                      Activity.repo_id == record['repo_id'],
                                      Activity.op_type == record['op_type'],
                                      Activity.op_user == record['op_user'],
                                      Activity.path == record['path']).limit(1)
        row = session.scalars(stmt).first()
        if row:
            # Reusing an activity would also refresh its previous recipients' feeds.
            previous_users = set(session.scalars(select(UserActivity.username).where(
                UserActivity.activity_id == row.id)))
            if previous_users == set(record['related_users'][:USER_ACTIVITIES_GENERATE_LIMIT]):
                update_user_activity_timestamp(session, row.id, record)
                return
        save_user_activity(session, record)
    else:
        for record in records:
            save_user_activity(session, record)


def save_repo_trashs(session, records, trace=None):
    for record in records:
        if record['op_type'] == 'delete':
            save_repo_trash(session, record)
        elif record['op_type'] == 'recover':
            restore_repo_trash(session, record)
        else:
            continue
        if trace is not None:
            trace.trash_committed += 1


def get_delete_records(session, repo_id, show_day, start, limit, keywords, time_from, time_to, op_users, suffixes):
    if show_day == 0:
        return [], 0
    elif show_day == -1:
        stmt = select(FileTrash).where(FileTrash.repo_id == repo_id)
        count_stmt = select(func.count(FileTrash.id)).where(FileTrash.repo_id == repo_id)

    else:
        conditions = [FileTrash.repo_id == repo_id]

        if time_from and time_to:
            time_from_dt = datetime.datetime.fromtimestamp(time_from)
            time_to_dt = datetime.datetime.fromtimestamp(time_to)
            conditions.extend([
                FileTrash.delete_time > time_from_dt,
                FileTrash.delete_time < time_to_dt
            ])
        else:
            _timestamp = datetime.datetime.now() - timedelta(days=show_day)
            conditions.append(FileTrash.delete_time > _timestamp)

        if keywords:
            file_name_expr = func.substr(
                FileTrash.obj_name,
                1,
                func.instr(FileTrash.obj_name, '.') - 1
            )
            conditions.append(file_name_expr.ilike(f"%{keywords}%"))

        if op_users:
            if isinstance(op_users, str):
                op_users = [op_users]
            conditions.append(FileTrash.user.in_(op_users))

        if suffixes:
            suffix_conditions = [FileTrash.obj_name.endswith(f'.{f_ext}') for f_ext in suffixes]
            conditions.append(or_(*suffix_conditions))

        stmt = select(FileTrash).where(*conditions)
        count_stmt = select(func.count(FileTrash.id)).where(*conditions)

    stmt = stmt.order_by(desc(FileTrash.delete_time))
    total_count = session.scalar(count_stmt)
    stmt = stmt.slice(start, start + limit)
    res = session.scalars(stmt).all()

    return res, total_count

def generate_activity_records(added_files, deleted_files, added_dirs,
        deleted_dirs, modified_files, renamed_files, moved_files, renamed_dirs,
        moved_dirs, commit, repo_id, parent, related_users, time, repo):

    OP_CREATE = 'create'
    OP_DELETE = 'delete'
    OP_EDIT = 'edit'
    OP_RENAME = 'rename'
    OP_MOVE = 'move'
    OP_RECOVER = 'recover'

    OBJ_FILE = 'file'
    OBJ_DIR = 'dir'

    if repo.repo_type == 'wiki':
        return [], []

    base_record = {
        'commit_id': commit.commit_id,
        'timestamp': time,
        'repo_id': repo_id,
        'related_users': related_users,
        'op_user': getattr(commit, 'creator_name', ''),
        'repo_name': repo.repo_name
    }
    base_trash_record = {
        'commit_id': commit.parent_id,
        'op_user': getattr(commit, 'creator_name', ''),
        'timestamp': time,
        'repo_id': repo_id,
    }
    records = []
    trash_records = []

    for de in added_files:
        record = copy.copy(base_record)
        trash_record = copy.copy(base_trash_record)
        op_type = ''
        if commit.description.startswith('Reverted'):
            op_type = OP_RECOVER
            trash_record['op_type'] = OP_RECOVER
            trash_record['obj_id'] = de.obj_id
            trash_record['obj_name'] = os.path.basename(de.path)
            trash_record['path'] = '/' if os.path.dirname(de.path) == '/' else os.path.dirname(de.path) + '/'
            trash_record['size'] = de.size
            trash_records.append(trash_record)
        else:
            op_type = OP_CREATE
        record['op_type'] = op_type
        record['obj_id'] = de.obj_id
        record['obj_type'] = OBJ_FILE
        record['path'] = de.path
        record['size'] = de.size
        records.append(record)

    for de in deleted_files:
        record = copy.copy(base_record)
        record['op_type'] = OP_DELETE
        record['obj_id'] = de.obj_id
        record['obj_type'] = OBJ_FILE
        record['size'] = de.size
        record['path'] = de.path
        records.append(record)

        trash_record = copy.copy(base_trash_record)
        trash_record['obj_type'] = 'file'
        trash_record['op_type'] = OP_DELETE
        trash_record['obj_id'] = de.obj_id
        trash_record['obj_name'] = os.path.basename(de.path)
        trash_record['path'] = '/' if os.path.dirname(de.path) == '/' else os.path.dirname(de.path) + '/'
        trash_record['size'] = de.size
        trash_records.append(trash_record)
    for de in added_dirs:
        record = copy.copy(base_record)
        trash_record = copy.copy(base_trash_record)
        op_type = ''
        if commit.description.startswith('Recovered'):
            op_type = OP_RECOVER
            trash_record['op_type'] = OP_RECOVER
            trash_record['obj_id'] = de.obj_id
            trash_record['obj_name'] = os.path.basename(de.path)
            trash_record['path'] = '/' if os.path.dirname(de.path) == '/' else os.path.dirname(de.path) + '/'
            trash_record['size'] = de.size
            trash_records.append(trash_record)
        else:
            op_type = OP_CREATE
        record['op_type'] = op_type
        record['obj_id'] = de.obj_id
        record['obj_type'] = OBJ_DIR
        record['path'] = de.path
        records.append(record)

    for de in deleted_dirs:
        record = copy.copy(base_record)
        record['op_type'] = OP_DELETE
        record['obj_id'] = de.obj_id
        record['obj_type'] = OBJ_DIR
        record['path'] = de.path
        records.append(record)

        trash_record = copy.copy(base_trash_record)
        trash_record['obj_type'] = 'dir'
        trash_record['op_type'] = OP_DELETE
        trash_record['obj_id'] = de.obj_id
        trash_record['obj_name'] = os.path.basename(de.path)
        trash_record['path'] = '/' if os.path.dirname(de.path) == '/' else os.path.dirname(de.path) + '/'
        trash_record['size'] = de.size
        trash_records.append(trash_record)
    for de in modified_files:
        record = copy.copy(base_record)
        op_type = ''
        if commit.description.startswith('Reverted'):
            op_type = OP_RECOVER
        else:
            op_type = OP_EDIT
        record['op_type'] = op_type
        record['obj_id'] = de.obj_id
        record['obj_type'] = OBJ_FILE
        record['path'] = de.path
        record['size'] = de.size
        records.append(record)

    for de in renamed_files:
        record = copy.copy(base_record)
        record['op_type'] = OP_RENAME
        record['obj_id'] = de.obj_id
        record['obj_type'] = OBJ_FILE
        record['path'] = de.new_path
        record['size'] = de.size
        record['old_path'] = de.path
        records.append(record)

    for de in moved_files:
        record = copy.copy(base_record)
        record['op_type'] = OP_MOVE
        record['obj_id'] = de.obj_id
        record['obj_type'] = OBJ_FILE
        record['path'] = de.new_path
        record['size'] = de.size
        record['old_path'] = de.path
        records.append(record)

    for de in renamed_dirs:
        record = copy.copy(base_record)
        record['op_type'] = OP_RENAME
        record['obj_id'] = de.obj_id
        record['obj_type'] = OBJ_DIR
        record['path'] = de.new_path
        record['size'] = de.size
        record['old_path'] = de.path
        records.append(record)

    for de in moved_dirs:
        record = copy.copy(base_record)
        record['op_type'] = OP_MOVE
        record['obj_id'] = de.obj_id
        record['obj_type'] = OBJ_DIR
        record['path'] = de.new_path
        record['size'] = de.size
        record['old_path'] = de.path
        records.append(record)

    filtered_records = []
    for record in records:
        if os.path.dirname(record['path']).startswith('/images/auto-upload'):
            continue
        if os.path.dirname(record['path']).startswith('/images/sdoc'):
            continue
        if os.path.dirname(record['path']).startswith('/_Internal'):
            continue
        if 'old_path' in record:
            record['old_path'] = record['old_path'].rstrip('/')
        record['path'] = record['path'].rstrip('/') if record['path'] != '/' else '/'
        filtered_records.append(record)
    return filtered_records, trash_records

def list_file_in_dir(repo_id, dirents, op_type):
    _dirents = copy.copy(dirents)
    files = []
    while True:
        try:
            d = _dirents.pop()
        except IndexError:
            break
        else:
            dir_obj = fs_mgr.load_seafdir(repo_id, 1, d.obj_id)
            new_path = None

            file_list = dir_obj.get_files_list()
            for _file in file_list:
                if op_type in ['rename', 'move']:
                    new_path = os.path.join(d.new_path, _file.name)
                new_file = DiffEntry(os.path.join(d.path, _file.name), _file.id, _file.size, new_path)
                files.append(new_file)

            subdir_list = dir_obj.get_subdirs_list()
            for _dir in subdir_list:
                if op_type in ['rename', 'move']:
                    new_path = os.path.join(d.new_path, _dir.name)
                new_dir = DiffEntry(os.path.join(d.path, _dir.name), _dir.id, new_path=new_path)
                _dirents.append(new_dir)

    return files

def generate_filehistory_records(added_files, deleted_files, added_dirs,
        deleted_dirs, modified_files, renamed_files, moved_files, renamed_dirs,
        moved_dirs, commit, repo_id, parent, time):

    OP_CREATE = 'create'
    OP_DELETE = 'delete'
    OP_EDIT = 'edit'
    OP_RENAME = 'rename'
    OP_MOVE = 'move'
    OP_RECOVER = 'recover'

    OBJ_FILE = 'file'
    OBJ_DIR = 'dir'

    repo = seafile_api.get_repo(repo_id)
    base_record = {
        'commit_id': commit.commit_id,
        'timestamp': time,
        'repo_id': repo_id,
        'op_user': getattr(commit, 'creator_name', '')
    }
    records = []

    _added_files = copy.copy(added_files)
    _added_files.extend(list_file_in_dir(repo_id, added_dirs, 'add'))
    for de in _added_files:
        record = copy.copy(base_record)
        if commit.description.startswith('Reverted') or commit.description.startswith('Recovered'):
            op_type = OP_RECOVER
        else:
            op_type = OP_CREATE
        record['op_type'] = op_type
        record['obj_id'] = de.obj_id
        record['path'] = de.path.rstrip('/')
        record['size'] = de.size
        records.append(record)

    _deleted_files = copy.copy(deleted_files)
    _deleted_files.extend(list_file_in_dir(repo_id, deleted_dirs, 'delete'))
    for de in _deleted_files:
        record = copy.copy(base_record)
        record['op_type'] = OP_DELETE
        record['obj_id'] = de.obj_id
        record['size'] = de.size
        record['path'] = de.path.rstrip('/')
        records.append(record)

    for de in modified_files:
        record = copy.copy(base_record)
        op_type = ''
        if commit.description.startswith('Reverted'):
            op_type = OP_RECOVER
        else:
            op_type = OP_EDIT
        record['op_type'] = op_type
        record['obj_id'] = de.obj_id
        record['path'] = de.path.rstrip('/')
        record['size'] = de.size
        records.append(record)

    _renamed_files = copy.copy(renamed_files)
    _renamed_files.extend(list_file_in_dir(repo_id, renamed_dirs, 'rename'))
    for de in _renamed_files:
        record = copy.copy(base_record)
        record['op_type'] = OP_RENAME
        record['obj_id'] = de.obj_id
        record['path'] = de.new_path.rstrip('/')
        record['size'] = de.size
        record['old_path'] = de.path.rstrip('/')
        records.append(record)

    _moved_files = copy.copy(moved_files)
    _moved_files.extend(list_file_in_dir(repo_id, moved_dirs, 'move'))
    for de in _moved_files:
        record = copy.copy(base_record)
        record['op_type'] = OP_MOVE
        record['obj_id'] = de.obj_id
        record['path'] = de.new_path.rstrip('/')
        record['size'] = de.size
        record['old_path'] = de.path.rstrip('/')
        records.append(record)

    return records


def save_file_histories(config, session, records):
    if not isinstance(records, list):
        return
    for record in records:
        if should_record(config, record):
            fh_threshold = int(get_opt_from_conf_or_env(config, 'FILE HISTORY', 'threshold', default=5))
            save_filehistory(session, fh_threshold, record)


def should_record(config, record):
    """ return True if record['path'] is a specified office file
    """
    suffix = 'md,txt,doc,docx,xls,xlsx,ppt,pptx,sdoc'
    fh_suffix_list = get_opt_from_conf_or_env(config, 'FILE HISTORY', 'suffix', default=suffix.strip(','))
    filename, suffix = splitext(record['path'])
    if suffix[1:] in fh_suffix_list:
        return True

    return False


def FileUpdateEventHandler(config, session, msg):
    logging.debug('[## DEBUG FILE UPDATE EVENT], msg: %s', msg)
    try:
        elements = json.loads(msg['content'])
    except:
        logging.warning("file update audit skipped: invalid message: %s", msg)
        return

    repo_id = elements.get('repo_id')
    commit_id = elements.get('commit_id')
    if not repo_id or not commit_id:
        logging.warning("file update audit skipped: invalid repo_id=%s commit_id=%s", repo_id, commit_id)
        return

    logging.debug('[## DEBUG FILE UPDATE EVENT], repo_id: %s, commit_id: %s', repo_id, commit_id)

    org_id = get_org_id_by_repo_id(repo_id)

    commit = get_commit(repo_id, 1, commit_id)
    logging.debug('[## DEBUG FILE UPDATE EVENT], commit: %s', commit)
    if commit is None:
        commit = get_commit(repo_id, 0, commit_id)
        logging.debug('[## DEBUG FILE UPDATE EVENT], commit2: %s', commit)
        if commit is None:
            logging.warning("file update audit skipped: commit not found: repo_id=%s commit_id=%s", repo_id, commit_id)
            return

    time = datetime.datetime.utcfromtimestamp(msg['ctime'])
    creator_name = getattr(commit, 'creator_name', '')
    if creator_name is None:
        creator_name = ''
    try:
        save_file_update_event(session, time, creator_name, org_id,
                               repo_id, commit_id, commit.desc)
    except Exception:
        logging.exception("file update audit failed: repo_id=%s commit_id=%s", repo_id, commit_id)
        raise

    logging.debug("file update audit saved: repo_id=%s commit_id=%s", repo_id, commit_id)

def FileAuditEventHandler(config, session, msg):
    logging.debug('[## DEBUG FILE AUDIT EVENT], msg: %s', msg)
    try:
        elements = json.loads(msg['content'])
    except:
        logging.warning("got bad message: %s", msg)
        return

    timestamp = datetime.datetime.utcfromtimestamp(msg['ctime'])
    msg_type = elements.get('msg_type')
    user_name = elements.get('user_name')
    ip = elements.get('ip')
    user_agent = elements.get('user_agent')
    repo_id = elements.get('repo_id')
    file_path = elements.get('file_path')
    if not file_path.startswith('/'):
        file_path = '/' + file_path

    org_id = get_org_id_by_repo_id(repo_id)

    try:
        save_file_audit_event(session, timestamp, msg_type, user_name, ip,
                              user_agent, org_id, repo_id, file_path)
    except Exception:
        logging.exception("file audit failed: msg_type=%s repo_id=%s file_path=%s",
                          msg_type, repo_id, file_path)
        raise

def PermAuditEventHandler(config, session, msg):
    try:
        elements = json.loads(msg['content'])
    except:
        logging.warning("got bad message: %s", msg)
        return

    timestamp = datetime.datetime.utcfromtimestamp(msg['ctime'])
    etype = elements.get('etype')
    from_user = elements.get('from_user')
    to = elements.get('to')
    repo_id = elements.get('repo_id')
    file_path = elements.get('file_path')
    perm = elements.get('perm')

    org_id = get_org_id_by_repo_id(repo_id)

    save_perm_audit_event(session, timestamp, etype, from_user, to,
                          org_id, repo_id, file_path, perm)


def register_handlers(handlers, enable_audit):
    handlers.add_handler('seaf_server.event:repo-update', RepoUpdateEventHandler)
    if enable_audit:
        handlers.add_handler('seaf_server.event:repo-update', FileUpdateEventHandler)
        handlers.add_handler('seaf_server.event:repo-download-sync', FileAuditEventHandler)
        handlers.add_handler('seaf_server.event:repo-upload-sync', FileAuditEventHandler)
        handlers.add_handler('seaf_server.event:seadrive-download-file', FileAuditEventHandler)

        handlers.add_handler('seahub.audit:file-download-web', FileAuditEventHandler)
        handlers.add_handler('seahub.audit:file-download-api', FileAuditEventHandler)
        handlers.add_handler('seahub.audit:file-download-share-link', FileAuditEventHandler)
        handlers.add_handler('seahub.audit:perm-change', PermAuditEventHandler)
