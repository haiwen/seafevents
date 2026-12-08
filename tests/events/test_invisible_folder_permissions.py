import datetime
import json
from configparser import ConfigParser
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from seafevents.events import handlers
from seafevents.utils import seafile_db


def test_invisible_permissions_are_scoped_to_the_library(monkeypatch):
    engine = create_engine('sqlite://')
    monkeypatch.setattr(seafile_db, '_get_session_factory', lambda: sessionmaker(bind=engine))

    with seafile_db.SeafileDB() as database:
        for statement in (
            'CREATE TABLE FolderUserPerm (repo_id TEXT, user TEXT, permission TEXT)',
            "INSERT INTO FolderUserPerm VALUES "
            "('repo', 'Direct', 'invisible'), ('repo', 'visible', 'r'), ('other', 'unrelated', 'invisible')",
            'CREATE TABLE FolderGroupPerm (repo_id TEXT, group_id INTEGER, permission TEXT)',
            "INSERT INTO FolderGroupPerm VALUES "
            "('repo', 1, 'invisible'), ('repo', 1, 'invisible'), ('repo', 2, 'r'), ('other', 3, 'invisible')",
        ):
            database.session.execute(text(statement))

        assert database.get_users_with_invisible_folder_permissions('repo') == {'direct'}
        assert database.get_users_with_invisible_folder_permissions('other') == {'unrelated'}
        assert database.get_users_with_invisible_folder_permissions('unrestricted') == set()
        assert database.get_groups_with_invisible_folder_permissions('repo') == {1}
        assert database.get_groups_with_invisible_folder_permissions('unrestricted') == set()
    engine.dispose()


@pytest.mark.parametrize('group_ids, expected', [([1], True), ([1, 2], True), ([1, 3], True), ([3], False), ([], False)])
def test_group_restriction_applies_if_any_membership_is_hidden(monkeypatch, group_ids, expected):
    get_groups = Mock(return_value=[SimpleNamespace(id=group_id) for group_id in group_ids])
    monkeypatch.setattr(handlers, 'ccnet_api', SimpleNamespace(get_groups=get_groups))

    assert handlers._has_invisible_folder_permission('user', 'owner', set(), {1, 2}) is expected
    get_groups.assert_called_once_with('user', return_ancestors=True)


def test_repo_update_filters_activity_and_monitor_recipients(monkeypatch):
    commit = SimpleNamespace(version=1, parent_id='parent', second_parent_id=None, root_id='new',
                             description='Added a file')
    parent = SimpleNamespace(root_id='old')
    differ = Mock()
    differ.diff.return_value = ([object()], [], [], [], [], [], [], [], [])
    api = SimpleNamespace(
        get_shared_users_by_repo=Mock(return_value=['Restricted', 'group-only', 'allowed', 'owner']),
        get_repo_owner=Mock(return_value='owner'),
        get_repo=Mock(return_value=SimpleNamespace(repo_type='')),
        check_permission_by_path=Mock(return_value='r'),
    )
    lookup = Mock(return_value={'restricted', 'owner'})
    group_lookup = Mock(return_value={1})
    database = SimpleNamespace(get_users_with_invisible_folder_permissions=lookup,
                               get_groups_with_invisible_folder_permissions=group_lookup)
    memberships = {'group-only': [SimpleNamespace(id=1), SimpleNamespace(id=2)], 'allowed': [SimpleNamespace(id=2)],
                   'monitor-only': [SimpleNamespace(id=1)]}
    get_groups = Mock(side_effect=lambda username, **kwargs: memberships[username])
    generate_activity = Mock(return_value=([], []))
    generate_monitor = Mock(return_value=[{'repo_id': 'repo'}])
    save_monitor = Mock()
    cache = Mock()
    cache.get.return_value = json.dumps(['group-only', 'allowed', 'owner', 'monitor-only'])
    monkeypatch.setattr(handlers, 'commit_mgr', SimpleNamespace(load_commit=Mock(side_effect=[commit, parent])))
    monkeypatch.setattr(handlers, 'CommitDiffer', Mock(return_value=differ))
    monkeypatch.setattr(handlers, 'get_org_id_by_repo_id', Mock(return_value=-1))
    monkeypatch.setattr(handlers, 'seafile_api', api)
    monkeypatch.setattr(handlers, 'cache', cache)
    monkeypatch.setattr(handlers, 'ccnet_api', SimpleNamespace(get_groups=get_groups))
    monkeypatch.setattr(handlers, 'IS_PRO_VERSION', True)
    monkeypatch.setattr(handlers, 'SeafileDB', lambda: nullcontext(database))
    monkeypatch.setattr(handlers, 'generate_activity_records', generate_activity)
    monkeypatch.setattr(handlers, 'generate_repo_monitor_records', generate_monitor)
    monkeypatch.setattr(handlers, 'save_message_to_user_notification', save_monitor)

    config = ConfigParser()
    config.read_dict({'FILE HISTORY': {'enabled': 'false'}})
    session = Mock()
    handlers.RepoUpdateEventHandler(config, session, {
        'content': json.dumps({'repo_id': 'repo', 'commit_id': 'commit'}), 'ctime': 0,
    })

    lookup.assert_called_once_with('repo')
    group_lookup.assert_called_once_with('repo')
    assert generate_activity.call_args.kwargs['related_users'] == ['allowed', 'owner']
    save_monitor.assert_called_once_with(session, generate_monitor.return_value, ['allowed', 'owner'])
    assert get_groups.call_count == 3


def test_activity_is_not_refreshed_for_previous_restricted_recipient(monkeypatch):
    session = Mock()
    activity = Mock()
    activity.first.return_value = SimpleNamespace(id=1)
    session.scalars.side_effect = [activity, iter(['allowed', 'restricted'])]
    save = Mock()
    refresh = Mock()
    monkeypatch.setattr(handlers, 'save_user_activity', save)
    monkeypatch.setattr(handlers, 'update_user_activity_timestamp', refresh)
    record = dict(op_type='edit', timestamp=datetime.datetime.now(), repo_id='repo',
                  path='/file', op_user='owner', related_users=['allowed'])

    handlers.save_user_activities(session, [dict(record, related_users=[])])
    save.assert_not_called()
    handlers.save_user_activities(session, [record])
    save.assert_called_once_with(session, record)
    refresh.assert_not_called()


def test_monitoring_skips_restricted_user_without_removing_subscription(monkeypatch):
    session = Mock()
    cache = Mock()
    cache.get.return_value = json.dumps(['Restricted', 'allowed'])
    monkeypatch.setattr(handlers, 'cache', cache)
    monkeypatch.setattr(handlers, 'seafile_api', SimpleNamespace(check_permission_by_path=Mock(return_value='r')))
    record = dict(repo_id='repo', repo_name='Library', commit_id='commit', timestamp=0, op_user='owner',
                  commit_diff=[dict(op_type='move', obj_type='file', path='/new', old_path='/old')])

    users = handlers.get_monitor_users(session, 'repo')
    eligible_users = handlers.get_eligible_monitor_users(session, 'repo', users, {'restricted'})
    handlers.save_message_to_user_notification(session, [record], eligible_users)

    session.execute.assert_called_once()
    sql = str(session.execute.call_args.args[0])
    assert "'allowed', 'repo_monitor'" in sql
    assert 'Restricted' not in sql
    assert json.loads(cache.set.call_args.args[1]) == ['Restricted', 'allowed']
