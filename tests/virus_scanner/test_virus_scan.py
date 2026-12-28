import importlib.util
import logging
import sys
import types
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, call

import pytest


@pytest.fixture(scope='module')
def virus_scan_module():
    package_name = 'virus_scanner_scan_for_test'
    package_dir = Path(__file__).resolve().parents[2] / 'virus_scanner'
    package = types.ModuleType(package_name)
    package.__path__ = [str(package_dir)]

    fake_seafobj = types.ModuleType('seafobj')
    fake_seafobj.fs_mgr = types.SimpleNamespace()
    fake_seafobj.block_mgr = types.SimpleNamespace()
    fake_seafobj.commit_mgr = types.SimpleNamespace()
    fake_seaserv = types.ModuleType('seaserv')
    fake_seaserv.seafile_api = types.SimpleNamespace()

    fake_db_oper = types.ModuleType(package_name + '.db_oper')
    fake_db_oper.DBOper = object
    fake_commit_differ = types.ModuleType(package_name + '.commit_differ')
    fake_commit_differ.CommitDiffer = object
    fake_thread_pool = types.ModuleType(package_name + '.thread_pool')
    fake_thread_pool.ThreadPool = object
    fake_scan_settings = types.ModuleType(package_name + '.scan_settings')
    fake_scan_settings.logger = logging.getLogger('virus_scan_test')

    fake_seafevents = types.ModuleType('seafevents')
    fake_seafevents.__path__ = []
    fake_utils = types.ModuleType('seafevents.utils')
    fake_utils.get_python_executable = lambda: 'python'
    fake_app = types.ModuleType('seafevents.app')
    fake_app.__path__ = []
    fake_config = types.ModuleType('seafevents.app.config')
    fake_config.SEAHUB_DIR = '/tmp'

    module_names = {
        package_name: package,
        package_name + '.db_oper': fake_db_oper,
        package_name + '.commit_differ': fake_commit_differ,
        package_name + '.thread_pool': fake_thread_pool,
        package_name + '.scan_settings': fake_scan_settings,
        'seafobj': fake_seafobj,
        'seaserv': fake_seaserv,
        'seafevents': fake_seafevents,
        'seafevents.utils': fake_utils,
        'seafevents.app': fake_app,
        'seafevents.app.config': fake_config,
    }
    saved = {name: sys.modules.get(name) for name in module_names}
    sys.modules.update(module_names)

    try:
        path = package_dir / 'virus_scan.py'
        spec = importlib.util.spec_from_file_location(
            package_name + '.virus_scan', path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
    finally:
        for name, original in saved.items():
            if original is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = original

    return module


@pytest.fixture
def auto_delete_time(virus_scan_module, monkeypatch):
    now = datetime(2026, 8, 24, 1, 10, 1, 123456, tzinfo=timezone.utc)
    clock = Mock(wraps=datetime)
    clock.now.return_value = now
    monkeypatch.setattr(virus_scan_module, 'datetime', clock)
    return now.replace(tzinfo=None, microsecond=0)


def saved_virus_record(record, vid=1, *, created=True, deleted=False, ignored=False):
    repo_id, _, path, file_id, _ = record
    return types.SimpleNamespace(
        vid=vid, repo_id=repo_id, file_path=path, file_id=file_id,
        created=created, has_deleted=deleted, has_ignored=ignored,
    )


@pytest.fixture
def scanner_with_infected_file(virus_scan_module, monkeypatch):
    module = virus_scan_module
    repo = types.SimpleNamespace(id='repo-id', version=2)
    api = types.SimpleNamespace(
        get_repo=Mock(return_value=repo),
        get_commit=Mock(),
        get_file_id_by_path=Mock(return_value='virus-id'),
        del_file=Mock(return_value=0),
    )
    monkeypatch.setattr(module, 'seafile_api', api)
    monkeypatch.setattr(module, 'commit_mgr', Mock())
    differ = Mock()
    differ.diff.return_value = [('/eicar.com.txt', 'virus-id', 68)]
    monkeypatch.setattr(module, 'CommitDiffer', Mock(return_value=differ))

    scanner = module.VirusScan.__new__(module.VirusScan)
    scanner.settings = types.SimpleNamespace(
        auto_delete=True, enable_send_mail=True, scan_cmd='clamdscan', threads=1)
    scanner.db_oper = Mock()
    scanner.db_oper.save_virus_records.side_effect = lambda records: (
        0, [saved_virus_record(records[0])],
    )
    scanner.db_oper.mark_virus_file_deleted.return_value = 0
    scanner.db_oper.get_unhandled_virus_files.return_value = []
    scanner.should_scan_file = Mock(return_value=True)
    scanner.scan_file_virus = Mock(return_value=(1, 'Eicar-Signature'))
    scanner.send_email = Mock()
    task = module.ScanTask('repo-id', 'head-commit-id', None)
    return scanner, task, api, differ


@pytest.mark.parametrize('auto_delete', [None, True])
def test_records_deleted_virus_reuploaded_unchanged_after_commit_diff(
        virus_scan_module, monkeypatch, auto_delete_time, auto_delete):
    module = virus_scan_module
    repo_id = 'repo-id'
    scan_commit_id = 'scan-commit-id'
    head_commit_id = 'head-commit-id'
    file_id = 'virus-file-id'
    repo = types.SimpleNamespace(id=repo_id, version=2)

    get_file_id = Mock(return_value=file_id)
    commits = {
        scan_commit_id: types.SimpleNamespace(
            root_id='scan-root-id', ctime=1787533200),
        head_commit_id: types.SimpleNamespace(
            root_id='head-root-id', ctime=1787533800),
    }
    get_repo = Mock(return_value=repo)
    get_commit = Mock(
        side_effect=lambda actual_repo_id, version, commit_id: commits[commit_id])
    get_current_file_id = Mock(return_value=file_id)
    del_file = Mock(return_value=0)
    monkeypatch.setattr(
        module, 'seafile_api',
        types.SimpleNamespace(
            get_repo=get_repo,
            get_commit=get_commit,
            get_file_id_by_commit_and_path=get_file_id,
            get_file_id_by_path=get_current_file_id,
            del_file=del_file,
        ),
        raising=False,
    )

    differ = Mock()
    differ.diff.return_value = []
    commit_differ = Mock(return_value=differ)
    monkeypatch.setattr(module, 'CommitDiffer', commit_differ)
    root_ids = {
        scan_commit_id: 'scan-root-id',
        head_commit_id: 'head-root-id',
    }
    get_commit_root_id = Mock(
        side_effect=lambda actual_repo_id, version, commit_id: root_ids[commit_id])
    monkeypatch.setattr(
        module, 'commit_mgr',
        types.SimpleNamespace(get_commit_root_id=get_commit_root_id))

    record = (repo_id, head_commit_id, '/nested/eicar.com.txt',
              file_id, 'Eicar-Signature')
    db_oper = Mock()
    db_oper.get_deleted_virus_files.return_value = [
        ('/nested/eicar.com.txt', file_id, 'Eicar-Signature'),
    ]
    db_oper.save_virus_records.return_value = (0, [saved_virus_record(record)])
    db_oper.mark_virus_file_deleted.return_value = 0
    db_oper.get_unhandled_virus_files.return_value = []
    operations = Mock()
    operations.attach_mock(db_oper.save_virus_records, 'save')
    operations.attach_mock(del_file, 'delete')
    operations.attach_mock(db_oper.mark_virus_file_deleted, 'mark')
    scanner = module.VirusScan.__new__(module.VirusScan)
    scanner.db_oper = db_oper
    scanner.scan_file_virus = Mock(return_value=(1, 'Eicar-Signature'))
    scanner.settings = types.SimpleNamespace(
        enable_send_mail=False,
        scan_cmd='clamdscan',
    )
    if auto_delete is not None:
        scanner.settings.auto_delete = auto_delete
    operations.attach_mock(scanner.scan_file_virus, 'scan')

    scanner.scan_virus(module.ScanTask(
        repo_id, head_commit_id, scan_commit_id))

    get_repo.assert_called_once_with(repo_id)
    assert get_commit_root_id.call_args_list == [
        ((repo_id, 1, scan_commit_id),),
        ((repo_id, 1, head_commit_id),),
    ]
    assert get_commit.call_args_list == [
        ((repo_id, 2, scan_commit_id),),
        ((repo_id, 2, head_commit_id),),
    ]
    commit_differ.assert_called_once_with(
        repo_id, 1, 'scan-root-id', 'head-root-id')
    db_oper.get_deleted_virus_files.assert_called_once_with(
        repo_id,
        datetime(2026, 8, 24, 1, 0, 0),
        datetime(2026, 8, 24, 1, 10, 0),
    )
    get_file_id.assert_called_once_with(
        repo_id, head_commit_id, '/nested/eicar.com.txt')
    if auto_delete:
        assert get_current_file_id.call_args_list == [
            call(repo_id, '/nested/eicar.com.txt'),
            call(repo_id, '/nested/eicar.com.txt'),
        ]
        assert operations.mock_calls == [
            call.save([record]),
            call.scan(repo_id, file_id, '/nested/eicar.com.txt'),
            call.delete(repo_id, '/nested', '["eicar.com.txt"]', 'seafevents'),
            call.mark(1, auto_delete_time),
        ]
    else:
        get_current_file_id.assert_not_called()
        assert operations.mock_calls == [call.save([record])]
    db_oper.update_vscan_record.assert_called_once_with(repo_id, head_commit_id)


@pytest.mark.parametrize('restored_scan_result', [(0, None), (-1, None)])
def test_restored_deleted_record_requires_reverify_before_auto_delete(
        virus_scan_module, monkeypatch, auto_delete_time, restored_scan_result):
    module = virus_scan_module
    repo_id = 'repo-id'
    scan_commit_id = 'scan-commit-id'
    head_commit_id = 'head-commit-id'
    repo = types.SimpleNamespace(id=repo_id, version=2)
    commits = {
        scan_commit_id: types.SimpleNamespace(
            root_id='scan-root-id', ctime=1787533200),
        head_commit_id: types.SimpleNamespace(
            root_id='head-root-id', ctime=1787533800),
    }
    file_ids_by_path = {
        '/restored-clean.txt': 'clean-fid',
        '/restored-virus.txt': 'virus-fid',
    }
    del_file = Mock(return_value=0)
    monkeypatch.setattr(
        module, 'seafile_api',
        types.SimpleNamespace(
            get_repo=Mock(return_value=repo),
            get_commit=Mock(side_effect=lambda r, v, cid: commits[cid]),
            get_file_id_by_commit_and_path=Mock(
                side_effect=lambda r, cid, path: file_ids_by_path[path]),
            get_file_id_by_path=Mock(
                side_effect=lambda r, path: file_ids_by_path[path]),
            del_file=del_file,
        ),
        raising=False,
    )
    differ = Mock()
    differ.diff.return_value = []
    monkeypatch.setattr(module, 'CommitDiffer', Mock(return_value=differ))
    monkeypatch.setattr(
        module, 'commit_mgr',
        types.SimpleNamespace(get_commit_root_id=Mock(side_effect=['scan-root-id', 'head-root-id'])),
    )

    clean_record = (repo_id, head_commit_id, '/restored-clean.txt', 'clean-fid', 'Old-Sig')
    virus_record = (repo_id, head_commit_id, '/restored-virus.txt', 'virus-fid', 'Eicar-Signature')
    db_oper = Mock()
    db_oper.get_deleted_virus_files.return_value = [
        ('/restored-clean.txt', 'clean-fid', 'Old-Sig'),
        ('/restored-virus.txt', 'virus-fid', 'Eicar-Signature'),
    ]
    db_oper.save_virus_records.side_effect = [
        (0, [saved_virus_record(clean_record, 1)]),
        (0, [saved_virus_record(virus_record, 2)]),
    ]
    db_oper.mark_virus_file_deleted.return_value = 0
    db_oper.get_unhandled_virus_files.return_value = []

    scanner = module.VirusScan.__new__(module.VirusScan)
    scanner.db_oper = db_oper
    scanner.settings = types.SimpleNamespace(
        auto_delete=True,
        enable_send_mail=False,
        scan_cmd='clamdscan',
    )
    scanner.scan_file_virus = Mock(side_effect=[
        restored_scan_result,
        (1, 'Eicar-Signature'),
    ])

    scanner.scan_virus(module.ScanTask(repo_id, head_commit_id, scan_commit_id))

    assert scanner.scan_file_virus.call_args_list == [
        call(repo_id, 'clean-fid', '/restored-clean.txt'),
        call(repo_id, 'virus-fid', '/restored-virus.txt'),
    ]
    del_file.assert_called_once_with(repo_id, '/', '["restored-virus.txt"]', 'seafevents')
    db_oper.mark_virus_file_deleted.assert_called_once_with(2, auto_delete_time)
    db_oper.update_vscan_record.assert_called_once_with(repo_id, head_commit_id)


def test_auto_delete_disabled_keeps_legacy_record(scanner_with_infected_file):
    scanner, task, api, _ = scanner_with_infected_file
    scanner.settings.auto_delete = False
    record = (task.repo_id, task.head_commit_id, '/eicar.com.txt',
              'virus-id', 'Eicar-Signature')

    scanner.scan_virus(task)

    api.get_file_id_by_path.assert_not_called()
    api.del_file.assert_not_called()
    scanner.db_oper.save_virus_records.assert_called_once_with([record])
    scanner.db_oper.get_unhandled_virus_files.assert_not_called()
    scanner.db_oper.mark_virus_file_deleted.assert_not_called()
    scanner.send_email.assert_called_once_with([record])
    scanner.db_oper.update_vscan_record.assert_called_once_with(task.repo_id, task.head_commit_id)


@pytest.mark.parametrize('path, parent_dir, delete_result', [
    ('/eicar.com.txt', '/', 0),
    ('/nested/eicar.com.txt', '/nested', None),
])
def test_auto_deletes_current_infected_file(
        scanner_with_infected_file, virus_scan_module, auto_delete_time,
        path, parent_dir, delete_result):
    scanner, task, api, differ = scanner_with_infected_file
    differ.diff.return_value = [(path, 'virus-id', 68)]
    api.del_file.return_value = delete_result
    record = (task.repo_id, task.head_commit_id, path, 'virus-id', 'Eicar-Signature')
    operations = Mock()
    operations.attach_mock(scanner.db_oper.save_virus_records, 'save')
    operations.attach_mock(api.del_file, 'delete')
    operations.attach_mock(scanner.db_oper.mark_virus_file_deleted, 'mark')

    scanner.scan_virus(task)

    api.get_file_id_by_path.assert_called_once_with(task.repo_id, path)
    assert operations.mock_calls == [
        call.save([record]),
        call.delete(task.repo_id, parent_dir, '["eicar.com.txt"]', 'seafevents'),
        call.mark(1, auto_delete_time),
    ]
    virus_scan_module.datetime.now.assert_called_once_with(timezone.utc)
    scanner.send_email.assert_called_once_with([record])
    scanner.db_oper.update_vscan_record.assert_called_once_with(task.repo_id, task.head_commit_id)


@pytest.mark.parametrize('failure', ['lookup', 'delete_exception', 'delete_error'])
def test_auto_delete_failure_retries_on_next_scan_of_unchanged_repo(
        scanner_with_infected_file, virus_scan_module, auto_delete_time,
        monkeypatch, failure, caplog):
    scanner, task, api, differ = scanner_with_infected_file
    differ.diff.return_value.append(('/other.txt', 'other-virus-id', 68))
    first_record = (task.repo_id, task.head_commit_id, '/eicar.com.txt',
                    'virus-id', 'Eicar-Signature')
    second_record = (task.repo_id, task.head_commit_id, '/other.txt',
                     'other-virus-id', 'Eicar-Signature')
    scanner.db_oper.save_virus_records.side_effect = [
        (0, [saved_virus_record(first_record, 1)]),
        (0, [saved_virus_record(second_record, 2)]),
    ]
    scanner.db_oper.get_unhandled_virus_files.return_value = [
        (1, task.repo_id, '/eicar.com.txt', 'virus-id'),
    ]
    if failure == 'lookup':
        api.get_file_id_by_path.side_effect = [
            RuntimeError('lookup failed'), 'other-virus-id', 'virus-id', 'virus-id',
        ]
    else:
        api.get_file_id_by_path.side_effect = [
            'virus-id', 'other-virus-id', 'virus-id', 'virus-id',
        ]
        first_result = RuntimeError('delete failed') if failure == 'delete_exception' else -1
        api.del_file.side_effect = [first_result, 0, 0]

    scanner.scan_virus(task)

    expected_calls = [call(task.repo_id, '/', '["other.txt"]', 'seafevents')]
    if failure != 'lookup':
        expected_calls.insert(0, call(task.repo_id, '/', '["eicar.com.txt"]', 'seafevents'))
    assert api.del_file.call_args_list == expected_calls
    assert '/eicar.com.txt' in caplog.text
    assert scanner.db_oper.save_virus_records.call_args_list == [
        call([first_record]), call([second_record]),
    ]
    scanner.db_oper.mark_virus_file_deleted.assert_called_once_with(2, auto_delete_time)
    scanner.db_oper.update_vscan_record.assert_called_once_with(task.repo_id, task.head_commit_id)

    scanner.db_oper.get_repo_list.return_value = [
        (task.repo_id, task.head_commit_id, task.head_commit_id),
        ('other-repo', 'other-head', 'other-head'),
    ]
    scanner.db_oper.get_repos_with_unhandled_virus_files.return_value = {task.repo_id}
    thread_pool = Mock()
    thread_pool.put_task.side_effect = scanner.scan_virus
    monkeypatch.setattr(virus_scan_module, 'ThreadPool', Mock(return_value=thread_pool))

    scanner.start()

    thread_pool.put_task.assert_called_once()
    retry_task = thread_pool.put_task.call_args.args[0]
    assert retry_task.repo_id == task.repo_id
    assert retry_task.head_commit_id == retry_task.scan_commit_id == task.head_commit_id
    differ.diff.assert_called_once_with()
    assert scanner.db_oper.get_unhandled_virus_files.call_args_list == [
        call(task.repo_id), call(task.repo_id),
    ]
    expected_calls.append(call(task.repo_id, '/', '["eicar.com.txt"]', 'seafevents'))
    assert api.del_file.call_args_list == expected_calls
    assert scanner.db_oper.mark_virus_file_deleted.call_args_list == [
        call(2, auto_delete_time), call(1, auto_delete_time),
    ]
    assert scanner.db_oper.save_virus_records.call_count == 2
    assert scanner.scan_file_virus.call_args_list == [
        call(task.repo_id, 'virus-id', '/eicar.com.txt'),
        call(task.repo_id, 'other-virus-id', '/other.txt'),
        call(task.repo_id, 'virus-id', '/eicar.com.txt'),
    ]
    scanner.send_email.assert_called_once_with([first_record, second_record])
    scanner.db_oper.update_vscan_record.assert_called_once_with(task.repo_id, task.head_commit_id)


@pytest.mark.parametrize('current_file_id', [None, 'newer-file-id'])
def test_auto_delete_marks_removed_or_replaced_file(
        scanner_with_infected_file, auto_delete_time, current_file_id):
    scanner, task, api, _ = scanner_with_infected_file
    api.get_file_id_by_path.return_value = current_file_id

    scanner.scan_virus(task)

    api.get_file_id_by_path.assert_called_once_with(task.repo_id, '/eicar.com.txt')
    api.del_file.assert_not_called()
    scanner.db_oper.mark_virus_file_deleted.assert_called_once_with(1, auto_delete_time)


@pytest.mark.parametrize('save_result', [(-1, []), (0, [])])
def test_auto_delete_requires_persisted_record(scanner_with_infected_file, save_result):
    scanner, task, api, _ = scanner_with_infected_file
    scanner.db_oper.save_virus_records.side_effect = None
    scanner.db_oper.save_virus_records.return_value = save_result

    scanner.scan_virus(task)

    scanner.db_oper.save_virus_records.assert_called_once()
    api.get_file_id_by_path.assert_not_called()
    api.del_file.assert_not_called()
    scanner.db_oper.mark_virus_file_deleted.assert_not_called()
    scanner.send_email.assert_not_called()
    scanner.db_oper.update_vscan_record.assert_not_called()


def test_partial_scan_failure_handles_infected_file_and_reuses_record_on_rescan(
        scanner_with_infected_file, auto_delete_time):
    scanner, task, api, differ = scanner_with_infected_file
    differ.diff.return_value.append(('/other.txt', 'other-id', 68))
    scanner.scan_file_virus.side_effect = [
        (1, 'Eicar-Signature'), (-1, None), (1, 'Eicar-Signature'), (0, None),
    ]
    record = (task.repo_id, task.head_commit_id, '/eicar.com.txt',
              'virus-id', 'Eicar-Signature')
    scanner.db_oper.save_virus_records.side_effect = [
        (0, [saved_virus_record(record)]),
        (0, [saved_virus_record(record, created=False, deleted=True)]),
    ]

    scanner.scan_virus(task)

    scanner.db_oper.save_virus_records.assert_called_once_with([record])
    api.del_file.assert_called_once_with(task.repo_id, '/', '["eicar.com.txt"]', 'seafevents')
    scanner.db_oper.mark_virus_file_deleted.assert_called_once_with(1, auto_delete_time)
    scanner.send_email.assert_called_once_with([record])
    scanner.db_oper.update_vscan_record.assert_not_called()

    scanner.scan_virus(task)

    assert scanner.db_oper.save_virus_records.call_args_list == [call([record]), call([record])]
    api.del_file.assert_called_once()
    scanner.db_oper.mark_virus_file_deleted.assert_called_once()
    scanner.send_email.assert_called_once_with([record])
    scanner.db_oper.update_vscan_record.assert_called_once_with(task.repo_id, task.head_commit_id)


def test_ignored_existing_record_is_not_auto_deleted(scanner_with_infected_file):
    scanner, task, api, _ = scanner_with_infected_file
    record = (task.repo_id, task.head_commit_id, '/eicar.com.txt',
              'virus-id', 'Eicar-Signature')
    scanner.db_oper.save_virus_records.side_effect = None
    scanner.db_oper.save_virus_records.return_value = (
        0, [saved_virus_record(record, created=False, ignored=True)],
    )

    scanner.scan_virus(task)

    scanner.db_oper.save_virus_records.assert_called_once_with([record])
    api.get_file_id_by_path.assert_not_called()
    api.del_file.assert_not_called()
    scanner.db_oper.mark_virus_file_deleted.assert_not_called()
    scanner.send_email.assert_not_called()
    scanner.db_oper.update_vscan_record.assert_called_once_with(task.repo_id, task.head_commit_id)


@pytest.mark.parametrize('same_commit', [False, True])
def test_reconciles_removed_pending_file_without_scanning(
        scanner_with_infected_file, virus_scan_module, auto_delete_time, same_commit):
    scanner, task, api, differ = scanner_with_infected_file
    if same_commit:
        task.scan_commit_id = task.head_commit_id
    differ.diff.return_value = []
    api.get_file_id_by_path.return_value = None
    scanner.db_oper.get_unhandled_virus_files.return_value = [
        (1, task.repo_id, '/eicar.com.txt', 'virus-id'),
    ]

    scanner.scan_virus(task)

    scanner.db_oper.get_unhandled_virus_files.assert_called_once_with(task.repo_id)
    api.get_file_id_by_path.assert_called_once_with(task.repo_id, '/eicar.com.txt')
    api.del_file.assert_not_called()
    scanner.db_oper.mark_virus_file_deleted.assert_called_once_with(1, auto_delete_time)
    scanner.scan_file_virus.assert_not_called()
    scanner.db_oper.save_virus_records.assert_not_called()
    scanner.send_email.assert_not_called()
    if same_commit:
        virus_scan_module.CommitDiffer.assert_not_called()
        scanner.db_oper.update_vscan_record.assert_not_called()
    else:
        differ.diff.assert_called_once_with()
        scanner.db_oper.update_vscan_record.assert_called_once_with(task.repo_id, task.head_commit_id)


@pytest.mark.parametrize('ret_code, expected', [
    (3, (0, None)),
    (2, (1, 'Eicar-Signature')),
    (0, (-1, None)),
    (1, (-1, None)),
    (99, (-1, None)),
])
def test_parse_scan_result_treats_unmatched_codes_as_failure(
        virus_scan_module, ret_code, expected):
    scanner = virus_scan_module.VirusScan.__new__(virus_scan_module.VirusScan)
    scanner.settings = types.SimpleNamespace(
        nonvir_codes=['3'],
        vir_codes=['2'],
    )

    assert scanner.parse_scan_result(ret_code, '/tmp/file: Eicar-Signature FOUND\n') == expected


@pytest.mark.parametrize('unmatched_code', [0, 1])
def test_unmatched_exit_code_does_not_trigger_auto_delete_or_advance_progress(
        scanner_with_infected_file, unmatched_code):
    scanner, task, api, _ = scanner_with_infected_file
    scanner.settings.nonvir_codes = ['3']
    scanner.settings.vir_codes = ['2']
    scanner.scan_file_virus.side_effect = (
        lambda repo_id, file_id, file_path: scanner.parse_scan_result(
            unmatched_code, '/tmp/file: Eicar-Signature FOUND\n')
    )

    scanner.scan_virus(task)

    scanner.db_oper.save_virus_records.assert_not_called()
    api.get_file_id_by_path.assert_not_called()
    api.del_file.assert_not_called()
    scanner.db_oper.mark_virus_file_deleted.assert_not_called()
    scanner.send_email.assert_not_called()
    scanner.db_oper.update_vscan_record.assert_not_called()


@pytest.mark.parametrize('legacy_scan_result', [(0, None), (-1, None)])
def test_pending_legacy_false_positive_does_not_auto_delete_while_confirmed_retries(
        scanner_with_infected_file, virus_scan_module, auto_delete_time,
        legacy_scan_result):
    scanner, task, api, _ = scanner_with_infected_file
    task.scan_commit_id = task.head_commit_id
    scanner.db_oper.get_unhandled_virus_files.return_value = [
        (1, task.repo_id, '/legacy-false-positive.txt', 'legacy-fid'),
        (2, task.repo_id, '/confirmed-virus.txt', 'virus-fid'),
    ]
    api.get_file_id_by_path.side_effect = ['legacy-fid', 'virus-fid', 'virus-fid']
    scanner.scan_file_virus.side_effect = [
        legacy_scan_result,
        (1, 'Eicar-Signature'),
    ]

    scanner.scan_virus(task)

    virus_scan_module.CommitDiffer.assert_not_called()
    assert scanner.scan_file_virus.call_args_list == [
        call(task.repo_id, 'legacy-fid', '/legacy-false-positive.txt'),
        call(task.repo_id, 'virus-fid', '/confirmed-virus.txt'),
    ]
    api.del_file.assert_called_once_with(
        task.repo_id, '/', '["confirmed-virus.txt"]', 'seafevents')
    scanner.db_oper.mark_virus_file_deleted.assert_called_once_with(2, auto_delete_time)
    scanner.db_oper.save_virus_records.assert_not_called()
    scanner.send_email.assert_not_called()
    scanner.db_oper.update_vscan_record.assert_not_called()


@pytest.mark.parametrize('second_file_id', [None, 'newer-file-id'])
def test_pending_auto_delete_skips_delete_if_changed_during_reverify(
        scanner_with_infected_file, auto_delete_time, second_file_id):
    scanner, task, api, _ = scanner_with_infected_file
    task.scan_commit_id = task.head_commit_id
    scanner.db_oper.get_unhandled_virus_files.return_value = [
        (1, task.repo_id, '/eicar.com.txt', 'virus-id'),
    ]
    api.get_file_id_by_path.side_effect = ['virus-id', second_file_id]
    scanner.scan_file_virus.return_value = (1, 'Eicar-Signature')

    scanner.scan_virus(task)

    assert api.get_file_id_by_path.call_args_list == [
        call(task.repo_id, '/eicar.com.txt'),
        call(task.repo_id, '/eicar.com.txt'),
    ]
    scanner.scan_file_virus.assert_called_once_with(task.repo_id, 'virus-id', '/eicar.com.txt')
    api.del_file.assert_not_called()
    scanner.db_oper.mark_virus_file_deleted.assert_called_once_with(1, auto_delete_time)
