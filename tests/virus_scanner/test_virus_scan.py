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
        auto_delete=True, enable_send_mail=True, scan_cmd='clamdscan')
    scanner.db_oper = Mock()
    scanner.db_oper.add_virus_record.return_value = 0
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

    db_oper = types.SimpleNamespace(
        get_deleted_virus_files=Mock(return_value=[
            ('/nested/eicar.com.txt', file_id, 'Eicar-Signature'),
        ]),
        add_virus_record=Mock(return_value=0),
        update_vscan_record=Mock(),
    )
    scanner = module.VirusScan.__new__(module.VirusScan)
    scanner.db_oper = db_oper
    scanner.settings = types.SimpleNamespace(
        enable_send_mail=False,
        scan_cmd='clamdscan',
    )
    if auto_delete is not None:
        scanner.settings.auto_delete = auto_delete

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
    record = (repo_id, head_commit_id, '/nested/eicar.com.txt',
              file_id, 'Eicar-Signature')
    if auto_delete:
        get_current_file_id.assert_called_once_with(repo_id, '/nested/eicar.com.txt')
        del_file.assert_called_once_with(repo_id, '/nested', '["eicar.com.txt"]', 'seafevents')
        db_oper.add_virus_record.assert_called_once_with([(*record, True, auto_delete_time)])
    else:
        get_current_file_id.assert_not_called()
        del_file.assert_not_called()
        db_oper.add_virus_record.assert_called_once_with([record])
    db_oper.update_vscan_record.assert_called_once_with(repo_id, head_commit_id)


def test_auto_delete_disabled_keeps_legacy_record(scanner_with_infected_file):
    scanner, task, api, _ = scanner_with_infected_file
    scanner.settings.auto_delete = False
    record = (task.repo_id, task.head_commit_id, '/eicar.com.txt',
              'virus-id', 'Eicar-Signature')

    scanner.scan_virus(task)

    api.get_file_id_by_path.assert_not_called()
    api.del_file.assert_not_called()
    scanner.db_oper.add_virus_record.assert_called_once_with([record])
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

    scanner.scan_virus(task)

    api.get_file_id_by_path.assert_called_once_with(task.repo_id, path)
    api.del_file.assert_called_once_with(
        task.repo_id, parent_dir, '["eicar.com.txt"]', 'seafevents')
    virus_scan_module.datetime.now.assert_called_once_with(timezone.utc)
    scanner.db_oper.add_virus_record.assert_called_once_with([(*record, True, auto_delete_time)])
    scanner.send_email.assert_called_once_with([record])
    scanner.db_oper.update_vscan_record.assert_called_once_with(task.repo_id, task.head_commit_id)


@pytest.mark.parametrize('failure', ['lookup', 'delete_exception', 'delete_error'])
def test_auto_delete_failure_does_not_block_next_file(
        scanner_with_infected_file, auto_delete_time, failure, caplog):
    scanner, task, api, differ = scanner_with_infected_file
    differ.diff.return_value.append(('/other.txt', 'other-virus-id', 68))
    if failure == 'lookup':
        api.get_file_id_by_path.side_effect = [RuntimeError('lookup failed'), 'other-virus-id']
    else:
        api.get_file_id_by_path.side_effect = ['virus-id', 'other-virus-id']
        first_result = RuntimeError('delete failed') if failure == 'delete_exception' else -1
        api.del_file.side_effect = [first_result, 0]

    scanner.scan_virus(task)

    expected_calls = [call(task.repo_id, '/', '["other.txt"]', 'seafevents')]
    if failure != 'lookup':
        expected_calls.insert(0, call(task.repo_id, '/', '["eicar.com.txt"]', 'seafevents'))
    assert api.del_file.call_args_list == expected_calls
    assert '/eicar.com.txt' in caplog.text
    scanner.db_oper.add_virus_record.assert_called_once_with([
        (task.repo_id, task.head_commit_id, '/eicar.com.txt',
         'virus-id', 'Eicar-Signature', False, None),
        (task.repo_id, task.head_commit_id, '/other.txt',
         'other-virus-id', 'Eicar-Signature', True, auto_delete_time),
    ])
    scanner.db_oper.update_vscan_record.assert_called_once_with(task.repo_id, task.head_commit_id)


@pytest.mark.parametrize('current_file_id', [None, 'newer-file-id'])
def test_auto_delete_marks_removed_or_replaced_file(
        scanner_with_infected_file, auto_delete_time, current_file_id):
    scanner, task, api, _ = scanner_with_infected_file
    api.get_file_id_by_path.return_value = current_file_id

    scanner.scan_virus(task)

    api.get_file_id_by_path.assert_called_once_with(task.repo_id, '/eicar.com.txt')
    api.del_file.assert_not_called()
    scanner.db_oper.add_virus_record.assert_called_once_with([
        (task.repo_id, task.head_commit_id, '/eicar.com.txt',
         'virus-id', 'Eicar-Signature', True, auto_delete_time),
    ])


def test_auto_delete_requires_successful_scan(scanner_with_infected_file):
    scanner, task, api, differ = scanner_with_infected_file
    differ.diff.return_value.append(('/other.txt', 'other-id', 68))
    scanner.scan_file_virus.side_effect = [(1, 'Eicar-Signature'), (-1, None)]

    scanner.scan_virus(task)

    api.get_file_id_by_path.assert_not_called()
    api.del_file.assert_not_called()
    scanner.db_oper.add_virus_record.assert_not_called()
    scanner.send_email.assert_not_called()
    scanner.db_oper.update_vscan_record.assert_not_called()
