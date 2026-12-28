import importlib.util
import logging
import sys
import types
from datetime import datetime
from pathlib import Path

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import DeclarativeBase, sessionmaker


@pytest.fixture(scope='module')
def db_modules():
    class TestBase(DeclarativeBase):
        pass

    package_name = 'virus_scanner_for_test'
    package_dir = Path(__file__).resolve().parents[2] / 'virus_scanner'

    package = types.ModuleType(package_name)
    package.__path__ = [str(package_dir)]

    fake_seafevents = types.ModuleType('seafevents')
    fake_seafevents.__path__ = []
    fake_db = types.ModuleType('seafevents.db')
    fake_db.Base = TestBase
    fake_db.SeafBase = types.SimpleNamespace(classes=types.SimpleNamespace())

    fake_scan_settings = types.ModuleType(package_name + '.scan_settings')
    fake_scan_settings.logger = logging.getLogger('virus_scan_test')

    saved_modules = {
        name: sys.modules.get(name)
        for name in ('seafevents', 'seafevents.db')
    }
    sys.modules[package_name] = package
    sys.modules[package_name + '.scan_settings'] = fake_scan_settings
    sys.modules['seafevents'] = fake_seafevents
    sys.modules['seafevents.db'] = fake_db

    try:
        models = load_module(package_name + '.models', package_dir / 'models.py')
        db_oper = load_module(package_name + '.db_oper', package_dir / 'db_oper.py')
    finally:
        for name, original in saved_modules.items():
            if original is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = original

    return models, db_oper, TestBase


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def db_oper(db_modules):
    models, db_oper_module, base = db_modules
    engine = create_engine('sqlite:///:memory:')
    base.metadata.create_all(engine)
    session_cls = sessionmaker(bind=engine)
    settings = types.SimpleNamespace(
        session_cls=session_cls,
        seaf_session_cls=None,
    )
    return models, db_oper_module, db_oper_module.DBOper(settings), session_cls


def test_persists_file_id_and_marks_actual_delete_time(db_oper):
    models, db_oper_module, oper, session_cls = db_oper

    assert oper.add_virus_record([
        ('repo-id', 'commit-id', '/eicar.com.txt', 'virus-id', 'Eicar-Signature'),
    ]) == 0

    with session_cls() as session:
        stored = session.scalars(select(models.VirusFile)).one()
        assert stored.file_id == 'virus-id'
        assert stored.deleted_at is None
        assert db_oper_module.delete_virus_file(session, stored.vid) == 0

    with session_cls() as session:
        stored = session.scalars(select(models.VirusFile)).one()
        assert stored.has_deleted is True
        assert isinstance(stored.deleted_at, datetime)
        assert stored.deleted_at.microsecond == 0


def test_mark_virus_file_deleted_uses_supplied_time(db_oper):
    models, _, oper, session_cls = db_oper
    deleted_at = datetime(2026, 8, 24, 1, 5, 0)

    ret, saved = oper.save_virus_records([
        ('repo-id', 'commit-id', '/active.txt', 'active-id', 'Active'),
        ('repo-id', 'commit-id', '/deleted.txt', 'deleted-id', 'Deleted'),
    ])
    assert ret == 0
    assert oper.mark_virus_file_deleted(saved[1].vid, deleted_at) == 0

    with session_cls() as session:
        active, deleted = session.scalars(
            select(models.VirusFile).order_by(models.VirusFile.vid)).all()
        assert active.has_deleted is False
        assert active.has_ignored is False
        assert active.deleted_at is None
        assert deleted.has_deleted is True
        assert deleted.has_ignored is False
        assert deleted.deleted_at == deleted_at

    assert oper.get_deleted_virus_files(
        'repo-id', datetime(2026, 8, 24, 1), datetime(2026, 8, 24, 1, 10)) == [
            ('/deleted.txt', 'deleted-id', 'Deleted'),
        ]


@pytest.mark.parametrize('file_id', ['virus-id', None])
def test_save_virus_records_reuses_same_commit(db_oper, file_id):
    models, db_oper_module, oper, session_cls = db_oper
    record = ('repo-id', 'commit-id', '/virus.txt', file_id, 'Signature')

    ret, saved = oper.save_virus_records(iter([record, record]))

    assert ret == 0
    created, existing = saved
    assert created == db_oper_module.SavedVirusRecord(
        created.vid, *record, True, False, False)
    assert existing == db_oper_module.SavedVirusRecord(
        created.vid, *record, False, False, False)
    with session_cls() as session:
        assert session.scalars(select(models.VirusFile)).one().vid == created.vid


@pytest.mark.parametrize('ignored', [False, True])
def test_save_virus_records_reuses_undeleted_record_across_commits(db_oper, ignored):
    models, db_oper_module, oper, session_cls = db_oper
    record = ('repo-id', 'commit-id', '/virus.txt', 'virus-id', 'Signature')
    ret, saved = oper.save_virus_records([record])
    assert ret == 0
    with session_cls() as session:
        assert db_oper_module.operate_virus_file(session, saved[0].vid, ignored) == 0

    repo_id, _, path, file_id, signature = record
    ret, existing = oper.save_virus_records([
        (repo_id, 'new-commit-id', path, file_id, signature),
    ])

    assert ret == 0
    assert len(existing) == 1
    assert existing[0].vid == saved[0].vid
    assert existing[0].created is False
    assert existing[0].has_deleted is False
    assert existing[0].has_ignored is ignored
    with session_cls() as session:
        assert session.scalars(select(models.VirusFile)).one().vid == saved[0].vid


def test_save_virus_records_creates_record_for_reupload_after_deletion(db_oper):
    models, _, oper, session_cls = db_oper
    record = ('repo-id', 'commit-id', '/virus.txt', 'virus-id', 'Signature')
    ret, saved = oper.save_virus_records([record])
    assert ret == 0
    deleted_vid = saved[0].vid
    assert oper.mark_virus_file_deleted(deleted_vid) == 0

    repo_id, _, path, file_id, signature = record
    ret, saved = oper.save_virus_records([
        record, (repo_id, 'new-commit-id', path, file_id, signature),
    ])

    assert ret == 0
    existing, created = saved
    assert existing.vid == deleted_vid
    assert existing.created is False
    assert existing.has_deleted is True
    assert created.vid != deleted_vid
    assert created.created is True
    assert created.has_deleted is False
    with session_cls() as session:
        assert session.scalars(select(models.VirusFile.vid).order_by(models.VirusFile.vid)).all() == [
            deleted_vid, created.vid,
        ]


def test_save_virus_records_rolls_back_if_any_insert_fails(db_oper):
    models, _, oper, session_cls = db_oper

    assert oper.save_virus_records([
        ('repo-id', 'commit-id', '/valid.txt', 'valid-id', 'Signature'),
        ('repo-id', 'commit-id', None, 'invalid-id', 'Signature'),
    ]) == (-1, [])

    with session_cls() as session:
        assert session.scalars(select(models.VirusFile)).all() == []


def test_pending_deletes_only_include_unhandled_files_with_file_id(db_oper):
    models, _, oper, session_cls = db_oper
    with session_cls() as session:
        first, second, other, *excluded = [
            models.VirusFile(repo_id, 'commit-id', path, deleted, ignored, file_id=file_id)
            for repo_id, path, deleted, ignored, file_id in [
                ('repo-id', '/z.txt', False, False, 'first-id'),
                ('repo-id', '/a.txt', False, False, 'second-id'),
                ('other-repo', '/other.txt', False, False, 'other-id'),
                ('repo-id', '/ignored.txt', False, True, 'ignored-id'),
                ('ignored-repo', '/ignored.txt', False, True, 'ignored-id'),
                ('repo-id', '/deleted.txt', True, False, 'deleted-id'),
                ('deleted-repo', '/deleted.txt', True, False, 'deleted-id'),
                ('repo-id', '/legacy.txt', False, False, None),
                ('legacy-repo', '/legacy.txt', False, False, None),
            ]
        ]
        session.add_all([first, second, other, *excluded])
        session.flush()
        expected = [(first.vid, 'repo-id', '/z.txt', 'first-id'),
                    (second.vid, 'repo-id', '/a.txt', 'second-id')]
        session.commit()

    assert oper.get_unhandled_virus_files('repo-id') == expected
    assert oper.get_unhandled_virus_files('legacy-repo') == []
    assert oper.get_repos_with_unhandled_virus_files() == {'repo-id', 'other-repo'}


def test_returns_only_deleted_files_in_commit_time_window(db_oper):
    models, _, oper, session_cls = db_oper
    window_start = datetime(2026, 8, 24, 1, 0, 0)
    window_end = datetime(2026, 8, 24, 1, 10, 0)

    with session_cls() as session:
        session.add_all([
            models.VirusFile(
                repo_id='repo-id', commit_id='commit-id',
                file_path='/match.txt', file_id='match-id',
                has_deleted=True, has_ignored=False,
                virus_signature='Match',
                deleted_at=datetime(2026, 8, 24, 1, 5, 0),
            ),
            models.VirusFile(
                repo_id='repo-id', commit_id='commit-id',
                file_path='/boundary.txt', file_id='boundary-id',
                has_deleted=True, has_ignored=False,
                virus_signature='Boundary',
                deleted_at=window_end,
            ),
            models.VirusFile(
                repo_id='repo-id', commit_id='commit-id',
                file_path='/too-old.txt', file_id='old-id',
                has_deleted=True, has_ignored=False,
                deleted_at=datetime(2026, 8, 24, 0, 59, 59),
            ),
            models.VirusFile(
                repo_id='repo-id', commit_id='commit-id',
                file_path='/not-deleted.txt', file_id='active-id',
                has_deleted=False, has_ignored=False,
                deleted_at=None,
            ),
            models.VirusFile(
                repo_id='other-repo', commit_id='commit-id',
                file_path='/other.txt', file_id='other-id',
                has_deleted=True, has_ignored=False,
                deleted_at=datetime(2026, 8, 24, 1, 5, 0),
            ),
        ])
        session.commit()

    records = oper.get_deleted_virus_files(
        'repo-id', window_start, window_end)

    assert records == [
        ('/boundary.txt', 'boundary-id', 'Boundary'),
        ('/match.txt', 'match-id', 'Match'),
    ]
