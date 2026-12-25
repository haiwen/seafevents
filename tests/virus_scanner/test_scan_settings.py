import importlib.util
import sys
import types
from configparser import ConfigParser
from pathlib import Path
from unittest.mock import Mock

import pytest


@pytest.fixture(scope='module')
def settings_module():
    fake_seafevents = types.ModuleType('seafevents')
    fake_seafevents.__path__ = []
    fake_utils = types.ModuleType('seafevents.utils')
    fake_utils.get_opt_from_conf_or_env = Mock()
    fake_utils.parse_bool = Mock()
    fake_db = types.ModuleType('seafevents.db')
    fake_db.init_db_session_class = Mock()

    path = Path(__file__).resolve().parents[2] / 'virus_scanner' / 'scan_settings.py'
    spec = importlib.util.spec_from_file_location('virus_scan_settings_for_test', path)
    module = importlib.util.module_from_spec(spec)
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setitem(sys.modules, 'seafevents', fake_seafevents)
        monkeypatch.setitem(sys.modules, 'seafevents.utils', fake_utils)
        monkeypatch.setitem(sys.modules, 'seafevents.db', fake_db)
        monkeypatch.setitem(sys.modules, spec.name, module)
        spec.loader.exec_module(module)
    return module


@pytest.fixture
def seafile_config():
    config = ConfigParser()
    config.read_dict({'virus_scan': {
        'scan_command': 'clamdscan',
        'virus_code': '1',
        'nonvirus_code': '0',
    }})
    return config


def test_auto_delete_defaults_to_false(settings_module, seafile_config):
    settings = settings_module.Settings(ConfigParser(), seafile_config)

    assert settings.is_enabled()
    assert settings.auto_delete is False


@pytest.mark.parametrize('value, expected', [
    ('true', True), ('false', False), ('1', True),
    ('0', False), ('yes', True), ('no', False),
])
def test_auto_delete_reads_boolean(settings_module, seafile_config, value, expected):
    seafile_config.set('virus_scan', 'auto_delete', value)

    settings = settings_module.Settings(ConfigParser(), seafile_config)

    assert settings.auto_delete is expected


def test_invalid_auto_delete_falls_back_to_false(settings_module, seafile_config, caplog):
    seafile_config.set('virus_scan', 'auto_delete', 'invalid')

    settings = settings_module.Settings(ConfigParser(), seafile_config)

    assert settings.is_enabled()
    assert settings.auto_delete is False
    assert 'Invalid [virus_scan] auto_delete option' in caplog.text
