"""Run the Qt-only portal regression suite against temporary local state."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from unittest.mock import patch


BIN = Path(__file__).resolve().parent
SUITES = (
    'test_feishu_assistant_settings.py', 'test_feishu_config_reload.py', 'test_feishu_assistant.py',
    'test_feishu_workpartner.py', 'test_feishu_cloud_auth.py::WorkpartnerAuthTests',
    'test_learning_weekly_cards.py', 'test_risk_inspection.py::CloudTests',
    'test_risk_inspection.py::CloudRecoveryTests',
    'test_risk_inspection.py::RouteTests::test_worker_drains_ready_queue_without_five_second_gaps',
    'test_risk_inspection_reminders.py',
    'test_risk_inspection_assignments.py', 'test_risk_inspection_final_push.py',
)
DEFAULT_PATH_TESTS = (
    'failed_mirror_sync_does_not_allow_old_production_agent_credentials',
    'stale_production_mirror_is_rejected_after_noop_sync',
    'web_toggle_cannot_roll_back_current_qt_credentials',
    'web_channel_toggle_changes_only_enabled_under_qt_lock',
)


def run():
    import pytest

    def offline(event, args):
        if event == 'socket.connect' and args[1][0] not in ('127.0.0.1', '::1'):
            raise AssertionError('Feishu regression tests may only use local transports')

    sys.addaudithook(offline)
    sys.path[:0] = [str(BIN.parent), str(BIN)]
    # Qt imports historically moved these legacy files from beside the executable.
    legacy = {BIN / name for name in ('config.json', 'history.json', 'active_cache.json')}
    exists = os.path.exists
    with patch('os.path.exists', lambda p: False if isinstance(p, (str, Path)) and Path(p) in legacy else exists(p)):
        from upload_event_module import utils
    with patch.object(utils, '_legacy_candidates', return_value=[]):
        targets = [str(BIN / path) for path in SUITES]
        targets.extend(str(BIN / 'test_feishu_unified_settings.py') + '::UnifiedSettingsTests::test_' + name
                       for name in DEFAULT_PATH_TESTS)
        return pytest.main(['-q', '--tb=short', '-p', 'no:cacheprovider', '-k', 'not packager', *targets])


if __name__ == '__main__':
    if sys.argv[1:] == ['--child']:
        sys.exit(run())
    with tempfile.TemporaryDirectory(prefix='lighthouse-qt-tests-') as root:
        env = dict(os.environ, CLIPFLOW_DATA_DIR=root, LOCALAPPDATA=root, PYTEST_DISABLE_PLUGIN_AUTOLOAD='1',
                   PYTHONUTF8='1', PYTHONDONTWRITEBYTECODE='1')
        sys.exit(subprocess.call([sys.executable, '-B', __file__, '--child'], cwd=BIN.parent, env=env))
