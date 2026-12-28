"""Connector tests use fake device authorization and disposable runtime directories."""
import hashlib
import io
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import zipfile

from lan_bitable_template_portal import dingtalk_connector as cli
from lan_bitable_template_portal import dingtalk_runtime as runtime
from lan_bitable_template_portal.dingtalk_login import verification_link

URL = 'https://login.dingtalk.com/oauth2/device/verify.htm?caller=test&user_code=demo-code'


class Process:
    def __init__(self):
        self.stderr = io.BytesIO(('test\n' + URL + '\n').encode())
        self.finished = threading.Event()
        self.returncode = None

    def poll(self):
        return self.returncode

    def wait(self, timeout):
        if not self.finished.wait(timeout):
            raise subprocess.TimeoutExpired('test', timeout)
        return self.returncode

    def finish(self, code=0):
        self.returncode = code
        self.finished.set()

    def kill(self):
        self.finish(1)


class DeviceTests(unittest.TestCase):
    def setUp(self):
        self.rows = [{'profile': 'org:a', 'lastLoginAt': 1}]
        self.wake = threading.Event()
        self.connector = cli.Connector(on_login=self.wake.set)
        self.process = Process()
        self.enterContext(patch.object(cli, 'command', return_value=['bundled.exe']))
        self.enterContext(patch.object(cli, 'call', return_value={'profiles':self.rows}))
        self.launch = self.enterContext(patch.object(subprocess, 'Popen', return_value=self.process))
        self.addCleanup(self.connector.close)

    def until(self, state):
        for _ in range(100):
            value = self.connector.login_status('owner', self.key)
            if value['state'] == state:
                return value
            time.sleep(.02)
        self.fail('expected ' + state)

    def test_login_switch_requires_account_selection(self):
        self.key = self.connector.login('owner')['id']
        self.assertEqual(self.until('waiting')['url'], URL)
        self.assertEqual(self.connector.login('owner')['id'], self.key)
        self.launch.assert_called_once()
        self.assertIn('--device', self.launch.call_args.args[0])
        self.assertIn('--no-browser', self.launch.call_args.args[0])
        with self.assertRaises(cli.DingTalkError):
            self.connector.login('different')
        with self.assertRaises(cli.DingTalkError):
            self.connector.login_status('different', self.key, True)
        with self.assertRaises(cli.DingTalkError):
            self.connector.login_status('owner', 'old')
        self.rows.append({'profile':'org:b', 'lastLoginAt':2})
        self.process.finish()
        self.assertNotIn('url', self.until('done'))
        self.assertEqual([p['id'] for p in self.connector.profiles()], ['org:a', 'org:b'])

    def test_refresh_existing(self):
        self.key = self.connector.login('owner')['id']
        self.until('waiting')
        self.assertFalse(self.wake.is_set())
        self.rows[0]['lastLoginAt'] = 2
        self.process.finish()
        self.until('done')
        self.assertTrue(self.wake.is_set())

    def test_first_authorization_with_no_profile_store(self):
        with patch.object(cli, 'call', side_effect=[cli.DingTalkError('no store', 502), {'profiles':self.rows}]):
            self.key = self.connector.login('owner')['id']
            self.until('waiting')
            self.process.finish()
            self.until('done')

    def test_success_exit_without_new_credentials_not_accepted(self):
        self.key = self.connector.login('owner')['id']
        self.until('waiting')
        self.process.finish()
        self.assertNotIn('url', self.until('failed'))

    def test_cancel_and_retry(self):
        self.key = self.connector.login('owner')['id']
        self.until('waiting')
        self.assertNotIn('url', self.connector.login_status('owner', self.key, True))
        self.assertIsNotNone(self.process.poll())
        self.launch.return_value = Process()
        old = self.key
        self.key = self.connector.login('owner')['id']
        self.assertNotEqual(old, self.key)
        self.until('waiting')
        self.launch.return_value.finish(1)
        self.assertNotIn('url', self.until('failed'))

    def test_expiry_hides_link_and_stops_process(self):
        wait = self.process.wait
        def expire(timeout):
            if self.process.finished.is_set():
                return wait(timeout)
            if timeout == 35:
                time.sleep(.1)
            raise subprocess.TimeoutExpired('test', timeout)
        self.process.wait = expire
        self.key = self.connector.login('owner')['id']
        self.assertNotIn('url', self.until('expired'))
        self.assertIsNotNone(self.process.poll())

    def test_only_dingtalk_device_link(self):
        for bad in [URL.replace('https:', 'http:'), URL.replace('.com/', '.com.test/'),
                    URL.replace('user_code', 'other'), URL+'&user_code=other', URL.replace('/device/', '/other/')]:
            self.assertFalse(verification_link(bad))


class BundleTests(unittest.TestCase):
    def test_integrity_reuse_and_repair(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, LOCALAPPDATA=str(root)))
        z = root / runtime.ARCHIVE
        z.parent.mkdir(parents=True)
        with zipfile.ZipFile(z, 'w') as archive:
            archive.writestr('dws.exe', b'test')
            archive.writestr('../private', b'unused')
        self.enterContext(patch.multiple(runtime, ROOT=root, _ready=None,
            ZIP_SHA=hashlib.sha256(z.read_bytes()).hexdigest(), EXE_SHA=hashlib.sha256(b'test').hexdigest()))
        exe = runtime.executable()
        self.assertEqual(exe.read_bytes(), b'test')
        self.assertFalse(list(root.rglob('private')))
        with patch.object(runtime, 'install', side_effect=AssertionError('should reuse')):
            self.assertEqual(exe, runtime.executable())
        exe.write_bytes(b'incomplete')
        self.assertEqual(runtime.executable().read_bytes(), b'test')
        z.write_bytes(b'invalid')
        exe.unlink()
        with self.assertRaises(ValueError):
            runtime.executable()
        self.assertFalse(exe.exists())
