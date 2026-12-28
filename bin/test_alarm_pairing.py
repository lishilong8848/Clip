"""No production profile, network or external writes. Test Windows user storage in a temporary root."""
import hmac
import json
import os
import secrets
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

sys.path.insert(0,str(Path(__file__).resolve().parent))
from lan_bitable_template_portal import alarm_pairing as pairing
from lan_bitable_template_portal.alarm_device import Device, LEGACY_ENV, fingerprint, pairing_mac
from lan_bitable_template_portal.alarm_automation import AlarmAutomation, AUTO, config
from lan_bitable_template_portal.alarm_auto_routes import install_alarm_auto
from lan_bitable_template_portal.state_store import LanPortalStateStore


class PairTests(unittest.TestCase):
    def setUp(self):
        self.root=Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ,LOCALAPPDATA=str(self.root),HOME=str(self.root)))
        os.environ.pop(LEGACY_ENV,None)
        pairing.identity.cache_clear()
        self.addCleanup(pairing.identity.cache_clear)
        self.relay=Device('relay',self.root)
        self.code=fingerprint(self.relay.public)
        self.db=self.root/'portal.sqlite'
        self.store=LanPortalStateStore(self.db)
        self.addCleanup(self.store.shutdown_write_worker)
        self.runtime=SimpleNamespace(state_store=self.store)
        self.actor={'user':{'open_id':'fixture'}}
        self.app=FastAPI()
        controller=SimpleNamespace(_require_admin_response=lambda req: (None,self.actor) if self.actor else (JSONResponse({},403),{}))
        install_alarm_auto(self.app,controller,self.runtime)
        self.client=self.enterContext(TestClient(self.app,client=('10.0.0.18',8000)))

    def get_public(self):
        return self.client.get('/api/alarm-auto/peer').json()['data']['public']

    def request(self,key,relay=None,flow=None):
        stamp,nonce=str(int(time.time())),secrets.token_hex(16)
        return self.client.get('/api/alarm-auto/peer',headers={
            'X-Alarm-Device':(relay or self.relay).public,'X-Alarm-Time':stamp,'X-Alarm-Nonce':nonce,
            'X-Alarm-Proof':pairing_mac(key,nonce,stamp,'request'),
            **({'X-Alarm-Flow':flow} if flow else {})})

    def decide(self,action='approve',origin='http://testserver'):
        return self.client.post('/api/alarm-auto/pair',json=dict(action=action,fingerprint=self.code),
                                headers={'Origin':origin})

    def test_paired_heartbeat_reads_one_snapshot_without_writing_or_caching_authority(self):
        key=self.relay.derive(self.get_public(),'push',client=True)
        self.assertFalse(self.request(key).json()['data']['ready'])
        self.assertTrue(self.decide().json()['data']['bridge_ready'])
        connect=self.store._connect
        statements=[]
        def traced(*args,**kwargs):
            conn=connect(*args,**kwargs)
            conn.set_trace_callback(lambda sql: statements.append(sql.split()[0].upper()))
            return conn
        with patch.object(self.store,'_connect',side_effect=traced) as opened:
            self.assertEqual(self.request(key,flow='1').json()['data'],{'ready':False,'paused':True})
            self.assertEqual(opened.call_count,1)
            self.assertFalse({'INSERT','UPDATE','DELETE','REPLACE'}.intersection(statements))
        self.store.put_document(AUTO,'settings',{'enabled':True})
        self.assertEqual(self.request(key,flow='1').json()['data'],{'ready':True})
        saved=self.store.get_alarm_peer_snapshot()
        with patch.object(self.store,'get_alarm_peer_snapshot',side_effect=[({},{}),saved]):
            self.assertEqual(self.request(key,flow='1').json()['data'],{'ready':True})
        self.assertFalse(self.store.get_document(AUTO,pairing.PENDING))
        self.store.put_document(AUTO,'settings',{'enabled':False})
        self.assertEqual(self.decide('revoke').status_code,200)
        self.assertEqual(self.request(key,flow='1').json()['data'],{'ready':False})

    def post(self,key,client=None):
        stamp,nonce=str(int(time.time())),secrets.token_hex(16)
        body=json.dumps(dict(version=1,source='fixture',scope='B',sampled_at=time.time(),rows=[])).encode()
        sig=hmac.digest(key,(stamp+'\n'+nonce+'\n').encode()+body,'sha256').hex()
        return (client or self.client).post('/api/alarm-auto/ingest',content=body,headers={
            'X-Alarm-Time':stamp,'X-Alarm-Nonce':nonce,'X-Alarm-Signature':sig})

    def test_first_contact_confirmation_restart_and_revocation(self):
        host=self.get_public()
        key=self.relay.derive(host,'push',client=True)
        self.assertTrue(self.post(key).status_code==403)
        self.assertFalse(self.request(key).json()['data']['ready'])
        self.assertEqual(self.decide(origin='https://cross.invalid').status_code,403)
        self.actor['impersonation']=True
        self.assertEqual(self.decide().status_code,403)
        self.actor.pop('impersonation')
        summary=self.client.get('/api/alarm-auto/status').json()['data']
        self.assertFalse(summary['bridge_ready'])
        self.assertEqual(summary['pairing']['pending'],[{'fingerprint':self.code,'address':'10.0.0.18'}])
        for value in [key.hex(),host,self.relay.public]:
            self.assertNotIn(value,json.dumps(summary))
        self.assertTrue(self.decide().json()['data']['bridge_ready'])
        self.assertEqual(self.decide().status_code,400)
        self.assertFalse(self.request(key).json()['data']['ready'])
        self.assertEqual(self.request(key,flow='1').json()['data'],{'ready':False,'paused':True})
        self.assertTrue(self.post(key).json()['data']['paused'])
        self.store.put_document(AUTO,'settings',{**config(self.store),'enabled':True})
        self.assertTrue(self.request(key,flow='1').json()['data']['ready'])
        self.assertEqual(self.post(key).status_code,200)
        self.assertEqual(self.post(self.relay.derive(host,'pull',client=True)).status_code,403)
        with TestClient(self.app,client=('10.0.0.19',8111)) as other:
            self.assertEqual(self.post(key,other).status_code,403)
        pairing.identity.cache_clear()
        reopened=LanPortalStateStore(self.db)
        self.addCleanup(reopened.shutdown_write_worker)
        self.runtime.state_store=reopened
        self.assertEqual(self.get_public(),host)
        self.assertEqual(self.relay.public,Device('relay',self.root).public)
        self.assertEqual(self.post(key).status_code,200)
        reopened.put_document(AUTO,'settings',{'enabled':True})
        self.assertEqual(self.decide('revoke').status_code,400)
        reopened.put_document(AUTO,'settings',{'enabled':False})
        self.assertFalse(self.decide('revoke').json()['data']['bridge_ready'])
        self.assertEqual(self.post(key).status_code,403)
        pairing.identity.cache_clear()
        self.assertFalse(pairing.pair_status(reopened)['bridge_ready'])

    def test_wrong_key_stale_request_and_no_downgrade(self):
        key=self.relay.derive(self.get_public(),'push',client=True)
        self.assertEqual(self.request(secrets.token_bytes(32)).status_code,403)
        self.assertEqual(self.decide().status_code,400)
        self.assertEqual(self.request(key).status_code,200)
        with patch('lan_bitable_template_portal.alarm_pairing.time.time',return_value=time.time()+150):
            self.assertEqual(self.decide().status_code,400)
        self.assertTrue(self.decide().json()['data']['bridge_ready'])
        for value,mode in [('','invalid'),('wrong','invalid'),(secrets.token_hex(32),'manual')]:
            os.environ[LEGACY_ENV]=value
            self.assertEqual(pairing.status(self.store)['mode'],mode)
            self.assertNotEqual(self.post(key).status_code,200)
            self.assertEqual(self.request(key).status_code,403)
        self.assertEqual(self.post(bytes.fromhex(os.environ[LEGACY_ENV])).status_code,200)

    def test_unpaired_master_switch_cannot_block_first_enrolment(self):
        cfg=dict(enabled=True,routes={},rules=[],templates=[],revision=0)
        with self.assertRaisesRegex(ValueError,'设备尚未核实'):
            AlarmAutomation(self.runtime).settings(cfg,'fixture')
        self.assertFalse(self.store.get_document(AUTO,'settings'))
        key=self.relay.derive(self.get_public(),'push',client=True)
        self.assertFalse(self.request(key).json()['data']['ready'])
        self.assertTrue(self.decide().json()['data']['bridge_ready'])

    def test_replacement_lighthouse_does_not_inherit_old_approval(self):
        key=self.relay.derive(self.get_public(),'push',client=True)
        self.assertFalse(self.request(key).json()['data']['ready'])
        self.assertTrue(self.decide().json()['data']['bridge_ready'])
        replacement=Device('lighthouse',self.root/'replacement')
        with patch.object(pairing,'identity',return_value=replacement):
            status=pairing.pair_status(self.store)
            self.assertFalse(status['bridge_ready'])
            self.assertTrue(status['pairing']['host_changed'])
            self.assertEqual(status['pairing']['paired']['fingerprint'],self.code)
            self.assertEqual(self.post(key).status_code,403)
            self.assertFalse(self.decide('revoke').json()['data']['bridge_ready'])
            self.assertEqual(self.decide().status_code,400)

    def test_ip_checks_and_pin_mismatch(self):
        self.assertEqual(self.client.get('/api/alarm-auto/peer',headers={'X-Forwarded-For':'10.0.0.18'}).status_code,403)
        with TestClient(self.app,client=('203.0.113.1',9000)) as other:
            self.assertEqual(other.get('/api/alarm-auto/peer').status_code,403)
        self.actor=None
        self.assertEqual(self.decide().status_code,403)
        self.relay.pin(self.get_public(),'lighthouse')
        with self.assertRaises(PermissionError):
            Device('relay',self.root).pin(Device('internal',self.root).public,'lighthouse')
