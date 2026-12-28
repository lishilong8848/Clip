"""Isolated bridge tests. Never use a real account, peer key or Feishu request."""
import hashlib
import hmac
import json
import os
import secrets
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx
from fastapi import FastAPI
from fastapi.responses import JSONResponse

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lan_bitable_template_portal import repair_parts as parts
from lan_bitable_template_portal.portal_service import MaintenancePortalService
from lan_bitable_template_portal.state_store import LanPortalStateStore
from lan_bitable_template_portal.panorama_todos import install_panorama_todos


class PartsBridgeTests(unittest.IsolatedAsyncioTestCase):
    path = '/api/repair-management/parts'

    async def asyncSetUp(self):
        self.key = secrets.token_bytes(32)
        self.enterContext(patch.dict(os.environ, LIGHTHOUSE_PANORAMA_TODO_KEY=self.key.hex()))
        self.session = {'user':{'open_id':'ou_fixture','personnel_record_id':'recFixture'},'source':'feishu'}
        self.profile = {'level':'L2', 'category':'engineer','modules':['repair_management'],'specialties':['暖通']}
        self.grants = ['D']
        self.person = {'id':'recFixture','selectable':True}
        auth = SimpleNamespace(directory_person=lambda _:self.person,
            account_profile=lambda _:self.profile, session_scopes=lambda _:self.grants)
        controller = SimpleNamespace(_current_session=lambda _:self.session,
            _auth_required_response=lambda:JSONResponse({},status_code=401))
        self.parent = 'recRepair'
        self.floor = 'D楼'
        self.specialty = '暖通'
        service = object.__new__(MaintenancePortalService)
        service._ensure_repair_management_record_in_scope = lambda rid, scope:{'record_id':rid,'专业':self.specialty}
        service._load_table_fields = lambda **kw:([],{})
        service._load_table_records_by_ids = lambda **kw:[{
            'record_id':'recFollow','raw_fields':{'维修汇总记录ID':self.parent,'楼栋':self.floor}}]
        app = FastAPI()
        tmp=self.enterContext(tempfile.TemporaryDirectory())
        self.store=LanPortalStateStore(Path(tmp)/'usage.sqlite')
        self.addCleanup(self.store.shutdown_write_worker)
        install_panorama_todos(app,controller,SimpleNamespace(auth_manager=auth,service=service,state_store=self.store))
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='https://mock.invalid',
                                        headers={'Origin':'https://mock.invalid'})
        self.addAsyncCleanup(self.client.aclose)
        self.calls = []
        self.item = dict(id='part',repairId='recRepair',followupId='recFollow',scope='D',specialty='暖通')
        self.command = dict(action='create',scope='D',repairId='recRepair',followupId='recFollow',
                            specialty='暖通',mutationId=secrets.token_hex(16))
        self.response = lambda:{'item':self.item}
        self.allowed = True
        self.enterContext(patch.object(parts,'external_real_write_guard',lambda:{'real_write_allowed':self.allowed}))
        self.enterContext(patch.object(parts,'httpx',SimpleNamespace(HTTPError=httpx.HTTPError,
            AsyncClient=lambda **kw:httpx.AsyncClient(transport=httpx.MockTransport(self.peer),**kw))))

    def peer(self, request):
        self.assertEqual(str(request.url),parts.ENDPOINT)
        self.assertNotIn('cookie',request.headers)
        key = hmac.digest(self.key,b'lighthouse-panorama/repair-parts/1','sha256')
        expected = hmac.digest(key,b'parts-v1\n'+hashlib.sha256(request.content).hexdigest().encode(),'sha256')
        self.assertEqual(request.headers['X-Lighthouse-Signature'], expected.hex())
        data = json.loads(request.content)
        self.assertEqual(data['recordId'],'recFixture')
        self.assertEqual(data['scopes'],sorted(self.grants))
        self.calls.append(data)
        return httpx.Response(200,json={'ok':True,'data':self.response()})

    async def test_scope_and_profession_filtered_for_both_logins(self):
        self.response = lambda:{'revision':'r','items':[self.item,dict(self.item,scope='C'),
            dict(self.item,specialty='电气'),dict(self.item,repairId='recOther')]}
        for mode in ('feishu','personnel_password'):
            self.session['source']=mode
            response=await self.client.post(self.path,json=dict(action='list',scope='D',repairId='recRepair'))
            self.assertEqual(response.status_code,200)
            self.assertEqual(response.json()['data']['items'],[self.item])
            self.assertIn('no-store',response.headers['cache-control'])

    async def test_rejects_other_scope_impersonation_and_wrong_links(self):
        for cmd,code in [(dict(self.command,scope='B'),403),(dict(self.command,specialty='电气'),403),
                         (dict(self.command,followupId='recOther'),403),(dict(self.command,followupId=''),400)]:
            self.assertEqual((await self.client.post(self.path,json=cmd)).status_code,code)
        self.parent='recDifferent'
        self.assertEqual((await self.client.post(self.path,json=self.command)).status_code,403)
        self.parent='recRepair'
        self.floor='C楼'
        self.assertEqual((await self.client.post(self.path,json=self.command)).status_code,403)
        self.assertEqual((await self.client.post(self.path,json=dict(self.command,action='candidates',
                         partId='part',lineId='line'))).status_code,403)
        self.floor='D楼'
        self.session['source']='admin_impersonation'
        self.assertEqual((await self.client.post(self.path,json=self.command)).status_code,403)
        self.session['source']='feishu'
        self.allowed=False
        self.assertEqual((await self.client.post(self.path,json=self.command)).status_code,403)
        self.assertEqual((await self.client.post(self.path,json=self.command,headers={'Origin':'https://other.invalid'})).status_code,403)
        self.assertFalse(self.calls)

    async def test_lost_reply_no_automatic_write_replay_and_same_mutation_on_retry(self):
        def timeout():
            raise httpx.ReadTimeout('fixture')
        self.response = timeout
        r=await self.client.post(self.path,json=self.command)
        self.assertEqual(r.status_code,503)
        self.assertEqual(len(self.calls),1)
        self.response = lambda:{'item':self.item}
        r=await self.client.post(self.path,json=self.command)
        self.assertEqual(r.status_code,200)
        self.assertEqual(self.calls[0]['command'],self.calls[1]['command'])
        self.assertNotEqual(self.calls[0]['nonce'],self.calls[1]['nonce'])

    async def test_transient_read_uses_fresh_nonce_and_rechecks_permissions(self):
        command = dict(action='list',scope='D')
        def flaky():
            if len(self.calls)==1:
                raise httpx.ReadTimeout('fixture')
            return dict(revision='abc',items=[self.item])
        self.response=flaky
        reply=await self.client.post(self.path,json=command)
        self.assertEqual(reply.status_code,200)
        self.assertEqual(len(self.calls),2)
        self.assertNotEqual(self.calls[0]['nonce'],self.calls[1]['nonce'])
        def revoke():
            self.grants=[]
            raise httpx.ConnectError('fixture')
        self.response=revoke
        self.assertEqual((await self.client.post(self.path,json=command)).status_code,403)
        self.assertEqual(len(self.calls),3)

    async def test_503_retries_only_queries_and_respects_upstream_backoff(self):
        calls=[]
        retry_after={}
        def down(request):
            calls.append(json.loads(request.content)['command']['action'])
            return httpx.Response(503,headers=retry_after,json={'ok':False})
        self.peer=down
        for cmd in (self.command,dict(self.command,action='act',op='accept',version=1,partId='part',lineId='one'),
                    dict(action='list',scope='D')):
            self.assertEqual((await self.client.post(self.path,json=cmd)).status_code,503)
        self.assertEqual(calls,['create','act','list','list'])
        retry_after['Retry-After']='30'
        self.assertEqual((await self.client.post(self.path,json=dict(action='list',scope='D'))).status_code,503)
        self.assertEqual(len(calls),5)

    async def test_permissions_rechecked_after_network_and_project_validation(self):
        def revoke():
            self.grants=[]
            return {'item':self.item}
        self.response = revoke
        r=await self.client.post(self.path,json=dict(self.command,action='act',op='accept',version=1,partId='part',lineId='one'))
        self.assertEqual(r.status_code,403)
        self.assertEqual(len(self.calls),1)
        self.assertNotIn('recFollow',r.text)

    async def test_assigned_todos_are_only_returned_for_requested_authorized_scopes(self):
        command={'scope':'D','scopes':['D','A'],'action':'todos'}
        self.assertEqual((await self.client.post(self.path,json=command)).status_code,403)
        self.assertFalse(self.calls)
        self.grants=['D','A']
        item=dict(self.item,name='循环泵',count=1,version=3,ignored='opaque')
        self.response=lambda:dict(revision='abc',items=[item,dict(item,scope='B'),dict(item,specialty='电气')])
        result=await self.client.post(self.path,json=command)
        self.assertEqual(result.status_code,200)
        rows=result.json()['data']['items']
        self.assertEqual(len(rows),1)
        self.assertNotIn('ignored',rows[0])

    async def test_conditional_poll_does_not_retain_a_wider_profession(self):
        command=dict(action='list',scope='D')
        self.response=lambda:dict(revision='abc',items=[self.item])
        response=await self.client.post(self.path,json=command)
        command['ifRevision']=response.json()['data']['revision']
        self.response=lambda:dict(revision='abc',items=[],unchanged=True)
        result=await self.client.post(self.path,json=command)
        self.assertTrue(result.json()['data']['unchanged'])
        self.assertEqual(self.calls[-1]['command']['ifRevision'],'abc')
        self.profile['specialties']=['电气']
        self.response=lambda:dict(revision='abc',items=[self.item])
        result=await self.client.post(self.path,json=command)
        self.assertNotIn('ifRevision',self.calls[-1]['command'])
        self.assertEqual(result.json()['data']['items'],[])

    async def test_projection_retry_needs_full_rows_without_replaying_write(self):
        line=dict(id='row1',quantity=2,used=2,documents={'outbound':'recIssued'})
        item=dict(self.item,name='水封',specification='A',unit='件',lines=[line])
        self.response=lambda:dict(revision='abc',items=[item])
        command=dict(scope='D',action='list')
        with patch.object(self.store,'put_documents',side_effect=OSError('busy')):
            result=(await self.client.post(self.path,json=command)).json()['data']
        self.assertTrue(result['usagePending'])
        self.assertFalse(result['revision'])
        recovered=(await self.client.post(self.path,json=command)).json()['data']
        self.assertTrue(recovered['revision'])
        self.assertEqual(len(self.store.list_documents(parts.USAGE)),1)
        self.assertEqual([c['command']['action'] for c in self.calls],['list','list'])

    async def test_usage_batch_needs_one_connection_and_keeps_original_receipts(self):
        lines=[dict(id=f'row{i}',quantity=2,used=2,documents={'outbound':'recIssued'}) for i in range(40)]
        item=dict(self.item,name='水封',specification='A',unit='件',lines=lines)
        parts.project_outbound(self.store,{'items':[item]})
        with patch.object(self.store,'_connect',wraps=self.store._connect) as connect:
            parts.project_outbound(self.store,{'items':[item]})
            self.assertEqual(connect.call_count,1)
        lines[0].update(quantity=3,used=3)
        lines.append(dict(lines[0],id='row40'))
        parts.project_outbound(self.store,{'items':[item]})
        self.assertEqual(len(self.store.list_documents(parts.USAGE)),41)
        self.assertEqual(self.store.get_document(parts.USAGE,'recRepair:row0')['used'],2)
        self.assertEqual(self.store.get_document(parts.USAGE,'recRepair:row40')['used'],3)

    async def test_only_verified_outbound_projects_to_its_saved_followup_once(self):
        ready={'id':'row1','quantity':3,'used':3,'documents':{'outbound':'recIssued'}}
        data=dict(self.item,name='水封',specification='A',unit='件',lines=[
            ready,dict(ready,id='row2',used=0),dict(ready,id='row3',documents={'inbound':'recPO'}),
            dict(ready,id='row4',documents={'borrow':'recBorrow'})])
        self.response=lambda:dict(revision='abc',items=[data])
        for _ in range(2):
            result=await self.client.post(self.path,json=dict(scope='D',action='list'))
            self.assertEqual(result.status_code,200)
        self.assertEqual(len(self.store.list_documents(parts.USAGE)),1)
        rows=[dict(record_id='recFollow'),dict(record_id='recOther')]
        for repair,scope,roles in [('recOther','D',None),('recRepair','C',None),('recRepair','D',('电气',))]:
            parts.followup_usage(self.store,repair,rows,scope,roles)
            self.assertNotIn('actual_spare_usage',rows[0])
        parts.followup_usage(self.store,'recRepair',rows,'D',('暖通',))
        self.assertEqual([x['used'] for x in rows[0]['actual_spare_usage']],[3])
        self.assertNotIn('actual_spare_usage',rows[1])
