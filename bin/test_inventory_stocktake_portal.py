"""Exercise the actual isolated engine through FastAPI, including all authentication boundaries."""
import unittest
import hashlib
import io
import json
import os
import shutil
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from datetime import datetime, timezone, timedelta
from fastapi import FastAPI
from fastapi.testclient import TestClient

from lan_bitable_template_portal import inventory_stocktake_portal as module
from lan_bitable_template_portal import stocktake_history_release as history

prefix = module.PREFIX
month = datetime.now(timezone(timedelta(hours=8))).strftime('%Y-%m')
class Auth:
    def is_admin(self, session):
        return False
    def session_scopes(self, session):
        return ['A']
    def account_profile(self, user):
        return {'modules': (['inventory_stocktake'] if user != 'none' else [])
                + (['inventory_stocktake_manage'] if user in ('writer','engineer') else []),
                **({'level':'L2','category':'engineer','specialties':['暖通专业']} if user=='engineer' else {})}
class Controller:
    def _request_base_url(self, request):
        return 'http://testserver'
    def _current_session(self, request):
        name = request.cookies.get('fixture')
        return {'user': {'open_id':name, 'name':'隔离员工'}} if name else None

class InventoryStocktakePortalTest(unittest.TestCase):
    def test_responsible_column_only_and_supervisors_per_building_on_escalation(self):
        from inventory_stocktake_engine import reminder_authority as authority
        auth=Mock()
        auth.current_feishu_app_id.return_value='cli_fixture'
        auth.directory_block_reason.return_value=None
        auth.scopes_for_open_id.return_value=['ALL']
        auth.account_profile.return_value={'enabled':True,'modules':['inventory_stocktake_read']}
        auth.current_feishu_open_id.side_effect=lambda who,app:who
        auth._account_directory_refresh_failed=False
        auth._account_directory_provider.return_value={'schema':4,'loaded_at':time.time(),'app_id':'cli_fixture','people':{
            k:{'selectable':True,'position':'运维主管','login_ids':[k],'scopes':[b],'inactive':k=='ou_left'}
            for k,b in [('ou_headA','A'),('ou_headB','B'),('ou_left','A')]}}
        rows=[{'fields':{'楼栋':b,'库房责任人员':[{'id':person}],'库房管理人':[{'id':'ou_other'}]}}
              for b,person in [('A楼','ou_A'),('B楼','ou_B')]]
        with tempfile.TemporaryDirectory() as temp, patch('lan_bitable_template_portal.personnel_source.read_records',return_value=rows):
            path=Path(temp)/'roster.json'
            for escalation in (False,True):
                authority.refresh_reminder_roster(auth,None,path,'cli_fixture',
                    source=lambda:authority.assigned_roster(auth,'cli_fixture','testbase','testtable',Mock()),
                    escalation=escalation)
                data=json.loads(path.read_text('utf8'))
                self.assertEqual(data['warehouseResponsibleByBuilding'],{'A楼':['ou_A'],'B楼':['ou_B']})
                self.assertNotIn('ou_other',data['principals'])
                if escalation:
                    self.assertEqual(data['escalationByBuilding']['A楼'],['ou_A','ou_headA'])
                    self.assertEqual(data['escalationByBuilding']['B楼'],['ou_B','ou_headB'])
                else:
                    self.assertNotIn('ou_headA',data['principals'])

    def test_released_history_installs_at_startup_for_designated_host_only(self):
        sample = b'{"version":1,"sheets":[]}'
        checksum = hashlib.sha256(sample).hexdigest()
        credentials = ("192.168.224.130", "cli_fixture", "fixture-app-secret")
        with tempfile.TemporaryDirectory() as directory, \
                patch.multiple(module, HISTORY_BYTES=len(sample), HISTORY_SHA256=checksum), \
                patch.multiple(history, HISTORY_BYTES=len(sample), HISTORY_SHA256=checksum), \
                patch.dict(os.environ, {'LOCALAPPDATA': directory, 'STOCKTAKE_HISTORY_SOURCE': ''}):
            base = Path(directory)
            data = base/'runtime'
            payload = base/history.SEED_PATH.name
            payload.write_bytes(history.seal_history(sample, *credentials))
            runtime = SimpleNamespace(auth_manager=Auth(), state_store=SimpleNamespace(db_path=data/'db'))
            for designated in (False, True, True):
                app = FastAPI()
                with patch('upload_event_module.utils.DATA_DIR', data), \
                        patch.object(module, '__file__', str(base/'inventory_stocktake_portal.py')), \
                        patch.object(module, 'private_handoff', return_value=base/'no-manual-handoff.json'), \
                        patch('public_access.provisioning.read_deployment', return_value=({'deployment_host': credentials[0]}, None)), \
                        patch('public_access.provisioning.local_host', return_value=designated), \
                        patch('upload_event_module.config.config.refresh_credentials',
                              return_value=credentials[1:]) as access_credentials, \
                        patch('upload_event_module.services.feishu_app_migration.TARGET_APP_ID', credentials[1]):
                    engine = module.install_inventory_stocktake_portal(app, Controller(), runtime, mode='readonly')
                    original_time = engine.ledger.stat().st_mtime_ns if engine.ledger.exists() else None
                    with TestClient(app) as client:
                        reply = client.get(prefix+'/session', cookies={'fixture':'reader'}).json()
                        self.assertEqual(reply.get('historyMissing', False), not designated)
                        self.assertEqual(engine.ledger.exists(), designated)
                        if designated:
                            self.assertEqual(engine.ledger.read_bytes(), sample)
                        else:
                            access_credentials.assert_not_called()
                        if original_time:
                            self.assertEqual(engine.ledger.stat().st_mtime_ns, original_time)

    def test_readonly_startup_imports_private_panorama_handoff_and_preserves_existing_history(self):
        sample = b'{"version":1,"sheets":[]}'
        with tempfile.TemporaryDirectory() as directory, patch.object(module, 'HISTORY_BYTES', len(sample)), \
                patch.object(module, 'HISTORY_SHA256', hashlib.sha256(sample).hexdigest()):
            base = Path(directory)
            source = base / 'panorama-private' / 'inventory-stocktake-ledger.json'
            source.parent.mkdir()
            source.write_bytes(sample)
            runtime = SimpleNamespace(auth_manager=Auth(), state_store=SimpleNamespace(db_path=base/'server'/'db'))
            with patch.dict(os.environ, {'STOCKTAKE_HISTORY_SOURCE': str(source)}):
                app = FastAPI()
                engine = module.install_inventory_stocktake_portal(app, Controller(), runtime, mode='readonly')
                with TestClient(app) as client:
                    session = client.get(prefix+'/session', cookies={'fixture':'reader'}).json()
                    self.assertNotIn('historyMissing', session)
                    self.assertFalse(session['canManage'])
                    self.assertEqual(engine.ledger.read_bytes(), sample)
                mtime = engine.ledger.stat().st_mtime_ns
                app = FastAPI()
                module.install_inventory_stocktake_portal(app, Controller(), runtime, mode='readonly')
                with TestClient(app):
                    pass
                self.assertEqual(engine.ledger.stat().st_mtime_ns, mtime)
                engine.ledger.write_bytes(b'other existing ledger')
                module.restore_frozen_history(source, engine.ledger)
                self.assertEqual(engine.ledger.read_bytes(), b'other existing ledger')
                invalid_target = base/'invalid'/'inventory-stocktake-ledger.json'
                source.write_bytes(sample.replace(b'1', b'9'))
                module.restore_frozen_history(source, invalid_target)
                self.assertFalse(invalid_target.exists())
                source.write_bytes(sample+b'x')
                module.restore_frozen_history(source, invalid_target)
                self.assertFalse(invalid_target.exists())

    def test_only_direct_administrator_can_install_the_verified_readonly_snapshot_once(self):
        sample = b'{"version":1,"sheets":[]}'
        with tempfile.TemporaryDirectory() as directory, patch.object(module, 'HISTORY_BYTES', len(sample)), \
                patch.object(module, 'HISTORY_SHA256', hashlib.sha256(sample).hexdigest()):
            runtime = SimpleNamespace(auth_manager=Auth(), state_store=SimpleNamespace(db_path=Path(directory)/'db'))
            runtime.auth_manager.is_admin = lambda session: session['user']['open_id'] == 'admin'
            controller, app = Controller(), FastAPI()
            engine = module.install_inventory_stocktake_portal(app, controller, runtime, mode='readonly')
            with TestClient(app) as c:
                headers = {'Origin':'http://testserver', 'Content-Type':'application/octet-stream'}
                def upload(content=sample, **opts):
                    return c.post(prefix+'/history-snapshot', content=content, headers={**headers, **opts})
                self.assertEqual(upload().status_code, 401)
                c.cookies.set('fixture', 'reader')
                capabilities = c.get(prefix+'/session').json()
                self.assertTrue(capabilities['historyMissing'])
                self.assertFalse(capabilities['canImportHistory'])
                self.assertEqual(upload().status_code, 403)
                c.cookies.set('fixture', 'admin')
                self.assertTrue(c.get(prefix+'/session').json()['canImportHistory'])
                self.assertEqual(upload(Origin='http://elsewhere.invalid').status_code, 403)
                with patch.object(controller, '_current_session', return_value={'user':{'open_id':'admin'}, 'impersonation':True}):
                    self.assertEqual(upload().status_code, 403)
                with patch.object(runtime.auth_manager,'is_admin',side_effect=[True,False]):
                    self.assertEqual(upload().status_code, 403)
                self.assertEqual(upload(b'other').status_code, 422)
                self.assertEqual(upload(sample+b'x').status_code, 413)
                self.assertFalse(engine.ledger.exists())
                self.assertTrue(upload().json()['installed'])
                self.assertTrue(upload().json()['installed'])
                self.assertEqual(engine.ledger.read_bytes(), sample)
                self.assertNotIn('historyMissing', c.get(prefix+'/session').json())
                self.assertFalse(c.get(prefix+'/session').json()['canManage'])
                engine.ledger.write_bytes(b'existing unrelated data')
                self.assertEqual(upload().status_code, 409)
                self.assertEqual(engine.ledger.read_bytes(), b'existing unrelated data')

    def test_session_scope_and_single_store_through_the_engine(self):
        with tempfile.TemporaryDirectory() as directory:
            for mode in ['fixture','readonly']:
                if mode == 'readonly':
                    ledger = Path(directory) / 'inventory-stocktake-ledger.json'
                    self.assertFalse(ledger.exists())
                    saved = json.loads((ledger.parent/'stocktake-fixture'/ledger.name).read_text(encoding='utf8'))
                    def assign_specialties(value):
                        if isinstance(value, dict):
                            if 'specialty' in value and str(value.get('recordId','')).startswith('recFixtureStock'):
                                value['specialty'] = '电气' if value['recordId'] == cold_id else '暖通'
                            for child in value.values():
                                assign_specialties(child)
                        elif isinstance(value, list):
                            for child in value:
                                assign_specialties(child)
                    assign_specialties(saved)
                    # Panorama can keep a sheet open after its last line was confirmed.
                    review = next(s['review'] for s in saved['sheets'] if s['building'] == 'A楼')
                    review['status'] = 'open'
                    for line in review['lines']:
                        line['status'] = 'confirmed'
                    ledger.write_text(json.dumps(saved), encoding='utf8')
                    shutil.copytree(ledger.parent/'stocktake-fixture'/'inventory-stocktake-photos',
                                    ledger.parent/'inventory-stocktake-photos')
                app = FastAPI()
                runtime = SimpleNamespace(auth_manager=Auth(),state_store=SimpleNamespace(db_path=Path(directory)/'test.sqlite3'))
                e = module.install_inventory_stocktake_portal(app, Controller(), runtime, mode=mode)
                with TestClient(app) as c:
                    def api(method, action, status, who='writer', **kw):
                        c.cookies.clear()
                        if who: c.cookies.set('fixture', who)
                        r = c.request(method, prefix+'/'+action, **kw)
                        if r.status_code != status:
                            raise AssertionError((method,action,r.status_code,r.text[:400],status))
                        return r
                    api('GET','session',401,who=None)
                    api('GET','session',403,who='none')
                    session=api('GET','session',200).json()
                    assert session['allowedBuildings']==['A楼'] and session['canManage']==(mode=='fixture')
                    api('POST','generate',403,who='reader',json={})
                    api('POST','generate',403,json={},headers={'origin':'https://other.invalid','x-stocktake-principal':'untrusted'})
                    if mode=='fixture':
                        kw={'headers':{'origin':'http://testserver'},'json':{'clientMutationId':'fixture-host-generate','month':month}}
                        accepted=api('POST','generate',202,**kw).json()
                        for i in range(80):
                            overview=api('GET','overview',200,params={'month':month}).json()
                            if overview.get('generation',{}).get('status')=='success':break
                            time.sleep(.15)
                        assert overview['generation']['status']=='success', overview['generation']
                        again=api('POST','generate',202,**kw).json()
                        assert accepted['id']==again['id']
                    else:
                        api('POST','generate',403,headers={'origin':'http://testserver'},json={})
                    for scope in ('sample','review'):
                        data=api('GET','sheet',200,who='reader',params={'month':month,'building':'A楼','scope':scope}).json()
                        assert len(data['lines'])>0
                        if mode == 'readonly':
                            scoped=api('GET','sheet',200,who='engineer',params={'month':month,'building':'A楼','scope':scope}).json()
                            expected=[row['inventory']['recordId'] for row in data['lines'] if row['inventory']['specialty']=='暖通']
                            self.assertEqual([row['inventory']['recordId'] for row in scoped['lines']], expected)
                            params = {'month':month,'building':'A楼','scope':scope,'browse':'1'}
                            browse = api('GET','sheet',200,who='engineer',params=params).json()
                            self.assertEqual([row['inventory']['recordId'] for row in browse['lines']], expected)
                            self.assertEqual({row['inventory']['recordId'] for row in browse['browseLines']},
                                             {row['inventory']['recordId'] for row in data['lines']} - set(expected))
                            summary = api('GET','overview',200,who='engineer',params=params).json()['buildings'][0]
                            counts = (summary if scope == 'sample' else summary['review'])['professionCounts']
                            self.assertEqual(sum(row['total'] for row in counts), len(data['lines']))
                            api('GET','sheet',403,who='engineer',params={**params,'building':'B楼'})
                            exported = api('GET','export',200,who='engineer',params=params).json()
                            self.assertEqual([line['inventory']['recordId'] for line in exported['lines']], expected)
                            self.assertNotIn('browseLines', exported)
                            if scope=='review':
                                self.assertEqual(data['status'],'open')
                                self.assertEqual(scoped['status'],'completed')
                                self.assertGreater(len(expected),0)
                                self.assertLess(len(expected),len(data['lines']))
                    api('GET','sheet',403,who='reader',params={'month':month,'building':'B楼','scope':'sample'},headers={'x-stocktake-principal':'fake'})
                    api('GET','sheet',403,who='reader',params={'month':month,'building':'B楼','_action':'session'})
                    if mode=='fixture':
                        params = {'month':month,'building':'A楼','scope':'review','browse':'1'}
                        visible = api('GET','sheet',200,who='engineer',params=params).json()
                        other = visible['browseLines'][0]
                        for action in ('draft','confirm'):
                            api('POST',action,403,who='engineer',params={'browse':'1'},headers={'origin':'http://testserver'},
                                json={'month':month,'building':'A楼','scope':'review','recordId':other['inventory']['recordId'],
                                      'expectedVersion':other['version'],'clientMutationId':'fixture-browse-'+action,
                                      'actualQuantity':2,'note':'','confirmer':None})
                        cold_id=data['lines'][-1]['inventory']['recordId']
                        photo_params=self.run_fixture_sheets(api)
                    else:
                        self.assertEqual(api('GET','sheet',200,params={'scope':'sample','month':month,'building':'A楼'}).json()['status'],'completed')
                        for variant in ('thumbnail','original'):
                            self.assertTrue(api('GET','photo',200,params={**photo_params,'variant':variant}).content.startswith(b'\xff\xd8'))
                assert e.process.poll() is not None
            # A populated ledger copied from elsewhere can be browsed, but this
            # installation did not accept its queued work.
            archive=ledger.parent/'foreign-ledger.json'
            shutil.copyfile(ledger, archive)
            before=archive.read_bytes()
            app=FastAPI()
            foreign=module.Engine(archive,'fixture',runtime)
            module.install_inventory_stocktake_portal(app,Controller(),runtime,engine=foreign,mode='fixture')
            with TestClient(app) as c:
                c.cookies.set('fixture','writer')
                capabilities=c.get(prefix+'/session').json()
                self.assertEqual(capabilities['mode'],'readonly')
                self.assertEqual(capabilities['readOnlyReason'],'unverified-ledger')
                self.assertFalse(capabilities['canManage'])
                self.assertEqual(c.get(prefix+'/sheet',params={'month':month,'building':'A楼','scope':'sample'}).status_code,200)
                self.assertEqual(c.post(prefix+'/generate',headers={'origin':'http://testserver'},json={}).status_code,403)
            self.assertEqual(archive.read_bytes(),before)

    def run_fixture_sheets(self, api):
        from PIL import Image
        origin={'origin':'http://testserver'}
        def write(action,body,status=201):
            return api('POST',action,status,json=body,headers=origin).json()
        def read(scope):
            return api('GET','sheet',200,params={'scope':scope,'month':month,'building':'A楼'}).json()
        sample={'scope':'sample','building':'A楼','month':month}
        opened=write('start',{**sample,'clientMutationId':'fixture-start'})
        self.assertEqual(opened['lines'],read('sample')['lines'])
        line=opened['lines'][0]
        person=api('GET','people',200,params={'query':'STK1'}).json()
        if isinstance(person, dict):
            person=person['items']
        person=person[0]
        picture=io.BytesIO()
        Image.new('RGB',(20,20),'white').save(picture,format='PNG')
        key={**sample,'recordId':line['inventory']['recordId']}
        def upload():
            return api('POST','photo',201,headers=origin,data={**key,'source':'camera','clientMutationId':'fixture-upload'},
                       files={'file':('fixture.png',picture.getvalue(),'image/png')}).json()
        photo=upload()
        self.assertEqual(photo['id'],upload()['id'])
        photo_params={**key,'id':photo['id'],'variant':'thumbnail'}
        self.assertTrue(api('GET','photo',200,params=photo_params).content.startswith(b'\xff\xd8'))
        draft={**key,'actualQuantity':0,'note':'隔离差异','confirmer':person,'expectedVersion':line['version'],
               'clientMutationId':'fixture-draft'}
        saved=write('draft',draft)
        confirm={**draft,'expectedVersion':saved['line']['version'],'clientMutationId':'fixture-confirm'}
        self.assertEqual(write('confirm',confirm),write('confirm',confirm))
        self.assertEqual(write('complete',{**sample,'expectedVersion':read('sample')['version'],
                                          'clientMutationId':'fixture-complete'})['status'],'completed')
        review={**sample,'scope':'review'}
        sheet=read('review')
        batch=write('bulk-confirm',{**review,'expectedVersion':sheet['version'],'clientMutationId':'fixture-bulk',
                    'confirmer':person,'lines':[{'recordId':x['inventory']['recordId'],'expectedVersion':x['version'],
                    'actualQuantity':None,'confirmer':None,'note':''} for x in sheet['lines']]},202)
        for _ in range(80):
            job=api('GET','bulk-status',200,params={**review,'id':batch['id']}).json()
            if job['status']=='success':break
            time.sleep(.1)
        self.assertEqual(job['confirmedCount'],len(sheet['lines']))
        exported=api('GET','export',200,params=review).json()
        self.assertEqual(len(exported['lines']),len(sheet['lines']))
        undone=write('bulk-undo',{**review,'expectedVersion':exported['version'],'batchId':exported['latestBulk']['id'],
                                  'clientMutationId':'fixture-undo'})
        self.assertTrue(all(x['status']=='draft' for x in undone['lines']))
        return photo_params

    def test_admin_balance_both_scopes_and_undo_preserve_original_sheet(self):
        with tempfile.TemporaryDirectory() as directory:
            app=FastAPI()
            auth=Auth()
            auth.is_admin=lambda session: session['user']['open_id']=='writer'
            runtime=SimpleNamespace(auth_manager=auth,state_store=SimpleNamespace(db_path=Path(directory)/'test.sqlite3'))
            module.install_inventory_stocktake_portal(app,Controller(),runtime,mode='fixture')
            with TestClient(app) as client:
                client.cookies.set('fixture','writer')
                headers={'origin':'http://testserver'}
                def write(route,data,status=201):
                    result=client.post(prefix+'/'+route,json=data,headers=headers)
                    self.assertEqual(result.status_code,status,result.text[:250])
                    return result.json()
                def read(route,**params):
                    result=client.get(prefix+'/'+route,params=params)
                    self.assertEqual(result.status_code,200,result.text[:250])
                    return result.json()
                self.assertTrue(read('session')['principal']['lighthouseStocktakeBalance'])
                write('generate',dict(month=month,clientMutationId='balance-generate'),202)
                for _ in range(80):
                    if read('overview',month=month).get('generation',{}).get('status')=='success':
                        break
                    time.sleep(.15)
                people=read('people',query='STK1')
                person=(people['items'] if isinstance(people,dict) else people)[0]
                for scope in ('sample','review'):
                    params=dict(month=month,building='A楼',scope=scope)
                    sheet=read('sheet',**params)
                    lines=[dict(recordId=row['inventory']['recordId'],expectedVersion=row['version'],
                                expectedBookQuantity=row['inventory']['quantity'],actualQuantity=None,
                                confirmer=None,note='') for row in sheet['lines']]
                    request=dict(**params,expectedVersion=sheet['version'],balance=True,lines=lines,
                                 clientMutationId='balance-'+scope,confirmer=person)
                    client.cookies.set('fixture','engineer')
                    self.assertNotIn('lighthouseStocktakeBalance',read('session')['principal'])
                    write('bulk-confirm',request,403)
                    client.cookies.set('fixture','writer')
                    write('bulk-confirm',{**request,'lines':[{**lines[0],'actualQuantity':99}]},409)
                    batch=write('bulk-confirm',request,202)
                    self.assertEqual(write('bulk-confirm',request,202)['id'],batch['id'])
                    for _ in range(80):
                        job=read('bulk-status',**params,id=batch['id'])
                        if job['status'] not in ('queued','running'):
                            break
                        time.sleep(.15)
                    self.assertEqual((job['scope'],job['status']), (scope,'success'),job)
                    saved=read('sheet',**params)
                    self.assertTrue(all(row['status']=='confirmed' and row['actualQuantity']==row['inventory']['quantity']
                                        for row in saved['lines']))
                    restored=write('bulk-undo',dict(**params,expectedVersion=saved['version'],
                        batchId=saved['latestBulk']['id'],clientMutationId='balance-undo-'+scope))
                    self.assertEqual(restored['scope'],scope)
                    self.assertTrue(all(row['status']=='draft' and row['actualQuantity'] is None for row in restored['lines']))

    def test_grants_stay_with_account_and_building(self):
        with tempfile.TemporaryDirectory() as folder:
            runtime=SimpleNamespace(auth_manager=Auth(),state_store=SimpleNamespace(db_path=Path(folder)/'db'))
            app=FastAPI()
            module.install_inventory_stocktake_portal(app,Controller(),runtime,mode='fixture')
            with TestClient(app) as client:
                client.cookies.set('fixture','reader')
                with patch.object(runtime.auth_manager,'is_admin',return_value=True):
                    self.assertFalse(client.get(prefix+'/session').json()['canManage'])
                with patch.object(runtime.auth_manager,'session_scopes',return_value=['CAMPUS']):
                    self.assertEqual(client.get(prefix+'/session').status_code,403)
                with patch.object(runtime.auth_manager,'session_scopes',return_value=['CAMPUS','E']):
                    self.assertEqual(client.get(prefix+'/session').json()['allowedBuildings'], ['E楼'])
                client.cookies.set('fixture','engineer')
                self.assertEqual(client.get(prefix+'/session').json()['principal']['specialties'],['暖通'])

    def test_individual_actions_and_legacy_grants(self):
        from lan_bitable_template_portal.account_policy import default_modules
        from lan_bitable_template_portal.module_access import required_modules
        self.assertEqual(required_modules(prefix+'/draft'),{'inventory_stocktake','inventory_stocktake_read','inventory_stocktake_manage'})
        self.assertFalse(any(x.startswith('inventory_stocktake') for x in default_modules('L2')))
        with tempfile.TemporaryDirectory() as folder:
            auth = Auth()
            runtime=SimpleNamespace(auth_manager=auth,state_store=SimpleNamespace(db_path=Path(folder)/'db'))
            app=FastAPI()
            engine=Mock()
            engine.connect.return_value=(27180,'fixture-unused','fixture')
            module.install_inventory_stocktake_portal(app,Controller(),runtime,mode='fixture',engine=engine)
            with TestClient(app) as client:
                client.cookies.set('fixture','custom')
                for grant in ('read','export','create','update','confirm','delete'):
                    granted={'inventory_stocktake_read','inventory_stocktake_'+grant}
                    with patch.object(auth,'account_profile',return_value={'modules':granted}):
                        access=client.get(prefix+'/session').json()
                        expected={'read',grant}
                        self.assertEqual(set(access['actions']),expected)
                        self.assertEqual(set(access['principal']['effectiveAuthorization']['baseline']['rules'][0]['actions']),expected)
                        for operation, action in module.WRITE.items():
                            if action not in expected:
                                self.assertEqual(client.post(prefix+'/'+operation,headers={'origin':'http://testserver'},json={}).status_code,403)
                        if 'export' not in expected:
                            self.assertEqual(client.get(prefix+'/export').status_code,403)
                self.assertEqual(engine.connect.call_count,6)  # Only the six session reads negotiated a mount.
                with patch.object(auth,'account_profile',return_value={'modules':['inventory_stocktake_manage']}):
                    access = client.get(prefix+'/session').json()
                    self.assertEqual(access['actions'], ['read','create','update','confirm','delete'])
                    self.assertEqual(client.get(prefix+'/export').status_code,403)
                client.cookies.set('fixture','reader')
                self.assertEqual(client.get(prefix+'/session').json()['actions'],['read','export'])
                client.cookies.set('fixture','writer')
                self.assertEqual(client.get(prefix+'/session').json()['actions'],['read','export','create','update','confirm','delete'])

    def test_export_permission_is_checked_after_cold_start(self):
        from lan_bitable_template_portal.portal_auth import PortalAuthManager, request_profile_read
        auth = object.__new__(PortalAuthManager)
        auth.session_scopes = Mock(return_value=['A'])
        auth._account_profile = Mock(return_value={'modules': ['inventory_stocktake']})
        engine = Mock()
        def connect():
            auth._account_profile.return_value = {'modules': ['inventory_stocktake_read']}
            return (1, 'fixture-key', 'fixture')
        engine.connect.side_effect = connect
        upstream = Mock(return_value=module.httpx.Response(200, json={'items': []}))
        backend = module.httpx.AsyncClient(transport=module.httpx.MockTransport(upstream))
        app = FastAPI()
        @app.middleware('http')
        async def ordinary_read(request, call_next):
            with request_profile_read(auth):
                return await call_next(request)
        with patch.object(module.httpx, 'AsyncClient', return_value=backend):
            module.install_inventory_stocktake_portal(app, Controller(), SimpleNamespace(auth_manager=auth),
                                                     engine=engine, mode='fixture')
        with TestClient(app) as client:
            client.cookies.set('fixture','reader')
            response = client.get(prefix + '/export', params={'month': month, 'building': 'A楼', 'scope': 'review'})
            self.assertEqual(response.status_code, 403)
            upstream.assert_not_called()

    def test_rotated_credentials_drain_before_restart_and_roster_error_is_local(self):
        with tempfile.TemporaryDirectory() as folder:
            engine=module.Engine(Path(folder)/'ledger.json','active',SimpleNamespace(auth_manager=Auth()))
            proof=json.loads((engine.package/'runtime-bundle-proof.json').read_text(encoding='utf8'))
            def spawn(*args, **kwargs):
                p=Mock(stdin=io.BytesIO(),stdout=io.BytesIO(json.dumps({
                    'ready':True,'mode':'active','effectiveMode':'active','port':21178,'stocktakeRelease':proof['releaseId']
                }).encode()+b'\n'))
                p.poll.return_value=None
                return p
            with patch('inventory_stocktake_engine.unpack_runtime.unpack',return_value=Path(folder)), \
                 patch.object(module.subprocess,'Popen',side_effect=spawn) as launches, \
                 patch('lan_bitable_template_portal.portal_service.external_real_write_guard',return_value={'real_write_allowed':True}), \
                 patch('lan_bitable_template_portal.portal_auth.config.refresh_credentials',return_value=('cli_fixture','fixture-1')) as creds, \
                 patch.dict(os.environ,{'STOCKTAKE_ENGINE_REMINDERS':'true','FEISHU_APP_ID':'cli_other',
                     'FEISHU_APP_SECRET':'other-secret','LIGHTHOUSE_QT_FEISHU_APP_ID':'cli_other',
                     'LIGHTHOUSE_QT_FEISHU_APP_SECRET':'other-secret','FEISHU_WAREHOUSE_APP_SECRET':'other-secret',
                     'FEISHU_PERSONNEL_TENANT_ACCESS_TOKEN':'other-token','FEISHU_WAREHOUSE_APP_TOKEN':'fixture-base'}), \
                 patch('inventory_stocktake_engine.reminder_authority.refresh_reminder_roster',side_effect=ValueError('fixture')) as roster:
                first=engine.connect()
                engine.maintain()
                roster.assert_called_once()
                self.assertEqual(engine.connect(),first)
                old=engine.process
                for app,secret in [('cli_fixture','fixture-2'),('cli_second','fixture-3')]:
                    creds.return_value=(app,secret)
                    with self.assertRaisesRegex(module.StocktakeUnavailable,'切换配置'):
                        engine.connect()
                    self.assertTrue(old.stdin.closed)
                    old.poll.return_value=0
                    self.assertNotEqual(engine.connect(),first)
                    child_env=launches.call_args.kwargs['env']
                    self.assertEqual(child_env['STOCKTAKE_ENGINE_AUTO_GENERATE'],'true')
                    self.assertEqual(child_env['STOCKTAKE_ENGINE_REMINDERS'],'true')
                    self.assertEqual(child_env['LIGHTHOUSE_QT_FEISHU_APP_ID'],app)
                    self.assertEqual(child_env['LIGHTHOUSE_QT_FEISHU_APP_SECRET'],secret)
                    self.assertNotIn('FEISHU_APP_ID',child_env)
                    self.assertNotIn('FEISHU_APP_SECRET',child_env)
                    self.assertNotIn('FEISHU_WAREHOUSE_APP_SECRET',child_env)
                    self.assertNotIn('FEISHU_PERSONNEL_TENANT_ACCESS_TOKEN',child_env)
                    self.assertEqual(child_env['FEISHU_WAREHOUSE_APP_TOKEN'],'fixture-base')
                    old=engine.process
                self.assertEqual(launches.call_count,3)
                creds.return_value=('','')
                with self.assertRaises(RuntimeError):
                    engine.connect()
                self.assertTrue(old.stdin.closed)




if __name__ == "__main__":
    unittest.main()
