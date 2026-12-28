"""Exercise the anonymous workbook through the real LAN and public dispatchers."""
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from lan_bitable_template_portal import daily_inspection as di
from lan_bitable_template_portal.inspection_visit import VISIT_PATH, VISIT_COOKIE
from lan_bitable_template_portal.module_access import module_denial
from lan_bitable_template_portal.state_store import LanPortalStateStore
from public_access.config import Settings
from public_access.ingress import PublicGuard, MARKER
from test_daily_inspection import InspectionCloud, DAY


class InspectionVisitTests(unittest.TestCase):
    def setUp(self):
        self.store = LanPortalStateStore(Path(self.enterContext(tempfile.TemporaryDirectory())) / 'test.sqlite3')
        self.cloud = InspectionCloud()
        self.session = None
        self.profile = dict(category='operator', home_scope='D', enabled=True, inspection_home_only=True)
        self.grants = {'daily_inspection'}
        self.roster = {'date':DAY['date'], 'complete':True, 'people':[
            {'scope':'D','shift':'白','name':'当班甲','open_id':'operator-test'}]}
        self.enterContext(patch.object(di, 'duty_period', return_value=(DAY['date'], DAY['shift'])))
        self.enterContext(patch.object(di.DailyInspection, 'rollover_due', lambda svc, scope: svc.load(scope)))
        self.enterContext(patch.object(di, 'RiskCloud', return_value=self.cloud))
        self.enterContext(patch('lan_bitable_template_portal.personnel_source.daily_roster', return_value=self.roster))
        self.enterContext(patch.object(di, 'allowed_modules', side_effect=lambda *_: self.grants))
        self.enterContext(patch('lan_bitable_template_portal.module_access.allowed_modules', side_effect=lambda *_: self.grants))
        cloud = self.cloud
        self.enterContext(patch.object(di.DailyInspection, 'download_archive',
                                       lambda _, attachment, **kw: cloud.files[attachment['file_token']]))
        auth = SimpleNamespace(account_profile=lambda _:self.profile, session_scopes=lambda _:['D'], is_admin=lambda _:False)
        runtime = SimpleNamespace(state_store=self.store, auth_manager=auth, service=object())
        async def read(request, **kw):
            return await request.json()
        controller = SimpleNamespace(_current_session=lambda _:self.session, _read_json_request=read,
            _auth_required_response=lambda:JSONResponse({'error':'login'},status_code=401),
            _request_base_url=lambda req:str(req.base_url).rstrip('/'))
        app = FastAPI()
        di.install_daily_inspection(app, controller, runtime)
        @app.middleware('http')
        async def permission(request, call_next):
            return await module_denial(request,controller,runtime) or await call_next(request)
        self.app = app
        self.lan = TestClient(app, headers={'origin':'http://testserver'})
        self.addCleanup(self.lan.close)
        settings = Settings(public_url='https://portal.example.com:18443')
        self.guard = PublicGuard(app,'fixture-marker',settings,controller._current_session)
        self.public = TestClient(self.guard, base_url=settings.public_url,client=('127.0.0.1', 1),
                                 headers={MARKER.decode():'fixture-marker','origin':settings.public_url})
        self.addCleanup(self.public.close)

    def get(self, client, scope='D'):
        result = client.get(VISIT_PATH,params={'view_scope':scope})
        self.assertEqual(result.status_code,200,result.text[:125])
        self.assertIn(VISIT_COOKIE,result.cookies)
        self.assertIn('HttpOnly',result.headers['set-cookie'])
        if client is self.public:
            self.assertIn('secure',result.headers['set-cookie'].lower())
        return result.json()['data']

    def send(self, client, action, data, scope='D', status=200):
        result=client.post(VISIT_PATH+'/'+action,params={'view_scope':scope},json=data)
        self.assertEqual(result.status_code,status,(action,result.text[:160]))
        return result.json().get('data')

    def start(self, client, scope='D'):
        duty=self.get(client,scope)['duty']
        self.assertEqual(duty,{**DAY,'scope':scope})
        return self.send(client,'start',{'duty':duty,'worksheet_mode':True,'professions':['电气']},scope)['active']

    def test_visit_preserves_configured_current_slot_without_exposing_devices(self):
        from lan_bitable_template_portal.inspection_visit import visit_state
        active = dict(duty=DAY, round=2, reviews={}, manual_sheet_cells=[dict(template='t',sheet='s',cell='E6')],
                      batch=dict(devices=[dict(id='secret-device', parameters=[dict(id='p',point='v'),
                          dict(id='off',point='off'), dict(id='bad',point='bad')],
                          points=[dict(id='v', enabled=True, template='t',sheet='s ',round_cells={'白1':'B5','白2':'B6'}),
                                  dict(id='off',enabled=False,template='t',sheet='s',round_cells={'白2':'C6'}),
                                  dict(id='bad',enabled=True,mapping_issue='ambiguous',template='t',sheet='s',round_cells={'白2':'D6'})])]))
        result = visit_state(dict(duty=DAY,active=active))
        self.assertEqual(result['active']['sheet_positions'], [['t','s',['B6'],['E6']]])
        self.assertNotIn('secret-device', str(result))
        self.assertNotIn('reviews',result['active'])

    def test_cached_layout_bytes_keep_encoding_scope_and_session_checks(self):
        self.get(self.lan)
        self.get(self.public)
        url = VISIT_PATH + '/templates?scope=D'
        di._template_body.cache_clear()
        self.addCleanup(di._template_body.cache_clear)
        packed = self.lan.get(url, headers={'Accept-Encoding': 'gzip'})
        self.assertEqual(packed.headers['content-encoding'], 'gzip')
        self.assertIn('Accept-Encoding', packed.headers['vary'])
        self.assertNotIn('set-cookie', packed.headers)
        repeat = self.public.get(url, headers={'Accept-Encoding': 'gzip'})
        self.assertEqual(repeat.content, packed.content)
        self.assertEqual(di._template_body.cache_info().hits, 1)
        plain = self.lan.get(url, headers={'Accept-Encoding': 'gzip;q=0, identity'})
        self.assertNotIn('content-encoding', plain.headers)
        self.assertEqual(plain.content, packed.content)
        other = self.lan.get(VISIT_PATH + '/templates?scope=E').json()['data']
        self.assertEqual({t['scope'] for t in other['templates']}, {'E'})
        self.assertEqual({t['scope'] for t in packed.json()['data']['templates']}, {'D'})
        self.session = {'user': {'open_id': 'operator-test'}}
        self.assertEqual(self.lan.get(url).status_code, 403)
        self.assertEqual(di._template_body.cache_info().hits, 1)

    def test_anonymous_lan_to_public_and_signed_in_workbench(self):
        initial=self.start(self.lan)
        other=self.get(self.public)
        self.assertEqual(other['history'],[])
        self.assertEqual(other['active']['id'],initial['id'])
        self.assertNotEqual(other['active']['draft_key'],initial['draft_key'])
        self.assertFalse(other['active']['batch']['devices'])
        day={'scope':'D','form_only':True,'date':DAY['date'],'archive_mode':'local'}
        form=self.send(self.public,'day-sheet',day)
        self.assertFalse(form['can_edit_history'] or form['can_edit_exemptions'])
        self.assertEqual({item['slot'] for item in form['slot_states']},{'白1','白2'})
        first=form['rounds'][0]
        self.assertNotIn('sheets',first)
        self.assertNotIn('当班甲',str(first.get('extra_cells')))
        self.assertTrue(any(str(cell.get('value','')) in {DAY['date'][:4]+'年', '日期：'+DAY['date']}
                            for cell in first['extra_cells']))
        cell=next(c for c in first['original_cells'] if not c['read_only'] and '状态' not in c['parameter']
                  and di.default_sheet_groups('D').get(di.form_sheet_key(c['template'],c['sheet']))=='电气')
        edit={k:cell[k] for k in ('template','sheet','cell')}
        draft={'id':initial['id'],'review_version':initial['review_version'],'sheet_cells':[{**edit,'value':'123'}]}
        self.send(self.public,'draft',{**draft,'sheet_cells':[{**edit,'cell':'A1','value':'改表头'}]},status=403)
        saved=self.send(self.public,'draft',draft)['active']
        self.assertTrue(any(template==cell['template'] and sheet==cell['sheet'].strip() and cell['cell'] in manual
                            for template,sheet,_,manual in saved['sheet_positions']))
        self.assertEqual(saved['review_version'],self.send(self.public,'draft',draft)['active']['review_version'])
        updated=self.send(self.lan,'day-sheet',day)['rounds'][0]
        self.assertEqual(next(c['value'] for c in updated['original_cells'] if all(c[k]==v for k,v in edit.items())),'123')
        self.session={'user':{'open_id':'operator-test','name':'当班甲'},'role':'user'}
        task='/api/daily-inspection/status?view_scope=D&task=1'
        self.assertEqual(self.lan.get(task).json()['data']['active']['round'],1)
        self.session=None
        payload={'id':initial['id'],'profession':'电气','profession_version':saved['profession_versions']['电气']}
        self.send(self.public,'confirm-profession',payload,status=409)
        required=list(di.required_sheets(di.DailyInspection(self.store,self.cloud).load('D')['active'],'D',['电气']))
        self.send(self.public,'view-sheet',{'id':initial['id'],'sheet':required[0],'visited_sheets':required})
        self.send(self.lan,'confirm-profession',payload,status=409)
        checked=self.send(self.public,'confirm-profession',payload)['active']
        finish={'id':initial['id'],'review_version':checked['review_version'],'sheet_workflow':True,'visited_sheets':required}
        for _ in range(2):
            done=self.send(self.public,'finish',finish)
            self.assertIsNone(done['active'])
            self.assertFalse(done['history'])
        self.assertEqual((self.cloud.uploads,self.cloud.creates),(1,1))
        archive=self.cloud.tables[di.ARCHIVE][0]['fields']
        self.assertTrue(archive['巡检人员'].startswith('免登录巡检'))
        self.assertNotEqual(archive['开始人员'],archive['巡检人员'])
        self.session={'user':{'open_id':'operator-test','name':'当班甲'},'role':'user'}
        next_task=self.lan.get(task).json()['data']
        self.assertEqual(next_task['next_round'],2)
        self.assertIsNone(next_task['active'])
        self.roster['people'].clear()
        self.assertFalse(self.lan.get(task).json()['data']['viewer_on_duty'])
        self.profile['category']='duty'
        self.assertEqual(self.public.get(task).json()['data']['next_round'],2)
        self.session=None
        with patch.object(di,'duty_period',return_value=(DAY['date'],'夜')):
            night=self.send(self.public,'day-sheet',day)
            self.assertEqual(night['rounds'],[])
            self.assertEqual({item['slot'] for item in night['slot_states']},{'夜1','夜2'})

    def test_public_and_lan_limits(self):
        for client in (self.public,self.lan):
            self.assertEqual(client.get('/api/daily-inspection?view_scope=D').status_code,401)
            self.assertEqual(client.get(VISIT_PATH+'?view_scope=A').status_code,400)
            self.assertEqual(client.get(VISIT_PATH+'/status?view_scope=D').status_code,403)
            self.assertEqual(self.get(client,'E')['duty']['scope'],'E')
            for action in ['history','history-record','xlsx','source','collection-settings']:
                self.assertIn(client.get(VISIT_PATH+'/'+action+'?scope=E').status_code,(401,403))
            for action in ['history-edit','exemptions','collection-settings','sheet-group','day-export','cancel']:
                self.assertIn(client.post(VISIT_PATH+'/'+action,json={}).status_code,(401,403))
            self.send(client,'day-sheet',dict(scope='D',form_only=True,date='2025-11-03'),status=403)
            self.send(client,'day-sheet',dict(scope='D',date=DAY['date']),status=403)
            self.send(client,'start',dict(duty=DAY),status=403)
            self.send(client,'draft',dict(id='x',reviews={'arbitrary':{}}),status=403)
            self.assertEqual(client.post(VISIT_PATH+'/start?view_scope=D',headers={'Origin':'https://elsewhere.example'},json={}).status_code,403)
        self.assertEqual(self.cloud.creates,0)
        self.assertEqual(self.public.get('/api/daily-inspection/history?scope=D').status_code,401)

    def test_authenticated_session_never_falls_back_and_scopes_are_separate(self):
        e=self.start(self.public,'E')
        self.assertIsNone(self.get(self.lan)['active'])
        self.send(self.public,'view-sheet',{'id':e['id'],'sheet':'x'},status=409)
        self.session={'user':{'open_id':'operator-test','name':'当班甲'},'role':'user'}
        for client in (self.public,self.lan):
            self.assertEqual(client.get(VISIT_PATH+'?view_scope=E').status_code,403)
            self.assertEqual(client.get('/api/daily-inspection?view_scope=E').status_code,403)
            self.assertTrue(client.get('/api/daily-inspection?view_scope=D').json()['data']['can_edit'])
        self.grants.clear()
        self.assertEqual(self.lan.get('/api/daily-inspection?view_scope=D').status_code,403)
        self.assertEqual(self.public.get(VISIT_PATH+'?view_scope=D').status_code,403)
