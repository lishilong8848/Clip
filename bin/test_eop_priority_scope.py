import copy
import io
import json
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from lan_bitable_template_portal.eop_scenario_editor import (
    EopEditor, MAIN, LONG, SELECTS, STEPS, IMAGES, LINK, SCENARIO_CODE, RiskError,
    disposition_cards, disposition_steps, install_eop_scenario_routes, UnverifiedImages, UPLOAD_RECEIPTS,
)
from lan_bitable_template_portal.state_store import LanPortalStateStore

class Cloud:
    def __init__(self):
        self.rows={}
        self.code_kind = None
        for rid,priority in [('recHigh','P0-高'),('recOther','P1-中'),('recBlank','')]:
            self.rows[rid]={**dict.fromkeys((*MAIN,*LONG),''),'场景名称':rid,'专业':'电气','系统/设备':'变压器','原优先级':priority,STEPS:'检查设备',IMAGES:[{'file_token':'photo1','name':'现场图片'}]}
    def table_path(self,*args):return 'table'
    def all(self,path):
        kinds=dict.fromkeys((*LONG,MAIN[0],STEPS,LINK),1)|dict.fromkeys(SELECTS,3)|{IMAGES:17}
        if self.code_kind is not None:
            kinds[SCENARIO_CODE] = self.code_kind
        return [{'field_name':name,'field_id':'field'+str(i),'type':kind,'property':{'options':[{'name':n} for n in ['电气','变压器','P0-高','P1-中','P2-低']]}} for i,(name,kind) in enumerate(kinds.items())]
    def request(self,method,path,**kw):
        if path.endswith('/search'):return {'items':[{'record_id':rid,'fields':copy.deepcopy(f)} for rid,f in self.rows.items()],'has_more':False}
        if method == 'POST' and path.endswith('/fields'):
            assert kw['json'] == {'field_name': SCENARIO_CODE, 'type': 1}
            self.code_kind = 1
            return {}
        rid=path.rsplit('/',1)[1]
        if method=='PUT':self.rows[rid].update(copy.deepcopy(kw['json']['fields']))
        return {'record':{'record_id':rid,'fields':copy.deepcopy(self.rows[rid])}}

class EopPriorityTests(unittest.TestCase):
    def setUp(self):
        self.folder=self.enterContext(tempfile.TemporaryDirectory())
        self.store=LanPortalStateStore(Path(self.folder)/'state.sqlite3');self.cloud=Cloud();self.editor=EopEditor(self.cloud,self.store)

    def upload_draft(self):
        from PIL import Image
        source = io.BytesIO()
        Image.new('RGB', (16, 16), 'red').save(source, 'PNG')
        record = self.editor.detail('recHigh', 'admin', True)
        new = []
        for index in range(2):
            with patch.object(self.cloud, 'request', side_effect=[
                    {'record':{'record_id':'recHigh','fields':self.cloud.rows['recHigh']}},
                    {'file_token':f'newPhoto{index}'}]):
                new.append(self.editor.upload('recHigh', 'admin', f'image{index}.png', source.getvalue()))
        steps = [{'text':f'隔离步骤 {i}', 'side':'field' if i%2 else 'ecc','images':[]} for i in range(15)]
        steps[0]['images'] = ['photo1','newPhoto1']
        steps[-1]['images'] = ['newPhoto0']
        return {'revision':record['revision'], 'fields':record['fields'], 'steps':steps, 'images':record['images']+new}

    def test_eop_upload_survives_editor_restart_and_long_edit(self):
        draft = self.upload_draft()
        restarted = EopEditor(self.cloud, LanPortalStateStore(self.store.db_path))
        ticket = draft['images'][1]['ticket']
        self.assertTrue(restarted.uploaded_here('recHigh','admin','newPhoto0',ticket))
        with self.assertRaises(RiskError):
            restarted.check_ticket(ticket,'recHigh','admin','preview')
        with patch('lan_bitable_template_portal.eop_scenario_editor.time.time',return_value=time.time()+3*3600):
            with self.assertRaises(RiskError):
                self.editor.check_ticket(ticket,'recHigh','admin','upload')
            self.assertTrue(self.editor.uploaded_here('recHigh','admin','newPhoto0',ticket))
            with patch.object(self.cloud,'request',wraps=self.cloud.request) as calls:
                saved = restarted.save('recHigh','admin',draft)['record']
        self.assertEqual(saved['steps'],draft['steps'])
        self.assertEqual([item['token'] for item in saved['images']],['photo1','newPhoto0','newPhoto1'])
        self.assertEqual([c.args[0] for c in calls.call_args_list if c.args[0]!='GET'],['PUT'])
        self.assertNotIn('ticket',self.cloud.rows['recHigh'][LINK])
        with self.assertRaisesRegex(RiskError,'已变化'):
            restarted.save('recHigh','admin',draft)

    def test_eop_upload_recovery_rejects_cross_record_user_token_and_forgery(self):
        draft = self.upload_draft()
        restarted = EopEditor(self.cloud,self.store)
        original = copy.deepcopy(self.cloud.rows)
        for scenario, actor, ticket in [
                ('recHigh','other',draft['images'][1]['ticket']),
                ('recOther','admin',draft['images'][1]['ticket']),
                ('recHigh','admin',draft['images'][2]['ticket']),
                ('recHigh','admin',draft['images'][1]['ticket']+'0'),
                ('recHigh','admin',None),
                ('recHigh','admin',self.editor.ticket('recHigh','admin','newPhoto0','preview'))]:
            body = copy.deepcopy(draft)
            body['revision'] = self.editor.revision(self.cloud.rows[scenario])
            body['images'][1]['ticket'] = ticket
            with self.subTest(scenario=scenario,actor=actor):
                with self.assertRaises(UnverifiedImages) as invalid:
                    restarted.save(scenario,actor,body)
                self.assertEqual(invalid.exception.indexes, [1, 2] if actor=='other' or scenario=='recOther' else [1])
        restarted.prune_upload_receipts()
        self.assertEqual(len(self.store.list_document_meta(UPLOAD_RECEIPTS)),2)
        with patch('lan_bitable_template_portal.eop_scenario_editor.time.time',return_value=time.time()+25*3600):
            with self.assertRaises(UnverifiedImages) as expired:
                restarted.save('recHigh','admin',draft)
            self.assertEqual(expired.exception.indexes,[1,2])
            restarted.prune_upload_receipts()
            self.assertFalse(self.store.list_document_meta(UPLOAD_RECEIPTS))
        self.assertEqual(self.cloud.rows,original)

    def test_home_is_p0_and_other_contains_unset_after_cache_upgrade(self):
        self.store.put_document('eop_scenario_cache','snapshot',{'records':{'recHigh':self.cloud.rows['recHigh']}})
        self.assertEqual([r['id'] for r in self.editor.cached_list()['items']],['recHigh'])
        self.assertEqual({r['id'] for r in self.editor.cached_list('other')['items']},{'recOther','recBlank'})
        self.assertFalse(self.editor.cached_detail('recOther','reader',False)['editable'])
        with self.assertRaises(RiskError):self.editor.cached_list('invalid')
    def test_edit_other_and_move_to_p0_preserves_images_and_revision_guard(self):
        old = self.editor.cached_list()
        old['items'][0]['fields']['场景名称'] = '本地修改'
        with patch('lan_bitable_template_portal.eop_scenario_editor.split_steps', side_effect=AssertionError('reparsed')):
            self.assertNotEqual(self.editor.cached_list()['items'][0]['fields']['场景名称'], '本地修改')
        detail=self.editor.cached_detail('recOther','admin',True)
        body={key:detail[key] for key in ['revision','fields','steps','images']}
        body['fields']['原优先级']='P0-高';body['fields']['原通告模板']='新版资料'
        result=self.editor.save('recOther','admin',body)
        self.assertTrue(result['saved'])
        self.assertEqual(result['record']['images'][0]['token'],'photo1')
        self.assertIn('recOther',[r['id'] for r in self.editor.cached_list()['items']])
        self.assertNotIn('recOther',[r['id'] for r in self.editor.cached_list('other')['items']])
        with self.assertRaisesRegex(RiskError,'记录已变化'):self.editor.save('recOther','admin',body)

    def test_scene_code_can_be_saved_on_legacy_table_and_preserves_record_identity(self):
        detail = self.editor.cached_detail('recHigh', 'admin', True)
        body = {key: detail[key] for key in ('revision', 'fields', 'steps', 'images')}
        body['fields'][SCENARIO_CODE] = 'EOP-001'
        result = self.editor.save('recHigh', 'admin', body)['record']
        self.assertEqual(result['id'], 'recHigh')
        self.assertEqual(result['fields'][SCENARIO_CODE], 'EOP-001')
        self.assertEqual(result['images'][0]['token'], 'photo1')
        self.assertEqual(self.editor.cached_list()['items'][0]['fields'][SCENARIO_CODE], 'EOP-001')
        with self.assertRaisesRegex(RiskError, '记录已变化'):
            self.editor.save('recHigh', 'admin', body)

    def test_readonly_scene_code_is_not_overwritten(self):
        self.cloud.code_kind = 1005
        self.cloud.rows['recHigh'][SCENARIO_CODE] = '0001'
        detail = self.editor.cached_detail('recHigh', 'admin', True)
        self.assertIn(SCENARIO_CODE, detail['readonly_fields'])
        body = {key: detail[key] for key in ('revision', 'fields', 'steps', 'images')}
        body['fields'][SCENARIO_CODE] = '0002'
        with self.assertRaisesRegex(RiskError, '不是可编辑的文本字段'):
            self.editor.save('recHigh', 'admin', body)
        self.assertEqual(self.cloud.rows['recHigh'][SCENARIO_CODE], '0001')

    def test_numbered_substeps_keep_line_breaks_and_image_groups(self):
        detail = self.editor.cached_detail('recHigh', 'admin', True)
        body = {key: detail[key] for key in ('revision', 'fields', 'images')}
        body['steps'] = [
            {'text': '检查设备\r\n1. 记录读数\r\n\r\n第二行说明\r\n2、核对现场', 'images': ['photo1']},
            {'text': '通知值班人员', 'images': []},
        ]
        saved = self.editor.save('recHigh', 'admin', body)['record']
        expected = [step | {'text': step['text'].replace('\r\n', '\n'), 'side': 'unassigned'} for step in body['steps']]
        self.assertEqual(saved['steps'], expected)
        self.assertEqual(self.editor.detail('recHigh', 'admin', True)['steps'], expected)
        self.assertTrue(self.cloud.rows['recHigh'][STEPS].startswith('1、检查设备\n1. 记录读数'))
        self.assertEqual(json.loads(self.cloud.rows['recHigh'][LINK])['step_lines'], [5, 1])
        self.cloud.rows['recHigh'][STEPS] = '1、云端更正\n2、核对现场'
        self.assertEqual(self.editor.detail('recHigh', 'admin', True)['steps'],
                         [{'text': '云端更正', 'images': [], 'side': 'unassigned'},
                          {'text': '核对现场', 'images': [], 'side': 'unassigned'}])

    def test_step_sides_infer_markers_and_persist_overrides_with_images_and_order(self):
        self.cloud.rows['recHigh'][STEPS] = '1、【现场】核对\n2、H楼：登记\n3、ECC值班员确认\n4、记录结果'
        detail = self.editor.cached_detail('recHigh', 'admin', True)
        self.assertEqual([step['side'] for step in detail['steps']], ['field', 'ecc', 'ecc', 'unassigned'])
        body = {key: detail[key] for key in ('fields', 'images', 'revision')}
        first, second, third, fourth = detail['steps']
        fourth.update(side='field', images=['photo1'])
        body['steps'] = [fourth, first, second, third]
        reviewed = self.editor.save('recHigh', 'admin', body)['record']
        self.assertEqual(reviewed['steps'], body['steps'])
        self.assertEqual(self.editor.cached_detail('recHigh', 'admin', True)['steps'], body['steps'])
        self.assertEqual(self.editor.detail('recHigh', 'admin', True)['steps'], body['steps'])

    def test_slow_save_does_not_block_cached_reads(self):
        detail = self.editor.cached_detail('recHigh', 'admin', True)
        body = {key: detail[key] for key in ('fields', 'images', 'steps', 'revision')}
        body['fields']['场景名称'] = '保存后场景'
        blocked, release = threading.Event(), threading.Event()
        read = self.editor.read

        def delayed_read(rid):
            blocked.set()
            if not release.wait(5):
                raise TimeoutError('test save gate')
            return read(rid)

        with patch.object(self.editor, 'read', side_effect=delayed_read), ThreadPoolExecutor(max_workers=2) as pool:
            save = pool.submit(self.editor.save, 'recHigh', 'admin', body)
            try:
                self.assertTrue(blocked.wait(2))
                cached = pool.submit(self.editor.cached_detail, 'recHigh', 'reader', False).result(timeout=1)
                self.assertEqual(cached['fields']['场景名称'], 'recHigh')
            finally:
                release.set()
            self.assertTrue(save.result(timeout=2)['saved'])
        self.assertEqual(self.editor.cached_list()['items'][0]['fields']['场景名称'], '保存后场景')

    def test_overlapping_refresh_cannot_overwrite_confirmed_save(self):
        detail = self.editor.cached_detail('recHigh', 'admin', True)
        body = {key: detail[key] for key in ('fields', 'images', 'steps', 'revision')}
        body['fields']['场景名称'] = '保留已确认的保存'
        captured = self.editor.list()

        def stale_search():
            self.editor.save('recHigh', 'admin', body)
            return captured

        with patch.object(self.editor, 'list', side_effect=stale_search):
            self.assertIsNone(self.editor.refresh_cache())
        self.assertEqual(self.editor.cached_list()['items'][0]['fields']['场景名称'], '保留已确认的保存')

    def test_refresh_returns_snapshot_and_coalesces_while_cloud_is_blocked(self):
        self.editor.refresh_cache()
        self.cloud.rows['recHigh']['场景名称'] = '飞书最新场景'
        blocked, release = threading.Event(), threading.Event()
        fetch = self.editor.list

        def slow_fetch():
            blocked.set()
            if not release.wait(10):
                raise TimeoutError('test refresh gate')
            return fetch()

        controller = SimpleNamespace(_current_session=lambda _: {'user': {'open_id': 'fixture'}})
        runtime = SimpleNamespace(state_store=self.store, auth_manager=SimpleNamespace(is_admin=lambda _: True))
        app = FastAPI()
        install_eop_scenario_routes(app, controller, runtime)
        base = '/api/eop-scenarios'
        with (patch('lan_bitable_template_portal.eop_scenario_editor.EopEditor', return_value=self.editor),
              patch('lan_bitable_template_portal.eop_scenario_editor.allowed_modules', return_value={'eop_scenarios'}),
              patch.object(self.editor, 'list', side_effect=slow_fetch) as cloud_fetch,
              TestClient(app) as client):
            try:
                self.assertTrue(blocked.wait(2))
                started = time.monotonic()
                for _ in range(2):
                    data = client.get(base + '?refresh=1').json()['data']
                    self.assertEqual(data['sync_status'], 'syncing')
                    self.assertEqual(data['items'][0]['fields']['场景名称'], 'recHigh')
                self.assertLess(time.monotonic() - started, 2)
                self.assertEqual(client.get(base + '/recHigh').json()['data']['fields']['场景名称'], 'recHigh')
                self.assertEqual(cloud_fetch.call_count, 1)
            finally:
                release.set()
            deadline = time.monotonic() + 2
            while client.get(base).json()['data']['sync_status'] == 'syncing' and time.monotonic() < deadline:
                time.sleep(.02)
            data = client.get(base).json()['data']
            self.assertEqual(data['sync_status'], 'idle')
            self.assertEqual(data['items'][0]['fields']['场景名称'], '飞书最新场景')
            self.cloud.rows['recHigh']['场景名称'] = '详情更新'
            self.assertEqual(client.get(base + '/recHigh?refresh=1').json()['data']['fields']['场景名称'], '详情更新')
            self.assertEqual(client.get(base + '/recHigh').json()['data']['fields']['场景名称'], '详情更新')
            self.assertEqual(cloud_fetch.call_count, 1)

    def test_cold_cache_returns_sync_state_and_recovers_after_failed_pull(self):
        blocked, release = threading.Event(), threading.Event()
        fetch = self.editor.list

        def initial_failure():
            blocked.set()
            release.wait(5)
            raise RiskError('模拟飞书读取超时', 503)

        controller = SimpleNamespace(_current_session=lambda _: {'user': {'open_id': 'fixture'}})
        runtime = SimpleNamespace(state_store=self.store, auth_manager=SimpleNamespace(is_admin=lambda _: True))
        app = FastAPI()
        install_eop_scenario_routes(app, controller, runtime)
        base = '/api/eop-scenarios'
        with (patch('lan_bitable_template_portal.eop_scenario_editor.EopEditor', return_value=self.editor),
              patch('lan_bitable_template_portal.eop_scenario_editor.allowed_modules', return_value={'eop_scenarios'}),
              patch.object(self.editor, 'list', side_effect=initial_failure) as source,
              self.assertLogs(level='ERROR'), TestClient(app) as client):
            try:
                self.assertTrue(blocked.wait(2))
                data = client.get(base).json()['data']
                self.assertEqual((data['sync_status'], data['items']), ('syncing', []))
                self.assertIsNone(data['updated_at'])
            finally:
                release.set()
            deadline = time.monotonic() + 2
            while client.get(base).json()['data']['sync_status'] == 'syncing' and time.monotonic() < deadline:
                time.sleep(.02)
            self.assertEqual(client.get(base).json()['data']['sync_status'], 'failed')
            source.side_effect = fetch
            client.get(base + '?refresh=1').raise_for_status()
            deadline = time.monotonic() + 2
            while client.get(base).json()['data']['sync_status'] == 'syncing' and time.monotonic() < deadline:
                time.sleep(.02)
            data = client.get(base).json()['data']
            self.assertEqual(data['sync_status'], 'idle')
            self.assertEqual([row['id'] for row in data['items']], ['recHigh'])

    def test_cards_keep_long_text_and_order_within_feishu_limits(self):
        content = '确认状态\n' + '观察数据' * 4000
        fields = {'场景名称': '测试'}
        keys = {f'photo{i}': f'img_{i}_' + 'x' * 490 for i in range(100)}
        steps = [{'text': content, 'side': 'field', 'images': list(keys)},
                 *[{'text': '完成复核', 'side': 'ecc', 'images': []} for _ in range(90)]]
        cards = disposition_cards(fields, steps, keys)
        self.assertGreater(len(cards), 1)
        rendered, photos = [], []
        for index, card in enumerate(cards, 1):
            self.assertEqual(card['schema'], '2.0')
            self.assertFalse(card['config']['enable_forward'])
            self.assertIn(f'{index}/{len(cards)}', card['header']['title']['content'])
            wire = json.dumps({'content': json.dumps(card, ensure_ascii=False)}, ensure_ascii=False)
            self.assertLess(len(wire.encode('utf-8')), 30 * 1024)
            panels = card['body']['elements'][1:]
            self.assertLess(4 + sum(2 + 2 * len(panel['elements']) for panel in panels), 200)
            for panel in panels:
                self.assertEqual(panel['tag'], 'collapsible_panel')
                for element in panel['elements']:
                    if element['tag'] == 'img':
                        self.assertTrue(element['preview'])
                        self.assertIn('**现场**', panel['header']['title']['content'])
                        photos.append(element['img_key'])
                    else:
                        rendered.append(element['text']['content'])
        self.assertEqual(''.join(rendered), content + '完成复核' * 90)
        self.assertEqual(photos, list(keys.values()))

    def test_card_roles_and_photos_follow_the_same_saved_steps_as_the_editor(self):
        from lan_bitable_template_portal.risk_inspection import digest

        raw = '1、【现场】核对 <at id=all>\n1. 保留子步骤\n2、H楼：登记\n3、记录结果'
        fields = {STEPS: raw, LINK: json.dumps({'text_hash': digest(raw), 'step_sides': ['ecc', None, 'unassigned'],
                                                'step_lines': [2, 1, 1],
                                                'groups': [['a', 'removed', 'b'], ['b', 'c'], []]})}
        photos = dict.fromkeys(['a', 'b', 'c', 'unassigned_photo'])
        steps = disposition_steps(fields, photos)
        cards = disposition_cards(fields, steps, {token: f'img_{token}' for token in ('a', 'b', 'c')})
        first, second, third = cards[0]['body']['elements'][1:]
        self.assertIn('<font color="blue">**ECC**</font>', first['header']['title']['content'])
        self.assertIn(r'\<at id=all\>', first['header']['title']['content'])
        self.assertIn('保留子步骤', first['elements'][0]['text']['content'])
        self.assertEqual([image['img_key'] for image in first['elements'][1:]], ['img_a', 'img_b'])
        self.assertEqual([image['img_key'] for image in second['elements'][1:]], ['img_c'])
        self.assertIn('**ECC**', second['header']['title']['content'])
        self.assertIn('**待分配**', third['header']['title']['content'])
        self.assertEqual(len(third['elements']), 1)
        self.assertTrue(first['expanded'])
        self.assertFalse(second['expanded'])
        fields[STEPS] = '1、【现场】校验\n2、H楼：登记'
        stale_steps = disposition_steps(fields, photos)
        self.assertEqual([step['images'] for step in stale_steps], [[], []])
        new_panel = disposition_cards(fields, stale_steps, {})[0]['body']['elements'][1]
        self.assertIn('<font color="green">**现场**</font>', new_panel['header']['title']['content'])

    def test_send_route_checks_permission_and_reuses_delivery_ids_for_fixed_recipients(self):
        from PIL import Image
        from lan_bitable_template_portal.risk_inspection import digest
        from lan_bitable_template_portal.feishu_delivery import FeishuDeliveryError
        from lan_bitable_template_portal.portal_service import BUILDING_OPEN_ID_MAP, LI_SHILONG_OPEN_ID

        session = {'user': {'open_id': 'test-user'}, 'admin': True}
        async def read_json(request, **_):
            return await request.json()
        controller = SimpleNamespace(_current_session=lambda _: session,
                                     _request_base_url=lambda _: 'http://testserver', _read_json_request=read_json)
        current = self.cloud.rows['recHigh']
        current[IMAGES].extend({'file_token': token} for token in ('photo2', 'loose'))
        current[LINK] = json.dumps({'text_hash': digest(current[STEPS]), 'groups': [['photo1', 'photo2']], 'step_sides': ['field']})
        bot = SimpleNamespace(messenger=SimpleNamespace(upload_file=AsyncMock()))
        runtime = SimpleNamespace(state_store=self.store, auth_manager=SimpleNamespace(is_admin=lambda s: s['admin']),
                                  feishu_assistant_channel=bot, service=SimpleNamespace(get_permission_directory_people=lambda: {'items': [
                                      {'open_id': 'ou_eop_fixture', 'name': '隔离接收人', 'scope_labels': ['E楼'], 'selectable': True},
                                      {'open_id': 'ou_eop_disabled', 'name': '不可用账号', 'selectable': False},
                                  ]}))
        app = FastAPI()
        install_eop_scenario_routes(app, controller, runtime)
        client = TestClient(app)
        path = '/api/eop-scenarios/recHigh/send-card'
        recipients_path = '/api/eop-scenarios/card-recipients'
        headers = {'Origin': 'http://testserver'}
        previous, delivered, attempted_photos = {}, set(), []
        fail_once = {LI_SHILONG_OPEN_ID}

        def media_fixture(_editor, token, extra, thumb):
            self.assertFalse(thumb)
            self.assertIn(token, ('photo1', 'photo2'))
            self.assertIn(token, extra)
            photo = io.BytesIO()
            Image.new('RGB', (680, 560), ('red' if token == 'photo1' else 'blue')).save(photo, 'PNG')
            return 'image/png', photo.getvalue()

        async def upload_fake(name, content, *, image):
            self.assertTrue(image)
            with Image.open(io.BytesIO(content)) as photo:
                self.assertEqual(photo.format, 'JPEG')
                self.assertEqual(photo.size, (680, 560))
                red, _, blue = photo.getpixel((0, 0))
            tag = 'red' if red > blue else 'blue'
            attempted_photos.append(tag)
            if tag == 'blue' and attempted_photos.count(tag) == 1:
                raise ValueError('fixture upload failure')
            return f'img_{tag}'

        bot.messenger.upload_file.side_effect = upload_fake

        async def send_fake(_runtime, recipient, card, *, message_uuid, expected_app_id):
            self.assertEqual(expected_app_id, 'cli_fixture')
            if recipient in previous:
                self.assertEqual(previous[recipient], (message_uuid, card))
            previous[recipient] = (message_uuid, card)
            panel = card['body']['elements'][1]
            self.assertIn('**现场**', panel['header']['title']['content'])
            self.assertEqual([(element['img_key'], element['preview']) for element in panel['elements'][1:]],
                             [('img_red', True), ('img_blue', True)])
            if recipient in fail_once:
                fail_once.remove(recipient)
                raise FeishuDeliveryError('测试暂未发送')
            delivered.add(recipient)
            return {'message_id': 'om_fixture'}

        with (patch('lan_bitable_template_portal.eop_scenario_editor.RiskCloud', return_value=self.cloud),
              patch('lan_bitable_template_portal.eop_scenario_editor.allowed_modules', return_value={'eop_scenarios'}),
              patch('lan_bitable_template_portal.module_access.profession_query', return_value={}),
              patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed': True}),
              patch('upload_event_module.services.robot_webhook.current_app_credentials', return_value=('cli_fixture', 'fixture')),
              patch('upload_event_module.services.robot_webhook.active_bot_matches', return_value=True),
              patch.object(EopEditor, 'media', media_fixture),
              patch('lan_bitable_template_portal.feishu_delivery.send_agent_message', side_effect=send_fake) as send):
            directory = client.get(recipients_path).json()['data']
            ids = directory['recipient_ids']
            custom = directory['options'][-1]['id']
            self.assertEqual(len(directory['options']), 3)
            self.assertNotIn('open_id', directory['options'][-1])
            body = {'revision': self.editor.revision(self.cloud.rows['recHigh']), 'delivery_id': 'a' * 32, 'recipient_ids': ids}
            self.assertEqual(client.post(path, headers={'Origin': 'https://outside.invalid'}, json=body).status_code, 403)
            self.assertEqual(client.put(recipients_path, headers={'Origin': 'https://outside.invalid'}, json={'recipient_ids': [custom]}).status_code, 403)
            session['admin'] = False
            self.assertEqual(client.get(recipients_path).status_code, 403)
            self.assertEqual(client.post(path, headers=headers, json=body).status_code, 403)
            session.update(admin=True, impersonation=True)
            self.assertEqual(client.post(path, headers=headers, json=body).status_code, 403)
            session.pop('impersonation')
            for invalid in ([], [custom, custom], ['ou_unknown'], [digest('ou_eop_disabled')]):
                self.assertEqual(client.put(recipients_path, headers=headers, json={'recipient_ids': invalid}).status_code, 400)
                self.assertEqual(client.post(path, headers=headers, json=body | {'recipient_ids': invalid}).status_code, 400)
            saved = client.put(recipients_path, headers=headers, json={'recipient_ids': [custom]})
            self.assertEqual(saved.json()['data']['recipient_ids'], [custom])
            self.assertEqual(client.get(recipients_path).json()['data']['recipient_ids'], [custom])
            session['user']['open_id'] = 'another-admin'
            self.assertEqual(client.get(recipients_path).json()['data']['recipient_ids'], ids)
            session['user']['open_id'] = 'test-user'
            self.assertEqual(client.post(path, headers=headers, json=body | {'revision': 'old'}).status_code, 409)
            send.assert_not_awaited()
            bot.messenger.upload_file.assert_not_awaited()
            failed = client.post(path, headers=headers, json=body)
            self.assertEqual(failed.status_code, 503)
            self.assertIn('1 张步骤照片准备失败', failed.json()['error'])
            send.assert_not_awaited()
            response = client.post(path, headers=headers, json=body).json()
            self.assertTrue(response['ok'])
            self.assertEqual(response['data']['recipients'], [
                {'id': ids[0], 'name': 'H楼值班账号', 'sent': True}, {'id': ids[1], 'name': '李世龙', 'sent': False, 'error': '测试暂未发送'},
            ])
            retry = client.post(path, headers=headers, json=body).json()
            self.assertTrue(all(result['sent'] for result in retry['data']['recipients']))
            changed = client.post(path, headers=headers, json=body | {'recipient_ids': [custom]}).json()
            self.assertEqual(changed['data']['recipients'], [{'id': custom, 'name': '隔离接收人', 'sent': True}])
            extra = [f'ou_eop_extra_{index}' for index in range(20)]
            directory_source = runtime.service.get_permission_directory_people
            runtime.service.get_permission_directory_people = lambda: {'items': [*directory_source()['items'], *(
                {'open_id': open_id, 'name': f'隔离人员 {index}', 'selectable': True} for index, open_id in enumerate(extra, 1)
            )]}
            everyone = [option['id'] for option in client.get(recipients_path).json()['data']['options']]
            self.assertEqual(len(everyone), 23)
            all_saved = client.put(recipients_path, headers=headers, json={'recipient_ids': everyone})
            self.assertEqual(all_saved.json()['data']['recipient_ids'], everyone)
            all_sent = client.post(path, headers=headers, json=body | {'recipient_ids': everyone}).json()['data']['recipients']
            self.assertEqual([item['id'] for item in all_sent if item['sent']], everyone)
        self.assertEqual(set(previous), {BUILDING_OPEN_ID_MAP['H'], LI_SHILONG_OPEN_ID, 'ou_eop_fixture', *extra})
        self.assertEqual(delivered, set(previous))
        self.assertCountEqual(attempted_photos, ['red', 'blue', 'blue'])

if __name__=='__main__':unittest.main()
