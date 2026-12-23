import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock,patch
from types import SimpleNamespace
from lan_bitable_template_portal.portal_service import MaintenancePortalService,PortalError
from lan_bitable_template_portal.state_store import LanPortalStateStore
from lan_bitable_template_portal.dingtalk_notice_time import sync_start_time


class WebEventTests(unittest.TestCase):
    def setUp(self):
        self.tmp=self.enterContext(tempfile.TemporaryDirectory())
        self.service=object.__new__(MaintenancePortalService)
        self.service._state_store=LanPortalStateStore(Path(self.tmp)/'state.sqlite3')
        self.addCleanup(self.service._state_store.shutdown_write_worker)
        self.service._recipients_for_building_codes=lambda *a,**kw:('D',['test-recipient'],'')
        self.request={'scope':'D','work_type':'event','notice_type':'事件通告','action':'start','manual':True,
            'manual_id':'manual_event_test','record_id':'manual_event_test','operation_id':'web_event_test',
            'title':'D楼隔离验证事件','content':'隔离测试概述','impact':'隔离测试影响','progress':'隔离测试进展',
            'time_str':'2026-11-05 09:00','event_source':'巡检发现','level':'I3','specialty':'电气','building_codes':['D']}

    def test_pasted_event_autofill_uses_explicit_fields_without_guessing(self):
        from lan_bitable_template_portal.event_notice_web import parse_event_metadata
        text=('【事件通告】状态：新增\n【标题】D楼I3隔离事件\n【概述】设备告警\n'
              '【事件发生时间】2026-11-05 09:30\n【来源】BMS\n【专业】电气')
        self.assertEqual(parse_event_metadata(self.service,text,['D']),{
            'summary':'设备告警','building':'D','level':'I3','event_source':'BMS动环系统告警',
            'specialty':'电气','occurrence_time':'2026-11-05 09:30'})
        result=parse_event_metadata(self.service,'【标题】D楼和E楼事件\n【发生时间】9:30',['D','E'])
        self.assertNotIn('building',result);self.assertNotIn('occurrence_time',result)
        self.assertNotIn('building',parse_event_metadata(self.service,text,['E']))

    def test_mention_uses_actual_event_buildings_not_actor_scope(self):
        from lan_bitable_template_portal.event_notice_web import event_mention_buildings
        scopes=['D','E']
        self.assertEqual(event_mention_buildings(self.service,'【标题】D楼事件',scopes,{}, {}, []),['D'])
        self.assertEqual(event_mention_buildings(self.service,'【标题】D楼和E楼事件',scopes,{}, {}, []),['D','E'])
        self.assertEqual(event_mention_buildings(self.service,'【位置】发电机房\n【标题】E楼事件',scopes,{}, {}, []),['E'])
        self.assertEqual(event_mention_buildings(self.service,'【位置】D楼\n【标题】E楼事件',scopes,{}, {}, []),[])
        self.assertEqual(event_mention_buildings(self.service,'【标题】事件',scopes,{}, {}, []),[])
        self.assertEqual(event_mention_buildings(self.service,'【标题】D楼事件',scopes,{}, {'building':'E'}, ['building']),['E'])
        self.assertEqual(event_mention_buildings(self.service,'【标题】D楼事件',['E'],{}, {}, []),[])

    def test_api_immediate_send_fills_missing_data_and_preserves_manual_values(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from lan_bitable_template_portal.event_notice_web import install_event_notice_web
        from lan_bitable_template_portal.event_notice_delivery import EventNoticeDelivery
        store=self.service._state_store
        auth=SimpleNamespace(scope_allowed=lambda session,scope:scope=='D',
            account_profile=lambda _: {'can_delete_business':False,'modules':['event'],'scope_rules':['D']})
        async def read_json(request,max_bytes):return await request.json()
        controller=SimpleNamespace(_current_session=lambda _: {'user':{'open_id':'fixture-user'}},
            _authorized_scope_or_error=lambda session,scope:scope,_request_base_url=lambda _: 'http://testserver',
            _read_json_request=read_json)
        runtime=SimpleNamespace(service=self.service,state_store=store,auth_manager=auth)
        manager=EventNoticeDelivery(runtime)
        robot=manager.ding.save({'revision':0,'robots':[{'name':'隔离群','enabled':True,'scopes':[],'types':[],
            'webhook':'https://oapi.dingtalk.com/robot/send?access_token='+'a'*64,'secret':'SEC'+'s'*64}]})['robots'][0]
        manager.save_preference('fixture-user',[robot['id']],0)
        app=FastAPI()
        with patch('lan_bitable_template_portal.event_notice_delivery.dispatch'):
            install_event_notice_web(app,controller,runtime)
        raw='【事件通告】状态：新增\n【标题】D楼I3事件\n【概述】原文概述\n【发生时间】2026-11-05 09:30\n【来源】BMS\n【专业】电气'
        body={'scope':'D','event_id':'web_'+'a'*32,'operation_id':'1'*32,'action':'start','text':raw,
            'metadata_patch':{'summary':'人工概述'},'metadata_base':{},'manual_fields':['summary']}
        with TestClient(app) as client,patch('lan_bitable_template_portal.module_access.allowed_modules',return_value=['event']),patch('lan_bitable_template_portal.event_notice_delivery.dispatch'):
            response=client.post('/api/workbench-events/send',json=body,headers={'origin':'http://testserver'})
        self.assertEqual(response.status_code,200,response.text)
        data=response.json()['data'];self.assertEqual(data['text'],raw)
        self.assertEqual(data['metadata']['summary'],'人工概述');self.assertEqual(data['metadata']['building'],'D')
        self.assertEqual(data['metadata']['occurrence_time'],'2026-11-05 09:30')
        second='web_'+'b'*32
        manager.save_metadata(second,'fixture-user',['D'],{'summary':'上一段自动概述'},{})
        body.update(event_id=second,operation_id='2'*32,metadata_patch={},manual_fields=[],auto_fields={'summary':'上一段自动概述'})
        with TestClient(app) as client,patch('lan_bitable_template_portal.module_access.allowed_modules',return_value=['event']),patch('lan_bitable_template_portal.event_notice_delivery.dispatch'):
            response=client.post('/api/workbench-events/send',json=body,headers={'origin':'http://testserver'})
        self.assertEqual(response.status_code,200,response.text)
        self.assertEqual(response.json()['data']['metadata']['summary'],'原文概述')

    def test_event_start_update_end_use_existing_text_and_upload_without_screenshot(self):
        from lan_bitable_template_portal.server import PortalRuntime
        for action,label in [('start','新增'),('update','更新'),('end','结束')]:
            payload={**self.request,'action':action}
            if action!='start':payload.update(target_record_id='rec_event_test',record_id='rec_event_test')
            prepared=self.service.prepare_workbench_action(payload,job_id='event-test')
            self.assertIn('状态：'+label,prepared['text'])
            self.assertIn('【概述】隔离测试概述',prepared['text'])
            self.assertFalse(prepared['source_record_id'])
            self.assertEqual(prepared['extra_images'],[])
            with patch('lan_bitable_template_portal.server.external_real_write_guard',return_value={'mock_external':True,'real_write_allowed':False}):
                ok,_,_=PortalRuntime._execute_backend_prepared_upload(prepared)
            self.assertTrue(ok)

    def test_invalid_level_missing_target_and_cross_building_rejected(self):
        for changes in ({'level':'invalid'},{'action':'update'},{'building_codes':['E']}):
            with self.assertRaises(PortalError):self.service.prepare_workbench_action({**self.request,**changes},job_id='event-test')

    def event_app(self):
        from fastapi import FastAPI
        from lan_bitable_template_portal.event_notice_web import install_event_notice_web
        from lan_bitable_template_portal.event_notice_delivery import EventNoticeDelivery
        store=self.service._state_store
        auth=SimpleNamespace(scope_allowed=lambda s,c:c in ('D','E'),
            account_profile=lambda _:{'can_delete_business':False,'level':'L2','specialties':['电气'],'modules':['event']})
        async def read_json(request,max_bytes):return await request.json()
        controller=SimpleNamespace(_current_session=lambda _:{'user':{'open_id':'tester'}},
            _authorized_scope_or_error=lambda _,c:c if c in ('D','E') else self.fail('unexpected scope'),
            _request_base_url=lambda _:'http://testserver',_read_json_request=read_json,
            _get_ongoing=Mock(side_effect=AssertionError('local list must not access remote history')))
        runtime=SimpleNamespace(state_store=store,service=self.service,auth_manager=auth)
        app=FastAPI()
        install_event_notice_web(app,controller,runtime)
        self.enterContext(patch('lan_bitable_template_portal.module_access.allowed_modules',return_value=['event']))
        return app,EventNoticeDelivery(runtime),controller

    def test_rollback_api_preserves_scope_and_returns_active_list_receipt(self):
        import time
        import copy
        from fastapi.testclient import TestClient
        from lan_bitable_template_portal.event_notice_delivery import NS
        from upload_event_module.config import EVENT_NOTICE_FIELDS
        app,manager,_=self.event_app()
        self.service.clear_target_record_cache=Mock()
        manager.runtime.clear_payload_cache=Mock()
        identity='remote_recHistory'
        row=manager.new(identity,'',['D'])
        row.update(state='ended',target_record_id='recHistory',text='【事件通告】状态：结束\n【标题】D楼事件',
                   metadata={'building':'D','specialty':'电气','summary':'D楼事件'},sync_state='synced')
        manager.store.put_document(NS,identity,row)
        token=manager.public(row)['rollback_token']
        end=EVENT_NOTICE_FIELDS['end_time']
        remote={'fields':{'机楼':'D楼','专业':'电气',end:int(time.time()*1000)}}
        def write(target,kind,fields):
            remote['fields'].update(fields)
            return True,'ok'
        with TestClient(app) as client, \
             patch('lan_bitable_template_portal.event_notice_delivery.external_real_write_guard',return_value={'real_write_allowed':True}), \
             patch('upload_event_module.services.service_registry.query_record_by_id',side_effect=lambda *a:(True,copy.deepcopy(remote))), \
             patch('upload_event_module.services.service_registry.update_bitable_record_fields',side_effect=write) as update:
            path='/api/workbench-events/rollback-end'
            body={'event_id':identity,'rollback_token':token,'scope':'D'}
            headers={'origin':'http://testserver'}
            self.assertEqual(client.post(path,json={**body,'scope':'E'},headers=headers).status_code,409)
            update.assert_not_called()
            response=client.post(path,json=body,headers=headers)
            self.assertEqual(response.status_code,200,response.text)
            self.assertTrue(response.json()['data']['list_visible'])
            self.assertEqual(response.json()['data']['state'],'active')
            self.assertEqual(client.post(path,json=body,headers=headers).status_code,200)
            update.assert_called_once()

    def test_local_listing_one_scan_and_batched_receipts_with_scope_and_profession(self):
        from fastapi.testclient import TestClient
        from lan_bitable_template_portal.event_notice_delivery import NS,OPS
        from lan_bitable_template_portal.event_priority import NAMESPACE
        app,manager,controller=self.event_app()
        store=manager.store
        rows={};ops={}
        for i in range(120):
            event='web_'+f'{i:032x}';op=f'{i:032x}'
            row=manager.new(event,'tester',['D'] if i<100 else ['D','H'])
            row.update(operations=[op],state='active',target_record_id='rec'+str(i),
                       metadata={'specialty':'电气' if i%2==0 else '暖通'})
            rows[event]=row
            ops[op]={'operation_id':op,'intent':{'action':'start'},'state':'sent','receipts':{},'targets':[]}
        rows['remote_rec0']={**rows['web_'+'0'*32],'event_id':'remote_rec0','operations':[]}
        store.put_documents(NS,rows);store.put_documents(OPS,ops)
        with TestClient(app) as client,patch.object(store,'list_documents',wraps=store.list_documents) as scan, \
                patch.object(store,'get_document',wraps=store.get_document) as gets, \
                patch.object(store,'web_event_dependencies',wraps=store.web_event_dependencies) as batch:
            response=client.get('/api/workbench-events?local=1&scope=ALL')
        self.assertEqual(response.status_code,200,response.text)
        items=response.json()['data']['items']
        self.assertEqual({x['target_record_id'] for x in items},{'rec'+str(i) for i in range(0,100,2)})
        self.assertEqual(len(items),50)
        self.assertTrue(all(x['delivery']['state']=='sent' for x in items))
        scan.assert_called_once_with(NS);batch.assert_called_once()
        self.assertFalse(any(c.args[0] in (OPS,NAMESPACE) for c in gets.call_args_list))
        controller._get_ongoing.assert_not_called()

    def test_send_visible_receipt_precedes_blocked_worker_and_commits_metadata_once(self):
        import threading,json
        from concurrent.futures import ThreadPoolExecutor
        from fastapi.testclient import TestClient
        from lan_bitable_template_portal.event_notice_delivery import NS,OPS
        from lan_bitable_template_portal import event_notice_web
        from upload_event_module.core import parser
        app,manager,_=self.event_app()
        scope='D';event='web_'+'a'*32
        robot=manager.ding.save({'revision':0,'robots':[{'name':'离线','enabled':True,'types':[],'scopes':[],
            'webhook':'https://oapi.dingtalk.com/robot/send?access_token='+'a'*64,'secret':'SEC'+'s'*64}]})['robots'][0]
        manager.save_preference('tester',[robot['id']],0)
        accepted=threading.Event();release=threading.Event();body=[];dispatches=[]
        async def observe(scope,receive,send):
            async def observe_send(message):
                await send(message)
                if scope.get('path','').endswith('/send') and message['type']=='http.response.body':
                    body.append(json.loads(message['body']));accepted.set()
            await app(scope,receive,observe_send)
        def blocked(_):
            dispatches.append(1)
            if not release.wait(5):raise AssertionError('worker blocked response')
        request={'event_id':event,'scope':scope,'action':'start','operation_id':'1'*32,
                 'text':'【标题】D楼I2事件\n【概述】模拟\n【专业】电气','metadata_patch':{'summary':'人工摘要'},
                 'manual_fields':['summary']}
        headers={'origin':'http://testserver'}
        with TestClient(observe) as client,patch('lan_bitable_template_portal.event_notice_delivery.dispatch',blocked), \
                patch.object(event_notice_web,'parse_event_metadata',wraps=event_notice_web.parse_event_metadata) as parse, \
                patch.object(parser,'extract_event_info',wraps=parser.extract_event_info) as extract, \
                patch.object(manager.store,'enqueue_outbox_event',wraps=manager.store.enqueue_outbox_event) as enqueue, \
                patch.object(manager.store,'put_document',wraps=manager.store.put_document) as put:
            with ThreadPoolExecutor(1) as pool:
                task=pool.submit(client.post,'/api/workbench-events/send',json=request,headers=headers)
                try:
                    self.assertTrue(accepted.wait(4))
                    self.assertIs(body[0]['data']['list_visible'],True)
                    row=manager.get(event)
                    self.assertEqual(row['metadata'],{'summary':'人工摘要','building':'D','level':'I2','specialty':'电气'})
                    self.assertNotIn('list_visible',row)
                    self.assertEqual(client.get('/api/workbench-events?scope=D&local=1').json()['data']['items'][0]['event_id'],event)
                finally:release.set()
                self.assertEqual(task.result().status_code,200)
            self.assertEqual(parse.call_count,1)
            self.assertEqual(extract.call_count,1)
            enqueue.assert_called_once()
            self.assertFalse(any(c.args[0] in (NS,OPS) for c in put.call_args_list))
            self.assertEqual(len(dispatches),1)
            self.assertTrue(client.post('/api/workbench-events/send',json=request,headers=headers).json()['data']['list_visible'])
            enqueue.assert_called_once();self.assertEqual(parse.call_count,1)
            update={**request,'operation_id':'3'*32,'action':'update','text':'【专业】电气\n【进展】继续核对'}
            self.assertIs(client.post('/api/workbench-events/send',json=update,headers=headers).json()['data']['list_visible'],True)
            request.update(event_id='web_'+'b'*32,operation_id='2'*32,text='【标题】D楼I2事件\n【专业】暖通')
            self.assertIs(client.post('/api/workbench-events/send',json=request,headers=headers).json()['data']['list_visible'],False)
            self.assertEqual(len(client.get('/api/workbench-events?scope=D&local=1').json()['data']['items']),1)

    def test_focused_and_local_reads_see_qt_event_without_remote_scan(self):
        from fastapi.testclient import TestClient
        app,manager,controller=self.event_app()
        store=manager.store
        for building in ('D','E','H'):
            store.upsert_qt_active_item({'active_item_id':'rec'+building,'record_id':'rec'+building,
                'target_record_id':'rec'+building,'work_type':'event','notice_type':'事件通告',
                'building_codes':[building],'specialty':'电气','content':building+'楼隔离事件',
                'text':'【事件通告】状态：新增\n【概述】'+building+'楼隔离事件'},section='event')
        with TestClient(app) as client, patch.object(store,'list_documents',wraps=store.list_documents) as scan:
            deep=client.get('/api/workbench-events?local=1&scope=D&event_id=remote_recD')
            self.assertEqual(deep.status_code,200,deep.text)
            self.assertEqual([row['target_record_id'] for row in deep.json()['data']['items']],['recD'])
            self.assertEqual(client.get('/api/workbench-events?local=1&scope=D&event_id=remote_recE').json()['data']['items'],[])
            scan.assert_not_called()
            all_items=client.get('/api/workbench-events?local=1&scope=ALL').json()['data']['items']
            self.assertEqual({row['target_record_id'] for row in all_items},{'recD','recE'})
        controller._get_ongoing.assert_not_called()

    def test_background_import_batches_complete_history_and_keeps_local_edits(self):
        from fastapi.testclient import TestClient
        app,manager,controller=self.event_app()
        store=manager.store
        self.service._target_records_for_notice_type=Mock(return_value=[
            {'record_id':f'rec{i}', 'display_fields':{'机楼':'D楼','告警描述':f'隔离历史 {i}',
                '专业':'电气','事件发生时间':'2026-12-04 09:00'}} for i in range(402)])
        with TestClient(app) as client, patch.object(store,'latest_event_notice_texts',wraps=store.latest_event_notice_texts) as batch:
            result=client.get('/api/workbench-events?scope=D&sync=1').json()['data']
            self.assertEqual(result,{'imported':402,'warning':''})
            batch.assert_called_once()
            row=manager.get('remote_rec0')
            row['metadata']['summary']='保留人工资料'
            store.insert_web_event_history([{**row,'metadata':{'summary':'不应覆盖'}}])
            store.put_document('web_event_notices','remote_rec0',row)
            self.assertEqual(client.get('/api/workbench-events?scope=D&sync=1').json()['data']['imported'],0)
            focused=client.get('/api/workbench-events?scope=D&local=1&event_id=remote_rec0').json()['data']['items']
            self.assertEqual(focused[0]['metadata']['summary'],'保留人工资料')
            self.assertEqual(len(client.get('/api/workbench-events?scope=D&local=1').json()['data']['items']),402)
        controller._get_ongoing.assert_not_called()

    def test_i3_send_archive_local_list_qt_and_delete_with_real_business_handlers(self):
        from fastapi.testclient import TestClient
        from lan_bitable_template_portal import event_notice_delivery as delivery, server
        from lan_bitable_template_portal.server import PortalRuntime
        app,manager,_=self.event_app()
        runtime=manager.runtime
        runtime.clear_payload_cache=lambda:None
        runtime.execute_local_delete_active_item=PortalRuntime.execute_local_delete_active_item
        runtime.auth_manager.account_profile=lambda _:{'level':'L0','can_delete_business':True,'modules':['event']}
        robot=manager.ding.save({'revision':0,'robots':[{'name':'离线','enabled':True,'types':[],'scopes':[],
            'webhook':'https://oapi.dingtalk.com/robot/send?access_token='+'a'*64,'secret':'SEC'+'s'*64}]})['robots'][0]
        manager.save_preference('tester',[robot['id']],0)
        remote={};target='recShared'
        def create(kind,fields,**kw):
            self.assertFalse(remote)
            remote[target]=dict(fields)
            return True,target
        def read(record,kind):
            return True,{'record_id':record,'fields':dict(remote[record])}
        def delete(record,kind):
            del remote[record]
            return True,'ok'
        manager.ding.transport=SimpleNamespace(send=Mock(return_value={'state':'sent','reason':''}))
        self.service.clear_target_record_cache=lambda:None
        request={'scope':'D','event_id':'web_'+'a'*32,'operation_id':'a'*32,'action':'start',
                 'text':'【标题】D楼I3故障\n【概述】隔离事件\n【专业】电气'}
        headers={'origin':'http://testserver'}
        with TestClient(app) as client,patch.object(delivery,'dispatch'), \
                patch.object(delivery,'external_real_write_guard',return_value={'real_write_allowed':True}), \
                patch.object(delivery.config,'group_name_event_i3','隔离I3群'), \
                patch('upload_event_module.services.robot_webhook._find_chat_id_by_name',return_value=('oc_fixture','')), \
                patch('upload_event_module.services.robot_webhook._deliver_many',return_value=(True,'ok',[{'ok':True}])) as feishu, \
                patch('upload_event_module.services.service_registry.create_bitable_record_fields',side_effect=create) as creates, \
                patch('upload_event_module.services.service_registry.query_record_by_id',side_effect=read), \
                patch('upload_event_module.services.service_registry.update_bitable_record_fields',side_effect=AssertionError('duplicate patch')), \
                patch.object(PortalRuntime,'state_store',manager.store),patch.object(PortalRuntime,'service',self.service), \
                patch.object(self.service,'discard_deleted_ongoing_state',return_value={}), \
                patch.object(server,'external_real_write_guard',return_value={'real_write_allowed':True,'mock_external':False}), \
                patch.object(server,'query_record_by_id',side_effect=read),patch.object(server,'delete_bitable_record',side_effect=delete) as deletes:
            for _ in range(2):
                sent=client.post('/api/workbench-events/send',headers=headers,json=request)
                self.assertEqual(sent.status_code,200,sent.text)
                self.assertTrue(sent.json()['data']['list_visible'])
                manager.process_messages();manager.process_metadata()
            creates.assert_called_once();feishu.assert_called_once();manager.ding.transport.send.assert_called_once()
            url='/api/workbench-events?scope=D&local=1'
            row,=client.get(url).json()['data']['items']
            self.assertEqual((row['event_id'],row['state'],row['target_record_id']),(request['event_id'],'active',target))
            qt,=manager.store.list_visible_qt_active_items()
            self.assertEqual((qt['record_id'],qt['payload']['web_event_id'],qt['payload']['text']),(target,row['event_id'],request['text']))
            for _ in range(2):
                result=client.post('/api/workbench-events/delete',headers=headers,json={'scope':'D','event_id':row['event_id']})
                self.assertEqual(result.status_code,200,result.text)
            self.assertEqual(client.get(url).json()['data']['items'],[])
            self.assertEqual(manager.store.list_visible_qt_active_items(),[])
            deletes.assert_called_once();self.assertFalse(remote)

    def test_public_event_routes_use_authenticated_business_allowlist(self):
        from public_access.ingress import API_ROOTS,ANONYMOUS,DENIED
        self.assertIn('workbench-events',API_ROOTS)
        self.assertIn('dingtalk-notices',API_ROOTS)
        self.assertNotIn(('GET','/api/workbench-events'),ANONYMOUS)
        self.assertNotIn(('GET','/api/dingtalk-notices'),ANONYMOUS)
        self.assertIn('/api/qt/',DENIED)

    def test_signed_scan_is_saved_with_feishu_off_and_pipeline_reconciles_lost_create_reply(self):
        import hashlib
        import hmac
        import json
        from datetime import datetime
        from fastapi.testclient import TestClient
        from alarm_scan import configuration
        from alarm_scan.routes import install_alarm_scan_routes
        from lan_bitable_template_portal import event_notice_delivery as delivery
        from upload_event_module.config import EVENT_NOTICE_FIELDS

        app,manager,_=self.event_app()
        config_path=Path(self.tmp)/'alarm'/'config.json'
        config_path.parent.mkdir()
        key='fixture-key-for-scan-registration'
        config_path.write_text(json.dumps({'enabled':True,'FEISHU_CHAT_ID':'oc_scan_fixture','SCAN_RELAY_SIGNING_KEY':key}),encoding='utf-8')
        configuration.write_feishu_send_enabled(config_path.with_name('feishu-send.json'),False)
        transport=Mock(side_effect=AssertionError('No group calls with switch disabled'))
        import httpx
        install_alarm_scan_routes(app,config_path,httpx.MockTransport(transport),archive_event=manager.register_scan)
        headers={'Origin':'http://testserver'}
        text=('【事件通告】状态：新增\n【标题】D楼I3扫码告警\n【来源】BMS系统\n【时间】2026年12月03日 15:01\n'
              '【专业】电气\n【概述】备用泵告警\n【进展】工程师正在前往查看')
        signed=json.dumps(['D',text],ensure_ascii=False,separators=(',',':')).encode()
        payload={'louhao':'D','content':text,'ts':1,'signature':hmac.new(key.encode(),signed,hashlib.sha256).hexdigest()}
        target='recScanFixture'
        remote={}
        def create(_,fields,*,client_token,**_kwargs):
            if remote:
                self.assertEqual(remote[client_token],fields)
                return True,target
            remote[client_token]=dict(fields)
            return False,'simulated lost create reply'
        def read(record,_):
            self.assertEqual(record,target)
            return True,{'record_id':record,'fields':next(iter(remote.values()))}
        manager.runtime.clear_payload_cache=Mock()
        manager.runtime.service.clear_target_record_cache=Mock()
        with patch.object(configuration,'qt_credentials',return_value=('cli_scan_fixture','fixture-password')), \
                patch.object(delivery,'external_real_write_guard',return_value={'real_write_allowed':True}), \
                patch('upload_event_module.services.service_registry.create_bitable_record_fields',side_effect=create) as creates, \
                patch('upload_event_module.services.service_registry.query_record_by_id',side_effect=read), \
                patch('upload_event_module.services.service_registry.update_bitable_record_fields',side_effect=AssertionError('unexpected rewrite')):
            with TestClient(app) as client:
                invalid=client.post('/api/alarm-scan/events',json={**payload,'louhao':'E'},headers=headers)
                self.assertEqual(invalid.status_code,403)
                self.assertEqual(manager.store.list_documents(delivery.NS),[])
                for stamp in (1,2):
                    response=client.post('/api/alarm-scan/events',json={**payload,'ts':stamp},headers=headers)
                    self.assertEqual(response.status_code,200,response.text)
                    self.assertEqual(response.json()['feishu']['status'],'disabled')
                    self.assertEqual(response.json()['archive']['status'],'pending')
                rows=client.get('/api/workbench-events?scope=D&local=1').json()['data']['items']
                row,=rows
                event_id=row['event_id']
                self.assertEqual((row['state'],row['text'],row['delivery']),('active',text,None))
                self.assertEqual(client.get('/api/workbench-events?scope=E&local=1').json()['data']['items'],[])

                manager.process_metadata()
                pending=manager.get(event_id)
                self.assertEqual(pending['sync_state'],'retry')
                self.assertEqual(manager.store.list_visible_qt_active_items(),[])
                manager.store.put_document(delivery.NS,event_id,{**pending,'sync_next_at':0})
            # A fresh manager and relay lifespan pick up the already registered event.
            restarted=delivery.EventNoticeDelivery(manager.runtime)
            restarted.process_metadata()
            with TestClient(app) as client:
                response=client.post('/api/alarm-scan/events',json={**payload,'ts':3},headers=headers)
                self.assertEqual(response.json()['archive']['status'],'synced')
                row,=client.get('/api/workbench-events?scope=D&local=1').json()['data']['items']
                self.assertEqual((row['event_id'],row['target_record_id'],row['sync_state']),(event_id,target,'synced'))
                projected,=manager.store.list_visible_qt_active_items()
                self.assertEqual((projected['record_id'],projected['payload']['web_event_id'],projected['payload']['text']),(target,event_id,text))
                messages=manager.store.list_outbox_events('qt_action')
                self.assertEqual([item['payload']['kind'] for item in messages],['active_upsert'])
                self.assertEqual(manager.store.list_outbox_events(delivery.CHANNEL),[])
            fields,=remote.values()
            self.assertEqual(fields[EVENT_NOTICE_FIELDS['building']],'D楼')
            self.assertEqual(fields[EVENT_NOTICE_FIELDS['alarm_desc']],'备用泵告警')
            expected_time=int(datetime.fromisoformat('2026-12-03T15:01:00+08:00').timestamp()*1000)
            self.assertEqual(fields[EVENT_NOTICE_FIELDS['occurrence_time']],expected_time)
            self.assertEqual(creates.call_count,2)
            self.assertEqual(creates.call_args_list[0].kwargs['client_token'],creates.call_args_list[1].kwargs['client_token'])
            transport.assert_not_called()

            robot=restarted.ding.save({'revision':0,'robots':[{'name':'隔离群','enabled':True,'types':[],'scopes':[],
                'webhook':'https://oapi.dingtalk.com/robot/send?access_token='+'a'*64,'secret':'SEC'+'s'*64}]})['robots'][0]
            restarted.save_preference('tester',[robot['id']],0)
            manual_delivery=Mock(return_value={'state':'sent','reason':''})
            restarted.ding.transport=SimpleNamespace(send=manual_delivery)
            def update(record,_kind,changes):
                self.assertEqual(record,target)
                fields.update(changes)
                return True,'ok'
            with patch.object(delivery,'dispatch'), \
                    patch('upload_event_module.services.service_registry.update_bitable_record_fields',side_effect=update), \
                    TestClient(app) as client:
                closed=client.post('/api/workbench-events/send',headers=headers,json={'scope':'D','event_id':event_id,
                    'operation_id':'e'*32,'action':'end','text':'【事件通告】状态：结束\n【标题】D楼I2扫码告警\n【进展】运行恢复'})
                self.assertEqual(closed.status_code,200,closed.text)
                restarted.process_messages()
                restarted.process_metadata()
                self.assertTrue(fields[EVENT_NOTICE_FIELDS['end_time']])
                self.assertEqual(manager.store.list_visible_qt_active_items(),[])
                client.post('/api/alarm-scan/events',json={**payload,'ts':4},headers=headers)
                ended,=client.get('/api/workbench-events?scope=D&local=1').json()['data']['items']
                self.assertEqual((ended['state'],ended['target_record_id']),('ended',target))
            manual_delivery.assert_called_once()
            transport.assert_not_called()
            self.assertEqual(len(remote),1)

    def test_receipt_time_readback_retry_never_repeats_confirmed_patch(self):
        from contextlib import nullcontext
        from upload_event_module.services.handlers import NoticePayload,get_notice_handler
        payload={'text':'【维保通告】状态：开始\n【名称】隔离测试\n【时间】2026-11-05 09:00~2026-11-05 18:00','response_time':'2026-11-05 09:00'}
        baseline=get_notice_handler('维保通告').build_create_fields(NoticePayload(**payload))['实际开始时间']
        record={'实际开始时间':baseline};writes=[]
        runtime=SimpleNamespace(service=SimpleNamespace(get_job=lambda _:{}),_notice_robot_impersonation=lambda _:nullcontext(),clear_payload_cache=lambda:None)
        operation={'operation_id':'op','operation_type':'start','target_record_id':'rec_test','result':{'robot_notice_type':'维保通告','robot_payload':payload}}
        def write(rec,kind,value):writes.append(value);record.update(value);return True,{}
        with patch('lan_bitable_template_portal.dingtalk_notice_time.query_record_by_id',side_effect=lambda *a:(True,{'fields':dict(record)})),patch('lan_bitable_template_portal.dingtalk_notice_time.update_bitable_record_fields',side_effect=write):
            self.assertEqual(sync_start_time(runtime,operation,1800000000),'synced')
            self.assertEqual(sync_start_time(runtime,operation,1800000000),'synced')
            self.assertEqual(len(writes),1)
            record['实际开始时间']=baseline+1000
            self.assertEqual(sync_start_time(runtime,operation,1800000000),'conflict')
            self.assertEqual(len(writes),1)

    def test_listing_reuses_saved_full_text_and_enforces_module_and_building(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from lan_bitable_template_portal.event_notice_web import install_event_notice_web
        service=self.service
        service._target_records_for_notice_type=lambda *a,**kw:[{'record_id':'rec_'+code,'display_fields':{'机楼':code+'楼','告警描述':code+'楼事件','事件发生时间':'2026-11-05 09:00'}} for code in ['D','E']]
        store=service._state_store
        store.begin_notice_remote_operation(operation_id='event-web',operation_type='start',request={})
        store.mark_notice_remote_operation('event-web',status='completed',target_record_id='rec_D',result={'robot_notice_type':'事件通告','robot_payload':{'text':'【事件通告】状态：新增\n【标题】D楼事件\n【概述】原概述\n【影响】原影响\n【进展】原进展'}})
        from lan_bitable_template_portal.account_policy import business_delete_denial
        auth=SimpleNamespace(scope_allowed=lambda session,scope:scope=='D',
            account_profile=lambda _: {'can_delete_business':False,'modules':['event'],'scope_rules':['D']})
        async def read_json(request,max_bytes):return await request.json()
        controller=SimpleNamespace(_current_session=lambda _: {'user':{'open_id':'fixture-user'}},
            _get_ongoing=lambda _:[],_authorized_scope_or_error=lambda session,scope:scope,
            _request_base_url=lambda _: 'http://testserver',_read_json_request=read_json)
        delete=Mock(return_value={'ok':True,'remote_deleted':True,'record_id':'rec_D'})
        runtime=SimpleNamespace(service=service,state_store=store,auth_manager=auth,execute_local_delete_active_item=delete)
        app=FastAPI()
        with patch('lan_bitable_template_portal.event_notice_delivery.dispatch'):
            install_event_notice_web(app,controller,runtime)
        @app.middleware('http')
        async def guard(request,call_next):
            denial=await business_delete_denial(request,controller,runtime)
            return denial if denial is not None else await call_next(request)
        with TestClient(app) as client,patch('lan_bitable_template_portal.module_access.allowed_modules',return_value=['event']):
            result=client.get('/api/workbench-events?scope=D').json()
            self.assertTrue(result['ok']);self.assertEqual(len(result['data']['items']),1)
            self.assertIn('原进展',result['data']['items'][0]['text'])
            self.assertTrue(result['data']['can_delete'])
            with patch('lan_bitable_template_portal.event_notice_delivery.EventNoticeDelivery.get',
                       return_value={'event_id':'remote_rec_E','access_scopes':['E']}):
                denied=client.post('/api/workbench-events/delete',json={'scope':'D','event_id':'remote_rec_E'},
                                   headers={'origin':'http://testserver'})
            self.assertEqual(denied.status_code,409,denied.text)
            delete.assert_not_called()
            response=client.post('/api/workbench-events/delete',json={'scope':'D','event_id':'remote_rec_D'},
                                 headers={'origin':'http://testserver'})
            self.assertEqual(response.status_code,200,response.text)
            self.assertEqual(delete.call_args.args[0]['data_dict']['target_record_id'],'rec_D')
        with TestClient(app) as client,patch('lan_bitable_template_portal.module_access.allowed_modules',return_value=[]):
            self.assertEqual(client.get('/api/workbench-events?scope=D').status_code,403)


if __name__=='__main__':unittest.main()
