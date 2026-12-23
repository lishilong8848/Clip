import copy
import tempfile
import threading
import unittest
from contextlib import contextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from lan_bitable_template_portal.event_notice_delivery import EventNoticeDelivery,NS,OPS,CHANNEL,feishu_destination
from lan_bitable_template_portal.dingtalk_notices import DingTalkNotices
from lan_bitable_template_portal.portal_service import MaintenancePortalService,PortalError
from lan_bitable_template_portal.state_store import LanPortalStateStore
from lan_bitable_template_portal.event_priority import NAMESPACE,blockers


class EventDeliveryTests(unittest.TestCase):
    def setUp(self):
        folder=self.enterContext(tempfile.TemporaryDirectory());self.store=LanPortalStateStore(Path(folder)/'state.sqlite3')
        service=object.__new__(MaintenancePortalService);service.clear_target_record_cache=lambda:None
        self.runtime=SimpleNamespace(state_store=self.store,service=service,clear_payload_cache=lambda:None)
        self.manager=EventNoticeDelivery(self.runtime);self.calls=[]
        self.manager.ding.transport=SimpleNamespace(send=lambda token,secret,text:self.send(token,text))
        self.enterContext(patch('lan_bitable_template_portal.event_notice_delivery.dispatch'))
        self.enterContext(patch('lan_bitable_template_portal.event_notice_delivery.external_real_write_guard',return_value={'real_write_allowed':True}))
        self.enterContext(patch('lan_bitable_template_portal.event_notice_delivery.config.group_name_event_i3','测试I3群'))
        self.event='web_'+'a'*32
        self.robots=self.manager.ding.save({'revision':0,'robots':[{'name':'测试群'+c,'remark':'','enabled':True,'types':[],'scopes':[],
            'webhook':'https://oapi.dingtalk.com/robot/send?access_token='+c*64,'secret':'SEC'+'s'*64} for c in ('a','b')]})['robots']
        self.manager.save_preference('user',[r['id'] for r in self.robots],0)
    def send(self,token,text):self.calls.append((token,text));return {'state':'sent','reason':''}
    def accept(self,action='start',text=None,operation=None):
        return self.manager.accept(self.event,operation or {'start':'1','update':'2','end':'3'}[action]*32,'user',['D'],action,text or '【事件通告】状态：'+action+'\n【标题】D楼I2测试\n原文不拆分')
    def process(self):self.manager.process_messages()

    def test_no_metadata_required_raw_text_and_parallel_defaults(self):
        barrier=threading.Barrier(2,timeout=3)
        def send(token,secret,text):self.calls.append((token,text));barrier.wait();return {'state':'sent','reason':''}
        self.manager.ding.transport.send=send
        text='【事件通告】状态：新增\n【标题】D楼I2测试\n  保留空格及换行\n'
        self.accept(text=text);self.assertEqual(blockers(self.store),[])
        self.process()
        self.assertEqual(len(self.calls),2);self.assertTrue(all(call[1]==text for call in self.calls))
        self.assertEqual(self.manager.get(self.event)['metadata'],{})
        self.assertEqual(len(blockers(self.store)),1)
        self.assertEqual(self.manager.public(self.manager.get(self.event))['delivery']['state'],'sent')

    def test_bound_web_event_recovers_qt_projection_without_replaying_delivery(self):
        raw='【标题】D楼I2测试\n【概述】原文保留'
        self.accept(text=raw)
        self.process()
        row=self.manager.get(self.event)
        row.update(target_record_id='recBound',sync_state='synced')
        self.store.put_document(NS,self.event,row)
        manager=EventNoticeDelivery(self.runtime)
        with patch('upload_event_module.services.service_registry.create_bitable_record_fields') as create:
            manager.process_metadata()
            manager.process_metadata()
        items=self.store.list_visible_qt_active_items()
        self.assertEqual([(i['section'],i['payload']['target_record_id'],i['payload']['text']) for i in items],
                         [('event','recBound',raw)])
        self.assertEqual(len(self.store.list_outbox_events('qt_action')),1)
        create.assert_not_called()
        self.assertEqual(len(self.calls),2)

    def test_history_end_rollback_reuses_original_record_and_does_not_resend(self):
        from upload_event_module.config import EVENT_NOTICE_FIELDS
        self.accept();self.process()
        for action,text in [('update','【事件通告】状态：更新\n【标题】D楼I2测试\n跟进中'),
                            ('end','【事件通告】状态：结束\n【标题】D楼I2测试')]:
            self.accept(action,text=text)
            for robot in self.robots:self.store.put_document('dingtalk_notices','rate:'+robot['id'],{'next_at':0})
            self.process()
        row=self.manager.get(self.event)
        end=EVENT_NOTICE_FIELDS['end_time']
        row.update(target_record_id='recBound',sync_state='synced',metadata={'summary':'测试','building':'D','specialty':'电气'})
        self.store.put_document(NS,self.event,row)
        self.manager.project_qt(row)
        token=self.manager.public(row)['rollback_token']
        remote={'fields':{'机楼':'D楼','专业':'电气',end:int(row['ended_at']*1000)}}
        from datetime import datetime
        month=datetime.now().strftime('%Y-%m')
        snapshot_row={'record_id':'recBound','status':'已结束','end_time':'结束时间',
                      'building_codes':['D'],'raw_fields':{end:remote['fields'][end]},'display_fields':{end:'结束时间'}}
        self.store.replace_event_month_snapshot(month,[snapshot_row])
        import time
        fetch_started=time.time()
        calls=len(self.calls)
        def write(target,kind,fields):
            self.assertEqual((target,kind,fields),('recBound','事件通告',{end:None}))
            remote['fields'].update(fields)
            return False,'模拟响应丢失'
        with patch('upload_event_module.services.service_registry.query_record_by_id',side_effect=lambda *a:(True,copy.deepcopy(remote))), \
             patch('upload_event_module.services.service_registry.update_bitable_record_fields',side_effect=write) as update:
            with self.assertRaisesRegex(PortalError,'待核验'):
                self.manager.rollback_end(self.event,token,'user',['D'],authorized=lambda r:True)
            result=self.manager.rollback_end(self.event,token,'user',['D'],authorized=lambda r:True)
            again=self.manager.rollback_end(self.event,token,'user',['D'],authorized=lambda r:True)
            self.assertEqual(result['state'],'active')
            self.assertEqual(again['state'],'active')
            self.assertIn('跟进中',result['text'])
            self.assertEqual(update.call_count,1)
        self.assertEqual(len(self.calls),calls)
        self.assertEqual(self.store.get_document(OPS,'3'*32)['state'],'superseded')
        self.assertEqual([item['payload']['target_record_id'] for item in self.store.list_visible_qt_active_items()],['recBound'])
        self.assertEqual(self.store.get_document(NAMESPACE,'recBound')['state'],'active')
        self.assertEqual(self.store.get_event_month_snapshot(month)['records'][0]['status'],'处理中')
        self.store.replace_event_month_snapshot(month,[snapshot_row],fetch_started_at=fetch_started)
        self.assertEqual(self.store.get_event_month_snapshot(month)['records'][0]['end_time'],'')
        self.accept('update',operation='4'*32)

    def test_imported_history_rollback_checks_remote_scope_and_preserves_id(self):
        import time
        from upload_event_module.config import EVENT_NOTICE_FIELDS
        identity='remote_recOld'
        row=self.manager.new(identity,'',['D'])
        row.update(target_record_id='recOld',state='ended',sync_state='synced',
                   text='【事件通告】状态：结束\n【标题】D楼历史事件',
                   metadata={'summary':'历史事件','building':'D','specialty':'电气'})
        self.store.put_document(NS,identity,row)
        token=self.manager.public(row)['rollback_token']
        end=EVENT_NOTICE_FIELDS['end_time']
        remote={'fields':{'机楼':'E楼','专业':'电气',end:int(time.time()*1000)}}
        def write(target,kind,fields):
            remote['fields'].update(fields)
            return True,'ok'
        with patch('upload_event_module.services.service_registry.query_record_by_id',side_effect=lambda *a:(True,copy.deepcopy(remote))), \
             patch('upload_event_module.services.service_registry.update_bitable_record_fields',side_effect=write) as update:
            with self.assertRaisesRegex(PortalError,'楼栋或专业'):
                self.manager.rollback_end(identity,token,'user',['D'],authorized=lambda r:True)
            update.assert_not_called()
            remote['fields']['机楼']='D楼'
            result=self.manager.rollback_end(identity,token,'user',['D'],authorized=lambda r:True)
        self.assertEqual(result['target_record_id'],'recOld')
        self.assertEqual(result['state'],'active')
        self.assertIn('状态：更新',result['text'])
        self.assertEqual([item['payload']['target_record_id'] for item in self.store.list_visible_qt_active_items()],['recOld'])
        self.assertEqual(self.calls,[])

    def test_delete_recovers_after_remote_success_without_redeleting_or_reviving(self):
        from lan_bitable_template_portal import server
        from lan_bitable_template_portal.server import PortalRuntime
        self.accept();self.process()
        row=self.manager.get(self.event)
        row.update(target_record_id='recBound',sync_state='synced',metadata={'summary':'测试','building':'D'})
        self.store.put_document(NS,self.event,row)
        self.manager.project_qt(row)
        self.store.upsert_qt_active_item({'active_item_id':'other','target_record_id':'recOther','text':'同楼另一条',
            'notice_type':'事件通告','work_type':'event'},section='event')
        operation=self.store.get_document(OPS,'1'*32)
        operation['state']='pending'
        self.store.put_document(OPS,'1'*32,operation)
        service=self.runtime.service
        service._state_store=self.store
        self.runtime.execute_local_delete_active_item=PortalRuntime.execute_local_delete_active_item
        original=self.store.put_documents_atomic
        def lose_local_reply(documents):
            if documents.get((NS,self.event),{}).get('state')=='deleted':
                raise OSError('fixture local write interrupted')
            return original(documents)
        with patch.object(PortalRuntime,'state_store',self.store),patch.object(PortalRuntime,'service',service), \
                patch.object(server,'external_real_write_guard',return_value={'real_write_allowed':True,'mock_external':False}), \
                patch.object(server,'query_record_by_id',return_value=(True,{'fields':{'机楼':'D楼','告警描述':'测试'},'record_version':'1'})), \
                patch.object(server,'delete_bitable_record',return_value=(True,'ok')) as delete_remote, \
                patch.object(service,'discard_deleted_ongoing_state',return_value={}):
            with patch.object(self.store,'put_documents_atomic',side_effect=lose_local_reply):
                with self.assertRaisesRegex(OSError,'fixture'):self.manager.delete(self.event,'user')
            restarted=EventNoticeDelivery(self.runtime)
            self.assertEqual(restarted.public(restarted.get(self.event))['state'],'deleted')
            self.assertTrue(restarted.delete(self.event,'user')['deleted'])
            self.assertTrue(restarted.delete(self.event,'user')['deleted'])
            self.assertEqual(delete_remote.call_count,1)
            self.assertEqual(delete_remote.call_args.args[0],'recBound')
        self.assertEqual([r['record_id'] for r in self.store.list_visible_qt_active_items()],['recOther'])
        self.assertEqual(len(self.calls),2)

    def test_projection_notification_retry_and_web_end_use_same_qt_identity(self):
        self.accept();self.process()
        row=self.manager.get(self.event)
        row.update(target_record_id='recBound',sync_state='synced')
        self.store.put_document(NS,self.event,row)
        self.store.upsert_qt_active_item({'active_item_id':'qt-existing','target_record_id':'recBound',
            'work_type':'event','notice_type':'事件通告','text':'已有记录'},section='event')
        with patch.object(self.store,'enqueue_outbox_event',side_effect=OSError('interrupted')):
            with self.assertRaises(OSError):self.manager.project_qt(row)
        restarted=EventNoticeDelivery(self.runtime)
        restarted.process_metadata()
        self.assertEqual([i['active_item_id'] for i in self.store.list_visible_qt_active_items()],['qt-existing'])
        self.assertEqual([e['payload']['kind'] for e in self.store.list_outbox_events('qt_action')],['active_upsert'])
        self.accept('end')
        for robot in self.robots:self.store.put_document('dingtalk_notices','rate:'+robot['id'],{'next_at':0})
        self.process()
        restarted.project_qt(restarted.get(self.event))
        self.assertEqual(self.store.list_visible_qt_active_items(),[])
        self.assertEqual({e['payload']['kind'] for e in self.store.list_outbox_events('qt_action')},{'active_upsert','active_delete'})
        self.assertEqual(len(self.calls),4)

    def test_web_delete_verifies_exact_live_target_buildings_and_profession(self):
        from lan_bitable_template_portal.server import PortalRuntime
        from upload_event_module.config import EVENT_NOTICE_FIELDS
        guard={'target':'recBound','scopes':['D','E'],'professions':('电气',)}
        payload={'target_record_id':'recBound','work_type':'event','notice_type':'事件通告',
                 'scope':'ALL','_web_event_delete':guard}
        fields={EVENT_NOTICE_FIELDS['building']:'D楼',EVENT_NOTICE_FIELDS['specialty']:'电气'}
        self.assertTrue(PortalRuntime._validate_notice_delete_target(payload,fields)[0])
        for key,value in (('building','H楼'),('specialty','暖通')):
            self.assertFalse(PortalRuntime._validate_notice_delete_target(payload,
                {**fields,EVENT_NOTICE_FIELDS[key]:value})[0])
        self.assertFalse(PortalRuntime._validate_notice_delete_target({**payload,'target_record_id':'recOther'},fields)[0])

    def test_default_change_does_not_retarget_an_accepted_task(self):
        self.accept();self.manager.save_preference('user',[self.robots[1]['id']],1);self.process()
        self.assertEqual(len(self.calls),2)
        self.manager.ding.store.put_document('dingtalk_notices','rate:'+self.robots[1]['id'],{'next_at':0})
        self.accept('update');self.process();self.assertEqual(len(self.calls),3)
        self.assertTrue(self.calls[-1][0].startswith('b'))

    def test_inconsistent_event_targets_are_blocked_without_sending(self):
        self.accept()
        op=self.store.get_document(OPS,'1'*32)
        op['dingtalk_selection']=op['dingtalk_selection'][:1]
        self.store.put_document(OPS,'1'*32,op)
        self.process()
        self.assertEqual(self.calls,[])
        delivery=self.manager.public(self.manager.get(self.event))['delivery']
        self.assertEqual(delivery['state'],'failed')
        self.assertTrue(all('不一致' in target.get('reason','') for target in delivery['targets']))
        with self.assertRaises(PortalError):self.manager.retry(self.event,'1'*32)

    def test_partial_failure_does_not_prevent_first_success_priority_or_repeat_success(self):
        self.manager.ding.transport.send=lambda token,secret,text:{'state':'failed','reason':'模拟拒绝'} if token.startswith('a') else self.send(token,text)
        self.accept();self.process();self.assertEqual(len(blockers(self.store)),1)
        self.assertEqual(len(self.calls),1)
        self.manager.ding.transport.send=lambda token,secret,text:self.send(token,text)
        for r in self.robots:self.store.put_document('dingtalk_notices','rate:'+r['id'],{'next_at':0})
        self.manager.retry(self.event,'1'*32);self.process();self.assertEqual(len(self.calls),2)
        self.assertTrue(self.calls[-1][0].startswith('a'))

    def test_retry_as_failure_becomes_visible_keeps_the_task_queued(self):
        operation_id='1'*32
        self.manager.ding.transport.send=lambda token,secret,text:{'state':'failed','reason':'模拟拒绝'} if token.startswith('a') else self.send(token,text)
        self.accept()
        restarted=EventNoticeDelivery(self.runtime)
        lock=self.manager.lock
        retried=False

        @contextmanager
        def retry_when_unlocked(key,*args,**kwargs):
            nonlocal retried
            with lock(key,*args,**kwargs):
                yield
            if key=='event:'+self.event and not retried and self.store.get_document(OPS,operation_id)['state']=='failed':
                retried=True
                restarted.retry(self.event,operation_id)

        with patch.object(self.manager,'lock',retry_when_unlocked):
            self.process()
        self.assertTrue(retried)
        self.assertEqual(len(self.store.list_outbox_events(CHANNEL,status='pending')),1)
        restarted.ding.transport.send=lambda token,secret,text:self.send(token,text)
        for robot in self.robots:
            self.store.put_document('dingtalk_notices','rate:'+robot['id'],{'next_at':0})
        restarted.process_messages()
        self.assertEqual(self.store.get_document(OPS,operation_id)['state'],'sent')
        self.assertEqual(sorted(token[0] for token,_ in self.calls),['a','b'])

    def test_end_success_releases_only_this_event_even_when_metadata_missing(self):
        self.accept();self.process()
        other='web_'+'b'*32
        self.manager.accept(other,'4'*32,'user',['D'],'start','【标题】另一个I2事件')
        for r in self.robots:self.store.put_document('dingtalk_notices','rate:'+r['id'],{'next_at':0})
        self.process();self.assertEqual(len(blockers(self.store)),2)
        self.accept('end')
        for r in self.robots:self.store.put_document('dingtalk_notices','rate:'+r['id'],{'next_at':0})
        self.process();self.assertEqual(len(blockers(self.store)),1)
        self.assertEqual(self.manager.get(self.event)['state'],'ended')
        self.assertEqual(len(self.manager.public(self.manager.get(self.event))['missing']),6)

    def test_i3_only_feishu_and_verbatim_text_without_field_autofill(self):
        self.assertIsNone(feishu_destination('【标题】D楼I2故障\n【概述】以前为I3'))
        text='【事件通告】状态：新增\n【标题】D楼I3事件\n【概述】实际现场信息'
        self.accept(text=text)
        def feishu(kind,content,recipients,typ,identity):
            self.assertEqual(content,{'text':text});return True,'ok',[{'ok':True,'message_id':'om_test','chat_id':'oc_test'}]
        with patch('upload_event_module.services.robot_webhook._find_chat_id_by_name',return_value=('oc_test','')),patch('upload_event_module.services.robot_webhook._deliver_many',side_effect=feishu) as call:
            self.process();self.assertEqual(call.call_count,1)
        self.assertEqual(self.manager.get(self.event)['metadata'],{})

    def test_parallel_same_operation_on_different_events_cannot_overwrite_first_receipt(self):
        from concurrent.futures import ThreadPoolExecutor
        other='web_'+'b'*32
        barrier=threading.Barrier(2,timeout=5)
        enqueue=self.store.enqueue_outbox_event
        def race(*args,**kwargs):
            barrier.wait()
            return enqueue(*args,**kwargs)
        def submit(identity):
            try:return self.manager.accept(identity,'1'*32,'user',['D'],'start','【标题】D楼I2事件')['event_id']
            except PortalError:return None
        with patch.object(self.store,'enqueue_outbox_event',side_effect=race),ThreadPoolExecutor(2) as pool:
            accepted=[value for value in pool.map(submit,[self.event,other]) if value]
        self.assertEqual(len(accepted),1)
        self.assertEqual(self.store.get_document(OPS,'1'*32)['intent']['event_id'],accepted[0])
        self.assertEqual([doc['key'] for doc in self.store.list_documents(NS)],accepted)
        self.process();self.assertEqual(len(self.calls),2)

    def test_duplicate_accept_and_restart_do_not_repeat_delivery(self):
        self.accept();self.accept();self.process();self.assertEqual(len(self.calls),2)
        manager=EventNoticeDelivery(self.runtime);manager.ding.transport=self.manager.ding.transport
        manager.process_messages();self.assertEqual(len(self.calls),2)
        with self.assertRaises(PortalError):self.accept(text='不同原文')

    def test_pending_web_deliveries_stay_ordered_when_workers_start_in_reverse(self):
        first = '【标题】D楼I2测试\n【进展】首报'
        second = '【标题】D楼I2测试\n【进展】第二条'
        third = '【标题】D楼I2测试\n【进展】第三条'
        self.accept(text=first)
        self.accept('update', text=second)
        self.accept('update', text=third, operation='4' * 32)
        first_task, second_task, third_task = self.manager.claim_messages()
        self.manager.process_message_task(third_task)
        self.manager.process_message_task(second_task)
        self.assertEqual(self.calls, [])
        self.manager.process_message_task(first_task)
        self.assertEqual(len(self.calls), 2)

        # A restart keeps the queued operations and their original sequence.
        restarted = EventNoticeDelivery(self.runtime)
        restarted.ding.transport = self.manager.ding.transport
        second_task, third_task = restarted.claim_messages()
        for robot in self.robots:
            self.store.put_document('dingtalk_notices', 'rate:' + robot['id'], {'next_at': 0})
        restarted.process_message_task(second_task)
        for robot in self.robots:
            self.store.put_document('dingtalk_notices', 'rate:' + robot['id'], {'next_at': 0})
        restarted.process_message_task(third_task)
        restarted.process_messages()
        for token in {token for token, _ in self.calls}:
            self.assertEqual([value for sent_to, value in self.calls if sent_to == token], [first, second, third])
        self.assertEqual(len(self.calls), 6)

    def test_metadata_sync_keeps_last_delivered_title_while_update_is_pending(self):
        from lan_bitable_template_portal.event_priority import send_confirmation

        self.accept(text='【事件通告】状态：新增\n【标题】D楼I2已发送标题\n【概述】隔离测试')
        self.process()
        self.accept('update', text='【事件通告】状态：更新\n【标题】D楼I2待发送标题\n【概述】隔离更新')
        records = {}

        def create(_, fields, **kwargs):
            records['rec_fixture'] = copy.deepcopy(fields)
            return True, 'rec_fixture'

        with patch('upload_event_module.services.service_registry.create_bitable_record_fields', side_effect=create), \
             patch('upload_event_module.services.service_registry.query_record_by_id',
                   side_effect=lambda record, *_: (True, {'fields': records[record]})):
            self.manager.process_metadata()

        request = {'action': 'start', 'scope': 'D', 'operation_id': 'isolated-notice'}
        warning = send_confirmation(self.store, None, None, request, None)
        self.assertIn('D楼I2已发送标题', warning['events'][0])
        for robot in self.robots:
            self.store.put_document('dingtalk_notices', 'rate:' + robot['id'], {'next_at': 0})
        self.process()
        changed = send_confirmation(self.store, None, None, request, warning['confirmation'])
        self.assertIn('D楼I2待发送标题', changed['events'][0])

    def test_closed_event_blocks_new_sends_and_allows_original_end_replay(self):
        self.accept();self.process()
        for robot in self.robots:
            self.store.put_document('dingtalk_notices','rate:'+robot['id'],{'next_at':0})
        self.accept('end');self.process()
        self.assertEqual(self.accept('end')['state'],'ended')
        for action in ('update','end'):
            with self.assertRaisesRegex(PortalError,'目标事件已结束'):
                self.accept(action,operation='4'*32)
        self.assertEqual(len(self.calls),4)

    def test_qt_end_supersedes_pending_web_update_only_for_that_record(self):
        row=self.manager.new(self.event,'user',['D'])
        row.update(state='active',target_record_id='rec_closed_elsewhere')
        self.store.put_document(NS,self.event,row)
        self.accept('update')
        self.store.put_document(NAMESPACE,'rec_closed_elsewhere',{'state':'ended'})
        self.process()
        self.assertEqual(self.store.get_document(OPS,'2'*32)['state'],'superseded')
        with self.assertRaisesRegex(PortalError,'目标事件已结束'):
            self.accept('end')
        other='web_'+'b'*32
        self.manager.accept(other,'4'*32,'user',['D'],'start','【标题】D楼I2测试')
        self.process()
        self.assertEqual(len(self.calls),2)

    def test_metadata_half_filled_and_post_end_updates_only_table(self):
        self.accept();self.process()
        result=self.manager.save_metadata(self.event,'user',['D'],{'summary':'手填概述'},{})
        self.assertEqual(len(result['missing']),5)
        records={};creates=[];updates=[]
        def create(kind,fields,**kw):creates.append((copy.deepcopy(fields),kw));records['rec_meta']=copy.deepcopy(fields);return True,'rec_meta'
        def read(*args):
            fields=copy.deepcopy(records['rec_meta'])
            if '告警描述' in fields:fields['告警描述']=[{'text':fields['告警描述'],'type':'text'}]
            return True,{'fields':fields}
        def update(rec,kind,fields):updates.append(copy.deepcopy(fields));records[rec].update(fields);return True,{}
        with patch('upload_event_module.services.service_registry.create_bitable_record_fields',side_effect=create),patch('upload_event_module.services.service_registry.query_record_by_id',side_effect=read),patch('upload_event_module.services.service_registry.update_bitable_record_fields',side_effect=update):
            self.manager.process_metadata();self.assertEqual(len(creates),1)
            self.assertEqual(self.manager.get(self.event)['sync_state'],'synced')
            self.assertEqual(len(blockers(self.store)),1)
            self.accept('end')
            for r in self.robots:self.store.put_document('dingtalk_notices','rate:'+r['id'],{'next_at':0})
            self.process();self.assertFalse(blockers(self.store))
            count=len(self.calls)
            self.manager.save_metadata(self.event,'user',['D'],{'summary':'结束后补充完整概述','building':'D'},{'summary':'手填概述','building':''})
            self.manager.process_metadata();self.assertEqual(len(creates),1);self.assertEqual(len(self.calls),count)
            self.assertEqual(records['rec_meta']['告警描述'],'结束后补充完整概述');self.assertIn('事件结束时间',records['rec_meta'])

    def test_failed_table_upload_does_not_block_messages_or_lose_partial_fields(self):
        self.accept();self.manager.save_metadata(self.event,'user',['D'],{'summary':'保留的资料'},{})
        self.process()
        with patch('upload_event_module.services.service_registry.create_bitable_record_fields',return_value=(False,'模拟拒绝')):
            self.manager.process_metadata()
        self.assertEqual(self.manager.get(self.event)['sync_state'],'retry')
        self.accept('update')
        for r in self.robots:self.store.put_document('dingtalk_notices','rate:'+r['id'],{'next_at':0})
        self.process();self.assertEqual(len(self.calls),4)
        self.assertEqual(self.manager.get(self.event)['metadata']['summary'],'保留的资料')

    def test_existing_automatic_dates_are_not_resent_by_metadata_edits(self):
        from upload_event_module.config import EVENT_NOTICE_FIELDS
        self.accept();self.process()
        row=self.manager.get(self.event);row.update(target_record_id='rec_meta',auto_dirty=[],dirty_keys=[])
        self.store.put_document(NS,self.event,row)
        self.manager.save_metadata(self.event,'user',['D'],{'summary':'补充资料'},{})
        fields=self.manager.metadata_fields(self.manager.get(self.event))
        self.assertEqual(fields,{EVENT_NOTICE_FIELDS['alarm_desc']:'补充资料'})

    def test_failed_create_reuses_identical_body_and_token_after_restart(self):
        self.accept();self.process();calls=[]
        def create(kind,fields,**kwargs):calls.append((copy.deepcopy(fields),kwargs));return False,'暂未确认'
        with patch('upload_event_module.services.service_registry.create_bitable_record_fields',side_effect=create):
            self.manager.process_metadata()
            self.manager.save_metadata(self.event,'user',['D'],{'summary':'稍后补充'},{})
            EventNoticeDelivery(self.runtime).process_metadata()
        self.assertEqual(len(calls),2);self.assertEqual(calls[0],calls[1])

    def test_create_intent_committed_before_post_and_readback_required(self):
        self.accept()
        self.process()
        def create(kind, fields, *, client_token, **kwargs):
            intent = self.manager.get(self.event)['create_intent']
            self.assertEqual((intent['fields'], intent['client_token']), (fields, client_token))
            return True, 'recFixture'
        with patch('upload_event_module.services.service_registry.create_bitable_record_fields', side_effect=create) as posted, \
                patch('upload_event_module.services.service_registry.query_record_by_id', return_value=(False, {})):
            self.manager.process_metadata()
        posted.assert_called_once()
        event = self.manager.get(self.event)
        self.assertEqual((event['sync_state'], event['target_record_id']), ('retry', 'recFixture'))
        self.assertEqual(self.manager.public(event)['delivery']['state'], 'sent')

    def test_final_receipt_commit_failure_never_finishes_queue_or_resends_group_messages(self):
        self.accept()
        operation_id = '1' * 32
        commit = self.store.put_documents_atomic
        def interrupted(documents):
            operation = documents.get((OPS, operation_id), {})
            if operation.get('state') == 'sent':
                raise OSError('fixture final receipt commit failed')
            return commit(documents)
        with patch.object(self.store, 'put_documents_atomic', side_effect=interrupted):
            self.process()
        task, = self.store.list_outbox_events(CHANNEL, status='deferred')
        partial = self.store.get_document(OPS, operation_id)
        self.assertEqual((partial['state'], len(partial['receipts'])), ('pending', 1))
        self.store.mark_outbox_event(task['id'], 'pending', count_attempt=False)
        self.process()
        durable = self.store.get_document(OPS, operation_id)
        self.assertEqual((durable['state'], len(durable['receipts'])), ('sent', 2))
        self.assertEqual(len(self.store.list_outbox_events(CHANNEL, status='done')), 1)
        self.assertEqual(len(self.calls), 2)

    def test_metadata_conflicts_and_other_buildings_do_not_overwrite(self):
        self.manager.save_metadata(self.event,'user',['D'],{'summary':'第一份资料'},{})
        result=self.manager.save_metadata(self.event,'user',['D'],{'summary':'过期页面资料'},{})
        self.assertIn('summary',result['metadata_issues'])
        self.assertEqual(result['metadata']['summary'],'第一份资料')
        with self.assertRaises(PortalError):self.manager.save_metadata(self.event,'other',['E'],{'summary':'越权'},{})


if __name__=='__main__':unittest.main()
