"""Only local event stores, fake robots, fake Bitable and signed ASGI requests."""
import copy
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
sys.path.insert(0, str(Path(__file__).resolve().parent))
from lan_bitable_template_portal import alarm_automation as aa, alarm_auto_rules as rules
from lan_bitable_template_portal.alarm_auto_routes import install_alarm_auto
from lan_bitable_template_portal.event_notice_delivery import NS, OPS, CHANNEL
from lan_bitable_template_portal.portal_service import MaintenancePortalService, PortalError
from lan_bitable_template_portal.state_store import LanPortalStateStore
from upload_event_module.ui.display_state import build_notice_display_snapshot


class AlarmAutomationTests(unittest.TestCase):
    def setUp(self):
        temp=self.enterContext(tempfile.TemporaryDirectory())
        self.store=LanPortalStateStore(Path(temp)/'test.db')
        self.addCleanup(self.store.shutdown_write_worker)
        service=object.__new__(MaintenancePortalService)
        service.clear_target_record_cache=lambda:None
        service._event_source_config=lambda:('fixture','table','event_notice')
        service._event_http_client=service._write_http_client=Mock()
        service._auth_headers=lambda:{}
        self.columns={}
        service._load_raw_table_fields=lambda **kw:[{'field_name':k,'type':v} for k,v in self.columns.items()]
        service._request_payload=lambda method,url,**kw:self.columns.update({kw['json_payload']['field_name']:1})
        self.runtime=SimpleNamespace(service=service,state_store=self.store,clear_payload_cache=lambda:None)
        self.logic=aa.AlarmAutomation(self.runtime)
        self.events=self.logic.events
        self.key=secrets.token_hex(32)
        self.enterContext(patch.dict(os.environ,LIGHTHOUSE_ALARM_BRIDGE_KEY=self.key))
        for module in ('alarm_automation','event_notice_delivery'):
            self.enterContext(patch('lan_bitable_template_portal.'+module+'.external_real_write_guard',
                                    return_value={'real_write_allowed':True}))
        self.robot=self.events.ding.save({'revision':0,'robots':[{'enabled':True,'name':'测试',
            'types':['事件通告'],'scopes':['B'],'remark':'',
            'webhook':'https://oapi.dingtalk.com/robot/send?access_token='+'a'*64,
            'secret':'SEC'+'z'*64}]})['robots'][0]['id']
        self.send=Mock(return_value={'state':'sent','reason':''})
        self.events.ding.transport=SimpleNamespace(send=self.send)
        self.records={}
        registry='upload_event_module.services.service_registry.'
        def create(kind,fields,**options):
            self.records['recAlarm']=copy.deepcopy(fields)
            return True,'recAlarm'
        self.create=self.enterContext(patch(registry+'create_bitable_record_fields',side_effect=create))
        self.update=self.enterContext(patch(registry+'update_bitable_record_fields',
            side_effect=lambda rid,kind,fields: (True,self.records[rid].update(fields))))
        self.enterContext(patch(registry+'query_record_by_id',
            side_effect=lambda rid,kind:(True,{'fields':copy.deepcopy(self.records[rid])})))
        self.rule=dict(id='rule1234',name='测试',template_id=rules.DEFAULT['id'],scopes=['B'],point_mode='contains',
            point='泵',content_mode='contains',content='温度高',exclude=['演练'],alarm_levels=[5],specialty='暖通',
            event_source='BMS系统',level='I3',priority=10,mode='auto')
        self.settings=dict(revision=0,enabled=True,auto_send=True,rules=[self.rule],templates=[rules.DEFAULT],
                           routes={'B':[self.robot]},confirm_auto=True)
        self.now=time.time()-10

    def row(self, identity='1', **fields):
        return dict({'id':identity,'time':self.now-1,'level':5,'point':'B区/冷却泵',
            'table':'event_2026_12','content':'温度高','is_recover':0},**fields)

    def snapshot(self,*rows):
        self.now+=.1
        return dict(version=1,source='fixture',scope='B',sampled_at=self.now,rows=list(rows))

    def ingest(self,*rows):
        return self.logic.ingest(self.snapshot(*rows),secrets.token_hex(16))['created']

    def test_month_gap_does_not_dispatch_history_or_suppress_first_current_alarm(self):
        self.enable()
        self.ingest(self.row('before'))
        packet=dict(self.snapshot(self.row('prior')),version=2,collection_issue='month_pending')
        with patch.object(self.logic,'_process',side_effect=AssertionError('history forwarded')):
            self.assertEqual(self.logic.ingest(packet,'history')['created'],0)
        status=self.logic.status()['samples'][0]
        self.assertEqual(status['collection_issue'],'month_pending')
        self.assertEqual(status['rows'][0]['state'],'仅供核对')
        for invalid in [dict(packet,version=1),dict(packet,collection_issue='unexpected')]:
            with self.assertRaises(ValueError):
                self.logic.ingest(invalid,secrets.token_hex(16))
        self.assertEqual(self.ingest(self.row('after'),self.row('prior')),1)
        self.assertNotIn('collection_issue',self.logic.status()['samples'][0])
        self.assertEqual(self.ingest(self.row('after')),0)

    def test_month_gap_blocks_manual_send(self):
        self.observe()
        self.logic.settings(dict(self.settings,auto_send=False,revision=aa.config(self.store)['revision']),'user')
        packet=dict(self.snapshot(self.row('only')),version=2,collection_issue='month_pending')
        self.logic.ingest(packet,'test')
        row=self.logic.status()['samples'][0]['rows'][0]
        with self.assertRaisesRegex(ValueError,'上月历史'):
            self.logic.manual_send(dict(key=row['key'],preview=True,send_feishu=False,
                                        revision=aa.config(self.store)['revision']),'user')

    def observe(self):
        current=aa.config(self.store)
        if not current['enabled']:
            self.logic.set_enabled(dict(revision=current['revision'],enabled=True),'user')

    def enable(self,cfg=None):
        cfg=cfg or self.settings
        self.observe()
        self.ingest(self.row('sample'))
        sample=self.logic.status()['samples'][0]['rows'][0]
        for rule in cfg['rules']:
            self.logic.preview(dict(rule=rule,template=cfg['templates'][0],key=sample['key']),'user')
        self.logic.settings(dict(cfg,revision=aa.config(self.store)['revision']),'user')

    def auto(self):
        self.enable()
        self.assertEqual(self.ingest(self.row('baseline')),0)
        self.assertEqual(self.ingest(self.row()),1)
        return self.store.list_documents(NS)[0]['payload']

    def test_multi_point_and_keyword_modes_are_shared_by_live_and_preview(self):
        rule = rules.rule(dict(self.rule, point_mode='list', point='B区/冷却泵\nB区/输送机',
                               content_mode='all',content='温度\n高'))
        self.assertTrue(rules.matches(rule, dict(self.row(point='B区/输送机',content='轴温度偏高'),scope='B')))
        for row in (dict(point='B区/输送机2'),dict(scope='A'),dict(content='温度低'),dict(content='演练 温度高')):
            self.assertFalse(rules.matches(rule, {**self.row(),'scope':'B',**row}))
        any_rule = rules.rule(dict(rule, point_mode='any',point='冷却泵\n输送机',content_mode='any',content='温度高\n超温'))
        self.assertTrue(rules.matches(any_rule, dict(self.row(point='输送机-1',content='超温'),scope='B')))
        self.enable(dict(self.settings,rules=[rule]))
        self.assertEqual(self.ingest(self.row('base')),0)
        self.assertEqual(self.ingest(self.row('new',point='B区/输送机',content='轴温度偏高')),1)
        self.assertEqual(self.ingest(self.row('no',point='B区/输送机2')),0)
        self.assertEqual(len(self.store.list_documents(NS)),1)

    def test_scoped_template_and_empty_point_lists_do_not_expand_delivery(self):
        old=rules.rule(self.rule)
        self.assertEqual(rules.template(rules.DEFAULT),rules.DEFAULT)
        self.assertEqual(old,dict(self.rule,recover_mode='active'))
        self.assertEqual(old,rules.rule(old))
        for change in (dict(point_mode='list',point=' '),dict(content_mode='all',content='\n'),
                       dict(point_mode='list',scopes=['A','B']),dict(content_mode='list'),
                       dict(point_mode='any',point='\n'.join(map(str,range(61)))),
                       dict(point_mode='list',point='\n'.join(map(str,range(101))))):
            with self.assertRaises(ValueError):
                rules.rule(dict(self.rule,**change))
        scoped=dict(rules.DEFAULT,scopes=['A'])
        with self.assertRaisesRegex(ValueError,'楼栋'):
            self.logic.settings(dict(self.settings,enabled=False,templates=[scoped]),'user')
        with self.assertRaisesRegex(ValueError,'楼栋'):
            self.logic.replay(dict(rule=self.rule,template=scoped))
        self.assertFalse(self.store.list_documents(aa.AUTO))

    def test_replay_is_read_only_and_deduplicates_recent_observations(self):
        self.observe()
        self.ingest(self.row('1'),self.row('2',content='温度高 演练'),self.row('3',is_recover=1))
        self.ingest(self.row('1'),self.row('4',content='温度正常'))
        before=self.store.list_documents(aa.AUTO)
        body=dict(rule=self.rule,template=rules.DEFAULT)
        rows=self.logic.replay(body)['rows']
        self.assertEqual(len(rows),4)
        self.assertEqual(sum(row['matched'] for row in rows),1)
        self.assertEqual({r['reason'] for r in rows},{'','命中排除词','恢复状态不符','告警内容不符'})
        self.assertEqual(self.store.list_documents(aa.AUTO),before)
        with self.assertRaisesRegex(ValueError,'先为'):
            self.logic.settings(dict(self.settings,revision=aa.config(self.store)['revision']),'user')
        self.assertFalse(self.store.list_documents(NS))
        self.send.assert_not_called()
        self.create.assert_not_called()
        self.enable()
        cfg=dict(self.rule,id='test_new',level='I2')
        result=self.logic.replay(dict(body,rule=cfg))
        self.assertIn('同优先级规则冲突',[x['reason'] for x in result['rows']])
        self.assertFalse(self.store.list_documents(NS))

    def test_only_confirmed_starts_are_template_sources_and_admin_only(self):
        text=rules.render(self.rule,rules.DEFAULT,dict(self.row(),scope='B',trigger_value='9'))
        for i,(action,state) in enumerate([('start','sent'),('start','failed'),('update','sent')]):
            self.store.put_document(OPS,'op'+str(i),dict(intent=dict(action=action,text=text),state=state,targets=['private']))
            self.store.put_document('qt_event_delivery_operations','qt'+str(i),dict(action=action,
                command={'data_dict':{'text':text.replace('B楼','110站')}},delivery_state=state))
        self.assertIsNone(rules.extract_first(text.replace('新增','结束')))
        self.assertEqual(self.logic.first_notices('D')['items'],[])
        rows=self.logic.first_notices('')['items']
        self.assertEqual({(r['scope'],r['channel']) for r in rows},{('B','网页'),('110','Qt')})
        self.assertEqual(len(rows),2)
        for row in rows:
            self.assertNotIn('private',str(row))
            self.assertIn('{楼栋}楼{事件等级}',row['body'])
            self.assertNotIn('冷却泵',row['body'])
            rules.template(dict(rules.DEFAULT,body=row['body']))
        session={'user':{'open_id':'admin'},'impersonation':True}
        app=FastAPI()
        install_alarm_auto(app,SimpleNamespace(_require_admin_response=lambda req:(None,session)),self.runtime)
        body=dict(rule=self.rule,template=rules.DEFAULT)
        with TestClient(app) as client:
            self.assertEqual(client.get('/api/alarm-auto/firsts').status_code,403)
            self.assertEqual(client.post('/api/alarm-auto/replay',json=body).status_code,403)
            session.pop('impersonation')
            self.assertEqual(len(client.get('/api/alarm-auto/firsts?scope=B').json()['data']['items']),1)
            self.assertEqual(client.post('/api/alarm-auto/replay',json=body).status_code,403)
            self.assertEqual(client.post('/api/alarm-auto/replay',headers={'Origin':'http://testserver'},json=body).status_code,200)

    def test_another_building_trial_copy_does_not_reset_or_activate_the_original(self):
        self.enable()
        self.ingest(self.row('baseline'))
        original = aa.config(self.store)
        tpl = dict(rules.DEFAULT,id='new_asset',scopes=['A'])
        other = dict(self.rule,id='copy_new',mode='trial',scopes=['A'],template_id=tpl['id'],
                     point_mode='list',point='A区/冷却泵')
        settings = dict(self.settings,revision=original['revision'],confirm_auto=False,
                        rules=[self.rule,other],templates=[rules.DEFAULT,tpl])
        self.logic.settings(settings,'user')
        current = aa.config(self.store)
        self.assertEqual(current['routes'],original['routes'])
        self.assertEqual(current['activation'],original['activation'])
        self.assertEqual(self.ingest(self.row('new')),1)
        for i in range(2):
            packet=dict(self.snapshot(self.row(str(i),point='A区/冷却泵')),scope='A')
            self.assertEqual(self.logic.ingest(packet,secrets.token_hex(16))['created'],0)
        self.assertEqual(self.store.get_document(aa.AUTO,'scope:A')['rows'][0]['state'],'试运行')
        self.assertEqual(len(self.store.list_documents(NS)),1)

    def test_trial_only_and_rule_activation(self):
        trial=dict(self.settings,rules=[dict(self.rule,mode='trial')])
        self.logic.settings(trial,'user')
        self.assertEqual(self.ingest(self.row()),0)
        sample=self.logic.status()['samples'][0]['rows'][0]
        self.assertEqual(sample['state'],'试运行')
        with self.assertRaisesRegex(ValueError,'先为'):
            self.logic.settings(dict(self.settings,revision=1),'u')
        body=self.logic.preview(dict(rule=self.rule,template=rules.DEFAULT,key=sample['key']),'u')
        with self.assertRaisesRegex(ValueError,'先为'):
            self.logic.settings(dict(self.settings,revision=1),'other')
        with self.assertRaisesRegex(ValueError,'先为'):
            self.logic.settings(dict(self.settings,revision=1,rules=[dict(self.rule,point='冷却')]),'u')
        self.assertIn('B楼I3级事件通报',body['text'])
        self.assertFalse(self.columns)
        with self.assertRaises(ValueError):
            self.logic.settings(dict(self.settings,revision=1,confirm_auto=False),'u')
        self.logic.settings(dict(self.settings,revision=1),'u')
        self.assertEqual(self.ingest(self.row('a')),0)
        self.assertEqual(self.ingest(self.row('a'),self.row('b',content='演练 温度高'),
            self.row('c',is_recover=1),self.row('d',time=self.now-430)),0)
        self.assertFalse(self.store.list_documents(NS))
        self.assertEqual(set(self.columns),{aa.SOURCE_FIELD,aa.STATUS_FIELD})
        with self.assertRaises(ValueError):
            self.ingest(self.row(masked=1))
        with self.assertRaises(ValueError):
            self.ingest(*[self.row(str(n)) for n in range(11)])
        with self.assertRaises(PortalError):
            self.logic.settings(self.settings,'user')

    def test_dingtalk_failure_still_projects_once_and_manual_retry(self):
        row=self.auto()
        self.send.return_value={'state':'failed','reason':'模拟失败'}
        self.events.process_messages()
        self.events.process_metadata()
        self.assertEqual(self.send.call_count,1)
        self.assertEqual(self.records['recAlarm'][aa.STATUS_FIELD],'发送失败')
        self.assertNotIn('事件进展响应时间',self.records['recAlarm'])
        active=self.store.list_visible_qt_active_items()
        self.assertEqual(len(active),1)
        self.assertIn('钉钉发送失败',build_notice_display_snapshot(active[0]['payload'])['subtitle'])
        self.assertEqual(active[0]['payload']['target_record_id'],'recAlarm')
        self.send.return_value={'state':'sent','reason':''}
        self.store.put_document('dingtalk_notices','rate:'+self.robot,{'next_at':0})
        self.events.retry(row['event_id'],row['operations'][0])
        self.events.process_messages()
        self.events.process_metadata()
        self.assertEqual(self.send.call_count,2)
        self.assertEqual(self.records['recAlarm'][aa.STATUS_FIELD],'已发送')
        self.assertIn('事件进展响应时间',self.records['recAlarm'])
        self.assertEqual(self.create.call_count,1)
        self.assertEqual(self.ingest(self.row()),0)
        self.assertEqual(len(self.store.list_visible_qt_active_items()),1)

    def test_source_and_same_phenomenon_on_restart_and_after_end(self):
        row=self.auto()
        self.events.process_messages()
        self.events.process_metadata()
        op=self.store.get_document(OPS,row['operations'][0])
        self.assertEqual([t['channel'] for t in op['targets']],['dingtalk'])
        self.assertEqual(self.records['recAlarm'][aa.SOURCE_FIELD],'B/event_2026_12/1')
        self.assertEqual(self.records['recAlarm']['专业'],'暖通')
        self.assertEqual(self.records['recAlarm']['事件等级'],'I3')
        self.logic=aa.AlarmAutomation(self.runtime)
        self.assertEqual(self.ingest(self.row('2')),0)
        self.assertEqual(self.events.get(row['event_id'])['auto_count'],2)
        self.assertEqual(self.ingest(self.row('2')),0)
        self.assertEqual(self.events.get(row['event_id'])['auto_count'],2)
        self.events.process_metadata()
        projection=self.store.list_visible_qt_active_items()
        self.assertEqual(len(projection),1)
        self.assertIn('累计2次',build_notice_display_snapshot(projection[0]['payload'])['subtitle'])
        with patch.object(self.events,'get',side_effect=AssertionError('不要逐条读取回执')):
            visible=self.logic.status()['samples'][0]['rows'][0]
        self.assertEqual((visible['count'],visible['delivery'],visible['target_record_id']),(2,'已发送','recAlarm'))
        self.assertEqual(self.logic.scan('B',row['text'],self.row('2'))['event_id'],row['event_id'])
        self.assertEqual(self.logic.scan('B',row['text'])['event_id'],row['event_id'])
        self.events.save_preference('user',[self.robot],0)
        with self.assertRaisesRegex(PortalError,'原单'):
            self.events.accept('web_'+'9'*32,'1'*32,'user',['B'],'start',row['text'])
        for action in ('update','end'):
            self.store.put_document('dingtalk_notices','rate:'+self.robot,{'next_at':0})
            self.events.accept(row['event_id'],secrets.token_hex(16),'user',['B'],action,'【标题】B楼I2'+action)
            self.events.process_messages()
            self.events.process_metadata()
        self.assertEqual(self.create.call_count,1)
        self.assertEqual(self.events.get(row['event_id'])['state'],'ended')
        self.assertEqual(self.ingest(self.row('1'),self.row('2')),0)
        self.assertEqual(self.ingest(self.row('3',time=self.now)),1)
        self.assertEqual(len(self.store.list_documents(NS)),2)

    def test_transfer_web_end_queues_only_verified_record_and_reuses_qt_task(self):
        from lan_bitable_template_portal.server import PortalRuntime
        from upload_event_module.config import EVENT_NOTICE_FIELDS as fields

        class Runtime(PortalRuntime):
            state_store=self.store
            ensure_event_repair_worker=Mock()

        self.runtime.enqueue_event_repair_project=Runtime.enqueue_event_repair_project
        row=self.auto()
        self.events.process_messages()
        self.events.process_metadata()
        self.events.save_preference('user',[self.robot],0)
        queue=lambda:self.store.list_outbox_events(Runtime.event_repair_queue_channel)
        def save(transfer):
            base=self.events.get(row['event_id'])['metadata']
            self.events.save_metadata(row['event_id'],'user',['B'],{'transfer_to_overhaul':transfer},base)
            self.events.process_metadata()
        save(True)
        self.assertFalse(queue())
        self.store.put_document('dingtalk_notices','rate:'+self.robot,{'next_at':0})
        self.events.accept(row['event_id'],secrets.token_hex(16),'user',['B'],'end','【标题】B楼I2事件结束')
        self.events.process_messages()
        with patch('upload_event_module.services.service_registry.query_record_by_id',return_value=(False,{})):
            self.events.process_metadata()
        self.assertFalse(queue())
        current=self.events.get(row['event_id'])
        self.store.put_document(NS,row['event_id'],dict(current,sync_next_at=0))
        self.events.process_metadata()
        self.assertTrue(self.records['recAlarm'][fields['transfer_to_overhaul']])
        self.assertTrue(self.records['recAlarm'][fields['end_time']])
        self.assertEqual(len(queue()),1)
        job=queue()[0]['payload']
        self.assertEqual((job['event_record_id'],job['scope']),('recAlarm','B'))
        self.assertTrue(job['remote_fields']['是否转检修'])
        self.assertRegex(job['source_month'],r'^20\d\d-\d\d$')
        Runtime.enqueue_event_repair_project(**{k:v for k,v in job.items() if k!='idempotency_key'})
        self.assertEqual(len(queue()),1)
        self.assertEqual((self.create.call_count,self.send.call_count),(1,2))

    def test_transfer_after_end_does_not_replay_the_notice_or_queue_ineligible_events(self):
        from upload_event_module.config import EVENT_NOTICE_FIELDS as fields
        enqueue=self.runtime.enqueue_event_repair_project=Mock()
        row=self.auto()
        self.events.process_messages()
        self.events.process_metadata()
        self.events.save_preference('user',[self.robot],0)
        self.store.put_document('dingtalk_notices','rate:'+self.robot,{'next_at':0})
        self.events.accept(row['event_id'],secrets.token_hex(16),'user',['B'],'end','【标题】B楼I2事件结束')
        self.events.process_messages()
        self.events.process_metadata()
        enqueue.assert_not_called()
        self.events.save_metadata(row['event_id'],'user',['B'],{'transfer_to_overhaul':True},self.events.get(row['event_id'])['metadata'])
        self.events.process_metadata()
        self.assertEqual(enqueue.call_count,1)
        self.assertEqual(enqueue.call_args.kwargs['event_record_id'],'recAlarm')
        self.assertEqual((self.create.call_count,self.send.call_count),(1,2))
        ended=self.events.get(row['event_id'])
        for override in [{'是否转检修':False},{'事件发生时间':'2025-12-31 23:59'},
                         {'检修进展':'100%'},{fields['end_time']:None}]:
            self.events._enqueue_verified_repair(ended,{**self.records['recAlarm'],**override})
        self.assertEqual(enqueue.call_count,1)

    def test_uncertain_creation_reconciles_before_retry(self):
        row=self.auto()
        original=self.create.side_effect
        def lost(*args,**kwargs):
            original(*args,**kwargs)
            raise TimeoutError
        self.create.side_effect=lost
        self.events.process_metadata()
        current=self.events.get(row['event_id'])
        self.assertEqual(current['sync_state'],'retry')
        current['sync_next_at']=0
        self.store.put_document(NS,row['event_id'],current)
        self.runtime.service._request_payload=lambda *args,**kw:{'code':0,'data':{'items':[{
            'record_id':'recAlarm','fields':self.records['recAlarm']}]}}
        self.events.process_metadata()
        self.assertEqual(self.events.get(row['event_id'])['target_record_id'],'recAlarm')
        self.assertEqual(self.create.call_count,1)

    def test_mismatched_remote_source_stops_updates(self):
        row=self.auto()
        self.events.process_metadata()
        self.records['recAlarm'][aa.SOURCE_FIELD]='B/event_2026_12/other'
        self.events.process_messages()
        self.events.process_metadata()
        self.update.assert_not_called()
        self.assertEqual(self.events.get(row['event_id'])['sync_state'],'retry')
        self.assertIn('告警编号',self.events.get(row['event_id'])['sync_error'])

    def test_qt_collision_is_checked_before_any_delivery(self):
        from lan_bitable_template_portal.qt_event_delivery import MESSAGES, QtEventDelivery
        from lan_bitable_template_portal.server import PortalRuntime
        from test_event_remote_atomicity import _request
        row=self.auto()
        with patch.object(PortalRuntime,'state_store',self.store), patch.object(PortalRuntime,'service',self.runtime.service):
            command=_request('upload', operation_id='qt_notice:match',record_id='localid_1')
            command['data_dict'].update(text=row['text'].replace('【概述】','【概述】BMS报 '),buildings=['B楼'])
            with self.assertRaisesRegex(PortalError,'原单'):
                QtEventDelivery(PortalRuntime).submit(command)
        self.assertFalse(self.store.list_outbox_events(MESSAGES))
        self.assertEqual(len(self.store.list_outbox_events(CHANNEL)),1)

    def test_qr_and_custom_template_can_share_a_source_without_disclosing_an_ambiguous_id(self):
        tpl=dict(rules.DEFAULT,body=rules.DEFAULT['body'].replace('{监控对象}', '系统报警 {测点}'))
        self.settings['templates']=[tpl]
        row=self.auto()
        qr=row['text'].replace('系统报警 B区/','BMS报 ')
        self.assertEqual(self.logic.scan('B',qr)['event_id'],row['event_id'])
        self.assertEqual(self.ingest(self.row('2',time=row['auto_alarm']['time'],point='B区2/冷却泵')),1)
        self.assertEqual(self.logic.scan('B',qr)['status'],'review')
        self.assertEqual(self.logic.scan('B',qr,row['auto_alarm'])['event_id'],row['event_id'])

    def test_manual_registration_before_ingest_suppresses_automatic_copy(self):
        self.enable()
        self.ingest()
        item=self.row()
        text=rules.render(self.rule,rules.DEFAULT,dict(item,scope='B',trigger_value=''))
        with patch('lan_bitable_template_portal.event_notice_delivery._start_metadata_worker'):
            self.assertEqual(self.logic.scan('B',text)['status'],'registered')
        self.assertEqual(self.ingest(item),0)
        self.assertEqual(len(self.store.list_documents(NS)),1)
        self.assertFalse(self.store.list_outbox_events(CHANNEL))

    def test_scan_before_snapshot_then_legacy_after_recent_rows_roll_off(self):
        self.enable()
        self.ingest()
        self.now=time.time()
        item=self.row()
        text=rules.render(self.rule,rules.DEFAULT,dict(item,scope='B',trigger_value=''))
        self.assertEqual(self.logic.scan('B',text,item)['status'],'review')
        self.assertFalse(self.store.list_documents(NS))
        self.assertEqual(self.ingest(item),1)
        existing=self.logic.scan('B',text,item)
        self.assertEqual(existing['status'],'existing')
        state=self.store.get_document(aa.AUTO,'scope:B')
        self.store.put_document(aa.AUTO,'scope:B',{**state,'rows':[],'history':[]})
        self.assertEqual(self.logic.scan('B',text),existing)
        self.assertEqual(len(self.store.list_outbox_events(CHANNEL)),1)

    def test_pending_automatic_task_requires_a_current_connection(self):
        self.auto()
        os.environ.pop('LIGHTHOUSE_ALARM_BRIDGE_KEY')
        self.events.process_messages()
        self.send.assert_not_called()
        self.assertEqual(self.store.list_documents(NS)[0]['payload']['auto_delivery'],'发送失败')

    def test_cancel_and_refresh_stale_automatic_task(self):
        self.auto()
        self.ingest(self.row(is_recover=1))
        self.events.process_messages()
        self.send.assert_not_called()
        self.assertEqual(self.store.list_documents(NS)[0]['payload']['auto_delivery'],'发送失败')

    def test_expired_while_waiting_for_admission_is_not_processed(self):
        self.enable()
        self.ingest()
        payload=self.snapshot(self.row())
        stamp=payload['sampled_at']
        with patch.object(aa,'time',Mock(time=Mock(side_effect=[stamp,stamp+61]))):
            with self.assertRaisesRegex(ValueError,'快照已过期'):
                self.logic.ingest(payload,secrets.token_hex(16))
        self.assertFalse(self.store.list_outbox_events(CHANNEL))

    def test_concurrent_same_snapshot(self):
        from concurrent.futures import ThreadPoolExecutor
        self.enable()
        self.ingest()
        payload=self.snapshot(self.row())
        with ThreadPoolExecutor(2) as pool:
            results=list(pool.map(lambda _:self.logic.ingest(payload,secrets.token_hex(16)),range(2)))
        self.assertEqual(sum(r['created'] for r in results),1)
        self.assertEqual(len(self.store.list_outbox_events(CHANNEL)),1)

    def test_conflicting_and_unsafe_rules(self):
        cfg=dict(self.settings,rules=[self.rule,{**self.rule,'id':'second11','level':'I1'}])
        self.enable(cfg)
        self.ingest()
        self.assertEqual(self.ingest(self.row()),0)
        self.assertEqual(self.logic.status()['samples'][0]['rows'][0]['state'],'待核对')
        with self.assertRaises(ValueError):
            rules.template({**rules.DEFAULT,'body':rules.DEFAULT['body']+'{楼栋.__class__}'})

    def test_recovery_time_for_display_and_same_result_tie(self):
        cfg=dict(self.settings,rules=[dict(self.rule,recover_mode='all'),
            dict(self.rule,id='second11',recover_mode='all')])
        self.enable(cfg)
        self.ingest()
        recovered=self.row('r',is_recover=1,recover_time=self.now)
        self.assertEqual(self.ingest(recovered),0)
        observed=self.logic.status()['samples'][0]['rows'][0]
        self.assertEqual(observed['state'],'已恢复')
        self.assertEqual(observed['recover_time'],recovered['recover_time'])
        self.assertEqual(self.ingest(self.row('live')),1)

    def test_conflicting_recovery_is_isolated_and_uncertain_group_not_replayed(self):
        self.enable()
        self.ingest()
        self.assertEqual(self.ingest(self.row('live'), self.row('other',recover_time=self.now)),1)
        rows=self.logic.status()['samples'][0]['rows']
        self.assertEqual(next(r for r in rows if r['id']=='other')['state'],'待核对')
        self.send.return_value={'state':'uncertain','reason':'模拟响应中断'}
        self.events.process_messages()
        self.events.process_metadata()
        row=self.store.list_documents(NS)[0]['payload']
        self.assertEqual(row['auto_delivery'],'回执待核对')
        with self.assertRaises(PortalError):
            self.events.retry(row['event_id'],row['operations'][0])
        self.store.shutdown_write_worker()
        reopened=LanPortalStateStore(self.store.db_path)
        self.addCleanup(reopened.shutdown_write_worker)
        self.runtime.state_store=reopened
        restored=aa.AlarmAutomation(self.runtime)
        restored.events.ding.transport=SimpleNamespace(send=self.send)
        restored.events.process_messages()
        self.assertEqual(restored.ingest(self.snapshot(self.row('live')),secrets.token_hex(16))['created'],0)
        self.assertEqual(self.send.call_count,1)
        self.assertEqual(self.create.call_count,1)

    def test_switch_stops_parsing_and_uses_new_baseline_in_each_scope(self):
        with patch.object(rules,'snapshot',side_effect=AssertionError('paused must not parse')):
            self.assertTrue(self.logic.ingest(b'not json',secrets.token_hex(16))['paused'])
        self.assertFalse(self.store.list_documents(aa.AUTO))
        self.enable()
        self.ingest(self.row('original-baseline'))
        seen=self.store.get_document(aa.AUTO,'scope:B')
        current=aa.config(self.store)
        app=FastAPI()
        controller=SimpleNamespace(_require_admin_response=lambda req:(None,{'user':{'open_id':'other-admin'}}))
        install_alarm_auto(app,controller,self.runtime)
        with TestClient(app) as client:
            path='/api/alarm-auto/switch'
            origin={'Origin':'http://testserver'}
            body=dict(revision=current['revision'],enabled=False,rules=[])
            self.assertEqual(client.post(path,json=body).status_code,403)
            closed=client.post(path,json=body,headers=origin).json()['data']
            self.assertFalse(closed['enabled'])
            self.assertEqual(closed['rules'],current['rules'])
            self.assertEqual(client.post(path,json=body,headers=origin).status_code,409)
            self.assertEqual(self.ingest(self.row('while-paused')),0)
            self.assertEqual(self.store.get_document(aa.AUTO,'scope:B'),seen)
            resumed=client.post(path,json=dict(revision=closed['revision'],enabled=True,confirm_auto=True),
                                headers=origin).json()['data']
        self.assertTrue(resumed['enabled'])
        self.assertEqual(self.ingest(self.row('while-paused')),0)
        self.assertEqual(self.ingest(self.row('only-after-resume')),1)
        self.assertEqual(len(self.store.list_documents(NS)),1)

    def test_manual_mode_receives_and_only_sends_selected_confirmed_alarm(self):
        from upload_event_module.services import robot_webhook
        self.enable({**self.settings,'auto_send':False})
        current = aa.config(self.store)
        with_feishu = self.row('manual-i2',point='B区/冷却泵2')
        no_feishu = self.row('manual-i3')
        fallback = self.row('unmatched',point='B区/传感器',content='信号异常')
        self.assertEqual(self.ingest(with_feishu,no_feishu,fallback),0)
        self.assertEqual(len(self.logic.status()['samples'][0]['rows']),3)
        self.assertFalse(self.store.list_documents(OPS))
        keys = {row['id']:row['key'] for row in self.logic.status()['samples'][0]['rows']}
        app = FastAPI()
        controller = SimpleNamespace(_require_admin_response=lambda req:(None,{'user':{'open_id':'manual-admin'}}))
        install_alarm_auto(app,controller,self.runtime)
        route = '/api/alarm-auto/manual'
        origin = {'Origin':'http://testserver'}
        with TestClient(app) as client, patch('lan_bitable_template_portal.alarm_auto_routes.dispatch') as dispatch, \
                patch.object(robot_webhook.config,'group_name_event_i2','隔离变更群'), \
                patch.object(robot_webhook,'_find_chat_id_by_name',return_value=('oc_fixture',None)) as find, \
                patch.object(robot_webhook,'_deliver_many',return_value=(True,'',[{}])) as feishu:
            payload = dict(key=keys['manual-i2'],preview=True,revision=current['revision'],send_feishu=True,
                           details={'level':'I2'})
            self.assertEqual(client.post(route,json=payload).status_code,403)
            preview = client.post(route,json=payload,headers=origin).json()['data']
            self.assertEqual(preview['feishu'],'隔离变更群')
            self.assertIn('I2级',preview['text'])
            self.assertEqual(client.post(route,json={**payload,'preview':False},headers=origin).status_code,400)
            confirmed = {**payload,'preview':False,'confirmation':preview['confirmation']}
            sent = client.post(route,json=confirmed,headers=origin).json()['data']
            replay = client.post(route,json=confirmed,headers=origin).json()['data']
            self.assertEqual(sent['status'],'accepted')
            self.assertEqual(replay,{'status':'existing','event_id':sent['event_id']})
            dispatch.assert_called_once()
            self.events.process_messages()
            self.send.assert_called_once()
            find.assert_called_once_with('隔离变更群')
            feishu.assert_called_once()
            original = self.events.get(sent['event_id'])
            self.assertEqual((original['auto_alarm']['trigger'],original['created_by']),('manual','manual-admin'))

            for key,details in [('manual-i3',{}),('unmatched',{'level':'I3','specialty':'暖通','event_source':'BMS系统'})]:
                payload = dict(key=keys[key],preview=True,revision=current['revision'],send_feishu=False,details=details)
                preview = self.logic.manual_send(payload,'manual-admin')
                self.assertEqual(preview['feishu'],'')
                accepted = self.logic.manual_send({**payload,'preview':False,'confirmation':preview['confirmation']},'manual-admin')
                self.assertEqual(accepted['status'],'accepted')
                self.store.put_document('dingtalk_notices','rate:'+self.robot,{'next_at':0})
                self.events.process_messages()
            self.assertEqual(self.send.call_count,3)
            feishu.assert_called_once()
            self.assertEqual(len(self.store.list_documents(OPS)),3)

    def test_automatic_mode_restarts_baseline_and_can_disable_queued_feishu_only(self):
        from upload_event_module.services import robot_webhook
        self.enable({**self.settings,'auto_send':False})
        old = self.row('old')
        self.ingest(old)
        with patch.object(robot_webhook.config,'group_name_event_i3','隔离事件群'), \
                patch.object(robot_webhook,'_find_chat_id_by_name',return_value=('oc_fixture',None)), \
                patch.object(robot_webhook,'_deliver_many',return_value=(True,'',[{}])) as feishu:
            current = aa.config(self.store)
            self.logic.set_enabled(dict(revision=current['revision'],auto_send=True,auto_feishu=True,confirm_auto=True),'user')
            self.assertEqual(self.ingest(old),0)
            self.assertEqual(self.ingest(self.row('first')),1)
            self.events.process_messages()
            self.send.assert_called_once()
            feishu.assert_called_once()

            self.assertEqual(self.ingest(self.row('second',point='B区/冷却泵2')),1)
            current = aa.config(self.store)
            with patch.object(aa,'ensure_columns',side_effect=AssertionError('关闭飞书仅需写本地配置')):
                self.logic.set_enabled(dict(revision=current['revision'],auto_feishu=False),'user')
            self.store.put_document('dingtalk_notices','rate:'+self.robot,{'next_at':0})
            self.events.process_messages()
            self.assertEqual(self.send.call_count,2)
            feishu.assert_called_once()

            self.assertEqual(self.ingest(self.row('third',point='B区/冷却泵3')),1)
            current = aa.config(self.store)
            self.logic.set_enabled(dict(revision=current['revision'],auto_send=False),'user')
            self.events.process_messages()
            self.assertEqual(self.send.call_count,2)
            self.assertEqual(self.ingest(self.row('new-manual')),0)
            self.assertTrue(self.logic.status()['enabled'])

    def test_machine_ingress_validates_signature_and_admin_checks(self):
        from starlette.responses import JSONResponse
        app=FastAPI()
        controller=SimpleNamespace(_require_admin_response=lambda request:(JSONResponse({},status_code=403),{}))
        install_alarm_auto(app,controller,self.runtime)
        body=json.dumps(self.snapshot(self.row()),ensure_ascii=False).encode()
        stamp,nonce=str(int(time.time())),secrets.token_hex(16)
        sig=hmac.new(bytes.fromhex(self.key),f'{stamp}\n{nonce}\n'.encode()+body,hashlib.sha256).hexdigest()
        headers={'X-Alarm-Time':stamp,'X-Alarm-Nonce':nonce,'X-Alarm-Signature':sig}
        path='/api/alarm-auto/ingest'
        with TestClient(app,client=('127.0.0.1',6001)) as client:
            self.assertEqual(client.get('/api/alarm-auto/status').status_code,403)
            self.assertEqual(client.post(path,content=body+b' ',headers=headers).status_code,403)
            self.assertEqual(client.post(path,content=body,headers={**headers,'Origin':'https://cross.test'}).status_code,403)
            self.assertTrue(client.post(path,content=body,headers=headers).json()['data']['paused'])
            self.assertIsNone(self.store.get_document(aa.AUTO,'scope:B'))
            self.observe()
            self.assertEqual(client.post(path,content=body,headers=headers).status_code,200)
            self.assertTrue(client.post(path,content=body,headers=headers).json()['data']['duplicate'])

    def test_actual_portal_accepts_only_local_signed_snapshot_and_blocks_public_ingest(self):
        from clipflow_backend.main import FastAPIPortalController
        from lan_bitable_template_portal.server import PortalRuntime
        from public_access.ingress import MARKER, PublicGuard
        with patch.object(PortalRuntime,'state_store',self.store), patch.object(PortalRuntime,'service',self.runtime.service):
            controller=FastAPIPortalController(host='127.0.0.1',port=18766)
            controller._current_session=lambda request:None
            app=controller._build_app()
            path='/api/alarm-auto/ingest'
            raw=json.dumps(self.snapshot(self.row())).encode()
            stamp,nonce=str(int(time.time())),secrets.token_hex(16)
            signature=hmac.digest(bytes.fromhex(self.key),f'{stamp}\n{nonce}\n'.encode()+raw,'sha256').hex()
            headers={'X-Alarm-Time':stamp,'X-Alarm-Nonce':nonce,'X-Alarm-Signature':signature}
            with TestClient(app,client=('127.0.0.1',5416)) as client:
                self.assertEqual(client.post(path,headers=headers,content=raw).status_code,200)
                self.assertIn(client.get('/api/alarm-auto/status').status_code,(401,403))
                self.assertIn(client.post('/api/repair-management/parts',headers={'Origin':'http://testserver'},
                        json={'action':'list','scope':'B'}).status_code,(401,403))
            token=secrets.token_bytes(24).hex()
            guard=PublicGuard(app,token,SimpleNamespace(origin='https://mock.invalid'),controller._current_session)
            with TestClient(guard,client=('127.0.0.1',5418),base_url='https://mock.invalid') as client:
                self.assertEqual(client.get('/api/alarm-auto/peer',headers={MARKER.decode():token}).status_code,403)
                self.assertEqual(client.post(path,headers={**headers,MARKER.decode():token},content=raw).status_code,403)
