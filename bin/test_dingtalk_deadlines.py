"""Isolated deadline replay. No DingTalk or Feishu transport."""
import copy
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from lan_bitable_template_portal import dingtalk_deadlines as dd
from lan_bitable_template_portal import dingtalk_inbox as chat
from lan_bitable_template_portal.portal_service import MaintenancePortalService
from lan_bitable_template_portal.state_store import LanPortalStateStore


class DeadlineTests(unittest.TestCase):
    def setUp(self):
        folder=self.enterContext(tempfile.TemporaryDirectory())
        self.store=LanPortalStateStore(Path(folder)/'state.sqlite3')
        self.addCleanup(self.store.shutdown_write_worker,timeout=2)
        self.service=object.__new__(MaintenancePortalService)
        self.service.get_permission_directory_people=Mock(return_value={'items':[
            {'name':'主管','position':'运维主管','scopes':[b],'selectable':True,'open_id':'ou_boss'+b} for b in 'AB']})
        auth=Mock()
        auth.account_profile.return_value=dict(role='admin',enabled=True,modules=['dingtalk_settings','event'])
        auth.scopes_for_open_id.return_value=['ALL']
        self.runtime=SimpleNamespace(service=self.service,state_store=self.store,auth_manager=auth)
        self.inbox=chat.Inbox(Mock(),self.runtime)
        self.inbox.connector=Mock()
        self.inbox.connector.messages.return_value=[]
        self.rule=dict(events=False,deadlines=True,publishers=['publisher'])
        self.cfg=dict(profile='profile',owner='admin',accounts={'profile':{'cid':self.rule}})
        self.store.put_document(chat.NS,'settings',self.cfg)
        self.room=dd.digest('profile','cid')
        self.start=dd.timestamp('2026-12-21 23:58:00')
        self.enterContext(patch.object(dd,'BUILDING_OPEN_ID_MAP',{'A':'ou_A','B':'ou_B'}))
        self.enterContext(patch.object(dd,'LI_SHILONG_OPEN_ID','ou_li'))
        self.enterContext(patch.object(dd,'external_real_write_guard',return_value={'real_write_allowed':True}))
        self.send=self.enterContext(patch.object(dd,'send_interactive_to_open_ids',return_value=(True,'',[])))
        self.group=self.enterContext(patch('upload_event_module.services.robot_webhook.send_interactive_to_chat_id'))

    def msg(self,mid,offset,stage=0,*,body=0,b='B',level='I3',title='空调',text=None):
        action='结束' if stage<0 else '更新' if stage else '新增'
        return dict(senderId='publisher',messageType='text',messageId=str(mid),conversationId='cid',
                    createTime=dd.formatted(self.start+offset),
                    text=f'【事件通告】状态：{action}\n【标题】EA118机房{b}楼{level}级事件通报{title}\n'
                         f'【时间】{dd.formatted(self.start+body)}\n【概述】{text or title}故障\n【进度】检查中')

    def check(self,rows,now=3500):
        return dd.check(self.inbox,self.cfg,'cid',rows,self.start+now)

    def state(self):
        return self.store.get_document(dd.NS,self.room)

    def test_all_publishers_deadline_includes_dual_role_members(self):
        self.rule.update(allPublishers=True,publishers=[],approvers=['reviewer'])
        self.store.put_document(chat.NS,'settings',self.cfg)
        self.check([dict(self.msg('a',130),senderId='reviewer'),dict(self.msg('b',150,b='A'),senderId='new')])
        self.assertTrue(self.state()['entries']['a']['late'])
        self.assertTrue(self.state()['entries']['b']['late'])

    def test_recalled_tail_and_end_do_not_advance_next_update(self):
        start,update,end=self.msg(1,30),self.msg(2,301,1),self.msg(3,315,-1)
        self.check([start,update,end])
        self.assertEqual(self.state()['active'],{})
        self.assertTrue(self.state()['entries']['2']['late'])
        for mid in ('2','3'):
            self.store.put_document(chat.RECALLS,dd.digest(self.room,mid),{'room':self.room,'mid':mid})
        self.check([start,update,end,self.msg(4,400,1)])
        state=self.state()
        self.assertEqual(state['active']['1']['stage'],1)
        self.assertEqual(state['entries']['4']['limit'],5)
        self.assertEqual(set(state['entries']),{'1','4'})
        self.assertFalse(state['closed'])
        self.assertFalse(any(j['mid']=='2' for j in state['jobs']))

    def test_limits_exact_and_one_second_beyond_for_both_levels(self):
        for level,interval in [('I2',900),('I3',1800)]:
            for late in (False,True):
                state=dict(active={},entries={},seen={},jobs=[])
                sent=0
                for i,limit in enumerate([120,300,600,interval,interval,interval,interval,interval]):
                    sent=limit+int(late)+(sent if i>=4 else 0)
                    msg=self.msg(i,sent,i,level=level)
                    dd._classify(state,str(i),msg,dd.parse(self.service,msg['text']),True)
                    entry=state['entries'][str(i)]
                    self.assertEqual(entry['stage'],i)
                    self.assertEqual(entry['late'],late,(i,level))
                    self.assertEqual(entry['base'],self.start+sent-limit-int(late))
                self.assertEqual(len(state['jobs']),8 if late else 0)

    def test_card_recovery_only_current_message_and_deduplication(self):
        first=self.msg('a',121)
        other=self.msg('b',182,title='冷却塔')
        third=self.msg('c',130,b='A',title='水泵')
        self.check([other,first,third])
        self.assertEqual(self.send.call_count,9)
        self.check([first,other,third])
        self.assertEqual(self.send.call_count,9)
        fixed=self.msg('a',121,body=1)
        self.send.reset_mock()
        self.check([fixed,other,third])
        self.check([fixed])
        self.assertEqual(self.send.call_count,3)
        self.assertEqual({c.args[1][0] for c in self.send.call_args_list},{'ou_B','ou_bossB','ou_li'})
        for call in self.send.call_args_list:
            card=call.args[0]
            text=json.dumps(card,ensure_ascii=False)
            self.assertEqual(card['header']['template'],'green')
            self.assertIn('空调',text)
            self.assertIn('23:58:00 → 12-21 23:58:01',text)
            self.assertIn(first['createTime'][5:],text)
            self.assertNotIn('冷却塔',text)
            self.assertNotIn('水泵',text)
            self.assertNotIn('昨日',text)
        self.group.assert_not_called()

    def daily(self,at='2026-12-23 09:00:00'):
        now=dd.timestamp(at)
        return dd.daily_report(self.inbox, now, dd.DAILY_CHAT)

    def test_previous_day_section_only_with_midnight_and_no_standalone_post(self):
        previous=self.msg('first',119,body=-10,title='更早')
        yesterday=self.msg('second',120,body=-2,title='昨日首报')
        update=self.msg('update',350,1,body=-2,title='昨日首报')
        self.inbox.connector.messages.return_value=[
            previous,yesterday,update,self.msg('night',86519,body=86000,title='昨日夜班'),
            self.msg('next',86520,body=86000,title='今日'),self.msg('ok',180,body=61,title='及时'),
            dict(self.msg('unknown',380,title='非授权'),senderId='unknown')]
        report=self.daily()
        self.assertTrue(dd.report_allowed(self.inbox, report, dd.DAILY_CHAT))
        self.assertFalse(dd.report_allowed(self.inbox, report, 'oc_other'))
        self.group.assert_not_called()
        text=json.dumps(report,ensure_ascii=False)
        self.assertIn('12-22 · 2 起事件，3 条通告超时',text)
        self.assertIn('00:00:00',text)
        self.assertIn('23:59:59',text)
        self.assertIn('第 1 次更新',text)
        for name in ('今日','更早','非授权','及时'):
            self.assertNotIn(name,text)
        self.send.assert_not_called()

    def test_only_selected_event_room_can_alert_or_contribute_to_daily_digest(self):
        self.cfg['accounts']['profile']['other']=copy.deepcopy(self.rule)
        self.cfg['sources']={'profile':{'event':'other'}}
        self.store.put_document(chat.NS,'settings',self.cfg)
        self.check([self.msg('wrong',125)])
        self.send.assert_not_called()
        right=dict(self.msg('right',144),conversationId='other')
        dd.check(self.inbox,self.cfg,'other',[right],self.start+200)
        self.assertEqual(self.send.call_count,3)
        self.inbox.connector.messages.reset_mock()
        self.inbox.connector.messages.return_value=[right]
        self.assertIn('1 条通告超时',self.daily()['summary'])
        self.inbox.connector.messages.assert_called_once()
        self.assertEqual(self.inbox.connector.messages.call_args.args[1],'other')

    def test_group_no_empty_or_resolved_cards(self):
        self.assertIsNone(self.daily())
        self.inbox.connector.messages.return_value=[self.msg('normal',86540,body=86500)]
        self.assertIsNone(self.daily('2026-12-24 09:00:00'))
        self.group.assert_not_called()
        self.send.assert_not_called()

    def test_incomplete_read_never_dispatches_and_legacy_delivery_skipped(self):
        self.inbox.connector.messages.side_effect=[ValueError('incomplete'),[self.msg('one',121)]]
        with self.assertRaises(ValueError):
            self.daily()
        self.assertIsNotNone(self.daily())
        for status in ('sent','uncertain','posting'):
            self.store.put_document(dd.DAILY_NS,dd.digest(dd.DAILY_CHAT,'2026-12-22'),{'status':status})
            self.assertIsNone(self.daily())
        self.group.assert_not_called()
        self.assertEqual(self.inbox.connector.messages.call_count,2)

    def test_deduplicate_across_rooms_and_only_current_day_correction(self):
        self.cfg['accounts']['profile']['other']=copy.deepcopy(self.rule)
        self.store.put_document(chat.NS,'settings',self.cfg)
        msg=self.msg('one',121)
        self.inbox.connector.messages.side_effect=[[msg],[dict(msg,messageId='other-id',conversationId='other')]]
        self.assertIn('1 起事件，1 条通告超时',self.daily()['summary'])
        self.group.assert_not_called()
        self.send.assert_not_called()

    def test_edit_changes_only_affected_stage(self):
        rows=[self.msg(i,t,i,level='I2') for i,t in enumerate([119,301,599,900,1801,2701])]
        self.check(rows)
        self.assertEqual(self.send.call_count,6)
        rows[1]=self.msg(1,301,1,level='I2',body=1)
        rows[4]=self.msg(4,1801,4,level='I2',body=1800)
        self.check(rows)
        self.assertEqual(self.send.call_count,9)
        self.assertTrue(self.state()['entries']['4']['late'])
        self.assertFalse(self.state()['entries']['1']['late'])
        self.assertIn('第 1 次更新',json.dumps(self.send.call_args.args[0],ensure_ascii=False))
        self.assertEqual(self.state()['entries']['5']['stage'],5)

    def test_reject_wrong_publisher_replies_invalid_and_past(self):
        first=self.msg(1,121)
        self.inbox.started_at=self.start+130
        self.check([first,dict(first,messageId='forged',senderId='nobody'),
                    dict(first,messageId='answer',messageType='reply'),self.msg('old',190,body=200,title='UPS')])
        self.check([self.msg(1,121,body=10)])
        self.send.assert_not_called()
        self.assertNotIn('forged',self.state()['entries'])
        self.assertIsNone(dd.body_time('【时间】2026-02-30 10:00'))
        self.assertIsNone(dd.body_time('【时间】23:55'))
        self.assertEqual(dd.body_time('【时间】2026 年12月21日23 点 58 分 07 秒；'),self.start+7)

    def test_failed_recipient_retries_original_uuid_only(self):
        msg=self.msg('x',135)
        self.send.side_effect=lambda card,ids,**kw:(ids!=['ou_B'],'',[])
        self.check([msg])
        self.assertEqual(len(self.state()['jobs']),1)
        original=next(c for c in self.send.call_args_list if c.args[1]==['ou_B'])
        self.send.side_effect=None
        self.check([msg])
        self.assertEqual(self.send.call_count,4)
        self.assertEqual(original,self.send.call_args)
        self.assertEqual(self.state()['jobs'],[])

    def test_reopen_after_an_hour_and_check_original(self):
        msg=self.msg('x',130)
        self.check([msg])
        self.inbox.started_at=self.start+4000
        self.inbox.connector.messages.return_value=[self.msg('x',130,body=20)]
        self.check([],now=4200)
        self.assertEqual(self.send.call_count,6)
        self.check([],now=4400)
        self.assertEqual(self.send.call_count,6)

    def test_polling_integration_does_not_require_group_forwarding(self):
        rows=[self.msg('a',125),self.msg('b',280,1,text='补充内容'),self.msg('c',295,-1)]
        self.inbox.connector.messages.return_value=rows
        with patch.object(chat.time,'time',return_value=self.start+400):
            self.inbox.tick()
            self.inbox.tick()
        self.assertEqual(self.send.call_count,3)
        self.assertEqual(self.state()['active'],{})
        self.assertEqual(self.state()['entries']['b']['stage'],1)
        self.assertEqual(self.inbox.status('profile')['cid']['overdue'],1)
        self.assertEqual(self.store.list_outbox_events('notice_dingtalk'),[])

    def test_campus_only_routes_explicit_buildings_once(self):
        m=self.msg('campus',121,b='',title='供电')
        m['text']=m['text'].replace('机房楼','机房园区')
        self.check([m])
        self.send.assert_not_called()
        m['text']=m['text'].replace('供电故障','园区供电故障，A、B楼出现告警')
        self.check([m])
        self.assertEqual({c.args[1][0] for c in self.send.call_args_list},
                         {'ou_A','ou_B','ou_bossA','ou_bossB','ou_li'})
        self.assertEqual(self.send.call_count,5)

    def test_permission_or_settings_change_stops_delivery(self):
        self.runtime.auth_manager.account_profile.return_value['modules']=['dingtalk_settings']
        self.check([self.msg('a',180)])
        self.send.assert_not_called()
        self.runtime.auth_manager.account_profile.return_value['modules'].append('event')
        self.rule['deadlines']=False
        self.check([self.msg('a',180)])
        self.send.assert_not_called()
