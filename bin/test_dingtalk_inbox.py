"""No real DWS, Feishu or Bitable calls."""
import copy
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from lan_bitable_template_portal import dingtalk_connector as cli, dingtalk_inbox as chat
from lan_bitable_template_portal import dingtalk_reconcile as sync, dingtalk_events as events
from lan_bitable_template_portal import dingtalk_import as importer
from lan_bitable_template_portal.event_notice_web import repair_decision
from lan_bitable_template_portal import event_notice_delivery as delivery
from lan_bitable_template_portal.portal_service import MaintenancePortalService
from lan_bitable_template_portal.state_store import LanPortalStateStore
from lan_bitable_template_portal import server
from upload_event_module.config import EVENT_NOTICE_FIELDS as fields
from upload_event_module.services import service_registry as remote


class InboxTests(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.store = LanPortalStateStore(Path(tmp) / 'state.sqlite3')
        self.addCleanup(self.store.shutdown_write_worker, timeout=2)
        self.service = object.__new__(MaintenancePortalService)
        self.service.clear_target_record_cache = Mock()
        self.runtime = SimpleNamespace(service=self.service, state_store=self.store, auth_manager=Mock(), clear_payload_cache=Mock())
        auth = self.runtime.auth_manager
        auth.account_profile.return_value = dict(enabled=True,role='admin',modules=['dingtalk_settings','event','maintenance','notice_time_edit'])
        auth.scopes_for_open_id.return_value = ['ALL']
        self.ctrl = Mock()
        self.inbox = chat.Inbox(self.ctrl,self.runtime)
        self.inbox.connector = Mock(spec=cli.Connector)
        self.inbox.connector.authenticated.return_value = True
        self.inbox.connector.group.return_value='my-id'
        self.inbox.connector.images.side_effect=cli.Connector.images
        self.inbox.connector.directory.return_value={'me':'my-id','groups':[{'id':'cid1','name':'测试群'}]}
        self.inbox.connector.members.return_value=[{'id':'owner'},{'id':'approver'}]
        self.inbox.save('admin',dict(profile='a:u',revision=0))
        self.rule = dict(time=True,approval=True,photos=True,events=True,forward=True,publishers=['owner'],approvers=['approver'])
        with patch.object(chat.time,'time',return_value=int(time.time())-600):
            self.inbox.save('admin',dict(profile='a:u',revision=1,rules={'cid1':self.rule}))
        self.worker=sync.Reconcile(self.inbox,self.inbox.config(),'cid1')
        self.manager=delivery.EventNoticeDelivery(self.runtime)
        self.now=int(time.time())-300
        self.text='【事件通告】状态：新增\n【标题】EA118_C01机房B楼I3级事件通报；\n【时间】2026年12月21日13：56分\n【来源】巡检发现；\n【概述】B-221-HUM-01温湿度显示异常；\n【进度】已通知。'
        self.guard=self.enterContext(patch.object(sync,'external_real_write_guard',return_value={'real_write_allowed':True}))
        self.enterContext(patch.object(delivery,'external_real_write_guard',return_value={'real_write_allowed':True}))
        self.enterContext(patch.object(delivery.config,'group_name_event_i3','模拟事件群'))
        self.enterContext(patch.object(delivery,'dispatch'))
        self.enterContext(patch.object(events.bot,'_find_chat_id_by_name',return_value=('oc_fixture','')))
        self.deliver_many = events.bot._deliver_many
        self.delivery=self.enterContext(patch.object(events.bot,'_deliver_many',return_value=(True,'',[{'message_id':'om_fixture','sender_app_id':'app'}])))
        self.enterContext(patch('requests.sessions.Session.request',side_effect=AssertionError('network')))
        self.cloud={}
        def create(kind, data, **kwargs):
            self.cloud.update(data)
            return True,'recEvent'
        def write(record, kind, changed):
            self.assertEqual(record,'recEvent')
            self.cloud.update(changed)
            return True,{}
        self.create=self.enterContext(patch.object(remote,'create_bitable_record_fields',side_effect=create))
        self.update=self.enterContext(patch.object(remote,'update_bitable_record_fields',side_effect=write))
        self.enterContext(patch.object(remote,'query_record_by_id',side_effect=lambda *a,**kw:(True,{'record_id':'recEvent','fields':copy.deepcopy(self.cloud)})))

    def msg(self, mid='first', offset=0, text=None):
        return dict(messageId=mid,createTime=cli.formatted(self.now+offset),text=text or self.text,sender='B楼值班',
                    senderId='owner',messageType='text',conversationId='cid1',_edits=[])

    def robot_setup(self):
        from lan_bitable_template_portal import dingtalk_ea118 as robot
        self.enterContext(patch.object(robot,'ROOM_HASH',robot._hash('cid1')))
        self.enterContext(patch.object(robot,'SENDER_HASH',robot._hash('robot_01')))
        self.enterContext(patch.object(robot.portal_service,'LI_SHILONG_OPEN_ID','ou_test_li'))
        self.assertEqual(robot.CHAT_ID,'oc_afb27caf36b3bfeea2de20bd6f955d21')
        self.enterContext(patch.object(robot,'CHAT_ID','oc_test_duty'))
        self.delivery.return_value=(True,'ok',[dict(ok=True,chat_id='oc_test_duty',message_id='om_chat')])
        self.dm=self.enterContext(patch.object(robot.bot,'send_text_to_open_ids',
            return_value=(True,'ok',[dict(ok=True,open_id='ou_test_li',message_id='om_test')])))
        self.robot=robot
        self.inbox.started_at=self.now-2
        self.raw_alarm=('## **【告警通知】**  \n  告警等级：2  \n  告警项：冷水机组故障 【基线】  \n'
                        '  告警描述：机房:EA118 楼:D 包间:D-127.EA118 机列: 机柜: 发生冷水机组故障 【基线】【基线】。，'
                        'CHL-3的系统故障状态[20201_120]:0.00(13:56:50)，，。  \n'
                        '  告警发生时间：'+cli.formatted(self.now-37)+'  \n  ###### 发送时间：'+cli.formatted(self.now-9)+'\n')
        return dict(self.msg('alarm',text=self.raw_alarm+'## **[Alert Notification]**\nAlert Level:2'),
                    sender=robot.NAME,senderId='robot_01',messageType='markdown')

    def robot_tick(self,now,*rows):
        self.inbox.connector.messages.return_value=list(rows)
        with patch.object(chat.time,'time',return_value=self.now+now):
            self.inbox.tick()
        status=self.inbox.status('a:u')['cid1']
        self.assertNotIn('error',status,status)
        return status

    def test_ea118_two_destinations_i3_and_poll_cadence(self):
        m=self.robot_setup()
        # Seed the previous checkpoint so the separate midnight history pull is not needed.
        self.store.put_document(chat.NS,'status:'+chat.digest('a:u'),{'cid1':{'at':self.now}})
        # An ID on the ordinary publisher list must not be necessary for this pinned bot.
        weather=dict(m,messageId='weather',text='## **[天气通知] 大风**')
        m['text']=self.raw_alarm+m['text']
        for offset in (1,16,31,46,61):
            self.robot_tick(offset,m,weather)
        self.assertEqual(chat.POLL_SECONDS,15)
        self.assertEqual([c.args[-1]-c.args[-2] for c in self.inbox.connector.messages.call_args_list],
                         [3600,120,120,120,3600])
        self.dm.assert_called_once()
        text,to=self.dm.call_args.args
        self.assertEqual(to,['ou_test_li'])
        self.assertTrue(text.startswith('【事件通告】状态：新增\n【标题】EA118机房D楼I3级事件通报'))
        self.assertEqual(text.splitlines()[2:],[
            '【来源】方舟平台','【时间】'+cli.formatted(self.now-37),
            '【概述】方舟报D-127-CHL-3冷水机组故障','【影响】IT业务暂无影响',
            '【进度】1、值班工程师已前往现场查看，请知晓！'])
        self.assertNotIn('基线',text)
        self.assertNotIn('Alert Level',text)
        self.assertNotIn('告警等级',text)
        self.assertEqual(self.inbox.archive.get(self.worker.room,'alarm')['_outcome'],'robot_forwarded')
        self.assertEqual(self.inbox.archive.get(self.worker.room,'weather')['text'],weather['text'])
        self.assertIsNone(self.inbox.archive.get(self.worker.room,'weather')['_outcome'])
        self.assertFalse(self.store.list_documents(delivery.NS))
        self.assertFalse(self.store.list_documents(importer.BIND))
        self.create.assert_not_called()
        self.delivery.assert_called_once()
        kind,content,recipients,mode,uid=self.delivery.call_args.args
        self.assertEqual((kind,recipients,mode),('text',['oc_test_duty'],'chat_id'))
        self.assertTrue(content['text'].startswith(text+'\n\n机器人自动转发'))
        self.assertTrue(content['text'].endswith('（钉钉发送时间：'+m['createTime'][11:16].replace(':','：')+'）'))
        self.assertNotEqual(uid,self.dm.call_args.kwargs['message_uuid'])

    def test_ea118_dws_to_feishu_transport_offline(self):
        # Exercise the real DWS adapter and Feishu routing, with only in-memory transports.
        bot=events.bot
        send_direct=bot.send_text_to_open_ids
        alarm=self.robot_setup()
        weather=dict(alarm,messageId='weather',text='## **[天气通知] 大风**')
        repeated=dict(alarm,messageId='copy',createTime=cli.formatted(self.now+15),
                      text=alarm['text'].replace('0.00(13:56:50)','0.02(13:57:05)'))
        batch=[weather,alarm,alarm]
        windows=[]
        def dws(cmd,**kwargs):
            action=cmd[1:3]
            self.assertEqual(cmd[0],'dws-fixture')
            if action==['profile','list']:
                result={'profiles':[{'profile':'a:u'}]}
            else:
                self.assertEqual(cmd[-4:],['--format','json','--profile','a:u'])
                if action==['auth','status']:
                    result=dict(authenticated=True,token_valid=True,corp_id='a',user_id='u')
                elif cmd[1:4]==['contact','user','get-self']:
                    result=dict(result=dict(orgEmployeeModel=dict(corpId='a',userId='u',openDingTalkId='me')))
                elif action==['chat','+my-groups']:
                    result=dict(complete=True,hasMore=False,groups=[dict(conversationId='cid1')])
                else:
                    self.assertEqual(action,['chat','+chat-messages'])
                    self.assertEqual(cmd[3:5],['--open-conversation-id','cid1'])
                    self.assertIn('--page-all',cmd)
                    start=cli.timestamp(cmd[cmd.index('--start')+1])
                    end=cli.timestamp(cmd[cmd.index('--end')+1])
                    windows.append(end-start)
                    result=dict(complete=True,hasMore=False,messages=batch)
            return SimpleNamespace(returncode=0,stdout=json.dumps(result).encode())

        def accept(recipient,kind,content,mode,uid):
            return bot.DeliveryAttempt('sent',receipt=dict(message_id='om_'+uid,
                chat_id=recipient if mode=='chat_id' else 'oc_private',sender_app_id='fixture'))

        sender=Mock(side_effect=accept)
        self.enterContext(patch.object(cli,'command',return_value=['dws-fixture']))
        self.enterContext(patch.object(cli.subprocess,'run',side_effect=dws))
        self.enterContext(patch.object(bot,'_AGENT_SENDER',sender))
        http=self.enterContext(patch.object(bot,'_request_json',side_effect=AssertionError('network')))
        self.enterContext(patch.object(self.robot.portal_service,'external_real_write_guard',
                                       return_value={'real_write_allowed':True}))
        self.delivery.side_effect=self.deliver_many
        self.dm.side_effect=send_direct
        ingest=self.enterContext(patch.object(events.DingEvents,'ingest'))
        writes=[self.enterContext(patch.object(remote,name)) for name in (
            'create_bitable_record','create_bitable_record_by_payload','update_bitable_record',
            'update_bitable_record_by_payload','upload_media_to_feishu')]
        self.inbox.connector=cli.Connector()
        self.addCleanup(self.inbox.connector.close)
        self.store.put_document(chat.NS,'status:'+chat.digest('a:u'),{'cid1':{'at':self.now}})
        for offset in (1,16,31,46,61):
            if offset==16:
                batch.append(repeated)
            with patch.object(chat.time,'time',return_value=self.now+offset):
                self.inbox.tick()
            self.assertFalse(self.inbox.status('a:u')['cid1'].get('error'))
        self.assertEqual(windows,[3600,120,120,120,3600])
        self.assertEqual(sender.call_count,2)
        private,group=[c.args for c in sender.call_args_list]
        self.assertEqual((private[0],private[1],private[3]),('ou_test_li','text','open_id'))
        self.assertEqual((group[0],group[1],group[3]),('oc_test_duty','text','chat_id'))
        self.assertNotEqual(private[4],group[4])
        self.assertIn('【来源】方舟平台',private[2]['text'])
        self.assertIn('【概述】方舟报D-127-CHL-3冷水机组故障',private[2]['text'])
        self.assertTrue(group[2]['text'].startswith(private[2]['text']))
        self.assertNotIn('天气通知',group[2]['text'])
        room=self.worker.room
        self.assertEqual(self.inbox.archive.get(room,'alarm')['_outcome'],'robot_forwarded')
        self.assertEqual(self.inbox.archive.get(room,'copy')['_outcome'],'robot_duplicate')
        self.assertIsNone(self.inbox.archive.get(room,'weather')['_outcome'])
        self.assertEqual(self.inbox.archive.get(room,'weather')['text'],weather['text'])
        self.assertEqual(self.inbox.archive.backlog(room),0)
        for call in [ingest,http,self.create,self.update,*writes]:
            call.assert_not_called()
        self.assertFalse(self.store.list_documents(delivery.NS))
        self.assertFalse(self.store.list_documents(importer.BIND))

    def test_ea118_summary_uses_device_not_measurements(self):
        from lan_bitable_template_portal.dingtalk_ea118 import _summary
        for item,detail,expected in [
            ('冷却泵故障','CWP-1，冷却泵故障','D-127-CWP-1冷却泵故障'),
            ('蓄电池组放电告警','蓄电池组放电告警，HVDC-162-2的电流:-70.80(13:34:40)，HVDC-162-2的电压:259.2(13:34:50)','D-127-HVDC-162-2蓄电池组放电告警'),
            ('末端精密空调故障','末端精密空调故障，CRAH-07的开关机状态:1.00(15:46:50)','D-127-CRAH-07末端精密空调故障'),
            ('UPS输入电压异常','UPS输入电压异常，UPS-101的AB_输入线电压_V:50.00(09:18:10)','D-127-UPS-101输入电压异常'),
            ('冷冻水供回水温度异常','冷冻水供回水温度异常，B区二次侧冷冻水供水温度3的温度:43.65(15:15:00)','D-127冷冻水供回水温度异常'),
            ('交流列头柜相超功耗100%','交流列头柜相超功耗100%，RPP-AC-008-B的功耗:1.00(01:30:00)','D-127-RPP-AC-008-B交流列头柜相超功耗100%'),
        ]:
            with self.subTest(item=item):
                self.assertEqual(_summary('D-127',item,detail),'方舟报'+expected)

    def test_ea118_same_time_different_assets_do_not_merge_or_repost(self):
        m=self.robot_setup()
        other=dict(m,messageId='other',text=m['text'].replace('CHL-3','CHL-4').replace('告警等级：2','告警等级：1'))
        repeated=dict(m,messageId='duplicate',text=m['text'].replace('告警等级：2','告警等级：3'))
        self.robot_tick(3,m,other,repeated)
        self.assertEqual(self.dm.call_count,2)
        self.assertEqual(len({c.kwargs['message_uuid'] for c in self.dm.call_args_list}),2)
        self.assertTrue(all('I3级' in c.args[0] for c in self.dm.call_args_list))
        self.assertEqual(self.inbox.archive.get(self.worker.room,'duplicate')['_outcome'],'robot_duplicate')
        self.robot_tick(20,dict(m,text=m['text'].replace('D-127','D-128')))
        self.assertEqual(self.dm.call_count,2)
        self.assertEqual(self.delivery.call_count,2)
        self.assertEqual(self.inbox.archive.get(self.worker.room,'alarm')['_outcome'],'robot_review')
        combined=dict(m,text=self.raw_alarm+other['text'])
        self.assertEqual(len(self.robot.drafts(combined)),2)
        self.assertIsNone(self.robot.drafts(dict(m,text=m['text'].replace('D-127','B-127'))))
        self.assertIsNone(self.robot.drafts(dict(m,text=m['text'].replace('告警发生时间','缺少时间'))))
        alternate=dict(m,text=self.raw_alarm.replace('机房:EA118 楼:D 包间:D-127.EA118 机列: 机柜: 发生',
                  '机房: EA118_C01,楼栋: B,包间: B-127.EA118、 发生CWP-1 , '))
        self.assertIn('B楼I3级',next(iter(self.robot.drafts(alternate).values())))

    def test_ea118_repost_with_new_sample_after_restart_and_new_occurrence(self):
        alarm=self.robot_setup()
        self.robot_tick(1,alarm)
        # Restart with the same SQLite file but no in-memory receipt cache.
        restarted=chat.Inbox(self.ctrl,self.runtime)
        restarted.connector=self.inbox.connector
        self.inbox=restarted
        self.inbox.started_at=self.now+5
        copy=dict(alarm,messageId='resampled',createTime=cli.formatted(self.now+10),
                  text=alarm['text'].replace('0.00(13:56:50)','-2.56(13:57:00)'))
        self.robot_tick(16,copy)
        self.assertEqual(self.inbox.archive.get(self.worker.room,'resampled')['_outcome'],'robot_duplicate')
        self.dm.assert_called_once()
        self.delivery.assert_called_once()
        new=dict(copy,messageId='next',createTime=cli.formatted(self.now+20),
                 text=copy['text'].replace(cli.formatted(self.now-37),cli.formatted(self.now+18)))
        self.robot_tick(31,copy,new)
        self.assertEqual(self.dm.call_count,2)
        self.assertEqual(self.delivery.call_count,2)
        self.assertEqual(self.inbox.archive.get(self.worker.room,'next')['_outcome'],'robot_forwarded')
        self.create.assert_not_called()
        self.update.assert_not_called()

    def test_ea118_rejects_spoofed_recalled_archived_and_disabled(self):
        m=self.robot_setup()
        recalled=dict(m,messageId='withdrawn')
        self.store.put_document(chat.RECALLS,chat.digest(self.worker.room,'withdrawn'),
                                {'room':self.worker.room,'mid':'withdrawn','status':'ignored'})
        self.robot_tick(1,recalled,dict(m,messageId='fake',senderId='owner'),
                        dict(m,messageId='archived',createTime=cli.formatted(self.now-3)),
                        dict(m,messageId='quote',quotedMessage=m),
                        dict(m,messageId='foreign',conversationId='other'),
                        dict(m,messageId='wrong_site',text=m['text'].replace('EA118','EA119')))
        self.dm.assert_not_called()
        self.inbox.connector.messages.return_value=[m]
        self.inbox.history('admin','a:u','cid1',m['createTime'][:10],True)
        self.dm.assert_not_called()
        with patch.object(chat.time,'time',return_value=self.now-5):
            self.inbox.save('admin',dict(profile='a:u',revision=2,rules={'cid1':dict(self.rule,ea118Private=False)}))
        self.robot_tick(20,m)
        self.dm.assert_not_called()
        self.create.assert_not_called()
        self.delivery.assert_not_called()

    def test_ea118_retry_only_known_non_delivery_and_skip_uncertain(self):
        m=self.robot_setup()
        self.dm.side_effect=[(False,'',[{'failure_kind':'not_sent'}]), self.dm.return_value,TimeoutError()]
        self.robot_tick(1,m)
        self.assertEqual(self.inbox.archive.get(self.worker.room,'alarm')['_outcome'],'robot_pending')
        self.robot_tick(5,m)
        self.assertEqual(self.dm.call_count,1)
        self.robot_tick(17,m)
        self.assertEqual(self.dm.call_count,2)
        self.assertEqual(self.dm.call_args_list[0].kwargs,self.dm.call_args_list[1].kwargs)
        other=dict(m,messageId='unconfirmed',text=m['text'].replace('CHL-3','CHL-7'))
        self.robot_tick(34,m,other)
        self.robot_tick(80,m,other)
        self.assertEqual(self.dm.call_count,3)
        self.assertEqual(self.inbox.archive.get(self.worker.room,'unconfirmed')['_outcome'],'robot_review')
        self.assertEqual(self.delivery.call_count,2)

    def test_ea118_group_retry_is_independent_and_uncertain_group_does_not_resend(self):
        m=self.robot_setup()
        self.delivery.side_effect=[(False,'',[dict(failure_kind='not_sent')]),self.delivery.return_value,
            (True,'',[dict(ok=True,chat_id='oc_other',message_id='om_other')])]
        self.robot_tick(1,m)
        self.assertEqual(self.inbox.archive.get(self.worker.room,'alarm')['_outcome'],'robot_pending')
        self.robot_tick(5,m)
        self.delivery.assert_called_once()
        self.robot_tick(17,m)
        self.dm.assert_called_once()
        self.assertEqual(self.delivery.call_count,2)
        self.assertEqual(self.delivery.call_args_list[0],self.delivery.call_args_list[1])
        self.assertEqual(self.inbox.archive.get(self.worker.room,'alarm')['_outcome'],'robot_forwarded')
        other=dict(m,messageId='unclear',text=m['text'].replace('CHL-3','CHL-6'))
        self.robot_tick(35,m,other)
        self.robot_tick(80,m,other)
        self.assertEqual(self.delivery.call_count,3)
        self.assertEqual(self.dm.call_count,2)
        self.assertEqual(self.inbox.archive.get(self.worker.room,'unclear')['_outcome'],'robot_review')
        self.create.assert_not_called()
        self.assertFalse(self.store.list_documents(importer.BIND))

    def test_ea118_previous_private_delivery_is_not_replayed_to_new_group(self):
        m=self.robot_setup()
        key,=self.robot.drafts(m)
        self.store.put_document(self.robot.NS,key,dict(mid=m['messageId'],state='sent'))
        self.robot_tick(1,m,dict(m,messageId='copy'))
        self.assertEqual(self.inbox.archive.get(self.worker.room,'alarm')['_outcome'],'robot_sent')
        self.assertEqual(self.inbox.archive.get(self.worker.room,'copy')['_outcome'],'robot_duplicate')
        self.dm.assert_not_called()
        self.delivery.assert_not_called()

    def test_ea118_dedicated_switch_works_without_enabling_event_import(self):
        m=self.robot_setup()
        with patch.object(chat.time,'time',return_value=self.now-2):
            result=self.inbox.save('admin',dict(profile='a:u',revision=2,rules={'cid1':dict(ea118Private=True)}))
        self.assertTrue(result['rules']['cid1']['ea118Private'])
        self.assertFalse(result['rules']['cid1']['events'])
        self.robot_tick(1,m)
        self.dm.assert_called_once()
        self.assertEqual(self.inbox.history('admin','a:u','cid1',m['createTime'][:10],False)['messages'][0]['outcome'],'robot_forwarded')
        with patch.object(self.robot,'ROOM_HASH','some-other-room'),self.assertRaises(cli.DingTalkError):
            self.inbox.save('admin',dict(profile='a:u',revision=3,rules={'cid1':dict(ea118Private=True)}))
        self.assertFalse(self.store.list_documents(delivery.NS))
        self.delivery.assert_called_once()
        self.create.assert_not_called()

    def test_ea118_quick_poll_then_hour_sweep_catches_delayed_alert(self):
        m=self.robot_setup()
        self.robot_tick(1)
        self.robot_tick(16)
        self.robot_tick(31)
        self.robot_tick(46)
        self.dm.assert_not_called()
        self.robot_tick(61,m)
        self.dm.assert_called_once()
        self.inbox.connector.messages.side_effect=cli.DingTalkError('incomplete')
        with patch.object(chat.time,'time',return_value=self.now+76):
            self.inbox.tick()
        self.assertEqual(self.inbox.status('a:u')['cid1']['at'],self.now+61)
        self.inbox.connector.messages.side_effect=None
        self.robot_tick(91,m)
        self.assertEqual(self.inbox.connector.messages.call_args.args[-2],self.now+91-3600)
        self.dm.assert_called_once()

    def test_auth_status_requires_selected_identity_and_explicit_failure(self):
        adapter = cli.Connector()
        with patch.object(cli, 'call') as call:
            call.return_value = dict(authenticated=True, token_valid=True, corp_id='a', user_id='u')
            self.assertIs(adapter.authenticated('a:u'), True)
            call.assert_called_once_with('auth', 'status', profile='a:u', timeout=12)
            self.assertIsNone(adapter.authenticated('other:u'))
            call.return_value = dict(authenticated=False)
            self.assertIs(adapter.authenticated('a:u'), False)
            call.return_value = dict(authenticated=True, token_valid=False, refresh_token_valid=True)
            self.assertIsNone(adapter.authenticated('a:u'))
            call.side_effect = cli.DingTalkError('群权限不足',403)
            self.assertIsNone(adapter.authenticated('a:u'))
        with patch.object(cli,'command',return_value=['dws']), patch.object(cli.subprocess,'run') as run:
            for reason, retry, expected in [('auth_refresh_failed',False,False),('forbidden',False,None),
                                             ('auth_refresh_failed',True,None),('network',True,None)]:
                error = dict(reason=reason,retryable=retry,next_retry_at=123)
                run.return_value = SimpleNamespace(returncode=1,stderr=json.dumps(dict(error=error)).encode())
                self.assertIs(adapter.authenticated('a:u'), expected)

    def auth_setup(self):
        self.enterContext(patch('lan_bitable_template_portal.dingtalk_deadlines.external_real_write_guard',
                                return_value={'mock_external': True}))
        self.enterContext(patch('lan_bitable_template_portal.portal_service.external_real_write_guard',self.guard))
        self.enterContext(patch('lan_bitable_template_portal.portal_service.BUILDING_OPEN_ID_MAP',{'H':'ou_h','B':'ou_b'}))
        self.enterContext(patch('lan_bitable_template_portal.portal_service.LI_SHILONG_OPEN_ID','ou_li'))
        self.alert = self.enterContext(patch('upload_event_module.services.robot_webhook.send_interactive_to_open_ids',
                                             return_value=(True,'',[])))
        self.connector = self.inbox.connector
        self.connector.authenticated.return_value = False
        self.connector.messages.return_value = []
        self.inbox.cache_images = Mock()

    def poll_at(self, offset):
        with patch.object(chat.time, 'time', return_value=self.now+offset):
            self.inbox.tick()

    def test_expired_profile_reminds_once_per_person_not_per_room_across_restart(self):
        self.auth_setup()
        cfg = self.inbox.config()
        cfg['accounts']['a:u']['cid2'] = self.rule
        self.store.put_document(chat.NS, 'settings', cfg)
        self.poll_at(0)
        self.assertEqual([c.args[1] for c in self.alert.call_args_list], [['ou_h'],['ou_li']])
        self.assertIn('扫码', str(self.alert.call_args.args[0]))
        self.inbox = chat.Inbox(self.ctrl, self.runtime)
        self.inbox.connector = self.connector
        self.poll_at(1799)
        self.assertEqual(self.alert.call_count,2)
        self.poll_at(1800)
        self.assertEqual(self.alert.call_count,4)
        self.assertEqual(len({c.kwargs['message_uuid'] for c in self.alert.call_args_list}),4)
        self.connector.messages.assert_not_called()
        self.connector.authenticated.return_value = True
        self.poll_at(1840)
        self.poll_at(3640)
        self.assertEqual(self.alert.call_count,4)
        self.assertEqual(set(self.inbox.status('a:u')), {'cid1','cid2'})
        self.assertFalse(any('error' in row for row in self.inbox.status('a:u').values()))
        self.connector.authenticated.return_value = False
        self.poll_at(3650)
        self.assertEqual(self.alert.call_count,6)

    def test_auth_retry_only_definite_failure_and_no_false_alerts(self):
        self.auth_setup()
        self.connector.authenticated.return_value = None
        self.connector.messages.side_effect = cli.DingTalkError('连接超时',504)
        self.poll_at(0)
        self.alert.assert_not_called()
        self.connector.authenticated.return_value = False
        self.guard.return_value = dict(mock_external=True)
        self.poll_at(10)
        self.alert.assert_not_called()
        self.guard.return_value = dict(real_write_allowed=True)
        self.alert.side_effect = [TimeoutError(),(False,'',[{'failure_kind':'not_sent'}]),(True,'',[])]
        self.poll_at(20)
        self.poll_at(319)
        self.assertEqual(self.alert.call_count,2)
        self.poll_at(320)
        self.assertEqual(self.alert.call_count,3)
        self.assertEqual(self.alert.call_args_list[1],self.alert.call_args_list[2])
        self.assertEqual(self.alert.call_args.args[1],['ou_li'])
        self.connector.authenticated.return_value = None
        self.connector.directory.side_effect = cli.DingTalkError('连接超时',504)
        self.poll_at(1820)
        self.assertEqual(self.alert.call_count,3)
        self.assertIn('since', self.store.get_document(chat.NS,'auth:'+chat.digest('a:u')))

    def test_short_auth_gap_archives_without_replaying_and_new_notice_only_once(self):
        self.auth_setup()
        missed = self.msg('missed',5)
        new = self.msg('new',90,text=self.text.replace('B-221','B-222'))
        self.poll_at(0)
        self.connector.authenticated.return_value = True
        self.connector.messages.return_value = [missed]
        self.poll_at(60)
        self.assertIsNotNone(self.inbox.archive.get(self.worker.room,'missed'))
        self.create.assert_not_called()
        self.connector.messages.return_value = [missed,new]
        for offset in (120,180):
            self.poll_at(offset)
            self.manager.process_messages()
            self.manager.process_metadata()
        self.create.assert_called_once()
        self.delivery.assert_called_once()
        self.assertIn('B-222',str(self.create.call_args))
        self.assertNotIn('B-221',str(self.create.call_args))
        self.assertEqual(self.alert.call_count,2)

    def test_first_sync_expired_catches_up_multiple_days_even_after_partial_read(self):
        self.auth_setup()
        self.poll_at(0)
        self.inbox.started_at = self.now+180000
        self.connector.authenticated.return_value = True
        messages = [self.msg('old',20),self.msg('mid',86420),self.msg('recent',179000)]
        failed = []
        def restore(profile,cid,start,end):
            if end-start > 3600 and not failed:
                failed.append(start)
                raise cli.DingTalkError('不完整',502)
            return [m for m in messages if start<=cli.timestamp(m['createTime'])<=end]
        self.connector.messages.side_effect = restore
        with patch.object(sync.Reconcile,'process') as reconcile:
            self.poll_at(180000)
            cursor = self.inbox.status('a:u')['cid1']
            self.assertTrue(cursor['gap_error'])
            self.assertEqual(cursor['gap_from'],failed[0])
            for offset in (180060,180120,180180,180240):
                self.poll_at(offset)
            reconcile.assert_not_called()
        self.assertNotIn('gap_from',self.inbox.status('a:u')['cid1'])
        for m in messages:
            self.assertIsNotNone(self.inbox.archive.get(self.worker.room,m['messageId']))
        self.inbox.cache_images.assert_called_with('admin','a:u','cid1')
        self.delivery.assert_not_called()

    def test_login_backfill_only_syncs_known_times_even_when_target_already_correct(self):
        self.auth_setup()
        self.poll_at(0)
        self.connector.authenticated.return_value = True
        msg = self.msg('missed',10)
        self.connector.messages.return_value = [msg]
        target = (self.now+10)*1000
        name = sync.field_name('event','start')
        timeline = self.worker.timeline
        timeline.detail.return_value = {'editable':True,'revision':'r','groups':[{'fields':[
            {'name':name,'id':'response','value':target,'editable':True,
             'linked_times':[{'value':target-1000}]}]}]}
        timeline.save.return_value = {'status':'completed'}
        op = dict(operation_id='old',created_at=self.now,request={'action':'start'},
                  result={'robot_payload':{'text':msg['text']}},target_record_id='recEvent')
        with patch.object(self.store,'list_notice_remote_operations',return_value=[op]), \
                patch.object(events.DingEvents,'ingest') as event, patch.object(importer,'ingest') as normal:
            self.poll_at(60)
            self.poll_at(120)
            event.assert_not_called()
            normal.assert_not_called()
        timeline.save.assert_called_once()
        self.assertEqual(timeline.save.call_args.args[1]['changes'],{'target':{'response':target}})
        self.assertTrue(timeline.save.call_args.kwargs['sync_actual'])
        self.assertEqual(self.inbox.archive.get(self.worker.room,'missed')['messageId'],'missed')
        self.assertTrue(self.store.get_document(importer.BIND,chat.digest(self.worker.room,'missed'))['done'])
        self.delivery.assert_not_called()
        self.create.assert_not_called()

    def test_backfill_without_local_receipt_matches_only_unique_event(self):
        from lan_bitable_template_portal.event_notice_web import parse_event_metadata
        from lan_bitable_template_portal.event_notice_delivery import SCOPES
        meta = parse_event_metadata(self.service,self.text,SCOPES)
        sent = self.now * 1000
        raw = {fields['occurrence_time']:cli.timestamp('2026-12-21 13:56:00')*1000,
               fields['level']:meta['level'],fields['building']:'B楼',fields['alarm_desc']:meta['summary'],
               fields['response_time']:sent+90000}
        dest = {'record_id':'recExisting','raw_fields':raw}
        timeline = self.worker.timeline
        timeline.detail.return_value = {'revision':'v','editable':True,'groups':[{'fields':[
            {'id':'response','name':fields['response_time'],'editable':True,'value':sent+90000}]}]}
        timeline.save.return_value = {'status':'completed'}
        with patch.object(importer,'_target_rows',return_value=[dest]) as matcher, \
                patch.object(importer,'query_record_by_id',return_value=(True,{'record_id':'recExisting','fields':raw})):
            for mid,expected in [('unique','synced'),('ambiguous','review')]:
                msg = self.msg(mid)
                self.inbox.archive.merge(self.worker.room,[msg],time.time_ns())
                self.worker.queue_times([msg])
                self.assertEqual(self.worker.backfill_times({mid:msg},self.now),{expected:1})
                matcher.return_value = [dest,dict(dest,record_id='recOther')]
        timeline.save.assert_called_once()
        self.assertEqual(timeline.save.call_args.args[1]['record_id'],'recExisting')
        self.assertEqual(timeline.save.call_args.args[1]['changes'],{'target':{'response':sent}})
        self.create.assert_not_called()
        self.delivery.assert_not_called()

    def test_history_progress_changes_only_one_verified_entry(self):
        self.runtime._acquire_event_operation_lock=Mock(return_value=('lock','token',''))
        self.runtime._release_event_operation_lock=Mock()
        stamp = cli.timestamp('2026-12-21 14:01:36')
        name = sync.field_name('event','update')
        original = '1、2026/12/21 14:01\n2、2026/12/21 14:08'
        updated = original.replace('14:01','14:01:36')
        hit=dict(work='event',record='recEvent',action='update',op='backfill:mid',created=stamp,
                 baseline=original,field=name)
        rows = [(True,dict(record_id='recEvent',fields={name:text})) for text in (original,updated,original)]
        with patch.object(sync,'query_record_by_id',side_effect=rows), \
                patch.object(sync,'update_bitable_record_fields',return_value=(True,{})) as write:
            self.assertTrue(self.worker.correct_update(hit,stamp,historical=True))
            self.store.put_document('ding_manual_binding','slot:'+chat.digest('event','recEvent','update',0),{'key':'other'})
            self.assertFalse(self.worker.correct_update(hit,stamp,historical=True))
            write.assert_called_once_with('recEvent','事件通告',{name:updated})

    def test_backfill_trust_settings_and_fresh_message_required(self):
        msg=self.msg()
        self.inbox.archive.merge(self.worker.room,[msg],time.time_ns())
        self.worker.queue_times([dict(msg,senderId='stranger'),dict(msg,conversationId='other')])
        self.assertFalse(self.inbox.archive.due_times(self.worker.room,self.now))
        self.worker.queue_times([msg])
        self.inbox.connector.messages.return_value = []
        self.assertEqual(self.worker.backfill_times({},self.now),{'review':1})
        self.worker.timeline.save.assert_not_called()
        self.worker.rule['time']=False
        self.worker.queue_times([msg])
        self.assertFalse(self.inbox.archive.due_times(self.worker.room,self.now))

    def test_backfill_only_repair_times_retry_linked_rows_without_resending(self):
        from test_notice_timeline import TimelineTests, stamp, EVENT_END, REPAIR_END, portal
        example = TimelineTests()
        example.setUp()
        self.addCleanup(example.doCleanups)
        repair, project, _, ends = example.seed_repair_chain()
        event = example.runtime.records['eventtable']['recEvent']['fields']
        self.worker.timeline,self.worker.runtime,self.worker.session = example.page,example.runtime,example.session
        self.worker.store = example.store
        self.worker.guard = Mock()
        self.worker.cfg['enabled_at'] = {}
        self.store.put_document(chat.NS,'settings',self.worker.cfg)
        text='【设备检修】状态：结束\n【标题】EA118_C01机房A楼设备检修\n【时间】2026-12-01 09:00\n【进度】已恢复正常。'
        msg=dict(self.msg('missed',text=text),createTime='2026-12-01 12:34:56')
        op=dict(operation_id='oldRepair',created_at=stamp(11)/1000,request={'action':'end'},
                result={'robot_payload':{'text':text},'written_fields':{'实际结束时间':stamp(11)}},
                target_record_id='recRepair')
        self.inbox.archive.merge(self.worker.room,[msg],time.time_ns())
        self.worker.queue_times([msg])
        self.inbox.connector.messages.return_value=[msg]
        example.runtime.blocked_table = portal.REPAIR_FOLLOWUP_TABLE_ID
        with patch.object(example.store,'list_notice_remote_operations',return_value=[op]):
            self.assertEqual(self.worker.backfill_times({'missed':msg},self.now),{'pending':1})
            self.assertEqual(self.worker.backfill_times({},self.now+299),{})
            example.runtime.blocked_table = ''
            self.assertEqual(self.worker.backfill_times({},self.now+301),{'synced':1})
            writes=len(example.runtime.writes)
            self.worker.queue_times([msg])
            self.assertEqual(self.worker.backfill_times({},self.now+400),{'synced':1})
            self.assertEqual(len(example.runtime.writes),writes)
        desired = cli.timestamp(msg['createTime'])*1000
        self.assertEqual([repair['实际结束时间'],project[REPAIR_END],event[EVENT_END]],[desired]*3)
        for row in example.runtime.records[portal.REPAIR_FOLLOWUP_TABLE_ID].values():
            self.assertEqual([row['fields'][name] for name in ends],[desired]*2)
        self.assertEqual([repair['期望完成时间'],repair['发生故障时间'],event[example.event['end_time']]],
                         [stamp(16),stamp(9),stamp(11)])
        self.delivery.assert_not_called()
        self.create.assert_not_called()

    def set_sources(self):
        self.inbox.connector.directory.return_value['groups'].append({'id':'cid2','name':'测试群'})
        self.runtime.auth_manager.account_profile.return_value['modules'].append('repair')
        self.inbox.save('admin',dict(profile='a:u',revision=2,rules={'cid1':self.rule,'cid2':self.rule},
                                    sources={'event':'cid1','repair':'cid2'}))

    def test_source_assignment_is_per_profile_and_must_be_joined(self):
        self.set_sources()
        sources={'event':'cid1','repair':'cid2'}
        self.assertEqual(self.inbox.settings('admin')['sources'],sources)
        for wrong in [{'event':'not-joined'},{'unknown':'cid1'},{'repair':['cid2']},None]:
            with self.assertRaises(cli.DingTalkError):
                self.inbox.save('admin',dict(profile='a:u',revision=3,sources=wrong))
        self.assertEqual(self.inbox.save('admin',dict(profile='b:v',revision=3))['sources'],{})
        self.assertEqual(self.inbox.save('admin',dict(profile='a:u',revision=4))['sources'],sources)
        cfg=self.inbox.config()
        self.assertFalse(chat.source_allowed(cfg,'cid1','maintenance'))
        self.assertFalse(chat.source_allowed(cfg,'cid1','repair'))
        self.assertFalse(chat.source_allowed(cfg,'cid2','event'))
        self.assertFalse(chat.source_allowed(cfg,'cid1','event',self.now))

    def test_event_room_all_publishers_excludes_other_types_and_duplicate_forwards(self):
        rule=dict(self.rule,allPublishers=True,publishers=[],approval=False,notices=True)
        self.inbox.connector.members.reset_mock()
        with patch.object(chat.time,'time',return_value=self.now-20):
            self.inbox.save('admin',dict(profile='a:u',revision=2,rules={'cid1':rule},sources={'event':'cid1'}))
        self.inbox.connector.members.assert_not_called()
        cfg=self.inbox.config()
        worker=sync.Reconcile(self.inbox,cfg,'cid1')
        self.assertTrue(worker.rule['allPublishers'])
        self.assertFalse(worker.rule['publishers'])
        normal=self.msg('other',text='【维保通告】状态：开始\n【名称】EA118_C01机房B楼维护\n【时间】2026-12-01 09:30')
        self.assertEqual(sync.notice(normal['text'])[0],'maintenance')
        incoming=dict(self.msg(),senderId='new-duty')
        self.inbox.archive.merge(worker.room,[incoming],time.time_ns())
        with patch.object(importer,'ingest') as other:
            self.assertFalse(any(worker.process([normal,dict(incoming,senderId='')]).values()))
            self.assertEqual(worker.process([incoming])['event'],1)
            worker.process([incoming])
            other.assert_not_called()
        self.manager.process_messages()
        self.manager.process_messages()
        self.delivery.assert_called_once()
        self.assertTrue(importer.earlier(self.runtime,self.text,'start'))
        self.inbox.connector.directory.return_value['groups'].append({'id':'cid2','name':'新群'})
        self.inbox.save('admin',dict(profile='a:u',revision=3,sources={'event':'cid2'}))
        for work in ('event','maintenance','change','repair'):
            self.assertFalse(chat.source_allowed(self.inbox.config(),'cid1',work))

    def test_all_publishers_with_named_approvers_can_publish_but_not_self_approve(self):
        rule=dict(self.rule,allPublishers=True,publishers=[])
        self.inbox.connector.members.return_value.append({'id':'bot','bot':True})
        for bad in [dict(rule,approvers=[]),dict(rule,approvers=['bot']),dict(rule,approvers=['not-in-group']),
                    dict(rule,allPublishers='true'),dict(rule,allPublishers=False)]:
            with self.assertRaises(cli.DingTalkError):
                self.inbox.save('admin',dict(profile='a:u',revision=2,rules={'cid1':bad}))
        result=self.inbox.save('admin',dict(profile='a:u',revision=2,rules={'cid1':rule}))
        saved=result['rules']['cid1']
        first=dict(self.msg(),senderId='new-duty')
        reply=dict(self.msg('reply',40,'可以操作。'),messageType='reply',quotedMessage=first,senderId='approver')
        self.assertTrue(sync.approval(reply,first,saved))
        self.assertFalse(sync.approval(dict(reply,senderId='bystander'),first,saved))
        self.assertTrue(chat.is_publisher(saved,'approver'))
        self.assertFalse(chat.is_publisher(saved,None))
        self.assertFalse(sync.approval(reply,dict(first,senderId='approver'),saved))
        manual=self.inbox.save('admin',dict(profile='a:u',revision=3,rules={'cid1':self.rule}))['rules']['cid1']
        self.assertFalse(chat.is_publisher(manual,'new-duty'))
        self.assertTrue(chat.is_publisher(manual,'owner'))

    def test_approver_and_publisher_modes_are_independent_and_default_to_lists(self):
        revision=2
        for all_pub in (False, True):
            for all_confirm in (False, True):
                rule=dict(self.rule, publishers=['owner','approver'],approvers=['owner','approver'],
                          allPublishers=all_pub,allApprovers=all_confirm)
                self.inbox.connector.members.reset_mock()
                result=self.inbox.save('admin',dict(profile='a:u',revision=revision,rules={'cid1':rule}))
                revision=result['revision']
                saved=self.inbox.settings('admin')['rules']['cid1']
                self.assertEqual(bool(saved.get('allApprovers')),all_confirm)
                self.assertEqual(saved['approvers'],[] if all_confirm else ['approver','owner'])
                self.assertEqual(saved['publishers'],[] if all_pub else ['approver','owner'])
                if all_pub and all_confirm:
                    self.inbox.connector.members.assert_not_called()
                for sender,other in [('owner','approver'),('approver','owner')]:
                    parent=dict(self.msg(),senderId=sender)
                    reply=dict(self.msg('reply',40,'可以操作'),messageType='reply',quotedMessage=parent,senderId=other)
                    self.assertTrue(sync.approval(reply,parent,saved))
                    self.assertFalse(sync.approval(dict(reply,senderId=sender),parent,saved))
                    self.assertFalse(sync.approval(dict(reply,senderId=''),parent,saved))
                    self.assertEqual(sync.approval(dict(reply,senderId='new'),parent,saved),all_confirm)
        with self.assertRaises(cli.DingTalkError):
            self.inbox.save('admin',dict(profile='a:u',revision=revision,rules={'cid1':dict(self.rule,
                approvers=[],allApprovers='true')}))
        off=self.inbox.save('admin',dict(profile='a:u',revision=revision,rules={'cid1':dict(self.rule,
                approval=False,allApprovers=True)}))['rules']['cid1']
        self.assertFalse(off.get('allApprovers'))
        self.assertFalse(off['approvers'])

    def test_all_approvers_live_roster_and_photo_reply_use_separate_paths(self):
        self.worker.rule=dict(self.rule,allApprovers=True,allPublishers=True,approvers=[],publishers=[])
        self.worker.guard=Mock()
        original=self.msg(text='【设备轮巡】状态：开始\n【标题】EA118_C01机房B楼冷水机组轮巡\n【进度】是否可以操作？')
        hit=dict(work='polling',record='recP',action='start',title='EA118_C01机房B楼冷水机组轮巡')
        self.store.put_document(importer.BIND,chat.digest(self.worker.room,original['messageId']),hit)
        self.inbox.archive.merge(self.worker.room,[original],time.time_ns())
        def reply(sender,mid):
            return dict(self.msg(mid,40,'同意操作'),messageType='reply',senderId=sender,quotedMessage=original)
        self.runtime._query_active_change_confirmation_record=Mock(return_value=({}, {'标题（名称）':hit['title']}))
        self.runtime._change_confirmation_checked=Mock(return_value=True)
        members=self.inbox.connector.members
        members.reset_mock()
        members.return_value=[dict(id='owner',bot=False),dict(id='bot',bot=True),dict(id='new',bot=False)]
        self.assertEqual(self.worker.process([reply('owner','self')])['review'],1)
        members.assert_not_called()
        results=self.worker.process([reply('bot','robot'),reply('missing','absent'),reply('new','human')])
        self.assertEqual((results['review'],results['confirmed']),(2,1))
        members.assert_called_once_with('a:u','cid1')
        self.runtime._query_active_change_confirmation_record.assert_called_once()
        members.return_value=[]
        self.assertEqual(self.worker.process([reply('new','removed')])['review'],1)
        members.side_effect=cli.DingTalkError('暂时无法校验群成员',503)
        self.assertEqual(self.worker.process([reply('new','retry')])['pending'],1)
        self.runtime._query_active_change_confirmation_record.assert_called_once()
        image=dict(reply('owner','picture'),text='[图片]')
        self.inbox.connector.images.side_effect=lambda m:['image'] if m==image else []
        with patch.object(self.worker,'photo',return_value='photo') as attach:
            self.assertEqual(self.worker.process([image])['photo'],1)
            attach.assert_called_once()
        self.delivery.assert_not_called()

    def test_accounts_and_groups_share_fresh_profile_lookup(self):
        connector=cli.Connector()
        self.addCleanup(connector.close)
        with patch.object(cli,'call',side_effect=[
            {'profiles':[{'profile':'a:u'}]},
            {'result':{'orgEmployeeModel':dict(corpId='a',userId='u',openDingTalkId='me')}},
            {'complete':True,'hasMore':False,'groups':[{'conversationId':'cid1'}]},
            {'profiles':[{'profile':'a:v'}]}]) as calls:
            self.assertEqual(connector.profiles()[0]['id'],'a:u')
            for _ in range(3):
                self.assertEqual(connector.group('a:u','cid1'),'me')
            self.assertEqual(calls.call_count,3)
            self.assertEqual(connector.profiles(refresh=True)[0]['id'],'a:v')

    def test_all_categories_ignore_copies_in_the_wrong_room(self):
        with patch.object(chat.time,'time',return_value=self.now-120):
            self.set_sources()
            kinds={**sync.NOTICE_TYPE_BY_WORK_TYPE,'event':'事件通告'}
            self.assertEqual(set(kinds),{'event','maintenance','repair','change','power','polling','adjust'})
            routes={k:'cid1' if k=='event' else 'cid2' for k in kinds}
            self.inbox.save('admin',dict(profile='a:u',revision=3,sources=routes))
        cfg=self.inbox.config()
        for work,kind in kinds.items():
            with self.subTest(work=work):
                text=f'【{kind}】状态：结束\n【标题】EA118_C01机房A楼测试{kind}\n【时间】2026-12-01 09:00\n【进度】完工。'
                self.assertEqual(sync.notice(text)[:2],(work,'end'))
                dest=routes[work]
                wrong='cid2' if dest=='cid1' else 'cid1'
                self.assertEqual(sync.Reconcile(self.inbox,cfg,wrong).accepts(self.msg(work,text=text),work),False)
                worker=sync.Reconcile(self.inbox,cfg,wrong)
                msg=dict(self.msg(work,text=text),conversationId=wrong)
                worker.queue_times([msg])
                with patch.object(events.DingEvents,'ingest') as evt,patch.object(importer,'ingest') as normal, \
                     patch.object(importer,'observe') as seen, patch.object(worker,'correct') as correct:
                    self.assertFalse(any(worker.process([msg]).values()))
                    for hook in (evt,normal,seen,correct):
                        hook.assert_not_called()
                self.assertTrue(sync.Reconcile(self.inbox,cfg,dest).accepts(dict(msg,conversationId=dest),work))
                with self.inbox.archive.db() as db:
                    self.assertFalse(db.execute('SELECT 1 FROM time_jobs WHERE room=?',(worker.room,)).fetchone())

    def test_source_change_cancels_pending_forward(self):
        self.worker.process([self.msg()])
        self.inbox.connector.directory.return_value['groups'].append({'id':'cid2','name':'新群'})
        self.inbox.save('admin',dict(profile='a:u',revision=2,sources={'event':'cid2'}))
        self.manager.process_messages()
        self.delivery.assert_not_called()
        self.assertEqual(self.store.list_documents(delivery.OPS)[0]['payload']['state'],'failed')

    def test_source_selection_live_text_prior_time_manual_and_switch(self):
        from lan_bitable_template_portal.dingtalk_binding import source
        with patch.object(chat.time,'time',return_value=self.now-60):
            self.set_sources()
        cfg=self.inbox.config()
        assigned=sync.Reconcile(self.inbox,cfg,'cid1')
        other=sync.Reconcile(self.inbox,cfg,'cid2')
        msg=self.msg()
        copymsg=dict(msg,conversationId='cid2',createTime=cli.formatted(self.now+30))
        for worker,row in ((assigned,msg),(other,copymsg)):
            self.inbox.archive.merge(worker.room,[row],time.time_ns())
        with patch.object(events.DingEvents,'ingest',return_value='event') as ingest:
            other.process([copymsg])
            ingest.assert_not_called()
            assigned.process([msg])
            ingest.assert_called_once_with(msg,'start')
            self.assertEqual(importer.earlier(self.runtime,self.text,'start')['sent'],self.now)
            with self.assertRaises(cli.DingTalkError):
                source(self.inbox,'admin','a:u','cid2','first')
            self.assertTrue(self.inbox.history('admin','a:u','cid2',copymsg['createTime'][:10],False)['messages'][0]['otherSource'])
            self.inbox.save('admin',dict(profile='a:u',revision=3,sources={'event':'cid2','repair':'cid2'}))
            self.assertIsNone(importer.earlier(self.runtime,self.text,'start'))
            sync.Reconcile(self.inbox,self.inbox.config(),'cid2').process([copymsg])
            ingest.assert_called_once()

    def test_two_rooms_expiry_qr_recovery_across_midnight_repair_chain(self):
        from test_notice_timeline import TimelineTests, stamp, EVENT_END, REPAIR_END, portal
        from bin.test_dingtalk_portable import Process
        self.auth_setup()
        example=TimelineTests()
        example.setUp()
        self.addCleanup(example.doCleanups)
        repair,project,_,ends=example.seed_repair_chain()
        event=example.runtime.records['eventtable']['recEvent']['fields']
        self.ctrl._ding_timeline_manager.return_value=example.page
        self.now=stamp(23)//1000
        cfg=self.inbox.config()
        cfg['enabled_at'][chat.digest('a:u','cid1')]=self.now-600
        self.store.put_document(chat.NS,'settings',cfg)
        with patch.object(chat.time,'time',return_value=self.now-120):
            self.set_sources()
        text='【设备检修】状态：结束\n【标题】EA118_C01机房A楼设备检修\n【时间】2026-12-01 09:00\n【进度】已恢复正常。'
        msg=dict(self.msg('right',321,text),conversationId='cid2')
        wrong=self.msg('wrong',142,text)
        untrusted=dict(msg,messageId='other',senderId='unknown',createTime=cli.formatted(self.now+40))
        op=dict(operation_id='repairEnd',created_at=stamp(11)/1000,request={'action':'end'},
                result={'robot_payload':{'text':text},'written_fields':{'实际结束时间':stamp(11)}},
                target_record_id='recRepair')
        self.enterContext(patch.object(self.store,'list_notice_remote_operations',return_value=[op]))
        expired=True
        def transport(*args,profile=None,**kwargs):
            if args==('profile','list'):
                return dict(profiles=[dict(profile='a:u',lastLoginAt=1 if expired else 2)])
            self.assertEqual(profile,'a:u')
            if args==('auth','status'):
                return dict(authenticated=not expired,token_valid=not expired,corp_id='a',user_id='u')
            if args==('contact','user','get-self'):
                return {'result':{'orgEmployeeModel':dict(corpId='a',userId='u',openDingTalkId='me')}}
            if args[:2]==('chat','+my-groups'):
                return dict(complete=True,hasMore=False,groups=[dict(conversationId=c) for c in ('cid1','cid2')])
            self.assertEqual(args[:2],('chat','+chat-messages'))
            cid=args[args.index('--open-conversation-id')+1]
            start,end=(args[args.index(flag)+1] for flag in ('--start','--end'))
            return dict(complete=True,hasMore=False,messages=[m for m in (untrusted,wrong,msg)
                        if m['conversationId']==cid and start<=m['createTime']<end])
        self.inbox.connector=cli.Connector(on_login=self.inbox.wake.set)
        self.addCleanup(self.inbox.connector.close)
        self.enterContext(patch.object(cli,'call',side_effect=transport))
        self.enterContext(patch.object(cli,'command',return_value=['fixture.exe']))
        proc=Process()
        self.enterContext(patch.object(cli.subprocess,'Popen',return_value=proc))
        for offset,count in ((0,2),(1799,2),(1800,4),(3600,6)):
            self.poll_at(offset)
            self.assertEqual(self.alert.call_count,count)
        self.assertEqual([c.args[1] for c in self.alert.call_args_list],[['ou_h'],['ou_li']]*3)
        self.assertEqual(example.runtime.writes,[])
        challenge=self.inbox.connector.login('admin')['id']
        expired=False
        proc.finish()
        self.assertTrue(self.inbox.wake.wait(3))
        for _ in range(100):
            state=self.inbox.connector.login_status('admin',challenge)['state']
            if state=='done':break
            time.sleep(.01)
        self.assertEqual(state,'done')
        self.inbox.wake.clear()
        with patch.object(events.DingEvents,'ingest') as ingest,patch.object(importer,'ingest') as other:
            self.poll_at(3900)
            self.poll_at(3960)
            self.poll_at(5760)
            ingest.assert_not_called()
            other.assert_not_called()
        self.assertEqual(self.alert.call_count,6)
        self.assertEqual(len(example.runtime.writes),5,self.inbox.status('a:u'))
        desired=(self.now+321)*1000
        self.assertEqual([repair['实际结束时间'],project[REPAIR_END],event[EVENT_END]],[desired]*3)
        for row in example.runtime.records[portal.REPAIR_FOLLOWUP_TABLE_ID].values():
            self.assertEqual([row['fields'][name] for name in ends],[desired]*2)
        self.assertEqual((repair['期望完成时间'],event[example.event['end_time']]),(stamp(16),stamp(11)))
        for item in (wrong,untrusted,msg):
            room=chat.digest('a:u',item['conversationId'])
            self.assertIsNotNone(self.inbox.archive.get(room,item['messageId']),item['messageId'])
            self.assertEqual(bool(self.store.get_document(importer.BIND,chat.digest(room,item['messageId']))),item==msg)
        self.create.assert_not_called()
        self.delivery.assert_not_called()

    def test_recent_window_dedup_edit_and_profile_separation(self):
        first=self.msg()
        first['senderId']='my-id'
        with patch.object(chat.time,'time',return_value=self.now+123):
            self.inbox.connector.messages.return_value=[first]
            self.inbox.tick()
            self.inbox.connector.messages.assert_called_once_with('a:u','cid1',self.now+123-3600,self.now+123)
        self.inbox.tick()
        self.inbox.connector.messages.return_value=[{**first,'text':'新版'}]
        self.inbox.tick()
        result=self.inbox.history('admin','a:u','cid1',first['createTime'][:10],False)['messages']
        self.assertEqual(len(result),1)
        self.assertTrue(result[0]['mine'])
        self.assertEqual(result[0]['edits'][0]['text'],self.text)
        self.inbox.save('admin',dict(profile='b:v',revision=2))
        self.assertEqual(self.inbox.history('admin','b:v','cid1',first['createTime'][:10],False)['messages'],[])
        with self.assertRaises(cli.DingTalkError):
            self.inbox.check('admin','a:u')
        with self.assertRaises(cli.DingTalkError):
            self.inbox.check('different','b:v')
        self.assertFalse(self.inbox.config()['accounts'].get('b:v'))
        self.delivery.assert_not_called()

    def test_restart_after_switch_retains_each_accounts_rules(self):
        initial = self.inbox.config()
        self.inbox.save('admin',dict(profile='b:v',revision=initial['revision']))
        other = chat.Inbox(self.ctrl, self.runtime)
        other.connector = self.inbox.connector
        self.assertEqual(other.settings('admin')['profile'], 'b:v')
        self.assertEqual(other.settings('admin')['rules'], {})
        restored = other.save('admin',dict(profile='a:u',revision=other.config()['revision']))
        self.assertEqual(restored['rules'], initial['accounts']['a:u'])
        self.assertGreater(other.cutoff(other.config(),'a:u','cid1'),self.now)
        other.connector.messages.return_value=[self.msg()]
        with patch.object(sync.Reconcile,'process') as reconcile:
            other.tick()
            reconcile.assert_not_called()
        self.delivery.assert_not_called()

    def test_update_and_reenable_archive_old_messages_without_replay(self):
        msg = self.msg()
        self.inbox.started_at = self.now+1
        self.inbox.connector.messages.return_value = [msg]
        with patch.object(sync.Reconcile,'process') as reconcile:
            self.inbox.tick()
            reconcile.assert_not_called()
            self.inbox.started_at = 0
            self.inbox.save('admin',dict(profile='a:u',revision=2,rules={}))
            self.inbox.save('admin',dict(profile='a:u',revision=3,rules={'cid1':self.rule}))
            self.inbox.tick()
            reconcile.assert_not_called()
        self.assertEqual(self.inbox.archive.get(self.worker.room,'first')['text'], self.text)
        self.delivery.assert_not_called()

    def test_missed_window_archived_only_and_retry_keeps_cursor(self):
        before=self.now-8000
        msg=self.msg('missed',-7200)
        self.store.put_document(chat.NS,'status:'+chat.digest('a:u'),{'cid1':{'at':before}})
        self.inbox.connector.messages.side_effect=[[],cli.DingTalkError('partial',502),[],[],[msg]]
        # A quick poll preserves the missed window; only the next full scan retries it.
        start=self.now+300
        with patch.object(sync.Reconcile,'process') as reconcile, patch.object(chat.time,'time',return_value=start) as clock:
            self.inbox.tick()
            self.assertEqual(self.inbox.status('a:u')['cid1']['gap_from'],before)
            clock.return_value=start+chat.POLL_SECONDS
            self.inbox.tick()
            self.assertEqual(self.inbox.status('a:u')['cid1']['gap_from'],before)
            self.assertEqual(self.inbox.connector.messages.call_count,3)
            clock.return_value=start+chat.FULL_SCAN_SECONDS
            self.inbox.tick()
            self.assertNotIn('gap_from',self.inbox.status('a:u')['cid1'])
            self.assertEqual(self.inbox.connector.messages.call_args.args[-2],before)
            reconcile.assert_not_called()
        self.assertEqual(self.inbox.archive.get(self.worker.room,'missed')['text'],self.text)

    def test_restart_uses_local_history_and_picture_after_incomplete_refresh(self):
        msg=self.msg()
        args={'resource-id':'image1','message-id':'pic','open-conversation-id':'cid1','type':'mediaId'}
        pic=dict(self.msg('pic',1),messageType='image',resourceRefs=[dict(resourceId='image1',
                 resourceIdType='mediaId',download=dict(ready=True,arguments=args))])
        self.inbox.archive.merge(self.worker.room,[msg,pic],time.time_ns())
        self.inbox.connector.photo.return_value=(b'original','image/png')
        self.inbox.image('admin','a:u','cid1','pic',0)
        other=chat.Inbox(self.ctrl,self.runtime)
        other.started_at=self.now+2
        other.connector=self.inbox.connector
        other.connector.messages.side_effect=cli.DingTalkError('incomplete',502)
        result=other.history('admin','a:u','cid1',msg['createTime'][:10],True)
        self.assertTrue(result['localOnly'])
        self.assertEqual(result['messages'][0]['archivedField'],sync.field_name('event','start'))
        self.assertEqual(other.image('admin','a:u','cid1','pic',0),(b'original','image/png'))
        other.connector.photo.assert_called_once()
        self.assertIsNone(other.archive.cached_photo(chat.digest('b:v','cid1'),'pic','image1'))
        other.connector.group.side_effect=cli.DingTalkError('removed',403)
        with self.assertRaises(cli.DingTalkError):
            other.image('admin','a:u','cid1','pic',0)

    def test_batch_read_is_room_scoped_and_retains_every_revision(self):
        archive=self.inbox.archive
        ids=[str(i) for i in range(504)]
        changes=['0','499','500','503']
        archive.merge('one',[self.msg(mid) for mid in ids],1)
        archive.merge('one',[self.msg(mid,text='更正内容') for mid in changes],2)
        archive.merge('two',[self.msg('500',text='其他群内容')],3)
        self.assertEqual(archive.by_ids('one',ids,edited_only=True),
                         {mid:archive.get('one',mid) for mid in changes})
        self.assertEqual(len(archive.by_ids('one',ids)),504)
        self.assertFalse(archive.by_ids('two',ids,edited_only=True))

    def test_directory_timeout_only_reuses_recent_verified_watched_groups(self):
        connector=self.inbox.connector=cli.Connector()
        self.addCleanup(connector.close)
        directory={'me':'me','groups':[{'id':'cid1','name':'一组'},{'id':'cid2','name':'二组'}]}
        msg=self.msg()
        self.inbox.archive.merge(self.worker.room,[msg],time.time_ns())
        cfg=self.inbox.config()
        with patch.object(connector,'_load_directory',return_value=directory) as fetch:
            connector.directory('a:u')
            fetch.side_effect=cli.DingTalkError('timeout',504)
            groups=self.inbox.read_directory(cfg,'a:u',refresh=True)
            self.assertEqual([g['id'] for g in groups['groups']],['cid1'])
            self.assertIsNone(connector.local_directory('other'))
            with patch.object(connector,'messages') as remote_read:
                result=self.inbox.history('admin','a:u','cid1',msg['createTime'][:10],True)
                self.assertTrue(result['localOnly'])
                self.assertEqual(len(result['messages']),1)
                remote_read.assert_not_called()
            connector._cache['a:u']=(time.monotonic()-901,directory)
            self.assertIsNone(connector.local_directory('a:u'))
            fetch.side_effect=cli.DingTalkError('removed',403)
            with self.assertRaises(cli.DingTalkError):
                self.inbox.read_directory(cfg,'a:u',refresh=True)
            self.assertIsNone(connector.local_directory('a:u'))
            self.assertNotIn('a:u',connector._cache)

    def test_directory_concurrent_reads_share_result_and_login_invalidates_it(self):
        import threading
        from concurrent.futures import ThreadPoolExecutor
        adapter=cli.Connector()
        self.addCleanup(adapter.close)
        ready=threading.Barrier(3)
        def read():
            ready.wait(timeout=3)
            return adapter.group('a:u','cid1')
        with patch.object(adapter,'_load_directory',return_value=self.inbox.connector.directory.return_value) as fetch:
            with ThreadPoolExecutor(max_workers=3) as pool:
                self.assertEqual([f.result() for f in [pool.submit(read) for _ in range(3)]],['my-id']*3)
            fetch.assert_called_once()
            def expire(profile):
                with patch.object(cli,'call',return_value={'authenticated':False}):
                    adapter.authenticated(profile)
                return self.inbox.connector.directory.return_value
            fetch.side_effect=expire
            with self.assertRaises(cli.DingTalkError) as err:
                adapter.directory('a:u',refresh=True)
            self.assertEqual(err.exception.status,409)
            self.assertFalse(adapter._cache)

    def test_history_range_midnight_is_inclusive_and_view_only(self):
        start='2026-12-12 23:59:00'
        end='2026-12-13 00:00:59'
        stamps=['2026-12-12 23:58:59',start,end,'2026-12-13 00:01:00']
        rows=[dict(self.msg('r'+str(i)),createTime=t) for i,t in enumerate(stamps)]
        self.inbox.connector.messages.return_value=rows
        data=self.inbox.history('admin','a:u','cid1',None,True,start,end)
        self.assertEqual([m['createTime'] for m in data['messages']],[start,end])
        self.assertEqual(data['messages'][0]['work'],'event')
        self.assertEqual(data['messages'][0]['action'],'start')
        self.inbox.connector.messages.assert_called_once_with('a:u','cid1',cli.timestamp(start),cli.timestamp(end)+1)
        for bad in [(end,start),('bad',end),(start,None),('2026-12-01 00:00:00',end)]:
            with self.assertRaises(cli.DingTalkError):
                self.inbox.history('admin','a:u','cid1',None,False,*bad)
        self.delivery.assert_not_called()
        self.update.assert_not_called()
        self.create.assert_not_called()

    def test_incomplete_never_accepted(self):
        for bad in ({'complete':False},{'hasMore':True},{'failures':[{}]},{'partial':True},{'decryptFailedCount':1}):
            with self.assertRaises(cli.DingTalkError):
                cli.complete({'complete':True,'hasMore':False,**bad})

    def test_review_batch_is_atomic_and_ignored_version_expires_on_edit(self):
        from lan_bitable_template_portal.dingtalk_binding import review
        rows=[self.msg('rev1'),self.msg('rev2',60)]
        store=self.inbox.archive
        room=self.worker.room
        store.merge(room,rows,time.time_ns())
        store.results(room,{m['messageId']:(chat.digest(chat.version(m)),'review') for m in rows})
        def history():
            return self.inbox.history('admin','a:u','cid1',rows[0]['createTime'][:10],False)['messages']
        selected=[dict(mid=m['messageId'],proof=m['reviewProof']) for m in history()]
        body=dict(profile='a:u',cid='cid1',items=selected,decision='ignore')
        with self.assertRaises(cli.DingTalkError):
            review(self.inbox,self.worker.session,{**body,'items':[selected[0],dict(selected[1],proof='stale')]})
        self.assertEqual([m['outcome'] for m in history()],['review','review'])
        with self.assertRaises(cli.DingTalkError):
            review(self.inbox,{'user':{'open_id':'viewer'}},body)
        self.assertEqual(review(self.inbox,self.worker.session,body)['count'],2)
        from lan_bitable_template_portal.dingtalk_binding import source
        with self.assertRaises(cli.DingTalkError):
            source(self.inbox,'admin','a:u','cid1','rev1')
        original=store.get(room,'rev1')
        reply=dict(self.msg('quote',50,'可以操作'),messageType='text',quotedMessage=original,senderId='approver')
        self.assertFalse(sync.approval(reply,original,self.rule))
        importer.observe(self.worker,rows[0],sync.notice(self.text))
        self.assertIsNone(importer.earlier(self.runtime,self.text,'start'))
        self.assertEqual(self.worker.process(store.rows(room,self.now-1,self.now+120))['ignored'],2)
        self.worker.queue_times(rows)
        self.assertEqual(store.backlog(room),0)
        self.assertEqual(review(self.inbox,self.worker.session,dict(body,items=selected[:1],decision='restore'))['count'],1)
        self.assertEqual([m['outcome'] for m in history()],['review','ignored'])
        store.merge(room,[dict(rows[1],text=self.text+'修订')],time.time_ns())
        edited=history()[1]
        self.assertEqual((edited['outcome'],edited['syncStage']),('review','edited'))
        self.assertNotIn('reviewProof',edited)
        self.create.assert_not_called()
        self.delivery.assert_not_called()

    def test_short_notice_is_flagged_only_and_delay_needs_verified_receipt(self):
        short=self.msg('short',0,'【维保通告】状态：开始\n【名称】空调')
        self.inbox.archive.merge(self.worker.room,[short],time.time_ns())
        self.worker.process([short])
        msg=self.inbox.history('admin','a:u','cid1',short['createTime'][:10],False)['messages'][0]
        self.assertEqual((msg['outcome'],msg['syncStage']),('review','parse'))
        self.assertNotIn('timeField',msg)
        self.create.assert_not_called()
        normal=self.msg()
        key=sync.notice(normal['text'])
        row=dict(created=self.now-2*86400,record='recExisting',sent=self.now)
        self.assertEqual(sync.unique({key:{'old':row}},normal),row)
        self.assertIsNone(sync.unique({key:{'old':dict(row,sent=None)}},normal))
        self.assertIsNone(sync.unique({key:{'old':row,'second':dict(row,record='recOther')}},normal))

    def test_only_exact_trusted_quote_is_approval(self):
        first=self.msg()
        yes={**self.msg('reply',40,'@B楼值班 可以操作。'),'messageType':'reply','quotedMessage':first,'senderId':'approver'}
        self.assertTrue(sync.approval(yes,first,self.rule))
        self.assertTrue(sync.approval({**yes,'messageType':'text'},first,self.rule))
        for diff in ({'text':'稍后可以操作'},{'text':'可以操作？'},{'text':'收到'},{'senderId':'owner'},
                     {'text':'@A楼值班 可以操作'},{'messageType':'text','quotedMessage':{}},{'_edits':[{}]},
                     {'quotedMessage':{**first,'messageId':'wrong'}},{'conversationId':'other'}):
            self.assertFalse(sync.approval({**yes,**diff},first,self.rule))

    def test_sync_verified_time_once_with_timeline(self):
        text='【设备轮巡】状态：开始\n【标题】EA118_C01机房B楼辅助区域精密空调轮巡\n【时间】2026-12-28 09:30'
        first=self.msg(text=text)
        timeline=self.worker.timeline
        timeline.detail.return_value={'revision':'1','editable':True,'groups':[{'fields':[
            {'id':'start','name':'实际开始时间','editable':True,'value':(self.now+60)*1000}]}]}
        timeline.save.return_value={'status':'completed'}
        item=dict(operation_id='entry',created_at=self.now+60,request={'action':'start'},result={
            'robot_payload':{'text':text},'written_fields':{'实际开始时间':(self.now+60)*1000}},target_record_id='recA')
        with patch.object(self.store,'list_notice_remote_operations',return_value=[item]):
            self.assertEqual(self.worker.process([first])['synced'],1)
            self.worker.process([first])
            self.assertEqual(timeline.save.call_args.args[1]['changes'],{'target':{'start':self.now*1000}})
            timeline.save.assert_called_once()
        self.delivery.assert_not_called()

    def test_lighthouse_end_then_ding_only_corrects_once(self):
        self.runtime.auth_manager.account_profile.return_value['modules']+=list(sync.NOTICE_TYPE_BY_WORK_TYPE)
        self.worker.rule['notices']=True
        self.store.put_document(chat.NS,'settings',self.worker.cfg)
        for work,kind in [*sync.NOTICE_TYPE_BY_WORK_TYPE.items(),('event','事件通告')]:
            text=f'【{kind}】状态：结束\n【标题】EA118_C01机房B楼设备检修\n【时间】2026-12-28 09:30\n【进度】已恢复正常。'
            msg=self.msg(work,text=text)
            field=sync.field_name(work,'end')
            timeline=self.worker.timeline
            timeline.reset_mock()
            stamp=(self.now-90)*1000
            timeline.detail.return_value={'revision':'v','editable':True,'groups':[{'fields':[
                {'id':'end','name':field,'editable':True,'value':stamp}]}]}
            timeline.save.return_value={'status':'completed'}
            op=dict(operation_id=work+'Close',created_at=self.now-90,request={'action':'end'},result={
                'robot_payload':{'text':text},'written_fields':{field:stamp}},target_record_id='rec'+work)
            with self.subTest(work=work),patch.object(self.store,'list_notice_remote_operations',return_value=[op]), \
                    patch.object(events.DingEvents,'ingest') as event_import,patch.object(importer,'ingest') as normal_import:
                self.assertEqual(self.worker.process([msg])['synced'],1)
                self.worker.process([msg])
                self.worker.process([{**msg,'messageId':'copy'+work}])
                timeline.save.assert_called_once()
                request=timeline.save.call_args.args[1]
                self.assertEqual(request['record_id'],'rec'+work)
                self.assertEqual(request['changes'],{'target':{'end':self.now*1000}})
                event_import.assert_not_called()
                normal_import.assert_not_called()
        self.manager.process_messages()
        self.delivery.assert_not_called()
        self.create.assert_not_called()
        self.assertEqual(self.store.list_outbox_events('notice_dingtalk'),[])

    def test_ended_remote_notice_does_not_repeat_projection(self):
        self.runtime._acquire_event_operation_lock=Mock(return_value=('key','token',''))
        self.runtime._release_event_operation_lock=Mock()
        day=cli.formatted(self.now)[:10]
        text=f'【维保通告】状态：结束\n【名称】EA118_C01机房B楼机房维保\n【时间】{day} 09:30~{day} 18:30\n【位置】B楼\n【进度】维护完成'
        msg=self.msg(text=text)
        values={**importer.parse(self.service,msg)['fields'],'实际开始时间':(self.now-120)*1000,
                '实际结束时间':self.now*1000,'维保状态':'结束'}
        values['计划开始时间'],values['计划结束时间']=importer.parse(self.service,msg)['window']
        self.worker.timeline.detail.return_value={'groups':[{'fields':[{'name':'实际结束时间','value':self.now*1000}]}]}
        with patch.object(importer,'resolve',return_value='recFirst') as resolve, \
                patch.object(importer,'read',return_value=values),patch.object(importer,'projection') as projection, \
                patch.object(importer,'create_bitable_record_fields') as create,patch.object(importer,'update_bitable_record_fields') as update:
            self.assertEqual(importer.ingest(self.worker,msg),'bound')
            self.assertEqual(importer.ingest(self.worker,msg),'bound')
            resolve.return_value=None
            self.assertEqual(importer.ingest(self.worker,dict(msg,messageId='ambiguous')),'review')
            resolve.return_value=''
            self.assertEqual(importer.ingest(self.worker,dict(msg,messageId='unknown')),'review')
            projection.assert_not_called()
            create.assert_not_called()
            update.assert_not_called()
            self.worker.timeline.save.assert_not_called()
        self.delivery.assert_not_called()

    def test_second_group_pending_end_manual_fix_and_rollback_are_not_overwritten(self):
        msg=self.msg('end')
        timeline=self.worker.timeline
        hit=dict(work='maintenance',record='recClosed',action='end',field='实际结束时间',
                 op='original',created=self.now-10,baseline=(self.now-10)*1000)
        timeline.detail.return_value={'revision':'a','editable':True,'groups':[{'fields':[
            {'id':'end','name':'实际结束时间','editable':True,'value':(self.now-10)*1000}]}]}
        timeline.save.return_value={'status':'completed'}
        with patch.object(self.store,'list_notice_remote_operations_for_target',
                          return_value=[{'operation_type':'end','status':'executing'}]):
            self.assertEqual(self.worker.correct(hit,msg),'pending')
        with patch.object(self.store,'list_notice_undo_actions',return_value=[{
                'target_record_id':'recClosed','action_type':'end','applied_at':self.now+10}]):
            self.assertEqual(self.worker.correct(hit,msg),'review')
        self.store.put_document(sync.NAMESPACE,'record:maintenance:recClosed',{'operation_id':'manual'})
        self.store.put_document(sync.NAMESPACE,'operation:manual',{'operation_id':'manual',
                                'steps':[{'key':'target','fields':{'实际结束时间':1}}]})
        self.assertEqual(self.worker.correct(hit,msg),'review')
        timeline.save.assert_not_called()
        self.store.put_document(sync.NAMESPACE,'record:maintenance:recClosed',{})
        self.assertEqual(self.worker.correct(hit,msg),'synced')
        self.worker.room=chat.digest('a:u','other')
        self.assertEqual(self.worker.correct({**hit,'op':'other'},self.msg('second',30)),'review')
        timeline.save.assert_called_once()
        self.delivery.assert_not_called()

    def test_prior_binding_blocks_a_new_target_and_same_minute_is_not_identity(self):
        msg=self.msg()
        link=chat.digest(self.worker.room,msg['messageId'])
        self.store.put_document(importer.BIND,link,{'record':'recOld','done':True})
        with patch.object(sync,'unique',return_value={'record':'recDifferent'}):
            self.assertEqual(self.worker.process([msg])['review'],1)
        self.assertEqual(self.store.get_document(importer.BIND,link)['record'],'recOld')
        intake=events.DingEvents(self.worker)
        meta=intake.parse(msg)
        meta['occurrence_time']+=':14'
        row={'state':'active','metadata':meta,'operations':[]}
        with patch.object(self.store,'list_documents',return_value=[{'payload':row}]), \
                patch.object(intake.manager,'accept') as accept:
            self.assertEqual(intake.ingest(self.msg('second'),'start'),'review')
            self.assertEqual(intake.ingest(self.msg('last',text=self.text.replace('新增','结束')),'end'),'review')
            accept.assert_not_called()
        self.worker.timeline.save.assert_not_called()
        self.delivery.assert_not_called()

    def test_recall_listener_scoped_to_configured_group(self):
        from lan_bitable_template_portal import dingtalk_recall as recall
        cfg=self.inbox.config()
        event=dict(type=recall.EVENT,event_id='evt',recall_time=self.now,
                   recaller_open_dingtalk_id='person',conversation_id='cid1',message_id='test')
        payload=json.dumps(event).encode()
        proc=Mock(stderr=[],stdout=[b'not json',json.dumps(dict(event,conversation_id='cid2')).encode(),payload,payload])
        with patch.object(recall,'command',return_value=['mock_dws']), patch.object(recall.subprocess,'Popen') as spawn:
            spawn.return_value.__enter__.return_value=proc
            state={}
            recall.listen(self.inbox,cfg,'cid1',state)
            argv=spawn.call_args.args[0]
            self.assertEqual(argv[argv.index('--group')+1],'cid1')
            self.assertEqual(argv[argv.index('--profile')+1],cfg['profile'])
            self.assertTrue(state['finished'])
        self.assertEqual(len(self.store.list_documents(recall.NS)),1)
        job=self.store.get_document(recall.NS,chat.digest(self.worker.room,'test'))
        self.assertEqual(job['status'],'pending')

    def test_withdraw_only_verifies_original_chat_and_message(self):
        from lan_bitable_template_portal import dingtalk_recall as recall
        from upload_event_module.services import robot_webhook as bot
        with patch.object(bot,'current_app_credentials',return_value=('test_app','')), \
             patch.object(bot,'_get_tenant_access_token',return_value=('fake','')), \
             patch.object(bot,'_request_json') as api:
            for mid,chat_id in [('om_group','oc_group'),('om_private','oc_private')]:
                proof=dict(message_id=mid,chat_id=chat_id,sender_app_id='test_app')
                item=dict(message_id=mid,chat_id=chat_id,sender={'sender_type':'app'})
                read={'code':0,'data':{'items':[item]}}
                api.reset_mock()
                api.side_effect=[read,{'code':0},read,read,read]
                recall.withdraw(proof)
                self.assertEqual([c.args[0] for c in api.call_args_list],['GET','DELETE'])
                self.assertTrue(all(c.args[1].endswith('/'+mid) for c in api.call_args_list))
                with self.assertRaises(recall.Review):
                    recall.withdraw(dict(proof,chat_id='oc_unrelated'))
                item['sender']['sender_type']='user'
                with self.assertRaises(recall.Review):
                    recall.withdraw(proof)
                item.update(deleted=True,sender={'sender_type':'app'})
                recall.withdraw(proof)
                self.assertEqual([c.args[0] for c in api.call_args_list[2:]],['GET']*3)

    def recalled(self,msg,**kwargs):
        from lan_bitable_template_portal import dingtalk_recall as recall
        cfg=self.inbox.config()
        data={'type':recall.EVENT,'event_id':'eid','recall_time':self.now+250,
              'recaller_open_dingtalk_id':msg['senderId'],'conversation_id':'cid1',
              'message_id':msg['messageId'],**kwargs}
        recall.receive(self.inbox,cfg,'cid1',data)
        recall.drain(self.inbox,cfg,self.now+500)
        return self.store.get_document(recall.NS,chat.digest(self.worker.room,msg['messageId']))

    def setup_event_recall(self,n):
        messages=[self.msg(str(i),60*i,self.text.replace('新增',stage)) for i,stage in enumerate(['新增','更新','结束'][:n])]
        self.delivery.side_effect=[(True,'',[{'message_id':'om_'+m['messageId'],'sender_app_id':'cli_fixture'}]) for m in messages]
        for msg in messages:
            self.inbox.archive.merge(self.worker.room,[msg],time.time_ns())
            self.assertEqual(self.worker.process([msg])['event'],1)
            self.manager.process_messages()
            self.manager.process_metadata()
        self.event=self.store.list_documents(delivery.NS)[0]['payload']['event_id']
        return messages

    def test_recall_before_local_commit_waits_for_exact_source(self):
        from lan_bitable_template_portal import dingtalk_recall as recall
        start,=self.setup_event_recall(1)
        self.runtime.execute_local_delete_active_item=Mock(return_value={
            'ok':True,'remote_deleted':True,'local_deleted':True,'record_id':'recEvent'})
        with patch.object(recall,'withdraw') as retract:
            with patch.object(self.inbox.archive,'get',return_value=None):
                self.assertEqual(self.recalled(start)['status'],'pending')
                self.runtime.execute_local_delete_active_item.assert_not_called()
                retract.assert_not_called()
            recall.drain(self.inbox,self.inbox.config(),self.now+600)
            self.assertEqual(self.recalled(start)['status'],'completed')
            self.runtime.execute_local_delete_active_item.assert_called_once()
            retract.assert_called_once()

    def test_confirmed_recall_update_restores_previous_and_never_redelivers(self):
        from lan_bitable_template_portal import dingtalk_recall as recall
        start,update=self.setup_event_recall(2)
        key=chat.digest(self.worker.room,update['messageId'])
        self.store.put_document('ding_deadline_receipts',key,{'items':[{'message_id':'om_private','chat_id':'oc_private'}]})
        with patch.object(recall,'withdraw') as retract:
            self.assertIsNone(self.recalled(update,conversation_id='wrong'))
            self.assertIsNone(self.recalled(update,type='read'))
            result=self.recalled(update)
            self.assertEqual(result['status'],'completed',result)
            self.recalled(update)
            self.assertEqual([c.args[0]['message_id'] for c in retract.call_args_list],['om_1','om_private'])
        self.assertEqual(self.manager.get(self.event)['text'],start['text'])
        self.assertFalse(self.cloud[fields['progress_update']])
        self.worker.process([update])
        self.manager.process_messages()
        self.assertEqual(self.delivery.call_count,2)

    def test_confirmed_end_recall_preserves_target_and_reopens_event(self):
        from lan_bitable_template_portal import dingtalk_recall as recall
        start,update,end=self.setup_event_recall(3)
        with patch.object(recall,'withdraw') as retract:
            result=self.recalled(end)
            self.assertEqual(result['status'],'completed',result)
            retract.assert_called_once()
        row=self.manager.get(self.event)
        self.assertEqual((row['target_record_id'],row['state'],row['text']),('recEvent','active',update['text']))
        self.assertFalse(self.cloud[fields['end_time']])

    def test_start_recall_deletes_only_bound_event_once_and_retries_only_feishu(self):
        from lan_bitable_template_portal import dingtalk_recall as recall
        start,=self.setup_event_recall(1)
        self.runtime.execute_local_delete_active_item=Mock(return_value={'ok':True,'remote_deleted':True,'local_deleted':True,'record_id':'recEvent'})
        with patch.object(recall,'withdraw',side_effect=[RuntimeError('timeout'),None]) as retract:
            result=self.recalled(start)
            self.assertTrue(result.get('rolled_back'),result)
            recall.drain(self.inbox,self.inbox.config(),self.now+600)
            self.assertEqual(self.recalled(start)['status'],'completed')
            self.assertEqual(retract.call_count,2)
        self.runtime.execute_local_delete_active_item.assert_called_once()
        self.assertEqual(self.manager.get(self.event)['state'],'deleted')

    def test_recalling_older_stage_never_deletes_newer_event(self):
        start,update=self.setup_event_recall(2)
        self.assertEqual(self.recalled(start)['status'],'review')
        self.assertEqual(self.manager.get(self.event)['text'],update['text'])

    def test_recall_normal_uses_exact_checkpoint_and_its_private_receipt(self):
        from lan_bitable_template_portal import dingtalk_recall as recall
        cfg=self.inbox.config()
        cfg['accounts']['a:u']['cid1']['notices']=True
        self.store.put_document(chat.NS,'settings',cfg)
        msg=self.msg('m',text='【维保通告】状态：结束\n【名称】EA118_C01机房A楼维护\n【时间】2026-12-01 09:00\n【进度】完工。')
        self.inbox.archive.merge(self.worker.room,[msg],time.time_ns())
        undo=self.store.create_notice_undo_action({'work_type':'maintenance','action_type':'end',
            'identity_key':'testKey','target_record_id':'recTarget','job_id':'job','expires_at':time.time()+3600})
        self.store.put_document(importer.BIND,chat.digest(self.worker.room,'m'),dict(work='maintenance',action='end',
            record='recTarget',op='source',undo_id=undo,done=True))
        self.store.put_document('notice_personal_delivery','job',{'results':{'ou_test':{'ok':True,'message_id':'om_person'}}})
        self.runtime.execute_notice_undo=Mock(return_value={'ok':True})
        with patch.object(recall,'withdraw') as retract,patch.object(self.service,'paired_notice_undo',return_value=({},None)):
            result=self.recalled(msg)
            self.assertEqual(result['status'],'completed',result)
            self.recalled(msg)
            self.runtime.execute_notice_undo.assert_called_once_with(undo,requested_by='admin')
            retract.assert_called_once()
            self.assertEqual(retract.call_args.args[0]['message_id'],'om_person')

    def test_i2_tracks_text_and_status_locally_without_delivery_or_metadata_upload(self):
        raw=self.text.replace('I3','I2')
        event_id=None
        qt_id=None
        for n,action in enumerate(('新增','更新','结束')):
            msg=self.msg('local'+str(n),60*n,raw.replace('新增',action))
            for edited in (False,True):
                if edited:
                    msg={**msg,'_edits':[1],'text':msg['text'].replace('已通知',f'现场进度{n}')}
                result=self.worker.process([msg])
                self.assertEqual(result['edited' if edited else 'event'],1,result)
                self.worker.process([msg])
                self.manager.process_messages()
                self.manager.process_metadata()
                docs=self.store.list_documents(delivery.NS)
                self.assertEqual(len(docs),1)
                row=docs[0]['payload']
                event_id=event_id or row['event_id']
                public=self.manager.public(row)
                self.assertEqual(public['event_id'],event_id)
                self.assertTrue(public['ding_local_only'])
                self.assertEqual(public['text'],msg['text'])
                self.assertEqual(public['sync_state'],'local_only')
                self.assertEqual(len(row['operations']),n+1)
                active=self.store.project_visible_qt_active_items(self.store.list_qt_active_items(events_only=True))
                if n==2:
                    self.assertEqual(public['state'],'ended')
                    self.assertEqual(active,[])
                else:
                    self.assertEqual(len(active),1)
                    data=active[0]['payload']
                    qt_id=qt_id or data['active_item_id']
                    self.assertEqual(data['active_item_id'],qt_id)
                    self.assertEqual(data['text'],msg['text'])
                    self.assertEqual(data['status'],action)
                    self.assertFalse(data.get('target_record_id'))
        self.manager.save_metadata(event_id,'admin',['B'],{'specialty':'暖通'},row['metadata'])
        self.manager.process_metadata()
        self.create.assert_not_called()
        self.update.assert_not_called()
        self.delivery.assert_not_called()
        self.assertFalse(self.store.list_outbox_events(delivery.CHANNEL))
        self.assertFalse(self.store.list_outbox_events('notice_dingtalk'))
        actions=self.store.list_outbox_events('qt_action')
        self.assertEqual(actions[-1]['payload']['payload']['text'],msg['text'])

    def test_i2_recall_restores_prior_text_in_both_lists_without_remote_operations(self):
        self.text=self.text.replace('I3','I2')
        first,update,end=self.setup_event_recall(3)
        for msg,prior in ((end,update),(update,first)):
            result=self.recalled(msg)
            self.assertEqual(result['status'],'completed',result)
            self.assertEqual(self.manager.get(self.event)['text'],prior['text'])
            active=self.store.list_qt_active_items(events_only=True)
            self.assertEqual(len(active),1)
            self.assertEqual(active[0]['payload']['text'],prior['text'])
        self.assertEqual(self.recalled(first)['status'],'completed')
        self.assertFalse(self.store.list_qt_active_items(events_only=True))
        self.create.assert_not_called()
        self.update.assert_not_called()
        self.delivery.assert_not_called()

    def test_edit_to_i2_before_worker_claim_blocks_pending_upload_and_group_post(self):
        msg=self.msg()
        self.worker.process([msg])
        edited={**msg,'_edits':[1],'text':self.text.replace('I3','I2')}
        self.assertEqual(self.worker.process([edited])['edited'],1)
        self.manager.process_messages()
        self.manager.process_metadata()
        self.create.assert_not_called()
        self.delivery.assert_not_called()
        self.assertEqual(self.store.list_qt_active_items(events_only=True)[0]['payload']['text'],edited['text'])

    def test_failed_relay_does_not_block_ding_progress_or_close(self):
        self.delivery.return_value=(False,'模拟不可用',[])
        for n,stage in enumerate(('新增','更新','结束')):
            message=self.msg(str(n),60*n,self.text.replace('新增',stage))
            result=self.worker.process([message])
            self.assertEqual(result['event'],1,result)
            self.manager.process_messages()
            self.manager.process_metadata()
            self.assertEqual(self.store.list_documents(delivery.NS)[0]['payload']['text'],message['text'])
        self.assertFalse(self.store.list_qt_active_items(events_only=True))
        self.create.assert_called_once()

    def test_active_ding_text_is_projected_before_upload_and_progress_only_edits_replace_it(self):
        msg=self.msg()
        self.assertEqual(self.worker.process([msg])['event'],1)
        active=self.store.list_qt_active_items(events_only=True)
        self.assertEqual(len(active),1)
        key=active[0]['active_item_id']
        self.manager.process_messages()
        self.manager.process_metadata()
        self.assertEqual(len(self.store.list_qt_active_items(events_only=True)),1)
        for i in range(2):
            msg={**msg,'_edits':[i+1],'text':self.text.replace('已通知',f'抵达现场{i}')}
            with patch.object(events,'update_feishu') as edit:
                self.assertEqual(self.worker.process([msg])['edited'],1)
                edit.assert_called_once()
            self.manager.process_metadata()
            active=self.store.list_qt_active_items(events_only=True)
            self.assertEqual(len(active),1)
            self.assertEqual(active[0]['active_item_id'],key)
            self.assertEqual(active[0]['record_id'],'recEvent')
            self.assertEqual(active[0]['payload']['text'],msg['text'])
            self.assertEqual(self.store.list_outbox_events('qt_action')[-1]['payload']['payload']['item']['payload']['text'],msg['text'])
        self.delivery.assert_called_once()
        self.create.assert_called_once()

    def test_event_import_edit_followup_and_close(self):
        msg=self.msg()
        self.assertEqual(self.worker.process([msg])['event'],1)
        self.manager.process_messages()
        self.manager.process_metadata()
        self.assertEqual(self.cloud[fields['response_time']],self.now*1000)
        self.delivery.assert_called_once()
        self.assertEqual(self.delivery.call_args.args[1]['text'],events.event_group_text(msg['text'],self.now))
        self.assertNotIn('钉钉发送时间',str(self.cloud))
        self.worker.process([msg])
        self.manager.process_messages()
        self.delivery.assert_called_once()
        changed={**msg,'text':self.text.replace('显示异常','显示异常，已核验'),'_edits':[{'text':self.text}]}
        with patch.object(events,'update_feishu') as edit:
            result=self.worker.process([changed])
            self.assertEqual(result['edited'],1,result)
            self.worker.process([changed])
            edit.assert_called_once()
            proof,old,new=edit.call_args.args
            self.assertEqual((proof['message_id'],old,new),('om_fixture',msg['text'],changed['text']))
            self.assertEqual(edit.call_args.kwargs['sent'],self.now)
        self.manager.process_metadata()
        self.assertIn('已核验',self.cloud[fields['alarm_desc']])
        for n,action in enumerate(('更新','结束'),1):
            row=self.msg(action,60*n,changed['text'].replace('新增',action))
            result=self.worker.process([row])
            self.assertEqual(result['event'],1,result)
            self.manager.process_messages()
            self.manager.process_metadata()
        self.assertEqual(self.cloud[fields['end_time']],(self.now+120)*1000)
        self.assertEqual(len(self.store.list_documents(delivery.NS)),1)
        self.create.assert_called_once()
        self.assertEqual(self.delivery.call_count,3)
        self.assertEqual(self.store.list_outbox_events('notice_dingtalk'),[])

    def test_ding_transfer_wording_and_rejection(self):
        for state in ('新增','更新','结束'):
            prefix='【事件通告】状态：'+state+'\n'
            self.assertTrue(server.PortalRuntime._effective_event_transfer_to_overhaul(
                {'text':prefix+'【进度】事件转检修！@通报组','transfer_to_overhaul':False}, {}))
            for text in ('【进度】故障可能是采集模块异常，事件转检修。','此事件转检修@值班',
                         '【内容】后续转检修请知晓！','【概述】转 检修','不转检修','是否转检修？','【是否转检修】否'):
                with self.subTest(text=text,state=state):
                    self.assertTrue(repair_decision(prefix+text))
            self.assertIsNone(repair_decision(prefix+'【进度】检修人员排查'))
            self.assertIsNone(repair_decision(prefix.replace('事件通告','维保通告')+'转检修'))

    def test_ding_ai_through_transfer_and_later_manual_priority(self):
        from openclaw_service.assistant.lighthouse_event_specialty import classify
        model=Mock()
        model.complete.return_value=json.dumps(dict(specialty='暖通',confidence=0.98,evidence='温湿度'))
        self.runtime.enqueue_event_repair_project=Mock()
        for i,state in enumerate(('新增','更新','结束')):
            text=self.text.replace('新增',state)
            if state=='结束':
                text+='故障已确认，事件转检修，请知晓！@通报组 '
            self.assertEqual(self.worker.process([self.msg(state,60*i,text)])['event'],1)
            self.manager.process_messages()
            row=self.store.list_documents(delivery.NS)[0]['payload']
            if not i:
                with patch.object(self.runtime,'classify_event_specialty',create=True,
                                  side_effect=lambda s:classify(model,s)):
                    events.run_specialty(self.manager,row['event_id'])
                    events.run_specialty(self.manager,row['event_id'])
            self.manager.process_metadata()
            self.assertEqual(self.cloud['专业'],'暖通')
        model.complete.assert_called_once()
        self.assertEqual(self.create.call_count,1)
        self.assertEqual(self.delivery.call_count,3)
        self.assertTrue(self.cloud[fields['transfer_to_overhaul']])
        self.runtime.enqueue_event_repair_project.assert_called_once()
        self.assertEqual(self.runtime.enqueue_event_repair_project.call_args.kwargs['event_record_id'],'recEvent')
        row=self.manager.get(row['event_id'])
        self.manager.save_metadata(row['event_id'],'admin',['B'],{'specialty':'弱电'},row['metadata'])
        self.manager.process_metadata()
        self.assertEqual(self.cloud['专业'],'弱电')
        self.assertNotIn('ding_specialty_ai',self.manager.get(row['event_id']))
        self.runtime.enqueue_event_repair_project.assert_called_once()

    def test_ding_transfer_in_update_only_is_durable_and_idempotent(self):
        self.runtime.enqueue_event_repair_project=Mock()
        for i,state in enumerate(('新增','更新','结束')):
            text=self.text.replace('新增',state)
            if i==1:
                text=text.replace('显示异常','显示异常转检修@接收人')
            msg=self.msg(state,60*i,text)
            self.worker.process([msg])
            self.manager.process_messages()
            self.manager.process_metadata()
            self.worker.process([msg])
            self.manager.process_metadata()
            if i:
                self.assertTrue(self.cloud[fields['transfer_to_overhaul']])
                self.runtime.enqueue_event_repair_project.assert_called_once()
        self.create.assert_called_once()
        self.assertEqual(self.delivery.call_count,3)

    def test_ding_ai_revoked_source_and_i2_never_call_model(self):
        self.worker.process([self.msg()])
        row=self.store.list_documents(delivery.NS)[0]['payload']
        self.runtime.auth_manager.account_profile.return_value['modules']=[]
        with patch.object(self.runtime,'classify_event_specialty',create=True) as model:
            events.run_specialty(self.manager,row['event_id'])
            model.assert_not_called()
        local={'metadata':{},'ding_local_only':True}
        events.schedule_specialty(local,{'ding_source':{'level':'I2'}})
        self.assertNotIn('ding_specialty_ai',local)

    def test_linked_current_web_operation_fills_blanks_without_new_delivery(self):
        msg=self.msg(text=self.text+'事件转检修。')
        self.worker.process([msg])
        self.manager.process_messages()
        self.manager.process_metadata()
        row=self.store.list_documents(delivery.NS)[0]['payload']
        op=self.store.get_document(delivery.OPS,row['operations'][0])
        op.pop('ding_source')
        op['receipts'].pop('dingtalk:source')
        row.pop('ding_specialty_ai')
        row.pop('ding_origin')
        row['metadata'].pop('transfer_to_overhaul')
        self.cloud.pop(fields['transfer_to_overhaul'])
        self.store.put_documents_atomic({(delivery.NS,row['event_id']):row,(delivery.OPS,op['operation_id']):op})
        self.runtime.enqueue_event_repair_project=Mock()
        received={**msg,'messageId':'linked'}
        hit=dict(action='start',record='recEvent',op=op['operation_id'])
        linked=events.DingEvents(self.worker)
        linked.capture_existing(received,hit)
        linked.capture_existing(received,hit)
        with patch.object(self.runtime,'classify_event_specialty',create=True,return_value='暖通') as model:
            events.run_specialty(self.manager,row['event_id'])
            model.assert_called_once()
        self.manager.process_metadata()
        self.assertTrue(self.cloud[fields['transfer_to_overhaul']])
        self.assertEqual(self.cloud['专业'],'暖通')
        self.runtime.enqueue_event_repair_project.assert_called_once()
        self.delivery.assert_called_once()
        self.create.assert_called_once()

    def test_late_ai_answer_cannot_overwrite_edited_text_or_duplicate_transfer(self):
        msg=self.msg()
        self.runtime.enqueue_event_repair_project=Mock()
        self.worker.process([msg])
        self.manager.process_messages()
        self.manager.process_metadata()
        row=self.store.list_documents(delivery.NS)[0]['payload']
        def revised(_):
            corrected={**msg,'text':msg['text']+'转检修。\n【专业】弱电','_edits':[{'text':msg['text']}]}
            self.worker.process([corrected])
            return '暖通'
        with patch.object(events,'update_feishu') as edited,patch.object(self.runtime,'classify_event_specialty',create=True,side_effect=revised):
            events.run_specialty(self.manager,row['event_id'])
            edited.assert_called_once()
        self.manager.process_metadata()
        self.assertTrue(self.cloud[fields['transfer_to_overhaul']])
        self.assertEqual(self.cloud['专业'],'弱电')
        self.runtime.enqueue_event_repair_project.assert_called_once()
        self.delivery.assert_called_once()

    def test_ding_ai_skips_manual_conflict_and_wrong_source(self):
        self.worker.process([self.msg()])
        row=self.store.list_documents(delivery.NS)[0]['payload']
        def classify(_):
            self.manager.save_metadata(row['event_id'],'admin',['B'],{'specialty':'电气'},row['metadata'])
            return '暖通'
        with patch.object(self.runtime,'classify_event_specialty',create=True,side_effect=classify) as model:
            events.run_specialty(self.manager,row['event_id'])
            events.run_specialty(self.manager,row['event_id'])
            model.assert_called_once()
        self.assertEqual(self.manager.get(row['event_id'])['metadata']['specialty'],'电气')

    def test_ding_ai_retries_on_progress_and_preserves_remote(self):
        self.worker.process([self.msg()])
        self.manager.process_messages()
        self.manager.process_metadata()
        row=self.store.list_documents(delivery.NS)[0]['payload']
        with patch.object(self.runtime,'classify_event_specialty',create=True,return_value=''):
            events.run_specialty(self.manager,row['event_id'])
        self.assertEqual(self.manager.get(row['event_id'])['ding_specialty_ai']['state'],'review')
        self.assertEqual(self.worker.process([self.msg('upd',30,self.text.replace('新增','更新')+'排查空调中。')])['event'],1)
        self.cloud['专业']='弱电'
        with patch.object(self.runtime,'classify_event_specialty',create=True,return_value='暖通'):
            events.run_specialty(self.manager,row['event_id'])
        self.manager.process_metadata()
        self.assertEqual(self.cloud['专业'],'弱电')
        self.assertEqual(self.manager.get(row['event_id'])['metadata']['specialty'],'弱电')

    def test_ding_ai_rejects_ambiguous_output(self):
        from openclaw_service.assistant.lighthouse_event_specialty import classify
        for label,confidence,quote in [('电气',.3,'空调'),('电气',.99,'配电箱'),('错误',1,'空调'),('暖通',True,'空调')]:
            model=Mock()
            model.complete.return_value=json.dumps(dict(specialty=label,confidence=confidence,evidence=quote))
            self.assertFalse(classify(model,'空调温度异常'))

    def test_repair_intent_and_post_close_supplement(self):
        prefix='【事件通告】状态：结束\n【进度】'
        for conclusion in ('待确认是否转检修','建议转检修','无需转检修','如有异常，转检修','后续转检修？','不转检修','先转检修，暂不转检修'):
            with self.subTest(conclusion=conclusion):
                self.assertIs(repair_decision(prefix+conclusion),True)
        for conclusion in ('后续转检修处理，请知晓','已转入检修','【是否转检修】是'):
            self.assertIs(repair_decision(prefix+conclusion),True)
        self.runtime.enqueue_event_repair_project=Mock()
        for index,action in enumerate(('新增','更新','结束')):
            raw=self.text.replace('新增',action)
            if action=='结束':
                raw+='后续转检修处理，请知晓。'
            msg=self.msg(action,index*60,raw)
            self.worker.process([msg])
            self.manager.process_messages()
            self.manager.process_metadata()
            if action!='结束':
                self.runtime.enqueue_event_repair_project.assert_not_called()
        self.assertTrue(self.cloud[fields['transfer_to_overhaul']])
        self.runtime.enqueue_event_repair_project.assert_called_once()
        row=self.store.list_documents(delivery.NS)[0]['payload']
        self.manager.save_metadata(row['event_id'],'admin',['B'],{'specialty':'暖通'},row['metadata'])
        self.manager.process_metadata()
        self.assertEqual(self.cloud['专业'],'暖通')
        self.assertEqual(self.delivery.call_count,3)
        self.create.assert_called_once()

    def test_quote_aliases_share_content_not_approval(self):
        original=self.msg(text=self.text+'\n@设施甲 @设施乙')
        quote={**original,'text':self.text+'\n@member1 @member2'}
        reply={**self.msg('r',50,'@B楼值班 可以操作'),'senderId':'approver','messageType':'reply','quotedMessage':quote}
        self.assertTrue(sync.approval(reply,original,self.rule))
        quote['text']=quote['text'].replace('异常','正常')
        self.assertFalse(sync.approval(reply,original,self.rule))

    def test_ali_reply_upload_and_confirm_one_original(self):
        from test_ali_confirmation_paths import DualPathTests,Runtime,feishu_service
        self.enterContext(patch.object(server,'query_record_by_id',feishu_service.query_record_by_id))
        self.enterContext(patch.object(server,'update_bitable_record_fields',feishu_service.update_bitable_record_fields))
        env=DualPathTests()
        env.setUp()
        self.addCleanup(env.doCleanups)
        env.select_case('Ding','polling',True)
        title='EA118_C01机房E楼辅助区域精密空调轮巡'
        env.add_row({'楼栋':['E楼'],'标题（名称）':title,'轮巡状态':'开始','实际开始时间':self.now*1000})
        original=self.msg(text='【设备轮巡】状态：开始\n【标题】'+title+'\n【进度】是否可以操作？')
        reply={**self.msg('reply',40,'可以操作'),'senderId':'approver','messageType':'reply','quotedMessage':original}
        hit={'work':'polling','record':env.rid,'action':'start','title':title}
        self.worker.runtime=Runtime
        self.worker.guard=Mock()
        self.worker.rule=dict(self.rule,allPublishers=True,allApprovers=True,approvers=[],publishers=[])
        self.assertEqual(self.worker.approve(hit,original,dict(reply,senderId=original['senderId'])),'review')
        self.assertEqual(env.checked,[])
        self.assertEqual(len(env.media),0)
        self.assertEqual(self.worker.approve(hit,original,reply),'confirmed')
        self.assertEqual(self.worker.approve(hit,original,reply),'confirmed')
        self.assertEqual(env.checked,[('设备轮巡',env.rid)])
        self.assertEqual(len(env.media),1)
        self.assertEqual(env.posted,[])

    def test_photo_retries_append_preserving_old_and_ambiguous_ocr_refused(self):
        self.runtime._acquire_event_operation_lock=Mock(return_value=('lock','owner',''))
        self.runtime._release_event_operation_lock=Mock()
        title='EA118_C01机房B楼空调点检维护'
        hit=dict(work='maintenance',record='recM',title=title)
        msg=self.msg('img',10,'[图片]')
        self.inbox.connector.images.side_effect=None
        self.inbox.connector.images.return_value=['file']
        self.inbox.connector.photo.return_value=(b'fixture','image/png')
        current={'名称':title, '过程现场图片':[{'file_token':'old'}]}
        def save(target, kind, patch):
            current.update(patch)
            return True,{}
        with patch.object(sync,'read_photo',return_value=title), \
                patch.object(sync,'query_record_by_id',return_value=(True,{'record_id':'recM','fields':current})), \
                patch.object(sync,'upload_media_to_feishu',return_value=(True,'new')) as upload, \
                patch.object(sync,'update_bitable_record_fields',side_effect=save) as write:
            self.assertEqual(self.worker.photo(msg,[(self.msg(),hit),(self.msg(),dict(hit,record='recX'))]),'review')
            upload.assert_not_called()
            self.assertEqual(self.worker.photo(msg,[(self.msg(),hit)]),'photo')
            self.assertEqual(self.worker.photo(msg,[(self.msg(),hit)]),'photo')
            self.assertEqual(current['过程现场图片'],[{'file_token':'old'},{'file_token':'new'}])
            upload.assert_called_once()
            write.assert_called_once()

    def test_group_first_lookup_and_recheck_original(self):
        msg=self.msg()
        self.inbox.archive.merge(self.worker.room,[msg],time.time_ns())
        importer.observe(self.worker,msg,sync.notice(msg['text']))
        first=importer.earlier(self.runtime,msg['text'],'start')
        self.assertEqual(first['at'],msg['createTime'])
        self.assertIsNone(importer.earlier(self.runtime,msg['text'],'end'))
        self.inbox.archive.merge(self.worker.room,[dict(msg,text='已更正')],time.time_ns())
        self.assertIsNone(importer.earlier(self.runtime,msg['text'],'start'))

    def test_manual_preview_refresh_confirm_and_repeat(self):
        from lan_bitable_template_portal import dingtalk_binding as b
        msg=self.msg()
        self.inbox.archive.merge(self.worker.room,[msg],time.time_ns())
        self.inbox.connector.messages.return_value=[msg]
        t=self.worker.timeline
        t.detail.return_value={'revision':'v1','record':{'building':'B楼','title':'B楼事件'},
            'groups':[{'fields':[{'name':'事件进展响应时间','value':(self.now-30)*1000,'editable':True,'id':'reply'}]}],
            'warnings':[],'editable':True}
        t.save.return_value={'status':'completed'}
        args=dict(profile='a:u',cid='cid1',mid=msg['messageId'],target='recEvent')
        def call(action):
            return b.bind(self.inbox,{'user':{'open_id':'admin'}},'binding-'+action,args)
        preview=call('preview')
        self.assertEqual(preview['sent'],msg['createTime'])
        t.save.assert_not_called()
        args.update(proof=preview['proof'],confirm=True)
        with patch.object(b,'external_real_write_guard',return_value={'real_write_allowed':True}):
            t.detail.return_value['revision']='v2'
            with self.assertRaises(cli.DingTalkError):call('apply')
            t.save.assert_not_called()
            args.update(proof=call('preview')['proof'])
            self.inbox.connector.messages.return_value=[]
            with self.assertRaises(cli.DingTalkError):call('apply')
            self.inbox.connector.messages.return_value=[msg]
            self.assertTrue(call('apply')['done'])
            self.assertTrue(call('apply')['done'])
            self.worker.process([msg])
            t.save.assert_called_once()
            self.assertEqual(t.save.call_args.args[1]['changes'],{'target':{'reply':self.now*1000}})
            args['target']='recAnother'
            with self.assertRaises(cli.DingTalkError):call('apply')
        self.delivery.assert_not_called()

    def test_progress_only_changes_selected_time(self):
        from lan_bitable_template_portal.dingtalk_match import replace_progress,progress_times
        text='1、2026/12/01 09:01   2、2026/12/01 09:05'
        updated=replace_progress(text,1,cli.timestamp('2026-12-01 09:05:22'))
        self.assertEqual(updated,text+':22')
        self.assertEqual(len(progress_times(updated)),2)

    def test_notice_first_reconciles_plan_to_the_second_preserving_planned_time(self):
        from test_notice_timeline import TimelineTests, field, stamp, portal
        example=TimelineTests()
        example.setUp()
        self.addCleanup(example.doCleanups)
        example.profile['modules'].append('maintenance')
        service=example.runtime.service
        service.app_token,service.table_id='sourcebase','sourcetable'
        with patch.object(portal.config,'app_token','targetbase'),patch.object(portal.config,'table_id_weibao','targettable'):
            target={'楼栋':'A楼','名称':'隔离冷机维保','专业':'暖通','维保周期':'月度',
                    '计划开始时间':stamp(9),'计划结束时间':stamp(15),'实际开始时间':stamp(10),'实际结束时间':stamp(12)}
            plan={'楼栋':'A楼','专业类别':'暖通','计划维护月份':'12月','维护周期':'月度','计划开始维护时间':stamp(0),
                  '计划结束维护时间':stamp(15),'实际开始时间':stamp(10),'实际结束时间':stamp(12)}
            for table,rid,values in [('targettable','recNotice',target),('sourcetable','recPlan',plan)]:
                example.runtime.records[table]={rid:{'record_id':rid,'fields':values}}
                example.runtime.schemas[table]=[field(k,5 if '时间' in k else 1) for k in values]
            next(m for m in example.runtime.schemas['sourcetable'] if m['field_name']=='计划开始维护时间')['property']={'date_formatter':'yyyy/MM/dd'}
            example.store.upsert_notice_identity(dict(work_type='maintenance',source_work_type='maintenance',
                target_record_id='recNotice',target_app_token='targetbase',target_table_id='targettable',source_record_id='recPlan',
                source_app_token='sourcebase',source_table_id='sourcetable',start_time=stamp(9),plan_month='12月',maintenance_cycle='月度'))
            self.worker.timeline,self.worker.runtime,self.worker.session=example.page,example.runtime,example.session
            self.worker.store=example.store
            self.worker.guard=Mock()
            hit=dict(work='maintenance',record='recNotice',field='实际开始时间',op='original',action='start',
                     baseline=stamp(10),created=stamp(10)/1000)
            msg={'messageId':'source','createTime':'2026-12-01 10:03:41'}
            with patch.object(service,'_request_json',side_effect=lambda route,*,app_token,table_id:
                    {'data':{'record':copy.deepcopy(example.runtime.records[table_id][route.split('/')[-1]])}}), \
                 patch.object(service,'_load_raw_table_fields',side_effect=lambda *,app_token,table_id:example.runtime.schemas[table_id]):
                self.assertEqual(self.worker.correct(hit,msg),'synced')
                self.assertEqual(self.worker.correct(hit,msg),'synced')
                self.assertEqual(target['实际开始时间'],stamp(10)+221000)
                self.assertEqual(plan['实际开始时间'],stamp(10)+221000)
                self.assertEqual(plan['计划开始维护时间'],stamp(0))
                self.assertEqual(len(example.runtime.writes),2)
                plan['实际开始时间']=stamp(10)
                self.assertEqual(self.worker.correct({**hit,'op':'second-receipt'},msg),'synced')
                self.assertEqual(plan['实际开始时间'],stamp(10)+221000)
                self.assertEqual(len(example.runtime.writes),3)
                self.delivery.assert_not_called()

    def early_plan(self):
        from test_notice_timeline import TimelineTests, field, stamp, portal
        example = TimelineTests()
        example.setUp()
        self.addCleanup(example.doCleanups)
        example.profile['modules'].append('maintenance')
        runtime = example.runtime
        service = runtime.service
        service.app_token, service.table_id = 'sourcebase','sourcetable'
        self.enterContext(patch.object(portal.config,'app_token','targetbase'))
        self.enterContext(patch.object(portal.config,'table_id_weibao','targettable'))
        target = {'楼栋':'A楼','名称':'EA118_C01机房A楼冷机点检维护','专业':'暖通','维保周期':'每月',
                  '计划开始时间':stamp(9),'计划结束时间':stamp(15),'实际开始时间':stamp(9),
                  '实际结束时间':stamp(14),'维保状态':'结束'}
        plan = {'楼栋':'A楼','专业类别':'暖通','维护总项':target['名称'],'维护项目':'冷机',
                '计划维护月份':'12月','维护周期':'每月','计划开始维护时间':stamp(0)+7*86400000,
                '计划结束维护时间':stamp(0)+14*86400000,'实际开始时间':stamp(8),
                '实际结束时间':None,'维护实施状态':'进行中','是否出发变更':'否'}
        for table,rid,values in [('targettable','recNotice',target),('sourcetable','recPlan',plan)]:
            runtime.records[table]={rid:{'record_id':rid,'fields':values}}
            runtime.schemas[table]=[field(k,5 if '时间' in k else 1) for k in values]
        self.worker.timeline,self.worker.runtime,self.worker.session=example.page,runtime,example.session
        self.worker.store=example.store
        self.worker.guard=Mock()
        self.ctrl._get_ongoing.return_value=[]
        self.enterContext(patch.object(service,'_request_json',side_effect=lambda route,*,app_token,table_id:
            {'data':{'record':copy.deepcopy(runtime.records[table_id][route.split('/')[-1]])}}))
        self.enterContext(patch.object(service,'_load_raw_table_fields',side_effect=lambda *,app_token,table_id:runtime.schemas[table_id]))
        self.enterContext(patch.object(importer,'query_record_by_id',side_effect=lambda rid,kind:
            (True,copy.deepcopy(runtime.records['targettable'][rid]))))
        self.enterContext(patch.object(importer,'_target_rows',return_value=[dict(record_id='recNotice',raw_fields=target)]))
        service._read_maintenance_plan_month=Mock(return_value=[dict(record_id='recPlan',raw_fields=plan)])
        def message(status, when):
            text = f"【维保通告】状态：{status}\n【名称】{target['名称']}\n【时间】2026-12-01 09:00~2026-12-01 15:00\n【位置】A楼；"
            return dict(self.msg(status,text=text),createTime='2026-12-01 '+when)
        return runtime,plan,target,message('开始','09:09:11'),message('结束','14:46:17')

    def test_early_maintenance_matches_once_and_only_syncs_actual_times(self):
        runtime,plan,target,start,end=self.early_plan()
        saved=copy.deepcopy(plan)
        rows=runtime.service._read_maintenance_plan_month.return_value
        rows.extend([dict(record_id='recDaily',raw_fields={**plan,'维护周期':'冬季保温每日'}),
                     dict(record_id='recNext',raw_fields={**plan,'计划开始维护时间':plan['计划开始维护时间']+365*86400000})])
        for _ in range(2):
            for msg in (start,end):
                self.assertEqual(self.worker._correct_history(msg,{},{}),'synced')
        changes={'实际开始时间':cli.timestamp(start['createTime'])*1000,'实际结束时间':cli.timestamp(end['createTime'])*1000}
        self.assertEqual(plan,{**saved,**changes})
        self.assertEqual({k:target[k] for k in changes},changes)
        self.assertEqual(len(runtime.writes),4)
        self.assertEqual(self.worker.store.resolve_notice_identity(work_type='maintenance',
                         target_record_id='recNotice')['source_record_id'],'recPlan')
        self.delivery.assert_not_called()
        self.create.assert_not_called()

    def test_early_maintenance_ambiguity_or_plan_mismatch_never_rebinds(self):
        runtime,plan,target,start,end=self.early_plan()
        rows=runtime.service._read_maintenance_plan_month.return_value
        rows.append(dict(record_id='recSecond',raw_fields={**plan,'实际开始时间':None}))
        self.assertEqual(self.worker._correct_history(start,{},{}),'review')
        rows.pop()
        for change in ({'是否出发变更':'是'}, {'计划延期开始时间':plan['计划开始维护时间']},
                       {'实际开始时间':plan['计划开始维护时间']}):
            with patch.dict(plan,change):
                self.assertEqual(self.worker._correct_history(start,{},{}),'review')
        self.worker.store.upsert_notice_identity(dict(work_type='maintenance',source_record_id='recPlan',
                                                      target_record_id='recSomeoneElse'))
        self.assertEqual(self.worker._correct_history(start,{},{}),'review')
        self.assertFalse(runtime.writes)
        self.assertFalse(self.worker.store.resolve_notice_identity(work_type='maintenance',target_record_id='recNotice'))
        self.delivery.assert_not_called()
        self.create.assert_not_called()

    def test_early_maintenance_late_start_never_reopens_closed_notice(self):
        runtime,plan,target,start,end=self.early_plan()
        runtime._acquire_event_operation_lock=Mock(return_value=('lock','token',''))
        runtime._release_event_operation_lock=Mock()
        with patch.object(importer,'projection') as projection, patch.object(importer,'create_bitable_record_fields') as create, \
                patch.object(importer,'update_bitable_record_fields') as update:
            for msg in (end,start,end,start):
                self.assertEqual(importer.ingest(self.worker,msg),'bound')
            self.assertEqual(target['维保状态'],'结束')
            self.assertEqual(len(runtime.writes),4)
            for row in (plan,target):
                self.assertEqual(row['实际开始时间'],cli.timestamp(start['createTime'])*1000)
                self.assertEqual(row['实际结束时间'],cli.timestamp(end['createTime'])*1000)
            conflict = dict(start,messageId='another',createTime='2026-12-01 09:11:00')
            self.assertEqual(importer.ingest(self.worker,conflict),'review')
            changed = dict(start,messageId='new-end-window',text=start['text'].replace('15:00','16:00'))
            self.assertEqual(importer.ingest(self.worker,changed),'review')
            projection.assert_not_called()
            create.assert_not_called()
            update.assert_not_called()
            self.delivery.assert_not_called()

    def test_early_maintenance_time_only_checks_current_plan_again_and_respects_pending_user(self):
        runtime,plan,target,start,end=self.early_plan()
        wait={'state':'pending','operation_id':'manual','payload':{'source_record_id':'recPlan','target_record_id':'recElse'}}
        self.worker.store.queue_manual_notice_binding('test',wait)
        self.assertEqual(self.worker.process([start])['review'],1)
        self.assertFalse(runtime.writes)
        self.worker.store.update_manual_notice_binding('test','manual',{'state':'cancelled'})
        self.assertEqual(self.worker.process([start])['synced'],1)
        self.assertEqual(len(runtime.writes),2)
        plan['计划开始维护时间']+=86400000
        self.assertEqual(self.worker.process([end])['review'],1)
        self.assertIsNone(plan['实际结束时间'])
        self.assertEqual(len(runtime.writes),2)
        self.delivery.assert_not_called()
        self.create.assert_not_called()

    def maintenance_source(self):
        import threading
        from lan_bitable_template_portal import portal_service as portal
        self.rule['notices']=True
        with patch.object(chat.time,'time',return_value=self.now-300):
            self.inbox.save('admin',dict(profile='a:u',revision=2,rules={'cid1':self.rule}))
        self.worker=sync.Reconcile(self.inbox,self.inbox.config(),'cid1')
        self.ctrl._get_ongoing.return_value=[]
        self.runtime._acquire_event_operation_lock=Mock(return_value=('key','token',''))
        self.runtime._release_event_operation_lock=Mock()
        self.runtime.dispatch_notice_personal_messages=Mock()
        self.runtime._queue_source_end_sync=Mock()
        self.service._state_store=self.store
        self.service._jobs_lock=threading.RLock()
        self.service._refresh_lock=threading.RLock()
        self.service._jobs={}
        self.service._records=[]
        self.service._field_meta_by_name={}
        self.service._touch_state_cache_version=Mock()
        self.service._mark_local_notice_finished_from_target=Mock()
        self.service._business_notification_people=Mock(return_value=[dict(employee_no=portal.LI_SHILONG_EMPLOYEE_NO,
            open_id='ou_copy',selectable=True,name='模拟抄送')])
        self.enterContext(patch.dict(portal.BUILDING_OPEN_ID_MAP,{'B':'ou_building'}))
        self.enterContext(patch.object(portal,'external_real_write_guard',return_value={'real_write_allowed':True,'mock_external':False}))
        self.runtime.auth_manager.scope_allowed.return_value=True
        self.runner=type('IsolatedInboxRuntime',(server.PortalRuntime,),dict(service=self.service,
            state_store=self.store,auth_manager=self.runtime.auth_manager,clear_payload_cache=Mock()))
        self.sends=[]
        def send(text,recipients,message_uuid):
            self.sends.append((text,recipients[0],message_uuid))
            return True,'ok',[dict(open_id=recipients[0],ok=True,message_id='om_'+message_uuid,message_uuid=message_uuid)]
        self.private=self.enterContext(patch.object(portal,'send_text_to_open_ids',side_effect=send))
        self.created_target={}
        def create(kind,fields,**kw):
            self.created_target.update(fields)
            self.created_target['现场照片']=[{'file_token':'mock'}]
            return True,'recMaintenance'
        self.insert=self.enterContext(patch.object(importer,'create_bitable_record_fields',side_effect=create))
        self.change=self.enterContext(patch.object(importer,'update_bitable_record_fields',
            side_effect=lambda rid,kind,patch:(True,self.created_target.update(patch))))
        self.enterContext(patch.object(importer,'query_record_by_id',side_effect=lambda rid,kind:
            (True,dict(record_id=rid,fields=copy.deepcopy(self.created_target)))))
        self.rows=self.enterContext(patch.object(importer,'_target_rows',side_effect=lambda *args:
            [dict(record_id='recMaintenance',raw_fields=dict(self.created_target))] if self.created_target else []))
        day=cli.formatted(self.now)[:10]
        self.body=(f'【维保通告】状态：开始\n【名称】EA118_C01机房B楼空调点检维护\n'
                   f'【时间】{day} 09:30~{day} 18:30\n【位置】B楼\n【内容】空调维护\n【进度】准备就绪')
        return self.msg('start',text=self.body)

    def test_live_maintenance_source_start_update_end_and_personal_receipts(self):
        first=self.maintenance_source()
        mapping=importer.parse(self.service,first)['mapping']
        for n,stage in enumerate(('开始','更新','结束')):
            m=self.msg('stage'+str(n),n*60,self.body.replace('状态：开始','状态：'+stage).replace('准备就绪','进度'+str(n)))
            self.inbox.archive.merge(self.worker.room,[m],time.time_ns())
            with patch.object(importer.time,'time',return_value=self.now+n*60+1):
                result=self.worker.process([m])
            self.assertEqual(result['bound'],1,(result,self.store.get_document(chat.NS,'action:'+chat.digest(self.worker.room,m['messageId'],self.worker.rule))))
            self.service._jobs.clear()
            link=self.store.get_document(importer.BIND,chat.digest(self.worker.room,m['messageId']))
            self.assertEqual(self.service.get_job(link['personal_job'])['phase'],'success')
            self.runner.process_notice_personal_messages()
            self.worker.process([m])
            self.runner.process_notice_personal_messages()
            self.assertEqual(len(self.sends),2*(n+1))
            self.assertEqual({x[1] for x in self.sends[-2:]},{'ou_building','ou_copy'})
            self.assertTrue(all(m['text'] in x[0] for x in self.sends[-2:]))
            self.assertEqual(self.service.get_job(link['op'])['message_delivery_state'],'sent')
            if not n and mapping.get('site_images'):
                self.created_target[mapping['site_images']]=[{'file_token':'mock'}]
        self.assertEqual(self.created_target[mapping['actual_start']],self.now*1000)
        self.assertEqual(self.created_target[mapping['actual_end']],(self.now+120)*1000)
        self.assertEqual(len({x[2] for x in self.sends}),6)
        self.insert.assert_called_once()
        self.assertFalse(self.store.list_outbox_events('notice_dingtalk'))

    def duplicate_alerts(self):
        from lan_bitable_template_portal import portal_service as portal
        self.enterContext(patch.dict(portal.BUILDING_OPEN_ID_MAP,{'B':'ou_b','H':'ou_h'}))
        self.enterContext(patch.object(portal,'LI_SHILONG_OPEN_ID','ou_li'))
        return self.enterContext(patch.object(events.bot,'send_interactive_to_open_ids',return_value=(True,'ok',[])))

    def process_fresh(self, offset, *messages):
        room=self.worker.room
        archive=self.inbox.archive
        archive.merge(room,messages,time.time_ns())
        fresh=archive.by_ids(room,[m['messageId'] for m in messages])
        with patch.object(chat.time,'time',return_value=self.now+offset):
            return self.worker.process(list(fresh.values()))

    def test_duplicate_normal_edit_stays_on_original_through_photo_guard_and_end(self):
        first=self.maintenance_source()
        alert=self.duplicate_alerts()
        second=self.msg('second',20,self.body.replace('开始','新增'))
        result=self.process_fresh(30,second,first)
        self.assertEqual((result['duplicate_wait'],result['bound']),(1,1),result)
        self.assertIsNone(self.store.get_document(importer.BIND,chat.digest(self.worker.room,'second')))
        self.assertEqual(self.process_fresh(89,second)['duplicate_wait'],1)
        alert.assert_not_called()
        self.assertEqual(self.process_fresh(90,first,second)['duplicate'],1)
        self.assertEqual(self.process_fresh(180,second)['duplicate'],1)
        self.assertCountEqual([c.args[1][0] for c in alert.call_args_list],['ou_b','ou_h','ou_li'])
        self.assertEqual(len({c.kwargs['message_uuid'] for c in alert.call_args_list}),3)
        self.change.assert_not_called()
        corrected=dict(second,text=self.body.replace('开始','更新').replace('准备就绪','完成一半'))
        result=self.process_fresh(190,corrected)
        self.assertEqual(result['bound'],1,result)
        self.process_fresh(199,corrected)
        third=self.msg('third',210,self.body)
        self.assertEqual(self.process_fresh(211,third)['duplicate_wait'],1)
        end=dict(third,text=self.body.replace('开始','结束').replace('准备就绪','已完成'))
        f=importer.parse(self.service,first)['mapping']
        self.created_target[f['site_images']]=[]
        self.assertEqual(self.process_fresh(220,end)['review'],1)
        self.assertEqual(self.worker.sync_stage,'photos')
        self.created_target[f['site_images']]=[dict(file_token='fixture')]
        self.assertEqual(self.process_fresh(230,end)['bound'],1)
        self.process_fresh(290,first,corrected,end)
        self.assertEqual(alert.call_count,3)
        self.insert.assert_called_once()
        self.assertEqual(self.change.call_count,2)
        self.assertTrue(all(c.args[0]=='recMaintenance' for c in self.change.call_args_list))
        self.assertEqual(self.created_target[f['actual_start']],self.now*1000)
        self.assertEqual(self.created_target[f['actual_end']],(self.now+210)*1000)
        for mid,action in [('start','start'),('second','update'),('third','end')]:
            hit=self.store.get_document(importer.BIND,chat.digest(self.worker.room,mid))
            self.assertEqual((hit['record'],hit['action'],hit['done']),('recMaintenance',action,True))
        self.assertEqual(len(self.inbox.archive.get(self.worker.room,'third')['_edits']),1)

    def test_duplicate_event_corrected_before_reminder_keeps_one_chain(self):
        alert=self.duplicate_alerts()
        first=self.msg()
        again=self.msg('again',45)
        self.assertEqual(self.process_fresh(50,first,again)['duplicate_wait'],1)
        self.manager.process_messages()
        self.manager.process_metadata()
        update=dict(again,text=self.text.replace('新增','更新').replace('已通知','正在现场处理'))
        self.assertEqual(self.process_fresh(120,update)['event'],1)
        self.manager.process_messages()
        self.manager.process_metadata()
        third=self.msg('third',160)
        self.assertEqual(self.process_fresh(165,third)['duplicate_wait'],1)
        end=dict(third,text=self.text.replace('新增','结束').replace('已通知','已经恢复'))
        result=self.process_fresh(200,first,update,end)
        self.assertEqual(result['event'],3,result)
        self.manager.process_messages()
        self.manager.process_metadata()
        self.process_fresh(260,first,update,end)
        self.manager.process_messages()
        alert.assert_not_called()
        self.create.assert_called_once()
        self.assertEqual(self.delivery.call_count,3)
        records=self.store.list_documents(delivery.NS)
        self.assertEqual(len(records),1)
        record=records[0]['payload']
        self.assertEqual((record['state'],record['first_sent_at'],record['ended_at']),('ended',self.now,self.now+160))
        self.assertEqual(list(record['update_times'].values()),[self.now+45])
        self.assertEqual(len(record['operations']),3)

    def test_duplicate_rejects_changed_identity_sender_timestamp_target_and_recall(self):
        first=self.maintenance_source()
        alert=self.duplicate_alerts()
        other=self.msg('again',40,self.body)
        self.process_fresh(41,first,other)
        edited=dict(other,text=self.body.replace('开始','结束'))
        for suspect in (dict(edited,text=edited['text'].replace('B楼','C楼')),
                        dict(edited,text=edited['text'].replace('09:30','09:31')),
                        dict(edited,text=edited['text'].replace('维护','维护二')),
                        dict(edited,createTime=cli.formatted(self.now+42))):
            self.assertEqual(self.process_fresh(60,suspect)['review'],1)
        self.process_fresh(65,dict(edited,senderId='unknown'))
        with patch.object(importer,'resolve',return_value='recOther'):
            self.assertEqual(self.process_fresh(69,edited)['review'],1)
        self.store.put_document(chat.RECALLS,chat.digest(self.worker.room,'start'),{'status':'pending'})
        self.assertEqual(self.process_fresh(150,edited)['review'],1)
        self.insert.assert_called_once()
        self.change.assert_not_called()
        alert.assert_not_called()

    def test_duplicate_reminder_retries_only_definite_failure_and_deduplicates_h(self):
        alert=self.duplicate_alerts()
        first=self.msg(text=self.text.replace('B楼','H楼'))
        again=dict(first,messageId='again',createTime=cli.formatted(self.now+10))
        self.assertEqual(self.process_fresh(12,first,again)['duplicate_wait'],1)
        alert.side_effect=[(False,'',[{'failure_kind':'not_sent'}]),(True,'',[]),(True,'',[])]
        self.assertEqual(self.process_fresh(72,again)['duplicate_wait'],1)
        self.worker=sync.Reconcile(self.inbox,self.inbox.config(),'cid1')
        self.assertEqual(self.process_fresh(90,again)['duplicate_wait'],1)
        self.assertEqual(self.process_fresh(140,again)['duplicate'],1)
        self.assertEqual([c.args[1][0] for c in alert.call_args_list],['ou_h','ou_li','ou_h'])
        self.assertEqual(alert.call_args_list[0].kwargs,alert.call_args_list[-1].kwargs)
        self.assertEqual(self.process_fresh(180,dict(again,text=again['text']+'补充'))['duplicate'],1)
        self.assertEqual(alert.call_count,3)

    def test_duplicate_from_view_before_poll_and_i2_never_auto_upload(self):
        first=self.msg(text=self.text.replace('I3','I2'))
        alert=self.duplicate_alerts()
        self.process_fresh(10,first)
        again=dict(first,messageId='again',createTime=cli.formatted(self.now+30))
        self.inbox.archive.merge(self.worker.room,[again],time.time_ns())
        corrected=dict(again,text=again['text'].replace('新增','结束'))
        self.assertEqual(self.process_fresh(80,corrected)['event'],1)
        self.manager.process_messages()
        self.manager.process_metadata()
        self.create.assert_not_called()
        self.delivery.assert_not_called()
        alert.assert_not_called()
        self.assertEqual(self.store.list_documents(delivery.NS)[0]['payload']['state'],'ended')

    def test_duplicate_withdrawal_does_not_delete_original(self):
        first=self.msg()
        other=self.msg('again',15)
        alert=self.duplicate_alerts()
        self.process_fresh(16,first,other)
        self.manager.process_messages()
        self.manager.process_metadata()
        self.assertEqual(self.recalled(other)['status'],'ignored')
        self.process_fresh(130,first,other)
        alert.assert_not_called()
        self.assertEqual(self.store.list_documents(delivery.NS)[0]['payload']['state'],'active')
        self.create.assert_called_once()
        self.delivery.assert_called_once()

    def test_closed_event_recheck_requires_exact_chain_and_end(self):
        from lan_bitable_template_portal.event_notice_web import parse_event_metadata
        from lan_bitable_template_portal.event_notice_delivery import SCOPES
        meta=parse_event_metadata(self.service,self.text,SCOPES)
        raw={fields['occurrence_time']:cli.timestamp('2026-12-21 13:56:00')*1000,
             fields['level']:meta['level'],fields['building']:'B楼',fields['alarm_desc']:meta['summary'],
             fields['response_time']:self.now*1000,fields['end_time']:(self.now+120)*1000}
        end=self.msg('old-end',120,self.text.replace('新增','结束'))
        dest={'record_id':'recExisting','raw_fields':raw}
        self.worker.timeline.detail.return_value={'groups':[{'fields':[
            {'name':fields['end_time'],'value':(self.now+120)*1000}]}]}
        with patch.object(importer,'_target_rows',return_value=[dest]), patch.object(importer,
                'query_record_by_id',return_value=(True,{'record_id':'recExisting','fields':raw})):
            self.assertEqual(self.worker._closed_proof(end,sync.notice(end['text']),{},{}),'closed')
            raw[fields['end_time']]=None
            self.assertEqual(self.worker._closed_proof(end,sync.notice(end['text']),{},{}),'review')
        self.create.assert_not_called()
        self.delivery.assert_not_called()
        self.worker.timeline.save.assert_not_called()

    def test_duplicate_after_newer_progress_must_not_replace_latest(self):
        first=self.maintenance_source()
        again=self.msg('extra',10,self.body)
        alert=self.duplicate_alerts()
        self.process_fresh(15,first,again)
        newer=self.msg('newer',60,self.body.replace('开始','更新').replace('准备就绪','快完成了'))
        self.assertEqual(self.process_fresh(65,newer)['bound'],1)
        corrected=dict(again,text=again['text'].replace('开始','更新').replace('准备就绪','刚开始'))
        self.assertEqual(self.process_fresh(120,corrected)['review'],1)
        self.change.assert_called_once()
        self.insert.assert_called_once()
        alert.assert_not_called()

    def test_duplicate_tick_restart_and_late_correction_only_follows_live_id(self):
        first=self.maintenance_source()
        alert=self.duplicate_alerts()
        again=self.msg('again',40,self.body)
        self.inbox.started_at=self.now-5
        self.inbox.connector.messages.return_value=[first,again]
        with patch.object(chat.time,'time',return_value=self.now+55):
            self.inbox.tick()
        self.insert.assert_called_once()
        alert.assert_not_called()
        self.inbox.started_at=self.now+80
        with patch.object(chat.time,'time',return_value=self.now+118):
            self.inbox.tick()
        self.assertEqual(alert.call_count,3)
        unrelated=self.msg('unrelated',40,self.body.replace('空调点检','其他作业'))
        end=dict(again,text=self.body.replace('开始','结束').replace('准备就绪','维护完成'))
        def remote(profile,cid,start,finish):
            return [end,unrelated] if start<=self.now+40<finish else []
        self.inbox.connector.messages.side_effect=remote
        with patch.object(chat.time,'time',return_value=self.now+4500):
            self.inbox.tick()
        self.change.assert_not_called()
        photo=importer.parse(self.service,first)['mapping']['site_images']
        self.created_target[photo]=[{'file_token':'mock'}]
        with patch.object(chat.time,'time',return_value=self.now+4910):
            self.inbox.tick()
            self.inbox.tick()
        self.insert.assert_called_once()
        self.change.assert_called_once()
        self.assertEqual(self.created_target['实际结束时间'],(self.now+40)*1000)
        self.assertEqual(alert.call_count,3)
        self.assertIsNone(self.store.get_document(importer.BIND,chat.digest(self.worker.room,'unrelated')))

    def test_duplicate_unknown_alert_receipt_never_retries_or_echoes_same_id(self):
        alert=self.duplicate_alerts()
        first=self.msg()
        self.process_fresh(10,first)
        self.process_fresh(80,first)
        alert.assert_not_called()
        again=self.msg('extra',90)
        self.assertEqual(self.process_fresh(91,again)['duplicate_wait'],1)
        alert.side_effect=[TimeoutError(),(True,'',[]),(True,'',[])]
        self.assertEqual(self.process_fresh(160,again)['duplicate_check'],1)
        self.assertEqual(self.process_fresh(240,again)['duplicate_check'],1)
        self.assertCountEqual([c.args[1][0] for c in alert.call_args_list],['ou_b','ou_h','ou_li'])
        self.assertEqual(len(self.store.list_documents(delivery.NS)),1)

    def test_duplicate_cannot_attach_when_original_was_edited_to_another_building(self):
        alert=self.duplicate_alerts()
        first=self.maintenance_source()
        again=self.msg('second',25,self.body)
        self.process_fresh(30,first,again)
        self.inbox.archive.merge(self.worker.room,[dict(first,text=self.body.replace('B楼','C楼'))],time.time_ns())
        corrected=dict(again,text=self.body.replace('开始','更新'))
        self.assertEqual(self.process_fresh(100,corrected)['review'],1)
        self.insert.assert_called_once()
        self.change.assert_not_called()
        alert.assert_not_called()

    def closed_maintenance(self):
        first=self.maintenance_source()
        self.created_target.update(importer.parse(self.service,first)['fields'])
        self.created_target.update(维保状态='结束',实际结束时间=(self.now+120)*1000)
        self.worker.timeline.detail.return_value={'groups':[{'fields':[
            {'name':'实际开始时间','value':self.now*1000},
            {'name':'实际结束时间','value':(self.now+120)*1000}]}]}
        return first,self.msg('update',60,self.body.replace('开始','更新')),self.msg('end',120,self.body.replace('开始','结束'))

    def assert_no_closed_replay(self):
        self.insert.assert_not_called()
        self.change.assert_not_called()
        self.private.assert_not_called()
        self.runtime.dispatch_notice_personal_messages.assert_not_called()
        self.runtime._queue_source_end_sync.assert_not_called()
        self.worker.timeline.save.assert_not_called()
        self.assertFalse(self.store.list_outbox_events('qt_action'))
        self.assertFalse(self.store.list_outbox_events('notice_dingtalk'))

    def test_closed_notice_late_start_update_end_bind_without_reopening(self):
        rows=self.closed_maintenance()
        self.inbox.archive.merge(self.worker.room,rows,time.time_ns())
        with patch.object(importer,'projection',side_effect=AssertionError('已结束不可重放')):
            for _ in range(2):
                totals=self.worker.process(rows)
                self.assertEqual(totals['bound'],3,totals)
        with patch.object(self.inbox,'read_directory',return_value={'me':'owner'}):
            history=self.inbox.history('admin','a:u','cid1',rows[0]['createTime'][:10],False)['messages']
        self.assertEqual([m['outcome'] for m in history],['closed']*3)
        self.assert_no_closed_replay()

    def test_closed_no_update_time_column_matches_web_and_backfill_by_original_id(self):
        first,update,end=self.closed_maintenance()
        op=dict(operation_id='webUpdate',created_at=self.now+60,request={'action':'update'},
                result={'robot_payload':{'text':update['text']}},target_record_id='recMaintenance')
        with patch.object(self.store,'list_notice_remote_operations',return_value=[op]):
            self.assertEqual(self.worker.process([update])['bound'],1)
        self.assertEqual(self.worker._correct_history(dict(update,messageId='gap'),{},{}),'bound')
        too_late=self.msg('wrong',600,update['text'])
        self.assertEqual(self.worker._correct_history(too_late,{},{}),'review')
        self.assert_no_closed_replay()

    def test_closed_old_outcomes_rechecked_on_tick_without_active_cards_or_mass_replay(self):
        first,update,end=self.closed_maintenance()
        rows=[first,update,end]
        room=self.worker.room
        self.inbox.archive.merge(room,rows,time.time_ns())
        self.inbox.archive.results(room,{m['messageId']:(chat.digest(chat.version(m)),state)
                                        for m,state in zip(rows,['review','pending','review'])})
        self.inbox.started_at=self.now-20
        self.store.put_document(chat.NS,'status:'+chat.digest('a:u'),{'cid1':{'at':self.now+7100}})
        self.inbox.connector.messages.side_effect=lambda p,c,start,stop:[m for m in rows if start<=cli.timestamp(m['createTime'])<stop]
        with patch.object(time,'time',return_value=self.now+7200):
            self.inbox.tick()
            self.inbox.tick()
        results=self.inbox.archive.rows(room,self.now,self.now+180)
        self.assertEqual([m['_outcome'] for m in results],['closed']*3,self.inbox.status('a:u'))
        self.assertEqual(self.inbox.connector.messages.call_count,3)
        self.ctrl._get_ongoing.assert_not_called()
        self.assert_no_closed_replay()

    def test_closed_audit_preserves_ambiguous_edited_recalled_or_mismatched_evidence(self):
        first,update,end=self.closed_maintenance()
        archived=self.inbox.archive
        rows=[dict(update,messageId='edited'),dict(update,messageId='withdrawn'),first,end,update]
        archived.merge(self.worker.room,rows,time.time_ns())
        archived.results(self.worker.room,{m['messageId']:(chat.digest(chat.version(m)),'review') for m in rows})
        self.store.put_document(chat.RECALLS,chat.digest(self.worker.room,'withdrawn'),{'status':'pending'})
        self.created_target['实际开始时间']+=1000
        self.worker.timeline.detail.return_value['groups'][0]['fields'][1]['linked_times']=[{'value':None}]
        self.store.put_document(importer.BIND,chat.digest(self.worker.room,'update'),{'done':True,'work':'maintenance','action':'update','record':'recOther'})
        received=[dict(rows[0],text=update['text']+'改'),*rows[1:]]
        self.worker.recheck_closed(self.now+220,self.now+180,received)
        results=archived.rows(self.worker.room,self.now,self.now+180)
        self.assertEqual([r['_outcome'] for r in results],['review']*len(rows))
        self.rows.side_effect=lambda *args:[dict(record_id=rid,raw_fields=self.created_target) for rid in ('recA','recB')]
        self.assertEqual(self.worker._closed_proof(dict(update,messageId='ambiguous'),sync.notice(update['text']),{},{}),'review')
        self.assert_no_closed_replay()

    def test_maintenance_first_poll_accepts_only_trusted_current_window_and_shows_receipt(self):
        msg=self.maintenance_source()
        self.inbox.started_at=self.now-5
        self.inbox.connector.messages.return_value=[
            dict(msg,messageId='foreign',senderId='unknown'),
            dict(msg,messageId='archived',createTime=cli.formatted(self.now-60)),
            msg]
        self.store.put_document(chat.NS,'status:'+chat.digest('a:u'),{'cid1':{'at':self.now-5}})
        with patch.object(time,'time',return_value=self.now+2):
            self.inbox.tick()
            self.inbox.tick()
        status=self.inbox.status('a:u')['cid1']
        self.assertEqual(status.get('bound'),1,status)
        self.assertEqual(status.get('pending'),0)
        self.insert.assert_called_once()
        self.runner.process_notice_personal_messages()
        self.assertEqual(len(self.sends),2)
        with patch.object(self.inbox,'read_directory',return_value={'me':'owner'}):
            messages=self.inbox.history('admin','a:u','cid1',msg['createTime'][:10],False)['messages']
        by_id={m['messageId']:m for m in messages}
        self.assertEqual(by_id['start']['personalState'],'sent')
        self.assertEqual(by_id['foreign']['intakeHint'],'publisher')
        self.assertNotIn('personalState',by_id['archived'])
        self.assertTrue(by_id['archived']['archivedField'])

    def test_maintenance_existing_or_inflight_notice_never_creates_or_repeats_personal(self):
        msg=self.maintenance_source()
        self.service._jobs['web']={'phase':'uploading','prepared':{'text':msg['text']}}
        self.assertEqual(self.worker.process([msg])['pending'],1)
        self.service._jobs['web']['phase']='success'
        item=importer.parse(self.service,msg)
        self.created_target.update(item['fields'])
        with patch.object(self.worker,'correct',return_value='synced') as sync_time:
            self.assertEqual(self.worker.process([msg])['bound'],1)
            sync_time.assert_called_once()
        self.assertFalse(self.runner.process_notice_personal_messages())
        self.private.assert_not_called()
        self.insert.assert_not_called()
        self.runtime.dispatch_notice_personal_messages.assert_not_called()

    def test_maintenance_retry_after_projection_failure_recovers_target_and_queues_once(self):
        msg=self.maintenance_source()
        self.inbox.archive.merge(self.worker.room,[msg],time.time_ns())
        with patch.object(importer,'projection',side_effect=TimeoutError()):
            self.assertEqual(self.worker.process([msg])['pending'],1)
        self.private.assert_not_called()
        def history():
            with patch.object(self.inbox,'read_directory',return_value={'me':'owner'}):
                return self.inbox.history('admin','a:u','cid1',msg['createTime'][:10],False)['messages'][0]
        self.assertEqual(history()['syncStage'],'projection')
        self.rows.side_effect=lambda *args:[]
        self.assertEqual(self.worker.process([msg])['bound'],1)
        self.assertEqual(history()['personalState'],'pending')
        self.runner.process_notice_personal_messages()
        self.assertEqual(history()['personalState'],'sent')
        with patch.object(sync,'candidates',side_effect=AssertionError('已处理的消息不应重复扫描历史')):
            self.assertEqual(self.worker.process([msg])['bound'],1)
        self.insert.assert_called_once()
        self.assertEqual(self.private.call_count,2)

    def test_maintenance_recall_before_personal_worker_stops_delivery(self):
        msg=self.maintenance_source()
        self.assertEqual(self.worker.process([msg])['bound'],1)
        key=chat.digest(self.worker.room,msg['messageId'])
        self.store.put_document(chat.RECALLS,key,{'status':'pending'})
        self.runner.process_notice_personal_messages()
        job=self.service.get_job(self.store.get_document(importer.BIND,key)['op'])
        self.assertEqual(job['message_delivery_state'],'blocked')
        self.private.assert_not_called()

    def test_maintenance_recipient_retry_does_not_resend_successful_copy(self):
        msg=self.maintenance_source()
        self.assertEqual(self.worker.process([msg])['bound'],1)
        send=self.private.side_effect
        failed=[]
        def maybe_fail(text,recipients,message_uuid):
            if recipients==['ou_copy'] and not failed:
                failed.append(message_uuid)
                return False,'模拟未发送',[dict(open_id='ou_copy',ok=False,failure_kind='not_sent')]
            return send(text,recipients,message_uuid)
        self.private.side_effect=maybe_fail
        self.runner.process_notice_personal_messages()
        job_id=self.store.get_document(importer.BIND,chat.digest(self.worker.room,msg['messageId']))['op']
        self.assertEqual(self.service.get_job(job_id)['message_delivery_state'],'pending')
        self.worker.process([msg])
        with patch.object(time,'time',return_value=time.time()+90):
            self.runner.process_notice_personal_messages()
        self.assertEqual([row[1] for row in self.sends],['ou_building','ou_copy'])
        self.assertEqual(self.sends[-1][2],failed[0])
        self.assertTrue(self.service.get_job(job_id)['message_sent'])
        self.insert.assert_called_once()

    def test_other_notice_types_dedupe_or_ingest_one_start(self):
        self.runtime.auth_manager.account_profile.return_value['modules']+=list(sync.NOTICE_TYPE_BY_WORK_TYPE)
        self.runtime._acquire_event_operation_lock=Mock(return_value=('key','token',''))
        self.runtime._release_event_operation_lock=Mock()
        self.service._state_store=self.store
        self.service._field_meta_by_name={}
        day=cli.formatted(self.now)[:10]
        for work,kind in [*sync.NOTICE_TYPE_BY_WORK_TYPE.items(),('power','下电通告'),('power','上下电通告')]:
            text=f'【{kind}】状态：开始\n【名称】EA118_C01机房B楼测试操作\n【时间】{day} 09:30~{day} 18:30\n【位置】B楼\n【发现故障时间】{day} 09:01\n【进度】现场操作中'
            msg=self.msg(kind,text=text)
            item=importer.parse(self.service,msg)
            target='rec'+work+str(len(kind))
            with self.subTest(work=work),patch.object(importer,'resolve',return_value='') as resolve, \
                patch.object(importer,'create_bitable_record_fields',return_value=(True,target)) as create, \
                patch.object(importer,'query_record_by_id',return_value=(True,{'record_id':target,'fields':item['fields']})):
                self.assertEqual(importer.ingest(self.worker,msg),'bound')
                self.assertEqual(importer.ingest(self.worker,msg),'bound')
                create.assert_called_once()
                resolve.return_value=target
                field=sync.field_name(work,'start')
                self.worker.timeline.detail.return_value={'groups':[{'fields':[{'name':field,'value':self.now*1000}]}]}
                self.assertEqual(importer.ingest(self.worker,dict(msg,messageId='second'+kind)),'bound')
                create.assert_called_once()
                resolve.return_value=None
                self.assertEqual(importer.ingest(self.worker,dict(msg,messageId='ambiguous'+kind)),'review')
                create.assert_called_once()

    def test_each_step_edit_patches_only_its_own_message_and_retries_without_sending(self):
        receipts = ['om_start','om_update','om_end']
        self.delivery.side_effect=[(True,'',[{'message_id':mid,'sender_app_id':'app'}]) for mid in receipts]
        for i, action in enumerate(('新增','更新','结束')):
            text=self.text.replace('新增',action)
            original=self.msg(str(i),i*60,text)
            self.assertEqual(self.worker.process([original])['event'],1)
            self.manager.process_messages()
            self.manager.process_metadata()
            edited={**original,'_edits':[{'text':text}],'text':text.replace('已通知','已沟通')}
            with patch.object(events,'update_feishu',side_effect=[TimeoutError(),None]) as update:
                self.assertEqual(self.worker.process([edited])['edit_wait'],1)
                self.assertEqual(self.worker.process([edited])['edited'],1)
                self.worker.process([edited])
                self.assertEqual([c.args[0]['message_id'] for c in update.call_args_list],[receipts[i]]*2)
                self.assertTrue(all(c.args[1]==text for c in update.call_args_list))
                self.assertEqual([c.kwargs['sent'] for c in update.call_args_list],[self.now+i*60]*2)
                suffix='（钉钉发送时间：'+original['createTime'][11:16].replace(':','：')+'）'
                self.assertEqual(self.delivery.call_args.args[1]['text'],text+'\n'+suffix)
                self.assertEqual(self.store.list_documents(delivery.NS)[0]['payload']['text'],edited['text'])
        self.create.assert_called_once()
        self.assertEqual(self.delivery.call_count,3)
        self.assertEqual(self.store.list_documents(delivery.NS)[0]['payload']['state'],'ended')

    def test_untrusted_wrong_building_and_unknown_event_never_send(self):
        for m in (dict(self.msg(),senderId='outsider'),self.msg(text=self.text.replace('B楼I3级','')),
                  self.msg(text=self.text.replace('新增','结束')),self.msg(text=self.text.replace('【时间】','【未给】'))):
            self.worker.process([m])
        self.assertFalse(self.store.list_documents(delivery.NS))
        self.assertFalse(self.store.list_outbox_events(delivery.CHANNEL))
        self.delivery.assert_not_called()

    def test_account_change_before_delivery_suppresses_send(self):
        self.worker.process([self.msg()])
        self.inbox.save('admin',{'profile':'b:v','revision':2})
        self.manager.process_messages()
        self.delivery.assert_not_called()
        self.assertEqual(self.store.list_documents(delivery.OPS)[0]['payload']['state'],'failed')

    def test_incomplete_window_and_late_edit(self):
        msg=self.msg()
        self.inbox.connector.messages.return_value=[msg]
        self.inbox.tick()
        self.manager.process_messages()
        self.manager.process_metadata()
        self.inbox.connector.messages.side_effect=cli.DingTalkError('读取不完整')
        success=self.inbox.status('a:u')['cid1']['at']
        self.inbox.tick()
        self.assertEqual(self.inbox.status('a:u')['cid1']['at'],success)
        self.assertIn('error',self.inbox.status('a:u')['cid1'])
        self.inbox.connector.messages.side_effect=None
        self.inbox.connector.messages.return_value=[]
        self.inbox.archive.merge(self.worker.room,[dict(msg,text=msg['text']+'补充信息')],time.time_ns())
        with patch.object(chat.time,'time',return_value=self.now+3900),patch.object(events,'update_feishu') as edit:
            self.inbox.tick()
            self.inbox.tick()
            edit.assert_called_once()
        self.delivery.assert_called_once()

    def test_multiple_pins_persist_per_user_and_profile_without_config_changes(self):
        cfg=self.inbox.config()
        groups=[{'id':cid,'name':'同名群'} for cid in ('cid1','cid2','cid3')]
        self.inbox.connector.directory.return_value={'me':'my-id','groups':groups}
        def pin(cid,value=True):
            return self.inbox.set_pin('admin','a:u',cid,value)['pinned']
        self.assertEqual(pin('cid1'),['cid1'])
        self.assertEqual(pin('cid3'),['cid3','cid1'])
        self.assertEqual(pin('cid2'),['cid2','cid3','cid1'])
        self.assertEqual(pin('cid1'),['cid2','cid3','cid1'])
        reopened=chat.Inbox(self.ctrl,self.runtime)
        self.assertEqual(reopened.pinned_groups('admin','a:u',groups),['cid2','cid3','cid1'])
        self.assertEqual(reopened.pinned_groups('admin','a:u',groups[:1]),['cid1'])
        self.assertFalse(reopened.pinned_groups('viewer','a:u',groups))
        self.assertFalse(reopened.pinned_groups('admin','b:v',groups))
        self.assertEqual(pin('cid3',False),['cid2','cid1'])
        self.assertEqual(pin('cid3',False),['cid2','cid1'])
        for cid,value,status in (('unknown',True,403),('cid1','false',400),('',True,400)):
            with self.assertRaises(cli.DingTalkError) as err:
                pin(cid,value)
            self.assertEqual(err.exception.status,status)
        with self.assertRaises(cli.DingTalkError) as err:
            self.inbox.set_pin('admin','b:v','cid1',True)
        self.assertEqual(err.exception.status,409)
        self.assertEqual(self.inbox.config(),cfg)
        self.inbox.connector.messages.assert_not_called()

    def test_personal_pin_order_is_durable_scoped_and_conflict_safe(self):
        cfg=self.inbox.config()
        groups=[{'id':cid,'name':'同名群'} for cid in ('cid1','cid2','cid3','cid4')]
        self.inbox.connector.directory.return_value={'me':'my-id','groups':groups}
        for group in groups[:3]:
            self.inbox.set_pin('admin','a:u',group['id'],True)
        before=['cid3','cid2','cid1']
        after=['cid1','cid3','cid2']
        def save(previous,order):
            return self.inbox.reorder_pins('admin','a:u',previous,order)['pinned']
        self.assertEqual(save(before,after),after)
        self.assertEqual(save(before,after),after)  # Retry after an uncertain response.
        reopened=chat.Inbox(self.ctrl,self.runtime)
        self.assertEqual(reopened.pinned_groups('admin','a:u',groups),after)
        self.assertFalse(reopened.pinned_groups('admin','b:v',groups))
        self.assertFalse(reopened.pinned_groups('viewer','a:u',groups))
        for base,order,code in ((before,before,409),(after,after[:2],403),
                                (after,['cid1','cid1','cid3'],400),(after,['cid1','cid2','cid4'],403),
                                (after,['cid3',{}],400),(after,'cid2',400)):
            with self.assertRaises(cli.DingTalkError) as err:
                save(base,order)
            self.assertEqual(err.exception.status,code)
        self.assertEqual(reopened.pinned_groups('admin','a:u',groups),after)
        # Momentarily invisible groups keep their place when they become available again.
        self.inbox.connector.directory.return_value={'me':'my-id','groups':groups[:2]}
        self.assertEqual(save(['cid1','cid2'],['cid2','cid1']),['cid2','cid1'])
        self.assertEqual(reopened.pinned_groups('admin','a:u',groups),['cid2','cid3','cid1'])
        self.inbox.connector.directory.return_value={'me':'my-id','groups':groups}
        self.assertEqual(self.inbox.set_pin('admin','a:u','cid4',True)['pinned'],['cid4','cid2','cid3','cid1'])
        self.assertEqual(self.inbox.set_pin('admin','a:u','cid3',False)['pinned'],['cid4','cid2','cid1'])
        self.assertEqual(self.inbox.config(),cfg)
        self.inbox.connector.messages.assert_not_called()

    def test_view_module_only_reads_listened_group_denies_post_and_revocation(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from lan_bitable_template_portal import dingtalk_inbox_routes as routes
        from lan_bitable_template_portal.module_access import module_denial
        app=FastAPI()
        session={'user':{'open_id':'viewer'}}
        self.ctrl._current_session.return_value=session
        self.ctrl._request_base_url.return_value='http://testserver'
        self.ctrl._read_json_request = AsyncMock(return_value={})
        self.runtime.auth_manager.account_profile.return_value=dict(enabled=True,role='building',level='L4',modules=['dingtalk_messages'])
        self.inbox.connector.directory.return_value=dict(self.inbox.connector.directory.return_value,
            groups=[{'id':'cid1','name':'测试群'},{'id':'cid2','name':'非监听群'},{'id':'cid3','name':'其他群'}])
        self.inbox.connector.messages.return_value=[]
        self.inbox.save = Mock(side_effect=AssertionError('configure forbidden'))
        headers={'Origin':'http://testserver'}
        with patch.object(routes,'Inbox',return_value=self.inbox),patch.object(routes,'topic_execution',return_value=None):
            routes.install_inbox(app,self.ctrl,self.runtime)
            @app.middleware('http')
            async def guard(request,call_next):
                denied=await module_denial(request,self.ctrl,self.runtime)
                return denied if denied is not None else await call_next(request)
            client=TestClient(app)
            page=client.get(routes.PAGE,follow_redirects=False)
            self.assertEqual(page.status_code,302)
            groups=client.get(routes.API+'/groups',params={'profile':'a:u'})
            self.assertEqual(groups.status_code,200)
            self.inbox.connector.directory.side_effect=cli.DingTalkError('changed',409)
            self.assertEqual(client.get(routes.API+'/groups',params={'profile':'a:u'}).status_code,409)
            self.inbox.connector.directory.side_effect=None
            groups=client.get(routes.API+'/groups',params={'profile':'a:u'})
            self.assertEqual(groups.status_code,200)
            self.assertEqual([g['id'] for g in groups.json()['data']['groups']],['cid1'])
            def pin(cid,origin=headers):
                self.ctrl._read_json_request.return_value={'cid':cid,'pinned':True,'owner':'admin'}
                return client.post(routes.API+'/pin',params={'profile':'a:u'},headers=origin,json={})
            self.assertEqual(pin('cid1',{}).status_code,403)
            self.assertEqual(pin('cid2').status_code,403)
            self.assertEqual(pin('cid1').json()['data']['pinned'],['cid1'])
            self.assertEqual(client.get(routes.API+'/groups',params={'profile':'a:u'}).json()['data']['pinned'],['cid1'])
            self.assertFalse(self.inbox.pinned_groups('admin','a:u',[{'id':'cid1'}]))
            cfg=self.inbox.config()
            cfg['accounts']['a:u']['cid2']=self.rule
            self.store.put_document(chat.NS,'settings',cfg)
            self.assertEqual(pin('cid2').status_code,200)
            def reorder(origin=headers):
                self.ctrl._read_json_request.return_value={'previous':['cid2','cid1'],'order':['cid1','cid2']}
                return client.post(routes.API+'/pin-order',params={'profile':'a:u'},headers=origin,json={})
            self.assertEqual(reorder({}).status_code,403)
            self.assertEqual(reorder().json()['data']['pinned'],['cid1','cid2'])
            del cfg['accounts']['a:u']['cid2']
            self.store.put_document(chat.NS,'settings',cfg)
            self.assertEqual(reorder().status_code,409)
            self.assertEqual(client.get(routes.API+'/groups',params={'profile':'a:u'}).json()['data']['pinned'],['cid1'])
            session['temporary']=True
            self.assertEqual(pin('cid1').status_code,403)
            self.assertEqual(reorder().status_code,403)
            session.pop('temporary')
            message=self.msg()
            self.inbox.archive.merge(self.worker.room,[message],time.time_ns())
            result=client.get(routes.API+'/history',params={'profile':'a:u','cid':'cid1','day':message['createTime'][:10]})
            self.assertEqual(result.status_code,200)
            self.assertEqual(result.json()['data']['messages'][0]['messageId'],message['messageId'])
            self.inbox.connector.messages.assert_not_called()
            self.assertEqual(client.get(routes.API+'/members',params={'profile':'a:u','cid':'cid1'}).status_code,403)
            self.assertEqual(client.get(routes.API+'/history',params={'profile':'a:u','cid':'cid2'}).status_code,403)
            self.assertEqual(client.get(routes.API+'/history',params={'profile':'a:u','cid':'cid3'}).status_code,403)
            self.runtime.auth_manager.account_profile.return_value['modules']=['dingtalk_settings']
            self.assertEqual(client.get(routes.API+'/history',params={'profile':'a:u','cid':'cid1'}).status_code,403)
            self.assertEqual(client.post(routes.API+'/configure',params={'profile':'a:u'},headers=headers,json={}).status_code,403)
            self.assertEqual(client.get(routes.API+'/groups').status_code,403)
            self.inbox.save.assert_not_called()
            self.runtime.auth_manager.account_profile.return_value['modules']=[]
            self.assertEqual(client.get(routes.PAGE,follow_redirects=False).status_code,403)
            self.assertEqual(pin('cid1').status_code,403)
            self.assertEqual(client.get(routes.API+'/history',params={'profile':'a:u','cid':'cid1'}).status_code,403)
            client.close()

    def test_inbox_routes_require_real_owner_and_same_origin(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from lan_bitable_template_portal import dingtalk_inbox_routes as routes
        app=FastAPI()
        self.ctrl._current_session.return_value={'user':{'open_id':'admin'}}
        self.ctrl._request_base_url.return_value='http://testserver'
        self.inbox.connector.profiles.return_value=[]
        with patch.object(routes,'Inbox',return_value=self.inbox),patch.object(routes,'topic_execution',return_value=None):
            routes.install_inbox(app,self.ctrl,self.runtime)
            client=TestClient(app)
            self.assertEqual(client.get(routes.API+'/settings').status_code,200)
            self.assertEqual(client.post(routes.API+'/login',headers={'Origin':'http://external.invalid'}).status_code,403)
            self.assertEqual(client.get(routes.API+'/login').status_code,405)
            self.inbox.connector.login.assert_not_called()
            headers = {'Origin':'http://testserver'}
            client.cookies.set(routes.AUTH_COOKIE_NAME,'first-session')
            self.ctrl._read_json_request = AsyncMock(return_value={'id':'test'})
            self.inbox.connector.login.return_value = {'id':'test','state':'starting'}
            self.inbox.connector.login_status.return_value = {'id':'test','state':'waiting'}
            result = client.post(routes.API+'/login',headers=headers,json={})
            self.assertEqual(result.status_code, 200)
            self.assertIn('no-store', result.headers['cache-control'])
            key = self.inbox.connector.login.call_args.args[0]
            for action in ['login-status','login-cancel']:
                self.assertEqual(client.get(routes.API+'/'+action).status_code,405)
                self.assertEqual(client.post(routes.API+'/'+action,headers=headers,json={'id':'test'}).status_code,200)
                self.inbox.connector.login_status.assert_called_with(key,'test',action=='login-cancel')
            client.cookies.set(routes.AUTH_COOKIE_NAME,'second-session')
            client.post(routes.API+'/login-status',headers=headers,json={'id':'test'})
            self.assertNotEqual(self.inbox.connector.login_status.call_args.args[0],key)
            self.ctrl._current_session.return_value={'user':{'open_id':'admin'},'impersonation':True}
            self.assertEqual(client.get(routes.API+'/settings').status_code,403)
            self.ctrl._current_session.return_value={'user':{'open_id':'other'}}
            self.assertEqual(client.get(routes.API+'/settings').status_code,403)
            client.close()

    def test_group_footer_uses_original_beijing_time_on_edit_and_retry(self):
        stamp=cli.timestamp('2027-01-01 00:04:53')
        footer='\n（钉钉发送时间：00：04）'
        self.assertEqual(cli.event_group_text('原文',None),'原文')
        self.assertEqual(cli.event_group_text('原文'+footer,stamp),'原文'+footer)
        proof={'message_id':'om_A','chat_id':'oc_A','sender_app_id':'app'}
        for existing in ('原文','原文'+footer,'外部修改'+footer):
            def read(t):
                return {'code':0,'data':{'items':[{'message_id':'om_A','chat_id':'oc_A',
                    'msg_type':'text','body':{'content':json.dumps({'text':t})}}]}}
            with patch.object(events.bot,'current_app_credentials',return_value=('app','')), \
                    patch.object(events.bot,'_get_tenant_access_token',return_value=('fixture','')), \
                    patch.object(events.bot,'_request_json',side_effect=[
                        read(existing),{'code':0},read('修订'+footer),read('修订'+footer)]) as req:
                if existing.startswith('外部修改'):
                    with self.assertRaises(ValueError):
                        events.update_feishu(proof,'原文','修订',sent=stamp)
                    self.assertEqual(req.call_count,1)
                    continue
                events.update_feishu(proof,'原文','修订',sent=stamp)
                events.update_feishu(proof,'原文','修订',sent=stamp)
                self.assertEqual([c.args[0] for c in req.call_args_list],['GET','PUT','GET','GET'])
                self.assertEqual(json.loads(req.call_args_list[1].kwargs['json_payload']['content'])['text'],'修订'+footer)

    def test_feishu_in_place_verify_and_uncertain_retry(self):
        proof={'message_id':'om_A','chat_id':'oc_A','sender_app_id':'app'}
        def read(text):
            return {'code':0,'data':{'items':[{'message_id':'om_A','chat_id':'oc_A',
                    'msg_type':'text','body':{'content':json.dumps({'text':text})}}]}}
        with patch.object(events.bot,'current_app_credentials',return_value=('app','')), \
                patch.object(events.bot,'_get_tenant_access_token',return_value=('fixture','')), \
                patch.object(events.bot,'_request_json',side_effect=[read('old'),{'code':0},read('new'),read('new')]) as req:
            events.update_feishu(proof,'old','new')
            events.update_feishu(proof,'old','new')
            self.assertEqual([r.args[0] for r in req.call_args_list],['GET','PUT','GET','GET'])
        self.delivery.assert_not_called()
