import datetime as dt
from concurrent.futures import ThreadPoolExecutor
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from bin.test_learning import learning, FakeCloud
from lan_bitable_template_portal import learning_reminders as reminders


class ShiftReminderTests(TestCase):
    def test_entry_month_skips_queued_reminder_and_resumes_on_anniversary(self):
        day = '2026-10-10'
        key = f'shift:{day}:白:ou_external'
        self.people['people']['external']['entry_date'] = '2026-09-11'
        with self.service.transaction() as conn:
            self.service._put('notification', key, {'id': key, 'kind': 'shift', 'scope': '', 'date': day,
                'open_id': 'ou_external', 'shift': '白', 'status': 'pending', 'message': 'fixture'}, conn)
        self.run_at(13)
        self.sender.assert_not_called()
        self.assertEqual(self.service._get('notification', key)['status'], 'skipped_onboarding')
        self.service = self.make_service()
        self.run_at(13, 11)
        self.assertEqual([call.args[0] for call in self.sender.call_args_list], ['ou_external'])

    def test_entry_month_clips_month_end_and_rejects_ambiguous_identity(self):
        from lan_bitable_template_portal.learning_onboarding import daily_eligibility, normalize_entry_date
        person = {'open_id': 'ou_id'}
        date_field = dt.datetime(2024, 1, 31, 0, tzinfo=learning.TZ).timestamp() * 1000
        row = {'selectable': True, 'login_ids': ['ou_id'], 'entry_date': normalize_entry_date(date_field)}
        directory = {'recA': row}
        self.assertEqual(row['entry_date'], '2024-01-31')
        self.assertEqual(daily_eligibility(person, '2024-02-28', directory), ('exempt', '2024-02-29'))
        self.assertEqual(daily_eligibility(person, '2024-02-29', directory), ('eligible', '2024-02-29'))
        self.assertEqual(daily_eligibility(person, '2024-02-28', directory | {'recB': row}), ('unknown', ''))
        self.assertEqual(normalize_entry_date(['2024-01-30', '2024-01-31']), '')

    def test_existing_local_publication_sends_before_cloud_maintenance_failure(self):
        self.service._restored = True
        with self.service.transaction() as conn:
            self.service._put('publication','personal:2026-10-10',{'date':'2026-10-10'},conn,False)
        with patch.object(self.service,'_tick',side_effect=OSError('cloud unavailable')), \
             patch('lan_bitable_template_portal.learning_engagement.send_due'):
            with self.assertRaises(OSError):
                self.service.tick(dt.datetime(2026,10,10,13,tzinfo=learning.TZ))
            with self.assertRaises(OSError):
                self.service.tick(dt.datetime(2026,10,10,13,1,tzinfo=learning.TZ))
        self.assertEqual([call.args[0] for call in self.sender.call_args_list],['ou_external'])

    def test_partial_roster_does_not_drop_issues_or_block_valid_people(self):
        self.reader.return_value={'people':self.reader.return_value,
            'issues':[{'name':'待核对人员','scope':'H','reason':'班次待核对'}]}
        self.run_at(13)
        self.assertEqual([call.args[0] for call in self.sender.call_args_list],['ou_external'])
        self.assertEqual(len(self.service._get('local','shift_roster')['issues']),1)
        self.assertIn('班次待核对',self.service._last_error)

    def test_update_restart_restores_local_schedule_before_cloud_refresh_without_resending(self):
        with self.service.transaction() as conn:
            self.service._put('publication','personal:2026-10-10',{'date':'2026-10-10'},conn,False)
            self.service._put('local','personnel_table_v1',{'prepared':True},conn,False)
        for _ in range(2):
            self.service=self.make_service()
            self.service.cloud.personnel_only_storage=True
            with patch.object(self.service.cloud,'load_entities',side_effect=AssertionError('Must restore locally')), \
                 patch.object(self.service,'_tick',side_effect=OSError('maintenance unavailable')), \
                 patch('lan_bitable_template_portal.learning_engagement.send_due'):
                with self.assertRaises(OSError):
                    self.service.tick(dt.datetime(2026,10,10,5,tzinfo=dt.timezone.utc))
            self.assertTrue(self.service._restored)
        self.sender.assert_called_once()
        self.assertEqual(self.sender.call_args.args[0],'ou_external')

    def test_substitute_failed_personal_delivery_alerts_duty_building_only_once(self):
        day = '2026-10-10'
        self.service._dated_roster = True
        self.people['people']['external'].update(scopes=['B'], account_nature='无账号')
        self.reader.return_value = {'source_date': day, 'dated_source': True, 'people': [
            {'record_id': 'external', 'home_scope': 'B', 'name': '外部人员', 'open_id': 'ou_external',
             'scope': 'A', 'shift': '白', 'employee_linked': True}]}
        with self.service.transaction() as conn:
            self.service._put('publication', self.service._publication_key(day), {'date': day}, conn, False)
        self.sender.side_effect = lambda recipient, *args: (
            (False, 'rejected', [{'open_id': recipient, 'ok': False, 'failure_kind': 'bot_unavailable'}])
            if recipient == 'ou_external' else (True, '', []))
        self.run_at(13)
        self.service = self.make_service()
        self.service._dated_roster = True
        self.run_at(13)
        self.assertEqual([c.args[0] for c in self.sender.call_args_list], ['ou_external', 'A'])

    def test_access_alerts_remain_separate_by_building_and_shift(self):
        self.people['people']['external']['account_nature']='非VNET'
        self.people['people']['night']['account_nature']='非VNET'
        self.people['people']['other']={'name':'另一楼人员','scopes':['H'],'selectable':True,
            'account_nature':'非VNET','login_ids':['ou_other']}
        self.reader.return_value.append({'name':'另一楼人员','scope':'H','shift':'白','open_id':'ou_other'})
        self.sender.side_effect=lambda recipient,*args:(False,'rejected',[{'open_id':recipient,'ok':False,'code':230013}]) if recipient.startswith('ou_') else (True,'',[])
        self.run_at(13)
        self.run_at(20)
        jobs=[job for job in self.service._all('notification') if job.get('kind')=='app_access']
        self.assertEqual({(job['scope'],job['shift']) for job in jobs},{('A','白'),('A','夜'),('H','白')})
        self.assertEqual(len({job['id'] for job in jobs}),3)
        self.assertEqual(len([c for c in self.sender.call_args_list if c.args[0]=='H']),1)
        for job in jobs:
            self.assertEqual(len(job['members']),1)
            self.assertEqual(job['status'],'sent')

    def test_denied_non_vnet_recipients_are_grouped_for_duty_and_retry_independently(self):
        self.people['people']['external']['account_nature']='非VNET'
        self.people['people']['second']={'name':'外部人员二','scopes':['A'],'selectable':True,
            'account_nature':'非VNET','login_ids':['ou_second']}
        self.people['people']['vnet']={'name':'VNET人员','scopes':['A'],'selectable':True,
            'account_nature':'VNET','login_ids':['ou_vnet']}
        self.reader.return_value += [{'name':name,'scope':'A','shift':'白','open_id':oid}
            for name,oid in [('外部人员二','ou_second'),('VNET人员','ou_vnet')]]
        def send(recipient,*args):
            if recipient in {'ou_external','ou_second','ou_vnet'}:
                return False,'rejected',[{'open_id':recipient,'ok':False,'code':230013}]
            return True,'ok',[]
        self.sender.side_effect=send
        with patch.object(learning.time,'time',return_value=1000):self.run_at(13)
        forwards=[call for call in self.sender.call_args_list if call.args[0]=='A']
        self.assertEqual(len(forwards),1)
        card=forwards[0].args[1]
        self.assertIn('外部人员二',card['elements'][0]['text']['content'])
        self.assertNotIn('VNET人员',card['elements'][0]['text']['content'].split('：',1)[-1].split('。',1)[0])
        self.assertEqual(card['elements'][-1]['actions'][0]['url'],reminders.APP_ACCESS_URL)
        self.service=self.make_service()
        self.sender.side_effect=lambda *args:(True,'ok',[])
        with patch.object(learning.time,'time',return_value=1301):self.run_at(13)
        with patch.object(learning.time,'time',return_value=30000):self.run_at(20)
        self.assertEqual(sum(call.args[0]=='A' for call in self.sender.call_args_list),1)
        self.assertEqual(sum(call.args[0]=='ou_night' for call in self.sender.call_args_list),1)
        self.assertEqual(self.service._get('notification','shift:2026-10-10:白:ou_external')['status'],'sent')

    def test_network_failure_does_not_trigger_application_request_and_duty_failure_is_durable(self):
        self.people['people']['external']['account_nature']='非VNET'
        self.sender.side_effect=OSError('network')
        with patch.object(learning.time,'time',return_value=1000):self.run_at(13)
        self.assertFalse(any(n.get('kind')=='app_access' for n in self.service._all('notification')))
        def send(recipient,*args):
            return (False,'rejected',[{'open_id':recipient,'ok':False,'failure_kind':'bot_unavailable'}]) if recipient.startswith('ou_') else (False,'duty offline',[])
        self.sender.side_effect=send
        with patch.object(learning.time,'time',return_value=1301):self.run_at(13)
        notice=next(n for n in self.service._all('notification') if n.get('kind')=='app_access')
        self.assertEqual(notice['status'],'pending')
        first_id=notice['id']
        self.service=self.make_service()
        self.sender.side_effect=send
        with patch.object(learning.time,'time',return_value=1602):self.run_at(13)
        self.assertEqual([n['id'] for n in self.service._all('notification') if n.get('kind')=='app_access'],[first_id])

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.reader = Mock(return_value=[{'open_id': 'ou_night', 'shift': '夜', 'scope': 'A', 'name': '夜班人员'},
                                         {'open_id': 'ou_external', 'shift': '白', 'scope': 'A', 'name': '外部人员'}])
        self.people = {'people': {
            'night': {'name': '夜班人员', 'scopes': ['A'], 'selectable': True, 'position': '值班长', 'login_ids': ['ou_night']},
            'external': {'name': '外部人员', 'scopes': ['A'], 'selectable': True, 'position': '值班员', 'login_ids': ['ou_external']},
        }}
        self.sender = Mock(return_value=(True, '', []))
        self.service = self.make_service()
        with self.service.transaction() as conn:
            self.service._put('settings', 'main', {**learning.DEFAULT_SETTINGS, 'enabled': True}, conn, False)

    def make_service(self):
        return learning.LearningService(root=self.tmp.name, cloud=FakeCloud(), send_message=self.sender,
            get_shift_roster=self.reader, get_portal_url=lambda: 'http://portal.test:18766',
            get_login_people=lambda: self.people)

    def run_at(self, hour, day=10):
        self.service.send_notifications(dt.datetime(2026, 10, day, hour, tzinfo=learning.TZ))

    def test_same_shift_picks_up_recovered_public_origin_before_next_person(self):
        from urllib.parse import parse_qs, urlsplit
        from public_access import links
        self.reader.return_value[0]['shift'] = '白'
        lan = 'http://192.168.224.130:18766'
        origin = 'https://portal.example.com'
        self.service._portal_url = lambda: links.preferred_base(lan)
        with patch.object(links, 'deployment', return_value=('192.168.224.130', origin)), \
                patch.object(links, 'local_host', return_value=True), \
                patch.object(links, 'read_result', return_value={}), \
                patch.object(links, '_last_probe', None), \
                patch.object(links, '_probe_origin', side_effect=[False, True]) as probe, \
                patch.object(links.time, 'monotonic', return_value=100) as clock:
            def receive(*args):
                clock.return_value += 6
                return True, 'ok', []
            self.sender.side_effect = receive
            self.run_at(13)
            self.run_at(13)
        self.assertEqual(probe.call_count, 2)
        urls = [urlsplit(c.args[1]['elements'][-1]['actions'][0]['url']) for c in self.sender.call_args_list]
        self.assertEqual([url.netloc for url in urls], ['192.168.224.130:18766', 'portal.example.com'])
        for url in urls:
            self.assertEqual(url.path, '/learning')
            self.assertEqual(parse_qs(url.query), {'view': ['practice'], 'date': ['2026-10-10'], 'shift': ['白']})

    def test_daily_snapshot_times_restart_and_concurrent_dedup(self):
        self.run_at(7)
        self.reader.assert_not_called()
        self.run_at(8)
        self.sender.assert_not_called()
        self.run_at(13)
        self.assertEqual([c.args[0] for c in self.sender.call_args_list], ['ou_external'])
        self.service = self.make_service()
        with ThreadPoolExecutor(max_workers=5) as pool:
            list(pool.map(lambda _: self.run_at(20), range(5)))
        self.reader.assert_called_once_with('2026-10-10')
        self.assertEqual([c.args[0] for c in self.sender.call_args_list], ['ou_external', 'ou_night'])
        for call in self.sender.call_args_list:
            from urllib.parse import urlsplit, parse_qs
            target=urlsplit(call.args[1]['elements'][-1]['actions'][0]['url'])
            query=parse_qs(target.query)
            self.assertEqual((target.scheme,target.netloc,target.path),('http','portal.test:18766','/learning'))
            self.assertEqual(query['view'],['practice'])
            self.assertEqual(query['date'],['2026-10-10'])
            self.assertEqual(query['shift'],['白' if call.args[0]=='ou_external' else '夜'])
        self.run_at(13, 11)
        self.assertEqual(self.reader.call_count, 2)

    def test_upgrade_adds_working_long_day_intern_without_resending_existing_person(self):
        current = dt.datetime.now(learning.TZ).replace(hour=13,minute=0,second=0,microsecond=0)
        day = current.date().isoformat()
        intern = {'name':'当班实习','scope':'A','shift':'白','duty_kind':'长白','group':'长白',
                  'position':'运维实习生','open_id':'ou_intern'}
        self.people['people']['intern']={'name':'当班实习','scopes':['A'],'selectable':True,
                                        'position':'实习生','login_ids':['ou_intern']}
        self.reader.return_value.append(intern)
        with self.service.transaction() as conn:
            self.service._put('local','shift_roster',{'date':day,'version':reminders.ROSTER_VERSION,
                'policy_version':reminders.ROSTER_POLICY_VERSION-1,
                'observed_at':1000,'people':self.reader.return_value[:-1]},conn,False)
            self.service._put('local','shift_roster_retry:'+day,{'date':day,'retry_at':1300,
                'policy_version':reminders.ROSTER_POLICY_VERSION-1},conn,False)
            key=f'shift:{day}:白:ou_external'
            self.service._put('notification',key,{'id':key,'date':day,'shift':'白','kind':'shift',
                'open_id':'ou_external','scope':'','status':'sent'},conn,False)
        with patch.object(reminders.time,'time',return_value=1000):
            self.service.send_notifications(current.replace(hour=12,minute=59))
            self.sender.assert_not_called()
            self.service.send_notifications(current)
            self.service=self.make_service()
            self.service.send_notifications(current)
        self.assertEqual([call.args[0] for call in self.sender.call_args_list],['ou_intern'])
        self.assertEqual(self.reader.call_count,1)
        self.assertEqual(self.service._get('notification',f'shift:{day}:白:ou_intern')['status'],'sent')

    def test_personnel_long_day_aliases_skip_cutover_backfill_and_send_once_other_days(self):
        from types import SimpleNamespace
        from bin.test_personnel_source import Store, row
        from lan_bitable_template_portal import learning_delivery_status, personnel_source as source

        current = dt.datetime.now(learning.TZ).replace(hour=13, minute=0, second=0, microsecond=0)
        day = current.date().isoformat()
        raw_service = SimpleNamespace(_state_store=Store())
        source_rows = []
        for rid, name, group, shift, position in (
            ('intern', '长白班次实习', '长白', ['白', '长白'], '运维实习生'),
            ('rest', '休班实习', '长白', [], '运维实习生'),
            ('conflict', '班次冲突实习', '长白', ['白', '夜', '长白'], '运维实习生'),
            ('engineer', '普通长白', '长白', ['白'], '电气工程师'),
            ('external', '外部人员', 'A班', ['白'], '值班员'),
            ('night', '夜班人员', 'B班', ['夜'], '值班长'),
        ):
            source_rows.append(row(rid, name=name, oid='ou_' + rid, 班组=group, 班次={'value': shift},
                                   岗位=position, **{'机楼/专业': ['A楼']}))
            self.people['people'][rid] = {'name': name, 'scopes': ['A'], 'selectable': True,
                                          'position': position, 'login_ids': ['ou_' + rid]}
        self.reader.side_effect = lambda date: reminders.read_roster(raw_service, date, scopes=['A'], with_status=True)
        with self.service.transaction() as conn:
            self.service._put('local', 'shift_roster', {'date': day, 'version': reminders.ROSTER_VERSION,
                'policy_version': reminders.ROSTER_POLICY_VERSION - 1, 'observed_at': current.timestamp(),
                'cached_at': current.timestamp(), 'people': [], 'issues': []}, conn, False)
            previous = f'shift:{day}:白:ou_external'
            self.service._put('notification', previous, {'id': previous, 'date': day, 'shift': '白', 'kind': 'shift',
                'open_id': 'ou_external', 'scope': '', 'status': 'sent'}, conn, False)
        with patch.object(source, 'read_records', return_value=source_rows), \
             patch('socket.socket.connect', side_effect=AssertionError('offline only')):
            self.service.send_notifications(current.replace(hour=12, minute=59))
            self.sender.assert_not_called()
            with patch.object(reminders, 'LONG_DAY_ALIAS_NO_BACKFILL_DATE', day):
                self.service.send_notifications(current)
                self.sender.assert_not_called()
                self.assertFalse(self.service._get('notification', f'shift:{day}:白:ou_intern'))
                snapshot = self.service._get('local', 'shift_roster')
                self.assertIn('ou_intern', {p['open_id'] for p in snapshot['people']})
                expected, _ = learning_delivery_status._people(snapshot, '白')
                self.assertEqual([p['open_id'] for p in expected], ['ou_external'])
            previous_day = (current.date() - dt.timedelta(days=1)).isoformat()
            with patch.object(reminders, 'LONG_DAY_ALIAS_NO_BACKFILL_DATE', previous_day):
                self.service.send_notifications(current)
                self.service = self.make_service()
                self.service.send_notifications(current)
        self.assertEqual([call.args[0] for call in self.sender.call_args_list], ['ou_intern'])
        self.assertEqual(self.sender.call_args.args[2], f'shift:{day}:白:ou_intern')
        saved = self.service._get('notification', f'shift:{day}:白:ou_intern')
        self.assertEqual(saved['status'], 'sent')
        self.assertEqual(saved['expires_at'], current.replace(hour=18).timestamp())
        snapshot = self.service._get('local', 'shift_roster')
        self.assertEqual([issue['name'] for issue in snapshot['issues']], ['班次冲突实习'])
        self.assertEqual({p['open_id'] for p in snapshot['people']}, {'ou_intern', 'ou_external', 'ou_night'})
        self.assertFalse(self.service._get('notification', f'shift:{day}:白:ou_rest'))
        self.assertFalse(self.service._get('notification', f'shift:{day}:白:ou_engineer'))

    def test_failure_preserves_other_recipient_and_retries_same_identity(self):
        self.people['people']['other'] = {'name': '同班人员', 'scopes': ['A'], 'selectable': True, 'login_ids': ['ou_other']}
        self.reader.return_value.append({'open_id': 'ou_other', 'name': '同班人员', 'scope': 'A', 'shift': '白'})
        self.sender.side_effect = [OSError('offline'), (True, '', []), (True, '', [])]
        with patch.object(learning.time, 'time', return_value=1000):
            self.run_at(13)
        self.assertEqual(self.sender.call_count, 2)
        with patch.object(learning.time, 'time', return_value=1301):
            self.run_at(13)
        self.assertEqual(self.sender.call_args_list[0].args[2], self.sender.call_args_list[2].args[2])
        self.assertEqual(self.reader.call_count, 2)  # after five minutes refresh the same day's roster

    def test_long_day_intern_does_not_receive_late_initial_or_failed_retry_after_work(self):
        self.reader.return_value=[{'name':'外部人员','scope':'A','shift':'白','open_id':'ou_external',
                                  'position':'运维实习生','duty_kind':'长白','group':'长白'}]
        self.people['people']['external']['position']='实习生'
        self.run_at(19)
        self.sender.assert_not_called()
        self.assertFalse(self.service._all('notification'))
        self.sender.return_value=(False,'offline',[])
        with patch.object(learning.time,'time',return_value=1000): self.run_at(13)
        self.assertEqual(self.sender.call_count,1)
        with patch.object(learning.time,'time',return_value=1301): self.run_at(18)
        self.assertEqual(self.sender.call_count,1)
        self.assertEqual(self.service._get('notification','shift:2026-10-10:白:ou_external')['status'],'expired')

    def test_december_17_no_account_fallback_and_previous_night_retries_keep_identity(self):
        day, next_day = '2026-12-17', '2026-12-18'
        self.service._dated_roster = True
        interns = [{'name': 'D楼实习' + suffix, 'scope': 'D', 'shift': '白', 'group': '长白',
                    'duty_kind': '长白', 'position': '运维实习生', 'open_id': 'ou_' + rid, 'record_id': rid}
                   for suffix, rid in [('甲', 'intern1'), ('乙', 'intern2')]]
        for person in interns:
            self.people['people'][person['record_id']] = {
                'name': person['name'], 'scopes': ['D'], 'selectable': True, 'position': '运维实习生',
                'account_nature': '无账号', 'login_ids': [person['open_id']]}
        self.reader.side_effect = lambda requested: {'source_date': requested,
            'source_observed_at': dt.datetime.fromisoformat(next_day + 'T00:10:00+08:00').timestamp(),
            'dated_source': True, 'issues': [], 'people': interns + [
                {'name': '夜班人员', 'scope': 'A', 'shift': '夜', 'open_id': 'ou_night'}] if requested == day else [
                {'name': '外部人员', 'scope': 'A', 'shift': '白', 'open_id': 'ou_external'}]}
        with self.service.transaction() as conn:
            for date in (day, next_day):
                self.service._put('publication', self.service._publication_key(date), {'date': date}, conn, False)
        recovered = set()
        def send(recipient, card, identity):
            if recipient in {'ou_intern1', 'ou_intern2', 'ou_night'} and recipient not in recovered:
                return False, '暂未送达', [{'open_id': recipient, 'ok': False,
                    'failure_kind': 'bot_unavailable' if recipient != 'ou_night' else 'not_sent'}]
            return True, '', []
        self.sender.side_effect = send
        def run(date, clock, wall):
            with patch.object(learning.time, 'time', return_value=wall):
                self.service.send_notifications(dt.datetime.fromisoformat(date + 'T' + clock + '+08:00'))
        run(day, '13:00:00', 1000)
        run(day, '13:01:00', 1060)
        forwards = [c for c in self.sender.call_args_list if c.args[0] == 'D']
        self.assertEqual(len(forwards), 1)
        card = forwards[0].args[1]
        for person in interns:
            self.assertIn(person['name'], card['elements'][0]['text']['content'])
        self.assertIn('本人姓名登录', card['elements'][0]['text']['content'])
        self.service = self.make_service()
        self.service._dated_roster = True
        recovered.add('ou_intern1')
        run(day, '13:06:00', 1360)
        self.assertEqual(len([c for c in self.sender.call_args_list if c.args[0] == 'D']), 1)
        self.assertEqual(self.service._get('notification', f'shift:{day}:白:ou_intern1')['status'], 'sent')
        self.assertEqual(len({c.args[2] for c in self.sender.call_args_list if c.args[0] == 'ou_intern1'}), 1)
        run(day, '18:00:00', 19000)
        self.assertEqual(self.service._get('notification', f'shift:{day}:白:ou_intern2')['status'], 'expired')
        run(day, '20:00:00', 26000)
        night_key = f'shift:{day}:夜:ou_night'
        self.assertEqual(self.service._get('notification', night_key)['status'], 'pending')
        self.service = self.make_service()
        self.service._dated_roster = True
        recovered.add('ou_night')
        run(next_day, '00:10:00', 41000)
        run(next_day, '08:59:00', 73000)
        run(next_day, '09:00:00', 73100)
        night_sends = [c for c in self.sender.call_args_list if c.args[0] == 'ou_night']
        self.assertEqual(len(night_sends), 2)
        self.assertEqual({c.args[2] for c in night_sends}, {night_key})
        self.assertEqual(self.service._get('notification', night_key)['status'], 'sent')
        self.assertIn('date=2026-12-17', night_sends[-1].args[1]['elements'][-1]['actions'][0]['url'])
        self.assertFalse(any(c.args[0] == 'ou_external' for c in self.sender.call_args_list))
        run(next_day, '13:00:00', 90000)
        self.assertEqual(sum(c.args[0] == 'ou_external' for c in self.sender.call_args_list), 1)

    def test_delivery_receipt_is_persisted_and_survives_restart(self):
        receipt = {'open_id': 'ou_external', 'ok': True, 'sender_app_id': 'cli_fixture',
                   'message_id': 'om_fixture', 'chat_id': 'oc_fixture', 'message_uuid': 'stable', 'accepted_at': 1000}
        self.sender.return_value = (True, 'ok', [receipt])
        self.run_at(13)
        key = 'shift:2026-10-10:白:ou_external'
        saved = self.service._get('notification', key)
        self.assertEqual(saved['status'], 'sent')
        self.assertEqual(saved['delivery'], [receipt])
        self.assertTrue(saved['sent_at'])
        self.service = self.make_service()
        self.run_at(13)
        self.sender.assert_called_once()
        self.assertEqual(self.service._get('notification', key)['delivery'], [receipt])

    def test_incomplete_send_result_stays_pending_and_later_receipt_is_saved(self):
        self.sender.return_value = (False, '发送结果未确认', [{'open_id': 'ou_external', 'ok': False}])
        with patch.object(learning.time, 'time', return_value=1000):
            self.run_at(13)
        key = 'shift:2026-10-10:白:ou_external'
        self.assertEqual(self.service._get('notification', key)['status'], 'pending')
        self.assertNotIn('sent_at', self.service._get('notification', key))
        receipt = {'open_id': 'ou_external', 'ok': True, 'message_id': 'om_retry', 'chat_id': 'oc_retry'}
        self.sender.return_value = (True, 'ok', [receipt])
        self.service = self.make_service()
        with patch.object(learning.time, 'time', return_value=1301):
            self.run_at(13)
        self.assertEqual(self.sender.call_args_list[0].args[2], self.sender.call_args_list[1].args[2])
        self.assertEqual(self.service._get('notification', key)['delivery'], [receipt])

    def test_real_card_adapter_requires_receipt_before_marking_sent(self):
        from upload_event_module.services import robot_webhook
        from bin.test_feishu_single_app_delivery import standalone_delivery_fixture
        self.service._sender = None
        key = 'shift:2026-10-10:白:ou_external'
        with standalone_delivery_fixture('ou_external'), \
             patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed': True}), \
             patch.object(robot_webhook, '_get_tenant_access_token', return_value=('fixture', '')), \
             patch.object(robot_webhook, '_request_json', side_effect=[{'code': 0},
                 {'code': 0, 'data': {'message_id': 'om_realreceipt', 'chat_id': 'oc_private'}}]) as transport:
            with patch.object(learning.time, 'time', return_value=1000):
                self.run_at(13)
            first = self.service._get('notification', key)
            self.assertEqual(first['status'], 'pending')
            self.assertIn('未确认', first['error'])
            self.assertNotIn('sent_at', first)
            with patch.object(learning.time, 'time', return_value=1301):
                self.run_at(13)
        saved = self.service._get('notification', key)
        self.assertEqual(saved['status'], 'sent')
        self.assertEqual(saved['delivery'][0]['open_id'], 'ou_external')
        self.assertEqual(saved['delivery'][0]['message_id'], 'om_realreceipt')
        self.assertEqual(saved['delivery'][0]['chat_id'], 'oc_private')
        self.assertEqual(transport.call_args_list[0].kwargs['json_payload']['uuid'],
                         transport.call_args_list[1].kwargs['json_payload']['uuid'])

    def test_reader_failure_keeps_building_reminder_and_retries_later(self):
        self.reader.side_effect = ValueError('incomplete')
        with self.service.transaction() as conn:
            self.service._put('notification', 'building', {'id': 'building', 'scope': 'A', 'date': '2026-10-10', 'kind': 'publish', 'status': 'pending'}, conn)
        with patch.object(reminders.time, 'time', return_value=1000):
            self.run_at(13)
            self.run_at(13)
        self.reader.assert_called_once()
        self.assertEqual(self.sender.call_args.args[0], 'A')
        self.assertEqual(self.sender.call_args.args[1]['elements'][-1]['actions'][0]['url'], 'http://portal.test:18766/learning?scope=A')

    def test_disabled_never_reads_or_sends(self):
        with self.service.transaction() as conn:
            self.service._put('settings', 'main', learning.DEFAULT_SETTINGS, conn, False)
        self.run_at(13)
        self.reader.assert_not_called()
        self.sender.assert_not_called()

    def test_roster_not_position_decides_recipients_and_cached_identity_is_rechecked(self):
        self.people['people'].update({
            'engineer': {'name': '人员甲', 'scopes': ['A'], 'selectable': True, 'position': '工程师', 'login_ids': ['ou_engineer']},
            'blank': {'name': '人员乙', 'scopes': ['A'], 'selectable': True, 'position': '', 'login_ids': ['ou_blank']},
        })
        self.reader.return_value += [{'open_id': oid, 'shift': '白', 'scope': 'A', 'name': name}
                                    for oid, name in (('ou_engineer', '人员甲'), ('ou_blank', '人员乙'))]
        self.run_at(13)
        self.assertCountEqual([c.args[0] for c in self.sender.call_args_list], ['ou_external', 'ou_engineer', 'ou_blank'])
        self.people['people']['night']['inactive'] = True
        with self.service.transaction() as conn:
            key = 'shift:2026-10-10:夜:ou_night'
            self.service._put('notification', key, {'id': key, 'kind': 'shift', 'shift': '夜',
                'scope': '', 'date': '2026-10-10', 'open_id': 'ou_night', 'status': 'pending'}, conn)
        self.run_at(20)
        self.assertEqual(self.service._get('notification', key)['status'], 'skipped_roster')
        self.assertCountEqual([c.args[0] for c in self.sender.call_args_list], ['ou_external', 'ou_engineer', 'ou_blank'])
        self.reader.assert_called_once()

    def test_upgrade_reloads_text_roster_and_recovers_skipped_without_resending_sent(self):
        self.reader.return_value.append({'open_id': '', 'shift': '白', 'scope': 'A', 'name': '漏填人员'})
        self.people['people']['missing'] = {'name': '漏填人员', 'scopes': ['A'], 'selectable': True,
                                           'position': '', 'login_ids': ['ou_missing']}
        with self.service.transaction() as conn:
            self.service._put('local', 'shift_roster', {'date': '2026-10-10', 'version': 2,
                'people': self.reader.return_value[:2]}, conn, False)
            for oid, status in (('ou_external', 'sent'), ('ou_missing', 'skipped_role')):
                key = 'shift:2026-10-10:白:' + oid
                self.service._put('notification', key, {'id': key, 'kind': 'shift', 'shift': '白',
                    'scope': '', 'date': '2026-10-10', 'open_id': oid, 'status': status}, conn)
        self.run_at(13)
        self.assertEqual([call.args[0] for call in self.sender.call_args_list], ['ou_missing'])
        self.assertEqual(self.service._get('local', 'shift_roster')['version'], reminders.ROSTER_VERSION)
        self.service = self.make_service()
        self.run_at(13)
        self.sender.assert_called_once()
        self.reader.assert_called_once()

    def test_unresolved_name_does_not_block_others_and_recovers_from_local_directory(self):
        self.reader.return_value.append({'open_id': '', 'shift': '白', 'scope': 'A', 'name': '漏填人员'})
        self.run_at(13)
        self.assertEqual([call.args[0] for call in self.sender.call_args_list], ['ou_external'])
        self.assertIn('漏填人员', self.service._last_error)
        self.people['people']['missing'] = {'name': '漏填人员', 'scopes': ['A'], 'selectable': True,
                                           'login_ids': ['ou_missing']}
        self.run_at(13)
        self.assertEqual([call.args[0] for call in self.sender.call_args_list], ['ou_external', 'ou_missing'])
        self.reader.assert_called_once()

    def test_missing_local_role_directory_defers_until_recovered(self):
        saved = self.people
        self.people = {}
        self.run_at(13)
        self.reader.assert_not_called()
        self.sender.assert_not_called()
        self.people = saved
        self.run_at(13)
        self.run_at(20)
        self.assertEqual(self.sender.call_count, 2)

    def test_old_pending_person_not_in_today_roster_does_not_receive(self):
        self.people['people']['resting'] = {'scopes': ['A'], 'selectable': True, 'position': '值班员', 'login_ids': ['ou_resting']}
        key = 'shift:2026-10-10:白:ou_resting'
        with self.service.transaction() as conn:
            self.service._put('notification', key, {'id': key, 'kind': 'shift', 'shift': '白',
                'scope': '', 'date': '2026-10-10', 'open_id': 'ou_resting', 'status': 'pending'}, conn)
        self.run_at(13)
        self.assertEqual(self.service._get('notification', key)['status'], 'skipped_roster')
        self.assertEqual([c.args[0] for c in self.sender.call_args_list], ['ou_external'])

    def test_duty_policy_rejects_shared_inactive_ambiguous_and_other_roles(self):
        self.people['people'].update({
            'fallback': {'scopes': ['B'], 'selectable': True, 'assignments': ['值班长'], 'login_ids': ['ou_fallback']},
            'left': {'scopes': ['A'], 'selectable': True, 'inactive': True, 'position': '值班员', 'login_ids': ['ou_left']},
            'station': {'scopes': ['110'], 'selectable': True, 'position': '值班长', 'login_ids': ['ou_station']},
            'manager': {'scopes': ['H'], 'selectable': True, 'position': '经理', 'login_ids': ['ou_manager']},
            'shared': {'scopes': ['A'], 'selectable': True, 'position': '值班员', 'login_ids': ['ou_duty']},
            'duplicate': {'scopes': ['A'], 'selectable': True, 'position': '工程师', 'login_ids': ['ou_external']},
        })
        with patch('lan_bitable_template_portal.portal_service.BUILDING_OPEN_ID_MAP', {'A': 'ou_duty'}):
            self.assertEqual(reminders.duty_recipients(self.service), {'ou_night', 'ou_fallback'})

    def test_old_pending_night_waits_until_new_time(self):
        key = 'shift:2026-10-10:夜:ou_night'
        with self.service.transaction() as conn:
            self.service._put('notification', key, {'id': key, 'kind': 'shift', 'shift': '夜',
                'scope': '', 'date': '2026-10-10', 'open_id': 'ou_night', 'status': 'pending'}, conn)
        self.run_at(13)
        self.assertEqual([c.args[0] for c in self.sender.call_args_list], ['ou_external'])
        self.run_at(20)
        self.run_at(21)
        self.assertEqual([c.args[0] for c in self.sender.call_args_list], ['ou_external', 'ou_night'])

    def test_old_single_time_settings_get_new_shift_defaults_without_resetting_other_flags(self):
        with self.service.transaction() as conn:
            self.service._put('settings', 'main', {'enabled': True, 'publish_time': '08:00',
                'reminder_enabled': True, 'reminder_time': '18:00'}, conn, False)
        settings = self.service.settings()
        self.assertEqual((settings['publish_time'], settings['night_publish_time']), ('13:00', '20:00'))
        self.assertTrue(settings['reminder_enabled'])
        self.assertEqual(settings['reminder_time'], '18:00')

    def test_legacy_eight_am_night_default_moves_to_twenty_without_resetting_flags(self):
        with self.service.transaction() as conn:
            self.service._put('settings', 'main', {'enabled': True, 'publish_time': '13:00',
                'night_publish_time': '08:00', 'reminder_enabled': True, 'reminder_time': '18:00'}, conn, False)
        self.service = self.make_service()
        settings = self.service.settings()
        self.assertEqual((settings['publish_time'], settings['night_publish_time']), ('13:00', '20:00'))
        self.assertTrue(settings['enabled'])
        self.assertTrue(settings['reminder_enabled'])
        self.assertEqual(settings['reminder_time'], '18:00')
        self.run_at(8)
        self.sender.assert_not_called()
        self.run_at(13)
        self.assertEqual([call.args[0] for call in self.sender.call_args_list], ['ou_external'])
        self.run_at(20)
        self.assertEqual([call.args[0] for call in self.sender.call_args_list], ['ou_external', 'ou_night'])

    def test_newly_saved_explicit_night_time_is_not_repeatedly_migrated(self):
        self.service.dispatch('settings.save', {'night_publish_time': '08:00'}, {'id': 'fixture-admin', 'is_admin': True}, {})
        self.service = self.make_service()
        self.assertEqual(self.service.settings()['night_publish_time'], '08:00')

    def test_configured_shift_times_apply_to_both_people_and_cached_roster(self):
        with self.service.transaction() as conn:
            self.service._put('settings', 'main', {**learning.DEFAULT_SETTINGS, 'enabled': True,
                'publish_time': '14:00', 'night_publish_time': '21:00'}, conn, False)
        self.run_at(13)
        self.reader.assert_not_called()
        self.run_at(14)
        self.run_at(20)
        self.assertEqual([c.args[0] for c in self.sender.call_args_list], ['ou_external'])
        self.run_at(21)
        self.assertEqual(self.sender.call_count, 2)
        self.reader.assert_called_once()

    def test_restored_invalid_shift_times_fall_back_without_stopping_worker(self):
        with self.service.transaction() as conn:
            self.service._put('settings', 'main', {'enabled': True, 'publish_time': None,
                'night_publish_time': '25:61'}, conn, False)
        self.assertEqual(reminders.shift_times(self.service.settings()), {'白': '13:00', '夜': '20:00'})

    def test_employee_pool_read_failure_preserves_existing_notifications(self):
        from lan_bitable_template_portal import personnel_source
        with patch.object(personnel_source, 'daily_roster', side_effect=ValueError('source unavailable')):
            with self.assertRaises(ValueError): reminders.read_roster(Mock(), '2026-10-10')
        self.sender.assert_not_called()

    def test_sender_guard_and_retry_uuid(self):
        with patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed': True}), \
             patch('lan_bitable_template_portal.portal_service.BUILDING_OPEN_ID_MAP', {'A': 'ou_A'}), \
             patch('upload_event_module.services.robot_webhook.send_interactive_to_open_ids', return_value=(True, '', [])) as send:
            card = reminders.reminder_card('学练', 'http://portal.test/learning')
            reminders.send_reminder('A', card, 'stable')
            first = send.call_args
            reminders.send_reminder('A', card, 'stable')
            self.assertEqual(send.call_args, first)
            self.assertEqual(first.args, (card, ['ou_A']))
            self.assertTrue(first.kwargs['message_uuid'])

    def test_group_sender_reuses_uuid_and_real_write_guard(self):
        with patch('lan_bitable_template_portal.portal_service.external_real_write_guard', return_value={'real_write_allowed': True}) as guard, \
             patch('upload_event_module.services.robot_webhook.send_interactive_to_chat_id', return_value=(True, 'ok')) as send:
            card = reminders.reminder_card('周报', 'http://portal.test/learning')
            reminders.send_reminder('oc_group', card, 'week:group')
            first = send.call_args
            reminders.send_reminder('oc_group', card, 'week:group')
            self.assertEqual(send.call_args, first)
            self.assertEqual(first.args, (card, 'oc_group'))
            self.assertTrue(first.kwargs['message_uuid'])
            send.reset_mock()
            guard.return_value = {'real_write_allowed': False}
            self.assertFalse(reminders.send_reminder('oc_group', card, 'week:group')[0])
            guard.return_value = {'mock_external': True}
            self.assertTrue(reminders.send_reminder('oc_group', card, 'week:group')[0])
            send.assert_not_called()

    def test_group_transport_passes_uuid_to_feishu_and_old_call_still_works(self):
        from upload_event_module.services import robot_webhook
        from bin.test_feishu_single_app_delivery import standalone_delivery_fixture
        from uuid import UUID
        with standalone_delivery_fixture(), \
             patch.object(robot_webhook, '_get_tenant_access_token', return_value=('fixture', '')), \
             patch.object(robot_webhook, '_request_json', return_value={
                 'code': 0, 'data': {'message_id': 'om_group', 'chat_id': 'oc_group'}}) as send:
            card = reminders.reminder_card('周报', 'http://portal.test/learning')
            self.assertTrue(robot_webhook.send_interactive_to_chat_id(card, 'oc_group', message_uuid='stable')[0])
            self.assertEqual(send.call_args.kwargs['params'], {'receive_id_type': 'chat_id'})
            self.assertEqual(send.call_args.kwargs['json_payload']['uuid'], 'stable')
            self.assertTrue(robot_webhook.send_interactive_to_chat_id(card, 'oc_group')[0])
            self.assertEqual(str(UUID(send.call_args.kwargs['json_payload']['uuid'])),
                             send.call_args.kwargs['json_payload']['uuid'])
