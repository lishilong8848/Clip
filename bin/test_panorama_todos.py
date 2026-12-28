"""Read-only tests. All actors, API data and signing keys are isolated."""
import asyncio
import os
import secrets
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx
from fastapi import FastAPI
from fastapi.responses import JSONResponse

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lan_bitable_template_portal import panorama_todos as feed
from public_access.ingress import WORKBENCH_READS, PublicGuard, MARKER
from lan_bitable_template_portal import panorama_peer as peer


class PersonalTodoTests(unittest.IsolatedAsyncioTestCase):
    path = '/api/personal-todos/panorama'

    async def asyncSetUp(self):
        env = patch.dict(os.environ, LIGHTHOUSE_PANORAMA_TODO_KEY=secrets.token_hex(32))
        env.start()
        self.addCleanup(env.stop)
        self.session = {'user':{'open_id':'ou_fixture'}}
        self.profile = {'level':'L2', 'category':'engineer'}
        self.grants = ['A', 'B']
        self.person = {'id':'recFixture', 'selectable':True}
        auth = SimpleNamespace(directory_person=lambda _:self.person,
            account_profile=lambda _:self.profile, session_scopes=lambda _:self.grants)
        controller = SimpleNamespace(_current_session=lambda _:self.session,
            _auth_required_response=lambda:JSONResponse({},status_code=401))
        app = FastAPI()
        self.app, self.controller = app, controller
        feed.install_panorama_todos(app, controller, SimpleNamespace(auth_manager=auth))
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='https://mock.invalid')
        self.addAsyncCleanup(self.client.aclose)
        self.item = dict(id='recTodo',kind='meeting',title='隔离工作',status='待跟进',scope='B',
                         path='https://invalid.invalid',name='不应传递')

    async def test_only_person_and_signed_scope(self):
        self.assertIn(('GET',self.path),WORKBENCH_READS)
        self.assertNotIn(('POST',self.path),WORKBENCH_READS)
        result = feed.project({'nonce':'n','items':[self.item,self.item],'unavailable':[]},'n',['B'])
        self.assertEqual(len(result['items']),1)
        self.assertNotIn('name',result['items'][0])
        self.assertEqual(result['items'][0]['url'],feed.ORIGIN+'/meeting-management')
        with patch.object(feed,'fetch_tasks',return_value=result) as read:
            for source in ('feishu','personnel_password'):
                self.session['source']=source
                self.session['user']['personnel_record_id']='recFixture'
                response=await self.client.get(self.path+'?scope=B')
                self.assertEqual(response.status_code,200)
                self.assertIn('no-store',response.headers['cache-control'])
                self.assertEqual(read.await_args.args[1:],('recFixture',('B',)))
            self.assertEqual((await self.client.get(self.path+'?scope=B&recordId=recOther')).status_code,400)
            self.assertEqual((await self.client.get(self.path+'?scope=E')).status_code,403)
            self.profile.update(level='L3',home_scope='A')
            self.assertEqual((await self.client.get(self.path+'?scope=B')).status_code,403)
            self.assertEqual(read.await_count,2)

    async def test_no_login_or_cross_account_reads(self):
        with patch.object(feed,'fetch_tasks') as read:
            self.session['source']='admin_impersonation'
            self.assertEqual((await self.client.get(self.path+'?scope=A')).status_code,403)
            self.session['source']='personnel_password'
            self.session['user']['personnel_record_id']='recAnother'
            self.assertEqual((await self.client.get(self.path+'?scope=A')).status_code,403)
            self.session['source']='feishu'
            self.person['inactive']=True
            self.assertEqual((await self.client.get(self.path+'?scope=A')).status_code,403)
            self.person['inactive']=False
            self.profile['category']='duty'
            self.assertEqual((await self.client.get(self.path+'?scope=A')).status_code,403)
            self.profile['category']='engineer'
            os.environ.pop('LIGHTHOUSE_PANORAMA_TODO_KEY',None)
            self.assertEqual((await self.client.get(self.path+'?scope=A')).status_code,403)
            self.session=None
            self.assertEqual((await self.client.get(self.path+'?scope=A')).status_code,401)
            read.assert_not_awaited()

    async def test_overlapping_reads_share_only_same_scope_and_never_reuse_completed_data(self):
        started, release = asyncio.Event(), asyncio.Event()
        calls = []
        async def upstream(_, rid, scopes):
            calls.append((rid, scopes))
            if scopes == ('B',):
                started.set()
                await asyncio.wait_for(release.wait(), 3)
            return {'items': [], 'partial': False}

        with patch.object(feed, 'fetch_tasks', side_effect=upstream):
            url = self.path + '?scope=B'
            first = asyncio.create_task(self.client.get(url))
            await asyncio.wait_for(started.wait(), 3)
            with patch.object(feed.asyncio, 'shield', wraps=asyncio.shield) as shield:
                second = asyncio.create_task(self.client.get(url))
                for _ in range(250):
                    if shield.called:
                        break
                    await asyncio.sleep(.005)
                self.assertTrue(shield.called)
            first.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await first
            self.assertEqual((await self.client.get(self.path+'?scope=A')).status_code, 200)
            release.set()
            self.assertEqual((await second).status_code, 200)
            self.assertEqual([scope for _,scope in calls], [('B',), ('A',)])
            self.assertEqual((await self.client.get(url)).status_code, 200)
            self.assertEqual(len(calls), 3)

    async def test_permissions_rechecked_before_response_and_timeout(self):
        async def changed(*_):
            self.grants=['A']
            return {'items':[self.item]}
        with patch.object(feed,'fetch_tasks',side_effect=changed):
            r=await self.client.get(self.path+'?scope=B')
            self.assertEqual(r.status_code,403)
            self.assertNotIn('recTodo',r.text)
        with patch.object(feed,'fetch_tasks',side_effect=TimeoutError):
            self.assertEqual((await self.client.get(self.path+'?scope=A')).status_code,503)

    async def test_transient_failure_is_retried_once_but_errors_are_never_empty_success(self):
        url = self.path+'?scope=B'
        data = {'items': [], 'partial': False}
        with patch.object(feed, 'fetch_tasks', side_effect=[httpx.ReadTimeout('fixture'), data]) as read:
            reply = await self.client.get(url)
            self.assertEqual(reply.status_code, 200)
            self.assertEqual(read.await_count, 2)
        for status, headers, attempts in [(503, {}, 2), (503, {'Retry-After':'30'}, 1), (429, {}, 1), (401, {}, 1)]:
            request = httpx.Request('GET', 'https://mock.invalid')
            failure = httpx.HTTPStatusError('fixture', request=request,
                response=httpx.Response(status, headers=headers, request=request))
            with patch.object(feed, 'fetch_tasks', side_effect=failure) as read:
                reply = await self.client.get(url)
                self.assertEqual(reply.status_code, 503)
                self.assertFalse(reply.json()['ok'])
                self.assertEqual(read.await_count, attempts)

    async def test_disabled_bridge_cancels_read_retry(self):
        async def fail_and_disable(*args):
            os.environ['LIGHTHOUSE_PANORAMA_TODO_KEY']='off'
            raise httpx.ReadError('fixture')
        with patch.object(feed,'fetch_tasks',side_effect=fail_and_disable) as read:
            reply=await self.client.get(self.path+'?scope=B')
            self.assertEqual(reply.status_code,403)
            self.assertEqual(read.await_count,1)

    async def test_one_peer_lookup_retry_is_shared_by_concurrent_readers(self):
        current = peer.PeerKey()
        recovered = httpx.Response(200, request=httpx.Request('GET',peer.PEER_URL),
                                   json={'publicKey':peer.PeerKey().public.hex()})
        with patch.object(httpx.AsyncClient, 'get', side_effect=[httpx.ConnectError('fixture'), recovered]) as get:
            keys = await asyncio.gather(*(current.get() for _ in range(8)))
            self.assertEqual(len(set(keys)), 1)
            self.assertEqual(get.await_count, 2)

    async def test_public_key_only_on_configured_host_user_tasks_are_still_private(self):
        os.environ.pop('LIGHTHOUSE_PANORAMA_TODO_KEY')
        self.assertEqual((await self.client.get(peer.KEY_PATH)).status_code,404)
        settings = SimpleNamespace(origin=peer.HOST)
        self.controller._public_access = SimpleNamespace(settings=settings)
        self.session = None
        token = secrets.token_hex(16)
        guard = PublicGuard(self.app,token,settings,lambda _:None)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=guard),base_url=peer.HOST,
                                     headers={MARKER.decode():token}) as public:
            first = await public.get(peer.KEY_PATH)
            self.assertEqual(first.status_code,200)
            self.assertEqual(list(first.json()),['publicKey'])
            self.assertRegex(first.json()['publicKey'],'^[a-f0-9]{64}$')
            self.assertIn('no-store',first.headers['cache-control'])
            self.assertEqual((await public.get(self.path+'?scope=A')).status_code,401)
            self.assertIn((await public.post(peer.KEY_PATH)).status_code,(403,404,405))
        os.environ['LIGHTHOUSE_PANORAMA_TODO_KEY']='off'
        self.assertEqual((await self.client.get(peer.KEY_PATH)).status_code,404)

    async def test_panorama_reuses_verified_ca_context_without_disabling_certificate_checks(self):
        import ssl
        first=await peer.panorama_tls_context()
        self.assertIs(first,await peer.panorama_tls_context())
        self.assertTrue(first.check_hostname)
        self.assertEqual(first.verify_mode,ssl.CERT_REQUIRED)

    async def test_automatic_key_restarts_and_rejects_invalid_peer(self):
        import asyncio
        remote = peer.PeerKey()
        current = peer.PeerKey()
        with patch.object(httpx.AsyncClient,'get') as get:
            def answer(value):
                return httpx.Response(200, request=httpx.Request('GET',peer.PEER_URL), json={'publicKey':value})
            get.return_value=answer(remote.public.hex())
            keys=await asyncio.gather(*(current.get() for _ in range(8)))
            self.assertEqual(get.await_count,1)
            self.assertEqual(len(set(keys)),1)
            self.assertEqual(get.await_args.args[0],peer.PEER_URL)
            get.return_value=answer(peer.PeerKey().public.hex())
            replacement=await current.get(old=keys[0])
            self.assertTrue(replacement!=keys[0])
            self.assertTrue(await current.get(old=keys[0])==replacement)
            self.assertEqual(get.await_count,2)
            get.return_value=answer('00'*32)
            with self.assertRaises(ValueError):
                await peer.PeerKey().get()

    def test_card_destinations_are_constructed_locally(self):
        data={'items':[dict(self.item,kind='leave',status='待审批')],'nonce':'n','unavailable':[]}
        for app in ('', 'cli_fake123&url=evil', 'https://invalid.invalid'):
            with self.assertRaises(ValueError):
                feed.project(dict(data,botAppId=app),'n',['B'])
        item=feed.project(dict(data,botAppId='cli_fixture123'),'n',['B'])['items'][0]
        self.assertEqual(item['url'],'https://applink.feishu.cn/client/bot/open?appId=cli_fixture123')

    def test_bad_snapshot_is_never_a_clean_zero(self):
        data={'items':[self.item],'nonce':'n','unavailable':['monthly_report']}
        self.assertTrue(feed.project(data,'n',['B'])['partial'])
        with self.assertRaises(ValueError):
            feed.project({**data,'items':[dict(self.item,status='已完成')]},'n',['B'])
        for nonce, scopes in [('other',['B']),('n',['A'])]:
            with self.assertRaises(ValueError):
                feed.project(data,nonce,scopes)
        with self.assertRaises(ValueError):
            feed.project({**data,'items':[self.item,dict(self.item,title='冲突')]},'n',['B'])
