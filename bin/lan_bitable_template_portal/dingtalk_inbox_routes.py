"""Authenticated inbox. Browser clients cannot invoke arbitrary CLI commands."""
import asyncio
from urllib.parse import urlencode, urlsplit
from fastapi import Request
from fastapi.responses import JSONResponse, RedirectResponse, Response
from openclaw_service.assistant.lighthouse_ai import AssistantError

from .account_impersonation import COOKIE
from .dingtalk_inbox import Inbox, DingTalkError, digest
from .portal_auth import topic_execution, AUTH_COOKIE_NAME

PAGE = '/dingtalk-messages'
API = '/api/dingtalk-messages'
PRIVATE = {'Cache-Control': 'private, no-store', 'X-Content-Type-Options': 'nosniff'}


def install_inbox(app, controller, runtime):
    inbox = Inbox(controller, runtime)
    app.add_event_handler('startup', inbox.start)
    app.add_event_handler('shutdown', inbox.shutdown)
    app.add_event_handler('shutdown', inbox.connector.close)

    def handle(owner, action, p, args, body, session_key, session):
        if action == 'settings':
            return inbox.settings(owner, refresh=args.get('refresh') == '1')
        if action == 'pin':
            return inbox.set_pin(owner,p,body.get('cid'),body.get('pinned'))
        if action == 'pin-order':
            return inbox.reorder_pins(owner,p,body.get('previous'),body.get('order'))
        if action not in ('groups', 'history', 'image'):
            inbox.check(owner)
        if action == 'login':
            return inbox.connector.login(session_key)
        if action in ('login-status', 'login-cancel'):
            return inbox.connector.login_status(session_key, body.get('id'), action == 'login-cancel')
        if action == 'configure':
            from .dingtalk_ea118 import matches_group
            data = inbox.save(owner, body)
            return {**data,'pinned':inbox.pinned_groups(owner,data['profile'],data['groups']),
                    'ea118Room':next((g['id'] for g in data['groups'] if matches_group(g['id'])), '')}
        if action in ('binding-targets','binding-preview','binding-apply','binding-review'):
            from .dingtalk_binding import bind, review
            if action not in ('binding-apply','binding-review'):
                return bind(inbox,session,action,body)
            if not inbox.busy.acquire(blocking=False):
                raise DingTalkError('正在同步群消息，请稍后重试。',409)
            lease = None
            try:
                acquired,token,_ = inbox.store.acquire_notice_operation_lock(
                    'dingtalk:inbox:poll',action='manual-bind',ttl_seconds=600)
                if not acquired:
                    raise DingTalkError('正在核验其他绑定，请稍后重试。',409)
                lease=token
                if action=='binding-review':
                    return review(inbox,session,body)
                return bind(inbox,session,action,body)
            finally:
                if lease:
                    inbox.store.release_notice_operation_lock('dingtalk:inbox:poll',lease)
                inbox.busy.release()
        cid = args.get('cid', '')
        if action == 'groups':
            cfg, manage = inbox.view_access(owner, p)
            data = inbox.read_directory(cfg,p,refresh=manage and args.get('refresh') == '1')
            if inbox.view_access(owner,p) != (cfg,manage):
                raise DingTalkError('监听设置已变更，请刷新。', 409)
            if not manage:
                data = {'groups': [g for g in data['groups'] if g['id'] in cfg['accounts'].get(p, {})],
                        'localOnly': bool(data.get('localOnly'))}
            if manage:
                from .dingtalk_ea118 import matches_group
                data={**data,'ea118Room':next((g['id'] for g in data['groups'] if matches_group(g['id'])), '')}
            return {**data,'pinned':inbox.pinned_groups(owner,p,data['groups'])}
        elif action == 'members':
            before = inbox.check(owner, p)
            data = {'members': [dict(x) for x in inbox.connector.members(p, cid)]}
            if inbox.check(owner, p) != before:
                raise DingTalkError('监听设置已变更，请刷新。', 409)
        elif action == 'history':
            with inbox.store.keep_wal_open():
                return inbox.history(owner, p, cid, args.get('day'), args.get('cached') != '1',
                                     args.get('since'), args.get('until'))
        elif action == 'image':
            index = args.get('index', '0')
            if not index.isdecimal() or len(index) > 3:
                raise DingTalkError('图片序号无效。')
            content, mime = inbox.image(owner, p, cid, args.get('mid'), int(index))
            return Response(content, media_type=mime, headers=PRIVATE)
        else:
            raise DingTalkError('操作不存在。', 404)
        inbox.check(owner, p)
        return data

    async def endpoint(request: Request):
        try:
            session = await asyncio.to_thread(controller._current_session, request)
            if not session:
                if request.url.path == PAGE:
                    return RedirectResponse('/api/auth/login?' + urlencode({'next': PAGE}), 302)
                return controller._auth_required_response()
            owner = (session.get('user') or {}).get('open_id')
            if (not owner or session.get('is_guest') or session.get('temporary') or session.get('impersonation')
                    or request.cookies.get(COOKIE) or getattr(request.state, 'admin_impersonation_session', None)
                    or session.get('source') == 'admin_impersonation'
                    or topic_execution(runtime.auth_manager, session) is not None):
                raise DingTalkError('请使用本人账号登录。', 403)
            if request.url.path == PAGE:
                await asyncio.to_thread(inbox.view_access, owner)
                return RedirectResponse('/assets/workspace-v2/index.html?' + urlencode({'__page': PAGE}), 302)
            action = request.path_params['action']
            body = {}
            if (request.method == 'POST') != (action in ('pin', 'pin-order', 'configure', 'login', 'login-status', 'login-cancel',
                                                         'binding-targets','binding-preview','binding-apply','binding-review')):
                raise DingTalkError('请求方式错误。', 405)
            if request.method == 'POST':
                origin = urlsplit(request.headers.get('origin') or request.headers.get('referer') or '')
                expected = urlsplit(controller._request_base_url(request))
                if (not origin.netloc or (origin.scheme, origin.netloc) != (expected.scheme, expected.netloc)
                        or request.headers.get('sec-fetch-site') == 'cross-site'):
                    raise DingTalkError('请在灯塔页面操作。', 403)
                body = await controller._read_json_request(request, max_bytes=128 * 1024)
                if not isinstance(body, dict):
                    raise DingTalkError('请求格式无效。')
            args = request.query_params
            session_key = digest(owner, request.cookies.get(AUTH_COOKIE_NAME))
            data = await asyncio.to_thread(handle, owner, action, args.get('profile', ''), args, body, session_key, session)
            if isinstance(data, Response):
                return data
            return JSONResponse({'ok': True, 'data': data}, headers=PRIVATE)
        except (DingTalkError,AssistantError) as exc:
            return JSONResponse({'ok': False, 'error': str(exc)}, exc.status, headers=PRIVATE)
        except Exception:
            return JSONResponse({'ok': False, 'error': '暂未完成读取，请检查服务电脑的钉钉登录状态。'}, 503, headers=PRIVATE)

    app.add_api_route(PAGE, endpoint, methods=['GET'])
    app.add_api_route(API + '/{action}', endpoint, methods=['GET', 'POST'])
    return inbox
