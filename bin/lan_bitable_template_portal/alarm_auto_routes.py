"""Admin configuration and signed LAN-only alarm snapshots."""
import asyncio
from ipaddress import ip_address, ip_network
import hmac
import json
import logging
import time

from fastapi import Request
from starlette.background import BackgroundTask
from starlette.responses import JSONResponse

from .alarm_automation import AlarmAutomation, verify_bridge
from .alarm_pairing import bridge_secret, decide, hello
from .bridge_requests import read_limited, same_origin
from .dingtalk_notices import DingTalkError
from .event_notice_delivery import dispatch
from .portal_service import PortalError


def respond(value, status=200):
    return JSONResponse({'ok':True,'data':value} if status==200 else {'ok':False,'error':value},
                        status_code=status,headers={'Cache-Control':'no-store'})


_LAN=tuple(ip_network(cidr) for cidr in ('10.0.0.0/8','172.16.0.0/12','192.168.0.0/16','fc00::/7'))


def _local_address(request):
    if (getattr(request.state,'clipflow_public_ingress',False) or not request.client or request.query_params
            or any(k in request.headers for k in ('origin','x-forwarded-for','forwarded','x-clipflow-public-ingress'))):
        raise PermissionError
    peer=ip_address(request.client.host)
    if not peer.is_loopback and not any(peer in block for block in _LAN):
        raise PermissionError
    return str(peer)


def install_alarm_auto(app, controller, runtime):
    @app.get('/api/alarm-auto/peer',include_in_schema=False)
    async def pair_request(request:Request):
        try:
            address=_local_address(request)
            payload,signature=await asyncio.to_thread(hello,AlarmAutomation(runtime),address,request.headers)
            response=respond(payload)
            if signature:
                response.headers['X-Alarm-Signature']=signature
            return response
        except (ValueError,PermissionError,OSError,KeyError,PortalError):
            return respond('告警设备核验未通过。',403)

    @app.post('/api/alarm-auto/ingest',include_in_schema=False)
    async def receive(request:Request):
        try:
            address=_local_address(request)
            key=await asyncio.to_thread(bridge_secret,runtime.state_store,address)
            body=await read_limited(request,128*1024)
            nonce=verify_bridge(request.headers,body,time.time(),key)
            data=await asyncio.to_thread(AlarmAutomation(runtime).ingest,body,nonce,admission=(address,key))
            response=respond(data)
            response.headers['X-Alarm-Signature']=hmac.digest(key,('INGEST\n'+nonce+'\n').encode()+response.body,'sha256').hex()
            if data['created']:
                response.background=BackgroundTask(dispatch,runtime)
            return response
        except PermissionError:
            return respond('告警接入身份未核验。',403)
        except (ValueError,TypeError,UnicodeError):
            return respond('采集时间、楼栋或告警内容无效。',400)
        except PortalError:
            return respond('告警接收未确认，请核对站点和采集状态。',409)
        except Exception as exc:
            logging.getLogger(__name__).warning('告警快照接收失败 %s',type(exc).__name__)
            return respond('接收暂未完成，请重新读取最新告警。',503)

    async def admin(request:Request):
        denied, session = controller._require_admin_response(request)
        if denied is not None:
            return denied
        if session.get('impersonation') or session.get('source')=='admin_impersonation':
            return respond('请管理员本人登录。',403)
        manager=AlarmAutomation(runtime)
        if request.url.path.endswith('/firsts'):
            try:
                return respond(await asyncio.to_thread(manager.first_notices, request.query_params.get('scope','')))
            except ValueError:
                return respond('请选择有效楼栋。',400)
            except Exception:
                return respond('暂时无法读取已发首报，请稍后重试。',503)
        if request.method=='GET':
            return respond(await asyncio.to_thread(manager.status))
        try:
            if not same_origin(request):
                return respond('请从灯塔管理页面提交配置。',403)
            body=json.loads(await read_limited(request,1024*1024))
            if not isinstance(body,dict):
                return respond('配置格式错误。',400)
            if request.url.path.endswith('/pair'):
                result=await asyncio.to_thread(decide,manager,body,session['user']['open_id'])
            elif request.url.path.endswith('/switch'):
                result=await asyncio.to_thread(manager.set_enabled,body,session['user']['open_id'])
            elif request.url.path.endswith('/manual'):
                result=await asyncio.to_thread(manager.manual_send,body,session['user']['open_id'])
                response=respond(result)
                if result['status']=='accepted':
                    response.background=BackgroundTask(dispatch,runtime)
                return response
            elif request.url.path.endswith('/preview'):
                result=await asyncio.to_thread(manager.preview,body,session['user']['open_id'])
            elif request.url.path.endswith('/replay'):
                result=await asyncio.to_thread(manager.replay,body)
            else:
                result=await asyncio.to_thread(manager.settings,body,session['user']['open_id'])
            return respond(result)
        except (ValueError,DingTalkError) as exc:
            return respond(str(exc),400)
        except PortalError:
            return respond('请刷新规则并核对联动设备、事件表字段权限和正式写入状态。',409)
        except (KeyError,TypeError,OverflowError):
            return respond('配置内容无效。',400)
        except Exception as exc:
            logging.getLogger(__name__).warning('告警配置核验失败 %s',type(exc).__name__)
            return respond('暂时无法核验告警配置，请稍后重试。',503)

    for action in ('status','preview','settings','switch','pair','replay','firsts','manual'):
        app.add_api_route('/api/alarm-auto/'+action,admin,methods=['GET' if action in ('status','firsts') else 'POST'])
