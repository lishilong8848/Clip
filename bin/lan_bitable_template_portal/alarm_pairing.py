"""Operator approves the relay's public device code. The shared value is never persisted."""
from functools import lru_cache
import hmac
import re
import time

from .alarm_device import Device, fingerprint, manual_key, pairing_mac

AREA = 'alarm_auto'
PAIR = 'approved-relay'
PENDING = 'relay-requests'


@lru_cache(maxsize=1)
def identity():
    return Device('lighthouse')


def bridge_secret(store, address=None):
    manual=manual_key()
    if manual is not None:
        return manual
    saved=store.get_document(AREA,PAIR)
    if not saved or (address is not None and address!=saved['address']):
        return None
    device=identity()
    if saved['host']!=device.public:
        return None
    return device.derive(saved['device'],'push')


def _recent(store,now):
    return [item for item in (store.get_document(AREA,PENDING) or {}).get('items',[])
            if 0<=now-item['seen']<=120]


def status(store):
    def brief(record):
        return {'address':record['address'],'fingerprint':fingerprint(record['device'])}
    try:
        if manual_key():
            return {'mode':'manual'}
        current=store.get_document(AREA,PAIR)
        if current:
            # A replacement host cannot collect with the old approval. Keep the former
            # device visible so the administrator can retire it without editing storage.
            value={'mode':'auto','paired':brief(current)}
            if not bridge_secret(store):
                value['host_changed']=True
            return value
        return {'mode':'auto','pending':[brief(r) for r in _recent(store,time.time())]}
    except (OSError,ValueError,KeyError):
        return {'mode':'invalid'}


def pair_status(store):
    value=status(store)
    ready=value['mode']=='manual' or (bool(value.get('paired')) and not value.get('host_changed'))
    return dict(pairing=value,bridge_ready=ready)


def hello(manager, address, headers):
    if manual_key() is not None:
        raise PermissionError
    device=identity()
    public=headers.get('x-alarm-device','')
    if not public:
        return {'public':device.public},''
    stamp=headers.get('x-alarm-time','')
    nonce=headers.get('x-alarm-nonce','')
    now=time.time()
    if not (re.fullmatch('[0-9]{10}',stamp) and abs(now-int(stamp))<=30 and re.fullmatch('[0-9a-f]{32}',nonce)):
        raise PermissionError
    key=device.derive(public,'push')
    proof=headers.get('x-alarm-proof','')
    if not re.fullmatch('[0-9a-f]{64}',proof) or not hmac.compare_digest(proof,pairing_mac(key,nonce,stamp,'request')):
        raise PermissionError
    saved, settings = _approval_or_request(manager, public, address, now, int(stamp))
    ready=bool(saved and saved['device']==public and saved['address']==address and saved['host']==device.public)
    paused = ready and not settings.get('enabled')
    if paused and headers.get('x-alarm-flow') == '1':
        return {'ready':False,'paused':True},pairing_mac(key,nonce,stamp,'paused')
    ready = ready and not paused
    return {'ready':ready},pairing_mac(key,nonce,stamp,'ready' if ready else 'pending')


def _approval_or_request(manager, public, address, now, stamp):
    # A paired heartbeat is read-only. Re-check under the writer lock before
    # inserting a pending request in case approval raced the first read.
    saved, settings = manager.store.get_alarm_peer_snapshot()
    if saved:
        return saved, settings
    with manager.events.lock('auto-settings'):
        saved, settings = manager.store.get_alarm_peer_snapshot()
        if not saved:
            requests=_recent(manager.store,now)
            # Do not let another address replace a pending request for the same public identity.
            previous=next((r for r in requests if r['device']==public),None)
            if previous and (previous['address']!=address or previous['stamp']>=stamp):
                raise PermissionError
            remaining=[r for r in requests if r['device']!=public]
            if len(remaining)>=16:
                raise PermissionError
            row=dict(device=public,address=address,seen=now,stamp=stamp)
            manager.store.put_document(AREA,PENDING,{'items':[row,*remaining]})
        return saved, settings


def decide(manager,payload,actor):
    code=payload.get('fingerprint')
    action=payload.get('action')
    if action not in ('approve','revoke') or not isinstance(code,str) or not re.fullmatch('[0-9A-F]{16}',code):
        raise ValueError('请重新选择待核对的设备。')
    with manager.events.lock('auto-settings'):
        store=manager.store
        if manual_key() is not None:
            raise ValueError('当前沿用已有连接配置。')
        if (store.get_document(AREA,'settings') or {}).get('enabled'):
            raise ValueError('请先关闭自动通报总开关并保存。')
        now=time.time()
        saved=store.get_document(AREA,PAIR)
        if action=='approve':
            matches=[r for r in _recent(store,now) if fingerprint(r['device'])==code]
            if saved or len(matches)!=1:
                raise ValueError('设备申请已变化或过期，请刷新后重新核对。')
            saved={**matches[0],'host':identity().public}
        else:
            if not saved or fingerprint(saved['device'])!=code:
                raise ValueError('已绑定设备发生变化，请刷新。')
            saved={}
        audit=dict(actor=actor,action=action,at=now,fingerprint=code)
        store.put_documents_atomic({(AREA,PAIR):saved,(AREA,PENDING):{},(AREA,'pair-change:'+str(time.time_ns())):audit})
    return pair_status(store)
