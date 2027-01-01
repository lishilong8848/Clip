"""Forward EA118 equipment alarms to two fixed Feishu destinations without creating events."""
import hashlib
import logging
import re
import uuid

from upload_event_module.services import robot_webhook as bot
from . import portal_service
from .dingtalk_connector import event_group_text, timestamp
from .dingtalk_inbox import RECALLS, digest, version

LOG = logging.getLogger(__name__)
NS = 'ding_ea118_private'
NAME = 'EA118机房通告机器人'
CHAT_ID = 'oc_afb27caf36b3bfeea2de20bd6f955d21'
# Pinned from the IDC operations group and its DWS senderId. A display name alone is not trusted.
ROOM_HASH = '24964a7612d0ad3f8012703640bfd1040dd5d46be0a05c803349328beda4567d'
SENDER_HASH = '0ca01e9a1feebcd40972c5e6fdb248f3d7ebfbed36d83aae801bff49effcedcd'


def _hash(value):
    return hashlib.sha256(str(value or '').encode()).hexdigest()


def matches_group(cid):
    return _hash(cid) == ROOM_HASH


def reserved(msg):
    return msg.get('sender') == NAME or _hash(msg.get('senderId')) == SENDER_HASH


def enabled(rule):
    return rule.get('ea118Private', any(rule.get(k) for k in ('time','events','notices'))) is True


def _field(block, label):
    values = re.findall(r'(?m)^[ \t#*]*'+label+r'[：:][ \t]*([^\n\r]+)', block)
    if len(values)!=1:
        return ''
    return re.sub(r'【基线】|\*\*','',values[0]).strip()


def _summary(room, item, alarm):
    # The robot puts the device before the alarm or before each "的<测点>".
    codes = re.findall(r'(?:^|，)\s*([A-Za-z][A-Za-z0-9]*(?:[-_][A-Za-z0-9]+)+)\s*(?=的|，|$)', alarm)
    devices = list(dict.fromkeys(code.upper() for code in codes if any(c.isdigit() for c in code)))
    locations = [code if code.startswith(room+'-') else room+'-'+code for code in devices]
    if len(devices)==1 and devices[0].startswith('UPS-') and item.startswith('UPS'):
        item = item[3:]
    return '方舟报' + ('、'.join(locations) or room) + item


def _draft(block, sent):
    occurred = _field(block,'告警发生时间')
    item = _field(block,'告警项')
    detail = _field(block,'告警描述')
    if (not timestamp(occurred) or timestamp(occurred)>sent or not item or len(item)>120
            or not detail or len(detail)>8000 or re.search(r'[【】@<>]|https?://',item+detail)):
        return None
    location = re.fullmatch(
        r'机房[：:]\s*EA118(?:_C01)?[\s,，]+楼(?:栋)?[：:]\s*([ABCDEH]|110)[\s,，]+'
        r'包间[：:]\s*([A-Za-z0-9_-]+)(?:\.EA118)?[\s,，、]+'
        r'(?:机列[：:]\s*([A-Za-z0-9_-]*)\s+机柜[：:]\s*([A-Za-z0-9_-]*)\s+)?发生(.+)', detail)
    if not location:
        return None
    building,room,aisle,cabinet,alarm=location.groups()
    if re.match('[ABCDEH]',room) and not room.startswith(building):
        return None
    if item not in alarm:
        return None
    where = ' '.join(filter(None,[room, '机列'+aisle if aisle else '', '机柜'+cabinet if cabinet else '']))
    # Keep the original delivery key for existing receipts and in-flight retries.
    alarm=re.sub(r'\[[\d_]+\]', '', alarm)
    alarm=re.sub(r'\s*[,，。、]+\s*','，',alarm).strip('， ')
    detail=re.sub(r'，(?=-?\d+(?:\.\d+)?\(\d{2}:\d{2}:\d{2}\))', '、',alarm)
    if len(detail)>700:
        return None
    title='110站' if building=='110' else building+'楼'
    text=(f'【事件通告】状态：新增\n【标题】EA118机房{title}I3级事件通报\n'
          f'【来源】方舟平台\n【时间】{occurred}\n【概述】{_summary(room,item,alarm)}\n'
          '【影响】IT业务暂无影响\n【进度】1、值班工程师已前往现场查看，请知晓！')
    # A repost can refresh the sample without changing the underlying incident.
    # Keep device and measurement names, including their digits, and the occurrence time.
    point=re.sub(r'(?<=[：:、])\s*[+-]?\d+(?:\.\d+)?\(\d{2}:\d{2}:\d{2}\)', '', detail)
    return digest(building,where,occurred,item,detail),text,digest(building,where,occurred,item,point)


def drafts(msg, *, identities=None):
    text=str(msg.get('text') or '')
    if '【告警通知】' not in text or '[天气通知]' in text:
        return {}
    if (msg.get('messageType') not in ('markdown','text','richText') or msg.get('quotedMessage')
            or len(text)>64000 or text.count('【告警通知】')>20):
        return None
    results={}
    for block in text.split('【告警通知】')[1:]:
        pair=_draft(block.split('[Alert Notification]')[0],timestamp(msg['createTime']))
        if not pair:
            return None
        key,body,identity=pair
        results[key]=body
        if identities is not None and identity!=key:
            identities[key]='alarm:'+identity
    return results


def _trusted(worker,msg):
    return (matches_group(worker.cid) and msg.get('conversationId')==worker.cid
            and enabled(worker.rule) and msg.get('sender')==NAME
            and _hash(msg.get('senderId'))==SENDER_HASH
            and not worker.store.get_document(RECALLS,digest(worker.room,msg['messageId'])))


def _deliver(worker, msg, key, text, now, previous, *, group=False):
    recipient=CHAT_ID if group else portal_service.LI_SHILONG_OPEN_ID
    kind='chat_id' if group else 'open_id'
    if previous:
        if previous['state']=='sent':
            return 'sent' if previous['mid']==msg['messageId'] else 'duplicate'
        if previous['state']!='retry':
            return 'unknown'
        if previous['mid']!=msg['messageId'] or now<previous['next']:
            return 'retry'
    worker.guard('event')
    if not _trusted(worker,msg) or not recipient or not recipient.startswith('oc_' if group else 'ou_'):
        return 'review'
    # Reserve before dispatch. A timeout/crash never becomes an automatic second post.
    uid=str(uuid.uuid5(uuid.NAMESPACE_URL,('ea118-chat:' if group else 'ea118-private:')+key))
    row={'mid':msg['messageId'],'state':'sending','attempt':previous.get('attempt',0)+1,
         'uuid':uid,'at':now}
    if not group:
        row['group']=previous.get('group') if previous else CHAT_ID
    worker.store.put_document(NS,key,row)
    try:
        if group:
            content=text+'\n\n机器人自动转发，影响与进度为预设文案，请以现场核实为准。'
            content=event_group_text(content,timestamp(msg['createTime']))
            ok,_,results=bot._deliver_many('text',{'text':content},[recipient],kind,uid)
        else:
            ok,_,results=bot.send_text_to_open_ids(text,[recipient],message_uuid=uid)
        receipt=results[0] if len(results)==1 else {}
        if ok and receipt.get('ok') and receipt.get(kind)==recipient and receipt.get('message_id'):
            row.update(state='sent',receipt={k:receipt.get(k) for k in ('message_id','chat_id','sender_app_id')})
        elif not ok and receipt.get('failure_kind') in ('not_sent','bot_unavailable','blocked'):
            row.update(state='retry' if row['attempt']<4 else 'failed',
                       next=now+(15,60,300,300)[row['attempt']-1])
        else:
            row.update(state='unknown')
    except Exception as exc:
        LOG.warning('EA118 %s 回执待核验 %s',kind,type(exc).__name__)
        row.update(state='unknown')
    worker.store.put_document(NS,key,row)
    return row['state']


def _send(worker, msg, key, text, now):
    previous=worker.store.get_document(NS,key) or {}
    direct=_deliver(worker,msg,key,text,now,previous)
    # Do not fan out old private-only deliveries after an upgrade or a change of group.
    if previous and previous.get('group')!=CHAT_ID:
        return direct
    group_key='chat:'+digest(CHAT_ID,key)
    group=_deliver(worker,msg,group_key,text,now,worker.store.get_document(NS,group_key) or {},group=True)
    states={direct,group}
    if states-{'sent','duplicate','retry'}:
        return 'review'
    if 'retry' in states:
        return 'retry'
    return 'forwarded' if 'sent' in states else 'duplicate'


def process(worker, rows, now):
    """Only process the current, complete poll. Never send from a view or history replay."""
    if not matches_group(worker.cid) or not enabled(worker.rule):
        return
    cutoff=worker.inbox.cutoff(worker.cfg,worker.profile,worker.cid)
    outcomes={}
    for msg in rows:
        if not reserved(msg) or not cutoff<=timestamp(msg.get("createTime"))<=now:
            continue
        mid=msg['messageId']
        revision=digest(version(msg))
        if not _trusted(worker,msg):
            if '【告警通知】' in str(msg.get('text','')):
                outcomes[mid]=revision,'robot_review'
            continue
        try:
            identities={}
            items=drafts(msg,identities=identities)
            if items=={}:
                continue
            if not items:
                outcomes[mid]=revision,'robot_review'
                continue
            source='msg:'+digest(worker.cid,mid)
            # Resolve refreshed readings to the first receipt, even across restarts.
            # Reserve new identities only after the complete message passes validation.
            new_aliases={}
            for key,identity in identities.items():
                saved=worker.store.get_document(NS,identity)
                original=saved['key'] if saved else new_aliases.setdefault(identity,key)
                if original!=key:
                    items[original]=items.pop(key)
            keys=sorted(items)
            link=worker.store.get_document(NS,source)
            if link and (link['keys']!=keys or link['sent']!=msg['createTime']):
                outcomes[mid]=revision,'robot_review'
                continue
            if not link:
                worker.store.put_document(NS,source,{'keys':keys,'sent':msg['createTime']})
            for identity,key in new_aliases.items():
                worker.store.put_document(NS,identity,{'key':key})
            states={_send(worker,msg,k,v,now) for k,v in items.items()}
            result=('robot_review' if states-{'sent','forwarded','duplicate','retry'} else
                    'robot_pending' if 'retry' in states else
                    'robot_forwarded' if 'forwarded' in states else
                    'robot_sent' if 'sent' in states else 'robot_duplicate')
            outcomes[mid]=revision,result
        except Exception as exc:
            LOG.warning('EA118 设备告警未完成 %s',type(exc).__name__)
            outcomes[mid]=revision,'robot_review'
    worker.inbox.archive.results(worker.room,outcomes)
