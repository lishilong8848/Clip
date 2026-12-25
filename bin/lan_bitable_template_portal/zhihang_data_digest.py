"""Read-only preparation and durable delivery for the daily Zhihang summary."""
from __future__ import annotations

import logging
import re
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, time, timedelta

import httpx

from . import zhihang_data_cards as cards
from . import zhihang_data_sources as sources
from .feishu_delivery import FeishuDeliveryError
from .learning_daily_report import REPORT_TIME
from .zhihang_data_sync import NS, TASKS, SyncError, describe_error

DAILY = "daily"
DIGESTS = {
    DAILY: ("智航数据同步", "DAILY_COMBINED_NOTIFY", ("inspection", "change", "event")),
}
RETRY_DELAY = timedelta(minutes=10)
DELIVERY_WINDOW = timedelta(hours=1)
VPN_REMINDER_DELAY = timedelta(minutes=30)
VPN_REMINDER_KEY = 'digest-vpn-reminder'
FOLLOWUP_PREFIX = 'digest-followup:'
TERMINAL = {"sent", "delivery_unknown", "cancelled"}
log = logging.getLogger(__name__)


def _times():
    return cards._times("DAILY_COMBINED_NOTIFY_TIME", ("08:00",))


def _prepare_time():
    return cards._times("DAILY_COMBINED_PREPARE_TIME", ("00:10",))[0]


def _at(now, label):
    return datetime.combine(now.date(), time.fromisoformat(label), cards.BEIJING)


def _target(kind):
    prefix = DIGESTS[kind][1]
    chat_id = cards._chat_id(prefix + "_CHAT_ID")
    chat_name = cards._setting(prefix + "_CHAT_NAME")
    if not chat_id and not chat_name:
        chat_id = cards._chat_id("FEISHU_NOTIFY_CHAT_ID")
        chat_name = cards._setting("FEISHU_NOTIFY_CHAT_NAME")
    if not chat_id and not chat_name:
        chat_id = cards.DEFAULT_CHAT_ID
    return {"chat_id": chat_id, "chat_name": chat_name, "label": f"汇总通知群（{chat_id or chat_name}）"}


def _group_layout(groups, unit):
    counts = [(label, len(items), unit, color) for label, items, color in groups if items]
    details = [f"{label} · {line}" if len(counts) > 1 else line
               for label, items, _ in groups for line in items[:3]][:3]
    return {"counts": counts, "details": details, "hidden": sum(row[1] for row in counts) - len(details)}


def _daily_section(kind, rows, reference):
    if kind == "inspection":
        items, _ = cards._inspection_details(rows, reference, reference, report_day=reference.date())
        return {"lines": [f"异常工单 {len(items)} 张", cards._detail(items, 20)], "important": bool(items),
                "group_layout": _group_layout([("异常工单", items, "orange")], "张")}
    if kind == "change":
        _, important, tips = cards._change_focus(rows, reference)
        return {"lines": [f"重要 {len(important)} 项｜普通提示 {len(tips)} 项",
                          cards._detail(important, 10), cards._detail(tips, 5)],
                "important": bool(important), "warning": bool(tips),
                "group_layout": _group_layout([("重要", important, "red"), ("普通提示", tips, "orange")], "项")}
    groups = {"I2": [], "已恢复待解决": [], "非真实": []}
    day = reference.date()
    for row in rows:
        primary = sources._date(row.get("发生时间")) or sources._date(row.get("创建时间") or row.get("通知时间"))
        recovered = sources._date(row.get("恢复时间"))
        status = sources._text(row.get("处理状态") or row.get("事件状态"))
        if status in {"", "未知状态"}:
            status = sources._text(row.get("流程状态"))
        level = sources._first(row, "日报等级", "最高等级", "当前等级", "首次等级")
        is_i2 = re.fullmatch(r"I2(?:级)?", level, re.IGNORECASE)
        title = cards._plain(row.get("事件标题") or row.get("事件编号")) or "未命名事件"
        if primary and primary.date() == day:
            line = f"{title}｜{primary:%m-%d %H:%M}｜{cards._plain(status) or '无状态'}"
            if is_i2:
                groups["I2"].append(line)
            if sources._text(row.get("真实事件")).lower() in {"否", "false", "0", "no", "n"}:
                groups["非真实"].append(line)
        if (recovered and recovered.date() == day and sources._text(row.get("告警状态")) == "已恢复"
                and status not in {"", "未知状态", "完成", "已终止"}):
            groups["已恢复待解决"].append(f"{title}｜恢复 {recovered:%m-%d %H:%M}｜{cards._plain(status)}")
    lines = ["｜".join(f"{label} {len(items)} 条" for label, items in groups.items())]
    lines.extend(f"**{label}**\n{cards._detail(items, 5)}" for label, items in groups.items() if items)
    return {"lines": lines, "important": bool(groups["I2"]),
            "warning": bool(groups["已恢复待解决"] or groups["非真实"]),
            "group_layout": _group_layout([(label, items, "red" if label == "I2" else "orange")
                                           for label, items in groups.items()], "条")}


def _build_card(kind, members, data, reference, *, followup=False):
    title = DIGESTS[kind][0] + ('补报' if followup else '')
    important = any(item.get("important") for item in data.values())
    warning = any(item.get("warning") or item.get("error") for item in data.values())
    sections = []
    for member in members:
        item = data[member]
        lines = item.get("lines") or [f"数据待核对 · {cards._plain(item.get('error'))}"]
        sections.append((TASKS[member][0], "\n".join(filter(None, [*lines, f"[查看原表]({cards._table_url(member)})"]))))
    return cards._report_card(title, "red" if important else "yellow" if warning else "green",
                              [f"**报告日期：{reference:%Y-%m-%d}**"], sections)


def _pull(kind, reference):
    if kind == "event":
        return sources.pull_daily_report_events(reference).get("event", {})
    target_kind = "change_basic" if kind == "change" else kind
    result = sources.pull(kind, reference)
    rows = result.get(target_kind, {})
    if kind == "change" and set(rows) != set(result.get("change_workorder", {})):
        raise SyncError("变更工单及基础信息数量不一致。")
    return rows


def _deliver(card, chat_id, identity):
    from upload_event_module.services.robot_webhook import _deliver_many

    _, _, (result,) = _deliver_many("interactive", card, [chat_id], "chat_id", identity)
    return result


def _notify_vpn(text, identity):
    from clipflow_backend.runtime_helpers import send_text_to_open_ids_guarded
    from .portal_service import BUILDING_OPEN_ID_MAP, external_real_write_guard

    target = BUILDING_OPEN_ID_MAP.get('H')
    if target and external_real_write_guard().get('real_write_allowed'):
        ok, _, _ = send_text_to_open_ids_guarded(text, [target], message_uuid=identity)
        if not ok:
            log.warning('飞书未确认接收 H 楼智航 VPN 提醒。')


def _prepared(item):
    return bool(item and item.get('lines') and not item.get('error'))


class ZhihangDigests:
    def __init__(self, sync, *, group_chat="", group_app_id=None, pull=None, deliver=None, deliver_followup=None,
                 check_vpn=None, notify_vpn=None, clock=None):
        self.sync = sync
        self.store = sync.store
        self.group_chat = group_chat
        self.group_app_id = group_app_id
        self.pull = pull or _pull
        self.deliver = deliver or _deliver
        self.deliver_followup = deliver_followup
        self.check_vpn = check_vpn
        self.notify_vpn = notify_vpn or _notify_vpn
        self.clock = clock or (lambda: datetime.now(cards.BEIJING))
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ZhihangDigests")
        self.closing = threading.Event()
        self.lock = threading.Lock()
        self.worker = None

    def close(self):
        with self.lock:
            self.closing.set()
            self.executor.shutdown(wait=False, cancel_futures=True)

    def tick(self):
        with self.lock:
            if not self.closing.is_set() and (self.worker is None or self.worker.done()):
                self.worker = self.executor.submit(self.run)

    def members(self, kind):
        _, key, members = DIGESTS[kind]
        if not cards._enabled(key + "_ENABLED"):
            return []
        configured = {name: self.sync.settings(name) for name in members}
        return [name for name in members if all(configured[name].get(flag) for flag in ("enabled", "confirmed", "notify"))]

    def joins_group(self, kind=DAILY):
        return bool(self.group_chat and _target(kind)["chat_id"] == self.group_chat)

    def times(self, kind):
        return [REPORT_TIME.strftime("%H:%M")] if self.joins_group(kind) else _times()

    def group_report(self, now):
        members = self.members(DAILY) if self.joins_group() else []
        if not members:
            return None
        date = (now.date() - timedelta(days=1)).isoformat()
        if self.group_receipt(now.date().isoformat()):
            return None
        state = self.store.get_document(NS, f"digest:{DAILY}:{date}") or {}
        if state.get("status") in TERMINAL | {"sending"} or state.get("uncertain_at"):
            return None
        prepared = state.get("data", {})
        if not all(_prepared(prepared.get(member)) for member in members):
            return {'date': date, 'pending_members': members}
        sections = []
        for member in members:
            item = prepared[member]
            section = {"kind": member, "title": TASKS[member][0], "url": cards._table_url(member)}
            layout = item.get("group_layout") or {}
            if layout.get('counts'):
                section.update(layout)
            else:
                # An overnight snapshot prepared by the old version can still be used.
                summary, *lines = item["lines"]
                details = [f"• {match[1]}" for block in lines for line in block.splitlines()
                           if (match := re.match(r"\d+\\\.\s+(.+)", line))][:3]
                total = sum(map(int, re.findall(r"(\d+) [项张条]", summary)))
                section.update(text="\n".join([summary, *details]), hidden=max(0, total - len(details)))
            sections.append(section)
        return {"date": date, "sections": sections}

    def group_receipt(self, day):
        receipt = self.store.get_document(NS, "digest-group-receipt:" + DAILY) or {}
        return receipt if str(receipt.get("slot", "")).split("T", 1)[0] == day else None

    def record_group_receipt(self, day, message_id, *, followup=None, app_id=''):
        slot = f"{day}T{REPORT_TIME.isoformat()}+08:00"
        documents = {"digest-group-receipt:" + DAILY: {
            "slot": slot, "status": "sent", "message_id": message_id,
            "message": "飞书已确认随灯塔运维与学练汇总发送。",
        }}
        if followup:
            date = followup['date']
            key = FOLLOWUP_PREFIX + date
            documents['digest-group-receipt:' + DAILY].update(
                status='waiting_source', message='主卡已发，智航数据取齐后单独补报。')
            if not self.store.get_document(NS, key):
                prepared = (self.store.get_document(NS, f'digest:{DAILY}:{date}') or {}).get('data', {})
                documents[key] = {'kind': DAILY, 'slot': slot, 'date': date, 'followup': True,
                    'app_id': app_id, 'target': {'chat_id': self.group_chat}, 'members': followup['pending_members'],
                    'status': 'waiting_source', 'message': '智航数据取齐后单独补报。', 'data': prepared}
                documents['digest-latest:' + DAILY] = {label: documents[key][label] for label in ('slot', 'status', 'message')}
        self.store.put_documents(NS, documents)

    def status(self):
        result = []
        for kind, (title, key, names) in DIGESTS.items():
            if not cards._enabled(key + "_ENABLED"):
                continue
            latest = self.store.get_document(NS, "digest-latest:" + kind) or {}
            grouped = self.joins_group(kind)
            if grouped:
                receipt = self.store.get_document(NS, "digest-group-receipt:" + kind) or {}
                if receipt and (receipt.get('slot', '') > latest.get('slot', '') or (
                        receipt.get('slot') == latest.get('slot') and receipt.get('status') == 'sent')):
                    latest = receipt
            result.append({"kind": kind, "label": title + (" · 随运维与学练汇总发送" if grouped else ""),
                           "times": self.times(kind),
                           "prepare_at": _prepare_time(),
                           "start_day": None,
                           "modules": list(names), "enabled_modules": self.members(kind), "target": _target(kind),
                           "latest": {key: latest[key] for key in ("slot", "status", "message") if key in latest}})
        return result

    def _save(self, key, state):
        documents = {key: state}
        latest_key = 'digest-latest:' + state['kind']
        latest = self.store.get_document(NS, latest_key) or {}
        if state.get('slot', '') >= latest.get('slot', ''):
            documents[latest_key] = {label: state.get(label, '') for label in ('slot', 'status', 'message')}
        self.store.put_documents(NS, documents)

    def run(self):
        try:
            self._check_vpn_connection()
        except Exception:
            log.exception('智航连接检查任务异常')
        for kind in DIGESTS:
            if self.closing.is_set():
                return
            try:
                if members := self.members(kind):
                    now = self.clock()
                    self._run(kind, members, now)
                    if self.joins_group(kind):
                        self._run_group_followup(members, now)
            except Exception:
                log.exception("智航汇总任务异常 kind=%s", kind)

    def _run(self, kind, members, now):
        grouped = self.joins_group(kind)
        slot = _at(now, self.times(kind)[0])
        if now < _at(now, _prepare_time()) and now < slot:
            return
        reference = _at(slot, "00:00") - timedelta(microseconds=1)
        identity = reference.date().isoformat()
        key = f"digest:{kind}:{identity}"
        if self.group_receipt(now.date().isoformat()):
            return
        state = self.store.get_document(NS, key) or {"kind": kind, "slot": slot.isoformat(), "data": {}}
        if state.get("status") in TERMINAL or (state.get("group_ready") and
                (not grouped or all(_prepared(state["data"].get(member)) for member in members))):
            return
        if grouped and (state.get("uncertain_at") or state.get("status") == "sending"):
            state.update(status="delivery_unknown", message="原智航群卡回执待核对，未再次发送。")
            self._save(key, state)
            return
        if grouped:
            # A pre-upgrade payload with no uncertain send can be replaced by the merged card.
            state.pop("card", None)
            state["slot"] = slot.isoformat()
        if state.get("card") and members != state["members"]:
            state.update(status="delivery_unknown" if state.get("uncertain_at") else "cancelled",
                         message="通知范围已变化，已停止本张汇总卡片的补发。")
            self._save(key, state)
            return
        if now < (sources._date(state.get("next_attempt")) or slot.replace(hour=0, minute=0)):
            return
        if not state.get("card"):
            due = now >= slot
            if not grouped and not due and all(_prepared(state["data"].get(member)) for member in members):
                return
            if not due and state.get("prepare_attempts", 0) >= 3:
                return
            self._prepare(members, reference, state)
            if self.closing.is_set():
                return
            data = {member: state["data"][member] for member in members}
            errors = [f"{TASKS[member][0]} · {data[member]['error']}" for member in members if data[member].get("error")]
            if due:
                self._remind_vpn(data)
            state["prepare_attempts"] = state.get("prepare_attempts", 0) + 1
            if not due and (not grouped or errors):
                state.update(status="failed" if errors else "prepared", message="；".join(errors) or "已准备，等候发送。",
                             next_attempt=(now + RETRY_DELAY).isoformat())
                self._save(key, state)
                return
            if grouped:
                state.update(group_ready=not errors, status='failed' if errors else 'prepared', members=members,
                             message='智航数据尚未取齐，恢复后补报。' if errors else '已准备，将随灯塔运维与学练汇总发送。',
                             next_attempt=(now + RETRY_DELAY).isoformat())
                self._save(key, state)
                return
            state.update(card=_build_card(kind, members, data, reference), target=_target(kind), members=members,
                         data_errors=errors)
        self._send(key, state, members, slot, identity)

    def _prepare(self, members, reference, state):
        for member in members:
            if self.closing.is_set():
                return
            if _prepared(state['data'].get(member)):
                continue
            try:
                rows = self.pull(member, reference)
                if not rows and member != "event":
                    raise SyncError("源数据为空，无法核对。")
                state["data"][member] = _daily_section(member, rows.values(), reference)
            except Exception as exc:
                state["data"][member] = {"error": describe_error(exc)}
                if isinstance(exc, sources.ZhihangSourceError) and exc.code in {'auth_required', 'source_unavailable'}:
                    state['data'][member]['connection_error'] = True

    def _check_vpn_connection(self):
        if not self.check_vpn or self.closing.is_set():
            return
        state = self.store.get_document(NS, VPN_REMINDER_KEY) or {}
        now = self.clock()
        if any(checked and now - checked < VPN_REMINDER_DELAY for checked in (
                sources._date(state.get('checked_at')), sources._date(state.get('attempted_at')))):
            return
        if not any(settings.get('enabled') and settings.get('confirmed')
                   for settings in map(self.sync.settings, TASKS)):
            return
        self.store.put_documents(NS, {VPN_REMINDER_KEY: {**state, 'checked_at': now.isoformat()}})
        try:
            self.check_vpn()
        except (httpx.HTTPError, OSError, ValueError):
            self._remind_vpn()

    def _remind_vpn(self, data=None):
        failed = ['智航连接'] if data is None else [
            TASKS[member][0] for member, item in data.items() if item.get('connection_error')]
        if not failed or self.closing.is_set():
            return
        now = self.clock()
        last = self.store.get_document(NS, VPN_REMINDER_KEY) or {}
        attempted = sources._date(last.get('attempted_at'))
        if attempted and now - attempted < VPN_REMINDER_DELAY:
            return
        identity = str(uuid.uuid5(uuid.NAMESPACE_URL, f'lighthouse:zhihang:vpn:{int(now.timestamp()) // 1800}'))
        self.store.put_documents(NS, {VPN_REMINDER_KEY: {**last, 'attempted_at': now.isoformat(), 'message_uuid': identity}})
        text = ('【智航 VPN 登录提醒】\n' + '、'.join(failed) + '暂不可用。'
                '请在灯塔运行主机检查并登录智航 VPN，确认智航可以访问。')
        try:
            self.notify_vpn(text, identity)
        except Exception:
            log.warning('智航 VPN 提醒投递结果待核对。')

    def _run_group_followup(self, members, now):
        for document in self.store.list_documents(NS, key_prefix=FOLLOWUP_PREFIX):
            key, state = document['key'], document['payload']
            if state.get('status') in TERMINAL or not self._followup_allowed(state, members):
                continue
            next_attempt = sources._date(state.get('next_attempt'))
            if next_attempt and now < next_attempt:
                continue
            slot = sources._date(state['slot'])
            if not state.get('card'):
                reference = _at(slot, '00:00') - timedelta(microseconds=1)
                cached = (self.store.get_document(NS, f"digest:{DAILY}:{state['date']}") or {}).get('data', {})
                for member in members:
                    if not _prepared(state['data'].get(member)) and _prepared(cached.get(member)):
                        state['data'][member] = cached[member]
                self._prepare(members, reference, state)
                if self.closing.is_set():
                    return
                data = {member: state['data'][member] for member in members}
                if not all(_prepared(item) for item in data.values()):
                    state.update(status='waiting_source', next_attempt=(now + RETRY_DELAY).isoformat())
                    self._save(key, state)
                    self._remind_vpn(data)
                    continue
                state.update(card=_build_card(DAILY, members, data, reference, followup=True), data_errors=[])
            self._send(key, state, members, slot, state['date'])

    def _followup_allowed(self, state, members):
        return (self.joins_group() and state.get('target', {}).get('chat_id') == self.group_chat
                and state.get('members') == members
                and (self.group_app_id is None or self.group_app_id() == state.get('app_id')))

    def _send(self, key, state, members, slot, identity):
        kind = state["kind"]
        now = self.clock()
        followup = state.get('followup', False)
        if (self.closing.is_set() or self.members(kind) != members
                or (not self._followup_allowed(state, members) if followup else now.date() != slot.date())):
            return
        uncertain = sources._date(state.get("uncertain_at"))
        attempts = state.get("attempts", 0)
        if uncertain and (not timedelta(0) <= now - uncertain < DELIVERY_WINDOW or attempts >= 6):
            state.update(status="delivery_unknown", message="飞书投递结果待人工核对。")
            self._save(key, state)
            return
        if attempts >= 6:
            return
        target = state["target"]
        chat_id = state.get("chat_id") or cards._resolve_chat(target)
        state.update(attempts=attempts + 1, next_attempt=(now + RETRY_DELAY).isoformat())
        if not chat_id:
            state.update(status="failed", message="当前飞书应用无法唯一识别汇总通知群。")
            self._save(key, state)
            return
        if self.closing.is_set() or self.members(kind) != members:
            return
        channel = 'group-followup' if followup else kind
        request_uuid = state.get("message_uuid") or str(uuid.uuid5(
            uuid.NAMESPACE_URL, f"lighthouse:zhihang:digest:{channel}:{identity}:{chat_id}",
        ))
        state.update(status="sending", message="正在等待飞书投递回执。", chat_id=chat_id, message_uuid=request_uuid,
                     uncertain_at=(uncertain or now).isoformat())
        self._save(key, state)
        try:
            if followup and self.deliver_followup:
                result = {**self.deliver_followup(state['card'], chat_id, request_uuid, state['app_id']), 'ok': True}
            else:
                result = self.deliver(state['card'], chat_id, request_uuid)
        except FeishuDeliveryError as exc:
            result = {'failure_kind': 'uncertain' if exc.uncertain else 'not_sent'}
        except Exception:
            result = {"failure_kind": "uncertain"}
        if (result.get('ok') and result.get('message_id') and result.get('chat_id') == chat_id
                and (not followup or not self.deliver_followup or (
                    result.get('sender_app_id') == state.get('app_id') and result.get('message_uuid') == request_uuid))):
            message = '飞书已确认补报。' if followup else '飞书已确认发送。'
            if state["data_errors"]:
                message += " 卡片包含待核对的数据。"
            state.update(status="sent", message=message, message_id=result["message_id"], uncertain_at="")
        elif not uncertain and result.get("failure_kind") in {"not_sent", "blocked", "bot_unavailable", "agent_required"}:
            state.update(status="failed", message="飞书未接受卡片，请核对当前应用及目标群。", uncertain_at="")
        else:
            state.update(status="pending", message="飞书投递待确认，稍后核验。")
        self._save(key, state)
