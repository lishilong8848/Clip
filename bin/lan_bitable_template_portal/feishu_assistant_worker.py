"""One SDK long connection, authenticated with the current Qt application."""
import argparse
import hashlib
import json
import logging
from pathlib import Path
import sys


def worker_credentials(path):
    from openclaw_service.assistant.lighthouse_ai import unprotect_key
    from .feishu_assistant_settings import channel_credentials
    snapshot = json.loads(path.read_text(encoding="utf-8"))
    live = json.loads(path.with_name("feishu_assistant.json").read_bytes())
    if any(live.get(key) != snapshot.get(key) for key in ('app_id', 'secret_cipher', 'enabled', 'bridge_cipher')):
        raise ValueError("飞书长连接快照已失效")
    app, secret = channel_credentials(live)
    bridge = unprotect_key(live['bridge_cipher'])
    if not bridge:
        raise ValueError("飞书长连接缺少私有桥接信息")
    return app, secret, bridge


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--callback", required=True)
    args = parser.parse_args()
    log = (args.config.parent / "feishu_assistant.log").open("a", encoding="utf-8", buffering=1)
    sys.stdout = sys.stderr = log
    from urllib.parse import urlsplit
    target = urlsplit(args.callback)
    if target.scheme != "http" or target.hostname != "127.0.0.1" or target.path != "/api/assistant/feishu-event":
        raise ValueError("Invalid private callback")
    from openclaw_service.protocol import InstanceLock
    app, secret, bridge = worker_credentials(args.config)
    def require_current():
        if worker_credentials(args.config) != (app, secret, bridge):
            raise ValueError("飞书应用已切换")

    lock = InstanceLock()
    lock.name = "Local\\ClipFlowFeishuAssistant-" + hashlib.sha256(app.encode()).hexdigest()[:24]
    with lock:
        import httpx
        # The local callback never leaves loopback. TLS loading is not needed here.
        # Card callbacks must be answered within 3 seconds, so the local durable
        # ingest is given a hard 2s budget.
        local = httpx.Client(trust_env=False, verify=False, timeout=2)
        cloud = httpx.Client(timeout=15)
        require_current()
        response = cloud.post("https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal",
            json={"app_id": app, "app_secret": secret}).json()
        if response.get("code") != 0 or not response.get("tenant_access_token"):
            raise RuntimeError("消息应用认证失败")
        require_current()
        bot = cloud.get("https://open.feishu.cn/open-apis/bot/v3/info/", headers={"Authorization": "Bearer " + response["tenant_access_token"]}).json()
        bot_id = (bot.get("bot") or bot.get("data", {}).get("bot") or {}).get("open_id")
        if bot.get("code") != 0 or not bot_id:
            raise RuntimeError("请为飞书应用启用机器人能力并发布应用")
        cloud.close()
        require_current()
        headers = {"Authorization": "Bearer " + bridge}
        local.post(args.callback, headers=headers, json={"kind": "ready", "app_id": app, "bot_id": bot_id}).raise_for_status()
        import lark_oapi as lark

        def received(data):
            # Acknowledge only after the portal's durable inbox has accepted the event.
            result = local.post(args.callback, headers=headers, content=lark.JSON.marshal(data).encode("utf-8"))
            result.raise_for_status()
            return result.json()

        from lark_oapi.event.callback.model.p2_card_action_trigger import (
            CallBackToast, CallBackCard, P2CardActionTriggerResponse,
        )

        def card_action_triggered(data):
            # Acknowledge durable receipt only; business execution runs asynchronously.
            response = P2CardActionTriggerResponse()
            toast = CallBackToast()
            try:
                result = received(data)
            except Exception as exc:  # pragma: no cover - durable inbox re-accepts via dedup
                print("[ClipFlow][FeishuAssistant] 卡片回调入库暂不可用: " + type(exc).__name__, flush=True)
                toast.type = "error"
                toast.content = "暂未接收，请稍后重试"
                response.toast = toast
                return response
            toast.type = "info" if result.get('ok', True) else "error"
            toast.content = str(result.get('toast') or "已收到，正在处理")[:180]
            response.toast = toast
            if result.get('ok') and isinstance(result.get('card'), dict):
                response.card = CallBackCard({'type': 'raw', 'data': result['card']})
            return response

        handler = (lark.EventDispatcherHandler.builder("", "")
            .register_p2_im_message_receive_v1(received)
            .register_p2_card_action_trigger(card_action_triggered)
            .build())
        class SafeLogs(logging.Filter):
            def filter(self, record):
                text = record.getMessage().replace(secret, "[redacted]").replace(bridge, "[redacted]")
                import re
                record.msg = re.sub(r"wss://\S+", "[飞书长连接]", text)
                record.args = ()
                return True
        from lark_oapi.core.log import logger
        logger.addFilter(SafeLogs())
        print("[ClipFlow][FeishuAssistant] 开始连接飞书智能体；请订阅 im.message.receive_v1 与 card.action.trigger。群聊新问题需 @机器人；已建立的话题可继续回复，免 @ 需应用获授接收群消息权限。", flush=True)
        try:
            require_current()
            lark.ws.Client(app, secret, event_handler=handler, log_level=lark.LogLevel.INFO).start()
        finally:
            local.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("[ClipFlow][FeishuAssistant] 长连接启动未完成，请检查机器人能力、事件订阅及网络；错误类型=" + type(exc).__name__, flush=True)
        sys.exit(1)
