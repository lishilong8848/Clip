"""Recall one sharing notification using the verified original application."""
import asyncio
import re

from .feishu_delivery import FeishuDeliveryError, active_bot_matches, current_app_credentials

# https://open.feishu.cn/document/server-docs/im-v1/message/delete
MESSAGE_URL = 'https://open.feishu.cn/open-apis/im/v1/messages/'

def _real_allowed(guard):
    mode = guard()
    return mode.get('real_write_allowed') and not mode.get('mock_external')


async def recall_delivery(runtime, receipt, *, bot=None):
    from .portal_service import external_real_write_guard

    if not isinstance(receipt, dict) or receipt.get('delivery_channel') != 'agent':
        raise FeishuDeliveryError('此通知没有可核验的原发送回执，无法撤回。')
    message_id, app_id = receipt.get('message_id'), receipt.get('sender_app_id')
    if not isinstance(message_id, str) or not re.fullmatch(r'om_[A-Za-z0-9]+', message_id) or not app_id:
        raise FeishuDeliveryError('原通知消息编号或发送应用缺失，无法撤回。')
    if not _real_allowed(external_real_write_guard):
        raise FeishuDeliveryError('当前运行模式不允许撤回真实飞书通知。')
    if bot is None:
        bot = getattr(runtime, 'feishu_assistant_channel', None)
    messenger = getattr(bot, 'messenger', None)
    credentials = await asyncio.to_thread(current_app_credentials)
    if (not messenger or getattr(bot, 'closing', False) or credentials[0] != app_id
            or not active_bot_matches(bot, credentials, messenger)):
        raise FeishuDeliveryError('当前飞书应用与原发送应用不一致，未撤回。')
    try:
        client, headers = await messenger.client(), await messenger.headers()
    except Exception:
        raise FeishuDeliveryError('无法连接原飞书发送应用，未撤回。') from None
    if (await asyncio.to_thread(current_app_credentials) != credentials
            or not active_bot_matches(bot, credentials, messenger)
            or getattr(bot, 'closing', False)
            or not _real_allowed(external_real_write_guard)):
        raise FeishuDeliveryError('飞书应用或运行模式已变化，未撤回。')
    try:
        response = await client.delete(MESSAGE_URL + message_id, headers=headers)
        status, body = response.status_code, response.json()
    except Exception:
        raise FeishuDeliveryError('飞书未确认撤回结果，请核对后重试。', uncertain=True) from None
    code = body.get('code') if isinstance(body, dict) else None
    if type(code) is int and 200 <= status < 300 and code == 0:
        return
    if status == 400 and code == 230011:
        # Feishu explicitly identifies this exact message as already recalled.
        return
    if status == 408 or status >= 500 or type(code) is not int or code == 0:
        raise FeishuDeliveryError('飞书未确认撤回结果，请核对后重试。', uncertain=True)
    raise FeishuDeliveryError(f'飞书拒绝撤回（code={code}），请核对原应用权限或撤回时限。', code=code)
