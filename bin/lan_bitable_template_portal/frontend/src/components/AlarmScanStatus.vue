<template>
  <section class="alarm-scan-status" aria-label="告警扫码中转">
    <header class="relay-heading">
      <div>
        <h2>中转状态</h2>
        <p v-if="updatedAt">更新于 <time :datetime="updatedAt.toISOString()">{{ formatter.format(updatedAt) }}</time></p>
      </div>
      <button type="button" class="relay-refresh" :disabled="loading || saving || savingKey" @click="load">
        <RefreshCw :size="16" aria-hidden="true" />
        {{ loading ? '读取中…' : '刷新状态' }}
      </button>
    </header>

    <p v-if="error" class="relay-error" role="alert">{{ error }}<template v-if="status"> 当前显示上次读取结果。</template></p>
    <p v-else-if="loading && !status" class="relay-message" role="status">正在读取中转状态…</p>
    <template v-if="status">
      <dl class="relay-summary">
        <div>
          <dt>中转服务</dt>
          <dd :class="status.ready ? 'relay-success' : 'relay-warning'">{{ status.ready ? '就绪' : '不可用（HTTP 503）' }}</dd>
          <dd class="relay-detail">{{ status.reason }}</dd>
        </div>
        <div>
          <dt>扫码签名密钥</dt>
          <dd>{{ configLabel(status.signing_key_configured) }}</dd>
          <dd v-if="status.signing_key_editable && secureKeyEditing" class="relay-key-action">
            <button v-if="!editingKey" type="button" class="relay-refresh" :disabled="loading || saving || !!error" @click="openKeyEditor">更换密钥</button>
          </dd>
          <dd v-else-if="status.signing_key_editable" class="relay-detail">请通过 HTTPS 或在灯塔主机上更换。</dd>
        </div>
        <div>
          <dt>飞书鉴权</dt>
          <dd>{{ status.feishu_configured === true ? '已就绪' : status.feishu_configured === false ? '未就绪' : '无法确认' }}</dd>
        </div>
      </dl>
      <form v-if="editingKey" class="relay-key-editor" aria-labelledby="relay-key-title" @submit.prevent="saveKey">
        <h2 id="relay-key-title">更换扫码签名密钥</h2>
        <p id="relay-key-help">保存后立即生效。请先在二维码生成端准备同一密钥，旧密钥签发的二维码将无法通过飞书中转校验。</p>
        <label for="relay-new-key">新密钥（32–256 字符）</label>
        <div class="relay-key-actions">
          <input id="relay-new-key" ref="keyInput" v-model="newKey" :type="showKey ? 'text' : 'password'"
            aria-describedby="relay-key-help" autocomplete="off" autocapitalize="off" spellcheck="false"
            :disabled="savingKey" required />
          <button type="button" class="relay-refresh" :disabled="savingKey || !newKey" :aria-pressed="showKey" @click="showKey = !showKey">{{ showKey ? '隐藏' : '显示' }}</button>
          <button type="button" class="relay-refresh" :disabled="savingKey" @click="generateKey">生成随机密钥</button>
        </div>
        <label class="relay-key-confirm"><input v-model="confirmKeyChange" type="checkbox" :disabled="savingKey" /> 我已确认旧二维码受影响</label>
        <p v-if="keyError" class="relay-error" role="alert">{{ keyError }}</p>
        <div class="relay-key-actions">
          <button type="submit" class="relay-refresh relay-primary" :disabled="!keyMayBeSaved">{{ savingKey ? '保存中…' : '保存密钥' }}</button>
          <button type="button" class="relay-refresh" :disabled="savingKey" @click="closeKeyEditor">取消</button>
        </div>
      </form>
      <p v-if="keySaved" class="relay-success" role="status">扫码签名密钥已保存并生效。</p>
      <section class="relay-send" aria-labelledby="relay-send-title">
        <div>
          <h2 id="relay-send-title">发送飞书群</h2>
          <p id="relay-send-description">仅控制扫码中转的飞书群发送。关闭后仍登记灯塔事件、同步多维表，并继续钉钉流程。</p>
        </div>
        <button v-if="sendEnabled !== null" type="button" role="switch" class="relay-refresh"
          :aria-checked="sendEnabled" aria-labelledby="relay-send-title" aria-describedby="relay-send-description"
          :disabled="loading || saving || savingKey || !!error" @click="toggleSending">
          <ToggleRight v-if="sendEnabled" class="relay-success" :size="21" aria-hidden="true" />
          <ToggleLeft v-else :size="21" aria-hidden="true" />
          {{ saving ? '保存中…' : sendEnabled ? '已开启' : '已关闭' }}
        </button>
        <p v-else class="relay-message">状态无法确认，请刷新状态。</p>
        <p v-if="sendError" class="relay-error" role="alert">{{ sendError }}</p>
      </section>
      <p v-if="scanUrl" class="relay-entry">扫码入口 <a :href="scanUrl" target="_blank" rel="noopener noreferrer">{{ scanUrl }}</a></p>

      <section class="relay-records" aria-labelledby="relay-records-title">
        <div>
          <h2 id="relay-records-title">飞书发送记录</h2>
          <p v-if="status.records_status === 'available'">数字为各分类总数，下方各显示最近 10 条时间。</p>
        </div>
        <p v-if="status.records_status === 'missing'" class="relay-message">发送记录尚未建立。</p>
        <p v-else-if="status.records_status === 'unavailable'" class="relay-message">暂时无法读取发送记录，请刷新重试。</p>
        <div v-else class="relay-ledger-grid">
          <section aria-labelledby="relay-sent-title">
            <header><h3 id="relay-sent-title">已确认</h3><strong class="relay-success">{{ status.sent_total ?? '—' }}</strong></header>
            <p v-if="!sent.length" class="relay-message">暂无已确认记录。</p>
            <ul v-else>
              <li v-for="(time, index) in sent" :key="index"><time :datetime="time.toISOString()">{{ formatter.format(time) }}</time></li>
            </ul>
          </section>
          <section aria-labelledby="relay-pending-title">
            <header><h3 id="relay-pending-title">待核对</h3><strong class="relay-warning">{{ status.pending_total ?? '—' }}</strong></header>
            <p v-if="!pending.length" class="relay-message">暂无待核对记录。</p>
            <template v-else>
              <p class="relay-message">可能仍在发送，请在飞书群核对。</p>
              <ul>
                <li v-for="(time, index) in pending" :key="index"><time :datetime="time.toISOString()">{{ formatter.format(time) }}</time></li>
              </ul>
            </template>
          </section>
        </div>
      </section>
      <p class="relay-channel"><strong>钉钉</strong> 由外部扫码页处理，灯塔无法核对发送结果。</p>
    </template>
  </section>
</template>

<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref } from 'vue';
import { RefreshCw, ToggleLeft, ToggleRight } from 'lucide-vue-next';
import { ApiError, requestJson } from '../api/client';

type Status = {
  ready: boolean;
  reason: string;
  signing_key_configured: boolean | null;
  signing_key_editable?: boolean;
  feishu_configured: boolean | null;
  feishu_send_enabled?: boolean | null;
  records_status: 'available' | 'missing' | 'unavailable';
  sent_total: number | null;
  pending_total: number | null;
  recent_sent: number[];
  recent_pending: number[];
  public_scan_url?: string | null;
};

const formatter = new Intl.DateTimeFormat('zh-CN', {
  dateStyle: 'short', timeStyle: 'medium', timeZone: 'Asia/Shanghai',
});
const status = ref<Status | null>(null);
const updatedAt = ref<Date | null>(null);
const loading = ref(false);
const saving = ref(false);
const error = ref('');
const sendError = ref('');
const editingKey = ref(false);
const newKey = ref('');
const showKey = ref(false);
const confirmKeyChange = ref(false);
const savingKey = ref(false);
const keySaved = ref(false);
const keyError = ref('');
const keyInput = ref<HTMLInputElement | null>(null);
const controller = new AbortController();
const statusPath = '/api/admin/alarm-scan/status';
const secureKeyEditing = location.protocol === 'https:' || ['127.0.0.1', 'localhost', '[::1]'].includes(location.hostname);
const keyMayBeSaved = computed(() => {
  const length = [...newKey.value].length;
  return secureKeyEditing && !!status.value?.signing_key_editable && !loading.value && !saving.value &&
    !savingKey.value && !error.value && confirmKeyChange.value && length >= 32 && length <= 256 &&
    newKey.value === newKey.value.trim();
});
const sendEnabled = computed(() => {
  const enabled = status.value?.feishu_send_enabled;
  return typeof enabled === 'boolean' ? enabled : null;
});
const times = (values: number[] | undefined) => Array.isArray(values)
  ? values.filter(seconds => Number.isFinite(seconds) && seconds > 0)
    .map(seconds => new Date(seconds * 1000)).filter(date => Number.isFinite(date.valueOf()))
  : [];
const sent = computed(() => times(status.value?.recent_sent));
const pending = computed(() => times(status.value?.recent_pending));
const scanUrl = computed(() => {
  const value = status.value?.public_scan_url;
  if (!value) return '';
  try {
    const url = new URL(value, window.location.origin);
    return url.pathname === '/alarm-scan/scan' && !url.search && !url.hash &&
      !url.username && !url.password && (url.protocol === 'https:' || url.origin === window.location.origin)
      ? url.href : '';
  } catch {
    return '';
  }
});

function configLabel(value: boolean | null) {
  return value === true ? '已配置' : value === false ? '未配置' : '无法确认';
}

async function load() {
  if (loading.value || saving.value || savingKey.value) return;
  loading.value = true;
  error.value = '';
  sendError.value = '';
  try {
    const data = await requestJson(statusPath, {
      cache: 'no-store', timeoutMs: 8000, signal: controller.signal,
    });
    if (typeof data?.ready !== 'boolean' || !['available', 'missing', 'unavailable'].includes(data.records_status)) {
      throw new Error('中转状态响应格式异常，请刷新重试。');
    }
    status.value = data as Status;
    updatedAt.value = new Date();
  } catch (cause) {
    if (controller.signal.aborted) return;
    if (cause instanceof ApiError && (cause.status === 401 || cause.status === 403)) {
      closeKeyEditor();
      status.value = null;
      updatedAt.value = null;
    }
    error.value = cause instanceof Error ? cause.message : '读取中转状态失败，请刷新重试。';
  } finally {
    loading.value = false;
  }
}

async function toggleSending() {
  const current = status.value;
  const enabled = sendEnabled.value;
  if (!current || enabled === null || loading.value || saving.value || savingKey.value || error.value) return;

  saving.value = true;
  sendError.value = '';
  try {
    const data = await requestJson(statusPath, {
      method: 'PUT',
      body: JSON.stringify({ feishu_send_enabled: !enabled }),
      cache: 'no-store',
      timeoutMs: 8000,
      signal: controller.signal,
    });
    if (data?.feishu_send_enabled !== !enabled) throw new Error('开关保存结果未确认。');
    current.feishu_send_enabled = data.feishu_send_enabled;
  } catch (cause) {
    if (controller.signal.aborted) return;
    if (cause instanceof ApiError && (cause.status === 401 || cause.status === 403)) {
      closeKeyEditor();
      status.value = null;
      updatedAt.value = null;
      error.value = cause.message;
    } else {
      current.feishu_send_enabled = null;
      sendError.value = '开关保存结果未确认，请刷新状态后重试。';
    }
  } finally {
    saving.value = false;
  }
}

async function openKeyEditor() {
  keySaved.value = false;
  editingKey.value = true;
  await nextTick();
  keyInput.value?.focus();
}

function closeKeyEditor() {
  editingKey.value = false;
  newKey.value = '';
  showKey.value = false;
  confirmKeyChange.value = false;
  keyError.value = '';
}

function generateKey() {
  const bytes = window.crypto.getRandomValues(new Uint8Array(32));
  newKey.value = Array.from(bytes, value => value.toString(16).padStart(2, '0')).join('');
  confirmKeyChange.value = false;
  keyError.value = '';
}

async function saveKey() {
  if (!keyMayBeSaved.value) return;
  savingKey.value = true;
  keyError.value = '';
  try {
    const data = await requestJson(`${statusPath}/signing-key`, {
      method: 'PUT', body: JSON.stringify({ signing_key: newKey.value, confirm: true }),
      cache: 'no-store', timeoutMs: 8000, signal: controller.signal,
    });
    if (data?.signing_key_configured !== true) throw new Error('保存结果未确认。');
    closeKeyEditor();
    keySaved.value = true;
  } catch (cause) {
    if (controller.signal.aborted) return;
    if (cause instanceof ApiError && (cause.status === 401 || cause.status === 403)) {
      closeKeyEditor();
      status.value = null;
      error.value = '请重新登录或使用 HTTPS 后刷新状态。';
    } else {
      keyError.value = cause instanceof ApiError && cause.status < 500
        ? cause.message : '保存结果未确认，可以使用同一密钥重试。';
    }
  } finally {
    savingKey.value = false;
  }
  if (keySaved.value) await load();
}

onMounted(load);
onBeforeUnmount(() => controller.abort());
</script>

<style scoped>
.alarm-scan-status { display: grid; gap: 16px; min-width: 0; color: var(--v2-ink, #162439); }
.relay-heading, .relay-send, .relay-ledger-grid header { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 8px 16px; }
h2, h3, p, dl, dd, ul { margin: 0; }
h2 { font-size: 17px; font-weight: 650; }
h3 { font-size: 14px; font-weight: 650; }
p, dt, .relay-detail { font-size: 13px; line-height: 1.55; color: var(--v2-muted, #475569); }
time { font-variant-numeric: tabular-nums; }
.relay-heading p, .relay-detail, .relay-send h2 + p, .relay-records h2 + p { margin-top: 4px; }
.relay-refresh { display: inline-flex; align-items: center; justify-content: center; gap: 8px; min-height: 44px; padding: 8px 14px; border: 1px solid var(--v2-border, #c4d2e1); border-radius: 8px; background: var(--cf-surface, #fff); color: var(--v2-ink, #213956); font: inherit; cursor: pointer; }
.relay-refresh:hover:not(:disabled) { border-color: var(--v2-blue, #2563eb); color: var(--v2-blue, #1858bd); }
.relay-refresh:disabled { cursor: wait; opacity: .7; }
.relay-refresh:focus-visible, a:focus-visible { outline: 2px solid var(--v2-blue, #2563eb); outline-offset: 2px; }
.relay-summary, .relay-ledger-grid { display: grid; gap: 12px; }
.relay-summary { grid-template-columns: minmax(0, 2fr) repeat(2, minmax(0, 1fr)); }
.relay-ledger-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
.relay-summary > div, .relay-send, .relay-records, .relay-channel { padding: 14px; border: 1px solid var(--v2-border, #d8e5f1); border-radius: 9px; background: var(--cf-surface, #fff); }
.relay-send .relay-error { flex-basis: 100%; }
.relay-summary dd:first-of-type { margin-top: 4px; font-weight: 650; }
.relay-key-action { margin-top: 8px; }
.relay-key-editor { display: grid; gap: 10px; padding: 14px; border: 1px solid var(--v2-border, #d8e5f1); border-radius: 9px; background: var(--cf-surface, #fff); }
.relay-key-actions { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
.relay-key-actions > input { flex: 1 1 230px; min-width: 0; min-height: 44px; padding: 8px 12px; border: 1px solid var(--v2-border, #c4d2e1); border-radius: 8px; background: var(--cf-surface, #fff); color: inherit; font: inherit; }
.relay-key-confirm { display: flex; align-items: center; gap: 8px; min-height: 32px; }
.relay-primary { background: var(--v2-blue, #1858bd); color: white; }
.relay-primary:hover:not(:disabled) { color: white; }
.relay-entry a { color: var(--v2-blue, #1858bd); overflow-wrap: anywhere; text-decoration: underline; }
.relay-records { display: grid; gap: 12px; }
.relay-ledger-grid section:first-child { border-inline-end: 1px solid var(--v2-border, #d8e5f1); padding-inline-end: 12px; }
.relay-ledger-grid ul { list-style: none; padding: 0; }
.relay-ledger-grid li { border-block-start: 1px solid var(--v2-border, #d8e5f1); padding: 8px 0; font-size: 13px; }
.relay-ledger-grid header + p, .relay-ledger-grid ul { margin-top: 8px; }
.relay-ledger-grid strong { font-size: 20px; font-variant-numeric: tabular-nums; }
.relay-channel strong { margin-inline-end: 5px; color: var(--v2-ink, #162439); }
.relay-success { color: var(--cf-success, #166751); }
.relay-warning { color: var(--cf-warning, #88521e); }
.relay-error { border-inline-start: 3px solid currentColor; padding: 8px 12px; color: var(--cf-danger, #a7333b); }
@media (max-width: 620px) {
  .relay-summary, .relay-ledger-grid { grid-template-columns: minmax(0, 1fr); }
  .relay-ledger-grid section:first-child { border-inline-end: 0; border-block-end: 1px solid var(--v2-border, #d8e5f1); padding: 0 0 12px; }
}
</style>
