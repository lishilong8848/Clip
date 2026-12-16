<template>
  <section class="workbench-frame-page" :class="{'event-mode':eventMode}" :aria-busy="!eventMode&&loading">
    <template v-if="eventMode">
      <nav class="event-nav">
        <strong>事件通告</strong>
        <button v-if="params.has('alarm_event_id')" type="button" @click="navigate(alarmEventUrl(eventScope))">返回事件列表</button>
        <button v-else type="button" @click="navigate('/workbench-lite?scope='+encodeURIComponent(eventScope)+'&work_type=all')">其他通告</button>
      </nav>
      <EventNoticeBoard ref="eventBoard" :scope="eventScope" :active="active" :alarm-event-id="params.get('alarm_event_id')" />
    </template>
    <iframe v-else ref="frame" :src="frameUrl" title="通告管理" @load="onLoaded" />
    <div v-if="!eventMode&&(loading || error)" class="frame-state" role="status">
      <AsyncPageState :error="error ? new Error(error) : undefined" :retry="reload" />
    </div>
    <p v-if="navigationError" class="navigation-error" role="alert">{{ navigationError }}</p>
    <NoticeHistory ref="history" :scope="historyContext.scope" :work-type="historyContext.workType" :show="historyOpen" @close="historyOpen=false" @changed="historyChanged" />
  </section>
</template>

<script setup lang="ts">
import { useUsagePage } from '../usageNavigation';
import { noticePage } from '../usageRoutes';

import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import AsyncPageState from './AsyncPageState.vue';
import NoticeHistory from './NoticeHistory.vue';
import EventNoticeBoard from './EventNoticeBoard.vue';
import { alarmEventUrl } from '../alarmEvent';
import { navigate, registerNavigationGuard } from '../navigation';

const props = withDefaults(defineProps<{ search: string; active?: boolean }>(), { active: true });
const eventBoard=ref<InstanceType<typeof EventNoticeBoard>>();
const params=computed(()=>new URLSearchParams(props.search));
const eventMode=computed(()=>params.value.get('work_type')==='event');
const eventScope=computed(()=>params.value.get('scope')||'ALL');
const frame = ref<HTMLIFrameElement | null>(null), loading = ref(true), error = ref('');
const navigationError = ref('');
const nativeSearch = ref(props.search), retry = ref(0);
const history = ref<InstanceType<typeof NoticeHistory> | null>(null), historyOpen = ref(false);
const historyContext = ref({ scope: new URLSearchParams(props.search).get('scope') || 'ALL', workType: new URLSearchParams(props.search).get('work_type') || 'all' });
function historyChanged(): void { window.dispatchEvent(new Event('clipflow-business-changed')); }
let loadTimer = 0;
watch(loading, busy => {
  window.clearTimeout(loadTimer);
  if (busy) loadTimer = window.setTimeout(() => { loading.value = false; error.value = '通告页面读取超时，请重试。'; }, 15000);
}, { immediate: true });
const frameUrl = computed(() => {
  const params = new URLSearchParams(nativeSearch.value);
  params.set('_assistant_frame', '1');
  if (retry.value) params.set('_frame_retry', String(retry.value));
  return '/workbench-lite?' + params.toString();
});
function clean(url: string): URL {
  const result = new URL(url, window.location.origin);
  result.searchParams.delete('_assistant_frame'); result.searchParams.delete('_frame_retry');
  return result;
}
async function syncSearch(search: string): Promise<void> {
  if(eventMode.value){loading.value=false;return;}
  if (!props.active) return;
  try {
    if (frame.value?.contentWindow && clean(frame.value.contentWindow.location.href).searchParams.toString() === clean('/workbench-lite?' + search).searchParams.toString()) return;
  } catch { /* An expired authentication redirect may no longer be same-origin. */ }
  error.value = '';
  try {
    const child = frame.value?.contentWindow as (Window & { navigateLite?: (url: string, options: object) => Promise<void> }) | null;
    if (child?.navigateLite) { await child.navigateLite('/workbench-lite?' + search, { push: false, workspaceSwitch: true, reuseWorkspace: true }); navigationError.value = ''; return; }
  } catch (exc) { navigationError.value = exc instanceof Error ? exc.message : '通告页面读取失败，原填写已保留。'; return; }
  loading.value = true;
  if (frame.value?.contentWindow) {
    const params = new URLSearchParams(search); params.set('_assistant_frame', '1');
    frame.value.contentWindow.location.replace('/workbench-lite?' + params.toString());
  } else nativeSearch.value = search;
}
function reload(): void {
  const retryFrame = () => {
    if (!props.active || loading.value || !error.value) return;
    loading.value = true;
    error.value = '';
    nativeSearch.value = props.search;
    retry.value++;
  };
  if (guardNativeNavigation(retryFrame)) retryFrame();
}
function onLoaded(): void {
  loading.value = false;
  error.value = '';
  const child = frame.value?.contentWindow;
  if (!child) return;
  try {
    const path = new URL(child.location.href);
    if (path.origin !== location.origin || path.pathname.startsWith('/api/auth/')) {
      error.value = '登录状态已失效，请重新登录。'; return;
    }
    if (path.pathname !== '/workbench-lite' && path.pathname !== '/workbench-lite/') {
      if (props.active) navigate(clean(path.href)); return;
    }
    if (!child.document.querySelector('.workspace')) error.value = '通告页面暂未加载成功，请重试。';
    else if (props.active) navigate(clean(path.href), { replace: true, bypassGuard: true });
    setVisibility();
  } catch { error.value = '登录状态已失效，请重新登录。'; }
}
function onMessage(event: MessageEvent): void {
  if (event.origin !== location.origin || event.source !== frame.value?.contentWindow || !event.data) return;
  if (event.data.type === 'clipflow:business-changed') {
    window.dispatchEvent(new Event('clipflow-business-changed')); return;
  }
  if (!props.active) return;
  if (event.data.type === 'clipflow:notice-history') {
    if (historyOpen.value || typeof event.data.url !== 'string') return;
    let url: URL;
    try { url = clean(event.data.url); } catch { return; }
    if (url.origin !== location.origin || url.username || url.password || url.pathname !== '/' || url.searchParams.get('view') !== 'notice_history') return;
    historyContext.value = { scope: url.searchParams.get('scope') || 'ALL', workType: url.searchParams.get('work_type') || 'all' };
    historyOpen.value = true;
    return;
  }
  if (event.data.type === 'clipflow:workbench-pointer') {
    const { x, y } = event.data, rect = frame.value?.getBoundingClientRect();
    if (rect && Number.isFinite(x) && Number.isFinite(y) && x >= 0 && y >= 0 && x <= rect.width && y <= rect.height) {
      window.dispatchEvent(new CustomEvent('clipflow:workbench-pointer', { detail: { x: rect.left + x, y: rect.top + y } }));
    }
    return;
  }
  if (typeof event.data.url !== 'string') return;
  if (!['clipflow:workbench-location', 'clipflow:workbench-navigate'].includes(event.data.type)) return;
  let url: URL;
  try { url = clean(event.data.url); } catch { return; }
  if (url.origin !== location.origin || url.username || url.password || url.pathname.startsWith('/api/') || url.pathname.startsWith('/polling-work-order')) return;
  if (event.data.type === 'clipflow:workbench-location') {
    if (url.pathname.replace(/\/$/, '') !== '/workbench-lite') return;
    navigate(url, { replace: event.data.replace === true, bypassGuard: true });
  } else navigate(url);
}
let unregister: (() => void) | undefined;
function setVisibility(): void {
  const child = frame.value?.contentWindow;
  try { child?.dispatchEvent(new CustomEvent('clipflow:workbench-visibility', { detail: { active: props.active } })); } catch { /* Authentication may have redirected the frame. */ }
}
function setGuard(): void {
  unregister?.(); unregister = undefined;
  setVisibility();
  if (!props.active) return;
  unregister = registerNavigationGuard((_target, proceed) => {
    if(eventBoard.value?.guardNavigation()===false)return false;
    const resume = () => { historyOpen.value = false; if (guardNativeNavigation(proceed)) proceed(); };
    if (historyOpen.value && history.value) {
      if (!history.value.guardNavigation(resume)) return false;
      historyOpen.value = false;
    }
    return guardNativeNavigation(proceed);
  });
}
function guardNativeNavigation(proceed: () => void): boolean {
    let child: (Window & { prepareLiteNavigation?: () => Promise<boolean>; isLiteNavigationDirty?: () => boolean }) | null;
    try {
      child = frame.value?.contentWindow as typeof child;
      if (!child || typeof child.prepareLiteNavigation !== 'function') return true;
      if (child.isLiteNavigationDirty && !child.isLiteNavigationDirty()) return true;
    } catch { return true; }
    void child.prepareLiteNavigation().then(allowed => { if (allowed) proceed(); }).catch(() => { navigationError.value = '通告草稿未保存，请在通告中核对后再离开。'; });
    return false;
}
watch(() => [props.search, props.active] as const, ([search, active]) => { setGuard(); if (active) void syncSearch(search); else historyOpen.value = false; });
onMounted(() => { window.addEventListener('message', onMessage); setGuard(); });
onBeforeUnmount(() => { window.clearTimeout(loadTimer); unregister?.(); window.removeEventListener('message', onMessage); });

useUsagePage('lite_frame', () => !props.active ? '' : historyOpen.value ? 'notices/history' : eventMode.value ? 'notices/event' :
  loading.value || error.value ? '' : noticePage(new URLSearchParams(props.search).get('work_type'), new URLSearchParams(props.search).get('notice_action')));
</script>

<style scoped>
.workbench-frame-page { position: fixed; inset: 0; background: #eef3f8; }
.workbench-frame-page.event-mode{overflow:auto;padding:16px;box-sizing:border-box;background:var(--cf-surface,#eef3f8);color:var(--cf-text,#173450)}.event-nav{display:flex;align-items:center;justify-content:space-between;gap:16px;margin-bottom:16px}.event-nav button{min-height:40px;padding:6px 14px;border:1px solid var(--cf-border,#cbd5e1);border-radius:8px;background:var(--cf-surface,#fff);color:inherit;cursor:pointer}
iframe { display: block; width: 100%; height: 100%; border: 0; }
.frame-state { position:absolute; inset:0; padding:clamp(16px,5vh,52px) 16px; overflow:auto; background:#f4f7fc }
.navigation-error { position: absolute; bottom: 16px; left: 20px; max-width: 460px; background: #fff4e8; border: 1px solid #ebc99c; color: #805218; padding: 10px 14px; font-size: 13px; pointer-events: none; }
</style>
