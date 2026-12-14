<template>
  <div v-if="startup" class="portal-entry" :class="{ 'is-refreshing': refreshing }" role="status" aria-busy="true">
    <div v-if="refreshing" class="portal-refresh-progress">正在刷新页面…</div>
    <div v-else class="portal-entry-preview" aria-label="页面加载中">
      <div class="portal-entry-header" aria-hidden="true"><i></i><i></i><i></i></div>
      <div class="portal-entry-content" aria-hidden="true">
        <div v-for="n in 2" :key="n" class="portal-loading-lines"><i></i><i></i><i></i></div>
      </div>
    </div>
  </div>
  <section v-else-if="error" class="async-page-state failed" :class="{'is-inline':inline}" role="status">
    <span class="state-mark" aria-hidden="true"><AlertCircle :size="23" /></span>
    <div class="state-copy">
      <strong>{{ inline ? "这部分未能打开" : "页面加载失败" }}</strong>
      <p>{{ inline ? "可在新标签页继续，当前填写会保留。" : retry ? error.message : "页面资源未加载完整，请重新加载。" }}</p>
    </div>
    <a v-if="inline" class="state-action" :href="retryUrl()" target="_blank" rel="noopener" @click="refreshLink">
      在新标签页打开<ExternalLink :size="16" aria-hidden="true" />
    </a>
    <button v-else type="button" class="state-action" @click="reload">
      <RefreshCw :size="16" aria-hidden="true" />重新加载
    </button>
    <ReloadPageConfirmation ref="confirmation" />
  </section>
  <section v-else class="portal-loading-lines" role="status" aria-label="页面加载中" aria-busy="true">
    <i aria-hidden="true"></i><i aria-hidden="true"></i><i aria-hidden="true"></i>
  </section>
</template>

<script setup lang="ts">
import { inject, ref } from "vue";
import { AlertCircle, ExternalLink, RefreshCw } from "lucide-vue-next";
import { freshResourceUrl } from '../pageResources';
import ReloadPageConfirmation from "./ReloadPageConfirmation.vue";
const props = defineProps<{ error?: Error; inline?: boolean; startup?: boolean; retry?: () => void }>();
const refreshing = props.startup && document.documentElement.hasAttribute('data-portal-refresh');
const recoveryTarget = inject<() => string>('resource-recovery-target', () => window.location.href);
const retryUrl = () => freshResourceUrl(recoveryTarget(), 2);
function refreshLink(event: MouseEvent) {
  (event.currentTarget as HTMLAnchorElement).href = retryUrl();
}
const confirmation = ref<InstanceType<typeof ReloadPageConfirmation> | null>(null);
function reload(): void {
  if (props.retry) props.retry();
  else confirmation.value?.request(true);
}
</script>

<style scoped>
.async-page-state {
  container-type: inline-size;
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 12px;
  width: min(680px,100%);
  margin: clamp(12px,5vh,48px) auto;
  box-sizing: border-box;
  padding: 20px;
  border: 1px solid var(--workbench-line,#dce5f1);
  border-radius: 14px;
  background: var(--workbench-surface,#fff);
  color: var(--v2-ink,#172941);
  text-align: start;
  box-shadow: 0 6px 24px #1e447509;
}
.is-inline { margin-block: 8px; padding: 14px; box-shadow: none }
.state-mark {
  flex: none;
  display: grid;
  place-items: center;
  width: 40px;
  height: 40px;
  border-radius: 12px;
  color: #ad580a;
  background: #fff2dc;
}
.state-copy { flex: 1 1 210px; min-width: 0; overflow-wrap: anywhere }
.state-copy strong { font-size: 16px; font-weight: 650; line-height: 1.5 }
.state-copy p { margin: 4px 0 0; color: var(--v2-muted,#566a82); font-size: 14px; line-height: 1.6 }
.async-page-state .state-action {
  box-sizing: border-box;
  display: inline-flex;
  justify-content: center;
  align-items: center;
  flex: 0 0 auto;
  gap: 7px;
  min-height: 44px;
  max-width: 100%;
  padding: 8px 15px;
  border: 0;
  border-radius: 9px;
  background: var(--v2-palette-accent,#1859d6);
  color: var(--v2-palette-on-accent,#fff);
  font: 550 14px/1.45 system-ui,sans-serif;
  cursor: pointer;
  text-decoration: none;
}
.state-action:focus-visible { outline: 3px solid #8cb6ff; outline-offset: 3px }
@container (max-width: 480px) {
  .state-copy { flex-basis: calc(100% - 54px) }
  .async-page-state .state-action { width: 100% }
}
@container (max-width: 225px) {
  .state-mark { display:none }
  .state-copy { flex-basis:100% }
}
</style>
