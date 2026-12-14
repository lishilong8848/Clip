<template>
  <Teleport :to="pageHost || 'body'">
    <button class="assistant-entry-fallback" :class="{'assistant-fallback-inline':pageHost,'assistant-fallback-above-nav':mobileNavigation && !pageHost}" type="button" :disabled="!error"
      :title="error ? '助手加载失败，刷新页面重试' : '正在载入灯塔助手'"
      :aria-label="error ? '助手加载失败，刷新页面重试' : '正在载入灯塔助手'" @click="confirmation?.request(true)">
      <Bot v-if="error" :size="26" /><Loader2 v-else :size="26" class="spin" /><span>{{ error ? '刷新重试' : '加载中' }}</span>
    </button>
  </Teleport>
  <ReloadPageConfirmation ref="confirmation" />
</template>

<script setup lang="ts">
import { Bot, Loader2 } from 'lucide-vue-next';
import { inject, ref } from 'vue';
import ReloadPageConfirmation from './ReloadPageConfirmation.vue';
const pageHost = inject('lighthouse-page-host', ref<HTMLElement | null>(null));
const mobileNavigation = inject('workspace-mobile-navigation', ref(false));
defineProps<{ error?: Error }>();
const confirmation = ref<InstanceType<typeof ReloadPageConfirmation> | null>(null);
</script>

<style scoped>
.assistant-entry-fallback { position: fixed; right: 24px; bottom: 24px; z-index: 10200; width: 76px; height: 76px; display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 3px; border: 1px solid #0f766e; border-radius: 50%; background: #0f766e; color: #fff; font: 12px sans-serif; cursor: pointer; box-shadow: 0 4px 18px #122c302e; }
.assistant-entry-fallback:disabled { cursor: progress; opacity: 1; }
.assistant-entry-fallback.assistant-fallback-above-nav { bottom: calc(88px + env(safe-area-inset-bottom, 0px)); }
.assistant-entry-fallback.assistant-fallback-inline { position: static; width: auto; height: auto; min-height: 44px; flex-direction: row; gap: 8px; padding: 8px 14px; border-radius: 10px; }
.assistant-entry-fallback:focus-visible { outline: 3px solid #14b8a6; outline-offset: 3px; }
.assistant-entry-fallback:not(.assistant-fallback-inline) {
  width: 54px; height: 54px; right: 16px; gap: 0;
  background: var(--v2-palette-accent,#1859d6); color: var(--v2-palette-on-accent,#fff);
  border: 2px solid #ffffffb3; box-shadow: 0 4px 15px #15366729;
}
.assistant-entry-fallback:not(.assistant-fallback-inline) span { display:none }
.assistant-entry-fallback:not(.assistant-fallback-inline):disabled { pointer-events:none }
.spin { animation: loading-spin 1s linear infinite; }
@keyframes loading-spin { to { transform: rotate(360deg); } }
@media (prefers-reduced-motion: reduce) { .spin { animation: none; } }
@media print { .assistant-entry-fallback { display: none; } }
</style>
