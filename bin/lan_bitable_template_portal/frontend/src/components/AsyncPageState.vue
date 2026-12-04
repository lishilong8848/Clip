<template>
  <section v-if="error" class="async-page-state failed" role="status">
    <span class="state-mark" aria-hidden="true"></span>
    <div class="state-copy">
      <strong>{{ inline ? "这部分未能打开" : "页面加载失败" }}</strong>
      <p>{{ inline ? "可在新标签页恢复，当前填写会保留。" : "页面资源未加载完整，请重新加载。" }}</p>
    </div>
    <a v-if="inline" class="btn blue" :href="retryUrl()" target="_blank" rel="noopener" @click="refreshLink">在新标签页打开</a>
    <button v-else type="button" class="btn blue" @click="reload">
      重新加载
    </button>
    <ReloadPageConfirmation ref="confirmation" />
  </section>
  <section v-else class="portal-loading-lines" role="status" aria-label="页面加载中" aria-busy="true">
    <i aria-hidden="true"></i><i aria-hidden="true"></i><i aria-hidden="true"></i>
  </section>
</template>

<script setup lang="ts">
import { inject, ref } from "vue";
import { freshResourceUrl } from '../pageResources';
import ReloadPageConfirmation from "./ReloadPageConfirmation.vue";
defineProps<{ error?: Error; inline?: boolean }>();
const recoveryTarget = inject<() => string>('resource-recovery-target', () => window.location.href);
const retryUrl = () => freshResourceUrl(recoveryTarget(), 2);
function refreshLink(event: MouseEvent) {
  (event.currentTarget as HTMLAnchorElement).href = retryUrl();
}
const confirmation = ref<InstanceType<typeof ReloadPageConfirmation> | null>(null);
function reload(): void {
  confirmation.value?.request(true);
}
</script>

<style scoped>
.async-page-state {
  display: grid;
  grid-template-columns: 14px minmax(0, 1fr) auto;
  align-items: center;
  gap: 14px;
  width: min(960px, calc(100% - 48px));
  margin: 28px auto;
  border: 1px solid rgba(171, 195, 231, 0.72);
  border-radius: 22px;
  padding: 18px 20px;
  color: #23476f;
  background:
    linear-gradient(135deg, rgba(255, 255, 255, 0.96), rgba(245, 250, 255, 0.94)),
    #ffffff;
  box-shadow: 0 16px 34px rgba(16, 65, 132, 0.09);
}

.state-mark {
  width: 12px;
  height: 12px;
  border-radius: 999px;
  background: #1e63ff;
  box-shadow: 0 0 0 7px rgba(30, 99, 255, 0.1);
}

.state-copy {
  display: grid;
  gap: 4px;
  min-width: 0;
}

.state-copy strong {
  color: #0c2d63;
  font-size: 15px;
  font-weight: 950;
}

.state-copy p {
  display: -webkit-box;
  overflow: hidden;
  overflow-wrap: anywhere;
  margin: 0;
  color: #61758b;
  font-size: 13px;
  font-weight: 800;
  line-height: 1.45;
  -webkit-box-orient: vertical;
  -webkit-line-clamp: 3;
}

.state-copy small {
  color: #7b8da4;
  font-size: 12px;
  font-weight: 800;
  line-height: 1.4;
}

.async-page-state.failed {
  border-color: rgba(252, 165, 165, 0.76);
  color: #9f1239;
  background:
    linear-gradient(135deg, rgba(255, 247, 247, 0.97), rgba(255, 255, 255, 0.95)),
    #ffffff;
}

.async-page-state.failed .state-mark {
  background: #e11d48;
  box-shadow: 0 0 0 7px rgba(225, 29, 72, 0.11);
}

@media (max-width: 720px) {
  .async-page-state {
    grid-template-columns: 12px minmax(0, 1fr);
    width: calc(100% - 24px);
  }

  .async-page-state .btn {
    grid-column: 2;
    justify-self: start;
  }
}
</style>
