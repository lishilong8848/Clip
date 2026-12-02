<template>
  <section class="stocktake-host" :aria-busy="phase === 'loading'">
    <div ref="host"></div>
    <p v-if="phase === 'loading'" role="status">正在打开库存盘点…</p>
    <p v-if="phase === 'error'" role="alert">
      盘点页面加载失败。<button type="button" @click="start">重新加载</button>
    </p>
  </section>
</template>

<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from "vue";
import { navigate } from "../navigation";
import { logicalUrl } from "../workspace-v2/version";

defineProps<{ scope?: string; embedded?: boolean }>();
const host = ref<HTMLDivElement | null>(null);
const phase = ref<"loading" | "ready" | "error">("loading");
let disposed = false;
let unmount: (() => void) | undefined;
async function start() {
  phase.value = "loading";
  try {
    const { mountStocktake } = await import("../../stocktake-ui/bundle/stocktake.mjs");
    if (disposed || !host.value) return;
    unmount = mountStocktake(host.value, {
      readUrl: () => logicalUrl().href,
      navigate: (url, replace) => navigate(url, { replace }),
      onBack: () => navigate("/"),
    });
    phase.value = "ready";
  } catch {
    if (!disposed) phase.value = "error";
  }
}
onMounted(start);
onBeforeUnmount(() => { disposed = true; unmount?.(); });
</script>

<style scoped>
.stocktake-host { min-width: 0; width: 100%; }
.stocktake-host :deep(header h1) { color: inherit; }
.stocktake-host > p { padding: 1rem; }
.stocktake-host > p button { margin-left: .5rem; color: #174ea6; }
</style>
