<template>
  <section class="stocktake-host" :aria-busy="phase === 'loading'">
    <div ref="host"></div>
    <p v-if="phase === 'loading'" role="status">正在打开库存盘点…</p>
    <AsyncPageState v-if="failure" :error="failure" inline />
  </section>
</template>

<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from "vue";
import AsyncPageState from "./AsyncPageState.vue";
import { navigate } from "../navigation";
import { loadResource } from "../pageResources";
import { logicalUrl } from "../workspace-v2/version";

const props = defineProps<{ scope?: string; embedded?: boolean; impersonationId?: string }>();
const host = ref<HTMLDivElement | null>(null);
const phase = ref<"loading" | "ready" | "error">("loading");
const failure = ref<Error>();
let disposed = false;
let unmount: (() => void) | undefined;
async function start() {
  phase.value = "loading";
  try {
    const { mountStocktake } = await loadResource(() => import("../../stocktake-ui/bundle/stocktake.mjs"));
    if (disposed || !host.value) return;
    unmount = mountStocktake(host.value, {
      impersonationId: props.impersonationId,
      readUrl: () => logicalUrl().href,
      navigate: (url, replace) => navigate(url, { replace }),
      onBack: () => navigate("/"),
    });
    phase.value = "ready";
  } catch (error) {
    if (!disposed) {
      failure.value = error instanceof Error ? error : new Error('Stocktake resources did not load');
      phase.value = "error";
    }
  }
}
onMounted(start);
onBeforeUnmount(() => { disposed = true; unmount?.(); });
</script>

<style scoped>
.stocktake-host { min-width: 0; width: 100%; }
.stocktake-host :deep(header h1) { color: inherit; }
.stocktake-host > p { padding: 1rem; }
</style>
