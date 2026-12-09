<template>
  <ToolSelfCheckPage v-if="view === 'tool-self-check'" :scope="scope" :tool-view="toolView"
    :tool-session="toolSession" :tool-asset="toolAsset" :tool-order="toolOrder" :read-only="readOnly" />
  <RiskInspectionPage v-else :scope="scope" :view="view" :release-id="releaseId" />
</template>

<script setup lang="ts">
import { asyncResourceComponent } from '../asyncResourceComponent';

defineProps<{ scope?: string; view?: string; releaseId?: string; toolView?: string; toolSession?: string; toolAsset?: string; toolOrder?: string; readOnly?: boolean }>();
const RiskInspectionPage = asyncResourceComponent(() => import('./RiskInspectionPage.vue'));
const ToolSelfCheckPage = asyncResourceComponent(() => import('./ToolSelfCheckPage.vue'));
</script>
