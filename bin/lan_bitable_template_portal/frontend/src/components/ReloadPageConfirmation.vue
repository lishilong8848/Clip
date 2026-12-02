<template>
  <ConfirmDialog :open="open" title="重新加载页面？" message="重新加载会丢失尚未保存的输入，请确认后继续。" confirm-label="重新加载" @resolve="resolve" />
</template>

<script setup lang="ts">
import { ref } from 'vue';
import { requestPageReload } from '../navigation';
import { hasEditedInputs } from '../pageResources';
import ConfirmDialog from './ConfirmDialog.vue';

const open = ref(false);
let pending: (() => void) | undefined;

function request(resourceFailure = false): void {
  requestPageReload(proceed => {
    if(resourceFailure && !hasEditedInputs()){proceed();return;}
    pending = proceed;
    open.value = true;
  }, resourceFailure);
}

function resolve(confirmed: boolean): void {
  const proceed = pending;
  pending = undefined;
  open.value = false;
  if (confirmed) proceed?.();
}

defineExpose({ request });
</script>
