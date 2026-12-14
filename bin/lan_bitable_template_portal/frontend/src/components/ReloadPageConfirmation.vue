<template>
  <ConfirmDialog :open="open" title="重新加载页面？" kicker="未保存的内容" tone="warning"
    message="重新加载会丢失尚未保存的输入。可先取消，保存或复制内容后再重试。"
    cancel-label="取消" confirm-label="重新加载" confirm-class="portal-reload-submit" @resolve="resolve" />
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

<style>
/* Scoped to reload decisions in both dialog renderers. */
[role="dialog"]:has(.portal-reload-submit) {
  box-sizing: border-box;
  width: min(416px,calc(100vw - 32px));
  max-height: calc(100dvh - 36px);
  overflow-y: auto;
  border-radius: 16px;
  padding: 22px;
}
[role="dialog"]:has(.portal-reload-submit) footer {
  display: grid;
  grid-template-columns: minmax(0,1fr) minmax(0,1.4fr);
  align-items: stretch;
  gap: 10px;
  padding-top: 16px;
}
[role="dialog"]:has(.portal-reload-submit) footer button {
  min-height: 44px;
  padding: 6px 10px;
  min-width: 0;
  font-weight: 600;
  border-radius: 10px;
}
[role="dialog"] footer button.portal-reload-submit {
  background: #b23b36;
  border-color: transparent;
  color: #fff;
}
@media(max-width: 520px) {
  [role="dialog"].confirm-modal:has(.portal-reload-submit) { display: block }
  .confirm-modal:has(.portal-reload-submit) .confirm-icon { display:none }
}
</style>
