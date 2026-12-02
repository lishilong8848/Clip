<template>
  <NModal :show="true" preset="card" title="交接班审核" role="dialog" aria-label="交接班审核"
    class="review-scope-dialog" style="width:min(1180px,calc(100vw - 24px))" closable @update:show="show=>{if(!show)emit('close')}">
    <HandoverReviewPanel :scopes="scopes" :scope="scope" in-dialog />
  </NModal>
</template>

<script setup lang="ts">
import { NModal } from 'naive-ui';
import HandoverReviewPanel from './HandoverReviewPanel.vue';

defineProps<{scopes:{value:string;label:string}[];scope?:string}>();
const emit=defineEmits<{close:[]}>();
</script>
