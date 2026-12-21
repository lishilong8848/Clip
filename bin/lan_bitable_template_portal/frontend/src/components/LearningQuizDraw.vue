<script setup lang="ts">
import { computed, onBeforeUnmount, ref } from 'vue';
import { Shuffle } from 'lucide-vue-next';
import { NButton, NModal } from 'naive-ui';
import { bankLabels, requestLearning } from '../api/learning';
import { randomHexId } from '../browserStorage';
import type { Dict } from '../api/client';

const props = defineProps<{ questions: Dict[]; disabled: boolean }>();
const emit = defineEmits<{ apply: [items: Dict[]]; drawing: [value: boolean] }>();
const bank = ref(''), quantity = ref(''), error = ref(''), note = ref('');
const confirming = ref(false), drawing = ref(false);
const lifetime = new AbortController();
const manual = computed(() => props.questions.filter(q => q.origin !== 'bank'));
const drawn = computed(() => props.questions.length - manual.value.length);
const remaining = computed(() => 100 - manual.value.length);
const count = computed(() => Number(quantity.value));
const invalid = computed(() => {
  if (!remaining.value) return '已满 100 题，删除部分手动题后可继续抽题。';
  if (!/^(?:[1-9]\d?|100)$/.test(quantity.value)) return '请输入 1 至 100 之间的整数。';
  if (count.value > remaining.value) return '保留手动题后，最多可抽 ' + remaining.value + ' 道题。';
  return '';
});

function requestDraw() {
  if (props.disabled || drawing.value) return;
  if (invalid.value) { error.value = invalid.value; return; }
  if (drawn.value) confirming.value = true;
  else void draw();
}
async function draw() {
  confirming.value = false;
  if (props.disabled || drawing.value || invalid.value) return;
  error.value = ''; note.value = '';
  drawing.value = true;
  emit('drawing', true);
  try {
    const kept = manual.value;
    const result = await requestLearning({ signal: lifetime.signal }, '/sharing/quiz-draw', 'POST', {
      bank: bank.value, count: count.value, exclude_stems: kept.map(q => q.stem || ''),
    });
    if (lifetime.signal.aborted) return;
    if (!Array.isArray(result.questions) || result.questions.length !== count.value) {
      throw new Error('返回题量与填写数量不一致，已保留原题，请重试。');
    }
    const items = result.questions.map((q: Dict) => ({ ...q, id: 'draw-' + randomHexId() }));
    emit('apply', [...kept, ...items]);
    note.value = '已从 ' + result.available + ' 道可用题中抽取 ' + items.length + ' 道。';
  } catch (e) {
    if (!lifetime.signal.aborted) error.value = (e as Error).message;
  } finally {
    if (!lifetime.signal.aborted) { drawing.value = false; emit('drawing', false); }
  }
}
onBeforeUnmount(() => {
  lifetime.abort();
  if (drawing.value) emit('drawing', false);
});
</script>

<template>
  <section class="quiz-draw" aria-label="题库随机抽题" :aria-busy="drawing">
    <header>
      <strong><Shuffle :size="16" />题库随机抽题</strong>
      <span>手动 {{ manual.length }} 题 · 题库 {{ drawn }} 题 · 合计 {{ questions.length }} / 100</span>
    </header>
    <div class="draw-fields">
      <label>题库范围
        <select v-model="bank" aria-label="题库范围" :disabled="disabled || drawing" @change="error = note = ''">
          <option value="">全部题库</option>
          <option v-for="(label, key) in bankLabels" :key="key" :value="key">{{ label }}</option>
        </select>
      </label>
      <label>抽题数量
        <input v-model.trim="quantity" aria-label="抽题数量" type="text" inputmode="numeric" placeholder="填写 1–100"
          autocomplete="off" :disabled="disabled || drawing" @input="error = note = ''" @keydown.enter.prevent="requestDraw" />
      </label>
      <NButton type="primary" attr-type="button" :disabled="disabled || !remaining" :loading="drawing"
        @click="requestDraw">{{ drawn ? '重新抽题' : '随机抽题' }}</NButton>
    </div>
    <p v-if="error || (quantity || !remaining) && invalid" role="alert" class="draw-error">{{ error || invalid }}</p>
    <p v-else-if="note" role="status">{{ note }}修改仅对本次测验生效。</p>
    <p v-else>从已发布且同步完成的题目中抽取，自动去重。跳过附件题、答案不完整或超出答题卡限制的题目。</p>
    <NModal v-model:show="confirming" preset="dialog" title="确认重新抽题？" type="warning"
      positive-text="确认重抽" negative-text="取消" @positive-click="draw">
      重新抽取 {{ count }} 道题，将替换现有 {{ drawn }} 道题库题及其修改。手动题和答题名单会保留。
    </NModal>
  </section>
</template>

<style scoped>
.quiz-draw { padding:14px 16px; border:1px solid var(--cf-border,#dce5ef); border-radius:10px;
  background:var(--cf-surface,#fff); margin:0 0 16px; min-width:0; }
.quiz-draw header,.quiz-draw strong { display:flex; align-items:center; gap:8px; }
.quiz-draw header { flex-wrap:wrap; justify-content:space-between; }
.quiz-draw strong { font-size:15px; }
.quiz-draw strong svg { color:var(--v2-blue,#215acb); }
.quiz-draw header span,.quiz-draw p { color:var(--cf-muted,#52667d); font-size:13px; line-height:1.5; margin:0; }
.quiz-draw p.draw-error { color:var(--cf-danger,#b42332); }
.draw-fields { display:grid; grid-template-columns:minmax(150px,280px) minmax(115px,160px) max-content;
  align-items:end; gap:12px; margin:12px 0 8px; }
.draw-fields label { display:grid; gap:5px; min-width:0; font-weight:600; font-size:13px; }
.draw-fields :is(select,input) { font:inherit; font-weight:400; color:inherit; width:100%; box-sizing:border-box;
  min-width:0; height:38px; border:1px solid var(--cf-border,#d3deeb); border-radius:7px; padding:6px 9px;
  background:var(--cf-surface,#fff); }
.draw-fields .n-button { height:38px; }
@media(max-width:600px) {
  .quiz-draw { padding:12px; }
  .draw-fields { grid-template-columns:minmax(0,1.3fr) minmax(0,1fr); gap:10px; }
  .draw-fields .n-button { grid-column:1/-1; height:42px; }
}
</style>
