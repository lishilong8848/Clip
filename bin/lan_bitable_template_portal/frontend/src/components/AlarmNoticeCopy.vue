<script setup lang="ts">
import { onBeforeUnmount, ref, watch } from 'vue';
import { Check, Copy } from 'lucide-vue-next';

const props = defineProps<{ text:string }>();
const emit = defineEmits<{ blocked:[] }>();
const hint = ref('');
let timer: ReturnType<typeof setTimeout>;
function reset() { clearTimeout(timer); hint.value=''; }
watch(()=>props.text,reset);
onBeforeUnmount(reset);

async function copy() {
  reset();
  const text=props.text;
  let copied=false;
  try {
    await navigator.clipboard.writeText(text);
    copied=true;
  } catch {
    // Clipboard API may be unavailable on intranet HTTP.
    const previous=document.activeElement;
    const area=document.createElement('textarea');
    area.value=text;
    area.readOnly=true;
    area.style.cssText='position:fixed;left:0;top:0;opacity:0;pointer-events:none';
    document.body.append(area);
    try {
      area.focus({preventScroll:true});
      area.select();
      area.setSelectionRange(0,text.length);
      copied=document.execCommand('copy');
    } catch { /* Let the user select the preview. */ }
    finally {
      area.remove();
      if(previous instanceof HTMLElement)previous.focus({preventScroll:true});
    }
  }
  if(props.text!==text)return;
  hint.value=copied?'已复制':'请长按或选中原文复制';
  if(!copied)emit('blocked');
  timer=setTimeout(reset, copied ? 2200 : 7000);
}
</script>

<template>
  <button type="button" class="aa-copy" @click="copy">
    <Check v-if="hint==='已复制'" :size="15" /><Copy v-else :size="15" />
    <span aria-live="polite">{{ hint || '复制通告' }}</span>
  </button>
</template>

<style scoped>
.alarm-auto button.aa-copy {background:var(--aa-tint);color:var(--aa-accent);border-color:transparent;font-weight:600}
</style>
