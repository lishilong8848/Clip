<script setup lang="ts">
import { Building2, ChevronRight, ClipboardCheck } from 'lucide-vue-next';
defineProps<{ compact?: boolean }>();
defineEmits<{select:[scope:string];back:[]}>();
</script>

<template>
  <a v-if="compact" class="inspection-visit-link" href="/daily-inspection">
    <ClipboardCheck :size="19" aria-hidden="true" /><strong>日常巡检</strong>
    <span>免登录办理当班巡检</span><ChevronRight :size="16" aria-hidden="true" />
  </a>
  <section v-else class="visit-picker" aria-label="免登录巡检">
    <span class="visit-label"><ClipboardCheck :size="17" /> 免登录 · 当班办理</span>
    <h1>日常巡检</h1>
    <p>选择所在楼栋，继续本班的巡检记录。提交时会标记为免登录巡检。</p>
    <div class="visit-buildings">
      <button v-for="building in ['D','E']" :key="building" type="button" @click="$emit('select',building)">
        <Building2 :size="22" /><strong>{{ building }} 楼</strong><ChevronRight :size="18"/>
      </button>
    </div>
    <button type="button" class="visit-login" @click="$emit('back')">返回登录</button>
  </section>
</template>

<style scoped>
.inspection-visit-link,.visit-picker{box-sizing:border-box;color:var(--cf-text,#162b47);background:var(--cf-surface,#fff);border:1px solid var(--cf-border,#dfE5ef)}
.inspection-visit-link{display:flex;align-items:center;gap:6px;padding:12px;margin-top:14px;border-radius:10px;color:var(--cf-brand-blue,#2058be);text-decoration:none;font-size:14px}
.inspection-visit-link span{margin-left:auto;font-size:12px;color:var(--cf-muted,#536784)}
.inspection-visit-link:hover,.inspection-visit-link:focus-visible,.visit-buildings button:hover,.visit-buildings button:focus-visible{border-color:currentColor}
.visit-picker{display:grid;gap:16px;width:min(440px,100%);margin:clamp(18px,9vh,110px) auto;padding:clamp(16px,4vw,30px);border-radius:16px}
.visit-picker h1{margin:0;font-size:24px}
.visit-picker p{margin:0;font-size:14px;line-height:1.65;color:var(--cf-muted,#536784)}
.visit-label,.visit-buildings button{display:flex;align-items:center;gap:8px;color:var(--cf-brand-blue,#2058be)}
.visit-label{font-size:13px}
.visit-buildings{display:grid;grid-template-columns:1fr 1fr;gap:12px}
.visit-buildings button{padding:18px 12px;background:color-mix(in srgb,currentColor 6%,transparent);border:1px solid var(--cf-border,#dce5f1);border-radius:10px;font-size:18px;cursor:pointer}
.visit-buildings button svg:last-child{margin-left:auto}
.visit-login{cursor:pointer;font:inherit;font-size:14px;color:var(--cf-brand-blue,#2058be);background:none;border:none;min-height:40px}
</style>
