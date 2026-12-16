<script setup lang="ts">
import { computed, ref } from 'vue';
import { building, terms, type AlarmRecord } from '../alarmAuto';

const props = defineProps<{ scope?:string; records:AlarmRecord[] }>();
const selected = defineModel<string>({required:true});
const search = ref('');
const points = computed(() => terms(props.records.filter(row => row.scope===props.scope).map(row=>row.point)
  .filter(p=>!/[\r\n]/.test(p)).join('\n')));
const matches = computed(() => points.value.filter(p=>p.toLowerCase().includes(search.value.trim().toLowerCase())));
const checked = computed(() => new Set(terms(selected.value)));
function update(list:string[], add:boolean) {
  const next = new Set(checked.value);
  for (const point of list) {
    if (add) next.add(point);
    else next.delete(point);
  }
  selected.value = [...next].join('\n');
}
const tooMany = computed(() => new Set([...matches.value,...checked.value]).size > 100);
</script>

<template>
  <div class="aa-points">
    <p v-if="!scope" class="aa-alert">请先选择一个楼栋，再勾选本楼测点。</p>
    <template v-else>
      <div class="aa-row">
        <b>{{ building(scope) }} · 已选 {{ checked.size }} / 100</b>
        <small>按完整路径匹配任意一个测点</small>
      </div>
      <div class="aa-row">
        <input v-model="search" type="search" aria-label="搜索测点" class="aa-grow" placeholder="搜索本楼最近采集的设备或测点">
        <button type="button" :disabled="!matches.length || tooMany" @click="update(matches,true)">全选筛选结果（{{ matches.length }}）</button>
        <button type="button" :disabled="!matches.some(p=>checked.has(p))" @click="update(matches,false)">取消筛选结果</button>
      </div>
      <small v-if="tooMany">全选将超过 100 个，请缩小筛选范围。</small>
      <div v-if="matches.length" class="aa-checks" role="group" aria-label="可选测点">
        <label v-for="point in matches" :key="point">
          <input type="checkbox" :checked="checked.has(point)" :disabled="!checked.has(point) && checked.size>=100"
            @change="update([point],($event.target as HTMLInputElement).checked)">{{ point }}
        </label>
      </div>
      <small v-else>暂无匹配测点，可在下方粘贴完整路径。</small>
      <label>已选测点 · 支持粘贴，每行一个
        <textarea v-model="selected" rows="3" aria-label="已选测点" placeholder="从上方选择，或按行粘贴本楼测点完整路径" />
      </label>
    </template>
  </div>
</template>

<style scoped>
.aa-points {display:grid;gap:8px;padding:10px;background:var(--aa-tint);border-radius:8px;min-width:0}
.aa-checks {max-height:190px;overflow:auto;display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,275px),1fr));gap:2px 12px}
.alarm-auto .aa-checks label {display:flex;align-items:center;gap:6px;padding:6px 4px;cursor:pointer;overflow-wrap:anywhere}
.aa-checks label:hover {background:var(--aa-face);border-radius:5px}
</style>
