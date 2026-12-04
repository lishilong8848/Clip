<script setup lang="ts">
import { computed, ref, watch } from 'vue';
import { taskPeriodRange, type TaskPeriod } from './taskTiles';
import type { WorkItem } from './sources';
const props=defineProps<{plans:WorkItem[];period:TaskPeriod;clock:number;scope:string;scopeLabel:string;planState?:string;plansRestricted?:boolean}>();
const range=computed(()=>taskPeriodRange(props.period,props.clock));
const dateFormat=new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',month:'numeric',day:'numeric',hour:'2-digit',minute:'2-digit',hourCycle:'h23'});
const timeText=(value:number)=>dateFormat.format(value);
const rowScope=(item:WorkItem)=>(item.referencedScopes?.length?item.referencedScopes:[item.scope]).map(s=>/^[A-EH]$/.test(s)?s+'楼':s==='110'?'110站':s).join('、');
const outcome=ref<'应完成'|'已完成'|'未完成'>('应完成');
const planDetailsOpen=ref(false);
const outcomes=['应完成','已完成','未完成'] as const;
const duePlans=computed(()=>props.plans.filter(item=>item.dueAt!==undefined&&item.dueAt>=range.value.start&&item.dueAt<range.value.end)
  .sort((a,b)=>a.dueAt!-b.dueAt!||a.title.localeCompare(b.title,'zh-CN')));
const outcomeRows=computed(()=>({'应完成':duePlans.value,'已完成':duePlans.value.filter(item=>item.planOutcome==='已完成'),
  '未完成':duePlans.value.filter(item=>item.planOutcome==='未完成')}));

watch(()=>props.scope,()=>{planDetailsOpen.value=false;});
</script>
<template>
    <details v-if="planState&&planState!=='deny'" class="plan-details" :key="scope"
      :open="planDetailsOpen" @toggle="planDetailsOpen=($event.currentTarget as HTMLDetailsElement).open">
      <summary>通告计划完成明细 <small>按计划截止日 · {{ scopeLabel }}</small></summary>
      <template v-if="planDetailsOpen">
      <p>{{ range.caption }} · {{ planState==='ok'&&!plansRestricted?'本范围已读取的通告计划':'来源未读全，仅显示已取得的计划' }}</p>
      <div class="period-switch" role="group" aria-label="计划完成明细">
        <button v-for="key in outcomes" :key="key" :aria-pressed="key===outcome" @click="outcome=key">{{ key }} <b>{{ outcomeRows[key].length }}</b></button>
      </div>
      <ul v-if="outcomeRows[outcome].length">
        <li v-for="item in outcomeRows[outcome]" :key="item.key"><strong>{{ item.title }}</strong><span>{{ rowScope(item) }} · {{ timeText(item.dueAt!) }} 截止 · {{ item.planOutcome||'待核对' }}</span></li>
      </ul>
      <p v-else>{{ planState==='ok'&&!plansRestricted?'本周期无此类计划':'尚未取得此类计划' }}</p>
      </template>
    </details>
</template>
<style scoped>
.plan-details{border-top:1px solid var(--desk-line);padding:9px 4px 2px;min-width:0}
.plan-details summary{cursor:pointer;font-weight:600}
.plan-details small,.plan-details p,.plan-details li span{color:var(--desk-muted);font-size:.8rem}
.plan-details .period-switch{display:inline-flex}
.plan-details ul{padding:0;list-style:none;max-block-size:24rem;overflow-y:auto}
.plan-details li{display:flex;align-items:baseline;justify-content:space-between;flex-wrap:wrap;gap:4px 12px;padding:6px;border-bottom:1px solid var(--desk-line);overflow-wrap:anywhere}
.period-switch{display:flex;gap:6px}.period-switch button{color:var(--desk-muted);background:transparent;border:1px solid var(--desk-line);border-radius:5px;padding:4px 8px}.period-switch [aria-pressed=true]{color:var(--desk-blue);border-color:currentColor}
</style>
