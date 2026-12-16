<script setup lang="ts">
import { computed, ref } from 'vue';
import { ArrowDown, ArrowUp, ArrowUpDown, Search } from 'lucide-vue-next';
import type { Dict } from '../api/client';

const props=defineProps<{rooms:Dict[]}>();
const emit=defineEmits<{
  racks:[state:string,room:string,type:string];
  records:[room:string];
  locate:[room:string];
}>();
const types=['','网络机柜','服务器机柜'];
const kind=ref(''),query=ref('');
const columns=[
  {key:'total',label:'总数'}, {key:'powered',label:'已上电'}, {key:'rate',label:'上电率'},
  {key:'formal',label:'正式电'}, {key:'test',label:'测试电'}, {key:'off',label:'未上电/已下电'}, {key:'unknown',label:'待核实'},
] as const;
type Key = typeof columns[number]['key'];
type Values = Record<Key,number|null>;
const sortKey=ref<Key|'name'|''>(''), ascending=ref(true);
function sortBy(key:Key|'name') {
  if(sortKey.value!==key){sortKey.value=key;ascending.value=key==='name';}
  else if(ascending.value===(key==='name'))ascending.value=!ascending.value;
  else sortKey.value='';
}
function order(key:string) {
  return key!==sortKey.value?'none':ascending.value?'ascending':'descending';
}
function count(value:unknown):number|null{
  return typeof value==='number' && Number.isFinite(value) && value>=0 ? value : null;
}
function rate(total:number|null,powered:number|null){
  return total && powered!==null ? 100*powered/total : null;
}
function metrics(room:Dict):Values{
  const type=kind.value;
  const counts=type ? room.type_counts?.[type] : room.counts;
  const summary=type ? room.type_summary?.[type] : undefined;
  const total=count(type ? summary?.total??room.types?.[type] : room.total);
  const formal=count(counts?.formal), test=count(counts?.test);
  const powered=count(summary?.powered??counts?.powered)??(formal!==null&&test!==null ? formal+test : null);
  return {total,powered,formal,test,rate:rate(total,powered),off:count(summary?.off??counts?.off),unknown:count(counts?.unknown)};
}
const records=computed(()=>props.rooms.map(room=>({
  id:room.id as string,
  name:room.name ? (String(room.name).includes(String(room.id)) ? String(room.name) : room.id+' · '+room.name) : room.id+' 包间',
  values:metrics(room),
})));
const matching=computed(()=>{
  const text=query.value.trim().toLowerCase();
  const rows=records.value.filter(row=>(row.id+' '+row.name).toLowerCase().includes(text));
  const key=sortKey.value;
  if(!key)return rows;
  const direction=ascending.value?1:-1;
  return rows.sort((a,b)=>{
    if(key==='name')return a.name.localeCompare(b.name,'zh-CN',{numeric:true})*direction;
    const x=a.values[key],y=b.values[key];
    if(x===null||y===null)return x===y?0:x===null?1:-1;
    return (x-y)*direction;
  });
});
const totals=computed(()=>{
  const values={} as Values;
  for (const {key} of columns) {
    if(key==='rate')continue;
    const items=matching.value.map(row=>row.values[key]);
    values[key]=items.every((n):n is number=>n!==null) ? items.reduce((sum,x)=>sum+x,0) : null;
  }
  values.rate=rate(values.total,values.powered);
  return values;
});
function display(key:Key,n:number|null){
  return n===null?'—':key==='rate'?n.toFixed(1)+'%':String(n);
}
</script>

<template>
  <div class="room-comparison">
    <div class="room-toolbar">
      <div class="room-switch" role="group" aria-label="机柜类型">
        <button v-for="type in types" :key="type" type="button" :aria-pressed="type===kind" @click="kind=type">{{type||'全部机柜'}}</button>
      </div>
      <small role="status">{{ matching.length }} 个包间</small>
      <label><Search :size="15" aria-hidden="true"/><input type="search" v-model="query" aria-label="搜索包间" placeholder="包间编号或名称"></label>
    </div>
    <div class="room-scroll" tabindex="0" role="region" aria-label="包间数据对比">
      <table class="room-matrix" :aria-label="(kind||'全部机柜')+'包间汇总'">
        <thead><tr>
          <th scope="col" :aria-sort="order('name')"><button type="button" @click="sortBy('name')">包间<component :is="sortKey==='name'?(ascending?ArrowUp:ArrowDown):ArrowUpDown" :size="13" aria-hidden="true"/></button></th>
          <th v-for="col in columns" :key="col.key" scope="col" :aria-sort="order(col.key)" :data-power="col.key">
            <button type="button" @click="sortBy(col.key)">{{col.label}}<component :is="sortKey===col.key?(ascending?ArrowUp:ArrowDown):ArrowUpDown" :size="13" aria-hidden="true"/></button>
          </th>
          <th scope="col">操作</th>
        </tr></thead>
        <tbody>
          <tr v-for="row in matching" :key="row.id">
            <th scope="row" :title="row.name"><button type="button" class="room-name" :aria-label="row.id+'包间台账'" @click="emit('records',row.id)">{{ row.name }}</button></th>
            <td v-for="col in columns" :key="col.key" :data-state="col.key" :data-power="col.key">
              <span v-if="row.values[col.key]===null" class="room-missing">—</span>
              <span v-else-if="col.key==='rate'" class="room-rate"><i aria-hidden="true"><i :style="{width:Math.min(row.values.rate??0,100)+'%'}"/></i>{{display('rate',row.values.rate)}}</span>
              <button v-else type="button" :aria-label="row.id+'包间'+(col.key==='total'?'全部机柜':col.label)"
                :class="{'needs-check':col.key==='unknown'&&row.values.unknown,'room-zero':!row.values[col.key]}"
                @click="emit('racks',col.key,row.id,kind)">{{ row.values[col.key] }}</button>
            </td>
            <td><button type="button" class="room-link" @click="emit('locate',row.id)">平面定位</button><button type="button" class="room-link" @click="emit('records',row.id)">包间台账</button></td>
          </tr>
          <tr v-if="!matching.length"><td colspan="9" class="room-empty">{{query?'没有匹配的包间':'暂无包间数据'}}</td></tr>
        </tbody>
        <tfoot v-if="matching.length"><tr><th scope="row">{{query.trim()?'筛选合计':'全楼合计'}}</th>
          <td v-for="col in columns" :key="col.key" :data-power="col.key">{{ display(col.key,totals[col.key]) }}</td><td></td>
        </tr></tfoot>
      </table>
    </div>
  </div>
</template>

<style scoped>
.room-comparison{min-width:0;display:grid;gap:10px;container-type:inline-size}
.room-toolbar,.room-switch,.room-toolbar label{display:flex;align-items:center;gap:6px;min-width:0}
.room-toolbar{flex-wrap:wrap;gap:10px}
.room-toolbar label{margin-left:auto;padding:0 9px;gap:6px;border:1px solid var(--cab-line);border-radius:7px;background:var(--cab-face);color:var(--cab-muted)}
.room-toolbar label input{border:0;box-shadow:none;min-width:0;width:150px;min-height:32px;padding:4px 0;color:var(--cab-ink);background:transparent;font-size:13px}
.room-toolbar label:focus-within{outline:2px solid var(--cab-accent)}
.room-switch{background:var(--cab-field);border-radius:8px;padding:3px;gap:2px}
.room-comparison .room-switch button,.room-comparison .room-matrix button{background:transparent;box-shadow:none;border:0;border-radius:5px;color:inherit;min-height:30px;min-width:0;margin:0;padding:4px 9px;display:inline-flex;align-items:center;justify-content:center;gap:4px;font:inherit;white-space:nowrap}
.room-comparison .room-switch button{font-size:13px}
.room-comparison .room-switch button[aria-pressed=true]{background:var(--cab-face);color:var(--cab-accent);font-weight:600;box-shadow:0 1px 3px #19354d1a}
.room-scroll{isolation:isolate;min-width:0;max-width:100%;overflow-x:auto;border:1px solid var(--cab-line);border-radius:8px;scrollbar-width:thin;overscroll-behavior-inline:contain}
.room-matrix{border-collapse:separate;border-spacing:0;width:100%;text-align:center;font-size:14px;font-variant-numeric:tabular-nums;white-space:nowrap}
.room-matrix :is(td,th){padding:4px 5px;vertical-align:middle;border:0;border-bottom:1px solid var(--cab-line);line-height:1.4;text-align:center;background:var(--cab-face)}
.room-matrix :is(thead th,tfoot td,tfoot th){position:sticky;z-index:2;background:var(--cab-field);font-weight:600}
.room-matrix thead th{top:0;font-size:13px;color:var(--cab-muted)}
.room-matrix th[scope=row],.room-matrix th:first-child{position:sticky;left:0;text-align:left;padding-left:12px;border-right:1px solid var(--cab-line);z-index:1}
.room-matrix thead th:first-child,.room-matrix tfoot th:first-child{z-index:3}
.room-matrix tfoot :is(th,td){bottom:0;border:0;border-top:1px solid var(--cab-line);padding-block:10px}
.room-matrix tbody tr:hover :is(td,th){background:color-mix(in srgb,var(--cab-accent) 5%,var(--cab-face))}
.room-comparison .room-matrix .room-name{display:block;text-align:left;font-weight:600;max-width:clamp(114px,18cqw,250px);text-overflow:ellipsis;overflow:hidden}
.room-comparison .room-matrix button:hover,.room-comparison .room-matrix .room-link,.room-matrix th:not([aria-sort=none]) svg{color:var(--cab-accent)}
.room-comparison .room-matrix button:hover{text-decoration:underline}
.room-matrix .room-missing,.room-comparison .room-matrix .room-zero{color:var(--cab-muted)}
.room-comparison .room-matrix .needs-check{font-weight:650;background:color-mix(in srgb,#e58c25 13%,transparent);color:var(--cf-warning,#b36108)}
.room-comparison .room-matrix [data-power]:is([data-power="powered"],[data-power="formal"],[data-power="test"],[data-power="off"]){color:color-mix(in srgb,var(--power-color) 50%,var(--cab-ink));font-weight:650}
.room-comparison .room-matrix th[data-power]:is([data-power="powered"],[data-power="formal"],[data-power="test"],[data-power="off"]) button::before{content:"";width:6px;height:6px;flex:none;border-radius:50%;background:var(--power-color)}
.room-rate{display:inline-flex;align-items:center;justify-content:space-between;gap:8px;min-width:108px}
.room-rate i{display:block;height:5px;border-radius:3px}
.room-rate>i{width:52px;background:var(--cab-line)}
.room-rate i i{background:var(--cab-accent)}
@container(max-width:900px){
  .room-matrix{font-size:13px}
  .room-rate{min-width:0}.room-rate>i{display:none}
  .room-matrix :is(td,th){padding-inline:3px}
  .room-matrix th[scope=row],.room-matrix th:first-child{padding-left:3px}
  .room-comparison .room-matrix button{padding-inline:6px;min-height:36px}
}
@container(max-width:555px){
  .room-toolbar{gap:7px}.room-toolbar label{flex:1 1 140px;margin-left:0}
  .room-toolbar label input{width:100%}
  .room-comparison .room-switch button{padding:6px 8px;min-height:36px}
  .room-comparison .room-matrix .room-name{max-width:98px}
}
</style>
