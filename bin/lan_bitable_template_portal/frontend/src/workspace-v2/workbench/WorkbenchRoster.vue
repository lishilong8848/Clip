<script setup lang="ts">
import { computed, ref, useId } from 'vue';
import { NModal, NPopover } from 'naive-ui';
import { ArrowRight, ChevronRight, MessageCircle, Moon, ShieldCheck, Sun, UsersRound } from 'lucide-vue-next';
import RecordViewSwitch from '../../components/RecordViewSwitch.vue';

export type RosterPerson = {name:string;open_id?:string;group?:string;position?:string;system_position?:string;duty_kind?:string};
type BuildingStaff = {scope:string;people:RosterPerson[]};
export type ShiftRoster = {date:string;shift:'白'|'夜';verified:boolean;end?:string;staff:BuildingStaff[]};
export type Handover = {current?:ShiftRoster;incoming?:ShiftRoster};
const props = defineProps<{handover?:Handover; message:string; canRetry:boolean; impersonating?:boolean; expanded?:boolean}>();
defineEmits<{retry:[]}>();
const view=ref<'cards'|'table'>('table');
const showAll=ref(false), heading=useId();
const hoverRoster=typeof window!=='undefined'&&window.matchMedia('(hover: hover)').matches;
const openBuilding=ref('');
const order=['H','A','B','C','D','E','110'];
const isIntern=(person:RosterPerson)=>[person.position,person.system_position].some(value=>value?.includes('实习'));
const isLongDayIntern=(person:RosterPerson)=>isIntern(person)&&person.duty_kind==='长白';
const showPerson=(person:RosterPerson)=>props.expanded||!isLongDayIntern(person);
function rosterPosition(person:RosterPerson){
  return person.system_position?.trim()||person.position?.trim()||'';
}
const isLeader=(person:RosterPerson,index:number)=>index===0&&person.duty_kind!=='长白';
function scheduleOrder(person:RosterPerson){
  if(person.duty_kind==='长白')return 4;
  // Panorama's duty overview orders by 岗位 before assigning the first person responsibility for the shift.
  const position=person.position?.replace(/\s+/g,'')||'';
  if(/值班长|站长|主管/.test(position))return 0;
  if(position.includes('值班员'))return 1;
  return position.includes('实习')?2:3;
}
function staffAt(shift:ShiftRoster|undefined,scope:string){
  const members=shift?.staff?.filter(row=>row.scope===scope).flatMap(row=>row.people)||[];
  const people=new Map<string,RosterPerson>();
  for(const person of members.sort((a,b)=>scheduleOrder(a)-scheduleOrder(b))){
    if(!people.has(person.name))people.set(person.name,person);
  }
  return [...people.values()];
}
const rows=computed(()=>order.flatMap(scope=>{
  const current=staffAt(props.handover?.current,scope);
  const incoming=staffAt(props.handover?.incoming,scope);
  return current.length||incoming.length?[{scope,current,incoming}]:[];
}));
const label=(scope:string)=>scope==='110'?'110站':scope+'楼';
const columns=[{id:'current',label:'当班人员'},{id:'incoming',label:'接班人员'}] as const;
function shiftRole(person:RosterPerson,index:number){
  if(isLeader(person,index))return '值班长（负责人）';
  if(isLongDayIntern(person))return '长白实习生';
  return person.duty_kind==='长白'?'长白':'值班人员';
}
function chatLink(person:RosterPerson) {
  return !props.impersonating&&/^ou_[A-Za-z0-9]+$/.test(person.open_id||'')
    ?'https://applink.feishu.cn/client/chat/open?'+new URLSearchParams({openId:person.open_id!}):'';
}
</script>

<template>
  <section class="workbench-roster" :class="{'roster-compact':!expanded}" :aria-labelledby="heading">
    <header class="roster-head">
      <UsersRound :size="17" aria-hidden="true"/><h3 :id="heading">交接班人员</h3>
      <RecordViewSwitch v-if="expanded&&rows.length" v-model="view"/>
      <button v-if="!expanded&&rows.length" type="button" class="roster-all" aria-haspopup="dialog" @click="showAll=true">排班详情 <ChevronRight :size="14" aria-hidden="true"/></button>
    </header>
    <div v-if="handover" class="roster-grid" :data-view="view" :role="view==='table'?'table':undefined">
      <div v-if="view==='table'&&rows.length" class="roster-row roster-columns" role="row">
        <span role="columnheader">楼栋</span>
        <span v-for="column in columns" :key="column.id" :class="{'current-shift':column.id==='current'}" role="columnheader">
          <b>{{ expanded?column.label:(column.id==='current'?'当班':'接班') }}</b>
        </span>
      </div>
      <div v-for="row in rows" :key="row.scope" class="roster-row" :role="view==='table'?'row':undefined">
        <div class="building-cell" :aria-label="label(row.scope)" :role="view==='table'?'rowheader':undefined">
          <NPopover :trigger="hoverRoster?'hover':'click'" placement="left" keep-alive-on-hover :duration="200" raw
            :show="openBuilding===row.scope" @update:show="openBuilding=$event?row.scope:openBuilding===row.scope?'':openBuilding"
            @clickoutside="openBuilding===row.scope&&(openBuilding='')">
            <template #trigger>
              <button type="button" class="building-label" :aria-label="label(row.scope)+'当班名单'"
                :aria-expanded="openBuilding===row.scope" aria-haspopup="dialog"
                @click="hoverRoster&&$event.detail===0&&(openBuilding=openBuilding===row.scope?'':row.scope)"
                @keydown.esc="openBuilding=''">{{ label(row.scope) }}</button>
            </template>
            <section class="roster-person roster-building-list" role="dialog" :aria-label="label(row.scope)+'当班名单'">
              <strong>{{ label(row.scope) }}当班 <small>{{ row.current.length }} 人</small></strong>
              <ul v-if="row.current.length">
                <li v-for="(person,index) in row.current" :key="person.name">
                  <span>{{ person.name }}</span>
                  <small :class="{'roster-intern':isIntern(person)}">{{ isIntern(person)&&!isLongDayIntern(person)?'实习生':shiftRole(person,index) }}</small>
                </li>
              </ul>
              <p v-else>{{ handover.current?.verified?'暂无当班排班':'当班名单待同步' }}</p>
            </section>
          </NPopover>
        </div>
        <div v-for="column in columns" :key="column.id" class="roster-shift" :class="{'current-shift':column.id==='current'}"
          :role="view==='table'?'cell':undefined">
          <ArrowRight v-if="!expanded && column.id==='current' && row.current.some(showPerson) && row.incoming.some(showPerson)"
            class="roster-arrow" :size="14" aria-hidden="true" />
          <div v-if="view==='cards'" class="shift-heading"><b>{{ column.label }}</b></div>
          <div class="shift-line" :data-shift="handover[column.id]?.shift">
            <span v-if="expanded&&handover[column.id]?.shift" class="shift-badge" :data-shift="handover[column.id]?.shift"
              :aria-label="handover[column.id]?.shift==='白'?'白班':'夜班'">
              <Sun v-if="handover[column.id]?.shift==='白'" :size="12" aria-hidden="true"/><Moon v-else :size="12" aria-hidden="true"/>
              {{ handover[column.id]?.shift }}
            </span>
          <div class="roster-names">
            <template v-for="(person,index) in row[column.id]" :key="(person.open_id||person.name)+'-'+index">
            <NPopover v-if="showPerson(person)" trigger="click" placement="top" :show-arrow="false" raw>
              <template #trigger>
                <button type="button" class="person-key" :class="{'is-intern':isLongDayIntern(person),'is-leader':isLeader(person,index)}"
                  :title="shiftRole(person,index)"
                  :aria-label="'查看'+person.name+'的基本信息 · '+shiftRole(person,index)" aria-haspopup="dialog">
                  <ShieldCheck v-if="isLeader(person,index)" class="leader-mark" :size="12" aria-hidden="true" />
                  <span class="person-name" :class="{'two-character-name': /^\p{Script=Han}{2}$/u.test(person.name)}">{{ person.name }}</span>
                </button>
              </template>
              <section class="roster-person" role="dialog" :aria-label="person.name+'的基本信息'">
                <strong>{{ person.name }}</strong>
                <dl><dt>排班角色</dt><dd>{{ shiftRole(person,index) }}</dd>
                  <template v-if="rosterPosition(person)"><dt>岗位</dt><dd>{{ rosterPosition(person) }}</dd></template>
                  <template v-if="person.group"><dt>班组</dt><dd>{{ person.group }}</dd></template>
                </dl>
                <a v-if="chatLink(person)" :href="chatLink(person)" target="_blank" rel="noopener noreferrer">
                  <MessageCircle :size="16" aria-hidden="true"/>飞书对话</a>
                <small v-else-if="!impersonating">飞书身份待核对</small>
              </section>
            </NPopover>
            </template>
            <small v-if="!row[column.id].length">{{ handover[column.id]?.verified?'暂无排班':'名单待同步' }}</small>
            <small v-else-if="!row[column.id].some(showPerson)" title="完整名单见排班详情">—</small>
          </div>
          </div>
        </div>
      </div>
      <p v-if="!rows.length" class="roster-feedback" role="status">{{ message || '暂无已核验人员' }}</p>
    </div>
    <div v-if="!handover || canRetry" class="roster-feedback" role="status">
      <span v-if="!handover">{{ message }}</span>
      <button v-if="canRetry" type="button" @click="$emit('retry')">重试排班</button>
    </div>
    <NModal v-if="!expanded" v-model:show="showAll" preset="card" title="全部排班" class="wb-roster-dialog" style="width:min(680px,calc(100vw - 24px))">
      <WorkbenchRoster :handover="handover" :message="message" :can-retry="canRetry" :impersonating="impersonating" expanded @retry="$emit('retry')"/>
    </NModal>
  </section>
</template>

<style scoped>
.workbench-roster{min-width:0;color:var(--desk-ink)}
:global(.wb-roster-dialog){--desk-ink:var(--v2-ink);--desk-muted:var(--v2-muted);--desk-paper:var(--soft-face);--desk-well:var(--soft-field);--desk-line:var(--soft-edge);--desk-green:var(--v2-palette-accent-text);--desk-green-wash:var(--v2-palette-selection)}
.roster-head{display:flex;align-items:center;flex-wrap:wrap;gap:7px;padding:7px 10px}
.roster-head h3{margin:0 auto 0 0}.roster-head svg{color:var(--desk-green)}
.roster-all{display:inline-flex;align-items:center;gap:4px;min-height:32px;padding:3px 6px;border:1px solid var(--desk-line);border-radius:7px;background:var(--desk-well);color:var(--desk-green);font:inherit;font-size:12px;cursor:pointer}
.roster-grid{display:grid;gap:4px;padding:0 8px 8px;max-inline-size:100%}
.roster-row{display:grid;grid-template-columns:38px repeat(2,minmax(0,1fr));align-items:center;gap:5px;min-width:0}
.roster-columns>span,.roster-shift,.building-label{min-width:0;padding:2px 3px;border-radius:4px}
.roster-columns>span,.shift-heading{font-size:.76rem;display:grid;place-items:center;gap:1px}
.roster-row .current-shift{background:var(--v2-palette-selection);color:var(--v2-blue)}
.roster-shift{display:grid;align-content:center;gap:4px}
.shift-line{min-width:0;display:flex;align-items:center;gap:3px}
.shift-badge{display:inline-flex;align-items:center;gap:2px;flex:none;padding:2px 3px;border-radius:4px;
  background:#e0ebff;color:#1e40af;font-size:11px;white-space:nowrap;font-weight:650}
.shift-badge[data-shift=白]{background:#fff3cd;color:#884b10}
.roster-names{display:flex;align-items:center;justify-content:flex-start;flex-wrap:wrap;gap:1px 2px;min-width:0}
.shift-line[data-shift=白] .roster-names{color:color-mix(in srgb,#b45c15 70%,var(--desk-ink))}
.shift-line[data-shift=夜] .roster-names{color:var(--v2-blue)}
.building-label{display:grid;place-items:center;min-height:22px;width:100%;border:0;background:#087d66;color:white;font:inherit;font-size:var(--cf-font-meta);font-weight:650;white-space:nowrap;cursor:pointer}
.building-label:is(:hover,:focus-visible,[aria-expanded=true]){outline:1px solid var(--v2-palette-accent-text);outline-offset:1px}
.person-key{display:inline-flex;align-items:center;justify-content:center;gap:2px;max-width:100%;min-height:24px;
  border:0;border-radius:4px;padding:1px 2px;background:transparent;color:inherit;font:inherit;font-size:.78rem;cursor:pointer;text-align:center;white-space:nowrap}
.person-name{min-width:0;overflow:hidden;text-overflow:ellipsis}
.person-name.two-character-name{inline-size:3em;text-align-last:justify}
.person-key.is-leader{font-weight:700}
.leader-mark{flex:none;color:var(--v2-blue)}
.person-key:is(:hover,:focus-visible){text-decoration:underline;background:var(--desk-paper)}
.person-key.is-intern{color:color-mix(in srgb,#895bb9 64%,var(--desk-ink));background:color-mix(in srgb,currentColor 9%,var(--desk-paper))}
.roster-names>small,.roster-feedback{color:var(--desk-muted);font-size:.72rem}
.roster-grid[data-view=cards]{gap:6px}
.roster-grid[data-view=cards] .roster-row{grid-template-columns:repeat(2,minmax(0,1fr));padding:6px;border:1px solid var(--desk-line);border-radius:8px}
.roster-grid[data-view=cards] .building-cell{grid-column:1/-1;justify-self:start}
.roster-grid[data-view=cards] .building-label{padding:2px 7px}
.roster-grid[data-view=cards] .roster-shift{align-content:start}
.roster-feedback{display:flex;align-items:center;justify-content:space-between;gap:5px;padding:5px 9px}
.roster-feedback button{border:1px solid var(--desk-line);background:var(--desk-well);border-radius:5px;color:var(--desk-green);min-height:34px}
.roster-person{width:min(224px,calc(100vw - 24px));padding:10px 12px;border-radius:10px;border:1px solid var(--v2-border);
  background:var(--soft-face,#fff);color:var(--v2-ink);box-shadow:var(--soft-key);font-size:.86rem;overflow-wrap:anywhere}
.roster-person dl{display:grid;grid-template-columns:auto minmax(0,1fr);gap:4px 9px;margin:8px 0}
.roster-person dt,.roster-person small{color:var(--v2-muted)}
.roster-person dd{margin:0}.roster-person a{display:inline-flex;align-items:center;gap:5px;min-height:36px;color:var(--v2-palette-accent-text)}
.roster-building-list{max-height:min(55dvh,300px);overflow:auto;overscroll-behavior:contain}
.roster-building-list :is(strong,li){display:flex;justify-content:space-between;gap:8px;align-items:center}
.roster-building-list ul{list-style:none;padding:0;margin:7px 0 0}
.roster-building-list li{padding:5px 0;border-top:1px solid var(--v2-border)}
.roster-building-list small{flex:none}
.roster-building-list .roster-intern{color:color-mix(in srgb,#895bb9 64%,var(--v2-ink))}
.roster-building-list p{margin:6px 0 0;color:var(--v2-muted)}
@media(pointer:coarse){.person-key,.roster-person a,.roster-feedback button,.roster-all,.roster-row .building-cell .building-label{min-height:44px}}
.roster-compact .roster-head{padding:0 0 6px}
.roster-compact .roster-head svg{color:var(--desk-blue)}
.roster-compact .roster-head h3{margin-inline-end:auto;font-size:16px}
.roster-compact .roster-all{border:0;background:transparent;padding-inline:0}
@media (min-width:768px) and (max-width:1050px) {
  /* Keep the details action next to the heading, clear of the floating assistant. */
  .roster-compact .roster-head h3{margin-inline-end:4px}
  .roster-compact .roster-all{padding-inline:6px}
}
.roster-compact .roster-grid{padding:0;gap:0;container:roster-grid / inline-size}
.roster-compact .roster-row{grid-template-columns:52px repeat(2,minmax(0,1fr));min-height:32px;gap:0 16px;border-bottom:1px solid var(--desk-line)}
.roster-compact .roster-columns{min-height:29px;border-radius:5px;background:var(--desk-well);color:var(--desk-muted);font-weight:600}
.roster-compact .roster-shift{position:relative;align-self:stretch}
.roster-compact .roster-arrow{position:absolute;inset-inline-end:-15px;top:50%;transform:translateY(-50%);color:var(--desk-muted);pointer-events:none}
.roster-compact .roster-row:not(.roster-columns) .current-shift{color:var(--desk-ink)}
.roster-compact .roster-row:not(.roster-columns) .roster-shift:last-child{color:var(--desk-muted)}
.roster-compact .roster-columns .current-shift{background:transparent;color:inherit}
.roster-compact .building-cell{justify-self:start}
.roster-compact .building-label{min-width:42px;min-height:22px;padding:1px 5px;background:var(--desk-well);color:var(--desk-muted)}
.roster-compact .shift-line{display:block}
.roster-compact .shift-line .roster-names{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,3.65rem),1fr));gap:2px;color:inherit}
.roster-compact .roster-names>small{grid-column:1/-1;text-align:center}
.roster-compact .person-key{position:relative;min-width:0;font-size:.85rem;line-height:1.25;padding-inline:8px}
.roster-compact .person-key.is-leader{color:var(--desk-ink)}
.roster-compact .leader-mark{position:absolute;inset-inline-start:0;width:9px}
@container roster-grid (max-width:340px){
  .roster-compact .roster-row{grid-template-columns:42px repeat(2,minmax(0,1fr));gap:0 12px}
  .roster-compact .roster-arrow{width:12px;inset-inline-end:-12px}
  .roster-compact .roster-shift{padding-inline:0}
  .roster-compact .shift-line .roster-names{grid-template-columns:repeat(auto-fit,minmax(min(100%,3.15rem),1fr))}
  .roster-compact .person-key{padding-inline:3px;font-size:.78rem}
  .roster-compact .person-key.is-leader{padding-inline-start:10px}
}
</style>
