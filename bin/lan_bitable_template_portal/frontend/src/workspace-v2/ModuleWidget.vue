<template>
  <section class="v2-full-module" :data-module-widget="item.module" @click="followLink" @click.capture="markUsageInteraction" @keydown.capture="markUsageInteraction">
    <Teleport v-if="headerTarget" :to="headerTarget"><NButton size="small" text data-v2-navigation aria-label="独立页面" title="独立页面" @click="openPage"><Maximize2 :size="14" /><span class="v2-module-open-label">独立页面</span></NButton></Teleport>
    <div v-if="backRoute||!headerTarget" class="v2-module-toolbar" data-v2-navigation><NButton v-if="backRoute" size="small" quaternary @click="back"><ArrowLeft :size="14" />返回</NButton><span v-if="!headerTarget">{{scopeLabel}}</span><NButton v-if="!headerTarget" size="small" text @click="openPage"><Maximize2 :size="14" />{{initialUrl?'在原模块办理':'独立页面'}}</NButton></div>
    <div ref="filterTarget" class="v2-module-filters" data-v2-filter role="region" :aria-label="item.title+'筛选'" />
    <NAlert v-if="error" type="warning" :bordered="false" closable @close="error=''">{{error}}</NAlert>
    <NResult v-if="!permitted" status="403" title="没有该模块权限" />
    <NResult v-else-if="unsupported" status="info" title="当前楼栋尚未接入此业务" />
    <NoticeWorkspace v-else-if="moduleId==='notices'" :url="route.pathname+route.search" :active="true" :scope="localScope" :scopes="scopes" :selected-scopes="selectedScopes" :user="user" />
    <NoticeSopManager v-else-if="moduleId==='sops'" :initial-scope="localScope" :initial-type="''" :scopes="viewScopeOptions.filter(scope=>['110',...'ABCDEH'].includes(scope.value))" :types="modules.filter(module=>SOP_IDS.includes(module.id)).map(module=>({value:module.id,label:module.label}))" :can-delete="user.can_delete_business===true" />
    <HandoverReviewPanel v-else-if="moduleId==='handover'" :scopes="viewScopeOptions" :scope="localScope" in-dialog @switch-scope="switchScope" />
    <AccountSignature v-else-if="pageName==='signatures'&&route.searchParams.get('self')==='1'" />
    <component v-else-if="currentPage" :is="currentPage" :key="pageKey" v-bind="pageProps" :embedded="['tool_management','daily_inspection','eop_scenarios','learning'].includes(pageName) || undefined" @switch-scope="switchScope" @status="status" @close="back" @select-tab="changeTab" @changed="changed" />
    <NButton v-else-if="moduleId==='inventory_stocktake'" @click="openPage">打开盘点与核盘</NButton>
    <NEmpty v-else description="当前页面不可用，可使用独立页面查看" />
  </section>
</template>
<script setup lang="ts">
import { provideUsage } from '../usageNavigation';
import { usageRoute } from '../usageRoutes';

import { computed,inject,nextTick,provide,ref,watch,type ComputedRef } from 'vue';
import { NAlert,NButton,NEmpty,NResult } from 'naive-ui';
import { ArrowLeft,Maximize2 } from 'lucide-vue-next';
import { asyncResourceComponent as lazy } from '../asyncResourceComponent';
import type { Dict } from './client';
import type { Widget } from './dashboard/layout';
import { modules,userNavigationModules,NOTICE_IDS,SOP_IDS,moduleForRoute } from './modules';
import { allowedSettingsFor } from '../api/modulePermissions';
import { navigate,requestEmbeddedChange } from './navigation';
import { embeddedContextKey } from './embeddedContext';
import { pageContext } from './pageLayout';
const props=defineProps<{item:Widget;user:Dict;scope:string;scopes:{value:string;label:string}[];selectedScopes?:string[];fixedScope?:boolean;headerToolsId?:string;initialUrl?:string;recordOnly?:boolean}>();
const emit=defineEmits<{close:[]}>();
const headerTarget=ref<HTMLElement|null>(null);
watch(()=>props.headerToolsId,async id=>{await nextTick();headerTarget.value=id?document.getElementById(id):null;},{immediate:true});
const NoticeWorkspace=lazy(()=>import('./NoticeWorkspace.vue')),NoticeSopManager=lazy(()=>import('./NoticeSopManager.vue'));
const AccountSignature=lazy(()=>import('../components/AccountSignature.vue'));
const pages:Record<string,any>={event:lazy(()=>import('../components/EventManagementPage.vue')),repair_management:lazy(()=>import('./RepairWorkspace.vue')),water:lazy(()=>import('./WaterWorkspace.vue')),cabinet:lazy(()=>import('../components/CabinetPowerPage.vue')),cabinet_batch:lazy(()=>import('../components/CabinetPowerBatchPage.vue')),engineer_mop:lazy(()=>import('./MopWorkspace.vue')),critical_guard:lazy(()=>import('../components/CriticalGuardPage.vue')),drills:lazy(()=>import('../components/DrillManagementPage.vue')),daily:lazy(()=>import('../components/DailyTaskChecklistPage.vue')),learning:lazy(()=>import('../components/LearningPage.vue')),knowledge:lazy(()=>import('../components/KnowledgeBasePage.vue')),links:lazy(()=>import('../components/LinkDirectoryPage.vue')),signatures:lazy(()=>import('../components/SignatureManagementPage.vue')),plan_convergence:lazy(()=>import('../components/PlanConvergencePage.vue')),life_guide:lazy(()=>import('../components/LifeGuidePage.vue')),accounts:lazy(()=>import('../components/AdminTools.vue'))};
pages.signature=lazy(()=>import('../components/SignaturePage.vue'));pages.history=lazy(()=>import('../components/HistoryMemoryPage.vue'));
pages.work_handover=lazy(()=>import('../components/WorkHandoverPage.vue'));
pages.risk_inspection=lazy(()=>import('../components/InspectionWorkspace.vue'));
pages.tool_management=lazy(()=>import('../components/ToolSelfCheckPage.vue'));
pages.eop_scenarios=lazy(()=>import('../components/EopScenarioPage.vue'));
pages.daily_inspection=lazy(()=>import('../components/DailyInspectionPage.vue'));
pages.cold_source=lazy(()=>import('../components/ColdSourceMonitorPage.vue'));
pages.notice_timeline=lazy(()=>import('./NoticeTimeline.vue'));
pages.dingtalk_sync=lazy(()=>import('./DingtalkSyncPage.vue'));
pages.dingtalk_messages=lazy(()=>import('./DingMessages.vue'));
pages.documents=lazy(()=>import('../components/DocumentLibraryPage.vue'));
function initial(){const entry=userNavigationModules(props.user).find(module=>module.id===props.item.module);const url=new URL(entry?.path||'/',location.origin);if(props.item.module!=='inventory_stocktake')url.searchParams.set('scope',props.scope);if(props.item.module==='water')url.searchParams.set('water_view','records');if(props.initialUrl){const target=new URL(props.initialUrl,location.origin);const kind=moduleForRoute(target);if(target.origin===location.origin&&(kind===props.item.module||props.item.module==='notices'&&(NOTICE_IDS.includes(kind)||kind==='all'))&&(!target.searchParams.get('scope')||props.scopes.some(s=>s.value===target.searchParams.get('scope'))))return target;}return url;}
const route=ref(initial()),history=ref<URL[]>([]),filterTarget=ref<HTMLElement|null>(null),error=ref('');
let usageInteracted = false;
function markUsageInteraction(event: Event) { if (event.isTrusted) usageInteracted = true; }
const moduleId=computed(()=>{const id=moduleForRoute(route.value);return NOTICE_IDS.includes(id)||id==='all'?'notices':id;});
const HandoverReviewPanel=lazy(()=>import('./workbench/HandoverReviewPanel.vue'));
const hostSettings=inject<ComputedRef<{key:string}[]> | null>('workspace-visible-settings',null);
const allowedTabs=computed(()=>allowedSettingsFor(props.user).filter(key=>!hostSettings || hostSettings.value.some(tab=>tab.key===key)));
const permitted=computed(()=>{
  if (!userNavigationModules(props.user).some(entry=>entry.id===props.item.module)) return false;
  if (props.item.module==='accounts') return allowedTabs.value.includes(route.value.searchParams.get('tab')||'permissions');
  const target=moduleForRoute(route.value);
  if (props.item.module==='notices' && target!=='all') return props.user.modules?.includes(target)===true;
  return true;
});
const localScope=computed(()=>{const scope=route.value.searchParams.get('scope')||props.scope;return props.scopes.some(item=>item.value===scope)?scope:props.scope;});
const scopeLabel=computed(()=>props.scopes.find(scope=>scope.value===localScope.value)?.label||localScope.value);
const viewScopeOptions=computed(()=>props.fixedScope?props.scopes.filter(option=>option.value===localScope.value):props.scopes);
const adminMode=computed(()=>props.user.role==='admin'&&['drills','critical_guard'].includes(moduleId.value)&&(route.value.searchParams.get('mode')==='admin'||['ALL','CAMPUS'].includes(localScope.value)));
const unsupported=computed(()=>['drills','critical_guard','cabinet'].includes(moduleId.value)&&['H','110'].includes(localScope.value)&&!adminMode.value);
const pageName=computed(()=>route.value.pathname==='/cabinet-power/batches'?'cabinet_batch':route.value.pathname==='/signature'?'signature':route.value.pathname==='/admin/history-memory'?'history':moduleId.value);
const currentPage=computed(()=>pages[pageName.value]);
const pageKey=computed(()=>pageName.value+':'+(pageName.value==='learning'?route.value.search:localScope.value)+':'+(pageName.value==='cabinet_batch'?route.value.search:'')+':'+adminMode.value);
const backRoute=computed(()=>history.value.length>0);
function go(target:string|URL,options:{replace?:boolean;hard?:boolean;legacy?:boolean}={}){
  const next=new URL(target,route.value);if(next.origin!==location.origin||options.hard||options.legacy)return false;
  let id=moduleForRoute(next);if(NOTICE_IDS.includes(id)||id==='all')id='notices';
  if(id!==props.item.module)return false;
  const scope=next.searchParams.get('scope');if(scope&&!props.scopes.some(item=>item.value===scope)){error.value='没有该楼栋权限。';return true;}
  if(props.fixedScope&&scope&&scope!==localScope.value)return false;
  requestEmbeddedChange(props.item.id,()=>{if(!options.replace)history.value.push(route.value);route.value=next;error.value='';});return true;
}
function back(){const previous=history.value[history.value.length-1];if(previous)requestEmbeddedChange(props.item.id,()=>{history.value.pop();route.value=previous;});else emit('close');}
function switchScope(scope:string){const next=new URL(route.value);next.searchParams.set('scope',scope);go(next);}
function changeTab(tab:string){const next=new URL(route.value);next.searchParams.set('tab',tab);go(next,{replace:true});}
function openPage(){const target=new URL(route.value);if(props.selectedScopes?.length)target.searchParams.set('buildings',props.selectedScopes.join(','));navigate(pageName.value==='signatures'&&route.value.searchParams.get('self')==='1'?'/?view=my':target.pathname+target.search+target.hash);}
function followLink(event:MouseEvent){const link=(event.target as Element)?.closest?.('a[href]') as HTMLAnchorElement|null;if(!link||event.defaultPrevented||link.hasAttribute('download')||link.target==='_blank'||event.ctrlKey||event.metaKey||event.shiftKey||event.button!==0)return;if(go(link.href))event.preventDefault();}
function status(text:string){if(/失败|异常|超时|无法/.test(text))error.value=text;}
function changed(){if(props.item.module==='accounts')window.dispatchEvent(new Event('auth-account-changed'));}
provide(embeddedContextKey,{id:props.item.id,route,filterTarget,go,back});
provide('resource-recovery-target',()=>route.value.href);
provide(pageContext,{user:computed(()=>props.user),scopes:computed(()=>viewScopeOptions.value.map(item=>item.value)),scope:localScope,module:moduleId});
const pageProps=computed(()=>{
  const p=route.value.searchParams,admin=props.user.role==='admin';
  const common={scope:localScope.value,scopeOptions:viewScopeOptions.value,isAdmin:admin,checking:false,loggedIn:true,loginUrl:'/api/auth/login'};
  switch(pageName.value){
    case 'notice_timeline':return {...common,user:props.user};
    case 'dingtalk_messages':
    case 'dingtalk_sync':return {};
    case 'water':return {...common,initialView:p.get('water_view')==='overview'?'overview':'records'};
    case 'risk_inspection':return {...common,releaseId:p.get('id')||'',view:p.get('view')||''};
    case 'repair_management':return {...common,userId:props.user.open_id,canDelete:props.user.can_delete_business===true,focusRecordId:p.get('record_id')||'',focusFollowups:p.get('workspace_tab')==='followups',initialInProgress:p.get('state')==='in_progress',recordOnly:props.recordOnly&&p.has('record_id')};
    case 'learning':return {...common,scope:p.get('scope')||'',personId:p.get('person_id')||'',userId:props.user.open_id};
    case 'critical_guard':return {...common,scope:adminMode.value?'':localScope.value,user:props.user,adminMode:adminMode.value,focusTaskId:p.get('task_id')||''};
    case 'drills':return {...common,scope:adminMode.value?'':localScope.value,currentUser:props.user,adminMode:adminMode.value,printMode:false};
    case 'cabinet':return {...common,scope:['ALL','CAMPUS'].includes(localScope.value)?'':localScope.value,userId:props.user.open_id,readOnly:false,canDelete:props.user.can_delete_business===true};
    case 'cabinet_batch':return {...common,userId:props.user.open_id};
    case 'accounts':return {open:true,systemAdmin:admin,allowedTabs:allowedTabs.value,initialTab:p.get('tab')||'permissions',scopeOptions:props.scopes,focusPermissionRequestId:p.get('request_id')||''};
    case 'event':return {...common,refreshNonce:0,focusRecordId:p.get('event_id')||'',recordOnly:props.recordOnly&&p.has('event_id')};
    case 'daily':return {...common,printMode:false};
    case 'daily_inspection':return {initialScope:localScope.value};
    case 'tool_management':return {...common,readOnly:!!props.user.impersonation,toolView:p.get('tool_view')||'',toolSession:p.get('tool_session')||'',toolAsset:p.get('tool_asset')||'',toolOrder:p.get('tool_order')||''};
    default:return common;
  }
});
watch(()=>props.item.module,()=>{route.value=initial();history.value=[];error.value='';});
watch(()=>JSON.stringify([props.scope,props.selectedScopes]),()=>{
  const next=new URL(route.value);next.searchParams.set('scope',props.scope);
  for(const key of ['record_id','active_item_id','batch_id','notice_key','notice_action','records_page','pending_page','ongoing_page'])next.searchParams.delete(key);
  route.value=next;history.value=[];error.value='';
});

provideUsage('web_v2', () => {
  if (!permitted.value || unsupported.value) return '';
  if (pageName.value === 'signatures' && route.value.searchParams.get('self') === '1') return 'signatures/self';
  return usageRoute(route.value.pathname, route.value.searchParams);
}, () => Boolean(props.initialUrl) || usageInteracted);
</script>
