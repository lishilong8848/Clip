<template>
  <NConfigProvider :theme="nightMode && !printMode && !printing ? darkTheme : null" :theme-overrides="nightMode && !printMode && !printing ? nightTheme : theme" :locale="zhCN" :date-locale="dateZhCN">
    <NMessageProvider placement="bottom-right" :duration="0" closable><NDialogProvider>
      <AsyncPageState v-if="checking" startup />
      <div v-else :key="impersonationSession" class="v2-shell" :class="{ 'has-topnav':desktopNavigation&&loggedIn&&!publicLink&&user.role!=='guest', 'is-mobile-workspace':!desktopNavigation&&loggedIn&&!publicLink&&user.role!=='guest', 'is-inspection-immersive':immersiveInspection, 'has-impersonation':!!user.impersonation, 'is-print': printMode, 'is-public': publicLink, 'is-inspection-visit':inspectionVisit, 'is-guest': user.role === 'guest', 'is-auth':!loggedIn&&!publicLink }" @dragstart.capture="preventSignatureDrag">
        <div v-if="loggedIn && !printMode && activeModule !== 'life_guide' && route.pathname !== '/workbench-lite'" class="v2-watermark" aria-hidden="true"><span v-for="n in 24" :key="n">内部资料 · {{ user.name }} · {{ watermarkDay }}</span></div>
        <header v-if="!printMode && !impersonationBlocked && !immersiveInspection && (!loggedIn || publicLink)" class="v2-header">
          <a :href="workspaceUrl(user.role === 'guest' ? '/cabinet-power' : '/')" class="v2-brand">
            <img :src="vnetLogo" alt="世纪互联 VNET" /><span>南通灯塔运维平台<small>园区运维协作工作台</small></span>
          </a>
          <div class="v2-header-actions">
            <NavThemePicker v-if="!publicLink" :user-id="String(user.open_id||'')" />
            <NButton v-if="loggedIn || !checking && !authError && !publicLink" data-v2-navigation size="small" secondary :disabled="versionBusy" :title="versionBusy?'正在提交，请等待结果':undefined" :style="!loggedIn ? {minHeight:'44px'} : undefined" @click="requestVersion(switchLegacy)">切换旧版</NButton>
            <NDropdown v-if="loggedIn && user.role !== 'guest'" trigger="click" placement="bottom-end" :options="accountOptions" :node-props="accountNodeProps" @select="selectAccountAction">
              <NButton data-v2-navigation quaternary class="v2-person" :aria-label="'账户菜单：'+user.name" title="账户菜单" :disabled="logoutBusy"><UserRound :size="17" /><span>{{ user.name }}</span><ChevronDown :size="14" /></NButton>
            </NDropdown>
            <NButton v-else-if="loggedIn" quaternary aria-label="退出登录" @click="logout"><LogOut :size="17" /></NButton>
          </div>
        </header>
        <ImpersonationBanner v-if="user.impersonation" :info="user.impersonation" @expired="impersonationExpired=$event" @leaving="impersonationLeaving=true" />
        <TopNavigation v-if="desktopNavigation && !impersonationBlocked && loggedIn && !publicLink && !printMode && user.role !== 'guest'" :groups="menuGroups" :selected="selectedMenu" @select="selectMenu" @open="checkNavigationAccess">
          <template #account>
            <NPopover :show="appsOpen" trigger="click" placement="bottom-end" raw
              :show-arrow="false" :animated="false" @update:show="showApps">
              <template #trigger>
                <button ref="appsTrigger" type="button" class="topnav-apps" aria-label="全部应用" title="全部应用"
                  aria-haspopup="dialog" :aria-expanded="appsOpen" :aria-controls="appsOpen?'topnav-all-apps':undefined"
                  @keydown.down.prevent="showApps(true)">
                  <Grid2X2 :size="16" aria-hidden="true"/><span>全部应用</span>
                </button>
              </template>
              <section id="topnav-all-apps" ref="appsPanel" class="topnav-all-apps" role="dialog" aria-label="全部应用"
                @keydown.esc.stop.prevent="closeApps">
                <FeatureDirectory :groups="menuGroups" @select="selectApp" />
              </section>
            </NPopover>
            <WorkbenchWeather v-if="workbenchActive&&!user.impersonation" :identity="identityKey" />
            <div v-if="workbenchActive" ref="workbenchTools" class="workbench-nav-tools" />
            <NDropdown trigger="click" placement="bottom-end" :show="accountMenuOpen" :options="accountOptions" :node-props="accountNodeProps" @update:show="accountMenuOpen=$event" @select="selectAccountAction">
              <NButton data-v2-navigation quaternary class="topnav-account" :aria-label="'账户菜单：'+user.name" :disabled="logoutBusy"><UserRound :size="22" /><span class="topnav-username">{{ user.name }}</span><ChevronDown aria-hidden="true" :size="14" /></NButton>
            </NDropdown>
            <NavThemePicker :user-id="String(user.open_id||'')" />
          </template>
        </TopNavigation>
        <nav v-if="!desktopNavigation && workbenchActive && !impersonationBlocked && loggedIn && !publicLink && !printMode && user.role!=='guest'"
          class="mobile-workbench-nav" aria-label="工作台导航">
          <WorkbenchWeather v-if="!user.impersonation" :identity="identityKey" />
          <div ref="workbenchTools" class="workbench-nav-tools" />
          <NavThemePicker :user-id="String(user.open_id||'')" />
        </nav>
        <main v-if="!impersonationBlocked" class="v2-main">
          <nav v-if="breadcrumb && !impersonationBlocked && !checking && !denied && !printMode && !publicLink && !immersiveInspection && user.role!=='guest'" class="v2-breadcrumb" aria-label="当前位置">
            <button type="button" @click="navigate('/')" aria-label="返回个人工作台"><House :size="15" aria-hidden="true" /></button>
            <span>{{ breadcrumb.group }}</span><ChevronRight :size="13" aria-hidden="true" /><strong>{{ breadcrumb.page }}</strong>
          </nav>
          <NButton v-if="loggedIn && workbenchReturn" text type="primary" class="v2-workbench-return" data-v2-navigation
            style="min-height:44px" @click="navigate(workbenchReturn)"><ArrowLeft :size="16" />返回工作台</NButton>
          <NAlert v-if="authError" type="error" :bordered="false" class="v2-alert">{{ authError }} <NButton text type="primary" @click="loadAuth">重新读取</NButton></NAlert>
          <NAlert v-if="operationError" type="error" :bordered="false" closable role="alert" class="v2-alert" @close="operationError=''">{{ operationError }}</NAlert>
          <NResult v-if="denied" status="403" title="没有该功能权限" description="如果管理员刚完成授权，可重新核验当前账号的权限。"><template #footer><NSpace justify="center"><NButton type="primary" :loading="checkingAuth" @click="loadAuth">重新核验权限</NButton><NButton @click="navigate('/?view=permission')">申请权限</NButton></NSpace></template></NResult>
          <NResult v-else-if="loggedIn && unsupportedScope" status="info" :title="scopeLabel + '尚未接入此业务'" description="原业务目前仅支持 A–E 楼，未使用其他楼栋的数据代替。"><template #footer><NButton v-if="user.role === 'admin' && ['drills','critical_guard'].includes(activeModule)" type="primary" @click="navigate(route.pathname+'?mode=admin')"><Settings :size="16" />管理员入口</NButton></template></NResult>
          <AccessRequest v-else-if="loggedIn && permissionPage" :key="String(user.open_id)" :user="user" @back="navigate(basicAccess ? '/' : '/?view=my')" @changed="loadAuth" />
          <ShiftCalendar v-else-if="basicAccess && workbenchActive && !passwordPage" :key="identityKey" @request="navigate('/?view=permission')" />
          <AuthPanels v-else-if="showAuthPanel"
            :checking="false" :logged-in="loggedIn" :user="user" :login-url="loginUrl" :busy="permissionBusy" :request="permission" :requestable-scopes="requestableScopes" :password-settings="passwordPage" :show-back="loggedIn" :title="permissionPage?'申请楼栋权限':''" @back="navigate('/?view=my')" @update-request="Object.assign(permission, $event)" @submit="submitPermission" @confirm="submitPermission" />
          <template v-else>
            <header v-if="user.role==='guest' && !publicLink" class="guest-session">
              <span class="v2-brand"><img :src="vnetLogo" alt="世纪互联 VNET"><span>南通灯塔运维平台</span></span>
              <NButton data-v2-navigation quaternary :disabled="logoutBusy" @click="selectAccountAction('logout')">
                <UserRound :size="16" aria-hidden="true"/>{{ user.name||'访客' }} · 退出
              </NButton>
            </header>
            <nav v-if="showDutyTabs" class="v2-duty-tabs" aria-label="值班常用业务">
              <NButton v-for="tab in dutyTabs" :key="tab.id" :data-nav-entry="tab.id" :type="dutyActive === tab.id ? 'primary' : 'default'" :secondary="dutyActive !== tab.id" @click="navigate(tab.url)"><component :is="tab.icon" :size="18" />{{ tab.label }}</NButton>
            </nav>
            <nav v-if="activeLibrary && libraryModules.length>1" class="v2-library-switch" aria-label="知识库与文件">
              <NButton v-for="entry in libraryModules" :key="entry.id" secondary
                :type="entry.id===activeModule?'primary':'default'" :aria-current="entry.id===activeModule?'page':undefined"
                data-v2-navigation :data-nav-entry="entry.id" @click="selectMenu(entry.id)">{{ entry.label }}</NButton>
            </nav>
            <KeepAlive :key="identityKey">
              <WorkbenchHome v-if="workbenchActive" @vue:mounted="enableAssistant" :user="user" :scopes="scopes" :scope="currentScope"
                :explicit-scope="route.searchParams.has('scope')" :toolbar="workbenchTools" @open="openWorkspaceModule($event,true)" />
            </KeepAlive>
            <template v-if="workbenchActive" />
            <HomePage v-else-if="homeViews.includes(view) && route.pathname === '/' && !route.searchParams.get('mode')" :key="view==='functions'?impersonationSession:identityKey" :user="user" :scopes="scopes" :scope="currentScope" :view="view" :menu-groups="menuGroups" :initial-kind="route.searchParams.get('kind')||undefined" @select-menu="selectMenu" />
            <AccountHome v-else-if="view==='my' && route.pathname==='/'" :user="user" :scopes="scopes" :level="levelLabel" :category="categoryLabel"
              :groups="menuGroups" :mobile="!desktopNavigation" :settings="!!visibleSettings.length" @open="navigate" @settings="selectAccountAction('settings')">
              <template #tools>
                <template v-if="!desktopNavigation">
                  <NavThemePicker :user-id="String(user.open_id||'')" />
                  <NDropdown trigger="click" placement="bottom-end" :options="accountOptions" :node-props="accountNodeProps" @select="selectAccountAction">
                    <NButton quaternary circle :aria-label="'账户菜单：'+user.name"><Ellipsis :size="18"/></NButton>
                  </NDropdown>
                </template>
              </template>
              <AccountCertificate v-if="!user.impersonation && user.role==='admin' && ['L0','L1'].includes(user.level)" :key="identityKey"/>
              <AccountSignature v-if="!user.impersonation && granted.includes('signatures')" :key="identityKey"/>
            </AccountHome>
            <section v-else-if="view === 'assistant' && route.pathname === '/'" ref="assistantPageHost" class="ld-page-host" aria-label="灯塔助手工作区"><p v-if="user.impersonation">代操作期间无法使用个人助手。</p></section>
            <NoticeSopManager v-else-if="activeModule==='sops'" :key="identityKey" :initial-scope="currentScope" :initial-type="route.searchParams.get('work_type')||''" :scopes="scopes.filter(s=>['110',...'ABCDEH'].includes(s.value))" :types="modules.filter(m=>SOP_IDS.includes(m.id)).map(m=>({value:m.id,label:m.label}))" :can-delete="user.can_delete_business===true" />
            <WorkOrderWorkspace v-else-if="route.pathname.startsWith('/polling-work-order')" :key="route.pathname+route.search" :url="route.pathname + route.search + route.hash" />
            <template v-else-if="route.pathname === '/workbench-lite'" />
            <component v-else-if="activeComponent" :is="activeComponent" :key="componentKey" @vue:mounted="enableAssistant" v-bind="{...componentProps,...(componentName==='daily_inspection'?{immersive:immersiveInspection}:{})}" :embedded="['tool_management','daily_inspection','eop_scenarios'].includes(componentName) || undefined" @switch-scope="changeScope" @status="onStatus" @close="inspectionVisit?navigate('/'):activeModule==='accounts'?navigate('/?view=my'):['daily_inspection','eop_scenarios'].includes(activeModule)?navigate('/?view=functions'):navigateBack()" @select-tab="selectAdminTab" @changed="loadAuth" />
            <NResult v-else status="404" title="没有找到此页面" description="请从功能导航选择要使用的模块。" />
            <NoticeWorkspace v-if="noticeView" v-show="noticeActive" :key="noticeView.identity" :url="noticeView.url" :active="noticeActive" :scope="currentScope" :scopes="scopes" :user="user" @list-settled="enableAssistant" />
          </template>
        </main>
        <HandoverReviewDialog v-if="handoverOpen && loggedIn && canReviewHandover(user) && !impersonationBlocked && !denied && view==='home' && route.pathname==='/'"
          :scopes="scopes" :scope="currentScope" @close="handoverOpen=false" />
        <MobileNavigation v-if="!desktopNavigation && !immersiveInspection && !impersonationBlocked && loggedIn && !publicLink && !printMode && user.role !== 'guest'" :tabs="mobileTabs" :active="mobileActive" @select="selectMobileTab" @direction="animateMobilePage" />
        <LighthouseAssistant v-if="assistantLoadIdentity===identityKey && loggedIn && granted.includes('assistant') && !user.impersonation && user.role !== 'guest' && !printMode && !publicLink" ref="assistantInstance" :key="String(user.open_id)" :user-id="String(user.open_id)" :user-name="String(user.name || '')" />
        <NModal v-if="!impersonationBlocked" v-model:show="confirmVersion" preset="dialog" title="切换后需要重新填写" content="当前填写内容尚未提交，切换版本不会保留密码或身份信息。" positive-text="放弃填写并切换" negative-text="继续填写" @positive-click="finishVersion" />
        <NModal v-model:show="accountConfirm" preset="dialog" :title="accountAction==='switch'?'切换账号':'退出登录'" :content="accountAction==='switch'?'将退出当前账号并返回登录页，已保存的资料会保留。':'确定退出当前账号？已保存的资料会保留。'" positive-text="继续" negative-text="取消" @positive-click="confirmAccountAction" />
      </div>
    </NDialogProvider></NMessageProvider>
  </NConfigProvider>
</template>
<script setup lang="ts">
import { setUsageAccess } from '../usageEvents';
import { provideUsage } from '../usageNavigation';
import { usageRoute } from '../usageRoutes';

import { computed, defineAsyncComponent, h, nextTick, onBeforeUnmount, onMounted, provide, reactive, ref, watch } from 'vue';
import { NAlert, NAvatar, NButton, NConfigProvider, NDialogProvider, NDropdown, NEmpty, NMenu, NMessageProvider, NModal, NPopover, NResult, NSelect, NSpace, NTag, darkTheme, dateZhCN, zhCN } from 'naive-ui';
import { Activity, ArrowLeft, Building2, ChevronDown, ChevronRight, ClipboardList, Droplets, Grid2X2, House, KeyRound, LogOut, Menu, MessageCircle, Settings, ShieldCheck, UserRound, Ellipsis } from 'lucide-vue-next';
import { AUTH_EXPIRED_EVENT, ApiError, requestJson, setReadCacheIdentity, setImpersonationContext, invalidateReadCache, waitWithSignal, type Dict } from './client';
import { NOTICE_LIST_TIMEOUT_MS, noticeListFilters, noticeListInitialQuery, noticeListPath } from './noticeListQuery';
import { ACCOUNT_GRANTS_CHANGED, allowedSettingsFor, canReadStocktake, setModulePermissions } from '../api/modulePermissions';
import { modules, moduleIcons, modulePermission, navigationGrants, navigationModules, userNavigationModules, availableForUser, moduleForRoute, moduleUrl, NOTICE_IDS, SOP_IDS, beijingDate, canManageZhihangData, canReviewHandover, zhihangDataModule, usageStatisticsModule } from './modules';
import { mopBuildingOptions } from '../mopSelectionUtils';
import { personaFor } from './persona';
import { sidebarGroups, sidebarRole } from './sidebarSections';
import { logicalUrl, saveVersion, workspaceUrl, loginVersionUrl } from './version';
import { navigate, navigateBack, registerNavigationGuard, runNavigationAction, loadPageResource } from './navigation';
import { theme,nightTheme,nightMode,loadNightMode,loadPalette } from './theme';
import vnetLogo from '../assets/vnet-logo-transparent.png?inline';
import NavThemePicker from './NavThemePicker.vue';
import MobileNavigation from './MobileNavigation.vue';
import TopNavigation from './TopNavigation.vue';
import FeatureDirectory from './FeatureDirectory.vue';
import {useAuthVersionGuard} from './authVersionGuard';
import { pageContext } from './pageLayout';
import {defaultNoticeScope,moduleScope,scopeFamily,scopeOwner,readScopeMemory,saveScopeMemory} from './scopeMemory';
const {busy:versionBusy,confirming:confirmVersion,request:requestVersion,confirm:finishVersion}=useAuthVersionGuard();
function animateMobilePage(direction:number){
  if(!window.matchMedia('(max-width:760px)').matches||window.matchMedia('(prefers-reduced-motion: reduce)').matches)return;
  requestAnimationFrame(()=>document.querySelector('.v2-main')?.animate([{opacity:.25,transform:`translateX(${direction*30}px)`},{opacity:1,transform:'translateX(0)'}],{duration:250,easing:'ease-out'}));
}
import { LighthouseAssistant } from '../lighthouseEntry';
import ImpersonationBanner, { impersonationIdentity } from '../components/ImpersonationBanner.vue';
import AsyncPageState from '../components/AsyncPageState.vue';
import { asyncResourceComponent } from '../asyncResourceComponent';
import type { WorkspaceInitialAuth } from './main';
const props = defineProps<{initialAuth?: WorkspaceInitialAuth}>();
let initialAuth = props.initialAuth;
const pageLoaders=new WeakMap<object,()=>Promise<unknown>>();
const lazy = (load: () => Promise<any>, page = true) => {
  let pending:Promise<any>|undefined;
  const request=()=>pending??=load().finally(()=>{pending=undefined;});
  const component=page ? defineAsyncComponent({
    loader: () => loadPageResource(request),
    loadingComponent: AsyncPageState, errorComponent: AsyncPageState, delay: 100,
  }) : asyncResourceComponent(request);
  if(page)pageLoaders.set(component,request);
  return component;
};
const AccountHome=lazy(()=>import('./AccountHome.vue'));
const AccountSignature=lazy(()=>import('../components/AccountSignature.vue'),false);
const HomePage = lazy(() => import('./HomePage.vue'));
const WorkbenchHome = lazy(() => import('./workbench/WorkbenchHome.vue'));
// Keep the navigation bar at its normal height while the weather module loads.
const WorkbenchWeather = asyncResourceComponent(
  () => import('./workbench/WorkbenchWeather.vue'),
  () => h('span', { class: 'weather-placeholder', role: 'status', 'aria-label': '天气加载中' }, '天气…'),
);
const HandoverReviewDialog = lazy(() => import('./workbench/HandoverReviewDialog.vue'), false);
const WorkOrderWorkspace = lazy(() => import('./WorkOrderWorkspace.vue'));
const NoticeWorkspace = lazy(() => import('./NoticeWorkspace.vue'));
const NoticeSopManager = lazy(() => import('./NoticeSopManager.vue'));
const AuthPanels = lazy(() => import('../components/AuthPanels.vue'));
const ShiftCalendar = lazy(() => import('../components/ShiftCalendar.vue'));
const AccessRequest = lazy(() => import('./AccessRequest.vue'));
const AccountCertificate = lazy(() => import('./AccountCertificate.vue'));
const pages: Record<string, any> = {
  pre_shift: lazy(() => import('./dashboard/PreShiftCheck.vue')),
  event: lazy(() => import('../components/EventManagementPage.vue')),
  notice_timeline: lazy(() => import('./NoticeTimeline.vue')),
  engineer_mop: lazy(() => import('./MopWorkspace.vue')),
  work_handover: lazy(() => import('../components/WorkHandoverPage.vue')),
  handover: lazy(() => import('./workbench/HandoverReviewPanel.vue')),
  repair_management: lazy(() => import('./RepairWorkspace.vue')),
  repair_status: lazy(() => import('./RepairWorkspace.vue')),
  learning: lazy(() => import('../components/LearningPage.vue')),
  plan_convergence: lazy(() => import('../components/PlanConvergencePage.vue')),
  life_guide: lazy(() => import('../components/LifeGuidePage.vue')),
  links: lazy(() => import('../components/LinkDirectoryPage.vue')),
  knowledge: lazy(() => import('../components/KnowledgeBasePage.vue')),
  documents: lazy(() => import('../components/DocumentLibraryPage.vue')),
  inventory_stocktake: lazy(() => import('../components/InventoryStocktakePage.vue')),
  daily: lazy(() => import('../components/DailyTaskChecklistPage.vue')),
  daily_inspection: lazy(() => import('../components/DailyInspectionPage.vue')),
  cold_source: lazy(() => import('./ColdSourceDesk.vue')),
  water: lazy(() => import('./WaterWorkspace.vue')),
  critical_guard: lazy(() => import('../components/CriticalGuardPage.vue')),
  risk_inspection: lazy(() => import('../components/InspectionWorkspace.vue')),
  tool_management: lazy(() => import('../components/ToolSelfCheckPage.vue')),
  eop_scenarios: lazy(() => import('../components/EopScenarioPage.vue')),
  cabinet: lazy(() => import('../components/CabinetPowerPage.vue')),
  cabinet_batch: lazy(() => import('../components/CabinetPowerBatchPage.vue')),
  drills: lazy(() => import('../components/DrillManagementPage.vue')),
  signatures: lazy(() => import('../components/SignatureManagementPage.vue')),
  signature: lazy(() => import('../components/SignaturePage.vue')),
  accounts: lazy(() => import('../components/AdminTools.vue')),
  history: lazy(() => import('../components/HistoryMemoryPage.vue')),
  [zhihangDataModule.id]: lazy(() => import('./ZhihangDataPage.vue')),
  [usageStatisticsModule.id]: lazy(() => import('./UsageStatistics.vue')),
  dingtalk_sync: lazy(() => import('./DingtalkSyncPage.vue')),
  dingtalk_messages: lazy(() => import('./DingMessages.vue')),
};
const navigationQuery=window.matchMedia('(min-width:761px) and (hover:hover), (min-width:1025px)'),desktopNavigation=ref(navigationQuery.matches);
const phoneQuery=window.matchMedia('(max-width:760px), (hover:none) and (max-width:1024px) and (max-height:500px)'),phoneViewport=ref(phoneQuery.matches);
const phoneViewportChanged=()=>{phoneViewport.value=phoneQuery.matches;};
provide('workspace-mobile-navigation',computed(()=>!desktopNavigation.value));
function navigationViewportChanged(){desktopNavigation.value=navigationQuery.matches;accountMenuOpen.value=false;}
onMounted(()=>navigationQuery.addEventListener('change',navigationViewportChanged));
onBeforeUnmount(()=>navigationQuery.removeEventListener('change',navigationViewportChanged));
onMounted(()=>phoneQuery.addEventListener('change',phoneViewportChanged));
onBeforeUnmount(()=>phoneQuery.removeEventListener('change',phoneViewportChanged));
const route = ref(logicalUrl()), checking = ref(true), loggedIn = ref(false), user = ref<Dict>({}), scopes = ref<{value:string;label:string}[]>([]), authError = ref(''), loginUrl = ref('/api/auth/login');
const operationError=ref(''),logoutBusy=ref(false);
const impersonationExpired=ref(false),impersonationLeaving=ref(false);
const impersonationBlocked=computed(()=>impersonationExpired.value||impersonationLeaving.value);
const impersonationSession=computed(()=>JSON.stringify([user.value.open_id,impersonationIdentity(user.value)]));
watch(impersonationSession,()=>{impersonationExpired.value=false;impersonationLeaving.value=false;},{flush:'sync'});
watch(user,value=>setImpersonationContext(value.impersonation?.id||''),{immediate:true,flush:'sync'});

watch(()=>String(user.value.open_id||''),id=>{loadNightMode(id);loadPalette(id);},{immediate:true,flush:'sync'});
const printMedia=window.matchMedia('print'),printing=ref(printMedia.matches);
const syncPrinting=()=>{printing.value=printMedia.matches;};
onMounted(()=>printMedia.addEventListener('change',syncPrinting));
onBeforeUnmount(()=>printMedia.removeEventListener('change',syncPrinting));
const checkingAuth = ref(false);
let disposed = false, timer = 0;
let authRead:AbortController|undefined;
function cancelAuth(){authRead?.abort();authRead=undefined;checkingAuth.value=false;window.clearTimeout(timer);}
function refreshAuth(){cancelAuth();void loadAuth();}
let lastMenuRead = -Infinity;
function checkNavigationAccess() {
  // Opening adjacent menus is one interaction. Grant changes, 403s, focus
  // and explicit refreshes still bypass this menu-only window.
  const now = performance.now();
  if (!authError.value && now - lastMenuRead < 2000) return;
  lastMenuRead = now;
  void loadAuth();
}
function onAccountGrantsChanged(event:StorageEvent){if(event.key===ACCOUNT_GRANTS_CHANGED&&loggedIn.value)refreshAuth();}
const watermarkDay=beijingDate();
function preventSignatureDrag(event:DragEvent){const image=(event.target as Element)?.closest?.('img');if(image&&(image.src.includes('/api/signatures/')||image.alt.includes('签名')))event.preventDefault();}
const granted = computed<string[]>(() => navigationGrants(user.value));
const identityKey = computed(() => JSON.stringify([user.value.open_id, user.value.role, user.value.level, user.value.category,
  user.value.specialties, [...granted.value].sort(), scopes.value, impersonationIdentity(user.value),
  user.value.tool_management_full_access, user.value.can_manage_accounts, user.value.can_delete_business]));
const activeModule = computed(() => moduleForRoute(route.value));
const view = computed(() => activeModule.value === 'pre_shift' ? 'pre_shift' : route.value.searchParams.get('view') || 'home');
const workbenchActive = computed(() => route.value.pathname === '/' && view.value === 'home' && !route.value.searchParams.get('mode'));
const basicAccess = computed(() => loggedIn.value && user.value.enabled && user.value.role !== 'guest' && !user.value.impersonation && !scopes.value.length);
const homeViews = ['home', 'tasks', 'functions'];
const mobileActive = computed(() => route.value.pathname === '/' && (route.value.searchParams.get('account') === 'password' || ['my', 'permission'].includes(view.value)) ? 'my' : route.value.pathname === '/' && !route.value.searchParams.get('mode') && (homeViews.includes(view.value)||view.value==='assistant') ? view.value : 'functions');
const inspectionVisit = computed(() => !checking.value && !loggedIn.value && !authError.value && route.value.pathname === '/daily-inspection');
const publicLink = computed(() => inspectionVisit.value || route.value.pathname.startsWith('/polling-work-order') || route.value.pathname === '/signature' && ['record_id', 'request_id', 'temporary_id'].some(k => route.value.searchParams.has(k)));
const printMode = computed(() => route.value.pathname.endsWith('/print'));
const assignedRiskPage = computed(() => activeModule.value === 'risk_inspection' && user.value.risk_inspection_assigned === true);
const zhihangDataAllowed = computed(() => canManageZhihangData(user.value));
const usageStatisticsAllowed = computed(() => user.value.role === 'admin' && !user.value.impersonation);
const inspectionAvailable = computed(() => scopes.value.some(scope => ['ALL','D','E'].includes(scope.value)));
const denied = computed(() => {
  if (!loggedIn.value || publicLink.value) return false;
  if (basicAccess.value && workbenchActive.value) return false;
  // Stocktake card links use scope=focus/review. The stocktake session authorizes building.
  if (activeModule.value==='inventory_stocktake') return !canReadStocktake(granted.value);
  if (activeModule.value && activeModule.value !== 'accounts' &&
      !availableForUser(user.value,route.value.pathname==='/workbench-lite'?'notices':activeModule.value)) return true;
  if (activeModule.value === zhihangDataModule.id) return !zhihangDataAllowed.value;
  if (activeModule.value === usageStatisticsModule.id) return !usageStatisticsAllowed.value;
  if(activeModule.value==='accounts') return !visibleSettings.value.some(item=>item.key===(route.value.searchParams.get('tab')||'permissions'));
  if(activeModule.value==='daily_inspection' && !inspectionAvailable.value) return true;
  if(activeModule.value==='engineer_mop'){
    const requested=route.value.searchParams.get('scope');
    const buildings=mopBuildingOptions(scopes.value);
    return !granted.value.includes('engineer_mop')||!buildings.length
      ||!!requested&&!['ALL','CAMPUS'].includes(requested)&&!buildings.some(option=>option.value===requested);
  }
  const hasGrant = activeModule.value === 'all' ? NOTICE_IDS.some(id=>granted.value.includes(id)) : granted.value.includes(modulePermission(activeModule.value));
  return !!activeModule.value && !hasGrant || !(activeModule.value==='tool_management' && user.value.tool_management_full_access===true) && !assignedRiskPage.value && !!route.value.searchParams.get('scope') && !scopes.value.some(s=>s.value===route.value.searchParams.get('scope'));
});
const immersiveInspection=computed(()=>phoneViewport.value && !desktopNavigation.value && (inspectionVisit.value || loggedIn.value && !publicLink.value) && !checking.value && !denied.value && !printMode.value && !impersonationBlocked.value && user.value.role!=='guest' && activeModule.value==='daily_inspection');
watch(immersiveInspection,value=>document.documentElement.classList.toggle('inspection-mobile-active',value),{immediate:true});
onBeforeUnmount(()=>document.documentElement.classList.remove('inspection-mobile-active'));
const rememberedScopes=ref<Record<string,string>>({});
watch(()=>scopeOwner(user.value),()=>{rememberedScopes.value=readScopeMemory(user.value);},{immediate:true,flush:'sync'});
const authDefaultScope=ref('');
const noticeDefaultScope=computed(()=>defaultNoticeScope(scopes.value,authDefaultScope.value));
function scopeFor(module:string){return moduleScope(module,module==='engineer_mop'?mopBuildingOptions(scopes.value):scopes.value,rememberedScopes.value[scopeFamily(module)]||'',scopeFamily(module)==='notices'?noticeDefaultScope.value:authDefaultScope.value);}
const currentScope = computed(() => activeModule.value==='inventory_stocktake' ? '' : route.value.pathname === '/cabinet-power' && route.value.searchParams.get('view') === 'overview' && !route.value.searchParams.has('scope') ? '' : route.value.searchParams.get('scope') || scopeFor(activeModule.value));
const workbenchReturn = computed(() => {
  const scope = route.value.searchParams.get('workbench_return');
  if (scope === null) return '';
  return '/?'+new URLSearchParams({view:'home',...(scopes.value.some(option=>option.value===scope)?{scope}:{})});
});
provide(pageContext,{user:computed(()=>user.value),scopes:computed(()=>scopes.value.map(scope=>scope.value)),scope:currentScope,module:computed(()=>NOTICE_IDS.includes(activeModule.value)||activeModule.value==='all'?'notices':activeModule.value),changeScope});
provide('life-guide-owner',computed(()=>String(user.value.open_id || '')));
watch([route,identityKey],()=>{const value=route.value.searchParams.get('scope');if(scopeOwner(user.value)&&value&&scopes.value.some(s=>s.value===value)){rememberedScopes.value={...rememberedScopes.value,[scopeFamily(activeModule.value)]:value};saveScopeMemory(user.value,rememberedScopes.value);}},{flush:'sync'});
const noticeActive = computed(() => loggedIn.value && !checking.value && !denied.value && route.value.pathname === '/workbench-lite');
const assistantLoadIdentity=ref('');
// A phone already has a dedicated assistant tab. Avoid loading its full chat
// bundle and appearance data behind an invisible launcher on the home page.
function enableAssistant(){
  if (!desktopNavigation.value && workbenchActive.value) return;
  assistantLoadIdentity.value=identityKey.value;
}
watch([route,identityKey,loggedIn,checking,desktopNavigation],(_value,_previous,onCleanup)=>{
  if(!loggedIn.value||checking.value||!granted.value.includes('assistant')||assistantLoadIdentity.value===identityKey.value)return;
  if (!desktopNavigation.value && workbenchActive.value) return;
  const params=route.value.searchParams;
  const noticeList=noticeActive.value&&
    !['record_id','active_item_id','change_confirmation'].some(key=>params.has(key));
  if(view.value==='assistant'||['/life-guide','/engineer/mop'].includes(route.value.pathname)||
     (!noticeList&&!workbenchActive.value&&route.value.pathname==='/')){enableAssistant();return;}
  // Load the floating assistant after the requested page has mounted, with a bounded fallback.
  const timer=window.setTimeout(enableAssistant,noticeList?3000:1500);
  onCleanup(()=>window.clearTimeout(timer));
},{immediate:true});
const noticeView = ref<{identity:string;url:string}|null>(null);
// Keep the V2 workspace warm; permission/account changes discard its private state.
watch([route,identityKey,loggedIn,checking],()=>{
  if(noticeView.value?.identity!==identityKey.value || !loggedIn.value)noticeView.value=null;
  if(noticeActive.value)noticeView.value={identity:identityKey.value,url:route.value.pathname+route.value.search};
},{flush:'sync'});
watch(noticeView,(next,previous,onCleanup)=>{
  if(!next||previous?.identity===next.identity||document.hidden||impersonationBlocked.value)return;
  const params=route.value.searchParams;
  if(['record_id','active_item_id','change_confirmation'].some(key=>params.has(key)))return;
  const filters=noticeListFilters(params,user.value),scope=currentScope.value;
  if(!scopes.value.some(option=>option.value===scope))return;
  if(filters.workType==='event'){
    void import('../components/EventNoticeBoard.vue').catch(()=>{});
    return;
  }
  const query=noticeListInitialQuery(scope,params,user.value,scopes.value);
  if(!query)return;
  const controller=new AbortController();
  onCleanup(()=>controller.abort());
  const path=noticeListPath(query);
  const account=String(user.value.open_id);
  const initialRead=props.initialAuth?.takeNotice?.()?.then(value=>
    value?.path===path&&value.account===account&&!user.value.impersonation ? value.data : null);
  // The workspace joins this read while its own scripts load, through the session-scoped cache.
  void requestJson(path,{signal:controller.signal,timeoutMs:NOTICE_LIST_TIMEOUT_MS,initialRead}).catch(()=>{});
},{flush:'pre'});
const moduleAdminMode=computed(()=>user.value.role==='admin'&&['critical_guard','drills'].includes(activeModule.value)&&(route.value.searchParams.get('mode')==='admin'||['ALL','CAMPUS'].includes(currentScope.value)));
const unsupportedScope=computed(()=>!moduleAdminMode.value&&['critical_guard','drills','cabinet'].includes(activeModule.value)&&['H','110'].includes(currentScope.value));
const scopeLabel = computed(() => scopes.value.find(s => s.value === currentScope.value)?.label || currentScope.value);
const passwordPage = computed(() => loggedIn.value && route.value.searchParams.get('account') === 'password' && user.value.login_method === 'password');
const permissionPage = computed(() => view.value === 'permission');
const showAuthPanel = computed(() => !publicLink.value && (!loggedIn.value || passwordPage.value ||
  !scopes.value.length && !(basicAccess.value && (workbenchActive.value || view.value === 'my' && route.value.pathname === '/')) &&
  !['learning','knowledge','documents','eop_scenarios',zhihangDataModule.id,usageStatisticsModule.id].includes(activeModule.value) &&
  !assignedRiskPage.value));
const levelLabel = computed(() => ({ L0:'超级管理员',L1:'全楼管理员',L2:'工程师',L3:'楼栋主管',L4:'成员' }[String(user.value.level)] || '成员'));
const categoryLabel = computed(() => ({ manager:'经理',supervisor:'主管',engineer:'工程师',duty:'值班账号',operator:'值班员',shift_leader:'值班长' }[String(user.value.category)] || '工作空间'));
const settingsTabs = [{key:'permissions',label:'账号与权限'},{key:'status',label:'后台状态'},{key:'handover',label:'交接班链接配置'},{key:'mop',label:'MOP 配置'},{key:'feishu',label:'飞书智能体'},{key:'dingtalk',label:'钉钉推送'},{key:'alarm-scan',label:'告警扫码中转'},{key:'alarm-auto',label:'告警自动通报'},{key:'development',label:'开发问题与更新记录'},{key:'pressure',label:'高级诊断'}];
const diagnosticsAvailable = ref(true);
const visibleSettings = computed(() => {
  const allowed = allowedSettingsFor(user.value, diagnosticsAvailable.value);
  return settingsTabs.filter(item => allowed.includes(item.key));
});
provide('workspace-visible-settings', visibleSettings);
const permittedModules = computed(() => {
  const entries = userNavigationModules(user.value).filter(module =>
    module.id !== 'accounts' &&
    (module.id !== 'engineer_mop' || mopBuildingOptions(scopes.value).length>0) &&
    (module.id !== 'daily_inspection' || inspectionAvailable.value));
  if (granted.value.includes('event') && !entries.some(module => module.id === 'notices')) {
    entries.push({ id: 'notices', label: '通告办理', group: '运行管理', path: '/workbench-lite?work_type=event', icon: 'notice' });
  }
  if (zhihangDataAllowed.value) entries.push(zhihangDataModule);
  if (usageStatisticsAllowed.value) entries.push(usageStatisticsModule);
  return entries;
});
const isLibraryModule = (id:string) => id==='knowledge'||id==='documents';
const libraryModules = computed(() => permittedModules.value.filter(module=>isLibraryModule(module.id)));
const activeLibrary = computed(() => libraryModules.value.find(module=>module.id===activeModule.value));
const selectedMenu = computed(() => activeModule.value === 'accounts'
  ? 'settings:' + (route.value.searchParams.get('tab') || 'permissions')
  : route.value.pathname === '/workbench-lite' ? 'notices'
  : activeLibrary.value ? libraryModules.value[0].id : activeModule.value || view.value);
const menuModules = [
  ...navigationModules([...modules.map(module=>module.permission||module.id), 'sops']),
  zhihangDataModule, usageStatisticsModule,
];
const menuGroups = computed(() => {
  const allowed = new Set(permittedModules.value.map(module=>module.id));
  const settings = new Set(visibleSettings.value.map(tab=>tab.key));
  const libraryKey = libraryModules.value[0]?.id || 'knowledge';
  return sidebarGroups([
    ...menuModules.filter(module=>!isLibraryModule(module.id)||module.id===libraryKey)
      .map(module=>({key:module.id, disabled:!allowed.has(module.id),
        label:isLibraryModule(module.id)?'共享知识库与南通文件':module.id==='handover'?'交接班链接':module.label,
        icon:moduleIcons[module.icon as keyof typeof moduleIcons]})),
    ...settingsTabs.filter(tab=>diagnosticsAvailable.value||!['status','pressure'].includes(tab.key))
      .map(tab=>({key:'settings:'+tab.key,label:tab.label,disabled:!settings.has(tab.key)})),
  ], sidebarRole(user.value, scopes.value));
});
const breadcrumb=computed(()=>{
  if(!activeModule.value || route.value.pathname==='/' && homeViews.includes(view.value) && !route.value.searchParams.has('mode'))return null;
  for(const group of menuGroups.value){
    const entries=group.direct?[group.direct]:group.branches?.flatMap(branch=>branch.entries)||[];
    const entry=entries.find(item=>item.key===selectedMenu.value);
    if(entry && entry.label!==group.label)return {group:group.label,page:activeLibrary.value?.label||entry.label};
  }
  return null;
});
const accountConfirm=ref(false),accountAction=ref('logout'),accountMenuOpen=ref(false);
const pageTitle = computed(() => {
  if (inspectionVisit.value) return '当班巡检';
  if (publicLink.value) return route.value.pathname === '/signature' ? '签名办理' : '工单办理';
  if (!loggedIn.value) return checking.value ? '' : '登录';
  if (user.value.role === 'guest') return '机柜查询';
  if (permissionPage.value) return '申请权限';
  if (passwordPage.value) return '修改密码';
  if (printMode.value) return activeModule.value === 'drills' ? '演练打印' : '晨会打印';
  if (route.value.pathname === '/repair-status') return '维修跟进';
  if (breadcrumb.value) return breadcrumb.value.page;
  const module = [...permittedModules.value, zhihangDataModule].find(m => m.id === activeModule.value);
  if (module) return module.label;
  const homeLabels:Record<string,string> = {home:'个人工作台',tasks:'待办办理',functions:'全部应用',my:'个人信息'};
  return route.value.pathname === '/' ? homeLabels[view.value] : '';
});
watch(pageTitle, label => {document.title = label ? '灯塔 · '+label : '南通灯塔运维平台';}, {immediate:true});
const appsOpen=ref(false), appsTrigger=ref<HTMLButtonElement>(), appsPanel=ref<HTMLElement>();
const workbenchTools=ref<HTMLElement>();
async function showApps(open:boolean){
  appsOpen.value=open;
  if(!open)return;
  checkNavigationAccess();
  await nextTick();
  if(appsOpen.value)appsPanel.value?.querySelector<HTMLInputElement>('input')?.focus({preventScroll:true});
}
function closeApps(){
  appsOpen.value=false;
  appsTrigger.value?.focus({preventScroll:true});
}
function selectApp(key:string){
  closeApps();
  selectMenu(key);
}
watch([route,()=>user.value.open_id,impersonationSession,desktopNavigation],()=>{appsOpen.value=false;});

const accountOptions=computed(()=>[
 ...(desktopNavigation.value?[{key:'profile',label:'个人信息'}]:[]),
 {key:'legacy',label:'切换旧版',disabled:versionBusy.value},
 {type:'divider' as const,key:'divider'},
 {key:'switch',label:'切换账号'},
 {key:'logout',label:'退出登录'},
]);
function accountNodeProps(option:Dict){return {role:option.type==='divider'?'separator':'menuitem','aria-disabled':option.disabled?'true' as const:undefined};}
function selectAccountAction(key:string){
 accountMenuOpen.value=false;
 if(key==='legacy'){requestVersion(switchLegacy);return;}
 if(key==='profile')navigate('/?view=my');
 else if(key==='settings'&&visibleSettings.value.length)selectMenu('settings:'+(visibleSettings.value.find(tab=>tab.key==='status')||visibleSettings.value[0]).key);
 else if(key==='switch'||key==='logout'){accountAction.value=key;accountConfirm.value=true;}
}
function confirmAccountAction(){
 accountConfirm.value=false;
 const target=accountAction.value==='switch'?'/?login=password':'/';
 runNavigationAction(target,()=>void logout(target));
}
const mobileTabs = computed(() => [
  {value:'home',label:'首页',icon:House},{value:'tasks',label:'待办',icon:ClipboardList},{value:'functions',label:'功能',icon:Grid2X2},
  ...(!user.value.impersonation&&granted.value.includes('assistant')?[{value:'assistant',label:'助手',icon:MessageCircle}]:[]),{value:'my',label:'我的',icon:UserRound},
]);
function selectMobileTab(value:string){
 // Opening or tapping the directory again explicitly requests the latest grants.
 if(value==='functions')refreshAuth();
 const current=route.value;
 if(current.pathname==='/' && view.value===value && !current.searchParams.has('mode') && !current.searchParams.has('account'))return;
 const url=new URL('/',current);
 url.searchParams.set('view',value);
 const scope=current.searchParams.get('scope');
 if(scope && scopes.value.some(option=>option.value===scope))url.searchParams.set('scope',scope);
 navigate(url);
}
const dutyTabs = computed(() => [
  ...(NOTICE_IDS.some(id => granted.value.includes(id)) ? [{id:'notices',label:'通告处理',icon:ClipboardList,url:'/workbench-lite?work_type=all'}] : []),
  ...[{id:'water',label:'水耗处理',icon:Droplets},{id:'drills',label:'演练记录处理',icon:Activity},{id:'critical_guard',label:'重保管理',icon:ShieldCheck}].filter(tab => granted.value.includes(tab.id)).map(tab => ({...tab,url:moduleUrl(modules.find(m=>m.id===tab.id)!,scopeFor(tab.id))})),
]);
const dutyActive = computed(() => NOTICE_IDS.includes(activeModule.value) || activeModule.value === 'all' ? 'notices' : activeModule.value);
const showDutyTabs = computed(() => personaFor(user.value) === 'duty' && !publicLink.value && !printMode.value && ['notices','water','drills','critical_guard'].includes(dutyActive.value));
function selectMenu(key: string) {
 if(key.startsWith('settings:')){const tab=key.slice(9);if(visibleSettings.value.some(item=>item.key===tab))navigate('/admin/settings?tab='+tab);return;}
 if (key === 'home') { navigate('/'); return; }
 const module = permittedModules.value.find(m => m.id === key);
 if (module) navigate(moduleUrl(module, scopeFor(module.id)));
}
function openWorkspaceModule(target:string,fromHome=false){
 const url=logicalUrl(new URL(target,location.origin).href),module=moduleForRoute(url);
 if(module==='handover' && fromHome){
   if(canReviewHandover(user.value))handoverOpen.value=true;
   return;
 }
 const precise=['record_id','active_item_id','source_record_id','event_id','batch_id','paper_id','job_id','task_id','drill_id','notice_key','token','tool_session','tool_order','tool_view'].some(key=>url.searchParams.has(key));
 const homeScope=fromHome&&scopes.value.some(scope=>scope.value===url.searchParams.get('scope'));
 if(module && ![zhihangDataModule.id,usageStatisticsModule.id,'dingtalk_sync','inventory_stocktake'].includes(module) && !precise&&!homeScope)url.searchParams.set('scope',scopeFor(module));
 navigate(url);
}

function changeScope(scope: string) { const url = logicalUrl(); url.searchParams.set('scope', scope); if(['drills','critical_guard'].includes(activeModule.value))url.searchParams.delete('mode'); navigate(url); }
function selectAdminTab(tab: string) { navigate('/admin/settings?tab=' + encodeURIComponent(tab), {replace:true}); }
const assistantPageHost = ref<HTMLElement | null>(null);
const assistantInstance = ref<{ needsPageGuard: boolean; allowPageExit: (proceed: () => void) => boolean } | null>(null);
provide('lighthouse-page-host', assistantPageHost);
watch(() => assistantInstance.value?.needsPageGuard, (needed, _, onCleanup) => {
  if (!needed) return;
  onCleanup(registerNavigationGuard((target, proceed) => {
    const next = logicalUrl(target);
    if (next.origin === location.origin && next.pathname === '/' && next.searchParams.get('view') === 'assistant' && !next.searchParams.has('frontend')) return true;
    return assistantInstance.value?.allowPageExit(proceed) ?? true;
  }));
}, {flush:'sync'});
function switchLegacy() { navigate(loggedIn.value ? '/?frontend=legacy' : loginVersionUrl('legacy'), {hard:true,legacy:true}); }
let statusRevision=0;
async function onStatus(text: string) {
  const revision=++statusRevision;operationError.value='';
  if(!/失败|异常|超时|无法/.test(text))return;
  await nextTick();if(disposed||revision!==statusRevision)return;
  const inline=[...document.querySelectorAll('.v2-main [role="alert"]:not(.v2-alert)')].some(el=>el.getClientRects().length&&el.textContent?.includes(text));
  if(!inline)operationError.value=text;
}
const componentName = computed(() => route.value.pathname === '/document-library' ? 'documents' : route.value.pathname === '/repair-status' ? 'repair_status' : route.value.pathname === '/cabinet-power/batches' ? 'cabinet_batch' : route.value.pathname === '/signature' ? 'signature' : route.value.pathname === '/admin/history-memory' ? 'history' : activeModule.value);
const activeComponent = computed(() => pages[componentName.value]);
onMounted(()=>{
  if(location.protocol==='https:'||route.value.searchParams.has('login'))return;
  // Fetch the requested page's code while the session check is in flight.
  // HTTPS opens the authorized page after login so tunnel assets cannot compete with session validation.
  const page=workbenchActive.value?WorkbenchHome
    :route.value.pathname==='/'&&view.value==='my'?AccountHome
    :route.value.pathname==='/'&&homeViews.includes(view.value)&&!route.value.searchParams.has('mode')?HomePage
    :activeModule.value==='sops'?NoticeSopManager
    :route.value.pathname.startsWith('/polling-work-order')?WorkOrderWorkspace
    :activeModule.value==='all'||NOTICE_IDS.includes(activeModule.value)?NoticeWorkspace
    :activeComponent.value;
  if(page)void pageLoaders.get(page)?.().catch(()=>{});
});
watch(()=>route.value.pathname+':'+(componentName.value||view.value),()=>{
  // The workspace, not the document, owns PC scrolling. A new page starts at its header.
  void nextTick(()=>{document.querySelector('.v2-main')?.scrollTo({top:0,behavior:'instant'});window.scrollTo({top:0,behavior:'instant'});});
  if(window.matchMedia('(min-width:761px)').matches&&!window.matchMedia('(prefers-reduced-motion: reduce)').matches)
    requestAnimationFrame(()=>document.querySelector('.v2-main')?.animate([{opacity:.4},{opacity:1}],{duration:200,easing:'ease-out'}));
},{flush:'post'});
const componentKey = computed(() => identityKey.value + ':' + route.value.pathname + ':' + (activeModule.value==='handover'?'handover':['learning','work_handover'].includes(activeModule.value) ? route.value.search : currentScope.value) + (['drills','critical_guard'].includes(activeModule.value)?':'+moduleAdminMode.value:'') + (componentName.value === 'cabinet_batch' ? ':' + (route.value.searchParams.get('mode') || '') + ':' + (route.value.searchParams.get('batch_id') || '') : '') +
  (componentName.value === 'tool_management' ? ':' + ['tool_session','tool_asset','tool_order','tool_view'].map(key => route.value.searchParams.get(key)).join(':') : ''));
const componentProps = computed(() => {
  const p = route.value.searchParams, admin = user.value.role === 'admin';
  const common = { scope:currentScope.value, scopeOptions:scopes.value, isAdmin:admin, checking:false, loggedIn:loggedIn.value, loginUrl:loginUrl.value };
  switch(componentName.value) {
    case 'daily_inspection': return { visitor:inspectionVisit.value, initialScope:['D','E'].includes(p.get('scope')||'')?p.get('scope'):undefined };
    case 'pre_shift': return {user:user.value,fixedScope:p.get('scope')||undefined};
    case zhihangDataModule.id: return {};
    case usageStatisticsModule.id: return {};
    case 'dingtalk_messages':
    case 'dingtalk_sync': return {};
    case 'inventory_stocktake': return {impersonationId:user.value.impersonation?.id || ''};
    case 'work_handover': return {handoverId:p.get('id')||''};
    case 'handover': return {scopes:scopes.value,scope:currentScope.value};
    case 'risk_inspection': return {releaseId:p.get('id')||'',view:p.get('view')||''};
    case 'tool_management': return {scope:p.get('scope')||'',toolView:p.get('tool_view')||'',
      toolSession:p.get('tool_session')||'',toolAsset:p.get('tool_asset')||'',toolOrder:p.get('tool_order')||'',readOnly:!!user.value.impersonation};
    case 'event': return {...common, refreshNonce:0, focusRecordId:p.get('event_id')||''};
    case 'notice_timeline': return {...common, user:user.value};
    case 'water': return {...common, initialView:p.get('water_view')==='records'?'records':'overview'};
    case 'repair_status':
    case 'repair_management': return {...common, userId:String(user.value.open_id || ''), canDelete:user.value.can_delete_business === true, focusRecordId:p.get('record_id') || '', focusFollowups:p.get('workspace_tab')==='followups', initialInProgress:p.get('state')==='in_progress'};
    case 'learning': return {...common, scope:p.get('scope') || '', personId:p.get('person_id') || '', userId:String(user.value.open_id || '')};
    case 'critical_guard': return {...common, scope:moduleAdminMode.value||['ALL','CAMPUS'].includes(currentScope.value)?'':currentScope.value, user:user.value, adminMode:moduleAdminMode.value, focusTaskId:p.get('task_id')||''};
    case 'drills': return {...common, scope:moduleAdminMode.value||['ALL','CAMPUS'].includes(currentScope.value)?'':currentScope.value, currentUser:user.value, adminMode:moduleAdminMode.value, printMode:printMode.value};
    case 'cabinet': return {...common, scope:['ALL','CAMPUS'].includes(currentScope.value)?'':currentScope.value, userId:String(user.value.open_id || ''), readOnly:user.value.role === 'guest', canDelete:user.value.can_delete_business === true};
    case 'cabinet_batch': return {...common, userId:String(user.value.open_id || '')};
    case 'signature': return {defaultScope:currentScope.value};
    case 'accounts': return {open:true, systemAdmin:admin, allowedTabs:visibleSettings.value.map(tab=>tab.key), initialTab:p.get('tab') || 'permissions', scopeOptions:scopes.value, focusPermissionRequestId:p.get('request_id')||''};
    case 'daily': return {...common, printMode:printMode.value};
    default:return common;
  }
});
async function loadAuth() {
  if (checkingAuth.value || disposed || logoutBusy.value) return;
  checkingAuth.value = true;
  const controller=new AbortController();authRead=controller;
  let recheckDelay=60000;
  const path='/api/auth/status?next='+encodeURIComponent(window.location.pathname+window.location.search);
  const read=()=>{
    const response=initialAuth?.path===path?initialAuth.response:undefined;
    initialAuth=undefined;
    return requestJson(path,{signal:controller.signal,cache:'no-store',timeoutMs:15000},{initialAuthResponse:response});
  };
  try {
    let data:Dict;
    try { data=await read(); }
    catch(error){
      if(!checking.value||controller.signal.aborted||!navigator.onLine||!(error instanceof ApiError)||
        !(error.offline||[502,503,504].includes(error.status)))throw error;
      await waitWithSignal(400,controller.signal);
      data=await read();
    }
    if (disposed || controller.signal.aborted || authRead!==controller) return;
    if(data.directory_pending)recheckDelay=3000;
    if (typeof data?.logged_in !== 'boolean') throw new Error('登录状态返回不完整，请重新核验。');
    loggedIn.value = data.logged_in;
    const nextUser = loggedIn.value ? data.user || {} : {};
    const nextScopes = loggedIn.value && Array.isArray(data.scope_options) ? data.scope_options : [];
    if (JSON.stringify(user.value) !== JSON.stringify(nextUser)) user.value = nextUser;
    if (JSON.stringify(scopes.value) !== JSON.stringify(nextScopes)) scopes.value = nextScopes;
    authDefaultScope.value = String(data.default_scope||''); loginUrl.value = data.login_url || '/api/auth/login';
    diagnosticsAvailable.value = data.backend_diagnostics_available !== false;
    setModulePermissions(granted.value); setReadCacheIdentity(identityKey.value); authError.value = data.directory_warning || '';
    if (loggedIn.value && !user.value.impersonation && user.value.role !== 'guest' && user.value.open_id) saveVersion(String(user.value.open_id), 'workspace');
    if (user.value.role === 'guest' && route.value.pathname !== '/cabinet-power' && !publicLink.value) navigate('/cabinet-power', {replace:true,bypassGuard:true});
  } catch (e:any) { if (!disposed && !controller.signal.aborted) authError.value = e.message || '登录状态读取失败'; }
  finally { if(authRead===controller){authRead=undefined;checking.value = false; checkingAuth.value = false; window.clearTimeout(timer); if (!disposed && loggedIn.value && !document.hidden) timer = window.setTimeout(loadAuth,recheckDelay);} }
}
async function logout(target: string | Event = '/') {
  if(logoutBusy.value)return;logoutBusy.value=true;operationError.value='';cancelAuth();
  try { await requestJson('/api/auth/logout',{method:'POST',body:'{}'}); invalidateReadCache(); setModulePermissions([]); loggedIn.value=false; user.value={}; scopes.value=[]; navigate(typeof target==='string'?target:'/',{replace:true,bypassGuard:true}); }
  catch(e){operationError.value=e instanceof Error?e.message:'退出失败，请重试。';}
  finally{logoutBusy.value=false;if(loggedIn.value&&!disposed&&!document.hidden)timer=window.setTimeout(loadAuth,60000);}
}
function expired(event: Event) { (event as CustomEvent).preventDefault?.(); cancelAuth();checking.value=false;loggedIn.value=false; user.value={}; scopes.value=[]; setModulePermissions([]); invalidateReadCache(); if(!publicLink.value)navigate('/?login=password&next=' + encodeURIComponent(window.location.pathname + window.location.search), {replace:true,bypassGuard:true}); }
function routeChanged() { statusRevision++; route.value = logicalUrl(); authError.value=''; operationError.value=''; }
function visibility() { if(document.hidden) window.clearTimeout(timer); else void loadAuth(); }
const permission = reactive({scopes:[] as string[],reason:'',code:'',requestId:'',message:'',status:'',rejectReason:'',approverOpenId:'',notificationStatus:'',notificationError:''}), permissionBusy=ref(false);
const requestableScopes = ['110','A','B','C','D','E','H','CAMPUS'].map(value => ({value,label:value === 'CAMPUS' ? '园区' : value === '110' ? '110站' : value+'楼'}));
async function submitPermission() { if(permissionBusy.value)return; permissionBusy.value=true; try{const data=await requestJson('/api/auth/permission-requests',{method:'POST',body:JSON.stringify({scopes:permission.scopes,reason:permission.reason,approver_open_id:permission.approverOpenId})}); Object.assign(permission,{requestId:data.request_id || data.request?.request_id || '',status:data.request?.status || 'pending',notificationStatus:data.request?.notification_status||'',notificationError:data.request?.notification_error||'',rejectReason:'',message:'申请已提交，等待管理员审批。'});}catch(e:any){permission.message=e.message;}finally{permissionBusy.value=false;} }
watch(()=>[permissionPage.value,loggedIn.value,user.value.open_id],async(_value,_old,onCleanup)=>{
  Object.assign(permission,{scopes:[],reason:'',requestId:'',status:'',approverOpenId:'',notificationStatus:'',notificationError:'',rejectReason:'',message:''});
  if(!loggedIn.value||(!permissionPage.value&&scopes.value.length))return;
  const abort=new AbortController();onCleanup(()=>abort.abort());
  try{const data=await requestJson('/api/auth/permission-requests/current',{signal:abort.signal,cache:'no-store'}),r=data.request;if(!abort.signal.aborted&&r?.request_id)Object.assign(permission,{requestId:r.request_id,scopes:r.requested_scopes||[],reason:r.reason||'',status:r.status,approverOpenId:r.approver_open_id||'',notificationStatus:r.notification_status||'',notificationError:r.notification_error||'',rejectReason:r.reject_reason||''});}
  catch{/* A temporary read failure must not block a new application. */}
});
const handoverOpen=ref(false);
watch([route,identityKey,loggedIn],()=>{handoverOpen.value=false;},{flush:'sync'});
onMounted(()=>{void loadAuth();window.addEventListener('focus',visibility);window.addEventListener('popstate',routeChanged);window.addEventListener('auth-account-changed',refreshAuth);window.addEventListener('storage',onAccountGrantsChanged);window.addEventListener('workspace-permissions-stale',refreshAuth);window.addEventListener(AUTH_EXPIRED_EVENT,expired);document.addEventListener('visibilitychange',visibility);});
onBeforeUnmount(()=>{disposed=true;cancelAuth();window.removeEventListener('focus',visibility);window.removeEventListener('popstate',routeChanged);window.removeEventListener('auth-account-changed',refreshAuth);window.removeEventListener('storage',onAccountGrantsChanged);window.removeEventListener('workspace-permissions-stale',refreshAuth);window.removeEventListener(AUTH_EXPIRED_EVENT,expired);document.removeEventListener('visibilitychange',visibility);});

watch(() => checking.value || !loggedIn.value ? 'public' : user.value.role === 'guest' ? 'guest' : 'member', setUsageAccess, {immediate:true,flush:'sync'});
provideUsage('web_v2', () => {
  if (checking.value || impersonationBlocked.value || denied.value || loggedIn.value && unsupportedScope.value) return '';
  if (loggedIn.value && permissionPage.value) return 'auth/permission';
  if (showAuthPanel.value) return 'auth_panel';
  if (handoverOpen.value && workbenchActive.value) return 'handover/main';
  return usageRoute(route.value.pathname, route.value.searchParams);
});
</script>
<style scoped>
.weather-placeholder {display:inline-flex;align-items:center;justify-content:center;height:32px;padding-inline:8px;font-size:13px;color:var(--cf-muted,#64748b);white-space:nowrap}
.topnav-all-apps {
  width:min(670px,calc(100vw - 24px));max-height:min(68dvh,530px);overflow:auto;overscroll-behavior:contain;
  padding:12px;border:1px solid var(--soft-edge);border-radius:12px;
  color:var(--v2-ink);background:var(--soft-face);box-shadow:0 10px 26px rgb(30 40 55 / .18);
}
.topnav-all-apps :deep(.v2-functions) {margin:0;padding:0;border:0;animation:none}
.topnav-all-apps :deep(.serenity-heading h1) {font-size:17px}
.topnav-all-apps :deep(.directory-results) {grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}
.topnav-all-apps :deep(.directory-section) {padding:9px;box-shadow:none;border:1px solid var(--soft-edge)}
.v2-shell.has-impersonation>.impersonation-banner{margin:0 10px}
.v2-my-signatures { margin-top: 28px; }
@media (max-width: 760px) { .v2-my-signatures { margin-top: 20px; } }
</style>
