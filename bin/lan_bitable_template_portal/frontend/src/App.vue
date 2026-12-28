<template>
  <AsyncPageState v-if="authChecking" startup />
  <main v-else :key="impersonationSession" class="app-shell" :class="{ 'has-impersonation': !!auth.user?.impersonation, 'signature-link-shell': signatureLinkMode, 'drill-print-shell': isDrillPrintPage, 'morning-print-shell': isMorningMeetingPrintPage }" @dragstart.capture="preventSignatureImageDrag">
    <ImpersonationBanner v-if="auth.user?.impersonation" :info="auth.user.impersonation" @expired="impersonationExpired=$event" @leaving="impersonationLeaving=true" />
    <div v-if="!isWorkbenchLitePage && !isDrillPrintPage && !isMorningMeetingPrintPage && !isLifeGuidePage" class="security-watermark" aria-hidden="true">
      <span v-for="index in 30" :key="index">{{ watermarkText }}</span>
    </div>
    <AppTopbar
      :class="{ 'learning-topbar': isLearningPage }"
      v-if="!impersonationBlocked && !isWorkbenchLitePage && !signatureLinkMode && !isDrillPrintPage && !isMorningMeetingPrintPage"
      :brand-logo-src="brandLogoSrc"
      :modules="userModules"
      :header-subtitle="headerSubtitle"
      :auth="auth"
      :version-available="!authChecking && !homeReadIssues['/api/auth/status']"
      :is-engineer-mop-page="isEngineerMopPage"
      :is-event-page="isEventPage"
      :visible-scope-options="normalizedVisibleScopeOptions"
      :current-scope="currentScope"
      :loading="loading"
      :refresh-menu-open="refreshMenuOpen"
      :event-refreshing="eventRefreshing"
      :refresh-cooldown="refreshCooldown"
      :event-refresh-title="refreshButtonTitle('event')"
      :is-admin="isAdmin"
      :can-manage-accounts="canManageAccounts"
      :home-mode="isScopeHomeDashboard"
      @switch-scope="switchScope"
      @update:refresh-menu-open="refreshMenuOpen = $event"
      @refresh-event="refreshEvent"
      @open-admin="navigate('/admin/settings')"
      @open-signatures="navigate('/signature-management')"
      @open-life-guide="navigate('/life-guide')"
      @open-password="navigate('/?account=password')"
      @logout="logout"
    />

    <AppStatusNotices
      v-if="!impersonationBlocked && !isWorkbenchLitePage && !isDrillPrintPage && !isMorningMeetingPrintPage && (!signatureLinkMode || pageStatusText)"
      :connection-notice="signatureLinkMode ? null : connectionNotice"
      :page-status-text="pageStatusText"
    />

    <div v-if="!impersonationBlocked" ref="pageContent" class="page-content">
    <section v-if="pageAccessDenied" class="module-denied" role="alert">
      <h2>没有该功能权限</h2>
      <p>当前账号未授予「{{ pageAccessDeniedLabel }}」功能，如需使用请在下方申请或联系管理员。</p>
      <div class="module-denied-actions">
        <button type="button" @click="navigate('/')">返回首页</button>
        <button type="button" class="primary" @click="openAdditionalPermissionRequest">申请权限</button>
      </div>
    </section>
    <UiTransition name="ui-page" :appear="false">
    <WorkbenchLitePage v-if="workbenchVisited && auth.loggedIn && !pageAccessDenied" v-show="isWorkbenchLitePage" :key="currentOverviewKey" :search="lastWorkbenchSearch" :active="isWorkbenchLitePage" />
    </UiTransition>
    <UiTransition name="ui-page" :css="!isDrillPrintPage && !isMorningMeetingPrintPage">
    <template v-if="!isWorkbenchLitePage && !pageAccessDenied">

    <NoticeHistory
      v-if="isNoticeHistoryPage && auth.loggedIn"
      :key="String(auth.user?.open_id || '') + ':' + routeParams.toString()"
      ref="rootNoticeHistory"
      :scope="routeParams.get('scope') || currentScope || 'ALL'"
      :work-type="routeParams.get('work_type') || 'all'"
      @close="closeNoticeHistoryPage"
      @changed="refreshHomeAfterWrite"
    />

    <HistoryMemoryPage
      v-else-if="isHistoryMemoryPage"
      :checking="authChecking"
      :logged-in="auth.loggedIn"
      :is-admin="isAdmin"
      :login-url="auth.loginUrl"
    />

    <SignaturePage
      v-else-if="isSignaturePage"
      :default-scope="currentScope"
    />

    <SignatureManagementPage
      v-else-if="isSignatureManagementPage"
      :checking="authChecking" :logged-in="auth.loggedIn" :login-url="auth.loginUrl" :is-admin="isAdmin"
    />

    <EngineerMopPage
      v-else-if="isEngineerMopPage"
      :checking="authChecking"
      :logged-in="auth.loggedIn"
      :login-url="auth.loginUrl"
      :scope-options="auth.scopeOptions"
    />

    <KeepAlive v-else-if="isRepairModulePage" :max="2">
      <RepairModulePage
        :key="routePath"
        :page="repairModuleComponent"
        :page-props="repairModuleProps"
      />
    </KeepAlive>

    <DailyInspectionPage v-else-if="inspectionVisit" key="inspection-visit" visitor
      :initial-scope="routeParams.get('scope') || undefined" @close="navigate('/')" />
    <ShiftCalendar
      v-else-if="showBasicCalendar"
      :key="auth.user.open_id" @request="openAdditionalPermissionRequest" />
    <AuthPanels
      v-else-if="isPasswordSettingsPage || showPermissionRequestPanel || authChecking || auth.directoryPending || !auth.loggedIn || (auth.loggedIn && !auth.scopeOptions.length && !isLearningPage && !isKnowledgeBasePage && !isDocumentLibraryPage && !isEopScenarioPage && !assignedRiskPage)"
      :checking="authChecking || auth.directoryPending"
      :logged-in="auth.loggedIn"
      :user="auth.user"
      :password-settings="isPasswordSettingsPage && auth.loggedIn && auth.user.login_method === 'password'"
      :login-url="auth.loginUrl"
      :busy="permissionBusy"
      :request="permissionRequest"
      :requestable-scopes="permissionPanelRequestableScopes"
      :title="permissionPanelTitle"
      :empty-text="permissionPanelEmptyText"
      :show-back="showPermissionRequestPanel && (auth.scopeOptions.length > 0 || basicAccess)"
      @update-request="updatePermissionRequest"
      @submit="submitPermissionRequest"
      @confirm="confirmPermissionRequest"
      @back="isPasswordSettingsPage ? navigate('/') : closePermissionRequestPanel()"
    />

    <AdminTools
      v-else-if="isAdminSettingsPage && canManageAccounts"
      :open="true"
      :system-admin="isAdmin"
      :allowed-tabs="allowedSettings"
      :initial-tab="adminInitialTab"
      :scope-options="requestableScopes"
      @close="navigate('/')"
      @select-tab="navigate('/admin/settings?tab=' + $event, { replace: true })"
    />
    <section v-else-if="isAdminSettingsPage" class="settings-denied">
      <h2>账号与权限</h2><p>当前账号没有人员管理权限。</p>
      <button type="button" @click="navigate('/')">返回首页</button>
    </section>

    <EventManagementPage
      v-else-if="isEventPage"
      :scope="currentScope"
      :scope-options="visibleScopeOptions"
      :refresh-nonce="eventRefreshNonce"
      :is-admin="isAdmin"
      @refreshing="eventRefreshing = $event"
      @status="syncText = $event"
      @switch-scope="enterEventManagement"
    />

    <LearningPage
      v-else-if="isLearningPage"
      :key="`${auth.user?.open_id || ''}:${routeParams.get('scope') || ''}:${routeParams.get('person_id') || ''}:${routeParams.get('view') || ''}`"
      :scope="routeParams.get('scope') || ''"
      :person-id="routeParams.get('person_id') || ''"
      :user-id="String(auth.user?.open_id || '')"
    />

    <PlanConvergencePage v-else-if="isPlanConvergencePage" />

    <LifeGuidePage v-else-if="isLifeGuidePage" />

    <LinkDirectoryPage v-else-if="isLinkDirectoryPage" />
    <EopScenarioPage v-else-if="isEopScenarioPage" @close="navigate('/?entry=special')" />
    <DailyInspectionPage v-else-if="routePath === '/daily-inspection'" :key="auth.user?.open_id"
      :initial-scope="['D','E'].includes(routeParams.get('scope') || '') ? routeParams.get('scope') || undefined : undefined" @close="navigate('/?entry=tools')" />
    <KnowledgeBasePage v-else-if="isKnowledgeBasePage" />
    <InventoryStocktakePage v-else-if="routePath === '/stocktake'" :key="overviewKey(auth.user, auth.scopeOptions) + impersonationIdentity(auth.user)"
      :impersonation-id="auth.user?.impersonation?.id || ''" />
    <DocumentLibraryPage v-else-if="isDocumentLibraryPage" />

    <DailyTaskChecklistPage
      v-else-if="isDailyTaskPage"
      :scope="currentScope"
      :scope-options="visibleScopeOptions"
      :print-mode="isMorningMeetingPrintPage"
      @status="syncText = $event"
      @switch-scope="enterDailyTasks"
    />

    <WaterManagementPage
      v-else-if="isWaterManagementPage"
      :scope="currentScope"
      :scope-options="visibleScopeOptions"
      @status="syncText = $event"
      @switch-scope="enterWaterManagement"
    />

    <CriticalGuardPage
      v-else-if="isCriticalGuardPage"
      :scope="criticalGuardScope"
      :scope-options="visibleScopeOptions"
      :is-admin="isAdmin"
      :user="auth.user"
      :admin-mode="routeParams.get('mode') === 'admin'"
      @status="syncText = $event"
      @switch-scope="enterCriticalGuard"
    />

    <CabinetPowerBatchPage
      v-else-if="isCabinetPowerBatchPage"
      :key="`cabinet-batch:${windowLocationSearch}`"
      :scope="routeParams.get('scope') || ''"
      :scope-options="visibleScopeOptions"
      :is-admin="isAdmin"
      :user-id="String(auth.user?.open_id || '')"
    />

    <CabinetPowerPage
      v-else-if="isCabinetPowerPage"
      :key="`cabinet:${routeParams.get('scope') || ''}`"
      :scope="routeParams.get('scope') || ''"
      :is-admin="isAdmin"
      :read-only="isGuest"
      :can-delete="auth.user?.can_delete_business === true"
      :user-id="String(auth.user?.open_id || '')"
    />

    <DrillManagementPage
      v-else-if="isDrillManagementPage"
      :key="`${routePath}:${drillScope}:${routeParams.get('mode') || ''}`"
      :scope="drillScope"
      :scope-options="visibleScopeOptions"
      :is-admin="isAdmin"
      :current-user="auth.user"
      :admin-mode="routeParams.get('mode') === 'admin'"
      :print-mode="isDrillPrintPage"
      @status="syncText = $event"
      @switch-scope="enterDrillManagement"
    />

    <PreShiftChecklistPage v-else-if="isPreShiftPage" :user="auth.user" />
    <RiskInspectionPage v-else-if="routePath === '/risk-inspections'"
      :key="[auth.user?.open_id, routeParams.get('scope'), routeParams.get('tool_session'), routeParams.get('tool_asset'), routeParams.get('tool_order'), routeParams.get('tool_view')].join(':')"
      :release-id="routeParams.get('id') || ''" :view="routeParams.get('view') || ''" :scope="routeParams.get('scope') || ''"
      :tool-view="routeParams.get('tool_view') || ''" :tool-session="routeParams.get('tool_session') || ''"
      :read-only="!!auth.user?.impersonation"
      :tool-asset="routeParams.get('tool_asset') || ''" :tool-order="routeParams.get('tool_order') || ''" />
    <WorkHandoverPage v-else-if="routePath === '/work-handover'" :key="String(auth.user?.open_id)+':'+(routeParams.get('id')||'')" :handover-id="routeParams.get('id') || ''" />

    <ScopeHome
      v-else
      :current-user="auth.user"
      :modules="userModules"
      :initial-mode="routeParams.get('entry') || ''"
      :scope-options="visibleScopeOptions"
      :overview="scopeOverview"
      :overview-loading="overviewLoading"
      :handover-links="handoverLinks"
      :can-request-more-scopes="additionalRequestableScopes.length > 0"
      @enter="enterScope"
      @prefetch="prefetchWorkbench"
      @event="enterEventManagement"
      @repair-management="enterRepairManagement"
      @water="enterWaterManagement"
      @critical-guard="enterCriticalGuard()"
      @risk-inspection="(scope?: string) => navigate('/risk-inspections' + (scope ? '?scope=' + encodeURIComponent(scope) : ''))"
      @tool-management="navigate('/risk-inspections?view=tool-self-check')"
      @eop-scenarios="navigate('/eop-scenarios')"
      @daily-inspection="navigate('/daily-inspection')"
      @inventory-stocktake="navigate('/stocktake')"
      @drill="enterDrillManagement()"
      @learning="navigate('/learning')"
      @knowledge="navigate('/knowledge-base')"
      @documents="navigate('/document-library')"
      @plan-convergence="navigate('/plan-convergence')"
      @pre-shift="navigate('/?entry=pre_shift')"
      @work-handover="navigate('/work-handover')"
      @cabinet-power="navigate('/cabinet-power')"
      @daily="enterDailyTasks"
      @request-permission="openAdditionalPermissionRequest"
      @dashboard-visible="scopeHomeDashboardVisible = $event"
    />

    </template>
    </UiTransition>
    </div>

    <button v-if="!impersonationBlocked && isScopeHomeDashboard && !isGuest && hasModule('links')" type="button" class="home-link-directory" @click="navigate('/link-directory')">
      <Library :size="18" aria-hidden="true" />多维表导航
    </button>

    <LighthouseAssistant
      v-if="auth.loggedIn && !auth.user?.impersonation && !pageAccessDenied && auth.user?.role !== 'guest' && hasModule('assistant')"
      :key="String(auth.user?.open_id || '')"
      :user-name="String(auth.user?.name || '')"
      :user-id="String(auth.user?.open_id || '')"
    />

  </main>
</template>

<script setup lang="ts">
import { setUsageAccess } from './usageEvents';
import { provideUsage } from './usageNavigation';
import { usageRoute } from './usageRoutes';

import { computed, defineAsyncComponent, onBeforeUnmount, onMounted, reactive, ref, watch } from "vue";
import { Library } from "lucide-vue-next";
import AppStatusNotices from "./components/AppStatusNotices.vue";
import AppTopbar from "./components/AppTopbar.vue";
import ImpersonationBanner, { impersonationIdentity } from './components/ImpersonationBanner.vue';
import { LighthouseAssistant } from './lighthouseEntry';
import AsyncPageState from "./components/AsyncPageState.vue";
import NoticeHistory from './components/NoticeHistory.vue';
import { AUTH_EXPIRED_EVENT, ApiError, requestJson, setReadCacheIdentity, setImpersonationContext, preferredLoginUrl, rememberLoginMethod, waitWithSignal } from "./api/client";
import { ACCOUNT_GRANTS_CHANGED, allowedSettingsFor, hasModuleGrant, setModulePermissions } from "./api/modulePermissions";
import { settingsPermissions, type AdminTabKey } from "./adminToolsUtils";
import { canReloadPage, navigate, navigateHard, registerNavigationGuard } from "./navigation";
import { loadResource } from './pageResources';
import { clearOverview, overviewKey, readOverview, saveOverview } from './homeOverviewCache';
import { usePageReadRefresh } from './api/usePageReadRefresh';
import type { LooseDict, ScopeOption } from "./types";
import RepairModulePage from './components/RepairModulePage.vue';

function asyncPage(loader: () => Promise<unknown>) {
  return defineAsyncComponent({
    loader: () => loadResource(loader, canReloadPage) as Promise<never>,
    loadingComponent: AsyncPageState,
    errorComponent: AsyncPageState,
    delay: 120,
  });
}

const AdminTools = asyncPage(() => import("./components/AdminTools.vue"));
const AuthPanels = asyncPage(() => import("./components/AuthPanels.vue"));
const ShiftCalendar = asyncPage(() => import("./components/ShiftCalendar.vue"));
const EngineerMopPage = asyncPage(() => import("./components/EngineerMopPage.vue"));
const EventManagementPage = asyncPage(() => import("./components/EventManagementPage.vue"));
const DailyTaskChecklistPage = asyncPage(() => import("./components/DailyTaskChecklistPage.vue"));
const DailyInspectionPage = asyncPage(() => import("./components/DailyInspectionPage.vue"));
const LearningPage = asyncPage(() => import("./components/LearningPage.vue"));
const PlanConvergencePage = asyncPage(() => import("./components/PlanConvergencePage.vue"));
const LifeGuidePage = asyncPage(() => import("./components/LifeGuidePage.vue"));
const LinkDirectoryPage = asyncPage(() => import("./components/LinkDirectoryPage.vue"));
const EopScenarioPage = asyncPage(() => import("./components/EopScenarioPage.vue"));
const KnowledgeBasePage = asyncPage(() => import("./components/KnowledgeBasePage.vue"));
const InventoryStocktakePage = asyncPage(() => import("./components/InventoryStocktakePage.vue"));
const DocumentLibraryPage = asyncPage(() => import("./components/DocumentLibraryPage.vue"));
const HistoryMemoryPage = asyncPage(() => import("./components/HistoryMemoryPage.vue"));
const RepairManagementPage = asyncPage(() => import("./components/RepairManagementPage.vue"));
const RepairStatusPage = asyncPage(() => import("./components/RepairStatusPage.vue"));
const SignaturePage = asyncPage(() => import("./components/SignaturePage.vue"));
const SignatureManagementPage = asyncPage(() => import("./components/SignatureManagementPage.vue"));
const ScopeHome = asyncPage(() => import("./components/ScopeHome.vue"));
const PreShiftChecklistPage = asyncPage(() => import("./components/PreShiftChecklistPage.vue"));
const WaterManagementPage = asyncPage(() => import("./components/WaterManagementPage.vue"));
const CriticalGuardPage = asyncPage(() => import("./components/CriticalGuardPage.vue"));
const DrillManagementPage = asyncPage(() => import("./components/DrillManagementPage.vue"));
const CabinetPowerPage = asyncPage(() => import("./components/CabinetPowerPage.vue"));
const CabinetPowerBatchPage = asyncPage(() => import("./components/CabinetPowerBatchPage.vue"));
const WorkbenchLitePage = asyncPage(() => import("./components/WorkbenchLitePage.vue"));
const WorkHandoverPage = asyncPage(() => import("./components/WorkHandoverPage.vue"));
const RiskInspectionPage = asyncPage(() => import("./components/InspectionWorkspace.vue"));

type Dict = LooseDict;

const brandLogoSrc = "/assets/vnet-logo.png";
const authKeepaliveMs = 60 * 1000;
const authKeepaliveRetryMs = 3 * 60 * 1000;
const manualRefreshCooldownMs = 30 * 1000;
const requestableScopes: ScopeOption[] = [
  { value: "110", label: "110站" },
  { value: "A", label: "A楼" },
  { value: "B", label: "B楼" },
  { value: "C", label: "C楼" },
  { value: "D", label: "D楼" },
  { value: "E", label: "E楼" },
  { value: "H", label: "H楼" },
  { value: "CAMPUS", label: "园区" },
];

const routePath = ref(normalizedPath());
const routeParams = ref(new URLSearchParams(window.location.search));
const windowLocationSearch = computed(() => routeParams.value.toString());
const pageContent = ref<HTMLElement | null>(null);
let pageAnimation: Animation | undefined;
// Same-component route changes need motion without remounting cached editors.
watch([routePath, windowLocationSearch], ([path, search], [previousPath, previousSearch]) => {
  const content = pageContent.value;
  const opacity = pageAnimation?.playState === 'running' && content ? getComputedStyle(content).opacity : '0.65';
  pageAnimation?.cancel();
  pageAnimation = undefined;
  if (path !== previousPath || search === previousSearch || !content || path.endsWith('/print')
      || window.matchMedia('(prefers-reduced-motion: reduce)').matches) return;
  pageAnimation = content.animate([{ opacity }, { opacity: '1' }], { duration: 180, easing: 'ease-out' });
}, { flush: 'post' });
const currentScope = ref(normalizeScopeValue(routeParams.value.get("scope") || ""));
const authChecking = ref(true);
const impersonationExpired=ref(false),impersonationLeaving=ref(false);
const impersonationBlocked=computed(()=>impersonationExpired.value||impersonationLeaving.value);
const loading = ref(false);
const adminInitialTab = computed(() => {
  const value = routeParams.value.get('tab');
  return value && Object.prototype.hasOwnProperty.call(settingsPermissions, value) ? value as AdminTabKey : 'permissions';
});
const showPermissionRequestPanel = ref(false);
const refreshMenuOpen = ref(false);
const eventRefreshing = ref(false);
const eventRefreshNonce = ref(0);
const workbenchOpening = ref(false);
const scopeHomeDashboardVisible = ref(true);
const syncText = ref("准备中");
const homeReadLabels: Record<string, string> = {
  '/api/auth/status': '登录状态',
  '/api/scope-overview': '首页概览',
  '/api/handover-links': '交接班链接',
  '/api/auth/permission-requests/current': '权限申请记录',
};
const homeReadIssues = ref<Record<string, string>>({});
const homeReadAbort = new AbortController();
const homeReadLatest = new Map<string, number>();
let homeReadSerial = 0, homeReadGeneration = 0;
const homeReadRetrying = ref(false);
const scopeOverview = ref<Record<string, Dict>>({});
const overviewLoading = ref(false);
let currentOverviewKey = '', overviewRequest = 0, handoverRequest = 0;
const handoverLinks = ref<Record<string, string>>({});
const refreshCooldown = reactive<Record<string, boolean>>({
  event: false,
});
const permissionBusy = ref(false);
const permissionRequest = reactive({
  scopes: [] as string[],
  reason: "",
  code: "",
  requestId: "",
  message: "",
  status: "",
  rejectReason: "",
  approverOpenId: "",
  notificationStatus: "",
  notificationError: "",
});
const auth = reactive({
  loggedIn: false,
  directoryPending: false,
  directoryWarning: '',
  user: {} as Dict,
  scopeOptions: [] as ScopeOption[],
  loginUrl: "/api/auth/login",
});
const impersonationSession=computed(()=>JSON.stringify([auth.user?.open_id,impersonationIdentity(auth.user||{})]));
watch(impersonationSession,()=>{impersonationExpired.value=false;impersonationLeaving.value=false;},{flush:'sync'});
watch(()=>auth.user,user=>setImpersonationContext(user?.impersonation?.id||''),{immediate:true,flush:'sync'});

let authKeepaliveTimer: number | null = null;
let authKeepaliveInFlight = false;
let authRedirectInProgress = false;
const workbenchPrefetchInFlight = new Map<string, Promise<void>>();
const workbenchPrefetchReadyUntil = new Map<string, number>();
let appDisposed = false;
const refreshCooldownTimers = new Map<string, number>();

const isHistoryMemoryPage = computed(() => routePath.value === "/admin/history-memory");
const isAdminSettingsPage = computed(() => routePath.value.replace(/\/$/, '') === '/admin/settings');
const isWorkbenchLitePage = computed(() => routePath.value === "/workbench-lite");
const isNoticeHistoryPage = computed(() => routePath.value === '/' && routeParams.value.get('view') === 'notice_history');
const rootNoticeHistory = ref<InstanceType<typeof NoticeHistory> | null>(null);
let unregisterHistoryGuard: (() => void) | undefined;
watch([isNoticeHistoryPage, () => auth.loggedIn], ([active, loggedIn]) => {
  unregisterHistoryGuard?.(); unregisterHistoryGuard = undefined;
  if (active && loggedIn) unregisterHistoryGuard = registerNavigationGuard((_target, proceed) => rootNoticeHistory.value?.guardNavigation(proceed) ?? true);
}, { immediate: true });
function closeNoticeHistoryPage(): void {
  if (!isNoticeHistoryPage.value || !auth.loggedIn) return;
  navigate('/workbench-lite?' + new URLSearchParams({ scope: routeParams.value.get('scope') || currentScope.value || 'ALL', work_type: routeParams.value.get('work_type') || 'all', frontend: 'legacy' }), { replace: true });
}
const workbenchVisited = ref(isWorkbenchLitePage.value);
const lastWorkbenchSearch = ref(windowLocationSearch.value);
watch([isWorkbenchLitePage, windowLocationSearch], ([active, search]) => {
  if (active) { workbenchVisited.value = true; lastWorkbenchSearch.value = search; }
});
const isEngineerMopPage = computed(() => routePath.value === "/engineer/mop");
const isRepairManagementPage = computed(() => routePath.value === "/repair-management");
const isRepairStatusPage = computed(() => routePath.value === "/repair-status");
const isRepairModulePage = computed(() => isRepairManagementPage.value || isRepairStatusPage.value);
const repairModuleComponent = computed(() => (
  isRepairStatusPage.value ? RepairStatusPage : RepairManagementPage
));
const isSignaturePage = computed(() => routePath.value === "/signature");
const isSignatureManagementPage = computed(() => routePath.value === "/signature-management");
const isEventPage = computed(() => routeParams.value.get("mode") === "events");
const isDailyTaskPage = computed(() => routePath.value === "/daily-tasks" || routePath.value === "/daily-tasks/morning-meeting/print");
const isLearningPage = computed(() => routePath.value === "/learning");
const isPlanConvergencePage = computed(() => routePath.value === "/plan-convergence");
const isLifeGuidePage = computed(() => routePath.value === "/life-guide");
const isLinkDirectoryPage = computed(() => routePath.value === "/link-directory");
const isEopScenarioPage = computed(() => routePath.value === "/eop-scenarios");
const isKnowledgeBasePage = computed(() => routePath.value === "/knowledge-base");
const isDocumentLibraryPage = computed(() => routePath.value === "/document-library");
const isPasswordSettingsPage = computed(() => routePath.value === "/" && routeParams.value.get("account") === "password" && auth.user.login_method === 'password');
const isMorningMeetingPrintPage = computed(() => routePath.value === "/daily-tasks/morning-meeting/print");
const isWaterManagementPage = computed(() => routePath.value === "/water-management");
const isCabinetPowerPage = computed(() => routePath.value === "/cabinet-power");
const isCabinetPowerBatchPage = computed(() => routePath.value === "/cabinet-power/batches");
const isCriticalGuardPage = computed(() => routePath.value === "/critical-guard");
const isDrillManagementPage = computed(() => routePath.value === "/drill-management" || routePath.value === "/drill-management/print");
const isDrillPrintPage = computed(() => routePath.value === "/drill-management/print");
const isPreShiftPage = computed(() => routePath.value === '/' && routeParams.value.get('entry') === 'pre_shift');
const isScopeHomeDashboard = computed(() => (
  routePath.value === "/"
  && !isPreShiftPage.value
  && !routeParams.value.get("mode")
  && auth.loggedIn
  && !authChecking.value
  && auth.scopeOptions.length > 0
  && scopeHomeDashboardVisible.value
));
const criticalGuardScope = computed(() => {
  const raw = String(routeParams.value.get("scope") || "").trim();
  return raw ? normalizeScopeValue(raw, "") : "";
});
const drillScope = computed(() => normalizeScopeValue(routeParams.value.get("scope") || "", ""));
const signatureLinkMode = computed(() => isSignaturePage.value && Boolean(routeParams.value.get("request_id") || routeParams.value.get("record_id") || routeParams.value.get("temporary_id")));
const isAdmin = computed(() => String(auth.user?.role || "").toLowerCase() === "admin");
const diagnosticsAvailable = ref(true);
const allowedSettings = computed(() => allowedSettingsFor(auth.user, diagnosticsAvailable.value));
const canManageAccounts = computed(() => allowedSettings.value.length > 0);
const isGuest = computed(() => auth.user?.role === 'guest');
const basicAccess = computed(() => !authChecking.value && auth.loggedIn && !!auth.user.enabled && !isGuest.value && !auth.user.impersonation && !auth.scopeOptions.length);
const showBasicCalendar = computed(() => basicAccess.value && routePath.value === '/' && !routeParams.value.get('mode')
  && !isPasswordSettingsPage.value && !showPermissionRequestPanel.value);
const inspectionVisit = computed(() => routePath.value === '/daily-inspection' && !authChecking.value &&
  !auth.loggedIn && !homeReadIssues.value['/api/auth/status']);
const assignedRiskPage = computed(() => routePath.value === '/risk-inspections' && auth.user?.risk_inspection_assigned === true);

// ---- Module-based authorisation ----
const userModules = computed(() => {
  const raw = auth.user?.modules;
  return Array.isArray(raw) ? raw.filter((item: unknown): item is string => typeof item === "string") : [];
});
function hasModule(moduleId: string): boolean {
  return hasModuleGrant(userModules.value, moduleId);
}
const MODULE_LABELS: Record<string, string> = {
  inventory_stocktake: "盘点与核盘", alarm_scan_status: "告警扫码中转",
  pre_shift: "班前检查", daily_inspection: "日常巡检", tool_management: "工具管理",
  documents: "南通文件", eop_scenarios: "EOP 场景维护", notice_history: "通告历史记忆",
  backend_status: "后台状态", backend_diagnostics: "高级诊断", release_journal: "开发问题与更新记录",
  handover_settings: "交接班链接配置", mop_settings: "MOP 配置", feishu_settings: "飞书智能体", dingtalk_settings: "钉钉推送", dingtalk_messages: "钉钉群消息",
  maintenance: "维护管理", change: "变更管理", repair: "检修通告管理", polling: "设备轮巡",
  adjust: "设备调整", power: "上/下电通告", event: "事件管理", engineer_mop: "维护单管理",
  repair_management: "检修管理", cabinet: "机柜上下电", daily: "每日任务", water: "水耗管理",
  critical_guard: "重保管理", risk_inspection: "专项排查", drills: "演练管理", learning: "画像学练", plan_convergence: "计划收敛审查",
  signatures: "签名管理", knowledge: "知识库", links: "多维表导航", life_guide: "人生指南",
  handover: "交接班审核", work_handover: "人员工作交接", assistant: "灯塔助手", accounts: "账号与权限",
};
function homeEntryModule(entry: string): string {
  switch (entry) {
    case "event": return "event";
    case "pre_shift": return "pre_shift";
    case "maintenance": return "maintenance";
    case "change": return "change";
    case "repair_management": return "repair_management";
    case "repair": return "repair";
    case "water": return "water";
    case "critical_guard": return "critical_guard";
    case "risk_inspection": return "risk_inspection";
    case "drill": return "drills";
    case "learning": return "learning";
    case "knowledge": return "knowledge";
    case "documents": return "documents";
    case "cabinet_power": return "cabinet";
    case "daily": return "daily";
    case "power": return "power";
    case "polling": return "polling";
    case "adjust": return "adjust";
    case "handover": return "handover";
    case "plan_convergence": return "plan_convergence";
    default: return "";
  }
}
function moduleForCurrentRoute(): string {
  const path = routePath.value;
  const entry = String(routeParams.value.get("entry") || "").trim();
  if (routeParams.value.get("mode") === "events") return "event";
  if (path === "/") return homeEntryModule(entry);
  if (path === "/admin/settings") return settingsPermissions[routeParams.value.get("tab") || "permissions"] || "accounts";
  if (path === "/admin/history-memory") return "notice_history";
  if (path === "/engineer/mop") return "engineer_mop";
  if (path === "/work-handover") return "work_handover";
  if (path === "/repair-management" || path === "/repair-status") return "repair_management";
  if (path === "/learning") return "learning";
  if (path === "/plan-convergence") return "plan_convergence";
  if (path === "/life-guide") return "life_guide";
  if (path === "/link-directory") return "links";
  if (path === "/eop-scenarios") return "eop_scenarios";
  if (path === "/knowledge-base") return "knowledge";
  if (path === "/document-library") return "documents";
  if (path === "/water-management") return "water";
  if (path === "/cabinet-power" || path === "/cabinet-power/batches") return "cabinet";
  if (path === "/critical-guard") return "critical_guard";
  if (path === "/risk-inspections") return routeParams.value.get("view")==="tool-self-check" ? "tool_management" : "risk_inspection";
  if (path === "/drill-management" || path === "/drill-management/print") return "drills";
  if (path === "/signature-management") return "signatures";
  if (path === "/daily-inspection") return "daily_inspection";
  if (path === "/stocktake") return "inventory_stocktake";
  if (path === "/signature") return signatureLinkMode.value ? "" : "signatures";
  if (path === "/daily-tasks" || path === "/daily-tasks/morning-meeting/print") return "daily";
  if (path === "/workbench-lite") {
    const workType = String(routeParams.value.get("work_type") || "all").toLowerCase();
    switch (workType) {
      case "event": return "event";
      case "all": return ["maintenance", "change", "repair", "polling", "adjust", "power"].find(hasModule) || "maintenance";
      case "change": return "change";
      case "repair": return "repair";
      case "power": return "power";
      case "polling": return "polling";
      case "adjust": return "adjust";
      default: return "maintenance";
    }
  }
  return "";
}
const pageAccessDenied = computed(() => {
  if (!auth.loggedIn || authChecking.value) return "";
  if (routePath.value==='/risk-inspections' && routeParams.value.get('view')==='tool-self-check' && auth.user?.tool_management_enabled!==true) return 'tool_management';
  const required = moduleForCurrentRoute();
  if (isAdminSettingsPage.value && !allowedSettings.value.includes(routeParams.value.get('tab') || 'permissions')) return required || 'accounts';
  if (!required) return "";
  return hasModule(required) ? "" : required;
});
const pageAccessDeniedLabel = computed(() => MODULE_LABELS[pageAccessDenied.value] || pageAccessDenied.value);
watch(
  pageAccessDenied,
  (denied) => {
    if (denied) clearOverview();
  },
  { flush: "post" },
);
watch([isAdmin, () => routeParams.value.get("admin")], ([admin, tab]) => {
  if (admin && (tab === "status" || tab === "permissions" || tab === "handover" || tab === "feishu")) {
    navigate('/admin/settings?tab=' + tab, { replace: true });
  }
}, { immediate: true });

const watermarkDate = new Intl.DateTimeFormat("zh-CN", { year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date());
const watermarkText = computed(() => `内部资料 · ${String(auth.user?.name || "VNET").trim()} · ${watermarkDate}`);
const visibleScopeOptions = computed(() => auth.scopeOptions.length ? auth.scopeOptions : requestableScopes);
const repairModuleProps = computed(() => (
  isRepairStatusPage.value
    ? { scope: currentScope.value }
    : {
        scope: currentScope.value,
        scopeOptions: visibleScopeOptions.value,
        canDelete: auth.user?.can_delete_business === true,
        focusRecordId: String(routeParams.value.get("record_id") || "").trim(),
        focusFollowups: routeParams.value.get("workspace_tab") === "followups",
        initialInProgress: routeParams.value.get("state") === "in_progress",
      }
));
const normalizedVisibleScopeOptions = computed<ScopeOption[]>(() => visibleScopeOptions.value.map((item) => ({
  ...item,
  value: normalizeScopeValue(item.value),
})));
const ownedScopeValues = computed(() => new Set(auth.scopeOptions.map((item) => normalizeScopeValue(item.value))));
const additionalRequestableScopes = computed(() => {
  if (!auth.loggedIn || !auth.scopeOptions.length) return requestableScopes;
  const owned = ownedScopeValues.value;
  return requestableScopes.filter((item) => !owned.has(normalizeScopeValue(item.value)));
});
const permissionPanelRequestableScopes = computed(() => (
  showPermissionRequestPanel.value && auth.scopeOptions.length
    ? additionalRequestableScopes.value
    : requestableScopes
));
const permissionPanelTitle = computed(() => (
  showPermissionRequestPanel.value && auth.scopeOptions.length
    ? "申请其他楼栋权限"
    : "当前账号暂无门户权限"
));
const permissionPanelEmptyText = computed(() => (
  showPermissionRequestPanel.value && auth.scopeOptions.length
    ? "当前账号已经拥有全部可申请入口。"
    : "当前没有可申请的楼栋权限。"
));
const headerSubtitle = computed(() => {
  if (isAdminSettingsPage.value) return isAdmin.value ? "管理员设置" : "账号与权限";
  if (isHistoryMemoryPage.value) return "管理工具 · 历史通告记忆导入";
  if (isEngineerMopPage.value) return `${scopeLabel(currentScope.value)} · 工程师 MOP 填写`;
  if (isRepairManagementPage.value) return `${scopeLabel(currentScope.value)} · 检修管理`;
  if (isRepairStatusPage.value) return `${scopeLabel(currentScope.value)} · 检修状态`;
  if (isSignaturePage.value) return "线上签名 · 手机手写保存";
  if (isSignatureManagementPage.value) return "人员中心 · 统一签名管理";
  if (isEventPage.value) return `${scopeLabel(currentScope.value)} · 事件管理`;
  if (isDailyTaskPage.value) return `${scopeLabel(currentScope.value)} · 每日任务清单`;
  if (routePath.value === '/daily-inspection') return '日常巡检';
  if (isLearningPage.value) return "画像学练";
  if (isPlanConvergencePage.value) return "计划收敛审查";
  if (isLifeGuidePage.value) return "参考人生指南";
  if (isLinkDirectoryPage.value) return "多维表导航";
  if (isEopScenarioPage.value) return "EOP 场景维护";
  if (isKnowledgeBasePage.value) return "公司知识库";
  if (routePath.value === "/stocktake") return "库存管理 · 盘点与预警";
  if (isDocumentLibraryPage.value) return "南通文件";
  if (isWaterManagementPage.value) return `${scopeLabel(currentScope.value)} · 水耗管理`;
  if (isCabinetPowerPage.value || isCabinetPowerBatchPage.value) return "机柜上下电";
  if (isCriticalGuardPage.value) return routeParams.value.get("mode") === "admin" ? "重保管理 · 管理员" : criticalGuardScope.value ? `${scopeLabel(criticalGuardScope.value)} · 重保管理` : "风险管理 · 重保管理";
  if (isDrillManagementPage.value) return routeParams.value.get("mode") === "admin" ? "演练管理 · 管理员" : drillScope.value ? `${scopeLabel(drillScope.value)} · 演练管理` : "演练管理 · 选择入口";
  if (authChecking.value) return "功能选择 · 正在检查登录";
  if (!auth.loggedIn) return "功能选择 · 请先登录";
  if (showBasicCalendar.value) return "个人工作台 · 排班日历";
  if (!auth.scopeOptions.length) return "功能选择 · 申请访问权限";
  return "功能选择 · 请选择功能";
});
const pageStatusText = computed(() => {
  if (signatureLinkMode.value) return "";
  const text = String(syncText.value || "").trim();
  if (!text || ["准备中", "请选择功能", "切换中"].includes(text)) return "";
  if (isRoutinePageStatus(text)) return "";
  if (/^HTTP\s+\d+/i.test(text)) return "当前数据请求暂未完成，请在对应功能中重试。";
  return text;
});
const connectionNotice = computed(() => {
  const home = routePath.value === '/' && !routeParams.value.get('mode');
  const issues = Object.entries(homeReadIssues.value).filter(([path]) => home || path === '/api/auth/status');
  if (!issues.length) return null;
  return {
    tone: 'warning', text: issues.map(([, text]) => text).join('；'),
    actionLabel: homeReadRetrying.value ? '正在读取' : '重新读取', action: retryHomeReads,
  };
});

function normalizedPath(): string {
  return window.location.pathname.replace(/\/$/, "") || "/";
}

function preventSignatureImageDrag(event: DragEvent): void {
  const image = event.target instanceof HTMLImageElement ? event.target : null;
  if (!image) return;
  const source = String(image.currentSrc || image.src || "");
  if (source.includes("/api/signatures/") || String(image.alt || "").includes("签名")) {
    event.preventDefault();
  }
}

function normalizeScopeValue(value: string | null | undefined, fallback = "ALL"): string {
  const text = String(value || "").trim().toUpperCase();
  if (!text) return fallback;
  if (["ALL", "CAMPUS", "110"].includes(text)) return text;
  if (text.includes("园区") || text.includes("PARK")) return "CAMPUS";
  if (text.includes("110")) return "110";
  const match = text.match(/[ABCDEH]/);
  return match ? match[0] : fallback;
}

function scopeLabel(value: string): string {
  const normalized = normalizeScopeValue(value, "ALL");
  const found = [...visibleScopeOptions.value, { value: "ALL", label: "全部" }].find((item) => normalizeScopeValue(item.value, "") === normalized);
  return found?.label || normalized;
}

function isRoutinePageStatus(text: string): boolean {
  const needsAttention = /(失败|异常|过期|离线|未配置|不可用|错误|无法|请先|登录|超时|拒绝|缺少|未找到|无权限|服务暂未就绪)/.test(text);
  if (needsAttention) return false;
  return /(数据已就绪|本月暂无事件|正在读取事件数据|已刷新|已更新|已保存|已自动绑定)/.test(text);
}

function currentLoginUrl(): string {
  const next = `${window.location.pathname}${window.location.search}`;
  return `/api/auth/login?next=${encodeURIComponent(next || "/")}`;
}

function shouldSuppressAuthRedirect(): boolean {
  if (routePath.value === '/daily-inspection' && !auth.loggedIn) return true;
  if (!isSignaturePage.value) return false;
  return signatureLinkMode.value;
}

function currentRouteNeedsAuth(): boolean {
  if (shouldSuppressAuthRedirect()) return false;
  if (routePath.value !== "/") return true;
  return Boolean(routeParams.value.get("scope") || routeParams.value.get("mode") || routeParams.value.get("work_type"));
}

function redirectToLogin(loginUrl = ""): void {
  if (authRedirectInProgress || shouldSuppressAuthRedirect()) return;
  authRedirectInProgress = true;
  window.location.assign(preferredLoginUrl(String(loginUrl || auth.loginUrl || currentLoginUrl()).trim()));
}

function clearAuthKeepalive(): void {
  if (authKeepaliveTimer !== null) {
    window.clearTimeout(authKeepaliveTimer);
    authKeepaliveTimer = null;
  }
}

function scheduleAuthKeepalive(delayMs = authKeepaliveMs): void {
  clearAuthKeepalive();
  if (appDisposed || !auth.loggedIn) return;
  authKeepaliveTimer = window.setTimeout(async () => {
    authKeepaliveTimer = null;
    if (appDisposed || !auth.loggedIn || authKeepaliveInFlight) return;
    authKeepaliveInFlight = true;
    try {
      await loadAuthStatus({ silent: true });
    } catch {
      if (!appDisposed && auth.loggedIn) scheduleAuthKeepalive(authKeepaliveRetryMs);
    } finally {
      authKeepaliveInFlight = false;
    }
  }, delayMs);
}

function checkAuthAfterPageReturn(): void {
  if (appDisposed || !auth.loggedIn || document.hidden || authKeepaliveInFlight) return;
  clearAuthKeepalive();
  authKeepaliveInFlight = true;
  void loadAuthStatus({ silent: true })
    .catch(() => {
      if (!appDisposed && auth.loggedIn) scheduleAuthKeepalive(authKeepaliveRetryMs);
    })
    .finally(() => {
      authKeepaliveInFlight = false;
    });
}

function handleAuthVisibilityChange(): void {
  if (!document.hidden) checkAuthAfterPageReturn();
}

function markAuthExpired(message = "登录已过期，请重新扫码登录。"): void {
  clearHomeReadIssues();
  clearOverview(); currentOverviewKey = ''; overviewRequest++;
  scopeOverview.value = {}; handoverLinks.value = {};
  auth.loggedIn = false;
  auth.directoryPending = false;
  auth.user = {};
  setModulePermissions([]);
  auth.scopeOptions = [];
  clearAuthKeepalive();
  syncText.value = message;
}

function handleGlobalAuthExpired(event: Event): void {
  const detail = (event as CustomEvent<{ message?: string; login_url?: string; loginUrl?: string }>).detail || {};
  markAuthExpired(detail.message || "登录已过期，请重新扫码登录。");
  redirectToLogin(String(detail.login_url || detail.loginUrl || ""));
}

function clearHomeReadIssues(): void {
  homeReadGeneration++;
  homeReadIssues.value = {};
  homeReadLatest.clear();
}

async function retryHomeReads(): Promise<void> {
  if (homeReadRetrying.value || appDisposed) return;
  homeReadRetrying.value = true;
  try {
    await Promise.allSettled(Object.keys(homeReadIssues.value).map(path => {
      if (path === '/api/auth/status') return loadAuthStatus({ silent: true });
      if (path === '/api/scope-overview') return loadOverview();
      if (path === '/api/handover-links') return loadHandoverLinks();
      return loadCurrentPermissionRequest();
    }));
  } finally { homeReadRetrying.value = false; }
}

async function portalRequest(path: string, options: RequestInit = {}): Promise<Dict> {
  const endpoint = path.split('?')[0];
  const tracked = (!options.method || options.method.toUpperCase() === 'GET') && !!homeReadLabels[endpoint];
  const serial = ++homeReadSerial, generation = homeReadGeneration;
  if (tracked) homeReadLatest.set(endpoint, serial);
  const current = () => !appDisposed && generation === homeReadGeneration && (!tracked || homeReadLatest.get(endpoint) === serial);
  const usable = (data: Dict) => {
    if (endpoint === '/api/auth/status') return typeof data.logged_in === 'boolean';
    if (endpoint === '/api/scope-overview') {
      const scopes = data.scopes || data.items;
      return scopes && typeof scopes === 'object' && !Array.isArray(scopes) && data.source_snapshot_ready !== false;
    }
    return true;
  };
  let liveResponse = false;
  const recovered = () => {
    if (tracked && current()) delete homeReadIssues.value[endpoint];
  };
  const load = () => requestJson(path, tracked ? {
    ...options, signal: options.signal || homeReadAbort.signal,
    cache: homeReadIssues.value[endpoint] ? 'reload' : options.cache,
  } : options, {
    onAuthExpired(message, _response, payload) {
      markAuthExpired(message);
      redirectToLogin(String(payload.login_url || payload.loginUrl || ""));
    },
    onOnline: () => { liveResponse = true; },
    onRevalidated: data => { if (usable(data)) recovered(); },
  });
  for (let attempt = 0; ; attempt++) {
    if (tracked && (!current() || options.signal?.aborted)) {
      throw new DOMException('请求已取消。', 'AbortError');
    }
    try {
      const data = await load();
      if (tracked && !current()) throw new DOMException('请求已取消。', 'AbortError');
      if (tracked && !usable(data)) throw new ApiError(`${homeReadLabels[endpoint]}未完整返回。`, { status: 200 });
      if (liveResponse) recovered();
      return data;
    }
    catch (error: any) {
      const cancelled = homeReadAbort.signal.aborted || options.signal?.aborted;
      if (tracked && (!current() || cancelled)) throw new DOMException('请求已取消。', 'AbortError');
      if (tracked && current() && !cancelled
          && !document.hidden && attempt < 2 && [500, 502, 503, 504].includes(error?.status)) {
        await waitWithSignal([800, 2000][attempt], homeReadAbort.signal);
        if (!current()) throw new DOMException('请求已取消。', 'AbortError');
        if (!document.hidden) continue;
      }
      if (tracked && current() && !cancelled && !error?.authRequired) {
        const text = endpoint === '/api/auth/status' ? '登录状态暂未核验，当前页面已保留，请重新读取。'
          : `${homeReadLabels[endpoint]}暂未读取，已有内容已保留，其他功能可继续使用。`;
        homeReadIssues.value[endpoint] = text;
      }
      throw error;
    }
  }
}

async function loadAuthStatus(options: { silent?: boolean } = {}): Promise<void> {
  if (!options.silent) authChecking.value = true;
  const wasLoggedIn = auth.loggedIn;
  try {
    const data = await portalRequest(`/api/auth/status?next=${encodeURIComponent(window.location.pathname + window.location.search)}`, { cache: 'no-store' });
    const nextLoggedIn = Boolean(data.logged_in);
    auth.loggedIn = nextLoggedIn;
    auth.directoryPending = nextLoggedIn && data.directory_pending === true;
    const previousDirectoryWarning = auth.directoryWarning;
    auth.directoryWarning = nextLoggedIn ? String(data.directory_warning || '') : '';
    if (auth.directoryWarning) syncText.value = auth.directoryWarning;
    else if (previousDirectoryWarning && syncText.value === previousDirectoryWarning) syncText.value = '请选择功能';
    diagnosticsAvailable.value = data.backend_diagnostics_available !== false;
    auth.user = nextLoggedIn ? data.user || {} : {};
    setModulePermissions(Array.isArray(auth.user?.modules) ? auth.user.modules : []);
    if (nextLoggedIn) rememberLoginMethod(auth.user.login_method === 'password' ? 'password' : 'feishu');
    auth.scopeOptions = nextLoggedIn && Array.isArray(data.scope_options) ? data.scope_options : [];
    auth.loginUrl = data.login_url || "/api/auth/login";
    if (isGuest.value && routePath.value !== '/cabinet-power' && !signatureLinkMode.value) {
      window.history.replaceState({}, '', '/cabinet-power');
      updateLocationRefs();
    }
    const nextOverviewKey = nextLoggedIn ? overviewKey(auth.user, auth.scopeOptions)+(impersonationIdentity(auth.user)||'') : '';
    setReadCacheIdentity(nextOverviewKey);
    const identityChanged = currentOverviewKey !== nextOverviewKey;
    if (identityChanged) {
      clearHomeReadIssues();
      workbenchVisited.value = isWorkbenchLitePage.value;
      currentOverviewKey = nextOverviewKey; overviewRequest++;
      scopeOverview.value = nextOverviewKey && !auth.user.impersonation ? readOverview(nextOverviewKey) || {} : {};
      handoverLinks.value = {};
    }
    if (nextLoggedIn) {
      scheduleAuthKeepalive(auth.directoryPending ? 3000 : authKeepaliveMs);
      if (options.silent && identityChanged && auth.scopeOptions.length && routePath.value === '/' && !routeParams.value.get('mode')) {
        void Promise.all([loadOverview(), loadHandoverLinks()]);
      }
    } else {
      clearAuthKeepalive();
      if ((wasLoggedIn || currentRouteNeedsAuth()) && !authRedirectInProgress && !shouldSuppressAuthRedirect()) {
        redirectToLogin(String(auth.loginUrl || ""));
      }
    }
  } catch (error: any) {
    if (!options.silent && !appDisposed && error?.name !== 'AbortError' && !homeReadIssues.value['/api/auth/status']) syncText.value = error?.message || "登录状态检查失败";
    throw error;
  } finally {
    if (!options.silent) authChecking.value = false;
  }
}

async function loadOverview(): Promise<void> {
  if (isGuest.value) return;
  const key = currentOverviewKey, serial = ++overviewRequest;
  overviewLoading.value = true;
  try {
    const data = await portalRequest("/api/scope-overview");
    if (appDisposed || key !== currentOverviewKey || serial !== overviewRequest) return;
    const scopes = data.scopes || data.items;
    if (scopes && typeof scopes === 'object' && !Array.isArray(scopes) && data.source_snapshot_ready !== false) {
      scopeOverview.value = scopes; if (key && !auth.user.impersonation) saveOverview(key, scopes);
    }
  } catch {
    // Keep the last authorized snapshot while refreshing, not a false zero.
  } finally {
    if (serial === overviewRequest) overviewLoading.value = false;
  }
}

async function loadHandoverLinks(): Promise<void> {
  const key = currentOverviewKey, serial = ++handoverRequest;
  if (!auth.loggedIn || isGuest.value || !hasModule('handover')) {
    handoverLinks.value = {};
    delete homeReadIssues.value['/api/handover-links'];
    homeReadLatest.delete('/api/handover-links');
    return;
  }
  try {
    const data = await portalRequest("/api/handover-links");
    if (appDisposed || key !== currentOverviewKey || serial !== handoverRequest) return;
    handoverLinks.value = data.links || {};
  } catch {
    // Keep the last authorized links while a background read is unavailable.
  }
}
usePageReadRefresh(url => ['/api/scope-overview', '/api/handover-links'].includes(url.pathname), async () => { await Promise.all([loadOverview(), loadHandoverLinks()]); }, () => !appDisposed && auth.loggedIn && routePath.value === '/' && !routeParams.value.get('mode') && !overviewLoading.value);

async function loadCurrentPermissionRequest(): Promise<void> {
  try {
    const data = await portalRequest("/api/auth/permission-requests/current");
    const request = data.request || {};
    permissionRequest.requestId = request.request_id || "";
    permissionRequest.scopes = Array.isArray(request.requested_scopes) ? request.requested_scopes : permissionRequest.scopes;
    permissionRequest.status = request.status || "";
    permissionRequest.rejectReason = request.reject_reason || "";
    permissionRequest.approverOpenId = request.approver_open_id || "";
    permissionRequest.notificationStatus = request.notification_status || "";
    permissionRequest.notificationError = request.notification_error || "";
    if (permissionRequest.requestId) {
      permissionRequest.message = permissionRequest.status === "rejected"
        ? "最近一次申请未通过，可调整后重新提交。"
        : "已恢复待审批申请，请等待管理员处理。";
    }
  } catch {
    // No permission request to restore.
  }
}

function startRefreshCooldown(key: keyof typeof refreshCooldown): void {
  refreshCooldown[key] = true;
  const existing = refreshCooldownTimers.get(key);
  if (existing) window.clearTimeout(existing);
  const timer = window.setTimeout(() => {
    refreshCooldown[key] = false;
    refreshCooldownTimers.delete(key);
  }, manualRefreshCooldownMs);
  refreshCooldownTimers.set(key, timer);
}

function refreshButtonTitle(key: keyof typeof refreshCooldown): string {
  if (refreshCooldown[key]) return "刚刷新过，稍后再试，避免重复读取数据。";
  if (key === "event" && eventRefreshing.value) return "正在读取最新事件数据，完成后全楼可见。";
  return "读取最新事件数据，刷新当前月事件列表。";
}

function updateLocationRefs(): void {
  if (isGuest.value && normalizedPath() !== '/cabinet-power') window.history.replaceState({}, '', '/cabinet-power');
  const wasHome = routePath.value === "/" && !routeParams.value.get("mode");
  routePath.value = normalizedPath();
  routeParams.value = new URLSearchParams(window.location.search);
  currentScope.value = normalizeScopeValue(routeParams.value.get("scope") || currentScope.value || "");
  workbenchOpening.value = false;
  if (!wasHome && routePath.value === "/" && !routeParams.value.get("mode") && auth.loggedIn) {
    void Promise.all([loadOverview(), loadHandoverLinks()]);
  }
}

function prefetchWorkbench(scope: string, workType = "maintenance"): Promise<void> {
  const normalizedScope = normalizeScopeValue(scope);
  const normalizedWorkType = workType || "maintenance";
  const key = `${normalizedScope}:${normalizedWorkType}`;
  if ((workbenchPrefetchReadyUntil.get(key) || 0) > Date.now()) {
    return Promise.resolve();
  }
  const current = workbenchPrefetchInFlight.get(key);
  if (current) return current;

  const url = new URL("/api/workbench", window.location.origin);
  url.searchParams.set("scope", normalizedScope);
  url.searchParams.set("work_type", normalizedWorkType);
  url.searchParams.set(
    "sections",
    normalizedWorkType === "change" || normalizedWorkType === "all"
      ? "records,ongoing,stats,zhihang"
      : "records,ongoing,stats",
  );
  url.searchParams.set("month", `${new Date().getMonth() + 1}月`);
  url.searchParams.set("records_page", "1");
  url.searchParams.set("records_page_size", "24");
  url.searchParams.set("ongoing_page", "1");
  url.searchParams.set("ongoing_page_size", "18");
  url.searchParams.set("prefetch", "1");

  const task = requestJson(`${url.pathname}${url.search}`)
    .then(() => {
      workbenchPrefetchReadyUntil.set(key, Date.now() + 4000);
    })
    .catch(() => undefined)
    .finally(() => {
      workbenchPrefetchInFlight.delete(key);
    });
  workbenchPrefetchInFlight.set(key, task);
  return task;
}

function enterScope(scope: string, workType = "maintenance"): void {
  if (workbenchOpening.value) return;
  const normalizedScope = normalizeScopeValue(scope);
  const normalizedWorkType = workType || "maintenance";
  const url = new URL("/workbench-lite", window.location.origin);
  url.searchParams.set("scope", normalizedScope);
  url.searchParams.set("work_type", normalizedWorkType);
  workbenchOpening.value = true;
  navigate(url);
}

function enterEventManagement(scope: string, detail = false): void {
  const url = new URL("/", window.location.origin);
  url.searchParams.set("scope", normalizeScopeValue(scope));
  url.searchParams.set("mode", "events");
  if (detail) url.searchParams.set("detail", "1");
  navigate(url);
}

function enterRepairManagement(scope: string): void {
  const url = new URL("/repair-management", window.location.origin);
  url.searchParams.set("scope", normalizeScopeValue(scope));
  navigate(url);
}

function enterWaterManagement(scope: string): void {
  const url = new URL("/water-management", window.location.origin);
  url.searchParams.set("scope", normalizeScopeValue(scope));
  navigate(url);
}

function enterCriticalGuard(scope = "", admin = false): void {
  const url = new URL("/critical-guard", window.location.origin);
  const normalized = scope ? normalizeScopeValue(scope, "") : "";
  if (normalized) url.searchParams.set("scope", normalized);
  if (admin) url.searchParams.set("mode", "admin");
  navigate(url);
}

function enterDrillManagement(scope = "", admin = false): void {
  const url = new URL("/drill-management", window.location.origin);
  const normalized = scope ? normalizeScopeValue(scope, "") : "";
  if (normalized) url.searchParams.set("scope", normalized);
  if (admin) url.searchParams.set("mode", "admin");
  const month = String(routeParams.value.get("month") || "").trim();
  if (/^\d{4}-\d{2}$/.test(month)) url.searchParams.set("month", month);
  navigate(url);
}

function enterDailyTasks(scope: string): void {
  const url = new URL("/daily-tasks", window.location.origin);
  url.searchParams.set("scope", normalizeScopeValue(scope));
  const selectedDate = String(routeParams.value.get("date") || "").trim();
  if (/^\d{4}-\d{2}-\d{2}$/.test(selectedDate)) {
    url.searchParams.set("date", selectedDate);
  }
  navigate(url);
}

function switchScope(scope: string): void {
  if (isEventPage.value) {
    enterEventManagement(scope, true);
  } else if (isDailyTaskPage.value) {
    enterDailyTasks(scope);
  } else if (isWaterManagementPage.value) {
    enterWaterManagement(scope);
  } else if (isCriticalGuardPage.value) {
    enterCriticalGuard(scope);
  } else if (isDrillManagementPage.value) {
    enterDrillManagement(scope);
  }
}

function refreshEvent(): void {
  if (eventRefreshing.value || refreshCooldown.event) return;
  refreshMenuOpen.value = false;
  startRefreshCooldown("event");
  eventRefreshNonce.value += 1;
}

async function logout(): Promise<void> {
  clearOverview();
  clearAuthKeepalive();
  await portalRequest("/api/auth/logout", { method: "POST", body: "{}" }).catch(() => null);
  navigateHard("/");
}

function updatePermissionRequest(patch: Partial<typeof permissionRequest>): void {
  Object.assign(permissionRequest, patch);
}

async function submitPermissionRequest(): Promise<void> {
  if (!permissionPanelRequestableScopes.value.length) {
    permissionRequest.message = "当前没有可申请的楼栋权限。";
    return;
  }
  permissionBusy.value = true;
  try {
    const data = await portalRequest("/api/auth/permission-requests", {
      method: "POST",
      body: JSON.stringify({ scopes: permissionRequest.scopes, reason: permissionRequest.reason, approver_open_id: permissionRequest.approverOpenId }),
    });
    permissionRequest.requestId = data.request_id || data.request?.request_id || "";
    permissionRequest.status = data.status || data.request?.status || "pending";
    permissionRequest.rejectReason = data.reject_reason || data.request?.reject_reason || "";
    permissionRequest.notificationStatus = data.request?.notification_status || "";
    permissionRequest.notificationError = data.request?.notification_error || "";
    permissionRequest.message = "申请已提交，等待管理员审批。";
  } catch (error: any) {
    permissionRequest.message = error?.message || "提交失败";
  } finally {
    permissionBusy.value = false;
  }
}

async function openAdditionalPermissionRequest(): Promise<void> {
  Object.assign(permissionRequest, {
    scopes: [],
    reason: "",
    code: "",
    requestId: "",
    message: "",
    status: "",
    rejectReason: "",
    approverOpenId: "",
    notificationStatus: "",
    notificationError: "",
  });
  showPermissionRequestPanel.value = true;
  await loadCurrentPermissionRequest();
}

function closePermissionRequestPanel(): void {
  showPermissionRequestPanel.value = false;
  Object.assign(permissionRequest, {
    scopes: [],
    reason: "",
    code: "",
    requestId: "",
    message: "",
    status: "",
    rejectReason: "",
    approverOpenId: "",
    notificationStatus: "",
    notificationError: "",
  });
  syncText.value = "请选择功能";
}

async function confirmPermissionRequest(): Promise<void> {
  await submitPermissionRequest();
}
function refreshHomeAfterWrite(): void {
  if (auth.loggedIn && routePath.value === '/' && !routeParams.value.get('mode')) void Promise.all([loadOverview(), loadHandoverLinks()]);
}
function refreshAuthAfterPermissionChange(event: Event): void {
  if (event.type === 'storage' && (event as StorageEvent).key !== ACCOUNT_GRANTS_CHANGED) return;
  if (auth.loggedIn && !signatureLinkMode.value) void loadAuthStatus({ silent: true }).catch(() => null);
}

onMounted(async () => {
  appDisposed = false;
  window.addEventListener(AUTH_EXPIRED_EVENT, handleGlobalAuthExpired);
  window.addEventListener('clipflow-business-changed', refreshHomeAfterWrite);
  window.addEventListener('auth-account-changed', refreshAuthAfterPermissionChange);
  window.addEventListener('storage', refreshAuthAfterPermissionChange);
  window.addEventListener('workspace-permissions-stale', refreshAuthAfterPermissionChange);
  window.addEventListener("popstate", updateLocationRefs);
  window.addEventListener("focus", checkAuthAfterPageReturn);
  document.addEventListener("visibilitychange", handleAuthVisibilityChange);
  if (isSignaturePage.value) {
    authChecking.value = false;
    syncText.value = "";
    void loadAuthStatus({ silent: true }).catch(() => null);
    return;
  }
  try { await loadAuthStatus(); } catch { return; }
  if (auth.loggedIn && !auth.scopeOptions.length) {
    await loadCurrentPermissionRequest();
  }
  if (auth.loggedIn && auth.scopeOptions.length) {
    if (routePath.value === "/" && !routeParams.value.get("mode")) {
      void Promise.all([loadOverview(), loadHandoverLinks()]);
    }
    if (isEventPage.value && !currentScope.value) {
      enterEventManagement(visibleScopeOptions.value[0]?.value || "ALL");
      return;
    }
    syncText.value = isEventPage.value ? "正在读取事件数据" : "请选择功能";
  }
});

onBeforeUnmount(() => {
  appDisposed = true;
  unregisterHistoryGuard?.();
  homeReadAbort.abort();
  clearHomeReadIssues();
  pageAnimation?.cancel();
  window.removeEventListener(AUTH_EXPIRED_EVENT, handleGlobalAuthExpired);
  window.removeEventListener('clipflow-business-changed', refreshHomeAfterWrite);
  window.removeEventListener('auth-account-changed', refreshAuthAfterPermissionChange);
  window.removeEventListener('storage', refreshAuthAfterPermissionChange);
  window.removeEventListener('workspace-permissions-stale', refreshAuthAfterPermissionChange);
  window.removeEventListener("popstate", updateLocationRefs);
  window.removeEventListener("focus", checkAuthAfterPageReturn);
  document.removeEventListener("visibilitychange", handleAuthVisibilityChange);
  clearAuthKeepalive();
  for (const timer of refreshCooldownTimers.values()) window.clearTimeout(timer);
  refreshCooldownTimers.clear();
});

watch(() => authChecking.value || !auth.loggedIn ? 'public' : isGuest.value ? 'guest' : 'member', setUsageAccess, {immediate:true,flush:'sync'});
provideUsage('web_legacy', () => {
  if (authChecking.value || impersonationBlocked.value || pageAccessDenied.value) return '';
  if (signatureLinkMode.value) return 'signature_link';
  if (showBasicCalendar.value) return usageRoute('/', routeParams.value, true);
  if (!auth.loggedIn && (isSignaturePage.value || isSignatureManagementPage.value || isHistoryMemoryPage.value ||
      isEngineerMopPage.value || isRepairModulePage.value || isWorkbenchLitePage.value)) return '';
  const earlyBusiness = isNoticeHistoryPage.value || isHistoryMemoryPage.value || isSignaturePage.value ||
    isSignatureManagementPage.value || isEngineerMopPage.value || isRepairModulePage.value || isWorkbenchLitePage.value;
  if (!earlyBusiness && (!auth.loggedIn || auth.directoryPending || isPasswordSettingsPage.value || showPermissionRequestPanel.value ||
      !auth.scopeOptions.length && !isLearningPage.value && !isKnowledgeBasePage.value && !isDocumentLibraryPage.value && !isEopScenarioPage.value && !assignedRiskPage.value)) return 'auth_panel';
  if (isAdminSettingsPage.value && !canManageAccounts.value) return '';
  return usageRoute(routePath.value, routeParams.value, true);
});
</script>

<style scoped>
.app-shell.has-impersonation{display:flex;flex-direction:column;height:100dvh;min-height:0;box-sizing:border-box;overflow:hidden}
.app-shell.has-impersonation>.page-content{flex:1;min-height:0;overflow:auto}
.app-shell.has-impersonation>.impersonation-banner,.app-shell.has-impersonation>.app-topbar{flex:none}
:global(*) {
  box-sizing: border-box;
}

.app-shell {
  min-height: 100vh;
  background: #eef3f8;
  color: #0f172a;
  font-family: var(--cf-font-family);
}

.security-watermark {
  position: fixed;
  inset: 92px 0 0;
  z-index: 30;
  display: grid;
  grid-template-columns: repeat(5, minmax(180px, 1fr));
  grid-auto-rows: 132px;
  align-items: center;
  justify-items: center;
  overflow: hidden;
  contain: strict;
  pointer-events: none;
  user-select: none;
  opacity: 0.055;
}

.security-watermark span {
  color: #0a4ea8;
  font-size: 15px;
  font-weight: 850;
  white-space: nowrap;
  transform: rotate(-22deg);
}

.signature-link-shell .security-watermark {
  inset: 0;
  grid-template-columns: repeat(4, minmax(180px, 1fr));
}

:global(img[src*="/api/signatures/"]) {
  -webkit-user-drag: none;
  user-select: none;
}

@media (max-width: 760px) {
  .security-watermark {
    grid-template-columns: repeat(3, minmax(0, 1fr));
    grid-auto-rows: 110px;
  }

  .security-watermark span {
    width: 100%;
    overflow: hidden;
    text-align: center;
  }
}

@media print {
  .security-watermark {
    display: none;
  }
}

.app-shell.signature-link-shell {
  min-height: 100dvh;
  overflow: hidden;
}

.app-shell.drill-print-shell {
  min-height: 100vh;
  background: #ffffff;
}

.app-shell.morning-print-shell {
  min-height: 100vh;
  background: #ffffff;
}

h2,
p {
  margin: 0;
}

.row-actions,
.card-actions {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.center-state {
  width: min(720px, calc(100vw - 32px));
  margin: 80px auto;
  display: grid;
  gap: 14px;
  justify-items: start;
  padding: 28px;
  border: 1px solid #dbe3ee;
  border-radius: 8px;
  background: #ffffff;
}

.spinner {
  width: 28px;
  height: 28px;
  border: 3px solid #dbeafe;
  border-top-color: #2563eb;
  border-radius: 50%;
  animation: spin 0.9s linear infinite;
}

@keyframes spin {
  to { transform: rotate(360deg); }
}

.workbench {
  padding: 16px;
}

.loading-line {
  margin-bottom: 12px;
  padding: 9px 12px;
  border: 1px solid #bfdbfe;
  border-radius: 8px;
  background: #eff6ff;
  color: #1d4ed8;
  font-size: 13px;
}

.panel,
.paste-panel {
  border: 1px solid #dbe3ee;
  border-radius: 8px;
  background: #ffffff;
}

.paste-panel {
  margin-bottom: 12px;
  padding: 10px;
}

.draft-save-status {
  margin-left: auto;
  padding: 6px 9px;
  border: 1px solid #dbe3ee;
  border-radius: 999px;
  background: #f8fafc;
  color: #64748b;
  font-size: 12px;
  white-space: nowrap;
}

.draft-save-status.failed {
  border-color: #fecaca;
  background: #fef2f2;
  color: #991b1b;
}

.workspace {
  display: grid;
  grid-template-columns: minmax(280px, 0.88fr) minmax(430px, 1.35fr) minmax(320px, 0.95fr);
  gap: 12px;
  min-height: calc(100vh - 230px);
}

.workbench-flow-strip {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 6px;
  padding: 6px;
  border: 1px solid rgba(216, 229, 247, 0.88);
  border-radius: 16px;
  background: rgba(255, 255, 255, 0.56);
  box-shadow: 0 8px 18px rgba(0, 47, 135, 0.04);
}

.workbench-flow-strip article {
  min-width: 0;
  display: grid;
  grid-template-columns: 24px minmax(0, 1fr);
  align-items: center;
  gap: 7px;
  padding: 6px 9px;
  border: 1px solid rgba(216, 229, 247, 0.78);
  border-radius: 13px;
  background: rgba(248, 251, 255, 0.82);
  color: #64748b;
}

.workbench-flow-strip article.active {
  border-color: #9cc7ff;
  background: linear-gradient(135deg, #ffffff, #eef6ff);
  box-shadow: inset 0 0 0 1px rgba(30, 99, 255, 0.12);
}

.workbench-flow-strip b {
  width: 24px;
  height: 24px;
  display: grid;
  place-items: center;
  border-radius: 9px;
  background: #eaf3ff;
  color: #1d4ed8;
  font-size: 11px;
  font-weight: 950;
}

.workbench-flow-strip article.active b {
  background: linear-gradient(135deg, #1e63ff, #1554df);
  color: #fff;
}

.workbench-flow-strip span {
  min-width: 0;
  display: grid;
  gap: 2px;
}

.workbench-flow-strip strong,
.workbench-flow-strip small {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.workbench-flow-strip strong {
  color: #0b1f3f;
  font-size: 12px;
  font-weight: 950;
}

.workbench-flow-strip small {
  color: #64748b;
  font-size: 11px;
  font-weight: 800;
}

.panel {
  min-width: 0;
  padding: 12px;
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.panel-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}

.panel-head {
  position: sticky;
  top: 0;
  z-index: 2;
  margin: -12px -12px 0;
  padding: 12px 12px 8px;
  border-bottom: 1px solid #eef2f7;
  background: rgba(255, 255, 255, 0.96);
  backdrop-filter: blur(6px);
}

.panel-head h2 {
  font-size: 17px;
}

.panel-head.compact {
  position: static;
  margin: 4px 0 0;
  padding: 10px 0 6px;
  backdrop-filter: none;
}

.panel-head.compact h3 {
  font-size: 14px;
}

.panel-head span {
  flex: 0 0 auto;
  padding: 3px 8px;
  border-radius: 999px;
  background: #eef2ff;
  color: #3730a3;
  font-size: 12px;
}

.panel-head-actions {
  display: inline-flex;
  align-items: center;
  justify-content: flex-end;
  gap: 8px;
  min-width: 0;
}

label {
  display: grid;
  gap: 5px;
  color: #475569;
  font-size: 13px;
}

input,
select,
textarea {
  width: 100%;
  border: 1px solid #cbd5e1;
  border-radius: 6px;
  padding: 7px 9px;
  background: #ffffff;
  color: #0f172a;
  font: inherit;
}

textarea {
  min-height: 58px;
  resize: vertical;
}

.card-actions {
  margin-top: 10px;
}

.job-line {
  flex: 1 1 auto;
  color: #64748b;
  font-size: 13px;
}

.job-line.busy {
  color: #1d4ed8;
}

.job-line.success {
  color: #15803d;
}

.job-line.failed {
  color: #b91c1c;
}

.empty-block {
  display: grid;
  place-items: center;
  min-height: 140px;
  padding: 18px;
  color: #64748b;
  text-align: center;
  line-height: 1.7;
  background: #f8fafc;
  border-radius: 6px;
}

.paste-panel textarea {
  min-height: 100px;
}

@media (max-width: 1120px) {
  .workbench-flow-strip {
    grid-template-columns: 1fr;
  }

  .workspace {
    grid-template-columns: 1fr;
  }

  .panel {
    min-height: 360px;
  }
}

.center-state,
.panel,
.paste-panel {
  border: 1px solid var(--line);
  border-radius: 14px;
  background: var(--panel);
  box-shadow: var(--shadow);
}

.center-state {
  margin-top: 48px;
  padding: 34px;
}

.paste-panel {
  margin-bottom: 16px;
  padding: 14px;
  border: 1px solid var(--line);
  border-radius: 14px;
  background: rgba(255, 255, 255, 0.82);
  box-shadow: 0 12px 32px rgba(22, 78, 151, 0.08);
}

.workspace {
  gap: 18px;
}

.panel {
  position: relative;
  overflow: hidden;
  padding: 14px;
}

.panel-head {
  margin: -14px -14px 0;
  padding: 14px 16px 10px;
  border-bottom-color: #e7f0fb;
  border-radius: 14px 14px 0 0;
  background: linear-gradient(180deg, rgba(255, 255, 255, 0.98), rgba(248, 251, 255, 0.96));
  box-shadow: 0 8px 20px rgba(22, 78, 151, 0.04);
}

.panel-head h2 {
  color: #09204a;
  font-size: 18px;
  font-weight: 800;
}

.panel-head h2::before {
  content: "";
  display: inline-block;
  width: 4px;
  height: 17px;
  margin-right: 8px;
  border-radius: 999px;
  vertical-align: -3px;
  background: linear-gradient(180deg, var(--brand-blue), var(--brand-cyan));
  box-shadow: 0 6px 14px rgba(22, 120, 255, 0.18);
}

.panel-head span,
.card-title span {
  background: #eaf3ff;
  color: #0757d7;
  font-weight: 700;
}

.empty-block,
.virtual-list {
  background: #f7fbff;
}

/* Rounded VNET polish pass */
.center-state,
.panel,
.paste-panel,
.empty-block {
  border-radius: var(--radius-panel);
}

.panel-head {
  border-radius: var(--radius-panel) var(--radius-panel) 0 0;
}

/* Softer text integration for graphic surfaces */
.panel-head span,
.card-title span {
  letter-spacing: 0;
}

.panel-head h2 {
  font-weight: 820;
  letter-spacing: 0;
}

.panel-head span,
.card-title span {
  border: 1px solid #d8e7f8;
  background: rgba(234, 243, 255, 0.78);
  color: #0b5ed8;
  font-weight: 720;
}

.paste-panel {
  border-color: rgba(207, 224, 255, 0.92);
  background: rgba(255, 255, 255, 0.9);
  box-shadow: var(--shadow);
  backdrop-filter: blur(10px);
}

.panel {
  border-color: rgba(207, 224, 255, 0.92);
  box-shadow: var(--shadow);
}

.panel-head {
  background:
    linear-gradient(180deg, rgba(255, 255, 255, 0.99), rgba(248, 251, 255, 0.98)),
    linear-gradient(90deg, rgba(48, 128, 255, 0.06), transparent 42%);
}

.panel-head h2 {
  font-size: 17px;
}

.panel-head span,
.card-title span {
  border-color: #d8e7f8;
  border-radius: 999px;
  background: rgba(239, 246, 255, 0.9);
  color: #155dfc;
}

.empty-block,
.virtual-list {
  background: rgba(248, 251, 255, 0.94);
}

/* VNET blue-white production skin */
/* Panorama construction-management command-center skin */
.app-shell {
  --brand-blue: #1e63ff;
  --brand-blue-2: #005bff;
  --brand-blue-dark: #012a7d;
  --brand-cyan: #00b7d7;
  --ink: #0f172a;
  --muted: #64748b;
  --line: #d8e5f7;
  --panel: rgba(255, 255, 255, 0.86);
  --panel-soft: rgba(255, 255, 255, 0.72);
  --shadow: 0 14px 34px rgba(0, 47, 135, 0.1);
  --shadow-strong: 0 24px 64px rgba(0, 47, 135, 0.18);
  --radius-panel: 22px;
  --radius-card: 18px;
  --radius-control: 14px;
  background: linear-gradient(180deg, #eef4ff 0, #f8fbff 44%, #eef5ff 100%);
}

.workbench {
  width: min(1800px, 100%);
  margin: 0 auto;
  padding: 28px 32px 42px;
}

.panel,
.paste-panel {
  border-color: #d8e5f7;
  background: rgba(255, 255, 255, 0.82);
  box-shadow: 0 12px 30px rgba(0, 47, 135, 0.08);
  backdrop-filter: blur(10px);
}

.panel-head {
  background: rgba(255, 255, 255, 0.86);
}

.panel-head h2 {
  font-size: 16px;
  font-weight: 650;
}

.panel-head h2::before {
  background: linear-gradient(180deg, #1e63ff, #00b7d7);
}

.panel-head span,
.card-title span,
.draft-save-status {
  border-color: #cfe0ff;
  background: rgba(239, 246, 255, 0.86);
  color: #005bff;
}

/* Final VNET rounded controls: keep all operational controls visually consistent. */
.btn,
button,
a.btn {
  min-height: 42px;
  border: 1px solid #d8e5f7;
  border-radius: 16px;
  background: rgba(255, 255, 255, 0.94);
  color: #0f4fb8;
  font-weight: 850;
  letter-spacing: 0;
  box-shadow: 0 8px 18px rgba(15, 86, 228, 0.06);
  transition:
    transform 0.16s ease,
    box-shadow 0.16s ease,
    border-color 0.16s ease,
    background 0.16s ease;
}

.btn:hover:not(:disabled),
button:hover:not(:disabled),
a.btn:hover {
  border-color: #9cc7ff;
  background: #f5faff;
  color: #075bd8;
  transform: translateY(-1px);
  box-shadow: 0 12px 26px rgba(15, 86, 228, 0.1);
}

.btn:disabled,
button:disabled,
.btn[aria-disabled="true"] {
  cursor: not-allowed;
  color: #8aa0ba;
  background: #f3f7fc;
  box-shadow: none;
  transform: none;
}

.btn.blue {
  border-color: transparent;
  background: linear-gradient(135deg, #1e63ff, #1554df);
  color: #ffffff;
  box-shadow: 0 12px 24px rgba(30, 99, 255, 0.24);
}

.btn.green {
  border-color: transparent;
  background: linear-gradient(135deg, #12b981, #059669);
  color: #ffffff;
}

.btn.danger {
  border-color: transparent;
  background: linear-gradient(135deg, #f43f5e, #e11d48);
  color: #ffffff;
}

input,
select,
textarea {
  min-height: 42px;
  border: 1px solid #d8e5f7;
  border-radius: 16px;
  background: rgba(255, 255, 255, 0.96);
  color: #0f172a;
  box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.92);
}

textarea {
  min-height: 42px;
}

select {
  padding-right: 34px;
  cursor: pointer;
}

.paste-panel,
.panel,
.empty-block {
  border-radius: 22px;
}

.panel-head {
  border-radius: 22px 22px 0 0;
}

</style>

<style scoped>
.home-link-directory{position:fixed;left:22px;bottom:18px;z-index:30;display:inline-flex;align-items:center;gap:8px;padding:10px 16px;border:1px solid #cad9ed;border-radius:8px;background:#fff;color:#185cb4;font:inherit;font-size:14px;cursor:pointer;box-shadow:0 3px 12px #244c7c14;transition:background .18s,box-shadow .18s}
.home-link-directory:hover{background:#edf4ff;box-shadow:0 4px 16px #244c7c24}
.home-link-directory:focus-visible{outline:3px solid #94bff4;outline-offset:3px}
.module-denied{width:min(520px,88vw);margin:70px auto;padding:34px 30px;border:1px solid #f3c8c8;border-radius:12px;background:#fff8f8;text-align:center}
.module-denied h2{margin:0 0 10px;color:#b42318;font-size:20px}
.module-denied p{margin:0 0 22px;color:#5a6372;font-size:14px;line-height:1.7}
.module-denied-actions{display:flex;gap:12px;justify-content:center}
.module-denied-actions button{padding:9px 18px;border:1px solid #cad9ed;border-radius:8px;background:#fff;color:#185cb4;font:inherit;font-size:14px;cursor:pointer}
.module-denied-actions button.primary{background:#185cb4;border-color:#185cb4;color:#fff}
.module-denied-actions button:hover{filter:brightness(.97)}
.module-denied-actions button:focus-visible{outline:3px solid #94bff4;outline-offset:3px}
</style>
