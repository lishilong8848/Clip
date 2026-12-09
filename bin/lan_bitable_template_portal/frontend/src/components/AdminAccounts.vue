<template>
  <section class="accounts">
    <header class="account-header">
      <strong>账号与权限</strong>
      <span class="muted">{{ loadedAt ? `人员同步于 ${formatTime(loadedAt)}` : '人员目录未同步' }}</span>
      <button type="button" :disabled="loading || saving" @click="load(true)"><RefreshCw :size="16" :class="{ spin: loading }" />同步人员</button>
    </header>
    <div v-if="myLevel !== 'L2'" class="metrics">
      <div><span>账号总数</span><b>{{ items.length }}</b></div>
      <div><span>已授权</span><b>{{ items.filter(x => x.enabled && x.scopes.length && !x.blocked_reason).length }}</b></div>
      <div><span>待审批</span><b>{{ pendingCount }}</b></div>
      <div><span>停用 / 待核对</span><b>{{ items.filter(x => !x.enabled || x.blocked_reason).length }}</b></div>
    </div>
    <nav class="tabs" aria-label="账号管理">
      <button v-for="option in tabs" :key="option.value" type="button" :class="{ active: tab === option.value }" :aria-pressed="tab === option.value" @click="switchTab(option.value)">{{ option.label }}</button>
    </nav>
    <p v-if="error" class="error" role="alert">{{ error }}</p>
    <p v-if="notice" class="success" role="status">{{ notice }}</p>
    <p v-if="warning" class="warning" role="status">{{ warning }}</p>
    <template v-if="tab === 'accounts'">
      <div class="filters">
        <label class="search"><Search :size="16" /><input v-model.trim="search" type="search" aria-label="搜索账号" placeholder="姓名、工号、账号名或岗位" /></label>
        <label><span>类型</span><select v-model="kind"><option value="">全部类型</option><option v-for="(label, value) in kinds" :key="value" :value="value">{{ label }}</option></select></label>
        <label><span>所属楼栋</span><select v-model="building"><option value="">全部楼栋</option><option v-for="scope in ownScopeOptions" :key="scope.value" :value="scope.value">{{ scope.label }}</option></select></label>
        <label><span>状态</span><select v-model="state"><option value="">全部状态</option><option value="ready">已授权</option><option value="pending">未授权</option><option value="disabled">已停用</option><option value="blocked">待核对</option><option value="admin">管理员</option></select></label>
      </div>
      <nav class="category-tabs" aria-label="岗位分类筛选">
        <button v-for="option in categoryTabs" :key="option.value || 'all'" type="button" :class="{ active: category === option.value }" :aria-pressed="category === option.value" @click="category = option.value">{{ option.label }}<span>{{ option.count }}</span></button>
      </nav>
      <div v-if="items.some(canSelectModules) || selectedIds.size" class="account-bulk-bar" aria-label="模块权限批量操作">
        <label class="check"><input type="checkbox" aria-label="选择本页可管理人员" :checked="pageSelectable.length > 0 && pageSelectable.every(item => selectedIds.has(item.id))" :indeterminate="pageSelectable.some(item => selectedIds.has(item.id)) && !pageSelectable.every(item => selectedIds.has(item.id))" :disabled="loading || saving || !pageSelectable.length" @change="selectModulePage(($event.target as HTMLInputElement).checked)" />本页可管理人员</label>
        <button type="button" :disabled="loading || saving || !filteredSelectable.some(item => !selectedIds.has(item.id))" @click="selectAllFilteredAccounts">全选筛选结果</button>
        <span role="status">已选 {{ selectedIds.size }} / 300 人</span>
        <button type="button" :disabled="loading || saving" @click="openGrantByModule"><Settings2 :size="16" />按功能授权</button>
        <button type="button" :disabled="!selectedIds.size || loading || saving" @click="openBulkModules"><Settings2 :size="16" />批量设置模块</button>
        <button type="button" :disabled="!selectedIds.size || loading || saving" @click="selectedIds = new Set(); selectionNotice = ''"><X :size="16" />清空选择</button>
        <small v-if="items.some(item => canEditAccess(item) && !item.enabled)" class="account-bulk-limit">停用账号未返回已保存的模块，暂不可批量修改。</small>
      </div>
      <p v-if="selectionNotice" class="warning" role="status">{{ selectionNotice }}</p>
      <LoadingIndicator v-if="loading && !items.length">正在读取账号</LoadingIndicator>
      <div v-else class="table-wrap">
        <table>
          <thead><tr><th>选择</th><th>人员 / 账号</th><th>岗位分类</th><th>类型</th><th>所属楼栋</th><th>级别</th><th>角色</th><th>可访问楼栋</th><th>状态</th><th v-if="myLevel !== 'L2'">最近登录</th><th>操作</th></tr></thead>
          <tbody>
            <tr v-for="item in pageItems" :key="item.id">
              <td class="account-select-cell"><label class="account-select-target" :title="!item.enabled ? '停用账号未返回已保存的模块，暂不可批量修改' : !canSelectModules(item) ? '当前账号无权设置此人员模块' : ''"><input type="checkbox" :aria-label="`选择${item.name}`" :checked="selectedIds.has(item.id)" :disabled="loading || saving || !canSelectModules(item) || (!selectedIds.has(item.id) && selectedIds.size >= 300)" @change="selectModuleAccount(item, ($event.target as HTMLInputElement).checked)" /></label></td>
              <td><b>{{ item.name }}</b><small v-if="myLevel !== 'L2'">{{ item.employee_no || (item.kind === 'duty' ? '固定值班账号' : '工号未填') }}</small></td>
              <td class="category-cell"><span class="tag">{{ categoryLabel(item.category) }}</span><small v-if="item.position" :title="item.position">原岗位：{{ item.position }}</small><small v-else>原岗位未填写</small></td>
              <td><span class="tag">{{ kinds[item.kind] }}</span></td><td>{{ scopesLabel(item.own_scopes) }}</td>
              <td><span class="tag level">{{ levelLabel(item.level) }}</span></td>
              <td>{{ item.locked ? '固定管理员' : item.role === 'admin' ? '管理员' : '普通用户' }}</td>
              <td class="scope-cell">{{ scopesLabel(item.scopes) }}</td>
              <td><span :class="['status', !item.enabled || item.blocked_reason ? 'warn' : item.scopes.length ? 'ok' : '']" :title="item.blocked_reason">{{ stateLabel(item) }}</span></td>
              <td v-if="myLevel !== 'L2'" class="muted">{{ formatTime(item.last_login) }}</td>
              <td class="account-actions"><button type="button" class="link-button" :disabled="saving" :aria-label="`管理${item.name}`" @click="openAccount(item)"><Settings2 :size="15" />管理</button><button type="button" class="link-button" data-v2-navigation :disabled="saving||loading||item.can_impersonate!==true" :title="item.can_impersonate?'临时以该人员身份查看':'当前账号不可临时代登录'" :aria-label="`临时代登录${item.name}`" @click="requestImpersonation(item)"><UserRoundCog :size="15" />临时代登录</button><button v-if="item.can_delete" type="button" class="link-button danger" :disabled="saving" :aria-label="`撤销${item.name}的登录权限`" @click="deleteAccount(item)"><Trash2 :size="15" />撤销</button></td>
            </tr>
            <tr v-if="!filtered.length"><td :colspan="myLevel !== 'L2' ? 11 : 10" class="empty">没有匹配的账号</td></tr>
          </tbody>
        </table>
      </div>
      <footer class="pagination"><span>共 {{ filtered.length }} 个账号</span><button type="button" :disabled="page <= 1" @click="page--"><ChevronLeft :size="16" />上一页</button><span>{{ page }} / {{ pageCount }}</span><button type="button" :disabled="page >= pageCount" @click="page++">下一页<ChevronRight :size="16" /></button></footer>
    </template>
    <slot v-else-if="tab === 'requests'" />
    <template v-else>
      <button type="button" :disabled="auditLoading || saving" @click="loadAudit"><RefreshCw :size="16" :class="{ spin: auditLoading }" />刷新记录</button>
      <div class="table-wrap"><table><thead><tr><th>时间</th><th>操作人</th><th>操作</th><th>账号及变更</th><th>结果</th></tr></thead>
        <tbody><tr v-for="row in audits" :key="row.audit_id"><td>{{ formatTime(row.updated_at) }}</td><td>{{ row.actor_name || '管理员' }}</td><td>{{ actionLabel(row.action) }}</td><td><template v-if="row.metadata?.impersonation">代办账号：{{ row.metadata.impersonation.target_name }}<div v-if="row.metadata.path">{{ row.metadata.method }} {{ row.metadata.path }}</div></template><template v-else-if="row.action === 'password' || row.action === 'delete'">{{ row.metadata?.name }}</template><div v-for="(change, i) in row.metadata?.changes || []" :key="i">{{ change.name }}：{{ scopesLabel(change.before?.scopes || []) }} → {{ scopesLabel(change.after?.scopes || []) }}；{{ change.after?.enabled === false ? '停用' : change.after?.role === 'admin' ? '管理员' : '普通用户' }}<small v-for="detail in auditModuleChanges(change)" :key="detail" class="audit-module-change">{{ detail }}</small></div></td><td>{{ statusLabel(row.status) }}</td></tr><tr v-if="!audits.length"><td colspan="5" class="empty">暂无变更记录</td></tr></tbody></table></div>
    </template>
    <Teleport to="body"><div style="--cf-z-confirm:5100" data-v2-inline-feedback>
      <ConfirmDialog :open="!!impersonationTarget" tone="warning" kicker="管理员临时代办" :title="`临时以${impersonationTarget?.name||''}身份办理？`" message="临时代登录有效期20分钟，可查看及办理已开放的业务，所有操作记录真实管理员。" :details="['仅限同级或低级账号，且其楼栋、模块均须在你的授权范围内。不能代签、代审批、代答题、修改账号权限或读取私人聊天。','确认后将整页进入当前版本首页，当前页面未提交的填写不会保留。']" confirm-label="确认临时代登录" @resolve="confirmImpersonation" />
      <ConfirmDialog v-bind="confirmation" @resolve="resolveConfirmation" />
    </div></Teleport>
    <Teleport to="body">
      <UiTransition name="ui-overlay">
        <div v-if="bulkOpen" class="account-overlay" @click.self="closeBulkModules">
          <section ref="bulkEditor" class="account-editor account-bulk-editor" data-v2-inline-feedback role="dialog" aria-modal="true" aria-labelledby="account-bulk-title" tabindex="-1">
            <header><div><h2 id="account-bulk-title">{{ grantByModule ? '按功能授权' : '批量设置模块' }}</h2><span class="muted">已选 {{ bulkPeople.length }} 人 · {{ bulkPreview ? '提交前预览' : '选择授权范围' }}</span></div><button type="button" class="icon" aria-label="关闭批量模块设置" :disabled="saving" @click="closeBulkModules"><X :size="20" /></button></header>
            <div class="account-bulk-body">
              <p v-if="bulkError" class="error" role="alert">{{ bulkError }}</p>
              <p v-if="selectionNotice" class="warning" role="status">{{ selectionNotice }}</p>
              <div v-show="!grantByModule || !bulkPreview" :class="{ 'account-grant-layout': grantByModule }">
                <div class="account-grant-picker">
                  <fieldset v-if="!grantByModule" class="account-bulk-mode" :disabled="saving || loading"><legend>模块操作</legend><label class="check"><input v-model="bulkMode" type="radio" value="add" name="account-module-mode" />添加模块</label><label class="check"><input v-model="bulkMode" type="radio" value="remove" name="account-module-mode" />移除模块</label></fieldset>
                  <div class="grant-actions"><strong>授权功能</strong><small role="status">已选 {{ bulkModules.length }} 项</small>
                    <button type="button" :disabled="saving || loading || selectableModuleIds.every(id => bulkModules.includes(id))" @click="selectBulkGroup(selectableModuleIds, true)">全选功能</button>
                    <button type="button" :disabled="saving || loading || !bulkModules.length" @click="bulkModules = []">清空功能</button></div>
                  <div class="module-groups" role="group" aria-label="授权功能">
                    <fieldset v-for="group in bulkModuleGroups" :key="group.label" class="module-group" :disabled="saving || loading"><legend><label class="check"><input type="checkbox" :aria-label="`选择${group.label}全部模块`" :checked="group.selectable.length > 0 && group.selectedCount === group.selectable.length" :indeterminate="group.selectedCount > 0 && group.selectedCount < group.selectable.length" :disabled="!group.selectable.length" @change="selectBulkGroup(group.selectable.map(option => option.value), ($event.target as HTMLInputElement).checked)" />{{ group.label }}</label></legend>
                      <div class="module-options"><label v-for="mod in group.options" :key="mod.value" class="check" :class="{ granted: bulkModules.includes(mod.value) }"><input v-model="bulkModules" type="checkbox" :value="mod.value" :disabled="!selectableModuleIds.includes(mod.value)" /><span>{{ mod.label }}<small v-if="mod.includes">含 {{ mod.includes }}</small></span></label></div>
                    </fieldset>
                  </div>
                  <p v-if="!grantByModule && bulkMode === 'add' && selectedAccounts.some(item => item.level === 'L4')" class="muted">所选人员含 L4，不能添加账号与权限模块。</p>
                </div>
                <div v-if="grantByModule" class="account-grant-picker">
                  <strong>授权人员</strong>
                  <div class="grant-filters"><input v-model.trim="grantSearch" type="search" aria-label="筛选授权人员" placeholder="姓名、工号或岗位" />
                    <select v-model="grantScope" aria-label="按楼栋筛选授权人员"><option value="">全部楼栋</option><option v-for="opt in ownScopeOptions" :key="opt.value" :value="opt.value">{{ opt.label }}</option></select>
                    <select v-model="grantPosition" aria-label="按职位筛选授权人员"><option value="">全部职位</option><optgroup label="岗位分类"><option v-for="opt in categoryOptions" :key="opt.value" :value="`category:${opt.value}`">{{ opt.label }}</option></optgroup><optgroup v-if="grantPositions.length" label="原岗位"><option v-for="position in grantPositions" :key="position" :value="`position:${position}`">{{ position }}</option></optgroup></select></div>
                  <div class="grant-actions"><small role="status">匹配 {{ grantCandidates.length }} 人 · 已选 {{ grantIds.size }} 人<span v-if="hiddenGrantCount">（含筛选外 {{ hiddenGrantCount }} 人）</span></small>
                    <button type="button" :disabled="!canToggleGrantMatches" @click="toggleGrantMatches">{{ allGrantMatchesSelected ? '取消本次全选' : '全选筛选结果' }}</button>
                    <button v-if="grantSearch || grantScope || grantPosition" type="button" @click="clearGrantFilters">清除筛选</button>
                    <button type="button" :disabled="saving || loading || !grantIds.size" @click="grantIds.clear()">清空人员</button></div>
                  <p v-if="grantLimitExceeded" class="warning">每批最多 300 人，请缩小楼栋或职位范围。</p>
                  <p v-if="grantCandidates.length && !bulkModules.length" class="muted">选择授权功能后即可勾选人员。</p>
                  <div class="account-grant-people" role="group" aria-label="可授权人员">
                    <label v-for="item in grantCandidates" :key="item.id" class="check">
                      <input type="checkbox" :checked="grantIds.has(item.id)" :disabled="saving || loading || !grantAdditions.has(item.id) || (!grantIds.has(item.id) && grantIds.size >= 300)" @change="selectGrantAccount(item.id, ($event.target as HTMLInputElement).checked)" />
                      {{ item.name }} · {{ scopesLabel(item.own_scopes) }} · {{ item.position || categoryLabel(item.category) }}
                      <small v-if="bulkModules.length && !grantAdditions.has(item.id)" class="muted">所选功能无可新增</small>
                    </label>
                    <p v-if="!grantCandidates.length" class="muted">没有符合筛选条件的可管理人员。</p>
                  </div>
                </div>
              </div>
              <section v-show="!grantByModule || bulkPreview" ref="bulkSummary" class="account-bulk-preview" aria-label="模块操作预览" tabindex="-1">
                <h3>{{ bulkMode === 'add' ? '添加' : '移除' }}：{{ moduleLabel(bulkModules) }}</h3>
                <p class="muted">仅调整指定模块；其他模块、级别、角色、楼栋、启用状态、密码、签名及历史记录保留。</p>
                <ul aria-label="所选人员"><li v-for="item in bulkPeople" :key="item.id"><span>{{ item.name }}<small>{{ item.employee_no || item.open_id }} · {{ levelLabel(item.level) }}</small><small v-if="grantByModule && bulkPreview">新增 {{ moduleLabel(grantAdditions.get(item.id)) }}</small></span><span v-if="bulkPreview" class="muted">{{ moduleDelta(item) }} 项变更</span></li></ul>
              </section>
            </div>
            <footer class="editor-footer"><button v-if="bulkNeedsRefresh" type="button" :disabled="loading || saving" @click="load(true)"><RefreshCw :size="16" />刷新账号</button><button v-if="grantByModule && bulkPreview" type="button" :disabled="saving" @click="bulkPreview=null">返回修改</button><button type="button" :disabled="saving" @click="closeBulkModules">取消</button><button v-if="bulkPreview" type="button" class="primary" :disabled="saving || loading || bulkNeedsRefresh" @click="saveBulkModules"><Save :size="16" />{{ saving ? '正在提交' : `确认提交 ${bulkPreview.length} 人` }}</button><button v-else type="button" class="primary" :disabled="saving || loading || bulkNeedsRefresh || !bulkPeople.length || !bulkModules.length" @click="previewBulkModules">预览变更<ChevronRight :size="16" /></button></footer>
          </section>
        </div>
      </UiTransition>
    </Teleport>
    <Teleport to="body">
      <UiTransition name="ui-overlay">
        <div v-if="draft" class="account-overlay" @click.self="closeEditor">
          <section ref="editor" class="account-editor" role="dialog" aria-modal="true" aria-labelledby="account-editor-title" tabindex="-1">
            <header><div><h2 id="account-editor-title">{{ draft?.name }}</h2><span class="muted">{{ draft ? kinds[draft.kind] : '' }}</span></div><button type="button" class="icon" aria-label="关闭账号详情" :disabled="saving" @click="closeEditor"><X :size="20" /></button></header>
            <p v-if="editorError" class="error" role="alert">{{ editorError }}</p>
            <p v-if="notice" class="success" role="status">{{ notice }}</p>
            <div v-if="draft" class="editor-body" :class="{ 'access-readonly': !canChooseAccess(draft) }">
              <dl><template v-if="myLevel !== 'L2'"><dt>工号</dt><dd>{{ draft.employee_no || '未填写' }}</dd></template><dt>所属楼栋</dt><dd>{{ scopesLabel(draft.own_scopes) }}</dd><dt>权限级别</dt><dd>{{ levelLabel(draft.level) }}</dd><dt>角色</dt><dd>{{ draft.role === 'admin' ? '管理员' : '普通用户' }}</dd><dt>可访问楼栋</dt><dd>{{ scopesLabel(draft.scopes) }}</dd><dt>可用模块</dt><dd :title="moduleLabel(draft.modules)">{{ (draft.modules || []).length }} 项</dd><dt>登录方式</dt><dd>{{ draft.kind === 'external' ? '姓名密码登录' : '飞书登录' }}</dd><dt>OpenID</dt><dd class="identity">{{ draft.open_id || '未关联' }}</dd></dl>
              <p v-if="draft.blocked_reason" class="warning">{{ draft.blocked_reason }}</p>
              <fieldset class="account-state" :disabled="saving || !canEdit(draft)"><legend>账号状态</legend>
                <label class="check"><input v-model="draft.enabled" type="checkbox" />启用登录</label>
                <p v-if="!canEdit(draft)" class="warning">当前账号仅可查看此人员信息，同级或上级账号不能修改；本人权限需向上级申请。</p>
                <button type="button" class="primary" @click="saveEnabled"><Save :size="16" />{{ saving ? '正在保存' : '保存启用状态' }}</button>
              </fieldset>
              <fieldset v-if="canChooseAccess(draft)" class="account-access" :disabled="saving"><legend>访问权限</legend>
                <p class="muted">此处设置的级别、岗位、楼栋与模块会覆盖HR默认授权。</p>
                <label><span>权限级别</span>
                  <select v-model="draft.level" aria-label="权限级别" @change="changeLevel">
                    <option v-for="opt in accessLevelOptions" :key="opt.value" :value="opt.value" :disabled="opt.disabled">{{ opt.label }}</option>
                  </select>
                </label>
                <label><span>岗位分类</span>
                  <select v-model="draft.category" aria-label="岗位分类" :disabled="!canSaveAccess(draft)">
                    <option v-for="opt in accessCategoryOptions" :key="opt.value" :value="opt.value">{{ opt.label }}</option>
                  </select>
                </label>
                <fieldset class="check-group" :disabled="!canSaveAccess(draft) || ['L0', 'L1'].includes(draft.level || '')"><legend>可访问楼栋（多选）</legend>
                  <label class="check" v-for="scope in accessScopeOptions" :key="scope.value">
                    <input type="checkbox" :value="scope.value" v-model="draft.scopes" />{{ scope.label }}
                  </label>
                </fieldset>
                <div class="module-groups">
                  <fieldset v-for="group in catalogModuleGroups" :key="group.label" class="module-group" :disabled="!canSaveAccess(draft)"><legend>{{ group.label }}</legend>
                    <div class="module-options"><label class="check" v-for="mod in group.options" :key="mod.value" :class="{ granted: draft.modules?.includes(mod.value) }">
                      <input type="checkbox" :value="mod.value" v-model="draft.modules" :disabled="!actorModules.includes(mod.value) || !grantableModule(mod.value,draft.level)" /><span>{{ mod.label }}<small v-if="mod.includes">含 {{ mod.includes }}</small></span>
                    </label></div>
                  </fieldset>
                </div>
              </fieldset>
              <form v-if="draft.can_set_password" class="account-password" @submit.prevent="savePassword">
                <fieldset :disabled="saving"><legend>修改灯塔登录密码</legend><p class="muted">{{ draft.password_set ? '密码已设置' : '尚未设置正式密码' }} · 保存后该人员需重新登录</p>
                  <label for="admin-account-new-password">新密码</label><input id="admin-account-new-password" v-model="newPassword" type="password" autocomplete="new-password" minlength="8" maxlength="128" required />
                  <label for="admin-account-confirm-password">再次输入新密码</label><input id="admin-account-confirm-password" v-model="confirmPassword" type="password" autocomplete="new-password" minlength="8" maxlength="128" required />
                  <button type="submit" class="primary"><KeyRound :size="16" />{{ saving ? '正在保存' : '确认修改密码' }}</button>
                </fieldset>
              </form>
              <p v-else-if="canEdit(draft) || draft.kind === 'vnet' || draft.kind === 'duty'" class="muted">{{ draft.kind === 'vnet' || draft.kind === 'duty' ? '飞书账号密码请在飞书中修改。' : '该账号未关联可使用密码登录的在岗人员。' }}</p>
              <AccountSignature v-if="draft.open_id && draft.can_access_signature !== false && actorModules.includes('signatures') && draft.kind !== 'duty'" :key="draft.open_id" :open-id="draft.open_id" class="account-signature-editor" />
            </div>
            <footer class="editor-footer"><span class="muted">{{ (draft?.modules || []).length }} 项模块权限</span><button v-if="draft?.can_impersonate" class="impersonate-action" type="button" data-v2-navigation :disabled="saving" @click="requestImpersonation(draft)"><UserRoundCog :size="15" />临时代登录</button><button type="button" :disabled="saving" @click="closeEditor">关闭</button><button v-if="draft && canChooseAccess(draft)" type="button" class="primary" :disabled="saving || !canSaveAccess(draft)" @click="saveAccess"><Save :size="16" />{{ saving ? '正在保存' : '保存权限' }}</button></footer>
          </section>
        </div>
      </UiTransition>
    </Teleport>
  </section>
</template>

<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import { ChevronLeft, ChevronRight, KeyRound, RefreshCw, Save, Search, Settings2, Trash2, UserRoundCog, X } from 'lucide-vue-next';
import { invalidateReadCache, requestJson, type Dict } from '../api/client';
import { notifyAccountGrantsChanged } from '../api/modulePermissions';
import { cachedRead, readCacheGeneration, readCacheKey, saveRead } from '../api/readCache';
import { acquireModal } from '../modalState';
import { usePageConfirmation } from '../usePageConfirmation';
import AccountSignature from './AccountSignature.vue';
import ConfirmDialog from './ConfirmDialog.vue';
import { finishImpersonation } from './ImpersonationBanner.vue';
type Account = { id: string; record_id: string; open_id: string; name: string; employee_no: string; kind: string; account_nature: string; position: string; position_category?: string; category: string; own_scopes: string[]; scopes: string[]; role: string; enabled: boolean; authorized: boolean; locked: boolean; blocked_reason: string; can_set_password: boolean; password_set: boolean; revision: string; last_login?: number; level?: string; can_edit?: boolean; can_delete?: boolean; modules?: string[]; can_edit_access?: boolean; can_grant_l0?: boolean; home_scope?: string; can_impersonate?: boolean; can_access_signature?: boolean; is_self?: boolean };
type ModuleChange = Pick<Account, 'id' | 'revision' | 'enabled'> & ({ modules: string[] } | { add_modules: string[] });
type ModuleOption = { value: string; label: string; group?: string; includes?: string; admin_only?: boolean };
const props = defineProps<{ pendingCount: number; permissions: Dict[] }>();
const emit = defineEmits<{ changed: [] }>();
const { confirmation, requestConfirmation, resolveConfirmation } = usePageConfirmation();
const kinds: Record<string, string> = { vnet: 'VNET人员', external: '非VNET人员', duty: '值班账号', legacy: '历史账号', unknown: '类型待核对' };
const levelLabels: Record<string, string> = { L0: 'L0 超级管理员', L1: 'L1 跨楼超级管理员', L2: 'L2 工程师编辑', L3: 'L3 楼栋主管', L4: 'L4 普通账号' };
function levelLabel(level?: string) { return level ? levelLabels[level] || level : '未分级'; }
const policy = ref<Dict>({});
const myLevel = computed(() => String(policy.value.level || ''));
const tabs = computed(() => {
  const level = myLevel.value;
  if (level === 'L2') return [{ value: 'accounts', label: '账号列表' }];
  const list = [{ value: 'accounts', label: '账号列表' }];
  if (level !== 'L3') list.push({ value: 'requests', label: '权限申请' });
  list.push({ value: 'audit', label: '变更记录' });
  return list;
});
const tab = ref('accounts'), items = ref<Account[]>([]), scopeOptions = ref<{value: string; label: string}[]>([]), categoryOptions = ref<{value: string; label: string}[]>([]), moduleOptions = ref<ModuleOption[]>([]), levelOptions = ref<{value: string; label: string}[]>([]);
const search = ref(''), kind = ref(''), building = ref(''), state = ref(''), category = ref(''), page = ref(1);
const loading = ref(false), saving = ref(false), error = ref(''), notice = ref(''), warning = ref(''), loadedAt = ref(0);
const draft = ref<Account | null>(null), editor = ref<HTMLElement | null>(null);
const editorError = ref(''), newPassword = ref(''), confirmPassword = ref('');
const impersonationTarget=ref<Account|null>(null);
function requestImpersonation(item:Account){if(!saving.value&&!loading.value&&item.can_impersonate===true)impersonationTarget.value=item;}
async function confirmImpersonation(confirmed:boolean){
  const item=impersonationTarget.value;impersonationTarget.value=null;
  if(!confirmed||!item||saving.value||items.value.find(value=>value.id===item.id)?.can_impersonate!==true)return;
  saving.value=true;error.value='';
  try{const data=await requestJson(`/api/auth/accounts/${encodeURIComponent(item.id)}/impersonate`,{method:'POST',body:'{}',signal:abort.signal});if(!abort.signal.aborted)await finishImpersonation(data,false,async()=>{saving.value=false;draft.value=null;newPassword.value='';confirmPassword.value='';await nextTick();});}
  catch(e:any){if(!abort.signal.aborted){const text=e.message||'临时代登录未完成，请重试。';if(draft.value)editorError.value=text;else error.value=text;}}
  finally{if(!abort.signal.aborted)saving.value=false;}
}
const audits = ref<Dict[]>([]), auditLoading = ref(false);
let modal: ReturnType<typeof acquireModal> | null = null;
const abort = new AbortController();
let directoryCheck:ReturnType<typeof setTimeout>|undefined;
const directorySyncing=ref(false);
const ownScopeOptions = computed(() => scopeOptions.value.filter(x => !['ALL', 'CAMPUS'].includes(x.value)));
const baseFiltered = computed(() => items.value.filter(x => (!search.value || `${x.name} ${x.employee_no} ${x.position}`.toLowerCase().includes(search.value.toLowerCase()))
  && (!kind.value || x.kind === kind.value) && (!building.value || x.own_scopes.includes(building.value))
  && (!state.value || (state.value === 'admin' ? x.role === 'admin' : state.value === 'blocked' ? !!x.blocked_reason : state.value === 'disabled' ? !x.enabled : state.value === 'pending' ? !x.scopes.length && x.enabled && !x.blocked_reason : x.enabled && !!x.scopes.length && !x.blocked_reason))));
const filtered = computed(() => category.value ? baseFiltered.value.filter(x => x.category === category.value) : baseFiltered.value);
const categoryTabs = computed(() => {
  const counts = new Map<string, number>();
  for (const item of baseFiltered.value) counts.set(item.category, (counts.get(item.category) || 0) + 1);
  const all = { value: '', label: '全部', count: baseFiltered.value.length };
  // Keep the server-declared category order stable: never filter out zero-count
  // categories and never reorder by count, so tabs do not move/hide while
  // searching and the selected category cannot disappear.
  const options = categoryOptions.value.map(option => ({ ...option, count: counts.get(option.value) || 0 }));
  return [all, ...options];
});
function categoryLabel(value: string) { return categoryOptions.value.find(x => x.value === value)?.label || value || '待分类'; }
const pageSize = 30;
const pageCount = computed(() => Math.max(1, Math.ceil(filtered.value.length / pageSize)));
const pageItems = computed(() => filtered.value.slice((page.value - 1) * pageSize, page.value * pageSize));
function canEdit(item: Account) { return item.can_edit === true; }
// Access grants (level/category/scopes/modules) are governed by the backend's
// per-account `can_edit_access` flag, which already incorporates `can_edit`.
function canEditAccess(item: Account) { return item.can_edit_access === true; }
function canChooseAccess(item: Account) { return canEditAccess(item) || item.can_grant_l0 === true; }
function canSaveAccess(item: Account) { return canEditAccess(item) || (item.can_grant_l0 === true && item.level === 'L0'); }
const actorModules = computed(() => Array.isArray(policy.value?.modules) ? policy.value.modules as string[] : []);
const selectedIds = ref(new Set<string>()), selectionNotice = ref('');
const selectedAccounts = computed(() => items.value.filter(item => selectedIds.value.has(item.id)));
const pageSelectable = computed(() => pageItems.value.filter(canSelectModules));
const filteredSelectable = computed(() => filtered.value.filter(canSelectModules));
const bulkOpen = ref(false), bulkEditor = ref<HTMLElement | null>(null), bulkMode = ref('add');
const bulkSummary = ref<HTMLElement | null>(null);
const bulkModules = ref<string[]>([]), bulkPreview = ref<ModuleChange[] | null>(null), bulkError = ref(''), bulkNeedsRefresh = ref(false);
const grantByModule = ref(false), grantSearch = ref(''), grantScope = ref(''), grantPosition = ref(''), grantIds = ref(new Set<string>());
const bulkPeople = computed(() => grantByModule.value ? items.value.filter(item => grantIds.value.has(item.id)) : selectedAccounts.value);
const grantablePeople = computed(() => items.value.filter(item => item.authorized && canSelectModules(item)));
const grantPositions = computed(() => [...new Set(grantablePeople.value.map(item => item.position?.trim()).filter(Boolean))]
  .sort((a,b) => a.localeCompare(b, 'zh-CN')));
const grantAdditions = computed(() => {
  const changes = new Map<string, string[]>();
  if (!grantByModule.value || !bulkModules.value.length) return changes;
  for (const item of grantablePeople.value) {
    const modules = bulkModules.value.filter(module => !item.modules?.includes(module) && grantableModule(module, item.level));
    if (modules.length) changes.set(item.id, modules);
  }
  return changes;
});
const grantCandidates = computed(() => {
  const query = grantSearch.value.toLowerCase();
  return grantablePeople.value.filter(item => (!grantScope.value || item.own_scopes.includes(grantScope.value)) &&
    (!grantPosition.value || grantPosition.value === `category:${item.category}` ||
      (item.position_category && grantPosition.value === `category:${item.position_category}`) ||
      grantPosition.value === `position:${item.position?.trim()}`) &&
    (!query || `${item.name} ${item.employee_no || ''} ${item.position || ''} ${scopesLabel(item.own_scopes)} ${categoryLabel(item.category)}`.toLowerCase().includes(query)));
});
const selectableGrantCandidates = computed(() => grantCandidates.value.filter(item => grantAdditions.value.has(item.id)));
const grantMatches = computed(() => selectableGrantCandidates.value.filter(item => !grantIds.value.has(item.id)));
const allGrantMatchesSelected = computed(() => selectableGrantCandidates.value.length > 0 && !grantMatches.value.length);
const hiddenGrantCount = computed(() => grantIds.value.size - (selectableGrantCandidates.value.length - grantMatches.value.length));
const grantLimitExceeded = computed(() => grantMatches.value.length + grantIds.value.size > 300);
const canToggleGrantMatches = computed(() => !saving.value && !loading.value && selectableGrantCandidates.value.length > 0 && !grantLimitExceeded.value);
function toggleGrantMatches() {
  if (!canToggleGrantMatches.value) return;
  const next = new Set(grantIds.value);
  for (const item of selectableGrantCandidates.value) {
    if (allGrantMatchesSelected.value) next.delete(item.id);
    else next.add(item.id);
  }
  grantIds.value = next;
}
function selectGrantAccount(id: string, checked: boolean) {
  if (saving.value || loading.value || (checked && (grantIds.value.size >= 300 || !grantAdditions.value.has(id)))) return;
  if (checked) grantIds.value.add(id); else grantIds.value.delete(id);
}
function grantableModule(module: string, level?: string) {
  return !(module==='accounts' && level==='L4') && (!moduleOptions.value.find(option=>option.value===module)?.admin_only || level==='L0' || level==='L1');
}
function canSelectModules(item: Account) {
  // Disabled profiles expose effective [] instead of saved modules; merging would lose grants.
  return canEditAccess(item) && item.enabled && !!item.open_id && !item.is_self && item.open_id !== policy.value.open_id && !item.locked && !item.blocked_reason;
}
function selectModuleAccount(item: Account, checked: boolean) {
  if (saving.value || loading.value || !canSelectModules(item)) return;
  if (checked && selectedIds.value.size >= 300) return;
  const next = new Set(selectedIds.value);
  if (checked) next.add(item.id); else next.delete(item.id);
  selectedIds.value = next;
}
function selectModulePage(checked: boolean) {
  selectModuleAccounts(pageSelectable.value, checked);
}
function selectAllFilteredAccounts() {
  selectModuleAccounts(filteredSelectable.value, true);
}
function selectModuleAccounts(accounts: Account[], checked: boolean) {
  if (saving.value || loading.value) return;
  const next = new Set(selectedIds.value);
  if (checked && next.size + accounts.filter(item => !next.has(item.id)).length > 300) {
    selectionNotice.value = '最多同时设置 300 人，请缩小筛选范围或清空部分选择。'; return;
  }
  for (const item of accounts) { if (checked) next.add(item.id); else next.delete(item.id); }
  selectedIds.value = next;
  selectionNotice.value = '';
}
function openBulkModules() {
  if (saving.value || loading.value || !selectedAccounts.value.length) return;
  grantByModule.value = false;
  resetBulk();
}
function openGrantByModule() {
  if (saving.value || loading.value || !items.value.some(canSelectModules)) return;
  grantByModule.value = true; clearGrantFilters(); grantIds.value.clear();
  resetBulk();
}
function clearGrantFilters() {
  grantSearch.value = ''; grantScope.value = ''; grantPosition.value = '';
}
function resetBulk() {
  bulkMode.value = 'add'; bulkModules.value = []; bulkPreview.value = null; bulkError.value = ''; bulkNeedsRefresh.value = false;
  notice.value = ''; bulkOpen.value = true;
}
function closeBulkModules() { if (!saving.value) bulkOpen.value = false; }
function selectBulkGroup(modules: string[], checked: boolean) {
  if (saving.value || loading.value) return;
  bulkModules.value = checked ? [...new Set([...bulkModules.value, ...modules])] : bulkModules.value.filter(module => !modules.includes(module));
}
function moduleDelta(item: Account) {
  const change = bulkPreview.value?.find(change => change.id === item.id);
  if (!change) return 0;
  if ('add_modules' in change) return change.add_modules.length;
  const final = change.modules;
  const current = item.modules || [];
  return final.filter(module => !current.includes(module)).length + current.filter(module => !final.includes(module)).length;
}
function previewBulkModules() {
  bulkPreview.value = null; bulkError.value = '';
  if (saving.value || loading.value || bulkNeedsRefresh.value) return;
  const people = bulkPeople.value, modules = bulkModules.value;
  const ids = grantByModule.value ? grantIds.value : selectedIds.value;
  if (!people.length || people.length > 300 || people.length !== ids.size || people.some(item => !(grantByModule.value ? grantAdditions.value.has(item.id) : canSelectModules(item)))) {
    bulkError.value = '请选择 1 至 300 名可管理人员；人员权限变化后请刷新重试。'; return;
  }
  if (!modules.length || modules.some(module => !accessModuleOptions.value.some(option => option.value === module))) {
    bulkError.value = '请选择本人拥有权限的模块。'; return;
  }
  if (grantByModule.value) {
    bulkPreview.value = people.map(item => ({ id: item.id, revision: item.revision, enabled: true, add_modules: grantAdditions.value.get(item.id)! }));
    void nextTick(() => bulkSummary.value?.focus());
    return;
  }
  const changes = people.map(item => ({ id: item.id, revision: item.revision, enabled: item.enabled,
    modules: bulkMode.value === 'add' ? [...new Set([...(item.modules || []), ...modules])] : (item.modules || []).filter(module => !modules.includes(module)) }));
  const invalid = changes.find((change, index) => change.modules.some(module => !actorModules.value.includes(module) || !grantableModule(module, people[index].level)));
  if (invalid) { bulkError.value = `${people.find(item => item.id === invalid.id)?.name}的模块权限超出可设置范围，请交由上级处理；未删除其他模块。`; return; }
  if (changes.every((change, index) => JSON.stringify(change.modules) === JSON.stringify(people[index].modules || []))) {
    bulkError.value = '所选账号已符合此模块设置，无需提交。'; return;
  }
  bulkPreview.value = changes;
  void nextTick(() => bulkSummary.value?.focus());
}
async function saveBulkModules() {
  if (saving.value || loading.value || bulkNeedsRefresh.value || !bulkPreview.value) return;
  const changes = bulkPreview.value;
  saving.value = true; bulkError.value = ''; notice.value = '';
  try {
    const result = await requestJson('/api/auth/accounts/permissions', { method: 'POST', body: JSON.stringify({ changes }), signal: abort.signal });
    if (result.changed !== changes.length) throw new Error('服务未确认全部账号保存成功，请刷新核对结果。');
    notice.value = `已为 ${changes.length} 人${bulkMode.value === 'add' ? '添加' : '移除'}指定模块`;
    bulkOpen.value = false; bulkPreview.value = null;
    notifyAccountGrantsChanged(); await load(); emit('changed');
  } catch (e: any) {
    if (!abort.signal.aborted) {
      bulkError.value = `${e.message || '模块设置未完成'} 未确认整批成功，选择已保留。若有版本冲突，请刷新账号后重新预览。`;
      bulkPreview.value = null; bulkNeedsRefresh.value = true;
    }
  } finally { saving.value = false; }
}
watch([bulkMode, bulkModules, selectedIds, grantIds], () => { bulkPreview.value = null; }, { deep: true });
watch(bulkModules, () => {
  if (!grantByModule.value) return;
  const kept = [...grantIds.value].filter(id => grantAdditions.value.has(id));
  if (kept.length !== grantIds.value.size) {
    grantIds.value = new Set(kept);
    if (!bulkNeedsRefresh.value) bulkError.value = '已移除无可新增模块的已选人员，请核对名单。';
  }
});
watch([bulkMode, selectedAccounts], () => {
  if (!grantByModule.value && bulkMode.value === 'add') bulkModules.value = bulkModules.value.filter(module => selectedAccounts.value.every(item=>grantableModule(module,item.level)));
});
const isSuperAdmin = computed(() => ['L0', 'L1'].includes(myLevel.value));
const accessLevelOptions = computed(() => {
  const options = levelOptions.value.filter(option => !draft.value || canEditAccess(draft.value) || option.value === 'L0')
    .map(option => ({ ...option, disabled: false }));
  const current = draft.value?.level;
  if (current && !options.some(option => option.value === current)) {
    return [{ value: current, label: `${levelLabel(current)}（当前）`, disabled: true }, ...options];
  }
  return options;
});
const accessCategoryOptions = computed(() => categoryOptions.value.filter(option =>
  !draft.value || canEditAccess(draft.value) || option.value === 'engineer'));
const accessModuleOptions = computed(() => moduleOptions.value.filter(option => actorModules.value.includes(option.value)));
const catalogModuleGroups = computed(() => ['业务管理', '通告办理', '协作与资料', '系统管理', '功能模块'].map(label => ({ label, options: moduleOptions.value.filter(option => (option.group || '功能模块') === label) })).filter(group => group.options.length));
const moduleGroups = computed(() => catalogModuleGroups.value.map(group => ({
  ...group, options: group.options.filter(option => actorModules.value.includes(option.value)),
})).filter(group => group.options.length));
const bulkModuleGroups = computed(() => moduleGroups.value.map(group => {
  const selectable = group.options.filter(option => grantByModule.value || bulkMode.value !== 'add' || selectedAccounts.value.every(item=>grantableModule(option.value,item.level)));
  return { ...group, selectable, selectedCount: selectable.filter(option => bulkModules.value.includes(option.value)).length };
}));
const selectableModuleIds = computed(() => bulkModuleGroups.value.flatMap(group => group.selectable.map(option => option.value)));
const accessScopeOptions = computed(() => {
  const options = scopeOptions.value;
  if (!draft.value) return options;
  if (isSuperAdmin.value) return options;
  if (draft.value.level === 'L0') {
    const allowed = new Set(policy.value.scope_rules || []);
    return options.filter(option => allowed.has(option.value));
  }
  const allowed = new Set(policy.value.scope_rules || []);
  return options.filter(option => allowed.has(option.value));
});

function modulesForLevel(level?: string): string[] {
  return accessModuleOptions.value.filter(option => grantableModule(option.value, level)
    && (option.value !== 'dingtalk_sync' || level === 'L0' || level === 'L1')).map(option => option.value);
}
function scopesForLevel(level?: string): string[] {
  const d = draft.value;
  if (!d) return [];
  if (['L0', 'L1'].includes(level || '')) return accessScopeOptions.value.map(option => option.value);
  const own = new Set([...(d.own_scopes || []), ...(d.home_scope ? [d.home_scope] : [])]);
  return accessScopeOptions.value.filter(option => own.has(option.value)).map(option => option.value);
}
function roleForLevel(level?: string): string {
  return ['L0', 'L1'].includes(level || '') ? 'admin' : 'building';
}

// Snapshot of the opened account's access fields so a rejected save can restore
// the old (server-reported) role/modules instead of leaving an incompatible draft.
let draftOriginal: Pick<Account, 'level' | 'category' | 'scopes' | 'modules' | 'role'> | null = null;

function moduleLabel(modules?: string[]) {
  const list = Array.isArray(modules) ? modules : [];
  if (!list.length) return '未配置';
  return list.map(value => moduleOptions.value.find(option => option.value === value)?.label || value).join('、');
}
function auditModuleChanges(change: Dict): string[] {
  const before = change.before?.modules, after = change.after?.modules;
  if (!Array.isArray(before) || !Array.isArray(after)) return [];
  const added = after.filter(id => !before.includes(id));
  const removed = before.filter(id => !after.includes(id));
  return [...(added.length ? [`新增 ${moduleLabel(added)}`] : []), ...(removed.length ? [`移除 ${moduleLabel(removed)}`] : [])];
}
function actionLabel(action: string) { return ({password:'修改密码',delete:'撤销登录',permissions:'修改权限',impersonation_start:'进入代登录',impersonation_stop:'退出代登录',impersonation_request:'管理员代办请求'} as Record<string,string>)[action] || action; }
function statusLabel(status: string) { return status === 'request_finished' ? '请求已处理，以业务结果为准' : status === 'success' ? '成功' : status === 'failed' ? '未完成' : status === 'denied' ? '已拒绝' : '处理中'; }
function stateLabel(item: Account) { return item.blocked_reason ? '待核对' : !item.enabled ? '已停用' : item.scopes.length ? '已授权' : '未授权'; }
function scopesLabel(scopes: string[]) { return scopes.map(scope => scopeOptions.value.find(x => x.value === scope)?.label || scope).join('、') || '未配置'; }
function formatTime(timestamp?: number) { return timestamp ? new Date(timestamp * 1000).toLocaleString('zh-CN', { hour12: false }) : '暂无记录'; }
const accountsPath = '/api/auth/accounts';
async function load(refresh = false, reuse = false) {
  if (loading.value) return;
  clearTimeout(directoryCheck);
  loading.value = true; error.value = '';
  try {
    const key = readCacheKey(accountsPath, location.origin);
    const generation = readCacheGeneration();
    const cached = reuse ? cachedRead(key) : null;
    const useCached = !!cached && Date.now() - cached.at < 30_000;
    const data = useCached ? cached.data : await requestJson(accountsPath + (refresh ? '?refresh=true' : ''), {
      signal: abort.signal, cache: 'no-store',
    });
    if (abort.signal.aborted) return;
    if (!useCached && Array.isArray(data.items) && data.policy?.level && !data.directory_syncing && !data.warning)
      saveRead(key, data, generation);
    const previousSelection = selectedAccounts.value;
    const previousGrant = grantByModule.value && bulkOpen.value ? bulkPeople.value : [];
    items.value = data.items || []; scopeOptions.value = data.scope_options || []; categoryOptions.value = data.category_options || [];
    moduleOptions.value = data.module_options || []; levelOptions.value = data.level_options || [];
    policy.value = data.policy || {};
    if (bulkOpen.value) bulkModules.value = bulkModules.value.filter(module => selectableModuleIds.value.includes(module));
    loadedAt.value = data.loaded_at || 0; warning.value = data.warning || '';
    directorySyncing.value=Boolean(data.directory_syncing);
    if(directorySyncing.value)warning.value=items.value.length ? '正在后台同步人员，当前显示上次核验的名单。' : '正在同步人员目录。';
    const removed = previousSelection.filter(old => !items.value.some(item => item.id === old.id && item.open_id === old.open_id && canSelectModules(item)));
    if (removed.length) {
      selectedIds.value = new Set([...selectedIds.value].filter(id => !removed.some(item => item.id === id)));
      selectionNotice.value = `已移除不可管理、身份变化或已离开名单的 ${removed.length} 人：${removed.map(item => item.name).join('、')}；其余选择保留。`;
    } else if (previousSelection.length) selectionNotice.value = `已刷新账号，保留 ${selectedIds.value.size} 人选择，请重新预览模块操作。`;
    if (previousGrant.length) {
      grantIds.value = new Set(previousGrant.filter(old => items.value.some(item => item.id === old.id &&
        item.open_id === old.open_id && grantAdditions.value.has(item.id))).map(item => item.id));
      bulkError.value = previousGrant.length === grantIds.value.size ? '' : '已移除身份变化、已有权限或不可管理的账号，请核对后重新预览。';
    }
    bulkPreview.value = null; bulkNeedsRefresh.value = false;
    // Permission reload downgrade guard: switch stale tabs back to accounts and close a
    // stale editor when the acting profile no longer has access to the open target.
    const available = tabs.value.map(option => option.value);
    if (!available.includes(tab.value)) tab.value = 'accounts';
    if (draft.value) {
      const currentDraft = draft.value;
      const fresh = items.value.find(item => item.id === currentDraft.id);
      if (!fresh || !canEdit(fresh)) closeEditor();
    }
  } catch (e: any) {
    if (!abort.signal.aborted) {
      directorySyncing.value=false;
      error.value = e.message || '账号加载失败';
      if ([401,403].includes(e.status)) {
        invalidateReadCache();
        items.value=[]; policy.value={}; audits.value=[]; tab.value='accounts';
        selectedIds.value.clear(); grantIds.value.clear(); bulkPreview.value=null;
        bulkOpen.value=false; draft.value=null; impersonationTarget.value=null;
        newPassword.value=''; confirmPassword.value=''; draftOriginal=null; warning.value='';
      }
    }
  } finally { loading.value = false; }
}
watch([directorySyncing,loading,saving,draft,bulkOpen],()=>{
  clearTimeout(directoryCheck);
  if(directorySyncing.value&&!loading.value&&!saving.value&&!draft.value&&!bulkOpen.value)
    directoryCheck=setTimeout(()=>void load(),3500);
});
async function loadAudit() {
  auditLoading.value = true;
  try { audits.value = (await requestJson('/api/auth/accounts/audit', { signal: abort.signal })).items || []; }
  catch (e: any) { if (!abort.signal.aborted) error.value = e.message; }
  finally { auditLoading.value = false; }
}
function switchTab(value: string) { tab.value = value; if (value === 'audit') void loadAudit(); }
function openAccount(item: Account) {
  notice.value = ''; editorError.value = ''; newPassword.value = ''; confirmPassword.value = '';
  draft.value = { ...item, scopes: [...(item.scopes || item.own_scopes || [])], modules: [...(item.modules || [])] };
  draftOriginal = {
    level: item.level,
    category: item.category,
    scopes: [...(item.scopes || item.own_scopes || [])],
    modules: [...(item.modules || [])],
    role: item.role,
  };
}
function closeEditor() { if (saving.value) return; draft.value = null; draftOriginal = null; newPassword.value = ''; confirmPassword.value = ''; editorError.value = ''; }
function permissionChange(item: Account) { return { id: item.id, revision: item.revision, role: item.role, scopes: item.scopes, enabled: item.enabled }; }
function accessChange(item: Account) { return { id: item.id, revision: item.revision, role: item.role, scopes: item.scopes, enabled: item.enabled, level: item.level, category: item.category, modules: item.modules }; }
async function savePermissions(changes: ReturnType<typeof permissionChange>[]) {
  if (saving.value) return;
  saving.value = true; editorError.value = '';
  try {
    await requestJson('/api/auth/accounts/permissions', { method: 'POST', body: JSON.stringify({ changes }), signal: abort.signal });
    notice.value = `已保存 ${changes.length} 个账号的权限`;
    notifyAccountGrantsChanged(); saving.value = false; closeEditor(); await load(); emit('changed');
  } catch (e: any) {
    editorError.value = e.message || '权限保存失败';
    // A rejected save must keep the old (server-reported) role/modules rather than
    // leaving an incompatible level/provided combination on screen.
    if (draft.value && draftOriginal) {
      draft.value.level = draftOriginal.level;
      draft.value.category = draftOriginal.category;
      draft.value.scopes = [...draftOriginal.scopes];
      draft.value.modules = [...(draftOriginal.modules || [])];
      draft.value.role = draftOriginal.role;
    }
  }
  finally { saving.value = false; }
}
function saveEnabled() { if (draft.value) void savePermissions([{ ...permissionChange(draft.value), role: draftOriginal?.role || draft.value.role, scopes: [...(draftOriginal?.scopes || draft.value.scopes)] }]); }
function saveAccess() { if (draft.value && canSaveAccess(draft.value)) void savePermissions([accessChange(draft.value)]); }
async function deleteAccount(item: Account) {
  if (saving.value) return;
  const { id, revision, name: target } = item;
  const confirmed = await requestConfirmation({
    title: `撤销「${target}」的登录权限？`,
    message: '撤销后该人员将无法登录灯塔，人员资料、学习与业务历史记录会保留。',
    confirmLabel: '确认撤销',
    tone: 'danger'
  });
  if (!confirmed || saving.value || abort.signal.aborted) return;
  saving.value = true; error.value = '';
  try {
    await requestJson(`/api/auth/accounts/${encodeURIComponent(id)}`, { method: 'DELETE', signal: abort.signal, body: JSON.stringify({ revision }) });
    notice.value = `已撤销${target}的登录权限（历史记录保留）`;
    notifyAccountGrantsChanged(); await load(); emit('changed');
  } catch (e: any) { if (!abort.signal.aborted) error.value = e.message || '撤销登录权限未完成'; }
  finally { saving.value = false; }
}
async function savePassword() {
  if (!draft.value || saving.value) return;
  editorError.value = '';
  if (newPassword.value !== confirmPassword.value) { editorError.value = '两次输入的密码不一致'; return; }
  if (newPassword.value.trim().length < 8 || newPassword.value.length > 128) { editorError.value = '新密码须为8至128个字符'; return; }
  saving.value = true;
  try {
    await requestJson(`/api/auth/accounts/${encodeURIComponent(draft.value.record_id)}/password`, { method: 'POST', signal: abort.signal,
      body: JSON.stringify({ new_password: newPassword.value, confirm_password: confirmPassword.value }) });
    newPassword.value = ''; confirmPassword.value = ''; draft.value.password_set = true;
    notice.value = `已修改${draft.value.name}的灯塔登录密码，该人员需重新登录`; await load();
  } catch (e: any) { editorError.value = e.message || '密码修改未完成'; }
  finally { saving.value = false; }
}
function escape(event: KeyboardEvent) {
  const activeEditor = bulkOpen.value ? bulkEditor.value : editor.value;
  if (!modal?.isTop(event, activeEditor)) return;
  if (event.key === 'Escape') { event.stopImmediatePropagation(); if (bulkOpen.value) closeBulkModules(); else closeEditor(); }
  if (event.key === 'Tab') {
    const controls = Array.from(activeEditor?.querySelectorAll<HTMLElement>('button:not(:disabled), input:not(:disabled), select:not(:disabled)') || []).filter(control => !control.matches(':disabled'));
    const first = controls[0], last = controls[controls.length - 1];
    if (event.shiftKey && (document.activeElement === first || document.activeElement === activeEditor)) { event.preventDefault(); last?.focus(); }
    else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first?.focus(); }
  }
}
let modalTrigger: HTMLElement | null = null;
watch(() => !!draft.value || bulkOpen.value, async open => {
  if (open) { modalTrigger = document.activeElement as HTMLElement; modal = acquireModal(); await nextTick(); (bulkOpen.value ? bulkEditor.value : editor.value)?.focus(); }
  else { modal?.release(); modal = null; modalTrigger?.focus(); }
});
watch([search, kind, building, state, category], () => { page.value = 1; });
watch(pageCount, value => page.value = Math.min(page.value, value));
function changeLevel(): void {
  const d = draft.value;
  if (!d || !d.level) return;
  const level = d.level;
  d.role = roleForLevel(level);
  d.scopes = scopesForLevel(level);
  d.modules = modulesForLevel(level);
}
watch(() => JSON.stringify(props.permissions), () => { if (!saving.value) void load(); });
onMounted(() => { void load(false, true); window.addEventListener('keydown', escape, true); });
onBeforeUnmount(() => { clearTimeout(directoryCheck); abort.abort(); newPassword.value = ''; confirmPassword.value = ''; modal?.release(); window.removeEventListener('keydown', escape, true); });
</script>

<style scoped>
.accounts { display: grid; gap: 16px; color: #203650; }
.account-bulk-bar { display: flex; align-items: center; flex-wrap: wrap; gap: 8px 16px; padding: 10px 0; border-block: 1px solid var(--v2-border, #dce6f0); font-size: 13px; }
.account-bulk-bar>span { margin-right: auto; font-variant-numeric: tabular-nums; }
.account-bulk-limit { flex-basis: 100%; }
.account-select-cell { width: 44px; padding: 0; }
.account-select-target { display: flex; align-items: center; justify-content: center; width: 44px; min-height: 44px; }
.account-editor.account-bulk-editor { width: min(720px, 100%); }
.account-editor.account-bulk-editor:has(.account-grant-layout) { width: min(960px, 100%); }
.account-bulk-body { overflow: auto; min-height: 0; display: grid; gap: 16px; padding: 16px 24px; }
.account-bulk-mode { display: flex; flex-wrap: wrap; gap: 8px 24px; }
.account-bulk-body .check { min-height: 44px; overflow-wrap: anywhere; }
.account-bulk-body input { flex: none; }
.account-bulk-body input[type=radio] { accent-color: #2563eb; width: 16px; height: 16px; }
.account-bulk-body p { margin: 0; }
.account-bulk-preview h3 { font-size: 14px; margin: 0 0 8px; overflow-wrap: anywhere; }
.account-bulk-preview ul { list-style: none; margin: 10px 0 0; padding: 0; max-height: 180px; overflow: auto; }
.account-bulk-preview li { display: flex; align-items: center; justify-content: space-between; gap: 12px; padding: 8px 0; border-bottom: 1px solid var(--v2-border, #dce6f0); font-size: 13px; }
.account-bulk-preview li>span:first-child { min-width: 0; overflow-wrap: anywhere; }
.account-bulk-preview li>span:last-child:not(:first-child) { flex: none; }
.account-bulk-preview small { display: block; overflow-wrap: anywhere; }
.audit-module-change { display: block; white-space: normal; overflow-wrap: anywhere; }
.account-grant-layout { display: grid; grid-template-columns: minmax(0, 1.12fr) minmax(0, 1fr); gap: 18px; }
.account-grant-picker { display: grid; align-content: start; gap: 10px; min-width: 0; }
.account-grant-layout .module-groups { min-height: 0; max-height: min(53dvh, 440px); overflow: auto; gap: 10px; padding: 4px; }
.account-grant-layout .module-options { grid-template-columns: repeat(2, minmax(0, 1fr)); }
.account-grant-picker select { width: 100%; }
.grant-filters { display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px }
.grant-filters>* { min-width:0 }
.grant-filters input { grid-column: 1 / -1; }
.grant-actions { display:flex;align-items:center;flex-wrap:wrap;gap:6px }
.grant-actions small { margin-inline-end:auto }
.account-grant-people { max-height: min(34dvh, 270px); overflow: auto; }
.account-grant-people label { display: flex; align-items: center; gap: 8px; min-height: 36px; overflow-wrap: anywhere; }
.module-options small { display: block; white-space: normal; overflow-wrap: anywhere; }
.account-dialog fieldset label small { display: block; overflow-wrap: anywhere; white-space: normal; line-height: 1.4; }
@media(max-width:760px) {
  .account-bulk-bar>.check { flex-basis: 100%; min-height: 44px; }
  .account-bulk-bar>button { min-height: 44px; }
  .account-bulk-editor .account-bulk-body { padding: 14px 16px; }
  .account-bulk-editor .editor-footer { display: grid; grid-template-columns: repeat(2,minmax(0,1fr)); }
  .account-bulk-editor .editor-footer>button { min-width: 0; white-space: normal; }
  .account-bulk-editor .editor-footer>.primary { justify-self: stretch; }
  .account-grant-layout { grid-template-columns: minmax(0, 1fr); }
  .account-grant-layout .module-groups { max-height: min(36dvh, 270px); }
}
@media(max-width:600px){
  .account-editor .editor-footer:has(.impersonate-action){display:grid;grid-template-columns:repeat(2,minmax(0,1fr));padding:10px 14px;gap:8px}
  .account-editor .editor-footer:has(.impersonate-action)>span{margin:0}
  .account-editor .editor-footer:has(.impersonate-action)>button{min-width:0;min-height:44px;padding:8px;font-size:13px;white-space:normal}
}
.account-header,.filters,.pagination,.tabs { display: flex; align-items: center; flex-wrap: wrap; gap: 10px; }
.account-header strong { font-size: 19px; margin-right: auto; }.muted,small { color: #63778e; font-size: 12px; }
button { display: inline-flex; align-items: center; justify-content: center; gap: 6px; border: 1px solid #ccd8e6; background: #fff; color: #294662; border-radius: 7px; min-height: 36px; padding: 6px 11px; font: inherit; font-size: 13px; cursor: pointer; }
button:hover:not(:disabled) { background: #eef5ff; border-color: #9cbef0; }button:disabled { opacity: .5; cursor: not-allowed; }
button:focus-visible,input:focus-visible,select:focus-visible { outline: 2px solid #2563eb; outline-offset: 2px; }
.metrics { display: grid; grid-template-columns: repeat(4,1fr); border-block: 1px solid #dce6f0; padding: 16px 0; }.metrics div { display: grid; gap: 6px; padding-left: 16px; border-left: 2px solid #d6e6fd; }.metrics span { font-size: 12px; color: #63778e; }.metrics b { font-size: 24px; }
.tabs { border-bottom: 1px solid #dce6f0; gap: 20px; }.tabs button { border: 0; border-bottom: 3px solid transparent; border-radius: 0; background: transparent; padding: 9px 0; }.tabs .active { color: #155adb; border-bottom-color: #2563eb; font-weight: 700; }
.filters label { display: flex; align-items: center; gap: 7px; font-size: 12px; }.filters .search { flex: 1; min-width: 180px; border: 1px solid #ccd8e6; border-radius: 7px; padding-left: 9px; }.search input { border: 0; width: 100%; }
.category-tabs { display: flex; align-items: center; flex-wrap: wrap; gap: 8px; padding: 2px 0 4px; }.category-tabs button { border-radius: 7px; min-height: 30px; padding: 4px 10px; background: #f0f5fb; border-color: #e0e8f1; color: #294662; }.category-tabs button:hover:not(:disabled) { background: #e6efff; border-color: #9cbef0; }.category-tabs button.active { background: #e6efff; border-color: #9cbef0; color: #155adb; font-weight: 700; }.category-tabs button span { margin-left: 5px; font-size: 11px; color: #506884; }.category-tabs button.active span { color: #155adb; }
input:not([type=checkbox]),select { min-height: 36px; padding: 7px 9px; border: 1px solid #ccd8e6; border-radius: 7px; font: inherit; color: #203650; background: #fff; min-width: 0; }input[type=checkbox] { accent-color: #2563eb; width: 16px; height: 16px; }
.table-wrap { overflow: auto; }table { width: 100%; border-collapse: collapse; font-size: 13px; text-align: left; }th { background: #f0f5fb; color: #506884; white-space: nowrap; font-weight: 600; }th,td { border-bottom: 1px solid #e0e8f1; padding: 11px 10px; }td small { display: block; margin-top: 4px; }.scope-cell { max-width: 240px; line-height: 1.6; }.category-cell { min-width: 130px; line-height: 1.6; }.category-cell small { max-width: 200px; overflow-wrap: anywhere; }.tag,.status { display: inline-block; padding: 3px 6px; background: #f0f4f9; border-radius: 4px; font-size: 12px; white-space: nowrap; }.tag.level { background: #e8f0fe; color: #1d5fbf; }.ok { background: #e6f5ed; color: #186742; }.warn { background: #fff2df; color: #8b4c03; }.link-button { border: 0; color: #1d60c6; white-space: nowrap; }.link-button.danger { color: #b3231e; }.account-actions { white-space: nowrap; }.empty { padding: 32px; text-align: center; color: #63778e; }
.pagination { justify-content: flex-end; font-size: 13px; }.pagination > span:first-child { margin-right: auto; }
.error,.warning,.success { margin: 0; padding: 10px 12px; border-radius: 6px; font-size: 13px; line-height: 1.6; }.error { background: #fff0f0; color: #a92b2b; }.warning { background: #fff7e7; color: #805600; }.success { background: #eaf7ef; color: #206a44; }
.account-overlay { position: fixed; inset: 0; z-index: 4000; background: #142b4959; display: flex; align-items: center; justify-content: center; padding: 24px; }.account-editor { width: min(1180px, 100%); max-height: 92vh; overflow: hidden; display: flex; flex-direction: column; background: #fff; border: 1px solid #dce6f0; border-radius: 8px; color: #203650; box-shadow: 0 20px 64px #19355538; outline: none; }.account-editor header { flex: none; display: flex; align-items: flex-start; justify-content: space-between; gap: 12px; border-bottom: 1px solid #dce6f0; padding: 18px 24px; background: #f4f8fe; }.account-editor h2 { margin: 0 0 6px; font-size: 19px; }.icon { width: 38px; padding: 0; }.editor-body { min-height: 0; overflow: auto; display: grid; grid-template-columns: 270px minmax(0, 1fr); gap: 22px 28px; padding: 22px 24px; align-items: start; }.account-editor dl { grid-column: 1; display: grid; grid-template-columns: 80px minmax(0, 1fr); margin: 0; gap: 10px; font-size: 13px; }.account-editor dt { color: #63778e; }.account-editor dd { margin: 0; overflow-wrap: anywhere; }.identity { overflow-wrap: anywhere; }
.account-state, .account-password, .editor-body > p { grid-column: 1; }.editor-body .account-access { grid-column: 2; grid-row: 1 / span 5; border-top: 0; padding: 0 0 0 26px; border-left: 1px solid #dce6f0; }.account-access > label { display: grid; grid-template-columns: 100px 1fr; align-items: center; gap: 10px; }.module-groups { display: grid; gap: 18px; }.editor-body .module-group { padding-top: 10px; }.module-options { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 5px; }.module-options .check { min-height: 38px; padding: 6px 8px; line-height: 1.5; border-radius: 4px; cursor: pointer; }.module-options .check:hover { background: #f1f5fb; }.module-options .granted { background: #edf4ff; color: #1555b6; }.module-options input { flex: none; }.editor-footer { flex: none; display: flex; align-items: center; justify-content: flex-end; gap: 10px; padding: 14px 24px; border-top: 1px solid #dce6f0; background: #f8fafc; }.editor-footer > span { margin-right: auto; }.account-editor > .error, .account-editor > .success { margin: 10px 24px 0; }.editor-body.access-readonly { grid-template-columns: 1fr; }.account-editor:has(.access-readonly) { width: min(640px, 100%); }.account-signature-editor { grid-column: 1 / -1; }
fieldset { border: 0; border-top: 1px solid #dce6f0; padding: 15px 0 0; margin: 0; display: grid; gap: 12px; min-width: 0; }legend { font-weight: 700; padding-right: 10px; font-size: 14px; }.check { display: flex; align-items: center; gap: 10px; font-size: 13px; }.primary { background: #1f62de; border-color: #1f62de; color: white; justify-self: start; }.primary:hover:not(:disabled) { background: #154cad; color: white; }form label { font-size: 13px; }.spin { animation: account-spin 1s linear infinite; }@keyframes account-spin { to { transform: rotate(360deg); } }
.editor-body .check-group { border: 1px solid #dce6f0; border-radius: 7px; padding: 10px 12px 6px; background: #f8fafc; }.check-group legend { font-size: 12px; color: #506884; }.editor-body label { font-size: 13px; }.editor-body label > span { display: block; margin-bottom: 5px; color: #506884; }
.editor-body .check-group { grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px 14px; padding-bottom: 12px; }
.account-access .check-group { grid-template-columns: repeat(4, minmax(0, 1fr)); }
@media(max-width:600px) { .metrics { grid-template-columns: repeat(2,1fr); gap: 14px; }.filters .search { flex-basis: 100%; }.account-editor { padding: 16px; } }
@media(max-width:760px) {
  .account-overlay { padding: 12px; }
  .account-overlay>.account-editor { padding: 0; max-height: calc(100dvh - 24px); }
  .account-editor header { padding: 14px 16px; }
  .account-editor .editor-body { grid-template-columns: minmax(0,1fr); gap: 16px; padding: 14px 16px; }
  .editor-body .account-access { grid-column: 1; grid-row: auto; border-left: 0; border-top: 1px solid #dce6f0; padding: 14px 0 0; }
  .account-access .check-group { grid-template-columns: repeat(auto-fit,minmax(90px,1fr)); }
  .module-options { grid-template-columns: repeat(2,minmax(0,1fr)); }
  .account-editor .editor-footer { flex-wrap: wrap; padding: 10px 16px; }
  .account-editor .editor-footer>button { min-height: 44px; }
}
@media(prefers-reduced-motion:reduce) { .spin { animation: none; } }
</style>
