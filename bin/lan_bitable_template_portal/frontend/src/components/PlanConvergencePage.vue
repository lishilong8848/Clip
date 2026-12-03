<template>
  <section class="pc-page" :aria-busy="loading">
    <VnetBackButton to="/?entry=special" />
    <header class="pc-head">
      <div class="pc-title"><ClipboardCheck :size="21" aria-hidden="true" /><h2>计划收敛审查</h2></div>
      <nav class="pc-tabs" aria-label="计划收敛功能">
        <button v-for="item in tabs" :key="item.id" type="button" :class="{ active: tab === item.id }"
          :aria-current="tab === item.id ? 'page' : undefined" @click="switchTab(item.id)">
          <component :is="item.icon" :size="16" aria-hidden="true" />{{ item.label }}
        </button>
      </nav>
      <div v-if="boot.is_admin" class="pc-head-actions">
        <button class="pc-icon" title="平台设置" aria-label="平台设置" :disabled="loading" @click="openSettings"><Settings :size="18" aria-hidden="true" /></button>
      </div>
    </header>
    <div v-if="error" class="pc-alert error" role="alert"><AlertCircle :size="18" /><span>{{ error }}</span><button class="pc-icon" aria-label="关闭提示" @click="error = ''"><X :size="16" /></button></div>
    <div v-if="notice" class="pc-alert success" role="status"><CheckCircle2 :size="18" />{{ notice }}</div>
    <div v-if="!loading && !boot.catalog_ready" class="pc-alert warning"><AlertCircle :size="18" />本机尚未放置目录数据，请将 catalog.sqlite3 放入 bin/data/plan_convergence 后刷新。</div>
    <div v-if="loading" class="pc-empty"><Loader2 :size="24" class="spin" />正在加载…</div>

    <div v-show="tab === 'review' && !loading" class="pc-review">
      <aside class="pc-list">
        <div class="pc-section-head">
          <h3>屏蔽记录 <small>{{ filteredBlocks.length }}</small></h3>
          <div class="pc-actions">
            <span class="pc-badge green">屏蔽中 {{ activeCount }}</span>
            <button class="pc-icon" title="刷新屏蔽记录" aria-label="刷新屏蔽记录" :disabled="loading || listLoading" @click="loadBlocks">
              <RefreshCw :size="15" :class="{ spin: listLoading }" aria-hidden="true" />
            </button>
          </div>
        </div>
        <p class="pc-sync-time"><span v-if="loadedAt">更新于 {{ timeText(loadedAt) }}</span><span title="智航查询需要运行灯塔的电脑连接 VPN">智航查询需 VPN</span></p>
        <div class="pc-list-filters"><input v-model="search" type="search" aria-label="搜索屏蔽记录" placeholder="搜索名称或 ID" /><VnetSelect input-id="pc-block-status" v-model="status" :options="['全部状态', '屏蔽中', '已关闭']" label="屏蔽状态" /></div>
        <div v-if="listLoading" class="pc-empty"><Loader2 :size="20" class="spin" />正在读取屏蔽列表…</div>
        <div v-else-if="!filteredBlocks.length" class="pc-empty">{{ blocks.length ? '没有匹配记录' : '暂无屏蔽记录' }}<button v-if="!blocks.length" :disabled="listLoading" @click="loadBlocks"><RefreshCw :size="16" />拉取记录</button></div>
        <div v-else class="pc-records">
          <button v-for="row in blockPageRows" :key="blockId(row)" class="pc-record"
            :class="{ selected: selectedId === blockId(row) }" :aria-current="selectedId === blockId(row) ? 'true' : undefined"
            @click="chooseBlock(blockId(row))">
            <strong class="pc-record-name">{{ row.blockName || '未命名屏蔽' }}</strong>
            <span class="pc-badge" :class="{ green: String(row.status) === '1' }">{{ row.status == null ? '状态未提供' : String(row.status) === '1' ? '屏蔽中' : '已关闭' }}</span>
            <span class="pc-record-meta"><small>ID {{ blockId(row) }}</small><small>{{ row.startTime || row.creatTime || '—' }}</small></span>
          </button>
        </div>
        <div v-if="blockPages > 1" class="pc-pager"><button class="pc-icon" aria-label="上一页屏蔽记录" :disabled="blockPage <= 1" @click="blockPage--"><ChevronLeft :size="17" /></button><span>{{ blockPage }} / {{ blockPages }}</span><button class="pc-icon" aria-label="下一页屏蔽记录" :disabled="blockPage >= blockPages" @click="blockPage++"><ChevronRight :size="17" /></button></div>
      </aside>
      <section class="pc-main" aria-label="屏蔽详情">
        <form class="pc-query" role="search" @submit.prevent="chooseBlock(queryId)">
          <label for="pc-query-id">屏蔽 ID</label>
          <input id="pc-query-id" v-model="queryId" type="search" inputmode="numeric" placeholder="输入 ID" />
          <button class="primary" :disabled="detailLoading || !queryId.trim()"><Search :size="16" aria-hidden="true" />查询详情</button>
        </form>
        <div v-if="detailLoading" class="pc-empty"><Loader2 :size="22" class="spin" />正在读取记录详情…</div>
        <div v-else-if="!detail" class="pc-empty"><ClipboardCheck :size="30" />选择一条屏蔽记录</div>
        <template v-else>
          <div class="pc-detail-head"><div class="pc-detail-title"><h3>{{ detail.blockName || '屏蔽记录' }}</h3><span class="pc-badge">{{ detailRows.length }} 项明细</span></div><button class="pc-icon" title="记录详情" aria-label="查看记录全部信息" @click="showFields(detail, '屏蔽记录信息')"><Info :size="17" /></button></div>
          <dl class="pc-metadata">
            <div><dt>屏蔽 ID</dt><dd>{{ selectedId }}</dd></div>
            <div><dt>创建人</dt><dd>{{ detail.userName || '—' }}</dd></div>
            <div><dt>开始时间</dt><dd>{{ detail.startTime || '—' }}</dd></div>
            <div><dt>结束时间</dt><dd>{{ detail.endTime || '—' }}</dd></div>
          </dl>
          <div class="pc-table-wrap"><table class="pc-detail-table"><thead><tr><th>设备类型</th><th>关联资源</th><th>告警规则</th><th>关联设备</th><th class="pc-actions-cell">查看</th></tr></thead><tbody><tr v-for="(row, n) in detailPageRows" :key="row.blockDetailId || n" :class="{ 'pc-focused-detail': focusedDetails.has(row) }"><td data-label="设备类型">{{ row.classifyModel || row.classifyModelName || row.domainCode || '—' }}</td><td data-label="关联资源">{{ row.spaceModel || row.spaceModelName || '—' }}</td><td data-label="告警规则">{{ row.relateConfig || row.alarmConfigId || '—' }}</td><td data-label="关联设备">{{ row.instances || row.instanceIds || '—' }}</td><td class="pc-tools-cell"><div class="pc-row-tools"><button class="pc-icon" title="明细信息" aria-label="查看明细信息" @click="showFields(row, '屏蔽明细')"><Info :size="15" /></button><button class="pc-icon" :class="{ 'pc-focused-action': focusedDetails.has(row) }" title="实例快照" aria-label="查看实例快照" @click="drill(row, 'snapshots')"><Camera :size="15" /></button><button class="pc-icon" title="规则视图" aria-label="查看规则视图" @click="drill(row, 'rule-view')"><ListFilter :size="15" /></button><button class="pc-icon" title="本地测点" aria-label="查看本地测点" :disabled="!boot.points_ready" @click="showPoints(row)"><Activity :size="15" /></button></div></td></tr><tr v-if="!detailRows.length"><td colspan="5" class="muted">此记录没有屏蔽明细</td></tr></tbody></table></div>
          <div v-if="detailPages > 1" class="pc-pager"><button class="pc-icon" aria-label="上一页明细" :disabled="detailPage <= 1" @click="detailPage--"><ChevronLeft :size="17" /></button><span>{{ detailPage }} / {{ detailPages }}</span><button class="pc-icon" aria-label="下一页明细" :disabled="detailPage >= detailPages" @click="detailPage++"><ChevronRight :size="17" /></button></div>
          <section class="pc-match">
            <div class="pc-section-head"><h3>规则集核对</h3><button class="pc-icon" title="刷新规则集" aria-label="刷新规则集" @click="loadRuleSets"><RefreshCw :size="15" /></button></div>
            <div class="pc-query pc-query-compact"><VnetSelect input-id="pc-rule-set" :model-value="setLabel" :options="setOptions" label="规则集" placeholder="请选择规则集" :disabled="matchLoading" @update:model-value="setId = String(ruleSets.find(s => ruleSetLabel(s) === $event)?.id || '')" /><button class="primary" :disabled="matchLoading || !setId" @click="matchRules"><Loader2 v-if="matchLoading" :size="16" class="spin" /><ClipboardCheck v-else :size="16" />{{ matchLoading ? '核对中…' : '核对规则集' }}</button></div>
            <template v-if="matchResult"><p class="muted pc-source">{{ matchResult.source_name }} · {{ matchResult.checked_at }}</p><div class="pc-alert" :class="matchResult.passed ? 'success' : 'warning'"><CheckCircle2 v-if="matchResult.passed" :size="18" /><AlertCircle v-else :size="18" /><strong>{{ matchResult.passed ? '核对通过' : '存在未覆盖或未识别的设备' }}</strong><span>规则集 {{ matchResult.set_device_count }} 台 · 屏蔽记录 {{ matchResult.record_device_count }} 台</span></div><div class="pc-groups"><button v-for="group in matchGroups" :key="group.kind + group.group_no" class="pc-group" @click="showGroup(group)"><span class="pc-badge" :class="group.kind === '公共' ? 'amber' : ''">{{ group.kind }}</span><strong>{{ group.label }}</strong><span :class="group.matched ? 'good' : 'bad'">{{ group.matched ? '已覆盖' : group.device_count === 0 ? '规则未包含设备' : '缺少 ' + group.missing_count + ' 台' }}</span><Eye :size="15" /></button></div><p v-if="matchResult.not_found_devices?.length" class="pc-alert warning">目录中未找到：{{ matchResult.not_found_devices.join('、') }}</p></template>
          </section>
          <details class="pc-excel"><summary>Excel 场景核验<span v-if="excelFilename" class="muted"> · {{ excelFilename }}</span></summary><div class="pc-actions pc-excel-tools"><label class="pc-upload"><FileUp :size="16" />上传场景 Excel<input type="file" accept=".xlsx,.xlsm" :disabled="excelLoading" @change="uploadExcel" /></label><VnetSelect v-if="sheets.length" input-id="pc-excel-sheet" v-model="sheetName" :options="sheets.map(s => s.name)" label="场景工作表" :disabled="excelLoading" /><button class="primary" :disabled="excelLoading || !sheetName" @click="compareExcel"><Loader2 v-if="excelLoading" :size="16" class="spin" /><ClipboardCheck v-else :size="16" />{{ excelLoading ? '核验中…' : '核验场景' }}</button><button v-if="excelResult?.missing_data_list?.length" @click="downloadGaps"><Download :size="16" />导出补配清单</button></div><template v-if="excelResult"><p class="muted pc-source">{{ excelResult.source_name }} · {{ excelResult.checked_at }}</p><div class="pc-alert" :class="excelResult.passed ? 'success' : 'warning'">{{ excelResult.passed ? '场景核验通过' : '场景存在缺项' }} · 原表 {{ excelResult.stats?.expected_row_count }} 行 · 缺项 {{ excelResult.missing_data_list?.length || 0 }} 组</div><div v-if="excelResult.missing_data_list?.length" class="pc-table-wrap"><table class="pc-gap-table"><thead><tr><th>原行号</th><th>设备域 / 资源</th><th>需要补配</th></tr></thead><tbody><tr v-for="(gap,n) in excelResult.missing_data_list" :key="n"><td data-label="原行号">{{ gap.row_numbers?.join('、') }}</td><td data-label="设备域 / 资源">{{ gap['设备域'] }} / {{ gap['关联资源'] }}</td><td data-label="需要补配">{{ gap.message }}</td></tr></tbody></table></div></template></details>
        </template>
      </section>
    </div>
    <PlanConvergenceRules v-if="visitedRules" v-show="tab === 'rules'" ref="rulesRef" :is-admin="Boolean(boot.is_admin)" />
    <section v-if="isAuditTab(tab)" class="pc-maintenance" :aria-label="currentAudit.label + '核对'" :aria-busy="currentAudit.loading || currentAudit.checking">
      <p v-if="auditKind==='maintenance-notices'" class="muted pc-source">按楼栋、时段和设备编号核对。缺少编号时，可按作业名称定位推荐屏蔽，再确认范围。</p>
      <div class="pc-toolbar"><div class="pc-actions pc-toolbar-search"><input v-model="currentAudit.search" type="search" :placeholder="auditKind==='maintenance-notices' ? '通告、设备编号或楼栋' : '通告、设备、楼栋或位置'" :aria-label="'搜索' + currentAudit.label + '记录'" /></div><div class="pc-actions pc-toolbar-actions"><button :disabled="currentAudit.loading || currentAudit.checking" @click="loadNoticeAudit()"><RefreshCw :size="16" :class="{ spin: currentAudit.loading }" />刷新{{ currentAudit.label }}记录</button><button class="primary" :disabled="currentAudit.checking || currentAudit.loading" @click="checkNoticeAudit()"><Loader2 v-if="currentAudit.checking && !currentAudit.checkingId" :size="16" class="spin" /><ClipboardCheck v-else :size="16" />{{ currentAudit.checking && !currentAudit.checkingId ? '正在核对…' : '核对进行中' + currentAudit.label }}</button></div></div>
      <div v-if="currentAudit.error" class="pc-alert error" role="alert"><AlertCircle :size="18" /><span>{{ currentAudit.error }}<small>{{ currentAudit.errorAction === 'check' ? '本次未取得核对结论。' : '本次记录读取未完成。' }}{{ currentAudit.rows.length ? '上次记录和核对结果已保留。' : '' }}</small></span><div class="pc-actions"><button :disabled="currentAudit.loading || currentAudit.checking" @click="retryNoticeAudit"><RefreshCw :size="16" />重试</button><button v-if="boot.is_admin && currentAudit.errorAction === 'check'" @click="openSettings"><Settings :size="16" />连接设置</button></div></div>
      <dl v-if="currentAudit.rows.length || currentAudit.stats" class="pc-metrics" :aria-busy="currentAudit.checking">
        <div v-for="tile in auditTileData" :key="tile.label" class="pc-metric" :class="'tone-' + tile.tone">
          <dt>{{ tile.label }}</dt><dd>{{ tile.value }}</dd>
        </div>
      </dl>
      <div class="pc-audit-panel"><div v-if="currentAudit.loading" class="pc-empty"><Loader2 :size="22" class="spin" />正在读取{{ currentAudit.label }}记录…</div><div v-else-if="!auditFiltered.length" class="pc-empty">{{ currentAudit.error && !currentAudit.rows.length ? '记录读取未完成，请刷新重试' : '暂无匹配的' + currentAudit.label + '记录' }}</div>
      <div v-else class="pc-table-wrap pc-audit-table"><table><thead><tr><th>{{ currentAudit.label }}记录</th><th>楼栋 / 状态</th><th>{{ auditKind==='maintenance-notices' ? '设备 / 时间' : '设备 / 位置' }}</th><th>核对结果</th><th>操作</th></tr></thead><tbody>
        <tr v-for="row in auditPageRows" :key="auditKind + ':' + row.record_id">
          <td data-label="记录"><div><strong>{{ row.name }}</strong><small v-if="row.fault">{{ row.fault }}</small></div></td>
          <td data-label="楼栋 / 状态"><div class="pc-building">{{ row.building }}<span class="pc-badge">{{ row.status }}</span></div></td>
          <td :data-label="auditKind==='maintenance-notices' ? '设备 / 时间' : '设备 / 位置'"><div>{{ row.device || '—' }}<small>{{ auditKind==='maintenance-notices' ? auditWindowText(row) : [row.location, row.start_time || row.fault_time].filter(Boolean).join(' · ') }}</small></div></td>
          <td class="pc-check-result" data-label="核对结果"><div>
            <span v-if="row.check_status === 'skipped'" class="muted">D/E楼不参与匹配</span>
            <span v-else-if="row.check_status === 'stale'" class="bad">通告内容已变化，请重新核对</span>
            <template v-else-if="row.check_status==='needs_review'">
              <span class="pc-needs-review">待人工核对</span><small>{{ row.check_error }}</small>
              <button v-for="hit in row.review_candidates" :key="hit.blockId" class="pc-hit" @click="locateNoticeBlock(hit, row)">
                <span><strong v-if="hit.recommended">推荐 · </strong>{{ hit.blockName || hit.blockId }}<small>{{ hit.reason }}</small></span><ChevronRight :size="15" aria-hidden="true" />
              </button>
            </template>
            <template v-else-if="Array.isArray(row.hits)">
              <span v-if="!row.hits.length" class="bad">未找到匹配屏蔽</span>
              <template v-else><span class="good">{{ auditKind==='maintenance-notices' ? '设备编号已匹配' : '找到 ' + row.hits.length + ' 条候选屏蔽' }}</span><button v-for="hit in row.hits" :key="hit.blockId" class="pc-hit" @click="locateNoticeBlock(hit, row)"><CheckCircle2 :size="15" /><span>{{ hit.blockName || hit.blockId }}<small>{{ hit.reason }} · 定位屏蔽记录</small></span><ChevronRight :size="15" /></button></template>
            </template>
            <span v-else :class="['failed', 'ready'].includes(row.check_status || row.auto_check_status) ? 'bad' : 'muted'"><Loader2 v-if="(row.check_status || row.auto_check_status) === 'pending'" :size="14" class="spin" />{{ auditResultText(row) }}</span>
            <small v-if="row.checked_at || row.auto_checked_at" class="pc-check-time">{{ row.check_source === 'manual' ? '手动核对' : '自动核对' }} {{ timeText(row.checked_at || row.auto_checked_at) }}</small>
          </div></td>
          <td class="pc-audit-action"><button :disabled="currentAudit.checking || currentAudit.loading || row.check_status === 'skipped'" @click="checkNoticeAudit(row.record_id)"><Loader2 v-if="currentAudit.checking && currentAudit.checkingId === row.record_id" :size="15" class="spin" /><ClipboardCheck v-else :size="15" />{{ currentAudit.checking && currentAudit.checkingId === row.record_id ? '核对中…' : '核对' }}</button><button @click="showAuditDetails(row)">详情</button></td>
        </tr>
      </tbody></table></div>
      <div class="pc-pager pc-audit-pager"><span>共 {{ auditFiltered.length }} 条</span><button class="pc-icon" :aria-label="'上一页' + currentAudit.label" :disabled="currentAudit.page <= 1" @click="currentAudit.page--"><ChevronLeft :size="17" /></button><span>{{ currentAudit.page }} / {{ auditPages }}</span><button class="pc-icon" :aria-label="'下一页' + currentAudit.label" :disabled="currentAudit.page >= auditPages" @click="currentAudit.page++"><ChevronRight :size="17" /></button></div>
      </div>
    </section>

    <Teleport to="body"><UiTransition name="ui-overlay" appear>
    <div v-if="dialog.open" class="pc-overlay" @click.self="closeDialog"><section ref="dialogElement" class="pc-dialog" data-soft-vars role="dialog" aria-modal="true" aria-labelledby="pc-dialog-title" tabindex="-1"><header class="pc-dialog-head"><h3 id="pc-dialog-title">{{ dialog.title }}</h3><button class="pc-icon" aria-label="关闭弹窗" @click="closeDialog"><X :size="19" /></button></header><div class="pc-dialog-body"><div v-if="dialog.error" class="pc-alert error" role="alert">{{ dialog.error }}</div><div v-if="dialog.loading" class="pc-empty"><Loader2 :size="22" class="spin" />正在读取…</div>
      <form v-else-if="dialog.kind === 'settings'" id="pc-settings-form" class="pc-settings" @submit.prevent="saveSettings"><div class="pc-setting-status"><span class="muted">检修 / 变更通告 · 当前程序全部楼栋未结束记录</span><span>目录 {{ boot.counts?.devices || 0 }} 台设备 · {{ boot.counts?.rules || 0 }} 条规则</span><span :class="boot.points_ready ? 'good' : 'bad'">本地测点 {{ boot.points_ready ? '可用' : '未放置 points.sqlite3' }}</span><span :class="settings.has_token && !settings.expired ? 'good' : 'bad'">智航 {{ settings.has_token ? (settings.expired ? '登录已过期' : (authAccount || '已连接')) : '未连接' }}</span></div><div class="pc-actions pc-settings-tools"><button type="button" :disabled="settingsBusy || loginBusy || loginActive" @click="startBrowserLogin"><Loader2 v-if="loginBusy || loginActive" :size="16" class="spin" /><LogIn v-else :size="16" />{{ loginBusy ? '正在启动…' : (loginActive ? loginStatusLabel : '登录智航') }}</button><button v-if="loginJob.job_id && loginActive" type="button" :disabled="settingsBusy || loginBusy" @click="cancelBrowserLogin"><X :size="16" />取消登录</button><button type="button" :disabled="settingsBusy || loginBusy || loginActive" @click="testSettings"><Activity :size="16" />测试连接</button></div><p v-if="loginJob.message" class="pc-alert" :class="loginAlertClass"><Loader2 v-if="loginActive" :size="16" class="spin" /><span>{{ loginStatusLabel }}{{ loginJob.message ? '：' + loginJob.message : '' }}</span></p><details class="pc-advanced"><summary>高级设置</summary><label>Token<textarea v-model="settings.token" rows="3" autocomplete="off" :placeholder="settings.has_token ? '已保存，留空保持不变' : '粘贴智航 Token（可选，留空则使用浏览器登录）'" :disabled="settingsBusy || loginActive || loginBusy" maxlength="12000" /></label><p v-if="settings.has_token" class="muted pc-token-note">当前 Token 属于 {{ settings.token_owner || '未知' }}，过期 {{ expiresText(settings.expires_at) }}</p></details></form>
      <PlanNoticeAuditDetail v-else-if="dialog.kind==='notice-audit' && dialog.rows[0]" :record="dialog.rows[0]" :kind="auditKind" :time-text="timeText" @locate="locateFromAuditDetails"/>
      <template v-else><div class="pc-table-wrap"><table><thead><tr><th v-for="column in dialog.columns" :key="column.key">{{ column.label }}</th><th v-if="dialog.kind !== 'table'">操作</th></tr></thead><tbody><tr v-for="(row,n) in dialogPageRows" :key="row.inst_id || row.point_id || n"><td v-for="column in dialog.columns" :key="column.key">{{ valueText(row[column.key]) }}</td><td v-if="dialog.kind === 'instances'"><button @click="showInstancePoints(row)"><Activity :size="15" />查看测点</button></td><td v-else-if="dialog.kind === 'snapshots' || dialog.kind === 'rule-view'"><div class="pc-actions"><button class="pc-icon" title="查看全部信息" aria-label="查看全部信息" @click="showDialogRow(row)"><Info :size="16" /></button><button v-if="dialog.kind === 'snapshots'" class="pc-icon" title="本地测点" aria-label="查看本地测点" :disabled="!boot.points_ready" @click="showPoints({instances: row.insName})"><Activity :size="16" /></button></div></td></tr><tr v-if="!dialog.rows.length"><td :colspan="dialog.columns.length + 1" class="muted">暂无数据</td></tr></tbody></table></div></template>
      </div><footer class="pc-dialog-foot"><div v-if="dialog.kind !== 'settings' && dialog.kind !== 'notice-audit'" class="pc-actions pc-dialog-nav"><button v-if="dialog.previous" class="pc-icon" title="返回设备列表" aria-label="返回设备列表" @click="restoreDialog"><ArrowLeft :size="17" /></button><span class="muted">共 {{ dialog.rows.length }} 条</span><button class="pc-icon" aria-label="上一页弹窗记录" :disabled="dialogPage <= 1" @click="dialogPage--"><ChevronLeft :size="17" /></button><span>{{ dialogPage }} / {{ dialogPages }}</span><button class="pc-icon" aria-label="下一页弹窗记录" :disabled="dialogPage >= dialogPages" @click="dialogPage++"><ChevronRight :size="17" /></button></div><span v-else class="muted pc-dialog-busy">{{ settingsBusy ? '正在处理…' : '' }}</span><div class="pc-actions pc-dialog-commit"><button :disabled="settingsBusy" @click="closeDialog">关闭</button><button v-if="dialog.kind === 'settings'" class="primary" type="submit" form="pc-settings-form" :disabled="settingsBusy || dialog.loading || loginActive || loginBusy"><Save :size="16" />保存设置</button></div></footer></section></div>
    </UiTransition></Teleport>
    <ConfirmDialog :open="confirmOpen" title="有未保存的修改" message="离开后当前未保存的规则修改会丢失，是否继续？" confirm-label="离开" @resolve="resolveConfirm" />
  </section>
</template>

<script setup lang="ts">
import { warnBeforeUnload } from '../pageResources';
import { useUsagePage } from '../usageNavigation';

import { computed, nextTick, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue';
import { Activity, AlertCircle, ArrowLeft, Camera, CheckCircle2, ChevronLeft, ChevronRight, ClipboardCheck, Download, Eye, FilePenLine, FileUp, Info, Layers, ListFilter, Loader2, LogIn, RefreshCw, Save, Settings, Wrench, X } from 'lucide-vue-next';
import { requestJson, type Dict } from '../api/client';
import { acquireModal } from '../modalState';
import { navigate, registerNavigationGuard } from '../navigation';
import { focusedDetailIndexes } from '../planConvergenceFocus';
import VnetBackButton from './VnetBackButton.vue';
import VnetSelect from './VnetSelect.vue';
import ConfirmDialog from './ConfirmDialog.vue';
import PlanConvergenceRules from './PlanConvergenceRules.vue';
import PlanNoticeAuditDetail from './PlanNoticeAuditDetail.vue';

type AuditKind = 'maintenance' | 'change' | 'maintenance-notices';
type Tab = 'review' | 'rules' | AuditKind;
type Column = { key: string; label: string };
const tabs: {id: Tab; label: string; icon: any}[] = [
  {id:'review',label:'核对台',icon:ClipboardCheck},
  {id:'rules',label:'规则配置',icon:Layers},
  {id:'maintenance',label:'检修核对',icon:Wrench},
  {id:'change',label:'变更核对',icon:FilePenLine},
  {id:'maintenance-notices',label:'维护核对',icon:ClipboardCheck},
];
const tab = ref<Tab>('review'), visitedRules = ref(false);
const boot = ref<Dict>({}), loading = ref(true), error = ref(''), notice = ref('');
const rulesRef = ref<InstanceType<typeof PlanConvergenceRules> | null>(null);
const base = '/api/plan-convergence';
let disposed = false, detailRequest = 0;
const pageController = new AbortController();
const requestOptions = {signal: pageController.signal, timeoutMs: 90_000};
const post = (path:string,data:Dict,timeoutMs=90_000) => requestJson(base+path,{...requestOptions,method:'POST',body:JSON.stringify(data),timeoutMs});
function report(e:unknown) { if (!disposed) error.value = e instanceof Error ? e.message : String(e); }
function timeText(value:any) { if (!value) return '—'; const n=Number(value); if (!Number.isFinite(n)) return String(value); return new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'}).format(new Date(n < 1e12 ? n*1000 : n)); }
function valueText(value:any):string { if (value == null || value === '') return '—'; if (Array.isArray(value)) return value.map(valueText).join('、'); if (typeof value === 'object') return Object.entries(value).map(([key,v])=>`${key}: ${valueText(v)}`).join('；'); return String(value); }
const blocks=ref<Dict[]>([]), loadedAt=ref(0), listLoading=ref(false), search=ref(''), status=ref('全部状态'), blockPage=ref(1);
const blockId=(row:Dict)=>String(row.blockId || row.id || '');
const activeCount=computed(()=>blocks.value.filter(row=>String(row.status)==='1').length);
const filteredBlocks=computed(()=>blocks.value.filter(row=>(status.value==='全部状态' || (String(row.status)==='1' ? '屏蔽中':'已关闭')===status.value) && `${row.blockName || ''} ${blockId(row)}`.toLowerCase().includes(search.value.trim().toLowerCase())));
const blockPages=computed(()=>Math.max(1,Math.ceil(filteredBlocks.value.length/20)));
const blockPageRows=computed(()=>filteredBlocks.value.slice((blockPage.value-1)*20,blockPage.value*20));
watch([search,status],()=>blockPage.value=1);
async function loadBlocks() { if(listLoading.value) return false; listLoading.value=true; error.value=''; try { const data=await requestJson(base+'/blocks?refresh=1',{...requestOptions,timeoutMs:180_000}); if(disposed)return false;if(!Array.isArray(data.items))throw new Error('屏蔽记录读取不完整，已保留原列表，请重试');blocks.value=data.items;loadedAt.value=data.loaded_at;blockPage.value=1;return true;}catch(e){report(e);return false;}finally{listLoading.value=false;} }
const selectedId=ref(''), queryId=ref(''), detail=ref<Dict|null>(null), detailLoading=ref(false), detailPage=ref(1);
const focusedDetails=ref(new Set<Dict>());
let focusTimer:ReturnType<typeof setTimeout>|undefined;
function clearDetailFocus(){clearTimeout(focusTimer);focusedDetails.value.clear();}
async function highlightDetails(rows:Dict[]){
  clearDetailFocus();
  await nextTick();
  const available=new Set(detailRows.value),targets=rows.filter(row=>available.has(row));
  if(disposed||!targets.length)return;
  focusedDetails.value=new Set(targets);
  detailPage.value=Math.floor(detailRows.value.indexOf(targets[0])/25)+1;
  focusTimer=setTimeout(clearDetailFocus,3000);
  await nextTick();
  document.querySelector('.pc-focused-detail')?.scrollIntoView({behavior:'smooth',block:'center'});
}
watch(selectedId,clearDetailFocus);
const detailRows=computed<Dict[]>(()=>detail.value?.alarmBlockDetailResultList || []), detailPages=computed(()=>Math.max(1,Math.ceil(detailRows.value.length/25))), detailPageRows=computed(()=>detailRows.value.slice((detailPage.value-1)*25,detailPage.value*25));
async function chooseBlock(id:string) { if(!id.trim())return; const seq=++detailRequest; selectedId.value=id.trim(); queryId.value=id.trim();detail.value=null;clearDetailFocus();matchResult.value=null;excelResult.value=null;detailLoading.value=true;error.value=''; try{const data=await requestJson(base+'/blocks/'+encodeURIComponent(id.trim()),requestOptions);if(seq===detailRequest && !disposed){detail.value=data;detailPage.value=1;return data;}}catch(e){if(seq===detailRequest)report(e);}finally{if(seq===detailRequest)detailLoading.value=false;} }
const ruleSets=ref<Dict[]>([]), setId=ref(''), matchLoading=ref(false), matchResult=ref<Dict|null>(null);
const ruleSetLabel=(row:Dict)=>`${row.name}（${row.item_count || 0} 项）`;
const setOptions=computed(()=>ruleSets.value.map(ruleSetLabel)),setLabel=computed(()=>{const row=ruleSets.value.find(row=>String(row.id)===setId.value);return row?ruleSetLabel(row):'';});
const matchGroups=computed<Dict[]>(()=>[...(matchResult.value?.common?.groups||[]).map((g:Dict)=>({...g,kind:'公共'})),...(matchResult.value?.rules?.groups||[]).map((g:Dict)=>({...g,kind:'普通'}))]);
async function loadRuleSets(){matchRequest++;matchResult.value=null;try{const rows=await requestJson(base+'/rulesets',requestOptions);if(disposed)return false;if(!Array.isArray(rows))throw new Error('规则集列表读取不完整，请重试');ruleSets.value=rows;return true;}catch(e){report(e);return false;}}
let matchRequest=0,excelRequest=0;
watch(setId,()=>{matchRequest++;matchResult.value=null;});
async function matchRules(){if(!setId.value||!detail.value||matchLoading.value)return;const id=selectedId.value,version=detailRequest,seq=++matchRequest;matchLoading.value=true;matchResult.value=null;error.value='';try{const data=await post('/rulesets/'+setId.value+'/match',{block_id:id});if(id===selectedId.value&&version===detailRequest&&seq===matchRequest&&!disposed)matchResult.value={...data,source_name:setLabel.value,checked_at:new Date().toLocaleString('zh-CN')};}catch(e){if(seq===matchRequest&&version===detailRequest)report(e);}finally{matchLoading.value=false;}}
const deviceColumns:Column[]=[{key:'inst_name',label:'设备'},{key:'ins_id',label:'唯一 ID'},{key:'obj_name',label:'类型'},{key:'position',label:'位置'}];
function showGroup(group:Dict){showDialog(group.label+' · '+(group.matched?'已覆盖':'缺少 '+group.missing_count+' 台'),'table',group.missing||[],deviceColumns);}
const sheets=ref<Dict[]>([]),sheetName=ref(''),excelFilename=ref(''),excelLoading=ref(false),excelResult=ref<Dict|null>(null);
watch([sheetName,sheets],()=>{excelRequest++;excelResult.value=null;});
async function uploadExcel(event:Event){const input=event.target as HTMLInputElement,file=input.files?.[0];if(!file)return;input.value='';if(file.size>8*1024*1024){error.value='Excel 文件不能超过 8 MiB';return;}excelLoading.value=true;error.value='';try{const data=await requestJson(base+'/excel',{...requestOptions,method:'POST',headers:{'Content-Type':'application/octet-stream','X-Filename':encodeURIComponent(file.name)},body:await file.arrayBuffer()});if(!disposed){sheets.value=data.sheets;sheetName.value=sheets.value[0]?.name || '';excelFilename.value=file.name;excelResult.value=null;}}catch(e){report(e);}finally{excelLoading.value=false;}}
async function compareExcel(){const sheet=sheets.value.find(s=>s.name===sheetName.value);if(!sheet||!detail.value||excelLoading.value)return;const id=selectedId.value,version=detailRequest,seq=++excelRequest;excelLoading.value=true;excelResult.value=null;error.value='';try{const data=await post('/compare',{block_id:id,scenarios:[{scenario_name:sheet.name,rows:sheet.rows}]});if(id===selectedId.value&&version===detailRequest&&seq===excelRequest&&!disposed)excelResult.value={...data,source_name:sheet.name,checked_at:new Date().toLocaleString('zh-CN')};}catch(e){if(seq===excelRequest&&version===detailRequest)report(e);}finally{excelLoading.value=false;}}
function downloadGaps(){const q=(v:any)=>'"'+String(v??'').replace(/"/g,'""')+'"';const rows=[['场景','原行号','补配内容'],...(excelResult.value?.missing_data_list||[]).map((g:Dict)=>[g.scenario_name,g.row_numbers?.join('、'),g.message])];const url=URL.createObjectURL(new Blob(['\uFEFF'+rows.map(row=>row.map(q).join(',')).join('\r\n')],{type:'text/csv;charset=utf-8'}));const a=document.createElement('a');a.href=url;a.download='收敛补配清单.csv';a.click();URL.revokeObjectURL(url);}
const dialog=reactive<{open:boolean;kind:string;title:string;rows:Dict[];columns:Column[];loading:boolean;error:string;previous:any}>({open:false,kind:'table',title:'',rows:[],columns:[],loading:false,error:'',previous:null});
const dialogElement=ref<HTMLElement|null>(null),dialogPage=ref(1),dialogPages=computed(()=>Math.max(1,Math.ceil(dialog.rows.length/50))),dialogPageRows=computed(()=>dialog.rows.slice((dialogPage.value-1)*50,dialogPage.value*50));
let modalOwner:ReturnType<typeof acquireModal>|undefined,returnFocus:HTMLElement|null=null,dialogRequest=0;
function showDialog(title:string,kind:string,rows:Dict[]=[],columns:Column[]=[]) {Object.assign(dialog,{title,kind,rows,columns,loading:false,error:'',previous:null,open:true});dialogPage.value=1;dialogRequest++;}
function showAuditDetails(row:Dict) {
  const label = currentAudit.value.label;
  showDialog(label + (label.endsWith('通告') ? '详情' : '通告详情'), 'notice-audit', [row]);
}
function locateFromAuditDetails(hit:Dict) {
  const row = dialog.rows[0];
  closeDialog();
  if (row) void locateNoticeBlock(hit, row);
}
function closeDialog(){if(settingsBusy.value)return;dialog.open=false;dialogRequest++;stopLoginPoll();settings.token='';}
function dialogSnapshot(){return {title:dialog.title,kind:dialog.kind,rows:dialog.rows,columns:dialog.columns,page:dialogPage.value,previous:dialog.previous};}
function showDialogRow(row:Dict){const previous=dialogSnapshot();showFields(row,'详细信息');dialog.previous=previous;}
function showFields(row:Dict,title:string){const labels:Dict={blockId:'屏蔽 ID',blockName:'屏蔽名称',startTime:'开始时间',endTime:'结束时间',creatTime:'创建时间',userName:'创建人',blockDetailId:'明细 ID',classifyModel:'设备类型',classifyModelId:'类型 ID',domainCode:'域编码',spaceModel:'关联资源',spaceModelId:'资源 ID',relateConfig:'告警规则',alarmConfigId:'告警规则 ID',instances:'关联设备',instanceIds:'设备 ID',changeId:'变更 ID',taskId:'任务 ID',status:'状态'};showDialog(title,'table',Object.entries(row).filter(([k,v])=>k!=='alarmBlockDetailResultList'&&v!=null).map(([key,value])=>({label:labels[key]||key,value:valueText(value)})),[{key:'label',label:'字段'},{key:'value',label:'内容'}]);}
async function drill(row:Dict,kind:'snapshots'|'rule-view'){
  if(kind==='snapshots')void highlightDetails([row]);
  showDialog(kind==='snapshots'?'实例快照 · '+(detail.value?.blockName||selectedId.value):'规则视图',kind);
  dialog.loading=true;const seq=dialogRequest;
  try{const data=await post('/'+kind,kind==='snapshots'?{blockId:selectedId.value,blockDetailId:row.blockDetailId,instanceIds:row.instanceIds}:{classifyModelId:row.classifyModelId,domainCode:row.domainCode,alarmName:'',ruleName:''},180_000);if(seq!==dialogRequest||disposed)return;dialog.rows=data.map((item:Dict)=>({...item,enabledLabel:item.enable?'启用':'禁用'}));dialog.columns=kind==='snapshots'?[{key:'insName',label:'实例名称'},{key:'insStandardId',label:'实例标准 ID'},{key:'objName',label:'对象类型'}]:[{key:'alarmName',label:'告警名称'},{key:'ruleName',label:'规则名称'},{key:'alarmConfigId',label:'配置 ID'},{key:'enabledLabel',label:'状态'}];}catch(e){if(seq===dialogRequest)dialog.error=e instanceof Error?e.message:String(e);}finally{if(seq===dialogRequest)dialog.loading=false;}
}
async function showPoints(row:Dict){const names=[...new Set(String(row.instances||'').split(/[,，、;；\r\n]+/).map(s=>s.trim()).filter(s=>s&&!['全部','all'].includes(s)))];if(!names.length){error.value='请先从实例快照核对具体设备名称';return;}const previous=dialog.open?dialogSnapshot():null;showDialog('本地设备测点','instances',[],[{key:'inst_name',label:'设备'},{key:'location',label:'位置'},{key:'points',label:'测点数'},{key:'alarms',label:'告警测点'}]);dialog.previous=previous;dialog.loading=true;const seq=dialogRequest;try{const rows:Dict[]=[];for(let i=0;i<names.length;i+=6){const chunks=await Promise.all(names.slice(i,i+6).map(name=>requestJson(base+'/points?name='+encodeURIComponent(name),requestOptions)));chunks.forEach(chunk=>rows.push(...(chunk as unknown as Dict[])));if(seq!==dialogRequest||disposed)return;}dialog.rows=[...new Map(rows.map(r=>[r.inst_id,r])).values()];}catch(e){if(seq===dialogRequest)dialog.error=e instanceof Error?e.message:String(e);}finally{if(seq===dialogRequest)dialog.loading=false;}}
async function showInstancePoints(row:Dict){const previous=dialogSnapshot();showDialog(row.inst_name+' · 测点','table',[],[{key:'point_name',label:'测点名称'},{key:'point_id',label:'测点 ID'},{key:'has_alarm',label:'告警标记'}]);dialog.previous=previous;dialog.loading=true;const seq=dialogRequest;try{const rows=await requestJson(base+'/points/'+encodeURIComponent(row.inst_id),requestOptions);if(seq===dialogRequest&&!disposed)dialog.rows=rows as unknown as Dict[];}catch(e){if(seq===dialogRequest)dialog.error=e instanceof Error?e.message:String(e);}finally{if(seq===dialogRequest)dialog.loading=false;}}
function restoreDialog(){const p=dialog.previous;showDialog(p.title,p.kind,p.rows,p.columns);dialogPage.value=p.page;dialog.previous=p.previous;}
const settings=reactive<Dict>({has_token:false,expired:false,token_owner:'',expires_at:0,login_name:'',display_name:'',token:''}),settingsBusy=ref(false);
const loginJob=reactive<Dict>({status:'idle',message:'',job_id:''}),loginBusy=ref(false);
const activeLoginStatuses=['starting','waiting','verifying'];
const loginActive=computed(()=>activeLoginStatuses.includes(String(loginJob.status)));
const loginStatusLabel=computed(()=>({starting:'正在启动登录…',waiting:'等待主机智航登录',verifying:'正在验证登录…',success:'登录成功',failed:'登录失败',cancelled:'已取消',idle:'登录智航'}[String(loginJob.status)]||'登录智航'));
const loginAlertClass=computed(()=>{const s=String(loginJob.status);if(s==='success')return 'success';if(s==='failed'||s==='cancelled')return 'warning';return '';});
const authAccount=computed(()=>settings.display_name||settings.login_name||settings.token_owner||'');
function expiresText(value:any){const n=Number(value);if(!n||!Number.isFinite(n))return '—';if(new Date(n*1000).getFullYear()<2000)return '—';return timeText(n);}
let loginPollTimer:ReturnType<typeof setTimeout>|null=null,loginSeq=0;
function stopLoginPoll(){if(loginPollTimer){clearTimeout(loginPollTimer);loginPollTimer=null;}loginSeq++;}
function syncLoginJob(job:Dict){Object.assign(loginJob,{status:job.status||'idle',message:job.message||'',job_id:job.job_id||''});}
async function onLoginDone(job:Dict){const seq=dialogRequest;syncLoginJob(job);stopLoginPoll();if(job.status!=='success')return;settings.token='';try{const data=await requestJson(base+'/settings',requestOptions);if(disposed||seq!==dialogRequest||!dialog.open||dialog.kind!=='settings')return;Object.assign(settings,data,{token:''});boot.value.zh_ready=!!data.has_token&&!data.expired;notice.value=data.has_token?(data.expired?'登录已过期':(data.display_name||data.login_name)?`智航已连接 · ${data.display_name||data.login_name}`:'智航已连接'):'尚未连接智航';}catch(e){if(!disposed&&seq===dialogRequest&&dialog.open&&dialog.kind==='settings')dialog.error=e instanceof Error?e.message:String(e);}}
function applyLoginJob(job:Dict){syncLoginJob(job);const s=String(job.status);if(activeLoginStatuses.includes(s)){scheduleLoginPoll();}else if(s==='success'||s==='failed'||s==='cancelled'){void onLoginDone(job);}else stopLoginPoll();}
function scheduleLoginPoll(){stopLoginPoll();const seq=++loginSeq;if(!dialog.open||!activeLoginStatuses.includes(String(loginJob.status)))return;const poll=async()=>{if(seq!==loginSeq||!dialog.open){stopLoginPoll();return;}try{const job=await requestJson(base+'/settings/browser-login',requestOptions);if(seq!==loginSeq||!dialog.open)return;applyLoginJob(job);}catch(e){if(seq!==loginSeq)return;stopLoginPoll();if(dialog.open&&dialog.kind==='settings'&&!disposed)dialog.error=e instanceof Error?e.message:String(e);}};loginPollTimer=setTimeout(()=>{loginPollTimer=null;void poll();},1000);}
async function startBrowserLogin(){if(settingsBusy.value||loginBusy.value)return;loginBusy.value=true;dialog.error='';const seq=dialogRequest;try{const job=await post('/settings/browser-login',{});if(!disposed&&seq===dialogRequest&&dialog.open&&dialog.kind==='settings')applyLoginJob(job);}catch(e){if(!disposed&&seq===dialogRequest&&dialog.open&&dialog.kind==='settings')dialog.error=e instanceof Error?e.message:String(e);}finally{loginBusy.value=false;}}
async function cancelBrowserLogin(){const targetId=String(loginJob.job_id||'');if(!targetId||loginBusy.value)return;loginBusy.value=true;dialog.error='';const seq=dialogRequest;try{const res=await post('/settings/browser-login/cancel',{job_id:targetId});if(!disposed&&seq===dialogRequest&&dialog.open&&dialog.kind==='settings'){if(String(res.job_id||'')===targetId){applyLoginJob(res);}else{const job=await requestJson(base+'/settings/browser-login',requestOptions);if(!disposed&&seq===dialogRequest&&dialog.open&&dialog.kind==='settings')applyLoginJob(job);}}}catch(e){if(!disposed&&seq===dialogRequest&&dialog.open&&dialog.kind==='settings')dialog.error=e instanceof Error?e.message:String(e);}finally{loginBusy.value=false;}}
async function openSettings(){showDialog('计划收敛平台设置','settings');dialog.loading=true;const seq=dialogRequest;stopLoginPoll();try{const data=await requestJson(base+'/settings',requestOptions);if(disposed||seq!==dialogRequest)return;Object.assign(settings,data,{token:''});boot.value.zh_ready=!!data.has_token&&!data.expired;const job=await requestJson(base+'/settings/browser-login',requestOptions);if(!disposed&&seq===dialogRequest)applyLoginJob(job);}catch(e){if(seq===dialogRequest)dialog.error=e instanceof Error?e.message:String(e);}finally{if(seq===dialogRequest)dialog.loading=false;}}
function settingsPayload(){return Object.fromEntries(['token'].map(key=>[key,settings[key]]));}
async function saveSettings(){settingsBusy.value=true;dialog.error='';const seq=dialogRequest;try{const data=await requestJson(base+'/settings',{...requestOptions,method:'PUT',body:JSON.stringify(settingsPayload())});if(disposed||seq!==dialogRequest||!dialog.open||dialog.kind!=='settings')return;Object.assign(settings,data,{token:''});boot.value.zh_ready=!!data.has_token&&!data.expired;notice.value='平台设置已保存';}catch(e){if(!disposed&&seq===dialogRequest&&dialog.open&&dialog.kind==='settings')dialog.error=e instanceof Error?e.message:String(e);}finally{settingsBusy.value=false;}}
async function testSettings(){settingsBusy.value=true;dialog.error='';const seq=dialogRequest;try{if(settings.token.trim())await requestJson(base+'/settings',{...requestOptions,method:'PUT',body:JSON.stringify({token:settings.token.trim()})});const res=await requestJson(base+'/settings/test',{...requestOptions,method:'POST'});const data=await requestJson(base+'/settings',requestOptions);if(disposed||seq!==dialogRequest||!dialog.open||dialog.kind!=='settings')return;Object.assign(settings,data,{token:''});boot.value.zh_ready=!!data.has_token&&!data.expired;notice.value=res?.message||(data.has_token?(data.expired?'登录已过期':'连接正常'):'尚未连接智航');}catch(e){if(!disposed&&seq===dialogRequest&&dialog.open&&dialog.kind==='settings')dialog.error=e instanceof Error?e.message:String(e);}finally{settingsBusy.value=false;}}
function newAudit(label:string) { return { label, rows: [] as Dict[], loading: false, checking: false, checkingId: '', visited: false, search: '', page: 1, stats: null as Dict|null, error: '', errorAction: '' as ''|'records'|'check', retryId: '' }; }
const noticeAudits = reactive({ maintenance: newAudit('检修'), change: newAudit('变更'), 'maintenance-notices':newAudit('维保通告') });
const isAuditTab = (value:Tab):value is AuditKind => value!=='review'&&value!=='rules';
const auditKind = computed<AuditKind>(()=>isAuditTab(tab.value)?tab.value:'maintenance');
const currentAudit = computed(()=>noticeAudits[auditKind.value]);
const auditFiltered = computed(()=>currentAudit.value.rows.filter(row=>[row.name,row.device,row.fault,row.location,row.building].join(' ').toLowerCase().includes(currentAudit.value.search.trim().toLowerCase())));
const auditPages = computed(()=>Math.max(1,Math.ceil(auditFiltered.value.length/25)));
const auditPageRows = computed(()=>auditFiltered.value.slice((currentAudit.value.page-1)*25,currentAudit.value.page*25));
const auditTileData = computed<{label:string;value:number|string;tone:string}[]>(()=>{
  const audit=currentAudit.value,stats=audit.stats;
  const total={label:'通告记录',value:audit.rows.length,tone:'total'};
  if(auditKind.value==='maintenance-notices'){
    const ready=audit.rows.filter(row=>row.check_status==='ready'&&Array.isArray(row.hits));
    const matched=ready.filter(row=>row.hits.length>0).length;
    const pending=audit.rows.filter(row=>row.check_status==='needs_review').length;
    return [
      total,
      {label:'已比对',value:ready.length+pending,tone:'neutral'},
      {label:'设备匹配',value:matched,tone:matched?'matched':'neutral'},
      {label:'待人工核对',value:pending,tone:pending?'unmatched':'neutral'}
    ];
  }
  return [
    total,
    {label:'屏蔽记录',value:stats?.blocks??'—',tone:'neutral'},
    {label:'已匹配',value:stats?.matched_records??'—',tone:stats?'matched':'neutral'},
    {label:'未匹配屏蔽',value:stats?.orphan_blocks??'—',tone:stats?(Number(stats.orphan_blocks)>0?'unmatched':'clear'):'neutral'}
  ];
});
function auditWindowText(row:Dict) {
  return [row.start_time,row.end_time].filter(Boolean).map(timeText).join(' → ');
}
for (const kind of ['maintenance','change','maintenance-notices'] as const) watch(()=>noticeAudits[kind].search,()=>noticeAudits[kind].page=1);
function auditResultText(row:Dict):string {
  const status=row.check_status||row.auto_check_status;
  return status==='pending'?'正在自动核对…':status==='failed'?(row.check_error||'核对未完成，请重新核对'):status==='ready'?'核对结果不完整，请重新核对':'尚未核对';
}
async function loadNoticeAudit(kind:AuditKind=auditKind.value){
  const audit=noticeAudits[kind];if(audit.loading||audit.checking)return false;
  audit.visited=true;audit.loading=true;audit.error='';audit.errorAction='';
  try { const rows=await requestJson(base+'/'+kind+'/records',{...requestOptions,fresh:true,cache:'no-store'});if(disposed)return false;
    if(!Array.isArray(rows))throw new Error('通告列表读取不完整，请重试');
    audit.rows=rows;audit.page=1;audit.stats=null;
    return true;
  } catch(e) { if(!disposed){audit.error=e instanceof Error?e.message:String(e);audit.errorAction='records';} return false; }
  finally { audit.loading=false; }
}
async function checkNoticeAudit(id?:string,kind:AuditKind=auditKind.value){
  const audit=noticeAudits[kind];if(audit.checking||audit.loading)return;
  audit.checking=true;audit.checkingId=id||'';audit.error='';audit.errorAction='';
  try { const result=await post('/'+kind+'/check',id?{record_id:id}:{},90_000);if(disposed)return;
    if(!Array.isArray(result.records)||id&&(result.records.length!==1||result.records[0].record_id!==id))throw new Error('核对结果不完整，已保留上次结果，请重试');
    if(id){const index=audit.rows.findIndex(row=>row.record_id===id);if(index>=0)audit.rows[index]=result.records[0];audit.stats=null;}
    else{audit.rows=result.records;audit.page=1;audit.stats=result.stats;}
  } catch(e) { if(!disposed){audit.error=e instanceof Error?e.message:String(e);audit.errorAction='check';audit.retryId=id||'';} }
  finally { audit.checking=false;audit.checkingId=''; }
}
function retryNoticeAudit(){const kind=auditKind.value,audit=noticeAudits[kind];if(audit.errorAction==='check')void checkNoticeAudit(audit.retryId||undefined,kind);else void loadNoticeAudit(kind);}
let noticeJumpRequest=0;
async function locateNoticeBlock(hit:Dict, record:Dict){
  const id=String(hit.blockId||'').trim();if(!id)return;
  notice.value='';
  switchTab('review');const seq=noticeJumpRequest,modalSeq=dialogRequest;
  const data=await chooseBlock(id);
  if(!data||disposed||seq!==noticeJumpRequest||modalSeq!==dialogRequest||tab.value!=='review'||selectedId.value!==id)return;
  if(!blocks.value.some(row=>blockId(row)===id))blocks.value.push({...data,blockId:id});
  search.value='';status.value='全部状态';
  const url=new URL(location.href);url.searchParams.set('blockId',id);navigate(url,{replace:true});
  await nextTick();
  if(disposed||seq!==noticeJumpRequest||modalSeq!==dialogRequest||selectedId.value!==id)return;
  blockPage.value=Math.floor(filteredBlocks.value.findIndex(row=>blockId(row)===id)/20)+1;
  await nextTick();
  if(disposed||seq!==noticeJumpRequest||selectedId.value!==id)return;
  document.querySelector('.pc-record.selected')?.scrollIntoView({behavior:'smooth',block:'nearest'});
  if(record.check_status==='needs_review')return;
  const indexes=focusedDetailIndexes(detailRows.value,record);
  if(indexes.length)await highlightDetails(indexes.map(index=>detailRows.value[index]));
  else if(detailRows.value.length>1)notice.value='已定位屏蔽记录，当前明细缺少与通告设备或资源对应的信息，请在原列表中核对。';
}
function switchTab(value:Tab){noticeJumpRequest++;tab.value=value;if(value==='rules'){visitedRules.value=true;void loadRuleSets();}if(isAuditTab(value)&&!noticeAudits[value].visited)void loadNoticeAudit(value);const url=new URL(location.href);url.searchParams.set('tab',value);navigate(url,{replace:true});}
const confirmOpen=ref(false);let confirmProceed:(()=>void)|null=null;
function resolveConfirm(ok:boolean){confirmOpen.value=false;const proceed=confirmProceed;confirmProceed=null;if(ok)proceed?.();}
const hasUnsaved=()=>Boolean(rulesRef.value?.hasUnsavedChanges());
let unregisterGuard:(()=>void)|undefined;
function beforeUnload(event:BeforeUnloadEvent){if(hasUnsaved()){warnBeforeUnload(event);}}
function modalKey(event:KeyboardEvent){if(!modalOwner?.isTop(event,dialogElement.value)||!dialogElement.value)return;if(event.key==='Escape'){event.preventDefault();event.stopImmediatePropagation();closeDialog();}if(event.key==='Tab'){const nodes=Array.from(dialogElement.value.querySelectorAll<HTMLElement>('button:not(:disabled),input:not(:disabled),textarea:not(:disabled),select:not(:disabled),[tabindex="0"]')).filter(el=>el.getClientRects().length);const first=nodes[0],last=nodes[nodes.length-1];if(!dialogElement.value.contains(document.activeElement)||(event.shiftKey?document.activeElement===first:document.activeElement===last)){event.preventDefault();(event.shiftKey?last:first)?.focus();}}}
watch(()=>dialog.open,async open=>{if(open){returnFocus=document.activeElement as HTMLElement;modalOwner=acquireModal();window.addEventListener('keydown',modalKey,true);await nextTick();dialogElement.value?.focus();}else{modalOwner?.release();modalOwner=undefined;window.removeEventListener('keydown',modalKey,true);returnFocus?.isConnected&&returnFocus.focus();}});
onMounted(async()=>{unregisterGuard=registerNavigationGuard((target,proceed)=>{if(new URL(target).pathname==='/plan-convergence'||!hasUnsaved())return true;confirmProceed=proceed;confirmOpen.value=true;return false;});window.addEventListener('beforeunload',beforeUnload);try{const data=await requestJson(base+'/bootstrap',requestOptions);if(disposed)return;boot.value=data;blocks.value=data.blocks.items||[];loadedAt.value=data.blocks.loaded_at||0;await loadRuleSets();const params=new URLSearchParams(location.search);const initial=params.get('tab') as Tab;if(tabs.some(t=>t.id===initial))switchTab(initial);const id=params.get('blockId');if(id)void chooseBlock(id);}catch(e){report(e);}finally{loading.value=false;}});
onBeforeUnmount(()=>{disposed=true;clearDetailFocus();pageController.abort();stopLoginPoll();unregisterGuard?.();window.removeEventListener('beforeunload',beforeUnload);window.removeEventListener('keydown',modalKey,true);modalOwner?.release();confirmProceed=null;});

useUsagePage('plan_convergence', () => 'plan_convergence/' + tab.value);
</script>

<style scoped>
.pc-page, .pc-overlay {
  --pc-text: var(--cf-text, var(--v2-ink, #1b2d40));
  --pc-muted: var(--cf-muted, var(--v2-muted, #58697a));
  --pc-border: var(--cf-border, var(--v2-border, #d7e0e8));
  --pc-panel: var(--cf-surface, #fff);
  --pc-soft: var(--cf-surface-soft, #f1f5f9);
  --pc-accent: var(--v2-blue, #185bb9);
  --pc-on-accent: var(--v2-on-accent, #fff);
  --pc-good: var(--cf-success, #11704c);
  --pc-warning: var(--cf-warning, #875015);
  --pc-bad: var(--cf-danger, #a63139);
  --pc-blue-bg: color-mix(in srgb, var(--pc-accent) 9%, var(--pc-panel));
  --pc-good-bg: color-mix(in srgb, var(--pc-good) 9%, var(--pc-panel));
  --pc-warn-bg: color-mix(in srgb, var(--pc-warning) 9%, var(--pc-panel));
  --pc-bad-bg: color-mix(in srgb, var(--pc-bad) 9%, var(--pc-panel));
}
.pc-page { display:grid; gap:12px; width:100%; max-width:1880px; min-width:0; margin:auto; color:var(--pc-text); }
.pc-page h2, .pc-page h3, .pc-dialog h3 { margin:0; line-height:1.35; overflow-wrap:anywhere; }
.pc-page h2 { font-size:1.32rem; }
.pc-page h3, .pc-dialog h3 { font-size:1rem; }
.pc-page .muted, .pc-overlay .muted { color:var(--pc-muted); font-size:.8rem; }
.pc-page .good, .pc-overlay .good { color:var(--pc-good); }
.pc-page .bad, .pc-overlay .bad { color:var(--pc-bad); }
.pc-page button, .pc-overlay button {
  display:inline-flex; align-items:center; justify-content:center; gap:6px; min-height:36px;
  border:1px solid var(--pc-border); border-radius:6px; padding:6px 10px;
  background:var(--pc-panel); color:var(--pc-text); font:inherit; font-size:.85rem; white-space:nowrap; cursor:pointer;
}
.pc-page button:hover:not(:disabled), .pc-overlay button:hover:not(:disabled) { background:var(--pc-soft); border-color:var(--pc-accent); }
.pc-page button:disabled, .pc-overlay button:disabled { opacity:.56; cursor:default; }
.pc-page button.primary, .pc-overlay button.primary { background:var(--pc-accent); border-color:var(--pc-accent); color:var(--pc-on-accent); }
.pc-page button.primary:hover:not(:disabled), .pc-overlay button.primary:hover:not(:disabled) { filter:brightness(.94); }
.pc-page .pc-icon, .pc-overlay .pc-icon { width:36px; min-width:36px; padding:0; }
.pc-page :is(button, input, summary):focus-visible, .pc-overlay :is(button, input, textarea, summary):focus-visible,
.pc-upload:focus-within { outline:2px solid var(--pc-accent); outline-offset:2px; }
.pc-page input:not([type=file]), .pc-overlay :is(input, textarea) {
  min-width:0; max-width:100%; min-height:36px; padding:7px 9px; border:1px solid var(--pc-border);
  border-radius:6px; background:var(--pc-panel); color:var(--pc-text); font:inherit; font-size:.85rem;
}
.pc-actions, .pc-title, .pc-building { display:flex; align-items:center; gap:8px; flex-wrap:wrap; min-width:0; }
.pc-head, .pc-list, .pc-main, .pc-toolbar, .pc-audit-panel {
  min-width:0; border:1px solid var(--pc-border); border-radius:8px; background:var(--pc-panel);
}
.pc-head { display:flex; align-items:center; justify-content:space-between; gap:10px 18px; padding:8px 12px; }
.pc-title { flex:none; flex-wrap:nowrap; }
.pc-title svg { color:var(--pc-accent); flex:none; }
.pc-tabs { display:flex; align-items:center; gap:4px; margin-inline:auto; min-width:0; }
.pc-tabs button { border-color:transparent; color:var(--pc-muted); }
.pc-tabs button.active { background:var(--pc-blue-bg, var(--pc-soft)); color:var(--pc-accent); border-color:var(--pc-border); font-weight:650; }
.pc-head-actions { margin-inline-start:auto; }
.pc-alert {
  display:flex; align-items:flex-start; gap:8px; flex-wrap:wrap; min-width:0; padding:9px 11px;
  border:1px solid var(--pc-border); border-radius:6px; background:var(--pc-soft);
  font-size:.85rem; line-height:1.5; overflow-wrap:anywhere;
}
.pc-alert > svg { flex:none; }
.pc-alert > span { flex:1 1 160px; min-width:0; }
.pc-alert small { display:block; margin-top:3px; }
.pc-alert.error { color:var(--pc-bad); background:var(--pc-bad-bg, var(--pc-soft)); }
.pc-alert.warning { color:var(--pc-warning); background:var(--pc-warn-bg, var(--pc-soft)); }
.pc-alert.success { color:var(--pc-good); background:var(--pc-good-bg, var(--pc-soft)); }
.pc-empty {
  display:grid; justify-items:center; align-content:center; gap:8px; min-height:128px;
  padding:16px; color:var(--pc-muted); font-size:.85rem; text-align:center;
}
.pc-review { display:grid; grid-template-columns:minmax(240px, .38fr) minmax(0, 1fr); gap:12px; align-items:start; }
.pc-list, .pc-main { display:grid; gap:10px; padding:12px; }
.pc-section-head, .pc-detail-head, .pc-detail-title { display:flex; align-items:center; gap:8px 12px; min-width:0; }
.pc-section-head, .pc-detail-head { justify-content:space-between; }
.pc-detail-title { flex-wrap:wrap; }
.pc-section-head small { color:var(--pc-muted); font-size:.8rem; font-weight:500; }
.pc-sync-time { display:flex; justify-content:space-between; gap:4px 10px; flex-wrap:wrap; margin:0; font-size:.75rem; color:var(--pc-muted); }
.pc-list-filters { display:grid; grid-template-columns:minmax(0, 1fr) minmax(92px, .72fr); gap:8px; }
.pc-list-filters > *, .pc-toolbar-search, .pc-detail-title h3 { min-width:0; }
.pc-records { display:flex; flex-direction:column; gap:3px; max-height:min(48dvh, 480px); overflow-y:auto; scrollbar-width:thin; padding:2px; }
.pc-page button.pc-record {
  display:grid; grid-template-columns:minmax(0, 1fr) auto; gap:4px 9px;
  flex:none; height:auto; min-height:53px; border-color:transparent; padding:8px 9px;
  text-align:left; justify-content:stretch; white-space:normal;
}
.pc-page button.pc-record.selected {
  background:var(--pc-blue-bg, var(--pc-soft)); border-color:var(--pc-border);
  border-inline-start:3px solid var(--pc-accent); padding-inline-start:7px;
}
.pc-record-name { font-size:.85rem; line-height:1.4; overflow-wrap:anywhere; }
.pc-record.selected .pc-record-name { color:var(--pc-accent); }
.pc-record-meta { grid-column:1 / -1; display:flex; justify-content:space-between; gap:4px 8px; flex-wrap:wrap; color:var(--pc-muted); font-variant-numeric:tabular-nums; }
.pc-record-meta small { font-size:.75rem; overflow-wrap:anywhere; }
.pc-badge {
  display:inline-flex; align-items:center; align-self:center; padding:2px 7px; border-radius:5px;
  background:var(--pc-soft); color:var(--pc-muted); font-size:.73rem; font-weight:600; white-space:nowrap;
}
.pc-badge.green { background:var(--pc-good-bg, var(--pc-soft)); color:var(--pc-good); }
.pc-badge.amber { background:var(--pc-warn-bg, var(--pc-soft)); color:var(--pc-warning); }
.pc-query { display:flex; justify-content:flex-end; align-items:center; gap:7px; flex-wrap:wrap; padding-bottom:9px; border-bottom:1px solid var(--pc-border); }
.pc-query label { color:var(--pc-muted); font-size:.8rem; white-space:nowrap; }
.pc-query > input { flex:0 1 14rem; width:100%; }
.pc-query-compact { justify-content:flex-start; padding:0; border:0; }
.pc-query-compact > * { min-width:0; max-width:100%; }
.pc-metadata, .pc-metrics { display:grid; grid-template-columns:repeat(4, minmax(0, 1fr)); gap:8px; margin:0; }
.pc-metadata { padding:9px 10px; background:var(--pc-soft); border-radius:6px; }
.pc-metadata dt, .pc-metric dt { font-size:.75rem; color:var(--pc-muted); }
.pc-metadata dd { margin:3px 0 0; font-size:.85rem; overflow-wrap:anywhere; font-variant-numeric:tabular-nums; }
.pc-table-wrap { max-width:100%; min-width:0; overflow:auto; border:1px solid var(--pc-border); border-radius:6px; scrollbar-width:thin; }
.pc-page table, .pc-dialog table { width:100%; border-collapse:collapse; text-align:left; font-size:.85rem; }
.pc-page :is(th, td), .pc-dialog :is(th, td) { padding:8px 9px; border-bottom:1px solid var(--pc-border); vertical-align:top; overflow-wrap:anywhere; }
.pc-page th, .pc-dialog th { background:var(--pc-soft); color:var(--pc-muted); font-size:.77rem; font-weight:650; white-space:nowrap; }
.pc-page tbody tr:last-child td, .pc-dialog tbody tr:last-child td { border-bottom:0; }
.pc-page td small { display:block; margin-top:3px; color:var(--pc-muted); font-size:.75rem; }
.pc-row-tools { display:flex; gap:4px; align-items:center; flex-wrap:nowrap; }
.pc-row-tools .pc-icon { width:32px; min-width:32px; min-height:32px; }
.pc-pager { display:flex; align-items:center; justify-content:flex-end; gap:8px; color:var(--pc-muted); font-size:.78rem; font-variant-numeric:tabular-nums; }
.pc-match { display:grid; gap:8px; padding-top:10px; border-top:1px solid var(--pc-border); }
.pc-groups { display:grid; gap:4px; }
.pc-page button.pc-group { justify-content:space-between; text-align:left; white-space:normal; }
.pc-group strong { flex:1; overflow-wrap:anywhere; }
.pc-group > span:last-of-type { flex:none; }
.pc-source { margin:4px 0 0; }
.pc-excel, .pc-advanced { padding:9px 10px; border:1px solid var(--pc-border); border-radius:6px; background:var(--pc-soft); min-width:0; }
.pc-excel summary, .pc-advanced summary { cursor:pointer; font-size:.85rem; font-weight:650; overflow-wrap:anywhere; }
.pc-excel-tools, .pc-excel .pc-alert, .pc-excel .pc-table-wrap, .pc-advanced label { margin-top:8px; }
.pc-upload {
  position:relative; display:inline-flex; align-items:center; gap:6px; min-height:36px; padding:6px 10px;
  border:1px dashed var(--pc-border); border-radius:6px; background:var(--pc-panel); font-size:.85rem; cursor:pointer;
}
.pc-upload input { position:absolute; inset:0; width:100%; opacity:0; cursor:inherit; }
.pc-upload:has(input:disabled) { opacity:.56; cursor:default; }
.pc-maintenance { display:grid; gap:10px; min-width:0; }
.pc-toolbar { display:flex; align-items:center; justify-content:space-between; gap:8px 12px; flex-wrap:wrap; padding:9px 11px; }
.pc-toolbar-search { flex:1 1 15rem; }
.pc-toolbar-search input { width:100%; }
.pc-metric {
  padding:8px 11px; border:1px solid var(--pc-border); border-radius:6px; background:var(--pc-panel);
  border-inline-start:3px solid var(--pc-border); color:var(--pc-text);
}
.pc-metric dd { margin:2px 0 0; font-size:1.32rem; font-weight:700; font-variant-numeric:tabular-nums; }
.pc-metric.tone-total { border-inline-start-color:var(--pc-accent); }
.pc-metric:is(.tone-matched, .tone-clear) { color:var(--pc-good); border-inline-start-color:var(--pc-good); }
.pc-metric.tone-unmatched { color:var(--pc-warning); border-inline-start-color:var(--pc-warning); }
.pc-audit-table { border:0; }
.pc-needs-review { color:var(--pc-warning); font-weight:650; }
.pc-audit-table table { min-width:640px; }
.pc-page .pc-audit-table td:first-child { width:32%; }
.pc-check-result { min-width:10rem; }
.pc-page button.pc-hit {
  width:100%; justify-content:flex-start; text-align:left; white-space:normal; margin-top:5px;
  background:var(--pc-good-bg, var(--pc-soft)); color:var(--pc-good);
}
.pc-hit > span { flex:1; min-width:0; overflow-wrap:anywhere; }
.pc-hit svg { flex:none; }
.pc-audit-pager { padding:8px 11px; border-top:1px solid var(--pc-border); }
.pc-audit-pager > span:first-child { margin-inline-end:auto; }
.pc-overlay { position:fixed; inset:0; z-index:2500; display:grid; place-items:center; padding:12px; background:#141d2b73; }
.pc-dialog {
  display:flex; flex-direction:column; width:min(100%, 1040px); max-height:calc(100dvh - 24px); min-width:0;
  border:1px solid var(--pc-border); border-radius:10px; overflow:hidden; background:var(--pc-panel); color:var(--pc-text);
  box-shadow:0 18px 54px #0c192f30;
}
.pc-dialog-head, .pc-dialog-foot { display:flex; align-items:center; justify-content:space-between; gap:8px; flex:none; padding:9px 12px; }
.pc-dialog-head { border-bottom:1px solid var(--pc-border); }
.pc-dialog-body { min-height:0; overflow:auto; padding:12px; scrollbar-width:thin; }
.pc-dialog-foot { flex-wrap:wrap; border-top:1px solid var(--pc-border); background:var(--pc-soft); }
.pc-dialog-commit { margin-inline-start:auto; }
.pc-settings, .pc-settings label, .pc-setting-status { display:grid; gap:8px; min-width:0; }
.pc-setting-status { grid-template-columns:repeat(2, minmax(0, 1fr)); padding:9px; background:var(--pc-soft); border-radius:6px; font-size:.82rem; }
.pc-settings textarea { width:100%; resize:vertical; }
.pc-token-note { margin:6px 0 0; }
.pc-focused-detail td:first-child { box-shadow:inset 3px 0 var(--pc-accent); }
.pc-page button.pc-focused-action { background:var(--pc-accent); border-color:var(--pc-accent); color:var(--pc-on-accent); }
.pc-focused-detail td { background:var(--pc-blue-bg, var(--pc-soft)); animation:pcFocusBreath 1s ease-in-out 3; }
.spin { animation:pcSpin 1s linear infinite; }
@keyframes pcSpin { to { transform:rotate(360deg); } }
@keyframes pcFocusBreath { 50% { background:var(--pc-panel); } }
@media (prefers-reduced-motion:reduce) { .pc-focused-detail td { animation:none; } }
@media (max-width:960px) {
  .pc-head { flex-wrap:wrap; }
  .pc-tabs { order:3; flex:1 0 100%; }
  .pc-metadata { grid-template-columns:repeat(2, minmax(0, 1fr)); }
}
@media (max-width:760px) {
  .pc-head, .pc-list, .pc-main { padding:8px 10px; }
  .pc-tabs { display:flex; flex-wrap:wrap; }
  .pc-tabs button { padding-inline:3px; }
  .pc-tabs svg { display:none; }
  .pc-review { grid-template-columns:minmax(0, 1fr); }
  .pc-records { max-height:13.5rem; }
  .pc-query > input { flex:1 1 4rem; width:auto; }
  .pc-metrics { grid-template-columns:repeat(2, minmax(0, 1fr)); }
  .pc-setting-status { grid-template-columns:minmax(0, 1fr); }
  .pc-page .pc-row-tools .pc-icon { min-width:36px; }
  .pc-dialog .pc-table-wrap table { min-width:24rem; }
}
@media (max-width:680px) {
  .pc-page :is(.pc-detail-table, .pc-audit-table table, .pc-gap-table) { display:block; min-width:0; }
  .pc-page :is(.pc-detail-table, .pc-audit-table, .pc-gap-table) thead {
    position:absolute; width:1px; height:1px; clip-path:inset(50%); overflow:hidden; white-space:nowrap;
  }
  .pc-page :is(.pc-detail-table, .pc-audit-table, .pc-gap-table) tbody { display:block; }
  .pc-page :is(.pc-detail-table, .pc-audit-table, .pc-gap-table) tr { display:block; padding:8px; border-bottom:1px solid var(--pc-border); }
  .pc-page :is(.pc-detail-table, .pc-audit-table, .pc-gap-table) tr:last-child { border-bottom:0; }
  .pc-page :is(.pc-detail-table, .pc-audit-table, .pc-gap-table) td { display:block; padding:4px 0; border:0; min-width:0; }
  .pc-page .pc-audit-table td:first-child { width:auto; }
  .pc-page :is(.pc-detail-table, .pc-audit-table, .pc-gap-table) td[data-label] {
    display:grid; grid-template-columns:minmax(64px, 25%) minmax(0, 1fr); gap:6px;
  }
  .pc-page td[data-label]::before { content:attr(data-label); color:var(--pc-muted); font-size:.74rem; }
  .pc-audit-action button { width:100%; }
}
@media (pointer:coarse) {
  .pc-page button, .pc-overlay button, .pc-upload { min-height:44px; }
  .pc-page .pc-icon, .pc-page .pc-row-tools .pc-icon, .pc-overlay .pc-icon { min-width:44px; }
}
</style>
