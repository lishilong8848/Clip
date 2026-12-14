<template>
  <main class="cabinet-page">
    <header class="heading">
      <VnetBackButton v-if="scope || !readOnly" :to="scope ? '/cabinet-power' : '/?entry=capacity'" />
      <div class="heading-title"><h1>{{ scope ? scope + '楼机柜上下电' : '机柜上下电' }}</h1><p>机柜台账 <span v-if="overview.updated_at">· 更新于 {{ overview.updated_at }}</span></p></div>
      <div class="actions">
        <button v-if="!readOnly" :disabled="loading || busy || bootstrapActive || bootstrapReading || bootstrapStarting || allExportBusy" @click="refresh"><RefreshCw :size="16" :class="{ spin: loading || busy || bootstrapActive || bootstrapReading || bootstrapStarting }" />刷新</button>
        <button v-if="isAdmin" :disabled="serverStorageLoading" @click="loadServerStorage"><HardDrive :size="16" /><LoadingIndicator v-if="serverStorageLoading">读取缓存中</LoadingIndicator><template v-else>本地缓存</template></button>
        <button v-if="!readOnly" @click="navigate(batchCreateUrl)"><Files :size="16" />批量登记</button>
        <button v-if="!readOnly" @click="openTodoBatches"><ClipboardList :size="16" />上下电待办<span v-if="batchPendingCount > 0" class="count-badge">{{ batchPendingCount }}</span><span v-else-if="batchPendingCount < 0" class="count-badge" title="待办数量读取失败">!</span></button>
        <button v-if="!scope && !readOnly" class="primary" :disabled="!allExportReady || allExportBusy || ['running','checking','interrupted','failed'].includes(allExportStatus)" @click="startAllExports"><CloudUpload :size="16" /><LoadingIndicator v-if="allExportBusy">各楼正在导出</LoadingIndicator><template v-else>一键导出/上传所有楼栋</template></button>
        <template v-if="scope">
          <button class="primary" :disabled="!overview.rooms || busy" @click="startJob('exports')"><FileSpreadsheet :size="16" />{{ pendingExportRequest ? '继续上次导出' : '导出' }}</button>
      <button :disabled="exportHistoryLoading" @click="showExports()"><History :size="16" /><LoadingIndicator v-if="exportHistoryLoading">读取历史中</LoadingIndicator><template v-else>导出历史</template></button>
        </template>
        <button v-if="isAdmin" title="月度自动归档设置" class="schedule-button" @click="openExportSchedule"><Settings2 :size="16" />设置</button>
      </div>
    </header>
    <div v-if="error" class="notice danger" role="alert">{{ error }}<button @click="error = ''" aria-label="关闭错误"><X :size="16" /></button></div>
    <div v-if="bootstrapConnectionError" class="notice danger" role="alert"><span>{{ bootstrapConnectionError }}</span><button :disabled="bootstrapReading || bootstrapStarting" @click="pollBootstrap()">重新连接</button></div>
    <div v-else-if="(bootstrapReading || bootstrapStarting) && !bootstrap.status" class="notice" role="status"><Loader2 class="spin" :size="18" />正在读取本地资料状态…</div>
    <div v-if="batchStatusError || pendingWritesError" class="notice danger" role="alert"><span>{{ [batchStatusError,pendingWritesError].filter(Boolean).join('；') }}</span><button @click="loadBatchCount(); loadPending()">重试读取</button></div>
    <div v-if="bootstrapVisible" class="notice bootstrap-notice" :class="{ danger: bootstrapFailed }" role="status" aria-live="polite">
      <Loader2 v-if="bootstrapActive" class="spin" :size="18" />
      <div class="bootstrap-copy">
        <strong>{{ bootstrapMessage }}</strong>
        <progress :value="bootstrap.ready || 0" :max="bootstrap.total || 5">{{ bootstrap.ready || 0 }}/{{ bootstrap.total || 5 }}</progress>
        <div class="bootstrap-buildings"><span v-for="item in bootstrap.buildings || []" :key="item.scope" :class="'status-' + item.status" :title="item.error || ''">{{ item.scope }}楼 {{ bootstrapStatusLabel(item.status) }}</span></div>
      </div>
      <button v-if="bootstrapHasFailures" :disabled="bootstrapActive || bootstrapStarting" @click="startBootstrap(true)">重试初始化</button>
    </div>
    <div v-if="loading && !bootstrapActive" class="notice" role="status"><Loader2 class="spin" :size="18" />正在读取台账…</div>
    <div v-if="busy" class="notice" role="status"><Loader2 class="spin" :size="18" />{{ startingJob ? (startingKind === 'exports' ? '正在准备导出数据…' : '正在启动同步…') : job.kind === 'export' ? exportPhaseLabel(job.phase) : '正在同步飞书…' }}</div>
    <div v-if="job.status === 'failed'" class="notice danger">{{ job.error }}<button @click="startJob(job.kind === 'export' ? 'exports' : 'refresh')">重试</button></div>
    <div v-if="exported.export_id" class="notice success"><FileCheck2 :size="18" />{{ exported.filename }}<span>{{ cloudUploadLabel(exported) }}</span><span v-if="downloadError" role="alert" class="danger-text">{{ downloadError }}</span><a :href="api + '/exports/' + exported.export_id + '/download'"><Download :size="16" />下载</a></div>
    <div v-if="scope && overview.export_state?.is_stale" class="notice danger" role="status"><TriangleAlert :size="18" /><span>最近导出已过期：{{ overview.export_state.stale_reason }}。请重新导出。</span></div>
    <div v-if="storageWarning" class="notice danger" role="status">{{ storageWarning }}</div>
    <div v-if="serverStorage.evidence_bytes !== undefined" class="notice" role="status"><HardDrive :size="18" /><span>确认截图 {{ formatBytes(serverStorage.evidence_bytes) }} · 缩略图 {{ formatBytes(serverStorage.thumbnail_bytes) }} · 原确认单 {{ formatBytes(serverStorage.import_bytes) }} · 导出文件 {{ formatBytes(serverStorage.export_bytes) }}</span><button :disabled="serverStorageLoading || !serverStorage.cloud_backed_files" @click="cacheCleanupOpen = true">清理已上云图片缓存</button></div>
    <div v-if="message" class="notice success" role="status">{{ message }}</div>
    <div v-if="saving && !editorOpen" class="notice" role="status"><Loader2 class="spin" :size="16" /><span>{{ saveStepLabel }}</span><button v-if="saveStatus.operation_id" @click="showSubmission(saveStatus.operation_id)">查看提交内容</button></div>
    <div v-for="pending in pendingWrites.filter(p => !saving || p.operation_id !== saveStatus.operation_id)" :key="pending.operation_id" class="notice danger" role="alert"><span>{{ pending.status === 'conflict' ? '上传存在冲突' : '上传待完成' }}：{{ pending.error || pending.error_stage }}</span><button @click="showSubmission(pending.operation_id)">查看提交内容</button><button :disabled="saving" @click="resumePending(pending.operation_id)">继续核验</button><button :disabled="saving" @click="reconcilePending(pending.operation_id)">载入云端版本</button></div>
    <section v-if="allExportItems.length" class="all-export-panel" aria-live="polite">
      <div class="section-title"><h3>全部楼栋导出/上传</h3><div class="all-export-meta"><span>{{ allExportCompleted }}/5 栋生成</span><span v-if="allExportTime">导出时间：{{ allExportTime }}</span><span>{{ allExportStatusLabel }}</span><a v-if="allExportArchiveUrl" :href="allExportArchiveUrl" target="_blank" rel="noopener">打开归档记录</a><button v-if="['failed','interrupted','checking'].includes(allExportStatus)" :disabled="allExportBusy" @click="resumeAllExports">{{ allExportStatus === 'checking' ? '核验状态' : '继续原批次' }}</button></div></div>
      <div class="all-export-items"><div v-for="item in allExportItems" :key="item.scope">
        <strong>{{ item.scope }}楼</strong><span class="export-item-icon"><Loader2 v-if="['pending','running','checking'].includes(item.status)" class="spin" :size="16" /></span>
        <span>{{ allExportLabel(item) }}</span>
        <div class="export-item-actions">
          <a v-if="item.result?.export_id && !item.result?.deleted" :href="api + '/exports/' + item.result.export_id + '/download'"><Download :size="15" />下载</a>
        </div>
        <small v-if="item.error">{{ item.error }}</small>
      </div></div>
    </section>
    <section v-if="exportListOpen" class="table-wrap mobile-card-table"><div class="section-title"><h3>导出历史</h3><button @click="exportListOpen = false" aria-label="关闭导出历史"><X :size="16" /></button></div><p v-if="exportHistoryLoading" class="notice" role="status"><LoadingIndicator>正在读取导出历史…</LoadingIndicator></p><p v-else-if="!exportList.length && !error" class="empty">暂无导出文件</p><table v-else-if="exportList.length"><thead><tr><th>文件</th><th>生成时间</th><th>统计状态</th><th>云端归档</th><th>下载</th><th v-if="!readOnly">操作</th></tr></thead><tbody><tr v-for="item in exportList" :key="item.export_id"><td data-label="文件">{{ item.filename }}</td><td data-label="生成时间">{{ item.created_at }}</td><td data-label="统计状态"><span :class="item.is_stale ? 'danger-text' : ''">{{ item.is_stale ? '已过期' : '当前版本' }}</span><small v-if="item.is_stale">{{ item.stale_reason }}</small></td><td data-label="云端归档"><span>{{ cloudUploadLabel(item) }}</span><a v-if="!readOnly && item.archive_url && item.cloud_upload_status === 'succeeded'" :href="item.archive_url" target="_blank" rel="noopener">打开归档记录</a></td><td data-label="下载"><a v-if="item.file_available !== false" :href="api + '/exports/' + item.export_id + '/download'">下载</a><span v-else>本地已清理</span></td><td v-if="!readOnly" data-label="操作"><button v-if="item.file_available !== false" title="清理导出文件" aria-label="清理导出文件" :disabled="item.cloud_upload_status === 'uploading' || item._cleaning" @click="confirmCleanup(item)"><Trash2 :size="16" /></button></td></tr></tbody></table><footer v-if="exportTotal > 20" class="pagination"><span>共 {{ exportTotal }} 个文件</span><button :disabled="exportPage <= 1 || exportHistoryLoading" @click="showExports(exportPage - 1)"><ChevronLeft :size="16" /></button><button v-for="page in paginationPages(exportPage,exportPageCount)" :key="page" class="page-number" :disabled="exportHistoryLoading" :aria-label="'导出历史第 ' + page + ' 页'" @click="showExports(page)">{{ page }}</button><button :disabled="exportPage >= exportPageCount || exportHistoryLoading" @click="showExports(exportPage + 1)"><ChevronRight :size="16" /></button></footer></section>

    <section v-if="!scope" class="buildings">
      <button v-for="building in buildings" :key="building.scope" class="building" :disabled="building.bootstrap_status !== 'succeeded'" @click="navigate('/cabinet-power?scope=' + building.scope)">
        <div class="building-title"><Building2 :size="26" /><h2>{{ building.scope }}楼</h2><ArrowUpRight :size="18" /></div>
        <template v-if="building.bootstrap_status === 'succeeded'"><strong>{{ building.counts.total }}<small>机柜</small></strong><div class="building-stats"><span>正式电<b>{{ building.counts.formal }}</b></span><span>测试电<b>{{ building.counts.test }}</b></span><span>未上电/已下电<b>{{ building.counts.off }}</b></span></div><p>{{ building.record_count }} 条台账 · {{ building.inventory_only }} 柜无操作 · {{ building.counts.unknown }} 柜待核实</p></template>
        <div v-else class="building-loading"><Loader2 v-if="['pending','running'].includes(building.bootstrap_status)" class="spin" :size="20" /><strong>{{ bootstrapStatusLabel(building.bootstrap_status) }}</strong><small>{{ building.bootstrap_error || '正在等待本楼资料初始化' }}</small></div>
      </button>
    </section>
    <template v-else-if="overview.rooms">
      <section class="metrics">
        <div v-for="item in metricItems" :key="item.key" :class="item.key"><button class="metric-link" :aria-label="'查看' + item.label + '机柜'" @click="showStateRacks(item.key)"><span>{{ item.label }}</span><strong>{{ overview.counts[item.key] }}</strong></button></div>
      </section>
      <nav class="tabs" aria-label="机柜视图">
        <button v-for="item in tabs" :key="item.key" :class="{ active: tab === item.key }" @click="changeTab(item.key)">{{ item.label }}</button>
        <span>{{ overview.record_count }} 条台账</span>
      </nav>
      <section v-if="tab === 'overview'" class="table-wrap legacy-room-summary">
        <p v-if="typeWarningRooms.length" class="summary-type-warning">{{ typeWarningRooms.join('、') }} 包间的机柜类型目录待核对；总数按模板固定，分类上下电数仅统计已识别类型。</p>
        <table><thead><tr><th>包间</th><th>总数</th><th>已上电</th><th>正式电</th><th>测试电</th><th>未上电/已下电</th><th>待核实</th><th>网络机柜总数</th><th>网络已上电</th><th>网络未上电</th><th>服务器机柜总数</th><th>服务器已上电</th><th>服务器未上电</th><th>平面图</th></tr></thead><tbody>
          <tr v-for="room in overview.rooms" :key="room.id">
            <td data-label="包间"><button class="link" @click="showRoomRecords(room.id)">{{ room.carrier ? 'B-' + room.id + '运营商机房' : room.name }}<small>{{ room.id }} 包间</small></button></td><td data-label="总数"><button class="link" @click="showStateRacks('total',room.id)">{{ room.total }}</button></td>
            <td data-label="已上电"><button class="link" :aria-label="room.id + '包间已上电'" @click="showStateRacks('powered',room.id)">{{ room.counts.formal + room.counts.test }}</button></td>
            <td v-for="state in ['formal','test','off','unknown']" :key="state" :data-label="stateLabels[state]"><button class="link" :class="state + '-text'" :aria-label="room.id + '包间' + stateLabels[state]" @click="showStateRacks(state,room.id)">{{ room.counts[state] }}</button></td>
            <template v-for="type in ['网络机柜','服务器机柜']" :key="type"><td :data-label="type + '总数'">{{ room.types[type] }}</td><td :data-label="type + '已上电'">{{ room.type_summary?.[type]?.powered ?? ((room.type_counts?.[type]?.formal || 0) + (room.type_counts?.[type]?.test || 0)) }}</td><td :data-label="type + '未上电'">{{ room.type_summary?.[type]?.off ?? room.type_counts?.[type]?.off ?? '—' }}</td></template><td data-label="平面图"><button v-if="room.carrier && !room.sheet" class="link" @click="tab = 'carrier'; rackRoom = room.id; rackState = ''">运营商机房</button><button v-else class="link" @click="tab = 'layout'; selectRoom(room.id)">{{ room.sheet ? '查看平面图' : '查看目录' }}</button></td>
          </tr>
        </tbody><tfoot><tr class="room-totals"><th scope="row">总计</th><td>{{ roomTotals.total }}</td><td>{{ roomTotals.counts.formal + roomTotals.counts.test }}</td><td v-for="state in ['formal','test','off','unknown']" :key="state">{{ roomTotals.counts[state] }}</td><template v-for="type in ['网络机柜','服务器机柜']" :key="type"><td>{{ roomTotals.types[type] }}</td><td>{{ roomTotals.type_summary[type].powered }}</td><td>{{ roomTotals.type_summary[type].off }}</td></template><td></td></tr></tfoot></table>
      </section>
      <section v-else-if="tab === 'racks' || tab === 'carrier'">
        <div class="filter-bar"><select v-model="rackState" aria-label="筛选机柜状态"><option value="">全部状态</option><option value="powered">已上电</option><option v-for="(label, state) in stateLabels" :key="state" :value="state">{{ label }}</option></select><select v-model="rackRoom" aria-label="筛选机柜包间"><option value="">全部包间</option><option v-for="room in rackRooms" :key="room.id" :value="room.id">{{ room.carrier ? 'B-' + room.id + '运营商机房' : room.name }}</option></select><label class="search"><Search :size="16" /><input v-model="rackSearch" placeholder="机柜号" aria-label="筛选机柜号" /></label></div>
        <div v-if="tab === 'carrier'" class="carrier-summary"><div v-for="room in rackRooms" :key="room.id"><h3>B-{{ room.id }}运营商机房</h3><span>共 {{ room.total }} 柜</span><button v-for="state in ['formal','test','off','unknown']" :key="state" class="link" @click="rackState = state; rackRoom = room.id">{{ stateLabels[state] }} {{ room.counts[state] }}</button><button v-if="room.sheet" class="link" @click="tab = 'layout'; selectRoom(room.id)">查看平面图</button><button v-if="!readOnly" :disabled="!room.unlocated || saving" @click="registerCarrier(room.id)"><Plus :size="16" />补登机柜编号</button></div></div>
        <div class="table-wrap mobile-card-table"><table aria-label="机柜状态明细"><thead><tr><th>包间</th><th>机柜</th><th>状态</th><th>类型</th><th>最近成功操作</th><th>操作</th></tr></thead><tbody><tr v-for="rack in stateRacks.slice((rackPage-1)*50,rackPage*50)" :key="rack.room + rack.rack"><td data-label="包间">{{ rack.room }}</td><td data-label="机柜"><button class="link" @click="openHistory(rack.room,rack.rack)">{{ rack.rack }}</button></td><td data-label="状态"><span><i :style="{ background: stateColors[rack.state] }" /> {{ stateLabels[rack.state] }}</span></td><td data-label="类型">{{ rack.rack_type || '未填写' }}</td><td data-label="最近成功操作">{{ rack.last_operation || '无已完成操作' }}</td><td data-label="操作"><button class="link" @click="openHistory(rack.room,rack.rack)">操作历史</button><button v-if="rack.positions?.length" class="link rack-map-link" @click="locateRack(rack)">查看平面图</button><span v-else class="rack-map-link">无平面图</span></td></tr><tr v-for="room in unnumberedRooms" :key="room.id + '-unnumbered'"><td data-label="包间">{{ room.id }}</td><td data-label="机柜">编号未提供（{{ unnumberedCount(room) }} 柜）</td><td data-label="状态">{{ rackState ? stateLabels[rackState] : '原表汇总' }}</td><td data-label="类型">网络机柜</td><td data-label="最近成功操作">原汇总数量</td><td data-label="操作"><button class="link" @click="tab = 'carrier'; rackRoom = room.id">运营商机房</button></td></tr></tbody></table><p v-if="!stateRacks.length && !unnumberedRooms.length" class="empty">没有符合条件的机柜</p></div>
        <footer class="pagination"><span>{{ stateRacks.length }} 个已编号机柜<span v-if="unnumberedRooms.length">，另有 {{ unnumberedRooms.reduce((n: number,r: Dict) => n + unnumberedCount(r),0) }} 柜编号未提供</span></span><template v-for="(page,i) in rackPageNumbers" :key="page"><span v-if="i && page-rackPageNumbers[i-1]>1">…</span><button class="page-number" :class="{ active: page === rackPage }" :aria-label="'第 ' + page + ' 页'" @click="rackPage = page">{{ page }}</button></template></footer>
      </section>
      <section v-else-if="tab === 'layout'" class="map-shell">
        <aside class="room-sidebar"><label class="search"><Search :size="16" /><input v-model="mapSearch" placeholder="包间或机架" aria-label="搜索平面图" /></label><button v-for="room in filteredRooms" :key="room.id" :class="{ active: currentRoom === room.id }" @click="selectRoom(room.id)"><b>{{ room.id }} 包间</b><small>{{ room.total }} 柜</small></button></aside>
        <div class="map-main">
          <div class="map-toolbar"><div class="legend"><span v-for="(label, state) in stateLabels" :key="state"><i :style="{ background: stateColors[state] }" />{{ label }}</span></div><div class="actions"><button aria-label="缩小" title="缩小" @click="zoom = Math.max(.25, zoom - .15)"><ZoomOut :size="16" /></button><button @click="fitMap">适应窗口</button><button aria-label="放大" title="放大" @click="zoom = Math.min(3, zoom + .15)"><ZoomIn :size="16" /></button></div></div>
          <p v-if="layoutLoading" role="status"><LoadingIndicator>正在读取平面图…</LoadingIndicator></p>
          <div v-else-if="layout.layout" ref="viewport" class="map-viewport">
            <div :style="{ width: layout.layout.width * zoom + 'px', height: layout.layout.height * zoom + 'px', position: 'relative' }">
              <div class="map-canvas" :style="{ width: layout.layout.width + 'px', height: layout.layout.height + 'px', transform: 'scale(' + zoom + ')' }">
                <component :is="cell.rack || cell.metric && !cell.metric_building ? 'button' : 'div'" v-for="cell in layout.layout.cells" :key="cell.ref" class="map-cell" :class="{ found: cell.rack && mapSearch.toUpperCase() === cell.rack }" :style="cellStyle(cell)" :aria-hidden="cell.rack || cell.metric && !cell.metric_building ? undefined : true" :aria-label="cell.rack ? cell.rack + ' ' + stateLabels[cell.state] : cell.metric && !cell.metric_building ? '查看' + (cell.metric === 'total' ? '全部机柜' : cell.metric === 'powered' ? '已上电机柜' : stateLabels[cell.metric] + '机柜') : undefined" :title="cell.rack ? cell.rack + ' ' + stateLabels[cell.state] : cell.metric && !cell.metric_building ? '查看' + (cell.metric === 'total' ? '全部机柜' : cell.metric === 'powered' ? '已上电机柜' : stateLabels[cell.metric] + '机柜') : cell.text" @click="cell.rack ? openHistory(currentRoom, cell.rack) : cell.metric && !cell.metric_building && showStateRacks(cell.metric,currentRoom)">{{ cell.text }}</component>
              </div>
            </div>
          </div>
          <div v-else class="rack-list"><button v-for="rack in layout.racks || []" :key="rack.rack" @click="openHistory(currentRoom, rack.rack)"><i :style="{ background: stateColors[rack.state] }" />{{ rack.rack }} {{ stateLabels[rack.state] }}</button></div>
        </div>
      </section>
      <section v-else>
        <nav class="sheet-tabs" aria-label="原始工作表"><button v-for="format in overview.sheet_formats || []" :key="format.sheet" :class="{ active: query.sheet === format.sheet }" @click="query.sheet = format.sheet; loadRecords(1)">{{ format.sheet }} <small>{{ format.count }}</small></button></nav>
        <div class="filter-bar">
          <label class="search"><Search :size="16" /><input v-model="query.q" placeholder="机架、包间、来源或操作" @keyup.enter="loadRecords(1)" /></label>
          <select v-model="query.room" aria-label="筛选包间" @change="loadRecords(1)"><option value="">全部包间</option><option v-for="room in overview.rooms" :key="room.id" :value="room.id">{{ room.id }}</option></select>
          <select v-model="query.direction" aria-label="筛选历史" @change="loadRecords(1)"><option value="">全部记录</option><option value="up">含上电/转换历史</option><option value="down">含下电历史</option><option value="empty">无操作机柜</option></select>
          <input v-model="query.from" type="date" aria-label="开始日期" /><input v-model="query.to" type="date" aria-label="结束日期" />
          <label class="checkbox"><input v-model="onlyIssues" type="checkbox" @change="loadRecords(1)" />待核实</label><button @click="loadRecords(1)">查询</button><button class="link" @click="resetFilters">重置</button>
        </div>
        <p v-if="recordsLoading" role="status"><LoadingIndicator>正在读取记录…</LoadingIndicator></p>
        <div class="table-wrap source-table-wrap mobile-card-table"><table class="source-table" :style="{ width: sourceTableWidth + 'px' }">
          <colgroup><col v-for="column in activeFormat?.columns || []" :key="column.column" :style="{ width: column.width + 'px' }" /><col style="width:150px" /></colgroup>
          <thead><tr><th v-for="column in activeFormat?.columns || []" :key="column.column" :class="{ frozen: column.column <= 4 }" :style="frozenStyle(column)">{{ column.label }}<small v-if="column.group !== undefined">{{ groupLabel(column.group, activeFormat) }}</small></th><th class="row-actions">操作</th></tr></thead>
          <tbody><tr v-for="op in records.items || []" :key="op.record_id" :class="{ 'source-issue': op.issues.length }">
            <td v-for="column in activeFormat?.columns || []" :key="column.column" :class="{ frozen: column.column <= 4, 'empty-cell': !sourceCell(op, column) }" :data-label="column.group === undefined ? column.label : groupLabel(column.group, activeFormat) + ' · ' + column.label" :style="frozenStyle(column)"><button v-if="column.field === 'rack'" :disabled="recordsLoading" class="link" @click="openHistory(op.room, op.rack)">{{ op.rack }}</button><span v-else>{{ sourceCell(op, column) }}</span></td>
            <td class="row-actions" data-label="操作"><button :disabled="recordsLoading" class="icon-button" title="查看完整历史" aria-label="查看完整历史" @click="openRecordDetails(op)"><History :size="16" /></button><button v-if="!readOnly && (!isResidualEmptyRecord(op) || canDelete)" :disabled="recordsLoading" class="icon-button" :title="isResidualEmptyRecord(op) ? '删除空记录' : '编辑记录'" :aria-label="isResidualEmptyRecord(op) ? '删除空记录' : '编辑记录'" @click="isResidualEmptyRecord(op) ? requestDeleteEmptyRecord(op) : openEditor(op)"><Trash2 v-if="isResidualEmptyRecord(op)" :size="16" /><Pencil v-else :size="16" /></button><small v-if="op.issues.length" class="test-text">待核实 {{ op.issues.length }} 项</small></td>
          </tr></tbody>
        </table><p v-if="!recordsLoading && !records.total" class="empty">没有符合条件的记录</p></div>
        <footer class="pagination"><span>共 {{ records.total || 0 }} 条记录</span><button :disabled="recordsLoading || records.page <= 1" aria-label="上一页" @click="loadRecords(records.page - 1)"><ChevronLeft :size="16" /></button><template v-for="(pageNumber, index) in pageNumbers" :key="pageNumber"><span v-if="index && pageNumber - pageNumbers[index - 1] > 1" class="ellipsis">…</span><button class="page-number" :class="{ active: pageNumber === records.page }" :disabled="recordsLoading" :aria-label="'第 ' + pageNumber + ' 页'" :aria-current="pageNumber === records.page ? 'page' : undefined" @click="loadRecords(pageNumber)">{{ pageNumber }}</button></template><button :disabled="recordsLoading || records.page >= totalPages" aria-label="下一页" @click="loadRecords(records.page + 1)"><ChevronRight :size="16" /></button></footer>
      </section>
      <details v-if="overview.issues.length && tab === 'overview'" class="issues"><summary>{{ overview.issues.length }} 项资料待核实</summary><div class="issue-scroll"><button v-for="(issue, i) in overview.issues" :key="i" class="issue-row" :disabled="readOnly" @click="editIssue(issue.record_id)"><span>{{ issue.room }} / {{ issue.rack }} · {{ issue.message }}</span><small>{{ issue.source }} {{ issue.source_row ? '第 ' + issue.source_row + ' 行' : '' }}</small><Pencil v-if="!readOnly" :size="14" /></button></div></details>
    </template>

    <UiTransition name="ui-overlay" appear>
    <div v-if="historyOpen" class="scrim" :inert="discardDialogOpen || restoreDialogOpen || editorOpen" @click.self="historyOpen = false">
      <section class="drawer modal" role="dialog" aria-modal="true" aria-label="机柜完整历史" tabindex="-1">
        <header><div><h2>{{ historyRoom }} / {{ historyRack }}</h2><p v-if="selectedRack">当前状态：{{ stateLabels[selectedRack.state] }} · {{ selectedRack.rack_type }}</p></div><button @click="historyOpen = false" aria-label="关闭历史"><X :size="20" /></button></header>
        <div class="drawer-body">
          <div v-if="selectedRack" class="rack-power"><span>机柜功率 <strong>{{ selectedRack.power == null || selectedRack.power === '' ? '未填写' : selectedRack.power + ' W' }}</strong></span><button v-if="!readOnly" class="icon-button" title="修改机柜功率" aria-label="修改机柜功率" :disabled="saving" @click="openPowerEditor"><Pencil :size="16" /></button></div>
          <dl v-if="selectedRack?.latest_success" class="state-facts"><div><dt>最近成功操作</dt><dd>{{ selectedRack.latest_success.action }}{{ selectedRack.latest_success.baseline_correction ? '（平面图基线校正）' : '' }}</dd></div><div><dt>实际完成时间</dt><dd>{{ selectedRack.latest_success.actual || '未填写' }}</dd></div></dl>
          <div v-if="selectedRack && !readOnly" class="actions state-actions"><button v-for="target in ['formal','test','off']" :key="target" :disabled="saving || selectedRack.state === target || selectedRack.state === 'unknown'" @click="openStateSwitch(target)">{{ stateAction(target) }}</button></div>
          <p v-if="historyLoading" role="status"><LoadingIndicator>正在读取完整历史…</LoadingIndicator></p>
          <div v-else-if="historyError" class="notice danger" role="alert"><span>{{ historyError }}</span><button :disabled="historyMoreLoading" @click="history.items?.length ? moreHistory() : openHistory(historyRoom, historyRack)">重试读取</button></div>
          <p v-else-if="!history.items?.length" class="empty">该机柜暂无已登记的操作历史。</p>
          <article v-for="op in history.items || []" :key="op.record_id" class="history-record">
            <div class="section-title"><strong>{{ op.meta?.baseline_correction ? '平面图基线校正' : op.source || '飞书记录' }} {{ op.source_row ? '第 ' + op.source_row + ' 行' : '' }}</strong><button v-if="!readOnly && (!isResidualEmptyRecord(op) || canDelete)" class="link" @click="isResidualEmptyRecord(op) ? requestDeleteEmptyRecord(op) : openEditor(op)">{{ isResidualEmptyRecord(op) ? '删除空记录' : '编辑' }}</button></div>
            <p v-for="issue in op.issues" :key="issue" class="test-text">{{ issue }}</p>
            <ol v-if="op.events.length" class="timeline"><li v-for="(event, i) in sortedEvents(op.events)" :key="event.id || i"><b>{{ event.action }} · {{ event.result || '待核实' }}</b><dl class="event-times"><div><dt>期望完成时间</dt><dd><time>{{ event.expected || '未填写' }}</time></dd></div><div><dt>实际完成时间</dt><dd><time>{{ event.actual || '未填写' }}</time></dd></div></dl><p v-if="event.failure_reason" class="event-failure">失败原因：{{ event.failure_reason }}</p><div v-if="event.evidence_images?.length" class="history-images"><button v-for="image in imagesWithIds(event)" :key="image.image_id" type="button" :aria-label="'查看确认截图 ' + event.action" @click="previewEvidence = evidenceUrl(op.record_id,image.image_id,true)"><img :src="evidenceUrl(op.record_id,image.image_id)" alt="上下电确认截图" loading="lazy" /></button></div><div v-if="documentsWithIds(event).length" class="history-documents"><a v-for="file in documentsWithIds(event)" :key="file.file_id" :href="documentUrl(op.record_id,file.file_id)">{{ file.name }}</a></div></li></ol>
            <p v-else>机柜资料已登记，尚无操作。</p>
            <details v-if="op.issues.length"><summary>原始操作内容</summary><div v-for="(group, i) in op.groups" :key="i" class="raw-group"><div><small>操作类型</small><pre>{{ group.action }}</pre></div><div><small>期望完成时间</small><pre>{{ group.expected || '未填写' }}</pre><small>实际完成时间</small><pre>{{ group.actual || '未填写' }}</pre></div></div></details>
          </article>
          <button v-if="!historyError && history.items?.length < history.total" :disabled="historyMoreLoading" @click="moreHistory">{{ historyMoreLoading ? '正在读取…' : '加载更多' }}</button>
        </div>
      </section>
    </div>
    </UiTransition>
    <UiTransition name="ui-overlay" appear>
    <div v-if="editorOpen && !readOnly" class="scrim editor-layer" :inert="discardDialogOpen || restoreDialogOpen || deleteRecordConfirmOpen">
      <section class="editor modal" :class="{ 'power-editor': form.power_only }" role="dialog" aria-modal="true" :aria-label="form.power_only ? '修改机柜功率' : '编辑机柜记录'" tabindex="-1">
        <header><h2>{{ form.power_only ? '修改机柜功率' : editingId ? '编辑机柜记录' : '新增机柜记录' }}</h2><button :disabled="saving" @click="closeEditor" aria-label="关闭编辑"><X :size="20" /></button></header>
        <form @submit.prevent="saveRecord(false)">
          <div class="editor-body"><fieldset class="editor-fields" :disabled="saving || moveLoading">
            <div v-if="form.power_only" class="power-form"><p>{{ scope }}楼 · {{ form.room }} / {{ form.rack }}</p><label>机柜功率（W）<input v-model="form.power" type="number" min="0" step="any" autofocus /></label><p class="power-hint">同步更正该机柜全部上下电记录的功率；留空将清除功率。</p></div>
            <template v-else><div class="form-grid">
              <label v-if="isAdmin && editingId">楼栋<select :value="form.scope || scope" :disabled="!!form.target_state" @change="changeRecordScope(($event.target as HTMLSelectElement).value)"><option v-for="s in ['A','B','C','D','E']" :key="s" :value="s">{{ s }}楼</option></select></label>
              <label>包间<select v-model="form.room" required :disabled="!!form.target_state"><option value="">请选择</option><option v-for="room in editorOverview.rooms || []" :key="room.id" :value="room.id">{{ room.id }}</option></select></label>
              <label>机架<input v-model="form.rack" required pattern="[A-Za-z][0-9]{2}" :disabled="!!form.target_state" list="rack-options" /><datalist id="rack-options"><option v-for="rack in editorRacks" :key="rack.rack" :value="rack.rack" /></datalist></label>
              <label>机柜类型<select v-model="form.rack_type"><option value="">未填写</option><option>网络机柜</option><option>服务器机柜</option></select></label>
              <small v-if="editingId">当前基础类型：{{ form.current_rack_type || '未填写' }}</small>
              <label>功率（W）<input v-model="form.power" type="number" min="0" step="any" /><small>修改将同步更正该机柜全部记录的功率</small></label>
              <label v-if="!editingId">工作表<select :value="form.source" @change="requestSheetChange"><option v-for="format in overview.sheet_formats || []" :key="format.sheet">{{ format.sheet }}</option></select></label>
            </div>
            <div class="section-title"><h3>{{ form.source || '操作明细' }}</h3><button type="button" @click="form.groups.push(newGroup())"><Plus :size="16" />添加一组</button></div>
            <div v-for="(group, i) in editableGroups" :key="group.id || i" class="group-editor" :class="{ 'current-operation': ['D','E'].includes(scope) && i === 0, 'history-operation': ['D','E'].includes(scope) && i > 0 }">
              <b>{{ editorGroupLabel(group, i) }}</b>
              <label>操作类型<select v-if="!group.action || actionOptions.includes(group.action)" v-model="group.action" :disabled="!!form.target_state && group._editing"><option value="">未填写</option><option v-for="action in actionOptions" :key="action">{{ action }}</option></select><textarea v-else v-model="group.action" rows="2" :disabled="!!form.target_state && group._editing" /></label>
              <label>期望完成时间<input v-if="singleDate(group.expected)" v-model="group.expected" type="datetime-local" step="1" /><textarea v-else v-model="group.expected" rows="2" /></label>
              <label>实际完成时间<input v-if="singleDate(group.actual)" v-model="group.actual" type="datetime-local" step="1" :required="Boolean(group.action)" /><textarea v-else v-model="group.actual" rows="2" :required="Boolean(group.action)" /></label>
              <label>操作结果<select v-model="group.result"><option value="">待核实</option><option>成功</option><option>失败</option></select></label>
              <button type="button" title="移除此组" aria-label="移除此组" :disabled="!!form.target_state && group._editing" @click="removeGroup(group)"><Trash2 :size="16" /></button>
              <div v-if="group.result === '失败' || imagesWithIds(group).length || documentsWithIds(group).length" class="group-evidence"><label v-if="group.result === '失败'">失败原因<input v-model="group.failure_reason" maxlength="1000" required placeholder="填写本次操作失败原因" /></label><div v-if="imagesWithIds(group).length" class="history-images"><button v-for="image in imagesWithIds(group)" :key="image.image_id" type="button" :aria-label="'查看确认截图 ' + image.image_id.slice(0,8)" @click="previewEvidence = evidenceUrl(editingId,image.image_id,true)"><img :src="evidenceUrl(editingId,image.image_id)" alt="上下电确认截图" loading="lazy" /></button></div><div v-if="documentsWithIds(group).length" class="history-documents"><a v-for="file in documentsWithIds(group)" :key="file.file_id" :href="documentUrl(editingId,file.file_id)">{{ file.name }}</a></div></div>
            </div>
            <label v-if="form.original_scope && form.original_scope !== (form.scope || scope)" class="checkbox"><input v-model="form.confirm_scope_move" type="checkbox" required />将原 {{ form.original_scope }} 楼记录调整到 {{ form.scope }} 楼</label>
            </template>
            <div v-if="saveError" class="notice danger" role="alert">{{ saveError }}</div>
            <div v-if="pendingWrites.some(p => p.operation_id === writeId)" class="actions"><button type="button" @click="resumePending(writeId)">继续核验</button><button type="button" @click="reconcilePending(writeId)">载入云端版本</button></div>
          </fieldset></div>
          <footer><span v-if="saving || moveLoading" role="status"><Loader2 :size="16" class="spin" />{{ moveLoading ? '正在读取目标楼栋…' : saveStepLabel }}</span><button v-if="saving && saveStatus.operation_id && saveStatus.status !== 'unknown'" type="button" @click="editorOpen = false; historyOpen = false">后台继续</button><button type="button" :disabled="saving" @click="closeEditor">取消</button><button class="primary" :disabled="saving || moveLoading"><Trash2 v-if="editingId && !(form.groups || []).some(groupHasBusinessData)" :size="16" /><Save v-else :size="16" />{{ editingId && !(form.groups || []).some(groupHasBusinessData) ? '删除记录' : '保存' }}</button></footer>
        </form>
      </section>
    </div>
    </UiTransition>
    <ConfirmDialog
      :open="discardDialogOpen"
      tone="warning"
      kicker="未保存修改"
      title="放弃当前修改？"
      :message="discardMessage"
      confirm-label="放弃修改"
      cancel-label="继续编辑"
      confirm-class="danger"
      @resolve="resolveDiscardConfirmation"
    />
    <ConfirmDialog :open="deleteRecordConfirmOpen" tone="danger" title="删除这条上下电统计？" message="确认后将从多维表和本地台账彻底删除；后续导出也不会再生成该记录。" confirm-label="删除记录" cancel-label="取消" @resolve="resolveRecordDelete" />
    <ConfirmDialog :open="Boolean(cleanupTarget)" tone="danger" title="清理导出文件？" message="清理后无法再次从本机下载此文件；机柜台账和已上传的云端归档不受影响。" confirm-label="清理文件" cancel-label="保留文件" @resolve="resolveExportCleanup" />
    <ConfirmDialog :open="restoreDialogOpen" title="恢复未保存的机柜记录？" message="检测到上次未完成的填写。" confirm-label="恢复编辑" cancel-label="丢弃草稿" @resolve="restoreDraft" />
    <ConfirmDialog :open="cacheCleanupOpen" tone="warning" title="清理本地图片缓存？" message="仅清理已成功上传飞书的本地原图和缩略图；机柜记录、云端附件及再次查看时的自动回填不受影响。" confirm-label="清理缓存" cancel-label="取消" @resolve="resolveCacheCleanup" />
    <UiTransition name="ui-overlay" appear>
    <div v-if="exportScheduleOpen" class="scrim" @click.self="exportScheduleOpen = false">
      <section class="modal export-schedule-modal" role="dialog" aria-modal="true" aria-label="机柜月度自动归档设置" tabindex="-1">
        <header><h2>月度自动归档</h2><button aria-label="关闭设置" @click="exportScheduleOpen = false"><X :size="18" /></button></header>
        <form @submit.prevent="saveExportSchedule">
          <div class="export-schedule-body">
        <p v-if="exportScheduleLoading" role="status"><LoadingIndicator>正在读取设置…</LoadingIndicator></p>
            <template v-else>
              <label class="checkbox"><input v-model="exportSchedule.enabled" type="checkbox" />每月自动导出 A–E 楼并上传多维</label>
              <div class="export-schedule-fields">
                <label>每月日期 <input v-model.number="exportSchedule.day" type="number" min="1" max="31" required :disabled="!exportSchedule.enabled" /></label>
                <label>开始时间 <input v-model="exportSchedule.time" type="time" required :disabled="!exportSchedule.enabled" /></label>
              </div>
              <p class="schedule-note">北京时间执行。设为 29–31 日时，短月在最后一天执行；程序关闭期间错过的任务会在下次启动后开始。</p>
              <p v-if="exportSchedule.enabled && schedulePreview">{{ exportScheduleDirty ? '保存后下次计划' : '下次计划' }}：{{ schedulePreview.next_run_at }}</p>
              <p v-if="exportSchedule.enabled && schedulePreview?.pending_run_at" class="schedule-catchup" role="status">{{ exportScheduleDirty ? '保存后将补执行' : '待补执行' }}：{{ schedulePreview.pending_run_at }}。沿用本月原批次，不会重复新增归档。</p>
              <p v-if="exportSchedule.current_month_batch">本月批次：{{ scheduleBatchLabel(exportSchedule.current_month_batch) }}<button v-if="['failed','interrupted'].includes(exportSchedule.current_month_batch.status)" type="button" :disabled="exportScheduleSaving" @click="resumeScheduledBatch">继续本月批次</button></p>
              <p v-if="exportScheduleError" class="danger-text" role="alert">{{ exportScheduleError }}</p>
            </template>
          </div>
          <footer><button type="button" @click="exportScheduleOpen = false">关闭</button><button class="primary" type="submit" :disabled="exportScheduleLoading || exportScheduleSaving">{{ exportScheduleSaving ? '保存中…' : '保存设置' }}</button></footer>
        </form>
      </section>
    </div>
    </UiTransition>
    <UiTransition name="ui-overlay" appear>
    <div v-if="previewEvidence" class="evidence-preview" role="dialog" aria-modal="true" aria-label="上下电确认截图原图" @click.self="previewEvidence = ''"><button aria-label="关闭原图" @click="previewEvidence = ''"><X :size="20" /></button><img :src="previewEvidence" alt="上下电确认截图原图" /></div>
    </UiTransition>
  </main>
</template>

<script setup lang="ts">
import { useUsagePage } from '../usageNavigation';

import { randomHexId, resilientStorage } from "../browserStorage";
import { computed, nextTick, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue';
import { ArrowUpRight, Building2, ChevronLeft, ChevronRight, ClipboardList, CloudUpload, Download, FileCheck2, FileSpreadsheet, Files, HardDrive, History, Loader2, Pencil, Plus, RefreshCw, Save, Search, Settings2, Trash2, TriangleAlert, X, ZoomIn, ZoomOut } from 'lucide-vue-next';
import { downloadFile, invalidateReadCache, pendingReadDelay, requestJson, type Dict } from '../api/client';
import { usePageReadRefresh } from '../api/usePageReadRefresh';
import { navigate, registerNavigationGuard } from '../navigation';
import { isAssistantEvent } from '../modalState';
import { monthlyArchivePreview } from '../cabinetSchedule';
import ConfirmDialog from './ConfirmDialog.vue';
import VnetBackButton from './VnetBackButton.vue';
const props = defineProps<{ scope: string; isAdmin: boolean; userId?: string; readOnly?: boolean; canDelete?: boolean }>();
const canDelete = computed(() => props.canDelete === true || props.isAdmin);
const api = '/api/cabinet-power';
const read = (path: string, params: Dict = {}, timeoutMs = 90000, signal?: AbortSignal) => requestJson(api + '/' + path + '?' + new URLSearchParams({ scope: props.scope, ...params }), { timeoutMs, signal });
const write = (path: string, data: Dict, method = 'POST') => requestJson(api + '/' + path, { method, body: JSON.stringify({ ...data, scope: data.scope || props.scope }), timeoutMs: 90000 });
const storageWarning = ref('');
const exportScheduleOpen = ref(false), exportScheduleLoading = ref(false), exportScheduleSaving = ref(false), exportScheduleError = ref('');
const exportSchedule = reactive<Dict>({ enabled:false, day:1, time:'02:00', next_run_at:'', current_month_batch:null });
const exportScheduleNow = ref(Date.now()), savedExportSchedule = ref('');
const exportScheduleKey = () => JSON.stringify([exportSchedule.enabled,exportSchedule.day,exportSchedule.time]);
const exportScheduleDirty = computed(() => exportScheduleKey() !== savedExportSchedule.value);
const schedulePreview = computed(() => monthlyArchivePreview(exportSchedule.day,exportSchedule.time,exportScheduleNow.value,Boolean(exportSchedule.current_month_batch)));
const scheduleBatchLabel = (batch: Dict) => ({ succeeded:'已归档', failed:'失败', interrupted:'待继续', running:'正在执行', pending:'等待执行' }[String(batch.status)] || String(batch.status));
async function openExportSchedule(): Promise<void> {
  exportScheduleOpen.value = true; exportScheduleLoading.value = true; exportScheduleError.value = '';
  await nextTick(); document.querySelector<HTMLElement>('.export-schedule-modal button')?.focus();
  try { Object.assign(exportSchedule, await read('export-schedule')); exportScheduleNow.value = Date.parse(exportSchedule.server_time) || Date.now(); savedExportSchedule.value = exportScheduleKey(); }
  catch (exc: any) { exportScheduleError.value = exc?.message || '设置读取失败'; }
  finally { exportScheduleLoading.value = false; }
}
async function saveExportSchedule(): Promise<void> {
  exportScheduleSaving.value = true; exportScheduleError.value = '';
  try { Object.assign(exportSchedule, await write('export-schedule', { enabled:exportSchedule.enabled, day:exportSchedule.day, time:exportSchedule.time }, 'PUT')); message.value = '月度自动归档设置已保存'; exportScheduleOpen.value = false; }
  catch (exc: any) { exportScheduleError.value = exc?.message || '设置保存失败'; }
  finally { exportScheduleSaving.value = false; }
}
async function resumeScheduledBatch(): Promise<void> {
  const id = String(exportSchedule.current_month_batch?.batch_id || ''); if (!id) return;
  exportScheduleSaving.value = true; exportScheduleError.value = '';
  try { await write('export-batches/' + id + '/resume', {}); Object.assign(exportSchedule, await read('export-schedule')); }
  catch (exc: any) { exportScheduleError.value = exc?.message || '批次继续失败'; }
  finally { exportScheduleSaving.value = false; }
}
const serverStorage = ref<Dict>({}), serverStorageLoading = ref(false), cacheCleanupOpen = ref(false);
const formatBytes = (value:unknown) => { const bytes=Number(value||0); return bytes<1024*1024 ? `${Math.ceil(bytes/1024)} KiB` : `${(bytes/1024/1024).toFixed(1)} MiB`; };
async function loadServerStorage():Promise<void>{serverStorageLoading.value=true;try{serverStorage.value=await read('storage');}catch(exc){fail(exc);}finally{serverStorageLoading.value=false;}}
async function resolveCacheCleanup(confirmed:boolean):Promise<void>{cacheCleanupOpen.value=false;if(!confirmed)return;serverStorageLoading.value=true;try{serverStorage.value=await write('storage',{});message.value=`已清理 ${serverStorage.value.deleted||0} 个本地图片文件，释放 ${formatBytes(serverStorage.value.bytes_removed)}`;}catch(exc){fail(exc);}finally{serverStorageLoading.value=false;}}
const storageFailed = () => { storageWarning.value = '浏览器无法保存恢复信息，请保持页面打开直到任务完成；未保存草稿在关闭页面后可能丢失。'; };
const taskStorage = resilientStorage('localStorage', storageFailed);
const draftStorage = resilientStorage('sessionStorage', storageFailed);
const overview = ref<Dict>({}), buildings = ref<Dict[]>([]), loading = ref(false), error = ref(''), message = ref(''), bootstrap = ref<Dict>({});
const bootstrapConnectionError = ref(''), bootstrapReading = ref(false), bootstrapStarting = ref(false);
const batchPendingCount = ref(0);
const batchStatusError = ref(''), pendingWritesError = ref('');
const batchCreateUrl = computed(() => `/cabinet-power/batches?${new URLSearchParams({ ...(props.scope ? { scope:props.scope } : {}), mode:'new', origin:'cabinet' })}`);
function openTodoBatches():void{navigate(`/cabinet-power/batches?${new URLSearchParams({...(props.scope?{scope:props.scope}:{}),status:'todo'})}`);}
const bootstrapActive = computed(() => ['starting','pending','running'].includes(String(bootstrap.value.status || '')));
const bootstrapTarget = computed(() => props.scope ? (bootstrap.value.buildings || []).find((item: Dict) => item.scope === props.scope) : null);
const bootstrapTargetReady = computed(() => props.scope ? bootstrapTarget.value?.status === 'succeeded' : bootstrap.value.status === 'succeeded');
const bootstrapHasFailures = computed(() => Number(bootstrap.value.failed || 0) > 0);
const bootstrapFailed = computed(() => ['failed','partial'].includes(String(bootstrap.value.status || '')) && !bootstrapTargetReady.value);
const bootstrapVisible = computed(() => !bootstrapConnectionError.value && (bootstrapActive.value || ['failed','partial'].includes(String(bootstrap.value.status || ''))));
const bootstrapMessage = computed(() => {
  if (bootstrapActive.value) return `正在从多维表初始化本地资料，已完成 ${bootstrap.value.ready || 0}/${bootstrap.value.total || 5} 栋`;
  const failures = (bootstrap.value.buildings || []).filter((item: Dict) => item.status === 'failed').map((item: Dict) => `${item.scope}楼：${item.error || '拉取失败'}`);
  return bootstrapTargetReady.value ? `当前楼栋已可用；${failures.join('；')}` : failures.join('；') || '本地资料初始化失败';
});
const bootstrapStatusLabel = (status: string) => ({ succeeded:'完成', running:'拉取中', pending:'等待', failed:'失败', idle:'等待' }[status] || '等待');
const roomTotals = computed(() => {
  const total: Dict = { total: 0, counts: { formal: 0, test: 0, off: 0, unknown: 0 }, types: {}, type_counts: {}, type_summary: {} };
  for (const type of ['网络机柜', '服务器机柜']) { total.types[type] = 0; total.type_summary[type] = { powered: 0, off: 0 }; total.type_counts[type] = { formal: 0, test: 0, off: 0, unknown: 0 }; }
  for (const room of overview.value.rooms || []) {
    total.total += Number(room.total || 0);
    for (const state of Object.keys(total.counts)) total.counts[state] += Number(room.counts?.[state] || 0);
    for (const type of Object.keys(total.types)) {
      total.types[type] += Number(room.types?.[type] || 0);
      total.type_summary[type].powered += Number(room.type_summary?.[type]?.powered ?? ((room.type_counts?.[type]?.formal || 0) + (room.type_counts?.[type]?.test || 0)));
      total.type_summary[type].off += Number(room.type_summary?.[type]?.off ?? room.type_counts?.[type]?.off ?? 0);
      for (const state of Object.keys(total.counts)) total.type_counts[type][state] += Number(room.type_counts?.[type]?.[state] || 0);
    }
  }
  return total;
});
const typeWarningRooms = computed(() => (overview.value.rooms || []).filter((room: Dict) => Object.values(room.type_warnings || {}).some(Boolean)).map((room: Dict) => room.id));
const tab = ref('overview'), tabs = computed(() => [{ key: 'overview', label: '包间汇总' }, { key: 'layout', label: '原始平面图' }, { key: 'records', label: '机柜台账' }, { key: 'racks', label: '机柜状态' }, ...(props.scope === 'B' ? [{ key: 'carrier', label: '运营商机房' }] : [])]);
const rackType = ref(''), rackState = ref(''), rackRoom = ref(''), rackSearch = ref(''), rackPage = ref(1);
const racksLoading = ref(false);
const rackRooms = computed(() => (overview.value.rooms || []).filter((r: Dict) => tab.value !== 'carrier' || r.carrier));
const rackRoomIds = computed(() => new Set(rackRooms.value.map((room: Dict) => room.id)));
const stateRacks = computed(() => (overview.value.racks || []).filter((r: Dict) => (!rackType.value || r.rack_type === rackType.value) && (!rackState.value || r.state === rackState.value || rackState.value === 'powered' && ['formal','test'].includes(r.state)) && (!rackRoom.value || r.room === rackRoom.value) && r.rack.includes(rackSearch.value.toUpperCase()) && rackRoomIds.value.has(r.room)));
const paginationPages = (current: number,total: number) => [...new Set([1,total,...Array.from({length:5},(_,i)=>current+i-2)])].filter(p=>p>=1 && p<=total).sort((a,b)=>a-b);
const rackPageNumbers = computed(() => paginationPages(rackPage.value,Math.max(1,Math.ceil(stateRacks.value.length/50))));
watch(() => tab.value === 'racks' || tab.value === 'carrier' ? stateRacks.value.length : 0, n => { rackPage.value = Math.min(rackPage.value,Math.max(1,Math.ceil(n/50))); });
const unnumberedCount = (room: Dict) => {
  // Only carrier-room gaps are attributed to the network inventory in cabinet_power.overview.
  if (rackType.value && !(room.carrier && rackType.value==='网络机柜')) return 0;
  return room.unlocated_counts?.[rackState.value || 'total'] || 0;
};
const unnumberedRooms = computed(() => rackRooms.value.filter((room: Dict) => !rackSearch.value && (!rackRoom.value || room.id === rackRoom.value) && unnumberedCount(room)));
watch(()=>props.scope,()=>{rackType.value='';});
watch([rackState,rackRoom,rackSearch,rackType,tab],() => { rackPage.value = 1; });
function showStateRacks(state: string, room = '', type = ''): void { rackType.value=type; rackState.value = state === 'total' ? '' : state; rackRoom.value = room; rackSearch.value = ''; tab.value = 'racks'; }
async function locateRack(rack: Dict): Promise<void> { tab.value = 'layout'; mapSearch.value = rack.rack; await selectRoom(rack.room); await nextTick(); viewport.value?.querySelector('.found')?.scrollIntoView({ block: 'center', inline: 'center' }); }
function registerCarrier(room: string): void { openEditor(); Object.assign(form,{ room, rack: '', rack_type: '网络机柜', add_inventory: true }); editBaseline = JSON.stringify(form); }
const metricItems = [{ key: 'total', label: '机柜总数' }, { key: 'powered', label: '已上电' }, { key: 'formal', label: '正式电' }, { key: 'test', label: '测试电' }, { key: 'off', label: '未上电 / 已下电' }, { key: 'unknown', label: '待核实' }];
const stateLabels: Dict = { formal: '正式电', test: '测试电', off: '未上电/已下电', unknown: '待核实' };
const stateColors: Dict = { formal: '#ff0000', test: '#ffc000', off: '#00b050', unknown: '#94a3b8' };
const actionOptions = ['上正式电', '上测试电', '测试电转正式电', '正式电转测试电', '下正式电', '下测试电'];
const singleDate = (value: string) => !value || /^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2})?$/.test(value);
let disposed = false, pollTimer: number | undefined, bootstrapTimer: number | undefined, recordSequence = 0, mapSequence = 0, historySequence = 0, initialDataLoaded = false, loadedReadyCount = -1;
let recordAbort: AbortController | undefined, mapAbort: AbortController | undefined, historyAbort: AbortController | undefined;
const scheduleVisible = (callback: () => void, delay: number) => window.setTimeout(() => document.hidden ? scheduleVisible(callback, Math.max(delay, 2000)) : callback(), delay);
const cancelled = (exc: any) => String(exc?.message || '').includes('已取消');
function fail(exc: any): void { error.value = exc?.message || '读取失败，请重试'; }
async function applyBootstrap(data: Dict): Promise<void> {
  if (disposed) return;
  if (!Array.isArray(data.buildings) || !['idle','pending','running','succeeded','failed','partial'].includes(data.status)) throw new Error('本地资料状态暂不可用，请稍后重新连接。');
  bootstrap.value = data;
  bootstrapConnectionError.value = '';
  if (props.scope && bootstrapTargetReady.value && !initialDataLoaded) { await load(); initialDataLoaded = Boolean(overview.value.rooms); }
  if (!props.scope && Number(data.ready || 0) !== loadedReadyCount) { if (await load()) { loadedReadyCount = Number(data.ready || 0); initialDataLoaded = loadedReadyCount > 0; } }
  if (bootstrapActive.value && !disposed) bootstrapTimer = scheduleVisible(pollBootstrap,1000);
}
async function pollBootstrap(startMissing = false): Promise<void> {
  if (disposed || bootstrapReading.value || bootstrapStarting.value) return;
  window.clearTimeout(bootstrapTimer); bootstrapReading.value = true;
  try {
    const data = await read('bootstrap',{},15000);
    await applyBootstrap(data);
    // A failed read never means the local data is missing, and must not start a write.
    if (!disposed && startMissing && data.buildings.some((item: Dict) => item.status === 'idle')) await startBootstrap();
  }
  catch (exc: any) { if (!disposed) { bootstrapConnectionError.value = exc?.message || '本地资料状态暂不可用，请稍后重新连接。'; bootstrapTimer = scheduleVisible(pollBootstrap,4000); } }
  finally { bootstrapReading.value = false; }
}
async function startBootstrap(retryFailed = false): Promise<void> {
  if (disposed || bootstrapActive.value || bootstrapStarting.value || !bootstrap.value.buildings?.length) return;
  window.clearTimeout(bootstrapTimer); bootstrapStarting.value = true; bootstrapConnectionError.value = '';
  try { await applyBootstrap(await write('bootstrap',{ retry_failed:retryFailed })); }
  catch (exc: any) {
    if (!disposed) {
      bootstrapConnectionError.value = exc?.message || '初始化请求结果暂未确认，请稍后重新连接。';
      if (!exc?.status || exc.status >= 500) bootstrapTimer = scheduleVisible(pollBootstrap,4000);
    }
  }
  finally { bootstrapStarting.value = false; }
}
async function load(): Promise<boolean> {
  loading.value = true;
  try {
    if (!props.scope) { buildings.value = (await read('buildings')).buildings; error.value = ''; return true; }
    const next = await read('overview',{summary:'1'});
    if (next.version === overview.value.version) next.racks = overview.value.racks;
    overview.value = next;
    if (!query.sheet) query.sheet = overview.value.sheet_formats?.[0]?.sheet || '';
    error.value = ''; loading.value = false; racksLoading.value = true;
    const racks = await read('racks');
    if (racks.version === overview.value.version) overview.value.racks = racks.items || [];
    return true;
  } catch (exc) { fail(exc); return false; }
  finally { loading.value = false; racksLoading.value = false; }
}
async function loadBatchCount(): Promise<void> { try { batchPendingCount.value = Number((await read('batches',{page_size:'1',status:'todo',...(props.scope?{scope:props.scope}:{})})).pending_count || 0); batchStatusError.value=''; } catch { batchPendingCount.value=-1; batchStatusError.value='上下电待办数量读取失败，当前数量未知'; } }
usePageReadRefresh(url => ['/api/cabinet-power/buildings','/api/cabinet-power/overview','/api/cabinet-power/racks'].includes(url.pathname) && (url.searchParams.get('scope') || '') === props.scope, async () => { await load(); }, () => !loading.value && !disposed && !saving.value && !editorOpen.value);
const job = ref<Dict>({}), exported = ref<Dict>({}), startingJob = ref(false), startingKind = ref(''), pendingExportRequest = ref('');
const pendingWrites = ref<Dict[]>([]), exportList = ref<Dict[]>([]), exportListOpen = ref(false), exportHistoryLoading = ref(false), exportPage = ref(1), exportTotal = ref(0), cleanupTarget = ref<Dict | null>(null);
const exportPageCount = computed(() => Math.max(1,Math.ceil(exportTotal.value/20)));
function exportPhaseLabel(phase:string):string { return ({preparing:'正在准备导出数据…',generating:'正在生成表格…',completed:'导出已完成'} as Dict)[phase] || '正在准备导出数据…'; }
const allExportItems = ref<Dict[]>([]), allExportBusy = ref(false), allExportBatchId = ref(''), allExportStartedAt = ref(''), allExportStatus = ref(''), allExportPhase = ref(''), allExportArchiveUrl = ref(''), allExportRetryAt = ref(0);
const busy = computed(() => startingJob.value || ['pending', 'running'].includes(job.value.status));
const allExportReady = computed(() => 'ABCDE'.split('').every(scope => buildings.value.some(item => item.scope === scope && item.bootstrap_status === 'succeeded')));
const allExportCompleted = computed(() => allExportItems.value.filter(item => item.status === 'succeeded').length);
const resultExportTime = (item:Dict) => { const direct=String(item.result?.created_at || ''); if(direct)return direct; const match=String(item.result?.filename || '').match(/_(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})\.xlsm$/i); return match ? `${match[1]}-${match[2]}-${match[3]} ${match[4]}:${match[5]}:${match[6]}` : ''; };
const allExportTime = computed(() => { const times=allExportItems.value.map(resultExportTime).filter(Boolean).sort(); return times.length ? times[0] === times[times.length-1] ? times[0] : `${times[0]} 至 ${times[times.length-1]}` : allExportStartedAt.value; });
const storageKey = 'cabinet-job:' + props.scope + (props.readOnly ? ':' + props.userId : '');
const exportRequestKey = 'cabinet-export-request:v1:' + props.scope + ':' + (props.userId || 'anonymous');
const allExportStorageKey = 'cabinet-all-export:v2:' + (props.userId || 'anonymous');
const cloudUploadLabel = (item: Dict) => ({ local_only:'仅本地', succeeded:'已归档', replaced:'归档已被新批次覆盖', uploading:'正在归档' }[String(item.cloud_upload_status || '')] || '仅本地');
const allExportStatusLabel = computed(() => allExportStatus.value === 'succeeded' ? '五楼已归档' : allExportStatus.value === 'failed' ? (allExportPhase.value === 'linking' ? '链接待补齐' : '批次未完成') : allExportStatus.value === 'checking' ? '状态待核验' : allExportStatus.value === 'interrupted' ? '任务已中断' : allExportRetryAt.value ? '飞书处理中，稍后自动继续原批次' : ({uploading:'正在上传五份文件',archiving:'正在登记五份文件',linking:'正在写入归档链接',verifying:'正在核验归档',preparing:'正在生成五楼表格'} as Dict)[allExportPhase.value] || '正在导出');
function allExportLabel(item: Dict): string {
  if (item.result?.deleted) return '本地文件已清理';
  if (item.status === 'failed') return '导出失败';
  if (item.status === 'succeeded') return '文件已生成';
  return item.status === 'running' ? exportPhaseLabel(item.phase) : '等待执行';
}
let requestedDownloadJob = '';
const downloadError = ref('');
async function downloadExport(exportId: string): Promise<void> {
  try {
    await downloadFile(api + '/exports/' + encodeURIComponent(exportId) + '/download', { timeoutMs: 600000 });
  } catch {
    if (!disposed && exported.value.export_id === exportId) downloadError.value = '文件已生成，但下载未完成，请点击文件旁的「下载」重试。';
  }
}
async function startJob(path: string): Promise<void> {
  if (props.readOnly && path !== 'exports') return;
  if (busy.value) return; startingJob.value = true; startingKind.value = path; error.value = '';
  let requestId = '';
  try {
    requestId = path === 'exports' ? pendingExportRequest.value || 'single_' + randomHexId() : '';
    if (requestId) downloadError.value = '';
    if (requestId) { pendingExportRequest.value = requestId; taskStorage.setItem(exportRequestKey,JSON.stringify({id:requestId,at:Date.now()})); }
    const started = await write(path,requestId ? {batch_id:requestId} : {});
    if (disposed) return;
    job.value = started;
    requestedDownloadJob = path === 'exports' ? started.job_id : '';
    taskStorage.setItem(storageKey, started.job_id);
    void pollJob();
  } catch (exc: any) { if (requestId && (!exc?.status || exc.status >= 500)) error.value = '导出启动响应未确认，后台可能仍在执行。请点击“继续上次导出”核验原任务。'; else fail(exc); }
  finally { startingJob.value = false; startingKind.value = ''; }
}
async function pollJob(attempt = 0): Promise<void> {
  if (disposed) return;
  try {
    const id = job.value.job_id;
    const current = await read('jobs/' + id);
    if (disposed || job.value.job_id !== id || current.job_id !== id) return;
    job.value = current;
    if (current.kind === 'export' && current.result?.export_id && !current.result.deleted) {
      exported.value = current.result;
      if (requestedDownloadJob === id) {
        requestedDownloadJob = '';
        void downloadExport(current.result.export_id);
      }
    }
    if (['pending', 'running'].includes(job.value.status)) { pollTimer = scheduleVisible(()=>void pollJob(attempt+1),pendingReadDelay(attempt,1800)); return; }
    taskStorage.removeItem(storageKey);
    if (job.value.kind === 'export' && job.value.status === 'succeeded') { pendingExportRequest.value = ''; taskStorage.removeItem(exportRequestKey); }
    if (job.value.status === 'succeeded') {
      if (job.value.kind === 'export') exported.value = job.value.result;
      await load();
      if (tab.value === 'records') await loadRecords(records.value.page || 1);
      if (tab.value === 'layout') await selectRoom(currentRoom.value);
    }
  } catch (exc) { fail(exc); if (!disposed) pollTimer = scheduleVisible(()=>void pollJob(2),4000); }
}
function saveAllExportState(): void {
  if (!allExportBatchId.value) return;
  taskStorage.setItem(allExportStorageKey,JSON.stringify({batch_id:allExportBatchId.value,started_at:allExportStartedAt.value}));
}
function applyAllExportBatch(batch: Dict): void {
  allExportStatus.value = String(batch.status || ''); allExportPhase.value = String(batch.phase || '');
  allExportRetryAt.value = Number(batch.retry_at || 0);
  allExportArchiveUrl.value = String(batch.archive_url || '');
  allExportStartedAt.value = String(batch.created_at || allExportStartedAt.value);
  allExportItems.value = 'ABCDE'.split('').map(scope => ({scope,...(batch.items?.[scope] || {status:'pending'})}));
  if (batch.status === 'failed') error.value = String(batch.error || '五楼归档未完成，请继续原批次。');
  if (batch.status === 'succeeded') { error.value = ''; message.value = '五楼表格已写入同一条多维归档记录。'; }
}
async function pollAllExports(): Promise<void> {
  if (!allExportBatchId.value || disposed) return;
  allExportBusy.value = true;
  let attempt = 0;
  while (!disposed && allExportBatchId.value) {
    try {
      const batch = await read('export-batches/' + allExportBatchId.value,{},12000);
      applyAllExportBatch(batch); saveAllExportState();
      if (batch.status === 'interrupted') { await write('export-batches/' + allExportBatchId.value + '/resume',{}); continue; }
      if (['failed','succeeded'].includes(batch.status)) break;
      await new Promise(resolve => setTimeout(resolve,pendingReadDelay(attempt++,1800)));
    } catch (exc: any) {
      allExportStatus.value = 'checking'; error.value = exc?.message || '批次状态暂未确认，请继续核验原批次。'; break;
    }
  }
  allExportBusy.value = false;
}
function restoreAllExports(): void {
  const raw = taskStorage.getItem(allExportStorageKey);
  if (!raw) return;
  try {
    const saved = JSON.parse(raw);
    if (!/^all_[a-f0-9]{32}$/.test(saved?.batch_id || '')) throw new Error('无效导出状态');
    allExportBatchId.value = saved.batch_id;
    allExportStartedAt.value = String(saved.started_at || '');
    allExportItems.value = 'ABCDE'.split('').map(scope => ({scope,status:'pending'}));
    void pollAllExports();
  } catch { taskStorage.removeItem(allExportStorageKey); }
}
async function startAllExports(): Promise<void> {
  if (allExportBusy.value || !allExportReady.value || ['running','checking','interrupted','failed'].includes(allExportStatus.value)) return;
  allExportBatchId.value = 'all_' + randomHexId();
  allExportStartedAt.value = new Date(Date.now()-new Date().getTimezoneOffset()*60000).toISOString().slice(0,19).replace('T',' ');
  allExportItems.value = 'ABCDE'.split('').map(scope => ({ scope,status:'pending',result:{} }));
  allExportBusy.value = true; allExportStatus.value = 'running'; allExportPhase.value = 'preparing'; allExportArchiveUrl.value = ''; error.value = ''; message.value = ''; saveAllExportState();
  try { applyAllExportBatch(await write('export-batches',{batch_id:allExportBatchId.value})); await pollAllExports(); }
  catch (exc: any) { allExportBusy.value = false; allExportStatus.value = 'checking'; error.value = exc?.message || '批次启动结果待核验，请核验原批次。'; }
}
async function resumeAllExports(): Promise<void> {
  if (!allExportBatchId.value || allExportBusy.value) return;
  try {
    if (allExportStatus.value !== 'checking') applyAllExportBatch(await write('export-batches/' + allExportBatchId.value + '/resume',{}));
    await pollAllExports();
  } catch (exc) { fail(exc); allExportStatus.value = 'checking'; allExportBusy.value = false; }
}
async function refresh(): Promise<void> { invalidateReadCache(); if (bootstrapConnectionError.value || !initialDataLoaded) await pollBootstrap(true); else if (bootstrapHasFailures.value) await startBootstrap(true); else if (props.scope) await startJob('refresh'); else await load(); }
const query = reactive({ q: '', room: '', direction: '', from: '', to: '', sheet: '' }), onlyIssues = ref(false), records = ref<Dict>({}), recordsLoading = ref(false);
const activeFormat = computed(() => overview.value.sheet_formats?.find((f: Dict) => f.sheet === query.sheet));
const moveOverview = ref<Dict>({}), moveLoading = ref(false);
const editorOverview = computed(() => form.scope && form.scope !== props.scope ? moveOverview.value : overview.value);
const editorFormat = computed(() => editorOverview.value.sheet_formats?.find((f: Dict) => f.sheet === form.source));
const totalPages = computed(() => Math.max(1, Math.ceil((records.value.total || 0) / (records.value.page_size || 50))));
const pageNumbers = computed(() => paginationPages(records.value.page || 1,totalPages.value));
const sourceTableWidth = computed(() => (activeFormat.value?.columns || []).reduce((n: number, c: Dict) => n + c.width, 150));
const frozenStyle = (column: Dict) => column.column <= 4 ? { left: (activeFormat.value?.columns || []).filter((c: Dict) => c.column < column.column).reduce((n: number, c: Dict) => n + c.width, 0) + 'px' } : {};
function sourceCell(op: Dict, column: Dict): string {
  if (column.group !== undefined) return op.groups[column.group]?.[column.field] || '';
  if (column.field === 'ordinal') return String(op.meta?.cells?.['1'] || op.ordinal || op.source_row || '');
  if (column.field === 'site') return op.raw_fields?.['机房'] || 'EA118';
  return op[column.field] === undefined || op[column.field] === null ? '' : String(op[column.field]);
}
function groupLabel(index: number, format?: Dict): string {
  if (['D','E'].includes(props.scope)) return index === 0 ? '当前操作' : '历史操作 ' + index;
  const down = format?.sheet?.includes('下电') && !format?.sheet?.includes('上下电');
  if (!down) return index === 0 ? '上电信息' : '转换记录 ' + index;
  if (index === 0) return '上电信息';
  if (index === (format?.groups?.length || 2) - 1) return props.scope === 'C' ? '转换 / 下电信息' : '下电信息';
  return '转换记录';
}
function stateAction(target: string): string {
  const current = String(selectedRack.value?.state || '');
  if (current === target) return '当前为' + (stateLabels[target] || '该状态');
  const action: Dict = { 'off:formal': '上正式电', 'off:test': '上测试电', 'formal:test': '正式电转测试电', 'test:formal': '测试电转正式电', 'formal:off': '下正式电', 'test:off': '下测试电' };
  return action[current + ':' + target] ? '登记' + action[current + ':' + target] : '暂不可登记';
}
function editorGroupLabel(group: Dict, index: number): string {
  if (group?._editing) return group.action ? '本次操作 · ' + group.action : '本次操作';
  return group.action ? `操作记录 ${index + 1} · ${group.action}` : groupLabel(form.groups.indexOf(group), editorFormat.value);
}
async function loadRecords(page = 1): Promise<void> {
  recordAbort?.abort(); recordAbort = new AbortController(); const seq = ++recordSequence; recordsLoading.value = true;
  try { const data = await read('operations', { ...query, issues: String(onlyIssues.value), page, page_size: 50 },90000,recordAbort.signal); if (seq === recordSequence) records.value = data; } catch (exc) { if (!cancelled(exc)) fail(exc); } finally { if (seq === recordSequence) recordsLoading.value = false; }
}
function resetFilters(): void { Object.assign(query, { q: '', room: '', direction: '', from: '', to: '' }); onlyIssues.value = false; void loadRecords(1); }
async function changeTab(key: string): Promise<void> { tab.value = key; if (key === 'carrier') { rackType.value = ''; rackRoom.value = ''; rackState.value = ''; rackSearch.value = ''; } if (key === 'records') await loadRecords(1); if (key === 'layout') await selectRoom(currentRoom.value || overview.value.rooms[0]?.id); }
function showRoomRecords(room: string): void { query.room = room; tab.value = 'records'; void loadRecords(1); }
const mapSearch = ref(''), currentRoom = ref(''), layout = ref<Dict>({}), layoutLoading = ref(false), viewport = ref<HTMLElement>(), zoom = ref(1);
const layoutCache = new Map<string,Dict>();
watch(() => overview.value.version, (version, previous) => { if (previous && version !== previous) layoutCache.clear(); });
const mapRoomsMatchingRack = computed(() => {
  const rackSearch = mapSearch.value.toUpperCase();
  const matchedRooms = new Set<string>();
  for (const rack of overview.value.racks || []) {
    if (rack.rack?.includes(rackSearch)) matchedRooms.add(rack.room);
  }
  return matchedRooms;
});
const filteredRooms = computed(() => (overview.value.rooms || []).filter((room: Dict) =>
  !mapSearch.value || (room.id + ' ' + room.name).includes(mapSearch.value) || mapRoomsMatchingRack.value.has(room.id)));
async function selectRoom(id: string): Promise<void> {
  if (!id) return;
  mapAbort?.abort(); const seq = ++mapSequence; currentRoom.value = id;
  const cacheKey = `${overview.value.version || ''}:${id}`, cached = layoutCache.get(cacheKey);
  if (cached) { layout.value = cached; layoutLoading.value = false; await nextTick(); fitMap(); return; }
  mapAbort = new AbortController(); layoutLoading.value = true; layout.value = {};
  try { const data = await read('rooms/' + id + '/layout',{},90000,mapAbort.signal); if (disposed || seq !== mapSequence) return; layoutCache.set(cacheKey,data); layout.value = data; layoutLoading.value = false; await nextTick(); fitMap(); } catch (exc) { if (!disposed && seq === mapSequence && !cancelled(exc)) fail(exc); } finally { if (seq === mapSequence) layoutLoading.value = false; }
}
function fitMap(): void { if (viewport.value && layout.value.layout) zoom.value = Math.max(.25, Math.min(1.2, (viewport.value.clientWidth - 20) / layout.value.layout.width)); }
function cellStyle(cell: Dict): Dict {
  const s = cell.style || {}, border: Dict = {};
  for (const [edge, value] of Object.entries(s.borders || {}) as [string, Dict][]) border['border-' + edge] = '1px solid ' + (value.color || '#bccadd');
  return { ...border, left: cell.x + 'px', top: cell.y + 'px', width: cell.width + 'px', height: cell.height + 'px', background: cell.color || s.fill || 'transparent', color: cell.rack && cell.state === 'formal' ? '#fff' : s.font_color || '#1e293b', fontSize: Math.max(9, (s.font_size || 10) * 4 / 3) + 'px', fontFamily: s.font_name || 'inherit', fontWeight: s.bold ? 700 : 400, whiteSpace: s.wrap_text ? 'pre-wrap' : 'pre' };
}
const historyOpen = ref(false), historyRoom = ref(''), historyRack = ref(''), history = ref<Dict>({}), historyLoading = ref(false);
const historyError = ref(''), historyMoreLoading = ref(false);
watch(historyOpen, open => { if (!open) { ++historySequence; historyAbort?.abort(); historyLoading.value = false; historyMoreLoading.value = false; } });
const selectedRack = computed(() => history.value.rack_state || (overview.value.racks || []).find((r: Dict) => r.room === historyRoom.value && r.rack === historyRack.value));
const sortedEvents = (events: Dict[]) => [...events].sort((a, b) => (b.actual || '').localeCompare(a.actual || ''));
async function focusModal(): Promise<void> { await nextTick(); (document.querySelector('.cabinet-page .confirm-modal') || document.querySelector('.editor-layer .modal') || document.querySelector('.scrim .modal'))?.querySelector<HTMLElement>('button, input, select')?.focus(); }
async function openHistory(room: string, rack: string): Promise<void> {
  historyAbort?.abort(); historyAbort = new AbortController(); historyRoom.value = room; historyRack.value = rack; historyOpen.value = true; historyLoading.value = true; historyMoreLoading.value = false; historyError.value = ''; history.value = {}; const seq = ++historySequence; void focusModal();
  try { const data = await read('operations', { room, rack, page: 1 },90000,historyAbort.signal); if (!disposed && seq === historySequence) history.value = data; } catch (exc: any) { if (!disposed && seq === historySequence && !cancelled(exc)) historyError.value = exc?.message || '读取失败，请重试'; } finally { if (seq === historySequence) historyLoading.value = false; }
}
function openRecordDetails(op: Dict): void { void openHistory(op.room,op.rack); }
async function moreHistory(): Promise<void> {
  if (!historyOpen.value || historyLoading.value || historyMoreLoading.value || !(history.value.items?.length < history.value.total)) return;
  const seq = historySequence; historyMoreLoading.value = true; historyError.value = '';
  try {
    const data = await read('operations', { room: historyRoom.value, rack: historyRack.value, page: history.value.page + 1 },90000,historyAbort?.signal);
    if (!disposed && seq === historySequence) history.value = { ...data, items: [...history.value.items, ...data.items] };
  } catch (exc: any) { if (!disposed && seq === historySequence && !cancelled(exc)) historyError.value = exc?.message || '读取失败，请重试'; }
  finally { if (seq === historySequence) historyMoreLoading.value = false; }
}
async function editIssue(id: string): Promise<void> {
  const issue = overview.value.issues.find((i: Dict) => i.record_id === id);
  if (!issue) return;
  await openHistory(issue.room, issue.rack);
  const record = history.value.items?.find((o: Dict) => o.record_id === id);
  if (record) openEditor(record);
}
const editorOpen = ref(false), discardDialogOpen = ref(false), deleteRecordConfirmOpen = ref(false), editingId = ref(''), saving = ref(false), saveError = ref(''), form = reactive<Dict>({});
const previewEvidence = ref('');
function imagesWithIds(value:Dict):Dict[] { return (value.evidence_images || []).filter((item:Dict)=>item && item.image_id); }
function documentsWithIds(value:Dict):Dict[] { return (value.evidence_files || []).filter((item:Dict)=>item?.file_id && item.extension==='.pdf'); }
function documentUrl(recordId:string,fileId:string):string { return `/api/cabinet-power/operations/${encodeURIComponent(recordId)}/documents/${encodeURIComponent(fileId)}?scope=${encodeURIComponent(props.scope)}`; }
function evidenceUrl(recordId:string,imageId:string,original=false):string { return `/api/cabinet-power/operations/${encodeURIComponent(recordId)}/evidence/${encodeURIComponent(imageId)}?scope=${encodeURIComponent(props.scope)}${original?'':'&thumbnail=1'}`; }
const saveStatus = ref<Dict>({}), saveQueryError = ref(false);
const saveStorageKey = 'cabinet-upload:' + (props.userId || 'session') + ':' + props.scope;
let savePollTimer: number | undefined;
const saveStepLabel = computed(() => {
  if (saveQueryError.value) return '状态暂未读到，继续核验中…';
  const s=saveStatus.value, stage=s.error_stage === 'directory' ? '机柜基础资料' : '机柜台账';
  const label = s.status === 'queued' ? '请求已受理，等待上传' : s.status === 'checking' ? (s.error_stage === 'schema' ? '正在校验字段' : '正在核对云端版本') : s.status === 'writing' ? '正在上传' + stage : s.status === 'readback' ? '正在回读核验' + stage : s.status === 'local_pending' ? '正在提交本地数据' : s.status === 'unknown' ? '正在查询提交结果' : '正在提交请求';
  return label + (s.elapsed_ms ? ' · ' + Math.floor(s.elapsed_ms/1000) + '秒' : '…');
});
const restoreDialogOpen = ref(false), discardMessage = ref('继续后，当前机柜记录中的修改会丢失。');
const newGroup = (editing = true) => ({ id: 'event_' + Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2, '0')).join(''), action: '', expected: '', actual: '', result: '成功', failure_reason: '', evidence_images: [], evidence_files: [], _editing: editing });
const groupHasBusinessData = (group: Dict) => Boolean(group?.action || group?.expected || group?.actual);
const editableGroups = computed(() => {
  const populated = (form.groups || []).filter((group: Dict) => groupHasBusinessData(group) || group?._editing);
  return populated.length ? populated : (form.groups || []).slice(0, 1);
});
function removeGroup(group: Dict): void { const index = form.groups.indexOf(group); if (index >= 0) form.groups.splice(index, 1); if (!form.groups.length) form.groups.push(newGroup()); }
const draftKey = 'cabinet-draft:' + (props.userId || 'session') + ':' + props.scope;
let pendingDiscard: (() => void) | undefined, draft: Dict | undefined, removeNavigationGuard: (() => void) | undefined, draftTimer: number | undefined;
function flushDraft(): void { window.clearTimeout(draftTimer); if (!editorOpen.value) return; try { draftStorage.setItem(draftKey, JSON.stringify({ scope: props.scope, editingId: editingId.value, form, editBaseline, writeId, writeHash })); } catch { saveError.value = '本机草稿保存失败，请保持页面打开直到保存完成。'; } }
function persistDraft(): void { window.clearTimeout(draftTimer); draftTimer = window.setTimeout(flushDraft,250); }
function clearDraft(): void { window.clearTimeout(draftTimer); draftStorage.removeItem(draftKey); }
function askDiscard(action: () => void, text = '继续后，当前机柜记录中的修改会丢失。'): void { pendingDiscard = action; discardMessage.value = text; discardDialogOpen.value = true; void focusModal(); }
async function restoreDraft(yes: boolean): Promise<void> { restoreDialogOpen.value = false; if (yes && draft) { Object.assign(form, draft.form); editingId.value = draft.editingId; editBaseline = draft.editBaseline; writeId = draft.writeId; writeHash = draft.writeHash; editorOpen.value = true; if (form.scope && form.scope !== props.scope) { moveLoading.value = true; try { moveOverview.value = await read('overview',{scope:form.scope}); } catch (e: any) { saveError.value = e.message; } finally { moveLoading.value = false; } } void focusModal(); } else clearDraft(); draft = undefined; }
watch(form, persistDraft, { deep: true, flush: 'post' });
const editorRacks = computed(() => (editorOverview.value.racks || []).filter((r: Dict) => r.room === form.room));
watch(() => [form.room,form.rack,form.scope],() => { if (editorOpen.value) form.current_rack_type = editorRacks.value.find((r: Dict) => r.rack === form.rack)?.rack_type || ''; });
async function changeRecordScope(scope: string): Promise<void> {
  moveLoading.value = true;
  try { const target = scope === props.scope ? overview.value : await read('overview',{ scope }); moveOverview.value = target; form.scope = scope; form.room = ''; form.rack = ''; form.confirm_scope_move = false; form.source = target.sheet_formats.find((f: Dict) => (f.sheet.includes('下电') && !f.sheet.includes('上下电')) === (form.category === 'down'))?.sheet || target.sheet_formats[0].sheet; }
  catch (e: any) { saveError.value = e.message; } finally { moveLoading.value = false; }
}
let editBaseline = '', writeId = '', writeHash = '';
function openEditor(op?: Dict): void {
  if (props.readOnly) return;
  if (saving.value) { if (saveStatus.value.operation_id) void showSubmission(saveStatus.value.operation_id); return; }
  editingId.value = op?.meta?.baseline_correction ? '' : op?.record_id || ''; Object.keys(form).forEach(k => delete form[k]);
  form.scope = props.scope;
  Object.assign(form, { room: op?.room || historyRoom.value || currentRoom.value || '', rack: op?.rack || historyRack.value || '', rack_type: op?.rack_type || '', current_rack_type: op?.current_rack_type || '', power: op?.power ?? '', groups: op ? JSON.parse(JSON.stringify(op.groups)) : [newGroup()], source: op?.source || op?.display_sheet || query.sheet, category: op?.category || (['D','E'].includes(props.scope) ? 'mixed' : 'up'), expected_version: op?.version || '', original_scope: op?.scope || '', confirm_scope_move: false });
  if (!op) changeEditorSheet();
  if (!form.groups.length) form.groups = [newGroup()];
  writeId = ''; writeHash = ''; saveError.value = ''; editBaseline = JSON.stringify(form); discardDialogOpen.value = false; editorOpen.value = true; void focusModal();
}
function openPowerEditor(): void {
  if (props.readOnly) return;
  const rack=selectedRack.value; if (!rack || saving.value) return;
  Object.keys(form).forEach(k=>delete form[k]);
  Object.assign(form,{scope:props.scope,room:rack.room,rack:rack.rack,power:rack.power ?? '',expected_version:rack.power_version,power_only:true});
  editingId.value=''; writeId=''; writeHash=''; saveError.value=''; editBaseline=JSON.stringify(form);
  editorOpen.value=true; void focusModal();
}
const isResidualEmptyRecord = (op: Dict): boolean => !op.events?.length && !op.source_row;
function requestDeleteEmptyRecord(op: Dict): void { if (!canDelete.value) return; openEditor(op); deleteRecordConfirmOpen.value = true; void focusModal(); }
function changeEditorSheet(): void {
  const format = overview.value.sheet_formats?.find((f: Dict) => f.sheet === form.source);
  form.groups = (format?.groups || [{}]).map(() => newGroup(false));
  form.category = form.source.includes('上下电') ? 'mixed' : form.source.includes('下电') ? 'down' : 'up';
}
function requestSheetChange(event: Event): void { const select = event.target as HTMLSelectElement, selected = select.value; select.value = form.source; const change = () => { form.source = selected; changeEditorSheet(); }; if (form.groups.some((g: Dict) => g.action || g.actual || g.expected)) askDiscard(change, '切换工作表会清空当前操作明细。'); else change(); }
function closeEditor(): void { if (saving.value) return; const close = () => { clearDraft(); editorOpen.value = false; if (historyOpen.value) void focusModal(); }; if (JSON.stringify(form) !== editBaseline) askDiscard(close); else close(); }
function resolveDiscardConfirmation(confirmed: boolean): void { discardDialogOpen.value = false; const action = pendingDiscard; pendingDiscard = undefined; if (confirmed) action?.(); void focusModal(); }
async function openStateSwitch(target: string): Promise<void> {
  const rack = selectedRack.value; if (!rack || rack.state === 'unknown') return;
  const actions: Dict = { 'off:formal': '上正式电', 'off:test': '上测试电', 'formal:test': '正式电转测试电', 'test:formal': '测试电转正式电', 'formal:off': '下正式电', 'test:off': '下测试电' };
  const rows = await read('operations', { room: rack.room, rack: rack.rack, page_size: '100' });
  const activeRecord = (rows.items || []).find((item: Dict) => item.record_id === rack.latest_success?.record_id);
  if (rack.state !== 'off' && !activeRecord) { fail(new Error('找不到当前上电周期对应的台账记录，请刷新本楼资料后重试。')); return; }
  const existing = ['D','E'].includes(props.scope) ? rows.items?.[0] : (target !== 'off' ? activeRecord : undefined);
  openEditor(existing);
  Object.assign(form, { room: rack.room, rack: rack.rack, rack_type: rack.rack_type, power: rack.power ?? '', category: target === 'off' ? 'down' : 'up', target_state: target, expected_state: rack.state, expected_latest_time: rack.last_operation });
  const group = { ...newGroup(), action: actions[rack.state + ':' + target] };
  if (existing && ['D','E'].includes(props.scope)) { form.primary_index = 0; form.groups = [group, ...(existing.groups || []).filter(groupHasBusinessData)]; }
  else if (existing) { form.primary_index = 0; form.groups = [...(existing.groups || []).filter(groupHasBusinessData), group]; }
  else {
    const format = overview.value.sheet_formats.find((f: Dict) => (f.sheet.includes('下电') && !f.sheet.includes('上下电')) === (target === 'off'));
    form.source = format.sheet; changeEditorSheet();
    form.groups = target === 'off'
      ? [...(activeRecord?.groups || []).filter(groupHasBusinessData), group]
      : [group];
    form.primary_index = target === 'off' ? form.groups.length - 1 : 0;
  }
}
async function saveRecord(confirmedDelete = false): Promise<void> {
  if (editingId.value && !(form.groups || []).some(groupHasBusinessData) && !canDelete.value) { saveError.value = '当前账号无权删除记录，请保留操作内容后再保存。'; return; }
  if (saving.value || moveLoading.value) return;
  if (editingId.value && !(form.groups || []).some(groupHasBusinessData) && !confirmedDelete) { deleteRecordConfirmOpen.value = true; void focusModal(); return; }
  const hash = JSON.stringify(form);
  if (writeId && hash === writeHash && pendingWrites.value.some(p=>p.operation_id === writeId)) { await resumePending(writeId); return; }
  saving.value = true; saveError.value = ''; saveStatus.value = {}; saveQueryError.value = false; message.value = '';
  if (hash !== writeHash) { writeId = Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2, '0')).join(''); writeHash = hash; }
  flushDraft();
  try {
    saveStatus.value = await write((form.power_only ? 'rack-power' : editingId.value ? 'operations/' + editingId.value : 'operations') + '?defer=1', { ...form, operation_id: writeId }, form.power_only || editingId.value ? 'PATCH' : 'POST');
    saveStatus.value.operation_id = writeId; taskStorage.setItem(saveStorageKey,writeId); void pollSave(writeId);
  } catch (exc: any) {
    saveError.value = exc?.message || '提交结果待核实，输入已保留';
    if (!exc.status || exc.status < 400 || exc.status >= 500) { saveStatus.value = {operation_id:writeId,status:'unknown'}; taskStorage.setItem(saveStorageKey,writeId); void pollSave(writeId); }
    else { saving.value = false; await loadPending(); }
  }
}
async function refreshSavedViews(): Promise<void> {
  await load();
  layoutCache.clear();
  await Promise.all([loadPending(),...(tab.value === 'records' ? [loadRecords(records.value.page || 1)] : []),...(tab.value === 'layout' ? [selectRoom(currentRoom.value)] : []),...(historyOpen.value ? [openHistory(historyRoom.value,historyRack.value)] : [])]);
}
async function pollSave(id: string, attempt = 0): Promise<void> {
  if (disposed) return;
  try {
    const state = await read('writes/' + id,{},8000); if (disposed) return;
    saveStatus.value = state; saveQueryError.value = false;
    if (state.status === 'completed') {
      if (taskStorage.getItem(saveStorageKey) === id) taskStorage.removeItem(saveStorageKey);
      try { if (JSON.parse(draftStorage.getItem(draftKey) || '{}').writeId === id) clearDraft(); } catch {}
      if (writeId === id) editorOpen.value = false;
      saving.value = false; saveError.value = ''; message.value = state.delete ? '统计记录已从飞书和本地台账删除。' : '已保存到飞书，回读核验成功。'; await refreshSavedViews(); return;
    }
    if (state.status === 'cancelled') { if (taskStorage.getItem(saveStorageKey) === id) taskStorage.removeItem(saveStorageKey); saving.value = false; await loadPending(); return; }
    if (['pending','conflict'].includes(state.status)) { saving.value = false; saveError.value = state.error || '上传尚未完成，输入已保留'; await loadPending(); return; }
    savePollTimer = scheduleVisible(() => void pollSave(id, attempt+1),pendingReadDelay(attempt,900));
  } catch (e: any) {
    if (disposed) return;
    if (e.status === 404) { saving.value = false; saveError.value = '暂未查到上传记录，输入已保留，请使用原操作再次保存。'; if (taskStorage.getItem(saveStorageKey) === id) taskStorage.removeItem(saveStorageKey); return; }
    saveQueryError.value = true; savePollTimer = scheduleVisible(() => void pollSave(id,2),4000);
  }
}
function resolveRecordDelete(confirmed: boolean): void { deleteRecordConfirmOpen.value = false; if (confirmed) void saveRecord(true); else void focusModal(); }
async function showSubmission(id: string): Promise<void> {
  try {
    const saved = await read('writes/' + id,{details:'1'}), payload = {...saved.request}; delete payload.operation_id;
    Object.keys(form).forEach(k => delete form[k]); Object.assign(form,payload); editingId.value = saved.record_id || ''; writeId = id; writeHash = JSON.stringify(form); editBaseline = writeHash;
    if (!form.power_only) form.groups ||= []; editorOpen.value = true;
    if (form.scope && form.scope !== props.scope) moveOverview.value = await read('overview',{scope:form.scope});
    void focusModal();
  } catch (e) { fail(e); }
}
async function loadPending(): Promise<void> { if (props.scope) try { pendingWrites.value = (await read('writes')).items || []; pendingWritesError.value=''; } catch { pendingWritesError.value='未完成多维写入状态读取失败，请重试核验'; } }
async function resumePending(id: string): Promise<void> { if (saving.value) return; saving.value = true; saveQueryError.value = false; try { saveStatus.value = await write('writes/' + id + '/resume?defer=1', {}); taskStorage.setItem(saveStorageKey,id); void pollSave(id); } catch (e) { saving.value = false; fail(e); await loadPending(); } }
function reconcilePending(id: string): void {
  askDiscard(() => { saving.value = true; saveStatus.value = {status:'checking',error_stage:'main'}; window.clearTimeout(savePollTimer);
    void write('writes/' + id + '/reconcile', {}).then(async () => { clearDraft(); editorOpen.value = false; if (taskStorage.getItem(saveStorageKey) === id) taskStorage.removeItem(saveStorageKey); await refreshSavedViews(); }).catch(fail).finally(()=>{saving.value = false; saveStatus.value = {};});
  }, '将载入云端最新记录。原提交内容保留在上传日志中。');
}
async function showExports(page=1): Promise<void> { exportListOpen.value = true; exportHistoryLoading.value = true; error.value = ''; try { const data=await read('export-history',{page:String(page),page_size:'20'});exportList.value=data.items||[];exportPage.value=Number(data.page||1);exportTotal.value=Number(data.total||0); } catch (e) { fail(e); } finally { exportHistoryLoading.value = false; } }
function confirmCleanup(item: Dict): void { cleanupTarget.value = item; }
async function resolveExportCleanup(confirmed: boolean): Promise<void> {
  const item = cleanupTarget.value; cleanupTarget.value = null;
  if (!confirmed || !item) return;
  item._cleaning = true;
  try {
    await write('exports/' + item.export_id + '/cleanup', { scope:item.scope });
    if (exported.value.export_id === item.export_id) exported.value = {};
    for (const entry of allExportItems.value) if (entry.result?.export_id === item.export_id) entry.result.deleted = true;
    saveAllExportState(); message.value = '本地导出文件已清理，云端归档不受影响。';
    await showExports();
  } catch (exc) { fail(exc); }
  finally { item._cleaning = false; }
}
function keyboard(e: KeyboardEvent): void {
  if (isAssistantEvent(e)) return;
  if (previewEvidence.value) { if (e.key === 'Escape') { e.preventDefault(); previewEvidence.value = ''; } else if (e.key === 'Tab') { e.preventDefault(); document.querySelector<HTMLElement>('.evidence-preview>button')?.focus(); } return; }
  if (!editorOpen.value && !historyOpen.value && !discardDialogOpen.value && !restoreDialogOpen.value && !exportScheduleOpen.value) return;
  if (e.key === 'Escape') { e.preventDefault(); if (exportScheduleOpen.value) exportScheduleOpen.value = false; else if (discardDialogOpen.value) resolveDiscardConfirmation(false); else if (restoreDialogOpen.value) restoreDraft(false); else if (editorOpen.value) closeEditor(); else historyOpen.value = false; return; }
  if (e.key !== 'Tab') return;
  const modal = document.querySelector('.cabinet-page .confirm-modal') || document.querySelector(exportScheduleOpen.value ? '.export-schedule-modal' : editorOpen.value ? '.editor-layer .modal' : '.scrim .modal');
  const nodes = Array.from(modal?.querySelectorAll<HTMLElement>('button:not(:disabled), input:not(:disabled), select:not(:disabled), textarea:not(:disabled), a[href]') || []);
  const first = nodes[0], last = nodes[nodes.length - 1];
  if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last?.focus(); }
  if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first?.focus(); }
}
watch(previewEvidence,value=>{if(value)void nextTick(()=>document.querySelector<HTMLElement>('.evidence-preview>button')?.focus());});
onMounted(async () => {
  window.addEventListener('keydown', keyboard);
  window.addEventListener('pagehide', flushDraft);
  removeNavigationGuard = registerNavigationGuard((_target, proceed) => { if (saving.value && editorOpen.value) return false; if (!editorOpen.value || JSON.stringify(form) === editBaseline) return true; askDiscard(() => { clearDraft(); editorOpen.value = false; proceed(); }); return false; });
  if (props.scope) {
    try {
      const savedRequest = JSON.parse(taskStorage.getItem(exportRequestKey) || '{}');
      if (/^single_[a-f0-9]{32}$/.test(savedRequest.id) && Date.now() - Number(savedRequest.at) < 24*60*60*1000) pendingExportRequest.value = savedRequest.id;
      else taskStorage.removeItem(exportRequestKey);
    } catch { taskStorage.removeItem(exportRequestKey); }
    const savedJob = taskStorage.getItem(storageKey);
    if (savedJob && /^[a-f0-9]{32}$/.test(savedJob)) { job.value = { job_id:savedJob,status:'pending',kind:'export' }; void pollJob(); }
    else {
      if (savedJob) taskStorage.removeItem(storageKey);
      if (pendingExportRequest.value) void startJob('exports');
    }
  }
  if (props.readOnly) { await load(); return; }
  if (!props.scope) restoreAllExports();
  await pollBootstrap(true); if (disposed) return;
  void loadBatchCount();
  await loadPending(); if (disposed) return;
  const uploadId = taskStorage.getItem(saveStorageKey);
  if (uploadId && /^[A-Za-z0-9_-]{16,128}$/.test(uploadId)) { saving.value = true; saveStatus.value = {operation_id:uploadId,status:'queued'}; await pollSave(uploadId); if (disposed) return; }
  try { const savedDraft = draftStorage.getItem(draftKey); if (savedDraft && !saving.value) { draft = JSON.parse(savedDraft); if (draft?.scope === props.scope && Array.isArray(draft.form?.groups)) { restoreDialogOpen.value = true; void focusModal(); } } } catch { clearDraft(); }
});
onBeforeUnmount(() => { flushDraft(); disposed = true; recordAbort?.abort(); mapAbort?.abort(); historyAbort?.abort(); removeNavigationGuard?.(); window.removeEventListener('pagehide', flushDraft); window.removeEventListener('keydown', keyboard); window.clearTimeout(pollTimer); window.clearTimeout(bootstrapTimer); window.clearTimeout(savePollTimer); window.clearTimeout(draftTimer); });

useUsagePage('cabinet', () => 'cabinet/' + tab.value);
</script>

<style scoped>
.summary-type-warning { margin: 0; padding: 12px 16px; color: #865211; background: #fff8e8; font-size: 13px; }
.room-totals { font-weight: 650; background: #edf3fb; border-top: 2px solid #c7d7eb; }
.cabinet-page { width: 100%; box-sizing: border-box; }
@media(max-width:640px){.cabinet-page .heading-title{grid-column:1/-1;min-width:0}}
@media(min-width:1000px){.cabinet-page .buildings{grid-template-columns:repeat(5,minmax(0,1fr))}.cabinet-page .building{padding:18px 14px}.cabinet-page .building-stats{flex-wrap:wrap}.building-stats>span{min-width:0}.building p{overflow-wrap:anywhere}}
.table-wrap:has(>table[aria-label="机柜状态明细"]){max-height:60vh}.table-wrap table[aria-label="机柜状态明细"] th{position:sticky;top:0;z-index:1}.carrier-summary>div{flex-wrap:wrap}
.bootstrap-notice{align-items:flex-start}.bootstrap-copy{display:grid;flex:1;gap:8px;min-width:320px}.bootstrap-copy progress{width:100%;height:8px;accent-color:#1764dd}.bootstrap-buildings{display:flex;flex-wrap:wrap;gap:6px}.bootstrap-buildings span{border:1px solid #d4dfed;border-radius:6px;padding:3px 7px;background:#fff;color:#60768c;font-size:11px}.bootstrap-buildings .status-succeeded{border-color:#bee8d6;color:#167953}.bootstrap-buildings .status-running{border-color:#9fc5f5;color:#175dbb}.bootstrap-buildings .status-failed{border-color:#f8c9cd;color:#ae283e}
.metric-link{border:0;background:transparent;border-radius:0;display:flex;flex-direction:column;align-items:flex-start;width:100%;padding:0}.carrier-summary>div{display:flex;align-items:center;gap:20px;padding:16px 0;border-bottom:1px solid #dce6f1}.rack-map-link{margin-left:20px;color:#60768c}.building-loading{display:grid;place-items:center;gap:8px;flex:1;color:#60768c;text-align:center}.building-loading strong{font-size:16px}.building-loading small{max-width:100%;overflow-wrap:anywhere}.building:disabled{opacity:1;background:#f4f7fb}.building:disabled .building-title{color:#6c8198}
.cabinet-page{max-width:1800px;margin:auto;padding:24px;color:#203650;background:#f7f9fc;min-height:80vh;font-size:14px;letter-spacing:0}.heading{display:flex;align-items:center;gap:18px;margin-bottom:22px}.heading-title{flex:1;min-width:0}h1{font-size:26px;margin:0 0 8px}h2{font-size:20px;margin:0}h3{font-size:16px;margin:0}.heading p,.building p{margin:0;color:#63768c;font-size:12px}.actions{display:flex;gap:8px;flex-wrap:wrap;align-items:center}button,a,input,select,textarea{font:inherit}button,.actions a,.notice a{display:inline-flex;gap:6px;align-items:center;justify-content:center;border:1px solid #d4dfed;border-radius:6px;padding:9px 12px;min-height:38px;background:#fff;color:#214969;text-decoration:none;cursor:pointer}button:hover:not(:disabled){background:#edf5ff;border-color:#8db7ec}button:disabled{opacity:.45;cursor:not-allowed}button:focus-visible,a:focus-visible,input:focus-visible,select:focus-visible,textarea:focus-visible{outline:3px solid #76aaf0;outline-offset:2px}.primary{background:#1764dd;color:white;border-color:#1764dd}.primary:hover:not(:disabled){background:#1154bc;color:white}.notice{display:flex;gap:10px;align-items:center;flex-wrap:wrap;padding:12px 16px;margin:12px 0;background:#ebf4ff;border:1px solid #cbdffb;border-radius:6px;overflow-wrap:anywhere}.notice button,.notice a{margin-left:auto}.notice.danger{background:#fff0f1;border-color:#f8c9cd;color:#ae283e}.notice.success{background:#eaf9f2;border-color:#bee8d6;color:#167953}.buildings{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:18px}.building{display:flex;flex-direction:column;align-items:stretch;text-align:left;padding:22px;gap:24px;border-radius:8px;min-height:245px}.building-title{display:flex;align-items:center;gap:12px}.building-title svg:last-child{margin-left:auto}.building>strong{font-size:36px}.building strong small{display:inline;margin-left:8px;font-size:13px}.building-stats{display:flex;justify-content:space-between;gap:8px;font-size:12px}.building-stats b{display:block;margin-top:8px;font-size:22px}.metrics{display:grid;grid-template-columns:repeat(5,1fr);border-block:1px solid #dbe4ef;background:#fff;padding:18px 0;margin:20px 0}.metrics>div{display:flex;flex-direction:column;gap:8px;padding:0 20px;border-right:1px solid #edf1f6}.metrics strong{font-size:30px}.metrics .formal strong,.formal-text{color:#c42d48}.metrics .test strong,.test-text{color:#946800}.metrics .off strong,.off-text{color:#16855c}.metrics .unknown strong{color:#657990}.tabs{display:flex;align-items:center;gap:8px;margin:20px 0;border-bottom:1px solid #dbe4ef;padding-bottom:12px}.tabs .active,.room-sidebar .active{background:#eaf2ff;color:#175dbb;border-color:#bcd4f9}.tabs>span{margin-left:auto;color:#65768b;font-size:12px}.table-wrap{overflow:auto;background:#fff}table{width:100%;border-collapse:collapse;white-space:nowrap;font-size:13px}th{text-align:left;background:#edf3fa;color:#425c77;padding:13px 12px;font-weight:600}td{padding:12px;border-bottom:1px solid #e8eef5}tbody tr:hover{background:#f8fbff}small{display:block;font-size:11px;color:#687e96;margin-top:5px}.link{padding:0;border:0;background:transparent;color:#175ebd;min-height:28px;text-align:left;display:inline-block}.icon-button{width:36px;height:36px;padding:0}.filter-bar{display:flex;flex-wrap:wrap;gap:9px;align-items:center;margin:16px 0}.search{display:flex;align-items:center;gap:7px;padding:0 10px;border:1px solid #ccd9e8;border-radius:6px;background:#fff}.search input{border:0;min-width:0;width:100%;padding-left:0}input,select,textarea{padding:9px;border:1px solid #ccd9e8;border-radius:5px;color:#263f5b;background:#fff;box-sizing:border-box;max-width:100%;min-height:38px}.checkbox{display:flex;align-items:center;gap:6px}.checkbox input{min-height:auto}.pagination{display:flex;gap:8px;align-items:center;justify-content:flex-end;margin-top:15px}.pagination>span:first-child{margin-right:auto;color:#60768c}.pagination .page-number{width:38px;padding:0}.pagination .page-number.active{background:#1764dd;border-color:#1764dd;color:#fff}.pagination .ellipsis{color:#60768c}.empty{padding:40px;text-align:center;color:#697f94}.map-shell{display:grid;grid-template-columns:185px minmax(0,1fr);gap:16px}.room-sidebar{display:flex;flex-direction:column;gap:8px}.room-sidebar>button{display:flex;justify-content:space-between;text-align:left}.room-sidebar small{margin:0}.map-main{min-width:0}.map-toolbar{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:12px;margin-bottom:12px}.legend{display:flex;gap:12px;flex-wrap:wrap;font-size:12px}.legend span{display:flex;align-items:center;gap:5px}i{display:inline-block;width:10px;height:10px;border-radius:2px;flex-shrink:0}.map-viewport{overflow:auto;max-height:70vh;min-height:350px;background:#fff;border:1px solid #d5e1ef;padding:8px}.map-canvas{position:absolute;transform-origin:top left}.map-cell{position:absolute;box-sizing:border-box;overflow:hidden;margin:0;padding:0 2px;border-radius:0;display:flex;align-items:center;justify-content:center;min-height:0;line-height:1.2;user-select:none;border:0}.map-cell.found{outline:3px solid #095fd4;outline-offset:1px;z-index:2}.rack-list{display:flex;flex-wrap:wrap;gap:8px}.issues{margin-top:20px;border-top:1px solid #e1d8c5;padding-top:15px}summary{cursor:pointer;color:#536a82;font-weight:600}.issue-scroll{max-height:320px;overflow:auto;margin-top:12px}.issue-row{display:flex;width:100%;text-align:left;justify-content:flex-start;gap:12px;border:0;border-bottom:1px solid #f1e6d2;background:#fffaf1;border-radius:0}.issue-row svg{margin-left:auto;flex-shrink:0}.issue-row small{margin:0}.scrim{position:fixed;inset:0;background:#152b4666;z-index:140;display:flex;justify-content:flex-end}.modal{background:#fff;display:flex;flex-direction:column;max-height:100%;outline:0;box-shadow:-12px 0 50px #12345820}.modal header{display:flex;justify-content:space-between;align-items:center;padding:20px;border-bottom:1px solid #dce6f1;gap:12px}.modal header p{margin:8px 0 0;color:#627b94}.drawer{width:min(680px,100vw);height:100%}.drawer-body{overflow:auto;padding:20px;flex:1}.section-title{display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:14px}.history-record{padding:20px 0;border-bottom:1px solid #dce6f1}.timeline{list-style:none;padding:0;margin:12px 0}.timeline li{position:relative;border-left:2px solid #ccdbec;padding:0 0 20px 18px;margin-left:4px;display:flex;flex-direction:column;gap:7px}.timeline li:before{content:'';position:absolute;left:-5px;top:5px;width:8px;height:8px;background:#427fd1;border-radius:50%}.timeline time{color:#60788f;font-size:12px}.raw-group{display:grid;grid-template-columns:1fr 1fr;gap:12px;border-bottom:1px solid #dce6f1}.raw-group pre{white-space:pre-wrap;overflow-wrap:anywhere;font:inherit}.editor-layer{z-index:160;justify-content:center;align-items:center}.editor{width:min(1050px,96vw);max-height:94vh;border-radius:8px}.editor form{min-height:0;display:flex;flex-direction:column}.editor-body{padding:20px;overflow:auto}.form-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:16px;margin-bottom:24px}.form-grid label,.group-editor label{display:flex;flex-direction:column;gap:6px;font-size:12px;color:#4a6581}.group-editor{display:grid;grid-template-columns:65px minmax(140px,1fr) minmax(160px,1fr) minmax(160px,1fr) 38px;gap:10px;align-items:center;margin:14px 0;padding:12px 0;border-top:1px solid #e0e8f1}.group-editor textarea{resize:vertical;white-space:pre-wrap;min-height:70px;width:100%}.group-editor button{padding:0;width:36px;height:36px}.editor footer{display:flex;align-items:center;justify-content:flex-end;gap:10px;border-top:1px solid #dce6f1;padding:16px 20px;flex-shrink:0}.editor footer span{margin-right:auto;display:flex;gap:8px;align-items:center}.spin{animation:spin 1s linear infinite}@keyframes spin{to{transform:rotate(360deg)}}@media(max-width:900px){.heading{flex-wrap:wrap}.heading>.actions{width:100%}.metrics>div{padding:0 10px}.map-shell{grid-template-columns:140px minmax(0,1fr)}.form-grid{grid-template-columns:1fr 1fr}.group-editor{grid-template-columns:1fr 1fr}.group-editor>b{grid-column:1/-1}.group-editor button{justify-self:end}.group-editor label{min-width:0}.issue-row{flex-wrap:wrap}}@media(max-width:640px){.cabinet-page{padding:14px}.heading{gap:10px}h1{font-size:22px}.metrics{grid-template-columns:repeat(2,1fr);gap:18px}.metrics strong{font-size:26px}.metrics>div{border:0}.tabs{flex-wrap:wrap}.tabs>span{width:100%;margin:4px 0}.map-shell{display:flex;flex-direction:column}.room-sidebar{flex-direction:row;overflow:auto;align-items:center}.room-sidebar>.search{min-width:160px}.room-sidebar>button{min-width:110px;flex-direction:column}.map-toolbar .actions{width:100%}.editor{width:100vw;height:100dvh;max-height:100dvh;border-radius:0}.editor form{flex:1}.editor-body{padding:14px;flex:1}.group-editor{grid-template-columns:1fr}.group-editor>b{grid-column:auto}.form-grid{gap:12px}.pagination{gap:7px}.state-actions button{flex:1}.filter-bar>select{max-width:100%}.notice{font-size:13px}.building{min-height:230px}.issue-row{gap:6px}.issue-row>span{white-space:normal}.raw-group{grid-template-columns:1fr}}@media(prefers-reduced-motion:reduce){*{animation:none!important;transition:none!important}}
.count-badge{display:inline-grid;place-items:center;min-width:20px;height:20px;padding:0 4px;border-radius:10px;background:#c42d48;color:#fff;font-size:11px;font-weight:700}
.all-export-panel{margin:12px 0;border-block:1px solid #dce6f1;padding:10px 0}.all-export-panel>.section-title{flex-wrap:wrap;gap:8px;margin-bottom:8px}.all-export-panel h3{font-size:14px}.all-export-meta{display:flex;align-items:center;gap:6px 12px;flex-wrap:wrap;color:#60768c;font-size:12px}.all-export-items{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:8px}.all-export-items>div{display:grid;grid-template-columns:minmax(0,1fr) 18px auto;align-items:center;gap:5px;min-width:0;padding:8px 10px;background:#fff;border:1px solid #e8eef5;border-radius:6px}.all-export-items>div>strong{grid-column:1;grid-row:1;font-size:13px}.all-export-items>div>span{grid-column:1/-1;min-width:0;font-size:12px;overflow-wrap:anywhere}.all-export-items small{grid-column:1/-1;margin:0;color:#ae283e;white-space:normal;overflow-wrap:anywhere}.all-export-items a{display:inline-flex;align-items:center;gap:4px;min-height:28px;color:#175ebd;text-decoration:none;font-size:12px}
.all-export-items>div>.export-item-icon{grid-column:2;grid-row:1;min-height:18px}.all-export-items .export-item-icon:empty{display:none}.export-item-actions{grid-column:3;grid-row:1;display:flex;align-items:center;justify-content:flex-end;gap:8px;min-width:0}
.sheet-tabs{display:flex;gap:8px;margin:16px 0;flex-wrap:wrap}.sheet-tabs button{border-radius:6px}.sheet-tabs .active{background:#eaf2ff;border-color:#9ebfe8;color:#175dbb}.sheet-tabs small{display:inline;margin:0;padding-left:5px}.source-table-wrap{max-height:66vh;position:relative;border:1px solid #dce6f1}.source-table{table-layout:fixed;min-width:100%;white-space:normal}.source-table th{position:sticky;top:0;z-index:3}.source-table td{white-space:pre-wrap;overflow-wrap:anywhere;vertical-align:top;font-size:12px;line-height:1.65}.source-table .frozen{position:sticky;z-index:2;background:#fff;border-right:1px solid #e3eaf3}.source-table th.frozen{z-index:4;background:#edf3fa}.source-table .row-actions{position:sticky;right:0;background:#fff;border-left:1px solid #e3eaf3;z-index:2;text-align:center}.source-table th.row-actions{z-index:4;background:#edf3fa}.source-table .source-issue td{background:#fffaf0}.source-table .icon-button{margin:0 3px}.group-editor{grid-template-columns:100px minmax(140px,1fr) minmax(160px,1fr) minmax(160px,1fr) 38px}.group-editor input{width:100%}
.group-editor.current-operation{padding:12px;border:1px solid #bcd4f9;border-left:4px solid #1764dd;border-radius:6px;background:#edf5ff}.group-editor.current-operation>b{color:#175dbb}.group-editor.history-operation{padding:12px;border:1px solid #e2e8f0;border-left:4px solid #94a3b8;border-radius:6px;background:#f8fafc}.group-editor.history-operation>b{color:#64748b}
.editor-body{border:0;margin:0;min-width:0}.group-editor{grid-template-columns:85px minmax(120px,1fr) minmax(180px,1.2fr) minmax(180px,1.2fr) 80px 36px}
@media(min-width:901px){.metrics{grid-template-columns:repeat(6,minmax(0,1fr))}}
.modal{min-width:0;min-height:0;overflow:hidden;box-sizing:border-box}.modal>header{flex:none}.modal header>div,.modal h2{min-width:0;overflow-wrap:anywhere}.modal header>button{flex:none}
.editor{width:min(1120px,calc(100vw - 48px));max-height:calc(100dvh - 48px)}.editor form{flex:1;min-width:0;min-height:0;overflow:hidden}.editor-body{flex:1;min-height:0;overflow:auto;overscroll-behavior:contain;scrollbar-gutter:stable}.editor-fields{border:0;margin:0;padding:0;min-width:0}.editor-fields:disabled{opacity:.75}.editor footer{flex-wrap:wrap}.editor footer>span{min-width:0;overflow-wrap:anywhere;flex:1}.editor footer>button{flex:none}
.drawer{max-height:100dvh}.drawer-body{min-height:0;min-width:0;overscroll-behavior:contain}.group-editor>*{min-width:0;max-width:100%}.group-editor b,.history-record strong,.timeline b{overflow-wrap:anywhere}.group-editor input,.group-editor textarea{min-width:0}.history-record .section-title>strong{flex:1;min-width:0}.history-record .section-title>button{flex:none}.raw-group{grid-template-columns:minmax(0,1fr) minmax(0,1fr)}.raw-group>*{min-width:0}
.editor .section-title>h3{min-width:0;overflow-wrap:anywhere}.editor .section-title>button{flex:none;white-space:nowrap}.group-editor{align-items:start}.group-editor>b,.group-editor>button{margin-top:22px}.drawer-body{overflow-wrap:anywhere}.editor footer svg{flex-shrink:0}
.event-times,.state-facts{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px;margin:0}.event-times dt,.state-facts dt{font-size:12px;color:#627b94}.event-times dd,.state-facts dd{margin:5px 0 0;overflow-wrap:anywhere;font-size:13px}.event-times time{color:#203650}.state-facts{padding:0 0 18px}
:deep(.confirm-modal){box-sizing:border-box;max-height:calc(100dvh - 48px);overflow:auto;overscroll-behavior:contain}:deep(.confirm-content){min-width:0;overflow-wrap:anywhere}
@media(max-width:1100px){.group-editor{grid-template-columns:75px minmax(0,1fr) minmax(0,1fr) 36px}.group-editor>b{grid-column:1;grid-row:1 / span 2}.group-editor>button{grid-column:4;grid-row:1 / span 2}.group-editor>label{grid-column:auto}.editor{width:calc(100vw - 32px);max-height:calc(100dvh - 32px)}}
@media(max-width:820px){
  .all-export-items{grid-template-columns:repeat(2,minmax(0,1fr))}.all-export-items small{grid-column:1/-1}.all-export-items a{min-height:44px}
  .legacy-room-summary{max-width:100%;overflow:auto}
  .legacy-room-summary table{white-space:nowrap}
  .legacy-room-summary tr>:first-child{position:sticky;left:0;z-index:1;background:var(--cf-surface,#fff)}
  .mobile-card-table{max-height:none!important;overflow-x:hidden;background:transparent}
  .mobile-card-table>table,.mobile-card-table>table>tbody{display:block;width:100%!important;min-width:0!important}
  .mobile-card-table colgroup,.mobile-card-table thead{display:none}
  .mobile-card-table tbody{display:grid!important;gap:10px}
  .mobile-card-table tbody tr{display:block;overflow:hidden;border:1px solid #dce6f1;border-radius:8px;background:#fff}
  .mobile-card-table tbody td{position:static!important;display:flex;width:auto;height:auto;min-height:42px;align-items:flex-start;gap:10px;padding:10px 12px;border-right:0;border-bottom:1px solid #e8eef5;background:transparent!important;white-space:normal;overflow-wrap:anywhere;text-align:left}
  .mobile-card-table tbody td:last-child{border-bottom:0}
  .mobile-card-table tbody td::before{content:attr(data-label);flex:0 0 104px;color:#60758b;font-size:12px;font-weight:700}
  .mobile-card-table tbody td>*{min-width:0}
  .mobile-card-table tbody td>span:not(.rack-map-link){flex:1;white-space:normal}
  .mobile-card-table tbody .row-actions{right:auto;flex-wrap:wrap;justify-content:flex-start}
  .mobile-card-table tbody .empty-cell{display:none}
  .source-table-wrap{border:0}
  .filter-bar>*{flex:1 1 100%;width:100%}
  .pagination{flex-wrap:wrap;justify-content:center}
  .pagination>span:first-child{width:100%;margin:0;text-align:center}
}
.event-failure{margin:4px 0;color:#a93242;overflow-wrap:anywhere}
.history-images{display:flex;gap:8px;flex-wrap:wrap}
.history-images button{width:84px;height:66px;min-height:0;padding:0;overflow:hidden}
.history-images img{width:100%;height:100%;object-fit:contain}
.group-editor .group-evidence{grid-column:2/-1;display:flex;align-items:center;gap:12px;flex-wrap:wrap;min-width:0;padding-top:12px;border-top:1px solid #dce6f1}
.group-editor .group-evidence label{display:flex;flex:1;align-items:center;flex-direction:row;gap:10px;min-width:240px;color:#61768b}
.group-editor .group-evidence input{flex:1;min-width:0;width:min(480px,65vw)}
@media(max-width:820px){.group-editor .group-evidence{grid-column:1/-1}.group-editor .group-evidence label{min-width:0;flex-wrap:wrap}.group-editor .group-evidence input{width:100%}}
.evidence-preview{position:fixed;inset:0;z-index:300;display:grid;place-items:center;padding:52px 24px 24px;background:rgba(15,28,43,.86)}
.evidence-preview img{max-width:100%;max-height:100%;object-fit:contain}
.evidence-preview>button{position:absolute;right:20px;top:12px;width:38px;padding:0}
.heading{display:grid;grid-template-columns:auto minmax(260px,1fr);align-items:center}
.heading-title{min-width:0}
.heading>.actions{grid-column:1/-1;width:100%}
.map-canvas{contain:layout paint style}
.history-documents{display:flex;flex-wrap:wrap;gap:6px 12px;margin-top:8px;min-width:0}
.history-documents a{max-width:100%;color:#175ebd;font-size:12px;overflow-wrap:anywhere}
.rack-power{display:flex;align-items:center;justify-content:space-between;gap:12px;padding-bottom:14px;border-bottom:1px solid #dce6f1;margin-bottom:14px;color:#526b83}
.rack-power strong{margin-left:12px;color:#203650;font-size:17px;font-variant-numeric:tabular-nums}
.power-editor{width:min(460px,96vw);height:auto}.power-form label{display:grid;gap:8px}.power-form p{margin:0 0 16px}.power-form .power-hint{font-size:12px;color:#63768c;line-height:1.6;margin:12px 0 0}
.actions .schedule-button{margin-left:auto}.export-schedule-modal{width:min(430px,94vw);height:auto;max-height:calc(100dvh - 48px);border-radius:8px}.export-schedule-modal form{min-height:0;overflow:auto}.export-schedule-body{padding:20px;display:grid;gap:16px}.export-schedule-body p{margin:0;line-height:1.5}.export-schedule-fields{display:grid;grid-template-columns:1fr 1fr;gap:12px}.export-schedule-fields label{display:grid;gap:6px;min-width:0}.export-schedule-fields input{width:100%;box-sizing:border-box}.schedule-note{color:#61768b;font-size:12px}.export-schedule-modal footer{display:flex;justify-content:flex-end;gap:8px;padding:16px 20px;border-top:1px solid #dce6f1}
</style>
