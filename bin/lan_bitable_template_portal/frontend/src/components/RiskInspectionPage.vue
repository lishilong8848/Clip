<template>
  <NConfigProvider :locale="zhCN" :date-locale="dateZhCN">
  <section class="risk-page" aria-label="风险排查" data-v2-inline-feedback>
    <header class="risk-toolbar" data-v2-navigation>
      <NButton v-if="detail||editor" :disabled="busy||!!pendingPublication" @click="back"><ArrowLeft :size="16" />{{viewLabel}}</NButton>
      <NButton v-else-if="legacy" :disabled="busy" aria-label="返回" @click="navigate(scope?'/?entry=risk_inspection':'/?entry=special')"><ArrowLeft :size="16" />返回</NButton>
      <strong>{{editor==='publish'?'发布风险排查':editor==='base'?'基础模板库':editor==='choose'?'选择基础模板':editor==='history'?'历史模板库':detail?.name||'风险排查'}}</strong>
      <div class="risk-tools"><NButton v-if="!libraryMode" :disabled="busy||unsaved||!!pendingPublication" :loading="loading" title="刷新" aria-label="刷新" @click="reload"><RefreshCw :size="16" /></NButton><template v-if="isManager&&activeView==='published'&&!detail&&!editor"><NButton :disabled="busy||loading" @click="openEditor('base')"><Settings2 :size="16" />基础模板</NButton><NButton :disabled="busy||loading" @click="openEditor('history')"><Library :size="16" />历史模板库</NButton><NButton type="primary" :disabled="busy||loading" @click="openEditor('publish')"><Plus :size="16" />发布排查</NButton></template></div>
    </header>
    <NTabs v-if="!detail&&!editor" class="risk-view-tabs" :value="activeView" type="segment" aria-label="排查工作区" role="tablist" data-v2-navigation @update:value="changeView">
      <NTab v-if="isManager" name="published" role="tab" :aria-selected="activeView==='published'" tabindex="0" @keydown.enter.prevent="changeView('published')" @keydown.space.prevent="changeView('published')">发布管理</NTab>
      <NTab name="mine" role="tab" :aria-selected="activeView==='mine'" tabindex="0" @keydown.enter.prevent="changeView('mine')" @keydown.space.prevent="changeView('mine')">我的排查任务</NTab>
      <NTab name="review" role="tab" :aria-selected="activeView==='review'" tabindex="0" @keydown.enter.prevent="changeView('review')" @keydown.space.prevent="changeView('review')">我的审核任务</NTab>
    </NTabs>
    <NAlert v-if="error&&!confirmation&&!fieldEditor&&!feedbackOpen&&!pendingPublication" type="error" :bordered="false" role="alert">{{error}} <NButton v-if="detail" text :disabled="busy" @click="readLatest">重新读取，保留填写</NButton></NAlert>
    <NAlert v-if="message&&!feedbackOpen" type="info" :bordered="false" role="status">{{message}}</NAlert>
    <NSpin :show="loading">
      <RiskInspectionTemplateLibrary v-if="libraryMode" :key="editor" ref="historyLibrary" :kind="editor==='history'?'history':'base'" :selecting="editor==='choose'" :can-edit-library="canEditTemplate" @reuse="reuseHistory" />
      <template v-else-if="editor==='template'&&template">
        <div class="risk-section-heading"><div><strong>字段配置</strong><span>{{inputFields.length}} 个填写字段</span></div><NButton v-if="canEditTemplate" :disabled="busy||template.fields.length>=80" @click="editField()"><Plus :size="16" />添加字段</NButton></div>
        <NAlert v-if="template.fields.some((field:Dict)=>field.unsupported)" type="warning" :bordered="false">存在关联、公式或其它不支持复制的字段，调整后才可发布。</NAlert>
        <RiskInspectionSheet :fields="template.fields" schema :can-edit="canEditTemplate" :disabled="busy" @edit="editField" @remove-field="field=>ask('delete_field',field)" @required-change="changeRequired" />
        <p class="risk-note">必填字段在排查人提交时校验，发布预填和保存草稿可留空。修改仅用于后续发布，不改变已发布任务；删除字段会移除基础模板对应列的数据。</p>
      </template>
      <form v-else-if="editor==='publish'&&template" class="risk-publish" @submit.prevent="ask('publish')">
        <div class="risk-section-heading"><div><strong>发布信息</strong><NTag size="small" :bordered="false">{{publish.history_template_id?'历史模板：':'基础模板：'}}{{template.name}} · V{{template.revision}}</NTag></div><div class="risk-tools"><NButton :disabled="publicationLocked" @click="openEditor('publish')">更换基础模板</NButton><NButton :disabled="publicationLocked" @click="openEditor('history')"><Library :size="16" />选择历史模板</NButton></div></div>
        <NAlert v-if="template.legacy" type="warning" :bordered="false">原任务未保留原始预填内容，已仅带入字段和事项标题，请核对补充。</NAlert>
        <div class="risk-fields"><label><span>排查表名 *</span><NInput v-model:value="publish.name" :disabled="publicationLocked" :maxlength="120" placeholder="例如：10月电气设备专项排查" :input-props="{'aria-label':'排查表名'}" /></label><label><span>反馈截止时间 *</span><NDatePicker :to="true" v-model:value="publish.deadline" :disabled="publicationLocked" type="datetime" clearable :input-props="{'aria-label':'反馈截止时间'}" /></label><label><span>审核人 *</span><NSelect :to="true" v-model:value="publish.reviewer_ids" :disabled="publicationLocked" multiple filterable :max-tag-count="2" :options="peopleOptions" placeholder="选择审核人" aria-label="审核人" /></label><label><span>接收人员 *</span><NSelect :to="true" v-model:value="selectedPeople" :disabled="publicationLocked" multiple filterable :max-tag-count="2" :options="peopleOptions" placeholder="搜索姓名或工号" aria-label="接收人员" /></label></div>
        <details v-if="selectedRows.length" class="risk-recipients" :open="publish.people.some((p:Dict)=>!p.scopes.length)"><summary><span>接收人员 {{selectedRows.length}} 人</span><span class="risk-scope-summary">{{recipientSummary}}</span><span>人员 / 楼栋</span></summary><div class="risk-recipient-editor"><div v-for="person in selectedRows" :key="person.id"><span>{{person.name}}<small>{{person.employee_no}}</small></span><NSelect :to="true" :disabled="publicationLocked" multiple :max-tag-count="2" :value="publish.people.find((p:Dict)=>p.id===person.id)?.scopes||[]" :options="riskRecipientScopes(person).map((s:string)=>({value:s,label:scopeLabel(s)}))" placeholder="请选择楼栋" :aria-label="person.name+'的接收楼栋'" @update:value="s=>setScopes(person.id,s)" /></div></div></details>
        <div class="risk-fields"><label class="wide"><span>接收经理 *</span><NSelect :to="true" v-model:value="publish.manager_ids" :disabled="publicationLocked" multiple filterable :options="managerOptions" placeholder="选择接收最终结果的经理" aria-label="接收经理" /></label></div>
        <NAlert v-if="pendingPublication&&!busy" type="warning" :bordered="false" role="status" class="risk-publish-recovery"><strong>发布结果尚未确认，原内容已锁定保留。</strong><p v-if="error">{{error}}</p><div class="risk-tools"><NButton :disabled="busy" @click="checkPublication">核验本次发布</NButton><NButton :disabled="busy" @click="publishNow">按原内容重试</NButton></div></NAlert>
        <div class="risk-section-heading"><div><strong>排查事项</strong><span>{{publish.items.length}} 行 · {{inputFields.length}} 个填写字段</span></div><NButton :disabled="publicationLocked||publish.items.length>=100" @click="publish.items.push({title:'',values:{}})"><Plus :size="16" />添加事项</NButton></div>
        <RiskInspectionSheet :fields="template.fields" v-model:items="publish.items" :disabled="publicationLocked" />
        <footer class="risk-footer"><div><strong>{{selectedPeople.length}} 人 · {{assignmentCount}} 项个人任务</strong><span v-if="publishProblems.length&&!pendingPublication" class="risk-publish-missing">待补充：{{publishProblems.slice(0,3).join('；')}}{{publishProblems.length>3?' 等'+publishProblems.length+'项':''}}</span><span v-else class="risk-note">{{pendingPublication?'待核验本次发布':'每位接收人按楼栋独立反馈，任一审核人通过即完成审核'}}</span></div><NButton attr-type="submit" type="primary" :disabled="publicationLocked||!publishValid">确认发布</NButton></footer>
      </form>
      <div v-else-if="editor" class="risk-template-empty"><NEmpty v-if="!loading" description="模板或人员目录未完整读取，已阻止发布"><template #extra><NButton :disabled="busy" @click="reload">重新读取</NButton></template></NEmpty></div>
      <template v-else-if="detail">
        <div class="risk-role-view"><NTag :bordered="false" type="info">{{viewLabel}}</NTag><div class="risk-tools"><NButton v-if="activeView!=='mine'&&hasOwnTask" size="small" :disabled="busy" @click="changeView('mine',detail.id)">切换到我的排查</NButton><NButton v-if="activeView!=='review'&&detail.is_reviewer" size="small" :disabled="busy" @click="changeView('review',detail.id)">进入审核任务</NButton></div></div>
        <div class="risk-toolbar risk-summary"><span>{{detail.owner}}发布 · 审核人 {{riskReviewerNames(detail)}} · 截止 {{date(detail.deadline)}}</span><div class="risk-tools"><NButton v-if="detail.can_manage_release&&detail.status==='active'" size="small" :disabled="busy" @click="openReviewer">更换审核人</NButton><a v-if="detail.url" :href="detail.url" target="_blank" rel="noopener noreferrer">查看结果表 <ExternalLink :size="14" /></a><NButton v-if="activeView==='published'&&detail.can_delete_release" size="small" quaternary type="error" :disabled="busy" @click="ask('delete_release',detail)"><Trash2 :size="15" />删除任务</NButton></div></div>
        <p v-if="detail.final_managers?.length" class="risk-final-push">接收经理：{{detail.final_managers.map((manager:Dict)=>manager.name).join('、')}}</p>
        <NAlert v-if="detail.status!=='active'" type="warning" :bordered="false">{{failedJobs.some((job:Dict)=>job.kind==='publish')?'发布尚未完成，暂不能领取或填写。已创建的结果表会保留，请查看原因并重试原任务，不要重新发布。':'正在创建排查表并登记链接，完成后自动发送邀请。请勿重复发布。'}}</NAlert>
        <div v-if="incompleteJobs.length" class="risk-sync"><span>{{failedJobs.length?'部分云端操作未完成':'云端处理中'}} · {{incompleteJobs.length}} 项</span><NButton v-if="detail.can_manage_release&&failedJobs.some((j:Dict)=>j.status==='failed')" size="small" :disabled="busy" @click="ask('retry')">重试未完成操作</NButton><details v-if="failedJobs.length"><summary>查看原因</summary><p v-for="job in failedJobs" :key="job.id">{{jobLabel(job.kind)}}：{{job.error}}</p></details></div>
        <div v-if="activeView==='mine'&&detail.can_claim" class="risk-claim"><span>需要本人参与时，可领取一份独立任务。</span><NSelect :to="true" v-model:value="claimScope" :disabled="busy" :options="detail.claim_scopes.map((s:string)=>({value:s,label:scopeLabel(s)}))" aria-label="本人领取楼栋" /><NButton type="primary" :disabled="busy||!claimScope" @click="ask('claim')">领取本人任务</NButton></div>
        <RiskInspectionTable v-if="feedbackDetail?.people.length" :key="detail.id+':'+activeView" :detail="feedbackDetail!" :view="activeView" :busy="busy" @open="openFeedback" />
        <NEmpty v-else-if="detail.status==='active'" :description="activeView==='review'?'你不是本次排查的当前审核人':detail.can_claim?'尚未领取本人任务':'本次排查没有分配给本人'" />
        <NDrawer :show="feedbackOpen" placement="right" width="min(760px, 100vw)" :mask-closable="!busy" :close-on-esc="!busy" @update:show="value=>{if(!value)closeFeedback()}">
          <NDrawerContent :title="person?person.name+' · '+scopeLabel(focusedItems[0]?.scope||person.scope):'排查反馈'" :closable="!busy" class="risk-feedback-drawer" data-v2-inline-feedback>
          <main v-if="person" ref="feedbackForm" class="risk-feedback">
            <NAlert v-if="error&&!confirmation" type="error" :bordered="false" role="alert">{{error}} <NButton text :disabled="busy" @click="readLatest">重新读取，保留填写</NButton></NAlert>
            <NAlert v-if="message" type="info" :bordered="false" role="status">{{message}}</NAlert>
            <header class="risk-toolbar"><NTag :bordered="false">{{personProgress(person)}}</NTag><NButton v-if="activeView==='published'&&detail.is_manager&&!person.revoked" type="error" size="small" quaternary :disabled="busy" @click="ask('revoke_person')">撤销该人员</NButton></header>
            <article v-for="item in focusedItems" :key="item.id" class="risk-response" :class="{revoked:item.status==='revoked'}">
              <header><strong>{{item.title}}</strong><NTag size="small" :bordered="false">{{scopeLabel(item.scope||person.scope)}}</NTag><NTag :type="item.status==='approved'?'success':item.status==='returned'?'warning':'default'" size="small">{{statusName(item.status)}}</NTag><NButton v-if="activeView==='published'&&detail.is_manager&&!person.revoked&&item.status!=='revoked'" size="small" quaternary type="error" :disabled="busy" @click="ask('revoke_item',item)">撤销事项</NButton></header>
              <p v-if="item.reason" class="risk-note">{{item.status==='revoked'?'撤销原因':item.reviewed_by||'管理员'}}：{{item.reason}}</p>
              <NAlert v-if="editable(item)&&validationItem===item.id&&missingFields(item).length" type="warning" :bordered="false" role="alert" class="risk-missing-summary"><strong>还有 {{missingFields(item).length}} 项必填信息待补充</strong><div class="risk-tools"><NButton v-for="field in missingFields(item)" :key="field.key" text @click="focusField(field.key)">{{field.field_name}}</NButton></div></NAlert>
              <RiskInspectionFields :fields="detail.fields" :values="editable(item)?drafts[item.id]||item.values:item.values" :system-values="item.system_values" :files="item.files" :disabled="!editable(item)||busy" :invalid-fields="validationItem===item.id?missingFields(item).map((field:Dict)=>field.key):[]" @update:values="v=>drafts[item.id]=v" @files="(field,files)=>uploadFiles(item,field,files)" />
              <details v-if="drafts[item.id]&&!editable(item)" class="risk-local-draft"><summary>本地未提交内容（当前事项已变更）</summary><RiskInspectionFields :fields="detail.fields" :values="drafts[item.id]" :system-values="item.system_values" :files="item.files" disabled /><NButton size="small" :disabled="busy" @click="discardDraft(item.id)">放弃这份本地填写</NButton></details>
              <footer><small>{{item.submitted_at?'提交于 '+date(item.submitted_at*1000):'尚未提交'}}{{item.reviewed_at?' · 审核于 '+date(item.reviewed_at*1000):''}}</small><div class="risk-tools"><template v-if="editable(item)"><NButton :disabled="busy" @click="act('save',item)">保存草稿</NButton><NButton type="primary" :disabled="busy" @click="ask('submit',item)">提交审核</NButton></template><template v-if="activeView==='review'&&detail.is_reviewer&&detail.status==='active'&&item.status==='submitted'&&!person.revoked"><NButton :disabled="busy" @click="ask('return',item)">退回修改</NButton><NButton type="primary" :disabled="busy" @click="ask('approve',item)">审核通过</NButton></template></div></footer>
            </article>
          </main>
          <NEmpty v-else description="当前人员反馈已不在可访问范围，请关闭后重新选择。" />
          </NDrawerContent>
        </NDrawer>
        <details class="risk-audit"><summary>操作记录</summary><p v-for="(row,index) in detail.audit" :key="index">{{date(row.at*1000)}} · {{auditName(row)}} · {{actionName(row.action)}}</p></details>
      </template>
      <template v-else>
        <div class="risk-list-controls"><NInput v-model:value="taskSearch" clearable :placeholder="legacy?'搜索本页任务或审核人':'搜索当前工作区全部任务或审核人'" :input-props="{'aria-label':'搜索排查任务'}"><template #prefix><Search :size="16" /></template></NInput><NSelect :to="true" v-model:value="taskState" clearable :options="taskStateOptions" placeholder="全部状态" aria-label="排查任务状态" /><span v-if="legacy">本页 {{filteredTasks.length}} / {{list.length}} 项</span><span v-else role="status">{{loading?'正在查询…':error?'查询未完成':`本页 ${list.length} 项 · 共 ${total} 个${taskSearch.trim()||taskState?'匹配':''}任务`}}</span></div>
        <div class="risk-task-list"><NDataTable :columns="taskColumns" :data="filteredTasks" :row-key="task=>task.id" :row-props="taskRowProps" :scroll-x="1050" size="small" :bordered="false" striped><template #empty><NEmpty :description="taskEmptyText"><template v-if="taskSearch||taskState" #extra><NButton @click="taskSearch='';taskState=null">清除筛选</NButton></template></NEmpty></template></NDataTable></div>
        <div class="risk-mobile-tasks"><article v-for="task in filteredTasks" :key="task.id" class="risk-mobile-task" v-bind="taskRowProps(task)"><header><NButton text class="risk-task-name" :disabled="busy" data-v2-navigation @click="openTask(task.id)">{{task.name}}</NButton><NTag size="small" :bordered="false" :type="task.total>0&&task.approved===task.total?'success':'default'">{{taskStatus(task)}}</NTag></header><dl><div><dt>反馈 / 总项数</dt><dd>{{task.submitted}} / {{task.total}}</dd></div><div><dt>已通过</dt><dd>{{task.approved}}</dd></div><div><dt>人员</dt><dd>{{task.people_count}} 人</dd></div></dl><p :class="{overdue:task.deadline<Date.now()&&task.approved<task.total}">截止 {{date(task.deadline)}} · {{riskReviewerNames(task)}}审核</p><footer><NButton v-if="activeView==='published'&&task.can_delete_release" quaternary type="error" :disabled="busy" :aria-label="'删除任务：'+task.name" @click="ask('delete_release',task)"><Trash2 :size="15" />删除</NButton><NButton :disabled="busy" type="primary" secondary data-v2-navigation @click="openTask(task.id)">{{taskAction(task)}}</NButton></footer></article><NEmpty v-if="!filteredTasks.length" :description="taskEmptyText"><template v-if="taskSearch||taskState" #extra><NButton @click="taskSearch='';taskState=null">清除筛选</NButton></template></NEmpty></div>
        <footer class="risk-list-footer"><span v-if="legacy">共 {{total}} 个排查任务</span><span v-else>{{viewLabel}} · {{taskSearch.trim()||taskState?'全部匹配结果':'全部任务'}}</span><NPagination v-if="total>20" :page="page" :page-count="Math.ceil(total/20)" :page-slot="5" :disabled="!legacy&&loading" @update:page="changePage" /></footer>
      </template>
    </NSpin>
    <NModal :show="!!discard" preset="dialog" title="内容尚未保存" :content="discard?.message" type="warning" positive-text="放弃修改" negative-text="继续填写" :mask-closable="false" @positive-click="discardChanges" @negative-click="discard=null" @update:show="show=>{if(!show)discard=null}" />
    <NModal :show="!!fieldEditor" preset="card" title="模板字段" class="risk-modal" :mask-closable="false" :closable="!busy" :close-on-esc="!busy" @update:show="v=>{if(!v)closeFieldEditor()}"><NAlert v-if="error&&!confirmation" type="error" :bordered="false" role="alert">{{error}}</NAlert><div v-if="fieldEditor" class="risk-fields"><label><span>字段名称</span><NInput v-model:value="fieldEditor.field_name" :disabled="busy" :maxlength="80" :input-props="{'aria-label':'字段名称'}" /></label><label><span>字段类型</span><NSelect :to="true" v-model:value="fieldEditor.type" :options="typeOptions" :disabled="busy||fieldEditor.is_primary" aria-label="字段类型" /></label><label><span>填写方式</span><NSelect :to="true" v-model:value="fieldEditor.role" :disabled="busy" :options="roleOptions" aria-label="填写方式" /></label><label><span>填写要求</span><div v-if="fieldEditor.role==='input'" class="risk-required"><NSwitch v-model:value="fieldEditor.required" :disabled="busy" aria-label="字段是否必填" /><span>{{fieldEditor.required?'必填':'不必填'}}</span></div><small v-else>由系统自动填写，无需设置</small></label><label v-if="[3,4].includes(fieldEditor.type)" class="wide"><span>选项，每行一个</span><NInput v-model:value="fieldEditor.optionsText" :disabled="busy" type="textarea" :autosize="{minRows:3,maxRows:8}" /></label></div><template #footer><div class="risk-tools"><NButton :disabled="busy" @click="closeFieldEditor">取消</NButton><NButton type="primary" :disabled="busy||!fieldEditor?.field_name?.trim()" @click="ask('save_field')">保存字段</NButton></div></template></NModal>
    <NModal :show="!!confirmation" preset="card" :title="confirmTitle" class="risk-modal risk-confirm" :mask-closable="false" :close-on-esc="!busy" :closable="!busy" @update:show="v=>{if(!v&&!busy)confirmation=null}">
      <NAlert v-if="error" type="error" :bordered="false" role="alert">{{error}} <NButton v-if="detail&&confirmation?.action!=='delete_release'" text :disabled="busy" @click="readLatest">重新读取，保留填写</NButton></NAlert>
      <p>{{confirmation?.action==='delete_release'?deleteDescription:confirmText}}</p>
      <dl v-if="confirmation?.action==='publish'" class="risk-confirm-summary"><dt>排查表名</dt><dd>{{publish.name}}</dd><dt>反馈截止</dt><dd>{{date(publish.deadline)}}</dd><dt>审核人</dt><dd>{{people.filter((person:Dict)=>publish.reviewer_ids.includes(person.id)).map((person:Dict)=>person.name).join('、')}}</dd><dt>接收经理</dt><dd>{{people.filter((person:Dict)=>publish.manager_ids.includes(person.id)).map((person:Dict)=>person.name).join('、')}}</dd><dt>任务分配</dt><dd>{{selectedPeople.length}} 人 · {{assignmentCount}} 项个人任务 · {{recipientSummary}}</dd></dl>
      <NSelect :to="true" v-if="confirmation?.action==='reviewer'" v-model:value="newReviewers" :options="peopleOptions" :disabled="busy" multiple filterable placeholder="选择新审核人" aria-label="新审核人" />
      <NInput v-if="needsReason" v-model:value="reason" :disabled="busy" type="textarea" :maxlength="2000" :autosize="{minRows:2,maxRows:4}" placeholder="请填写原因" />
      <template #footer><div class="risk-tools"><NButton :disabled="busy" @click="confirmation=null">取消</NButton><NButton :type="confirmation?.action==='delete_release'?'error':'primary'" :loading="busy" :disabled="busy||needsReason&&!reason.trim()||confirmation?.action==='reviewer'&&!!reviewerIssue(newReviewers,people)" @click="confirm">{{confirmation?.action==='delete_release'?'确认删除':'确认'}}</NButton></div></template>
    </NModal>
  </section>
  </NConfigProvider>
</template>
<script setup lang="ts">
import { warnBeforeUnload } from '../pageResources';
import { useUsagePage } from '../usageNavigation';

import {computed,h,nextTick,onBeforeUnmount,onMounted,reactive,ref,watch} from 'vue';
import {NAlert,NButton,NConfigProvider,NDataTable,NDatePicker,NDrawer,NDrawerContent,NEmpty,NInput,NModal,NPagination,NSelect,NSpin,NSwitch,NTab,NTabs,NTag,zhCN,dateZhCN,type DataTableColumns} from 'naive-ui';
import {ArrowLeft,ExternalLink,Library,Plus,RefreshCw,Search,Settings2,Trash2} from 'lucide-vue-next';
import {ApiError,requestJson,requestPeople,type Dict} from '../api/client';
import {navigate,registerNavigationGuard} from '../navigation';
import {activateCard} from '../workspace-v2/cardActivation';
import RiskInspectionFields from './RiskInspectionFields.vue';
import RiskInspectionTemplateLibrary from './RiskInspectionTemplateLibrary.vue';
import RiskInspectionTable from './RiskInspectionTable.vue';
import RiskInspectionSheet from './RiskInspectionSheet.vue';
import {missingRiskFields,publicationIssues,reviewerIssue,riskAssignedScopes,riskFieldRole,riskFinalScopes,riskRecipientScope,riskRecipientScopes,riskReviewerIds,riskReviewerNames,riskRoles,riskSystemField,riskTaskPriority,riskTaskView,riskTypeOptions,type RiskTaskView} from './riskInspectionUi';
const props=defineProps<{releaseId?:string;scope?:string;view?:string}>();
const legacy=!document.documentElement.classList.contains('workspace-v2');
const root='/api/risk-inspections';
const list=ref<Dict[]>([]),detail=ref<Dict|null>(null),template=ref<Dict|null>(null),people=ref<Dict[]>([]);
const page=ref(1),total=ref(0),isManager=ref(false),canEditTemplate=ref(false),loading=ref(false),busy=ref(false),error=ref(''),message=ref(''),editor=ref(''),personId=ref('');
const activeView=ref<RiskTaskView>(riskTaskView(props.view||new URLSearchParams(window.location.search).get('view'))||'published'),claimScope=ref<string|null>(null);
const viewLabel=computed(()=>({published:'发布管理',mine:'我的排查任务',review:'我的审核任务'}[activeView.value]));
const libraryMode=computed(()=>['history','base','choose'].includes(editor.value));
const hasOwnTask=computed(()=>detail.value?.can_claim||detail.value?.people.some((p:Dict)=>p.id===detail.value!.self_id));
const feedbackDetail=computed(()=>!detail.value?null:{...detail.value,people:activeView.value==='mine'?detail.value.people.filter((p:Dict)=>p.id===detail.value!.self_id):activeView.value==='review'&&!detail.value.is_reviewer?[]:detail.value.people});
const discard=ref<{message:string;proceed:()=>void}|null>(null);
const feedbackOpen=ref(false),focusedItemId=ref('');
const feedbackForm=ref<HTMLElement>(),validationItem=ref('');
const drafts=ref<Record<string,Dict>>({}),fieldEditor=ref<Dict|null>(null),confirmation=ref<Dict|null>(null),reason=ref(''),selectedPeople=ref<string[]>([]);
const publish=reactive<Dict>({id:'',name:'',deadline:null,reviewer_ids:[],manager_ids:[],people:[],items:[{title:'',values:{}}],history_template_id:'',base_template_id:''});
const inputFields=computed(()=>(template.value?.fields||[]).filter((field:Dict)=>riskFieldRole(field)==='input'&&!field.is_primary));
const historyLibrary=ref<InstanceType<typeof RiskInspectionTemplateLibrary>|null>(null);
const pendingPublication=ref<Dict|null>(null),fieldOriginal=ref(''),taskSearch=ref(''),taskState=ref<string|null>(null);
const publicationLocked=computed(()=>busy.value||loading.value||!!pendingPublication.value);
const newReviewers=ref<string[]>([]);
const reviewerMenuOpen=ref(false);
const typeOptions=riskTypeOptions;
const roleOptions=[{value:'input',label:riskRoles.input}];
const peopleOptions=computed(()=>people.value.filter(p=>p.active!==false).map(p=>({value:p.id,label:p.name+(p.employee_no?' · '+p.employee_no:'')})));
const managerOptions=computed(()=>people.value.filter(p=>p.can_receive_final===true&&(!publish.people.length||publish.people.some((row:Dict)=>riskAssignedScopes(row).some(scope=>riskFinalScopes(p).includes(scope))))).map(p=>({value:p.id,label:p.name+' · '+riskFinalScopes(p).map(scopeLabel).join('、')})));
const selectedRows=computed(()=>people.value.filter(p=>selectedPeople.value.includes(p.id)));
const recipientSummary=computed(()=>{const scopes=new Map<string,number>();for(const person of publish.people)for(const scope of person.scopes.length?person.scopes:[''])scopes.set(scope,(scopes.get(scope)||0)+1);return [...scopes].map(([scope,count])=>(scope?scopeLabel(scope):'待选择楼栋')+' '+count+'人').join(' · ');});
const assignmentCount=computed(()=>publish.people.reduce((sum:number,person:Dict)=>sum+person.scopes.length,0)*publish.items.length);
watch(selectedPeople,ids=>{publish.people=ids.map(id=>{const existing=publish.people.find((p:Dict)=>p.id===id),person=people.value.find(p=>p.id===id),initial=person?riskRecipientScope(person):null;return {id,scopes:existing?riskAssignedScopes(existing).filter(scope=>person&&riskRecipientScopes(person).includes(scope)):initial?[initial]:[]};});});
function setScopes(id:string,scopes:string[]){const p=publish.people.find((p:Dict)=>p.id===id),directory=people.value.find(p=>p.id===id);if(p&&directory&&!publicationLocked.value)p.scopes=scopes.filter(scope=>riskRecipientScopes(directory).includes(scope));}
const person=computed(()=>feedbackDetail.value?.people.find((p:Dict)=>p.id===personId.value));
const focusedItems=computed(()=>(person.value?.items||[]).filter((item:Dict)=>item.id===focusedItemId.value));
const taskStateOptions=[{value:'active',label:'进行中'},{value:'review',label:'待审核'},{value:'overdue',label:'已逾期'},{value:'completed',label:'已完成'},{value:'publishing',label:'发布处理中'}];
const filteredTasks=computed(()=>{const search=taskSearch.value.trim().toLocaleLowerCase(),now=Date.now();return list.value.filter(task=>!legacy||(!search||[task.name,riskReviewerNames(task)].join(' ').toLocaleLowerCase().includes(search))&&(!taskState.value||(taskState.value==='review'?task.submitted>task.approved:taskState.value==='overdue'?task.status==='active'&&task.total>task.approved&&task.deadline<now:taskState.value==='completed'?task.total>0&&task.approved===task.total:taskState.value==='active'?task.status==='active'&&task.approved<task.total:task.status===taskState.value))).sort((a,b)=>riskTaskPriority(a,now)-riskTaskPriority(b,now));});
const taskEmptyText=computed(()=>!legacy&&loading.value?'正在查询任务':!legacy&&error.value?'查询未完成，请刷新重试':taskSearch.value||taskState.value?(legacy?'本页没有符合条件的任务':'当前工作区没有符合条件的任务'):'暂无分配的风险排查');
function taskRowProps(task:Dict){return {class:busy.value?'':'risk-clickable-row',onClick:(event:MouseEvent)=>{if(!busy.value&&activateCard(event))void openTask(task.id);}};}
const taskColumns:DataTableColumns<Dict>=[
  {key:'name',title:'排查任务',width:260,render:task=>h(NButton,{text:true,disabled:busy.value,onClick:()=>openTask(task.id),'data-v2-navigation':true,class:'risk-task-name'},()=>task.name)},
  {key:'status',title:'状态',width:90,render:task=>h(NTag,{size:'small',bordered:false,type:task.total>0&&task.approved===task.total?'success':'default'},()=>taskStatus(task))},
  {key:'people_count',title:'人员',width:70,render:task=>task.people_count+' 人'},
  {key:'progress',title:'反馈 / 总项数',width:110,render:task=>task.submitted+' / '+task.total},
  {key:'approved',title:'已通过',width:70},
  {key:'reviewer',title:'审核人',width:130,render:task=>riskReviewerNames(task)},
  {key:'deadline',title:'反馈截止时间',width:170,render:task=>h('span',{class:task.deadline<Date.now()&&task.approved<task.total?'overdue':''},date(task.deadline))},
  {key:'action',title:'操作',width:180,fixed:'right',render:task=>h('div',{class:'risk-task-actions'},[h(NButton,{size:'small',disabled:busy.value,onClick:()=>openTask(task.id),'data-v2-navigation':true},()=>taskAction(task)),...(activeView.value==='published'&&task.can_delete_release?[h(NButton,{size:'small',quaternary:true,type:'error',disabled:busy.value,'aria-label':'删除任务：'+task.name,onClick:()=>ask('delete_release',task)},()=>[h(Trash2,{size:15}),'删除'])]:[])])},
];
const incompleteJobs=computed(()=>(detail.value?.jobs||[]).filter((j:Dict)=>j.status!=='done'));
const failedJobs=computed(()=>incompleteJobs.value.filter((j:Dict)=>j.error));
const dirty=computed(()=>Object.keys(drafts.value).some(id=>!sameValues(drafts.value[id],person.value?.items.find((i:Dict)=>i.id===id)?.values)));
const unsaved=computed(()=>dirty.value||!!pendingPublication.value||!!fieldEditor.value&&JSON.stringify(fieldEditor.value)!==fieldOriginal.value||editor.value==='publish'&&!!(publish.name||publish.deadline||publish.reviewer_ids.length||publish.manager_ids.length||selectedPeople.value.length||publish.items.some((i:Dict)=>i.title||Object.keys(i.values).length)));
const publishProblems=computed(()=>publicationIssues(publish,template.value?.fields||[],people.value));
const publishValid=computed(()=>!!template.value&&!publishProblems.value.length);
const needsReason=computed(()=>['return','revoke_item','revoke_person'].includes(confirmation.value?.action));
const confirmTitle=computed(()=>confirmation.value?.action==='delete_release'?'删除排查任务：'+confirmation.value.item.name:actionName(confirmation.value?.action||''));
const deleteDescription='删除后从任务列表移除，停止后续填写、通知与同步。已提交反馈、附件、历史模板和多维结果表保留；已发出的邀请链接将不可继续办理。';
const confirmText=computed(()=>confirmation.value?.action==='save_field'&&confirmation.value.item?`将「${confirmation.value.item.field_name}」设为${confirmation.value.item.required?'必填':'不必填'}，仅用于后续发布的排查，已发布任务不受影响。`:(({claim:'仅增加你本人的独立排查任务，不修改或代填其他人的反馈；领取后需由你填写并提交审核。',publish:'确认后将创建排查表并通知所选人员。',submit:'提交后不能继续编辑，审核人退回后可修改。',approve:'确认反馈内容已核实，通过后同步最终结果。',return:'反馈将退回本人修改，原提交记录保留。',revoke_item:'该人员不再需要完成此事项，已有反馈和操作记录保留。',revoke_person:'该人员不再需要完成本次排查，已有反馈和操作记录保留。',delete_field:'此操作会删除发布模板的字段及该列数据；不会修改已经发布的任务。',save_field:'字段修改用于后续发布。更改字段类型可能转换或清空模板原有数据。',reviewer:'已提交的反馈和原审核记录保留，尚未审核的事项将交由新审核人处理。',retry:'请先核对未完成原因。确认后以你的管理权限重试已保存的反馈，不改动原操作人和已填写内容。'} as Dict)[confirmation.value?.action||'']||''));
let read:AbortController|undefined,timer=0,disposed=false;
let listRead:AbortController|undefined,filterTimer=0;
function cancelTaskListRead(){listRead?.abort();listRead=undefined;window.clearTimeout(filterTimer);filterTimer=0;}
function beginWrite(){cancelTaskListRead();read?.abort();read=undefined;loading.value=false;busy.value=true;}
const timeFormat=new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',dateStyle:'short',timeStyle:'short'});
function date(v:number){
 const value=new Date(v);
 return Number.isFinite(v)&&Number.isFinite(value.getTime())?timeFormat.format(value):'待确认';
}
function scopeLabel(v:string){return v==='110'?'110站':v+'楼';}
function taskStatus(task:Dict){
  if(task.status==='publishing')return '发布处理中';
  if(!Number.isFinite(task.total)||!Number.isFinite(task.approved))return '状态待核验';
  if(task.status==='active'&&task.total>task.approved&&task.deadline>0&&task.deadline<Date.now())return '已逾期';
  if(task.can_claim&&activeView.value==='mine')return '待领取';
  if(!task.total)return '已撤销';
  if(task.approved===task.total)return '已完成';
  return task.submitted>task.approved?'待审核':'进行中';
}
function taskAction(task:Dict){return activeView.value==='mine'?(task.can_claim?'领取并填写':'进入本人任务'):activeView.value==='review'?'进入审核任务':'查看反馈';}
function statusName(v:string){return ({pending:'未提交',submitted:'待审核',approved:'审核通过',returned:'退回修改',revoked:'已撤销'} as Dict)[v]||v;}
function actionName(v:string){return ({save:'保存草稿',submit:'提交审核',approve:'审核通过',return:'退回修改',revoke_item:'撤销事项',revoke_person:'撤销人员',publish:'发布风险排查',delete_field:'删除模板字段',save_field:'保存模板字段',reviewer:'更换审核人',retry:'核对并重试同步',claim:'领取本人排查任务'} as Dict)[v]||v;}
function jobLabel(v:string){return ({publish:'发布排查',notify:'消息通知',review_notice:'审核通知',sync:'结果落表',final_push:'经理汇总推送',registry:'登记信息同步',template_sync:'历史模板备份'} as Dict)[v]||v;}
function auditName(row:Dict){try{return JSON.parse(row.data).name}catch{return '操作人'}}
function personProgress(p:Dict){const items=p.items.filter((i:Dict)=>i.status!=='revoked');return `反馈 ${items.filter((i:Dict)=>['submitted','approved'].includes(i.status)).length}/${items.length} · 通过 ${items.filter((i:Dict)=>i.status==='approved').length}`;}
function editable(item:Dict){return activeView.value==='mine'&&detail.value?.status==='active'&&!person.value?.revoked&&detail.value?.self_id===person.value?.id&&['pending','returned'].includes(item.status);}
function missingFields(item:Dict){return missingRiskFields(detail.value?.fields||[],drafts.value[item.id]||item.values);}
function focusField(key:string){const field=feedbackForm.value?.querySelector<HTMLElement>('[data-risk-field="'+CSS.escape(key)+'"]');const input=field?.querySelector<HTMLElement>('input:not([type="hidden"]),textarea,[role="combobox"],[tabindex="0"]');input?.focus({preventScroll:true});(input||field)?.scrollIntoView({block:'center'});}
function feedbackComplete(item:Dict){if(!editable(item))return false;validationItem.value=item.id;const missing=missingFields(item);if(missing.length)void nextTick(()=>focusField(missing[0].key));return !missing.length;}
function askDiscard(message:string,proceed:()=>void){if(!discard.value)discard.value={message,proceed};}
function discardChanges(){const proceed=discard.value?.proceed;discard.value=null;proceed?.();return false;}
function leaveAllowed(proceed:()=>void){if(busy.value||pendingPublication.value)return false;if(libraryMode.value)return historyLibrary.value?.leaveAllowed(proceed)!==false;if(!unsaved.value)return true;askDiscard('离开将放弃当前尚未保存的填写。',proceed);return false;}
function openFeedback(row:{person:Dict;item:Dict}){if(busy.value)return;const proceed=()=>{drafts.value={};validationItem.value='';personId.value=row.person.id;focusedItemId.value=row.item.id;feedbackOpen.value=true;error.value='';message.value='';};if(dirty.value)askDiscard('有未保存内容，是否放弃并切换反馈？',proceed);else proceed();}
function closeFeedback(){if(busy.value)return;const proceed=()=>{drafts.value={};feedbackOpen.value=false;};if(dirty.value)askDiscard('有未保存内容，是否放弃并关闭？',proceed);else proceed();}
function validateDetail(data:Dict){if(!data?.id||!Array.isArray(data.fields)||!Array.isArray(data.people)||data.people.some((person:Dict)=>!Array.isArray(person.items)))throw new Error('反馈记录未完整返回，已保留当前内容，请重新读取核对。');}
function applyDetail(data:Dict){validateDetail(data);detail.value=data;claimScope.value=data.claim_scopes?.includes(claimScope.value)?claimScope.value:data.claim_scopes?.[0]||null;if(!feedbackOpen.value&&!data.people.some((p:Dict)=>p.id===personId.value))personId.value=data.people.find((p:Dict)=>p.id===data.self_id)?.id||data.people[0]?.id;}
async function reload(){
 if(libraryMode.value)return;
 if(!legacy&&!detail.value&&!editor.value){await reloadTaskList();return;}
 if(busy.value||dirty.value)return;read?.abort();const abort=new AbortController();read=abort;loading.value=true;error.value='';
 try{if(editor.value){const mode=editor.value,path=mode==='publish'&&publish.base_template_id?'/base-templates/'+publish.base_template_id:mode==='publish'&&publish.history_template_id?'/templates/'+publish.history_template_id:'/template';template.value=null;const [data,directory]=await Promise.all([requestJson(root+path,{signal:abort.signal,cache:'no-store',timeoutMs:60000}),mode==='publish'?requestPeople(root+'/people',{signal:abort.signal,cache:'no-store'}):Promise.resolve(null)]);if(!Array.isArray(data.fields)||!data.fields.length||!data.version||directory&&!Array.isArray(directory.items))throw new Error('模板或人员目录返回不完整，暂不能发布，请重新读取。');if(!abort.signal.aborted){template.value=data;if(directory){people.value=directory.items;if(!publish.reviewer_ids.length)publish.reviewer_ids=directory.self_id?[directory.self_id]:[];}}}
 else if(detail.value){const data=await requestJson(root+'/'+detail.value.id,{signal:abort.signal,cache:'no-store'});if(!abort.signal.aborted)applyDetail(data);}
 else {const data=await requestJson(root+'?page='+page.value+'&view='+activeView.value+(props.scope&&isManager.value&&activeView.value==='published'?'&scope='+encodeURIComponent(props.scope):''),{signal:abort.signal,cache:'no-store'});if(!abort.signal.aborted){list.value=data.items;total.value=data.total;isManager.value=data.is_manager;canEditTemplate.value=data.can_edit_template;activeView.value=riskTaskView(data.view)||(data.is_manager||activeView.value==='review'?activeView.value:'mine');}}}
 catch(e:any){if(!abort.signal.aborted)error.value=e.message;}finally{if(read===abort){loading.value=false;read=undefined;}}
}
async function reloadTaskList(){
 if(disposed||busy.value||detail.value||editor.value||read)return;
 cancelTaskListRead();const abort=new AbortController();listRead=abort;loading.value=true;error.value='';
 const params=new URLSearchParams({page:String(page.value),view:activeView.value,q:taskSearch.value.trim(),state:taskState.value||''});
 if(props.scope&&isManager.value&&activeView.value==='published')params.set('scope',props.scope);
 try{
  const data=await requestJson(root+'?'+params,{signal:abort.signal,cache:'no-store'});
  if(disposed||abort.signal.aborted||listRead!==abort)return;
  if(!Array.isArray(data.items)||!Number.isInteger(data.total)||data.total<0||!Number.isInteger(data.page)||data.page<1)throw new Error('排查列表未完整返回，请重新查询。');
  list.value=data.items;total.value=data.total;page.value=data.page;isManager.value=data.is_manager;canEditTemplate.value=data.can_edit_template;
  activeView.value=riskTaskView(data.view)||(data.is_manager||activeView.value==='review'?activeView.value:'mine');
 }catch(e:any){if(!disposed&&!abort.signal.aborted){list.value=[];total.value=0;error.value=e.message;}}
 finally{if(listRead===abort){loading.value=false;listRead=undefined;}}
}
watch([taskSearch,taskState,()=>props.scope],()=>{
 if(legacy)return;
 cancelTaskListRead();page.value=1;list.value=[];total.value=0;
 if(disposed||detail.value||editor.value||busy.value||read)return;
 loading.value=true;error.value='';filterTimer=window.setTimeout(()=>void reloadTaskList(),250);
},{flush:'sync'});
async function openTask(id:string,fromRoute=false){if(busy.value)return;cancelTaskListRead();read?.abort();const abort=new AbortController();read=abort;loading.value=true;error.value='';try{const d=await requestJson(root+'/'+encodeURIComponent(id),{signal:abort.signal,cache:'no-store'});if(!abort.signal.aborted){validateDetail(d);if(fromRoute&&!riskTaskView(new URLSearchParams(window.location.search).get('view')))activeView.value=d.people.some((p:Dict)=>p.id===d.self_id)?'mine':d.is_reviewer?'review':isManager.value?'published':'mine';applyDetail(d);if(!fromRoute)navigate(taskUrl(activeView.value,id));}}catch(e:any){if(!abort.signal.aborted)error.value=e.message;}finally{if(read===abort){read=undefined;loading.value=false;}}}
function taskUrl(view:RiskTaskView,id=''){const params=new URLSearchParams(window.location.search);params.delete('__page');params.set('view',view);params.delete('id');if(id)params.set('id',id);return '/risk-inspections?'+params.toString();}
function resetPublication(){selectedPeople.value=[];Object.assign(publish,{id:Array.from(crypto.getRandomValues(new Uint8Array(16)),v=>v.toString(16).padStart(2,'0')).join(''),name:'',deadline:null,reviewer_ids:[],manager_ids:[],people:[],items:[{title:'',values:{}}],history_template_id:'',base_template_id:''});}
function openEditor(mode:string){const proceed=()=>{cancelTaskListRead();if(!legacy)loading.value=false;read?.abort();resetPublication();template.value=null;editor.value=mode==='publish'?'choose':mode;message.value='';error.value='';};if(leaveAllowed(proceed))proceed();}
async function reuseHistory(data:Dict){beginWrite();error.value='';try{const directory=await requestPeople(root+'/people',{cache:'no-store'});if(!Array.isArray(directory.items))throw new Error('人员目录未完整返回，请重试。');people.value=directory.items;resetPublication();template.value=data;Object.assign(publish,{name:data.name,reviewer_ids:directory.self_id?[directory.self_id]:[],items:data.items?.length?structuredClone(data.items):[{title:'',values:{}}],history_template_id:data.kind==='base'?'':data.id,base_template_id:data.kind==='base'?data.id:''});editor.value='publish';message.value='已带入所选模板；请确认人员、审核人及截止时间。';}catch(e:any){error.value=e.message;}finally{busy.value=false;}}
function back(){const proceed=()=>{if(!legacy){read?.abort();read=undefined;}resetPublication();feedbackOpen.value=false;detail.value=null;editor.value='';fieldEditor.value=null;drafts.value={};message.value='';navigate(taskUrl(activeView.value));void reload();};if(leaveAllowed(proceed))proceed();}
function changeView(value:string,id=''){const view=riskTaskView(value);if(!view||view===activeView.value)return;const proceed=()=>{if(!legacy){read?.abort();read=undefined;}activeView.value=view;if(id!==detail.value?.id)detail.value=null;feedbackOpen.value=false;drafts.value={};editor.value='';page.value=1;taskSearch.value='';taskState.value=null;message.value='';navigate(taskUrl(view,id));if(id)void openTask(id,true);else void reload();};if(leaveAllowed(proceed))proceed();}
function routeChanged(){const view=riskTaskView(props.view||null)||(isManager.value?'published':'mine'),id=props.releaseId||'';if(view===activeView.value&&id===(detail.value?.id||''))return;if(!legacy){cancelTaskListRead();read?.abort();read=undefined;if(view!==activeView.value){page.value=1;taskSearch.value='';taskState.value=null;}}activeView.value=view;detail.value=null;feedbackOpen.value=false;drafts.value={};editor.value='';fieldEditor.value=null;message.value='';if(id)void openTask(id,true);else void reload();}
// The shell also supplies embedded routes; a second popstate listener would read twice.
watch(()=>[props.releaseId,props.view],routeChanged);
function changePage(value:number){page.value=value;if(legacy){taskSearch.value='';taskState.value=null;}void reload();}
function editField(field?:Dict){if(field&&riskSystemField(field))return;fieldEditor.value=field?{...field,optionsText:(field.property?.options||[]).map((v:Dict)=>v.name).join('\n')}:{field_name:'',type:1,role:'input',required:false,optionsText:''};fieldOriginal.value=JSON.stringify(fieldEditor.value);}
function changeRequired(field:Dict,required:boolean){if(busy.value||!canEditTemplate.value||riskFieldRole(field)!=='input'||field.unsupported)return;ask('save_field',{...field,required});}
function closeFieldEditor(){if(busy.value)return;if(fieldEditor.value&&JSON.stringify(fieldEditor.value)!==fieldOriginal.value){askDiscard('放弃尚未保存的字段修改？',()=>{fieldEditor.value=null;});return;}fieldEditor.value=null;}
function ask(action:string,item?:Dict){if(['save_field','delete_field'].includes(action)&&riskSystemField(item||fieldEditor.value||{}))return;if(action==='publish'&&(!publishValid.value||pendingPublication.value)){error.value=publishProblems.value.length?'请补充：'+publishProblems.value.join('；'):'请先核验原发布结果。';return;}error.value='';if(action==='submit'&&item&&!feedbackComplete(item))return;reason.value='';confirmation.value={action,item,version:person.value?.version};}
async function openReviewer(){if(busy.value)return;beginWrite();error.value='';try{const data=await requestPeople(root+'/people',{cache:'no-store'});people.value=data.items;newReviewers.value=riskReviewerIds(detail.value||{}).filter(id=>people.value.some(p=>p.id===id));reviewerMenuOpen.value=false;confirmation.value={action:'reviewer',version:detail.value?.reviewer_version};}catch(e:any){error.value=e.message;}finally{busy.value=false;}}
function discardDraft(id:string){askDiscard('确认放弃此项尚未提交的本地填写？',()=>{delete drafts.value[id];});}
function sameValues(a:Dict|undefined,b:Dict|undefined){const keys=Object.keys(a||{}),other=Object.keys(b||{});return keys.length===other.length&&keys.every(k=>other.includes(k)&&JSON.stringify(a?.[k])===JSON.stringify(b?.[k]));}
async function readLatest(){if(busy.value||!detail.value)return;beginWrite();try{const data=await requestJson(root+'/'+detail.value.id,{cache:'no-store'});validateDetail(data);const current=data.people.find((p:Dict)=>p.id===personId.value);for(const item of current?.items||[])if(sameValues(drafts.value[item.id],item.values))delete drafts.value[item.id];applyDetail(data);confirmation.value=null;error.value='';message.value='已读取最新状态，未提交的填写仍保留，请核对后继续。';}catch(e:any){error.value=e.message;}finally{busy.value=false;}}
async function act(action:string,item?:Dict,version=person.value?.version){
 if(busy.value||!detail.value||!person.value||['approve','return'].includes(action)&&(activeView.value!=='review'||!detail.value.is_reviewer)||['save','submit'].includes(action)&&(!item||!editable(item)))return;if(action==='submit'&&item&&!feedbackComplete(item)){confirmation.value=null;return;}beginWrite();error.value='';message.value='';
 try{const data=await requestJson(`${root}/${detail.value.id}/people/${person.value.id}/actions`,{method:'POST',body:JSON.stringify({action,version,item_id:item?.id,values:item?(drafts.value[item.id]||item.values):undefined,reason:reason.value})});applyDetail(data);if(item)delete drafts.value[item.id];message.value=action==='save'?'草稿已保存。':'操作已保存，云端结果正在同步。';confirmation.value=null;}
 catch(e:any){error.value=e.message;}finally{busy.value=false;}
}
async function deleteTask(task:Dict){
 if(busy.value||!task?.id)return;beginWrite();error.value='';message.value='';
 let deleted=false;
 try{const result=await requestJson(root+'/'+task.id,{method:'DELETE',body:'{}'});if(result.id!==task.id||result.status!=='deleted')throw new Error('删除结果尚未确认，请重新读取原任务。');deleted=true;}
 catch(e:any){
  if(!e.status||e.status>=500){try{await requestJson(root+'/'+task.id,{cache:'no-store'});}catch(check:any){if(check.status===410)deleted=true;}}
  if(!deleted)error.value=e.message;
 }finally{busy.value=false;}
 if(!deleted)return;
 confirmation.value=null;detail.value=null;feedbackOpen.value=false;drafts.value={};
 if(list.value.length===1&&page.value>1)page.value--;
 await reload();message.value='排查任务已删除；已有反馈、历史模板和多维结果表保留。';
}
async function confirm(){
 const c=confirmation.value;if(!c||busy.value)return;
 if(c.action==='delete_release'){await deleteTask(c.item);return;}
 if(c.action==='publish'){await publishNow();return;}
 if(c.action==='retry'){await retry();return;}
 if(c.action==='claim'){beginWrite();error.value='';try{applyDetail(await requestJson(root+'/'+detail.value!.id+'/claim',{method:'POST',body:JSON.stringify({scope:claimScope.value})}));activeView.value='mine';personId.value=detail.value!.self_id;const first=person.value?.items.find((item:Dict)=>['pending','returned'].includes(item.status));if(first){focusedItemId.value=first.id;feedbackOpen.value=true;}confirmation.value=null;message.value='本人任务已领取，可填写并提交审核。';}catch(e:any){error.value=e.message;}finally{busy.value=false;}return;}
 if(c.action==='reviewer'){if(reviewerIssue(newReviewers.value,people.value))return;beginWrite();error.value='';try{applyDetail(await requestJson(root+'/'+detail.value!.id+'/reviewer',{method:'POST',body:JSON.stringify({reviewer_ids:newReviewers.value,version:c.version})}));confirmation.value=null;message.value='审核人已更换，待审核事项将通知新审核人。';}catch(e:any){error.value=e.message;}finally{busy.value=false;}return;}
 if(!['save_field','delete_field'].includes(c.action)){await act(c.action,c.item,c.version);return;}
 beginWrite();error.value='';
 try{const f=c.action==='delete_field'?c.item:c.item||fieldEditor.value;const originalOptions=(f.property?.options||[]).map((option:Dict)=>option.name);const options=c.item||f.optionsText===originalOptions.join('\n')?originalOptions:(f.optionsText||'').split('\n').map((s:string)=>s.trim()).filter(Boolean);template.value=await requestJson(root+'/template',{method:'POST',body:JSON.stringify({action:c.action==='delete_field'?'delete':f.key?'update':'add',version:template.value?.version,field_id:f.key,field_name:f.field_name,type:f.type,role:f.role,required:f.required,options,confirmed:true}),timeoutMs:60000});fieldEditor.value=null;message.value='模板已保存，已发布任务不受影响。';
 confirmation.value=null;
 }catch(e:any){error.value=e.message;}finally{busy.value=false;}
}
function publicationAccepted(data:Dict){applyDetail(data);pendingPublication.value=null;confirmation.value=null;editor.value='';resetPublication();error.value='';message.value='发布已受理，创建排查表后自动发送通知。';}
async function resolvePublication(){const id=pendingPublication.value?.id;if(!id)return false;try{const data=await requestJson(root+'/'+encodeURIComponent(id),{cache:'no-store'});if(data.id!==id)return false;publicationAccepted(data);return true;}catch{return false;}}
async function checkPublication(){if(busy.value||!pendingPublication.value)return;beginWrite();try{if(!await resolvePublication())error.value='尚未核实本次发布。原内容和发布标识已保留，可按原内容重试，请勿重新发布。';}finally{busy.value=false;}}
async function publishNow(){
 if(busy.value)return;
 if(!pendingPublication.value){const issues=publicationIssues(publish,template.value?.fields||[],people.value);if(!template.value||issues.length){error.value='请补充：'+issues.join('；');return;}pendingPublication.value=JSON.parse(JSON.stringify({...publish,template_version:template.value.version}));}
 beginWrite();error.value='';
 try{publicationAccepted(await requestJson(root,{method:'POST',body:JSON.stringify(pendingPublication.value),timeoutMs:60000}));}
 catch(e:any){
  if(e instanceof ApiError&&e.status>=400&&e.status<500&&e.status!==408){pendingPublication.value=null;error.value=e.message;}
  else if(!await resolvePublication()){confirmation.value=null;error.value=e.message+'；发布结果尚未确认，已保留原发布标识。';}
 }finally{busy.value=false;}
}
async function uploadFiles(item:Dict,field:string,files:File[]){if(busy.value||!editable(item))return;error.value='';const invalid=files.find(file=>!file.size||file.size>20*1024*1024||! /\.(pdf|docx?|xlsx?|xlsm|md|txt|csv|jpe?g|png|webp)$/i.test(file.name));if(invalid){error.value=invalid.name+'：请选择20MB以内的非空照片、办公文件或文本文件。';return;}if(((drafts.value[item.id]||item.values)[field]||[]).length+files.length>20){error.value='每个附件字段最多保留20个文件，请先移除不需要的附件。';return;}beginWrite();try{for(const file of files){const q=new URLSearchParams({name:file.name,item_id:item.id,field_id:field});const saved=await requestJson(`${root}/${detail.value!.id}/files?${q}`,{method:'POST',body:file,headers:{'Content-Type':'application/octet-stream'},timeoutMs:120000});item.files.push(saved);const current=drafts.value[item.id]||item.values;drafts.value[item.id]={...current,[field]:[...(current[field]||[]),saved.id]};}}catch(e:any){error.value=e.message;}finally{busy.value=false;}}
async function retry(){if(busy.value||!detail.value)return;beginWrite();error.value='';try{applyDetail(await requestJson(root+'/'+detail.value.id+'/retry',{method:'POST',body:'{}'}));confirmation.value=null;message.value='已安排重试，原操作人和反馈内容保持不变。';}catch(e:any){error.value=e.message;}finally{busy.value=false;}}
function leaving(e:BeforeUnloadEvent){if(unsaved.value||busy.value){warnBeforeUnload(e);}}
const unregister=registerNavigationGuard((_target,proceed)=>leaveAllowed(proceed));
onMounted(async()=>{await reload();if(disposed)return;const id=props.releaseId||new URLSearchParams(window.location.search).get('id');if(id)await openTask(id,true);if(disposed)return;window.addEventListener('beforeunload',leaving);timer=window.setInterval(()=>{const editing=document.activeElement?.closest('.risk-page input,.risk-page textarea,.risk-feedback input,.risk-feedback textarea,[role="listbox"]');if(!disposed&&!document.hidden&&!busy.value&&!dirty.value&&!editor.value&&!confirmation.value&&!fieldEditor.value&&!editing)void reload();},15000);});
onBeforeUnmount(()=>{disposed=true;cancelTaskListRead();read?.abort();unregister();window.clearInterval(timer);window.removeEventListener('beforeunload',leaving);});

useUsagePage('risk_inspection', () => 'risk_inspection/' + (detail.value ? 'detail' : activeView.value));
</script>
<style scoped>
.risk-view-tabs {
  --risk-tab-accent: var(--v2-blue, var(--cf-brand-blue, #2563eb));
  --risk-tab-on-accent: var(--v2-on-accent, #fff);
}
.risk-view-tabs :deep(.n-tabs-rail) {
  box-sizing: border-box;
  gap: 4px;
  background: var(--table-header-color);
  border: 1px solid var(--border-color);
  border-radius: 8px;
}
/* Keep selection visible when the manager tab is added after the initial read. */
.risk-view-tabs :deep(.n-tabs-capsule) { display: none; }
.risk-view-tabs :deep(.n-tabs-tab-wrapper) { min-width: 0; align-self: stretch; }
.risk-view-tabs :deep(.n-tabs-tab-wrapper .n-tabs-tab) {
  box-sizing: border-box;
  min-height: 36px;
  padding: 6px 8px;
  border: 1px solid transparent;
  border-radius: 6px;
  color: var(--text-color);
  line-height: 1.4;
  text-align: center;
  white-space: normal;
}
.risk-view-tabs :deep(.n-tabs-tab[aria-selected="false"]:hover) {
  background: color-mix(in srgb, var(--risk-tab-accent) 10%, transparent);
  color: var(--risk-tab-accent);
}
.risk-view-tabs :deep(.n-tabs-tab-wrapper .n-tabs-tab[aria-selected="true"]) {
  --n-tab-text-color-hover: var(--risk-tab-on-accent);
  background: var(--risk-tab-accent);
  border-color: var(--risk-tab-accent);
  color: var(--risk-tab-on-accent);
  font-weight: 700;
}
.risk-view-tabs :deep(.n-tabs-tab:focus-visible) { outline: 2px solid currentColor; outline-offset: -4px; }
@media(max-width:700px) {
  .risk-view-tabs :deep(.n-tabs-tab-wrapper .n-tabs-tab) { min-height: 44px; padding-inline: 4px; }
}
@media(forced-colors:active) {
  .risk-view-tabs :deep(.n-tabs-tab-wrapper .n-tabs-tab[aria-selected="true"]) {
    forced-color-adjust: none;
    background: Highlight;
    border-color: Highlight;
    color: HighlightText;
    --n-tab-text-color-hover: HighlightText;
  }
}
.risk-role-view{display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap}
.risk-mobile-tasks{display:none}.risk-task-list :deep(.risk-task-actions){display:flex;align-items:center;gap:8px}
.risk-mobile-task.risk-clickable-row,.risk-task-list :deep(.risk-clickable-row){cursor:pointer}.risk-mobile-task.risk-clickable-row:hover,.risk-mobile-task.risk-clickable-row:focus-within{background:var(--table-header-color,#f3f6fa)}
.risk-missing-summary{margin-bottom:12px}.risk-missing-summary .risk-tools{justify-content:flex-start;gap:4px 14px;margin-top:4px}.risk-missing-summary :deep(.n-button){min-height:44px}
.risk-mobile-task{padding:14px 0;border-bottom:1px solid var(--border-color)}.risk-mobile-task>header{display:flex;align-items:flex-start;gap:8px;justify-content:space-between}.risk-mobile-task :deep(.risk-task-name){height:auto;white-space:normal;line-height:1.6;text-align:left;justify-content:flex-start;flex:1;min-width:0}.risk-mobile-task :deep(.risk-task-name .n-button__content){white-space:normal;overflow-wrap:anywhere;justify-content:flex-start}.risk-mobile-task dl{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;margin:12px 0}.risk-mobile-task dt{font-size:12px;color:var(--text-color-3)}.risk-mobile-task dd{margin:4px 0 0;font-weight:600;font-variant-numeric:tabular-nums}.risk-mobile-task>p{font-size:12px;line-height:1.6;color:var(--text-color-3);margin:8px 0}.risk-mobile-task>p.overdue{color:var(--error-color,#c94b42)}.risk-mobile-task>footer{display:flex;justify-content:flex-end;align-items:center;gap:8px}.risk-mobile-task>footer>.n-button:first-child:not(:last-child){margin-right:auto}
@media(max-width:700px){.risk-task-list{display:none}.risk-mobile-tasks{display:block}}
.risk-required{display:flex;align-items:center;gap:8px}
.risk-final-push{display:flex;flex-wrap:wrap;gap:8px 20px;margin:10px 0;font-size:13px;line-height:1.7;overflow-wrap:anywhere;color:var(--text-color-3)}
.risk-publish{grid-template-columns:minmax(0,1fr)}
.risk-claim{display:flex;align-items:center;gap:10px;flex-wrap:wrap;padding:12px 0;border-bottom:1px solid var(--border-color)}.risk-claim>span{flex:1;min-width:170px;font-size:13px;color:var(--text-color-3)}.risk-claim>.n-select{width:130px}
.risk-fields :deep(.n-switch){align-self:flex-start}
.risk-page{--text-color:var(--v2-ink,#243244);--text-color-3:var(--v2-muted,#667085);--border-color:var(--v2-border,#dce2e9);--card-color:var(--cf-surface,#fff);--table-header-color:var(--cf-surface-soft,#f3f6fa);color:var(--text-color);font-size:14px;display:grid;grid-template-columns:minmax(0,1fr);gap:12px;width:100%;min-width:0;max-width:1600px;padding:14px 16px;margin:auto;box-sizing:border-box}
.risk-page :deep(.n-spin-container),.risk-page :deep(.n-spin-content){min-width:0}.risk-page :deep(.n-alert){margin:0}.risk-toolbar,.risk-tools,.risk-section-heading{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.risk-toolbar,.risk-section-heading{justify-content:space-between}.risk-toolbar>strong{font-size:16px;overflow-wrap:anywhere;min-width:0;flex:1}.risk-toolbar>.risk-tools{margin-left:auto}.risk-section-heading>div{display:flex;align-items:center;gap:8px;min-width:0;flex-wrap:wrap}.risk-section-heading>div>span,.risk-note,.risk-summary,small{color:var(--text-color-3);font-size:12px}.risk-note{line-height:1.7;margin:0}.risk-section-heading{min-height:36px}.risk-template-empty{min-height:220px;display:grid;place-items:center}
.risk-fields{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px}.risk-fields label{display:flex;flex-direction:column;gap:7px;min-width:0}.risk-fields label>span{font-size:13px;font-weight:600}.risk-publish{display:grid;gap:14px}.risk-publish>.risk-fields{grid-template-columns:minmax(220px,1.5fr) minmax(180px,1fr) minmax(160px,1fr) minmax(200px,1.2fr)}.risk-publish>.risk-section-heading:not(:first-child){border-top:1px solid var(--border-color);padding-top:12px}.risk-publish-recovery strong{font-size:13px}.risk-publish-recovery .risk-tools{margin-top:8px}.risk-recipients{border-block:1px solid var(--border-color);padding:8px 0}.risk-recipients summary{display:flex;gap:12px;align-items:center;flex-wrap:wrap;cursor:pointer;font-size:12px;min-height:28px}.risk-recipients summary>span:first-child{font-weight:600}.risk-recipients summary>span:last-child{margin-left:auto;color:var(--primary-color,#2563eb)}.risk-scope-summary{color:var(--text-color-3)}.risk-recipient-editor{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(100%,280px),1fr));gap:8px;padding-top:12px;max-height:230px;overflow:auto;overscroll-behavior:auto}.risk-recipient-editor>div{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:8px;background:var(--table-header-color,#f3f6fa);border-radius:4px}.risk-recipient-editor>div>span{display:grid;gap:3px;font-size:13px}.risk-recipient-editor :deep(.n-select){width:170px;max-width:65%}.risk-recipient-editor>div>span{min-width:0;overflow-wrap:anywhere}
.risk-footer,.risk-response>footer{display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap}.risk-footer{position:sticky;bottom:0;z-index:5;padding:12px 0;background:var(--card-color);border-top:1px solid var(--border-color)}.risk-footer>div{display:grid;gap:5px;min-width:0;flex:1}.risk-footer>div>strong{font-size:13px}.risk-footer>.n-button{flex:none}.risk-publish-missing{font-size:12px;line-height:1.6;color:var(--text-color-3);overflow-wrap:anywhere}.risk-confirm-summary{display:grid;grid-template-columns:auto minmax(0,1fr);gap:10px 16px;font-size:13px;line-height:1.6}.risk-confirm-summary dt{color:var(--text-color-3)}.risk-confirm-summary dd{margin:0;overflow-wrap:anywhere}
.risk-list-controls{display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:12px}.risk-list-controls>.n-input{width:300px;max-width:100%}.risk-list-controls>.n-select{width:140px}.risk-list-controls>span{margin-left:auto;color:var(--text-color-3);font-size:12px}.risk-task-list{min-width:0;margin-bottom:10px}.risk-task-list :deep(.risk-task-name){height:auto;white-space:normal;text-align:left;line-height:1.6}.risk-task-list :deep(.risk-task-name .n-button__content){white-space:normal;overflow-wrap:anywhere;justify-content:flex-start}.risk-task-list :deep(.n-data-table-th){font-size:12px}.risk-list-footer{display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;font-size:12px;color:var(--text-color-3)}.overdue{color:var(--error-color,#c94b42)}
.risk-summary{border-bottom:1px solid var(--border-color);padding:4px 0 10px;line-height:1.7}.risk-summary a{display:flex;gap:5px;align-items:center;color:var(--primary-color,#2563eb)}.risk-sync{display:flex;align-items:center;flex-wrap:wrap;gap:8px;background:color-mix(in srgb,var(--warning-color,#dca426) 10%,transparent);padding:10px 12px;margin:10px 0;border-radius:6px}.risk-sync details{flex-basis:100%}.risk-feedback{display:grid;gap:12px;min-width:0;color:var(--v2-ink,#243244)}.risk-response{border-top:1px solid var(--border-color,#dce2e9);padding:10px 0 0}.risk-response>header{display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:12px}.risk-response>header strong{flex:1;min-width:0;overflow-wrap:anywhere}.risk-response.revoked{opacity:.65}.risk-feedback .risk-response>footer{position:sticky;bottom:0;background:var(--cf-surface,#fff);padding:12px 0 0;margin-top:16px;border-top:1px solid var(--v2-border,#dce2e9)}.risk-feedback :deep(.n-button){min-height:36px}.risk-audit{font-size:12px;border-top:1px solid var(--border-color);padding-top:12px}.risk-audit summary{cursor:pointer;min-height:30px}.risk-local-draft{margin-top:12px;border:1px solid var(--border-color,#dce2e9);border-radius:6px;padding:12px}.risk-local-draft summary{cursor:pointer;margin-bottom:10px}.wide{grid-column:1/-1}.risk-modal{width:min(660px,calc(100vw - 24px));max-height:90dvh;overflow:auto}.risk-confirm{width:min(480px,calc(100vw - 24px))}.risk-modal :deep(.n-card__footer){display:flex;justify-content:flex-end}.risk-page button{transition:background-color 180ms ease-out,border-color 180ms ease-out}.risk-page button:focus-visible{outline:2px solid var(--primary-color,#2563eb);outline-offset:2px}
:global(.risk-modal.n-modal){width:min(660px,calc(100vw - 24px));max-height:90dvh;overflow:auto}:global(.risk-confirm.n-modal){width:min(480px,calc(100vw - 24px))}
.risk-section-heading :deep(.n-tag){max-width:100%;height:auto;white-space:normal}.risk-section-heading :deep(.n-tag__content){white-space:normal;overflow-wrap:anywhere;line-height:1.5}
@media(max-width:1100px){.risk-publish>.risk-fields{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media(max-width:700px){.risk-page{padding:10px 8px;gap:10px}.risk-fields,.risk-publish>.risk-fields{grid-template-columns:1fr}.risk-toolbar>strong{font-size:15px}.risk-toolbar>.risk-tools{gap:6px}.risk-toolbar>.risk-tools .n-button{padding-inline:10px}.risk-page :deep(.n-button),.risk-feedback :deep(.n-button){min-height:40px}.risk-page :deep(.n-button--primary-type),.risk-feedback .risk-response>footer :deep(.n-button){min-height:44px}.risk-footer{padding:10px 0 calc(10px + env(safe-area-inset-bottom))}.risk-footer>.n-button{width:100%}.risk-feedback .risk-response>footer{gap:8px;padding-bottom:env(safe-area-inset-bottom)}.risk-feedback .risk-response>footer>.risk-tools{width:auto;margin-left:auto}.risk-list-controls>.n-input{width:100%}.risk-list-controls>.n-select{width:150px}.risk-list-footer{justify-content:flex-end}.risk-recipients summary{gap:8px}.risk-scope-summary{flex-basis:100%;order:2}.risk-recipient-editor{grid-template-columns:1fr}.risk-section-heading{gap:6px}:global(.workspace-v2 .risk-footer){bottom:calc(68px + env(safe-area-inset-bottom))}}
.risk-toolbar>strong{flex-basis:8em}
@media(prefers-reduced-motion:reduce){.risk-page button{transition:none}}
@media(max-width:700px){.risk-publish>.risk-fields{grid-template-columns:repeat(2,minmax(0,1fr))}.risk-publish>.risk-fields>label:nth-child(-n+2){grid-column:1/-1}}
@media(max-width:700px){.risk-publish>.risk-footer{position:static;bottom:auto}:global(.workspace-v2 .risk-publish>.risk-footer>.n-button){scroll-margin-bottom:calc(80px + env(safe-area-inset-bottom))}}
</style>
