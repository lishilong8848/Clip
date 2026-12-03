<template>
  <section class="tool-settings" aria-label="工具配置">
    <div class="settings-line settings-heading">
      <div><span v-if="data">{{ scopedAssets.length }} 条工具记录</span></div>
      <NButton size="small" :loading="loading" :disabled="saving" @click="load(true)">刷新配置</NButton>
    </div>
    <NAlert v-if="error" type="error" :bordered="false">{{ error }}</NAlert>
    <NAlert v-if="message" type="success" :bordered="false">{{ message }}</NAlert>
    <div class="settings-layout">
      <section class="settings-list" aria-label="选择工具">
        <div class="settings-filters">
          <NInput v-model:value="search" clearable placeholder="搜索工具、型号或位置" aria-label="搜索工具" :disabled="saving" />
          <NSelect v-model:value="building" clearable :options="buildingOptions" placeholder="全部楼栋" aria-label="楼栋筛选" :disabled="saving" />
          <NSelect v-model:value="profession" clearable :options="professionOptions" placeholder="全部专业" aria-label="专业筛选" :disabled="saving" />
        </div>
        <div class="settings-list-bar">
          <NCheckbox :checked="pageSelected" :indeterminate="pagePartlySelected" :disabled="locked || !pageAssets.length" @update:checked="selectPage">全选本页</NCheckbox>
          <span>已选 {{ selectedAssets.length }} 项</span>
          <NButton text size="small" :disabled="locked || !selectedAssets.length" @click="selected.clear()">取消全选</NButton>
        </div>
        <div v-if="pageAssets.length" class="settings-records">
          <div v-for="row in pageAssets" :key="row.id" class="settings-record" :class="{ 'settings-record-current': row.id === selection || selected.has(row.id) }">
            <NCheckbox :checked="selected.has(row.id)" :disabled="locked" :aria-label="'批量选择 ' + row.name" @update:checked="checked => toggle(row.id, checked)" />
            <button type="button" :aria-pressed="row.id === selection" :disabled="locked" @click="selection = row.id">
              <strong>{{ row.name }}</strong>
              <small>{{ [row.scope + '楼', row.profession, row.model, row.location].filter(Boolean).join(' · ') }}</small>
            </button>
            <small v-if="row.responsible_name" class="settings-owner">{{ row.responsible_name }}</small>
          </div>
        </div>
        <p v-else class="settings-empty" role="status">{{ loading ? '正在读取工具…' : '没有符合条件的工具' }}</p>
        <NPagination v-if="pageCount > 1" v-model:page="page" :page-count="pageCount" :page-slot="5" simple :disabled="locked" />
      </section>
      <section class="settings-editor" aria-label="责任人编辑">
        <template v-if="selectedAssets.length">
          <h3>批量配置 · {{ selectedAssets.length }} 项</h3>
          <small>{{ selectedScopes.map(scope => scope + '楼').join('、') }}</small>
          <label>工具负责人
            <NSelect v-model:value="batch.responsible_id" clearable filterable :disabled="locked" :options="batchResponsibleOptions" placeholder="保持原配置" />
          </label>
          <label v-if="batchCanSetSupervisor">送检专业主管
            <NSelect v-model:value="batch.supervisor" clearable filterable :disabled="locked" :options="batchSupervisorOptions" placeholder="保持原配置" />
          </label>
          <small v-else>批量设置送检专业主管时，请选择均启用送检的工具。</small>
          <div><NButton type="primary" :loading="saving" :disabled="loading || !batchDirty" @click="saveBatch">保存批量配置</NButton></div>
        </template>
        <template v-else-if="asset && form">
          <h3>{{ asset.scope }}楼 · {{ asset.name }}</h3>
          <small v-if="asset.profession || asset.location || asset.quantity != null">{{ [asset.profession, asset.location, asset.quantity != null ? asset.quantity + ' 件' : ''].filter(Boolean).join(' · ') }}</small>
          <small>维护周期 {{ asset.source_self_cycle || '—' }} · 送检周期 {{ asset.source_external_cycle || '—' }}</small>
          <label>工具负责人 <NSelect v-model:value="form.responsible_id" aria-label="工具负责人" :options="responsibleOptions" filterable clearable :disabled="locked" placeholder="选择有本楼权限的人员" /></label>
          <label v-if="asset.source_external_cycle && asset.source_external_cycle !== '停用'">送检专业主管 <NSelect v-model:value="form.supervisor" :options="supervisorOptions" filterable clearable :disabled="locked" placeholder="选择对应专业主管" /></label>
          <div><NButton type="primary" :loading="saving" :disabled="loading || !dirty" @click="saveTool">保存配置</NButton></div>
        </template>
        <p v-else class="settings-empty">点击工具编辑单条，或勾选多项批量配置。</p>
      </section>
    </div>
    <p v-if="data?.scrap_approvers?.length" class="settings-line settings-approval">
      报废审批人 {{ data.scrap_approvers.join('、') }}（任一位同意后生效）
    </p>
  </section>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue';
import { NAlert, NButton, NCheckbox, NInput, NPagination, NSelect } from 'naive-ui';
import { requestJson, requestPeople } from '../api/client';
import { toolProfession, toolProfessionOptions } from './tool-profession';

const props = defineProps<{ scope?: string }>();
const emit = defineEmits<{ changed: []; saving: [value: boolean] }>();
interface Asset {
  id: string; name: string; model: string; location: string; scope: string; quantity: number;
  revision: number; supervisor?: string; profession?: string; responsible_id?: string; responsible_name?: string;
  source_self_cycle: string; source_external_cycle: string;
}
interface Inventory { items: Asset[]; scrap_approvers: string[] }
interface Person { id: string; name: string; category: string; position?: string; final_scopes: string[] }
const data = ref<Inventory>();
const people = ref<Person[]>([]);
const selection = ref<string | null>(null);
const selected = reactive(new Set<string>());
const search = ref('');
const building = ref<string | null>(null);
const profession = ref<string | null>(null);
const page = ref(1);
const pageSize = 16;
const batch = reactive<{ supervisor: string | null; responsible_id: string | null }>({ supervisor: null, responsible_id: null });
const form = ref<{ supervisor: string | null; responsible_id: string | null }>();
const loading = ref(false);
const saving = ref(false);
const locked = computed(() => loading.value || saving.value);
const message = ref('');
const error = ref('');
let read: AbortController | undefined;
const scopedAssets = computed(() => (data.value?.items || []).filter(row =>
  !props.scope || ['ALL', 'CAMPUS'].includes(props.scope) || row.scope === props.scope));
const asset = computed(() => scopedAssets.value.find(row => row.id === selection.value));
const buildingOptions = computed(() => [...new Set(scopedAssets.value.map(row => row.scope))]
  .sort().map(value => ({ value, label: value + '楼' })));
const professionOptions = computed(() => toolProfessionOptions(scopedAssets.value).slice(1));
const filteredAssets = computed(() => {
  const terms = search.value.toLowerCase().trim().split(/\s+/).filter(Boolean);
  return scopedAssets.value.filter(row => (!building.value || row.scope === building.value)
    && (!profession.value || toolProfession(row.profession) === profession.value)
    && terms.every(term => [row.scope + '楼', row.name, row.model, row.location, row.responsible_name].join(' ').toLowerCase().includes(term)));
});
const pageCount = computed(() => Math.max(1, Math.ceil(filteredAssets.value.length / pageSize)));
const pageAssets = computed(() => filteredAssets.value.slice((page.value - 1) * pageSize, page.value * pageSize));
const selectedAssets = computed(() => scopedAssets.value.filter(row => selected.has(row.id)));
const selectedScopes = computed(() => [...new Set(selectedAssets.value.map(row => row.scope))].sort());
const selectedOnPage = computed(() => pageAssets.value.filter(row => selected.has(row.id)).length);
const pageSelected = computed(() => !!pageAssets.value.length && selectedOnPage.value === pageAssets.value.length);
const pagePartlySelected = computed(() => selectedOnPage.value > 0 && !pageSelected.value);
const batchCanSetSupervisor = computed(() => selectedAssets.value.length > 0 && selectedAssets.value.every(row =>
  row.source_external_cycle && row.source_external_cycle !== '停用'));
const isSupervisor = (person: Person) => person.category === 'supervisor' || !!person.position?.includes('主管');
const toOption = (person: Person) => ({ value: person.id, label: person.name });
const batchEligible = computed(() => people.value.filter(person =>
  selectedScopes.value.every(scope => person.final_scopes.includes(scope))));
const clearAssignment = { value: '', label: '清空已有配置' };
const batchResponsibleOptions = computed(() => [clearAssignment, ...batchEligible.value.map(toOption)]);
const batchSupervisorOptions = computed(() => [clearAssignment, ...batchEligible.value.filter(isSupervisor).map(toOption)]);
const batchDirty = computed(() => batch.responsible_id !== null || (batchCanSetSupervisor.value && batch.supervisor !== null));
const eligiblePeople = computed(() => people.value.filter(person => asset.value && person.final_scopes.includes(asset.value.scope)));
const supervisorOptions = computed(() => eligiblePeople.value.filter(isSupervisor).map(toOption));
const responsibleOptions = computed(() => {
  const options = eligiblePeople.value.map(person => ({ value: person.id, label: person.name }));
  const current = asset.value;
  if (current?.responsible_id && !options.some(option => option.value === current.responsible_id))
    return [...options, { value: current.responsible_id, label: (current.responsible_name || '原负责人') + '（待核对）', disabled: true }];
  return options;
});
const changes = computed(() => {
  const fields: Record<string, string> = {};
  if (!asset.value || !form.value) return fields;
  for (const key of ['responsible_id', 'supervisor'] as const) {
    if ((form.value[key] || '') !== (asset.value[key] || '')) fields[key] = form.value[key] || '';
  }
  return fields;
});
const dirty = computed(() => Object.keys(changes.value).length > 0);
const showError = (value: unknown) => { error.value = value instanceof Error ? value.message : '配置操作未完成，请重试。'; };
watch([building, profession, search], () => { page.value = 1; });
watch(() => props.scope, () => { building.value = null; selected.clear(); selection.value = null; });
watch(pageCount, count => { page.value = Math.min(page.value, count); });
watch(scopedAssets, assets => {
  const available = new Set(assets.map(row => row.id));
  for (const id of selected) if (!available.has(id)) selected.delete(id);
});
watch([batchResponsibleOptions, batchSupervisorOptions, batchCanSetSupervisor], ([owners, supervisors, showSupervisor]) => {
  if (!selected.size || !owners.some(option => option.value === batch.responsible_id)) batch.responsible_id = null;
  if (!showSupervisor || !supervisors.some(option => option.value === batch.supervisor)) batch.supervisor = null;
});
watch(asset, value => {
  form.value = value ? { supervisor: value.supervisor || null, responsible_id: value.responsible_id || null } : undefined;
}, { immediate: true });
function toggle(id: string, checked: boolean) {
  if (checked) selected.add(id);
  else selected.delete(id);
}
function selectPage(checked: boolean) {
  for (const row of pageAssets.value) toggle(row.id, checked);
}

async function load(force = false) {
  read?.abort();
  const controller = read = new AbortController();
  const options = { signal: controller.signal, cache: 'no-store' as const };
  loading.value = true;
  error.value = '';
  try {
    const [inventory, directory] = await Promise.all([
      requestJson('/api/tool-self-check/inventory', options),
      requestPeople('/api/tool-self-check/inventory/people', { ...options, fresh: force }),
    ]);
    if (controller.signal.aborted) return;
    data.value = inventory as Inventory;
    people.value = directory.items as Person[];
  } catch (value) { if (!controller.signal.aborted) showError(value); }
  finally { if (read === controller) loading.value = false; }
}
async function save(path: string, body: object, bulk = false) {
  saving.value = true;
  emit('saving', true);
  error.value = message.value = '';
  try {
    const result = await requestJson(`/api/tool-self-check/inventory/${path}`, { method: 'POST', body: JSON.stringify(body) });
    message.value = bulk ? (result.updated ? `已更新 ${result.updated} 项工具的责任人配置。` : '所选工具配置已一致。') : '配置已保存。';
    if (bulk) selected.clear();
    emit('changed');
    await load();
  } catch (value) { showError(value); }
  finally { saving.value = false; emit('saving', false); }
}
function saveTool() {
  if (asset.value && dirty.value && !locked.value) void save(encodeURIComponent(asset.value.id), {
    ...changes.value, revision: asset.value.revision });
}
function saveBatch() {
  if (locked.value || !selectedAssets.value.length || !batchDirty.value) return;
  const items = selectedAssets.value.map(({ id, revision }) => ({ id, revision }));
  const assignments: Record<string, string> = {};
  if (batch.responsible_id !== null) assignments.responsible_id = batch.responsible_id;
  if (batchCanSetSupervisor.value && batch.supervisor !== null) assignments.supervisor = batch.supervisor;
  void save('configure-batch', { items, ...assignments }, true);
}
onMounted(load);
onBeforeUnmount(() => read?.abort());
</script>

<style scoped>
.tool-settings { display:grid; gap:12px; min-width:0; }
.settings-line,.settings-list-bar { display:flex; flex-wrap:wrap; align-items:center; gap:8px 12px; min-width:0; }
.settings-heading { justify-content:space-between; }
.settings-layout { display:grid; grid-template-columns:minmax(0,1.55fr) minmax(0,1fr); gap:16px; align-items:start; }
.settings-list,.settings-editor { display:grid; gap:10px; min-width:0; }
.settings-filters { display:grid; grid-template-columns:minmax(0,1.55fr) repeat(2,minmax(0,1fr)); gap:8px; }
.settings-list-bar { min-height:28px; font-size:13px; }
.settings-list-bar span { margin-inline-start:auto; }
.settings-records { max-height:min(45dvh,440px); overflow:auto; border:1px solid var(--tool-line,var(--td-line,#cbd5e1)); border-radius:8px; }
.settings-record { display:grid; grid-template-columns:auto minmax(0,1fr) minmax(0,auto); gap:10px; align-items:center; padding:5px 10px; }
.settings-record + .settings-record { border-top:1px solid var(--tool-line,var(--td-line,#cbd5e1)); }
.settings-record-current { background:var(--td-tint,color-mix(in srgb,var(--cf-primary,#2563eb) 9%,transparent)); }
.settings-record button { display:grid; justify-content:stretch; justify-items:start; gap:2px; text-align:start; min-width:0; padding:4px 2px; color:inherit; background:none; border:0; cursor:pointer; }
.settings-record strong,.settings-record small { overflow-wrap:anywhere; }
.settings-owner { max-width:7em; }
.settings-editor { padding:14px; border:1px solid var(--tool-line,var(--td-line,#cbd5e1)); border-radius:8px; overflow-wrap:anywhere; }
.settings-editor h3 { font-size:16px; margin:0; }
.settings-editor label { display:grid; min-width:0; gap:4px; font-size:13px; }
.settings-heading span,.settings-record small,.settings-editor small,.settings-approval,.settings-empty { color:var(--tool-muted,var(--td-muted,inherit)); font-size:13px; }
.settings-approval,.settings-empty { margin:0; }
@media (max-width:720px) {
  .settings-layout { grid-template-columns:minmax(0,1fr); gap:12px; }
  .settings-records { max-height:min(29dvh,260px); }
  .settings-filters { grid-template-columns:repeat(2,minmax(0,1fr)); }
  .settings-filters > :first-child { grid-column:1 / -1; }
}
</style>
