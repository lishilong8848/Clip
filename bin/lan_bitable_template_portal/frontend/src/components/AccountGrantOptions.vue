<script setup lang="ts">
import { computed, ref } from 'vue';
import { Search } from 'lucide-vue-next';

type Option = { value: string; label: string; group?: string; includes?: string };
const props = defineProps<{
  modelValue?: string[];
  options: Option[];
  selectable: string[];
  disabled: boolean;
}>();
const emit = defineEmits<{ 'update:modelValue': [value: string[]] }>();
const query = ref('');
const term = computed(() => query.value.trim().toLowerCase());
const current = computed(() => new Set(props.modelValue));
const allowed = computed(() => new Set(props.selectable));
const groups = computed(() => {
  const result = new Map<string, Option[]>([['通告办理',[]],['通告时间台账',[]],['库存盘点',[]]]);
  for (const option of props.options) {
    // These actions share one entry even when an older catalog puts them under 业务管理.
    const id = option.value;
    const name = id === 'inventory_stocktake' || id.startsWith('inventory_stocktake_') ? '库存盘点'
      : id === 'notice_timeline' || id === 'notice_time_edit' ? '通告时间台账'
      : option.group || '功能模块';
    const search = [name, option.label, option.includes, name === '库存盘点' ? '重点抽盘 库存核盘 盘点与核盘' : ''].join(' ');
    if (!search.toLowerCase().includes(term.value)) continue;
    if (!result.has(name)) result.set(name, []);
    result.get(name)!.push(option);
  }
  return Array.from(result).filter(([,options])=>options.length).map(([label, options]) => {
    const ids = options.map(o=>o.value).filter(id=>allowed.value.has(id));
    const count = ids.filter(id=>current.value.has(id)).length;
    return { label, options, ids, count, full: ids.length>0 && count===ids.length };
  });
});
const visible = computed(() => groups.value.flatMap(group=>group.ids));
const marked = computed(() => visible.value.filter(id=>current.value.has(id)).length);

function toggle(ids:string[], checked:boolean) {
  if (props.disabled) return;
  const next = new Set(current.value);
  for (const id of ids) {
    if (!allowed.value.has(id)) continue;
    if (checked) next.add(id);
    else next.delete(id);
  }
  emit('update:modelValue', [...next]);
}
function checked(event:Event) { return (event.target as HTMLInputElement).checked; }
</script>

<template>
  <div class="grant-catalog" role="group" aria-label="授权功能">
    <div class="catalog-tools">
      <label class="catalog-search"><Search :size="15" aria-hidden="true"/><input v-model="query" type="search" placeholder="搜索功能或权限" aria-label="搜索授权功能"></label>
      <button type="button" @click="toggle(visible,true)" :disabled="disabled || marked===visible.length">{{ term?'全选匹配项':'全选功能' }}</button>
      <button type="button" @click="toggle(visible,false)" :disabled="disabled || !marked">{{ term?'清空匹配项':'清空功能' }}</button>
    </div>
    <div class="catalog-list">
      <section v-for="group in groups" :key="group.label" class="grant-section" role="group" :aria-label="group.label">
        <label class="grant-heading" :class="{locked:!group.ids.length || disabled}">
          <input type="checkbox" :aria-label="'选择'+group.label+'全部模块'" :checked="group.full"
            :indeterminate="group.count>0&&!group.full" :disabled="disabled||!group.ids.length"
            @change="toggle(group.ids,checked($event))">
          <strong>{{ group.label }}</strong>
          <small v-if="group.ids.length">{{ group.count }} / {{ group.ids.length }}</small>
          <span v-if="!disabled&&group.ids.length">{{ group.full?'取消全选':term?'全选匹配项':'全选本组' }}</span>
          <span v-else>只读</span>
        </label>
        <div class="grant-options module-options">
          <label v-for="opt in group.options" :key="opt.value" class="grant-option"
            :class="{granted:current.has(opt.value),locked:disabled||!allowed.has(opt.value)}"
            :title="!allowed.has(opt.value)?'当前账号或该人员级别不允许调整此项':opt.label">
            <input type="checkbox" :value="opt.value" :aria-label="opt.label" :checked="current.has(opt.value)"
              :disabled="disabled||!allowed.has(opt.value)" @change="toggle([opt.value],checked($event))">
            <span>{{ group.label==='库存盘点' ? opt.label.replace(/^库存盘点\s*·\s*/,'') : opt.label }}<small v-if="opt.includes">含 {{ opt.includes }}</small></span>
          </label>
        </div>
      </section>
      <p v-if="!groups.length" class="catalog-empty" role="status">{{ term?'未找到匹配的功能':'暂无可分配的功能' }}</p>
    </div>
  </div>
</template>

<style scoped>
.grant-catalog{
  --accent:var(--v2-primary,var(--primary,#245bcb));--line:var(--soft-edge,var(--border,#dce4ed));
  --quiet:var(--v2-muted,var(--muted,#5b6b82));--tint:color-mix(in srgb,var(--accent) 8%,transparent);
  display:grid;gap:10px;min-width:0;min-height:0;container-type:inline-size;
}
.grant-catalog .catalog-tools{display:flex;align-items:center;gap:6px;flex-wrap:wrap}
.grant-catalog .catalog-tools button{flex:none;min-height:32px;padding:5px 9px;font-size:13px;border:1px solid var(--line);border-radius:7px;background:transparent;box-shadow:none;color:var(--accent);cursor:pointer}
.grant-catalog .catalog-tools button:hover:enabled{background:var(--tint)}
.grant-catalog .catalog-tools button:disabled{opacity:.5;cursor:default;color:var(--quiet)}
.grant-catalog .catalog-tools .catalog-search{display:flex;align-items:center;flex:1 1 128px;gap:5px;margin:0;padding:0 8px;min-width:0;color:var(--quiet);border:1px solid var(--line);border-radius:7px}
.grant-catalog .catalog-tools .catalog-search input{flex:1;min-height:32px;min-width:0;width:100%;margin:0;padding:4px 0;background:transparent;color:inherit;box-shadow:none;border:0;font-size:13px}
.grant-catalog .catalog-search:focus-within{outline:2px solid var(--accent);outline-offset:1px}
.catalog-list{display:grid;align-content:start;gap:10px;min-width:0;overscroll-behavior:contain;overflow:auto;padding:1px 4px 2px 1px;scrollbar-width:thin}
.grant-section{min-width:0;border:1px solid var(--line);border-radius:9px;overflow:clip}
.grant-catalog .grant-section :is(.grant-heading,.grant-option){box-sizing:border-box;display:flex;gap:8px;align-items:center;min-width:0;min-height:36px;padding:6px 9px;margin:0;cursor:pointer;line-height:1.4;font-size:14px;overflow-wrap:anywhere}
.grant-catalog .grant-section .grant-heading{min-height:39px;background:color-mix(in srgb,var(--quiet) 7%,transparent);border-bottom:1px solid var(--line)}
.grant-catalog .grant-heading strong{font-weight:650;color:inherit}
.grant-catalog .grant-heading small{color:var(--quiet);font-variant-numeric:tabular-nums}
.grant-catalog .grant-heading span{margin-left:auto;white-space:nowrap;font-weight:500;font-size:13px;color:var(--accent)}
.grant-options{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,168px),1fr));padding:5px;gap:3px}
.grant-option{border-radius:6px}
.grant-catalog .grant-section .locked{cursor:default;color:var(--quiet);opacity:.75}
.grant-catalog .grant-option.granted:not(.locked),.grant-section label:hover:not(.locked){background:var(--tint);color:var(--accent)}
.grant-catalog .grant-section input[type=checkbox]{flex:none;accent-color:var(--accent);margin:0;width:16px;height:16px}
.catalog-empty{padding:16px;text-align:center;color:var(--quiet)}
@container(max-width:345px){.grant-catalog .catalog-tools .catalog-search{flex-basis:100%}.grant-options{grid-template-columns:repeat(2,minmax(0,1fr))}.grant-catalog .grant-section .grant-option{padding:5px 4px;gap:5px;font-size:13px}}
@media(pointer:coarse){.grant-catalog .grant-section :is(.grant-heading,.grant-option){min-height:42px}}
</style>
