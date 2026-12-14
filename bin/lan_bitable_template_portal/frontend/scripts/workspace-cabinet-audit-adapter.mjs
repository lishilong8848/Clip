import {parse} from '@vue/compiler-sfc';

function nodes(source, predicate) {
  const found=[];
  function walk(node){if(node.type===1&&predicate(node))found.push(node);for(const child of node.children||[])walk(child);}
  const template=parse(source).descriptor.template||parse('<template>'+source+'</template>').descriptor.template;
  walk(template.ast);return found;
}
const hasClass=(node,name)=>node.props?.some(prop=>prop.name==='class'&&prop.value?.content.split(/\s+/).includes(name));
function one(source,predicate,label){const found=nodes(source,predicate);if(found.length!==1)throw new Error('Cabinet audit anchor changed: '+label+' ('+found.length+')');return found[0];}
const body=node=>node.loc.source.replace(/^<[^>]+>/,'').replace(/<\/[^>]+>$/,'');

// V2-only presentation; reuse the original actions, permission gates and count bindings.
export function adaptCabinetAudit(source,kind){
  let code=source;
  code=code.replace('</script>',`function v2CabinetKnownSum(values: unknown[]): number | string {
  return values.every(value=>typeof value==='number'&&Number.isFinite(value)) ? (values as number[]).reduce((sum,value)=>sum+value,0) : '—';
}
</script>`);
  if(kind==='page'){
    const heading=one(code,node=>node.tag==='header'&&hasClass(node,'heading'),'heading');
    const actions=one(heading.loc.source,node=>hasClass(node,'actions'),'actions');
    code=code.replace(actions.loc.source,actions.loc.source.replace('class="actions"', 'class="actions v2-cabinet-actions"'));
    code=code.replace('<script setup lang="ts">',`<script setup lang="ts">
import CabinetRoomTable from '../workspace-v2/CabinetRoomTable.vue';`);
  }else{
    const scope=one(code,node=>node.tag==='select'&&node.props.some(prop=>prop.name==='model'&&prop.exp?.content==='listScope'),'batch scope');
    // The page-header ScopePicker controls the same route/props; keep one scope input.
    code=code.replace(scope.loc.source,'');
    code=code.replace("listScope = ref(props.scope || '')","listScope = ref(buildingOptions.value.some(item=>item.value===props.scope)?props.scope:'')");
    code=code.replace('</script>',`watch(()=>props.scope,()=>{
  listScope.value=buildingOptions.value.some(item=>item.value===props.scope)?props.scope:'';
  if(!batchId&&mode!=='new')void loadList(1);
});
</script>`);
    const table=one(code,node=>node.tag==='table'&&hasClass(node,'batch-list-table'),'batch list');
    const row=one(table.loc.source,node=>node.tag==='tr'&&node.props.some(prop=>prop.name==='for'),'batch row');
    const cells=row.children.filter(node=>node.tag==='td');
    if(cells.length!==10)throw new Error('Cabinet audit batch columns changed');
    const content=cells.map(body);
    const countValues=["{{ item.stats?.total ?? '—' }}", "{{ item.pending_rows ?? item.pending_label ?? '—' }}", "{{ item.stats?.confirmable ?? '—' }}", "{{ v2CabinetKnownSum(['duplicate','conflict','invalid','failed','rollback_failed','rollback_blocked'].map(key=>item.stats?.[key])) }}"];
    const counts=['总数','待处理','可确认','异常'].map((label,index)=>`<div><dt>${label}</dt><dd>${countValues[index]}</dd></div>`).join('');
    const cards=`<div class="v2-batch-cards"><article v-for="item in list.items || []" :key="item.batch_id" class="v2-batch-card" :class="{'todo-batch':item.is_todo}"><header><strong>{{ item.title || item.batch_id.slice(0,8) }}</strong>${content[3]}</header><p>${content[2]}</p><dl>${counts}</dl><footer>${content[9]}<details><summary>批次信息</summary><div class="batch-name">${content[0]}</div><p>来源：${content[1]}</p><p>创建：${content[8]}</p></details></footer></article></div>`;
    code=code.replace(table.loc.source,cards+table.loc.source);
  }
  return code+'\n<style scoped src="../workspace-v2/cabinetAudit.css"></style>\n';
}
