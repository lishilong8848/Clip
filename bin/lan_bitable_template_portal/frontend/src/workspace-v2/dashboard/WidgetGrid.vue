<template>
  <p v-if="gridFailed&&!flow" role="alert">布局工具暂未加载。<button type="button" @click="initializeGrid">重试布局</button></p>
  <div ref="host" class="grid-stack v2-widget-grid" :class="{'is-editing':editing,'v2-flow-grid':flow||!gridReady}" :aria-label="label">
    <TransitionGroup :css="false" @enter="enter" @leave="leave">
    <div v-for="item in items" v-show="!shown || shown.includes(item.id)" :key="item.id" class="grid-stack-item" :style="displayStyle(item)" :gs-id="item.id" :data-widget-id="item.id" :data-widget-kind="item.kind" :data-widget-display="item.display" :data-content-sized="contentSized(item.id) || undefined">
      <section class="grid-stack-item-content v2-widget" :aria-label="item.title">
        <header class="v2-widget-head">
          <button v-if="editing" class="v2-widget-drag" data-v2-navigation type="button" :aria-label="'拖动'+item.title" :title="'拖动'+item.title"><GripVertical :size="16" /></button>
          <h2><slot name="title" :item="item">{{ item.title }}</slot></h2><slot name="tools" :item="item" />
        </header>
        <WidgetViewport :editing="editing"><slot :item="item" /></WidgetViewport>
      </section>
    </div>
    </TransitionGroup>
  </div>
</template>
<script setup lang="ts" generic="T extends Widget & {minW?:number;minH?:number}">
import { nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import type { GridStack, GridItemHTMLElement, GridStackWidget } from 'gridstack';
import { GripVertical } from 'lucide-vue-next';
import 'gridstack/dist/gridstack.min.css';
import { loadResource } from '../../pageResources';
import type { Widget } from './layout';
import type {WorkZone} from '../businessViews';
import WidgetViewport from '../WidgetViewport.vue';
const props=withDefaults(defineProps<{items:T[];editing:boolean;cellHeight?:number;label?:string;adaptive?:boolean;flow?:boolean;zones?:WorkZone[];shown?:string[];contentSizedIds?:string[]}>(),{cellHeight:80,label:'个人工作台组件',adaptive:false});
function displayStyle(item:T){
  const index=props.zones?.findIndex(zone=>zone.id===item.id)??-1;
  return {'--widget-order':index>=0?index:item.y*12+item.x,'--widget-span':index>=0?props.zones![index]!.span:item.w};
}
const emit=defineEmits<{layout:[items:T[]]}>();
const host=ref<HTMLElement>();
const gridReady=ref(false),gridFailed=ref(false);
let grid:GridStack|null=null,syncing=false,disposed=false,initializing=false;
const reduced=window.matchMedia('(prefers-reduced-motion: reduce)');
const mobile=window.matchMedia('(max-width:760px)');
function transition(el:Element,done:()=>void,leaving:boolean){
  const panel=el.querySelector('.v2-widget');if(!panel||reduced.matches){done();return;}
  const frames=[{opacity:0,transform:'translateY(8px) scale(.98)'},{opacity:1,transform:'translateY(0) scale(1)'}];
  // Animate the panel only; GridStack owns the surrounding layout geometry.
  const animation=panel.animate(leaving?frames.reverse():frames,{duration:leaving?180:300,easing:leaving?'ease-in':'cubic-bezier(.22,1.08,.4,1)',fill:'both'});
  animation.onfinish=()=>{done();animation.cancel();};animation.oncancel=done;
}
function enter(el:Element,done:()=>void){transition(el,done,false);}
function leave(el:Element,done:()=>void){transition(el,done,true);}
const contentSized=(id:string)=>!props.flow&&!props.editing&&props.contentSizedIds?.includes(id);
const geometry=(w:T):GridStackWidget=>({id:w.id,x:w.x,y:w.y,w:w.w,h:w.h,minW:w.minW||(w.kind==='module'?4:3),minH:w.minH||(w.kind==='module'?6:3),maxH:contentSized(w.id)?0:props.adaptive||w.kind==='module'?30:12,sizeToContent:!!contentSized(w.id),resizeToContentParent:contentSized(w.id)?'.v2-responsive-body':undefined});
let contentObserver:ResizeObserver|undefined;
function observeContent(){
  contentObserver?.disconnect();
  if(!grid||!props.contentSizedIds?.length||props.editing)return;
  contentObserver ||= new ResizeObserver(entries=>{if(disposed||props.editing||mobile.matches)return;for(const entry of entries){const el=entry.target.closest<GridItemHTMLElement>('.grid-stack-item');if(el&&contentSized(el.dataset.widgetId||''))grid?.resizeToContent(el);}});
  for(const el of host.value!.querySelectorAll<GridItemHTMLElement>('.grid-stack-item'))if(contentSized(el.dataset.widgetId||'')){const child=el.querySelector('.v2-module-block');if(child)contentObserver.observe(child);grid.resizeToContent(el);}
}
async function sync(reportPositions=true){
  await nextTick();if(!grid||disposed)return;syncing=true;grid.batchUpdate();
  const ids=new Set(props.items.map(w=>w.id));
  // Vue may already detach a removed panel when reduced motion skips its leave animation.
  for(const node of [...grid.engine.nodes])if(!ids.has(node.id||'')&&node.el)grid.removeWidget(node.el,false,false);
  for(const el of host.value!.querySelectorAll<GridItemHTMLElement>('.grid-stack-item')){
    const item=props.items.find(w=>w.id===el.dataset.widgetId);if(item&&!el.gridstackNode)grid.makeWidget(el,geometry(item));
  }
  grid.load(props.items.map(geometry),false);grid.batchUpdate(false);grid.setStatic(!props.editing||mobile.matches);syncing=false;observeContent();
  if(reportPositions)changed();
}
function changed(){
  if(syncing||!grid||!props.editing)return;
  // Mobile uses content-sized CSS flow, without rewriting desktop geometry.
  const positions=grid.save(false,false,undefined,12) as GridStackWidget[];
  const next=props.items.map(w=>{const p=positions.find(p=>p.id===w.id);return p?{...w,x:p.x??0,y:p.y??0,w:p.w??p.minW??1,h:p.h??p.minH??1}:w;});
  if(next.some((w,i)=>['x','y','w','h'].some(k=>w[k as keyof Widget]!==props.items[i]?.[k as keyof Widget])))emit('layout',next);
}
function motion(){grid?.setAnimation(!reduced.matches);}
async function controls(){await nextTick();grid?.setStatic(!props.editing||mobile.matches);for(const el of grid?.getGridItems()||[])grid?.refreshDragHandles(el);}
async function initializeGrid(){
  if(disposed||!host.value||props.flow||grid||initializing)return;
  initializing=true;gridFailed.value=false;
  try{
    const {GridStack}=await loadResource(()=>import('gridstack'));
    if(disposed||!host.value||props.flow)return;
    grid=GridStack.init({column:12,mode:'compact',cellHeight:props.cellHeight,margin:8,animate:!reduced.matches,staticGrid:!props.editing||mobile.matches,handle:'.v2-widget-drag',draggable:{scroll:true},resizable:{handles:'se'},alwaysShowResizeHandle:true},host.value);
    grid?.on('change',changed);grid?.on('dragstop resizestop',()=>queueMicrotask(changed));
    gridReady.value=!!grid;
    await sync(false);
  }catch{
    if(!disposed){grid?.destroy(false);grid=null;gridReady.value=false;gridFailed.value=true;}
  }finally{initializing=false;}
}
onMounted(()=>{
  void initializeGrid();
  reduced.addEventListener('change',motion);mobile.addEventListener('change',controls);
});
watch(()=>props.flow,initializeGrid,{flush:'post'});
watch(()=>JSON.stringify(props.items.map(item=>[item.id,item.x,item.y,item.w,item.h,item.minW,item.minH])),()=>void sync());
watch(()=>props.editing,controls);
watch(()=>props.editing,()=>{if(props.contentSizedIds?.length)void sync();});
onBeforeUnmount(()=>{disposed=true;contentObserver?.disconnect();reduced.removeEventListener('change',motion);mobile.removeEventListener('change',controls);grid?.destroy(false);grid=null;});
</script>
