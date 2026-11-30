<template>
  <NDropdown placement="bottom-end" trigger="click" scrollable style="max-height:min(460px, calc(100dvh - 64px))"
    :options="options" @select="selectTheme">
    <NButton quaternary class="v2-mode-button" aria-label="主题配色" title="主题配色"><Palette :size="18" aria-hidden="true" /></NButton>
  </NDropdown>
</template>
<script setup lang="ts">
import {computed,h} from 'vue';
import {NButton,NDropdown,useMessage,type DropdownOption} from 'naive-ui';
import {Check,Moon,Palette,Sun} from 'lucide-vue-next';
import {nightMode,paletteId,palettes,saveNightMode,savePalette,type PaletteId} from './theme';
const props=defineProps<{userId:string}>();
const message=useMessage();
const labels={panorama:'全景蓝',mineral:'松绿',ocean:'海蓝',violet:'暮紫',cyber:'赛博青',neon:'霓虹玫红',lava:'熔岩橙',graphite:'石墨银'} satisfies Record<PaletteId,string>;
const selected=(active:boolean)=>active?{'aria-current':true}:undefined;
const options=computed<DropdownOption[]>(()=>[
  {type:'group',key:'appearance',label:'明暗模式',children:[
    {key:'light',label:'浅色外观',icon:()=>h(nightMode.value?Sun:Check,{size:16}),props:selected(!nightMode.value)},
    {key:'dark',label:'深色外观',icon:()=>h(nightMode.value?Check:Moon,{size:16}),props:selected(nightMode.value)},
  ]},
  {type:'group',key:'palettes',label:'主题配色',children:Object.entries(labels).map(([key,label])=>({
    key,label:paletteId.value===key?label+' · 已选':label,
    icon:()=>h('span',{style:{width:'13px',height:'13px',borderRadius:'50%',background:palettes[key as PaletteId][nightMode.value?'dark':'light'].accent}}),
    props:selected(paletteId.value===key),
  }))},
]);
function selectTheme(key:string){
  if(key==='light'||key==='dark'){
    if(!saveNightMode(props.userId,key==='dark'))message.warning('当前外观已切换，浏览器未能保存偏好。');
  }else if(!savePalette(props.userId,key as PaletteId)){
    message.warning('当前配色已切换，浏览器未能保存偏好。');
  }
}
</script>
