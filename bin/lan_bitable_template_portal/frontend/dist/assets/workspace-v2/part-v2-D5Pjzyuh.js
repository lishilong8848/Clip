import{dP as M,cI as E,bL as b,bN as V,cG as S,hE as x,dy as F,ed as H,fg as _,ch as z,eN as L,a6 as A,he as D,c8 as g,cl as I,fF as k,ga as T,eD as $,ce as h,eM as G,gR as K}from"./part-v2-CP9mVLah.js";let y=!1;function O(){if(M&&window.CSS&&!y&&(y=!0,"registerProperty"in(window==null?void 0:window.CSS)))try{CSS.registerProperty({name:"--n-color-start",syntax:"<color>",inherits:!1,initialValue:"#0000"}),CSS.registerProperty({name:"--n-color-end",syntax:"<color>",inherits:!1,initialValue:"#0000"})}catch{}}function W(t){const{heightSmall:r,heightMedium:e,heightLarge:a,borderRadius:n}=t;return{color:"#eee",colorEnd:"#ddd",borderRadius:n,heightSmall:r,heightMedium:e,heightLarge:a}}const j={common:E,self:W};var q=b([V("skeleton",`
 height: 1em;
 width: 100%;
 transition:
 --n-color-start .3s var(--n-bezier),
 --n-color-end .3s var(--n-bezier),
 background-color .3s var(--n-bezier);
 animation: 2s skeleton-loading infinite cubic-bezier(0.36, 0, 0.64, 1);
 background-color: var(--n-color-start);
 `),b("@keyframes skeleton-loading",`
 0% {
 background: var(--n-color-start);
 }
 40% {
 background: var(--n-color-end);
 }
 80% {
 background: var(--n-color-start);
 }
 100% {
 background: var(--n-color-start);
 }
 `)]);const J={...x.props,text:Boolean,round:Boolean,circle:Boolean,height:[String,Number],width:[String,Number],size:String,repeat:{type:Number,default:1},animated:{type:Boolean,default:!0},sharp:{type:Boolean,default:!0}};var Z=S({name:"Skeleton",inheritAttrs:!1,props:J,setup(t){O();const{mergedClsPrefixRef:r,mergedComponentPropsRef:e}=D(t),a=g(()=>{var o,s;return t.size||((s=(o=e==null?void 0:e.value)==null?void 0:o.Skeleton)==null?void 0:s.size)}),n=x("Skeleton","-skeleton",q,j,t,r);return{mergedClsPrefix:r,style:g(()=>{const o=n.value,{common:{cubicBezierEaseInOut:s}}=o,v=o.self,{color:w,colorEnd:B,borderRadius:N}=v;let i;const{circle:l,sharp:P,round:C,width:u,height:c,text:p,animated:R}=t,f=a.value;f!==void 0&&(i=v[I("height",f)]);const d=l?u??c??i:u,m=(l?u??c:c)??i;return{display:p?"inline-block":"",verticalAlign:p?"-0.125em":"",borderRadius:l?"50%":C?"4096px":P?"":N,width:typeof d=="number"?k(d):d,height:typeof m=="number"?k(m):m,animation:R?"":"none","--n-bezier":s,"--n-color-start":w,"--n-color-end":B}})}},render(){const{repeat:t,style:r,mergedClsPrefix:e,$attrs:a}=this,n=F("div",H({class:`${e}-skeleton`,style:r},a));return t>1?(_(),z(A,{key:1},[L(()=>T(t,null).map(o=>[n,`
`]))],64)):n}});const Q=["aria-valuenow","aria-valuetext"],U={class:"v2-progress-track","aria-hidden":"true"},X={class:"v2-progress-value","aria-hidden":"true"},ee=S({__name:"MotionProgress",props:{value:{},max:{default:1}},setup(t){const r=t,e=g(()=>{const a=Number(r.max),n=Number(r.value);return r.value===void 0||r.value===null||r.value===""||!Number.isFinite(n)||!Number.isFinite(a)||a<=0?null:n>=a?100:Math.min(99,Math.round(Math.max(0,n/a)*100))});return(a,n)=>(_(),z("span",{class:$(["v2-motion-progress",{"is-complete":e.value===100,"is-indeterminate":e.value===null}]),role:"progressbar","aria-label":"处理进度","aria-valuemin":0,"aria-valuemax":100,"aria-valuenow":e.value??void 0,"aria-valuetext":e.value===null?"进度待返回":e.value+"%"},[h("span",U,[h("span",{style:G({width:e.value===null?"30%":e.value+"%"})},null,4)]),h("output",X,K(e.value===null?"—":e.value+"%"),1)],10,Q))}});export{Z as S,ee as _};
