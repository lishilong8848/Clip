import{dP as R,cG as E,bL as b,bN as V,cE as S,hN as x,dy as F,ef as H,fm as _,cf as z,eQ as L,a5 as j,hm as A,c7 as g,cj as G,fM as k,gj as T,eG as $,cc as h,eP as D,g_ as I}from"./part-v2-lfprGu6t.js";let y=!1;function K(){if(R&&window.CSS&&!y&&(y=!0,"registerProperty"in(window==null?void 0:window.CSS)))try{CSS.registerProperty({name:"--n-color-start",syntax:"<color>",inherits:!1,initialValue:"#0000"}),CSS.registerProperty({name:"--n-color-end",syntax:"<color>",inherits:!1,initialValue:"#0000"})}catch{}}function O(t){const{heightSmall:r,heightMedium:e,heightLarge:a,borderRadius:n}=t;return{color:"#eee",colorEnd:"#ddd",borderRadius:n,heightSmall:r,heightMedium:e,heightLarge:a}}const Q={common:E,self:O};var W=b([V("skeleton",`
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
 `)]);const q={...x.props,text:Boolean,round:Boolean,circle:Boolean,height:[String,Number],width:[String,Number],size:String,repeat:{type:Number,default:1},animated:{type:Boolean,default:!0},sharp:{type:Boolean,default:!0}};var Z=S({name:"Skeleton",inheritAttrs:!1,props:q,setup(t){K();const{mergedClsPrefixRef:r,mergedComponentPropsRef:e}=A(t),a=g(()=>{var o,s;return t.size||((s=(o=e==null?void 0:e.value)==null?void 0:o.Skeleton)==null?void 0:s.size)}),n=x("Skeleton","-skeleton",W,Q,t,r);return{mergedClsPrefix:r,style:g(()=>{const o=n.value,{common:{cubicBezierEaseInOut:s}}=o,v=o.self,{color:w,colorEnd:B,borderRadius:N}=v;let i;const{circle:l,sharp:P,round:C,width:u,height:c,text:f,animated:M}=t,p=a.value;p!==void 0&&(i=v[G("height",p)]);const d=l?u??c??i:u,m=(l?u??c:c)??i;return{display:f?"inline-block":"",verticalAlign:f?"-0.125em":"",borderRadius:l?"50%":C?"4096px":P?"":N,width:typeof d=="number"?k(d):d,height:typeof m=="number"?k(m):m,animation:M?"":"none","--n-bezier":s,"--n-color-start":w,"--n-color-end":B}})}},render(){const{repeat:t,style:r,mergedClsPrefix:e,$attrs:a}=this,n=F("div",H({class:`${e}-skeleton`,style:r},a));return t>1?(_(),z(j,{key:1},[L(()=>T(t,null).map(o=>[n,`
`]))],64)):n}});const J=["aria-valuenow","aria-valuetext"],U={class:"v2-progress-track","aria-hidden":"true"},X={class:"v2-progress-value","aria-hidden":"true"},ee=S({__name:"MotionProgress",props:{value:{},max:{default:1}},setup(t){const r=t,e=g(()=>{const a=Number(r.max),n=Number(r.value);return r.value===void 0||r.value===null||r.value===""||!Number.isFinite(n)||!Number.isFinite(a)||a<=0?null:n>=a?100:Math.min(99,Math.round(Math.max(0,n/a)*100))});return(a,n)=>(_(),z("span",{class:$(["v2-motion-progress",{"is-complete":e.value===100,"is-indeterminate":e.value===null}]),role:"progressbar","aria-label":"处理进度","aria-valuemin":0,"aria-valuemax":100,"aria-valuenow":e.value??void 0,"aria-valuetext":e.value===null?"进度待返回":e.value+"%"},[h("span",U,[h("span",{style:D({width:e.value===null?"30%":e.value+"%"})},null,4)]),h("output",X,I(e.value===null?"—":e.value+"%"),1)],10,J))}});export{Z as S,ee as _};
