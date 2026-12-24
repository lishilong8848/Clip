import{aF as P,aa as R,H as b,J as E,bz as v,b1 as H,b9 as N,bo as V,a5 as _,b7 as p}from"./c-VO3NT7uU.js";import{ae as A,aj as F,av as J,aJ as L,a6 as T,p as $,a1 as k}from"./c-04kk4zDv.js";let S=!1;function j(){if(P&&window.CSS&&!S&&(S=!0,"registerProperty"in(window==null?void 0:window.CSS)))try{CSS.registerProperty({name:"--n-color-start",syntax:"<color>",inherits:!1,initialValue:"#0000"}),CSS.registerProperty({name:"--n-color-end",syntax:"<color>",inherits:!1,initialValue:"#0000"})}catch{}}function I(e){const{heightSmall:t,heightMedium:r,heightLarge:a,borderRadius:o}=e;return{color:"#eee",colorEnd:"#ddd",borderRadius:o,heightSmall:t,heightMedium:r,heightLarge:a}}const K={common:R,self:I};var M=b([E("skeleton",`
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
 `)]);const O={...v.props,text:Boolean,round:Boolean,circle:Boolean,height:[String,Number],width:[String,Number],size:String,repeat:{type:Number,default:1},animated:{type:Boolean,default:!0},sharp:{type:Boolean,default:!0}};var D=A({name:"Skeleton",inheritAttrs:!1,props:O,setup(e){j();const{mergedClsPrefixRef:t,mergedComponentPropsRef:r}=V(e),a=k(()=>{var n,i;return e.size||((i=(n=r==null?void 0:r.value)==null?void 0:n.Skeleton)==null?void 0:i.size)}),o=v("Skeleton","-skeleton",M,K,e,t);return{mergedClsPrefix:t,style:k(()=>{const n=o.value,{common:{cubicBezierEaseInOut:i}}=n,h=n.self,{color:y,colorEnd:z,borderRadius:x}=h;let s;const{circle:l,sharp:B,round:w,width:c,height:d,text:g,animated:C}=e,f=a.value;f!==void 0&&(s=h[_("height",f)]);const u=l?c??d??s:c,m=(l?c??d:d)??s;return{display:g?"inline-block":"",verticalAlign:g?"-0.125em":"",borderRadius:l?"50%":w?"4096px":B?"":x,width:typeof u=="number"?p(u):u,height:typeof m=="number"?p(m):m,animation:C?"":"none","--n-bezier":i,"--n-color-start":y,"--n-color-end":z}})}},render(){const{repeat:e,style:t,mergedClsPrefix:r,$attrs:a}=this,o=F("div",J({class:`${r}-skeleton`,style:t},a));return e>1?(L(),T($,{key:1},[H(()=>N(e,null).map(n=>[o,`
`]))],64)):o}});export{D as S};
