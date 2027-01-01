import{aK as P,ag as R,Y as b,Z as E,bF as y,b6 as N,bf as V,bu as _,ab as F,bd as p}from"./c-DJcTzlFB.js";import{ao as H,at as T,aF as A,aT as K,ag as L,p as $,ab as k}from"./c-imx2HkcM.js";let S=!1;function I(){if(P&&window.CSS&&!S&&(S=!0,"registerProperty"in(window==null?void 0:window.CSS)))try{CSS.registerProperty({name:"--n-color-start",syntax:"<color>",inherits:!1,initialValue:"#0000"}),CSS.registerProperty({name:"--n-color-end",syntax:"<color>",inherits:!1,initialValue:"#0000"})}catch{}}function M(e){const{heightSmall:t,heightMedium:r,heightLarge:a,borderRadius:o}=e;return{color:"#eee",colorEnd:"#ddd",borderRadius:o,heightSmall:t,heightMedium:r,heightLarge:a}}const O={common:R,self:M};var W=b([E("skeleton",`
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
 `)]);const Y={...y.props,text:Boolean,round:Boolean,circle:Boolean,height:[String,Number],width:[String,Number],size:String,repeat:{type:Number,default:1},animated:{type:Boolean,default:!0},sharp:{type:Boolean,default:!0}};var q=H({name:"Skeleton",inheritAttrs:!1,props:Y,setup(e){I();const{mergedClsPrefixRef:t,mergedComponentPropsRef:r}=_(e),a=k(()=>{var n,i;return e.size||((i=(n=r==null?void 0:r.value)==null?void 0:n.Skeleton)==null?void 0:i.size)}),o=y("Skeleton","-skeleton",W,O,e,t);return{mergedClsPrefix:t,style:k(()=>{const n=o.value,{common:{cubicBezierEaseInOut:i}}=n,g=n.self,{color:v,colorEnd:z,borderRadius:x}=g;let s;const{circle:l,sharp:B,round:w,width:c,height:d,text:h,animated:C}=e,f=a.value;f!==void 0&&(s=g[F("height",f)]);const u=l?c??d??s:c,m=(l?c??d:d)??s;return{display:h?"inline-block":"",verticalAlign:h?"-0.125em":"",borderRadius:l?"50%":w?"4096px":B?"":x,width:typeof u=="number"?p(u):u,height:typeof m=="number"?p(m):m,animation:C?"":"none","--n-bezier":i,"--n-color-start":v,"--n-color-end":z}})}},render(){const{repeat:e,style:t,mergedClsPrefix:r,$attrs:a}=this,o=T("div",A({class:`${r}-skeleton`,style:t},a));return e>1?(K(),L($,{key:1},[N(()=>V(e,null).map(n=>[o,`
`]))],64)):o}});export{q as S};
