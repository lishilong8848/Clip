import{ci as w,bI as g,bK as r,da as I,bM as b,cC as B,d6 as T,hE as x,ff as u,cd as m,eL as f,eC as o,ca as k,eK as h,cb as R,ao as V,cq as N,b3 as P,hd as $,hF as E,hU as L,c5 as v,fE as W,ch as _,hc as K,fQ as O,gJ as j}from"./part-v2-BqT4wi2k.js";/**
 * @license lucide-vue-next v0.468.0 - ISC
 *
 * This source code is licensed under the ISC license.
 * See the LICENSE file in the root directory of this source tree.
 */const J=w("ImageIcon",[["rect",{width:"18",height:"18",x:"3",y:"3",rx:"2",ry:"2",key:"1m3agn"}],["circle",{cx:"9",cy:"9",r:"2",key:"af1f0g"}],["path",{d:"m21 15-3.086-3.086a2 2 0 0 0-2.828 0L6 21",key:"1xmnt7"}]]);var D=g([g("@keyframes spin-rotate",`
 from {
 transform: rotate(0);
 }
 to {
 transform: rotate(360deg);
 }
 `),r("spin-container",`
 position: relative;
 `,[r("spin-body",`
 position: absolute;
 top: 50%;
 left: 50%;
 transform: translateX(-50%) translateY(-50%);
 `,[I()])]),r("spin-body",`
 display: inline-flex;
 align-items: center;
 justify-content: center;
 flex-direction: column;
 `),r("spin",`
 display: inline-flex;
 height: var(--n-size);
 width: var(--n-size);
 font-size: var(--n-size);
 color: var(--n-color);
 `,[b("rotate",`
 animation: spin-rotate 2s linear infinite;
 `)]),r("spin-description",`
 display: inline-block;
 font-size: var(--n-font-size);
 color: var(--n-text-color);
 transition: color .3s var(--n-bezier);
 margin-top: 8px;
 `),r("spin-content",`
 opacity: 1;
 transition: opacity .3s var(--n-bezier);
 pointer-events: all;
 `,[b("spinning",`
 user-select: none;
 -webkit-user-select: none;
 pointer-events: none;
 opacity: var(--n-opacity-spinning);
 `)])]);const M={small:20,medium:18,large:16},q={...x.props,contentClass:String,contentStyle:[Object,String],description:String,size:{type:[String,Number],default:"medium"},show:{type:Boolean,default:!0},rotate:{type:Boolean,default:!0},spinning:{type:Boolean,validator:()=>!0,default:void 0},delay:Number,...T,strokeWidth:Number};var Q=B({name:"Spin",props:q,slots:Object,setup(e){const{mergedClsPrefixRef:t,inlineThemeDisabled:c}=$(e),y=x("Spin","-spin",D,j,e,t),l=v(()=>{const{size:s}=e,{common:{cubicBezierEaseInOut:a},self:p}=y.value,{opacitySpinning:z,color:S,textColor:C}=p;return{"--n-bezier":a,"--n-opacity-spinning":z,"--n-size":typeof s=="number"?W(s):p[_("size",s)],"--n-color":S,"--n-text-color":C}}),n=c?E("spin",v(()=>{const{size:s}=e;return typeof s=="number"?String(s):s[0]}),l,e):void 0,d=K(e,["spinning","show"]),i=O(!1);return L(s=>{let a;if(d.value){const{delay:p}=e;if(p){a=window.setTimeout(()=>{i.value=!0},p),s(()=>{clearTimeout(a)});return}}i.value=d.value}),{mergedClsPrefix:t,active:i,mergedStrokeWidth:v(()=>{const{strokeWidth:s}=e;if(s!==void 0)return s;const{size:a}=e;return M[typeof a=="number"?"medium":a]}),cssVars:c?void 0:l,themeClass:n==null?void 0:n.themeClass,onRender:n==null?void 0:n.onRender}},render(){var d;const{$slots:e,mergedClsPrefix:t,description:c}=this,y=e.icon&&this.rotate,l=(c||e.description)&&(u(),m("div",{class:o(`${t}-spin-description`)},[f(()=>{var i;return c||((i=e.description)==null?void 0:i.call(e))})],2)),n=e.icon?(u(),m("div",{key:1,class:o([`${t}-spin-body`,this.themeClass])},[k("div",{class:o([`${t}-spin`,y&&`${t}-spin--rotate`]),style:h(e.default?"":this.cssVars)},[f(()=>e.icon())],6),f(()=>l)],2)):(u(),m("div",{key:2,class:o([`${t}-spin-body`,this.themeClass])},[(u(),R(V,{clsPrefix:t,style:h(e.default?"":this.cssVars),stroke:this.stroke,"stroke-width":this.mergedStrokeWidth,radius:this.radius,scale:this.scale,class:o(`${t}-spin`)},null,8,["clsPrefix","style","stroke","stroke-width","radius","scale","class"])),f(()=>l)],2));return(d=this.onRender)==null||d.call(this),e.default?(u(),m("div",{key:3,class:o([`${t}-spin-container`,this.themeClass]),style:h(this.cssVars)},[k("div",{class:o([`${t}-spin-content`,this.active&&`${t}-spin-content--spinning`,this.contentClass]),style:h(this.contentStyle)},[f(()=>{var i;return(i=e.default)==null?void 0:i.call(e)})],6),N(P,{name:"fade-in-transition"},{default:()=>this.active?n:null},1024)],6)):n}});export{J as I,Q as S};
