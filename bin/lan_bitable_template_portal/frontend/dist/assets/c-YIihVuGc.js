import{aa as L,J as x,Q as g,P as i,H as A,al as O,T as Q,bz as U,b1 as b,a_ as v,bo as j,bw as M,bA as Y,a4 as G,Y as R,a$ as X,F as Z,bp as ee,bd as F,bf as ae,b0 as re,a3 as te,bt as oe,bj as le,C as ie,c as se,j as ne}from"./c-CbM52U-C.js";import{l as de}from"./c-zpvdxPbB.js";import{ae as k,aJ as h,a6 as z,aA as ce,aU as pe,a1 as P,aQ as me,a4 as _,a3 as D,bl as fe,bg as ue,b3 as V,am as xe}from"./c-04kk4zDv.js";import{o as B}from"./c-B3zkSjz7.js";function he(e){const{fontWeight:s,textColor1:o,textColor2:r,textColorDisabled:d,dividerColor:a,fontSize:n}=e;return{titleFontSize:n,titleFontWeight:s,dividerColor:a,titleTextColor:o,titleTextColorDisabled:d,fontSize:n,textColor:r,arrowColor:r,arrowColorDisabled:d,itemMargin:"16px 0 0 0",titlePadding:"16px 0 0 0"}}const ge={common:L,self:he};var ve=x("collapse","width: 100%;",[x("collapse-item",`
 font-size: var(--n-font-size);
 color: var(--n-text-color);
 transition:
 color .3s var(--n-bezier),
 border-color .3s var(--n-bezier);
 margin: var(--n-item-margin);
 `,[g("disabled",[i("header","cursor: not-allowed;",[i("header-main",`
 color: var(--n-title-text-color-disabled);
 `),x("collapse-item-arrow",`
 color: var(--n-arrow-color-disabled);
 `)])]),x("collapse-item","margin-left: 32px;"),A("&:first-child","margin-top: 0;"),A("&:first-child >",[i("header","padding-top: 0;")]),g("left-arrow-placement",[i("header",[x("collapse-item-arrow","margin-right: 4px;")])]),g("right-arrow-placement",[i("header",[x("collapse-item-arrow","margin-left: 4px;")])]),i("content-wrapper",[i("content-inner","padding-top: 16px;"),O({duration:"0.15s"})]),g("active",[i("header",[g("active",[x("collapse-item-arrow","transform: rotate(90deg);")])])]),A("&:not(:first-child)","border-top: 1px solid var(--n-divider-color);"),Q("disabled",[g("trigger-area-main",[i("header",[i("header-main","cursor: pointer;"),x("collapse-item-arrow","cursor: default;")])]),g("trigger-area-arrow",[i("header",[x("collapse-item-arrow","cursor: pointer;")])]),g("trigger-area-extra",[i("header",[i("header-extra","cursor: pointer;")])])]),i("header",`
 font-size: var(--n-title-font-size);
 display: flex;
 flex-wrap: nowrap;
 align-items: center;
 transition: color .3s var(--n-bezier);
 position: relative;
 padding: var(--n-title-padding);
 color: var(--n-title-text-color);
 `,[i("header-main",`
 display: flex;
 flex-wrap: nowrap;
 align-items: center;
 font-weight: var(--n-title-font-weight);
 transition: color .3s var(--n-bezier);
 flex: 1;
 color: var(--n-title-text-color);
 `),i("header-extra",`
 display: flex;
 align-items: center;
 transition: color .3s var(--n-bezier);
 color: var(--n-text-color);
 `),x("collapse-item-arrow",`
 display: flex;
 transition:
 transform .15s var(--n-bezier),
 color .3s var(--n-bezier);
 font-size: 18px;
 color: var(--n-arrow-color);
 `)])])]);const Ce={...U.props,defaultExpandedNames:{type:[Array,String],default:null},expandedNames:[Array,String],arrowPlacement:{type:String,default:"left"},accordion:Boolean,displayDirective:{type:String,default:"if"},triggerAreas:{type:Array,default:()=>["main","extra","arrow"]},onItemHeaderClick:[Function,Array],"onUpdate:expandedNames":[Function,Array],onUpdateExpandedNames:[Function,Array],onExpandedNamesChange:{type:[Function,Array],validator:()=>!0,default:void 0}},W=G("n-collapse");var Ee=k({name:"Collapse",props:Ce,slots:Object,setup(e,{slots:s}){const{mergedClsPrefixRef:o,inlineThemeDisabled:r,mergedRtlRef:d}=j(e),a=pe(e.defaultExpandedNames),n=P(()=>e.expandedNames),p=de(n,a),C=U("Collapse","-collapse",ve,ge,e,o);function m(f){const{"onUpdate:expandedNames":l,onUpdateExpandedNames:u,onExpandedNamesChange:N}=e;u&&R(u,f),l&&R(l,f),N&&R(N,f),a.value=f}function t(f){const{onItemHeaderClick:l}=e;l&&R(l,f)}function c(f,l,u){const{accordion:N}=e,{value:S}=p;if(N)f?(m([l]),t({name:l,expanded:!0,event:u})):(m([]),t({name:l,expanded:!1,event:u}));else if(!Array.isArray(S))m([l]),t({name:l,expanded:!0,event:u});else{const w=S.slice(),E=w.findIndex($=>l===$);~E?(w.splice(E,1),m(w),t({name:l,expanded:!1,event:u})):(w.push(l),m(w),t({name:l,expanded:!0,event:u}))}}me(W,{props:e,mergedClsPrefixRef:o,expandedNamesRef:p,slots:s,toggleItem:c});const I=M("Collapse",d,o),T=P(()=>{const{common:{cubicBezierEaseInOut:f},self:{titleFontWeight:l,dividerColor:u,titlePadding:N,titleTextColor:S,titleTextColorDisabled:w,textColor:E,arrowColor:$,fontSize:q,titleFontSize:H,arrowColorDisabled:J,itemMargin:K}}=C.value;return{"--n-font-size":q,"--n-bezier":f,"--n-text-color":E,"--n-divider-color":u,"--n-title-padding":N,"--n-title-font-size":H,"--n-title-text-color":S,"--n-title-text-color-disabled":w,"--n-title-font-weight":l,"--n-arrow-color":$,"--n-arrow-color-disabled":J,"--n-item-margin":K}}),y=r?Y("collapse",void 0,T,e):void 0;return{rtlEnabled:I,mergedTheme:C,mergedClsPrefix:o,cssVars:r?void 0:T,themeClass:y==null?void 0:y.themeClass,onRender:y==null?void 0:y.onRender}},render(){var e;return(e=this.onRender)==null||e.call(this),h(),z("div",{class:v([`${this.mergedClsPrefix}-collapse`,this.rtlEnabled&&`${this.mergedClsPrefix}-collapse--rtl`,this.themeClass]),style:ce(this.cssVars)},[b(()=>{var s,o;return(o=(s=this.$slots).default)==null?void 0:o.call(s)})],6)}}),we=k({name:"CollapseItemContent",props:{displayDirective:{type:String,required:!0},show:Boolean,clsPrefix:{type:String,required:!0}},setup(e){return{onceTrue:ee(V(e,"show"))}},render(){return h(),_(Z,null,{_:1,default:X(()=>{const{show:e,displayDirective:s,onceTrue:o,clsPrefix:r}=this,d=s==="show"&&o,a=(h(),z("div",{class:v(`${r}-collapse-item__content-wrapper`)},[D("div",{class:v(`${r}-collapse-item__content-inner`)},[b(()=>{var n,p;return(p=(n=this.$slots).default)==null?void 0:p.call(n)})],2)],2));return d?fe(a,[[ue,e]]):e?a:null})})}});const be=["onClick"],ye=["onClick"],Ne={title:String,name:[String,Number],disabled:Boolean,displayDirective:String};var Re=k({name:"CollapseItem",props:Ne,setup(e){const{mergedRtlRef:s}=j(e),o=te(),r=oe(()=>e.name??o),d=xe(W);d||le("collapse-item","`n-collapse-item` must be placed inside `n-collapse`.");const{expandedNamesRef:a,props:n,mergedClsPrefixRef:p,slots:C}=d,m=P(()=>{const{value:t}=a;if(Array.isArray(t)){const{value:c}=r;return!~t.findIndex(I=>I===c)}else if(t){const{value:c}=r;return c!==t}return!0});return{rtlEnabled:M("Collapse",s,p),collapseSlots:C,randomName:o,mergedClsPrefix:p,collapsed:m,triggerAreas:V(n,"triggerAreas"),mergedDisplayDirective:P(()=>{const{displayDirective:t}=e;return t||n.displayDirective}),arrowPlacement:P(()=>n.arrowPlacement),handleClick(t){let c="main";B(t,"arrow")&&(c="arrow"),B(t,"extra")&&(c="extra"),n.triggerAreas.includes(c)&&d&&!e.disabled&&d.toggleItem(m.value,r.value,t)}}},render(){const{collapseSlots:e,$slots:s,arrowPlacement:o,collapsed:r,mergedDisplayDirective:d,mergedClsPrefix:a,disabled:n,triggerAreas:p}=this,C=F(s.header,{collapsed:r},()=>[this.title]),m=s["header-extra"]||e["header-extra"],t=s.arrow||e.arrow;return h(),z("div",{class:v([`${a}-collapse-item`,`${a}-collapse-item--${o}-arrow-placement`,n&&`${a}-collapse-item--disabled`,!r&&`${a}-collapse-item--active`,p.map(c=>`${a}-collapse-item--trigger-area-${c}`)])},[D("div",{class:v([`${a}-collapse-item__header`,!r&&`${a}-collapse-item__header--active`])},[D("div",{class:v(`${a}-collapse-item__header-main`),onClick:this.handleClick},[b(()=>o==="right"&&C),(h(),z("div",{class:v(`${a}-collapse-item-arrow`),key:this.rtlEnabled?0:1,"data-arrow":!0},[b(()=>F(t,{collapsed:r},()=>[(h(),_(ne,{clsPrefix:a},{default:()=>this.rtlEnabled?(h(),_(ie,{key:1})):(h(),_(se,{key:2}))},1032,["clsPrefix"]))]))],2)),b(()=>o==="left"&&C)],10,ye),b(()=>ae(m,{collapsed:r},c=>(h(),z("div",{class:v(`${a}-collapse-item__header-extra`),onClick:this.handleClick,"data-extra":!0},[b(()=>c)],10,be))))],2),(h(),_(we,{clsPrefix:a,displayDirective:d,show:!r},re(s),1032,["clsPrefix","displayDirective","show"]))],2)}});export{Re as C,Ee as a};
