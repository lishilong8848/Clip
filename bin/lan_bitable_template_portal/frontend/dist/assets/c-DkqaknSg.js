import{ai as H,a0 as x,a3 as g,a2 as i,$ as D,au as G,a4 as J,bN as U,ba as w,b7 as v,bC as M,bK as V,bO as Q,ac as X,a5 as I,b8 as Y,F as Z,bD as ee,br as F,bt as ae,b9 as re,ab as te,bH as oe,bx as le,C as ie,d as se,n as ne}from"./c-Ce0iw3U9.js";import{g as de}from"./c-DzeBrnt6.js";import{af as k,aI as h,a7 as z,az as ce,aP as pe,a2 as P,aL as me,a5 as _,a4 as A,bf as fe,ba as ue,a_ as W,an as xe}from"./c-DZE3fHzy.js";import{o as B}from"./c-ClBDez9H.js";function he(e){const{fontWeight:s,textColor1:o,textColor2:r,textColorDisabled:d,dividerColor:a,fontSize:n}=e;return{titleFontSize:n,titleFontWeight:s,dividerColor:a,titleTextColor:o,titleTextColorDisabled:d,fontSize:n,textColor:r,arrowColor:r,arrowColorDisabled:d,itemMargin:"16px 0 0 0",titlePadding:"16px 0 0 0"}}const ge={common:H,self:he};var ve=x("collapse","width: 100%;",[x("collapse-item",`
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
 `)])]),x("collapse-item","margin-left: 32px;"),D("&:first-child","margin-top: 0;"),D("&:first-child >",[i("header","padding-top: 0;")]),g("left-arrow-placement",[i("header",[x("collapse-item-arrow","margin-right: 4px;")])]),g("right-arrow-placement",[i("header",[x("collapse-item-arrow","margin-left: 4px;")])]),i("content-wrapper",[i("content-inner","padding-top: 16px;"),G({duration:"0.15s"})]),g("active",[i("header",[g("active",[x("collapse-item-arrow","transform: rotate(90deg);")])])]),D("&:not(:first-child)","border-top: 1px solid var(--n-divider-color);"),J("disabled",[g("trigger-area-main",[i("header",[i("header-main","cursor: pointer;"),x("collapse-item-arrow","cursor: default;")])]),g("trigger-area-arrow",[i("header",[x("collapse-item-arrow","cursor: pointer;")])]),g("trigger-area-extra",[i("header",[i("header-extra","cursor: pointer;")])])]),i("header",`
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
 `)])])]);const Ce={...U.props,defaultExpandedNames:{type:[Array,String],default:null},expandedNames:[Array,String],arrowPlacement:{type:String,default:"left"},accordion:Boolean,displayDirective:{type:String,default:"if"},triggerAreas:{type:Array,default:()=>["main","extra","arrow"]},onItemHeaderClick:[Function,Array],"onUpdate:expandedNames":[Function,Array],onUpdateExpandedNames:[Function,Array],onExpandedNamesChange:{type:[Function,Array],validator:()=>!0,default:void 0}},j=X("n-collapse");var Ee=k({name:"Collapse",props:Ce,slots:Object,setup(e,{slots:s}){const{mergedClsPrefixRef:o,inlineThemeDisabled:r,mergedRtlRef:d}=M(e),a=pe(e.defaultExpandedNames),n=P(()=>e.expandedNames),p=de(n,a),C=U("Collapse","-collapse",ve,ge,e,o);function m(f){const{"onUpdate:expandedNames":l,onUpdateExpandedNames:u,onExpandedNamesChange:N}=e;u&&I(u,f),l&&I(l,f),N&&I(N,f),a.value=f}function t(f){const{onItemHeaderClick:l}=e;l&&I(l,f)}function c(f,l,u){const{accordion:N}=e,{value:S}=p;if(N)f?(m([l]),t({name:l,expanded:!0,event:u})):(m([]),t({name:l,expanded:!1,event:u}));else if(!Array.isArray(S))m([l]),t({name:l,expanded:!0,event:u});else{const b=S.slice(),E=b.findIndex($=>l===$);~E?(b.splice(E,1),m(b),t({name:l,expanded:!1,event:u})):(b.push(l),m(b),t({name:l,expanded:!0,event:u}))}}me(j,{props:e,mergedClsPrefixRef:o,expandedNamesRef:p,slots:s,toggleItem:c});const R=V("Collapse",d,o),T=P(()=>{const{common:{cubicBezierEaseInOut:f},self:{titleFontWeight:l,dividerColor:u,titlePadding:N,titleTextColor:S,titleTextColorDisabled:b,textColor:E,arrowColor:$,fontSize:K,titleFontSize:L,arrowColorDisabled:O,itemMargin:q}}=C.value;return{"--n-font-size":K,"--n-bezier":f,"--n-text-color":E,"--n-divider-color":u,"--n-title-padding":N,"--n-title-font-size":L,"--n-title-text-color":S,"--n-title-text-color-disabled":b,"--n-title-font-weight":l,"--n-arrow-color":$,"--n-arrow-color-disabled":O,"--n-item-margin":q}}),y=r?Q("collapse",void 0,T,e):void 0;return{rtlEnabled:R,mergedTheme:C,mergedClsPrefix:o,cssVars:r?void 0:T,themeClass:y==null?void 0:y.themeClass,onRender:y==null?void 0:y.onRender}},render(){var e;return(e=this.onRender)==null||e.call(this),h(),z("div",{class:v([`${this.mergedClsPrefix}-collapse`,this.rtlEnabled&&`${this.mergedClsPrefix}-collapse--rtl`,this.themeClass]),style:ce(this.cssVars)},[w(()=>{var s,o;return(o=(s=this.$slots).default)==null?void 0:o.call(s)})],6)}}),be=k({name:"CollapseItemContent",props:{displayDirective:{type:String,required:!0},show:Boolean,clsPrefix:{type:String,required:!0}},setup(e){return{onceTrue:ee(W(e,"show"))}},render(){return h(),_(Z,null,{_:1,default:Y(()=>{const{show:e,displayDirective:s,onceTrue:o,clsPrefix:r}=this,d=s==="show"&&o,a=(h(),z("div",{class:v(`${r}-collapse-item__content-wrapper`)},[A("div",{class:v(`${r}-collapse-item__content-inner`)},[w(()=>{var n,p;return(p=(n=this.$slots).default)==null?void 0:p.call(n)})],2)],2));return d?fe(a,[[ue,e]]):e?a:null})})}});const we=["onClick"],ye=["onClick"],Ne={title:String,name:[String,Number],disabled:Boolean,displayDirective:String};var Ie=k({name:"CollapseItem",props:Ne,setup(e){const{mergedRtlRef:s}=M(e),o=te(),r=oe(()=>e.name??o),d=xe(j);d||le("collapse-item","`n-collapse-item` must be placed inside `n-collapse`.");const{expandedNamesRef:a,props:n,mergedClsPrefixRef:p,slots:C}=d,m=P(()=>{const{value:t}=a;if(Array.isArray(t)){const{value:c}=r;return!~t.findIndex(R=>R===c)}else if(t){const{value:c}=r;return c!==t}return!0});return{rtlEnabled:V("Collapse",s,p),collapseSlots:C,randomName:o,mergedClsPrefix:p,collapsed:m,triggerAreas:W(n,"triggerAreas"),mergedDisplayDirective:P(()=>{const{displayDirective:t}=e;return t||n.displayDirective}),arrowPlacement:P(()=>n.arrowPlacement),handleClick(t){let c="main";B(t,"arrow")&&(c="arrow"),B(t,"extra")&&(c="extra"),n.triggerAreas.includes(c)&&d&&!e.disabled&&d.toggleItem(m.value,r.value,t)}}},render(){const{collapseSlots:e,$slots:s,arrowPlacement:o,collapsed:r,mergedDisplayDirective:d,mergedClsPrefix:a,disabled:n,triggerAreas:p}=this,C=F(s.header,{collapsed:r},()=>[this.title]),m=s["header-extra"]||e["header-extra"],t=s.arrow||e.arrow;return h(),z("div",{class:v([`${a}-collapse-item`,`${a}-collapse-item--${o}-arrow-placement`,n&&`${a}-collapse-item--disabled`,!r&&`${a}-collapse-item--active`,p.map(c=>`${a}-collapse-item--trigger-area-${c}`)])},[A("div",{class:v([`${a}-collapse-item__header`,!r&&`${a}-collapse-item__header--active`])},[A("div",{class:v(`${a}-collapse-item__header-main`),onClick:this.handleClick},[w(()=>o==="right"&&C),(h(),z("div",{class:v(`${a}-collapse-item-arrow`),key:this.rtlEnabled?0:1,"data-arrow":!0},[w(()=>F(t,{collapsed:r},()=>[(h(),_(ne,{clsPrefix:a},{default:()=>this.rtlEnabled?(h(),_(ie,{key:1})):(h(),_(se,{key:2}))},1032,["clsPrefix"]))]))],2)),w(()=>o==="left"&&C)],10,ye),w(()=>ae(m,{collapsed:r},c=>(h(),z("div",{class:v(`${a}-collapse-item__header-extra`),onClick:this.handleClick,"data-extra":!0},[w(()=>c)],10,we))))],2),(h(),_(be,{clsPrefix:a,displayDirective:d,show:!r},re(s),1032,["clsPrefix","displayDirective","show"]))],2)}});export{Ie as C,Ee as a};
