import{ag as G,Z as x,a1 as h,a0 as i,Y as D,ar as H,a2 as Y,bF as U,b6 as w,b3 as v,bu as M,bC as V,bG as Z,aa as J,a3 as R,b4 as Q,F as X,bv as ee,bj as F,bl as ae,b5 as re,a9 as te,bz as oe,bp as le,C as ie,d as se,o as ne}from"./c-Cw66fn1O.js";import{g as de}from"./c--ZqjoX7A.js";import{ao as k,aT as g,ag as z,aK as ce,b2 as pe,ab as S,a_ as me,ae as _,ad as A,bv as fe,bq as ue,bd as W,aw as xe}from"./c-imx2HkcM.js";import{o as B}from"./c-LF15xBwo.js";function ge(e){const{fontWeight:s,textColor1:o,textColor2:r,textColorDisabled:d,dividerColor:a,fontSize:n}=e;return{titleFontSize:n,titleFontWeight:s,dividerColor:a,titleTextColor:o,titleTextColorDisabled:d,fontSize:n,textColor:r,arrowColor:r,arrowColorDisabled:d,itemMargin:"16px 0 0 0",titlePadding:"16px 0 0 0"}}const he={common:G,self:ge};var ve=x("collapse","width: 100%;",[x("collapse-item",`
 font-size: var(--n-font-size);
 color: var(--n-text-color);
 transition:
 color .3s var(--n-bezier),
 border-color .3s var(--n-bezier);
 margin: var(--n-item-margin);
 `,[h("disabled",[i("header","cursor: not-allowed;",[i("header-main",`
 color: var(--n-title-text-color-disabled);
 `),x("collapse-item-arrow",`
 color: var(--n-arrow-color-disabled);
 `)])]),x("collapse-item","margin-left: 32px;"),D("&:first-child","margin-top: 0;"),D("&:first-child >",[i("header","padding-top: 0;")]),h("left-arrow-placement",[i("header",[x("collapse-item-arrow","margin-right: 4px;")])]),h("right-arrow-placement",[i("header",[x("collapse-item-arrow","margin-left: 4px;")])]),i("content-wrapper",[i("content-inner","padding-top: 16px;"),H({duration:"0.15s"})]),h("active",[i("header",[h("active",[x("collapse-item-arrow","transform: rotate(90deg);")])])]),D("&:not(:first-child)","border-top: 1px solid var(--n-divider-color);"),Y("disabled",[h("trigger-area-main",[i("header",[i("header-main","cursor: pointer;"),x("collapse-item-arrow","cursor: default;")])]),h("trigger-area-arrow",[i("header",[x("collapse-item-arrow","cursor: pointer;")])]),h("trigger-area-extra",[i("header",[i("header-extra","cursor: pointer;")])])]),i("header",`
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
 `)])])]);const Ce={...U.props,defaultExpandedNames:{type:[Array,String],default:null},expandedNames:[Array,String],arrowPlacement:{type:String,default:"left"},accordion:Boolean,displayDirective:{type:String,default:"if"},triggerAreas:{type:Array,default:()=>["main","extra","arrow"]},onItemHeaderClick:[Function,Array],"onUpdate:expandedNames":[Function,Array],onUpdateExpandedNames:[Function,Array],onExpandedNamesChange:{type:[Function,Array],validator:()=>!0,default:void 0}},j=J("n-collapse");var Pe=k({name:"Collapse",props:Ce,slots:Object,setup(e,{slots:s}){const{mergedClsPrefixRef:o,inlineThemeDisabled:r,mergedRtlRef:d}=M(e),a=pe(e.defaultExpandedNames),n=S(()=>e.expandedNames),p=de(n,a),C=U("Collapse","-collapse",ve,he,e,o);function m(f){const{"onUpdate:expandedNames":l,onUpdateExpandedNames:u,onExpandedNamesChange:N}=e;u&&R(u,f),l&&R(l,f),N&&R(N,f),a.value=f}function t(f){const{onItemHeaderClick:l}=e;l&&R(l,f)}function c(f,l,u){const{accordion:N}=e,{value:E}=p;if(N)f?(m([l]),t({name:l,expanded:!0,event:u})):(m([]),t({name:l,expanded:!1,event:u}));else if(!Array.isArray(E))m([l]),t({name:l,expanded:!0,event:u});else{const b=E.slice(),P=b.findIndex($=>l===$);~P?(b.splice(P,1),m(b),t({name:l,expanded:!1,event:u})):(b.push(l),m(b),t({name:l,expanded:!0,event:u}))}}me(j,{props:e,mergedClsPrefixRef:o,expandedNamesRef:p,slots:s,toggleItem:c});const I=V("Collapse",d,o),T=S(()=>{const{common:{cubicBezierEaseInOut:f},self:{titleFontWeight:l,dividerColor:u,titlePadding:N,titleTextColor:E,titleTextColorDisabled:b,textColor:P,arrowColor:$,fontSize:q,titleFontSize:K,arrowColorDisabled:L,itemMargin:O}}=C.value;return{"--n-font-size":q,"--n-bezier":f,"--n-text-color":P,"--n-divider-color":u,"--n-title-padding":N,"--n-title-font-size":K,"--n-title-text-color":E,"--n-title-text-color-disabled":b,"--n-title-font-weight":l,"--n-arrow-color":$,"--n-arrow-color-disabled":L,"--n-item-margin":O}}),y=r?Z("collapse",void 0,T,e):void 0;return{rtlEnabled:I,mergedTheme:C,mergedClsPrefix:o,cssVars:r?void 0:T,themeClass:y==null?void 0:y.themeClass,onRender:y==null?void 0:y.onRender}},render(){var e;return(e=this.onRender)==null||e.call(this),g(),z("div",{class:v([`${this.mergedClsPrefix}-collapse`,this.rtlEnabled&&`${this.mergedClsPrefix}-collapse--rtl`,this.themeClass]),style:ce(this.cssVars)},[w(()=>{var s,o;return(o=(s=this.$slots).default)==null?void 0:o.call(s)})],6)}}),be=k({name:"CollapseItemContent",props:{displayDirective:{type:String,required:!0},show:Boolean,clsPrefix:{type:String,required:!0}},setup(e){return{onceTrue:ee(W(e,"show"))}},render(){return g(),_(X,null,{_:1,default:Q(()=>{const{show:e,displayDirective:s,onceTrue:o,clsPrefix:r}=this,d=s==="show"&&o,a=(g(),z("div",{class:v(`${r}-collapse-item__content-wrapper`)},[A("div",{class:v(`${r}-collapse-item__content-inner`)},[w(()=>{var n,p;return(p=(n=this.$slots).default)==null?void 0:p.call(n)})],2)],2));return d?fe(a,[[ue,e]]):e?a:null})})}});const we=["onClick"],ye=["onClick"],Ne={title:String,name:[String,Number],disabled:Boolean,displayDirective:String};var Re=k({name:"CollapseItem",props:Ne,setup(e){const{mergedRtlRef:s}=M(e),o=te(),r=oe(()=>e.name??o),d=xe(j);d||le("collapse-item","`n-collapse-item` must be placed inside `n-collapse`.");const{expandedNamesRef:a,props:n,mergedClsPrefixRef:p,slots:C}=d,m=S(()=>{const{value:t}=a;if(Array.isArray(t)){const{value:c}=r;return!~t.findIndex(I=>I===c)}else if(t){const{value:c}=r;return c!==t}return!0});return{rtlEnabled:V("Collapse",s,p),collapseSlots:C,randomName:o,mergedClsPrefix:p,collapsed:m,triggerAreas:W(n,"triggerAreas"),mergedDisplayDirective:S(()=>{const{displayDirective:t}=e;return t||n.displayDirective}),arrowPlacement:S(()=>n.arrowPlacement),handleClick(t){let c="main";B(t,"arrow")&&(c="arrow"),B(t,"extra")&&(c="extra"),n.triggerAreas.includes(c)&&d&&!e.disabled&&d.toggleItem(m.value,r.value,t)}}},render(){const{collapseSlots:e,$slots:s,arrowPlacement:o,collapsed:r,mergedDisplayDirective:d,mergedClsPrefix:a,disabled:n,triggerAreas:p}=this,C=F(s.header,{collapsed:r},()=>[this.title]),m=s["header-extra"]||e["header-extra"],t=s.arrow||e.arrow;return g(),z("div",{class:v([`${a}-collapse-item`,`${a}-collapse-item--${o}-arrow-placement`,n&&`${a}-collapse-item--disabled`,!r&&`${a}-collapse-item--active`,p.map(c=>`${a}-collapse-item--trigger-area-${c}`)])},[A("div",{class:v([`${a}-collapse-item__header`,!r&&`${a}-collapse-item__header--active`])},[A("div",{class:v(`${a}-collapse-item__header-main`),onClick:this.handleClick},[w(()=>o==="right"&&C),(g(),z("div",{class:v(`${a}-collapse-item-arrow`),key:this.rtlEnabled?0:1,"data-arrow":!0},[w(()=>F(t,{collapsed:r},()=>[(g(),_(ne,{clsPrefix:a},{default:()=>this.rtlEnabled?(g(),_(ie,{key:1})):(g(),_(se,{key:2}))},1032,["clsPrefix"]))]))],2)),w(()=>o==="left"&&C)],10,ye),w(()=>ae(m,{collapsed:r},c=>(g(),z("div",{class:v(`${a}-collapse-item__header-extra`),onClick:this.handleClick,"data-extra":!0},[w(()=>c)],10,we))))],2),(g(),_(be,{clsPrefix:a,displayDirective:d,show:!r},re(s),1032,["clsPrefix","displayDirective","show"]))],2)}});export{Re as C,Pe as a};
