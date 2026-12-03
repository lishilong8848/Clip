import{ah as H,Y as h,a0 as g,$ as i,T as D,as as Y,a1 as G,bV as W,bh as w,bc as v,bK as U,bS as V,bW as J,ab as Q,a2 as R,bf as X,F as Z,bL as ee,bw as F,by as ae,bg as re,aa as te,bP as oe,bF as le,C as ie,d as se,n as ne}from"./c-DBueHDW1.js";import{g as de}from"./c-BHNOpdv8.js";import{ai as k,aL as x,aa as _,aC as ce,aW as pe,a5 as z,aS as me,a8 as S,a7 as A,bm as fe,bh as ue,b5 as M,aq as he}from"./c-i1N8Lmnp.js";import{o as B}from"./c-BZ-XvNwp.js";function xe(e){const{fontWeight:s,textColor1:o,textColor2:r,textColorDisabled:d,dividerColor:a,fontSize:n}=e;return{titleFontSize:n,titleFontWeight:s,dividerColor:a,titleTextColor:o,titleTextColorDisabled:d,fontSize:n,textColor:r,arrowColor:r,arrowColorDisabled:d,itemMargin:"16px 0 0 0",titlePadding:"16px 0 0 0"}}const ge={common:H,self:xe};var ve=h("collapse","width: 100%;",[h("collapse-item",`
 font-size: var(--n-font-size);
 color: var(--n-text-color);
 transition:
 color .3s var(--n-bezier),
 border-color .3s var(--n-bezier);
 margin: var(--n-item-margin);
 `,[g("disabled",[i("header","cursor: not-allowed;",[i("header-main",`
 color: var(--n-title-text-color-disabled);
 `),h("collapse-item-arrow",`
 color: var(--n-arrow-color-disabled);
 `)])]),h("collapse-item","margin-left: 32px;"),D("&:first-child","margin-top: 0;"),D("&:first-child >",[i("header","padding-top: 0;")]),g("left-arrow-placement",[i("header",[h("collapse-item-arrow","margin-right: 4px;")])]),g("right-arrow-placement",[i("header",[h("collapse-item-arrow","margin-left: 4px;")])]),i("content-wrapper",[i("content-inner","padding-top: 16px;"),Y({duration:"0.15s"})]),g("active",[i("header",[g("active",[h("collapse-item-arrow","transform: rotate(90deg);")])])]),D("&:not(:first-child)","border-top: 1px solid var(--n-divider-color);"),G("disabled",[g("trigger-area-main",[i("header",[i("header-main","cursor: pointer;"),h("collapse-item-arrow","cursor: default;")])]),g("trigger-area-arrow",[i("header",[h("collapse-item-arrow","cursor: pointer;")])]),g("trigger-area-extra",[i("header",[i("header-extra","cursor: pointer;")])])]),i("header",`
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
 `),h("collapse-item-arrow",`
 display: flex;
 transition:
 transform .15s var(--n-bezier),
 color .3s var(--n-bezier);
 font-size: 18px;
 color: var(--n-arrow-color);
 `)])])]);const Ce={...W.props,defaultExpandedNames:{type:[Array,String],default:null},expandedNames:[Array,String],arrowPlacement:{type:String,default:"left"},accordion:Boolean,displayDirective:{type:String,default:"if"},triggerAreas:{type:Array,default:()=>["main","extra","arrow"]},onItemHeaderClick:[Function,Array],"onUpdate:expandedNames":[Function,Array],onUpdateExpandedNames:[Function,Array],onExpandedNamesChange:{type:[Function,Array],validator:()=>!0,default:void 0}},j=Q("n-collapse");var Ee=k({name:"Collapse",props:Ce,slots:Object,setup(e,{slots:s}){const{mergedClsPrefixRef:o,inlineThemeDisabled:r,mergedRtlRef:d}=U(e),a=pe(e.defaultExpandedNames),n=z(()=>e.expandedNames),p=de(n,a),C=W("Collapse","-collapse",ve,ge,e,o);function m(f){const{"onUpdate:expandedNames":l,onUpdateExpandedNames:u,onExpandedNamesChange:N}=e;u&&R(u,f),l&&R(l,f),N&&R(N,f),a.value=f}function t(f){const{onItemHeaderClick:l}=e;l&&R(l,f)}function c(f,l,u){const{accordion:N}=e,{value:P}=p;if(N)f?(m([l]),t({name:l,expanded:!0,event:u})):(m([]),t({name:l,expanded:!1,event:u}));else if(!Array.isArray(P))m([l]),t({name:l,expanded:!0,event:u});else{const b=P.slice(),E=b.findIndex($=>l===$);~E?(b.splice(E,1),m(b),t({name:l,expanded:!1,event:u})):(b.push(l),m(b),t({name:l,expanded:!0,event:u}))}}me(j,{props:e,mergedClsPrefixRef:o,expandedNamesRef:p,slots:s,toggleItem:c});const I=V("Collapse",d,o),T=z(()=>{const{common:{cubicBezierEaseInOut:f},self:{titleFontWeight:l,dividerColor:u,titlePadding:N,titleTextColor:P,titleTextColorDisabled:b,textColor:E,arrowColor:$,fontSize:L,titleFontSize:q,arrowColorDisabled:K,itemMargin:O}}=C.value;return{"--n-font-size":L,"--n-bezier":f,"--n-text-color":E,"--n-divider-color":u,"--n-title-padding":N,"--n-title-font-size":q,"--n-title-text-color":P,"--n-title-text-color-disabled":b,"--n-title-font-weight":l,"--n-arrow-color":$,"--n-arrow-color-disabled":K,"--n-item-margin":O}}),y=r?J("collapse",void 0,T,e):void 0;return{rtlEnabled:I,mergedTheme:C,mergedClsPrefix:o,cssVars:r?void 0:T,themeClass:y==null?void 0:y.themeClass,onRender:y==null?void 0:y.onRender}},render(){var e;return(e=this.onRender)==null||e.call(this),x(),_("div",{class:v([`${this.mergedClsPrefix}-collapse`,this.rtlEnabled&&`${this.mergedClsPrefix}-collapse--rtl`,this.themeClass]),style:ce(this.cssVars)},[w(()=>{var s,o;return(o=(s=this.$slots).default)==null?void 0:o.call(s)})],6)}}),be=k({name:"CollapseItemContent",props:{displayDirective:{type:String,required:!0},show:Boolean,clsPrefix:{type:String,required:!0}},setup(e){return{onceTrue:ee(M(e,"show"))}},render(){return x(),S(Z,null,{_:1,default:X(()=>{const{show:e,displayDirective:s,onceTrue:o,clsPrefix:r}=this,d=s==="show"&&o,a=(x(),_("div",{class:v(`${r}-collapse-item__content-wrapper`)},[A("div",{class:v(`${r}-collapse-item__content-inner`)},[w(()=>{var n,p;return(p=(n=this.$slots).default)==null?void 0:p.call(n)})],2)],2));return d?fe(a,[[ue,e]]):e?a:null})})}});const we=["onClick"],ye=["onClick"],Ne={title:String,name:[String,Number],disabled:Boolean,displayDirective:String};var Re=k({name:"CollapseItem",props:Ne,setup(e){const{mergedRtlRef:s}=U(e),o=te(),r=oe(()=>e.name??o),d=he(j);d||le("collapse-item","`n-collapse-item` must be placed inside `n-collapse`.");const{expandedNamesRef:a,props:n,mergedClsPrefixRef:p,slots:C}=d,m=z(()=>{const{value:t}=a;if(Array.isArray(t)){const{value:c}=r;return!~t.findIndex(I=>I===c)}else if(t){const{value:c}=r;return c!==t}return!0});return{rtlEnabled:V("Collapse",s,p),collapseSlots:C,randomName:o,mergedClsPrefix:p,collapsed:m,triggerAreas:M(n,"triggerAreas"),mergedDisplayDirective:z(()=>{const{displayDirective:t}=e;return t||n.displayDirective}),arrowPlacement:z(()=>n.arrowPlacement),handleClick(t){let c="main";B(t,"arrow")&&(c="arrow"),B(t,"extra")&&(c="extra"),n.triggerAreas.includes(c)&&d&&!e.disabled&&d.toggleItem(m.value,r.value,t)}}},render(){const{collapseSlots:e,$slots:s,arrowPlacement:o,collapsed:r,mergedDisplayDirective:d,mergedClsPrefix:a,disabled:n,triggerAreas:p}=this,C=F(s.header,{collapsed:r},()=>[this.title]),m=s["header-extra"]||e["header-extra"],t=s.arrow||e.arrow;return x(),_("div",{class:v([`${a}-collapse-item`,`${a}-collapse-item--${o}-arrow-placement`,n&&`${a}-collapse-item--disabled`,!r&&`${a}-collapse-item--active`,p.map(c=>`${a}-collapse-item--trigger-area-${c}`)])},[A("div",{class:v([`${a}-collapse-item__header`,!r&&`${a}-collapse-item__header--active`])},[A("div",{class:v(`${a}-collapse-item__header-main`),onClick:this.handleClick},[w(()=>o==="right"&&C),(x(),_("div",{class:v(`${a}-collapse-item-arrow`),key:this.rtlEnabled?0:1,"data-arrow":!0},[w(()=>F(t,{collapsed:r},()=>[(x(),S(ne,{clsPrefix:a},{default:()=>this.rtlEnabled?(x(),S(ie,{key:1})):(x(),S(se,{key:2}))},1032,["clsPrefix"]))]))],2)),w(()=>o==="left"&&C)],10,ye),w(()=>ae(m,{collapsed:r},c=>(x(),_("div",{class:v(`${a}-collapse-item__header-extra`),onClick:this.handleClick,"data-extra":!0},[w(()=>c)],10,we))))],2),(x(),S(be,{clsPrefix:a,displayDirective:d,show:!r},re(s),1032,["clsPrefix","displayDirective","show"]))],2)}});export{Re as C,Ee as a};
