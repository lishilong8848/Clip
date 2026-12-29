import{af as Y,Y as x,a0 as g,$ as i,R as D,aq as H,a1 as G,bE as U,b5 as w,b2 as v,bt as M,bB as V,bF as J,a9 as Q,a2 as R,b3 as X,F as Z,bu as ee,bi as B,bk as ae,b4 as re,a8 as te,by as oe,bo as le,C as ie,d as se,n as ne}from"./c-XxGUhCsc.js";import{g as de}from"./c-BHDUzwKK.js";import{as as A,aY as h,ak as z,aP as ce,b8 as pe,af as E,b3 as me,ai as _,ah as k,bB as fe,bw as ue,bj as W,aB as xe}from"./c-CLSoRpYt.js";import{o as F}from"./c-AZRPfvB8.js";function he(e){const{fontWeight:s,textColor1:o,textColor2:r,textColorDisabled:d,dividerColor:a,fontSize:n}=e;return{titleFontSize:n,titleFontWeight:s,dividerColor:a,titleTextColor:o,titleTextColorDisabled:d,fontSize:n,textColor:r,arrowColor:r,arrowColorDisabled:d,itemMargin:"16px 0 0 0",titlePadding:"16px 0 0 0"}}const ge={common:Y,self:he};var ve=x("collapse","width: 100%;",[x("collapse-item",`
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
 `)])]),x("collapse-item","margin-left: 32px;"),D("&:first-child","margin-top: 0;"),D("&:first-child >",[i("header","padding-top: 0;")]),g("left-arrow-placement",[i("header",[x("collapse-item-arrow","margin-right: 4px;")])]),g("right-arrow-placement",[i("header",[x("collapse-item-arrow","margin-left: 4px;")])]),i("content-wrapper",[i("content-inner","padding-top: 16px;"),H({duration:"0.15s"})]),g("active",[i("header",[g("active",[x("collapse-item-arrow","transform: rotate(90deg);")])])]),D("&:not(:first-child)","border-top: 1px solid var(--n-divider-color);"),G("disabled",[g("trigger-area-main",[i("header",[i("header-main","cursor: pointer;"),x("collapse-item-arrow","cursor: default;")])]),g("trigger-area-arrow",[i("header",[x("collapse-item-arrow","cursor: pointer;")])]),g("trigger-area-extra",[i("header",[i("header-extra","cursor: pointer;")])])]),i("header",`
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
 `)])])]);const be={...U.props,defaultExpandedNames:{type:[Array,String],default:null},expandedNames:[Array,String],arrowPlacement:{type:String,default:"left"},accordion:Boolean,displayDirective:{type:String,default:"if"},triggerAreas:{type:Array,default:()=>["main","extra","arrow"]},onItemHeaderClick:[Function,Array],"onUpdate:expandedNames":[Function,Array],onUpdateExpandedNames:[Function,Array],onExpandedNamesChange:{type:[Function,Array],validator:()=>!0,default:void 0}},j=Q("n-collapse");var Se=A({name:"Collapse",props:be,slots:Object,setup(e,{slots:s}){const{mergedClsPrefixRef:o,inlineThemeDisabled:r,mergedRtlRef:d}=M(e),a=pe(e.defaultExpandedNames),n=E(()=>e.expandedNames),p=de(n,a),b=U("Collapse","-collapse",ve,ge,e,o);function m(f){const{"onUpdate:expandedNames":l,onUpdateExpandedNames:u,onExpandedNamesChange:N}=e;u&&R(u,f),l&&R(l,f),N&&R(N,f),a.value=f}function t(f){const{onItemHeaderClick:l}=e;l&&R(l,f)}function c(f,l,u){const{accordion:N}=e,{value:P}=p;if(N)f?(m([l]),t({name:l,expanded:!0,event:u})):(m([]),t({name:l,expanded:!1,event:u}));else if(!Array.isArray(P))m([l]),t({name:l,expanded:!0,event:u});else{const C=P.slice(),S=C.findIndex($=>l===$);~S?(C.splice(S,1),m(C),t({name:l,expanded:!1,event:u})):(C.push(l),m(C),t({name:l,expanded:!0,event:u}))}}me(j,{props:e,mergedClsPrefixRef:o,expandedNamesRef:p,slots:s,toggleItem:c});const I=V("Collapse",d,o),T=E(()=>{const{common:{cubicBezierEaseInOut:f},self:{titleFontWeight:l,dividerColor:u,titlePadding:N,titleTextColor:P,titleTextColorDisabled:C,textColor:S,arrowColor:$,fontSize:q,titleFontSize:K,arrowColorDisabled:L,itemMargin:O}}=b.value;return{"--n-font-size":q,"--n-bezier":f,"--n-text-color":S,"--n-divider-color":u,"--n-title-padding":N,"--n-title-font-size":K,"--n-title-text-color":P,"--n-title-text-color-disabled":C,"--n-title-font-weight":l,"--n-arrow-color":$,"--n-arrow-color-disabled":L,"--n-item-margin":O}}),y=r?J("collapse",void 0,T,e):void 0;return{rtlEnabled:I,mergedTheme:b,mergedClsPrefix:o,cssVars:r?void 0:T,themeClass:y==null?void 0:y.themeClass,onRender:y==null?void 0:y.onRender}},render(){var e;return(e=this.onRender)==null||e.call(this),h(),z("div",{class:v([`${this.mergedClsPrefix}-collapse`,this.rtlEnabled&&`${this.mergedClsPrefix}-collapse--rtl`,this.themeClass]),style:ce(this.cssVars)},[w(()=>{var s,o;return(o=(s=this.$slots).default)==null?void 0:o.call(s)})],6)}}),Ce=A({name:"CollapseItemContent",props:{displayDirective:{type:String,required:!0},show:Boolean,clsPrefix:{type:String,required:!0}},setup(e){return{onceTrue:ee(W(e,"show"))}},render(){return h(),_(Z,null,{_:1,default:X(()=>{const{show:e,displayDirective:s,onceTrue:o,clsPrefix:r}=this,d=s==="show"&&o,a=(h(),z("div",{class:v(`${r}-collapse-item__content-wrapper`)},[k("div",{class:v(`${r}-collapse-item__content-inner`)},[w(()=>{var n,p;return(p=(n=this.$slots).default)==null?void 0:p.call(n)})],2)],2));return d?fe(a,[[ue,e]]):e?a:null})})}});const we=["onClick"],ye=["onClick"],Ne={title:String,name:[String,Number],disabled:Boolean,displayDirective:String};var Re=A({name:"CollapseItem",props:Ne,setup(e){const{mergedRtlRef:s}=M(e),o=te(),r=oe(()=>e.name??o),d=xe(j);d||le("collapse-item","`n-collapse-item` must be placed inside `n-collapse`.");const{expandedNamesRef:a,props:n,mergedClsPrefixRef:p,slots:b}=d,m=E(()=>{const{value:t}=a;if(Array.isArray(t)){const{value:c}=r;return!~t.findIndex(I=>I===c)}else if(t){const{value:c}=r;return c!==t}return!0});return{rtlEnabled:V("Collapse",s,p),collapseSlots:b,randomName:o,mergedClsPrefix:p,collapsed:m,triggerAreas:W(n,"triggerAreas"),mergedDisplayDirective:E(()=>{const{displayDirective:t}=e;return t||n.displayDirective}),arrowPlacement:E(()=>n.arrowPlacement),handleClick(t){let c="main";F(t,"arrow")&&(c="arrow"),F(t,"extra")&&(c="extra"),n.triggerAreas.includes(c)&&d&&!e.disabled&&d.toggleItem(m.value,r.value,t)}}},render(){const{collapseSlots:e,$slots:s,arrowPlacement:o,collapsed:r,mergedDisplayDirective:d,mergedClsPrefix:a,disabled:n,triggerAreas:p}=this,b=B(s.header,{collapsed:r},()=>[this.title]),m=s["header-extra"]||e["header-extra"],t=s.arrow||e.arrow;return h(),z("div",{class:v([`${a}-collapse-item`,`${a}-collapse-item--${o}-arrow-placement`,n&&`${a}-collapse-item--disabled`,!r&&`${a}-collapse-item--active`,p.map(c=>`${a}-collapse-item--trigger-area-${c}`)])},[k("div",{class:v([`${a}-collapse-item__header`,!r&&`${a}-collapse-item__header--active`])},[k("div",{class:v(`${a}-collapse-item__header-main`),onClick:this.handleClick},[w(()=>o==="right"&&b),(h(),z("div",{class:v(`${a}-collapse-item-arrow`),key:this.rtlEnabled?0:1,"data-arrow":!0},[w(()=>B(t,{collapsed:r},()=>[(h(),_(ne,{clsPrefix:a},{default:()=>this.rtlEnabled?(h(),_(ie,{key:1})):(h(),_(se,{key:2}))},1032,["clsPrefix"]))]))],2)),w(()=>o==="left"&&b)],10,ye),w(()=>ae(m,{collapsed:r},c=>(h(),z("div",{class:v(`${a}-collapse-item__header-extra`),onClick:this.handleClick,"data-extra":!0},[w(()=>c)],10,we))))],2),(h(),_(Ce,{clsPrefix:a,displayDirective:d,show:!r},re(s),1032,["clsPrefix","displayDirective","show"]))],2)}});export{Re as C,Se as a};
