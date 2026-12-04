import{aj as D,aa as u,a6 as h,a0 as z,a2 as a,a3 as E,au as q,$ as G,bL as w,bb as b,g as J,b8 as y,bn as Q,p as U,E as X,W as Y,r as Z,z as ee,bp as oe,F as re,bA as ne,bI as te,bM as le,aC as se,ae as c}from"./c-DG6bIiVF.js";import{ah as ae,aK as s,a7 as p,a9 as T,a6 as ie,aw as A,a4 as W,aR as ce}from"./c-BrdBl9wM.js";var de={iconMargin:"11px 8px 0 12px",iconMarginRtl:"11px 12px 0 8px",iconSize:"24px",closeIconSize:"16px",closeSize:"20px",closeMargin:"13px 14px 0 0",closeMarginRtl:"13px 0 0 14px",padding:"13px"};function fe(r){const{lineHeight:e,borderRadius:d,fontWeightStrong:x,baseColor:l,dividerColor:C,actionColor:_,textColor1:f,textColor2:n,closeColorHover:g,closeColorPressed:v,closeIconColor:m,closeIconColorHover:I,closeIconColorPressed:t,infoColor:o,successColor:S,warningColor:P,errorColor:R,fontSize:$}=r;return{...de,fontSize:$,lineHeight:e,titleFontWeight:x,borderRadius:d,border:`1px solid ${C}`,color:_,titleTextColor:f,iconColor:n,contentTextColor:n,closeBorderRadius:d,closeColorHover:g,closeColorPressed:v,closeIconColor:m,closeIconColorHover:I,closeIconColorPressed:t,borderInfo:`1px solid ${u(l,h(o,{alpha:.25}))}`,colorInfo:u(l,h(o,{alpha:.08})),titleTextColorInfo:f,iconColorInfo:o,contentTextColorInfo:n,closeColorHoverInfo:g,closeColorPressedInfo:v,closeIconColorInfo:m,closeIconColorHoverInfo:I,closeIconColorPressedInfo:t,borderSuccess:`1px solid ${u(l,h(S,{alpha:.25}))}`,colorSuccess:u(l,h(S,{alpha:.08})),titleTextColorSuccess:f,iconColorSuccess:S,contentTextColorSuccess:n,closeColorHoverSuccess:g,closeColorPressedSuccess:v,closeIconColorSuccess:m,closeIconColorHoverSuccess:I,closeIconColorPressedSuccess:t,borderWarning:`1px solid ${u(l,h(P,{alpha:.33}))}`,colorWarning:u(l,h(P,{alpha:.08})),titleTextColorWarning:f,iconColorWarning:P,contentTextColorWarning:n,closeColorHoverWarning:g,closeColorPressedWarning:v,closeIconColorWarning:m,closeIconColorHoverWarning:I,closeIconColorPressedWarning:t,borderError:`1px solid ${u(l,h(R,{alpha:.25}))}`,colorError:u(l,h(R,{alpha:.08})),titleTextColorError:f,iconColorError:R,contentTextColorError:n,closeColorHoverError:g,closeColorPressedError:v,closeIconColorError:m,closeIconColorHoverError:I,closeIconColorPressedError:t}}const ge={common:D,self:fe};var ue=z("alert",`
 line-height: var(--n-line-height);
 border-radius: var(--n-border-radius);
 position: relative;
 transition: background-color .3s var(--n-bezier);
 background-color: var(--n-color);
 text-align: start;
 word-break: break-word;
`,[a("border",`
 border-radius: inherit;
 position: absolute;
 left: 0;
 right: 0;
 top: 0;
 bottom: 0;
 transition: border-color .3s var(--n-bezier);
 border: var(--n-border);
 pointer-events: none;
 `),E("closable",[z("alert-body",[a("title",`
 padding-right: 24px;
 `)])]),a("icon",{color:"var(--n-icon-color)"}),z("alert-body",{padding:"var(--n-padding)"},[a("title",{color:"var(--n-title-text-color)"}),a("content",{color:"var(--n-content-text-color)"})]),q({originalTransition:"transform .3s var(--n-bezier)",enterToProps:{transform:"scale(1)"},leaveToProps:{transform:"scale(0.9)"}}),a("icon",`
 position: absolute;
 left: 0;
 top: 0;
 align-items: center;
 justify-content: center;
 display: flex;
 width: var(--n-icon-size);
 height: var(--n-icon-size);
 font-size: var(--n-icon-size);
 margin: var(--n-icon-margin);
 `),a("close",`
 transition:
 color .3s var(--n-bezier),
 background-color .3s var(--n-bezier);
 position: absolute;
 right: 0;
 top: 0;
 margin: var(--n-close-margin);
 `),E("show-icon",[z("alert-body",{paddingLeft:"calc(var(--n-icon-margin-left) + var(--n-icon-size) + var(--n-icon-margin-right))"})]),E("right-adjust",[z("alert-body",{paddingRight:"calc(var(--n-close-size) + var(--n-padding) + 2px)"})]),z("alert-body",`
 border-radius: var(--n-border-radius);
 transition: border-color .3s var(--n-bezier);
 `,[a("title",`
 transition: color .3s var(--n-bezier);
 font-size: 16px;
 line-height: 19px;
 font-weight: var(--n-title-font-weight);
 `,[G("& +",[a("content",{marginTop:"9px"})])]),a("content",{transition:"color .3s var(--n-bezier)",fontSize:"var(--n-font-size)"})]),a("icon",{transition:"color .3s var(--n-bezier)"})]);const he={...w.props,title:String,showIcon:{type:Boolean,default:!0},type:{type:String,default:"default"},bordered:{type:Boolean,default:!0},closable:Boolean,onClose:Function,onAfterLeave:Function,onAfterHide:Function};var ve=ae({name:"Alert",inheritAttrs:!1,props:he,slots:Object,setup(r){const{mergedClsPrefixRef:e,mergedBorderedRef:d,inlineThemeDisabled:x,mergedRtlRef:l}=ne(r),C=w("Alert","-alert",ue,ge,r,e),_=te("Alert",l,e),f=W(()=>{const{common:{cubicBezierEaseInOut:t},self:o}=C.value,{fontSize:S,borderRadius:P,titleFontWeight:R,lineHeight:$,iconSize:B,iconMargin:k,iconMarginRtl:H,closeIconSize:L,closeBorderRadius:M,closeSize:F,closeMargin:j,closeMarginRtl:V,padding:K}=o,{type:i}=r,{left:N,right:O}=se(k);return{"--n-bezier":t,"--n-color":o[c("color",i)],"--n-close-icon-size":L,"--n-close-border-radius":M,"--n-close-color-hover":o[c("closeColorHover",i)],"--n-close-color-pressed":o[c("closeColorPressed",i)],"--n-close-icon-color":o[c("closeIconColor",i)],"--n-close-icon-color-hover":o[c("closeIconColorHover",i)],"--n-close-icon-color-pressed":o[c("closeIconColorPressed",i)],"--n-icon-color":o[c("iconColor",i)],"--n-border":o[c("border",i)],"--n-title-text-color":o[c("titleTextColor",i)],"--n-content-text-color":o[c("contentTextColor",i)],"--n-line-height":$,"--n-border-radius":P,"--n-font-size":S,"--n-title-font-weight":R,"--n-icon-size":B,"--n-icon-margin":k,"--n-icon-margin-rtl":H,"--n-close-size":F,"--n-close-margin":j,"--n-close-margin-rtl":V,"--n-padding":K,"--n-icon-margin-left":N,"--n-icon-margin-right":O}}),n=x?le("alert",W(()=>r.type[0]),f,r):void 0,g=ce(!0),v=()=>{const{onAfterLeave:t,onAfterHide:o}=r;t&&t(),o&&o()};return{rtlEnabled:_,mergedClsPrefix:e,mergedBordered:d,visible:g,handleCloseClick:()=>{var t;Promise.resolve((t=r.onClose)==null?void 0:t.call(r)).then(o=>{o!==!1&&(g.value=!1)})},handleAfterLeave:()=>{v()},mergedTheme:C,cssVars:x?void 0:f,themeClass:n==null?void 0:n.themeClass,onRender:n==null?void 0:n.onRender}},render(){var r;return(r=this.onRender)==null||r.call(this),s(),p(re,{onAfterLeave:this.handleAfterLeave},{default:()=>{const{mergedClsPrefix:e,$slots:d}=this,x={class:[`${e}-alert`,this.themeClass,this.closable&&`${e}-alert--closable`,this.showIcon&&`${e}-alert--show-icon`,!this.title&&this.closable&&`${e}-alert--right-adjust`,this.rtlEnabled&&`${e}-alert--rtl`],style:this.cssVars,role:"alert"};return this.visible?(s(),T("div",A({key:1},A(this.$attrs,x)),[b(()=>this.closable&&(s(),p(J,{clsPrefix:e,class:y(`${e}-alert__close`),onClick:this.handleCloseClick},null,8,["clsPrefix","class","onClick"]))),b(()=>this.bordered&&(s(),T("div",{class:y(`${e}-alert__border`)},null,2))),b(()=>this.showIcon&&(s(),T("div",{class:y(`${e}-alert__icon`),"aria-hidden":"true"},[b(()=>Q(d.icon,()=>[(s(),p(U,{clsPrefix:e},{default:()=>{switch(this.type){case"success":return s(),p(ee,{key:3});case"info":return s(),p(Z,{key:4});case"warning":return s(),p(Y,{key:5});case"error":return s(),p(X,{key:6});default:return null}}},1032,["clsPrefix"]))]))],2))),ie("div",{class:y([`${e}-alert-body`,this.mergedBordered&&`${e}-alert-body--bordered`])},[b(()=>oe(d.header,l=>{const C=l||this.title;return C?(s(),T("div",{key:2,class:y(`${e}-alert-body__title`)},[b(()=>C)],2)):null})),b(()=>d.default&&(s(),T("div",{class:y(`${e}-alert-body__content`)},[b(()=>d.default())],2)))],2)],16)):null}},1032,["onAfterLeave"])}});export{ve as A};
