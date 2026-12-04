import{cD as K,i4 as Y,hM as J,fd as a,ce as v,cc as x,b5 as re,dv as $e,eB as g,eJ as O,eK as C,aT as oe,ea as L,eI as V,a2 as ke,fO as D,dB as ne,cK as q,hc as ie,hy as xe,hS as Be,hR as Ee,f5 as Re,hp as Me,c6 as k,fz as _,c1 as Te,cJ as Fe,fp as Oe,eg as De,bJ as n,br as N,bL as f,bN as z,bM as T,da as He,hC as ae,ai as Pe,dR as Ie,hs as G,gT as Q,hl as Ae,hD as We,cS as _e,bR as F,cL as Le,dl as Z,ie as Ne,cb as ee,a5 as te,gM as Ue,I as je}from"./part-v2-CF7Ahtb4.js";const Xe=["onMouseenter","onMouseleave","onMousedown"],Ye={key:1,role:"none"};var Ke=K({name:"NDrawerContent",inheritAttrs:!1,props:{blockScroll:Boolean,show:{type:Boolean,default:void 0},displayDirective:{type:String,required:!0},placement:{type:String,required:!0},contentClass:String,contentStyle:[Object,String],nativeScrollbar:{type:Boolean,required:!0},scrollbarProps:Object,trapFocus:{type:Boolean,default:!0},autoFocus:{type:Boolean,default:!0},showMask:{type:[Boolean,String],required:!0},maxWidth:Number,maxHeight:Number,minWidth:Number,minHeight:Number,resizable:Boolean,onClickoutside:Function,onAfterLeave:Function,onAfterEnter:Function,onEsc:Function},setup(e){const t=D(!!e.show),r=D(null),y=ne(q);let b=0,$="",c=null;const w=D(!1),p=D(!1),B=k(()=>e.placement==="top"||e.placement==="bottom"),{mergedClsPrefixRef:H,mergedRtlRef:P}=ie(e),I=xe("Drawer",P,H),E=o,u=i=>{p.value=!0,b=B.value?i.clientY:i.clientX,$=document.body.style.cursor,document.body.style.cursor=B.value?"ns-resize":"ew-resize",document.body.addEventListener("mousemove",S),document.body.addEventListener("mouseleave",E),document.body.addEventListener("mouseup",o)},R=()=>{c!==null&&(window.clearTimeout(c),c=null),p.value?w.value=!0:c=window.setTimeout(()=>{w.value=!0},300)},U=()=>{c!==null&&(window.clearTimeout(c),c=null),w.value=!1},{doUpdateHeight:j,doUpdateWidth:X}=y,A=i=>{const{maxWidth:l}=e;if(l&&i>l)return l;const{minWidth:h}=e;return h&&i<h?h:i},W=i=>{const{maxHeight:l}=e;if(l&&i>l)return l;const{minHeight:h}=e;return h&&i<h?h:i};function S(i){var l,h;if(p.value)if(B.value){let m=((l=r.value)==null?void 0:l.offsetHeight)||0;const M=b-i.clientY;m+=e.placement==="bottom"?M:-M,m=W(m),j(m),b=i.clientY}else{let m=((h=r.value)==null?void 0:h.offsetWidth)||0;const M=b-i.clientX;m+=e.placement==="right"?M:-M,m=A(m),X(m),b=i.clientX}}function o(){p.value&&(b=0,p.value=!1,document.body.style.cursor=$,document.body.removeEventListener("mousemove",S),document.body.removeEventListener("mouseup",o),document.body.removeEventListener("mouseleave",E))}Be(()=>{e.show&&(t.value=!0)}),Ee(()=>e.show,i=>{i||o()}),Re(()=>{o()});const s=k(()=>{const{show:i}=e,l=[[J,i]];return e.showMask||l.push([Te,e.onClickoutside,void 0,{capture:!0}]),l});function d(){var i;t.value=!1,(i=e.onAfterLeave)==null||i.call(e)}return Me(k(()=>e.blockScroll&&t.value)),_(Fe,r),_(Oe,null),_(De,null),{bodyRef:r,rtlEnabled:I,mergedClsPrefix:y.mergedClsPrefixRef,isMounted:y.isMountedRef,mergedTheme:y.mergedThemeRef,displayed:t,transitionName:k(()=>({right:"slide-in-from-right-transition",left:"slide-in-from-left-transition",top:"slide-in-from-top-transition",bottom:"slide-in-from-bottom-transition"})[e.placement]),handleAfterLeave:d,bodyDirectives:s,handleMousedownResizeTrigger:u,handleMouseenterResizeTrigger:R,handleMouseleaveResizeTrigger:U,isDragging:p,isHoverOnResizeTrigger:w}},render(){const{$slots:e,mergedClsPrefix:t}=this;return this.displayDirective==="show"||this.displayed||this.show?Y((a(),v("div",Ye,[(a(),x(ke,{disabled:!this.showMask||!this.trapFocus,active:this.show,autoFocus:this.autoFocus,onEsc:this.onEsc},{default:()=>(a(),x(re,{name:this.transitionName,appear:this.isMounted,onAfterEnter:this.onAfterEnter,onAfterLeave:this.handleAfterLeave},{default:()=>Y($e("div",L(this.$attrs,{role:"dialog",ref:"bodyRef","aria-modal":"true",class:[`${t}-drawer`,this.rtlEnabled&&`${t}-drawer--rtl`,`${t}-drawer--${this.placement}-placement`,this.isDragging&&`${t}-drawer--unselectable`,this.nativeScrollbar&&`${t}-drawer--native-scrollbar`]}),[this.resizable?(a(),v("div",{key:2,class:g([`${t}-drawer__resize-trigger`,(this.isDragging||this.isHoverOnResizeTrigger)&&`${t}-drawer__resize-trigger--hover`]),onMouseenter:this.handleMouseenterResizeTrigger,onMouseleave:this.handleMouseleaveResizeTrigger,onMousedown:this.handleMousedownResizeTrigger},null,42,Xe)):null,this.nativeScrollbar?(a(),v("div",{key:3,class:g([`${t}-drawer-content-wrapper`,this.contentClass]),style:O(this.contentStyle),role:"none"},[C(()=>{var r;return(r=e.default)==null?void 0:r.call(e)})],6)):(a(),x(oe,L({key:4},this.scrollbarProps,{contentStyle:this.contentStyle,contentClass:[`${t}-drawer-content-wrapper`,this.contentClass],theme:this.mergedTheme.peers.Scrollbar,themeOverrides:this.mergedTheme.peerOverrides.Scrollbar}),V(e),1040,["contentStyle","contentClass","theme","themeOverrides"]))]),this.bodyDirectives)},1032,["name","appear","onAfterEnter","onAfterLeave"]))},1032,["disabled","active","autoFocus","onEsc"]))])),[[J,this.displayDirective==="if"||this.displayed||this.show]]):null}});const{cubicBezierEaseIn:Ve,cubicBezierEaseOut:qe}=N;function Je({duration:e="0.3s",leaveDuration:t="0.2s",name:r="slide-in-from-bottom"}={}){return[n(`&.${r}-transition-leave-active`,{transition:`transform ${t} ${Ve}`}),n(`&.${r}-transition-enter-active`,{transition:`transform ${e} ${qe}`}),n(`&.${r}-transition-enter-to`,{transform:"translateY(0)"}),n(`&.${r}-transition-enter-from`,{transform:"translateY(100%)"}),n(`&.${r}-transition-leave-from`,{transform:"translateY(0)"}),n(`&.${r}-transition-leave-to`,{transform:"translateY(100%)"})]}const{cubicBezierEaseIn:Ge,cubicBezierEaseOut:Qe}=N;function Ze({duration:e="0.3s",leaveDuration:t="0.2s",name:r="slide-in-from-left"}={}){return[n(`&.${r}-transition-leave-active`,{transition:`transform ${t} ${Ge}`}),n(`&.${r}-transition-enter-active`,{transition:`transform ${e} ${Qe}`}),n(`&.${r}-transition-enter-to`,{transform:"translateX(0)"}),n(`&.${r}-transition-enter-from`,{transform:"translateX(-100%)"}),n(`&.${r}-transition-leave-from`,{transform:"translateX(0)"}),n(`&.${r}-transition-leave-to`,{transform:"translateX(-100%)"})]}const{cubicBezierEaseIn:et,cubicBezierEaseOut:tt}=N;function rt({duration:e="0.3s",leaveDuration:t="0.2s",name:r="slide-in-from-right"}={}){return[n(`&.${r}-transition-leave-active`,{transition:`transform ${t} ${et}`}),n(`&.${r}-transition-enter-active`,{transition:`transform ${e} ${tt}`}),n(`&.${r}-transition-enter-to`,{transform:"translateX(0)"}),n(`&.${r}-transition-enter-from`,{transform:"translateX(100%)"}),n(`&.${r}-transition-leave-from`,{transform:"translateX(0)"}),n(`&.${r}-transition-leave-to`,{transform:"translateX(100%)"})]}const{cubicBezierEaseIn:ot,cubicBezierEaseOut:nt}=N;function it({duration:e="0.3s",leaveDuration:t="0.2s",name:r="slide-in-from-top"}={}){return[n(`&.${r}-transition-leave-active`,{transition:`transform ${t} ${ot}`}),n(`&.${r}-transition-enter-active`,{transition:`transform ${e} ${nt}`}),n(`&.${r}-transition-enter-to`,{transform:"translateY(0)"}),n(`&.${r}-transition-enter-from`,{transform:"translateY(-100%)"}),n(`&.${r}-transition-leave-from`,{transform:"translateY(0)"}),n(`&.${r}-transition-leave-to`,{transform:"translateY(-100%)"})]}var at=n([f("drawer",`
 word-break: break-word;
 line-height: var(--n-line-height);
 position: absolute;
 pointer-events: all;
 box-shadow: var(--n-box-shadow);
 transition:
 background-color .3s var(--n-bezier),
 color .3s var(--n-bezier);
 background-color: var(--n-color);
 color: var(--n-text-color);
 box-sizing: border-box;
 `,[rt(),Ze(),it(),Je(),z("unselectable",`
 user-select: none; 
 -webkit-user-select: none;
 `),z("native-scrollbar",[f("drawer-content-wrapper",`
 overflow: auto;
 height: 100%;
 `)]),T("resize-trigger",`
 position: absolute;
 background-color: #0000;
 transition: background-color .3s var(--n-bezier);
 `,[z("hover",`
 background-color: var(--n-resize-trigger-color-hover);
 `)]),f("drawer-content-wrapper",`
 box-sizing: border-box;
 `),f("drawer-content",`
 height: 100%;
 display: flex;
 flex-direction: column;
 `,[z("native-scrollbar",[f("drawer-body-content-wrapper",`
 height: 100%;
 overflow: auto;
 `)]),f("drawer-body",`
 flex: 1 0 0;
 overflow: hidden;
 `),f("drawer-body-content-wrapper",`
 box-sizing: border-box;
 padding: var(--n-body-padding);
 `),f("drawer-header",`
 font-weight: var(--n-title-font-weight);
 line-height: 1;
 font-size: var(--n-title-font-size);
 color: var(--n-title-text-color);
 padding: var(--n-header-padding);
 transition: border .3s var(--n-bezier);
 border-bottom: 1px solid var(--n-divider-color);
 border-bottom: var(--n-header-border-bottom);
 display: flex;
 justify-content: space-between;
 align-items: center;
 `,[T("main",`
 flex: 1;
 `),T("close",`
 margin-left: 6px;
 transition:
 background-color .3s var(--n-bezier),
 color .3s var(--n-bezier);
 `)]),f("drawer-footer",`
 display: flex;
 justify-content: flex-end;
 border-top: var(--n-footer-border-top);
 transition: border .3s var(--n-bezier);
 padding: var(--n-footer-padding);
 `)]),z("right-placement",`
 top: 0;
 bottom: 0;
 right: 0;
 border-top-left-radius: var(--n-border-radius);
 border-bottom-left-radius: var(--n-border-radius);
 `,[T("resize-trigger",`
 width: 3px;
 height: 100%;
 top: 0;
 left: 0;
 transform: translateX(-1.5px);
 cursor: ew-resize;
 `)]),z("left-placement",`
 top: 0;
 bottom: 0;
 left: 0;
 border-top-right-radius: var(--n-border-radius);
 border-bottom-right-radius: var(--n-border-radius);
 `,[T("resize-trigger",`
 width: 3px;
 height: 100%;
 top: 0;
 right: 0;
 transform: translateX(1.5px);
 cursor: ew-resize;
 `)]),z("top-placement",`
 top: 0;
 left: 0;
 right: 0;
 border-bottom-left-radius: var(--n-border-radius);
 border-bottom-right-radius: var(--n-border-radius);
 `,[T("resize-trigger",`
 width: 100%;
 height: 3px;
 bottom: 0;
 left: 0;
 transform: translateY(1.5px);
 cursor: ns-resize;
 `)]),z("bottom-placement",`
 left: 0;
 bottom: 0;
 right: 0;
 border-top-left-radius: var(--n-border-radius);
 border-top-right-radius: var(--n-border-radius);
 `,[T("resize-trigger",`
 width: 100%;
 height: 3px;
 top: 0;
 left: 0;
 transform: translateY(-1.5px);
 cursor: ns-resize;
 `)])]),n("body",[n(">",[f("drawer-container",`
 position: fixed;
 `)])]),f("drawer-container",`
 position: relative;
 position: absolute;
 left: 0;
 right: 0;
 top: 0;
 bottom: 0;
 pointer-events: none;
 `,[n("> *",`
 pointer-events: all;
 `)]),f("drawer-mask",`
 background-color: rgba(0, 0, 0, .3);
 position: absolute;
 left: 0;
 right: 0;
 top: 0;
 bottom: 0;
 `,[z("invisible",`
 background-color: rgba(0, 0, 0, 0)
 `),He({enterDuration:"0.2s",leaveDuration:"0.2s",enterCubicBezier:"var(--n-bezier-in)",leaveCubicBezier:"var(--n-bezier-out)"})])]);const st=["onClick"],lt={...ae.props,show:Boolean,width:[Number,String],height:[Number,String],placement:{type:String,default:"right"},maskClosable:{type:Boolean,default:!0},showMask:{type:[Boolean,String],default:!0},to:[String,Object],displayDirective:{type:String,default:"if"},nativeScrollbar:{type:Boolean,default:!0},zIndex:Number,onMaskClick:Function,scrollbarProps:Object,contentClass:String,contentStyle:[Object,String],trapFocus:{type:Boolean,default:!0},onEsc:Function,autoFocus:{type:Boolean,default:!0},closeOnEsc:{type:Boolean,default:!0},blockScroll:{type:Boolean,default:!0},maxWidth:Number,maxHeight:Number,minWidth:Number,minHeight:Number,resizable:Boolean,defaultWidth:{type:[Number,String],default:251},defaultHeight:{type:[Number,String],default:251},onUpdateWidth:[Function,Array],onUpdateHeight:[Function,Array],"onUpdate:width":[Function,Array],"onUpdate:height":[Function,Array],"onUpdate:show":[Function,Array],onUpdateShow:[Function,Array],onAfterEnter:Function,onAfterLeave:Function,drawerStyle:[String,Object],drawerClass:String,target:null,onShow:Function,onHide:Function};var ut=K({name:"Drawer",inheritAttrs:!1,props:lt,setup(e){const{mergedClsPrefixRef:t,namespaceRef:r,inlineThemeDisabled:y}=ie(e),b=Ie(),$=ae("Drawer","-drawer",at,Le,e,t),c=D(e.defaultWidth),w=D(e.defaultHeight),p=G(Q(e,"width"),c),B=G(Q(e,"height"),w),H=k(()=>{const{placement:o}=e;return o==="top"||o==="bottom"?"":Z(p.value)}),P=k(()=>{const{placement:o}=e;return o==="left"||o==="right"?"":Z(B.value)}),I=o=>{const{onUpdateWidth:s,"onUpdate:width":d}=e;s&&F(s,o),d&&F(d,o),c.value=o},E=o=>{const{onUpdateHeight:s,"onUpdate:width":d}=e;s&&F(s,o),d&&F(d,o),w.value=o},u=k(()=>[{width:H.value,height:P.value},e.drawerStyle||""]);function R(o){const{onMaskClick:s,maskClosable:d}=e;d&&A(!1),s&&s(o)}function U(o){R(o)}const j=Ae();function X(o){var s;(s=e.onEsc)==null||s.call(e),e.show&&e.closeOnEsc&&_e(o)&&(j.value||A(!1))}function A(o){const{onHide:s,onUpdateShow:d,"onUpdate:show":i}=e;d&&F(d,o),i&&F(i,o),s&&!o&&F(s,o)}_(q,{isMountedRef:b,mergedThemeRef:$,mergedClsPrefixRef:t,doUpdateShow:A,doUpdateHeight:E,doUpdateWidth:I});const W=k(()=>{const{common:{cubicBezierEaseInOut:o,cubicBezierEaseIn:s,cubicBezierEaseOut:d},self:{color:i,textColor:l,boxShadow:h,lineHeight:m,headerPadding:M,footerPadding:se,borderRadius:le,bodyPadding:de,titleFontSize:ce,titleTextColor:ue,titleFontWeight:he,headerBorderBottom:fe,footerBorderTop:be,closeIconColor:me,closeIconColorHover:ge,closeIconColorPressed:ve,closeColorHover:ye,closeColorPressed:we,closeIconSize:pe,closeSize:Se,closeBorderRadius:ze,resizableTriggerColorHover:Ce}}=$.value;return{"--n-line-height":m,"--n-color":i,"--n-border-radius":le,"--n-text-color":l,"--n-box-shadow":h,"--n-bezier":o,"--n-bezier-out":d,"--n-bezier-in":s,"--n-header-padding":M,"--n-body-padding":de,"--n-footer-padding":se,"--n-title-text-color":ue,"--n-title-font-size":ce,"--n-title-font-weight":he,"--n-header-border-bottom":fe,"--n-footer-border-top":be,"--n-close-icon-color":me,"--n-close-icon-color-hover":ge,"--n-close-icon-color-pressed":ve,"--n-close-size":Se,"--n-close-color-hover":ye,"--n-close-color-pressed":we,"--n-close-icon-size":pe,"--n-close-border-radius":ze,"--n-resize-trigger-color-hover":Ce}}),S=y?We("drawer",void 0,W,e):void 0;return{mergedClsPrefix:t,namespace:r,mergedBodyStyle:u,handleOutsideClick:U,handleMaskClick:R,handleEsc:X,mergedTheme:$,cssVars:y?void 0:W,themeClass:S==null?void 0:S.themeClass,onRender:S==null?void 0:S.onRender,isMounted:b}},render(){const{mergedClsPrefix:e}=this;return a(),x(Pe,{to:this.to,show:this.show},{default:()=>{var t;return(t=this.onRender)==null||t.call(this),Y((a(),v("div",{class:g([`${e}-drawer-container`,this.namespace,this.themeClass]),style:O(this.cssVars),role:"none"},[this.showMask?(a(),x(re,{key:0,name:"fade-in-transition",appear:this.isMounted},{default:()=>this.show?(a(),v("div",{key:1,"aria-hidden":!0,class:g([`${e}-drawer-mask`,this.showMask==="transparent"&&`${e}-drawer-mask--invisible`]),onClick:this.handleMaskClick},null,10,st)):null},1032,["appear"])):C(()=>null),(a(),x(Ke,L(this.$attrs,{class:[this.drawerClass,this.$attrs.class],style:[this.mergedBodyStyle,this.$attrs.style],blockScroll:this.blockScroll,contentStyle:this.contentStyle,contentClass:this.contentClass,placement:this.placement,scrollbarProps:this.scrollbarProps,show:this.show,displayDirective:this.displayDirective,nativeScrollbar:this.nativeScrollbar,onAfterEnter:this.onAfterEnter,onAfterLeave:this.onAfterLeave,trapFocus:this.trapFocus,autoFocus:this.autoFocus,resizable:this.resizable,maxHeight:this.maxHeight,minHeight:this.minHeight,maxWidth:this.maxWidth,minWidth:this.minWidth,showMask:this.showMask,onEsc:this.handleEsc,onClickoutside:this.handleOutsideClick}),V(this.$slots),1040,["class","style","blockScroll","contentStyle","contentClass","placement","scrollbarProps","show","displayDirective","nativeScrollbar","onAfterEnter","onAfterLeave","trapFocus","autoFocus","resizable","maxHeight","minHeight","maxWidth","minWidth","showMask","onEsc","onClickoutside"]))],6)),[[Ne,{zIndex:this.zIndex,enabled:this.show}]])}},1032,["to","show"])}});const dt={title:String,headerClass:String,headerStyle:[Object,String],footerClass:String,footerStyle:[Object,String],bodyClass:String,bodyStyle:[Object,String],bodyContentClass:String,bodyContentStyle:[Object,String],nativeScrollbar:{type:Boolean,default:!0},scrollbarProps:Object,closable:Boolean};var ht=K({name:"DrawerContent",props:dt,slots:Object,setup(){const e=ne(q,null);e||Ue("drawer-content","`n-drawer-content` must be placed inside `n-drawer`.");const{doUpdateShow:t}=e;function r(){t(!1)}return{handleCloseClick:r,mergedTheme:e.mergedThemeRef,mergedClsPrefix:e.mergedClsPrefixRef}},render(){const{title:e,mergedClsPrefix:t,nativeScrollbar:r,mergedTheme:y,bodyClass:b,bodyStyle:$,bodyContentClass:c,bodyContentStyle:w,headerClass:p,headerStyle:B,footerClass:H,footerStyle:P,scrollbarProps:I,closable:E,$slots:u}=this;return a(),v("div",{role:"none",class:g([`${t}-drawer-content`,r&&`${t}-drawer-content--native-scrollbar`])},[u.header||e||E?(a(),v("div",{key:0,class:g([`${t}-drawer-header`,p]),style:O(B),role:"none"},[ee("div",{class:g(`${t}-drawer-header__main`),role:"heading","aria-level":"1"},[u.header!==void 0?(a(),v(te,{key:0},[C(()=>u.header())],64)):(a(),v(te,{key:1},[C(()=>e)],64))],2),C(()=>E&&(a(),x(je,{onClick:this.handleCloseClick,clsPrefix:t,class:g(`${t}-drawer-header__close`),absolute:!0},null,8,["onClick","clsPrefix","class"])))],6)):C(()=>null),r?(a(),v("div",{key:2,class:g([`${t}-drawer-body`,b]),style:O($),role:"none"},[ee("div",{class:g([`${t}-drawer-body-content-wrapper`,c]),style:O(w),role:"none"},[C(()=>{var R;return(R=u.default)==null?void 0:R.call(u)})],6)],6)):(a(),x(oe,L({key:3,themeOverrides:y.peerOverrides.Scrollbar,theme:y.peers.Scrollbar},I,{class:`${t}-drawer-body`,contentClass:[`${t}-drawer-body-content-wrapper`,c],contentStyle:w}),V(u),1040,["themeOverrides","theme","class","contentClass","contentStyle"])),u.footer?(a(),v("div",{key:4,class:g([`${t}-drawer-footer`,H]),style:O(P),role:"none"},[C(()=>u.footer())],6)):C(()=>null)],2)}});export{ht as D,ut as a};
