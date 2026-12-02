import{cG as he,cv as De,ce as C,cs as Qe,dE as qe,bL as Ze,cI as Oe,bM as ce,bO as fe,ht as be,f9 as u,ch as z,cf as $,eD as b,h5 as Ae,hg as et,hc as Ue,fJ as U,hk as Ee,hi as Y,hG as tt,hp as nt,c9 as se,gk as rt,gM as Le,bU as D,eA as it,e$ as Ce,gi as N,eM as k,gg as Ie,aa as Me,bn as _e,bt as at,b$ as ot,bP as o,dB as Fe,bQ as T,bR as Te,d_ as Be,eL as Pe,hu as lt,cl as J,fy as Ve,cH as P,as as st,ed as ut,a9 as dt}from"./app-v2-CJDtwMDH.js";import{I as ct}from"./part-v2-B2zfYJJ5.js";var ft=he({name:"Add",render(){return(()=>{const e=De("b30130fbba5c5b23");return e[0]||(e[0]=C("svg",{width:"512",height:"512",viewBox:"0 0 512 512",fill:"none",xmlns:"http://www.w3.org/2000/svg"},[C("path",{d:"M256 112V400M400 256H112",stroke:"currentColor","stroke-width":"32","stroke-linecap":"round","stroke-linejoin":"round"})],-1))})()}}),ht=he({name:"Remove",render(){return(()=>{const e=De("a77472467b8adb0a");return e[0]||(e[0]=C("svg",{xmlns:"http://www.w3.org/2000/svg",viewBox:"0 0 512 512"},[C("line",{x1:"400",y1:"256",x2:"112",y2:"256",style:`
        fill: none;
        stroke: currentColor;
        stroke-linecap: round;
        stroke-linejoin: round;
        stroke-width: 32px;
      `})],-1))})()}});function bt(e){const{textColorDisabled:a}=e;return{iconColorDisabled:a}}const mt=Qe({name:"InputNumber",common:Oe,peers:{Button:Ze,Input:qe},self:bt});var gt=ce([fe("input-number-suffix",`
 display: inline-block;
 margin-right: 10px;
 `),fe("input-number-prefix",`
 display: inline-block;
 margin-left: 10px;
 `)]);function vt(e){return e==null||typeof e=="string"&&e.trim()===""?null:Number(e)}function pt(e){return e.includes(".")&&(/^(-)?\d+.*(\.|0)$/.test(e)||/^-?\d*$/.test(e))||e==="-"||e==="-0"}function Se(e){return e==null?!0:!Number.isNaN(e)}function $e(e,a){return typeof e!="number"?"":a===void 0?String(e):e.toFixed(a)}function Re(e){if(e===null)return null;if(typeof e=="number")return e;{const a=Number(e);return Number.isNaN(a)?null:a}}const Ne=800,ze=100,wt={...be.props,autofocus:Boolean,loading:{type:Boolean,default:void 0},placeholder:String,defaultValue:{type:Number,default:null},value:Number,step:{type:[Number,String],default:1},min:[Number,String],max:[Number,String],size:String,disabled:{type:Boolean,default:void 0},validator:Function,bordered:{type:Boolean,default:void 0},showButton:{type:Boolean,default:!0},buttonPlacement:{type:String,default:"right"},inputProps:Object,readonly:Boolean,clearable:Boolean,keyboard:{type:Object,default:{}},updateValueOnInput:{type:Boolean,default:!0},round:{type:Boolean,default:void 0},parse:Function,format:Function,precision:Number,status:String,"onUpdate:value":[Function,Array],onUpdateValue:[Function,Array],onFocus:[Function,Array],onBlur:[Function,Array],onClear:[Function,Array],onChange:[Function,Array]};var Ct=he({name:"InputNumber",props:wt,slots:Object,setup(e){const{mergedBorderedRef:a,mergedClsPrefixRef:m,mergedRtlRef:c,mergedComponentPropsRef:d}=Ae(e),f=be("InputNumber","-input-number",gt,mt,e,m),{localeRef:E}=et("InputNumber"),y=Ue(e,{mergedSize:t=>{var w,x;const{size:n}=e;if(n)return n;const{mergedSize:i}=t||{};if(i!=null&&i.value)return i.value;const h=(x=(w=d==null?void 0:d.value)==null?void 0:w.InputNumber)==null?void 0:x.size;return h||"medium"}}),{mergedSizeRef:L,mergedDisabledRef:Q,mergedStatusRef:I}=y,g=U(null),l=U(null),v=U(null),M=U(e.defaultValue),q=Le(e,"value"),B=Ee(q,M),_=U(""),ne=t=>{const n=String(t).split(".")[1];return n?n.length:0},me=t=>{const n=[e.min,e.max,e.step,t].map(i=>i===void 0?0:ne(i));return Math.max(...n)},ge=Y(()=>{const{placeholder:t}=e;return t!==void 0?t:E.value.placeholder}),Z=Y(()=>{const t=Re(e.step);return t!==null?t===0?1:Math.abs(t):1}),ue=Y(()=>{const t=Re(e.min);return t!==null?t:null}),re=Y(()=>{const t=Re(e.max);return t!==null?t:null}),p=()=>{const{value:t}=B;if(Se(t)){const{format:n,precision:i}=e;n?_.value=n(t):t===null||i===void 0||ne(t)>i?_.value=$e(t,void 0):_.value=$e(t,i)}else _.value=String(t)};p();const r=t=>{const{value:n}=B;if(t===n){p();return}const{"onUpdate:value":i,onUpdateValue:h,onChange:w}=e,{nTriggerFormInput:x,nTriggerFormChange:te}=y;w&&D(w,t),h&&D(h,t),i&&D(i,t),M.value=t,x(),te()},s=({offset:t,doUpdateIfValid:n,fixPrecision:i,isInputing:h})=>{const{value:w}=_;if(h&&pt(w))return!1;const x=(e.parse||vt)(w);if(x===null)return n&&r(null),null;if(Se(x)){const te=ne(x),{precision:xe}=e;if(xe!==void 0&&xe<te&&!i)return!1;let A=Number.parseFloat((x+t).toFixed(xe??me(x)));if(Se(A)){const{value:ye}=re,{value:ke}=ue;if(ye!==null&&A>ye){if(!n||h)return!1;A=ye}if(ke!==null&&A<ke){if(!n||h)return!1;A=ke}return e.validator&&!e.validator(A)?!1:(n&&r(A),A)}}return!1},F=Y(()=>s({offset:0,doUpdateIfValid:!1,isInputing:!1,fixPrecision:!1})===!1),V=Y(()=>{const{value:t}=B;if(e.validator&&t===null)return!1;const{value:n}=Z;return s({offset:-n,doUpdateIfValid:!1,isInputing:!1,fixPrecision:!1})!==!1}),H=Y(()=>{const{value:t}=B;if(e.validator&&t===null)return!1;const{value:n}=Z;return s({offset:+n,doUpdateIfValid:!1,isInputing:!1,fixPrecision:!1})!==!1});function ie(t){const{onFocus:n}=e,{nTriggerFormFocus:i}=y;n&&D(n,t),i()}function ve(t){var w,x;if(t.target===((w=g.value)==null?void 0:w.wrapperElRef))return;const n=s({offset:0,doUpdateIfValid:!0,isInputing:!1,fixPrecision:!0});if(n!==!1){const te=(x=g.value)==null?void 0:x.inputElRef;te&&(te.value=String(n||"")),B.value===n&&p()}else p();const{onBlur:i}=e,{nTriggerFormBlur:h}=y;i&&D(i,t),h(),it(()=>{p()})}function pe(t){const{onClear:n}=e;n&&D(n,t)}function ae(){const{value:t}=H;if(!t){X();return}const{value:n}=B;if(n===null)e.validator||r(de());else{const{value:i}=Z;s({offset:i,doUpdateIfValid:!0,isInputing:!1,fixPrecision:!0})}}function oe(){const{value:t}=V;if(!t){G();return}const{value:n}=B;if(n===null)e.validator||r(de());else{const{value:i}=Z;s({offset:-i,doUpdateIfValid:!0,isInputing:!1,fixPrecision:!0})}}const S=ie,we=ve;function de(){if(e.validator)return null;const{value:t}=ue,{value:n}=re;return t!==null?Math.max(0,t):n!==null?Math.min(0,n):0}function R(t){pe(t),r(null)}function K(t){var n,i,h;(n=v.value)!=null&&n.$el.contains(t.target)&&t.preventDefault(),(i=l.value)!=null&&i.$el.contains(t.target)&&t.preventDefault(),(h=g.value)==null||h.activate()}let j=null,W=null,ee=null;function G(){ee&&(window.clearTimeout(ee),ee=null),j&&(window.clearInterval(j),j=null)}let O=null;function X(){O&&(window.clearTimeout(O),O=null),W&&(window.clearInterval(W),W=null)}function He(){G(),ee=window.setTimeout(()=>{j=window.setInterval(()=>{oe()},ze)},Ne),Ce("mouseup",document,G,{once:!0})}function Ke(){X(),O=window.setTimeout(()=>{W=window.setInterval(()=>{ae()},ze)},Ne),Ce("mouseup",document,X,{once:!0})}const je=()=>{W||ae()},We=()=>{j||oe()};function Ge(t){var n,i;if(t.key==="Enter"){if(t.target===((n=g.value)==null?void 0:n.wrapperElRef))return;s({offset:0,doUpdateIfValid:!0,isInputing:!1,fixPrecision:!0})!==!1&&((i=g.value)==null||i.deactivate())}else if(t.key==="ArrowUp"){if(!H.value||e.keyboard.ArrowUp===!1)return;t.preventDefault(),s({offset:0,doUpdateIfValid:!0,isInputing:!1,fixPrecision:!0})!==!1&&ae()}else if(t.key==="ArrowDown"){if(!V.value||e.keyboard.ArrowDown===!1)return;t.preventDefault(),s({offset:0,doUpdateIfValid:!0,isInputing:!1,fixPrecision:!0})!==!1&&oe()}}function Xe(t){_.value=t,e.updateValueOnInput&&!e.format&&!e.parse&&e.precision===void 0&&s({offset:0,doUpdateIfValid:!0,isInputing:!0,fixPrecision:!1})}tt(B,()=>{p()});const Ye={focus:()=>{var t;return(t=g.value)==null?void 0:t.focus()},blur:()=>{var t;return(t=g.value)==null?void 0:t.blur()},select:()=>{var t;return(t=g.value)==null?void 0:t.select()}},Je=nt("InputNumber",c,m);return{...Ye,rtlEnabled:Je,inputInstRef:g,minusButtonInstRef:l,addButtonInstRef:v,mergedClsPrefix:m,mergedBordered:a,uncontrolledValue:M,mergedValue:B,mergedPlaceholder:ge,displayedValueInvalid:F,mergedSize:L,mergedDisabled:Q,displayedValue:_,addable:H,minusable:V,mergedStatus:I,handleFocus:S,handleBlur:we,handleClear:R,handleMouseDown:K,handleAddClick:je,handleMinusClick:We,handleAddMousedown:Ke,handleMinusMousedown:He,handleKeyDown:Ge,handleUpdateDisplayedValue:Xe,mergedTheme:f,inputThemeOverrides:{paddingSmall:"0 8px 0 10px",paddingMedium:"0 8px 0 12px",paddingLarge:"0 8px 0 14px"},buttonThemeOverrides:se(()=>{const{self:{iconColorDisabled:t}}=f.value,[n,i,h,w]=rt(t);return{textColorTextDisabled:`rgb(${n}, ${i}, ${h})`,opacityDisabled:`${w}`}})}},render(){const{mergedClsPrefix:e,$slots:a}=this,m=()=>(u(),$(_e,{text:!0,disabled:!this.minusable||this.mergedDisabled||this.readonly,focusable:!1,theme:this.mergedTheme.peers.Button,themeOverrides:this.mergedTheme.peerOverrides.Button,builtinThemeOverrides:this.buttonThemeOverrides,onClick:this.handleMinusClick,onMousedown:this.handleMinusMousedown,ref:"minusButtonInstRef"},{icon:()=>Ie(a["minus-icon"],()=>[(u(),$(Me,{clsPrefix:e},{default:()=>(u(),$(ht))},1032,["clsPrefix"]))])},1032,["disabled","theme","themeOverrides","builtinThemeOverrides","onClick","onMousedown"])),c=()=>(u(),$(_e,{text:!0,disabled:!this.addable||this.mergedDisabled||this.readonly,focusable:!1,theme:this.mergedTheme.peers.Button,themeOverrides:this.mergedTheme.peerOverrides.Button,builtinThemeOverrides:this.buttonThemeOverrides,onClick:this.handleAddClick,onMousedown:this.handleAddMousedown,ref:"addButtonInstRef"},{icon:()=>Ie(a["add-icon"],()=>[(u(),$(Me,{clsPrefix:e},{default:()=>(u(),$(ft))},1032,["clsPrefix"]))])},1032,["disabled","theme","themeOverrides","builtinThemeOverrides","onClick","onMousedown"]));return u(),z("div",{class:b([`${e}-input-number`,this.rtlEnabled&&`${e}-input-number--rtl`])},[(u(),$(ct,{ref:"inputInstRef",autofocus:this.autofocus,status:this.mergedStatus,bordered:this.mergedBordered,loading:this.loading,value:this.displayedValue,onUpdateValue:this.handleUpdateDisplayedValue,theme:this.mergedTheme.peers.Input,themeOverrides:this.mergedTheme.peerOverrides.Input,builtinThemeOverrides:this.inputThemeOverrides,size:this.mergedSize,placeholder:this.mergedPlaceholder,disabled:this.mergedDisabled,readonly:this.readonly,round:this.round,textDecoration:this.displayedValueInvalid?"line-through":void 0,onFocus:this.handleFocus,onBlur:this.handleBlur,onKeydown:this.handleKeyDown,onMousedown:this.handleMouseDown,onClear:this.handleClear,clearable:this.clearable,inputProps:this.inputProps,internalLoadingBeforeSuffix:!0},{prefix:()=>{var d;return this.showButton&&this.buttonPlacement==="both"?[m(),N(a.prefix,f=>f?(u(),z("span",{key:1,class:b(`${e}-input-number-prefix`)},[k(()=>f)],2)):null)]:(d=a.prefix)==null?void 0:d.call(a)},suffix:()=>{var d;return this.showButton?[N(a.suffix,f=>f?(u(),z("span",{key:2,class:b(`${e}-input-number-suffix`)},[k(()=>f)],2)):null),this.buttonPlacement==="right"?m():null,c()]:(d=a.suffix)==null?void 0:d.call(a)}},1032,["autofocus","status","bordered","loading","value","onUpdateValue","theme","themeOverrides","builtinThemeOverrides","size","placeholder","disabled","readonly","round","textDecoration","onFocus","onBlur","onKeydown","onMousedown","onClear","clearable","inputProps"]))],2)}});function xt(e){const{primaryColor:a,opacityDisabled:m,borderRadius:c,textColor3:d}=e;return{...at,iconColor:d,textColor:"white",loadingColor:a,opacityDisabled:m,railColor:"rgba(0, 0, 0, .14)",railColorActive:a,buttonBoxShadow:"0 1px 4px 0 rgba(0, 0, 0, 0.3), inset 0 0 1px 0 rgba(0, 0, 0, 0.05)",buttonColor:"#FFF",railBorderRadiusSmall:c,railBorderRadiusMedium:c,railBorderRadiusLarge:c,buttonBorderRadiusSmall:c,buttonBorderRadiusMedium:c,buttonBorderRadiusLarge:c,boxShadowFocus:`0 0 0 2px ${ot(a,{alpha:.2})}`}}const yt={common:Oe,self:xt};var kt=fe("switch",`
 height: var(--n-height);
 min-width: var(--n-width);
 vertical-align: middle;
 user-select: none;
 -webkit-user-select: none;
 display: inline-flex;
 outline: none;
 justify-content: center;
 align-items: center;
`,[o("children-placeholder",`
 height: var(--n-rail-height);
 display: flex;
 flex-direction: column;
 overflow: hidden;
 pointer-events: none;
 visibility: hidden;
 `),o("rail-placeholder",`
 display: flex;
 flex-wrap: none;
 `),o("button-placeholder",`
 width: calc(1.75 * var(--n-rail-height));
 height: var(--n-rail-height);
 `),fe("base-loading",`
 position: absolute;
 top: 50%;
 left: 50%;
 transform: translateX(-50%) translateY(-50%);
 font-size: calc(var(--n-button-width) - 4px);
 color: var(--n-loading-color);
 transition: color .3s var(--n-bezier);
 `,[Fe({left:"50%",top:"50%",originalTransform:"translateX(-50%) translateY(-50%)"})]),o("checked, unchecked",`
 transition: color .3s var(--n-bezier);
 color: var(--n-text-color);
 box-sizing: border-box;
 position: absolute;
 white-space: nowrap;
 top: 0;
 bottom: 0;
 display: flex;
 align-items: center;
 line-height: 1;
 `),o("checked",`
 right: 0;
 padding-right: calc(1.25 * var(--n-rail-height) - var(--n-offset));
 `),o("unchecked",`
 left: 0;
 justify-content: flex-end;
 padding-left: calc(1.25 * var(--n-rail-height) - var(--n-offset));
 `),ce("&:focus",[o("rail",`
 box-shadow: var(--n-box-shadow-focus);
 `)]),T("round",[o("rail","border-radius: calc(var(--n-rail-height) / 2);",[o("button","border-radius: calc(var(--n-button-height) / 2);")])]),Te("disabled",[Te("icon",[T("rubber-band",[T("pressed",[o("rail",[o("button","max-width: var(--n-button-width-pressed);")])]),o("rail",[ce("&:active",[o("button","max-width: var(--n-button-width-pressed);")])]),T("active",[T("pressed",[o("rail",[o("button","left: calc(100% - var(--n-offset) - var(--n-button-width-pressed));")])]),o("rail",[ce("&:active",[o("button","left: calc(100% - var(--n-offset) - var(--n-button-width-pressed));")])])])])])]),T("active",[o("rail",[o("button","left: calc(100% - var(--n-button-width) - var(--n-offset))")])]),o("rail",`
 overflow: hidden;
 height: var(--n-rail-height);
 min-width: var(--n-rail-width);
 border-radius: var(--n-rail-border-radius);
 cursor: pointer;
 position: relative;
 transition:
 opacity .3s var(--n-bezier),
 background .3s var(--n-bezier),
 box-shadow .3s var(--n-bezier);
 background-color: var(--n-rail-color);
 `,[o("button-icon",`
 color: var(--n-icon-color);
 transition: color .3s var(--n-bezier);
 font-size: calc(var(--n-button-height) - 4px);
 position: absolute;
 left: 0;
 right: 0;
 top: 0;
 bottom: 0;
 display: flex;
 justify-content: center;
 align-items: center;
 line-height: 1;
 `,[Fe()]),o("button",`
 align-items: center; 
 top: var(--n-offset);
 left: var(--n-offset);
 height: var(--n-button-height);
 width: var(--n-button-width-pressed);
 max-width: var(--n-button-width);
 border-radius: var(--n-button-border-radius);
 background-color: var(--n-button-color);
 box-shadow: var(--n-button-box-shadow);
 box-sizing: border-box;
 cursor: inherit;
 content: "";
 position: absolute;
 transition:
 background-color .3s var(--n-bezier),
 left .3s var(--n-bezier),
 opacity .3s var(--n-bezier),
 max-width .3s var(--n-bezier),
 box-shadow .3s var(--n-bezier);
 `)]),T("active",[o("rail","background-color: var(--n-rail-color-active);")]),T("loading",[o("rail",`
 cursor: wait;
 `)]),T("disabled",[o("rail",`
 cursor: not-allowed;
 opacity: .5;
 `)])]);const Bt=["aria-checked","tabindex","onClick","onFocus","onBlur","onKeyup","onKeydown"],Vt={...be.props,size:String,value:{type:[String,Number,Boolean],default:void 0},loading:Boolean,defaultValue:{type:[String,Number,Boolean],default:!1},disabled:{type:Boolean,default:void 0},round:{type:Boolean,default:!0},"onUpdate:value":[Function,Array],onUpdateValue:[Function,Array],checkedValue:{type:[String,Number,Boolean],default:!0},uncheckedValue:{type:[String,Number,Boolean],default:!1},railStyle:Function,rubberBand:{type:Boolean,default:!0},spinProps:Object,onChange:[Function,Array]};let le;var It=he({name:"Switch",props:Vt,slots:Object,setup(e){le===void 0&&(typeof CSS<"u"?typeof CSS.supports<"u"?le=CSS.supports("width","max(1px)"):le=!1:le=!0);const{mergedClsPrefixRef:a,inlineThemeDisabled:m,mergedComponentPropsRef:c}=Ae(e),d=be("Switch","-switch",kt,yt,e,a),f=Ue(e,{mergedSize(r){var F,V;if(e.size!==void 0)return e.size;if(r)return r.mergedSize.value;const s=(V=(F=c==null?void 0:c.value)==null?void 0:F.Switch)==null?void 0:V.size;return s||"medium"}}),{mergedSizeRef:E,mergedDisabledRef:y}=f,L=U(e.defaultValue),Q=Le(e,"value"),I=Ee(Q,L),g=se(()=>I.value===e.checkedValue),l=U(!1),v=U(!1),M=se(()=>{const{railStyle:r}=e;if(r)return r({focused:v.value,checked:g.value})});function q(r){const{"onUpdate:value":s,onChange:F,onUpdateValue:V}=e,{nTriggerFormInput:H,nTriggerFormChange:ie}=f;s&&D(s,r),V&&D(V,r),F&&D(F,r),L.value=r,H(),ie()}function B(){const{nTriggerFormFocus:r}=f;r()}function _(){const{nTriggerFormBlur:r}=f;r()}function ne(){e.loading||y.value||(I.value!==e.checkedValue?q(e.checkedValue):q(e.uncheckedValue))}function me(){v.value=!0,B()}function ge(){v.value=!1,_(),l.value=!1}function Z(r){e.loading||y.value||r.key===" "&&(I.value!==e.checkedValue?q(e.checkedValue):q(e.uncheckedValue),l.value=!1)}function ue(r){e.loading||y.value||r.key===" "&&(r.preventDefault(),l.value=!0)}const re=se(()=>{const{value:r}=E,{self:{opacityDisabled:s,railColor:F,railColorActive:V,buttonBoxShadow:H,buttonColor:ie,boxShadowFocus:ve,loadingColor:pe,textColor:ae,iconColor:oe,[J("buttonHeight",r)]:S,[J("buttonWidth",r)]:we,[J("buttonWidthPressed",r)]:de,[J("railHeight",r)]:R,[J("railWidth",r)]:K,[J("railBorderRadius",r)]:j,[J("buttonBorderRadius",r)]:W},common:{cubicBezierEaseInOut:ee}}=d.value;let G,O,X;return le?(G=`calc((${R} - ${S}) / 2)`,O=`max(${R}, ${S})`,X=`max(${K}, calc(${K} + ${S} - ${R}))`):(G=Ve((P(R)-P(S))/2),O=Ve(Math.max(P(R),P(S))),X=P(R)>P(S)?K:Ve(P(K)+P(S)-P(R))),{"--n-bezier":ee,"--n-button-border-radius":W,"--n-button-box-shadow":H,"--n-button-color":ie,"--n-button-width":we,"--n-button-width-pressed":de,"--n-button-height":S,"--n-height":O,"--n-offset":G,"--n-opacity-disabled":s,"--n-rail-border-radius":j,"--n-rail-color":F,"--n-rail-color-active":V,"--n-rail-height":R,"--n-rail-width":K,"--n-width":X,"--n-box-shadow-focus":ve,"--n-loading-color":pe,"--n-text-color":ae,"--n-icon-color":oe}}),p=m?lt("switch",se(()=>E.value[0]),re,e):void 0;return{handleClick:ne,handleBlur:ge,handleFocus:me,handleKeyup:Z,handleKeydown:ue,mergedRailStyle:M,pressed:l,mergedClsPrefix:a,mergedValue:I,checked:g,mergedDisabled:y,cssVars:m?void 0:re,themeClass:p==null?void 0:p.themeClass,onRender:p==null?void 0:p.onRender}},render(){const{mergedClsPrefix:e,mergedDisabled:a,checked:m,mergedRailStyle:c,onRender:d,$slots:f}=this;d==null||d();const{checked:E,unchecked:y,icon:L,"checked-icon":Q,"unchecked-icon":I}=f,g=!(Be(L)&&Be(Q)&&Be(I));return u(),z("div",{role:"switch","aria-checked":m,class:b([`${e}-switch`,this.themeClass,g&&`${e}-switch--icon`,m&&`${e}-switch--active`,a&&`${e}-switch--disabled`,this.round&&`${e}-switch--round`,this.loading&&`${e}-switch--loading`,this.pressed&&`${e}-switch--pressed`,this.rubberBand&&`${e}-switch--rubber-band`]),tabindex:this.mergedDisabled?void 0:0,style:Pe(this.cssVars),onClick:this.handleClick,onFocus:this.handleFocus,onBlur:this.handleBlur,onKeyup:this.handleKeyup,onKeydown:this.handleKeydown},[C("div",{class:b(`${e}-switch__rail`),"aria-hidden":"true",style:Pe(c)},[k(()=>N(E,l=>N(y,v=>l||v?(u(),z("div",{key:4,"aria-hidden":!0,class:b(`${e}-switch__children-placeholder`)},[C("div",{class:b(`${e}-switch__rail-placeholder`)},[C("div",{class:b(`${e}-switch__button-placeholder`)},null,2),k(()=>l)],2),C("div",{class:b(`${e}-switch__rail-placeholder`)},[C("div",{class:b(`${e}-switch__button-placeholder`)},null,2),k(()=>v)],2)],2)):null))),C("div",{class:b(`${e}-switch__button`)},[k(()=>N(L,l=>N(Q,v=>N(I,M=>(u(),$(dt,null,{default:()=>this.loading?(u(),$(st,ut({key:"loading",clsPrefix:e,strokeWidth:20},this.spinProps),null,16,["clsPrefix"])):this.checked&&(v||l)?(u(),z("div",{class:b(`${e}-switch__button-icon`),key:v?"checked-icon":"icon"},[k(()=>v||l)],2)):!this.checked&&(M||l)?(u(),z("div",{class:b(`${e}-switch__button-icon`),key:M?"unchecked-icon":"icon"},[k(()=>M||l)],2)):null},1024)))))),k(()=>N(E,l=>l&&(u(),z("div",{key:"checked",class:b(`${e}-switch__checked`)},[k(()=>l)],2)))),k(()=>N(y,l=>l&&(u(),z("div",{key:"unchecked",class:b(`${e}-switch__unchecked`)},[k(()=>l)],2))))],2)],6)],46,Bt)}});export{ft as A,Ct as I,It as S};
