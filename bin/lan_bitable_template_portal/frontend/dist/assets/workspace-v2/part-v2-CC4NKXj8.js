import{cE as ve,bo as ge,bX as we,bK as H,bL as o,dA as Y,bI as U,bM as s,bN as Q,cC as me,hH as G,dZ as j,fi as b,cd as C,ca as _,eM as l,eD as n,eL as Z,hg as pe,hn as ye,fT as E,hw as xe,hI as ke,gX as Se,c5 as P,ch as k,fH as I,cD as c,bQ as O,gs as S,cb as q,ao as Be,ec as Ce,a7 as _e}from"./part-v2-vdtZAhnr.js";function $e(e){const{primaryColor:d,opacityDisabled:f,borderRadius:i,textColor3:v}=e;return{...ge,iconColor:v,textColor:"white",loadingColor:d,opacityDisabled:f,railColor:"rgba(0, 0, 0, .14)",railColorActive:d,buttonBoxShadow:"0 1px 4px 0 rgba(0, 0, 0, 0.3), inset 0 0 1px 0 rgba(0, 0, 0, 0.05)",buttonColor:"#FFF",railBorderRadiusSmall:i,railBorderRadiusMedium:i,railBorderRadiusLarge:i,buttonBorderRadiusSmall:i,buttonBorderRadiusMedium:i,buttonBorderRadiusLarge:i,boxShadowFocus:`0 0 0 2px ${we(d,{alpha:.2})}`}}const ze={common:ve,self:$e};var Re=H("switch",`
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
 `),H("base-loading",`
 position: absolute;
 top: 50%;
 left: 50%;
 transform: translateX(-50%) translateY(-50%);
 font-size: calc(var(--n-button-width) - 4px);
 color: var(--n-loading-color);
 transition: color .3s var(--n-bezier);
 `,[Y({left:"50%",top:"50%",originalTransform:"translateX(-50%) translateY(-50%)"})]),o("checked, unchecked",`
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
 `),U("&:focus",[o("rail",`
 box-shadow: var(--n-box-shadow-focus);
 `)]),s("round",[o("rail","border-radius: calc(var(--n-rail-height) / 2);",[o("button","border-radius: calc(var(--n-button-height) / 2);")])]),Q("disabled",[Q("icon",[s("rubber-band",[s("pressed",[o("rail",[o("button","max-width: var(--n-button-width-pressed);")])]),o("rail",[U("&:active",[o("button","max-width: var(--n-button-width-pressed);")])]),s("active",[s("pressed",[o("rail",[o("button","left: calc(100% - var(--n-offset) - var(--n-button-width-pressed));")])]),o("rail",[U("&:active",[o("button","left: calc(100% - var(--n-offset) - var(--n-button-width-pressed));")])])])])])]),s("active",[o("rail",[o("button","left: calc(100% - var(--n-button-width) - var(--n-offset))")])]),o("rail",`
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
 `,[Y()]),o("button",`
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
 `)]),s("active",[o("rail","background-color: var(--n-rail-color-active);")]),s("loading",[o("rail",`
 cursor: wait;
 `)]),s("disabled",[o("rail",`
 cursor: not-allowed;
 opacity: .5;
 `)])]);const Ve=["aria-checked","tabindex","onClick","onFocus","onBlur","onKeyup","onKeydown"],Fe={...G.props,size:String,value:{type:[String,Number,Boolean],default:void 0},loading:Boolean,defaultValue:{type:[String,Number,Boolean],default:!1},disabled:{type:Boolean,default:void 0},round:{type:Boolean,default:!0},"onUpdate:value":[Function,Array],onUpdateValue:[Function,Array],checkedValue:{type:[String,Number,Boolean],default:!0},uncheckedValue:{type:[String,Number,Boolean],default:!1},railStyle:Function,rubberBand:{type:Boolean,default:!0},spinProps:Object,onChange:[Function,Array]};let F;var De=me({name:"Switch",props:Fe,slots:Object,setup(e){F===void 0&&(typeof CSS<"u"?typeof CSS.supports<"u"?F=CSS.supports("width","max(1px)"):F=!1:F=!0);const{mergedClsPrefixRef:d,inlineThemeDisabled:f,mergedComponentPropsRef:i}=pe(e),v=G("Switch","-switch",Re,ze,e,d),g=ye(e,{mergedSize(t){var y,x;if(e.size!==void 0)return e.size;if(t)return t.mergedSize.value;const p=(x=(y=i==null?void 0:i.value)==null?void 0:y.Switch)==null?void 0:x.size;return p||"medium"}}),{mergedSizeRef:$,mergedDisabledRef:w}=g,z=E(e.defaultValue),T=Se(e,"value"),m=xe(T,z),D=P(()=>m.value===e.checkedValue),a=E(!1),r=E(!1),R=P(()=>{const{railStyle:t}=e;if(t)return t({focused:r.value,checked:D.value})});function K(t){const{"onUpdate:value":p,onChange:y,onUpdateValue:x}=e,{nTriggerFormInput:M,nTriggerFormChange:W}=g;p&&O(p,t),x&&O(x,t),y&&O(y,t),z.value=t,M(),W()}function J(){const{nTriggerFormFocus:t}=g;t()}function ee(){const{nTriggerFormBlur:t}=g;t()}function te(){e.loading||w.value||(m.value!==e.checkedValue?K(e.checkedValue):K(e.uncheckedValue))}function oe(){r.value=!0,J()}function ae(){r.value=!1,ee(),a.value=!1}function ie(t){e.loading||w.value||t.key===" "&&(m.value!==e.checkedValue?K(e.checkedValue):K(e.uncheckedValue),a.value=!1)}function ne(t){e.loading||w.value||t.key===" "&&(t.preventDefault(),a.value=!0)}const X=P(()=>{const{value:t}=$,{self:{opacityDisabled:p,railColor:y,railColorActive:x,buttonBoxShadow:M,buttonColor:W,boxShadowFocus:re,loadingColor:le,textColor:se,iconColor:ce,[k("buttonHeight",t)]:u,[k("buttonWidth",t)]:de,[k("buttonWidthPressed",t)]:ue,[k("railHeight",t)]:h,[k("railWidth",t)]:V,[k("railBorderRadius",t)]:he,[k("buttonBorderRadius",t)]:be},common:{cubicBezierEaseInOut:fe}}=v.value;let N,A,L;return F?(N=`calc((${h} - ${u}) / 2)`,A=`max(${h}, ${u})`,L=`max(${V}, calc(${V} + ${u} - ${h}))`):(N=I((c(h)-c(u))/2),A=I(Math.max(c(h),c(u))),L=c(h)>c(u)?V:I(c(V)+c(u)-c(h))),{"--n-bezier":fe,"--n-button-border-radius":be,"--n-button-box-shadow":M,"--n-button-color":W,"--n-button-width":de,"--n-button-width-pressed":ue,"--n-button-height":u,"--n-height":A,"--n-offset":N,"--n-opacity-disabled":p,"--n-rail-border-radius":he,"--n-rail-color":y,"--n-rail-color-active":x,"--n-rail-height":h,"--n-rail-width":V,"--n-width":L,"--n-box-shadow-focus":re,"--n-loading-color":le,"--n-text-color":se,"--n-icon-color":ce}}),B=f?ke("switch",P(()=>$.value[0]),X,e):void 0;return{handleClick:te,handleBlur:ae,handleFocus:oe,handleKeyup:ie,handleKeydown:ne,mergedRailStyle:R,pressed:a,mergedClsPrefix:d,mergedValue:m,checked:D,mergedDisabled:w,cssVars:f?void 0:X,themeClass:B==null?void 0:B.themeClass,onRender:B==null?void 0:B.onRender}},render(){const{mergedClsPrefix:e,mergedDisabled:d,checked:f,mergedRailStyle:i,onRender:v,$slots:g}=this;v==null||v();const{checked:$,unchecked:w,icon:z,"checked-icon":T,"unchecked-icon":m}=g,D=!(j(z)&&j(T)&&j(m));return b(),C("div",{role:"switch","aria-checked":f,class:n([`${e}-switch`,this.themeClass,D&&`${e}-switch--icon`,f&&`${e}-switch--active`,d&&`${e}-switch--disabled`,this.round&&`${e}-switch--round`,this.loading&&`${e}-switch--loading`,this.pressed&&`${e}-switch--pressed`,this.rubberBand&&`${e}-switch--rubber-band`]),tabindex:this.mergedDisabled?void 0:0,style:Z(this.cssVars),onClick:this.handleClick,onFocus:this.handleFocus,onBlur:this.handleBlur,onKeyup:this.handleKeyup,onKeydown:this.handleKeydown},[_("div",{class:n(`${e}-switch__rail`),"aria-hidden":"true",style:Z(i)},[l(()=>S($,a=>S(w,r=>a||r?(b(),C("div",{key:4,"aria-hidden":!0,class:n(`${e}-switch__children-placeholder`)},[_("div",{class:n(`${e}-switch__rail-placeholder`)},[_("div",{class:n(`${e}-switch__button-placeholder`)},null,2),l(()=>a)],2),_("div",{class:n(`${e}-switch__rail-placeholder`)},[_("div",{class:n(`${e}-switch__button-placeholder`)},null,2),l(()=>r)],2)],2)):null))),_("div",{class:n(`${e}-switch__button`)},[l(()=>S(z,a=>S(T,r=>S(m,R=>(b(),q(_e,null,{default:()=>this.loading?(b(),q(Be,Ce({key:"loading",clsPrefix:e,strokeWidth:20},this.spinProps),null,16,["clsPrefix"])):this.checked&&(r||a)?(b(),C("div",{class:n(`${e}-switch__button-icon`),key:r?"checked-icon":"icon"},[l(()=>r||a)],2)):!this.checked&&(R||a)?(b(),C("div",{class:n(`${e}-switch__button-icon`),key:R?"unchecked-icon":"icon"},[l(()=>R||a)],2)):null},1024)))))),l(()=>S($,a=>a&&(b(),C("div",{key:"checked",class:n(`${e}-switch__checked`)},[l(()=>a)],2)))),l(()=>S(w,a=>a&&(b(),C("div",{key:"unchecked",class:n(`${e}-switch__unchecked`)},[l(()=>a)],2))))],2)],6)],46,Ve)}});export{De as S};
