import{cL as ve,bu as ge,c1 as we,bQ as H,bR as i,dE as X,bO as j,bS as s,bT as Y,cJ as me,hF as q,e1 as A,fi as b,ck as C,ch as _,eP as l,eG as r,eO as J,hf as pe,hm as ye,fS as E,hv as xe,hG as ke,gW as Se,cb as W,co as k,fH as L,cK as c,bW as I,gr as S,ci as Q,ar as Be,ef as Ce,a9 as _e}from"./part-v2-CdbFXWzS.js";function $e(e){const{primaryColor:d,opacityDisabled:f,borderRadius:a,textColor3:v}=e;return{...ge,iconColor:v,textColor:"white",loadingColor:d,opacityDisabled:f,railColor:"rgba(0, 0, 0, .14)",railColorActive:d,buttonBoxShadow:"0 1px 4px 0 rgba(0, 0, 0, 0.3), inset 0 0 1px 0 rgba(0, 0, 0, 0.05)",buttonColor:"#FFF",railBorderRadiusSmall:a,railBorderRadiusMedium:a,railBorderRadiusLarge:a,buttonBorderRadiusSmall:a,buttonBorderRadiusMedium:a,buttonBorderRadiusLarge:a,boxShadowFocus:`0 0 0 2px ${we(d,{alpha:.2})}`}}const ze={common:ve,self:$e};var Re=H("switch",`
 height: var(--n-height);
 min-width: var(--n-width);
 vertical-align: middle;
 user-select: none;
 -webkit-user-select: none;
 display: inline-flex;
 outline: none;
 justify-content: center;
 align-items: center;
`,[i("children-placeholder",`
 height: var(--n-rail-height);
 display: flex;
 flex-direction: column;
 overflow: hidden;
 pointer-events: none;
 visibility: hidden;
 `),i("rail-placeholder",`
 display: flex;
 flex-wrap: none;
 `),i("button-placeholder",`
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
 `,[X({left:"50%",top:"50%",originalTransform:"translateX(-50%) translateY(-50%)"})]),i("checked, unchecked",`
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
 `),i("checked",`
 right: 0;
 padding-right: calc(1.25 * var(--n-rail-height) - var(--n-offset));
 `),i("unchecked",`
 left: 0;
 justify-content: flex-end;
 padding-left: calc(1.25 * var(--n-rail-height) - var(--n-offset));
 `),j("&:focus",[i("rail",`
 box-shadow: var(--n-box-shadow-focus);
 `)]),s("round",[i("rail","border-radius: calc(var(--n-rail-height) / 2);",[i("button","border-radius: calc(var(--n-button-height) / 2);")])]),Y("disabled",[Y("icon",[s("rubber-band",[s("pressed",[i("rail",[i("button","max-width: var(--n-button-width-pressed);")])]),i("rail",[j("&:active",[i("button","max-width: var(--n-button-width-pressed);")])]),s("active",[s("pressed",[i("rail",[i("button","left: calc(100% - var(--n-offset) - var(--n-button-width-pressed));")])]),i("rail",[j("&:active",[i("button","left: calc(100% - var(--n-offset) - var(--n-button-width-pressed));")])])])])])]),s("active",[i("rail",[i("button","left: calc(100% - var(--n-button-width) - var(--n-offset))")])]),i("rail",`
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
 `,[i("button-icon",`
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
 `,[X()]),i("button",`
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
 `)]),s("active",[i("rail","background-color: var(--n-rail-color-active);")]),s("loading",[i("rail",`
 cursor: wait;
 `)]),s("disabled",[i("rail",`
 cursor: not-allowed;
 opacity: .5;
 `)])]);const Ve=["aria-checked","tabindex","onClick","onFocus","onBlur","onKeyup","onKeydown"],Fe={...q.props,size:String,value:{type:[String,Number,Boolean],default:void 0},loading:Boolean,defaultValue:{type:[String,Number,Boolean],default:!1},disabled:{type:Boolean,default:void 0},round:{type:Boolean,default:!0},"onUpdate:value":[Function,Array],onUpdateValue:[Function,Array],checkedValue:{type:[String,Number,Boolean],default:!0},uncheckedValue:{type:[String,Number,Boolean],default:!1},railStyle:Function,rubberBand:{type:Boolean,default:!0},spinProps:Object,onChange:[Function,Array]};let F;var Te=me({name:"Switch",props:Fe,slots:Object,setup(e){F===void 0&&(typeof CSS<"u"?typeof CSS.supports<"u"?F=CSS.supports("width","max(1px)"):F=!1:F=!0);const{mergedClsPrefixRef:d,inlineThemeDisabled:f,mergedComponentPropsRef:a}=pe(e),v=q("Switch","-switch",Re,ze,e,d),g=ye(e,{mergedSize(t){var y,x;if(e.size!==void 0)return e.size;if(t)return t.mergedSize.value;const p=(x=(y=a==null?void 0:a.value)==null?void 0:y.Switch)==null?void 0:x.size;return p||"medium"}}),{mergedSizeRef:$,mergedDisabledRef:w}=g,z=E(e.defaultValue),P=Se(e,"value"),m=xe(P,z),T=W(()=>m.value===e.checkedValue),o=E(!1),n=E(!1),R=W(()=>{const{railStyle:t}=e;if(t)return t({focused:n.value,checked:T.value})});function K(t){const{"onUpdate:value":p,onChange:y,onUpdateValue:x}=e,{nTriggerFormInput:D,nTriggerFormChange:M}=g;p&&I(p,t),x&&I(x,t),y&&I(y,t),z.value=t,D(),M()}function Z(){const{nTriggerFormFocus:t}=g;t()}function ee(){const{nTriggerFormBlur:t}=g;t()}function te(){e.loading||w.value||(m.value!==e.checkedValue?K(e.checkedValue):K(e.uncheckedValue))}function ie(){n.value=!0,Z()}function oe(){n.value=!1,ee(),o.value=!1}function ae(t){e.loading||w.value||t.key===" "&&(m.value!==e.checkedValue?K(e.checkedValue):K(e.uncheckedValue),o.value=!1)}function re(t){e.loading||w.value||t.key===" "&&(t.preventDefault(),o.value=!0)}const G=W(()=>{const{value:t}=$,{self:{opacityDisabled:p,railColor:y,railColorActive:x,buttonBoxShadow:D,buttonColor:M,boxShadowFocus:ne,loadingColor:le,textColor:se,iconColor:ce,[k("buttonHeight",t)]:u,[k("buttonWidth",t)]:de,[k("buttonWidthPressed",t)]:ue,[k("railHeight",t)]:h,[k("railWidth",t)]:V,[k("railBorderRadius",t)]:he,[k("buttonBorderRadius",t)]:be},common:{cubicBezierEaseInOut:fe}}=v.value;let O,N,U;return F?(O=`calc((${h} - ${u}) / 2)`,N=`max(${h}, ${u})`,U=`max(${V}, calc(${V} + ${u} - ${h}))`):(O=L((c(h)-c(u))/2),N=L(Math.max(c(h),c(u))),U=c(h)>c(u)?V:L(c(V)+c(u)-c(h))),{"--n-bezier":fe,"--n-button-border-radius":be,"--n-button-box-shadow":D,"--n-button-color":M,"--n-button-width":de,"--n-button-width-pressed":ue,"--n-button-height":u,"--n-height":N,"--n-offset":O,"--n-opacity-disabled":p,"--n-rail-border-radius":he,"--n-rail-color":y,"--n-rail-color-active":x,"--n-rail-height":h,"--n-rail-width":V,"--n-width":U,"--n-box-shadow-focus":ne,"--n-loading-color":le,"--n-text-color":se,"--n-icon-color":ce}}),B=f?ke("switch",W(()=>$.value[0]),G,e):void 0;return{handleClick:te,handleBlur:oe,handleFocus:ie,handleKeyup:ae,handleKeydown:re,mergedRailStyle:R,pressed:o,mergedClsPrefix:d,mergedValue:m,checked:T,mergedDisabled:w,cssVars:f?void 0:G,themeClass:B==null?void 0:B.themeClass,onRender:B==null?void 0:B.onRender}},render(){const{mergedClsPrefix:e,mergedDisabled:d,checked:f,mergedRailStyle:a,onRender:v,$slots:g}=this;v==null||v();const{checked:$,unchecked:w,icon:z,"checked-icon":P,"unchecked-icon":m}=g,T=!(A(z)&&A(P)&&A(m));return b(),C("div",{role:"switch","aria-checked":f,class:r([`${e}-switch`,this.themeClass,T&&`${e}-switch--icon`,f&&`${e}-switch--active`,d&&`${e}-switch--disabled`,this.round&&`${e}-switch--round`,this.loading&&`${e}-switch--loading`,this.pressed&&`${e}-switch--pressed`,this.rubberBand&&`${e}-switch--rubber-band`]),tabindex:this.mergedDisabled?void 0:0,style:J(this.cssVars),onClick:this.handleClick,onFocus:this.handleFocus,onBlur:this.handleBlur,onKeyup:this.handleKeyup,onKeydown:this.handleKeydown},[_("div",{class:r(`${e}-switch__rail`),"aria-hidden":"true",style:J(a)},[l(()=>S($,o=>S(w,n=>o||n?(b(),C("div",{key:4,"aria-hidden":!0,class:r(`${e}-switch__children-placeholder`)},[_("div",{class:r(`${e}-switch__rail-placeholder`)},[_("div",{class:r(`${e}-switch__button-placeholder`)},null,2),l(()=>o)],2),_("div",{class:r(`${e}-switch__rail-placeholder`)},[_("div",{class:r(`${e}-switch__button-placeholder`)},null,2),l(()=>n)],2)],2)):null))),_("div",{class:r(`${e}-switch__button`)},[l(()=>S(z,o=>S(P,n=>S(m,R=>(b(),Q(_e,null,{default:()=>this.loading?(b(),Q(Be,Ce({key:"loading",clsPrefix:e,strokeWidth:20},this.spinProps),null,16,["clsPrefix"])):this.checked&&(n||o)?(b(),C("div",{class:r(`${e}-switch__button-icon`),key:n?"checked-icon":"icon"},[l(()=>n||o)],2)):!this.checked&&(R||o)?(b(),C("div",{class:r(`${e}-switch__button-icon`),key:R?"unchecked-icon":"icon"},[l(()=>R||o)],2)):null},1024)))))),l(()=>S($,o=>o&&(b(),C("div",{key:"checked",class:r(`${e}-switch__checked`)},[l(()=>o)],2)))),l(()=>S(w,o=>o&&(b(),C("div",{key:"unchecked",class:r(`${e}-switch__unchecked`)},[l(()=>o)],2))))],2)],6)],46,Ve)}});export{Te as S};
