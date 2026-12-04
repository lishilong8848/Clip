import{cF as ve,bp as ge,bY as we,bL as X,bM as i,dA as q,bJ as L,bN as s,bO as G,cD as me,hF as Q,dZ as O,ff as b,ce as C,cb as _,eL as l,eC as n,eK as H,he as pe,hl as ye,fQ as U,hu as xe,hG as ke,gV as Se,c6 as D,ci as k,fE as j,cE as c,bR as I,gp as S,cc as J,aq as Be,eb as Ce,a8 as _e}from"./part-v2-B7CS2YF1.js";function $e(e){const{primaryColor:d,opacityDisabled:f,borderRadius:o,textColor3:v}=e;return{...ge,iconColor:v,textColor:"white",loadingColor:d,opacityDisabled:f,railColor:"rgba(0, 0, 0, .14)",railColorActive:d,buttonBoxShadow:"0 1px 4px 0 rgba(0, 0, 0, 0.3), inset 0 0 1px 0 rgba(0, 0, 0, 0.05)",buttonColor:"#FFF",railBorderRadiusSmall:o,railBorderRadiusMedium:o,railBorderRadiusLarge:o,buttonBorderRadiusSmall:o,buttonBorderRadiusMedium:o,buttonBorderRadiusLarge:o,boxShadowFocus:`0 0 0 2px ${we(d,{alpha:.2})}`}}const ze={common:ve,self:$e};var Re=X("switch",`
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
 `),X("base-loading",`
 position: absolute;
 top: 50%;
 left: 50%;
 transform: translateX(-50%) translateY(-50%);
 font-size: calc(var(--n-button-width) - 4px);
 color: var(--n-loading-color);
 transition: color .3s var(--n-bezier);
 `,[q({left:"50%",top:"50%",originalTransform:"translateX(-50%) translateY(-50%)"})]),i("checked, unchecked",`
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
 `),L("&:focus",[i("rail",`
 box-shadow: var(--n-box-shadow-focus);
 `)]),s("round",[i("rail","border-radius: calc(var(--n-rail-height) / 2);",[i("button","border-radius: calc(var(--n-button-height) / 2);")])]),G("disabled",[G("icon",[s("rubber-band",[s("pressed",[i("rail",[i("button","max-width: var(--n-button-width-pressed);")])]),i("rail",[L("&:active",[i("button","max-width: var(--n-button-width-pressed);")])]),s("active",[s("pressed",[i("rail",[i("button","left: calc(100% - var(--n-offset) - var(--n-button-width-pressed));")])]),i("rail",[L("&:active",[i("button","left: calc(100% - var(--n-offset) - var(--n-button-width-pressed));")])])])])])]),s("active",[i("rail",[i("button","left: calc(100% - var(--n-button-width) - var(--n-offset))")])]),i("rail",`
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
 `,[q()]),i("button",`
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
 `)])]);const Ve=["aria-checked","tabindex","onClick","onFocus","onBlur","onKeyup","onKeydown"],Fe={...Q.props,size:String,value:{type:[String,Number,Boolean],default:void 0},loading:Boolean,defaultValue:{type:[String,Number,Boolean],default:!1},disabled:{type:Boolean,default:void 0},round:{type:Boolean,default:!0},"onUpdate:value":[Function,Array],onUpdateValue:[Function,Array],checkedValue:{type:[String,Number,Boolean],default:!0},uncheckedValue:{type:[String,Number,Boolean],default:!1},railStyle:Function,rubberBand:{type:Boolean,default:!0},spinProps:Object,onChange:[Function,Array]};let F;var Pe=me({name:"Switch",props:Fe,slots:Object,setup(e){F===void 0&&(typeof CSS<"u"?typeof CSS.supports<"u"?F=CSS.supports("width","max(1px)"):F=!1:F=!0);const{mergedClsPrefixRef:d,inlineThemeDisabled:f,mergedComponentPropsRef:o}=pe(e),v=Q("Switch","-switch",Re,ze,e,d),g=ye(e,{mergedSize(t){var y,x;if(e.size!==void 0)return e.size;if(t)return t.mergedSize.value;const p=(x=(y=o==null?void 0:o.value)==null?void 0:y.Switch)==null?void 0:x.size;return p||"medium"}}),{mergedSizeRef:$,mergedDisabledRef:w}=g,z=U(e.defaultValue),K=Se(e,"value"),m=xe(K,z),P=D(()=>m.value===e.checkedValue),a=U(!1),r=U(!1),R=D(()=>{const{railStyle:t}=e;if(t)return t({focused:r.value,checked:P.value})});function T(t){const{"onUpdate:value":p,onChange:y,onUpdateValue:x}=e,{nTriggerFormInput:M,nTriggerFormChange:W}=g;p&&I(p,t),x&&I(x,t),y&&I(y,t),z.value=t,M(),W()}function Z(){const{nTriggerFormFocus:t}=g;t()}function ee(){const{nTriggerFormBlur:t}=g;t()}function te(){e.loading||w.value||(m.value!==e.checkedValue?T(e.checkedValue):T(e.uncheckedValue))}function ie(){r.value=!0,Z()}function ae(){r.value=!1,ee(),a.value=!1}function oe(t){e.loading||w.value||t.key===" "&&(m.value!==e.checkedValue?T(e.checkedValue):T(e.uncheckedValue),a.value=!1)}function ne(t){e.loading||w.value||t.key===" "&&(t.preventDefault(),a.value=!0)}const Y=D(()=>{const{value:t}=$,{self:{opacityDisabled:p,railColor:y,railColorActive:x,buttonBoxShadow:M,buttonColor:W,boxShadowFocus:re,loadingColor:le,textColor:se,iconColor:ce,[k("buttonHeight",t)]:u,[k("buttonWidth",t)]:de,[k("buttonWidthPressed",t)]:ue,[k("railHeight",t)]:h,[k("railWidth",t)]:V,[k("railBorderRadius",t)]:he,[k("buttonBorderRadius",t)]:be},common:{cubicBezierEaseInOut:fe}}=v.value;let N,A,E;return F?(N=`calc((${h} - ${u}) / 2)`,A=`max(${h}, ${u})`,E=`max(${V}, calc(${V} + ${u} - ${h}))`):(N=j((c(h)-c(u))/2),A=j(Math.max(c(h),c(u))),E=c(h)>c(u)?V:j(c(V)+c(u)-c(h))),{"--n-bezier":fe,"--n-button-border-radius":be,"--n-button-box-shadow":M,"--n-button-color":W,"--n-button-width":de,"--n-button-width-pressed":ue,"--n-button-height":u,"--n-height":A,"--n-offset":N,"--n-opacity-disabled":p,"--n-rail-border-radius":he,"--n-rail-color":y,"--n-rail-color-active":x,"--n-rail-height":h,"--n-rail-width":V,"--n-width":E,"--n-box-shadow-focus":re,"--n-loading-color":le,"--n-text-color":se,"--n-icon-color":ce}}),B=f?ke("switch",D(()=>$.value[0]),Y,e):void 0;return{handleClick:te,handleBlur:ae,handleFocus:ie,handleKeyup:oe,handleKeydown:ne,mergedRailStyle:R,pressed:a,mergedClsPrefix:d,mergedValue:m,checked:P,mergedDisabled:w,cssVars:f?void 0:Y,themeClass:B==null?void 0:B.themeClass,onRender:B==null?void 0:B.onRender}},render(){const{mergedClsPrefix:e,mergedDisabled:d,checked:f,mergedRailStyle:o,onRender:v,$slots:g}=this;v==null||v();const{checked:$,unchecked:w,icon:z,"checked-icon":K,"unchecked-icon":m}=g,P=!(O(z)&&O(K)&&O(m));return b(),C("div",{role:"switch","aria-checked":f,class:n([`${e}-switch`,this.themeClass,P&&`${e}-switch--icon`,f&&`${e}-switch--active`,d&&`${e}-switch--disabled`,this.round&&`${e}-switch--round`,this.loading&&`${e}-switch--loading`,this.pressed&&`${e}-switch--pressed`,this.rubberBand&&`${e}-switch--rubber-band`]),tabindex:this.mergedDisabled?void 0:0,style:H(this.cssVars),onClick:this.handleClick,onFocus:this.handleFocus,onBlur:this.handleBlur,onKeyup:this.handleKeyup,onKeydown:this.handleKeydown},[_("div",{class:n(`${e}-switch__rail`),"aria-hidden":"true",style:H(o)},[l(()=>S($,a=>S(w,r=>a||r?(b(),C("div",{key:4,"aria-hidden":!0,class:n(`${e}-switch__children-placeholder`)},[_("div",{class:n(`${e}-switch__rail-placeholder`)},[_("div",{class:n(`${e}-switch__button-placeholder`)},null,2),l(()=>a)],2),_("div",{class:n(`${e}-switch__rail-placeholder`)},[_("div",{class:n(`${e}-switch__button-placeholder`)},null,2),l(()=>r)],2)],2)):null))),_("div",{class:n(`${e}-switch__button`)},[l(()=>S(z,a=>S(K,r=>S(m,R=>(b(),J(_e,null,{default:()=>this.loading?(b(),J(Be,Ce({key:"loading",clsPrefix:e,strokeWidth:20},this.spinProps),null,16,["clsPrefix"])):this.checked&&(r||a)?(b(),C("div",{class:n(`${e}-switch__button-icon`),key:r?"checked-icon":"icon"},[l(()=>r||a)],2)):!this.checked&&(R||a)?(b(),C("div",{class:n(`${e}-switch__button-icon`),key:R?"unchecked-icon":"icon"},[l(()=>R||a)],2)):null},1024)))))),l(()=>S($,a=>a&&(b(),C("div",{key:"checked",class:n(`${e}-switch__checked`)},[l(()=>a)],2)))),l(()=>S(w,a=>a&&(b(),C("div",{key:"unchecked",class:n(`${e}-switch__unchecked`)},[l(()=>a)],2))))],2)],6)],46,Ve)}});export{Pe as S};
