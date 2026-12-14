import{b as Fa,c as Y0,d as E,e as $a,f as fh,g as mh,h as ph,i as hh,j as du,k as jc,l as Xc,m as gh,n as fu,o as kh,p as Qc,q as mu,r as vh,s as yh,t as pu,u as bh,v as xh,w as Sh,x as Lh,y as Ch,z as gt}from"./chunks/chunk-MAUTU5AG.mjs";var Ph=Fa(Z=>{"use strict";var Kc=Symbol.for("react.transitional.element"),K0=Symbol.for("react.portal"),Z0=Symbol.for("react.fragment"),J0=Symbol.for("react.strict_mode"),$0=Symbol.for("react.profiler"),eL=Symbol.for("react.consumer"),tL=Symbol.for("react.context"),aL=Symbol.for("react.forward_ref"),oL=Symbol.for("react.suspense"),rL=Symbol.for("react.memo"),Th=Symbol.for("react.lazy"),lL=Symbol.for("react.activity"),Ih=Symbol.iterator;function nL(e){return e===null||typeof e!="object"?null:(e=Ih&&e[Ih]||e["@@iterator"],typeof e=="function"?e:null)}var Eh={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},Dh=Object.assign,Mh={};function el(e,t,a){this.props=e,this.context=t,this.refs=Mh,this.updater=a||Eh}el.prototype.isReactComponent={};el.prototype.setState=function(e,t){if(typeof e!="object"&&typeof e!="function"&&e!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,e,t,"setState")};el.prototype.forceUpdate=function(e){this.updater.enqueueForceUpdate(this,e,"forceUpdate")};function Oh(){}Oh.prototype=el.prototype;function Zc(e,t,a){this.props=e,this.context=t,this.refs=Mh,this.updater=a||Eh}var Jc=Zc.prototype=new Oh;Jc.constructor=Zc;Dh(Jc,el.prototype);Jc.isPureReactComponent=!0;var wh=Array.isArray;function Yc(){}var Ue={H:null,A:null,T:null,S:null},Bh=Object.prototype.hasOwnProperty;function $c(e,t,a){var o=a.ref;return{$$typeof:Kc,type:e,key:t,ref:o!==void 0?o:null,props:a}}function sL(e,t){return $c(e.type,t,e.props)}function ed(e){return typeof e=="object"&&e!==null&&e.$$typeof===Kc}function uL(e){var t={"=":"=0",":":"=2"};return"$"+e.replace(/[=:]/g,function(a){return t[a]})}var Rh=/\/+/g;function Wc(e,t){return typeof e=="object"&&e!==null&&e.key!=null?uL(""+e.key):t.toString(36)}function iL(e){switch(e.status){case"fulfilled":return e.value;case"rejected":throw e.reason;default:switch(typeof e.status=="string"?e.then(Yc,Yc):(e.status="pending",e.then(function(t){e.status==="pending"&&(e.status="fulfilled",e.value=t)},function(t){e.status==="pending"&&(e.status="rejected",e.reason=t)})),e.status){case"fulfilled":return e.value;case"rejected":throw e.reason}}throw e}function $r(e,t,a,o,r){var l=typeof e;(l==="undefined"||l==="boolean")&&(e=null);var n=!1;if(e===null)n=!0;else switch(l){case"bigint":case"string":case"number":n=!0;break;case"object":switch(e.$$typeof){case Kc:case K0:n=!0;break;case Th:return n=e._init,$r(n(e._payload),t,a,o,r)}}if(n)return r=r(e),n=o===""?"."+Wc(e,0):o,wh(r)?(a="",n!=null&&(a=n.replace(Rh,"$&/")+"/"),$r(r,t,a,"",function(i){return i})):r!=null&&(ed(r)&&(r=sL(r,a+(r.key==null||e&&e.key===r.key?"":(""+r.key).replace(Rh,"$&/")+"/")+n)),t.push(r)),1;n=0;var s=o===""?".":o+":";if(wh(e))for(var u=0;u<e.length;u++)o=e[u],l=s+Wc(o,u),n+=$r(o,t,a,l,r);else if(u=nL(e),typeof u=="function")for(e=u.call(e),u=0;!(o=e.next()).done;)o=o.value,l=s+Wc(o,u++),n+=$r(o,t,a,l,r);else if(l==="object"){if(typeof e.then=="function")return $r(iL(e),t,a,o,r);throw t=String(e),Error("Objects are not valid as a React child (found: "+(t==="[object Object]"?"object with keys {"+Object.keys(e).join(", ")+"}":t)+"). If you meant to render a collection of children, use an array instead.")}return n}function hu(e,t,a){if(e==null)return e;var o=[],r=0;return $r(e,o,"","",function(l){return t.call(a,l,r++)}),o}function cL(e){if(e._status===-1){var t=e._result;t=t(),t.then(function(a){(e._status===0||e._status===-1)&&(e._status=1,e._result=a)},function(a){(e._status===0||e._status===-1)&&(e._status=2,e._result=a)}),e._status===-1&&(e._status=0,e._result=t)}if(e._status===1)return e._result.default;throw e._result}var Ah=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},dL={map:hu,forEach:function(e,t,a){hu(e,function(){t.apply(this,arguments)},a)},count:function(e){var t=0;return hu(e,function(){t++}),t},toArray:function(e){return hu(e,function(t){return t})||[]},only:function(e){if(!ed(e))throw Error("React.Children.only expected to receive a single React element child.");return e}};Z.Activity=lL;Z.Children=dL;Z.Component=el;Z.Fragment=Z0;Z.Profiler=$0;Z.PureComponent=Zc;Z.StrictMode=J0;Z.Suspense=oL;Z.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Ue;Z.__COMPILER_RUNTIME={__proto__:null,c:function(e){return Ue.H.useMemoCache(e)}};Z.cache=function(e){return function(){return e.apply(null,arguments)}};Z.cacheSignal=function(){return null};Z.cloneElement=function(e,t,a){if(e==null)throw Error("The argument must be a React element, but you passed "+e+".");var o=Dh({},e.props),r=e.key;if(t!=null)for(l in t.key!==void 0&&(r=""+t.key),t)!Bh.call(t,l)||l==="key"||l==="__self"||l==="__source"||l==="ref"&&t.ref===void 0||(o[l]=t[l]);var l=arguments.length-2;if(l===1)o.children=a;else if(1<l){for(var n=Array(l),s=0;s<l;s++)n[s]=arguments[s+2];o.children=n}return $c(e.type,r,o)};Z.createContext=function(e){return e={$$typeof:tL,_currentValue:e,_currentValue2:e,_threadCount:0,Provider:null,Consumer:null},e.Provider=e,e.Consumer={$$typeof:eL,_context:e},e};Z.createElement=function(e,t,a){var o,r={},l=null;if(t!=null)for(o in t.key!==void 0&&(l=""+t.key),t)Bh.call(t,o)&&o!=="key"&&o!=="__self"&&o!=="__source"&&(r[o]=t[o]);var n=arguments.length-2;if(n===1)r.children=a;else if(1<n){for(var s=Array(n),u=0;u<n;u++)s[u]=arguments[u+2];r.children=s}if(e&&e.defaultProps)for(o in n=e.defaultProps,n)r[o]===void 0&&(r[o]=n[o]);return $c(e,l,r)};Z.createRef=function(){return{current:null}};Z.forwardRef=function(e){return{$$typeof:aL,render:e}};Z.isValidElement=ed;Z.lazy=function(e){return{$$typeof:Th,_payload:{_status:-1,_result:e},_init:cL}};Z.memo=function(e,t){return{$$typeof:rL,type:e,compare:t===void 0?null:t}};Z.startTransition=function(e){var t=Ue.T,a={};Ue.T=a;try{var o=e(),r=Ue.S;r!==null&&r(a,o),typeof o=="object"&&o!==null&&typeof o.then=="function"&&o.then(Yc,Ah)}catch(l){Ah(l)}finally{t!==null&&a.types!==null&&(t.types=a.types),Ue.T=t}};Z.unstable_useCacheRefresh=function(){return Ue.H.useCacheRefresh()};Z.use=function(e){return Ue.H.use(e)};Z.useActionState=function(e,t,a){return Ue.H.useActionState(e,t,a)};Z.useCallback=function(e,t){return Ue.H.useCallback(e,t)};Z.useContext=function(e){return Ue.H.useContext(e)};Z.useDebugValue=function(){};Z.useDeferredValue=function(e,t){return Ue.H.useDeferredValue(e,t)};Z.useEffect=function(e,t){return Ue.H.useEffect(e,t)};Z.useEffectEvent=function(e){return Ue.H.useEffectEvent(e)};Z.useId=function(){return Ue.H.useId()};Z.useImperativeHandle=function(e,t,a){return Ue.H.useImperativeHandle(e,t,a)};Z.useInsertionEffect=function(e,t){return Ue.H.useInsertionEffect(e,t)};Z.useLayoutEffect=function(e,t){return Ue.H.useLayoutEffect(e,t)};Z.useMemo=function(e,t){return Ue.H.useMemo(e,t)};Z.useOptimistic=function(e,t){return Ue.H.useOptimistic(e,t)};Z.useReducer=function(e,t,a){return Ue.H.useReducer(e,t,a)};Z.useRef=function(e){return Ue.H.useRef(e)};Z.useState=function(e){return Ue.H.useState(e)};Z.useSyncExternalStore=function(e,t,a){return Ue.H.useSyncExternalStore(e,t,a)};Z.useTransition=function(){return Ue.H.useTransition()};Z.version="19.2.4"});var J=Fa((T2,Uh)=>{"use strict";Uh.exports=Ph()});var Xh=Fa(Ge=>{"use strict";function rd(e,t){var a=e.length;e.push(t);e:for(;0<a;){var o=a-1>>>1,r=e[o];if(0<gu(r,t))e[o]=t,e[a]=r,a=o;else break e}}function Ga(e){return e.length===0?null:e[0]}function vu(e){if(e.length===0)return null;var t=e[0],a=e.pop();if(a!==t){e[0]=a;e:for(var o=0,r=e.length,l=r>>>1;o<l;){var n=2*(o+1)-1,s=e[n],u=n+1,i=e[u];if(0>gu(s,a))u<r&&0>gu(i,s)?(e[o]=i,e[u]=a,o=u):(e[o]=s,e[n]=a,o=n);else if(u<r&&0>gu(i,a))e[o]=i,e[u]=a,o=u;else break e}}return t}function gu(e,t){var a=e.sortIndex-t.sortIndex;return a!==0?a:e.id-t.id}Ge.unstable_now=void 0;typeof performance=="object"&&typeof performance.now=="function"?(Nh=performance,Ge.unstable_now=function(){return Nh.now()}):(td=Date,qh=td.now(),Ge.unstable_now=function(){return td.now()-qh});var Nh,td,qh,eo=[],Ro=[],fL=1,ha=null,Pt=3,ld=!1,xn=!1,Sn=!1,nd=!1,Hh=typeof setTimeout=="function"?setTimeout:null,Fh=typeof clearTimeout=="function"?clearTimeout:null,zh=typeof setImmediate<"u"?setImmediate:null;function ku(e){for(var t=Ga(Ro);t!==null;){if(t.callback===null)vu(Ro);else if(t.startTime<=e)vu(Ro),t.sortIndex=t.expirationTime,rd(eo,t);else break;t=Ga(Ro)}}function sd(e){if(Sn=!1,ku(e),!xn)if(Ga(eo)!==null)xn=!0,al||(al=!0,tl());else{var t=Ga(Ro);t!==null&&ud(sd,t.startTime-e)}}var al=!1,Ln=-1,Gh=5,Vh=-1;function jh(){return nd?!0:!(Ge.unstable_now()-Vh<Gh)}function ad(){if(nd=!1,al){var e=Ge.unstable_now();Vh=e;var t=!0;try{e:{xn=!1,Sn&&(Sn=!1,Fh(Ln),Ln=-1),ld=!0;var a=Pt;try{t:{for(ku(e),ha=Ga(eo);ha!==null&&!(ha.expirationTime>e&&jh());){var o=ha.callback;if(typeof o=="function"){ha.callback=null,Pt=ha.priorityLevel;var r=o(ha.expirationTime<=e);if(e=Ge.unstable_now(),typeof r=="function"){ha.callback=r,ku(e),t=!0;break t}ha===Ga(eo)&&vu(eo),ku(e)}else vu(eo);ha=Ga(eo)}if(ha!==null)t=!0;else{var l=Ga(Ro);l!==null&&ud(sd,l.startTime-e),t=!1}}break e}finally{ha=null,Pt=a,ld=!1}t=void 0}}finally{t?tl():al=!1}}}var tl;typeof zh=="function"?tl=function(){zh(ad)}:typeof MessageChannel<"u"?(od=new MessageChannel,_h=od.port2,od.port1.onmessage=ad,tl=function(){_h.postMessage(null)}):tl=function(){Hh(ad,0)};var od,_h;function ud(e,t){Ln=Hh(function(){e(Ge.unstable_now())},t)}Ge.unstable_IdlePriority=5;Ge.unstable_ImmediatePriority=1;Ge.unstable_LowPriority=4;Ge.unstable_NormalPriority=3;Ge.unstable_Profiling=null;Ge.unstable_UserBlockingPriority=2;Ge.unstable_cancelCallback=function(e){e.callback=null};Ge.unstable_forceFrameRate=function(e){0>e||125<e?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):Gh=0<e?Math.floor(1e3/e):5};Ge.unstable_getCurrentPriorityLevel=function(){return Pt};Ge.unstable_next=function(e){switch(Pt){case 1:case 2:case 3:var t=3;break;default:t=Pt}var a=Pt;Pt=t;try{return e()}finally{Pt=a}};Ge.unstable_requestPaint=function(){nd=!0};Ge.unstable_runWithPriority=function(e,t){switch(e){case 1:case 2:case 3:case 4:case 5:break;default:e=3}var a=Pt;Pt=e;try{return t()}finally{Pt=a}};Ge.unstable_scheduleCallback=function(e,t,a){var o=Ge.unstable_now();switch(typeof a=="object"&&a!==null?(a=a.delay,a=typeof a=="number"&&0<a?o+a:o):a=o,e){case 1:var r=-1;break;case 2:r=250;break;case 5:r=1073741823;break;case 4:r=1e4;break;default:r=5e3}return r=a+r,e={id:fL++,callback:t,priorityLevel:e,startTime:a,expirationTime:r,sortIndex:-1},a>o?(e.sortIndex=a,rd(Ro,e),Ga(eo)===null&&e===Ga(Ro)&&(Sn?(Fh(Ln),Ln=-1):Sn=!0,ud(sd,a-o))):(e.sortIndex=r,rd(eo,e),xn||ld||(xn=!0,al||(al=!0,tl()))),e};Ge.unstable_shouldYield=jh;Ge.unstable_wrapCallback=function(e){var t=Pt;return function(){var a=Pt;Pt=t;try{return e.apply(this,arguments)}finally{Pt=a}}}});var Wh=Fa((D2,Qh)=>{"use strict";Qh.exports=Xh()});var Kh=Fa(_t=>{"use strict";var mL=J();function Yh(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Ao(){}var zt={d:{f:Ao,r:function(){throw Error(Yh(522))},D:Ao,C:Ao,L:Ao,m:Ao,X:Ao,S:Ao,M:Ao},p:0,findDOMNode:null},pL=Symbol.for("react.portal");function hL(e,t,a){var o=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:pL,key:o==null?null:""+o,children:e,containerInfo:t,implementation:a}}var Cn=mL.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function yu(e,t){if(e==="font")return"";if(typeof t=="string")return t==="use-credentials"?t:""}_t.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=zt;_t.createPortal=function(e,t){var a=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!t||t.nodeType!==1&&t.nodeType!==9&&t.nodeType!==11)throw Error(Yh(299));return hL(e,t,null,a)};_t.flushSync=function(e){var t=Cn.T,a=zt.p;try{if(Cn.T=null,zt.p=2,e)return e()}finally{Cn.T=t,zt.p=a,zt.d.f()}};_t.preconnect=function(e,t){typeof e=="string"&&(t?(t=t.crossOrigin,t=typeof t=="string"?t==="use-credentials"?t:"":void 0):t=null,zt.d.C(e,t))};_t.prefetchDNS=function(e){typeof e=="string"&&zt.d.D(e)};_t.preinit=function(e,t){if(typeof e=="string"&&t&&typeof t.as=="string"){var a=t.as,o=yu(a,t.crossOrigin),r=typeof t.integrity=="string"?t.integrity:void 0,l=typeof t.fetchPriority=="string"?t.fetchPriority:void 0;a==="style"?zt.d.S(e,typeof t.precedence=="string"?t.precedence:void 0,{crossOrigin:o,integrity:r,fetchPriority:l}):a==="script"&&zt.d.X(e,{crossOrigin:o,integrity:r,fetchPriority:l,nonce:typeof t.nonce=="string"?t.nonce:void 0})}};_t.preinitModule=function(e,t){if(typeof e=="string")if(typeof t=="object"&&t!==null){if(t.as==null||t.as==="script"){var a=yu(t.as,t.crossOrigin);zt.d.M(e,{crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0})}}else t==null&&zt.d.M(e)};_t.preload=function(e,t){if(typeof e=="string"&&typeof t=="object"&&t!==null&&typeof t.as=="string"){var a=t.as,o=yu(a,t.crossOrigin);zt.d.L(e,a,{crossOrigin:o,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0,type:typeof t.type=="string"?t.type:void 0,fetchPriority:typeof t.fetchPriority=="string"?t.fetchPriority:void 0,referrerPolicy:typeof t.referrerPolicy=="string"?t.referrerPolicy:void 0,imageSrcSet:typeof t.imageSrcSet=="string"?t.imageSrcSet:void 0,imageSizes:typeof t.imageSizes=="string"?t.imageSizes:void 0,media:typeof t.media=="string"?t.media:void 0})}};_t.preloadModule=function(e,t){if(typeof e=="string")if(t){var a=yu(t.as,t.crossOrigin);zt.d.m(e,{as:typeof t.as=="string"&&t.as!=="script"?t.as:void 0,crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0})}else zt.d.m(e)};_t.requestFormReset=function(e){zt.d.r(e)};_t.unstable_batchedUpdates=function(e,t){return e(t)};_t.useFormState=function(e,t,a){return Cn.H.useFormState(e,t,a)};_t.useFormStatus=function(){return Cn.H.useHostTransitionStatus()};_t.version="19.2.4"});var In=Fa((O2,Jh)=>{"use strict";function Zh(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(Zh)}catch(e){console.error(e)}}Zh(),Jh.exports=Kh()});var cb=Fa(Vi=>{"use strict";var ct=Wh(),Ck=J(),gL=In();function w(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Ik(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function ds(e){var t=e,a=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(a=t.return),e=t.return;while(e)}return t.tag===3?a:null}function wk(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Rk(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function $h(e){if(ds(e)!==e)throw Error(w(188))}function kL(e){var t=e.alternate;if(!t){if(t=ds(e),t===null)throw Error(w(188));return t!==e?null:e}for(var a=e,o=t;;){var r=a.return;if(r===null)break;var l=r.alternate;if(l===null){if(o=r.return,o!==null){a=o;continue}break}if(r.child===l.child){for(l=r.child;l;){if(l===a)return $h(r),e;if(l===o)return $h(r),t;l=l.sibling}throw Error(w(188))}if(a.return!==o.return)a=r,o=l;else{for(var n=!1,s=r.child;s;){if(s===a){n=!0,a=r,o=l;break}if(s===o){n=!0,o=r,a=l;break}s=s.sibling}if(!n){for(s=l.child;s;){if(s===a){n=!0,a=l,o=r;break}if(s===o){n=!0,o=l,a=r;break}s=s.sibling}if(!n)throw Error(w(189))}}if(a.alternate!==o)throw Error(w(190))}if(a.tag!==3)throw Error(w(188));return a.stateNode.current===a?e:t}function Ak(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=Ak(e),t!==null)return t;e=e.sibling}return null}var ze=Object.assign,vL=Symbol.for("react.element"),bu=Symbol.for("react.transitional.element"),On=Symbol.for("react.portal"),ul=Symbol.for("react.fragment"),Tk=Symbol.for("react.strict_mode"),Fd=Symbol.for("react.profiler"),Ek=Symbol.for("react.consumer"),uo=Symbol.for("react.context"),qf=Symbol.for("react.forward_ref"),Gd=Symbol.for("react.suspense"),Vd=Symbol.for("react.suspense_list"),zf=Symbol.for("react.memo"),To=Symbol.for("react.lazy");Symbol.for("react.scope");var jd=Symbol.for("react.activity");Symbol.for("react.legacy_hidden");Symbol.for("react.tracing_marker");var yL=Symbol.for("react.memo_cache_sentinel");Symbol.for("react.view_transition");var eg=Symbol.iterator;function wn(e){return e===null||typeof e!="object"?null:(e=eg&&e[eg]||e["@@iterator"],typeof e=="function"?e:null)}var bL=Symbol.for("react.client.reference");function Xd(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===bL?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case ul:return"Fragment";case Fd:return"Profiler";case Tk:return"StrictMode";case Gd:return"Suspense";case Vd:return"SuspenseList";case jd:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case On:return"Portal";case uo:return e.displayName||"Context";case Ek:return(e._context.displayName||"Context")+".Consumer";case qf:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case zf:return t=e.displayName||null,t!==null?t:Xd(e.type)||"Memo";case To:t=e._payload,e=e._init;try{return Xd(e(t))}catch{}}return null}var Bn=Array.isArray,Q=Ck.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,be=gL.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,xr={pending:!1,data:null,method:null,action:null},Qd=[],il=-1;function Wa(e){return{current:e}}function yt(e){0>il||(e.current=Qd[il],Qd[il]=null,il--)}function Be(e,t){il++,Qd[il]=e.current,e.current=t}var Qa=Wa(null),Zn=Wa(null),_o=Wa(null),$u=Wa(null);function ei(e,t){switch(Be(_o,t),Be(Zn,e),Be(Qa,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?sk(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=sk(t),e=Ky(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}yt(Qa),Be(Qa,e)}function Rl(){yt(Qa),yt(Zn),yt(_o)}function Wd(e){e.memoizedState!==null&&Be($u,e);var t=Qa.current,a=Ky(t,e.type);t!==a&&(Be(Zn,e),Be(Qa,a))}function ti(e){Zn.current===e&&(yt(Qa),yt(Zn)),$u.current===e&&(yt($u),us._currentValue=xr)}var id,tg;function kr(e){if(id===void 0)try{throw Error()}catch(a){var t=a.stack.trim().match(/\n( *(at )?)/);id=t&&t[1]||"",tg=-1<a.stack.indexOf(`
    at`)?" (<anonymous>)":-1<a.stack.indexOf("@")?"@unknown:0:0":""}return`
`+id+e+tg}var cd=!1;function dd(e,t){if(!e||cd)return"";cd=!0;var a=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var o={DetermineComponentFrameRoot:function(){try{if(t){var d=function(){throw Error()};if(Object.defineProperty(d.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(d,[])}catch(g){var p=g}Reflect.construct(e,[],d)}else{try{d.call()}catch(g){p=g}e.call(d.prototype)}}else{try{throw Error()}catch(g){p=g}(d=e())&&typeof d.catch=="function"&&d.catch(function(){})}}catch(g){if(g&&p&&typeof g.stack=="string")return[g.stack,p.stack]}return[null,null]}};o.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var r=Object.getOwnPropertyDescriptor(o.DetermineComponentFrameRoot,"name");r&&r.configurable&&Object.defineProperty(o.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var l=o.DetermineComponentFrameRoot(),n=l[0],s=l[1];if(n&&s){var u=n.split(`
`),i=s.split(`
`);for(r=o=0;o<u.length&&!u[o].includes("DetermineComponentFrameRoot");)o++;for(;r<i.length&&!i[r].includes("DetermineComponentFrameRoot");)r++;if(o===u.length||r===i.length)for(o=u.length-1,r=i.length-1;1<=o&&0<=r&&u[o]!==i[r];)r--;for(;1<=o&&0<=r;o--,r--)if(u[o]!==i[r]){if(o!==1||r!==1)do if(o--,r--,0>r||u[o]!==i[r]){var c=`
`+u[o].replace(" at new "," at ");return e.displayName&&c.includes("<anonymous>")&&(c=c.replace("<anonymous>",e.displayName)),c}while(1<=o&&0<=r);break}}}finally{cd=!1,Error.prepareStackTrace=a}return(a=e?e.displayName||e.name:"")?kr(a):""}function xL(e,t){switch(e.tag){case 26:case 27:case 5:return kr(e.type);case 16:return kr("Lazy");case 13:return e.child!==t&&t!==null?kr("Suspense Fallback"):kr("Suspense");case 19:return kr("SuspenseList");case 0:case 15:return dd(e.type,!1);case 11:return dd(e.type.render,!1);case 1:return dd(e.type,!0);case 31:return kr("Activity");default:return""}}function ag(e){try{var t="",a=null;do t+=xL(e,a),a=e,e=e.return;while(e);return t}catch(o){return`
Error generating stack: `+o.message+`
`+o.stack}}var Yd=Object.prototype.hasOwnProperty,_f=ct.unstable_scheduleCallback,fd=ct.unstable_cancelCallback,SL=ct.unstable_shouldYield,LL=ct.unstable_requestPaint,sa=ct.unstable_now,CL=ct.unstable_getCurrentPriorityLevel,Dk=ct.unstable_ImmediatePriority,Mk=ct.unstable_UserBlockingPriority,ai=ct.unstable_NormalPriority,IL=ct.unstable_LowPriority,Ok=ct.unstable_IdlePriority,wL=ct.log,RL=ct.unstable_setDisableYieldValue,fs=null,ua=null;function Po(e){if(typeof wL=="function"&&RL(e),ua&&typeof ua.setStrictMode=="function")try{ua.setStrictMode(fs,e)}catch{}}var ia=Math.clz32?Math.clz32:EL,AL=Math.log,TL=Math.LN2;function EL(e){return e>>>=0,e===0?32:31-(AL(e)/TL|0)|0}var xu=256,Su=262144,Lu=4194304;function vr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Ai(e,t,a){var o=e.pendingLanes;if(o===0)return 0;var r=0,l=e.suspendedLanes,n=e.pingedLanes;e=e.warmLanes;var s=o&134217727;return s!==0?(o=s&~l,o!==0?r=vr(o):(n&=s,n!==0?r=vr(n):a||(a=s&~e,a!==0&&(r=vr(a))))):(s=o&~l,s!==0?r=vr(s):n!==0?r=vr(n):a||(a=o&~e,a!==0&&(r=vr(a)))),r===0?0:t!==0&&t!==r&&(t&l)===0&&(l=r&-r,a=t&-t,l>=a||l===32&&(a&4194048)!==0)?t:r}function ms(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function DL(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function Bk(){var e=Lu;return Lu<<=1,(Lu&62914560)===0&&(Lu=4194304),e}function md(e){for(var t=[],a=0;31>a;a++)t.push(e);return t}function ps(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function ML(e,t,a,o,r,l){var n=e.pendingLanes;e.pendingLanes=a,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=a,e.entangledLanes&=a,e.errorRecoveryDisabledLanes&=a,e.shellSuspendCounter=0;var s=e.entanglements,u=e.expirationTimes,i=e.hiddenUpdates;for(a=n&~a;0<a;){var c=31-ia(a),d=1<<c;s[c]=0,u[c]=-1;var p=i[c];if(p!==null)for(i[c]=null,c=0;c<p.length;c++){var g=p[c];g!==null&&(g.lane&=-536870913)}a&=~d}o!==0&&Pk(e,o,0),l!==0&&r===0&&e.tag!==0&&(e.suspendedLanes|=l&~(n&~t))}function Pk(e,t,a){e.pendingLanes|=t,e.suspendedLanes&=~t;var o=31-ia(t);e.entangledLanes|=t,e.entanglements[o]=e.entanglements[o]|1073741824|a&261930}function Uk(e,t){var a=e.entangledLanes|=t;for(e=e.entanglements;a;){var o=31-ia(a),r=1<<o;r&t|e[o]&t&&(e[o]|=t),a&=~r}}function Nk(e,t){var a=t&-t;return a=(a&42)!==0?1:Hf(a),(a&(e.suspendedLanes|t))!==0?0:a}function Hf(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function Ff(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function qk(){var e=be.p;return e!==0?e:(e=window.event,e===void 0?32:sb(e.type))}function og(e,t){var a=be.p;try{return be.p=e,t()}finally{be.p=a}}var $o=Math.random().toString(36).slice(2),Ct="__reactFiber$"+$o,Zt="__reactProps$"+$o,ql="__reactContainer$"+$o,Kd="__reactEvents$"+$o,OL="__reactListeners$"+$o,BL="__reactHandles$"+$o,rg="__reactResources$"+$o,hs="__reactMarker$"+$o;function Gf(e){delete e[Ct],delete e[Zt],delete e[Kd],delete e[OL],delete e[BL]}function cl(e){var t=e[Ct];if(t)return t;for(var a=e.parentNode;a;){if(t=a[ql]||a[Ct]){if(a=t.alternate,t.child!==null||a!==null&&a.child!==null)for(e=fk(e);e!==null;){if(a=e[Ct])return a;e=fk(e)}return t}e=a,a=e.parentNode}return null}function zl(e){if(e=e[Ct]||e[ql]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function Pn(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(w(33))}function bl(e){var t=e[rg];return t||(t=e[rg]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function vt(e){e[hs]=!0}var zk=new Set,_k={};function Dr(e,t){Al(e,t),Al(e+"Capture",t)}function Al(e,t){for(_k[e]=t,e=0;e<t.length;e++)zk.add(t[e])}var PL=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),lg={},ng={};function UL(e){return Yd.call(ng,e)?!0:Yd.call(lg,e)?!1:PL.test(e)?ng[e]=!0:(lg[e]=!0,!1)}function qu(e,t,a){if(UL(t))if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var o=t.toLowerCase().slice(0,5);if(o!=="data-"&&o!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+a)}}function Cu(e,t,a){if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+a)}}function to(e,t,a,o){if(o===null)e.removeAttribute(a);else{switch(typeof o){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(a);return}e.setAttributeNS(t,a,""+o)}}function ka(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function Hk(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function NL(e,t,a){var o=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof o<"u"&&typeof o.get=="function"&&typeof o.set=="function"){var r=o.get,l=o.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return r.call(this)},set:function(n){a=""+n,l.call(this,n)}}),Object.defineProperty(e,t,{enumerable:o.enumerable}),{getValue:function(){return a},setValue:function(n){a=""+n},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function Zd(e){if(!e._valueTracker){var t=Hk(e)?"checked":"value";e._valueTracker=NL(e,t,""+e[t])}}function Fk(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var a=t.getValue(),o="";return e&&(o=Hk(e)?e.checked?"true":"false":e.value),e=o,e!==a?(t.setValue(e),!0):!1}function oi(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var qL=/[\n"\\]/g;function ba(e){return e.replace(qL,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function Jd(e,t,a,o,r,l,n,s){e.name="",n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"?e.type=n:e.removeAttribute("type"),t!=null?n==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+ka(t)):e.value!==""+ka(t)&&(e.value=""+ka(t)):n!=="submit"&&n!=="reset"||e.removeAttribute("value"),t!=null?$d(e,n,ka(t)):a!=null?$d(e,n,ka(a)):o!=null&&e.removeAttribute("value"),r==null&&l!=null&&(e.defaultChecked=!!l),r!=null&&(e.checked=r&&typeof r!="function"&&typeof r!="symbol"),s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"?e.name=""+ka(s):e.removeAttribute("name")}function Gk(e,t,a,o,r,l,n,s){if(l!=null&&typeof l!="function"&&typeof l!="symbol"&&typeof l!="boolean"&&(e.type=l),t!=null||a!=null){if(!(l!=="submit"&&l!=="reset"||t!=null)){Zd(e);return}a=a!=null?""+ka(a):"",t=t!=null?""+ka(t):a,s||t===e.value||(e.value=t),e.defaultValue=t}o=o??r,o=typeof o!="function"&&typeof o!="symbol"&&!!o,e.checked=s?e.checked:!!o,e.defaultChecked=!!o,n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"&&(e.name=n),Zd(e)}function $d(e,t,a){t==="number"&&oi(e.ownerDocument)===e||e.defaultValue===""+a||(e.defaultValue=""+a)}function xl(e,t,a,o){if(e=e.options,t){t={};for(var r=0;r<a.length;r++)t["$"+a[r]]=!0;for(a=0;a<e.length;a++)r=t.hasOwnProperty("$"+e[a].value),e[a].selected!==r&&(e[a].selected=r),r&&o&&(e[a].defaultSelected=!0)}else{for(a=""+ka(a),t=null,r=0;r<e.length;r++){if(e[r].value===a){e[r].selected=!0,o&&(e[r].defaultSelected=!0);return}t!==null||e[r].disabled||(t=e[r])}t!==null&&(t.selected=!0)}}function Vk(e,t,a){if(t!=null&&(t=""+ka(t),t!==e.value&&(e.value=t),a==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=a!=null?""+ka(a):""}function jk(e,t,a,o){if(t==null){if(o!=null){if(a!=null)throw Error(w(92));if(Bn(o)){if(1<o.length)throw Error(w(93));o=o[0]}a=o}a==null&&(a=""),t=a}a=ka(t),e.defaultValue=a,o=e.textContent,o===a&&o!==""&&o!==null&&(e.value=o),Zd(e)}function Tl(e,t){if(t){var a=e.firstChild;if(a&&a===e.lastChild&&a.nodeType===3){a.nodeValue=t;return}}e.textContent=t}var zL=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function sg(e,t,a){var o=t.indexOf("--")===0;a==null||typeof a=="boolean"||a===""?o?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":o?e.setProperty(t,a):typeof a!="number"||a===0||zL.has(t)?t==="float"?e.cssFloat=a:e[t]=(""+a).trim():e[t]=a+"px"}function Xk(e,t,a){if(t!=null&&typeof t!="object")throw Error(w(62));if(e=e.style,a!=null){for(var o in a)!a.hasOwnProperty(o)||t!=null&&t.hasOwnProperty(o)||(o.indexOf("--")===0?e.setProperty(o,""):o==="float"?e.cssFloat="":e[o]="");for(var r in t)o=t[r],t.hasOwnProperty(r)&&a[r]!==o&&sg(e,r,o)}else for(var l in t)t.hasOwnProperty(l)&&sg(e,l,t[l])}function Vf(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var _L=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),HL=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function zu(e){return HL.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function io(){}var ef=null;function jf(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var dl=null,Sl=null;function ug(e){var t=zl(e);if(t&&(e=t.stateNode)){var a=e[Zt]||null;e:switch(e=t.stateNode,t.type){case"input":if(Jd(e,a.value,a.defaultValue,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name),t=a.name,a.type==="radio"&&t!=null){for(a=e;a.parentNode;)a=a.parentNode;for(a=a.querySelectorAll('input[name="'+ba(""+t)+'"][type="radio"]'),t=0;t<a.length;t++){var o=a[t];if(o!==e&&o.form===e.form){var r=o[Zt]||null;if(!r)throw Error(w(90));Jd(o,r.value,r.defaultValue,r.defaultValue,r.checked,r.defaultChecked,r.type,r.name)}}for(t=0;t<a.length;t++)o=a[t],o.form===e.form&&Fk(o)}break e;case"textarea":Vk(e,a.value,a.defaultValue);break e;case"select":t=a.value,t!=null&&xl(e,!!a.multiple,t,!1)}}}var pd=!1;function Qk(e,t,a){if(pd)return e(t,a);pd=!0;try{var o=e(t);return o}finally{if(pd=!1,(dl!==null||Sl!==null)&&(_i(),dl&&(t=dl,e=Sl,Sl=dl=null,ug(t),e)))for(t=0;t<e.length;t++)ug(e[t])}}function Jn(e,t){var a=e.stateNode;if(a===null)return null;var o=a[Zt]||null;if(o===null)return null;a=o[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(o=!o.disabled)||(e=e.type,o=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!o;break e;default:e=!1}if(e)return null;if(a&&typeof a!="function")throw Error(w(231,t,typeof a));return a}var ho=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),tf=!1;if(ho)try{ol={},Object.defineProperty(ol,"passive",{get:function(){tf=!0}}),window.addEventListener("test",ol,ol),window.removeEventListener("test",ol,ol)}catch{tf=!1}var ol,Uo=null,Xf=null,_u=null;function Wk(){if(_u)return _u;var e,t=Xf,a=t.length,o,r="value"in Uo?Uo.value:Uo.textContent,l=r.length;for(e=0;e<a&&t[e]===r[e];e++);var n=a-e;for(o=1;o<=n&&t[a-o]===r[l-o];o++);return _u=r.slice(e,1<o?1-o:void 0)}function Hu(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function Iu(){return!0}function ig(){return!1}function Jt(e){function t(a,o,r,l,n){this._reactName=a,this._targetInst=r,this.type=o,this.nativeEvent=l,this.target=n,this.currentTarget=null;for(var s in e)e.hasOwnProperty(s)&&(a=e[s],this[s]=a?a(l):l[s]);return this.isDefaultPrevented=(l.defaultPrevented!=null?l.defaultPrevented:l.returnValue===!1)?Iu:ig,this.isPropagationStopped=ig,this}return ze(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var a=this.nativeEvent;a&&(a.preventDefault?a.preventDefault():typeof a.returnValue!="unknown"&&(a.returnValue=!1),this.isDefaultPrevented=Iu)},stopPropagation:function(){var a=this.nativeEvent;a&&(a.stopPropagation?a.stopPropagation():typeof a.cancelBubble!="unknown"&&(a.cancelBubble=!0),this.isPropagationStopped=Iu)},persist:function(){},isPersistent:Iu}),t}var Mr={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Ti=Jt(Mr),gs=ze({},Mr,{view:0,detail:0}),FL=Jt(gs),hd,gd,Rn,Ei=ze({},gs,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:Qf,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Rn&&(Rn&&e.type==="mousemove"?(hd=e.screenX-Rn.screenX,gd=e.screenY-Rn.screenY):gd=hd=0,Rn=e),hd)},movementY:function(e){return"movementY"in e?e.movementY:gd}}),cg=Jt(Ei),GL=ze({},Ei,{dataTransfer:0}),VL=Jt(GL),jL=ze({},gs,{relatedTarget:0}),kd=Jt(jL),XL=ze({},Mr,{animationName:0,elapsedTime:0,pseudoElement:0}),QL=Jt(XL),WL=ze({},Mr,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),YL=Jt(WL),KL=ze({},Mr,{data:0}),dg=Jt(KL),ZL={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},JL={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},$L={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function eC(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=$L[e])?!!t[e]:!1}function Qf(){return eC}var tC=ze({},gs,{key:function(e){if(e.key){var t=ZL[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=Hu(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?JL[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:Qf,charCode:function(e){return e.type==="keypress"?Hu(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?Hu(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),aC=Jt(tC),oC=ze({},Ei,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),fg=Jt(oC),rC=ze({},gs,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:Qf}),lC=Jt(rC),nC=ze({},Mr,{propertyName:0,elapsedTime:0,pseudoElement:0}),sC=Jt(nC),uC=ze({},Ei,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),iC=Jt(uC),cC=ze({},Mr,{newState:0,oldState:0}),dC=Jt(cC),fC=[9,13,27,32],Wf=ho&&"CompositionEvent"in window,qn=null;ho&&"documentMode"in document&&(qn=document.documentMode);var mC=ho&&"TextEvent"in window&&!qn,Yk=ho&&(!Wf||qn&&8<qn&&11>=qn),mg=" ",pg=!1;function Kk(e,t){switch(e){case"keyup":return fC.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Zk(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var fl=!1;function pC(e,t){switch(e){case"compositionend":return Zk(t);case"keypress":return t.which!==32?null:(pg=!0,mg);case"textInput":return e=t.data,e===mg&&pg?null:e;default:return null}}function hC(e,t){if(fl)return e==="compositionend"||!Wf&&Kk(e,t)?(e=Wk(),_u=Xf=Uo=null,fl=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return Yk&&t.locale!=="ko"?null:t.data;default:return null}}var gC={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function hg(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!gC[e.type]:t==="textarea"}function Jk(e,t,a,o){dl?Sl?Sl.push(o):Sl=[o]:dl=o,t=xi(t,"onChange"),0<t.length&&(a=new Ti("onChange","change",null,a,o),e.push({event:a,listeners:t}))}var zn=null,$n=null;function kC(e){Qy(e,0)}function Di(e){var t=Pn(e);if(Fk(t))return e}function gg(e,t){if(e==="change")return t}var $k=!1;ho&&(ho?(Ru="oninput"in document,Ru||(vd=document.createElement("div"),vd.setAttribute("oninput","return;"),Ru=typeof vd.oninput=="function"),wu=Ru):wu=!1,$k=wu&&(!document.documentMode||9<document.documentMode));var wu,Ru,vd;function kg(){zn&&(zn.detachEvent("onpropertychange",ev),$n=zn=null)}function ev(e){if(e.propertyName==="value"&&Di($n)){var t=[];Jk(t,$n,e,jf(e)),Qk(kC,t)}}function vC(e,t,a){e==="focusin"?(kg(),zn=t,$n=a,zn.attachEvent("onpropertychange",ev)):e==="focusout"&&kg()}function yC(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Di($n)}function bC(e,t){if(e==="click")return Di(t)}function xC(e,t){if(e==="input"||e==="change")return Di(t)}function SC(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var da=typeof Object.is=="function"?Object.is:SC;function es(e,t){if(da(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var a=Object.keys(e),o=Object.keys(t);if(a.length!==o.length)return!1;for(o=0;o<a.length;o++){var r=a[o];if(!Yd.call(t,r)||!da(e[r],t[r]))return!1}return!0}function vg(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function yg(e,t){var a=vg(e);e=0;for(var o;a;){if(a.nodeType===3){if(o=e+a.textContent.length,e<=t&&o>=t)return{node:a,offset:t-e};e=o}e:{for(;a;){if(a.nextSibling){a=a.nextSibling;break e}a=a.parentNode}a=void 0}a=vg(a)}}function tv(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?tv(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function av(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=oi(e.document);t instanceof e.HTMLIFrameElement;){try{var a=typeof t.contentWindow.location.href=="string"}catch{a=!1}if(a)e=t.contentWindow;else break;t=oi(e.document)}return t}function Yf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var LC=ho&&"documentMode"in document&&11>=document.documentMode,ml=null,af=null,_n=null,of=!1;function bg(e,t,a){var o=a.window===a?a.document:a.nodeType===9?a:a.ownerDocument;of||ml==null||ml!==oi(o)||(o=ml,"selectionStart"in o&&Yf(o)?o={start:o.selectionStart,end:o.selectionEnd}:(o=(o.ownerDocument&&o.ownerDocument.defaultView||window).getSelection(),o={anchorNode:o.anchorNode,anchorOffset:o.anchorOffset,focusNode:o.focusNode,focusOffset:o.focusOffset}),_n&&es(_n,o)||(_n=o,o=xi(af,"onSelect"),0<o.length&&(t=new Ti("onSelect","select",null,t,a),e.push({event:t,listeners:o}),t.target=ml)))}function gr(e,t){var a={};return a[e.toLowerCase()]=t.toLowerCase(),a["Webkit"+e]="webkit"+t,a["Moz"+e]="moz"+t,a}var pl={animationend:gr("Animation","AnimationEnd"),animationiteration:gr("Animation","AnimationIteration"),animationstart:gr("Animation","AnimationStart"),transitionrun:gr("Transition","TransitionRun"),transitionstart:gr("Transition","TransitionStart"),transitioncancel:gr("Transition","TransitionCancel"),transitionend:gr("Transition","TransitionEnd")},yd={},ov={};ho&&(ov=document.createElement("div").style,"AnimationEvent"in window||(delete pl.animationend.animation,delete pl.animationiteration.animation,delete pl.animationstart.animation),"TransitionEvent"in window||delete pl.transitionend.transition);function Or(e){if(yd[e])return yd[e];if(!pl[e])return e;var t=pl[e],a;for(a in t)if(t.hasOwnProperty(a)&&a in ov)return yd[e]=t[a];return e}var rv=Or("animationend"),lv=Or("animationiteration"),nv=Or("animationstart"),CC=Or("transitionrun"),IC=Or("transitionstart"),wC=Or("transitioncancel"),sv=Or("transitionend"),uv=new Map,rf="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");rf.push("scrollEnd");function Pa(e,t){uv.set(e,t),Dr(t,[e])}var ri=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},ga=[],hl=0,Kf=0;function Mi(){for(var e=hl,t=Kf=hl=0;t<e;){var a=ga[t];ga[t++]=null;var o=ga[t];ga[t++]=null;var r=ga[t];ga[t++]=null;var l=ga[t];if(ga[t++]=null,o!==null&&r!==null){var n=o.pending;n===null?r.next=r:(r.next=n.next,n.next=r),o.pending=r}l!==0&&iv(a,r,l)}}function Oi(e,t,a,o){ga[hl++]=e,ga[hl++]=t,ga[hl++]=a,ga[hl++]=o,Kf|=o,e.lanes|=o,e=e.alternate,e!==null&&(e.lanes|=o)}function Zf(e,t,a,o){return Oi(e,t,a,o),li(e)}function Br(e,t){return Oi(e,null,null,t),li(e)}function iv(e,t,a){e.lanes|=a;var o=e.alternate;o!==null&&(o.lanes|=a);for(var r=!1,l=e.return;l!==null;)l.childLanes|=a,o=l.alternate,o!==null&&(o.childLanes|=a),l.tag===22&&(e=l.stateNode,e===null||e._visibility&1||(r=!0)),e=l,l=l.return;return e.tag===3?(l=e.stateNode,r&&t!==null&&(r=31-ia(a),e=l.hiddenUpdates,o=e[r],o===null?e[r]=[t]:o.push(t),t.lane=a|536870912),l):null}function li(e){if(50<Yn)throw Yn=0,wf=null,Error(w(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var gl={};function RC(e,t,a,o){this.tag=e,this.key=a,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=o,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function la(e,t,a,o){return new RC(e,t,a,o)}function Jf(e){return e=e.prototype,!(!e||!e.isReactComponent)}function fo(e,t){var a=e.alternate;return a===null?(a=la(e.tag,t,e.key,e.mode),a.elementType=e.elementType,a.type=e.type,a.stateNode=e.stateNode,a.alternate=e,e.alternate=a):(a.pendingProps=t,a.type=e.type,a.flags=0,a.subtreeFlags=0,a.deletions=null),a.flags=e.flags&65011712,a.childLanes=e.childLanes,a.lanes=e.lanes,a.child=e.child,a.memoizedProps=e.memoizedProps,a.memoizedState=e.memoizedState,a.updateQueue=e.updateQueue,t=e.dependencies,a.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},a.sibling=e.sibling,a.index=e.index,a.ref=e.ref,a.refCleanup=e.refCleanup,a}function cv(e,t){e.flags&=65011714;var a=e.alternate;return a===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=a.childLanes,e.lanes=a.lanes,e.child=a.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=a.memoizedProps,e.memoizedState=a.memoizedState,e.updateQueue=a.updateQueue,e.type=a.type,t=a.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function Fu(e,t,a,o,r,l){var n=0;if(o=e,typeof e=="function")Jf(e)&&(n=1);else if(typeof e=="string")n=EI(e,a,Qa.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case jd:return e=la(31,a,t,r),e.elementType=jd,e.lanes=l,e;case ul:return Sr(a.children,r,l,t);case Tk:n=8,r|=24;break;case Fd:return e=la(12,a,t,r|2),e.elementType=Fd,e.lanes=l,e;case Gd:return e=la(13,a,t,r),e.elementType=Gd,e.lanes=l,e;case Vd:return e=la(19,a,t,r),e.elementType=Vd,e.lanes=l,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case uo:n=10;break e;case Ek:n=9;break e;case qf:n=11;break e;case zf:n=14;break e;case To:n=16,o=null;break e}n=29,a=Error(w(130,e===null?"null":typeof e,"")),o=null}return t=la(n,a,t,r),t.elementType=e,t.type=o,t.lanes=l,t}function Sr(e,t,a,o){return e=la(7,e,o,t),e.lanes=a,e}function bd(e,t,a){return e=la(6,e,null,t),e.lanes=a,e}function dv(e){var t=la(18,null,null,0);return t.stateNode=e,t}function xd(e,t,a){return t=la(4,e.children!==null?e.children:[],e.key,t),t.lanes=a,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var xg=new WeakMap;function xa(e,t){if(typeof e=="object"&&e!==null){var a=xg.get(e);return a!==void 0?a:(t={value:e,source:t,stack:ag(t)},xg.set(e,t),t)}return{value:e,source:t,stack:ag(t)}}var kl=[],vl=0,ni=null,ts=0,va=[],ya=0,Yo=null,Va=1,ja="";function no(e,t){kl[vl++]=ts,kl[vl++]=ni,ni=e,ts=t}function fv(e,t,a){va[ya++]=Va,va[ya++]=ja,va[ya++]=Yo,Yo=e;var o=Va;e=ja;var r=32-ia(o)-1;o&=~(1<<r),a+=1;var l=32-ia(t)+r;if(30<l){var n=r-r%5;l=(o&(1<<n)-1).toString(32),o>>=n,r-=n,Va=1<<32-ia(t)+r|a<<r|o,ja=l+e}else Va=1<<l|a<<r|o,ja=e}function $f(e){e.return!==null&&(no(e,1),fv(e,1,0))}function em(e){for(;e===ni;)ni=kl[--vl],kl[vl]=null,ts=kl[--vl],kl[vl]=null;for(;e===Yo;)Yo=va[--ya],va[ya]=null,ja=va[--ya],va[ya]=null,Va=va[--ya],va[ya]=null}function mv(e,t){va[ya++]=Va,va[ya++]=ja,va[ya++]=Yo,Va=t.id,ja=t.overflow,Yo=e}var It=null,qe=null,de=!1,Ho=null,Sa=!1,lf=Error(w(519));function Ko(e){var t=Error(w(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw as(xa(t,e)),lf}function Sg(e){var t=e.stateNode,a=e.type,o=e.memoizedProps;switch(t[Ct]=e,t[Zt]=o,a){case"dialog":ne("cancel",t),ne("close",t);break;case"iframe":case"object":case"embed":ne("load",t);break;case"video":case"audio":for(a=0;a<ns.length;a++)ne(ns[a],t);break;case"source":ne("error",t);break;case"img":case"image":case"link":ne("error",t),ne("load",t);break;case"details":ne("toggle",t);break;case"input":ne("invalid",t),Gk(t,o.value,o.defaultValue,o.checked,o.defaultChecked,o.type,o.name,!0);break;case"select":ne("invalid",t);break;case"textarea":ne("invalid",t),jk(t,o.value,o.defaultValue,o.children)}a=o.children,typeof a!="string"&&typeof a!="number"&&typeof a!="bigint"||t.textContent===""+a||o.suppressHydrationWarning===!0||Yy(t.textContent,a)?(o.popover!=null&&(ne("beforetoggle",t),ne("toggle",t)),o.onScroll!=null&&ne("scroll",t),o.onScrollEnd!=null&&ne("scrollend",t),o.onClick!=null&&(t.onclick=io),t=!0):t=!1,t||Ko(e,!0)}function Lg(e){for(It=e.return;It;)switch(It.tag){case 5:case 31:case 13:Sa=!1;return;case 27:case 3:Sa=!0;return;default:It=It.return}}function rl(e){if(e!==It)return!1;if(!de)return Lg(e),de=!0,!1;var t=e.tag,a;if((a=t!==3&&t!==27)&&((a=t===5)&&(a=e.type,a=!(a!=="form"&&a!=="button")||Df(e.type,e.memoizedProps)),a=!a),a&&qe&&Ko(e),Lg(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(w(317));qe=dk(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(w(317));qe=dk(e)}else t===27?(t=qe,er(e.type)?(e=Pf,Pf=null,qe=e):qe=t):qe=It?Ca(e.stateNode.nextSibling):null;return!0}function wr(){qe=It=null,de=!1}function Sd(){var e=Ho;return e!==null&&(Yt===null?Yt=e:Yt.push.apply(Yt,e),Ho=null),e}function as(e){Ho===null?Ho=[e]:Ho.push(e)}var nf=Wa(null),Pr=null,co=null;function Do(e,t,a){Be(nf,t._currentValue),t._currentValue=a}function mo(e){e._currentValue=nf.current,yt(nf)}function sf(e,t,a){for(;e!==null;){var o=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,o!==null&&(o.childLanes|=t)):o!==null&&(o.childLanes&t)!==t&&(o.childLanes|=t),e===a)break;e=e.return}}function uf(e,t,a,o){var r=e.child;for(r!==null&&(r.return=e);r!==null;){var l=r.dependencies;if(l!==null){var n=r.child;l=l.firstContext;e:for(;l!==null;){var s=l;l=r;for(var u=0;u<t.length;u++)if(s.context===t[u]){l.lanes|=a,s=l.alternate,s!==null&&(s.lanes|=a),sf(l.return,a,e),o||(n=null);break e}l=s.next}}else if(r.tag===18){if(n=r.return,n===null)throw Error(w(341));n.lanes|=a,l=n.alternate,l!==null&&(l.lanes|=a),sf(n,a,e),n=null}else n=r.child;if(n!==null)n.return=r;else for(n=r;n!==null;){if(n===e){n=null;break}if(r=n.sibling,r!==null){r.return=n.return,n=r;break}n=n.return}r=n}}function _l(e,t,a,o){e=null;for(var r=t,l=!1;r!==null;){if(!l){if((r.flags&524288)!==0)l=!0;else if((r.flags&262144)!==0)break}if(r.tag===10){var n=r.alternate;if(n===null)throw Error(w(387));if(n=n.memoizedProps,n!==null){var s=r.type;da(r.pendingProps.value,n.value)||(e!==null?e.push(s):e=[s])}}else if(r===$u.current){if(n=r.alternate,n===null)throw Error(w(387));n.memoizedState.memoizedState!==r.memoizedState.memoizedState&&(e!==null?e.push(us):e=[us])}r=r.return}e!==null&&uf(t,e,a,o),t.flags|=262144}function si(e){for(e=e.firstContext;e!==null;){if(!da(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function Rr(e){Pr=e,co=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function wt(e){return pv(Pr,e)}function Au(e,t){return Pr===null&&Rr(e),pv(e,t)}function pv(e,t){var a=t._currentValue;if(t={context:t,memoizedValue:a,next:null},co===null){if(e===null)throw Error(w(308));co=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else co=co.next=t;return a}var AC=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(a,o){e.push(o)}};this.abort=function(){t.aborted=!0,e.forEach(function(a){return a()})}},TC=ct.unstable_scheduleCallback,EC=ct.unstable_NormalPriority,ot={$$typeof:uo,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function tm(){return{controller:new AC,data:new Map,refCount:0}}function ks(e){e.refCount--,e.refCount===0&&TC(EC,function(){e.controller.abort()})}var Hn=null,cf=0,El=0,Ll=null;function DC(e,t){if(Hn===null){var a=Hn=[];cf=0,El=wm(),Ll={status:"pending",value:void 0,then:function(o){a.push(o)}}}return cf++,t.then(Cg,Cg),t}function Cg(){if(--cf===0&&Hn!==null){Ll!==null&&(Ll.status="fulfilled");var e=Hn;Hn=null,El=0,Ll=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function MC(e,t){var a=[],o={status:"pending",value:null,reason:null,then:function(r){a.push(r)}};return e.then(function(){o.status="fulfilled",o.value=t;for(var r=0;r<a.length;r++)(0,a[r])(t)},function(r){for(o.status="rejected",o.reason=r,r=0;r<a.length;r++)(0,a[r])(void 0)}),o}var Ig=Q.S;Q.S=function(e,t){Ay=sa(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&DC(e,t),Ig!==null&&Ig(e,t)};var Lr=Wa(null);function am(){var e=Lr.current;return e!==null?e:Oe.pooledCache}function Gu(e,t){t===null?Be(Lr,Lr.current):Be(Lr,t.pool)}function hv(){var e=am();return e===null?null:{parent:ot._currentValue,pool:e}}var Hl=Error(w(460)),om=Error(w(474)),Bi=Error(w(542)),ui={then:function(){}};function wg(e){return e=e.status,e==="fulfilled"||e==="rejected"}function gv(e,t,a){switch(a=e[a],a===void 0?e.push(t):a!==t&&(t.then(io,io),t=a),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Ag(e),e;default:if(typeof t.status=="string")t.then(io,io);else{if(e=Oe,e!==null&&100<e.shellSuspendCounter)throw Error(w(482));e=t,e.status="pending",e.then(function(o){if(t.status==="pending"){var r=t;r.status="fulfilled",r.value=o}},function(o){if(t.status==="pending"){var r=t;r.status="rejected",r.reason=o}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Ag(e),e}throw Cr=t,Hl}}function yr(e){try{var t=e._init;return t(e._payload)}catch(a){throw a!==null&&typeof a=="object"&&typeof a.then=="function"?(Cr=a,Hl):a}}var Cr=null;function Rg(){if(Cr===null)throw Error(w(459));var e=Cr;return Cr=null,e}function Ag(e){if(e===Hl||e===Bi)throw Error(w(483))}var Cl=null,os=0;function Tu(e){var t=os;return os+=1,Cl===null&&(Cl=[]),gv(Cl,e,t)}function An(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function Eu(e,t){throw t.$$typeof===vL?Error(w(525)):(e=Object.prototype.toString.call(t),Error(w(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function kv(e){function t(f,m){if(e){var h=f.deletions;h===null?(f.deletions=[m],f.flags|=16):h.push(m)}}function a(f,m){if(!e)return null;for(;m!==null;)t(f,m),m=m.sibling;return null}function o(f){for(var m=new Map;f!==null;)f.key!==null?m.set(f.key,f):m.set(f.index,f),f=f.sibling;return m}function r(f,m){return f=fo(f,m),f.index=0,f.sibling=null,f}function l(f,m,h){return f.index=h,e?(h=f.alternate,h!==null?(h=h.index,h<m?(f.flags|=67108866,m):h):(f.flags|=67108866,m)):(f.flags|=1048576,m)}function n(f){return e&&f.alternate===null&&(f.flags|=67108866),f}function s(f,m,h,b){return m===null||m.tag!==6?(m=bd(h,f.mode,b),m.return=f,m):(m=r(m,h),m.return=f,m)}function u(f,m,h,b){var y=h.type;return y===ul?c(f,m,h.props.children,b,h.key):m!==null&&(m.elementType===y||typeof y=="object"&&y!==null&&y.$$typeof===To&&yr(y)===m.type)?(m=r(m,h.props),An(m,h),m.return=f,m):(m=Fu(h.type,h.key,h.props,null,f.mode,b),An(m,h),m.return=f,m)}function i(f,m,h,b){return m===null||m.tag!==4||m.stateNode.containerInfo!==h.containerInfo||m.stateNode.implementation!==h.implementation?(m=xd(h,f.mode,b),m.return=f,m):(m=r(m,h.children||[]),m.return=f,m)}function c(f,m,h,b,y){return m===null||m.tag!==7?(m=Sr(h,f.mode,b,y),m.return=f,m):(m=r(m,h),m.return=f,m)}function d(f,m,h){if(typeof m=="string"&&m!==""||typeof m=="number"||typeof m=="bigint")return m=bd(""+m,f.mode,h),m.return=f,m;if(typeof m=="object"&&m!==null){switch(m.$$typeof){case bu:return h=Fu(m.type,m.key,m.props,null,f.mode,h),An(h,m),h.return=f,h;case On:return m=xd(m,f.mode,h),m.return=f,m;case To:return m=yr(m),d(f,m,h)}if(Bn(m)||wn(m))return m=Sr(m,f.mode,h,null),m.return=f,m;if(typeof m.then=="function")return d(f,Tu(m),h);if(m.$$typeof===uo)return d(f,Au(f,m),h);Eu(f,m)}return null}function p(f,m,h,b){var y=m!==null?m.key:null;if(typeof h=="string"&&h!==""||typeof h=="number"||typeof h=="bigint")return y!==null?null:s(f,m,""+h,b);if(typeof h=="object"&&h!==null){switch(h.$$typeof){case bu:return h.key===y?u(f,m,h,b):null;case On:return h.key===y?i(f,m,h,b):null;case To:return h=yr(h),p(f,m,h,b)}if(Bn(h)||wn(h))return y!==null?null:c(f,m,h,b,null);if(typeof h.then=="function")return p(f,m,Tu(h),b);if(h.$$typeof===uo)return p(f,m,Au(f,h),b);Eu(f,h)}return null}function g(f,m,h,b,y){if(typeof b=="string"&&b!==""||typeof b=="number"||typeof b=="bigint")return f=f.get(h)||null,s(m,f,""+b,y);if(typeof b=="object"&&b!==null){switch(b.$$typeof){case bu:return f=f.get(b.key===null?h:b.key)||null,u(m,f,b,y);case On:return f=f.get(b.key===null?h:b.key)||null,i(m,f,b,y);case To:return b=yr(b),g(f,m,h,b,y)}if(Bn(b)||wn(b))return f=f.get(h)||null,c(m,f,b,y,null);if(typeof b.then=="function")return g(f,m,h,Tu(b),y);if(b.$$typeof===uo)return g(f,m,h,Au(m,b),y);Eu(m,b)}return null}function S(f,m,h,b){for(var y=null,A=null,C=m,I=m=0,O=null;C!==null&&I<h.length;I++){C.index>I?(O=C,C=null):O=C.sibling;var D=p(f,C,h[I],b);if(D===null){C===null&&(C=O);break}e&&C&&D.alternate===null&&t(f,C),m=l(D,m,I),A===null?y=D:A.sibling=D,A=D,C=O}if(I===h.length)return a(f,C),de&&no(f,I),y;if(C===null){for(;I<h.length;I++)C=d(f,h[I],b),C!==null&&(m=l(C,m,I),A===null?y=C:A.sibling=C,A=C);return de&&no(f,I),y}for(C=o(C);I<h.length;I++)O=g(C,f,I,h[I],b),O!==null&&(e&&O.alternate!==null&&C.delete(O.key===null?I:O.key),m=l(O,m,I),A===null?y=O:A.sibling=O,A=O);return e&&C.forEach(function(P){return t(f,P)}),de&&no(f,I),y}function v(f,m,h,b){if(h==null)throw Error(w(151));for(var y=null,A=null,C=m,I=m=0,O=null,D=h.next();C!==null&&!D.done;I++,D=h.next()){C.index>I?(O=C,C=null):O=C.sibling;var P=p(f,C,D.value,b);if(P===null){C===null&&(C=O);break}e&&C&&P.alternate===null&&t(f,C),m=l(P,m,I),A===null?y=P:A.sibling=P,A=P,C=O}if(D.done)return a(f,C),de&&no(f,I),y;if(C===null){for(;!D.done;I++,D=h.next())D=d(f,D.value,b),D!==null&&(m=l(D,m,I),A===null?y=D:A.sibling=D,A=D);return de&&no(f,I),y}for(C=o(C);!D.done;I++,D=h.next())D=g(C,f,I,D.value,b),D!==null&&(e&&D.alternate!==null&&C.delete(D.key===null?I:D.key),m=l(D,m,I),A===null?y=D:A.sibling=D,A=D);return e&&C.forEach(function(le){return t(f,le)}),de&&no(f,I),y}function x(f,m,h,b){if(typeof h=="object"&&h!==null&&h.type===ul&&h.key===null&&(h=h.props.children),typeof h=="object"&&h!==null){switch(h.$$typeof){case bu:e:{for(var y=h.key;m!==null;){if(m.key===y){if(y=h.type,y===ul){if(m.tag===7){a(f,m.sibling),b=r(m,h.props.children),b.return=f,f=b;break e}}else if(m.elementType===y||typeof y=="object"&&y!==null&&y.$$typeof===To&&yr(y)===m.type){a(f,m.sibling),b=r(m,h.props),An(b,h),b.return=f,f=b;break e}a(f,m);break}else t(f,m);m=m.sibling}h.type===ul?(b=Sr(h.props.children,f.mode,b,h.key),b.return=f,f=b):(b=Fu(h.type,h.key,h.props,null,f.mode,b),An(b,h),b.return=f,f=b)}return n(f);case On:e:{for(y=h.key;m!==null;){if(m.key===y)if(m.tag===4&&m.stateNode.containerInfo===h.containerInfo&&m.stateNode.implementation===h.implementation){a(f,m.sibling),b=r(m,h.children||[]),b.return=f,f=b;break e}else{a(f,m);break}else t(f,m);m=m.sibling}b=xd(h,f.mode,b),b.return=f,f=b}return n(f);case To:return h=yr(h),x(f,m,h,b)}if(Bn(h))return S(f,m,h,b);if(wn(h)){if(y=wn(h),typeof y!="function")throw Error(w(150));return h=y.call(h),v(f,m,h,b)}if(typeof h.then=="function")return x(f,m,Tu(h),b);if(h.$$typeof===uo)return x(f,m,Au(f,h),b);Eu(f,h)}return typeof h=="string"&&h!==""||typeof h=="number"||typeof h=="bigint"?(h=""+h,m!==null&&m.tag===6?(a(f,m.sibling),b=r(m,h),b.return=f,f=b):(a(f,m),b=bd(h,f.mode,b),b.return=f,f=b),n(f)):a(f,m)}return function(f,m,h,b){try{os=0;var y=x(f,m,h,b);return Cl=null,y}catch(C){if(C===Hl||C===Bi)throw C;var A=la(29,C,null,f.mode);return A.lanes=b,A.return=f,A}finally{}}}var Ar=kv(!0),vv=kv(!1),Eo=!1;function rm(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function df(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function Fo(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function Go(e,t,a){var o=e.updateQueue;if(o===null)return null;if(o=o.shared,(ye&2)!==0){var r=o.pending;return r===null?t.next=t:(t.next=r.next,r.next=t),o.pending=t,t=li(e),iv(e,null,a),t}return Oi(e,o,t,a),li(e)}function Fn(e,t,a){if(t=t.updateQueue,t!==null&&(t=t.shared,(a&4194048)!==0)){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,Uk(e,a)}}function Ld(e,t){var a=e.updateQueue,o=e.alternate;if(o!==null&&(o=o.updateQueue,a===o)){var r=null,l=null;if(a=a.firstBaseUpdate,a!==null){do{var n={lane:a.lane,tag:a.tag,payload:a.payload,callback:null,next:null};l===null?r=l=n:l=l.next=n,a=a.next}while(a!==null);l===null?r=l=t:l=l.next=t}else r=l=t;a={baseState:o.baseState,firstBaseUpdate:r,lastBaseUpdate:l,shared:o.shared,callbacks:o.callbacks},e.updateQueue=a;return}e=a.lastBaseUpdate,e===null?a.firstBaseUpdate=t:e.next=t,a.lastBaseUpdate=t}var ff=!1;function Gn(){if(ff){var e=Ll;if(e!==null)throw e}}function Vn(e,t,a,o){ff=!1;var r=e.updateQueue;Eo=!1;var l=r.firstBaseUpdate,n=r.lastBaseUpdate,s=r.shared.pending;if(s!==null){r.shared.pending=null;var u=s,i=u.next;u.next=null,n===null?l=i:n.next=i,n=u;var c=e.alternate;c!==null&&(c=c.updateQueue,s=c.lastBaseUpdate,s!==n&&(s===null?c.firstBaseUpdate=i:s.next=i,c.lastBaseUpdate=u))}if(l!==null){var d=r.baseState;n=0,c=i=u=null,s=l;do{var p=s.lane&-536870913,g=p!==s.lane;if(g?(ce&p)===p:(o&p)===p){p!==0&&p===El&&(ff=!0),c!==null&&(c=c.next={lane:0,tag:s.tag,payload:s.payload,callback:null,next:null});e:{var S=e,v=s;p=t;var x=a;switch(v.tag){case 1:if(S=v.payload,typeof S=="function"){d=S.call(x,d,p);break e}d=S;break e;case 3:S.flags=S.flags&-65537|128;case 0:if(S=v.payload,p=typeof S=="function"?S.call(x,d,p):S,p==null)break e;d=ze({},d,p);break e;case 2:Eo=!0}}p=s.callback,p!==null&&(e.flags|=64,g&&(e.flags|=8192),g=r.callbacks,g===null?r.callbacks=[p]:g.push(p))}else g={lane:p,tag:s.tag,payload:s.payload,callback:s.callback,next:null},c===null?(i=c=g,u=d):c=c.next=g,n|=p;if(s=s.next,s===null){if(s=r.shared.pending,s===null)break;g=s,s=g.next,g.next=null,r.lastBaseUpdate=g,r.shared.pending=null}}while(!0);c===null&&(u=d),r.baseState=u,r.firstBaseUpdate=i,r.lastBaseUpdate=c,l===null&&(r.shared.lanes=0),Jo|=n,e.lanes=n,e.memoizedState=d}}function yv(e,t){if(typeof e!="function")throw Error(w(191,e));e.call(t)}function bv(e,t){var a=e.callbacks;if(a!==null)for(e.callbacks=null,e=0;e<a.length;e++)yv(a[e],t)}var Dl=Wa(null),ii=Wa(0);function Tg(e,t){e=yo,Be(ii,e),Be(Dl,t),yo=e|t.baseLanes}function mf(){Be(ii,yo),Be(Dl,Dl.current)}function lm(){yo=ii.current,yt(Dl),yt(ii)}var fa=Wa(null),La=null;function Mo(e){var t=e.alternate;Be(Ze,Ze.current&1),Be(fa,e),La===null&&(t===null||Dl.current!==null||t.memoizedState!==null)&&(La=e)}function pf(e){Be(Ze,Ze.current),Be(fa,e),La===null&&(La=e)}function xv(e){e.tag===22?(Be(Ze,Ze.current),Be(fa,e),La===null&&(La=e)):Oo(e)}function Oo(){Be(Ze,Ze.current),Be(fa,fa.current)}function ra(e){yt(fa),La===e&&(La=null),yt(Ze)}var Ze=Wa(0);function ci(e){for(var t=e;t!==null;){if(t.tag===13){var a=t.memoizedState;if(a!==null&&(a=a.dehydrated,a===null||Of(a)||Bf(a)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var go=0,ee=null,Ae=null,tt=null,di=!1,Il=!1,Tr=!1,fi=0,rs=0,wl=null,OC=0;function We(){throw Error(w(321))}function nm(e,t){if(t===null)return!1;for(var a=0;a<t.length&&a<e.length;a++)if(!da(e[a],t[a]))return!1;return!0}function sm(e,t,a,o,r,l){return go=l,ee=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,Q.H=e===null||e.memoizedState===null?Jv:vm,Tr=!1,l=a(o,r),Tr=!1,Il&&(l=Lv(t,a,o,r)),Sv(e),l}function Sv(e){Q.H=ls;var t=Ae!==null&&Ae.next!==null;if(go=0,tt=Ae=ee=null,di=!1,rs=0,wl=null,t)throw Error(w(300));e===null||rt||(e=e.dependencies,e!==null&&si(e)&&(rt=!0))}function Lv(e,t,a,o){ee=e;var r=0;do{if(Il&&(wl=null),rs=0,Il=!1,25<=r)throw Error(w(301));if(r+=1,tt=Ae=null,e.updateQueue!=null){var l=e.updateQueue;l.lastEffect=null,l.events=null,l.stores=null,l.memoCache!=null&&(l.memoCache.index=0)}Q.H=$v,l=t(a,o)}while(Il);return l}function BC(){var e=Q.H,t=e.useState()[0];return t=typeof t.then=="function"?vs(t):t,e=e.useState()[0],(Ae!==null?Ae.memoizedState:null)!==e&&(ee.flags|=1024),t}function um(){var e=fi!==0;return fi=0,e}function im(e,t,a){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~a}function cm(e){if(di){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}di=!1}go=0,tt=Ae=ee=null,Il=!1,rs=fi=0,wl=null}function Ht(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return tt===null?ee.memoizedState=tt=e:tt=tt.next=e,tt}function Je(){if(Ae===null){var e=ee.alternate;e=e!==null?e.memoizedState:null}else e=Ae.next;var t=tt===null?ee.memoizedState:tt.next;if(t!==null)tt=t,Ae=e;else{if(e===null)throw ee.alternate===null?Error(w(467)):Error(w(310));Ae=e,e={memoizedState:Ae.memoizedState,baseState:Ae.baseState,baseQueue:Ae.baseQueue,queue:Ae.queue,next:null},tt===null?ee.memoizedState=tt=e:tt=tt.next=e}return tt}function Pi(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function vs(e){var t=rs;return rs+=1,wl===null&&(wl=[]),e=gv(wl,e,t),t=ee,(tt===null?t.memoizedState:tt.next)===null&&(t=t.alternate,Q.H=t===null||t.memoizedState===null?Jv:vm),e}function Ui(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return vs(e);if(e.$$typeof===uo)return wt(e)}throw Error(w(438,String(e)))}function dm(e){var t=null,a=ee.updateQueue;if(a!==null&&(t=a.memoCache),t==null){var o=ee.alternate;o!==null&&(o=o.updateQueue,o!==null&&(o=o.memoCache,o!=null&&(t={data:o.data.map(function(r){return r.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),a===null&&(a=Pi(),ee.updateQueue=a),a.memoCache=t,a=t.data[t.index],a===void 0)for(a=t.data[t.index]=Array(e),o=0;o<e;o++)a[o]=yL;return t.index++,a}function ko(e,t){return typeof t=="function"?t(e):t}function Vu(e){var t=Je();return fm(t,Ae,e)}function fm(e,t,a){var o=e.queue;if(o===null)throw Error(w(311));o.lastRenderedReducer=a;var r=e.baseQueue,l=o.pending;if(l!==null){if(r!==null){var n=r.next;r.next=l.next,l.next=n}t.baseQueue=r=l,o.pending=null}if(l=e.baseState,r===null)e.memoizedState=l;else{t=r.next;var s=n=null,u=null,i=t,c=!1;do{var d=i.lane&-536870913;if(d!==i.lane?(ce&d)===d:(go&d)===d){var p=i.revertLane;if(p===0)u!==null&&(u=u.next={lane:0,revertLane:0,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null}),d===El&&(c=!0);else if((go&p)===p){i=i.next,p===El&&(c=!0);continue}else d={lane:0,revertLane:i.revertLane,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=d,n=l):u=u.next=d,ee.lanes|=p,Jo|=p;d=i.action,Tr&&a(l,d),l=i.hasEagerState?i.eagerState:a(l,d)}else p={lane:d,revertLane:i.revertLane,gesture:i.gesture,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=p,n=l):u=u.next=p,ee.lanes|=d,Jo|=d;i=i.next}while(i!==null&&i!==t);if(u===null?n=l:u.next=s,!da(l,e.memoizedState)&&(rt=!0,c&&(a=Ll,a!==null)))throw a;e.memoizedState=l,e.baseState=n,e.baseQueue=u,o.lastRenderedState=l}return r===null&&(o.lanes=0),[e.memoizedState,o.dispatch]}function Cd(e){var t=Je(),a=t.queue;if(a===null)throw Error(w(311));a.lastRenderedReducer=e;var o=a.dispatch,r=a.pending,l=t.memoizedState;if(r!==null){a.pending=null;var n=r=r.next;do l=e(l,n.action),n=n.next;while(n!==r);da(l,t.memoizedState)||(rt=!0),t.memoizedState=l,t.baseQueue===null&&(t.baseState=l),a.lastRenderedState=l}return[l,o]}function Cv(e,t,a){var o=ee,r=Je(),l=de;if(l){if(a===void 0)throw Error(w(407));a=a()}else a=t();var n=!da((Ae||r).memoizedState,a);if(n&&(r.memoizedState=a,rt=!0),r=r.queue,mm(Rv.bind(null,o,r,e),[e]),r.getSnapshot!==t||n||tt!==null&&tt.memoizedState.tag&1){if(o.flags|=2048,Ml(9,{destroy:void 0},wv.bind(null,o,r,a,t),null),Oe===null)throw Error(w(349));l||(go&127)!==0||Iv(o,t,a)}return a}function Iv(e,t,a){e.flags|=16384,e={getSnapshot:t,value:a},t=ee.updateQueue,t===null?(t=Pi(),ee.updateQueue=t,t.stores=[e]):(a=t.stores,a===null?t.stores=[e]:a.push(e))}function wv(e,t,a,o){t.value=a,t.getSnapshot=o,Av(t)&&Tv(e)}function Rv(e,t,a){return a(function(){Av(t)&&Tv(e)})}function Av(e){var t=e.getSnapshot;e=e.value;try{var a=t();return!da(e,a)}catch{return!0}}function Tv(e){var t=Br(e,2);t!==null&&Kt(t,e,2)}function hf(e){var t=Ht();if(typeof e=="function"){var a=e;if(e=a(),Tr){Po(!0);try{a()}finally{Po(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:ko,lastRenderedState:e},t}function Ev(e,t,a,o){return e.baseState=a,fm(e,Ae,typeof o=="function"?o:ko)}function PC(e,t,a,o,r){if(qi(e))throw Error(w(485));if(e=t.action,e!==null){var l={payload:r,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(n){l.listeners.push(n)}};Q.T!==null?a(!0):l.isTransition=!1,o(l),a=t.pending,a===null?(l.next=t.pending=l,Dv(t,l)):(l.next=a.next,t.pending=a.next=l)}}function Dv(e,t){var a=t.action,o=t.payload,r=e.state;if(t.isTransition){var l=Q.T,n={};Q.T=n;try{var s=a(r,o),u=Q.S;u!==null&&u(n,s),Eg(e,t,s)}catch(i){gf(e,t,i)}finally{l!==null&&n.types!==null&&(l.types=n.types),Q.T=l}}else try{l=a(r,o),Eg(e,t,l)}catch(i){gf(e,t,i)}}function Eg(e,t,a){a!==null&&typeof a=="object"&&typeof a.then=="function"?a.then(function(o){Dg(e,t,o)},function(o){return gf(e,t,o)}):Dg(e,t,a)}function Dg(e,t,a){t.status="fulfilled",t.value=a,Mv(t),e.state=a,t=e.pending,t!==null&&(a=t.next,a===t?e.pending=null:(a=a.next,t.next=a,Dv(e,a)))}function gf(e,t,a){var o=e.pending;if(e.pending=null,o!==null){o=o.next;do t.status="rejected",t.reason=a,Mv(t),t=t.next;while(t!==o)}e.action=null}function Mv(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Ov(e,t){return t}function Mg(e,t){if(de){var a=Oe.formState;if(a!==null){e:{var o=ee;if(de){if(qe){t:{for(var r=qe,l=Sa;r.nodeType!==8;){if(!l){r=null;break t}if(r=Ca(r.nextSibling),r===null){r=null;break t}}l=r.data,r=l==="F!"||l==="F"?r:null}if(r){qe=Ca(r.nextSibling),o=r.data==="F!";break e}}Ko(o)}o=!1}o&&(t=a[0])}}return a=Ht(),a.memoizedState=a.baseState=t,o={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Ov,lastRenderedState:t},a.queue=o,a=Yv.bind(null,ee,o),o.dispatch=a,o=hf(!1),l=km.bind(null,ee,!1,o.queue),o=Ht(),r={state:t,dispatch:null,action:e,pending:null},o.queue=r,a=PC.bind(null,ee,r,l,a),r.dispatch=a,o.memoizedState=e,[t,a,!1]}function Og(e){var t=Je();return Bv(t,Ae,e)}function Bv(e,t,a){if(t=fm(e,t,Ov)[0],e=Vu(ko)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var o=vs(t)}catch(n){throw n===Hl?Bi:n}else o=t;t=Je();var r=t.queue,l=r.dispatch;return a!==t.memoizedState&&(ee.flags|=2048,Ml(9,{destroy:void 0},UC.bind(null,r,a),null)),[o,l,e]}function UC(e,t){e.action=t}function Bg(e){var t=Je(),a=Ae;if(a!==null)return Bv(t,a,e);Je(),t=t.memoizedState,a=Je();var o=a.queue.dispatch;return a.memoizedState=e,[t,o,!1]}function Ml(e,t,a,o){return e={tag:e,create:a,deps:o,inst:t,next:null},t=ee.updateQueue,t===null&&(t=Pi(),ee.updateQueue=t),a=t.lastEffect,a===null?t.lastEffect=e.next=e:(o=a.next,a.next=e,e.next=o,t.lastEffect=e),e}function Pv(){return Je().memoizedState}function ju(e,t,a,o){var r=Ht();ee.flags|=e,r.memoizedState=Ml(1|t,{destroy:void 0},a,o===void 0?null:o)}function Ni(e,t,a,o){var r=Je();o=o===void 0?null:o;var l=r.memoizedState.inst;Ae!==null&&o!==null&&nm(o,Ae.memoizedState.deps)?r.memoizedState=Ml(t,l,a,o):(ee.flags|=e,r.memoizedState=Ml(1|t,l,a,o))}function Pg(e,t){ju(8390656,8,e,t)}function mm(e,t){Ni(2048,8,e,t)}function NC(e){ee.flags|=4;var t=ee.updateQueue;if(t===null)t=Pi(),ee.updateQueue=t,t.events=[e];else{var a=t.events;a===null?t.events=[e]:a.push(e)}}function Uv(e){var t=Je().memoizedState;return NC({ref:t,nextImpl:e}),function(){if((ye&2)!==0)throw Error(w(440));return t.impl.apply(void 0,arguments)}}function Nv(e,t){return Ni(4,2,e,t)}function qv(e,t){return Ni(4,4,e,t)}function zv(e,t){if(typeof t=="function"){e=e();var a=t(e);return function(){typeof a=="function"?a():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function _v(e,t,a){a=a!=null?a.concat([e]):null,Ni(4,4,zv.bind(null,t,e),a)}function pm(){}function Hv(e,t){var a=Je();t=t===void 0?null:t;var o=a.memoizedState;return t!==null&&nm(t,o[1])?o[0]:(a.memoizedState=[e,t],e)}function Fv(e,t){var a=Je();t=t===void 0?null:t;var o=a.memoizedState;if(t!==null&&nm(t,o[1]))return o[0];if(o=e(),Tr){Po(!0);try{e()}finally{Po(!1)}}return a.memoizedState=[o,t],o}function hm(e,t,a){return a===void 0||(go&1073741824)!==0&&(ce&261930)===0?e.memoizedState=t:(e.memoizedState=a,e=Ey(),ee.lanes|=e,Jo|=e,a)}function Gv(e,t,a,o){return da(a,t)?a:Dl.current!==null?(e=hm(e,a,o),da(e,t)||(rt=!0),e):(go&42)===0||(go&1073741824)!==0&&(ce&261930)===0?(rt=!0,e.memoizedState=a):(e=Ey(),ee.lanes|=e,Jo|=e,t)}function Vv(e,t,a,o,r){var l=be.p;be.p=l!==0&&8>l?l:8;var n=Q.T,s={};Q.T=s,km(e,!1,t,a);try{var u=r(),i=Q.S;if(i!==null&&i(s,u),u!==null&&typeof u=="object"&&typeof u.then=="function"){var c=MC(u,o);jn(e,t,c,ca(e))}else jn(e,t,o,ca(e))}catch(d){jn(e,t,{then:function(){},status:"rejected",reason:d},ca())}finally{be.p=l,n!==null&&s.types!==null&&(n.types=s.types),Q.T=n}}function qC(){}function kf(e,t,a,o){if(e.tag!==5)throw Error(w(476));var r=jv(e).queue;Vv(e,r,t,xr,a===null?qC:function(){return Xv(e),a(o)})}function jv(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:xr,baseState:xr,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:ko,lastRenderedState:xr},next:null};var a={};return t.next={memoizedState:a,baseState:a,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:ko,lastRenderedState:a},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function Xv(e){var t=jv(e);t.next===null&&(t=e.alternate.memoizedState),jn(e,t.next.queue,{},ca())}function gm(){return wt(us)}function Qv(){return Je().memoizedState}function Wv(){return Je().memoizedState}function zC(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var a=ca();e=Fo(a);var o=Go(t,e,a);o!==null&&(Kt(o,t,a),Fn(o,t,a)),t={cache:tm()},e.payload=t;return}t=t.return}}function _C(e,t,a){var o=ca();a={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},qi(e)?Kv(t,a):(a=Zf(e,t,a,o),a!==null&&(Kt(a,e,o),Zv(a,t,o)))}function Yv(e,t,a){var o=ca();jn(e,t,a,o)}function jn(e,t,a,o){var r={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null};if(qi(e))Kv(t,r);else{var l=e.alternate;if(e.lanes===0&&(l===null||l.lanes===0)&&(l=t.lastRenderedReducer,l!==null))try{var n=t.lastRenderedState,s=l(n,a);if(r.hasEagerState=!0,r.eagerState=s,da(s,n))return Oi(e,t,r,0),Oe===null&&Mi(),!1}catch{}finally{}if(a=Zf(e,t,r,o),a!==null)return Kt(a,e,o),Zv(a,t,o),!0}return!1}function km(e,t,a,o){if(o={lane:2,revertLane:wm(),gesture:null,action:o,hasEagerState:!1,eagerState:null,next:null},qi(e)){if(t)throw Error(w(479))}else t=Zf(e,a,o,2),t!==null&&Kt(t,e,2)}function qi(e){var t=e.alternate;return e===ee||t!==null&&t===ee}function Kv(e,t){Il=di=!0;var a=e.pending;a===null?t.next=t:(t.next=a.next,a.next=t),e.pending=t}function Zv(e,t,a){if((a&4194048)!==0){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,Uk(e,a)}}var ls={readContext:wt,use:Ui,useCallback:We,useContext:We,useEffect:We,useImperativeHandle:We,useLayoutEffect:We,useInsertionEffect:We,useMemo:We,useReducer:We,useRef:We,useState:We,useDebugValue:We,useDeferredValue:We,useTransition:We,useSyncExternalStore:We,useId:We,useHostTransitionStatus:We,useFormState:We,useActionState:We,useOptimistic:We,useMemoCache:We,useCacheRefresh:We};ls.useEffectEvent=We;var Jv={readContext:wt,use:Ui,useCallback:function(e,t){return Ht().memoizedState=[e,t===void 0?null:t],e},useContext:wt,useEffect:Pg,useImperativeHandle:function(e,t,a){a=a!=null?a.concat([e]):null,ju(4194308,4,zv.bind(null,t,e),a)},useLayoutEffect:function(e,t){return ju(4194308,4,e,t)},useInsertionEffect:function(e,t){ju(4,2,e,t)},useMemo:function(e,t){var a=Ht();t=t===void 0?null:t;var o=e();if(Tr){Po(!0);try{e()}finally{Po(!1)}}return a.memoizedState=[o,t],o},useReducer:function(e,t,a){var o=Ht();if(a!==void 0){var r=a(t);if(Tr){Po(!0);try{a(t)}finally{Po(!1)}}}else r=t;return o.memoizedState=o.baseState=r,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:r},o.queue=e,e=e.dispatch=_C.bind(null,ee,e),[o.memoizedState,e]},useRef:function(e){var t=Ht();return e={current:e},t.memoizedState=e},useState:function(e){e=hf(e);var t=e.queue,a=Yv.bind(null,ee,t);return t.dispatch=a,[e.memoizedState,a]},useDebugValue:pm,useDeferredValue:function(e,t){var a=Ht();return hm(a,e,t)},useTransition:function(){var e=hf(!1);return e=Vv.bind(null,ee,e.queue,!0,!1),Ht().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,a){var o=ee,r=Ht();if(de){if(a===void 0)throw Error(w(407));a=a()}else{if(a=t(),Oe===null)throw Error(w(349));(ce&127)!==0||Iv(o,t,a)}r.memoizedState=a;var l={value:a,getSnapshot:t};return r.queue=l,Pg(Rv.bind(null,o,l,e),[e]),o.flags|=2048,Ml(9,{destroy:void 0},wv.bind(null,o,l,a,t),null),a},useId:function(){var e=Ht(),t=Oe.identifierPrefix;if(de){var a=ja,o=Va;a=(o&~(1<<32-ia(o)-1)).toString(32)+a,t="_"+t+"R_"+a,a=fi++,0<a&&(t+="H"+a.toString(32)),t+="_"}else a=OC++,t="_"+t+"r_"+a.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:gm,useFormState:Mg,useActionState:Mg,useOptimistic:function(e){var t=Ht();t.memoizedState=t.baseState=e;var a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=a,t=km.bind(null,ee,!0,a),a.dispatch=t,[e,t]},useMemoCache:dm,useCacheRefresh:function(){return Ht().memoizedState=zC.bind(null,ee)},useEffectEvent:function(e){var t=Ht(),a={impl:e};return t.memoizedState=a,function(){if((ye&2)!==0)throw Error(w(440));return a.impl.apply(void 0,arguments)}}},vm={readContext:wt,use:Ui,useCallback:Hv,useContext:wt,useEffect:mm,useImperativeHandle:_v,useInsertionEffect:Nv,useLayoutEffect:qv,useMemo:Fv,useReducer:Vu,useRef:Pv,useState:function(){return Vu(ko)},useDebugValue:pm,useDeferredValue:function(e,t){var a=Je();return Gv(a,Ae.memoizedState,e,t)},useTransition:function(){var e=Vu(ko)[0],t=Je().memoizedState;return[typeof e=="boolean"?e:vs(e),t]},useSyncExternalStore:Cv,useId:Qv,useHostTransitionStatus:gm,useFormState:Og,useActionState:Og,useOptimistic:function(e,t){var a=Je();return Ev(a,Ae,e,t)},useMemoCache:dm,useCacheRefresh:Wv};vm.useEffectEvent=Uv;var $v={readContext:wt,use:Ui,useCallback:Hv,useContext:wt,useEffect:mm,useImperativeHandle:_v,useInsertionEffect:Nv,useLayoutEffect:qv,useMemo:Fv,useReducer:Cd,useRef:Pv,useState:function(){return Cd(ko)},useDebugValue:pm,useDeferredValue:function(e,t){var a=Je();return Ae===null?hm(a,e,t):Gv(a,Ae.memoizedState,e,t)},useTransition:function(){var e=Cd(ko)[0],t=Je().memoizedState;return[typeof e=="boolean"?e:vs(e),t]},useSyncExternalStore:Cv,useId:Qv,useHostTransitionStatus:gm,useFormState:Bg,useActionState:Bg,useOptimistic:function(e,t){var a=Je();return Ae!==null?Ev(a,Ae,e,t):(a.baseState=e,[e,a.queue.dispatch])},useMemoCache:dm,useCacheRefresh:Wv};$v.useEffectEvent=Uv;function Id(e,t,a,o){t=e.memoizedState,a=a(o,t),a=a==null?t:ze({},t,a),e.memoizedState=a,e.lanes===0&&(e.updateQueue.baseState=a)}var vf={enqueueSetState:function(e,t,a){e=e._reactInternals;var o=ca(),r=Fo(o);r.payload=t,a!=null&&(r.callback=a),t=Go(e,r,o),t!==null&&(Kt(t,e,o),Fn(t,e,o))},enqueueReplaceState:function(e,t,a){e=e._reactInternals;var o=ca(),r=Fo(o);r.tag=1,r.payload=t,a!=null&&(r.callback=a),t=Go(e,r,o),t!==null&&(Kt(t,e,o),Fn(t,e,o))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var a=ca(),o=Fo(a);o.tag=2,t!=null&&(o.callback=t),t=Go(e,o,a),t!==null&&(Kt(t,e,a),Fn(t,e,a))}};function Ug(e,t,a,o,r,l,n){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(o,l,n):t.prototype&&t.prototype.isPureReactComponent?!es(a,o)||!es(r,l):!0}function Ng(e,t,a,o){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(a,o),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(a,o),t.state!==e&&vf.enqueueReplaceState(t,t.state,null)}function Er(e,t){var a=t;if("ref"in t){a={};for(var o in t)o!=="ref"&&(a[o]=t[o])}if(e=e.defaultProps){a===t&&(a=ze({},a));for(var r in e)a[r]===void 0&&(a[r]=e[r])}return a}function ey(e){ri(e)}function ty(e){console.error(e)}function ay(e){ri(e)}function mi(e,t){try{var a=e.onUncaughtError;a(t.value,{componentStack:t.stack})}catch(o){setTimeout(function(){throw o})}}function qg(e,t,a){try{var o=e.onCaughtError;o(a.value,{componentStack:a.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(r){setTimeout(function(){throw r})}}function yf(e,t,a){return a=Fo(a),a.tag=3,a.payload={element:null},a.callback=function(){mi(e,t)},a}function oy(e){return e=Fo(e),e.tag=3,e}function ry(e,t,a,o){var r=a.type.getDerivedStateFromError;if(typeof r=="function"){var l=o.value;e.payload=function(){return r(l)},e.callback=function(){qg(t,a,o)}}var n=a.stateNode;n!==null&&typeof n.componentDidCatch=="function"&&(e.callback=function(){qg(t,a,o),typeof r!="function"&&(Vo===null?Vo=new Set([this]):Vo.add(this));var s=o.stack;this.componentDidCatch(o.value,{componentStack:s!==null?s:""})})}function HC(e,t,a,o,r){if(a.flags|=32768,o!==null&&typeof o=="object"&&typeof o.then=="function"){if(t=a.alternate,t!==null&&_l(t,a,r,!0),a=fa.current,a!==null){switch(a.tag){case 31:case 13:return La===null?vi():a.alternate===null&&Ye===0&&(Ye=3),a.flags&=-257,a.flags|=65536,a.lanes=r,o===ui?a.flags|=16384:(t=a.updateQueue,t===null?a.updateQueue=new Set([o]):t.add(o),Ud(e,o,r)),!1;case 22:return a.flags|=65536,o===ui?a.flags|=16384:(t=a.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([o])},a.updateQueue=t):(a=t.retryQueue,a===null?t.retryQueue=new Set([o]):a.add(o)),Ud(e,o,r)),!1}throw Error(w(435,a.tag))}return Ud(e,o,r),vi(),!1}if(de)return t=fa.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=r,o!==lf&&(e=Error(w(422),{cause:o}),as(xa(e,a)))):(o!==lf&&(t=Error(w(423),{cause:o}),as(xa(t,a))),e=e.current.alternate,e.flags|=65536,r&=-r,e.lanes|=r,o=xa(o,a),r=yf(e.stateNode,o,r),Ld(e,r),Ye!==4&&(Ye=2)),!1;var l=Error(w(520),{cause:o});if(l=xa(l,a),Wn===null?Wn=[l]:Wn.push(l),Ye!==4&&(Ye=2),t===null)return!0;o=xa(o,a),a=t;do{switch(a.tag){case 3:return a.flags|=65536,e=r&-r,a.lanes|=e,e=yf(a.stateNode,o,e),Ld(a,e),!1;case 1:if(t=a.type,l=a.stateNode,(a.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||l!==null&&typeof l.componentDidCatch=="function"&&(Vo===null||!Vo.has(l))))return a.flags|=65536,r&=-r,a.lanes|=r,r=oy(r),ry(r,e,a,o),Ld(a,r),!1}a=a.return}while(a!==null);return!1}var ym=Error(w(461)),rt=!1;function Lt(e,t,a,o){t.child=e===null?vv(t,null,a,o):Ar(t,e.child,a,o)}function zg(e,t,a,o,r){a=a.render;var l=t.ref;if("ref"in o){var n={};for(var s in o)s!=="ref"&&(n[s]=o[s])}else n=o;return Rr(t),o=sm(e,t,a,n,l,r),s=um(),e!==null&&!rt?(im(e,t,r),vo(e,t,r)):(de&&s&&$f(t),t.flags|=1,Lt(e,t,o,r),t.child)}function _g(e,t,a,o,r){if(e===null){var l=a.type;return typeof l=="function"&&!Jf(l)&&l.defaultProps===void 0&&a.compare===null?(t.tag=15,t.type=l,ly(e,t,l,o,r)):(e=Fu(a.type,null,o,t,t.mode,r),e.ref=t.ref,e.return=t,t.child=e)}if(l=e.child,!bm(e,r)){var n=l.memoizedProps;if(a=a.compare,a=a!==null?a:es,a(n,o)&&e.ref===t.ref)return vo(e,t,r)}return t.flags|=1,e=fo(l,o),e.ref=t.ref,e.return=t,t.child=e}function ly(e,t,a,o,r){if(e!==null){var l=e.memoizedProps;if(es(l,o)&&e.ref===t.ref)if(rt=!1,t.pendingProps=o=l,bm(e,r))(e.flags&131072)!==0&&(rt=!0);else return t.lanes=e.lanes,vo(e,t,r)}return bf(e,t,a,o,r)}function ny(e,t,a,o){var r=o.children,l=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),o.mode==="hidden"){if((t.flags&128)!==0){if(l=l!==null?l.baseLanes|a:a,e!==null){for(o=t.child=e.child,r=0;o!==null;)r=r|o.lanes|o.childLanes,o=o.sibling;o=r&~l}else o=0,t.child=null;return Hg(e,t,l,a,o)}if((a&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&Gu(t,l!==null?l.cachePool:null),l!==null?Tg(t,l):mf(),xv(t);else return o=t.lanes=536870912,Hg(e,t,l!==null?l.baseLanes|a:a,a,o)}else l!==null?(Gu(t,l.cachePool),Tg(t,l),Oo(t),t.memoizedState=null):(e!==null&&Gu(t,null),mf(),Oo(t));return Lt(e,t,r,a),t.child}function Un(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function Hg(e,t,a,o,r){var l=am();return l=l===null?null:{parent:ot._currentValue,pool:l},t.memoizedState={baseLanes:a,cachePool:l},e!==null&&Gu(t,null),mf(),xv(t),e!==null&&_l(e,t,o,!0),t.childLanes=r,null}function Xu(e,t){return t=pi({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function Fg(e,t,a){return Ar(t,e.child,null,a),e=Xu(t,t.pendingProps),e.flags|=2,ra(t),t.memoizedState=null,e}function FC(e,t,a){var o=t.pendingProps,r=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(de){if(o.mode==="hidden")return e=Xu(t,o),t.lanes=536870912,Un(null,e);if(pf(t),(e=qe)?(e=Jy(e,Sa),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Yo!==null?{id:Va,overflow:ja}:null,retryLane:536870912,hydrationErrors:null},a=dv(e),a.return=t,t.child=a,It=t,qe=null)):e=null,e===null)throw Ko(t);return t.lanes=536870912,null}return Xu(t,o)}var l=e.memoizedState;if(l!==null){var n=l.dehydrated;if(pf(t),r)if(t.flags&256)t.flags&=-257,t=Fg(e,t,a);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(w(558));else if(rt||_l(e,t,a,!1),r=(a&e.childLanes)!==0,rt||r){if(o=Oe,o!==null&&(n=Nk(o,a),n!==0&&n!==l.retryLane))throw l.retryLane=n,Br(e,n),Kt(o,e,n),ym;vi(),t=Fg(e,t,a)}else e=l.treeContext,qe=Ca(n.nextSibling),It=t,de=!0,Ho=null,Sa=!1,e!==null&&mv(t,e),t=Xu(t,o),t.flags|=4096;return t}return e=fo(e.child,{mode:o.mode,children:o.children}),e.ref=t.ref,t.child=e,e.return=t,e}function Qu(e,t){var a=t.ref;if(a===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof a!="function"&&typeof a!="object")throw Error(w(284));(e===null||e.ref!==a)&&(t.flags|=4194816)}}function bf(e,t,a,o,r){return Rr(t),a=sm(e,t,a,o,void 0,r),o=um(),e!==null&&!rt?(im(e,t,r),vo(e,t,r)):(de&&o&&$f(t),t.flags|=1,Lt(e,t,a,r),t.child)}function Gg(e,t,a,o,r,l){return Rr(t),t.updateQueue=null,a=Lv(t,o,a,r),Sv(e),o=um(),e!==null&&!rt?(im(e,t,l),vo(e,t,l)):(de&&o&&$f(t),t.flags|=1,Lt(e,t,a,l),t.child)}function Vg(e,t,a,o,r){if(Rr(t),t.stateNode===null){var l=gl,n=a.contextType;typeof n=="object"&&n!==null&&(l=wt(n)),l=new a(o,l),t.memoizedState=l.state!==null&&l.state!==void 0?l.state:null,l.updater=vf,t.stateNode=l,l._reactInternals=t,l=t.stateNode,l.props=o,l.state=t.memoizedState,l.refs={},rm(t),n=a.contextType,l.context=typeof n=="object"&&n!==null?wt(n):gl,l.state=t.memoizedState,n=a.getDerivedStateFromProps,typeof n=="function"&&(Id(t,a,n,o),l.state=t.memoizedState),typeof a.getDerivedStateFromProps=="function"||typeof l.getSnapshotBeforeUpdate=="function"||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(n=l.state,typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount(),n!==l.state&&vf.enqueueReplaceState(l,l.state,null),Vn(t,o,l,r),Gn(),l.state=t.memoizedState),typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!0}else if(e===null){l=t.stateNode;var s=t.memoizedProps,u=Er(a,s);l.props=u;var i=l.context,c=a.contextType;n=gl,typeof c=="object"&&c!==null&&(n=wt(c));var d=a.getDerivedStateFromProps;c=typeof d=="function"||typeof l.getSnapshotBeforeUpdate=="function",s=t.pendingProps!==s,c||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(s||i!==n)&&Ng(t,l,o,n),Eo=!1;var p=t.memoizedState;l.state=p,Vn(t,o,l,r),Gn(),i=t.memoizedState,s||p!==i||Eo?(typeof d=="function"&&(Id(t,a,d,o),i=t.memoizedState),(u=Eo||Ug(t,a,u,o,p,i,n))?(c||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount()),typeof l.componentDidMount=="function"&&(t.flags|=4194308)):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=o,t.memoizedState=i),l.props=o,l.state=i,l.context=n,o=u):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!1)}else{l=t.stateNode,df(e,t),n=t.memoizedProps,c=Er(a,n),l.props=c,d=t.pendingProps,p=l.context,i=a.contextType,u=gl,typeof i=="object"&&i!==null&&(u=wt(i)),s=a.getDerivedStateFromProps,(i=typeof s=="function"||typeof l.getSnapshotBeforeUpdate=="function")||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(n!==d||p!==u)&&Ng(t,l,o,u),Eo=!1,p=t.memoizedState,l.state=p,Vn(t,o,l,r),Gn();var g=t.memoizedState;n!==d||p!==g||Eo||e!==null&&e.dependencies!==null&&si(e.dependencies)?(typeof s=="function"&&(Id(t,a,s,o),g=t.memoizedState),(c=Eo||Ug(t,a,c,o,p,g,u)||e!==null&&e.dependencies!==null&&si(e.dependencies))?(i||typeof l.UNSAFE_componentWillUpdate!="function"&&typeof l.componentWillUpdate!="function"||(typeof l.componentWillUpdate=="function"&&l.componentWillUpdate(o,g,u),typeof l.UNSAFE_componentWillUpdate=="function"&&l.UNSAFE_componentWillUpdate(o,g,u)),typeof l.componentDidUpdate=="function"&&(t.flags|=4),typeof l.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=1024),t.memoizedProps=o,t.memoizedState=g),l.props=o,l.state=g,l.context=u,o=c):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=1024),o=!1)}return l=o,Qu(e,t),o=(t.flags&128)!==0,l||o?(l=t.stateNode,a=o&&typeof a.getDerivedStateFromError!="function"?null:l.render(),t.flags|=1,e!==null&&o?(t.child=Ar(t,e.child,null,r),t.child=Ar(t,null,a,r)):Lt(e,t,a,r),t.memoizedState=l.state,e=t.child):e=vo(e,t,r),e}function jg(e,t,a,o){return wr(),t.flags|=256,Lt(e,t,a,o),t.child}var wd={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Rd(e){return{baseLanes:e,cachePool:hv()}}function Ad(e,t,a){return e=e!==null?e.childLanes&~a:0,t&&(e|=na),e}function sy(e,t,a){var o=t.pendingProps,r=!1,l=(t.flags&128)!==0,n;if((n=l)||(n=e!==null&&e.memoizedState===null?!1:(Ze.current&2)!==0),n&&(r=!0,t.flags&=-129),n=(t.flags&32)!==0,t.flags&=-33,e===null){if(de){if(r?Mo(t):Oo(t),(e=qe)?(e=Jy(e,Sa),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Yo!==null?{id:Va,overflow:ja}:null,retryLane:536870912,hydrationErrors:null},a=dv(e),a.return=t,t.child=a,It=t,qe=null)):e=null,e===null)throw Ko(t);return Bf(e)?t.lanes=32:t.lanes=536870912,null}var s=o.children;return o=o.fallback,r?(Oo(t),r=t.mode,s=pi({mode:"hidden",children:s},r),o=Sr(o,r,a,null),s.return=t,o.return=t,s.sibling=o,t.child=s,o=t.child,o.memoizedState=Rd(a),o.childLanes=Ad(e,n,a),t.memoizedState=wd,Un(null,o)):(Mo(t),xf(t,s))}var u=e.memoizedState;if(u!==null&&(s=u.dehydrated,s!==null)){if(l)t.flags&256?(Mo(t),t.flags&=-257,t=Td(e,t,a)):t.memoizedState!==null?(Oo(t),t.child=e.child,t.flags|=128,t=null):(Oo(t),s=o.fallback,r=t.mode,o=pi({mode:"visible",children:o.children},r),s=Sr(s,r,a,null),s.flags|=2,o.return=t,s.return=t,o.sibling=s,t.child=o,Ar(t,e.child,null,a),o=t.child,o.memoizedState=Rd(a),o.childLanes=Ad(e,n,a),t.memoizedState=wd,t=Un(null,o));else if(Mo(t),Bf(s)){if(n=s.nextSibling&&s.nextSibling.dataset,n)var i=n.dgst;n=i,o=Error(w(419)),o.stack="",o.digest=n,as({value:o,source:null,stack:null}),t=Td(e,t,a)}else if(rt||_l(e,t,a,!1),n=(a&e.childLanes)!==0,rt||n){if(n=Oe,n!==null&&(o=Nk(n,a),o!==0&&o!==u.retryLane))throw u.retryLane=o,Br(e,o),Kt(n,e,o),ym;Of(s)||vi(),t=Td(e,t,a)}else Of(s)?(t.flags|=192,t.child=e.child,t=null):(e=u.treeContext,qe=Ca(s.nextSibling),It=t,de=!0,Ho=null,Sa=!1,e!==null&&mv(t,e),t=xf(t,o.children),t.flags|=4096);return t}return r?(Oo(t),s=o.fallback,r=t.mode,u=e.child,i=u.sibling,o=fo(u,{mode:"hidden",children:o.children}),o.subtreeFlags=u.subtreeFlags&65011712,i!==null?s=fo(i,s):(s=Sr(s,r,a,null),s.flags|=2),s.return=t,o.return=t,o.sibling=s,t.child=o,Un(null,o),o=t.child,s=e.child.memoizedState,s===null?s=Rd(a):(r=s.cachePool,r!==null?(u=ot._currentValue,r=r.parent!==u?{parent:u,pool:u}:r):r=hv(),s={baseLanes:s.baseLanes|a,cachePool:r}),o.memoizedState=s,o.childLanes=Ad(e,n,a),t.memoizedState=wd,Un(e.child,o)):(Mo(t),a=e.child,e=a.sibling,a=fo(a,{mode:"visible",children:o.children}),a.return=t,a.sibling=null,e!==null&&(n=t.deletions,n===null?(t.deletions=[e],t.flags|=16):n.push(e)),t.child=a,t.memoizedState=null,a)}function xf(e,t){return t=pi({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function pi(e,t){return e=la(22,e,null,t),e.lanes=0,e}function Td(e,t,a){return Ar(t,e.child,null,a),e=xf(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function Xg(e,t,a){e.lanes|=t;var o=e.alternate;o!==null&&(o.lanes|=t),sf(e.return,t,a)}function Ed(e,t,a,o,r,l){var n=e.memoizedState;n===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:o,tail:a,tailMode:r,treeForkCount:l}:(n.isBackwards=t,n.rendering=null,n.renderingStartTime=0,n.last=o,n.tail=a,n.tailMode=r,n.treeForkCount=l)}function uy(e,t,a){var o=t.pendingProps,r=o.revealOrder,l=o.tail;o=o.children;var n=Ze.current,s=(n&2)!==0;if(s?(n=n&1|2,t.flags|=128):n&=1,Be(Ze,n),Lt(e,t,o,a),o=de?ts:0,!s&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&Xg(e,a,t);else if(e.tag===19)Xg(e,a,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(r){case"forwards":for(a=t.child,r=null;a!==null;)e=a.alternate,e!==null&&ci(e)===null&&(r=a),a=a.sibling;a=r,a===null?(r=t.child,t.child=null):(r=a.sibling,a.sibling=null),Ed(t,!1,r,a,l,o);break;case"backwards":case"unstable_legacy-backwards":for(a=null,r=t.child,t.child=null;r!==null;){if(e=r.alternate,e!==null&&ci(e)===null){t.child=r;break}e=r.sibling,r.sibling=a,a=r,r=e}Ed(t,!0,a,null,l,o);break;case"together":Ed(t,!1,null,null,void 0,o);break;default:t.memoizedState=null}return t.child}function vo(e,t,a){if(e!==null&&(t.dependencies=e.dependencies),Jo|=t.lanes,(a&t.childLanes)===0)if(e!==null){if(_l(e,t,a,!1),(a&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(w(153));if(t.child!==null){for(e=t.child,a=fo(e,e.pendingProps),t.child=a,a.return=t;e.sibling!==null;)e=e.sibling,a=a.sibling=fo(e,e.pendingProps),a.return=t;a.sibling=null}return t.child}function bm(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&si(e)))}function GC(e,t,a){switch(t.tag){case 3:ei(t,t.stateNode.containerInfo),Do(t,ot,e.memoizedState.cache),wr();break;case 27:case 5:Wd(t);break;case 4:ei(t,t.stateNode.containerInfo);break;case 10:Do(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,pf(t),null;break;case 13:var o=t.memoizedState;if(o!==null)return o.dehydrated!==null?(Mo(t),t.flags|=128,null):(a&t.child.childLanes)!==0?sy(e,t,a):(Mo(t),e=vo(e,t,a),e!==null?e.sibling:null);Mo(t);break;case 19:var r=(e.flags&128)!==0;if(o=(a&t.childLanes)!==0,o||(_l(e,t,a,!1),o=(a&t.childLanes)!==0),r){if(o)return uy(e,t,a);t.flags|=128}if(r=t.memoizedState,r!==null&&(r.rendering=null,r.tail=null,r.lastEffect=null),Be(Ze,Ze.current),o)break;return null;case 22:return t.lanes=0,ny(e,t,a,t.pendingProps);case 24:Do(t,ot,e.memoizedState.cache)}return vo(e,t,a)}function iy(e,t,a){if(e!==null)if(e.memoizedProps!==t.pendingProps)rt=!0;else{if(!bm(e,a)&&(t.flags&128)===0)return rt=!1,GC(e,t,a);rt=(e.flags&131072)!==0}else rt=!1,de&&(t.flags&1048576)!==0&&fv(t,ts,t.index);switch(t.lanes=0,t.tag){case 16:e:{var o=t.pendingProps;if(e=yr(t.elementType),t.type=e,typeof e=="function")Jf(e)?(o=Er(e,o),t.tag=1,t=Vg(null,t,e,o,a)):(t.tag=0,t=bf(null,t,e,o,a));else{if(e!=null){var r=e.$$typeof;if(r===qf){t.tag=11,t=zg(null,t,e,o,a);break e}else if(r===zf){t.tag=14,t=_g(null,t,e,o,a);break e}}throw t=Xd(e)||e,Error(w(306,t,""))}}return t;case 0:return bf(e,t,t.type,t.pendingProps,a);case 1:return o=t.type,r=Er(o,t.pendingProps),Vg(e,t,o,r,a);case 3:e:{if(ei(t,t.stateNode.containerInfo),e===null)throw Error(w(387));o=t.pendingProps;var l=t.memoizedState;r=l.element,df(e,t),Vn(t,o,null,a);var n=t.memoizedState;if(o=n.cache,Do(t,ot,o),o!==l.cache&&uf(t,[ot],a,!0),Gn(),o=n.element,l.isDehydrated)if(l={element:o,isDehydrated:!1,cache:n.cache},t.updateQueue.baseState=l,t.memoizedState=l,t.flags&256){t=jg(e,t,o,a);break e}else if(o!==r){r=xa(Error(w(424)),t),as(r),t=jg(e,t,o,a);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(qe=Ca(e.firstChild),It=t,de=!0,Ho=null,Sa=!0,a=vv(t,null,o,a),t.child=a;a;)a.flags=a.flags&-3|4096,a=a.sibling}else{if(wr(),o===r){t=vo(e,t,a);break e}Lt(e,t,o,a)}t=t.child}return t;case 26:return Qu(e,t),e===null?(a=pk(t.type,null,t.pendingProps,null))?t.memoizedState=a:de||(a=t.type,e=t.pendingProps,o=Si(_o.current).createElement(a),o[Ct]=t,o[Zt]=e,Rt(o,a,e),vt(o),t.stateNode=o):t.memoizedState=pk(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return Wd(t),e===null&&de&&(o=t.stateNode=$y(t.type,t.pendingProps,_o.current),It=t,Sa=!0,r=qe,er(t.type)?(Pf=r,qe=Ca(o.firstChild)):qe=r),Lt(e,t,t.pendingProps.children,a),Qu(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&de&&((r=o=qe)&&(o=kI(o,t.type,t.pendingProps,Sa),o!==null?(t.stateNode=o,It=t,qe=Ca(o.firstChild),Sa=!1,r=!0):r=!1),r||Ko(t)),Wd(t),r=t.type,l=t.pendingProps,n=e!==null?e.memoizedProps:null,o=l.children,Df(r,l)?o=null:n!==null&&Df(r,n)&&(t.flags|=32),t.memoizedState!==null&&(r=sm(e,t,BC,null,null,a),us._currentValue=r),Qu(e,t),Lt(e,t,o,a),t.child;case 6:return e===null&&de&&((e=a=qe)&&(a=vI(a,t.pendingProps,Sa),a!==null?(t.stateNode=a,It=t,qe=null,e=!0):e=!1),e||Ko(t)),null;case 13:return sy(e,t,a);case 4:return ei(t,t.stateNode.containerInfo),o=t.pendingProps,e===null?t.child=Ar(t,null,o,a):Lt(e,t,o,a),t.child;case 11:return zg(e,t,t.type,t.pendingProps,a);case 7:return Lt(e,t,t.pendingProps,a),t.child;case 8:return Lt(e,t,t.pendingProps.children,a),t.child;case 12:return Lt(e,t,t.pendingProps.children,a),t.child;case 10:return o=t.pendingProps,Do(t,t.type,o.value),Lt(e,t,o.children,a),t.child;case 9:return r=t.type._context,o=t.pendingProps.children,Rr(t),r=wt(r),o=o(r),t.flags|=1,Lt(e,t,o,a),t.child;case 14:return _g(e,t,t.type,t.pendingProps,a);case 15:return ly(e,t,t.type,t.pendingProps,a);case 19:return uy(e,t,a);case 31:return FC(e,t,a);case 22:return ny(e,t,a,t.pendingProps);case 24:return Rr(t),o=wt(ot),e===null?(r=am(),r===null&&(r=Oe,l=tm(),r.pooledCache=l,l.refCount++,l!==null&&(r.pooledCacheLanes|=a),r=l),t.memoizedState={parent:o,cache:r},rm(t),Do(t,ot,r)):((e.lanes&a)!==0&&(df(e,t),Vn(t,null,null,a),Gn()),r=e.memoizedState,l=t.memoizedState,r.parent!==o?(r={parent:o,cache:o},t.memoizedState=r,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=r),Do(t,ot,o)):(o=l.cache,Do(t,ot,o),o!==r.cache&&uf(t,[ot],a,!0))),Lt(e,t,t.pendingProps.children,a),t.child;case 29:throw t.pendingProps}throw Error(w(156,t.tag))}function ao(e){e.flags|=4}function Dd(e,t,a,o,r){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(r&335544128)===r)if(e.stateNode.complete)e.flags|=8192;else if(Oy())e.flags|=8192;else throw Cr=ui,om}else e.flags&=-16777217}function Qg(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!ab(t))if(Oy())e.flags|=8192;else throw Cr=ui,om}function Du(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?Bk():536870912,e.lanes|=t,Ol|=t)}function Tn(e,t){if(!de)switch(e.tailMode){case"hidden":t=e.tail;for(var a=null;t!==null;)t.alternate!==null&&(a=t),t=t.sibling;a===null?e.tail=null:a.sibling=null;break;case"collapsed":a=e.tail;for(var o=null;a!==null;)a.alternate!==null&&(o=a),a=a.sibling;o===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:o.sibling=null}}function Ne(e){var t=e.alternate!==null&&e.alternate.child===e.child,a=0,o=0;if(t)for(var r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags&65011712,o|=r.flags&65011712,r.return=e,r=r.sibling;else for(r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags,o|=r.flags,r.return=e,r=r.sibling;return e.subtreeFlags|=o,e.childLanes=a,t}function VC(e,t,a){var o=t.pendingProps;switch(em(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return Ne(t),null;case 1:return Ne(t),null;case 3:return a=t.stateNode,o=null,e!==null&&(o=e.memoizedState.cache),t.memoizedState.cache!==o&&(t.flags|=2048),mo(ot),Rl(),a.pendingContext&&(a.context=a.pendingContext,a.pendingContext=null),(e===null||e.child===null)&&(rl(t)?ao(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,Sd())),Ne(t),null;case 26:var r=t.type,l=t.memoizedState;return e===null?(ao(t),l!==null?(Ne(t),Qg(t,l)):(Ne(t),Dd(t,r,null,o,a))):l?l!==e.memoizedState?(ao(t),Ne(t),Qg(t,l)):(Ne(t),t.flags&=-16777217):(e=e.memoizedProps,e!==o&&ao(t),Ne(t),Dd(t,r,e,o,a)),null;case 27:if(ti(t),a=_o.current,r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&ao(t);else{if(!o){if(t.stateNode===null)throw Error(w(166));return Ne(t),null}e=Qa.current,rl(t)?Sg(t,e):(e=$y(r,o,a),t.stateNode=e,ao(t))}return Ne(t),null;case 5:if(ti(t),r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&ao(t);else{if(!o){if(t.stateNode===null)throw Error(w(166));return Ne(t),null}if(l=Qa.current,rl(t))Sg(t,l);else{var n=Si(_o.current);switch(l){case 1:l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case 2:l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;default:switch(r){case"svg":l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case"math":l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;case"script":l=n.createElement("div"),l.innerHTML="<script><\/script>",l=l.removeChild(l.firstChild);break;case"select":l=typeof o.is=="string"?n.createElement("select",{is:o.is}):n.createElement("select"),o.multiple?l.multiple=!0:o.size&&(l.size=o.size);break;default:l=typeof o.is=="string"?n.createElement(r,{is:o.is}):n.createElement(r)}}l[Ct]=t,l[Zt]=o;e:for(n=t.child;n!==null;){if(n.tag===5||n.tag===6)l.appendChild(n.stateNode);else if(n.tag!==4&&n.tag!==27&&n.child!==null){n.child.return=n,n=n.child;continue}if(n===t)break e;for(;n.sibling===null;){if(n.return===null||n.return===t)break e;n=n.return}n.sibling.return=n.return,n=n.sibling}t.stateNode=l;e:switch(Rt(l,r,o),r){case"button":case"input":case"select":case"textarea":o=!!o.autoFocus;break e;case"img":o=!0;break e;default:o=!1}o&&ao(t)}}return Ne(t),Dd(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,a),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==o&&ao(t);else{if(typeof o!="string"&&t.stateNode===null)throw Error(w(166));if(e=_o.current,rl(t)){if(e=t.stateNode,a=t.memoizedProps,o=null,r=It,r!==null)switch(r.tag){case 27:case 5:o=r.memoizedProps}e[Ct]=t,e=!!(e.nodeValue===a||o!==null&&o.suppressHydrationWarning===!0||Yy(e.nodeValue,a)),e||Ko(t,!0)}else e=Si(e).createTextNode(o),e[Ct]=t,t.stateNode=e}return Ne(t),null;case 31:if(a=t.memoizedState,e===null||e.memoizedState!==null){if(o=rl(t),a!==null){if(e===null){if(!o)throw Error(w(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(w(557));e[Ct]=t}else wr(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Ne(t),e=!1}else a=Sd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=a),e=!0;if(!e)return t.flags&256?(ra(t),t):(ra(t),null);if((t.flags&128)!==0)throw Error(w(558))}return Ne(t),null;case 13:if(o=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(r=rl(t),o!==null&&o.dehydrated!==null){if(e===null){if(!r)throw Error(w(318));if(r=t.memoizedState,r=r!==null?r.dehydrated:null,!r)throw Error(w(317));r[Ct]=t}else wr(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Ne(t),r=!1}else r=Sd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=r),r=!0;if(!r)return t.flags&256?(ra(t),t):(ra(t),null)}return ra(t),(t.flags&128)!==0?(t.lanes=a,t):(a=o!==null,e=e!==null&&e.memoizedState!==null,a&&(o=t.child,r=null,o.alternate!==null&&o.alternate.memoizedState!==null&&o.alternate.memoizedState.cachePool!==null&&(r=o.alternate.memoizedState.cachePool.pool),l=null,o.memoizedState!==null&&o.memoizedState.cachePool!==null&&(l=o.memoizedState.cachePool.pool),l!==r&&(o.flags|=2048)),a!==e&&a&&(t.child.flags|=8192),Du(t,t.updateQueue),Ne(t),null);case 4:return Rl(),e===null&&Rm(t.stateNode.containerInfo),Ne(t),null;case 10:return mo(t.type),Ne(t),null;case 19:if(yt(Ze),o=t.memoizedState,o===null)return Ne(t),null;if(r=(t.flags&128)!==0,l=o.rendering,l===null)if(r)Tn(o,!1);else{if(Ye!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(l=ci(e),l!==null){for(t.flags|=128,Tn(o,!1),e=l.updateQueue,t.updateQueue=e,Du(t,e),t.subtreeFlags=0,e=a,a=t.child;a!==null;)cv(a,e),a=a.sibling;return Be(Ze,Ze.current&1|2),de&&no(t,o.treeForkCount),t.child}e=e.sibling}o.tail!==null&&sa()>gi&&(t.flags|=128,r=!0,Tn(o,!1),t.lanes=4194304)}else{if(!r)if(e=ci(l),e!==null){if(t.flags|=128,r=!0,e=e.updateQueue,t.updateQueue=e,Du(t,e),Tn(o,!0),o.tail===null&&o.tailMode==="hidden"&&!l.alternate&&!de)return Ne(t),null}else 2*sa()-o.renderingStartTime>gi&&a!==536870912&&(t.flags|=128,r=!0,Tn(o,!1),t.lanes=4194304);o.isBackwards?(l.sibling=t.child,t.child=l):(e=o.last,e!==null?e.sibling=l:t.child=l,o.last=l)}return o.tail!==null?(e=o.tail,o.rendering=e,o.tail=e.sibling,o.renderingStartTime=sa(),e.sibling=null,a=Ze.current,Be(Ze,r?a&1|2:a&1),de&&no(t,o.treeForkCount),e):(Ne(t),null);case 22:case 23:return ra(t),lm(),o=t.memoizedState!==null,e!==null?e.memoizedState!==null!==o&&(t.flags|=8192):o&&(t.flags|=8192),o?(a&536870912)!==0&&(t.flags&128)===0&&(Ne(t),t.subtreeFlags&6&&(t.flags|=8192)):Ne(t),a=t.updateQueue,a!==null&&Du(t,a.retryQueue),a=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),o=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(o=t.memoizedState.cachePool.pool),o!==a&&(t.flags|=2048),e!==null&&yt(Lr),null;case 24:return a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),mo(ot),Ne(t),null;case 25:return null;case 30:return null}throw Error(w(156,t.tag))}function jC(e,t){switch(em(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return mo(ot),Rl(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return ti(t),null;case 31:if(t.memoizedState!==null){if(ra(t),t.alternate===null)throw Error(w(340));wr()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(ra(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(w(340));wr()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return yt(Ze),null;case 4:return Rl(),null;case 10:return mo(t.type),null;case 22:case 23:return ra(t),lm(),e!==null&&yt(Lr),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return mo(ot),null;case 25:return null;default:return null}}function cy(e,t){switch(em(t),t.tag){case 3:mo(ot),Rl();break;case 26:case 27:case 5:ti(t);break;case 4:Rl();break;case 31:t.memoizedState!==null&&ra(t);break;case 13:ra(t);break;case 19:yt(Ze);break;case 10:mo(t.type);break;case 22:case 23:ra(t),lm(),e!==null&&yt(Lr);break;case 24:mo(ot)}}function ys(e,t){try{var a=t.updateQueue,o=a!==null?a.lastEffect:null;if(o!==null){var r=o.next;a=r;do{if((a.tag&e)===e){o=void 0;var l=a.create,n=a.inst;o=l(),n.destroy=o}a=a.next}while(a!==r)}}catch(s){we(t,t.return,s)}}function Zo(e,t,a){try{var o=t.updateQueue,r=o!==null?o.lastEffect:null;if(r!==null){var l=r.next;o=l;do{if((o.tag&e)===e){var n=o.inst,s=n.destroy;if(s!==void 0){n.destroy=void 0,r=t;var u=a,i=s;try{i()}catch(c){we(r,u,c)}}}o=o.next}while(o!==l)}}catch(c){we(t,t.return,c)}}function dy(e){var t=e.updateQueue;if(t!==null){var a=e.stateNode;try{bv(t,a)}catch(o){we(e,e.return,o)}}}function fy(e,t,a){a.props=Er(e.type,e.memoizedProps),a.state=e.memoizedState;try{a.componentWillUnmount()}catch(o){we(e,t,o)}}function Xn(e,t){try{var a=e.ref;if(a!==null){switch(e.tag){case 26:case 27:case 5:var o=e.stateNode;break;case 30:o=e.stateNode;break;default:o=e.stateNode}typeof a=="function"?e.refCleanup=a(o):a.current=o}}catch(r){we(e,t,r)}}function Xa(e,t){var a=e.ref,o=e.refCleanup;if(a!==null)if(typeof o=="function")try{o()}catch(r){we(e,t,r)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof a=="function")try{a(null)}catch(r){we(e,t,r)}else a.current=null}function my(e){var t=e.type,a=e.memoizedProps,o=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":a.autoFocus&&o.focus();break e;case"img":a.src?o.src=a.src:a.srcSet&&(o.srcset=a.srcSet)}}catch(r){we(e,e.return,r)}}function Md(e,t,a){try{var o=e.stateNode;dI(o,e.type,a,t),o[Zt]=t}catch(r){we(e,e.return,r)}}function py(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&er(e.type)||e.tag===4}function Od(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||py(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&er(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function Sf(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?(a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a).insertBefore(e,t):(t=a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a,t.appendChild(e),a=a._reactRootContainer,a!=null||t.onclick!==null||(t.onclick=io));else if(o!==4&&(o===27&&er(e.type)&&(a=e.stateNode,t=null),e=e.child,e!==null))for(Sf(e,t,a),e=e.sibling;e!==null;)Sf(e,t,a),e=e.sibling}function hi(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?a.insertBefore(e,t):a.appendChild(e);else if(o!==4&&(o===27&&er(e.type)&&(a=e.stateNode),e=e.child,e!==null))for(hi(e,t,a),e=e.sibling;e!==null;)hi(e,t,a),e=e.sibling}function hy(e){var t=e.stateNode,a=e.memoizedProps;try{for(var o=e.type,r=t.attributes;r.length;)t.removeAttributeNode(r[0]);Rt(t,o,a),t[Ct]=e,t[Zt]=a}catch(l){we(e,e.return,l)}}var so=!1,at=!1,Bd=!1,Wg=typeof WeakSet=="function"?WeakSet:Set,kt=null;function XC(e,t){if(e=e.containerInfo,Tf=wi,e=av(e),Yf(e)){if("selectionStart"in e)var a={start:e.selectionStart,end:e.selectionEnd};else e:{a=(a=e.ownerDocument)&&a.defaultView||window;var o=a.getSelection&&a.getSelection();if(o&&o.rangeCount!==0){a=o.anchorNode;var r=o.anchorOffset,l=o.focusNode;o=o.focusOffset;try{a.nodeType,l.nodeType}catch{a=null;break e}var n=0,s=-1,u=-1,i=0,c=0,d=e,p=null;t:for(;;){for(var g;d!==a||r!==0&&d.nodeType!==3||(s=n+r),d!==l||o!==0&&d.nodeType!==3||(u=n+o),d.nodeType===3&&(n+=d.nodeValue.length),(g=d.firstChild)!==null;)p=d,d=g;for(;;){if(d===e)break t;if(p===a&&++i===r&&(s=n),p===l&&++c===o&&(u=n),(g=d.nextSibling)!==null)break;d=p,p=d.parentNode}d=g}a=s===-1||u===-1?null:{start:s,end:u}}else a=null}a=a||{start:0,end:0}}else a=null;for(Ef={focusedElem:e,selectionRange:a},wi=!1,kt=t;kt!==null;)if(t=kt,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,kt=e;else for(;kt!==null;){switch(t=kt,l=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(a=0;a<e.length;a++)r=e[a],r.ref.impl=r.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&l!==null){e=void 0,a=t,r=l.memoizedProps,l=l.memoizedState,o=a.stateNode;try{var S=Er(a.type,r);e=o.getSnapshotBeforeUpdate(S,l),o.__reactInternalSnapshotBeforeUpdate=e}catch(v){we(a,a.return,v)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,a=e.nodeType,a===9)Mf(e);else if(a===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":Mf(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(w(163))}if(e=t.sibling,e!==null){e.return=t.return,kt=e;break}kt=t.return}}function gy(e,t,a){var o=a.flags;switch(a.tag){case 0:case 11:case 15:ro(e,a),o&4&&ys(5,a);break;case 1:if(ro(e,a),o&4)if(e=a.stateNode,t===null)try{e.componentDidMount()}catch(n){we(a,a.return,n)}else{var r=Er(a.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(r,t,e.__reactInternalSnapshotBeforeUpdate)}catch(n){we(a,a.return,n)}}o&64&&dy(a),o&512&&Xn(a,a.return);break;case 3:if(ro(e,a),o&64&&(e=a.updateQueue,e!==null)){if(t=null,a.child!==null)switch(a.child.tag){case 27:case 5:t=a.child.stateNode;break;case 1:t=a.child.stateNode}try{bv(e,t)}catch(n){we(a,a.return,n)}}break;case 27:t===null&&o&4&&hy(a);case 26:case 5:ro(e,a),t===null&&o&4&&my(a),o&512&&Xn(a,a.return);break;case 12:ro(e,a);break;case 31:ro(e,a),o&4&&yy(e,a);break;case 13:ro(e,a),o&4&&by(e,a),o&64&&(e=a.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(a=tI.bind(null,a),yI(e,a))));break;case 22:if(o=a.memoizedState!==null||so,!o){t=t!==null&&t.memoizedState!==null||at,r=so;var l=at;so=o,(at=t)&&!l?lo(e,a,(a.subtreeFlags&8772)!==0):ro(e,a),so=r,at=l}break;case 30:break;default:ro(e,a)}}function ky(e){var t=e.alternate;t!==null&&(e.alternate=null,ky(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&Gf(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var Ve=null,Wt=!1;function oo(e,t,a){for(a=a.child;a!==null;)vy(e,t,a),a=a.sibling}function vy(e,t,a){if(ua&&typeof ua.onCommitFiberUnmount=="function")try{ua.onCommitFiberUnmount(fs,a)}catch{}switch(a.tag){case 26:at||Xa(a,t),oo(e,t,a),a.memoizedState?a.memoizedState.count--:a.stateNode&&(a=a.stateNode,a.parentNode.removeChild(a));break;case 27:at||Xa(a,t);var o=Ve,r=Wt;er(a.type)&&(Ve=a.stateNode,Wt=!1),oo(e,t,a),Kn(a.stateNode),Ve=o,Wt=r;break;case 5:at||Xa(a,t);case 6:if(o=Ve,r=Wt,Ve=null,oo(e,t,a),Ve=o,Wt=r,Ve!==null)if(Wt)try{(Ve.nodeType===9?Ve.body:Ve.nodeName==="HTML"?Ve.ownerDocument.body:Ve).removeChild(a.stateNode)}catch(l){we(a,t,l)}else try{Ve.removeChild(a.stateNode)}catch(l){we(a,t,l)}break;case 18:Ve!==null&&(Wt?(e=Ve,ik(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,a.stateNode),Nl(e)):ik(Ve,a.stateNode));break;case 4:o=Ve,r=Wt,Ve=a.stateNode.containerInfo,Wt=!0,oo(e,t,a),Ve=o,Wt=r;break;case 0:case 11:case 14:case 15:Zo(2,a,t),at||Zo(4,a,t),oo(e,t,a);break;case 1:at||(Xa(a,t),o=a.stateNode,typeof o.componentWillUnmount=="function"&&fy(a,t,o)),oo(e,t,a);break;case 21:oo(e,t,a);break;case 22:at=(o=at)||a.memoizedState!==null,oo(e,t,a),at=o;break;default:oo(e,t,a)}}function yy(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{Nl(e)}catch(a){we(t,t.return,a)}}}function by(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{Nl(e)}catch(a){we(t,t.return,a)}}function QC(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Wg),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Wg),t;default:throw Error(w(435,e.tag))}}function Mu(e,t){var a=QC(e);t.forEach(function(o){if(!a.has(o)){a.add(o);var r=aI.bind(null,e,o);o.then(r,r)}})}function Xt(e,t){var a=t.deletions;if(a!==null)for(var o=0;o<a.length;o++){var r=a[o],l=e,n=t,s=n;e:for(;s!==null;){switch(s.tag){case 27:if(er(s.type)){Ve=s.stateNode,Wt=!1;break e}break;case 5:Ve=s.stateNode,Wt=!1;break e;case 3:case 4:Ve=s.stateNode.containerInfo,Wt=!0;break e}s=s.return}if(Ve===null)throw Error(w(160));vy(l,n,r),Ve=null,Wt=!1,l=r.alternate,l!==null&&(l.return=null),r.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)xy(t,e),t=t.sibling}var Ba=null;function xy(e,t){var a=e.alternate,o=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:Xt(t,e),Qt(e),o&4&&(Zo(3,e,e.return),ys(3,e),Zo(5,e,e.return));break;case 1:Xt(t,e),Qt(e),o&512&&(at||a===null||Xa(a,a.return)),o&64&&so&&(e=e.updateQueue,e!==null&&(o=e.callbacks,o!==null&&(a=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=a===null?o:a.concat(o))));break;case 26:var r=Ba;if(Xt(t,e),Qt(e),o&512&&(at||a===null||Xa(a,a.return)),o&4){var l=a!==null?a.memoizedState:null;if(o=e.memoizedState,a===null)if(o===null)if(e.stateNode===null){e:{o=e.type,a=e.memoizedProps,r=r.ownerDocument||r;t:switch(o){case"title":l=r.getElementsByTagName("title")[0],(!l||l[hs]||l[Ct]||l.namespaceURI==="http://www.w3.org/2000/svg"||l.hasAttribute("itemprop"))&&(l=r.createElement(o),r.head.insertBefore(l,r.querySelector("head > title"))),Rt(l,o,a),l[Ct]=e,vt(l),o=l;break e;case"link":var n=gk("link","href",r).get(o+(a.href||""));if(n){for(var s=0;s<n.length;s++)if(l=n[s],l.getAttribute("href")===(a.href==null||a.href===""?null:a.href)&&l.getAttribute("rel")===(a.rel==null?null:a.rel)&&l.getAttribute("title")===(a.title==null?null:a.title)&&l.getAttribute("crossorigin")===(a.crossOrigin==null?null:a.crossOrigin)){n.splice(s,1);break t}}l=r.createElement(o),Rt(l,o,a),r.head.appendChild(l);break;case"meta":if(n=gk("meta","content",r).get(o+(a.content||""))){for(s=0;s<n.length;s++)if(l=n[s],l.getAttribute("content")===(a.content==null?null:""+a.content)&&l.getAttribute("name")===(a.name==null?null:a.name)&&l.getAttribute("property")===(a.property==null?null:a.property)&&l.getAttribute("http-equiv")===(a.httpEquiv==null?null:a.httpEquiv)&&l.getAttribute("charset")===(a.charSet==null?null:a.charSet)){n.splice(s,1);break t}}l=r.createElement(o),Rt(l,o,a),r.head.appendChild(l);break;default:throw Error(w(468,o))}l[Ct]=e,vt(l),o=l}e.stateNode=o}else kk(r,e.type,e.stateNode);else e.stateNode=hk(r,o,e.memoizedProps);else l!==o?(l===null?a.stateNode!==null&&(a=a.stateNode,a.parentNode.removeChild(a)):l.count--,o===null?kk(r,e.type,e.stateNode):hk(r,o,e.memoizedProps)):o===null&&e.stateNode!==null&&Md(e,e.memoizedProps,a.memoizedProps)}break;case 27:Xt(t,e),Qt(e),o&512&&(at||a===null||Xa(a,a.return)),a!==null&&o&4&&Md(e,e.memoizedProps,a.memoizedProps);break;case 5:if(Xt(t,e),Qt(e),o&512&&(at||a===null||Xa(a,a.return)),e.flags&32){r=e.stateNode;try{Tl(r,"")}catch(S){we(e,e.return,S)}}o&4&&e.stateNode!=null&&(r=e.memoizedProps,Md(e,r,a!==null?a.memoizedProps:r)),o&1024&&(Bd=!0);break;case 6:if(Xt(t,e),Qt(e),o&4){if(e.stateNode===null)throw Error(w(162));o=e.memoizedProps,a=e.stateNode;try{a.nodeValue=o}catch(S){we(e,e.return,S)}}break;case 3:if(Ku=null,r=Ba,Ba=Li(t.containerInfo),Xt(t,e),Ba=r,Qt(e),o&4&&a!==null&&a.memoizedState.isDehydrated)try{Nl(t.containerInfo)}catch(S){we(e,e.return,S)}Bd&&(Bd=!1,Sy(e));break;case 4:o=Ba,Ba=Li(e.stateNode.containerInfo),Xt(t,e),Qt(e),Ba=o;break;case 12:Xt(t,e),Qt(e);break;case 31:Xt(t,e),Qt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Mu(e,o)));break;case 13:Xt(t,e),Qt(e),e.child.flags&8192&&e.memoizedState!==null!=(a!==null&&a.memoizedState!==null)&&(zi=sa()),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Mu(e,o)));break;case 22:r=e.memoizedState!==null;var u=a!==null&&a.memoizedState!==null,i=so,c=at;if(so=i||r,at=c||u,Xt(t,e),at=c,so=i,Qt(e),o&8192)e:for(t=e.stateNode,t._visibility=r?t._visibility&-2:t._visibility|1,r&&(a===null||u||so||at||br(e)),a=null,t=e;;){if(t.tag===5||t.tag===26){if(a===null){u=a=t;try{if(l=u.stateNode,r)n=l.style,typeof n.setProperty=="function"?n.setProperty("display","none","important"):n.display="none";else{s=u.stateNode;var d=u.memoizedProps.style,p=d!=null&&d.hasOwnProperty("display")?d.display:null;s.style.display=p==null||typeof p=="boolean"?"":(""+p).trim()}}catch(S){we(u,u.return,S)}}}else if(t.tag===6){if(a===null){u=t;try{u.stateNode.nodeValue=r?"":u.memoizedProps}catch(S){we(u,u.return,S)}}}else if(t.tag===18){if(a===null){u=t;try{var g=u.stateNode;r?ck(g,!0):ck(u.stateNode,!1)}catch(S){we(u,u.return,S)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;a===t&&(a=null),t=t.return}a===t&&(a=null),t.sibling.return=t.return,t=t.sibling}o&4&&(o=e.updateQueue,o!==null&&(a=o.retryQueue,a!==null&&(o.retryQueue=null,Mu(e,a))));break;case 19:Xt(t,e),Qt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Mu(e,o)));break;case 30:break;case 21:break;default:Xt(t,e),Qt(e)}}function Qt(e){var t=e.flags;if(t&2){try{for(var a,o=e.return;o!==null;){if(py(o)){a=o;break}o=o.return}if(a==null)throw Error(w(160));switch(a.tag){case 27:var r=a.stateNode,l=Od(e);hi(e,l,r);break;case 5:var n=a.stateNode;a.flags&32&&(Tl(n,""),a.flags&=-33);var s=Od(e);hi(e,s,n);break;case 3:case 4:var u=a.stateNode.containerInfo,i=Od(e);Sf(e,i,u);break;default:throw Error(w(161))}}catch(c){we(e,e.return,c)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Sy(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Sy(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function ro(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)gy(e,t.alternate,t),t=t.sibling}function br(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:Zo(4,t,t.return),br(t);break;case 1:Xa(t,t.return);var a=t.stateNode;typeof a.componentWillUnmount=="function"&&fy(t,t.return,a),br(t);break;case 27:Kn(t.stateNode);case 26:case 5:Xa(t,t.return),br(t);break;case 22:t.memoizedState===null&&br(t);break;case 30:br(t);break;default:br(t)}e=e.sibling}}function lo(e,t,a){for(a=a&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var o=t.alternate,r=e,l=t,n=l.flags;switch(l.tag){case 0:case 11:case 15:lo(r,l,a),ys(4,l);break;case 1:if(lo(r,l,a),o=l,r=o.stateNode,typeof r.componentDidMount=="function")try{r.componentDidMount()}catch(i){we(o,o.return,i)}if(o=l,r=o.updateQueue,r!==null){var s=o.stateNode;try{var u=r.shared.hiddenCallbacks;if(u!==null)for(r.shared.hiddenCallbacks=null,r=0;r<u.length;r++)yv(u[r],s)}catch(i){we(o,o.return,i)}}a&&n&64&&dy(l),Xn(l,l.return);break;case 27:hy(l);case 26:case 5:lo(r,l,a),a&&o===null&&n&4&&my(l),Xn(l,l.return);break;case 12:lo(r,l,a);break;case 31:lo(r,l,a),a&&n&4&&yy(r,l);break;case 13:lo(r,l,a),a&&n&4&&by(r,l);break;case 22:l.memoizedState===null&&lo(r,l,a),Xn(l,l.return);break;case 30:break;default:lo(r,l,a)}t=t.sibling}}function xm(e,t){var a=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==a&&(e!=null&&e.refCount++,a!=null&&ks(a))}function Sm(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&ks(e))}function Oa(e,t,a,o){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Ly(e,t,a,o),t=t.sibling}function Ly(e,t,a,o){var r=t.flags;switch(t.tag){case 0:case 11:case 15:Oa(e,t,a,o),r&2048&&ys(9,t);break;case 1:Oa(e,t,a,o);break;case 3:Oa(e,t,a,o),r&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&ks(e)));break;case 12:if(r&2048){Oa(e,t,a,o),e=t.stateNode;try{var l=t.memoizedProps,n=l.id,s=l.onPostCommit;typeof s=="function"&&s(n,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(u){we(t,t.return,u)}}else Oa(e,t,a,o);break;case 31:Oa(e,t,a,o);break;case 13:Oa(e,t,a,o);break;case 23:break;case 22:l=t.stateNode,n=t.alternate,t.memoizedState!==null?l._visibility&2?Oa(e,t,a,o):Qn(e,t):l._visibility&2?Oa(e,t,a,o):(l._visibility|=2,nl(e,t,a,o,(t.subtreeFlags&10256)!==0||!1)),r&2048&&xm(n,t);break;case 24:Oa(e,t,a,o),r&2048&&Sm(t.alternate,t);break;default:Oa(e,t,a,o)}}function nl(e,t,a,o,r){for(r=r&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var l=e,n=t,s=a,u=o,i=n.flags;switch(n.tag){case 0:case 11:case 15:nl(l,n,s,u,r),ys(8,n);break;case 23:break;case 22:var c=n.stateNode;n.memoizedState!==null?c._visibility&2?nl(l,n,s,u,r):Qn(l,n):(c._visibility|=2,nl(l,n,s,u,r)),r&&i&2048&&xm(n.alternate,n);break;case 24:nl(l,n,s,u,r),r&&i&2048&&Sm(n.alternate,n);break;default:nl(l,n,s,u,r)}t=t.sibling}}function Qn(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var a=e,o=t,r=o.flags;switch(o.tag){case 22:Qn(a,o),r&2048&&xm(o.alternate,o);break;case 24:Qn(a,o),r&2048&&Sm(o.alternate,o);break;default:Qn(a,o)}t=t.sibling}}var Nn=8192;function ll(e,t,a){if(e.subtreeFlags&Nn)for(e=e.child;e!==null;)Cy(e,t,a),e=e.sibling}function Cy(e,t,a){switch(e.tag){case 26:ll(e,t,a),e.flags&Nn&&e.memoizedState!==null&&DI(a,Ba,e.memoizedState,e.memoizedProps);break;case 5:ll(e,t,a);break;case 3:case 4:var o=Ba;Ba=Li(e.stateNode.containerInfo),ll(e,t,a),Ba=o;break;case 22:e.memoizedState===null&&(o=e.alternate,o!==null&&o.memoizedState!==null?(o=Nn,Nn=16777216,ll(e,t,a),Nn=o):ll(e,t,a));break;default:ll(e,t,a)}}function Iy(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function En(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];kt=o,Ry(o,e)}Iy(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)wy(e),e=e.sibling}function wy(e){switch(e.tag){case 0:case 11:case 15:En(e),e.flags&2048&&Zo(9,e,e.return);break;case 3:En(e);break;case 12:En(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,Wu(e)):En(e);break;default:En(e)}}function Wu(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];kt=o,Ry(o,e)}Iy(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:Zo(8,t,t.return),Wu(t);break;case 22:a=t.stateNode,a._visibility&2&&(a._visibility&=-3,Wu(t));break;default:Wu(t)}e=e.sibling}}function Ry(e,t){for(;kt!==null;){var a=kt;switch(a.tag){case 0:case 11:case 15:Zo(8,a,t);break;case 23:case 22:if(a.memoizedState!==null&&a.memoizedState.cachePool!==null){var o=a.memoizedState.cachePool.pool;o!=null&&o.refCount++}break;case 24:ks(a.memoizedState.cache)}if(o=a.child,o!==null)o.return=a,kt=o;else e:for(a=e;kt!==null;){o=kt;var r=o.sibling,l=o.return;if(ky(o),o===a){kt=null;break e}if(r!==null){r.return=l,kt=r;break e}kt=l}}}var WC={getCacheForType:function(e){var t=wt(ot),a=t.data.get(e);return a===void 0&&(a=e(),t.data.set(e,a)),a},cacheSignal:function(){return wt(ot).controller.signal}},YC=typeof WeakMap=="function"?WeakMap:Map,ye=0,Oe=null,se=null,ce=0,Ie=0,oa=null,No=!1,Fl=!1,Lm=!1,yo=0,Ye=0,Jo=0,Ir=0,Cm=0,na=0,Ol=0,Wn=null,Yt=null,Lf=!1,zi=0,Ay=0,gi=1/0,ki=null,Vo=null,it=0,jo=null,Bl=null,po=0,Cf=0,If=null,Ty=null,Yn=0,wf=null;function ca(){return(ye&2)!==0&&ce!==0?ce&-ce:Q.T!==null?wm():qk()}function Ey(){if(na===0)if((ce&536870912)===0||de){var e=Su;Su<<=1,(Su&3932160)===0&&(Su=262144),na=e}else na=536870912;return e=fa.current,e!==null&&(e.flags|=32),na}function Kt(e,t,a){(e===Oe&&(Ie===2||Ie===9)||e.cancelPendingCommit!==null)&&(Pl(e,0),qo(e,ce,na,!1)),ps(e,a),((ye&2)===0||e!==Oe)&&(e===Oe&&((ye&2)===0&&(Ir|=a),Ye===4&&qo(e,ce,na,!1)),Ya(e))}function Dy(e,t,a){if((ye&6)!==0)throw Error(w(327));var o=!a&&(t&127)===0&&(t&e.expiredLanes)===0||ms(e,t),r=o?JC(e,t):Pd(e,t,!0),l=o;do{if(r===0){Fl&&!o&&qo(e,t,0,!1);break}else{if(a=e.current.alternate,l&&!KC(a)){r=Pd(e,t,!1),l=!1;continue}if(r===2){if(l=t,e.errorRecoveryDisabledLanes&l)var n=0;else n=e.pendingLanes&-536870913,n=n!==0?n:n&536870912?536870912:0;if(n!==0){t=n;e:{var s=e;r=Wn;var u=s.current.memoizedState.isDehydrated;if(u&&(Pl(s,n).flags|=256),n=Pd(s,n,!1),n!==2){if(Lm&&!u){s.errorRecoveryDisabledLanes|=l,Ir|=l,r=4;break e}l=Yt,Yt=r,l!==null&&(Yt===null?Yt=l:Yt.push.apply(Yt,l))}r=n}if(l=!1,r!==2)continue}}if(r===1){Pl(e,0),qo(e,t,0,!0);break}e:{switch(o=e,l=r,l){case 0:case 1:throw Error(w(345));case 4:if((t&4194048)!==t)break;case 6:qo(o,t,na,!No);break e;case 2:Yt=null;break;case 3:case 5:break;default:throw Error(w(329))}if((t&62914560)===t&&(r=zi+300-sa(),10<r)){if(qo(o,t,na,!No),Ai(o,0,!0)!==0)break e;po=t,o.timeoutHandle=Zy(Yg.bind(null,o,a,Yt,ki,Lf,t,na,Ir,Ol,No,l,"Throttled",-0,0),r);break e}Yg(o,a,Yt,ki,Lf,t,na,Ir,Ol,No,l,null,-0,0)}}break}while(!0);Ya(e)}function Yg(e,t,a,o,r,l,n,s,u,i,c,d,p,g){if(e.timeoutHandle=-1,d=t.subtreeFlags,d&8192||(d&16785408)===16785408){d={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:io},Cy(t,l,d);var S=(l&62914560)===l?zi-sa():(l&4194048)===l?Ay-sa():0;if(S=MI(d,S),S!==null){po=l,e.cancelPendingCommit=S(Zg.bind(null,e,t,l,a,o,r,n,s,u,c,d,null,p,g)),qo(e,l,n,!i);return}}Zg(e,t,l,a,o,r,n,s,u)}function KC(e){for(var t=e;;){var a=t.tag;if((a===0||a===11||a===15)&&t.flags&16384&&(a=t.updateQueue,a!==null&&(a=a.stores,a!==null)))for(var o=0;o<a.length;o++){var r=a[o],l=r.getSnapshot;r=r.value;try{if(!da(l(),r))return!1}catch{return!1}}if(a=t.child,t.subtreeFlags&16384&&a!==null)a.return=t,t=a;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function qo(e,t,a,o){t&=~Cm,t&=~Ir,e.suspendedLanes|=t,e.pingedLanes&=~t,o&&(e.warmLanes|=t),o=e.expirationTimes;for(var r=t;0<r;){var l=31-ia(r),n=1<<l;o[l]=-1,r&=~n}a!==0&&Pk(e,a,t)}function _i(){return(ye&6)===0?(bs(0,!1),!1):!0}function Im(){if(se!==null){if(Ie===0)var e=se.return;else e=se,co=Pr=null,cm(e),Cl=null,os=0,e=se;for(;e!==null;)cy(e.alternate,e),e=e.return;se=null}}function Pl(e,t){var a=e.timeoutHandle;a!==-1&&(e.timeoutHandle=-1,pI(a)),a=e.cancelPendingCommit,a!==null&&(e.cancelPendingCommit=null,a()),po=0,Im(),Oe=e,se=a=fo(e.current,null),ce=t,Ie=0,oa=null,No=!1,Fl=ms(e,t),Lm=!1,Ol=na=Cm=Ir=Jo=Ye=0,Yt=Wn=null,Lf=!1,(t&8)!==0&&(t|=t&32);var o=e.entangledLanes;if(o!==0)for(e=e.entanglements,o&=t;0<o;){var r=31-ia(o),l=1<<r;t|=e[r],o&=~l}return yo=t,Mi(),a}function My(e,t){ee=null,Q.H=ls,t===Hl||t===Bi?(t=Rg(),Ie=3):t===om?(t=Rg(),Ie=4):Ie=t===ym?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,oa=t,se===null&&(Ye=1,mi(e,xa(t,e.current)))}function Oy(){var e=fa.current;return e===null?!0:(ce&4194048)===ce?La===null:(ce&62914560)===ce||(ce&536870912)!==0?e===La:!1}function By(){var e=Q.H;return Q.H=ls,e===null?ls:e}function Py(){var e=Q.A;return Q.A=WC,e}function vi(){Ye=4,No||(ce&4194048)!==ce&&fa.current!==null||(Fl=!0),(Jo&134217727)===0&&(Ir&134217727)===0||Oe===null||qo(Oe,ce,na,!1)}function Pd(e,t,a){var o=ye;ye|=2;var r=By(),l=Py();(Oe!==e||ce!==t)&&(ki=null,Pl(e,t)),t=!1;var n=Ye;e:do try{if(Ie!==0&&se!==null){var s=se,u=oa;switch(Ie){case 8:Im(),n=6;break e;case 3:case 2:case 9:case 6:fa.current===null&&(t=!0);var i=Ie;if(Ie=0,oa=null,yl(e,s,u,i),a&&Fl){n=0;break e}break;default:i=Ie,Ie=0,oa=null,yl(e,s,u,i)}}ZC(),n=Ye;break}catch(c){My(e,c)}while(!0);return t&&e.shellSuspendCounter++,co=Pr=null,ye=o,Q.H=r,Q.A=l,se===null&&(Oe=null,ce=0,Mi()),n}function ZC(){for(;se!==null;)Uy(se)}function JC(e,t){var a=ye;ye|=2;var o=By(),r=Py();Oe!==e||ce!==t?(ki=null,gi=sa()+500,Pl(e,t)):Fl=ms(e,t);e:do try{if(Ie!==0&&se!==null){t=se;var l=oa;t:switch(Ie){case 1:Ie=0,oa=null,yl(e,t,l,1);break;case 2:case 9:if(wg(l)){Ie=0,oa=null,Kg(t);break}t=function(){Ie!==2&&Ie!==9||Oe!==e||(Ie=7),Ya(e)},l.then(t,t);break e;case 3:Ie=7;break e;case 4:Ie=5;break e;case 7:wg(l)?(Ie=0,oa=null,Kg(t)):(Ie=0,oa=null,yl(e,t,l,7));break;case 5:var n=null;switch(se.tag){case 26:n=se.memoizedState;case 5:case 27:var s=se;if(n?ab(n):s.stateNode.complete){Ie=0,oa=null;var u=s.sibling;if(u!==null)se=u;else{var i=s.return;i!==null?(se=i,Hi(i)):se=null}break t}}Ie=0,oa=null,yl(e,t,l,5);break;case 6:Ie=0,oa=null,yl(e,t,l,6);break;case 8:Im(),Ye=6;break e;default:throw Error(w(462))}}$C();break}catch(c){My(e,c)}while(!0);return co=Pr=null,Q.H=o,Q.A=r,ye=a,se!==null?0:(Oe=null,ce=0,Mi(),Ye)}function $C(){for(;se!==null&&!SL();)Uy(se)}function Uy(e){var t=iy(e.alternate,e,yo);e.memoizedProps=e.pendingProps,t===null?Hi(e):se=t}function Kg(e){var t=e,a=t.alternate;switch(t.tag){case 15:case 0:t=Gg(a,t,t.pendingProps,t.type,void 0,ce);break;case 11:t=Gg(a,t,t.pendingProps,t.type.render,t.ref,ce);break;case 5:cm(t);default:cy(a,t),t=se=cv(t,yo),t=iy(a,t,yo)}e.memoizedProps=e.pendingProps,t===null?Hi(e):se=t}function yl(e,t,a,o){co=Pr=null,cm(t),Cl=null,os=0;var r=t.return;try{if(HC(e,r,t,a,ce)){Ye=1,mi(e,xa(a,e.current)),se=null;return}}catch(l){if(r!==null)throw se=r,l;Ye=1,mi(e,xa(a,e.current)),se=null;return}t.flags&32768?(de||o===1?e=!0:Fl||(ce&536870912)!==0?e=!1:(No=e=!0,(o===2||o===9||o===3||o===6)&&(o=fa.current,o!==null&&o.tag===13&&(o.flags|=16384))),Ny(t,e)):Hi(t)}function Hi(e){var t=e;do{if((t.flags&32768)!==0){Ny(t,No);return}e=t.return;var a=VC(t.alternate,t,yo);if(a!==null){se=a;return}if(t=t.sibling,t!==null){se=t;return}se=t=e}while(t!==null);Ye===0&&(Ye=5)}function Ny(e,t){do{var a=jC(e.alternate,e);if(a!==null){a.flags&=32767,se=a;return}if(a=e.return,a!==null&&(a.flags|=32768,a.subtreeFlags=0,a.deletions=null),!t&&(e=e.sibling,e!==null)){se=e;return}se=e=a}while(e!==null);Ye=6,se=null}function Zg(e,t,a,o,r,l,n,s,u){e.cancelPendingCommit=null;do Fi();while(it!==0);if((ye&6)!==0)throw Error(w(327));if(t!==null){if(t===e.current)throw Error(w(177));if(l=t.lanes|t.childLanes,l|=Kf,ML(e,a,l,n,s,u),e===Oe&&(se=Oe=null,ce=0),Bl=t,jo=e,po=a,Cf=l,If=r,Ty=o,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,oI(ai,function(){return Fy(),null})):(e.callbackNode=null,e.callbackPriority=0),o=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||o){o=Q.T,Q.T=null,r=be.p,be.p=2,n=ye,ye|=4;try{XC(e,t,a)}finally{ye=n,be.p=r,Q.T=o}}it=1,qy(),zy(),_y()}}function qy(){if(it===1){it=0;var e=jo,t=Bl,a=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||a){a=Q.T,Q.T=null;var o=be.p;be.p=2;var r=ye;ye|=4;try{xy(t,e);var l=Ef,n=av(e.containerInfo),s=l.focusedElem,u=l.selectionRange;if(n!==s&&s&&s.ownerDocument&&tv(s.ownerDocument.documentElement,s)){if(u!==null&&Yf(s)){var i=u.start,c=u.end;if(c===void 0&&(c=i),"selectionStart"in s)s.selectionStart=i,s.selectionEnd=Math.min(c,s.value.length);else{var d=s.ownerDocument||document,p=d&&d.defaultView||window;if(p.getSelection){var g=p.getSelection(),S=s.textContent.length,v=Math.min(u.start,S),x=u.end===void 0?v:Math.min(u.end,S);!g.extend&&v>x&&(n=x,x=v,v=n);var f=yg(s,v),m=yg(s,x);if(f&&m&&(g.rangeCount!==1||g.anchorNode!==f.node||g.anchorOffset!==f.offset||g.focusNode!==m.node||g.focusOffset!==m.offset)){var h=d.createRange();h.setStart(f.node,f.offset),g.removeAllRanges(),v>x?(g.addRange(h),g.extend(m.node,m.offset)):(h.setEnd(m.node,m.offset),g.addRange(h))}}}}for(d=[],g=s;g=g.parentNode;)g.nodeType===1&&d.push({element:g,left:g.scrollLeft,top:g.scrollTop});for(typeof s.focus=="function"&&s.focus(),s=0;s<d.length;s++){var b=d[s];b.element.scrollLeft=b.left,b.element.scrollTop=b.top}}wi=!!Tf,Ef=Tf=null}finally{ye=r,be.p=o,Q.T=a}}e.current=t,it=2}}function zy(){if(it===2){it=0;var e=jo,t=Bl,a=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||a){a=Q.T,Q.T=null;var o=be.p;be.p=2;var r=ye;ye|=4;try{gy(e,t.alternate,t)}finally{ye=r,be.p=o,Q.T=a}}it=3}}function _y(){if(it===4||it===3){it=0,LL();var e=jo,t=Bl,a=po,o=Ty;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?it=5:(it=0,Bl=jo=null,Hy(e,e.pendingLanes));var r=e.pendingLanes;if(r===0&&(Vo=null),Ff(a),t=t.stateNode,ua&&typeof ua.onCommitFiberRoot=="function")try{ua.onCommitFiberRoot(fs,t,void 0,(t.current.flags&128)===128)}catch{}if(o!==null){t=Q.T,r=be.p,be.p=2,Q.T=null;try{for(var l=e.onRecoverableError,n=0;n<o.length;n++){var s=o[n];l(s.value,{componentStack:s.stack})}}finally{Q.T=t,be.p=r}}(po&3)!==0&&Fi(),Ya(e),r=e.pendingLanes,(a&261930)!==0&&(r&42)!==0?e===wf?Yn++:(Yn=0,wf=e):Yn=0,bs(0,!1)}}function Hy(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,ks(t)))}function Fi(){return qy(),zy(),_y(),Fy()}function Fy(){if(it!==5)return!1;var e=jo,t=Cf;Cf=0;var a=Ff(po),o=Q.T,r=be.p;try{be.p=32>a?32:a,Q.T=null,a=If,If=null;var l=jo,n=po;if(it=0,Bl=jo=null,po=0,(ye&6)!==0)throw Error(w(331));var s=ye;if(ye|=4,wy(l.current),Ly(l,l.current,n,a),ye=s,bs(0,!1),ua&&typeof ua.onPostCommitFiberRoot=="function")try{ua.onPostCommitFiberRoot(fs,l)}catch{}return!0}finally{be.p=r,Q.T=o,Hy(e,t)}}function Jg(e,t,a){t=xa(a,t),t=yf(e.stateNode,t,2),e=Go(e,t,2),e!==null&&(ps(e,2),Ya(e))}function we(e,t,a){if(e.tag===3)Jg(e,e,a);else for(;t!==null;){if(t.tag===3){Jg(t,e,a);break}else if(t.tag===1){var o=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof o.componentDidCatch=="function"&&(Vo===null||!Vo.has(o))){e=xa(a,e),a=oy(2),o=Go(t,a,2),o!==null&&(ry(a,o,t,e),ps(o,2),Ya(o));break}}t=t.return}}function Ud(e,t,a){var o=e.pingCache;if(o===null){o=e.pingCache=new YC;var r=new Set;o.set(t,r)}else r=o.get(t),r===void 0&&(r=new Set,o.set(t,r));r.has(a)||(Lm=!0,r.add(a),e=eI.bind(null,e,t,a),t.then(e,e))}function eI(e,t,a){var o=e.pingCache;o!==null&&o.delete(t),e.pingedLanes|=e.suspendedLanes&a,e.warmLanes&=~a,Oe===e&&(ce&a)===a&&(Ye===4||Ye===3&&(ce&62914560)===ce&&300>sa()-zi?(ye&2)===0&&Pl(e,0):Cm|=a,Ol===ce&&(Ol=0)),Ya(e)}function Gy(e,t){t===0&&(t=Bk()),e=Br(e,t),e!==null&&(ps(e,t),Ya(e))}function tI(e){var t=e.memoizedState,a=0;t!==null&&(a=t.retryLane),Gy(e,a)}function aI(e,t){var a=0;switch(e.tag){case 31:case 13:var o=e.stateNode,r=e.memoizedState;r!==null&&(a=r.retryLane);break;case 19:o=e.stateNode;break;case 22:o=e.stateNode._retryCache;break;default:throw Error(w(314))}o!==null&&o.delete(t),Gy(e,a)}function oI(e,t){return _f(e,t)}var yi=null,sl=null,Rf=!1,bi=!1,Nd=!1,zo=0;function Ya(e){e!==sl&&e.next===null&&(sl===null?yi=sl=e:sl=sl.next=e),bi=!0,Rf||(Rf=!0,lI())}function bs(e,t){if(!Nd&&bi){Nd=!0;do for(var a=!1,o=yi;o!==null;){if(!t)if(e!==0){var r=o.pendingLanes;if(r===0)var l=0;else{var n=o.suspendedLanes,s=o.pingedLanes;l=(1<<31-ia(42|e)+1)-1,l&=r&~(n&~s),l=l&201326741?l&201326741|1:l?l|2:0}l!==0&&(a=!0,$g(o,l))}else l=ce,l=Ai(o,o===Oe?l:0,o.cancelPendingCommit!==null||o.timeoutHandle!==-1),(l&3)===0||ms(o,l)||(a=!0,$g(o,l));o=o.next}while(a);Nd=!1}}function rI(){Vy()}function Vy(){bi=Rf=!1;var e=0;zo!==0&&mI()&&(e=zo);for(var t=sa(),a=null,o=yi;o!==null;){var r=o.next,l=jy(o,t);l===0?(o.next=null,a===null?yi=r:a.next=r,r===null&&(sl=a)):(a=o,(e!==0||(l&3)!==0)&&(bi=!0)),o=r}it!==0&&it!==5||bs(e,!1),zo!==0&&(zo=0)}function jy(e,t){for(var a=e.suspendedLanes,o=e.pingedLanes,r=e.expirationTimes,l=e.pendingLanes&-62914561;0<l;){var n=31-ia(l),s=1<<n,u=r[n];u===-1?((s&a)===0||(s&o)!==0)&&(r[n]=DL(s,t)):u<=t&&(e.expiredLanes|=s),l&=~s}if(t=Oe,a=ce,a=Ai(e,e===t?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o=e.callbackNode,a===0||e===t&&(Ie===2||Ie===9)||e.cancelPendingCommit!==null)return o!==null&&o!==null&&fd(o),e.callbackNode=null,e.callbackPriority=0;if((a&3)===0||ms(e,a)){if(t=a&-a,t===e.callbackPriority)return t;switch(o!==null&&fd(o),Ff(a)){case 2:case 8:a=Mk;break;case 32:a=ai;break;case 268435456:a=Ok;break;default:a=ai}return o=Xy.bind(null,e),a=_f(a,o),e.callbackPriority=t,e.callbackNode=a,t}return o!==null&&o!==null&&fd(o),e.callbackPriority=2,e.callbackNode=null,2}function Xy(e,t){if(it!==0&&it!==5)return e.callbackNode=null,e.callbackPriority=0,null;var a=e.callbackNode;if(Fi()&&e.callbackNode!==a)return null;var o=ce;return o=Ai(e,e===Oe?o:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o===0?null:(Dy(e,o,t),jy(e,sa()),e.callbackNode!=null&&e.callbackNode===a?Xy.bind(null,e):null)}function $g(e,t){if(Fi())return null;Dy(e,t,!0)}function lI(){hI(function(){(ye&6)!==0?_f(Dk,rI):Vy()})}function wm(){if(zo===0){var e=El;e===0&&(e=xu,xu<<=1,(xu&261888)===0&&(xu=256)),zo=e}return zo}function ek(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:zu(""+e)}function tk(e,t){var a=t.ownerDocument.createElement("input");return a.name=t.name,a.value=t.value,e.id&&a.setAttribute("form",e.id),t.parentNode.insertBefore(a,t),e=new FormData(e),a.parentNode.removeChild(a),e}function nI(e,t,a,o,r){if(t==="submit"&&a&&a.stateNode===r){var l=ek((r[Zt]||null).action),n=o.submitter;n&&(t=(t=n[Zt]||null)?ek(t.formAction):n.getAttribute("formAction"),t!==null&&(l=t,n=null));var s=new Ti("action","action",null,o,r);e.push({event:s,listeners:[{instance:null,listener:function(){if(o.defaultPrevented){if(zo!==0){var u=n?tk(r,n):new FormData(r);kf(a,{pending:!0,data:u,method:r.method,action:l},null,u)}}else typeof l=="function"&&(s.preventDefault(),u=n?tk(r,n):new FormData(r),kf(a,{pending:!0,data:u,method:r.method,action:l},l,u))},currentTarget:r}]})}}for(Ou=0;Ou<rf.length;Ou++)Bu=rf[Ou],ak=Bu.toLowerCase(),ok=Bu[0].toUpperCase()+Bu.slice(1),Pa(ak,"on"+ok);var Bu,ak,ok,Ou;Pa(rv,"onAnimationEnd");Pa(lv,"onAnimationIteration");Pa(nv,"onAnimationStart");Pa("dblclick","onDoubleClick");Pa("focusin","onFocus");Pa("focusout","onBlur");Pa(CC,"onTransitionRun");Pa(IC,"onTransitionStart");Pa(wC,"onTransitionCancel");Pa(sv,"onTransitionEnd");Al("onMouseEnter",["mouseout","mouseover"]);Al("onMouseLeave",["mouseout","mouseover"]);Al("onPointerEnter",["pointerout","pointerover"]);Al("onPointerLeave",["pointerout","pointerover"]);Dr("onChange","change click focusin focusout input keydown keyup selectionchange".split(" "));Dr("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" "));Dr("onBeforeInput",["compositionend","keypress","textInput","paste"]);Dr("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" "));Dr("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" "));Dr("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var ns="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),sI=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(ns));function Qy(e,t){t=(t&4)!==0;for(var a=0;a<e.length;a++){var o=e[a],r=o.event;o=o.listeners;e:{var l=void 0;if(t)for(var n=o.length-1;0<=n;n--){var s=o[n],u=s.instance,i=s.currentTarget;if(s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(c){ri(c)}r.currentTarget=null,l=u}else for(n=0;n<o.length;n++){if(s=o[n],u=s.instance,i=s.currentTarget,s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(c){ri(c)}r.currentTarget=null,l=u}}}}function ne(e,t){var a=t[Kd];a===void 0&&(a=t[Kd]=new Set);var o=e+"__bubble";a.has(o)||(Wy(t,e,2,!1),a.add(o))}function qd(e,t,a){var o=0;t&&(o|=4),Wy(a,e,o,t)}var Pu="_reactListening"+Math.random().toString(36).slice(2);function Rm(e){if(!e[Pu]){e[Pu]=!0,zk.forEach(function(a){a!=="selectionchange"&&(sI.has(a)||qd(a,!1,e),qd(a,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[Pu]||(t[Pu]=!0,qd("selectionchange",!1,t))}}function Wy(e,t,a,o){switch(sb(t)){case 2:var r=PI;break;case 8:r=UI;break;default:r=Dm}a=r.bind(null,t,a,e),r=void 0,!tf||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(r=!0),o?r!==void 0?e.addEventListener(t,a,{capture:!0,passive:r}):e.addEventListener(t,a,!0):r!==void 0?e.addEventListener(t,a,{passive:r}):e.addEventListener(t,a,!1)}function zd(e,t,a,o,r){var l=o;if((t&1)===0&&(t&2)===0&&o!==null)e:for(;;){if(o===null)return;var n=o.tag;if(n===3||n===4){var s=o.stateNode.containerInfo;if(s===r)break;if(n===4)for(n=o.return;n!==null;){var u=n.tag;if((u===3||u===4)&&n.stateNode.containerInfo===r)return;n=n.return}for(;s!==null;){if(n=cl(s),n===null)return;if(u=n.tag,u===5||u===6||u===26||u===27){o=l=n;continue e}s=s.parentNode}}o=o.return}Qk(function(){var i=l,c=jf(a),d=[];e:{var p=uv.get(e);if(p!==void 0){var g=Ti,S=e;switch(e){case"keypress":if(Hu(a)===0)break e;case"keydown":case"keyup":g=aC;break;case"focusin":S="focus",g=kd;break;case"focusout":S="blur",g=kd;break;case"beforeblur":case"afterblur":g=kd;break;case"click":if(a.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":g=cg;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":g=VL;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":g=lC;break;case rv:case lv:case nv:g=QL;break;case sv:g=sC;break;case"scroll":case"scrollend":g=FL;break;case"wheel":g=iC;break;case"copy":case"cut":case"paste":g=YL;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":g=fg;break;case"toggle":case"beforetoggle":g=dC}var v=(t&4)!==0,x=!v&&(e==="scroll"||e==="scrollend"),f=v?p!==null?p+"Capture":null:p;v=[];for(var m=i,h;m!==null;){var b=m;if(h=b.stateNode,b=b.tag,b!==5&&b!==26&&b!==27||h===null||f===null||(b=Jn(m,f),b!=null&&v.push(ss(m,b,h))),x)break;m=m.return}0<v.length&&(p=new g(p,S,null,a,c),d.push({event:p,listeners:v}))}}if((t&7)===0){e:{if(p=e==="mouseover"||e==="pointerover",g=e==="mouseout"||e==="pointerout",p&&a!==ef&&(S=a.relatedTarget||a.fromElement)&&(cl(S)||S[ql]))break e;if((g||p)&&(p=c.window===c?c:(p=c.ownerDocument)?p.defaultView||p.parentWindow:window,g?(S=a.relatedTarget||a.toElement,g=i,S=S?cl(S):null,S!==null&&(x=ds(S),v=S.tag,S!==x||v!==5&&v!==27&&v!==6)&&(S=null)):(g=null,S=i),g!==S)){if(v=cg,b="onMouseLeave",f="onMouseEnter",m="mouse",(e==="pointerout"||e==="pointerover")&&(v=fg,b="onPointerLeave",f="onPointerEnter",m="pointer"),x=g==null?p:Pn(g),h=S==null?p:Pn(S),p=new v(b,m+"leave",g,a,c),p.target=x,p.relatedTarget=h,b=null,cl(c)===i&&(v=new v(f,m+"enter",S,a,c),v.target=h,v.relatedTarget=x,b=v),x=b,g&&S)t:{for(v=uI,f=g,m=S,h=0,b=f;b;b=v(b))h++;b=0;for(var y=m;y;y=v(y))b++;for(;0<h-b;)f=v(f),h--;for(;0<b-h;)m=v(m),b--;for(;h--;){if(f===m||m!==null&&f===m.alternate){v=f;break t}f=v(f),m=v(m)}v=null}else v=null;g!==null&&rk(d,p,g,v,!1),S!==null&&x!==null&&rk(d,x,S,v,!0)}}e:{if(p=i?Pn(i):window,g=p.nodeName&&p.nodeName.toLowerCase(),g==="select"||g==="input"&&p.type==="file")var A=gg;else if(hg(p))if($k)A=xC;else{A=yC;var C=vC}else g=p.nodeName,!g||g.toLowerCase()!=="input"||p.type!=="checkbox"&&p.type!=="radio"?i&&Vf(i.elementType)&&(A=gg):A=bC;if(A&&(A=A(e,i))){Jk(d,A,a,c);break e}C&&C(e,p,i),e==="focusout"&&i&&p.type==="number"&&i.memoizedProps.value!=null&&$d(p,"number",p.value)}switch(C=i?Pn(i):window,e){case"focusin":(hg(C)||C.contentEditable==="true")&&(ml=C,af=i,_n=null);break;case"focusout":_n=af=ml=null;break;case"mousedown":of=!0;break;case"contextmenu":case"mouseup":case"dragend":of=!1,bg(d,a,c);break;case"selectionchange":if(LC)break;case"keydown":case"keyup":bg(d,a,c)}var I;if(Wf)e:{switch(e){case"compositionstart":var O="onCompositionStart";break e;case"compositionend":O="onCompositionEnd";break e;case"compositionupdate":O="onCompositionUpdate";break e}O=void 0}else fl?Kk(e,a)&&(O="onCompositionEnd"):e==="keydown"&&a.keyCode===229&&(O="onCompositionStart");O&&(Yk&&a.locale!=="ko"&&(fl||O!=="onCompositionStart"?O==="onCompositionEnd"&&fl&&(I=Wk()):(Uo=c,Xf="value"in Uo?Uo.value:Uo.textContent,fl=!0)),C=xi(i,O),0<C.length&&(O=new dg(O,e,null,a,c),d.push({event:O,listeners:C}),I?O.data=I:(I=Zk(a),I!==null&&(O.data=I)))),(I=mC?pC(e,a):hC(e,a))&&(O=xi(i,"onBeforeInput"),0<O.length&&(C=new dg("onBeforeInput","beforeinput",null,a,c),d.push({event:C,listeners:O}),C.data=I)),nI(d,e,i,a,c)}Qy(d,t)})}function ss(e,t,a){return{instance:e,listener:t,currentTarget:a}}function xi(e,t){for(var a=t+"Capture",o=[];e!==null;){var r=e,l=r.stateNode;if(r=r.tag,r!==5&&r!==26&&r!==27||l===null||(r=Jn(e,a),r!=null&&o.unshift(ss(e,r,l)),r=Jn(e,t),r!=null&&o.push(ss(e,r,l))),e.tag===3)return o;e=e.return}return[]}function uI(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function rk(e,t,a,o,r){for(var l=t._reactName,n=[];a!==null&&a!==o;){var s=a,u=s.alternate,i=s.stateNode;if(s=s.tag,u!==null&&u===o)break;s!==5&&s!==26&&s!==27||i===null||(u=i,r?(i=Jn(a,l),i!=null&&n.unshift(ss(a,i,u))):r||(i=Jn(a,l),i!=null&&n.push(ss(a,i,u)))),a=a.return}n.length!==0&&e.push({event:t,listeners:n})}var iI=/\r\n?/g,cI=/\u0000|\uFFFD/g;function lk(e){return(typeof e=="string"?e:""+e).replace(iI,`
`).replace(cI,"")}function Yy(e,t){return t=lk(t),lk(e)===t}function Re(e,t,a,o,r,l){switch(a){case"children":typeof o=="string"?t==="body"||t==="textarea"&&o===""||Tl(e,o):(typeof o=="number"||typeof o=="bigint")&&t!=="body"&&Tl(e,""+o);break;case"className":Cu(e,"class",o);break;case"tabIndex":Cu(e,"tabindex",o);break;case"dir":case"role":case"viewBox":case"width":case"height":Cu(e,a,o);break;case"style":Xk(e,o,l);break;case"data":if(t!=="object"){Cu(e,"data",o);break}case"src":case"href":if(o===""&&(t!=="a"||a!=="href")){e.removeAttribute(a);break}if(o==null||typeof o=="function"||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=zu(""+o),e.setAttribute(a,o);break;case"action":case"formAction":if(typeof o=="function"){e.setAttribute(a,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof l=="function"&&(a==="formAction"?(t!=="input"&&Re(e,t,"name",r.name,r,null),Re(e,t,"formEncType",r.formEncType,r,null),Re(e,t,"formMethod",r.formMethod,r,null),Re(e,t,"formTarget",r.formTarget,r,null)):(Re(e,t,"encType",r.encType,r,null),Re(e,t,"method",r.method,r,null),Re(e,t,"target",r.target,r,null)));if(o==null||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=zu(""+o),e.setAttribute(a,o);break;case"onClick":o!=null&&(e.onclick=io);break;case"onScroll":o!=null&&ne("scroll",e);break;case"onScrollEnd":o!=null&&ne("scrollend",e);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(w(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(w(60));e.innerHTML=a}}break;case"multiple":e.multiple=o&&typeof o!="function"&&typeof o!="symbol";break;case"muted":e.muted=o&&typeof o!="function"&&typeof o!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(o==null||typeof o=="function"||typeof o=="boolean"||typeof o=="symbol"){e.removeAttribute("xlink:href");break}a=zu(""+o),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",a);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""+o):e.removeAttribute(a);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":o&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""):e.removeAttribute(a);break;case"capture":case"download":o===!0?e.setAttribute(a,""):o!==!1&&o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,o):e.removeAttribute(a);break;case"cols":case"rows":case"size":case"span":o!=null&&typeof o!="function"&&typeof o!="symbol"&&!isNaN(o)&&1<=o?e.setAttribute(a,o):e.removeAttribute(a);break;case"rowSpan":case"start":o==null||typeof o=="function"||typeof o=="symbol"||isNaN(o)?e.removeAttribute(a):e.setAttribute(a,o);break;case"popover":ne("beforetoggle",e),ne("toggle",e),qu(e,"popover",o);break;case"xlinkActuate":to(e,"http://www.w3.org/1999/xlink","xlink:actuate",o);break;case"xlinkArcrole":to(e,"http://www.w3.org/1999/xlink","xlink:arcrole",o);break;case"xlinkRole":to(e,"http://www.w3.org/1999/xlink","xlink:role",o);break;case"xlinkShow":to(e,"http://www.w3.org/1999/xlink","xlink:show",o);break;case"xlinkTitle":to(e,"http://www.w3.org/1999/xlink","xlink:title",o);break;case"xlinkType":to(e,"http://www.w3.org/1999/xlink","xlink:type",o);break;case"xmlBase":to(e,"http://www.w3.org/XML/1998/namespace","xml:base",o);break;case"xmlLang":to(e,"http://www.w3.org/XML/1998/namespace","xml:lang",o);break;case"xmlSpace":to(e,"http://www.w3.org/XML/1998/namespace","xml:space",o);break;case"is":qu(e,"is",o);break;case"innerText":case"textContent":break;default:(!(2<a.length)||a[0]!=="o"&&a[0]!=="O"||a[1]!=="n"&&a[1]!=="N")&&(a=_L.get(a)||a,qu(e,a,o))}}function Af(e,t,a,o,r,l){switch(a){case"style":Xk(e,o,l);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(w(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(w(60));e.innerHTML=a}}break;case"children":typeof o=="string"?Tl(e,o):(typeof o=="number"||typeof o=="bigint")&&Tl(e,""+o);break;case"onScroll":o!=null&&ne("scroll",e);break;case"onScrollEnd":o!=null&&ne("scrollend",e);break;case"onClick":o!=null&&(e.onclick=io);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!_k.hasOwnProperty(a))e:{if(a[0]==="o"&&a[1]==="n"&&(r=a.endsWith("Capture"),t=a.slice(2,r?a.length-7:void 0),l=e[Zt]||null,l=l!=null?l[a]:null,typeof l=="function"&&e.removeEventListener(t,l,r),typeof o=="function")){typeof l!="function"&&l!==null&&(a in e?e[a]=null:e.hasAttribute(a)&&e.removeAttribute(a)),e.addEventListener(t,o,r);break e}a in e?e[a]=o:o===!0?e.setAttribute(a,""):qu(e,a,o)}}}function Rt(e,t,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":ne("error",e),ne("load",e);var o=!1,r=!1,l;for(l in a)if(a.hasOwnProperty(l)){var n=a[l];if(n!=null)switch(l){case"src":o=!0;break;case"srcSet":r=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(w(137,t));default:Re(e,t,l,n,a,null)}}r&&Re(e,t,"srcSet",a.srcSet,a,null),o&&Re(e,t,"src",a.src,a,null);return;case"input":ne("invalid",e);var s=l=n=r=null,u=null,i=null;for(o in a)if(a.hasOwnProperty(o)){var c=a[o];if(c!=null)switch(o){case"name":r=c;break;case"type":n=c;break;case"checked":u=c;break;case"defaultChecked":i=c;break;case"value":l=c;break;case"defaultValue":s=c;break;case"children":case"dangerouslySetInnerHTML":if(c!=null)throw Error(w(137,t));break;default:Re(e,t,o,c,a,null)}}Gk(e,l,s,u,i,n,r,!1);return;case"select":ne("invalid",e),o=n=l=null;for(r in a)if(a.hasOwnProperty(r)&&(s=a[r],s!=null))switch(r){case"value":l=s;break;case"defaultValue":n=s;break;case"multiple":o=s;default:Re(e,t,r,s,a,null)}t=l,a=n,e.multiple=!!o,t!=null?xl(e,!!o,t,!1):a!=null&&xl(e,!!o,a,!0);return;case"textarea":ne("invalid",e),l=r=o=null;for(n in a)if(a.hasOwnProperty(n)&&(s=a[n],s!=null))switch(n){case"value":o=s;break;case"defaultValue":r=s;break;case"children":l=s;break;case"dangerouslySetInnerHTML":if(s!=null)throw Error(w(91));break;default:Re(e,t,n,s,a,null)}jk(e,o,r,l);return;case"option":for(u in a)if(a.hasOwnProperty(u)&&(o=a[u],o!=null))switch(u){case"selected":e.selected=o&&typeof o!="function"&&typeof o!="symbol";break;default:Re(e,t,u,o,a,null)}return;case"dialog":ne("beforetoggle",e),ne("toggle",e),ne("cancel",e),ne("close",e);break;case"iframe":case"object":ne("load",e);break;case"video":case"audio":for(o=0;o<ns.length;o++)ne(ns[o],e);break;case"image":ne("error",e),ne("load",e);break;case"details":ne("toggle",e);break;case"embed":case"source":case"link":ne("error",e),ne("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(i in a)if(a.hasOwnProperty(i)&&(o=a[i],o!=null))switch(i){case"children":case"dangerouslySetInnerHTML":throw Error(w(137,t));default:Re(e,t,i,o,a,null)}return;default:if(Vf(t)){for(c in a)a.hasOwnProperty(c)&&(o=a[c],o!==void 0&&Af(e,t,c,o,a,void 0));return}}for(s in a)a.hasOwnProperty(s)&&(o=a[s],o!=null&&Re(e,t,s,o,a,null))}function dI(e,t,a,o){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var r=null,l=null,n=null,s=null,u=null,i=null,c=null;for(g in a){var d=a[g];if(a.hasOwnProperty(g)&&d!=null)switch(g){case"checked":break;case"value":break;case"defaultValue":u=d;default:o.hasOwnProperty(g)||Re(e,t,g,null,o,d)}}for(var p in o){var g=o[p];if(d=a[p],o.hasOwnProperty(p)&&(g!=null||d!=null))switch(p){case"type":l=g;break;case"name":r=g;break;case"checked":i=g;break;case"defaultChecked":c=g;break;case"value":n=g;break;case"defaultValue":s=g;break;case"children":case"dangerouslySetInnerHTML":if(g!=null)throw Error(w(137,t));break;default:g!==d&&Re(e,t,p,g,o,d)}}Jd(e,n,s,u,i,c,l,r);return;case"select":g=n=s=p=null;for(l in a)if(u=a[l],a.hasOwnProperty(l)&&u!=null)switch(l){case"value":break;case"multiple":g=u;default:o.hasOwnProperty(l)||Re(e,t,l,null,o,u)}for(r in o)if(l=o[r],u=a[r],o.hasOwnProperty(r)&&(l!=null||u!=null))switch(r){case"value":p=l;break;case"defaultValue":s=l;break;case"multiple":n=l;default:l!==u&&Re(e,t,r,l,o,u)}t=s,a=n,o=g,p!=null?xl(e,!!a,p,!1):!!o!=!!a&&(t!=null?xl(e,!!a,t,!0):xl(e,!!a,a?[]:"",!1));return;case"textarea":g=p=null;for(s in a)if(r=a[s],a.hasOwnProperty(s)&&r!=null&&!o.hasOwnProperty(s))switch(s){case"value":break;case"children":break;default:Re(e,t,s,null,o,r)}for(n in o)if(r=o[n],l=a[n],o.hasOwnProperty(n)&&(r!=null||l!=null))switch(n){case"value":p=r;break;case"defaultValue":g=r;break;case"children":break;case"dangerouslySetInnerHTML":if(r!=null)throw Error(w(91));break;default:r!==l&&Re(e,t,n,r,o,l)}Vk(e,p,g);return;case"option":for(var S in a)if(p=a[S],a.hasOwnProperty(S)&&p!=null&&!o.hasOwnProperty(S))switch(S){case"selected":e.selected=!1;break;default:Re(e,t,S,null,o,p)}for(u in o)if(p=o[u],g=a[u],o.hasOwnProperty(u)&&p!==g&&(p!=null||g!=null))switch(u){case"selected":e.selected=p&&typeof p!="function"&&typeof p!="symbol";break;default:Re(e,t,u,p,o,g)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var v in a)p=a[v],a.hasOwnProperty(v)&&p!=null&&!o.hasOwnProperty(v)&&Re(e,t,v,null,o,p);for(i in o)if(p=o[i],g=a[i],o.hasOwnProperty(i)&&p!==g&&(p!=null||g!=null))switch(i){case"children":case"dangerouslySetInnerHTML":if(p!=null)throw Error(w(137,t));break;default:Re(e,t,i,p,o,g)}return;default:if(Vf(t)){for(var x in a)p=a[x],a.hasOwnProperty(x)&&p!==void 0&&!o.hasOwnProperty(x)&&Af(e,t,x,void 0,o,p);for(c in o)p=o[c],g=a[c],!o.hasOwnProperty(c)||p===g||p===void 0&&g===void 0||Af(e,t,c,p,o,g);return}}for(var f in a)p=a[f],a.hasOwnProperty(f)&&p!=null&&!o.hasOwnProperty(f)&&Re(e,t,f,null,o,p);for(d in o)p=o[d],g=a[d],!o.hasOwnProperty(d)||p===g||p==null&&g==null||Re(e,t,d,p,o,g)}function nk(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function fI(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,a=performance.getEntriesByType("resource"),o=0;o<a.length;o++){var r=a[o],l=r.transferSize,n=r.initiatorType,s=r.duration;if(l&&s&&nk(n)){for(n=0,s=r.responseEnd,o+=1;o<a.length;o++){var u=a[o],i=u.startTime;if(i>s)break;var c=u.transferSize,d=u.initiatorType;c&&nk(d)&&(u=u.responseEnd,n+=c*(u<s?1:(s-i)/(u-i)))}if(--o,t+=8*(l+n)/(r.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var Tf=null,Ef=null;function Si(e){return e.nodeType===9?e:e.ownerDocument}function sk(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Ky(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Df(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var _d=null;function mI(){var e=window.event;return e&&e.type==="popstate"?e===_d?!1:(_d=e,!0):(_d=null,!1)}var Zy=typeof setTimeout=="function"?setTimeout:void 0,pI=typeof clearTimeout=="function"?clearTimeout:void 0,uk=typeof Promise=="function"?Promise:void 0,hI=typeof queueMicrotask=="function"?queueMicrotask:typeof uk<"u"?function(e){return uk.resolve(null).then(e).catch(gI)}:Zy;function gI(e){setTimeout(function(){throw e})}function er(e){return e==="head"}function ik(e,t){var a=t,o=0;do{var r=a.nextSibling;if(e.removeChild(a),r&&r.nodeType===8)if(a=r.data,a==="/$"||a==="/&"){if(o===0){e.removeChild(r),Nl(t);return}o--}else if(a==="$"||a==="$?"||a==="$~"||a==="$!"||a==="&")o++;else if(a==="html")Kn(e.ownerDocument.documentElement);else if(a==="head"){a=e.ownerDocument.head,Kn(a);for(var l=a.firstChild;l;){var n=l.nextSibling,s=l.nodeName;l[hs]||s==="SCRIPT"||s==="STYLE"||s==="LINK"&&l.rel.toLowerCase()==="stylesheet"||a.removeChild(l),l=n}}else a==="body"&&Kn(e.ownerDocument.body);a=r}while(a);Nl(t)}function ck(e,t){var a=e;e=0;do{var o=a.nextSibling;if(a.nodeType===1?t?(a._stashedDisplay=a.style.display,a.style.display="none"):(a.style.display=a._stashedDisplay||"",a.getAttribute("style")===""&&a.removeAttribute("style")):a.nodeType===3&&(t?(a._stashedText=a.nodeValue,a.nodeValue=""):a.nodeValue=a._stashedText||""),o&&o.nodeType===8)if(a=o.data,a==="/$"){if(e===0)break;e--}else a!=="$"&&a!=="$?"&&a!=="$~"&&a!=="$!"||e++;a=o}while(a)}function Mf(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var a=t;switch(t=t.nextSibling,a.nodeName){case"HTML":case"HEAD":case"BODY":Mf(a),Gf(a);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(a.rel.toLowerCase()==="stylesheet")continue}e.removeChild(a)}}function kI(e,t,a,o){for(;e.nodeType===1;){var r=a;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!o&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(o){if(!e[hs])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(l=e.getAttribute("rel"),l==="stylesheet"&&e.hasAttribute("data-precedence"))break;if(l!==r.rel||e.getAttribute("href")!==(r.href==null||r.href===""?null:r.href)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin)||e.getAttribute("title")!==(r.title==null?null:r.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(l=e.getAttribute("src"),(l!==(r.src==null?null:r.src)||e.getAttribute("type")!==(r.type==null?null:r.type)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin))&&l&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var l=r.name==null?null:""+r.name;if(r.type==="hidden"&&e.getAttribute("name")===l)return e}else return e;if(e=Ca(e.nextSibling),e===null)break}return null}function vI(e,t,a){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!a||(e=Ca(e.nextSibling),e===null))return null;return e}function Jy(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Ca(e.nextSibling),e===null))return null;return e}function Of(e){return e.data==="$?"||e.data==="$~"}function Bf(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function yI(e,t){var a=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||a.readyState!=="loading")t();else{var o=function(){t(),a.removeEventListener("DOMContentLoaded",o)};a.addEventListener("DOMContentLoaded",o),e._reactRetry=o}}function Ca(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var Pf=null;function dk(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="/$"||a==="/&"){if(t===0)return Ca(e.nextSibling);t--}else a!=="$"&&a!=="$!"&&a!=="$?"&&a!=="$~"&&a!=="&"||t++}e=e.nextSibling}return null}function fk(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="$"||a==="$!"||a==="$?"||a==="$~"||a==="&"){if(t===0)return e;t--}else a!=="/$"&&a!=="/&"||t++}e=e.previousSibling}return null}function $y(e,t,a){switch(t=Si(a),e){case"html":if(e=t.documentElement,!e)throw Error(w(452));return e;case"head":if(e=t.head,!e)throw Error(w(453));return e;case"body":if(e=t.body,!e)throw Error(w(454));return e;default:throw Error(w(451))}}function Kn(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);Gf(e)}var Ia=new Map,mk=new Set;function Li(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var bo=be.d;be.d={f:bI,r:xI,D:SI,C:LI,L:CI,m:II,X:RI,S:wI,M:AI};function bI(){var e=bo.f(),t=_i();return e||t}function xI(e){var t=zl(e);t!==null&&t.tag===5&&t.type==="form"?Xv(t):bo.r(e)}var Gl=typeof document>"u"?null:document;function eb(e,t,a){var o=Gl;if(o&&typeof t=="string"&&t){var r=ba(t);r='link[rel="'+e+'"][href="'+r+'"]',typeof a=="string"&&(r+='[crossorigin="'+a+'"]'),mk.has(r)||(mk.add(r),e={rel:e,crossOrigin:a,href:t},o.querySelector(r)===null&&(t=o.createElement("link"),Rt(t,"link",e),vt(t),o.head.appendChild(t)))}}function SI(e){bo.D(e),eb("dns-prefetch",e,null)}function LI(e,t){bo.C(e,t),eb("preconnect",e,t)}function CI(e,t,a){bo.L(e,t,a);var o=Gl;if(o&&e&&t){var r='link[rel="preload"][as="'+ba(t)+'"]';t==="image"&&a&&a.imageSrcSet?(r+='[imagesrcset="'+ba(a.imageSrcSet)+'"]',typeof a.imageSizes=="string"&&(r+='[imagesizes="'+ba(a.imageSizes)+'"]')):r+='[href="'+ba(e)+'"]';var l=r;switch(t){case"style":l=Ul(e);break;case"script":l=Vl(e)}Ia.has(l)||(e=ze({rel:"preload",href:t==="image"&&a&&a.imageSrcSet?void 0:e,as:t},a),Ia.set(l,e),o.querySelector(r)!==null||t==="style"&&o.querySelector(xs(l))||t==="script"&&o.querySelector(Ss(l))||(t=o.createElement("link"),Rt(t,"link",e),vt(t),o.head.appendChild(t)))}}function II(e,t){bo.m(e,t);var a=Gl;if(a&&e){var o=t&&typeof t.as=="string"?t.as:"script",r='link[rel="modulepreload"][as="'+ba(o)+'"][href="'+ba(e)+'"]',l=r;switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":l=Vl(e)}if(!Ia.has(l)&&(e=ze({rel:"modulepreload",href:e},t),Ia.set(l,e),a.querySelector(r)===null)){switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(a.querySelector(Ss(l)))return}o=a.createElement("link"),Rt(o,"link",e),vt(o),a.head.appendChild(o)}}}function wI(e,t,a){bo.S(e,t,a);var o=Gl;if(o&&e){var r=bl(o).hoistableStyles,l=Ul(e);t=t||"default";var n=r.get(l);if(!n){var s={loading:0,preload:null};if(n=o.querySelector(xs(l)))s.loading=5;else{e=ze({rel:"stylesheet",href:e,"data-precedence":t},a),(a=Ia.get(l))&&Am(e,a);var u=n=o.createElement("link");vt(u),Rt(u,"link",e),u._p=new Promise(function(i,c){u.onload=i,u.onerror=c}),u.addEventListener("load",function(){s.loading|=1}),u.addEventListener("error",function(){s.loading|=2}),s.loading|=4,Yu(n,t,o)}n={type:"stylesheet",instance:n,count:1,state:s},r.set(l,n)}}}function RI(e,t){bo.X(e,t);var a=Gl;if(a&&e){var o=bl(a).hoistableScripts,r=Vl(e),l=o.get(r);l||(l=a.querySelector(Ss(r)),l||(e=ze({src:e,async:!0},t),(t=Ia.get(r))&&Tm(e,t),l=a.createElement("script"),vt(l),Rt(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function AI(e,t){bo.M(e,t);var a=Gl;if(a&&e){var o=bl(a).hoistableScripts,r=Vl(e),l=o.get(r);l||(l=a.querySelector(Ss(r)),l||(e=ze({src:e,async:!0,type:"module"},t),(t=Ia.get(r))&&Tm(e,t),l=a.createElement("script"),vt(l),Rt(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function pk(e,t,a,o){var r=(r=_o.current)?Li(r):null;if(!r)throw Error(w(446));switch(e){case"meta":case"title":return null;case"style":return typeof a.precedence=="string"&&typeof a.href=="string"?(t=Ul(a.href),a=bl(r).hoistableStyles,o=a.get(t),o||(o={type:"style",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};case"link":if(a.rel==="stylesheet"&&typeof a.href=="string"&&typeof a.precedence=="string"){e=Ul(a.href);var l=bl(r).hoistableStyles,n=l.get(e);if(n||(r=r.ownerDocument||r,n={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},l.set(e,n),(l=r.querySelector(xs(e)))&&!l._p&&(n.instance=l,n.state.loading=5),Ia.has(e)||(a={rel:"preload",as:"style",href:a.href,crossOrigin:a.crossOrigin,integrity:a.integrity,media:a.media,hrefLang:a.hrefLang,referrerPolicy:a.referrerPolicy},Ia.set(e,a),l||TI(r,e,a,n.state))),t&&o===null)throw Error(w(528,""));return n}if(t&&o!==null)throw Error(w(529,""));return null;case"script":return t=a.async,a=a.src,typeof a=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=Vl(a),a=bl(r).hoistableScripts,o=a.get(t),o||(o={type:"script",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};default:throw Error(w(444,e))}}function Ul(e){return'href="'+ba(e)+'"'}function xs(e){return'link[rel="stylesheet"]['+e+"]"}function tb(e){return ze({},e,{"data-precedence":e.precedence,precedence:null})}function TI(e,t,a,o){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?o.loading=1:(t=e.createElement("link"),o.preload=t,t.addEventListener("load",function(){return o.loading|=1}),t.addEventListener("error",function(){return o.loading|=2}),Rt(t,"link",a),vt(t),e.head.appendChild(t))}function Vl(e){return'[src="'+ba(e)+'"]'}function Ss(e){return"script[async]"+e}function hk(e,t,a){if(t.count++,t.instance===null)switch(t.type){case"style":var o=e.querySelector('style[data-href~="'+ba(a.href)+'"]');if(o)return t.instance=o,vt(o),o;var r=ze({},a,{"data-href":a.href,"data-precedence":a.precedence,href:null,precedence:null});return o=(e.ownerDocument||e).createElement("style"),vt(o),Rt(o,"style",r),Yu(o,a.precedence,e),t.instance=o;case"stylesheet":r=Ul(a.href);var l=e.querySelector(xs(r));if(l)return t.state.loading|=4,t.instance=l,vt(l),l;o=tb(a),(r=Ia.get(r))&&Am(o,r),l=(e.ownerDocument||e).createElement("link"),vt(l);var n=l;return n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Rt(l,"link",o),t.state.loading|=4,Yu(l,a.precedence,e),t.instance=l;case"script":return l=Vl(a.src),(r=e.querySelector(Ss(l)))?(t.instance=r,vt(r),r):(o=a,(r=Ia.get(l))&&(o=ze({},a),Tm(o,r)),e=e.ownerDocument||e,r=e.createElement("script"),vt(r),Rt(r,"link",o),e.head.appendChild(r),t.instance=r);case"void":return null;default:throw Error(w(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(o=t.instance,t.state.loading|=4,Yu(o,a.precedence,e));return t.instance}function Yu(e,t,a){for(var o=a.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),r=o.length?o[o.length-1]:null,l=r,n=0;n<o.length;n++){var s=o[n];if(s.dataset.precedence===t)l=s;else if(l!==r)break}l?l.parentNode.insertBefore(e,l.nextSibling):(t=a.nodeType===9?a.head:a,t.insertBefore(e,t.firstChild))}function Am(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function Tm(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var Ku=null;function gk(e,t,a){if(Ku===null){var o=new Map,r=Ku=new Map;r.set(a,o)}else r=Ku,o=r.get(a),o||(o=new Map,r.set(a,o));if(o.has(e))return o;for(o.set(e,null),a=a.getElementsByTagName(e),r=0;r<a.length;r++){var l=a[r];if(!(l[hs]||l[Ct]||e==="link"&&l.getAttribute("rel")==="stylesheet")&&l.namespaceURI!=="http://www.w3.org/2000/svg"){var n=l.getAttribute(t)||"";n=e+n;var s=o.get(n);s?s.push(l):o.set(n,[l])}}return o}function kk(e,t,a){e=e.ownerDocument||e,e.head.insertBefore(a,t==="title"?e.querySelector("head > title"):null)}function EI(e,t,a){if(a===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function ab(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function DI(e,t,a,o){if(a.type==="stylesheet"&&(typeof o.media!="string"||matchMedia(o.media).matches!==!1)&&(a.state.loading&4)===0){if(a.instance===null){var r=Ul(o.href),l=t.querySelector(xs(r));if(l){t=l._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Ci.bind(e),t.then(e,e)),a.state.loading|=4,a.instance=l,vt(l);return}l=t.ownerDocument||t,o=tb(o),(r=Ia.get(r))&&Am(o,r),l=l.createElement("link"),vt(l);var n=l;n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Rt(l,"link",o),a.instance=l}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(a,t),(t=a.state.preload)&&(a.state.loading&3)===0&&(e.count++,a=Ci.bind(e),t.addEventListener("load",a),t.addEventListener("error",a))}}var Hd=0;function MI(e,t){return e.stylesheets&&e.count===0&&Zu(e,e.stylesheets),0<e.count||0<e.imgCount?function(a){var o=setTimeout(function(){if(e.stylesheets&&Zu(e,e.stylesheets),e.unsuspend){var l=e.unsuspend;e.unsuspend=null,l()}},6e4+t);0<e.imgBytes&&Hd===0&&(Hd=62500*fI());var r=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&Zu(e,e.stylesheets),e.unsuspend)){var l=e.unsuspend;e.unsuspend=null,l()}},(e.imgBytes>Hd?50:800)+t);return e.unsuspend=a,function(){e.unsuspend=null,clearTimeout(o),clearTimeout(r)}}:null}function Ci(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)Zu(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Ii=null;function Zu(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Ii=new Map,t.forEach(OI,e),Ii=null,Ci.call(e))}function OI(e,t){if(!(t.state.loading&4)){var a=Ii.get(e);if(a)var o=a.get(null);else{a=new Map,Ii.set(e,a);for(var r=e.querySelectorAll("link[data-precedence],style[data-precedence]"),l=0;l<r.length;l++){var n=r[l];(n.nodeName==="LINK"||n.getAttribute("media")!=="not all")&&(a.set(n.dataset.precedence,n),o=n)}o&&a.set(null,o)}r=t.instance,n=r.getAttribute("data-precedence"),l=a.get(n)||o,l===o&&a.set(null,r),a.set(n,r),this.count++,o=Ci.bind(this),r.addEventListener("load",o),r.addEventListener("error",o),l?l.parentNode.insertBefore(r,l.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(r,e.firstChild)),t.state.loading|=4}}var us={$$typeof:uo,Provider:null,Consumer:null,_currentValue:xr,_currentValue2:xr,_threadCount:0};function BI(e,t,a,o,r,l,n,s,u){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=md(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=md(0),this.hiddenUpdates=md(null),this.identifierPrefix=o,this.onUncaughtError=r,this.onCaughtError=l,this.onRecoverableError=n,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=u,this.incompleteTransitions=new Map}function ob(e,t,a,o,r,l,n,s,u,i,c,d){return e=new BI(e,t,a,n,u,i,c,d,s),t=1,l===!0&&(t|=24),l=la(3,null,null,t),e.current=l,l.stateNode=e,t=tm(),t.refCount++,e.pooledCache=t,t.refCount++,l.memoizedState={element:o,isDehydrated:a,cache:t},rm(l),e}function rb(e){return e?(e=gl,e):gl}function lb(e,t,a,o,r,l){r=rb(r),o.context===null?o.context=r:o.pendingContext=r,o=Fo(t),o.payload={element:a},l=l===void 0?null:l,l!==null&&(o.callback=l),a=Go(e,o,t),a!==null&&(Kt(a,e,t),Fn(a,e,t))}function vk(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var a=e.retryLane;e.retryLane=a!==0&&a<t?a:t}}function Em(e,t){vk(e,t),(e=e.alternate)&&vk(e,t)}function nb(e){if(e.tag===13||e.tag===31){var t=Br(e,67108864);t!==null&&Kt(t,e,67108864),Em(e,67108864)}}function yk(e){if(e.tag===13||e.tag===31){var t=ca();t=Hf(t);var a=Br(e,t);a!==null&&Kt(a,e,t),Em(e,t)}}var wi=!0;function PI(e,t,a,o){var r=Q.T;Q.T=null;var l=be.p;try{be.p=2,Dm(e,t,a,o)}finally{be.p=l,Q.T=r}}function UI(e,t,a,o){var r=Q.T;Q.T=null;var l=be.p;try{be.p=8,Dm(e,t,a,o)}finally{be.p=l,Q.T=r}}function Dm(e,t,a,o){if(wi){var r=Uf(o);if(r===null)zd(e,t,o,Ri,a),bk(e,o);else if(qI(r,e,t,a,o))o.stopPropagation();else if(bk(e,o),t&4&&-1<NI.indexOf(e)){for(;r!==null;){var l=zl(r);if(l!==null)switch(l.tag){case 3:if(l=l.stateNode,l.current.memoizedState.isDehydrated){var n=vr(l.pendingLanes);if(n!==0){var s=l;for(s.pendingLanes|=2,s.entangledLanes|=2;n;){var u=1<<31-ia(n);s.entanglements[1]|=u,n&=~u}Ya(l),(ye&6)===0&&(gi=sa()+500,bs(0,!1))}}break;case 31:case 13:s=Br(l,2),s!==null&&Kt(s,l,2),_i(),Em(l,2)}if(l=Uf(o),l===null&&zd(e,t,o,Ri,a),l===r)break;r=l}r!==null&&o.stopPropagation()}else zd(e,t,o,null,a)}}function Uf(e){return e=jf(e),Mm(e)}var Ri=null;function Mm(e){if(Ri=null,e=cl(e),e!==null){var t=ds(e);if(t===null)e=null;else{var a=t.tag;if(a===13){if(e=wk(t),e!==null)return e;e=null}else if(a===31){if(e=Rk(t),e!==null)return e;e=null}else if(a===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Ri=e,null}function sb(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(CL()){case Dk:return 2;case Mk:return 8;case ai:case IL:return 32;case Ok:return 268435456;default:return 32}default:return 32}}var Nf=!1,Xo=null,Qo=null,Wo=null,is=new Map,cs=new Map,Bo=[],NI="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function bk(e,t){switch(e){case"focusin":case"focusout":Xo=null;break;case"dragenter":case"dragleave":Qo=null;break;case"mouseover":case"mouseout":Wo=null;break;case"pointerover":case"pointerout":is.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":cs.delete(t.pointerId)}}function Dn(e,t,a,o,r,l){return e===null||e.nativeEvent!==l?(e={blockedOn:t,domEventName:a,eventSystemFlags:o,nativeEvent:l,targetContainers:[r]},t!==null&&(t=zl(t),t!==null&&nb(t)),e):(e.eventSystemFlags|=o,t=e.targetContainers,r!==null&&t.indexOf(r)===-1&&t.push(r),e)}function qI(e,t,a,o,r){switch(t){case"focusin":return Xo=Dn(Xo,e,t,a,o,r),!0;case"dragenter":return Qo=Dn(Qo,e,t,a,o,r),!0;case"mouseover":return Wo=Dn(Wo,e,t,a,o,r),!0;case"pointerover":var l=r.pointerId;return is.set(l,Dn(is.get(l)||null,e,t,a,o,r)),!0;case"gotpointercapture":return l=r.pointerId,cs.set(l,Dn(cs.get(l)||null,e,t,a,o,r)),!0}return!1}function ub(e){var t=cl(e.target);if(t!==null){var a=ds(t);if(a!==null){if(t=a.tag,t===13){if(t=wk(a),t!==null){e.blockedOn=t,og(e.priority,function(){yk(a)});return}}else if(t===31){if(t=Rk(a),t!==null){e.blockedOn=t,og(e.priority,function(){yk(a)});return}}else if(t===3&&a.stateNode.current.memoizedState.isDehydrated){e.blockedOn=a.tag===3?a.stateNode.containerInfo:null;return}}}e.blockedOn=null}function Ju(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var a=Uf(e.nativeEvent);if(a===null){a=e.nativeEvent;var o=new a.constructor(a.type,a);ef=o,a.target.dispatchEvent(o),ef=null}else return t=zl(a),t!==null&&nb(t),e.blockedOn=a,!1;t.shift()}return!0}function xk(e,t,a){Ju(e)&&a.delete(t)}function zI(){Nf=!1,Xo!==null&&Ju(Xo)&&(Xo=null),Qo!==null&&Ju(Qo)&&(Qo=null),Wo!==null&&Ju(Wo)&&(Wo=null),is.forEach(xk),cs.forEach(xk)}function Uu(e,t){e.blockedOn===t&&(e.blockedOn=null,Nf||(Nf=!0,ct.unstable_scheduleCallback(ct.unstable_NormalPriority,zI)))}var Nu=null;function Sk(e){Nu!==e&&(Nu=e,ct.unstable_scheduleCallback(ct.unstable_NormalPriority,function(){Nu===e&&(Nu=null);for(var t=0;t<e.length;t+=3){var a=e[t],o=e[t+1],r=e[t+2];if(typeof o!="function"){if(Mm(o||a)===null)continue;break}var l=zl(a);l!==null&&(e.splice(t,3),t-=3,kf(l,{pending:!0,data:r,method:a.method,action:o},o,r))}}))}function Nl(e){function t(u){return Uu(u,e)}Xo!==null&&Uu(Xo,e),Qo!==null&&Uu(Qo,e),Wo!==null&&Uu(Wo,e),is.forEach(t),cs.forEach(t);for(var a=0;a<Bo.length;a++){var o=Bo[a];o.blockedOn===e&&(o.blockedOn=null)}for(;0<Bo.length&&(a=Bo[0],a.blockedOn===null);)ub(a),a.blockedOn===null&&Bo.shift();if(a=(e.ownerDocument||e).$$reactFormReplay,a!=null)for(o=0;o<a.length;o+=3){var r=a[o],l=a[o+1],n=r[Zt]||null;if(typeof l=="function")n||Sk(a);else if(n){var s=null;if(l&&l.hasAttribute("formAction")){if(r=l,n=l[Zt]||null)s=n.formAction;else if(Mm(r)!==null)continue}else s=n.action;typeof s=="function"?a[o+1]=s:(a.splice(o,3),o-=3),Sk(a)}}}function ib(){function e(l){l.canIntercept&&l.info==="react-transition"&&l.intercept({handler:function(){return new Promise(function(n){return r=n})},focusReset:"manual",scroll:"manual"})}function t(){r!==null&&(r(),r=null),o||setTimeout(a,20)}function a(){if(!o&&!navigation.transition){var l=navigation.currentEntry;l&&l.url!=null&&navigation.navigate(l.url,{state:l.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var o=!1,r=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(a,100),function(){o=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),r!==null&&(r(),r=null)}}}function Om(e){this._internalRoot=e}Gi.prototype.render=Om.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(w(409));var a=t.current,o=ca();lb(a,o,e,t,null,null)};Gi.prototype.unmount=Om.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;lb(e.current,2,null,e,null,null),_i(),t[ql]=null}};function Gi(e){this._internalRoot=e}Gi.prototype.unstable_scheduleHydration=function(e){if(e){var t=qk();e={blockedOn:null,target:e,priority:t};for(var a=0;a<Bo.length&&t!==0&&t<Bo[a].priority;a++);Bo.splice(a,0,e),a===0&&ub(e)}};var Lk=Ck.version;if(Lk!=="19.2.4")throw Error(w(527,Lk,"19.2.4"));be.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(w(188)):(e=Object.keys(e).join(","),Error(w(268,e)));return e=kL(t),e=e!==null?Ak(e):null,e=e===null?null:e.stateNode,e};var _I={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:Q,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Mn=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Mn.isDisabled&&Mn.supportsFiber))try{fs=Mn.inject(_I),ua=Mn}catch{}var Mn;Vi.createRoot=function(e,t){if(!Ik(e))throw Error(w(299));var a=!1,o="",r=ey,l=ty,n=ay;return t!=null&&(t.unstable_strictMode===!0&&(a=!0),t.identifierPrefix!==void 0&&(o=t.identifierPrefix),t.onUncaughtError!==void 0&&(r=t.onUncaughtError),t.onCaughtError!==void 0&&(l=t.onCaughtError),t.onRecoverableError!==void 0&&(n=t.onRecoverableError)),t=ob(e,1,!1,null,null,a,o,null,r,l,n,ib),e[ql]=t.current,Rm(e),new Om(t)};Vi.hydrateRoot=function(e,t,a){if(!Ik(e))throw Error(w(299));var o=!1,r="",l=ey,n=ty,s=ay,u=null;return a!=null&&(a.unstable_strictMode===!0&&(o=!0),a.identifierPrefix!==void 0&&(r=a.identifierPrefix),a.onUncaughtError!==void 0&&(l=a.onUncaughtError),a.onCaughtError!==void 0&&(n=a.onCaughtError),a.onRecoverableError!==void 0&&(s=a.onRecoverableError),a.formState!==void 0&&(u=a.formState)),t=ob(e,1,!0,t,a??null,o,r,u,l,n,s,ib),t.context=rb(null),a=t.current,o=ca(),o=Hf(o),r=Fo(o),r.callback=null,Go(a,r,o),a=o,t.current.lanes=a,ps(t,a),Ya(t),e[ql]=t.current,Rm(e),new Gi(t)};Vi.version="19.2.4"});var mb=Fa((P2,fb)=>{"use strict";function db(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(db)}catch(e){console.error(e)}}db(),fb.exports=cb()});var vb=Fa(Qi=>{"use strict";var HI=Symbol.for("react.transitional.element"),FI=Symbol.for("react.fragment");function kb(e,t,a){var o=null;if(a!==void 0&&(o=""+a),t.key!==void 0&&(o=""+t.key),"key"in t){a={};for(var r in t)r!=="key"&&(a[r]=t[r])}else a=t;return t=a.ref,{$$typeof:HI,type:e,key:o,ref:t!==void 0?t:null,props:a}}Qi.Fragment=FI;Qi.jsx=kb;Qi.jsxs=kb});var re=Fa((H2,yb)=>{"use strict";yb.exports=vb()});var et=E(J(),1),B0=E(mb(),1);var ji=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var Xi=E(J(),1),Ls=(0,Xi.createContext)(null);function tr(){let e=(0,Xi.useContext)(Ls);if(!e)throw new Error("\u672A\u53D6\u5F97\u706F\u5854\u76D8\u70B9\u8EAB\u4EFD");return e}var pb=E(J(),1),Cs=(0,pb.createContext)(null);var lt=E(J(),1);var gb=E(J(),1);function hb(e,t){if(typeof e=="function")return e(t);e!=null&&(e.current=t)}function Ur(...e){return t=>{let a=!1,o=e.map(r=>{let l=hb(r,t);return!a&&typeof l=="function"&&(a=!0),l});if(a)return()=>{for(let r=0;r<o.length;r++){let l=o[r];typeof l=="function"?l():hb(e[r],null)}}}}function Ua(...e){return gb.useCallback(Ur(...e),e)}var Wi=E(re(),1),GI=Symbol.for("react.lazy"),Yi=lt[" use ".trim().toString()];function VI(e){return typeof e=="object"&&e!==null&&"then"in e}function bb(e){return e!=null&&typeof e=="object"&&"$$typeof"in e&&e.$$typeof===GI&&"_payload"in e&&VI(e._payload)}function jI(e){let t=XI(e),a=lt.forwardRef((o,r)=>{let{children:l,...n}=o;bb(l)&&typeof Yi=="function"&&(l=Yi(l._payload));let s=lt.Children.toArray(l),u=s.find(WI);if(u){let i=u.props.children,c=s.map(d=>d===u?lt.Children.count(i)>1?lt.Children.only(null):lt.isValidElement(i)?i.props.children:null:d);return(0,Wi.jsx)(t,{...n,ref:r,children:lt.isValidElement(i)?lt.cloneElement(i,void 0,c):null})}return(0,Wi.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}var Ki=jI("Slot");function XI(e){let t=lt.forwardRef((a,o)=>{let{children:r,...l}=a;if(bb(r)&&typeof Yi=="function"&&(r=Yi(r._payload)),lt.isValidElement(r)){let n=KI(r),s=YI(l,r.props);return r.type!==lt.Fragment&&(s.ref=o?Ur(o,n):n),lt.cloneElement(r,s)}return lt.Children.count(r)>1?lt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var QI=Symbol("radix.slottable");function WI(e){return lt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===QI}function YI(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function KI(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}function xb(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=xb(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Sb(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=xb(e))&&(o&&(o+=" "),o+=t);return o}var Lb=e=>typeof e=="boolean"?`${e}`:e===0?"0":e,Cb=Sb,Zi=(e,t)=>a=>{var o;if(t?.variants==null)return Cb(e,a?.class,a?.className);let{variants:r,defaultVariants:l}=t,n=Object.keys(r).map(i=>{let c=a?.[i],d=l?.[i];if(c===null)return null;let p=Lb(c)||Lb(d);return r[i][p]}),s=a&&Object.entries(a).reduce((i,c)=>{let[d,p]=c;return p===void 0||(i[d]=p),i},{}),u=t==null||(o=t.compoundVariants)===null||o===void 0?void 0:o.reduce((i,c)=>{let{class:d,className:p,...g}=c;return Object.entries(g).every(S=>{let[v,x]=S;return Array.isArray(x)?x.includes({...l,...s}[v]):{...l,...s}[v]===x})?[...i,d,p]:i},[]);return Cb(e,n,u,a?.class,a?.className)};function Ib(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=Ib(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function wb(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=Ib(e))&&(o&&(o+=" "),o+=t);return o}var ZI=(e,t)=>{let a=new Array(e.length+t.length);for(let o=0;o<e.length;o++)a[o]=e[o];for(let o=0;o<t.length;o++)a[e.length+o]=t[o];return a},JI=(e,t)=>({classGroupId:e,validator:t}),Db=(e=new Map,t=null,a)=>({nextPart:e,validators:t,classGroupId:a});var Rb=[],$I="arbitrary..",ew=e=>{let t=aw(e),{conflictingClassGroups:a,conflictingClassGroupModifiers:o}=e;return{getClassGroupId:n=>{if(n.startsWith("[")&&n.endsWith("]"))return tw(n);let s=n.split("-"),u=s[0]===""&&s.length>1?1:0;return Mb(s,u,t)},getConflictingClassGroupIds:(n,s)=>{if(s){let u=o[n],i=a[n];return u?i?ZI(i,u):u:i||Rb}return a[n]||Rb}}},Mb=(e,t,a)=>{if(e.length-t===0)return a.classGroupId;let r=e[t],l=a.nextPart.get(r);if(l){let i=Mb(e,t+1,l);if(i)return i}let n=a.validators;if(n===null)return;let s=t===0?e.join("-"):e.slice(t).join("-"),u=n.length;for(let i=0;i<u;i++){let c=n[i];if(c.validator(s))return c.classGroupId}},tw=e=>e.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let t=e.slice(1,-1),a=t.indexOf(":"),o=t.slice(0,a);return o?$I+o:void 0})(),aw=e=>{let{theme:t,classGroups:a}=e;return ow(a,t)},ow=(e,t)=>{let a=Db();for(let o in e){let r=e[o];Um(r,a,o,t)}return a},Um=(e,t,a,o)=>{let r=e.length;for(let l=0;l<r;l++){let n=e[l];rw(n,t,a,o)}},rw=(e,t,a,o)=>{if(typeof e=="string"){lw(e,t,a);return}if(typeof e=="function"){nw(e,t,a,o);return}sw(e,t,a,o)},lw=(e,t,a)=>{let o=e===""?t:Ob(t,e);o.classGroupId=a},nw=(e,t,a,o)=>{if(uw(e)){Um(e(o),t,a,o);return}t.validators===null&&(t.validators=[]),t.validators.push(JI(a,e))},sw=(e,t,a,o)=>{let r=Object.entries(e),l=r.length;for(let n=0;n<l;n++){let[s,u]=r[n];Um(u,Ob(t,s),a,o)}},Ob=(e,t)=>{let a=e,o=t.split("-"),r=o.length;for(let l=0;l<r;l++){let n=o[l],s=a.nextPart.get(n);s||(s=Db(),a.nextPart.set(n,s)),a=s}return a},uw=e=>"isThemeGetter"in e&&e.isThemeGetter===!0,iw=e=>{if(e<1)return{get:()=>{},set:()=>{}};let t=0,a=Object.create(null),o=Object.create(null),r=(l,n)=>{a[l]=n,t++,t>e&&(t=0,o=a,a=Object.create(null))};return{get(l){let n=a[l];if(n!==void 0)return n;if((n=o[l])!==void 0)return r(l,n),n},set(l,n){l in a?a[l]=n:r(l,n)}}};var cw=[],Ab=(e,t,a,o,r)=>({modifiers:e,hasImportantModifier:t,baseClassName:a,maybePostfixModifierPosition:o,isExternal:r}),dw=e=>{let{prefix:t,experimentalParseClassName:a}=e,o=r=>{let l=[],n=0,s=0,u=0,i,c=r.length;for(let v=0;v<c;v++){let x=r[v];if(n===0&&s===0){if(x===":"){l.push(r.slice(u,v)),u=v+1;continue}if(x==="/"){i=v;continue}}x==="["?n++:x==="]"?n--:x==="("?s++:x===")"&&s--}let d=l.length===0?r:r.slice(u),p=d,g=!1;d.endsWith("!")?(p=d.slice(0,-1),g=!0):d.startsWith("!")&&(p=d.slice(1),g=!0);let S=i&&i>u?i-u:void 0;return Ab(l,g,p,S)};if(t){let r=t+":",l=o;o=n=>n.startsWith(r)?l(n.slice(r.length)):Ab(cw,!1,n,void 0,!0)}if(a){let r=o;o=l=>a({className:l,parseClassName:r})}return o},fw=e=>{let t=new Map;return e.orderSensitiveModifiers.forEach((a,o)=>{t.set(a,1e6+o)}),a=>{let o=[],r=[];for(let l=0;l<a.length;l++){let n=a[l],s=n[0]==="[",u=t.has(n);s||u?(r.length>0&&(r.sort(),o.push(...r),r=[]),o.push(n)):r.push(n)}return r.length>0&&(r.sort(),o.push(...r)),o}},mw=e=>({cache:iw(e.cacheSize),parseClassName:dw(e),sortModifiers:fw(e),...ew(e)}),pw=/\s+/,hw=(e,t)=>{let{parseClassName:a,getClassGroupId:o,getConflictingClassGroupIds:r,sortModifiers:l}=t,n=[],s=e.trim().split(pw),u="";for(let i=s.length-1;i>=0;i-=1){let c=s[i],{isExternal:d,modifiers:p,hasImportantModifier:g,baseClassName:S,maybePostfixModifierPosition:v}=a(c);if(d){u=c+(u.length>0?" "+u:u);continue}let x=!!v,f=o(x?S.substring(0,v):S);if(!f){if(!x){u=c+(u.length>0?" "+u:u);continue}if(f=o(S),!f){u=c+(u.length>0?" "+u:u);continue}x=!1}let m=p.length===0?"":p.length===1?p[0]:l(p).join(":"),h=g?m+"!":m,b=h+f;if(n.indexOf(b)>-1)continue;n.push(b);let y=r(f,x);for(let A=0;A<y.length;++A){let C=y[A];n.push(h+C)}u=c+(u.length>0?" "+u:u)}return u},gw=(...e)=>{let t=0,a,o,r="";for(;t<e.length;)(a=e[t++])&&(o=Bb(a))&&(r&&(r+=" "),r+=o);return r},Bb=e=>{if(typeof e=="string")return e;let t,a="";for(let o=0;o<e.length;o++)e[o]&&(t=Bb(e[o]))&&(a&&(a+=" "),a+=t);return a},kw=(e,...t)=>{let a,o,r,l,n=u=>{let i=t.reduce((c,d)=>d(c),e());return a=mw(i),o=a.cache.get,r=a.cache.set,l=s,s(u)},s=u=>{let i=o(u);if(i)return i;let c=hw(u,a);return r(u,c),c};return l=n,(...u)=>l(gw(...u))},vw=[],dt=e=>{let t=a=>a[e]||vw;return t.isThemeGetter=!0,t},Pb=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,Ub=/^\((?:(\w[\w-]*):)?(.+)\)$/i,yw=/^\d+\/\d+$/,bw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,xw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Sw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,Lw=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,Cw=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,jl=e=>yw.test(e),oe=e=>!!e&&!Number.isNaN(Number(e)),ar=e=>!!e&&Number.isInteger(Number(e)),Bm=e=>e.endsWith("%")&&oe(e.slice(0,-1)),xo=e=>bw.test(e),Iw=()=>!0,ww=e=>xw.test(e)&&!Sw.test(e),Nb=()=>!1,Rw=e=>Lw.test(e),Aw=e=>Cw.test(e),Tw=e=>!N(e)&&!q(e),Ew=e=>Xl(e,_b,Nb),N=e=>Pb.test(e),Nr=e=>Xl(e,Hb,ww),Pm=e=>Xl(e,Pw,oe),Tb=e=>Xl(e,qb,Nb),Dw=e=>Xl(e,zb,Aw),Ji=e=>Xl(e,Fb,Rw),q=e=>Ub.test(e),Is=e=>Ql(e,Hb),Mw=e=>Ql(e,Uw),Eb=e=>Ql(e,qb),Ow=e=>Ql(e,_b),Bw=e=>Ql(e,zb),$i=e=>Ql(e,Fb,!0),Xl=(e,t,a)=>{let o=Pb.exec(e);return o?o[1]?t(o[1]):a(o[2]):!1},Ql=(e,t,a=!1)=>{let o=Ub.exec(e);return o?o[1]?t(o[1]):a:!1},qb=e=>e==="position"||e==="percentage",zb=e=>e==="image"||e==="url",_b=e=>e==="length"||e==="size"||e==="bg-size",Hb=e=>e==="length",Pw=e=>e==="number",Uw=e=>e==="family-name",Fb=e=>e==="shadow";var Nw=()=>{let e=dt("color"),t=dt("font"),a=dt("text"),o=dt("font-weight"),r=dt("tracking"),l=dt("leading"),n=dt("breakpoint"),s=dt("container"),u=dt("spacing"),i=dt("radius"),c=dt("shadow"),d=dt("inset-shadow"),p=dt("text-shadow"),g=dt("drop-shadow"),S=dt("blur"),v=dt("perspective"),x=dt("aspect"),f=dt("ease"),m=dt("animate"),h=()=>["auto","avoid","all","avoid-page","page","left","right","column"],b=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],y=()=>[...b(),q,N],A=()=>["auto","hidden","clip","visible","scroll"],C=()=>["auto","contain","none"],I=()=>[q,N,u],O=()=>[jl,"full","auto",...I()],D=()=>[ar,"none","subgrid",q,N],P=()=>["auto",{span:["full",ar,q,N]},ar,q,N],le=()=>[ar,"auto",q,N],_=()=>["auto","min","max","fr",q,N],H=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],Y=()=>["start","end","center","stretch","center-safe","end-safe"],K=()=>["auto",...I()],He=()=>[jl,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...I()],z=()=>[e,q,N],Fe=()=>[...b(),Eb,Tb,{position:[q,N]}],Le=()=>["no-repeat",{repeat:["","x","y","space","round"]}],W=()=>["auto","cover","contain",Ow,Ew,{size:[q,N]}],ae=()=>[Bm,Is,Nr],pe=()=>["","none","full",i,q,N],xe=()=>["",oe,Is,Nr],te=()=>["solid","dashed","dotted","double"],F=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],j=()=>[oe,Bm,Eb,Tb],Me=()=>["","none",S,q,N],Tt=()=>["none",oe,q,N],Et=()=>["none",oe,q,N],xt=()=>[oe,q,N],Ce=()=>[jl,"full",...I()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[xo],breakpoint:[xo],color:[Iw],container:[xo],"drop-shadow":[xo],ease:["in","out","in-out"],font:[Tw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[xo],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[xo],shadow:[xo],spacing:["px",oe],text:[xo],"text-shadow":[xo],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",jl,N,q,x]}],container:["container"],columns:[{columns:[oe,N,q,s]}],"break-after":[{"break-after":h()}],"break-before":[{"break-before":h()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:y()}],overflow:[{overflow:A()}],"overflow-x":[{"overflow-x":A()}],"overflow-y":[{"overflow-y":A()}],overscroll:[{overscroll:C()}],"overscroll-x":[{"overscroll-x":C()}],"overscroll-y":[{"overscroll-y":C()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:O()}],"inset-x":[{"inset-x":O()}],"inset-y":[{"inset-y":O()}],start:[{start:O()}],end:[{end:O()}],top:[{top:O()}],right:[{right:O()}],bottom:[{bottom:O()}],left:[{left:O()}],visibility:["visible","invisible","collapse"],z:[{z:[ar,"auto",q,N]}],basis:[{basis:[jl,"full","auto",s,...I()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[oe,jl,"auto","initial","none",N]}],grow:[{grow:["",oe,q,N]}],shrink:[{shrink:["",oe,q,N]}],order:[{order:[ar,"first","last","none",q,N]}],"grid-cols":[{"grid-cols":D()}],"col-start-end":[{col:P()}],"col-start":[{"col-start":le()}],"col-end":[{"col-end":le()}],"grid-rows":[{"grid-rows":D()}],"row-start-end":[{row:P()}],"row-start":[{"row-start":le()}],"row-end":[{"row-end":le()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":_()}],"auto-rows":[{"auto-rows":_()}],gap:[{gap:I()}],"gap-x":[{"gap-x":I()}],"gap-y":[{"gap-y":I()}],"justify-content":[{justify:[...H(),"normal"]}],"justify-items":[{"justify-items":[...Y(),"normal"]}],"justify-self":[{"justify-self":["auto",...Y()]}],"align-content":[{content:["normal",...H()]}],"align-items":[{items:[...Y(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...Y(),{baseline:["","last"]}]}],"place-content":[{"place-content":H()}],"place-items":[{"place-items":[...Y(),"baseline"]}],"place-self":[{"place-self":["auto",...Y()]}],p:[{p:I()}],px:[{px:I()}],py:[{py:I()}],ps:[{ps:I()}],pe:[{pe:I()}],pt:[{pt:I()}],pr:[{pr:I()}],pb:[{pb:I()}],pl:[{pl:I()}],m:[{m:K()}],mx:[{mx:K()}],my:[{my:K()}],ms:[{ms:K()}],me:[{me:K()}],mt:[{mt:K()}],mr:[{mr:K()}],mb:[{mb:K()}],ml:[{ml:K()}],"space-x":[{"space-x":I()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":I()}],"space-y-reverse":["space-y-reverse"],size:[{size:He()}],w:[{w:[s,"screen",...He()]}],"min-w":[{"min-w":[s,"screen","none",...He()]}],"max-w":[{"max-w":[s,"screen","none","prose",{screen:[n]},...He()]}],h:[{h:["screen","lh",...He()]}],"min-h":[{"min-h":["screen","lh","none",...He()]}],"max-h":[{"max-h":["screen","lh",...He()]}],"font-size":[{text:["base",a,Is,Nr]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[o,q,Pm]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",Bm,N]}],"font-family":[{font:[Mw,N,t]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[r,q,N]}],"line-clamp":[{"line-clamp":[oe,"none",q,Pm]}],leading:[{leading:[l,...I()]}],"list-image":[{"list-image":["none",q,N]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",q,N]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:z()}],"text-color":[{text:z()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...te(),"wavy"]}],"text-decoration-thickness":[{decoration:[oe,"from-font","auto",q,Nr]}],"text-decoration-color":[{decoration:z()}],"underline-offset":[{"underline-offset":[oe,"auto",q,N]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:I()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",q,N]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",q,N]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:Fe()}],"bg-repeat":[{bg:Le()}],"bg-size":[{bg:W()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},ar,q,N],radial:["",q,N],conic:[ar,q,N]},Bw,Dw]}],"bg-color":[{bg:z()}],"gradient-from-pos":[{from:ae()}],"gradient-via-pos":[{via:ae()}],"gradient-to-pos":[{to:ae()}],"gradient-from":[{from:z()}],"gradient-via":[{via:z()}],"gradient-to":[{to:z()}],rounded:[{rounded:pe()}],"rounded-s":[{"rounded-s":pe()}],"rounded-e":[{"rounded-e":pe()}],"rounded-t":[{"rounded-t":pe()}],"rounded-r":[{"rounded-r":pe()}],"rounded-b":[{"rounded-b":pe()}],"rounded-l":[{"rounded-l":pe()}],"rounded-ss":[{"rounded-ss":pe()}],"rounded-se":[{"rounded-se":pe()}],"rounded-ee":[{"rounded-ee":pe()}],"rounded-es":[{"rounded-es":pe()}],"rounded-tl":[{"rounded-tl":pe()}],"rounded-tr":[{"rounded-tr":pe()}],"rounded-br":[{"rounded-br":pe()}],"rounded-bl":[{"rounded-bl":pe()}],"border-w":[{border:xe()}],"border-w-x":[{"border-x":xe()}],"border-w-y":[{"border-y":xe()}],"border-w-s":[{"border-s":xe()}],"border-w-e":[{"border-e":xe()}],"border-w-t":[{"border-t":xe()}],"border-w-r":[{"border-r":xe()}],"border-w-b":[{"border-b":xe()}],"border-w-l":[{"border-l":xe()}],"divide-x":[{"divide-x":xe()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":xe()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...te(),"hidden","none"]}],"divide-style":[{divide:[...te(),"hidden","none"]}],"border-color":[{border:z()}],"border-color-x":[{"border-x":z()}],"border-color-y":[{"border-y":z()}],"border-color-s":[{"border-s":z()}],"border-color-e":[{"border-e":z()}],"border-color-t":[{"border-t":z()}],"border-color-r":[{"border-r":z()}],"border-color-b":[{"border-b":z()}],"border-color-l":[{"border-l":z()}],"divide-color":[{divide:z()}],"outline-style":[{outline:[...te(),"none","hidden"]}],"outline-offset":[{"outline-offset":[oe,q,N]}],"outline-w":[{outline:["",oe,Is,Nr]}],"outline-color":[{outline:z()}],shadow:[{shadow:["","none",c,$i,Ji]}],"shadow-color":[{shadow:z()}],"inset-shadow":[{"inset-shadow":["none",d,$i,Ji]}],"inset-shadow-color":[{"inset-shadow":z()}],"ring-w":[{ring:xe()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:z()}],"ring-offset-w":[{"ring-offset":[oe,Nr]}],"ring-offset-color":[{"ring-offset":z()}],"inset-ring-w":[{"inset-ring":xe()}],"inset-ring-color":[{"inset-ring":z()}],"text-shadow":[{"text-shadow":["none",p,$i,Ji]}],"text-shadow-color":[{"text-shadow":z()}],opacity:[{opacity:[oe,q,N]}],"mix-blend":[{"mix-blend":[...F(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":F()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[oe]}],"mask-image-linear-from-pos":[{"mask-linear-from":j()}],"mask-image-linear-to-pos":[{"mask-linear-to":j()}],"mask-image-linear-from-color":[{"mask-linear-from":z()}],"mask-image-linear-to-color":[{"mask-linear-to":z()}],"mask-image-t-from-pos":[{"mask-t-from":j()}],"mask-image-t-to-pos":[{"mask-t-to":j()}],"mask-image-t-from-color":[{"mask-t-from":z()}],"mask-image-t-to-color":[{"mask-t-to":z()}],"mask-image-r-from-pos":[{"mask-r-from":j()}],"mask-image-r-to-pos":[{"mask-r-to":j()}],"mask-image-r-from-color":[{"mask-r-from":z()}],"mask-image-r-to-color":[{"mask-r-to":z()}],"mask-image-b-from-pos":[{"mask-b-from":j()}],"mask-image-b-to-pos":[{"mask-b-to":j()}],"mask-image-b-from-color":[{"mask-b-from":z()}],"mask-image-b-to-color":[{"mask-b-to":z()}],"mask-image-l-from-pos":[{"mask-l-from":j()}],"mask-image-l-to-pos":[{"mask-l-to":j()}],"mask-image-l-from-color":[{"mask-l-from":z()}],"mask-image-l-to-color":[{"mask-l-to":z()}],"mask-image-x-from-pos":[{"mask-x-from":j()}],"mask-image-x-to-pos":[{"mask-x-to":j()}],"mask-image-x-from-color":[{"mask-x-from":z()}],"mask-image-x-to-color":[{"mask-x-to":z()}],"mask-image-y-from-pos":[{"mask-y-from":j()}],"mask-image-y-to-pos":[{"mask-y-to":j()}],"mask-image-y-from-color":[{"mask-y-from":z()}],"mask-image-y-to-color":[{"mask-y-to":z()}],"mask-image-radial":[{"mask-radial":[q,N]}],"mask-image-radial-from-pos":[{"mask-radial-from":j()}],"mask-image-radial-to-pos":[{"mask-radial-to":j()}],"mask-image-radial-from-color":[{"mask-radial-from":z()}],"mask-image-radial-to-color":[{"mask-radial-to":z()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":b()}],"mask-image-conic-pos":[{"mask-conic":[oe]}],"mask-image-conic-from-pos":[{"mask-conic-from":j()}],"mask-image-conic-to-pos":[{"mask-conic-to":j()}],"mask-image-conic-from-color":[{"mask-conic-from":z()}],"mask-image-conic-to-color":[{"mask-conic-to":z()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:Fe()}],"mask-repeat":[{mask:Le()}],"mask-size":[{mask:W()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",q,N]}],filter:[{filter:["","none",q,N]}],blur:[{blur:Me()}],brightness:[{brightness:[oe,q,N]}],contrast:[{contrast:[oe,q,N]}],"drop-shadow":[{"drop-shadow":["","none",g,$i,Ji]}],"drop-shadow-color":[{"drop-shadow":z()}],grayscale:[{grayscale:["",oe,q,N]}],"hue-rotate":[{"hue-rotate":[oe,q,N]}],invert:[{invert:["",oe,q,N]}],saturate:[{saturate:[oe,q,N]}],sepia:[{sepia:["",oe,q,N]}],"backdrop-filter":[{"backdrop-filter":["","none",q,N]}],"backdrop-blur":[{"backdrop-blur":Me()}],"backdrop-brightness":[{"backdrop-brightness":[oe,q,N]}],"backdrop-contrast":[{"backdrop-contrast":[oe,q,N]}],"backdrop-grayscale":[{"backdrop-grayscale":["",oe,q,N]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[oe,q,N]}],"backdrop-invert":[{"backdrop-invert":["",oe,q,N]}],"backdrop-opacity":[{"backdrop-opacity":[oe,q,N]}],"backdrop-saturate":[{"backdrop-saturate":[oe,q,N]}],"backdrop-sepia":[{"backdrop-sepia":["",oe,q,N]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":I()}],"border-spacing-x":[{"border-spacing-x":I()}],"border-spacing-y":[{"border-spacing-y":I()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",q,N]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[oe,"initial",q,N]}],ease:[{ease:["linear","initial",f,q,N]}],delay:[{delay:[oe,q,N]}],animate:[{animate:["none",m,q,N]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[v,q,N]}],"perspective-origin":[{"perspective-origin":y()}],rotate:[{rotate:Tt()}],"rotate-x":[{"rotate-x":Tt()}],"rotate-y":[{"rotate-y":Tt()}],"rotate-z":[{"rotate-z":Tt()}],scale:[{scale:Et()}],"scale-x":[{"scale-x":Et()}],"scale-y":[{"scale-y":Et()}],"scale-z":[{"scale-z":Et()}],"scale-3d":["scale-3d"],skew:[{skew:xt()}],"skew-x":[{"skew-x":xt()}],"skew-y":[{"skew-y":xt()}],transform:[{transform:[q,N,"","none","gpu","cpu"]}],"transform-origin":[{origin:y()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Ce()}],"translate-x":[{"translate-x":Ce()}],"translate-y":[{"translate-y":Ce()}],"translate-z":[{"translate-z":Ce()}],"translate-none":["translate-none"],accent:[{accent:z()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:z()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",q,N]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":I()}],"scroll-mx":[{"scroll-mx":I()}],"scroll-my":[{"scroll-my":I()}],"scroll-ms":[{"scroll-ms":I()}],"scroll-me":[{"scroll-me":I()}],"scroll-mt":[{"scroll-mt":I()}],"scroll-mr":[{"scroll-mr":I()}],"scroll-mb":[{"scroll-mb":I()}],"scroll-ml":[{"scroll-ml":I()}],"scroll-p":[{"scroll-p":I()}],"scroll-px":[{"scroll-px":I()}],"scroll-py":[{"scroll-py":I()}],"scroll-ps":[{"scroll-ps":I()}],"scroll-pe":[{"scroll-pe":I()}],"scroll-pt":[{"scroll-pt":I()}],"scroll-pr":[{"scroll-pr":I()}],"scroll-pb":[{"scroll-pb":I()}],"scroll-pl":[{"scroll-pl":I()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",q,N]}],fill:[{fill:["none",...z()]}],"stroke-w":[{stroke:[oe,Is,Nr,Pm]}],stroke:[{stroke:["none",...z()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}};var Gb=kw(Nw);function nt(...e){return Gb(wb(e))}var Vb=E(re(),1),qw=Zi("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function $({className:e,variant:t,size:a,asChild:o=!1,...r}){return(0,Vb.jsx)(o?Ki:"button",{"data-slot":"button",className:nt(qw({variant:t,size:a,className:e})),...r})}var jb=E(re(),1);function Na({className:e,type:t,...a}){return(0,jb.jsx)("input",{type:t,"data-slot":"input",className:nt("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",e),...a})}function ws(e,t){return function(){return e.apply(t,arguments)}}var{toString:zw}=Object.prototype,{getPrototypeOf:Wl}=Object,{iterator:As,toStringTag:Wb}=Symbol,tc=(({hasOwnProperty:e})=>(t,a)=>e.call(t,a))(Object.prototype),Rs=(e,t)=>{let a=e,o=[];for(;a!=null&&a!==Object.prototype;){if(o.indexOf(a)!==-1)return!1;if(o.push(a),tc(a,t))return!0;a=Wl(a)}return!1},_w=(e,t)=>e!=null&&Rs(e,t)?e[t]:void 0,qm=(e=>t=>{let a=zw.call(t);return e[a]||(e[a]=a.slice(8,-1).toLowerCase())})(Object.create(null)),wa=e=>(e=e.toLowerCase(),t=>qm(t)===e),ac=e=>t=>typeof t===e,{isArray:zr}=Array,_r=ac("undefined");function Yl(e){return e!==null&&!_r(e)&&e.constructor!==null&&!_r(e.constructor)&&$t(e.constructor.isBuffer)&&e.constructor.isBuffer(e)}var Yb=wa("ArrayBuffer");function Hw(e){let t;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?t=ArrayBuffer.isView(e):t=e&&e.buffer&&Yb(e.buffer),t}var Fw=ac("string"),$t=ac("function"),Kb=ac("number"),Kl=e=>e!==null&&typeof e=="object",Gw=e=>e===!0||e===!1,ec=e=>{if(!Kl(e))return!1;let t=Wl(e);return(t===null||t===Object.prototype||Wl(t)===null)&&!Rs(e,Wb)&&!Rs(e,As)},Vw=e=>{if(!Kl(e)||Yl(e))return!1;try{return Object.keys(e).length===0&&Object.getPrototypeOf(e)===Object.prototype}catch{return!1}},jw=wa("Date"),Xw=wa("File"),Qw=e=>!!(e&&typeof e.uri<"u"),Ww=e=>e&&typeof e.getParts<"u",Yw=wa("Blob"),Kw=wa("FileList"),Zw=wa("Set"),Jw=e=>Kl(e)&&$t(e.pipe);function $w(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var Xb=$w(),Qb=typeof Xb.FormData<"u"?Xb.FormData:void 0,e1=e=>{if(!e)return!1;if(Qb&&e instanceof Qb)return!0;let t=Wl(e);if(!t||t===Object.prototype||!$t(e.append))return!1;let a=qm(e);return a==="formdata"||a==="object"&&$t(e.toString)&&e.toString()==="[object FormData]"},t1=wa("URLSearchParams"),[a1,o1,r1,l1]=["ReadableStream","Request","Response","Headers"].map(wa),n1=e=>e.trim?e.trim():e.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Ts(e,t,{allOwnKeys:a=!1}={}){if(e===null||typeof e>"u")return;let o,r;if(typeof e!="object"&&(e=[e]),zr(e))for(o=0,r=e.length;o<r;o++)t.call(null,e[o],o,e);else{if(Yl(e))return;let l=a?Object.getOwnPropertyNames(e):Object.keys(e),n=l.length,s;for(o=0;o<n;o++)s=l[o],t.call(null,e[s],s,e)}}function Zb(e,t){if(Yl(e))return null;t=t.toLowerCase();let a=Object.keys(e),o=a.length,r;for(;o-- >0;)if(r=a[o],t===r.toLowerCase())return r;return null}var qr=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,Jb=e=>!_r(e)&&e!==qr;function Nm(...e){let{caseless:t,skipUndefined:a}=Jb(this)&&this||{},o={},r=(l,n)=>{if(n==="__proto__"||n==="constructor"||n==="prototype")return;let s=t&&typeof n=="string"&&Zb(o,n)||n,u=tc(o,s)?o[s]:void 0;ec(u)&&ec(l)?o[s]=Nm(u,l):ec(l)?o[s]=Nm({},l):zr(l)?o[s]=l.slice():(!a||!_r(l))&&(o[s]=l)};for(let l=0,n=e.length;l<n;l++){let s=e[l];if(!s||Yl(s)||(Ts(s,r),typeof s!="object"||zr(s)))continue;let u=Object.getOwnPropertySymbols(s);for(let i=0;i<u.length;i++){let c=u[i];v1.call(s,c)&&r(s[c],c)}}return o}var s1=(e,t,a,{allOwnKeys:o}={})=>(Ts(t,(r,l)=>{a&&$t(r)?Object.defineProperty(e,l,{__proto__:null,value:ws(r,a),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(e,l,{__proto__:null,value:r,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:o}),e),u1=e=>(e.charCodeAt(0)===65279&&(e=e.slice(1)),e),i1=(e,t,a,o)=>{e.prototype=Object.create(t.prototype,o),Object.defineProperty(e.prototype,"constructor",{__proto__:null,value:e,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(e,"super",{__proto__:null,value:t.prototype}),a&&Object.assign(e.prototype,a)},c1=(e,t,a,o)=>{let r,l,n,s={};if(t=t||{},e==null)return t;do{for(r=Object.getOwnPropertyNames(e),l=r.length;l-- >0;)n=r[l],(!o||o(n,e,t))&&!s[n]&&(t[n]=e[n],s[n]=!0);e=a!==!1&&Wl(e)}while(e&&(!a||a(e,t))&&e!==Object.prototype);return t},d1=(e,t,a)=>{e=String(e),(a===void 0||a>e.length)&&(a=e.length),a-=t.length;let o=e.indexOf(t,a);return o!==-1&&o===a},f1=e=>{if(!e)return null;if(zr(e))return e;let t=e.length;if(!Kb(t))return null;let a=new Array(t);for(;t-- >0;)a[t]=e[t];return a},m1=(e=>t=>e&&t instanceof e)(typeof Uint8Array<"u"&&Wl(Uint8Array)),p1=(e,t)=>{let o=(e&&e[As]).call(e),r;for(;(r=o.next())&&!r.done;){let l=r.value;t.call(e,l[0],l[1])}},h1=(e,t)=>{let a,o=[];for(;(a=e.exec(t))!==null;)o.push(a);return o},g1=wa("HTMLFormElement"),k1=e=>e.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(a,o,r){return o.toUpperCase()+r}),{propertyIsEnumerable:v1}=Object.prototype,y1=wa("RegExp"),$b=(e,t)=>{let a=Object.getOwnPropertyDescriptors(e),o={};Ts(a,(r,l)=>{let n;(n=t(r,l,e))!==!1&&(o[l]=n||r)}),Object.defineProperties(e,o)},b1=e=>{$b(e,(t,a)=>{if($t(e)&&["arguments","caller","callee"].includes(a))return!1;let o=e[a];if($t(o)){if(t.enumerable=!1,"writable"in t){t.writable=!1;return}t.set||(t.set=()=>{throw Error("Can not rewrite read-only method '"+a+"'")})}})},x1=(e,t)=>{let a={},o=r=>{r.forEach(l=>{a[l]=!0})};return zr(e)?o(e):o(String(e).split(t)),a},S1=()=>{},L1=(e,t)=>e!=null&&Number.isFinite(e=+e)?e:t;function C1(e){return!!(e&&$t(e.append)&&e[Wb]==="FormData"&&e[As])}var I1=e=>{let t=new WeakSet,a=o=>{if(Kl(o)){if(t.has(o))return;if(Yl(o))return o;if(!("toJSON"in o)){t.add(o);let r;if(Zw(o)){r=[];for(let l of o){let n=a(l);!_r(n)&&r.push(n)}}else r=zr(o)?[]:{},Ts(o,(l,n)=>{let s=a(l);!_r(s)&&(r[n]=s)});return t.delete(o),r}}return o};return a(e)},w1=wa("AsyncFunction"),R1=e=>e&&(Kl(e)||$t(e))&&$t(e.then)&&$t(e.catch),ex=((e,t)=>e?setImmediate:t?((a,o)=>(qr.addEventListener("message",({source:r,data:l})=>{r===qr&&l===a&&o.length&&o.shift()()},!1),r=>{o.push(r),qr.postMessage(a,"*")}))(`axios@${Math.random()}`,[]):a=>setTimeout(a))(typeof setImmediate=="function",$t(qr.postMessage)),A1=typeof queueMicrotask<"u"?queueMicrotask.bind(qr):typeof process<"u"&&process.nextTick||ex,tx=e=>e!=null&&$t(e[As]),T1=e=>e!=null&&Rs(e,As)&&tx(e),k={isArray:zr,isArrayBuffer:Yb,isBuffer:Yl,isFormData:e1,isArrayBufferView:Hw,isString:Fw,isNumber:Kb,isBoolean:Gw,isObject:Kl,isPlainObject:ec,isEmptyObject:Vw,isReadableStream:a1,isRequest:o1,isResponse:r1,isHeaders:l1,isUndefined:_r,isDate:jw,isFile:Xw,isReactNativeBlob:Qw,isReactNative:Ww,isBlob:Yw,isRegExp:y1,isFunction:$t,isStream:Jw,isURLSearchParams:t1,isTypedArray:m1,isFileList:Kw,forEach:Ts,merge:Nm,extend:s1,trim:n1,stripBOM:u1,inherits:i1,toFlatObject:c1,kindOf:qm,kindOfTest:wa,endsWith:d1,toArray:f1,forEachEntry:p1,matchAll:h1,isHTMLForm:g1,hasOwnProperty:tc,hasOwnProp:tc,hasOwnInPrototypeChain:Rs,getSafeProp:_w,reduceDescriptors:$b,freezeMethods:b1,toObjectSet:x1,toCamelCase:k1,noop:S1,toFiniteNumber:L1,findKey:Zb,global:qr,isContextDefined:Jb,isSpecCompliantForm:C1,toJSONObject:I1,isAsyncFn:w1,isThenable:R1,setImmediate:ex,asap:A1,isIterable:tx,isSafeIterable:T1};var E1=k.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),ax=e=>{let t={},a,o,r;return e&&e.split(`
`).forEach(function(n){r=n.indexOf(":"),a=n.substring(0,r).trim().toLowerCase(),o=n.substring(r+1).trim();let s=k.hasOwnProp(t,a);!a||s&&k.hasOwnProp(E1,a)||(a==="set-cookie"?s?t[a].push(o):t[a]=[o]:t[a]=s?t[a]+", "+o:o)}),t};function D1(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}var M1=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),O1=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function zm(e,t){return k.isArray(e)?e.map(a=>zm(a,t)):D1(String(e).replace(t,""))}var ox=e=>zm(e,M1),B1=e=>zm(e,O1);function oc(e){let t=Object.create(null);return k.forEach(e.toJSON(),(a,o)=>{t[o]=B1(a)}),t}var rx=Symbol("internals");function Es(e){return e&&String(e).trim().toLowerCase()}function rc(e){return e===!1||e==null?e:k.isArray(e)?e.map(rc):ox(String(e))}function P1(e){let t=Object.create(null),a=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,o;for(;o=a.exec(e);)t[o[1]]=o[2];return t}var U1=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function _m(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}function N1(e){let t=e.length-1;if(t<1||e.charCodeAt(0)!==34||e.charCodeAt(t)!==34)return e;let a="";for(let o=1;o<t;o++){let r=e.charCodeAt(o);if(r===34||r===92&&(o+=1,o>=t))return e;a+=e[o]}return a}function q1(e){let t=Object.create(null),a=String(e),o=0,r=!1,l=!1;function n(s){let u=_m(a.slice(o,s)),i=u.indexOf("=");if(i<1)return;let c=_m(u.slice(0,i));if(!U1.test(c))return;let d=c.toLowerCase();if(d==="__proto__"||d==="constructor"||d==="prototype")return;let p=_m(u.slice(i+1));t[d]=N1(p)}for(let s=0;s<a.length;s++){let u=a.charCodeAt(s);r?l?l=!1:u===92?l=!0:u===34&&(r=!1):u===34?r=!0:(u===44||u===59)&&(n(s),o=s+1)}return n(a.length),t}var z1=e=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(e.trim());function Hm(e,t,a,o,r){if(k.isFunction(o))return o.call(this,t,a);if(r&&(t=a),!!k.isString(t)){if(k.isString(o))return t.indexOf(o)!==-1;if(k.isRegExp(o))return o.test(t)}}function _1(e){return e.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(t,a,o)=>a.toUpperCase()+o)}function H1(e,t){let a=k.toCamelCase(" "+t);["get","set","has"].forEach(o=>{Object.defineProperty(e,o+a,{__proto__:null,value:function(r,l,n){return this[o].call(this,t,r,l,n)},configurable:!0})})}var Zl=class{constructor(t){t&&this.set(t)}set(t,a,o){let r=this;function l(s,u,i){let c=Es(u);if(!c)return;let d=k.findKey(r,c);(!d||r[d]===void 0||i===!0||i===void 0&&r[d]!==!1)&&(r[d||u]=rc(s))}let n=(s,u)=>k.forEach(s,(i,c)=>l(i,c,u));if(k.isPlainObject(t)||t instanceof this.constructor)n(t,a);else if(k.isString(t)&&(t=t.trim())&&!z1(t))n(ax(t),a);else if(k.isObject(t)&&k.isSafeIterable(t)){let s=Object.create(null),u,i;for(let c of t){if(!k.isArray(c))throw new TypeError("Object iterator must return a key-value pair");i=c[0],k.hasOwnProp(s,i)?(u=s[i],s[i]=k.isArray(u)?[...u,c[1]]:[u,c[1]]):s[i]=c[1]}n(s,a)}else t!=null&&l(a,t,o);return this}get(t,a){if(t=Es(t),t){let o=k.findKey(this,t);if(o){let r=this[o];if(!a)return r;if(a===!0)return P1(r);if(k.isFunction(a))return a.call(this,r,o);if(k.isRegExp(a))return a.exec(r);throw new TypeError("parser must be boolean|regexp|function")}}}has(t,a){if(t=Es(t),t){let o=k.findKey(this,t);return!!(o&&this[o]!==void 0&&(!a||Hm(this,this[o],o,a)))}return!1}delete(t,a){let o=this,r=!1;function l(n){if(n=Es(n),n){let s=k.findKey(o,n);s&&(!a||Hm(o,o[s],s,a))&&(delete o[s],r=!0)}}return k.isArray(t)?t.forEach(l):l(t),r}clear(t){let a=Object.keys(this),o=a.length,r=!1;for(;o--;){let l=a[o];(!t||Hm(this,this[l],l,t,!0))&&(delete this[l],r=!0)}return r}normalize(t){let a=this,o={};return k.forEach(this,(r,l)=>{let n=k.findKey(o,l);if(n){a[n]=rc(r),delete a[l];return}let s=t?_1(l):String(l).trim();s!==l&&delete a[l],a[s]=rc(r),o[s]=!0}),this}concat(...t){return this.constructor.concat(this,...t)}toJSON(t){let a=Object.create(null);return k.forEach(this,(o,r)=>{o!=null&&o!==!1&&(a[r]=t&&k.isArray(o)?o.join(", "):o)}),a}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([t,a])=>t+": "+a).join(`
`)}getSetCookie(){let t=this.get("set-cookie");return k.isArray(t)?t:t==null||t===!1?[]:[t]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(t){return t instanceof this?t:new this(t)}static parseParameters(t){return q1(t)}static concat(t,...a){let o=new this(t);return a.forEach(r=>o.set(r)),o}static accessor(t){let o=(this[rx]=this[rx]={accessors:{}}).accessors,r=this.prototype;function l(n){let s=Es(n);o[s]||(H1(r,n),o[s]=!0)}return k.isArray(t)?t.forEach(l):l(t),this}};Zl.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);k.reduceDescriptors(Zl.prototype,({value:e},t)=>{let a=t[0].toUpperCase()+t.slice(1);return{get:()=>e,set(o){this[a]=o}}});k.freezeMethods(Zl);var Ke=Zl;var Ds="[REDACTED ****]";function F1(e){if(k.hasOwnProp(e,"toJSON"))return!0;let t=Object.getPrototypeOf(e);for(;t&&t!==Object.prototype;){if(k.hasOwnProp(t,"toJSON"))return!0;t=Object.getPrototypeOf(t)}return!1}function G1(e,t){let a=new Set(t.map(l=>String(l).toLowerCase())),o=[],r=l=>{if(l===null||typeof l!="object"||k.isBuffer(l))return l;if(o.indexOf(l)!==-1)return;l instanceof Ke&&(l=l.toJSON()),o.push(l);let n;if(k.isArray(l))n=[],l.forEach((s,u)=>{let i=r(s);k.isUndefined(i)||(n[u]=i)});else{if(!k.isPlainObject(l)&&F1(l))return o.pop(),l;n=Object.create(null);for(let[s,u]of Object.entries(l)){let i=a.has(s.toLowerCase())?Ds:r(u);k.isUndefined(i)||(n[s]=i)}}return o.pop(),n};return r(e)}function lx(e){try{return String(e)}catch{return""}}function V1(e){return e.errors.map(a=>{try{return a&&a.message?lx(a.message):lx(a)}catch{return""}}).filter(Boolean).join("; ")||e.name||"AggregateError"}var At=class e extends Error{static from(t,a,o,r,l,n){let s=t.message;!s&&k.isArray(t.errors)&&t.errors.length&&(s=V1(t));let u=new e(s,a||t.code,o,r,l);return Object.defineProperty(u,"cause",{__proto__:null,value:t,writable:!0,enumerable:!1,configurable:!0}),u.name=t.name,t.status!=null&&u.status==null&&(u.status=t.status),n&&Object.assign(u,n),u}constructor(t,a,o,r,l){super(t),Object.defineProperty(this,"message",{__proto__:null,value:t,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,a&&(this.code=a),o&&(this.config=o),r&&(this.request=r),l&&(this.response=l,this.status=l.status)}toJSON(){let t=this.config,a=t&&k.hasOwnProp(t,"redact")?t.redact:void 0,o=k.isArray(a)&&a.length>0?G1(t,a):k.toJSONObject(t);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:o,code:this.code,status:this.status}}};At.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";At.ERR_BAD_OPTION="ERR_BAD_OPTION";At.ECONNABORTED="ECONNABORTED";At.ETIMEDOUT="ETIMEDOUT";At.ECONNREFUSED="ECONNREFUSED";At.ERR_NETWORK="ERR_NETWORK";At.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";At.ERR_DEPRECATED="ERR_DEPRECATED";At.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";At.ERR_BAD_REQUEST="ERR_BAD_REQUEST";At.ERR_CANCELED="ERR_CANCELED";At.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";At.ERR_INVALID_URL="ERR_INVALID_URL";At.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var M=At;var or=null;var Vm=100;function Gm(e){return k.isPlainObject(e)||k.isArray(e)}function nx(e){return k.endsWith(e,"[]")?e.slice(0,-2):e}function Fm(e,t,a){return e?e.concat(t).map(function(r,l){return r=nx(r),!a&&l?"["+r+"]":r}).join(a?".":""):t}function j1(e){return k.isArray(e)&&!e.some(Gm)}var X1=k.toFlatObject(k,{},null,function(t){return/^is[A-Z]/.test(t)});function Q1(e,t,a){if(!k.isObject(e))throw new TypeError("target must be an object");t=t||new(or||FormData),a=k.toFlatObject(a,{metaTokens:!0,dots:!1,indexes:!1},!1,function(m,h){return!k.isUndefined(h[m])});let o=a.metaTokens,r=a.visitor||S,l=a.dots,n=a.indexes,s=a.Blob||typeof Blob<"u"&&Blob,u=a.maxDepth===void 0?Vm:a.maxDepth,i=s&&k.isSpecCompliantForm(t),c=[];if(!k.isFunction(r))throw new TypeError("visitor must be a function");function d(f){if(f===null)return"";if(k.isDate(f))return f.toISOString();if(k.isBoolean(f))return f.toString();if(!i&&k.isBlob(f))throw new M("Blob is not supported. Use a Buffer instead.");if(k.isArrayBuffer(f)||k.isTypedArray(f)){if(i&&typeof s=="function")return new s([f]);if(or&&or.isBufferAvailable())return or.from(f);throw new M("Blob is not supported. Use a Buffer instead.",M.ERR_NOT_SUPPORT)}return f}function p(f){if(f>u)throw new M("Object is too deeply nested ("+f+" levels). Max depth: "+u,M.ERR_FORM_DATA_DEPTH_EXCEEDED)}function g(f,m){if(u===1/0)return JSON.stringify(f);let h=[];return JSON.stringify(f,function(y,A){if(!k.isObject(A))return A;for(;h.length&&h[h.length-1]!==this;)h.pop();return h.push(A),p(m+h.length-1),A})}function S(f,m,h){let b=f;if(k.isReactNative(t)&&k.isReactNativeBlob(f))return t.append(Fm(h,m,l),d(f)),!1;if(f&&!h&&typeof f=="object"){if(k.endsWith(m,"{}"))m=o?m:m.slice(0,-2),f=g(f,1);else if(k.isArray(f)&&j1(f)||(k.isFileList(f)||k.endsWith(m,"[]"))&&(b=k.toArray(f)))return m=nx(m),b.forEach(function(A,C){!(k.isUndefined(A)||A===null)&&t.append(n===!0?Fm([m],C,l):n===null?m:m+"[]",d(A))}),!1}return Gm(f)?!0:(t.append(Fm(h,m,l),d(f)),!1)}let v=Object.assign(X1,{defaultVisitor:S,convertValue:d,isVisitable:Gm});function x(f,m,h=0){if(!k.isUndefined(f)){if(p(h),c.indexOf(f)!==-1)throw new Error("Circular reference detected in "+m.join("."));c.push(f),k.forEach(f,function(y,A){(!(k.isUndefined(y)||y===null)&&r.call(t,y,k.isString(A)?A.trim():A,m,v))===!0&&x(y,m?m.concat(A):[A],h+1)}),c.pop()}}if(!k.isObject(e))throw new TypeError("data must be an object");return x(e),t}var rr=Q1;function sx(e){let t={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(e).replace(/[!'()~]|%20/g,function(o){return t[o]})}function ux(e,t){this._pairs=[],e&&rr(e,this,t)}var ix=ux.prototype;ix.append=function(t,a){this._pairs.push([t,a])};ix.toString=function(t){let a=t?o=>t.call(this,o,sx):sx;return this._pairs.map(function(r){return a(r[0])+"="+a(r[1])},"").join("&")};var lc=ux;function W1(e){return encodeURIComponent(e).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function Ms(e,t,a){if(!t)return e;e=e||"";let o=k.isFunction(a)?{serialize:a}:a,r=k.getSafeProp(o,"encode")||W1,l=k.getSafeProp(o,"serialize"),n;if(l?n=l(t,o):n=k.isURLSearchParams(t)?t.toString():new lc(t,o).toString(r),n){let s=e.indexOf("#");s!==-1&&(e=e.slice(0,s)),e+=(e.indexOf("?")===-1?"?":"&")+n}return e}var jm=class{constructor(){this.handlers=[]}use(t,a,o){return this.handlers.push({fulfilled:t,rejected:a,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(t){this.handlers[t]&&(this.handlers[t]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(t){k.forEach(this.handlers,function(o){o!==null&&t(o)})}},Xm=jm;var Jl={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0};var cx=typeof URLSearchParams<"u"?URLSearchParams:lc;var dx=typeof FormData<"u"?FormData:null;var fx=typeof Blob<"u"?Blob:null;var mx={isBrowser:!0,classes:{URLSearchParams:cx,FormData:dx,Blob:fx},protocols:["http","https","file","blob","url","data"]};var Ym={};Y0(Ym,{hasBrowserEnv:()=>Wm,hasStandardBrowserEnv:()=>Y1,hasStandardBrowserWebWorkerEnv:()=>K1,navigator:()=>Qm,origin:()=>Z1});var Wm=typeof window<"u"&&typeof document<"u",Qm=typeof navigator=="object"&&navigator||void 0,Y1=Wm&&(!Qm||["ReactNative","NativeScript","NS"].indexOf(Qm.product)<0),K1=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",Z1=Wm&&window.location.href||"http://localhost";var je={...Ym,...mx};function Km(e,t){return rr(e,new je.classes.URLSearchParams,{visitor:function(a,o,r,l){return je.isNode&&k.isBuffer(a)?(this.append(o,a.toString("base64")),!1):l.defaultVisitor.apply(this,arguments)},...t})}var px=Vm;function hx(e){if(e>px)throw new M("FormData field is too deeply nested ("+e+" levels). Max depth: "+px,M.ERR_FORM_DATA_DEPTH_EXCEEDED)}function J1(e){let t=[],a=/[^.[\]]+|\[([^.[\]]*)]/g,o;for(;(o=a.exec(e))!==null;)hx(t.length),t.push(o[0]==="[]"?"":o[1]||o[0]);return t}function $1(e){let t={},a=Object.keys(e),o,r=a.length,l;for(o=0;o<r;o++)l=a[o],t[l]=e[l];return t}function eR(e){function t(a,o,r,l){hx(l);let n=a[l++];if(n==="__proto__")return!0;let s=Number.isFinite(+n),u=l>=a.length;return n=!n&&k.isArray(r)?r.length:n,u?(k.hasOwnProp(r,n)?r[n]=k.isArray(r[n])?r[n].concat(o):[r[n],o]:r[n]=o,!s):((!k.hasOwnProp(r,n)||!k.isObject(r[n]))&&(r[n]=[]),t(a,o,r[n],l)&&k.isArray(r[n])&&(r[n]=$1(r[n])),!s)}if(k.isFormData(e)&&k.isFunction(e.entries)){let a={};return k.forEachEntry(e,(o,r)=>{t(J1(o),r,a,0)}),a}return null}var nc=eR;var $l=(e,t)=>e!=null&&k.hasOwnProp(e,t)?e[t]:void 0;function tR(e,t,a){if(k.isString(e))try{return(t||JSON.parse)(e),k.trim(e)}catch(o){if(o.name!=="SyntaxError")throw o}return(a||JSON.stringify)(e)}var Zm={transitional:Jl,adapter:["xhr","http","fetch"],transformRequest:[function(t,a){let o=a.getContentType()||"",r=o.indexOf("application/json")>-1,l=k.isObject(t);if(l&&k.isHTMLForm(t)&&(t=new FormData(t)),k.isFormData(t))return r?JSON.stringify(nc(t)):t;if(k.isArrayBuffer(t)||k.isBuffer(t)||k.isStream(t)||k.isFile(t)||k.isBlob(t)||k.isReadableStream(t))return t;if(k.isArrayBufferView(t))return t.buffer;if(k.isURLSearchParams(t))return a.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),t.toString();let s;if(l){let u=$l(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return Km(t,u).toString();if((s=k.isFileList(t))||o.indexOf("multipart/form-data")>-1){let i=$l(this,"env"),c=i&&i.FormData;return rr(s?{"files[]":t}:t,c&&new c,u)}}return l||r?(a.setContentType("application/json",!1),tR(t)):t}],transformResponse:[function(t){let a=$l(this,"transitional")||Zm.transitional,o=a&&a.forcedJSONParsing,r=$l(this,"responseType"),l=r==="json";if(k.isResponse(t)||k.isReadableStream(t))return t;if(t&&k.isString(t)&&(o&&!r||l)){let s=!(a&&a.silentJSONParsing)&&l;try{return JSON.parse(t,$l(this,"parseReviver"))}catch(u){if(s)throw u.name==="SyntaxError"?M.from(u,M.ERR_BAD_RESPONSE,this,null,$l(this,"response")):u}}return t}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:je.classes.FormData,Blob:je.classes.Blob},validateStatus:function(t){return t>=200&&t<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};k.forEach(["delete","get","head","post","put","patch","query"],e=>{Zm.headers[e]={}});var en=Zm;function Os(e,t){let a=this||en,o=t||a,r=Ke.from(o.headers),l=o.data;return k.forEach(e,function(s){l=s.call(a,l,r.normalize(),t?t.status:void 0)}),r.normalize(),l}function Bs(e){return!!(e&&e.__CANCEL__)}var Jm=class extends M{constructor(t,a,o){super(t??"canceled",M.ERR_CANCELED,a,o),this.name="CanceledError",this.__CANCEL__=!0}},Ka=Jm;function Ps(e,t,a){let o=a.config.validateStatus;!a.status||!o||o(a.status)?e(a):t(new M("Request failed with status code "+a.status,a.status>=400&&a.status<500?M.ERR_BAD_REQUEST:M.ERR_BAD_RESPONSE,a.config,a.request,a))}function $m(e){let t=/^([-+\w]{1,25}):(?:\/\/)?/.exec(e);return t&&t[1]||""}function aR(e,t){e=e||10;let a=new Array(e),o=new Array(e),r=0,l=0,n;return t=t!==void 0?t:1e3,function(u){let i=Date.now(),c=o[l];n||(n=i),a[r]=u,o[r]=i;let d=l,p=0;for(;d!==r;)p+=a[d++],d=d%e;if(r=(r+1)%e,r===l&&(l=(l+1)%e),i-n<t)return;let g=c&&i-c;return g?Math.round(p*1e3/g):void 0}}var gx=aR;function oR(e,t){let a=0,o=1e3/t,r,l,n=(i,c=Date.now())=>{a=c,r=null,l&&(clearTimeout(l),l=null),e(...i)};return[(...i)=>{let c=Date.now(),d=c-a;d>=o?n(i,c):(r=i,l||(l=setTimeout(()=>{l=null,n(r)},o-d)))},()=>r&&n(r)]}var kx=oR;var tn=(e,t,a=3)=>{let o=0,r=gx(50,250);return kx(l=>{if(!l||typeof l.loaded!="number")return;let n=l.loaded,s=l.lengthComputable?l.total:void 0,u=Math.max(0,s!=null?Math.min(n,s):n),i=Math.max(0,u-o),c=r(i);o=Math.max(o,u);let d={loaded:u,total:s,progress:s?u/s:void 0,bytes:i,rate:c||void 0,estimated:c&&s?(s-u)/c:void 0,event:l,lengthComputable:s!=null,[t?"download":"upload"]:!0};e(d)},a)},ep=(e,t)=>{let a=e!=null;return[o=>t[0]({lengthComputable:a,total:e,loaded:o}),t[1]]},tp=(e,t=k.asap)=>(...a)=>t(()=>e(...a));var vx=je.hasStandardBrowserEnv?((e,t)=>a=>(a=new URL(a,je.origin),e.protocol===a.protocol&&e.host===a.host&&(t||e.port===a.port)))(new URL(je.origin),je.navigator&&/(msie|trident)/i.test(je.navigator.userAgent)):()=>!0;var yx=je.hasStandardBrowserEnv?{write(e,t,a,o,r,l,n){if(typeof document>"u")return;let s=[`${e}=${encodeURIComponent(t)}`];k.isNumber(a)&&s.push(`expires=${new Date(a).toUTCString()}`),k.isString(o)&&s.push(`path=${o}`),k.isString(r)&&s.push(`domain=${r}`),l===!0&&s.push("secure"),k.isString(n)&&s.push(`SameSite=${n}`),document.cookie=s.join("; ")},read(e){if(typeof document>"u")return null;let t=document.cookie.split(";");for(let a=0;a<t.length;a++){let o=t[a].replace(/^\s+/,""),r=o.indexOf("=");if(r!==-1&&o.slice(0,r)===e)try{return decodeURIComponent(o.slice(r+1))}catch{return o.slice(r+1)}}return null},remove(e){this.write(e,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function ap(e){return typeof e!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(e)}function op(e,t){if(!t)return e;let a=e.length;for(;a>0&&e.charCodeAt(a-1)===47;)a--;return e.slice(0,a)+"/"+t.replace(/^\/+/,"")}var rR=/^https?:(?!\/\/)/i,lR=/[\t\n\r]/g;function nR(e){let t=0;for(;t<e.length&&e.charCodeAt(t)<=32;)t++;return e.slice(t)}function sR(e){return nR(e).replace(lR,"")}function uR(e){return e&&e.replace(/(^|&)([^=&]*=)?[^&]+/g,(t,a,o="")=>`${a}${o}${Ds}`)}function iR(e){let t=e.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Ds}@`),a=t.indexOf("#"),r=(a===-1?t:t.slice(0,a)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Ds}`);return a===-1?r:`${r}#${uR(t.slice(a+1))}`}function bx(e,t){if(typeof e=="string"){let a=sR(e);if(rR.test(a))throw new M(`Invalid URL ${JSON.stringify(iR(a))}: missing "//" after protocol`,M.ERR_INVALID_URL,t)}}function Us(e,t,a,o){bx(t,o);let r=!ap(t);return e&&(r||a===!1)?(bx(e,o),op(e,t)):t}var xx=e=>e instanceof Ke?{...e}:e,cR=e=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(e).concat(Object.getOwnPropertySymbols(e).filter(t=>Object.getOwnPropertyDescriptor(e,t).enumerable)):Object.keys(e);function qa(e,t){e=e||{},t=t||{};let a=Object.create(null);Object.defineProperty(a,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function o(c,d,p,g){return k.isPlainObject(c)&&k.isPlainObject(d)?k.merge.call({caseless:g},c,d):k.isPlainObject(d)?k.merge({},d):k.isArray(d)?d.slice():d}function r(c,d,p,g){if(k.isUndefined(d)){if(!k.isUndefined(c))return o(void 0,c,p,g)}else return o(c,d,p,g)}function l(c,d){if(!k.isUndefined(d))return o(void 0,d)}function n(c,d){if(k.isUndefined(d)){if(!k.isUndefined(c))return o(void 0,c)}else return o(void 0,d)}function s(c){let d=k.hasOwnProp(t,"transitional")?t.transitional:void 0;if(!k.isUndefined(d))if(k.isPlainObject(d)){if(k.hasOwnProp(d,c))return d[c]}else return;let p=k.hasOwnProp(e,"transitional")?e.transitional:void 0;if(k.isPlainObject(p)&&k.hasOwnProp(p,c))return p[c]}function u(c,d,p){if(k.hasOwnProp(t,p))return o(c,d);if(k.hasOwnProp(e,p))return o(void 0,c)}let i={url:l,method:l,data:l,baseURL:n,transformRequest:n,transformResponse:n,paramsSerializer:n,timeout:n,timeoutMessage:n,withCredentials:n,withXSRFToken:n,adapter:n,responseType:n,xsrfCookieName:n,xsrfHeaderName:n,onUploadProgress:n,onDownloadProgress:n,decompress:n,maxContentLength:n,maxBodyLength:n,beforeRedirect:n,transport:n,httpAgent:n,httpsAgent:n,cancelToken:n,socketPath:n,allowedSocketPaths:n,responseEncoding:n,validateStatus:u,headers:(c,d,p)=>r(xx(c),xx(d),p,!0)};return k.forEach(cR({...e,...t}),function(d){if(d==="__proto__"||d==="constructor"||d==="prototype")return;let p=k.hasOwnProp(i,d)?i[d]:r,g=k.hasOwnProp(e,d)?e[d]:void 0,S=k.hasOwnProp(t,d)?t[d]:void 0,v=p(g,S,d);k.isUndefined(v)&&p!==u||(a[d]=v)}),k.hasOwnProp(t,"validateStatus")&&k.isUndefined(t.validateStatus)&&s("validateStatusUndefinedResolves")===!1&&(k.hasOwnProp(e,"validateStatus")?a.validateStatus=o(void 0,e.validateStatus):delete a.validateStatus),a}var dR=["content-type","content-length"];function rp(e,t,a){if(a!=="content-only"){e.set(t);return}Object.entries(t||{}).forEach(([o,r])=>{dR.includes(o.toLowerCase())&&e.set(o,r)})}var fR=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16)));function mR(e){let t=qa({},e),a=p=>k.hasOwnProp(t,p)?t[p]:void 0,o=a("data"),r=a("withXSRFToken"),l=a("xsrfHeaderName"),n=a("xsrfCookieName"),s=a("headers"),u=a("auth"),i=a("baseURL"),c=a("allowAbsoluteUrls"),d=a("url");if(t.headers=s=Ke.from(s),t.url=Ms(Us(i,d,c,t),a("params"),a("paramsSerializer")),u){let p=k.getSafeProp(u,"username")||"",g=k.getSafeProp(u,"password")||"";try{s.set("Authorization","Basic "+btoa(p+":"+(g?fR(g):"")))}catch(S){throw M.from(S,M.ERR_BAD_OPTION_VALUE,e)}}if(k.isFormData(o)&&(je.hasStandardBrowserEnv||je.hasStandardBrowserWebWorkerEnv||k.isReactNative(o)?s.setContentType(void 0):k.isFunction(o.getHeaders)&&rp(s,o.getHeaders(),a("formDataHeaderPolicy"))),je.hasStandardBrowserEnv&&(k.isFunction(r)&&(r=r(t)),r===!0||r==null&&vx(t.url))){let g=l&&n&&yx.read(n);g&&s.set(l,g)}return t}var sc=mR;var pR=typeof XMLHttpRequest<"u",Sx=pR&&function(e){return new Promise(function(a,o){let r=sc(e),l=r.data,n=Ke.from(r.headers).normalize(),{responseType:s,onUploadProgress:u,onDownloadProgress:i}=r,c,d,p,g,S;function v(){g&&g(),S&&S(),r.cancelToken&&r.cancelToken.unsubscribe(c),r.signal&&r.signal.removeEventListener("abort",c)}let x=new XMLHttpRequest;x.open(r.method.toUpperCase(),r.url,!0),x.timeout=r.timeout;function f(){if(!x)return;let h=Ke.from("getAllResponseHeaders"in x&&x.getAllResponseHeaders()),y={data:!s||s==="text"||s==="json"?x.responseText:x.response,status:x.status,statusText:x.statusText,headers:h,config:e,request:x};Ps(function(C){a(C),v()},function(C){o(C),v()},y),x=null}"onloadend"in x?x.onloadend=f:x.onreadystatechange=function(){!x||x.readyState!==4||x.status===0&&!(x.responseURL&&x.responseURL.startsWith("file:"))||setTimeout(f)},x.onabort=function(){x&&(o(new M("Request aborted",M.ECONNABORTED,e,x)),v(),x=null)},x.onerror=function(b){let y=b&&b.message?b.message:"Network Error",A=new M(y,M.ERR_NETWORK,e,x);A.event=b||null,o(A),v(),x=null},x.ontimeout=function(){let b=r.timeout?"timeout of "+r.timeout+"ms exceeded":"timeout exceeded",y=r.transitional||Jl;r.timeoutErrorMessage&&(b=r.timeoutErrorMessage),o(new M(b,y.clarifyTimeoutError?M.ETIMEDOUT:M.ECONNABORTED,e,x)),v(),x=null},l===void 0&&n.setContentType(null),"setRequestHeader"in x&&k.forEach(oc(n),function(b,y){x.setRequestHeader(y,b)}),k.isUndefined(r.withCredentials)||(x.withCredentials=!!r.withCredentials),s&&s!=="json"&&(x.responseType=r.responseType),i&&([p,S]=tn(i,!0),x.addEventListener("progress",p)),u&&x.upload&&([d,g]=tn(u),x.upload.addEventListener("progress",d),x.upload.addEventListener("loadend",g)),(r.cancelToken||r.signal)&&(c=h=>{x&&(o(!h||h.type?new Ka(null,e,x):h),x.abort(),v(),x=null)},r.cancelToken&&r.cancelToken.subscribe(c),r.signal&&(r.signal.aborted?c():r.signal.addEventListener("abort",c)));let m=$m(r.url);if(m&&!je.protocols.includes(m)){o(new M("Unsupported protocol "+m+":",M.ERR_BAD_REQUEST,e)),v();return}x.send(l||null)})};var hR=(e,t)=>{if(e=e?e.filter(Boolean):[],!t&&!e.length)return;let a=new AbortController,o=!1,r=function(u){if(!o){o=!0,n();let i=u instanceof Error?u:this.reason;a.abort(i instanceof M?i:new Ka(i instanceof Error?i.message:i))}},l=t&&setTimeout(()=>{l=null,r(new M(`timeout of ${t}ms exceeded`,M.ETIMEDOUT))},t),n=()=>{e&&(l&&clearTimeout(l),l=null,e.forEach(u=>{u.unsubscribe?u.unsubscribe(r):u.removeEventListener("abort",r)}),e=null)};e.forEach(u=>{if(!o){if(u.aborted){r.call(u);return}u.addEventListener("abort",r,{once:!0})}});let{signal:s}=a;return s.unsubscribe=()=>k.asap(n),s},Lx=hR;var gR=function*(e,t){let a=e.byteLength;if(!t||a<t){yield e;return}let o=0,r;for(;o<a;)r=o+t,yield e.slice(o,r),o=r},kR=async function*(e,t){for await(let a of vR(e))yield*gR(a,t)},vR=async function*(e){if(e[Symbol.asyncIterator]){yield*e;return}let t=e.getReader();try{for(;;){let{done:a,value:o}=await t.read();if(a)break;yield o}}finally{await t.cancel()}},lp=(e,t,a,o)=>{let r=kR(e,t),l=0,n,s=u=>{n||(n=!0,o&&o(u))};return new ReadableStream({async pull(u){try{let{done:i,value:c}=await r.next();if(i){s(),u.close();return}let d=c.byteLength;if(a){let p=l+=d;a(p)}u.enqueue(new Uint8Array(c))}catch(i){throw s(i),i}},cancel(u){return s(u),r.return()}},{highWaterMark:2})};var Cx=e=>e>=48&&e<=57||e>=65&&e<=70||e>=97&&e<=102,wx=(e,t,a)=>t+2<a&&Cx(e.charCodeAt(t+1))&&Cx(e.charCodeAt(t+2)),Ix=e=>e<=57?e-48:(e&223)-55,yR=e=>e>=65&&e<=90||e>=97&&e<=122||e>=48&&e<=57||e===43||e===47||e===45||e===95,bR=e=>e===9||e===10||e===12||e===13||e===32,xR=e=>{let t=Math.floor(e/4),a=e%4;return t*3+(a===2?1:a===3?2:0)},SR=e=>{let t=e.length,a=0;return t>0&&e.charCodeAt(t-1)===61&&(a++,t>1&&e.charCodeAt(t-2)===61&&a++),Math.floor((t-a)*3/4)},LR=e=>{let t=e.length,a=0,o=0,r=!1;for(let l=0;l<t;l++){let n=e.charCodeAt(l);if(n===37&&wx(e,l,t)&&(n=Ix(e.charCodeAt(l+1))*16+Ix(e.charCodeAt(l+2)),l+=2),!bR(n)){if(n===61){o++;continue}if(!yR(n)||o>0){r=!0;continue}a++}}return r||o>2||o>0&&(a+o)%4!==0||a%4===1?SR(e):xR(a)},CR=(e,t)=>{if(!e||typeof e!="string"||!e.startsWith("data:"))return 0;let a=e.indexOf(",");if(a<0)return 0;let o=e.slice(5,a),r=e.slice(a+1);if(/;base64/i.test(o))return t(r);let n=0;for(let s=0,u=r.length;s<u;s++){let i=r.charCodeAt(s);if(i===37&&wx(r,s,u))n+=1,s+=2;else if(i<128)n+=1;else if(i<2048)n+=2;else if(i>=55296&&i<=56319&&s+1<u){let c=r.charCodeAt(s+1);c>=56320&&c<=57343?(n+=4,s++):n+=3}else n+=3}return n};function np(e){let t=typeof e=="string"?e.indexOf("#"):-1;return CR(t===-1?e:e.slice(0,t),LR)}var an="1.19.0";var Rx=64*1024,{isFunction:uc}=k,IR=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16))),Ax=e=>{if(!k.isString(e))return e;try{return decodeURIComponent(e)}catch{return e}},Tx=(e,...t)=>{try{return!!e(...t)}catch{return!1}},wR=e=>{let t=e.indexOf("://"),a=e;return t!==-1&&(a=a.slice(t+3)),a.includes("@")||a.includes(":")},RR=e=>{let t=k.global!==void 0&&k.global!==null?k.global:globalThis,{ReadableStream:a,TextEncoder:o}=t;e=k.merge.call({skipUndefined:!0},{Request:t.Request,Response:t.Response},e);let{fetch:r,Request:l,Response:n}=e,s=r?uc(r):typeof fetch=="function",u=uc(l),i=uc(n);if(!s)return!1;let c=s&&uc(a),d=s&&(typeof o=="function"?(f=>m=>f.encode(m))(new o):async f=>new Uint8Array(await new l(f).arrayBuffer())),p=u&&c&&Tx(()=>{let f=!1,m=new l(je.origin,{body:new a,method:"POST",get duplex(){return f=!0,"half"}}),h=m.headers.has("Content-Type");return m.body!=null&&m.body.cancel(),f&&!h}),g=i&&c&&Tx(()=>k.isReadableStream(new n("").body)),S={stream:g&&(f=>f.body)};s&&["text","arrayBuffer","blob","formData","stream"].forEach(f=>{!S[f]&&(S[f]=(m,h)=>{let b=m&&m[f];if(b)return b.call(m);throw new M(`Response type '${f}' is not supported`,M.ERR_NOT_SUPPORT,h)})});let v=async f=>{if(f==null)return 0;if(k.isBlob(f))return f.size;if(k.isSpecCompliantForm(f))return(await new l(je.origin,{method:"POST",body:f}).arrayBuffer()).byteLength;if(k.isArrayBufferView(f)||k.isArrayBuffer(f))return f.byteLength;if(k.isURLSearchParams(f)&&(f=f+""),k.isString(f))return(await d(f)).byteLength},x=async(f,m)=>{let h=k.toFiniteNumber(f.getContentLength());return h??v(m)};return async f=>{let{url:m,method:h,data:b,signal:y,cancelToken:A,timeout:C,onDownloadProgress:I,onUploadProgress:O,responseType:D,headers:P,withCredentials:le="same-origin",fetchOptions:_,maxContentLength:H,maxBodyLength:Y}=sc(f),K=k.isNumber(H)&&H>-1,He=k.isNumber(Y)&&Y>-1,z=F=>k.hasOwnProp(f,F)?f[F]:void 0,Fe=r||fetch;D=D?(D+"").toLowerCase():"text";let Le=Lx([y,A&&A.toAbortSignal()],C),W=null,ae=Le&&Le.unsubscribe&&(()=>{Le.unsubscribe()}),pe,xe=null,te=()=>new M("Request body larger than maxBodyLength limit",M.ERR_BAD_REQUEST,f,W);try{let F,j=z("auth");if(j){let G=k.getSafeProp(j,"username")||"",he=k.getSafeProp(j,"password")||"";F={username:G,password:he}}if(wR(m)){let G=new URL(m,je.origin);if(!F&&(G.username||G.password)){let he=Ax(G.username),Dt=Ax(G.password);F={username:he,password:Dt}}(G.username||G.password)&&(G.username="",G.password="",m=G.href)}if(F&&(P.delete("authorization"),P.set("Authorization","Basic "+btoa(IR((F.username||"")+":"+(F.password||""))))),K&&typeof m=="string"&&m.startsWith("data:")&&np(m)>H)throw new M("maxContentLength size of "+H+" exceeded",M.ERR_BAD_RESPONSE,f,W);if(He&&h!=="get"&&h!=="head"){let G=await v(b);if(typeof G=="number"&&isFinite(G)&&(pe=G,G>Y))throw te()}let Me=He&&(k.isReadableStream(b)||k.isStream(b)),Tt=(G,he,Dt)=>lp(G,Rx,ge=>{if(He&&ge>Y)throw xe=te();he&&he(ge)},Dt);if(p&&h!=="get"&&h!=="head"&&(O||Me)){if(pe=pe??await x(P,b),pe!==0||Me){let G=new l(m,{method:"POST",body:b,duplex:"half"}),he;if(k.isFormData(b)&&(he=G.headers.get("content-type"))&&P.setContentType(he),G.body){let[Dt,ge]=O&&ep(pe,tn(tp(O)))||[];b=Tt(G.body,Dt,ge)}}}else if(Me&&!u&&c&&h!=="get"&&h!=="head")b=Tt(b);else if(Me&&u&&!p&&h!=="get"&&h!=="head")throw new M("Stream request bodies are not supported by the current fetch implementation",M.ERR_NOT_SUPPORT,f,W);k.isString(le)||(le=le?"include":"omit");let Et=u&&"credentials"in l.prototype;if(k.isFormData(b)){let G=P.getContentType();G&&/^multipart\/form-data/i.test(G)&&!/boundary=/i.test(G)&&P.delete("content-type")}P.set("User-Agent","axios/"+an,!1);let xt={..._,signal:Le,method:h.toUpperCase(),headers:oc(P.normalize()),body:b,duplex:"half",credentials:Et?le:void 0};W=u&&new l(m,xt);let Ce=await(u?Fe(W,_):Fe(m,xt)),ht=Ke.from(Ce.headers);if(K){let G=k.toFiniteNumber(ht.getContentLength());if(G!=null&&G>H)throw new M("maxContentLength size of "+H+" exceeded",M.ERR_BAD_RESPONSE,f,W)}let jt=g&&(D==="stream"||D==="response");if(g&&Ce.body&&(I||K||jt&&ae)){let G={};["status","statusText","headers"].forEach(Mt=>{G[Mt]=Ce[Mt]});let he=k.toFiniteNumber(ht.getContentLength()),[Dt,ge]=I&&ep(he,tn(tp(I),!0))||[],Da=0,ke=Mt=>{if(K&&(Da=Mt,Da>H))throw new M("maxContentLength size of "+H+" exceeded",M.ERR_BAD_RESPONSE,f,W);Dt&&Dt(Mt)};Ce=new n(lp(Ce.body,Rx,ke,()=>{ge&&ge(),ae&&ae()}),G)}D=D||"text";let ie=await S[k.findKey(S,D)||"text"](Ce,f);if(K&&!g&&!jt){let G;if(ie!=null&&(typeof ie.byteLength=="number"?G=ie.byteLength:typeof ie.size=="number"?G=ie.size:typeof ie=="string"&&(G=typeof o=="function"?new o().encode(ie).byteLength:ie.length)),typeof G=="number"&&G>H)throw new M("maxContentLength size of "+H+" exceeded",M.ERR_BAD_RESPONSE,f,W)}return!jt&&ae&&ae(),await new Promise((G,he)=>{Ps(G,he,{data:ie,headers:Ke.from(Ce.headers),status:Ce.status,statusText:Ce.statusText,config:f,request:W})})}catch(F){if(ae&&ae(),Le&&Le.aborted&&Le.reason instanceof M){let j=Le.reason;throw j.config=f,W&&(j.request=W),F!==j&&Object.defineProperty(j,"cause",{__proto__:null,value:F,writable:!0,enumerable:!1,configurable:!0}),j}if(xe)throw W&&!xe.request&&(xe.request=W),xe;if(F instanceof M)throw W&&!F.request&&(F.request=W),F;if(F&&F.name==="TypeError"&&/Load failed|fetch/i.test(F.message)){let j=new M("Network Error",M.ERR_NETWORK,f,W,F&&F.response);throw Object.defineProperty(j,"cause",{__proto__:null,value:F.cause||F,writable:!0,enumerable:!1,configurable:!0}),j}throw M.from(F,F&&F.code,f,W,F&&F.response)}}},AR=new Map,sp=e=>{let t=e&&e.env||{},{fetch:a,Request:o,Response:r}=t,l=[o,r,a],n=l.length,s=n,u,i,c=AR;for(;s--;)u=l[s],i=c.get(u),i===void 0&&c.set(u,i=s?new Map:RR(t)),c=i;return i},LD=sp();var up={http:or,xhr:Sx,fetch:{get:sp}};k.forEach(up,(e,t)=>{if(e){try{Object.defineProperty(e,"name",{__proto__:null,value:t})}catch{}Object.defineProperty(e,"adapterName",{__proto__:null,value:t})}});var Ex=e=>`- ${e}`,ER=e=>k.isFunction(e)||e===null||e===!1;function DR(e,t){e=k.isArray(e)?e:[e];let{length:a}=e,o,r,l={};for(let n=0;n<a;n++){o=e[n];let s;if(r=o,!ER(o)&&(r=up[(s=String(o)).toLowerCase()],r===void 0))throw new M(`Unknown adapter '${s}'`);if(r&&(k.isFunction(r)||(r=r.get(t))))break;l[s||"#"+n]=r}if(!r){let n=Object.entries(l).map(([u,i])=>`adapter ${u} `+(i===!1?"is not supported by the environment":"is not available in the build")),s=a?n.length>1?`since :
`+n.map(Ex).join(`
`):" "+Ex(n[0]):"as no adapter specified";throw new M("There is no suitable adapter to dispatch the request "+s,M.ERR_NOT_SUPPORT)}return r}var ic={getAdapter:DR,adapters:up};function ip(e){if(e.cancelToken&&e.cancelToken.throwIfRequested(),e.signal&&e.signal.aborted)throw new Ka(null,e)}function Ns(e){return ip(e),e.headers=Ke.from(e.headers),e.data=Os.call(e,e.transformRequest),["post","put","patch"].indexOf(e.method)!==-1&&e.headers.setContentType("application/x-www-form-urlencoded",!1),ic.getAdapter(e.adapter||en.adapter,e)(e).then(function(o){ip(e),e.response=o;try{o.data=Os.call(e,e.transformResponse,o)}finally{delete e.response}return o.headers=Ke.from(o.headers),o},function(o){if(!Bs(o)&&(ip(e),o&&o.response)){e.response=o.response;try{o.response.data=Os.call(e,e.transformResponse,o.response)}finally{delete e.response}o.response.headers=Ke.from(o.response.headers)}return Promise.reject(o)})}var cc={};["object","boolean","number","function","string","symbol"].forEach((e,t)=>{cc[e]=function(o){return typeof o===e||"a"+(t<1?"n ":" ")+e}});var Dx={};cc.transitional=function(t,a,o){function r(l,n){return"[Axios v"+an+"] Transitional option '"+l+"'"+n+(o?". "+o:"")}return(l,n,s)=>{if(t===!1)throw new M(r(n," has been removed"+(a?" in "+a:"")),M.ERR_DEPRECATED);return a&&!Dx[n]&&(Dx[n]=!0,console.warn(r(n," has been deprecated since v"+a+" and will be removed in the near future"))),t?t(l,n,s):!0}};cc.spelling=function(t){return(a,o)=>(console.warn(`${o} is likely a misspelling of ${t}`),!0)};function MR(e,t,a){if(typeof e!="object"||e===null)throw new M("options must be an object",M.ERR_BAD_OPTION_VALUE);let o=Object.keys(e),r=o.length;for(;r-- >0;){let l=o[r],n=Object.prototype.hasOwnProperty.call(t,l)?t[l]:void 0;if(n){let s=e[l],u=s===void 0||n(s,l,e);if(u!==!0)throw new M("option "+l+" must be "+u,M.ERR_BAD_OPTION_VALUE);continue}if(a!==!0)throw new M("Unknown option "+l,M.ERR_BAD_OPTION)}}var qs={assertOptions:MR,validators:cc};var Ut=qs.validators,on=class{constructor(t){this.defaults=t||{},this.interceptors={request:new Xm,response:new Xm}}async request(t,a){try{return await this._request(t,a)}catch(o){if(o instanceof Error){let r={};Error.captureStackTrace?Error.captureStackTrace(r):r=new Error;let l=(()=>{if(!r.stack)return"";let n=r.stack.indexOf(`
`);return n===-1?"":r.stack.slice(n+1)})();try{if(!o.stack)o.stack=l;else if(l){let n=l.indexOf(`
`),s=n===-1?-1:l.indexOf(`
`,n+1),u=s===-1?"":l.slice(s+1);String(o.stack).endsWith(u)||(o.stack+=`
`+l)}}catch{}}throw o}}_request(t,a){typeof t=="string"?(a=a||{},a.url=t):a=t||{},a=qa(this.defaults,a);let{transitional:o,paramsSerializer:r,headers:l}=a;o!==void 0&&qs.assertOptions(o,{silentJSONParsing:Ut.transitional(Ut.boolean),forcedJSONParsing:Ut.transitional(Ut.boolean),clarifyTimeoutError:Ut.transitional(Ut.boolean),legacyInterceptorReqResOrdering:Ut.transitional(Ut.boolean),advertiseZstdAcceptEncoding:Ut.transitional(Ut.boolean),validateStatusUndefinedResolves:Ut.transitional(Ut.boolean)},!1),r!=null&&(k.isFunction(r)?a.paramsSerializer={serialize:r}:qs.assertOptions(r,{encode:Ut.function,serialize:Ut.function},!0)),a.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?a.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:a.allowAbsoluteUrls=!0),qs.assertOptions(a,{baseUrl:Ut.spelling("baseURL"),withXsrfToken:Ut.spelling("withXSRFToken")},!0),a.method=(a.method||this.defaults.method||"get").toLowerCase();let n=l&&k.merge(l.common,l[a.method]);l&&k.forEach(["delete","get","head","post","put","patch","query","common"],S=>{delete l[S]}),a.headers=Ke.concat(n,l);let s=[],u=!0;this.interceptors.request.forEach(function(v){if(typeof v.runWhen=="function"&&v.runWhen(a)===!1)return;u=u&&v.synchronous;let x=a.transitional||Jl;x&&x.legacyInterceptorReqResOrdering?s.unshift(v.fulfilled,v.rejected):s.push(v.fulfilled,v.rejected)});let i=[];this.interceptors.response.forEach(function(v){i.push(v.fulfilled,v.rejected)});let c,d=0,p;if(!u){let S=[Ns.bind(this),void 0];for(S.unshift(...s),S.push(...i),p=S.length,c=Promise.resolve(a);d<p;)c=c.then(S[d++],S[d++]);return c}p=s.length;let g=a;for(;d<p;){let S=s[d++],v=s[d++];try{g=S?S(g):g}catch(x){if(!v){c=Promise.reject(x);break}try{let f=v.call(this,x);k.isThenable(f)&&(c=Promise.resolve(f).then(()=>Ns.call(this,g)))}catch(f){c=Promise.reject(f)}break}}if(!c)try{c=Ns.call(this,g)}catch(S){c=Promise.reject(S)}for(d=0,p=i.length;d<p;)c=c.then(i[d++],i[d++]);return c}getUri(t){t=qa(this.defaults,t);let a=Us(t.baseURL,t.url,t.allowAbsoluteUrls,t);return Ms(a,t.params,t.paramsSerializer)}};k.forEach(["delete","get","head","options"],function(t){on.prototype[t]=function(a,o){return this.request(qa(o||{},{method:t,url:a,data:o&&k.hasOwnProp(o,"data")?o.data:void 0}))}});k.forEach(["post","put","patch","query"],function(t){function a(o){return function(l,n,s){return this.request(qa(s||{},{method:t,headers:o?{"Content-Type":"multipart/form-data"}:{},url:l,data:n}))}}on.prototype[t]=a(),t!=="query"&&(on.prototype[t+"Form"]=a(!0))});var zs=on;var cp=class e{constructor(t){if(typeof t!="function")throw new TypeError("executor must be a function.");let a;this.promise=new Promise(function(l){a=l});let o=this;this.promise.then(r=>{if(!o._listeners)return;let l=o._listeners.length;for(;l-- >0;)o._listeners[l](r);o._listeners=null}),this.promise.then=r=>{let l,n=new Promise(s=>{o.subscribe(s),l=s}).then(r);return n.cancel=function(){o.unsubscribe(l)},n},t(function(l,n,s){o.reason||(o.reason=new Ka(l,n,s),a(o.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(t){if(this.reason){t(this.reason);return}this._listeners?this._listeners.push(t):this._listeners=[t]}unsubscribe(t){if(!this._listeners)return;let a=this._listeners.indexOf(t);a!==-1&&this._listeners.splice(a,1)}toAbortSignal(){let t=new AbortController,a=o=>{t.abort(o)};return this.subscribe(a),t.signal.unsubscribe=()=>this.unsubscribe(a),t.signal}static source(){let t;return{token:new e(function(r){t=r}),cancel:t}}},Mx=cp;function dp(e){return function(a){return e.apply(null,a)}}function fp(e){return k.isObject(e)&&e.isAxiosError===!0}var mp={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(mp).forEach(([e,t])=>{mp[t]=e});var Ox=mp;function Bx(e){let t=new zs(e),a=ws(zs.prototype.request,t);return k.extend(a,zs.prototype,t,{allOwnKeys:!0}),k.extend(a,t,null,{allOwnKeys:!0}),a.create=function(r){return Bx(qa(e,r))},a}var st=Bx(en);st.Axios=zs;st.CanceledError=Ka;st.CancelToken=Mx;st.isCancel=Bs;st.VERSION=an;st.toFormData=rr;st.AxiosError=M;st.Cancel=st.CanceledError;st.all=function(t){return Promise.all(t)};st.spread=dp;st.isAxiosError=fp;st.mergeConfig=qa;st.AxiosHeaders=Ke;st.formToJSON=e=>nc(k.isHTMLForm(e)?new FormData(e):e);st.getAdapter=ic.getAdapter;st.HttpStatusCode=Ox;st.default=st;var dc=st;var{Axios:bM,AxiosError:xM,CanceledError:SM,isCancel:LM,CancelToken:CM,VERSION:IM,all:wM,Cancel:RM,isAxiosError:AM,spread:TM,toFormData:EM,AxiosHeaders:DM,HttpStatusCode:MM,formToJSON:OM,getAdapter:BM,mergeConfig:PM,create:UM}=dc;var Ft=dc.create({baseURL:"/",withCredentials:!0,timeout:2e4});Ft.interceptors.request.use(e=>{let t=new URL(e.url??"",window.location.origin);if(t.origin!==window.location.origin||!t.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("\u76D8\u70B9\u63A5\u53E3\u5730\u5740\u65E0\u6548");return e});Ft.interceptors.response.use(e=>e,e=>((e?.response?.status===401||e?.response?.status===403&&e?.config?.method==="get")&&(String(e?.config?.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:e.response.status}))),Promise.reject(e)));function za(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let e=crypto.getRandomValues(new Uint8Array(16));e[6]=e[6]&15|64,e[8]=e[8]&63|128;let t=Array.from(e,a=>a.toString(16).padStart(2,"0")).join("");return[t.slice(0,8),t.slice(8,12),t.slice(12,16),t.slice(16,20),t.slice(20)].join("-")}function Za(e,t,a){return!e.effectiveAuthorization||e.stocktakeReadOnly&&t!=="read"&&t!=="export"?!1:a?mh(e,{module:"stocktake",action:t,building:a.building,specialty:a.specialty}).allowed:ph(e,{module:"stocktake",action:t})}function So(e,t,a){return Za(e,t)&&a.every(o=>Za(e,t,o.inventory))}function fc(e,t){if(!t?.latestBulk)return!1;let a=t.latestBulk.recordIds;if(!a)return So(e,"delete",t.lines);if(a.length!==t.latestBulk.count||new Set(a).size!==a.length)return!1;let o=a.map(r=>t.lines.find(l=>l.inventory.recordId===r));return o.every(r=>!!r)&&So(e,"delete",o)}var B=E(J(),1);var pc=E(J());var Px=e=>e.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),OR=e=>e.replace(/^([A-Z])|[\s-_]+(\w)/g,(t,a,o)=>o?o.toUpperCase():a.toLowerCase()),pp=e=>{let t=OR(e);return t.charAt(0).toUpperCase()+t.slice(1)},mc=(...e)=>e.filter((t,a,o)=>!!t&&t.trim()!==""&&o.indexOf(t)===a).join(" ").trim(),Ux=e=>{for(let t in e)if(t.startsWith("aria-")||t==="role"||t==="title")return!0};var _s=E(J());var Nx={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"};var qx=(0,_s.forwardRef)(({color:e="currentColor",size:t=24,strokeWidth:a=2,absoluteStrokeWidth:o,className:r="",children:l,iconNode:n,...s},u)=>(0,_s.createElement)("svg",{ref:u,...Nx,width:t,height:t,stroke:e,strokeWidth:o?Number(a)*24/Number(t):a,className:mc("lucide",r),...!l&&!Ux(s)&&{"aria-hidden":"true"},...s},[...n.map(([i,c])=>(0,_s.createElement)(i,c)),...Array.isArray(l)?l:[l]]));var Te=(e,t)=>{let a=(0,pc.forwardRef)(({className:o,...r},l)=>(0,pc.createElement)(qx,{ref:l,iconNode:t,className:mc(`lucide-${Px(pp(e))}`,`lucide-${e}`,o),...r}));return a.displayName=pp(e),a};var BR=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],Hs=Te("arrow-left",BR);var PR=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],Fs=Te("camera",PR);var UR=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Hr=Te("chevron-left",UR);var NR=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],Fr=Te("chevron-right",NR);var qR=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],lr=Te("clipboard-check",qR);var zR=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],Gs=Te("download",zR);var _R=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],Vs=Te("image-off",_R);var HR=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],js=Te("images",HR);var FR=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],Xs=Te("list-restart",FR);var GR=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],Gt=Te("loader-circle",GR);var VR=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],Qs=Te("refresh-cw",VR);var jR=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],Ws=Te("rotate-cw",jR);var XR=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Ys=Te("search",XR);var QR=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],Gr=Te("x",QR);var Vr=E(J(),1);var jr=E(re(),1),hp=Vr.forwardRef(({className:e,...t},a)=>(0,jr.jsx)("div",{ref:a,className:nt("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",e),...t}));hp.displayName="Card";var gp=Vr.forwardRef(({className:e,...t},a)=>(0,jr.jsx)("div",{ref:a,className:nt("flex flex-col space-y-1.5 p-6",e),...t}));gp.displayName="CardHeader";var WR=Vr.forwardRef(({className:e,...t},a)=>(0,jr.jsx)("div",{ref:a,className:nt("text-2xl font-semibold leading-none tracking-tight",e),...t}));WR.displayName="CardTitle";var YR=Vr.forwardRef(({className:e,...t},a)=>(0,jr.jsx)("div",{ref:a,className:nt("text-sm text-muted-foreground",e),...t}));YR.displayName="CardDescription";var KR=Vr.forwardRef(({className:e,...t},a)=>(0,jr.jsx)("div",{ref:a,className:nt("p-6 pt-0",e),...t}));KR.displayName="CardContent";var ZR=Vr.forwardRef(({className:e,...t},a)=>(0,jr.jsx)("div",{ref:a,className:nt("flex items-center p-6 pt-0",e),...t}));ZR.displayName="CardFooter";var zx=E(re(),1),JR=Zi("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function Xr({className:e,variant:t,color:a,asChild:o=!1,...r}){return(0,zx.jsx)(o?Ki:"span",{"data-slot":"badge",className:nt(JR({variant:t,color:a}),e),...r})}var nr=E(re(),1);function _x({title:e,updatedAt:t,actions:a}){return(0,nr.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,nr.jsxs)("div",{className:"flex items-center gap-3",children:[(0,nr.jsx)(lr,{"aria-hidden":"true",className:"size-7"}),(0,nr.jsxs)("div",{children:[(0,nr.jsx)("h1",{className:"text-xl font-semibold",children:e}),(0,nr.jsxs)("p",{className:"text-xs text-blue-100",children:["\u6570\u636E\u66F4\u65B0\u65F6\u95F4\uFF1A",t]})]})]}),a]})}var rn="/api/inventory-management/stocktake";function kp(e,t,a){let o=new URLSearchParams({...e,id:t,variant:a,browse:"1"});return`${rn}/photo?${o}`}async function Hx(e,t,a,o,r){let l=new FormData;for(let[s,u]of Object.entries({...e,source:a,clientMutationId:o}))l.append(s,u);l.append("file",t);let{data:n}=await Ft({url:`${rn}/photo`,method:"POST",data:l,timeout:9e4,signal:r});if(typeof n?.id!="string"||!n.id||n.source!==a||typeof n.uploadedAt!="string"||!Number.isFinite(Date.parse(n.uploadedAt))||typeof n.uploadedBy!="string"||!n.uploadedBy)throw new Error("\u672A\u53D6\u5F97\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5");return n}async function Ks(e,t){return(await Ft({url:`${rn}/${e}`,method:"GET",params:t,timeout:2e4})).data}async function ln(e,t,a=2e4){return(await Ft({url:`${rn}/${e}`,method:"POST",data:t,timeout:a})).data}async function Fx(e){let t=await Ft({url:`${rn}/people`,method:"GET",params:{query:e,limit:30},timeout:6e4});if(!Array.isArray(t.data))throw new Error("\u76D8\u70B9\u4EBA\u5458\u641C\u7D22\u8FD4\u56DE\u683C\u5F0F\u65E0\u6548");return t.data}var vp=e=>Ks("overview",{month:e,browse:"1"});async function Gx(e,t,a,o,r=!1){let{data:l}=await Ft.get(`${rn}/pending-quantities`,{params:{month:e,building:t,scope:a,browse:"1",...r&&{refresh:"1"}},signal:o,timeout:3e4});if(!Array.isArray(l?.rows)||!Number.isSafeInteger(l.unavailable))throw new Error("\u53F0\u8D26\u6570\u636E\u6682\u672A\u8BFB\u5230");return l}var Vx=(e,t,a)=>Ks("export",{month:e,building:t,scope:a});async function Zs(e,t,a="sample"){let o=await Ks("sheet",{browse:"1",month:e,building:t,scope:a});if(o===""||o===null)return null;if(!o||typeof o!="object"||!Array.isArray(o.lines))throw new Error("\u76D8\u70B9\u6E05\u5355\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");if(o.month!==e||o.building!==t||(o.scope??"sample")!==a)throw new Error("\u8FD4\u56DE\u7684\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u3001\u697C\u680B\u6216\u76D8\u70B9\u7C7B\u578B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u91CD\u8BD5");return o.scope?o:{...o,scope:a}}var jx=e=>ln("generate",e),hc=e=>Ks("bulk-status",{id:e.id,month:e.month,building:e.building});async function yp(e,t){let a=Date.now()+12e4;for(;;){if(t?.(e),e.status==="error")throw new Error(e.error||"\u6279\u91CF\u786E\u8BA4\u5931\u8D25\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u8BD5");if(e.status==="success"){let o=await Zs(e.month,e.building,"review");if(!o)throw new Error("\u6279\u91CF\u786E\u8BA4\u7ED3\u679C\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u65B0\u67E5\u8BE2");return o}if(!["queued","running"].includes(e.status))throw new Error("\u6279\u91CF\u786E\u8BA4\u4EFB\u52A1\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38");if(Date.now()>=a)throw new Error("\u4EFB\u52A1\u4ECD\u5728\u540E\u53F0\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u67E5\u8BE2\u539F\u4EFB\u52A1\u7ED3\u679C");await new Promise(o=>setTimeout(o,2e3));try{e=await hc(e)}catch{throw new Error("\u4EFB\u52A1\u7ED3\u679C\u67E5\u8BE2\u5931\u8D25\uFF0C\u539F\u4EFB\u52A1\u7EE7\u7EED\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u65B0\u67E5\u8BE2")}}}async function Xx(e,t){let a;try{a=await ln("bulk-confirm",e)}catch(o){try{a=await hc({...e,id:e.clientMutationId})}catch{throw o}}return"lines"in a&&Array.isArray(a.lines)?a:yp(a,t)}var Qx=e=>ln("bulk-undo",e),Wx=(e,t,a)=>Ks("sync-status",{month:e,building:t,scope:a}),Yx=e=>ln("retry-sync",e);async function Kx(e,t){try{return await ln(e,t,35e3)}catch(a){let o=a;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(o?.code||"")&&o?.name!=="TimeoutError"&&![502,503,504].includes(o?.response?.status||0))throw a;let r=await Zs(t.month,t.building,t.scope).catch(()=>null),l=r?.lines.find(n=>n.inventory.recordId===t.recordId);if(r&&l?.version===t.expectedVersion+1&&l.sync?.clientMutationId===t.clientMutationId&&l.sync.version===l.version)return{line:l,sheetVersion:r.version};throw a}}var Zx=e=>ln("complete",e);function eS(e){return JSON.stringify([e.accountId||e.principalFingerprint||"",e.impersonation?.actorAccountId||"",e.authorizationVersion??null,e.role,e.purchaseBuilding,e.buildings||[],e.specialties||[],e.effectiveAuthorization||null,e.personalRules||[]])}var $R="inventory-stocktake-drafts:v1:";function eA(e){let t=2166136261;for(let a=0;a<e.length;a++)t=Math.imul(t^e.charCodeAt(a),16777619);return(t>>>0).toString(16)}function Lo(e){return!!(e&&typeof e=="object"&&!Array.isArray(e))}function bp(e){return!Lo(e)||typeof e.quantity!="string"||e.quantity.length>100||typeof e.note!="string"||e.note.length>1e3||typeof e.dirty!="boolean"||e.baseVersion!==void 0&&(!Number.isSafeInteger(e.baseVersion)||e.baseVersion<0)||e.quantityUnit!==void 0&&typeof e.quantityUnit!="string"||e.person!==null&&(!Lo(e.person)||typeof e.person.recordId!="string"||typeof e.person.openId!="string"||typeof e.person.name!="string")?!1:e.retry===null||Lo(e.retry)&&typeof e.retry.signature=="string"&&Lo(e.retry.request)&&typeof e.retry.request.clientMutationId=="string"&&!!e.retry.request.clientMutationId}function Jx(e,t){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(e))return!1;if(!t.retry)return!0;try{let[a,o]=JSON.parse(t.retry.signature),{clientMutationId:r,...l}=t.retry.request;return["draft","confirm","refresh-line"].includes(a)&&JSON.stringify(o)===JSON.stringify(l)&&e===`${l.scope||"sample"}:${l.month}:${l.building}:${l.recordId}`}catch{return!1}}function $x(e,t){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(e)||!Lo(t))return!1;if(t.retry!==null){if(!Lo(t.retry)||!Lo(t.retry.request)||typeof t.retry.signature!="string")return!1;let{clientMutationId:a,...o}=t.retry.request;if(typeof a!="string"||!a||!Number.isSafeInteger(o.expectedVersion)||!Array.isArray(o.lines)||!o.lines.length||o.scope!=="review"||e!==`bulk:review:${o.month}:${o.building}`||JSON.stringify(o)!==t.retry.signature)return!1}return t.accepted!==null&&(!Lo(t.accepted)||typeof t.accepted.id!="string"||!t.accepted.id||e!==`bulk:review:${t.accepted.month}:${t.accepted.building}`||!["queued","running","success","error"].includes(t.accepted.status))?!1:!!(t.retry||t.accepted)}var $e=class extends Map{constructor(a,o){super();$a(this,"errors",new Map);$a(this,"blocked",new Map);$a(this,"tasks",new Map);$a(this,"owner");$a(this,"permission");$a(this,"prefix");$a(this,"storage");$a(this,"hasIdentity");this.hasIdentity=!!(a.accountId||a.principalFingerprint),this.owner=JSON.stringify([a.accountId||a.principalFingerprint||"",a.impersonation?.actorAccountId||""]),this.permission=JSON.stringify([a.authorizationVersion??null,a.role,a.purchaseBuilding,a.buildings||[],a.specialties||[],a.effectiveAuthorization||null,a.personalRules||[]]);let r=$R+encodeURIComponent(this.owner)+":";this.prefix=r+eA(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!a.accountId&&!a.principalFingerprint))try{for(let l=0;l<this.storage.length;l++){let n=this.storage.key(l);if(n?.startsWith(r))try{let s=JSON.parse(this.storage.getItem(n)||"null");if(!Lo(s)||s.version!==1||s.owner!==this.owner||typeof s.key!="string")throw new Error("invalid");if(s.permission!==this.permission){this.blocked.set(s.key,[...this.blocked.get(s.key)||[],n]);continue}if(n!==this.prefix+encodeURIComponent(s.key))throw new Error("invalid");if(s.key.startsWith("bulk:")&&$x(s.key,s.value))this.tasks.set(s.key,s.value);else if(bp(s.value)&&Jx(s.key,s.value))super.set(s.key,s.value);else throw new Error("invalid")}catch{this.errors.set("*","\u76D8\u70B9\u6062\u590D\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\u540E\u7EE7\u7EED")}}}catch{this.errors.set("*","\u672C\u6D4F\u89C8\u5668\u6682\u4E0D\u80FD\u8BFB\u53D6\u76D8\u70B9\u8349\u7A3F\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u540E\u91CD\u8BD5")}}issue(a){return this.errors.get("*")||this.errors.get(a)||(this.blocked.has(a)?"\u8BE5\u6761\u76D8\u70B9\u6709\u6743\u9650\u53D8\u66F4\u524D\u7684\u672A\u5B8C\u6210\u8BF7\u6C42\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559":"")}recoveryBlocked(a){return this.errors.has("*")||this.blocked.has(a)}write(a,o){if(!this.recoveryBlocked(a))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let r=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:a,value:o});if(r.length>2e6)throw new Error("too large");let l=this.prefix+encodeURIComponent(a);if(this.storage.setItem(l,r),this.storage.getItem(l)!==r)throw new Error("readback");this.errors.delete(a)}catch{this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u672A\u80FD\u5B89\u5168\u4FDD\u5B58\u5230\u6D4F\u89C8\u5668\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u5E76\u91CD\u8BD5\uFF1B\u672C\u6B21\u4E0D\u4F1A\u63D0\u4EA4")}}set(a,o){return!bp(o)||!Jx(a,o)?(this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u683C\u5F0F\u65E0\u6548\uFF0C\u672A\u63D0\u4EA4"),this):(this.write(a,o),super.set(a,o),this)}delete(a){if(this.recoveryBlocked(a))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(a);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(a)}catch{return this.errors.set(a,"\u672C\u5730\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),!1}return super.delete(a)}canDiscardObsoleteDraft(a){let o=this.blocked.get(a);if(!o?.length||!this.storage||this.errors.has("*")||a.startsWith("bulk:"))return!1;try{return o.every(r=>{let l=JSON.parse(this.storage.getItem(r)||"null");return l?.owner===this.owner&&l.key===a&&bp(l.value)&&l.value.retry===null})}catch{return!1}}discardObsoleteDraft(a){if(!this.canDiscardObsoleteDraft(a))return!1;try{for(let o of this.blocked.get(a)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(a),this.errors.delete(a),!0}catch{return!1}}clearConfirmed(a){try{for(let o of this.blocked.get(a)||[])this.storage?.removeItem(o);this.blocked.delete(a)}catch{this.errors.set(a,"\u5DF2\u786E\u8BA4\u7ED3\u679C\u7684\u65E7\u6062\u590D\u8BB0\u5F55\u6E05\u7406\u5931\u8D25\uFF0C\u8BF7\u5237\u65B0\u6838\u5BF9");return}this.delete(a)}saveTask(a,o){if(!$x(a,o)){this.errors.set(a,"\u539F\u6279\u91CF\u76D8\u70B9\u8BF7\u6C42\u683C\u5F0F\u65E0\u6CD5\u6838\u9A8C\uFF0C\u5DF2\u4FDD\u7559\u539F\u8BB0\u5F55");return}this.write(a,o),this.tasks.set(a,o)}readTask(a){return this.issue(a)?null:this.tasks.get(a)||null}deleteTask(a){this.delete(a),this.tasks.delete(a)}assertSaved(a){let o=this.issue(a);if(o)throw new Error(o);if(!this.storage)throw new Error("\u76D8\u70B9\u8BF7\u6C42\u65E0\u6CD5\u5B89\u5168\u4FDD\u5B58\uFF0C\u672C\u6B21\u672A\u63D0\u4EA4")}};function tS(e,t,a,o){return a||{signature:JSON.stringify([e,t]),request:{...t,clientMutationId:o()}}}function aS(e,t,a,o){if(a.status==="confirmed"){e instanceof $e?e.clearConfirmed(t):e.delete(t);return}let r=pu(a,o);r?e.set(t,{...o,baseVersion:a.version,quantityUnit:a.inventory.unit,dirty:r,retry:null}):e.delete(t)}function oS(e,t,a){return!a||e.get(t)?.retry||e instanceof $e&&e.recoveryBlocked(t)?!1:(e.delete(t),!e.has(t)&&!(e instanceof $e&&e.issue(t)))}var ut=E(J(),1);function tA(e){return e?.status==="error"&&e.error==="\u5386\u53F2\u56DE\u6267\u5F85\u6838\u5BF9\uFF0C\u672A\u52A0\u5165\u706F\u5854\u540C\u6B65\u961F\u5217"}function rS(e){return tA(e.sync)?"historical":e.sync?.version===e.version?e.sync.status:"pending"}var ma=E(J(),1);var _a=E(re(),1);function gc({value:e,onChange:t,search:a,disabled:o,label:r}){let[l,n]=(0,ma.useState)(""),[s,u]=(0,ma.useState)([]),[i,c]=(0,ma.useState)("idle"),[d,p]=(0,ma.useState)(!1),[g,S]=(0,ma.useState)(0),v=(0,ma.useRef)(0),x=(0,ma.useId)();return(0,ma.useEffect)(()=>{e&&(n(""),p(!1))},[e]),(0,ma.useEffect)(()=>{let f=++v.current;if(!d||e||!l.trim()){c("idle");return}c("loading"),u([]);let m=window.setTimeout(()=>{a(l.trim()).then(h=>{v.current===f&&(u(h),c("ready"))}).catch(()=>{v.current===f&&c("error")})},180);return()=>{window.clearTimeout(m),v.current===f&&v.current++}},[l,d,e,a,g]),(0,_a.jsxs)("div",{className:"stocktake-person",onBlur:f=>{f.currentTarget.contains(f.relatedTarget)||p(!1)},children:[(0,_a.jsx)(Na,{"aria-label":r,role:"combobox","aria-expanded":d&&!e&&!!l.trim(),"aria-controls":x,"aria-autocomplete":"list",value:e?.name??l,disabled:o,placeholder:"\u59D3\u540D / \u5DE5\u53F7",autoComplete:"off",onFocus:()=>p(!0),onKeyDown:f=>{f.key==="Escape"&&p(!1)},onChange:f=>{v.current++,n(f.target.value),p(!0),t(null)}}),d&&!e&&l.trim()&&(0,_a.jsxs)("div",{id:x,className:"stocktake-person-results",role:"listbox","aria-label":"\u5728\u804C\u5458\u5DE5",children:[i==="loading"&&(0,_a.jsx)("p",{role:"status",children:"\u67E5\u627E\u4E2D\u2026"}),i==="error"&&(0,_a.jsx)("button",{type:"button",onClick:()=>S(f=>f+1),children:"\u641C\u7D22\u5931\u8D25\uFF0C\u91CD\u8BD5"}),i==="ready"&&(s.length?s.map(f=>(0,_a.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{v.current++,t(f),n(""),p(!1)},children:[(0,_a.jsx)("span",{children:f.name}),(0,_a.jsx)("small",{children:[f.employeeNo,f.building,f.position].filter(Boolean).join(" \xB7 ")})]},`${f.recordId}:${f.openId}`)):(0,_a.jsx)("p",{children:"\u65E0\u5339\u914D\u5728\u804C\u5458\u5DE5"}))]})]})}var bt=E(J(),1);var Zr=E(J(),1),S0=E(In(),1);var Pe=E(J(),1);var tB=!!(typeof window<"u"&&window.document&&window.document.createElement);function Ja(e,t,{checkForDefaultPrevented:a=!0}={}){return function(r){if(e?.(r),a===!1||!r.defaultPrevented)return t?.(r)}}var Ra=E(J(),1),xp=E(re(),1);function lS(e,t){let a=Ra.createContext(t),o=l=>{let{children:n,...s}=l,u=Ra.useMemo(()=>s,Object.values(s));return(0,xp.jsx)(a.Provider,{value:u,children:n})};o.displayName=e+"Provider";function r(l){let n=Ra.useContext(a);if(n)return n;if(t!==void 0)return t;throw new Error(`\`${l}\` must be used within \`${e}\``)}return[o,r]}function nS(e,t=[]){let a=[];function o(l,n){let s=Ra.createContext(n),u=a.length;a=[...a,n];let i=d=>{let{scope:p,children:g,...S}=d,v=p?.[e]?.[u]||s,x=Ra.useMemo(()=>S,Object.values(S));return(0,xp.jsx)(v.Provider,{value:x,children:g})};i.displayName=l+"Provider";function c(d,p){let g=p?.[e]?.[u]||s,S=Ra.useContext(g);if(S)return S;if(n!==void 0)return n;throw new Error(`\`${d}\` must be used within \`${l}\``)}return[i,c]}let r=()=>{let l=a.map(n=>Ra.createContext(n));return function(s){let u=s?.[e]||l;return Ra.useMemo(()=>({[`__scope${e}`]:{...s,[e]:u}}),[s,u])}};return r.scopeName=e,[o,aA(r,...t)]}function aA(...e){let t=e[0];if(e.length===1)return t;let a=()=>{let o=e.map(r=>({useScope:r(),scopeName:r.scopeName}));return function(l){let n=o.reduce((s,{useScope:u,scopeName:i})=>{let d=u(l)[`__scope${i}`];return{...s,...d}},{});return Ra.useMemo(()=>({[`__scope${t.scopeName}`]:n}),[n])}};return a.scopeName=t.scopeName,a}var Sp=E(J(),1);var sS=E(J(),1),Co=globalThis?.document?sS.useLayoutEffect:()=>{};var oA=Sp[" useId ".trim().toString()]||(()=>{}),rA=0;function kc(e){let[t,a]=Sp.useState(oA());return Co(()=>{e||a(o=>o??String(rA++))},[e]),e||(t?`radix-${t}`:"")}var Aa=E(J(),1);var vc=E(J(),1);var lA=Aa[" useInsertionEffect ".trim().toString()]||Co;function uS({prop:e,defaultProp:t,onChange:a=()=>{},caller:o}){let[r,l,n]=nA({defaultProp:t,onChange:a}),s=e!==void 0,u=s?e:r;{let c=Aa.useRef(e!==void 0);Aa.useEffect(()=>{let d=c.current;d!==s&&console.warn(`${o} is changing from ${d?"controlled":"uncontrolled"} to ${s?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),c.current=s},[s,o])}let i=Aa.useCallback(c=>{if(s){let d=sA(c)?c(e):c;d!==e&&n.current?.(d)}else l(c)},[s,e,l,n]);return[u,i]}function nA({defaultProp:e,onChange:t}){let[a,o]=Aa.useState(e),r=Aa.useRef(a),l=Aa.useRef(t);return lA(()=>{l.current=t},[t]),Aa.useEffect(()=>{r.current!==a&&(l.current?.(a),r.current=a)},[a,r]),[a,o,l]}function sA(e){return typeof e=="function"}var uB=Symbol("RADIX:SYNC_STATE");var Xe=E(J(),1);var cS=E(J(),1),dS=E(In(),1);var ft=E(J(),1);var yc=E(re(),1);function iS(e){let t=uA(e),a=ft.forwardRef((o,r)=>{let{children:l,...n}=o,s=ft.Children.toArray(l),u=s.find(cA);if(u){let i=u.props.children,c=s.map(d=>d===u?ft.Children.count(i)>1?ft.Children.only(null):ft.isValidElement(i)?i.props.children:null:d);return(0,yc.jsx)(t,{...n,ref:r,children:ft.isValidElement(i)?ft.cloneElement(i,void 0,c):null})}return(0,yc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function uA(e){let t=ft.forwardRef((a,o)=>{let{children:r,...l}=a;if(ft.isValidElement(r)){let n=fA(r),s=dA(l,r.props);return r.type!==ft.Fragment&&(s.ref=o?Ur(o,n):n),ft.cloneElement(r,s)}return ft.Children.count(r)>1?ft.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var iA=Symbol("radix.slottable");function cA(e){return ft.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===iA}function dA(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function fA(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var fS=E(re(),1),mA=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],pa=mA.reduce((e,t)=>{let a=iS(`Primitive.${t}`),o=cS.forwardRef((r,l)=>{let{asChild:n,...s}=r,u=n?a:t;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,fS.jsx)(u,{...s,ref:l})});return o.displayName=`Primitive.${t}`,{...e,[t]:o}},{});function mS(e,t){e&&dS.flushSync(()=>e.dispatchEvent(t))}var nn=E(J(),1);function sr(e){let t=nn.useRef(e);return nn.useEffect(()=>{t.current=e}),nn.useMemo(()=>(...a)=>t.current?.(...a),[])}var pS=E(J(),1);function hS(e,t=globalThis?.document){let a=sr(e);pS.useEffect(()=>{let o=r=>{r.key==="Escape"&&a(r)};return t.addEventListener("keydown",o,{capture:!0}),()=>t.removeEventListener("keydown",o,{capture:!0})},[a,t])}var Cp=E(re(),1),pA="DismissableLayer",Lp="dismissableLayer.update",hA="dismissableLayer.pointerDownOutside",gA="dismissableLayer.focusOutside",gS,vS=Xe.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Ip=Xe.forwardRef((e,t)=>{let{disableOutsidePointerEvents:a=!1,onEscapeKeyDown:o,onPointerDownOutside:r,onFocusOutside:l,onInteractOutside:n,onDismiss:s,...u}=e,i=Xe.useContext(vS),[c,d]=Xe.useState(null),p=c?.ownerDocument??globalThis?.document,[,g]=Xe.useState({}),S=Ua(t,C=>d(C)),v=Array.from(i.layers),[x]=[...i.layersWithOutsidePointerEventsDisabled].slice(-1),f=v.indexOf(x),m=c?v.indexOf(c):-1,h=i.layersWithOutsidePointerEventsDisabled.size>0,b=m>=f,y=yA(C=>{let I=C.target,O=[...i.branches].some(D=>D.contains(I));!b||O||(r?.(C),n?.(C),C.defaultPrevented||s?.())},p),A=bA(C=>{let I=C.target;[...i.branches].some(D=>D.contains(I))||(l?.(C),n?.(C),C.defaultPrevented||s?.())},p);return hS(C=>{m===i.layers.size-1&&(o?.(C),!C.defaultPrevented&&s&&(C.preventDefault(),s()))},p),Xe.useEffect(()=>{if(c)return a&&(i.layersWithOutsidePointerEventsDisabled.size===0&&(gS=p.body.style.pointerEvents,p.body.style.pointerEvents="none"),i.layersWithOutsidePointerEventsDisabled.add(c)),i.layers.add(c),kS(),()=>{a&&i.layersWithOutsidePointerEventsDisabled.size===1&&(p.body.style.pointerEvents=gS)}},[c,p,a,i]),Xe.useEffect(()=>()=>{c&&(i.layers.delete(c),i.layersWithOutsidePointerEventsDisabled.delete(c),kS())},[c,i]),Xe.useEffect(()=>{let C=()=>g({});return document.addEventListener(Lp,C),()=>document.removeEventListener(Lp,C)},[]),(0,Cp.jsx)(pa.div,{...u,ref:S,style:{pointerEvents:h?b?"auto":"none":void 0,...e.style},onFocusCapture:Ja(e.onFocusCapture,A.onFocusCapture),onBlurCapture:Ja(e.onBlurCapture,A.onBlurCapture),onPointerDownCapture:Ja(e.onPointerDownCapture,y.onPointerDownCapture)})});Ip.displayName=pA;var kA="DismissableLayerBranch",vA=Xe.forwardRef((e,t)=>{let a=Xe.useContext(vS),o=Xe.useRef(null),r=Ua(t,o);return Xe.useEffect(()=>{let l=o.current;if(l)return a.branches.add(l),()=>{a.branches.delete(l)}},[a.branches]),(0,Cp.jsx)(pa.div,{...e,ref:r})});vA.displayName=kA;function yA(e,t=globalThis?.document){let a=sr(e),o=Xe.useRef(!1),r=Xe.useRef(()=>{});return Xe.useEffect(()=>{let l=s=>{if(s.target&&!o.current){let i=function(){yS(hA,a,c,{discrete:!0})};var u=i;let c={originalEvent:s};s.pointerType==="touch"?(t.removeEventListener("click",r.current),r.current=i,t.addEventListener("click",r.current,{once:!0})):i()}else t.removeEventListener("click",r.current);o.current=!1},n=window.setTimeout(()=>{t.addEventListener("pointerdown",l)},0);return()=>{window.clearTimeout(n),t.removeEventListener("pointerdown",l),t.removeEventListener("click",r.current)}},[t,a]),{onPointerDownCapture:()=>o.current=!0}}function bA(e,t=globalThis?.document){let a=sr(e),o=Xe.useRef(!1);return Xe.useEffect(()=>{let r=l=>{l.target&&!o.current&&yS(gA,a,{originalEvent:l},{discrete:!1})};return t.addEventListener("focusin",r),()=>t.removeEventListener("focusin",r)},[t,a]),{onFocusCapture:()=>o.current=!0,onBlurCapture:()=>o.current=!1}}function kS(){let e=new CustomEvent(Lp);document.dispatchEvent(e)}function yS(e,t,a,{discrete:o}){let r=a.originalEvent.target,l=new CustomEvent(e,{bubbles:!1,cancelable:!0,detail:a});t&&r.addEventListener(e,t,{once:!0}),o?mS(r,l):r.dispatchEvent(l)}var Ta=E(J(),1);var CS=E(re(),1),wp="focusScope.autoFocusOnMount",Rp="focusScope.autoFocusOnUnmount",bS={bubbles:!1,cancelable:!0},xA="FocusScope",Ap=Ta.forwardRef((e,t)=>{let{loop:a=!1,trapped:o=!1,onMountAutoFocus:r,onUnmountAutoFocus:l,...n}=e,[s,u]=Ta.useState(null),i=sr(r),c=sr(l),d=Ta.useRef(null),p=Ua(t,v=>u(v)),g=Ta.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Ta.useEffect(()=>{if(o){let m=function(A){if(g.paused||!s)return;let C=A.target;s.contains(C)?d.current=C:ur(d.current,{select:!0})},h=function(A){if(g.paused||!s)return;let C=A.relatedTarget;C!==null&&(s.contains(C)||ur(d.current,{select:!0}))},b=function(A){if(document.activeElement===document.body)for(let I of A)I.removedNodes.length>0&&ur(s)};var v=m,x=h,f=b;document.addEventListener("focusin",m),document.addEventListener("focusout",h);let y=new MutationObserver(b);return s&&y.observe(s,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",m),document.removeEventListener("focusout",h),y.disconnect()}}},[o,s,g.paused]),Ta.useEffect(()=>{if(s){SS.add(g);let v=document.activeElement;if(!s.contains(v)){let f=new CustomEvent(wp,bS);s.addEventListener(wp,i),s.dispatchEvent(f),f.defaultPrevented||(SA(RA(IS(s)),{select:!0}),document.activeElement===v&&ur(s))}return()=>{s.removeEventListener(wp,i),setTimeout(()=>{let f=new CustomEvent(Rp,bS);s.addEventListener(Rp,c),s.dispatchEvent(f),f.defaultPrevented||ur(v??document.body,{select:!0}),s.removeEventListener(Rp,c),SS.remove(g)},0)}}},[s,i,c,g]);let S=Ta.useCallback(v=>{if(!a&&!o||g.paused)return;let x=v.key==="Tab"&&!v.altKey&&!v.ctrlKey&&!v.metaKey,f=document.activeElement;if(x&&f){let m=v.currentTarget,[h,b]=LA(m);h&&b?!v.shiftKey&&f===b?(v.preventDefault(),a&&ur(h,{select:!0})):v.shiftKey&&f===h&&(v.preventDefault(),a&&ur(b,{select:!0})):f===m&&v.preventDefault()}},[a,o,g.paused]);return(0,CS.jsx)(pa.div,{tabIndex:-1,...n,ref:p,onKeyDown:S})});Ap.displayName=xA;function SA(e,{select:t=!1}={}){let a=document.activeElement;for(let o of e)if(ur(o,{select:t}),document.activeElement!==a)return}function LA(e){let t=IS(e),a=xS(t,e),o=xS(t.reverse(),e);return[a,o]}function IS(e){let t=[],a=document.createTreeWalker(e,NodeFilter.SHOW_ELEMENT,{acceptNode:o=>{let r=o.tagName==="INPUT"&&o.type==="hidden";return o.disabled||o.hidden||r?NodeFilter.FILTER_SKIP:o.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;a.nextNode();)t.push(a.currentNode);return t}function xS(e,t){for(let a of e)if(!CA(a,{upTo:t}))return a}function CA(e,{upTo:t}){if(getComputedStyle(e).visibility==="hidden")return!0;for(;e;){if(t!==void 0&&e===t)return!1;if(getComputedStyle(e).display==="none")return!0;e=e.parentElement}return!1}function IA(e){return e instanceof HTMLInputElement&&"select"in e}function ur(e,{select:t=!1}={}){if(e&&e.focus){let a=document.activeElement;e.focus({preventScroll:!0}),e!==a&&IA(e)&&t&&e.select()}}var SS=wA();function wA(){let e=[];return{add(t){let a=e[0];t!==a&&a?.pause(),e=LS(e,t),e.unshift(t)},remove(t){e=LS(e,t),e[0]?.resume()}}}function LS(e,t){let a=[...e],o=a.indexOf(t);return o!==-1&&a.splice(o,1),a}function RA(e){return e.filter(t=>t.tagName!=="A")}var bc=E(J(),1),wS=E(In(),1);var RS=E(re(),1),AA="Portal",Tp=bc.forwardRef((e,t)=>{let{container:a,...o}=e,[r,l]=bc.useState(!1);Co(()=>l(!0),[]);let n=a||r&&globalThis?.document?.body;return n?wS.default.createPortal((0,RS.jsx)(pa.div,{...o,ref:t}),n):null});Tp.displayName=AA;var ea=E(J(),1);var AS=E(J(),1);function TA(e,t){return AS.useReducer((a,o)=>t[a][o]??a,e)}var Js=e=>{let{present:t,children:a}=e,o=EA(t),r=typeof a=="function"?a({present:o.isPresent}):ea.Children.only(a),l=Ua(o.ref,DA(r));return typeof a=="function"||o.isPresent?ea.cloneElement(r,{ref:l}):null};Js.displayName="Presence";function EA(e){let[t,a]=ea.useState(),o=ea.useRef(null),r=ea.useRef(e),l=ea.useRef("none"),n=e?"mounted":"unmounted",[s,u]=TA(n,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return ea.useEffect(()=>{let i=xc(o.current);l.current=s==="mounted"?i:"none"},[s]),Co(()=>{let i=o.current,c=r.current;if(c!==e){let p=l.current,g=xc(i);e?u("MOUNT"):g==="none"||i?.display==="none"?u("UNMOUNT"):u(c&&p!==g?"ANIMATION_OUT":"UNMOUNT"),r.current=e}},[e,u]),Co(()=>{if(t){let i,c=t.ownerDocument.defaultView??window,d=g=>{let v=xc(o.current).includes(CSS.escape(g.animationName));if(g.target===t&&v&&(u("ANIMATION_END"),!r.current)){let x=t.style.animationFillMode;t.style.animationFillMode="forwards",i=c.setTimeout(()=>{t.style.animationFillMode==="forwards"&&(t.style.animationFillMode=x)})}},p=g=>{g.target===t&&(l.current=xc(o.current))};return t.addEventListener("animationstart",p),t.addEventListener("animationcancel",d),t.addEventListener("animationend",d),()=>{c.clearTimeout(i),t.removeEventListener("animationstart",p),t.removeEventListener("animationcancel",d),t.removeEventListener("animationend",d)}}else u("ANIMATION_END")},[t,u]),{isPresent:["mounted","unmountSuspended"].includes(s),ref:ea.useCallback(i=>{o.current=i?getComputedStyle(i):null,a(i)},[])}}function xc(e){return e?.animationName||"none"}function DA(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var ES=E(J(),1),Ep=0;function DS(){ES.useEffect(()=>{let e=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",e[0]??TS()),document.body.insertAdjacentElement("beforeend",e[1]??TS()),Ep++,()=>{Ep===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(t=>t.remove()),Ep--}},[])}function TS(){let e=document.createElement("span");return e.setAttribute("data-radix-focus-guard",""),e.tabIndex=0,e.style.outline="none",e.style.opacity="0",e.style.position="fixed",e.style.pointerEvents="none",e}var ta=function(){return ta=Object.assign||function(t){for(var a,o=1,r=arguments.length;o<r;o++){a=arguments[o];for(var l in a)Object.prototype.hasOwnProperty.call(a,l)&&(t[l]=a[l])}return t},ta.apply(this,arguments)};function Sc(e,t){var a={};for(var o in e)Object.prototype.hasOwnProperty.call(e,o)&&t.indexOf(o)<0&&(a[o]=e[o]);if(e!=null&&typeof Object.getOwnPropertySymbols=="function")for(var r=0,o=Object.getOwnPropertySymbols(e);r<o.length;r++)t.indexOf(o[r])<0&&Object.prototype.propertyIsEnumerable.call(e,o[r])&&(a[o[r]]=e[o[r]]);return a}function MS(e,t,a){if(a||arguments.length===2)for(var o=0,r=t.length,l;o<r;o++)(l||!(o in t))&&(l||(l=Array.prototype.slice.call(t,0,o)),l[o]=t[o]);return e.concat(l||Array.prototype.slice.call(t))}var Rc=E(J());var Nt=E(J());var Qr="right-scroll-bar-position",Wr="width-before-scroll-bar",Dp="with-scroll-bars-hidden",Mp="--removed-body-scroll-bar-size";function Lc(e,t){return typeof e=="function"?e(t):e&&(e.current=t),e}var OS=E(J());function BS(e,t){var a=(0,OS.useState)(function(){return{value:e,callback:t,facade:{get current(){return a.value},set current(o){var r=a.value;r!==o&&(a.value=o,a.callback(o,r))}}}})[0];return a.callback=t,a.facade}var Cc=E(J());var MA=typeof window<"u"?Cc.useLayoutEffect:Cc.useEffect,PS=new WeakMap;function Op(e,t){var a=BS(t||null,function(o){return e.forEach(function(r){return Lc(r,o)})});return MA(function(){var o=PS.get(a);if(o){var r=new Set(o),l=new Set(e),n=a.current;r.forEach(function(s){l.has(s)||Lc(s,null)}),l.forEach(function(s){r.has(s)||Lc(s,n)})}PS.set(a,e)},[e]),a}function OA(e){return e}function BA(e,t){t===void 0&&(t=OA);var a=[],o=!1,r={read:function(){if(o)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return a.length?a[a.length-1]:e},useMedium:function(l){var n=t(l,o);return a.push(n),function(){a=a.filter(function(s){return s!==n})}},assignSyncMedium:function(l){for(o=!0;a.length;){var n=a;a=[],n.forEach(l)}a={push:function(s){return l(s)},filter:function(){return a}}},assignMedium:function(l){o=!0;var n=[];if(a.length){var s=a;a=[],s.forEach(l),n=a}var u=function(){var c=n;n=[],c.forEach(l)},i=function(){return Promise.resolve().then(u)};i(),a={push:function(c){n.push(c),i()},filter:function(c){return n=n.filter(c),a}}}};return r}function Bp(e){e===void 0&&(e={});var t=BA(null);return t.options=ta({async:!0,ssr:!1},e),t}var US=E(J()),NS=function(e){var t=e.sideCar,a=Sc(e,["sideCar"]);if(!t)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var o=t.read();if(!o)throw new Error("Sidecar medium not found");return US.createElement(o,ta({},a))};NS.isSideCarExport=!0;function Pp(e,t){return e.useMedium(t),NS}var Ic=Bp();var Up=function(){},$s=Nt.forwardRef(function(e,t){var a=Nt.useRef(null),o=Nt.useState({onScrollCapture:Up,onWheelCapture:Up,onTouchMoveCapture:Up}),r=o[0],l=o[1],n=e.forwardProps,s=e.children,u=e.className,i=e.removeScrollBar,c=e.enabled,d=e.shards,p=e.sideCar,g=e.noRelative,S=e.noIsolation,v=e.inert,x=e.allowPinchZoom,f=e.as,m=f===void 0?"div":f,h=e.gapMode,b=Sc(e,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),y=p,A=Op([a,t]),C=ta(ta({},b),r);return Nt.createElement(Nt.Fragment,null,c&&Nt.createElement(y,{sideCar:Ic,removeScrollBar:i,shards:d,noRelative:g,noIsolation:S,inert:v,setCallbacks:l,allowPinchZoom:!!x,lockRef:a,gapMode:h}),n?Nt.cloneElement(Nt.Children.only(s),ta(ta({},C),{ref:A})):Nt.createElement(m,ta({},C,{className:u,ref:A}),s))});$s.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};$s.classNames={fullWidth:Wr,zeroRight:Qr};var _e=E(J());var un=E(J());var _S=E(J());var qS;var zS=function(){if(qS)return qS;if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function PA(){if(!document)return null;var e=document.createElement("style");e.type="text/css";var t=zS();return t&&e.setAttribute("nonce",t),e}function UA(e,t){e.styleSheet?e.styleSheet.cssText=t:e.appendChild(document.createTextNode(t))}function NA(e){var t=document.head||document.getElementsByTagName("head")[0];t.appendChild(e)}var Np=function(){var e=0,t=null;return{add:function(a){e==0&&(t=PA())&&(UA(t,a),NA(t)),e++},remove:function(){e--,!e&&t&&(t.parentNode&&t.parentNode.removeChild(t),t=null)}}};var qp=function(){var e=Np();return function(t,a){_S.useEffect(function(){return e.add(t),function(){e.remove()}},[t&&a])}};var eu=function(){var e=qp(),t=function(a){var o=a.styles,r=a.dynamic;return e(o,r),null};return t};var qA={left:0,top:0,right:0,gap:0},zp=function(e){return parseInt(e||"",10)||0},zA=function(e){var t=window.getComputedStyle(document.body),a=t[e==="padding"?"paddingLeft":"marginLeft"],o=t[e==="padding"?"paddingTop":"marginTop"],r=t[e==="padding"?"paddingRight":"marginRight"];return[zp(a),zp(o),zp(r)]},_p=function(e){if(e===void 0&&(e="margin"),typeof window>"u")return qA;var t=zA(e),a=document.documentElement.clientWidth,o=window.innerWidth;return{left:t[0],top:t[1],right:t[2],gap:Math.max(0,o-a+t[2]-t[0])}};var _A=eu(),sn="data-scroll-locked",HA=function(e,t,a,o){var r=e.left,l=e.top,n=e.right,s=e.gap;return a===void 0&&(a="margin"),`
  .`.concat(Dp,` {
   overflow: hidden `).concat(o,`;
   padding-right: `).concat(s,"px ").concat(o,`;
  }
  body[`).concat(sn,`] {
    overflow: hidden `).concat(o,`;
    overscroll-behavior: contain;
    `).concat([t&&"position: relative ".concat(o,";"),a==="margin"&&`
    padding-left: `.concat(r,`px;
    padding-top: `).concat(l,`px;
    padding-right: `).concat(n,`px;
    margin-left:0;
    margin-top:0;
    margin-right: `).concat(s,"px ").concat(o,`;
    `),a==="padding"&&"padding-right: ".concat(s,"px ").concat(o,";")].filter(Boolean).join(""),`
  }
  
  .`).concat(Qr,` {
    right: `).concat(s,"px ").concat(o,`;
  }
  
  .`).concat(Wr,` {
    margin-right: `).concat(s,"px ").concat(o,`;
  }
  
  .`).concat(Qr," .").concat(Qr,` {
    right: 0 `).concat(o,`;
  }
  
  .`).concat(Wr," .").concat(Wr,` {
    margin-right: 0 `).concat(o,`;
  }
  
  body[`).concat(sn,`] {
    `).concat(Mp,": ").concat(s,`px;
  }
`)},HS=function(){var e=parseInt(document.body.getAttribute(sn)||"0",10);return isFinite(e)?e:0},FA=function(){un.useEffect(function(){return document.body.setAttribute(sn,(HS()+1).toString()),function(){var e=HS()-1;e<=0?document.body.removeAttribute(sn):document.body.setAttribute(sn,e.toString())}},[])},Hp=function(e){var t=e.noRelative,a=e.noImportant,o=e.gapMode,r=o===void 0?"margin":o;FA();var l=un.useMemo(function(){return _p(r)},[r]);return un.createElement(_A,{styles:HA(l,!t,r,a?"":"!important")})};var Fp=!1;if(typeof window<"u")try{tu=Object.defineProperty({},"passive",{get:function(){return Fp=!0,!0}}),window.addEventListener("test",tu,tu),window.removeEventListener("test",tu,tu)}catch{Fp=!1}var tu,Yr=Fp?{passive:!1}:!1;var GA=function(e){return e.tagName==="TEXTAREA"},FS=function(e,t){if(!(e instanceof Element))return!1;var a=window.getComputedStyle(e);return a[t]!=="hidden"&&!(a.overflowY===a.overflowX&&!GA(e)&&a[t]==="visible")},VA=function(e){return FS(e,"overflowY")},jA=function(e){return FS(e,"overflowX")},Gp=function(e,t){var a=t.ownerDocument,o=t;do{typeof ShadowRoot<"u"&&o instanceof ShadowRoot&&(o=o.host);var r=GS(e,o);if(r){var l=VS(e,o),n=l[1],s=l[2];if(n>s)return!0}o=o.parentNode}while(o&&o!==a.body);return!1},XA=function(e){var t=e.scrollTop,a=e.scrollHeight,o=e.clientHeight;return[t,a,o]},QA=function(e){var t=e.scrollLeft,a=e.scrollWidth,o=e.clientWidth;return[t,a,o]},GS=function(e,t){return e==="v"?VA(t):jA(t)},VS=function(e,t){return e==="v"?XA(t):QA(t)},WA=function(e,t){return e==="h"&&t==="rtl"?-1:1},jS=function(e,t,a,o,r){var l=WA(e,window.getComputedStyle(t).direction),n=l*o,s=a.target,u=t.contains(s),i=!1,c=n>0,d=0,p=0;do{if(!s)break;var g=VS(e,s),S=g[0],v=g[1],x=g[2],f=v-x-l*S;(S||f)&&GS(e,s)&&(d+=f,p+=S);var m=s.parentNode;s=m&&m.nodeType===Node.DOCUMENT_FRAGMENT_NODE?m.host:m}while(!u&&s!==document.body||u&&(t.contains(s)||t===s));return(c&&(r&&Math.abs(d)<1||!r&&n>d)||!c&&(r&&Math.abs(p)<1||!r&&-n>p))&&(i=!0),i};var wc=function(e){return"changedTouches"in e?[e.changedTouches[0].clientX,e.changedTouches[0].clientY]:[0,0]},XS=function(e){return[e.deltaX,e.deltaY]},QS=function(e){return e&&"current"in e?e.current:e},YA=function(e,t){return e[0]===t[0]&&e[1]===t[1]},KA=function(e){return`
  .block-interactivity-`.concat(e,` {pointer-events: none;}
  .allow-interactivity-`).concat(e,` {pointer-events: all;}
`)},ZA=0,cn=[];function WS(e){var t=_e.useRef([]),a=_e.useRef([0,0]),o=_e.useRef(),r=_e.useState(ZA++)[0],l=_e.useState(eu)[0],n=_e.useRef(e);_e.useEffect(function(){n.current=e},[e]),_e.useEffect(function(){if(e.inert){document.body.classList.add("block-interactivity-".concat(r));var v=MS([e.lockRef.current],(e.shards||[]).map(QS),!0).filter(Boolean);return v.forEach(function(x){return x.classList.add("allow-interactivity-".concat(r))}),function(){document.body.classList.remove("block-interactivity-".concat(r)),v.forEach(function(x){return x.classList.remove("allow-interactivity-".concat(r))})}}},[e.inert,e.lockRef.current,e.shards]);var s=_e.useCallback(function(v,x){if("touches"in v&&v.touches.length===2||v.type==="wheel"&&v.ctrlKey)return!n.current.allowPinchZoom;var f=wc(v),m=a.current,h="deltaX"in v?v.deltaX:m[0]-f[0],b="deltaY"in v?v.deltaY:m[1]-f[1],y,A=v.target,C=Math.abs(h)>Math.abs(b)?"h":"v";if("touches"in v&&C==="h"&&A.type==="range")return!1;var I=window.getSelection(),O=I&&I.anchorNode,D=O?O===A||O.contains(A):!1;if(D)return!1;var P=Gp(C,A);if(!P)return!0;if(P?y=C:(y=C==="v"?"h":"v",P=Gp(C,A)),!P)return!1;if(!o.current&&"changedTouches"in v&&(h||b)&&(o.current=y),!y)return!0;var le=o.current||y;return jS(le,x,v,le==="h"?h:b,!0)},[]),u=_e.useCallback(function(v){var x=v;if(!(!cn.length||cn[cn.length-1]!==l)){var f="deltaY"in x?XS(x):wc(x),m=t.current.filter(function(y){return y.name===x.type&&(y.target===x.target||x.target===y.shadowParent)&&YA(y.delta,f)})[0];if(m&&m.should){x.cancelable&&x.preventDefault();return}if(!m){var h=(n.current.shards||[]).map(QS).filter(Boolean).filter(function(y){return y.contains(x.target)}),b=h.length>0?s(x,h[0]):!n.current.noIsolation;b&&x.cancelable&&x.preventDefault()}}},[]),i=_e.useCallback(function(v,x,f,m){var h={name:v,delta:x,target:f,should:m,shadowParent:JA(f)};t.current.push(h),setTimeout(function(){t.current=t.current.filter(function(b){return b!==h})},1)},[]),c=_e.useCallback(function(v){a.current=wc(v),o.current=void 0},[]),d=_e.useCallback(function(v){i(v.type,XS(v),v.target,s(v,e.lockRef.current))},[]),p=_e.useCallback(function(v){i(v.type,wc(v),v.target,s(v,e.lockRef.current))},[]);_e.useEffect(function(){return cn.push(l),e.setCallbacks({onScrollCapture:d,onWheelCapture:d,onTouchMoveCapture:p}),document.addEventListener("wheel",u,Yr),document.addEventListener("touchmove",u,Yr),document.addEventListener("touchstart",c,Yr),function(){cn=cn.filter(function(v){return v!==l}),document.removeEventListener("wheel",u,Yr),document.removeEventListener("touchmove",u,Yr),document.removeEventListener("touchstart",c,Yr)}},[]);var g=e.removeScrollBar,S=e.inert;return _e.createElement(_e.Fragment,null,S?_e.createElement(l,{styles:KA(r)}):null,g?_e.createElement(Hp,{noRelative:e.noRelative,gapMode:e.gapMode}):null)}function JA(e){for(var t=null;e!==null;)e instanceof ShadowRoot&&(t=e.host,e=e.host),e=e.parentNode;return t}var YS=Pp(Ic,WS);var KS=Rc.forwardRef(function(e,t){return Rc.createElement($s,ta({},e,{ref:t,sideCar:YS}))});KS.classNames=$s.classNames;var Vp=KS;var $A=function(e){if(typeof document>"u")return null;var t=Array.isArray(e)?e[0]:e;return t.ownerDocument.body},dn=new WeakMap,Ac=new WeakMap,Tc={},jp=0,ZS=function(e){return e&&(e.host||ZS(e.parentNode))},e2=function(e,t){return t.map(function(a){if(e.contains(a))return a;var o=ZS(a);return o&&e.contains(o)?o:(console.error("aria-hidden",a,"in not contained inside",e,". Doing nothing"),null)}).filter(function(a){return!!a})},t2=function(e,t,a,o){var r=e2(t,Array.isArray(e)?e:[e]);Tc[a]||(Tc[a]=new WeakMap);var l=Tc[a],n=[],s=new Set,u=new Set(r),i=function(d){!d||s.has(d)||(s.add(d),i(d.parentNode))};r.forEach(i);var c=function(d){!d||u.has(d)||Array.prototype.forEach.call(d.children,function(p){if(s.has(p))c(p);else try{var g=p.getAttribute(o),S=g!==null&&g!=="false",v=(dn.get(p)||0)+1,x=(l.get(p)||0)+1;dn.set(p,v),l.set(p,x),n.push(p),v===1&&S&&Ac.set(p,!0),x===1&&p.setAttribute(a,"true"),S||p.setAttribute(o,"true")}catch(f){console.error("aria-hidden: cannot operate on ",p,f)}})};return c(t),s.clear(),jp++,function(){n.forEach(function(d){var p=dn.get(d)-1,g=l.get(d)-1;dn.set(d,p),l.set(d,g),p||(Ac.has(d)||d.removeAttribute(o),Ac.delete(d)),g||d.removeAttribute(a)}),jp--,jp||(dn=new WeakMap,dn=new WeakMap,Ac=new WeakMap,Tc={})}},JS=function(e,t,a){a===void 0&&(a="data-aria-hidden");var o=Array.from(Array.isArray(e)?e:[e]),r=t||$A(e);return r?(o.push.apply(o,Array.from(r.querySelectorAll("[aria-live], script"))),t2(o,r,a,"aria-hidden")):function(){return null}};var mt=E(J(),1);var Ec=E(re(),1);function $S(e){let t=a2(e),a=mt.forwardRef((o,r)=>{let{children:l,...n}=o,s=mt.Children.toArray(l),u=s.find(r2);if(u){let i=u.props.children,c=s.map(d=>d===u?mt.Children.count(i)>1?mt.Children.only(null):mt.isValidElement(i)?i.props.children:null:d);return(0,Ec.jsx)(t,{...n,ref:r,children:mt.isValidElement(i)?mt.cloneElement(i,void 0,c):null})}return(0,Ec.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function a2(e){let t=mt.forwardRef((a,o)=>{let{children:r,...l}=a;if(mt.isValidElement(r)){let n=n2(r),s=l2(l,r.props);return r.type!==mt.Fragment&&(s.ref=o?Ur(o,n):n),mt.cloneElement(r,s)}return mt.Children.count(r)>1?mt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var o2=Symbol("radix.slottable");function r2(e){return mt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===o2}function l2(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function n2(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var Ee=E(re(),1),Mc="Dialog",[e0,lU]=nS(Mc),[s2,Ha]=e0(Mc),t0=e=>{let{__scopeDialog:t,children:a,open:o,defaultOpen:r,onOpenChange:l,modal:n=!0}=e,s=Pe.useRef(null),u=Pe.useRef(null),[i,c]=uS({prop:o,defaultProp:r??!1,onChange:l,caller:Mc});return(0,Ee.jsx)(s2,{scope:t,triggerRef:s,contentRef:u,contentId:kc(),titleId:kc(),descriptionId:kc(),open:i,onOpenChange:c,onOpenToggle:Pe.useCallback(()=>c(d=>!d),[c]),modal:n,children:a})};t0.displayName=Mc;var a0="DialogTrigger",u2=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Ha(a0,a),l=Ua(t,r.triggerRef);return(0,Ee.jsx)(pa.button,{type:"button","aria-haspopup":"dialog","aria-expanded":r.open,"aria-controls":r.contentId,"data-state":Wp(r.open),...o,ref:l,onClick:Ja(e.onClick,r.onOpenToggle)})});u2.displayName=a0;var Xp="DialogPortal",[i2,o0]=e0(Xp,{forceMount:void 0}),r0=e=>{let{__scopeDialog:t,forceMount:a,children:o,container:r}=e,l=Ha(Xp,t);return(0,Ee.jsx)(i2,{scope:t,forceMount:a,children:Pe.Children.map(o,n=>(0,Ee.jsx)(Js,{present:a||l.open,children:(0,Ee.jsx)(Tp,{asChild:!0,container:r,children:n})}))})};r0.displayName=Xp;var Dc="DialogOverlay",l0=Pe.forwardRef((e,t)=>{let a=o0(Dc,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=Ha(Dc,e.__scopeDialog);return l.modal?(0,Ee.jsx)(Js,{present:o||l.open,children:(0,Ee.jsx)(d2,{...r,ref:t})}):null});l0.displayName=Dc;var c2=$S("DialogOverlay.RemoveScroll"),d2=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Ha(Dc,a);return(0,Ee.jsx)(Vp,{as:c2,allowPinchZoom:!0,shards:[r.contentRef],children:(0,Ee.jsx)(pa.div,{"data-state":Wp(r.open),...o,ref:t,style:{pointerEvents:"auto",...o.style}})})}),Kr="DialogContent",n0=Pe.forwardRef((e,t)=>{let a=o0(Kr,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=Ha(Kr,e.__scopeDialog);return(0,Ee.jsx)(Js,{present:o||l.open,children:l.modal?(0,Ee.jsx)(f2,{...r,ref:t}):(0,Ee.jsx)(m2,{...r,ref:t})})});n0.displayName=Kr;var f2=Pe.forwardRef((e,t)=>{let a=Ha(Kr,e.__scopeDialog),o=Pe.useRef(null),r=Ua(t,a.contentRef,o);return Pe.useEffect(()=>{let l=o.current;if(l)return JS(l)},[]),(0,Ee.jsx)(s0,{...e,ref:r,trapFocus:a.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:Ja(e.onCloseAutoFocus,l=>{l.preventDefault(),a.triggerRef.current?.focus()}),onPointerDownOutside:Ja(e.onPointerDownOutside,l=>{let n=l.detail.originalEvent,s=n.button===0&&n.ctrlKey===!0;(n.button===2||s)&&l.preventDefault()}),onFocusOutside:Ja(e.onFocusOutside,l=>l.preventDefault())})}),m2=Pe.forwardRef((e,t)=>{let a=Ha(Kr,e.__scopeDialog),o=Pe.useRef(!1),r=Pe.useRef(!1);return(0,Ee.jsx)(s0,{...e,ref:t,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:l=>{e.onCloseAutoFocus?.(l),l.defaultPrevented||(o.current||a.triggerRef.current?.focus(),l.preventDefault()),o.current=!1,r.current=!1},onInteractOutside:l=>{e.onInteractOutside?.(l),l.defaultPrevented||(o.current=!0,l.detail.originalEvent.type==="pointerdown"&&(r.current=!0));let n=l.target;a.triggerRef.current?.contains(n)&&l.preventDefault(),l.detail.originalEvent.type==="focusin"&&r.current&&l.preventDefault()}})}),s0=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,trapFocus:o,onOpenAutoFocus:r,onCloseAutoFocus:l,...n}=e,s=Ha(Kr,a),u=Pe.useRef(null),i=Ua(t,u);return DS(),(0,Ee.jsxs)(Ee.Fragment,{children:[(0,Ee.jsx)(Ap,{asChild:!0,loop:!0,trapped:o,onMountAutoFocus:r,onUnmountAutoFocus:l,children:(0,Ee.jsx)(Ip,{role:"dialog",id:s.contentId,"aria-describedby":s.descriptionId,"aria-labelledby":s.titleId,"data-state":Wp(s.open),...n,ref:i,onDismiss:()=>s.onOpenChange(!1)})}),(0,Ee.jsxs)(Ee.Fragment,{children:[(0,Ee.jsx)(p2,{titleId:s.titleId}),(0,Ee.jsx)(g2,{contentRef:u,descriptionId:s.descriptionId})]})]})}),Qp="DialogTitle",u0=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Ha(Qp,a);return(0,Ee.jsx)(pa.h2,{id:r.titleId,...o,ref:t})});u0.displayName=Qp;var i0="DialogDescription",c0=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Ha(i0,a);return(0,Ee.jsx)(pa.p,{id:r.descriptionId,...o,ref:t})});c0.displayName=i0;var d0="DialogClose",f0=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Ha(d0,a);return(0,Ee.jsx)(pa.button,{type:"button",...o,ref:t,onClick:Ja(e.onClick,()=>r.onOpenChange(!1))})});f0.displayName=d0;function Wp(e){return e?"open":"closed"}var m0="DialogTitleWarning",[nU,p0]=lS(m0,{contentName:Kr,titleName:Qp,docsSlug:"dialog"}),p2=({titleId:e})=>{let t=p0(m0),a=`\`${t.contentName}\` requires a \`${t.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${t.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${t.docsSlug}`;return Pe.useEffect(()=>{e&&(document.getElementById(e)||console.error(a))},[a,e]),null},h2="DialogDescriptionWarning",g2=({contentRef:e,descriptionId:t})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${p0(h2).contentName}}.`;return Pe.useEffect(()=>{let r=e.current?.getAttribute("aria-describedby");t&&r&&(document.getElementById(t)||console.warn(o))},[o,e,t]),null},h0=t0;var g0=r0,k0=l0,v0=n0,y0=u0,b0=c0,x0=f0;var Vt=E(re(),1);function fn({...e}){return(0,Vt.jsx)(h0,{"data-slot":"dialog",...e})}function v2({...e}){let t=Zr.useContext(Cs);return t?(0,Vt.jsx)(g0,{"data-slot":"dialog-portal",container:t,...e}):null}function y2({children:e}){let t=Zr.useContext(Cs),[a,o]=Zr.useState(!1);return Zr.useEffect(()=>o(!0),[]),a&&t?(0,S0.createPortal)(e,t):null}function b2({className:e,...t}){return(0,Vt.jsx)(k0,{"data-slot":"dialog-overlay",className:nt("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",e),...t})}function mn({className:e,children:t,showCloseButton:a=!0,singleContainer:o=!1,...r}){return(0,Vt.jsxs)(o?y2:v2,{"data-slot":"dialog-portal",children:[(0,Vt.jsx)(b2,{}),(0,Vt.jsxs)(v0,{"data-slot":"dialog-content",className:nt("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",e),...r,children:[t,a&&(0,Vt.jsxs)(x0,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Vt.jsx)(Gr,{}),(0,Vt.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function L0({className:e,...t}){return(0,Vt.jsx)("div",{"data-slot":"dialog-header",className:nt("flex flex-col gap-2 text-center sm:text-left",e),...t})}function Oc({className:e,...t}){return(0,Vt.jsx)("div",{"data-slot":"dialog-footer",className:nt("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",e),...t})}function pn({className:e,...t}){return(0,Vt.jsx)(y0,{"data-slot":"dialog-title",className:nt("text-lg leading-none font-semibold",e),...t})}function hn({className:e,...t}){return(0,Vt.jsx)(b0,{"data-slot":"dialog-description",className:nt("text-muted-foreground text-sm",e),...t})}var ue=E(re(),1),Yp="image/jpeg,image/png,image/webp",x2={camera:"\u62CD\u7167\u5165\u53E3",album:"\u76F8\u518C\u6216\u6587\u4EF6",paste:"\u526A\u8D34\u677F",drop:"\u62D6\u653E"};function S2(e){let t=e;return t?.response?.status===400&&t.response.data?.detail==="Bad Request"?"\u7167\u7247\u8BF7\u6C42\u683C\u5F0F\u672A\u88AB\u63A5\u6536\uFF0C\u8BF7\u91CD\u65B0\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||[502,504].includes(t?.response?.status||0)?"\u6682\u672A\u6536\u5230\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u70B9\u51FB\u91CD\u8BD5\u4E0A\u4F20\u3002":gt(e)}function w0({target:e,name:t,photos:a=[],canUpload:o,onBusy:r,onPhotoSaved:l,children:n}){let s=(0,bt.useRef)(null),u=(0,bt.useRef)(null),i=(0,bt.useRef)(null),[c,d]=(0,bt.useState)(!1),[p,g]=(0,bt.useState)(!1),[S,v]=(0,bt.useState)([]),[x,f]=(0,bt.useState)(""),[m,h]=(0,bt.useState)(""),[b,y]=(0,bt.useState)(null),A=a.length>=6,C=A?`\u5DF2\u8FBE\u5230\u6BCF\u6761 ${6} \u5F20\u7167\u7247\u4E0A\u9650`:void 0,I=!o||c||A||S.length>0;(0,bt.useEffect)(()=>()=>i.current?.abort(),[]);async function O(_){if(!o||i.current||!_.length)return;let H=new AbortController;i.current=H,d(!0),f(""),h(""),v([]),r(!0);let Y=0;try{for(;Y<_.length;Y++){let K=_[Y],He=await Hx(e,K.file,K.source,K.id,H.signal);l(e,He)}h(`\u5DF2\u4FDD\u5B58 ${_.length} \u5F20`)}catch(K){H.signal.aborted||(v(_.slice(Y)),f(`${_[Y].file.name}\uFF1A${S2(K)}`))}finally{i.current=null,d(!1),r(!1)}}function D(_,H){if(!_.length||I||i.current)return;if(h(""),_.length+a.length>6){f(`\u6BCF\u6761\u8BB0\u5F55\u6700\u591A ${6} \u5F20\uFF0C\u8FD8\u53EF\u6DFB\u52A0 ${6-a.length} \u5F20\u3002`);return}let Y=_.find(K=>!Yp.split(",").includes(K.type)||!K.size||K.size>10485760);if(Y){f(`${Y.name}\uFF1A\u8BF7\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247\uFF0C\u6BCF\u5F20\u4E0D\u8D85\u8FC7 ${10485760/1024/1024} MB\u3002`);return}O(_.map(K=>({file:K,source:H,id:za()})))}function P(_){if(!_.currentTarget.contains(_.target))return;let H=Array.from(_.clipboardData.files),Y=H.length?H:Array.from(_.clipboardData.items).filter(K=>K.kind==="file").map(K=>K.getAsFile()).filter(K=>K!==null);Y.length&&!I&&(_.preventDefault(),D(Y,"paste"))}function le(_){_.dataTransfer.types.includes("Files")&&(_.preventDefault(),g(!1),_.currentTarget.contains(_.target)&&D(Array.from(_.dataTransfer.files),"drop"))}return(0,ue.jsxs)("article",{className:`stocktake-row stocktake-photo-row${p?" is-dragging":""}`,"aria-label":`${t}\u76D8\u70B9`,tabIndex:o?0:void 0,onPaste:P,onDrop:le,onDragOver:_=>{!_.dataTransfer.types.includes("Files")||!_.currentTarget.contains(_.target)||(_.preventDefault(),_.dataTransfer.dropEffect=I?"none":"copy",I||g(!0))},onDragLeave:_=>{(!(_.relatedTarget instanceof Node)||!_.currentTarget.contains(_.relatedTarget))&&g(!1)},children:[n(o&&(0,ue.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247\u4E0A\u4F20`,title:C,children:[(0,ue.jsx)("input",{ref:s,type:"file",hidden:!0,accept:Yp,capture:"environment",disabled:I,"aria-label":`\u62CD\u6444${t}\u6838\u9A8C\u7167\u7247`,onChange:_=>{let H=Array.from(_.target.files||[]);_.target.value="",D(H,"camera")}}),(0,ue.jsx)("input",{ref:u,type:"file",hidden:!0,accept:Yp,multiple:!0,disabled:I,"aria-label":`\u9009\u62E9${t}\u6838\u9A8C\u7167\u7247`,onChange:_=>{let H=Array.from(_.target.files||[]);_.target.value="",D(H,"album")}}),S.length>0?(0,ue.jsxs)(ue.Fragment,{children:[(0,ue.jsx)($,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u91CD\u8BD5\u4E0A\u4F20",title:"\u91CD\u8BD5\u4E0A\u4F20",onClick:()=>void O(S),children:(0,ue.jsx)(Ws,{})}),(0,ue.jsx)($,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u53D6\u6D88\u91CD\u8BD5",title:"\u53D6\u6D88\u91CD\u8BD5",onClick:()=>{v([]),f("")},children:(0,ue.jsx)(Gr,{})})]}):(0,ue.jsxs)(ue.Fragment,{children:[(0,ue.jsx)($,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u62CD\u7167","aria-description":C,title:C||"\u62CD\u6444\u6838\u9A8C\u7167\u7247",disabled:I,onClick:()=>s.current?.click(),children:c?(0,ue.jsx)(Gt,{className:"animate-spin","aria-hidden":"true"}):(0,ue.jsx)(Fs,{"aria-hidden":"true"})}),(0,ue.jsx)($,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u9009\u62E9\u76F8\u518C","aria-description":C,title:C||"\u4ECE\u76F8\u518C\u6216\u6587\u4EF6\u9009\u62E9\u7167\u7247",disabled:I,onClick:()=>u.current?.click(),children:(0,ue.jsx)(js,{"aria-hidden":"true"})})]}),(0,ue.jsx)("span",{role:"status",className:"sr-only",children:c?"\u4FDD\u5B58\u7167\u7247\u4E2D":m})]}),a.length>0&&(0,ue.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247`,children:a.map((_,H)=>(0,ue.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`\u67E5\u770B${t}\u7B2C ${H+1} \u5F20\u6838\u9A8C\u7167\u7247`,onClick:()=>y(_),children:[(0,ue.jsx)(I0,{url:kp(e,_.id,"thumbnail"),thumbnail:!0}),H===0&&a.length>1&&(0,ue.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:a.length})]},_.id))})),x&&(0,ue.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:x}),b&&(0,ue.jsx)(fn,{open:!0,onOpenChange:_=>{_||y(null)},children:(0,ue.jsxs)(mn,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,ue.jsxs)(L0,{children:[(0,ue.jsxs)(pn,{children:[t," \xB7 \u6838\u9A8C\u7167\u7247"]}),(0,ue.jsxs)(hn,{children:[x2[b.source]," \xB7 ",b.uploadedBy," \xB7 \u767B\u8BB0\u4E8E ",new Date(b.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,ue.jsx)(I0,{url:kp(e,b.id,"original")})]})})]})}function I0({url:e,thumbnail:t=!1}){let a=(0,bt.useContext)(Ls)?.stocktakeImpersonating,[o,r]=(0,bt.useState)(!1),[l,n]=(0,bt.useState)();if((0,bt.useEffect)(()=>{if(!a||o)return;let u=new AbortController,i="";return Ft.get(e,{responseType:"blob",signal:u.signal}).then(({data:c})=>{u.signal.aborted||(i=URL.createObjectURL(c),n({url:e,src:i}))}).catch(()=>{u.signal.aborted||r(!0)}),()=>{u.abort(),i&&URL.revokeObjectURL(i)}},[o,a,e]),o)return t?(0,ue.jsx)(Vs,{"aria-hidden":"true"}):(0,ue.jsxs)("div",{className:"stocktake-evidence-status",children:["\u7167\u7247\u52A0\u8F7D\u5931\u8D25 ",(0,ue.jsx)($,{variant:"outline",onClick:()=>{n(void 0),r(!1)},children:"\u91CD\u65B0\u52A0\u8F7D"})]});let s=a?l?.url===e?l.src:"":e;return s?(0,ue.jsx)("img",{src:s,alt:t?"":"\u5E26\u6C34\u5370\u7684\u76D8\u70B9\u6838\u9A8C\u7167\u7247",loading:t?"lazy":void 0,decoding:"async",onError:()=>r(!0),className:t?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,ue.jsx)(Gt,{className:"animate-spin","aria-label":"\u6B63\u5728\u8BFB\u53D6\u7167\u7247"})}var X=E(re(),1),R0=(0,ut.memo)(function({line:t,month:a,scope:o="sample",readOnly:r,syncState:l,syncWorkerEnabled:n,searchPeople:s,onSaved:u,onPhotoSaved:i,onBusy:c,drafts:d}){let p=l??rS(t),g=tr(),S=Za(g,"update",t.inventory),v=Za(g,"confirm",t.inventory),x=`${o}:${a}:${t.inventory.building}:${t.inventory.recordId}`,f=(0,ut.useId)(),m=t.status==="confirmed"||r||!S&&!v?void 0:d.get(x),h=t.inventory.unit,b=m&&!m.retry&&bh(t,m)?{...m,baseVersion:t.version,quantityUnit:h,quantity:""}:m,[y,A]=(0,ut.useState)(b?.quantity??(t.actualQuantity===null?"":String(t.actualQuantity))),[C,I]=(0,ut.useState)(b?b.person:t.confirmer),[O,D]=(0,ut.useState)(!1),[P,le]=(0,ut.useState)(b?.note??t.note),[,_]=(0,ut.useState)(0),[H,Y]=(0,ut.useState)(b?.retry?"error":"ready"),[K,He]=(0,ut.useState)(null),[z,Fe]=(0,ut.useState)(b?.retry?"\u4E0A\u6B21\u4FDD\u5B58\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5\u3002":""),Le=pu(t,{quantity:y,person:C,note:P}),W=(0,ut.useRef)(!1),ae=(0,ut.useRef)(b?.retry??null),[pe,xe]=(0,ut.useState)(t.version);pe!==t.version&&(xe(t.version),!b&&!ae.current&&(A(t.actualQuantity===null?"":String(t.actualQuantity)),I(t.confirmer),le(t.note))),(0,ut.useEffect)(()=>{if(r||!S&&!v)return;if(!Le&&!ae.current){d.delete(x);return}d.set(x,{baseVersion:b?.baseVersion??t.version,quantityUnit:ae.current?b?.quantityUnit:h,quantity:y,person:C,note:P,dirty:Le,retry:ae.current});let he=d instanceof $e?d.issue(x):"";he&&(Fe(he),Y("error"))},[d,x,y,C,P,Le,h,r,S,v]),(0,ut.useEffect)(()=>{t.status==="confirmed"&&(A(String(t.actualQuantity)),I(t.confirmer),le(t.note),d instanceof $e?d.clearConfirmed(x):d.delete(x))},[t.status,t.actualQuantity,t.confirmer,t.note,d,x]);let te=!!ae.current,F;try{F=ae.current?JSON.parse(ae.current.signature)[0]:void 0}catch{}let j=d instanceof $e?d.issue(x):"",Me=o==="review"&&d instanceof $e&&!!d.readTask(`bulk:review:${a}:${t.inventory.building}`),Tt=b?.baseVersion!==void 0&&b.baseVersion!==t.version&&!te,Et=O||!!Me||r||!S&&!v||t.status==="confirmed"||H==="submitting"||d instanceof $e&&d.recoveryBlocked(x)||Tt,xt=!r&&(S||v)&&!Me&&!te&&H!=="submitting"&&!(d instanceof $e&&d.recoveryBlocked(x)),Ce=!!Me||te||Tt||!!j||r||!S&&!v||t.status==="confirmed"||H==="submitting",ht=y.trim()&&Number.isFinite(Number(y))?Math.round((Number(y)-t.inventory.quantity)*1e3)/1e3:null,jt=()=>{Y("ready"),Fe("")};async function ie(he){if(W.current||Et||ae.current&&F!==he)return;let Dt=!!ae.current;if(he==="confirm"?!v:!S)return;let ge;try{if(ge=ae.current?ae.current.request.actualQuantity:Sh(y),he==="confirm"&&!ae.current){if(ge===null)throw new Error("\u8BF7\u586B\u5199\u5B9E\u9645\u6570\u91CF");if(!C)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");if(ht!==0&&!P.trim())throw new Error("\u8BF7\u586B\u5199\u5DEE\u5F02\u8BF4\u660E")}}catch(ke){Y("error"),Fe(gt(ke));return}let Da={scope:o,month:a,building:t.inventory.building,recordId:t.inventory.recordId,expectedVersion:t.version,...he==="confirm"?{expectedBookQuantity:t.inventory.quantity}:{},actualQuantity:ge,confirmer:C,note:P};ae.current=tS(he,Da,ae.current,()=>za()),d.set(x,{quantityUnit:Dt?b?.quantityUnit:h,quantity:y,person:C,note:P,dirty:Le,retry:ae.current});try{d instanceof $e&&d.assertSaved(x)}catch(ke){Dt||(ae.current=null,d.set(x,{baseVersion:t.version,quantityUnit:h,quantity:y,person:C,note:P,dirty:Le,retry:null})),Y("error"),Fe(gt(ke));return}W.current=!0,Y("submitting"),He(he),Fe(""),c(t.inventory.recordId,!0);try{let ke=await Kx(he,ae.current.request);ae.current=null,aS(d,x,ke.line,{quantity:ke.line.inventory.unit===h?y:"",person:C,note:P}),u(ke.line,ke.sheetVersion);let Mt=d instanceof $e?d.issue(x):"";Fe(Mt),Y(Mt?"error":"success")}catch(ke){let Mt=ke?.response?.status;!Dt&&Mt&&[400,403,404,409,422].includes(Mt)&&(ae.current=null,d.set(x,{baseVersion:t.version,quantityUnit:h,quantity:y,person:C,note:P,dirty:Le,retry:null})),Y("error"),Fe(gt(ke))}finally{W.current=!1,He(null),c(t.inventory.recordId,!1)}}let G=(he,Dt)=>(0,X.jsxs)(X.Fragment,{children:[(0,X.jsxs)("div",{className:"stocktake-item",children:[(0,X.jsx)("strong",{title:t.inventory.name,children:t.inventory.name}),(0,X.jsx)("small",{children:[t.inventory.sku,t.inventory.specification,t.inventory.specialty||"\u672A\u586B\u4E13\u4E1A"].filter(Boolean).join(" \xB7 ")}),(0,X.jsx)("span",{className:"stocktake-mobile-location",children:t.inventory.location}),Dt]}),(0,X.jsx)("span",{className:"stocktake-location",children:t.inventory.location||"\u2014"}),(0,X.jsx)("div",{className:"stocktake-reasons",children:t.reasons.map(ge=>(0,X.jsx)(Xr,{variant:"outline",className:ge==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:ge==="random"?"\u62BD\u67E5":"\u53D8\u52A8"},ge))}),(0,X.jsxs)("div",{className:"stocktake-number",children:[(0,X.jsx)("span",{className:"stocktake-mobile-label",children:"\u53F0\u8D26"}),t.inventory.quantity,(0,X.jsx)("small",{children:t.inventory.unit})]}),(0,X.jsxs)("div",{className:"stocktake-actual",children:[(0,X.jsxs)("label",{children:[(0,X.jsx)("span",{className:"stocktake-mobile-label",children:"\u5B9E\u76D8"}),t.quantityReviewRequired&&(0,X.jsxs)("small",{children:["\u5355\u4F4D\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u6309",h||"\u65B0\u5355\u4F4D","\u91CD\u65B0\u586B\u5199\u6570\u91CF"]}),(0,X.jsx)(Na,{"aria-label":`${t.inventory.name}\u5B9E\u9645\u6570\u91CF`,inputMode:"decimal",value:y,placeholder:"\u6570\u91CF",disabled:Ce,onChange:ge=>{A(ge.target.value),jt()}})]}),he]}),(0,X.jsxs)("div",{className:`stocktake-number ${ht?"stocktake-difference":""}`,children:[(0,X.jsx)("span",{className:"stocktake-mobile-label",children:"\u5DEE\u5F02"}),ht===null?"\u2014":ht>0?`+${ht}`:ht]}),(0,X.jsxs)("div",{className:"stocktake-confirmer",children:[(0,X.jsx)("span",{className:"stocktake-mobile-label",children:"\u786E\u8BA4\u4EBA"}),t.status==="confirmed"?(0,X.jsxs)("span",{children:[t.confirmer?.name,(0,X.jsx)("small",{className:"stocktake-confirmed-time",children:t.confirmedAt?new Date(t.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,X.jsx)(gc,{label:`${t.inventory.name}\u786E\u8BA4\u4EBA`,value:C,disabled:Ce,search:s,onChange:ge=>{I(ge),jt()}})]}),(0,X.jsx)("div",{className:"stocktake-row-actions",children:t.status==="confirmed"?n&&p==="error"?(0,X.jsx)(Xr,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"\u5DF2\u786E\u8BA4 \xB7 \u7ED3\u679C\u5F85\u6838\u5BF9"}):n&&(p==="pending"||p==="syncing")?(0,X.jsx)(Xr,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"\u5DF2\u786E\u8BA4 \xB7 \u540E\u53F0\u540C\u6B65\u4E2D"}):(0,X.jsx)(Xr,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"\u5DF2\u786E\u8BA4"}):(0,X.jsxs)(X.Fragment,{children:[S&&(0,X.jsx)($,{size:"sm",variant:"ghost",disabled:Et||!S||te&&F!=="draft",onClick:()=>void ie("draft"),children:H==="submitting"&&K==="draft"?"\u6682\u5B58\u4E2D":te&&F==="draft"?"\u6838\u5BF9\u539F\u6682\u5B58":"\u6682\u5B58"}),v&&(0,X.jsx)($,{size:"sm",disabled:Et||!v||te&&F!=="confirm",onClick:()=>void ie("confirm"),children:H==="submitting"&&K==="confirm"?"\u786E\u8BA4\u4E2D":te&&F==="confirm"?"\u6838\u5BF9\u539F\u786E\u8BA4":"\u786E\u8BA4"})]})}),(P.length>0||ht!==null&&ht!==0)&&(0,X.jsxs)("label",{className:"stocktake-line-note",children:[(0,X.jsx)("span",{children:"\u5DEE\u5F02\u8BF4\u660E"}),(0,X.jsx)(Na,{"aria-label":`${t.inventory.name}\u5DEE\u5F02\u8BF4\u660E`,value:P,disabled:Ce,maxLength:1e3,onChange:ge=>{le(ge.target.value),jt()}})]}),Me&&(0,X.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"\u672C\u697C\u6279\u91CF\u8BF7\u6C42\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u6253\u5F00\u6279\u91CF\u786E\u8BA4\u67E5\u8BE2\u539F\u4EFB\u52A1\u3002"}),te&&F==="refresh-line"&&(0,X.jsx)($,{size:"sm",variant:"outline",disabled:Et||!S,onClick:()=>void ie("refresh-line"),children:"\u6838\u5BF9\u539F\u53F0\u8D26\u5237\u65B0"}),j&&(0,X.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[j,d instanceof $e&&d.canDiscardObsoleteDraft(x)&&(0,X.jsx)($,{size:"sm",variant:"outline",disabled:r||!S&&!v||!!Me||te||H==="submitting",onClick:()=>{if(!(r||!S&&!v||Me||te||H==="submitting")){if(!d.discardObsoleteDraft(x)){Fe("\u65E7\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),Y("error");return}A(t.actualQuantity===null?"":String(t.actualQuantity)),I(t.confirmer),le(t.note),Fe(""),Y("ready"),_(ge=>ge+1)}},children:"\u653E\u5F03\u65E7\u8349\u7A3F\uFF0C\u91CD\u65B0\u6838\u5BF9"})]}),Tt&&(0,X.jsxs)("div",{role:"alert",children:["\u670D\u52A1\u5668\u76D8\u70B9\u6570\u636E\u5DF2\u66F4\u65B0\uFF0C\u539F\u8349\u7A3F\u5DF2\u4FDD\u7559\u3002",(0,X.jsx)($,{variant:"outline",size:"sm",disabled:!xt,onClick:()=>{if(!oS(d,x,xt)){Fe("\u539F\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),Y("error");return}A(t.actualQuantity===null?"":String(t.actualQuantity)),I(t.confirmer),le(t.note),Fe(""),Y("ready")},children:"\u4F7F\u7528\u670D\u52A1\u5668\u6700\u65B0\u6570\u636E"})]}),(Le||H==="error"||H==="success")&&t.status!=="confirmed"&&(0,X.jsx)("div",{className:"stocktake-line-feedback",role:H==="error"?"alert":"status",children:H==="error"?(0,X.jsxs)(X.Fragment,{children:[(0,X.jsx)("span",{children:z}),S&&!te&&z.includes("\u5E93\u5B58\u5DF2\u53D8\u5316")&&(0,X.jsx)($,{size:"sm",variant:"outline",onClick:()=>void ie("refresh-line"),children:"\u66F4\u65B0\u53F0\u8D26\u6570\u91CF"})]}):H==="success"&&!Le?"\u8349\u7A3F\u5DF2\u4FDD\u5B58":Le?"\u672A\u4FDD\u5B58":null})]});return(0,X.jsx)(w0,{target:{month:a,building:t.inventory.building,recordId:t.inventory.recordId,scope:o},name:t.inventory.name,photos:t.photos,canUpload:!Ce&&S,onBusy:he=>{D(he),c(`photo:${x}:${f}`,he)},onPhotoSaved:i,children:G})});var ir=E(re(),1);function A0({month:e,onChange:t,label:a,disabled:o=!1}){let r=fu();return(0,ir.jsxs)("div",{role:"group","aria-label":`${a}\u5207\u6362`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,ir.jsx)($,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0A\u4E2A\u6708`,disabled:o||e<="2000-01",onClick:()=>t(Qc(e,-1)),children:(0,ir.jsx)(Hr,{})}),(0,ir.jsx)(Na,{"aria-label":a,type:"month",value:e,min:"2000-01",max:r,disabled:o,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:l=>{let n=l.target.value;n&&mu(n,r)===n&&t(n)}}),(0,ir.jsx)($,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0B\u4E2A\u6708`,disabled:o||e>=r,onClick:()=>t(Qc(e,1)),children:(0,ir.jsx)(Fr,{})})]})}var Ea=E(J(),1);var Se=E(re(),1);function T0({open:e,onOpenChange:t,sheet:a,pending:o,currentMatches:r,profession:l,search:n,drafts:s,searchPeople:u,onSubmitting:i,onSaved:c,onAccepted:d}){let p=s instanceof $e?s:null,g=`bulk:review:${a.month}:${a.building}`,S=p?.readTask(g),v=S?.retry?.request,x=!S||!!(v&&v.month===a.month&&v.building===a.building&&v.scope==="review"&&typeof v.clientMutationId=="string"&&Array.isArray(v.lines)||!v&&S.accepted?.month===a.month&&S.accepted?.building===a.building&&typeof S.accepted?.id=="string"),[f,m]=(0,Ea.useState)(x&&v?.confirmer||null),[h,b]=(0,Ea.useState)("ready"),[y,A]=(0,Ea.useState)(""),[C,I]=(0,Ea.useState)([]),O=(0,Ea.useRef)(!1),D=(0,Ea.useRef)(x&&S?.accepted||null),P=(0,Ea.useRef)(x&&S?.retry||null),[le,_]=(0,Ea.useState)(0),H=P.current?.request,Y=!!(H||D.current),K=H?.lines.length??D.current?.count??o.length,He=tr(),z=He.specialties||[],Fe=So(He,"confirm",o),Le=l==="unassigned"?"\u672A\u586B\u4E13\u4E1A":l==="all"||l==="own"?z.join("\u3001")||"\u5168\u90E8\u4E13\u4E1A":l;(0,Ea.useEffect)(()=>{e&&(b("ready"),A(""),a.bulkTask&&["queued","running"].includes(a.bulkTask.status)?(D.current=a.bulkTask,m(a.bulkTask.confirmer||null),pe()):a.bulkTask?.confirmer&&m(a.bulkTask.confirmer))},[e]);let W=te=>`review:${a.month}:${a.building}:${te}`,ae=te=>{let F=D.current?.status==="success"?D.current.failures??[]:te.latestBulk?.failures??[],j=P.current?.request.lines.map(Me=>Me.recordId)??te.latestBulk?.recordIds??[];_(D.current?.confirmedCount??j.length-F.length);for(let Me of gh(te.lines,j,F))s.delete(W(Me));P.current=null,D.current=null,p?.deleteTask(g),c(te),I(F),b("success")};async function pe(){if(O.current)return;if(!x||p?.recoveryBlocked(g)){A(p?.issue(g)||"\u539F\u6279\u91CF\u8BF7\u6C42\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),b("error");return}let te=!!(P.current||D.current);A("");try{let F=ie=>{D.current=ie.status==="error"?null:ie,p?.saveTask(g,{retry:P.current,accepted:D.current}),b("accepted"),d?.(ie)},j=P.current?.request,Me=j?.lines??o.map(ie=>({recordId:ie.inventory.recordId,expectedVersion:ie.version})),Tt=new Map(r.map(ie=>[ie.inventory.recordId,ie.version])),Et=Me.length===Tt.size&&Me.every(ie=>Tt.get(ie.recordId)===ie.expectedVersion);if(j&&!D.current&&!Et){O.current=!0,b("accepted"),i(!0);let ie=await hc({...j,id:j.clientMutationId});if(ie.status==="error")throw new Error("\u539F\u6279\u6B21\u672A\u5B8C\u6210\uFF0C\u8BF7\u6062\u590D\u539F\u7B5B\u9009\u8303\u56F4\u540E\u91CD\u8BD5\u3002");D.current=ie}if(D.current){O.current=!0,b("accepted"),i(!0);let ie=await yp(D.current,F);ae(ie);return}if(!Et||!o.length)throw new Error("\u7B5B\u9009\u7ED3\u679C\u5DF2\u53D8\u5316\uFF0C\u8BF7\u5173\u95ED\u540E\u91CD\u65B0\u6838\u5BF9\u3002");if(!P.current&&o.some(ie=>s.get(W(ie.inventory.recordId))?.retry))throw new Error("\u8BF7\u5148\u6838\u5BF9\u539F\u5355\u6761\u76D8\u70B9\u8BF7\u6C42\uFF0C\u518D\u529E\u7406\u6279\u91CF\u786E\u8BA4");if(!Fe)throw new Error("\u5F53\u524D\u6743\u9650\u4E0D\u80FD\u786E\u8BA4\u6240\u9009\u76D8\u70B9\u6761\u76EE");if(!f)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");let xt=P.current?.request.lines||xh({...a,lines:o},s),Ce={scope:"review",month:a.month,building:a.building,expectedVersion:a.version,confirmer:f,lines:xt},ht=JSON.stringify(Ce);P.current||(P.current={signature:ht,request:{...Ce,clientMutationId:za()}}),p?.saveTask(g,{retry:P.current,accepted:D.current}),p?.assertSaved(g),O.current=!0,b("submitting"),i(!0);let jt=await Xx(P.current.request,F);ae(jt)}catch(F){let j=F?.response?.status;P.current&&!te&&!D.current&&(!O.current||j&&[400,403,404,409,422].includes(j))&&(P.current=null,p?.deleteTask(g)),A(gt(F)),b("error")}finally{O.current=!1,i(!1)}}let xe=te=>{h==="submitting"||h==="accepted"||(te&&(b("ready"),A("")),t(te))};return(0,Se.jsx)(fn,{open:e,onOpenChange:xe,children:(0,Se.jsxs)(mn,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Se.jsx)(pn,{children:h==="success"?C.length?"\u6838\u76D8\u90E8\u5206\u786E\u8BA4":"\u6838\u76D8\u5DF2\u786E\u8BA4":"\u4E00\u952E\u786E\u8BA4\u5E93\u5B58\u6838\u76D8"}),(0,Se.jsx)(hn,{className:"sr-only",children:Y?"\u6838\u5BF9\u4E0A\u6B21\u6279\u91CF\u786E\u8BA4\u7684\u7ED3\u679C":"\u786E\u8BA4\u5F53\u524D\u7B5B\u9009\u8303\u56F4\u5185\u6240\u6709\u5206\u9875\u7684\u5F85\u76D8\u6761\u76EE"}),h==="success"?C.length?(0,Se.jsxs)("div",{className:"space-y-2",children:[(0,Se.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[a.building,"\u672C\u6B21\u5DF2\u786E\u8BA4 ",le," \u9879\uFF0C",C.length," \u9879\u672A\u786E\u8BA4\uFF0C\u5DF2\u4FDD\u7559\u8349\u7A3F\u4F9B\u91CD\u8BD5\u3002"]}),(0,Se.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:C.map(te=>(0,Se.jsxs)("li",{children:[te.name,"\uFF1A",te.reason]},te.recordId))})]}):(0,Se.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[a.building,"\u5E93\u5B58\u6838\u76D8\u5DF2\u786E\u8BA4 ",le," \u9879\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"]}):(0,Se.jsxs)(Se.Fragment,{children:[(0,Se.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Se.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,Se.jsx)("strong",{children:Y?`\u539F\u6279\u6B21 ${K} \u9879`:`${K} \u9879\u5F85\u786E\u8BA4`})]}),Y?(0,Se.jsx)("p",{className:"text-sm text-slate-600",children:"\u6B63\u5728\u6838\u5BF9\u539F\u6279\u6B21\u3002\u7B5B\u9009\u8303\u56F4\u53D8\u5316\u540E\u53EA\u67E5\u8BE2\u539F\u7ED3\u679C\uFF0C\u4E0D\u63D0\u4EA4\u65B0\u8BB0\u5F55\u3002"}):(0,Se.jsxs)("div",{className:"space-y-1 text-sm text-slate-600",children:[(0,Se.jsxs)("p",{className:"break-all",children:[Le,n&&` \xB7 \u641C\u7D22\u201C${n}\u201D`]}),(0,Se.jsx)("p",{children:"\u4EC5\u786E\u8BA4\u5F53\u524D\u7B5B\u9009\u547D\u4E2D\u7684\u53EF\u529E\u7406\u5F85\u76D8\u9879\uFF0C\u5305\u542B\u5176\u4ED6\u5206\u9875\u3002\u5DF2\u76D8\u548C\u7B5B\u9009\u5916\u7684\u8BB0\u5F55\u4FDD\u6301\u4E0D\u53D8\u3002"}),(0,Se.jsx)("p",{children:"\u4FDD\u7559\u624B\u586B\u6570\u91CF\uFF0C\u7A7A\u767D\u6570\u91CF\u6309\u53F0\u8D26\u8865\u9F50\u3002"})]}),(0,Se.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,Se.jsx)("span",{children:"\u6279\u91CF\u786E\u8BA4\u4EBA"}),(0,Se.jsx)(gc,{label:"\u6279\u91CF\u786E\u8BA4\u4EBA",value:f,onChange:m,search:u,disabled:h==="submitting"||h==="accepted"||!!P.current})]}),h==="accepted"&&(0,Se.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"\u8BF7\u6C42\u5DF2\u53D7\u7406\uFF0C\u6B63\u5728\u6838\u67E5\u4EBA\u5458\u548C\u5E93\u5B58\u2026"}),y&&(0,Se.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:y})]}),(0,Se.jsxs)(Oc,{children:[(0,Se.jsx)($,{variant:"outline",disabled:h==="submitting"||h==="accepted",onClick:()=>xe(!1),children:h==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),h!=="success"&&(0,Se.jsx)($,{disabled:h==="submitting"||h==="accepted"||!Y&&!Fe||!o.length&&!D.current&&!P.current,onClick:()=>void pe(),children:h==="accepted"?"\u5904\u7406\u4E2D\u2026":h==="submitting"?"\u6B63\u5728\u63D0\u4EA4\u2026":D.current?"\u67E5\u8BE2\u5904\u7406\u7ED3\u679C":P.current?"\u6838\u5BF9\u539F\u6279\u91CF\u8BF7\u6C42":`\u786E\u8BA4\u8FD9 ${K} \u9879`})]})]})})}var cr=E(J(),1);var pt=E(re(),1);function E0({open:e,onOpenChange:t,sheet:a,onSubmitting:o,onSaved:r}){let l=fc(tr(),a),[n,s]=(0,cr.useState)("ready"),[u,i]=(0,cr.useState)(""),c=(0,cr.useRef)(!1),d=(0,cr.useRef)(null);(0,cr.useEffect)(()=>{e&&(s("ready"),i(""))},[e]);let p=a.latestBulk;async function g(){if(!(!l||c.current||!p||p.status!=="confirmed")){c.current=!0,s("submitting"),i(""),o(!0);try{(!d.current||d.current.batchId!==p.id||d.current.expectedVersion!==a.version)&&(d.current={month:a.month,building:a.building,scope:"review",expectedVersion:a.version,batchId:p.id,clientMutationId:za()}),r(await Qx(d.current)),d.current=null,s("success")}catch(S){i(gt(S)),s("error")}finally{c.current=!1,o(!1)}}}return(0,pt.jsx)(fn,{open:e,onOpenChange:S=>{c.current||t(S)},children:(0,pt.jsxs)(mn,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,pt.jsx)(pn,{children:n==="success"?"\u6279\u91CF\u786E\u8BA4\u5DF2\u64A4\u9500":"\u64A4\u9500\u6700\u8FD1\u4E00\u6B21\u6279\u91CF\u786E\u8BA4"}),(0,pt.jsx)(hn,{className:"sr-only",children:"\u6062\u590D\u672C\u6279\u6761\u76EE\u7684\u786E\u8BA4\u524D\u8349\u7A3F\uFF0C\u4FDD\u7559\u5176\u4ED6\u786E\u8BA4\u8BB0\u5F55"}),n==="success"?(0,pt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"\u5DF2\u6062\u590D\u5F85\u76D8\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"}):(0,pt.jsxs)(pt.Fragment,{children:[(0,pt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,pt.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,pt.jsxs)("strong",{children:[p?.count||0," \u9879"]})]}),(0,pt.jsxs)("p",{className:"text-sm text-slate-600",children:["\u786E\u8BA4\u4EBA\uFF1A",p?.confirmer.name," \xB7"," ",p?.confirmedAt?new Date(p.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"\u2014"]}),(0,pt.jsx)("p",{className:"text-sm text-slate-600",children:"\u6062\u590D\u8FD9\u6279\u6761\u76EE\u786E\u8BA4\u524D\u7684\u6570\u91CF\u3001\u786E\u8BA4\u4EBA\u548C\u5F85\u76D8\u72B6\u6001\u3002\u6B64\u524D\u9010\u9879\u786E\u8BA4\u7684\u8BB0\u5F55\u4FDD\u7559\u3002"}),u&&(0,pt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:u})]}),(0,pt.jsxs)(Oc,{children:[(0,pt.jsx)($,{variant:"outline",disabled:n==="submitting",onClick:()=>t(!1),children:n==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),n!=="success"&&(0,pt.jsx)($,{disabled:!l||n==="submitting"||p?.status!=="confirmed",onClick:()=>void g(),children:n==="submitting"?"\u6B63\u5728\u64A4\u9500\u2026":"\u64A4\u9500\u672C\u6279\u786E\u8BA4"})]})]})})}var R=E(re(),1),D0=50,M0=fu;function Kp({onBack:e,allowedBuildings:t=ji,month:a,onMonthChange:o,scope:r,onScopeChange:l,initialBuilding:n,onBuildingChange:s,initialFilter:u,drafts:i,readOnlyReason:c}){let d=tr(),p=d.specialties||[],[g,S]=(0,B.useState)(()=>p.length?"own":"all"),v=(0,B.useCallback)(L=>hh(L,g,d.specialties||[]),[g,d.specialties]),x=d.stocktakeReadOnly===!0,f=Za(d,"create"),m=n&&t.includes(n)?n:t[0],[h,b]=(0,B.useState)(null),[y,A]=(0,B.useState)(null),C=!!y&&(y.lines.length>0?y.lines.every(L=>v(L.inventory.specialty)):!p.length&&g==="all"),I=So(d,"confirm",y?.lines||[]),O=So(d,"update",y?.lines||[]),D=fc(d,y),[P,le]=(0,B.useState)("loading"),[_,H]=(0,B.useState)(""),[Y,K]=(0,B.useState)(!1),[He,z]=(0,B.useState)(null),Fe=(0,B.useRef)(!1),Le=(0,B.useRef)(!0);(0,B.useEffect)(()=>(Le.current=!0,()=>{Le.current=!1}),[]);let[W,ae]=(0,B.useState)(null),[pe,xe]=(0,B.useState)("idle"),[te,F]=(0,B.useState)(""),[j,Me]=(0,B.useState)(!1),[Tt,Et]=(0,B.useState)(0),[xt,Ce]=(0,B.useState)(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),[ht,jt]=(0,B.useState)(""),[ie,G]=(0,B.useState)(1),[he,Dt]=(0,B.useState)(new Set),ge=(0,B.useRef)(0),Da=(0,B.useRef)(!1),ke=(0,B.useRef)(new Map),Mt=(0,B.useRef)(new Map),dr=(0,B.useRef)(new Map),Bc=(0,B.useRef)(new Map),[Zp,Pc]=(0,B.useState)(null),[P0,Uc]=(0,B.useState)(!1),[Nc,Jp]=(0,B.useState)(null),[ou,gn]=(0,B.useState)(""),[$p,eh]=(0,B.useState)(!1),[U0,ru]=(0,B.useState)(0),[N0,qc]=(0,B.useState)(0),zc=(0,B.useRef)(""),[th,ah]=(0,B.useState)(),lu=(0,B.useRef)(0),_c=(0,B.useRef)(!1),nu=(0,B.useRef)(null),Ot=(0,B.useRef)(""),fe=`${r}:${a}:${m}`,Qe=Nc?.key===fe&&Nc.version===y?.version?Nc.status:null,q0=(0,B.useMemo)(()=>new Map(Qe?.lineStates?.map(L=>[L[0],L])),[Qe]),oh=Qe?Qe.pending+Qe.syncing+Qe.success+Qe.error:0,kn=du(y),fr=JSON.stringify([d.accountId,kn,fe]),su=!x&&!!y&&(y.browseStatus||y.status)==="open"&&y.month===a&&y.building===m&&y.scope===r&&a===M0()&&(y.lines.some(L=>L.status==="draft")||!!y.browseLines?.some(L=>L.status==="draft")),mr=su&&th?.key===fr?th:void 0,pr=(0,B.useMemo)(()=>{if(!y||!mr?.value?.rows.length)return y;let L=new Map(mr.value.rows.map(U=>[U.recordId,U])),T=U=>{let V=L.get(U.inventory.recordId);return U.status==="draft"&&V&&V.stockFingerprint===U.stockFingerprint&&Number.isFinite(V.quantity)&&V.quantity>=0&&V.quantity!==U.inventory.quantity?{...U,inventory:{...U.inventory,quantity:V.quantity}}:U};return{...y,lines:y.lines.map(T),browseLines:y.browseLines?.map(T)}},[y,mr?.value]);Ot.current=fe,(0,B.useEffect)(()=>z(null),[fe]),(0,B.useEffect)(()=>{if(!su)return;let L=new AbortController,T=!1;async function U(){if(T||L.signal.aborted||document.visibilityState==="hidden")return;T=!0;let me=zc.current===fr;zc.current="";try{let ve=await Gx(a,m,r,L.signal,me);L.signal.aborted||ah({key:fr,value:ve,unavailable:!1})}catch{L.signal.aborted||ah(ve=>({key:fr,value:ve?.key===fr?ve.value:null,unavailable:!0}))}finally{T=!1}}U();let V=setInterval(()=>void U(),3e4);return document.addEventListener("visibilitychange",U),()=>{L.abort(),clearInterval(V),document.removeEventListener("visibilitychange",U)}},[su,fr,N0,a,m,r]),(0,B.useEffect)(()=>{let L=!1,T,U=Date.now();if(gn(""),x||!y||y.month!==a||y.building!==m||y.scope!==r||a<"2026-10")return;let V=y.version;async function me(){try{let ve=await Wx(a,m,r);if(L)return;Jp({key:fe,version:V,status:ve}),gn("");let St=Date.now()-U,Ma=ve.pending+ve.syncing>0;if(ve.workerEnabled!==!1&&(Ma||St<12e4&&ve.error>0)){let Bt=Ma&&Date.now()<lu.current?250:Ma&&St<12e3?1200:St<12e4?5e3:3e4;T=setTimeout(()=>void me(),Bt)}}catch(ve){if(L)return;gn(gt(ve)),Date.now()-U<12e4&&(T=setTimeout(()=>void me(),5e3))}}return me(),()=>{L=!0,T&&clearTimeout(T)}},[a,m,r,y?.month,y?.building,y?.scope,y?.version,U0,x]);async function z0(){if(x||!O||!y||!Qe?.error||Qe.workerEnabled===!1||_c.current)return;_c.current=!0;let L=fe;nu.current?.key!==L&&(nu.current={key:L,id:za()}),eh(!0),gn("");try{let T=await Yx({month:a,building:m,scope:r,clientMutationId:nu.current.id});nu.current=null,Ot.current===L&&(lu.current=Date.now()+3e3,Jp({key:L,version:y.version,status:T}),ru(U=>U+1))}catch(T){Ot.current===L&&gn(gt(T))}finally{eh(!1),_c.current=!1}}let uu=r==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8",Io=a===M0(),Jr=(0,B.useCallback)(async(L=!1)=>{let T=++ge.current;L&&(Et(V=>V+1),ru(V=>V+1),qc(V=>V+1)),H("");let U=`${r}:${a}:${m}`;if(!L&&ke.current.get(U)){A(ke.current.get(U)),b(Mt.current.get(a)||null),ae(Mt.current.get(a)?.generation||null),le("ready");return}ke.current.get(U)||(A(null),le("loading"));try{let[V,me]=await Promise.all([Zs(a,m,r),vp(a)]);if(T!==ge.current)return;let ve=ke.current.get(U),St=Xc(V,ve);ke.current.set(U,St),Mt.current.set(a,me),A(St),b(me),ae(me.generation||null),Me(!1),le("ready")}catch(V){T===ge.current&&(H(gt(V)),le("error"))}},[a,m,r]);(0,B.useEffect)(()=>(Jr(),()=>{ge.current++}),[Jr]),(0,B.useEffect)(()=>{G(1),jt(""),Ce(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),Pc(null),Uc(!1)},[r,a,m,u]),(0,B.useEffect)(()=>{F(""),xe("idle"),Me(!1)},[a]),(0,B.useEffect)(()=>{if(!W||W.month!==a||j||!(W.status==="queued"||W.status==="running"||W.status==="error"&&W.retryAt))return;let L=!1,T,U=ge.current,V=Date.now()+12e4,me=async()=>{try{let ve=await vp(a);if(L||U!==ge.current)return;if(Mt.current.set(a,ve),b(ve),F(""),!ke.current.get(fe)&&ve.buildings.some(Ma=>Ma.building===m&&(r==="review"?Ma.review?.status:Ma.status)!=="not_started")){let Ma=await Zs(a,m,r);if(L||U!==ge.current)return;let Bt=Xc(Ma,ke.current.get(fe));ke.current.set(fe,Bt),A(Bt),le("ready")}ae(ve.generation||null);let St=ve.generation;if(!St||!(St.status==="queued"||St.status==="running"||St.status==="error"&&St.retryAt))return;if(Date.now()>=V){Me(!0);return}T=setTimeout(()=>void me(),2e3)}catch(ve){!L&&U===ge.current&&(F(`\u751F\u6210\u72B6\u6001\u8BFB\u53D6\u5931\u8D25\uFF1A${gt(ve)}`),Me(!0))}};return T=setTimeout(()=>void me(),500),()=>{L=!0,clearTimeout(T)}},[W?.id,W?.status,W?.retryAt,a,m,fe,r,j,Tt]);let rh=(0,B.useCallback)(L=>{let T=L.toLocaleLowerCase(),U=dr.current.get(T);if(!U){U=Fx(L),dr.current.set(T,U);let V=U;V.finally(()=>{dr.current.get(T)===V&&dr.current.delete(T)}).catch(()=>{}),dr.current.size>100&&dr.current.delete(dr.current.keys().next().value)}return U},[]),_0=(0,B.useCallback)((L,T)=>{let U=ke.current.get(fe);if(!U||du(U)!==kn)return;H(me=>me==="\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE"?"":me);let V={...U,version:Math.max(U.version,T),lines:U.lines.map(me=>me.inventory.recordId!==L.inventory.recordId||me.inventory.building!==L.inventory.building||me.inventory.specialty!==L.inventory.specialty?me:me.version>L.version?jc(me,L):jc(L,me))};ke.current.set(fe,V),Ot.current===fe&&(L.status==="confirmed"&&(lu.current=Date.now()+3e3),L.status==="draft"&&U.lines.some(me=>me.inventory.recordId===L.inventory.recordId&&me.stockFingerprint!==L.stockFingerprint)&&qc(me=>me+1),A(V))},[fe,kn]),H0=(0,B.useCallback)((L,T)=>{let U=`${L.scope}:${L.month}:${L.building}`,V=ke.current.get(U);if(U!==fe||!V||du(V)!==kn)return;let me={...V,lines:V.lines.map(ve=>ve.inventory.recordId===L.recordId&&!ve.photos?.some(St=>St.id===T.id)?{...ve,photos:[...ve.photos||[],T]}:ve)};ke.current.set(U,me),Ot.current===U&&A(me)},[fe,kn]),F0=(0,B.useCallback)((L,T)=>Dt(U=>{let V=new Set(U);return T?V.add(L):V.delete(L),V}),[]),lh=(0,B.useMemo)(()=>({filter:xt,search:ht}),[xt,ht]),vn=(0,B.useDeferredValue)(lh),iu=vn!==lh,aa=(0,B.useMemo)(()=>[...pr?.lines||[],...pr?.browseLines||[]].filter(L=>v(L.inventory.specialty)),[pr,v]),Hc=(0,B.useMemo)(()=>aa.filter(L=>L.status==="confirmed").length,[aa]),nh=(0,B.useMemo)(()=>aa.filter(Lh).length,[aa]),wo=(0,B.useMemo)(()=>Ch(aa,vn.filter,vn.search),[aa,vn]),cu=(0,B.useMemo)(()=>{if(r!=="review"||!pr)return[];let L=new Set(wo);return pr.lines.filter(T=>T.status==="draft"&&L.has(T))},[r,pr,wo]),Fc=r==="review"&&(y?.bulkTask?.status==="queued"||y?.bulkTask?.status==="running"||i instanceof $e&&!!i.readTask(`bulk:${fe}`)),G0=(0,B.useMemo)(()=>{let L=y?.latestBulk?.recordIds;if(C||!L?.length)return C;let T=new Set(aa.map(U=>U.inventory.recordId));return L.every(U=>T.has(U))},[C,y?.latestBulk,aa]),Gc=Math.max(1,Math.ceil(wo.length/D0)),hr=Math.min(ie,Gc),sh=(0,B.useMemo)(()=>vh(wo),[wo]),V0=(0,B.useMemo)(()=>yh(sh,hr,D0),[sh,hr]),j0=y?.lines.filter(L=>L.status==="confirmed").length||0,uh=L=>{let T=Bc.current.get(L);return T||(T=za(),Bc.current.set(L,T)),T};async function X0(){if(!(!f||Da.current||!Io)){Da.current=!0,xe("submitting"),F("");try{let L=await jx({month:a,clientMutationId:uh(`generate:${a}`)});if(Bc.current.delete(`generate:${a}`),xe("idle"),Ot.current!==fe)return;ae(L),Me(!1),(L.status==="success"||L.status==="error"&&!L.retryAt)&&await Jr(!0)}catch(L){if(Ot.current!==fe){xe("idle");return}F(`\u751F\u6210\u8BF7\u6C42\u672A\u786E\u8BA4\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u6216\u91CD\u8BD5\uFF1A${gt(L)}`),xe("error")}finally{Da.current=!1}}}async function Q0(){if(!(!I||!y||Da.current||he.size)){if(j0!==y.lines.length){Ce("pending"),jt(""),G(1),H("\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE");return}Da.current=!0,le("submitting"),H("");try{let L=await Zx({scope:r,month:a,building:m,expectedVersion:y.version,clientMutationId:uh(`finish:${fe}:${y.version}`)}),T={...y,...L};ke.current.set(fe,T),Ot.current===fe&&(A(T),le("ready"))}catch(L){Ot.current===fe&&(H(gt(L)),le("error"))}finally{Da.current=!1}}}let qt=he.size>0||P==="submitting"||pe==="submitting",ih=So(d,"export",y?.lines||[]),ch=!!(y&&y.month===a&&y.building===m&&y.scope===r&&y.lines.length&&t.includes(m)&&So(d,"read",y.lines)&&ih);async function W0(){if(!ch||!y||Fe.current||qt||P==="loading")return;Fe.current=!0,K(!0),z(null);let L=fe;try{let[T,{downloadStocktakeExport:U}]=await Promise.all([Vx(a,m,r),import("./chunks/inventory-stocktake.export-KYKNKRCN.mjs")]);if(!Le.current||Ot.current!==L)return;if(!T||T.month!==a||T.building!==m||T.scope!==r)throw new Error("\u5BFC\u51FA\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u6216\u697C\u680B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5");let V=U(T);z({error:!1,text:`\u5DF2\u751F\u6210 ${m}${uu}\u8868\u683C\uFF0C\u5171 ${V} \u6761\u8BB0\u5F55`})}catch(T){Le.current&&Ot.current===L&&z({error:!0,text:`\u5BFC\u51FA\u5931\u8D25\uFF1A${gt(T)}`})}finally{Fe.current=!1,Le.current&&K(!1)}}let yn=W?.month===a&&(W.status==="queued"||W.status==="running"),bn=W?.month===a?W.buildings.filter(L=>L.status==="error")||[]:[],dh=(0,B.useMemo)(()=>{if(!y)return null;let L=y.createdAt;y.completedAt&&y.completedAt>L&&(L=y.completedAt);for(let T of[y.lines,y.browseLines??[]])for(let U of T)U.updatedAt>L&&(L=U.updatedAt);return L},[y]);return(0,R.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,R.jsx)(_x,{title:uu,updatedAt:dh?new Date(dh).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"\u2014",actions:(0,R.jsxs)($,{"aria-label":"\u8FD4\u56DE\u706F\u5854\u5DE5\u4F5C\u53F0",variant:"outline",disabled:qt,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:e,children:[(0,R.jsx)(Hs,{className:"h-4 w-4"}),"\u8FD4\u56DE\u5DE5\u4F5C\u53F0"]})}),(0,R.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[d.stocktakeImpersonating&&(0,R.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"\u4EE3\u767B\u5F55 \xB7 \u53EA\u8BFB"}),c==="unverified-ledger"&&(0,R.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"\u5386\u53F2\u76D8\u70B9\u53EA\u8BFB\uFF0C\u5C1A\u672A\u6838\u9A8C\u63A5\u7BA1"}),(0,R.jsxs)(hp,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,R.jsxs)(gp,{className:"stocktake-command border-b border-blue-100",children:[(0,R.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"\u76D8\u70B9\u9875\u9762",children:["sample","review"].map(L=>(0,R.jsx)($,{variant:r===L?"secondary":"ghost","aria-current":r===L?"page":void 0,disabled:qt,onClick:()=>{L!==r&&(A(null),le("loading"),l(L))},children:L==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8"},L))}),(0,R.jsxs)("div",{className:"stocktake-title",children:[(0,R.jsxs)("div",{className:"stocktake-title-left",children:[(0,R.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,R.jsx)(lr,{className:"h-5 w-5 text-blue-600"}),uu,"\u6E05\u5355"]}),!!aa.length&&Hc===aa.length&&(0,R.jsx)(Xr,{variant:"secondary",children:"\u5DF2\u5B8C\u6210"})]}),(0,R.jsxs)("div",{className:"stocktake-command-actions",children:[(0,R.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["\u4E13\u4E1A",(0,R.jsxs)("select",{"aria-label":"\u76D8\u70B9\u4E13\u4E1A",value:g,disabled:qt,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:L=>{S(L.target.value),G(1)},children:[!!p.length&&(0,R.jsxs)("option",{value:"own",children:["\u672C\u4E13\u4E1A\uFF08",p.join("\u3001"),"\uFF09\u53CA\u672A\u586B\u4E13\u4E1A"]}),(0,R.jsx)("option",{value:"all",children:"\u5168\u90E8\u4E13\u4E1A"}),fh.map(L=>(0,R.jsx)("option",{value:L,children:L},L)),(0,R.jsx)("option",{value:"unassigned",children:"\u672A\u586B\u4E13\u4E1A"})]})]}),ih&&(0,R.jsxs)($,{variant:"outline",size:"sm",disabled:!ch||Y||qt||P==="loading",onClick:()=>void W0(),title:"\u5BFC\u51FA\u5F53\u524D\u697C\u680B\u6709\u5BFC\u51FA\u6743\u9650\u7684\u5168\u90E8\u8BB0\u5F55",children:[Y?(0,R.jsx)(Gt,{className:"h-4 w-4 animate-spin"}):(0,R.jsx)(Gs,{className:"h-4 w-4"}),Y?"\u5BFC\u51FA\u4E2D\u2026":`\u5BFC\u51FA${m}${p.length?"\u672C\u4E13\u4E1A":"\u5168\u90E8"}\u8BB0\u5F55`]}),(0,R.jsx)(A0,{label:"\u76D8\u70B9\u6708\u4EFD",month:a,disabled:qt,onChange:L=>{o(L),G(1),Ce("all")}}),(0,R.jsxs)($,{variant:"outline",size:"sm",disabled:qt||P==="loading",onClick:()=>{ru(L=>L+1),su&&(zc.current=fr,qc(L=>L+1)),Jr(!0)},"aria-label":"\u5237\u65B0\u76D8\u70B9\u72B6\u6001",children:[(0,R.jsx)(Qs,{className:"h-4 w-4"}),"\u5237\u65B0"]}),Io&&f&&(0,R.jsxs)($,{size:"sm",disabled:qt||yn||P==="loading",onClick:()=>void X0(),children:[(0,R.jsx)(Xs,{className:"h-4 w-4"}),pe==="submitting"?"\u63D0\u4EA4\u4E2D\u2026":yn?"\u751F\u6210\u4E2D":"\u751F\u6210\u672C\u6708\u6E05\u5355"]})]})]}),(0,R.jsx)("nav",{className:"stocktake-building-nav","aria-label":"\u76D8\u70B9\u697C\u680B",children:t.map(L=>{let T=ke.current.get(`${r}:${a}:${L}`),U=h?.month===a?h.buildings.find(Bt=>Bt.building===L):null,V=r==="review"?U?.review:U,me=T&&[...T.lines,...T.browseLines||[]].filter(Bt=>v(Bt.inventory.specialty)),ve=V?.professionCounts?.filter(Bt=>v(Bt.specialty)),St=me?.length??ve?.reduce((Bt,Vc)=>Bt+Vc.total,0)??(g==="all"?V?.total:void 0),Ma=me?.filter(Bt=>Bt.status==="confirmed").length??ve?.reduce((Bt,Vc)=>Bt+Vc.confirmed,0)??V?.confirmed??0;return(0,R.jsxs)($,{disabled:qt,"aria-pressed":L===m,variant:"ghost",onClick:()=>{s(L),G(1),Ce("all")},children:[L,(0,R.jsx)("span",{children:V?.status==="not_started"&&!T?"\u672A\u751F\u6210":St===void 0?"\u2014":`${Ma}/${St}`})]},L)})})]}),(pe==="submitting"||yn||bn.length>0||te||W?.month===a&&W.status==="success")&&(0,R.jsxs)("div",{className:`stocktake-generation ${bn.length||te?"stocktake-generation-error":""}`,role:bn.length||te?"alert":"status",children:[pe==="submitting"?(0,R.jsxs)(R.Fragment,{children:[(0,R.jsx)(Gt,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u63D0\u4EA4\u751F\u6210\u4EFB\u52A1\u2026"]}):te?(0,R.jsx)("span",{children:te}):yn?(0,R.jsxs)(R.Fragment,{children:[(0,R.jsx)(Gt,{className:`h-4 w-4 ${j?"":"animate-spin"}`}),(0,R.jsx)("span",{children:j?"\u540E\u53F0\u4ECD\u5728\u751F\u6210\uFF0C\u53EF\u79BB\u5F00\u9875\u9762":`\u6B63\u5728\u751F\u6210 \xB7 ${W?.buildings.filter(L=>L.status==="done").length||0}/${W?.buildings.length||0} \u680B`})]}):bn.length?(0,R.jsxs)("span",{children:[kh(bn),W?.retryAt?" \xB7 \u5C06\u81EA\u52A8\u91CD\u8BD5":""]}):(0,R.jsx)("span",{children:"\u672C\u6708\u6E05\u5355\u5DF2\u751F\u6210"}),j&&(0,R.jsx)($,{size:"sm",variant:"outline",onClick:()=>void Jr(!0),children:"\u67E5\u770B\u8FDB\u5EA6"})]}),He&&(0,R.jsx)("div",{className:He.error?"stocktake-error":"stocktake-generation",role:He.error?"alert":"status",children:He.text}),_&&(0,R.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,R.jsx)("span",{children:_}),(0,R.jsx)($,{size:"sm",variant:"outline",disabled:qt,onClick:()=>void Jr(!0),children:"\u91CD\u65B0\u52A0\u8F7D"})]}),P==="loading"&&(0,R.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,R.jsx)(Gt,{className:"animate-spin"}),"\u52A0\u8F7D\u4E2D"]}),P!=="loading"&&!y&&P!=="error"&&(0,R.jsxs)("div",{className:"stocktake-empty",children:[(0,R.jsx)(lr,{className:"h-7 w-7 text-slate-300"}),(0,R.jsxs)("span",{children:[m," \xB7"," ",yn?"\u6E05\u5355\u751F\u6210\u4E2D":Io?"\u5C1A\u672A\u751F\u6210\u76D8\u70B9\u6E05\u5355":"\u672C\u6708\u6682\u65E0\u76D8\u70B9\u660E\u7EC6"]})]}),y&&y.scope===r&&y.month===a&&y.building===m&&(0,R.jsxs)("section",{"aria-busy":iu,className:"stocktake-list",children:[y.bulkTask&&(0,R.jsx)("div",{className:"stocktake-generation",role:y.bulkTask.status==="error"?"alert":"status",children:y.bulkTask.status==="error"?y.bulkTask.error:"\u6279\u91CF\u786E\u8BA4\u5904\u7406\u4E2D\uFF0C\u8349\u7A3F\u5DF2\u4FDD\u7559"}),!x&&(ou||oh>0)&&(0,R.jsxs)("div",{className:"stocktake-generation",role:ou||Qe?.error?"alert":"status",children:[(0,R.jsx)("span",{children:Qe?.workerEnabled===!1?"\u98DE\u4E66\u7ED3\u679C\u540C\u6B65\u672A\u542F\u7528":ou||(Qe?.error?`\u98DE\u4E66\u540C\u6B65\u5931\u8D25 ${Qe.error} \u9879 \xB7 ${Qe.message}`:Qe&&Qe.pending+Qe.syncing>0?`\u98DE\u4E66\u540C\u6B65\u4E2D \xB7 \u5DF2\u540C\u6B65 ${Qe.success}/${oh}`:"\u98DE\u4E66\u5DF2\u540C\u6B65")}),O&&Qe?.workerEnabled!==!1&&!!Qe?.error&&(0,R.jsx)($,{size:"sm",variant:"outline",disabled:$p||!O,onClick:()=>void z0(),children:$p?"\u63D0\u4EA4\u4E2D\u2026":"\u91CD\u8BD5\u540C\u6B65"}),ou&&!Qe?.error&&(0,R.jsx)($,{size:"sm",variant:"outline",onClick:()=>ru(L=>L+1),children:"\u91CD\u65B0\u67E5\u8BE2\u540C\u6B65\u72B6\u6001"})]}),(0,R.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,R.jsxs)("div",{className:"stocktake-list-title",children:[m,uu,"\u6E05\u5355",(0,R.jsxs)("span",{className:"stocktake-progress",children:["\u5DF2\u76D8 ",(0,R.jsx)("b",{children:Hc})," / ",aa.length]}),(0,R.jsxs)("span",{className:"stocktake-progress",children:["\u5F85\u76D8 ",(0,R.jsx)("b",{children:aa.length-Hc})]}),(0,R.jsxs)("span",{className:`stocktake-progress ${nh?"stocktake-difference":""}`,children:["\u5DEE\u5F02 ",(0,R.jsx)("b",{children:nh})]}),iu&&(0,R.jsx)(Gt,{"aria-label":"\u7B5B\u9009\u4E2D",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,R.jsxs)("div",{className:"stocktake-toolbar",children:[(0,R.jsx)("div",{className:"stocktake-filter","aria-label":"\u76D8\u70B9\u72B6\u6001",children:[["all","\u5168\u90E8"],["pending","\u5F85\u76D8"],["confirmed","\u5DF2\u76D8"],["difference","\u5DEE\u5F02"],["surplus","\u76D8\u76C8"],["shortage","\u76D8\u4E8F"],["matched","\u4E00\u81F4"]].map(([L,T])=>(0,R.jsx)($,{size:"sm",variant:xt===L?"secondary":"ghost","aria-pressed":xt===L,onClick:()=>{Ce(L),G(1)},children:T},L))}),r==="review"&&I&&Io&&(Fc||y.status==="open"&&(C||cu.length>0))&&(0,R.jsx)($,{size:"sm",disabled:qt||P==="loading"||iu||!Fc&&!cu.length,onClick:()=>Pc(cu),children:Fc?"\u67E5\u770B\u5904\u7406\u7ED3\u679C":p.length?"\u4E00\u952E\u786E\u8BA4\u672C\u4E13\u4E1A":"\u4E00\u952E\u786E\u8BA4"}),r==="review"&&D&&G0&&Io&&y.latestBulk?.status==="confirmed"&&(0,R.jsx)($,{size:"sm",variant:"outline",disabled:qt,onClick:()=>Uc(!0),children:"\u4E00\u952E\u64A4\u9500"}),(0,R.jsxs)("div",{className:"stocktake-search",children:[(0,R.jsx)(Ys,{"aria-hidden":"true"}),(0,R.jsx)(Na,{"aria-label":"\u67E5\u627E\u76D8\u70B9\u6761\u76EE",placeholder:"\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u5E93\u4F4D\u7B49",title:"\u53EF\u6309\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u89C4\u683C\u3001\u54C1\u724C\u3001\u5E93\u4F4D\u3001\u4E13\u4E1A\u3001\u786E\u8BA4\u4EBA\u6216\u5DE5\u53F7\u7EC4\u5408\u641C\u7D22\uFF0C\u5173\u952E\u8BCD\u7528\u7A7A\u683C\u5206\u9694",value:ht,onChange:L=>{jt(L.target.value),G(1)}})]})]}),(xt!=="all"||ht.trim())&&(0,R.jsxs)("div",{className:"stocktake-filter-summary",children:[(0,R.jsx)("span",{role:"status",children:iu?"\u7B5B\u9009\u4E2D\u2026":`\u7B5B\u9009\u7ED3\u679C ${wo.length} / ${aa.length} \u9879`}),(0,R.jsx)($,{size:"sm",variant:"ghost",onClick:()=>{jt(""),Ce("all"),G(1)},children:"\u6E05\u9664\u641C\u7D22\u548C\u72B6\u6001\u7B5B\u9009"})]})]}),y.shortfall>0&&(0,R.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["\u968F\u673A\u5019\u9009\u4E0D\u8DB3 ",y.shortfall," \u9879\uFF0C\u8FD1\u671F\u5DF2\u76D8\u6761\u76EE\u672A\u91CD\u590D\u62BD\u53D6\u3002"]}),Io&&y.status!=="completed"&&Za(d,"update")&&(0,R.jsx)("p",{className:"stocktake-photo-hint",children:"\u53EF\u5C06\u7167\u7247\u62D6\u5230\u5BF9\u5E94\u8BB0\u5F55\uFF0C\u6216\u9009\u4E2D\u8BB0\u5F55\u540E\u6309 Ctrl+V \u7C98\u8D34\u3002"}),mr?.unavailable&&(0,R.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"\u53F0\u8D26\u6682\u672A\u66F4\u65B0\uFF0C\u663E\u793A\u6700\u8FD1\u53EF\u7528\u7684\u6570\u91CF\u3002"}),!mr?.unavailable&&!!mr?.value?.unavailable&&(0,R.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[mr.value.unavailable," \u9879\u6682\u672A\u53D6\u5F97\u53EF\u7528\u7684\u5269\u4F59\u5E93\u5B58\uFF0C\u8BF7\u6838\u5BF9\u5E93\u5B58\u6761\u76EE\u6216\u5355\u4F4D\u3002"]}),(0,R.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,R.jsx)("span",{children:"\u7269\u54C1 / \u7C7B\u522B\u53F7"}),(0,R.jsx)("span",{className:"stocktake-location",children:"\u5E93\u4F4D"}),(0,R.jsx)("span",{children:"\u6765\u6E90"}),(0,R.jsx)("span",{className:"stocktake-number",children:"\u53F0\u8D26\u6570\u91CF"}),(0,R.jsx)("span",{children:"\u5B9E\u76D8\u6570\u91CF"}),(0,R.jsx)("span",{className:"stocktake-number",children:"\u5DEE\u5F02"}),(0,R.jsx)("span",{children:"\u786E\u8BA4\u4EBA"}),(0,R.jsx)("span",{className:"stocktake-action-head",children:"\u64CD\u4F5C"})]}),V0.map(L=>(0,R.jsxs)("section",{"aria-label":`${L.name}\u76D8\u70B9\u5206\u7EC4`,children:[(0,R.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,R.jsx)("span",{children:L.name}),(0,R.jsxs)("small",{children:["\u5DF2\u76D8 ",L.confirmed," / ",L.total]})]}),L.lines.map(T=>{let U=q0.get(T.inventory.recordId);return(0,R.jsx)(R0,{line:T,scope:r,month:a,syncState:U?.[1]===T.version?U[2]:void 0,syncWorkerEnabled:Qe?.workerEnabled!==!1&&!x,readOnly:!Io||y.status==="completed"||!!(y.bulkTask&&["queued","running"].includes(y.bulkTask.status))||P==="submitting",searchPeople:rh,onSaved:_0,onPhotoSaved:H0,onBusy:F0,drafts:i},`${r}:${y.month}:${y.building}:${T.inventory.recordId}:${T.inventory.unit}:${T.lastUndoneAt||""}`)})]},L.name)),!wo.length&&(0,R.jsx)("div",{className:"stocktake-empty",children:y.lines.length||y.browseLines?.length?"\u5F53\u524D\u7B5B\u9009\u4E0B\u6CA1\u6709\u5339\u914D\u6761\u76EE":"\u672C\u697C\u672C\u6708\u65E0\u76D8\u70B9\u6761\u76EE"}),(0,R.jsxs)("div",{className:"stocktake-footer",children:[(0,R.jsxs)("span",{children:["\u7B2C ",hr," / ",Gc," \u9875 \xB7 \u5171 ",wo.length," \u9879"]}),(0,R.jsxs)("div",{children:[(0,R.jsx)($,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0A\u4E00\u9875",disabled:hr<=1||qt,onClick:()=>G(hr-1),children:(0,R.jsx)(Hr,{})}),(0,R.jsx)($,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0B\u4E00\u9875",disabled:hr>=Gc||qt,onClick:()=>G(hr+1),children:(0,R.jsx)(Fr,{})}),I&&C&&(0,R.jsx)($,{disabled:!Io||qt||y.status==="completed",onClick:()=>void Q0(),children:y.status==="completed"?"\u5DF2\u5B8C\u6210":P==="submitting"?"\u4FDD\u5B58\u4E2D\u2026":p.length?"\u5B8C\u6210\u672C\u4E13\u4E1A\u76D8\u70B9":"\u5B8C\u6210\u672C\u697C\u76D8\u70B9"})]})]})]})]})]}),r==="review"&&y?.scope===r&&y.month===a&&y.building===m&&(0,R.jsx)(T0,{open:Zp!==null,onOpenChange:L=>{L||Pc(null)},sheet:pr||y,pending:Zp??[],currentMatches:cu,profession:g,search:vn.search.trim(),drafts:i,searchPeople:rh,onSubmitting:L=>{Ot.current===fe&&le(L?"submitting":"ready")},onAccepted:L=>{let T={...y,bulkTask:L};ke.current.set(fe,T),Ot.current===fe&&A(T)},onSaved:L=>{let T={...L,browseLines:L.browseLines??y.browseLines,browseStatus:L.browseStatus??y.browseStatus};ke.current.set(fe,T),Ot.current===fe&&(lu.current=Date.now()+3e3,A(T),H(""))}},fe),r==="review"&&y?.scope===r&&y.month===a&&y.building===m&&(0,R.jsx)(E0,{open:P0,onOpenChange:Uc,sheet:y,onSubmitting:L=>{Ot.current===fe&&le(L?"submitting":"ready")},onSaved:L=>{let T={...L,browseLines:L.browseLines??y.browseLines,browseStatus:L.browseStatus??y.browseStatus},U=new Set(y.lines.filter(V=>V.status==="confirmed").map(V=>V.inventory.recordId));T.lines.filter(V=>V.status==="draft"&&U.has(V.inventory.recordId)).forEach(V=>i.delete(`review:${a}:${m}:${V.inventory.recordId}`)),ke.current.set(fe,T),Ot.current===fe&&(A(T),H(""))}},`undo:${fe}`)]})}var O0=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
.lh-stocktake, .lh-stocktake {
  --font-sans: var(--font-sans);
  --font-serif: var(--font-serif);
  --font-mono: var(--font-mono);
  --color-red-600: oklch(57.7% 0.245 27.325);
  --color-amber-50: oklch(98.7% 0.022 95.277);
  --color-amber-200: oklch(92.4% 0.12 95.746);
  --color-amber-300: oklch(87.9% 0.169 91.605);
  --color-amber-700: oklch(55.5% 0.163 48.998);
  --color-amber-800: oklch(47.3% 0.137 46.201);
  --color-amber-900: oklch(41.4% 0.112 45.904);
  --color-green-50: oklch(98.2% 0.018 155.826);
  --color-green-200: oklch(92.5% 0.084 155.995);
  --color-green-700: oklch(52.7% 0.154 150.069);
  --color-blue-50: oklch(97% 0.014 254.604);
  --color-blue-100: oklch(93.2% 0.032 255.585);
  --color-blue-200: oklch(88.2% 0.059 254.128);
  --color-blue-500: oklch(62.3% 0.214 259.815);
  --color-blue-600: oklch(54.6% 0.245 262.881);
  --color-blue-700: oklch(48.8% 0.243 264.376);
  --color-blue-900: oklch(37.9% 0.146 265.522);
  --color-slate-50: oklch(98.4% 0.003 247.858);
  --color-slate-100: oklch(96.8% 0.007 247.896);
  --color-slate-300: oklch(86.9% 0.022 252.894);
  --color-slate-500: oklch(55.4% 0.046 257.417);
  --color-slate-600: oklch(44.6% 0.043 257.281);
  --color-slate-700: oklch(37.2% 0.044 257.287);
  --color-slate-800: oklch(27.9% 0.041 260.031);
  --color-slate-900: oklch(20.8% 0.042 265.755);
  --color-black: #000;
  --color-white: #fff;
  --spacing: 0.25rem;
  --container-lg: 32rem;
  --container-2xl: 42rem;
  --text-xs: 0.75rem;
  --text-xs--line-height: calc(1 / 0.75);
  --text-sm: 0.875rem;
  --text-sm--line-height: calc(1.25 / 0.875);
  --text-base: 1rem;
  --text-base--line-height: calc(1.5 / 1);
  --text-lg: 1.125rem;
  --text-lg--line-height: calc(1.75 / 1.125);
  --text-xl: 1.25rem;
  --text-xl--line-height: calc(1.75 / 1.25);
  --text-2xl: 1.5rem;
  --text-2xl--line-height: calc(2 / 1.5);
  --font-weight-normal: 400;
  --font-weight-medium: 500;
  --font-weight-semibold: 600;
  --tracking-tight: -0.025em;
  --radius-xs: 0.125rem;
  --radius-sm: calc(var(--radius) - 4px);
  --radius-md: calc(var(--radius) - 2px);
  --radius-lg: var(--radius);
  --radius-xl: calc(var(--radius) + 4px);
  --shadow-2xs: var(--shadow-2xs);
  --shadow-xs: var(--shadow-xs);
  --shadow-sm: var(--shadow-sm);
  --shadow-md: var(--shadow-md);
  --shadow-lg: var(--shadow-lg);
  --shadow-xl: var(--shadow-xl);
  --shadow-2xl: var(--shadow-2xl);
  --animate-spin: lh-stocktake-spin 1s linear infinite;
  --default-transition-duration: 150ms;
  --default-transition-timing-function: cubic-bezier(0.4, 0, 0.2, 1);
  --default-font-family: var(--font-sans);
  --default-mono-font-family: var(--font-mono);
  --shadow: var(--shadow);
  --color-background: var(--background);
  --color-foreground: var(--foreground);
  --color-card: var(--card);
  --color-card-foreground: var(--card-foreground);
  --color-popover: var(--popover);
  --color-popover-foreground: var(--popover-foreground);
  --color-primary: var(--primary);
  --color-primary-foreground: var(--primary-foreground);
  --color-secondary: var(--secondary);
  --color-secondary-foreground: var(--secondary-foreground);
  --color-muted: var(--muted);
  --color-muted-foreground: var(--muted-foreground);
  --color-subtle: var(--subtle);
  --color-subtle-foreground: var(--subtle-foreground);
  --color-accent: var(--accent);
  --color-accent-foreground: var(--accent-foreground);
  --color-destructive: var(--destructive);
  --color-destructive-foreground: var(--destructive-foreground);
  --color-border: var(--border);
  --color-input: var(--input);
  --color-ring: var(--ring);
  --color-success: var(--success);
  --color-warning: var(--warning);
  --color-error: var(--error);
  --color-info: var(--info);
  --color-chart-1: var(--chart-1);
  --color-chart-2: var(--chart-2);
  --color-chart-3: var(--chart-3);
  --color-chart-4: var(--chart-4);
  --color-chart-5: var(--chart-5);
  --color-sidebar: var(--sidebar);
  --color-sidebar-foreground: var(--sidebar-foreground);
  --color-sidebar-primary: var(--sidebar-primary);
  --color-sidebar-primary-foreground: var(--sidebar-primary-foreground);
  --color-sidebar-accent: var(--sidebar-accent);
  --color-sidebar-accent-foreground: var(--sidebar-accent-foreground);
  --color-sidebar-border: var(--sidebar-border);
  --color-sidebar-ring: var(--sidebar-ring);
  --color-badge-blue: var(--badge-blue);
  --color-badge-blue-foreground: var(--badge-blue-foreground);
  --color-badge-neutral: var(--badge-neutral);
  --color-badge-neutral-foreground: var(--badge-neutral-foreground);
  --color-badge-emerald: var(--badge-emerald);
  --color-badge-emerald-foreground: var(--badge-emerald-foreground);
  --color-badge-amber: var(--badge-amber);
  --color-badge-amber-foreground: var(--badge-amber-foreground);
  --color-badge-red: var(--badge-red);
  --color-badge-red-foreground: var(--badge-red-foreground);
  --color-badge-violet: var(--badge-violet);
  --color-badge-violet-foreground: var(--badge-violet-foreground);
}
.lh-stocktake *, .lh-stocktake ::after, .lh-stocktake ::before, .lh-stocktake ::backdrop, .lh-stocktake ::file-selector-button {
  box-sizing: border-box;
  margin: 0;
  padding: 0;
  border: 0 solid;
}
.lh-stocktake, .lh-stocktake {
  line-height: 1.5;
  -webkit-text-size-adjust: 100%;
  tab-size: 4;
  font-family: var(--default-font-family, ui-sans-serif, system-ui, sans-serif, "Apple Color Emoji", "Segoe UI Emoji", "Segoe UI Symbol", "Noto Color Emoji");
  font-feature-settings: var(--default-font-feature-settings, normal);
  font-variation-settings: var(--default-font-variation-settings, normal);
  -webkit-tap-highlight-color: transparent;
}
.lh-stocktake hr {
  height: 0;
  color: inherit;
  border-top-width: 1px;
}
.lh-stocktake abbr:where([title]) {
  -webkit-text-decoration: underline dotted;
  text-decoration: underline dotted;
}
.lh-stocktake h1, .lh-stocktake h2, .lh-stocktake h3, .lh-stocktake h4, .lh-stocktake h5, .lh-stocktake h6 {
  font-size: inherit;
  font-weight: inherit;
}
.lh-stocktake a {
  color: inherit;
  -webkit-text-decoration: inherit;
  text-decoration: inherit;
}
.lh-stocktake b, .lh-stocktake strong {
  font-weight: bolder;
}
.lh-stocktake code, .lh-stocktake kbd, .lh-stocktake samp, .lh-stocktake pre {
  font-family: var(--default-mono-font-family, ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace);
  font-feature-settings: var(--default-mono-font-feature-settings, normal);
  font-variation-settings: var(--default-mono-font-variation-settings, normal);
  font-size: 1em;
}
.lh-stocktake small {
  font-size: 80%;
}
.lh-stocktake sub, .lh-stocktake sup {
  font-size: 75%;
  line-height: 0;
  position: relative;
  vertical-align: baseline;
}
.lh-stocktake sub {
  bottom: -0.25em;
}
.lh-stocktake sup {
  top: -0.5em;
}
.lh-stocktake table {
  text-indent: 0;
  border-color: inherit;
  border-collapse: collapse;
}
.lh-stocktake :-moz-focusring {
  outline: auto;
}
.lh-stocktake progress {
  vertical-align: baseline;
}
.lh-stocktake summary {
  display: list-item;
}
.lh-stocktake ol, .lh-stocktake ul, .lh-stocktake menu {
  list-style: none;
}
.lh-stocktake img, .lh-stocktake svg, .lh-stocktake video, .lh-stocktake canvas, .lh-stocktake audio, .lh-stocktake iframe, .lh-stocktake embed, .lh-stocktake object {
  display: block;
  vertical-align: middle;
}
.lh-stocktake img, .lh-stocktake video {
  max-width: 100%;
  height: auto;
}
.lh-stocktake button, .lh-stocktake input, .lh-stocktake select, .lh-stocktake optgroup, .lh-stocktake textarea, .lh-stocktake ::file-selector-button {
  font: inherit;
  font-feature-settings: inherit;
  font-variation-settings: inherit;
  letter-spacing: inherit;
  color: inherit;
  border-radius: 0;
  background-color: transparent;
  opacity: 1;
}
.lh-stocktake :where(select:is([multiple], [size])) optgroup {
  font-weight: bolder;
}
.lh-stocktake :where(select:is([multiple], [size])) optgroup option {
  padding-inline-start: 20px;
}
.lh-stocktake ::file-selector-button {
  margin-inline-end: 4px;
}
.lh-stocktake ::placeholder {
  opacity: 1;
}
@supports (not (-webkit-appearance: -apple-pay-button))  or (contain-intrinsic-size: 1px) {
  .lh-stocktake ::placeholder {
    color: currentcolor;
    @supports (color: color-mix(in lab, red, red)) {
      color: color-mix(in oklab, currentcolor 50%, transparent);
    }
  }
}
.lh-stocktake textarea {
  resize: vertical;
}
.lh-stocktake ::-webkit-search-decoration {
  -webkit-appearance: none;
}
.lh-stocktake ::-webkit-date-and-time-value {
  min-height: 1lh;
  text-align: inherit;
}
.lh-stocktake ::-webkit-datetime-edit {
  display: inline-flex;
}
.lh-stocktake ::-webkit-datetime-edit-fields-wrapper {
  padding: 0;
}
.lh-stocktake ::-webkit-datetime-edit, .lh-stocktake ::-webkit-datetime-edit-year-field, .lh-stocktake ::-webkit-datetime-edit-month-field, .lh-stocktake ::-webkit-datetime-edit-day-field, .lh-stocktake ::-webkit-datetime-edit-hour-field, .lh-stocktake ::-webkit-datetime-edit-minute-field, .lh-stocktake ::-webkit-datetime-edit-second-field, .lh-stocktake ::-webkit-datetime-edit-millisecond-field, .lh-stocktake ::-webkit-datetime-edit-meridiem-field {
  padding-block: 0;
}
.lh-stocktake ::-webkit-calendar-picker-indicator {
  line-height: 1;
}
.lh-stocktake :-moz-ui-invalid {
  box-shadow: none;
}
.lh-stocktake button, .lh-stocktake input:where([type="button"], [type="reset"], [type="submit"]), .lh-stocktake ::file-selector-button {
  appearance: button;
}
.lh-stocktake ::-webkit-inner-spin-button, .lh-stocktake ::-webkit-outer-spin-button {
  height: auto;
}
.lh-stocktake [hidden]:where(:not([hidden="until-found"])) {
  display: none !important;
}
.lh-stocktake .visible {
  visibility: visible;
}
.lh-stocktake .sr-only {
  position: absolute;
  width: 1px;
  height: 1px;
  padding: 0;
  margin: -1px;
  overflow: hidden;
  clip-path: inset(50%);
  white-space: nowrap;
  border-width: 0;
}
.lh-stocktake .absolute {
  position: absolute;
}
.lh-stocktake .fixed {
  position: fixed;
}
.lh-stocktake .inset-0 {
  inset: calc(var(--spacing) * 0);
}
.lh-stocktake .top-4 {
  top: calc(var(--spacing) * 4);
}
.lh-stocktake .top-\\[50\\%\\] {
  top: 50%;
}
.lh-stocktake .right-4 {
  right: calc(var(--spacing) * 4);
}
.lh-stocktake .left-\\[50\\%\\] {
  left: 50%;
}
.lh-stocktake .z-50 {
  z-index: 50;
}
.lh-stocktake .container {
  width: 100%;
  @media (width >= 40rem) {
    max-width: 40rem;
  }
  @media (width >= 48rem) {
    max-width: 48rem;
  }
  @media (width >= 64rem) {
    max-width: 64rem;
  }
  @media (width >= 80rem) {
    max-width: 80rem;
  }
  @media (width >= 96rem) {
    max-width: 96rem;
  }
}
.lh-stocktake .mx-auto {
  margin-inline: auto;
}
.lh-stocktake .mt-2 {
  margin-top: calc(var(--spacing) * 2);
}
.lh-stocktake .mt-3 {
  margin-top: calc(var(--spacing) * 3);
}
.lh-stocktake .mb-3 {
  margin-bottom: calc(var(--spacing) * 3);
}
.lh-stocktake .ml-1 {
  margin-left: calc(var(--spacing) * 1);
}
.lh-stocktake .ml-2 {
  margin-left: calc(var(--spacing) * 2);
}
.lh-stocktake .block {
  display: block;
}
.lh-stocktake .flex {
  display: flex;
}
.lh-stocktake .grid {
  display: grid;
}
.lh-stocktake .hidden {
  display: none;
}
.lh-stocktake .inline-flex {
  display: inline-flex;
}
.lh-stocktake .size-5 {
  width: calc(var(--spacing) * 5);
  height: calc(var(--spacing) * 5);
}
.lh-stocktake .size-6 {
  width: calc(var(--spacing) * 6);
  height: calc(var(--spacing) * 6);
}
.lh-stocktake .size-7 {
  width: calc(var(--spacing) * 7);
  height: calc(var(--spacing) * 7);
}
.lh-stocktake .size-8 {
  width: calc(var(--spacing) * 8);
  height: calc(var(--spacing) * 8);
}
.lh-stocktake .size-9 {
  width: calc(var(--spacing) * 9);
  height: calc(var(--spacing) * 9);
}
.lh-stocktake .size-10 {
  width: calc(var(--spacing) * 10);
  height: calc(var(--spacing) * 10);
}
.lh-stocktake .h-4 {
  height: calc(var(--spacing) * 4);
}
.lh-stocktake .h-5 {
  height: calc(var(--spacing) * 5);
}
.lh-stocktake .h-7 {
  height: calc(var(--spacing) * 7);
}
.lh-stocktake .h-9 {
  height: calc(var(--spacing) * 9);
}
.lh-stocktake .h-11 {
  height: calc(var(--spacing) * 11);
}
.lh-stocktake .h-auto {
  height: auto;
}
.lh-stocktake .max-h-40 {
  max-height: calc(var(--spacing) * 40);
}
.lh-stocktake .max-h-\\[65dvh\\] {
  max-height: 65dvh;
}
.lh-stocktake .max-h-\\[80vh\\] {
  max-height: 80vh;
}
.lh-stocktake .max-h-\\[90dvh\\] {
  max-height: 90dvh;
}
.lh-stocktake .min-h-8 {
  min-height: calc(var(--spacing) * 8);
}
.lh-stocktake .min-h-9 {
  min-height: calc(var(--spacing) * 9);
}
.lh-stocktake .min-h-10 {
  min-height: calc(var(--spacing) * 10);
}
.lh-stocktake .min-h-screen {
  min-height: 100vh;
}
.lh-stocktake .w-4 {
  width: calc(var(--spacing) * 4);
}
.lh-stocktake .w-5 {
  width: calc(var(--spacing) * 5);
}
.lh-stocktake .w-7 {
  width: calc(var(--spacing) * 7);
}
.lh-stocktake .w-36 {
  width: calc(var(--spacing) * 36);
}
.lh-stocktake .w-fit {
  width: fit-content;
}
.lh-stocktake .w-full {
  width: 100%;
}
.lh-stocktake .max-w-\\[1800px\\] {
  max-width: 1800px;
}
.lh-stocktake .max-w-full {
  max-width: 100%;
}
.lh-stocktake .max-w-lg {
  max-width: var(--container-lg);
}
.lh-stocktake .min-w-0 {
  min-width: calc(var(--spacing) * 0);
}
.lh-stocktake .shrink-0 {
  flex-shrink: 0;
}
.lh-stocktake .translate-x-\\[-50\\%\\] {
  --lh-st-translate-x: -50%;
  translate: var(--lh-st-translate-x) var(--lh-st-translate-y);
}
.lh-stocktake .translate-y-\\[-50\\%\\] {
  --lh-st-translate-y: -50%;
  translate: var(--lh-st-translate-x) var(--lh-st-translate-y);
}
.lh-stocktake .animate-spin {
  animation: var(--animate-spin);
}
.lh-stocktake .grid-cols-2 {
  grid-template-columns: repeat(2, minmax(0, 1fr));
}
.lh-stocktake .flex-col {
  flex-direction: column;
}
.lh-stocktake .flex-col-reverse {
  flex-direction: column-reverse;
}
.lh-stocktake .flex-wrap {
  flex-wrap: wrap;
}
.lh-stocktake .items-center {
  align-items: center;
}
.lh-stocktake .justify-between {
  justify-content: space-between;
}
.lh-stocktake .justify-center {
  justify-content: center;
}
.lh-stocktake .gap-1 {
  gap: calc(var(--spacing) * 1);
}
.lh-stocktake .gap-1\\.5 {
  gap: calc(var(--spacing) * 1.5);
}
.lh-stocktake .gap-2 {
  gap: calc(var(--spacing) * 2);
}
.lh-stocktake .gap-3 {
  gap: calc(var(--spacing) * 3);
}
.lh-stocktake .gap-4 {
  gap: calc(var(--spacing) * 4);
}
.lh-stocktake .space-y-1 {
  :where(& > :not(:last-child)) {
    --lh-st-space-y-reverse: 0;
    margin-block-start: calc(calc(var(--spacing) * 1) * var(--lh-st-space-y-reverse));
    margin-block-end: calc(calc(var(--spacing) * 1) * calc(1 - var(--lh-st-space-y-reverse)));
  }
}
.lh-stocktake .space-y-1\\.5 {
  :where(& > :not(:last-child)) {
    --lh-st-space-y-reverse: 0;
    margin-block-start: calc(calc(var(--spacing) * 1.5) * var(--lh-st-space-y-reverse));
    margin-block-end: calc(calc(var(--spacing) * 1.5) * calc(1 - var(--lh-st-space-y-reverse)));
  }
}
.lh-stocktake .space-y-2 {
  :where(& > :not(:last-child)) {
    --lh-st-space-y-reverse: 0;
    margin-block-start: calc(calc(var(--spacing) * 2) * var(--lh-st-space-y-reverse));
    margin-block-end: calc(calc(var(--spacing) * 2) * calc(1 - var(--lh-st-space-y-reverse)));
  }
}
.lh-stocktake .space-y-3 {
  :where(& > :not(:last-child)) {
    --lh-st-space-y-reverse: 0;
    margin-block-start: calc(calc(var(--spacing) * 3) * var(--lh-st-space-y-reverse));
    margin-block-end: calc(calc(var(--spacing) * 3) * calc(1 - var(--lh-st-space-y-reverse)));
  }
}
.lh-stocktake .divide-y {
  :where(& > :not(:last-child)) {
    --lh-st-divide-y-reverse: 0;
    border-bottom-style: var(--lh-st-border-style);
    border-top-style: var(--lh-st-border-style);
    border-top-width: calc(1px * var(--lh-st-divide-y-reverse));
    border-bottom-width: calc(1px * calc(1 - var(--lh-st-divide-y-reverse)));
  }
}
.lh-stocktake .divide-slate-100 {
  :where(& > :not(:last-child)) {
    border-color: var(--color-slate-100);
  }
}
.lh-stocktake .overflow-auto {
  overflow: auto;
}
.lh-stocktake .overflow-hidden {
  overflow: hidden;
}
.lh-stocktake .overflow-y-auto {
  overflow-y: auto;
}
.lh-stocktake .rounded-full {
  border-radius: calc(infinity * 1px);
}
.lh-stocktake .rounded-lg {
  border-radius: var(--radius-lg);
}
.lh-stocktake .rounded-md {
  border-radius: var(--radius-md);
}
.lh-stocktake .rounded-xl {
  border-radius: var(--radius-xl);
}
.lh-stocktake .rounded-xs {
  border-radius: var(--radius-xs);
}
.lh-stocktake .border {
  border-style: var(--lh-st-border-style);
  border-width: 1px;
}
.lh-stocktake .border-b {
  border-bottom-style: var(--lh-st-border-style);
  border-bottom-width: 1px;
}
.lh-stocktake .border-amber-200 {
  border-color: var(--color-amber-200);
}
.lh-stocktake .border-amber-300 {
  border-color: var(--color-amber-300);
}
.lh-stocktake .border-blue-100 {
  border-color: var(--color-blue-100);
}
.lh-stocktake .border-blue-200 {
  border-color: var(--color-blue-200);
}
.lh-stocktake .border-green-200 {
  border-color: var(--color-green-200);
}
.lh-stocktake .border-input {
  border-color: var(--color-input);
}
.lh-stocktake .border-slate-100 {
  border-color: var(--color-slate-100);
}
.lh-stocktake .border-transparent {
  border-color: transparent;
}
.lh-stocktake .border-white\\/20 {
  border-color: color-mix(in srgb, #fff 20%, transparent);
  @supports (color: color-mix(in lab, red, red)) {
    border-color: color-mix(in oklab, var(--color-white) 20%, transparent);
  }
}
.lh-stocktake .bg-amber-50 {
  background-color: var(--color-amber-50);
}
.lh-stocktake .bg-background {
  background-color: var(--color-background);
}
.lh-stocktake .bg-badge-blue {
  background-color: var(--color-badge-blue);
}
.lh-stocktake .bg-badge-emerald {
  background-color: var(--color-badge-emerald);
}
.lh-stocktake .bg-badge-neutral {
  background-color: var(--color-badge-neutral);
}
.lh-stocktake .bg-badge-red {
  background-color: var(--color-badge-red);
}
.lh-stocktake .bg-black\\/50 {
  background-color: color-mix(in srgb, #000 50%, transparent);
  @supports (color: color-mix(in lab, red, red)) {
    background-color: color-mix(in oklab, var(--color-black) 50%, transparent);
  }
}
.lh-stocktake .bg-blue-50 {
  background-color: var(--color-blue-50);
}
.lh-stocktake .bg-blue-50\\/40 {
  background-color: color-mix(in srgb, oklch(97% 0.014 254.604) 40%, transparent);
  @supports (color: color-mix(in lab, red, red)) {
    background-color: color-mix(in oklab, var(--color-blue-50) 40%, transparent);
  }
}
.lh-stocktake .bg-blue-900 {
  background-color: var(--color-blue-900);
}
.lh-stocktake .bg-card {
  background-color: var(--color-card);
}
.lh-stocktake .bg-destructive {
  background-color: var(--color-destructive);
}
.lh-stocktake .bg-green-50 {
  background-color: var(--color-green-50);
}
.lh-stocktake .bg-primary {
  background-color: var(--color-primary);
}
.lh-stocktake .bg-secondary {
  background-color: var(--color-secondary);
}
.lh-stocktake .bg-slate-50\\/50 {
  background-color: color-mix(in srgb, oklch(98.4% 0.003 247.858) 50%, transparent);
  @supports (color: color-mix(in lab, red, red)) {
    background-color: color-mix(in oklab, var(--color-slate-50) 50%, transparent);
  }
}
.lh-stocktake .bg-transparent {
  background-color: transparent;
}
.lh-stocktake .bg-white {
  background-color: var(--color-white);
}
.lh-stocktake .bg-white\\/10 {
  background-color: color-mix(in srgb, #fff 10%, transparent);
  @supports (color: color-mix(in lab, red, red)) {
    background-color: color-mix(in oklab, var(--color-white) 10%, transparent);
  }
}
.lh-stocktake .bg-white\\/95 {
  background-color: color-mix(in srgb, #fff 95%, transparent);
  @supports (color: color-mix(in lab, red, red)) {
    background-color: color-mix(in oklab, var(--color-white) 95%, transparent);
  }
}
.lh-stocktake .bg-gradient-to-b {
  --lh-st-gradient-position: to bottom in oklab;
  background-image: linear-gradient(var(--lh-st-gradient-stops));
}
.lh-stocktake .from-\\[\\#eef4ff\\] {
  --lh-st-gradient-from: #eef4ff;
  --lh-st-gradient-stops: var(--lh-st-gradient-via-stops, var(--lh-st-gradient-position), var(--lh-st-gradient-from) var(--lh-st-gradient-from-position), var(--lh-st-gradient-to) var(--lh-st-gradient-to-position));
}
.lh-stocktake .via-\\[\\#f8fbff\\] {
  --lh-st-gradient-via: #f8fbff;
  --lh-st-gradient-via-stops: var(--lh-st-gradient-position), var(--lh-st-gradient-from) var(--lh-st-gradient-from-position), var(--lh-st-gradient-via) var(--lh-st-gradient-via-position), var(--lh-st-gradient-to) var(--lh-st-gradient-to-position);
  --lh-st-gradient-stops: var(--lh-st-gradient-via-stops);
}
.lh-stocktake .to-\\[\\#eef5ff\\] {
  --lh-st-gradient-to: #eef5ff;
  --lh-st-gradient-stops: var(--lh-st-gradient-via-stops, var(--lh-st-gradient-position), var(--lh-st-gradient-from) var(--lh-st-gradient-from-position), var(--lh-st-gradient-to) var(--lh-st-gradient-to-position));
}
.lh-stocktake .object-contain {
  object-fit: contain;
}
.lh-stocktake .p-2 {
  padding: calc(var(--spacing) * 2);
}
.lh-stocktake .p-3 {
  padding: calc(var(--spacing) * 3);
}
.lh-stocktake .p-4 {
  padding: calc(var(--spacing) * 4);
}
.lh-stocktake .p-6 {
  padding: calc(var(--spacing) * 6);
}
.lh-stocktake .px-2 {
  padding-inline: calc(var(--spacing) * 2);
}
.lh-stocktake .px-3 {
  padding-inline: calc(var(--spacing) * 3);
}
.lh-stocktake .px-4 {
  padding-inline: calc(var(--spacing) * 4);
}
.lh-stocktake .px-6 {
  padding-inline: calc(var(--spacing) * 6);
}
.lh-stocktake .py-0\\.5 {
  padding-block: calc(var(--spacing) * 0.5);
}
.lh-stocktake .py-1 {
  padding-block: calc(var(--spacing) * 1);
}
.lh-stocktake .py-1\\.5 {
  padding-block: calc(var(--spacing) * 1.5);
}
.lh-stocktake .py-2 {
  padding-block: calc(var(--spacing) * 2);
}
.lh-stocktake .py-3 {
  padding-block: calc(var(--spacing) * 3);
}
.lh-stocktake .py-4 {
  padding-block: calc(var(--spacing) * 4);
}
.lh-stocktake .py-6 {
  padding-block: calc(var(--spacing) * 6);
}
.lh-stocktake .pt-0 {
  padding-top: calc(var(--spacing) * 0);
}
.lh-stocktake .text-center {
  text-align: center;
}
.lh-stocktake .text-left {
  text-align: left;
}
.lh-stocktake .text-2xl {
  font-size: var(--text-2xl);
  line-height: var(--lh-st-leading, var(--text-2xl--line-height));
}
.lh-stocktake .text-base {
  font-size: var(--text-base);
  line-height: var(--lh-st-leading, var(--text-base--line-height));
}
.lh-stocktake .text-lg {
  font-size: var(--text-lg);
  line-height: var(--lh-st-leading, var(--text-lg--line-height));
}
.lh-stocktake .text-sm {
  font-size: var(--text-sm);
  line-height: var(--lh-st-leading, var(--text-sm--line-height));
}
.lh-stocktake .text-xl {
  font-size: var(--text-xl);
  line-height: var(--lh-st-leading, var(--text-xl--line-height));
}
.lh-stocktake .text-xs {
  font-size: var(--text-xs);
  line-height: var(--lh-st-leading, var(--text-xs--line-height));
}
.lh-stocktake .leading-none {
  --lh-st-leading: 1;
  line-height: 1;
}
.lh-stocktake .font-normal {
  --lh-st-font-weight: var(--font-weight-normal);
  font-weight: var(--font-weight-normal);
}
.lh-stocktake .font-semibold {
  --lh-st-font-weight: var(--font-weight-semibold);
  font-weight: var(--font-weight-semibold);
}
.lh-stocktake .tracking-tight {
  --lh-st-tracking: var(--tracking-tight);
  letter-spacing: var(--tracking-tight);
}
.lh-stocktake .break-all {
  word-break: break-all;
}
.lh-stocktake .whitespace-nowrap {
  white-space: nowrap;
}
.lh-stocktake .text-amber-700 {
  color: var(--color-amber-700);
}
.lh-stocktake .text-amber-800 {
  color: var(--color-amber-800);
}
.lh-stocktake .text-amber-900 {
  color: var(--color-amber-900);
}
.lh-stocktake .text-badge-blue-foreground {
  color: var(--color-badge-blue-foreground);
}
.lh-stocktake .text-badge-emerald-foreground {
  color: var(--color-badge-emerald-foreground);
}
.lh-stocktake .text-badge-neutral-foreground {
  color: var(--color-badge-neutral-foreground);
}
.lh-stocktake .text-badge-red-foreground {
  color: var(--color-badge-red-foreground);
}
.lh-stocktake .text-blue-100 {
  color: var(--color-blue-100);
}
.lh-stocktake .text-blue-600 {
  color: var(--color-blue-600);
}
.lh-stocktake .text-blue-700 {
  color: var(--color-blue-700);
}
.lh-stocktake .text-card-foreground {
  color: var(--color-card-foreground);
}
.lh-stocktake .text-destructive {
  color: var(--color-destructive);
}
.lh-stocktake .text-foreground {
  color: var(--color-foreground);
}
.lh-stocktake .text-green-700 {
  color: var(--color-green-700);
}
.lh-stocktake .text-muted-foreground {
  color: var(--color-muted-foreground);
}
.lh-stocktake .text-primary {
  color: var(--color-primary);
}
.lh-stocktake .text-primary-foreground {
  color: var(--color-primary-foreground);
}
.lh-stocktake .text-red-600 {
  color: var(--color-red-600);
}
.lh-stocktake .text-secondary-foreground {
  color: var(--color-secondary-foreground);
}
.lh-stocktake .text-slate-300 {
  color: var(--color-slate-300);
}
.lh-stocktake .text-slate-500 {
  color: var(--color-slate-500);
}
.lh-stocktake .text-slate-600 {
  color: var(--color-slate-600);
}
.lh-stocktake .text-slate-700 {
  color: var(--color-slate-700);
}
.lh-stocktake .text-slate-900 {
  color: var(--color-slate-900);
}
.lh-stocktake .text-white {
  color: var(--color-white);
}
.lh-stocktake .tabular-nums {
  --lh-st-numeric-spacing: tabular-nums;
  font-variant-numeric: var(--lh-st-ordinal,) var(--lh-st-slashed-zero,) var(--lh-st-numeric-figure,) var(--lh-st-numeric-spacing,) var(--lh-st-numeric-fraction,);
}
.lh-stocktake .underline-offset-4 {
  text-underline-offset: 4px;
}
.lh-stocktake .opacity-70 {
  opacity: 70%;
}
.lh-stocktake .shadow-lg {
  --lh-st-shadow: var(--shadow-lg);
  box-shadow: var(--lh-st-inset-shadow), var(--lh-st-inset-ring-shadow), var(--lh-st-ring-offset-shadow), var(--lh-st-ring-shadow), var(--lh-st-shadow);
}
.lh-stocktake .shadow-sm {
  --lh-st-shadow: var(--shadow-sm);
  box-shadow: var(--lh-st-inset-shadow), var(--lh-st-inset-ring-shadow), var(--lh-st-ring-offset-shadow), var(--lh-st-ring-shadow), var(--lh-st-shadow);
}
.lh-stocktake .ring-offset-background {
  --lh-st-ring-offset-color: var(--color-background);
}
.lh-stocktake .outline {
  outline-style: var(--lh-st-outline-style);
  outline-width: 1px;
}
.lh-stocktake .filter {
  filter: var(--lh-st-blur,) var(--lh-st-brightness,) var(--lh-st-contrast,) var(--lh-st-grayscale,) var(--lh-st-hue-rotate,) var(--lh-st-invert,) var(--lh-st-saturate,) var(--lh-st-sepia,) var(--lh-st-drop-shadow,);
}
.lh-stocktake .transition-\\[color\\,box-shadow\\] {
  transition-property: color,box-shadow;
  transition-timing-function: var(--lh-st-ease, var(--default-transition-timing-function));
  transition-duration: var(--lh-st-duration, var(--default-transition-duration));
}
.lh-stocktake .transition-all {
  transition-property: all;
  transition-timing-function: var(--lh-st-ease, var(--default-transition-timing-function));
  transition-duration: var(--lh-st-duration, var(--default-transition-duration));
}
.lh-stocktake .transition-opacity {
  transition-property: opacity;
  transition-timing-function: var(--lh-st-ease, var(--default-transition-timing-function));
  transition-duration: var(--lh-st-duration, var(--default-transition-duration));
}
.lh-stocktake .duration-200 {
  --lh-st-duration: 200ms;
  transition-duration: 200ms;
}
.lh-stocktake .outline-none {
  --lh-st-outline-style: none;
  outline-style: none;
}
.lh-stocktake .\\[--stocktake-border\\:var\\(--color-blue-100\\)\\] {
  --stocktake-border: var(--color-blue-100);
}
.lh-stocktake .\\[--stocktake-divider\\:var\\(--color-slate-100\\)\\] {
  --stocktake-divider: var(--color-slate-100);
}
.lh-stocktake .\\[--stocktake-gap\\:0\\.75rem\\] {
  --stocktake-gap: 0.75rem;
}
.lh-stocktake .selection\\:bg-primary {
  & *::selection {
    background-color: var(--color-primary);
  }
  &::selection {
    background-color: var(--color-primary);
  }
}
.lh-stocktake .selection\\:text-primary-foreground {
  & *::selection {
    color: var(--color-primary-foreground);
  }
  &::selection {
    color: var(--color-primary-foreground);
  }
}
.lh-stocktake .file\\:inline-flex {
  &::file-selector-button {
    display: inline-flex;
  }
}
.lh-stocktake .file\\:h-7 {
  &::file-selector-button {
    height: calc(var(--spacing) * 7);
  }
}
.lh-stocktake .file\\:border-0 {
  &::file-selector-button {
    border-style: var(--lh-st-border-style);
    border-width: 0px;
  }
}
.lh-stocktake .file\\:bg-transparent {
  &::file-selector-button {
    background-color: transparent;
  }
}
.lh-stocktake .file\\:text-sm {
  &::file-selector-button {
    font-size: var(--text-sm);
    line-height: var(--lh-st-leading, var(--text-sm--line-height));
  }
}
.lh-stocktake .file\\:font-medium {
  &::file-selector-button {
    --lh-st-font-weight: var(--font-weight-medium);
    font-weight: var(--font-weight-medium);
  }
}
.lh-stocktake .file\\:text-foreground {
  &::file-selector-button {
    color: var(--color-foreground);
  }
}
.lh-stocktake .placeholder\\:text-muted-foreground {
  &::placeholder {
    color: var(--color-muted-foreground);
  }
}
.lh-stocktake .hover\\:bg-white\\/20 {
  &:hover {
    @media (hover: hover) {
      background-color: color-mix(in srgb, #fff 20%, transparent);
      @supports (color: color-mix(in lab, red, red)) {
        background-color: color-mix(in oklab, var(--color-white) 20%, transparent);
      }
    }
  }
}
.lh-stocktake .hover\\:text-white {
  &:hover {
    @media (hover: hover) {
      color: var(--color-white);
    }
  }
}
.lh-stocktake .not-disabled\\:hover\\:bg-accent {
  &:not(*:disabled) {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-accent);
      }
    }
  }
}
.lh-stocktake .not-disabled\\:hover\\:bg-destructive\\/90 {
  &:not(*:disabled) {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-destructive);
        @supports (color: color-mix(in lab, red, red)) {
          background-color: color-mix(in oklab, var(--color-destructive) 90%, transparent);
        }
      }
    }
  }
}
.lh-stocktake .not-disabled\\:hover\\:bg-primary\\/90 {
  &:not(*:disabled) {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-primary);
        @supports (color: color-mix(in lab, red, red)) {
          background-color: color-mix(in oklab, var(--color-primary) 90%, transparent);
        }
      }
    }
  }
}
.lh-stocktake .not-disabled\\:hover\\:bg-secondary\\/80 {
  &:not(*:disabled) {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-secondary);
        @supports (color: color-mix(in lab, red, red)) {
          background-color: color-mix(in oklab, var(--color-secondary) 80%, transparent);
        }
      }
    }
  }
}
.lh-stocktake .not-disabled\\:hover\\:text-accent-foreground {
  &:not(*:disabled) {
    &:hover {
      @media (hover: hover) {
        color: var(--color-accent-foreground);
      }
    }
  }
}
.lh-stocktake .not-disabled\\:hover\\:underline {
  &:not(*:disabled) {
    &:hover {
      @media (hover: hover) {
        text-decoration-line: underline;
      }
    }
  }
}
.lh-stocktake .focus\\:ring-2 {
  &:focus {
    --lh-st-ring-shadow: var(--lh-st-ring-inset,) 0 0 0 calc(2px + var(--lh-st-ring-offset-width)) var(--lh-st-ring-color, currentcolor);
    box-shadow: var(--lh-st-inset-shadow), var(--lh-st-inset-ring-shadow), var(--lh-st-ring-offset-shadow), var(--lh-st-ring-shadow), var(--lh-st-shadow);
  }
}
.lh-stocktake .focus\\:ring-ring {
  &:focus {
    --lh-st-ring-color: var(--color-ring);
  }
}
.lh-stocktake .focus\\:ring-offset-2 {
  &:focus {
    --lh-st-ring-offset-width: 2px;
    --lh-st-ring-offset-shadow: var(--lh-st-ring-inset,) 0 0 0 var(--lh-st-ring-offset-width) var(--lh-st-ring-offset-color);
  }
}
.lh-stocktake .focus\\:outline-hidden {
  &:focus {
    --lh-st-outline-style: none;
    outline-style: none;
    @media (forced-colors: active) {
      outline: 2px solid transparent;
      outline-offset: 2px;
    }
  }
}
.lh-stocktake .focus-visible\\:border-ring {
  &:focus-visible {
    border-color: var(--color-ring);
  }
}
.lh-stocktake .focus-visible\\:ring-\\[3px\\] {
  &:focus-visible {
    --lh-st-ring-shadow: var(--lh-st-ring-inset,) 0 0 0 calc(3px + var(--lh-st-ring-offset-width)) var(--lh-st-ring-color, currentcolor);
    box-shadow: var(--lh-st-inset-shadow), var(--lh-st-inset-ring-shadow), var(--lh-st-ring-offset-shadow), var(--lh-st-ring-shadow), var(--lh-st-shadow);
  }
}
.lh-stocktake .focus-visible\\:ring-destructive\\/20 {
  &:focus-visible {
    --lh-st-ring-color: var(--color-destructive);
    @supports (color: color-mix(in lab, red, red)) {
      --lh-st-ring-color: color-mix(in oklab, var(--color-destructive) 20%, transparent);
    }
  }
}
.lh-stocktake .focus-visible\\:ring-ring\\/20 {
  &:focus-visible {
    --lh-st-ring-color: var(--color-ring);
    @supports (color: color-mix(in lab, red, red)) {
      --lh-st-ring-color: color-mix(in oklab, var(--color-ring) 20%, transparent);
    }
  }
}
.lh-stocktake .enabled\\:hover\\:border-ring {
  &:enabled {
    &:hover {
      @media (hover: hover) {
        border-color: var(--color-ring);
      }
    }
  }
}
.lh-stocktake .enabled\\:hover\\:bg-blue-50 {
  &:enabled {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-blue-50);
      }
    }
  }
}
.lh-stocktake .enabled\\:hover\\:text-blue-700 {
  &:enabled {
    &:hover {
      @media (hover: hover) {
        color: var(--color-blue-700);
      }
    }
  }
}
.lh-stocktake .enabled\\:hover\\:opacity-100 {
  &:enabled {
    &:hover {
      @media (hover: hover) {
        opacity: 100%;
      }
    }
  }
}
.lh-stocktake .disabled\\:cursor-not-allowed {
  &:disabled {
    cursor: not-allowed;
  }
}
.lh-stocktake .disabled\\:opacity-50 {
  &:disabled {
    opacity: 50%;
  }
}
.lh-stocktake .disabled\\:opacity-100 {
  &:disabled {
    opacity: 100%;
  }
}
.lh-stocktake .has-\\[\\>svg\\]\\:px-2\\.5 {
  &:has(>svg) {
    padding-inline: calc(var(--spacing) * 2.5);
  }
}
.lh-stocktake .has-\\[\\>svg\\]\\:px-3 {
  &:has(>svg) {
    padding-inline: calc(var(--spacing) * 3);
  }
}
.lh-stocktake .has-\\[\\>svg\\]\\:px-4 {
  &:has(>svg) {
    padding-inline: calc(var(--spacing) * 4);
  }
}
.lh-stocktake .aria-invalid\\:border-destructive {
  &[aria-invalid="true"] {
    border-color: var(--color-destructive);
  }
}
.lh-stocktake .aria-invalid\\:ring-destructive\\/20 {
  &[aria-invalid="true"] {
    --lh-st-ring-color: var(--color-destructive);
    @supports (color: color-mix(in lab, red, red)) {
      --lh-st-ring-color: color-mix(in oklab, var(--color-destructive) 20%, transparent);
    }
  }
}
.lh-stocktake .data-\\[state\\=open\\]\\:bg-accent {
  &[data-state="open"] {
    background-color: var(--color-accent);
  }
}
.lh-stocktake .data-\\[state\\=open\\]\\:text-muted-foreground {
  &[data-state="open"] {
    color: var(--color-muted-foreground);
  }
}
.lh-stocktake .motion-reduce\\:\\!animate-none {
  @media (prefers-reduced-motion: reduce) {
    animation: none !important;
  }
}
.lh-stocktake .max-sm\\:max-w-\\[calc\\(100\\%-2rem\\)\\] {
  @media (width < 40rem) {
    max-width: calc(100% - 2rem);
  }
}
.lh-stocktake .sm\\:max-w-2xl {
  @media (width >= 40rem) {
    max-width: var(--container-2xl);
  }
}
.lh-stocktake .sm\\:grid-cols-4 {
  @media (width >= 40rem) {
    grid-template-columns: repeat(4, minmax(0, 1fr));
  }
}
.lh-stocktake .sm\\:flex-row {
  @media (width >= 40rem) {
    flex-direction: row;
  }
}
.lh-stocktake .sm\\:justify-end {
  @media (width >= 40rem) {
    justify-content: flex-end;
  }
}
.lh-stocktake .sm\\:text-left {
  @media (width >= 40rem) {
    text-align: left;
  }
}
.lh-stocktake .md\\:px-6 {
  @media (width >= 48rem) {
    padding-inline: calc(var(--spacing) * 6);
  }
}
.lh-stocktake .md\\:px-8 {
  @media (width >= 48rem) {
    padding-inline: calc(var(--spacing) * 8);
  }
}
.lh-stocktake .md\\:text-sm {
  @media (width >= 48rem) {
    font-size: var(--text-sm);
    line-height: var(--lh-st-leading, var(--text-sm--line-height));
  }
}
.lh-stocktake .dark\\:border-input {
  @media (prefers-color-scheme: dark) {
    border-color: var(--color-input);
  }
}
.lh-stocktake .dark\\:bg-destructive\\/60 {
  @media (prefers-color-scheme: dark) {
    background-color: var(--color-destructive);
    @supports (color: color-mix(in lab, red, red)) {
      background-color: color-mix(in oklab, var(--color-destructive) 60%, transparent);
    }
  }
}
.lh-stocktake .dark\\:bg-input\\/30 {
  @media (prefers-color-scheme: dark) {
    background-color: var(--color-input);
    @supports (color: color-mix(in lab, red, red)) {
      background-color: color-mix(in oklab, var(--color-input) 30%, transparent);
    }
  }
}
.lh-stocktake .dark\\:not-disabled\\:hover\\:bg-accent\\/50 {
  @media (prefers-color-scheme: dark) {
    &:not(*:disabled) {
      &:hover {
        @media (hover: hover) {
          background-color: var(--color-accent);
          @supports (color: color-mix(in lab, red, red)) {
            background-color: color-mix(in oklab, var(--color-accent) 50%, transparent);
          }
        }
      }
    }
  }
}
.lh-stocktake .dark\\:not-disabled\\:hover\\:bg-input\\/50 {
  @media (prefers-color-scheme: dark) {
    &:not(*:disabled) {
      &:hover {
        @media (hover: hover) {
          background-color: var(--color-input);
          @supports (color: color-mix(in lab, red, red)) {
            background-color: color-mix(in oklab, var(--color-input) 50%, transparent);
          }
        }
      }
    }
  }
}
.lh-stocktake .dark\\:focus-visible\\:ring-destructive\\/40 {
  @media (prefers-color-scheme: dark) {
    &:focus-visible {
      --lh-st-ring-color: var(--color-destructive);
      @supports (color: color-mix(in lab, red, red)) {
        --lh-st-ring-color: color-mix(in oklab, var(--color-destructive) 40%, transparent);
      }
    }
  }
}
.lh-stocktake .dark\\:aria-invalid\\:ring-destructive\\/40 {
  @media (prefers-color-scheme: dark) {
    &[aria-invalid="true"] {
      --lh-st-ring-color: var(--color-destructive);
      @supports (color: color-mix(in lab, red, red)) {
        --lh-st-ring-color: color-mix(in oklab, var(--color-destructive) 40%, transparent);
      }
    }
  }
}
.lh-stocktake .\\[\\&_svg\\]\\:pointer-events-none {
  & svg {
    pointer-events: none;
  }
}
.lh-stocktake .\\[\\&_svg\\]\\:shrink-0 {
  & svg {
    flex-shrink: 0;
  }
}
.lh-stocktake .\\[\\&_svg\\:not\\(\\[class\\*\\=\\'size-\\'\\]\\)\\]\\:size-3 {
  & svg:not([class*='size-']) {
    width: calc(var(--spacing) * 3);
    height: calc(var(--spacing) * 3);
  }
}
.lh-stocktake .\\[\\&_svg\\:not\\(\\[class\\*\\=\\'size-\\'\\]\\)\\]\\:size-3\\.5 {
  & svg:not([class*='size-']) {
    width: calc(var(--spacing) * 3.5);
    height: calc(var(--spacing) * 3.5);
  }
}
.lh-stocktake .\\[\\&_svg\\:not\\(\\[class\\*\\=\\'size-\\'\\]\\)\\]\\:size-4 {
  & svg:not([class*='size-']) {
    width: calc(var(--spacing) * 4);
    height: calc(var(--spacing) * 4);
  }
}
.lh-stocktake .\\[\\&\\>svg\\]\\:pointer-events-none {
  &>svg {
    pointer-events: none;
  }
}
.lh-stocktake .\\[\\&\\>svg\\]\\:size-3 {
  &>svg {
    width: calc(var(--spacing) * 3);
    height: calc(var(--spacing) * 3);
  }
}
.lh-stocktake .\\[a\\&\\]\\:hover\\:bg-accent {
  a& {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-accent);
      }
    }
  }
}
.lh-stocktake .\\[a\\&\\]\\:hover\\:bg-badge-blue\\/90 {
  a& {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-badge-blue);
        @supports (color: color-mix(in lab, red, red)) {
          background-color: color-mix(in oklab, var(--color-badge-blue) 90%, transparent);
        }
      }
    }
  }
}
.lh-stocktake .\\[a\\&\\]\\:hover\\:bg-badge-emerald\\/90 {
  a& {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-badge-emerald);
        @supports (color: color-mix(in lab, red, red)) {
          background-color: color-mix(in oklab, var(--color-badge-emerald) 90%, transparent);
        }
      }
    }
  }
}
.lh-stocktake .\\[a\\&\\]\\:hover\\:bg-badge-neutral\\/90 {
  a& {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-badge-neutral);
        @supports (color: color-mix(in lab, red, red)) {
          background-color: color-mix(in oklab, var(--color-badge-neutral) 90%, transparent);
        }
      }
    }
  }
}
.lh-stocktake .\\[a\\&\\]\\:hover\\:bg-badge-red\\/90 {
  a& {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-badge-red);
        @supports (color: color-mix(in lab, red, red)) {
          background-color: color-mix(in oklab, var(--color-badge-red) 90%, transparent);
        }
      }
    }
  }
}
.lh-stocktake .\\[a\\&\\]\\:hover\\:bg-destructive\\/90 {
  a& {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-destructive);
        @supports (color: color-mix(in lab, red, red)) {
          background-color: color-mix(in oklab, var(--color-destructive) 90%, transparent);
        }
      }
    }
  }
}
.lh-stocktake .\\[a\\&\\]\\:hover\\:bg-primary\\/90 {
  a& {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-primary);
        @supports (color: color-mix(in lab, red, red)) {
          background-color: color-mix(in oklab, var(--color-primary) 90%, transparent);
        }
      }
    }
  }
}
.lh-stocktake .\\[a\\&\\]\\:hover\\:bg-secondary\\/90 {
  a& {
    &:hover {
      @media (hover: hover) {
        background-color: var(--color-secondary);
        @supports (color: color-mix(in lab, red, red)) {
          background-color: color-mix(in oklab, var(--color-secondary) 90%, transparent);
        }
      }
    }
  }
}
.lh-stocktake .\\[a\\&\\]\\:hover\\:text-accent-foreground {
  a& {
    &:hover {
      @media (hover: hover) {
        color: var(--color-accent-foreground);
      }
    }
  }
}
.lh-stocktake {
  --background: hsl(0, 0%, 98%);
  --foreground: hsl(222, 47%, 11%);
  --card: hsl(0, 0%, 100%);
  --card-foreground: hsl(222, 47%, 11%);
  --popover: hsl(0, 0%, 100%);
  --popover-foreground: hsl(222, 47%, 11%);
  --primary: hsl(217, 91%, 60%);
  --primary-foreground: hsl(0, 0%, 100%);
  --secondary: hsl(204, 86%, 53%);
  --secondary-foreground: hsl(0, 0%, 100%);
  --subtle: hsl(220, 14%, 96%);
  --subtle-foreground: hsl(220, 9%, 46%);
  --muted: hsl(220, 14%, 96%);
  --muted-foreground: hsl(220, 9%, 46%);
  --accent: hsl(214, 20%, 90%);
  --accent-foreground: hsl(217, 91%, 60%);
  --destructive: hsl(354, 70%, 54%);
  --destructive-foreground: hsl(0, 0%, 100%);
  --border: hsl(214, 20%, 90%);
  --input: hsl(214, 20%, 90%);
  --success: hsl(142, 76%, 36%);
  --warning: hsl(38, 92%, 50%);
  --error: hsl(354, 70%, 54%);
  --info: hsl(217, 91%, 60%);
  --ring: hsl(202.82 89.12% 53.14%);
  --chart-1: hsl(203.89 88.28% 53.14%);
  --chart-2: hsl(159.78 100% 36.08%);
  --chart-3: hsl(42.03 92.83% 56.27%);
  --chart-4: hsl(147.14 78.5% 41.96%);
  --chart-5: hsl(341.49 75.2% 50.98%);
  --sidebar: hsl(210 16.67% 97.65%);
  --sidebar-foreground: hsl(210 25% 7.84%);
  --sidebar-primary: hsl(203.89 88.28% 53.14%);
  --sidebar-primary-foreground: hsl(0 0% 100%);
  --sidebar-accent: hsl(211.58 51.35% 92.75%);
  --sidebar-accent-foreground: hsl(203.89 88.28% 53.14%);
  --sidebar-border: hsl(205 25% 90.59%);
  --sidebar-ring: hsl(202.82 89.12% 53.14%);
  --badge-blue: hsl(203.89 88.28% 53.14% / 0.2);
  --badge-blue-foreground: hsl(203.01 87.33% 43.33%);
  --badge-neutral: hsl(217.89 10.61% 64.9% / 0.2);
  --badge-neutral-foreground: hsl(215 13.79% 34.12%);
  --badge-emerald: hsl(158.11 64.37% 51.57% / 0.2);
  --badge-emerald-foreground: hsl(160.12 84.08% 39.41%);
  --badge-amber: hsl(43.26 96.41% 56.27% / 0.2);
  --badge-amber-foreground: hsl(37.69 92.13% 50.2%);
  --badge-red: hsl(0 90.6% 70.78% / 0.2);
  --badge-red-foreground: hsl(0 72.22% 50.59%);
  --badge-violet: hsl(270 95.24% 75.29% / 0.2);
  --badge-violet-foreground: hsl(258.31 89.53% 66.27%);
  --font-sans: 'Inter', system-ui, sans-serif;
  --font-serif: 'Inter', system-ui, sans-serif;
  --font-mono: 'Inter', system-ui, sans-serif;
  --radius: 0.5rem;
  --shadow-x: 0px;
  --shadow-y: 1px;
  --shadow-blur: 3px;
  --shadow-spread: 0px;
  --shadow-opacity: 0.1;
  --shadow-color: hsl(0 0% 0% / 0.1);
  --shadow-2xs: 0 1px 2px 0 hsl(0 0% 0% / 0.05);
  --shadow-xs: 0 1px 2px 0 hsl(0 0% 0% / 0.05);
  --shadow-sm: 0 1px 3px 0 hsl(0 0% 0% / 0.1);
  --shadow: 0 1px 3px 0 hsl(0 0% 0% / 0.1);
  --shadow-md: 0 1px 3px 0 hsl(0 0% 0% / 0.1);
  --shadow-lg: 0 1px 3px 0 hsl(0 0% 0% / 0.1);
  --shadow-xl: 0 1px 3px 0 hsl(0 0% 0% / 0.1);
  --shadow-2xl: 0 1px 3px 0 hsl(0 0% 0% / 0.1);
  --tracking-normal: 0em;
  --spacing: 0.25rem;
}
.lh-stocktake .inventory-stocktake {
  --stocktake-gap: 0.75rem;
  --stocktake-border: var(--color-blue-100);
  --stocktake-divider: var(--color-slate-100);
  color: var(--foreground);
}
.lh-stocktake .stocktake-page > header p:empty {
  display: none;
}
.lh-stocktake .stocktake-page > header [role='img'] {
  width: 7rem;
  height: 2.75rem;
}
.lh-stocktake .stocktake-page > header [role='img'] + span {
  height: 2.75rem;
}
.lh-stocktake .stocktake-page > header h1 {
  font-size: 1.375rem;
}
.lh-stocktake .stocktake-workspace {
  overflow: visible;
}
.lh-stocktake .stocktake-scope-nav {
  display: flex;
  gap: 0.5rem;
  margin-bottom: 0.875rem;
  border-bottom: 1px solid var(--stocktake-divider);
  padding-bottom: 0.75rem;
}
.lh-stocktake .stocktake-scope-nav button[aria-current='page'] {
  background: var(--color-blue-50);
  color: var(--color-blue-700);
}
.lh-stocktake .stocktake-warehouse-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 0.5rem;
  padding: 0.625rem 1.25rem;
  border-block: 1px solid var(--stocktake-border);
  background: var(--color-blue-50);
  color: var(--color-slate-800);
  font-size: 0.875rem;
  font-weight: 600;
  overflow-wrap: anywhere;
}
.lh-stocktake .stocktake-warehouse-head small {
  font-weight: 400;
  color: var(--color-slate-500);
  font-variant-numeric: tabular-nums;
}
.lh-stocktake .stocktake-command {
  padding: 1rem 1.25rem 0.75rem;
}
.lh-stocktake .stocktake-command .stocktake-title {
  margin-bottom: 0.875rem;
}
.lh-stocktake .stocktake-command .stocktake-building-nav {
  margin-bottom: 0;
  padding: 0;
  border: 0;
  background: transparent;
  gap: 0.5rem;
}
.lh-stocktake .stocktake-command-actions {
  display: flex;
  align-items: center;
  gap: 0.5rem;
  flex-wrap: wrap;
}
.lh-stocktake .stocktake-command .stocktake-building-nav button {
  min-width: 6.25rem;
  height: 2.25rem;
  border-color: var(--stocktake-border);
  background: var(--card);
  font-weight: 500;
}
.lh-stocktake .stocktake-command .stocktake-building-nav button[aria-pressed='true'] {
  border-color: var(--color-blue-500);
  background: var(--color-blue-50);
  color: var(--color-blue-700);
}
.lh-stocktake .stocktake-generation {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 0.5rem;
  padding: 0.625rem 1.25rem;
  border-bottom: 1px solid var(--stocktake-border);
  background: var(--color-blue-50);
  color: var(--color-blue-700);
  font-size: 0.8125rem;
}
.lh-stocktake .stocktake-generation-error {
  background: var(--destructive);
  @supports (color: color-mix(in lab, red, red)) {
    background: color-mix(in srgb, var(--destructive) 5%, var(--card));
  }
  color: var(--destructive);
}
.lh-stocktake .stocktake-title, .lh-stocktake .stocktake-title-left, .lh-stocktake .stocktake-toolbar, .lh-stocktake .stocktake-footer, .lh-stocktake .stocktake-footer > div, .lh-stocktake .stocktake-filter {
  display: flex;
  align-items: center;
  gap: var(--stocktake-gap);
  flex-wrap: wrap;
}
.lh-stocktake .stocktake-title {
  justify-content: space-between;
  margin-bottom: 1rem;
}
.lh-stocktake .stocktake-title h2 {
  font-size: 1.125rem;
  font-weight: 600;
}
.lh-stocktake .stocktake-title input {
  width: 10rem;
  border-color: var(--stocktake-border);
  background: var(--card);
}
.lh-stocktake .stocktake-building-nav {
  display: flex;
  gap: 0.375rem;
  flex-wrap: wrap;
  margin-bottom: 1rem;
  padding: 0.375rem;
  border: 1px solid var(--stocktake-border);
  border-radius: var(--radius);
  background: var(--card);
  @supports (color: color-mix(in lab, red, red)) {
    background: color-mix(in srgb, var(--card) 90%, transparent);
  }
}
.lh-stocktake .stocktake-building-nav button {
  min-width: 6rem;
  gap: 0.75rem;
  color: var(--color-slate-600);
  border: 1px solid transparent;
  font-weight: 600;
}
.lh-stocktake .stocktake-building-nav button[aria-pressed='true'] {
  color: var(--color-blue-700);
  border-color: var(--stocktake-border);
  background: var(--color-blue-50);
  box-shadow: var(--shadow-xs);
}
.lh-stocktake .stocktake-building-nav button span {
  font-size: 0.75rem;
  font-variant-numeric: tabular-nums;
}
.lh-stocktake .stocktake-list {
  gap: 0;
  padding: 0;
  border-radius: var(--radius);
}
.lh-stocktake .stocktake-list-header {
  padding: 1rem 1.25rem;
  gap: 0.875rem;
}
.lh-stocktake .stocktake-list-title {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 0.5rem;
  font-size: 1rem;
  font-weight: 700;
  line-height: 1.5;
  letter-spacing: normal;
}
.lh-stocktake .stocktake-toolbar {
  justify-content: space-between;
}
.lh-stocktake .stocktake-filter {
  gap: 0.25rem;
}
.lh-stocktake .stocktake-filter button {
  color: var(--color-slate-600);
  border: 1px solid transparent;
}
.lh-stocktake .stocktake-filter button[aria-pressed='true'] {
  background: var(--v2-palette-selection, var(--color-blue-50));
  border-color: var(--v2-palette-accent, var(--color-blue-500));
  color: var(--v2-palette-accent-text, var(--color-blue-700));
  box-shadow: var(--shadow-xs);
}
.lh-stocktake .stocktake-filter-summary {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: .25rem;
  font-size: .8125rem;
  font-variant-numeric: tabular-nums;
  color: var(--muted-foreground);
}
.lh-stocktake .stocktake-filter-summary button {
  color: var(--v2-palette-accent-text, var(--color-blue-700));
}
.lh-stocktake .stocktake-command-actions label,.lh-stocktake .stocktake-command-actions select {
  min-width: 0;
  max-width: 100%;
}
.lh-stocktake .stocktake-command-actions label {
  white-space: nowrap;
}
.lh-stocktake .stocktake-building-nav button span {
  font-variant-numeric: tabular-nums;
}
.lh-stocktake .stocktake-progress {
  font-size: 0.75rem;
  font-weight: 400;
  color: var(--muted-foreground);
  margin-left: 0.5rem;
  font-variant-numeric: tabular-nums;
}
.lh-stocktake .stocktake-search {
  position: relative;
  width: 20rem;
  max-width: 100%;
}
.lh-stocktake .stocktake-search svg {
  position: absolute;
  top: 0.625rem;
  left: 0.625rem;
  width: 1rem;
  height: 1rem;
  color: var(--muted-foreground);
}
.lh-stocktake .stocktake-search input {
  padding-left: 2rem;
  border-color: var(--stocktake-border);
  background: var(--card);
}
.lh-stocktake .stocktake-row {
  display: grid;
  grid-template-columns: minmax(10rem, 2fr) minmax(5rem, 0.9fr) 3.5rem 5rem minmax(11rem, 0.86fr) 3.5rem minmax(8rem, 1.1fr) 7rem;
  align-items: center;
  gap: 0.625rem;
  padding: 0.625rem 1.25rem;
  border-top: 1px solid var(--stocktake-divider);
  font-size: 0.875rem;
}
.lh-stocktake .stocktake-row:not(.stocktake-column-head):hover {
  background: color-mix(in srgb, oklch(97% 0.014 254.604) 40%, transparent);
  @supports (color: color-mix(in lab, red, red)) {
    background: color-mix(in srgb, var(--color-blue-50) 40%, transparent);
  }
}
.lh-stocktake .stocktake-row input {
  height: 2rem;
  font-size: 0.8125rem;
  padding-inline: 0.5rem;
  background: var(--card);
  border-color: var(--stocktake-border);
}
.lh-stocktake .stocktake-row input:focus-visible, .lh-stocktake .stocktake-title input:focus-visible, .lh-stocktake .stocktake-search input:focus-visible {
  border-color: var(--color-blue-500);
  --lh-st-ring-color: color-mix(in srgb, oklch(62.3% 0.214 259.815) 20%, transparent);
  @supports (color: color-mix(in lab, red, red)) {
    --lh-st-ring-color: color-mix(in srgb, var(--color-blue-500) 20%, transparent);
  }
}
.lh-stocktake .stocktake-item {
  min-width: 0;
}
.lh-stocktake .stocktake-item strong {
  display: block;
  font-weight: 600;
  overflow-wrap: anywhere;
}
.lh-stocktake .stocktake-item small, .lh-stocktake .stocktake-confirmed-time {
  display: block;
  color: var(--muted-foreground);
  font-size: 0.75rem;
  overflow-wrap: anywhere;
  margin-top: 0.125rem;
}
.lh-stocktake .stocktake-location {
  font-size: 0.75rem;
  color: var(--color-slate-600);
  overflow-wrap: anywhere;
}
.lh-stocktake .stocktake-number {
  text-align: right;
  font-variant-numeric: tabular-nums;
}
.lh-stocktake .stocktake-number small {
  color: var(--muted-foreground);
  margin-left: 0.25rem;
}
.lh-stocktake .stocktake-difference {
  color: var(--destructive);
  font-weight: 500;
}
.lh-stocktake .stocktake-reasons {
  display: flex;
  gap: 0.2rem;
  flex-wrap: wrap;
}
.lh-stocktake .stocktake-reasons [data-slot='badge'] {
  font-size: 0.6875rem;
  padding: 0.125rem 0.375rem;
  border-radius: var(--radius);
}
.lh-stocktake .stocktake-row-actions {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: 0.125rem;
}
.lh-stocktake .stocktake-row-actions button {
  height: 1.875rem;
  padding-inline: 0.5rem;
  font-size: 0.75rem;
}
.lh-stocktake .stocktake-column-head {
  padding-block: 0.75rem;
  background: color-mix(in srgb, oklch(98.4% 0.003 247.858) 80%, transparent);
  @supports (color: color-mix(in lab, red, red)) {
    background: color-mix(in srgb, var(--color-slate-50) 80%, transparent);
  }
  font-size: 0.75rem;
  font-weight: 600;
  color: var(--muted-foreground);
}
.lh-stocktake .stocktake-action-head {
  text-align: right;
}
.lh-stocktake .stocktake-line-note {
  grid-column: 1/-1;
  display: flex;
  align-items: center;
  gap: 0.75rem;
  font-size: 0.75rem;
}
.lh-stocktake .stocktake-line-note > span {
  flex-shrink: 0;
}
.lh-stocktake .stocktake-line-note input {
  min-width: 0;
}
.lh-stocktake .stocktake-line-feedback {
  grid-column: 1/-1;
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 0.5rem;
  font-size: 0.75rem;
  color: var(--muted-foreground);
}
.lh-stocktake .stocktake-line-feedback[role='alert'], .lh-stocktake .stocktake-error {
  color: var(--destructive);
}
.lh-stocktake .stocktake-error {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 0.75rem;
  margin-bottom: 1rem;
  padding: 0.75rem 1rem;
  border: 1px solid var(--destructive);
  @supports (color: color-mix(in lab, red, red)) {
    border: 1px solid color-mix(in srgb, var(--destructive) 20%, transparent);
  }
  border-radius: var(--radius);
  background: var(--destructive);
  @supports (color: color-mix(in lab, red, red)) {
    background: color-mix(in srgb, var(--destructive) 5%, var(--card));
  }
}
.lh-stocktake .stocktake-footer {
  padding: 0.75rem 1.25rem;
  justify-content: space-between;
  border-top: 1px solid var(--stocktake-divider);
  font-size: 0.75rem;
  color: var(--muted-foreground);
}
.lh-stocktake .stocktake-empty {
  padding: 2rem 1rem;
  min-height: 8rem;
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 1rem;
  color: var(--muted-foreground);
  border-color: var(--stocktake-border);
  box-shadow: var(--shadow-sm);
}
.lh-stocktake .stocktake-shortfall {
  padding: 0.5rem 0.875rem;
  font-size: 0.75rem;
  color: var(--destructive);
}
.lh-stocktake .stocktake-person {
  position: relative;
  min-width: 0;
}
.lh-stocktake .stocktake-person-results {
  position: absolute;
  z-index: 40;
  top: 100%;
  margin-top: 0.25rem;
  min-width: 100%;
  width: max-content;
  max-width: 18rem;
  max-height: 15rem;
  overflow: auto;
  border: 1px solid var(--stocktake-border);
  border-radius: 0.5rem;
  background: var(--popover);
  color: var(--popover-foreground);
  box-shadow: 0 0.25rem 0.75rem var(--foreground);
  @supports (color: color-mix(in lab, red, red)) {
    box-shadow: 0 0.25rem 0.75rem color-mix(in srgb, var(--foreground) 12%, transparent);
  }
}
.lh-stocktake .stocktake-person-results button {
  display: block;
  width: 100%;
  text-align: left;
  padding: 0.5rem 0.75rem;
}
.lh-stocktake .stocktake-person-results button:hover, .lh-stocktake .stocktake-person-results button:focus-visible {
  background: var(--muted);
}
.lh-stocktake .stocktake-person-results small {
  display: block;
  color: var(--muted-foreground);
  font-size: 0.6875rem;
}
.lh-stocktake .stocktake-person-results p {
  padding: 0.75rem;
  font-size: 0.75rem;
}
.lh-stocktake .stocktake-mobile-label, .lh-stocktake .stocktake-mobile-location {
  display: none;
}
.lh-stocktake .stocktake-photo-hint {
  margin: 0;
  padding: .4rem 1.25rem;
  color: var(--muted-foreground);
  font-size: .75rem;
}
.lh-stocktake .stocktake-photo-row:focus-visible, .lh-stocktake .stocktake-photo-row.is-dragging {
  outline: 2px solid var(--color-blue-500);
  outline-offset: -2px;
}
.lh-stocktake .stocktake-photo-row.is-dragging {
  background: var(--color-blue-50);
}
.lh-stocktake .stocktake-actual {
  display: flex;
  min-width: 0;
  align-items: flex-end;
  gap: .375rem;
}
.lh-stocktake .stocktake-actual > label {
  flex: 1 1 auto;
  min-width: 0;
}
.lh-stocktake .stocktake-evidence, .lh-stocktake .stocktake-evidence-strip {
  display: flex;
  min-width: 0;
  align-items: center;
  gap: .2rem;
}
.lh-stocktake .stocktake-evidence {
  flex: 0 0 auto;
}
.lh-stocktake .stocktake-evidence-strip {
  margin-top: .25rem;
  max-width: min(100%, 8rem);
  overflow-x: auto;
  overscroll-behavior-inline: contain;
  scrollbar-width: thin;
}
.lh-stocktake .stocktake-evidence-action {
  flex: 0 0 auto;
  width: 1.85rem;
  height: 1.85rem;
}
.lh-stocktake .stocktake-evidence-status {
  display: inline-flex;
  align-items: center;
  gap: .3rem;
  color: var(--muted-foreground);
  font-size: .75rem;
}
.lh-stocktake .stocktake-evidence button svg, .lh-stocktake .stocktake-evidence-status svg {
  width: 1rem;
  height: 1rem;
}
.lh-stocktake .stocktake-evidence-thumb {
  position: relative;
  display: grid;
  place-items: center;
  flex: 0 0 auto;
  width: 2rem;
  height: 2rem;
  padding: 0;
  overflow: hidden;
  border: 1px solid var(--stocktake-border);
  border-radius: .375rem;
  color: var(--muted-foreground);
  background: var(--muted);
  cursor: zoom-in;
}
.lh-stocktake .stocktake-evidence-thumb img {
  width: 100%;
  height: 100%;
  object-fit: cover;
}
.lh-stocktake .stocktake-evidence-count {
  position: absolute;
  right: 0;
  bottom: 0;
  padding-inline: .2rem;
  border-top-left-radius: .2rem;
  background: rgb(15 23 42 / 80%);
  color: white;
  font-size: .625rem;
  line-height: .9rem;
}
.lh-stocktake .stocktake-evidence-error {
  grid-column: 1 / -1;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: .4rem;
  color: var(--destructive);
  overflow-wrap: anywhere;
  font-size: .75rem;
}
@media (pointer: coarse) {
  .lh-stocktake .stocktake-photo-hint {
    display: none;
  }
  .lh-stocktake .stocktake-evidence-action {
    width: 2.75rem;
    height: 2.75rem;
  }
  .lh-stocktake .stocktake-evidence-thumb {
    width: 2.15rem;
    height: 2.15rem;
  }
}
@media (max-width: 1100px) {
  .lh-stocktake .stocktake-row {
    grid-template-columns: minmax(5rem, 1.8fr) 3rem 3.5rem 10.5rem 3rem minmax(6rem, 1fr) 6rem;
    gap: 0.5rem;
  }
  .lh-stocktake .stocktake-location {
    display: none;
  }
  .lh-stocktake .stocktake-mobile-location {
    display: block;
    font-size: 0.6875rem;
    color: var(--muted-foreground);
  }
}
@media (max-width: 760px) {
  .lh-stocktake .stocktake-page > header {
    display: grid;
    grid-template-columns: minmax(0,1fr) auto;
    gap: .35rem;
  }
  .lh-stocktake .stocktake-page > header > div {
    gap: .45rem;
    min-width: 0;
  }
  .lh-stocktake .stocktake-page > header > div > svg {
    width: 1.25rem;
    flex: none;
  }
  .lh-stocktake .stocktake-page > header > button {
    padding-inline: .55rem;
  }
  .lh-stocktake .inventory-stocktake {
    padding: .5rem 0;
  }
  .lh-stocktake .stocktake-command {
    padding: .65rem;
  }
  .lh-stocktake .stocktake-scope-nav {
    margin-bottom: .5rem;
    padding-bottom: .5rem;
  }
  .lh-stocktake .stocktake-scope-nav button {
    flex: 1;
    min-height: 2.4rem;
  }
  .lh-stocktake .stocktake-command .stocktake-title {
    margin-bottom: .5rem;
  }
  .lh-stocktake .stocktake-title-left h2 {
    font-size: 1rem;
  }
  .lh-stocktake .stocktake-command-actions {
    width: 100%;
    display: grid;
    grid-template-columns: minmax(0,1fr) auto;
    gap: .4rem;
  }
  .lh-stocktake .stocktake-command-actions > label {
    grid-column: 1;
    grid-row: 2;
  }
  .lh-stocktake .stocktake-command-actions select {
    flex: 1;
    min-height: 2.25rem;
  }
  .lh-stocktake .stocktake-command-actions > [role='group'] {
    grid-column: 1/-1;
    grid-row: 1;
    min-width: 0;
  }
  .lh-stocktake .stocktake-command-actions > [role='group'] input {
    width: 0;
    min-width: 0;
    flex: 1 1 auto;
    text-align: center;
  }
  .lh-stocktake .stocktake-command-actions > [role='group'] button {
    width: 2.5rem;
    min-height: 2.25rem;
    flex: none;
  }
  .lh-stocktake .stocktake-command-actions > button {
    min-height: 2.25rem;
    padding-inline: .5rem;
  }
  .lh-stocktake .stocktake-command-actions > button[aria-label='\u5237\u65B0\u76D8\u70B9\u72B6\u6001'] {
    grid-column: 2;
    grid-row: 2;
  }
  .lh-stocktake .stocktake-command-actions > button:only-of-type {
    justify-self: end;
  }
  .lh-stocktake .stocktake-command .stocktake-building-nav {
    display: grid;
    grid-template-columns: repeat(auto-fit,minmax(min(100%,6.1rem),1fr));
    gap: .35rem;
  }
  .lh-stocktake .stocktake-command .stocktake-building-nav button {
    min-width: 4.5rem;
    padding-inline: 0.625rem;
  }
  .lh-stocktake .stocktake-generation {
    padding-inline: 0.75rem;
  }
  .lh-stocktake .stocktake-row {
    grid-template-columns: minmax(0, .85fr) minmax(8.25rem, 2.2fr) minmax(0, .65fr);
    gap: 0.625rem;
    padding: 0.75rem;
  }
  .lh-stocktake .stocktake-column-head {
    display: none;
  }
  .lh-stocktake .stocktake-item {
    grid-column: span 2;
  }
  .lh-stocktake .stocktake-reasons {
    justify-content: flex-end;
  }
  .lh-stocktake .stocktake-mobile-label {
    display: block;
    color: var(--muted-foreground);
    font-size: 0.6875rem;
    margin-bottom: 0.2rem;
  }
  .lh-stocktake .stocktake-number {
    text-align: left;
  }
  .lh-stocktake .stocktake-confirmer {
    grid-column: span 2;
  }
  .lh-stocktake .stocktake-row-actions {
    align-self: end;
  }
  .lh-stocktake .stocktake-row input {
    height: 2.25rem;
    font-size: 1rem;
  }
  .lh-stocktake .stocktake-row-actions {
    gap: 0.25rem;
    flex-wrap: wrap;
  }
  .lh-stocktake .stocktake-person-results {
    width: 100%;
  }
  .lh-stocktake .stocktake-title {
    gap: 0.5rem;
  }
  .lh-stocktake .stocktake-title h2 {
    font-size: 1.125rem;
  }
  .lh-stocktake .stocktake-title input {
    width: 9rem;
  }
  .lh-stocktake .stocktake-toolbar {
    gap: 0.5rem;
  }
  .lh-stocktake .stocktake-filter {
    display: grid;
    grid-template-columns: repeat(4,minmax(0,1fr));
    width: 100%;
  }
  .lh-stocktake .stocktake-filter button {
    min-height: 2.25rem;
    padding-inline: .25rem;
  }
  .lh-stocktake .stocktake-filter button:first-child {
    grid-row: span 2;
    height: 100%;
  }
  .lh-stocktake .stocktake-list-header {
    padding: .65rem;
    gap: .45rem;
  }
  .lh-stocktake .stocktake-list-title {
    gap: .25rem .65rem;
    font-size: .9375rem;
  }
  .lh-stocktake .stocktake-photo-hint {
    display: none;
  }
  .lh-stocktake .stocktake-list-title .stocktake-progress {
    margin-left: 0;
  }
  .lh-stocktake .stocktake-building-nav button {
    min-width: 5rem;
    flex: 1;
    gap: 0.375rem;
  }
  .lh-stocktake .stocktake-search {
    max-width: none;
    flex: 1 1 14rem;
    min-width: min(100%,11rem);
  }
  .lh-stocktake .stocktake-search input {
    font-size: .875rem;
  }
  .lh-stocktake .stocktake-filter-summary button {
    padding-inline: .25rem;
    font-size: .75rem;
  }
  .lh-stocktake .stocktake-row {
    scroll-margin-block: 4.5rem 6rem;
  }
  .lh-stocktake .stocktake-page :is(button,input,select,textarea) {
    scroll-margin-block: 4.5rem 6rem;
  }
  .lh-stocktake .stocktake-footer {
    padding: .6rem;
    gap: .5rem;
  }
  .lh-stocktake .stocktake-footer > div {
    gap: 0.25rem;
  }
}
@media (pointer: coarse) {
  .lh-stocktake .stocktake-row-actions button, .lh-stocktake .stocktake-person-results button {
    min-height: 2.75rem;
  }
}
@property --lh-st-translate-x {
  syntax: "*";
  inherits: false;
  initial-value: 0;
}
@property --lh-st-translate-y {
  syntax: "*";
  inherits: false;
  initial-value: 0;
}
@property --lh-st-translate-z {
  syntax: "*";
  inherits: false;
  initial-value: 0;
}
@property --lh-st-space-y-reverse {
  syntax: "*";
  inherits: false;
  initial-value: 0;
}
@property --lh-st-divide-y-reverse {
  syntax: "*";
  inherits: false;
  initial-value: 0;
}
@property --lh-st-border-style {
  syntax: "*";
  inherits: false;
  initial-value: solid;
}
@property --lh-st-gradient-position {
  syntax: "*";
  inherits: false;
}
@property --lh-st-gradient-from {
  syntax: "<color>";
  inherits: false;
  initial-value: #0000;
}
@property --lh-st-gradient-via {
  syntax: "<color>";
  inherits: false;
  initial-value: #0000;
}
@property --lh-st-gradient-to {
  syntax: "<color>";
  inherits: false;
  initial-value: #0000;
}
@property --lh-st-gradient-stops {
  syntax: "*";
  inherits: false;
}
@property --lh-st-gradient-via-stops {
  syntax: "*";
  inherits: false;
}
@property --lh-st-gradient-from-position {
  syntax: "<length-percentage>";
  inherits: false;
  initial-value: 0%;
}
@property --lh-st-gradient-via-position {
  syntax: "<length-percentage>";
  inherits: false;
  initial-value: 50%;
}
@property --lh-st-gradient-to-position {
  syntax: "<length-percentage>";
  inherits: false;
  initial-value: 100%;
}
@property --lh-st-leading {
  syntax: "*";
  inherits: false;
}
@property --lh-st-font-weight {
  syntax: "*";
  inherits: false;
}
@property --lh-st-tracking {
  syntax: "*";
  inherits: false;
}
@property --lh-st-ordinal {
  syntax: "*";
  inherits: false;
}
@property --lh-st-slashed-zero {
  syntax: "*";
  inherits: false;
}
@property --lh-st-numeric-figure {
  syntax: "*";
  inherits: false;
}
@property --lh-st-numeric-spacing {
  syntax: "*";
  inherits: false;
}
@property --lh-st-numeric-fraction {
  syntax: "*";
  inherits: false;
}
@property --lh-st-shadow {
  syntax: "*";
  inherits: false;
  initial-value: 0 0 #0000;
}
@property --lh-st-shadow-color {
  syntax: "*";
  inherits: false;
}
@property --lh-st-shadow-alpha {
  syntax: "<percentage>";
  inherits: false;
  initial-value: 100%;
}
@property --lh-st-inset-shadow {
  syntax: "*";
  inherits: false;
  initial-value: 0 0 #0000;
}
@property --lh-st-inset-shadow-color {
  syntax: "*";
  inherits: false;
}
@property --lh-st-inset-shadow-alpha {
  syntax: "<percentage>";
  inherits: false;
  initial-value: 100%;
}
@property --lh-st-ring-color {
  syntax: "*";
  inherits: false;
}
@property --lh-st-ring-shadow {
  syntax: "*";
  inherits: false;
  initial-value: 0 0 #0000;
}
@property --lh-st-inset-ring-color {
  syntax: "*";
  inherits: false;
}
@property --lh-st-inset-ring-shadow {
  syntax: "*";
  inherits: false;
  initial-value: 0 0 #0000;
}
@property --lh-st-ring-inset {
  syntax: "*";
  inherits: false;
}
@property --lh-st-ring-offset-width {
  syntax: "<length>";
  inherits: false;
  initial-value: 0px;
}
@property --lh-st-ring-offset-color {
  syntax: "*";
  inherits: false;
  initial-value: #fff;
}
@property --lh-st-ring-offset-shadow {
  syntax: "*";
  inherits: false;
  initial-value: 0 0 #0000;
}
@property --lh-st-outline-style {
  syntax: "*";
  inherits: false;
  initial-value: solid;
}
@property --lh-st-blur {
  syntax: "*";
  inherits: false;
}
@property --lh-st-brightness {
  syntax: "*";
  inherits: false;
}
@property --lh-st-contrast {
  syntax: "*";
  inherits: false;
}
@property --lh-st-grayscale {
  syntax: "*";
  inherits: false;
}
@property --lh-st-hue-rotate {
  syntax: "*";
  inherits: false;
}
@property --lh-st-invert {
  syntax: "*";
  inherits: false;
}
@property --lh-st-opacity {
  syntax: "*";
  inherits: false;
}
@property --lh-st-saturate {
  syntax: "*";
  inherits: false;
}
@property --lh-st-sepia {
  syntax: "*";
  inherits: false;
}
@property --lh-st-drop-shadow {
  syntax: "*";
  inherits: false;
}
@property --lh-st-drop-shadow-color {
  syntax: "*";
  inherits: false;
}
@property --lh-st-drop-shadow-alpha {
  syntax: "<percentage>";
  inherits: false;
  initial-value: 100%;
}
@property --lh-st-drop-shadow-size {
  syntax: "*";
  inherits: false;
}
@property --lh-st-duration {
  syntax: "*";
  inherits: false;
}
@keyframes lh-stocktake-spin {
  to {
    transform: rotate(360deg);
  }
}
@supports ((-webkit-hyphens: none) and (not (margin-trim: inline))) or ((-moz-orient: inline) and (not (color:rgb(from red r g b)))) {
  .lh-stocktake *, .lh-stocktake ::before, .lh-stocktake ::after, .lh-stocktake ::backdrop {
    --lh-st-translate-x: 0;
    --lh-st-translate-y: 0;
    --lh-st-translate-z: 0;
    --lh-st-space-y-reverse: 0;
    --lh-st-divide-y-reverse: 0;
    --lh-st-border-style: solid;
    --lh-st-gradient-position: initial;
    --lh-st-gradient-from: #0000;
    --lh-st-gradient-via: #0000;
    --lh-st-gradient-to: #0000;
    --lh-st-gradient-stops: initial;
    --lh-st-gradient-via-stops: initial;
    --lh-st-gradient-from-position: 0%;
    --lh-st-gradient-via-position: 50%;
    --lh-st-gradient-to-position: 100%;
    --lh-st-leading: initial;
    --lh-st-font-weight: initial;
    --lh-st-tracking: initial;
    --lh-st-ordinal: initial;
    --lh-st-slashed-zero: initial;
    --lh-st-numeric-figure: initial;
    --lh-st-numeric-spacing: initial;
    --lh-st-numeric-fraction: initial;
    --lh-st-shadow: 0 0 #0000;
    --lh-st-shadow-color: initial;
    --lh-st-shadow-alpha: 100%;
    --lh-st-inset-shadow: 0 0 #0000;
    --lh-st-inset-shadow-color: initial;
    --lh-st-inset-shadow-alpha: 100%;
    --lh-st-ring-color: initial;
    --lh-st-ring-shadow: 0 0 #0000;
    --lh-st-inset-ring-color: initial;
    --lh-st-inset-ring-shadow: 0 0 #0000;
    --lh-st-ring-inset: initial;
    --lh-st-ring-offset-width: 0px;
    --lh-st-ring-offset-color: #fff;
    --lh-st-ring-offset-shadow: 0 0 #0000;
    --lh-st-outline-style: solid;
    --lh-st-blur: initial;
    --lh-st-brightness: initial;
    --lh-st-contrast: initial;
    --lh-st-grayscale: initial;
    --lh-st-hue-rotate: initial;
    --lh-st-invert: initial;
    --lh-st-opacity: initial;
    --lh-st-saturate: initial;
    --lh-st-sepia: initial;
    --lh-st-drop-shadow: initial;
    --lh-st-drop-shadow-color: initial;
    --lh-st-drop-shadow-alpha: 100%;
    --lh-st-drop-shadow-size: initial;
    --lh-st-duration: initial;
  }
}
`;var De=E(re(),1);function C2(e,t){let a=e?.principal;if(!a?.accountId||!a.role||!a.effectiveAuthorization||!Array.isArray(e.allowedBuildings)||e.allowedBuildings.some(s=>!ji.includes(s)))throw new Error("\u706F\u5854\u672A\u8FD4\u56DE\u6709\u6548\u7684\u76D8\u70B9\u8D26\u53F7\u6216\u697C\u680B\u8303\u56F4");let o=[...new Set(e.allowedBuildings)];if(!Za(a,"read"))throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u67E5\u770B\u6743\u9650");if(!o.length)throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u53EF\u76D8\u70B9\u7684\u697C\u680B");let{mode:r,readOnlyReason:l}=e;return{principal:{...a,stocktakeReadOnly:t||r!=="active"&&r!=="fixture"||l==="unverified-ledger",stocktakeImpersonating:t},allowedBuildings:o,mode:r,readOnlyReason:l,historyMissing:e.historyMissing===!0,historyRestoring:e.historyRestoring===!0,canImportHistory:r==="readonly"&&e.canImportHistory===!0}}function I2({canImport:e,reload:t}){let[a,o]=(0,et.useState)(null),[r,l]=(0,et.useState)(""),[n,s]=(0,et.useState)(!1),u=(0,et.useRef)(null);(0,et.useEffect)(()=>()=>u.current?.abort(),[]);async function i(){if(!e||!a||u.current)return;let c=new AbortController;u.current=c,s(!0),l("");try{await Ft.post("/api/inventory-management/stocktake/history-snapshot",a,{headers:{"Content-Type":"application/octet-stream"},signal:c.signal,timeout:9e4}),c.signal.aborted||await t(!0)}catch(d){if(c.signal.aborted)return;let p=d?.response,g=p?.data?.message;l(typeof g=="string"&&g?g:"\u672A\u80FD\u786E\u8BA4\u4E0A\u4F20\u7ED3\u679C\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u540E\u91CD\u8BD5"),p?.status===403&&await t()}finally{u.current=null,c.signal.aborted||s(!1)}}return(0,De.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,De.jsx)("h2",{className:"font-semibold",children:"\u76D8\u70B9\u5386\u53F2\u5FEB\u7167\u5C1A\u672A\u5B89\u88C5"}),e?(0,De.jsxs)(De.Fragment,{children:[(0,De.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,De.jsx)("span",{children:"\u9009\u62E9\u672A\u7ECF\u538B\u7F29\u7684\u539F\u59CB JSON \u5FEB\u7167\uFF08\u539F\u540D inventory-stocktake-ledger.json\uFF09"}),(0,De.jsx)(Na,{type:"file",accept:".json,application/json",disabled:n,onChange:c=>{o(c.currentTarget.files?.[0]??null),l("")}})]}),(0,De.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u4EC5\u63A5\u53D7\u4E0E\u5168\u666F\u505C\u5199\u65F6\u6838\u9A8C\u7ED3\u679C\u4E00\u81F4\u7684\u5FEB\u7167\u3002"})]}):(0,De.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u7BA1\u7406\u5458\u5B89\u88C5\u540E\uFF0C\u8BF7\u5237\u65B0\u67E5\u770B\u76D8\u70B9\u8BB0\u5F55\u3002"}),r&&(0,De.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:r}),(0,De.jsxs)("div",{className:"flex flex-wrap gap-2",children:[e&&(0,De.jsx)($,{type:"button",size:"sm",disabled:!a||n,onClick:i,children:n?"\u6B63\u5728\u4E0A\u4F20\u2026":"\u4E0A\u4F20\u5386\u53F2\u5FEB\u7167"}),(0,De.jsx)($,{type:"button",size:"sm",variant:"outline",disabled:n,onClick:()=>void t(),children:"\u5237\u65B0\u72B6\u6001"})]})]})}function w2({options:e,session:t}){let[a,o]=(0,et.useState)(e.readUrl);(0,et.useEffect)(()=>{let v=()=>o(e.readUrl());return window.addEventListener("popstate",v),()=>window.removeEventListener("popstate",v)},[e]);let r=(0,et.useMemo)(()=>new URL(a,window.location.origin),[a]),l=r.searchParams.get("scope"),n=l==="review"?"review":"sample",s=r.searchParams.get("month"),u=mu(s),i=r.searchParams.get("building"),c=i&&t.allowedBuildings.includes(i)?i:t.allowedBuildings[0],d=r.searchParams.get("filter"),[p]=(0,et.useState)(()=>new $e(t.principal,t.principal.stocktakeReadOnly?null:void 0));(0,et.useEffect)(()=>{function v(x){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...p.values()].some(f=>f.dirty)&&(x.preventDefault(),x.returnValue="")}return window.addEventListener("beforeunload",v),()=>window.removeEventListener("beforeunload",v)},[p]);function g(v,x=!1){let f=new URL(e.readUrl(),window.location.origin);f.searchParams.set("scope",n==="sample"?"focus":"review"),f.searchParams.set("month",u),f.searchParams.set("building",c),f.searchParams.delete("filter");for(let[m,h]of Object.entries(v))f.searchParams.set(m,h);e.navigate("/stocktake?"+f.searchParams.toString(),x),o(e.readUrl())}let S=i!==null&&!t.allowedBuildings.includes(i)?"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u67E5\u770B\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u697C\u680B":s!==null&&s!==u?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u6708\u4EFD\u65E0\u6548":l!==null&&!["sample","focus","review"].includes(l)?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u7C7B\u578B\u65E0\u6548":"";return S?(0,De.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,De.jsx)("p",{role:"alert",children:S}),(0,De.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>g({},!0),children:["\u6253\u5F00",u," \xB7 ",c,n==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8"]})]}):(0,De.jsx)(Ls.Provider,{value:t.principal,children:(0,De.jsx)(Kp,{month:u,scope:n,initialBuilding:c,initialFilter:d,allowedBuildings:t.allowedBuildings,drafts:p,onBack:e.onBack,readOnlyReason:t.readOnlyReason,onBuildingChange:v=>g({building:v}),onMonthChange:v=>g({month:v}),onScopeChange:v=>g({scope:v==="sample"?"focus":"review"})})})}function R2({options:e}){let t=!!e.impersonationId,[a,o]=(0,et.useState)(null),[r,l]=(0,et.useState)(""),n=(0,et.useRef)(null),s=(0,et.useCallback)(async(i=!1)=>{n.current?.abort();let c=new AbortController;n.current=c,i&&o(null);try{let{data:d}=await Ft.get("/api/inventory-management/stocktake/session",{signal:c.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(c.signal.aborted)return;let p=C2(d,t);o(p),l("")}catch(d){if(c.signal.aborted)return;o(null);let p=d?.response?.status;l(p===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":p===403?"\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u6743\u9650":p===409?"\u9875\u9762\u767B\u5F55\u8EAB\u4EFD\u5DF2\u53D8\u5316\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5":d instanceof Error&&!p&&!("isAxiosError"in d)?d.message:"\u76D8\u70B9\u8EAB\u4EFD\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5")}},[t]);if((0,et.useEffect)(()=>{s(!0);let i=()=>{document.visibilityState!=="hidden"&&s()},c=d=>{n.current?.abort(),o(null),l(d.detail===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u8BFB\u53D6\u8BE5\u76D8\u70B9\u8303\u56F4")};return window.addEventListener("focus",i),window.addEventListener("pageshow",i),document.addEventListener("visibilitychange",i),window.addEventListener("lighthouse-stocktake-access",c),()=>{n.current?.abort(),window.removeEventListener("focus",i),window.removeEventListener("pageshow",i),document.removeEventListener("visibilitychange",i),window.removeEventListener("lighthouse-stocktake-access",c)}},[s]),(0,et.useEffect)(()=>{if(!a?.historyRestoring)return;let i=window.setTimeout(()=>void s(),1200);return()=>window.clearTimeout(i)},[a,s]),!a)return(0,De.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:r?"alert":"status",children:[r||"\u6B63\u5728\u6838\u5BF9\u76D8\u70B9\u6743\u9650\u2026"," ",r&&(0,De.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void s(!0),children:"\u91CD\u65B0\u8BFB\u53D6"})]});let u=eS(a.principal)+JSON.stringify([a.allowedBuildings,a.principal.stocktakeReadOnly]);return a.historyRestoring?(0,De.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"\u6B63\u5728\u63A5\u5165\u5168\u666F\u76D8\u70B9\u5386\u53F2\u2026"}):a.historyMissing?(0,De.jsx)(I2,{canImport:a.canImportHistory===!0,reload:s},u+a.canImportHistory):(0,De.jsx)(w2,{options:e,session:a},u)}function BN(e,t){let a=document.createElement("style");a.textContent=O0;let o=document.createElement("div");o.className="lh-stocktake";let r=document.createElement("div");r.className="lh-stocktake",e.append(a,o),document.body.append(r);let l=Ft.interceptors.request.use(s=>(s.headers.set("X-Clipflow-Impersonation",t.impersonationId||""),s)),n=(0,B0.createRoot)(o);return n.render((0,De.jsx)(Cs.Provider,{value:r,children:(0,De.jsx)(R2,{options:t})})),()=>{n.unmount(),Ft.interceptors.request.eject(l),r.remove(),a.remove(),o.remove()}}export{BN as mountStocktake};
/*! Bundled license information:

react/cjs/react.production.js:
  (**
   * @license React
   * react.production.js
   *
   * Copyright (c) Meta Platforms, Inc. and affiliates.
   *
   * This source code is licensed under the MIT license found in the
   * LICENSE file in the root directory of this source tree.
   *)

scheduler/cjs/scheduler.production.js:
  (**
   * @license React
   * scheduler.production.js
   *
   * Copyright (c) Meta Platforms, Inc. and affiliates.
   *
   * This source code is licensed under the MIT license found in the
   * LICENSE file in the root directory of this source tree.
   *)

react-dom/cjs/react-dom.production.js:
  (**
   * @license React
   * react-dom.production.js
   *
   * Copyright (c) Meta Platforms, Inc. and affiliates.
   *
   * This source code is licensed under the MIT license found in the
   * LICENSE file in the root directory of this source tree.
   *)

react-dom/cjs/react-dom-client.production.js:
  (**
   * @license React
   * react-dom-client.production.js
   *
   * Copyright (c) Meta Platforms, Inc. and affiliates.
   *
   * This source code is licensed under the MIT license found in the
   * LICENSE file in the root directory of this source tree.
   *)

react/cjs/react-jsx-runtime.production.js:
  (**
   * @license React
   * react-jsx-runtime.production.js
   *
   * Copyright (c) Meta Platforms, Inc. and affiliates.
   *
   * This source code is licensed under the MIT license found in the
   * LICENSE file in the root directory of this source tree.
   *)

lucide-react/dist/esm/shared/src/utils.js:
lucide-react/dist/esm/defaultAttributes.js:
lucide-react/dist/esm/Icon.js:
lucide-react/dist/esm/createLucideIcon.js:
lucide-react/dist/esm/icons/arrow-left.js:
lucide-react/dist/esm/icons/camera.js:
lucide-react/dist/esm/icons/chevron-left.js:
lucide-react/dist/esm/icons/chevron-right.js:
lucide-react/dist/esm/icons/clipboard-check.js:
lucide-react/dist/esm/icons/download.js:
lucide-react/dist/esm/icons/image-off.js:
lucide-react/dist/esm/icons/images.js:
lucide-react/dist/esm/icons/list-restart.js:
lucide-react/dist/esm/icons/loader-circle.js:
lucide-react/dist/esm/icons/refresh-cw.js:
lucide-react/dist/esm/icons/rotate-cw.js:
lucide-react/dist/esm/icons/search.js:
lucide-react/dist/esm/icons/x.js:
lucide-react/dist/esm/lucide-react.js:
  (**
   * @license lucide-react v0.554.0 - ISC
   *
   * This source code is licensed under the ISC license.
   * See the LICENSE file in the root directory of this source tree.
   *)
*/
