import{b as Ba,c as r0,d as R,e as Qa,f as fi,g as Hc,h as Fc,i as gh,j as mi,k as yh,l as Gc,m as pi,n as vh,o as bh,p as hi,q as kh,r as xh,s as Sh,t as Lh,u as ft}from"./chunks/chunk-53QFIEET.mjs";var Mh=Ba(X=>{"use strict";var Xc=Symbol.for("react.transitional.element"),n0=Symbol.for("react.portal"),s0=Symbol.for("react.fragment"),l0=Symbol.for("react.strict_mode"),i0=Symbol.for("react.profiler"),u0=Symbol.for("react.consumer"),c0=Symbol.for("react.context"),d0=Symbol.for("react.forward_ref"),f0=Symbol.for("react.suspense"),m0=Symbol.for("react.memo"),Th=Symbol.for("react.lazy"),p0=Symbol.for("react.activity"),Ch=Symbol.iterator;function h0(e){return e===null||typeof e!="object"?null:(e=Ch&&e[Ch]||e["@@iterator"],typeof e=="function"?e:null)}var Rh={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},Eh=Object.assign,Oh={};function Wr(e,t,a){this.props=e,this.context=t,this.refs=Oh,this.updater=a||Rh}Wr.prototype.isReactComponent={};Wr.prototype.setState=function(e,t){if(typeof e!="object"&&typeof e!="function"&&e!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,e,t,"setState")};Wr.prototype.forceUpdate=function(e){this.updater.enqueueForceUpdate(this,e,"forceUpdate")};function Dh(){}Dh.prototype=Wr.prototype;function Qc(e,t,a){this.props=e,this.context=t,this.refs=Oh,this.updater=a||Rh}var Wc=Qc.prototype=new Dh;Wc.constructor=Qc;Eh(Wc,Wr.prototype);Wc.isPureReactComponent=!0;var Ih=Array.isArray;function jc(){}var Pe={H:null,A:null,T:null,S:null},Ph=Object.prototype.hasOwnProperty;function Yc(e,t,a){var o=a.ref;return{$$typeof:Xc,type:e,key:t,ref:o!==void 0?o:null,props:a}}function g0(e,t){return Yc(e.type,t,e.props)}function Kc(e){return typeof e=="object"&&e!==null&&e.$$typeof===Xc}function y0(e){var t={"=":"=0",":":"=2"};return"$"+e.replace(/[=:]/g,function(a){return t[a]})}var wh=/\/+/g;function Vc(e,t){return typeof e=="object"&&e!==null&&e.key!=null?y0(""+e.key):t.toString(36)}function v0(e){switch(e.status){case"fulfilled":return e.value;case"rejected":throw e.reason;default:switch(typeof e.status=="string"?e.then(jc,jc):(e.status="pending",e.then(function(t){e.status==="pending"&&(e.status="fulfilled",e.value=t)},function(t){e.status==="pending"&&(e.status="rejected",e.reason=t)})),e.status){case"fulfilled":return e.value;case"rejected":throw e.reason}}throw e}function Qr(e,t,a,o,r){var n=typeof e;(n==="undefined"||n==="boolean")&&(e=null);var s=!1;if(e===null)s=!0;else switch(n){case"bigint":case"string":case"number":s=!0;break;case"object":switch(e.$$typeof){case Xc:case n0:s=!0;break;case Th:return s=e._init,Qr(s(e._payload),t,a,o,r)}}if(s)return r=r(e),s=o===""?"."+Vc(e,0):o,Ih(r)?(a="",s!=null&&(a=s.replace(wh,"$&/")+"/"),Qr(r,t,a,"",function(u){return u})):r!=null&&(Kc(r)&&(r=g0(r,a+(r.key==null||e&&e.key===r.key?"":(""+r.key).replace(wh,"$&/")+"/")+s)),t.push(r)),1;s=0;var l=o===""?".":o+":";if(Ih(e))for(var i=0;i<e.length;i++)o=e[i],n=l+Vc(o,i),s+=Qr(o,t,a,n,r);else if(i=h0(e),typeof i=="function")for(e=i.call(e),i=0;!(o=e.next()).done;)o=o.value,n=l+Vc(o,i++),s+=Qr(o,t,a,n,r);else if(n==="object"){if(typeof e.then=="function")return Qr(v0(e),t,a,o,r);throw t=String(e),Error("Objects are not valid as a React child (found: "+(t==="[object Object]"?"object with keys {"+Object.keys(e).join(", ")+"}":t)+"). If you meant to render a collection of children, use an array instead.")}return s}function gi(e,t,a){if(e==null)return e;var o=[],r=0;return Qr(e,o,"","",function(n){return t.call(a,n,r++)}),o}function b0(e){if(e._status===-1){var t=e._result;t=t(),t.then(function(a){(e._status===0||e._status===-1)&&(e._status=1,e._result=a)},function(a){(e._status===0||e._status===-1)&&(e._status=2,e._result=a)}),e._status===-1&&(e._status=0,e._result=t)}if(e._status===1)return e._result.default;throw e._result}var Ah=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},k0={map:gi,forEach:function(e,t,a){gi(e,function(){t.apply(this,arguments)},a)},count:function(e){var t=0;return gi(e,function(){t++}),t},toArray:function(e){return gi(e,function(t){return t})||[]},only:function(e){if(!Kc(e))throw Error("React.Children.only expected to receive a single React element child.");return e}};X.Activity=p0;X.Children=k0;X.Component=Wr;X.Fragment=s0;X.Profiler=i0;X.PureComponent=Qc;X.StrictMode=l0;X.Suspense=f0;X.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Pe;X.__COMPILER_RUNTIME={__proto__:null,c:function(e){return Pe.H.useMemoCache(e)}};X.cache=function(e){return function(){return e.apply(null,arguments)}};X.cacheSignal=function(){return null};X.cloneElement=function(e,t,a){if(e==null)throw Error("The argument must be a React element, but you passed "+e+".");var o=Eh({},e.props),r=e.key;if(t!=null)for(n in t.key!==void 0&&(r=""+t.key),t)!Ph.call(t,n)||n==="key"||n==="__self"||n==="__source"||n==="ref"&&t.ref===void 0||(o[n]=t[n]);var n=arguments.length-2;if(n===1)o.children=a;else if(1<n){for(var s=Array(n),l=0;l<n;l++)s[l]=arguments[l+2];o.children=s}return Yc(e.type,r,o)};X.createContext=function(e){return e={$$typeof:c0,_currentValue:e,_currentValue2:e,_threadCount:0,Provider:null,Consumer:null},e.Provider=e,e.Consumer={$$typeof:u0,_context:e},e};X.createElement=function(e,t,a){var o,r={},n=null;if(t!=null)for(o in t.key!==void 0&&(n=""+t.key),t)Ph.call(t,o)&&o!=="key"&&o!=="__self"&&o!=="__source"&&(r[o]=t[o]);var s=arguments.length-2;if(s===1)r.children=a;else if(1<s){for(var l=Array(s),i=0;i<s;i++)l[i]=arguments[i+2];r.children=l}if(e&&e.defaultProps)for(o in s=e.defaultProps,s)r[o]===void 0&&(r[o]=s[o]);return Yc(e,n,r)};X.createRef=function(){return{current:null}};X.forwardRef=function(e){return{$$typeof:d0,render:e}};X.isValidElement=Kc;X.lazy=function(e){return{$$typeof:Th,_payload:{_status:-1,_result:e},_init:b0}};X.memo=function(e,t){return{$$typeof:m0,type:e,compare:t===void 0?null:t}};X.startTransition=function(e){var t=Pe.T,a={};Pe.T=a;try{var o=e(),r=Pe.S;r!==null&&r(a,o),typeof o=="object"&&o!==null&&typeof o.then=="function"&&o.then(jc,Ah)}catch(n){Ah(n)}finally{t!==null&&a.types!==null&&(t.types=a.types),Pe.T=t}};X.unstable_useCacheRefresh=function(){return Pe.H.useCacheRefresh()};X.use=function(e){return Pe.H.use(e)};X.useActionState=function(e,t,a){return Pe.H.useActionState(e,t,a)};X.useCallback=function(e,t){return Pe.H.useCallback(e,t)};X.useContext=function(e){return Pe.H.useContext(e)};X.useDebugValue=function(){};X.useDeferredValue=function(e,t){return Pe.H.useDeferredValue(e,t)};X.useEffect=function(e,t){return Pe.H.useEffect(e,t)};X.useEffectEvent=function(e){return Pe.H.useEffectEvent(e)};X.useId=function(){return Pe.H.useId()};X.useImperativeHandle=function(e,t,a){return Pe.H.useImperativeHandle(e,t,a)};X.useInsertionEffect=function(e,t){return Pe.H.useInsertionEffect(e,t)};X.useLayoutEffect=function(e,t){return Pe.H.useLayoutEffect(e,t)};X.useMemo=function(e,t){return Pe.H.useMemo(e,t)};X.useOptimistic=function(e,t){return Pe.H.useOptimistic(e,t)};X.useReducer=function(e,t,a){return Pe.H.useReducer(e,t,a)};X.useRef=function(e){return Pe.H.useRef(e)};X.useState=function(e){return Pe.H.useState(e)};X.useSyncExternalStore=function(e,t,a){return Pe.H.useSyncExternalStore(e,t,a)};X.useTransition=function(){return Pe.H.useTransition()};X.version="19.2.4"});var Q=Ba((W1,Bh)=>{"use strict";Bh.exports=Mh()});var jh=Ba(Ne=>{"use strict";function ed(e,t){var a=e.length;e.push(t);e:for(;0<a;){var o=a-1>>>1,r=e[o];if(0<yi(r,t))e[o]=t,e[a]=r,a=o;else break e}}function _a(e){return e.length===0?null:e[0]}function bi(e){if(e.length===0)return null;var t=e[0],a=e.pop();if(a!==t){e[0]=a;e:for(var o=0,r=e.length,n=r>>>1;o<n;){var s=2*(o+1)-1,l=e[s],i=s+1,u=e[i];if(0>yi(l,a))i<r&&0>yi(u,l)?(e[o]=u,e[i]=a,o=i):(e[o]=l,e[s]=a,o=s);else if(i<r&&0>yi(u,a))e[o]=u,e[i]=a,o=i;else break e}}return t}function yi(e,t){var a=e.sortIndex-t.sortIndex;return a!==0?a:e.id-t.id}Ne.unstable_now=void 0;typeof performance=="object"&&typeof performance.now=="function"?(_h=performance,Ne.unstable_now=function(){return _h.now()}):(Zc=Date,qh=Zc.now(),Ne.unstable_now=function(){return Zc.now()-qh});var _h,Zc,qh,Wa=[],ko=[],x0=1,ua=null,At=3,td=!1,bs=!1,ks=!1,ad=!1,zh=typeof setTimeout=="function"?setTimeout:null,Hh=typeof clearTimeout=="function"?clearTimeout:null,Nh=typeof setImmediate<"u"?setImmediate:null;function vi(e){for(var t=_a(ko);t!==null;){if(t.callback===null)bi(ko);else if(t.startTime<=e)bi(ko),t.sortIndex=t.expirationTime,ed(Wa,t);else break;t=_a(ko)}}function od(e){if(ks=!1,vi(e),!bs)if(_a(Wa)!==null)bs=!0,Kr||(Kr=!0,Yr());else{var t=_a(ko);t!==null&&rd(od,t.startTime-e)}}var Kr=!1,xs=-1,Fh=5,Gh=-1;function Vh(){return ad?!0:!(Ne.unstable_now()-Gh<Fh)}function Jc(){if(ad=!1,Kr){var e=Ne.unstable_now();Gh=e;var t=!0;try{e:{bs=!1,ks&&(ks=!1,Hh(xs),xs=-1),td=!0;var a=At;try{t:{for(vi(e),ua=_a(Wa);ua!==null&&!(ua.expirationTime>e&&Vh());){var o=ua.callback;if(typeof o=="function"){ua.callback=null,At=ua.priorityLevel;var r=o(ua.expirationTime<=e);if(e=Ne.unstable_now(),typeof r=="function"){ua.callback=r,vi(e),t=!0;break t}ua===_a(Wa)&&bi(Wa),vi(e)}else bi(Wa);ua=_a(Wa)}if(ua!==null)t=!0;else{var n=_a(ko);n!==null&&rd(od,n.startTime-e),t=!1}}break e}finally{ua=null,At=a,td=!1}t=void 0}}finally{t?Yr():Kr=!1}}}var Yr;typeof Nh=="function"?Yr=function(){Nh(Jc)}:typeof MessageChannel<"u"?($c=new MessageChannel,Uh=$c.port2,$c.port1.onmessage=Jc,Yr=function(){Uh.postMessage(null)}):Yr=function(){zh(Jc,0)};var $c,Uh;function rd(e,t){xs=zh(function(){e(Ne.unstable_now())},t)}Ne.unstable_IdlePriority=5;Ne.unstable_ImmediatePriority=1;Ne.unstable_LowPriority=4;Ne.unstable_NormalPriority=3;Ne.unstable_Profiling=null;Ne.unstable_UserBlockingPriority=2;Ne.unstable_cancelCallback=function(e){e.callback=null};Ne.unstable_forceFrameRate=function(e){0>e||125<e?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):Fh=0<e?Math.floor(1e3/e):5};Ne.unstable_getCurrentPriorityLevel=function(){return At};Ne.unstable_next=function(e){switch(At){case 1:case 2:case 3:var t=3;break;default:t=At}var a=At;At=t;try{return e()}finally{At=a}};Ne.unstable_requestPaint=function(){ad=!0};Ne.unstable_runWithPriority=function(e,t){switch(e){case 1:case 2:case 3:case 4:case 5:break;default:e=3}var a=At;At=e;try{return t()}finally{At=a}};Ne.unstable_scheduleCallback=function(e,t,a){var o=Ne.unstable_now();switch(typeof a=="object"&&a!==null?(a=a.delay,a=typeof a=="number"&&0<a?o+a:o):a=o,e){case 1:var r=-1;break;case 2:r=250;break;case 5:r=1073741823;break;case 4:r=1e4;break;default:r=5e3}return r=a+r,e={id:x0++,callback:t,priorityLevel:e,startTime:a,expirationTime:r,sortIndex:-1},a>o?(e.sortIndex=a,ed(ko,e),_a(Wa)===null&&e===_a(ko)&&(ks?(Hh(xs),xs=-1):ks=!0,rd(od,a-o))):(e.sortIndex=r,ed(Wa,e),bs||td||(bs=!0,Kr||(Kr=!0,Yr()))),e};Ne.unstable_shouldYield=Vh;Ne.unstable_wrapCallback=function(e){var t=At;return function(){var a=At;At=t;try{return e.apply(this,arguments)}finally{At=a}}}});var Qh=Ba((K1,Xh)=>{"use strict";Xh.exports=jh()});var Yh=Ba(Dt=>{"use strict";var S0=Q();function Wh(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function xo(){}var Ot={d:{f:xo,r:function(){throw Error(Wh(522))},D:xo,C:xo,L:xo,m:xo,X:xo,S:xo,M:xo},p:0,findDOMNode:null},L0=Symbol.for("react.portal");function C0(e,t,a){var o=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:L0,key:o==null?null:""+o,children:e,containerInfo:t,implementation:a}}var Ss=S0.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function ki(e,t){if(e==="font")return"";if(typeof t=="string")return t==="use-credentials"?t:""}Dt.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Ot;Dt.createPortal=function(e,t){var a=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!t||t.nodeType!==1&&t.nodeType!==9&&t.nodeType!==11)throw Error(Wh(299));return C0(e,t,null,a)};Dt.flushSync=function(e){var t=Ss.T,a=Ot.p;try{if(Ss.T=null,Ot.p=2,e)return e()}finally{Ss.T=t,Ot.p=a,Ot.d.f()}};Dt.preconnect=function(e,t){typeof e=="string"&&(t?(t=t.crossOrigin,t=typeof t=="string"?t==="use-credentials"?t:"":void 0):t=null,Ot.d.C(e,t))};Dt.prefetchDNS=function(e){typeof e=="string"&&Ot.d.D(e)};Dt.preinit=function(e,t){if(typeof e=="string"&&t&&typeof t.as=="string"){var a=t.as,o=ki(a,t.crossOrigin),r=typeof t.integrity=="string"?t.integrity:void 0,n=typeof t.fetchPriority=="string"?t.fetchPriority:void 0;a==="style"?Ot.d.S(e,typeof t.precedence=="string"?t.precedence:void 0,{crossOrigin:o,integrity:r,fetchPriority:n}):a==="script"&&Ot.d.X(e,{crossOrigin:o,integrity:r,fetchPriority:n,nonce:typeof t.nonce=="string"?t.nonce:void 0})}};Dt.preinitModule=function(e,t){if(typeof e=="string")if(typeof t=="object"&&t!==null){if(t.as==null||t.as==="script"){var a=ki(t.as,t.crossOrigin);Ot.d.M(e,{crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0})}}else t==null&&Ot.d.M(e)};Dt.preload=function(e,t){if(typeof e=="string"&&typeof t=="object"&&t!==null&&typeof t.as=="string"){var a=t.as,o=ki(a,t.crossOrigin);Ot.d.L(e,a,{crossOrigin:o,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0,type:typeof t.type=="string"?t.type:void 0,fetchPriority:typeof t.fetchPriority=="string"?t.fetchPriority:void 0,referrerPolicy:typeof t.referrerPolicy=="string"?t.referrerPolicy:void 0,imageSrcSet:typeof t.imageSrcSet=="string"?t.imageSrcSet:void 0,imageSizes:typeof t.imageSizes=="string"?t.imageSizes:void 0,media:typeof t.media=="string"?t.media:void 0})}};Dt.preloadModule=function(e,t){if(typeof e=="string")if(t){var a=ki(t.as,t.crossOrigin);Ot.d.m(e,{as:typeof t.as=="string"&&t.as!=="script"?t.as:void 0,crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0})}else Ot.d.m(e)};Dt.requestFormReset=function(e){Ot.d.r(e)};Dt.unstable_batchedUpdates=function(e,t){return e(t)};Dt.useFormState=function(e,t,a){return Ss.H.useFormState(e,t,a)};Dt.useFormStatus=function(){return Ss.H.useHostTransitionStatus()};Dt.version="19.2.4"});var Ls=Ba((J1,Zh)=>{"use strict";function Kh(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(Kh)}catch(e){console.error(e)}}Kh(),Zh.exports=Yh()});var uk=Ba(ju=>{"use strict";var st=Qh(),Ly=Q(),I0=Ls();function I(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Cy(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function ul(e){var t=e,a=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(a=t.return),e=t.return;while(e)}return t.tag===3?a:null}function Iy(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function wy(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Jh(e){if(ul(e)!==e)throw Error(I(188))}function w0(e){var t=e.alternate;if(!t){if(t=ul(e),t===null)throw Error(I(188));return t!==e?null:e}for(var a=e,o=t;;){var r=a.return;if(r===null)break;var n=r.alternate;if(n===null){if(o=r.return,o!==null){a=o;continue}break}if(r.child===n.child){for(n=r.child;n;){if(n===a)return Jh(r),e;if(n===o)return Jh(r),t;n=n.sibling}throw Error(I(188))}if(a.return!==o.return)a=r,o=n;else{for(var s=!1,l=r.child;l;){if(l===a){s=!0,a=r,o=n;break}if(l===o){s=!0,o=r,a=n;break}l=l.sibling}if(!s){for(l=n.child;l;){if(l===a){s=!0,a=n,o=r;break}if(l===o){s=!0,o=n,a=r;break}l=l.sibling}if(!s)throw Error(I(189))}}if(a.alternate!==o)throw Error(I(190))}if(a.tag!==3)throw Error(I(188));return a.stateNode.current===a?e:t}function Ay(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=Ay(e),t!==null)return t;e=e.sibling}return null}var _e=Object.assign,A0=Symbol.for("react.element"),xi=Symbol.for("react.transitional.element"),Os=Symbol.for("react.portal"),an=Symbol.for("react.fragment"),Ty=Symbol.for("react.strict_mode"),Nd=Symbol.for("react.profiler"),Ry=Symbol.for("react.consumer"),ao=Symbol.for("react.context"),Mf=Symbol.for("react.forward_ref"),Ud=Symbol.for("react.suspense"),zd=Symbol.for("react.suspense_list"),Bf=Symbol.for("react.memo"),So=Symbol.for("react.lazy");Symbol.for("react.scope");var Hd=Symbol.for("react.activity");Symbol.for("react.legacy_hidden");Symbol.for("react.tracing_marker");var T0=Symbol.for("react.memo_cache_sentinel");Symbol.for("react.view_transition");var $h=Symbol.iterator;function Cs(e){return e===null||typeof e!="object"?null:(e=$h&&e[$h]||e["@@iterator"],typeof e=="function"?e:null)}var R0=Symbol.for("react.client.reference");function Fd(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===R0?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case an:return"Fragment";case Nd:return"Profiler";case Ty:return"StrictMode";case Ud:return"Suspense";case zd:return"SuspenseList";case Hd:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case Os:return"Portal";case ao:return e.displayName||"Context";case Ry:return(e._context.displayName||"Context")+".Consumer";case Mf:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case Bf:return t=e.displayName||null,t!==null?t:Fd(e.type)||"Memo";case So:t=e._payload,e=e._init;try{return Fd(e(t))}catch{}}return null}var Ds=Array.isArray,V=Ly.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,pe=I0.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,pr={pending:!1,data:null,method:null,action:null},Gd=[],on=-1;function Ha(e){return{current:e}}function ht(e){0>on||(e.current=Gd[on],Gd[on]=null,on--)}function Re(e,t){on++,Gd[on]=e.current,e.current=t}var za=Ha(null),Ys=Ha(null),Po=Ha(null),eu=Ha(null);function tu(e,t){switch(Re(Po,t),Re(Ys,e),Re(za,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?sy(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=sy(t),e=Yb(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}ht(za),Re(za,e)}function Sn(){ht(za),ht(Ys),ht(Po)}function Vd(e){e.memoizedState!==null&&Re(eu,e);var t=za.current,a=Yb(t,e.type);t!==a&&(Re(Ys,e),Re(za,a))}function au(e){Ys.current===e&&(ht(za),ht(Ys)),eu.current===e&&(ht(eu),sl._currentValue=pr)}var nd,eg;function cr(e){if(nd===void 0)try{throw Error()}catch(a){var t=a.stack.trim().match(/\n( *(at )?)/);nd=t&&t[1]||"",eg=-1<a.stack.indexOf(`
    at`)?" (<anonymous>)":-1<a.stack.indexOf("@")?"@unknown:0:0":""}return`
`+nd+e+eg}var sd=!1;function ld(e,t){if(!e||sd)return"";sd=!0;var a=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var o={DetermineComponentFrameRoot:function(){try{if(t){var f=function(){throw Error()};if(Object.defineProperty(f.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(f,[])}catch(h){var m=h}Reflect.construct(e,[],f)}else{try{f.call()}catch(h){m=h}e.call(f.prototype)}}else{try{throw Error()}catch(h){m=h}(f=e())&&typeof f.catch=="function"&&f.catch(function(){})}}catch(h){if(h&&m&&typeof h.stack=="string")return[h.stack,m.stack]}return[null,null]}};o.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var r=Object.getOwnPropertyDescriptor(o.DetermineComponentFrameRoot,"name");r&&r.configurable&&Object.defineProperty(o.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var n=o.DetermineComponentFrameRoot(),s=n[0],l=n[1];if(s&&l){var i=s.split(`
`),u=l.split(`
`);for(r=o=0;o<i.length&&!i[o].includes("DetermineComponentFrameRoot");)o++;for(;r<u.length&&!u[r].includes("DetermineComponentFrameRoot");)r++;if(o===i.length||r===u.length)for(o=i.length-1,r=u.length-1;1<=o&&0<=r&&i[o]!==u[r];)r--;for(;1<=o&&0<=r;o--,r--)if(i[o]!==u[r]){if(o!==1||r!==1)do if(o--,r--,0>r||i[o]!==u[r]){var d=`
`+i[o].replace(" at new "," at ");return e.displayName&&d.includes("<anonymous>")&&(d=d.replace("<anonymous>",e.displayName)),d}while(1<=o&&0<=r);break}}}finally{sd=!1,Error.prepareStackTrace=a}return(a=e?e.displayName||e.name:"")?cr(a):""}function E0(e,t){switch(e.tag){case 26:case 27:case 5:return cr(e.type);case 16:return cr("Lazy");case 13:return e.child!==t&&t!==null?cr("Suspense Fallback"):cr("Suspense");case 19:return cr("SuspenseList");case 0:case 15:return ld(e.type,!1);case 11:return ld(e.type.render,!1);case 1:return ld(e.type,!0);case 31:return cr("Activity");default:return""}}function tg(e){try{var t="",a=null;do t+=E0(e,a),a=e,e=e.return;while(e);return t}catch(o){return`
Error generating stack: `+o.message+`
`+o.stack}}var jd=Object.prototype.hasOwnProperty,_f=st.unstable_scheduleCallback,id=st.unstable_cancelCallback,O0=st.unstable_shouldYield,D0=st.unstable_requestPaint,ta=st.unstable_now,P0=st.unstable_getCurrentPriorityLevel,Ey=st.unstable_ImmediatePriority,Oy=st.unstable_UserBlockingPriority,ou=st.unstable_NormalPriority,M0=st.unstable_LowPriority,Dy=st.unstable_IdlePriority,B0=st.log,_0=st.unstable_setDisableYieldValue,cl=null,aa=null;function To(e){if(typeof B0=="function"&&_0(e),aa&&typeof aa.setStrictMode=="function")try{aa.setStrictMode(cl,e)}catch{}}var oa=Math.clz32?Math.clz32:U0,q0=Math.log,N0=Math.LN2;function U0(e){return e>>>=0,e===0?32:31-(q0(e)/N0|0)|0}var Si=256,Li=262144,Ci=4194304;function dr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Ru(e,t,a){var o=e.pendingLanes;if(o===0)return 0;var r=0,n=e.suspendedLanes,s=e.pingedLanes;e=e.warmLanes;var l=o&134217727;return l!==0?(o=l&~n,o!==0?r=dr(o):(s&=l,s!==0?r=dr(s):a||(a=l&~e,a!==0&&(r=dr(a))))):(l=o&~n,l!==0?r=dr(l):s!==0?r=dr(s):a||(a=o&~e,a!==0&&(r=dr(a)))),r===0?0:t!==0&&t!==r&&(t&n)===0&&(n=r&-r,a=t&-t,n>=a||n===32&&(a&4194048)!==0)?t:r}function dl(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function z0(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function Py(){var e=Ci;return Ci<<=1,(Ci&62914560)===0&&(Ci=4194304),e}function ud(e){for(var t=[],a=0;31>a;a++)t.push(e);return t}function fl(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function H0(e,t,a,o,r,n){var s=e.pendingLanes;e.pendingLanes=a,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=a,e.entangledLanes&=a,e.errorRecoveryDisabledLanes&=a,e.shellSuspendCounter=0;var l=e.entanglements,i=e.expirationTimes,u=e.hiddenUpdates;for(a=s&~a;0<a;){var d=31-oa(a),f=1<<d;l[d]=0,i[d]=-1;var m=u[d];if(m!==null)for(u[d]=null,d=0;d<m.length;d++){var h=m[d];h!==null&&(h.lane&=-536870913)}a&=~f}o!==0&&My(e,o,0),n!==0&&r===0&&e.tag!==0&&(e.suspendedLanes|=n&~(s&~t))}function My(e,t,a){e.pendingLanes|=t,e.suspendedLanes&=~t;var o=31-oa(t);e.entangledLanes|=t,e.entanglements[o]=e.entanglements[o]|1073741824|a&261930}function By(e,t){var a=e.entangledLanes|=t;for(e=e.entanglements;a;){var o=31-oa(a),r=1<<o;r&t|e[o]&t&&(e[o]|=t),a&=~r}}function _y(e,t){var a=t&-t;return a=(a&42)!==0?1:qf(a),(a&(e.suspendedLanes|t))!==0?0:a}function qf(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function Nf(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function qy(){var e=pe.p;return e!==0?e:(e=window.event,e===void 0?32:sk(e.type))}function ag(e,t){var a=pe.p;try{return pe.p=e,t()}finally{pe.p=a}}var Xo=Math.random().toString(36).slice(2),kt="__reactFiber$"+Xo,Vt="__reactProps$"+Xo,Pn="__reactContainer$"+Xo,Xd="__reactEvents$"+Xo,F0="__reactListeners$"+Xo,G0="__reactHandles$"+Xo,og="__reactResources$"+Xo,ml="__reactMarker$"+Xo;function Uf(e){delete e[kt],delete e[Vt],delete e[Xd],delete e[F0],delete e[G0]}function rn(e){var t=e[kt];if(t)return t;for(var a=e.parentNode;a;){if(t=a[Pn]||a[kt]){if(a=t.alternate,t.child!==null||a!==null&&a.child!==null)for(e=dy(e);e!==null;){if(a=e[kt])return a;e=dy(e)}return t}e=a,a=e.parentNode}return null}function Mn(e){if(e=e[kt]||e[Pn]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function Ps(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(I(33))}function hn(e){var t=e[og];return t||(t=e[og]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function pt(e){e[ml]=!0}var Ny=new Set,Uy={};function Cr(e,t){Ln(e,t),Ln(e+"Capture",t)}function Ln(e,t){for(Uy[e]=t,e=0;e<t.length;e++)Ny.add(t[e])}var V0=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),rg={},ng={};function j0(e){return jd.call(ng,e)?!0:jd.call(rg,e)?!1:V0.test(e)?ng[e]=!0:(rg[e]=!0,!1)}function Ui(e,t,a){if(j0(t))if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var o=t.toLowerCase().slice(0,5);if(o!=="data-"&&o!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+a)}}function Ii(e,t,a){if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+a)}}function Ya(e,t,a,o){if(o===null)e.removeAttribute(a);else{switch(typeof o){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(a);return}e.setAttributeNS(t,a,""+o)}}function da(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function zy(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function X0(e,t,a){var o=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof o<"u"&&typeof o.get=="function"&&typeof o.set=="function"){var r=o.get,n=o.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return r.call(this)},set:function(s){a=""+s,n.call(this,s)}}),Object.defineProperty(e,t,{enumerable:o.enumerable}),{getValue:function(){return a},setValue:function(s){a=""+s},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function Qd(e){if(!e._valueTracker){var t=zy(e)?"checked":"value";e._valueTracker=X0(e,t,""+e[t])}}function Hy(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var a=t.getValue(),o="";return e&&(o=zy(e)?e.checked?"true":"false":e.value),e=o,e!==a?(t.setValue(e),!0):!1}function ru(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var Q0=/[\n"\\]/g;function pa(e){return e.replace(Q0,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function Wd(e,t,a,o,r,n,s,l){e.name="",s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"?e.type=s:e.removeAttribute("type"),t!=null?s==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+da(t)):e.value!==""+da(t)&&(e.value=""+da(t)):s!=="submit"&&s!=="reset"||e.removeAttribute("value"),t!=null?Yd(e,s,da(t)):a!=null?Yd(e,s,da(a)):o!=null&&e.removeAttribute("value"),r==null&&n!=null&&(e.defaultChecked=!!n),r!=null&&(e.checked=r&&typeof r!="function"&&typeof r!="symbol"),l!=null&&typeof l!="function"&&typeof l!="symbol"&&typeof l!="boolean"?e.name=""+da(l):e.removeAttribute("name")}function Fy(e,t,a,o,r,n,s,l){if(n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"&&(e.type=n),t!=null||a!=null){if(!(n!=="submit"&&n!=="reset"||t!=null)){Qd(e);return}a=a!=null?""+da(a):"",t=t!=null?""+da(t):a,l||t===e.value||(e.value=t),e.defaultValue=t}o=o??r,o=typeof o!="function"&&typeof o!="symbol"&&!!o,e.checked=l?e.checked:!!o,e.defaultChecked=!!o,s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"&&(e.name=s),Qd(e)}function Yd(e,t,a){t==="number"&&ru(e.ownerDocument)===e||e.defaultValue===""+a||(e.defaultValue=""+a)}function gn(e,t,a,o){if(e=e.options,t){t={};for(var r=0;r<a.length;r++)t["$"+a[r]]=!0;for(a=0;a<e.length;a++)r=t.hasOwnProperty("$"+e[a].value),e[a].selected!==r&&(e[a].selected=r),r&&o&&(e[a].defaultSelected=!0)}else{for(a=""+da(a),t=null,r=0;r<e.length;r++){if(e[r].value===a){e[r].selected=!0,o&&(e[r].defaultSelected=!0);return}t!==null||e[r].disabled||(t=e[r])}t!==null&&(t.selected=!0)}}function Gy(e,t,a){if(t!=null&&(t=""+da(t),t!==e.value&&(e.value=t),a==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=a!=null?""+da(a):""}function Vy(e,t,a,o){if(t==null){if(o!=null){if(a!=null)throw Error(I(92));if(Ds(o)){if(1<o.length)throw Error(I(93));o=o[0]}a=o}a==null&&(a=""),t=a}a=da(t),e.defaultValue=a,o=e.textContent,o===a&&o!==""&&o!==null&&(e.value=o),Qd(e)}function Cn(e,t){if(t){var a=e.firstChild;if(a&&a===e.lastChild&&a.nodeType===3){a.nodeValue=t;return}}e.textContent=t}var W0=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function sg(e,t,a){var o=t.indexOf("--")===0;a==null||typeof a=="boolean"||a===""?o?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":o?e.setProperty(t,a):typeof a!="number"||a===0||W0.has(t)?t==="float"?e.cssFloat=a:e[t]=(""+a).trim():e[t]=a+"px"}function jy(e,t,a){if(t!=null&&typeof t!="object")throw Error(I(62));if(e=e.style,a!=null){for(var o in a)!a.hasOwnProperty(o)||t!=null&&t.hasOwnProperty(o)||(o.indexOf("--")===0?e.setProperty(o,""):o==="float"?e.cssFloat="":e[o]="");for(var r in t)o=t[r],t.hasOwnProperty(r)&&a[r]!==o&&sg(e,r,o)}else for(var n in t)t.hasOwnProperty(n)&&sg(e,n,t[n])}function zf(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var Y0=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),K0=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function zi(e){return K0.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function oo(){}var Kd=null;function Hf(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var nn=null,yn=null;function lg(e){var t=Mn(e);if(t&&(e=t.stateNode)){var a=e[Vt]||null;e:switch(e=t.stateNode,t.type){case"input":if(Wd(e,a.value,a.defaultValue,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name),t=a.name,a.type==="radio"&&t!=null){for(a=e;a.parentNode;)a=a.parentNode;for(a=a.querySelectorAll('input[name="'+pa(""+t)+'"][type="radio"]'),t=0;t<a.length;t++){var o=a[t];if(o!==e&&o.form===e.form){var r=o[Vt]||null;if(!r)throw Error(I(90));Wd(o,r.value,r.defaultValue,r.defaultValue,r.checked,r.defaultChecked,r.type,r.name)}}for(t=0;t<a.length;t++)o=a[t],o.form===e.form&&Hy(o)}break e;case"textarea":Gy(e,a.value,a.defaultValue);break e;case"select":t=a.value,t!=null&&gn(e,!!a.multiple,t,!1)}}}var cd=!1;function Xy(e,t,a){if(cd)return e(t,a);cd=!0;try{var o=e(t);return o}finally{if(cd=!1,(nn!==null||yn!==null)&&(Hu(),nn&&(t=nn,e=yn,yn=nn=null,lg(t),e)))for(t=0;t<e.length;t++)lg(e[t])}}function Ks(e,t){var a=e.stateNode;if(a===null)return null;var o=a[Vt]||null;if(o===null)return null;a=o[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(o=!o.disabled)||(e=e.type,o=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!o;break e;default:e=!1}if(e)return null;if(a&&typeof a!="function")throw Error(I(231,t,typeof a));return a}var io=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),Zd=!1;if(io)try{Zr={},Object.defineProperty(Zr,"passive",{get:function(){Zd=!0}}),window.addEventListener("test",Zr,Zr),window.removeEventListener("test",Zr,Zr)}catch{Zd=!1}var Zr,Ro=null,Ff=null,Hi=null;function Qy(){if(Hi)return Hi;var e,t=Ff,a=t.length,o,r="value"in Ro?Ro.value:Ro.textContent,n=r.length;for(e=0;e<a&&t[e]===r[e];e++);var s=a-e;for(o=1;o<=s&&t[a-o]===r[n-o];o++);return Hi=r.slice(e,1<o?1-o:void 0)}function Fi(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function wi(){return!0}function ig(){return!1}function jt(e){function t(a,o,r,n,s){this._reactName=a,this._targetInst=r,this.type=o,this.nativeEvent=n,this.target=s,this.currentTarget=null;for(var l in e)e.hasOwnProperty(l)&&(a=e[l],this[l]=a?a(n):n[l]);return this.isDefaultPrevented=(n.defaultPrevented!=null?n.defaultPrevented:n.returnValue===!1)?wi:ig,this.isPropagationStopped=ig,this}return _e(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var a=this.nativeEvent;a&&(a.preventDefault?a.preventDefault():typeof a.returnValue!="unknown"&&(a.returnValue=!1),this.isDefaultPrevented=wi)},stopPropagation:function(){var a=this.nativeEvent;a&&(a.stopPropagation?a.stopPropagation():typeof a.cancelBubble!="unknown"&&(a.cancelBubble=!0),this.isPropagationStopped=wi)},persist:function(){},isPersistent:wi}),t}var Ir={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Eu=jt(Ir),pl=_e({},Ir,{view:0,detail:0}),Z0=jt(pl),dd,fd,Is,Ou=_e({},pl,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:Gf,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Is&&(Is&&e.type==="mousemove"?(dd=e.screenX-Is.screenX,fd=e.screenY-Is.screenY):fd=dd=0,Is=e),dd)},movementY:function(e){return"movementY"in e?e.movementY:fd}}),ug=jt(Ou),J0=_e({},Ou,{dataTransfer:0}),$0=jt(J0),eC=_e({},pl,{relatedTarget:0}),md=jt(eC),tC=_e({},Ir,{animationName:0,elapsedTime:0,pseudoElement:0}),aC=jt(tC),oC=_e({},Ir,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),rC=jt(oC),nC=_e({},Ir,{data:0}),cg=jt(nC),sC={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},lC={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},iC={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function uC(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=iC[e])?!!t[e]:!1}function Gf(){return uC}var cC=_e({},pl,{key:function(e){if(e.key){var t=sC[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=Fi(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?lC[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:Gf,charCode:function(e){return e.type==="keypress"?Fi(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?Fi(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),dC=jt(cC),fC=_e({},Ou,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),dg=jt(fC),mC=_e({},pl,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:Gf}),pC=jt(mC),hC=_e({},Ir,{propertyName:0,elapsedTime:0,pseudoElement:0}),gC=jt(hC),yC=_e({},Ou,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),vC=jt(yC),bC=_e({},Ir,{newState:0,oldState:0}),kC=jt(bC),xC=[9,13,27,32],Vf=io&&"CompositionEvent"in window,_s=null;io&&"documentMode"in document&&(_s=document.documentMode);var SC=io&&"TextEvent"in window&&!_s,Wy=io&&(!Vf||_s&&8<_s&&11>=_s),fg=" ",mg=!1;function Yy(e,t){switch(e){case"keyup":return xC.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Ky(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var sn=!1;function LC(e,t){switch(e){case"compositionend":return Ky(t);case"keypress":return t.which!==32?null:(mg=!0,fg);case"textInput":return e=t.data,e===fg&&mg?null:e;default:return null}}function CC(e,t){if(sn)return e==="compositionend"||!Vf&&Yy(e,t)?(e=Qy(),Hi=Ff=Ro=null,sn=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return Wy&&t.locale!=="ko"?null:t.data;default:return null}}var IC={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function pg(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!IC[e.type]:t==="textarea"}function Zy(e,t,a,o){nn?yn?yn.push(o):yn=[o]:nn=o,t=Su(t,"onChange"),0<t.length&&(a=new Eu("onChange","change",null,a,o),e.push({event:a,listeners:t}))}var qs=null,Zs=null;function wC(e){Xb(e,0)}function Du(e){var t=Ps(e);if(Hy(t))return e}function hg(e,t){if(e==="change")return t}var Jy=!1;io&&(io?(Ti="oninput"in document,Ti||(pd=document.createElement("div"),pd.setAttribute("oninput","return;"),Ti=typeof pd.oninput=="function"),Ai=Ti):Ai=!1,Jy=Ai&&(!document.documentMode||9<document.documentMode));var Ai,Ti,pd;function gg(){qs&&(qs.detachEvent("onpropertychange",$y),Zs=qs=null)}function $y(e){if(e.propertyName==="value"&&Du(Zs)){var t=[];Zy(t,Zs,e,Hf(e)),Xy(wC,t)}}function AC(e,t,a){e==="focusin"?(gg(),qs=t,Zs=a,qs.attachEvent("onpropertychange",$y)):e==="focusout"&&gg()}function TC(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Du(Zs)}function RC(e,t){if(e==="click")return Du(t)}function EC(e,t){if(e==="input"||e==="change")return Du(t)}function OC(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var na=typeof Object.is=="function"?Object.is:OC;function Js(e,t){if(na(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var a=Object.keys(e),o=Object.keys(t);if(a.length!==o.length)return!1;for(o=0;o<a.length;o++){var r=a[o];if(!jd.call(t,r)||!na(e[r],t[r]))return!1}return!0}function yg(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function vg(e,t){var a=yg(e);e=0;for(var o;a;){if(a.nodeType===3){if(o=e+a.textContent.length,e<=t&&o>=t)return{node:a,offset:t-e};e=o}e:{for(;a;){if(a.nextSibling){a=a.nextSibling;break e}a=a.parentNode}a=void 0}a=yg(a)}}function ev(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?ev(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function tv(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=ru(e.document);t instanceof e.HTMLIFrameElement;){try{var a=typeof t.contentWindow.location.href=="string"}catch{a=!1}if(a)e=t.contentWindow;else break;t=ru(e.document)}return t}function jf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var DC=io&&"documentMode"in document&&11>=document.documentMode,ln=null,Jd=null,Ns=null,$d=!1;function bg(e,t,a){var o=a.window===a?a.document:a.nodeType===9?a:a.ownerDocument;$d||ln==null||ln!==ru(o)||(o=ln,"selectionStart"in o&&jf(o)?o={start:o.selectionStart,end:o.selectionEnd}:(o=(o.ownerDocument&&o.ownerDocument.defaultView||window).getSelection(),o={anchorNode:o.anchorNode,anchorOffset:o.anchorOffset,focusNode:o.focusNode,focusOffset:o.focusOffset}),Ns&&Js(Ns,o)||(Ns=o,o=Su(Jd,"onSelect"),0<o.length&&(t=new Eu("onSelect","select",null,t,a),e.push({event:t,listeners:o}),t.target=ln)))}function ur(e,t){var a={};return a[e.toLowerCase()]=t.toLowerCase(),a["Webkit"+e]="webkit"+t,a["Moz"+e]="moz"+t,a}var un={animationend:ur("Animation","AnimationEnd"),animationiteration:ur("Animation","AnimationIteration"),animationstart:ur("Animation","AnimationStart"),transitionrun:ur("Transition","TransitionRun"),transitionstart:ur("Transition","TransitionStart"),transitioncancel:ur("Transition","TransitionCancel"),transitionend:ur("Transition","TransitionEnd")},hd={},av={};io&&(av=document.createElement("div").style,"AnimationEvent"in window||(delete un.animationend.animation,delete un.animationiteration.animation,delete un.animationstart.animation),"TransitionEvent"in window||delete un.transitionend.transition);function wr(e){if(hd[e])return hd[e];if(!un[e])return e;var t=un[e],a;for(a in t)if(t.hasOwnProperty(a)&&a in av)return hd[e]=t[a];return e}var ov=wr("animationend"),rv=wr("animationiteration"),nv=wr("animationstart"),PC=wr("transitionrun"),MC=wr("transitionstart"),BC=wr("transitioncancel"),sv=wr("transitionend"),lv=new Map,ef="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");ef.push("scrollEnd");function Aa(e,t){lv.set(e,t),Cr(t,[e])}var nu=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},ca=[],cn=0,Xf=0;function Pu(){for(var e=cn,t=Xf=cn=0;t<e;){var a=ca[t];ca[t++]=null;var o=ca[t];ca[t++]=null;var r=ca[t];ca[t++]=null;var n=ca[t];if(ca[t++]=null,o!==null&&r!==null){var s=o.pending;s===null?r.next=r:(r.next=s.next,s.next=r),o.pending=r}n!==0&&iv(a,r,n)}}function Mu(e,t,a,o){ca[cn++]=e,ca[cn++]=t,ca[cn++]=a,ca[cn++]=o,Xf|=o,e.lanes|=o,e=e.alternate,e!==null&&(e.lanes|=o)}function Qf(e,t,a,o){return Mu(e,t,a,o),su(e)}function Ar(e,t){return Mu(e,null,null,t),su(e)}function iv(e,t,a){e.lanes|=a;var o=e.alternate;o!==null&&(o.lanes|=a);for(var r=!1,n=e.return;n!==null;)n.childLanes|=a,o=n.alternate,o!==null&&(o.childLanes|=a),n.tag===22&&(e=n.stateNode,e===null||e._visibility&1||(r=!0)),e=n,n=n.return;return e.tag===3?(n=e.stateNode,r&&t!==null&&(r=31-oa(a),e=n.hiddenUpdates,o=e[r],o===null?e[r]=[t]:o.push(t),t.lane=a|536870912),n):null}function su(e){if(50<Qs)throw Qs=0,Sf=null,Error(I(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var dn={};function _C(e,t,a,o){this.tag=e,this.key=a,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=o,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function $t(e,t,a,o){return new _C(e,t,a,o)}function Wf(e){return e=e.prototype,!(!e||!e.isReactComponent)}function no(e,t){var a=e.alternate;return a===null?(a=$t(e.tag,t,e.key,e.mode),a.elementType=e.elementType,a.type=e.type,a.stateNode=e.stateNode,a.alternate=e,e.alternate=a):(a.pendingProps=t,a.type=e.type,a.flags=0,a.subtreeFlags=0,a.deletions=null),a.flags=e.flags&65011712,a.childLanes=e.childLanes,a.lanes=e.lanes,a.child=e.child,a.memoizedProps=e.memoizedProps,a.memoizedState=e.memoizedState,a.updateQueue=e.updateQueue,t=e.dependencies,a.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},a.sibling=e.sibling,a.index=e.index,a.ref=e.ref,a.refCleanup=e.refCleanup,a}function uv(e,t){e.flags&=65011714;var a=e.alternate;return a===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=a.childLanes,e.lanes=a.lanes,e.child=a.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=a.memoizedProps,e.memoizedState=a.memoizedState,e.updateQueue=a.updateQueue,e.type=a.type,t=a.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function Gi(e,t,a,o,r,n){var s=0;if(o=e,typeof e=="function")Wf(e)&&(s=1);else if(typeof e=="string")s=UI(e,a,za.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case Hd:return e=$t(31,a,t,r),e.elementType=Hd,e.lanes=n,e;case an:return hr(a.children,r,n,t);case Ty:s=8,r|=24;break;case Nd:return e=$t(12,a,t,r|2),e.elementType=Nd,e.lanes=n,e;case Ud:return e=$t(13,a,t,r),e.elementType=Ud,e.lanes=n,e;case zd:return e=$t(19,a,t,r),e.elementType=zd,e.lanes=n,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case ao:s=10;break e;case Ry:s=9;break e;case Mf:s=11;break e;case Bf:s=14;break e;case So:s=16,o=null;break e}s=29,a=Error(I(130,e===null?"null":typeof e,"")),o=null}return t=$t(s,a,t,r),t.elementType=e,t.type=o,t.lanes=n,t}function hr(e,t,a,o){return e=$t(7,e,o,t),e.lanes=a,e}function gd(e,t,a){return e=$t(6,e,null,t),e.lanes=a,e}function cv(e){var t=$t(18,null,null,0);return t.stateNode=e,t}function yd(e,t,a){return t=$t(4,e.children!==null?e.children:[],e.key,t),t.lanes=a,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var kg=new WeakMap;function ha(e,t){if(typeof e=="object"&&e!==null){var a=kg.get(e);return a!==void 0?a:(t={value:e,source:t,stack:tg(t)},kg.set(e,t),t)}return{value:e,source:t,stack:tg(t)}}var fn=[],mn=0,lu=null,$s=0,fa=[],ma=0,Fo=null,qa=1,Na="";function eo(e,t){fn[mn++]=$s,fn[mn++]=lu,lu=e,$s=t}function dv(e,t,a){fa[ma++]=qa,fa[ma++]=Na,fa[ma++]=Fo,Fo=e;var o=qa;e=Na;var r=32-oa(o)-1;o&=~(1<<r),a+=1;var n=32-oa(t)+r;if(30<n){var s=r-r%5;n=(o&(1<<s)-1).toString(32),o>>=s,r-=s,qa=1<<32-oa(t)+r|a<<r|o,Na=n+e}else qa=1<<n|a<<r|o,Na=e}function Yf(e){e.return!==null&&(eo(e,1),dv(e,1,0))}function Kf(e){for(;e===lu;)lu=fn[--mn],fn[mn]=null,$s=fn[--mn],fn[mn]=null;for(;e===Fo;)Fo=fa[--ma],fa[ma]=null,Na=fa[--ma],fa[ma]=null,qa=fa[--ma],fa[ma]=null}function fv(e,t){fa[ma++]=qa,fa[ma++]=Na,fa[ma++]=Fo,qa=t.id,Na=t.overflow,Fo=e}var xt=null,Be=null,ie=!1,Mo=null,ga=!1,tf=Error(I(519));function Go(e){var t=Error(I(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw el(ha(t,e)),tf}function xg(e){var t=e.stateNode,a=e.type,o=e.memoizedProps;switch(t[kt]=e,t[Vt]=o,a){case"dialog":oe("cancel",t),oe("close",t);break;case"iframe":case"object":case"embed":oe("load",t);break;case"video":case"audio":for(a=0;a<rl.length;a++)oe(rl[a],t);break;case"source":oe("error",t);break;case"img":case"image":case"link":oe("error",t),oe("load",t);break;case"details":oe("toggle",t);break;case"input":oe("invalid",t),Fy(t,o.value,o.defaultValue,o.checked,o.defaultChecked,o.type,o.name,!0);break;case"select":oe("invalid",t);break;case"textarea":oe("invalid",t),Vy(t,o.value,o.defaultValue,o.children)}a=o.children,typeof a!="string"&&typeof a!="number"&&typeof a!="bigint"||t.textContent===""+a||o.suppressHydrationWarning===!0||Wb(t.textContent,a)?(o.popover!=null&&(oe("beforetoggle",t),oe("toggle",t)),o.onScroll!=null&&oe("scroll",t),o.onScrollEnd!=null&&oe("scrollend",t),o.onClick!=null&&(t.onclick=oo),t=!0):t=!1,t||Go(e,!0)}function Sg(e){for(xt=e.return;xt;)switch(xt.tag){case 5:case 31:case 13:ga=!1;return;case 27:case 3:ga=!0;return;default:xt=xt.return}}function Jr(e){if(e!==xt)return!1;if(!ie)return Sg(e),ie=!0,!1;var t=e.tag,a;if((a=t!==3&&t!==27)&&((a=t===5)&&(a=e.type,a=!(a!=="form"&&a!=="button")||Af(e.type,e.memoizedProps)),a=!a),a&&Be&&Go(e),Sg(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(I(317));Be=cy(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(I(317));Be=cy(e)}else t===27?(t=Be,Qo(e.type)?(e=Of,Of=null,Be=e):Be=t):Be=xt?va(e.stateNode.nextSibling):null;return!0}function br(){Be=xt=null,ie=!1}function vd(){var e=Mo;return e!==null&&(Ft===null?Ft=e:Ft.push.apply(Ft,e),Mo=null),e}function el(e){Mo===null?Mo=[e]:Mo.push(e)}var af=Ha(null),Tr=null,ro=null;function Co(e,t,a){Re(af,t._currentValue),t._currentValue=a}function so(e){e._currentValue=af.current,ht(af)}function of(e,t,a){for(;e!==null;){var o=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,o!==null&&(o.childLanes|=t)):o!==null&&(o.childLanes&t)!==t&&(o.childLanes|=t),e===a)break;e=e.return}}function rf(e,t,a,o){var r=e.child;for(r!==null&&(r.return=e);r!==null;){var n=r.dependencies;if(n!==null){var s=r.child;n=n.firstContext;e:for(;n!==null;){var l=n;n=r;for(var i=0;i<t.length;i++)if(l.context===t[i]){n.lanes|=a,l=n.alternate,l!==null&&(l.lanes|=a),of(n.return,a,e),o||(s=null);break e}n=l.next}}else if(r.tag===18){if(s=r.return,s===null)throw Error(I(341));s.lanes|=a,n=s.alternate,n!==null&&(n.lanes|=a),of(s,a,e),s=null}else s=r.child;if(s!==null)s.return=r;else for(s=r;s!==null;){if(s===e){s=null;break}if(r=s.sibling,r!==null){r.return=s.return,s=r;break}s=s.return}r=s}}function Bn(e,t,a,o){e=null;for(var r=t,n=!1;r!==null;){if(!n){if((r.flags&524288)!==0)n=!0;else if((r.flags&262144)!==0)break}if(r.tag===10){var s=r.alternate;if(s===null)throw Error(I(387));if(s=s.memoizedProps,s!==null){var l=r.type;na(r.pendingProps.value,s.value)||(e!==null?e.push(l):e=[l])}}else if(r===eu.current){if(s=r.alternate,s===null)throw Error(I(387));s.memoizedState.memoizedState!==r.memoizedState.memoizedState&&(e!==null?e.push(sl):e=[sl])}r=r.return}e!==null&&rf(t,e,a,o),t.flags|=262144}function iu(e){for(e=e.firstContext;e!==null;){if(!na(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function kr(e){Tr=e,ro=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function St(e){return mv(Tr,e)}function Ri(e,t){return Tr===null&&kr(e),mv(e,t)}function mv(e,t){var a=t._currentValue;if(t={context:t,memoizedValue:a,next:null},ro===null){if(e===null)throw Error(I(308));ro=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else ro=ro.next=t;return a}var qC=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(a,o){e.push(o)}};this.abort=function(){t.aborted=!0,e.forEach(function(a){return a()})}},NC=st.unstable_scheduleCallback,UC=st.unstable_NormalPriority,$e={$$typeof:ao,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function Zf(){return{controller:new qC,data:new Map,refCount:0}}function hl(e){e.refCount--,e.refCount===0&&NC(UC,function(){e.controller.abort()})}var Us=null,nf=0,In=0,vn=null;function zC(e,t){if(Us===null){var a=Us=[];nf=0,In=Sm(),vn={status:"pending",value:void 0,then:function(o){a.push(o)}}}return nf++,t.then(Lg,Lg),t}function Lg(){if(--nf===0&&Us!==null){vn!==null&&(vn.status="fulfilled");var e=Us;Us=null,In=0,vn=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function HC(e,t){var a=[],o={status:"pending",value:null,reason:null,then:function(r){a.push(r)}};return e.then(function(){o.status="fulfilled",o.value=t;for(var r=0;r<a.length;r++)(0,a[r])(t)},function(r){for(o.status="rejected",o.reason=r,r=0;r<a.length;r++)(0,a[r])(void 0)}),o}var Cg=V.S;V.S=function(e,t){Ab=ta(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&zC(e,t),Cg!==null&&Cg(e,t)};var gr=Ha(null);function Jf(){var e=gr.current;return e!==null?e:Te.pooledCache}function Vi(e,t){t===null?Re(gr,gr.current):Re(gr,t.pool)}function pv(){var e=Jf();return e===null?null:{parent:$e._currentValue,pool:e}}var _n=Error(I(460)),$f=Error(I(474)),Bu=Error(I(542)),uu={then:function(){}};function Ig(e){return e=e.status,e==="fulfilled"||e==="rejected"}function hv(e,t,a){switch(a=e[a],a===void 0?e.push(t):a!==t&&(t.then(oo,oo),t=a),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Ag(e),e;default:if(typeof t.status=="string")t.then(oo,oo);else{if(e=Te,e!==null&&100<e.shellSuspendCounter)throw Error(I(482));e=t,e.status="pending",e.then(function(o){if(t.status==="pending"){var r=t;r.status="fulfilled",r.value=o}},function(o){if(t.status==="pending"){var r=t;r.status="rejected",r.reason=o}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Ag(e),e}throw yr=t,_n}}function fr(e){try{var t=e._init;return t(e._payload)}catch(a){throw a!==null&&typeof a=="object"&&typeof a.then=="function"?(yr=a,_n):a}}var yr=null;function wg(){if(yr===null)throw Error(I(459));var e=yr;return yr=null,e}function Ag(e){if(e===_n||e===Bu)throw Error(I(483))}var bn=null,tl=0;function Ei(e){var t=tl;return tl+=1,bn===null&&(bn=[]),hv(bn,e,t)}function ws(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function Oi(e,t){throw t.$$typeof===A0?Error(I(525)):(e=Object.prototype.toString.call(t),Error(I(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function gv(e){function t(c,p){if(e){var g=c.deletions;g===null?(c.deletions=[p],c.flags|=16):g.push(p)}}function a(c,p){if(!e)return null;for(;p!==null;)t(c,p),p=p.sibling;return null}function o(c){for(var p=new Map;c!==null;)c.key!==null?p.set(c.key,c):p.set(c.index,c),c=c.sibling;return p}function r(c,p){return c=no(c,p),c.index=0,c.sibling=null,c}function n(c,p,g){return c.index=g,e?(g=c.alternate,g!==null?(g=g.index,g<p?(c.flags|=67108866,p):g):(c.flags|=67108866,p)):(c.flags|=1048576,p)}function s(c){return e&&c.alternate===null&&(c.flags|=67108866),c}function l(c,p,g,k){return p===null||p.tag!==6?(p=gd(g,c.mode,k),p.return=c,p):(p=r(p,g),p.return=c,p)}function i(c,p,g,k){var C=g.type;return C===an?d(c,p,g.props.children,k,g.key):p!==null&&(p.elementType===C||typeof C=="object"&&C!==null&&C.$$typeof===So&&fr(C)===p.type)?(p=r(p,g.props),ws(p,g),p.return=c,p):(p=Gi(g.type,g.key,g.props,null,c.mode,k),ws(p,g),p.return=c,p)}function u(c,p,g,k){return p===null||p.tag!==4||p.stateNode.containerInfo!==g.containerInfo||p.stateNode.implementation!==g.implementation?(p=yd(g,c.mode,k),p.return=c,p):(p=r(p,g.children||[]),p.return=c,p)}function d(c,p,g,k,C){return p===null||p.tag!==7?(p=hr(g,c.mode,k,C),p.return=c,p):(p=r(p,g),p.return=c,p)}function f(c,p,g){if(typeof p=="string"&&p!==""||typeof p=="number"||typeof p=="bigint")return p=gd(""+p,c.mode,g),p.return=c,p;if(typeof p=="object"&&p!==null){switch(p.$$typeof){case xi:return g=Gi(p.type,p.key,p.props,null,c.mode,g),ws(g,p),g.return=c,g;case Os:return p=yd(p,c.mode,g),p.return=c,p;case So:return p=fr(p),f(c,p,g)}if(Ds(p)||Cs(p))return p=hr(p,c.mode,g,null),p.return=c,p;if(typeof p.then=="function")return f(c,Ei(p),g);if(p.$$typeof===ao)return f(c,Ri(c,p),g);Oi(c,p)}return null}function m(c,p,g,k){var C=p!==null?p.key:null;if(typeof g=="string"&&g!==""||typeof g=="number"||typeof g=="bigint")return C!==null?null:l(c,p,""+g,k);if(typeof g=="object"&&g!==null){switch(g.$$typeof){case xi:return g.key===C?i(c,p,g,k):null;case Os:return g.key===C?u(c,p,g,k):null;case So:return g=fr(g),m(c,p,g,k)}if(Ds(g)||Cs(g))return C!==null?null:d(c,p,g,k,null);if(typeof g.then=="function")return m(c,p,Ei(g),k);if(g.$$typeof===ao)return m(c,p,Ri(c,g),k);Oi(c,g)}return null}function h(c,p,g,k,C){if(typeof k=="string"&&k!==""||typeof k=="number"||typeof k=="bigint")return c=c.get(g)||null,l(p,c,""+k,C);if(typeof k=="object"&&k!==null){switch(k.$$typeof){case xi:return c=c.get(k.key===null?g:k.key)||null,i(p,c,k,C);case Os:return c=c.get(k.key===null?g:k.key)||null,u(p,c,k,C);case So:return k=fr(k),h(c,p,g,k,C)}if(Ds(k)||Cs(k))return c=c.get(g)||null,d(p,c,k,C,null);if(typeof k.then=="function")return h(c,p,g,Ei(k),C);if(k.$$typeof===ao)return h(c,p,g,Ri(p,k),C);Oi(p,k)}return null}function b(c,p,g,k){for(var C=null,w=null,S=p,L=p=0,E=null;S!==null&&L<g.length;L++){S.index>L?(E=S,S=null):E=S.sibling;var P=m(c,S,g[L],k);if(P===null){S===null&&(S=E);break}e&&S&&P.alternate===null&&t(c,S),p=n(P,p,L),w===null?C=P:w.sibling=P,w=P,S=E}if(L===g.length)return a(c,S),ie&&eo(c,L),C;if(S===null){for(;L<g.length;L++)S=f(c,g[L],k),S!==null&&(p=n(S,p,L),w===null?C=S:w.sibling=S,w=S);return ie&&eo(c,L),C}for(S=o(S);L<g.length;L++)E=h(S,c,L,g[L],k),E!==null&&(e&&E.alternate!==null&&S.delete(E.key===null?L:E.key),p=n(E,p,L),w===null?C=E:w.sibling=E,w=E);return e&&S.forEach(function(j){return t(c,j)}),ie&&eo(c,L),C}function y(c,p,g,k){if(g==null)throw Error(I(151));for(var C=null,w=null,S=p,L=p=0,E=null,P=g.next();S!==null&&!P.done;L++,P=g.next()){S.index>L?(E=S,S=null):E=S.sibling;var j=m(c,S,P.value,k);if(j===null){S===null&&(S=E);break}e&&S&&j.alternate===null&&t(c,S),p=n(j,p,L),w===null?C=j:w.sibling=j,w=j,S=E}if(P.done)return a(c,S),ie&&eo(c,L),C;if(S===null){for(;!P.done;L++,P=g.next())P=f(c,P.value,k),P!==null&&(p=n(P,p,L),w===null?C=P:w.sibling=P,w=P);return ie&&eo(c,L),C}for(S=o(S);!P.done;L++,P=g.next())P=h(S,c,L,P.value,k),P!==null&&(e&&P.alternate!==null&&S.delete(P.key===null?L:P.key),p=n(P,p,L),w===null?C=P:w.sibling=P,w=P);return e&&S.forEach(function(ne){return t(c,ne)}),ie&&eo(c,L),C}function x(c,p,g,k){if(typeof g=="object"&&g!==null&&g.type===an&&g.key===null&&(g=g.props.children),typeof g=="object"&&g!==null){switch(g.$$typeof){case xi:e:{for(var C=g.key;p!==null;){if(p.key===C){if(C=g.type,C===an){if(p.tag===7){a(c,p.sibling),k=r(p,g.props.children),k.return=c,c=k;break e}}else if(p.elementType===C||typeof C=="object"&&C!==null&&C.$$typeof===So&&fr(C)===p.type){a(c,p.sibling),k=r(p,g.props),ws(k,g),k.return=c,c=k;break e}a(c,p);break}else t(c,p);p=p.sibling}g.type===an?(k=hr(g.props.children,c.mode,k,g.key),k.return=c,c=k):(k=Gi(g.type,g.key,g.props,null,c.mode,k),ws(k,g),k.return=c,c=k)}return s(c);case Os:e:{for(C=g.key;p!==null;){if(p.key===C)if(p.tag===4&&p.stateNode.containerInfo===g.containerInfo&&p.stateNode.implementation===g.implementation){a(c,p.sibling),k=r(p,g.children||[]),k.return=c,c=k;break e}else{a(c,p);break}else t(c,p);p=p.sibling}k=yd(g,c.mode,k),k.return=c,c=k}return s(c);case So:return g=fr(g),x(c,p,g,k)}if(Ds(g))return b(c,p,g,k);if(Cs(g)){if(C=Cs(g),typeof C!="function")throw Error(I(150));return g=C.call(g),y(c,p,g,k)}if(typeof g.then=="function")return x(c,p,Ei(g),k);if(g.$$typeof===ao)return x(c,p,Ri(c,g),k);Oi(c,g)}return typeof g=="string"&&g!==""||typeof g=="number"||typeof g=="bigint"?(g=""+g,p!==null&&p.tag===6?(a(c,p.sibling),k=r(p,g),k.return=c,c=k):(a(c,p),k=gd(g,c.mode,k),k.return=c,c=k),s(c)):a(c,p)}return function(c,p,g,k){try{tl=0;var C=x(c,p,g,k);return bn=null,C}catch(S){if(S===_n||S===Bu)throw S;var w=$t(29,S,null,c.mode);return w.lanes=k,w.return=c,w}finally{}}}var xr=gv(!0),yv=gv(!1),Lo=!1;function em(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function sf(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function Bo(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function _o(e,t,a){var o=e.updateQueue;if(o===null)return null;if(o=o.shared,(me&2)!==0){var r=o.pending;return r===null?t.next=t:(t.next=r.next,r.next=t),o.pending=t,t=su(e),iv(e,null,a),t}return Mu(e,o,t,a),su(e)}function zs(e,t,a){if(t=t.updateQueue,t!==null&&(t=t.shared,(a&4194048)!==0)){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,By(e,a)}}function bd(e,t){var a=e.updateQueue,o=e.alternate;if(o!==null&&(o=o.updateQueue,a===o)){var r=null,n=null;if(a=a.firstBaseUpdate,a!==null){do{var s={lane:a.lane,tag:a.tag,payload:a.payload,callback:null,next:null};n===null?r=n=s:n=n.next=s,a=a.next}while(a!==null);n===null?r=n=t:n=n.next=t}else r=n=t;a={baseState:o.baseState,firstBaseUpdate:r,lastBaseUpdate:n,shared:o.shared,callbacks:o.callbacks},e.updateQueue=a;return}e=a.lastBaseUpdate,e===null?a.firstBaseUpdate=t:e.next=t,a.lastBaseUpdate=t}var lf=!1;function Hs(){if(lf){var e=vn;if(e!==null)throw e}}function Fs(e,t,a,o){lf=!1;var r=e.updateQueue;Lo=!1;var n=r.firstBaseUpdate,s=r.lastBaseUpdate,l=r.shared.pending;if(l!==null){r.shared.pending=null;var i=l,u=i.next;i.next=null,s===null?n=u:s.next=u,s=i;var d=e.alternate;d!==null&&(d=d.updateQueue,l=d.lastBaseUpdate,l!==s&&(l===null?d.firstBaseUpdate=u:l.next=u,d.lastBaseUpdate=i))}if(n!==null){var f=r.baseState;s=0,d=u=i=null,l=n;do{var m=l.lane&-536870913,h=m!==l.lane;if(h?(le&m)===m:(o&m)===m){m!==0&&m===In&&(lf=!0),d!==null&&(d=d.next={lane:0,tag:l.tag,payload:l.payload,callback:null,next:null});e:{var b=e,y=l;m=t;var x=a;switch(y.tag){case 1:if(b=y.payload,typeof b=="function"){f=b.call(x,f,m);break e}f=b;break e;case 3:b.flags=b.flags&-65537|128;case 0:if(b=y.payload,m=typeof b=="function"?b.call(x,f,m):b,m==null)break e;f=_e({},f,m);break e;case 2:Lo=!0}}m=l.callback,m!==null&&(e.flags|=64,h&&(e.flags|=8192),h=r.callbacks,h===null?r.callbacks=[m]:h.push(m))}else h={lane:m,tag:l.tag,payload:l.payload,callback:l.callback,next:null},d===null?(u=d=h,i=f):d=d.next=h,s|=m;if(l=l.next,l===null){if(l=r.shared.pending,l===null)break;h=l,l=h.next,h.next=null,r.lastBaseUpdate=h,r.shared.pending=null}}while(!0);d===null&&(i=f),r.baseState=i,r.firstBaseUpdate=u,r.lastBaseUpdate=d,n===null&&(r.shared.lanes=0),jo|=s,e.lanes=s,e.memoizedState=f}}function vv(e,t){if(typeof e!="function")throw Error(I(191,e));e.call(t)}function bv(e,t){var a=e.callbacks;if(a!==null)for(e.callbacks=null,e=0;e<a.length;e++)vv(a[e],t)}var wn=Ha(null),cu=Ha(0);function Tg(e,t){e=mo,Re(cu,e),Re(wn,t),mo=e|t.baseLanes}function uf(){Re(cu,mo),Re(wn,wn.current)}function tm(){mo=cu.current,ht(wn),ht(cu)}var sa=Ha(null),ya=null;function Io(e){var t=e.alternate;Re(Xe,Xe.current&1),Re(sa,e),ya===null&&(t===null||wn.current!==null||t.memoizedState!==null)&&(ya=e)}function cf(e){Re(Xe,Xe.current),Re(sa,e),ya===null&&(ya=e)}function kv(e){e.tag===22?(Re(Xe,Xe.current),Re(sa,e),ya===null&&(ya=e)):wo(e)}function wo(){Re(Xe,Xe.current),Re(sa,sa.current)}function Jt(e){ht(sa),ya===e&&(ya=null),ht(Xe)}var Xe=Ha(0);function du(e){for(var t=e;t!==null;){if(t.tag===13){var a=t.memoizedState;if(a!==null&&(a=a.dehydrated,a===null||Rf(a)||Ef(a)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var uo=0,Y=null,Le=null,Ze=null,fu=!1,kn=!1,Sr=!1,mu=0,al=0,xn=null,FC=0;function Ge(){throw Error(I(321))}function am(e,t){if(t===null)return!1;for(var a=0;a<t.length&&a<e.length;a++)if(!na(e[a],t[a]))return!1;return!0}function om(e,t,a,o,r,n){return uo=n,Y=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,V.H=e===null||e.memoizedState===null?Zv:pm,Sr=!1,n=a(o,r),Sr=!1,kn&&(n=Sv(t,a,o,r)),xv(e),n}function xv(e){V.H=ol;var t=Le!==null&&Le.next!==null;if(uo=0,Ze=Le=Y=null,fu=!1,al=0,xn=null,t)throw Error(I(300));e===null||et||(e=e.dependencies,e!==null&&iu(e)&&(et=!0))}function Sv(e,t,a,o){Y=e;var r=0;do{if(kn&&(xn=null),al=0,kn=!1,25<=r)throw Error(I(301));if(r+=1,Ze=Le=null,e.updateQueue!=null){var n=e.updateQueue;n.lastEffect=null,n.events=null,n.stores=null,n.memoCache!=null&&(n.memoCache.index=0)}V.H=Jv,n=t(a,o)}while(kn);return n}function GC(){var e=V.H,t=e.useState()[0];return t=typeof t.then=="function"?gl(t):t,e=e.useState()[0],(Le!==null?Le.memoizedState:null)!==e&&(Y.flags|=1024),t}function rm(){var e=mu!==0;return mu=0,e}function nm(e,t,a){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~a}function sm(e){if(fu){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}fu=!1}uo=0,Ze=Le=Y=null,kn=!1,al=mu=0,xn=null}function Pt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return Ze===null?Y.memoizedState=Ze=e:Ze=Ze.next=e,Ze}function Qe(){if(Le===null){var e=Y.alternate;e=e!==null?e.memoizedState:null}else e=Le.next;var t=Ze===null?Y.memoizedState:Ze.next;if(t!==null)Ze=t,Le=e;else{if(e===null)throw Y.alternate===null?Error(I(467)):Error(I(310));Le=e,e={memoizedState:Le.memoizedState,baseState:Le.baseState,baseQueue:Le.baseQueue,queue:Le.queue,next:null},Ze===null?Y.memoizedState=Ze=e:Ze=Ze.next=e}return Ze}function _u(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function gl(e){var t=al;return al+=1,xn===null&&(xn=[]),e=hv(xn,e,t),t=Y,(Ze===null?t.memoizedState:Ze.next)===null&&(t=t.alternate,V.H=t===null||t.memoizedState===null?Zv:pm),e}function qu(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return gl(e);if(e.$$typeof===ao)return St(e)}throw Error(I(438,String(e)))}function lm(e){var t=null,a=Y.updateQueue;if(a!==null&&(t=a.memoCache),t==null){var o=Y.alternate;o!==null&&(o=o.updateQueue,o!==null&&(o=o.memoCache,o!=null&&(t={data:o.data.map(function(r){return r.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),a===null&&(a=_u(),Y.updateQueue=a),a.memoCache=t,a=t.data[t.index],a===void 0)for(a=t.data[t.index]=Array(e),o=0;o<e;o++)a[o]=T0;return t.index++,a}function co(e,t){return typeof t=="function"?t(e):t}function ji(e){var t=Qe();return im(t,Le,e)}function im(e,t,a){var o=e.queue;if(o===null)throw Error(I(311));o.lastRenderedReducer=a;var r=e.baseQueue,n=o.pending;if(n!==null){if(r!==null){var s=r.next;r.next=n.next,n.next=s}t.baseQueue=r=n,o.pending=null}if(n=e.baseState,r===null)e.memoizedState=n;else{t=r.next;var l=s=null,i=null,u=t,d=!1;do{var f=u.lane&-536870913;if(f!==u.lane?(le&f)===f:(uo&f)===f){var m=u.revertLane;if(m===0)i!==null&&(i=i.next={lane:0,revertLane:0,gesture:null,action:u.action,hasEagerState:u.hasEagerState,eagerState:u.eagerState,next:null}),f===In&&(d=!0);else if((uo&m)===m){u=u.next,m===In&&(d=!0);continue}else f={lane:0,revertLane:u.revertLane,gesture:null,action:u.action,hasEagerState:u.hasEagerState,eagerState:u.eagerState,next:null},i===null?(l=i=f,s=n):i=i.next=f,Y.lanes|=m,jo|=m;f=u.action,Sr&&a(n,f),n=u.hasEagerState?u.eagerState:a(n,f)}else m={lane:f,revertLane:u.revertLane,gesture:u.gesture,action:u.action,hasEagerState:u.hasEagerState,eagerState:u.eagerState,next:null},i===null?(l=i=m,s=n):i=i.next=m,Y.lanes|=f,jo|=f;u=u.next}while(u!==null&&u!==t);if(i===null?s=n:i.next=l,!na(n,e.memoizedState)&&(et=!0,d&&(a=vn,a!==null)))throw a;e.memoizedState=n,e.baseState=s,e.baseQueue=i,o.lastRenderedState=n}return r===null&&(o.lanes=0),[e.memoizedState,o.dispatch]}function kd(e){var t=Qe(),a=t.queue;if(a===null)throw Error(I(311));a.lastRenderedReducer=e;var o=a.dispatch,r=a.pending,n=t.memoizedState;if(r!==null){a.pending=null;var s=r=r.next;do n=e(n,s.action),s=s.next;while(s!==r);na(n,t.memoizedState)||(et=!0),t.memoizedState=n,t.baseQueue===null&&(t.baseState=n),a.lastRenderedState=n}return[n,o]}function Lv(e,t,a){var o=Y,r=Qe(),n=ie;if(n){if(a===void 0)throw Error(I(407));a=a()}else a=t();var s=!na((Le||r).memoizedState,a);if(s&&(r.memoizedState=a,et=!0),r=r.queue,um(wv.bind(null,o,r,e),[e]),r.getSnapshot!==t||s||Ze!==null&&Ze.memoizedState.tag&1){if(o.flags|=2048,An(9,{destroy:void 0},Iv.bind(null,o,r,a,t),null),Te===null)throw Error(I(349));n||(uo&127)!==0||Cv(o,t,a)}return a}function Cv(e,t,a){e.flags|=16384,e={getSnapshot:t,value:a},t=Y.updateQueue,t===null?(t=_u(),Y.updateQueue=t,t.stores=[e]):(a=t.stores,a===null?t.stores=[e]:a.push(e))}function Iv(e,t,a,o){t.value=a,t.getSnapshot=o,Av(t)&&Tv(e)}function wv(e,t,a){return a(function(){Av(t)&&Tv(e)})}function Av(e){var t=e.getSnapshot;e=e.value;try{var a=t();return!na(e,a)}catch{return!0}}function Tv(e){var t=Ar(e,2);t!==null&&Gt(t,e,2)}function df(e){var t=Pt();if(typeof e=="function"){var a=e;if(e=a(),Sr){To(!0);try{a()}finally{To(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:co,lastRenderedState:e},t}function Rv(e,t,a,o){return e.baseState=a,im(e,Le,typeof o=="function"?o:co)}function VC(e,t,a,o,r){if(Uu(e))throw Error(I(485));if(e=t.action,e!==null){var n={payload:r,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(s){n.listeners.push(s)}};V.T!==null?a(!0):n.isTransition=!1,o(n),a=t.pending,a===null?(n.next=t.pending=n,Ev(t,n)):(n.next=a.next,t.pending=a.next=n)}}function Ev(e,t){var a=t.action,o=t.payload,r=e.state;if(t.isTransition){var n=V.T,s={};V.T=s;try{var l=a(r,o),i=V.S;i!==null&&i(s,l),Rg(e,t,l)}catch(u){ff(e,t,u)}finally{n!==null&&s.types!==null&&(n.types=s.types),V.T=n}}else try{n=a(r,o),Rg(e,t,n)}catch(u){ff(e,t,u)}}function Rg(e,t,a){a!==null&&typeof a=="object"&&typeof a.then=="function"?a.then(function(o){Eg(e,t,o)},function(o){return ff(e,t,o)}):Eg(e,t,a)}function Eg(e,t,a){t.status="fulfilled",t.value=a,Ov(t),e.state=a,t=e.pending,t!==null&&(a=t.next,a===t?e.pending=null:(a=a.next,t.next=a,Ev(e,a)))}function ff(e,t,a){var o=e.pending;if(e.pending=null,o!==null){o=o.next;do t.status="rejected",t.reason=a,Ov(t),t=t.next;while(t!==o)}e.action=null}function Ov(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Dv(e,t){return t}function Og(e,t){if(ie){var a=Te.formState;if(a!==null){e:{var o=Y;if(ie){if(Be){t:{for(var r=Be,n=ga;r.nodeType!==8;){if(!n){r=null;break t}if(r=va(r.nextSibling),r===null){r=null;break t}}n=r.data,r=n==="F!"||n==="F"?r:null}if(r){Be=va(r.nextSibling),o=r.data==="F!";break e}}Go(o)}o=!1}o&&(t=a[0])}}return a=Pt(),a.memoizedState=a.baseState=t,o={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Dv,lastRenderedState:t},a.queue=o,a=Wv.bind(null,Y,o),o.dispatch=a,o=df(!1),n=mm.bind(null,Y,!1,o.queue),o=Pt(),r={state:t,dispatch:null,action:e,pending:null},o.queue=r,a=VC.bind(null,Y,r,n,a),r.dispatch=a,o.memoizedState=e,[t,a,!1]}function Dg(e){var t=Qe();return Pv(t,Le,e)}function Pv(e,t,a){if(t=im(e,t,Dv)[0],e=ji(co)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var o=gl(t)}catch(s){throw s===_n?Bu:s}else o=t;t=Qe();var r=t.queue,n=r.dispatch;return a!==t.memoizedState&&(Y.flags|=2048,An(9,{destroy:void 0},jC.bind(null,r,a),null)),[o,n,e]}function jC(e,t){e.action=t}function Pg(e){var t=Qe(),a=Le;if(a!==null)return Pv(t,a,e);Qe(),t=t.memoizedState,a=Qe();var o=a.queue.dispatch;return a.memoizedState=e,[t,o,!1]}function An(e,t,a,o){return e={tag:e,create:a,deps:o,inst:t,next:null},t=Y.updateQueue,t===null&&(t=_u(),Y.updateQueue=t),a=t.lastEffect,a===null?t.lastEffect=e.next=e:(o=a.next,a.next=e,e.next=o,t.lastEffect=e),e}function Mv(){return Qe().memoizedState}function Xi(e,t,a,o){var r=Pt();Y.flags|=e,r.memoizedState=An(1|t,{destroy:void 0},a,o===void 0?null:o)}function Nu(e,t,a,o){var r=Qe();o=o===void 0?null:o;var n=r.memoizedState.inst;Le!==null&&o!==null&&am(o,Le.memoizedState.deps)?r.memoizedState=An(t,n,a,o):(Y.flags|=e,r.memoizedState=An(1|t,n,a,o))}function Mg(e,t){Xi(8390656,8,e,t)}function um(e,t){Nu(2048,8,e,t)}function XC(e){Y.flags|=4;var t=Y.updateQueue;if(t===null)t=_u(),Y.updateQueue=t,t.events=[e];else{var a=t.events;a===null?t.events=[e]:a.push(e)}}function Bv(e){var t=Qe().memoizedState;return XC({ref:t,nextImpl:e}),function(){if((me&2)!==0)throw Error(I(440));return t.impl.apply(void 0,arguments)}}function _v(e,t){return Nu(4,2,e,t)}function qv(e,t){return Nu(4,4,e,t)}function Nv(e,t){if(typeof t=="function"){e=e();var a=t(e);return function(){typeof a=="function"?a():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function Uv(e,t,a){a=a!=null?a.concat([e]):null,Nu(4,4,Nv.bind(null,t,e),a)}function cm(){}function zv(e,t){var a=Qe();t=t===void 0?null:t;var o=a.memoizedState;return t!==null&&am(t,o[1])?o[0]:(a.memoizedState=[e,t],e)}function Hv(e,t){var a=Qe();t=t===void 0?null:t;var o=a.memoizedState;if(t!==null&&am(t,o[1]))return o[0];if(o=e(),Sr){To(!0);try{e()}finally{To(!1)}}return a.memoizedState=[o,t],o}function dm(e,t,a){return a===void 0||(uo&1073741824)!==0&&(le&261930)===0?e.memoizedState=t:(e.memoizedState=a,e=Rb(),Y.lanes|=e,jo|=e,a)}function Fv(e,t,a,o){return na(a,t)?a:wn.current!==null?(e=dm(e,a,o),na(e,t)||(et=!0),e):(uo&42)===0||(uo&1073741824)!==0&&(le&261930)===0?(et=!0,e.memoizedState=a):(e=Rb(),Y.lanes|=e,jo|=e,t)}function Gv(e,t,a,o,r){var n=pe.p;pe.p=n!==0&&8>n?n:8;var s=V.T,l={};V.T=l,mm(e,!1,t,a);try{var i=r(),u=V.S;if(u!==null&&u(l,i),i!==null&&typeof i=="object"&&typeof i.then=="function"){var d=HC(i,o);Gs(e,t,d,ra(e))}else Gs(e,t,o,ra(e))}catch(f){Gs(e,t,{then:function(){},status:"rejected",reason:f},ra())}finally{pe.p=n,s!==null&&l.types!==null&&(s.types=l.types),V.T=s}}function QC(){}function mf(e,t,a,o){if(e.tag!==5)throw Error(I(476));var r=Vv(e).queue;Gv(e,r,t,pr,a===null?QC:function(){return jv(e),a(o)})}function Vv(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:pr,baseState:pr,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:co,lastRenderedState:pr},next:null};var a={};return t.next={memoizedState:a,baseState:a,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:co,lastRenderedState:a},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function jv(e){var t=Vv(e);t.next===null&&(t=e.alternate.memoizedState),Gs(e,t.next.queue,{},ra())}function fm(){return St(sl)}function Xv(){return Qe().memoizedState}function Qv(){return Qe().memoizedState}function WC(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var a=ra();e=Bo(a);var o=_o(t,e,a);o!==null&&(Gt(o,t,a),zs(o,t,a)),t={cache:Zf()},e.payload=t;return}t=t.return}}function YC(e,t,a){var o=ra();a={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},Uu(e)?Yv(t,a):(a=Qf(e,t,a,o),a!==null&&(Gt(a,e,o),Kv(a,t,o)))}function Wv(e,t,a){var o=ra();Gs(e,t,a,o)}function Gs(e,t,a,o){var r={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null};if(Uu(e))Yv(t,r);else{var n=e.alternate;if(e.lanes===0&&(n===null||n.lanes===0)&&(n=t.lastRenderedReducer,n!==null))try{var s=t.lastRenderedState,l=n(s,a);if(r.hasEagerState=!0,r.eagerState=l,na(l,s))return Mu(e,t,r,0),Te===null&&Pu(),!1}catch{}finally{}if(a=Qf(e,t,r,o),a!==null)return Gt(a,e,o),Kv(a,t,o),!0}return!1}function mm(e,t,a,o){if(o={lane:2,revertLane:Sm(),gesture:null,action:o,hasEagerState:!1,eagerState:null,next:null},Uu(e)){if(t)throw Error(I(479))}else t=Qf(e,a,o,2),t!==null&&Gt(t,e,2)}function Uu(e){var t=e.alternate;return e===Y||t!==null&&t===Y}function Yv(e,t){kn=fu=!0;var a=e.pending;a===null?t.next=t:(t.next=a.next,a.next=t),e.pending=t}function Kv(e,t,a){if((a&4194048)!==0){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,By(e,a)}}var ol={readContext:St,use:qu,useCallback:Ge,useContext:Ge,useEffect:Ge,useImperativeHandle:Ge,useLayoutEffect:Ge,useInsertionEffect:Ge,useMemo:Ge,useReducer:Ge,useRef:Ge,useState:Ge,useDebugValue:Ge,useDeferredValue:Ge,useTransition:Ge,useSyncExternalStore:Ge,useId:Ge,useHostTransitionStatus:Ge,useFormState:Ge,useActionState:Ge,useOptimistic:Ge,useMemoCache:Ge,useCacheRefresh:Ge};ol.useEffectEvent=Ge;var Zv={readContext:St,use:qu,useCallback:function(e,t){return Pt().memoizedState=[e,t===void 0?null:t],e},useContext:St,useEffect:Mg,useImperativeHandle:function(e,t,a){a=a!=null?a.concat([e]):null,Xi(4194308,4,Nv.bind(null,t,e),a)},useLayoutEffect:function(e,t){return Xi(4194308,4,e,t)},useInsertionEffect:function(e,t){Xi(4,2,e,t)},useMemo:function(e,t){var a=Pt();t=t===void 0?null:t;var o=e();if(Sr){To(!0);try{e()}finally{To(!1)}}return a.memoizedState=[o,t],o},useReducer:function(e,t,a){var o=Pt();if(a!==void 0){var r=a(t);if(Sr){To(!0);try{a(t)}finally{To(!1)}}}else r=t;return o.memoizedState=o.baseState=r,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:r},o.queue=e,e=e.dispatch=YC.bind(null,Y,e),[o.memoizedState,e]},useRef:function(e){var t=Pt();return e={current:e},t.memoizedState=e},useState:function(e){e=df(e);var t=e.queue,a=Wv.bind(null,Y,t);return t.dispatch=a,[e.memoizedState,a]},useDebugValue:cm,useDeferredValue:function(e,t){var a=Pt();return dm(a,e,t)},useTransition:function(){var e=df(!1);return e=Gv.bind(null,Y,e.queue,!0,!1),Pt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,a){var o=Y,r=Pt();if(ie){if(a===void 0)throw Error(I(407));a=a()}else{if(a=t(),Te===null)throw Error(I(349));(le&127)!==0||Cv(o,t,a)}r.memoizedState=a;var n={value:a,getSnapshot:t};return r.queue=n,Mg(wv.bind(null,o,n,e),[e]),o.flags|=2048,An(9,{destroy:void 0},Iv.bind(null,o,n,a,t),null),a},useId:function(){var e=Pt(),t=Te.identifierPrefix;if(ie){var a=Na,o=qa;a=(o&~(1<<32-oa(o)-1)).toString(32)+a,t="_"+t+"R_"+a,a=mu++,0<a&&(t+="H"+a.toString(32)),t+="_"}else a=FC++,t="_"+t+"r_"+a.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:fm,useFormState:Og,useActionState:Og,useOptimistic:function(e){var t=Pt();t.memoizedState=t.baseState=e;var a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=a,t=mm.bind(null,Y,!0,a),a.dispatch=t,[e,t]},useMemoCache:lm,useCacheRefresh:function(){return Pt().memoizedState=WC.bind(null,Y)},useEffectEvent:function(e){var t=Pt(),a={impl:e};return t.memoizedState=a,function(){if((me&2)!==0)throw Error(I(440));return a.impl.apply(void 0,arguments)}}},pm={readContext:St,use:qu,useCallback:zv,useContext:St,useEffect:um,useImperativeHandle:Uv,useInsertionEffect:_v,useLayoutEffect:qv,useMemo:Hv,useReducer:ji,useRef:Mv,useState:function(){return ji(co)},useDebugValue:cm,useDeferredValue:function(e,t){var a=Qe();return Fv(a,Le.memoizedState,e,t)},useTransition:function(){var e=ji(co)[0],t=Qe().memoizedState;return[typeof e=="boolean"?e:gl(e),t]},useSyncExternalStore:Lv,useId:Xv,useHostTransitionStatus:fm,useFormState:Dg,useActionState:Dg,useOptimistic:function(e,t){var a=Qe();return Rv(a,Le,e,t)},useMemoCache:lm,useCacheRefresh:Qv};pm.useEffectEvent=Bv;var Jv={readContext:St,use:qu,useCallback:zv,useContext:St,useEffect:um,useImperativeHandle:Uv,useInsertionEffect:_v,useLayoutEffect:qv,useMemo:Hv,useReducer:kd,useRef:Mv,useState:function(){return kd(co)},useDebugValue:cm,useDeferredValue:function(e,t){var a=Qe();return Le===null?dm(a,e,t):Fv(a,Le.memoizedState,e,t)},useTransition:function(){var e=kd(co)[0],t=Qe().memoizedState;return[typeof e=="boolean"?e:gl(e),t]},useSyncExternalStore:Lv,useId:Xv,useHostTransitionStatus:fm,useFormState:Pg,useActionState:Pg,useOptimistic:function(e,t){var a=Qe();return Le!==null?Rv(a,Le,e,t):(a.baseState=e,[e,a.queue.dispatch])},useMemoCache:lm,useCacheRefresh:Qv};Jv.useEffectEvent=Bv;function xd(e,t,a,o){t=e.memoizedState,a=a(o,t),a=a==null?t:_e({},t,a),e.memoizedState=a,e.lanes===0&&(e.updateQueue.baseState=a)}var pf={enqueueSetState:function(e,t,a){e=e._reactInternals;var o=ra(),r=Bo(o);r.payload=t,a!=null&&(r.callback=a),t=_o(e,r,o),t!==null&&(Gt(t,e,o),zs(t,e,o))},enqueueReplaceState:function(e,t,a){e=e._reactInternals;var o=ra(),r=Bo(o);r.tag=1,r.payload=t,a!=null&&(r.callback=a),t=_o(e,r,o),t!==null&&(Gt(t,e,o),zs(t,e,o))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var a=ra(),o=Bo(a);o.tag=2,t!=null&&(o.callback=t),t=_o(e,o,a),t!==null&&(Gt(t,e,a),zs(t,e,a))}};function Bg(e,t,a,o,r,n,s){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(o,n,s):t.prototype&&t.prototype.isPureReactComponent?!Js(a,o)||!Js(r,n):!0}function _g(e,t,a,o){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(a,o),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(a,o),t.state!==e&&pf.enqueueReplaceState(t,t.state,null)}function Lr(e,t){var a=t;if("ref"in t){a={};for(var o in t)o!=="ref"&&(a[o]=t[o])}if(e=e.defaultProps){a===t&&(a=_e({},a));for(var r in e)a[r]===void 0&&(a[r]=e[r])}return a}function $v(e){nu(e)}function eb(e){console.error(e)}function tb(e){nu(e)}function pu(e,t){try{var a=e.onUncaughtError;a(t.value,{componentStack:t.stack})}catch(o){setTimeout(function(){throw o})}}function qg(e,t,a){try{var o=e.onCaughtError;o(a.value,{componentStack:a.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(r){setTimeout(function(){throw r})}}function hf(e,t,a){return a=Bo(a),a.tag=3,a.payload={element:null},a.callback=function(){pu(e,t)},a}function ab(e){return e=Bo(e),e.tag=3,e}function ob(e,t,a,o){var r=a.type.getDerivedStateFromError;if(typeof r=="function"){var n=o.value;e.payload=function(){return r(n)},e.callback=function(){qg(t,a,o)}}var s=a.stateNode;s!==null&&typeof s.componentDidCatch=="function"&&(e.callback=function(){qg(t,a,o),typeof r!="function"&&(qo===null?qo=new Set([this]):qo.add(this));var l=o.stack;this.componentDidCatch(o.value,{componentStack:l!==null?l:""})})}function KC(e,t,a,o,r){if(a.flags|=32768,o!==null&&typeof o=="object"&&typeof o.then=="function"){if(t=a.alternate,t!==null&&Bn(t,a,r,!0),a=sa.current,a!==null){switch(a.tag){case 31:case 13:return ya===null?bu():a.alternate===null&&Ve===0&&(Ve=3),a.flags&=-257,a.flags|=65536,a.lanes=r,o===uu?a.flags|=16384:(t=a.updateQueue,t===null?a.updateQueue=new Set([o]):t.add(o),Dd(e,o,r)),!1;case 22:return a.flags|=65536,o===uu?a.flags|=16384:(t=a.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([o])},a.updateQueue=t):(a=t.retryQueue,a===null?t.retryQueue=new Set([o]):a.add(o)),Dd(e,o,r)),!1}throw Error(I(435,a.tag))}return Dd(e,o,r),bu(),!1}if(ie)return t=sa.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=r,o!==tf&&(e=Error(I(422),{cause:o}),el(ha(e,a)))):(o!==tf&&(t=Error(I(423),{cause:o}),el(ha(t,a))),e=e.current.alternate,e.flags|=65536,r&=-r,e.lanes|=r,o=ha(o,a),r=hf(e.stateNode,o,r),bd(e,r),Ve!==4&&(Ve=2)),!1;var n=Error(I(520),{cause:o});if(n=ha(n,a),Xs===null?Xs=[n]:Xs.push(n),Ve!==4&&(Ve=2),t===null)return!0;o=ha(o,a),a=t;do{switch(a.tag){case 3:return a.flags|=65536,e=r&-r,a.lanes|=e,e=hf(a.stateNode,o,e),bd(a,e),!1;case 1:if(t=a.type,n=a.stateNode,(a.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||n!==null&&typeof n.componentDidCatch=="function"&&(qo===null||!qo.has(n))))return a.flags|=65536,r&=-r,a.lanes|=r,r=ab(r),ob(r,e,a,o),bd(a,r),!1}a=a.return}while(a!==null);return!1}var hm=Error(I(461)),et=!1;function bt(e,t,a,o){t.child=e===null?yv(t,null,a,o):xr(t,e.child,a,o)}function Ng(e,t,a,o,r){a=a.render;var n=t.ref;if("ref"in o){var s={};for(var l in o)l!=="ref"&&(s[l]=o[l])}else s=o;return kr(t),o=om(e,t,a,s,n,r),l=rm(),e!==null&&!et?(nm(e,t,r),fo(e,t,r)):(ie&&l&&Yf(t),t.flags|=1,bt(e,t,o,r),t.child)}function Ug(e,t,a,o,r){if(e===null){var n=a.type;return typeof n=="function"&&!Wf(n)&&n.defaultProps===void 0&&a.compare===null?(t.tag=15,t.type=n,rb(e,t,n,o,r)):(e=Gi(a.type,null,o,t,t.mode,r),e.ref=t.ref,e.return=t,t.child=e)}if(n=e.child,!gm(e,r)){var s=n.memoizedProps;if(a=a.compare,a=a!==null?a:Js,a(s,o)&&e.ref===t.ref)return fo(e,t,r)}return t.flags|=1,e=no(n,o),e.ref=t.ref,e.return=t,t.child=e}function rb(e,t,a,o,r){if(e!==null){var n=e.memoizedProps;if(Js(n,o)&&e.ref===t.ref)if(et=!1,t.pendingProps=o=n,gm(e,r))(e.flags&131072)!==0&&(et=!0);else return t.lanes=e.lanes,fo(e,t,r)}return gf(e,t,a,o,r)}function nb(e,t,a,o){var r=o.children,n=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),o.mode==="hidden"){if((t.flags&128)!==0){if(n=n!==null?n.baseLanes|a:a,e!==null){for(o=t.child=e.child,r=0;o!==null;)r=r|o.lanes|o.childLanes,o=o.sibling;o=r&~n}else o=0,t.child=null;return zg(e,t,n,a,o)}if((a&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&Vi(t,n!==null?n.cachePool:null),n!==null?Tg(t,n):uf(),kv(t);else return o=t.lanes=536870912,zg(e,t,n!==null?n.baseLanes|a:a,a,o)}else n!==null?(Vi(t,n.cachePool),Tg(t,n),wo(t),t.memoizedState=null):(e!==null&&Vi(t,null),uf(),wo(t));return bt(e,t,r,a),t.child}function Ms(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function zg(e,t,a,o,r){var n=Jf();return n=n===null?null:{parent:$e._currentValue,pool:n},t.memoizedState={baseLanes:a,cachePool:n},e!==null&&Vi(t,null),uf(),kv(t),e!==null&&Bn(e,t,o,!0),t.childLanes=r,null}function Qi(e,t){return t=hu({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function Hg(e,t,a){return xr(t,e.child,null,a),e=Qi(t,t.pendingProps),e.flags|=2,Jt(t),t.memoizedState=null,e}function ZC(e,t,a){var o=t.pendingProps,r=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(ie){if(o.mode==="hidden")return e=Qi(t,o),t.lanes=536870912,Ms(null,e);if(cf(t),(e=Be)?(e=Zb(e,ga),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Fo!==null?{id:qa,overflow:Na}:null,retryLane:536870912,hydrationErrors:null},a=cv(e),a.return=t,t.child=a,xt=t,Be=null)):e=null,e===null)throw Go(t);return t.lanes=536870912,null}return Qi(t,o)}var n=e.memoizedState;if(n!==null){var s=n.dehydrated;if(cf(t),r)if(t.flags&256)t.flags&=-257,t=Hg(e,t,a);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(I(558));else if(et||Bn(e,t,a,!1),r=(a&e.childLanes)!==0,et||r){if(o=Te,o!==null&&(s=_y(o,a),s!==0&&s!==n.retryLane))throw n.retryLane=s,Ar(e,s),Gt(o,e,s),hm;bu(),t=Hg(e,t,a)}else e=n.treeContext,Be=va(s.nextSibling),xt=t,ie=!0,Mo=null,ga=!1,e!==null&&fv(t,e),t=Qi(t,o),t.flags|=4096;return t}return e=no(e.child,{mode:o.mode,children:o.children}),e.ref=t.ref,t.child=e,e.return=t,e}function Wi(e,t){var a=t.ref;if(a===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof a!="function"&&typeof a!="object")throw Error(I(284));(e===null||e.ref!==a)&&(t.flags|=4194816)}}function gf(e,t,a,o,r){return kr(t),a=om(e,t,a,o,void 0,r),o=rm(),e!==null&&!et?(nm(e,t,r),fo(e,t,r)):(ie&&o&&Yf(t),t.flags|=1,bt(e,t,a,r),t.child)}function Fg(e,t,a,o,r,n){return kr(t),t.updateQueue=null,a=Sv(t,o,a,r),xv(e),o=rm(),e!==null&&!et?(nm(e,t,n),fo(e,t,n)):(ie&&o&&Yf(t),t.flags|=1,bt(e,t,a,n),t.child)}function Gg(e,t,a,o,r){if(kr(t),t.stateNode===null){var n=dn,s=a.contextType;typeof s=="object"&&s!==null&&(n=St(s)),n=new a(o,n),t.memoizedState=n.state!==null&&n.state!==void 0?n.state:null,n.updater=pf,t.stateNode=n,n._reactInternals=t,n=t.stateNode,n.props=o,n.state=t.memoizedState,n.refs={},em(t),s=a.contextType,n.context=typeof s=="object"&&s!==null?St(s):dn,n.state=t.memoizedState,s=a.getDerivedStateFromProps,typeof s=="function"&&(xd(t,a,s,o),n.state=t.memoizedState),typeof a.getDerivedStateFromProps=="function"||typeof n.getSnapshotBeforeUpdate=="function"||typeof n.UNSAFE_componentWillMount!="function"&&typeof n.componentWillMount!="function"||(s=n.state,typeof n.componentWillMount=="function"&&n.componentWillMount(),typeof n.UNSAFE_componentWillMount=="function"&&n.UNSAFE_componentWillMount(),s!==n.state&&pf.enqueueReplaceState(n,n.state,null),Fs(t,o,n,r),Hs(),n.state=t.memoizedState),typeof n.componentDidMount=="function"&&(t.flags|=4194308),o=!0}else if(e===null){n=t.stateNode;var l=t.memoizedProps,i=Lr(a,l);n.props=i;var u=n.context,d=a.contextType;s=dn,typeof d=="object"&&d!==null&&(s=St(d));var f=a.getDerivedStateFromProps;d=typeof f=="function"||typeof n.getSnapshotBeforeUpdate=="function",l=t.pendingProps!==l,d||typeof n.UNSAFE_componentWillReceiveProps!="function"&&typeof n.componentWillReceiveProps!="function"||(l||u!==s)&&_g(t,n,o,s),Lo=!1;var m=t.memoizedState;n.state=m,Fs(t,o,n,r),Hs(),u=t.memoizedState,l||m!==u||Lo?(typeof f=="function"&&(xd(t,a,f,o),u=t.memoizedState),(i=Lo||Bg(t,a,i,o,m,u,s))?(d||typeof n.UNSAFE_componentWillMount!="function"&&typeof n.componentWillMount!="function"||(typeof n.componentWillMount=="function"&&n.componentWillMount(),typeof n.UNSAFE_componentWillMount=="function"&&n.UNSAFE_componentWillMount()),typeof n.componentDidMount=="function"&&(t.flags|=4194308)):(typeof n.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=o,t.memoizedState=u),n.props=o,n.state=u,n.context=s,o=i):(typeof n.componentDidMount=="function"&&(t.flags|=4194308),o=!1)}else{n=t.stateNode,sf(e,t),s=t.memoizedProps,d=Lr(a,s),n.props=d,f=t.pendingProps,m=n.context,u=a.contextType,i=dn,typeof u=="object"&&u!==null&&(i=St(u)),l=a.getDerivedStateFromProps,(u=typeof l=="function"||typeof n.getSnapshotBeforeUpdate=="function")||typeof n.UNSAFE_componentWillReceiveProps!="function"&&typeof n.componentWillReceiveProps!="function"||(s!==f||m!==i)&&_g(t,n,o,i),Lo=!1,m=t.memoizedState,n.state=m,Fs(t,o,n,r),Hs();var h=t.memoizedState;s!==f||m!==h||Lo||e!==null&&e.dependencies!==null&&iu(e.dependencies)?(typeof l=="function"&&(xd(t,a,l,o),h=t.memoizedState),(d=Lo||Bg(t,a,d,o,m,h,i)||e!==null&&e.dependencies!==null&&iu(e.dependencies))?(u||typeof n.UNSAFE_componentWillUpdate!="function"&&typeof n.componentWillUpdate!="function"||(typeof n.componentWillUpdate=="function"&&n.componentWillUpdate(o,h,i),typeof n.UNSAFE_componentWillUpdate=="function"&&n.UNSAFE_componentWillUpdate(o,h,i)),typeof n.componentDidUpdate=="function"&&(t.flags|=4),typeof n.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof n.componentDidUpdate!="function"||s===e.memoizedProps&&m===e.memoizedState||(t.flags|=4),typeof n.getSnapshotBeforeUpdate!="function"||s===e.memoizedProps&&m===e.memoizedState||(t.flags|=1024),t.memoizedProps=o,t.memoizedState=h),n.props=o,n.state=h,n.context=i,o=d):(typeof n.componentDidUpdate!="function"||s===e.memoizedProps&&m===e.memoizedState||(t.flags|=4),typeof n.getSnapshotBeforeUpdate!="function"||s===e.memoizedProps&&m===e.memoizedState||(t.flags|=1024),o=!1)}return n=o,Wi(e,t),o=(t.flags&128)!==0,n||o?(n=t.stateNode,a=o&&typeof a.getDerivedStateFromError!="function"?null:n.render(),t.flags|=1,e!==null&&o?(t.child=xr(t,e.child,null,r),t.child=xr(t,null,a,r)):bt(e,t,a,r),t.memoizedState=n.state,e=t.child):e=fo(e,t,r),e}function Vg(e,t,a,o){return br(),t.flags|=256,bt(e,t,a,o),t.child}var Sd={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Ld(e){return{baseLanes:e,cachePool:pv()}}function Cd(e,t,a){return e=e!==null?e.childLanes&~a:0,t&&(e|=ea),e}function sb(e,t,a){var o=t.pendingProps,r=!1,n=(t.flags&128)!==0,s;if((s=n)||(s=e!==null&&e.memoizedState===null?!1:(Xe.current&2)!==0),s&&(r=!0,t.flags&=-129),s=(t.flags&32)!==0,t.flags&=-33,e===null){if(ie){if(r?Io(t):wo(t),(e=Be)?(e=Zb(e,ga),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Fo!==null?{id:qa,overflow:Na}:null,retryLane:536870912,hydrationErrors:null},a=cv(e),a.return=t,t.child=a,xt=t,Be=null)):e=null,e===null)throw Go(t);return Ef(e)?t.lanes=32:t.lanes=536870912,null}var l=o.children;return o=o.fallback,r?(wo(t),r=t.mode,l=hu({mode:"hidden",children:l},r),o=hr(o,r,a,null),l.return=t,o.return=t,l.sibling=o,t.child=l,o=t.child,o.memoizedState=Ld(a),o.childLanes=Cd(e,s,a),t.memoizedState=Sd,Ms(null,o)):(Io(t),yf(t,l))}var i=e.memoizedState;if(i!==null&&(l=i.dehydrated,l!==null)){if(n)t.flags&256?(Io(t),t.flags&=-257,t=Id(e,t,a)):t.memoizedState!==null?(wo(t),t.child=e.child,t.flags|=128,t=null):(wo(t),l=o.fallback,r=t.mode,o=hu({mode:"visible",children:o.children},r),l=hr(l,r,a,null),l.flags|=2,o.return=t,l.return=t,o.sibling=l,t.child=o,xr(t,e.child,null,a),o=t.child,o.memoizedState=Ld(a),o.childLanes=Cd(e,s,a),t.memoizedState=Sd,t=Ms(null,o));else if(Io(t),Ef(l)){if(s=l.nextSibling&&l.nextSibling.dataset,s)var u=s.dgst;s=u,o=Error(I(419)),o.stack="",o.digest=s,el({value:o,source:null,stack:null}),t=Id(e,t,a)}else if(et||Bn(e,t,a,!1),s=(a&e.childLanes)!==0,et||s){if(s=Te,s!==null&&(o=_y(s,a),o!==0&&o!==i.retryLane))throw i.retryLane=o,Ar(e,o),Gt(s,e,o),hm;Rf(l)||bu(),t=Id(e,t,a)}else Rf(l)?(t.flags|=192,t.child=e.child,t=null):(e=i.treeContext,Be=va(l.nextSibling),xt=t,ie=!0,Mo=null,ga=!1,e!==null&&fv(t,e),t=yf(t,o.children),t.flags|=4096);return t}return r?(wo(t),l=o.fallback,r=t.mode,i=e.child,u=i.sibling,o=no(i,{mode:"hidden",children:o.children}),o.subtreeFlags=i.subtreeFlags&65011712,u!==null?l=no(u,l):(l=hr(l,r,a,null),l.flags|=2),l.return=t,o.return=t,o.sibling=l,t.child=o,Ms(null,o),o=t.child,l=e.child.memoizedState,l===null?l=Ld(a):(r=l.cachePool,r!==null?(i=$e._currentValue,r=r.parent!==i?{parent:i,pool:i}:r):r=pv(),l={baseLanes:l.baseLanes|a,cachePool:r}),o.memoizedState=l,o.childLanes=Cd(e,s,a),t.memoizedState=Sd,Ms(e.child,o)):(Io(t),a=e.child,e=a.sibling,a=no(a,{mode:"visible",children:o.children}),a.return=t,a.sibling=null,e!==null&&(s=t.deletions,s===null?(t.deletions=[e],t.flags|=16):s.push(e)),t.child=a,t.memoizedState=null,a)}function yf(e,t){return t=hu({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function hu(e,t){return e=$t(22,e,null,t),e.lanes=0,e}function Id(e,t,a){return xr(t,e.child,null,a),e=yf(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function jg(e,t,a){e.lanes|=t;var o=e.alternate;o!==null&&(o.lanes|=t),of(e.return,t,a)}function wd(e,t,a,o,r,n){var s=e.memoizedState;s===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:o,tail:a,tailMode:r,treeForkCount:n}:(s.isBackwards=t,s.rendering=null,s.renderingStartTime=0,s.last=o,s.tail=a,s.tailMode=r,s.treeForkCount=n)}function lb(e,t,a){var o=t.pendingProps,r=o.revealOrder,n=o.tail;o=o.children;var s=Xe.current,l=(s&2)!==0;if(l?(s=s&1|2,t.flags|=128):s&=1,Re(Xe,s),bt(e,t,o,a),o=ie?$s:0,!l&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&jg(e,a,t);else if(e.tag===19)jg(e,a,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(r){case"forwards":for(a=t.child,r=null;a!==null;)e=a.alternate,e!==null&&du(e)===null&&(r=a),a=a.sibling;a=r,a===null?(r=t.child,t.child=null):(r=a.sibling,a.sibling=null),wd(t,!1,r,a,n,o);break;case"backwards":case"unstable_legacy-backwards":for(a=null,r=t.child,t.child=null;r!==null;){if(e=r.alternate,e!==null&&du(e)===null){t.child=r;break}e=r.sibling,r.sibling=a,a=r,r=e}wd(t,!0,a,null,n,o);break;case"together":wd(t,!1,null,null,void 0,o);break;default:t.memoizedState=null}return t.child}function fo(e,t,a){if(e!==null&&(t.dependencies=e.dependencies),jo|=t.lanes,(a&t.childLanes)===0)if(e!==null){if(Bn(e,t,a,!1),(a&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(I(153));if(t.child!==null){for(e=t.child,a=no(e,e.pendingProps),t.child=a,a.return=t;e.sibling!==null;)e=e.sibling,a=a.sibling=no(e,e.pendingProps),a.return=t;a.sibling=null}return t.child}function gm(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&iu(e)))}function JC(e,t,a){switch(t.tag){case 3:tu(t,t.stateNode.containerInfo),Co(t,$e,e.memoizedState.cache),br();break;case 27:case 5:Vd(t);break;case 4:tu(t,t.stateNode.containerInfo);break;case 10:Co(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,cf(t),null;break;case 13:var o=t.memoizedState;if(o!==null)return o.dehydrated!==null?(Io(t),t.flags|=128,null):(a&t.child.childLanes)!==0?sb(e,t,a):(Io(t),e=fo(e,t,a),e!==null?e.sibling:null);Io(t);break;case 19:var r=(e.flags&128)!==0;if(o=(a&t.childLanes)!==0,o||(Bn(e,t,a,!1),o=(a&t.childLanes)!==0),r){if(o)return lb(e,t,a);t.flags|=128}if(r=t.memoizedState,r!==null&&(r.rendering=null,r.tail=null,r.lastEffect=null),Re(Xe,Xe.current),o)break;return null;case 22:return t.lanes=0,nb(e,t,a,t.pendingProps);case 24:Co(t,$e,e.memoizedState.cache)}return fo(e,t,a)}function ib(e,t,a){if(e!==null)if(e.memoizedProps!==t.pendingProps)et=!0;else{if(!gm(e,a)&&(t.flags&128)===0)return et=!1,JC(e,t,a);et=(e.flags&131072)!==0}else et=!1,ie&&(t.flags&1048576)!==0&&dv(t,$s,t.index);switch(t.lanes=0,t.tag){case 16:e:{var o=t.pendingProps;if(e=fr(t.elementType),t.type=e,typeof e=="function")Wf(e)?(o=Lr(e,o),t.tag=1,t=Gg(null,t,e,o,a)):(t.tag=0,t=gf(null,t,e,o,a));else{if(e!=null){var r=e.$$typeof;if(r===Mf){t.tag=11,t=Ng(null,t,e,o,a);break e}else if(r===Bf){t.tag=14,t=Ug(null,t,e,o,a);break e}}throw t=Fd(e)||e,Error(I(306,t,""))}}return t;case 0:return gf(e,t,t.type,t.pendingProps,a);case 1:return o=t.type,r=Lr(o,t.pendingProps),Gg(e,t,o,r,a);case 3:e:{if(tu(t,t.stateNode.containerInfo),e===null)throw Error(I(387));o=t.pendingProps;var n=t.memoizedState;r=n.element,sf(e,t),Fs(t,o,null,a);var s=t.memoizedState;if(o=s.cache,Co(t,$e,o),o!==n.cache&&rf(t,[$e],a,!0),Hs(),o=s.element,n.isDehydrated)if(n={element:o,isDehydrated:!1,cache:s.cache},t.updateQueue.baseState=n,t.memoizedState=n,t.flags&256){t=Vg(e,t,o,a);break e}else if(o!==r){r=ha(Error(I(424)),t),el(r),t=Vg(e,t,o,a);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(Be=va(e.firstChild),xt=t,ie=!0,Mo=null,ga=!0,a=yv(t,null,o,a),t.child=a;a;)a.flags=a.flags&-3|4096,a=a.sibling}else{if(br(),o===r){t=fo(e,t,a);break e}bt(e,t,o,a)}t=t.child}return t;case 26:return Wi(e,t),e===null?(a=my(t.type,null,t.pendingProps,null))?t.memoizedState=a:ie||(a=t.type,e=t.pendingProps,o=Lu(Po.current).createElement(a),o[kt]=t,o[Vt]=e,Lt(o,a,e),pt(o),t.stateNode=o):t.memoizedState=my(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return Vd(t),e===null&&ie&&(o=t.stateNode=Jb(t.type,t.pendingProps,Po.current),xt=t,ga=!0,r=Be,Qo(t.type)?(Of=r,Be=va(o.firstChild)):Be=r),bt(e,t,t.pendingProps.children,a),Wi(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&ie&&((r=o=Be)&&(o=wI(o,t.type,t.pendingProps,ga),o!==null?(t.stateNode=o,xt=t,Be=va(o.firstChild),ga=!1,r=!0):r=!1),r||Go(t)),Vd(t),r=t.type,n=t.pendingProps,s=e!==null?e.memoizedProps:null,o=n.children,Af(r,n)?o=null:s!==null&&Af(r,s)&&(t.flags|=32),t.memoizedState!==null&&(r=om(e,t,GC,null,null,a),sl._currentValue=r),Wi(e,t),bt(e,t,o,a),t.child;case 6:return e===null&&ie&&((e=a=Be)&&(a=AI(a,t.pendingProps,ga),a!==null?(t.stateNode=a,xt=t,Be=null,e=!0):e=!1),e||Go(t)),null;case 13:return sb(e,t,a);case 4:return tu(t,t.stateNode.containerInfo),o=t.pendingProps,e===null?t.child=xr(t,null,o,a):bt(e,t,o,a),t.child;case 11:return Ng(e,t,t.type,t.pendingProps,a);case 7:return bt(e,t,t.pendingProps,a),t.child;case 8:return bt(e,t,t.pendingProps.children,a),t.child;case 12:return bt(e,t,t.pendingProps.children,a),t.child;case 10:return o=t.pendingProps,Co(t,t.type,o.value),bt(e,t,o.children,a),t.child;case 9:return r=t.type._context,o=t.pendingProps.children,kr(t),r=St(r),o=o(r),t.flags|=1,bt(e,t,o,a),t.child;case 14:return Ug(e,t,t.type,t.pendingProps,a);case 15:return rb(e,t,t.type,t.pendingProps,a);case 19:return lb(e,t,a);case 31:return ZC(e,t,a);case 22:return nb(e,t,a,t.pendingProps);case 24:return kr(t),o=St($e),e===null?(r=Jf(),r===null&&(r=Te,n=Zf(),r.pooledCache=n,n.refCount++,n!==null&&(r.pooledCacheLanes|=a),r=n),t.memoizedState={parent:o,cache:r},em(t),Co(t,$e,r)):((e.lanes&a)!==0&&(sf(e,t),Fs(t,null,null,a),Hs()),r=e.memoizedState,n=t.memoizedState,r.parent!==o?(r={parent:o,cache:o},t.memoizedState=r,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=r),Co(t,$e,o)):(o=n.cache,Co(t,$e,o),o!==r.cache&&rf(t,[$e],a,!0))),bt(e,t,t.pendingProps.children,a),t.child;case 29:throw t.pendingProps}throw Error(I(156,t.tag))}function Ka(e){e.flags|=4}function Ad(e,t,a,o,r){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(r&335544128)===r)if(e.stateNode.complete)e.flags|=8192;else if(Db())e.flags|=8192;else throw yr=uu,$f}else e.flags&=-16777217}function Xg(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!tk(t))if(Db())e.flags|=8192;else throw yr=uu,$f}function Di(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?Py():536870912,e.lanes|=t,Tn|=t)}function As(e,t){if(!ie)switch(e.tailMode){case"hidden":t=e.tail;for(var a=null;t!==null;)t.alternate!==null&&(a=t),t=t.sibling;a===null?e.tail=null:a.sibling=null;break;case"collapsed":a=e.tail;for(var o=null;a!==null;)a.alternate!==null&&(o=a),a=a.sibling;o===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:o.sibling=null}}function Me(e){var t=e.alternate!==null&&e.alternate.child===e.child,a=0,o=0;if(t)for(var r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags&65011712,o|=r.flags&65011712,r.return=e,r=r.sibling;else for(r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags,o|=r.flags,r.return=e,r=r.sibling;return e.subtreeFlags|=o,e.childLanes=a,t}function $C(e,t,a){var o=t.pendingProps;switch(Kf(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return Me(t),null;case 1:return Me(t),null;case 3:return a=t.stateNode,o=null,e!==null&&(o=e.memoizedState.cache),t.memoizedState.cache!==o&&(t.flags|=2048),so($e),Sn(),a.pendingContext&&(a.context=a.pendingContext,a.pendingContext=null),(e===null||e.child===null)&&(Jr(t)?Ka(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,vd())),Me(t),null;case 26:var r=t.type,n=t.memoizedState;return e===null?(Ka(t),n!==null?(Me(t),Xg(t,n)):(Me(t),Ad(t,r,null,o,a))):n?n!==e.memoizedState?(Ka(t),Me(t),Xg(t,n)):(Me(t),t.flags&=-16777217):(e=e.memoizedProps,e!==o&&Ka(t),Me(t),Ad(t,r,e,o,a)),null;case 27:if(au(t),a=Po.current,r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&Ka(t);else{if(!o){if(t.stateNode===null)throw Error(I(166));return Me(t),null}e=za.current,Jr(t)?xg(t,e):(e=Jb(r,o,a),t.stateNode=e,Ka(t))}return Me(t),null;case 5:if(au(t),r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&Ka(t);else{if(!o){if(t.stateNode===null)throw Error(I(166));return Me(t),null}if(n=za.current,Jr(t))xg(t,n);else{var s=Lu(Po.current);switch(n){case 1:n=s.createElementNS("http://www.w3.org/2000/svg",r);break;case 2:n=s.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;default:switch(r){case"svg":n=s.createElementNS("http://www.w3.org/2000/svg",r);break;case"math":n=s.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;case"script":n=s.createElement("div"),n.innerHTML="<script><\/script>",n=n.removeChild(n.firstChild);break;case"select":n=typeof o.is=="string"?s.createElement("select",{is:o.is}):s.createElement("select"),o.multiple?n.multiple=!0:o.size&&(n.size=o.size);break;default:n=typeof o.is=="string"?s.createElement(r,{is:o.is}):s.createElement(r)}}n[kt]=t,n[Vt]=o;e:for(s=t.child;s!==null;){if(s.tag===5||s.tag===6)n.appendChild(s.stateNode);else if(s.tag!==4&&s.tag!==27&&s.child!==null){s.child.return=s,s=s.child;continue}if(s===t)break e;for(;s.sibling===null;){if(s.return===null||s.return===t)break e;s=s.return}s.sibling.return=s.return,s=s.sibling}t.stateNode=n;e:switch(Lt(n,r,o),r){case"button":case"input":case"select":case"textarea":o=!!o.autoFocus;break e;case"img":o=!0;break e;default:o=!1}o&&Ka(t)}}return Me(t),Ad(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,a),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==o&&Ka(t);else{if(typeof o!="string"&&t.stateNode===null)throw Error(I(166));if(e=Po.current,Jr(t)){if(e=t.stateNode,a=t.memoizedProps,o=null,r=xt,r!==null)switch(r.tag){case 27:case 5:o=r.memoizedProps}e[kt]=t,e=!!(e.nodeValue===a||o!==null&&o.suppressHydrationWarning===!0||Wb(e.nodeValue,a)),e||Go(t,!0)}else e=Lu(e).createTextNode(o),e[kt]=t,t.stateNode=e}return Me(t),null;case 31:if(a=t.memoizedState,e===null||e.memoizedState!==null){if(o=Jr(t),a!==null){if(e===null){if(!o)throw Error(I(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(I(557));e[kt]=t}else br(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Me(t),e=!1}else a=vd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=a),e=!0;if(!e)return t.flags&256?(Jt(t),t):(Jt(t),null);if((t.flags&128)!==0)throw Error(I(558))}return Me(t),null;case 13:if(o=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(r=Jr(t),o!==null&&o.dehydrated!==null){if(e===null){if(!r)throw Error(I(318));if(r=t.memoizedState,r=r!==null?r.dehydrated:null,!r)throw Error(I(317));r[kt]=t}else br(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Me(t),r=!1}else r=vd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=r),r=!0;if(!r)return t.flags&256?(Jt(t),t):(Jt(t),null)}return Jt(t),(t.flags&128)!==0?(t.lanes=a,t):(a=o!==null,e=e!==null&&e.memoizedState!==null,a&&(o=t.child,r=null,o.alternate!==null&&o.alternate.memoizedState!==null&&o.alternate.memoizedState.cachePool!==null&&(r=o.alternate.memoizedState.cachePool.pool),n=null,o.memoizedState!==null&&o.memoizedState.cachePool!==null&&(n=o.memoizedState.cachePool.pool),n!==r&&(o.flags|=2048)),a!==e&&a&&(t.child.flags|=8192),Di(t,t.updateQueue),Me(t),null);case 4:return Sn(),e===null&&Lm(t.stateNode.containerInfo),Me(t),null;case 10:return so(t.type),Me(t),null;case 19:if(ht(Xe),o=t.memoizedState,o===null)return Me(t),null;if(r=(t.flags&128)!==0,n=o.rendering,n===null)if(r)As(o,!1);else{if(Ve!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(n=du(e),n!==null){for(t.flags|=128,As(o,!1),e=n.updateQueue,t.updateQueue=e,Di(t,e),t.subtreeFlags=0,e=a,a=t.child;a!==null;)uv(a,e),a=a.sibling;return Re(Xe,Xe.current&1|2),ie&&eo(t,o.treeForkCount),t.child}e=e.sibling}o.tail!==null&&ta()>yu&&(t.flags|=128,r=!0,As(o,!1),t.lanes=4194304)}else{if(!r)if(e=du(n),e!==null){if(t.flags|=128,r=!0,e=e.updateQueue,t.updateQueue=e,Di(t,e),As(o,!0),o.tail===null&&o.tailMode==="hidden"&&!n.alternate&&!ie)return Me(t),null}else 2*ta()-o.renderingStartTime>yu&&a!==536870912&&(t.flags|=128,r=!0,As(o,!1),t.lanes=4194304);o.isBackwards?(n.sibling=t.child,t.child=n):(e=o.last,e!==null?e.sibling=n:t.child=n,o.last=n)}return o.tail!==null?(e=o.tail,o.rendering=e,o.tail=e.sibling,o.renderingStartTime=ta(),e.sibling=null,a=Xe.current,Re(Xe,r?a&1|2:a&1),ie&&eo(t,o.treeForkCount),e):(Me(t),null);case 22:case 23:return Jt(t),tm(),o=t.memoizedState!==null,e!==null?e.memoizedState!==null!==o&&(t.flags|=8192):o&&(t.flags|=8192),o?(a&536870912)!==0&&(t.flags&128)===0&&(Me(t),t.subtreeFlags&6&&(t.flags|=8192)):Me(t),a=t.updateQueue,a!==null&&Di(t,a.retryQueue),a=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),o=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(o=t.memoizedState.cachePool.pool),o!==a&&(t.flags|=2048),e!==null&&ht(gr),null;case 24:return a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),so($e),Me(t),null;case 25:return null;case 30:return null}throw Error(I(156,t.tag))}function eI(e,t){switch(Kf(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return so($e),Sn(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return au(t),null;case 31:if(t.memoizedState!==null){if(Jt(t),t.alternate===null)throw Error(I(340));br()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(Jt(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(I(340));br()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return ht(Xe),null;case 4:return Sn(),null;case 10:return so(t.type),null;case 22:case 23:return Jt(t),tm(),e!==null&&ht(gr),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return so($e),null;case 25:return null;default:return null}}function ub(e,t){switch(Kf(t),t.tag){case 3:so($e),Sn();break;case 26:case 27:case 5:au(t);break;case 4:Sn();break;case 31:t.memoizedState!==null&&Jt(t);break;case 13:Jt(t);break;case 19:ht(Xe);break;case 10:so(t.type);break;case 22:case 23:Jt(t),tm(),e!==null&&ht(gr);break;case 24:so($e)}}function yl(e,t){try{var a=t.updateQueue,o=a!==null?a.lastEffect:null;if(o!==null){var r=o.next;a=r;do{if((a.tag&e)===e){o=void 0;var n=a.create,s=a.inst;o=n(),s.destroy=o}a=a.next}while(a!==r)}}catch(l){ve(t,t.return,l)}}function Vo(e,t,a){try{var o=t.updateQueue,r=o!==null?o.lastEffect:null;if(r!==null){var n=r.next;o=n;do{if((o.tag&e)===e){var s=o.inst,l=s.destroy;if(l!==void 0){s.destroy=void 0,r=t;var i=a,u=l;try{u()}catch(d){ve(r,i,d)}}}o=o.next}while(o!==n)}}catch(d){ve(t,t.return,d)}}function cb(e){var t=e.updateQueue;if(t!==null){var a=e.stateNode;try{bv(t,a)}catch(o){ve(e,e.return,o)}}}function db(e,t,a){a.props=Lr(e.type,e.memoizedProps),a.state=e.memoizedState;try{a.componentWillUnmount()}catch(o){ve(e,t,o)}}function Vs(e,t){try{var a=e.ref;if(a!==null){switch(e.tag){case 26:case 27:case 5:var o=e.stateNode;break;case 30:o=e.stateNode;break;default:o=e.stateNode}typeof a=="function"?e.refCleanup=a(o):a.current=o}}catch(r){ve(e,t,r)}}function Ua(e,t){var a=e.ref,o=e.refCleanup;if(a!==null)if(typeof o=="function")try{o()}catch(r){ve(e,t,r)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof a=="function")try{a(null)}catch(r){ve(e,t,r)}else a.current=null}function fb(e){var t=e.type,a=e.memoizedProps,o=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":a.autoFocus&&o.focus();break e;case"img":a.src?o.src=a.src:a.srcSet&&(o.srcset=a.srcSet)}}catch(r){ve(e,e.return,r)}}function Td(e,t,a){try{var o=e.stateNode;kI(o,e.type,a,t),o[Vt]=t}catch(r){ve(e,e.return,r)}}function mb(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&Qo(e.type)||e.tag===4}function Rd(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||mb(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&Qo(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function vf(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?(a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a).insertBefore(e,t):(t=a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a,t.appendChild(e),a=a._reactRootContainer,a!=null||t.onclick!==null||(t.onclick=oo));else if(o!==4&&(o===27&&Qo(e.type)&&(a=e.stateNode,t=null),e=e.child,e!==null))for(vf(e,t,a),e=e.sibling;e!==null;)vf(e,t,a),e=e.sibling}function gu(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?a.insertBefore(e,t):a.appendChild(e);else if(o!==4&&(o===27&&Qo(e.type)&&(a=e.stateNode),e=e.child,e!==null))for(gu(e,t,a),e=e.sibling;e!==null;)gu(e,t,a),e=e.sibling}function pb(e){var t=e.stateNode,a=e.memoizedProps;try{for(var o=e.type,r=t.attributes;r.length;)t.removeAttributeNode(r[0]);Lt(t,o,a),t[kt]=e,t[Vt]=a}catch(n){ve(e,e.return,n)}}var to=!1,Je=!1,Ed=!1,Qg=typeof WeakSet=="function"?WeakSet:Set,mt=null;function tI(e,t){if(e=e.containerInfo,If=Au,e=tv(e),jf(e)){if("selectionStart"in e)var a={start:e.selectionStart,end:e.selectionEnd};else e:{a=(a=e.ownerDocument)&&a.defaultView||window;var o=a.getSelection&&a.getSelection();if(o&&o.rangeCount!==0){a=o.anchorNode;var r=o.anchorOffset,n=o.focusNode;o=o.focusOffset;try{a.nodeType,n.nodeType}catch{a=null;break e}var s=0,l=-1,i=-1,u=0,d=0,f=e,m=null;t:for(;;){for(var h;f!==a||r!==0&&f.nodeType!==3||(l=s+r),f!==n||o!==0&&f.nodeType!==3||(i=s+o),f.nodeType===3&&(s+=f.nodeValue.length),(h=f.firstChild)!==null;)m=f,f=h;for(;;){if(f===e)break t;if(m===a&&++u===r&&(l=s),m===n&&++d===o&&(i=s),(h=f.nextSibling)!==null)break;f=m,m=f.parentNode}f=h}a=l===-1||i===-1?null:{start:l,end:i}}else a=null}a=a||{start:0,end:0}}else a=null;for(wf={focusedElem:e,selectionRange:a},Au=!1,mt=t;mt!==null;)if(t=mt,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,mt=e;else for(;mt!==null;){switch(t=mt,n=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(a=0;a<e.length;a++)r=e[a],r.ref.impl=r.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&n!==null){e=void 0,a=t,r=n.memoizedProps,n=n.memoizedState,o=a.stateNode;try{var b=Lr(a.type,r);e=o.getSnapshotBeforeUpdate(b,n),o.__reactInternalSnapshotBeforeUpdate=e}catch(y){ve(a,a.return,y)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,a=e.nodeType,a===9)Tf(e);else if(a===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":Tf(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(I(163))}if(e=t.sibling,e!==null){e.return=t.return,mt=e;break}mt=t.return}}function hb(e,t,a){var o=a.flags;switch(a.tag){case 0:case 11:case 15:Ja(e,a),o&4&&yl(5,a);break;case 1:if(Ja(e,a),o&4)if(e=a.stateNode,t===null)try{e.componentDidMount()}catch(s){ve(a,a.return,s)}else{var r=Lr(a.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(r,t,e.__reactInternalSnapshotBeforeUpdate)}catch(s){ve(a,a.return,s)}}o&64&&cb(a),o&512&&Vs(a,a.return);break;case 3:if(Ja(e,a),o&64&&(e=a.updateQueue,e!==null)){if(t=null,a.child!==null)switch(a.child.tag){case 27:case 5:t=a.child.stateNode;break;case 1:t=a.child.stateNode}try{bv(e,t)}catch(s){ve(a,a.return,s)}}break;case 27:t===null&&o&4&&pb(a);case 26:case 5:Ja(e,a),t===null&&o&4&&fb(a),o&512&&Vs(a,a.return);break;case 12:Ja(e,a);break;case 31:Ja(e,a),o&4&&vb(e,a);break;case 13:Ja(e,a),o&4&&bb(e,a),o&64&&(e=a.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(a=cI.bind(null,a),TI(e,a))));break;case 22:if(o=a.memoizedState!==null||to,!o){t=t!==null&&t.memoizedState!==null||Je,r=to;var n=Je;to=o,(Je=t)&&!n?$a(e,a,(a.subtreeFlags&8772)!==0):Ja(e,a),to=r,Je=n}break;case 30:break;default:Ja(e,a)}}function gb(e){var t=e.alternate;t!==null&&(e.alternate=null,gb(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&Uf(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var Ue=null,Ht=!1;function Za(e,t,a){for(a=a.child;a!==null;)yb(e,t,a),a=a.sibling}function yb(e,t,a){if(aa&&typeof aa.onCommitFiberUnmount=="function")try{aa.onCommitFiberUnmount(cl,a)}catch{}switch(a.tag){case 26:Je||Ua(a,t),Za(e,t,a),a.memoizedState?a.memoizedState.count--:a.stateNode&&(a=a.stateNode,a.parentNode.removeChild(a));break;case 27:Je||Ua(a,t);var o=Ue,r=Ht;Qo(a.type)&&(Ue=a.stateNode,Ht=!1),Za(e,t,a),Ws(a.stateNode),Ue=o,Ht=r;break;case 5:Je||Ua(a,t);case 6:if(o=Ue,r=Ht,Ue=null,Za(e,t,a),Ue=o,Ht=r,Ue!==null)if(Ht)try{(Ue.nodeType===9?Ue.body:Ue.nodeName==="HTML"?Ue.ownerDocument.body:Ue).removeChild(a.stateNode)}catch(n){ve(a,t,n)}else try{Ue.removeChild(a.stateNode)}catch(n){ve(a,t,n)}break;case 18:Ue!==null&&(Ht?(e=Ue,iy(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,a.stateNode),Dn(e)):iy(Ue,a.stateNode));break;case 4:o=Ue,r=Ht,Ue=a.stateNode.containerInfo,Ht=!0,Za(e,t,a),Ue=o,Ht=r;break;case 0:case 11:case 14:case 15:Vo(2,a,t),Je||Vo(4,a,t),Za(e,t,a);break;case 1:Je||(Ua(a,t),o=a.stateNode,typeof o.componentWillUnmount=="function"&&db(a,t,o)),Za(e,t,a);break;case 21:Za(e,t,a);break;case 22:Je=(o=Je)||a.memoizedState!==null,Za(e,t,a),Je=o;break;default:Za(e,t,a)}}function vb(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{Dn(e)}catch(a){ve(t,t.return,a)}}}function bb(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{Dn(e)}catch(a){ve(t,t.return,a)}}function aI(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Qg),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Qg),t;default:throw Error(I(435,e.tag))}}function Pi(e,t){var a=aI(e);t.forEach(function(o){if(!a.has(o)){a.add(o);var r=dI.bind(null,e,o);o.then(r,r)}})}function Ut(e,t){var a=t.deletions;if(a!==null)for(var o=0;o<a.length;o++){var r=a[o],n=e,s=t,l=s;e:for(;l!==null;){switch(l.tag){case 27:if(Qo(l.type)){Ue=l.stateNode,Ht=!1;break e}break;case 5:Ue=l.stateNode,Ht=!1;break e;case 3:case 4:Ue=l.stateNode.containerInfo,Ht=!0;break e}l=l.return}if(Ue===null)throw Error(I(160));yb(n,s,r),Ue=null,Ht=!1,n=r.alternate,n!==null&&(n.return=null),r.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)kb(t,e),t=t.sibling}var wa=null;function kb(e,t){var a=e.alternate,o=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:Ut(t,e),zt(e),o&4&&(Vo(3,e,e.return),yl(3,e),Vo(5,e,e.return));break;case 1:Ut(t,e),zt(e),o&512&&(Je||a===null||Ua(a,a.return)),o&64&&to&&(e=e.updateQueue,e!==null&&(o=e.callbacks,o!==null&&(a=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=a===null?o:a.concat(o))));break;case 26:var r=wa;if(Ut(t,e),zt(e),o&512&&(Je||a===null||Ua(a,a.return)),o&4){var n=a!==null?a.memoizedState:null;if(o=e.memoizedState,a===null)if(o===null)if(e.stateNode===null){e:{o=e.type,a=e.memoizedProps,r=r.ownerDocument||r;t:switch(o){case"title":n=r.getElementsByTagName("title")[0],(!n||n[ml]||n[kt]||n.namespaceURI==="http://www.w3.org/2000/svg"||n.hasAttribute("itemprop"))&&(n=r.createElement(o),r.head.insertBefore(n,r.querySelector("head > title"))),Lt(n,o,a),n[kt]=e,pt(n),o=n;break e;case"link":var s=hy("link","href",r).get(o+(a.href||""));if(s){for(var l=0;l<s.length;l++)if(n=s[l],n.getAttribute("href")===(a.href==null||a.href===""?null:a.href)&&n.getAttribute("rel")===(a.rel==null?null:a.rel)&&n.getAttribute("title")===(a.title==null?null:a.title)&&n.getAttribute("crossorigin")===(a.crossOrigin==null?null:a.crossOrigin)){s.splice(l,1);break t}}n=r.createElement(o),Lt(n,o,a),r.head.appendChild(n);break;case"meta":if(s=hy("meta","content",r).get(o+(a.content||""))){for(l=0;l<s.length;l++)if(n=s[l],n.getAttribute("content")===(a.content==null?null:""+a.content)&&n.getAttribute("name")===(a.name==null?null:a.name)&&n.getAttribute("property")===(a.property==null?null:a.property)&&n.getAttribute("http-equiv")===(a.httpEquiv==null?null:a.httpEquiv)&&n.getAttribute("charset")===(a.charSet==null?null:a.charSet)){s.splice(l,1);break t}}n=r.createElement(o),Lt(n,o,a),r.head.appendChild(n);break;default:throw Error(I(468,o))}n[kt]=e,pt(n),o=n}e.stateNode=o}else gy(r,e.type,e.stateNode);else e.stateNode=py(r,o,e.memoizedProps);else n!==o?(n===null?a.stateNode!==null&&(a=a.stateNode,a.parentNode.removeChild(a)):n.count--,o===null?gy(r,e.type,e.stateNode):py(r,o,e.memoizedProps)):o===null&&e.stateNode!==null&&Td(e,e.memoizedProps,a.memoizedProps)}break;case 27:Ut(t,e),zt(e),o&512&&(Je||a===null||Ua(a,a.return)),a!==null&&o&4&&Td(e,e.memoizedProps,a.memoizedProps);break;case 5:if(Ut(t,e),zt(e),o&512&&(Je||a===null||Ua(a,a.return)),e.flags&32){r=e.stateNode;try{Cn(r,"")}catch(b){ve(e,e.return,b)}}o&4&&e.stateNode!=null&&(r=e.memoizedProps,Td(e,r,a!==null?a.memoizedProps:r)),o&1024&&(Ed=!0);break;case 6:if(Ut(t,e),zt(e),o&4){if(e.stateNode===null)throw Error(I(162));o=e.memoizedProps,a=e.stateNode;try{a.nodeValue=o}catch(b){ve(e,e.return,b)}}break;case 3:if(Zi=null,r=wa,wa=Cu(t.containerInfo),Ut(t,e),wa=r,zt(e),o&4&&a!==null&&a.memoizedState.isDehydrated)try{Dn(t.containerInfo)}catch(b){ve(e,e.return,b)}Ed&&(Ed=!1,xb(e));break;case 4:o=wa,wa=Cu(e.stateNode.containerInfo),Ut(t,e),zt(e),wa=o;break;case 12:Ut(t,e),zt(e);break;case 31:Ut(t,e),zt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Pi(e,o)));break;case 13:Ut(t,e),zt(e),e.child.flags&8192&&e.memoizedState!==null!=(a!==null&&a.memoizedState!==null)&&(zu=ta()),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Pi(e,o)));break;case 22:r=e.memoizedState!==null;var i=a!==null&&a.memoizedState!==null,u=to,d=Je;if(to=u||r,Je=d||i,Ut(t,e),Je=d,to=u,zt(e),o&8192)e:for(t=e.stateNode,t._visibility=r?t._visibility&-2:t._visibility|1,r&&(a===null||i||to||Je||mr(e)),a=null,t=e;;){if(t.tag===5||t.tag===26){if(a===null){i=a=t;try{if(n=i.stateNode,r)s=n.style,typeof s.setProperty=="function"?s.setProperty("display","none","important"):s.display="none";else{l=i.stateNode;var f=i.memoizedProps.style,m=f!=null&&f.hasOwnProperty("display")?f.display:null;l.style.display=m==null||typeof m=="boolean"?"":(""+m).trim()}}catch(b){ve(i,i.return,b)}}}else if(t.tag===6){if(a===null){i=t;try{i.stateNode.nodeValue=r?"":i.memoizedProps}catch(b){ve(i,i.return,b)}}}else if(t.tag===18){if(a===null){i=t;try{var h=i.stateNode;r?uy(h,!0):uy(i.stateNode,!1)}catch(b){ve(i,i.return,b)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;a===t&&(a=null),t=t.return}a===t&&(a=null),t.sibling.return=t.return,t=t.sibling}o&4&&(o=e.updateQueue,o!==null&&(a=o.retryQueue,a!==null&&(o.retryQueue=null,Pi(e,a))));break;case 19:Ut(t,e),zt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Pi(e,o)));break;case 30:break;case 21:break;default:Ut(t,e),zt(e)}}function zt(e){var t=e.flags;if(t&2){try{for(var a,o=e.return;o!==null;){if(mb(o)){a=o;break}o=o.return}if(a==null)throw Error(I(160));switch(a.tag){case 27:var r=a.stateNode,n=Rd(e);gu(e,n,r);break;case 5:var s=a.stateNode;a.flags&32&&(Cn(s,""),a.flags&=-33);var l=Rd(e);gu(e,l,s);break;case 3:case 4:var i=a.stateNode.containerInfo,u=Rd(e);vf(e,u,i);break;default:throw Error(I(161))}}catch(d){ve(e,e.return,d)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function xb(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;xb(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function Ja(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)hb(e,t.alternate,t),t=t.sibling}function mr(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:Vo(4,t,t.return),mr(t);break;case 1:Ua(t,t.return);var a=t.stateNode;typeof a.componentWillUnmount=="function"&&db(t,t.return,a),mr(t);break;case 27:Ws(t.stateNode);case 26:case 5:Ua(t,t.return),mr(t);break;case 22:t.memoizedState===null&&mr(t);break;case 30:mr(t);break;default:mr(t)}e=e.sibling}}function $a(e,t,a){for(a=a&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var o=t.alternate,r=e,n=t,s=n.flags;switch(n.tag){case 0:case 11:case 15:$a(r,n,a),yl(4,n);break;case 1:if($a(r,n,a),o=n,r=o.stateNode,typeof r.componentDidMount=="function")try{r.componentDidMount()}catch(u){ve(o,o.return,u)}if(o=n,r=o.updateQueue,r!==null){var l=o.stateNode;try{var i=r.shared.hiddenCallbacks;if(i!==null)for(r.shared.hiddenCallbacks=null,r=0;r<i.length;r++)vv(i[r],l)}catch(u){ve(o,o.return,u)}}a&&s&64&&cb(n),Vs(n,n.return);break;case 27:pb(n);case 26:case 5:$a(r,n,a),a&&o===null&&s&4&&fb(n),Vs(n,n.return);break;case 12:$a(r,n,a);break;case 31:$a(r,n,a),a&&s&4&&vb(r,n);break;case 13:$a(r,n,a),a&&s&4&&bb(r,n);break;case 22:n.memoizedState===null&&$a(r,n,a),Vs(n,n.return);break;case 30:break;default:$a(r,n,a)}t=t.sibling}}function ym(e,t){var a=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==a&&(e!=null&&e.refCount++,a!=null&&hl(a))}function vm(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&hl(e))}function Ia(e,t,a,o){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Sb(e,t,a,o),t=t.sibling}function Sb(e,t,a,o){var r=t.flags;switch(t.tag){case 0:case 11:case 15:Ia(e,t,a,o),r&2048&&yl(9,t);break;case 1:Ia(e,t,a,o);break;case 3:Ia(e,t,a,o),r&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&hl(e)));break;case 12:if(r&2048){Ia(e,t,a,o),e=t.stateNode;try{var n=t.memoizedProps,s=n.id,l=n.onPostCommit;typeof l=="function"&&l(s,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(i){ve(t,t.return,i)}}else Ia(e,t,a,o);break;case 31:Ia(e,t,a,o);break;case 13:Ia(e,t,a,o);break;case 23:break;case 22:n=t.stateNode,s=t.alternate,t.memoizedState!==null?n._visibility&2?Ia(e,t,a,o):js(e,t):n._visibility&2?Ia(e,t,a,o):(n._visibility|=2,en(e,t,a,o,(t.subtreeFlags&10256)!==0||!1)),r&2048&&ym(s,t);break;case 24:Ia(e,t,a,o),r&2048&&vm(t.alternate,t);break;default:Ia(e,t,a,o)}}function en(e,t,a,o,r){for(r=r&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var n=e,s=t,l=a,i=o,u=s.flags;switch(s.tag){case 0:case 11:case 15:en(n,s,l,i,r),yl(8,s);break;case 23:break;case 22:var d=s.stateNode;s.memoizedState!==null?d._visibility&2?en(n,s,l,i,r):js(n,s):(d._visibility|=2,en(n,s,l,i,r)),r&&u&2048&&ym(s.alternate,s);break;case 24:en(n,s,l,i,r),r&&u&2048&&vm(s.alternate,s);break;default:en(n,s,l,i,r)}t=t.sibling}}function js(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var a=e,o=t,r=o.flags;switch(o.tag){case 22:js(a,o),r&2048&&ym(o.alternate,o);break;case 24:js(a,o),r&2048&&vm(o.alternate,o);break;default:js(a,o)}t=t.sibling}}var Bs=8192;function $r(e,t,a){if(e.subtreeFlags&Bs)for(e=e.child;e!==null;)Lb(e,t,a),e=e.sibling}function Lb(e,t,a){switch(e.tag){case 26:$r(e,t,a),e.flags&Bs&&e.memoizedState!==null&&zI(a,wa,e.memoizedState,e.memoizedProps);break;case 5:$r(e,t,a);break;case 3:case 4:var o=wa;wa=Cu(e.stateNode.containerInfo),$r(e,t,a),wa=o;break;case 22:e.memoizedState===null&&(o=e.alternate,o!==null&&o.memoizedState!==null?(o=Bs,Bs=16777216,$r(e,t,a),Bs=o):$r(e,t,a));break;default:$r(e,t,a)}}function Cb(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function Ts(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];mt=o,wb(o,e)}Cb(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)Ib(e),e=e.sibling}function Ib(e){switch(e.tag){case 0:case 11:case 15:Ts(e),e.flags&2048&&Vo(9,e,e.return);break;case 3:Ts(e);break;case 12:Ts(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,Yi(e)):Ts(e);break;default:Ts(e)}}function Yi(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];mt=o,wb(o,e)}Cb(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:Vo(8,t,t.return),Yi(t);break;case 22:a=t.stateNode,a._visibility&2&&(a._visibility&=-3,Yi(t));break;default:Yi(t)}e=e.sibling}}function wb(e,t){for(;mt!==null;){var a=mt;switch(a.tag){case 0:case 11:case 15:Vo(8,a,t);break;case 23:case 22:if(a.memoizedState!==null&&a.memoizedState.cachePool!==null){var o=a.memoizedState.cachePool.pool;o!=null&&o.refCount++}break;case 24:hl(a.memoizedState.cache)}if(o=a.child,o!==null)o.return=a,mt=o;else e:for(a=e;mt!==null;){o=mt;var r=o.sibling,n=o.return;if(gb(o),o===a){mt=null;break e}if(r!==null){r.return=n,mt=r;break e}mt=n}}}var oI={getCacheForType:function(e){var t=St($e),a=t.data.get(e);return a===void 0&&(a=e(),t.data.set(e,a)),a},cacheSignal:function(){return St($e).controller.signal}},rI=typeof WeakMap=="function"?WeakMap:Map,me=0,Te=null,re=null,le=0,ye=0,Zt=null,Eo=!1,qn=!1,bm=!1,mo=0,Ve=0,jo=0,vr=0,km=0,ea=0,Tn=0,Xs=null,Ft=null,bf=!1,zu=0,Ab=0,yu=1/0,vu=null,qo=null,nt=0,No=null,Rn=null,lo=0,kf=0,xf=null,Tb=null,Qs=0,Sf=null;function ra(){return(me&2)!==0&&le!==0?le&-le:V.T!==null?Sm():qy()}function Rb(){if(ea===0)if((le&536870912)===0||ie){var e=Li;Li<<=1,(Li&3932160)===0&&(Li=262144),ea=e}else ea=536870912;return e=sa.current,e!==null&&(e.flags|=32),ea}function Gt(e,t,a){(e===Te&&(ye===2||ye===9)||e.cancelPendingCommit!==null)&&(En(e,0),Oo(e,le,ea,!1)),fl(e,a),((me&2)===0||e!==Te)&&(e===Te&&((me&2)===0&&(vr|=a),Ve===4&&Oo(e,le,ea,!1)),Fa(e))}function Eb(e,t,a){if((me&6)!==0)throw Error(I(327));var o=!a&&(t&127)===0&&(t&e.expiredLanes)===0||dl(e,t),r=o?lI(e,t):Od(e,t,!0),n=o;do{if(r===0){qn&&!o&&Oo(e,t,0,!1);break}else{if(a=e.current.alternate,n&&!nI(a)){r=Od(e,t,!1),n=!1;continue}if(r===2){if(n=t,e.errorRecoveryDisabledLanes&n)var s=0;else s=e.pendingLanes&-536870913,s=s!==0?s:s&536870912?536870912:0;if(s!==0){t=s;e:{var l=e;r=Xs;var i=l.current.memoizedState.isDehydrated;if(i&&(En(l,s).flags|=256),s=Od(l,s,!1),s!==2){if(bm&&!i){l.errorRecoveryDisabledLanes|=n,vr|=n,r=4;break e}n=Ft,Ft=r,n!==null&&(Ft===null?Ft=n:Ft.push.apply(Ft,n))}r=s}if(n=!1,r!==2)continue}}if(r===1){En(e,0),Oo(e,t,0,!0);break}e:{switch(o=e,n=r,n){case 0:case 1:throw Error(I(345));case 4:if((t&4194048)!==t)break;case 6:Oo(o,t,ea,!Eo);break e;case 2:Ft=null;break;case 3:case 5:break;default:throw Error(I(329))}if((t&62914560)===t&&(r=zu+300-ta(),10<r)){if(Oo(o,t,ea,!Eo),Ru(o,0,!0)!==0)break e;lo=t,o.timeoutHandle=Kb(Wg.bind(null,o,a,Ft,vu,bf,t,ea,vr,Tn,Eo,n,"Throttled",-0,0),r);break e}Wg(o,a,Ft,vu,bf,t,ea,vr,Tn,Eo,n,null,-0,0)}}break}while(!0);Fa(e)}function Wg(e,t,a,o,r,n,s,l,i,u,d,f,m,h){if(e.timeoutHandle=-1,f=t.subtreeFlags,f&8192||(f&16785408)===16785408){f={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:oo},Lb(t,n,f);var b=(n&62914560)===n?zu-ta():(n&4194048)===n?Ab-ta():0;if(b=HI(f,b),b!==null){lo=n,e.cancelPendingCommit=b(Kg.bind(null,e,t,n,a,o,r,s,l,i,d,f,null,m,h)),Oo(e,n,s,!u);return}}Kg(e,t,n,a,o,r,s,l,i)}function nI(e){for(var t=e;;){var a=t.tag;if((a===0||a===11||a===15)&&t.flags&16384&&(a=t.updateQueue,a!==null&&(a=a.stores,a!==null)))for(var o=0;o<a.length;o++){var r=a[o],n=r.getSnapshot;r=r.value;try{if(!na(n(),r))return!1}catch{return!1}}if(a=t.child,t.subtreeFlags&16384&&a!==null)a.return=t,t=a;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function Oo(e,t,a,o){t&=~km,t&=~vr,e.suspendedLanes|=t,e.pingedLanes&=~t,o&&(e.warmLanes|=t),o=e.expirationTimes;for(var r=t;0<r;){var n=31-oa(r),s=1<<n;o[n]=-1,r&=~s}a!==0&&My(e,a,t)}function Hu(){return(me&6)===0?(vl(0,!1),!1):!0}function xm(){if(re!==null){if(ye===0)var e=re.return;else e=re,ro=Tr=null,sm(e),bn=null,tl=0,e=re;for(;e!==null;)ub(e.alternate,e),e=e.return;re=null}}function En(e,t){var a=e.timeoutHandle;a!==-1&&(e.timeoutHandle=-1,LI(a)),a=e.cancelPendingCommit,a!==null&&(e.cancelPendingCommit=null,a()),lo=0,xm(),Te=e,re=a=no(e.current,null),le=t,ye=0,Zt=null,Eo=!1,qn=dl(e,t),bm=!1,Tn=ea=km=vr=jo=Ve=0,Ft=Xs=null,bf=!1,(t&8)!==0&&(t|=t&32);var o=e.entangledLanes;if(o!==0)for(e=e.entanglements,o&=t;0<o;){var r=31-oa(o),n=1<<r;t|=e[r],o&=~n}return mo=t,Pu(),a}function Ob(e,t){Y=null,V.H=ol,t===_n||t===Bu?(t=wg(),ye=3):t===$f?(t=wg(),ye=4):ye=t===hm?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,Zt=t,re===null&&(Ve=1,pu(e,ha(t,e.current)))}function Db(){var e=sa.current;return e===null?!0:(le&4194048)===le?ya===null:(le&62914560)===le||(le&536870912)!==0?e===ya:!1}function Pb(){var e=V.H;return V.H=ol,e===null?ol:e}function Mb(){var e=V.A;return V.A=oI,e}function bu(){Ve=4,Eo||(le&4194048)!==le&&sa.current!==null||(qn=!0),(jo&134217727)===0&&(vr&134217727)===0||Te===null||Oo(Te,le,ea,!1)}function Od(e,t,a){var o=me;me|=2;var r=Pb(),n=Mb();(Te!==e||le!==t)&&(vu=null,En(e,t)),t=!1;var s=Ve;e:do try{if(ye!==0&&re!==null){var l=re,i=Zt;switch(ye){case 8:xm(),s=6;break e;case 3:case 2:case 9:case 6:sa.current===null&&(t=!0);var u=ye;if(ye=0,Zt=null,pn(e,l,i,u),a&&qn){s=0;break e}break;default:u=ye,ye=0,Zt=null,pn(e,l,i,u)}}sI(),s=Ve;break}catch(d){Ob(e,d)}while(!0);return t&&e.shellSuspendCounter++,ro=Tr=null,me=o,V.H=r,V.A=n,re===null&&(Te=null,le=0,Pu()),s}function sI(){for(;re!==null;)Bb(re)}function lI(e,t){var a=me;me|=2;var o=Pb(),r=Mb();Te!==e||le!==t?(vu=null,yu=ta()+500,En(e,t)):qn=dl(e,t);e:do try{if(ye!==0&&re!==null){t=re;var n=Zt;t:switch(ye){case 1:ye=0,Zt=null,pn(e,t,n,1);break;case 2:case 9:if(Ig(n)){ye=0,Zt=null,Yg(t);break}t=function(){ye!==2&&ye!==9||Te!==e||(ye=7),Fa(e)},n.then(t,t);break e;case 3:ye=7;break e;case 4:ye=5;break e;case 7:Ig(n)?(ye=0,Zt=null,Yg(t)):(ye=0,Zt=null,pn(e,t,n,7));break;case 5:var s=null;switch(re.tag){case 26:s=re.memoizedState;case 5:case 27:var l=re;if(s?tk(s):l.stateNode.complete){ye=0,Zt=null;var i=l.sibling;if(i!==null)re=i;else{var u=l.return;u!==null?(re=u,Fu(u)):re=null}break t}}ye=0,Zt=null,pn(e,t,n,5);break;case 6:ye=0,Zt=null,pn(e,t,n,6);break;case 8:xm(),Ve=6;break e;default:throw Error(I(462))}}iI();break}catch(d){Ob(e,d)}while(!0);return ro=Tr=null,V.H=o,V.A=r,me=a,re!==null?0:(Te=null,le=0,Pu(),Ve)}function iI(){for(;re!==null&&!O0();)Bb(re)}function Bb(e){var t=ib(e.alternate,e,mo);e.memoizedProps=e.pendingProps,t===null?Fu(e):re=t}function Yg(e){var t=e,a=t.alternate;switch(t.tag){case 15:case 0:t=Fg(a,t,t.pendingProps,t.type,void 0,le);break;case 11:t=Fg(a,t,t.pendingProps,t.type.render,t.ref,le);break;case 5:sm(t);default:ub(a,t),t=re=uv(t,mo),t=ib(a,t,mo)}e.memoizedProps=e.pendingProps,t===null?Fu(e):re=t}function pn(e,t,a,o){ro=Tr=null,sm(t),bn=null,tl=0;var r=t.return;try{if(KC(e,r,t,a,le)){Ve=1,pu(e,ha(a,e.current)),re=null;return}}catch(n){if(r!==null)throw re=r,n;Ve=1,pu(e,ha(a,e.current)),re=null;return}t.flags&32768?(ie||o===1?e=!0:qn||(le&536870912)!==0?e=!1:(Eo=e=!0,(o===2||o===9||o===3||o===6)&&(o=sa.current,o!==null&&o.tag===13&&(o.flags|=16384))),_b(t,e)):Fu(t)}function Fu(e){var t=e;do{if((t.flags&32768)!==0){_b(t,Eo);return}e=t.return;var a=$C(t.alternate,t,mo);if(a!==null){re=a;return}if(t=t.sibling,t!==null){re=t;return}re=t=e}while(t!==null);Ve===0&&(Ve=5)}function _b(e,t){do{var a=eI(e.alternate,e);if(a!==null){a.flags&=32767,re=a;return}if(a=e.return,a!==null&&(a.flags|=32768,a.subtreeFlags=0,a.deletions=null),!t&&(e=e.sibling,e!==null)){re=e;return}re=e=a}while(e!==null);Ve=6,re=null}function Kg(e,t,a,o,r,n,s,l,i){e.cancelPendingCommit=null;do Gu();while(nt!==0);if((me&6)!==0)throw Error(I(327));if(t!==null){if(t===e.current)throw Error(I(177));if(n=t.lanes|t.childLanes,n|=Xf,H0(e,a,n,s,l,i),e===Te&&(re=Te=null,le=0),Rn=t,No=e,lo=a,kf=n,xf=r,Tb=o,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,fI(ou,function(){return Hb(),null})):(e.callbackNode=null,e.callbackPriority=0),o=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||o){o=V.T,V.T=null,r=pe.p,pe.p=2,s=me,me|=4;try{tI(e,t,a)}finally{me=s,pe.p=r,V.T=o}}nt=1,qb(),Nb(),Ub()}}function qb(){if(nt===1){nt=0;var e=No,t=Rn,a=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||a){a=V.T,V.T=null;var o=pe.p;pe.p=2;var r=me;me|=4;try{kb(t,e);var n=wf,s=tv(e.containerInfo),l=n.focusedElem,i=n.selectionRange;if(s!==l&&l&&l.ownerDocument&&ev(l.ownerDocument.documentElement,l)){if(i!==null&&jf(l)){var u=i.start,d=i.end;if(d===void 0&&(d=u),"selectionStart"in l)l.selectionStart=u,l.selectionEnd=Math.min(d,l.value.length);else{var f=l.ownerDocument||document,m=f&&f.defaultView||window;if(m.getSelection){var h=m.getSelection(),b=l.textContent.length,y=Math.min(i.start,b),x=i.end===void 0?y:Math.min(i.end,b);!h.extend&&y>x&&(s=x,x=y,y=s);var c=vg(l,y),p=vg(l,x);if(c&&p&&(h.rangeCount!==1||h.anchorNode!==c.node||h.anchorOffset!==c.offset||h.focusNode!==p.node||h.focusOffset!==p.offset)){var g=f.createRange();g.setStart(c.node,c.offset),h.removeAllRanges(),y>x?(h.addRange(g),h.extend(p.node,p.offset)):(g.setEnd(p.node,p.offset),h.addRange(g))}}}}for(f=[],h=l;h=h.parentNode;)h.nodeType===1&&f.push({element:h,left:h.scrollLeft,top:h.scrollTop});for(typeof l.focus=="function"&&l.focus(),l=0;l<f.length;l++){var k=f[l];k.element.scrollLeft=k.left,k.element.scrollTop=k.top}}Au=!!If,wf=If=null}finally{me=r,pe.p=o,V.T=a}}e.current=t,nt=2}}function Nb(){if(nt===2){nt=0;var e=No,t=Rn,a=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||a){a=V.T,V.T=null;var o=pe.p;pe.p=2;var r=me;me|=4;try{hb(e,t.alternate,t)}finally{me=r,pe.p=o,V.T=a}}nt=3}}function Ub(){if(nt===4||nt===3){nt=0,D0();var e=No,t=Rn,a=lo,o=Tb;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?nt=5:(nt=0,Rn=No=null,zb(e,e.pendingLanes));var r=e.pendingLanes;if(r===0&&(qo=null),Nf(a),t=t.stateNode,aa&&typeof aa.onCommitFiberRoot=="function")try{aa.onCommitFiberRoot(cl,t,void 0,(t.current.flags&128)===128)}catch{}if(o!==null){t=V.T,r=pe.p,pe.p=2,V.T=null;try{for(var n=e.onRecoverableError,s=0;s<o.length;s++){var l=o[s];n(l.value,{componentStack:l.stack})}}finally{V.T=t,pe.p=r}}(lo&3)!==0&&Gu(),Fa(e),r=e.pendingLanes,(a&261930)!==0&&(r&42)!==0?e===Sf?Qs++:(Qs=0,Sf=e):Qs=0,vl(0,!1)}}function zb(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,hl(t)))}function Gu(){return qb(),Nb(),Ub(),Hb()}function Hb(){if(nt!==5)return!1;var e=No,t=kf;kf=0;var a=Nf(lo),o=V.T,r=pe.p;try{pe.p=32>a?32:a,V.T=null,a=xf,xf=null;var n=No,s=lo;if(nt=0,Rn=No=null,lo=0,(me&6)!==0)throw Error(I(331));var l=me;if(me|=4,Ib(n.current),Sb(n,n.current,s,a),me=l,vl(0,!1),aa&&typeof aa.onPostCommitFiberRoot=="function")try{aa.onPostCommitFiberRoot(cl,n)}catch{}return!0}finally{pe.p=r,V.T=o,zb(e,t)}}function Zg(e,t,a){t=ha(a,t),t=hf(e.stateNode,t,2),e=_o(e,t,2),e!==null&&(fl(e,2),Fa(e))}function ve(e,t,a){if(e.tag===3)Zg(e,e,a);else for(;t!==null;){if(t.tag===3){Zg(t,e,a);break}else if(t.tag===1){var o=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof o.componentDidCatch=="function"&&(qo===null||!qo.has(o))){e=ha(a,e),a=ab(2),o=_o(t,a,2),o!==null&&(ob(a,o,t,e),fl(o,2),Fa(o));break}}t=t.return}}function Dd(e,t,a){var o=e.pingCache;if(o===null){o=e.pingCache=new rI;var r=new Set;o.set(t,r)}else r=o.get(t),r===void 0&&(r=new Set,o.set(t,r));r.has(a)||(bm=!0,r.add(a),e=uI.bind(null,e,t,a),t.then(e,e))}function uI(e,t,a){var o=e.pingCache;o!==null&&o.delete(t),e.pingedLanes|=e.suspendedLanes&a,e.warmLanes&=~a,Te===e&&(le&a)===a&&(Ve===4||Ve===3&&(le&62914560)===le&&300>ta()-zu?(me&2)===0&&En(e,0):km|=a,Tn===le&&(Tn=0)),Fa(e)}function Fb(e,t){t===0&&(t=Py()),e=Ar(e,t),e!==null&&(fl(e,t),Fa(e))}function cI(e){var t=e.memoizedState,a=0;t!==null&&(a=t.retryLane),Fb(e,a)}function dI(e,t){var a=0;switch(e.tag){case 31:case 13:var o=e.stateNode,r=e.memoizedState;r!==null&&(a=r.retryLane);break;case 19:o=e.stateNode;break;case 22:o=e.stateNode._retryCache;break;default:throw Error(I(314))}o!==null&&o.delete(t),Fb(e,a)}function fI(e,t){return _f(e,t)}var ku=null,tn=null,Lf=!1,xu=!1,Pd=!1,Do=0;function Fa(e){e!==tn&&e.next===null&&(tn===null?ku=tn=e:tn=tn.next=e),xu=!0,Lf||(Lf=!0,pI())}function vl(e,t){if(!Pd&&xu){Pd=!0;do for(var a=!1,o=ku;o!==null;){if(!t)if(e!==0){var r=o.pendingLanes;if(r===0)var n=0;else{var s=o.suspendedLanes,l=o.pingedLanes;n=(1<<31-oa(42|e)+1)-1,n&=r&~(s&~l),n=n&201326741?n&201326741|1:n?n|2:0}n!==0&&(a=!0,Jg(o,n))}else n=le,n=Ru(o,o===Te?n:0,o.cancelPendingCommit!==null||o.timeoutHandle!==-1),(n&3)===0||dl(o,n)||(a=!0,Jg(o,n));o=o.next}while(a);Pd=!1}}function mI(){Gb()}function Gb(){xu=Lf=!1;var e=0;Do!==0&&SI()&&(e=Do);for(var t=ta(),a=null,o=ku;o!==null;){var r=o.next,n=Vb(o,t);n===0?(o.next=null,a===null?ku=r:a.next=r,r===null&&(tn=a)):(a=o,(e!==0||(n&3)!==0)&&(xu=!0)),o=r}nt!==0&&nt!==5||vl(e,!1),Do!==0&&(Do=0)}function Vb(e,t){for(var a=e.suspendedLanes,o=e.pingedLanes,r=e.expirationTimes,n=e.pendingLanes&-62914561;0<n;){var s=31-oa(n),l=1<<s,i=r[s];i===-1?((l&a)===0||(l&o)!==0)&&(r[s]=z0(l,t)):i<=t&&(e.expiredLanes|=l),n&=~l}if(t=Te,a=le,a=Ru(e,e===t?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o=e.callbackNode,a===0||e===t&&(ye===2||ye===9)||e.cancelPendingCommit!==null)return o!==null&&o!==null&&id(o),e.callbackNode=null,e.callbackPriority=0;if((a&3)===0||dl(e,a)){if(t=a&-a,t===e.callbackPriority)return t;switch(o!==null&&id(o),Nf(a)){case 2:case 8:a=Oy;break;case 32:a=ou;break;case 268435456:a=Dy;break;default:a=ou}return o=jb.bind(null,e),a=_f(a,o),e.callbackPriority=t,e.callbackNode=a,t}return o!==null&&o!==null&&id(o),e.callbackPriority=2,e.callbackNode=null,2}function jb(e,t){if(nt!==0&&nt!==5)return e.callbackNode=null,e.callbackPriority=0,null;var a=e.callbackNode;if(Gu()&&e.callbackNode!==a)return null;var o=le;return o=Ru(e,e===Te?o:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o===0?null:(Eb(e,o,t),Vb(e,ta()),e.callbackNode!=null&&e.callbackNode===a?jb.bind(null,e):null)}function Jg(e,t){if(Gu())return null;Eb(e,t,!0)}function pI(){CI(function(){(me&6)!==0?_f(Ey,mI):Gb()})}function Sm(){if(Do===0){var e=In;e===0&&(e=Si,Si<<=1,(Si&261888)===0&&(Si=256)),Do=e}return Do}function $g(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:zi(""+e)}function ey(e,t){var a=t.ownerDocument.createElement("input");return a.name=t.name,a.value=t.value,e.id&&a.setAttribute("form",e.id),t.parentNode.insertBefore(a,t),e=new FormData(e),a.parentNode.removeChild(a),e}function hI(e,t,a,o,r){if(t==="submit"&&a&&a.stateNode===r){var n=$g((r[Vt]||null).action),s=o.submitter;s&&(t=(t=s[Vt]||null)?$g(t.formAction):s.getAttribute("formAction"),t!==null&&(n=t,s=null));var l=new Eu("action","action",null,o,r);e.push({event:l,listeners:[{instance:null,listener:function(){if(o.defaultPrevented){if(Do!==0){var i=s?ey(r,s):new FormData(r);mf(a,{pending:!0,data:i,method:r.method,action:n},null,i)}}else typeof n=="function"&&(l.preventDefault(),i=s?ey(r,s):new FormData(r),mf(a,{pending:!0,data:i,method:r.method,action:n},n,i))},currentTarget:r}]})}}for(Mi=0;Mi<ef.length;Mi++)Bi=ef[Mi],ty=Bi.toLowerCase(),ay=Bi[0].toUpperCase()+Bi.slice(1),Aa(ty,"on"+ay);var Bi,ty,ay,Mi;Aa(ov,"onAnimationEnd");Aa(rv,"onAnimationIteration");Aa(nv,"onAnimationStart");Aa("dblclick","onDoubleClick");Aa("focusin","onFocus");Aa("focusout","onBlur");Aa(PC,"onTransitionRun");Aa(MC,"onTransitionStart");Aa(BC,"onTransitionCancel");Aa(sv,"onTransitionEnd");Ln("onMouseEnter",["mouseout","mouseover"]);Ln("onMouseLeave",["mouseout","mouseover"]);Ln("onPointerEnter",["pointerout","pointerover"]);Ln("onPointerLeave",["pointerout","pointerover"]);Cr("onChange","change click focusin focusout input keydown keyup selectionchange".split(" "));Cr("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" "));Cr("onBeforeInput",["compositionend","keypress","textInput","paste"]);Cr("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" "));Cr("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" "));Cr("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var rl="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),gI=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(rl));function Xb(e,t){t=(t&4)!==0;for(var a=0;a<e.length;a++){var o=e[a],r=o.event;o=o.listeners;e:{var n=void 0;if(t)for(var s=o.length-1;0<=s;s--){var l=o[s],i=l.instance,u=l.currentTarget;if(l=l.listener,i!==n&&r.isPropagationStopped())break e;n=l,r.currentTarget=u;try{n(r)}catch(d){nu(d)}r.currentTarget=null,n=i}else for(s=0;s<o.length;s++){if(l=o[s],i=l.instance,u=l.currentTarget,l=l.listener,i!==n&&r.isPropagationStopped())break e;n=l,r.currentTarget=u;try{n(r)}catch(d){nu(d)}r.currentTarget=null,n=i}}}}function oe(e,t){var a=t[Xd];a===void 0&&(a=t[Xd]=new Set);var o=e+"__bubble";a.has(o)||(Qb(t,e,2,!1),a.add(o))}function Md(e,t,a){var o=0;t&&(o|=4),Qb(a,e,o,t)}var _i="_reactListening"+Math.random().toString(36).slice(2);function Lm(e){if(!e[_i]){e[_i]=!0,Ny.forEach(function(a){a!=="selectionchange"&&(gI.has(a)||Md(a,!1,e),Md(a,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[_i]||(t[_i]=!0,Md("selectionchange",!1,t))}}function Qb(e,t,a,o){switch(sk(t)){case 2:var r=VI;break;case 8:r=jI;break;default:r=Am}a=r.bind(null,t,a,e),r=void 0,!Zd||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(r=!0),o?r!==void 0?e.addEventListener(t,a,{capture:!0,passive:r}):e.addEventListener(t,a,!0):r!==void 0?e.addEventListener(t,a,{passive:r}):e.addEventListener(t,a,!1)}function Bd(e,t,a,o,r){var n=o;if((t&1)===0&&(t&2)===0&&o!==null)e:for(;;){if(o===null)return;var s=o.tag;if(s===3||s===4){var l=o.stateNode.containerInfo;if(l===r)break;if(s===4)for(s=o.return;s!==null;){var i=s.tag;if((i===3||i===4)&&s.stateNode.containerInfo===r)return;s=s.return}for(;l!==null;){if(s=rn(l),s===null)return;if(i=s.tag,i===5||i===6||i===26||i===27){o=n=s;continue e}l=l.parentNode}}o=o.return}Xy(function(){var u=n,d=Hf(a),f=[];e:{var m=lv.get(e);if(m!==void 0){var h=Eu,b=e;switch(e){case"keypress":if(Fi(a)===0)break e;case"keydown":case"keyup":h=dC;break;case"focusin":b="focus",h=md;break;case"focusout":b="blur",h=md;break;case"beforeblur":case"afterblur":h=md;break;case"click":if(a.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":h=ug;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":h=$0;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":h=pC;break;case ov:case rv:case nv:h=aC;break;case sv:h=gC;break;case"scroll":case"scrollend":h=Z0;break;case"wheel":h=vC;break;case"copy":case"cut":case"paste":h=rC;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":h=dg;break;case"toggle":case"beforetoggle":h=kC}var y=(t&4)!==0,x=!y&&(e==="scroll"||e==="scrollend"),c=y?m!==null?m+"Capture":null:m;y=[];for(var p=u,g;p!==null;){var k=p;if(g=k.stateNode,k=k.tag,k!==5&&k!==26&&k!==27||g===null||c===null||(k=Ks(p,c),k!=null&&y.push(nl(p,k,g))),x)break;p=p.return}0<y.length&&(m=new h(m,b,null,a,d),f.push({event:m,listeners:y}))}}if((t&7)===0){e:{if(m=e==="mouseover"||e==="pointerover",h=e==="mouseout"||e==="pointerout",m&&a!==Kd&&(b=a.relatedTarget||a.fromElement)&&(rn(b)||b[Pn]))break e;if((h||m)&&(m=d.window===d?d:(m=d.ownerDocument)?m.defaultView||m.parentWindow:window,h?(b=a.relatedTarget||a.toElement,h=u,b=b?rn(b):null,b!==null&&(x=ul(b),y=b.tag,b!==x||y!==5&&y!==27&&y!==6)&&(b=null)):(h=null,b=u),h!==b)){if(y=ug,k="onMouseLeave",c="onMouseEnter",p="mouse",(e==="pointerout"||e==="pointerover")&&(y=dg,k="onPointerLeave",c="onPointerEnter",p="pointer"),x=h==null?m:Ps(h),g=b==null?m:Ps(b),m=new y(k,p+"leave",h,a,d),m.target=x,m.relatedTarget=g,k=null,rn(d)===u&&(y=new y(c,p+"enter",b,a,d),y.target=g,y.relatedTarget=x,k=y),x=k,h&&b)t:{for(y=yI,c=h,p=b,g=0,k=c;k;k=y(k))g++;k=0;for(var C=p;C;C=y(C))k++;for(;0<g-k;)c=y(c),g--;for(;0<k-g;)p=y(p),k--;for(;g--;){if(c===p||p!==null&&c===p.alternate){y=c;break t}c=y(c),p=y(p)}y=null}else y=null;h!==null&&oy(f,m,h,y,!1),b!==null&&x!==null&&oy(f,x,b,y,!0)}}e:{if(m=u?Ps(u):window,h=m.nodeName&&m.nodeName.toLowerCase(),h==="select"||h==="input"&&m.type==="file")var w=hg;else if(pg(m))if(Jy)w=EC;else{w=TC;var S=AC}else h=m.nodeName,!h||h.toLowerCase()!=="input"||m.type!=="checkbox"&&m.type!=="radio"?u&&zf(u.elementType)&&(w=hg):w=RC;if(w&&(w=w(e,u))){Zy(f,w,a,d);break e}S&&S(e,m,u),e==="focusout"&&u&&m.type==="number"&&u.memoizedProps.value!=null&&Yd(m,"number",m.value)}switch(S=u?Ps(u):window,e){case"focusin":(pg(S)||S.contentEditable==="true")&&(ln=S,Jd=u,Ns=null);break;case"focusout":Ns=Jd=ln=null;break;case"mousedown":$d=!0;break;case"contextmenu":case"mouseup":case"dragend":$d=!1,bg(f,a,d);break;case"selectionchange":if(DC)break;case"keydown":case"keyup":bg(f,a,d)}var L;if(Vf)e:{switch(e){case"compositionstart":var E="onCompositionStart";break e;case"compositionend":E="onCompositionEnd";break e;case"compositionupdate":E="onCompositionUpdate";break e}E=void 0}else sn?Yy(e,a)&&(E="onCompositionEnd"):e==="keydown"&&a.keyCode===229&&(E="onCompositionStart");E&&(Wy&&a.locale!=="ko"&&(sn||E!=="onCompositionStart"?E==="onCompositionEnd"&&sn&&(L=Qy()):(Ro=d,Ff="value"in Ro?Ro.value:Ro.textContent,sn=!0)),S=Su(u,E),0<S.length&&(E=new cg(E,e,null,a,d),f.push({event:E,listeners:S}),L?E.data=L:(L=Ky(a),L!==null&&(E.data=L)))),(L=SC?LC(e,a):CC(e,a))&&(E=Su(u,"onBeforeInput"),0<E.length&&(S=new cg("onBeforeInput","beforeinput",null,a,d),f.push({event:S,listeners:E}),S.data=L)),hI(f,e,u,a,d)}Xb(f,t)})}function nl(e,t,a){return{instance:e,listener:t,currentTarget:a}}function Su(e,t){for(var a=t+"Capture",o=[];e!==null;){var r=e,n=r.stateNode;if(r=r.tag,r!==5&&r!==26&&r!==27||n===null||(r=Ks(e,a),r!=null&&o.unshift(nl(e,r,n)),r=Ks(e,t),r!=null&&o.push(nl(e,r,n))),e.tag===3)return o;e=e.return}return[]}function yI(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function oy(e,t,a,o,r){for(var n=t._reactName,s=[];a!==null&&a!==o;){var l=a,i=l.alternate,u=l.stateNode;if(l=l.tag,i!==null&&i===o)break;l!==5&&l!==26&&l!==27||u===null||(i=u,r?(u=Ks(a,n),u!=null&&s.unshift(nl(a,u,i))):r||(u=Ks(a,n),u!=null&&s.push(nl(a,u,i)))),a=a.return}s.length!==0&&e.push({event:t,listeners:s})}var vI=/\r\n?/g,bI=/\u0000|\uFFFD/g;function ry(e){return(typeof e=="string"?e:""+e).replace(vI,`
`).replace(bI,"")}function Wb(e,t){return t=ry(t),ry(e)===t}function Se(e,t,a,o,r,n){switch(a){case"children":typeof o=="string"?t==="body"||t==="textarea"&&o===""||Cn(e,o):(typeof o=="number"||typeof o=="bigint")&&t!=="body"&&Cn(e,""+o);break;case"className":Ii(e,"class",o);break;case"tabIndex":Ii(e,"tabindex",o);break;case"dir":case"role":case"viewBox":case"width":case"height":Ii(e,a,o);break;case"style":jy(e,o,n);break;case"data":if(t!=="object"){Ii(e,"data",o);break}case"src":case"href":if(o===""&&(t!=="a"||a!=="href")){e.removeAttribute(a);break}if(o==null||typeof o=="function"||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=zi(""+o),e.setAttribute(a,o);break;case"action":case"formAction":if(typeof o=="function"){e.setAttribute(a,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof n=="function"&&(a==="formAction"?(t!=="input"&&Se(e,t,"name",r.name,r,null),Se(e,t,"formEncType",r.formEncType,r,null),Se(e,t,"formMethod",r.formMethod,r,null),Se(e,t,"formTarget",r.formTarget,r,null)):(Se(e,t,"encType",r.encType,r,null),Se(e,t,"method",r.method,r,null),Se(e,t,"target",r.target,r,null)));if(o==null||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=zi(""+o),e.setAttribute(a,o);break;case"onClick":o!=null&&(e.onclick=oo);break;case"onScroll":o!=null&&oe("scroll",e);break;case"onScrollEnd":o!=null&&oe("scrollend",e);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(I(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(I(60));e.innerHTML=a}}break;case"multiple":e.multiple=o&&typeof o!="function"&&typeof o!="symbol";break;case"muted":e.muted=o&&typeof o!="function"&&typeof o!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(o==null||typeof o=="function"||typeof o=="boolean"||typeof o=="symbol"){e.removeAttribute("xlink:href");break}a=zi(""+o),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",a);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""+o):e.removeAttribute(a);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":o&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""):e.removeAttribute(a);break;case"capture":case"download":o===!0?e.setAttribute(a,""):o!==!1&&o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,o):e.removeAttribute(a);break;case"cols":case"rows":case"size":case"span":o!=null&&typeof o!="function"&&typeof o!="symbol"&&!isNaN(o)&&1<=o?e.setAttribute(a,o):e.removeAttribute(a);break;case"rowSpan":case"start":o==null||typeof o=="function"||typeof o=="symbol"||isNaN(o)?e.removeAttribute(a):e.setAttribute(a,o);break;case"popover":oe("beforetoggle",e),oe("toggle",e),Ui(e,"popover",o);break;case"xlinkActuate":Ya(e,"http://www.w3.org/1999/xlink","xlink:actuate",o);break;case"xlinkArcrole":Ya(e,"http://www.w3.org/1999/xlink","xlink:arcrole",o);break;case"xlinkRole":Ya(e,"http://www.w3.org/1999/xlink","xlink:role",o);break;case"xlinkShow":Ya(e,"http://www.w3.org/1999/xlink","xlink:show",o);break;case"xlinkTitle":Ya(e,"http://www.w3.org/1999/xlink","xlink:title",o);break;case"xlinkType":Ya(e,"http://www.w3.org/1999/xlink","xlink:type",o);break;case"xmlBase":Ya(e,"http://www.w3.org/XML/1998/namespace","xml:base",o);break;case"xmlLang":Ya(e,"http://www.w3.org/XML/1998/namespace","xml:lang",o);break;case"xmlSpace":Ya(e,"http://www.w3.org/XML/1998/namespace","xml:space",o);break;case"is":Ui(e,"is",o);break;case"innerText":case"textContent":break;default:(!(2<a.length)||a[0]!=="o"&&a[0]!=="O"||a[1]!=="n"&&a[1]!=="N")&&(a=Y0.get(a)||a,Ui(e,a,o))}}function Cf(e,t,a,o,r,n){switch(a){case"style":jy(e,o,n);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(I(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(I(60));e.innerHTML=a}}break;case"children":typeof o=="string"?Cn(e,o):(typeof o=="number"||typeof o=="bigint")&&Cn(e,""+o);break;case"onScroll":o!=null&&oe("scroll",e);break;case"onScrollEnd":o!=null&&oe("scrollend",e);break;case"onClick":o!=null&&(e.onclick=oo);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!Uy.hasOwnProperty(a))e:{if(a[0]==="o"&&a[1]==="n"&&(r=a.endsWith("Capture"),t=a.slice(2,r?a.length-7:void 0),n=e[Vt]||null,n=n!=null?n[a]:null,typeof n=="function"&&e.removeEventListener(t,n,r),typeof o=="function")){typeof n!="function"&&n!==null&&(a in e?e[a]=null:e.hasAttribute(a)&&e.removeAttribute(a)),e.addEventListener(t,o,r);break e}a in e?e[a]=o:o===!0?e.setAttribute(a,""):Ui(e,a,o)}}}function Lt(e,t,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":oe("error",e),oe("load",e);var o=!1,r=!1,n;for(n in a)if(a.hasOwnProperty(n)){var s=a[n];if(s!=null)switch(n){case"src":o=!0;break;case"srcSet":r=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(I(137,t));default:Se(e,t,n,s,a,null)}}r&&Se(e,t,"srcSet",a.srcSet,a,null),o&&Se(e,t,"src",a.src,a,null);return;case"input":oe("invalid",e);var l=n=s=r=null,i=null,u=null;for(o in a)if(a.hasOwnProperty(o)){var d=a[o];if(d!=null)switch(o){case"name":r=d;break;case"type":s=d;break;case"checked":i=d;break;case"defaultChecked":u=d;break;case"value":n=d;break;case"defaultValue":l=d;break;case"children":case"dangerouslySetInnerHTML":if(d!=null)throw Error(I(137,t));break;default:Se(e,t,o,d,a,null)}}Fy(e,n,l,i,u,s,r,!1);return;case"select":oe("invalid",e),o=s=n=null;for(r in a)if(a.hasOwnProperty(r)&&(l=a[r],l!=null))switch(r){case"value":n=l;break;case"defaultValue":s=l;break;case"multiple":o=l;default:Se(e,t,r,l,a,null)}t=n,a=s,e.multiple=!!o,t!=null?gn(e,!!o,t,!1):a!=null&&gn(e,!!o,a,!0);return;case"textarea":oe("invalid",e),n=r=o=null;for(s in a)if(a.hasOwnProperty(s)&&(l=a[s],l!=null))switch(s){case"value":o=l;break;case"defaultValue":r=l;break;case"children":n=l;break;case"dangerouslySetInnerHTML":if(l!=null)throw Error(I(91));break;default:Se(e,t,s,l,a,null)}Vy(e,o,r,n);return;case"option":for(i in a)if(a.hasOwnProperty(i)&&(o=a[i],o!=null))switch(i){case"selected":e.selected=o&&typeof o!="function"&&typeof o!="symbol";break;default:Se(e,t,i,o,a,null)}return;case"dialog":oe("beforetoggle",e),oe("toggle",e),oe("cancel",e),oe("close",e);break;case"iframe":case"object":oe("load",e);break;case"video":case"audio":for(o=0;o<rl.length;o++)oe(rl[o],e);break;case"image":oe("error",e),oe("load",e);break;case"details":oe("toggle",e);break;case"embed":case"source":case"link":oe("error",e),oe("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(u in a)if(a.hasOwnProperty(u)&&(o=a[u],o!=null))switch(u){case"children":case"dangerouslySetInnerHTML":throw Error(I(137,t));default:Se(e,t,u,o,a,null)}return;default:if(zf(t)){for(d in a)a.hasOwnProperty(d)&&(o=a[d],o!==void 0&&Cf(e,t,d,o,a,void 0));return}}for(l in a)a.hasOwnProperty(l)&&(o=a[l],o!=null&&Se(e,t,l,o,a,null))}function kI(e,t,a,o){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var r=null,n=null,s=null,l=null,i=null,u=null,d=null;for(h in a){var f=a[h];if(a.hasOwnProperty(h)&&f!=null)switch(h){case"checked":break;case"value":break;case"defaultValue":i=f;default:o.hasOwnProperty(h)||Se(e,t,h,null,o,f)}}for(var m in o){var h=o[m];if(f=a[m],o.hasOwnProperty(m)&&(h!=null||f!=null))switch(m){case"type":n=h;break;case"name":r=h;break;case"checked":u=h;break;case"defaultChecked":d=h;break;case"value":s=h;break;case"defaultValue":l=h;break;case"children":case"dangerouslySetInnerHTML":if(h!=null)throw Error(I(137,t));break;default:h!==f&&Se(e,t,m,h,o,f)}}Wd(e,s,l,i,u,d,n,r);return;case"select":h=s=l=m=null;for(n in a)if(i=a[n],a.hasOwnProperty(n)&&i!=null)switch(n){case"value":break;case"multiple":h=i;default:o.hasOwnProperty(n)||Se(e,t,n,null,o,i)}for(r in o)if(n=o[r],i=a[r],o.hasOwnProperty(r)&&(n!=null||i!=null))switch(r){case"value":m=n;break;case"defaultValue":l=n;break;case"multiple":s=n;default:n!==i&&Se(e,t,r,n,o,i)}t=l,a=s,o=h,m!=null?gn(e,!!a,m,!1):!!o!=!!a&&(t!=null?gn(e,!!a,t,!0):gn(e,!!a,a?[]:"",!1));return;case"textarea":h=m=null;for(l in a)if(r=a[l],a.hasOwnProperty(l)&&r!=null&&!o.hasOwnProperty(l))switch(l){case"value":break;case"children":break;default:Se(e,t,l,null,o,r)}for(s in o)if(r=o[s],n=a[s],o.hasOwnProperty(s)&&(r!=null||n!=null))switch(s){case"value":m=r;break;case"defaultValue":h=r;break;case"children":break;case"dangerouslySetInnerHTML":if(r!=null)throw Error(I(91));break;default:r!==n&&Se(e,t,s,r,o,n)}Gy(e,m,h);return;case"option":for(var b in a)if(m=a[b],a.hasOwnProperty(b)&&m!=null&&!o.hasOwnProperty(b))switch(b){case"selected":e.selected=!1;break;default:Se(e,t,b,null,o,m)}for(i in o)if(m=o[i],h=a[i],o.hasOwnProperty(i)&&m!==h&&(m!=null||h!=null))switch(i){case"selected":e.selected=m&&typeof m!="function"&&typeof m!="symbol";break;default:Se(e,t,i,m,o,h)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var y in a)m=a[y],a.hasOwnProperty(y)&&m!=null&&!o.hasOwnProperty(y)&&Se(e,t,y,null,o,m);for(u in o)if(m=o[u],h=a[u],o.hasOwnProperty(u)&&m!==h&&(m!=null||h!=null))switch(u){case"children":case"dangerouslySetInnerHTML":if(m!=null)throw Error(I(137,t));break;default:Se(e,t,u,m,o,h)}return;default:if(zf(t)){for(var x in a)m=a[x],a.hasOwnProperty(x)&&m!==void 0&&!o.hasOwnProperty(x)&&Cf(e,t,x,void 0,o,m);for(d in o)m=o[d],h=a[d],!o.hasOwnProperty(d)||m===h||m===void 0&&h===void 0||Cf(e,t,d,m,o,h);return}}for(var c in a)m=a[c],a.hasOwnProperty(c)&&m!=null&&!o.hasOwnProperty(c)&&Se(e,t,c,null,o,m);for(f in o)m=o[f],h=a[f],!o.hasOwnProperty(f)||m===h||m==null&&h==null||Se(e,t,f,m,o,h)}function ny(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function xI(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,a=performance.getEntriesByType("resource"),o=0;o<a.length;o++){var r=a[o],n=r.transferSize,s=r.initiatorType,l=r.duration;if(n&&l&&ny(s)){for(s=0,l=r.responseEnd,o+=1;o<a.length;o++){var i=a[o],u=i.startTime;if(u>l)break;var d=i.transferSize,f=i.initiatorType;d&&ny(f)&&(i=i.responseEnd,s+=d*(i<l?1:(l-u)/(i-u)))}if(--o,t+=8*(n+s)/(r.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var If=null,wf=null;function Lu(e){return e.nodeType===9?e:e.ownerDocument}function sy(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Yb(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Af(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var _d=null;function SI(){var e=window.event;return e&&e.type==="popstate"?e===_d?!1:(_d=e,!0):(_d=null,!1)}var Kb=typeof setTimeout=="function"?setTimeout:void 0,LI=typeof clearTimeout=="function"?clearTimeout:void 0,ly=typeof Promise=="function"?Promise:void 0,CI=typeof queueMicrotask=="function"?queueMicrotask:typeof ly<"u"?function(e){return ly.resolve(null).then(e).catch(II)}:Kb;function II(e){setTimeout(function(){throw e})}function Qo(e){return e==="head"}function iy(e,t){var a=t,o=0;do{var r=a.nextSibling;if(e.removeChild(a),r&&r.nodeType===8)if(a=r.data,a==="/$"||a==="/&"){if(o===0){e.removeChild(r),Dn(t);return}o--}else if(a==="$"||a==="$?"||a==="$~"||a==="$!"||a==="&")o++;else if(a==="html")Ws(e.ownerDocument.documentElement);else if(a==="head"){a=e.ownerDocument.head,Ws(a);for(var n=a.firstChild;n;){var s=n.nextSibling,l=n.nodeName;n[ml]||l==="SCRIPT"||l==="STYLE"||l==="LINK"&&n.rel.toLowerCase()==="stylesheet"||a.removeChild(n),n=s}}else a==="body"&&Ws(e.ownerDocument.body);a=r}while(a);Dn(t)}function uy(e,t){var a=e;e=0;do{var o=a.nextSibling;if(a.nodeType===1?t?(a._stashedDisplay=a.style.display,a.style.display="none"):(a.style.display=a._stashedDisplay||"",a.getAttribute("style")===""&&a.removeAttribute("style")):a.nodeType===3&&(t?(a._stashedText=a.nodeValue,a.nodeValue=""):a.nodeValue=a._stashedText||""),o&&o.nodeType===8)if(a=o.data,a==="/$"){if(e===0)break;e--}else a!=="$"&&a!=="$?"&&a!=="$~"&&a!=="$!"||e++;a=o}while(a)}function Tf(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var a=t;switch(t=t.nextSibling,a.nodeName){case"HTML":case"HEAD":case"BODY":Tf(a),Uf(a);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(a.rel.toLowerCase()==="stylesheet")continue}e.removeChild(a)}}function wI(e,t,a,o){for(;e.nodeType===1;){var r=a;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!o&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(o){if(!e[ml])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(n=e.getAttribute("rel"),n==="stylesheet"&&e.hasAttribute("data-precedence"))break;if(n!==r.rel||e.getAttribute("href")!==(r.href==null||r.href===""?null:r.href)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin)||e.getAttribute("title")!==(r.title==null?null:r.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(n=e.getAttribute("src"),(n!==(r.src==null?null:r.src)||e.getAttribute("type")!==(r.type==null?null:r.type)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin))&&n&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var n=r.name==null?null:""+r.name;if(r.type==="hidden"&&e.getAttribute("name")===n)return e}else return e;if(e=va(e.nextSibling),e===null)break}return null}function AI(e,t,a){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!a||(e=va(e.nextSibling),e===null))return null;return e}function Zb(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=va(e.nextSibling),e===null))return null;return e}function Rf(e){return e.data==="$?"||e.data==="$~"}function Ef(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function TI(e,t){var a=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||a.readyState!=="loading")t();else{var o=function(){t(),a.removeEventListener("DOMContentLoaded",o)};a.addEventListener("DOMContentLoaded",o),e._reactRetry=o}}function va(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var Of=null;function cy(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="/$"||a==="/&"){if(t===0)return va(e.nextSibling);t--}else a!=="$"&&a!=="$!"&&a!=="$?"&&a!=="$~"&&a!=="&"||t++}e=e.nextSibling}return null}function dy(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="$"||a==="$!"||a==="$?"||a==="$~"||a==="&"){if(t===0)return e;t--}else a!=="/$"&&a!=="/&"||t++}e=e.previousSibling}return null}function Jb(e,t,a){switch(t=Lu(a),e){case"html":if(e=t.documentElement,!e)throw Error(I(452));return e;case"head":if(e=t.head,!e)throw Error(I(453));return e;case"body":if(e=t.body,!e)throw Error(I(454));return e;default:throw Error(I(451))}}function Ws(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);Uf(e)}var ba=new Map,fy=new Set;function Cu(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var po=pe.d;pe.d={f:RI,r:EI,D:OI,C:DI,L:PI,m:MI,X:_I,S:BI,M:qI};function RI(){var e=po.f(),t=Hu();return e||t}function EI(e){var t=Mn(e);t!==null&&t.tag===5&&t.type==="form"?jv(t):po.r(e)}var Nn=typeof document>"u"?null:document;function $b(e,t,a){var o=Nn;if(o&&typeof t=="string"&&t){var r=pa(t);r='link[rel="'+e+'"][href="'+r+'"]',typeof a=="string"&&(r+='[crossorigin="'+a+'"]'),fy.has(r)||(fy.add(r),e={rel:e,crossOrigin:a,href:t},o.querySelector(r)===null&&(t=o.createElement("link"),Lt(t,"link",e),pt(t),o.head.appendChild(t)))}}function OI(e){po.D(e),$b("dns-prefetch",e,null)}function DI(e,t){po.C(e,t),$b("preconnect",e,t)}function PI(e,t,a){po.L(e,t,a);var o=Nn;if(o&&e&&t){var r='link[rel="preload"][as="'+pa(t)+'"]';t==="image"&&a&&a.imageSrcSet?(r+='[imagesrcset="'+pa(a.imageSrcSet)+'"]',typeof a.imageSizes=="string"&&(r+='[imagesizes="'+pa(a.imageSizes)+'"]')):r+='[href="'+pa(e)+'"]';var n=r;switch(t){case"style":n=On(e);break;case"script":n=Un(e)}ba.has(n)||(e=_e({rel:"preload",href:t==="image"&&a&&a.imageSrcSet?void 0:e,as:t},a),ba.set(n,e),o.querySelector(r)!==null||t==="style"&&o.querySelector(bl(n))||t==="script"&&o.querySelector(kl(n))||(t=o.createElement("link"),Lt(t,"link",e),pt(t),o.head.appendChild(t)))}}function MI(e,t){po.m(e,t);var a=Nn;if(a&&e){var o=t&&typeof t.as=="string"?t.as:"script",r='link[rel="modulepreload"][as="'+pa(o)+'"][href="'+pa(e)+'"]',n=r;switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":n=Un(e)}if(!ba.has(n)&&(e=_e({rel:"modulepreload",href:e},t),ba.set(n,e),a.querySelector(r)===null)){switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(a.querySelector(kl(n)))return}o=a.createElement("link"),Lt(o,"link",e),pt(o),a.head.appendChild(o)}}}function BI(e,t,a){po.S(e,t,a);var o=Nn;if(o&&e){var r=hn(o).hoistableStyles,n=On(e);t=t||"default";var s=r.get(n);if(!s){var l={loading:0,preload:null};if(s=o.querySelector(bl(n)))l.loading=5;else{e=_e({rel:"stylesheet",href:e,"data-precedence":t},a),(a=ba.get(n))&&Cm(e,a);var i=s=o.createElement("link");pt(i),Lt(i,"link",e),i._p=new Promise(function(u,d){i.onload=u,i.onerror=d}),i.addEventListener("load",function(){l.loading|=1}),i.addEventListener("error",function(){l.loading|=2}),l.loading|=4,Ki(s,t,o)}s={type:"stylesheet",instance:s,count:1,state:l},r.set(n,s)}}}function _I(e,t){po.X(e,t);var a=Nn;if(a&&e){var o=hn(a).hoistableScripts,r=Un(e),n=o.get(r);n||(n=a.querySelector(kl(r)),n||(e=_e({src:e,async:!0},t),(t=ba.get(r))&&Im(e,t),n=a.createElement("script"),pt(n),Lt(n,"link",e),a.head.appendChild(n)),n={type:"script",instance:n,count:1,state:null},o.set(r,n))}}function qI(e,t){po.M(e,t);var a=Nn;if(a&&e){var o=hn(a).hoistableScripts,r=Un(e),n=o.get(r);n||(n=a.querySelector(kl(r)),n||(e=_e({src:e,async:!0,type:"module"},t),(t=ba.get(r))&&Im(e,t),n=a.createElement("script"),pt(n),Lt(n,"link",e),a.head.appendChild(n)),n={type:"script",instance:n,count:1,state:null},o.set(r,n))}}function my(e,t,a,o){var r=(r=Po.current)?Cu(r):null;if(!r)throw Error(I(446));switch(e){case"meta":case"title":return null;case"style":return typeof a.precedence=="string"&&typeof a.href=="string"?(t=On(a.href),a=hn(r).hoistableStyles,o=a.get(t),o||(o={type:"style",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};case"link":if(a.rel==="stylesheet"&&typeof a.href=="string"&&typeof a.precedence=="string"){e=On(a.href);var n=hn(r).hoistableStyles,s=n.get(e);if(s||(r=r.ownerDocument||r,s={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},n.set(e,s),(n=r.querySelector(bl(e)))&&!n._p&&(s.instance=n,s.state.loading=5),ba.has(e)||(a={rel:"preload",as:"style",href:a.href,crossOrigin:a.crossOrigin,integrity:a.integrity,media:a.media,hrefLang:a.hrefLang,referrerPolicy:a.referrerPolicy},ba.set(e,a),n||NI(r,e,a,s.state))),t&&o===null)throw Error(I(528,""));return s}if(t&&o!==null)throw Error(I(529,""));return null;case"script":return t=a.async,a=a.src,typeof a=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=Un(a),a=hn(r).hoistableScripts,o=a.get(t),o||(o={type:"script",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};default:throw Error(I(444,e))}}function On(e){return'href="'+pa(e)+'"'}function bl(e){return'link[rel="stylesheet"]['+e+"]"}function ek(e){return _e({},e,{"data-precedence":e.precedence,precedence:null})}function NI(e,t,a,o){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?o.loading=1:(t=e.createElement("link"),o.preload=t,t.addEventListener("load",function(){return o.loading|=1}),t.addEventListener("error",function(){return o.loading|=2}),Lt(t,"link",a),pt(t),e.head.appendChild(t))}function Un(e){return'[src="'+pa(e)+'"]'}function kl(e){return"script[async]"+e}function py(e,t,a){if(t.count++,t.instance===null)switch(t.type){case"style":var o=e.querySelector('style[data-href~="'+pa(a.href)+'"]');if(o)return t.instance=o,pt(o),o;var r=_e({},a,{"data-href":a.href,"data-precedence":a.precedence,href:null,precedence:null});return o=(e.ownerDocument||e).createElement("style"),pt(o),Lt(o,"style",r),Ki(o,a.precedence,e),t.instance=o;case"stylesheet":r=On(a.href);var n=e.querySelector(bl(r));if(n)return t.state.loading|=4,t.instance=n,pt(n),n;o=ek(a),(r=ba.get(r))&&Cm(o,r),n=(e.ownerDocument||e).createElement("link"),pt(n);var s=n;return s._p=new Promise(function(l,i){s.onload=l,s.onerror=i}),Lt(n,"link",o),t.state.loading|=4,Ki(n,a.precedence,e),t.instance=n;case"script":return n=Un(a.src),(r=e.querySelector(kl(n)))?(t.instance=r,pt(r),r):(o=a,(r=ba.get(n))&&(o=_e({},a),Im(o,r)),e=e.ownerDocument||e,r=e.createElement("script"),pt(r),Lt(r,"link",o),e.head.appendChild(r),t.instance=r);case"void":return null;default:throw Error(I(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(o=t.instance,t.state.loading|=4,Ki(o,a.precedence,e));return t.instance}function Ki(e,t,a){for(var o=a.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),r=o.length?o[o.length-1]:null,n=r,s=0;s<o.length;s++){var l=o[s];if(l.dataset.precedence===t)n=l;else if(n!==r)break}n?n.parentNode.insertBefore(e,n.nextSibling):(t=a.nodeType===9?a.head:a,t.insertBefore(e,t.firstChild))}function Cm(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function Im(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var Zi=null;function hy(e,t,a){if(Zi===null){var o=new Map,r=Zi=new Map;r.set(a,o)}else r=Zi,o=r.get(a),o||(o=new Map,r.set(a,o));if(o.has(e))return o;for(o.set(e,null),a=a.getElementsByTagName(e),r=0;r<a.length;r++){var n=a[r];if(!(n[ml]||n[kt]||e==="link"&&n.getAttribute("rel")==="stylesheet")&&n.namespaceURI!=="http://www.w3.org/2000/svg"){var s=n.getAttribute(t)||"";s=e+s;var l=o.get(s);l?l.push(n):o.set(s,[n])}}return o}function gy(e,t,a){e=e.ownerDocument||e,e.head.insertBefore(a,t==="title"?e.querySelector("head > title"):null)}function UI(e,t,a){if(a===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function tk(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function zI(e,t,a,o){if(a.type==="stylesheet"&&(typeof o.media!="string"||matchMedia(o.media).matches!==!1)&&(a.state.loading&4)===0){if(a.instance===null){var r=On(o.href),n=t.querySelector(bl(r));if(n){t=n._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Iu.bind(e),t.then(e,e)),a.state.loading|=4,a.instance=n,pt(n);return}n=t.ownerDocument||t,o=ek(o),(r=ba.get(r))&&Cm(o,r),n=n.createElement("link"),pt(n);var s=n;s._p=new Promise(function(l,i){s.onload=l,s.onerror=i}),Lt(n,"link",o),a.instance=n}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(a,t),(t=a.state.preload)&&(a.state.loading&3)===0&&(e.count++,a=Iu.bind(e),t.addEventListener("load",a),t.addEventListener("error",a))}}var qd=0;function HI(e,t){return e.stylesheets&&e.count===0&&Ji(e,e.stylesheets),0<e.count||0<e.imgCount?function(a){var o=setTimeout(function(){if(e.stylesheets&&Ji(e,e.stylesheets),e.unsuspend){var n=e.unsuspend;e.unsuspend=null,n()}},6e4+t);0<e.imgBytes&&qd===0&&(qd=62500*xI());var r=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&Ji(e,e.stylesheets),e.unsuspend)){var n=e.unsuspend;e.unsuspend=null,n()}},(e.imgBytes>qd?50:800)+t);return e.unsuspend=a,function(){e.unsuspend=null,clearTimeout(o),clearTimeout(r)}}:null}function Iu(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)Ji(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var wu=null;function Ji(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,wu=new Map,t.forEach(FI,e),wu=null,Iu.call(e))}function FI(e,t){if(!(t.state.loading&4)){var a=wu.get(e);if(a)var o=a.get(null);else{a=new Map,wu.set(e,a);for(var r=e.querySelectorAll("link[data-precedence],style[data-precedence]"),n=0;n<r.length;n++){var s=r[n];(s.nodeName==="LINK"||s.getAttribute("media")!=="not all")&&(a.set(s.dataset.precedence,s),o=s)}o&&a.set(null,o)}r=t.instance,s=r.getAttribute("data-precedence"),n=a.get(s)||o,n===o&&a.set(null,r),a.set(s,r),this.count++,o=Iu.bind(this),r.addEventListener("load",o),r.addEventListener("error",o),n?n.parentNode.insertBefore(r,n.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(r,e.firstChild)),t.state.loading|=4}}var sl={$$typeof:ao,Provider:null,Consumer:null,_currentValue:pr,_currentValue2:pr,_threadCount:0};function GI(e,t,a,o,r,n,s,l,i){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=ud(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=ud(0),this.hiddenUpdates=ud(null),this.identifierPrefix=o,this.onUncaughtError=r,this.onCaughtError=n,this.onRecoverableError=s,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=i,this.incompleteTransitions=new Map}function ak(e,t,a,o,r,n,s,l,i,u,d,f){return e=new GI(e,t,a,s,i,u,d,f,l),t=1,n===!0&&(t|=24),n=$t(3,null,null,t),e.current=n,n.stateNode=e,t=Zf(),t.refCount++,e.pooledCache=t,t.refCount++,n.memoizedState={element:o,isDehydrated:a,cache:t},em(n),e}function ok(e){return e?(e=dn,e):dn}function rk(e,t,a,o,r,n){r=ok(r),o.context===null?o.context=r:o.pendingContext=r,o=Bo(t),o.payload={element:a},n=n===void 0?null:n,n!==null&&(o.callback=n),a=_o(e,o,t),a!==null&&(Gt(a,e,t),zs(a,e,t))}function yy(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var a=e.retryLane;e.retryLane=a!==0&&a<t?a:t}}function wm(e,t){yy(e,t),(e=e.alternate)&&yy(e,t)}function nk(e){if(e.tag===13||e.tag===31){var t=Ar(e,67108864);t!==null&&Gt(t,e,67108864),wm(e,67108864)}}function vy(e){if(e.tag===13||e.tag===31){var t=ra();t=qf(t);var a=Ar(e,t);a!==null&&Gt(a,e,t),wm(e,t)}}var Au=!0;function VI(e,t,a,o){var r=V.T;V.T=null;var n=pe.p;try{pe.p=2,Am(e,t,a,o)}finally{pe.p=n,V.T=r}}function jI(e,t,a,o){var r=V.T;V.T=null;var n=pe.p;try{pe.p=8,Am(e,t,a,o)}finally{pe.p=n,V.T=r}}function Am(e,t,a,o){if(Au){var r=Df(o);if(r===null)Bd(e,t,o,Tu,a),by(e,o);else if(QI(r,e,t,a,o))o.stopPropagation();else if(by(e,o),t&4&&-1<XI.indexOf(e)){for(;r!==null;){var n=Mn(r);if(n!==null)switch(n.tag){case 3:if(n=n.stateNode,n.current.memoizedState.isDehydrated){var s=dr(n.pendingLanes);if(s!==0){var l=n;for(l.pendingLanes|=2,l.entangledLanes|=2;s;){var i=1<<31-oa(s);l.entanglements[1]|=i,s&=~i}Fa(n),(me&6)===0&&(yu=ta()+500,vl(0,!1))}}break;case 31:case 13:l=Ar(n,2),l!==null&&Gt(l,n,2),Hu(),wm(n,2)}if(n=Df(o),n===null&&Bd(e,t,o,Tu,a),n===r)break;r=n}r!==null&&o.stopPropagation()}else Bd(e,t,o,null,a)}}function Df(e){return e=Hf(e),Tm(e)}var Tu=null;function Tm(e){if(Tu=null,e=rn(e),e!==null){var t=ul(e);if(t===null)e=null;else{var a=t.tag;if(a===13){if(e=Iy(t),e!==null)return e;e=null}else if(a===31){if(e=wy(t),e!==null)return e;e=null}else if(a===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Tu=e,null}function sk(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(P0()){case Ey:return 2;case Oy:return 8;case ou:case M0:return 32;case Dy:return 268435456;default:return 32}default:return 32}}var Pf=!1,Uo=null,zo=null,Ho=null,ll=new Map,il=new Map,Ao=[],XI="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function by(e,t){switch(e){case"focusin":case"focusout":Uo=null;break;case"dragenter":case"dragleave":zo=null;break;case"mouseover":case"mouseout":Ho=null;break;case"pointerover":case"pointerout":ll.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":il.delete(t.pointerId)}}function Rs(e,t,a,o,r,n){return e===null||e.nativeEvent!==n?(e={blockedOn:t,domEventName:a,eventSystemFlags:o,nativeEvent:n,targetContainers:[r]},t!==null&&(t=Mn(t),t!==null&&nk(t)),e):(e.eventSystemFlags|=o,t=e.targetContainers,r!==null&&t.indexOf(r)===-1&&t.push(r),e)}function QI(e,t,a,o,r){switch(t){case"focusin":return Uo=Rs(Uo,e,t,a,o,r),!0;case"dragenter":return zo=Rs(zo,e,t,a,o,r),!0;case"mouseover":return Ho=Rs(Ho,e,t,a,o,r),!0;case"pointerover":var n=r.pointerId;return ll.set(n,Rs(ll.get(n)||null,e,t,a,o,r)),!0;case"gotpointercapture":return n=r.pointerId,il.set(n,Rs(il.get(n)||null,e,t,a,o,r)),!0}return!1}function lk(e){var t=rn(e.target);if(t!==null){var a=ul(t);if(a!==null){if(t=a.tag,t===13){if(t=Iy(a),t!==null){e.blockedOn=t,ag(e.priority,function(){vy(a)});return}}else if(t===31){if(t=wy(a),t!==null){e.blockedOn=t,ag(e.priority,function(){vy(a)});return}}else if(t===3&&a.stateNode.current.memoizedState.isDehydrated){e.blockedOn=a.tag===3?a.stateNode.containerInfo:null;return}}}e.blockedOn=null}function $i(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var a=Df(e.nativeEvent);if(a===null){a=e.nativeEvent;var o=new a.constructor(a.type,a);Kd=o,a.target.dispatchEvent(o),Kd=null}else return t=Mn(a),t!==null&&nk(t),e.blockedOn=a,!1;t.shift()}return!0}function ky(e,t,a){$i(e)&&a.delete(t)}function WI(){Pf=!1,Uo!==null&&$i(Uo)&&(Uo=null),zo!==null&&$i(zo)&&(zo=null),Ho!==null&&$i(Ho)&&(Ho=null),ll.forEach(ky),il.forEach(ky)}function qi(e,t){e.blockedOn===t&&(e.blockedOn=null,Pf||(Pf=!0,st.unstable_scheduleCallback(st.unstable_NormalPriority,WI)))}var Ni=null;function xy(e){Ni!==e&&(Ni=e,st.unstable_scheduleCallback(st.unstable_NormalPriority,function(){Ni===e&&(Ni=null);for(var t=0;t<e.length;t+=3){var a=e[t],o=e[t+1],r=e[t+2];if(typeof o!="function"){if(Tm(o||a)===null)continue;break}var n=Mn(a);n!==null&&(e.splice(t,3),t-=3,mf(n,{pending:!0,data:r,method:a.method,action:o},o,r))}}))}function Dn(e){function t(i){return qi(i,e)}Uo!==null&&qi(Uo,e),zo!==null&&qi(zo,e),Ho!==null&&qi(Ho,e),ll.forEach(t),il.forEach(t);for(var a=0;a<Ao.length;a++){var o=Ao[a];o.blockedOn===e&&(o.blockedOn=null)}for(;0<Ao.length&&(a=Ao[0],a.blockedOn===null);)lk(a),a.blockedOn===null&&Ao.shift();if(a=(e.ownerDocument||e).$$reactFormReplay,a!=null)for(o=0;o<a.length;o+=3){var r=a[o],n=a[o+1],s=r[Vt]||null;if(typeof n=="function")s||xy(a);else if(s){var l=null;if(n&&n.hasAttribute("formAction")){if(r=n,s=n[Vt]||null)l=s.formAction;else if(Tm(r)!==null)continue}else l=s.action;typeof l=="function"?a[o+1]=l:(a.splice(o,3),o-=3),xy(a)}}}function ik(){function e(n){n.canIntercept&&n.info==="react-transition"&&n.intercept({handler:function(){return new Promise(function(s){return r=s})},focusReset:"manual",scroll:"manual"})}function t(){r!==null&&(r(),r=null),o||setTimeout(a,20)}function a(){if(!o&&!navigation.transition){var n=navigation.currentEntry;n&&n.url!=null&&navigation.navigate(n.url,{state:n.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var o=!1,r=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(a,100),function(){o=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),r!==null&&(r(),r=null)}}}function Rm(e){this._internalRoot=e}Vu.prototype.render=Rm.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(I(409));var a=t.current,o=ra();rk(a,o,e,t,null,null)};Vu.prototype.unmount=Rm.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;rk(e.current,2,null,e,null,null),Hu(),t[Pn]=null}};function Vu(e){this._internalRoot=e}Vu.prototype.unstable_scheduleHydration=function(e){if(e){var t=qy();e={blockedOn:null,target:e,priority:t};for(var a=0;a<Ao.length&&t!==0&&t<Ao[a].priority;a++);Ao.splice(a,0,e),a===0&&lk(e)}};var Sy=Ly.version;if(Sy!=="19.2.4")throw Error(I(527,Sy,"19.2.4"));pe.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(I(188)):(e=Object.keys(e).join(","),Error(I(268,e)));return e=w0(t),e=e!==null?Ay(e):null,e=e===null?null:e.stateNode,e};var YI={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:V,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Es=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Es.isDisabled&&Es.supportsFiber))try{cl=Es.inject(YI),aa=Es}catch{}var Es;ju.createRoot=function(e,t){if(!Cy(e))throw Error(I(299));var a=!1,o="",r=$v,n=eb,s=tb;return t!=null&&(t.unstable_strictMode===!0&&(a=!0),t.identifierPrefix!==void 0&&(o=t.identifierPrefix),t.onUncaughtError!==void 0&&(r=t.onUncaughtError),t.onCaughtError!==void 0&&(n=t.onCaughtError),t.onRecoverableError!==void 0&&(s=t.onRecoverableError)),t=ak(e,1,!1,null,null,a,o,null,r,n,s,ik),e[Pn]=t.current,Lm(e),new Rm(t)};ju.hydrateRoot=function(e,t,a){if(!Cy(e))throw Error(I(299));var o=!1,r="",n=$v,s=eb,l=tb,i=null;return a!=null&&(a.unstable_strictMode===!0&&(o=!0),a.identifierPrefix!==void 0&&(r=a.identifierPrefix),a.onUncaughtError!==void 0&&(n=a.onUncaughtError),a.onCaughtError!==void 0&&(s=a.onCaughtError),a.onRecoverableError!==void 0&&(l=a.onRecoverableError),a.formState!==void 0&&(i=a.formState)),t=ak(e,1,!0,t,a??null,o,r,i,n,s,l,ik),t.context=ok(null),a=t.current,o=ra(),o=qf(o),r=Bo(o),r.callback=null,_o(a,r,o),a=o,t.current.lanes=a,fl(t,a),Fa(t),e[Pn]=t.current,Lm(e),new Vu(t)};ju.version="19.2.4"});var fk=Ba((eE,dk)=>{"use strict";function ck(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(ck)}catch(e){console.error(e)}}ck(),dk.exports=uk()});var yk=Ba(Wu=>{"use strict";var KI=Symbol.for("react.transitional.element"),ZI=Symbol.for("react.fragment");function gk(e,t,a){var o=null;if(a!==void 0&&(o=""+a),t.key!==void 0&&(o=""+t.key),"key"in t){a={};for(var r in t)r!=="key"&&(a[r]=t[r])}else a=t;return t=a.ref,{$$typeof:KI,type:e,key:o,ref:t!==void 0?t:null,props:a}}Wu.Fragment=ZI;Wu.jsx=gk;Wu.jsxs=gk});var ee=Ba((sE,vk)=>{"use strict";vk.exports=yk()});var We=R(Q(),1),WL=R(fk(),1);var Xu=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var Qu=R(Q(),1),Em=(0,Qu.createContext)(null);function Wo(){let e=(0,Qu.useContext)(Em);if(!e)throw new Error("\u672A\u53D6\u5F97\u706F\u5854\u76D8\u70B9\u8EAB\u4EFD");return e}var mk=R(Q(),1),xl=(0,mk.createContext)(null);var tt=R(Q(),1);var hk=R(Q(),1);function pk(e,t){if(typeof e=="function")return e(t);e!=null&&(e.current=t)}function Rr(...e){return t=>{let a=!1,o=e.map(r=>{let n=pk(r,t);return!a&&typeof n=="function"&&(a=!0),n});if(a)return()=>{for(let r=0;r<o.length;r++){let n=o[r];typeof n=="function"?n():pk(e[r],null)}}}}function Ta(...e){return hk.useCallback(Rr(...e),e)}var Yu=R(ee(),1),JI=Symbol.for("react.lazy"),Ku=tt[" use ".trim().toString()];function $I(e){return typeof e=="object"&&e!==null&&"then"in e}function bk(e){return e!=null&&typeof e=="object"&&"$$typeof"in e&&e.$$typeof===JI&&"_payload"in e&&$I(e._payload)}function ew(e){let t=tw(e),a=tt.forwardRef((o,r)=>{let{children:n,...s}=o;bk(n)&&typeof Ku=="function"&&(n=Ku(n._payload));let l=tt.Children.toArray(n),i=l.find(ow);if(i){let u=i.props.children,d=l.map(f=>f===i?tt.Children.count(u)>1?tt.Children.only(null):tt.isValidElement(u)?u.props.children:null:f);return(0,Yu.jsx)(t,{...s,ref:r,children:tt.isValidElement(u)?tt.cloneElement(u,void 0,d):null})}return(0,Yu.jsx)(t,{...s,ref:r,children:n})});return a.displayName=`${e}.Slot`,a}var Zu=ew("Slot");function tw(e){let t=tt.forwardRef((a,o)=>{let{children:r,...n}=a;if(bk(r)&&typeof Ku=="function"&&(r=Ku(r._payload)),tt.isValidElement(r)){let s=nw(r),l=rw(n,r.props);return r.type!==tt.Fragment&&(l.ref=o?Rr(o,s):s),tt.cloneElement(r,l)}return tt.Children.count(r)>1?tt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var aw=Symbol("radix.slottable");function ow(e){return tt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===aw}function rw(e,t){let a={...t};for(let o in t){let r=e[o],n=t[o];/^on[A-Z]/.test(o)?r&&n?a[o]=(...l)=>{let i=n(...l);return r(...l),i}:r&&(a[o]=r):o==="style"?a[o]={...r,...n}:o==="className"&&(a[o]=[r,n].filter(Boolean).join(" "))}return{...e,...a}}function nw(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}function kk(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=kk(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function xk(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=kk(e))&&(o&&(o+=" "),o+=t);return o}var Sk=e=>typeof e=="boolean"?`${e}`:e===0?"0":e,Lk=xk,Ju=(e,t)=>a=>{var o;if(t?.variants==null)return Lk(e,a?.class,a?.className);let{variants:r,defaultVariants:n}=t,s=Object.keys(r).map(u=>{let d=a?.[u],f=n?.[u];if(d===null)return null;let m=Sk(d)||Sk(f);return r[u][m]}),l=a&&Object.entries(a).reduce((u,d)=>{let[f,m]=d;return m===void 0||(u[f]=m),u},{}),i=t==null||(o=t.compoundVariants)===null||o===void 0?void 0:o.reduce((u,d)=>{let{class:f,className:m,...h}=d;return Object.entries(h).every(b=>{let[y,x]=b;return Array.isArray(x)?x.includes({...n,...l}[y]):{...n,...l}[y]===x})?[...u,f,m]:u},[]);return Lk(e,s,i,a?.class,a?.className)};function Ck(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=Ck(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Ik(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=Ck(e))&&(o&&(o+=" "),o+=t);return o}var sw=(e,t)=>{let a=new Array(e.length+t.length);for(let o=0;o<e.length;o++)a[o]=e[o];for(let o=0;o<t.length;o++)a[e.length+o]=t[o];return a},lw=(e,t)=>({classGroupId:e,validator:t}),Ek=(e=new Map,t=null,a)=>({nextPart:e,validators:t,classGroupId:a});var wk=[],iw="arbitrary..",uw=e=>{let t=dw(e),{conflictingClassGroups:a,conflictingClassGroupModifiers:o}=e;return{getClassGroupId:s=>{if(s.startsWith("[")&&s.endsWith("]"))return cw(s);let l=s.split("-"),i=l[0]===""&&l.length>1?1:0;return Ok(l,i,t)},getConflictingClassGroupIds:(s,l)=>{if(l){let i=o[s],u=a[s];return i?u?sw(u,i):i:u||wk}return a[s]||wk}}},Ok=(e,t,a)=>{if(e.length-t===0)return a.classGroupId;let r=e[t],n=a.nextPart.get(r);if(n){let u=Ok(e,t+1,n);if(u)return u}let s=a.validators;if(s===null)return;let l=t===0?e.join("-"):e.slice(t).join("-"),i=s.length;for(let u=0;u<i;u++){let d=s[u];if(d.validator(l))return d.classGroupId}},cw=e=>e.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let t=e.slice(1,-1),a=t.indexOf(":"),o=t.slice(0,a);return o?iw+o:void 0})(),dw=e=>{let{theme:t,classGroups:a}=e;return fw(a,t)},fw=(e,t)=>{let a=Ek();for(let o in e){let r=e[o];Pm(r,a,o,t)}return a},Pm=(e,t,a,o)=>{let r=e.length;for(let n=0;n<r;n++){let s=e[n];mw(s,t,a,o)}},mw=(e,t,a,o)=>{if(typeof e=="string"){pw(e,t,a);return}if(typeof e=="function"){hw(e,t,a,o);return}gw(e,t,a,o)},pw=(e,t,a)=>{let o=e===""?t:Dk(t,e);o.classGroupId=a},hw=(e,t,a,o)=>{if(yw(e)){Pm(e(o),t,a,o);return}t.validators===null&&(t.validators=[]),t.validators.push(lw(a,e))},gw=(e,t,a,o)=>{let r=Object.entries(e),n=r.length;for(let s=0;s<n;s++){let[l,i]=r[s];Pm(i,Dk(t,l),a,o)}},Dk=(e,t)=>{let a=e,o=t.split("-"),r=o.length;for(let n=0;n<r;n++){let s=o[n],l=a.nextPart.get(s);l||(l=Ek(),a.nextPart.set(s,l)),a=l}return a},yw=e=>"isThemeGetter"in e&&e.isThemeGetter===!0,vw=e=>{if(e<1)return{get:()=>{},set:()=>{}};let t=0,a=Object.create(null),o=Object.create(null),r=(n,s)=>{a[n]=s,t++,t>e&&(t=0,o=a,a=Object.create(null))};return{get(n){let s=a[n];if(s!==void 0)return s;if((s=o[n])!==void 0)return r(n,s),s},set(n,s){n in a?a[n]=s:r(n,s)}}};var bw=[],Ak=(e,t,a,o,r)=>({modifiers:e,hasImportantModifier:t,baseClassName:a,maybePostfixModifierPosition:o,isExternal:r}),kw=e=>{let{prefix:t,experimentalParseClassName:a}=e,o=r=>{let n=[],s=0,l=0,i=0,u,d=r.length;for(let y=0;y<d;y++){let x=r[y];if(s===0&&l===0){if(x===":"){n.push(r.slice(i,y)),i=y+1;continue}if(x==="/"){u=y;continue}}x==="["?s++:x==="]"?s--:x==="("?l++:x===")"&&l--}let f=n.length===0?r:r.slice(i),m=f,h=!1;f.endsWith("!")?(m=f.slice(0,-1),h=!0):f.startsWith("!")&&(m=f.slice(1),h=!0);let b=u&&u>i?u-i:void 0;return Ak(n,h,m,b)};if(t){let r=t+":",n=o;o=s=>s.startsWith(r)?n(s.slice(r.length)):Ak(bw,!1,s,void 0,!0)}if(a){let r=o;o=n=>a({className:n,parseClassName:r})}return o},xw=e=>{let t=new Map;return e.orderSensitiveModifiers.forEach((a,o)=>{t.set(a,1e6+o)}),a=>{let o=[],r=[];for(let n=0;n<a.length;n++){let s=a[n],l=s[0]==="[",i=t.has(s);l||i?(r.length>0&&(r.sort(),o.push(...r),r=[]),o.push(s)):r.push(s)}return r.length>0&&(r.sort(),o.push(...r)),o}},Sw=e=>({cache:vw(e.cacheSize),parseClassName:kw(e),sortModifiers:xw(e),...uw(e)}),Lw=/\s+/,Cw=(e,t)=>{let{parseClassName:a,getClassGroupId:o,getConflictingClassGroupIds:r,sortModifiers:n}=t,s=[],l=e.trim().split(Lw),i="";for(let u=l.length-1;u>=0;u-=1){let d=l[u],{isExternal:f,modifiers:m,hasImportantModifier:h,baseClassName:b,maybePostfixModifierPosition:y}=a(d);if(f){i=d+(i.length>0?" "+i:i);continue}let x=!!y,c=o(x?b.substring(0,y):b);if(!c){if(!x){i=d+(i.length>0?" "+i:i);continue}if(c=o(b),!c){i=d+(i.length>0?" "+i:i);continue}x=!1}let p=m.length===0?"":m.length===1?m[0]:n(m).join(":"),g=h?p+"!":p,k=g+c;if(s.indexOf(k)>-1)continue;s.push(k);let C=r(c,x);for(let w=0;w<C.length;++w){let S=C[w];s.push(g+S)}i=d+(i.length>0?" "+i:i)}return i},Iw=(...e)=>{let t=0,a,o,r="";for(;t<e.length;)(a=e[t++])&&(o=Pk(a))&&(r&&(r+=" "),r+=o);return r},Pk=e=>{if(typeof e=="string")return e;let t,a="";for(let o=0;o<e.length;o++)e[o]&&(t=Pk(e[o]))&&(a&&(a+=" "),a+=t);return a},ww=(e,...t)=>{let a,o,r,n,s=i=>{let u=t.reduce((d,f)=>f(d),e());return a=Sw(u),o=a.cache.get,r=a.cache.set,n=l,l(i)},l=i=>{let u=o(i);if(u)return u;let d=Cw(i,a);return r(i,d),d};return n=s,(...i)=>n(Iw(...i))},Aw=[],lt=e=>{let t=a=>a[e]||Aw;return t.isThemeGetter=!0,t},Mk=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,Bk=/^\((?:(\w[\w-]*):)?(.+)\)$/i,Tw=/^\d+\/\d+$/,Rw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,Ew=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Ow=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,Dw=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,Pw=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,zn=e=>Tw.test(e),$=e=>!!e&&!Number.isNaN(Number(e)),Yo=e=>!!e&&Number.isInteger(Number(e)),Om=e=>e.endsWith("%")&&$(e.slice(0,-1)),ho=e=>Rw.test(e),Mw=()=>!0,Bw=e=>Ew.test(e)&&!Ow.test(e),_k=()=>!1,_w=e=>Dw.test(e),qw=e=>Pw.test(e),Nw=e=>!M(e)&&!B(e),Uw=e=>Hn(e,Uk,_k),M=e=>Mk.test(e),Er=e=>Hn(e,zk,Bw),Dm=e=>Hn(e,Vw,$),Tk=e=>Hn(e,qk,_k),zw=e=>Hn(e,Nk,qw),$u=e=>Hn(e,Hk,_w),B=e=>Bk.test(e),Sl=e=>Fn(e,zk),Hw=e=>Fn(e,jw),Rk=e=>Fn(e,qk),Fw=e=>Fn(e,Uk),Gw=e=>Fn(e,Nk),ec=e=>Fn(e,Hk,!0),Hn=(e,t,a)=>{let o=Mk.exec(e);return o?o[1]?t(o[1]):a(o[2]):!1},Fn=(e,t,a=!1)=>{let o=Bk.exec(e);return o?o[1]?t(o[1]):a:!1},qk=e=>e==="position"||e==="percentage",Nk=e=>e==="image"||e==="url",Uk=e=>e==="length"||e==="size"||e==="bg-size",zk=e=>e==="length",Vw=e=>e==="number",jw=e=>e==="family-name",Hk=e=>e==="shadow";var Xw=()=>{let e=lt("color"),t=lt("font"),a=lt("text"),o=lt("font-weight"),r=lt("tracking"),n=lt("leading"),s=lt("breakpoint"),l=lt("container"),i=lt("spacing"),u=lt("radius"),d=lt("shadow"),f=lt("inset-shadow"),m=lt("text-shadow"),h=lt("drop-shadow"),b=lt("blur"),y=lt("perspective"),x=lt("aspect"),c=lt("ease"),p=lt("animate"),g=()=>["auto","avoid","all","avoid-page","page","left","right","column"],k=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],C=()=>[...k(),B,M],w=()=>["auto","hidden","clip","visible","scroll"],S=()=>["auto","contain","none"],L=()=>[B,M,i],E=()=>[zn,"full","auto",...L()],P=()=>[Yo,"none","subgrid",B,M],j=()=>["auto",{span:["full",Yo,B,M]},Yo,B,M],ne=()=>[Yo,"auto",B,M],q=()=>["auto","min","max","fr",B,M],H=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],K=()=>["start","end","center","stretch","center-safe","end-safe"],D=()=>["auto",...L()],ae=()=>[zn,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...L()],U=()=>[e,B,M],ue=()=>[...k(),Rk,Tk,{position:[B,M]}],Ae=()=>["no-repeat",{repeat:["","x","y","space","round"]}],be=()=>["auto","cover","contain",Fw,Uw,{size:[B,M]}],ge=()=>[Om,Sl,Er],se=()=>["","none","full",u,B,M],De=()=>["",$,Sl,Er],It=()=>["solid","dashed","dotted","double"],J=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],W=()=>[$,Om,Rk,Tk],Bt=()=>["","none",b,B,M],Et=()=>["none",$,B,M],yt=()=>["none",$,B,M],rt=()=>[$,B,M],Fe=()=>[zn,"full",...L()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[ho],breakpoint:[ho],color:[Mw],container:[ho],"drop-shadow":[ho],ease:["in","out","in-out"],font:[Nw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[ho],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[ho],shadow:[ho],spacing:["px",$],text:[ho],"text-shadow":[ho],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",zn,M,B,x]}],container:["container"],columns:[{columns:[$,M,B,l]}],"break-after":[{"break-after":g()}],"break-before":[{"break-before":g()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:C()}],overflow:[{overflow:w()}],"overflow-x":[{"overflow-x":w()}],"overflow-y":[{"overflow-y":w()}],overscroll:[{overscroll:S()}],"overscroll-x":[{"overscroll-x":S()}],"overscroll-y":[{"overscroll-y":S()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:E()}],"inset-x":[{"inset-x":E()}],"inset-y":[{"inset-y":E()}],start:[{start:E()}],end:[{end:E()}],top:[{top:E()}],right:[{right:E()}],bottom:[{bottom:E()}],left:[{left:E()}],visibility:["visible","invisible","collapse"],z:[{z:[Yo,"auto",B,M]}],basis:[{basis:[zn,"full","auto",l,...L()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[$,zn,"auto","initial","none",M]}],grow:[{grow:["",$,B,M]}],shrink:[{shrink:["",$,B,M]}],order:[{order:[Yo,"first","last","none",B,M]}],"grid-cols":[{"grid-cols":P()}],"col-start-end":[{col:j()}],"col-start":[{"col-start":ne()}],"col-end":[{"col-end":ne()}],"grid-rows":[{"grid-rows":P()}],"row-start-end":[{row:j()}],"row-start":[{"row-start":ne()}],"row-end":[{"row-end":ne()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":q()}],"auto-rows":[{"auto-rows":q()}],gap:[{gap:L()}],"gap-x":[{"gap-x":L()}],"gap-y":[{"gap-y":L()}],"justify-content":[{justify:[...H(),"normal"]}],"justify-items":[{"justify-items":[...K(),"normal"]}],"justify-self":[{"justify-self":["auto",...K()]}],"align-content":[{content:["normal",...H()]}],"align-items":[{items:[...K(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...K(),{baseline:["","last"]}]}],"place-content":[{"place-content":H()}],"place-items":[{"place-items":[...K(),"baseline"]}],"place-self":[{"place-self":["auto",...K()]}],p:[{p:L()}],px:[{px:L()}],py:[{py:L()}],ps:[{ps:L()}],pe:[{pe:L()}],pt:[{pt:L()}],pr:[{pr:L()}],pb:[{pb:L()}],pl:[{pl:L()}],m:[{m:D()}],mx:[{mx:D()}],my:[{my:D()}],ms:[{ms:D()}],me:[{me:D()}],mt:[{mt:D()}],mr:[{mr:D()}],mb:[{mb:D()}],ml:[{ml:D()}],"space-x":[{"space-x":L()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":L()}],"space-y-reverse":["space-y-reverse"],size:[{size:ae()}],w:[{w:[l,"screen",...ae()]}],"min-w":[{"min-w":[l,"screen","none",...ae()]}],"max-w":[{"max-w":[l,"screen","none","prose",{screen:[s]},...ae()]}],h:[{h:["screen","lh",...ae()]}],"min-h":[{"min-h":["screen","lh","none",...ae()]}],"max-h":[{"max-h":["screen","lh",...ae()]}],"font-size":[{text:["base",a,Sl,Er]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[o,B,Dm]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",Om,M]}],"font-family":[{font:[Hw,M,t]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[r,B,M]}],"line-clamp":[{"line-clamp":[$,"none",B,Dm]}],leading:[{leading:[n,...L()]}],"list-image":[{"list-image":["none",B,M]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",B,M]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:U()}],"text-color":[{text:U()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...It(),"wavy"]}],"text-decoration-thickness":[{decoration:[$,"from-font","auto",B,Er]}],"text-decoration-color":[{decoration:U()}],"underline-offset":[{"underline-offset":[$,"auto",B,M]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:L()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",B,M]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",B,M]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:ue()}],"bg-repeat":[{bg:Ae()}],"bg-size":[{bg:be()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},Yo,B,M],radial:["",B,M],conic:[Yo,B,M]},Gw,zw]}],"bg-color":[{bg:U()}],"gradient-from-pos":[{from:ge()}],"gradient-via-pos":[{via:ge()}],"gradient-to-pos":[{to:ge()}],"gradient-from":[{from:U()}],"gradient-via":[{via:U()}],"gradient-to":[{to:U()}],rounded:[{rounded:se()}],"rounded-s":[{"rounded-s":se()}],"rounded-e":[{"rounded-e":se()}],"rounded-t":[{"rounded-t":se()}],"rounded-r":[{"rounded-r":se()}],"rounded-b":[{"rounded-b":se()}],"rounded-l":[{"rounded-l":se()}],"rounded-ss":[{"rounded-ss":se()}],"rounded-se":[{"rounded-se":se()}],"rounded-ee":[{"rounded-ee":se()}],"rounded-es":[{"rounded-es":se()}],"rounded-tl":[{"rounded-tl":se()}],"rounded-tr":[{"rounded-tr":se()}],"rounded-br":[{"rounded-br":se()}],"rounded-bl":[{"rounded-bl":se()}],"border-w":[{border:De()}],"border-w-x":[{"border-x":De()}],"border-w-y":[{"border-y":De()}],"border-w-s":[{"border-s":De()}],"border-w-e":[{"border-e":De()}],"border-w-t":[{"border-t":De()}],"border-w-r":[{"border-r":De()}],"border-w-b":[{"border-b":De()}],"border-w-l":[{"border-l":De()}],"divide-x":[{"divide-x":De()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":De()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...It(),"hidden","none"]}],"divide-style":[{divide:[...It(),"hidden","none"]}],"border-color":[{border:U()}],"border-color-x":[{"border-x":U()}],"border-color-y":[{"border-y":U()}],"border-color-s":[{"border-s":U()}],"border-color-e":[{"border-e":U()}],"border-color-t":[{"border-t":U()}],"border-color-r":[{"border-r":U()}],"border-color-b":[{"border-b":U()}],"border-color-l":[{"border-l":U()}],"divide-color":[{divide:U()}],"outline-style":[{outline:[...It(),"none","hidden"]}],"outline-offset":[{"outline-offset":[$,B,M]}],"outline-w":[{outline:["",$,Sl,Er]}],"outline-color":[{outline:U()}],shadow:[{shadow:["","none",d,ec,$u]}],"shadow-color":[{shadow:U()}],"inset-shadow":[{"inset-shadow":["none",f,ec,$u]}],"inset-shadow-color":[{"inset-shadow":U()}],"ring-w":[{ring:De()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:U()}],"ring-offset-w":[{"ring-offset":[$,Er]}],"ring-offset-color":[{"ring-offset":U()}],"inset-ring-w":[{"inset-ring":De()}],"inset-ring-color":[{"inset-ring":U()}],"text-shadow":[{"text-shadow":["none",m,ec,$u]}],"text-shadow-color":[{"text-shadow":U()}],opacity:[{opacity:[$,B,M]}],"mix-blend":[{"mix-blend":[...J(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":J()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[$]}],"mask-image-linear-from-pos":[{"mask-linear-from":W()}],"mask-image-linear-to-pos":[{"mask-linear-to":W()}],"mask-image-linear-from-color":[{"mask-linear-from":U()}],"mask-image-linear-to-color":[{"mask-linear-to":U()}],"mask-image-t-from-pos":[{"mask-t-from":W()}],"mask-image-t-to-pos":[{"mask-t-to":W()}],"mask-image-t-from-color":[{"mask-t-from":U()}],"mask-image-t-to-color":[{"mask-t-to":U()}],"mask-image-r-from-pos":[{"mask-r-from":W()}],"mask-image-r-to-pos":[{"mask-r-to":W()}],"mask-image-r-from-color":[{"mask-r-from":U()}],"mask-image-r-to-color":[{"mask-r-to":U()}],"mask-image-b-from-pos":[{"mask-b-from":W()}],"mask-image-b-to-pos":[{"mask-b-to":W()}],"mask-image-b-from-color":[{"mask-b-from":U()}],"mask-image-b-to-color":[{"mask-b-to":U()}],"mask-image-l-from-pos":[{"mask-l-from":W()}],"mask-image-l-to-pos":[{"mask-l-to":W()}],"mask-image-l-from-color":[{"mask-l-from":U()}],"mask-image-l-to-color":[{"mask-l-to":U()}],"mask-image-x-from-pos":[{"mask-x-from":W()}],"mask-image-x-to-pos":[{"mask-x-to":W()}],"mask-image-x-from-color":[{"mask-x-from":U()}],"mask-image-x-to-color":[{"mask-x-to":U()}],"mask-image-y-from-pos":[{"mask-y-from":W()}],"mask-image-y-to-pos":[{"mask-y-to":W()}],"mask-image-y-from-color":[{"mask-y-from":U()}],"mask-image-y-to-color":[{"mask-y-to":U()}],"mask-image-radial":[{"mask-radial":[B,M]}],"mask-image-radial-from-pos":[{"mask-radial-from":W()}],"mask-image-radial-to-pos":[{"mask-radial-to":W()}],"mask-image-radial-from-color":[{"mask-radial-from":U()}],"mask-image-radial-to-color":[{"mask-radial-to":U()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":k()}],"mask-image-conic-pos":[{"mask-conic":[$]}],"mask-image-conic-from-pos":[{"mask-conic-from":W()}],"mask-image-conic-to-pos":[{"mask-conic-to":W()}],"mask-image-conic-from-color":[{"mask-conic-from":U()}],"mask-image-conic-to-color":[{"mask-conic-to":U()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:ue()}],"mask-repeat":[{mask:Ae()}],"mask-size":[{mask:be()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",B,M]}],filter:[{filter:["","none",B,M]}],blur:[{blur:Bt()}],brightness:[{brightness:[$,B,M]}],contrast:[{contrast:[$,B,M]}],"drop-shadow":[{"drop-shadow":["","none",h,ec,$u]}],"drop-shadow-color":[{"drop-shadow":U()}],grayscale:[{grayscale:["",$,B,M]}],"hue-rotate":[{"hue-rotate":[$,B,M]}],invert:[{invert:["",$,B,M]}],saturate:[{saturate:[$,B,M]}],sepia:[{sepia:["",$,B,M]}],"backdrop-filter":[{"backdrop-filter":["","none",B,M]}],"backdrop-blur":[{"backdrop-blur":Bt()}],"backdrop-brightness":[{"backdrop-brightness":[$,B,M]}],"backdrop-contrast":[{"backdrop-contrast":[$,B,M]}],"backdrop-grayscale":[{"backdrop-grayscale":["",$,B,M]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[$,B,M]}],"backdrop-invert":[{"backdrop-invert":["",$,B,M]}],"backdrop-opacity":[{"backdrop-opacity":[$,B,M]}],"backdrop-saturate":[{"backdrop-saturate":[$,B,M]}],"backdrop-sepia":[{"backdrop-sepia":["",$,B,M]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":L()}],"border-spacing-x":[{"border-spacing-x":L()}],"border-spacing-y":[{"border-spacing-y":L()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",B,M]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[$,"initial",B,M]}],ease:[{ease:["linear","initial",c,B,M]}],delay:[{delay:[$,B,M]}],animate:[{animate:["none",p,B,M]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[y,B,M]}],"perspective-origin":[{"perspective-origin":C()}],rotate:[{rotate:Et()}],"rotate-x":[{"rotate-x":Et()}],"rotate-y":[{"rotate-y":Et()}],"rotate-z":[{"rotate-z":Et()}],scale:[{scale:yt()}],"scale-x":[{"scale-x":yt()}],"scale-y":[{"scale-y":yt()}],"scale-z":[{"scale-z":yt()}],"scale-3d":["scale-3d"],skew:[{skew:rt()}],"skew-x":[{"skew-x":rt()}],"skew-y":[{"skew-y":rt()}],transform:[{transform:[B,M,"","none","gpu","cpu"]}],"transform-origin":[{origin:C()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Fe()}],"translate-x":[{"translate-x":Fe()}],"translate-y":[{"translate-y":Fe()}],"translate-z":[{"translate-z":Fe()}],"translate-none":["translate-none"],accent:[{accent:U()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:U()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",B,M]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":L()}],"scroll-mx":[{"scroll-mx":L()}],"scroll-my":[{"scroll-my":L()}],"scroll-ms":[{"scroll-ms":L()}],"scroll-me":[{"scroll-me":L()}],"scroll-mt":[{"scroll-mt":L()}],"scroll-mr":[{"scroll-mr":L()}],"scroll-mb":[{"scroll-mb":L()}],"scroll-ml":[{"scroll-ml":L()}],"scroll-p":[{"scroll-p":L()}],"scroll-px":[{"scroll-px":L()}],"scroll-py":[{"scroll-py":L()}],"scroll-ps":[{"scroll-ps":L()}],"scroll-pe":[{"scroll-pe":L()}],"scroll-pt":[{"scroll-pt":L()}],"scroll-pr":[{"scroll-pr":L()}],"scroll-pb":[{"scroll-pb":L()}],"scroll-pl":[{"scroll-pl":L()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",B,M]}],fill:[{fill:["none",...U()]}],"stroke-w":[{stroke:[$,Sl,Er,Dm]}],stroke:[{stroke:["none",...U()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}};var Fk=ww(Xw);function at(...e){return Fk(Ik(e))}var Gk=R(ee(),1),Qw=Ju("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Z({className:e,variant:t,size:a,asChild:o=!1,...r}){return(0,Gk.jsx)(o?Zu:"button",{"data-slot":"button",className:at(Qw({variant:t,size:a,className:e})),...r})}var Vk=R(ee(),1);function Ra({className:e,type:t,...a}){return(0,Vk.jsx)("input",{type:t,"data-slot":"input",className:at("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",e),...a})}function Ll(e,t){return function(){return e.apply(t,arguments)}}var{toString:Ww}=Object.prototype,{getPrototypeOf:Gn}=Object,{iterator:Il,toStringTag:Qk}=Symbol,ac=(({hasOwnProperty:e})=>(t,a)=>e.call(t,a))(Object.prototype),Cl=(e,t)=>{let a=e,o=[];for(;a!=null&&a!==Object.prototype;){if(o.indexOf(a)!==-1)return!1;if(o.push(a),ac(a,t))return!0;a=Gn(a)}return!1},Yw=(e,t)=>e!=null&&Cl(e,t)?e[t]:void 0,Bm=(e=>t=>{let a=Ww.call(t);return e[a]||(e[a]=a.slice(8,-1).toLowerCase())})(Object.create(null)),ka=e=>(e=e.toLowerCase(),t=>Bm(t)===e),oc=e=>t=>typeof t===e,{isArray:Dr}=Array,Pr=oc("undefined");function Vn(e){return e!==null&&!Pr(e)&&e.constructor!==null&&!Pr(e.constructor)&&Xt(e.constructor.isBuffer)&&e.constructor.isBuffer(e)}var Wk=ka("ArrayBuffer");function Kw(e){let t;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?t=ArrayBuffer.isView(e):t=e&&e.buffer&&Wk(e.buffer),t}var Zw=oc("string"),Xt=oc("function"),Yk=oc("number"),jn=e=>e!==null&&typeof e=="object",Jw=e=>e===!0||e===!1,tc=e=>{if(!jn(e))return!1;let t=Gn(e);return(t===null||t===Object.prototype||Gn(t)===null)&&!Cl(e,Qk)&&!Cl(e,Il)},$w=e=>{if(!jn(e)||Vn(e))return!1;try{return Object.keys(e).length===0&&Object.getPrototypeOf(e)===Object.prototype}catch{return!1}},eA=ka("Date"),tA=ka("File"),aA=e=>!!(e&&typeof e.uri<"u"),oA=e=>e&&typeof e.getParts<"u",rA=ka("Blob"),nA=ka("FileList"),sA=ka("Set"),lA=e=>jn(e)&&Xt(e.pipe);function iA(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var jk=iA(),Xk=typeof jk.FormData<"u"?jk.FormData:void 0,uA=e=>{if(!e)return!1;if(Xk&&e instanceof Xk)return!0;let t=Gn(e);if(!t||t===Object.prototype||!Xt(e.append))return!1;let a=Bm(e);return a==="formdata"||a==="object"&&Xt(e.toString)&&e.toString()==="[object FormData]"},cA=ka("URLSearchParams"),[dA,fA,mA,pA]=["ReadableStream","Request","Response","Headers"].map(ka),hA=e=>e.trim?e.trim():e.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function wl(e,t,{allOwnKeys:a=!1}={}){if(e===null||typeof e>"u")return;let o,r;if(typeof e!="object"&&(e=[e]),Dr(e))for(o=0,r=e.length;o<r;o++)t.call(null,e[o],o,e);else{if(Vn(e))return;let n=a?Object.getOwnPropertyNames(e):Object.keys(e),s=n.length,l;for(o=0;o<s;o++)l=n[o],t.call(null,e[l],l,e)}}function Kk(e,t){if(Vn(e))return null;t=t.toLowerCase();let a=Object.keys(e),o=a.length,r;for(;o-- >0;)if(r=a[o],t===r.toLowerCase())return r;return null}var Or=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,Zk=e=>!Pr(e)&&e!==Or;function Mm(...e){let{caseless:t,skipUndefined:a}=Zk(this)&&this||{},o={},r=(n,s)=>{if(s==="__proto__"||s==="constructor"||s==="prototype")return;let l=t&&typeof s=="string"&&Kk(o,s)||s,i=ac(o,l)?o[l]:void 0;tc(i)&&tc(n)?o[l]=Mm(i,n):tc(n)?o[l]=Mm({},n):Dr(n)?o[l]=n.slice():(!a||!Pr(n))&&(o[l]=n)};for(let n=0,s=e.length;n<s;n++){let l=e[n];if(!l||Vn(l)||(wl(l,r),typeof l!="object"||Dr(l)))continue;let i=Object.getOwnPropertySymbols(l);for(let u=0;u<i.length;u++){let d=i[u];AA.call(l,d)&&r(l[d],d)}}return o}var gA=(e,t,a,{allOwnKeys:o}={})=>(wl(t,(r,n)=>{a&&Xt(r)?Object.defineProperty(e,n,{__proto__:null,value:Ll(r,a),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(e,n,{__proto__:null,value:r,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:o}),e),yA=e=>(e.charCodeAt(0)===65279&&(e=e.slice(1)),e),vA=(e,t,a,o)=>{e.prototype=Object.create(t.prototype,o),Object.defineProperty(e.prototype,"constructor",{__proto__:null,value:e,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(e,"super",{__proto__:null,value:t.prototype}),a&&Object.assign(e.prototype,a)},bA=(e,t,a,o)=>{let r,n,s,l={};if(t=t||{},e==null)return t;do{for(r=Object.getOwnPropertyNames(e),n=r.length;n-- >0;)s=r[n],(!o||o(s,e,t))&&!l[s]&&(t[s]=e[s],l[s]=!0);e=a!==!1&&Gn(e)}while(e&&(!a||a(e,t))&&e!==Object.prototype);return t},kA=(e,t,a)=>{e=String(e),(a===void 0||a>e.length)&&(a=e.length),a-=t.length;let o=e.indexOf(t,a);return o!==-1&&o===a},xA=e=>{if(!e)return null;if(Dr(e))return e;let t=e.length;if(!Yk(t))return null;let a=new Array(t);for(;t-- >0;)a[t]=e[t];return a},SA=(e=>t=>e&&t instanceof e)(typeof Uint8Array<"u"&&Gn(Uint8Array)),LA=(e,t)=>{let o=(e&&e[Il]).call(e),r;for(;(r=o.next())&&!r.done;){let n=r.value;t.call(e,n[0],n[1])}},CA=(e,t)=>{let a,o=[];for(;(a=e.exec(t))!==null;)o.push(a);return o},IA=ka("HTMLFormElement"),wA=e=>e.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(a,o,r){return o.toUpperCase()+r}),{propertyIsEnumerable:AA}=Object.prototype,TA=ka("RegExp"),Jk=(e,t)=>{let a=Object.getOwnPropertyDescriptors(e),o={};wl(a,(r,n)=>{let s;(s=t(r,n,e))!==!1&&(o[n]=s||r)}),Object.defineProperties(e,o)},RA=e=>{Jk(e,(t,a)=>{if(Xt(e)&&["arguments","caller","callee"].includes(a))return!1;let o=e[a];if(Xt(o)){if(t.enumerable=!1,"writable"in t){t.writable=!1;return}t.set||(t.set=()=>{throw Error("Can not rewrite read-only method '"+a+"'")})}})},EA=(e,t)=>{let a={},o=r=>{r.forEach(n=>{a[n]=!0})};return Dr(e)?o(e):o(String(e).split(t)),a},OA=()=>{},DA=(e,t)=>e!=null&&Number.isFinite(e=+e)?e:t;function PA(e){return!!(e&&Xt(e.append)&&e[Qk]==="FormData"&&e[Il])}var MA=e=>{let t=new WeakSet,a=o=>{if(jn(o)){if(t.has(o))return;if(Vn(o))return o;if(!("toJSON"in o)){t.add(o);let r;if(sA(o)){r=[];for(let n of o){let s=a(n);!Pr(s)&&r.push(s)}}else r=Dr(o)?[]:{},wl(o,(n,s)=>{let l=a(n);!Pr(l)&&(r[s]=l)});return t.delete(o),r}}return o};return a(e)},BA=ka("AsyncFunction"),_A=e=>e&&(jn(e)||Xt(e))&&Xt(e.then)&&Xt(e.catch),$k=((e,t)=>e?setImmediate:t?((a,o)=>(Or.addEventListener("message",({source:r,data:n})=>{r===Or&&n===a&&o.length&&o.shift()()},!1),r=>{o.push(r),Or.postMessage(a,"*")}))(`axios@${Math.random()}`,[]):a=>setTimeout(a))(typeof setImmediate=="function",Xt(Or.postMessage)),qA=typeof queueMicrotask<"u"?queueMicrotask.bind(Or):typeof process<"u"&&process.nextTick||$k,ex=e=>e!=null&&Xt(e[Il]),NA=e=>e!=null&&Cl(e,Il)&&ex(e),v={isArray:Dr,isArrayBuffer:Wk,isBuffer:Vn,isFormData:uA,isArrayBufferView:Kw,isString:Zw,isNumber:Yk,isBoolean:Jw,isObject:jn,isPlainObject:tc,isEmptyObject:$w,isReadableStream:dA,isRequest:fA,isResponse:mA,isHeaders:pA,isUndefined:Pr,isDate:eA,isFile:tA,isReactNativeBlob:aA,isReactNative:oA,isBlob:rA,isRegExp:TA,isFunction:Xt,isStream:lA,isURLSearchParams:cA,isTypedArray:SA,isFileList:nA,forEach:wl,merge:Mm,extend:gA,trim:hA,stripBOM:yA,inherits:vA,toFlatObject:bA,kindOf:Bm,kindOfTest:ka,endsWith:kA,toArray:xA,forEachEntry:LA,matchAll:CA,isHTMLForm:IA,hasOwnProperty:ac,hasOwnProp:ac,hasOwnInPrototypeChain:Cl,getSafeProp:Yw,reduceDescriptors:Jk,freezeMethods:RA,toObjectSet:EA,toCamelCase:wA,noop:OA,toFiniteNumber:DA,findKey:Kk,global:Or,isContextDefined:Zk,isSpecCompliantForm:PA,toJSONObject:MA,isAsyncFn:BA,isThenable:_A,setImmediate:$k,asap:qA,isIterable:ex,isSafeIterable:NA};var UA=v.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),tx=e=>{let t={},a,o,r;return e&&e.split(`
`).forEach(function(s){r=s.indexOf(":"),a=s.substring(0,r).trim().toLowerCase(),o=s.substring(r+1).trim();let l=v.hasOwnProp(t,a);!a||l&&v.hasOwnProp(UA,a)||(a==="set-cookie"?l?t[a].push(o):t[a]=[o]:t[a]=l?t[a]+", "+o:o)}),t};function zA(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}var HA=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),FA=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function _m(e,t){return v.isArray(e)?e.map(a=>_m(a,t)):zA(String(e).replace(t,""))}var ax=e=>_m(e,HA),GA=e=>_m(e,FA);function rc(e){let t=Object.create(null);return v.forEach(e.toJSON(),(a,o)=>{t[o]=GA(a)}),t}var ox=Symbol("internals");function Al(e){return e&&String(e).trim().toLowerCase()}function nc(e){return e===!1||e==null?e:v.isArray(e)?e.map(nc):ax(String(e))}function VA(e){let t=Object.create(null),a=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,o;for(;o=a.exec(e);)t[o[1]]=o[2];return t}var jA=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function qm(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}function XA(e){let t=e.length-1;if(t<1||e.charCodeAt(0)!==34||e.charCodeAt(t)!==34)return e;let a="";for(let o=1;o<t;o++){let r=e.charCodeAt(o);if(r===34||r===92&&(o+=1,o>=t))return e;a+=e[o]}return a}function QA(e){let t=Object.create(null),a=String(e),o=0,r=!1,n=!1;function s(l){let i=qm(a.slice(o,l)),u=i.indexOf("=");if(u<1)return;let d=qm(i.slice(0,u));if(!jA.test(d))return;let f=d.toLowerCase();if(f==="__proto__"||f==="constructor"||f==="prototype")return;let m=qm(i.slice(u+1));t[f]=XA(m)}for(let l=0;l<a.length;l++){let i=a.charCodeAt(l);r?n?n=!1:i===92?n=!0:i===34&&(r=!1):i===34?r=!0:(i===44||i===59)&&(s(l),o=l+1)}return s(a.length),t}var WA=e=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(e.trim());function Nm(e,t,a,o,r){if(v.isFunction(o))return o.call(this,t,a);if(r&&(t=a),!!v.isString(t)){if(v.isString(o))return t.indexOf(o)!==-1;if(v.isRegExp(o))return o.test(t)}}function YA(e){return e.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(t,a,o)=>a.toUpperCase()+o)}function KA(e,t){let a=v.toCamelCase(" "+t);["get","set","has"].forEach(o=>{Object.defineProperty(e,o+a,{__proto__:null,value:function(r,n,s){return this[o].call(this,t,r,n,s)},configurable:!0})})}var Xn=class{constructor(t){t&&this.set(t)}set(t,a,o){let r=this;function n(l,i,u){let d=Al(i);if(!d)return;let f=v.findKey(r,d);(!f||r[f]===void 0||u===!0||u===void 0&&r[f]!==!1)&&(r[f||i]=nc(l))}let s=(l,i)=>v.forEach(l,(u,d)=>n(u,d,i));if(v.isPlainObject(t)||t instanceof this.constructor)s(t,a);else if(v.isString(t)&&(t=t.trim())&&!WA(t))s(tx(t),a);else if(v.isObject(t)&&v.isSafeIterable(t)){let l=Object.create(null),i,u;for(let d of t){if(!v.isArray(d))throw new TypeError("Object iterator must return a key-value pair");u=d[0],v.hasOwnProp(l,u)?(i=l[u],l[u]=v.isArray(i)?[...i,d[1]]:[i,d[1]]):l[u]=d[1]}s(l,a)}else t!=null&&n(a,t,o);return this}get(t,a){if(t=Al(t),t){let o=v.findKey(this,t);if(o){let r=this[o];if(!a)return r;if(a===!0)return VA(r);if(v.isFunction(a))return a.call(this,r,o);if(v.isRegExp(a))return a.exec(r);throw new TypeError("parser must be boolean|regexp|function")}}}has(t,a){if(t=Al(t),t){let o=v.findKey(this,t);return!!(o&&this[o]!==void 0&&(!a||Nm(this,this[o],o,a)))}return!1}delete(t,a){let o=this,r=!1;function n(s){if(s=Al(s),s){let l=v.findKey(o,s);l&&(!a||Nm(o,o[l],l,a))&&(delete o[l],r=!0)}}return v.isArray(t)?t.forEach(n):n(t),r}clear(t){let a=Object.keys(this),o=a.length,r=!1;for(;o--;){let n=a[o];(!t||Nm(this,this[n],n,t,!0))&&(delete this[n],r=!0)}return r}normalize(t){let a=this,o={};return v.forEach(this,(r,n)=>{let s=v.findKey(o,n);if(s){a[s]=nc(r),delete a[n];return}let l=t?YA(n):String(n).trim();l!==n&&delete a[n],a[l]=nc(r),o[l]=!0}),this}concat(...t){return this.constructor.concat(this,...t)}toJSON(t){let a=Object.create(null);return v.forEach(this,(o,r)=>{o!=null&&o!==!1&&(a[r]=t&&v.isArray(o)?o.join(", "):o)}),a}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([t,a])=>t+": "+a).join(`
`)}getSetCookie(){let t=this.get("set-cookie");return v.isArray(t)?t:t==null||t===!1?[]:[t]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(t){return t instanceof this?t:new this(t)}static parseParameters(t){return QA(t)}static concat(t,...a){let o=new this(t);return a.forEach(r=>o.set(r)),o}static accessor(t){let o=(this[ox]=this[ox]={accessors:{}}).accessors,r=this.prototype;function n(s){let l=Al(s);o[l]||(KA(r,s),o[l]=!0)}return v.isArray(t)?t.forEach(n):n(t),this}};Xn.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);v.reduceDescriptors(Xn.prototype,({value:e},t)=>{let a=t[0].toUpperCase()+t.slice(1);return{get:()=>e,set(o){this[a]=o}}});v.freezeMethods(Xn);var je=Xn;var Tl="[REDACTED ****]";function ZA(e){if(v.hasOwnProp(e,"toJSON"))return!0;let t=Object.getPrototypeOf(e);for(;t&&t!==Object.prototype;){if(v.hasOwnProp(t,"toJSON"))return!0;t=Object.getPrototypeOf(t)}return!1}function JA(e,t){let a=new Set(t.map(n=>String(n).toLowerCase())),o=[],r=n=>{if(n===null||typeof n!="object"||v.isBuffer(n))return n;if(o.indexOf(n)!==-1)return;n instanceof je&&(n=n.toJSON()),o.push(n);let s;if(v.isArray(n))s=[],n.forEach((l,i)=>{let u=r(l);v.isUndefined(u)||(s[i]=u)});else{if(!v.isPlainObject(n)&&ZA(n))return o.pop(),n;s=Object.create(null);for(let[l,i]of Object.entries(n)){let u=a.has(l.toLowerCase())?Tl:r(i);v.isUndefined(u)||(s[l]=u)}}return o.pop(),s};return r(e)}function rx(e){try{return String(e)}catch{return""}}function $A(e){return e.errors.map(a=>{try{return a&&a.message?rx(a.message):rx(a)}catch{return""}}).filter(Boolean).join("; ")||e.name||"AggregateError"}var Ct=class e extends Error{static from(t,a,o,r,n,s){let l=t.message;!l&&v.isArray(t.errors)&&t.errors.length&&(l=$A(t));let i=new e(l,a||t.code,o,r,n);return Object.defineProperty(i,"cause",{__proto__:null,value:t,writable:!0,enumerable:!1,configurable:!0}),i.name=t.name,t.status!=null&&i.status==null&&(i.status=t.status),s&&Object.assign(i,s),i}constructor(t,a,o,r,n){super(t),Object.defineProperty(this,"message",{__proto__:null,value:t,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,a&&(this.code=a),o&&(this.config=o),r&&(this.request=r),n&&(this.response=n,this.status=n.status)}toJSON(){let t=this.config,a=t&&v.hasOwnProp(t,"redact")?t.redact:void 0,o=v.isArray(a)&&a.length>0?JA(t,a):v.toJSONObject(t);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:o,code:this.code,status:this.status}}};Ct.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";Ct.ERR_BAD_OPTION="ERR_BAD_OPTION";Ct.ECONNABORTED="ECONNABORTED";Ct.ETIMEDOUT="ETIMEDOUT";Ct.ECONNREFUSED="ECONNREFUSED";Ct.ERR_NETWORK="ERR_NETWORK";Ct.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";Ct.ERR_DEPRECATED="ERR_DEPRECATED";Ct.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";Ct.ERR_BAD_REQUEST="ERR_BAD_REQUEST";Ct.ERR_CANCELED="ERR_CANCELED";Ct.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";Ct.ERR_INVALID_URL="ERR_INVALID_URL";Ct.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var O=Ct;var Ko=null;var Hm=100;function zm(e){return v.isPlainObject(e)||v.isArray(e)}function nx(e){return v.endsWith(e,"[]")?e.slice(0,-2):e}function Um(e,t,a){return e?e.concat(t).map(function(r,n){return r=nx(r),!a&&n?"["+r+"]":r}).join(a?".":""):t}function eT(e){return v.isArray(e)&&!e.some(zm)}var tT=v.toFlatObject(v,{},null,function(t){return/^is[A-Z]/.test(t)});function aT(e,t,a){if(!v.isObject(e))throw new TypeError("target must be an object");t=t||new(Ko||FormData),a=v.toFlatObject(a,{metaTokens:!0,dots:!1,indexes:!1},!1,function(p,g){return!v.isUndefined(g[p])});let o=a.metaTokens,r=a.visitor||b,n=a.dots,s=a.indexes,l=a.Blob||typeof Blob<"u"&&Blob,i=a.maxDepth===void 0?Hm:a.maxDepth,u=l&&v.isSpecCompliantForm(t),d=[];if(!v.isFunction(r))throw new TypeError("visitor must be a function");function f(c){if(c===null)return"";if(v.isDate(c))return c.toISOString();if(v.isBoolean(c))return c.toString();if(!u&&v.isBlob(c))throw new O("Blob is not supported. Use a Buffer instead.");if(v.isArrayBuffer(c)||v.isTypedArray(c)){if(u&&typeof l=="function")return new l([c]);if(Ko&&Ko.isBufferAvailable())return Ko.from(c);throw new O("Blob is not supported. Use a Buffer instead.",O.ERR_NOT_SUPPORT)}return c}function m(c){if(c>i)throw new O("Object is too deeply nested ("+c+" levels). Max depth: "+i,O.ERR_FORM_DATA_DEPTH_EXCEEDED)}function h(c,p){if(i===1/0)return JSON.stringify(c);let g=[];return JSON.stringify(c,function(C,w){if(!v.isObject(w))return w;for(;g.length&&g[g.length-1]!==this;)g.pop();return g.push(w),m(p+g.length-1),w})}function b(c,p,g){let k=c;if(v.isReactNative(t)&&v.isReactNativeBlob(c))return t.append(Um(g,p,n),f(c)),!1;if(c&&!g&&typeof c=="object"){if(v.endsWith(p,"{}"))p=o?p:p.slice(0,-2),c=h(c,1);else if(v.isArray(c)&&eT(c)||(v.isFileList(c)||v.endsWith(p,"[]"))&&(k=v.toArray(c)))return p=nx(p),k.forEach(function(w,S){!(v.isUndefined(w)||w===null)&&t.append(s===!0?Um([p],S,n):s===null?p:p+"[]",f(w))}),!1}return zm(c)?!0:(t.append(Um(g,p,n),f(c)),!1)}let y=Object.assign(tT,{defaultVisitor:b,convertValue:f,isVisitable:zm});function x(c,p,g=0){if(!v.isUndefined(c)){if(m(g),d.indexOf(c)!==-1)throw new Error("Circular reference detected in "+p.join("."));d.push(c),v.forEach(c,function(C,w){(!(v.isUndefined(C)||C===null)&&r.call(t,C,v.isString(w)?w.trim():w,p,y))===!0&&x(C,p?p.concat(w):[w],g+1)}),d.pop()}}if(!v.isObject(e))throw new TypeError("data must be an object");return x(e),t}var Zo=aT;function sx(e){let t={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(e).replace(/[!'()~]|%20/g,function(o){return t[o]})}function lx(e,t){this._pairs=[],e&&Zo(e,this,t)}var ix=lx.prototype;ix.append=function(t,a){this._pairs.push([t,a])};ix.toString=function(t){let a=t?o=>t.call(this,o,sx):sx;return this._pairs.map(function(r){return a(r[0])+"="+a(r[1])},"").join("&")};var sc=lx;function oT(e){return encodeURIComponent(e).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function Rl(e,t,a){if(!t)return e;e=e||"";let o=v.isFunction(a)?{serialize:a}:a,r=v.getSafeProp(o,"encode")||oT,n=v.getSafeProp(o,"serialize"),s;if(n?s=n(t,o):s=v.isURLSearchParams(t)?t.toString():new sc(t,o).toString(r),s){let l=e.indexOf("#");l!==-1&&(e=e.slice(0,l)),e+=(e.indexOf("?")===-1?"?":"&")+s}return e}var Fm=class{constructor(){this.handlers=[]}use(t,a,o){return this.handlers.push({fulfilled:t,rejected:a,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(t){this.handlers[t]&&(this.handlers[t]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(t){v.forEach(this.handlers,function(o){o!==null&&t(o)})}},Gm=Fm;var Qn={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0};var ux=typeof URLSearchParams<"u"?URLSearchParams:sc;var cx=typeof FormData<"u"?FormData:null;var dx=typeof Blob<"u"?Blob:null;var fx={isBrowser:!0,classes:{URLSearchParams:ux,FormData:cx,Blob:dx},protocols:["http","https","file","blob","url","data"]};var Xm={};r0(Xm,{hasBrowserEnv:()=>jm,hasStandardBrowserEnv:()=>rT,hasStandardBrowserWebWorkerEnv:()=>nT,navigator:()=>Vm,origin:()=>sT});var jm=typeof window<"u"&&typeof document<"u",Vm=typeof navigator=="object"&&navigator||void 0,rT=jm&&(!Vm||["ReactNative","NativeScript","NS"].indexOf(Vm.product)<0),nT=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",sT=jm&&window.location.href||"http://localhost";var ze={...Xm,...fx};function Qm(e,t){return Zo(e,new ze.classes.URLSearchParams,{visitor:function(a,o,r,n){return ze.isNode&&v.isBuffer(a)?(this.append(o,a.toString("base64")),!1):n.defaultVisitor.apply(this,arguments)},...t})}var mx=Hm;function px(e){if(e>mx)throw new O("FormData field is too deeply nested ("+e+" levels). Max depth: "+mx,O.ERR_FORM_DATA_DEPTH_EXCEEDED)}function lT(e){let t=[],a=/[^.[\]]+|\[([^.[\]]*)]/g,o;for(;(o=a.exec(e))!==null;)px(t.length),t.push(o[0]==="[]"?"":o[1]||o[0]);return t}function iT(e){let t={},a=Object.keys(e),o,r=a.length,n;for(o=0;o<r;o++)n=a[o],t[n]=e[n];return t}function uT(e){function t(a,o,r,n){px(n);let s=a[n++];if(s==="__proto__")return!0;let l=Number.isFinite(+s),i=n>=a.length;return s=!s&&v.isArray(r)?r.length:s,i?(v.hasOwnProp(r,s)?r[s]=v.isArray(r[s])?r[s].concat(o):[r[s],o]:r[s]=o,!l):((!v.hasOwnProp(r,s)||!v.isObject(r[s]))&&(r[s]=[]),t(a,o,r[s],n)&&v.isArray(r[s])&&(r[s]=iT(r[s])),!l)}if(v.isFormData(e)&&v.isFunction(e.entries)){let a={};return v.forEachEntry(e,(o,r)=>{t(lT(o),r,a,0)}),a}return null}var lc=uT;var Wn=(e,t)=>e!=null&&v.hasOwnProp(e,t)?e[t]:void 0;function cT(e,t,a){if(v.isString(e))try{return(t||JSON.parse)(e),v.trim(e)}catch(o){if(o.name!=="SyntaxError")throw o}return(a||JSON.stringify)(e)}var Wm={transitional:Qn,adapter:["xhr","http","fetch"],transformRequest:[function(t,a){let o=a.getContentType()||"",r=o.indexOf("application/json")>-1,n=v.isObject(t);if(n&&v.isHTMLForm(t)&&(t=new FormData(t)),v.isFormData(t))return r?JSON.stringify(lc(t)):t;if(v.isArrayBuffer(t)||v.isBuffer(t)||v.isStream(t)||v.isFile(t)||v.isBlob(t)||v.isReadableStream(t))return t;if(v.isArrayBufferView(t))return t.buffer;if(v.isURLSearchParams(t))return a.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),t.toString();let l;if(n){let i=Wn(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return Qm(t,i).toString();if((l=v.isFileList(t))||o.indexOf("multipart/form-data")>-1){let u=Wn(this,"env"),d=u&&u.FormData;return Zo(l?{"files[]":t}:t,d&&new d,i)}}return n||r?(a.setContentType("application/json",!1),cT(t)):t}],transformResponse:[function(t){let a=Wn(this,"transitional")||Wm.transitional,o=a&&a.forcedJSONParsing,r=Wn(this,"responseType"),n=r==="json";if(v.isResponse(t)||v.isReadableStream(t))return t;if(t&&v.isString(t)&&(o&&!r||n)){let l=!(a&&a.silentJSONParsing)&&n;try{return JSON.parse(t,Wn(this,"parseReviver"))}catch(i){if(l)throw i.name==="SyntaxError"?O.from(i,O.ERR_BAD_RESPONSE,this,null,Wn(this,"response")):i}}return t}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:ze.classes.FormData,Blob:ze.classes.Blob},validateStatus:function(t){return t>=200&&t<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};v.forEach(["delete","get","head","post","put","patch","query"],e=>{Wm.headers[e]={}});var Yn=Wm;function El(e,t){let a=this||Yn,o=t||a,r=je.from(o.headers),n=o.data;return v.forEach(e,function(l){n=l.call(a,n,r.normalize(),t?t.status:void 0)}),r.normalize(),n}function Ol(e){return!!(e&&e.__CANCEL__)}var Ym=class extends O{constructor(t,a,o){super(t??"canceled",O.ERR_CANCELED,a,o),this.name="CanceledError",this.__CANCEL__=!0}},Ga=Ym;function Dl(e,t,a){let o=a.config.validateStatus;!a.status||!o||o(a.status)?e(a):t(new O("Request failed with status code "+a.status,a.status>=400&&a.status<500?O.ERR_BAD_REQUEST:O.ERR_BAD_RESPONSE,a.config,a.request,a))}function Km(e){let t=/^([-+\w]{1,25}):(?:\/\/)?/.exec(e);return t&&t[1]||""}function dT(e,t){e=e||10;let a=new Array(e),o=new Array(e),r=0,n=0,s;return t=t!==void 0?t:1e3,function(i){let u=Date.now(),d=o[n];s||(s=u),a[r]=i,o[r]=u;let f=n,m=0;for(;f!==r;)m+=a[f++],f=f%e;if(r=(r+1)%e,r===n&&(n=(n+1)%e),u-s<t)return;let h=d&&u-d;return h?Math.round(m*1e3/h):void 0}}var hx=dT;function fT(e,t){let a=0,o=1e3/t,r,n,s=(u,d=Date.now())=>{a=d,r=null,n&&(clearTimeout(n),n=null),e(...u)};return[(...u)=>{let d=Date.now(),f=d-a;f>=o?s(u,d):(r=u,n||(n=setTimeout(()=>{n=null,s(r)},o-f)))},()=>r&&s(r)]}var gx=fT;var Kn=(e,t,a=3)=>{let o=0,r=hx(50,250);return gx(n=>{if(!n||typeof n.loaded!="number")return;let s=n.loaded,l=n.lengthComputable?n.total:void 0,i=Math.max(0,l!=null?Math.min(s,l):s),u=Math.max(0,i-o),d=r(u);o=Math.max(o,i);let f={loaded:i,total:l,progress:l?i/l:void 0,bytes:u,rate:d||void 0,estimated:d&&l?(l-i)/d:void 0,event:n,lengthComputable:l!=null,[t?"download":"upload"]:!0};e(f)},a)},Zm=(e,t)=>{let a=e!=null;return[o=>t[0]({lengthComputable:a,total:e,loaded:o}),t[1]]},Jm=(e,t=v.asap)=>(...a)=>t(()=>e(...a));var yx=ze.hasStandardBrowserEnv?((e,t)=>a=>(a=new URL(a,ze.origin),e.protocol===a.protocol&&e.host===a.host&&(t||e.port===a.port)))(new URL(ze.origin),ze.navigator&&/(msie|trident)/i.test(ze.navigator.userAgent)):()=>!0;var vx=ze.hasStandardBrowserEnv?{write(e,t,a,o,r,n,s){if(typeof document>"u")return;let l=[`${e}=${encodeURIComponent(t)}`];v.isNumber(a)&&l.push(`expires=${new Date(a).toUTCString()}`),v.isString(o)&&l.push(`path=${o}`),v.isString(r)&&l.push(`domain=${r}`),n===!0&&l.push("secure"),v.isString(s)&&l.push(`SameSite=${s}`),document.cookie=l.join("; ")},read(e){if(typeof document>"u")return null;let t=document.cookie.split(";");for(let a=0;a<t.length;a++){let o=t[a].replace(/^\s+/,""),r=o.indexOf("=");if(r!==-1&&o.slice(0,r)===e)try{return decodeURIComponent(o.slice(r+1))}catch{return o.slice(r+1)}}return null},remove(e){this.write(e,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function $m(e){return typeof e!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(e)}function ep(e,t){if(!t)return e;let a=e.length;for(;a>0&&e.charCodeAt(a-1)===47;)a--;return e.slice(0,a)+"/"+t.replace(/^\/+/,"")}var mT=/^https?:(?!\/\/)/i,pT=/[\t\n\r]/g;function hT(e){let t=0;for(;t<e.length&&e.charCodeAt(t)<=32;)t++;return e.slice(t)}function gT(e){return hT(e).replace(pT,"")}function yT(e){return e&&e.replace(/(^|&)([^=&]*=)?[^&]+/g,(t,a,o="")=>`${a}${o}${Tl}`)}function vT(e){let t=e.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Tl}@`),a=t.indexOf("#"),r=(a===-1?t:t.slice(0,a)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Tl}`);return a===-1?r:`${r}#${yT(t.slice(a+1))}`}function bx(e,t){if(typeof e=="string"){let a=gT(e);if(mT.test(a))throw new O(`Invalid URL ${JSON.stringify(vT(a))}: missing "//" after protocol`,O.ERR_INVALID_URL,t)}}function Pl(e,t,a,o){bx(t,o);let r=!$m(t);return e&&(r||a===!1)?(bx(e,o),ep(e,t)):t}var kx=e=>e instanceof je?{...e}:e,bT=e=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(e).concat(Object.getOwnPropertySymbols(e).filter(t=>Object.getOwnPropertyDescriptor(e,t).enumerable)):Object.keys(e);function Ea(e,t){e=e||{},t=t||{};let a=Object.create(null);Object.defineProperty(a,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function o(d,f,m,h){return v.isPlainObject(d)&&v.isPlainObject(f)?v.merge.call({caseless:h},d,f):v.isPlainObject(f)?v.merge({},f):v.isArray(f)?f.slice():f}function r(d,f,m,h){if(v.isUndefined(f)){if(!v.isUndefined(d))return o(void 0,d,m,h)}else return o(d,f,m,h)}function n(d,f){if(!v.isUndefined(f))return o(void 0,f)}function s(d,f){if(v.isUndefined(f)){if(!v.isUndefined(d))return o(void 0,d)}else return o(void 0,f)}function l(d){let f=v.hasOwnProp(t,"transitional")?t.transitional:void 0;if(!v.isUndefined(f))if(v.isPlainObject(f)){if(v.hasOwnProp(f,d))return f[d]}else return;let m=v.hasOwnProp(e,"transitional")?e.transitional:void 0;if(v.isPlainObject(m)&&v.hasOwnProp(m,d))return m[d]}function i(d,f,m){if(v.hasOwnProp(t,m))return o(d,f);if(v.hasOwnProp(e,m))return o(void 0,d)}let u={url:n,method:n,data:n,baseURL:s,transformRequest:s,transformResponse:s,paramsSerializer:s,timeout:s,timeoutMessage:s,withCredentials:s,withXSRFToken:s,adapter:s,responseType:s,xsrfCookieName:s,xsrfHeaderName:s,onUploadProgress:s,onDownloadProgress:s,decompress:s,maxContentLength:s,maxBodyLength:s,beforeRedirect:s,transport:s,httpAgent:s,httpsAgent:s,cancelToken:s,socketPath:s,allowedSocketPaths:s,responseEncoding:s,validateStatus:i,headers:(d,f,m)=>r(kx(d),kx(f),m,!0)};return v.forEach(bT({...e,...t}),function(f){if(f==="__proto__"||f==="constructor"||f==="prototype")return;let m=v.hasOwnProp(u,f)?u[f]:r,h=v.hasOwnProp(e,f)?e[f]:void 0,b=v.hasOwnProp(t,f)?t[f]:void 0,y=m(h,b,f);v.isUndefined(y)&&m!==i||(a[f]=y)}),v.hasOwnProp(t,"validateStatus")&&v.isUndefined(t.validateStatus)&&l("validateStatusUndefinedResolves")===!1&&(v.hasOwnProp(e,"validateStatus")?a.validateStatus=o(void 0,e.validateStatus):delete a.validateStatus),a}var kT=["content-type","content-length"];function tp(e,t,a){if(a!=="content-only"){e.set(t);return}Object.entries(t||{}).forEach(([o,r])=>{kT.includes(o.toLowerCase())&&e.set(o,r)})}var xT=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16)));function ST(e){let t=Ea({},e),a=m=>v.hasOwnProp(t,m)?t[m]:void 0,o=a("data"),r=a("withXSRFToken"),n=a("xsrfHeaderName"),s=a("xsrfCookieName"),l=a("headers"),i=a("auth"),u=a("baseURL"),d=a("allowAbsoluteUrls"),f=a("url");if(t.headers=l=je.from(l),t.url=Rl(Pl(u,f,d,t),a("params"),a("paramsSerializer")),i){let m=v.getSafeProp(i,"username")||"",h=v.getSafeProp(i,"password")||"";try{l.set("Authorization","Basic "+btoa(m+":"+(h?xT(h):"")))}catch(b){throw O.from(b,O.ERR_BAD_OPTION_VALUE,e)}}if(v.isFormData(o)&&(ze.hasStandardBrowserEnv||ze.hasStandardBrowserWebWorkerEnv||v.isReactNative(o)?l.setContentType(void 0):v.isFunction(o.getHeaders)&&tp(l,o.getHeaders(),a("formDataHeaderPolicy"))),ze.hasStandardBrowserEnv&&(v.isFunction(r)&&(r=r(t)),r===!0||r==null&&yx(t.url))){let h=n&&s&&vx.read(s);h&&l.set(n,h)}return t}var ic=ST;var LT=typeof XMLHttpRequest<"u",xx=LT&&function(e){return new Promise(function(a,o){let r=ic(e),n=r.data,s=je.from(r.headers).normalize(),{responseType:l,onUploadProgress:i,onDownloadProgress:u}=r,d,f,m,h,b;function y(){h&&h(),b&&b(),r.cancelToken&&r.cancelToken.unsubscribe(d),r.signal&&r.signal.removeEventListener("abort",d)}let x=new XMLHttpRequest;x.open(r.method.toUpperCase(),r.url,!0),x.timeout=r.timeout;function c(){if(!x)return;let g=je.from("getAllResponseHeaders"in x&&x.getAllResponseHeaders()),C={data:!l||l==="text"||l==="json"?x.responseText:x.response,status:x.status,statusText:x.statusText,headers:g,config:e,request:x};Dl(function(S){a(S),y()},function(S){o(S),y()},C),x=null}"onloadend"in x?x.onloadend=c:x.onreadystatechange=function(){!x||x.readyState!==4||x.status===0&&!(x.responseURL&&x.responseURL.startsWith("file:"))||setTimeout(c)},x.onabort=function(){x&&(o(new O("Request aborted",O.ECONNABORTED,e,x)),y(),x=null)},x.onerror=function(k){let C=k&&k.message?k.message:"Network Error",w=new O(C,O.ERR_NETWORK,e,x);w.event=k||null,o(w),y(),x=null},x.ontimeout=function(){let k=r.timeout?"timeout of "+r.timeout+"ms exceeded":"timeout exceeded",C=r.transitional||Qn;r.timeoutErrorMessage&&(k=r.timeoutErrorMessage),o(new O(k,C.clarifyTimeoutError?O.ETIMEDOUT:O.ECONNABORTED,e,x)),y(),x=null},n===void 0&&s.setContentType(null),"setRequestHeader"in x&&v.forEach(rc(s),function(k,C){x.setRequestHeader(C,k)}),v.isUndefined(r.withCredentials)||(x.withCredentials=!!r.withCredentials),l&&l!=="json"&&(x.responseType=r.responseType),u&&([m,b]=Kn(u,!0),x.addEventListener("progress",m)),i&&x.upload&&([f,h]=Kn(i),x.upload.addEventListener("progress",f),x.upload.addEventListener("loadend",h)),(r.cancelToken||r.signal)&&(d=g=>{x&&(o(!g||g.type?new Ga(null,e,x):g),x.abort(),y(),x=null)},r.cancelToken&&r.cancelToken.subscribe(d),r.signal&&(r.signal.aborted?d():r.signal.addEventListener("abort",d)));let p=Km(r.url);if(p&&!ze.protocols.includes(p)){o(new O("Unsupported protocol "+p+":",O.ERR_BAD_REQUEST,e)),y();return}x.send(n||null)})};var CT=(e,t)=>{if(e=e?e.filter(Boolean):[],!t&&!e.length)return;let a=new AbortController,o=!1,r=function(i){if(!o){o=!0,s();let u=i instanceof Error?i:this.reason;a.abort(u instanceof O?u:new Ga(u instanceof Error?u.message:u))}},n=t&&setTimeout(()=>{n=null,r(new O(`timeout of ${t}ms exceeded`,O.ETIMEDOUT))},t),s=()=>{e&&(n&&clearTimeout(n),n=null,e.forEach(i=>{i.unsubscribe?i.unsubscribe(r):i.removeEventListener("abort",r)}),e=null)};e.forEach(i=>{if(!o){if(i.aborted){r.call(i);return}i.addEventListener("abort",r,{once:!0})}});let{signal:l}=a;return l.unsubscribe=()=>v.asap(s),l},Sx=CT;var IT=function*(e,t){let a=e.byteLength;if(!t||a<t){yield e;return}let o=0,r;for(;o<a;)r=o+t,yield e.slice(o,r),o=r},wT=async function*(e,t){for await(let a of AT(e))yield*IT(a,t)},AT=async function*(e){if(e[Symbol.asyncIterator]){yield*e;return}let t=e.getReader();try{for(;;){let{done:a,value:o}=await t.read();if(a)break;yield o}}finally{await t.cancel()}},ap=(e,t,a,o)=>{let r=wT(e,t),n=0,s,l=i=>{s||(s=!0,o&&o(i))};return new ReadableStream({async pull(i){try{let{done:u,value:d}=await r.next();if(u){l(),i.close();return}let f=d.byteLength;if(a){let m=n+=f;a(m)}i.enqueue(new Uint8Array(d))}catch(u){throw l(u),u}},cancel(i){return l(i),r.return()}},{highWaterMark:2})};var Lx=e=>e>=48&&e<=57||e>=65&&e<=70||e>=97&&e<=102,Ix=(e,t,a)=>t+2<a&&Lx(e.charCodeAt(t+1))&&Lx(e.charCodeAt(t+2)),Cx=e=>e<=57?e-48:(e&223)-55,TT=e=>e>=65&&e<=90||e>=97&&e<=122||e>=48&&e<=57||e===43||e===47||e===45||e===95,RT=e=>e===9||e===10||e===12||e===13||e===32,ET=e=>{let t=Math.floor(e/4),a=e%4;return t*3+(a===2?1:a===3?2:0)},OT=e=>{let t=e.length,a=0;return t>0&&e.charCodeAt(t-1)===61&&(a++,t>1&&e.charCodeAt(t-2)===61&&a++),Math.floor((t-a)*3/4)},DT=e=>{let t=e.length,a=0,o=0,r=!1;for(let n=0;n<t;n++){let s=e.charCodeAt(n);if(s===37&&Ix(e,n,t)&&(s=Cx(e.charCodeAt(n+1))*16+Cx(e.charCodeAt(n+2)),n+=2),!RT(s)){if(s===61){o++;continue}if(!TT(s)||o>0){r=!0;continue}a++}}return r||o>2||o>0&&(a+o)%4!==0||a%4===1?OT(e):ET(a)},PT=(e,t)=>{if(!e||typeof e!="string"||!e.startsWith("data:"))return 0;let a=e.indexOf(",");if(a<0)return 0;let o=e.slice(5,a),r=e.slice(a+1);if(/;base64/i.test(o))return t(r);let s=0;for(let l=0,i=r.length;l<i;l++){let u=r.charCodeAt(l);if(u===37&&Ix(r,l,i))s+=1,l+=2;else if(u<128)s+=1;else if(u<2048)s+=2;else if(u>=55296&&u<=56319&&l+1<i){let d=r.charCodeAt(l+1);d>=56320&&d<=57343?(s+=4,l++):s+=3}else s+=3}return s};function op(e){let t=typeof e=="string"?e.indexOf("#"):-1;return PT(t===-1?e:e.slice(0,t),DT)}var Zn="1.19.0";var wx=64*1024,{isFunction:uc}=v,MT=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16))),Ax=e=>{if(!v.isString(e))return e;try{return decodeURIComponent(e)}catch{return e}},Tx=(e,...t)=>{try{return!!e(...t)}catch{return!1}},BT=e=>{let t=e.indexOf("://"),a=e;return t!==-1&&(a=a.slice(t+3)),a.includes("@")||a.includes(":")},_T=e=>{let t=v.global!==void 0&&v.global!==null?v.global:globalThis,{ReadableStream:a,TextEncoder:o}=t;e=v.merge.call({skipUndefined:!0},{Request:t.Request,Response:t.Response},e);let{fetch:r,Request:n,Response:s}=e,l=r?uc(r):typeof fetch=="function",i=uc(n),u=uc(s);if(!l)return!1;let d=l&&uc(a),f=l&&(typeof o=="function"?(c=>p=>c.encode(p))(new o):async c=>new Uint8Array(await new n(c).arrayBuffer())),m=i&&d&&Tx(()=>{let c=!1,p=new n(ze.origin,{body:new a,method:"POST",get duplex(){return c=!0,"half"}}),g=p.headers.has("Content-Type");return p.body!=null&&p.body.cancel(),c&&!g}),h=u&&d&&Tx(()=>v.isReadableStream(new s("").body)),b={stream:h&&(c=>c.body)};l&&["text","arrayBuffer","blob","formData","stream"].forEach(c=>{!b[c]&&(b[c]=(p,g)=>{let k=p&&p[c];if(k)return k.call(p);throw new O(`Response type '${c}' is not supported`,O.ERR_NOT_SUPPORT,g)})});let y=async c=>{if(c==null)return 0;if(v.isBlob(c))return c.size;if(v.isSpecCompliantForm(c))return(await new n(ze.origin,{method:"POST",body:c}).arrayBuffer()).byteLength;if(v.isArrayBufferView(c)||v.isArrayBuffer(c))return c.byteLength;if(v.isURLSearchParams(c)&&(c=c+""),v.isString(c))return(await f(c)).byteLength},x=async(c,p)=>{let g=v.toFiniteNumber(c.getContentLength());return g??y(p)};return async c=>{let{url:p,method:g,data:k,signal:C,cancelToken:w,timeout:S,onDownloadProgress:L,onUploadProgress:E,responseType:P,headers:j,withCredentials:ne="same-origin",fetchOptions:q,maxContentLength:H,maxBodyLength:K}=ic(c),D=v.isNumber(H)&&H>-1,ae=v.isNumber(K)&&K>-1,U=J=>v.hasOwnProp(c,J)?c[J]:void 0,ue=r||fetch;P=P?(P+"").toLowerCase():"text";let Ae=Sx([C,w&&w.toAbortSignal()],S),be=null,ge=Ae&&Ae.unsubscribe&&(()=>{Ae.unsubscribe()}),se,De=null,It=()=>new O("Request body larger than maxBodyLength limit",O.ERR_BAD_REQUEST,c,be);try{let J,W=U("auth");if(W){let _=v.getSafeProp(W,"username")||"",Ye=v.getSafeProp(W,"password")||"";J={username:_,password:Ye}}if(BT(p)){let _=new URL(p,ze.origin);if(!J&&(_.username||_.password)){let Ye=Ax(_.username),xe=Ax(_.password);J={username:Ye,password:xe}}(_.username||_.password)&&(_.username="",_.password="",p=_.href)}if(J&&(j.delete("authorization"),j.set("Authorization","Basic "+btoa(MT((J.username||"")+":"+(J.password||""))))),D&&typeof p=="string"&&p.startsWith("data:")&&op(p)>H)throw new O("maxContentLength size of "+H+" exceeded",O.ERR_BAD_RESPONSE,c,be);if(ae&&g!=="get"&&g!=="head"){let _=await y(k);if(typeof _=="number"&&isFinite(_)&&(se=_,_>K))throw It()}let Bt=ae&&(v.isReadableStream(k)||v.isStream(k)),Et=(_,Ye,xe)=>ap(_,wx,vt=>{if(ae&&vt>K)throw De=It();Ye&&Ye(vt)},xe);if(m&&g!=="get"&&g!=="head"&&(E||Bt)){if(se=se??await x(j,k),se!==0||Bt){let _=new n(p,{method:"POST",body:k,duplex:"half"}),Ye;if(v.isFormData(k)&&(Ye=_.headers.get("content-type"))&&j.setContentType(Ye),_.body){let[xe,vt]=E&&Zm(se,Kn(Jm(E)))||[];k=Et(_.body,xe,vt)}}}else if(Bt&&!i&&d&&g!=="get"&&g!=="head")k=Et(k);else if(Bt&&i&&!m&&g!=="get"&&g!=="head")throw new O("Stream request bodies are not supported by the current fetch implementation",O.ERR_NOT_SUPPORT,c,be);v.isString(ne)||(ne=ne?"include":"omit");let yt=i&&"credentials"in n.prototype;if(v.isFormData(k)){let _=j.getContentType();_&&/^multipart\/form-data/i.test(_)&&!/boundary=/i.test(_)&&j.delete("content-type")}j.set("User-Agent","axios/"+Zn,!1);let rt={...q,signal:Ae,method:g.toUpperCase(),headers:rc(j.normalize()),body:k,duplex:"half",credentials:yt?ne:void 0};be=i&&new n(p,rt);let Fe=await(i?ue(be,q):ue(p,rt)),sr=je.from(Fe.headers);if(D){let _=v.toFiniteNumber(sr.getContentLength());if(_!=null&&_>H)throw new O("maxContentLength size of "+H+" exceeded",O.ERR_BAD_RESPONSE,c,be)}let ke=h&&(P==="stream"||P==="response");if(h&&Fe.body&&(L||D||ke&&ge)){let _={};["status","statusText","headers"].forEach(lr=>{_[lr]=Fe[lr]});let Ye=v.toFiniteNumber(sr.getContentLength()),[xe,vt]=L&&Zm(Ye,Kn(Jm(L),!0))||[],ri=0,ms=lr=>{if(D&&(ri=lr,ri>H))throw new O("maxContentLength size of "+H+" exceeded",O.ERR_BAD_RESPONSE,c,be);xe&&xe(lr)};Fe=new s(ap(Fe.body,wx,ms,()=>{vt&&vt(),ge&&ge()}),_)}P=P||"text";let de=await b[v.findKey(b,P)||"text"](Fe,c);if(D&&!h&&!ke){let _;if(de!=null&&(typeof de.byteLength=="number"?_=de.byteLength:typeof de.size=="number"?_=de.size:typeof de=="string"&&(_=typeof o=="function"?new o().encode(de).byteLength:de.length)),typeof _=="number"&&_>H)throw new O("maxContentLength size of "+H+" exceeded",O.ERR_BAD_RESPONSE,c,be)}return!ke&&ge&&ge(),await new Promise((_,Ye)=>{Dl(_,Ye,{data:de,headers:je.from(Fe.headers),status:Fe.status,statusText:Fe.statusText,config:c,request:be})})}catch(J){if(ge&&ge(),Ae&&Ae.aborted&&Ae.reason instanceof O){let W=Ae.reason;throw W.config=c,be&&(W.request=be),J!==W&&Object.defineProperty(W,"cause",{__proto__:null,value:J,writable:!0,enumerable:!1,configurable:!0}),W}if(De)throw be&&!De.request&&(De.request=be),De;if(J instanceof O)throw be&&!J.request&&(J.request=be),J;if(J&&J.name==="TypeError"&&/Load failed|fetch/i.test(J.message)){let W=new O("Network Error",O.ERR_NETWORK,c,be,J&&J.response);throw Object.defineProperty(W,"cause",{__proto__:null,value:J.cause||J,writable:!0,enumerable:!1,configurable:!0}),W}throw O.from(J,J&&J.code,c,be,J&&J.response)}}},qT=new Map,rp=e=>{let t=e&&e.env||{},{fetch:a,Request:o,Response:r}=t,n=[o,r,a],s=n.length,l=s,i,u,d=qT;for(;l--;)i=n[l],u=d.get(i),u===void 0&&d.set(i,u=l?new Map:_T(t)),d=u;return u},FO=rp();var np={http:Ko,xhr:xx,fetch:{get:rp}};v.forEach(np,(e,t)=>{if(e){try{Object.defineProperty(e,"name",{__proto__:null,value:t})}catch{}Object.defineProperty(e,"adapterName",{__proto__:null,value:t})}});var Rx=e=>`- ${e}`,UT=e=>v.isFunction(e)||e===null||e===!1;function zT(e,t){e=v.isArray(e)?e:[e];let{length:a}=e,o,r,n={};for(let s=0;s<a;s++){o=e[s];let l;if(r=o,!UT(o)&&(r=np[(l=String(o)).toLowerCase()],r===void 0))throw new O(`Unknown adapter '${l}'`);if(r&&(v.isFunction(r)||(r=r.get(t))))break;n[l||"#"+s]=r}if(!r){let s=Object.entries(n).map(([i,u])=>`adapter ${i} `+(u===!1?"is not supported by the environment":"is not available in the build")),l=a?s.length>1?`since :
`+s.map(Rx).join(`
`):" "+Rx(s[0]):"as no adapter specified";throw new O("There is no suitable adapter to dispatch the request "+l,O.ERR_NOT_SUPPORT)}return r}var cc={getAdapter:zT,adapters:np};function sp(e){if(e.cancelToken&&e.cancelToken.throwIfRequested(),e.signal&&e.signal.aborted)throw new Ga(null,e)}function Ml(e){return sp(e),e.headers=je.from(e.headers),e.data=El.call(e,e.transformRequest),["post","put","patch"].indexOf(e.method)!==-1&&e.headers.setContentType("application/x-www-form-urlencoded",!1),cc.getAdapter(e.adapter||Yn.adapter,e)(e).then(function(o){sp(e),e.response=o;try{o.data=El.call(e,e.transformResponse,o)}finally{delete e.response}return o.headers=je.from(o.headers),o},function(o){if(!Ol(o)&&(sp(e),o&&o.response)){e.response=o.response;try{o.response.data=El.call(e,e.transformResponse,o.response)}finally{delete e.response}o.response.headers=je.from(o.response.headers)}return Promise.reject(o)})}var dc={};["object","boolean","number","function","string","symbol"].forEach((e,t)=>{dc[e]=function(o){return typeof o===e||"a"+(t<1?"n ":" ")+e}});var Ex={};dc.transitional=function(t,a,o){function r(n,s){return"[Axios v"+Zn+"] Transitional option '"+n+"'"+s+(o?". "+o:"")}return(n,s,l)=>{if(t===!1)throw new O(r(s," has been removed"+(a?" in "+a:"")),O.ERR_DEPRECATED);return a&&!Ex[s]&&(Ex[s]=!0,console.warn(r(s," has been deprecated since v"+a+" and will be removed in the near future"))),t?t(n,s,l):!0}};dc.spelling=function(t){return(a,o)=>(console.warn(`${o} is likely a misspelling of ${t}`),!0)};function HT(e,t,a){if(typeof e!="object"||e===null)throw new O("options must be an object",O.ERR_BAD_OPTION_VALUE);let o=Object.keys(e),r=o.length;for(;r-- >0;){let n=o[r],s=Object.prototype.hasOwnProperty.call(t,n)?t[n]:void 0;if(s){let l=e[n],i=l===void 0||s(l,n,e);if(i!==!0)throw new O("option "+n+" must be "+i,O.ERR_BAD_OPTION_VALUE);continue}if(a!==!0)throw new O("Unknown option "+n,O.ERR_BAD_OPTION)}}var Bl={assertOptions:HT,validators:dc};var Tt=Bl.validators,Jn=class{constructor(t){this.defaults=t||{},this.interceptors={request:new Gm,response:new Gm}}async request(t,a){try{return await this._request(t,a)}catch(o){if(o instanceof Error){let r={};Error.captureStackTrace?Error.captureStackTrace(r):r=new Error;let n=(()=>{if(!r.stack)return"";let s=r.stack.indexOf(`
`);return s===-1?"":r.stack.slice(s+1)})();try{if(!o.stack)o.stack=n;else if(n){let s=n.indexOf(`
`),l=s===-1?-1:n.indexOf(`
`,s+1),i=l===-1?"":n.slice(l+1);String(o.stack).endsWith(i)||(o.stack+=`
`+n)}}catch{}}throw o}}_request(t,a){typeof t=="string"?(a=a||{},a.url=t):a=t||{},a=Ea(this.defaults,a);let{transitional:o,paramsSerializer:r,headers:n}=a;o!==void 0&&Bl.assertOptions(o,{silentJSONParsing:Tt.transitional(Tt.boolean),forcedJSONParsing:Tt.transitional(Tt.boolean),clarifyTimeoutError:Tt.transitional(Tt.boolean),legacyInterceptorReqResOrdering:Tt.transitional(Tt.boolean),advertiseZstdAcceptEncoding:Tt.transitional(Tt.boolean),validateStatusUndefinedResolves:Tt.transitional(Tt.boolean)},!1),r!=null&&(v.isFunction(r)?a.paramsSerializer={serialize:r}:Bl.assertOptions(r,{encode:Tt.function,serialize:Tt.function},!0)),a.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?a.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:a.allowAbsoluteUrls=!0),Bl.assertOptions(a,{baseUrl:Tt.spelling("baseURL"),withXsrfToken:Tt.spelling("withXSRFToken")},!0),a.method=(a.method||this.defaults.method||"get").toLowerCase();let s=n&&v.merge(n.common,n[a.method]);n&&v.forEach(["delete","get","head","post","put","patch","query","common"],b=>{delete n[b]}),a.headers=je.concat(s,n);let l=[],i=!0;this.interceptors.request.forEach(function(y){if(typeof y.runWhen=="function"&&y.runWhen(a)===!1)return;i=i&&y.synchronous;let x=a.transitional||Qn;x&&x.legacyInterceptorReqResOrdering?l.unshift(y.fulfilled,y.rejected):l.push(y.fulfilled,y.rejected)});let u=[];this.interceptors.response.forEach(function(y){u.push(y.fulfilled,y.rejected)});let d,f=0,m;if(!i){let b=[Ml.bind(this),void 0];for(b.unshift(...l),b.push(...u),m=b.length,d=Promise.resolve(a);f<m;)d=d.then(b[f++],b[f++]);return d}m=l.length;let h=a;for(;f<m;){let b=l[f++],y=l[f++];try{h=b?b(h):h}catch(x){if(!y){d=Promise.reject(x);break}try{let c=y.call(this,x);v.isThenable(c)&&(d=Promise.resolve(c).then(()=>Ml.call(this,h)))}catch(c){d=Promise.reject(c)}break}}if(!d)try{d=Ml.call(this,h)}catch(b){d=Promise.reject(b)}for(f=0,m=u.length;f<m;)d=d.then(u[f++],u[f++]);return d}getUri(t){t=Ea(this.defaults,t);let a=Pl(t.baseURL,t.url,t.allowAbsoluteUrls,t);return Rl(a,t.params,t.paramsSerializer)}};v.forEach(["delete","get","head","options"],function(t){Jn.prototype[t]=function(a,o){return this.request(Ea(o||{},{method:t,url:a,data:o&&v.hasOwnProp(o,"data")?o.data:void 0}))}});v.forEach(["post","put","patch","query"],function(t){function a(o){return function(n,s,l){return this.request(Ea(l||{},{method:t,headers:o?{"Content-Type":"multipart/form-data"}:{},url:n,data:s}))}}Jn.prototype[t]=a(),t!=="query"&&(Jn.prototype[t+"Form"]=a(!0))});var _l=Jn;var lp=class e{constructor(t){if(typeof t!="function")throw new TypeError("executor must be a function.");let a;this.promise=new Promise(function(n){a=n});let o=this;this.promise.then(r=>{if(!o._listeners)return;let n=o._listeners.length;for(;n-- >0;)o._listeners[n](r);o._listeners=null}),this.promise.then=r=>{let n,s=new Promise(l=>{o.subscribe(l),n=l}).then(r);return s.cancel=function(){o.unsubscribe(n)},s},t(function(n,s,l){o.reason||(o.reason=new Ga(n,s,l),a(o.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(t){if(this.reason){t(this.reason);return}this._listeners?this._listeners.push(t):this._listeners=[t]}unsubscribe(t){if(!this._listeners)return;let a=this._listeners.indexOf(t);a!==-1&&this._listeners.splice(a,1)}toAbortSignal(){let t=new AbortController,a=o=>{t.abort(o)};return this.subscribe(a),t.signal.unsubscribe=()=>this.unsubscribe(a),t.signal}static source(){let t;return{token:new e(function(r){t=r}),cancel:t}}},Ox=lp;function ip(e){return function(a){return e.apply(null,a)}}function up(e){return v.isObject(e)&&e.isAxiosError===!0}var cp={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(cp).forEach(([e,t])=>{cp[t]=e});var Dx=cp;function Px(e){let t=new _l(e),a=Ll(_l.prototype.request,t);return v.extend(a,_l.prototype,t,{allOwnKeys:!0}),v.extend(a,t,null,{allOwnKeys:!0}),a.create=function(r){return Px(Ea(e,r))},a}var ot=Px(Yn);ot.Axios=_l;ot.CanceledError=Ga;ot.CancelToken=Ox;ot.isCancel=Ol;ot.VERSION=Zn;ot.toFormData=Zo;ot.AxiosError=O;ot.Cancel=ot.CanceledError;ot.all=function(t){return Promise.all(t)};ot.spread=ip;ot.isAxiosError=up;ot.mergeConfig=Ea;ot.AxiosHeaders=je;ot.formToJSON=e=>lc(v.isHTMLForm(e)?new FormData(e):e);ot.getAdapter=cc.getAdapter;ot.HttpStatusCode=Dx;ot.default=ot;var fc=ot;var{Axios:UD,AxiosError:zD,CanceledError:HD,isCancel:FD,CancelToken:GD,VERSION:VD,all:jD,Cancel:XD,isAxiosError:QD,spread:WD,toFormData:YD,AxiosHeaders:KD,HttpStatusCode:ZD,formToJSON:JD,getAdapter:$D,mergeConfig:eP,create:tP}=fc;var Va=fc.create({baseURL:"/",withCredentials:!0,timeout:2e4});Va.interceptors.request.use(e=>{let t=new URL(e.url??"",window.location.origin);if(t.origin!==window.location.origin||!t.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("\u76D8\u70B9\u63A5\u53E3\u5730\u5740\u65E0\u6548");return e});Va.interceptors.response.use(e=>e,e=>((e?.response?.status===401||e?.response?.status===403&&e?.config?.method==="get")&&(String(e?.config?.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:e.response.status}))),Promise.reject(e)));function Oa(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let e=crypto.getRandomValues(new Uint8Array(16));e[6]=e[6]&15|64,e[8]=e[8]&63|128;let t=Array.from(e,a=>a.toString(16).padStart(2,"0")).join("");return[t.slice(0,8),t.slice(8,12),t.slice(12,16),t.slice(16,20),t.slice(20)].join("-")}var Mx=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C"],$n=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var ql=["\u7535\u6C14","\u6696\u901A","\u5F31\u7535","\u6D88\u9632","EHS","\u571F\u5EFA"];function Bx(e){let t=Array.isArray(e)?e:typeof e=="string"?e.split(/[、,，;；/]/u):[],a=o=>({\u5B89\u5168:"EHS",\u5B89\u5168\u4E0E\u73AF\u5883:"EHS",\u4F9B\u914D\u7535:"\u7535\u6C14"})[o]||o;return ql.filter(o=>t.some(r=>typeof r=="string"&&a(r.trim().toUpperCase())===o))}function dp(e){return e==="building_admin"||e==="professional_engineer"?$n:e==="inventory_admin"||e==="purchase_applicant"?Mx:null}function _x(e,t,a){let o=dp(e);return o?o.includes(t)?a===void 0?!0:Array.isArray(a)&&a.length>0&&a.length<=o.length&&a[0]===t&&new Set(a).size===a.length&&a.every(r=>o.includes(r)):!1:a===void 0&&t===null}var Hx=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],mp="/risk-inspection-dashboard/cross",FT=[{path:"/nantong-base",label:"\u57FA\u5730\u95E8\u6237",group:"platform"},{path:"/operations-architecture",label:"\u4E1A\u52A1\u67B6\u6784",group:"platform"},{path:"/today-focus-checklist",label:"\u4ECA\u65E5\u91CD\u70B9",group:"operations"},{path:"/today-operations-panorama",label:"\u4ECA\u65E5\u822A\u56FE",group:"operations"},{path:"/monthly-operations",label:"\u667A\u8231\u6708\u89C8",group:"operations"},{path:"/campus-operations-dashboard",label:"\u4E3B\u53D8\u8FD0\u884C",group:"operations"},{path:"/monthly-schedule",label:"\u6392\u73ED\u4E2D\u5FC3",group:"people"},{path:"/organization",label:"\u7EC4\u7EC7\u67B6\u6784",group:"people"},{path:"/training-certification-management",label:"\u57F9\u8BAD\u6301\u8BC1",group:"people"},{path:"/construction-management",label:"\u65BD\u5DE5\u7BA1\u7406",group:"safety"},{path:"/risk-inspection-dashboard",label:"\u98CE\u9669\u6392\u67E5",group:"safety"},{path:mp,label:"\u4EA4\u53C9\u4E92\u67E5\u4E92\u7EA0",group:"safety"},{path:"/quality-assessment",label:"\u8D28\u91CF\u8BC4\u4F30",group:"safety"},{path:"/monthly-alarm-overview",label:"\u6708\u5EA6\u544A\u8B66\u603B\u89C8",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"\u5B6A\u751F\u56FE\u8C31",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"\u8BBE\u5907\u751F\u547D\u5468\u671F",group:"equipment"},{path:"/equipment-ledger-management",label:"\u8BBE\u5907\u53F0\u8D26\u7BA1\u7406",group:"equipment"},{path:"/threshold-management",label:"\u9608\u503C\u7BA1\u7406",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"\u8BBE\u5907\u8F6E\u5DE1",group:"equipment"},{path:"/purchase-inventory-management",label:"\u91C7\u8D2D\u7BA1\u7406",group:"supply"},{path:"/inventory-management",label:"\u5E93\u5B58\u7BA1\u7406",group:"supply"},{path:"/operations-tools-management",label:"\u8FD0\u7EF4\u5DE5\u5177\u7BA1\u7406",group:"supply"},{path:"/contract-management",label:"\u5408\u540C\u7BA1\u7406",group:"supply"},{path:"/operations-kb",label:"\u8FD0\u7EF4\u77E5\u8BC6\u5E93",group:"knowledge"},{path:"/file-publication",label:"\u6587\u4EF6\u53D1\u5E03",group:"knowledge"},{path:"/meeting-management",label:"\u8BAE\u4E8B\u822A\u8FF9",group:"knowledge"},{path:"/system-monthly-report",label:"\u4F53\u7CFB\u6708\u62A5",group:"knowledge"},{path:"/ali-monthly-report",label:"\u6708\u5EA6\u62A5\u544A",group:"knowledge"},{path:"/mbti-assessment",label:"\u6027\u683C\u6D4B\u8BC4",group:"people"}],Nl="/exhaust-valve-map",fp=FT.map(e=>e.path),qx=new Set([...fp,Nl]);function mc(e){return Array.isArray(e)&&e.length<=qx.size&&e.every(t=>typeof t=="string"&&qx.has(t))&&new Set(e).size===e.length}function GT(e){return String(e||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var VT="/purchase-inventory-management";function jT(e){return e==="/purchase-inventory-management/apply/new"}var XT=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),Nx=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),QT="/monthly-schedule",Fx=[QT,"/today-operations-panorama",mp],WT="/construction-management",es="/contract-management",Ux="/inventory-management",zx="/operations-tools-management";function Gx(e,t){let a=GT(t);if(a===Nl||a.startsWith(Nl+"/"))return!1;if(e==="site_member")return Fx.some(n=>a===n||a.startsWith(`${n}/`))||Gx("guest",t);if(e==="admin")return!0;if(e==="guest"&&a.startsWith("/monthly-schedule/")||e==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(n=>a===n||a.startsWith(`${n}/`))||a==="/system-configuration"||a.startsWith("/system-configuration/"))return!1;if(e==="professional_admin"||e==="professional_engineer")return Nx.has(a)||[...XT].some(n=>a===n||a.startsWith(`${n}/`));if(a===WT)return e!=="guest";let o=Nx.has(a),r=a===VT||jT(a);return e==="editor"?!(a===es||a.startsWith(`${es}/`)):e==="inventory_admin"?o||a===Ux||a===zx:e==="building_admin"?o||a===Ux||a===zx||a==="/equipment-ledger-management"||a==="/equipment-lifecycle-dashboard"||r||a==="/training-certification-management"||a==="/risk-inspection-dashboard"||a==="/quality-assessment"||a==="/monthly-alarm-overview":e==="purchase_admin"?o||r||a===es||a.startsWith(`${es}/`):e==="purchase_applicant"?o||r:e==="duty_editor"?o:e==="supply_chain_admin"?o||r||a===es||a.startsWith(`${es}/`):o}function pp(e,t){return e==="site_member"&&t?.site_member===void 0?[...new Set([...pp("guest",t),...Fx])]:e==="admin"?[...fp]:(t?.[e]??fp.filter(a=>Gx(e,a))).filter(a=>a!==Nl)}var ts=["read","export","refresh"],xa=["read","create","update","delete","export","refresh"],yp=[{id:"knowledge",label:"\u8FD0\u7EF4\u77E5\u8BC6\u5E93",page:"/operations-kb",scoped:!1,actions:xa},{id:"file_publication",label:"\u6587\u4EF6\u53D1\u5E03",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"\u6587\u4EF6\u53D1\u5E03 \xB7 \u591A\u7EF4\u8868\u8BB0\u5F55",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"\u8BAE\u4E8B\u822A\u8FF9",page:"/meeting-management",scoped:!1,actions:[...xa,"notify"]},{id:"system_reports",label:"\u4F53\u7CFB\u6708\u62A5",page:"/system-monthly-report",scoped:!1,actions:[...xa,"approve"]},{id:"monthly_reports",label:"\u6708\u5EA6\u62A5\u544A",page:"/ali-monthly-report",scoped:!1,actions:[...xa,"notify"]},{id:"risk",label:"\u98CE\u9669\u6392\u67E5",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"\u8D28\u91CF\u8BC4\u4F30",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"\u6708\u5EA6\u544A\u8B66",page:"/monthly-alarm-overview",scoped:!0,actions:ts},{id:"equipment_ledger",label:"\u8BBE\u5907\u53F0\u8D26",page:"/equipment-ledger-management",scoped:!0,actions:[...ts,"update"]},{id:"equipment_lifecycle",label:"\u8BBE\u5907\u5168\u751F\u547D\u5468\u671F",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:ts},{id:"thresholds",label:"\u9608\u503C\u7BA1\u7406",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"\u5DE1\u68C0\u7BA1\u7406",page:"/equipment-patrol-dashboard",scoped:!0,actions:ts},{id:"exhaust_valves",label:"\u6392\u6C14\u9600\u5B9A\u4F4D",page:"/exhaust-valve-map",scoped:!0,actions:ts},{id:"purchase",label:"\u91C7\u8D2D\u7BA1\u7406",page:"/purchase-inventory-management",scoped:!0,actions:[...xa,"approve","order","receive","notify"]},{id:"inventory",label:"\u5E93\u5B58\u4E0E\u51FA\u5165\u5E93",page:"/inventory-management",scoped:!0,actions:[...xa,"borrow","confirm","notify"]},{id:"stocktake",label:"\u5E93\u5B58\u76D8\u70B9",page:"/inventory-management",scoped:!0,actions:[...xa,"confirm"]},{id:"tools",label:"\u8FD0\u7EF4\u5DE5\u5177",page:"/operations-tools-management",scoped:!0,actions:ts},{id:"contracts",label:"\u5408\u540C\u7BA1\u7406",page:"/contract-management",scoped:!0,actions:[...xa,"confirm","notify"]},{id:"base_portal",label:"\u57FA\u5730\u95E8\u6237",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"\u4E1A\u52A1\u67B6\u6784",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"\u91CD\u70B9\u4E8B\u9879\u4E0E\u65E5\u5386",page:"/today-focus-checklist",scoped:!1,actions:xa},{id:"today_operations",label:"\u4ECA\u65E5\u822A\u56FE",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"\u544A\u8B66\u4EBA\u5DE5\u6838\u5BF9",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"\u667A\u8231\u6708\u89C8",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"\u4E3B\u53D8\u8FD0\u884C",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"\u6392\u73ED\u603B\u89C8",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"\u6392\u73ED\u4E0E\u4EBA\u5458\u8C03\u6574",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"\u4EBA\u5458\u6392\u73ED\u660E\u7EC6",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"\u975E\u503C\u73ED\u4EBA\u5458\u6392\u73ED",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"\u6392\u73ED\u6838\u67E5\u4E0E\u4FEE\u590D",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"\u8BF7\u4F11\u5047\u7533\u8BF7",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"\u52A0\u73ED\u7533\u8BF7",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"\u8003\u52E4\u4E0E\u5DE5\u65F6",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"\u4EBA\u5458\u5DE5\u65F6\u4E0E\u4F11\u5047\u5206\u6790",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"\u53D8\u66F4\u4E0E\u6F14\u7EC3\u8BB0\u5F55",page:"/monthly-schedule",scoped:!1,actions:xa},{id:"change_requests",label:"\u53D8\u66F4\u7533\u8BF7",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"\u53D8\u66F4\u8BB0\u5F55\u9644\u4EF6",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"\u5F02\u5E38\u4E8B\u9879\u8DDF\u8FDB",page:"/monthly-schedule",scoped:!1,actions:xa},{id:"organization",label:"\u7EC4\u7EC7\u4E0E\u4EBA\u5458\u8D44\u6599",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"\u7EC4\u7EC7\u4EBA\u5458\u8BE6\u7EC6\u6863\u6848",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"\u6392\u73ED\u4EBA\u5458\u8BE6\u7EC6\u8D44\u6599",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"\u57F9\u8BAD\u7BA1\u7406",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"\u6301\u8BC1\u7BA1\u7406",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"\u65BD\u5DE5\u9879\u76EE\u4E0E\u8DDF\u8FDB",page:"/construction-management",scoped:!1,actions:[...xa,"confirm"]},{id:"personality",label:"\u6027\u683C\u6D4B\u8BC4",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"\u5B6A\u751F\u56FE\u8C31\u5165\u53E3",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function Jo(e){return yp.find(t=>t.id===e)}function gp(e,t){return e===null||Array.isArray(e)&&e.length>0&&e.length<=t.length&&e.every(a=>typeof a=="string"&&t.includes(a))&&new Set(e).size===e.length}function pc(e){if(!Array.isArray(e)||e.length>100)return!1;let t=new Set;return e.every(a=>{if(!a||typeof a!="object"||Array.isArray(a)||Object.keys(a).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof a.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(a.id)||t.has(a.id)||!["allow","deny"].includes(a.effect))return!1;t.add(a.id);let o=yp.find(r=>r.id===a.module);return!!o&&Array.isArray(a.actions)&&a.actions.length>0&&a.actions.length<=o.actions.length&&a.actions.every(r=>typeof r=="string"&&o.actions.includes(r))&&new Set(a.actions).size===a.actions.length&&gp(a.buildings,$n)&&gp(a.specialties,ql)&&(o.scoped||a.buildings===null&&a.specialties===null)})}function $o(e){let a=(Array.isArray(e)?e:typeof e=="string"?e.split(/[、,，;；/]/u):[]).map(o=>typeof o=="string"?o.trim().replace(/^([abcdeh])楼$/i,(r,n)=>`${n.toUpperCase()}\u697C`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110\u7AD9"):"");return a.length&&a.every(o=>$n.includes(o))?[...new Set(a)]:[]}function Mr(e){let t=Bx(e),a=Array.isArray(e)?e:typeof e=="string"?e.split(/[、,，;；/]/u):[];return t.length&&t.length===a.length?t:[]}function as(e,t){if(e.module!==t.module||!e.actions.includes(t.action))return!1;let a=$o(t.building),o=Mr(t.specialty);return(e.buildings===null||a.length>0&&a.every(r=>e.buildings.includes(r)))&&(e.specialties===null||o.length>0&&o.every(r=>e.specialties.includes(r)))}function vp(e,t){if(e.effect!=="deny"||e.module!==t.module||!e.actions.includes(t.action))return!1;let a=$o(t.building),o=Mr(t.specialty);return(e.buildings===null||!a.length||a.some(r=>e.buildings.includes(r)))&&(e.specialties===null||!o.length||o.some(r=>e.specialties.includes(r)))}function Ul(e,t){if(e.role==="admin")return!0;if(t.module==="file_publication_table")return!1;if(t.module==="file_publication")return t.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(e.role);if(t.module==="organization_profile")return e.role==="editor";if(t.module==="personnel_time_insights")return!1;if(t.module==="personnel_profile")return["editor","duty_editor"].includes(e.role);if(t.module==="change_requests")return t.action==="create"&&e.role!=="site_member";if(t.module==="personality"&&t.action==="create")return e.role!=="site_member";if(t.module==="change_documents")return["editor","duty_editor"].includes(e.role);if(t.module==="change_management"&&t.action==="delete")return["editor","duty_editor"].includes(e.role);if(t.module==="personnel_schedule")return t.action==="read"?e.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(e.role);if(t.module==="non_duty_schedule")return e.role==="editor"||t.action==="read"&&e.role==="site_member";if(t.module==="schedule_diagnostics")return e.role==="editor";if(t.module==="attendance")return t.action==="read"?e.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(e.role);if(t.module==="schedule_assignments"&&t.action==="read")return["editor","duty_editor","site_member"].includes(e.role);let a=Jo(t.module);if(!a)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(t.module))return t.action==="read"?pp(e.role).includes(a.page):t.action==="create"&&["leave_requests","overtime_requests"].includes(t.module)?!0:t.module==="construction"?e.role==="construction_admin"||e.role==="editor"&&t.action!=="delete":["editor","duty_editor"].includes(e.role)&&!["delete","approve"].includes(t.action);if(e.role==="professional_admin"||e.role==="professional_engineer"){if(!a.scoped)return!0;let r=Mr(t.specialty);if(!r.length||!r.every(s=>e.specialties?.includes(s)))return!1;if(e.role==="professional_admin")return!0;let n=$o(t.building);return!!n.length&&n.every(s=>(e.buildings||[e.purchaseBuilding]).includes(s))}let o=["purchase","inventory","stocktake","contracts","tools"].includes(t.module);if(e.role==="editor")return t.module!=="contracts"&&(t.module==="purchase"&&t.action==="delete"||!["delete","approve","order"].includes(t.action));if(["purchase_admin","supply_chain_admin"].includes(e.role))return o;if(["building_admin","inventory_admin","purchase_applicant"].includes(e.role)){if(e.role==="purchase_applicant"&&["approve","notify","refresh"].includes(t.action))return!1;let r=e.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:e.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],n=$o(t.building);return r.includes(t.module)&&!!n.length&&n.every(s=>(e.buildings||[e.purchaseBuilding]).includes(s))}return!1}function Qx(e,t){return bp(e,t,!1)}function YT(e){let t=structuredClone({role:e.role,purchaseBuilding:e.purchaseBuilding,buildings:e.buildings,specialties:e.specialties,personalRules:e.personalRules,effectiveAuthorization:e.effectiveAuthorization,permissionContext:e.permissionContext}),a=(t.personalRules===void 0||pc(t.personalRules))&&(!t.effectiveAuthorization||kp(t.effectiveAuthorization,t.role==="admin"));return o=>a?bp(t,o,!0):{allowed:!1,source:"none"}}function bp(e,t,a){let o=yp.find(u=>u.id===t.module);if(!o||!o.actions.includes(t.action)||!a&&e.personalRules!==void 0&&!pc(e.personalRules))return{allowed:!1,source:"none"};if(t.module==="inventory"&&t.action==="borrow"){let u=e.effectiveAuthorization;if(u&&!a&&!kp(u,e.role==="admin"))return{allowed:!1,source:"none"};let f=(u?[...u.overrides.rules,...u.baseline.rules,...(u.baseline.grantSnapshots||[]).flatMap(b=>[...b.baseline.rules,...b.overrides.rules,...(b.overrideLayers||[]).flatMap(y=>y.rules)])]:e.personalRules||[]).filter(b=>b.module==="inventory"&&b.actions.includes("borrow")),m=$o(t.building),h=Mr(t.specialty);if(f.length&&m.length&&h.length&&m.length*h.length>1){let b=m.flatMap(y=>h.map(x=>bp(e,{...t,building:y,specialty:x},!0)));return b.find(y=>!y.allowed)||b[0]}f.some(b=>as(b,t)||vp(b,t))||(t={...t,action:"create"})}if(e.effectiveAuthorization)return KT(e,t,a);let r=e.personalRules||[],n=r.filter(u=>as(u,t)),s=$o(t.building),l=Mr(t.specialty);if(o.scoped&&r.some(u=>u.module===t.module&&u.actions.includes(t.action)&&(u.buildings!==null&&!s.length||u.specialties!==null&&!l.length)))return{allowed:!1,source:"none"};let i=o.scoped&&s.length&&l.length?s.flatMap(u=>l.map(d=>({...t,building:u,specialty:d}))):[t];return i.some(u=>r.some(d=>d.effect==="deny"&&as(d,u)))?{allowed:!1,source:"deny"}:i.every(u=>Ul(e,u)||r.some(d=>d.effect==="allow"&&as(d,u)))?{allowed:!0,source:n.some(u=>u.effect==="allow")||!Ul(e,t)?"allow":"role"}:{allowed:!1,source:"none"}}function KT(e,t,a=!1){let o=e.effectiveAuthorization,r=Jo(t.module);if(!a&&!kp(o,e.role==="admin"))return{allowed:!1,source:"none"};if(e.role==="admin")return{allowed:!0,source:"role"};let n=$o(t.building),s=Mr(t.specialty),l=o.baseline.grantSnapshots||[],u=(r.scoped&&n.length&&s.length?n.flatMap(d=>s.map(f=>({...t,building:d,specialty:f}))):[t]).map(d=>{let f=jx(o.overrides,d,e,o.baseline);if(f)return f;let m=[Xx(o.baseline,e,d),...l.map(h=>{let b={...e,purchaseBuilding:h.scope.building,buildings:h.scope.buildings,specialties:h.scope.specialties};for(let y of[...h.overrideLayers||[]].reverse().concat([h.overrides])){let x=jx(y,d,b,h.baseline);if(x)return x}return Xx(h.baseline,b,d)})];return m.find(h=>h.allowed)||m.find(h=>h.source==="deny")||{allowed:!1,source:"none"}});return u.some(d=>!d.allowed)?{allowed:!1,source:u.some(d=>d.source==="deny")?"deny":"none"}:{allowed:!0,source:u.some(d=>d.source==="allow")?"allow":"role"}}function Vx(e,t){return!!e&&pc(e.rules)&&mc(e.pages)&&(e.nativeRole===null||Hx.includes(e.nativeRole))&&(t||e.nativeRole!=="admin")}function hp(e){return!!e&&pc(e.rules)&&mc(e.allowPages)&&mc(e.denyPages)}function kp(e,t=!1){if(!e||!["follow","independent"].includes(e.mode)||!Vx(e.baseline,t)||!hp(e.overrides))return!1;let a=e.baseline.grantSnapshots;return a===void 0||Array.isArray(a)&&a.length<=8&&a.every(o=>!!o&&Vx(o.baseline,t)&&!("grantSnapshots"in o.baseline)&&hp(o.overrides)&&(o.overrideLayers===void 0||Array.isArray(o.overrideLayers)&&o.overrideLayers.length<=8&&o.overrideLayers.every(hp))&&!!o.scope&&_x(o.baseline.nativeRole||"guest",o.scope.building,o.scope.buildings)&&(o.scope.specialties===void 0||gp(o.scope.specialties,ql))&&(!["professional_admin","professional_engineer"].includes(o.baseline.nativeRole||"")||!!o.scope.specialties?.length))}function Wx(e,t,a){let o=Jo(a.module);return a.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(a.module)?e.nativeRole!==null&&Ul({...t,role:e.nativeRole},a):!o.scoped||a.module==="exhaust_valves"?!0:e.nativeRole===null?!1:Yx(e,t,a)}function Yx(e,t,a){if(e.nativeRole===null||!Jo(a.module).scoped)return!0;let o=t.buildings||(t.purchaseBuilding?[t.purchaseBuilding]:[]),r=$o(a.building),n=Mr(a.specialty);return(!dp(e.nativeRole)||r.length>0&&r.every(s=>o.includes(s)))&&(!["professional_admin","professional_engineer"].includes(e.nativeRole)||n.length>0&&n.every(s=>t.specialties?.includes(s)))}function jx(e,t,a,o){let r=Jo(t.module).page,n=e.rules.filter(s=>as(s,t));if(e.denyPages.includes(r)||e.rules.some(s=>vp(s,t)))return{allowed:!1,source:"deny"};if(n.some(s=>s.effect==="allow"))return{allowed:!0,source:"allow"};if(t.action==="read"&&e.allowPages.includes(r)&&Wx(o,a,t))return{allowed:!0,source:"allow"}}function Xx(e,t,a){let o=e.rules.filter(n=>as(n,a));if(e.rules.some(n=>vp(n,a)))return{allowed:!1,source:"deny"};if(o.some(n=>n.effect==="allow")&&Yx(e,t,a))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(a.module)){let n=e.nativeRole!==null&&Ul({...t,role:e.nativeRole},a);return{allowed:n,source:n?"role":"none"}}let r=a.action==="read"?e.pages.includes(Jo(a.module).page)&&Wx(e,t,a):e.nativeRole!==null&&Ul({...t,role:e.nativeRole,personalRules:[],effectiveAuthorization:void 0},a);return{allowed:r,source:r?"role":"none"}}function Kx(e,t){return ZT(YT(e),t)}function ZT(e,t){return Jo(t.module)?Jo(t.module).scoped?$n.some(a=>ql.some(o=>e({...t,building:a,specialty:o}).allowed)):e(t).allowed:!1}function ja(e,t,a){return!e.effectiveAuthorization||e.stocktakeReadOnly&&t!=="read"&&t!=="export"?!1:a?Qx(e,{module:"stocktake",action:t,building:a.building,specialty:a.specialty}).allowed:Kx(e,{module:"stocktake",action:t})}function go(e,t,a){return ja(e,t)&&a.every(o=>ja(e,t,o.inventory))}function hc(e,t){if(!t?.latestBulk)return!1;let a=t.latestBulk.recordIds;if(!a)return go(e,"delete",t.lines);if(a.length!==t.latestBulk.count||new Set(a).size!==a.length)return!1;let o=a.map(r=>t.lines.find(n=>n.inventory.recordId===r));return o.every(r=>!!r)&&go(e,"delete",o)}var z=R(Q(),1);var yc=R(Q());var Zx=e=>e.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),JT=e=>e.replace(/^([A-Z])|[\s-_]+(\w)/g,(t,a,o)=>o?o.toUpperCase():a.toLowerCase()),xp=e=>{let t=JT(e);return t.charAt(0).toUpperCase()+t.slice(1)},gc=(...e)=>e.filter((t,a,o)=>!!t&&t.trim()!==""&&o.indexOf(t)===a).join(" ").trim(),Jx=e=>{for(let t in e)if(t.startsWith("aria-")||t==="role"||t==="title")return!0};var zl=R(Q());var $x={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"};var eS=(0,zl.forwardRef)(({color:e="currentColor",size:t=24,strokeWidth:a=2,absoluteStrokeWidth:o,className:r="",children:n,iconNode:s,...l},i)=>(0,zl.createElement)("svg",{ref:i,...$x,width:t,height:t,stroke:e,strokeWidth:o?Number(a)*24/Number(t):a,className:gc("lucide",r),...!n&&!Jx(l)&&{"aria-hidden":"true"},...l},[...s.map(([u,d])=>(0,zl.createElement)(u,d)),...Array.isArray(n)?n:[n]]));var Ce=(e,t)=>{let a=(0,yc.forwardRef)(({className:o,...r},n)=>(0,yc.createElement)(eS,{ref:n,iconNode:t,className:gc(`lucide-${Zx(xp(e))}`,`lucide-${e}`,o),...r}));return a.displayName=xp(e),a};var $T=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],Hl=Ce("arrow-left",$T);var eR=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],Fl=Ce("camera",eR);var tR=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Br=Ce("chevron-left",tR);var aR=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],_r=Ce("chevron-right",aR);var oR=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],er=Ce("clipboard-check",oR);var rR=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],Gl=Ce("download",rR);var nR=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],Vl=Ce("image-off",nR);var sR=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],jl=Ce("images",sR);var lR=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],Xl=Ce("list-restart",lR);var iR=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],Qt=Ce("loader-circle",iR);var uR=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],Ql=Ce("refresh-cw",uR);var cR=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],Wl=Ce("rotate-cw",cR);var dR=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Yl=Ce("search",dR);var fR=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],qr=Ce("x",fR);var Nr=R(Q(),1);var Ur=R(ee(),1),Sp=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:at("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",e),...t}));Sp.displayName="Card";var Lp=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:at("flex flex-col space-y-1.5 p-6",e),...t}));Lp.displayName="CardHeader";var mR=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:at("text-2xl font-semibold leading-none tracking-tight",e),...t}));mR.displayName="CardTitle";var pR=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:at("text-sm text-muted-foreground",e),...t}));pR.displayName="CardDescription";var hR=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:at("p-6 pt-0",e),...t}));hR.displayName="CardContent";var gR=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:at("flex items-center p-6 pt-0",e),...t}));gR.displayName="CardFooter";var tS=R(ee(),1),yR=Ju("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function zr({className:e,variant:t,color:a,asChild:o=!1,...r}){return(0,tS.jsx)(o?Zu:"span",{"data-slot":"badge",className:at(yR({variant:t,color:a}),e),...r})}var tr=R(ee(),1);function aS({title:e,updatedAt:t,actions:a}){return(0,tr.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,tr.jsxs)("div",{className:"flex items-center gap-3",children:[(0,tr.jsx)(er,{"aria-hidden":"true",className:"size-7"}),(0,tr.jsxs)("div",{children:[(0,tr.jsx)("h1",{className:"text-xl font-semibold",children:e}),(0,tr.jsxs)("p",{className:"text-xs text-blue-100",children:["\u6570\u636E\u66F4\u65B0\u65F6\u95F4\uFF1A",t]})]})]}),a]})}var Kl="/api/inventory-management/stocktake";function Cp(e,t,a){let o=new URLSearchParams({...e,id:t,variant:a});return`${Kl}/photo?${o}`}async function oS(e,t,a,o,r){let n=new FormData;for(let[l,i]of Object.entries({...e,source:a,clientMutationId:o}))n.append(l,i);n.append("file",t);let{data:s}=await Va({url:`${Kl}/photo`,method:"POST",data:n,timeout:9e4,signal:r});if(typeof s?.id!="string"||!s.id||s.source!==a||typeof s.uploadedAt!="string"||!Number.isFinite(Date.parse(s.uploadedAt))||typeof s.uploadedBy!="string"||!s.uploadedBy)throw new Error("\u672A\u53D6\u5F97\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5");return s}async function Zl(e,t){return(await Va({url:`${Kl}/${e}`,method:"GET",params:t,timeout:2e4})).data}async function os(e,t,a=2e4){return(await Va({url:`${Kl}/${e}`,method:"POST",data:t,timeout:a})).data}async function rS(e){let t=await Va({url:`${Kl}/people`,method:"GET",params:{query:e,limit:30},timeout:6e4});if(!Array.isArray(t.data))throw new Error("\u76D8\u70B9\u4EBA\u5458\u641C\u7D22\u8FD4\u56DE\u683C\u5F0F\u65E0\u6548");return t.data}var Ip=e=>Zl("overview",{month:e}),nS=(e,t,a)=>Zl("export",{month:e,building:t,scope:a});async function Jl(e,t,a="sample"){let o=await Zl("sheet",{month:e,building:t,scope:a});if(o===""||o===null)return null;if(!o||typeof o!="object"||!Array.isArray(o.lines))throw new Error("\u76D8\u70B9\u6E05\u5355\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");if(o.month!==e||o.building!==t||(o.scope??"sample")!==a)throw new Error("\u8FD4\u56DE\u7684\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u3001\u697C\u680B\u6216\u76D8\u70B9\u7C7B\u578B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u91CD\u8BD5");return o.scope?o:{...o,scope:a}}var sS=e=>os("generate",e),lS=e=>Zl("bulk-status",{id:e.id,month:e.month,building:e.building});async function wp(e,t){let a=Date.now()+12e4;for(;;){if(t?.(e),e.status==="error")throw new Error(e.error||"\u6279\u91CF\u786E\u8BA4\u5931\u8D25\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u8BD5");if(e.status==="success"){let o=await Jl(e.month,e.building,"review");if(!o)throw new Error("\u6279\u91CF\u786E\u8BA4\u7ED3\u679C\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u65B0\u67E5\u8BE2");return o}if(!["queued","running"].includes(e.status))throw new Error("\u6279\u91CF\u786E\u8BA4\u4EFB\u52A1\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38");if(Date.now()>=a)throw new Error("\u4EFB\u52A1\u4ECD\u5728\u540E\u53F0\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u67E5\u8BE2\u539F\u4EFB\u52A1\u7ED3\u679C");await new Promise(o=>setTimeout(o,2e3));try{e=await lS(e)}catch{throw new Error("\u4EFB\u52A1\u7ED3\u679C\u67E5\u8BE2\u5931\u8D25\uFF0C\u539F\u4EFB\u52A1\u7EE7\u7EED\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u65B0\u67E5\u8BE2")}}}async function iS(e,t){let a;try{a=await os("bulk-confirm",e)}catch(o){try{a=await lS({...e,id:e.clientMutationId})}catch{throw o}}return"lines"in a&&Array.isArray(a.lines)?a:wp(a,t)}var uS=e=>os("bulk-undo",e),cS=(e,t,a)=>Zl("sync-status",{month:e,building:t,scope:a}),dS=e=>os("retry-sync",e);async function fS(e,t){try{return await os(e,t,35e3)}catch(a){let o=a;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(o?.code||"")&&o?.name!=="TimeoutError"&&![502,503,504].includes(o?.response?.status||0))throw a;let r=await Jl(t.month,t.building,t.scope).catch(()=>null),n=r?.lines.find(s=>s.inventory.recordId===t.recordId);if(r&&n?.version===t.expectedVersion+1&&n.sync?.clientMutationId===t.clientMutationId&&n.sync.version===n.version)return{line:n,sheetVersion:r.version};throw a}}var mS=e=>os("complete",e);function gS(e){return JSON.stringify([e.accountId||e.principalFingerprint||"",e.impersonation?.actorAccountId||"",e.authorizationVersion??null,e.role,e.purchaseBuilding,e.buildings||[],e.specialties||[],e.effectiveAuthorization||null,e.personalRules||[]])}var vR="inventory-stocktake-drafts:v1:";function bR(e){let t=2166136261;for(let a=0;a<e.length;a++)t=Math.imul(t^e.charCodeAt(a),16777619);return(t>>>0).toString(16)}function yo(e){return!!(e&&typeof e=="object"&&!Array.isArray(e))}function Ap(e){return!yo(e)||typeof e.quantity!="string"||e.quantity.length>100||typeof e.note!="string"||e.note.length>1e3||typeof e.dirty!="boolean"||e.baseVersion!==void 0&&(!Number.isSafeInteger(e.baseVersion)||e.baseVersion<0)||e.quantityUnit!==void 0&&typeof e.quantityUnit!="string"||e.person!==null&&(!yo(e.person)||typeof e.person.recordId!="string"||typeof e.person.openId!="string"||typeof e.person.name!="string")?!1:e.retry===null||yo(e.retry)&&typeof e.retry.signature=="string"&&yo(e.retry.request)&&typeof e.retry.request.clientMutationId=="string"&&!!e.retry.request.clientMutationId}function pS(e,t){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(e))return!1;if(!t.retry)return!0;try{let[a,o]=JSON.parse(t.retry.signature),{clientMutationId:r,...n}=t.retry.request;return["draft","confirm","refresh-line"].includes(a)&&JSON.stringify(o)===JSON.stringify(n)&&e===`${n.scope||"sample"}:${n.month}:${n.building}:${n.recordId}`}catch{return!1}}function hS(e,t){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(e)||!yo(t))return!1;if(t.retry!==null){if(!yo(t.retry)||!yo(t.retry.request)||typeof t.retry.signature!="string")return!1;let{clientMutationId:a,...o}=t.retry.request;if(typeof a!="string"||!a||!Number.isSafeInteger(o.expectedVersion)||!Array.isArray(o.lines)||!o.lines.length||o.scope!=="review"||e!==`bulk:review:${o.month}:${o.building}`||JSON.stringify(o)!==t.retry.signature)return!1}return t.accepted!==null&&(!yo(t.accepted)||typeof t.accepted.id!="string"||!t.accepted.id||e!==`bulk:review:${t.accepted.month}:${t.accepted.building}`||!["queued","running","success","error"].includes(t.accepted.status))?!1:!!(t.retry||t.accepted)}var it=class extends Map{constructor(a,o){super();Qa(this,"errors",new Map);Qa(this,"blocked",new Map);Qa(this,"tasks",new Map);Qa(this,"owner");Qa(this,"permission");Qa(this,"prefix");Qa(this,"storage");Qa(this,"hasIdentity");this.hasIdentity=!!(a.accountId||a.principalFingerprint),this.owner=JSON.stringify([a.accountId||a.principalFingerprint||"",a.impersonation?.actorAccountId||""]),this.permission=JSON.stringify([a.authorizationVersion??null,a.role,a.purchaseBuilding,a.buildings||[],a.specialties||[],a.effectiveAuthorization||null,a.personalRules||[]]);let r=vR+encodeURIComponent(this.owner)+":";this.prefix=r+bR(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!a.accountId&&!a.principalFingerprint))try{for(let n=0;n<this.storage.length;n++){let s=this.storage.key(n);if(s?.startsWith(r))try{let l=JSON.parse(this.storage.getItem(s)||"null");if(!yo(l)||l.version!==1||l.owner!==this.owner||typeof l.key!="string")throw new Error("invalid");if(l.permission!==this.permission){this.blocked.set(l.key,[...this.blocked.get(l.key)||[],s]);continue}if(s!==this.prefix+encodeURIComponent(l.key))throw new Error("invalid");if(l.key.startsWith("bulk:")&&hS(l.key,l.value))this.tasks.set(l.key,l.value);else if(Ap(l.value)&&pS(l.key,l.value))super.set(l.key,l.value);else throw new Error("invalid")}catch{this.errors.set("*","\u76D8\u70B9\u6062\u590D\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\u540E\u7EE7\u7EED")}}}catch{this.errors.set("*","\u672C\u6D4F\u89C8\u5668\u6682\u4E0D\u80FD\u8BFB\u53D6\u76D8\u70B9\u8349\u7A3F\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u540E\u91CD\u8BD5")}}issue(a){return this.errors.get("*")||this.errors.get(a)||(this.blocked.has(a)?"\u8BE5\u6761\u76D8\u70B9\u6709\u6743\u9650\u53D8\u66F4\u524D\u7684\u672A\u5B8C\u6210\u8BF7\u6C42\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559":"")}recoveryBlocked(a){return this.errors.has("*")||this.blocked.has(a)}write(a,o){if(!this.recoveryBlocked(a))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let r=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:a,value:o});if(r.length>2e6)throw new Error("too large");let n=this.prefix+encodeURIComponent(a);if(this.storage.setItem(n,r),this.storage.getItem(n)!==r)throw new Error("readback");this.errors.delete(a)}catch{this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u672A\u80FD\u5B89\u5168\u4FDD\u5B58\u5230\u6D4F\u89C8\u5668\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u5E76\u91CD\u8BD5\uFF1B\u672C\u6B21\u4E0D\u4F1A\u63D0\u4EA4")}}set(a,o){return!Ap(o)||!pS(a,o)?(this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u683C\u5F0F\u65E0\u6548\uFF0C\u672A\u63D0\u4EA4"),this):(this.write(a,o),super.set(a,o),this)}delete(a){if(this.recoveryBlocked(a))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(a);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(a)}catch{return this.errors.set(a,"\u672C\u5730\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),!1}return super.delete(a)}canDiscardObsoleteDraft(a){let o=this.blocked.get(a);if(!o?.length||!this.storage||this.errors.has("*")||a.startsWith("bulk:"))return!1;try{return o.every(r=>{let n=JSON.parse(this.storage.getItem(r)||"null");return n?.owner===this.owner&&n.key===a&&Ap(n.value)&&n.value.retry===null})}catch{return!1}}discardObsoleteDraft(a){if(!this.canDiscardObsoleteDraft(a))return!1;try{for(let o of this.blocked.get(a)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(a),this.errors.delete(a),!0}catch{return!1}}clearConfirmed(a){try{for(let o of this.blocked.get(a)||[])this.storage?.removeItem(o);this.blocked.delete(a)}catch{this.errors.set(a,"\u5DF2\u786E\u8BA4\u7ED3\u679C\u7684\u65E7\u6062\u590D\u8BB0\u5F55\u6E05\u7406\u5931\u8D25\uFF0C\u8BF7\u5237\u65B0\u6838\u5BF9");return}this.delete(a)}saveTask(a,o){if(!hS(a,o)){this.errors.set(a,"\u539F\u6279\u91CF\u76D8\u70B9\u8BF7\u6C42\u683C\u5F0F\u65E0\u6CD5\u6838\u9A8C\uFF0C\u5DF2\u4FDD\u7559\u539F\u8BB0\u5F55");return}this.write(a,o),this.tasks.set(a,o)}readTask(a){return this.issue(a)?null:this.tasks.get(a)||null}deleteTask(a){this.delete(a),this.tasks.delete(a)}assertSaved(a){let o=this.issue(a);if(o)throw new Error(o);if(!this.storage)throw new Error("\u76D8\u70B9\u8BF7\u6C42\u65E0\u6CD5\u5B89\u5168\u4FDD\u5B58\uFF0C\u672C\u6B21\u672A\u63D0\u4EA4")}};function yS(e,t,a,o){return a||{signature:JSON.stringify([e,t]),request:{...t,clientMutationId:o()}}}function vS(e,t,a,o){if(a.status==="confirmed"){e instanceof it?e.clearConfirmed(t):e.delete(t);return}let r=hi(a,o);r?e.set(t,{...o,baseVersion:a.version,quantityUnit:a.inventory.unit,dirty:r,retry:null}):e.delete(t)}function bS(e,t,a){return!a||e.get(t)?.retry||e instanceof it&&e.recoveryBlocked(t)?!1:(e.delete(t),!e.has(t)&&!(e instanceof it&&e.issue(t)))}var gt=R(Q(),1);var la=R(Q(),1);var Da=R(ee(),1);function vc({value:e,onChange:t,search:a,disabled:o,label:r}){let[n,s]=(0,la.useState)(""),[l,i]=(0,la.useState)([]),[u,d]=(0,la.useState)("idle"),[f,m]=(0,la.useState)(!1),[h,b]=(0,la.useState)(0),y=(0,la.useRef)(0),x=(0,la.useId)();return(0,la.useEffect)(()=>{e&&(s(""),m(!1))},[e]),(0,la.useEffect)(()=>{let c=++y.current;if(!f||e||!n.trim()){d("idle");return}d("loading"),i([]);let p=window.setTimeout(()=>{a(n.trim()).then(g=>{y.current===c&&(i(g),d("ready"))}).catch(()=>{y.current===c&&d("error")})},180);return()=>{window.clearTimeout(p),y.current===c&&y.current++}},[n,f,e,a,h]),(0,Da.jsxs)("div",{className:"stocktake-person",onBlur:c=>{c.currentTarget.contains(c.relatedTarget)||m(!1)},children:[(0,Da.jsx)(Ra,{"aria-label":r,role:"combobox","aria-expanded":f&&!e&&!!n.trim(),"aria-controls":x,"aria-autocomplete":"list",value:e?.name??n,disabled:o,placeholder:"\u59D3\u540D / \u5DE5\u53F7",autoComplete:"off",onFocus:()=>m(!0),onKeyDown:c=>{c.key==="Escape"&&m(!1)},onChange:c=>{y.current++,s(c.target.value),m(!0),t(null)}}),f&&!e&&n.trim()&&(0,Da.jsxs)("div",{id:x,className:"stocktake-person-results",role:"listbox","aria-label":"\u5728\u804C\u5458\u5DE5",children:[u==="loading"&&(0,Da.jsx)("p",{role:"status",children:"\u67E5\u627E\u4E2D\u2026"}),u==="error"&&(0,Da.jsx)("button",{type:"button",onClick:()=>b(c=>c+1),children:"\u641C\u7D22\u5931\u8D25\uFF0C\u91CD\u8BD5"}),u==="ready"&&(l.length?l.map(c=>(0,Da.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{y.current++,t(c),s(""),m(!1)},children:[(0,Da.jsx)("span",{children:c.name}),(0,Da.jsx)("small",{children:[c.employeeNo,c.building,c.position].filter(Boolean).join(" \xB7 ")})]},`${c.recordId}:${c.openId}`)):(0,Da.jsx)("p",{children:"\u65E0\u5339\u914D\u5728\u804C\u5458\u5DE5"}))]})]})}var Kt=R(Q(),1);var jr=R(Q(),1),qL=R(Ls(),1);var Ee=R(Q(),1);var NM=!!(typeof window<"u"&&window.document&&window.document.createElement);function Xa(e,t,{checkForDefaultPrevented:a=!0}={}){return function(r){if(e?.(r),a===!1||!r.defaultPrevented)return t?.(r)}}var Sa=R(Q(),1),Tp=R(ee(),1);function kS(e,t){let a=Sa.createContext(t),o=n=>{let{children:s,...l}=n,i=Sa.useMemo(()=>l,Object.values(l));return(0,Tp.jsx)(a.Provider,{value:i,children:s})};o.displayName=e+"Provider";function r(n){let s=Sa.useContext(a);if(s)return s;if(t!==void 0)return t;throw new Error(`\`${n}\` must be used within \`${e}\``)}return[o,r]}function xS(e,t=[]){let a=[];function o(n,s){let l=Sa.createContext(s),i=a.length;a=[...a,s];let u=f=>{let{scope:m,children:h,...b}=f,y=m?.[e]?.[i]||l,x=Sa.useMemo(()=>b,Object.values(b));return(0,Tp.jsx)(y.Provider,{value:x,children:h})};u.displayName=n+"Provider";function d(f,m){let h=m?.[e]?.[i]||l,b=Sa.useContext(h);if(b)return b;if(s!==void 0)return s;throw new Error(`\`${f}\` must be used within \`${n}\``)}return[u,d]}let r=()=>{let n=a.map(s=>Sa.createContext(s));return function(l){let i=l?.[e]||n;return Sa.useMemo(()=>({[`__scope${e}`]:{...l,[e]:i}}),[l,i])}};return r.scopeName=e,[o,kR(r,...t)]}function kR(...e){let t=e[0];if(e.length===1)return t;let a=()=>{let o=e.map(r=>({useScope:r(),scopeName:r.scopeName}));return function(n){let s=o.reduce((l,{useScope:i,scopeName:u})=>{let f=i(n)[`__scope${u}`];return{...l,...f}},{});return Sa.useMemo(()=>({[`__scope${t.scopeName}`]:s}),[s])}};return a.scopeName=t.scopeName,a}var Rp=R(Q(),1);var SS=R(Q(),1),vo=globalThis?.document?SS.useLayoutEffect:()=>{};var xR=Rp[" useId ".trim().toString()]||(()=>{}),SR=0;function bc(e){let[t,a]=Rp.useState(xR());return vo(()=>{e||a(o=>o??String(SR++))},[e]),e||(t?`radix-${t}`:"")}var La=R(Q(),1);var kc=R(Q(),1);var LR=La[" useInsertionEffect ".trim().toString()]||vo;function LS({prop:e,defaultProp:t,onChange:a=()=>{},caller:o}){let[r,n,s]=CR({defaultProp:t,onChange:a}),l=e!==void 0,i=l?e:r;{let d=La.useRef(e!==void 0);La.useEffect(()=>{let f=d.current;f!==l&&console.warn(`${o} is changing from ${f?"controlled":"uncontrolled"} to ${l?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),d.current=l},[l,o])}let u=La.useCallback(d=>{if(l){let f=IR(d)?d(e):d;f!==e&&s.current?.(f)}else n(d)},[l,e,n,s]);return[i,u]}function CR({defaultProp:e,onChange:t}){let[a,o]=La.useState(e),r=La.useRef(a),n=La.useRef(t);return LR(()=>{n.current=t},[t]),La.useEffect(()=>{r.current!==a&&(n.current?.(a),r.current=a)},[a,r]),[a,o,n]}function IR(e){return typeof e=="function"}var jM=Symbol("RADIX:SYNC_STATE");var He=R(Q(),1);var IS=R(Q(),1),wS=R(Ls(),1);var ut=R(Q(),1);var xc=R(ee(),1);function CS(e){let t=wR(e),a=ut.forwardRef((o,r)=>{let{children:n,...s}=o,l=ut.Children.toArray(n),i=l.find(TR);if(i){let u=i.props.children,d=l.map(f=>f===i?ut.Children.count(u)>1?ut.Children.only(null):ut.isValidElement(u)?u.props.children:null:f);return(0,xc.jsx)(t,{...s,ref:r,children:ut.isValidElement(u)?ut.cloneElement(u,void 0,d):null})}return(0,xc.jsx)(t,{...s,ref:r,children:n})});return a.displayName=`${e}.Slot`,a}function wR(e){let t=ut.forwardRef((a,o)=>{let{children:r,...n}=a;if(ut.isValidElement(r)){let s=ER(r),l=RR(n,r.props);return r.type!==ut.Fragment&&(l.ref=o?Rr(o,s):s),ut.cloneElement(r,l)}return ut.Children.count(r)>1?ut.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var AR=Symbol("radix.slottable");function TR(e){return ut.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===AR}function RR(e,t){let a={...t};for(let o in t){let r=e[o],n=t[o];/^on[A-Z]/.test(o)?r&&n?a[o]=(...l)=>{let i=n(...l);return r(...l),i}:r&&(a[o]=r):o==="style"?a[o]={...r,...n}:o==="className"&&(a[o]=[r,n].filter(Boolean).join(" "))}return{...e,...a}}function ER(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var AS=R(ee(),1),OR=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],ia=OR.reduce((e,t)=>{let a=CS(`Primitive.${t}`),o=IS.forwardRef((r,n)=>{let{asChild:s,...l}=r,i=s?a:t;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,AS.jsx)(i,{...l,ref:n})});return o.displayName=`Primitive.${t}`,{...e,[t]:o}},{});function TS(e,t){e&&wS.flushSync(()=>e.dispatchEvent(t))}var rs=R(Q(),1);function ar(e){let t=rs.useRef(e);return rs.useEffect(()=>{t.current=e}),rs.useMemo(()=>(...a)=>t.current?.(...a),[])}var RS=R(Q(),1);function ES(e,t=globalThis?.document){let a=ar(e);RS.useEffect(()=>{let o=r=>{r.key==="Escape"&&a(r)};return t.addEventListener("keydown",o,{capture:!0}),()=>t.removeEventListener("keydown",o,{capture:!0})},[a,t])}var Op=R(ee(),1),DR="DismissableLayer",Ep="dismissableLayer.update",PR="dismissableLayer.pointerDownOutside",MR="dismissableLayer.focusOutside",OS,PS=He.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Dp=He.forwardRef((e,t)=>{let{disableOutsidePointerEvents:a=!1,onEscapeKeyDown:o,onPointerDownOutside:r,onFocusOutside:n,onInteractOutside:s,onDismiss:l,...i}=e,u=He.useContext(PS),[d,f]=He.useState(null),m=d?.ownerDocument??globalThis?.document,[,h]=He.useState({}),b=Ta(t,S=>f(S)),y=Array.from(u.layers),[x]=[...u.layersWithOutsidePointerEventsDisabled].slice(-1),c=y.indexOf(x),p=d?y.indexOf(d):-1,g=u.layersWithOutsidePointerEventsDisabled.size>0,k=p>=c,C=qR(S=>{let L=S.target,E=[...u.branches].some(P=>P.contains(L));!k||E||(r?.(S),s?.(S),S.defaultPrevented||l?.())},m),w=NR(S=>{let L=S.target;[...u.branches].some(P=>P.contains(L))||(n?.(S),s?.(S),S.defaultPrevented||l?.())},m);return ES(S=>{p===u.layers.size-1&&(o?.(S),!S.defaultPrevented&&l&&(S.preventDefault(),l()))},m),He.useEffect(()=>{if(d)return a&&(u.layersWithOutsidePointerEventsDisabled.size===0&&(OS=m.body.style.pointerEvents,m.body.style.pointerEvents="none"),u.layersWithOutsidePointerEventsDisabled.add(d)),u.layers.add(d),DS(),()=>{a&&u.layersWithOutsidePointerEventsDisabled.size===1&&(m.body.style.pointerEvents=OS)}},[d,m,a,u]),He.useEffect(()=>()=>{d&&(u.layers.delete(d),u.layersWithOutsidePointerEventsDisabled.delete(d),DS())},[d,u]),He.useEffect(()=>{let S=()=>h({});return document.addEventListener(Ep,S),()=>document.removeEventListener(Ep,S)},[]),(0,Op.jsx)(ia.div,{...i,ref:b,style:{pointerEvents:g?k?"auto":"none":void 0,...e.style},onFocusCapture:Xa(e.onFocusCapture,w.onFocusCapture),onBlurCapture:Xa(e.onBlurCapture,w.onBlurCapture),onPointerDownCapture:Xa(e.onPointerDownCapture,C.onPointerDownCapture)})});Dp.displayName=DR;var BR="DismissableLayerBranch",_R=He.forwardRef((e,t)=>{let a=He.useContext(PS),o=He.useRef(null),r=Ta(t,o);return He.useEffect(()=>{let n=o.current;if(n)return a.branches.add(n),()=>{a.branches.delete(n)}},[a.branches]),(0,Op.jsx)(ia.div,{...e,ref:r})});_R.displayName=BR;function qR(e,t=globalThis?.document){let a=ar(e),o=He.useRef(!1),r=He.useRef(()=>{});return He.useEffect(()=>{let n=l=>{if(l.target&&!o.current){let u=function(){MS(PR,a,d,{discrete:!0})};var i=u;let d={originalEvent:l};l.pointerType==="touch"?(t.removeEventListener("click",r.current),r.current=u,t.addEventListener("click",r.current,{once:!0})):u()}else t.removeEventListener("click",r.current);o.current=!1},s=window.setTimeout(()=>{t.addEventListener("pointerdown",n)},0);return()=>{window.clearTimeout(s),t.removeEventListener("pointerdown",n),t.removeEventListener("click",r.current)}},[t,a]),{onPointerDownCapture:()=>o.current=!0}}function NR(e,t=globalThis?.document){let a=ar(e),o=He.useRef(!1);return He.useEffect(()=>{let r=n=>{n.target&&!o.current&&MS(MR,a,{originalEvent:n},{discrete:!1})};return t.addEventListener("focusin",r),()=>t.removeEventListener("focusin",r)},[t,a]),{onFocusCapture:()=>o.current=!0,onBlurCapture:()=>o.current=!1}}function DS(){let e=new CustomEvent(Ep);document.dispatchEvent(e)}function MS(e,t,a,{discrete:o}){let r=a.originalEvent.target,n=new CustomEvent(e,{bubbles:!1,cancelable:!0,detail:a});t&&r.addEventListener(e,t,{once:!0}),o?TS(r,n):r.dispatchEvent(n)}var Ca=R(Q(),1);var US=R(ee(),1),Pp="focusScope.autoFocusOnMount",Mp="focusScope.autoFocusOnUnmount",BS={bubbles:!1,cancelable:!0},UR="FocusScope",Bp=Ca.forwardRef((e,t)=>{let{loop:a=!1,trapped:o=!1,onMountAutoFocus:r,onUnmountAutoFocus:n,...s}=e,[l,i]=Ca.useState(null),u=ar(r),d=ar(n),f=Ca.useRef(null),m=Ta(t,y=>i(y)),h=Ca.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Ca.useEffect(()=>{if(o){let p=function(w){if(h.paused||!l)return;let S=w.target;l.contains(S)?f.current=S:or(f.current,{select:!0})},g=function(w){if(h.paused||!l)return;let S=w.relatedTarget;S!==null&&(l.contains(S)||or(f.current,{select:!0}))},k=function(w){if(document.activeElement===document.body)for(let L of w)L.removedNodes.length>0&&or(l)};var y=p,x=g,c=k;document.addEventListener("focusin",p),document.addEventListener("focusout",g);let C=new MutationObserver(k);return l&&C.observe(l,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",p),document.removeEventListener("focusout",g),C.disconnect()}}},[o,l,h.paused]),Ca.useEffect(()=>{if(l){qS.add(h);let y=document.activeElement;if(!l.contains(y)){let c=new CustomEvent(Pp,BS);l.addEventListener(Pp,u),l.dispatchEvent(c),c.defaultPrevented||(zR(jR(zS(l)),{select:!0}),document.activeElement===y&&or(l))}return()=>{l.removeEventListener(Pp,u),setTimeout(()=>{let c=new CustomEvent(Mp,BS);l.addEventListener(Mp,d),l.dispatchEvent(c),c.defaultPrevented||or(y??document.body,{select:!0}),l.removeEventListener(Mp,d),qS.remove(h)},0)}}},[l,u,d,h]);let b=Ca.useCallback(y=>{if(!a&&!o||h.paused)return;let x=y.key==="Tab"&&!y.altKey&&!y.ctrlKey&&!y.metaKey,c=document.activeElement;if(x&&c){let p=y.currentTarget,[g,k]=HR(p);g&&k?!y.shiftKey&&c===k?(y.preventDefault(),a&&or(g,{select:!0})):y.shiftKey&&c===g&&(y.preventDefault(),a&&or(k,{select:!0})):c===p&&y.preventDefault()}},[a,o,h.paused]);return(0,US.jsx)(ia.div,{tabIndex:-1,...s,ref:m,onKeyDown:b})});Bp.displayName=UR;function zR(e,{select:t=!1}={}){let a=document.activeElement;for(let o of e)if(or(o,{select:t}),document.activeElement!==a)return}function HR(e){let t=zS(e),a=_S(t,e),o=_S(t.reverse(),e);return[a,o]}function zS(e){let t=[],a=document.createTreeWalker(e,NodeFilter.SHOW_ELEMENT,{acceptNode:o=>{let r=o.tagName==="INPUT"&&o.type==="hidden";return o.disabled||o.hidden||r?NodeFilter.FILTER_SKIP:o.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;a.nextNode();)t.push(a.currentNode);return t}function _S(e,t){for(let a of e)if(!FR(a,{upTo:t}))return a}function FR(e,{upTo:t}){if(getComputedStyle(e).visibility==="hidden")return!0;for(;e;){if(t!==void 0&&e===t)return!1;if(getComputedStyle(e).display==="none")return!0;e=e.parentElement}return!1}function GR(e){return e instanceof HTMLInputElement&&"select"in e}function or(e,{select:t=!1}={}){if(e&&e.focus){let a=document.activeElement;e.focus({preventScroll:!0}),e!==a&&GR(e)&&t&&e.select()}}var qS=VR();function VR(){let e=[];return{add(t){let a=e[0];t!==a&&a?.pause(),e=NS(e,t),e.unshift(t)},remove(t){e=NS(e,t),e[0]?.resume()}}}function NS(e,t){let a=[...e],o=a.indexOf(t);return o!==-1&&a.splice(o,1),a}function jR(e){return e.filter(t=>t.tagName!=="A")}var Sc=R(Q(),1),HS=R(Ls(),1);var FS=R(ee(),1),XR="Portal",_p=Sc.forwardRef((e,t)=>{let{container:a,...o}=e,[r,n]=Sc.useState(!1);vo(()=>n(!0),[]);let s=a||r&&globalThis?.document?.body;return s?HS.default.createPortal((0,FS.jsx)(ia.div,{...o,ref:t}),s):null});_p.displayName=XR;var Wt=R(Q(),1);var GS=R(Q(),1);function QR(e,t){return GS.useReducer((a,o)=>t[a][o]??a,e)}var $l=e=>{let{present:t,children:a}=e,o=WR(t),r=typeof a=="function"?a({present:o.isPresent}):Wt.Children.only(a),n=Ta(o.ref,YR(r));return typeof a=="function"||o.isPresent?Wt.cloneElement(r,{ref:n}):null};$l.displayName="Presence";function WR(e){let[t,a]=Wt.useState(),o=Wt.useRef(null),r=Wt.useRef(e),n=Wt.useRef("none"),s=e?"mounted":"unmounted",[l,i]=QR(s,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return Wt.useEffect(()=>{let u=Lc(o.current);n.current=l==="mounted"?u:"none"},[l]),vo(()=>{let u=o.current,d=r.current;if(d!==e){let m=n.current,h=Lc(u);e?i("MOUNT"):h==="none"||u?.display==="none"?i("UNMOUNT"):i(d&&m!==h?"ANIMATION_OUT":"UNMOUNT"),r.current=e}},[e,i]),vo(()=>{if(t){let u,d=t.ownerDocument.defaultView??window,f=h=>{let y=Lc(o.current).includes(CSS.escape(h.animationName));if(h.target===t&&y&&(i("ANIMATION_END"),!r.current)){let x=t.style.animationFillMode;t.style.animationFillMode="forwards",u=d.setTimeout(()=>{t.style.animationFillMode==="forwards"&&(t.style.animationFillMode=x)})}},m=h=>{h.target===t&&(n.current=Lc(o.current))};return t.addEventListener("animationstart",m),t.addEventListener("animationcancel",f),t.addEventListener("animationend",f),()=>{d.clearTimeout(u),t.removeEventListener("animationstart",m),t.removeEventListener("animationcancel",f),t.removeEventListener("animationend",f)}}else i("ANIMATION_END")},[t,i]),{isPresent:["mounted","unmountSuspended"].includes(l),ref:Wt.useCallback(u=>{o.current=u?getComputedStyle(u):null,a(u)},[])}}function Lc(e){return e?.animationName||"none"}function YR(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var jS=R(Q(),1),qp=0;function XS(){jS.useEffect(()=>{let e=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",e[0]??VS()),document.body.insertAdjacentElement("beforeend",e[1]??VS()),qp++,()=>{qp===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(t=>t.remove()),qp--}},[])}function VS(){let e=document.createElement("span");return e.setAttribute("data-radix-focus-guard",""),e.tabIndex=0,e.style.outline="none",e.style.opacity="0",e.style.position="fixed",e.style.pointerEvents="none",e}var Yt=function(){return Yt=Object.assign||function(t){for(var a,o=1,r=arguments.length;o<r;o++){a=arguments[o];for(var n in a)Object.prototype.hasOwnProperty.call(a,n)&&(t[n]=a[n])}return t},Yt.apply(this,arguments)};function Cc(e,t){var a={};for(var o in e)Object.prototype.hasOwnProperty.call(e,o)&&t.indexOf(o)<0&&(a[o]=e[o]);if(e!=null&&typeof Object.getOwnPropertySymbols=="function")for(var r=0,o=Object.getOwnPropertySymbols(e);r<o.length;r++)t.indexOf(o[r])<0&&Object.prototype.propertyIsEnumerable.call(e,o[r])&&(a[o[r]]=e[o[r]]);return a}function QS(e,t,a){if(a||arguments.length===2)for(var o=0,r=t.length,n;o<r;o++)(n||!(o in t))&&(n||(n=Array.prototype.slice.call(t,0,o)),n[o]=t[o]);return e.concat(n||Array.prototype.slice.call(t))}var Rc=R(Q());var Rt=R(Q());var Hr="right-scroll-bar-position",Fr="width-before-scroll-bar",Np="with-scroll-bars-hidden",Up="--removed-body-scroll-bar-size";function Ic(e,t){return typeof e=="function"?e(t):e&&(e.current=t),e}var WS=R(Q());function YS(e,t){var a=(0,WS.useState)(function(){return{value:e,callback:t,facade:{get current(){return a.value},set current(o){var r=a.value;r!==o&&(a.value=o,a.callback(o,r))}}}})[0];return a.callback=t,a.facade}var wc=R(Q());var KR=typeof window<"u"?wc.useLayoutEffect:wc.useEffect,KS=new WeakMap;function zp(e,t){var a=YS(t||null,function(o){return e.forEach(function(r){return Ic(r,o)})});return KR(function(){var o=KS.get(a);if(o){var r=new Set(o),n=new Set(e),s=a.current;r.forEach(function(l){n.has(l)||Ic(l,null)}),n.forEach(function(l){r.has(l)||Ic(l,s)})}KS.set(a,e)},[e]),a}function ZR(e){return e}function JR(e,t){t===void 0&&(t=ZR);var a=[],o=!1,r={read:function(){if(o)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return a.length?a[a.length-1]:e},useMedium:function(n){var s=t(n,o);return a.push(s),function(){a=a.filter(function(l){return l!==s})}},assignSyncMedium:function(n){for(o=!0;a.length;){var s=a;a=[],s.forEach(n)}a={push:function(l){return n(l)},filter:function(){return a}}},assignMedium:function(n){o=!0;var s=[];if(a.length){var l=a;a=[],l.forEach(n),s=a}var i=function(){var d=s;s=[],d.forEach(n)},u=function(){return Promise.resolve().then(i)};u(),a={push:function(d){s.push(d),u()},filter:function(d){return s=s.filter(d),a}}}};return r}function Hp(e){e===void 0&&(e={});var t=JR(null);return t.options=Yt({async:!0,ssr:!1},e),t}var ZS=R(Q()),JS=function(e){var t=e.sideCar,a=Cc(e,["sideCar"]);if(!t)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var o=t.read();if(!o)throw new Error("Sidecar medium not found");return ZS.createElement(o,Yt({},a))};JS.isSideCarExport=!0;function Fp(e,t){return e.useMedium(t),JS}var Ac=Hp();var Gp=function(){},ei=Rt.forwardRef(function(e,t){var a=Rt.useRef(null),o=Rt.useState({onScrollCapture:Gp,onWheelCapture:Gp,onTouchMoveCapture:Gp}),r=o[0],n=o[1],s=e.forwardProps,l=e.children,i=e.className,u=e.removeScrollBar,d=e.enabled,f=e.shards,m=e.sideCar,h=e.noRelative,b=e.noIsolation,y=e.inert,x=e.allowPinchZoom,c=e.as,p=c===void 0?"div":c,g=e.gapMode,k=Cc(e,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),C=m,w=zp([a,t]),S=Yt(Yt({},k),r);return Rt.createElement(Rt.Fragment,null,d&&Rt.createElement(C,{sideCar:Ac,removeScrollBar:u,shards:f,noRelative:h,noIsolation:b,inert:y,setCallbacks:n,allowPinchZoom:!!x,lockRef:a,gapMode:g}),s?Rt.cloneElement(Rt.Children.only(l),Yt(Yt({},S),{ref:w})):Rt.createElement(p,Yt({},S,{className:i,ref:w}),l))});ei.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};ei.classNames={fullWidth:Fr,zeroRight:Hr};var qe=R(Q());var ss=R(Q());var tL=R(Q());var $S;var eL=function(){if($S)return $S;if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function $R(){if(!document)return null;var e=document.createElement("style");e.type="text/css";var t=eL();return t&&e.setAttribute("nonce",t),e}function e1(e,t){e.styleSheet?e.styleSheet.cssText=t:e.appendChild(document.createTextNode(t))}function t1(e){var t=document.head||document.getElementsByTagName("head")[0];t.appendChild(e)}var Vp=function(){var e=0,t=null;return{add:function(a){e==0&&(t=$R())&&(e1(t,a),t1(t)),e++},remove:function(){e--,!e&&t&&(t.parentNode&&t.parentNode.removeChild(t),t=null)}}};var jp=function(){var e=Vp();return function(t,a){tL.useEffect(function(){return e.add(t),function(){e.remove()}},[t&&a])}};var ti=function(){var e=jp(),t=function(a){var o=a.styles,r=a.dynamic;return e(o,r),null};return t};var a1={left:0,top:0,right:0,gap:0},Xp=function(e){return parseInt(e||"",10)||0},o1=function(e){var t=window.getComputedStyle(document.body),a=t[e==="padding"?"paddingLeft":"marginLeft"],o=t[e==="padding"?"paddingTop":"marginTop"],r=t[e==="padding"?"paddingRight":"marginRight"];return[Xp(a),Xp(o),Xp(r)]},Qp=function(e){if(e===void 0&&(e="margin"),typeof window>"u")return a1;var t=o1(e),a=document.documentElement.clientWidth,o=window.innerWidth;return{left:t[0],top:t[1],right:t[2],gap:Math.max(0,o-a+t[2]-t[0])}};var r1=ti(),ns="data-scroll-locked",n1=function(e,t,a,o){var r=e.left,n=e.top,s=e.right,l=e.gap;return a===void 0&&(a="margin"),`
  .`.concat(Np,` {
   overflow: hidden `).concat(o,`;
   padding-right: `).concat(l,"px ").concat(o,`;
  }
  body[`).concat(ns,`] {
    overflow: hidden `).concat(o,`;
    overscroll-behavior: contain;
    `).concat([t&&"position: relative ".concat(o,";"),a==="margin"&&`
    padding-left: `.concat(r,`px;
    padding-top: `).concat(n,`px;
    padding-right: `).concat(s,`px;
    margin-left:0;
    margin-top:0;
    margin-right: `).concat(l,"px ").concat(o,`;
    `),a==="padding"&&"padding-right: ".concat(l,"px ").concat(o,";")].filter(Boolean).join(""),`
  }
  
  .`).concat(Hr,` {
    right: `).concat(l,"px ").concat(o,`;
  }
  
  .`).concat(Fr,` {
    margin-right: `).concat(l,"px ").concat(o,`;
  }
  
  .`).concat(Hr," .").concat(Hr,` {
    right: 0 `).concat(o,`;
  }
  
  .`).concat(Fr," .").concat(Fr,` {
    margin-right: 0 `).concat(o,`;
  }
  
  body[`).concat(ns,`] {
    `).concat(Up,": ").concat(l,`px;
  }
`)},aL=function(){var e=parseInt(document.body.getAttribute(ns)||"0",10);return isFinite(e)?e:0},s1=function(){ss.useEffect(function(){return document.body.setAttribute(ns,(aL()+1).toString()),function(){var e=aL()-1;e<=0?document.body.removeAttribute(ns):document.body.setAttribute(ns,e.toString())}},[])},Wp=function(e){var t=e.noRelative,a=e.noImportant,o=e.gapMode,r=o===void 0?"margin":o;s1();var n=ss.useMemo(function(){return Qp(r)},[r]);return ss.createElement(r1,{styles:n1(n,!t,r,a?"":"!important")})};var Yp=!1;if(typeof window<"u")try{ai=Object.defineProperty({},"passive",{get:function(){return Yp=!0,!0}}),window.addEventListener("test",ai,ai),window.removeEventListener("test",ai,ai)}catch{Yp=!1}var ai,Gr=Yp?{passive:!1}:!1;var l1=function(e){return e.tagName==="TEXTAREA"},oL=function(e,t){if(!(e instanceof Element))return!1;var a=window.getComputedStyle(e);return a[t]!=="hidden"&&!(a.overflowY===a.overflowX&&!l1(e)&&a[t]==="visible")},i1=function(e){return oL(e,"overflowY")},u1=function(e){return oL(e,"overflowX")},Kp=function(e,t){var a=t.ownerDocument,o=t;do{typeof ShadowRoot<"u"&&o instanceof ShadowRoot&&(o=o.host);var r=rL(e,o);if(r){var n=nL(e,o),s=n[1],l=n[2];if(s>l)return!0}o=o.parentNode}while(o&&o!==a.body);return!1},c1=function(e){var t=e.scrollTop,a=e.scrollHeight,o=e.clientHeight;return[t,a,o]},d1=function(e){var t=e.scrollLeft,a=e.scrollWidth,o=e.clientWidth;return[t,a,o]},rL=function(e,t){return e==="v"?i1(t):u1(t)},nL=function(e,t){return e==="v"?c1(t):d1(t)},f1=function(e,t){return e==="h"&&t==="rtl"?-1:1},sL=function(e,t,a,o,r){var n=f1(e,window.getComputedStyle(t).direction),s=n*o,l=a.target,i=t.contains(l),u=!1,d=s>0,f=0,m=0;do{if(!l)break;var h=nL(e,l),b=h[0],y=h[1],x=h[2],c=y-x-n*b;(b||c)&&rL(e,l)&&(f+=c,m+=b);var p=l.parentNode;l=p&&p.nodeType===Node.DOCUMENT_FRAGMENT_NODE?p.host:p}while(!i&&l!==document.body||i&&(t.contains(l)||t===l));return(d&&(r&&Math.abs(f)<1||!r&&s>f)||!d&&(r&&Math.abs(m)<1||!r&&-s>m))&&(u=!0),u};var Tc=function(e){return"changedTouches"in e?[e.changedTouches[0].clientX,e.changedTouches[0].clientY]:[0,0]},lL=function(e){return[e.deltaX,e.deltaY]},iL=function(e){return e&&"current"in e?e.current:e},m1=function(e,t){return e[0]===t[0]&&e[1]===t[1]},p1=function(e){return`
  .block-interactivity-`.concat(e,` {pointer-events: none;}
  .allow-interactivity-`).concat(e,` {pointer-events: all;}
`)},h1=0,ls=[];function uL(e){var t=qe.useRef([]),a=qe.useRef([0,0]),o=qe.useRef(),r=qe.useState(h1++)[0],n=qe.useState(ti)[0],s=qe.useRef(e);qe.useEffect(function(){s.current=e},[e]),qe.useEffect(function(){if(e.inert){document.body.classList.add("block-interactivity-".concat(r));var y=QS([e.lockRef.current],(e.shards||[]).map(iL),!0).filter(Boolean);return y.forEach(function(x){return x.classList.add("allow-interactivity-".concat(r))}),function(){document.body.classList.remove("block-interactivity-".concat(r)),y.forEach(function(x){return x.classList.remove("allow-interactivity-".concat(r))})}}},[e.inert,e.lockRef.current,e.shards]);var l=qe.useCallback(function(y,x){if("touches"in y&&y.touches.length===2||y.type==="wheel"&&y.ctrlKey)return!s.current.allowPinchZoom;var c=Tc(y),p=a.current,g="deltaX"in y?y.deltaX:p[0]-c[0],k="deltaY"in y?y.deltaY:p[1]-c[1],C,w=y.target,S=Math.abs(g)>Math.abs(k)?"h":"v";if("touches"in y&&S==="h"&&w.type==="range")return!1;var L=window.getSelection(),E=L&&L.anchorNode,P=E?E===w||E.contains(w):!1;if(P)return!1;var j=Kp(S,w);if(!j)return!0;if(j?C=S:(C=S==="v"?"h":"v",j=Kp(S,w)),!j)return!1;if(!o.current&&"changedTouches"in y&&(g||k)&&(o.current=C),!C)return!0;var ne=o.current||C;return sL(ne,x,y,ne==="h"?g:k,!0)},[]),i=qe.useCallback(function(y){var x=y;if(!(!ls.length||ls[ls.length-1]!==n)){var c="deltaY"in x?lL(x):Tc(x),p=t.current.filter(function(C){return C.name===x.type&&(C.target===x.target||x.target===C.shadowParent)&&m1(C.delta,c)})[0];if(p&&p.should){x.cancelable&&x.preventDefault();return}if(!p){var g=(s.current.shards||[]).map(iL).filter(Boolean).filter(function(C){return C.contains(x.target)}),k=g.length>0?l(x,g[0]):!s.current.noIsolation;k&&x.cancelable&&x.preventDefault()}}},[]),u=qe.useCallback(function(y,x,c,p){var g={name:y,delta:x,target:c,should:p,shadowParent:g1(c)};t.current.push(g),setTimeout(function(){t.current=t.current.filter(function(k){return k!==g})},1)},[]),d=qe.useCallback(function(y){a.current=Tc(y),o.current=void 0},[]),f=qe.useCallback(function(y){u(y.type,lL(y),y.target,l(y,e.lockRef.current))},[]),m=qe.useCallback(function(y){u(y.type,Tc(y),y.target,l(y,e.lockRef.current))},[]);qe.useEffect(function(){return ls.push(n),e.setCallbacks({onScrollCapture:f,onWheelCapture:f,onTouchMoveCapture:m}),document.addEventListener("wheel",i,Gr),document.addEventListener("touchmove",i,Gr),document.addEventListener("touchstart",d,Gr),function(){ls=ls.filter(function(y){return y!==n}),document.removeEventListener("wheel",i,Gr),document.removeEventListener("touchmove",i,Gr),document.removeEventListener("touchstart",d,Gr)}},[]);var h=e.removeScrollBar,b=e.inert;return qe.createElement(qe.Fragment,null,b?qe.createElement(n,{styles:p1(r)}):null,h?qe.createElement(Wp,{noRelative:e.noRelative,gapMode:e.gapMode}):null)}function g1(e){for(var t=null;e!==null;)e instanceof ShadowRoot&&(t=e.host,e=e.host),e=e.parentNode;return t}var cL=Fp(Ac,uL);var dL=Rc.forwardRef(function(e,t){return Rc.createElement(ei,Yt({},e,{ref:t,sideCar:cL}))});dL.classNames=ei.classNames;var Zp=dL;var y1=function(e){if(typeof document>"u")return null;var t=Array.isArray(e)?e[0]:e;return t.ownerDocument.body},is=new WeakMap,Ec=new WeakMap,Oc={},Jp=0,fL=function(e){return e&&(e.host||fL(e.parentNode))},v1=function(e,t){return t.map(function(a){if(e.contains(a))return a;var o=fL(a);return o&&e.contains(o)?o:(console.error("aria-hidden",a,"in not contained inside",e,". Doing nothing"),null)}).filter(function(a){return!!a})},b1=function(e,t,a,o){var r=v1(t,Array.isArray(e)?e:[e]);Oc[a]||(Oc[a]=new WeakMap);var n=Oc[a],s=[],l=new Set,i=new Set(r),u=function(f){!f||l.has(f)||(l.add(f),u(f.parentNode))};r.forEach(u);var d=function(f){!f||i.has(f)||Array.prototype.forEach.call(f.children,function(m){if(l.has(m))d(m);else try{var h=m.getAttribute(o),b=h!==null&&h!=="false",y=(is.get(m)||0)+1,x=(n.get(m)||0)+1;is.set(m,y),n.set(m,x),s.push(m),y===1&&b&&Ec.set(m,!0),x===1&&m.setAttribute(a,"true"),b||m.setAttribute(o,"true")}catch(c){console.error("aria-hidden: cannot operate on ",m,c)}})};return d(t),l.clear(),Jp++,function(){s.forEach(function(f){var m=is.get(f)-1,h=n.get(f)-1;is.set(f,m),n.set(f,h),m||(Ec.has(f)||f.removeAttribute(o),Ec.delete(f)),h||f.removeAttribute(a)}),Jp--,Jp||(is=new WeakMap,is=new WeakMap,Ec=new WeakMap,Oc={})}},mL=function(e,t,a){a===void 0&&(a="data-aria-hidden");var o=Array.from(Array.isArray(e)?e:[e]),r=t||y1(e);return r?(o.push.apply(o,Array.from(r.querySelectorAll("[aria-live], script"))),b1(o,r,a,"aria-hidden")):function(){return null}};var ct=R(Q(),1);var Dc=R(ee(),1);function pL(e){let t=k1(e),a=ct.forwardRef((o,r)=>{let{children:n,...s}=o,l=ct.Children.toArray(n),i=l.find(S1);if(i){let u=i.props.children,d=l.map(f=>f===i?ct.Children.count(u)>1?ct.Children.only(null):ct.isValidElement(u)?u.props.children:null:f);return(0,Dc.jsx)(t,{...s,ref:r,children:ct.isValidElement(u)?ct.cloneElement(u,void 0,d):null})}return(0,Dc.jsx)(t,{...s,ref:r,children:n})});return a.displayName=`${e}.Slot`,a}function k1(e){let t=ct.forwardRef((a,o)=>{let{children:r,...n}=a;if(ct.isValidElement(r)){let s=C1(r),l=L1(n,r.props);return r.type!==ct.Fragment&&(l.ref=o?Rr(o,s):s),ct.cloneElement(r,l)}return ct.Children.count(r)>1?ct.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var x1=Symbol("radix.slottable");function S1(e){return ct.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===x1}function L1(e,t){let a={...t};for(let o in t){let r=e[o],n=t[o];/^on[A-Z]/.test(o)?r&&n?a[o]=(...l)=>{let i=n(...l);return r(...l),i}:r&&(a[o]=r):o==="style"?a[o]={...r,...n}:o==="className"&&(a[o]=[r,n].filter(Boolean).join(" "))}return{...e,...a}}function C1(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var Ie=R(ee(),1),Mc="Dialog",[hL,F_]=xS(Mc),[I1,Pa]=hL(Mc),gL=e=>{let{__scopeDialog:t,children:a,open:o,defaultOpen:r,onOpenChange:n,modal:s=!0}=e,l=Ee.useRef(null),i=Ee.useRef(null),[u,d]=LS({prop:o,defaultProp:r??!1,onChange:n,caller:Mc});return(0,Ie.jsx)(I1,{scope:t,triggerRef:l,contentRef:i,contentId:bc(),titleId:bc(),descriptionId:bc(),open:u,onOpenChange:d,onOpenToggle:Ee.useCallback(()=>d(f=>!f),[d]),modal:s,children:a})};gL.displayName=Mc;var yL="DialogTrigger",w1=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Pa(yL,a),n=Ta(t,r.triggerRef);return(0,Ie.jsx)(ia.button,{type:"button","aria-haspopup":"dialog","aria-expanded":r.open,"aria-controls":r.contentId,"data-state":th(r.open),...o,ref:n,onClick:Xa(e.onClick,r.onOpenToggle)})});w1.displayName=yL;var $p="DialogPortal",[A1,vL]=hL($p,{forceMount:void 0}),bL=e=>{let{__scopeDialog:t,forceMount:a,children:o,container:r}=e,n=Pa($p,t);return(0,Ie.jsx)(A1,{scope:t,forceMount:a,children:Ee.Children.map(o,s=>(0,Ie.jsx)($l,{present:a||n.open,children:(0,Ie.jsx)(_p,{asChild:!0,container:r,children:s})}))})};bL.displayName=$p;var Pc="DialogOverlay",kL=Ee.forwardRef((e,t)=>{let a=vL(Pc,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,n=Pa(Pc,e.__scopeDialog);return n.modal?(0,Ie.jsx)($l,{present:o||n.open,children:(0,Ie.jsx)(R1,{...r,ref:t})}):null});kL.displayName=Pc;var T1=pL("DialogOverlay.RemoveScroll"),R1=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Pa(Pc,a);return(0,Ie.jsx)(Zp,{as:T1,allowPinchZoom:!0,shards:[r.contentRef],children:(0,Ie.jsx)(ia.div,{"data-state":th(r.open),...o,ref:t,style:{pointerEvents:"auto",...o.style}})})}),Vr="DialogContent",xL=Ee.forwardRef((e,t)=>{let a=vL(Vr,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,n=Pa(Vr,e.__scopeDialog);return(0,Ie.jsx)($l,{present:o||n.open,children:n.modal?(0,Ie.jsx)(E1,{...r,ref:t}):(0,Ie.jsx)(O1,{...r,ref:t})})});xL.displayName=Vr;var E1=Ee.forwardRef((e,t)=>{let a=Pa(Vr,e.__scopeDialog),o=Ee.useRef(null),r=Ta(t,a.contentRef,o);return Ee.useEffect(()=>{let n=o.current;if(n)return mL(n)},[]),(0,Ie.jsx)(SL,{...e,ref:r,trapFocus:a.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:Xa(e.onCloseAutoFocus,n=>{n.preventDefault(),a.triggerRef.current?.focus()}),onPointerDownOutside:Xa(e.onPointerDownOutside,n=>{let s=n.detail.originalEvent,l=s.button===0&&s.ctrlKey===!0;(s.button===2||l)&&n.preventDefault()}),onFocusOutside:Xa(e.onFocusOutside,n=>n.preventDefault())})}),O1=Ee.forwardRef((e,t)=>{let a=Pa(Vr,e.__scopeDialog),o=Ee.useRef(!1),r=Ee.useRef(!1);return(0,Ie.jsx)(SL,{...e,ref:t,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:n=>{e.onCloseAutoFocus?.(n),n.defaultPrevented||(o.current||a.triggerRef.current?.focus(),n.preventDefault()),o.current=!1,r.current=!1},onInteractOutside:n=>{e.onInteractOutside?.(n),n.defaultPrevented||(o.current=!0,n.detail.originalEvent.type==="pointerdown"&&(r.current=!0));let s=n.target;a.triggerRef.current?.contains(s)&&n.preventDefault(),n.detail.originalEvent.type==="focusin"&&r.current&&n.preventDefault()}})}),SL=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,trapFocus:o,onOpenAutoFocus:r,onCloseAutoFocus:n,...s}=e,l=Pa(Vr,a),i=Ee.useRef(null),u=Ta(t,i);return XS(),(0,Ie.jsxs)(Ie.Fragment,{children:[(0,Ie.jsx)(Bp,{asChild:!0,loop:!0,trapped:o,onMountAutoFocus:r,onUnmountAutoFocus:n,children:(0,Ie.jsx)(Dp,{role:"dialog",id:l.contentId,"aria-describedby":l.descriptionId,"aria-labelledby":l.titleId,"data-state":th(l.open),...s,ref:u,onDismiss:()=>l.onOpenChange(!1)})}),(0,Ie.jsxs)(Ie.Fragment,{children:[(0,Ie.jsx)(D1,{titleId:l.titleId}),(0,Ie.jsx)(M1,{contentRef:i,descriptionId:l.descriptionId})]})]})}),eh="DialogTitle",LL=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Pa(eh,a);return(0,Ie.jsx)(ia.h2,{id:r.titleId,...o,ref:t})});LL.displayName=eh;var CL="DialogDescription",IL=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Pa(CL,a);return(0,Ie.jsx)(ia.p,{id:r.descriptionId,...o,ref:t})});IL.displayName=CL;var wL="DialogClose",AL=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Pa(wL,a);return(0,Ie.jsx)(ia.button,{type:"button",...o,ref:t,onClick:Xa(e.onClick,()=>r.onOpenChange(!1))})});AL.displayName=wL;function th(e){return e?"open":"closed"}var TL="DialogTitleWarning",[G_,RL]=kS(TL,{contentName:Vr,titleName:eh,docsSlug:"dialog"}),D1=({titleId:e})=>{let t=RL(TL),a=`\`${t.contentName}\` requires a \`${t.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${t.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${t.docsSlug}`;return Ee.useEffect(()=>{e&&(document.getElementById(e)||console.error(a))},[a,e]),null},P1="DialogDescriptionWarning",M1=({contentRef:e,descriptionId:t})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${RL(P1).contentName}}.`;return Ee.useEffect(()=>{let r=e.current?.getAttribute("aria-describedby");t&&r&&(document.getElementById(t)||console.warn(o))},[o,e,t]),null},EL=gL;var OL=bL,DL=kL,PL=xL,ML=LL,BL=IL,_L=AL;var Mt=R(ee(),1);function us({...e}){return(0,Mt.jsx)(EL,{"data-slot":"dialog",...e})}function _1({...e}){let t=jr.useContext(xl);return t?(0,Mt.jsx)(OL,{"data-slot":"dialog-portal",container:t,...e}):null}function q1({children:e}){let t=jr.useContext(xl),[a,o]=jr.useState(!1);return jr.useEffect(()=>o(!0),[]),a&&t?(0,qL.createPortal)(e,t):null}function N1({className:e,...t}){return(0,Mt.jsx)(DL,{"data-slot":"dialog-overlay",className:at("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",e),...t})}function cs({className:e,children:t,showCloseButton:a=!0,singleContainer:o=!1,...r}){return(0,Mt.jsxs)(o?q1:_1,{"data-slot":"dialog-portal",children:[(0,Mt.jsx)(N1,{}),(0,Mt.jsxs)(PL,{"data-slot":"dialog-content",className:at("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",e),...r,children:[t,a&&(0,Mt.jsxs)(_L,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Mt.jsx)(qr,{}),(0,Mt.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function NL({className:e,...t}){return(0,Mt.jsx)("div",{"data-slot":"dialog-header",className:at("flex flex-col gap-2 text-center sm:text-left",e),...t})}function Bc({className:e,...t}){return(0,Mt.jsx)("div",{"data-slot":"dialog-footer",className:at("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",e),...t})}function ds({className:e,...t}){return(0,Mt.jsx)(ML,{"data-slot":"dialog-title",className:at("text-lg leading-none font-semibold",e),...t})}function fs({className:e,...t}){return(0,Mt.jsx)(BL,{"data-slot":"dialog-description",className:at("text-muted-foreground text-sm",e),...t})}var te=R(ee(),1),ah="image/jpeg,image/png,image/webp",U1={camera:"\u62CD\u7167\u5165\u53E3",album:"\u76F8\u518C\u6216\u6587\u4EF6",paste:"\u526A\u8D34\u677F",drop:"\u62D6\u653E"};function z1(e){let t=e;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||[502,504].includes(t?.response?.status||0)?"\u6682\u672A\u6536\u5230\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u70B9\u51FB\u91CD\u8BD5\u4E0A\u4F20\u3002":ft(e)}function HL({target:e,name:t,photos:a=[],canUpload:o,onBusy:r,onPhotoSaved:n,children:s}){let l=(0,Kt.useRef)(null),i=(0,Kt.useRef)(null),u=(0,Kt.useRef)(null),[d,f]=(0,Kt.useState)(!1),[m,h]=(0,Kt.useState)(!1),[b,y]=(0,Kt.useState)([]),[x,c]=(0,Kt.useState)(""),[p,g]=(0,Kt.useState)(""),[k,C]=(0,Kt.useState)(null),w=a.length>=6,S=w?`\u5DF2\u8FBE\u5230\u6BCF\u6761 ${6} \u5F20\u7167\u7247\u4E0A\u9650`:void 0,L=!o||d||w||b.length>0;(0,Kt.useEffect)(()=>()=>u.current?.abort(),[]);async function E(q){if(!o||u.current||!q.length)return;let H=new AbortController;u.current=H,f(!0),c(""),g(""),y([]),r(!0);let K=0;try{for(;K<q.length;K++){let D=q[K],ae=await oS(e,D.file,D.source,D.id,H.signal);n(e,ae)}g(`\u5DF2\u4FDD\u5B58 ${q.length} \u5F20`)}catch(D){H.signal.aborted||(y(q.slice(K)),c(`${q[K].file.name}\uFF1A${z1(D)}`))}finally{u.current=null,f(!1),r(!1)}}function P(q,H){if(!q.length||L||u.current)return;if(g(""),q.length+a.length>6){c(`\u6BCF\u6761\u8BB0\u5F55\u6700\u591A ${6} \u5F20\uFF0C\u8FD8\u53EF\u6DFB\u52A0 ${6-a.length} \u5F20\u3002`);return}let K=q.find(D=>!ah.split(",").includes(D.type)||!D.size||D.size>10485760);if(K){c(`${K.name}\uFF1A\u8BF7\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247\uFF0C\u6BCF\u5F20\u4E0D\u8D85\u8FC7 ${10485760/1024/1024} MB\u3002`);return}E(q.map(D=>({file:D,source:H,id:Oa()})))}function j(q){if(!q.currentTarget.contains(q.target))return;let H=Array.from(q.clipboardData.files),K=H.length?H:Array.from(q.clipboardData.items).filter(D=>D.kind==="file").map(D=>D.getAsFile()).filter(D=>D!==null);K.length&&!L&&(q.preventDefault(),P(K,"paste"))}function ne(q){q.dataTransfer.types.includes("Files")&&(q.preventDefault(),h(!1),q.currentTarget.contains(q.target)&&P(Array.from(q.dataTransfer.files),"drop"))}return(0,te.jsxs)("article",{className:`stocktake-row stocktake-photo-row${m?" is-dragging":""}`,"aria-label":`${t}\u76D8\u70B9`,tabIndex:o?0:void 0,onPaste:j,onDrop:ne,onDragOver:q=>{!q.dataTransfer.types.includes("Files")||!q.currentTarget.contains(q.target)||(q.preventDefault(),q.dataTransfer.dropEffect=L?"none":"copy",L||h(!0))},onDragLeave:q=>{(!(q.relatedTarget instanceof Node)||!q.currentTarget.contains(q.relatedTarget))&&h(!1)},children:[s((0,te.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247`,title:S,children:[a.length>0&&(0,te.jsx)("div",{className:"stocktake-evidence-strip",children:a.map((q,H)=>(0,te.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`\u67E5\u770B${t}\u7B2C ${H+1} \u5F20\u6838\u9A8C\u7167\u7247`,onClick:()=>C(q),children:[(0,te.jsx)(zL,{url:Cp(e,q.id,"thumbnail"),thumbnail:!0}),H===0&&a.length>1&&(0,te.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:a.length})]},q.id))}),o&&(0,te.jsxs)(te.Fragment,{children:[(0,te.jsx)("input",{ref:l,type:"file",hidden:!0,accept:ah,capture:"environment",disabled:L,"aria-label":`\u62CD\u6444${t}\u6838\u9A8C\u7167\u7247`,onChange:q=>{let H=Array.from(q.target.files||[]);q.target.value="",P(H,"camera")}}),(0,te.jsx)("input",{ref:i,type:"file",hidden:!0,accept:ah,multiple:!0,disabled:L,"aria-label":`\u9009\u62E9${t}\u6838\u9A8C\u7167\u7247`,onChange:q=>{let H=Array.from(q.target.files||[]);q.target.value="",P(H,"album")}}),b.length>0?(0,te.jsxs)(te.Fragment,{children:[(0,te.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u91CD\u8BD5\u4E0A\u4F20",title:"\u91CD\u8BD5\u4E0A\u4F20",onClick:()=>void E(b),children:(0,te.jsx)(Wl,{})}),(0,te.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u53D6\u6D88\u91CD\u8BD5",title:"\u53D6\u6D88\u91CD\u8BD5",onClick:()=>{y([]),c("")},children:(0,te.jsx)(qr,{})})]}):(0,te.jsxs)(te.Fragment,{children:[(0,te.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u62CD\u7167","aria-description":S,title:S||"\u62CD\u6444\u6838\u9A8C\u7167\u7247",disabled:L,onClick:()=>l.current?.click(),children:d?(0,te.jsx)(Qt,{className:"animate-spin","aria-hidden":"true"}):(0,te.jsx)(Fl,{"aria-hidden":"true"})}),(0,te.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u9009\u7167\u7247","aria-description":S,title:S||"\u4ECE\u76F8\u518C\u6216\u6587\u4EF6\u9009\u62E9\u7167\u7247",disabled:L,onClick:()=>i.current?.click(),children:(0,te.jsx)(jl,{"aria-hidden":"true"})})]})]}),(0,te.jsx)("span",{role:"status",className:"sr-only",children:d?"\u4FDD\u5B58\u7167\u7247\u4E2D":p})]})),x&&(0,te.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:x}),k&&(0,te.jsx)(us,{open:!0,onOpenChange:q=>{q||C(null)},children:(0,te.jsxs)(cs,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,te.jsxs)(NL,{children:[(0,te.jsxs)(ds,{children:[t," \xB7 \u6838\u9A8C\u7167\u7247"]}),(0,te.jsxs)(fs,{children:[U1[k.source]," \xB7 ",k.uploadedBy," \xB7 \u767B\u8BB0\u4E8E ",new Date(k.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,te.jsx)(zL,{url:Cp(e,k.id,"original")})]})})]})}function zL({url:e,thumbnail:t=!1}){let[a,o]=(0,Kt.useState)(!1);return a?t?(0,te.jsx)(Vl,{"aria-hidden":"true"}):(0,te.jsxs)("div",{className:"stocktake-evidence-status",children:["\u7167\u7247\u52A0\u8F7D\u5931\u8D25 ",(0,te.jsx)(Z,{variant:"outline",onClick:()=>o(!1),children:"\u91CD\u65B0\u52A0\u8F7D"})]}):(0,te.jsx)("img",{src:e,alt:t?"":"\u5E26\u6C34\u5370\u7684\u62BD\u76D8\u6838\u9A8C\u7167\u7247",loading:t?"lazy":void 0,decoding:"async",onError:()=>o(!0),className:t?"":"mx-auto max-h-[65dvh] max-w-full object-contain"})}var F=R(ee(),1),FL=(0,gt.memo)(function({line:t,month:a,scope:o="sample",readOnly:r,syncWorkerEnabled:n,searchPeople:s,onSaved:l,onPhotoSaved:i,onBusy:u,drafts:d}){let f=Wo(),m=ja(f,"update",t.inventory),h=ja(f,"confirm",t.inventory),b=`${o}:${a}:${t.inventory.building}:${t.inventory.recordId}`,y=t.status==="confirmed"||r||!m&&!h?void 0:d.get(b),x=t.inventory.unit,c=y&&!y.retry&&kh(t,y)?{...y,baseVersion:t.version,quantityUnit:x,quantity:""}:y,[p,g]=(0,gt.useState)(c?.quantity??(t.actualQuantity===null?"":String(t.actualQuantity))),[k,C]=(0,gt.useState)(c?c.person:t.confirmer),[w,S]=(0,gt.useState)(!1),[L,E]=(0,gt.useState)(c?.note??t.note),[,P]=(0,gt.useState)(0),[j,ne]=(0,gt.useState)(c?.retry?"error":"ready"),[q,H]=(0,gt.useState)(null),[K,D]=(0,gt.useState)(c?.retry?"\u4E0A\u6B21\u4FDD\u5B58\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5\u3002":""),ae=hi(t,{quantity:p,person:k,note:L}),U=(0,gt.useRef)(!1),ue=(0,gt.useRef)(c?.retry??null),[Ae,be]=(0,gt.useState)(t.version);Ae!==t.version&&(be(t.version),!c&&!ue.current&&(g(t.actualQuantity===null?"":String(t.actualQuantity)),C(t.confirmer),E(t.note))),(0,gt.useEffect)(()=>{if(r||!m&&!h)return;if(!ae&&!ue.current){d.delete(b);return}d.set(b,{baseVersion:c?.baseVersion??t.version,quantityUnit:ue.current?c?.quantityUnit:x,quantity:p,person:k,note:L,dirty:ae,retry:ue.current});let ke=d instanceof it?d.issue(b):"";ke&&(D(ke),ne("error"))},[d,b,p,k,L,ae,x,r,m,h]),(0,gt.useEffect)(()=>{t.status==="confirmed"&&(g(String(t.actualQuantity)),C(t.confirmer),E(t.note),d instanceof it?d.clearConfirmed(b):d.delete(b))},[t.status,t.actualQuantity,t.confirmer,t.note,d,b]);let ge=!!ue.current,se;try{se=ue.current?JSON.parse(ue.current.signature)[0]:void 0}catch{}let De=d instanceof it?d.issue(b):"",It=o==="review"&&d instanceof it&&!!d.readTask(`bulk:review:${a}:${t.inventory.building}`),J=c?.baseVersion!==void 0&&c.baseVersion!==t.version&&!ge,W=w||!!It||r||!m&&!h||t.status==="confirmed"||j==="submitting"||d instanceof it&&d.recoveryBlocked(b)||J,Bt=!r&&(m||h)&&!It&&!ge&&j!=="submitting"&&!(d instanceof it&&d.recoveryBlocked(b)),Et=!!It||ge||J||!!De||r||!m&&!h||t.status==="confirmed"||j==="submitting",yt=p.trim()&&Number.isFinite(Number(p))?Math.round((Number(p)-t.inventory.quantity)*1e3)/1e3:null,rt=()=>{ne("ready"),D("")};async function Fe(ke){if(U.current||W||ue.current&&se!==ke)return;let de=!!ue.current;if(ke==="confirm"?!h:!m)return;let _;try{if(_=ue.current?ue.current.request.actualQuantity:Sh(p),ke==="confirm"&&!ue.current){if(_===null)throw new Error("\u8BF7\u586B\u5199\u5B9E\u9645\u6570\u91CF");if(!k)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");if(yt!==0&&!L.trim())throw new Error("\u8BF7\u586B\u5199\u5DEE\u5F02\u8BF4\u660E")}}catch(xe){ne("error"),D(ft(xe));return}let Ye={scope:o,month:a,building:t.inventory.building,recordId:t.inventory.recordId,expectedVersion:t.version,actualQuantity:_,confirmer:k,note:L};ue.current=yS(ke,Ye,ue.current,()=>Oa()),d.set(b,{quantityUnit:de?c?.quantityUnit:x,quantity:p,person:k,note:L,dirty:ae,retry:ue.current});try{d instanceof it&&d.assertSaved(b)}catch(xe){de||(ue.current=null,d.set(b,{baseVersion:t.version,quantityUnit:x,quantity:p,person:k,note:L,dirty:ae,retry:null})),ne("error"),D(ft(xe));return}U.current=!0,ne("submitting"),H(ke),D(""),u(t.inventory.recordId,!0);try{let xe=await fS(ke,ue.current.request);ue.current=null,vS(d,b,xe.line,{quantity:xe.line.inventory.unit===x?p:"",person:k,note:L}),l(xe.line,xe.sheetVersion);let vt=d instanceof it?d.issue(b):"";D(vt),ne(vt?"error":"success")}catch(xe){let vt=xe?.response?.status;!de&&vt&&[400,403,404,409,422].includes(vt)&&(ue.current=null,d.set(b,{baseVersion:t.version,quantityUnit:x,quantity:p,person:k,note:L,dirty:ae,retry:null})),ne("error"),D(ft(xe))}finally{U.current=!1,H(null),u(t.inventory.recordId,!1)}}let sr=ke=>(0,F.jsxs)(F.Fragment,{children:[(0,F.jsxs)("div",{className:"stocktake-item",children:[(0,F.jsxs)("div",{className:ke?"stocktake-item-top":void 0,children:[(0,F.jsx)("strong",{title:t.inventory.name,children:t.inventory.name}),ke]}),(0,F.jsx)("small",{children:[t.inventory.sku,t.inventory.specification].filter(Boolean).join(" \xB7 ")}),(0,F.jsx)("span",{className:"stocktake-mobile-location",children:t.inventory.location})]}),(0,F.jsx)("span",{className:"stocktake-location",children:t.inventory.location||"\u2014"}),(0,F.jsx)("div",{className:"stocktake-reasons",children:t.reasons.map(de=>(0,F.jsx)(zr,{variant:"outline",className:de==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:de==="random"?"\u62BD\u67E5":"\u53D8\u52A8"},de))}),(0,F.jsxs)("div",{className:"stocktake-number",children:[(0,F.jsx)("span",{className:"stocktake-mobile-label",children:"\u53F0\u8D26"}),t.inventory.quantity,(0,F.jsx)("small",{children:t.inventory.unit})]}),(0,F.jsxs)("label",{children:[(0,F.jsx)("span",{className:"stocktake-mobile-label",children:"\u5B9E\u76D8"}),t.quantityReviewRequired&&(0,F.jsxs)("small",{children:["\u5355\u4F4D\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u6309",x||"\u65B0\u5355\u4F4D","\u91CD\u65B0\u586B\u5199\u6570\u91CF"]}),(0,F.jsx)(Ra,{"aria-label":`${t.inventory.name}\u5B9E\u9645\u6570\u91CF`,inputMode:"decimal",value:p,placeholder:"\u6570\u91CF",disabled:Et,onChange:de=>{g(de.target.value),rt()}})]}),(0,F.jsxs)("div",{className:`stocktake-number ${yt?"stocktake-difference":""}`,children:[(0,F.jsx)("span",{className:"stocktake-mobile-label",children:"\u5DEE\u5F02"}),yt===null?"\u2014":yt>0?`+${yt}`:yt]}),(0,F.jsxs)("div",{className:"stocktake-confirmer",children:[(0,F.jsx)("span",{className:"stocktake-mobile-label",children:"\u786E\u8BA4\u4EBA"}),t.status==="confirmed"?(0,F.jsxs)("span",{children:[t.confirmer?.name,(0,F.jsx)("small",{className:"stocktake-confirmed-time",children:t.confirmedAt?new Date(t.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,F.jsx)(vc,{label:`${t.inventory.name}\u786E\u8BA4\u4EBA`,value:k,disabled:Et,search:s,onChange:de=>{C(de),rt()}})]}),(0,F.jsx)("div",{className:"stocktake-row-actions",children:t.status==="confirmed"?n&&t.sync?.status==="error"?(0,F.jsx)(zr,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"\u5DF2\u786E\u8BA4 \xB7 \u7ED3\u679C\u5F85\u6838\u5BF9"}):n&&t.sync&&t.sync.status!=="success"?(0,F.jsx)(zr,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"\u5DF2\u786E\u8BA4 \xB7 \u540E\u53F0\u540C\u6B65\u4E2D"}):(0,F.jsx)(zr,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"\u5DF2\u786E\u8BA4"}):(0,F.jsxs)(F.Fragment,{children:[m&&(0,F.jsx)(Z,{size:"sm",variant:"ghost",disabled:W||!m||ge&&se!=="draft",onClick:()=>void Fe("draft"),children:j==="submitting"&&q==="draft"?"\u6682\u5B58\u4E2D":ge&&se==="draft"?"\u6838\u5BF9\u539F\u6682\u5B58":"\u6682\u5B58"}),h&&(0,F.jsx)(Z,{size:"sm",disabled:W||!h||ge&&se!=="confirm",onClick:()=>void Fe("confirm"),children:j==="submitting"&&q==="confirm"?"\u786E\u8BA4\u4E2D":ge&&se==="confirm"?"\u6838\u5BF9\u539F\u786E\u8BA4":"\u786E\u8BA4"})]})}),(L.length>0||yt!==null&&yt!==0)&&(0,F.jsxs)("label",{className:"stocktake-line-note",children:[(0,F.jsx)("span",{children:"\u5DEE\u5F02\u8BF4\u660E"}),(0,F.jsx)(Ra,{"aria-label":`${t.inventory.name}\u5DEE\u5F02\u8BF4\u660E`,value:L,disabled:Et,maxLength:1e3,onChange:de=>{E(de.target.value),rt()}})]}),It&&(0,F.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"\u672C\u697C\u6279\u91CF\u8BF7\u6C42\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u6253\u5F00\u6279\u91CF\u786E\u8BA4\u67E5\u8BE2\u539F\u4EFB\u52A1\u3002"}),ge&&se==="refresh-line"&&(0,F.jsx)(Z,{size:"sm",variant:"outline",disabled:W||!m,onClick:()=>void Fe("refresh-line"),children:"\u6838\u5BF9\u539F\u53F0\u8D26\u5237\u65B0"}),De&&(0,F.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[De,d instanceof it&&d.canDiscardObsoleteDraft(b)&&(0,F.jsx)(Z,{size:"sm",variant:"outline",disabled:r||!m&&!h||!!It||ge||j==="submitting",onClick:()=>{if(!(r||!m&&!h||It||ge||j==="submitting")){if(!d.discardObsoleteDraft(b)){D("\u65E7\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),ne("error");return}g(t.actualQuantity===null?"":String(t.actualQuantity)),C(t.confirmer),E(t.note),D(""),ne("ready"),P(de=>de+1)}},children:"\u653E\u5F03\u65E7\u8349\u7A3F\uFF0C\u91CD\u65B0\u6838\u5BF9"})]}),J&&(0,F.jsxs)("div",{role:"alert",children:["\u670D\u52A1\u5668\u76D8\u70B9\u6570\u636E\u5DF2\u66F4\u65B0\uFF0C\u539F\u8349\u7A3F\u5DF2\u4FDD\u7559\u3002",(0,F.jsx)(Z,{variant:"outline",size:"sm",disabled:!Bt,onClick:()=>{if(!bS(d,b,Bt)){D("\u539F\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),ne("error");return}g(t.actualQuantity===null?"":String(t.actualQuantity)),C(t.confirmer),E(t.note),D(""),ne("ready")},children:"\u4F7F\u7528\u670D\u52A1\u5668\u6700\u65B0\u6570\u636E"})]}),(ae||j==="error"||j==="success")&&t.status!=="confirmed"&&(0,F.jsx)("div",{className:"stocktake-line-feedback",role:j==="error"?"alert":"status",children:j==="error"?(0,F.jsxs)(F.Fragment,{children:[(0,F.jsx)("span",{children:K}),m&&!ge&&K.includes("\u5E93\u5B58\u5DF2\u53D8\u5316")&&(0,F.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>void Fe("refresh-line"),children:"\u66F4\u65B0\u53F0\u8D26\u6570\u91CF"})]}):j==="success"&&!ae?"\u8349\u7A3F\u5DF2\u4FDD\u5B58":ae?"\u672A\u4FDD\u5B58":null})]});return o==="sample"?(0,F.jsx)(HL,{target:{month:a,building:t.inventory.building,recordId:t.inventory.recordId},name:t.inventory.name,photos:t.photos,canUpload:!Et&&m,onBusy:ke=>{S(ke),u(`photo:${b}`,ke)},onPhotoSaved:i,children:sr}):(0,F.jsx)("article",{className:"stocktake-row","aria-label":`${t.inventory.name}\u76D8\u70B9`,children:sr()})});var rr=R(ee(),1);function GL({month:e,onChange:t,label:a,disabled:o=!1}){let r=mi();return(0,rr.jsxs)("div",{role:"group","aria-label":`${a}\u5207\u6362`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,rr.jsx)(Z,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0A\u4E2A\u6708`,disabled:o||e<="2000-01",onClick:()=>t(Gc(e,-1)),children:(0,rr.jsx)(Br,{})}),(0,rr.jsx)(Ra,{"aria-label":a,type:"month",value:e,min:"2000-01",max:r,disabled:o,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:n=>{let s=n.target.value;s&&pi(s,r)===s&&t(s)}}),(0,rr.jsx)(Z,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0B\u4E2A\u6708`,disabled:o||e>=r,onClick:()=>t(Gc(e,1)),children:(0,rr.jsx)(_r,{})})]})}var Ma=R(Q(),1);var Oe=R(ee(),1);function VL({open:e,onOpenChange:t,sheet:a,drafts:o,searchPeople:r,onSubmitting:n,onSaved:s,onAccepted:l}){let i=o instanceof it?o:null,u=`bulk:review:${a.month}:${a.building}`,d=i?.readTask(u),f=d?.retry?.request,m=!d||!!(f&&f.month===a.month&&f.building===a.building&&f.scope==="review"&&typeof f.clientMutationId=="string"&&Array.isArray(f.lines)||!f&&d.accepted?.month===a.month&&d.accepted?.building===a.building&&typeof d.accepted?.id=="string"),[h,b]=(0,Ma.useState)(m&&f?.confirmer||null),[y,x]=(0,Ma.useState)("ready"),[c,p]=(0,Ma.useState)(""),[g,k]=(0,Ma.useState)([]),C=(0,Ma.useRef)(!1),w=(0,Ma.useRef)(m&&d?.accepted||null),S=(0,Ma.useRef)(m&&d?.retry||null),L=a.lines.filter(H=>H.status==="draft"),E=go(Wo(),"confirm",L);(0,Ma.useEffect)(()=>{e&&(x("ready"),p(""),a.bulkTask&&["queued","running"].includes(a.bulkTask.status)?(w.current=a.bulkTask,b(a.bulkTask.confirmer||null),ne()):a.bulkTask?.confirmer&&b(a.bulkTask.confirmer))},[e]);let P=H=>`review:${a.month}:${a.building}:${H}`,j=H=>{let K=w.current?.status==="success"?w.current.failures??[]:H.latestBulk?.failures??[],D=S.current?.request.lines.map(ae=>ae.recordId)??L.map(ae=>ae.inventory.recordId);for(let ae of gh(H.lines,D,K))o.delete(P(ae));S.current=null,w.current=null,i?.deleteTask(u),s(H),k(K),x("success")};async function ne(){if(C.current)return;if(!m||i?.recoveryBlocked(u)){p(i?.issue(u)||"\u539F\u6279\u91CF\u8BF7\u6C42\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),x("error");return}let H=!!(S.current||w.current);p("");try{let K=Ae=>{w.current=Ae.status==="error"?null:Ae,i?.saveTask(u,{retry:S.current,accepted:w.current}),x("accepted"),l?.(Ae)};if(w.current){C.current=!0,x("accepted"),n(!0);let Ae=await wp(w.current,K);j(Ae);return}if(!S.current&&L.some(Ae=>o.get(P(Ae.inventory.recordId))?.retry))throw new Error("\u8BF7\u5148\u6838\u5BF9\u539F\u5355\u6761\u76D8\u70B9\u8BF7\u6C42\uFF0C\u518D\u529E\u7406\u6279\u91CF\u786E\u8BA4");if(!E)throw new Error("\u5F53\u524D\u6743\u9650\u4E0D\u80FD\u786E\u8BA4\u6240\u9009\u76D8\u70B9\u6761\u76EE");if(!h)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");let D=S.current?.request.lines||xh(a,o),ae={scope:"review",month:a.month,building:a.building,expectedVersion:a.version,confirmer:h,lines:D},U=JSON.stringify(ae);S.current||(S.current={signature:U,request:{...ae,clientMutationId:Oa()}}),i?.saveTask(u,{retry:S.current,accepted:w.current}),i?.assertSaved(u),C.current=!0,x("submitting"),n(!0);let ue=await iS(S.current.request,K);j(ue)}catch(K){let D=K?.response?.status;S.current&&!H&&!w.current&&(!C.current||D&&[400,403,404,409,422].includes(D))&&(S.current=null,i?.deleteTask(u)),p(ft(K)),x("error")}finally{C.current=!1,n(!1)}}let q=H=>{y==="submitting"||y==="accepted"||(H&&(x("ready"),p("")),t(H))};return(0,Oe.jsx)(us,{open:e,onOpenChange:q,children:(0,Oe.jsxs)(cs,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Oe.jsx)(ds,{children:y==="success"?g.length?"\u6838\u76D8\u90E8\u5206\u786E\u8BA4":"\u6838\u76D8\u5DF2\u786E\u8BA4":"\u4E00\u952E\u786E\u8BA4\u5E93\u5B58\u6838\u76D8"}),(0,Oe.jsx)(fs,{className:"sr-only",children:"\u786E\u8BA4\u5F53\u524D\u697C\u680B\u5168\u90E8\u5F85\u786E\u8BA4\u5E93\u5B58\u6761\u76EE"}),y==="success"?g.length?(0,Oe.jsxs)("div",{className:"space-y-2",children:[(0,Oe.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[a.building,"\u5E93\u5B58\u6838\u76D8\u90E8\u5206\u786E\u8BA4\uFF1A",g.length," \u9879\u672A\u786E\u8BA4\uFF0C\u4ECD\u4E3A\u8349\u7A3F\u53EF\u5355\u72EC\u91CD\u8BD5\uFF1B\u5DF2\u786E\u8BA4\u9879\u98DE\u4E66\u540C\u6B65\u4E2D"]}),(0,Oe.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:g.map(H=>(0,Oe.jsxs)("li",{children:[H.name,"\uFF1A",H.reason]},H.recordId))})]}):(0,Oe.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[a.building,"\u5E93\u5B58\u6838\u76D8\u5DF2\u786E\u8BA4\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"]}):(0,Oe.jsxs)(Oe.Fragment,{children:[(0,Oe.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Oe.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,Oe.jsxs)("strong",{children:[L.length," \u9879\u5F85\u786E\u8BA4"]})]}),(0,Oe.jsx)("p",{className:"text-sm text-slate-600",children:"\u786E\u8BA4\u672C\u697C\u5168\u90E8\u5F85\u786E\u8BA4\u6761\u76EE\uFF08\u542B\u5176\u4ED6\u5206\u9875\uFF09\u3002\u624B\u586B\u6570\u91CF\u4FDD\u7559\uFF0C\u7A7A\u767D\u6570\u91CF\u6309\u53F0\u8D26\u8865\u9F50\u3002"}),(0,Oe.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,Oe.jsx)("span",{children:"\u6279\u91CF\u786E\u8BA4\u4EBA"}),(0,Oe.jsx)(vc,{label:"\u6279\u91CF\u786E\u8BA4\u4EBA",value:h,onChange:b,search:r,disabled:y==="submitting"||y==="accepted"||!!S.current})]}),y==="accepted"&&(0,Oe.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"\u8BF7\u6C42\u5DF2\u53D7\u7406\uFF0C\u6B63\u5728\u6838\u67E5\u4EBA\u5458\u548C\u5E93\u5B58\u2026"}),c&&(0,Oe.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:c})]}),(0,Oe.jsxs)(Bc,{children:[(0,Oe.jsx)(Z,{variant:"outline",disabled:y==="submitting"||y==="accepted",onClick:()=>q(!1),children:y==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),y!=="success"&&(0,Oe.jsx)(Z,{disabled:y==="submitting"||y==="accepted"||!w.current&&!E||!L.length&&!w.current&&!S.current,onClick:()=>void ne(),children:y==="accepted"?"\u5904\u7406\u4E2D\u2026":y==="submitting"?"\u6B63\u5728\u63D0\u4EA4\u2026":w.current?"\u67E5\u8BE2\u5904\u7406\u7ED3\u679C":S.current?"\u6838\u5BF9\u539F\u6279\u91CF\u8BF7\u6C42":"\u786E\u8BA4\u672C\u697C\u5168\u90E8\u6761\u76EE"})]})]})})}var nr=R(Q(),1);var dt=R(ee(),1);function jL({open:e,onOpenChange:t,sheet:a,onSubmitting:o,onSaved:r}){let n=hc(Wo(),a),[s,l]=(0,nr.useState)("ready"),[i,u]=(0,nr.useState)(""),d=(0,nr.useRef)(!1),f=(0,nr.useRef)(null);(0,nr.useEffect)(()=>{e&&(l("ready"),u(""))},[e]);let m=a.latestBulk;async function h(){if(!(!n||d.current||!m||m.status!=="confirmed")){d.current=!0,l("submitting"),u(""),o(!0);try{(!f.current||f.current.batchId!==m.id||f.current.expectedVersion!==a.version)&&(f.current={month:a.month,building:a.building,scope:"review",expectedVersion:a.version,batchId:m.id,clientMutationId:Oa()}),r(await uS(f.current)),f.current=null,l("success")}catch(b){u(ft(b)),l("error")}finally{d.current=!1,o(!1)}}}return(0,dt.jsx)(us,{open:e,onOpenChange:b=>{d.current||t(b)},children:(0,dt.jsxs)(cs,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,dt.jsx)(ds,{children:s==="success"?"\u6279\u91CF\u786E\u8BA4\u5DF2\u64A4\u9500":"\u64A4\u9500\u6700\u8FD1\u4E00\u6B21\u6279\u91CF\u786E\u8BA4"}),(0,dt.jsx)(fs,{className:"sr-only",children:"\u6062\u590D\u672C\u6279\u6761\u76EE\u7684\u786E\u8BA4\u524D\u8349\u7A3F\uFF0C\u4FDD\u7559\u5176\u4ED6\u786E\u8BA4\u8BB0\u5F55"}),s==="success"?(0,dt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"\u5DF2\u6062\u590D\u5F85\u76D8\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"}):(0,dt.jsxs)(dt.Fragment,{children:[(0,dt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,dt.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,dt.jsxs)("strong",{children:[m?.count||0," \u9879"]})]}),(0,dt.jsxs)("p",{className:"text-sm text-slate-600",children:["\u786E\u8BA4\u4EBA\uFF1A",m?.confirmer.name," \xB7"," ",m?.confirmedAt?new Date(m.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"\u2014"]}),(0,dt.jsx)("p",{className:"text-sm text-slate-600",children:"\u6062\u590D\u8FD9\u6279\u6761\u76EE\u786E\u8BA4\u524D\u7684\u6570\u91CF\u3001\u786E\u8BA4\u4EBA\u548C\u5F85\u76D8\u72B6\u6001\u3002\u6B64\u524D\u9010\u9879\u786E\u8BA4\u7684\u8BB0\u5F55\u4FDD\u7559\u3002"}),i&&(0,dt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:i})]}),(0,dt.jsxs)(Bc,{children:[(0,dt.jsx)(Z,{variant:"outline",disabled:s==="submitting",onClick:()=>t(!1),children:s==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),s!=="success"&&(0,dt.jsx)(Z,{disabled:!n||s==="submitting"||m?.status!=="confirmed",onClick:()=>void h(),children:s==="submitting"?"\u6B63\u5728\u64A4\u9500\u2026":"\u64A4\u9500\u672C\u6279\u786E\u8BA4"})]})]})})}var T=R(ee(),1),XL=50,H1=mi;function oh({onBack:e,allowedBuildings:t=Xu,month:a,onMonthChange:o,scope:r,onScopeChange:n,initialBuilding:s,onBuildingChange:l,initialFilter:i,drafts:u,readOnlyReason:d}){let f=Wo(),m=f.stocktakeReadOnly===!0,h=ja(f,"create"),b=s&&t.includes(s)?s:t[0],[y,x]=(0,z.useState)(null),[c,p]=(0,z.useState)(null),g=go(f,"confirm",c?.lines||[]),k=go(f,"update",c?.lines||[]),C=hc(f,c),[w,S]=(0,z.useState)("loading"),[L,E]=(0,z.useState)(""),[P,j]=(0,z.useState)(!1),[ne,q]=(0,z.useState)(null),H=(0,z.useRef)(!1),K=(0,z.useRef)(!0);(0,z.useEffect)(()=>(K.current=!0,()=>{K.current=!1}),[]);let[D,ae]=(0,z.useState)(null),[U,ue]=(0,z.useState)("idle"),[Ae,be]=(0,z.useState)(""),[ge,se]=(0,z.useState)(!1),[De,It]=(0,z.useState)(0),[J,W]=(0,z.useState)(i&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(i)?i:"all"),[Bt,Et]=(0,z.useState)(""),[yt,rt]=(0,z.useState)(1),[Fe,sr]=(0,z.useState)(new Set),ke=(0,z.useRef)(0),de=(0,z.useRef)(!1),_=(0,z.useRef)(new Map),Ye=(0,z.useRef)(new Map),xe=(0,z.useRef)(new Map),vt=(0,z.useRef)(new Map),[ri,ms]=(0,z.useState)(!1),[lr,_c]=(0,z.useState)(!1),[_t,qc]=(0,z.useState)(null),[ni,ps]=(0,z.useState)(""),[rh,nh]=(0,z.useState)(!1),[YL,Nc]=(0,z.useState)(0),Uc=(0,z.useRef)(!1),si=(0,z.useRef)(null),wt=(0,z.useRef)(""),li=(0,z.useMemo)(()=>{if(!m||!c)return null;let A={success:0,error:0,unconfirmed:0};for(let N of c.lines){let G=N.sync?.version===N.version?N.sync.status:void 0;G==="error"||G==="success"?A[G]++:A.unconfirmed++}return A},[m,c]),he=`${r}:${a}:${b}`,ii=fi(c);wt.current=he,(0,z.useEffect)(()=>q(null),[he]),(0,z.useEffect)(()=>{let A=!1,N,G=Date.now()+12e4;if(qc(null),ps(""),m||!c||c.month!==a||c.building!==b||c.scope!==r||a<"2026-10")return;async function ce(){try{let fe=await cS(a,b,r);if(A)return;qc(fe),ps("");let Ke=Date.now()<G;fe.workerEnabled!==!1&&(fe.pending+fe.syncing>0||Ke&&fe.error>0)&&(N=setTimeout(()=>void ce(),Ke?5e3:3e4))}catch(fe){A||ps(ft(fe))}}return ce(),()=>{A=!0,N&&clearTimeout(N)}},[a,b,r,c?.month,c?.building,c?.scope,c?.version,YL,m]);async function KL(){if(m||!k||_t?.workerEnabled===!1||Uc.current)return;Uc.current=!0;let A=he;si.current?.key!==A&&(si.current={key:A,id:Oa()}),nh(!0),ps("");try{let N=await dS({month:a,building:b,scope:r,clientMutationId:si.current.id});si.current=null,wt.current===A&&(qc(N),Nc(G=>G+1))}catch(N){wt.current===A&&ps(ft(N))}finally{nh(!1),Uc.current=!1}}let ui=r==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8",bo=a===H1(),Xr=(0,z.useCallback)(async(A=!1)=>{let N=++ke.current;A&&(It(ce=>ce+1),Nc(ce=>ce+1)),E("");let G=`${r}:${a}:${b}`;if(!A&&_.current.get(G)){p(_.current.get(G)),x(Ye.current.get(a)||null),ae(Ye.current.get(a)?.generation||null),S("ready");return}_.current.get(G)||(p(null),S("loading"));try{let[ce,fe]=await Promise.all([Jl(a,b,r),Ip(a)]);if(N!==ke.current)return;let Ke=_.current.get(G),Nt=Fc(ce,Ke);_.current.set(G,Nt),Ye.current.set(a,fe),p(Nt),x(fe),ae(fe.generation||null),se(!1),S("ready")}catch(ce){N===ke.current&&(E(ft(ce)),S("error"))}},[a,b,r]);(0,z.useEffect)(()=>(Xr(),()=>{ke.current++}),[Xr]),(0,z.useEffect)(()=>{rt(1),Et(""),W(i&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(i)?i:"all"),ms(!1),_c(!1)},[r,a,b,i]),(0,z.useEffect)(()=>{be(""),ue("idle"),se(!1)},[a]),(0,z.useEffect)(()=>{if(!D||D.month!==a||ge||!(D.status==="queued"||D.status==="running"||D.status==="error"&&D.retryAt))return;let A=!1,N,G=ke.current,ce=Date.now()+12e4,fe=async()=>{try{let Ke=await Ip(a);if(A||G!==ke.current)return;if(Ye.current.set(a,Ke),x(Ke),be(""),!_.current.get(he)&&Ke.buildings.some(vs=>vs.building===b&&(r==="review"?vs.review?.status:vs.status)!=="not_started")){let vs=await Jl(a,b,r);if(A||G!==ke.current)return;let hh=Fc(vs,_.current.get(he));_.current.set(he,hh),p(hh),S("ready")}ae(Ke.generation||null);let Nt=Ke.generation;if(!Nt||!(Nt.status==="queued"||Nt.status==="running"||Nt.status==="error"&&Nt.retryAt))return;if(Date.now()>=ce){se(!0);return}N=setTimeout(()=>void fe(),2e3)}catch(Ke){!A&&G===ke.current&&(be(`\u751F\u6210\u72B6\u6001\u8BFB\u53D6\u5931\u8D25\uFF1A${ft(Ke)}`),se(!0))}};return N=setTimeout(()=>void fe(),500),()=>{A=!0,clearTimeout(N)}},[D?.id,D?.status,D?.retryAt,a,b,he,r,ge,De]);let sh=(0,z.useCallback)(A=>{let N=A.toLocaleLowerCase(),G=xe.current.get(N);if(!G){G=rS(A),xe.current.set(N,G);let ce=G;ce.finally(()=>{xe.current.get(N)===ce&&xe.current.delete(N)}).catch(()=>{}),xe.current.size>100&&xe.current.delete(xe.current.keys().next().value)}return G},[]),ZL=(0,z.useCallback)((A,N)=>{let G=_.current.get(he);if(!G||fi(G)!==ii)return;E(fe=>fe==="\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE"?"":fe);let ce={...G,version:Math.max(G.version,N),lines:G.lines.map(fe=>fe.inventory.recordId!==A.inventory.recordId||fe.inventory.building!==A.inventory.building||fe.inventory.specialty!==A.inventory.specialty?fe:fe.version>A.version?r==="sample"?Hc(fe,A):fe:r==="sample"?Hc(A,fe):A)};_.current.set(he,ce),wt.current===he&&p(ce)},[he,ii,r]),JL=(0,z.useCallback)((A,N)=>{let G=`sample:${A.month}:${A.building}`,ce=_.current.get(G);if(G!==he||!ce||fi(ce)!==ii)return;let fe={...ce,lines:ce.lines.map(Ke=>Ke.inventory.recordId===A.recordId&&!Ke.photos?.some(Nt=>Nt.id===N.id)?{...Ke,photos:[...Ke.photos||[],N]}:Ke)};_.current.set(G,fe),wt.current===G&&p(fe)},[he,ii]),$L=(0,z.useCallback)((A,N)=>sr(G=>{let ce=new Set(G);return N?ce.add(A):ce.delete(A),ce}),[]),lh=(0,z.useMemo)(()=>({filter:J,search:Bt}),[J,Bt]),ci=(0,z.useDeferredValue)(lh),ih=ci!==lh,hs=(0,z.useMemo)(()=>Lh(c?.lines||[],ci.filter,ci.search),[c,ci]),zc=Math.max(1,Math.ceil(hs.length/XL)),ir=Math.min(yt,zc),uh=(0,z.useMemo)(()=>vh(hs),[hs]),e0=(0,z.useMemo)(()=>bh(uh,ir,XL),[uh,ir]),di=c?.lines.filter(A=>A.status==="confirmed").length||0,ch=A=>{let N=vt.current.get(A);return N||(N=Oa(),vt.current.set(A,N)),N};async function t0(){if(!(!h||de.current||!bo)){de.current=!0,ue("submitting"),be("");try{let A=await sS({month:a,clientMutationId:ch(`generate:${a}`)});if(vt.current.delete(`generate:${a}`),ue("idle"),wt.current!==he)return;ae(A),se(!1),(A.status==="success"||A.status==="error"&&!A.retryAt)&&await Xr(!0)}catch(A){if(wt.current!==he){ue("idle");return}be(`\u751F\u6210\u8BF7\u6C42\u672A\u786E\u8BA4\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u6216\u91CD\u8BD5\uFF1A${ft(A)}`),ue("error")}finally{de.current=!1}}}async function a0(){if(!(!g||!c||de.current||Fe.size)){if(di!==c.lines.length){W("pending"),rt(1),E("\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE");return}de.current=!0,S("submitting"),E("");try{let A=await mS({scope:r,month:a,building:b,expectedVersion:c.version,clientMutationId:ch(`finish:${he}:${c.version}`)}),N={...c,...A};_.current.set(he,N),wt.current===he&&(p(N),S("ready"))}catch(A){wt.current===he&&(E(ft(A)),S("error"))}finally{de.current=!1}}}let qt=Fe.size>0||w==="submitting"||U==="submitting",dh=go(f,"export",c?.lines||[]),fh=!!(c&&c.month===a&&c.building===b&&c.scope===r&&c.lines.length&&t.includes(b)&&go(f,"read",c.lines)&&dh);async function o0(){if(!fh||!c||H.current||qt||w==="loading")return;H.current=!0,j(!0),q(null);let A=he;try{let[N,{downloadStocktakeExport:G}]=await Promise.all([nS(a,b,r),import("./chunks/inventory-stocktake.export-FCRFE5A2.mjs")]);if(!K.current||wt.current!==A)return;if(!N||N.month!==a||N.building!==b||N.scope!==r)throw new Error("\u5BFC\u51FA\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u6216\u697C\u680B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5");let ce=G(N);q({error:!1,text:`\u5DF2\u751F\u6210 ${b}${ui}\u8868\u683C\uFF0C\u5171 ${ce} \u6761\u8BB0\u5F55`})}catch(N){K.current&&wt.current===A&&q({error:!0,text:`\u5BFC\u51FA\u5931\u8D25\uFF1A${ft(N)}`})}finally{H.current=!1,K.current&&j(!1)}}let gs=D?.month===a&&(D.status==="queued"||D.status==="running"),ys=D?.month===a?D.buildings.filter(A=>A.status==="error")||[]:[],mh=c?.lines.filter(A=>A.actualQuantity!==null&&A.actualQuantity!==A.inventory.quantity).length||0,ph=c?[c.createdAt,c.completedAt||"",...c.lines.map(A=>A.updatedAt)].sort().at(-1):null;return(0,T.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,T.jsx)(aS,{title:ui,updatedAt:ph?new Date(ph).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"\u2014",actions:(0,T.jsxs)(Z,{"aria-label":"\u8FD4\u56DE\u706F\u5854\u5DE5\u4F5C\u53F0",variant:"outline",disabled:qt,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:e,children:[(0,T.jsx)(Hl,{className:"h-4 w-4"}),"\u8FD4\u56DE\u5DE5\u4F5C\u53F0"]})}),(0,T.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[d==="unverified-ledger"&&(0,T.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"\u5386\u53F2\u76D8\u70B9\u53EA\u8BFB\uFF0C\u5C1A\u672A\u6838\u9A8C\u63A5\u7BA1"}),(0,T.jsxs)(Sp,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,T.jsxs)(Lp,{className:"stocktake-command border-b border-blue-100",children:[(0,T.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"\u76D8\u70B9\u9875\u9762",children:["sample","review"].map(A=>(0,T.jsx)(Z,{variant:r===A?"secondary":"ghost","aria-current":r===A?"page":void 0,disabled:qt,onClick:()=>{A!==r&&(p(null),S("loading"),n(A))},children:A==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8"},A))}),(0,T.jsxs)("div",{className:"stocktake-title",children:[(0,T.jsxs)("div",{className:"stocktake-title-left",children:[(0,T.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,T.jsx)(er,{className:"h-5 w-5 text-blue-600"}),ui,"\u6E05\u5355"]}),c?.status==="completed"&&(0,T.jsx)(zr,{variant:"secondary",children:"\u5DF2\u5B8C\u6210"})]}),(0,T.jsxs)("div",{className:"stocktake-command-actions",children:[dh&&(0,T.jsxs)(Z,{variant:"outline",size:"sm",disabled:!fh||P||qt||w==="loading",onClick:()=>void o0(),title:"\u5BFC\u51FA\u5F53\u524D\u697C\u680B\u5168\u90E8\u5DF2\u4FDD\u5B58\u8BB0\u5F55\uFF0C\u4E0D\u53D7\u7B5B\u9009\u548C\u5206\u9875\u5F71\u54CD",children:[P?(0,T.jsx)(Qt,{className:"h-4 w-4 animate-spin"}):(0,T.jsx)(Gl,{className:"h-4 w-4"}),P?"\u5BFC\u51FA\u4E2D\u2026":`\u5BFC\u51FA${b}\u5168\u90E8\u8BB0\u5F55`]}),(0,T.jsx)(GL,{label:"\u76D8\u70B9\u6708\u4EFD",month:a,disabled:qt,onChange:A=>{o(A),rt(1),W("all")}}),(0,T.jsxs)(Z,{variant:"outline",size:"sm",disabled:qt||w==="loading",onClick:()=>{Nc(A=>A+1),Xr(!0)},"aria-label":"\u5237\u65B0\u76D8\u70B9\u72B6\u6001",children:[(0,T.jsx)(Ql,{className:"h-4 w-4"}),"\u5237\u65B0"]}),bo&&h&&(0,T.jsxs)(Z,{size:"sm",disabled:qt||gs||w==="loading",onClick:()=>void t0(),children:[(0,T.jsx)(Xl,{className:"h-4 w-4"}),U==="submitting"?"\u63D0\u4EA4\u4E2D\u2026":gs?"\u751F\u6210\u4E2D":"\u751F\u6210\u672C\u6708\u6E05\u5355"]})]})]}),(0,T.jsx)("nav",{className:"stocktake-building-nav","aria-label":"\u76D8\u70B9\u697C\u680B",children:t.map(A=>{let N=_.current.get(`${r}:${a}:${A}`),G=y?.month===a?y.buildings.find(Nt=>Nt.building===A):null,ce=r==="review"?G?.review:G,fe=N?.lines.length??ce?.total??0,Ke=N?.lines.filter(Nt=>Nt.status==="confirmed").length??ce?.confirmed??0;return(0,T.jsxs)(Z,{disabled:qt,"aria-pressed":A===b,variant:"ghost",onClick:()=>{l(A),rt(1),W("all")},children:[A,(0,T.jsx)("span",{children:ce?.status==="not_started"&&!N?"\u672A\u751F\u6210":`${Ke}/${fe}`})]},A)})})]}),(U==="submitting"||gs||ys.length>0||Ae||D?.month===a&&D.status==="success")&&(0,T.jsxs)("div",{className:`stocktake-generation ${ys.length||Ae?"stocktake-generation-error":""}`,role:ys.length||Ae?"alert":"status",children:[U==="submitting"?(0,T.jsxs)(T.Fragment,{children:[(0,T.jsx)(Qt,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u63D0\u4EA4\u751F\u6210\u4EFB\u52A1\u2026"]}):Ae?(0,T.jsx)("span",{children:Ae}):gs?(0,T.jsxs)(T.Fragment,{children:[(0,T.jsx)(Qt,{className:`h-4 w-4 ${ge?"":"animate-spin"}`}),(0,T.jsx)("span",{children:ge?"\u540E\u53F0\u4ECD\u5728\u751F\u6210\uFF0C\u53EF\u79BB\u5F00\u9875\u9762":`\u6B63\u5728\u751F\u6210 \xB7 ${D?.buildings.filter(A=>A.status==="done").length||0}/${D?.buildings.length||0} \u680B`})]}):ys.length?(0,T.jsxs)("span",{children:[yh(ys),D?.retryAt?" \xB7 \u5C06\u81EA\u52A8\u91CD\u8BD5":""]}):(0,T.jsx)("span",{children:"\u672C\u6708\u6E05\u5355\u5DF2\u751F\u6210"}),ge&&(0,T.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>void Xr(!0),children:"\u67E5\u770B\u8FDB\u5EA6"})]}),ne&&(0,T.jsx)("div",{className:ne.error?"stocktake-error":"stocktake-generation",role:ne.error?"alert":"status",children:ne.text}),L&&(0,T.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,T.jsx)("span",{children:L}),(0,T.jsx)(Z,{size:"sm",variant:"outline",disabled:qt,onClick:()=>void Xr(!0),children:"\u91CD\u65B0\u52A0\u8F7D"})]}),w==="loading"&&(0,T.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,T.jsx)(Qt,{className:"animate-spin"}),"\u52A0\u8F7D\u4E2D"]}),w!=="loading"&&!c&&w!=="error"&&(0,T.jsxs)("div",{className:"stocktake-empty",children:[(0,T.jsx)(er,{className:"h-7 w-7 text-slate-300"}),(0,T.jsxs)("span",{children:[b," \xB7"," ",gs?"\u6E05\u5355\u751F\u6210\u4E2D":bo?"\u5C1A\u672A\u751F\u6210\u76D8\u70B9\u6E05\u5355":"\u672C\u6708\u6682\u65E0\u76D8\u70B9\u660E\u7EC6"]})]}),c&&c.scope===r&&c.month===a&&c.building===b&&(0,T.jsxs)("section",{"aria-busy":ih,className:"stocktake-list",children:[c.bulkTask&&(0,T.jsx)("div",{className:"stocktake-generation",role:c.bulkTask.status==="error"?"alert":"status",children:c.bulkTask.status==="error"?c.bulkTask.error:"\u6279\u91CF\u786E\u8BA4\u5904\u7406\u4E2D\uFF0C\u8349\u7A3F\u5DF2\u4FDD\u7559"}),li&&(0,T.jsxs)("details",{className:"stocktake-generation",children:[(0,T.jsx)("summary",{children:"\u53EA\u8BFB\u5FEB\u7167 \xB7 \u67E5\u770B\u5386\u53F2\u540C\u6B65\u56DE\u6267"}),(0,T.jsxs)("p",{children:["\u5FEB\u7167\u4FDD\u5B58\u65F6\uFF0C\u98DE\u4E66\u540C\u6B65\u6210\u529F ",li.success," \u9879\uFF0C\u5931\u8D25 ",li.error," \u9879\uFF0C\u5176\u4F59 ",li.unconfirmed," \u9879\u5F85\u6838\u5BF9\u3002"]})]}),!m&&(_t||ni)&&(0,T.jsxs)("div",{className:"stocktake-generation",role:ni||_t?.error?"alert":"status",children:[(0,T.jsx)("span",{children:_t?.workerEnabled===!1?"\u98DE\u4E66\u7ED3\u679C\u540C\u6B65\u672A\u542F\u7528":ni||(_t?.error?`\u98DE\u4E66\u540C\u6B65\u5931\u8D25 ${_t.error} \u9879 \xB7 ${_t.message}`:_t&&_t.pending+_t.syncing>0?`\u98DE\u4E66\u540C\u6B65\u4E2D \xB7 \u5DF2\u540C\u6B65 ${_t.success}/${c.lines.length}`:"\u98DE\u4E66\u5DF2\u540C\u6B65")}),k&&_t?.workerEnabled!==!1&&(ni||!!_t?.error)&&(0,T.jsx)(Z,{size:"sm",variant:"outline",disabled:rh||!k,onClick:()=>void KL(),children:rh?"\u63D0\u4EA4\u4E2D\u2026":"\u91CD\u8BD5\u540C\u6B65"})]}),(0,T.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,T.jsxs)("div",{className:"stocktake-list-title",children:[b,ui,"\u6E05\u5355",(0,T.jsxs)("span",{className:"stocktake-progress",children:["\u5DF2\u76D8 ",(0,T.jsx)("b",{children:di})," / ",c.lines.length]}),(0,T.jsxs)("span",{className:"stocktake-progress",children:["\u5F85\u76D8 ",(0,T.jsx)("b",{children:c.lines.length-di})]}),(0,T.jsxs)("span",{className:`stocktake-progress ${mh?"stocktake-difference":""}`,children:["\u5DEE\u5F02 ",(0,T.jsx)("b",{children:mh})]}),ih&&(0,T.jsx)(Qt,{"aria-label":"\u7B5B\u9009\u4E2D",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,T.jsxs)("div",{className:"stocktake-toolbar",children:[(0,T.jsx)("div",{className:"stocktake-filter","aria-label":"\u76D8\u70B9\u72B6\u6001",children:[["all","\u5168\u90E8"],["pending","\u5F85\u76D8"],["confirmed","\u5DF2\u76D8"],["difference","\u5DEE\u5F02"],["surplus","\u76D8\u76C8"],["shortage","\u76D8\u4E8F"],["matched","\u4E00\u81F4"]].map(([A,N])=>(0,T.jsx)(Z,{size:"sm",variant:J===A?"secondary":"ghost","aria-pressed":J===A,onClick:()=>{W(A),rt(1)},children:N},A))}),r==="review"&&g&&bo&&c.status==="open"&&(0,T.jsx)(Z,{size:"sm",disabled:qt||di===c.lines.length,onClick:()=>ms(!0),children:c.bulkTask&&["queued","running"].includes(c.bulkTask.status)?"\u67E5\u770B\u5904\u7406\u7ED3\u679C":"\u4E00\u952E\u786E\u8BA4"}),r==="review"&&C&&bo&&c.latestBulk?.status==="confirmed"&&(0,T.jsx)(Z,{size:"sm",variant:"outline",disabled:qt,onClick:()=>_c(!0),children:"\u4E00\u952E\u64A4\u9500"}),(0,T.jsxs)("div",{className:"stocktake-search",children:[(0,T.jsx)(Yl,{"aria-hidden":"true"}),(0,T.jsx)(Ra,{"aria-label":"\u67E5\u627E\u76D8\u70B9\u6761\u76EE",placeholder:"\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u5E93\u4F4D",value:Bt,onChange:A=>{Et(A.target.value),rt(1)}})]})]})]}),c.shortfall>0&&(0,T.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["\u968F\u673A\u5019\u9009\u4E0D\u8DB3 ",c.shortfall," \u9879\uFF0C\u8FD1\u671F\u5DF2\u76D8\u6761\u76EE\u672A\u91CD\u590D\u62BD\u53D6\u3002"]}),r==="sample"&&bo&&c.status!=="completed"&&ja(f,"update")&&(0,T.jsx)("p",{className:"stocktake-photo-hint",children:"\u53EF\u5C06\u7167\u7247\u62D6\u5230\u5BF9\u5E94\u8BB0\u5F55\uFF0C\u6216\u9009\u4E2D\u8BB0\u5F55\u540E\u6309 Ctrl+V \u7C98\u8D34\u3002"}),(0,T.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,T.jsx)("span",{children:"\u7269\u54C1 / \u7C7B\u522B\u53F7"}),(0,T.jsx)("span",{className:"stocktake-location",children:"\u5E93\u4F4D"}),(0,T.jsx)("span",{children:"\u6765\u6E90"}),(0,T.jsx)("span",{className:"stocktake-number",children:"\u53F0\u8D26\u6570\u91CF"}),(0,T.jsx)("span",{children:"\u5B9E\u76D8\u6570\u91CF"}),(0,T.jsx)("span",{className:"stocktake-number",children:"\u5DEE\u5F02"}),(0,T.jsx)("span",{children:"\u786E\u8BA4\u4EBA"}),(0,T.jsx)("span",{className:"stocktake-action-head",children:"\u64CD\u4F5C"})]}),e0.map(A=>(0,T.jsxs)("section",{"aria-label":`${A.name}\u76D8\u70B9\u5206\u7EC4`,children:[(0,T.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,T.jsx)("span",{children:A.name}),(0,T.jsxs)("small",{children:["\u5DF2\u76D8 ",A.confirmed," / ",A.total]})]}),A.lines.map(N=>(0,T.jsx)(FL,{line:N,scope:r,month:a,syncWorkerEnabled:_t?.workerEnabled!==!1&&!m,readOnly:!bo||c.status==="completed"||!!(c.bulkTask&&["queued","running"].includes(c.bulkTask.status))||w==="submitting",searchPeople:sh,onSaved:ZL,onPhotoSaved:JL,onBusy:$L,drafts:u},`${r}:${c.month}:${c.building}:${N.inventory.recordId}:${N.inventory.unit}:${N.lastUndoneAt||""}`))]},A.name)),!hs.length&&(0,T.jsx)("div",{className:"stocktake-empty",children:c.lines.length?"\u6682\u65E0\u5339\u914D\u6761\u76EE":"\u672C\u697C\u672C\u6708\u65E0\u5F85\u76D8\u6761\u76EE"}),(0,T.jsxs)("div",{className:"stocktake-footer",children:[(0,T.jsxs)("span",{children:["\u7B2C ",ir," / ",zc," \u9875 \xB7 \u5171 ",hs.length," \u9879"]}),(0,T.jsxs)("div",{children:[(0,T.jsx)(Z,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0A\u4E00\u9875",disabled:ir<=1||qt,onClick:()=>rt(ir-1),children:(0,T.jsx)(Br,{})}),(0,T.jsx)(Z,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0B\u4E00\u9875",disabled:ir>=zc||qt,onClick:()=>rt(ir+1),children:(0,T.jsx)(_r,{})}),g&&(0,T.jsx)(Z,{disabled:!bo||qt||c.status==="completed",onClick:()=>void a0(),children:c.status==="completed"?"\u5DF2\u5B8C\u6210":w==="submitting"?"\u4FDD\u5B58\u4E2D\u2026":"\u5B8C\u6210\u672C\u697C\u76D8\u70B9"})]})]})]})]})]}),r==="review"&&c?.scope===r&&c.month===a&&c.building===b&&(0,T.jsx)(VL,{open:ri,onOpenChange:ms,sheet:c,drafts:u,searchPeople:sh,onSubmitting:A=>{wt.current===he&&S(A?"submitting":"ready")},onAccepted:A=>{let N={...c,bulkTask:A};_.current.set(he,N),wt.current===he&&p(N)},onSaved:A=>{_.current.set(he,A),wt.current===he&&(p(A),E(""))}},he),r==="review"&&c?.scope===r&&c.month===a&&c.building===b&&(0,T.jsx)(jL,{open:lr,onOpenChange:_c,sheet:c,onSubmitting:A=>{wt.current===he&&S(A?"submitting":"ready")},onSaved:A=>{let N=new Set(c.lines.filter(G=>G.status==="confirmed").map(G=>G.inventory.recordId));A.lines.filter(G=>G.status==="draft"&&N.has(G.inventory.recordId)).forEach(G=>u.delete(`review:${a}:${b}:${G.inventory.recordId}`)),_.current.set(he,A),wt.current===he&&(p(A),E(""))}},`undo:${he}`)]})}var QL=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
  background: var(--card);
  border-color: var(--stocktake-border);
  color: var(--color-blue-700);
  box-shadow: var(--shadow-xs);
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
  grid-template-columns: minmax(10rem, 2fr) minmax(5rem, 0.9fr) 3.5rem 5rem 6rem 3.5rem minmax(8rem, 1.1fr) 7rem;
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
.lh-stocktake .stocktake-item-top {
  display: flex;
  min-width: 0;
  align-items: center;
  gap: .35rem;
}
.lh-stocktake .stocktake-item-top > strong {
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
  max-width: 68%;
}
.lh-stocktake .stocktake-evidence-strip {
  max-width: 4.5rem;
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
  .lh-stocktake .stocktake-evidence-action, .lh-stocktake .stocktake-evidence-thumb {
    width: 2.15rem;
    height: 2.15rem;
  }
}
@media (max-width: 1100px) {
  .lh-stocktake .stocktake-row {
    grid-template-columns: minmax(8rem, 1.8fr) 3rem 4rem 5rem 3rem minmax(7rem, 1fr) 7rem;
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
  .lh-stocktake .inventory-stocktake {
    padding: 0.75rem;
  }
  .lh-stocktake .stocktake-command {
    padding: 0.875rem 0.75rem;
  }
  .lh-stocktake .stocktake-command-actions {
    width: 100%;
    justify-content: space-between;
  }
  .lh-stocktake .stocktake-command .stocktake-building-nav button {
    min-width: 4.5rem;
    padding-inline: 0.625rem;
  }
  .lh-stocktake .stocktake-generation {
    padding-inline: 0.75rem;
  }
  .lh-stocktake .stocktake-row {
    grid-template-columns: repeat(3, minmax(0, 1fr));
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
  .lh-stocktake .stocktake-list-header {
    padding: 0.875rem 0.75rem;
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
    flex: 1;
    min-width: 10rem;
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
`;var we=R(ee(),1);function G1(e){let t=e?.principal;if(!t?.accountId||!t.role||!t.effectiveAuthorization||!Array.isArray(e.allowedBuildings)||e.allowedBuildings.some(s=>!Xu.includes(s)))throw new Error("\u706F\u5854\u672A\u8FD4\u56DE\u6709\u6548\u7684\u76D8\u70B9\u8D26\u53F7\u6216\u697C\u680B\u8303\u56F4");let a=[...new Set(e.allowedBuildings)];if(!ja(t,"read"))throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u67E5\u770B\u6743\u9650");if(!a.length)throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u53EF\u76D8\u70B9\u7684\u697C\u680B");let{mode:o,readOnlyReason:r}=e;return{principal:{...t,stocktakeReadOnly:o!=="active"&&o!=="fixture"||r==="unverified-ledger"},allowedBuildings:a,mode:o,readOnlyReason:r,historyMissing:e.historyMissing===!0,historyRestoring:e.historyRestoring===!0,canImportHistory:o==="readonly"&&e.canImportHistory===!0}}function V1({canImport:e,reload:t}){let[a,o]=(0,We.useState)(null),[r,n]=(0,We.useState)(""),[s,l]=(0,We.useState)(!1),i=(0,We.useRef)(null);(0,We.useEffect)(()=>()=>i.current?.abort(),[]);async function u(){if(!e||!a||i.current)return;let d=new AbortController;i.current=d,l(!0),n("");try{await Va.post("/api/inventory-management/stocktake/history-snapshot",a,{headers:{"Content-Type":"application/octet-stream"},signal:d.signal,timeout:9e4}),d.signal.aborted||await t(!0)}catch(f){if(d.signal.aborted)return;let m=f?.response,h=m?.data?.message;n(typeof h=="string"&&h?h:"\u672A\u80FD\u786E\u8BA4\u4E0A\u4F20\u7ED3\u679C\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u540E\u91CD\u8BD5"),m?.status===403&&await t()}finally{i.current=null,d.signal.aborted||l(!1)}}return(0,we.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,we.jsx)("h2",{className:"font-semibold",children:"\u76D8\u70B9\u5386\u53F2\u5FEB\u7167\u5C1A\u672A\u5B89\u88C5"}),e?(0,we.jsxs)(we.Fragment,{children:[(0,we.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,we.jsx)("span",{children:"\u9009\u62E9\u672A\u7ECF\u538B\u7F29\u7684\u539F\u59CB JSON \u5FEB\u7167\uFF08\u539F\u540D inventory-stocktake-ledger.json\uFF09"}),(0,we.jsx)(Ra,{type:"file",accept:".json,application/json",disabled:s,onChange:d=>{o(d.currentTarget.files?.[0]??null),n("")}})]}),(0,we.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u4EC5\u63A5\u53D7\u4E0E\u5168\u666F\u505C\u5199\u65F6\u6838\u9A8C\u7ED3\u679C\u4E00\u81F4\u7684\u5FEB\u7167\u3002"})]}):(0,we.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u7BA1\u7406\u5458\u5B89\u88C5\u540E\uFF0C\u8BF7\u5237\u65B0\u67E5\u770B\u76D8\u70B9\u8BB0\u5F55\u3002"}),r&&(0,we.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:r}),(0,we.jsxs)("div",{className:"flex flex-wrap gap-2",children:[e&&(0,we.jsx)(Z,{type:"button",size:"sm",disabled:!a||s,onClick:u,children:s?"\u6B63\u5728\u4E0A\u4F20\u2026":"\u4E0A\u4F20\u5386\u53F2\u5FEB\u7167"}),(0,we.jsx)(Z,{type:"button",size:"sm",variant:"outline",disabled:s,onClick:()=>void t(),children:"\u5237\u65B0\u72B6\u6001"})]})]})}function j1({options:e,session:t}){let[a,o]=(0,We.useState)(e.readUrl);(0,We.useEffect)(()=>{let y=()=>o(e.readUrl());return window.addEventListener("popstate",y),()=>window.removeEventListener("popstate",y)},[e]);let r=(0,We.useMemo)(()=>new URL(a,window.location.origin),[a]),n=r.searchParams.get("scope"),s=n==="review"?"review":"sample",l=r.searchParams.get("month"),i=pi(l),u=r.searchParams.get("building"),d=u&&t.allowedBuildings.includes(u)?u:t.allowedBuildings[0],f=r.searchParams.get("filter"),[m]=(0,We.useState)(()=>new it(t.principal,t.principal.stocktakeReadOnly?null:void 0));(0,We.useEffect)(()=>{function y(x){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...m.values()].some(c=>c.dirty)&&(x.preventDefault(),x.returnValue="")}return window.addEventListener("beforeunload",y),()=>window.removeEventListener("beforeunload",y)},[m]);function h(y,x=!1){let c=new URL(e.readUrl(),window.location.origin);c.searchParams.set("scope",s==="sample"?"focus":"review"),c.searchParams.set("month",i),c.searchParams.set("building",d),c.searchParams.delete("filter");for(let[p,g]of Object.entries(y))c.searchParams.set(p,g);e.navigate("/stocktake?"+c.searchParams.toString(),x),o(e.readUrl())}let b=u!==null&&!t.allowedBuildings.includes(u)?"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u67E5\u770B\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u697C\u680B":l!==null&&l!==i?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u6708\u4EFD\u65E0\u6548":n!==null&&!["sample","focus","review"].includes(n)?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u7C7B\u578B\u65E0\u6548":"";return b?(0,we.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,we.jsx)("p",{role:"alert",children:b}),(0,we.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>h({},!0),children:["\u6253\u5F00",i," \xB7 ",d,s==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8"]})]}):(0,we.jsx)(Em.Provider,{value:t.principal,children:(0,we.jsx)(oh,{month:i,scope:s,initialBuilding:d,initialFilter:f,allowedBuildings:t.allowedBuildings,drafts:m,onBack:e.onBack,readOnlyReason:t.readOnlyReason,onBuildingChange:y=>h({building:y}),onMonthChange:y=>h({month:y}),onScopeChange:y=>h({scope:y==="sample"?"focus":"review"})})})}function X1({options:e}){let[t,a]=(0,We.useState)(null),[o,r]=(0,We.useState)(""),n=(0,We.useRef)(null),s=(0,We.useCallback)(async(i=!1)=>{n.current?.abort();let u=new AbortController;n.current=u,i&&a(null);try{let{data:d}=await Va.get("/api/inventory-management/stocktake/session",{signal:u.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(u.signal.aborted)return;let f=G1(d);a(f),r("")}catch(d){if(u.signal.aborted)return;a(null);let f=d?.response?.status;r(f===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":f===403?"\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u6743\u9650":d instanceof Error&&!f&&!("isAxiosError"in d)?d.message:"\u76D8\u70B9\u8EAB\u4EFD\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5")}},[]);if((0,We.useEffect)(()=>{s(!0);let i=()=>{document.visibilityState!=="hidden"&&s()},u=d=>{n.current?.abort(),a(null),r(d.detail===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u8BFB\u53D6\u8BE5\u76D8\u70B9\u8303\u56F4")};return window.addEventListener("focus",i),window.addEventListener("pageshow",i),document.addEventListener("visibilitychange",i),window.addEventListener("lighthouse-stocktake-access",u),()=>{n.current?.abort(),window.removeEventListener("focus",i),window.removeEventListener("pageshow",i),document.removeEventListener("visibilitychange",i),window.removeEventListener("lighthouse-stocktake-access",u)}},[s]),(0,We.useEffect)(()=>{if(!t?.historyRestoring)return;let i=window.setTimeout(()=>void s(),1200);return()=>window.clearTimeout(i)},[t,s]),!t)return(0,we.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:o?"alert":"status",children:[o||"\u6B63\u5728\u6838\u5BF9\u76D8\u70B9\u6743\u9650\u2026"," ",o&&(0,we.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void s(!0),children:"\u91CD\u65B0\u8BFB\u53D6"})]});let l=gS(t.principal)+JSON.stringify([t.allowedBuildings,t.principal.stocktakeReadOnly]);return t.historyRestoring?(0,we.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"\u6B63\u5728\u63A5\u5165\u5168\u666F\u76D8\u70B9\u5386\u53F2\u2026"}):t.historyMissing?(0,we.jsx)(V1,{canImport:t.canImportHistory===!0,reload:s},l+t.canImportHistory):(0,we.jsx)(j1,{options:e,session:t},l)}function pN(e,t){let a=document.createElement("style");a.textContent=QL;let o=document.createElement("div");o.className="lh-stocktake";let r=document.createElement("div");r.className="lh-stocktake",e.append(a,o),document.body.append(r);let n=(0,WL.createRoot)(o);return n.render((0,we.jsx)(xl.Provider,{value:r,children:(0,we.jsx)(X1,{options:t})})),()=>{n.unmount(),r.remove(),a.remove(),o.remove()}}export{pN as mountStocktake};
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
