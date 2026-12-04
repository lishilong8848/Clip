import{b as Ba,c as a0,d as R,e as Ya,f as ci,g as Nc,h as Uc,i as ph,j as di,k as hh,l as zc,m as fi,n as gh,o as yh,p as mi,q as vh,r as bh,s as kh,t as xh,u as ft}from"./chunks/chunk-53QFIEET.mjs";var Dh=Ba(Q=>{"use strict";var Gc=Symbol.for("react.transitional.element"),o0=Symbol.for("react.portal"),r0=Symbol.for("react.fragment"),n0=Symbol.for("react.strict_mode"),s0=Symbol.for("react.profiler"),l0=Symbol.for("react.consumer"),i0=Symbol.for("react.context"),u0=Symbol.for("react.forward_ref"),c0=Symbol.for("react.suspense"),d0=Symbol.for("react.memo"),wh=Symbol.for("react.lazy"),f0=Symbol.for("react.activity"),Sh=Symbol.iterator;function m0(e){return e===null||typeof e!="object"?null:(e=Sh&&e[Sh]||e["@@iterator"],typeof e=="function"?e:null)}var Ah={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},Th=Object.assign,Rh={};function Yr(e,t,a){this.props=e,this.context=t,this.refs=Rh,this.updater=a||Ah}Yr.prototype.isReactComponent={};Yr.prototype.setState=function(e,t){if(typeof e!="object"&&typeof e!="function"&&e!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,e,t,"setState")};Yr.prototype.forceUpdate=function(e){this.updater.enqueueForceUpdate(this,e,"forceUpdate")};function Eh(){}Eh.prototype=Yr.prototype;function Vc(e,t,a){this.props=e,this.context=t,this.refs=Rh,this.updater=a||Ah}var jc=Vc.prototype=new Eh;jc.constructor=Vc;Th(jc,Yr.prototype);jc.isPureReactComponent=!0;var Lh=Array.isArray;function Fc(){}var Pe={H:null,A:null,T:null,S:null},Oh=Object.prototype.hasOwnProperty;function Xc(e,t,a){var o=a.ref;return{$$typeof:Gc,type:e,key:t,ref:o!==void 0?o:null,props:a}}function p0(e,t){return Xc(e.type,t,e.props)}function Qc(e){return typeof e=="object"&&e!==null&&e.$$typeof===Gc}function h0(e){var t={"=":"=0",":":"=2"};return"$"+e.replace(/[=:]/g,function(a){return t[a]})}var Ch=/\/+/g;function Hc(e,t){return typeof e=="object"&&e!==null&&e.key!=null?h0(""+e.key):t.toString(36)}function g0(e){switch(e.status){case"fulfilled":return e.value;case"rejected":throw e.reason;default:switch(typeof e.status=="string"?e.then(Fc,Fc):(e.status="pending",e.then(function(t){e.status==="pending"&&(e.status="fulfilled",e.value=t)},function(t){e.status==="pending"&&(e.status="rejected",e.reason=t)})),e.status){case"fulfilled":return e.value;case"rejected":throw e.reason}}throw e}function Wr(e,t,a,o,r){var n=typeof e;(n==="undefined"||n==="boolean")&&(e=null);var s=!1;if(e===null)s=!0;else switch(n){case"bigint":case"string":case"number":s=!0;break;case"object":switch(e.$$typeof){case Gc:case o0:s=!0;break;case wh:return s=e._init,Wr(s(e._payload),t,a,o,r)}}if(s)return r=r(e),s=o===""?"."+Hc(e,0):o,Lh(r)?(a="",s!=null&&(a=s.replace(Ch,"$&/")+"/"),Wr(r,t,a,"",function(u){return u})):r!=null&&(Qc(r)&&(r=p0(r,a+(r.key==null||e&&e.key===r.key?"":(""+r.key).replace(Ch,"$&/")+"/")+s)),t.push(r)),1;s=0;var l=o===""?".":o+":";if(Lh(e))for(var i=0;i<e.length;i++)o=e[i],n=l+Hc(o,i),s+=Wr(o,t,a,n,r);else if(i=m0(e),typeof i=="function")for(e=i.call(e),i=0;!(o=e.next()).done;)o=o.value,n=l+Hc(o,i++),s+=Wr(o,t,a,n,r);else if(n==="object"){if(typeof e.then=="function")return Wr(g0(e),t,a,o,r);throw t=String(e),Error("Objects are not valid as a React child (found: "+(t==="[object Object]"?"object with keys {"+Object.keys(e).join(", ")+"}":t)+"). If you meant to render a collection of children, use an array instead.")}return s}function pi(e,t,a){if(e==null)return e;var o=[],r=0;return Wr(e,o,"","",function(n){return t.call(a,n,r++)}),o}function y0(e){if(e._status===-1){var t=e._result;t=t(),t.then(function(a){(e._status===0||e._status===-1)&&(e._status=1,e._result=a)},function(a){(e._status===0||e._status===-1)&&(e._status=2,e._result=a)}),e._status===-1&&(e._status=0,e._result=t)}if(e._status===1)return e._result.default;throw e._result}var Ih=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},v0={map:pi,forEach:function(e,t,a){pi(e,function(){t.apply(this,arguments)},a)},count:function(e){var t=0;return pi(e,function(){t++}),t},toArray:function(e){return pi(e,function(t){return t})||[]},only:function(e){if(!Qc(e))throw Error("React.Children.only expected to receive a single React element child.");return e}};Q.Activity=f0;Q.Children=v0;Q.Component=Yr;Q.Fragment=r0;Q.Profiler=s0;Q.PureComponent=Vc;Q.StrictMode=n0;Q.Suspense=c0;Q.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Pe;Q.__COMPILER_RUNTIME={__proto__:null,c:function(e){return Pe.H.useMemoCache(e)}};Q.cache=function(e){return function(){return e.apply(null,arguments)}};Q.cacheSignal=function(){return null};Q.cloneElement=function(e,t,a){if(e==null)throw Error("The argument must be a React element, but you passed "+e+".");var o=Th({},e.props),r=e.key;if(t!=null)for(n in t.key!==void 0&&(r=""+t.key),t)!Oh.call(t,n)||n==="key"||n==="__self"||n==="__source"||n==="ref"&&t.ref===void 0||(o[n]=t[n]);var n=arguments.length-2;if(n===1)o.children=a;else if(1<n){for(var s=Array(n),l=0;l<n;l++)s[l]=arguments[l+2];o.children=s}return Xc(e.type,r,o)};Q.createContext=function(e){return e={$$typeof:i0,_currentValue:e,_currentValue2:e,_threadCount:0,Provider:null,Consumer:null},e.Provider=e,e.Consumer={$$typeof:l0,_context:e},e};Q.createElement=function(e,t,a){var o,r={},n=null;if(t!=null)for(o in t.key!==void 0&&(n=""+t.key),t)Oh.call(t,o)&&o!=="key"&&o!=="__self"&&o!=="__source"&&(r[o]=t[o]);var s=arguments.length-2;if(s===1)r.children=a;else if(1<s){for(var l=Array(s),i=0;i<s;i++)l[i]=arguments[i+2];r.children=l}if(e&&e.defaultProps)for(o in s=e.defaultProps,s)r[o]===void 0&&(r[o]=s[o]);return Xc(e,n,r)};Q.createRef=function(){return{current:null}};Q.forwardRef=function(e){return{$$typeof:u0,render:e}};Q.isValidElement=Qc;Q.lazy=function(e){return{$$typeof:wh,_payload:{_status:-1,_result:e},_init:y0}};Q.memo=function(e,t){return{$$typeof:d0,type:e,compare:t===void 0?null:t}};Q.startTransition=function(e){var t=Pe.T,a={};Pe.T=a;try{var o=e(),r=Pe.S;r!==null&&r(a,o),typeof o=="object"&&o!==null&&typeof o.then=="function"&&o.then(Fc,Ih)}catch(n){Ih(n)}finally{t!==null&&a.types!==null&&(t.types=a.types),Pe.T=t}};Q.unstable_useCacheRefresh=function(){return Pe.H.useCacheRefresh()};Q.use=function(e){return Pe.H.use(e)};Q.useActionState=function(e,t,a){return Pe.H.useActionState(e,t,a)};Q.useCallback=function(e,t){return Pe.H.useCallback(e,t)};Q.useContext=function(e){return Pe.H.useContext(e)};Q.useDebugValue=function(){};Q.useDeferredValue=function(e,t){return Pe.H.useDeferredValue(e,t)};Q.useEffect=function(e,t){return Pe.H.useEffect(e,t)};Q.useEffectEvent=function(e){return Pe.H.useEffectEvent(e)};Q.useId=function(){return Pe.H.useId()};Q.useImperativeHandle=function(e,t,a){return Pe.H.useImperativeHandle(e,t,a)};Q.useInsertionEffect=function(e,t){return Pe.H.useInsertionEffect(e,t)};Q.useLayoutEffect=function(e,t){return Pe.H.useLayoutEffect(e,t)};Q.useMemo=function(e,t){return Pe.H.useMemo(e,t)};Q.useOptimistic=function(e,t){return Pe.H.useOptimistic(e,t)};Q.useReducer=function(e,t,a){return Pe.H.useReducer(e,t,a)};Q.useRef=function(e){return Pe.H.useRef(e)};Q.useState=function(e){return Pe.H.useState(e)};Q.useSyncExternalStore=function(e,t,a){return Pe.H.useSyncExternalStore(e,t,a)};Q.useTransition=function(){return Pe.H.useTransition()};Q.version="19.2.4"});var W=Ba((X1,Ph)=>{"use strict";Ph.exports=Dh()});var Gh=Ba(Ne=>{"use strict";function Zc(e,t){var a=e.length;e.push(t);e:for(;0<a;){var o=a-1>>>1,r=e[o];if(0<hi(r,t))e[o]=t,e[a]=r,a=o;else break e}}function _a(e){return e.length===0?null:e[0]}function yi(e){if(e.length===0)return null;var t=e[0],a=e.pop();if(a!==t){e[0]=a;e:for(var o=0,r=e.length,n=r>>>1;o<n;){var s=2*(o+1)-1,l=e[s],i=s+1,u=e[i];if(0>hi(l,a))i<r&&0>hi(u,l)?(e[o]=u,e[i]=a,o=i):(e[o]=l,e[s]=a,o=s);else if(i<r&&0>hi(u,a))e[o]=u,e[i]=a,o=i;else break e}}return t}function hi(e,t){var a=e.sortIndex-t.sortIndex;return a!==0?a:e.id-t.id}Ne.unstable_now=void 0;typeof performance=="object"&&typeof performance.now=="function"?(Mh=performance,Ne.unstable_now=function(){return Mh.now()}):(Wc=Date,Bh=Wc.now(),Ne.unstable_now=function(){return Wc.now()-Bh});var Mh,Wc,Bh,Ka=[],So=[],b0=1,ia=null,wt=3,Jc=!1,bs=!1,ks=!1,$c=!1,Nh=typeof setTimeout=="function"?setTimeout:null,Uh=typeof clearTimeout=="function"?clearTimeout:null,_h=typeof setImmediate<"u"?setImmediate:null;function gi(e){for(var t=_a(So);t!==null;){if(t.callback===null)yi(So);else if(t.startTime<=e)yi(So),t.sortIndex=t.expirationTime,Zc(Ka,t);else break;t=_a(So)}}function ed(e){if(ks=!1,gi(e),!bs)if(_a(Ka)!==null)bs=!0,Zr||(Zr=!0,Kr());else{var t=_a(So);t!==null&&td(ed,t.startTime-e)}}var Zr=!1,xs=-1,zh=5,Hh=-1;function Fh(){return $c?!0:!(Ne.unstable_now()-Hh<zh)}function Yc(){if($c=!1,Zr){var e=Ne.unstable_now();Hh=e;var t=!0;try{e:{bs=!1,ks&&(ks=!1,Uh(xs),xs=-1),Jc=!0;var a=wt;try{t:{for(gi(e),ia=_a(Ka);ia!==null&&!(ia.expirationTime>e&&Fh());){var o=ia.callback;if(typeof o=="function"){ia.callback=null,wt=ia.priorityLevel;var r=o(ia.expirationTime<=e);if(e=Ne.unstable_now(),typeof r=="function"){ia.callback=r,gi(e),t=!0;break t}ia===_a(Ka)&&yi(Ka),gi(e)}else yi(Ka);ia=_a(Ka)}if(ia!==null)t=!0;else{var n=_a(So);n!==null&&td(ed,n.startTime-e),t=!1}}break e}finally{ia=null,wt=a,Jc=!1}t=void 0}}finally{t?Kr():Zr=!1}}}var Kr;typeof _h=="function"?Kr=function(){_h(Yc)}:typeof MessageChannel<"u"?(Kc=new MessageChannel,qh=Kc.port2,Kc.port1.onmessage=Yc,Kr=function(){qh.postMessage(null)}):Kr=function(){Nh(Yc,0)};var Kc,qh;function td(e,t){xs=Nh(function(){e(Ne.unstable_now())},t)}Ne.unstable_IdlePriority=5;Ne.unstable_ImmediatePriority=1;Ne.unstable_LowPriority=4;Ne.unstable_NormalPriority=3;Ne.unstable_Profiling=null;Ne.unstable_UserBlockingPriority=2;Ne.unstable_cancelCallback=function(e){e.callback=null};Ne.unstable_forceFrameRate=function(e){0>e||125<e?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):zh=0<e?Math.floor(1e3/e):5};Ne.unstable_getCurrentPriorityLevel=function(){return wt};Ne.unstable_next=function(e){switch(wt){case 1:case 2:case 3:var t=3;break;default:t=wt}var a=wt;wt=t;try{return e()}finally{wt=a}};Ne.unstable_requestPaint=function(){$c=!0};Ne.unstable_runWithPriority=function(e,t){switch(e){case 1:case 2:case 3:case 4:case 5:break;default:e=3}var a=wt;wt=e;try{return t()}finally{wt=a}};Ne.unstable_scheduleCallback=function(e,t,a){var o=Ne.unstable_now();switch(typeof a=="object"&&a!==null?(a=a.delay,a=typeof a=="number"&&0<a?o+a:o):a=o,e){case 1:var r=-1;break;case 2:r=250;break;case 5:r=1073741823;break;case 4:r=1e4;break;default:r=5e3}return r=a+r,e={id:b0++,callback:t,priorityLevel:e,startTime:a,expirationTime:r,sortIndex:-1},a>o?(e.sortIndex=a,Zc(So,e),_a(Ka)===null&&e===_a(So)&&(ks?(Uh(xs),xs=-1):ks=!0,td(ed,a-o))):(e.sortIndex=r,Zc(Ka,e),bs||Jc||(bs=!0,Zr||(Zr=!0,Kr()))),e};Ne.unstable_shouldYield=Fh;Ne.unstable_wrapCallback=function(e){var t=wt;return function(){var a=wt;wt=t;try{return e.apply(this,arguments)}finally{wt=a}}}});var jh=Ba((W1,Vh)=>{"use strict";Vh.exports=Gh()});var Qh=Ba(Dt=>{"use strict";var k0=W();function Xh(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Lo(){}var Ot={d:{f:Lo,r:function(){throw Error(Xh(522))},D:Lo,C:Lo,L:Lo,m:Lo,X:Lo,S:Lo,M:Lo},p:0,findDOMNode:null},x0=Symbol.for("react.portal");function S0(e,t,a){var o=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:x0,key:o==null?null:""+o,children:e,containerInfo:t,implementation:a}}var Ss=k0.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function vi(e,t){if(e==="font")return"";if(typeof t=="string")return t==="use-credentials"?t:""}Dt.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Ot;Dt.createPortal=function(e,t){var a=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!t||t.nodeType!==1&&t.nodeType!==9&&t.nodeType!==11)throw Error(Xh(299));return S0(e,t,null,a)};Dt.flushSync=function(e){var t=Ss.T,a=Ot.p;try{if(Ss.T=null,Ot.p=2,e)return e()}finally{Ss.T=t,Ot.p=a,Ot.d.f()}};Dt.preconnect=function(e,t){typeof e=="string"&&(t?(t=t.crossOrigin,t=typeof t=="string"?t==="use-credentials"?t:"":void 0):t=null,Ot.d.C(e,t))};Dt.prefetchDNS=function(e){typeof e=="string"&&Ot.d.D(e)};Dt.preinit=function(e,t){if(typeof e=="string"&&t&&typeof t.as=="string"){var a=t.as,o=vi(a,t.crossOrigin),r=typeof t.integrity=="string"?t.integrity:void 0,n=typeof t.fetchPriority=="string"?t.fetchPriority:void 0;a==="style"?Ot.d.S(e,typeof t.precedence=="string"?t.precedence:void 0,{crossOrigin:o,integrity:r,fetchPriority:n}):a==="script"&&Ot.d.X(e,{crossOrigin:o,integrity:r,fetchPriority:n,nonce:typeof t.nonce=="string"?t.nonce:void 0})}};Dt.preinitModule=function(e,t){if(typeof e=="string")if(typeof t=="object"&&t!==null){if(t.as==null||t.as==="script"){var a=vi(t.as,t.crossOrigin);Ot.d.M(e,{crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0})}}else t==null&&Ot.d.M(e)};Dt.preload=function(e,t){if(typeof e=="string"&&typeof t=="object"&&t!==null&&typeof t.as=="string"){var a=t.as,o=vi(a,t.crossOrigin);Ot.d.L(e,a,{crossOrigin:o,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0,type:typeof t.type=="string"?t.type:void 0,fetchPriority:typeof t.fetchPriority=="string"?t.fetchPriority:void 0,referrerPolicy:typeof t.referrerPolicy=="string"?t.referrerPolicy:void 0,imageSrcSet:typeof t.imageSrcSet=="string"?t.imageSrcSet:void 0,imageSizes:typeof t.imageSizes=="string"?t.imageSizes:void 0,media:typeof t.media=="string"?t.media:void 0})}};Dt.preloadModule=function(e,t){if(typeof e=="string")if(t){var a=vi(t.as,t.crossOrigin);Ot.d.m(e,{as:typeof t.as=="string"&&t.as!=="script"?t.as:void 0,crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0})}else Ot.d.m(e)};Dt.requestFormReset=function(e){Ot.d.r(e)};Dt.unstable_batchedUpdates=function(e,t){return e(t)};Dt.useFormState=function(e,t,a){return Ss.H.useFormState(e,t,a)};Dt.useFormStatus=function(){return Ss.H.useHostTransitionStatus()};Dt.version="19.2.4"});var Ls=Ba((K1,Yh)=>{"use strict";function Wh(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(Wh)}catch(e){console.error(e)}}Wh(),Yh.exports=Qh()});var lk=Ba(Gu=>{"use strict";var rt=jh(),xy=W(),L0=Ls();function I(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Sy(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function ul(e){var t=e,a=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(a=t.return),e=t.return;while(e)}return t.tag===3?a:null}function Ly(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Cy(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Kh(e){if(ul(e)!==e)throw Error(I(188))}function C0(e){var t=e.alternate;if(!t){if(t=ul(e),t===null)throw Error(I(188));return t!==e?null:e}for(var a=e,o=t;;){var r=a.return;if(r===null)break;var n=r.alternate;if(n===null){if(o=r.return,o!==null){a=o;continue}break}if(r.child===n.child){for(n=r.child;n;){if(n===a)return Kh(r),e;if(n===o)return Kh(r),t;n=n.sibling}throw Error(I(188))}if(a.return!==o.return)a=r,o=n;else{for(var s=!1,l=r.child;l;){if(l===a){s=!0,a=r,o=n;break}if(l===o){s=!0,o=r,a=n;break}l=l.sibling}if(!s){for(l=n.child;l;){if(l===a){s=!0,a=n,o=r;break}if(l===o){s=!0,o=n,a=r;break}l=l.sibling}if(!s)throw Error(I(189))}}if(a.alternate!==o)throw Error(I(190))}if(a.tag!==3)throw Error(I(188));return a.stateNode.current===a?e:t}function Iy(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=Iy(e),t!==null)return t;e=e.sibling}return null}var _e=Object.assign,I0=Symbol.for("react.element"),bi=Symbol.for("react.transitional.element"),Os=Symbol.for("react.portal"),on=Symbol.for("react.fragment"),wy=Symbol.for("react.strict_mode"),Bd=Symbol.for("react.profiler"),Ay=Symbol.for("react.consumer"),ro=Symbol.for("react.context"),Of=Symbol.for("react.forward_ref"),_d=Symbol.for("react.suspense"),qd=Symbol.for("react.suspense_list"),Df=Symbol.for("react.memo"),Co=Symbol.for("react.lazy");Symbol.for("react.scope");var Nd=Symbol.for("react.activity");Symbol.for("react.legacy_hidden");Symbol.for("react.tracing_marker");var w0=Symbol.for("react.memo_cache_sentinel");Symbol.for("react.view_transition");var Zh=Symbol.iterator;function Cs(e){return e===null||typeof e!="object"?null:(e=Zh&&e[Zh]||e["@@iterator"],typeof e=="function"?e:null)}var A0=Symbol.for("react.client.reference");function Ud(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===A0?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case on:return"Fragment";case Bd:return"Profiler";case wy:return"StrictMode";case _d:return"Suspense";case qd:return"SuspenseList";case Nd:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case Os:return"Portal";case ro:return e.displayName||"Context";case Ay:return(e._context.displayName||"Context")+".Consumer";case Of:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case Df:return t=e.displayName||null,t!==null?t:Ud(e.type)||"Memo";case Co:t=e._payload,e=e._init;try{return Ud(e(t))}catch{}}return null}var Ds=Array.isArray,V=xy.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,fe=L0.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,pr={pending:!1,data:null,method:null,action:null},zd=[],rn=-1;function Ha(e){return{current:e}}function ht(e){0>rn||(e.current=zd[rn],zd[rn]=null,rn--)}function Re(e,t){rn++,zd[rn]=e.current,e.current=t}var za=Ha(null),Ys=Ha(null),Bo=Ha(null),Ji=Ha(null);function $i(e,t){switch(Re(Bo,t),Re(Ys,e),Re(za,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?ry(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=ry(t),e=Qb(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}ht(za),Re(za,e)}function Ln(){ht(za),ht(Ys),ht(Bo)}function Hd(e){e.memoizedState!==null&&Re(Ji,e);var t=za.current,a=Qb(t,e.type);t!==a&&(Re(Ys,e),Re(za,a))}function eu(e){Ys.current===e&&(ht(za),ht(Ys)),Ji.current===e&&(ht(Ji),sl._currentValue=pr)}var ad,Jh;function cr(e){if(ad===void 0)try{throw Error()}catch(a){var t=a.stack.trim().match(/\n( *(at )?)/);ad=t&&t[1]||"",Jh=-1<a.stack.indexOf(`
    at`)?" (<anonymous>)":-1<a.stack.indexOf("@")?"@unknown:0:0":""}return`
`+ad+e+Jh}var od=!1;function rd(e,t){if(!e||od)return"";od=!0;var a=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var o={DetermineComponentFrameRoot:function(){try{if(t){var f=function(){throw Error()};if(Object.defineProperty(f.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(f,[])}catch(p){var m=p}Reflect.construct(e,[],f)}else{try{f.call()}catch(p){m=p}e.call(f.prototype)}}else{try{throw Error()}catch(p){m=p}(f=e())&&typeof f.catch=="function"&&f.catch(function(){})}}catch(p){if(p&&m&&typeof p.stack=="string")return[p.stack,m.stack]}return[null,null]}};o.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var r=Object.getOwnPropertyDescriptor(o.DetermineComponentFrameRoot,"name");r&&r.configurable&&Object.defineProperty(o.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var n=o.DetermineComponentFrameRoot(),s=n[0],l=n[1];if(s&&l){var i=s.split(`
`),u=l.split(`
`);for(r=o=0;o<i.length&&!i[o].includes("DetermineComponentFrameRoot");)o++;for(;r<u.length&&!u[r].includes("DetermineComponentFrameRoot");)r++;if(o===i.length||r===u.length)for(o=i.length-1,r=u.length-1;1<=o&&0<=r&&i[o]!==u[r];)r--;for(;1<=o&&0<=r;o--,r--)if(i[o]!==u[r]){if(o!==1||r!==1)do if(o--,r--,0>r||i[o]!==u[r]){var c=`
`+i[o].replace(" at new "," at ");return e.displayName&&c.includes("<anonymous>")&&(c=c.replace("<anonymous>",e.displayName)),c}while(1<=o&&0<=r);break}}}finally{od=!1,Error.prepareStackTrace=a}return(a=e?e.displayName||e.name:"")?cr(a):""}function T0(e,t){switch(e.tag){case 26:case 27:case 5:return cr(e.type);case 16:return cr("Lazy");case 13:return e.child!==t&&t!==null?cr("Suspense Fallback"):cr("Suspense");case 19:return cr("SuspenseList");case 0:case 15:return rd(e.type,!1);case 11:return rd(e.type.render,!1);case 1:return rd(e.type,!0);case 31:return cr("Activity");default:return""}}function $h(e){try{var t="",a=null;do t+=T0(e,a),a=e,e=e.return;while(e);return t}catch(o){return`
Error generating stack: `+o.message+`
`+o.stack}}var Fd=Object.prototype.hasOwnProperty,Pf=rt.unstable_scheduleCallback,nd=rt.unstable_cancelCallback,R0=rt.unstable_shouldYield,E0=rt.unstable_requestPaint,ea=rt.unstable_now,O0=rt.unstable_getCurrentPriorityLevel,Ty=rt.unstable_ImmediatePriority,Ry=rt.unstable_UserBlockingPriority,tu=rt.unstable_NormalPriority,D0=rt.unstable_LowPriority,Ey=rt.unstable_IdlePriority,P0=rt.log,M0=rt.unstable_setDisableYieldValue,cl=null,ta=null;function Eo(e){if(typeof P0=="function"&&M0(e),ta&&typeof ta.setStrictMode=="function")try{ta.setStrictMode(cl,e)}catch{}}var aa=Math.clz32?Math.clz32:q0,B0=Math.log,_0=Math.LN2;function q0(e){return e>>>=0,e===0?32:31-(B0(e)/_0|0)|0}var ki=256,xi=262144,Si=4194304;function dr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Au(e,t,a){var o=e.pendingLanes;if(o===0)return 0;var r=0,n=e.suspendedLanes,s=e.pingedLanes;e=e.warmLanes;var l=o&134217727;return l!==0?(o=l&~n,o!==0?r=dr(o):(s&=l,s!==0?r=dr(s):a||(a=l&~e,a!==0&&(r=dr(a))))):(l=o&~n,l!==0?r=dr(l):s!==0?r=dr(s):a||(a=o&~e,a!==0&&(r=dr(a)))),r===0?0:t!==0&&t!==r&&(t&n)===0&&(n=r&-r,a=t&-t,n>=a||n===32&&(a&4194048)!==0)?t:r}function dl(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function N0(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function Oy(){var e=Si;return Si<<=1,(Si&62914560)===0&&(Si=4194304),e}function sd(e){for(var t=[],a=0;31>a;a++)t.push(e);return t}function fl(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function U0(e,t,a,o,r,n){var s=e.pendingLanes;e.pendingLanes=a,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=a,e.entangledLanes&=a,e.errorRecoveryDisabledLanes&=a,e.shellSuspendCounter=0;var l=e.entanglements,i=e.expirationTimes,u=e.hiddenUpdates;for(a=s&~a;0<a;){var c=31-aa(a),f=1<<c;l[c]=0,i[c]=-1;var m=u[c];if(m!==null)for(u[c]=null,c=0;c<m.length;c++){var p=m[c];p!==null&&(p.lane&=-536870913)}a&=~f}o!==0&&Dy(e,o,0),n!==0&&r===0&&e.tag!==0&&(e.suspendedLanes|=n&~(s&~t))}function Dy(e,t,a){e.pendingLanes|=t,e.suspendedLanes&=~t;var o=31-aa(t);e.entangledLanes|=t,e.entanglements[o]=e.entanglements[o]|1073741824|a&261930}function Py(e,t){var a=e.entangledLanes|=t;for(e=e.entanglements;a;){var o=31-aa(a),r=1<<o;r&t|e[o]&t&&(e[o]|=t),a&=~r}}function My(e,t){var a=t&-t;return a=(a&42)!==0?1:Mf(a),(a&(e.suspendedLanes|t))!==0?0:a}function Mf(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function Bf(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function By(){var e=fe.p;return e!==0?e:(e=window.event,e===void 0?32:rk(e.type))}function eg(e,t){var a=fe.p;try{return fe.p=e,t()}finally{fe.p=a}}var Wo=Math.random().toString(36).slice(2),bt="__reactFiber$"+Wo,Gt="__reactProps$"+Wo,Mn="__reactContainer$"+Wo,Gd="__reactEvents$"+Wo,z0="__reactListeners$"+Wo,H0="__reactHandles$"+Wo,tg="__reactResources$"+Wo,ml="__reactMarker$"+Wo;function _f(e){delete e[bt],delete e[Gt],delete e[Gd],delete e[z0],delete e[H0]}function nn(e){var t=e[bt];if(t)return t;for(var a=e.parentNode;a;){if(t=a[Mn]||a[bt]){if(a=t.alternate,t.child!==null||a!==null&&a.child!==null)for(e=uy(e);e!==null;){if(a=e[bt])return a;e=uy(e)}return t}e=a,a=e.parentNode}return null}function Bn(e){if(e=e[bt]||e[Mn]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function Ps(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(I(33))}function gn(e){var t=e[tg];return t||(t=e[tg]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function pt(e){e[ml]=!0}var _y=new Set,qy={};function Cr(e,t){Cn(e,t),Cn(e+"Capture",t)}function Cn(e,t){for(qy[e]=t,e=0;e<t.length;e++)_y.add(t[e])}var F0=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),ag={},og={};function G0(e){return Fd.call(og,e)?!0:Fd.call(ag,e)?!1:F0.test(e)?og[e]=!0:(ag[e]=!0,!1)}function qi(e,t,a){if(G0(t))if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var o=t.toLowerCase().slice(0,5);if(o!=="data-"&&o!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+a)}}function Li(e,t,a){if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+a)}}function Za(e,t,a,o){if(o===null)e.removeAttribute(a);else{switch(typeof o){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(a);return}e.setAttributeNS(t,a,""+o)}}function ca(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function Ny(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function V0(e,t,a){var o=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof o<"u"&&typeof o.get=="function"&&typeof o.set=="function"){var r=o.get,n=o.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return r.call(this)},set:function(s){a=""+s,n.call(this,s)}}),Object.defineProperty(e,t,{enumerable:o.enumerable}),{getValue:function(){return a},setValue:function(s){a=""+s},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function Vd(e){if(!e._valueTracker){var t=Ny(e)?"checked":"value";e._valueTracker=V0(e,t,""+e[t])}}function Uy(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var a=t.getValue(),o="";return e&&(o=Ny(e)?e.checked?"true":"false":e.value),e=o,e!==a?(t.setValue(e),!0):!1}function au(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var j0=/[\n"\\]/g;function ma(e){return e.replace(j0,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function jd(e,t,a,o,r,n,s,l){e.name="",s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"?e.type=s:e.removeAttribute("type"),t!=null?s==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+ca(t)):e.value!==""+ca(t)&&(e.value=""+ca(t)):s!=="submit"&&s!=="reset"||e.removeAttribute("value"),t!=null?Xd(e,s,ca(t)):a!=null?Xd(e,s,ca(a)):o!=null&&e.removeAttribute("value"),r==null&&n!=null&&(e.defaultChecked=!!n),r!=null&&(e.checked=r&&typeof r!="function"&&typeof r!="symbol"),l!=null&&typeof l!="function"&&typeof l!="symbol"&&typeof l!="boolean"?e.name=""+ca(l):e.removeAttribute("name")}function zy(e,t,a,o,r,n,s,l){if(n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"&&(e.type=n),t!=null||a!=null){if(!(n!=="submit"&&n!=="reset"||t!=null)){Vd(e);return}a=a!=null?""+ca(a):"",t=t!=null?""+ca(t):a,l||t===e.value||(e.value=t),e.defaultValue=t}o=o??r,o=typeof o!="function"&&typeof o!="symbol"&&!!o,e.checked=l?e.checked:!!o,e.defaultChecked=!!o,s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"&&(e.name=s),Vd(e)}function Xd(e,t,a){t==="number"&&au(e.ownerDocument)===e||e.defaultValue===""+a||(e.defaultValue=""+a)}function yn(e,t,a,o){if(e=e.options,t){t={};for(var r=0;r<a.length;r++)t["$"+a[r]]=!0;for(a=0;a<e.length;a++)r=t.hasOwnProperty("$"+e[a].value),e[a].selected!==r&&(e[a].selected=r),r&&o&&(e[a].defaultSelected=!0)}else{for(a=""+ca(a),t=null,r=0;r<e.length;r++){if(e[r].value===a){e[r].selected=!0,o&&(e[r].defaultSelected=!0);return}t!==null||e[r].disabled||(t=e[r])}t!==null&&(t.selected=!0)}}function Hy(e,t,a){if(t!=null&&(t=""+ca(t),t!==e.value&&(e.value=t),a==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=a!=null?""+ca(a):""}function Fy(e,t,a,o){if(t==null){if(o!=null){if(a!=null)throw Error(I(92));if(Ds(o)){if(1<o.length)throw Error(I(93));o=o[0]}a=o}a==null&&(a=""),t=a}a=ca(t),e.defaultValue=a,o=e.textContent,o===a&&o!==""&&o!==null&&(e.value=o),Vd(e)}function In(e,t){if(t){var a=e.firstChild;if(a&&a===e.lastChild&&a.nodeType===3){a.nodeValue=t;return}}e.textContent=t}var X0=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function rg(e,t,a){var o=t.indexOf("--")===0;a==null||typeof a=="boolean"||a===""?o?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":o?e.setProperty(t,a):typeof a!="number"||a===0||X0.has(t)?t==="float"?e.cssFloat=a:e[t]=(""+a).trim():e[t]=a+"px"}function Gy(e,t,a){if(t!=null&&typeof t!="object")throw Error(I(62));if(e=e.style,a!=null){for(var o in a)!a.hasOwnProperty(o)||t!=null&&t.hasOwnProperty(o)||(o.indexOf("--")===0?e.setProperty(o,""):o==="float"?e.cssFloat="":e[o]="");for(var r in t)o=t[r],t.hasOwnProperty(r)&&a[r]!==o&&rg(e,r,o)}else for(var n in t)t.hasOwnProperty(n)&&rg(e,n,t[n])}function qf(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var Q0=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),W0=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function Ni(e){return W0.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function no(){}var Qd=null;function Nf(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var sn=null,vn=null;function ng(e){var t=Bn(e);if(t&&(e=t.stateNode)){var a=e[Gt]||null;e:switch(e=t.stateNode,t.type){case"input":if(jd(e,a.value,a.defaultValue,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name),t=a.name,a.type==="radio"&&t!=null){for(a=e;a.parentNode;)a=a.parentNode;for(a=a.querySelectorAll('input[name="'+ma(""+t)+'"][type="radio"]'),t=0;t<a.length;t++){var o=a[t];if(o!==e&&o.form===e.form){var r=o[Gt]||null;if(!r)throw Error(I(90));jd(o,r.value,r.defaultValue,r.defaultValue,r.checked,r.defaultChecked,r.type,r.name)}}for(t=0;t<a.length;t++)o=a[t],o.form===e.form&&Uy(o)}break e;case"textarea":Hy(e,a.value,a.defaultValue);break e;case"select":t=a.value,t!=null&&yn(e,!!a.multiple,t,!1)}}}var ld=!1;function Vy(e,t,a){if(ld)return e(t,a);ld=!0;try{var o=e(t);return o}finally{if(ld=!1,(sn!==null||vn!==null)&&(Uu(),sn&&(t=sn,e=vn,vn=sn=null,ng(t),e)))for(t=0;t<e.length;t++)ng(e[t])}}function Ks(e,t){var a=e.stateNode;if(a===null)return null;var o=a[Gt]||null;if(o===null)return null;a=o[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(o=!o.disabled)||(e=e.type,o=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!o;break e;default:e=!1}if(e)return null;if(a&&typeof a!="function")throw Error(I(231,t,typeof a));return a}var co=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),Wd=!1;if(co)try{Jr={},Object.defineProperty(Jr,"passive",{get:function(){Wd=!0}}),window.addEventListener("test",Jr,Jr),window.removeEventListener("test",Jr,Jr)}catch{Wd=!1}var Jr,Oo=null,Uf=null,Ui=null;function jy(){if(Ui)return Ui;var e,t=Uf,a=t.length,o,r="value"in Oo?Oo.value:Oo.textContent,n=r.length;for(e=0;e<a&&t[e]===r[e];e++);var s=a-e;for(o=1;o<=s&&t[a-o]===r[n-o];o++);return Ui=r.slice(e,1<o?1-o:void 0)}function zi(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function Ci(){return!0}function sg(){return!1}function Vt(e){function t(a,o,r,n,s){this._reactName=a,this._targetInst=r,this.type=o,this.nativeEvent=n,this.target=s,this.currentTarget=null;for(var l in e)e.hasOwnProperty(l)&&(a=e[l],this[l]=a?a(n):n[l]);return this.isDefaultPrevented=(n.defaultPrevented!=null?n.defaultPrevented:n.returnValue===!1)?Ci:sg,this.isPropagationStopped=sg,this}return _e(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var a=this.nativeEvent;a&&(a.preventDefault?a.preventDefault():typeof a.returnValue!="unknown"&&(a.returnValue=!1),this.isDefaultPrevented=Ci)},stopPropagation:function(){var a=this.nativeEvent;a&&(a.stopPropagation?a.stopPropagation():typeof a.cancelBubble!="unknown"&&(a.cancelBubble=!0),this.isPropagationStopped=Ci)},persist:function(){},isPersistent:Ci}),t}var Ir={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Tu=Vt(Ir),pl=_e({},Ir,{view:0,detail:0}),Y0=Vt(pl),id,ud,Is,Ru=_e({},pl,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:zf,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Is&&(Is&&e.type==="mousemove"?(id=e.screenX-Is.screenX,ud=e.screenY-Is.screenY):ud=id=0,Is=e),id)},movementY:function(e){return"movementY"in e?e.movementY:ud}}),lg=Vt(Ru),K0=_e({},Ru,{dataTransfer:0}),Z0=Vt(K0),J0=_e({},pl,{relatedTarget:0}),cd=Vt(J0),$0=_e({},Ir,{animationName:0,elapsedTime:0,pseudoElement:0}),eC=Vt($0),tC=_e({},Ir,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),aC=Vt(tC),oC=_e({},Ir,{data:0}),ig=Vt(oC),rC={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},nC={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},sC={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function lC(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=sC[e])?!!t[e]:!1}function zf(){return lC}var iC=_e({},pl,{key:function(e){if(e.key){var t=rC[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=zi(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?nC[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:zf,charCode:function(e){return e.type==="keypress"?zi(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?zi(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),uC=Vt(iC),cC=_e({},Ru,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),ug=Vt(cC),dC=_e({},pl,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:zf}),fC=Vt(dC),mC=_e({},Ir,{propertyName:0,elapsedTime:0,pseudoElement:0}),pC=Vt(mC),hC=_e({},Ru,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),gC=Vt(hC),yC=_e({},Ir,{newState:0,oldState:0}),vC=Vt(yC),bC=[9,13,27,32],Hf=co&&"CompositionEvent"in window,_s=null;co&&"documentMode"in document&&(_s=document.documentMode);var kC=co&&"TextEvent"in window&&!_s,Xy=co&&(!Hf||_s&&8<_s&&11>=_s),cg=" ",dg=!1;function Qy(e,t){switch(e){case"keyup":return bC.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Wy(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var ln=!1;function xC(e,t){switch(e){case"compositionend":return Wy(t);case"keypress":return t.which!==32?null:(dg=!0,cg);case"textInput":return e=t.data,e===cg&&dg?null:e;default:return null}}function SC(e,t){if(ln)return e==="compositionend"||!Hf&&Qy(e,t)?(e=jy(),Ui=Uf=Oo=null,ln=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return Xy&&t.locale!=="ko"?null:t.data;default:return null}}var LC={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function fg(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!LC[e.type]:t==="textarea"}function Yy(e,t,a,o){sn?vn?vn.push(o):vn=[o]:sn=o,t=ku(t,"onChange"),0<t.length&&(a=new Tu("onChange","change",null,a,o),e.push({event:a,listeners:t}))}var qs=null,Zs=null;function CC(e){Vb(e,0)}function Eu(e){var t=Ps(e);if(Uy(t))return e}function mg(e,t){if(e==="change")return t}var Ky=!1;co&&(co?(wi="oninput"in document,wi||(dd=document.createElement("div"),dd.setAttribute("oninput","return;"),wi=typeof dd.oninput=="function"),Ii=wi):Ii=!1,Ky=Ii&&(!document.documentMode||9<document.documentMode));var Ii,wi,dd;function pg(){qs&&(qs.detachEvent("onpropertychange",Zy),Zs=qs=null)}function Zy(e){if(e.propertyName==="value"&&Eu(Zs)){var t=[];Yy(t,Zs,e,Nf(e)),Vy(CC,t)}}function IC(e,t,a){e==="focusin"?(pg(),qs=t,Zs=a,qs.attachEvent("onpropertychange",Zy)):e==="focusout"&&pg()}function wC(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Eu(Zs)}function AC(e,t){if(e==="click")return Eu(t)}function TC(e,t){if(e==="input"||e==="change")return Eu(t)}function RC(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var ra=typeof Object.is=="function"?Object.is:RC;function Js(e,t){if(ra(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var a=Object.keys(e),o=Object.keys(t);if(a.length!==o.length)return!1;for(o=0;o<a.length;o++){var r=a[o];if(!Fd.call(t,r)||!ra(e[r],t[r]))return!1}return!0}function hg(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function gg(e,t){var a=hg(e);e=0;for(var o;a;){if(a.nodeType===3){if(o=e+a.textContent.length,e<=t&&o>=t)return{node:a,offset:t-e};e=o}e:{for(;a;){if(a.nextSibling){a=a.nextSibling;break e}a=a.parentNode}a=void 0}a=hg(a)}}function Jy(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?Jy(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function $y(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=au(e.document);t instanceof e.HTMLIFrameElement;){try{var a=typeof t.contentWindow.location.href=="string"}catch{a=!1}if(a)e=t.contentWindow;else break;t=au(e.document)}return t}function Ff(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var EC=co&&"documentMode"in document&&11>=document.documentMode,un=null,Yd=null,Ns=null,Kd=!1;function yg(e,t,a){var o=a.window===a?a.document:a.nodeType===9?a:a.ownerDocument;Kd||un==null||un!==au(o)||(o=un,"selectionStart"in o&&Ff(o)?o={start:o.selectionStart,end:o.selectionEnd}:(o=(o.ownerDocument&&o.ownerDocument.defaultView||window).getSelection(),o={anchorNode:o.anchorNode,anchorOffset:o.anchorOffset,focusNode:o.focusNode,focusOffset:o.focusOffset}),Ns&&Js(Ns,o)||(Ns=o,o=ku(Yd,"onSelect"),0<o.length&&(t=new Tu("onSelect","select",null,t,a),e.push({event:t,listeners:o}),t.target=un)))}function ur(e,t){var a={};return a[e.toLowerCase()]=t.toLowerCase(),a["Webkit"+e]="webkit"+t,a["Moz"+e]="moz"+t,a}var cn={animationend:ur("Animation","AnimationEnd"),animationiteration:ur("Animation","AnimationIteration"),animationstart:ur("Animation","AnimationStart"),transitionrun:ur("Transition","TransitionRun"),transitionstart:ur("Transition","TransitionStart"),transitioncancel:ur("Transition","TransitionCancel"),transitionend:ur("Transition","TransitionEnd")},fd={},ev={};co&&(ev=document.createElement("div").style,"AnimationEvent"in window||(delete cn.animationend.animation,delete cn.animationiteration.animation,delete cn.animationstart.animation),"TransitionEvent"in window||delete cn.transitionend.transition);function wr(e){if(fd[e])return fd[e];if(!cn[e])return e;var t=cn[e],a;for(a in t)if(t.hasOwnProperty(a)&&a in ev)return fd[e]=t[a];return e}var tv=wr("animationend"),av=wr("animationiteration"),ov=wr("animationstart"),OC=wr("transitionrun"),DC=wr("transitionstart"),PC=wr("transitioncancel"),rv=wr("transitionend"),nv=new Map,Zd="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");Zd.push("scrollEnd");function wa(e,t){nv.set(e,t),Cr(t,[e])}var ou=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},ua=[],dn=0,Gf=0;function Ou(){for(var e=dn,t=Gf=dn=0;t<e;){var a=ua[t];ua[t++]=null;var o=ua[t];ua[t++]=null;var r=ua[t];ua[t++]=null;var n=ua[t];if(ua[t++]=null,o!==null&&r!==null){var s=o.pending;s===null?r.next=r:(r.next=s.next,s.next=r),o.pending=r}n!==0&&sv(a,r,n)}}function Du(e,t,a,o){ua[dn++]=e,ua[dn++]=t,ua[dn++]=a,ua[dn++]=o,Gf|=o,e.lanes|=o,e=e.alternate,e!==null&&(e.lanes|=o)}function Vf(e,t,a,o){return Du(e,t,a,o),ru(e)}function Ar(e,t){return Du(e,null,null,t),ru(e)}function sv(e,t,a){e.lanes|=a;var o=e.alternate;o!==null&&(o.lanes|=a);for(var r=!1,n=e.return;n!==null;)n.childLanes|=a,o=n.alternate,o!==null&&(o.childLanes|=a),n.tag===22&&(e=n.stateNode,e===null||e._visibility&1||(r=!0)),e=n,n=n.return;return e.tag===3?(n=e.stateNode,r&&t!==null&&(r=31-aa(a),e=n.hiddenUpdates,o=e[r],o===null?e[r]=[t]:o.push(t),t.lane=a|536870912),n):null}function ru(e){if(50<Qs)throw Qs=0,bf=null,Error(I(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var fn={};function MC(e,t,a,o){this.tag=e,this.key=a,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=o,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function Jt(e,t,a,o){return new MC(e,t,a,o)}function jf(e){return e=e.prototype,!(!e||!e.isReactComponent)}function lo(e,t){var a=e.alternate;return a===null?(a=Jt(e.tag,t,e.key,e.mode),a.elementType=e.elementType,a.type=e.type,a.stateNode=e.stateNode,a.alternate=e,e.alternate=a):(a.pendingProps=t,a.type=e.type,a.flags=0,a.subtreeFlags=0,a.deletions=null),a.flags=e.flags&65011712,a.childLanes=e.childLanes,a.lanes=e.lanes,a.child=e.child,a.memoizedProps=e.memoizedProps,a.memoizedState=e.memoizedState,a.updateQueue=e.updateQueue,t=e.dependencies,a.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},a.sibling=e.sibling,a.index=e.index,a.ref=e.ref,a.refCleanup=e.refCleanup,a}function lv(e,t){e.flags&=65011714;var a=e.alternate;return a===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=a.childLanes,e.lanes=a.lanes,e.child=a.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=a.memoizedProps,e.memoizedState=a.memoizedState,e.updateQueue=a.updateQueue,e.type=a.type,t=a.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function Hi(e,t,a,o,r,n){var s=0;if(o=e,typeof e=="function")jf(e)&&(s=1);else if(typeof e=="string")s=qI(e,a,za.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case Nd:return e=Jt(31,a,t,r),e.elementType=Nd,e.lanes=n,e;case on:return hr(a.children,r,n,t);case wy:s=8,r|=24;break;case Bd:return e=Jt(12,a,t,r|2),e.elementType=Bd,e.lanes=n,e;case _d:return e=Jt(13,a,t,r),e.elementType=_d,e.lanes=n,e;case qd:return e=Jt(19,a,t,r),e.elementType=qd,e.lanes=n,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case ro:s=10;break e;case Ay:s=9;break e;case Of:s=11;break e;case Df:s=14;break e;case Co:s=16,o=null;break e}s=29,a=Error(I(130,e===null?"null":typeof e,"")),o=null}return t=Jt(s,a,t,r),t.elementType=e,t.type=o,t.lanes=n,t}function hr(e,t,a,o){return e=Jt(7,e,o,t),e.lanes=a,e}function md(e,t,a){return e=Jt(6,e,null,t),e.lanes=a,e}function iv(e){var t=Jt(18,null,null,0);return t.stateNode=e,t}function pd(e,t,a){return t=Jt(4,e.children!==null?e.children:[],e.key,t),t.lanes=a,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var vg=new WeakMap;function pa(e,t){if(typeof e=="object"&&e!==null){var a=vg.get(e);return a!==void 0?a:(t={value:e,source:t,stack:$h(t)},vg.set(e,t),t)}return{value:e,source:t,stack:$h(t)}}var mn=[],pn=0,nu=null,$s=0,da=[],fa=0,Vo=null,qa=1,Na="";function ao(e,t){mn[pn++]=$s,mn[pn++]=nu,nu=e,$s=t}function uv(e,t,a){da[fa++]=qa,da[fa++]=Na,da[fa++]=Vo,Vo=e;var o=qa;e=Na;var r=32-aa(o)-1;o&=~(1<<r),a+=1;var n=32-aa(t)+r;if(30<n){var s=r-r%5;n=(o&(1<<s)-1).toString(32),o>>=s,r-=s,qa=1<<32-aa(t)+r|a<<r|o,Na=n+e}else qa=1<<n|a<<r|o,Na=e}function Xf(e){e.return!==null&&(ao(e,1),uv(e,1,0))}function Qf(e){for(;e===nu;)nu=mn[--pn],mn[pn]=null,$s=mn[--pn],mn[pn]=null;for(;e===Vo;)Vo=da[--fa],da[fa]=null,Na=da[--fa],da[fa]=null,qa=da[--fa],da[fa]=null}function cv(e,t){da[fa++]=qa,da[fa++]=Na,da[fa++]=Vo,qa=t.id,Na=t.overflow,Vo=e}var kt=null,Be=null,se=!1,_o=null,ha=!1,Jd=Error(I(519));function jo(e){var t=Error(I(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw el(pa(t,e)),Jd}function bg(e){var t=e.stateNode,a=e.type,o=e.memoizedProps;switch(t[bt]=e,t[Gt]=o,a){case"dialog":oe("cancel",t),oe("close",t);break;case"iframe":case"object":case"embed":oe("load",t);break;case"video":case"audio":for(a=0;a<rl.length;a++)oe(rl[a],t);break;case"source":oe("error",t);break;case"img":case"image":case"link":oe("error",t),oe("load",t);break;case"details":oe("toggle",t);break;case"input":oe("invalid",t),zy(t,o.value,o.defaultValue,o.checked,o.defaultChecked,o.type,o.name,!0);break;case"select":oe("invalid",t);break;case"textarea":oe("invalid",t),Fy(t,o.value,o.defaultValue,o.children)}a=o.children,typeof a!="string"&&typeof a!="number"&&typeof a!="bigint"||t.textContent===""+a||o.suppressHydrationWarning===!0||Xb(t.textContent,a)?(o.popover!=null&&(oe("beforetoggle",t),oe("toggle",t)),o.onScroll!=null&&oe("scroll",t),o.onScrollEnd!=null&&oe("scrollend",t),o.onClick!=null&&(t.onclick=no),t=!0):t=!1,t||jo(e,!0)}function kg(e){for(kt=e.return;kt;)switch(kt.tag){case 5:case 31:case 13:ha=!1;return;case 27:case 3:ha=!0;return;default:kt=kt.return}}function $r(e){if(e!==kt)return!1;if(!se)return kg(e),se=!0,!1;var t=e.tag,a;if((a=t!==3&&t!==27)&&((a=t===5)&&(a=e.type,a=!(a!=="form"&&a!=="button")||Cf(e.type,e.memoizedProps)),a=!a),a&&Be&&jo(e),kg(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(I(317));Be=iy(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(I(317));Be=iy(e)}else t===27?(t=Be,Yo(e.type)?(e=Tf,Tf=null,Be=e):Be=t):Be=kt?ya(e.stateNode.nextSibling):null;return!0}function br(){Be=kt=null,se=!1}function hd(){var e=_o;return e!==null&&(Ht===null?Ht=e:Ht.push.apply(Ht,e),_o=null),e}function el(e){_o===null?_o=[e]:_o.push(e)}var $d=Ha(null),Tr=null,so=null;function wo(e,t,a){Re($d,t._currentValue),t._currentValue=a}function io(e){e._currentValue=$d.current,ht($d)}function ef(e,t,a){for(;e!==null;){var o=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,o!==null&&(o.childLanes|=t)):o!==null&&(o.childLanes&t)!==t&&(o.childLanes|=t),e===a)break;e=e.return}}function tf(e,t,a,o){var r=e.child;for(r!==null&&(r.return=e);r!==null;){var n=r.dependencies;if(n!==null){var s=r.child;n=n.firstContext;e:for(;n!==null;){var l=n;n=r;for(var i=0;i<t.length;i++)if(l.context===t[i]){n.lanes|=a,l=n.alternate,l!==null&&(l.lanes|=a),ef(n.return,a,e),o||(s=null);break e}n=l.next}}else if(r.tag===18){if(s=r.return,s===null)throw Error(I(341));s.lanes|=a,n=s.alternate,n!==null&&(n.lanes|=a),ef(s,a,e),s=null}else s=r.child;if(s!==null)s.return=r;else for(s=r;s!==null;){if(s===e){s=null;break}if(r=s.sibling,r!==null){r.return=s.return,s=r;break}s=s.return}r=s}}function _n(e,t,a,o){e=null;for(var r=t,n=!1;r!==null;){if(!n){if((r.flags&524288)!==0)n=!0;else if((r.flags&262144)!==0)break}if(r.tag===10){var s=r.alternate;if(s===null)throw Error(I(387));if(s=s.memoizedProps,s!==null){var l=r.type;ra(r.pendingProps.value,s.value)||(e!==null?e.push(l):e=[l])}}else if(r===Ji.current){if(s=r.alternate,s===null)throw Error(I(387));s.memoizedState.memoizedState!==r.memoizedState.memoizedState&&(e!==null?e.push(sl):e=[sl])}r=r.return}e!==null&&tf(t,e,a,o),t.flags|=262144}function su(e){for(e=e.firstContext;e!==null;){if(!ra(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function kr(e){Tr=e,so=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function xt(e){return dv(Tr,e)}function Ai(e,t){return Tr===null&&kr(e),dv(e,t)}function dv(e,t){var a=t._currentValue;if(t={context:t,memoizedValue:a,next:null},so===null){if(e===null)throw Error(I(308));so=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else so=so.next=t;return a}var BC=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(a,o){e.push(o)}};this.abort=function(){t.aborted=!0,e.forEach(function(a){return a()})}},_C=rt.unstable_scheduleCallback,qC=rt.unstable_NormalPriority,Ke={$$typeof:ro,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function Wf(){return{controller:new BC,data:new Map,refCount:0}}function hl(e){e.refCount--,e.refCount===0&&_C(qC,function(){e.controller.abort()})}var Us=null,af=0,wn=0,bn=null;function NC(e,t){if(Us===null){var a=Us=[];af=0,wn=bm(),bn={status:"pending",value:void 0,then:function(o){a.push(o)}}}return af++,t.then(xg,xg),t}function xg(){if(--af===0&&Us!==null){bn!==null&&(bn.status="fulfilled");var e=Us;Us=null,wn=0,bn=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function UC(e,t){var a=[],o={status:"pending",value:null,reason:null,then:function(r){a.push(r)}};return e.then(function(){o.status="fulfilled",o.value=t;for(var r=0;r<a.length;r++)(0,a[r])(t)},function(r){for(o.status="rejected",o.reason=r,r=0;r<a.length;r++)(0,a[r])(void 0)}),o}var Sg=V.S;V.S=function(e,t){Ib=ea(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&NC(e,t),Sg!==null&&Sg(e,t)};var gr=Ha(null);function Yf(){var e=gr.current;return e!==null?e:Ae.pooledCache}function Fi(e,t){t===null?Re(gr,gr.current):Re(gr,t.pool)}function fv(){var e=Yf();return e===null?null:{parent:Ke._currentValue,pool:e}}var qn=Error(I(460)),Kf=Error(I(474)),Pu=Error(I(542)),lu={then:function(){}};function Lg(e){return e=e.status,e==="fulfilled"||e==="rejected"}function mv(e,t,a){switch(a=e[a],a===void 0?e.push(t):a!==t&&(t.then(no,no),t=a),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Ig(e),e;default:if(typeof t.status=="string")t.then(no,no);else{if(e=Ae,e!==null&&100<e.shellSuspendCounter)throw Error(I(482));e=t,e.status="pending",e.then(function(o){if(t.status==="pending"){var r=t;r.status="fulfilled",r.value=o}},function(o){if(t.status==="pending"){var r=t;r.status="rejected",r.reason=o}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Ig(e),e}throw yr=t,qn}}function fr(e){try{var t=e._init;return t(e._payload)}catch(a){throw a!==null&&typeof a=="object"&&typeof a.then=="function"?(yr=a,qn):a}}var yr=null;function Cg(){if(yr===null)throw Error(I(459));var e=yr;return yr=null,e}function Ig(e){if(e===qn||e===Pu)throw Error(I(483))}var kn=null,tl=0;function Ti(e){var t=tl;return tl+=1,kn===null&&(kn=[]),mv(kn,e,t)}function ws(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function Ri(e,t){throw t.$$typeof===I0?Error(I(525)):(e=Object.prototype.toString.call(t),Error(I(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function pv(e){function t(d,h){if(e){var g=d.deletions;g===null?(d.deletions=[h],d.flags|=16):g.push(h)}}function a(d,h){if(!e)return null;for(;h!==null;)t(d,h),h=h.sibling;return null}function o(d){for(var h=new Map;d!==null;)d.key!==null?h.set(d.key,d):h.set(d.index,d),d=d.sibling;return h}function r(d,h){return d=lo(d,h),d.index=0,d.sibling=null,d}function n(d,h,g){return d.index=g,e?(g=d.alternate,g!==null?(g=g.index,g<h?(d.flags|=67108866,h):g):(d.flags|=67108866,h)):(d.flags|=1048576,h)}function s(d){return e&&d.alternate===null&&(d.flags|=67108866),d}function l(d,h,g,k){return h===null||h.tag!==6?(h=md(g,d.mode,k),h.return=d,h):(h=r(h,g),h.return=d,h)}function i(d,h,g,k){var C=g.type;return C===on?c(d,h,g.props.children,k,g.key):h!==null&&(h.elementType===C||typeof C=="object"&&C!==null&&C.$$typeof===Co&&fr(C)===h.type)?(h=r(h,g.props),ws(h,g),h.return=d,h):(h=Hi(g.type,g.key,g.props,null,d.mode,k),ws(h,g),h.return=d,h)}function u(d,h,g,k){return h===null||h.tag!==4||h.stateNode.containerInfo!==g.containerInfo||h.stateNode.implementation!==g.implementation?(h=pd(g,d.mode,k),h.return=d,h):(h=r(h,g.children||[]),h.return=d,h)}function c(d,h,g,k,C){return h===null||h.tag!==7?(h=hr(g,d.mode,k,C),h.return=d,h):(h=r(h,g),h.return=d,h)}function f(d,h,g){if(typeof h=="string"&&h!==""||typeof h=="number"||typeof h=="bigint")return h=md(""+h,d.mode,g),h.return=d,h;if(typeof h=="object"&&h!==null){switch(h.$$typeof){case bi:return g=Hi(h.type,h.key,h.props,null,d.mode,g),ws(g,h),g.return=d,g;case Os:return h=pd(h,d.mode,g),h.return=d,h;case Co:return h=fr(h),f(d,h,g)}if(Ds(h)||Cs(h))return h=hr(h,d.mode,g,null),h.return=d,h;if(typeof h.then=="function")return f(d,Ti(h),g);if(h.$$typeof===ro)return f(d,Ai(d,h),g);Ri(d,h)}return null}function m(d,h,g,k){var C=h!==null?h.key:null;if(typeof g=="string"&&g!==""||typeof g=="number"||typeof g=="bigint")return C!==null?null:l(d,h,""+g,k);if(typeof g=="object"&&g!==null){switch(g.$$typeof){case bi:return g.key===C?i(d,h,g,k):null;case Os:return g.key===C?u(d,h,g,k):null;case Co:return g=fr(g),m(d,h,g,k)}if(Ds(g)||Cs(g))return C!==null?null:c(d,h,g,k,null);if(typeof g.then=="function")return m(d,h,Ti(g),k);if(g.$$typeof===ro)return m(d,h,Ai(d,g),k);Ri(d,g)}return null}function p(d,h,g,k,C){if(typeof k=="string"&&k!==""||typeof k=="number"||typeof k=="bigint")return d=d.get(g)||null,l(h,d,""+k,C);if(typeof k=="object"&&k!==null){switch(k.$$typeof){case bi:return d=d.get(k.key===null?g:k.key)||null,i(h,d,k,C);case Os:return d=d.get(k.key===null?g:k.key)||null,u(h,d,k,C);case Co:return k=fr(k),p(d,h,g,k,C)}if(Ds(k)||Cs(k))return d=d.get(g)||null,c(h,d,k,C,null);if(typeof k.then=="function")return p(d,h,g,Ti(k),C);if(k.$$typeof===ro)return p(d,h,g,Ai(h,k),C);Ri(h,k)}return null}function x(d,h,g,k){for(var C=null,w=null,S=h,L=h=0,P=null;S!==null&&L<g.length;L++){S.index>L?(P=S,S=null):P=S.sibling;var O=m(d,S,g[L],k);if(O===null){S===null&&(S=P);break}e&&S&&O.alternate===null&&t(d,S),h=n(O,h,L),w===null?C=O:w.sibling=O,w=O,S=P}if(L===g.length)return a(d,S),se&&ao(d,L),C;if(S===null){for(;L<g.length;L++)S=f(d,g[L],k),S!==null&&(h=n(S,h,L),w===null?C=S:w.sibling=S,w=S);return se&&ao(d,L),C}for(S=o(S);L<g.length;L++)P=p(S,d,L,g[L],k),P!==null&&(e&&P.alternate!==null&&S.delete(P.key===null?L:P.key),h=n(P,h,L),w===null?C=P:w.sibling=P,w=P);return e&&S.forEach(function(j){return t(d,j)}),se&&ao(d,L),C}function v(d,h,g,k){if(g==null)throw Error(I(151));for(var C=null,w=null,S=h,L=h=0,P=null,O=g.next();S!==null&&!O.done;L++,O=g.next()){S.index>L?(P=S,S=null):P=S.sibling;var j=m(d,S,O.value,k);if(j===null){S===null&&(S=P);break}e&&S&&j.alternate===null&&t(d,S),h=n(j,h,L),w===null?C=j:w.sibling=j,w=j,S=P}if(O.done)return a(d,S),se&&ao(d,L),C;if(S===null){for(;!O.done;L++,O=g.next())O=f(d,O.value,k),O!==null&&(h=n(O,h,L),w===null?C=O:w.sibling=O,w=O);return se&&ao(d,L),C}for(S=o(S);!O.done;L++,O=g.next())O=p(S,d,L,O.value,k),O!==null&&(e&&O.alternate!==null&&S.delete(O.key===null?L:O.key),h=n(O,h,L),w===null?C=O:w.sibling=O,w=O);return e&&S.forEach(function(Ce){return t(d,Ce)}),se&&ao(d,L),C}function y(d,h,g,k){if(typeof g=="object"&&g!==null&&g.type===on&&g.key===null&&(g=g.props.children),typeof g=="object"&&g!==null){switch(g.$$typeof){case bi:e:{for(var C=g.key;h!==null;){if(h.key===C){if(C=g.type,C===on){if(h.tag===7){a(d,h.sibling),k=r(h,g.props.children),k.return=d,d=k;break e}}else if(h.elementType===C||typeof C=="object"&&C!==null&&C.$$typeof===Co&&fr(C)===h.type){a(d,h.sibling),k=r(h,g.props),ws(k,g),k.return=d,d=k;break e}a(d,h);break}else t(d,h);h=h.sibling}g.type===on?(k=hr(g.props.children,d.mode,k,g.key),k.return=d,d=k):(k=Hi(g.type,g.key,g.props,null,d.mode,k),ws(k,g),k.return=d,d=k)}return s(d);case Os:e:{for(C=g.key;h!==null;){if(h.key===C)if(h.tag===4&&h.stateNode.containerInfo===g.containerInfo&&h.stateNode.implementation===g.implementation){a(d,h.sibling),k=r(h,g.children||[]),k.return=d,d=k;break e}else{a(d,h);break}else t(d,h);h=h.sibling}k=pd(g,d.mode,k),k.return=d,d=k}return s(d);case Co:return g=fr(g),y(d,h,g,k)}if(Ds(g))return x(d,h,g,k);if(Cs(g)){if(C=Cs(g),typeof C!="function")throw Error(I(150));return g=C.call(g),v(d,h,g,k)}if(typeof g.then=="function")return y(d,h,Ti(g),k);if(g.$$typeof===ro)return y(d,h,Ai(d,g),k);Ri(d,g)}return typeof g=="string"&&g!==""||typeof g=="number"||typeof g=="bigint"?(g=""+g,h!==null&&h.tag===6?(a(d,h.sibling),k=r(h,g),k.return=d,d=k):(a(d,h),k=md(g,d.mode,k),k.return=d,d=k),s(d)):a(d,h)}return function(d,h,g,k){try{tl=0;var C=y(d,h,g,k);return kn=null,C}catch(S){if(S===qn||S===Pu)throw S;var w=Jt(29,S,null,d.mode);return w.lanes=k,w.return=d,w}finally{}}}var xr=pv(!0),hv=pv(!1),Io=!1;function Zf(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function of(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function qo(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function No(e,t,a){var o=e.updateQueue;if(o===null)return null;if(o=o.shared,(de&2)!==0){var r=o.pending;return r===null?t.next=t:(t.next=r.next,r.next=t),o.pending=t,t=ru(e),sv(e,null,a),t}return Du(e,o,t,a),ru(e)}function zs(e,t,a){if(t=t.updateQueue,t!==null&&(t=t.shared,(a&4194048)!==0)){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,Py(e,a)}}function gd(e,t){var a=e.updateQueue,o=e.alternate;if(o!==null&&(o=o.updateQueue,a===o)){var r=null,n=null;if(a=a.firstBaseUpdate,a!==null){do{var s={lane:a.lane,tag:a.tag,payload:a.payload,callback:null,next:null};n===null?r=n=s:n=n.next=s,a=a.next}while(a!==null);n===null?r=n=t:n=n.next=t}else r=n=t;a={baseState:o.baseState,firstBaseUpdate:r,lastBaseUpdate:n,shared:o.shared,callbacks:o.callbacks},e.updateQueue=a;return}e=a.lastBaseUpdate,e===null?a.firstBaseUpdate=t:e.next=t,a.lastBaseUpdate=t}var rf=!1;function Hs(){if(rf){var e=bn;if(e!==null)throw e}}function Fs(e,t,a,o){rf=!1;var r=e.updateQueue;Io=!1;var n=r.firstBaseUpdate,s=r.lastBaseUpdate,l=r.shared.pending;if(l!==null){r.shared.pending=null;var i=l,u=i.next;i.next=null,s===null?n=u:s.next=u,s=i;var c=e.alternate;c!==null&&(c=c.updateQueue,l=c.lastBaseUpdate,l!==s&&(l===null?c.firstBaseUpdate=u:l.next=u,c.lastBaseUpdate=i))}if(n!==null){var f=r.baseState;s=0,c=u=i=null,l=n;do{var m=l.lane&-536870913,p=m!==l.lane;if(p?(ne&m)===m:(o&m)===m){m!==0&&m===wn&&(rf=!0),c!==null&&(c=c.next={lane:0,tag:l.tag,payload:l.payload,callback:null,next:null});e:{var x=e,v=l;m=t;var y=a;switch(v.tag){case 1:if(x=v.payload,typeof x=="function"){f=x.call(y,f,m);break e}f=x;break e;case 3:x.flags=x.flags&-65537|128;case 0:if(x=v.payload,m=typeof x=="function"?x.call(y,f,m):x,m==null)break e;f=_e({},f,m);break e;case 2:Io=!0}}m=l.callback,m!==null&&(e.flags|=64,p&&(e.flags|=8192),p=r.callbacks,p===null?r.callbacks=[m]:p.push(m))}else p={lane:m,tag:l.tag,payload:l.payload,callback:l.callback,next:null},c===null?(u=c=p,i=f):c=c.next=p,s|=m;if(l=l.next,l===null){if(l=r.shared.pending,l===null)break;p=l,l=p.next,p.next=null,r.lastBaseUpdate=p,r.shared.pending=null}}while(!0);c===null&&(i=f),r.baseState=i,r.firstBaseUpdate=u,r.lastBaseUpdate=c,n===null&&(r.shared.lanes=0),Qo|=s,e.lanes=s,e.memoizedState=f}}function gv(e,t){if(typeof e!="function")throw Error(I(191,e));e.call(t)}function yv(e,t){var a=e.callbacks;if(a!==null)for(e.callbacks=null,e=0;e<a.length;e++)gv(a[e],t)}var An=Ha(null),iu=Ha(0);function wg(e,t){e=ho,Re(iu,e),Re(An,t),ho=e|t.baseLanes}function nf(){Re(iu,ho),Re(An,An.current)}function Jf(){ho=iu.current,ht(An),ht(iu)}var na=Ha(null),ga=null;function Ao(e){var t=e.alternate;Re(je,je.current&1),Re(na,e),ga===null&&(t===null||An.current!==null||t.memoizedState!==null)&&(ga=e)}function sf(e){Re(je,je.current),Re(na,e),ga===null&&(ga=e)}function vv(e){e.tag===22?(Re(je,je.current),Re(na,e),ga===null&&(ga=e)):To(e)}function To(){Re(je,je.current),Re(na,na.current)}function Zt(e){ht(na),ga===e&&(ga=null),ht(je)}var je=Ha(0);function uu(e){for(var t=e;t!==null;){if(t.tag===13){var a=t.memoizedState;if(a!==null&&(a=a.dehydrated,a===null||wf(a)||Af(a)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var fo=0,K=null,ke=null,We=null,cu=!1,xn=!1,Sr=!1,du=0,al=0,Sn=null,zC=0;function Fe(){throw Error(I(321))}function $f(e,t){if(t===null)return!1;for(var a=0;a<t.length&&a<e.length;a++)if(!ra(e[a],t[a]))return!1;return!0}function em(e,t,a,o,r,n){return fo=n,K=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,V.H=e===null||e.memoizedState===null?Yv:dm,Sr=!1,n=a(o,r),Sr=!1,xn&&(n=kv(t,a,o,r)),bv(e),n}function bv(e){V.H=ol;var t=ke!==null&&ke.next!==null;if(fo=0,We=ke=K=null,cu=!1,al=0,Sn=null,t)throw Error(I(300));e===null||Ze||(e=e.dependencies,e!==null&&su(e)&&(Ze=!0))}function kv(e,t,a,o){K=e;var r=0;do{if(xn&&(Sn=null),al=0,xn=!1,25<=r)throw Error(I(301));if(r+=1,We=ke=null,e.updateQueue!=null){var n=e.updateQueue;n.lastEffect=null,n.events=null,n.stores=null,n.memoCache!=null&&(n.memoCache.index=0)}V.H=Kv,n=t(a,o)}while(xn);return n}function HC(){var e=V.H,t=e.useState()[0];return t=typeof t.then=="function"?gl(t):t,e=e.useState()[0],(ke!==null?ke.memoizedState:null)!==e&&(K.flags|=1024),t}function tm(){var e=du!==0;return du=0,e}function am(e,t,a){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~a}function om(e){if(cu){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}cu=!1}fo=0,We=ke=K=null,xn=!1,al=du=0,Sn=null}function Pt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return We===null?K.memoizedState=We=e:We=We.next=e,We}function Xe(){if(ke===null){var e=K.alternate;e=e!==null?e.memoizedState:null}else e=ke.next;var t=We===null?K.memoizedState:We.next;if(t!==null)We=t,ke=e;else{if(e===null)throw K.alternate===null?Error(I(467)):Error(I(310));ke=e,e={memoizedState:ke.memoizedState,baseState:ke.baseState,baseQueue:ke.baseQueue,queue:ke.queue,next:null},We===null?K.memoizedState=We=e:We=We.next=e}return We}function Mu(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function gl(e){var t=al;return al+=1,Sn===null&&(Sn=[]),e=mv(Sn,e,t),t=K,(We===null?t.memoizedState:We.next)===null&&(t=t.alternate,V.H=t===null||t.memoizedState===null?Yv:dm),e}function Bu(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return gl(e);if(e.$$typeof===ro)return xt(e)}throw Error(I(438,String(e)))}function rm(e){var t=null,a=K.updateQueue;if(a!==null&&(t=a.memoCache),t==null){var o=K.alternate;o!==null&&(o=o.updateQueue,o!==null&&(o=o.memoCache,o!=null&&(t={data:o.data.map(function(r){return r.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),a===null&&(a=Mu(),K.updateQueue=a),a.memoCache=t,a=t.data[t.index],a===void 0)for(a=t.data[t.index]=Array(e),o=0;o<e;o++)a[o]=w0;return t.index++,a}function mo(e,t){return typeof t=="function"?t(e):t}function Gi(e){var t=Xe();return nm(t,ke,e)}function nm(e,t,a){var o=e.queue;if(o===null)throw Error(I(311));o.lastRenderedReducer=a;var r=e.baseQueue,n=o.pending;if(n!==null){if(r!==null){var s=r.next;r.next=n.next,n.next=s}t.baseQueue=r=n,o.pending=null}if(n=e.baseState,r===null)e.memoizedState=n;else{t=r.next;var l=s=null,i=null,u=t,c=!1;do{var f=u.lane&-536870913;if(f!==u.lane?(ne&f)===f:(fo&f)===f){var m=u.revertLane;if(m===0)i!==null&&(i=i.next={lane:0,revertLane:0,gesture:null,action:u.action,hasEagerState:u.hasEagerState,eagerState:u.eagerState,next:null}),f===wn&&(c=!0);else if((fo&m)===m){u=u.next,m===wn&&(c=!0);continue}else f={lane:0,revertLane:u.revertLane,gesture:null,action:u.action,hasEagerState:u.hasEagerState,eagerState:u.eagerState,next:null},i===null?(l=i=f,s=n):i=i.next=f,K.lanes|=m,Qo|=m;f=u.action,Sr&&a(n,f),n=u.hasEagerState?u.eagerState:a(n,f)}else m={lane:f,revertLane:u.revertLane,gesture:u.gesture,action:u.action,hasEagerState:u.hasEagerState,eagerState:u.eagerState,next:null},i===null?(l=i=m,s=n):i=i.next=m,K.lanes|=f,Qo|=f;u=u.next}while(u!==null&&u!==t);if(i===null?s=n:i.next=l,!ra(n,e.memoizedState)&&(Ze=!0,c&&(a=bn,a!==null)))throw a;e.memoizedState=n,e.baseState=s,e.baseQueue=i,o.lastRenderedState=n}return r===null&&(o.lanes=0),[e.memoizedState,o.dispatch]}function yd(e){var t=Xe(),a=t.queue;if(a===null)throw Error(I(311));a.lastRenderedReducer=e;var o=a.dispatch,r=a.pending,n=t.memoizedState;if(r!==null){a.pending=null;var s=r=r.next;do n=e(n,s.action),s=s.next;while(s!==r);ra(n,t.memoizedState)||(Ze=!0),t.memoizedState=n,t.baseQueue===null&&(t.baseState=n),a.lastRenderedState=n}return[n,o]}function xv(e,t,a){var o=K,r=Xe(),n=se;if(n){if(a===void 0)throw Error(I(407));a=a()}else a=t();var s=!ra((ke||r).memoizedState,a);if(s&&(r.memoizedState=a,Ze=!0),r=r.queue,sm(Cv.bind(null,o,r,e),[e]),r.getSnapshot!==t||s||We!==null&&We.memoizedState.tag&1){if(o.flags|=2048,Tn(9,{destroy:void 0},Lv.bind(null,o,r,a,t),null),Ae===null)throw Error(I(349));n||(fo&127)!==0||Sv(o,t,a)}return a}function Sv(e,t,a){e.flags|=16384,e={getSnapshot:t,value:a},t=K.updateQueue,t===null?(t=Mu(),K.updateQueue=t,t.stores=[e]):(a=t.stores,a===null?t.stores=[e]:a.push(e))}function Lv(e,t,a,o){t.value=a,t.getSnapshot=o,Iv(t)&&wv(e)}function Cv(e,t,a){return a(function(){Iv(t)&&wv(e)})}function Iv(e){var t=e.getSnapshot;e=e.value;try{var a=t();return!ra(e,a)}catch{return!0}}function wv(e){var t=Ar(e,2);t!==null&&Ft(t,e,2)}function lf(e){var t=Pt();if(typeof e=="function"){var a=e;if(e=a(),Sr){Eo(!0);try{a()}finally{Eo(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:mo,lastRenderedState:e},t}function Av(e,t,a,o){return e.baseState=a,nm(e,ke,typeof o=="function"?o:mo)}function FC(e,t,a,o,r){if(qu(e))throw Error(I(485));if(e=t.action,e!==null){var n={payload:r,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(s){n.listeners.push(s)}};V.T!==null?a(!0):n.isTransition=!1,o(n),a=t.pending,a===null?(n.next=t.pending=n,Tv(t,n)):(n.next=a.next,t.pending=a.next=n)}}function Tv(e,t){var a=t.action,o=t.payload,r=e.state;if(t.isTransition){var n=V.T,s={};V.T=s;try{var l=a(r,o),i=V.S;i!==null&&i(s,l),Ag(e,t,l)}catch(u){uf(e,t,u)}finally{n!==null&&s.types!==null&&(n.types=s.types),V.T=n}}else try{n=a(r,o),Ag(e,t,n)}catch(u){uf(e,t,u)}}function Ag(e,t,a){a!==null&&typeof a=="object"&&typeof a.then=="function"?a.then(function(o){Tg(e,t,o)},function(o){return uf(e,t,o)}):Tg(e,t,a)}function Tg(e,t,a){t.status="fulfilled",t.value=a,Rv(t),e.state=a,t=e.pending,t!==null&&(a=t.next,a===t?e.pending=null:(a=a.next,t.next=a,Tv(e,a)))}function uf(e,t,a){var o=e.pending;if(e.pending=null,o!==null){o=o.next;do t.status="rejected",t.reason=a,Rv(t),t=t.next;while(t!==o)}e.action=null}function Rv(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Ev(e,t){return t}function Rg(e,t){if(se){var a=Ae.formState;if(a!==null){e:{var o=K;if(se){if(Be){t:{for(var r=Be,n=ha;r.nodeType!==8;){if(!n){r=null;break t}if(r=ya(r.nextSibling),r===null){r=null;break t}}n=r.data,r=n==="F!"||n==="F"?r:null}if(r){Be=ya(r.nextSibling),o=r.data==="F!";break e}}jo(o)}o=!1}o&&(t=a[0])}}return a=Pt(),a.memoizedState=a.baseState=t,o={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Ev,lastRenderedState:t},a.queue=o,a=Xv.bind(null,K,o),o.dispatch=a,o=lf(!1),n=cm.bind(null,K,!1,o.queue),o=Pt(),r={state:t,dispatch:null,action:e,pending:null},o.queue=r,a=FC.bind(null,K,r,n,a),r.dispatch=a,o.memoizedState=e,[t,a,!1]}function Eg(e){var t=Xe();return Ov(t,ke,e)}function Ov(e,t,a){if(t=nm(e,t,Ev)[0],e=Gi(mo)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var o=gl(t)}catch(s){throw s===qn?Pu:s}else o=t;t=Xe();var r=t.queue,n=r.dispatch;return a!==t.memoizedState&&(K.flags|=2048,Tn(9,{destroy:void 0},GC.bind(null,r,a),null)),[o,n,e]}function GC(e,t){e.action=t}function Og(e){var t=Xe(),a=ke;if(a!==null)return Ov(t,a,e);Xe(),t=t.memoizedState,a=Xe();var o=a.queue.dispatch;return a.memoizedState=e,[t,o,!1]}function Tn(e,t,a,o){return e={tag:e,create:a,deps:o,inst:t,next:null},t=K.updateQueue,t===null&&(t=Mu(),K.updateQueue=t),a=t.lastEffect,a===null?t.lastEffect=e.next=e:(o=a.next,a.next=e,e.next=o,t.lastEffect=e),e}function Dv(){return Xe().memoizedState}function Vi(e,t,a,o){var r=Pt();K.flags|=e,r.memoizedState=Tn(1|t,{destroy:void 0},a,o===void 0?null:o)}function _u(e,t,a,o){var r=Xe();o=o===void 0?null:o;var n=r.memoizedState.inst;ke!==null&&o!==null&&$f(o,ke.memoizedState.deps)?r.memoizedState=Tn(t,n,a,o):(K.flags|=e,r.memoizedState=Tn(1|t,n,a,o))}function Dg(e,t){Vi(8390656,8,e,t)}function sm(e,t){_u(2048,8,e,t)}function VC(e){K.flags|=4;var t=K.updateQueue;if(t===null)t=Mu(),K.updateQueue=t,t.events=[e];else{var a=t.events;a===null?t.events=[e]:a.push(e)}}function Pv(e){var t=Xe().memoizedState;return VC({ref:t,nextImpl:e}),function(){if((de&2)!==0)throw Error(I(440));return t.impl.apply(void 0,arguments)}}function Mv(e,t){return _u(4,2,e,t)}function Bv(e,t){return _u(4,4,e,t)}function _v(e,t){if(typeof t=="function"){e=e();var a=t(e);return function(){typeof a=="function"?a():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function qv(e,t,a){a=a!=null?a.concat([e]):null,_u(4,4,_v.bind(null,t,e),a)}function lm(){}function Nv(e,t){var a=Xe();t=t===void 0?null:t;var o=a.memoizedState;return t!==null&&$f(t,o[1])?o[0]:(a.memoizedState=[e,t],e)}function Uv(e,t){var a=Xe();t=t===void 0?null:t;var o=a.memoizedState;if(t!==null&&$f(t,o[1]))return o[0];if(o=e(),Sr){Eo(!0);try{e()}finally{Eo(!1)}}return a.memoizedState=[o,t],o}function im(e,t,a){return a===void 0||(fo&1073741824)!==0&&(ne&261930)===0?e.memoizedState=t:(e.memoizedState=a,e=Ab(),K.lanes|=e,Qo|=e,a)}function zv(e,t,a,o){return ra(a,t)?a:An.current!==null?(e=im(e,a,o),ra(e,t)||(Ze=!0),e):(fo&42)===0||(fo&1073741824)!==0&&(ne&261930)===0?(Ze=!0,e.memoizedState=a):(e=Ab(),K.lanes|=e,Qo|=e,t)}function Hv(e,t,a,o,r){var n=fe.p;fe.p=n!==0&&8>n?n:8;var s=V.T,l={};V.T=l,cm(e,!1,t,a);try{var i=r(),u=V.S;if(u!==null&&u(l,i),i!==null&&typeof i=="object"&&typeof i.then=="function"){var c=UC(i,o);Gs(e,t,c,oa(e))}else Gs(e,t,o,oa(e))}catch(f){Gs(e,t,{then:function(){},status:"rejected",reason:f},oa())}finally{fe.p=n,s!==null&&l.types!==null&&(s.types=l.types),V.T=s}}function jC(){}function cf(e,t,a,o){if(e.tag!==5)throw Error(I(476));var r=Fv(e).queue;Hv(e,r,t,pr,a===null?jC:function(){return Gv(e),a(o)})}function Fv(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:pr,baseState:pr,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:mo,lastRenderedState:pr},next:null};var a={};return t.next={memoizedState:a,baseState:a,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:mo,lastRenderedState:a},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function Gv(e){var t=Fv(e);t.next===null&&(t=e.alternate.memoizedState),Gs(e,t.next.queue,{},oa())}function um(){return xt(sl)}function Vv(){return Xe().memoizedState}function jv(){return Xe().memoizedState}function XC(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var a=oa();e=qo(a);var o=No(t,e,a);o!==null&&(Ft(o,t,a),zs(o,t,a)),t={cache:Wf()},e.payload=t;return}t=t.return}}function QC(e,t,a){var o=oa();a={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},qu(e)?Qv(t,a):(a=Vf(e,t,a,o),a!==null&&(Ft(a,e,o),Wv(a,t,o)))}function Xv(e,t,a){var o=oa();Gs(e,t,a,o)}function Gs(e,t,a,o){var r={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null};if(qu(e))Qv(t,r);else{var n=e.alternate;if(e.lanes===0&&(n===null||n.lanes===0)&&(n=t.lastRenderedReducer,n!==null))try{var s=t.lastRenderedState,l=n(s,a);if(r.hasEagerState=!0,r.eagerState=l,ra(l,s))return Du(e,t,r,0),Ae===null&&Ou(),!1}catch{}finally{}if(a=Vf(e,t,r,o),a!==null)return Ft(a,e,o),Wv(a,t,o),!0}return!1}function cm(e,t,a,o){if(o={lane:2,revertLane:bm(),gesture:null,action:o,hasEagerState:!1,eagerState:null,next:null},qu(e)){if(t)throw Error(I(479))}else t=Vf(e,a,o,2),t!==null&&Ft(t,e,2)}function qu(e){var t=e.alternate;return e===K||t!==null&&t===K}function Qv(e,t){xn=cu=!0;var a=e.pending;a===null?t.next=t:(t.next=a.next,a.next=t),e.pending=t}function Wv(e,t,a){if((a&4194048)!==0){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,Py(e,a)}}var ol={readContext:xt,use:Bu,useCallback:Fe,useContext:Fe,useEffect:Fe,useImperativeHandle:Fe,useLayoutEffect:Fe,useInsertionEffect:Fe,useMemo:Fe,useReducer:Fe,useRef:Fe,useState:Fe,useDebugValue:Fe,useDeferredValue:Fe,useTransition:Fe,useSyncExternalStore:Fe,useId:Fe,useHostTransitionStatus:Fe,useFormState:Fe,useActionState:Fe,useOptimistic:Fe,useMemoCache:Fe,useCacheRefresh:Fe};ol.useEffectEvent=Fe;var Yv={readContext:xt,use:Bu,useCallback:function(e,t){return Pt().memoizedState=[e,t===void 0?null:t],e},useContext:xt,useEffect:Dg,useImperativeHandle:function(e,t,a){a=a!=null?a.concat([e]):null,Vi(4194308,4,_v.bind(null,t,e),a)},useLayoutEffect:function(e,t){return Vi(4194308,4,e,t)},useInsertionEffect:function(e,t){Vi(4,2,e,t)},useMemo:function(e,t){var a=Pt();t=t===void 0?null:t;var o=e();if(Sr){Eo(!0);try{e()}finally{Eo(!1)}}return a.memoizedState=[o,t],o},useReducer:function(e,t,a){var o=Pt();if(a!==void 0){var r=a(t);if(Sr){Eo(!0);try{a(t)}finally{Eo(!1)}}}else r=t;return o.memoizedState=o.baseState=r,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:r},o.queue=e,e=e.dispatch=QC.bind(null,K,e),[o.memoizedState,e]},useRef:function(e){var t=Pt();return e={current:e},t.memoizedState=e},useState:function(e){e=lf(e);var t=e.queue,a=Xv.bind(null,K,t);return t.dispatch=a,[e.memoizedState,a]},useDebugValue:lm,useDeferredValue:function(e,t){var a=Pt();return im(a,e,t)},useTransition:function(){var e=lf(!1);return e=Hv.bind(null,K,e.queue,!0,!1),Pt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,a){var o=K,r=Pt();if(se){if(a===void 0)throw Error(I(407));a=a()}else{if(a=t(),Ae===null)throw Error(I(349));(ne&127)!==0||Sv(o,t,a)}r.memoizedState=a;var n={value:a,getSnapshot:t};return r.queue=n,Dg(Cv.bind(null,o,n,e),[e]),o.flags|=2048,Tn(9,{destroy:void 0},Lv.bind(null,o,n,a,t),null),a},useId:function(){var e=Pt(),t=Ae.identifierPrefix;if(se){var a=Na,o=qa;a=(o&~(1<<32-aa(o)-1)).toString(32)+a,t="_"+t+"R_"+a,a=du++,0<a&&(t+="H"+a.toString(32)),t+="_"}else a=zC++,t="_"+t+"r_"+a.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:um,useFormState:Rg,useActionState:Rg,useOptimistic:function(e){var t=Pt();t.memoizedState=t.baseState=e;var a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=a,t=cm.bind(null,K,!0,a),a.dispatch=t,[e,t]},useMemoCache:rm,useCacheRefresh:function(){return Pt().memoizedState=XC.bind(null,K)},useEffectEvent:function(e){var t=Pt(),a={impl:e};return t.memoizedState=a,function(){if((de&2)!==0)throw Error(I(440));return a.impl.apply(void 0,arguments)}}},dm={readContext:xt,use:Bu,useCallback:Nv,useContext:xt,useEffect:sm,useImperativeHandle:qv,useInsertionEffect:Mv,useLayoutEffect:Bv,useMemo:Uv,useReducer:Gi,useRef:Dv,useState:function(){return Gi(mo)},useDebugValue:lm,useDeferredValue:function(e,t){var a=Xe();return zv(a,ke.memoizedState,e,t)},useTransition:function(){var e=Gi(mo)[0],t=Xe().memoizedState;return[typeof e=="boolean"?e:gl(e),t]},useSyncExternalStore:xv,useId:Vv,useHostTransitionStatus:um,useFormState:Eg,useActionState:Eg,useOptimistic:function(e,t){var a=Xe();return Av(a,ke,e,t)},useMemoCache:rm,useCacheRefresh:jv};dm.useEffectEvent=Pv;var Kv={readContext:xt,use:Bu,useCallback:Nv,useContext:xt,useEffect:sm,useImperativeHandle:qv,useInsertionEffect:Mv,useLayoutEffect:Bv,useMemo:Uv,useReducer:yd,useRef:Dv,useState:function(){return yd(mo)},useDebugValue:lm,useDeferredValue:function(e,t){var a=Xe();return ke===null?im(a,e,t):zv(a,ke.memoizedState,e,t)},useTransition:function(){var e=yd(mo)[0],t=Xe().memoizedState;return[typeof e=="boolean"?e:gl(e),t]},useSyncExternalStore:xv,useId:Vv,useHostTransitionStatus:um,useFormState:Og,useActionState:Og,useOptimistic:function(e,t){var a=Xe();return ke!==null?Av(a,ke,e,t):(a.baseState=e,[e,a.queue.dispatch])},useMemoCache:rm,useCacheRefresh:jv};Kv.useEffectEvent=Pv;function vd(e,t,a,o){t=e.memoizedState,a=a(o,t),a=a==null?t:_e({},t,a),e.memoizedState=a,e.lanes===0&&(e.updateQueue.baseState=a)}var df={enqueueSetState:function(e,t,a){e=e._reactInternals;var o=oa(),r=qo(o);r.payload=t,a!=null&&(r.callback=a),t=No(e,r,o),t!==null&&(Ft(t,e,o),zs(t,e,o))},enqueueReplaceState:function(e,t,a){e=e._reactInternals;var o=oa(),r=qo(o);r.tag=1,r.payload=t,a!=null&&(r.callback=a),t=No(e,r,o),t!==null&&(Ft(t,e,o),zs(t,e,o))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var a=oa(),o=qo(a);o.tag=2,t!=null&&(o.callback=t),t=No(e,o,a),t!==null&&(Ft(t,e,a),zs(t,e,a))}};function Pg(e,t,a,o,r,n,s){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(o,n,s):t.prototype&&t.prototype.isPureReactComponent?!Js(a,o)||!Js(r,n):!0}function Mg(e,t,a,o){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(a,o),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(a,o),t.state!==e&&df.enqueueReplaceState(t,t.state,null)}function Lr(e,t){var a=t;if("ref"in t){a={};for(var o in t)o!=="ref"&&(a[o]=t[o])}if(e=e.defaultProps){a===t&&(a=_e({},a));for(var r in e)a[r]===void 0&&(a[r]=e[r])}return a}function Zv(e){ou(e)}function Jv(e){console.error(e)}function $v(e){ou(e)}function fu(e,t){try{var a=e.onUncaughtError;a(t.value,{componentStack:t.stack})}catch(o){setTimeout(function(){throw o})}}function Bg(e,t,a){try{var o=e.onCaughtError;o(a.value,{componentStack:a.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(r){setTimeout(function(){throw r})}}function ff(e,t,a){return a=qo(a),a.tag=3,a.payload={element:null},a.callback=function(){fu(e,t)},a}function eb(e){return e=qo(e),e.tag=3,e}function tb(e,t,a,o){var r=a.type.getDerivedStateFromError;if(typeof r=="function"){var n=o.value;e.payload=function(){return r(n)},e.callback=function(){Bg(t,a,o)}}var s=a.stateNode;s!==null&&typeof s.componentDidCatch=="function"&&(e.callback=function(){Bg(t,a,o),typeof r!="function"&&(Uo===null?Uo=new Set([this]):Uo.add(this));var l=o.stack;this.componentDidCatch(o.value,{componentStack:l!==null?l:""})})}function WC(e,t,a,o,r){if(a.flags|=32768,o!==null&&typeof o=="object"&&typeof o.then=="function"){if(t=a.alternate,t!==null&&_n(t,a,r,!0),a=na.current,a!==null){switch(a.tag){case 31:case 13:return ga===null?yu():a.alternate===null&&Ge===0&&(Ge=3),a.flags&=-257,a.flags|=65536,a.lanes=r,o===lu?a.flags|=16384:(t=a.updateQueue,t===null?a.updateQueue=new Set([o]):t.add(o),Rd(e,o,r)),!1;case 22:return a.flags|=65536,o===lu?a.flags|=16384:(t=a.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([o])},a.updateQueue=t):(a=t.retryQueue,a===null?t.retryQueue=new Set([o]):a.add(o)),Rd(e,o,r)),!1}throw Error(I(435,a.tag))}return Rd(e,o,r),yu(),!1}if(se)return t=na.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=r,o!==Jd&&(e=Error(I(422),{cause:o}),el(pa(e,a)))):(o!==Jd&&(t=Error(I(423),{cause:o}),el(pa(t,a))),e=e.current.alternate,e.flags|=65536,r&=-r,e.lanes|=r,o=pa(o,a),r=ff(e.stateNode,o,r),gd(e,r),Ge!==4&&(Ge=2)),!1;var n=Error(I(520),{cause:o});if(n=pa(n,a),Xs===null?Xs=[n]:Xs.push(n),Ge!==4&&(Ge=2),t===null)return!0;o=pa(o,a),a=t;do{switch(a.tag){case 3:return a.flags|=65536,e=r&-r,a.lanes|=e,e=ff(a.stateNode,o,e),gd(a,e),!1;case 1:if(t=a.type,n=a.stateNode,(a.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||n!==null&&typeof n.componentDidCatch=="function"&&(Uo===null||!Uo.has(n))))return a.flags|=65536,r&=-r,a.lanes|=r,r=eb(r),tb(r,e,a,o),gd(a,r),!1}a=a.return}while(a!==null);return!1}var fm=Error(I(461)),Ze=!1;function vt(e,t,a,o){t.child=e===null?hv(t,null,a,o):xr(t,e.child,a,o)}function _g(e,t,a,o,r){a=a.render;var n=t.ref;if("ref"in o){var s={};for(var l in o)l!=="ref"&&(s[l]=o[l])}else s=o;return kr(t),o=em(e,t,a,s,n,r),l=tm(),e!==null&&!Ze?(am(e,t,r),po(e,t,r)):(se&&l&&Xf(t),t.flags|=1,vt(e,t,o,r),t.child)}function qg(e,t,a,o,r){if(e===null){var n=a.type;return typeof n=="function"&&!jf(n)&&n.defaultProps===void 0&&a.compare===null?(t.tag=15,t.type=n,ab(e,t,n,o,r)):(e=Hi(a.type,null,o,t,t.mode,r),e.ref=t.ref,e.return=t,t.child=e)}if(n=e.child,!mm(e,r)){var s=n.memoizedProps;if(a=a.compare,a=a!==null?a:Js,a(s,o)&&e.ref===t.ref)return po(e,t,r)}return t.flags|=1,e=lo(n,o),e.ref=t.ref,e.return=t,t.child=e}function ab(e,t,a,o,r){if(e!==null){var n=e.memoizedProps;if(Js(n,o)&&e.ref===t.ref)if(Ze=!1,t.pendingProps=o=n,mm(e,r))(e.flags&131072)!==0&&(Ze=!0);else return t.lanes=e.lanes,po(e,t,r)}return mf(e,t,a,o,r)}function ob(e,t,a,o){var r=o.children,n=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),o.mode==="hidden"){if((t.flags&128)!==0){if(n=n!==null?n.baseLanes|a:a,e!==null){for(o=t.child=e.child,r=0;o!==null;)r=r|o.lanes|o.childLanes,o=o.sibling;o=r&~n}else o=0,t.child=null;return Ng(e,t,n,a,o)}if((a&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&Fi(t,n!==null?n.cachePool:null),n!==null?wg(t,n):nf(),vv(t);else return o=t.lanes=536870912,Ng(e,t,n!==null?n.baseLanes|a:a,a,o)}else n!==null?(Fi(t,n.cachePool),wg(t,n),To(t),t.memoizedState=null):(e!==null&&Fi(t,null),nf(),To(t));return vt(e,t,r,a),t.child}function Ms(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function Ng(e,t,a,o,r){var n=Yf();return n=n===null?null:{parent:Ke._currentValue,pool:n},t.memoizedState={baseLanes:a,cachePool:n},e!==null&&Fi(t,null),nf(),vv(t),e!==null&&_n(e,t,o,!0),t.childLanes=r,null}function ji(e,t){return t=mu({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function Ug(e,t,a){return xr(t,e.child,null,a),e=ji(t,t.pendingProps),e.flags|=2,Zt(t),t.memoizedState=null,e}function YC(e,t,a){var o=t.pendingProps,r=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(se){if(o.mode==="hidden")return e=ji(t,o),t.lanes=536870912,Ms(null,e);if(sf(t),(e=Be)?(e=Yb(e,ha),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Vo!==null?{id:qa,overflow:Na}:null,retryLane:536870912,hydrationErrors:null},a=iv(e),a.return=t,t.child=a,kt=t,Be=null)):e=null,e===null)throw jo(t);return t.lanes=536870912,null}return ji(t,o)}var n=e.memoizedState;if(n!==null){var s=n.dehydrated;if(sf(t),r)if(t.flags&256)t.flags&=-257,t=Ug(e,t,a);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(I(558));else if(Ze||_n(e,t,a,!1),r=(a&e.childLanes)!==0,Ze||r){if(o=Ae,o!==null&&(s=My(o,a),s!==0&&s!==n.retryLane))throw n.retryLane=s,Ar(e,s),Ft(o,e,s),fm;yu(),t=Ug(e,t,a)}else e=n.treeContext,Be=ya(s.nextSibling),kt=t,se=!0,_o=null,ha=!1,e!==null&&cv(t,e),t=ji(t,o),t.flags|=4096;return t}return e=lo(e.child,{mode:o.mode,children:o.children}),e.ref=t.ref,t.child=e,e.return=t,e}function Xi(e,t){var a=t.ref;if(a===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof a!="function"&&typeof a!="object")throw Error(I(284));(e===null||e.ref!==a)&&(t.flags|=4194816)}}function mf(e,t,a,o,r){return kr(t),a=em(e,t,a,o,void 0,r),o=tm(),e!==null&&!Ze?(am(e,t,r),po(e,t,r)):(se&&o&&Xf(t),t.flags|=1,vt(e,t,a,r),t.child)}function zg(e,t,a,o,r,n){return kr(t),t.updateQueue=null,a=kv(t,o,a,r),bv(e),o=tm(),e!==null&&!Ze?(am(e,t,n),po(e,t,n)):(se&&o&&Xf(t),t.flags|=1,vt(e,t,a,n),t.child)}function Hg(e,t,a,o,r){if(kr(t),t.stateNode===null){var n=fn,s=a.contextType;typeof s=="object"&&s!==null&&(n=xt(s)),n=new a(o,n),t.memoizedState=n.state!==null&&n.state!==void 0?n.state:null,n.updater=df,t.stateNode=n,n._reactInternals=t,n=t.stateNode,n.props=o,n.state=t.memoizedState,n.refs={},Zf(t),s=a.contextType,n.context=typeof s=="object"&&s!==null?xt(s):fn,n.state=t.memoizedState,s=a.getDerivedStateFromProps,typeof s=="function"&&(vd(t,a,s,o),n.state=t.memoizedState),typeof a.getDerivedStateFromProps=="function"||typeof n.getSnapshotBeforeUpdate=="function"||typeof n.UNSAFE_componentWillMount!="function"&&typeof n.componentWillMount!="function"||(s=n.state,typeof n.componentWillMount=="function"&&n.componentWillMount(),typeof n.UNSAFE_componentWillMount=="function"&&n.UNSAFE_componentWillMount(),s!==n.state&&df.enqueueReplaceState(n,n.state,null),Fs(t,o,n,r),Hs(),n.state=t.memoizedState),typeof n.componentDidMount=="function"&&(t.flags|=4194308),o=!0}else if(e===null){n=t.stateNode;var l=t.memoizedProps,i=Lr(a,l);n.props=i;var u=n.context,c=a.contextType;s=fn,typeof c=="object"&&c!==null&&(s=xt(c));var f=a.getDerivedStateFromProps;c=typeof f=="function"||typeof n.getSnapshotBeforeUpdate=="function",l=t.pendingProps!==l,c||typeof n.UNSAFE_componentWillReceiveProps!="function"&&typeof n.componentWillReceiveProps!="function"||(l||u!==s)&&Mg(t,n,o,s),Io=!1;var m=t.memoizedState;n.state=m,Fs(t,o,n,r),Hs(),u=t.memoizedState,l||m!==u||Io?(typeof f=="function"&&(vd(t,a,f,o),u=t.memoizedState),(i=Io||Pg(t,a,i,o,m,u,s))?(c||typeof n.UNSAFE_componentWillMount!="function"&&typeof n.componentWillMount!="function"||(typeof n.componentWillMount=="function"&&n.componentWillMount(),typeof n.UNSAFE_componentWillMount=="function"&&n.UNSAFE_componentWillMount()),typeof n.componentDidMount=="function"&&(t.flags|=4194308)):(typeof n.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=o,t.memoizedState=u),n.props=o,n.state=u,n.context=s,o=i):(typeof n.componentDidMount=="function"&&(t.flags|=4194308),o=!1)}else{n=t.stateNode,of(e,t),s=t.memoizedProps,c=Lr(a,s),n.props=c,f=t.pendingProps,m=n.context,u=a.contextType,i=fn,typeof u=="object"&&u!==null&&(i=xt(u)),l=a.getDerivedStateFromProps,(u=typeof l=="function"||typeof n.getSnapshotBeforeUpdate=="function")||typeof n.UNSAFE_componentWillReceiveProps!="function"&&typeof n.componentWillReceiveProps!="function"||(s!==f||m!==i)&&Mg(t,n,o,i),Io=!1,m=t.memoizedState,n.state=m,Fs(t,o,n,r),Hs();var p=t.memoizedState;s!==f||m!==p||Io||e!==null&&e.dependencies!==null&&su(e.dependencies)?(typeof l=="function"&&(vd(t,a,l,o),p=t.memoizedState),(c=Io||Pg(t,a,c,o,m,p,i)||e!==null&&e.dependencies!==null&&su(e.dependencies))?(u||typeof n.UNSAFE_componentWillUpdate!="function"&&typeof n.componentWillUpdate!="function"||(typeof n.componentWillUpdate=="function"&&n.componentWillUpdate(o,p,i),typeof n.UNSAFE_componentWillUpdate=="function"&&n.UNSAFE_componentWillUpdate(o,p,i)),typeof n.componentDidUpdate=="function"&&(t.flags|=4),typeof n.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof n.componentDidUpdate!="function"||s===e.memoizedProps&&m===e.memoizedState||(t.flags|=4),typeof n.getSnapshotBeforeUpdate!="function"||s===e.memoizedProps&&m===e.memoizedState||(t.flags|=1024),t.memoizedProps=o,t.memoizedState=p),n.props=o,n.state=p,n.context=i,o=c):(typeof n.componentDidUpdate!="function"||s===e.memoizedProps&&m===e.memoizedState||(t.flags|=4),typeof n.getSnapshotBeforeUpdate!="function"||s===e.memoizedProps&&m===e.memoizedState||(t.flags|=1024),o=!1)}return n=o,Xi(e,t),o=(t.flags&128)!==0,n||o?(n=t.stateNode,a=o&&typeof a.getDerivedStateFromError!="function"?null:n.render(),t.flags|=1,e!==null&&o?(t.child=xr(t,e.child,null,r),t.child=xr(t,null,a,r)):vt(e,t,a,r),t.memoizedState=n.state,e=t.child):e=po(e,t,r),e}function Fg(e,t,a,o){return br(),t.flags|=256,vt(e,t,a,o),t.child}var bd={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function kd(e){return{baseLanes:e,cachePool:fv()}}function xd(e,t,a){return e=e!==null?e.childLanes&~a:0,t&&(e|=$t),e}function rb(e,t,a){var o=t.pendingProps,r=!1,n=(t.flags&128)!==0,s;if((s=n)||(s=e!==null&&e.memoizedState===null?!1:(je.current&2)!==0),s&&(r=!0,t.flags&=-129),s=(t.flags&32)!==0,t.flags&=-33,e===null){if(se){if(r?Ao(t):To(t),(e=Be)?(e=Yb(e,ha),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Vo!==null?{id:qa,overflow:Na}:null,retryLane:536870912,hydrationErrors:null},a=iv(e),a.return=t,t.child=a,kt=t,Be=null)):e=null,e===null)throw jo(t);return Af(e)?t.lanes=32:t.lanes=536870912,null}var l=o.children;return o=o.fallback,r?(To(t),r=t.mode,l=mu({mode:"hidden",children:l},r),o=hr(o,r,a,null),l.return=t,o.return=t,l.sibling=o,t.child=l,o=t.child,o.memoizedState=kd(a),o.childLanes=xd(e,s,a),t.memoizedState=bd,Ms(null,o)):(Ao(t),pf(t,l))}var i=e.memoizedState;if(i!==null&&(l=i.dehydrated,l!==null)){if(n)t.flags&256?(Ao(t),t.flags&=-257,t=Sd(e,t,a)):t.memoizedState!==null?(To(t),t.child=e.child,t.flags|=128,t=null):(To(t),l=o.fallback,r=t.mode,o=mu({mode:"visible",children:o.children},r),l=hr(l,r,a,null),l.flags|=2,o.return=t,l.return=t,o.sibling=l,t.child=o,xr(t,e.child,null,a),o=t.child,o.memoizedState=kd(a),o.childLanes=xd(e,s,a),t.memoizedState=bd,t=Ms(null,o));else if(Ao(t),Af(l)){if(s=l.nextSibling&&l.nextSibling.dataset,s)var u=s.dgst;s=u,o=Error(I(419)),o.stack="",o.digest=s,el({value:o,source:null,stack:null}),t=Sd(e,t,a)}else if(Ze||_n(e,t,a,!1),s=(a&e.childLanes)!==0,Ze||s){if(s=Ae,s!==null&&(o=My(s,a),o!==0&&o!==i.retryLane))throw i.retryLane=o,Ar(e,o),Ft(s,e,o),fm;wf(l)||yu(),t=Sd(e,t,a)}else wf(l)?(t.flags|=192,t.child=e.child,t=null):(e=i.treeContext,Be=ya(l.nextSibling),kt=t,se=!0,_o=null,ha=!1,e!==null&&cv(t,e),t=pf(t,o.children),t.flags|=4096);return t}return r?(To(t),l=o.fallback,r=t.mode,i=e.child,u=i.sibling,o=lo(i,{mode:"hidden",children:o.children}),o.subtreeFlags=i.subtreeFlags&65011712,u!==null?l=lo(u,l):(l=hr(l,r,a,null),l.flags|=2),l.return=t,o.return=t,o.sibling=l,t.child=o,Ms(null,o),o=t.child,l=e.child.memoizedState,l===null?l=kd(a):(r=l.cachePool,r!==null?(i=Ke._currentValue,r=r.parent!==i?{parent:i,pool:i}:r):r=fv(),l={baseLanes:l.baseLanes|a,cachePool:r}),o.memoizedState=l,o.childLanes=xd(e,s,a),t.memoizedState=bd,Ms(e.child,o)):(Ao(t),a=e.child,e=a.sibling,a=lo(a,{mode:"visible",children:o.children}),a.return=t,a.sibling=null,e!==null&&(s=t.deletions,s===null?(t.deletions=[e],t.flags|=16):s.push(e)),t.child=a,t.memoizedState=null,a)}function pf(e,t){return t=mu({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function mu(e,t){return e=Jt(22,e,null,t),e.lanes=0,e}function Sd(e,t,a){return xr(t,e.child,null,a),e=pf(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function Gg(e,t,a){e.lanes|=t;var o=e.alternate;o!==null&&(o.lanes|=t),ef(e.return,t,a)}function Ld(e,t,a,o,r,n){var s=e.memoizedState;s===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:o,tail:a,tailMode:r,treeForkCount:n}:(s.isBackwards=t,s.rendering=null,s.renderingStartTime=0,s.last=o,s.tail=a,s.tailMode=r,s.treeForkCount=n)}function nb(e,t,a){var o=t.pendingProps,r=o.revealOrder,n=o.tail;o=o.children;var s=je.current,l=(s&2)!==0;if(l?(s=s&1|2,t.flags|=128):s&=1,Re(je,s),vt(e,t,o,a),o=se?$s:0,!l&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&Gg(e,a,t);else if(e.tag===19)Gg(e,a,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(r){case"forwards":for(a=t.child,r=null;a!==null;)e=a.alternate,e!==null&&uu(e)===null&&(r=a),a=a.sibling;a=r,a===null?(r=t.child,t.child=null):(r=a.sibling,a.sibling=null),Ld(t,!1,r,a,n,o);break;case"backwards":case"unstable_legacy-backwards":for(a=null,r=t.child,t.child=null;r!==null;){if(e=r.alternate,e!==null&&uu(e)===null){t.child=r;break}e=r.sibling,r.sibling=a,a=r,r=e}Ld(t,!0,a,null,n,o);break;case"together":Ld(t,!1,null,null,void 0,o);break;default:t.memoizedState=null}return t.child}function po(e,t,a){if(e!==null&&(t.dependencies=e.dependencies),Qo|=t.lanes,(a&t.childLanes)===0)if(e!==null){if(_n(e,t,a,!1),(a&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(I(153));if(t.child!==null){for(e=t.child,a=lo(e,e.pendingProps),t.child=a,a.return=t;e.sibling!==null;)e=e.sibling,a=a.sibling=lo(e,e.pendingProps),a.return=t;a.sibling=null}return t.child}function mm(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&su(e)))}function KC(e,t,a){switch(t.tag){case 3:$i(t,t.stateNode.containerInfo),wo(t,Ke,e.memoizedState.cache),br();break;case 27:case 5:Hd(t);break;case 4:$i(t,t.stateNode.containerInfo);break;case 10:wo(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,sf(t),null;break;case 13:var o=t.memoizedState;if(o!==null)return o.dehydrated!==null?(Ao(t),t.flags|=128,null):(a&t.child.childLanes)!==0?rb(e,t,a):(Ao(t),e=po(e,t,a),e!==null?e.sibling:null);Ao(t);break;case 19:var r=(e.flags&128)!==0;if(o=(a&t.childLanes)!==0,o||(_n(e,t,a,!1),o=(a&t.childLanes)!==0),r){if(o)return nb(e,t,a);t.flags|=128}if(r=t.memoizedState,r!==null&&(r.rendering=null,r.tail=null,r.lastEffect=null),Re(je,je.current),o)break;return null;case 22:return t.lanes=0,ob(e,t,a,t.pendingProps);case 24:wo(t,Ke,e.memoizedState.cache)}return po(e,t,a)}function sb(e,t,a){if(e!==null)if(e.memoizedProps!==t.pendingProps)Ze=!0;else{if(!mm(e,a)&&(t.flags&128)===0)return Ze=!1,KC(e,t,a);Ze=(e.flags&131072)!==0}else Ze=!1,se&&(t.flags&1048576)!==0&&uv(t,$s,t.index);switch(t.lanes=0,t.tag){case 16:e:{var o=t.pendingProps;if(e=fr(t.elementType),t.type=e,typeof e=="function")jf(e)?(o=Lr(e,o),t.tag=1,t=Hg(null,t,e,o,a)):(t.tag=0,t=mf(null,t,e,o,a));else{if(e!=null){var r=e.$$typeof;if(r===Of){t.tag=11,t=_g(null,t,e,o,a);break e}else if(r===Df){t.tag=14,t=qg(null,t,e,o,a);break e}}throw t=Ud(e)||e,Error(I(306,t,""))}}return t;case 0:return mf(e,t,t.type,t.pendingProps,a);case 1:return o=t.type,r=Lr(o,t.pendingProps),Hg(e,t,o,r,a);case 3:e:{if($i(t,t.stateNode.containerInfo),e===null)throw Error(I(387));o=t.pendingProps;var n=t.memoizedState;r=n.element,of(e,t),Fs(t,o,null,a);var s=t.memoizedState;if(o=s.cache,wo(t,Ke,o),o!==n.cache&&tf(t,[Ke],a,!0),Hs(),o=s.element,n.isDehydrated)if(n={element:o,isDehydrated:!1,cache:s.cache},t.updateQueue.baseState=n,t.memoizedState=n,t.flags&256){t=Fg(e,t,o,a);break e}else if(o!==r){r=pa(Error(I(424)),t),el(r),t=Fg(e,t,o,a);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(Be=ya(e.firstChild),kt=t,se=!0,_o=null,ha=!0,a=hv(t,null,o,a),t.child=a;a;)a.flags=a.flags&-3|4096,a=a.sibling}else{if(br(),o===r){t=po(e,t,a);break e}vt(e,t,o,a)}t=t.child}return t;case 26:return Xi(e,t),e===null?(a=dy(t.type,null,t.pendingProps,null))?t.memoizedState=a:se||(a=t.type,e=t.pendingProps,o=xu(Bo.current).createElement(a),o[bt]=t,o[Gt]=e,St(o,a,e),pt(o),t.stateNode=o):t.memoizedState=dy(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return Hd(t),e===null&&se&&(o=t.stateNode=Kb(t.type,t.pendingProps,Bo.current),kt=t,ha=!0,r=Be,Yo(t.type)?(Tf=r,Be=ya(o.firstChild)):Be=r),vt(e,t,t.pendingProps.children,a),Xi(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&se&&((r=o=Be)&&(o=CI(o,t.type,t.pendingProps,ha),o!==null?(t.stateNode=o,kt=t,Be=ya(o.firstChild),ha=!1,r=!0):r=!1),r||jo(t)),Hd(t),r=t.type,n=t.pendingProps,s=e!==null?e.memoizedProps:null,o=n.children,Cf(r,n)?o=null:s!==null&&Cf(r,s)&&(t.flags|=32),t.memoizedState!==null&&(r=em(e,t,HC,null,null,a),sl._currentValue=r),Xi(e,t),vt(e,t,o,a),t.child;case 6:return e===null&&se&&((e=a=Be)&&(a=II(a,t.pendingProps,ha),a!==null?(t.stateNode=a,kt=t,Be=null,e=!0):e=!1),e||jo(t)),null;case 13:return rb(e,t,a);case 4:return $i(t,t.stateNode.containerInfo),o=t.pendingProps,e===null?t.child=xr(t,null,o,a):vt(e,t,o,a),t.child;case 11:return _g(e,t,t.type,t.pendingProps,a);case 7:return vt(e,t,t.pendingProps,a),t.child;case 8:return vt(e,t,t.pendingProps.children,a),t.child;case 12:return vt(e,t,t.pendingProps.children,a),t.child;case 10:return o=t.pendingProps,wo(t,t.type,o.value),vt(e,t,o.children,a),t.child;case 9:return r=t.type._context,o=t.pendingProps.children,kr(t),r=xt(r),o=o(r),t.flags|=1,vt(e,t,o,a),t.child;case 14:return qg(e,t,t.type,t.pendingProps,a);case 15:return ab(e,t,t.type,t.pendingProps,a);case 19:return nb(e,t,a);case 31:return YC(e,t,a);case 22:return ob(e,t,a,t.pendingProps);case 24:return kr(t),o=xt(Ke),e===null?(r=Yf(),r===null&&(r=Ae,n=Wf(),r.pooledCache=n,n.refCount++,n!==null&&(r.pooledCacheLanes|=a),r=n),t.memoizedState={parent:o,cache:r},Zf(t),wo(t,Ke,r)):((e.lanes&a)!==0&&(of(e,t),Fs(t,null,null,a),Hs()),r=e.memoizedState,n=t.memoizedState,r.parent!==o?(r={parent:o,cache:o},t.memoizedState=r,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=r),wo(t,Ke,o)):(o=n.cache,wo(t,Ke,o),o!==r.cache&&tf(t,[Ke],a,!0))),vt(e,t,t.pendingProps.children,a),t.child;case 29:throw t.pendingProps}throw Error(I(156,t.tag))}function Ja(e){e.flags|=4}function Cd(e,t,a,o,r){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(r&335544128)===r)if(e.stateNode.complete)e.flags|=8192;else if(Eb())e.flags|=8192;else throw yr=lu,Kf}else e.flags&=-16777217}function Vg(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!$b(t))if(Eb())e.flags|=8192;else throw yr=lu,Kf}function Ei(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?Oy():536870912,e.lanes|=t,Rn|=t)}function As(e,t){if(!se)switch(e.tailMode){case"hidden":t=e.tail;for(var a=null;t!==null;)t.alternate!==null&&(a=t),t=t.sibling;a===null?e.tail=null:a.sibling=null;break;case"collapsed":a=e.tail;for(var o=null;a!==null;)a.alternate!==null&&(o=a),a=a.sibling;o===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:o.sibling=null}}function Me(e){var t=e.alternate!==null&&e.alternate.child===e.child,a=0,o=0;if(t)for(var r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags&65011712,o|=r.flags&65011712,r.return=e,r=r.sibling;else for(r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags,o|=r.flags,r.return=e,r=r.sibling;return e.subtreeFlags|=o,e.childLanes=a,t}function ZC(e,t,a){var o=t.pendingProps;switch(Qf(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return Me(t),null;case 1:return Me(t),null;case 3:return a=t.stateNode,o=null,e!==null&&(o=e.memoizedState.cache),t.memoizedState.cache!==o&&(t.flags|=2048),io(Ke),Ln(),a.pendingContext&&(a.context=a.pendingContext,a.pendingContext=null),(e===null||e.child===null)&&($r(t)?Ja(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,hd())),Me(t),null;case 26:var r=t.type,n=t.memoizedState;return e===null?(Ja(t),n!==null?(Me(t),Vg(t,n)):(Me(t),Cd(t,r,null,o,a))):n?n!==e.memoizedState?(Ja(t),Me(t),Vg(t,n)):(Me(t),t.flags&=-16777217):(e=e.memoizedProps,e!==o&&Ja(t),Me(t),Cd(t,r,e,o,a)),null;case 27:if(eu(t),a=Bo.current,r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&Ja(t);else{if(!o){if(t.stateNode===null)throw Error(I(166));return Me(t),null}e=za.current,$r(t)?bg(t,e):(e=Kb(r,o,a),t.stateNode=e,Ja(t))}return Me(t),null;case 5:if(eu(t),r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&Ja(t);else{if(!o){if(t.stateNode===null)throw Error(I(166));return Me(t),null}if(n=za.current,$r(t))bg(t,n);else{var s=xu(Bo.current);switch(n){case 1:n=s.createElementNS("http://www.w3.org/2000/svg",r);break;case 2:n=s.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;default:switch(r){case"svg":n=s.createElementNS("http://www.w3.org/2000/svg",r);break;case"math":n=s.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;case"script":n=s.createElement("div"),n.innerHTML="<script><\/script>",n=n.removeChild(n.firstChild);break;case"select":n=typeof o.is=="string"?s.createElement("select",{is:o.is}):s.createElement("select"),o.multiple?n.multiple=!0:o.size&&(n.size=o.size);break;default:n=typeof o.is=="string"?s.createElement(r,{is:o.is}):s.createElement(r)}}n[bt]=t,n[Gt]=o;e:for(s=t.child;s!==null;){if(s.tag===5||s.tag===6)n.appendChild(s.stateNode);else if(s.tag!==4&&s.tag!==27&&s.child!==null){s.child.return=s,s=s.child;continue}if(s===t)break e;for(;s.sibling===null;){if(s.return===null||s.return===t)break e;s=s.return}s.sibling.return=s.return,s=s.sibling}t.stateNode=n;e:switch(St(n,r,o),r){case"button":case"input":case"select":case"textarea":o=!!o.autoFocus;break e;case"img":o=!0;break e;default:o=!1}o&&Ja(t)}}return Me(t),Cd(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,a),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==o&&Ja(t);else{if(typeof o!="string"&&t.stateNode===null)throw Error(I(166));if(e=Bo.current,$r(t)){if(e=t.stateNode,a=t.memoizedProps,o=null,r=kt,r!==null)switch(r.tag){case 27:case 5:o=r.memoizedProps}e[bt]=t,e=!!(e.nodeValue===a||o!==null&&o.suppressHydrationWarning===!0||Xb(e.nodeValue,a)),e||jo(t,!0)}else e=xu(e).createTextNode(o),e[bt]=t,t.stateNode=e}return Me(t),null;case 31:if(a=t.memoizedState,e===null||e.memoizedState!==null){if(o=$r(t),a!==null){if(e===null){if(!o)throw Error(I(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(I(557));e[bt]=t}else br(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Me(t),e=!1}else a=hd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=a),e=!0;if(!e)return t.flags&256?(Zt(t),t):(Zt(t),null);if((t.flags&128)!==0)throw Error(I(558))}return Me(t),null;case 13:if(o=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(r=$r(t),o!==null&&o.dehydrated!==null){if(e===null){if(!r)throw Error(I(318));if(r=t.memoizedState,r=r!==null?r.dehydrated:null,!r)throw Error(I(317));r[bt]=t}else br(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Me(t),r=!1}else r=hd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=r),r=!0;if(!r)return t.flags&256?(Zt(t),t):(Zt(t),null)}return Zt(t),(t.flags&128)!==0?(t.lanes=a,t):(a=o!==null,e=e!==null&&e.memoizedState!==null,a&&(o=t.child,r=null,o.alternate!==null&&o.alternate.memoizedState!==null&&o.alternate.memoizedState.cachePool!==null&&(r=o.alternate.memoizedState.cachePool.pool),n=null,o.memoizedState!==null&&o.memoizedState.cachePool!==null&&(n=o.memoizedState.cachePool.pool),n!==r&&(o.flags|=2048)),a!==e&&a&&(t.child.flags|=8192),Ei(t,t.updateQueue),Me(t),null);case 4:return Ln(),e===null&&km(t.stateNode.containerInfo),Me(t),null;case 10:return io(t.type),Me(t),null;case 19:if(ht(je),o=t.memoizedState,o===null)return Me(t),null;if(r=(t.flags&128)!==0,n=o.rendering,n===null)if(r)As(o,!1);else{if(Ge!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(n=uu(e),n!==null){for(t.flags|=128,As(o,!1),e=n.updateQueue,t.updateQueue=e,Ei(t,e),t.subtreeFlags=0,e=a,a=t.child;a!==null;)lv(a,e),a=a.sibling;return Re(je,je.current&1|2),se&&ao(t,o.treeForkCount),t.child}e=e.sibling}o.tail!==null&&ea()>hu&&(t.flags|=128,r=!0,As(o,!1),t.lanes=4194304)}else{if(!r)if(e=uu(n),e!==null){if(t.flags|=128,r=!0,e=e.updateQueue,t.updateQueue=e,Ei(t,e),As(o,!0),o.tail===null&&o.tailMode==="hidden"&&!n.alternate&&!se)return Me(t),null}else 2*ea()-o.renderingStartTime>hu&&a!==536870912&&(t.flags|=128,r=!0,As(o,!1),t.lanes=4194304);o.isBackwards?(n.sibling=t.child,t.child=n):(e=o.last,e!==null?e.sibling=n:t.child=n,o.last=n)}return o.tail!==null?(e=o.tail,o.rendering=e,o.tail=e.sibling,o.renderingStartTime=ea(),e.sibling=null,a=je.current,Re(je,r?a&1|2:a&1),se&&ao(t,o.treeForkCount),e):(Me(t),null);case 22:case 23:return Zt(t),Jf(),o=t.memoizedState!==null,e!==null?e.memoizedState!==null!==o&&(t.flags|=8192):o&&(t.flags|=8192),o?(a&536870912)!==0&&(t.flags&128)===0&&(Me(t),t.subtreeFlags&6&&(t.flags|=8192)):Me(t),a=t.updateQueue,a!==null&&Ei(t,a.retryQueue),a=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),o=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(o=t.memoizedState.cachePool.pool),o!==a&&(t.flags|=2048),e!==null&&ht(gr),null;case 24:return a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),io(Ke),Me(t),null;case 25:return null;case 30:return null}throw Error(I(156,t.tag))}function JC(e,t){switch(Qf(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return io(Ke),Ln(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return eu(t),null;case 31:if(t.memoizedState!==null){if(Zt(t),t.alternate===null)throw Error(I(340));br()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(Zt(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(I(340));br()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return ht(je),null;case 4:return Ln(),null;case 10:return io(t.type),null;case 22:case 23:return Zt(t),Jf(),e!==null&&ht(gr),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return io(Ke),null;case 25:return null;default:return null}}function lb(e,t){switch(Qf(t),t.tag){case 3:io(Ke),Ln();break;case 26:case 27:case 5:eu(t);break;case 4:Ln();break;case 31:t.memoizedState!==null&&Zt(t);break;case 13:Zt(t);break;case 19:ht(je);break;case 10:io(t.type);break;case 22:case 23:Zt(t),Jf(),e!==null&&ht(gr);break;case 24:io(Ke)}}function yl(e,t){try{var a=t.updateQueue,o=a!==null?a.lastEffect:null;if(o!==null){var r=o.next;a=r;do{if((a.tag&e)===e){o=void 0;var n=a.create,s=a.inst;o=n(),s.destroy=o}a=a.next}while(a!==r)}}catch(l){ge(t,t.return,l)}}function Xo(e,t,a){try{var o=t.updateQueue,r=o!==null?o.lastEffect:null;if(r!==null){var n=r.next;o=n;do{if((o.tag&e)===e){var s=o.inst,l=s.destroy;if(l!==void 0){s.destroy=void 0,r=t;var i=a,u=l;try{u()}catch(c){ge(r,i,c)}}}o=o.next}while(o!==n)}}catch(c){ge(t,t.return,c)}}function ib(e){var t=e.updateQueue;if(t!==null){var a=e.stateNode;try{yv(t,a)}catch(o){ge(e,e.return,o)}}}function ub(e,t,a){a.props=Lr(e.type,e.memoizedProps),a.state=e.memoizedState;try{a.componentWillUnmount()}catch(o){ge(e,t,o)}}function Vs(e,t){try{var a=e.ref;if(a!==null){switch(e.tag){case 26:case 27:case 5:var o=e.stateNode;break;case 30:o=e.stateNode;break;default:o=e.stateNode}typeof a=="function"?e.refCleanup=a(o):a.current=o}}catch(r){ge(e,t,r)}}function Ua(e,t){var a=e.ref,o=e.refCleanup;if(a!==null)if(typeof o=="function")try{o()}catch(r){ge(e,t,r)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof a=="function")try{a(null)}catch(r){ge(e,t,r)}else a.current=null}function cb(e){var t=e.type,a=e.memoizedProps,o=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":a.autoFocus&&o.focus();break e;case"img":a.src?o.src=a.src:a.srcSet&&(o.srcset=a.srcSet)}}catch(r){ge(e,e.return,r)}}function Id(e,t,a){try{var o=e.stateNode;vI(o,e.type,a,t),o[Gt]=t}catch(r){ge(e,e.return,r)}}function db(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&Yo(e.type)||e.tag===4}function wd(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||db(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&Yo(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function hf(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?(a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a).insertBefore(e,t):(t=a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a,t.appendChild(e),a=a._reactRootContainer,a!=null||t.onclick!==null||(t.onclick=no));else if(o!==4&&(o===27&&Yo(e.type)&&(a=e.stateNode,t=null),e=e.child,e!==null))for(hf(e,t,a),e=e.sibling;e!==null;)hf(e,t,a),e=e.sibling}function pu(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?a.insertBefore(e,t):a.appendChild(e);else if(o!==4&&(o===27&&Yo(e.type)&&(a=e.stateNode),e=e.child,e!==null))for(pu(e,t,a),e=e.sibling;e!==null;)pu(e,t,a),e=e.sibling}function fb(e){var t=e.stateNode,a=e.memoizedProps;try{for(var o=e.type,r=t.attributes;r.length;)t.removeAttributeNode(r[0]);St(t,o,a),t[bt]=e,t[Gt]=a}catch(n){ge(e,e.return,n)}}var oo=!1,Ye=!1,Ad=!1,jg=typeof WeakSet=="function"?WeakSet:Set,mt=null;function $C(e,t){if(e=e.containerInfo,Sf=Iu,e=$y(e),Ff(e)){if("selectionStart"in e)var a={start:e.selectionStart,end:e.selectionEnd};else e:{a=(a=e.ownerDocument)&&a.defaultView||window;var o=a.getSelection&&a.getSelection();if(o&&o.rangeCount!==0){a=o.anchorNode;var r=o.anchorOffset,n=o.focusNode;o=o.focusOffset;try{a.nodeType,n.nodeType}catch{a=null;break e}var s=0,l=-1,i=-1,u=0,c=0,f=e,m=null;t:for(;;){for(var p;f!==a||r!==0&&f.nodeType!==3||(l=s+r),f!==n||o!==0&&f.nodeType!==3||(i=s+o),f.nodeType===3&&(s+=f.nodeValue.length),(p=f.firstChild)!==null;)m=f,f=p;for(;;){if(f===e)break t;if(m===a&&++u===r&&(l=s),m===n&&++c===o&&(i=s),(p=f.nextSibling)!==null)break;f=m,m=f.parentNode}f=p}a=l===-1||i===-1?null:{start:l,end:i}}else a=null}a=a||{start:0,end:0}}else a=null;for(Lf={focusedElem:e,selectionRange:a},Iu=!1,mt=t;mt!==null;)if(t=mt,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,mt=e;else for(;mt!==null;){switch(t=mt,n=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(a=0;a<e.length;a++)r=e[a],r.ref.impl=r.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&n!==null){e=void 0,a=t,r=n.memoizedProps,n=n.memoizedState,o=a.stateNode;try{var x=Lr(a.type,r);e=o.getSnapshotBeforeUpdate(x,n),o.__reactInternalSnapshotBeforeUpdate=e}catch(v){ge(a,a.return,v)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,a=e.nodeType,a===9)If(e);else if(a===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":If(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(I(163))}if(e=t.sibling,e!==null){e.return=t.return,mt=e;break}mt=t.return}}function mb(e,t,a){var o=a.flags;switch(a.tag){case 0:case 11:case 15:eo(e,a),o&4&&yl(5,a);break;case 1:if(eo(e,a),o&4)if(e=a.stateNode,t===null)try{e.componentDidMount()}catch(s){ge(a,a.return,s)}else{var r=Lr(a.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(r,t,e.__reactInternalSnapshotBeforeUpdate)}catch(s){ge(a,a.return,s)}}o&64&&ib(a),o&512&&Vs(a,a.return);break;case 3:if(eo(e,a),o&64&&(e=a.updateQueue,e!==null)){if(t=null,a.child!==null)switch(a.child.tag){case 27:case 5:t=a.child.stateNode;break;case 1:t=a.child.stateNode}try{yv(e,t)}catch(s){ge(a,a.return,s)}}break;case 27:t===null&&o&4&&fb(a);case 26:case 5:eo(e,a),t===null&&o&4&&cb(a),o&512&&Vs(a,a.return);break;case 12:eo(e,a);break;case 31:eo(e,a),o&4&&gb(e,a);break;case 13:eo(e,a),o&4&&yb(e,a),o&64&&(e=a.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(a=iI.bind(null,a),wI(e,a))));break;case 22:if(o=a.memoizedState!==null||oo,!o){t=t!==null&&t.memoizedState!==null||Ye,r=oo;var n=Ye;oo=o,(Ye=t)&&!n?to(e,a,(a.subtreeFlags&8772)!==0):eo(e,a),oo=r,Ye=n}break;case 30:break;default:eo(e,a)}}function pb(e){var t=e.alternate;t!==null&&(e.alternate=null,pb(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&_f(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var Ue=null,zt=!1;function $a(e,t,a){for(a=a.child;a!==null;)hb(e,t,a),a=a.sibling}function hb(e,t,a){if(ta&&typeof ta.onCommitFiberUnmount=="function")try{ta.onCommitFiberUnmount(cl,a)}catch{}switch(a.tag){case 26:Ye||Ua(a,t),$a(e,t,a),a.memoizedState?a.memoizedState.count--:a.stateNode&&(a=a.stateNode,a.parentNode.removeChild(a));break;case 27:Ye||Ua(a,t);var o=Ue,r=zt;Yo(a.type)&&(Ue=a.stateNode,zt=!1),$a(e,t,a),Ws(a.stateNode),Ue=o,zt=r;break;case 5:Ye||Ua(a,t);case 6:if(o=Ue,r=zt,Ue=null,$a(e,t,a),Ue=o,zt=r,Ue!==null)if(zt)try{(Ue.nodeType===9?Ue.body:Ue.nodeName==="HTML"?Ue.ownerDocument.body:Ue).removeChild(a.stateNode)}catch(n){ge(a,t,n)}else try{Ue.removeChild(a.stateNode)}catch(n){ge(a,t,n)}break;case 18:Ue!==null&&(zt?(e=Ue,sy(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,a.stateNode),Pn(e)):sy(Ue,a.stateNode));break;case 4:o=Ue,r=zt,Ue=a.stateNode.containerInfo,zt=!0,$a(e,t,a),Ue=o,zt=r;break;case 0:case 11:case 14:case 15:Xo(2,a,t),Ye||Xo(4,a,t),$a(e,t,a);break;case 1:Ye||(Ua(a,t),o=a.stateNode,typeof o.componentWillUnmount=="function"&&ub(a,t,o)),$a(e,t,a);break;case 21:$a(e,t,a);break;case 22:Ye=(o=Ye)||a.memoizedState!==null,$a(e,t,a),Ye=o;break;default:$a(e,t,a)}}function gb(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{Pn(e)}catch(a){ge(t,t.return,a)}}}function yb(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{Pn(e)}catch(a){ge(t,t.return,a)}}function eI(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new jg),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new jg),t;default:throw Error(I(435,e.tag))}}function Oi(e,t){var a=eI(e);t.forEach(function(o){if(!a.has(o)){a.add(o);var r=uI.bind(null,e,o);o.then(r,r)}})}function Nt(e,t){var a=t.deletions;if(a!==null)for(var o=0;o<a.length;o++){var r=a[o],n=e,s=t,l=s;e:for(;l!==null;){switch(l.tag){case 27:if(Yo(l.type)){Ue=l.stateNode,zt=!1;break e}break;case 5:Ue=l.stateNode,zt=!1;break e;case 3:case 4:Ue=l.stateNode.containerInfo,zt=!0;break e}l=l.return}if(Ue===null)throw Error(I(160));hb(n,s,r),Ue=null,zt=!1,n=r.alternate,n!==null&&(n.return=null),r.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)vb(t,e),t=t.sibling}var Ia=null;function vb(e,t){var a=e.alternate,o=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:Nt(t,e),Ut(e),o&4&&(Xo(3,e,e.return),yl(3,e),Xo(5,e,e.return));break;case 1:Nt(t,e),Ut(e),o&512&&(Ye||a===null||Ua(a,a.return)),o&64&&oo&&(e=e.updateQueue,e!==null&&(o=e.callbacks,o!==null&&(a=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=a===null?o:a.concat(o))));break;case 26:var r=Ia;if(Nt(t,e),Ut(e),o&512&&(Ye||a===null||Ua(a,a.return)),o&4){var n=a!==null?a.memoizedState:null;if(o=e.memoizedState,a===null)if(o===null)if(e.stateNode===null){e:{o=e.type,a=e.memoizedProps,r=r.ownerDocument||r;t:switch(o){case"title":n=r.getElementsByTagName("title")[0],(!n||n[ml]||n[bt]||n.namespaceURI==="http://www.w3.org/2000/svg"||n.hasAttribute("itemprop"))&&(n=r.createElement(o),r.head.insertBefore(n,r.querySelector("head > title"))),St(n,o,a),n[bt]=e,pt(n),o=n;break e;case"link":var s=my("link","href",r).get(o+(a.href||""));if(s){for(var l=0;l<s.length;l++)if(n=s[l],n.getAttribute("href")===(a.href==null||a.href===""?null:a.href)&&n.getAttribute("rel")===(a.rel==null?null:a.rel)&&n.getAttribute("title")===(a.title==null?null:a.title)&&n.getAttribute("crossorigin")===(a.crossOrigin==null?null:a.crossOrigin)){s.splice(l,1);break t}}n=r.createElement(o),St(n,o,a),r.head.appendChild(n);break;case"meta":if(s=my("meta","content",r).get(o+(a.content||""))){for(l=0;l<s.length;l++)if(n=s[l],n.getAttribute("content")===(a.content==null?null:""+a.content)&&n.getAttribute("name")===(a.name==null?null:a.name)&&n.getAttribute("property")===(a.property==null?null:a.property)&&n.getAttribute("http-equiv")===(a.httpEquiv==null?null:a.httpEquiv)&&n.getAttribute("charset")===(a.charSet==null?null:a.charSet)){s.splice(l,1);break t}}n=r.createElement(o),St(n,o,a),r.head.appendChild(n);break;default:throw Error(I(468,o))}n[bt]=e,pt(n),o=n}e.stateNode=o}else py(r,e.type,e.stateNode);else e.stateNode=fy(r,o,e.memoizedProps);else n!==o?(n===null?a.stateNode!==null&&(a=a.stateNode,a.parentNode.removeChild(a)):n.count--,o===null?py(r,e.type,e.stateNode):fy(r,o,e.memoizedProps)):o===null&&e.stateNode!==null&&Id(e,e.memoizedProps,a.memoizedProps)}break;case 27:Nt(t,e),Ut(e),o&512&&(Ye||a===null||Ua(a,a.return)),a!==null&&o&4&&Id(e,e.memoizedProps,a.memoizedProps);break;case 5:if(Nt(t,e),Ut(e),o&512&&(Ye||a===null||Ua(a,a.return)),e.flags&32){r=e.stateNode;try{In(r,"")}catch(x){ge(e,e.return,x)}}o&4&&e.stateNode!=null&&(r=e.memoizedProps,Id(e,r,a!==null?a.memoizedProps:r)),o&1024&&(Ad=!0);break;case 6:if(Nt(t,e),Ut(e),o&4){if(e.stateNode===null)throw Error(I(162));o=e.memoizedProps,a=e.stateNode;try{a.nodeValue=o}catch(x){ge(e,e.return,x)}}break;case 3:if(Yi=null,r=Ia,Ia=Su(t.containerInfo),Nt(t,e),Ia=r,Ut(e),o&4&&a!==null&&a.memoizedState.isDehydrated)try{Pn(t.containerInfo)}catch(x){ge(e,e.return,x)}Ad&&(Ad=!1,bb(e));break;case 4:o=Ia,Ia=Su(e.stateNode.containerInfo),Nt(t,e),Ut(e),Ia=o;break;case 12:Nt(t,e),Ut(e);break;case 31:Nt(t,e),Ut(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Oi(e,o)));break;case 13:Nt(t,e),Ut(e),e.child.flags&8192&&e.memoizedState!==null!=(a!==null&&a.memoizedState!==null)&&(Nu=ea()),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Oi(e,o)));break;case 22:r=e.memoizedState!==null;var i=a!==null&&a.memoizedState!==null,u=oo,c=Ye;if(oo=u||r,Ye=c||i,Nt(t,e),Ye=c,oo=u,Ut(e),o&8192)e:for(t=e.stateNode,t._visibility=r?t._visibility&-2:t._visibility|1,r&&(a===null||i||oo||Ye||mr(e)),a=null,t=e;;){if(t.tag===5||t.tag===26){if(a===null){i=a=t;try{if(n=i.stateNode,r)s=n.style,typeof s.setProperty=="function"?s.setProperty("display","none","important"):s.display="none";else{l=i.stateNode;var f=i.memoizedProps.style,m=f!=null&&f.hasOwnProperty("display")?f.display:null;l.style.display=m==null||typeof m=="boolean"?"":(""+m).trim()}}catch(x){ge(i,i.return,x)}}}else if(t.tag===6){if(a===null){i=t;try{i.stateNode.nodeValue=r?"":i.memoizedProps}catch(x){ge(i,i.return,x)}}}else if(t.tag===18){if(a===null){i=t;try{var p=i.stateNode;r?ly(p,!0):ly(i.stateNode,!1)}catch(x){ge(i,i.return,x)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;a===t&&(a=null),t=t.return}a===t&&(a=null),t.sibling.return=t.return,t=t.sibling}o&4&&(o=e.updateQueue,o!==null&&(a=o.retryQueue,a!==null&&(o.retryQueue=null,Oi(e,a))));break;case 19:Nt(t,e),Ut(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Oi(e,o)));break;case 30:break;case 21:break;default:Nt(t,e),Ut(e)}}function Ut(e){var t=e.flags;if(t&2){try{for(var a,o=e.return;o!==null;){if(db(o)){a=o;break}o=o.return}if(a==null)throw Error(I(160));switch(a.tag){case 27:var r=a.stateNode,n=wd(e);pu(e,n,r);break;case 5:var s=a.stateNode;a.flags&32&&(In(s,""),a.flags&=-33);var l=wd(e);pu(e,l,s);break;case 3:case 4:var i=a.stateNode.containerInfo,u=wd(e);hf(e,u,i);break;default:throw Error(I(161))}}catch(c){ge(e,e.return,c)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function bb(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;bb(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function eo(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)mb(e,t.alternate,t),t=t.sibling}function mr(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:Xo(4,t,t.return),mr(t);break;case 1:Ua(t,t.return);var a=t.stateNode;typeof a.componentWillUnmount=="function"&&ub(t,t.return,a),mr(t);break;case 27:Ws(t.stateNode);case 26:case 5:Ua(t,t.return),mr(t);break;case 22:t.memoizedState===null&&mr(t);break;case 30:mr(t);break;default:mr(t)}e=e.sibling}}function to(e,t,a){for(a=a&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var o=t.alternate,r=e,n=t,s=n.flags;switch(n.tag){case 0:case 11:case 15:to(r,n,a),yl(4,n);break;case 1:if(to(r,n,a),o=n,r=o.stateNode,typeof r.componentDidMount=="function")try{r.componentDidMount()}catch(u){ge(o,o.return,u)}if(o=n,r=o.updateQueue,r!==null){var l=o.stateNode;try{var i=r.shared.hiddenCallbacks;if(i!==null)for(r.shared.hiddenCallbacks=null,r=0;r<i.length;r++)gv(i[r],l)}catch(u){ge(o,o.return,u)}}a&&s&64&&ib(n),Vs(n,n.return);break;case 27:fb(n);case 26:case 5:to(r,n,a),a&&o===null&&s&4&&cb(n),Vs(n,n.return);break;case 12:to(r,n,a);break;case 31:to(r,n,a),a&&s&4&&gb(r,n);break;case 13:to(r,n,a),a&&s&4&&yb(r,n);break;case 22:n.memoizedState===null&&to(r,n,a),Vs(n,n.return);break;case 30:break;default:to(r,n,a)}t=t.sibling}}function pm(e,t){var a=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==a&&(e!=null&&e.refCount++,a!=null&&hl(a))}function hm(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&hl(e))}function Ca(e,t,a,o){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)kb(e,t,a,o),t=t.sibling}function kb(e,t,a,o){var r=t.flags;switch(t.tag){case 0:case 11:case 15:Ca(e,t,a,o),r&2048&&yl(9,t);break;case 1:Ca(e,t,a,o);break;case 3:Ca(e,t,a,o),r&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&hl(e)));break;case 12:if(r&2048){Ca(e,t,a,o),e=t.stateNode;try{var n=t.memoizedProps,s=n.id,l=n.onPostCommit;typeof l=="function"&&l(s,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(i){ge(t,t.return,i)}}else Ca(e,t,a,o);break;case 31:Ca(e,t,a,o);break;case 13:Ca(e,t,a,o);break;case 23:break;case 22:n=t.stateNode,s=t.alternate,t.memoizedState!==null?n._visibility&2?Ca(e,t,a,o):js(e,t):n._visibility&2?Ca(e,t,a,o):(n._visibility|=2,tn(e,t,a,o,(t.subtreeFlags&10256)!==0||!1)),r&2048&&pm(s,t);break;case 24:Ca(e,t,a,o),r&2048&&hm(t.alternate,t);break;default:Ca(e,t,a,o)}}function tn(e,t,a,o,r){for(r=r&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var n=e,s=t,l=a,i=o,u=s.flags;switch(s.tag){case 0:case 11:case 15:tn(n,s,l,i,r),yl(8,s);break;case 23:break;case 22:var c=s.stateNode;s.memoizedState!==null?c._visibility&2?tn(n,s,l,i,r):js(n,s):(c._visibility|=2,tn(n,s,l,i,r)),r&&u&2048&&pm(s.alternate,s);break;case 24:tn(n,s,l,i,r),r&&u&2048&&hm(s.alternate,s);break;default:tn(n,s,l,i,r)}t=t.sibling}}function js(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var a=e,o=t,r=o.flags;switch(o.tag){case 22:js(a,o),r&2048&&pm(o.alternate,o);break;case 24:js(a,o),r&2048&&hm(o.alternate,o);break;default:js(a,o)}t=t.sibling}}var Bs=8192;function en(e,t,a){if(e.subtreeFlags&Bs)for(e=e.child;e!==null;)xb(e,t,a),e=e.sibling}function xb(e,t,a){switch(e.tag){case 26:en(e,t,a),e.flags&Bs&&e.memoizedState!==null&&NI(a,Ia,e.memoizedState,e.memoizedProps);break;case 5:en(e,t,a);break;case 3:case 4:var o=Ia;Ia=Su(e.stateNode.containerInfo),en(e,t,a),Ia=o;break;case 22:e.memoizedState===null&&(o=e.alternate,o!==null&&o.memoizedState!==null?(o=Bs,Bs=16777216,en(e,t,a),Bs=o):en(e,t,a));break;default:en(e,t,a)}}function Sb(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function Ts(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];mt=o,Cb(o,e)}Sb(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)Lb(e),e=e.sibling}function Lb(e){switch(e.tag){case 0:case 11:case 15:Ts(e),e.flags&2048&&Xo(9,e,e.return);break;case 3:Ts(e);break;case 12:Ts(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,Qi(e)):Ts(e);break;default:Ts(e)}}function Qi(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];mt=o,Cb(o,e)}Sb(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:Xo(8,t,t.return),Qi(t);break;case 22:a=t.stateNode,a._visibility&2&&(a._visibility&=-3,Qi(t));break;default:Qi(t)}e=e.sibling}}function Cb(e,t){for(;mt!==null;){var a=mt;switch(a.tag){case 0:case 11:case 15:Xo(8,a,t);break;case 23:case 22:if(a.memoizedState!==null&&a.memoizedState.cachePool!==null){var o=a.memoizedState.cachePool.pool;o!=null&&o.refCount++}break;case 24:hl(a.memoizedState.cache)}if(o=a.child,o!==null)o.return=a,mt=o;else e:for(a=e;mt!==null;){o=mt;var r=o.sibling,n=o.return;if(pb(o),o===a){mt=null;break e}if(r!==null){r.return=n,mt=r;break e}mt=n}}}var tI={getCacheForType:function(e){var t=xt(Ke),a=t.data.get(e);return a===void 0&&(a=e(),t.data.set(e,a)),a},cacheSignal:function(){return xt(Ke).controller.signal}},aI=typeof WeakMap=="function"?WeakMap:Map,de=0,Ae=null,re=null,ne=0,he=0,Kt=null,Do=!1,Nn=!1,gm=!1,ho=0,Ge=0,Qo=0,vr=0,ym=0,$t=0,Rn=0,Xs=null,Ht=null,gf=!1,Nu=0,Ib=0,hu=1/0,gu=null,Uo=null,ot=0,zo=null,En=null,uo=0,yf=0,vf=null,wb=null,Qs=0,bf=null;function oa(){return(de&2)!==0&&ne!==0?ne&-ne:V.T!==null?bm():By()}function Ab(){if($t===0)if((ne&536870912)===0||se){var e=xi;xi<<=1,(xi&3932160)===0&&(xi=262144),$t=e}else $t=536870912;return e=na.current,e!==null&&(e.flags|=32),$t}function Ft(e,t,a){(e===Ae&&(he===2||he===9)||e.cancelPendingCommit!==null)&&(On(e,0),Po(e,ne,$t,!1)),fl(e,a),((de&2)===0||e!==Ae)&&(e===Ae&&((de&2)===0&&(vr|=a),Ge===4&&Po(e,ne,$t,!1)),Fa(e))}function Tb(e,t,a){if((de&6)!==0)throw Error(I(327));var o=!a&&(t&127)===0&&(t&e.expiredLanes)===0||dl(e,t),r=o?nI(e,t):Td(e,t,!0),n=o;do{if(r===0){Nn&&!o&&Po(e,t,0,!1);break}else{if(a=e.current.alternate,n&&!oI(a)){r=Td(e,t,!1),n=!1;continue}if(r===2){if(n=t,e.errorRecoveryDisabledLanes&n)var s=0;else s=e.pendingLanes&-536870913,s=s!==0?s:s&536870912?536870912:0;if(s!==0){t=s;e:{var l=e;r=Xs;var i=l.current.memoizedState.isDehydrated;if(i&&(On(l,s).flags|=256),s=Td(l,s,!1),s!==2){if(gm&&!i){l.errorRecoveryDisabledLanes|=n,vr|=n,r=4;break e}n=Ht,Ht=r,n!==null&&(Ht===null?Ht=n:Ht.push.apply(Ht,n))}r=s}if(n=!1,r!==2)continue}}if(r===1){On(e,0),Po(e,t,0,!0);break}e:{switch(o=e,n=r,n){case 0:case 1:throw Error(I(345));case 4:if((t&4194048)!==t)break;case 6:Po(o,t,$t,!Do);break e;case 2:Ht=null;break;case 3:case 5:break;default:throw Error(I(329))}if((t&62914560)===t&&(r=Nu+300-ea(),10<r)){if(Po(o,t,$t,!Do),Au(o,0,!0)!==0)break e;uo=t,o.timeoutHandle=Wb(Xg.bind(null,o,a,Ht,gu,gf,t,$t,vr,Rn,Do,n,"Throttled",-0,0),r);break e}Xg(o,a,Ht,gu,gf,t,$t,vr,Rn,Do,n,null,-0,0)}}break}while(!0);Fa(e)}function Xg(e,t,a,o,r,n,s,l,i,u,c,f,m,p){if(e.timeoutHandle=-1,f=t.subtreeFlags,f&8192||(f&16785408)===16785408){f={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:no},xb(t,n,f);var x=(n&62914560)===n?Nu-ea():(n&4194048)===n?Ib-ea():0;if(x=UI(f,x),x!==null){uo=n,e.cancelPendingCommit=x(Wg.bind(null,e,t,n,a,o,r,s,l,i,c,f,null,m,p)),Po(e,n,s,!u);return}}Wg(e,t,n,a,o,r,s,l,i)}function oI(e){for(var t=e;;){var a=t.tag;if((a===0||a===11||a===15)&&t.flags&16384&&(a=t.updateQueue,a!==null&&(a=a.stores,a!==null)))for(var o=0;o<a.length;o++){var r=a[o],n=r.getSnapshot;r=r.value;try{if(!ra(n(),r))return!1}catch{return!1}}if(a=t.child,t.subtreeFlags&16384&&a!==null)a.return=t,t=a;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function Po(e,t,a,o){t&=~ym,t&=~vr,e.suspendedLanes|=t,e.pingedLanes&=~t,o&&(e.warmLanes|=t),o=e.expirationTimes;for(var r=t;0<r;){var n=31-aa(r),s=1<<n;o[n]=-1,r&=~s}a!==0&&Dy(e,a,t)}function Uu(){return(de&6)===0?(vl(0,!1),!1):!0}function vm(){if(re!==null){if(he===0)var e=re.return;else e=re,so=Tr=null,om(e),kn=null,tl=0,e=re;for(;e!==null;)lb(e.alternate,e),e=e.return;re=null}}function On(e,t){var a=e.timeoutHandle;a!==-1&&(e.timeoutHandle=-1,xI(a)),a=e.cancelPendingCommit,a!==null&&(e.cancelPendingCommit=null,a()),uo=0,vm(),Ae=e,re=a=lo(e.current,null),ne=t,he=0,Kt=null,Do=!1,Nn=dl(e,t),gm=!1,Rn=$t=ym=vr=Qo=Ge=0,Ht=Xs=null,gf=!1,(t&8)!==0&&(t|=t&32);var o=e.entangledLanes;if(o!==0)for(e=e.entanglements,o&=t;0<o;){var r=31-aa(o),n=1<<r;t|=e[r],o&=~n}return ho=t,Ou(),a}function Rb(e,t){K=null,V.H=ol,t===qn||t===Pu?(t=Cg(),he=3):t===Kf?(t=Cg(),he=4):he=t===fm?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,Kt=t,re===null&&(Ge=1,fu(e,pa(t,e.current)))}function Eb(){var e=na.current;return e===null?!0:(ne&4194048)===ne?ga===null:(ne&62914560)===ne||(ne&536870912)!==0?e===ga:!1}function Ob(){var e=V.H;return V.H=ol,e===null?ol:e}function Db(){var e=V.A;return V.A=tI,e}function yu(){Ge=4,Do||(ne&4194048)!==ne&&na.current!==null||(Nn=!0),(Qo&134217727)===0&&(vr&134217727)===0||Ae===null||Po(Ae,ne,$t,!1)}function Td(e,t,a){var o=de;de|=2;var r=Ob(),n=Db();(Ae!==e||ne!==t)&&(gu=null,On(e,t)),t=!1;var s=Ge;e:do try{if(he!==0&&re!==null){var l=re,i=Kt;switch(he){case 8:vm(),s=6;break e;case 3:case 2:case 9:case 6:na.current===null&&(t=!0);var u=he;if(he=0,Kt=null,hn(e,l,i,u),a&&Nn){s=0;break e}break;default:u=he,he=0,Kt=null,hn(e,l,i,u)}}rI(),s=Ge;break}catch(c){Rb(e,c)}while(!0);return t&&e.shellSuspendCounter++,so=Tr=null,de=o,V.H=r,V.A=n,re===null&&(Ae=null,ne=0,Ou()),s}function rI(){for(;re!==null;)Pb(re)}function nI(e,t){var a=de;de|=2;var o=Ob(),r=Db();Ae!==e||ne!==t?(gu=null,hu=ea()+500,On(e,t)):Nn=dl(e,t);e:do try{if(he!==0&&re!==null){t=re;var n=Kt;t:switch(he){case 1:he=0,Kt=null,hn(e,t,n,1);break;case 2:case 9:if(Lg(n)){he=0,Kt=null,Qg(t);break}t=function(){he!==2&&he!==9||Ae!==e||(he=7),Fa(e)},n.then(t,t);break e;case 3:he=7;break e;case 4:he=5;break e;case 7:Lg(n)?(he=0,Kt=null,Qg(t)):(he=0,Kt=null,hn(e,t,n,7));break;case 5:var s=null;switch(re.tag){case 26:s=re.memoizedState;case 5:case 27:var l=re;if(s?$b(s):l.stateNode.complete){he=0,Kt=null;var i=l.sibling;if(i!==null)re=i;else{var u=l.return;u!==null?(re=u,zu(u)):re=null}break t}}he=0,Kt=null,hn(e,t,n,5);break;case 6:he=0,Kt=null,hn(e,t,n,6);break;case 8:vm(),Ge=6;break e;default:throw Error(I(462))}}sI();break}catch(c){Rb(e,c)}while(!0);return so=Tr=null,V.H=o,V.A=r,de=a,re!==null?0:(Ae=null,ne=0,Ou(),Ge)}function sI(){for(;re!==null&&!R0();)Pb(re)}function Pb(e){var t=sb(e.alternate,e,ho);e.memoizedProps=e.pendingProps,t===null?zu(e):re=t}function Qg(e){var t=e,a=t.alternate;switch(t.tag){case 15:case 0:t=zg(a,t,t.pendingProps,t.type,void 0,ne);break;case 11:t=zg(a,t,t.pendingProps,t.type.render,t.ref,ne);break;case 5:om(t);default:lb(a,t),t=re=lv(t,ho),t=sb(a,t,ho)}e.memoizedProps=e.pendingProps,t===null?zu(e):re=t}function hn(e,t,a,o){so=Tr=null,om(t),kn=null,tl=0;var r=t.return;try{if(WC(e,r,t,a,ne)){Ge=1,fu(e,pa(a,e.current)),re=null;return}}catch(n){if(r!==null)throw re=r,n;Ge=1,fu(e,pa(a,e.current)),re=null;return}t.flags&32768?(se||o===1?e=!0:Nn||(ne&536870912)!==0?e=!1:(Do=e=!0,(o===2||o===9||o===3||o===6)&&(o=na.current,o!==null&&o.tag===13&&(o.flags|=16384))),Mb(t,e)):zu(t)}function zu(e){var t=e;do{if((t.flags&32768)!==0){Mb(t,Do);return}e=t.return;var a=ZC(t.alternate,t,ho);if(a!==null){re=a;return}if(t=t.sibling,t!==null){re=t;return}re=t=e}while(t!==null);Ge===0&&(Ge=5)}function Mb(e,t){do{var a=JC(e.alternate,e);if(a!==null){a.flags&=32767,re=a;return}if(a=e.return,a!==null&&(a.flags|=32768,a.subtreeFlags=0,a.deletions=null),!t&&(e=e.sibling,e!==null)){re=e;return}re=e=a}while(e!==null);Ge=6,re=null}function Wg(e,t,a,o,r,n,s,l,i){e.cancelPendingCommit=null;do Hu();while(ot!==0);if((de&6)!==0)throw Error(I(327));if(t!==null){if(t===e.current)throw Error(I(177));if(n=t.lanes|t.childLanes,n|=Gf,U0(e,a,n,s,l,i),e===Ae&&(re=Ae=null,ne=0),En=t,zo=e,uo=a,yf=n,vf=r,wb=o,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,cI(tu,function(){return Ub(),null})):(e.callbackNode=null,e.callbackPriority=0),o=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||o){o=V.T,V.T=null,r=fe.p,fe.p=2,s=de,de|=4;try{$C(e,t,a)}finally{de=s,fe.p=r,V.T=o}}ot=1,Bb(),_b(),qb()}}function Bb(){if(ot===1){ot=0;var e=zo,t=En,a=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||a){a=V.T,V.T=null;var o=fe.p;fe.p=2;var r=de;de|=4;try{vb(t,e);var n=Lf,s=$y(e.containerInfo),l=n.focusedElem,i=n.selectionRange;if(s!==l&&l&&l.ownerDocument&&Jy(l.ownerDocument.documentElement,l)){if(i!==null&&Ff(l)){var u=i.start,c=i.end;if(c===void 0&&(c=u),"selectionStart"in l)l.selectionStart=u,l.selectionEnd=Math.min(c,l.value.length);else{var f=l.ownerDocument||document,m=f&&f.defaultView||window;if(m.getSelection){var p=m.getSelection(),x=l.textContent.length,v=Math.min(i.start,x),y=i.end===void 0?v:Math.min(i.end,x);!p.extend&&v>y&&(s=y,y=v,v=s);var d=gg(l,v),h=gg(l,y);if(d&&h&&(p.rangeCount!==1||p.anchorNode!==d.node||p.anchorOffset!==d.offset||p.focusNode!==h.node||p.focusOffset!==h.offset)){var g=f.createRange();g.setStart(d.node,d.offset),p.removeAllRanges(),v>y?(p.addRange(g),p.extend(h.node,h.offset)):(g.setEnd(h.node,h.offset),p.addRange(g))}}}}for(f=[],p=l;p=p.parentNode;)p.nodeType===1&&f.push({element:p,left:p.scrollLeft,top:p.scrollTop});for(typeof l.focus=="function"&&l.focus(),l=0;l<f.length;l++){var k=f[l];k.element.scrollLeft=k.left,k.element.scrollTop=k.top}}Iu=!!Sf,Lf=Sf=null}finally{de=r,fe.p=o,V.T=a}}e.current=t,ot=2}}function _b(){if(ot===2){ot=0;var e=zo,t=En,a=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||a){a=V.T,V.T=null;var o=fe.p;fe.p=2;var r=de;de|=4;try{mb(e,t.alternate,t)}finally{de=r,fe.p=o,V.T=a}}ot=3}}function qb(){if(ot===4||ot===3){ot=0,E0();var e=zo,t=En,a=uo,o=wb;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?ot=5:(ot=0,En=zo=null,Nb(e,e.pendingLanes));var r=e.pendingLanes;if(r===0&&(Uo=null),Bf(a),t=t.stateNode,ta&&typeof ta.onCommitFiberRoot=="function")try{ta.onCommitFiberRoot(cl,t,void 0,(t.current.flags&128)===128)}catch{}if(o!==null){t=V.T,r=fe.p,fe.p=2,V.T=null;try{for(var n=e.onRecoverableError,s=0;s<o.length;s++){var l=o[s];n(l.value,{componentStack:l.stack})}}finally{V.T=t,fe.p=r}}(uo&3)!==0&&Hu(),Fa(e),r=e.pendingLanes,(a&261930)!==0&&(r&42)!==0?e===bf?Qs++:(Qs=0,bf=e):Qs=0,vl(0,!1)}}function Nb(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,hl(t)))}function Hu(){return Bb(),_b(),qb(),Ub()}function Ub(){if(ot!==5)return!1;var e=zo,t=yf;yf=0;var a=Bf(uo),o=V.T,r=fe.p;try{fe.p=32>a?32:a,V.T=null,a=vf,vf=null;var n=zo,s=uo;if(ot=0,En=zo=null,uo=0,(de&6)!==0)throw Error(I(331));var l=de;if(de|=4,Lb(n.current),kb(n,n.current,s,a),de=l,vl(0,!1),ta&&typeof ta.onPostCommitFiberRoot=="function")try{ta.onPostCommitFiberRoot(cl,n)}catch{}return!0}finally{fe.p=r,V.T=o,Nb(e,t)}}function Yg(e,t,a){t=pa(a,t),t=ff(e.stateNode,t,2),e=No(e,t,2),e!==null&&(fl(e,2),Fa(e))}function ge(e,t,a){if(e.tag===3)Yg(e,e,a);else for(;t!==null;){if(t.tag===3){Yg(t,e,a);break}else if(t.tag===1){var o=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof o.componentDidCatch=="function"&&(Uo===null||!Uo.has(o))){e=pa(a,e),a=eb(2),o=No(t,a,2),o!==null&&(tb(a,o,t,e),fl(o,2),Fa(o));break}}t=t.return}}function Rd(e,t,a){var o=e.pingCache;if(o===null){o=e.pingCache=new aI;var r=new Set;o.set(t,r)}else r=o.get(t),r===void 0&&(r=new Set,o.set(t,r));r.has(a)||(gm=!0,r.add(a),e=lI.bind(null,e,t,a),t.then(e,e))}function lI(e,t,a){var o=e.pingCache;o!==null&&o.delete(t),e.pingedLanes|=e.suspendedLanes&a,e.warmLanes&=~a,Ae===e&&(ne&a)===a&&(Ge===4||Ge===3&&(ne&62914560)===ne&&300>ea()-Nu?(de&2)===0&&On(e,0):ym|=a,Rn===ne&&(Rn=0)),Fa(e)}function zb(e,t){t===0&&(t=Oy()),e=Ar(e,t),e!==null&&(fl(e,t),Fa(e))}function iI(e){var t=e.memoizedState,a=0;t!==null&&(a=t.retryLane),zb(e,a)}function uI(e,t){var a=0;switch(e.tag){case 31:case 13:var o=e.stateNode,r=e.memoizedState;r!==null&&(a=r.retryLane);break;case 19:o=e.stateNode;break;case 22:o=e.stateNode._retryCache;break;default:throw Error(I(314))}o!==null&&o.delete(t),zb(e,a)}function cI(e,t){return Pf(e,t)}var vu=null,an=null,kf=!1,bu=!1,Ed=!1,Mo=0;function Fa(e){e!==an&&e.next===null&&(an===null?vu=an=e:an=an.next=e),bu=!0,kf||(kf=!0,fI())}function vl(e,t){if(!Ed&&bu){Ed=!0;do for(var a=!1,o=vu;o!==null;){if(!t)if(e!==0){var r=o.pendingLanes;if(r===0)var n=0;else{var s=o.suspendedLanes,l=o.pingedLanes;n=(1<<31-aa(42|e)+1)-1,n&=r&~(s&~l),n=n&201326741?n&201326741|1:n?n|2:0}n!==0&&(a=!0,Kg(o,n))}else n=ne,n=Au(o,o===Ae?n:0,o.cancelPendingCommit!==null||o.timeoutHandle!==-1),(n&3)===0||dl(o,n)||(a=!0,Kg(o,n));o=o.next}while(a);Ed=!1}}function dI(){Hb()}function Hb(){bu=kf=!1;var e=0;Mo!==0&&kI()&&(e=Mo);for(var t=ea(),a=null,o=vu;o!==null;){var r=o.next,n=Fb(o,t);n===0?(o.next=null,a===null?vu=r:a.next=r,r===null&&(an=a)):(a=o,(e!==0||(n&3)!==0)&&(bu=!0)),o=r}ot!==0&&ot!==5||vl(e,!1),Mo!==0&&(Mo=0)}function Fb(e,t){for(var a=e.suspendedLanes,o=e.pingedLanes,r=e.expirationTimes,n=e.pendingLanes&-62914561;0<n;){var s=31-aa(n),l=1<<s,i=r[s];i===-1?((l&a)===0||(l&o)!==0)&&(r[s]=N0(l,t)):i<=t&&(e.expiredLanes|=l),n&=~l}if(t=Ae,a=ne,a=Au(e,e===t?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o=e.callbackNode,a===0||e===t&&(he===2||he===9)||e.cancelPendingCommit!==null)return o!==null&&o!==null&&nd(o),e.callbackNode=null,e.callbackPriority=0;if((a&3)===0||dl(e,a)){if(t=a&-a,t===e.callbackPriority)return t;switch(o!==null&&nd(o),Bf(a)){case 2:case 8:a=Ry;break;case 32:a=tu;break;case 268435456:a=Ey;break;default:a=tu}return o=Gb.bind(null,e),a=Pf(a,o),e.callbackPriority=t,e.callbackNode=a,t}return o!==null&&o!==null&&nd(o),e.callbackPriority=2,e.callbackNode=null,2}function Gb(e,t){if(ot!==0&&ot!==5)return e.callbackNode=null,e.callbackPriority=0,null;var a=e.callbackNode;if(Hu()&&e.callbackNode!==a)return null;var o=ne;return o=Au(e,e===Ae?o:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o===0?null:(Tb(e,o,t),Fb(e,ea()),e.callbackNode!=null&&e.callbackNode===a?Gb.bind(null,e):null)}function Kg(e,t){if(Hu())return null;Tb(e,t,!0)}function fI(){SI(function(){(de&6)!==0?Pf(Ty,dI):Hb()})}function bm(){if(Mo===0){var e=wn;e===0&&(e=ki,ki<<=1,(ki&261888)===0&&(ki=256)),Mo=e}return Mo}function Zg(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:Ni(""+e)}function Jg(e,t){var a=t.ownerDocument.createElement("input");return a.name=t.name,a.value=t.value,e.id&&a.setAttribute("form",e.id),t.parentNode.insertBefore(a,t),e=new FormData(e),a.parentNode.removeChild(a),e}function mI(e,t,a,o,r){if(t==="submit"&&a&&a.stateNode===r){var n=Zg((r[Gt]||null).action),s=o.submitter;s&&(t=(t=s[Gt]||null)?Zg(t.formAction):s.getAttribute("formAction"),t!==null&&(n=t,s=null));var l=new Tu("action","action",null,o,r);e.push({event:l,listeners:[{instance:null,listener:function(){if(o.defaultPrevented){if(Mo!==0){var i=s?Jg(r,s):new FormData(r);cf(a,{pending:!0,data:i,method:r.method,action:n},null,i)}}else typeof n=="function"&&(l.preventDefault(),i=s?Jg(r,s):new FormData(r),cf(a,{pending:!0,data:i,method:r.method,action:n},n,i))},currentTarget:r}]})}}for(Di=0;Di<Zd.length;Di++)Pi=Zd[Di],$g=Pi.toLowerCase(),ey=Pi[0].toUpperCase()+Pi.slice(1),wa($g,"on"+ey);var Pi,$g,ey,Di;wa(tv,"onAnimationEnd");wa(av,"onAnimationIteration");wa(ov,"onAnimationStart");wa("dblclick","onDoubleClick");wa("focusin","onFocus");wa("focusout","onBlur");wa(OC,"onTransitionRun");wa(DC,"onTransitionStart");wa(PC,"onTransitionCancel");wa(rv,"onTransitionEnd");Cn("onMouseEnter",["mouseout","mouseover"]);Cn("onMouseLeave",["mouseout","mouseover"]);Cn("onPointerEnter",["pointerout","pointerover"]);Cn("onPointerLeave",["pointerout","pointerover"]);Cr("onChange","change click focusin focusout input keydown keyup selectionchange".split(" "));Cr("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" "));Cr("onBeforeInput",["compositionend","keypress","textInput","paste"]);Cr("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" "));Cr("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" "));Cr("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var rl="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),pI=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(rl));function Vb(e,t){t=(t&4)!==0;for(var a=0;a<e.length;a++){var o=e[a],r=o.event;o=o.listeners;e:{var n=void 0;if(t)for(var s=o.length-1;0<=s;s--){var l=o[s],i=l.instance,u=l.currentTarget;if(l=l.listener,i!==n&&r.isPropagationStopped())break e;n=l,r.currentTarget=u;try{n(r)}catch(c){ou(c)}r.currentTarget=null,n=i}else for(s=0;s<o.length;s++){if(l=o[s],i=l.instance,u=l.currentTarget,l=l.listener,i!==n&&r.isPropagationStopped())break e;n=l,r.currentTarget=u;try{n(r)}catch(c){ou(c)}r.currentTarget=null,n=i}}}}function oe(e,t){var a=t[Gd];a===void 0&&(a=t[Gd]=new Set);var o=e+"__bubble";a.has(o)||(jb(t,e,2,!1),a.add(o))}function Od(e,t,a){var o=0;t&&(o|=4),jb(a,e,o,t)}var Mi="_reactListening"+Math.random().toString(36).slice(2);function km(e){if(!e[Mi]){e[Mi]=!0,_y.forEach(function(a){a!=="selectionchange"&&(pI.has(a)||Od(a,!1,e),Od(a,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[Mi]||(t[Mi]=!0,Od("selectionchange",!1,t))}}function jb(e,t,a,o){switch(rk(t)){case 2:var r=FI;break;case 8:r=GI;break;default:r=Cm}a=r.bind(null,t,a,e),r=void 0,!Wd||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(r=!0),o?r!==void 0?e.addEventListener(t,a,{capture:!0,passive:r}):e.addEventListener(t,a,!0):r!==void 0?e.addEventListener(t,a,{passive:r}):e.addEventListener(t,a,!1)}function Dd(e,t,a,o,r){var n=o;if((t&1)===0&&(t&2)===0&&o!==null)e:for(;;){if(o===null)return;var s=o.tag;if(s===3||s===4){var l=o.stateNode.containerInfo;if(l===r)break;if(s===4)for(s=o.return;s!==null;){var i=s.tag;if((i===3||i===4)&&s.stateNode.containerInfo===r)return;s=s.return}for(;l!==null;){if(s=nn(l),s===null)return;if(i=s.tag,i===5||i===6||i===26||i===27){o=n=s;continue e}l=l.parentNode}}o=o.return}Vy(function(){var u=n,c=Nf(a),f=[];e:{var m=nv.get(e);if(m!==void 0){var p=Tu,x=e;switch(e){case"keypress":if(zi(a)===0)break e;case"keydown":case"keyup":p=uC;break;case"focusin":x="focus",p=cd;break;case"focusout":x="blur",p=cd;break;case"beforeblur":case"afterblur":p=cd;break;case"click":if(a.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":p=lg;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":p=Z0;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":p=fC;break;case tv:case av:case ov:p=eC;break;case rv:p=pC;break;case"scroll":case"scrollend":p=Y0;break;case"wheel":p=gC;break;case"copy":case"cut":case"paste":p=aC;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":p=ug;break;case"toggle":case"beforetoggle":p=vC}var v=(t&4)!==0,y=!v&&(e==="scroll"||e==="scrollend"),d=v?m!==null?m+"Capture":null:m;v=[];for(var h=u,g;h!==null;){var k=h;if(g=k.stateNode,k=k.tag,k!==5&&k!==26&&k!==27||g===null||d===null||(k=Ks(h,d),k!=null&&v.push(nl(h,k,g))),y)break;h=h.return}0<v.length&&(m=new p(m,x,null,a,c),f.push({event:m,listeners:v}))}}if((t&7)===0){e:{if(m=e==="mouseover"||e==="pointerover",p=e==="mouseout"||e==="pointerout",m&&a!==Qd&&(x=a.relatedTarget||a.fromElement)&&(nn(x)||x[Mn]))break e;if((p||m)&&(m=c.window===c?c:(m=c.ownerDocument)?m.defaultView||m.parentWindow:window,p?(x=a.relatedTarget||a.toElement,p=u,x=x?nn(x):null,x!==null&&(y=ul(x),v=x.tag,x!==y||v!==5&&v!==27&&v!==6)&&(x=null)):(p=null,x=u),p!==x)){if(v=lg,k="onMouseLeave",d="onMouseEnter",h="mouse",(e==="pointerout"||e==="pointerover")&&(v=ug,k="onPointerLeave",d="onPointerEnter",h="pointer"),y=p==null?m:Ps(p),g=x==null?m:Ps(x),m=new v(k,h+"leave",p,a,c),m.target=y,m.relatedTarget=g,k=null,nn(c)===u&&(v=new v(d,h+"enter",x,a,c),v.target=g,v.relatedTarget=y,k=v),y=k,p&&x)t:{for(v=hI,d=p,h=x,g=0,k=d;k;k=v(k))g++;k=0;for(var C=h;C;C=v(C))k++;for(;0<g-k;)d=v(d),g--;for(;0<k-g;)h=v(h),k--;for(;g--;){if(d===h||h!==null&&d===h.alternate){v=d;break t}d=v(d),h=v(h)}v=null}else v=null;p!==null&&ty(f,m,p,v,!1),x!==null&&y!==null&&ty(f,y,x,v,!0)}}e:{if(m=u?Ps(u):window,p=m.nodeName&&m.nodeName.toLowerCase(),p==="select"||p==="input"&&m.type==="file")var w=mg;else if(fg(m))if(Ky)w=TC;else{w=wC;var S=IC}else p=m.nodeName,!p||p.toLowerCase()!=="input"||m.type!=="checkbox"&&m.type!=="radio"?u&&qf(u.elementType)&&(w=mg):w=AC;if(w&&(w=w(e,u))){Yy(f,w,a,c);break e}S&&S(e,m,u),e==="focusout"&&u&&m.type==="number"&&u.memoizedProps.value!=null&&Xd(m,"number",m.value)}switch(S=u?Ps(u):window,e){case"focusin":(fg(S)||S.contentEditable==="true")&&(un=S,Yd=u,Ns=null);break;case"focusout":Ns=Yd=un=null;break;case"mousedown":Kd=!0;break;case"contextmenu":case"mouseup":case"dragend":Kd=!1,yg(f,a,c);break;case"selectionchange":if(EC)break;case"keydown":case"keyup":yg(f,a,c)}var L;if(Hf)e:{switch(e){case"compositionstart":var P="onCompositionStart";break e;case"compositionend":P="onCompositionEnd";break e;case"compositionupdate":P="onCompositionUpdate";break e}P=void 0}else ln?Qy(e,a)&&(P="onCompositionEnd"):e==="keydown"&&a.keyCode===229&&(P="onCompositionStart");P&&(Xy&&a.locale!=="ko"&&(ln||P!=="onCompositionStart"?P==="onCompositionEnd"&&ln&&(L=jy()):(Oo=c,Uf="value"in Oo?Oo.value:Oo.textContent,ln=!0)),S=ku(u,P),0<S.length&&(P=new ig(P,e,null,a,c),f.push({event:P,listeners:S}),L?P.data=L:(L=Wy(a),L!==null&&(P.data=L)))),(L=kC?xC(e,a):SC(e,a))&&(P=ku(u,"onBeforeInput"),0<P.length&&(S=new ig("onBeforeInput","beforeinput",null,a,c),f.push({event:S,listeners:P}),S.data=L)),mI(f,e,u,a,c)}Vb(f,t)})}function nl(e,t,a){return{instance:e,listener:t,currentTarget:a}}function ku(e,t){for(var a=t+"Capture",o=[];e!==null;){var r=e,n=r.stateNode;if(r=r.tag,r!==5&&r!==26&&r!==27||n===null||(r=Ks(e,a),r!=null&&o.unshift(nl(e,r,n)),r=Ks(e,t),r!=null&&o.push(nl(e,r,n))),e.tag===3)return o;e=e.return}return[]}function hI(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function ty(e,t,a,o,r){for(var n=t._reactName,s=[];a!==null&&a!==o;){var l=a,i=l.alternate,u=l.stateNode;if(l=l.tag,i!==null&&i===o)break;l!==5&&l!==26&&l!==27||u===null||(i=u,r?(u=Ks(a,n),u!=null&&s.unshift(nl(a,u,i))):r||(u=Ks(a,n),u!=null&&s.push(nl(a,u,i)))),a=a.return}s.length!==0&&e.push({event:t,listeners:s})}var gI=/\r\n?/g,yI=/\u0000|\uFFFD/g;function ay(e){return(typeof e=="string"?e:""+e).replace(gI,`
`).replace(yI,"")}function Xb(e,t){return t=ay(t),ay(e)===t}function be(e,t,a,o,r,n){switch(a){case"children":typeof o=="string"?t==="body"||t==="textarea"&&o===""||In(e,o):(typeof o=="number"||typeof o=="bigint")&&t!=="body"&&In(e,""+o);break;case"className":Li(e,"class",o);break;case"tabIndex":Li(e,"tabindex",o);break;case"dir":case"role":case"viewBox":case"width":case"height":Li(e,a,o);break;case"style":Gy(e,o,n);break;case"data":if(t!=="object"){Li(e,"data",o);break}case"src":case"href":if(o===""&&(t!=="a"||a!=="href")){e.removeAttribute(a);break}if(o==null||typeof o=="function"||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=Ni(""+o),e.setAttribute(a,o);break;case"action":case"formAction":if(typeof o=="function"){e.setAttribute(a,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof n=="function"&&(a==="formAction"?(t!=="input"&&be(e,t,"name",r.name,r,null),be(e,t,"formEncType",r.formEncType,r,null),be(e,t,"formMethod",r.formMethod,r,null),be(e,t,"formTarget",r.formTarget,r,null)):(be(e,t,"encType",r.encType,r,null),be(e,t,"method",r.method,r,null),be(e,t,"target",r.target,r,null)));if(o==null||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=Ni(""+o),e.setAttribute(a,o);break;case"onClick":o!=null&&(e.onclick=no);break;case"onScroll":o!=null&&oe("scroll",e);break;case"onScrollEnd":o!=null&&oe("scrollend",e);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(I(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(I(60));e.innerHTML=a}}break;case"multiple":e.multiple=o&&typeof o!="function"&&typeof o!="symbol";break;case"muted":e.muted=o&&typeof o!="function"&&typeof o!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(o==null||typeof o=="function"||typeof o=="boolean"||typeof o=="symbol"){e.removeAttribute("xlink:href");break}a=Ni(""+o),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",a);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""+o):e.removeAttribute(a);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":o&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""):e.removeAttribute(a);break;case"capture":case"download":o===!0?e.setAttribute(a,""):o!==!1&&o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,o):e.removeAttribute(a);break;case"cols":case"rows":case"size":case"span":o!=null&&typeof o!="function"&&typeof o!="symbol"&&!isNaN(o)&&1<=o?e.setAttribute(a,o):e.removeAttribute(a);break;case"rowSpan":case"start":o==null||typeof o=="function"||typeof o=="symbol"||isNaN(o)?e.removeAttribute(a):e.setAttribute(a,o);break;case"popover":oe("beforetoggle",e),oe("toggle",e),qi(e,"popover",o);break;case"xlinkActuate":Za(e,"http://www.w3.org/1999/xlink","xlink:actuate",o);break;case"xlinkArcrole":Za(e,"http://www.w3.org/1999/xlink","xlink:arcrole",o);break;case"xlinkRole":Za(e,"http://www.w3.org/1999/xlink","xlink:role",o);break;case"xlinkShow":Za(e,"http://www.w3.org/1999/xlink","xlink:show",o);break;case"xlinkTitle":Za(e,"http://www.w3.org/1999/xlink","xlink:title",o);break;case"xlinkType":Za(e,"http://www.w3.org/1999/xlink","xlink:type",o);break;case"xmlBase":Za(e,"http://www.w3.org/XML/1998/namespace","xml:base",o);break;case"xmlLang":Za(e,"http://www.w3.org/XML/1998/namespace","xml:lang",o);break;case"xmlSpace":Za(e,"http://www.w3.org/XML/1998/namespace","xml:space",o);break;case"is":qi(e,"is",o);break;case"innerText":case"textContent":break;default:(!(2<a.length)||a[0]!=="o"&&a[0]!=="O"||a[1]!=="n"&&a[1]!=="N")&&(a=Q0.get(a)||a,qi(e,a,o))}}function xf(e,t,a,o,r,n){switch(a){case"style":Gy(e,o,n);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(I(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(I(60));e.innerHTML=a}}break;case"children":typeof o=="string"?In(e,o):(typeof o=="number"||typeof o=="bigint")&&In(e,""+o);break;case"onScroll":o!=null&&oe("scroll",e);break;case"onScrollEnd":o!=null&&oe("scrollend",e);break;case"onClick":o!=null&&(e.onclick=no);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!qy.hasOwnProperty(a))e:{if(a[0]==="o"&&a[1]==="n"&&(r=a.endsWith("Capture"),t=a.slice(2,r?a.length-7:void 0),n=e[Gt]||null,n=n!=null?n[a]:null,typeof n=="function"&&e.removeEventListener(t,n,r),typeof o=="function")){typeof n!="function"&&n!==null&&(a in e?e[a]=null:e.hasAttribute(a)&&e.removeAttribute(a)),e.addEventListener(t,o,r);break e}a in e?e[a]=o:o===!0?e.setAttribute(a,""):qi(e,a,o)}}}function St(e,t,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":oe("error",e),oe("load",e);var o=!1,r=!1,n;for(n in a)if(a.hasOwnProperty(n)){var s=a[n];if(s!=null)switch(n){case"src":o=!0;break;case"srcSet":r=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(I(137,t));default:be(e,t,n,s,a,null)}}r&&be(e,t,"srcSet",a.srcSet,a,null),o&&be(e,t,"src",a.src,a,null);return;case"input":oe("invalid",e);var l=n=s=r=null,i=null,u=null;for(o in a)if(a.hasOwnProperty(o)){var c=a[o];if(c!=null)switch(o){case"name":r=c;break;case"type":s=c;break;case"checked":i=c;break;case"defaultChecked":u=c;break;case"value":n=c;break;case"defaultValue":l=c;break;case"children":case"dangerouslySetInnerHTML":if(c!=null)throw Error(I(137,t));break;default:be(e,t,o,c,a,null)}}zy(e,n,l,i,u,s,r,!1);return;case"select":oe("invalid",e),o=s=n=null;for(r in a)if(a.hasOwnProperty(r)&&(l=a[r],l!=null))switch(r){case"value":n=l;break;case"defaultValue":s=l;break;case"multiple":o=l;default:be(e,t,r,l,a,null)}t=n,a=s,e.multiple=!!o,t!=null?yn(e,!!o,t,!1):a!=null&&yn(e,!!o,a,!0);return;case"textarea":oe("invalid",e),n=r=o=null;for(s in a)if(a.hasOwnProperty(s)&&(l=a[s],l!=null))switch(s){case"value":o=l;break;case"defaultValue":r=l;break;case"children":n=l;break;case"dangerouslySetInnerHTML":if(l!=null)throw Error(I(91));break;default:be(e,t,s,l,a,null)}Fy(e,o,r,n);return;case"option":for(i in a)if(a.hasOwnProperty(i)&&(o=a[i],o!=null))switch(i){case"selected":e.selected=o&&typeof o!="function"&&typeof o!="symbol";break;default:be(e,t,i,o,a,null)}return;case"dialog":oe("beforetoggle",e),oe("toggle",e),oe("cancel",e),oe("close",e);break;case"iframe":case"object":oe("load",e);break;case"video":case"audio":for(o=0;o<rl.length;o++)oe(rl[o],e);break;case"image":oe("error",e),oe("load",e);break;case"details":oe("toggle",e);break;case"embed":case"source":case"link":oe("error",e),oe("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(u in a)if(a.hasOwnProperty(u)&&(o=a[u],o!=null))switch(u){case"children":case"dangerouslySetInnerHTML":throw Error(I(137,t));default:be(e,t,u,o,a,null)}return;default:if(qf(t)){for(c in a)a.hasOwnProperty(c)&&(o=a[c],o!==void 0&&xf(e,t,c,o,a,void 0));return}}for(l in a)a.hasOwnProperty(l)&&(o=a[l],o!=null&&be(e,t,l,o,a,null))}function vI(e,t,a,o){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var r=null,n=null,s=null,l=null,i=null,u=null,c=null;for(p in a){var f=a[p];if(a.hasOwnProperty(p)&&f!=null)switch(p){case"checked":break;case"value":break;case"defaultValue":i=f;default:o.hasOwnProperty(p)||be(e,t,p,null,o,f)}}for(var m in o){var p=o[m];if(f=a[m],o.hasOwnProperty(m)&&(p!=null||f!=null))switch(m){case"type":n=p;break;case"name":r=p;break;case"checked":u=p;break;case"defaultChecked":c=p;break;case"value":s=p;break;case"defaultValue":l=p;break;case"children":case"dangerouslySetInnerHTML":if(p!=null)throw Error(I(137,t));break;default:p!==f&&be(e,t,m,p,o,f)}}jd(e,s,l,i,u,c,n,r);return;case"select":p=s=l=m=null;for(n in a)if(i=a[n],a.hasOwnProperty(n)&&i!=null)switch(n){case"value":break;case"multiple":p=i;default:o.hasOwnProperty(n)||be(e,t,n,null,o,i)}for(r in o)if(n=o[r],i=a[r],o.hasOwnProperty(r)&&(n!=null||i!=null))switch(r){case"value":m=n;break;case"defaultValue":l=n;break;case"multiple":s=n;default:n!==i&&be(e,t,r,n,o,i)}t=l,a=s,o=p,m!=null?yn(e,!!a,m,!1):!!o!=!!a&&(t!=null?yn(e,!!a,t,!0):yn(e,!!a,a?[]:"",!1));return;case"textarea":p=m=null;for(l in a)if(r=a[l],a.hasOwnProperty(l)&&r!=null&&!o.hasOwnProperty(l))switch(l){case"value":break;case"children":break;default:be(e,t,l,null,o,r)}for(s in o)if(r=o[s],n=a[s],o.hasOwnProperty(s)&&(r!=null||n!=null))switch(s){case"value":m=r;break;case"defaultValue":p=r;break;case"children":break;case"dangerouslySetInnerHTML":if(r!=null)throw Error(I(91));break;default:r!==n&&be(e,t,s,r,o,n)}Hy(e,m,p);return;case"option":for(var x in a)if(m=a[x],a.hasOwnProperty(x)&&m!=null&&!o.hasOwnProperty(x))switch(x){case"selected":e.selected=!1;break;default:be(e,t,x,null,o,m)}for(i in o)if(m=o[i],p=a[i],o.hasOwnProperty(i)&&m!==p&&(m!=null||p!=null))switch(i){case"selected":e.selected=m&&typeof m!="function"&&typeof m!="symbol";break;default:be(e,t,i,m,o,p)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var v in a)m=a[v],a.hasOwnProperty(v)&&m!=null&&!o.hasOwnProperty(v)&&be(e,t,v,null,o,m);for(u in o)if(m=o[u],p=a[u],o.hasOwnProperty(u)&&m!==p&&(m!=null||p!=null))switch(u){case"children":case"dangerouslySetInnerHTML":if(m!=null)throw Error(I(137,t));break;default:be(e,t,u,m,o,p)}return;default:if(qf(t)){for(var y in a)m=a[y],a.hasOwnProperty(y)&&m!==void 0&&!o.hasOwnProperty(y)&&xf(e,t,y,void 0,o,m);for(c in o)m=o[c],p=a[c],!o.hasOwnProperty(c)||m===p||m===void 0&&p===void 0||xf(e,t,c,m,o,p);return}}for(var d in a)m=a[d],a.hasOwnProperty(d)&&m!=null&&!o.hasOwnProperty(d)&&be(e,t,d,null,o,m);for(f in o)m=o[f],p=a[f],!o.hasOwnProperty(f)||m===p||m==null&&p==null||be(e,t,f,m,o,p)}function oy(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function bI(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,a=performance.getEntriesByType("resource"),o=0;o<a.length;o++){var r=a[o],n=r.transferSize,s=r.initiatorType,l=r.duration;if(n&&l&&oy(s)){for(s=0,l=r.responseEnd,o+=1;o<a.length;o++){var i=a[o],u=i.startTime;if(u>l)break;var c=i.transferSize,f=i.initiatorType;c&&oy(f)&&(i=i.responseEnd,s+=c*(i<l?1:(l-u)/(i-u)))}if(--o,t+=8*(n+s)/(r.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var Sf=null,Lf=null;function xu(e){return e.nodeType===9?e:e.ownerDocument}function ry(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Qb(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Cf(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var Pd=null;function kI(){var e=window.event;return e&&e.type==="popstate"?e===Pd?!1:(Pd=e,!0):(Pd=null,!1)}var Wb=typeof setTimeout=="function"?setTimeout:void 0,xI=typeof clearTimeout=="function"?clearTimeout:void 0,ny=typeof Promise=="function"?Promise:void 0,SI=typeof queueMicrotask=="function"?queueMicrotask:typeof ny<"u"?function(e){return ny.resolve(null).then(e).catch(LI)}:Wb;function LI(e){setTimeout(function(){throw e})}function Yo(e){return e==="head"}function sy(e,t){var a=t,o=0;do{var r=a.nextSibling;if(e.removeChild(a),r&&r.nodeType===8)if(a=r.data,a==="/$"||a==="/&"){if(o===0){e.removeChild(r),Pn(t);return}o--}else if(a==="$"||a==="$?"||a==="$~"||a==="$!"||a==="&")o++;else if(a==="html")Ws(e.ownerDocument.documentElement);else if(a==="head"){a=e.ownerDocument.head,Ws(a);for(var n=a.firstChild;n;){var s=n.nextSibling,l=n.nodeName;n[ml]||l==="SCRIPT"||l==="STYLE"||l==="LINK"&&n.rel.toLowerCase()==="stylesheet"||a.removeChild(n),n=s}}else a==="body"&&Ws(e.ownerDocument.body);a=r}while(a);Pn(t)}function ly(e,t){var a=e;e=0;do{var o=a.nextSibling;if(a.nodeType===1?t?(a._stashedDisplay=a.style.display,a.style.display="none"):(a.style.display=a._stashedDisplay||"",a.getAttribute("style")===""&&a.removeAttribute("style")):a.nodeType===3&&(t?(a._stashedText=a.nodeValue,a.nodeValue=""):a.nodeValue=a._stashedText||""),o&&o.nodeType===8)if(a=o.data,a==="/$"){if(e===0)break;e--}else a!=="$"&&a!=="$?"&&a!=="$~"&&a!=="$!"||e++;a=o}while(a)}function If(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var a=t;switch(t=t.nextSibling,a.nodeName){case"HTML":case"HEAD":case"BODY":If(a),_f(a);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(a.rel.toLowerCase()==="stylesheet")continue}e.removeChild(a)}}function CI(e,t,a,o){for(;e.nodeType===1;){var r=a;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!o&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(o){if(!e[ml])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(n=e.getAttribute("rel"),n==="stylesheet"&&e.hasAttribute("data-precedence"))break;if(n!==r.rel||e.getAttribute("href")!==(r.href==null||r.href===""?null:r.href)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin)||e.getAttribute("title")!==(r.title==null?null:r.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(n=e.getAttribute("src"),(n!==(r.src==null?null:r.src)||e.getAttribute("type")!==(r.type==null?null:r.type)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin))&&n&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var n=r.name==null?null:""+r.name;if(r.type==="hidden"&&e.getAttribute("name")===n)return e}else return e;if(e=ya(e.nextSibling),e===null)break}return null}function II(e,t,a){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!a||(e=ya(e.nextSibling),e===null))return null;return e}function Yb(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=ya(e.nextSibling),e===null))return null;return e}function wf(e){return e.data==="$?"||e.data==="$~"}function Af(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function wI(e,t){var a=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||a.readyState!=="loading")t();else{var o=function(){t(),a.removeEventListener("DOMContentLoaded",o)};a.addEventListener("DOMContentLoaded",o),e._reactRetry=o}}function ya(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var Tf=null;function iy(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="/$"||a==="/&"){if(t===0)return ya(e.nextSibling);t--}else a!=="$"&&a!=="$!"&&a!=="$?"&&a!=="$~"&&a!=="&"||t++}e=e.nextSibling}return null}function uy(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="$"||a==="$!"||a==="$?"||a==="$~"||a==="&"){if(t===0)return e;t--}else a!=="/$"&&a!=="/&"||t++}e=e.previousSibling}return null}function Kb(e,t,a){switch(t=xu(a),e){case"html":if(e=t.documentElement,!e)throw Error(I(452));return e;case"head":if(e=t.head,!e)throw Error(I(453));return e;case"body":if(e=t.body,!e)throw Error(I(454));return e;default:throw Error(I(451))}}function Ws(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);_f(e)}var va=new Map,cy=new Set;function Su(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var go=fe.d;fe.d={f:AI,r:TI,D:RI,C:EI,L:OI,m:DI,X:MI,S:PI,M:BI};function AI(){var e=go.f(),t=Uu();return e||t}function TI(e){var t=Bn(e);t!==null&&t.tag===5&&t.type==="form"?Gv(t):go.r(e)}var Un=typeof document>"u"?null:document;function Zb(e,t,a){var o=Un;if(o&&typeof t=="string"&&t){var r=ma(t);r='link[rel="'+e+'"][href="'+r+'"]',typeof a=="string"&&(r+='[crossorigin="'+a+'"]'),cy.has(r)||(cy.add(r),e={rel:e,crossOrigin:a,href:t},o.querySelector(r)===null&&(t=o.createElement("link"),St(t,"link",e),pt(t),o.head.appendChild(t)))}}function RI(e){go.D(e),Zb("dns-prefetch",e,null)}function EI(e,t){go.C(e,t),Zb("preconnect",e,t)}function OI(e,t,a){go.L(e,t,a);var o=Un;if(o&&e&&t){var r='link[rel="preload"][as="'+ma(t)+'"]';t==="image"&&a&&a.imageSrcSet?(r+='[imagesrcset="'+ma(a.imageSrcSet)+'"]',typeof a.imageSizes=="string"&&(r+='[imagesizes="'+ma(a.imageSizes)+'"]')):r+='[href="'+ma(e)+'"]';var n=r;switch(t){case"style":n=Dn(e);break;case"script":n=zn(e)}va.has(n)||(e=_e({rel:"preload",href:t==="image"&&a&&a.imageSrcSet?void 0:e,as:t},a),va.set(n,e),o.querySelector(r)!==null||t==="style"&&o.querySelector(bl(n))||t==="script"&&o.querySelector(kl(n))||(t=o.createElement("link"),St(t,"link",e),pt(t),o.head.appendChild(t)))}}function DI(e,t){go.m(e,t);var a=Un;if(a&&e){var o=t&&typeof t.as=="string"?t.as:"script",r='link[rel="modulepreload"][as="'+ma(o)+'"][href="'+ma(e)+'"]',n=r;switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":n=zn(e)}if(!va.has(n)&&(e=_e({rel:"modulepreload",href:e},t),va.set(n,e),a.querySelector(r)===null)){switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(a.querySelector(kl(n)))return}o=a.createElement("link"),St(o,"link",e),pt(o),a.head.appendChild(o)}}}function PI(e,t,a){go.S(e,t,a);var o=Un;if(o&&e){var r=gn(o).hoistableStyles,n=Dn(e);t=t||"default";var s=r.get(n);if(!s){var l={loading:0,preload:null};if(s=o.querySelector(bl(n)))l.loading=5;else{e=_e({rel:"stylesheet",href:e,"data-precedence":t},a),(a=va.get(n))&&xm(e,a);var i=s=o.createElement("link");pt(i),St(i,"link",e),i._p=new Promise(function(u,c){i.onload=u,i.onerror=c}),i.addEventListener("load",function(){l.loading|=1}),i.addEventListener("error",function(){l.loading|=2}),l.loading|=4,Wi(s,t,o)}s={type:"stylesheet",instance:s,count:1,state:l},r.set(n,s)}}}function MI(e,t){go.X(e,t);var a=Un;if(a&&e){var o=gn(a).hoistableScripts,r=zn(e),n=o.get(r);n||(n=a.querySelector(kl(r)),n||(e=_e({src:e,async:!0},t),(t=va.get(r))&&Sm(e,t),n=a.createElement("script"),pt(n),St(n,"link",e),a.head.appendChild(n)),n={type:"script",instance:n,count:1,state:null},o.set(r,n))}}function BI(e,t){go.M(e,t);var a=Un;if(a&&e){var o=gn(a).hoistableScripts,r=zn(e),n=o.get(r);n||(n=a.querySelector(kl(r)),n||(e=_e({src:e,async:!0,type:"module"},t),(t=va.get(r))&&Sm(e,t),n=a.createElement("script"),pt(n),St(n,"link",e),a.head.appendChild(n)),n={type:"script",instance:n,count:1,state:null},o.set(r,n))}}function dy(e,t,a,o){var r=(r=Bo.current)?Su(r):null;if(!r)throw Error(I(446));switch(e){case"meta":case"title":return null;case"style":return typeof a.precedence=="string"&&typeof a.href=="string"?(t=Dn(a.href),a=gn(r).hoistableStyles,o=a.get(t),o||(o={type:"style",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};case"link":if(a.rel==="stylesheet"&&typeof a.href=="string"&&typeof a.precedence=="string"){e=Dn(a.href);var n=gn(r).hoistableStyles,s=n.get(e);if(s||(r=r.ownerDocument||r,s={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},n.set(e,s),(n=r.querySelector(bl(e)))&&!n._p&&(s.instance=n,s.state.loading=5),va.has(e)||(a={rel:"preload",as:"style",href:a.href,crossOrigin:a.crossOrigin,integrity:a.integrity,media:a.media,hrefLang:a.hrefLang,referrerPolicy:a.referrerPolicy},va.set(e,a),n||_I(r,e,a,s.state))),t&&o===null)throw Error(I(528,""));return s}if(t&&o!==null)throw Error(I(529,""));return null;case"script":return t=a.async,a=a.src,typeof a=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=zn(a),a=gn(r).hoistableScripts,o=a.get(t),o||(o={type:"script",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};default:throw Error(I(444,e))}}function Dn(e){return'href="'+ma(e)+'"'}function bl(e){return'link[rel="stylesheet"]['+e+"]"}function Jb(e){return _e({},e,{"data-precedence":e.precedence,precedence:null})}function _I(e,t,a,o){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?o.loading=1:(t=e.createElement("link"),o.preload=t,t.addEventListener("load",function(){return o.loading|=1}),t.addEventListener("error",function(){return o.loading|=2}),St(t,"link",a),pt(t),e.head.appendChild(t))}function zn(e){return'[src="'+ma(e)+'"]'}function kl(e){return"script[async]"+e}function fy(e,t,a){if(t.count++,t.instance===null)switch(t.type){case"style":var o=e.querySelector('style[data-href~="'+ma(a.href)+'"]');if(o)return t.instance=o,pt(o),o;var r=_e({},a,{"data-href":a.href,"data-precedence":a.precedence,href:null,precedence:null});return o=(e.ownerDocument||e).createElement("style"),pt(o),St(o,"style",r),Wi(o,a.precedence,e),t.instance=o;case"stylesheet":r=Dn(a.href);var n=e.querySelector(bl(r));if(n)return t.state.loading|=4,t.instance=n,pt(n),n;o=Jb(a),(r=va.get(r))&&xm(o,r),n=(e.ownerDocument||e).createElement("link"),pt(n);var s=n;return s._p=new Promise(function(l,i){s.onload=l,s.onerror=i}),St(n,"link",o),t.state.loading|=4,Wi(n,a.precedence,e),t.instance=n;case"script":return n=zn(a.src),(r=e.querySelector(kl(n)))?(t.instance=r,pt(r),r):(o=a,(r=va.get(n))&&(o=_e({},a),Sm(o,r)),e=e.ownerDocument||e,r=e.createElement("script"),pt(r),St(r,"link",o),e.head.appendChild(r),t.instance=r);case"void":return null;default:throw Error(I(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(o=t.instance,t.state.loading|=4,Wi(o,a.precedence,e));return t.instance}function Wi(e,t,a){for(var o=a.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),r=o.length?o[o.length-1]:null,n=r,s=0;s<o.length;s++){var l=o[s];if(l.dataset.precedence===t)n=l;else if(n!==r)break}n?n.parentNode.insertBefore(e,n.nextSibling):(t=a.nodeType===9?a.head:a,t.insertBefore(e,t.firstChild))}function xm(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function Sm(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var Yi=null;function my(e,t,a){if(Yi===null){var o=new Map,r=Yi=new Map;r.set(a,o)}else r=Yi,o=r.get(a),o||(o=new Map,r.set(a,o));if(o.has(e))return o;for(o.set(e,null),a=a.getElementsByTagName(e),r=0;r<a.length;r++){var n=a[r];if(!(n[ml]||n[bt]||e==="link"&&n.getAttribute("rel")==="stylesheet")&&n.namespaceURI!=="http://www.w3.org/2000/svg"){var s=n.getAttribute(t)||"";s=e+s;var l=o.get(s);l?l.push(n):o.set(s,[n])}}return o}function py(e,t,a){e=e.ownerDocument||e,e.head.insertBefore(a,t==="title"?e.querySelector("head > title"):null)}function qI(e,t,a){if(a===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function $b(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function NI(e,t,a,o){if(a.type==="stylesheet"&&(typeof o.media!="string"||matchMedia(o.media).matches!==!1)&&(a.state.loading&4)===0){if(a.instance===null){var r=Dn(o.href),n=t.querySelector(bl(r));if(n){t=n._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Lu.bind(e),t.then(e,e)),a.state.loading|=4,a.instance=n,pt(n);return}n=t.ownerDocument||t,o=Jb(o),(r=va.get(r))&&xm(o,r),n=n.createElement("link"),pt(n);var s=n;s._p=new Promise(function(l,i){s.onload=l,s.onerror=i}),St(n,"link",o),a.instance=n}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(a,t),(t=a.state.preload)&&(a.state.loading&3)===0&&(e.count++,a=Lu.bind(e),t.addEventListener("load",a),t.addEventListener("error",a))}}var Md=0;function UI(e,t){return e.stylesheets&&e.count===0&&Ki(e,e.stylesheets),0<e.count||0<e.imgCount?function(a){var o=setTimeout(function(){if(e.stylesheets&&Ki(e,e.stylesheets),e.unsuspend){var n=e.unsuspend;e.unsuspend=null,n()}},6e4+t);0<e.imgBytes&&Md===0&&(Md=62500*bI());var r=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&Ki(e,e.stylesheets),e.unsuspend)){var n=e.unsuspend;e.unsuspend=null,n()}},(e.imgBytes>Md?50:800)+t);return e.unsuspend=a,function(){e.unsuspend=null,clearTimeout(o),clearTimeout(r)}}:null}function Lu(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)Ki(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Cu=null;function Ki(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Cu=new Map,t.forEach(zI,e),Cu=null,Lu.call(e))}function zI(e,t){if(!(t.state.loading&4)){var a=Cu.get(e);if(a)var o=a.get(null);else{a=new Map,Cu.set(e,a);for(var r=e.querySelectorAll("link[data-precedence],style[data-precedence]"),n=0;n<r.length;n++){var s=r[n];(s.nodeName==="LINK"||s.getAttribute("media")!=="not all")&&(a.set(s.dataset.precedence,s),o=s)}o&&a.set(null,o)}r=t.instance,s=r.getAttribute("data-precedence"),n=a.get(s)||o,n===o&&a.set(null,r),a.set(s,r),this.count++,o=Lu.bind(this),r.addEventListener("load",o),r.addEventListener("error",o),n?n.parentNode.insertBefore(r,n.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(r,e.firstChild)),t.state.loading|=4}}var sl={$$typeof:ro,Provider:null,Consumer:null,_currentValue:pr,_currentValue2:pr,_threadCount:0};function HI(e,t,a,o,r,n,s,l,i){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=sd(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=sd(0),this.hiddenUpdates=sd(null),this.identifierPrefix=o,this.onUncaughtError=r,this.onCaughtError=n,this.onRecoverableError=s,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=i,this.incompleteTransitions=new Map}function ek(e,t,a,o,r,n,s,l,i,u,c,f){return e=new HI(e,t,a,s,i,u,c,f,l),t=1,n===!0&&(t|=24),n=Jt(3,null,null,t),e.current=n,n.stateNode=e,t=Wf(),t.refCount++,e.pooledCache=t,t.refCount++,n.memoizedState={element:o,isDehydrated:a,cache:t},Zf(n),e}function tk(e){return e?(e=fn,e):fn}function ak(e,t,a,o,r,n){r=tk(r),o.context===null?o.context=r:o.pendingContext=r,o=qo(t),o.payload={element:a},n=n===void 0?null:n,n!==null&&(o.callback=n),a=No(e,o,t),a!==null&&(Ft(a,e,t),zs(a,e,t))}function hy(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var a=e.retryLane;e.retryLane=a!==0&&a<t?a:t}}function Lm(e,t){hy(e,t),(e=e.alternate)&&hy(e,t)}function ok(e){if(e.tag===13||e.tag===31){var t=Ar(e,67108864);t!==null&&Ft(t,e,67108864),Lm(e,67108864)}}function gy(e){if(e.tag===13||e.tag===31){var t=oa();t=Mf(t);var a=Ar(e,t);a!==null&&Ft(a,e,t),Lm(e,t)}}var Iu=!0;function FI(e,t,a,o){var r=V.T;V.T=null;var n=fe.p;try{fe.p=2,Cm(e,t,a,o)}finally{fe.p=n,V.T=r}}function GI(e,t,a,o){var r=V.T;V.T=null;var n=fe.p;try{fe.p=8,Cm(e,t,a,o)}finally{fe.p=n,V.T=r}}function Cm(e,t,a,o){if(Iu){var r=Rf(o);if(r===null)Dd(e,t,o,wu,a),yy(e,o);else if(jI(r,e,t,a,o))o.stopPropagation();else if(yy(e,o),t&4&&-1<VI.indexOf(e)){for(;r!==null;){var n=Bn(r);if(n!==null)switch(n.tag){case 3:if(n=n.stateNode,n.current.memoizedState.isDehydrated){var s=dr(n.pendingLanes);if(s!==0){var l=n;for(l.pendingLanes|=2,l.entangledLanes|=2;s;){var i=1<<31-aa(s);l.entanglements[1]|=i,s&=~i}Fa(n),(de&6)===0&&(hu=ea()+500,vl(0,!1))}}break;case 31:case 13:l=Ar(n,2),l!==null&&Ft(l,n,2),Uu(),Lm(n,2)}if(n=Rf(o),n===null&&Dd(e,t,o,wu,a),n===r)break;r=n}r!==null&&o.stopPropagation()}else Dd(e,t,o,null,a)}}function Rf(e){return e=Nf(e),Im(e)}var wu=null;function Im(e){if(wu=null,e=nn(e),e!==null){var t=ul(e);if(t===null)e=null;else{var a=t.tag;if(a===13){if(e=Ly(t),e!==null)return e;e=null}else if(a===31){if(e=Cy(t),e!==null)return e;e=null}else if(a===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return wu=e,null}function rk(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(O0()){case Ty:return 2;case Ry:return 8;case tu:case D0:return 32;case Ey:return 268435456;default:return 32}default:return 32}}var Ef=!1,Ho=null,Fo=null,Go=null,ll=new Map,il=new Map,Ro=[],VI="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function yy(e,t){switch(e){case"focusin":case"focusout":Ho=null;break;case"dragenter":case"dragleave":Fo=null;break;case"mouseover":case"mouseout":Go=null;break;case"pointerover":case"pointerout":ll.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":il.delete(t.pointerId)}}function Rs(e,t,a,o,r,n){return e===null||e.nativeEvent!==n?(e={blockedOn:t,domEventName:a,eventSystemFlags:o,nativeEvent:n,targetContainers:[r]},t!==null&&(t=Bn(t),t!==null&&ok(t)),e):(e.eventSystemFlags|=o,t=e.targetContainers,r!==null&&t.indexOf(r)===-1&&t.push(r),e)}function jI(e,t,a,o,r){switch(t){case"focusin":return Ho=Rs(Ho,e,t,a,o,r),!0;case"dragenter":return Fo=Rs(Fo,e,t,a,o,r),!0;case"mouseover":return Go=Rs(Go,e,t,a,o,r),!0;case"pointerover":var n=r.pointerId;return ll.set(n,Rs(ll.get(n)||null,e,t,a,o,r)),!0;case"gotpointercapture":return n=r.pointerId,il.set(n,Rs(il.get(n)||null,e,t,a,o,r)),!0}return!1}function nk(e){var t=nn(e.target);if(t!==null){var a=ul(t);if(a!==null){if(t=a.tag,t===13){if(t=Ly(a),t!==null){e.blockedOn=t,eg(e.priority,function(){gy(a)});return}}else if(t===31){if(t=Cy(a),t!==null){e.blockedOn=t,eg(e.priority,function(){gy(a)});return}}else if(t===3&&a.stateNode.current.memoizedState.isDehydrated){e.blockedOn=a.tag===3?a.stateNode.containerInfo:null;return}}}e.blockedOn=null}function Zi(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var a=Rf(e.nativeEvent);if(a===null){a=e.nativeEvent;var o=new a.constructor(a.type,a);Qd=o,a.target.dispatchEvent(o),Qd=null}else return t=Bn(a),t!==null&&ok(t),e.blockedOn=a,!1;t.shift()}return!0}function vy(e,t,a){Zi(e)&&a.delete(t)}function XI(){Ef=!1,Ho!==null&&Zi(Ho)&&(Ho=null),Fo!==null&&Zi(Fo)&&(Fo=null),Go!==null&&Zi(Go)&&(Go=null),ll.forEach(vy),il.forEach(vy)}function Bi(e,t){e.blockedOn===t&&(e.blockedOn=null,Ef||(Ef=!0,rt.unstable_scheduleCallback(rt.unstable_NormalPriority,XI)))}var _i=null;function by(e){_i!==e&&(_i=e,rt.unstable_scheduleCallback(rt.unstable_NormalPriority,function(){_i===e&&(_i=null);for(var t=0;t<e.length;t+=3){var a=e[t],o=e[t+1],r=e[t+2];if(typeof o!="function"){if(Im(o||a)===null)continue;break}var n=Bn(a);n!==null&&(e.splice(t,3),t-=3,cf(n,{pending:!0,data:r,method:a.method,action:o},o,r))}}))}function Pn(e){function t(i){return Bi(i,e)}Ho!==null&&Bi(Ho,e),Fo!==null&&Bi(Fo,e),Go!==null&&Bi(Go,e),ll.forEach(t),il.forEach(t);for(var a=0;a<Ro.length;a++){var o=Ro[a];o.blockedOn===e&&(o.blockedOn=null)}for(;0<Ro.length&&(a=Ro[0],a.blockedOn===null);)nk(a),a.blockedOn===null&&Ro.shift();if(a=(e.ownerDocument||e).$$reactFormReplay,a!=null)for(o=0;o<a.length;o+=3){var r=a[o],n=a[o+1],s=r[Gt]||null;if(typeof n=="function")s||by(a);else if(s){var l=null;if(n&&n.hasAttribute("formAction")){if(r=n,s=n[Gt]||null)l=s.formAction;else if(Im(r)!==null)continue}else l=s.action;typeof l=="function"?a[o+1]=l:(a.splice(o,3),o-=3),by(a)}}}function sk(){function e(n){n.canIntercept&&n.info==="react-transition"&&n.intercept({handler:function(){return new Promise(function(s){return r=s})},focusReset:"manual",scroll:"manual"})}function t(){r!==null&&(r(),r=null),o||setTimeout(a,20)}function a(){if(!o&&!navigation.transition){var n=navigation.currentEntry;n&&n.url!=null&&navigation.navigate(n.url,{state:n.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var o=!1,r=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(a,100),function(){o=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),r!==null&&(r(),r=null)}}}function wm(e){this._internalRoot=e}Fu.prototype.render=wm.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(I(409));var a=t.current,o=oa();ak(a,o,e,t,null,null)};Fu.prototype.unmount=wm.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;ak(e.current,2,null,e,null,null),Uu(),t[Mn]=null}};function Fu(e){this._internalRoot=e}Fu.prototype.unstable_scheduleHydration=function(e){if(e){var t=By();e={blockedOn:null,target:e,priority:t};for(var a=0;a<Ro.length&&t!==0&&t<Ro[a].priority;a++);Ro.splice(a,0,e),a===0&&nk(e)}};var ky=xy.version;if(ky!=="19.2.4")throw Error(I(527,ky,"19.2.4"));fe.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(I(188)):(e=Object.keys(e).join(","),Error(I(268,e)));return e=C0(t),e=e!==null?Iy(e):null,e=e===null?null:e.stateNode,e};var QI={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:V,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Es=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Es.isDisabled&&Es.supportsFiber))try{cl=Es.inject(QI),ta=Es}catch{}var Es;Gu.createRoot=function(e,t){if(!Sy(e))throw Error(I(299));var a=!1,o="",r=Zv,n=Jv,s=$v;return t!=null&&(t.unstable_strictMode===!0&&(a=!0),t.identifierPrefix!==void 0&&(o=t.identifierPrefix),t.onUncaughtError!==void 0&&(r=t.onUncaughtError),t.onCaughtError!==void 0&&(n=t.onCaughtError),t.onRecoverableError!==void 0&&(s=t.onRecoverableError)),t=ek(e,1,!1,null,null,a,o,null,r,n,s,sk),e[Mn]=t.current,km(e),new wm(t)};Gu.hydrateRoot=function(e,t,a){if(!Sy(e))throw Error(I(299));var o=!1,r="",n=Zv,s=Jv,l=$v,i=null;return a!=null&&(a.unstable_strictMode===!0&&(o=!0),a.identifierPrefix!==void 0&&(r=a.identifierPrefix),a.onUncaughtError!==void 0&&(n=a.onUncaughtError),a.onCaughtError!==void 0&&(s=a.onCaughtError),a.onRecoverableError!==void 0&&(l=a.onRecoverableError),a.formState!==void 0&&(i=a.formState)),t=ek(e,1,!0,t,a??null,o,r,i,n,s,l,sk),t.context=tk(null),a=t.current,o=oa(),o=Mf(o),r=qo(o),r.callback=null,No(a,r,o),a=o,t.current.lanes=a,fl(t,a),Fa(t),e[Mn]=t.current,km(e),new Fu(t)};Gu.version="19.2.4"});var ck=Ba((J1,uk)=>{"use strict";function ik(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(ik)}catch(e){console.error(e)}}ik(),uk.exports=lk()});var hk=Ba(Xu=>{"use strict";var WI=Symbol.for("react.transitional.element"),YI=Symbol.for("react.fragment");function pk(e,t,a){var o=null;if(a!==void 0&&(o=""+a),t.key!==void 0&&(o=""+t.key),"key"in t){a={};for(var r in t)r!=="key"&&(a[r]=t[r])}else a=t;return t=a.ref,{$$typeof:WI,type:e,key:o,ref:t!==void 0?t:null,props:a}}Xu.Fragment=YI;Xu.jsx=pk;Xu.jsxs=pk});var te=Ba((rE,gk)=>{"use strict";gk.exports=hk()});var Qe=R(W(),1),XL=R(ck(),1);var Vu=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var ju=R(W(),1),Am=(0,ju.createContext)(null);function Ko(){let e=(0,ju.useContext)(Am);if(!e)throw new Error("\u672A\u53D6\u5F97\u706F\u5854\u76D8\u70B9\u8EAB\u4EFD");return e}var dk=R(W(),1),xl=(0,dk.createContext)(null);var Je=R(W(),1);var mk=R(W(),1);function fk(e,t){if(typeof e=="function")return e(t);e!=null&&(e.current=t)}function Rr(...e){return t=>{let a=!1,o=e.map(r=>{let n=fk(r,t);return!a&&typeof n=="function"&&(a=!0),n});if(a)return()=>{for(let r=0;r<o.length;r++){let n=o[r];typeof n=="function"?n():fk(e[r],null)}}}}function Aa(...e){return mk.useCallback(Rr(...e),e)}var Qu=R(te(),1),KI=Symbol.for("react.lazy"),Wu=Je[" use ".trim().toString()];function ZI(e){return typeof e=="object"&&e!==null&&"then"in e}function yk(e){return e!=null&&typeof e=="object"&&"$$typeof"in e&&e.$$typeof===KI&&"_payload"in e&&ZI(e._payload)}function JI(e){let t=$I(e),a=Je.forwardRef((o,r)=>{let{children:n,...s}=o;yk(n)&&typeof Wu=="function"&&(n=Wu(n._payload));let l=Je.Children.toArray(n),i=l.find(tw);if(i){let u=i.props.children,c=l.map(f=>f===i?Je.Children.count(u)>1?Je.Children.only(null):Je.isValidElement(u)?u.props.children:null:f);return(0,Qu.jsx)(t,{...s,ref:r,children:Je.isValidElement(u)?Je.cloneElement(u,void 0,c):null})}return(0,Qu.jsx)(t,{...s,ref:r,children:n})});return a.displayName=`${e}.Slot`,a}var Yu=JI("Slot");function $I(e){let t=Je.forwardRef((a,o)=>{let{children:r,...n}=a;if(yk(r)&&typeof Wu=="function"&&(r=Wu(r._payload)),Je.isValidElement(r)){let s=ow(r),l=aw(n,r.props);return r.type!==Je.Fragment&&(l.ref=o?Rr(o,s):s),Je.cloneElement(r,l)}return Je.Children.count(r)>1?Je.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var ew=Symbol("radix.slottable");function tw(e){return Je.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===ew}function aw(e,t){let a={...t};for(let o in t){let r=e[o],n=t[o];/^on[A-Z]/.test(o)?r&&n?a[o]=(...l)=>{let i=n(...l);return r(...l),i}:r&&(a[o]=r):o==="style"?a[o]={...r,...n}:o==="className"&&(a[o]=[r,n].filter(Boolean).join(" "))}return{...e,...a}}function ow(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}function vk(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=vk(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function bk(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=vk(e))&&(o&&(o+=" "),o+=t);return o}var kk=e=>typeof e=="boolean"?`${e}`:e===0?"0":e,xk=bk,Ku=(e,t)=>a=>{var o;if(t?.variants==null)return xk(e,a?.class,a?.className);let{variants:r,defaultVariants:n}=t,s=Object.keys(r).map(u=>{let c=a?.[u],f=n?.[u];if(c===null)return null;let m=kk(c)||kk(f);return r[u][m]}),l=a&&Object.entries(a).reduce((u,c)=>{let[f,m]=c;return m===void 0||(u[f]=m),u},{}),i=t==null||(o=t.compoundVariants)===null||o===void 0?void 0:o.reduce((u,c)=>{let{class:f,className:m,...p}=c;return Object.entries(p).every(x=>{let[v,y]=x;return Array.isArray(y)?y.includes({...n,...l}[v]):{...n,...l}[v]===y})?[...u,f,m]:u},[]);return xk(e,s,i,a?.class,a?.className)};function Sk(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=Sk(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Lk(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=Sk(e))&&(o&&(o+=" "),o+=t);return o}var rw=(e,t)=>{let a=new Array(e.length+t.length);for(let o=0;o<e.length;o++)a[o]=e[o];for(let o=0;o<t.length;o++)a[e.length+o]=t[o];return a},nw=(e,t)=>({classGroupId:e,validator:t}),Tk=(e=new Map,t=null,a)=>({nextPart:e,validators:t,classGroupId:a});var Ck=[],sw="arbitrary..",lw=e=>{let t=uw(e),{conflictingClassGroups:a,conflictingClassGroupModifiers:o}=e;return{getClassGroupId:s=>{if(s.startsWith("[")&&s.endsWith("]"))return iw(s);let l=s.split("-"),i=l[0]===""&&l.length>1?1:0;return Rk(l,i,t)},getConflictingClassGroupIds:(s,l)=>{if(l){let i=o[s],u=a[s];return i?u?rw(u,i):i:u||Ck}return a[s]||Ck}}},Rk=(e,t,a)=>{if(e.length-t===0)return a.classGroupId;let r=e[t],n=a.nextPart.get(r);if(n){let u=Rk(e,t+1,n);if(u)return u}let s=a.validators;if(s===null)return;let l=t===0?e.join("-"):e.slice(t).join("-"),i=s.length;for(let u=0;u<i;u++){let c=s[u];if(c.validator(l))return c.classGroupId}},iw=e=>e.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let t=e.slice(1,-1),a=t.indexOf(":"),o=t.slice(0,a);return o?sw+o:void 0})(),uw=e=>{let{theme:t,classGroups:a}=e;return cw(a,t)},cw=(e,t)=>{let a=Tk();for(let o in e){let r=e[o];Em(r,a,o,t)}return a},Em=(e,t,a,o)=>{let r=e.length;for(let n=0;n<r;n++){let s=e[n];dw(s,t,a,o)}},dw=(e,t,a,o)=>{if(typeof e=="string"){fw(e,t,a);return}if(typeof e=="function"){mw(e,t,a,o);return}pw(e,t,a,o)},fw=(e,t,a)=>{let o=e===""?t:Ek(t,e);o.classGroupId=a},mw=(e,t,a,o)=>{if(hw(e)){Em(e(o),t,a,o);return}t.validators===null&&(t.validators=[]),t.validators.push(nw(a,e))},pw=(e,t,a,o)=>{let r=Object.entries(e),n=r.length;for(let s=0;s<n;s++){let[l,i]=r[s];Em(i,Ek(t,l),a,o)}},Ek=(e,t)=>{let a=e,o=t.split("-"),r=o.length;for(let n=0;n<r;n++){let s=o[n],l=a.nextPart.get(s);l||(l=Tk(),a.nextPart.set(s,l)),a=l}return a},hw=e=>"isThemeGetter"in e&&e.isThemeGetter===!0,gw=e=>{if(e<1)return{get:()=>{},set:()=>{}};let t=0,a=Object.create(null),o=Object.create(null),r=(n,s)=>{a[n]=s,t++,t>e&&(t=0,o=a,a=Object.create(null))};return{get(n){let s=a[n];if(s!==void 0)return s;if((s=o[n])!==void 0)return r(n,s),s},set(n,s){n in a?a[n]=s:r(n,s)}}};var yw=[],Ik=(e,t,a,o,r)=>({modifiers:e,hasImportantModifier:t,baseClassName:a,maybePostfixModifierPosition:o,isExternal:r}),vw=e=>{let{prefix:t,experimentalParseClassName:a}=e,o=r=>{let n=[],s=0,l=0,i=0,u,c=r.length;for(let v=0;v<c;v++){let y=r[v];if(s===0&&l===0){if(y===":"){n.push(r.slice(i,v)),i=v+1;continue}if(y==="/"){u=v;continue}}y==="["?s++:y==="]"?s--:y==="("?l++:y===")"&&l--}let f=n.length===0?r:r.slice(i),m=f,p=!1;f.endsWith("!")?(m=f.slice(0,-1),p=!0):f.startsWith("!")&&(m=f.slice(1),p=!0);let x=u&&u>i?u-i:void 0;return Ik(n,p,m,x)};if(t){let r=t+":",n=o;o=s=>s.startsWith(r)?n(s.slice(r.length)):Ik(yw,!1,s,void 0,!0)}if(a){let r=o;o=n=>a({className:n,parseClassName:r})}return o},bw=e=>{let t=new Map;return e.orderSensitiveModifiers.forEach((a,o)=>{t.set(a,1e6+o)}),a=>{let o=[],r=[];for(let n=0;n<a.length;n++){let s=a[n],l=s[0]==="[",i=t.has(s);l||i?(r.length>0&&(r.sort(),o.push(...r),r=[]),o.push(s)):r.push(s)}return r.length>0&&(r.sort(),o.push(...r)),o}},kw=e=>({cache:gw(e.cacheSize),parseClassName:vw(e),sortModifiers:bw(e),...lw(e)}),xw=/\s+/,Sw=(e,t)=>{let{parseClassName:a,getClassGroupId:o,getConflictingClassGroupIds:r,sortModifiers:n}=t,s=[],l=e.trim().split(xw),i="";for(let u=l.length-1;u>=0;u-=1){let c=l[u],{isExternal:f,modifiers:m,hasImportantModifier:p,baseClassName:x,maybePostfixModifierPosition:v}=a(c);if(f){i=c+(i.length>0?" "+i:i);continue}let y=!!v,d=o(y?x.substring(0,v):x);if(!d){if(!y){i=c+(i.length>0?" "+i:i);continue}if(d=o(x),!d){i=c+(i.length>0?" "+i:i);continue}y=!1}let h=m.length===0?"":m.length===1?m[0]:n(m).join(":"),g=p?h+"!":h,k=g+d;if(s.indexOf(k)>-1)continue;s.push(k);let C=r(d,y);for(let w=0;w<C.length;++w){let S=C[w];s.push(g+S)}i=c+(i.length>0?" "+i:i)}return i},Lw=(...e)=>{let t=0,a,o,r="";for(;t<e.length;)(a=e[t++])&&(o=Ok(a))&&(r&&(r+=" "),r+=o);return r},Ok=e=>{if(typeof e=="string")return e;let t,a="";for(let o=0;o<e.length;o++)e[o]&&(t=Ok(e[o]))&&(a&&(a+=" "),a+=t);return a},Cw=(e,...t)=>{let a,o,r,n,s=i=>{let u=t.reduce((c,f)=>f(c),e());return a=kw(u),o=a.cache.get,r=a.cache.set,n=l,l(i)},l=i=>{let u=o(i);if(u)return u;let c=Sw(i,a);return r(i,c),c};return n=s,(...i)=>n(Lw(...i))},Iw=[],nt=e=>{let t=a=>a[e]||Iw;return t.isThemeGetter=!0,t},Dk=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,Pk=/^\((?:(\w[\w-]*):)?(.+)\)$/i,ww=/^\d+\/\d+$/,Aw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,Tw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Rw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,Ew=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,Ow=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,Hn=e=>ww.test(e),J=e=>!!e&&!Number.isNaN(Number(e)),Zo=e=>!!e&&Number.isInteger(Number(e)),Tm=e=>e.endsWith("%")&&J(e.slice(0,-1)),yo=e=>Aw.test(e),Dw=()=>!0,Pw=e=>Tw.test(e)&&!Rw.test(e),Mk=()=>!1,Mw=e=>Ew.test(e),Bw=e=>Ow.test(e),_w=e=>!B(e)&&!_(e),qw=e=>Fn(e,qk,Mk),B=e=>Dk.test(e),Er=e=>Fn(e,Nk,Pw),Rm=e=>Fn(e,Fw,J),wk=e=>Fn(e,Bk,Mk),Nw=e=>Fn(e,_k,Bw),Zu=e=>Fn(e,Uk,Mw),_=e=>Pk.test(e),Sl=e=>Gn(e,Nk),Uw=e=>Gn(e,Gw),Ak=e=>Gn(e,Bk),zw=e=>Gn(e,qk),Hw=e=>Gn(e,_k),Ju=e=>Gn(e,Uk,!0),Fn=(e,t,a)=>{let o=Dk.exec(e);return o?o[1]?t(o[1]):a(o[2]):!1},Gn=(e,t,a=!1)=>{let o=Pk.exec(e);return o?o[1]?t(o[1]):a:!1},Bk=e=>e==="position"||e==="percentage",_k=e=>e==="image"||e==="url",qk=e=>e==="length"||e==="size"||e==="bg-size",Nk=e=>e==="length",Fw=e=>e==="number",Gw=e=>e==="family-name",Uk=e=>e==="shadow";var Vw=()=>{let e=nt("color"),t=nt("font"),a=nt("text"),o=nt("font-weight"),r=nt("tracking"),n=nt("leading"),s=nt("breakpoint"),l=nt("container"),i=nt("spacing"),u=nt("radius"),c=nt("shadow"),f=nt("inset-shadow"),m=nt("text-shadow"),p=nt("drop-shadow"),x=nt("blur"),v=nt("perspective"),y=nt("aspect"),d=nt("ease"),h=nt("animate"),g=()=>["auto","avoid","all","avoid-page","page","left","right","column"],k=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],C=()=>[...k(),_,B],w=()=>["auto","hidden","clip","visible","scroll"],S=()=>["auto","contain","none"],L=()=>[_,B,i],P=()=>[Hn,"full","auto",...L()],O=()=>[Zo,"none","subgrid",_,B],j=()=>["auto",{span:["full",Zo,_,B]},Zo,_,B],Ce=()=>[Zo,"auto",_,B],q=()=>["auto","min","max","fr",_,B],U=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],M=()=>["start","end","center","stretch","center-safe","end-safe"],z=()=>["auto",...L()],ie=()=>[Hn,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...L()],E=()=>[e,_,B],Rt=()=>[...k(),Ak,wk,{position:[_,B]}],Ie=()=>["no-repeat",{repeat:["","x","y","space","round"]}],$=()=>["auto","cover","contain",zw,qw,{size:[_,B]}],De=()=>[Tm,Sl,Er],ye=()=>["","none","full",u,_,B],ve=()=>["",J,Sl,Er],Ct=()=>["solid","dashed","dotted","double"],Y=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],ee=()=>[J,Tm,Ak,wk],Et=()=>["","none",x,_,B],ct=()=>["none",J,_,B],tt=()=>["none",J,_,B],Bt=()=>[J,_,B],at=()=>[Hn,"full",...L()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[yo],breakpoint:[yo],color:[Dw],container:[yo],"drop-shadow":[yo],ease:["in","out","in-out"],font:[_w],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[yo],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[yo],shadow:[yo],spacing:["px",J],text:[yo],"text-shadow":[yo],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",Hn,B,_,y]}],container:["container"],columns:[{columns:[J,B,_,l]}],"break-after":[{"break-after":g()}],"break-before":[{"break-before":g()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:C()}],overflow:[{overflow:w()}],"overflow-x":[{"overflow-x":w()}],"overflow-y":[{"overflow-y":w()}],overscroll:[{overscroll:S()}],"overscroll-x":[{"overscroll-x":S()}],"overscroll-y":[{"overscroll-y":S()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:P()}],"inset-x":[{"inset-x":P()}],"inset-y":[{"inset-y":P()}],start:[{start:P()}],end:[{end:P()}],top:[{top:P()}],right:[{right:P()}],bottom:[{bottom:P()}],left:[{left:P()}],visibility:["visible","invisible","collapse"],z:[{z:[Zo,"auto",_,B]}],basis:[{basis:[Hn,"full","auto",l,...L()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[J,Hn,"auto","initial","none",B]}],grow:[{grow:["",J,_,B]}],shrink:[{shrink:["",J,_,B]}],order:[{order:[Zo,"first","last","none",_,B]}],"grid-cols":[{"grid-cols":O()}],"col-start-end":[{col:j()}],"col-start":[{"col-start":Ce()}],"col-end":[{"col-end":Ce()}],"grid-rows":[{"grid-rows":O()}],"row-start-end":[{row:j()}],"row-start":[{"row-start":Ce()}],"row-end":[{"row-end":Ce()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":q()}],"auto-rows":[{"auto-rows":q()}],gap:[{gap:L()}],"gap-x":[{"gap-x":L()}],"gap-y":[{"gap-y":L()}],"justify-content":[{justify:[...U(),"normal"]}],"justify-items":[{"justify-items":[...M(),"normal"]}],"justify-self":[{"justify-self":["auto",...M()]}],"align-content":[{content:["normal",...U()]}],"align-items":[{items:[...M(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...M(),{baseline:["","last"]}]}],"place-content":[{"place-content":U()}],"place-items":[{"place-items":[...M(),"baseline"]}],"place-self":[{"place-self":["auto",...M()]}],p:[{p:L()}],px:[{px:L()}],py:[{py:L()}],ps:[{ps:L()}],pe:[{pe:L()}],pt:[{pt:L()}],pr:[{pr:L()}],pb:[{pb:L()}],pl:[{pl:L()}],m:[{m:z()}],mx:[{mx:z()}],my:[{my:z()}],ms:[{ms:z()}],me:[{me:z()}],mt:[{mt:z()}],mr:[{mr:z()}],mb:[{mb:z()}],ml:[{ml:z()}],"space-x":[{"space-x":L()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":L()}],"space-y-reverse":["space-y-reverse"],size:[{size:ie()}],w:[{w:[l,"screen",...ie()]}],"min-w":[{"min-w":[l,"screen","none",...ie()]}],"max-w":[{"max-w":[l,"screen","none","prose",{screen:[s]},...ie()]}],h:[{h:["screen","lh",...ie()]}],"min-h":[{"min-h":["screen","lh","none",...ie()]}],"max-h":[{"max-h":["screen","lh",...ie()]}],"font-size":[{text:["base",a,Sl,Er]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[o,_,Rm]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",Tm,B]}],"font-family":[{font:[Uw,B,t]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[r,_,B]}],"line-clamp":[{"line-clamp":[J,"none",_,Rm]}],leading:[{leading:[n,...L()]}],"list-image":[{"list-image":["none",_,B]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",_,B]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:E()}],"text-color":[{text:E()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...Ct(),"wavy"]}],"text-decoration-thickness":[{decoration:[J,"from-font","auto",_,Er]}],"text-decoration-color":[{decoration:E()}],"underline-offset":[{"underline-offset":[J,"auto",_,B]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:L()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",_,B]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",_,B]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:Rt()}],"bg-repeat":[{bg:Ie()}],"bg-size":[{bg:$()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},Zo,_,B],radial:["",_,B],conic:[Zo,_,B]},Hw,Nw]}],"bg-color":[{bg:E()}],"gradient-from-pos":[{from:De()}],"gradient-via-pos":[{via:De()}],"gradient-to-pos":[{to:De()}],"gradient-from":[{from:E()}],"gradient-via":[{via:E()}],"gradient-to":[{to:E()}],rounded:[{rounded:ye()}],"rounded-s":[{"rounded-s":ye()}],"rounded-e":[{"rounded-e":ye()}],"rounded-t":[{"rounded-t":ye()}],"rounded-r":[{"rounded-r":ye()}],"rounded-b":[{"rounded-b":ye()}],"rounded-l":[{"rounded-l":ye()}],"rounded-ss":[{"rounded-ss":ye()}],"rounded-se":[{"rounded-se":ye()}],"rounded-ee":[{"rounded-ee":ye()}],"rounded-es":[{"rounded-es":ye()}],"rounded-tl":[{"rounded-tl":ye()}],"rounded-tr":[{"rounded-tr":ye()}],"rounded-br":[{"rounded-br":ye()}],"rounded-bl":[{"rounded-bl":ye()}],"border-w":[{border:ve()}],"border-w-x":[{"border-x":ve()}],"border-w-y":[{"border-y":ve()}],"border-w-s":[{"border-s":ve()}],"border-w-e":[{"border-e":ve()}],"border-w-t":[{"border-t":ve()}],"border-w-r":[{"border-r":ve()}],"border-w-b":[{"border-b":ve()}],"border-w-l":[{"border-l":ve()}],"divide-x":[{"divide-x":ve()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":ve()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...Ct(),"hidden","none"]}],"divide-style":[{divide:[...Ct(),"hidden","none"]}],"border-color":[{border:E()}],"border-color-x":[{"border-x":E()}],"border-color-y":[{"border-y":E()}],"border-color-s":[{"border-s":E()}],"border-color-e":[{"border-e":E()}],"border-color-t":[{"border-t":E()}],"border-color-r":[{"border-r":E()}],"border-color-b":[{"border-b":E()}],"border-color-l":[{"border-l":E()}],"divide-color":[{divide:E()}],"outline-style":[{outline:[...Ct(),"none","hidden"]}],"outline-offset":[{"outline-offset":[J,_,B]}],"outline-w":[{outline:["",J,Sl,Er]}],"outline-color":[{outline:E()}],shadow:[{shadow:["","none",c,Ju,Zu]}],"shadow-color":[{shadow:E()}],"inset-shadow":[{"inset-shadow":["none",f,Ju,Zu]}],"inset-shadow-color":[{"inset-shadow":E()}],"ring-w":[{ring:ve()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:E()}],"ring-offset-w":[{"ring-offset":[J,Er]}],"ring-offset-color":[{"ring-offset":E()}],"inset-ring-w":[{"inset-ring":ve()}],"inset-ring-color":[{"inset-ring":E()}],"text-shadow":[{"text-shadow":["none",m,Ju,Zu]}],"text-shadow-color":[{"text-shadow":E()}],opacity:[{opacity:[J,_,B]}],"mix-blend":[{"mix-blend":[...Y(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":Y()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[J]}],"mask-image-linear-from-pos":[{"mask-linear-from":ee()}],"mask-image-linear-to-pos":[{"mask-linear-to":ee()}],"mask-image-linear-from-color":[{"mask-linear-from":E()}],"mask-image-linear-to-color":[{"mask-linear-to":E()}],"mask-image-t-from-pos":[{"mask-t-from":ee()}],"mask-image-t-to-pos":[{"mask-t-to":ee()}],"mask-image-t-from-color":[{"mask-t-from":E()}],"mask-image-t-to-color":[{"mask-t-to":E()}],"mask-image-r-from-pos":[{"mask-r-from":ee()}],"mask-image-r-to-pos":[{"mask-r-to":ee()}],"mask-image-r-from-color":[{"mask-r-from":E()}],"mask-image-r-to-color":[{"mask-r-to":E()}],"mask-image-b-from-pos":[{"mask-b-from":ee()}],"mask-image-b-to-pos":[{"mask-b-to":ee()}],"mask-image-b-from-color":[{"mask-b-from":E()}],"mask-image-b-to-color":[{"mask-b-to":E()}],"mask-image-l-from-pos":[{"mask-l-from":ee()}],"mask-image-l-to-pos":[{"mask-l-to":ee()}],"mask-image-l-from-color":[{"mask-l-from":E()}],"mask-image-l-to-color":[{"mask-l-to":E()}],"mask-image-x-from-pos":[{"mask-x-from":ee()}],"mask-image-x-to-pos":[{"mask-x-to":ee()}],"mask-image-x-from-color":[{"mask-x-from":E()}],"mask-image-x-to-color":[{"mask-x-to":E()}],"mask-image-y-from-pos":[{"mask-y-from":ee()}],"mask-image-y-to-pos":[{"mask-y-to":ee()}],"mask-image-y-from-color":[{"mask-y-from":E()}],"mask-image-y-to-color":[{"mask-y-to":E()}],"mask-image-radial":[{"mask-radial":[_,B]}],"mask-image-radial-from-pos":[{"mask-radial-from":ee()}],"mask-image-radial-to-pos":[{"mask-radial-to":ee()}],"mask-image-radial-from-color":[{"mask-radial-from":E()}],"mask-image-radial-to-color":[{"mask-radial-to":E()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":k()}],"mask-image-conic-pos":[{"mask-conic":[J]}],"mask-image-conic-from-pos":[{"mask-conic-from":ee()}],"mask-image-conic-to-pos":[{"mask-conic-to":ee()}],"mask-image-conic-from-color":[{"mask-conic-from":E()}],"mask-image-conic-to-color":[{"mask-conic-to":E()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:Rt()}],"mask-repeat":[{mask:Ie()}],"mask-size":[{mask:$()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",_,B]}],filter:[{filter:["","none",_,B]}],blur:[{blur:Et()}],brightness:[{brightness:[J,_,B]}],contrast:[{contrast:[J,_,B]}],"drop-shadow":[{"drop-shadow":["","none",p,Ju,Zu]}],"drop-shadow-color":[{"drop-shadow":E()}],grayscale:[{grayscale:["",J,_,B]}],"hue-rotate":[{"hue-rotate":[J,_,B]}],invert:[{invert:["",J,_,B]}],saturate:[{saturate:[J,_,B]}],sepia:[{sepia:["",J,_,B]}],"backdrop-filter":[{"backdrop-filter":["","none",_,B]}],"backdrop-blur":[{"backdrop-blur":Et()}],"backdrop-brightness":[{"backdrop-brightness":[J,_,B]}],"backdrop-contrast":[{"backdrop-contrast":[J,_,B]}],"backdrop-grayscale":[{"backdrop-grayscale":["",J,_,B]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[J,_,B]}],"backdrop-invert":[{"backdrop-invert":["",J,_,B]}],"backdrop-opacity":[{"backdrop-opacity":[J,_,B]}],"backdrop-saturate":[{"backdrop-saturate":[J,_,B]}],"backdrop-sepia":[{"backdrop-sepia":["",J,_,B]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":L()}],"border-spacing-x":[{"border-spacing-x":L()}],"border-spacing-y":[{"border-spacing-y":L()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",_,B]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[J,"initial",_,B]}],ease:[{ease:["linear","initial",d,_,B]}],delay:[{delay:[J,_,B]}],animate:[{animate:["none",h,_,B]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[v,_,B]}],"perspective-origin":[{"perspective-origin":C()}],rotate:[{rotate:ct()}],"rotate-x":[{"rotate-x":ct()}],"rotate-y":[{"rotate-y":ct()}],"rotate-z":[{"rotate-z":ct()}],scale:[{scale:tt()}],"scale-x":[{"scale-x":tt()}],"scale-y":[{"scale-y":tt()}],"scale-z":[{"scale-z":tt()}],"scale-3d":["scale-3d"],skew:[{skew:Bt()}],"skew-x":[{"skew-x":Bt()}],"skew-y":[{"skew-y":Bt()}],transform:[{transform:[_,B,"","none","gpu","cpu"]}],"transform-origin":[{origin:C()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:at()}],"translate-x":[{"translate-x":at()}],"translate-y":[{"translate-y":at()}],"translate-z":[{"translate-z":at()}],"translate-none":["translate-none"],accent:[{accent:E()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:E()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",_,B]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":L()}],"scroll-mx":[{"scroll-mx":L()}],"scroll-my":[{"scroll-my":L()}],"scroll-ms":[{"scroll-ms":L()}],"scroll-me":[{"scroll-me":L()}],"scroll-mt":[{"scroll-mt":L()}],"scroll-mr":[{"scroll-mr":L()}],"scroll-mb":[{"scroll-mb":L()}],"scroll-ml":[{"scroll-ml":L()}],"scroll-p":[{"scroll-p":L()}],"scroll-px":[{"scroll-px":L()}],"scroll-py":[{"scroll-py":L()}],"scroll-ps":[{"scroll-ps":L()}],"scroll-pe":[{"scroll-pe":L()}],"scroll-pt":[{"scroll-pt":L()}],"scroll-pr":[{"scroll-pr":L()}],"scroll-pb":[{"scroll-pb":L()}],"scroll-pl":[{"scroll-pl":L()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",_,B]}],fill:[{fill:["none",...E()]}],"stroke-w":[{stroke:[J,Sl,Er,Rm]}],stroke:[{stroke:["none",...E()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}};var zk=Cw(Vw);function $e(...e){return zk(Lk(e))}var Hk=R(te(),1),jw=Ku("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Z({className:e,variant:t,size:a,asChild:o=!1,...r}){return(0,Hk.jsx)(o?Yu:"button",{"data-slot":"button",className:$e(jw({variant:t,size:a,className:e})),...r})}var Fk=R(te(),1);function Ta({className:e,type:t,...a}){return(0,Fk.jsx)("input",{type:t,"data-slot":"input",className:$e("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",e),...a})}function Ll(e,t){return function(){return e.apply(t,arguments)}}var{toString:Xw}=Object.prototype,{getPrototypeOf:Vn}=Object,{iterator:Il,toStringTag:jk}=Symbol,ec=(({hasOwnProperty:e})=>(t,a)=>e.call(t,a))(Object.prototype),Cl=(e,t)=>{let a=e,o=[];for(;a!=null&&a!==Object.prototype;){if(o.indexOf(a)!==-1)return!1;if(o.push(a),ec(a,t))return!0;a=Vn(a)}return!1},Qw=(e,t)=>e!=null&&Cl(e,t)?e[t]:void 0,Dm=(e=>t=>{let a=Xw.call(t);return e[a]||(e[a]=a.slice(8,-1).toLowerCase())})(Object.create(null)),ba=e=>(e=e.toLowerCase(),t=>Dm(t)===e),tc=e=>t=>typeof t===e,{isArray:Dr}=Array,Pr=tc("undefined");function jn(e){return e!==null&&!Pr(e)&&e.constructor!==null&&!Pr(e.constructor)&&jt(e.constructor.isBuffer)&&e.constructor.isBuffer(e)}var Xk=ba("ArrayBuffer");function Ww(e){let t;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?t=ArrayBuffer.isView(e):t=e&&e.buffer&&Xk(e.buffer),t}var Yw=tc("string"),jt=tc("function"),Qk=tc("number"),Xn=e=>e!==null&&typeof e=="object",Kw=e=>e===!0||e===!1,$u=e=>{if(!Xn(e))return!1;let t=Vn(e);return(t===null||t===Object.prototype||Vn(t)===null)&&!Cl(e,jk)&&!Cl(e,Il)},Zw=e=>{if(!Xn(e)||jn(e))return!1;try{return Object.keys(e).length===0&&Object.getPrototypeOf(e)===Object.prototype}catch{return!1}},Jw=ba("Date"),$w=ba("File"),eA=e=>!!(e&&typeof e.uri<"u"),tA=e=>e&&typeof e.getParts<"u",aA=ba("Blob"),oA=ba("FileList"),rA=ba("Set"),nA=e=>Xn(e)&&jt(e.pipe);function sA(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var Gk=sA(),Vk=typeof Gk.FormData<"u"?Gk.FormData:void 0,lA=e=>{if(!e)return!1;if(Vk&&e instanceof Vk)return!0;let t=Vn(e);if(!t||t===Object.prototype||!jt(e.append))return!1;let a=Dm(e);return a==="formdata"||a==="object"&&jt(e.toString)&&e.toString()==="[object FormData]"},iA=ba("URLSearchParams"),[uA,cA,dA,fA]=["ReadableStream","Request","Response","Headers"].map(ba),mA=e=>e.trim?e.trim():e.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function wl(e,t,{allOwnKeys:a=!1}={}){if(e===null||typeof e>"u")return;let o,r;if(typeof e!="object"&&(e=[e]),Dr(e))for(o=0,r=e.length;o<r;o++)t.call(null,e[o],o,e);else{if(jn(e))return;let n=a?Object.getOwnPropertyNames(e):Object.keys(e),s=n.length,l;for(o=0;o<s;o++)l=n[o],t.call(null,e[l],l,e)}}function Wk(e,t){if(jn(e))return null;t=t.toLowerCase();let a=Object.keys(e),o=a.length,r;for(;o-- >0;)if(r=a[o],t===r.toLowerCase())return r;return null}var Or=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,Yk=e=>!Pr(e)&&e!==Or;function Om(...e){let{caseless:t,skipUndefined:a}=Yk(this)&&this||{},o={},r=(n,s)=>{if(s==="__proto__"||s==="constructor"||s==="prototype")return;let l=t&&typeof s=="string"&&Wk(o,s)||s,i=ec(o,l)?o[l]:void 0;$u(i)&&$u(n)?o[l]=Om(i,n):$u(n)?o[l]=Om({},n):Dr(n)?o[l]=n.slice():(!a||!Pr(n))&&(o[l]=n)};for(let n=0,s=e.length;n<s;n++){let l=e[n];if(!l||jn(l)||(wl(l,r),typeof l!="object"||Dr(l)))continue;let i=Object.getOwnPropertySymbols(l);for(let u=0;u<i.length;u++){let c=i[u];IA.call(l,c)&&r(l[c],c)}}return o}var pA=(e,t,a,{allOwnKeys:o}={})=>(wl(t,(r,n)=>{a&&jt(r)?Object.defineProperty(e,n,{__proto__:null,value:Ll(r,a),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(e,n,{__proto__:null,value:r,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:o}),e),hA=e=>(e.charCodeAt(0)===65279&&(e=e.slice(1)),e),gA=(e,t,a,o)=>{e.prototype=Object.create(t.prototype,o),Object.defineProperty(e.prototype,"constructor",{__proto__:null,value:e,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(e,"super",{__proto__:null,value:t.prototype}),a&&Object.assign(e.prototype,a)},yA=(e,t,a,o)=>{let r,n,s,l={};if(t=t||{},e==null)return t;do{for(r=Object.getOwnPropertyNames(e),n=r.length;n-- >0;)s=r[n],(!o||o(s,e,t))&&!l[s]&&(t[s]=e[s],l[s]=!0);e=a!==!1&&Vn(e)}while(e&&(!a||a(e,t))&&e!==Object.prototype);return t},vA=(e,t,a)=>{e=String(e),(a===void 0||a>e.length)&&(a=e.length),a-=t.length;let o=e.indexOf(t,a);return o!==-1&&o===a},bA=e=>{if(!e)return null;if(Dr(e))return e;let t=e.length;if(!Qk(t))return null;let a=new Array(t);for(;t-- >0;)a[t]=e[t];return a},kA=(e=>t=>e&&t instanceof e)(typeof Uint8Array<"u"&&Vn(Uint8Array)),xA=(e,t)=>{let o=(e&&e[Il]).call(e),r;for(;(r=o.next())&&!r.done;){let n=r.value;t.call(e,n[0],n[1])}},SA=(e,t)=>{let a,o=[];for(;(a=e.exec(t))!==null;)o.push(a);return o},LA=ba("HTMLFormElement"),CA=e=>e.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(a,o,r){return o.toUpperCase()+r}),{propertyIsEnumerable:IA}=Object.prototype,wA=ba("RegExp"),Kk=(e,t)=>{let a=Object.getOwnPropertyDescriptors(e),o={};wl(a,(r,n)=>{let s;(s=t(r,n,e))!==!1&&(o[n]=s||r)}),Object.defineProperties(e,o)},AA=e=>{Kk(e,(t,a)=>{if(jt(e)&&["arguments","caller","callee"].includes(a))return!1;let o=e[a];if(jt(o)){if(t.enumerable=!1,"writable"in t){t.writable=!1;return}t.set||(t.set=()=>{throw Error("Can not rewrite read-only method '"+a+"'")})}})},TA=(e,t)=>{let a={},o=r=>{r.forEach(n=>{a[n]=!0})};return Dr(e)?o(e):o(String(e).split(t)),a},RA=()=>{},EA=(e,t)=>e!=null&&Number.isFinite(e=+e)?e:t;function OA(e){return!!(e&&jt(e.append)&&e[jk]==="FormData"&&e[Il])}var DA=e=>{let t=new WeakSet,a=o=>{if(Xn(o)){if(t.has(o))return;if(jn(o))return o;if(!("toJSON"in o)){t.add(o);let r;if(rA(o)){r=[];for(let n of o){let s=a(n);!Pr(s)&&r.push(s)}}else r=Dr(o)?[]:{},wl(o,(n,s)=>{let l=a(n);!Pr(l)&&(r[s]=l)});return t.delete(o),r}}return o};return a(e)},PA=ba("AsyncFunction"),MA=e=>e&&(Xn(e)||jt(e))&&jt(e.then)&&jt(e.catch),Zk=((e,t)=>e?setImmediate:t?((a,o)=>(Or.addEventListener("message",({source:r,data:n})=>{r===Or&&n===a&&o.length&&o.shift()()},!1),r=>{o.push(r),Or.postMessage(a,"*")}))(`axios@${Math.random()}`,[]):a=>setTimeout(a))(typeof setImmediate=="function",jt(Or.postMessage)),BA=typeof queueMicrotask<"u"?queueMicrotask.bind(Or):typeof process<"u"&&process.nextTick||Zk,Jk=e=>e!=null&&jt(e[Il]),_A=e=>e!=null&&Cl(e,Il)&&Jk(e),b={isArray:Dr,isArrayBuffer:Xk,isBuffer:jn,isFormData:lA,isArrayBufferView:Ww,isString:Yw,isNumber:Qk,isBoolean:Kw,isObject:Xn,isPlainObject:$u,isEmptyObject:Zw,isReadableStream:uA,isRequest:cA,isResponse:dA,isHeaders:fA,isUndefined:Pr,isDate:Jw,isFile:$w,isReactNativeBlob:eA,isReactNative:tA,isBlob:aA,isRegExp:wA,isFunction:jt,isStream:nA,isURLSearchParams:iA,isTypedArray:kA,isFileList:oA,forEach:wl,merge:Om,extend:pA,trim:mA,stripBOM:hA,inherits:gA,toFlatObject:yA,kindOf:Dm,kindOfTest:ba,endsWith:vA,toArray:bA,forEachEntry:xA,matchAll:SA,isHTMLForm:LA,hasOwnProperty:ec,hasOwnProp:ec,hasOwnInPrototypeChain:Cl,getSafeProp:Qw,reduceDescriptors:Kk,freezeMethods:AA,toObjectSet:TA,toCamelCase:CA,noop:RA,toFiniteNumber:EA,findKey:Wk,global:Or,isContextDefined:Yk,isSpecCompliantForm:OA,toJSONObject:DA,isAsyncFn:PA,isThenable:MA,setImmediate:Zk,asap:BA,isIterable:Jk,isSafeIterable:_A};var qA=b.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),$k=e=>{let t={},a,o,r;return e&&e.split(`
`).forEach(function(s){r=s.indexOf(":"),a=s.substring(0,r).trim().toLowerCase(),o=s.substring(r+1).trim();let l=b.hasOwnProp(t,a);!a||l&&b.hasOwnProp(qA,a)||(a==="set-cookie"?l?t[a].push(o):t[a]=[o]:t[a]=l?t[a]+", "+o:o)}),t};function NA(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}var UA=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),zA=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function Pm(e,t){return b.isArray(e)?e.map(a=>Pm(a,t)):NA(String(e).replace(t,""))}var ex=e=>Pm(e,UA),HA=e=>Pm(e,zA);function ac(e){let t=Object.create(null);return b.forEach(e.toJSON(),(a,o)=>{t[o]=HA(a)}),t}var tx=Symbol("internals");function Al(e){return e&&String(e).trim().toLowerCase()}function oc(e){return e===!1||e==null?e:b.isArray(e)?e.map(oc):ex(String(e))}function FA(e){let t=Object.create(null),a=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,o;for(;o=a.exec(e);)t[o[1]]=o[2];return t}var GA=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function Mm(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}function VA(e){let t=e.length-1;if(t<1||e.charCodeAt(0)!==34||e.charCodeAt(t)!==34)return e;let a="";for(let o=1;o<t;o++){let r=e.charCodeAt(o);if(r===34||r===92&&(o+=1,o>=t))return e;a+=e[o]}return a}function jA(e){let t=Object.create(null),a=String(e),o=0,r=!1,n=!1;function s(l){let i=Mm(a.slice(o,l)),u=i.indexOf("=");if(u<1)return;let c=Mm(i.slice(0,u));if(!GA.test(c))return;let f=c.toLowerCase();if(f==="__proto__"||f==="constructor"||f==="prototype")return;let m=Mm(i.slice(u+1));t[f]=VA(m)}for(let l=0;l<a.length;l++){let i=a.charCodeAt(l);r?n?n=!1:i===92?n=!0:i===34&&(r=!1):i===34?r=!0:(i===44||i===59)&&(s(l),o=l+1)}return s(a.length),t}var XA=e=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(e.trim());function Bm(e,t,a,o,r){if(b.isFunction(o))return o.call(this,t,a);if(r&&(t=a),!!b.isString(t)){if(b.isString(o))return t.indexOf(o)!==-1;if(b.isRegExp(o))return o.test(t)}}function QA(e){return e.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(t,a,o)=>a.toUpperCase()+o)}function WA(e,t){let a=b.toCamelCase(" "+t);["get","set","has"].forEach(o=>{Object.defineProperty(e,o+a,{__proto__:null,value:function(r,n,s){return this[o].call(this,t,r,n,s)},configurable:!0})})}var Qn=class{constructor(t){t&&this.set(t)}set(t,a,o){let r=this;function n(l,i,u){let c=Al(i);if(!c)return;let f=b.findKey(r,c);(!f||r[f]===void 0||u===!0||u===void 0&&r[f]!==!1)&&(r[f||i]=oc(l))}let s=(l,i)=>b.forEach(l,(u,c)=>n(u,c,i));if(b.isPlainObject(t)||t instanceof this.constructor)s(t,a);else if(b.isString(t)&&(t=t.trim())&&!XA(t))s($k(t),a);else if(b.isObject(t)&&b.isSafeIterable(t)){let l=Object.create(null),i,u;for(let c of t){if(!b.isArray(c))throw new TypeError("Object iterator must return a key-value pair");u=c[0],b.hasOwnProp(l,u)?(i=l[u],l[u]=b.isArray(i)?[...i,c[1]]:[i,c[1]]):l[u]=c[1]}s(l,a)}else t!=null&&n(a,t,o);return this}get(t,a){if(t=Al(t),t){let o=b.findKey(this,t);if(o){let r=this[o];if(!a)return r;if(a===!0)return FA(r);if(b.isFunction(a))return a.call(this,r,o);if(b.isRegExp(a))return a.exec(r);throw new TypeError("parser must be boolean|regexp|function")}}}has(t,a){if(t=Al(t),t){let o=b.findKey(this,t);return!!(o&&this[o]!==void 0&&(!a||Bm(this,this[o],o,a)))}return!1}delete(t,a){let o=this,r=!1;function n(s){if(s=Al(s),s){let l=b.findKey(o,s);l&&(!a||Bm(o,o[l],l,a))&&(delete o[l],r=!0)}}return b.isArray(t)?t.forEach(n):n(t),r}clear(t){let a=Object.keys(this),o=a.length,r=!1;for(;o--;){let n=a[o];(!t||Bm(this,this[n],n,t,!0))&&(delete this[n],r=!0)}return r}normalize(t){let a=this,o={};return b.forEach(this,(r,n)=>{let s=b.findKey(o,n);if(s){a[s]=oc(r),delete a[n];return}let l=t?QA(n):String(n).trim();l!==n&&delete a[n],a[l]=oc(r),o[l]=!0}),this}concat(...t){return this.constructor.concat(this,...t)}toJSON(t){let a=Object.create(null);return b.forEach(this,(o,r)=>{o!=null&&o!==!1&&(a[r]=t&&b.isArray(o)?o.join(", "):o)}),a}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([t,a])=>t+": "+a).join(`
`)}getSetCookie(){let t=this.get("set-cookie");return b.isArray(t)?t:t==null||t===!1?[]:[t]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(t){return t instanceof this?t:new this(t)}static parseParameters(t){return jA(t)}static concat(t,...a){let o=new this(t);return a.forEach(r=>o.set(r)),o}static accessor(t){let o=(this[tx]=this[tx]={accessors:{}}).accessors,r=this.prototype;function n(s){let l=Al(s);o[l]||(WA(r,s),o[l]=!0)}return b.isArray(t)?t.forEach(n):n(t),this}};Qn.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);b.reduceDescriptors(Qn.prototype,({value:e},t)=>{let a=t[0].toUpperCase()+t.slice(1);return{get:()=>e,set(o){this[a]=o}}});b.freezeMethods(Qn);var Ve=Qn;var Tl="[REDACTED ****]";function YA(e){if(b.hasOwnProp(e,"toJSON"))return!0;let t=Object.getPrototypeOf(e);for(;t&&t!==Object.prototype;){if(b.hasOwnProp(t,"toJSON"))return!0;t=Object.getPrototypeOf(t)}return!1}function KA(e,t){let a=new Set(t.map(n=>String(n).toLowerCase())),o=[],r=n=>{if(n===null||typeof n!="object"||b.isBuffer(n))return n;if(o.indexOf(n)!==-1)return;n instanceof Ve&&(n=n.toJSON()),o.push(n);let s;if(b.isArray(n))s=[],n.forEach((l,i)=>{let u=r(l);b.isUndefined(u)||(s[i]=u)});else{if(!b.isPlainObject(n)&&YA(n))return o.pop(),n;s=Object.create(null);for(let[l,i]of Object.entries(n)){let u=a.has(l.toLowerCase())?Tl:r(i);b.isUndefined(u)||(s[l]=u)}}return o.pop(),s};return r(e)}function ax(e){try{return String(e)}catch{return""}}function ZA(e){return e.errors.map(a=>{try{return a&&a.message?ax(a.message):ax(a)}catch{return""}}).filter(Boolean).join("; ")||e.name||"AggregateError"}var Lt=class e extends Error{static from(t,a,o,r,n,s){let l=t.message;!l&&b.isArray(t.errors)&&t.errors.length&&(l=ZA(t));let i=new e(l,a||t.code,o,r,n);return Object.defineProperty(i,"cause",{__proto__:null,value:t,writable:!0,enumerable:!1,configurable:!0}),i.name=t.name,t.status!=null&&i.status==null&&(i.status=t.status),s&&Object.assign(i,s),i}constructor(t,a,o,r,n){super(t),Object.defineProperty(this,"message",{__proto__:null,value:t,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,a&&(this.code=a),o&&(this.config=o),r&&(this.request=r),n&&(this.response=n,this.status=n.status)}toJSON(){let t=this.config,a=t&&b.hasOwnProp(t,"redact")?t.redact:void 0,o=b.isArray(a)&&a.length>0?KA(t,a):b.toJSONObject(t);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:o,code:this.code,status:this.status}}};Lt.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";Lt.ERR_BAD_OPTION="ERR_BAD_OPTION";Lt.ECONNABORTED="ECONNABORTED";Lt.ETIMEDOUT="ETIMEDOUT";Lt.ECONNREFUSED="ECONNREFUSED";Lt.ERR_NETWORK="ERR_NETWORK";Lt.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";Lt.ERR_DEPRECATED="ERR_DEPRECATED";Lt.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";Lt.ERR_BAD_REQUEST="ERR_BAD_REQUEST";Lt.ERR_CANCELED="ERR_CANCELED";Lt.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";Lt.ERR_INVALID_URL="ERR_INVALID_URL";Lt.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var D=Lt;var Jo=null;var Nm=100;function qm(e){return b.isPlainObject(e)||b.isArray(e)}function ox(e){return b.endsWith(e,"[]")?e.slice(0,-2):e}function _m(e,t,a){return e?e.concat(t).map(function(r,n){return r=ox(r),!a&&n?"["+r+"]":r}).join(a?".":""):t}function JA(e){return b.isArray(e)&&!e.some(qm)}var $A=b.toFlatObject(b,{},null,function(t){return/^is[A-Z]/.test(t)});function eT(e,t,a){if(!b.isObject(e))throw new TypeError("target must be an object");t=t||new(Jo||FormData),a=b.toFlatObject(a,{metaTokens:!0,dots:!1,indexes:!1},!1,function(h,g){return!b.isUndefined(g[h])});let o=a.metaTokens,r=a.visitor||x,n=a.dots,s=a.indexes,l=a.Blob||typeof Blob<"u"&&Blob,i=a.maxDepth===void 0?Nm:a.maxDepth,u=l&&b.isSpecCompliantForm(t),c=[];if(!b.isFunction(r))throw new TypeError("visitor must be a function");function f(d){if(d===null)return"";if(b.isDate(d))return d.toISOString();if(b.isBoolean(d))return d.toString();if(!u&&b.isBlob(d))throw new D("Blob is not supported. Use a Buffer instead.");if(b.isArrayBuffer(d)||b.isTypedArray(d)){if(u&&typeof l=="function")return new l([d]);if(Jo&&Jo.isBufferAvailable())return Jo.from(d);throw new D("Blob is not supported. Use a Buffer instead.",D.ERR_NOT_SUPPORT)}return d}function m(d){if(d>i)throw new D("Object is too deeply nested ("+d+" levels). Max depth: "+i,D.ERR_FORM_DATA_DEPTH_EXCEEDED)}function p(d,h){if(i===1/0)return JSON.stringify(d);let g=[];return JSON.stringify(d,function(C,w){if(!b.isObject(w))return w;for(;g.length&&g[g.length-1]!==this;)g.pop();return g.push(w),m(h+g.length-1),w})}function x(d,h,g){let k=d;if(b.isReactNative(t)&&b.isReactNativeBlob(d))return t.append(_m(g,h,n),f(d)),!1;if(d&&!g&&typeof d=="object"){if(b.endsWith(h,"{}"))h=o?h:h.slice(0,-2),d=p(d,1);else if(b.isArray(d)&&JA(d)||(b.isFileList(d)||b.endsWith(h,"[]"))&&(k=b.toArray(d)))return h=ox(h),k.forEach(function(w,S){!(b.isUndefined(w)||w===null)&&t.append(s===!0?_m([h],S,n):s===null?h:h+"[]",f(w))}),!1}return qm(d)?!0:(t.append(_m(g,h,n),f(d)),!1)}let v=Object.assign($A,{defaultVisitor:x,convertValue:f,isVisitable:qm});function y(d,h,g=0){if(!b.isUndefined(d)){if(m(g),c.indexOf(d)!==-1)throw new Error("Circular reference detected in "+h.join("."));c.push(d),b.forEach(d,function(C,w){(!(b.isUndefined(C)||C===null)&&r.call(t,C,b.isString(w)?w.trim():w,h,v))===!0&&y(C,h?h.concat(w):[w],g+1)}),c.pop()}}if(!b.isObject(e))throw new TypeError("data must be an object");return y(e),t}var $o=eT;function rx(e){let t={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(e).replace(/[!'()~]|%20/g,function(o){return t[o]})}function nx(e,t){this._pairs=[],e&&$o(e,this,t)}var sx=nx.prototype;sx.append=function(t,a){this._pairs.push([t,a])};sx.toString=function(t){let a=t?o=>t.call(this,o,rx):rx;return this._pairs.map(function(r){return a(r[0])+"="+a(r[1])},"").join("&")};var rc=nx;function tT(e){return encodeURIComponent(e).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function Rl(e,t,a){if(!t)return e;e=e||"";let o=b.isFunction(a)?{serialize:a}:a,r=b.getSafeProp(o,"encode")||tT,n=b.getSafeProp(o,"serialize"),s;if(n?s=n(t,o):s=b.isURLSearchParams(t)?t.toString():new rc(t,o).toString(r),s){let l=e.indexOf("#");l!==-1&&(e=e.slice(0,l)),e+=(e.indexOf("?")===-1?"?":"&")+s}return e}var Um=class{constructor(){this.handlers=[]}use(t,a,o){return this.handlers.push({fulfilled:t,rejected:a,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(t){this.handlers[t]&&(this.handlers[t]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(t){b.forEach(this.handlers,function(o){o!==null&&t(o)})}},zm=Um;var Wn={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0};var lx=typeof URLSearchParams<"u"?URLSearchParams:rc;var ix=typeof FormData<"u"?FormData:null;var ux=typeof Blob<"u"?Blob:null;var cx={isBrowser:!0,classes:{URLSearchParams:lx,FormData:ix,Blob:ux},protocols:["http","https","file","blob","url","data"]};var Gm={};a0(Gm,{hasBrowserEnv:()=>Fm,hasStandardBrowserEnv:()=>aT,hasStandardBrowserWebWorkerEnv:()=>oT,navigator:()=>Hm,origin:()=>rT});var Fm=typeof window<"u"&&typeof document<"u",Hm=typeof navigator=="object"&&navigator||void 0,aT=Fm&&(!Hm||["ReactNative","NativeScript","NS"].indexOf(Hm.product)<0),oT=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",rT=Fm&&window.location.href||"http://localhost";var ze={...Gm,...cx};function Vm(e,t){return $o(e,new ze.classes.URLSearchParams,{visitor:function(a,o,r,n){return ze.isNode&&b.isBuffer(a)?(this.append(o,a.toString("base64")),!1):n.defaultVisitor.apply(this,arguments)},...t})}var dx=Nm;function fx(e){if(e>dx)throw new D("FormData field is too deeply nested ("+e+" levels). Max depth: "+dx,D.ERR_FORM_DATA_DEPTH_EXCEEDED)}function nT(e){let t=[],a=/[^.[\]]+|\[([^.[\]]*)]/g,o;for(;(o=a.exec(e))!==null;)fx(t.length),t.push(o[0]==="[]"?"":o[1]||o[0]);return t}function sT(e){let t={},a=Object.keys(e),o,r=a.length,n;for(o=0;o<r;o++)n=a[o],t[n]=e[n];return t}function lT(e){function t(a,o,r,n){fx(n);let s=a[n++];if(s==="__proto__")return!0;let l=Number.isFinite(+s),i=n>=a.length;return s=!s&&b.isArray(r)?r.length:s,i?(b.hasOwnProp(r,s)?r[s]=b.isArray(r[s])?r[s].concat(o):[r[s],o]:r[s]=o,!l):((!b.hasOwnProp(r,s)||!b.isObject(r[s]))&&(r[s]=[]),t(a,o,r[s],n)&&b.isArray(r[s])&&(r[s]=sT(r[s])),!l)}if(b.isFormData(e)&&b.isFunction(e.entries)){let a={};return b.forEachEntry(e,(o,r)=>{t(nT(o),r,a,0)}),a}return null}var nc=lT;var Yn=(e,t)=>e!=null&&b.hasOwnProp(e,t)?e[t]:void 0;function iT(e,t,a){if(b.isString(e))try{return(t||JSON.parse)(e),b.trim(e)}catch(o){if(o.name!=="SyntaxError")throw o}return(a||JSON.stringify)(e)}var jm={transitional:Wn,adapter:["xhr","http","fetch"],transformRequest:[function(t,a){let o=a.getContentType()||"",r=o.indexOf("application/json")>-1,n=b.isObject(t);if(n&&b.isHTMLForm(t)&&(t=new FormData(t)),b.isFormData(t))return r?JSON.stringify(nc(t)):t;if(b.isArrayBuffer(t)||b.isBuffer(t)||b.isStream(t)||b.isFile(t)||b.isBlob(t)||b.isReadableStream(t))return t;if(b.isArrayBufferView(t))return t.buffer;if(b.isURLSearchParams(t))return a.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),t.toString();let l;if(n){let i=Yn(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return Vm(t,i).toString();if((l=b.isFileList(t))||o.indexOf("multipart/form-data")>-1){let u=Yn(this,"env"),c=u&&u.FormData;return $o(l?{"files[]":t}:t,c&&new c,i)}}return n||r?(a.setContentType("application/json",!1),iT(t)):t}],transformResponse:[function(t){let a=Yn(this,"transitional")||jm.transitional,o=a&&a.forcedJSONParsing,r=Yn(this,"responseType"),n=r==="json";if(b.isResponse(t)||b.isReadableStream(t))return t;if(t&&b.isString(t)&&(o&&!r||n)){let l=!(a&&a.silentJSONParsing)&&n;try{return JSON.parse(t,Yn(this,"parseReviver"))}catch(i){if(l)throw i.name==="SyntaxError"?D.from(i,D.ERR_BAD_RESPONSE,this,null,Yn(this,"response")):i}}return t}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:ze.classes.FormData,Blob:ze.classes.Blob},validateStatus:function(t){return t>=200&&t<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};b.forEach(["delete","get","head","post","put","patch","query"],e=>{jm.headers[e]={}});var Kn=jm;function El(e,t){let a=this||Kn,o=t||a,r=Ve.from(o.headers),n=o.data;return b.forEach(e,function(l){n=l.call(a,n,r.normalize(),t?t.status:void 0)}),r.normalize(),n}function Ol(e){return!!(e&&e.__CANCEL__)}var Xm=class extends D{constructor(t,a,o){super(t??"canceled",D.ERR_CANCELED,a,o),this.name="CanceledError",this.__CANCEL__=!0}},Ga=Xm;function Dl(e,t,a){let o=a.config.validateStatus;!a.status||!o||o(a.status)?e(a):t(new D("Request failed with status code "+a.status,a.status>=400&&a.status<500?D.ERR_BAD_REQUEST:D.ERR_BAD_RESPONSE,a.config,a.request,a))}function Qm(e){let t=/^([-+\w]{1,25}):(?:\/\/)?/.exec(e);return t&&t[1]||""}function uT(e,t){e=e||10;let a=new Array(e),o=new Array(e),r=0,n=0,s;return t=t!==void 0?t:1e3,function(i){let u=Date.now(),c=o[n];s||(s=u),a[r]=i,o[r]=u;let f=n,m=0;for(;f!==r;)m+=a[f++],f=f%e;if(r=(r+1)%e,r===n&&(n=(n+1)%e),u-s<t)return;let p=c&&u-c;return p?Math.round(m*1e3/p):void 0}}var mx=uT;function cT(e,t){let a=0,o=1e3/t,r,n,s=(u,c=Date.now())=>{a=c,r=null,n&&(clearTimeout(n),n=null),e(...u)};return[(...u)=>{let c=Date.now(),f=c-a;f>=o?s(u,c):(r=u,n||(n=setTimeout(()=>{n=null,s(r)},o-f)))},()=>r&&s(r)]}var px=cT;var Zn=(e,t,a=3)=>{let o=0,r=mx(50,250);return px(n=>{if(!n||typeof n.loaded!="number")return;let s=n.loaded,l=n.lengthComputable?n.total:void 0,i=Math.max(0,l!=null?Math.min(s,l):s),u=Math.max(0,i-o),c=r(u);o=Math.max(o,i);let f={loaded:i,total:l,progress:l?i/l:void 0,bytes:u,rate:c||void 0,estimated:c&&l?(l-i)/c:void 0,event:n,lengthComputable:l!=null,[t?"download":"upload"]:!0};e(f)},a)},Wm=(e,t)=>{let a=e!=null;return[o=>t[0]({lengthComputable:a,total:e,loaded:o}),t[1]]},Ym=(e,t=b.asap)=>(...a)=>t(()=>e(...a));var hx=ze.hasStandardBrowserEnv?((e,t)=>a=>(a=new URL(a,ze.origin),e.protocol===a.protocol&&e.host===a.host&&(t||e.port===a.port)))(new URL(ze.origin),ze.navigator&&/(msie|trident)/i.test(ze.navigator.userAgent)):()=>!0;var gx=ze.hasStandardBrowserEnv?{write(e,t,a,o,r,n,s){if(typeof document>"u")return;let l=[`${e}=${encodeURIComponent(t)}`];b.isNumber(a)&&l.push(`expires=${new Date(a).toUTCString()}`),b.isString(o)&&l.push(`path=${o}`),b.isString(r)&&l.push(`domain=${r}`),n===!0&&l.push("secure"),b.isString(s)&&l.push(`SameSite=${s}`),document.cookie=l.join("; ")},read(e){if(typeof document>"u")return null;let t=document.cookie.split(";");for(let a=0;a<t.length;a++){let o=t[a].replace(/^\s+/,""),r=o.indexOf("=");if(r!==-1&&o.slice(0,r)===e)try{return decodeURIComponent(o.slice(r+1))}catch{return o.slice(r+1)}}return null},remove(e){this.write(e,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function Km(e){return typeof e!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(e)}function Zm(e,t){if(!t)return e;let a=e.length;for(;a>0&&e.charCodeAt(a-1)===47;)a--;return e.slice(0,a)+"/"+t.replace(/^\/+/,"")}var dT=/^https?:(?!\/\/)/i,fT=/[\t\n\r]/g;function mT(e){let t=0;for(;t<e.length&&e.charCodeAt(t)<=32;)t++;return e.slice(t)}function pT(e){return mT(e).replace(fT,"")}function hT(e){return e&&e.replace(/(^|&)([^=&]*=)?[^&]+/g,(t,a,o="")=>`${a}${o}${Tl}`)}function gT(e){let t=e.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Tl}@`),a=t.indexOf("#"),r=(a===-1?t:t.slice(0,a)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Tl}`);return a===-1?r:`${r}#${hT(t.slice(a+1))}`}function yx(e,t){if(typeof e=="string"){let a=pT(e);if(dT.test(a))throw new D(`Invalid URL ${JSON.stringify(gT(a))}: missing "//" after protocol`,D.ERR_INVALID_URL,t)}}function Pl(e,t,a,o){yx(t,o);let r=!Km(t);return e&&(r||a===!1)?(yx(e,o),Zm(e,t)):t}var vx=e=>e instanceof Ve?{...e}:e,yT=e=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(e).concat(Object.getOwnPropertySymbols(e).filter(t=>Object.getOwnPropertyDescriptor(e,t).enumerable)):Object.keys(e);function Ra(e,t){e=e||{},t=t||{};let a=Object.create(null);Object.defineProperty(a,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function o(c,f,m,p){return b.isPlainObject(c)&&b.isPlainObject(f)?b.merge.call({caseless:p},c,f):b.isPlainObject(f)?b.merge({},f):b.isArray(f)?f.slice():f}function r(c,f,m,p){if(b.isUndefined(f)){if(!b.isUndefined(c))return o(void 0,c,m,p)}else return o(c,f,m,p)}function n(c,f){if(!b.isUndefined(f))return o(void 0,f)}function s(c,f){if(b.isUndefined(f)){if(!b.isUndefined(c))return o(void 0,c)}else return o(void 0,f)}function l(c){let f=b.hasOwnProp(t,"transitional")?t.transitional:void 0;if(!b.isUndefined(f))if(b.isPlainObject(f)){if(b.hasOwnProp(f,c))return f[c]}else return;let m=b.hasOwnProp(e,"transitional")?e.transitional:void 0;if(b.isPlainObject(m)&&b.hasOwnProp(m,c))return m[c]}function i(c,f,m){if(b.hasOwnProp(t,m))return o(c,f);if(b.hasOwnProp(e,m))return o(void 0,c)}let u={url:n,method:n,data:n,baseURL:s,transformRequest:s,transformResponse:s,paramsSerializer:s,timeout:s,timeoutMessage:s,withCredentials:s,withXSRFToken:s,adapter:s,responseType:s,xsrfCookieName:s,xsrfHeaderName:s,onUploadProgress:s,onDownloadProgress:s,decompress:s,maxContentLength:s,maxBodyLength:s,beforeRedirect:s,transport:s,httpAgent:s,httpsAgent:s,cancelToken:s,socketPath:s,allowedSocketPaths:s,responseEncoding:s,validateStatus:i,headers:(c,f,m)=>r(vx(c),vx(f),m,!0)};return b.forEach(yT({...e,...t}),function(f){if(f==="__proto__"||f==="constructor"||f==="prototype")return;let m=b.hasOwnProp(u,f)?u[f]:r,p=b.hasOwnProp(e,f)?e[f]:void 0,x=b.hasOwnProp(t,f)?t[f]:void 0,v=m(p,x,f);b.isUndefined(v)&&m!==i||(a[f]=v)}),b.hasOwnProp(t,"validateStatus")&&b.isUndefined(t.validateStatus)&&l("validateStatusUndefinedResolves")===!1&&(b.hasOwnProp(e,"validateStatus")?a.validateStatus=o(void 0,e.validateStatus):delete a.validateStatus),a}var vT=["content-type","content-length"];function Jm(e,t,a){if(a!=="content-only"){e.set(t);return}Object.entries(t||{}).forEach(([o,r])=>{vT.includes(o.toLowerCase())&&e.set(o,r)})}var bT=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16)));function kT(e){let t=Ra({},e),a=m=>b.hasOwnProp(t,m)?t[m]:void 0,o=a("data"),r=a("withXSRFToken"),n=a("xsrfHeaderName"),s=a("xsrfCookieName"),l=a("headers"),i=a("auth"),u=a("baseURL"),c=a("allowAbsoluteUrls"),f=a("url");if(t.headers=l=Ve.from(l),t.url=Rl(Pl(u,f,c,t),a("params"),a("paramsSerializer")),i){let m=b.getSafeProp(i,"username")||"",p=b.getSafeProp(i,"password")||"";try{l.set("Authorization","Basic "+btoa(m+":"+(p?bT(p):"")))}catch(x){throw D.from(x,D.ERR_BAD_OPTION_VALUE,e)}}if(b.isFormData(o)&&(ze.hasStandardBrowserEnv||ze.hasStandardBrowserWebWorkerEnv||b.isReactNative(o)?l.setContentType(void 0):b.isFunction(o.getHeaders)&&Jm(l,o.getHeaders(),a("formDataHeaderPolicy"))),ze.hasStandardBrowserEnv&&(b.isFunction(r)&&(r=r(t)),r===!0||r==null&&hx(t.url))){let p=n&&s&&gx.read(s);p&&l.set(n,p)}return t}var sc=kT;var xT=typeof XMLHttpRequest<"u",bx=xT&&function(e){return new Promise(function(a,o){let r=sc(e),n=r.data,s=Ve.from(r.headers).normalize(),{responseType:l,onUploadProgress:i,onDownloadProgress:u}=r,c,f,m,p,x;function v(){p&&p(),x&&x(),r.cancelToken&&r.cancelToken.unsubscribe(c),r.signal&&r.signal.removeEventListener("abort",c)}let y=new XMLHttpRequest;y.open(r.method.toUpperCase(),r.url,!0),y.timeout=r.timeout;function d(){if(!y)return;let g=Ve.from("getAllResponseHeaders"in y&&y.getAllResponseHeaders()),C={data:!l||l==="text"||l==="json"?y.responseText:y.response,status:y.status,statusText:y.statusText,headers:g,config:e,request:y};Dl(function(S){a(S),v()},function(S){o(S),v()},C),y=null}"onloadend"in y?y.onloadend=d:y.onreadystatechange=function(){!y||y.readyState!==4||y.status===0&&!(y.responseURL&&y.responseURL.startsWith("file:"))||setTimeout(d)},y.onabort=function(){y&&(o(new D("Request aborted",D.ECONNABORTED,e,y)),v(),y=null)},y.onerror=function(k){let C=k&&k.message?k.message:"Network Error",w=new D(C,D.ERR_NETWORK,e,y);w.event=k||null,o(w),v(),y=null},y.ontimeout=function(){let k=r.timeout?"timeout of "+r.timeout+"ms exceeded":"timeout exceeded",C=r.transitional||Wn;r.timeoutErrorMessage&&(k=r.timeoutErrorMessage),o(new D(k,C.clarifyTimeoutError?D.ETIMEDOUT:D.ECONNABORTED,e,y)),v(),y=null},n===void 0&&s.setContentType(null),"setRequestHeader"in y&&b.forEach(ac(s),function(k,C){y.setRequestHeader(C,k)}),b.isUndefined(r.withCredentials)||(y.withCredentials=!!r.withCredentials),l&&l!=="json"&&(y.responseType=r.responseType),u&&([m,x]=Zn(u,!0),y.addEventListener("progress",m)),i&&y.upload&&([f,p]=Zn(i),y.upload.addEventListener("progress",f),y.upload.addEventListener("loadend",p)),(r.cancelToken||r.signal)&&(c=g=>{y&&(o(!g||g.type?new Ga(null,e,y):g),y.abort(),v(),y=null)},r.cancelToken&&r.cancelToken.subscribe(c),r.signal&&(r.signal.aborted?c():r.signal.addEventListener("abort",c)));let h=Qm(r.url);if(h&&!ze.protocols.includes(h)){o(new D("Unsupported protocol "+h+":",D.ERR_BAD_REQUEST,e)),v();return}y.send(n||null)})};var ST=(e,t)=>{if(e=e?e.filter(Boolean):[],!t&&!e.length)return;let a=new AbortController,o=!1,r=function(i){if(!o){o=!0,s();let u=i instanceof Error?i:this.reason;a.abort(u instanceof D?u:new Ga(u instanceof Error?u.message:u))}},n=t&&setTimeout(()=>{n=null,r(new D(`timeout of ${t}ms exceeded`,D.ETIMEDOUT))},t),s=()=>{e&&(n&&clearTimeout(n),n=null,e.forEach(i=>{i.unsubscribe?i.unsubscribe(r):i.removeEventListener("abort",r)}),e=null)};e.forEach(i=>{if(!o){if(i.aborted){r.call(i);return}i.addEventListener("abort",r,{once:!0})}});let{signal:l}=a;return l.unsubscribe=()=>b.asap(s),l},kx=ST;var LT=function*(e,t){let a=e.byteLength;if(!t||a<t){yield e;return}let o=0,r;for(;o<a;)r=o+t,yield e.slice(o,r),o=r},CT=async function*(e,t){for await(let a of IT(e))yield*LT(a,t)},IT=async function*(e){if(e[Symbol.asyncIterator]){yield*e;return}let t=e.getReader();try{for(;;){let{done:a,value:o}=await t.read();if(a)break;yield o}}finally{await t.cancel()}},$m=(e,t,a,o)=>{let r=CT(e,t),n=0,s,l=i=>{s||(s=!0,o&&o(i))};return new ReadableStream({async pull(i){try{let{done:u,value:c}=await r.next();if(u){l(),i.close();return}let f=c.byteLength;if(a){let m=n+=f;a(m)}i.enqueue(new Uint8Array(c))}catch(u){throw l(u),u}},cancel(i){return l(i),r.return()}},{highWaterMark:2})};var xx=e=>e>=48&&e<=57||e>=65&&e<=70||e>=97&&e<=102,Lx=(e,t,a)=>t+2<a&&xx(e.charCodeAt(t+1))&&xx(e.charCodeAt(t+2)),Sx=e=>e<=57?e-48:(e&223)-55,wT=e=>e>=65&&e<=90||e>=97&&e<=122||e>=48&&e<=57||e===43||e===47||e===45||e===95,AT=e=>e===9||e===10||e===12||e===13||e===32,TT=e=>{let t=Math.floor(e/4),a=e%4;return t*3+(a===2?1:a===3?2:0)},RT=e=>{let t=e.length,a=0;return t>0&&e.charCodeAt(t-1)===61&&(a++,t>1&&e.charCodeAt(t-2)===61&&a++),Math.floor((t-a)*3/4)},ET=e=>{let t=e.length,a=0,o=0,r=!1;for(let n=0;n<t;n++){let s=e.charCodeAt(n);if(s===37&&Lx(e,n,t)&&(s=Sx(e.charCodeAt(n+1))*16+Sx(e.charCodeAt(n+2)),n+=2),!AT(s)){if(s===61){o++;continue}if(!wT(s)||o>0){r=!0;continue}a++}}return r||o>2||o>0&&(a+o)%4!==0||a%4===1?RT(e):TT(a)},OT=(e,t)=>{if(!e||typeof e!="string"||!e.startsWith("data:"))return 0;let a=e.indexOf(",");if(a<0)return 0;let o=e.slice(5,a),r=e.slice(a+1);if(/;base64/i.test(o))return t(r);let s=0;for(let l=0,i=r.length;l<i;l++){let u=r.charCodeAt(l);if(u===37&&Lx(r,l,i))s+=1,l+=2;else if(u<128)s+=1;else if(u<2048)s+=2;else if(u>=55296&&u<=56319&&l+1<i){let c=r.charCodeAt(l+1);c>=56320&&c<=57343?(s+=4,l++):s+=3}else s+=3}return s};function ep(e){let t=typeof e=="string"?e.indexOf("#"):-1;return OT(t===-1?e:e.slice(0,t),ET)}var Jn="1.19.0";var Cx=64*1024,{isFunction:lc}=b,DT=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16))),Ix=e=>{if(!b.isString(e))return e;try{return decodeURIComponent(e)}catch{return e}},wx=(e,...t)=>{try{return!!e(...t)}catch{return!1}},PT=e=>{let t=e.indexOf("://"),a=e;return t!==-1&&(a=a.slice(t+3)),a.includes("@")||a.includes(":")},MT=e=>{let t=b.global!==void 0&&b.global!==null?b.global:globalThis,{ReadableStream:a,TextEncoder:o}=t;e=b.merge.call({skipUndefined:!0},{Request:t.Request,Response:t.Response},e);let{fetch:r,Request:n,Response:s}=e,l=r?lc(r):typeof fetch=="function",i=lc(n),u=lc(s);if(!l)return!1;let c=l&&lc(a),f=l&&(typeof o=="function"?(d=>h=>d.encode(h))(new o):async d=>new Uint8Array(await new n(d).arrayBuffer())),m=i&&c&&wx(()=>{let d=!1,h=new n(ze.origin,{body:new a,method:"POST",get duplex(){return d=!0,"half"}}),g=h.headers.has("Content-Type");return h.body!=null&&h.body.cancel(),d&&!g}),p=u&&c&&wx(()=>b.isReadableStream(new s("").body)),x={stream:p&&(d=>d.body)};l&&["text","arrayBuffer","blob","formData","stream"].forEach(d=>{!x[d]&&(x[d]=(h,g)=>{let k=h&&h[d];if(k)return k.call(h);throw new D(`Response type '${d}' is not supported`,D.ERR_NOT_SUPPORT,g)})});let v=async d=>{if(d==null)return 0;if(b.isBlob(d))return d.size;if(b.isSpecCompliantForm(d))return(await new n(ze.origin,{method:"POST",body:d}).arrayBuffer()).byteLength;if(b.isArrayBufferView(d)||b.isArrayBuffer(d))return d.byteLength;if(b.isURLSearchParams(d)&&(d=d+""),b.isString(d))return(await f(d)).byteLength},y=async(d,h)=>{let g=b.toFiniteNumber(d.getContentLength());return g??v(h)};return async d=>{let{url:h,method:g,data:k,signal:C,cancelToken:w,timeout:S,onDownloadProgress:L,onUploadProgress:P,responseType:O,headers:j,withCredentials:Ce="same-origin",fetchOptions:q,maxContentLength:U,maxBodyLength:M}=sc(d),z=b.isNumber(U)&&U>-1,ie=b.isNumber(M)&&M>-1,E=Y=>b.hasOwnProp(d,Y)?d[Y]:void 0,Rt=r||fetch;O=O?(O+"").toLowerCase():"text";let Ie=kx([C,w&&w.toAbortSignal()],S),$=null,De=Ie&&Ie.unsubscribe&&(()=>{Ie.unsubscribe()}),ye,ve=null,Ct=()=>new D("Request body larger than maxBodyLength limit",D.ERR_BAD_REQUEST,d,$);try{let Y,ee=E("auth");if(ee){let G=b.getSafeProp(ee,"username")||"",le=b.getSafeProp(ee,"password")||"";Y={username:G,password:le}}if(PT(h)){let G=new URL(h,ze.origin);if(!Y&&(G.username||G.password)){let le=Ix(G.username),dt=Ix(G.password);Y={username:le,password:dt}}(G.username||G.password)&&(G.username="",G.password="",h=G.href)}if(Y&&(j.delete("authorization"),j.set("Authorization","Basic "+btoa(DT((Y.username||"")+":"+(Y.password||""))))),z&&typeof h=="string"&&h.startsWith("data:")&&ep(h)>U)throw new D("maxContentLength size of "+U+" exceeded",D.ERR_BAD_RESPONSE,d,$);if(ie&&g!=="get"&&g!=="head"){let G=await v(k);if(typeof G=="number"&&isFinite(G)&&(ye=G,G>M))throw Ct()}let Et=ie&&(b.isReadableStream(k)||b.isStream(k)),ct=(G,le,dt)=>$m(G,Cx,Qa=>{if(ie&&Qa>M)throw ve=Ct();le&&le(Qa)},dt);if(m&&g!=="get"&&g!=="head"&&(P||Et)){if(ye=ye??await y(j,k),ye!==0||Et){let G=new n(h,{method:"POST",body:k,duplex:"half"}),le;if(b.isFormData(k)&&(le=G.headers.get("content-type"))&&j.setContentType(le),G.body){let[dt,Qa]=P&&Wm(ye,Zn(Ym(P)))||[];k=ct(G.body,dt,Qa)}}}else if(Et&&!i&&c&&g!=="get"&&g!=="head")k=ct(k);else if(Et&&i&&!m&&g!=="get"&&g!=="head")throw new D("Stream request bodies are not supported by the current fetch implementation",D.ERR_NOT_SUPPORT,d,$);b.isString(Ce)||(Ce=Ce?"include":"omit");let tt=i&&"credentials"in n.prototype;if(b.isFormData(k)){let G=j.getContentType();G&&/^multipart\/form-data/i.test(G)&&!/boundary=/i.test(G)&&j.delete("content-type")}j.set("User-Agent","axios/"+Jn,!1);let Bt={...q,signal:Ie,method:g.toUpperCase(),headers:ac(j.normalize()),body:k,duplex:"half",credentials:tt?Ce:void 0};$=i&&new n(h,Bt);let at=await(i?Rt($,q):Rt(h,Bt)),we=Ve.from(at.headers);if(z){let G=b.toFiniteNumber(we.getContentLength());if(G!=null&&G>U)throw new D("maxContentLength size of "+U+" exceeded",D.ERR_BAD_RESPONSE,d,$)}let Te=p&&(O==="stream"||O==="response");if(p&&at.body&&(L||z||Te&&De)){let G={};["status","statusText","headers"].forEach(Wa=>{G[Wa]=at[Wa]});let le=b.toFiniteNumber(we.getContentLength()),[dt,Qa]=L&&Wm(le,Zn(Ym(L),!0))||[],Xr=0,Mc=Wa=>{if(z&&(Xr=Wa,Xr>U))throw new D("maxContentLength size of "+U+" exceeded",D.ERR_BAD_RESPONSE,d,$);dt&&dt(Wa)};at=new s($m(at.body,Cx,Mc,()=>{Qa&&Qa(),De&&De()}),G)}O=O||"text";let ue=await x[b.findKey(x,O)||"text"](at,d);if(z&&!p&&!Te){let G;if(ue!=null&&(typeof ue.byteLength=="number"?G=ue.byteLength:typeof ue.size=="number"?G=ue.size:typeof ue=="string"&&(G=typeof o=="function"?new o().encode(ue).byteLength:ue.length)),typeof G=="number"&&G>U)throw new D("maxContentLength size of "+U+" exceeded",D.ERR_BAD_RESPONSE,d,$)}return!Te&&De&&De(),await new Promise((G,le)=>{Dl(G,le,{data:ue,headers:Ve.from(at.headers),status:at.status,statusText:at.statusText,config:d,request:$})})}catch(Y){if(De&&De(),Ie&&Ie.aborted&&Ie.reason instanceof D){let ee=Ie.reason;throw ee.config=d,$&&(ee.request=$),Y!==ee&&Object.defineProperty(ee,"cause",{__proto__:null,value:Y,writable:!0,enumerable:!1,configurable:!0}),ee}if(ve)throw $&&!ve.request&&(ve.request=$),ve;if(Y instanceof D)throw $&&!Y.request&&(Y.request=$),Y;if(Y&&Y.name==="TypeError"&&/Load failed|fetch/i.test(Y.message)){let ee=new D("Network Error",D.ERR_NETWORK,d,$,Y&&Y.response);throw Object.defineProperty(ee,"cause",{__proto__:null,value:Y.cause||Y,writable:!0,enumerable:!1,configurable:!0}),ee}throw D.from(Y,Y&&Y.code,d,$,Y&&Y.response)}}},BT=new Map,tp=e=>{let t=e&&e.env||{},{fetch:a,Request:o,Response:r}=t,n=[o,r,a],s=n.length,l=s,i,u,c=BT;for(;l--;)i=n[l],u=c.get(i),u===void 0&&c.set(i,u=l?new Map:MT(t)),c=u;return u},zO=tp();var ap={http:Jo,xhr:bx,fetch:{get:tp}};b.forEach(ap,(e,t)=>{if(e){try{Object.defineProperty(e,"name",{__proto__:null,value:t})}catch{}Object.defineProperty(e,"adapterName",{__proto__:null,value:t})}});var Ax=e=>`- ${e}`,qT=e=>b.isFunction(e)||e===null||e===!1;function NT(e,t){e=b.isArray(e)?e:[e];let{length:a}=e,o,r,n={};for(let s=0;s<a;s++){o=e[s];let l;if(r=o,!qT(o)&&(r=ap[(l=String(o)).toLowerCase()],r===void 0))throw new D(`Unknown adapter '${l}'`);if(r&&(b.isFunction(r)||(r=r.get(t))))break;n[l||"#"+s]=r}if(!r){let s=Object.entries(n).map(([i,u])=>`adapter ${i} `+(u===!1?"is not supported by the environment":"is not available in the build")),l=a?s.length>1?`since :
`+s.map(Ax).join(`
`):" "+Ax(s[0]):"as no adapter specified";throw new D("There is no suitable adapter to dispatch the request "+l,D.ERR_NOT_SUPPORT)}return r}var ic={getAdapter:NT,adapters:ap};function op(e){if(e.cancelToken&&e.cancelToken.throwIfRequested(),e.signal&&e.signal.aborted)throw new Ga(null,e)}function Ml(e){return op(e),e.headers=Ve.from(e.headers),e.data=El.call(e,e.transformRequest),["post","put","patch"].indexOf(e.method)!==-1&&e.headers.setContentType("application/x-www-form-urlencoded",!1),ic.getAdapter(e.adapter||Kn.adapter,e)(e).then(function(o){op(e),e.response=o;try{o.data=El.call(e,e.transformResponse,o)}finally{delete e.response}return o.headers=Ve.from(o.headers),o},function(o){if(!Ol(o)&&(op(e),o&&o.response)){e.response=o.response;try{o.response.data=El.call(e,e.transformResponse,o.response)}finally{delete e.response}o.response.headers=Ve.from(o.response.headers)}return Promise.reject(o)})}var uc={};["object","boolean","number","function","string","symbol"].forEach((e,t)=>{uc[e]=function(o){return typeof o===e||"a"+(t<1?"n ":" ")+e}});var Tx={};uc.transitional=function(t,a,o){function r(n,s){return"[Axios v"+Jn+"] Transitional option '"+n+"'"+s+(o?". "+o:"")}return(n,s,l)=>{if(t===!1)throw new D(r(s," has been removed"+(a?" in "+a:"")),D.ERR_DEPRECATED);return a&&!Tx[s]&&(Tx[s]=!0,console.warn(r(s," has been deprecated since v"+a+" and will be removed in the near future"))),t?t(n,s,l):!0}};uc.spelling=function(t){return(a,o)=>(console.warn(`${o} is likely a misspelling of ${t}`),!0)};function UT(e,t,a){if(typeof e!="object"||e===null)throw new D("options must be an object",D.ERR_BAD_OPTION_VALUE);let o=Object.keys(e),r=o.length;for(;r-- >0;){let n=o[r],s=Object.prototype.hasOwnProperty.call(t,n)?t[n]:void 0;if(s){let l=e[n],i=l===void 0||s(l,n,e);if(i!==!0)throw new D("option "+n+" must be "+i,D.ERR_BAD_OPTION_VALUE);continue}if(a!==!0)throw new D("Unknown option "+n,D.ERR_BAD_OPTION)}}var Bl={assertOptions:UT,validators:uc};var At=Bl.validators,$n=class{constructor(t){this.defaults=t||{},this.interceptors={request:new zm,response:new zm}}async request(t,a){try{return await this._request(t,a)}catch(o){if(o instanceof Error){let r={};Error.captureStackTrace?Error.captureStackTrace(r):r=new Error;let n=(()=>{if(!r.stack)return"";let s=r.stack.indexOf(`
`);return s===-1?"":r.stack.slice(s+1)})();try{if(!o.stack)o.stack=n;else if(n){let s=n.indexOf(`
`),l=s===-1?-1:n.indexOf(`
`,s+1),i=l===-1?"":n.slice(l+1);String(o.stack).endsWith(i)||(o.stack+=`
`+n)}}catch{}}throw o}}_request(t,a){typeof t=="string"?(a=a||{},a.url=t):a=t||{},a=Ra(this.defaults,a);let{transitional:o,paramsSerializer:r,headers:n}=a;o!==void 0&&Bl.assertOptions(o,{silentJSONParsing:At.transitional(At.boolean),forcedJSONParsing:At.transitional(At.boolean),clarifyTimeoutError:At.transitional(At.boolean),legacyInterceptorReqResOrdering:At.transitional(At.boolean),advertiseZstdAcceptEncoding:At.transitional(At.boolean),validateStatusUndefinedResolves:At.transitional(At.boolean)},!1),r!=null&&(b.isFunction(r)?a.paramsSerializer={serialize:r}:Bl.assertOptions(r,{encode:At.function,serialize:At.function},!0)),a.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?a.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:a.allowAbsoluteUrls=!0),Bl.assertOptions(a,{baseUrl:At.spelling("baseURL"),withXsrfToken:At.spelling("withXSRFToken")},!0),a.method=(a.method||this.defaults.method||"get").toLowerCase();let s=n&&b.merge(n.common,n[a.method]);n&&b.forEach(["delete","get","head","post","put","patch","query","common"],x=>{delete n[x]}),a.headers=Ve.concat(s,n);let l=[],i=!0;this.interceptors.request.forEach(function(v){if(typeof v.runWhen=="function"&&v.runWhen(a)===!1)return;i=i&&v.synchronous;let y=a.transitional||Wn;y&&y.legacyInterceptorReqResOrdering?l.unshift(v.fulfilled,v.rejected):l.push(v.fulfilled,v.rejected)});let u=[];this.interceptors.response.forEach(function(v){u.push(v.fulfilled,v.rejected)});let c,f=0,m;if(!i){let x=[Ml.bind(this),void 0];for(x.unshift(...l),x.push(...u),m=x.length,c=Promise.resolve(a);f<m;)c=c.then(x[f++],x[f++]);return c}m=l.length;let p=a;for(;f<m;){let x=l[f++],v=l[f++];try{p=x?x(p):p}catch(y){if(!v){c=Promise.reject(y);break}try{let d=v.call(this,y);b.isThenable(d)&&(c=Promise.resolve(d).then(()=>Ml.call(this,p)))}catch(d){c=Promise.reject(d)}break}}if(!c)try{c=Ml.call(this,p)}catch(x){c=Promise.reject(x)}for(f=0,m=u.length;f<m;)c=c.then(u[f++],u[f++]);return c}getUri(t){t=Ra(this.defaults,t);let a=Pl(t.baseURL,t.url,t.allowAbsoluteUrls,t);return Rl(a,t.params,t.paramsSerializer)}};b.forEach(["delete","get","head","options"],function(t){$n.prototype[t]=function(a,o){return this.request(Ra(o||{},{method:t,url:a,data:o&&b.hasOwnProp(o,"data")?o.data:void 0}))}});b.forEach(["post","put","patch","query"],function(t){function a(o){return function(n,s,l){return this.request(Ra(l||{},{method:t,headers:o?{"Content-Type":"multipart/form-data"}:{},url:n,data:s}))}}$n.prototype[t]=a(),t!=="query"&&($n.prototype[t+"Form"]=a(!0))});var _l=$n;var rp=class e{constructor(t){if(typeof t!="function")throw new TypeError("executor must be a function.");let a;this.promise=new Promise(function(n){a=n});let o=this;this.promise.then(r=>{if(!o._listeners)return;let n=o._listeners.length;for(;n-- >0;)o._listeners[n](r);o._listeners=null}),this.promise.then=r=>{let n,s=new Promise(l=>{o.subscribe(l),n=l}).then(r);return s.cancel=function(){o.unsubscribe(n)},s},t(function(n,s,l){o.reason||(o.reason=new Ga(n,s,l),a(o.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(t){if(this.reason){t(this.reason);return}this._listeners?this._listeners.push(t):this._listeners=[t]}unsubscribe(t){if(!this._listeners)return;let a=this._listeners.indexOf(t);a!==-1&&this._listeners.splice(a,1)}toAbortSignal(){let t=new AbortController,a=o=>{t.abort(o)};return this.subscribe(a),t.signal.unsubscribe=()=>this.unsubscribe(a),t.signal}static source(){let t;return{token:new e(function(r){t=r}),cancel:t}}},Rx=rp;function np(e){return function(a){return e.apply(null,a)}}function sp(e){return b.isObject(e)&&e.isAxiosError===!0}var lp={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(lp).forEach(([e,t])=>{lp[t]=e});var Ex=lp;function Ox(e){let t=new _l(e),a=Ll(_l.prototype.request,t);return b.extend(a,_l.prototype,t,{allOwnKeys:!0}),b.extend(a,t,null,{allOwnKeys:!0}),a.create=function(r){return Ox(Ra(e,r))},a}var et=Ox(Kn);et.Axios=_l;et.CanceledError=Ga;et.CancelToken=Rx;et.isCancel=Ol;et.VERSION=Jn;et.toFormData=$o;et.AxiosError=D;et.Cancel=et.CanceledError;et.all=function(t){return Promise.all(t)};et.spread=np;et.isAxiosError=sp;et.mergeConfig=Ra;et.AxiosHeaders=Ve;et.formToJSON=e=>nc(b.isHTMLForm(e)?new FormData(e):e);et.getAdapter=ic.getAdapter;et.HttpStatusCode=Ex;et.default=et;var cc=et;var{Axios:qD,AxiosError:ND,CanceledError:UD,isCancel:zD,CancelToken:HD,VERSION:FD,all:GD,Cancel:VD,isAxiosError:jD,spread:XD,toFormData:QD,AxiosHeaders:WD,HttpStatusCode:YD,formToJSON:KD,getAdapter:ZD,mergeConfig:JD,create:$D}=cc;var Va=cc.create({baseURL:"/",withCredentials:!0,timeout:2e4});Va.interceptors.request.use(e=>{let t=new URL(e.url??"",window.location.origin);if(t.origin!==window.location.origin||!t.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("\u76D8\u70B9\u63A5\u53E3\u5730\u5740\u65E0\u6548");return e});Va.interceptors.response.use(e=>e,e=>((e?.response?.status===401||e?.response?.status===403&&e?.config?.method==="get")&&(String(e?.config?.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:e.response.status}))),Promise.reject(e)));function Ea(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let e=crypto.getRandomValues(new Uint8Array(16));e[6]=e[6]&15|64,e[8]=e[8]&63|128;let t=Array.from(e,a=>a.toString(16).padStart(2,"0")).join("");return[t.slice(0,8),t.slice(8,12),t.slice(12,16),t.slice(16,20),t.slice(20)].join("-")}var Dx=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C"],es=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var ql=["\u7535\u6C14","\u6696\u901A","\u5F31\u7535","\u6D88\u9632","EHS","\u571F\u5EFA"];function Px(e){let t=Array.isArray(e)?e:typeof e=="string"?e.split(/[、,，;；/]/u):[],a=o=>({\u5B89\u5168:"EHS",\u5B89\u5168\u4E0E\u73AF\u5883:"EHS",\u4F9B\u914D\u7535:"\u7535\u6C14"})[o]||o;return ql.filter(o=>t.some(r=>typeof r=="string"&&a(r.trim().toUpperCase())===o))}function ip(e){return e==="building_admin"||e==="professional_engineer"?es:e==="inventory_admin"||e==="purchase_applicant"?Dx:null}function Mx(e,t,a){let o=ip(e);return o?o.includes(t)?a===void 0?!0:Array.isArray(a)&&a.length>0&&a.length<=o.length&&a[0]===t&&new Set(a).size===a.length&&a.every(r=>o.includes(r)):!1:a===void 0&&t===null}var Ux=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],cp="/risk-inspection-dashboard/cross",zT=[{path:"/nantong-base",label:"\u57FA\u5730\u95E8\u6237",group:"platform"},{path:"/operations-architecture",label:"\u4E1A\u52A1\u67B6\u6784",group:"platform"},{path:"/today-focus-checklist",label:"\u4ECA\u65E5\u91CD\u70B9",group:"operations"},{path:"/today-operations-panorama",label:"\u4ECA\u65E5\u822A\u56FE",group:"operations"},{path:"/monthly-operations",label:"\u667A\u8231\u6708\u89C8",group:"operations"},{path:"/campus-operations-dashboard",label:"\u4E3B\u53D8\u8FD0\u884C",group:"operations"},{path:"/monthly-schedule",label:"\u6392\u73ED\u4E2D\u5FC3",group:"people"},{path:"/organization",label:"\u7EC4\u7EC7\u67B6\u6784",group:"people"},{path:"/training-certification-management",label:"\u57F9\u8BAD\u6301\u8BC1",group:"people"},{path:"/construction-management",label:"\u65BD\u5DE5\u7BA1\u7406",group:"safety"},{path:"/risk-inspection-dashboard",label:"\u98CE\u9669\u6392\u67E5",group:"safety"},{path:cp,label:"\u4EA4\u53C9\u4E92\u67E5\u4E92\u7EA0",group:"safety"},{path:"/quality-assessment",label:"\u8D28\u91CF\u8BC4\u4F30",group:"safety"},{path:"/monthly-alarm-overview",label:"\u6708\u5EA6\u544A\u8B66\u603B\u89C8",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"\u5B6A\u751F\u56FE\u8C31",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"\u8BBE\u5907\u751F\u547D\u5468\u671F",group:"equipment"},{path:"/equipment-ledger-management",label:"\u8BBE\u5907\u53F0\u8D26\u7BA1\u7406",group:"equipment"},{path:"/threshold-management",label:"\u9608\u503C\u7BA1\u7406",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"\u8BBE\u5907\u8F6E\u5DE1",group:"equipment"},{path:"/purchase-inventory-management",label:"\u91C7\u8D2D\u7BA1\u7406",group:"supply"},{path:"/inventory-management",label:"\u5E93\u5B58\u7BA1\u7406",group:"supply"},{path:"/operations-tools-management",label:"\u8FD0\u7EF4\u5DE5\u5177\u7BA1\u7406",group:"supply"},{path:"/contract-management",label:"\u5408\u540C\u7BA1\u7406",group:"supply"},{path:"/operations-kb",label:"\u8FD0\u7EF4\u77E5\u8BC6\u5E93",group:"knowledge"},{path:"/file-publication",label:"\u6587\u4EF6\u53D1\u5E03",group:"knowledge"},{path:"/meeting-management",label:"\u8BAE\u4E8B\u822A\u8FF9",group:"knowledge"},{path:"/system-monthly-report",label:"\u4F53\u7CFB\u6708\u62A5",group:"knowledge"},{path:"/ali-monthly-report",label:"\u6708\u5EA6\u62A5\u544A",group:"knowledge"},{path:"/mbti-assessment",label:"\u6027\u683C\u6D4B\u8BC4",group:"people"}],Nl="/exhaust-valve-map",up=zT.map(e=>e.path),Bx=new Set([...up,Nl]);function dc(e){return Array.isArray(e)&&e.length<=Bx.size&&e.every(t=>typeof t=="string"&&Bx.has(t))&&new Set(e).size===e.length}function HT(e){return String(e||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var FT="/purchase-inventory-management";function GT(e){return e==="/purchase-inventory-management/apply/new"}var VT=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),_x=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),jT="/monthly-schedule",zx=[jT,"/today-operations-panorama",cp],XT="/construction-management",ts="/contract-management",qx="/inventory-management",Nx="/operations-tools-management";function Hx(e,t){let a=HT(t);if(a===Nl||a.startsWith(Nl+"/"))return!1;if(e==="site_member")return zx.some(n=>a===n||a.startsWith(`${n}/`))||Hx("guest",t);if(e==="admin")return!0;if(e==="guest"&&a.startsWith("/monthly-schedule/")||e==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(n=>a===n||a.startsWith(`${n}/`))||a==="/system-configuration"||a.startsWith("/system-configuration/"))return!1;if(e==="professional_admin"||e==="professional_engineer")return _x.has(a)||[...VT].some(n=>a===n||a.startsWith(`${n}/`));if(a===XT)return e!=="guest";let o=_x.has(a),r=a===FT||GT(a);return e==="editor"?!(a===ts||a.startsWith(`${ts}/`)):e==="inventory_admin"?o||a===qx||a===Nx:e==="building_admin"?o||a===qx||a===Nx||a==="/equipment-ledger-management"||a==="/equipment-lifecycle-dashboard"||r||a==="/training-certification-management"||a==="/risk-inspection-dashboard"||a==="/quality-assessment"||a==="/monthly-alarm-overview":e==="purchase_admin"?o||r||a===ts||a.startsWith(`${ts}/`):e==="purchase_applicant"?o||r:e==="duty_editor"?o:e==="supply_chain_admin"?o||r||a===ts||a.startsWith(`${ts}/`):o}function dp(e,t){return e==="site_member"&&t?.site_member===void 0?[...new Set([...dp("guest",t),...zx])]:e==="admin"?[...up]:(t?.[e]??up.filter(a=>Hx(e,a))).filter(a=>a!==Nl)}var as=["read","export","refresh"],ka=["read","create","update","delete","export","refresh"],pp=[{id:"knowledge",label:"\u8FD0\u7EF4\u77E5\u8BC6\u5E93",page:"/operations-kb",scoped:!1,actions:ka},{id:"file_publication",label:"\u6587\u4EF6\u53D1\u5E03",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"\u6587\u4EF6\u53D1\u5E03 \xB7 \u591A\u7EF4\u8868\u8BB0\u5F55",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"\u8BAE\u4E8B\u822A\u8FF9",page:"/meeting-management",scoped:!1,actions:[...ka,"notify"]},{id:"system_reports",label:"\u4F53\u7CFB\u6708\u62A5",page:"/system-monthly-report",scoped:!1,actions:[...ka,"approve"]},{id:"monthly_reports",label:"\u6708\u5EA6\u62A5\u544A",page:"/ali-monthly-report",scoped:!1,actions:[...ka,"notify"]},{id:"risk",label:"\u98CE\u9669\u6392\u67E5",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"\u8D28\u91CF\u8BC4\u4F30",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"\u6708\u5EA6\u544A\u8B66",page:"/monthly-alarm-overview",scoped:!0,actions:as},{id:"equipment_ledger",label:"\u8BBE\u5907\u53F0\u8D26",page:"/equipment-ledger-management",scoped:!0,actions:[...as,"update"]},{id:"equipment_lifecycle",label:"\u8BBE\u5907\u5168\u751F\u547D\u5468\u671F",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:as},{id:"thresholds",label:"\u9608\u503C\u7BA1\u7406",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"\u5DE1\u68C0\u7BA1\u7406",page:"/equipment-patrol-dashboard",scoped:!0,actions:as},{id:"exhaust_valves",label:"\u6392\u6C14\u9600\u5B9A\u4F4D",page:"/exhaust-valve-map",scoped:!0,actions:as},{id:"purchase",label:"\u91C7\u8D2D\u7BA1\u7406",page:"/purchase-inventory-management",scoped:!0,actions:[...ka,"approve","order","receive","notify"]},{id:"inventory",label:"\u5E93\u5B58\u4E0E\u51FA\u5165\u5E93",page:"/inventory-management",scoped:!0,actions:[...ka,"borrow","confirm","notify"]},{id:"stocktake",label:"\u5E93\u5B58\u76D8\u70B9",page:"/inventory-management",scoped:!0,actions:[...ka,"confirm"]},{id:"tools",label:"\u8FD0\u7EF4\u5DE5\u5177",page:"/operations-tools-management",scoped:!0,actions:as},{id:"contracts",label:"\u5408\u540C\u7BA1\u7406",page:"/contract-management",scoped:!0,actions:[...ka,"confirm","notify"]},{id:"base_portal",label:"\u57FA\u5730\u95E8\u6237",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"\u4E1A\u52A1\u67B6\u6784",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"\u91CD\u70B9\u4E8B\u9879\u4E0E\u65E5\u5386",page:"/today-focus-checklist",scoped:!1,actions:ka},{id:"today_operations",label:"\u4ECA\u65E5\u822A\u56FE",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"\u544A\u8B66\u4EBA\u5DE5\u6838\u5BF9",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"\u667A\u8231\u6708\u89C8",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"\u4E3B\u53D8\u8FD0\u884C",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"\u6392\u73ED\u603B\u89C8",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"\u6392\u73ED\u4E0E\u4EBA\u5458\u8C03\u6574",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"\u4EBA\u5458\u6392\u73ED\u660E\u7EC6",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"\u975E\u503C\u73ED\u4EBA\u5458\u6392\u73ED",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"\u6392\u73ED\u6838\u67E5\u4E0E\u4FEE\u590D",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"\u8BF7\u4F11\u5047\u7533\u8BF7",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"\u52A0\u73ED\u7533\u8BF7",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"\u8003\u52E4\u4E0E\u5DE5\u65F6",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"\u4EBA\u5458\u5DE5\u65F6\u4E0E\u4F11\u5047\u5206\u6790",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"\u53D8\u66F4\u4E0E\u6F14\u7EC3\u8BB0\u5F55",page:"/monthly-schedule",scoped:!1,actions:ka},{id:"change_requests",label:"\u53D8\u66F4\u7533\u8BF7",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"\u53D8\u66F4\u8BB0\u5F55\u9644\u4EF6",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"\u5F02\u5E38\u4E8B\u9879\u8DDF\u8FDB",page:"/monthly-schedule",scoped:!1,actions:ka},{id:"organization",label:"\u7EC4\u7EC7\u4E0E\u4EBA\u5458\u8D44\u6599",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"\u7EC4\u7EC7\u4EBA\u5458\u8BE6\u7EC6\u6863\u6848",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"\u6392\u73ED\u4EBA\u5458\u8BE6\u7EC6\u8D44\u6599",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"\u57F9\u8BAD\u7BA1\u7406",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"\u6301\u8BC1\u7BA1\u7406",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"\u65BD\u5DE5\u9879\u76EE\u4E0E\u8DDF\u8FDB",page:"/construction-management",scoped:!1,actions:[...ka,"confirm"]},{id:"personality",label:"\u6027\u683C\u6D4B\u8BC4",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"\u5B6A\u751F\u56FE\u8C31\u5165\u53E3",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function er(e){return pp.find(t=>t.id===e)}function mp(e,t){return e===null||Array.isArray(e)&&e.length>0&&e.length<=t.length&&e.every(a=>typeof a=="string"&&t.includes(a))&&new Set(e).size===e.length}function fc(e){if(!Array.isArray(e)||e.length>100)return!1;let t=new Set;return e.every(a=>{if(!a||typeof a!="object"||Array.isArray(a)||Object.keys(a).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof a.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(a.id)||t.has(a.id)||!["allow","deny"].includes(a.effect))return!1;t.add(a.id);let o=pp.find(r=>r.id===a.module);return!!o&&Array.isArray(a.actions)&&a.actions.length>0&&a.actions.length<=o.actions.length&&a.actions.every(r=>typeof r=="string"&&o.actions.includes(r))&&new Set(a.actions).size===a.actions.length&&mp(a.buildings,es)&&mp(a.specialties,ql)&&(o.scoped||a.buildings===null&&a.specialties===null)})}function tr(e){let a=(Array.isArray(e)?e:typeof e=="string"?e.split(/[、,，;；/]/u):[]).map(o=>typeof o=="string"?o.trim().replace(/^([abcdeh])楼$/i,(r,n)=>`${n.toUpperCase()}\u697C`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110\u7AD9"):"");return a.length&&a.every(o=>es.includes(o))?[...new Set(a)]:[]}function Mr(e){let t=Px(e),a=Array.isArray(e)?e:typeof e=="string"?e.split(/[、,，;；/]/u):[];return t.length&&t.length===a.length?t:[]}function os(e,t){if(e.module!==t.module||!e.actions.includes(t.action))return!1;let a=tr(t.building),o=Mr(t.specialty);return(e.buildings===null||a.length>0&&a.every(r=>e.buildings.includes(r)))&&(e.specialties===null||o.length>0&&o.every(r=>e.specialties.includes(r)))}function hp(e,t){if(e.effect!=="deny"||e.module!==t.module||!e.actions.includes(t.action))return!1;let a=tr(t.building),o=Mr(t.specialty);return(e.buildings===null||!a.length||a.some(r=>e.buildings.includes(r)))&&(e.specialties===null||!o.length||o.some(r=>e.specialties.includes(r)))}function Ul(e,t){if(e.role==="admin")return!0;if(t.module==="file_publication_table")return!1;if(t.module==="file_publication")return t.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(e.role);if(t.module==="organization_profile")return e.role==="editor";if(t.module==="personnel_time_insights")return!1;if(t.module==="personnel_profile")return["editor","duty_editor"].includes(e.role);if(t.module==="change_requests")return t.action==="create"&&e.role!=="site_member";if(t.module==="personality"&&t.action==="create")return e.role!=="site_member";if(t.module==="change_documents")return["editor","duty_editor"].includes(e.role);if(t.module==="change_management"&&t.action==="delete")return["editor","duty_editor"].includes(e.role);if(t.module==="personnel_schedule")return t.action==="read"?e.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(e.role);if(t.module==="non_duty_schedule")return e.role==="editor"||t.action==="read"&&e.role==="site_member";if(t.module==="schedule_diagnostics")return e.role==="editor";if(t.module==="attendance")return t.action==="read"?e.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(e.role);if(t.module==="schedule_assignments"&&t.action==="read")return["editor","duty_editor","site_member"].includes(e.role);let a=er(t.module);if(!a)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(t.module))return t.action==="read"?dp(e.role).includes(a.page):t.action==="create"&&["leave_requests","overtime_requests"].includes(t.module)?!0:t.module==="construction"?e.role==="construction_admin"||e.role==="editor"&&t.action!=="delete":["editor","duty_editor"].includes(e.role)&&!["delete","approve"].includes(t.action);if(e.role==="professional_admin"||e.role==="professional_engineer"){if(!a.scoped)return!0;let r=Mr(t.specialty);if(!r.length||!r.every(s=>e.specialties?.includes(s)))return!1;if(e.role==="professional_admin")return!0;let n=tr(t.building);return!!n.length&&n.every(s=>(e.buildings||[e.purchaseBuilding]).includes(s))}let o=["purchase","inventory","stocktake","contracts","tools"].includes(t.module);if(e.role==="editor")return t.module!=="contracts"&&(t.module==="purchase"&&t.action==="delete"||!["delete","approve","order"].includes(t.action));if(["purchase_admin","supply_chain_admin"].includes(e.role))return o;if(["building_admin","inventory_admin","purchase_applicant"].includes(e.role)){if(e.role==="purchase_applicant"&&["approve","notify","refresh"].includes(t.action))return!1;let r=e.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:e.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],n=tr(t.building);return r.includes(t.module)&&!!n.length&&n.every(s=>(e.buildings||[e.purchaseBuilding]).includes(s))}return!1}function jx(e,t){return gp(e,t,!1)}function QT(e){let t=structuredClone({role:e.role,purchaseBuilding:e.purchaseBuilding,buildings:e.buildings,specialties:e.specialties,personalRules:e.personalRules,effectiveAuthorization:e.effectiveAuthorization,permissionContext:e.permissionContext}),a=(t.personalRules===void 0||fc(t.personalRules))&&(!t.effectiveAuthorization||yp(t.effectiveAuthorization,t.role==="admin"));return o=>a?gp(t,o,!0):{allowed:!1,source:"none"}}function gp(e,t,a){let o=pp.find(u=>u.id===t.module);if(!o||!o.actions.includes(t.action)||!a&&e.personalRules!==void 0&&!fc(e.personalRules))return{allowed:!1,source:"none"};if(t.module==="inventory"&&t.action==="borrow"){let u=e.effectiveAuthorization;if(u&&!a&&!yp(u,e.role==="admin"))return{allowed:!1,source:"none"};let f=(u?[...u.overrides.rules,...u.baseline.rules,...(u.baseline.grantSnapshots||[]).flatMap(x=>[...x.baseline.rules,...x.overrides.rules,...(x.overrideLayers||[]).flatMap(v=>v.rules)])]:e.personalRules||[]).filter(x=>x.module==="inventory"&&x.actions.includes("borrow")),m=tr(t.building),p=Mr(t.specialty);if(f.length&&m.length&&p.length&&m.length*p.length>1){let x=m.flatMap(v=>p.map(y=>gp(e,{...t,building:v,specialty:y},!0)));return x.find(v=>!v.allowed)||x[0]}f.some(x=>os(x,t)||hp(x,t))||(t={...t,action:"create"})}if(e.effectiveAuthorization)return WT(e,t,a);let r=e.personalRules||[],n=r.filter(u=>os(u,t)),s=tr(t.building),l=Mr(t.specialty);if(o.scoped&&r.some(u=>u.module===t.module&&u.actions.includes(t.action)&&(u.buildings!==null&&!s.length||u.specialties!==null&&!l.length)))return{allowed:!1,source:"none"};let i=o.scoped&&s.length&&l.length?s.flatMap(u=>l.map(c=>({...t,building:u,specialty:c}))):[t];return i.some(u=>r.some(c=>c.effect==="deny"&&os(c,u)))?{allowed:!1,source:"deny"}:i.every(u=>Ul(e,u)||r.some(c=>c.effect==="allow"&&os(c,u)))?{allowed:!0,source:n.some(u=>u.effect==="allow")||!Ul(e,t)?"allow":"role"}:{allowed:!1,source:"none"}}function WT(e,t,a=!1){let o=e.effectiveAuthorization,r=er(t.module);if(!a&&!yp(o,e.role==="admin"))return{allowed:!1,source:"none"};if(e.role==="admin")return{allowed:!0,source:"role"};let n=tr(t.building),s=Mr(t.specialty),l=o.baseline.grantSnapshots||[],u=(r.scoped&&n.length&&s.length?n.flatMap(c=>s.map(f=>({...t,building:c,specialty:f}))):[t]).map(c=>{let f=Gx(o.overrides,c,e,o.baseline);if(f)return f;let m=[Vx(o.baseline,e,c),...l.map(p=>{let x={...e,purchaseBuilding:p.scope.building,buildings:p.scope.buildings,specialties:p.scope.specialties};for(let v of[...p.overrideLayers||[]].reverse().concat([p.overrides])){let y=Gx(v,c,x,p.baseline);if(y)return y}return Vx(p.baseline,x,c)})];return m.find(p=>p.allowed)||m.find(p=>p.source==="deny")||{allowed:!1,source:"none"}});return u.some(c=>!c.allowed)?{allowed:!1,source:u.some(c=>c.source==="deny")?"deny":"none"}:{allowed:!0,source:u.some(c=>c.source==="allow")?"allow":"role"}}function Fx(e,t){return!!e&&fc(e.rules)&&dc(e.pages)&&(e.nativeRole===null||Ux.includes(e.nativeRole))&&(t||e.nativeRole!=="admin")}function fp(e){return!!e&&fc(e.rules)&&dc(e.allowPages)&&dc(e.denyPages)}function yp(e,t=!1){if(!e||!["follow","independent"].includes(e.mode)||!Fx(e.baseline,t)||!fp(e.overrides))return!1;let a=e.baseline.grantSnapshots;return a===void 0||Array.isArray(a)&&a.length<=8&&a.every(o=>!!o&&Fx(o.baseline,t)&&!("grantSnapshots"in o.baseline)&&fp(o.overrides)&&(o.overrideLayers===void 0||Array.isArray(o.overrideLayers)&&o.overrideLayers.length<=8&&o.overrideLayers.every(fp))&&!!o.scope&&Mx(o.baseline.nativeRole||"guest",o.scope.building,o.scope.buildings)&&(o.scope.specialties===void 0||mp(o.scope.specialties,ql))&&(!["professional_admin","professional_engineer"].includes(o.baseline.nativeRole||"")||!!o.scope.specialties?.length))}function Xx(e,t,a){let o=er(a.module);return a.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(a.module)?e.nativeRole!==null&&Ul({...t,role:e.nativeRole},a):!o.scoped||a.module==="exhaust_valves"?!0:e.nativeRole===null?!1:Qx(e,t,a)}function Qx(e,t,a){if(e.nativeRole===null||!er(a.module).scoped)return!0;let o=t.buildings||(t.purchaseBuilding?[t.purchaseBuilding]:[]),r=tr(a.building),n=Mr(a.specialty);return(!ip(e.nativeRole)||r.length>0&&r.every(s=>o.includes(s)))&&(!["professional_admin","professional_engineer"].includes(e.nativeRole)||n.length>0&&n.every(s=>t.specialties?.includes(s)))}function Gx(e,t,a,o){let r=er(t.module).page,n=e.rules.filter(s=>os(s,t));if(e.denyPages.includes(r)||e.rules.some(s=>hp(s,t)))return{allowed:!1,source:"deny"};if(n.some(s=>s.effect==="allow"))return{allowed:!0,source:"allow"};if(t.action==="read"&&e.allowPages.includes(r)&&Xx(o,a,t))return{allowed:!0,source:"allow"}}function Vx(e,t,a){let o=e.rules.filter(n=>os(n,a));if(e.rules.some(n=>hp(n,a)))return{allowed:!1,source:"deny"};if(o.some(n=>n.effect==="allow")&&Qx(e,t,a))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(a.module)){let n=e.nativeRole!==null&&Ul({...t,role:e.nativeRole},a);return{allowed:n,source:n?"role":"none"}}let r=a.action==="read"?e.pages.includes(er(a.module).page)&&Xx(e,t,a):e.nativeRole!==null&&Ul({...t,role:e.nativeRole,personalRules:[],effectiveAuthorization:void 0},a);return{allowed:r,source:r?"role":"none"}}function Wx(e,t){return YT(QT(e),t)}function YT(e,t){return er(t.module)?er(t.module).scoped?es.some(a=>ql.some(o=>e({...t,building:a,specialty:o}).allowed)):e(t).allowed:!1}function ja(e,t,a){return!e.effectiveAuthorization||e.stocktakeReadOnly&&t!=="read"&&t!=="export"?!1:a?jx(e,{module:"stocktake",action:t,building:a.building,specialty:a.specialty}).allowed:Wx(e,{module:"stocktake",action:t})}function vo(e,t,a){return ja(e,t)&&a.every(o=>ja(e,t,o.inventory))}function mc(e,t){if(!t?.latestBulk)return!1;let a=t.latestBulk.recordIds;if(!a)return vo(e,"delete",t.lines);if(a.length!==t.latestBulk.count||new Set(a).size!==a.length)return!1;let o=a.map(r=>t.lines.find(n=>n.inventory.recordId===r));return o.every(r=>!!r)&&vo(e,"delete",o)}var H=R(W(),1);var hc=R(W());var Yx=e=>e.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),KT=e=>e.replace(/^([A-Z])|[\s-_]+(\w)/g,(t,a,o)=>o?o.toUpperCase():a.toLowerCase()),vp=e=>{let t=KT(e);return t.charAt(0).toUpperCase()+t.slice(1)},pc=(...e)=>e.filter((t,a,o)=>!!t&&t.trim()!==""&&o.indexOf(t)===a).join(" ").trim(),Kx=e=>{for(let t in e)if(t.startsWith("aria-")||t==="role"||t==="title")return!0};var zl=R(W());var Zx={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"};var Jx=(0,zl.forwardRef)(({color:e="currentColor",size:t=24,strokeWidth:a=2,absoluteStrokeWidth:o,className:r="",children:n,iconNode:s,...l},i)=>(0,zl.createElement)("svg",{ref:i,...Zx,width:t,height:t,stroke:e,strokeWidth:o?Number(a)*24/Number(t):a,className:pc("lucide",r),...!n&&!Kx(l)&&{"aria-hidden":"true"},...l},[...s.map(([u,c])=>(0,zl.createElement)(u,c)),...Array.isArray(n)?n:[n]]));var xe=(e,t)=>{let a=(0,hc.forwardRef)(({className:o,...r},n)=>(0,hc.createElement)(Jx,{ref:n,iconNode:t,className:pc(`lucide-${Yx(vp(e))}`,`lucide-${e}`,o),...r}));return a.displayName=vp(e),a};var ZT=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],Hl=xe("arrow-left",ZT);var JT=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],Fl=xe("camera",JT);var $T=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Br=xe("chevron-left",$T);var eR=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],_r=xe("chevron-right",eR);var tR=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],ar=xe("clipboard-check",tR);var aR=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],Gl=xe("download",aR);var oR=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],Vl=xe("image-off",oR);var rR=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],jl=xe("images",rR);var nR=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],Xl=xe("list-restart",nR);var sR=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],Xt=xe("loader-circle",sR);var lR=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],Ql=xe("refresh-cw",lR);var iR=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],Wl=xe("rotate-cw",iR);var uR=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Yl=xe("search",uR);var cR=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],qr=xe("x",cR);var Nr=R(W(),1);var Ur=R(te(),1),bp=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:$e("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",e),...t}));bp.displayName="Card";var kp=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:$e("flex flex-col space-y-1.5 p-6",e),...t}));kp.displayName="CardHeader";var dR=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:$e("text-2xl font-semibold leading-none tracking-tight",e),...t}));dR.displayName="CardTitle";var fR=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:$e("text-sm text-muted-foreground",e),...t}));fR.displayName="CardDescription";var mR=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:$e("p-6 pt-0",e),...t}));mR.displayName="CardContent";var pR=Nr.forwardRef(({className:e,...t},a)=>(0,Ur.jsx)("div",{ref:a,className:$e("flex items-center p-6 pt-0",e),...t}));pR.displayName="CardFooter";var $x=R(te(),1),hR=Ku("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function zr({className:e,variant:t,color:a,asChild:o=!1,...r}){return(0,$x.jsx)(o?Yu:"span",{"data-slot":"badge",className:$e(hR({variant:t,color:a}),e),...r})}var or=R(te(),1);function eS({title:e,updatedAt:t,actions:a}){return(0,or.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,or.jsxs)("div",{className:"flex items-center gap-3",children:[(0,or.jsx)(ar,{"aria-hidden":"true",className:"size-7"}),(0,or.jsxs)("div",{children:[(0,or.jsx)("h1",{className:"text-xl font-semibold",children:e}),(0,or.jsxs)("p",{className:"text-xs text-blue-100",children:["\u6570\u636E\u66F4\u65B0\u65F6\u95F4\uFF1A",t]})]})]}),a]})}var Kl="/api/inventory-management/stocktake";function xp(e,t,a){let o=new URLSearchParams({...e,id:t,variant:a});return`${Kl}/photo?${o}`}async function tS(e,t,a,o,r){let n=new FormData;for(let[l,i]of Object.entries({...e,source:a,clientMutationId:o}))n.append(l,i);n.append("file",t);let{data:s}=await Va({url:`${Kl}/photo`,method:"POST",data:n,timeout:9e4,signal:r});if(typeof s?.id!="string"||!s.id||s.source!==a||typeof s.uploadedAt!="string"||!Number.isFinite(Date.parse(s.uploadedAt))||typeof s.uploadedBy!="string"||!s.uploadedBy)throw new Error("\u672A\u53D6\u5F97\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5");return s}async function Zl(e,t){return(await Va({url:`${Kl}/${e}`,method:"GET",params:t,timeout:2e4})).data}async function rs(e,t,a=2e4){return(await Va({url:`${Kl}/${e}`,method:"POST",data:t,timeout:a})).data}async function aS(e){let t=await Va({url:`${Kl}/people`,method:"GET",params:{query:e,limit:30},timeout:6e4});if(!Array.isArray(t.data))throw new Error("\u76D8\u70B9\u4EBA\u5458\u641C\u7D22\u8FD4\u56DE\u683C\u5F0F\u65E0\u6548");return t.data}var Sp=e=>Zl("overview",{month:e}),oS=(e,t,a)=>Zl("export",{month:e,building:t,scope:a});async function Jl(e,t,a="sample"){let o=await Zl("sheet",{month:e,building:t,scope:a});if(o===""||o===null)return null;if(!o||typeof o!="object"||!Array.isArray(o.lines))throw new Error("\u76D8\u70B9\u6E05\u5355\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");if(o.month!==e||o.building!==t||(o.scope??"sample")!==a)throw new Error("\u8FD4\u56DE\u7684\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u3001\u697C\u680B\u6216\u76D8\u70B9\u7C7B\u578B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u91CD\u8BD5");return o.scope?o:{...o,scope:a}}var rS=e=>rs("generate",e),nS=e=>Zl("bulk-status",{id:e.id,month:e.month,building:e.building});async function Lp(e,t){let a=Date.now()+12e4;for(;;){if(t?.(e),e.status==="error")throw new Error(e.error||"\u6279\u91CF\u786E\u8BA4\u5931\u8D25\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u8BD5");if(e.status==="success"){let o=await Jl(e.month,e.building,"review");if(!o)throw new Error("\u6279\u91CF\u786E\u8BA4\u7ED3\u679C\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u65B0\u67E5\u8BE2");return o}if(!["queued","running"].includes(e.status))throw new Error("\u6279\u91CF\u786E\u8BA4\u4EFB\u52A1\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38");if(Date.now()>=a)throw new Error("\u4EFB\u52A1\u4ECD\u5728\u540E\u53F0\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u67E5\u8BE2\u539F\u4EFB\u52A1\u7ED3\u679C");await new Promise(o=>setTimeout(o,2e3));try{e=await nS(e)}catch{throw new Error("\u4EFB\u52A1\u7ED3\u679C\u67E5\u8BE2\u5931\u8D25\uFF0C\u539F\u4EFB\u52A1\u7EE7\u7EED\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u65B0\u67E5\u8BE2")}}}async function sS(e,t){let a;try{a=await rs("bulk-confirm",e)}catch(o){try{a=await nS({...e,id:e.clientMutationId})}catch{throw o}}return"lines"in a&&Array.isArray(a.lines)?a:Lp(a,t)}var lS=e=>rs("bulk-undo",e),iS=(e,t,a)=>Zl("sync-status",{month:e,building:t,scope:a}),uS=e=>rs("retry-sync",e);async function cS(e,t){try{return await rs(e,t,35e3)}catch(a){let o=a;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(o?.code||"")&&o?.name!=="TimeoutError"&&![502,503,504].includes(o?.response?.status||0))throw a;let r=await Jl(t.month,t.building,t.scope).catch(()=>null),n=r?.lines.find(s=>s.inventory.recordId===t.recordId);if(r&&n?.version===t.expectedVersion+1&&n.sync?.clientMutationId===t.clientMutationId&&n.sync.version===n.version)return{line:n,sheetVersion:r.version};throw a}}var dS=e=>rs("complete",e);function pS(e){return JSON.stringify([e.accountId||e.principalFingerprint||"",e.impersonation?.actorAccountId||"",e.authorizationVersion??null,e.role,e.purchaseBuilding,e.buildings||[],e.specialties||[],e.effectiveAuthorization||null,e.personalRules||[]])}var gR="inventory-stocktake-drafts:v1:";function yR(e){let t=2166136261;for(let a=0;a<e.length;a++)t=Math.imul(t^e.charCodeAt(a),16777619);return(t>>>0).toString(16)}function bo(e){return!!(e&&typeof e=="object"&&!Array.isArray(e))}function Cp(e){return!bo(e)||typeof e.quantity!="string"||e.quantity.length>100||typeof e.note!="string"||e.note.length>1e3||typeof e.dirty!="boolean"||e.baseVersion!==void 0&&(!Number.isSafeInteger(e.baseVersion)||e.baseVersion<0)||e.quantityUnit!==void 0&&typeof e.quantityUnit!="string"||e.person!==null&&(!bo(e.person)||typeof e.person.recordId!="string"||typeof e.person.openId!="string"||typeof e.person.name!="string")?!1:e.retry===null||bo(e.retry)&&typeof e.retry.signature=="string"&&bo(e.retry.request)&&typeof e.retry.request.clientMutationId=="string"&&!!e.retry.request.clientMutationId}function fS(e,t){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(e))return!1;if(!t.retry)return!0;try{let[a,o]=JSON.parse(t.retry.signature),{clientMutationId:r,...n}=t.retry.request;return["draft","confirm","refresh-line"].includes(a)&&JSON.stringify(o)===JSON.stringify(n)&&e===`${n.scope||"sample"}:${n.month}:${n.building}:${n.recordId}`}catch{return!1}}function mS(e,t){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(e)||!bo(t))return!1;if(t.retry!==null){if(!bo(t.retry)||!bo(t.retry.request)||typeof t.retry.signature!="string")return!1;let{clientMutationId:a,...o}=t.retry.request;if(typeof a!="string"||!a||!Number.isSafeInteger(o.expectedVersion)||!Array.isArray(o.lines)||!o.lines.length||o.scope!=="review"||e!==`bulk:review:${o.month}:${o.building}`||JSON.stringify(o)!==t.retry.signature)return!1}return t.accepted!==null&&(!bo(t.accepted)||typeof t.accepted.id!="string"||!t.accepted.id||e!==`bulk:review:${t.accepted.month}:${t.accepted.building}`||!["queued","running","success","error"].includes(t.accepted.status))?!1:!!(t.retry||t.accepted)}var st=class extends Map{constructor(a,o){super();Ya(this,"errors",new Map);Ya(this,"blocked",new Map);Ya(this,"tasks",new Map);Ya(this,"owner");Ya(this,"permission");Ya(this,"prefix");Ya(this,"storage");Ya(this,"hasIdentity");this.hasIdentity=!!(a.accountId||a.principalFingerprint),this.owner=JSON.stringify([a.accountId||a.principalFingerprint||"",a.impersonation?.actorAccountId||""]),this.permission=JSON.stringify([a.authorizationVersion??null,a.role,a.purchaseBuilding,a.buildings||[],a.specialties||[],a.effectiveAuthorization||null,a.personalRules||[]]);let r=gR+encodeURIComponent(this.owner)+":";this.prefix=r+yR(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!a.accountId&&!a.principalFingerprint))try{for(let n=0;n<this.storage.length;n++){let s=this.storage.key(n);if(s?.startsWith(r))try{let l=JSON.parse(this.storage.getItem(s)||"null");if(!bo(l)||l.version!==1||l.owner!==this.owner||typeof l.key!="string")throw new Error("invalid");if(l.permission!==this.permission){this.blocked.set(l.key,[...this.blocked.get(l.key)||[],s]);continue}if(s!==this.prefix+encodeURIComponent(l.key))throw new Error("invalid");if(l.key.startsWith("bulk:")&&mS(l.key,l.value))this.tasks.set(l.key,l.value);else if(Cp(l.value)&&fS(l.key,l.value))super.set(l.key,l.value);else throw new Error("invalid")}catch{this.errors.set("*","\u76D8\u70B9\u6062\u590D\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\u540E\u7EE7\u7EED")}}}catch{this.errors.set("*","\u672C\u6D4F\u89C8\u5668\u6682\u4E0D\u80FD\u8BFB\u53D6\u76D8\u70B9\u8349\u7A3F\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u540E\u91CD\u8BD5")}}issue(a){return this.errors.get("*")||this.errors.get(a)||(this.blocked.has(a)?"\u8BE5\u6761\u76D8\u70B9\u6709\u6743\u9650\u53D8\u66F4\u524D\u7684\u672A\u5B8C\u6210\u8BF7\u6C42\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559":"")}recoveryBlocked(a){return this.errors.has("*")||this.blocked.has(a)}write(a,o){if(!this.recoveryBlocked(a))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let r=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:a,value:o});if(r.length>2e6)throw new Error("too large");let n=this.prefix+encodeURIComponent(a);if(this.storage.setItem(n,r),this.storage.getItem(n)!==r)throw new Error("readback");this.errors.delete(a)}catch{this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u672A\u80FD\u5B89\u5168\u4FDD\u5B58\u5230\u6D4F\u89C8\u5668\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u5E76\u91CD\u8BD5\uFF1B\u672C\u6B21\u4E0D\u4F1A\u63D0\u4EA4")}}set(a,o){return!Cp(o)||!fS(a,o)?(this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u683C\u5F0F\u65E0\u6548\uFF0C\u672A\u63D0\u4EA4"),this):(this.write(a,o),super.set(a,o),this)}delete(a){if(this.recoveryBlocked(a))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(a);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(a)}catch{return this.errors.set(a,"\u672C\u5730\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),!1}return super.delete(a)}canDiscardObsoleteDraft(a){let o=this.blocked.get(a);if(!o?.length||!this.storage||this.errors.has("*")||a.startsWith("bulk:"))return!1;try{return o.every(r=>{let n=JSON.parse(this.storage.getItem(r)||"null");return n?.owner===this.owner&&n.key===a&&Cp(n.value)&&n.value.retry===null})}catch{return!1}}discardObsoleteDraft(a){if(!this.canDiscardObsoleteDraft(a))return!1;try{for(let o of this.blocked.get(a)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(a),this.errors.delete(a),!0}catch{return!1}}clearConfirmed(a){try{for(let o of this.blocked.get(a)||[])this.storage?.removeItem(o);this.blocked.delete(a)}catch{this.errors.set(a,"\u5DF2\u786E\u8BA4\u7ED3\u679C\u7684\u65E7\u6062\u590D\u8BB0\u5F55\u6E05\u7406\u5931\u8D25\uFF0C\u8BF7\u5237\u65B0\u6838\u5BF9");return}this.delete(a)}saveTask(a,o){if(!mS(a,o)){this.errors.set(a,"\u539F\u6279\u91CF\u76D8\u70B9\u8BF7\u6C42\u683C\u5F0F\u65E0\u6CD5\u6838\u9A8C\uFF0C\u5DF2\u4FDD\u7559\u539F\u8BB0\u5F55");return}this.write(a,o),this.tasks.set(a,o)}readTask(a){return this.issue(a)?null:this.tasks.get(a)||null}deleteTask(a){this.delete(a),this.tasks.delete(a)}assertSaved(a){let o=this.issue(a);if(o)throw new Error(o);if(!this.storage)throw new Error("\u76D8\u70B9\u8BF7\u6C42\u65E0\u6CD5\u5B89\u5168\u4FDD\u5B58\uFF0C\u672C\u6B21\u672A\u63D0\u4EA4")}};function hS(e,t,a,o){return a||{signature:JSON.stringify([e,t]),request:{...t,clientMutationId:o()}}}function gS(e,t,a,o){if(a.status==="confirmed"){e instanceof st?e.clearConfirmed(t):e.delete(t);return}let r=mi(a,o);r?e.set(t,{...o,baseVersion:a.version,quantityUnit:a.inventory.unit,dirty:r,retry:null}):e.delete(t)}function yS(e,t,a){return!a||e.get(t)?.retry||e instanceof st&&e.recoveryBlocked(t)?!1:(e.delete(t),!e.has(t)&&!(e instanceof st&&e.issue(t)))}var gt=R(W(),1);var sa=R(W(),1);var Oa=R(te(),1);function gc({value:e,onChange:t,search:a,disabled:o,label:r}){let[n,s]=(0,sa.useState)(""),[l,i]=(0,sa.useState)([]),[u,c]=(0,sa.useState)("idle"),[f,m]=(0,sa.useState)(!1),[p,x]=(0,sa.useState)(0),v=(0,sa.useRef)(0),y=(0,sa.useId)();return(0,sa.useEffect)(()=>{e&&(s(""),m(!1))},[e]),(0,sa.useEffect)(()=>{let d=++v.current;if(!f||e||!n.trim()){c("idle");return}c("loading"),i([]);let h=window.setTimeout(()=>{a(n.trim()).then(g=>{v.current===d&&(i(g),c("ready"))}).catch(()=>{v.current===d&&c("error")})},180);return()=>{window.clearTimeout(h),v.current===d&&v.current++}},[n,f,e,a,p]),(0,Oa.jsxs)("div",{className:"stocktake-person",onBlur:d=>{d.currentTarget.contains(d.relatedTarget)||m(!1)},children:[(0,Oa.jsx)(Ta,{"aria-label":r,role:"combobox","aria-expanded":f&&!e&&!!n.trim(),"aria-controls":y,"aria-autocomplete":"list",value:e?.name??n,disabled:o,placeholder:"\u59D3\u540D / \u5DE5\u53F7",autoComplete:"off",onFocus:()=>m(!0),onKeyDown:d=>{d.key==="Escape"&&m(!1)},onChange:d=>{v.current++,s(d.target.value),m(!0),t(null)}}),f&&!e&&n.trim()&&(0,Oa.jsxs)("div",{id:y,className:"stocktake-person-results",role:"listbox","aria-label":"\u5728\u804C\u5458\u5DE5",children:[u==="loading"&&(0,Oa.jsx)("p",{role:"status",children:"\u67E5\u627E\u4E2D\u2026"}),u==="error"&&(0,Oa.jsx)("button",{type:"button",onClick:()=>x(d=>d+1),children:"\u641C\u7D22\u5931\u8D25\uFF0C\u91CD\u8BD5"}),u==="ready"&&(l.length?l.map(d=>(0,Oa.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{v.current++,t(d),s(""),m(!1)},children:[(0,Oa.jsx)("span",{children:d.name}),(0,Oa.jsx)("small",{children:[d.employeeNo,d.building,d.position].filter(Boolean).join(" \xB7 ")})]},`${d.recordId}:${d.openId}`)):(0,Oa.jsx)("p",{children:"\u65E0\u5339\u914D\u5728\u804C\u5458\u5DE5"}))]})]})}var Yt=R(W(),1);var jr=R(W(),1),BL=R(Ls(),1);var Ee=R(W(),1);var _M=!!(typeof window<"u"&&window.document&&window.document.createElement);function Xa(e,t,{checkForDefaultPrevented:a=!0}={}){return function(r){if(e?.(r),a===!1||!r.defaultPrevented)return t?.(r)}}var xa=R(W(),1),Ip=R(te(),1);function vS(e,t){let a=xa.createContext(t),o=n=>{let{children:s,...l}=n,i=xa.useMemo(()=>l,Object.values(l));return(0,Ip.jsx)(a.Provider,{value:i,children:s})};o.displayName=e+"Provider";function r(n){let s=xa.useContext(a);if(s)return s;if(t!==void 0)return t;throw new Error(`\`${n}\` must be used within \`${e}\``)}return[o,r]}function bS(e,t=[]){let a=[];function o(n,s){let l=xa.createContext(s),i=a.length;a=[...a,s];let u=f=>{let{scope:m,children:p,...x}=f,v=m?.[e]?.[i]||l,y=xa.useMemo(()=>x,Object.values(x));return(0,Ip.jsx)(v.Provider,{value:y,children:p})};u.displayName=n+"Provider";function c(f,m){let p=m?.[e]?.[i]||l,x=xa.useContext(p);if(x)return x;if(s!==void 0)return s;throw new Error(`\`${f}\` must be used within \`${n}\``)}return[u,c]}let r=()=>{let n=a.map(s=>xa.createContext(s));return function(l){let i=l?.[e]||n;return xa.useMemo(()=>({[`__scope${e}`]:{...l,[e]:i}}),[l,i])}};return r.scopeName=e,[o,vR(r,...t)]}function vR(...e){let t=e[0];if(e.length===1)return t;let a=()=>{let o=e.map(r=>({useScope:r(),scopeName:r.scopeName}));return function(n){let s=o.reduce((l,{useScope:i,scopeName:u})=>{let f=i(n)[`__scope${u}`];return{...l,...f}},{});return xa.useMemo(()=>({[`__scope${t.scopeName}`]:s}),[s])}};return a.scopeName=t.scopeName,a}var wp=R(W(),1);var kS=R(W(),1),ko=globalThis?.document?kS.useLayoutEffect:()=>{};var bR=wp[" useId ".trim().toString()]||(()=>{}),kR=0;function yc(e){let[t,a]=wp.useState(bR());return ko(()=>{e||a(o=>o??String(kR++))},[e]),e||(t?`radix-${t}`:"")}var Sa=R(W(),1);var vc=R(W(),1);var xR=Sa[" useInsertionEffect ".trim().toString()]||ko;function xS({prop:e,defaultProp:t,onChange:a=()=>{},caller:o}){let[r,n,s]=SR({defaultProp:t,onChange:a}),l=e!==void 0,i=l?e:r;{let c=Sa.useRef(e!==void 0);Sa.useEffect(()=>{let f=c.current;f!==l&&console.warn(`${o} is changing from ${f?"controlled":"uncontrolled"} to ${l?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),c.current=l},[l,o])}let u=Sa.useCallback(c=>{if(l){let f=LR(c)?c(e):c;f!==e&&s.current?.(f)}else n(c)},[l,e,n,s]);return[i,u]}function SR({defaultProp:e,onChange:t}){let[a,o]=Sa.useState(e),r=Sa.useRef(a),n=Sa.useRef(t);return xR(()=>{n.current=t},[t]),Sa.useEffect(()=>{r.current!==a&&(n.current?.(a),r.current=a)},[a,r]),[a,o,n]}function LR(e){return typeof e=="function"}var GM=Symbol("RADIX:SYNC_STATE");var He=R(W(),1);var LS=R(W(),1),CS=R(Ls(),1);var lt=R(W(),1);var bc=R(te(),1);function SS(e){let t=CR(e),a=lt.forwardRef((o,r)=>{let{children:n,...s}=o,l=lt.Children.toArray(n),i=l.find(wR);if(i){let u=i.props.children,c=l.map(f=>f===i?lt.Children.count(u)>1?lt.Children.only(null):lt.isValidElement(u)?u.props.children:null:f);return(0,bc.jsx)(t,{...s,ref:r,children:lt.isValidElement(u)?lt.cloneElement(u,void 0,c):null})}return(0,bc.jsx)(t,{...s,ref:r,children:n})});return a.displayName=`${e}.Slot`,a}function CR(e){let t=lt.forwardRef((a,o)=>{let{children:r,...n}=a;if(lt.isValidElement(r)){let s=TR(r),l=AR(n,r.props);return r.type!==lt.Fragment&&(l.ref=o?Rr(o,s):s),lt.cloneElement(r,l)}return lt.Children.count(r)>1?lt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var IR=Symbol("radix.slottable");function wR(e){return lt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===IR}function AR(e,t){let a={...t};for(let o in t){let r=e[o],n=t[o];/^on[A-Z]/.test(o)?r&&n?a[o]=(...l)=>{let i=n(...l);return r(...l),i}:r&&(a[o]=r):o==="style"?a[o]={...r,...n}:o==="className"&&(a[o]=[r,n].filter(Boolean).join(" "))}return{...e,...a}}function TR(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var IS=R(te(),1),RR=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],la=RR.reduce((e,t)=>{let a=SS(`Primitive.${t}`),o=LS.forwardRef((r,n)=>{let{asChild:s,...l}=r,i=s?a:t;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,IS.jsx)(i,{...l,ref:n})});return o.displayName=`Primitive.${t}`,{...e,[t]:o}},{});function wS(e,t){e&&CS.flushSync(()=>e.dispatchEvent(t))}var ns=R(W(),1);function rr(e){let t=ns.useRef(e);return ns.useEffect(()=>{t.current=e}),ns.useMemo(()=>(...a)=>t.current?.(...a),[])}var AS=R(W(),1);function TS(e,t=globalThis?.document){let a=rr(e);AS.useEffect(()=>{let o=r=>{r.key==="Escape"&&a(r)};return t.addEventListener("keydown",o,{capture:!0}),()=>t.removeEventListener("keydown",o,{capture:!0})},[a,t])}var Tp=R(te(),1),ER="DismissableLayer",Ap="dismissableLayer.update",OR="dismissableLayer.pointerDownOutside",DR="dismissableLayer.focusOutside",RS,OS=He.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Rp=He.forwardRef((e,t)=>{let{disableOutsidePointerEvents:a=!1,onEscapeKeyDown:o,onPointerDownOutside:r,onFocusOutside:n,onInteractOutside:s,onDismiss:l,...i}=e,u=He.useContext(OS),[c,f]=He.useState(null),m=c?.ownerDocument??globalThis?.document,[,p]=He.useState({}),x=Aa(t,S=>f(S)),v=Array.from(u.layers),[y]=[...u.layersWithOutsidePointerEventsDisabled].slice(-1),d=v.indexOf(y),h=c?v.indexOf(c):-1,g=u.layersWithOutsidePointerEventsDisabled.size>0,k=h>=d,C=BR(S=>{let L=S.target,P=[...u.branches].some(O=>O.contains(L));!k||P||(r?.(S),s?.(S),S.defaultPrevented||l?.())},m),w=_R(S=>{let L=S.target;[...u.branches].some(O=>O.contains(L))||(n?.(S),s?.(S),S.defaultPrevented||l?.())},m);return TS(S=>{h===u.layers.size-1&&(o?.(S),!S.defaultPrevented&&l&&(S.preventDefault(),l()))},m),He.useEffect(()=>{if(c)return a&&(u.layersWithOutsidePointerEventsDisabled.size===0&&(RS=m.body.style.pointerEvents,m.body.style.pointerEvents="none"),u.layersWithOutsidePointerEventsDisabled.add(c)),u.layers.add(c),ES(),()=>{a&&u.layersWithOutsidePointerEventsDisabled.size===1&&(m.body.style.pointerEvents=RS)}},[c,m,a,u]),He.useEffect(()=>()=>{c&&(u.layers.delete(c),u.layersWithOutsidePointerEventsDisabled.delete(c),ES())},[c,u]),He.useEffect(()=>{let S=()=>p({});return document.addEventListener(Ap,S),()=>document.removeEventListener(Ap,S)},[]),(0,Tp.jsx)(la.div,{...i,ref:x,style:{pointerEvents:g?k?"auto":"none":void 0,...e.style},onFocusCapture:Xa(e.onFocusCapture,w.onFocusCapture),onBlurCapture:Xa(e.onBlurCapture,w.onBlurCapture),onPointerDownCapture:Xa(e.onPointerDownCapture,C.onPointerDownCapture)})});Rp.displayName=ER;var PR="DismissableLayerBranch",MR=He.forwardRef((e,t)=>{let a=He.useContext(OS),o=He.useRef(null),r=Aa(t,o);return He.useEffect(()=>{let n=o.current;if(n)return a.branches.add(n),()=>{a.branches.delete(n)}},[a.branches]),(0,Tp.jsx)(la.div,{...e,ref:r})});MR.displayName=PR;function BR(e,t=globalThis?.document){let a=rr(e),o=He.useRef(!1),r=He.useRef(()=>{});return He.useEffect(()=>{let n=l=>{if(l.target&&!o.current){let u=function(){DS(OR,a,c,{discrete:!0})};var i=u;let c={originalEvent:l};l.pointerType==="touch"?(t.removeEventListener("click",r.current),r.current=u,t.addEventListener("click",r.current,{once:!0})):u()}else t.removeEventListener("click",r.current);o.current=!1},s=window.setTimeout(()=>{t.addEventListener("pointerdown",n)},0);return()=>{window.clearTimeout(s),t.removeEventListener("pointerdown",n),t.removeEventListener("click",r.current)}},[t,a]),{onPointerDownCapture:()=>o.current=!0}}function _R(e,t=globalThis?.document){let a=rr(e),o=He.useRef(!1);return He.useEffect(()=>{let r=n=>{n.target&&!o.current&&DS(DR,a,{originalEvent:n},{discrete:!1})};return t.addEventListener("focusin",r),()=>t.removeEventListener("focusin",r)},[t,a]),{onFocusCapture:()=>o.current=!0,onBlurCapture:()=>o.current=!1}}function ES(){let e=new CustomEvent(Ap);document.dispatchEvent(e)}function DS(e,t,a,{discrete:o}){let r=a.originalEvent.target,n=new CustomEvent(e,{bubbles:!1,cancelable:!0,detail:a});t&&r.addEventListener(e,t,{once:!0}),o?wS(r,n):r.dispatchEvent(n)}var La=R(W(),1);var qS=R(te(),1),Ep="focusScope.autoFocusOnMount",Op="focusScope.autoFocusOnUnmount",PS={bubbles:!1,cancelable:!0},qR="FocusScope",Dp=La.forwardRef((e,t)=>{let{loop:a=!1,trapped:o=!1,onMountAutoFocus:r,onUnmountAutoFocus:n,...s}=e,[l,i]=La.useState(null),u=rr(r),c=rr(n),f=La.useRef(null),m=Aa(t,v=>i(v)),p=La.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;La.useEffect(()=>{if(o){let h=function(w){if(p.paused||!l)return;let S=w.target;l.contains(S)?f.current=S:nr(f.current,{select:!0})},g=function(w){if(p.paused||!l)return;let S=w.relatedTarget;S!==null&&(l.contains(S)||nr(f.current,{select:!0}))},k=function(w){if(document.activeElement===document.body)for(let L of w)L.removedNodes.length>0&&nr(l)};var v=h,y=g,d=k;document.addEventListener("focusin",h),document.addEventListener("focusout",g);let C=new MutationObserver(k);return l&&C.observe(l,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",h),document.removeEventListener("focusout",g),C.disconnect()}}},[o,l,p.paused]),La.useEffect(()=>{if(l){BS.add(p);let v=document.activeElement;if(!l.contains(v)){let d=new CustomEvent(Ep,PS);l.addEventListener(Ep,u),l.dispatchEvent(d),d.defaultPrevented||(NR(GR(NS(l)),{select:!0}),document.activeElement===v&&nr(l))}return()=>{l.removeEventListener(Ep,u),setTimeout(()=>{let d=new CustomEvent(Op,PS);l.addEventListener(Op,c),l.dispatchEvent(d),d.defaultPrevented||nr(v??document.body,{select:!0}),l.removeEventListener(Op,c),BS.remove(p)},0)}}},[l,u,c,p]);let x=La.useCallback(v=>{if(!a&&!o||p.paused)return;let y=v.key==="Tab"&&!v.altKey&&!v.ctrlKey&&!v.metaKey,d=document.activeElement;if(y&&d){let h=v.currentTarget,[g,k]=UR(h);g&&k?!v.shiftKey&&d===k?(v.preventDefault(),a&&nr(g,{select:!0})):v.shiftKey&&d===g&&(v.preventDefault(),a&&nr(k,{select:!0})):d===h&&v.preventDefault()}},[a,o,p.paused]);return(0,qS.jsx)(la.div,{tabIndex:-1,...s,ref:m,onKeyDown:x})});Dp.displayName=qR;function NR(e,{select:t=!1}={}){let a=document.activeElement;for(let o of e)if(nr(o,{select:t}),document.activeElement!==a)return}function UR(e){let t=NS(e),a=MS(t,e),o=MS(t.reverse(),e);return[a,o]}function NS(e){let t=[],a=document.createTreeWalker(e,NodeFilter.SHOW_ELEMENT,{acceptNode:o=>{let r=o.tagName==="INPUT"&&o.type==="hidden";return o.disabled||o.hidden||r?NodeFilter.FILTER_SKIP:o.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;a.nextNode();)t.push(a.currentNode);return t}function MS(e,t){for(let a of e)if(!zR(a,{upTo:t}))return a}function zR(e,{upTo:t}){if(getComputedStyle(e).visibility==="hidden")return!0;for(;e;){if(t!==void 0&&e===t)return!1;if(getComputedStyle(e).display==="none")return!0;e=e.parentElement}return!1}function HR(e){return e instanceof HTMLInputElement&&"select"in e}function nr(e,{select:t=!1}={}){if(e&&e.focus){let a=document.activeElement;e.focus({preventScroll:!0}),e!==a&&HR(e)&&t&&e.select()}}var BS=FR();function FR(){let e=[];return{add(t){let a=e[0];t!==a&&a?.pause(),e=_S(e,t),e.unshift(t)},remove(t){e=_S(e,t),e[0]?.resume()}}}function _S(e,t){let a=[...e],o=a.indexOf(t);return o!==-1&&a.splice(o,1),a}function GR(e){return e.filter(t=>t.tagName!=="A")}var kc=R(W(),1),US=R(Ls(),1);var zS=R(te(),1),VR="Portal",Pp=kc.forwardRef((e,t)=>{let{container:a,...o}=e,[r,n]=kc.useState(!1);ko(()=>n(!0),[]);let s=a||r&&globalThis?.document?.body;return s?US.default.createPortal((0,zS.jsx)(la.div,{...o,ref:t}),s):null});Pp.displayName=VR;var Qt=R(W(),1);var HS=R(W(),1);function jR(e,t){return HS.useReducer((a,o)=>t[a][o]??a,e)}var $l=e=>{let{present:t,children:a}=e,o=XR(t),r=typeof a=="function"?a({present:o.isPresent}):Qt.Children.only(a),n=Aa(o.ref,QR(r));return typeof a=="function"||o.isPresent?Qt.cloneElement(r,{ref:n}):null};$l.displayName="Presence";function XR(e){let[t,a]=Qt.useState(),o=Qt.useRef(null),r=Qt.useRef(e),n=Qt.useRef("none"),s=e?"mounted":"unmounted",[l,i]=jR(s,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return Qt.useEffect(()=>{let u=xc(o.current);n.current=l==="mounted"?u:"none"},[l]),ko(()=>{let u=o.current,c=r.current;if(c!==e){let m=n.current,p=xc(u);e?i("MOUNT"):p==="none"||u?.display==="none"?i("UNMOUNT"):i(c&&m!==p?"ANIMATION_OUT":"UNMOUNT"),r.current=e}},[e,i]),ko(()=>{if(t){let u,c=t.ownerDocument.defaultView??window,f=p=>{let v=xc(o.current).includes(CSS.escape(p.animationName));if(p.target===t&&v&&(i("ANIMATION_END"),!r.current)){let y=t.style.animationFillMode;t.style.animationFillMode="forwards",u=c.setTimeout(()=>{t.style.animationFillMode==="forwards"&&(t.style.animationFillMode=y)})}},m=p=>{p.target===t&&(n.current=xc(o.current))};return t.addEventListener("animationstart",m),t.addEventListener("animationcancel",f),t.addEventListener("animationend",f),()=>{c.clearTimeout(u),t.removeEventListener("animationstart",m),t.removeEventListener("animationcancel",f),t.removeEventListener("animationend",f)}}else i("ANIMATION_END")},[t,i]),{isPresent:["mounted","unmountSuspended"].includes(l),ref:Qt.useCallback(u=>{o.current=u?getComputedStyle(u):null,a(u)},[])}}function xc(e){return e?.animationName||"none"}function QR(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var GS=R(W(),1),Mp=0;function VS(){GS.useEffect(()=>{let e=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",e[0]??FS()),document.body.insertAdjacentElement("beforeend",e[1]??FS()),Mp++,()=>{Mp===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(t=>t.remove()),Mp--}},[])}function FS(){let e=document.createElement("span");return e.setAttribute("data-radix-focus-guard",""),e.tabIndex=0,e.style.outline="none",e.style.opacity="0",e.style.position="fixed",e.style.pointerEvents="none",e}var Wt=function(){return Wt=Object.assign||function(t){for(var a,o=1,r=arguments.length;o<r;o++){a=arguments[o];for(var n in a)Object.prototype.hasOwnProperty.call(a,n)&&(t[n]=a[n])}return t},Wt.apply(this,arguments)};function Sc(e,t){var a={};for(var o in e)Object.prototype.hasOwnProperty.call(e,o)&&t.indexOf(o)<0&&(a[o]=e[o]);if(e!=null&&typeof Object.getOwnPropertySymbols=="function")for(var r=0,o=Object.getOwnPropertySymbols(e);r<o.length;r++)t.indexOf(o[r])<0&&Object.prototype.propertyIsEnumerable.call(e,o[r])&&(a[o[r]]=e[o[r]]);return a}function jS(e,t,a){if(a||arguments.length===2)for(var o=0,r=t.length,n;o<r;o++)(n||!(o in t))&&(n||(n=Array.prototype.slice.call(t,0,o)),n[o]=t[o]);return e.concat(n||Array.prototype.slice.call(t))}var Ac=R(W());var Tt=R(W());var Hr="right-scroll-bar-position",Fr="width-before-scroll-bar",Bp="with-scroll-bars-hidden",_p="--removed-body-scroll-bar-size";function Lc(e,t){return typeof e=="function"?e(t):e&&(e.current=t),e}var XS=R(W());function QS(e,t){var a=(0,XS.useState)(function(){return{value:e,callback:t,facade:{get current(){return a.value},set current(o){var r=a.value;r!==o&&(a.value=o,a.callback(o,r))}}}})[0];return a.callback=t,a.facade}var Cc=R(W());var WR=typeof window<"u"?Cc.useLayoutEffect:Cc.useEffect,WS=new WeakMap;function qp(e,t){var a=QS(t||null,function(o){return e.forEach(function(r){return Lc(r,o)})});return WR(function(){var o=WS.get(a);if(o){var r=new Set(o),n=new Set(e),s=a.current;r.forEach(function(l){n.has(l)||Lc(l,null)}),n.forEach(function(l){r.has(l)||Lc(l,s)})}WS.set(a,e)},[e]),a}function YR(e){return e}function KR(e,t){t===void 0&&(t=YR);var a=[],o=!1,r={read:function(){if(o)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return a.length?a[a.length-1]:e},useMedium:function(n){var s=t(n,o);return a.push(s),function(){a=a.filter(function(l){return l!==s})}},assignSyncMedium:function(n){for(o=!0;a.length;){var s=a;a=[],s.forEach(n)}a={push:function(l){return n(l)},filter:function(){return a}}},assignMedium:function(n){o=!0;var s=[];if(a.length){var l=a;a=[],l.forEach(n),s=a}var i=function(){var c=s;s=[],c.forEach(n)},u=function(){return Promise.resolve().then(i)};u(),a={push:function(c){s.push(c),u()},filter:function(c){return s=s.filter(c),a}}}};return r}function Np(e){e===void 0&&(e={});var t=KR(null);return t.options=Wt({async:!0,ssr:!1},e),t}var YS=R(W()),KS=function(e){var t=e.sideCar,a=Sc(e,["sideCar"]);if(!t)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var o=t.read();if(!o)throw new Error("Sidecar medium not found");return YS.createElement(o,Wt({},a))};KS.isSideCarExport=!0;function Up(e,t){return e.useMedium(t),KS}var Ic=Np();var zp=function(){},ei=Tt.forwardRef(function(e,t){var a=Tt.useRef(null),o=Tt.useState({onScrollCapture:zp,onWheelCapture:zp,onTouchMoveCapture:zp}),r=o[0],n=o[1],s=e.forwardProps,l=e.children,i=e.className,u=e.removeScrollBar,c=e.enabled,f=e.shards,m=e.sideCar,p=e.noRelative,x=e.noIsolation,v=e.inert,y=e.allowPinchZoom,d=e.as,h=d===void 0?"div":d,g=e.gapMode,k=Sc(e,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),C=m,w=qp([a,t]),S=Wt(Wt({},k),r);return Tt.createElement(Tt.Fragment,null,c&&Tt.createElement(C,{sideCar:Ic,removeScrollBar:u,shards:f,noRelative:p,noIsolation:x,inert:v,setCallbacks:n,allowPinchZoom:!!y,lockRef:a,gapMode:g}),s?Tt.cloneElement(Tt.Children.only(l),Wt(Wt({},S),{ref:w})):Tt.createElement(h,Wt({},S,{className:i,ref:w}),l))});ei.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};ei.classNames={fullWidth:Fr,zeroRight:Hr};var qe=R(W());var ls=R(W());var $S=R(W());var ZS;var JS=function(){if(ZS)return ZS;if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function ZR(){if(!document)return null;var e=document.createElement("style");e.type="text/css";var t=JS();return t&&e.setAttribute("nonce",t),e}function JR(e,t){e.styleSheet?e.styleSheet.cssText=t:e.appendChild(document.createTextNode(t))}function $R(e){var t=document.head||document.getElementsByTagName("head")[0];t.appendChild(e)}var Hp=function(){var e=0,t=null;return{add:function(a){e==0&&(t=ZR())&&(JR(t,a),$R(t)),e++},remove:function(){e--,!e&&t&&(t.parentNode&&t.parentNode.removeChild(t),t=null)}}};var Fp=function(){var e=Hp();return function(t,a){$S.useEffect(function(){return e.add(t),function(){e.remove()}},[t&&a])}};var ti=function(){var e=Fp(),t=function(a){var o=a.styles,r=a.dynamic;return e(o,r),null};return t};var e1={left:0,top:0,right:0,gap:0},Gp=function(e){return parseInt(e||"",10)||0},t1=function(e){var t=window.getComputedStyle(document.body),a=t[e==="padding"?"paddingLeft":"marginLeft"],o=t[e==="padding"?"paddingTop":"marginTop"],r=t[e==="padding"?"paddingRight":"marginRight"];return[Gp(a),Gp(o),Gp(r)]},Vp=function(e){if(e===void 0&&(e="margin"),typeof window>"u")return e1;var t=t1(e),a=document.documentElement.clientWidth,o=window.innerWidth;return{left:t[0],top:t[1],right:t[2],gap:Math.max(0,o-a+t[2]-t[0])}};var a1=ti(),ss="data-scroll-locked",o1=function(e,t,a,o){var r=e.left,n=e.top,s=e.right,l=e.gap;return a===void 0&&(a="margin"),`
  .`.concat(Bp,` {
   overflow: hidden `).concat(o,`;
   padding-right: `).concat(l,"px ").concat(o,`;
  }
  body[`).concat(ss,`] {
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
  
  body[`).concat(ss,`] {
    `).concat(_p,": ").concat(l,`px;
  }
`)},eL=function(){var e=parseInt(document.body.getAttribute(ss)||"0",10);return isFinite(e)?e:0},r1=function(){ls.useEffect(function(){return document.body.setAttribute(ss,(eL()+1).toString()),function(){var e=eL()-1;e<=0?document.body.removeAttribute(ss):document.body.setAttribute(ss,e.toString())}},[])},jp=function(e){var t=e.noRelative,a=e.noImportant,o=e.gapMode,r=o===void 0?"margin":o;r1();var n=ls.useMemo(function(){return Vp(r)},[r]);return ls.createElement(a1,{styles:o1(n,!t,r,a?"":"!important")})};var Xp=!1;if(typeof window<"u")try{ai=Object.defineProperty({},"passive",{get:function(){return Xp=!0,!0}}),window.addEventListener("test",ai,ai),window.removeEventListener("test",ai,ai)}catch{Xp=!1}var ai,Gr=Xp?{passive:!1}:!1;var n1=function(e){return e.tagName==="TEXTAREA"},tL=function(e,t){if(!(e instanceof Element))return!1;var a=window.getComputedStyle(e);return a[t]!=="hidden"&&!(a.overflowY===a.overflowX&&!n1(e)&&a[t]==="visible")},s1=function(e){return tL(e,"overflowY")},l1=function(e){return tL(e,"overflowX")},Qp=function(e,t){var a=t.ownerDocument,o=t;do{typeof ShadowRoot<"u"&&o instanceof ShadowRoot&&(o=o.host);var r=aL(e,o);if(r){var n=oL(e,o),s=n[1],l=n[2];if(s>l)return!0}o=o.parentNode}while(o&&o!==a.body);return!1},i1=function(e){var t=e.scrollTop,a=e.scrollHeight,o=e.clientHeight;return[t,a,o]},u1=function(e){var t=e.scrollLeft,a=e.scrollWidth,o=e.clientWidth;return[t,a,o]},aL=function(e,t){return e==="v"?s1(t):l1(t)},oL=function(e,t){return e==="v"?i1(t):u1(t)},c1=function(e,t){return e==="h"&&t==="rtl"?-1:1},rL=function(e,t,a,o,r){var n=c1(e,window.getComputedStyle(t).direction),s=n*o,l=a.target,i=t.contains(l),u=!1,c=s>0,f=0,m=0;do{if(!l)break;var p=oL(e,l),x=p[0],v=p[1],y=p[2],d=v-y-n*x;(x||d)&&aL(e,l)&&(f+=d,m+=x);var h=l.parentNode;l=h&&h.nodeType===Node.DOCUMENT_FRAGMENT_NODE?h.host:h}while(!i&&l!==document.body||i&&(t.contains(l)||t===l));return(c&&(r&&Math.abs(f)<1||!r&&s>f)||!c&&(r&&Math.abs(m)<1||!r&&-s>m))&&(u=!0),u};var wc=function(e){return"changedTouches"in e?[e.changedTouches[0].clientX,e.changedTouches[0].clientY]:[0,0]},nL=function(e){return[e.deltaX,e.deltaY]},sL=function(e){return e&&"current"in e?e.current:e},d1=function(e,t){return e[0]===t[0]&&e[1]===t[1]},f1=function(e){return`
  .block-interactivity-`.concat(e,` {pointer-events: none;}
  .allow-interactivity-`).concat(e,` {pointer-events: all;}
`)},m1=0,is=[];function lL(e){var t=qe.useRef([]),a=qe.useRef([0,0]),o=qe.useRef(),r=qe.useState(m1++)[0],n=qe.useState(ti)[0],s=qe.useRef(e);qe.useEffect(function(){s.current=e},[e]),qe.useEffect(function(){if(e.inert){document.body.classList.add("block-interactivity-".concat(r));var v=jS([e.lockRef.current],(e.shards||[]).map(sL),!0).filter(Boolean);return v.forEach(function(y){return y.classList.add("allow-interactivity-".concat(r))}),function(){document.body.classList.remove("block-interactivity-".concat(r)),v.forEach(function(y){return y.classList.remove("allow-interactivity-".concat(r))})}}},[e.inert,e.lockRef.current,e.shards]);var l=qe.useCallback(function(v,y){if("touches"in v&&v.touches.length===2||v.type==="wheel"&&v.ctrlKey)return!s.current.allowPinchZoom;var d=wc(v),h=a.current,g="deltaX"in v?v.deltaX:h[0]-d[0],k="deltaY"in v?v.deltaY:h[1]-d[1],C,w=v.target,S=Math.abs(g)>Math.abs(k)?"h":"v";if("touches"in v&&S==="h"&&w.type==="range")return!1;var L=window.getSelection(),P=L&&L.anchorNode,O=P?P===w||P.contains(w):!1;if(O)return!1;var j=Qp(S,w);if(!j)return!0;if(j?C=S:(C=S==="v"?"h":"v",j=Qp(S,w)),!j)return!1;if(!o.current&&"changedTouches"in v&&(g||k)&&(o.current=C),!C)return!0;var Ce=o.current||C;return rL(Ce,y,v,Ce==="h"?g:k,!0)},[]),i=qe.useCallback(function(v){var y=v;if(!(!is.length||is[is.length-1]!==n)){var d="deltaY"in y?nL(y):wc(y),h=t.current.filter(function(C){return C.name===y.type&&(C.target===y.target||y.target===C.shadowParent)&&d1(C.delta,d)})[0];if(h&&h.should){y.cancelable&&y.preventDefault();return}if(!h){var g=(s.current.shards||[]).map(sL).filter(Boolean).filter(function(C){return C.contains(y.target)}),k=g.length>0?l(y,g[0]):!s.current.noIsolation;k&&y.cancelable&&y.preventDefault()}}},[]),u=qe.useCallback(function(v,y,d,h){var g={name:v,delta:y,target:d,should:h,shadowParent:p1(d)};t.current.push(g),setTimeout(function(){t.current=t.current.filter(function(k){return k!==g})},1)},[]),c=qe.useCallback(function(v){a.current=wc(v),o.current=void 0},[]),f=qe.useCallback(function(v){u(v.type,nL(v),v.target,l(v,e.lockRef.current))},[]),m=qe.useCallback(function(v){u(v.type,wc(v),v.target,l(v,e.lockRef.current))},[]);qe.useEffect(function(){return is.push(n),e.setCallbacks({onScrollCapture:f,onWheelCapture:f,onTouchMoveCapture:m}),document.addEventListener("wheel",i,Gr),document.addEventListener("touchmove",i,Gr),document.addEventListener("touchstart",c,Gr),function(){is=is.filter(function(v){return v!==n}),document.removeEventListener("wheel",i,Gr),document.removeEventListener("touchmove",i,Gr),document.removeEventListener("touchstart",c,Gr)}},[]);var p=e.removeScrollBar,x=e.inert;return qe.createElement(qe.Fragment,null,x?qe.createElement(n,{styles:f1(r)}):null,p?qe.createElement(jp,{noRelative:e.noRelative,gapMode:e.gapMode}):null)}function p1(e){for(var t=null;e!==null;)e instanceof ShadowRoot&&(t=e.host,e=e.host),e=e.parentNode;return t}var iL=Up(Ic,lL);var uL=Ac.forwardRef(function(e,t){return Ac.createElement(ei,Wt({},e,{ref:t,sideCar:iL}))});uL.classNames=ei.classNames;var Wp=uL;var h1=function(e){if(typeof document>"u")return null;var t=Array.isArray(e)?e[0]:e;return t.ownerDocument.body},us=new WeakMap,Tc=new WeakMap,Rc={},Yp=0,cL=function(e){return e&&(e.host||cL(e.parentNode))},g1=function(e,t){return t.map(function(a){if(e.contains(a))return a;var o=cL(a);return o&&e.contains(o)?o:(console.error("aria-hidden",a,"in not contained inside",e,". Doing nothing"),null)}).filter(function(a){return!!a})},y1=function(e,t,a,o){var r=g1(t,Array.isArray(e)?e:[e]);Rc[a]||(Rc[a]=new WeakMap);var n=Rc[a],s=[],l=new Set,i=new Set(r),u=function(f){!f||l.has(f)||(l.add(f),u(f.parentNode))};r.forEach(u);var c=function(f){!f||i.has(f)||Array.prototype.forEach.call(f.children,function(m){if(l.has(m))c(m);else try{var p=m.getAttribute(o),x=p!==null&&p!=="false",v=(us.get(m)||0)+1,y=(n.get(m)||0)+1;us.set(m,v),n.set(m,y),s.push(m),v===1&&x&&Tc.set(m,!0),y===1&&m.setAttribute(a,"true"),x||m.setAttribute(o,"true")}catch(d){console.error("aria-hidden: cannot operate on ",m,d)}})};return c(t),l.clear(),Yp++,function(){s.forEach(function(f){var m=us.get(f)-1,p=n.get(f)-1;us.set(f,m),n.set(f,p),m||(Tc.has(f)||f.removeAttribute(o),Tc.delete(f)),p||f.removeAttribute(a)}),Yp--,Yp||(us=new WeakMap,us=new WeakMap,Tc=new WeakMap,Rc={})}},dL=function(e,t,a){a===void 0&&(a="data-aria-hidden");var o=Array.from(Array.isArray(e)?e:[e]),r=t||h1(e);return r?(o.push.apply(o,Array.from(r.querySelectorAll("[aria-live], script"))),y1(o,r,a,"aria-hidden")):function(){return null}};var it=R(W(),1);var Ec=R(te(),1);function fL(e){let t=v1(e),a=it.forwardRef((o,r)=>{let{children:n,...s}=o,l=it.Children.toArray(n),i=l.find(k1);if(i){let u=i.props.children,c=l.map(f=>f===i?it.Children.count(u)>1?it.Children.only(null):it.isValidElement(u)?u.props.children:null:f);return(0,Ec.jsx)(t,{...s,ref:r,children:it.isValidElement(u)?it.cloneElement(u,void 0,c):null})}return(0,Ec.jsx)(t,{...s,ref:r,children:n})});return a.displayName=`${e}.Slot`,a}function v1(e){let t=it.forwardRef((a,o)=>{let{children:r,...n}=a;if(it.isValidElement(r)){let s=S1(r),l=x1(n,r.props);return r.type!==it.Fragment&&(l.ref=o?Rr(o,s):s),it.cloneElement(r,l)}return it.Children.count(r)>1?it.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var b1=Symbol("radix.slottable");function k1(e){return it.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===b1}function x1(e,t){let a={...t};for(let o in t){let r=e[o],n=t[o];/^on[A-Z]/.test(o)?r&&n?a[o]=(...l)=>{let i=n(...l);return r(...l),i}:r&&(a[o]=r):o==="style"?a[o]={...r,...n}:o==="className"&&(a[o]=[r,n].filter(Boolean).join(" "))}return{...e,...a}}function S1(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var Se=R(te(),1),Dc="Dialog",[mL,z_]=bS(Dc),[L1,Da]=mL(Dc),pL=e=>{let{__scopeDialog:t,children:a,open:o,defaultOpen:r,onOpenChange:n,modal:s=!0}=e,l=Ee.useRef(null),i=Ee.useRef(null),[u,c]=xS({prop:o,defaultProp:r??!1,onChange:n,caller:Dc});return(0,Se.jsx)(L1,{scope:t,triggerRef:l,contentRef:i,contentId:yc(),titleId:yc(),descriptionId:yc(),open:u,onOpenChange:c,onOpenToggle:Ee.useCallback(()=>c(f=>!f),[c]),modal:s,children:a})};pL.displayName=Dc;var hL="DialogTrigger",C1=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Da(hL,a),n=Aa(t,r.triggerRef);return(0,Se.jsx)(la.button,{type:"button","aria-haspopup":"dialog","aria-expanded":r.open,"aria-controls":r.contentId,"data-state":Jp(r.open),...o,ref:n,onClick:Xa(e.onClick,r.onOpenToggle)})});C1.displayName=hL;var Kp="DialogPortal",[I1,gL]=mL(Kp,{forceMount:void 0}),yL=e=>{let{__scopeDialog:t,forceMount:a,children:o,container:r}=e,n=Da(Kp,t);return(0,Se.jsx)(I1,{scope:t,forceMount:a,children:Ee.Children.map(o,s=>(0,Se.jsx)($l,{present:a||n.open,children:(0,Se.jsx)(Pp,{asChild:!0,container:r,children:s})}))})};yL.displayName=Kp;var Oc="DialogOverlay",vL=Ee.forwardRef((e,t)=>{let a=gL(Oc,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,n=Da(Oc,e.__scopeDialog);return n.modal?(0,Se.jsx)($l,{present:o||n.open,children:(0,Se.jsx)(A1,{...r,ref:t})}):null});vL.displayName=Oc;var w1=fL("DialogOverlay.RemoveScroll"),A1=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Da(Oc,a);return(0,Se.jsx)(Wp,{as:w1,allowPinchZoom:!0,shards:[r.contentRef],children:(0,Se.jsx)(la.div,{"data-state":Jp(r.open),...o,ref:t,style:{pointerEvents:"auto",...o.style}})})}),Vr="DialogContent",bL=Ee.forwardRef((e,t)=>{let a=gL(Vr,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,n=Da(Vr,e.__scopeDialog);return(0,Se.jsx)($l,{present:o||n.open,children:n.modal?(0,Se.jsx)(T1,{...r,ref:t}):(0,Se.jsx)(R1,{...r,ref:t})})});bL.displayName=Vr;var T1=Ee.forwardRef((e,t)=>{let a=Da(Vr,e.__scopeDialog),o=Ee.useRef(null),r=Aa(t,a.contentRef,o);return Ee.useEffect(()=>{let n=o.current;if(n)return dL(n)},[]),(0,Se.jsx)(kL,{...e,ref:r,trapFocus:a.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:Xa(e.onCloseAutoFocus,n=>{n.preventDefault(),a.triggerRef.current?.focus()}),onPointerDownOutside:Xa(e.onPointerDownOutside,n=>{let s=n.detail.originalEvent,l=s.button===0&&s.ctrlKey===!0;(s.button===2||l)&&n.preventDefault()}),onFocusOutside:Xa(e.onFocusOutside,n=>n.preventDefault())})}),R1=Ee.forwardRef((e,t)=>{let a=Da(Vr,e.__scopeDialog),o=Ee.useRef(!1),r=Ee.useRef(!1);return(0,Se.jsx)(kL,{...e,ref:t,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:n=>{e.onCloseAutoFocus?.(n),n.defaultPrevented||(o.current||a.triggerRef.current?.focus(),n.preventDefault()),o.current=!1,r.current=!1},onInteractOutside:n=>{e.onInteractOutside?.(n),n.defaultPrevented||(o.current=!0,n.detail.originalEvent.type==="pointerdown"&&(r.current=!0));let s=n.target;a.triggerRef.current?.contains(s)&&n.preventDefault(),n.detail.originalEvent.type==="focusin"&&r.current&&n.preventDefault()}})}),kL=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,trapFocus:o,onOpenAutoFocus:r,onCloseAutoFocus:n,...s}=e,l=Da(Vr,a),i=Ee.useRef(null),u=Aa(t,i);return VS(),(0,Se.jsxs)(Se.Fragment,{children:[(0,Se.jsx)(Dp,{asChild:!0,loop:!0,trapped:o,onMountAutoFocus:r,onUnmountAutoFocus:n,children:(0,Se.jsx)(Rp,{role:"dialog",id:l.contentId,"aria-describedby":l.descriptionId,"aria-labelledby":l.titleId,"data-state":Jp(l.open),...s,ref:u,onDismiss:()=>l.onOpenChange(!1)})}),(0,Se.jsxs)(Se.Fragment,{children:[(0,Se.jsx)(E1,{titleId:l.titleId}),(0,Se.jsx)(D1,{contentRef:i,descriptionId:l.descriptionId})]})]})}),Zp="DialogTitle",xL=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Da(Zp,a);return(0,Se.jsx)(la.h2,{id:r.titleId,...o,ref:t})});xL.displayName=Zp;var SL="DialogDescription",LL=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Da(SL,a);return(0,Se.jsx)(la.p,{id:r.descriptionId,...o,ref:t})});LL.displayName=SL;var CL="DialogClose",IL=Ee.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Da(CL,a);return(0,Se.jsx)(la.button,{type:"button",...o,ref:t,onClick:Xa(e.onClick,()=>r.onOpenChange(!1))})});IL.displayName=CL;function Jp(e){return e?"open":"closed"}var wL="DialogTitleWarning",[H_,AL]=vS(wL,{contentName:Vr,titleName:Zp,docsSlug:"dialog"}),E1=({titleId:e})=>{let t=AL(wL),a=`\`${t.contentName}\` requires a \`${t.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${t.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${t.docsSlug}`;return Ee.useEffect(()=>{e&&(document.getElementById(e)||console.error(a))},[a,e]),null},O1="DialogDescriptionWarning",D1=({contentRef:e,descriptionId:t})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${AL(O1).contentName}}.`;return Ee.useEffect(()=>{let r=e.current?.getAttribute("aria-describedby");t&&r&&(document.getElementById(t)||console.warn(o))},[o,e,t]),null},TL=pL;var RL=yL,EL=vL,OL=bL,DL=xL,PL=LL,ML=IL;var Mt=R(te(),1);function cs({...e}){return(0,Mt.jsx)(TL,{"data-slot":"dialog",...e})}function M1({...e}){let t=jr.useContext(xl);return t?(0,Mt.jsx)(RL,{"data-slot":"dialog-portal",container:t,...e}):null}function B1({children:e}){let t=jr.useContext(xl),[a,o]=jr.useState(!1);return jr.useEffect(()=>o(!0),[]),a&&t?(0,BL.createPortal)(e,t):null}function _1({className:e,...t}){return(0,Mt.jsx)(EL,{"data-slot":"dialog-overlay",className:$e("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",e),...t})}function ds({className:e,children:t,showCloseButton:a=!0,singleContainer:o=!1,...r}){return(0,Mt.jsxs)(o?B1:M1,{"data-slot":"dialog-portal",children:[(0,Mt.jsx)(_1,{}),(0,Mt.jsxs)(OL,{"data-slot":"dialog-content",className:$e("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",e),...r,children:[t,a&&(0,Mt.jsxs)(ML,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Mt.jsx)(qr,{}),(0,Mt.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function _L({className:e,...t}){return(0,Mt.jsx)("div",{"data-slot":"dialog-header",className:$e("flex flex-col gap-2 text-center sm:text-left",e),...t})}function Pc({className:e,...t}){return(0,Mt.jsx)("div",{"data-slot":"dialog-footer",className:$e("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",e),...t})}function fs({className:e,...t}){return(0,Mt.jsx)(DL,{"data-slot":"dialog-title",className:$e("text-lg leading-none font-semibold",e),...t})}function ms({className:e,...t}){return(0,Mt.jsx)(PL,{"data-slot":"dialog-description",className:$e("text-muted-foreground text-sm",e),...t})}var ae=R(te(),1),$p="image/jpeg,image/png,image/webp",q1={camera:"\u62CD\u7167\u5165\u53E3",album:"\u76F8\u518C\u6216\u6587\u4EF6",paste:"\u526A\u8D34\u677F",drop:"\u62D6\u653E"};function N1(e){let t=e;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||[502,504].includes(t?.response?.status||0)?"\u6682\u672A\u6536\u5230\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u70B9\u51FB\u91CD\u8BD5\u4E0A\u4F20\u3002":ft(e)}function UL({target:e,name:t,photos:a=[],canUpload:o,onBusy:r,onPhotoSaved:n,children:s}){let l=(0,Yt.useRef)(null),i=(0,Yt.useRef)(null),u=(0,Yt.useRef)(null),[c,f]=(0,Yt.useState)(!1),[m,p]=(0,Yt.useState)(!1),[x,v]=(0,Yt.useState)([]),[y,d]=(0,Yt.useState)(""),[h,g]=(0,Yt.useState)(""),[k,C]=(0,Yt.useState)(null),w=a.length>=6,S=w?`\u5DF2\u8FBE\u5230\u6BCF\u6761 ${6} \u5F20\u7167\u7247\u4E0A\u9650`:void 0,L=!o||c||w||x.length>0;(0,Yt.useEffect)(()=>()=>u.current?.abort(),[]);async function P(q){if(!o||u.current||!q.length)return;let U=new AbortController;u.current=U,f(!0),d(""),g(""),v([]),r(!0);let M=0;try{for(;M<q.length;M++){let z=q[M],ie=await tS(e,z.file,z.source,z.id,U.signal);n(e,ie)}g(`\u5DF2\u4FDD\u5B58 ${q.length} \u5F20`)}catch(z){U.signal.aborted||(v(q.slice(M)),d(`${q[M].file.name}\uFF1A${N1(z)}`))}finally{u.current=null,f(!1),r(!1)}}function O(q,U){if(!q.length||L||u.current)return;if(g(""),q.length+a.length>6){d(`\u6BCF\u6761\u8BB0\u5F55\u6700\u591A ${6} \u5F20\uFF0C\u8FD8\u53EF\u6DFB\u52A0 ${6-a.length} \u5F20\u3002`);return}let M=q.find(z=>!$p.split(",").includes(z.type)||!z.size||z.size>10485760);if(M){d(`${M.name}\uFF1A\u8BF7\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247\uFF0C\u6BCF\u5F20\u4E0D\u8D85\u8FC7 ${10485760/1024/1024} MB\u3002`);return}P(q.map(z=>({file:z,source:U,id:Ea()})))}function j(q){if(!q.currentTarget.contains(q.target))return;let U=Array.from(q.clipboardData.files),M=U.length?U:Array.from(q.clipboardData.items).filter(z=>z.kind==="file").map(z=>z.getAsFile()).filter(z=>z!==null);M.length&&!L&&(q.preventDefault(),O(M,"paste"))}function Ce(q){q.dataTransfer.types.includes("Files")&&(q.preventDefault(),p(!1),q.currentTarget.contains(q.target)&&O(Array.from(q.dataTransfer.files),"drop"))}return(0,ae.jsxs)("article",{className:`stocktake-row stocktake-photo-row${m?" is-dragging":""}`,"aria-label":`${t}\u76D8\u70B9`,tabIndex:o?0:void 0,onPaste:j,onDrop:Ce,onDragOver:q=>{!q.dataTransfer.types.includes("Files")||!q.currentTarget.contains(q.target)||(q.preventDefault(),q.dataTransfer.dropEffect=L?"none":"copy",L||p(!0))},onDragLeave:q=>{(!(q.relatedTarget instanceof Node)||!q.currentTarget.contains(q.relatedTarget))&&p(!1)},children:[s((0,ae.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247`,title:S,children:[a.length>0&&(0,ae.jsx)("div",{className:"stocktake-evidence-strip",children:a.map((q,U)=>(0,ae.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`\u67E5\u770B${t}\u7B2C ${U+1} \u5F20\u6838\u9A8C\u7167\u7247`,onClick:()=>C(q),children:[(0,ae.jsx)(NL,{url:xp(e,q.id,"thumbnail"),thumbnail:!0}),U===0&&a.length>1&&(0,ae.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:a.length})]},q.id))}),o&&(0,ae.jsxs)(ae.Fragment,{children:[(0,ae.jsx)("input",{ref:l,type:"file",hidden:!0,accept:$p,capture:"environment",disabled:L,"aria-label":`\u62CD\u6444${t}\u6838\u9A8C\u7167\u7247`,onChange:q=>{let U=Array.from(q.target.files||[]);q.target.value="",O(U,"camera")}}),(0,ae.jsx)("input",{ref:i,type:"file",hidden:!0,accept:$p,multiple:!0,disabled:L,"aria-label":`\u9009\u62E9${t}\u6838\u9A8C\u7167\u7247`,onChange:q=>{let U=Array.from(q.target.files||[]);q.target.value="",O(U,"album")}}),x.length>0?(0,ae.jsxs)(ae.Fragment,{children:[(0,ae.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u91CD\u8BD5\u4E0A\u4F20",title:"\u91CD\u8BD5\u4E0A\u4F20",onClick:()=>void P(x),children:(0,ae.jsx)(Wl,{})}),(0,ae.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u53D6\u6D88\u91CD\u8BD5",title:"\u53D6\u6D88\u91CD\u8BD5",onClick:()=>{v([]),d("")},children:(0,ae.jsx)(qr,{})})]}):(0,ae.jsxs)(ae.Fragment,{children:[(0,ae.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u62CD\u7167","aria-description":S,title:S||"\u62CD\u6444\u6838\u9A8C\u7167\u7247",disabled:L,onClick:()=>l.current?.click(),children:c?(0,ae.jsx)(Xt,{className:"animate-spin","aria-hidden":"true"}):(0,ae.jsx)(Fl,{"aria-hidden":"true"})}),(0,ae.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u9009\u7167\u7247","aria-description":S,title:S||"\u4ECE\u76F8\u518C\u6216\u6587\u4EF6\u9009\u62E9\u7167\u7247",disabled:L,onClick:()=>i.current?.click(),children:(0,ae.jsx)(jl,{"aria-hidden":"true"})})]})]}),(0,ae.jsx)("span",{role:"status",className:"sr-only",children:c?"\u4FDD\u5B58\u7167\u7247\u4E2D":h})]})),y&&(0,ae.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:y}),k&&(0,ae.jsx)(cs,{open:!0,onOpenChange:q=>{q||C(null)},children:(0,ae.jsxs)(ds,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,ae.jsxs)(_L,{children:[(0,ae.jsxs)(fs,{children:[t," \xB7 \u6838\u9A8C\u7167\u7247"]}),(0,ae.jsxs)(ms,{children:[q1[k.source]," \xB7 ",k.uploadedBy," \xB7 \u767B\u8BB0\u4E8E ",new Date(k.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,ae.jsx)(NL,{url:xp(e,k.id,"original")})]})})]})}function NL({url:e,thumbnail:t=!1}){let[a,o]=(0,Yt.useState)(!1);return a?t?(0,ae.jsx)(Vl,{"aria-hidden":"true"}):(0,ae.jsxs)("div",{className:"stocktake-evidence-status",children:["\u7167\u7247\u52A0\u8F7D\u5931\u8D25 ",(0,ae.jsx)(Z,{variant:"outline",onClick:()=>o(!1),children:"\u91CD\u65B0\u52A0\u8F7D"})]}):(0,ae.jsx)("img",{src:e,alt:t?"":"\u5E26\u6C34\u5370\u7684\u62BD\u76D8\u6838\u9A8C\u7167\u7247",loading:t?"lazy":void 0,decoding:"async",onError:()=>o(!0),className:t?"":"mx-auto max-h-[65dvh] max-w-full object-contain"})}var F=R(te(),1),zL=(0,gt.memo)(function({line:t,month:a,scope:o="sample",readOnly:r,searchPeople:n,onSaved:s,onPhotoSaved:l,onBusy:i,drafts:u}){let c=Ko(),f=ja(c,"update",t.inventory),m=ja(c,"confirm",t.inventory),p=`${o}:${a}:${t.inventory.building}:${t.inventory.recordId}`,x=t.status==="confirmed"||r||!f&&!m?void 0:u.get(p),v=t.inventory.unit,y=x&&!x.retry&&vh(t,x)?{...x,baseVersion:t.version,quantityUnit:v,quantity:""}:x,[d,h]=(0,gt.useState)(y?.quantity??(t.actualQuantity===null?"":String(t.actualQuantity))),[g,k]=(0,gt.useState)(y?y.person:t.confirmer),[C,w]=(0,gt.useState)(!1),[S,L]=(0,gt.useState)(y?.note??t.note),[,P]=(0,gt.useState)(0),[O,j]=(0,gt.useState)(y?.retry?"error":"ready"),[Ce,q]=(0,gt.useState)(null),[U,M]=(0,gt.useState)(y?.retry?"\u4E0A\u6B21\u4FDD\u5B58\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5\u3002":""),z=mi(t,{quantity:d,person:g,note:S}),ie=(0,gt.useRef)(!1),E=(0,gt.useRef)(y?.retry??null),[Rt,Ie]=(0,gt.useState)(t.version);Rt!==t.version&&(Ie(t.version),!y&&!E.current&&(h(t.actualQuantity===null?"":String(t.actualQuantity)),k(t.confirmer),L(t.note))),(0,gt.useEffect)(()=>{if(r||!f&&!m)return;if(!z&&!E.current){u.delete(p);return}u.set(p,{baseVersion:y?.baseVersion??t.version,quantityUnit:E.current?y?.quantityUnit:v,quantity:d,person:g,note:S,dirty:z,retry:E.current});let we=u instanceof st?u.issue(p):"";we&&(M(we),j("error"))},[u,p,d,g,S,z,v,r,f,m]),(0,gt.useEffect)(()=>{t.status==="confirmed"&&(h(String(t.actualQuantity)),k(t.confirmer),L(t.note),u instanceof st?u.clearConfirmed(p):u.delete(p))},[t.status,t.actualQuantity,t.confirmer,t.note,u,p]);let $=!!E.current,De;try{De=E.current?JSON.parse(E.current.signature)[0]:void 0}catch{}let ye=u instanceof st?u.issue(p):"",ve=o==="review"&&u instanceof st&&!!u.readTask(`bulk:review:${a}:${t.inventory.building}`),Ct=y?.baseVersion!==void 0&&y.baseVersion!==t.version&&!$,Y=C||!!ve||r||!f&&!m||t.status==="confirmed"||O==="submitting"||u instanceof st&&u.recoveryBlocked(p)||Ct,ee=!r&&(f||m)&&!ve&&!$&&O!=="submitting"&&!(u instanceof st&&u.recoveryBlocked(p)),Et=!!ve||$||Ct||!!ye||r||!f&&!m||t.status==="confirmed"||O==="submitting",ct=d.trim()&&Number.isFinite(Number(d))?Math.round((Number(d)-t.inventory.quantity)*1e3)/1e3:null,tt=()=>{j("ready"),M("")};async function Bt(we){if(ie.current||Y||E.current&&De!==we)return;let Te=!!E.current;if(we==="confirm"?!m:!f)return;let ue;try{if(ue=E.current?E.current.request.actualQuantity:kh(d),we==="confirm"&&!E.current){if(ue===null)throw new Error("\u8BF7\u586B\u5199\u5B9E\u9645\u6570\u91CF");if(!g)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");if(ct!==0&&!S.trim())throw new Error("\u8BF7\u586B\u5199\u5DEE\u5F02\u8BF4\u660E")}}catch(le){j("error"),M(ft(le));return}let G={scope:o,month:a,building:t.inventory.building,recordId:t.inventory.recordId,expectedVersion:t.version,actualQuantity:ue,confirmer:g,note:S};E.current=hS(we,G,E.current,()=>Ea()),u.set(p,{quantityUnit:Te?y?.quantityUnit:v,quantity:d,person:g,note:S,dirty:z,retry:E.current});try{u instanceof st&&u.assertSaved(p)}catch(le){Te||(E.current=null,u.set(p,{baseVersion:t.version,quantityUnit:v,quantity:d,person:g,note:S,dirty:z,retry:null})),j("error"),M(ft(le));return}ie.current=!0,j("submitting"),q(we),M(""),i(t.inventory.recordId,!0);try{let le=await cS(we,E.current.request);E.current=null,gS(u,p,le.line,{quantity:le.line.inventory.unit===v?d:"",person:g,note:S}),s(le.line,le.sheetVersion);let dt=u instanceof st?u.issue(p):"";M(dt),j(dt?"error":"success")}catch(le){let dt=le?.response?.status;!Te&&dt&&[400,403,404,409,422].includes(dt)&&(E.current=null,u.set(p,{baseVersion:t.version,quantityUnit:v,quantity:d,person:g,note:S,dirty:z,retry:null})),j("error"),M(ft(le))}finally{ie.current=!1,q(null),i(t.inventory.recordId,!1)}}let at=we=>(0,F.jsxs)(F.Fragment,{children:[(0,F.jsxs)("div",{className:"stocktake-item",children:[(0,F.jsxs)("div",{className:we?"stocktake-item-top":void 0,children:[(0,F.jsx)("strong",{title:t.inventory.name,children:t.inventory.name}),we]}),(0,F.jsx)("small",{children:[t.inventory.sku,t.inventory.specification].filter(Boolean).join(" \xB7 ")}),(0,F.jsx)("span",{className:"stocktake-mobile-location",children:t.inventory.location})]}),(0,F.jsx)("span",{className:"stocktake-location",children:t.inventory.location||"\u2014"}),(0,F.jsx)("div",{className:"stocktake-reasons",children:t.reasons.map(Te=>(0,F.jsx)(zr,{variant:"outline",className:Te==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:Te==="random"?"\u62BD\u67E5":"\u53D8\u52A8"},Te))}),(0,F.jsxs)("div",{className:"stocktake-number",children:[(0,F.jsx)("span",{className:"stocktake-mobile-label",children:"\u53F0\u8D26"}),t.inventory.quantity,(0,F.jsx)("small",{children:t.inventory.unit})]}),(0,F.jsxs)("label",{children:[(0,F.jsx)("span",{className:"stocktake-mobile-label",children:"\u5B9E\u76D8"}),t.quantityReviewRequired&&(0,F.jsxs)("small",{children:["\u5355\u4F4D\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u6309",v||"\u65B0\u5355\u4F4D","\u91CD\u65B0\u586B\u5199\u6570\u91CF"]}),(0,F.jsx)(Ta,{"aria-label":`${t.inventory.name}\u5B9E\u9645\u6570\u91CF`,inputMode:"decimal",value:d,placeholder:"\u6570\u91CF",disabled:Et,onChange:Te=>{h(Te.target.value),tt()}})]}),(0,F.jsxs)("div",{className:`stocktake-number ${ct?"stocktake-difference":""}`,children:[(0,F.jsx)("span",{className:"stocktake-mobile-label",children:"\u5DEE\u5F02"}),ct===null?"\u2014":ct>0?`+${ct}`:ct]}),(0,F.jsxs)("div",{className:"stocktake-confirmer",children:[(0,F.jsx)("span",{className:"stocktake-mobile-label",children:"\u786E\u8BA4\u4EBA"}),t.status==="confirmed"?(0,F.jsxs)("span",{children:[t.confirmer?.name,(0,F.jsx)("small",{className:"stocktake-confirmed-time",children:t.confirmedAt?new Date(t.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,F.jsx)(gc,{label:`${t.inventory.name}\u786E\u8BA4\u4EBA`,value:g,disabled:Et,search:n,onChange:Te=>{k(Te),tt()}})]}),(0,F.jsx)("div",{className:"stocktake-row-actions",children:t.status==="confirmed"?t.sync?.status==="error"?(0,F.jsx)(zr,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"\u5DF2\u786E\u8BA4 \xB7 \u7ED3\u679C\u5F85\u6838\u5BF9"}):t.sync&&t.sync.status!=="success"?(0,F.jsx)(zr,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"\u5DF2\u786E\u8BA4 \xB7 \u540E\u53F0\u540C\u6B65\u4E2D"}):(0,F.jsx)(zr,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"\u5DF2\u786E\u8BA4"}):(0,F.jsxs)(F.Fragment,{children:[f&&(0,F.jsx)(Z,{size:"sm",variant:"ghost",disabled:Y||!f||$&&De!=="draft",onClick:()=>void Bt("draft"),children:O==="submitting"&&Ce==="draft"?"\u6682\u5B58\u4E2D":$&&De==="draft"?"\u6838\u5BF9\u539F\u6682\u5B58":"\u6682\u5B58"}),m&&(0,F.jsx)(Z,{size:"sm",disabled:Y||!m||$&&De!=="confirm",onClick:()=>void Bt("confirm"),children:O==="submitting"&&Ce==="confirm"?"\u786E\u8BA4\u4E2D":$&&De==="confirm"?"\u6838\u5BF9\u539F\u786E\u8BA4":"\u786E\u8BA4"})]})}),(S.length>0||ct!==null&&ct!==0)&&(0,F.jsxs)("label",{className:"stocktake-line-note",children:[(0,F.jsx)("span",{children:"\u5DEE\u5F02\u8BF4\u660E"}),(0,F.jsx)(Ta,{"aria-label":`${t.inventory.name}\u5DEE\u5F02\u8BF4\u660E`,value:S,disabled:Et,maxLength:1e3,onChange:Te=>{L(Te.target.value),tt()}})]}),ve&&(0,F.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"\u672C\u697C\u6279\u91CF\u8BF7\u6C42\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u6253\u5F00\u6279\u91CF\u786E\u8BA4\u67E5\u8BE2\u539F\u4EFB\u52A1\u3002"}),$&&De==="refresh-line"&&(0,F.jsx)(Z,{size:"sm",variant:"outline",disabled:Y||!f,onClick:()=>void Bt("refresh-line"),children:"\u6838\u5BF9\u539F\u53F0\u8D26\u5237\u65B0"}),ye&&(0,F.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[ye,u instanceof st&&u.canDiscardObsoleteDraft(p)&&(0,F.jsx)(Z,{size:"sm",variant:"outline",disabled:r||!f&&!m||!!ve||$||O==="submitting",onClick:()=>{if(!(r||!f&&!m||ve||$||O==="submitting")){if(!u.discardObsoleteDraft(p)){M("\u65E7\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),j("error");return}h(t.actualQuantity===null?"":String(t.actualQuantity)),k(t.confirmer),L(t.note),M(""),j("ready"),P(Te=>Te+1)}},children:"\u653E\u5F03\u65E7\u8349\u7A3F\uFF0C\u91CD\u65B0\u6838\u5BF9"})]}),Ct&&(0,F.jsxs)("div",{role:"alert",children:["\u670D\u52A1\u5668\u76D8\u70B9\u6570\u636E\u5DF2\u66F4\u65B0\uFF0C\u539F\u8349\u7A3F\u5DF2\u4FDD\u7559\u3002",(0,F.jsx)(Z,{variant:"outline",size:"sm",disabled:!ee,onClick:()=>{if(!yS(u,p,ee)){M("\u539F\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),j("error");return}h(t.actualQuantity===null?"":String(t.actualQuantity)),k(t.confirmer),L(t.note),M(""),j("ready")},children:"\u4F7F\u7528\u670D\u52A1\u5668\u6700\u65B0\u6570\u636E"})]}),(z||O==="error"||O==="success")&&t.status!=="confirmed"&&(0,F.jsx)("div",{className:"stocktake-line-feedback",role:O==="error"?"alert":"status",children:O==="error"?(0,F.jsxs)(F.Fragment,{children:[(0,F.jsx)("span",{children:U}),f&&!$&&U.includes("\u5E93\u5B58\u5DF2\u53D8\u5316")&&(0,F.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>void Bt("refresh-line"),children:"\u66F4\u65B0\u53F0\u8D26\u6570\u91CF"})]}):O==="success"&&!z?"\u8349\u7A3F\u5DF2\u4FDD\u5B58":z?"\u672A\u4FDD\u5B58":null})]});return o==="sample"?(0,F.jsx)(UL,{target:{month:a,building:t.inventory.building,recordId:t.inventory.recordId},name:t.inventory.name,photos:t.photos,canUpload:!Et&&f,onBusy:we=>{w(we),i(`photo:${p}`,we)},onPhotoSaved:l,children:at}):(0,F.jsx)("article",{className:"stocktake-row","aria-label":`${t.inventory.name}\u76D8\u70B9`,children:at()})});var sr=R(te(),1);function HL({month:e,onChange:t,label:a,disabled:o=!1}){let r=di();return(0,sr.jsxs)("div",{role:"group","aria-label":`${a}\u5207\u6362`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,sr.jsx)(Z,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0A\u4E2A\u6708`,disabled:o||e<="2000-01",onClick:()=>t(zc(e,-1)),children:(0,sr.jsx)(Br,{})}),(0,sr.jsx)(Ta,{"aria-label":a,type:"month",value:e,min:"2000-01",max:r,disabled:o,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:n=>{let s=n.target.value;s&&fi(s,r)===s&&t(s)}}),(0,sr.jsx)(Z,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0B\u4E2A\u6708`,disabled:o||e>=r,onClick:()=>t(zc(e,1)),children:(0,sr.jsx)(_r,{})})]})}var Pa=R(W(),1);var Oe=R(te(),1);function FL({open:e,onOpenChange:t,sheet:a,drafts:o,searchPeople:r,onSubmitting:n,onSaved:s,onAccepted:l}){let i=o instanceof st?o:null,u=`bulk:review:${a.month}:${a.building}`,c=i?.readTask(u),f=c?.retry?.request,m=!c||!!(f&&f.month===a.month&&f.building===a.building&&f.scope==="review"&&typeof f.clientMutationId=="string"&&Array.isArray(f.lines)||!f&&c.accepted?.month===a.month&&c.accepted?.building===a.building&&typeof c.accepted?.id=="string"),[p,x]=(0,Pa.useState)(m&&f?.confirmer||null),[v,y]=(0,Pa.useState)("ready"),[d,h]=(0,Pa.useState)(""),[g,k]=(0,Pa.useState)([]),C=(0,Pa.useRef)(!1),w=(0,Pa.useRef)(m&&c?.accepted||null),S=(0,Pa.useRef)(m&&c?.retry||null),L=a.lines.filter(U=>U.status==="draft"),P=vo(Ko(),"confirm",L);(0,Pa.useEffect)(()=>{e&&(y("ready"),h(""),a.bulkTask&&["queued","running"].includes(a.bulkTask.status)?(w.current=a.bulkTask,x(a.bulkTask.confirmer||null),Ce()):a.bulkTask?.confirmer&&x(a.bulkTask.confirmer))},[e]);let O=U=>`review:${a.month}:${a.building}:${U}`,j=U=>{let M=w.current?.status==="success"?w.current.failures??[]:U.latestBulk?.failures??[],z=S.current?.request.lines.map(ie=>ie.recordId)??L.map(ie=>ie.inventory.recordId);for(let ie of ph(U.lines,z,M))o.delete(O(ie));S.current=null,w.current=null,i?.deleteTask(u),s(U),k(M),y("success")};async function Ce(){if(C.current)return;if(!m||i?.recoveryBlocked(u)){h(i?.issue(u)||"\u539F\u6279\u91CF\u8BF7\u6C42\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),y("error");return}let U=!!(S.current||w.current);h("");try{let M=Ie=>{w.current=Ie.status==="error"?null:Ie,i?.saveTask(u,{retry:S.current,accepted:w.current}),y("accepted"),l?.(Ie)};if(w.current){C.current=!0,y("accepted"),n(!0);let Ie=await Lp(w.current,M);j(Ie);return}if(!S.current&&L.some(Ie=>o.get(O(Ie.inventory.recordId))?.retry))throw new Error("\u8BF7\u5148\u6838\u5BF9\u539F\u5355\u6761\u76D8\u70B9\u8BF7\u6C42\uFF0C\u518D\u529E\u7406\u6279\u91CF\u786E\u8BA4");if(!P)throw new Error("\u5F53\u524D\u6743\u9650\u4E0D\u80FD\u786E\u8BA4\u6240\u9009\u76D8\u70B9\u6761\u76EE");if(!p)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");let z=S.current?.request.lines||bh(a,o),ie={scope:"review",month:a.month,building:a.building,expectedVersion:a.version,confirmer:p,lines:z},E=JSON.stringify(ie);S.current||(S.current={signature:E,request:{...ie,clientMutationId:Ea()}}),i?.saveTask(u,{retry:S.current,accepted:w.current}),i?.assertSaved(u),C.current=!0,y("submitting"),n(!0);let Rt=await sS(S.current.request,M);j(Rt)}catch(M){let z=M?.response?.status;S.current&&!U&&!w.current&&(!C.current||z&&[400,403,404,409,422].includes(z))&&(S.current=null,i?.deleteTask(u)),h(ft(M)),y("error")}finally{C.current=!1,n(!1)}}let q=U=>{v==="submitting"||v==="accepted"||(U&&(y("ready"),h("")),t(U))};return(0,Oe.jsx)(cs,{open:e,onOpenChange:q,children:(0,Oe.jsxs)(ds,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Oe.jsx)(fs,{children:v==="success"?g.length?"\u6838\u76D8\u90E8\u5206\u786E\u8BA4":"\u6838\u76D8\u5DF2\u786E\u8BA4":"\u4E00\u952E\u786E\u8BA4\u5E93\u5B58\u6838\u76D8"}),(0,Oe.jsx)(ms,{className:"sr-only",children:"\u786E\u8BA4\u5F53\u524D\u697C\u680B\u5168\u90E8\u5F85\u786E\u8BA4\u5E93\u5B58\u6761\u76EE"}),v==="success"?g.length?(0,Oe.jsxs)("div",{className:"space-y-2",children:[(0,Oe.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[a.building,"\u5E93\u5B58\u6838\u76D8\u90E8\u5206\u786E\u8BA4\uFF1A",g.length," \u9879\u672A\u786E\u8BA4\uFF0C\u4ECD\u4E3A\u8349\u7A3F\u53EF\u5355\u72EC\u91CD\u8BD5\uFF1B\u5DF2\u786E\u8BA4\u9879\u98DE\u4E66\u540C\u6B65\u4E2D"]}),(0,Oe.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:g.map(U=>(0,Oe.jsxs)("li",{children:[U.name,"\uFF1A",U.reason]},U.recordId))})]}):(0,Oe.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[a.building,"\u5E93\u5B58\u6838\u76D8\u5DF2\u786E\u8BA4\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"]}):(0,Oe.jsxs)(Oe.Fragment,{children:[(0,Oe.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Oe.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,Oe.jsxs)("strong",{children:[L.length," \u9879\u5F85\u786E\u8BA4"]})]}),(0,Oe.jsx)("p",{className:"text-sm text-slate-600",children:"\u786E\u8BA4\u672C\u697C\u5168\u90E8\u5F85\u786E\u8BA4\u6761\u76EE\uFF08\u542B\u5176\u4ED6\u5206\u9875\uFF09\u3002\u624B\u586B\u6570\u91CF\u4FDD\u7559\uFF0C\u7A7A\u767D\u6570\u91CF\u6309\u53F0\u8D26\u8865\u9F50\u3002"}),(0,Oe.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,Oe.jsx)("span",{children:"\u6279\u91CF\u786E\u8BA4\u4EBA"}),(0,Oe.jsx)(gc,{label:"\u6279\u91CF\u786E\u8BA4\u4EBA",value:p,onChange:x,search:r,disabled:v==="submitting"||v==="accepted"||!!S.current})]}),v==="accepted"&&(0,Oe.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"\u8BF7\u6C42\u5DF2\u53D7\u7406\uFF0C\u6B63\u5728\u6838\u67E5\u4EBA\u5458\u548C\u5E93\u5B58\u2026"}),d&&(0,Oe.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:d})]}),(0,Oe.jsxs)(Pc,{children:[(0,Oe.jsx)(Z,{variant:"outline",disabled:v==="submitting"||v==="accepted",onClick:()=>q(!1),children:v==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),v!=="success"&&(0,Oe.jsx)(Z,{disabled:v==="submitting"||v==="accepted"||!w.current&&!P||!L.length&&!w.current&&!S.current,onClick:()=>void Ce(),children:v==="accepted"?"\u5904\u7406\u4E2D\u2026":v==="submitting"?"\u6B63\u5728\u63D0\u4EA4\u2026":w.current?"\u67E5\u8BE2\u5904\u7406\u7ED3\u679C":S.current?"\u6838\u5BF9\u539F\u6279\u91CF\u8BF7\u6C42":"\u786E\u8BA4\u672C\u697C\u5168\u90E8\u6761\u76EE"})]})]})})}var lr=R(W(),1);var ut=R(te(),1);function GL({open:e,onOpenChange:t,sheet:a,onSubmitting:o,onSaved:r}){let n=mc(Ko(),a),[s,l]=(0,lr.useState)("ready"),[i,u]=(0,lr.useState)(""),c=(0,lr.useRef)(!1),f=(0,lr.useRef)(null);(0,lr.useEffect)(()=>{e&&(l("ready"),u(""))},[e]);let m=a.latestBulk;async function p(){if(!(!n||c.current||!m||m.status!=="confirmed")){c.current=!0,l("submitting"),u(""),o(!0);try{(!f.current||f.current.batchId!==m.id||f.current.expectedVersion!==a.version)&&(f.current={month:a.month,building:a.building,scope:"review",expectedVersion:a.version,batchId:m.id,clientMutationId:Ea()}),r(await lS(f.current)),f.current=null,l("success")}catch(x){u(ft(x)),l("error")}finally{c.current=!1,o(!1)}}}return(0,ut.jsx)(cs,{open:e,onOpenChange:x=>{c.current||t(x)},children:(0,ut.jsxs)(ds,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,ut.jsx)(fs,{children:s==="success"?"\u6279\u91CF\u786E\u8BA4\u5DF2\u64A4\u9500":"\u64A4\u9500\u6700\u8FD1\u4E00\u6B21\u6279\u91CF\u786E\u8BA4"}),(0,ut.jsx)(ms,{className:"sr-only",children:"\u6062\u590D\u672C\u6279\u6761\u76EE\u7684\u786E\u8BA4\u524D\u8349\u7A3F\uFF0C\u4FDD\u7559\u5176\u4ED6\u786E\u8BA4\u8BB0\u5F55"}),s==="success"?(0,ut.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"\u5DF2\u6062\u590D\u5F85\u76D8\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"}):(0,ut.jsxs)(ut.Fragment,{children:[(0,ut.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,ut.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,ut.jsxs)("strong",{children:[m?.count||0," \u9879"]})]}),(0,ut.jsxs)("p",{className:"text-sm text-slate-600",children:["\u786E\u8BA4\u4EBA\uFF1A",m?.confirmer.name," \xB7"," ",m?.confirmedAt?new Date(m.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"\u2014"]}),(0,ut.jsx)("p",{className:"text-sm text-slate-600",children:"\u6062\u590D\u8FD9\u6279\u6761\u76EE\u786E\u8BA4\u524D\u7684\u6570\u91CF\u3001\u786E\u8BA4\u4EBA\u548C\u5F85\u76D8\u72B6\u6001\u3002\u6B64\u524D\u9010\u9879\u786E\u8BA4\u7684\u8BB0\u5F55\u4FDD\u7559\u3002"}),i&&(0,ut.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:i})]}),(0,ut.jsxs)(Pc,{children:[(0,ut.jsx)(Z,{variant:"outline",disabled:s==="submitting",onClick:()=>t(!1),children:s==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),s!=="success"&&(0,ut.jsx)(Z,{disabled:!n||s==="submitting"||m?.status!=="confirmed",onClick:()=>void p(),children:s==="submitting"?"\u6B63\u5728\u64A4\u9500\u2026":"\u64A4\u9500\u672C\u6279\u786E\u8BA4"})]})]})})}var T=R(te(),1),VL=50,U1=di;function eh({onBack:e,allowedBuildings:t=Vu,month:a,onMonthChange:o,scope:r,onScopeChange:n,initialBuilding:s,onBuildingChange:l,initialFilter:i,drafts:u,readOnlyReason:c}){let f=Ko(),m=ja(f,"create"),p=s&&t.includes(s)?s:t[0],[x,v]=(0,H.useState)(null),[y,d]=(0,H.useState)(null),h=vo(f,"confirm",y?.lines||[]),g=vo(f,"update",y?.lines||[]),k=mc(f,y),[C,w]=(0,H.useState)("loading"),[S,L]=(0,H.useState)(""),[P,O]=(0,H.useState)(!1),[j,Ce]=(0,H.useState)(null),q=(0,H.useRef)(!1),U=(0,H.useRef)(!0);(0,H.useEffect)(()=>(U.current=!0,()=>{U.current=!1}),[]);let[M,z]=(0,H.useState)(null),[ie,E]=(0,H.useState)("idle"),[Rt,Ie]=(0,H.useState)(""),[$,De]=(0,H.useState)(!1),[ye,ve]=(0,H.useState)(0),[Ct,Y]=(0,H.useState)(i&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(i)?i:"all"),[ee,Et]=(0,H.useState)(""),[ct,tt]=(0,H.useState)(1),[Bt,at]=(0,H.useState)(new Set),we=(0,H.useRef)(0),Te=(0,H.useRef)(!1),ue=(0,H.useRef)(new Map),G=(0,H.useRef)(new Map),le=(0,H.useRef)(new Map),dt=(0,H.useRef)(new Map),[Qa,Xr]=(0,H.useState)(!1),[Mc,Wa]=(0,H.useState)(!1),[Ma,Bc]=(0,H.useState)(null),[ri,ps]=(0,H.useState)(""),[th,ah]=(0,H.useState)(!1),[QL,oh]=(0,H.useState)(0),_c=(0,H.useRef)(!1),ni=(0,H.useRef)(null),It=(0,H.useRef)(""),me=`${r}:${a}:${p}`,si=ci(y);It.current=me,(0,H.useEffect)(()=>Ce(null),[me]),(0,H.useEffect)(()=>{let A=!1,N,X=Date.now()+12e4;if(Bc(null),ps(""),!y||y.month!==a||y.building!==p||y.scope!==r||a<"2026-10")return;async function ce(){try{let pe=await iS(a,p,r);if(A)return;Bc(pe),ps(""),(pe.pending+pe.syncing>0||pe.error>0)&&Date.now()<X&&(N=setTimeout(()=>void ce(),5e3))}catch(pe){A||ps(ft(pe))}}return ce(),()=>{A=!0,N&&clearTimeout(N)}},[a,p,r,y?.version,QL]);async function WL(){if(!g||_c.current)return;_c.current=!0;let A=me;ni.current?.key!==A&&(ni.current={key:A,id:Ea()}),ah(!0),ps("");try{let N=await uS({month:a,building:p,scope:r,clientMutationId:ni.current.id});ni.current=null,It.current===A&&(Bc(N),oh(X=>X+1))}catch(N){It.current===A&&ps(ft(N))}finally{ah(!1),_c.current=!1}}let li=r==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8",xo=a===U1(),Qr=(0,H.useCallback)(async(A=!1)=>{let N=++we.current;A&&ve(ce=>ce+1),L("");let X=`${r}:${a}:${p}`;if(!A&&ue.current.get(X)){d(ue.current.get(X)),v(G.current.get(a)||null),z(G.current.get(a)?.generation||null),w("ready");return}ue.current.get(X)||(d(null),w("loading"));try{let[ce,pe]=await Promise.all([Jl(a,p,r),Sp(a)]);if(N!==we.current)return;let yt=ue.current.get(X),qt=Uc(ce,yt);ue.current.set(X,qt),G.current.set(a,pe),d(qt),v(pe),z(pe.generation||null),De(!1),w("ready")}catch(ce){N===we.current&&(L(ft(ce)),w("error"))}},[a,p,r]);(0,H.useEffect)(()=>(Qr(),()=>{we.current++}),[Qr]),(0,H.useEffect)(()=>{tt(1),Et(""),Y(i&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(i)?i:"all"),Xr(!1),Wa(!1)},[r,a,p,i]),(0,H.useEffect)(()=>{Ie(""),E("idle"),De(!1)},[a]),(0,H.useEffect)(()=>{if(!M||M.month!==a||$||!(M.status==="queued"||M.status==="running"||M.status==="error"&&M.retryAt))return;let A=!1,N,X=we.current,ce=Date.now()+12e4,pe=async()=>{try{let yt=await Sp(a);if(A||X!==we.current)return;if(G.current.set(a,yt),v(yt),Ie(""),!ue.current.get(me)&&yt.buildings.some(vs=>vs.building===p&&(r==="review"?vs.review?.status:vs.status)!=="not_started")){let vs=await Jl(a,p,r);if(A||X!==we.current)return;let mh=Uc(vs,ue.current.get(me));ue.current.set(me,mh),d(mh),w("ready")}z(yt.generation||null);let qt=yt.generation;if(!qt||!(qt.status==="queued"||qt.status==="running"||qt.status==="error"&&qt.retryAt))return;if(Date.now()>=ce){De(!0);return}N=setTimeout(()=>void pe(),2e3)}catch(yt){!A&&X===we.current&&(Ie(`\u751F\u6210\u72B6\u6001\u8BFB\u53D6\u5931\u8D25\uFF1A${ft(yt)}`),De(!0))}};return N=setTimeout(()=>void pe(),500),()=>{A=!0,clearTimeout(N)}},[M?.id,M?.status,M?.retryAt,a,p,me,r,$,ye]);let rh=(0,H.useCallback)(A=>{let N=A.toLocaleLowerCase(),X=le.current.get(N);if(!X){X=aS(A),le.current.set(N,X);let ce=X;ce.finally(()=>{le.current.get(N)===ce&&le.current.delete(N)}).catch(()=>{}),le.current.size>100&&le.current.delete(le.current.keys().next().value)}return X},[]),YL=(0,H.useCallback)((A,N)=>{let X=ue.current.get(me);if(!X||ci(X)!==si)return;L(pe=>pe==="\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE"?"":pe);let ce={...X,version:Math.max(X.version,N),lines:X.lines.map(pe=>pe.inventory.recordId!==A.inventory.recordId||pe.inventory.building!==A.inventory.building||pe.inventory.specialty!==A.inventory.specialty?pe:pe.version>A.version?r==="sample"?Nc(pe,A):pe:r==="sample"?Nc(A,pe):A)};ue.current.set(me,ce),It.current===me&&d(ce)},[me,si,r]),KL=(0,H.useCallback)((A,N)=>{let X=`sample:${A.month}:${A.building}`,ce=ue.current.get(X);if(X!==me||!ce||ci(ce)!==si)return;let pe={...ce,lines:ce.lines.map(yt=>yt.inventory.recordId===A.recordId&&!yt.photos?.some(qt=>qt.id===N.id)?{...yt,photos:[...yt.photos||[],N]}:yt)};ue.current.set(X,pe),It.current===X&&d(pe)},[me,si]),ZL=(0,H.useCallback)((A,N)=>at(X=>{let ce=new Set(X);return N?ce.add(A):ce.delete(A),ce}),[]),nh=(0,H.useMemo)(()=>({filter:Ct,search:ee}),[Ct,ee]),ii=(0,H.useDeferredValue)(nh),sh=ii!==nh,hs=(0,H.useMemo)(()=>xh(y?.lines||[],ii.filter,ii.search),[y,ii]),qc=Math.max(1,Math.ceil(hs.length/VL)),ir=Math.min(ct,qc),lh=(0,H.useMemo)(()=>gh(hs),[hs]),JL=(0,H.useMemo)(()=>yh(lh,ir,VL),[lh,ir]),ui=y?.lines.filter(A=>A.status==="confirmed").length||0,ih=A=>{let N=dt.current.get(A);return N||(N=Ea(),dt.current.set(A,N)),N};async function $L(){if(!(!m||Te.current||!xo)){Te.current=!0,E("submitting"),Ie("");try{let A=await rS({month:a,clientMutationId:ih(`generate:${a}`)});if(dt.current.delete(`generate:${a}`),E("idle"),It.current!==me)return;z(A),De(!1),(A.status==="success"||A.status==="error"&&!A.retryAt)&&await Qr(!0)}catch(A){if(It.current!==me){E("idle");return}Ie(`\u751F\u6210\u8BF7\u6C42\u672A\u786E\u8BA4\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u6216\u91CD\u8BD5\uFF1A${ft(A)}`),E("error")}finally{Te.current=!1}}}async function e0(){if(!(!h||!y||Te.current||Bt.size)){if(ui!==y.lines.length){Y("pending"),tt(1),L("\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE");return}Te.current=!0,w("submitting"),L("");try{let A=await dS({scope:r,month:a,building:p,expectedVersion:y.version,clientMutationId:ih(`finish:${me}:${y.version}`)}),N={...y,...A};ue.current.set(me,N),It.current===me&&(d(N),w("ready"))}catch(A){It.current===me&&(L(ft(A)),w("error"))}finally{Te.current=!1}}}let _t=Bt.size>0||C==="submitting"||ie==="submitting",uh=vo(f,"export",y?.lines||[]),ch=!!(y&&y.month===a&&y.building===p&&y.scope===r&&y.lines.length&&t.includes(p)&&vo(f,"read",y.lines)&&uh);async function t0(){if(!ch||!y||q.current||_t||C==="loading")return;q.current=!0,O(!0),Ce(null);let A=me;try{let[N,{downloadStocktakeExport:X}]=await Promise.all([oS(a,p,r),import("./chunks/inventory-stocktake.export-FCRFE5A2.mjs")]);if(!U.current||It.current!==A)return;if(!N||N.month!==a||N.building!==p||N.scope!==r)throw new Error("\u5BFC\u51FA\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u6216\u697C\u680B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5");let ce=X(N);Ce({error:!1,text:`\u5DF2\u751F\u6210 ${p}${li}\u8868\u683C\uFF0C\u5171 ${ce} \u6761\u8BB0\u5F55`})}catch(N){U.current&&It.current===A&&Ce({error:!0,text:`\u5BFC\u51FA\u5931\u8D25\uFF1A${ft(N)}`})}finally{q.current=!1,U.current&&O(!1)}}let gs=M?.month===a&&(M.status==="queued"||M.status==="running"),ys=M?.month===a?M.buildings.filter(A=>A.status==="error")||[]:[],dh=y?.lines.filter(A=>A.actualQuantity!==null&&A.actualQuantity!==A.inventory.quantity).length||0,fh=y?[y.createdAt,y.completedAt||"",...y.lines.map(A=>A.updatedAt)].sort().at(-1):null;return(0,T.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,T.jsx)(eS,{title:li,updatedAt:fh?new Date(fh).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"\u2014",actions:(0,T.jsxs)(Z,{"aria-label":"\u8FD4\u56DE\u706F\u5854\u5DE5\u4F5C\u53F0",variant:"outline",disabled:_t,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:e,children:[(0,T.jsx)(Hl,{className:"h-4 w-4"}),"\u8FD4\u56DE\u5DE5\u4F5C\u53F0"]})}),(0,T.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[c==="unverified-ledger"&&(0,T.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"\u5386\u53F2\u76D8\u70B9\u53EA\u8BFB\uFF0C\u5C1A\u672A\u6838\u9A8C\u63A5\u7BA1"}),(0,T.jsxs)(bp,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,T.jsxs)(kp,{className:"stocktake-command border-b border-blue-100",children:[(0,T.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"\u76D8\u70B9\u9875\u9762",children:["sample","review"].map(A=>(0,T.jsx)(Z,{variant:r===A?"secondary":"ghost","aria-current":r===A?"page":void 0,disabled:_t,onClick:()=>{A!==r&&(d(null),w("loading"),n(A))},children:A==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8"},A))}),(0,T.jsxs)("div",{className:"stocktake-title",children:[(0,T.jsxs)("div",{className:"stocktake-title-left",children:[(0,T.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,T.jsx)(ar,{className:"h-5 w-5 text-blue-600"}),li,"\u6E05\u5355"]}),y?.status==="completed"&&(0,T.jsx)(zr,{variant:"secondary",children:"\u5DF2\u5B8C\u6210"})]}),(0,T.jsxs)("div",{className:"stocktake-command-actions",children:[uh&&(0,T.jsxs)(Z,{variant:"outline",size:"sm",disabled:!ch||P||_t||C==="loading",onClick:()=>void t0(),title:"\u5BFC\u51FA\u5F53\u524D\u697C\u680B\u5168\u90E8\u5DF2\u4FDD\u5B58\u8BB0\u5F55\uFF0C\u4E0D\u53D7\u7B5B\u9009\u548C\u5206\u9875\u5F71\u54CD",children:[P?(0,T.jsx)(Xt,{className:"h-4 w-4 animate-spin"}):(0,T.jsx)(Gl,{className:"h-4 w-4"}),P?"\u5BFC\u51FA\u4E2D\u2026":`\u5BFC\u51FA${p}\u5168\u90E8\u8BB0\u5F55`]}),(0,T.jsx)(HL,{label:"\u76D8\u70B9\u6708\u4EFD",month:a,disabled:_t,onChange:A=>{o(A),tt(1),Y("all")}}),(0,T.jsxs)(Z,{variant:"outline",size:"sm",disabled:_t||C==="loading",onClick:()=>{oh(A=>A+1),Qr(!0)},"aria-label":"\u5237\u65B0\u76D8\u70B9\u72B6\u6001",children:[(0,T.jsx)(Ql,{className:"h-4 w-4"}),"\u5237\u65B0"]}),xo&&m&&(0,T.jsxs)(Z,{size:"sm",disabled:_t||gs||C==="loading",onClick:()=>void $L(),children:[(0,T.jsx)(Xl,{className:"h-4 w-4"}),ie==="submitting"?"\u63D0\u4EA4\u4E2D\u2026":gs?"\u751F\u6210\u4E2D":"\u751F\u6210\u672C\u6708\u6E05\u5355"]})]})]}),(0,T.jsx)("nav",{className:"stocktake-building-nav","aria-label":"\u76D8\u70B9\u697C\u680B",children:t.map(A=>{let N=ue.current.get(`${r}:${a}:${A}`),X=x?.month===a?x.buildings.find(qt=>qt.building===A):null,ce=r==="review"?X?.review:X,pe=N?.lines.length??ce?.total??0,yt=N?.lines.filter(qt=>qt.status==="confirmed").length??ce?.confirmed??0;return(0,T.jsxs)(Z,{disabled:_t,"aria-pressed":A===p,variant:"ghost",onClick:()=>{l(A),tt(1),Y("all")},children:[A,(0,T.jsx)("span",{children:ce?.status==="not_started"&&!N?"\u672A\u751F\u6210":`${yt}/${pe}`})]},A)})})]}),(ie==="submitting"||gs||ys.length>0||Rt||M?.month===a&&M.status==="success")&&(0,T.jsxs)("div",{className:`stocktake-generation ${ys.length||Rt?"stocktake-generation-error":""}`,role:ys.length||Rt?"alert":"status",children:[ie==="submitting"?(0,T.jsxs)(T.Fragment,{children:[(0,T.jsx)(Xt,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u63D0\u4EA4\u751F\u6210\u4EFB\u52A1\u2026"]}):Rt?(0,T.jsx)("span",{children:Rt}):gs?(0,T.jsxs)(T.Fragment,{children:[(0,T.jsx)(Xt,{className:`h-4 w-4 ${$?"":"animate-spin"}`}),(0,T.jsx)("span",{children:$?"\u540E\u53F0\u4ECD\u5728\u751F\u6210\uFF0C\u53EF\u79BB\u5F00\u9875\u9762":`\u6B63\u5728\u751F\u6210 \xB7 ${M?.buildings.filter(A=>A.status==="done").length||0}/${M?.buildings.length||0} \u680B`})]}):ys.length?(0,T.jsxs)("span",{children:[hh(ys),M?.retryAt?" \xB7 \u5C06\u81EA\u52A8\u91CD\u8BD5":""]}):(0,T.jsx)("span",{children:"\u672C\u6708\u6E05\u5355\u5DF2\u751F\u6210"}),$&&(0,T.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>void Qr(!0),children:"\u67E5\u770B\u8FDB\u5EA6"})]}),j&&(0,T.jsx)("div",{className:j.error?"stocktake-error":"stocktake-generation",role:j.error?"alert":"status",children:j.text}),S&&(0,T.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,T.jsx)("span",{children:S}),(0,T.jsx)(Z,{size:"sm",variant:"outline",disabled:_t,onClick:()=>void Qr(!0),children:"\u91CD\u65B0\u52A0\u8F7D"})]}),C==="loading"&&(0,T.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,T.jsx)(Xt,{className:"animate-spin"}),"\u52A0\u8F7D\u4E2D"]}),C!=="loading"&&!y&&C!=="error"&&(0,T.jsxs)("div",{className:"stocktake-empty",children:[(0,T.jsx)(ar,{className:"h-7 w-7 text-slate-300"}),(0,T.jsxs)("span",{children:[p," \xB7"," ",gs?"\u6E05\u5355\u751F\u6210\u4E2D":xo?"\u5C1A\u672A\u751F\u6210\u76D8\u70B9\u6E05\u5355":"\u672C\u6708\u6682\u65E0\u76D8\u70B9\u660E\u7EC6"]})]}),y&&y.scope===r&&y.month===a&&y.building===p&&(0,T.jsxs)("section",{"aria-busy":sh,className:"stocktake-list",children:[y.bulkTask&&(0,T.jsx)("div",{className:"stocktake-generation",role:y.bulkTask.status==="error"?"alert":"status",children:y.bulkTask.status==="error"?y.bulkTask.error:"\u6279\u91CF\u786E\u8BA4\u5904\u7406\u4E2D\uFF0C\u8349\u7A3F\u5DF2\u4FDD\u7559"}),(Ma||ri)&&(0,T.jsxs)("div",{className:"stocktake-generation",role:ri||Ma?.error?"alert":"status",children:[(0,T.jsx)("span",{children:ri||(Ma?.error?`\u98DE\u4E66\u540C\u6B65\u5931\u8D25 ${Ma.error} \u9879 \xB7 ${Ma.message}`:Ma&&Ma.pending+Ma.syncing>0?`\u98DE\u4E66\u540C\u6B65\u4E2D \xB7 \u5DF2\u540C\u6B65 ${Ma.success}/${y.lines.length}`:"\u98DE\u4E66\u5DF2\u540C\u6B65")}),g&&(ri||!!Ma?.error)&&(0,T.jsx)(Z,{size:"sm",variant:"outline",disabled:th||!g,onClick:()=>void WL(),children:th?"\u63D0\u4EA4\u4E2D\u2026":"\u91CD\u8BD5\u540C\u6B65"})]}),(0,T.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,T.jsxs)("div",{className:"stocktake-list-title",children:[p,li,"\u6E05\u5355",(0,T.jsxs)("span",{className:"stocktake-progress",children:["\u5DF2\u76D8 ",(0,T.jsx)("b",{children:ui})," / ",y.lines.length]}),(0,T.jsxs)("span",{className:"stocktake-progress",children:["\u5F85\u76D8 ",(0,T.jsx)("b",{children:y.lines.length-ui})]}),(0,T.jsxs)("span",{className:`stocktake-progress ${dh?"stocktake-difference":""}`,children:["\u5DEE\u5F02 ",(0,T.jsx)("b",{children:dh})]}),sh&&(0,T.jsx)(Xt,{"aria-label":"\u7B5B\u9009\u4E2D",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,T.jsxs)("div",{className:"stocktake-toolbar",children:[(0,T.jsx)("div",{className:"stocktake-filter","aria-label":"\u76D8\u70B9\u72B6\u6001",children:[["all","\u5168\u90E8"],["pending","\u5F85\u76D8"],["confirmed","\u5DF2\u76D8"],["difference","\u5DEE\u5F02"],["surplus","\u76D8\u76C8"],["shortage","\u76D8\u4E8F"],["matched","\u4E00\u81F4"]].map(([A,N])=>(0,T.jsx)(Z,{size:"sm",variant:Ct===A?"secondary":"ghost","aria-pressed":Ct===A,onClick:()=>{Y(A),tt(1)},children:N},A))}),r==="review"&&h&&xo&&y.status==="open"&&(0,T.jsx)(Z,{size:"sm",disabled:_t||ui===y.lines.length,onClick:()=>Xr(!0),children:y.bulkTask&&["queued","running"].includes(y.bulkTask.status)?"\u67E5\u770B\u5904\u7406\u7ED3\u679C":"\u4E00\u952E\u786E\u8BA4"}),r==="review"&&k&&xo&&y.latestBulk?.status==="confirmed"&&(0,T.jsx)(Z,{size:"sm",variant:"outline",disabled:_t,onClick:()=>Wa(!0),children:"\u4E00\u952E\u64A4\u9500"}),(0,T.jsxs)("div",{className:"stocktake-search",children:[(0,T.jsx)(Yl,{"aria-hidden":"true"}),(0,T.jsx)(Ta,{"aria-label":"\u67E5\u627E\u76D8\u70B9\u6761\u76EE",placeholder:"\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u5E93\u4F4D",value:ee,onChange:A=>{Et(A.target.value),tt(1)}})]})]})]}),y.shortfall>0&&(0,T.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["\u968F\u673A\u5019\u9009\u4E0D\u8DB3 ",y.shortfall," \u9879\uFF0C\u8FD1\u671F\u5DF2\u76D8\u6761\u76EE\u672A\u91CD\u590D\u62BD\u53D6\u3002"]}),r==="sample"&&xo&&y.status!=="completed"&&ja(f,"update")&&(0,T.jsx)("p",{className:"stocktake-photo-hint",children:"\u53EF\u5C06\u7167\u7247\u62D6\u5230\u5BF9\u5E94\u8BB0\u5F55\uFF0C\u6216\u9009\u4E2D\u8BB0\u5F55\u540E\u6309 Ctrl+V \u7C98\u8D34\u3002"}),(0,T.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,T.jsx)("span",{children:"\u7269\u54C1 / \u7C7B\u522B\u53F7"}),(0,T.jsx)("span",{className:"stocktake-location",children:"\u5E93\u4F4D"}),(0,T.jsx)("span",{children:"\u6765\u6E90"}),(0,T.jsx)("span",{className:"stocktake-number",children:"\u53F0\u8D26\u6570\u91CF"}),(0,T.jsx)("span",{children:"\u5B9E\u76D8\u6570\u91CF"}),(0,T.jsx)("span",{className:"stocktake-number",children:"\u5DEE\u5F02"}),(0,T.jsx)("span",{children:"\u786E\u8BA4\u4EBA"}),(0,T.jsx)("span",{className:"stocktake-action-head",children:"\u64CD\u4F5C"})]}),JL.map(A=>(0,T.jsxs)("section",{"aria-label":`${A.name}\u76D8\u70B9\u5206\u7EC4`,children:[(0,T.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,T.jsx)("span",{children:A.name}),(0,T.jsxs)("small",{children:["\u5DF2\u76D8 ",A.confirmed," / ",A.total]})]}),A.lines.map(N=>(0,T.jsx)(zL,{line:N,scope:r,month:a,readOnly:!xo||y.status==="completed"||!!(y.bulkTask&&["queued","running"].includes(y.bulkTask.status))||C==="submitting",searchPeople:rh,onSaved:YL,onPhotoSaved:KL,onBusy:ZL,drafts:u},`${r}:${y.month}:${y.building}:${N.inventory.recordId}:${N.inventory.unit}:${N.lastUndoneAt||""}`))]},A.name)),!hs.length&&(0,T.jsx)("div",{className:"stocktake-empty",children:y.lines.length?"\u6682\u65E0\u5339\u914D\u6761\u76EE":"\u672C\u697C\u672C\u6708\u65E0\u5F85\u76D8\u6761\u76EE"}),(0,T.jsxs)("div",{className:"stocktake-footer",children:[(0,T.jsxs)("span",{children:["\u7B2C ",ir," / ",qc," \u9875 \xB7 \u5171 ",hs.length," \u9879"]}),(0,T.jsxs)("div",{children:[(0,T.jsx)(Z,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0A\u4E00\u9875",disabled:ir<=1||_t,onClick:()=>tt(ir-1),children:(0,T.jsx)(Br,{})}),(0,T.jsx)(Z,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0B\u4E00\u9875",disabled:ir>=qc||_t,onClick:()=>tt(ir+1),children:(0,T.jsx)(_r,{})}),h&&(0,T.jsx)(Z,{disabled:!xo||_t||y.status==="completed",onClick:()=>void e0(),children:y.status==="completed"?"\u5DF2\u5B8C\u6210":C==="submitting"?"\u4FDD\u5B58\u4E2D\u2026":"\u5B8C\u6210\u672C\u697C\u76D8\u70B9"})]})]})]})]})]}),r==="review"&&y?.scope===r&&y.month===a&&y.building===p&&(0,T.jsx)(FL,{open:Qa,onOpenChange:Xr,sheet:y,drafts:u,searchPeople:rh,onSubmitting:A=>{It.current===me&&w(A?"submitting":"ready")},onAccepted:A=>{let N={...y,bulkTask:A};ue.current.set(me,N),It.current===me&&d(N)},onSaved:A=>{ue.current.set(me,A),It.current===me&&(d(A),L(""))}},me),r==="review"&&y?.scope===r&&y.month===a&&y.building===p&&(0,T.jsx)(GL,{open:Mc,onOpenChange:Wa,sheet:y,onSubmitting:A=>{It.current===me&&w(A?"submitting":"ready")},onSaved:A=>{let N=new Set(y.lines.filter(X=>X.status==="confirmed").map(X=>X.inventory.recordId));A.lines.filter(X=>X.status==="draft"&&N.has(X.inventory.recordId)).forEach(X=>u.delete(`review:${a}:${p}:${X.inventory.recordId}`)),ue.current.set(me,A),It.current===me&&(d(A),L(""))}},`undo:${me}`)]})}var jL=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`;var Le=R(te(),1);function H1(e){let t=e?.principal;if(!t?.accountId||!t.role||!t.effectiveAuthorization||!Array.isArray(e.allowedBuildings)||e.allowedBuildings.some(s=>!Vu.includes(s)))throw new Error("\u706F\u5854\u672A\u8FD4\u56DE\u6709\u6548\u7684\u76D8\u70B9\u8D26\u53F7\u6216\u697C\u680B\u8303\u56F4");let a=[...new Set(e.allowedBuildings)];if(!ja(t,"read"))throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u67E5\u770B\u6743\u9650");if(!a.length)throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u53EF\u76D8\u70B9\u7684\u697C\u680B");let{mode:o,readOnlyReason:r}=e;return{principal:{...t,stocktakeReadOnly:o!=="active"&&o!=="fixture"||r==="unverified-ledger"},allowedBuildings:a,mode:o,readOnlyReason:r,historyMissing:e.historyMissing===!0,historyRestoring:e.historyRestoring===!0,canImportHistory:o==="readonly"&&e.canImportHistory===!0}}function F1({canImport:e,reload:t}){let[a,o]=(0,Qe.useState)(null),[r,n]=(0,Qe.useState)(""),[s,l]=(0,Qe.useState)(!1),i=(0,Qe.useRef)(null);(0,Qe.useEffect)(()=>()=>i.current?.abort(),[]);async function u(){if(!e||!a||i.current)return;let c=new AbortController;i.current=c,l(!0),n("");try{await Va.post("/api/inventory-management/stocktake/history-snapshot",a,{headers:{"Content-Type":"application/octet-stream"},signal:c.signal,timeout:9e4}),c.signal.aborted||await t(!0)}catch(f){if(c.signal.aborted)return;let m=f?.response,p=m?.data?.message;n(typeof p=="string"&&p?p:"\u672A\u80FD\u786E\u8BA4\u4E0A\u4F20\u7ED3\u679C\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u540E\u91CD\u8BD5"),m?.status===403&&await t()}finally{i.current=null,c.signal.aborted||l(!1)}}return(0,Le.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,Le.jsx)("h2",{className:"font-semibold",children:"\u76D8\u70B9\u5386\u53F2\u5FEB\u7167\u5C1A\u672A\u5B89\u88C5"}),e?(0,Le.jsxs)(Le.Fragment,{children:[(0,Le.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,Le.jsx)("span",{children:"\u9009\u62E9\u672A\u7ECF\u538B\u7F29\u7684\u539F\u59CB JSON \u5FEB\u7167\uFF08\u539F\u540D inventory-stocktake-ledger.json\uFF09"}),(0,Le.jsx)(Ta,{type:"file",accept:".json,application/json",disabled:s,onChange:c=>{o(c.currentTarget.files?.[0]??null),n("")}})]}),(0,Le.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u4EC5\u63A5\u53D7\u4E0E\u5168\u666F\u505C\u5199\u65F6\u6838\u9A8C\u7ED3\u679C\u4E00\u81F4\u7684\u5FEB\u7167\u3002"})]}):(0,Le.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u7BA1\u7406\u5458\u5B89\u88C5\u540E\uFF0C\u8BF7\u5237\u65B0\u67E5\u770B\u76D8\u70B9\u8BB0\u5F55\u3002"}),r&&(0,Le.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:r}),(0,Le.jsxs)("div",{className:"flex flex-wrap gap-2",children:[e&&(0,Le.jsx)(Z,{type:"button",size:"sm",disabled:!a||s,onClick:u,children:s?"\u6B63\u5728\u4E0A\u4F20\u2026":"\u4E0A\u4F20\u5386\u53F2\u5FEB\u7167"}),(0,Le.jsx)(Z,{type:"button",size:"sm",variant:"outline",disabled:s,onClick:()=>void t(),children:"\u5237\u65B0\u72B6\u6001"})]})]})}function G1({options:e,session:t}){let[a,o]=(0,Qe.useState)(e.readUrl);(0,Qe.useEffect)(()=>{let v=()=>o(e.readUrl());return window.addEventListener("popstate",v),()=>window.removeEventListener("popstate",v)},[e]);let r=(0,Qe.useMemo)(()=>new URL(a,window.location.origin),[a]),n=r.searchParams.get("scope"),s=n==="review"?"review":"sample",l=r.searchParams.get("month"),i=fi(l),u=r.searchParams.get("building"),c=u&&t.allowedBuildings.includes(u)?u:t.allowedBuildings[0],f=r.searchParams.get("filter"),[m]=(0,Qe.useState)(()=>new st(t.principal,t.principal.stocktakeReadOnly?null:void 0));(0,Qe.useEffect)(()=>{function v(y){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...m.values()].some(d=>d.dirty)&&(y.preventDefault(),y.returnValue="")}return window.addEventListener("beforeunload",v),()=>window.removeEventListener("beforeunload",v)},[m]);function p(v,y=!1){let d=new URL(e.readUrl(),window.location.origin);d.searchParams.set("scope",s==="sample"?"focus":"review"),d.searchParams.set("month",i),d.searchParams.set("building",c),d.searchParams.delete("filter");for(let[h,g]of Object.entries(v))d.searchParams.set(h,g);e.navigate("/stocktake?"+d.searchParams.toString(),y),o(e.readUrl())}let x=u!==null&&!t.allowedBuildings.includes(u)?"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u67E5\u770B\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u697C\u680B":l!==null&&l!==i?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u6708\u4EFD\u65E0\u6548":n!==null&&!["sample","focus","review"].includes(n)?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u7C7B\u578B\u65E0\u6548":"";return x?(0,Le.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,Le.jsx)("p",{role:"alert",children:x}),(0,Le.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>p({},!0),children:["\u6253\u5F00",i," \xB7 ",c,s==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8"]})]}):(0,Le.jsx)(Am.Provider,{value:t.principal,children:(0,Le.jsx)(eh,{month:i,scope:s,initialBuilding:c,initialFilter:f,allowedBuildings:t.allowedBuildings,drafts:m,onBack:e.onBack,readOnlyReason:t.readOnlyReason,onBuildingChange:v=>p({building:v}),onMonthChange:v=>p({month:v}),onScopeChange:v=>p({scope:v==="sample"?"focus":"review"})})})}function V1({options:e}){let[t,a]=(0,Qe.useState)(null),[o,r]=(0,Qe.useState)(""),n=(0,Qe.useRef)(null),s=(0,Qe.useCallback)(async(i=!1)=>{n.current?.abort();let u=new AbortController;n.current=u,i&&a(null);try{let{data:c}=await Va.get("/api/inventory-management/stocktake/session",{signal:u.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(u.signal.aborted)return;let f=H1(c);a(f),r("")}catch(c){if(u.signal.aborted)return;a(null);let f=c?.response?.status;r(f===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":f===403?"\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u6743\u9650":c instanceof Error&&!f&&!("isAxiosError"in c)?c.message:"\u76D8\u70B9\u8EAB\u4EFD\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5")}},[]);if((0,Qe.useEffect)(()=>{s(!0);let i=()=>{document.visibilityState!=="hidden"&&s()},u=c=>{n.current?.abort(),a(null),r(c.detail===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u8BFB\u53D6\u8BE5\u76D8\u70B9\u8303\u56F4")};return window.addEventListener("focus",i),window.addEventListener("pageshow",i),document.addEventListener("visibilitychange",i),window.addEventListener("lighthouse-stocktake-access",u),()=>{n.current?.abort(),window.removeEventListener("focus",i),window.removeEventListener("pageshow",i),document.removeEventListener("visibilitychange",i),window.removeEventListener("lighthouse-stocktake-access",u)}},[s]),(0,Qe.useEffect)(()=>{if(!t?.historyRestoring)return;let i=window.setTimeout(()=>void s(),1200);return()=>window.clearTimeout(i)},[t,s]),!t)return(0,Le.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:o?"alert":"status",children:[o||"\u6B63\u5728\u6838\u5BF9\u76D8\u70B9\u6743\u9650\u2026"," ",o&&(0,Le.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void s(!0),children:"\u91CD\u65B0\u8BFB\u53D6"})]});let l=pS(t.principal)+JSON.stringify([t.allowedBuildings,t.principal.stocktakeReadOnly]);return t.historyRestoring?(0,Le.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"\u6B63\u5728\u63A5\u5165\u5168\u666F\u76D8\u70B9\u5386\u53F2\u2026"}):t.historyMissing?(0,Le.jsx)(F1,{canImport:t.canImportHistory===!0,reload:s},l+t.canImportHistory):(0,Le.jsx)(G1,{options:e,session:t},l)}function fN(e,t){let a=document.createElement("style");a.textContent=jL;let o=document.createElement("div");o.className="lh-stocktake";let r=document.createElement("div");r.className="lh-stocktake",e.append(a,o),document.body.append(r);let n=(0,XL.createRoot)(o);return n.render((0,Le.jsx)(xl.Provider,{value:r,children:(0,Le.jsx)(V1,{options:t})})),()=>{n.unmount(),r.remove(),a.remove(),o.remove()}}export{fN as mountStocktake};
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
