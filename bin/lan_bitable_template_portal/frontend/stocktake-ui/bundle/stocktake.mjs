import{b as Ha,c as j0,d as T,e as Ja,f as ih,g as ch,h as dh,i as fh,j as iu,k as Hc,l as Fc,m as mh,n as cu,o as ph,p as Gc,q as du,r as hh,s as gh,t as fu,u as yh,v as vh,w as kh,x as bh,y as pt}from"./chunks/chunk-HUE3APU3.mjs";var Dh=Ha(K=>{"use strict";var Xc=Symbol.for("react.transitional.element"),X0=Symbol.for("react.portal"),Q0=Symbol.for("react.fragment"),W0=Symbol.for("react.strict_mode"),Y0=Symbol.for("react.profiler"),K0=Symbol.for("react.consumer"),Z0=Symbol.for("react.context"),J0=Symbol.for("react.forward_ref"),$0=Symbol.for("react.suspense"),eL=Symbol.for("react.memo"),Ih=Symbol.for("react.lazy"),tL=Symbol.for("react.activity"),xh=Symbol.iterator;function aL(e){return e===null||typeof e!="object"?null:(e=xh&&e[xh]||e["@@iterator"],typeof e=="function"?e:null)}var wh={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},Rh=Object.assign,Ah={};function Jr(e,t,a){this.props=e,this.context=t,this.refs=Ah,this.updater=a||wh}Jr.prototype.isReactComponent={};Jr.prototype.setState=function(e,t){if(typeof e!="object"&&typeof e!="function"&&e!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,e,t,"setState")};Jr.prototype.forceUpdate=function(e){this.updater.enqueueForceUpdate(this,e,"forceUpdate")};function Th(){}Th.prototype=Jr.prototype;function Qc(e,t,a){this.props=e,this.context=t,this.refs=Ah,this.updater=a||wh}var Wc=Qc.prototype=new Th;Wc.constructor=Qc;Rh(Wc,Jr.prototype);Wc.isPureReactComponent=!0;var Sh=Array.isArray;function jc(){}var Pe={H:null,A:null,T:null,S:null},Eh=Object.prototype.hasOwnProperty;function Yc(e,t,a){var o=a.ref;return{$$typeof:Xc,type:e,key:t,ref:o!==void 0?o:null,props:a}}function oL(e,t){return Yc(e.type,t,e.props)}function Kc(e){return typeof e=="object"&&e!==null&&e.$$typeof===Xc}function rL(e){var t={"=":"=0",":":"=2"};return"$"+e.replace(/[=:]/g,function(a){return t[a]})}var Lh=/\/+/g;function Vc(e,t){return typeof e=="object"&&e!==null&&e.key!=null?rL(""+e.key):t.toString(36)}function lL(e){switch(e.status){case"fulfilled":return e.value;case"rejected":throw e.reason;default:switch(typeof e.status=="string"?e.then(jc,jc):(e.status="pending",e.then(function(t){e.status==="pending"&&(e.status="fulfilled",e.value=t)},function(t){e.status==="pending"&&(e.status="rejected",e.reason=t)})),e.status){case"fulfilled":return e.value;case"rejected":throw e.reason}}throw e}function Zr(e,t,a,o,r){var l=typeof e;(l==="undefined"||l==="boolean")&&(e=null);var n=!1;if(e===null)n=!0;else switch(l){case"bigint":case"string":case"number":n=!0;break;case"object":switch(e.$$typeof){case Xc:case X0:n=!0;break;case Ih:return n=e._init,Zr(n(e._payload),t,a,o,r)}}if(n)return r=r(e),n=o===""?"."+Vc(e,0):o,Sh(r)?(a="",n!=null&&(a=n.replace(Lh,"$&/")+"/"),Zr(r,t,a,"",function(i){return i})):r!=null&&(Kc(r)&&(r=oL(r,a+(r.key==null||e&&e.key===r.key?"":(""+r.key).replace(Lh,"$&/")+"/")+n)),t.push(r)),1;n=0;var s=o===""?".":o+":";if(Sh(e))for(var u=0;u<e.length;u++)o=e[u],l=s+Vc(o,u),n+=Zr(o,t,a,l,r);else if(u=aL(e),typeof u=="function")for(e=u.call(e),u=0;!(o=e.next()).done;)o=o.value,l=s+Vc(o,u++),n+=Zr(o,t,a,l,r);else if(l==="object"){if(typeof e.then=="function")return Zr(lL(e),t,a,o,r);throw t=String(e),Error("Objects are not valid as a React child (found: "+(t==="[object Object]"?"object with keys {"+Object.keys(e).join(", ")+"}":t)+"). If you meant to render a collection of children, use an array instead.")}return n}function mu(e,t,a){if(e==null)return e;var o=[],r=0;return Zr(e,o,"","",function(l){return t.call(a,l,r++)}),o}function nL(e){if(e._status===-1){var t=e._result;t=t(),t.then(function(a){(e._status===0||e._status===-1)&&(e._status=1,e._result=a)},function(a){(e._status===0||e._status===-1)&&(e._status=2,e._result=a)}),e._status===-1&&(e._status=0,e._result=t)}if(e._status===1)return e._result.default;throw e._result}var Ch=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},sL={map:mu,forEach:function(e,t,a){mu(e,function(){t.apply(this,arguments)},a)},count:function(e){var t=0;return mu(e,function(){t++}),t},toArray:function(e){return mu(e,function(t){return t})||[]},only:function(e){if(!Kc(e))throw Error("React.Children.only expected to receive a single React element child.");return e}};K.Activity=tL;K.Children=sL;K.Component=Jr;K.Fragment=Q0;K.Profiler=Y0;K.PureComponent=Qc;K.StrictMode=W0;K.Suspense=$0;K.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Pe;K.__COMPILER_RUNTIME={__proto__:null,c:function(e){return Pe.H.useMemoCache(e)}};K.cache=function(e){return function(){return e.apply(null,arguments)}};K.cacheSignal=function(){return null};K.cloneElement=function(e,t,a){if(e==null)throw Error("The argument must be a React element, but you passed "+e+".");var o=Rh({},e.props),r=e.key;if(t!=null)for(l in t.key!==void 0&&(r=""+t.key),t)!Eh.call(t,l)||l==="key"||l==="__self"||l==="__source"||l==="ref"&&t.ref===void 0||(o[l]=t[l]);var l=arguments.length-2;if(l===1)o.children=a;else if(1<l){for(var n=Array(l),s=0;s<l;s++)n[s]=arguments[s+2];o.children=n}return Yc(e.type,r,o)};K.createContext=function(e){return e={$$typeof:Z0,_currentValue:e,_currentValue2:e,_threadCount:0,Provider:null,Consumer:null},e.Provider=e,e.Consumer={$$typeof:K0,_context:e},e};K.createElement=function(e,t,a){var o,r={},l=null;if(t!=null)for(o in t.key!==void 0&&(l=""+t.key),t)Eh.call(t,o)&&o!=="key"&&o!=="__self"&&o!=="__source"&&(r[o]=t[o]);var n=arguments.length-2;if(n===1)r.children=a;else if(1<n){for(var s=Array(n),u=0;u<n;u++)s[u]=arguments[u+2];r.children=s}if(e&&e.defaultProps)for(o in n=e.defaultProps,n)r[o]===void 0&&(r[o]=n[o]);return Yc(e,l,r)};K.createRef=function(){return{current:null}};K.forwardRef=function(e){return{$$typeof:J0,render:e}};K.isValidElement=Kc;K.lazy=function(e){return{$$typeof:Ih,_payload:{_status:-1,_result:e},_init:nL}};K.memo=function(e,t){return{$$typeof:eL,type:e,compare:t===void 0?null:t}};K.startTransition=function(e){var t=Pe.T,a={};Pe.T=a;try{var o=e(),r=Pe.S;r!==null&&r(a,o),typeof o=="object"&&o!==null&&typeof o.then=="function"&&o.then(jc,Ch)}catch(l){Ch(l)}finally{t!==null&&a.types!==null&&(t.types=a.types),Pe.T=t}};K.unstable_useCacheRefresh=function(){return Pe.H.useCacheRefresh()};K.use=function(e){return Pe.H.use(e)};K.useActionState=function(e,t,a){return Pe.H.useActionState(e,t,a)};K.useCallback=function(e,t){return Pe.H.useCallback(e,t)};K.useContext=function(e){return Pe.H.useContext(e)};K.useDebugValue=function(){};K.useDeferredValue=function(e,t){return Pe.H.useDeferredValue(e,t)};K.useEffect=function(e,t){return Pe.H.useEffect(e,t)};K.useEffectEvent=function(e){return Pe.H.useEffectEvent(e)};K.useId=function(){return Pe.H.useId()};K.useImperativeHandle=function(e,t,a){return Pe.H.useImperativeHandle(e,t,a)};K.useInsertionEffect=function(e,t){return Pe.H.useInsertionEffect(e,t)};K.useLayoutEffect=function(e,t){return Pe.H.useLayoutEffect(e,t)};K.useMemo=function(e,t){return Pe.H.useMemo(e,t)};K.useOptimistic=function(e,t){return Pe.H.useOptimistic(e,t)};K.useReducer=function(e,t,a){return Pe.H.useReducer(e,t,a)};K.useRef=function(e){return Pe.H.useRef(e)};K.useState=function(e){return Pe.H.useState(e)};K.useSyncExternalStore=function(e,t,a){return Pe.H.useSyncExternalStore(e,t,a)};K.useTransition=function(){return Pe.H.useTransition()};K.version="19.2.4"});var Z=Ha((I2,Mh)=>{"use strict";Mh.exports=Dh()});var Fh=Ha(ze=>{"use strict";function ed(e,t){var a=e.length;e.push(t);e:for(;0<a;){var o=a-1>>>1,r=e[o];if(0<pu(r,t))e[o]=t,e[a]=r,a=o;else break e}}function Fa(e){return e.length===0?null:e[0]}function gu(e){if(e.length===0)return null;var t=e[0],a=e.pop();if(a!==t){e[0]=a;e:for(var o=0,r=e.length,l=r>>>1;o<l;){var n=2*(o+1)-1,s=e[n],u=n+1,i=e[u];if(0>pu(s,a))u<r&&0>pu(i,s)?(e[o]=i,e[u]=a,o=u):(e[o]=s,e[n]=a,o=n);else if(u<r&&0>pu(i,a))e[o]=i,e[u]=a,o=u;else break e}}return t}function pu(e,t){var a=e.sortIndex-t.sortIndex;return a!==0?a:e.id-t.id}ze.unstable_now=void 0;typeof performance=="object"&&typeof performance.now=="function"?(Oh=performance,ze.unstable_now=function(){return Oh.now()}):(Zc=Date,Bh=Zc.now(),ze.unstable_now=function(){return Zc.now()-Bh});var Oh,Zc,Bh,$a=[],wo=[],uL=1,ma=null,Dt=3,td=!1,kn=!1,bn=!1,ad=!1,Nh=typeof setTimeout=="function"?setTimeout:null,qh=typeof clearTimeout=="function"?clearTimeout:null,Ph=typeof setImmediate<"u"?setImmediate:null;function hu(e){for(var t=Fa(wo);t!==null;){if(t.callback===null)gu(wo);else if(t.startTime<=e)gu(wo),t.sortIndex=t.expirationTime,ed($a,t);else break;t=Fa(wo)}}function od(e){if(bn=!1,hu(e),!kn)if(Fa($a)!==null)kn=!0,el||(el=!0,$r());else{var t=Fa(wo);t!==null&&rd(od,t.startTime-e)}}var el=!1,xn=-1,_h=5,zh=-1;function Hh(){return ad?!0:!(ze.unstable_now()-zh<_h)}function Jc(){if(ad=!1,el){var e=ze.unstable_now();zh=e;var t=!0;try{e:{kn=!1,bn&&(bn=!1,qh(xn),xn=-1),td=!0;var a=Dt;try{t:{for(hu(e),ma=Fa($a);ma!==null&&!(ma.expirationTime>e&&Hh());){var o=ma.callback;if(typeof o=="function"){ma.callback=null,Dt=ma.priorityLevel;var r=o(ma.expirationTime<=e);if(e=ze.unstable_now(),typeof r=="function"){ma.callback=r,hu(e),t=!0;break t}ma===Fa($a)&&gu($a),hu(e)}else gu($a);ma=Fa($a)}if(ma!==null)t=!0;else{var l=Fa(wo);l!==null&&rd(od,l.startTime-e),t=!1}}break e}finally{ma=null,Dt=a,td=!1}t=void 0}}finally{t?$r():el=!1}}}var $r;typeof Ph=="function"?$r=function(){Ph(Jc)}:typeof MessageChannel<"u"?($c=new MessageChannel,Uh=$c.port2,$c.port1.onmessage=Jc,$r=function(){Uh.postMessage(null)}):$r=function(){Nh(Jc,0)};var $c,Uh;function rd(e,t){xn=Nh(function(){e(ze.unstable_now())},t)}ze.unstable_IdlePriority=5;ze.unstable_ImmediatePriority=1;ze.unstable_LowPriority=4;ze.unstable_NormalPriority=3;ze.unstable_Profiling=null;ze.unstable_UserBlockingPriority=2;ze.unstable_cancelCallback=function(e){e.callback=null};ze.unstable_forceFrameRate=function(e){0>e||125<e?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):_h=0<e?Math.floor(1e3/e):5};ze.unstable_getCurrentPriorityLevel=function(){return Dt};ze.unstable_next=function(e){switch(Dt){case 1:case 2:case 3:var t=3;break;default:t=Dt}var a=Dt;Dt=t;try{return e()}finally{Dt=a}};ze.unstable_requestPaint=function(){ad=!0};ze.unstable_runWithPriority=function(e,t){switch(e){case 1:case 2:case 3:case 4:case 5:break;default:e=3}var a=Dt;Dt=e;try{return t()}finally{Dt=a}};ze.unstable_scheduleCallback=function(e,t,a){var o=ze.unstable_now();switch(typeof a=="object"&&a!==null?(a=a.delay,a=typeof a=="number"&&0<a?o+a:o):a=o,e){case 1:var r=-1;break;case 2:r=250;break;case 5:r=1073741823;break;case 4:r=1e4;break;default:r=5e3}return r=a+r,e={id:uL++,callback:t,priorityLevel:e,startTime:a,expirationTime:r,sortIndex:-1},a>o?(e.sortIndex=a,ed(wo,e),Fa($a)===null&&e===Fa(wo)&&(bn?(qh(xn),xn=-1):bn=!0,rd(od,a-o))):(e.sortIndex=r,ed($a,e),kn||td||(kn=!0,el||(el=!0,$r()))),e};ze.unstable_shouldYield=Hh;ze.unstable_wrapCallback=function(e){var t=Dt;return function(){var a=Dt;Dt=t;try{return e.apply(this,arguments)}finally{Dt=a}}}});var Vh=Ha((R2,Gh)=>{"use strict";Gh.exports=Fh()});var Xh=Ha(Nt=>{"use strict";var iL=Z();function jh(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Ro(){}var Ut={d:{f:Ro,r:function(){throw Error(jh(522))},D:Ro,C:Ro,L:Ro,m:Ro,X:Ro,S:Ro,M:Ro},p:0,findDOMNode:null},cL=Symbol.for("react.portal");function dL(e,t,a){var o=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:cL,key:o==null?null:""+o,children:e,containerInfo:t,implementation:a}}var Sn=iL.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function yu(e,t){if(e==="font")return"";if(typeof t=="string")return t==="use-credentials"?t:""}Nt.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Ut;Nt.createPortal=function(e,t){var a=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!t||t.nodeType!==1&&t.nodeType!==9&&t.nodeType!==11)throw Error(jh(299));return dL(e,t,null,a)};Nt.flushSync=function(e){var t=Sn.T,a=Ut.p;try{if(Sn.T=null,Ut.p=2,e)return e()}finally{Sn.T=t,Ut.p=a,Ut.d.f()}};Nt.preconnect=function(e,t){typeof e=="string"&&(t?(t=t.crossOrigin,t=typeof t=="string"?t==="use-credentials"?t:"":void 0):t=null,Ut.d.C(e,t))};Nt.prefetchDNS=function(e){typeof e=="string"&&Ut.d.D(e)};Nt.preinit=function(e,t){if(typeof e=="string"&&t&&typeof t.as=="string"){var a=t.as,o=yu(a,t.crossOrigin),r=typeof t.integrity=="string"?t.integrity:void 0,l=typeof t.fetchPriority=="string"?t.fetchPriority:void 0;a==="style"?Ut.d.S(e,typeof t.precedence=="string"?t.precedence:void 0,{crossOrigin:o,integrity:r,fetchPriority:l}):a==="script"&&Ut.d.X(e,{crossOrigin:o,integrity:r,fetchPriority:l,nonce:typeof t.nonce=="string"?t.nonce:void 0})}};Nt.preinitModule=function(e,t){if(typeof e=="string")if(typeof t=="object"&&t!==null){if(t.as==null||t.as==="script"){var a=yu(t.as,t.crossOrigin);Ut.d.M(e,{crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0})}}else t==null&&Ut.d.M(e)};Nt.preload=function(e,t){if(typeof e=="string"&&typeof t=="object"&&t!==null&&typeof t.as=="string"){var a=t.as,o=yu(a,t.crossOrigin);Ut.d.L(e,a,{crossOrigin:o,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0,type:typeof t.type=="string"?t.type:void 0,fetchPriority:typeof t.fetchPriority=="string"?t.fetchPriority:void 0,referrerPolicy:typeof t.referrerPolicy=="string"?t.referrerPolicy:void 0,imageSrcSet:typeof t.imageSrcSet=="string"?t.imageSrcSet:void 0,imageSizes:typeof t.imageSizes=="string"?t.imageSizes:void 0,media:typeof t.media=="string"?t.media:void 0})}};Nt.preloadModule=function(e,t){if(typeof e=="string")if(t){var a=yu(t.as,t.crossOrigin);Ut.d.m(e,{as:typeof t.as=="string"&&t.as!=="script"?t.as:void 0,crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0})}else Ut.d.m(e)};Nt.requestFormReset=function(e){Ut.d.r(e)};Nt.unstable_batchedUpdates=function(e,t){return e(t)};Nt.useFormState=function(e,t,a){return Sn.H.useFormState(e,t,a)};Nt.useFormStatus=function(){return Sn.H.useHostTransitionStatus()};Nt.version="19.2.4"});var Ln=Ha((T2,Wh)=>{"use strict";function Qh(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(Qh)}catch(e){console.error(e)}}Qh(),Wh.exports=Xh()});var nb=Ha(Fi=>{"use strict";var ut=Vh(),by=Z(),fL=Ln();function R(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function xy(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function is(e){var t=e,a=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(a=t.return),e=t.return;while(e)}return t.tag===3?a:null}function Sy(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Ly(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Yh(e){if(is(e)!==e)throw Error(R(188))}function mL(e){var t=e.alternate;if(!t){if(t=is(e),t===null)throw Error(R(188));return t!==e?null:e}for(var a=e,o=t;;){var r=a.return;if(r===null)break;var l=r.alternate;if(l===null){if(o=r.return,o!==null){a=o;continue}break}if(r.child===l.child){for(l=r.child;l;){if(l===a)return Yh(r),e;if(l===o)return Yh(r),t;l=l.sibling}throw Error(R(188))}if(a.return!==o.return)a=r,o=l;else{for(var n=!1,s=r.child;s;){if(s===a){n=!0,a=r,o=l;break}if(s===o){n=!0,o=r,a=l;break}s=s.sibling}if(!n){for(s=l.child;s;){if(s===a){n=!0,a=l,o=r;break}if(s===o){n=!0,o=l,a=r;break}s=s.sibling}if(!n)throw Error(R(189))}}if(a.alternate!==o)throw Error(R(190))}if(a.tag!==3)throw Error(R(188));return a.stateNode.current===a?e:t}function Cy(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=Cy(e),t!==null)return t;e=e.sibling}return null}var qe=Object.assign,pL=Symbol.for("react.element"),vu=Symbol.for("react.transitional.element"),Dn=Symbol.for("react.portal"),nl=Symbol.for("react.fragment"),Iy=Symbol.for("react.strict_mode"),qd=Symbol.for("react.profiler"),wy=Symbol.for("react.consumer"),so=Symbol.for("react.context"),Bf=Symbol.for("react.forward_ref"),_d=Symbol.for("react.suspense"),zd=Symbol.for("react.suspense_list"),Pf=Symbol.for("react.memo"),Ao=Symbol.for("react.lazy");Symbol.for("react.scope");var Hd=Symbol.for("react.activity");Symbol.for("react.legacy_hidden");Symbol.for("react.tracing_marker");var hL=Symbol.for("react.memo_cache_sentinel");Symbol.for("react.view_transition");var Kh=Symbol.iterator;function Cn(e){return e===null||typeof e!="object"?null:(e=Kh&&e[Kh]||e["@@iterator"],typeof e=="function"?e:null)}var gL=Symbol.for("react.client.reference");function Fd(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===gL?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case nl:return"Fragment";case qd:return"Profiler";case Iy:return"StrictMode";case _d:return"Suspense";case zd:return"SuspenseList";case Hd:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case Dn:return"Portal";case so:return e.displayName||"Context";case wy:return(e._context.displayName||"Context")+".Consumer";case Bf:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case Pf:return t=e.displayName||null,t!==null?t:Fd(e.type)||"Memo";case Ao:t=e._payload,e=e._init;try{return Fd(e(t))}catch{}}return null}var Mn=Array.isArray,X=by.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,ve=fL.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,kr={pending:!1,data:null,method:null,action:null},Gd=[],sl=-1;function Qa(e){return{current:e}}function yt(e){0>sl||(e.current=Gd[sl],Gd[sl]=null,sl--)}function Ee(e,t){sl++,Gd[sl]=e.current,e.current=t}var Xa=Qa(null),Yn=Qa(null),_o=Qa(null),Zu=Qa(null);function Ju(e,t){switch(Ee(_o,t),Ee(Yn,e),Ee(Xa,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?oy(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=oy(t),e=Xk(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}yt(Xa),Ee(Xa,e)}function Il(){yt(Xa),yt(Yn),yt(_o)}function Vd(e){e.memoizedState!==null&&Ee(Zu,e);var t=Xa.current,a=Xk(t,e.type);t!==a&&(Ee(Yn,e),Ee(Xa,a))}function $u(e){Yn.current===e&&(yt(Xa),yt(Yn)),Zu.current===e&&(yt(Zu),ns._currentValue=kr)}var ld,Zh;function hr(e){if(ld===void 0)try{throw Error()}catch(a){var t=a.stack.trim().match(/\n( *(at )?)/);ld=t&&t[1]||"",Zh=-1<a.stack.indexOf(`
    at`)?" (<anonymous>)":-1<a.stack.indexOf("@")?"@unknown:0:0":""}return`
`+ld+e+Zh}var nd=!1;function sd(e,t){if(!e||nd)return"";nd=!0;var a=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var o={DetermineComponentFrameRoot:function(){try{if(t){var d=function(){throw Error()};if(Object.defineProperty(d.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(d,[])}catch(g){var p=g}Reflect.construct(e,[],d)}else{try{d.call()}catch(g){p=g}e.call(d.prototype)}}else{try{throw Error()}catch(g){p=g}(d=e())&&typeof d.catch=="function"&&d.catch(function(){})}}catch(g){if(g&&p&&typeof g.stack=="string")return[g.stack,p.stack]}return[null,null]}};o.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var r=Object.getOwnPropertyDescriptor(o.DetermineComponentFrameRoot,"name");r&&r.configurable&&Object.defineProperty(o.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var l=o.DetermineComponentFrameRoot(),n=l[0],s=l[1];if(n&&s){var u=n.split(`
`),i=s.split(`
`);for(r=o=0;o<u.length&&!u[o].includes("DetermineComponentFrameRoot");)o++;for(;r<i.length&&!i[r].includes("DetermineComponentFrameRoot");)r++;if(o===u.length||r===i.length)for(o=u.length-1,r=i.length-1;1<=o&&0<=r&&u[o]!==i[r];)r--;for(;1<=o&&0<=r;o--,r--)if(u[o]!==i[r]){if(o!==1||r!==1)do if(o--,r--,0>r||u[o]!==i[r]){var c=`
`+u[o].replace(" at new "," at ");return e.displayName&&c.includes("<anonymous>")&&(c=c.replace("<anonymous>",e.displayName)),c}while(1<=o&&0<=r);break}}}finally{nd=!1,Error.prepareStackTrace=a}return(a=e?e.displayName||e.name:"")?hr(a):""}function yL(e,t){switch(e.tag){case 26:case 27:case 5:return hr(e.type);case 16:return hr("Lazy");case 13:return e.child!==t&&t!==null?hr("Suspense Fallback"):hr("Suspense");case 19:return hr("SuspenseList");case 0:case 15:return sd(e.type,!1);case 11:return sd(e.type.render,!1);case 1:return sd(e.type,!0);case 31:return hr("Activity");default:return""}}function Jh(e){try{var t="",a=null;do t+=yL(e,a),a=e,e=e.return;while(e);return t}catch(o){return`
Error generating stack: `+o.message+`
`+o.stack}}var jd=Object.prototype.hasOwnProperty,Uf=ut.unstable_scheduleCallback,ud=ut.unstable_cancelCallback,vL=ut.unstable_shouldYield,kL=ut.unstable_requestPaint,la=ut.unstable_now,bL=ut.unstable_getCurrentPriorityLevel,Ry=ut.unstable_ImmediatePriority,Ay=ut.unstable_UserBlockingPriority,ei=ut.unstable_NormalPriority,xL=ut.unstable_LowPriority,Ty=ut.unstable_IdlePriority,SL=ut.log,LL=ut.unstable_setDisableYieldValue,cs=null,na=null;function Bo(e){if(typeof SL=="function"&&LL(e),na&&typeof na.setStrictMode=="function")try{na.setStrictMode(cs,e)}catch{}}var sa=Math.clz32?Math.clz32:wL,CL=Math.log,IL=Math.LN2;function wL(e){return e>>>=0,e===0?32:31-(CL(e)/IL|0)|0}var ku=256,bu=262144,xu=4194304;function gr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function wi(e,t,a){var o=e.pendingLanes;if(o===0)return 0;var r=0,l=e.suspendedLanes,n=e.pingedLanes;e=e.warmLanes;var s=o&134217727;return s!==0?(o=s&~l,o!==0?r=gr(o):(n&=s,n!==0?r=gr(n):a||(a=s&~e,a!==0&&(r=gr(a))))):(s=o&~l,s!==0?r=gr(s):n!==0?r=gr(n):a||(a=o&~e,a!==0&&(r=gr(a)))),r===0?0:t!==0&&t!==r&&(t&l)===0&&(l=r&-r,a=t&-t,l>=a||l===32&&(a&4194048)!==0)?t:r}function ds(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function RL(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function Ey(){var e=xu;return xu<<=1,(xu&62914560)===0&&(xu=4194304),e}function id(e){for(var t=[],a=0;31>a;a++)t.push(e);return t}function fs(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function AL(e,t,a,o,r,l){var n=e.pendingLanes;e.pendingLanes=a,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=a,e.entangledLanes&=a,e.errorRecoveryDisabledLanes&=a,e.shellSuspendCounter=0;var s=e.entanglements,u=e.expirationTimes,i=e.hiddenUpdates;for(a=n&~a;0<a;){var c=31-sa(a),d=1<<c;s[c]=0,u[c]=-1;var p=i[c];if(p!==null)for(i[c]=null,c=0;c<p.length;c++){var g=p[c];g!==null&&(g.lane&=-536870913)}a&=~d}o!==0&&Dy(e,o,0),l!==0&&r===0&&e.tag!==0&&(e.suspendedLanes|=l&~(n&~t))}function Dy(e,t,a){e.pendingLanes|=t,e.suspendedLanes&=~t;var o=31-sa(t);e.entangledLanes|=t,e.entanglements[o]=e.entanglements[o]|1073741824|a&261930}function My(e,t){var a=e.entangledLanes|=t;for(e=e.entanglements;a;){var o=31-sa(a),r=1<<o;r&t|e[o]&t&&(e[o]|=t),a&=~r}}function Oy(e,t){var a=t&-t;return a=(a&42)!==0?1:Nf(a),(a&(e.suspendedLanes|t))!==0?0:a}function Nf(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function qf(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function By(){var e=ve.p;return e!==0?e:(e=window.event,e===void 0?32:ob(e.type))}function $h(e,t){var a=ve.p;try{return ve.p=e,t()}finally{ve.p=a}}var Jo=Math.random().toString(36).slice(2),xt="__reactFiber$"+Jo,Wt="__reactProps$"+Jo,Ul="__reactContainer$"+Jo,Xd="__reactEvents$"+Jo,TL="__reactListeners$"+Jo,EL="__reactHandles$"+Jo,eg="__reactResources$"+Jo,ms="__reactMarker$"+Jo;function _f(e){delete e[xt],delete e[Wt],delete e[Xd],delete e[TL],delete e[EL]}function ul(e){var t=e[xt];if(t)return t;for(var a=e.parentNode;a;){if(t=a[Ul]||a[xt]){if(a=t.alternate,t.child!==null||a!==null&&a.child!==null)for(e=uy(e);e!==null;){if(a=e[xt])return a;e=uy(e)}return t}e=a,a=e.parentNode}return null}function Nl(e){if(e=e[xt]||e[Ul]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function On(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(R(33))}function vl(e){var t=e[eg];return t||(t=e[eg]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function gt(e){e[ms]=!0}var Py=new Set,Uy={};function Tr(e,t){wl(e,t),wl(e+"Capture",t)}function wl(e,t){for(Uy[e]=t,e=0;e<t.length;e++)Py.add(t[e])}var DL=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),tg={},ag={};function ML(e){return jd.call(ag,e)?!0:jd.call(tg,e)?!1:DL.test(e)?ag[e]=!0:(tg[e]=!0,!1)}function Uu(e,t,a){if(ML(t))if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var o=t.toLowerCase().slice(0,5);if(o!=="data-"&&o!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+a)}}function Su(e,t,a){if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+a)}}function eo(e,t,a,o){if(o===null)e.removeAttribute(a);else{switch(typeof o){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(a);return}e.setAttributeNS(t,a,""+o)}}function ha(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function Ny(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function OL(e,t,a){var o=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof o<"u"&&typeof o.get=="function"&&typeof o.set=="function"){var r=o.get,l=o.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return r.call(this)},set:function(n){a=""+n,l.call(this,n)}}),Object.defineProperty(e,t,{enumerable:o.enumerable}),{getValue:function(){return a},setValue:function(n){a=""+n},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function Qd(e){if(!e._valueTracker){var t=Ny(e)?"checked":"value";e._valueTracker=OL(e,t,""+e[t])}}function qy(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var a=t.getValue(),o="";return e&&(o=Ny(e)?e.checked?"true":"false":e.value),e=o,e!==a?(t.setValue(e),!0):!1}function ti(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var BL=/[\n"\\]/g;function va(e){return e.replace(BL,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function Wd(e,t,a,o,r,l,n,s){e.name="",n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"?e.type=n:e.removeAttribute("type"),t!=null?n==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+ha(t)):e.value!==""+ha(t)&&(e.value=""+ha(t)):n!=="submit"&&n!=="reset"||e.removeAttribute("value"),t!=null?Yd(e,n,ha(t)):a!=null?Yd(e,n,ha(a)):o!=null&&e.removeAttribute("value"),r==null&&l!=null&&(e.defaultChecked=!!l),r!=null&&(e.checked=r&&typeof r!="function"&&typeof r!="symbol"),s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"?e.name=""+ha(s):e.removeAttribute("name")}function _y(e,t,a,o,r,l,n,s){if(l!=null&&typeof l!="function"&&typeof l!="symbol"&&typeof l!="boolean"&&(e.type=l),t!=null||a!=null){if(!(l!=="submit"&&l!=="reset"||t!=null)){Qd(e);return}a=a!=null?""+ha(a):"",t=t!=null?""+ha(t):a,s||t===e.value||(e.value=t),e.defaultValue=t}o=o??r,o=typeof o!="function"&&typeof o!="symbol"&&!!o,e.checked=s?e.checked:!!o,e.defaultChecked=!!o,n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"&&(e.name=n),Qd(e)}function Yd(e,t,a){t==="number"&&ti(e.ownerDocument)===e||e.defaultValue===""+a||(e.defaultValue=""+a)}function kl(e,t,a,o){if(e=e.options,t){t={};for(var r=0;r<a.length;r++)t["$"+a[r]]=!0;for(a=0;a<e.length;a++)r=t.hasOwnProperty("$"+e[a].value),e[a].selected!==r&&(e[a].selected=r),r&&o&&(e[a].defaultSelected=!0)}else{for(a=""+ha(a),t=null,r=0;r<e.length;r++){if(e[r].value===a){e[r].selected=!0,o&&(e[r].defaultSelected=!0);return}t!==null||e[r].disabled||(t=e[r])}t!==null&&(t.selected=!0)}}function zy(e,t,a){if(t!=null&&(t=""+ha(t),t!==e.value&&(e.value=t),a==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=a!=null?""+ha(a):""}function Hy(e,t,a,o){if(t==null){if(o!=null){if(a!=null)throw Error(R(92));if(Mn(o)){if(1<o.length)throw Error(R(93));o=o[0]}a=o}a==null&&(a=""),t=a}a=ha(t),e.defaultValue=a,o=e.textContent,o===a&&o!==""&&o!==null&&(e.value=o),Qd(e)}function Rl(e,t){if(t){var a=e.firstChild;if(a&&a===e.lastChild&&a.nodeType===3){a.nodeValue=t;return}}e.textContent=t}var PL=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function og(e,t,a){var o=t.indexOf("--")===0;a==null||typeof a=="boolean"||a===""?o?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":o?e.setProperty(t,a):typeof a!="number"||a===0||PL.has(t)?t==="float"?e.cssFloat=a:e[t]=(""+a).trim():e[t]=a+"px"}function Fy(e,t,a){if(t!=null&&typeof t!="object")throw Error(R(62));if(e=e.style,a!=null){for(var o in a)!a.hasOwnProperty(o)||t!=null&&t.hasOwnProperty(o)||(o.indexOf("--")===0?e.setProperty(o,""):o==="float"?e.cssFloat="":e[o]="");for(var r in t)o=t[r],t.hasOwnProperty(r)&&a[r]!==o&&og(e,r,o)}else for(var l in t)t.hasOwnProperty(l)&&og(e,l,t[l])}function zf(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var UL=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),NL=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function Nu(e){return NL.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function uo(){}var Kd=null;function Hf(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var il=null,bl=null;function rg(e){var t=Nl(e);if(t&&(e=t.stateNode)){var a=e[Wt]||null;e:switch(e=t.stateNode,t.type){case"input":if(Wd(e,a.value,a.defaultValue,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name),t=a.name,a.type==="radio"&&t!=null){for(a=e;a.parentNode;)a=a.parentNode;for(a=a.querySelectorAll('input[name="'+va(""+t)+'"][type="radio"]'),t=0;t<a.length;t++){var o=a[t];if(o!==e&&o.form===e.form){var r=o[Wt]||null;if(!r)throw Error(R(90));Wd(o,r.value,r.defaultValue,r.defaultValue,r.checked,r.defaultChecked,r.type,r.name)}}for(t=0;t<a.length;t++)o=a[t],o.form===e.form&&qy(o)}break e;case"textarea":zy(e,a.value,a.defaultValue);break e;case"select":t=a.value,t!=null&&kl(e,!!a.multiple,t,!1)}}}var cd=!1;function Gy(e,t,a){if(cd)return e(t,a);cd=!0;try{var o=e(t);return o}finally{if(cd=!1,(il!==null||bl!==null)&&(qi(),il&&(t=il,e=bl,bl=il=null,rg(t),e)))for(t=0;t<e.length;t++)rg(e[t])}}function Kn(e,t){var a=e.stateNode;if(a===null)return null;var o=a[Wt]||null;if(o===null)return null;a=o[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(o=!o.disabled)||(e=e.type,o=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!o;break e;default:e=!1}if(e)return null;if(a&&typeof a!="function")throw Error(R(231,t,typeof a));return a}var po=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),Zd=!1;if(po)try{tl={},Object.defineProperty(tl,"passive",{get:function(){Zd=!0}}),window.addEventListener("test",tl,tl),window.removeEventListener("test",tl,tl)}catch{Zd=!1}var tl,Po=null,Ff=null,qu=null;function Vy(){if(qu)return qu;var e,t=Ff,a=t.length,o,r="value"in Po?Po.value:Po.textContent,l=r.length;for(e=0;e<a&&t[e]===r[e];e++);var n=a-e;for(o=1;o<=n&&t[a-o]===r[l-o];o++);return qu=r.slice(e,1<o?1-o:void 0)}function _u(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function Lu(){return!0}function lg(){return!1}function Yt(e){function t(a,o,r,l,n){this._reactName=a,this._targetInst=r,this.type=o,this.nativeEvent=l,this.target=n,this.currentTarget=null;for(var s in e)e.hasOwnProperty(s)&&(a=e[s],this[s]=a?a(l):l[s]);return this.isDefaultPrevented=(l.defaultPrevented!=null?l.defaultPrevented:l.returnValue===!1)?Lu:lg,this.isPropagationStopped=lg,this}return qe(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var a=this.nativeEvent;a&&(a.preventDefault?a.preventDefault():typeof a.returnValue!="unknown"&&(a.returnValue=!1),this.isDefaultPrevented=Lu)},stopPropagation:function(){var a=this.nativeEvent;a&&(a.stopPropagation?a.stopPropagation():typeof a.cancelBubble!="unknown"&&(a.cancelBubble=!0),this.isPropagationStopped=Lu)},persist:function(){},isPersistent:Lu}),t}var Er={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Ri=Yt(Er),ps=qe({},Er,{view:0,detail:0}),qL=Yt(ps),dd,fd,In,Ai=qe({},ps,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:Gf,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==In&&(In&&e.type==="mousemove"?(dd=e.screenX-In.screenX,fd=e.screenY-In.screenY):fd=dd=0,In=e),dd)},movementY:function(e){return"movementY"in e?e.movementY:fd}}),ng=Yt(Ai),_L=qe({},Ai,{dataTransfer:0}),zL=Yt(_L),HL=qe({},ps,{relatedTarget:0}),md=Yt(HL),FL=qe({},Er,{animationName:0,elapsedTime:0,pseudoElement:0}),GL=Yt(FL),VL=qe({},Er,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),jL=Yt(VL),XL=qe({},Er,{data:0}),sg=Yt(XL),QL={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},WL={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},YL={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function KL(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=YL[e])?!!t[e]:!1}function Gf(){return KL}var ZL=qe({},ps,{key:function(e){if(e.key){var t=QL[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=_u(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?WL[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:Gf,charCode:function(e){return e.type==="keypress"?_u(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?_u(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),JL=Yt(ZL),$L=qe({},Ai,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),ug=Yt($L),eC=qe({},ps,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:Gf}),tC=Yt(eC),aC=qe({},Er,{propertyName:0,elapsedTime:0,pseudoElement:0}),oC=Yt(aC),rC=qe({},Ai,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),lC=Yt(rC),nC=qe({},Er,{newState:0,oldState:0}),sC=Yt(nC),uC=[9,13,27,32],Vf=po&&"CompositionEvent"in window,Un=null;po&&"documentMode"in document&&(Un=document.documentMode);var iC=po&&"TextEvent"in window&&!Un,jy=po&&(!Vf||Un&&8<Un&&11>=Un),ig=" ",cg=!1;function Xy(e,t){switch(e){case"keyup":return uC.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Qy(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var cl=!1;function cC(e,t){switch(e){case"compositionend":return Qy(t);case"keypress":return t.which!==32?null:(cg=!0,ig);case"textInput":return e=t.data,e===ig&&cg?null:e;default:return null}}function dC(e,t){if(cl)return e==="compositionend"||!Vf&&Xy(e,t)?(e=Vy(),qu=Ff=Po=null,cl=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return jy&&t.locale!=="ko"?null:t.data;default:return null}}var fC={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function dg(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!fC[e.type]:t==="textarea"}function Wy(e,t,a,o){il?bl?bl.push(o):bl=[o]:il=o,t=ki(t,"onChange"),0<t.length&&(a=new Ri("onChange","change",null,a,o),e.push({event:a,listeners:t}))}var Nn=null,Zn=null;function mC(e){Gk(e,0)}function Ti(e){var t=On(e);if(qy(t))return e}function fg(e,t){if(e==="change")return t}var Yy=!1;po&&(po?(Iu="oninput"in document,Iu||(pd=document.createElement("div"),pd.setAttribute("oninput","return;"),Iu=typeof pd.oninput=="function"),Cu=Iu):Cu=!1,Yy=Cu&&(!document.documentMode||9<document.documentMode));var Cu,Iu,pd;function mg(){Nn&&(Nn.detachEvent("onpropertychange",Ky),Zn=Nn=null)}function Ky(e){if(e.propertyName==="value"&&Ti(Zn)){var t=[];Wy(t,Zn,e,Hf(e)),Gy(mC,t)}}function pC(e,t,a){e==="focusin"?(mg(),Nn=t,Zn=a,Nn.attachEvent("onpropertychange",Ky)):e==="focusout"&&mg()}function hC(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Ti(Zn)}function gC(e,t){if(e==="click")return Ti(t)}function yC(e,t){if(e==="input"||e==="change")return Ti(t)}function vC(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var ia=typeof Object.is=="function"?Object.is:vC;function Jn(e,t){if(ia(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var a=Object.keys(e),o=Object.keys(t);if(a.length!==o.length)return!1;for(o=0;o<a.length;o++){var r=a[o];if(!jd.call(t,r)||!ia(e[r],t[r]))return!1}return!0}function pg(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function hg(e,t){var a=pg(e);e=0;for(var o;a;){if(a.nodeType===3){if(o=e+a.textContent.length,e<=t&&o>=t)return{node:a,offset:t-e};e=o}e:{for(;a;){if(a.nextSibling){a=a.nextSibling;break e}a=a.parentNode}a=void 0}a=pg(a)}}function Zy(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?Zy(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function Jy(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=ti(e.document);t instanceof e.HTMLIFrameElement;){try{var a=typeof t.contentWindow.location.href=="string"}catch{a=!1}if(a)e=t.contentWindow;else break;t=ti(e.document)}return t}function jf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var kC=po&&"documentMode"in document&&11>=document.documentMode,dl=null,Jd=null,qn=null,$d=!1;function gg(e,t,a){var o=a.window===a?a.document:a.nodeType===9?a:a.ownerDocument;$d||dl==null||dl!==ti(o)||(o=dl,"selectionStart"in o&&jf(o)?o={start:o.selectionStart,end:o.selectionEnd}:(o=(o.ownerDocument&&o.ownerDocument.defaultView||window).getSelection(),o={anchorNode:o.anchorNode,anchorOffset:o.anchorOffset,focusNode:o.focusNode,focusOffset:o.focusOffset}),qn&&Jn(qn,o)||(qn=o,o=ki(Jd,"onSelect"),0<o.length&&(t=new Ri("onSelect","select",null,t,a),e.push({event:t,listeners:o}),t.target=dl)))}function pr(e,t){var a={};return a[e.toLowerCase()]=t.toLowerCase(),a["Webkit"+e]="webkit"+t,a["Moz"+e]="moz"+t,a}var fl={animationend:pr("Animation","AnimationEnd"),animationiteration:pr("Animation","AnimationIteration"),animationstart:pr("Animation","AnimationStart"),transitionrun:pr("Transition","TransitionRun"),transitionstart:pr("Transition","TransitionStart"),transitioncancel:pr("Transition","TransitionCancel"),transitionend:pr("Transition","TransitionEnd")},hd={},$y={};po&&($y=document.createElement("div").style,"AnimationEvent"in window||(delete fl.animationend.animation,delete fl.animationiteration.animation,delete fl.animationstart.animation),"TransitionEvent"in window||delete fl.transitionend.transition);function Dr(e){if(hd[e])return hd[e];if(!fl[e])return e;var t=fl[e],a;for(a in t)if(t.hasOwnProperty(a)&&a in $y)return hd[e]=t[a];return e}var ev=Dr("animationend"),tv=Dr("animationiteration"),av=Dr("animationstart"),bC=Dr("transitionrun"),xC=Dr("transitionstart"),SC=Dr("transitioncancel"),ov=Dr("transitionend"),rv=new Map,ef="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");ef.push("scrollEnd");function Ma(e,t){rv.set(e,t),Tr(t,[e])}var ai=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},pa=[],ml=0,Xf=0;function Ei(){for(var e=ml,t=Xf=ml=0;t<e;){var a=pa[t];pa[t++]=null;var o=pa[t];pa[t++]=null;var r=pa[t];pa[t++]=null;var l=pa[t];if(pa[t++]=null,o!==null&&r!==null){var n=o.pending;n===null?r.next=r:(r.next=n.next,n.next=r),o.pending=r}l!==0&&lv(a,r,l)}}function Di(e,t,a,o){pa[ml++]=e,pa[ml++]=t,pa[ml++]=a,pa[ml++]=o,Xf|=o,e.lanes|=o,e=e.alternate,e!==null&&(e.lanes|=o)}function Qf(e,t,a,o){return Di(e,t,a,o),oi(e)}function Mr(e,t){return Di(e,null,null,t),oi(e)}function lv(e,t,a){e.lanes|=a;var o=e.alternate;o!==null&&(o.lanes|=a);for(var r=!1,l=e.return;l!==null;)l.childLanes|=a,o=l.alternate,o!==null&&(o.childLanes|=a),l.tag===22&&(e=l.stateNode,e===null||e._visibility&1||(r=!0)),e=l,l=l.return;return e.tag===3?(l=e.stateNode,r&&t!==null&&(r=31-sa(a),e=l.hiddenUpdates,o=e[r],o===null?e[r]=[t]:o.push(t),t.lane=a|536870912),l):null}function oi(e){if(50<Qn)throw Qn=0,Sf=null,Error(R(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var pl={};function LC(e,t,a,o){this.tag=e,this.key=a,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=o,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function oa(e,t,a,o){return new LC(e,t,a,o)}function Wf(e){return e=e.prototype,!(!e||!e.isReactComponent)}function co(e,t){var a=e.alternate;return a===null?(a=oa(e.tag,t,e.key,e.mode),a.elementType=e.elementType,a.type=e.type,a.stateNode=e.stateNode,a.alternate=e,e.alternate=a):(a.pendingProps=t,a.type=e.type,a.flags=0,a.subtreeFlags=0,a.deletions=null),a.flags=e.flags&65011712,a.childLanes=e.childLanes,a.lanes=e.lanes,a.child=e.child,a.memoizedProps=e.memoizedProps,a.memoizedState=e.memoizedState,a.updateQueue=e.updateQueue,t=e.dependencies,a.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},a.sibling=e.sibling,a.index=e.index,a.ref=e.ref,a.refCleanup=e.refCleanup,a}function nv(e,t){e.flags&=65011714;var a=e.alternate;return a===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=a.childLanes,e.lanes=a.lanes,e.child=a.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=a.memoizedProps,e.memoizedState=a.memoizedState,e.updateQueue=a.updateQueue,e.type=a.type,t=a.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function zu(e,t,a,o,r,l){var n=0;if(o=e,typeof e=="function")Wf(e)&&(n=1);else if(typeof e=="string")n=wI(e,a,Xa.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case Hd:return e=oa(31,a,t,r),e.elementType=Hd,e.lanes=l,e;case nl:return br(a.children,r,l,t);case Iy:n=8,r|=24;break;case qd:return e=oa(12,a,t,r|2),e.elementType=qd,e.lanes=l,e;case _d:return e=oa(13,a,t,r),e.elementType=_d,e.lanes=l,e;case zd:return e=oa(19,a,t,r),e.elementType=zd,e.lanes=l,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case so:n=10;break e;case wy:n=9;break e;case Bf:n=11;break e;case Pf:n=14;break e;case Ao:n=16,o=null;break e}n=29,a=Error(R(130,e===null?"null":typeof e,"")),o=null}return t=oa(n,a,t,r),t.elementType=e,t.type=o,t.lanes=l,t}function br(e,t,a,o){return e=oa(7,e,o,t),e.lanes=a,e}function gd(e,t,a){return e=oa(6,e,null,t),e.lanes=a,e}function sv(e){var t=oa(18,null,null,0);return t.stateNode=e,t}function yd(e,t,a){return t=oa(4,e.children!==null?e.children:[],e.key,t),t.lanes=a,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var yg=new WeakMap;function ka(e,t){if(typeof e=="object"&&e!==null){var a=yg.get(e);return a!==void 0?a:(t={value:e,source:t,stack:Jh(t)},yg.set(e,t),t)}return{value:e,source:t,stack:Jh(t)}}var hl=[],gl=0,ri=null,$n=0,ga=[],ya=0,Wo=null,Ga=1,Va="";function lo(e,t){hl[gl++]=$n,hl[gl++]=ri,ri=e,$n=t}function uv(e,t,a){ga[ya++]=Ga,ga[ya++]=Va,ga[ya++]=Wo,Wo=e;var o=Ga;e=Va;var r=32-sa(o)-1;o&=~(1<<r),a+=1;var l=32-sa(t)+r;if(30<l){var n=r-r%5;l=(o&(1<<n)-1).toString(32),o>>=n,r-=n,Ga=1<<32-sa(t)+r|a<<r|o,Va=l+e}else Ga=1<<l|a<<r|o,Va=e}function Yf(e){e.return!==null&&(lo(e,1),uv(e,1,0))}function Kf(e){for(;e===ri;)ri=hl[--gl],hl[gl]=null,$n=hl[--gl],hl[gl]=null;for(;e===Wo;)Wo=ga[--ya],ga[ya]=null,Va=ga[--ya],ga[ya]=null,Ga=ga[--ya],ga[ya]=null}function iv(e,t){ga[ya++]=Ga,ga[ya++]=Va,ga[ya++]=Wo,Ga=t.id,Va=t.overflow,Wo=e}var St=null,Ne=null,ce=!1,zo=null,ba=!1,tf=Error(R(519));function Yo(e){var t=Error(R(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw es(ka(t,e)),tf}function vg(e){var t=e.stateNode,a=e.type,o=e.memoizedProps;switch(t[xt]=e,t[Wt]=o,a){case"dialog":re("cancel",t),re("close",t);break;case"iframe":case"object":case"embed":re("load",t);break;case"video":case"audio":for(a=0;a<rs.length;a++)re(rs[a],t);break;case"source":re("error",t);break;case"img":case"image":case"link":re("error",t),re("load",t);break;case"details":re("toggle",t);break;case"input":re("invalid",t),_y(t,o.value,o.defaultValue,o.checked,o.defaultChecked,o.type,o.name,!0);break;case"select":re("invalid",t);break;case"textarea":re("invalid",t),Hy(t,o.value,o.defaultValue,o.children)}a=o.children,typeof a!="string"&&typeof a!="number"&&typeof a!="bigint"||t.textContent===""+a||o.suppressHydrationWarning===!0||jk(t.textContent,a)?(o.popover!=null&&(re("beforetoggle",t),re("toggle",t)),o.onScroll!=null&&re("scroll",t),o.onScrollEnd!=null&&re("scrollend",t),o.onClick!=null&&(t.onclick=uo),t=!0):t=!1,t||Yo(e,!0)}function kg(e){for(St=e.return;St;)switch(St.tag){case 5:case 31:case 13:ba=!1;return;case 27:case 3:ba=!0;return;default:St=St.return}}function al(e){if(e!==St)return!1;if(!ce)return kg(e),ce=!0,!1;var t=e.tag,a;if((a=t!==3&&t!==27)&&((a=t===5)&&(a=e.type,a=!(a!=="form"&&a!=="button")||Rf(e.type,e.memoizedProps)),a=!a),a&&Ne&&Yo(e),kg(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(R(317));Ne=sy(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(R(317));Ne=sy(e)}else t===27?(t=Ne,$o(e.type)?(e=Df,Df=null,Ne=e):Ne=t):Ne=St?Sa(e.stateNode.nextSibling):null;return!0}function Cr(){Ne=St=null,ce=!1}function vd(){var e=zo;return e!==null&&(Xt===null?Xt=e:Xt.push.apply(Xt,e),zo=null),e}function es(e){zo===null?zo=[e]:zo.push(e)}var af=Qa(null),Or=null,io=null;function Eo(e,t,a){Ee(af,t._currentValue),t._currentValue=a}function fo(e){e._currentValue=af.current,yt(af)}function of(e,t,a){for(;e!==null;){var o=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,o!==null&&(o.childLanes|=t)):o!==null&&(o.childLanes&t)!==t&&(o.childLanes|=t),e===a)break;e=e.return}}function rf(e,t,a,o){var r=e.child;for(r!==null&&(r.return=e);r!==null;){var l=r.dependencies;if(l!==null){var n=r.child;l=l.firstContext;e:for(;l!==null;){var s=l;l=r;for(var u=0;u<t.length;u++)if(s.context===t[u]){l.lanes|=a,s=l.alternate,s!==null&&(s.lanes|=a),of(l.return,a,e),o||(n=null);break e}l=s.next}}else if(r.tag===18){if(n=r.return,n===null)throw Error(R(341));n.lanes|=a,l=n.alternate,l!==null&&(l.lanes|=a),of(n,a,e),n=null}else n=r.child;if(n!==null)n.return=r;else for(n=r;n!==null;){if(n===e){n=null;break}if(r=n.sibling,r!==null){r.return=n.return,n=r;break}n=n.return}r=n}}function ql(e,t,a,o){e=null;for(var r=t,l=!1;r!==null;){if(!l){if((r.flags&524288)!==0)l=!0;else if((r.flags&262144)!==0)break}if(r.tag===10){var n=r.alternate;if(n===null)throw Error(R(387));if(n=n.memoizedProps,n!==null){var s=r.type;ia(r.pendingProps.value,n.value)||(e!==null?e.push(s):e=[s])}}else if(r===Zu.current){if(n=r.alternate,n===null)throw Error(R(387));n.memoizedState.memoizedState!==r.memoizedState.memoizedState&&(e!==null?e.push(ns):e=[ns])}r=r.return}e!==null&&rf(t,e,a,o),t.flags|=262144}function li(e){for(e=e.firstContext;e!==null;){if(!ia(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function Ir(e){Or=e,io=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function Lt(e){return cv(Or,e)}function wu(e,t){return Or===null&&Ir(e),cv(e,t)}function cv(e,t){var a=t._currentValue;if(t={context:t,memoizedValue:a,next:null},io===null){if(e===null)throw Error(R(308));io=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else io=io.next=t;return a}var CC=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(a,o){e.push(o)}};this.abort=function(){t.aborted=!0,e.forEach(function(a){return a()})}},IC=ut.unstable_scheduleCallback,wC=ut.unstable_NormalPriority,tt={$$typeof:so,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function Zf(){return{controller:new CC,data:new Map,refCount:0}}function hs(e){e.refCount--,e.refCount===0&&IC(wC,function(){e.controller.abort()})}var _n=null,lf=0,Al=0,xl=null;function RC(e,t){if(_n===null){var a=_n=[];lf=0,Al=Sm(),xl={status:"pending",value:void 0,then:function(o){a.push(o)}}}return lf++,t.then(bg,bg),t}function bg(){if(--lf===0&&_n!==null){xl!==null&&(xl.status="fulfilled");var e=_n;_n=null,Al=0,xl=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function AC(e,t){var a=[],o={status:"pending",value:null,reason:null,then:function(r){a.push(r)}};return e.then(function(){o.status="fulfilled",o.value=t;for(var r=0;r<a.length;r++)(0,a[r])(t)},function(r){for(o.status="rejected",o.reason=r,r=0;r<a.length;r++)(0,a[r])(void 0)}),o}var xg=X.S;X.S=function(e,t){Ck=la(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&RC(e,t),xg!==null&&xg(e,t)};var xr=Qa(null);function Jf(){var e=xr.current;return e!==null?e:Te.pooledCache}function Hu(e,t){t===null?Ee(xr,xr.current):Ee(xr,t.pool)}function dv(){var e=Jf();return e===null?null:{parent:tt._currentValue,pool:e}}var _l=Error(R(460)),$f=Error(R(474)),Mi=Error(R(542)),ni={then:function(){}};function Sg(e){return e=e.status,e==="fulfilled"||e==="rejected"}function fv(e,t,a){switch(a=e[a],a===void 0?e.push(t):a!==t&&(t.then(uo,uo),t=a),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Cg(e),e;default:if(typeof t.status=="string")t.then(uo,uo);else{if(e=Te,e!==null&&100<e.shellSuspendCounter)throw Error(R(482));e=t,e.status="pending",e.then(function(o){if(t.status==="pending"){var r=t;r.status="fulfilled",r.value=o}},function(o){if(t.status==="pending"){var r=t;r.status="rejected",r.reason=o}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Cg(e),e}throw Sr=t,_l}}function yr(e){try{var t=e._init;return t(e._payload)}catch(a){throw a!==null&&typeof a=="object"&&typeof a.then=="function"?(Sr=a,_l):a}}var Sr=null;function Lg(){if(Sr===null)throw Error(R(459));var e=Sr;return Sr=null,e}function Cg(e){if(e===_l||e===Mi)throw Error(R(483))}var Sl=null,ts=0;function Ru(e){var t=ts;return ts+=1,Sl===null&&(Sl=[]),fv(Sl,e,t)}function wn(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function Au(e,t){throw t.$$typeof===pL?Error(R(525)):(e=Object.prototype.toString.call(t),Error(R(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function mv(e){function t(f,m){if(e){var h=f.deletions;h===null?(f.deletions=[m],f.flags|=16):h.push(m)}}function a(f,m){if(!e)return null;for(;m!==null;)t(f,m),m=m.sibling;return null}function o(f){for(var m=new Map;f!==null;)f.key!==null?m.set(f.key,f):m.set(f.index,f),f=f.sibling;return m}function r(f,m){return f=co(f,m),f.index=0,f.sibling=null,f}function l(f,m,h){return f.index=h,e?(h=f.alternate,h!==null?(h=h.index,h<m?(f.flags|=67108866,m):h):(f.flags|=67108866,m)):(f.flags|=1048576,m)}function n(f){return e&&f.alternate===null&&(f.flags|=67108866),f}function s(f,m,h,b){return m===null||m.tag!==6?(m=gd(h,f.mode,b),m.return=f,m):(m=r(m,h),m.return=f,m)}function u(f,m,h,b){var k=h.type;return k===nl?c(f,m,h.props.children,b,h.key):m!==null&&(m.elementType===k||typeof k=="object"&&k!==null&&k.$$typeof===Ao&&yr(k)===m.type)?(m=r(m,h.props),wn(m,h),m.return=f,m):(m=zu(h.type,h.key,h.props,null,f.mode,b),wn(m,h),m.return=f,m)}function i(f,m,h,b){return m===null||m.tag!==4||m.stateNode.containerInfo!==h.containerInfo||m.stateNode.implementation!==h.implementation?(m=yd(h,f.mode,b),m.return=f,m):(m=r(m,h.children||[]),m.return=f,m)}function c(f,m,h,b,k){return m===null||m.tag!==7?(m=br(h,f.mode,b,k),m.return=f,m):(m=r(m,h),m.return=f,m)}function d(f,m,h){if(typeof m=="string"&&m!==""||typeof m=="number"||typeof m=="bigint")return m=gd(""+m,f.mode,h),m.return=f,m;if(typeof m=="object"&&m!==null){switch(m.$$typeof){case vu:return h=zu(m.type,m.key,m.props,null,f.mode,h),wn(h,m),h.return=f,h;case Dn:return m=yd(m,f.mode,h),m.return=f,m;case Ao:return m=yr(m),d(f,m,h)}if(Mn(m)||Cn(m))return m=br(m,f.mode,h,null),m.return=f,m;if(typeof m.then=="function")return d(f,Ru(m),h);if(m.$$typeof===so)return d(f,wu(f,m),h);Au(f,m)}return null}function p(f,m,h,b){var k=m!==null?m.key:null;if(typeof h=="string"&&h!==""||typeof h=="number"||typeof h=="bigint")return k!==null?null:s(f,m,""+h,b);if(typeof h=="object"&&h!==null){switch(h.$$typeof){case vu:return h.key===k?u(f,m,h,b):null;case Dn:return h.key===k?i(f,m,h,b):null;case Ao:return h=yr(h),p(f,m,h,b)}if(Mn(h)||Cn(h))return k!==null?null:c(f,m,h,b,null);if(typeof h.then=="function")return p(f,m,Ru(h),b);if(h.$$typeof===so)return p(f,m,wu(f,h),b);Au(f,h)}return null}function g(f,m,h,b,k){if(typeof b=="string"&&b!==""||typeof b=="number"||typeof b=="bigint")return f=f.get(h)||null,s(m,f,""+b,k);if(typeof b=="object"&&b!==null){switch(b.$$typeof){case vu:return f=f.get(b.key===null?h:b.key)||null,u(m,f,b,k);case Dn:return f=f.get(b.key===null?h:b.key)||null,i(m,f,b,k);case Ao:return b=yr(b),g(f,m,h,b,k)}if(Mn(b)||Cn(b))return f=f.get(h)||null,c(m,f,b,k,null);if(typeof b.then=="function")return g(f,m,h,Ru(b),k);if(b.$$typeof===so)return g(f,m,h,wu(m,b),k);Au(m,b)}return null}function S(f,m,h,b){for(var k=null,w=null,L=m,I=m=0,M=null;L!==null&&I<h.length;I++){L.index>I?(M=L,L=null):M=L.sibling;var N=p(f,L,h[I],b);if(N===null){L===null&&(L=M);break}e&&L&&N.alternate===null&&t(f,L),m=l(N,m,I),w===null?k=N:w.sibling=N,w=N,L=M}if(I===h.length)return a(f,L),ce&&lo(f,I),k;if(L===null){for(;I<h.length;I++)L=d(f,h[I],b),L!==null&&(m=l(L,m,I),w===null?k=L:w.sibling=L,w=L);return ce&&lo(f,I),k}for(L=o(L);I<h.length;I++)M=g(L,f,I,h[I],b),M!==null&&(e&&M.alternate!==null&&L.delete(M.key===null?I:M.key),m=l(M,m,I),w===null?k=M:w.sibling=M,w=M);return e&&L.forEach(function(H){return t(f,H)}),ce&&lo(f,I),k}function y(f,m,h,b){if(h==null)throw Error(R(151));for(var k=null,w=null,L=m,I=m=0,M=null,N=h.next();L!==null&&!N.done;I++,N=h.next()){L.index>I?(M=L,L=null):M=L.sibling;var H=p(f,L,N.value,b);if(H===null){L===null&&(L=M);break}e&&L&&H.alternate===null&&t(f,L),m=l(H,m,I),w===null?k=H:w.sibling=H,w=H,L=M}if(N.done)return a(f,L),ce&&lo(f,I),k;if(L===null){for(;!N.done;I++,N=h.next())N=d(f,N.value,b),N!==null&&(m=l(N,m,I),w===null?k=N:w.sibling=N,w=N);return ce&&lo(f,I),k}for(L=o(L);!N.done;I++,N=h.next())N=g(L,f,I,N.value,b),N!==null&&(e&&N.alternate!==null&&L.delete(N.key===null?I:N.key),m=l(N,m,I),w===null?k=N:w.sibling=N,w=N);return e&&L.forEach(function(oe){return t(f,oe)}),ce&&lo(f,I),k}function x(f,m,h,b){if(typeof h=="object"&&h!==null&&h.type===nl&&h.key===null&&(h=h.props.children),typeof h=="object"&&h!==null){switch(h.$$typeof){case vu:e:{for(var k=h.key;m!==null;){if(m.key===k){if(k=h.type,k===nl){if(m.tag===7){a(f,m.sibling),b=r(m,h.props.children),b.return=f,f=b;break e}}else if(m.elementType===k||typeof k=="object"&&k!==null&&k.$$typeof===Ao&&yr(k)===m.type){a(f,m.sibling),b=r(m,h.props),wn(b,h),b.return=f,f=b;break e}a(f,m);break}else t(f,m);m=m.sibling}h.type===nl?(b=br(h.props.children,f.mode,b,h.key),b.return=f,f=b):(b=zu(h.type,h.key,h.props,null,f.mode,b),wn(b,h),b.return=f,f=b)}return n(f);case Dn:e:{for(k=h.key;m!==null;){if(m.key===k)if(m.tag===4&&m.stateNode.containerInfo===h.containerInfo&&m.stateNode.implementation===h.implementation){a(f,m.sibling),b=r(m,h.children||[]),b.return=f,f=b;break e}else{a(f,m);break}else t(f,m);m=m.sibling}b=yd(h,f.mode,b),b.return=f,f=b}return n(f);case Ao:return h=yr(h),x(f,m,h,b)}if(Mn(h))return S(f,m,h,b);if(Cn(h)){if(k=Cn(h),typeof k!="function")throw Error(R(150));return h=k.call(h),y(f,m,h,b)}if(typeof h.then=="function")return x(f,m,Ru(h),b);if(h.$$typeof===so)return x(f,m,wu(f,h),b);Au(f,h)}return typeof h=="string"&&h!==""||typeof h=="number"||typeof h=="bigint"?(h=""+h,m!==null&&m.tag===6?(a(f,m.sibling),b=r(m,h),b.return=f,f=b):(a(f,m),b=gd(h,f.mode,b),b.return=f,f=b),n(f)):a(f,m)}return function(f,m,h,b){try{ts=0;var k=x(f,m,h,b);return Sl=null,k}catch(L){if(L===_l||L===Mi)throw L;var w=oa(29,L,null,f.mode);return w.lanes=b,w.return=f,w}finally{}}}var wr=mv(!0),pv=mv(!1),To=!1;function em(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function nf(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function Ho(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function Fo(e,t,a){var o=e.updateQueue;if(o===null)return null;if(o=o.shared,(ye&2)!==0){var r=o.pending;return r===null?t.next=t:(t.next=r.next,r.next=t),o.pending=t,t=oi(e),lv(e,null,a),t}return Di(e,o,t,a),oi(e)}function zn(e,t,a){if(t=t.updateQueue,t!==null&&(t=t.shared,(a&4194048)!==0)){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,My(e,a)}}function kd(e,t){var a=e.updateQueue,o=e.alternate;if(o!==null&&(o=o.updateQueue,a===o)){var r=null,l=null;if(a=a.firstBaseUpdate,a!==null){do{var n={lane:a.lane,tag:a.tag,payload:a.payload,callback:null,next:null};l===null?r=l=n:l=l.next=n,a=a.next}while(a!==null);l===null?r=l=t:l=l.next=t}else r=l=t;a={baseState:o.baseState,firstBaseUpdate:r,lastBaseUpdate:l,shared:o.shared,callbacks:o.callbacks},e.updateQueue=a;return}e=a.lastBaseUpdate,e===null?a.firstBaseUpdate=t:e.next=t,a.lastBaseUpdate=t}var sf=!1;function Hn(){if(sf){var e=xl;if(e!==null)throw e}}function Fn(e,t,a,o){sf=!1;var r=e.updateQueue;To=!1;var l=r.firstBaseUpdate,n=r.lastBaseUpdate,s=r.shared.pending;if(s!==null){r.shared.pending=null;var u=s,i=u.next;u.next=null,n===null?l=i:n.next=i,n=u;var c=e.alternate;c!==null&&(c=c.updateQueue,s=c.lastBaseUpdate,s!==n&&(s===null?c.firstBaseUpdate=i:s.next=i,c.lastBaseUpdate=u))}if(l!==null){var d=r.baseState;n=0,c=i=u=null,s=l;do{var p=s.lane&-536870913,g=p!==s.lane;if(g?(ue&p)===p:(o&p)===p){p!==0&&p===Al&&(sf=!0),c!==null&&(c=c.next={lane:0,tag:s.tag,payload:s.payload,callback:null,next:null});e:{var S=e,y=s;p=t;var x=a;switch(y.tag){case 1:if(S=y.payload,typeof S=="function"){d=S.call(x,d,p);break e}d=S;break e;case 3:S.flags=S.flags&-65537|128;case 0:if(S=y.payload,p=typeof S=="function"?S.call(x,d,p):S,p==null)break e;d=qe({},d,p);break e;case 2:To=!0}}p=s.callback,p!==null&&(e.flags|=64,g&&(e.flags|=8192),g=r.callbacks,g===null?r.callbacks=[p]:g.push(p))}else g={lane:p,tag:s.tag,payload:s.payload,callback:s.callback,next:null},c===null?(i=c=g,u=d):c=c.next=g,n|=p;if(s=s.next,s===null){if(s=r.shared.pending,s===null)break;g=s,s=g.next,g.next=null,r.lastBaseUpdate=g,r.shared.pending=null}}while(!0);c===null&&(u=d),r.baseState=u,r.firstBaseUpdate=i,r.lastBaseUpdate=c,l===null&&(r.shared.lanes=0),Zo|=n,e.lanes=n,e.memoizedState=d}}function hv(e,t){if(typeof e!="function")throw Error(R(191,e));e.call(t)}function gv(e,t){var a=e.callbacks;if(a!==null)for(e.callbacks=null,e=0;e<a.length;e++)hv(a[e],t)}var Tl=Qa(null),si=Qa(0);function Ig(e,t){e=vo,Ee(si,e),Ee(Tl,t),vo=e|t.baseLanes}function uf(){Ee(si,vo),Ee(Tl,Tl.current)}function tm(){vo=si.current,yt(Tl),yt(si)}var ca=Qa(null),xa=null;function Do(e){var t=e.alternate;Ee(Ye,Ye.current&1),Ee(ca,e),xa===null&&(t===null||Tl.current!==null||t.memoizedState!==null)&&(xa=e)}function cf(e){Ee(Ye,Ye.current),Ee(ca,e),xa===null&&(xa=e)}function yv(e){e.tag===22?(Ee(Ye,Ye.current),Ee(ca,e),xa===null&&(xa=e)):Mo(e)}function Mo(){Ee(Ye,Ye.current),Ee(ca,ca.current)}function aa(e){yt(ca),xa===e&&(xa=null),yt(Ye)}var Ye=Qa(0);function ui(e){for(var t=e;t!==null;){if(t.tag===13){var a=t.memoizedState;if(a!==null&&(a=a.dehydrated,a===null||Tf(a)||Ef(a)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var ho=0,J=null,Ce=null,$e=null,ii=!1,Ll=!1,Rr=!1,ci=0,as=0,Cl=null,TC=0;function Xe(){throw Error(R(321))}function am(e,t){if(t===null)return!1;for(var a=0;a<t.length&&a<e.length;a++)if(!ia(e[a],t[a]))return!1;return!0}function om(e,t,a,o,r,l){return ho=l,J=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,X.H=e===null||e.memoizedState===null?Wv:pm,Rr=!1,l=a(o,r),Rr=!1,Ll&&(l=kv(t,a,o,r)),vv(e),l}function vv(e){X.H=os;var t=Ce!==null&&Ce.next!==null;if(ho=0,$e=Ce=J=null,ii=!1,as=0,Cl=null,t)throw Error(R(300));e===null||at||(e=e.dependencies,e!==null&&li(e)&&(at=!0))}function kv(e,t,a,o){J=e;var r=0;do{if(Ll&&(Cl=null),as=0,Ll=!1,25<=r)throw Error(R(301));if(r+=1,$e=Ce=null,e.updateQueue!=null){var l=e.updateQueue;l.lastEffect=null,l.events=null,l.stores=null,l.memoCache!=null&&(l.memoCache.index=0)}X.H=Yv,l=t(a,o)}while(Ll);return l}function EC(){var e=X.H,t=e.useState()[0];return t=typeof t.then=="function"?gs(t):t,e=e.useState()[0],(Ce!==null?Ce.memoizedState:null)!==e&&(J.flags|=1024),t}function rm(){var e=ci!==0;return ci=0,e}function lm(e,t,a){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~a}function nm(e){if(ii){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}ii=!1}ho=0,$e=Ce=J=null,Ll=!1,as=ci=0,Cl=null}function qt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return $e===null?J.memoizedState=$e=e:$e=$e.next=e,$e}function Ke(){if(Ce===null){var e=J.alternate;e=e!==null?e.memoizedState:null}else e=Ce.next;var t=$e===null?J.memoizedState:$e.next;if(t!==null)$e=t,Ce=e;else{if(e===null)throw J.alternate===null?Error(R(467)):Error(R(310));Ce=e,e={memoizedState:Ce.memoizedState,baseState:Ce.baseState,baseQueue:Ce.baseQueue,queue:Ce.queue,next:null},$e===null?J.memoizedState=$e=e:$e=$e.next=e}return $e}function Oi(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function gs(e){var t=as;return as+=1,Cl===null&&(Cl=[]),e=fv(Cl,e,t),t=J,($e===null?t.memoizedState:$e.next)===null&&(t=t.alternate,X.H=t===null||t.memoizedState===null?Wv:pm),e}function Bi(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return gs(e);if(e.$$typeof===so)return Lt(e)}throw Error(R(438,String(e)))}function sm(e){var t=null,a=J.updateQueue;if(a!==null&&(t=a.memoCache),t==null){var o=J.alternate;o!==null&&(o=o.updateQueue,o!==null&&(o=o.memoCache,o!=null&&(t={data:o.data.map(function(r){return r.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),a===null&&(a=Oi(),J.updateQueue=a),a.memoCache=t,a=t.data[t.index],a===void 0)for(a=t.data[t.index]=Array(e),o=0;o<e;o++)a[o]=hL;return t.index++,a}function go(e,t){return typeof t=="function"?t(e):t}function Fu(e){var t=Ke();return um(t,Ce,e)}function um(e,t,a){var o=e.queue;if(o===null)throw Error(R(311));o.lastRenderedReducer=a;var r=e.baseQueue,l=o.pending;if(l!==null){if(r!==null){var n=r.next;r.next=l.next,l.next=n}t.baseQueue=r=l,o.pending=null}if(l=e.baseState,r===null)e.memoizedState=l;else{t=r.next;var s=n=null,u=null,i=t,c=!1;do{var d=i.lane&-536870913;if(d!==i.lane?(ue&d)===d:(ho&d)===d){var p=i.revertLane;if(p===0)u!==null&&(u=u.next={lane:0,revertLane:0,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null}),d===Al&&(c=!0);else if((ho&p)===p){i=i.next,p===Al&&(c=!0);continue}else d={lane:0,revertLane:i.revertLane,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=d,n=l):u=u.next=d,J.lanes|=p,Zo|=p;d=i.action,Rr&&a(l,d),l=i.hasEagerState?i.eagerState:a(l,d)}else p={lane:d,revertLane:i.revertLane,gesture:i.gesture,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=p,n=l):u=u.next=p,J.lanes|=d,Zo|=d;i=i.next}while(i!==null&&i!==t);if(u===null?n=l:u.next=s,!ia(l,e.memoizedState)&&(at=!0,c&&(a=xl,a!==null)))throw a;e.memoizedState=l,e.baseState=n,e.baseQueue=u,o.lastRenderedState=l}return r===null&&(o.lanes=0),[e.memoizedState,o.dispatch]}function bd(e){var t=Ke(),a=t.queue;if(a===null)throw Error(R(311));a.lastRenderedReducer=e;var o=a.dispatch,r=a.pending,l=t.memoizedState;if(r!==null){a.pending=null;var n=r=r.next;do l=e(l,n.action),n=n.next;while(n!==r);ia(l,t.memoizedState)||(at=!0),t.memoizedState=l,t.baseQueue===null&&(t.baseState=l),a.lastRenderedState=l}return[l,o]}function bv(e,t,a){var o=J,r=Ke(),l=ce;if(l){if(a===void 0)throw Error(R(407));a=a()}else a=t();var n=!ia((Ce||r).memoizedState,a);if(n&&(r.memoizedState=a,at=!0),r=r.queue,im(Lv.bind(null,o,r,e),[e]),r.getSnapshot!==t||n||$e!==null&&$e.memoizedState.tag&1){if(o.flags|=2048,El(9,{destroy:void 0},Sv.bind(null,o,r,a,t),null),Te===null)throw Error(R(349));l||(ho&127)!==0||xv(o,t,a)}return a}function xv(e,t,a){e.flags|=16384,e={getSnapshot:t,value:a},t=J.updateQueue,t===null?(t=Oi(),J.updateQueue=t,t.stores=[e]):(a=t.stores,a===null?t.stores=[e]:a.push(e))}function Sv(e,t,a,o){t.value=a,t.getSnapshot=o,Cv(t)&&Iv(e)}function Lv(e,t,a){return a(function(){Cv(t)&&Iv(e)})}function Cv(e){var t=e.getSnapshot;e=e.value;try{var a=t();return!ia(e,a)}catch{return!0}}function Iv(e){var t=Mr(e,2);t!==null&&Qt(t,e,2)}function df(e){var t=qt();if(typeof e=="function"){var a=e;if(e=a(),Rr){Bo(!0);try{a()}finally{Bo(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:go,lastRenderedState:e},t}function wv(e,t,a,o){return e.baseState=a,um(e,Ce,typeof o=="function"?o:go)}function DC(e,t,a,o,r){if(Ui(e))throw Error(R(485));if(e=t.action,e!==null){var l={payload:r,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(n){l.listeners.push(n)}};X.T!==null?a(!0):l.isTransition=!1,o(l),a=t.pending,a===null?(l.next=t.pending=l,Rv(t,l)):(l.next=a.next,t.pending=a.next=l)}}function Rv(e,t){var a=t.action,o=t.payload,r=e.state;if(t.isTransition){var l=X.T,n={};X.T=n;try{var s=a(r,o),u=X.S;u!==null&&u(n,s),wg(e,t,s)}catch(i){ff(e,t,i)}finally{l!==null&&n.types!==null&&(l.types=n.types),X.T=l}}else try{l=a(r,o),wg(e,t,l)}catch(i){ff(e,t,i)}}function wg(e,t,a){a!==null&&typeof a=="object"&&typeof a.then=="function"?a.then(function(o){Rg(e,t,o)},function(o){return ff(e,t,o)}):Rg(e,t,a)}function Rg(e,t,a){t.status="fulfilled",t.value=a,Av(t),e.state=a,t=e.pending,t!==null&&(a=t.next,a===t?e.pending=null:(a=a.next,t.next=a,Rv(e,a)))}function ff(e,t,a){var o=e.pending;if(e.pending=null,o!==null){o=o.next;do t.status="rejected",t.reason=a,Av(t),t=t.next;while(t!==o)}e.action=null}function Av(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Tv(e,t){return t}function Ag(e,t){if(ce){var a=Te.formState;if(a!==null){e:{var o=J;if(ce){if(Ne){t:{for(var r=Ne,l=ba;r.nodeType!==8;){if(!l){r=null;break t}if(r=Sa(r.nextSibling),r===null){r=null;break t}}l=r.data,r=l==="F!"||l==="F"?r:null}if(r){Ne=Sa(r.nextSibling),o=r.data==="F!";break e}}Yo(o)}o=!1}o&&(t=a[0])}}return a=qt(),a.memoizedState=a.baseState=t,o={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Tv,lastRenderedState:t},a.queue=o,a=jv.bind(null,J,o),o.dispatch=a,o=df(!1),l=mm.bind(null,J,!1,o.queue),o=qt(),r={state:t,dispatch:null,action:e,pending:null},o.queue=r,a=DC.bind(null,J,r,l,a),r.dispatch=a,o.memoizedState=e,[t,a,!1]}function Tg(e){var t=Ke();return Ev(t,Ce,e)}function Ev(e,t,a){if(t=um(e,t,Tv)[0],e=Fu(go)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var o=gs(t)}catch(n){throw n===_l?Mi:n}else o=t;t=Ke();var r=t.queue,l=r.dispatch;return a!==t.memoizedState&&(J.flags|=2048,El(9,{destroy:void 0},MC.bind(null,r,a),null)),[o,l,e]}function MC(e,t){e.action=t}function Eg(e){var t=Ke(),a=Ce;if(a!==null)return Ev(t,a,e);Ke(),t=t.memoizedState,a=Ke();var o=a.queue.dispatch;return a.memoizedState=e,[t,o,!1]}function El(e,t,a,o){return e={tag:e,create:a,deps:o,inst:t,next:null},t=J.updateQueue,t===null&&(t=Oi(),J.updateQueue=t),a=t.lastEffect,a===null?t.lastEffect=e.next=e:(o=a.next,a.next=e,e.next=o,t.lastEffect=e),e}function Dv(){return Ke().memoizedState}function Gu(e,t,a,o){var r=qt();J.flags|=e,r.memoizedState=El(1|t,{destroy:void 0},a,o===void 0?null:o)}function Pi(e,t,a,o){var r=Ke();o=o===void 0?null:o;var l=r.memoizedState.inst;Ce!==null&&o!==null&&am(o,Ce.memoizedState.deps)?r.memoizedState=El(t,l,a,o):(J.flags|=e,r.memoizedState=El(1|t,l,a,o))}function Dg(e,t){Gu(8390656,8,e,t)}function im(e,t){Pi(2048,8,e,t)}function OC(e){J.flags|=4;var t=J.updateQueue;if(t===null)t=Oi(),J.updateQueue=t,t.events=[e];else{var a=t.events;a===null?t.events=[e]:a.push(e)}}function Mv(e){var t=Ke().memoizedState;return OC({ref:t,nextImpl:e}),function(){if((ye&2)!==0)throw Error(R(440));return t.impl.apply(void 0,arguments)}}function Ov(e,t){return Pi(4,2,e,t)}function Bv(e,t){return Pi(4,4,e,t)}function Pv(e,t){if(typeof t=="function"){e=e();var a=t(e);return function(){typeof a=="function"?a():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function Uv(e,t,a){a=a!=null?a.concat([e]):null,Pi(4,4,Pv.bind(null,t,e),a)}function cm(){}function Nv(e,t){var a=Ke();t=t===void 0?null:t;var o=a.memoizedState;return t!==null&&am(t,o[1])?o[0]:(a.memoizedState=[e,t],e)}function qv(e,t){var a=Ke();t=t===void 0?null:t;var o=a.memoizedState;if(t!==null&&am(t,o[1]))return o[0];if(o=e(),Rr){Bo(!0);try{e()}finally{Bo(!1)}}return a.memoizedState=[o,t],o}function dm(e,t,a){return a===void 0||(ho&1073741824)!==0&&(ue&261930)===0?e.memoizedState=t:(e.memoizedState=a,e=wk(),J.lanes|=e,Zo|=e,a)}function _v(e,t,a,o){return ia(a,t)?a:Tl.current!==null?(e=dm(e,a,o),ia(e,t)||(at=!0),e):(ho&42)===0||(ho&1073741824)!==0&&(ue&261930)===0?(at=!0,e.memoizedState=a):(e=wk(),J.lanes|=e,Zo|=e,t)}function zv(e,t,a,o,r){var l=ve.p;ve.p=l!==0&&8>l?l:8;var n=X.T,s={};X.T=s,mm(e,!1,t,a);try{var u=r(),i=X.S;if(i!==null&&i(s,u),u!==null&&typeof u=="object"&&typeof u.then=="function"){var c=AC(u,o);Gn(e,t,c,ua(e))}else Gn(e,t,o,ua(e))}catch(d){Gn(e,t,{then:function(){},status:"rejected",reason:d},ua())}finally{ve.p=l,n!==null&&s.types!==null&&(n.types=s.types),X.T=n}}function BC(){}function mf(e,t,a,o){if(e.tag!==5)throw Error(R(476));var r=Hv(e).queue;zv(e,r,t,kr,a===null?BC:function(){return Fv(e),a(o)})}function Hv(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:kr,baseState:kr,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:go,lastRenderedState:kr},next:null};var a={};return t.next={memoizedState:a,baseState:a,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:go,lastRenderedState:a},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function Fv(e){var t=Hv(e);t.next===null&&(t=e.alternate.memoizedState),Gn(e,t.next.queue,{},ua())}function fm(){return Lt(ns)}function Gv(){return Ke().memoizedState}function Vv(){return Ke().memoizedState}function PC(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var a=ua();e=Ho(a);var o=Fo(t,e,a);o!==null&&(Qt(o,t,a),zn(o,t,a)),t={cache:Zf()},e.payload=t;return}t=t.return}}function UC(e,t,a){var o=ua();a={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},Ui(e)?Xv(t,a):(a=Qf(e,t,a,o),a!==null&&(Qt(a,e,o),Qv(a,t,o)))}function jv(e,t,a){var o=ua();Gn(e,t,a,o)}function Gn(e,t,a,o){var r={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null};if(Ui(e))Xv(t,r);else{var l=e.alternate;if(e.lanes===0&&(l===null||l.lanes===0)&&(l=t.lastRenderedReducer,l!==null))try{var n=t.lastRenderedState,s=l(n,a);if(r.hasEagerState=!0,r.eagerState=s,ia(s,n))return Di(e,t,r,0),Te===null&&Ei(),!1}catch{}finally{}if(a=Qf(e,t,r,o),a!==null)return Qt(a,e,o),Qv(a,t,o),!0}return!1}function mm(e,t,a,o){if(o={lane:2,revertLane:Sm(),gesture:null,action:o,hasEagerState:!1,eagerState:null,next:null},Ui(e)){if(t)throw Error(R(479))}else t=Qf(e,a,o,2),t!==null&&Qt(t,e,2)}function Ui(e){var t=e.alternate;return e===J||t!==null&&t===J}function Xv(e,t){Ll=ii=!0;var a=e.pending;a===null?t.next=t:(t.next=a.next,a.next=t),e.pending=t}function Qv(e,t,a){if((a&4194048)!==0){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,My(e,a)}}var os={readContext:Lt,use:Bi,useCallback:Xe,useContext:Xe,useEffect:Xe,useImperativeHandle:Xe,useLayoutEffect:Xe,useInsertionEffect:Xe,useMemo:Xe,useReducer:Xe,useRef:Xe,useState:Xe,useDebugValue:Xe,useDeferredValue:Xe,useTransition:Xe,useSyncExternalStore:Xe,useId:Xe,useHostTransitionStatus:Xe,useFormState:Xe,useActionState:Xe,useOptimistic:Xe,useMemoCache:Xe,useCacheRefresh:Xe};os.useEffectEvent=Xe;var Wv={readContext:Lt,use:Bi,useCallback:function(e,t){return qt().memoizedState=[e,t===void 0?null:t],e},useContext:Lt,useEffect:Dg,useImperativeHandle:function(e,t,a){a=a!=null?a.concat([e]):null,Gu(4194308,4,Pv.bind(null,t,e),a)},useLayoutEffect:function(e,t){return Gu(4194308,4,e,t)},useInsertionEffect:function(e,t){Gu(4,2,e,t)},useMemo:function(e,t){var a=qt();t=t===void 0?null:t;var o=e();if(Rr){Bo(!0);try{e()}finally{Bo(!1)}}return a.memoizedState=[o,t],o},useReducer:function(e,t,a){var o=qt();if(a!==void 0){var r=a(t);if(Rr){Bo(!0);try{a(t)}finally{Bo(!1)}}}else r=t;return o.memoizedState=o.baseState=r,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:r},o.queue=e,e=e.dispatch=UC.bind(null,J,e),[o.memoizedState,e]},useRef:function(e){var t=qt();return e={current:e},t.memoizedState=e},useState:function(e){e=df(e);var t=e.queue,a=jv.bind(null,J,t);return t.dispatch=a,[e.memoizedState,a]},useDebugValue:cm,useDeferredValue:function(e,t){var a=qt();return dm(a,e,t)},useTransition:function(){var e=df(!1);return e=zv.bind(null,J,e.queue,!0,!1),qt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,a){var o=J,r=qt();if(ce){if(a===void 0)throw Error(R(407));a=a()}else{if(a=t(),Te===null)throw Error(R(349));(ue&127)!==0||xv(o,t,a)}r.memoizedState=a;var l={value:a,getSnapshot:t};return r.queue=l,Dg(Lv.bind(null,o,l,e),[e]),o.flags|=2048,El(9,{destroy:void 0},Sv.bind(null,o,l,a,t),null),a},useId:function(){var e=qt(),t=Te.identifierPrefix;if(ce){var a=Va,o=Ga;a=(o&~(1<<32-sa(o)-1)).toString(32)+a,t="_"+t+"R_"+a,a=ci++,0<a&&(t+="H"+a.toString(32)),t+="_"}else a=TC++,t="_"+t+"r_"+a.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:fm,useFormState:Ag,useActionState:Ag,useOptimistic:function(e){var t=qt();t.memoizedState=t.baseState=e;var a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=a,t=mm.bind(null,J,!0,a),a.dispatch=t,[e,t]},useMemoCache:sm,useCacheRefresh:function(){return qt().memoizedState=PC.bind(null,J)},useEffectEvent:function(e){var t=qt(),a={impl:e};return t.memoizedState=a,function(){if((ye&2)!==0)throw Error(R(440));return a.impl.apply(void 0,arguments)}}},pm={readContext:Lt,use:Bi,useCallback:Nv,useContext:Lt,useEffect:im,useImperativeHandle:Uv,useInsertionEffect:Ov,useLayoutEffect:Bv,useMemo:qv,useReducer:Fu,useRef:Dv,useState:function(){return Fu(go)},useDebugValue:cm,useDeferredValue:function(e,t){var a=Ke();return _v(a,Ce.memoizedState,e,t)},useTransition:function(){var e=Fu(go)[0],t=Ke().memoizedState;return[typeof e=="boolean"?e:gs(e),t]},useSyncExternalStore:bv,useId:Gv,useHostTransitionStatus:fm,useFormState:Tg,useActionState:Tg,useOptimistic:function(e,t){var a=Ke();return wv(a,Ce,e,t)},useMemoCache:sm,useCacheRefresh:Vv};pm.useEffectEvent=Mv;var Yv={readContext:Lt,use:Bi,useCallback:Nv,useContext:Lt,useEffect:im,useImperativeHandle:Uv,useInsertionEffect:Ov,useLayoutEffect:Bv,useMemo:qv,useReducer:bd,useRef:Dv,useState:function(){return bd(go)},useDebugValue:cm,useDeferredValue:function(e,t){var a=Ke();return Ce===null?dm(a,e,t):_v(a,Ce.memoizedState,e,t)},useTransition:function(){var e=bd(go)[0],t=Ke().memoizedState;return[typeof e=="boolean"?e:gs(e),t]},useSyncExternalStore:bv,useId:Gv,useHostTransitionStatus:fm,useFormState:Eg,useActionState:Eg,useOptimistic:function(e,t){var a=Ke();return Ce!==null?wv(a,Ce,e,t):(a.baseState=e,[e,a.queue.dispatch])},useMemoCache:sm,useCacheRefresh:Vv};Yv.useEffectEvent=Mv;function xd(e,t,a,o){t=e.memoizedState,a=a(o,t),a=a==null?t:qe({},t,a),e.memoizedState=a,e.lanes===0&&(e.updateQueue.baseState=a)}var pf={enqueueSetState:function(e,t,a){e=e._reactInternals;var o=ua(),r=Ho(o);r.payload=t,a!=null&&(r.callback=a),t=Fo(e,r,o),t!==null&&(Qt(t,e,o),zn(t,e,o))},enqueueReplaceState:function(e,t,a){e=e._reactInternals;var o=ua(),r=Ho(o);r.tag=1,r.payload=t,a!=null&&(r.callback=a),t=Fo(e,r,o),t!==null&&(Qt(t,e,o),zn(t,e,o))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var a=ua(),o=Ho(a);o.tag=2,t!=null&&(o.callback=t),t=Fo(e,o,a),t!==null&&(Qt(t,e,a),zn(t,e,a))}};function Mg(e,t,a,o,r,l,n){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(o,l,n):t.prototype&&t.prototype.isPureReactComponent?!Jn(a,o)||!Jn(r,l):!0}function Og(e,t,a,o){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(a,o),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(a,o),t.state!==e&&pf.enqueueReplaceState(t,t.state,null)}function Ar(e,t){var a=t;if("ref"in t){a={};for(var o in t)o!=="ref"&&(a[o]=t[o])}if(e=e.defaultProps){a===t&&(a=qe({},a));for(var r in e)a[r]===void 0&&(a[r]=e[r])}return a}function Kv(e){ai(e)}function Zv(e){console.error(e)}function Jv(e){ai(e)}function di(e,t){try{var a=e.onUncaughtError;a(t.value,{componentStack:t.stack})}catch(o){setTimeout(function(){throw o})}}function Bg(e,t,a){try{var o=e.onCaughtError;o(a.value,{componentStack:a.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(r){setTimeout(function(){throw r})}}function hf(e,t,a){return a=Ho(a),a.tag=3,a.payload={element:null},a.callback=function(){di(e,t)},a}function $v(e){return e=Ho(e),e.tag=3,e}function ek(e,t,a,o){var r=a.type.getDerivedStateFromError;if(typeof r=="function"){var l=o.value;e.payload=function(){return r(l)},e.callback=function(){Bg(t,a,o)}}var n=a.stateNode;n!==null&&typeof n.componentDidCatch=="function"&&(e.callback=function(){Bg(t,a,o),typeof r!="function"&&(Go===null?Go=new Set([this]):Go.add(this));var s=o.stack;this.componentDidCatch(o.value,{componentStack:s!==null?s:""})})}function NC(e,t,a,o,r){if(a.flags|=32768,o!==null&&typeof o=="object"&&typeof o.then=="function"){if(t=a.alternate,t!==null&&ql(t,a,r,!0),a=ca.current,a!==null){switch(a.tag){case 31:case 13:return xa===null?gi():a.alternate===null&&Qe===0&&(Qe=3),a.flags&=-257,a.flags|=65536,a.lanes=r,o===ni?a.flags|=16384:(t=a.updateQueue,t===null?a.updateQueue=new Set([o]):t.add(o),Md(e,o,r)),!1;case 22:return a.flags|=65536,o===ni?a.flags|=16384:(t=a.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([o])},a.updateQueue=t):(a=t.retryQueue,a===null?t.retryQueue=new Set([o]):a.add(o)),Md(e,o,r)),!1}throw Error(R(435,a.tag))}return Md(e,o,r),gi(),!1}if(ce)return t=ca.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=r,o!==tf&&(e=Error(R(422),{cause:o}),es(ka(e,a)))):(o!==tf&&(t=Error(R(423),{cause:o}),es(ka(t,a))),e=e.current.alternate,e.flags|=65536,r&=-r,e.lanes|=r,o=ka(o,a),r=hf(e.stateNode,o,r),kd(e,r),Qe!==4&&(Qe=2)),!1;var l=Error(R(520),{cause:o});if(l=ka(l,a),Xn===null?Xn=[l]:Xn.push(l),Qe!==4&&(Qe=2),t===null)return!0;o=ka(o,a),a=t;do{switch(a.tag){case 3:return a.flags|=65536,e=r&-r,a.lanes|=e,e=hf(a.stateNode,o,e),kd(a,e),!1;case 1:if(t=a.type,l=a.stateNode,(a.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||l!==null&&typeof l.componentDidCatch=="function"&&(Go===null||!Go.has(l))))return a.flags|=65536,r&=-r,a.lanes|=r,r=$v(r),ek(r,e,a,o),kd(a,r),!1}a=a.return}while(a!==null);return!1}var hm=Error(R(461)),at=!1;function bt(e,t,a,o){t.child=e===null?pv(t,null,a,o):wr(t,e.child,a,o)}function Pg(e,t,a,o,r){a=a.render;var l=t.ref;if("ref"in o){var n={};for(var s in o)s!=="ref"&&(n[s]=o[s])}else n=o;return Ir(t),o=om(e,t,a,n,l,r),s=rm(),e!==null&&!at?(lm(e,t,r),yo(e,t,r)):(ce&&s&&Yf(t),t.flags|=1,bt(e,t,o,r),t.child)}function Ug(e,t,a,o,r){if(e===null){var l=a.type;return typeof l=="function"&&!Wf(l)&&l.defaultProps===void 0&&a.compare===null?(t.tag=15,t.type=l,tk(e,t,l,o,r)):(e=zu(a.type,null,o,t,t.mode,r),e.ref=t.ref,e.return=t,t.child=e)}if(l=e.child,!gm(e,r)){var n=l.memoizedProps;if(a=a.compare,a=a!==null?a:Jn,a(n,o)&&e.ref===t.ref)return yo(e,t,r)}return t.flags|=1,e=co(l,o),e.ref=t.ref,e.return=t,t.child=e}function tk(e,t,a,o,r){if(e!==null){var l=e.memoizedProps;if(Jn(l,o)&&e.ref===t.ref)if(at=!1,t.pendingProps=o=l,gm(e,r))(e.flags&131072)!==0&&(at=!0);else return t.lanes=e.lanes,yo(e,t,r)}return gf(e,t,a,o,r)}function ak(e,t,a,o){var r=o.children,l=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),o.mode==="hidden"){if((t.flags&128)!==0){if(l=l!==null?l.baseLanes|a:a,e!==null){for(o=t.child=e.child,r=0;o!==null;)r=r|o.lanes|o.childLanes,o=o.sibling;o=r&~l}else o=0,t.child=null;return Ng(e,t,l,a,o)}if((a&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&Hu(t,l!==null?l.cachePool:null),l!==null?Ig(t,l):uf(),yv(t);else return o=t.lanes=536870912,Ng(e,t,l!==null?l.baseLanes|a:a,a,o)}else l!==null?(Hu(t,l.cachePool),Ig(t,l),Mo(t),t.memoizedState=null):(e!==null&&Hu(t,null),uf(),Mo(t));return bt(e,t,r,a),t.child}function Bn(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function Ng(e,t,a,o,r){var l=Jf();return l=l===null?null:{parent:tt._currentValue,pool:l},t.memoizedState={baseLanes:a,cachePool:l},e!==null&&Hu(t,null),uf(),yv(t),e!==null&&ql(e,t,o,!0),t.childLanes=r,null}function Vu(e,t){return t=fi({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function qg(e,t,a){return wr(t,e.child,null,a),e=Vu(t,t.pendingProps),e.flags|=2,aa(t),t.memoizedState=null,e}function qC(e,t,a){var o=t.pendingProps,r=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(ce){if(o.mode==="hidden")return e=Vu(t,o),t.lanes=536870912,Bn(null,e);if(cf(t),(e=Ne)?(e=Wk(e,ba),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Wo!==null?{id:Ga,overflow:Va}:null,retryLane:536870912,hydrationErrors:null},a=sv(e),a.return=t,t.child=a,St=t,Ne=null)):e=null,e===null)throw Yo(t);return t.lanes=536870912,null}return Vu(t,o)}var l=e.memoizedState;if(l!==null){var n=l.dehydrated;if(cf(t),r)if(t.flags&256)t.flags&=-257,t=qg(e,t,a);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(R(558));else if(at||ql(e,t,a,!1),r=(a&e.childLanes)!==0,at||r){if(o=Te,o!==null&&(n=Oy(o,a),n!==0&&n!==l.retryLane))throw l.retryLane=n,Mr(e,n),Qt(o,e,n),hm;gi(),t=qg(e,t,a)}else e=l.treeContext,Ne=Sa(n.nextSibling),St=t,ce=!0,zo=null,ba=!1,e!==null&&iv(t,e),t=Vu(t,o),t.flags|=4096;return t}return e=co(e.child,{mode:o.mode,children:o.children}),e.ref=t.ref,t.child=e,e.return=t,e}function ju(e,t){var a=t.ref;if(a===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof a!="function"&&typeof a!="object")throw Error(R(284));(e===null||e.ref!==a)&&(t.flags|=4194816)}}function gf(e,t,a,o,r){return Ir(t),a=om(e,t,a,o,void 0,r),o=rm(),e!==null&&!at?(lm(e,t,r),yo(e,t,r)):(ce&&o&&Yf(t),t.flags|=1,bt(e,t,a,r),t.child)}function _g(e,t,a,o,r,l){return Ir(t),t.updateQueue=null,a=kv(t,o,a,r),vv(e),o=rm(),e!==null&&!at?(lm(e,t,l),yo(e,t,l)):(ce&&o&&Yf(t),t.flags|=1,bt(e,t,a,l),t.child)}function zg(e,t,a,o,r){if(Ir(t),t.stateNode===null){var l=pl,n=a.contextType;typeof n=="object"&&n!==null&&(l=Lt(n)),l=new a(o,l),t.memoizedState=l.state!==null&&l.state!==void 0?l.state:null,l.updater=pf,t.stateNode=l,l._reactInternals=t,l=t.stateNode,l.props=o,l.state=t.memoizedState,l.refs={},em(t),n=a.contextType,l.context=typeof n=="object"&&n!==null?Lt(n):pl,l.state=t.memoizedState,n=a.getDerivedStateFromProps,typeof n=="function"&&(xd(t,a,n,o),l.state=t.memoizedState),typeof a.getDerivedStateFromProps=="function"||typeof l.getSnapshotBeforeUpdate=="function"||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(n=l.state,typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount(),n!==l.state&&pf.enqueueReplaceState(l,l.state,null),Fn(t,o,l,r),Hn(),l.state=t.memoizedState),typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!0}else if(e===null){l=t.stateNode;var s=t.memoizedProps,u=Ar(a,s);l.props=u;var i=l.context,c=a.contextType;n=pl,typeof c=="object"&&c!==null&&(n=Lt(c));var d=a.getDerivedStateFromProps;c=typeof d=="function"||typeof l.getSnapshotBeforeUpdate=="function",s=t.pendingProps!==s,c||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(s||i!==n)&&Og(t,l,o,n),To=!1;var p=t.memoizedState;l.state=p,Fn(t,o,l,r),Hn(),i=t.memoizedState,s||p!==i||To?(typeof d=="function"&&(xd(t,a,d,o),i=t.memoizedState),(u=To||Mg(t,a,u,o,p,i,n))?(c||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount()),typeof l.componentDidMount=="function"&&(t.flags|=4194308)):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=o,t.memoizedState=i),l.props=o,l.state=i,l.context=n,o=u):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!1)}else{l=t.stateNode,nf(e,t),n=t.memoizedProps,c=Ar(a,n),l.props=c,d=t.pendingProps,p=l.context,i=a.contextType,u=pl,typeof i=="object"&&i!==null&&(u=Lt(i)),s=a.getDerivedStateFromProps,(i=typeof s=="function"||typeof l.getSnapshotBeforeUpdate=="function")||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(n!==d||p!==u)&&Og(t,l,o,u),To=!1,p=t.memoizedState,l.state=p,Fn(t,o,l,r),Hn();var g=t.memoizedState;n!==d||p!==g||To||e!==null&&e.dependencies!==null&&li(e.dependencies)?(typeof s=="function"&&(xd(t,a,s,o),g=t.memoizedState),(c=To||Mg(t,a,c,o,p,g,u)||e!==null&&e.dependencies!==null&&li(e.dependencies))?(i||typeof l.UNSAFE_componentWillUpdate!="function"&&typeof l.componentWillUpdate!="function"||(typeof l.componentWillUpdate=="function"&&l.componentWillUpdate(o,g,u),typeof l.UNSAFE_componentWillUpdate=="function"&&l.UNSAFE_componentWillUpdate(o,g,u)),typeof l.componentDidUpdate=="function"&&(t.flags|=4),typeof l.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=1024),t.memoizedProps=o,t.memoizedState=g),l.props=o,l.state=g,l.context=u,o=c):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=1024),o=!1)}return l=o,ju(e,t),o=(t.flags&128)!==0,l||o?(l=t.stateNode,a=o&&typeof a.getDerivedStateFromError!="function"?null:l.render(),t.flags|=1,e!==null&&o?(t.child=wr(t,e.child,null,r),t.child=wr(t,null,a,r)):bt(e,t,a,r),t.memoizedState=l.state,e=t.child):e=yo(e,t,r),e}function Hg(e,t,a,o){return Cr(),t.flags|=256,bt(e,t,a,o),t.child}var Sd={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Ld(e){return{baseLanes:e,cachePool:dv()}}function Cd(e,t,a){return e=e!==null?e.childLanes&~a:0,t&&(e|=ra),e}function ok(e,t,a){var o=t.pendingProps,r=!1,l=(t.flags&128)!==0,n;if((n=l)||(n=e!==null&&e.memoizedState===null?!1:(Ye.current&2)!==0),n&&(r=!0,t.flags&=-129),n=(t.flags&32)!==0,t.flags&=-33,e===null){if(ce){if(r?Do(t):Mo(t),(e=Ne)?(e=Wk(e,ba),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Wo!==null?{id:Ga,overflow:Va}:null,retryLane:536870912,hydrationErrors:null},a=sv(e),a.return=t,t.child=a,St=t,Ne=null)):e=null,e===null)throw Yo(t);return Ef(e)?t.lanes=32:t.lanes=536870912,null}var s=o.children;return o=o.fallback,r?(Mo(t),r=t.mode,s=fi({mode:"hidden",children:s},r),o=br(o,r,a,null),s.return=t,o.return=t,s.sibling=o,t.child=s,o=t.child,o.memoizedState=Ld(a),o.childLanes=Cd(e,n,a),t.memoizedState=Sd,Bn(null,o)):(Do(t),yf(t,s))}var u=e.memoizedState;if(u!==null&&(s=u.dehydrated,s!==null)){if(l)t.flags&256?(Do(t),t.flags&=-257,t=Id(e,t,a)):t.memoizedState!==null?(Mo(t),t.child=e.child,t.flags|=128,t=null):(Mo(t),s=o.fallback,r=t.mode,o=fi({mode:"visible",children:o.children},r),s=br(s,r,a,null),s.flags|=2,o.return=t,s.return=t,o.sibling=s,t.child=o,wr(t,e.child,null,a),o=t.child,o.memoizedState=Ld(a),o.childLanes=Cd(e,n,a),t.memoizedState=Sd,t=Bn(null,o));else if(Do(t),Ef(s)){if(n=s.nextSibling&&s.nextSibling.dataset,n)var i=n.dgst;n=i,o=Error(R(419)),o.stack="",o.digest=n,es({value:o,source:null,stack:null}),t=Id(e,t,a)}else if(at||ql(e,t,a,!1),n=(a&e.childLanes)!==0,at||n){if(n=Te,n!==null&&(o=Oy(n,a),o!==0&&o!==u.retryLane))throw u.retryLane=o,Mr(e,o),Qt(n,e,o),hm;Tf(s)||gi(),t=Id(e,t,a)}else Tf(s)?(t.flags|=192,t.child=e.child,t=null):(e=u.treeContext,Ne=Sa(s.nextSibling),St=t,ce=!0,zo=null,ba=!1,e!==null&&iv(t,e),t=yf(t,o.children),t.flags|=4096);return t}return r?(Mo(t),s=o.fallback,r=t.mode,u=e.child,i=u.sibling,o=co(u,{mode:"hidden",children:o.children}),o.subtreeFlags=u.subtreeFlags&65011712,i!==null?s=co(i,s):(s=br(s,r,a,null),s.flags|=2),s.return=t,o.return=t,o.sibling=s,t.child=o,Bn(null,o),o=t.child,s=e.child.memoizedState,s===null?s=Ld(a):(r=s.cachePool,r!==null?(u=tt._currentValue,r=r.parent!==u?{parent:u,pool:u}:r):r=dv(),s={baseLanes:s.baseLanes|a,cachePool:r}),o.memoizedState=s,o.childLanes=Cd(e,n,a),t.memoizedState=Sd,Bn(e.child,o)):(Do(t),a=e.child,e=a.sibling,a=co(a,{mode:"visible",children:o.children}),a.return=t,a.sibling=null,e!==null&&(n=t.deletions,n===null?(t.deletions=[e],t.flags|=16):n.push(e)),t.child=a,t.memoizedState=null,a)}function yf(e,t){return t=fi({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function fi(e,t){return e=oa(22,e,null,t),e.lanes=0,e}function Id(e,t,a){return wr(t,e.child,null,a),e=yf(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function Fg(e,t,a){e.lanes|=t;var o=e.alternate;o!==null&&(o.lanes|=t),of(e.return,t,a)}function wd(e,t,a,o,r,l){var n=e.memoizedState;n===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:o,tail:a,tailMode:r,treeForkCount:l}:(n.isBackwards=t,n.rendering=null,n.renderingStartTime=0,n.last=o,n.tail=a,n.tailMode=r,n.treeForkCount=l)}function rk(e,t,a){var o=t.pendingProps,r=o.revealOrder,l=o.tail;o=o.children;var n=Ye.current,s=(n&2)!==0;if(s?(n=n&1|2,t.flags|=128):n&=1,Ee(Ye,n),bt(e,t,o,a),o=ce?$n:0,!s&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&Fg(e,a,t);else if(e.tag===19)Fg(e,a,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(r){case"forwards":for(a=t.child,r=null;a!==null;)e=a.alternate,e!==null&&ui(e)===null&&(r=a),a=a.sibling;a=r,a===null?(r=t.child,t.child=null):(r=a.sibling,a.sibling=null),wd(t,!1,r,a,l,o);break;case"backwards":case"unstable_legacy-backwards":for(a=null,r=t.child,t.child=null;r!==null;){if(e=r.alternate,e!==null&&ui(e)===null){t.child=r;break}e=r.sibling,r.sibling=a,a=r,r=e}wd(t,!0,a,null,l,o);break;case"together":wd(t,!1,null,null,void 0,o);break;default:t.memoizedState=null}return t.child}function yo(e,t,a){if(e!==null&&(t.dependencies=e.dependencies),Zo|=t.lanes,(a&t.childLanes)===0)if(e!==null){if(ql(e,t,a,!1),(a&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(R(153));if(t.child!==null){for(e=t.child,a=co(e,e.pendingProps),t.child=a,a.return=t;e.sibling!==null;)e=e.sibling,a=a.sibling=co(e,e.pendingProps),a.return=t;a.sibling=null}return t.child}function gm(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&li(e)))}function _C(e,t,a){switch(t.tag){case 3:Ju(t,t.stateNode.containerInfo),Eo(t,tt,e.memoizedState.cache),Cr();break;case 27:case 5:Vd(t);break;case 4:Ju(t,t.stateNode.containerInfo);break;case 10:Eo(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,cf(t),null;break;case 13:var o=t.memoizedState;if(o!==null)return o.dehydrated!==null?(Do(t),t.flags|=128,null):(a&t.child.childLanes)!==0?ok(e,t,a):(Do(t),e=yo(e,t,a),e!==null?e.sibling:null);Do(t);break;case 19:var r=(e.flags&128)!==0;if(o=(a&t.childLanes)!==0,o||(ql(e,t,a,!1),o=(a&t.childLanes)!==0),r){if(o)return rk(e,t,a);t.flags|=128}if(r=t.memoizedState,r!==null&&(r.rendering=null,r.tail=null,r.lastEffect=null),Ee(Ye,Ye.current),o)break;return null;case 22:return t.lanes=0,ak(e,t,a,t.pendingProps);case 24:Eo(t,tt,e.memoizedState.cache)}return yo(e,t,a)}function lk(e,t,a){if(e!==null)if(e.memoizedProps!==t.pendingProps)at=!0;else{if(!gm(e,a)&&(t.flags&128)===0)return at=!1,_C(e,t,a);at=(e.flags&131072)!==0}else at=!1,ce&&(t.flags&1048576)!==0&&uv(t,$n,t.index);switch(t.lanes=0,t.tag){case 16:e:{var o=t.pendingProps;if(e=yr(t.elementType),t.type=e,typeof e=="function")Wf(e)?(o=Ar(e,o),t.tag=1,t=zg(null,t,e,o,a)):(t.tag=0,t=gf(null,t,e,o,a));else{if(e!=null){var r=e.$$typeof;if(r===Bf){t.tag=11,t=Pg(null,t,e,o,a);break e}else if(r===Pf){t.tag=14,t=Ug(null,t,e,o,a);break e}}throw t=Fd(e)||e,Error(R(306,t,""))}}return t;case 0:return gf(e,t,t.type,t.pendingProps,a);case 1:return o=t.type,r=Ar(o,t.pendingProps),zg(e,t,o,r,a);case 3:e:{if(Ju(t,t.stateNode.containerInfo),e===null)throw Error(R(387));o=t.pendingProps;var l=t.memoizedState;r=l.element,nf(e,t),Fn(t,o,null,a);var n=t.memoizedState;if(o=n.cache,Eo(t,tt,o),o!==l.cache&&rf(t,[tt],a,!0),Hn(),o=n.element,l.isDehydrated)if(l={element:o,isDehydrated:!1,cache:n.cache},t.updateQueue.baseState=l,t.memoizedState=l,t.flags&256){t=Hg(e,t,o,a);break e}else if(o!==r){r=ka(Error(R(424)),t),es(r),t=Hg(e,t,o,a);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(Ne=Sa(e.firstChild),St=t,ce=!0,zo=null,ba=!0,a=pv(t,null,o,a),t.child=a;a;)a.flags=a.flags&-3|4096,a=a.sibling}else{if(Cr(),o===r){t=yo(e,t,a);break e}bt(e,t,o,a)}t=t.child}return t;case 26:return ju(e,t),e===null?(a=cy(t.type,null,t.pendingProps,null))?t.memoizedState=a:ce||(a=t.type,e=t.pendingProps,o=bi(_o.current).createElement(a),o[xt]=t,o[Wt]=e,Ct(o,a,e),gt(o),t.stateNode=o):t.memoizedState=cy(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return Vd(t),e===null&&ce&&(o=t.stateNode=Yk(t.type,t.pendingProps,_o.current),St=t,ba=!0,r=Ne,$o(t.type)?(Df=r,Ne=Sa(o.firstChild)):Ne=r),bt(e,t,t.pendingProps.children,a),ju(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&ce&&((r=o=Ne)&&(o=mI(o,t.type,t.pendingProps,ba),o!==null?(t.stateNode=o,St=t,Ne=Sa(o.firstChild),ba=!1,r=!0):r=!1),r||Yo(t)),Vd(t),r=t.type,l=t.pendingProps,n=e!==null?e.memoizedProps:null,o=l.children,Rf(r,l)?o=null:n!==null&&Rf(r,n)&&(t.flags|=32),t.memoizedState!==null&&(r=om(e,t,EC,null,null,a),ns._currentValue=r),ju(e,t),bt(e,t,o,a),t.child;case 6:return e===null&&ce&&((e=a=Ne)&&(a=pI(a,t.pendingProps,ba),a!==null?(t.stateNode=a,St=t,Ne=null,e=!0):e=!1),e||Yo(t)),null;case 13:return ok(e,t,a);case 4:return Ju(t,t.stateNode.containerInfo),o=t.pendingProps,e===null?t.child=wr(t,null,o,a):bt(e,t,o,a),t.child;case 11:return Pg(e,t,t.type,t.pendingProps,a);case 7:return bt(e,t,t.pendingProps,a),t.child;case 8:return bt(e,t,t.pendingProps.children,a),t.child;case 12:return bt(e,t,t.pendingProps.children,a),t.child;case 10:return o=t.pendingProps,Eo(t,t.type,o.value),bt(e,t,o.children,a),t.child;case 9:return r=t.type._context,o=t.pendingProps.children,Ir(t),r=Lt(r),o=o(r),t.flags|=1,bt(e,t,o,a),t.child;case 14:return Ug(e,t,t.type,t.pendingProps,a);case 15:return tk(e,t,t.type,t.pendingProps,a);case 19:return rk(e,t,a);case 31:return qC(e,t,a);case 22:return ak(e,t,a,t.pendingProps);case 24:return Ir(t),o=Lt(tt),e===null?(r=Jf(),r===null&&(r=Te,l=Zf(),r.pooledCache=l,l.refCount++,l!==null&&(r.pooledCacheLanes|=a),r=l),t.memoizedState={parent:o,cache:r},em(t),Eo(t,tt,r)):((e.lanes&a)!==0&&(nf(e,t),Fn(t,null,null,a),Hn()),r=e.memoizedState,l=t.memoizedState,r.parent!==o?(r={parent:o,cache:o},t.memoizedState=r,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=r),Eo(t,tt,o)):(o=l.cache,Eo(t,tt,o),o!==r.cache&&rf(t,[tt],a,!0))),bt(e,t,t.pendingProps.children,a),t.child;case 29:throw t.pendingProps}throw Error(R(156,t.tag))}function to(e){e.flags|=4}function Rd(e,t,a,o,r){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(r&335544128)===r)if(e.stateNode.complete)e.flags|=8192;else if(Tk())e.flags|=8192;else throw Sr=ni,$f}else e.flags&=-16777217}function Gg(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!Jk(t))if(Tk())e.flags|=8192;else throw Sr=ni,$f}function Tu(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?Ey():536870912,e.lanes|=t,Dl|=t)}function Rn(e,t){if(!ce)switch(e.tailMode){case"hidden":t=e.tail;for(var a=null;t!==null;)t.alternate!==null&&(a=t),t=t.sibling;a===null?e.tail=null:a.sibling=null;break;case"collapsed":a=e.tail;for(var o=null;a!==null;)a.alternate!==null&&(o=a),a=a.sibling;o===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:o.sibling=null}}function Ue(e){var t=e.alternate!==null&&e.alternate.child===e.child,a=0,o=0;if(t)for(var r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags&65011712,o|=r.flags&65011712,r.return=e,r=r.sibling;else for(r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags,o|=r.flags,r.return=e,r=r.sibling;return e.subtreeFlags|=o,e.childLanes=a,t}function zC(e,t,a){var o=t.pendingProps;switch(Kf(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return Ue(t),null;case 1:return Ue(t),null;case 3:return a=t.stateNode,o=null,e!==null&&(o=e.memoizedState.cache),t.memoizedState.cache!==o&&(t.flags|=2048),fo(tt),Il(),a.pendingContext&&(a.context=a.pendingContext,a.pendingContext=null),(e===null||e.child===null)&&(al(t)?to(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,vd())),Ue(t),null;case 26:var r=t.type,l=t.memoizedState;return e===null?(to(t),l!==null?(Ue(t),Gg(t,l)):(Ue(t),Rd(t,r,null,o,a))):l?l!==e.memoizedState?(to(t),Ue(t),Gg(t,l)):(Ue(t),t.flags&=-16777217):(e=e.memoizedProps,e!==o&&to(t),Ue(t),Rd(t,r,e,o,a)),null;case 27:if($u(t),a=_o.current,r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&to(t);else{if(!o){if(t.stateNode===null)throw Error(R(166));return Ue(t),null}e=Xa.current,al(t)?vg(t,e):(e=Yk(r,o,a),t.stateNode=e,to(t))}return Ue(t),null;case 5:if($u(t),r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&to(t);else{if(!o){if(t.stateNode===null)throw Error(R(166));return Ue(t),null}if(l=Xa.current,al(t))vg(t,l);else{var n=bi(_o.current);switch(l){case 1:l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case 2:l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;default:switch(r){case"svg":l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case"math":l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;case"script":l=n.createElement("div"),l.innerHTML="<script><\/script>",l=l.removeChild(l.firstChild);break;case"select":l=typeof o.is=="string"?n.createElement("select",{is:o.is}):n.createElement("select"),o.multiple?l.multiple=!0:o.size&&(l.size=o.size);break;default:l=typeof o.is=="string"?n.createElement(r,{is:o.is}):n.createElement(r)}}l[xt]=t,l[Wt]=o;e:for(n=t.child;n!==null;){if(n.tag===5||n.tag===6)l.appendChild(n.stateNode);else if(n.tag!==4&&n.tag!==27&&n.child!==null){n.child.return=n,n=n.child;continue}if(n===t)break e;for(;n.sibling===null;){if(n.return===null||n.return===t)break e;n=n.return}n.sibling.return=n.return,n=n.sibling}t.stateNode=l;e:switch(Ct(l,r,o),r){case"button":case"input":case"select":case"textarea":o=!!o.autoFocus;break e;case"img":o=!0;break e;default:o=!1}o&&to(t)}}return Ue(t),Rd(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,a),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==o&&to(t);else{if(typeof o!="string"&&t.stateNode===null)throw Error(R(166));if(e=_o.current,al(t)){if(e=t.stateNode,a=t.memoizedProps,o=null,r=St,r!==null)switch(r.tag){case 27:case 5:o=r.memoizedProps}e[xt]=t,e=!!(e.nodeValue===a||o!==null&&o.suppressHydrationWarning===!0||jk(e.nodeValue,a)),e||Yo(t,!0)}else e=bi(e).createTextNode(o),e[xt]=t,t.stateNode=e}return Ue(t),null;case 31:if(a=t.memoizedState,e===null||e.memoizedState!==null){if(o=al(t),a!==null){if(e===null){if(!o)throw Error(R(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(R(557));e[xt]=t}else Cr(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Ue(t),e=!1}else a=vd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=a),e=!0;if(!e)return t.flags&256?(aa(t),t):(aa(t),null);if((t.flags&128)!==0)throw Error(R(558))}return Ue(t),null;case 13:if(o=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(r=al(t),o!==null&&o.dehydrated!==null){if(e===null){if(!r)throw Error(R(318));if(r=t.memoizedState,r=r!==null?r.dehydrated:null,!r)throw Error(R(317));r[xt]=t}else Cr(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Ue(t),r=!1}else r=vd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=r),r=!0;if(!r)return t.flags&256?(aa(t),t):(aa(t),null)}return aa(t),(t.flags&128)!==0?(t.lanes=a,t):(a=o!==null,e=e!==null&&e.memoizedState!==null,a&&(o=t.child,r=null,o.alternate!==null&&o.alternate.memoizedState!==null&&o.alternate.memoizedState.cachePool!==null&&(r=o.alternate.memoizedState.cachePool.pool),l=null,o.memoizedState!==null&&o.memoizedState.cachePool!==null&&(l=o.memoizedState.cachePool.pool),l!==r&&(o.flags|=2048)),a!==e&&a&&(t.child.flags|=8192),Tu(t,t.updateQueue),Ue(t),null);case 4:return Il(),e===null&&Lm(t.stateNode.containerInfo),Ue(t),null;case 10:return fo(t.type),Ue(t),null;case 19:if(yt(Ye),o=t.memoizedState,o===null)return Ue(t),null;if(r=(t.flags&128)!==0,l=o.rendering,l===null)if(r)Rn(o,!1);else{if(Qe!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(l=ui(e),l!==null){for(t.flags|=128,Rn(o,!1),e=l.updateQueue,t.updateQueue=e,Tu(t,e),t.subtreeFlags=0,e=a,a=t.child;a!==null;)nv(a,e),a=a.sibling;return Ee(Ye,Ye.current&1|2),ce&&lo(t,o.treeForkCount),t.child}e=e.sibling}o.tail!==null&&la()>pi&&(t.flags|=128,r=!0,Rn(o,!1),t.lanes=4194304)}else{if(!r)if(e=ui(l),e!==null){if(t.flags|=128,r=!0,e=e.updateQueue,t.updateQueue=e,Tu(t,e),Rn(o,!0),o.tail===null&&o.tailMode==="hidden"&&!l.alternate&&!ce)return Ue(t),null}else 2*la()-o.renderingStartTime>pi&&a!==536870912&&(t.flags|=128,r=!0,Rn(o,!1),t.lanes=4194304);o.isBackwards?(l.sibling=t.child,t.child=l):(e=o.last,e!==null?e.sibling=l:t.child=l,o.last=l)}return o.tail!==null?(e=o.tail,o.rendering=e,o.tail=e.sibling,o.renderingStartTime=la(),e.sibling=null,a=Ye.current,Ee(Ye,r?a&1|2:a&1),ce&&lo(t,o.treeForkCount),e):(Ue(t),null);case 22:case 23:return aa(t),tm(),o=t.memoizedState!==null,e!==null?e.memoizedState!==null!==o&&(t.flags|=8192):o&&(t.flags|=8192),o?(a&536870912)!==0&&(t.flags&128)===0&&(Ue(t),t.subtreeFlags&6&&(t.flags|=8192)):Ue(t),a=t.updateQueue,a!==null&&Tu(t,a.retryQueue),a=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),o=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(o=t.memoizedState.cachePool.pool),o!==a&&(t.flags|=2048),e!==null&&yt(xr),null;case 24:return a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),fo(tt),Ue(t),null;case 25:return null;case 30:return null}throw Error(R(156,t.tag))}function HC(e,t){switch(Kf(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return fo(tt),Il(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return $u(t),null;case 31:if(t.memoizedState!==null){if(aa(t),t.alternate===null)throw Error(R(340));Cr()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(aa(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(R(340));Cr()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return yt(Ye),null;case 4:return Il(),null;case 10:return fo(t.type),null;case 22:case 23:return aa(t),tm(),e!==null&&yt(xr),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return fo(tt),null;case 25:return null;default:return null}}function nk(e,t){switch(Kf(t),t.tag){case 3:fo(tt),Il();break;case 26:case 27:case 5:$u(t);break;case 4:Il();break;case 31:t.memoizedState!==null&&aa(t);break;case 13:aa(t);break;case 19:yt(Ye);break;case 10:fo(t.type);break;case 22:case 23:aa(t),tm(),e!==null&&yt(xr);break;case 24:fo(tt)}}function ys(e,t){try{var a=t.updateQueue,o=a!==null?a.lastEffect:null;if(o!==null){var r=o.next;a=r;do{if((a.tag&e)===e){o=void 0;var l=a.create,n=a.inst;o=l(),n.destroy=o}a=a.next}while(a!==r)}}catch(s){Se(t,t.return,s)}}function Ko(e,t,a){try{var o=t.updateQueue,r=o!==null?o.lastEffect:null;if(r!==null){var l=r.next;o=l;do{if((o.tag&e)===e){var n=o.inst,s=n.destroy;if(s!==void 0){n.destroy=void 0,r=t;var u=a,i=s;try{i()}catch(c){Se(r,u,c)}}}o=o.next}while(o!==l)}}catch(c){Se(t,t.return,c)}}function sk(e){var t=e.updateQueue;if(t!==null){var a=e.stateNode;try{gv(t,a)}catch(o){Se(e,e.return,o)}}}function uk(e,t,a){a.props=Ar(e.type,e.memoizedProps),a.state=e.memoizedState;try{a.componentWillUnmount()}catch(o){Se(e,t,o)}}function Vn(e,t){try{var a=e.ref;if(a!==null){switch(e.tag){case 26:case 27:case 5:var o=e.stateNode;break;case 30:o=e.stateNode;break;default:o=e.stateNode}typeof a=="function"?e.refCleanup=a(o):a.current=o}}catch(r){Se(e,t,r)}}function ja(e,t){var a=e.ref,o=e.refCleanup;if(a!==null)if(typeof o=="function")try{o()}catch(r){Se(e,t,r)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof a=="function")try{a(null)}catch(r){Se(e,t,r)}else a.current=null}function ik(e){var t=e.type,a=e.memoizedProps,o=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":a.autoFocus&&o.focus();break e;case"img":a.src?o.src=a.src:a.srcSet&&(o.srcset=a.srcSet)}}catch(r){Se(e,e.return,r)}}function Ad(e,t,a){try{var o=e.stateNode;sI(o,e.type,a,t),o[Wt]=t}catch(r){Se(e,e.return,r)}}function ck(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&$o(e.type)||e.tag===4}function Td(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||ck(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&$o(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function vf(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?(a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a).insertBefore(e,t):(t=a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a,t.appendChild(e),a=a._reactRootContainer,a!=null||t.onclick!==null||(t.onclick=uo));else if(o!==4&&(o===27&&$o(e.type)&&(a=e.stateNode,t=null),e=e.child,e!==null))for(vf(e,t,a),e=e.sibling;e!==null;)vf(e,t,a),e=e.sibling}function mi(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?a.insertBefore(e,t):a.appendChild(e);else if(o!==4&&(o===27&&$o(e.type)&&(a=e.stateNode),e=e.child,e!==null))for(mi(e,t,a),e=e.sibling;e!==null;)mi(e,t,a),e=e.sibling}function dk(e){var t=e.stateNode,a=e.memoizedProps;try{for(var o=e.type,r=t.attributes;r.length;)t.removeAttributeNode(r[0]);Ct(t,o,a),t[xt]=e,t[Wt]=a}catch(l){Se(e,e.return,l)}}var no=!1,et=!1,Ed=!1,Vg=typeof WeakSet=="function"?WeakSet:Set,ht=null;function FC(e,t){if(e=e.containerInfo,If=Ci,e=Jy(e),jf(e)){if("selectionStart"in e)var a={start:e.selectionStart,end:e.selectionEnd};else e:{a=(a=e.ownerDocument)&&a.defaultView||window;var o=a.getSelection&&a.getSelection();if(o&&o.rangeCount!==0){a=o.anchorNode;var r=o.anchorOffset,l=o.focusNode;o=o.focusOffset;try{a.nodeType,l.nodeType}catch{a=null;break e}var n=0,s=-1,u=-1,i=0,c=0,d=e,p=null;t:for(;;){for(var g;d!==a||r!==0&&d.nodeType!==3||(s=n+r),d!==l||o!==0&&d.nodeType!==3||(u=n+o),d.nodeType===3&&(n+=d.nodeValue.length),(g=d.firstChild)!==null;)p=d,d=g;for(;;){if(d===e)break t;if(p===a&&++i===r&&(s=n),p===l&&++c===o&&(u=n),(g=d.nextSibling)!==null)break;d=p,p=d.parentNode}d=g}a=s===-1||u===-1?null:{start:s,end:u}}else a=null}a=a||{start:0,end:0}}else a=null;for(wf={focusedElem:e,selectionRange:a},Ci=!1,ht=t;ht!==null;)if(t=ht,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,ht=e;else for(;ht!==null;){switch(t=ht,l=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(a=0;a<e.length;a++)r=e[a],r.ref.impl=r.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&l!==null){e=void 0,a=t,r=l.memoizedProps,l=l.memoizedState,o=a.stateNode;try{var S=Ar(a.type,r);e=o.getSnapshotBeforeUpdate(S,l),o.__reactInternalSnapshotBeforeUpdate=e}catch(y){Se(a,a.return,y)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,a=e.nodeType,a===9)Af(e);else if(a===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":Af(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(R(163))}if(e=t.sibling,e!==null){e.return=t.return,ht=e;break}ht=t.return}}function fk(e,t,a){var o=a.flags;switch(a.tag){case 0:case 11:case 15:oo(e,a),o&4&&ys(5,a);break;case 1:if(oo(e,a),o&4)if(e=a.stateNode,t===null)try{e.componentDidMount()}catch(n){Se(a,a.return,n)}else{var r=Ar(a.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(r,t,e.__reactInternalSnapshotBeforeUpdate)}catch(n){Se(a,a.return,n)}}o&64&&sk(a),o&512&&Vn(a,a.return);break;case 3:if(oo(e,a),o&64&&(e=a.updateQueue,e!==null)){if(t=null,a.child!==null)switch(a.child.tag){case 27:case 5:t=a.child.stateNode;break;case 1:t=a.child.stateNode}try{gv(e,t)}catch(n){Se(a,a.return,n)}}break;case 27:t===null&&o&4&&dk(a);case 26:case 5:oo(e,a),t===null&&o&4&&ik(a),o&512&&Vn(a,a.return);break;case 12:oo(e,a);break;case 31:oo(e,a),o&4&&hk(e,a);break;case 13:oo(e,a),o&4&&gk(e,a),o&64&&(e=a.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(a=ZC.bind(null,a),hI(e,a))));break;case 22:if(o=a.memoizedState!==null||no,!o){t=t!==null&&t.memoizedState!==null||et,r=no;var l=et;no=o,(et=t)&&!l?ro(e,a,(a.subtreeFlags&8772)!==0):oo(e,a),no=r,et=l}break;case 30:break;default:oo(e,a)}}function mk(e){var t=e.alternate;t!==null&&(e.alternate=null,mk(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&_f(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var He=null,jt=!1;function ao(e,t,a){for(a=a.child;a!==null;)pk(e,t,a),a=a.sibling}function pk(e,t,a){if(na&&typeof na.onCommitFiberUnmount=="function")try{na.onCommitFiberUnmount(cs,a)}catch{}switch(a.tag){case 26:et||ja(a,t),ao(e,t,a),a.memoizedState?a.memoizedState.count--:a.stateNode&&(a=a.stateNode,a.parentNode.removeChild(a));break;case 27:et||ja(a,t);var o=He,r=jt;$o(a.type)&&(He=a.stateNode,jt=!1),ao(e,t,a),Wn(a.stateNode),He=o,jt=r;break;case 5:et||ja(a,t);case 6:if(o=He,r=jt,He=null,ao(e,t,a),He=o,jt=r,He!==null)if(jt)try{(He.nodeType===9?He.body:He.nodeName==="HTML"?He.ownerDocument.body:He).removeChild(a.stateNode)}catch(l){Se(a,t,l)}else try{He.removeChild(a.stateNode)}catch(l){Se(a,t,l)}break;case 18:He!==null&&(jt?(e=He,ly(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,a.stateNode),Pl(e)):ly(He,a.stateNode));break;case 4:o=He,r=jt,He=a.stateNode.containerInfo,jt=!0,ao(e,t,a),He=o,jt=r;break;case 0:case 11:case 14:case 15:Ko(2,a,t),et||Ko(4,a,t),ao(e,t,a);break;case 1:et||(ja(a,t),o=a.stateNode,typeof o.componentWillUnmount=="function"&&uk(a,t,o)),ao(e,t,a);break;case 21:ao(e,t,a);break;case 22:et=(o=et)||a.memoizedState!==null,ao(e,t,a),et=o;break;default:ao(e,t,a)}}function hk(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{Pl(e)}catch(a){Se(t,t.return,a)}}}function gk(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{Pl(e)}catch(a){Se(t,t.return,a)}}function GC(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Vg),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Vg),t;default:throw Error(R(435,e.tag))}}function Eu(e,t){var a=GC(e);t.forEach(function(o){if(!a.has(o)){a.add(o);var r=JC.bind(null,e,o);o.then(r,r)}})}function Gt(e,t){var a=t.deletions;if(a!==null)for(var o=0;o<a.length;o++){var r=a[o],l=e,n=t,s=n;e:for(;s!==null;){switch(s.tag){case 27:if($o(s.type)){He=s.stateNode,jt=!1;break e}break;case 5:He=s.stateNode,jt=!1;break e;case 3:case 4:He=s.stateNode.containerInfo,jt=!0;break e}s=s.return}if(He===null)throw Error(R(160));pk(l,n,r),He=null,jt=!1,l=r.alternate,l!==null&&(l.return=null),r.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)yk(t,e),t=t.sibling}var Da=null;function yk(e,t){var a=e.alternate,o=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:Gt(t,e),Vt(e),o&4&&(Ko(3,e,e.return),ys(3,e),Ko(5,e,e.return));break;case 1:Gt(t,e),Vt(e),o&512&&(et||a===null||ja(a,a.return)),o&64&&no&&(e=e.updateQueue,e!==null&&(o=e.callbacks,o!==null&&(a=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=a===null?o:a.concat(o))));break;case 26:var r=Da;if(Gt(t,e),Vt(e),o&512&&(et||a===null||ja(a,a.return)),o&4){var l=a!==null?a.memoizedState:null;if(o=e.memoizedState,a===null)if(o===null)if(e.stateNode===null){e:{o=e.type,a=e.memoizedProps,r=r.ownerDocument||r;t:switch(o){case"title":l=r.getElementsByTagName("title")[0],(!l||l[ms]||l[xt]||l.namespaceURI==="http://www.w3.org/2000/svg"||l.hasAttribute("itemprop"))&&(l=r.createElement(o),r.head.insertBefore(l,r.querySelector("head > title"))),Ct(l,o,a),l[xt]=e,gt(l),o=l;break e;case"link":var n=fy("link","href",r).get(o+(a.href||""));if(n){for(var s=0;s<n.length;s++)if(l=n[s],l.getAttribute("href")===(a.href==null||a.href===""?null:a.href)&&l.getAttribute("rel")===(a.rel==null?null:a.rel)&&l.getAttribute("title")===(a.title==null?null:a.title)&&l.getAttribute("crossorigin")===(a.crossOrigin==null?null:a.crossOrigin)){n.splice(s,1);break t}}l=r.createElement(o),Ct(l,o,a),r.head.appendChild(l);break;case"meta":if(n=fy("meta","content",r).get(o+(a.content||""))){for(s=0;s<n.length;s++)if(l=n[s],l.getAttribute("content")===(a.content==null?null:""+a.content)&&l.getAttribute("name")===(a.name==null?null:a.name)&&l.getAttribute("property")===(a.property==null?null:a.property)&&l.getAttribute("http-equiv")===(a.httpEquiv==null?null:a.httpEquiv)&&l.getAttribute("charset")===(a.charSet==null?null:a.charSet)){n.splice(s,1);break t}}l=r.createElement(o),Ct(l,o,a),r.head.appendChild(l);break;default:throw Error(R(468,o))}l[xt]=e,gt(l),o=l}e.stateNode=o}else my(r,e.type,e.stateNode);else e.stateNode=dy(r,o,e.memoizedProps);else l!==o?(l===null?a.stateNode!==null&&(a=a.stateNode,a.parentNode.removeChild(a)):l.count--,o===null?my(r,e.type,e.stateNode):dy(r,o,e.memoizedProps)):o===null&&e.stateNode!==null&&Ad(e,e.memoizedProps,a.memoizedProps)}break;case 27:Gt(t,e),Vt(e),o&512&&(et||a===null||ja(a,a.return)),a!==null&&o&4&&Ad(e,e.memoizedProps,a.memoizedProps);break;case 5:if(Gt(t,e),Vt(e),o&512&&(et||a===null||ja(a,a.return)),e.flags&32){r=e.stateNode;try{Rl(r,"")}catch(S){Se(e,e.return,S)}}o&4&&e.stateNode!=null&&(r=e.memoizedProps,Ad(e,r,a!==null?a.memoizedProps:r)),o&1024&&(Ed=!0);break;case 6:if(Gt(t,e),Vt(e),o&4){if(e.stateNode===null)throw Error(R(162));o=e.memoizedProps,a=e.stateNode;try{a.nodeValue=o}catch(S){Se(e,e.return,S)}}break;case 3:if(Wu=null,r=Da,Da=xi(t.containerInfo),Gt(t,e),Da=r,Vt(e),o&4&&a!==null&&a.memoizedState.isDehydrated)try{Pl(t.containerInfo)}catch(S){Se(e,e.return,S)}Ed&&(Ed=!1,vk(e));break;case 4:o=Da,Da=xi(e.stateNode.containerInfo),Gt(t,e),Vt(e),Da=o;break;case 12:Gt(t,e),Vt(e);break;case 31:Gt(t,e),Vt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Eu(e,o)));break;case 13:Gt(t,e),Vt(e),e.child.flags&8192&&e.memoizedState!==null!=(a!==null&&a.memoizedState!==null)&&(Ni=la()),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Eu(e,o)));break;case 22:r=e.memoizedState!==null;var u=a!==null&&a.memoizedState!==null,i=no,c=et;if(no=i||r,et=c||u,Gt(t,e),et=c,no=i,Vt(e),o&8192)e:for(t=e.stateNode,t._visibility=r?t._visibility&-2:t._visibility|1,r&&(a===null||u||no||et||vr(e)),a=null,t=e;;){if(t.tag===5||t.tag===26){if(a===null){u=a=t;try{if(l=u.stateNode,r)n=l.style,typeof n.setProperty=="function"?n.setProperty("display","none","important"):n.display="none";else{s=u.stateNode;var d=u.memoizedProps.style,p=d!=null&&d.hasOwnProperty("display")?d.display:null;s.style.display=p==null||typeof p=="boolean"?"":(""+p).trim()}}catch(S){Se(u,u.return,S)}}}else if(t.tag===6){if(a===null){u=t;try{u.stateNode.nodeValue=r?"":u.memoizedProps}catch(S){Se(u,u.return,S)}}}else if(t.tag===18){if(a===null){u=t;try{var g=u.stateNode;r?ny(g,!0):ny(u.stateNode,!1)}catch(S){Se(u,u.return,S)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;a===t&&(a=null),t=t.return}a===t&&(a=null),t.sibling.return=t.return,t=t.sibling}o&4&&(o=e.updateQueue,o!==null&&(a=o.retryQueue,a!==null&&(o.retryQueue=null,Eu(e,a))));break;case 19:Gt(t,e),Vt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Eu(e,o)));break;case 30:break;case 21:break;default:Gt(t,e),Vt(e)}}function Vt(e){var t=e.flags;if(t&2){try{for(var a,o=e.return;o!==null;){if(ck(o)){a=o;break}o=o.return}if(a==null)throw Error(R(160));switch(a.tag){case 27:var r=a.stateNode,l=Td(e);mi(e,l,r);break;case 5:var n=a.stateNode;a.flags&32&&(Rl(n,""),a.flags&=-33);var s=Td(e);mi(e,s,n);break;case 3:case 4:var u=a.stateNode.containerInfo,i=Td(e);vf(e,i,u);break;default:throw Error(R(161))}}catch(c){Se(e,e.return,c)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function vk(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;vk(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function oo(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)fk(e,t.alternate,t),t=t.sibling}function vr(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:Ko(4,t,t.return),vr(t);break;case 1:ja(t,t.return);var a=t.stateNode;typeof a.componentWillUnmount=="function"&&uk(t,t.return,a),vr(t);break;case 27:Wn(t.stateNode);case 26:case 5:ja(t,t.return),vr(t);break;case 22:t.memoizedState===null&&vr(t);break;case 30:vr(t);break;default:vr(t)}e=e.sibling}}function ro(e,t,a){for(a=a&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var o=t.alternate,r=e,l=t,n=l.flags;switch(l.tag){case 0:case 11:case 15:ro(r,l,a),ys(4,l);break;case 1:if(ro(r,l,a),o=l,r=o.stateNode,typeof r.componentDidMount=="function")try{r.componentDidMount()}catch(i){Se(o,o.return,i)}if(o=l,r=o.updateQueue,r!==null){var s=o.stateNode;try{var u=r.shared.hiddenCallbacks;if(u!==null)for(r.shared.hiddenCallbacks=null,r=0;r<u.length;r++)hv(u[r],s)}catch(i){Se(o,o.return,i)}}a&&n&64&&sk(l),Vn(l,l.return);break;case 27:dk(l);case 26:case 5:ro(r,l,a),a&&o===null&&n&4&&ik(l),Vn(l,l.return);break;case 12:ro(r,l,a);break;case 31:ro(r,l,a),a&&n&4&&hk(r,l);break;case 13:ro(r,l,a),a&&n&4&&gk(r,l);break;case 22:l.memoizedState===null&&ro(r,l,a),Vn(l,l.return);break;case 30:break;default:ro(r,l,a)}t=t.sibling}}function ym(e,t){var a=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==a&&(e!=null&&e.refCount++,a!=null&&hs(a))}function vm(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&hs(e))}function Ea(e,t,a,o){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)kk(e,t,a,o),t=t.sibling}function kk(e,t,a,o){var r=t.flags;switch(t.tag){case 0:case 11:case 15:Ea(e,t,a,o),r&2048&&ys(9,t);break;case 1:Ea(e,t,a,o);break;case 3:Ea(e,t,a,o),r&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&hs(e)));break;case 12:if(r&2048){Ea(e,t,a,o),e=t.stateNode;try{var l=t.memoizedProps,n=l.id,s=l.onPostCommit;typeof s=="function"&&s(n,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(u){Se(t,t.return,u)}}else Ea(e,t,a,o);break;case 31:Ea(e,t,a,o);break;case 13:Ea(e,t,a,o);break;case 23:break;case 22:l=t.stateNode,n=t.alternate,t.memoizedState!==null?l._visibility&2?Ea(e,t,a,o):jn(e,t):l._visibility&2?Ea(e,t,a,o):(l._visibility|=2,rl(e,t,a,o,(t.subtreeFlags&10256)!==0||!1)),r&2048&&ym(n,t);break;case 24:Ea(e,t,a,o),r&2048&&vm(t.alternate,t);break;default:Ea(e,t,a,o)}}function rl(e,t,a,o,r){for(r=r&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var l=e,n=t,s=a,u=o,i=n.flags;switch(n.tag){case 0:case 11:case 15:rl(l,n,s,u,r),ys(8,n);break;case 23:break;case 22:var c=n.stateNode;n.memoizedState!==null?c._visibility&2?rl(l,n,s,u,r):jn(l,n):(c._visibility|=2,rl(l,n,s,u,r)),r&&i&2048&&ym(n.alternate,n);break;case 24:rl(l,n,s,u,r),r&&i&2048&&vm(n.alternate,n);break;default:rl(l,n,s,u,r)}t=t.sibling}}function jn(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var a=e,o=t,r=o.flags;switch(o.tag){case 22:jn(a,o),r&2048&&ym(o.alternate,o);break;case 24:jn(a,o),r&2048&&vm(o.alternate,o);break;default:jn(a,o)}t=t.sibling}}var Pn=8192;function ol(e,t,a){if(e.subtreeFlags&Pn)for(e=e.child;e!==null;)bk(e,t,a),e=e.sibling}function bk(e,t,a){switch(e.tag){case 26:ol(e,t,a),e.flags&Pn&&e.memoizedState!==null&&RI(a,Da,e.memoizedState,e.memoizedProps);break;case 5:ol(e,t,a);break;case 3:case 4:var o=Da;Da=xi(e.stateNode.containerInfo),ol(e,t,a),Da=o;break;case 22:e.memoizedState===null&&(o=e.alternate,o!==null&&o.memoizedState!==null?(o=Pn,Pn=16777216,ol(e,t,a),Pn=o):ol(e,t,a));break;default:ol(e,t,a)}}function xk(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function An(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];ht=o,Lk(o,e)}xk(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)Sk(e),e=e.sibling}function Sk(e){switch(e.tag){case 0:case 11:case 15:An(e),e.flags&2048&&Ko(9,e,e.return);break;case 3:An(e);break;case 12:An(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,Xu(e)):An(e);break;default:An(e)}}function Xu(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];ht=o,Lk(o,e)}xk(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:Ko(8,t,t.return),Xu(t);break;case 22:a=t.stateNode,a._visibility&2&&(a._visibility&=-3,Xu(t));break;default:Xu(t)}e=e.sibling}}function Lk(e,t){for(;ht!==null;){var a=ht;switch(a.tag){case 0:case 11:case 15:Ko(8,a,t);break;case 23:case 22:if(a.memoizedState!==null&&a.memoizedState.cachePool!==null){var o=a.memoizedState.cachePool.pool;o!=null&&o.refCount++}break;case 24:hs(a.memoizedState.cache)}if(o=a.child,o!==null)o.return=a,ht=o;else e:for(a=e;ht!==null;){o=ht;var r=o.sibling,l=o.return;if(mk(o),o===a){ht=null;break e}if(r!==null){r.return=l,ht=r;break e}ht=l}}}var VC={getCacheForType:function(e){var t=Lt(tt),a=t.data.get(e);return a===void 0&&(a=e(),t.data.set(e,a)),a},cacheSignal:function(){return Lt(tt).controller.signal}},jC=typeof WeakMap=="function"?WeakMap:Map,ye=0,Te=null,le=null,ue=0,xe=0,ta=null,Uo=!1,zl=!1,km=!1,vo=0,Qe=0,Zo=0,Lr=0,bm=0,ra=0,Dl=0,Xn=null,Xt=null,kf=!1,Ni=0,Ck=0,pi=1/0,hi=null,Go=null,st=0,Vo=null,Ml=null,mo=0,bf=0,xf=null,Ik=null,Qn=0,Sf=null;function ua(){return(ye&2)!==0&&ue!==0?ue&-ue:X.T!==null?Sm():By()}function wk(){if(ra===0)if((ue&536870912)===0||ce){var e=bu;bu<<=1,(bu&3932160)===0&&(bu=262144),ra=e}else ra=536870912;return e=ca.current,e!==null&&(e.flags|=32),ra}function Qt(e,t,a){(e===Te&&(xe===2||xe===9)||e.cancelPendingCommit!==null)&&(Ol(e,0),No(e,ue,ra,!1)),fs(e,a),((ye&2)===0||e!==Te)&&(e===Te&&((ye&2)===0&&(Lr|=a),Qe===4&&No(e,ue,ra,!1)),Wa(e))}function Rk(e,t,a){if((ye&6)!==0)throw Error(R(327));var o=!a&&(t&127)===0&&(t&e.expiredLanes)===0||ds(e,t),r=o?WC(e,t):Dd(e,t,!0),l=o;do{if(r===0){zl&&!o&&No(e,t,0,!1);break}else{if(a=e.current.alternate,l&&!XC(a)){r=Dd(e,t,!1),l=!1;continue}if(r===2){if(l=t,e.errorRecoveryDisabledLanes&l)var n=0;else n=e.pendingLanes&-536870913,n=n!==0?n:n&536870912?536870912:0;if(n!==0){t=n;e:{var s=e;r=Xn;var u=s.current.memoizedState.isDehydrated;if(u&&(Ol(s,n).flags|=256),n=Dd(s,n,!1),n!==2){if(km&&!u){s.errorRecoveryDisabledLanes|=l,Lr|=l,r=4;break e}l=Xt,Xt=r,l!==null&&(Xt===null?Xt=l:Xt.push.apply(Xt,l))}r=n}if(l=!1,r!==2)continue}}if(r===1){Ol(e,0),No(e,t,0,!0);break}e:{switch(o=e,l=r,l){case 0:case 1:throw Error(R(345));case 4:if((t&4194048)!==t)break;case 6:No(o,t,ra,!Uo);break e;case 2:Xt=null;break;case 3:case 5:break;default:throw Error(R(329))}if((t&62914560)===t&&(r=Ni+300-la(),10<r)){if(No(o,t,ra,!Uo),wi(o,0,!0)!==0)break e;mo=t,o.timeoutHandle=Qk(jg.bind(null,o,a,Xt,hi,kf,t,ra,Lr,Dl,Uo,l,"Throttled",-0,0),r);break e}jg(o,a,Xt,hi,kf,t,ra,Lr,Dl,Uo,l,null,-0,0)}}break}while(!0);Wa(e)}function jg(e,t,a,o,r,l,n,s,u,i,c,d,p,g){if(e.timeoutHandle=-1,d=t.subtreeFlags,d&8192||(d&16785408)===16785408){d={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:uo},bk(t,l,d);var S=(l&62914560)===l?Ni-la():(l&4194048)===l?Ck-la():0;if(S=AI(d,S),S!==null){mo=l,e.cancelPendingCommit=S(Qg.bind(null,e,t,l,a,o,r,n,s,u,c,d,null,p,g)),No(e,l,n,!i);return}}Qg(e,t,l,a,o,r,n,s,u)}function XC(e){for(var t=e;;){var a=t.tag;if((a===0||a===11||a===15)&&t.flags&16384&&(a=t.updateQueue,a!==null&&(a=a.stores,a!==null)))for(var o=0;o<a.length;o++){var r=a[o],l=r.getSnapshot;r=r.value;try{if(!ia(l(),r))return!1}catch{return!1}}if(a=t.child,t.subtreeFlags&16384&&a!==null)a.return=t,t=a;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function No(e,t,a,o){t&=~bm,t&=~Lr,e.suspendedLanes|=t,e.pingedLanes&=~t,o&&(e.warmLanes|=t),o=e.expirationTimes;for(var r=t;0<r;){var l=31-sa(r),n=1<<l;o[l]=-1,r&=~n}a!==0&&Dy(e,a,t)}function qi(){return(ye&6)===0?(vs(0,!1),!1):!0}function xm(){if(le!==null){if(xe===0)var e=le.return;else e=le,io=Or=null,nm(e),Sl=null,ts=0,e=le;for(;e!==null;)nk(e.alternate,e),e=e.return;le=null}}function Ol(e,t){var a=e.timeoutHandle;a!==-1&&(e.timeoutHandle=-1,cI(a)),a=e.cancelPendingCommit,a!==null&&(e.cancelPendingCommit=null,a()),mo=0,xm(),Te=e,le=a=co(e.current,null),ue=t,xe=0,ta=null,Uo=!1,zl=ds(e,t),km=!1,Dl=ra=bm=Lr=Zo=Qe=0,Xt=Xn=null,kf=!1,(t&8)!==0&&(t|=t&32);var o=e.entangledLanes;if(o!==0)for(e=e.entanglements,o&=t;0<o;){var r=31-sa(o),l=1<<r;t|=e[r],o&=~l}return vo=t,Ei(),a}function Ak(e,t){J=null,X.H=os,t===_l||t===Mi?(t=Lg(),xe=3):t===$f?(t=Lg(),xe=4):xe=t===hm?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,ta=t,le===null&&(Qe=1,di(e,ka(t,e.current)))}function Tk(){var e=ca.current;return e===null?!0:(ue&4194048)===ue?xa===null:(ue&62914560)===ue||(ue&536870912)!==0?e===xa:!1}function Ek(){var e=X.H;return X.H=os,e===null?os:e}function Dk(){var e=X.A;return X.A=VC,e}function gi(){Qe=4,Uo||(ue&4194048)!==ue&&ca.current!==null||(zl=!0),(Zo&134217727)===0&&(Lr&134217727)===0||Te===null||No(Te,ue,ra,!1)}function Dd(e,t,a){var o=ye;ye|=2;var r=Ek(),l=Dk();(Te!==e||ue!==t)&&(hi=null,Ol(e,t)),t=!1;var n=Qe;e:do try{if(xe!==0&&le!==null){var s=le,u=ta;switch(xe){case 8:xm(),n=6;break e;case 3:case 2:case 9:case 6:ca.current===null&&(t=!0);var i=xe;if(xe=0,ta=null,yl(e,s,u,i),a&&zl){n=0;break e}break;default:i=xe,xe=0,ta=null,yl(e,s,u,i)}}QC(),n=Qe;break}catch(c){Ak(e,c)}while(!0);return t&&e.shellSuspendCounter++,io=Or=null,ye=o,X.H=r,X.A=l,le===null&&(Te=null,ue=0,Ei()),n}function QC(){for(;le!==null;)Mk(le)}function WC(e,t){var a=ye;ye|=2;var o=Ek(),r=Dk();Te!==e||ue!==t?(hi=null,pi=la()+500,Ol(e,t)):zl=ds(e,t);e:do try{if(xe!==0&&le!==null){t=le;var l=ta;t:switch(xe){case 1:xe=0,ta=null,yl(e,t,l,1);break;case 2:case 9:if(Sg(l)){xe=0,ta=null,Xg(t);break}t=function(){xe!==2&&xe!==9||Te!==e||(xe=7),Wa(e)},l.then(t,t);break e;case 3:xe=7;break e;case 4:xe=5;break e;case 7:Sg(l)?(xe=0,ta=null,Xg(t)):(xe=0,ta=null,yl(e,t,l,7));break;case 5:var n=null;switch(le.tag){case 26:n=le.memoizedState;case 5:case 27:var s=le;if(n?Jk(n):s.stateNode.complete){xe=0,ta=null;var u=s.sibling;if(u!==null)le=u;else{var i=s.return;i!==null?(le=i,_i(i)):le=null}break t}}xe=0,ta=null,yl(e,t,l,5);break;case 6:xe=0,ta=null,yl(e,t,l,6);break;case 8:xm(),Qe=6;break e;default:throw Error(R(462))}}YC();break}catch(c){Ak(e,c)}while(!0);return io=Or=null,X.H=o,X.A=r,ye=a,le!==null?0:(Te=null,ue=0,Ei(),Qe)}function YC(){for(;le!==null&&!vL();)Mk(le)}function Mk(e){var t=lk(e.alternate,e,vo);e.memoizedProps=e.pendingProps,t===null?_i(e):le=t}function Xg(e){var t=e,a=t.alternate;switch(t.tag){case 15:case 0:t=_g(a,t,t.pendingProps,t.type,void 0,ue);break;case 11:t=_g(a,t,t.pendingProps,t.type.render,t.ref,ue);break;case 5:nm(t);default:nk(a,t),t=le=nv(t,vo),t=lk(a,t,vo)}e.memoizedProps=e.pendingProps,t===null?_i(e):le=t}function yl(e,t,a,o){io=Or=null,nm(t),Sl=null,ts=0;var r=t.return;try{if(NC(e,r,t,a,ue)){Qe=1,di(e,ka(a,e.current)),le=null;return}}catch(l){if(r!==null)throw le=r,l;Qe=1,di(e,ka(a,e.current)),le=null;return}t.flags&32768?(ce||o===1?e=!0:zl||(ue&536870912)!==0?e=!1:(Uo=e=!0,(o===2||o===9||o===3||o===6)&&(o=ca.current,o!==null&&o.tag===13&&(o.flags|=16384))),Ok(t,e)):_i(t)}function _i(e){var t=e;do{if((t.flags&32768)!==0){Ok(t,Uo);return}e=t.return;var a=zC(t.alternate,t,vo);if(a!==null){le=a;return}if(t=t.sibling,t!==null){le=t;return}le=t=e}while(t!==null);Qe===0&&(Qe=5)}function Ok(e,t){do{var a=HC(e.alternate,e);if(a!==null){a.flags&=32767,le=a;return}if(a=e.return,a!==null&&(a.flags|=32768,a.subtreeFlags=0,a.deletions=null),!t&&(e=e.sibling,e!==null)){le=e;return}le=e=a}while(e!==null);Qe=6,le=null}function Qg(e,t,a,o,r,l,n,s,u){e.cancelPendingCommit=null;do zi();while(st!==0);if((ye&6)!==0)throw Error(R(327));if(t!==null){if(t===e.current)throw Error(R(177));if(l=t.lanes|t.childLanes,l|=Xf,AL(e,a,l,n,s,u),e===Te&&(le=Te=null,ue=0),Ml=t,Vo=e,mo=a,bf=l,xf=r,Ik=o,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,$C(ei,function(){return qk(),null})):(e.callbackNode=null,e.callbackPriority=0),o=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||o){o=X.T,X.T=null,r=ve.p,ve.p=2,n=ye,ye|=4;try{FC(e,t,a)}finally{ye=n,ve.p=r,X.T=o}}st=1,Bk(),Pk(),Uk()}}function Bk(){if(st===1){st=0;var e=Vo,t=Ml,a=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||a){a=X.T,X.T=null;var o=ve.p;ve.p=2;var r=ye;ye|=4;try{yk(t,e);var l=wf,n=Jy(e.containerInfo),s=l.focusedElem,u=l.selectionRange;if(n!==s&&s&&s.ownerDocument&&Zy(s.ownerDocument.documentElement,s)){if(u!==null&&jf(s)){var i=u.start,c=u.end;if(c===void 0&&(c=i),"selectionStart"in s)s.selectionStart=i,s.selectionEnd=Math.min(c,s.value.length);else{var d=s.ownerDocument||document,p=d&&d.defaultView||window;if(p.getSelection){var g=p.getSelection(),S=s.textContent.length,y=Math.min(u.start,S),x=u.end===void 0?y:Math.min(u.end,S);!g.extend&&y>x&&(n=x,x=y,y=n);var f=hg(s,y),m=hg(s,x);if(f&&m&&(g.rangeCount!==1||g.anchorNode!==f.node||g.anchorOffset!==f.offset||g.focusNode!==m.node||g.focusOffset!==m.offset)){var h=d.createRange();h.setStart(f.node,f.offset),g.removeAllRanges(),y>x?(g.addRange(h),g.extend(m.node,m.offset)):(h.setEnd(m.node,m.offset),g.addRange(h))}}}}for(d=[],g=s;g=g.parentNode;)g.nodeType===1&&d.push({element:g,left:g.scrollLeft,top:g.scrollTop});for(typeof s.focus=="function"&&s.focus(),s=0;s<d.length;s++){var b=d[s];b.element.scrollLeft=b.left,b.element.scrollTop=b.top}}Ci=!!If,wf=If=null}finally{ye=r,ve.p=o,X.T=a}}e.current=t,st=2}}function Pk(){if(st===2){st=0;var e=Vo,t=Ml,a=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||a){a=X.T,X.T=null;var o=ve.p;ve.p=2;var r=ye;ye|=4;try{fk(e,t.alternate,t)}finally{ye=r,ve.p=o,X.T=a}}st=3}}function Uk(){if(st===4||st===3){st=0,kL();var e=Vo,t=Ml,a=mo,o=Ik;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?st=5:(st=0,Ml=Vo=null,Nk(e,e.pendingLanes));var r=e.pendingLanes;if(r===0&&(Go=null),qf(a),t=t.stateNode,na&&typeof na.onCommitFiberRoot=="function")try{na.onCommitFiberRoot(cs,t,void 0,(t.current.flags&128)===128)}catch{}if(o!==null){t=X.T,r=ve.p,ve.p=2,X.T=null;try{for(var l=e.onRecoverableError,n=0;n<o.length;n++){var s=o[n];l(s.value,{componentStack:s.stack})}}finally{X.T=t,ve.p=r}}(mo&3)!==0&&zi(),Wa(e),r=e.pendingLanes,(a&261930)!==0&&(r&42)!==0?e===Sf?Qn++:(Qn=0,Sf=e):Qn=0,vs(0,!1)}}function Nk(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,hs(t)))}function zi(){return Bk(),Pk(),Uk(),qk()}function qk(){if(st!==5)return!1;var e=Vo,t=bf;bf=0;var a=qf(mo),o=X.T,r=ve.p;try{ve.p=32>a?32:a,X.T=null,a=xf,xf=null;var l=Vo,n=mo;if(st=0,Ml=Vo=null,mo=0,(ye&6)!==0)throw Error(R(331));var s=ye;if(ye|=4,Sk(l.current),kk(l,l.current,n,a),ye=s,vs(0,!1),na&&typeof na.onPostCommitFiberRoot=="function")try{na.onPostCommitFiberRoot(cs,l)}catch{}return!0}finally{ve.p=r,X.T=o,Nk(e,t)}}function Wg(e,t,a){t=ka(a,t),t=hf(e.stateNode,t,2),e=Fo(e,t,2),e!==null&&(fs(e,2),Wa(e))}function Se(e,t,a){if(e.tag===3)Wg(e,e,a);else for(;t!==null;){if(t.tag===3){Wg(t,e,a);break}else if(t.tag===1){var o=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof o.componentDidCatch=="function"&&(Go===null||!Go.has(o))){e=ka(a,e),a=$v(2),o=Fo(t,a,2),o!==null&&(ek(a,o,t,e),fs(o,2),Wa(o));break}}t=t.return}}function Md(e,t,a){var o=e.pingCache;if(o===null){o=e.pingCache=new jC;var r=new Set;o.set(t,r)}else r=o.get(t),r===void 0&&(r=new Set,o.set(t,r));r.has(a)||(km=!0,r.add(a),e=KC.bind(null,e,t,a),t.then(e,e))}function KC(e,t,a){var o=e.pingCache;o!==null&&o.delete(t),e.pingedLanes|=e.suspendedLanes&a,e.warmLanes&=~a,Te===e&&(ue&a)===a&&(Qe===4||Qe===3&&(ue&62914560)===ue&&300>la()-Ni?(ye&2)===0&&Ol(e,0):bm|=a,Dl===ue&&(Dl=0)),Wa(e)}function _k(e,t){t===0&&(t=Ey()),e=Mr(e,t),e!==null&&(fs(e,t),Wa(e))}function ZC(e){var t=e.memoizedState,a=0;t!==null&&(a=t.retryLane),_k(e,a)}function JC(e,t){var a=0;switch(e.tag){case 31:case 13:var o=e.stateNode,r=e.memoizedState;r!==null&&(a=r.retryLane);break;case 19:o=e.stateNode;break;case 22:o=e.stateNode._retryCache;break;default:throw Error(R(314))}o!==null&&o.delete(t),_k(e,a)}function $C(e,t){return Uf(e,t)}var yi=null,ll=null,Lf=!1,vi=!1,Od=!1,qo=0;function Wa(e){e!==ll&&e.next===null&&(ll===null?yi=ll=e:ll=ll.next=e),vi=!0,Lf||(Lf=!0,tI())}function vs(e,t){if(!Od&&vi){Od=!0;do for(var a=!1,o=yi;o!==null;){if(!t)if(e!==0){var r=o.pendingLanes;if(r===0)var l=0;else{var n=o.suspendedLanes,s=o.pingedLanes;l=(1<<31-sa(42|e)+1)-1,l&=r&~(n&~s),l=l&201326741?l&201326741|1:l?l|2:0}l!==0&&(a=!0,Yg(o,l))}else l=ue,l=wi(o,o===Te?l:0,o.cancelPendingCommit!==null||o.timeoutHandle!==-1),(l&3)===0||ds(o,l)||(a=!0,Yg(o,l));o=o.next}while(a);Od=!1}}function eI(){zk()}function zk(){vi=Lf=!1;var e=0;qo!==0&&iI()&&(e=qo);for(var t=la(),a=null,o=yi;o!==null;){var r=o.next,l=Hk(o,t);l===0?(o.next=null,a===null?yi=r:a.next=r,r===null&&(ll=a)):(a=o,(e!==0||(l&3)!==0)&&(vi=!0)),o=r}st!==0&&st!==5||vs(e,!1),qo!==0&&(qo=0)}function Hk(e,t){for(var a=e.suspendedLanes,o=e.pingedLanes,r=e.expirationTimes,l=e.pendingLanes&-62914561;0<l;){var n=31-sa(l),s=1<<n,u=r[n];u===-1?((s&a)===0||(s&o)!==0)&&(r[n]=RL(s,t)):u<=t&&(e.expiredLanes|=s),l&=~s}if(t=Te,a=ue,a=wi(e,e===t?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o=e.callbackNode,a===0||e===t&&(xe===2||xe===9)||e.cancelPendingCommit!==null)return o!==null&&o!==null&&ud(o),e.callbackNode=null,e.callbackPriority=0;if((a&3)===0||ds(e,a)){if(t=a&-a,t===e.callbackPriority)return t;switch(o!==null&&ud(o),qf(a)){case 2:case 8:a=Ay;break;case 32:a=ei;break;case 268435456:a=Ty;break;default:a=ei}return o=Fk.bind(null,e),a=Uf(a,o),e.callbackPriority=t,e.callbackNode=a,t}return o!==null&&o!==null&&ud(o),e.callbackPriority=2,e.callbackNode=null,2}function Fk(e,t){if(st!==0&&st!==5)return e.callbackNode=null,e.callbackPriority=0,null;var a=e.callbackNode;if(zi()&&e.callbackNode!==a)return null;var o=ue;return o=wi(e,e===Te?o:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o===0?null:(Rk(e,o,t),Hk(e,la()),e.callbackNode!=null&&e.callbackNode===a?Fk.bind(null,e):null)}function Yg(e,t){if(zi())return null;Rk(e,t,!0)}function tI(){dI(function(){(ye&6)!==0?Uf(Ry,eI):zk()})}function Sm(){if(qo===0){var e=Al;e===0&&(e=ku,ku<<=1,(ku&261888)===0&&(ku=256)),qo=e}return qo}function Kg(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:Nu(""+e)}function Zg(e,t){var a=t.ownerDocument.createElement("input");return a.name=t.name,a.value=t.value,e.id&&a.setAttribute("form",e.id),t.parentNode.insertBefore(a,t),e=new FormData(e),a.parentNode.removeChild(a),e}function aI(e,t,a,o,r){if(t==="submit"&&a&&a.stateNode===r){var l=Kg((r[Wt]||null).action),n=o.submitter;n&&(t=(t=n[Wt]||null)?Kg(t.formAction):n.getAttribute("formAction"),t!==null&&(l=t,n=null));var s=new Ri("action","action",null,o,r);e.push({event:s,listeners:[{instance:null,listener:function(){if(o.defaultPrevented){if(qo!==0){var u=n?Zg(r,n):new FormData(r);mf(a,{pending:!0,data:u,method:r.method,action:l},null,u)}}else typeof l=="function"&&(s.preventDefault(),u=n?Zg(r,n):new FormData(r),mf(a,{pending:!0,data:u,method:r.method,action:l},l,u))},currentTarget:r}]})}}for(Du=0;Du<ef.length;Du++)Mu=ef[Du],Jg=Mu.toLowerCase(),$g=Mu[0].toUpperCase()+Mu.slice(1),Ma(Jg,"on"+$g);var Mu,Jg,$g,Du;Ma(ev,"onAnimationEnd");Ma(tv,"onAnimationIteration");Ma(av,"onAnimationStart");Ma("dblclick","onDoubleClick");Ma("focusin","onFocus");Ma("focusout","onBlur");Ma(bC,"onTransitionRun");Ma(xC,"onTransitionStart");Ma(SC,"onTransitionCancel");Ma(ov,"onTransitionEnd");wl("onMouseEnter",["mouseout","mouseover"]);wl("onMouseLeave",["mouseout","mouseover"]);wl("onPointerEnter",["pointerout","pointerover"]);wl("onPointerLeave",["pointerout","pointerover"]);Tr("onChange","change click focusin focusout input keydown keyup selectionchange".split(" "));Tr("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" "));Tr("onBeforeInput",["compositionend","keypress","textInput","paste"]);Tr("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" "));Tr("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" "));Tr("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var rs="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),oI=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(rs));function Gk(e,t){t=(t&4)!==0;for(var a=0;a<e.length;a++){var o=e[a],r=o.event;o=o.listeners;e:{var l=void 0;if(t)for(var n=o.length-1;0<=n;n--){var s=o[n],u=s.instance,i=s.currentTarget;if(s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(c){ai(c)}r.currentTarget=null,l=u}else for(n=0;n<o.length;n++){if(s=o[n],u=s.instance,i=s.currentTarget,s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(c){ai(c)}r.currentTarget=null,l=u}}}}function re(e,t){var a=t[Xd];a===void 0&&(a=t[Xd]=new Set);var o=e+"__bubble";a.has(o)||(Vk(t,e,2,!1),a.add(o))}function Bd(e,t,a){var o=0;t&&(o|=4),Vk(a,e,o,t)}var Ou="_reactListening"+Math.random().toString(36).slice(2);function Lm(e){if(!e[Ou]){e[Ou]=!0,Py.forEach(function(a){a!=="selectionchange"&&(oI.has(a)||Bd(a,!1,e),Bd(a,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[Ou]||(t[Ou]=!0,Bd("selectionchange",!1,t))}}function Vk(e,t,a,o){switch(ob(t)){case 2:var r=DI;break;case 8:r=MI;break;default:r=Rm}a=r.bind(null,t,a,e),r=void 0,!Zd||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(r=!0),o?r!==void 0?e.addEventListener(t,a,{capture:!0,passive:r}):e.addEventListener(t,a,!0):r!==void 0?e.addEventListener(t,a,{passive:r}):e.addEventListener(t,a,!1)}function Pd(e,t,a,o,r){var l=o;if((t&1)===0&&(t&2)===0&&o!==null)e:for(;;){if(o===null)return;var n=o.tag;if(n===3||n===4){var s=o.stateNode.containerInfo;if(s===r)break;if(n===4)for(n=o.return;n!==null;){var u=n.tag;if((u===3||u===4)&&n.stateNode.containerInfo===r)return;n=n.return}for(;s!==null;){if(n=ul(s),n===null)return;if(u=n.tag,u===5||u===6||u===26||u===27){o=l=n;continue e}s=s.parentNode}}o=o.return}Gy(function(){var i=l,c=Hf(a),d=[];e:{var p=rv.get(e);if(p!==void 0){var g=Ri,S=e;switch(e){case"keypress":if(_u(a)===0)break e;case"keydown":case"keyup":g=JL;break;case"focusin":S="focus",g=md;break;case"focusout":S="blur",g=md;break;case"beforeblur":case"afterblur":g=md;break;case"click":if(a.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":g=ng;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":g=zL;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":g=tC;break;case ev:case tv:case av:g=GL;break;case ov:g=oC;break;case"scroll":case"scrollend":g=qL;break;case"wheel":g=lC;break;case"copy":case"cut":case"paste":g=jL;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":g=ug;break;case"toggle":case"beforetoggle":g=sC}var y=(t&4)!==0,x=!y&&(e==="scroll"||e==="scrollend"),f=y?p!==null?p+"Capture":null:p;y=[];for(var m=i,h;m!==null;){var b=m;if(h=b.stateNode,b=b.tag,b!==5&&b!==26&&b!==27||h===null||f===null||(b=Kn(m,f),b!=null&&y.push(ls(m,b,h))),x)break;m=m.return}0<y.length&&(p=new g(p,S,null,a,c),d.push({event:p,listeners:y}))}}if((t&7)===0){e:{if(p=e==="mouseover"||e==="pointerover",g=e==="mouseout"||e==="pointerout",p&&a!==Kd&&(S=a.relatedTarget||a.fromElement)&&(ul(S)||S[Ul]))break e;if((g||p)&&(p=c.window===c?c:(p=c.ownerDocument)?p.defaultView||p.parentWindow:window,g?(S=a.relatedTarget||a.toElement,g=i,S=S?ul(S):null,S!==null&&(x=is(S),y=S.tag,S!==x||y!==5&&y!==27&&y!==6)&&(S=null)):(g=null,S=i),g!==S)){if(y=ng,b="onMouseLeave",f="onMouseEnter",m="mouse",(e==="pointerout"||e==="pointerover")&&(y=ug,b="onPointerLeave",f="onPointerEnter",m="pointer"),x=g==null?p:On(g),h=S==null?p:On(S),p=new y(b,m+"leave",g,a,c),p.target=x,p.relatedTarget=h,b=null,ul(c)===i&&(y=new y(f,m+"enter",S,a,c),y.target=h,y.relatedTarget=x,b=y),x=b,g&&S)t:{for(y=rI,f=g,m=S,h=0,b=f;b;b=y(b))h++;b=0;for(var k=m;k;k=y(k))b++;for(;0<h-b;)f=y(f),h--;for(;0<b-h;)m=y(m),b--;for(;h--;){if(f===m||m!==null&&f===m.alternate){y=f;break t}f=y(f),m=y(m)}y=null}else y=null;g!==null&&ey(d,p,g,y,!1),S!==null&&x!==null&&ey(d,x,S,y,!0)}}e:{if(p=i?On(i):window,g=p.nodeName&&p.nodeName.toLowerCase(),g==="select"||g==="input"&&p.type==="file")var w=fg;else if(dg(p))if(Yy)w=yC;else{w=hC;var L=pC}else g=p.nodeName,!g||g.toLowerCase()!=="input"||p.type!=="checkbox"&&p.type!=="radio"?i&&zf(i.elementType)&&(w=fg):w=gC;if(w&&(w=w(e,i))){Wy(d,w,a,c);break e}L&&L(e,p,i),e==="focusout"&&i&&p.type==="number"&&i.memoizedProps.value!=null&&Yd(p,"number",p.value)}switch(L=i?On(i):window,e){case"focusin":(dg(L)||L.contentEditable==="true")&&(dl=L,Jd=i,qn=null);break;case"focusout":qn=Jd=dl=null;break;case"mousedown":$d=!0;break;case"contextmenu":case"mouseup":case"dragend":$d=!1,gg(d,a,c);break;case"selectionchange":if(kC)break;case"keydown":case"keyup":gg(d,a,c)}var I;if(Vf)e:{switch(e){case"compositionstart":var M="onCompositionStart";break e;case"compositionend":M="onCompositionEnd";break e;case"compositionupdate":M="onCompositionUpdate";break e}M=void 0}else cl?Xy(e,a)&&(M="onCompositionEnd"):e==="keydown"&&a.keyCode===229&&(M="onCompositionStart");M&&(jy&&a.locale!=="ko"&&(cl||M!=="onCompositionStart"?M==="onCompositionEnd"&&cl&&(I=Vy()):(Po=c,Ff="value"in Po?Po.value:Po.textContent,cl=!0)),L=ki(i,M),0<L.length&&(M=new sg(M,e,null,a,c),d.push({event:M,listeners:L}),I?M.data=I:(I=Qy(a),I!==null&&(M.data=I)))),(I=iC?cC(e,a):dC(e,a))&&(M=ki(i,"onBeforeInput"),0<M.length&&(L=new sg("onBeforeInput","beforeinput",null,a,c),d.push({event:L,listeners:M}),L.data=I)),aI(d,e,i,a,c)}Gk(d,t)})}function ls(e,t,a){return{instance:e,listener:t,currentTarget:a}}function ki(e,t){for(var a=t+"Capture",o=[];e!==null;){var r=e,l=r.stateNode;if(r=r.tag,r!==5&&r!==26&&r!==27||l===null||(r=Kn(e,a),r!=null&&o.unshift(ls(e,r,l)),r=Kn(e,t),r!=null&&o.push(ls(e,r,l))),e.tag===3)return o;e=e.return}return[]}function rI(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function ey(e,t,a,o,r){for(var l=t._reactName,n=[];a!==null&&a!==o;){var s=a,u=s.alternate,i=s.stateNode;if(s=s.tag,u!==null&&u===o)break;s!==5&&s!==26&&s!==27||i===null||(u=i,r?(i=Kn(a,l),i!=null&&n.unshift(ls(a,i,u))):r||(i=Kn(a,l),i!=null&&n.push(ls(a,i,u)))),a=a.return}n.length!==0&&e.push({event:t,listeners:n})}var lI=/\r\n?/g,nI=/\u0000|\uFFFD/g;function ty(e){return(typeof e=="string"?e:""+e).replace(lI,`
`).replace(nI,"")}function jk(e,t){return t=ty(t),ty(e)===t}function Le(e,t,a,o,r,l){switch(a){case"children":typeof o=="string"?t==="body"||t==="textarea"&&o===""||Rl(e,o):(typeof o=="number"||typeof o=="bigint")&&t!=="body"&&Rl(e,""+o);break;case"className":Su(e,"class",o);break;case"tabIndex":Su(e,"tabindex",o);break;case"dir":case"role":case"viewBox":case"width":case"height":Su(e,a,o);break;case"style":Fy(e,o,l);break;case"data":if(t!=="object"){Su(e,"data",o);break}case"src":case"href":if(o===""&&(t!=="a"||a!=="href")){e.removeAttribute(a);break}if(o==null||typeof o=="function"||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=Nu(""+o),e.setAttribute(a,o);break;case"action":case"formAction":if(typeof o=="function"){e.setAttribute(a,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof l=="function"&&(a==="formAction"?(t!=="input"&&Le(e,t,"name",r.name,r,null),Le(e,t,"formEncType",r.formEncType,r,null),Le(e,t,"formMethod",r.formMethod,r,null),Le(e,t,"formTarget",r.formTarget,r,null)):(Le(e,t,"encType",r.encType,r,null),Le(e,t,"method",r.method,r,null),Le(e,t,"target",r.target,r,null)));if(o==null||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=Nu(""+o),e.setAttribute(a,o);break;case"onClick":o!=null&&(e.onclick=uo);break;case"onScroll":o!=null&&re("scroll",e);break;case"onScrollEnd":o!=null&&re("scrollend",e);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(R(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(R(60));e.innerHTML=a}}break;case"multiple":e.multiple=o&&typeof o!="function"&&typeof o!="symbol";break;case"muted":e.muted=o&&typeof o!="function"&&typeof o!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(o==null||typeof o=="function"||typeof o=="boolean"||typeof o=="symbol"){e.removeAttribute("xlink:href");break}a=Nu(""+o),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",a);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""+o):e.removeAttribute(a);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":o&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""):e.removeAttribute(a);break;case"capture":case"download":o===!0?e.setAttribute(a,""):o!==!1&&o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,o):e.removeAttribute(a);break;case"cols":case"rows":case"size":case"span":o!=null&&typeof o!="function"&&typeof o!="symbol"&&!isNaN(o)&&1<=o?e.setAttribute(a,o):e.removeAttribute(a);break;case"rowSpan":case"start":o==null||typeof o=="function"||typeof o=="symbol"||isNaN(o)?e.removeAttribute(a):e.setAttribute(a,o);break;case"popover":re("beforetoggle",e),re("toggle",e),Uu(e,"popover",o);break;case"xlinkActuate":eo(e,"http://www.w3.org/1999/xlink","xlink:actuate",o);break;case"xlinkArcrole":eo(e,"http://www.w3.org/1999/xlink","xlink:arcrole",o);break;case"xlinkRole":eo(e,"http://www.w3.org/1999/xlink","xlink:role",o);break;case"xlinkShow":eo(e,"http://www.w3.org/1999/xlink","xlink:show",o);break;case"xlinkTitle":eo(e,"http://www.w3.org/1999/xlink","xlink:title",o);break;case"xlinkType":eo(e,"http://www.w3.org/1999/xlink","xlink:type",o);break;case"xmlBase":eo(e,"http://www.w3.org/XML/1998/namespace","xml:base",o);break;case"xmlLang":eo(e,"http://www.w3.org/XML/1998/namespace","xml:lang",o);break;case"xmlSpace":eo(e,"http://www.w3.org/XML/1998/namespace","xml:space",o);break;case"is":Uu(e,"is",o);break;case"innerText":case"textContent":break;default:(!(2<a.length)||a[0]!=="o"&&a[0]!=="O"||a[1]!=="n"&&a[1]!=="N")&&(a=UL.get(a)||a,Uu(e,a,o))}}function Cf(e,t,a,o,r,l){switch(a){case"style":Fy(e,o,l);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(R(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(R(60));e.innerHTML=a}}break;case"children":typeof o=="string"?Rl(e,o):(typeof o=="number"||typeof o=="bigint")&&Rl(e,""+o);break;case"onScroll":o!=null&&re("scroll",e);break;case"onScrollEnd":o!=null&&re("scrollend",e);break;case"onClick":o!=null&&(e.onclick=uo);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!Uy.hasOwnProperty(a))e:{if(a[0]==="o"&&a[1]==="n"&&(r=a.endsWith("Capture"),t=a.slice(2,r?a.length-7:void 0),l=e[Wt]||null,l=l!=null?l[a]:null,typeof l=="function"&&e.removeEventListener(t,l,r),typeof o=="function")){typeof l!="function"&&l!==null&&(a in e?e[a]=null:e.hasAttribute(a)&&e.removeAttribute(a)),e.addEventListener(t,o,r);break e}a in e?e[a]=o:o===!0?e.setAttribute(a,""):Uu(e,a,o)}}}function Ct(e,t,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":re("error",e),re("load",e);var o=!1,r=!1,l;for(l in a)if(a.hasOwnProperty(l)){var n=a[l];if(n!=null)switch(l){case"src":o=!0;break;case"srcSet":r=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(R(137,t));default:Le(e,t,l,n,a,null)}}r&&Le(e,t,"srcSet",a.srcSet,a,null),o&&Le(e,t,"src",a.src,a,null);return;case"input":re("invalid",e);var s=l=n=r=null,u=null,i=null;for(o in a)if(a.hasOwnProperty(o)){var c=a[o];if(c!=null)switch(o){case"name":r=c;break;case"type":n=c;break;case"checked":u=c;break;case"defaultChecked":i=c;break;case"value":l=c;break;case"defaultValue":s=c;break;case"children":case"dangerouslySetInnerHTML":if(c!=null)throw Error(R(137,t));break;default:Le(e,t,o,c,a,null)}}_y(e,l,s,u,i,n,r,!1);return;case"select":re("invalid",e),o=n=l=null;for(r in a)if(a.hasOwnProperty(r)&&(s=a[r],s!=null))switch(r){case"value":l=s;break;case"defaultValue":n=s;break;case"multiple":o=s;default:Le(e,t,r,s,a,null)}t=l,a=n,e.multiple=!!o,t!=null?kl(e,!!o,t,!1):a!=null&&kl(e,!!o,a,!0);return;case"textarea":re("invalid",e),l=r=o=null;for(n in a)if(a.hasOwnProperty(n)&&(s=a[n],s!=null))switch(n){case"value":o=s;break;case"defaultValue":r=s;break;case"children":l=s;break;case"dangerouslySetInnerHTML":if(s!=null)throw Error(R(91));break;default:Le(e,t,n,s,a,null)}Hy(e,o,r,l);return;case"option":for(u in a)if(a.hasOwnProperty(u)&&(o=a[u],o!=null))switch(u){case"selected":e.selected=o&&typeof o!="function"&&typeof o!="symbol";break;default:Le(e,t,u,o,a,null)}return;case"dialog":re("beforetoggle",e),re("toggle",e),re("cancel",e),re("close",e);break;case"iframe":case"object":re("load",e);break;case"video":case"audio":for(o=0;o<rs.length;o++)re(rs[o],e);break;case"image":re("error",e),re("load",e);break;case"details":re("toggle",e);break;case"embed":case"source":case"link":re("error",e),re("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(i in a)if(a.hasOwnProperty(i)&&(o=a[i],o!=null))switch(i){case"children":case"dangerouslySetInnerHTML":throw Error(R(137,t));default:Le(e,t,i,o,a,null)}return;default:if(zf(t)){for(c in a)a.hasOwnProperty(c)&&(o=a[c],o!==void 0&&Cf(e,t,c,o,a,void 0));return}}for(s in a)a.hasOwnProperty(s)&&(o=a[s],o!=null&&Le(e,t,s,o,a,null))}function sI(e,t,a,o){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var r=null,l=null,n=null,s=null,u=null,i=null,c=null;for(g in a){var d=a[g];if(a.hasOwnProperty(g)&&d!=null)switch(g){case"checked":break;case"value":break;case"defaultValue":u=d;default:o.hasOwnProperty(g)||Le(e,t,g,null,o,d)}}for(var p in o){var g=o[p];if(d=a[p],o.hasOwnProperty(p)&&(g!=null||d!=null))switch(p){case"type":l=g;break;case"name":r=g;break;case"checked":i=g;break;case"defaultChecked":c=g;break;case"value":n=g;break;case"defaultValue":s=g;break;case"children":case"dangerouslySetInnerHTML":if(g!=null)throw Error(R(137,t));break;default:g!==d&&Le(e,t,p,g,o,d)}}Wd(e,n,s,u,i,c,l,r);return;case"select":g=n=s=p=null;for(l in a)if(u=a[l],a.hasOwnProperty(l)&&u!=null)switch(l){case"value":break;case"multiple":g=u;default:o.hasOwnProperty(l)||Le(e,t,l,null,o,u)}for(r in o)if(l=o[r],u=a[r],o.hasOwnProperty(r)&&(l!=null||u!=null))switch(r){case"value":p=l;break;case"defaultValue":s=l;break;case"multiple":n=l;default:l!==u&&Le(e,t,r,l,o,u)}t=s,a=n,o=g,p!=null?kl(e,!!a,p,!1):!!o!=!!a&&(t!=null?kl(e,!!a,t,!0):kl(e,!!a,a?[]:"",!1));return;case"textarea":g=p=null;for(s in a)if(r=a[s],a.hasOwnProperty(s)&&r!=null&&!o.hasOwnProperty(s))switch(s){case"value":break;case"children":break;default:Le(e,t,s,null,o,r)}for(n in o)if(r=o[n],l=a[n],o.hasOwnProperty(n)&&(r!=null||l!=null))switch(n){case"value":p=r;break;case"defaultValue":g=r;break;case"children":break;case"dangerouslySetInnerHTML":if(r!=null)throw Error(R(91));break;default:r!==l&&Le(e,t,n,r,o,l)}zy(e,p,g);return;case"option":for(var S in a)if(p=a[S],a.hasOwnProperty(S)&&p!=null&&!o.hasOwnProperty(S))switch(S){case"selected":e.selected=!1;break;default:Le(e,t,S,null,o,p)}for(u in o)if(p=o[u],g=a[u],o.hasOwnProperty(u)&&p!==g&&(p!=null||g!=null))switch(u){case"selected":e.selected=p&&typeof p!="function"&&typeof p!="symbol";break;default:Le(e,t,u,p,o,g)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var y in a)p=a[y],a.hasOwnProperty(y)&&p!=null&&!o.hasOwnProperty(y)&&Le(e,t,y,null,o,p);for(i in o)if(p=o[i],g=a[i],o.hasOwnProperty(i)&&p!==g&&(p!=null||g!=null))switch(i){case"children":case"dangerouslySetInnerHTML":if(p!=null)throw Error(R(137,t));break;default:Le(e,t,i,p,o,g)}return;default:if(zf(t)){for(var x in a)p=a[x],a.hasOwnProperty(x)&&p!==void 0&&!o.hasOwnProperty(x)&&Cf(e,t,x,void 0,o,p);for(c in o)p=o[c],g=a[c],!o.hasOwnProperty(c)||p===g||p===void 0&&g===void 0||Cf(e,t,c,p,o,g);return}}for(var f in a)p=a[f],a.hasOwnProperty(f)&&p!=null&&!o.hasOwnProperty(f)&&Le(e,t,f,null,o,p);for(d in o)p=o[d],g=a[d],!o.hasOwnProperty(d)||p===g||p==null&&g==null||Le(e,t,d,p,o,g)}function ay(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function uI(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,a=performance.getEntriesByType("resource"),o=0;o<a.length;o++){var r=a[o],l=r.transferSize,n=r.initiatorType,s=r.duration;if(l&&s&&ay(n)){for(n=0,s=r.responseEnd,o+=1;o<a.length;o++){var u=a[o],i=u.startTime;if(i>s)break;var c=u.transferSize,d=u.initiatorType;c&&ay(d)&&(u=u.responseEnd,n+=c*(u<s?1:(s-i)/(u-i)))}if(--o,t+=8*(l+n)/(r.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var If=null,wf=null;function bi(e){return e.nodeType===9?e:e.ownerDocument}function oy(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Xk(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Rf(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var Ud=null;function iI(){var e=window.event;return e&&e.type==="popstate"?e===Ud?!1:(Ud=e,!0):(Ud=null,!1)}var Qk=typeof setTimeout=="function"?setTimeout:void 0,cI=typeof clearTimeout=="function"?clearTimeout:void 0,ry=typeof Promise=="function"?Promise:void 0,dI=typeof queueMicrotask=="function"?queueMicrotask:typeof ry<"u"?function(e){return ry.resolve(null).then(e).catch(fI)}:Qk;function fI(e){setTimeout(function(){throw e})}function $o(e){return e==="head"}function ly(e,t){var a=t,o=0;do{var r=a.nextSibling;if(e.removeChild(a),r&&r.nodeType===8)if(a=r.data,a==="/$"||a==="/&"){if(o===0){e.removeChild(r),Pl(t);return}o--}else if(a==="$"||a==="$?"||a==="$~"||a==="$!"||a==="&")o++;else if(a==="html")Wn(e.ownerDocument.documentElement);else if(a==="head"){a=e.ownerDocument.head,Wn(a);for(var l=a.firstChild;l;){var n=l.nextSibling,s=l.nodeName;l[ms]||s==="SCRIPT"||s==="STYLE"||s==="LINK"&&l.rel.toLowerCase()==="stylesheet"||a.removeChild(l),l=n}}else a==="body"&&Wn(e.ownerDocument.body);a=r}while(a);Pl(t)}function ny(e,t){var a=e;e=0;do{var o=a.nextSibling;if(a.nodeType===1?t?(a._stashedDisplay=a.style.display,a.style.display="none"):(a.style.display=a._stashedDisplay||"",a.getAttribute("style")===""&&a.removeAttribute("style")):a.nodeType===3&&(t?(a._stashedText=a.nodeValue,a.nodeValue=""):a.nodeValue=a._stashedText||""),o&&o.nodeType===8)if(a=o.data,a==="/$"){if(e===0)break;e--}else a!=="$"&&a!=="$?"&&a!=="$~"&&a!=="$!"||e++;a=o}while(a)}function Af(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var a=t;switch(t=t.nextSibling,a.nodeName){case"HTML":case"HEAD":case"BODY":Af(a),_f(a);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(a.rel.toLowerCase()==="stylesheet")continue}e.removeChild(a)}}function mI(e,t,a,o){for(;e.nodeType===1;){var r=a;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!o&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(o){if(!e[ms])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(l=e.getAttribute("rel"),l==="stylesheet"&&e.hasAttribute("data-precedence"))break;if(l!==r.rel||e.getAttribute("href")!==(r.href==null||r.href===""?null:r.href)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin)||e.getAttribute("title")!==(r.title==null?null:r.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(l=e.getAttribute("src"),(l!==(r.src==null?null:r.src)||e.getAttribute("type")!==(r.type==null?null:r.type)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin))&&l&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var l=r.name==null?null:""+r.name;if(r.type==="hidden"&&e.getAttribute("name")===l)return e}else return e;if(e=Sa(e.nextSibling),e===null)break}return null}function pI(e,t,a){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!a||(e=Sa(e.nextSibling),e===null))return null;return e}function Wk(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Sa(e.nextSibling),e===null))return null;return e}function Tf(e){return e.data==="$?"||e.data==="$~"}function Ef(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function hI(e,t){var a=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||a.readyState!=="loading")t();else{var o=function(){t(),a.removeEventListener("DOMContentLoaded",o)};a.addEventListener("DOMContentLoaded",o),e._reactRetry=o}}function Sa(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var Df=null;function sy(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="/$"||a==="/&"){if(t===0)return Sa(e.nextSibling);t--}else a!=="$"&&a!=="$!"&&a!=="$?"&&a!=="$~"&&a!=="&"||t++}e=e.nextSibling}return null}function uy(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="$"||a==="$!"||a==="$?"||a==="$~"||a==="&"){if(t===0)return e;t--}else a!=="/$"&&a!=="/&"||t++}e=e.previousSibling}return null}function Yk(e,t,a){switch(t=bi(a),e){case"html":if(e=t.documentElement,!e)throw Error(R(452));return e;case"head":if(e=t.head,!e)throw Error(R(453));return e;case"body":if(e=t.body,!e)throw Error(R(454));return e;default:throw Error(R(451))}}function Wn(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);_f(e)}var La=new Map,iy=new Set;function xi(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var ko=ve.d;ve.d={f:gI,r:yI,D:vI,C:kI,L:bI,m:xI,X:LI,S:SI,M:CI};function gI(){var e=ko.f(),t=qi();return e||t}function yI(e){var t=Nl(e);t!==null&&t.tag===5&&t.type==="form"?Fv(t):ko.r(e)}var Hl=typeof document>"u"?null:document;function Kk(e,t,a){var o=Hl;if(o&&typeof t=="string"&&t){var r=va(t);r='link[rel="'+e+'"][href="'+r+'"]',typeof a=="string"&&(r+='[crossorigin="'+a+'"]'),iy.has(r)||(iy.add(r),e={rel:e,crossOrigin:a,href:t},o.querySelector(r)===null&&(t=o.createElement("link"),Ct(t,"link",e),gt(t),o.head.appendChild(t)))}}function vI(e){ko.D(e),Kk("dns-prefetch",e,null)}function kI(e,t){ko.C(e,t),Kk("preconnect",e,t)}function bI(e,t,a){ko.L(e,t,a);var o=Hl;if(o&&e&&t){var r='link[rel="preload"][as="'+va(t)+'"]';t==="image"&&a&&a.imageSrcSet?(r+='[imagesrcset="'+va(a.imageSrcSet)+'"]',typeof a.imageSizes=="string"&&(r+='[imagesizes="'+va(a.imageSizes)+'"]')):r+='[href="'+va(e)+'"]';var l=r;switch(t){case"style":l=Bl(e);break;case"script":l=Fl(e)}La.has(l)||(e=qe({rel:"preload",href:t==="image"&&a&&a.imageSrcSet?void 0:e,as:t},a),La.set(l,e),o.querySelector(r)!==null||t==="style"&&o.querySelector(ks(l))||t==="script"&&o.querySelector(bs(l))||(t=o.createElement("link"),Ct(t,"link",e),gt(t),o.head.appendChild(t)))}}function xI(e,t){ko.m(e,t);var a=Hl;if(a&&e){var o=t&&typeof t.as=="string"?t.as:"script",r='link[rel="modulepreload"][as="'+va(o)+'"][href="'+va(e)+'"]',l=r;switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":l=Fl(e)}if(!La.has(l)&&(e=qe({rel:"modulepreload",href:e},t),La.set(l,e),a.querySelector(r)===null)){switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(a.querySelector(bs(l)))return}o=a.createElement("link"),Ct(o,"link",e),gt(o),a.head.appendChild(o)}}}function SI(e,t,a){ko.S(e,t,a);var o=Hl;if(o&&e){var r=vl(o).hoistableStyles,l=Bl(e);t=t||"default";var n=r.get(l);if(!n){var s={loading:0,preload:null};if(n=o.querySelector(ks(l)))s.loading=5;else{e=qe({rel:"stylesheet",href:e,"data-precedence":t},a),(a=La.get(l))&&Cm(e,a);var u=n=o.createElement("link");gt(u),Ct(u,"link",e),u._p=new Promise(function(i,c){u.onload=i,u.onerror=c}),u.addEventListener("load",function(){s.loading|=1}),u.addEventListener("error",function(){s.loading|=2}),s.loading|=4,Qu(n,t,o)}n={type:"stylesheet",instance:n,count:1,state:s},r.set(l,n)}}}function LI(e,t){ko.X(e,t);var a=Hl;if(a&&e){var o=vl(a).hoistableScripts,r=Fl(e),l=o.get(r);l||(l=a.querySelector(bs(r)),l||(e=qe({src:e,async:!0},t),(t=La.get(r))&&Im(e,t),l=a.createElement("script"),gt(l),Ct(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function CI(e,t){ko.M(e,t);var a=Hl;if(a&&e){var o=vl(a).hoistableScripts,r=Fl(e),l=o.get(r);l||(l=a.querySelector(bs(r)),l||(e=qe({src:e,async:!0,type:"module"},t),(t=La.get(r))&&Im(e,t),l=a.createElement("script"),gt(l),Ct(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function cy(e,t,a,o){var r=(r=_o.current)?xi(r):null;if(!r)throw Error(R(446));switch(e){case"meta":case"title":return null;case"style":return typeof a.precedence=="string"&&typeof a.href=="string"?(t=Bl(a.href),a=vl(r).hoistableStyles,o=a.get(t),o||(o={type:"style",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};case"link":if(a.rel==="stylesheet"&&typeof a.href=="string"&&typeof a.precedence=="string"){e=Bl(a.href);var l=vl(r).hoistableStyles,n=l.get(e);if(n||(r=r.ownerDocument||r,n={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},l.set(e,n),(l=r.querySelector(ks(e)))&&!l._p&&(n.instance=l,n.state.loading=5),La.has(e)||(a={rel:"preload",as:"style",href:a.href,crossOrigin:a.crossOrigin,integrity:a.integrity,media:a.media,hrefLang:a.hrefLang,referrerPolicy:a.referrerPolicy},La.set(e,a),l||II(r,e,a,n.state))),t&&o===null)throw Error(R(528,""));return n}if(t&&o!==null)throw Error(R(529,""));return null;case"script":return t=a.async,a=a.src,typeof a=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=Fl(a),a=vl(r).hoistableScripts,o=a.get(t),o||(o={type:"script",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};default:throw Error(R(444,e))}}function Bl(e){return'href="'+va(e)+'"'}function ks(e){return'link[rel="stylesheet"]['+e+"]"}function Zk(e){return qe({},e,{"data-precedence":e.precedence,precedence:null})}function II(e,t,a,o){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?o.loading=1:(t=e.createElement("link"),o.preload=t,t.addEventListener("load",function(){return o.loading|=1}),t.addEventListener("error",function(){return o.loading|=2}),Ct(t,"link",a),gt(t),e.head.appendChild(t))}function Fl(e){return'[src="'+va(e)+'"]'}function bs(e){return"script[async]"+e}function dy(e,t,a){if(t.count++,t.instance===null)switch(t.type){case"style":var o=e.querySelector('style[data-href~="'+va(a.href)+'"]');if(o)return t.instance=o,gt(o),o;var r=qe({},a,{"data-href":a.href,"data-precedence":a.precedence,href:null,precedence:null});return o=(e.ownerDocument||e).createElement("style"),gt(o),Ct(o,"style",r),Qu(o,a.precedence,e),t.instance=o;case"stylesheet":r=Bl(a.href);var l=e.querySelector(ks(r));if(l)return t.state.loading|=4,t.instance=l,gt(l),l;o=Zk(a),(r=La.get(r))&&Cm(o,r),l=(e.ownerDocument||e).createElement("link"),gt(l);var n=l;return n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Ct(l,"link",o),t.state.loading|=4,Qu(l,a.precedence,e),t.instance=l;case"script":return l=Fl(a.src),(r=e.querySelector(bs(l)))?(t.instance=r,gt(r),r):(o=a,(r=La.get(l))&&(o=qe({},a),Im(o,r)),e=e.ownerDocument||e,r=e.createElement("script"),gt(r),Ct(r,"link",o),e.head.appendChild(r),t.instance=r);case"void":return null;default:throw Error(R(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(o=t.instance,t.state.loading|=4,Qu(o,a.precedence,e));return t.instance}function Qu(e,t,a){for(var o=a.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),r=o.length?o[o.length-1]:null,l=r,n=0;n<o.length;n++){var s=o[n];if(s.dataset.precedence===t)l=s;else if(l!==r)break}l?l.parentNode.insertBefore(e,l.nextSibling):(t=a.nodeType===9?a.head:a,t.insertBefore(e,t.firstChild))}function Cm(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function Im(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var Wu=null;function fy(e,t,a){if(Wu===null){var o=new Map,r=Wu=new Map;r.set(a,o)}else r=Wu,o=r.get(a),o||(o=new Map,r.set(a,o));if(o.has(e))return o;for(o.set(e,null),a=a.getElementsByTagName(e),r=0;r<a.length;r++){var l=a[r];if(!(l[ms]||l[xt]||e==="link"&&l.getAttribute("rel")==="stylesheet")&&l.namespaceURI!=="http://www.w3.org/2000/svg"){var n=l.getAttribute(t)||"";n=e+n;var s=o.get(n);s?s.push(l):o.set(n,[l])}}return o}function my(e,t,a){e=e.ownerDocument||e,e.head.insertBefore(a,t==="title"?e.querySelector("head > title"):null)}function wI(e,t,a){if(a===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function Jk(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function RI(e,t,a,o){if(a.type==="stylesheet"&&(typeof o.media!="string"||matchMedia(o.media).matches!==!1)&&(a.state.loading&4)===0){if(a.instance===null){var r=Bl(o.href),l=t.querySelector(ks(r));if(l){t=l._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Si.bind(e),t.then(e,e)),a.state.loading|=4,a.instance=l,gt(l);return}l=t.ownerDocument||t,o=Zk(o),(r=La.get(r))&&Cm(o,r),l=l.createElement("link"),gt(l);var n=l;n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Ct(l,"link",o),a.instance=l}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(a,t),(t=a.state.preload)&&(a.state.loading&3)===0&&(e.count++,a=Si.bind(e),t.addEventListener("load",a),t.addEventListener("error",a))}}var Nd=0;function AI(e,t){return e.stylesheets&&e.count===0&&Yu(e,e.stylesheets),0<e.count||0<e.imgCount?function(a){var o=setTimeout(function(){if(e.stylesheets&&Yu(e,e.stylesheets),e.unsuspend){var l=e.unsuspend;e.unsuspend=null,l()}},6e4+t);0<e.imgBytes&&Nd===0&&(Nd=62500*uI());var r=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&Yu(e,e.stylesheets),e.unsuspend)){var l=e.unsuspend;e.unsuspend=null,l()}},(e.imgBytes>Nd?50:800)+t);return e.unsuspend=a,function(){e.unsuspend=null,clearTimeout(o),clearTimeout(r)}}:null}function Si(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)Yu(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Li=null;function Yu(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Li=new Map,t.forEach(TI,e),Li=null,Si.call(e))}function TI(e,t){if(!(t.state.loading&4)){var a=Li.get(e);if(a)var o=a.get(null);else{a=new Map,Li.set(e,a);for(var r=e.querySelectorAll("link[data-precedence],style[data-precedence]"),l=0;l<r.length;l++){var n=r[l];(n.nodeName==="LINK"||n.getAttribute("media")!=="not all")&&(a.set(n.dataset.precedence,n),o=n)}o&&a.set(null,o)}r=t.instance,n=r.getAttribute("data-precedence"),l=a.get(n)||o,l===o&&a.set(null,r),a.set(n,r),this.count++,o=Si.bind(this),r.addEventListener("load",o),r.addEventListener("error",o),l?l.parentNode.insertBefore(r,l.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(r,e.firstChild)),t.state.loading|=4}}var ns={$$typeof:so,Provider:null,Consumer:null,_currentValue:kr,_currentValue2:kr,_threadCount:0};function EI(e,t,a,o,r,l,n,s,u){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=id(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=id(0),this.hiddenUpdates=id(null),this.identifierPrefix=o,this.onUncaughtError=r,this.onCaughtError=l,this.onRecoverableError=n,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=u,this.incompleteTransitions=new Map}function $k(e,t,a,o,r,l,n,s,u,i,c,d){return e=new EI(e,t,a,n,u,i,c,d,s),t=1,l===!0&&(t|=24),l=oa(3,null,null,t),e.current=l,l.stateNode=e,t=Zf(),t.refCount++,e.pooledCache=t,t.refCount++,l.memoizedState={element:o,isDehydrated:a,cache:t},em(l),e}function eb(e){return e?(e=pl,e):pl}function tb(e,t,a,o,r,l){r=eb(r),o.context===null?o.context=r:o.pendingContext=r,o=Ho(t),o.payload={element:a},l=l===void 0?null:l,l!==null&&(o.callback=l),a=Fo(e,o,t),a!==null&&(Qt(a,e,t),zn(a,e,t))}function py(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var a=e.retryLane;e.retryLane=a!==0&&a<t?a:t}}function wm(e,t){py(e,t),(e=e.alternate)&&py(e,t)}function ab(e){if(e.tag===13||e.tag===31){var t=Mr(e,67108864);t!==null&&Qt(t,e,67108864),wm(e,67108864)}}function hy(e){if(e.tag===13||e.tag===31){var t=ua();t=Nf(t);var a=Mr(e,t);a!==null&&Qt(a,e,t),wm(e,t)}}var Ci=!0;function DI(e,t,a,o){var r=X.T;X.T=null;var l=ve.p;try{ve.p=2,Rm(e,t,a,o)}finally{ve.p=l,X.T=r}}function MI(e,t,a,o){var r=X.T;X.T=null;var l=ve.p;try{ve.p=8,Rm(e,t,a,o)}finally{ve.p=l,X.T=r}}function Rm(e,t,a,o){if(Ci){var r=Mf(o);if(r===null)Pd(e,t,o,Ii,a),gy(e,o);else if(BI(r,e,t,a,o))o.stopPropagation();else if(gy(e,o),t&4&&-1<OI.indexOf(e)){for(;r!==null;){var l=Nl(r);if(l!==null)switch(l.tag){case 3:if(l=l.stateNode,l.current.memoizedState.isDehydrated){var n=gr(l.pendingLanes);if(n!==0){var s=l;for(s.pendingLanes|=2,s.entangledLanes|=2;n;){var u=1<<31-sa(n);s.entanglements[1]|=u,n&=~u}Wa(l),(ye&6)===0&&(pi=la()+500,vs(0,!1))}}break;case 31:case 13:s=Mr(l,2),s!==null&&Qt(s,l,2),qi(),wm(l,2)}if(l=Mf(o),l===null&&Pd(e,t,o,Ii,a),l===r)break;r=l}r!==null&&o.stopPropagation()}else Pd(e,t,o,null,a)}}function Mf(e){return e=Hf(e),Am(e)}var Ii=null;function Am(e){if(Ii=null,e=ul(e),e!==null){var t=is(e);if(t===null)e=null;else{var a=t.tag;if(a===13){if(e=Sy(t),e!==null)return e;e=null}else if(a===31){if(e=Ly(t),e!==null)return e;e=null}else if(a===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Ii=e,null}function ob(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(bL()){case Ry:return 2;case Ay:return 8;case ei:case xL:return 32;case Ty:return 268435456;default:return 32}default:return 32}}var Of=!1,jo=null,Xo=null,Qo=null,ss=new Map,us=new Map,Oo=[],OI="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function gy(e,t){switch(e){case"focusin":case"focusout":jo=null;break;case"dragenter":case"dragleave":Xo=null;break;case"mouseover":case"mouseout":Qo=null;break;case"pointerover":case"pointerout":ss.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":us.delete(t.pointerId)}}function Tn(e,t,a,o,r,l){return e===null||e.nativeEvent!==l?(e={blockedOn:t,domEventName:a,eventSystemFlags:o,nativeEvent:l,targetContainers:[r]},t!==null&&(t=Nl(t),t!==null&&ab(t)),e):(e.eventSystemFlags|=o,t=e.targetContainers,r!==null&&t.indexOf(r)===-1&&t.push(r),e)}function BI(e,t,a,o,r){switch(t){case"focusin":return jo=Tn(jo,e,t,a,o,r),!0;case"dragenter":return Xo=Tn(Xo,e,t,a,o,r),!0;case"mouseover":return Qo=Tn(Qo,e,t,a,o,r),!0;case"pointerover":var l=r.pointerId;return ss.set(l,Tn(ss.get(l)||null,e,t,a,o,r)),!0;case"gotpointercapture":return l=r.pointerId,us.set(l,Tn(us.get(l)||null,e,t,a,o,r)),!0}return!1}function rb(e){var t=ul(e.target);if(t!==null){var a=is(t);if(a!==null){if(t=a.tag,t===13){if(t=Sy(a),t!==null){e.blockedOn=t,$h(e.priority,function(){hy(a)});return}}else if(t===31){if(t=Ly(a),t!==null){e.blockedOn=t,$h(e.priority,function(){hy(a)});return}}else if(t===3&&a.stateNode.current.memoizedState.isDehydrated){e.blockedOn=a.tag===3?a.stateNode.containerInfo:null;return}}}e.blockedOn=null}function Ku(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var a=Mf(e.nativeEvent);if(a===null){a=e.nativeEvent;var o=new a.constructor(a.type,a);Kd=o,a.target.dispatchEvent(o),Kd=null}else return t=Nl(a),t!==null&&ab(t),e.blockedOn=a,!1;t.shift()}return!0}function yy(e,t,a){Ku(e)&&a.delete(t)}function PI(){Of=!1,jo!==null&&Ku(jo)&&(jo=null),Xo!==null&&Ku(Xo)&&(Xo=null),Qo!==null&&Ku(Qo)&&(Qo=null),ss.forEach(yy),us.forEach(yy)}function Bu(e,t){e.blockedOn===t&&(e.blockedOn=null,Of||(Of=!0,ut.unstable_scheduleCallback(ut.unstable_NormalPriority,PI)))}var Pu=null;function vy(e){Pu!==e&&(Pu=e,ut.unstable_scheduleCallback(ut.unstable_NormalPriority,function(){Pu===e&&(Pu=null);for(var t=0;t<e.length;t+=3){var a=e[t],o=e[t+1],r=e[t+2];if(typeof o!="function"){if(Am(o||a)===null)continue;break}var l=Nl(a);l!==null&&(e.splice(t,3),t-=3,mf(l,{pending:!0,data:r,method:a.method,action:o},o,r))}}))}function Pl(e){function t(u){return Bu(u,e)}jo!==null&&Bu(jo,e),Xo!==null&&Bu(Xo,e),Qo!==null&&Bu(Qo,e),ss.forEach(t),us.forEach(t);for(var a=0;a<Oo.length;a++){var o=Oo[a];o.blockedOn===e&&(o.blockedOn=null)}for(;0<Oo.length&&(a=Oo[0],a.blockedOn===null);)rb(a),a.blockedOn===null&&Oo.shift();if(a=(e.ownerDocument||e).$$reactFormReplay,a!=null)for(o=0;o<a.length;o+=3){var r=a[o],l=a[o+1],n=r[Wt]||null;if(typeof l=="function")n||vy(a);else if(n){var s=null;if(l&&l.hasAttribute("formAction")){if(r=l,n=l[Wt]||null)s=n.formAction;else if(Am(r)!==null)continue}else s=n.action;typeof s=="function"?a[o+1]=s:(a.splice(o,3),o-=3),vy(a)}}}function lb(){function e(l){l.canIntercept&&l.info==="react-transition"&&l.intercept({handler:function(){return new Promise(function(n){return r=n})},focusReset:"manual",scroll:"manual"})}function t(){r!==null&&(r(),r=null),o||setTimeout(a,20)}function a(){if(!o&&!navigation.transition){var l=navigation.currentEntry;l&&l.url!=null&&navigation.navigate(l.url,{state:l.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var o=!1,r=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(a,100),function(){o=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),r!==null&&(r(),r=null)}}}function Tm(e){this._internalRoot=e}Hi.prototype.render=Tm.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(R(409));var a=t.current,o=ua();tb(a,o,e,t,null,null)};Hi.prototype.unmount=Tm.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;tb(e.current,2,null,e,null,null),qi(),t[Ul]=null}};function Hi(e){this._internalRoot=e}Hi.prototype.unstable_scheduleHydration=function(e){if(e){var t=By();e={blockedOn:null,target:e,priority:t};for(var a=0;a<Oo.length&&t!==0&&t<Oo[a].priority;a++);Oo.splice(a,0,e),a===0&&rb(e)}};var ky=by.version;if(ky!=="19.2.4")throw Error(R(527,ky,"19.2.4"));ve.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(R(188)):(e=Object.keys(e).join(","),Error(R(268,e)));return e=mL(t),e=e!==null?Cy(e):null,e=e===null?null:e.stateNode,e};var UI={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:X,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(En=__REACT_DEVTOOLS_GLOBAL_HOOK__,!En.isDisabled&&En.supportsFiber))try{cs=En.inject(UI),na=En}catch{}var En;Fi.createRoot=function(e,t){if(!xy(e))throw Error(R(299));var a=!1,o="",r=Kv,l=Zv,n=Jv;return t!=null&&(t.unstable_strictMode===!0&&(a=!0),t.identifierPrefix!==void 0&&(o=t.identifierPrefix),t.onUncaughtError!==void 0&&(r=t.onUncaughtError),t.onCaughtError!==void 0&&(l=t.onCaughtError),t.onRecoverableError!==void 0&&(n=t.onRecoverableError)),t=$k(e,1,!1,null,null,a,o,null,r,l,n,lb),e[Ul]=t.current,Lm(e),new Tm(t)};Fi.hydrateRoot=function(e,t,a){if(!xy(e))throw Error(R(299));var o=!1,r="",l=Kv,n=Zv,s=Jv,u=null;return a!=null&&(a.unstable_strictMode===!0&&(o=!0),a.identifierPrefix!==void 0&&(r=a.identifierPrefix),a.onUncaughtError!==void 0&&(l=a.onUncaughtError),a.onCaughtError!==void 0&&(n=a.onCaughtError),a.onRecoverableError!==void 0&&(s=a.onRecoverableError),a.formState!==void 0&&(u=a.formState)),t=$k(e,1,!0,t,a??null,o,r,u,l,n,s,lb),t.context=eb(null),a=t.current,o=ua(),o=Nf(o),r=Ho(o),r.callback=null,Fo(a,r,o),a=o,t.current.lanes=a,fs(t,a),Wa(t),e[Ul]=t.current,Lm(e),new Hi(t)};Fi.version="19.2.4"});var ib=Ha((D2,ub)=>{"use strict";function sb(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(sb)}catch(e){console.error(e)}}sb(),ub.exports=nb()});var pb=Ha(ji=>{"use strict";var NI=Symbol.for("react.transitional.element"),qI=Symbol.for("react.fragment");function mb(e,t,a){var o=null;if(a!==void 0&&(o=""+a),t.key!==void 0&&(o=""+t.key),"key"in t){a={};for(var r in t)r!=="key"&&(a[r]=t[r])}else a=t;return t=a.ref,{$$typeof:NI,type:e,key:o,ref:t!==void 0?t:null,props:a}}ji.Fragment=qI;ji.jsx=mb;ji.jsxs=mb});var ae=Ha((N2,hb)=>{"use strict";hb.exports=pb()});var Ze=T(Z(),1),D0=T(ib(),1);var Gi=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var Vi=T(Z(),1),xs=(0,Vi.createContext)(null);function er(){let e=(0,Vi.useContext)(xs);if(!e)throw new Error("\u672A\u53D6\u5F97\u706F\u5854\u76D8\u70B9\u8EAB\u4EFD");return e}var cb=T(Z(),1),Ss=(0,cb.createContext)(null);var ot=T(Z(),1);var fb=T(Z(),1);function db(e,t){if(typeof e=="function")return e(t);e!=null&&(e.current=t)}function Br(...e){return t=>{let a=!1,o=e.map(r=>{let l=db(r,t);return!a&&typeof l=="function"&&(a=!0),l});if(a)return()=>{for(let r=0;r<o.length;r++){let l=o[r];typeof l=="function"?l():db(e[r],null)}}}}function Oa(...e){return fb.useCallback(Br(...e),e)}var Xi=T(ae(),1),_I=Symbol.for("react.lazy"),Qi=ot[" use ".trim().toString()];function zI(e){return typeof e=="object"&&e!==null&&"then"in e}function gb(e){return e!=null&&typeof e=="object"&&"$$typeof"in e&&e.$$typeof===_I&&"_payload"in e&&zI(e._payload)}function HI(e){let t=FI(e),a=ot.forwardRef((o,r)=>{let{children:l,...n}=o;gb(l)&&typeof Qi=="function"&&(l=Qi(l._payload));let s=ot.Children.toArray(l),u=s.find(VI);if(u){let i=u.props.children,c=s.map(d=>d===u?ot.Children.count(i)>1?ot.Children.only(null):ot.isValidElement(i)?i.props.children:null:d);return(0,Xi.jsx)(t,{...n,ref:r,children:ot.isValidElement(i)?ot.cloneElement(i,void 0,c):null})}return(0,Xi.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}var Wi=HI("Slot");function FI(e){let t=ot.forwardRef((a,o)=>{let{children:r,...l}=a;if(gb(r)&&typeof Qi=="function"&&(r=Qi(r._payload)),ot.isValidElement(r)){let n=XI(r),s=jI(l,r.props);return r.type!==ot.Fragment&&(s.ref=o?Br(o,n):n),ot.cloneElement(r,s)}return ot.Children.count(r)>1?ot.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var GI=Symbol("radix.slottable");function VI(e){return ot.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===GI}function jI(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function XI(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}function yb(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=yb(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function vb(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=yb(e))&&(o&&(o+=" "),o+=t);return o}var kb=e=>typeof e=="boolean"?`${e}`:e===0?"0":e,bb=vb,Yi=(e,t)=>a=>{var o;if(t?.variants==null)return bb(e,a?.class,a?.className);let{variants:r,defaultVariants:l}=t,n=Object.keys(r).map(i=>{let c=a?.[i],d=l?.[i];if(c===null)return null;let p=kb(c)||kb(d);return r[i][p]}),s=a&&Object.entries(a).reduce((i,c)=>{let[d,p]=c;return p===void 0||(i[d]=p),i},{}),u=t==null||(o=t.compoundVariants)===null||o===void 0?void 0:o.reduce((i,c)=>{let{class:d,className:p,...g}=c;return Object.entries(g).every(S=>{let[y,x]=S;return Array.isArray(x)?x.includes({...l,...s}[y]):{...l,...s}[y]===x})?[...i,d,p]:i},[]);return bb(e,n,u,a?.class,a?.className)};function xb(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=xb(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Sb(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=xb(e))&&(o&&(o+=" "),o+=t);return o}var QI=(e,t)=>{let a=new Array(e.length+t.length);for(let o=0;o<e.length;o++)a[o]=e[o];for(let o=0;o<t.length;o++)a[e.length+o]=t[o];return a},WI=(e,t)=>({classGroupId:e,validator:t}),Rb=(e=new Map,t=null,a)=>({nextPart:e,validators:t,classGroupId:a});var Lb=[],YI="arbitrary..",KI=e=>{let t=JI(e),{conflictingClassGroups:a,conflictingClassGroupModifiers:o}=e;return{getClassGroupId:n=>{if(n.startsWith("[")&&n.endsWith("]"))return ZI(n);let s=n.split("-"),u=s[0]===""&&s.length>1?1:0;return Ab(s,u,t)},getConflictingClassGroupIds:(n,s)=>{if(s){let u=o[n],i=a[n];return u?i?QI(i,u):u:i||Lb}return a[n]||Lb}}},Ab=(e,t,a)=>{if(e.length-t===0)return a.classGroupId;let r=e[t],l=a.nextPart.get(r);if(l){let i=Ab(e,t+1,l);if(i)return i}let n=a.validators;if(n===null)return;let s=t===0?e.join("-"):e.slice(t).join("-"),u=n.length;for(let i=0;i<u;i++){let c=n[i];if(c.validator(s))return c.classGroupId}},ZI=e=>e.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let t=e.slice(1,-1),a=t.indexOf(":"),o=t.slice(0,a);return o?YI+o:void 0})(),JI=e=>{let{theme:t,classGroups:a}=e;return $I(a,t)},$I=(e,t)=>{let a=Rb();for(let o in e){let r=e[o];Mm(r,a,o,t)}return a},Mm=(e,t,a,o)=>{let r=e.length;for(let l=0;l<r;l++){let n=e[l];ew(n,t,a,o)}},ew=(e,t,a,o)=>{if(typeof e=="string"){tw(e,t,a);return}if(typeof e=="function"){aw(e,t,a,o);return}ow(e,t,a,o)},tw=(e,t,a)=>{let o=e===""?t:Tb(t,e);o.classGroupId=a},aw=(e,t,a,o)=>{if(rw(e)){Mm(e(o),t,a,o);return}t.validators===null&&(t.validators=[]),t.validators.push(WI(a,e))},ow=(e,t,a,o)=>{let r=Object.entries(e),l=r.length;for(let n=0;n<l;n++){let[s,u]=r[n];Mm(u,Tb(t,s),a,o)}},Tb=(e,t)=>{let a=e,o=t.split("-"),r=o.length;for(let l=0;l<r;l++){let n=o[l],s=a.nextPart.get(n);s||(s=Rb(),a.nextPart.set(n,s)),a=s}return a},rw=e=>"isThemeGetter"in e&&e.isThemeGetter===!0,lw=e=>{if(e<1)return{get:()=>{},set:()=>{}};let t=0,a=Object.create(null),o=Object.create(null),r=(l,n)=>{a[l]=n,t++,t>e&&(t=0,o=a,a=Object.create(null))};return{get(l){let n=a[l];if(n!==void 0)return n;if((n=o[l])!==void 0)return r(l,n),n},set(l,n){l in a?a[l]=n:r(l,n)}}};var nw=[],Cb=(e,t,a,o,r)=>({modifiers:e,hasImportantModifier:t,baseClassName:a,maybePostfixModifierPosition:o,isExternal:r}),sw=e=>{let{prefix:t,experimentalParseClassName:a}=e,o=r=>{let l=[],n=0,s=0,u=0,i,c=r.length;for(let y=0;y<c;y++){let x=r[y];if(n===0&&s===0){if(x===":"){l.push(r.slice(u,y)),u=y+1;continue}if(x==="/"){i=y;continue}}x==="["?n++:x==="]"?n--:x==="("?s++:x===")"&&s--}let d=l.length===0?r:r.slice(u),p=d,g=!1;d.endsWith("!")?(p=d.slice(0,-1),g=!0):d.startsWith("!")&&(p=d.slice(1),g=!0);let S=i&&i>u?i-u:void 0;return Cb(l,g,p,S)};if(t){let r=t+":",l=o;o=n=>n.startsWith(r)?l(n.slice(r.length)):Cb(nw,!1,n,void 0,!0)}if(a){let r=o;o=l=>a({className:l,parseClassName:r})}return o},uw=e=>{let t=new Map;return e.orderSensitiveModifiers.forEach((a,o)=>{t.set(a,1e6+o)}),a=>{let o=[],r=[];for(let l=0;l<a.length;l++){let n=a[l],s=n[0]==="[",u=t.has(n);s||u?(r.length>0&&(r.sort(),o.push(...r),r=[]),o.push(n)):r.push(n)}return r.length>0&&(r.sort(),o.push(...r)),o}},iw=e=>({cache:lw(e.cacheSize),parseClassName:sw(e),sortModifiers:uw(e),...KI(e)}),cw=/\s+/,dw=(e,t)=>{let{parseClassName:a,getClassGroupId:o,getConflictingClassGroupIds:r,sortModifiers:l}=t,n=[],s=e.trim().split(cw),u="";for(let i=s.length-1;i>=0;i-=1){let c=s[i],{isExternal:d,modifiers:p,hasImportantModifier:g,baseClassName:S,maybePostfixModifierPosition:y}=a(c);if(d){u=c+(u.length>0?" "+u:u);continue}let x=!!y,f=o(x?S.substring(0,y):S);if(!f){if(!x){u=c+(u.length>0?" "+u:u);continue}if(f=o(S),!f){u=c+(u.length>0?" "+u:u);continue}x=!1}let m=p.length===0?"":p.length===1?p[0]:l(p).join(":"),h=g?m+"!":m,b=h+f;if(n.indexOf(b)>-1)continue;n.push(b);let k=r(f,x);for(let w=0;w<k.length;++w){let L=k[w];n.push(h+L)}u=c+(u.length>0?" "+u:u)}return u},fw=(...e)=>{let t=0,a,o,r="";for(;t<e.length;)(a=e[t++])&&(o=Eb(a))&&(r&&(r+=" "),r+=o);return r},Eb=e=>{if(typeof e=="string")return e;let t,a="";for(let o=0;o<e.length;o++)e[o]&&(t=Eb(e[o]))&&(a&&(a+=" "),a+=t);return a},mw=(e,...t)=>{let a,o,r,l,n=u=>{let i=t.reduce((c,d)=>d(c),e());return a=iw(i),o=a.cache.get,r=a.cache.set,l=s,s(u)},s=u=>{let i=o(u);if(i)return i;let c=dw(u,a);return r(u,c),c};return l=n,(...u)=>l(fw(...u))},pw=[],it=e=>{let t=a=>a[e]||pw;return t.isThemeGetter=!0,t},Db=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,Mb=/^\((?:(\w[\w-]*):)?(.+)\)$/i,hw=/^\d+\/\d+$/,gw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,yw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,vw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,kw=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,bw=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,Gl=e=>hw.test(e),te=e=>!!e&&!Number.isNaN(Number(e)),tr=e=>!!e&&Number.isInteger(Number(e)),Em=e=>e.endsWith("%")&&te(e.slice(0,-1)),bo=e=>gw.test(e),xw=()=>!0,Sw=e=>yw.test(e)&&!vw.test(e),Ob=()=>!1,Lw=e=>kw.test(e),Cw=e=>bw.test(e),Iw=e=>!P(e)&&!U(e),ww=e=>Vl(e,Ub,Ob),P=e=>Db.test(e),Pr=e=>Vl(e,Nb,Sw),Dm=e=>Vl(e,Dw,te),Ib=e=>Vl(e,Bb,Ob),Rw=e=>Vl(e,Pb,Cw),Ki=e=>Vl(e,qb,Lw),U=e=>Mb.test(e),Ls=e=>jl(e,Nb),Aw=e=>jl(e,Mw),wb=e=>jl(e,Bb),Tw=e=>jl(e,Ub),Ew=e=>jl(e,Pb),Zi=e=>jl(e,qb,!0),Vl=(e,t,a)=>{let o=Db.exec(e);return o?o[1]?t(o[1]):a(o[2]):!1},jl=(e,t,a=!1)=>{let o=Mb.exec(e);return o?o[1]?t(o[1]):a:!1},Bb=e=>e==="position"||e==="percentage",Pb=e=>e==="image"||e==="url",Ub=e=>e==="length"||e==="size"||e==="bg-size",Nb=e=>e==="length",Dw=e=>e==="number",Mw=e=>e==="family-name",qb=e=>e==="shadow";var Ow=()=>{let e=it("color"),t=it("font"),a=it("text"),o=it("font-weight"),r=it("tracking"),l=it("leading"),n=it("breakpoint"),s=it("container"),u=it("spacing"),i=it("radius"),c=it("shadow"),d=it("inset-shadow"),p=it("text-shadow"),g=it("drop-shadow"),S=it("blur"),y=it("perspective"),x=it("aspect"),f=it("ease"),m=it("animate"),h=()=>["auto","avoid","all","avoid-page","page","left","right","column"],b=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],k=()=>[...b(),U,P],w=()=>["auto","hidden","clip","visible","scroll"],L=()=>["auto","contain","none"],I=()=>[U,P,u],M=()=>[Gl,"full","auto",...I()],N=()=>[tr,"none","subgrid",U,P],H=()=>["auto",{span:["full",tr,U,P]},tr,U,P],oe=()=>[tr,"auto",U,P],_=()=>["auto","min","max","fr",U,P],O=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],j=()=>["start","end","center","stretch","center-safe","end-safe"],Q=()=>["auto",...I()],ke=()=>[Gl,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...I()],z=()=>[e,U,P],Ge=()=>[...b(),wb,Ib,{position:[U,P]}],ie=()=>["no-repeat",{repeat:["","x","y","space","round"]}],Y=()=>["auto","cover","contain",Tw,ww,{size:[U,P]}],se=()=>[Em,Ls,Pr],be=()=>["","none","full",i,U,P],Ae=()=>["",te,Ls,Pr],Oe=()=>["solid","dashed","dotted","double"],W=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],ee=()=>[te,Em,wb,Ib],Je=()=>["","none",S,U,P],$t=()=>["none",te,U,P],ea=()=>["none",te,U,P],Ft=()=>[te,U,P],Be=()=>[Gl,"full",...I()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[bo],breakpoint:[bo],color:[xw],container:[bo],"drop-shadow":[bo],ease:["in","out","in-out"],font:[Iw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[bo],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[bo],shadow:[bo],spacing:["px",te],text:[bo],"text-shadow":[bo],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",Gl,P,U,x]}],container:["container"],columns:[{columns:[te,P,U,s]}],"break-after":[{"break-after":h()}],"break-before":[{"break-before":h()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:k()}],overflow:[{overflow:w()}],"overflow-x":[{"overflow-x":w()}],"overflow-y":[{"overflow-y":w()}],overscroll:[{overscroll:L()}],"overscroll-x":[{"overscroll-x":L()}],"overscroll-y":[{"overscroll-y":L()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:M()}],"inset-x":[{"inset-x":M()}],"inset-y":[{"inset-y":M()}],start:[{start:M()}],end:[{end:M()}],top:[{top:M()}],right:[{right:M()}],bottom:[{bottom:M()}],left:[{left:M()}],visibility:["visible","invisible","collapse"],z:[{z:[tr,"auto",U,P]}],basis:[{basis:[Gl,"full","auto",s,...I()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[te,Gl,"auto","initial","none",P]}],grow:[{grow:["",te,U,P]}],shrink:[{shrink:["",te,U,P]}],order:[{order:[tr,"first","last","none",U,P]}],"grid-cols":[{"grid-cols":N()}],"col-start-end":[{col:H()}],"col-start":[{"col-start":oe()}],"col-end":[{"col-end":oe()}],"grid-rows":[{"grid-rows":N()}],"row-start-end":[{row:H()}],"row-start":[{"row-start":oe()}],"row-end":[{"row-end":oe()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":_()}],"auto-rows":[{"auto-rows":_()}],gap:[{gap:I()}],"gap-x":[{"gap-x":I()}],"gap-y":[{"gap-y":I()}],"justify-content":[{justify:[...O(),"normal"]}],"justify-items":[{"justify-items":[...j(),"normal"]}],"justify-self":[{"justify-self":["auto",...j()]}],"align-content":[{content:["normal",...O()]}],"align-items":[{items:[...j(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...j(),{baseline:["","last"]}]}],"place-content":[{"place-content":O()}],"place-items":[{"place-items":[...j(),"baseline"]}],"place-self":[{"place-self":["auto",...j()]}],p:[{p:I()}],px:[{px:I()}],py:[{py:I()}],ps:[{ps:I()}],pe:[{pe:I()}],pt:[{pt:I()}],pr:[{pr:I()}],pb:[{pb:I()}],pl:[{pl:I()}],m:[{m:Q()}],mx:[{mx:Q()}],my:[{my:Q()}],ms:[{ms:Q()}],me:[{me:Q()}],mt:[{mt:Q()}],mr:[{mr:Q()}],mb:[{mb:Q()}],ml:[{ml:Q()}],"space-x":[{"space-x":I()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":I()}],"space-y-reverse":["space-y-reverse"],size:[{size:ke()}],w:[{w:[s,"screen",...ke()]}],"min-w":[{"min-w":[s,"screen","none",...ke()]}],"max-w":[{"max-w":[s,"screen","none","prose",{screen:[n]},...ke()]}],h:[{h:["screen","lh",...ke()]}],"min-h":[{"min-h":["screen","lh","none",...ke()]}],"max-h":[{"max-h":["screen","lh",...ke()]}],"font-size":[{text:["base",a,Ls,Pr]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[o,U,Dm]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",Em,P]}],"font-family":[{font:[Aw,P,t]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[r,U,P]}],"line-clamp":[{"line-clamp":[te,"none",U,Dm]}],leading:[{leading:[l,...I()]}],"list-image":[{"list-image":["none",U,P]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",U,P]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:z()}],"text-color":[{text:z()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...Oe(),"wavy"]}],"text-decoration-thickness":[{decoration:[te,"from-font","auto",U,Pr]}],"text-decoration-color":[{decoration:z()}],"underline-offset":[{"underline-offset":[te,"auto",U,P]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:I()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",U,P]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",U,P]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:Ge()}],"bg-repeat":[{bg:ie()}],"bg-size":[{bg:Y()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},tr,U,P],radial:["",U,P],conic:[tr,U,P]},Ew,Rw]}],"bg-color":[{bg:z()}],"gradient-from-pos":[{from:se()}],"gradient-via-pos":[{via:se()}],"gradient-to-pos":[{to:se()}],"gradient-from":[{from:z()}],"gradient-via":[{via:z()}],"gradient-to":[{to:z()}],rounded:[{rounded:be()}],"rounded-s":[{"rounded-s":be()}],"rounded-e":[{"rounded-e":be()}],"rounded-t":[{"rounded-t":be()}],"rounded-r":[{"rounded-r":be()}],"rounded-b":[{"rounded-b":be()}],"rounded-l":[{"rounded-l":be()}],"rounded-ss":[{"rounded-ss":be()}],"rounded-se":[{"rounded-se":be()}],"rounded-ee":[{"rounded-ee":be()}],"rounded-es":[{"rounded-es":be()}],"rounded-tl":[{"rounded-tl":be()}],"rounded-tr":[{"rounded-tr":be()}],"rounded-br":[{"rounded-br":be()}],"rounded-bl":[{"rounded-bl":be()}],"border-w":[{border:Ae()}],"border-w-x":[{"border-x":Ae()}],"border-w-y":[{"border-y":Ae()}],"border-w-s":[{"border-s":Ae()}],"border-w-e":[{"border-e":Ae()}],"border-w-t":[{"border-t":Ae()}],"border-w-r":[{"border-r":Ae()}],"border-w-b":[{"border-b":Ae()}],"border-w-l":[{"border-l":Ae()}],"divide-x":[{"divide-x":Ae()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":Ae()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...Oe(),"hidden","none"]}],"divide-style":[{divide:[...Oe(),"hidden","none"]}],"border-color":[{border:z()}],"border-color-x":[{"border-x":z()}],"border-color-y":[{"border-y":z()}],"border-color-s":[{"border-s":z()}],"border-color-e":[{"border-e":z()}],"border-color-t":[{"border-t":z()}],"border-color-r":[{"border-r":z()}],"border-color-b":[{"border-b":z()}],"border-color-l":[{"border-l":z()}],"divide-color":[{divide:z()}],"outline-style":[{outline:[...Oe(),"none","hidden"]}],"outline-offset":[{"outline-offset":[te,U,P]}],"outline-w":[{outline:["",te,Ls,Pr]}],"outline-color":[{outline:z()}],shadow:[{shadow:["","none",c,Zi,Ki]}],"shadow-color":[{shadow:z()}],"inset-shadow":[{"inset-shadow":["none",d,Zi,Ki]}],"inset-shadow-color":[{"inset-shadow":z()}],"ring-w":[{ring:Ae()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:z()}],"ring-offset-w":[{"ring-offset":[te,Pr]}],"ring-offset-color":[{"ring-offset":z()}],"inset-ring-w":[{"inset-ring":Ae()}],"inset-ring-color":[{"inset-ring":z()}],"text-shadow":[{"text-shadow":["none",p,Zi,Ki]}],"text-shadow-color":[{"text-shadow":z()}],opacity:[{opacity:[te,U,P]}],"mix-blend":[{"mix-blend":[...W(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":W()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[te]}],"mask-image-linear-from-pos":[{"mask-linear-from":ee()}],"mask-image-linear-to-pos":[{"mask-linear-to":ee()}],"mask-image-linear-from-color":[{"mask-linear-from":z()}],"mask-image-linear-to-color":[{"mask-linear-to":z()}],"mask-image-t-from-pos":[{"mask-t-from":ee()}],"mask-image-t-to-pos":[{"mask-t-to":ee()}],"mask-image-t-from-color":[{"mask-t-from":z()}],"mask-image-t-to-color":[{"mask-t-to":z()}],"mask-image-r-from-pos":[{"mask-r-from":ee()}],"mask-image-r-to-pos":[{"mask-r-to":ee()}],"mask-image-r-from-color":[{"mask-r-from":z()}],"mask-image-r-to-color":[{"mask-r-to":z()}],"mask-image-b-from-pos":[{"mask-b-from":ee()}],"mask-image-b-to-pos":[{"mask-b-to":ee()}],"mask-image-b-from-color":[{"mask-b-from":z()}],"mask-image-b-to-color":[{"mask-b-to":z()}],"mask-image-l-from-pos":[{"mask-l-from":ee()}],"mask-image-l-to-pos":[{"mask-l-to":ee()}],"mask-image-l-from-color":[{"mask-l-from":z()}],"mask-image-l-to-color":[{"mask-l-to":z()}],"mask-image-x-from-pos":[{"mask-x-from":ee()}],"mask-image-x-to-pos":[{"mask-x-to":ee()}],"mask-image-x-from-color":[{"mask-x-from":z()}],"mask-image-x-to-color":[{"mask-x-to":z()}],"mask-image-y-from-pos":[{"mask-y-from":ee()}],"mask-image-y-to-pos":[{"mask-y-to":ee()}],"mask-image-y-from-color":[{"mask-y-from":z()}],"mask-image-y-to-color":[{"mask-y-to":z()}],"mask-image-radial":[{"mask-radial":[U,P]}],"mask-image-radial-from-pos":[{"mask-radial-from":ee()}],"mask-image-radial-to-pos":[{"mask-radial-to":ee()}],"mask-image-radial-from-color":[{"mask-radial-from":z()}],"mask-image-radial-to-color":[{"mask-radial-to":z()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":b()}],"mask-image-conic-pos":[{"mask-conic":[te]}],"mask-image-conic-from-pos":[{"mask-conic-from":ee()}],"mask-image-conic-to-pos":[{"mask-conic-to":ee()}],"mask-image-conic-from-color":[{"mask-conic-from":z()}],"mask-image-conic-to-color":[{"mask-conic-to":z()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:Ge()}],"mask-repeat":[{mask:ie()}],"mask-size":[{mask:Y()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",U,P]}],filter:[{filter:["","none",U,P]}],blur:[{blur:Je()}],brightness:[{brightness:[te,U,P]}],contrast:[{contrast:[te,U,P]}],"drop-shadow":[{"drop-shadow":["","none",g,Zi,Ki]}],"drop-shadow-color":[{"drop-shadow":z()}],grayscale:[{grayscale:["",te,U,P]}],"hue-rotate":[{"hue-rotate":[te,U,P]}],invert:[{invert:["",te,U,P]}],saturate:[{saturate:[te,U,P]}],sepia:[{sepia:["",te,U,P]}],"backdrop-filter":[{"backdrop-filter":["","none",U,P]}],"backdrop-blur":[{"backdrop-blur":Je()}],"backdrop-brightness":[{"backdrop-brightness":[te,U,P]}],"backdrop-contrast":[{"backdrop-contrast":[te,U,P]}],"backdrop-grayscale":[{"backdrop-grayscale":["",te,U,P]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[te,U,P]}],"backdrop-invert":[{"backdrop-invert":["",te,U,P]}],"backdrop-opacity":[{"backdrop-opacity":[te,U,P]}],"backdrop-saturate":[{"backdrop-saturate":[te,U,P]}],"backdrop-sepia":[{"backdrop-sepia":["",te,U,P]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":I()}],"border-spacing-x":[{"border-spacing-x":I()}],"border-spacing-y":[{"border-spacing-y":I()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",U,P]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[te,"initial",U,P]}],ease:[{ease:["linear","initial",f,U,P]}],delay:[{delay:[te,U,P]}],animate:[{animate:["none",m,U,P]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[y,U,P]}],"perspective-origin":[{"perspective-origin":k()}],rotate:[{rotate:$t()}],"rotate-x":[{"rotate-x":$t()}],"rotate-y":[{"rotate-y":$t()}],"rotate-z":[{"rotate-z":$t()}],scale:[{scale:ea()}],"scale-x":[{"scale-x":ea()}],"scale-y":[{"scale-y":ea()}],"scale-z":[{"scale-z":ea()}],"scale-3d":["scale-3d"],skew:[{skew:Ft()}],"skew-x":[{"skew-x":Ft()}],"skew-y":[{"skew-y":Ft()}],transform:[{transform:[U,P,"","none","gpu","cpu"]}],"transform-origin":[{origin:k()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Be()}],"translate-x":[{"translate-x":Be()}],"translate-y":[{"translate-y":Be()}],"translate-z":[{"translate-z":Be()}],"translate-none":["translate-none"],accent:[{accent:z()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:z()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",U,P]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":I()}],"scroll-mx":[{"scroll-mx":I()}],"scroll-my":[{"scroll-my":I()}],"scroll-ms":[{"scroll-ms":I()}],"scroll-me":[{"scroll-me":I()}],"scroll-mt":[{"scroll-mt":I()}],"scroll-mr":[{"scroll-mr":I()}],"scroll-mb":[{"scroll-mb":I()}],"scroll-ml":[{"scroll-ml":I()}],"scroll-p":[{"scroll-p":I()}],"scroll-px":[{"scroll-px":I()}],"scroll-py":[{"scroll-py":I()}],"scroll-ps":[{"scroll-ps":I()}],"scroll-pe":[{"scroll-pe":I()}],"scroll-pt":[{"scroll-pt":I()}],"scroll-pr":[{"scroll-pr":I()}],"scroll-pb":[{"scroll-pb":I()}],"scroll-pl":[{"scroll-pl":I()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",U,P]}],fill:[{fill:["none",...z()]}],"stroke-w":[{stroke:[te,Ls,Pr,Dm]}],stroke:[{stroke:["none",...z()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}};var _b=mw(Ow);function rt(...e){return _b(Sb(e))}var zb=T(ae(),1),Bw=Yi("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function $({className:e,variant:t,size:a,asChild:o=!1,...r}){return(0,zb.jsx)(o?Wi:"button",{"data-slot":"button",className:rt(Bw({variant:t,size:a,className:e})),...r})}var Hb=T(ae(),1);function Ba({className:e,type:t,...a}){return(0,Hb.jsx)("input",{type:t,"data-slot":"input",className:rt("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",e),...a})}function Cs(e,t){return function(){return e.apply(t,arguments)}}var{toString:Pw}=Object.prototype,{getPrototypeOf:Xl}=Object,{iterator:ws,toStringTag:Vb}=Symbol,$i=(({hasOwnProperty:e})=>(t,a)=>e.call(t,a))(Object.prototype),Is=(e,t)=>{let a=e,o=[];for(;a!=null&&a!==Object.prototype;){if(o.indexOf(a)!==-1)return!1;if(o.push(a),$i(a,t))return!0;a=Xl(a)}return!1},Uw=(e,t)=>e!=null&&Is(e,t)?e[t]:void 0,Bm=(e=>t=>{let a=Pw.call(t);return e[a]||(e[a]=a.slice(8,-1).toLowerCase())})(Object.create(null)),Ca=e=>(e=e.toLowerCase(),t=>Bm(t)===e),ec=e=>t=>typeof t===e,{isArray:Nr}=Array,qr=ec("undefined");function Ql(e){return e!==null&&!qr(e)&&e.constructor!==null&&!qr(e.constructor)&&Kt(e.constructor.isBuffer)&&e.constructor.isBuffer(e)}var jb=Ca("ArrayBuffer");function Nw(e){let t;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?t=ArrayBuffer.isView(e):t=e&&e.buffer&&jb(e.buffer),t}var qw=ec("string"),Kt=ec("function"),Xb=ec("number"),Wl=e=>e!==null&&typeof e=="object",_w=e=>e===!0||e===!1,Ji=e=>{if(!Wl(e))return!1;let t=Xl(e);return(t===null||t===Object.prototype||Xl(t)===null)&&!Is(e,Vb)&&!Is(e,ws)},zw=e=>{if(!Wl(e)||Ql(e))return!1;try{return Object.keys(e).length===0&&Object.getPrototypeOf(e)===Object.prototype}catch{return!1}},Hw=Ca("Date"),Fw=Ca("File"),Gw=e=>!!(e&&typeof e.uri<"u"),Vw=e=>e&&typeof e.getParts<"u",jw=Ca("Blob"),Xw=Ca("FileList"),Qw=Ca("Set"),Ww=e=>Wl(e)&&Kt(e.pipe);function Yw(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var Fb=Yw(),Gb=typeof Fb.FormData<"u"?Fb.FormData:void 0,Kw=e=>{if(!e)return!1;if(Gb&&e instanceof Gb)return!0;let t=Xl(e);if(!t||t===Object.prototype||!Kt(e.append))return!1;let a=Bm(e);return a==="formdata"||a==="object"&&Kt(e.toString)&&e.toString()==="[object FormData]"},Zw=Ca("URLSearchParams"),[Jw,$w,e1,t1]=["ReadableStream","Request","Response","Headers"].map(Ca),a1=e=>e.trim?e.trim():e.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Rs(e,t,{allOwnKeys:a=!1}={}){if(e===null||typeof e>"u")return;let o,r;if(typeof e!="object"&&(e=[e]),Nr(e))for(o=0,r=e.length;o<r;o++)t.call(null,e[o],o,e);else{if(Ql(e))return;let l=a?Object.getOwnPropertyNames(e):Object.keys(e),n=l.length,s;for(o=0;o<n;o++)s=l[o],t.call(null,e[s],s,e)}}function Qb(e,t){if(Ql(e))return null;t=t.toLowerCase();let a=Object.keys(e),o=a.length,r;for(;o-- >0;)if(r=a[o],t===r.toLowerCase())return r;return null}var Ur=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,Wb=e=>!qr(e)&&e!==Ur;function Om(...e){let{caseless:t,skipUndefined:a}=Wb(this)&&this||{},o={},r=(l,n)=>{if(n==="__proto__"||n==="constructor"||n==="prototype")return;let s=t&&typeof n=="string"&&Qb(o,n)||n,u=$i(o,s)?o[s]:void 0;Ji(u)&&Ji(l)?o[s]=Om(u,l):Ji(l)?o[s]=Om({},l):Nr(l)?o[s]=l.slice():(!a||!qr(l))&&(o[s]=l)};for(let l=0,n=e.length;l<n;l++){let s=e[l];if(!s||Ql(s)||(Rs(s,r),typeof s!="object"||Nr(s)))continue;let u=Object.getOwnPropertySymbols(s);for(let i=0;i<u.length;i++){let c=u[i];p1.call(s,c)&&r(s[c],c)}}return o}var o1=(e,t,a,{allOwnKeys:o}={})=>(Rs(t,(r,l)=>{a&&Kt(r)?Object.defineProperty(e,l,{__proto__:null,value:Cs(r,a),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(e,l,{__proto__:null,value:r,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:o}),e),r1=e=>(e.charCodeAt(0)===65279&&(e=e.slice(1)),e),l1=(e,t,a,o)=>{e.prototype=Object.create(t.prototype,o),Object.defineProperty(e.prototype,"constructor",{__proto__:null,value:e,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(e,"super",{__proto__:null,value:t.prototype}),a&&Object.assign(e.prototype,a)},n1=(e,t,a,o)=>{let r,l,n,s={};if(t=t||{},e==null)return t;do{for(r=Object.getOwnPropertyNames(e),l=r.length;l-- >0;)n=r[l],(!o||o(n,e,t))&&!s[n]&&(t[n]=e[n],s[n]=!0);e=a!==!1&&Xl(e)}while(e&&(!a||a(e,t))&&e!==Object.prototype);return t},s1=(e,t,a)=>{e=String(e),(a===void 0||a>e.length)&&(a=e.length),a-=t.length;let o=e.indexOf(t,a);return o!==-1&&o===a},u1=e=>{if(!e)return null;if(Nr(e))return e;let t=e.length;if(!Xb(t))return null;let a=new Array(t);for(;t-- >0;)a[t]=e[t];return a},i1=(e=>t=>e&&t instanceof e)(typeof Uint8Array<"u"&&Xl(Uint8Array)),c1=(e,t)=>{let o=(e&&e[ws]).call(e),r;for(;(r=o.next())&&!r.done;){let l=r.value;t.call(e,l[0],l[1])}},d1=(e,t)=>{let a,o=[];for(;(a=e.exec(t))!==null;)o.push(a);return o},f1=Ca("HTMLFormElement"),m1=e=>e.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(a,o,r){return o.toUpperCase()+r}),{propertyIsEnumerable:p1}=Object.prototype,h1=Ca("RegExp"),Yb=(e,t)=>{let a=Object.getOwnPropertyDescriptors(e),o={};Rs(a,(r,l)=>{let n;(n=t(r,l,e))!==!1&&(o[l]=n||r)}),Object.defineProperties(e,o)},g1=e=>{Yb(e,(t,a)=>{if(Kt(e)&&["arguments","caller","callee"].includes(a))return!1;let o=e[a];if(Kt(o)){if(t.enumerable=!1,"writable"in t){t.writable=!1;return}t.set||(t.set=()=>{throw Error("Can not rewrite read-only method '"+a+"'")})}})},y1=(e,t)=>{let a={},o=r=>{r.forEach(l=>{a[l]=!0})};return Nr(e)?o(e):o(String(e).split(t)),a},v1=()=>{},k1=(e,t)=>e!=null&&Number.isFinite(e=+e)?e:t;function b1(e){return!!(e&&Kt(e.append)&&e[Vb]==="FormData"&&e[ws])}var x1=e=>{let t=new WeakSet,a=o=>{if(Wl(o)){if(t.has(o))return;if(Ql(o))return o;if(!("toJSON"in o)){t.add(o);let r;if(Qw(o)){r=[];for(let l of o){let n=a(l);!qr(n)&&r.push(n)}}else r=Nr(o)?[]:{},Rs(o,(l,n)=>{let s=a(l);!qr(s)&&(r[n]=s)});return t.delete(o),r}}return o};return a(e)},S1=Ca("AsyncFunction"),L1=e=>e&&(Wl(e)||Kt(e))&&Kt(e.then)&&Kt(e.catch),Kb=((e,t)=>e?setImmediate:t?((a,o)=>(Ur.addEventListener("message",({source:r,data:l})=>{r===Ur&&l===a&&o.length&&o.shift()()},!1),r=>{o.push(r),Ur.postMessage(a,"*")}))(`axios@${Math.random()}`,[]):a=>setTimeout(a))(typeof setImmediate=="function",Kt(Ur.postMessage)),C1=typeof queueMicrotask<"u"?queueMicrotask.bind(Ur):typeof process<"u"&&process.nextTick||Kb,Zb=e=>e!=null&&Kt(e[ws]),I1=e=>e!=null&&Is(e,ws)&&Zb(e),v={isArray:Nr,isArrayBuffer:jb,isBuffer:Ql,isFormData:Kw,isArrayBufferView:Nw,isString:qw,isNumber:Xb,isBoolean:_w,isObject:Wl,isPlainObject:Ji,isEmptyObject:zw,isReadableStream:Jw,isRequest:$w,isResponse:e1,isHeaders:t1,isUndefined:qr,isDate:Hw,isFile:Fw,isReactNativeBlob:Gw,isReactNative:Vw,isBlob:jw,isRegExp:h1,isFunction:Kt,isStream:Ww,isURLSearchParams:Zw,isTypedArray:i1,isFileList:Xw,forEach:Rs,merge:Om,extend:o1,trim:a1,stripBOM:r1,inherits:l1,toFlatObject:n1,kindOf:Bm,kindOfTest:Ca,endsWith:s1,toArray:u1,forEachEntry:c1,matchAll:d1,isHTMLForm:f1,hasOwnProperty:$i,hasOwnProp:$i,hasOwnInPrototypeChain:Is,getSafeProp:Uw,reduceDescriptors:Yb,freezeMethods:g1,toObjectSet:y1,toCamelCase:m1,noop:v1,toFiniteNumber:k1,findKey:Qb,global:Ur,isContextDefined:Wb,isSpecCompliantForm:b1,toJSONObject:x1,isAsyncFn:S1,isThenable:L1,setImmediate:Kb,asap:C1,isIterable:Zb,isSafeIterable:I1};var w1=v.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),Jb=e=>{let t={},a,o,r;return e&&e.split(`
`).forEach(function(n){r=n.indexOf(":"),a=n.substring(0,r).trim().toLowerCase(),o=n.substring(r+1).trim();let s=v.hasOwnProp(t,a);!a||s&&v.hasOwnProp(w1,a)||(a==="set-cookie"?s?t[a].push(o):t[a]=[o]:t[a]=s?t[a]+", "+o:o)}),t};function R1(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}var A1=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),T1=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function Pm(e,t){return v.isArray(e)?e.map(a=>Pm(a,t)):R1(String(e).replace(t,""))}var $b=e=>Pm(e,A1),E1=e=>Pm(e,T1);function tc(e){let t=Object.create(null);return v.forEach(e.toJSON(),(a,o)=>{t[o]=E1(a)}),t}var ex=Symbol("internals");function As(e){return e&&String(e).trim().toLowerCase()}function ac(e){return e===!1||e==null?e:v.isArray(e)?e.map(ac):$b(String(e))}function D1(e){let t=Object.create(null),a=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,o;for(;o=a.exec(e);)t[o[1]]=o[2];return t}var M1=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function Um(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}function O1(e){let t=e.length-1;if(t<1||e.charCodeAt(0)!==34||e.charCodeAt(t)!==34)return e;let a="";for(let o=1;o<t;o++){let r=e.charCodeAt(o);if(r===34||r===92&&(o+=1,o>=t))return e;a+=e[o]}return a}function B1(e){let t=Object.create(null),a=String(e),o=0,r=!1,l=!1;function n(s){let u=Um(a.slice(o,s)),i=u.indexOf("=");if(i<1)return;let c=Um(u.slice(0,i));if(!M1.test(c))return;let d=c.toLowerCase();if(d==="__proto__"||d==="constructor"||d==="prototype")return;let p=Um(u.slice(i+1));t[d]=O1(p)}for(let s=0;s<a.length;s++){let u=a.charCodeAt(s);r?l?l=!1:u===92?l=!0:u===34&&(r=!1):u===34?r=!0:(u===44||u===59)&&(n(s),o=s+1)}return n(a.length),t}var P1=e=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(e.trim());function Nm(e,t,a,o,r){if(v.isFunction(o))return o.call(this,t,a);if(r&&(t=a),!!v.isString(t)){if(v.isString(o))return t.indexOf(o)!==-1;if(v.isRegExp(o))return o.test(t)}}function U1(e){return e.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(t,a,o)=>a.toUpperCase()+o)}function N1(e,t){let a=v.toCamelCase(" "+t);["get","set","has"].forEach(o=>{Object.defineProperty(e,o+a,{__proto__:null,value:function(r,l,n){return this[o].call(this,t,r,l,n)},configurable:!0})})}var Yl=class{constructor(t){t&&this.set(t)}set(t,a,o){let r=this;function l(s,u,i){let c=As(u);if(!c)return;let d=v.findKey(r,c);(!d||r[d]===void 0||i===!0||i===void 0&&r[d]!==!1)&&(r[d||u]=ac(s))}let n=(s,u)=>v.forEach(s,(i,c)=>l(i,c,u));if(v.isPlainObject(t)||t instanceof this.constructor)n(t,a);else if(v.isString(t)&&(t=t.trim())&&!P1(t))n(Jb(t),a);else if(v.isObject(t)&&v.isSafeIterable(t)){let s=Object.create(null),u,i;for(let c of t){if(!v.isArray(c))throw new TypeError("Object iterator must return a key-value pair");i=c[0],v.hasOwnProp(s,i)?(u=s[i],s[i]=v.isArray(u)?[...u,c[1]]:[u,c[1]]):s[i]=c[1]}n(s,a)}else t!=null&&l(a,t,o);return this}get(t,a){if(t=As(t),t){let o=v.findKey(this,t);if(o){let r=this[o];if(!a)return r;if(a===!0)return D1(r);if(v.isFunction(a))return a.call(this,r,o);if(v.isRegExp(a))return a.exec(r);throw new TypeError("parser must be boolean|regexp|function")}}}has(t,a){if(t=As(t),t){let o=v.findKey(this,t);return!!(o&&this[o]!==void 0&&(!a||Nm(this,this[o],o,a)))}return!1}delete(t,a){let o=this,r=!1;function l(n){if(n=As(n),n){let s=v.findKey(o,n);s&&(!a||Nm(o,o[s],s,a))&&(delete o[s],r=!0)}}return v.isArray(t)?t.forEach(l):l(t),r}clear(t){let a=Object.keys(this),o=a.length,r=!1;for(;o--;){let l=a[o];(!t||Nm(this,this[l],l,t,!0))&&(delete this[l],r=!0)}return r}normalize(t){let a=this,o={};return v.forEach(this,(r,l)=>{let n=v.findKey(o,l);if(n){a[n]=ac(r),delete a[l];return}let s=t?U1(l):String(l).trim();s!==l&&delete a[l],a[s]=ac(r),o[s]=!0}),this}concat(...t){return this.constructor.concat(this,...t)}toJSON(t){let a=Object.create(null);return v.forEach(this,(o,r)=>{o!=null&&o!==!1&&(a[r]=t&&v.isArray(o)?o.join(", "):o)}),a}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([t,a])=>t+": "+a).join(`
`)}getSetCookie(){let t=this.get("set-cookie");return v.isArray(t)?t:t==null||t===!1?[]:[t]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(t){return t instanceof this?t:new this(t)}static parseParameters(t){return B1(t)}static concat(t,...a){let o=new this(t);return a.forEach(r=>o.set(r)),o}static accessor(t){let o=(this[ex]=this[ex]={accessors:{}}).accessors,r=this.prototype;function l(n){let s=As(n);o[s]||(N1(r,n),o[s]=!0)}return v.isArray(t)?t.forEach(l):l(t),this}};Yl.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);v.reduceDescriptors(Yl.prototype,({value:e},t)=>{let a=t[0].toUpperCase()+t.slice(1);return{get:()=>e,set(o){this[a]=o}}});v.freezeMethods(Yl);var We=Yl;var Ts="[REDACTED ****]";function q1(e){if(v.hasOwnProp(e,"toJSON"))return!0;let t=Object.getPrototypeOf(e);for(;t&&t!==Object.prototype;){if(v.hasOwnProp(t,"toJSON"))return!0;t=Object.getPrototypeOf(t)}return!1}function _1(e,t){let a=new Set(t.map(l=>String(l).toLowerCase())),o=[],r=l=>{if(l===null||typeof l!="object"||v.isBuffer(l))return l;if(o.indexOf(l)!==-1)return;l instanceof We&&(l=l.toJSON()),o.push(l);let n;if(v.isArray(l))n=[],l.forEach((s,u)=>{let i=r(s);v.isUndefined(i)||(n[u]=i)});else{if(!v.isPlainObject(l)&&q1(l))return o.pop(),l;n=Object.create(null);for(let[s,u]of Object.entries(l)){let i=a.has(s.toLowerCase())?Ts:r(u);v.isUndefined(i)||(n[s]=i)}}return o.pop(),n};return r(e)}function tx(e){try{return String(e)}catch{return""}}function z1(e){return e.errors.map(a=>{try{return a&&a.message?tx(a.message):tx(a)}catch{return""}}).filter(Boolean).join("; ")||e.name||"AggregateError"}var It=class e extends Error{static from(t,a,o,r,l,n){let s=t.message;!s&&v.isArray(t.errors)&&t.errors.length&&(s=z1(t));let u=new e(s,a||t.code,o,r,l);return Object.defineProperty(u,"cause",{__proto__:null,value:t,writable:!0,enumerable:!1,configurable:!0}),u.name=t.name,t.status!=null&&u.status==null&&(u.status=t.status),n&&Object.assign(u,n),u}constructor(t,a,o,r,l){super(t),Object.defineProperty(this,"message",{__proto__:null,value:t,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,a&&(this.code=a),o&&(this.config=o),r&&(this.request=r),l&&(this.response=l,this.status=l.status)}toJSON(){let t=this.config,a=t&&v.hasOwnProp(t,"redact")?t.redact:void 0,o=v.isArray(a)&&a.length>0?_1(t,a):v.toJSONObject(t);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:o,code:this.code,status:this.status}}};It.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";It.ERR_BAD_OPTION="ERR_BAD_OPTION";It.ECONNABORTED="ECONNABORTED";It.ETIMEDOUT="ETIMEDOUT";It.ECONNREFUSED="ECONNREFUSED";It.ERR_NETWORK="ERR_NETWORK";It.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";It.ERR_DEPRECATED="ERR_DEPRECATED";It.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";It.ERR_BAD_REQUEST="ERR_BAD_REQUEST";It.ERR_CANCELED="ERR_CANCELED";It.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";It.ERR_INVALID_URL="ERR_INVALID_URL";It.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var D=It;var ar=null;var zm=100;function _m(e){return v.isPlainObject(e)||v.isArray(e)}function ax(e){return v.endsWith(e,"[]")?e.slice(0,-2):e}function qm(e,t,a){return e?e.concat(t).map(function(r,l){return r=ax(r),!a&&l?"["+r+"]":r}).join(a?".":""):t}function H1(e){return v.isArray(e)&&!e.some(_m)}var F1=v.toFlatObject(v,{},null,function(t){return/^is[A-Z]/.test(t)});function G1(e,t,a){if(!v.isObject(e))throw new TypeError("target must be an object");t=t||new(ar||FormData),a=v.toFlatObject(a,{metaTokens:!0,dots:!1,indexes:!1},!1,function(m,h){return!v.isUndefined(h[m])});let o=a.metaTokens,r=a.visitor||S,l=a.dots,n=a.indexes,s=a.Blob||typeof Blob<"u"&&Blob,u=a.maxDepth===void 0?zm:a.maxDepth,i=s&&v.isSpecCompliantForm(t),c=[];if(!v.isFunction(r))throw new TypeError("visitor must be a function");function d(f){if(f===null)return"";if(v.isDate(f))return f.toISOString();if(v.isBoolean(f))return f.toString();if(!i&&v.isBlob(f))throw new D("Blob is not supported. Use a Buffer instead.");if(v.isArrayBuffer(f)||v.isTypedArray(f)){if(i&&typeof s=="function")return new s([f]);if(ar&&ar.isBufferAvailable())return ar.from(f);throw new D("Blob is not supported. Use a Buffer instead.",D.ERR_NOT_SUPPORT)}return f}function p(f){if(f>u)throw new D("Object is too deeply nested ("+f+" levels). Max depth: "+u,D.ERR_FORM_DATA_DEPTH_EXCEEDED)}function g(f,m){if(u===1/0)return JSON.stringify(f);let h=[];return JSON.stringify(f,function(k,w){if(!v.isObject(w))return w;for(;h.length&&h[h.length-1]!==this;)h.pop();return h.push(w),p(m+h.length-1),w})}function S(f,m,h){let b=f;if(v.isReactNative(t)&&v.isReactNativeBlob(f))return t.append(qm(h,m,l),d(f)),!1;if(f&&!h&&typeof f=="object"){if(v.endsWith(m,"{}"))m=o?m:m.slice(0,-2),f=g(f,1);else if(v.isArray(f)&&H1(f)||(v.isFileList(f)||v.endsWith(m,"[]"))&&(b=v.toArray(f)))return m=ax(m),b.forEach(function(w,L){!(v.isUndefined(w)||w===null)&&t.append(n===!0?qm([m],L,l):n===null?m:m+"[]",d(w))}),!1}return _m(f)?!0:(t.append(qm(h,m,l),d(f)),!1)}let y=Object.assign(F1,{defaultVisitor:S,convertValue:d,isVisitable:_m});function x(f,m,h=0){if(!v.isUndefined(f)){if(p(h),c.indexOf(f)!==-1)throw new Error("Circular reference detected in "+m.join("."));c.push(f),v.forEach(f,function(k,w){(!(v.isUndefined(k)||k===null)&&r.call(t,k,v.isString(w)?w.trim():w,m,y))===!0&&x(k,m?m.concat(w):[w],h+1)}),c.pop()}}if(!v.isObject(e))throw new TypeError("data must be an object");return x(e),t}var or=G1;function ox(e){let t={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(e).replace(/[!'()~]|%20/g,function(o){return t[o]})}function rx(e,t){this._pairs=[],e&&or(e,this,t)}var lx=rx.prototype;lx.append=function(t,a){this._pairs.push([t,a])};lx.toString=function(t){let a=t?o=>t.call(this,o,ox):ox;return this._pairs.map(function(r){return a(r[0])+"="+a(r[1])},"").join("&")};var oc=rx;function V1(e){return encodeURIComponent(e).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function Es(e,t,a){if(!t)return e;e=e||"";let o=v.isFunction(a)?{serialize:a}:a,r=v.getSafeProp(o,"encode")||V1,l=v.getSafeProp(o,"serialize"),n;if(l?n=l(t,o):n=v.isURLSearchParams(t)?t.toString():new oc(t,o).toString(r),n){let s=e.indexOf("#");s!==-1&&(e=e.slice(0,s)),e+=(e.indexOf("?")===-1?"?":"&")+n}return e}var Hm=class{constructor(){this.handlers=[]}use(t,a,o){return this.handlers.push({fulfilled:t,rejected:a,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(t){this.handlers[t]&&(this.handlers[t]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(t){v.forEach(this.handlers,function(o){o!==null&&t(o)})}},Fm=Hm;var Kl={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0};var nx=typeof URLSearchParams<"u"?URLSearchParams:oc;var sx=typeof FormData<"u"?FormData:null;var ux=typeof Blob<"u"?Blob:null;var ix={isBrowser:!0,classes:{URLSearchParams:nx,FormData:sx,Blob:ux},protocols:["http","https","file","blob","url","data"]};var jm={};j0(jm,{hasBrowserEnv:()=>Vm,hasStandardBrowserEnv:()=>j1,hasStandardBrowserWebWorkerEnv:()=>X1,navigator:()=>Gm,origin:()=>Q1});var Vm=typeof window<"u"&&typeof document<"u",Gm=typeof navigator=="object"&&navigator||void 0,j1=Vm&&(!Gm||["ReactNative","NativeScript","NS"].indexOf(Gm.product)<0),X1=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",Q1=Vm&&window.location.href||"http://localhost";var Fe={...jm,...ix};function Xm(e,t){return or(e,new Fe.classes.URLSearchParams,{visitor:function(a,o,r,l){return Fe.isNode&&v.isBuffer(a)?(this.append(o,a.toString("base64")),!1):l.defaultVisitor.apply(this,arguments)},...t})}var cx=zm;function dx(e){if(e>cx)throw new D("FormData field is too deeply nested ("+e+" levels). Max depth: "+cx,D.ERR_FORM_DATA_DEPTH_EXCEEDED)}function W1(e){let t=[],a=/[^.[\]]+|\[([^.[\]]*)]/g,o;for(;(o=a.exec(e))!==null;)dx(t.length),t.push(o[0]==="[]"?"":o[1]||o[0]);return t}function Y1(e){let t={},a=Object.keys(e),o,r=a.length,l;for(o=0;o<r;o++)l=a[o],t[l]=e[l];return t}function K1(e){function t(a,o,r,l){dx(l);let n=a[l++];if(n==="__proto__")return!0;let s=Number.isFinite(+n),u=l>=a.length;return n=!n&&v.isArray(r)?r.length:n,u?(v.hasOwnProp(r,n)?r[n]=v.isArray(r[n])?r[n].concat(o):[r[n],o]:r[n]=o,!s):((!v.hasOwnProp(r,n)||!v.isObject(r[n]))&&(r[n]=[]),t(a,o,r[n],l)&&v.isArray(r[n])&&(r[n]=Y1(r[n])),!s)}if(v.isFormData(e)&&v.isFunction(e.entries)){let a={};return v.forEachEntry(e,(o,r)=>{t(W1(o),r,a,0)}),a}return null}var rc=K1;var Zl=(e,t)=>e!=null&&v.hasOwnProp(e,t)?e[t]:void 0;function Z1(e,t,a){if(v.isString(e))try{return(t||JSON.parse)(e),v.trim(e)}catch(o){if(o.name!=="SyntaxError")throw o}return(a||JSON.stringify)(e)}var Qm={transitional:Kl,adapter:["xhr","http","fetch"],transformRequest:[function(t,a){let o=a.getContentType()||"",r=o.indexOf("application/json")>-1,l=v.isObject(t);if(l&&v.isHTMLForm(t)&&(t=new FormData(t)),v.isFormData(t))return r?JSON.stringify(rc(t)):t;if(v.isArrayBuffer(t)||v.isBuffer(t)||v.isStream(t)||v.isFile(t)||v.isBlob(t)||v.isReadableStream(t))return t;if(v.isArrayBufferView(t))return t.buffer;if(v.isURLSearchParams(t))return a.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),t.toString();let s;if(l){let u=Zl(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return Xm(t,u).toString();if((s=v.isFileList(t))||o.indexOf("multipart/form-data")>-1){let i=Zl(this,"env"),c=i&&i.FormData;return or(s?{"files[]":t}:t,c&&new c,u)}}return l||r?(a.setContentType("application/json",!1),Z1(t)):t}],transformResponse:[function(t){let a=Zl(this,"transitional")||Qm.transitional,o=a&&a.forcedJSONParsing,r=Zl(this,"responseType"),l=r==="json";if(v.isResponse(t)||v.isReadableStream(t))return t;if(t&&v.isString(t)&&(o&&!r||l)){let s=!(a&&a.silentJSONParsing)&&l;try{return JSON.parse(t,Zl(this,"parseReviver"))}catch(u){if(s)throw u.name==="SyntaxError"?D.from(u,D.ERR_BAD_RESPONSE,this,null,Zl(this,"response")):u}}return t}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:Fe.classes.FormData,Blob:Fe.classes.Blob},validateStatus:function(t){return t>=200&&t<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};v.forEach(["delete","get","head","post","put","patch","query"],e=>{Qm.headers[e]={}});var Jl=Qm;function Ds(e,t){let a=this||Jl,o=t||a,r=We.from(o.headers),l=o.data;return v.forEach(e,function(s){l=s.call(a,l,r.normalize(),t?t.status:void 0)}),r.normalize(),l}function Ms(e){return!!(e&&e.__CANCEL__)}var Wm=class extends D{constructor(t,a,o){super(t??"canceled",D.ERR_CANCELED,a,o),this.name="CanceledError",this.__CANCEL__=!0}},Ya=Wm;function Os(e,t,a){let o=a.config.validateStatus;!a.status||!o||o(a.status)?e(a):t(new D("Request failed with status code "+a.status,a.status>=400&&a.status<500?D.ERR_BAD_REQUEST:D.ERR_BAD_RESPONSE,a.config,a.request,a))}function Ym(e){let t=/^([-+\w]{1,25}):(?:\/\/)?/.exec(e);return t&&t[1]||""}function J1(e,t){e=e||10;let a=new Array(e),o=new Array(e),r=0,l=0,n;return t=t!==void 0?t:1e3,function(u){let i=Date.now(),c=o[l];n||(n=i),a[r]=u,o[r]=i;let d=l,p=0;for(;d!==r;)p+=a[d++],d=d%e;if(r=(r+1)%e,r===l&&(l=(l+1)%e),i-n<t)return;let g=c&&i-c;return g?Math.round(p*1e3/g):void 0}}var fx=J1;function $1(e,t){let a=0,o=1e3/t,r,l,n=(i,c=Date.now())=>{a=c,r=null,l&&(clearTimeout(l),l=null),e(...i)};return[(...i)=>{let c=Date.now(),d=c-a;d>=o?n(i,c):(r=i,l||(l=setTimeout(()=>{l=null,n(r)},o-d)))},()=>r&&n(r)]}var mx=$1;var $l=(e,t,a=3)=>{let o=0,r=fx(50,250);return mx(l=>{if(!l||typeof l.loaded!="number")return;let n=l.loaded,s=l.lengthComputable?l.total:void 0,u=Math.max(0,s!=null?Math.min(n,s):n),i=Math.max(0,u-o),c=r(i);o=Math.max(o,u);let d={loaded:u,total:s,progress:s?u/s:void 0,bytes:i,rate:c||void 0,estimated:c&&s?(s-u)/c:void 0,event:l,lengthComputable:s!=null,[t?"download":"upload"]:!0};e(d)},a)},Km=(e,t)=>{let a=e!=null;return[o=>t[0]({lengthComputable:a,total:e,loaded:o}),t[1]]},Zm=(e,t=v.asap)=>(...a)=>t(()=>e(...a));var px=Fe.hasStandardBrowserEnv?((e,t)=>a=>(a=new URL(a,Fe.origin),e.protocol===a.protocol&&e.host===a.host&&(t||e.port===a.port)))(new URL(Fe.origin),Fe.navigator&&/(msie|trident)/i.test(Fe.navigator.userAgent)):()=>!0;var hx=Fe.hasStandardBrowserEnv?{write(e,t,a,o,r,l,n){if(typeof document>"u")return;let s=[`${e}=${encodeURIComponent(t)}`];v.isNumber(a)&&s.push(`expires=${new Date(a).toUTCString()}`),v.isString(o)&&s.push(`path=${o}`),v.isString(r)&&s.push(`domain=${r}`),l===!0&&s.push("secure"),v.isString(n)&&s.push(`SameSite=${n}`),document.cookie=s.join("; ")},read(e){if(typeof document>"u")return null;let t=document.cookie.split(";");for(let a=0;a<t.length;a++){let o=t[a].replace(/^\s+/,""),r=o.indexOf("=");if(r!==-1&&o.slice(0,r)===e)try{return decodeURIComponent(o.slice(r+1))}catch{return o.slice(r+1)}}return null},remove(e){this.write(e,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function Jm(e){return typeof e!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(e)}function $m(e,t){if(!t)return e;let a=e.length;for(;a>0&&e.charCodeAt(a-1)===47;)a--;return e.slice(0,a)+"/"+t.replace(/^\/+/,"")}var eR=/^https?:(?!\/\/)/i,tR=/[\t\n\r]/g;function aR(e){let t=0;for(;t<e.length&&e.charCodeAt(t)<=32;)t++;return e.slice(t)}function oR(e){return aR(e).replace(tR,"")}function rR(e){return e&&e.replace(/(^|&)([^=&]*=)?[^&]+/g,(t,a,o="")=>`${a}${o}${Ts}`)}function lR(e){let t=e.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Ts}@`),a=t.indexOf("#"),r=(a===-1?t:t.slice(0,a)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Ts}`);return a===-1?r:`${r}#${rR(t.slice(a+1))}`}function gx(e,t){if(typeof e=="string"){let a=oR(e);if(eR.test(a))throw new D(`Invalid URL ${JSON.stringify(lR(a))}: missing "//" after protocol`,D.ERR_INVALID_URL,t)}}function Bs(e,t,a,o){gx(t,o);let r=!Jm(t);return e&&(r||a===!1)?(gx(e,o),$m(e,t)):t}var yx=e=>e instanceof We?{...e}:e,nR=e=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(e).concat(Object.getOwnPropertySymbols(e).filter(t=>Object.getOwnPropertyDescriptor(e,t).enumerable)):Object.keys(e);function Pa(e,t){e=e||{},t=t||{};let a=Object.create(null);Object.defineProperty(a,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function o(c,d,p,g){return v.isPlainObject(c)&&v.isPlainObject(d)?v.merge.call({caseless:g},c,d):v.isPlainObject(d)?v.merge({},d):v.isArray(d)?d.slice():d}function r(c,d,p,g){if(v.isUndefined(d)){if(!v.isUndefined(c))return o(void 0,c,p,g)}else return o(c,d,p,g)}function l(c,d){if(!v.isUndefined(d))return o(void 0,d)}function n(c,d){if(v.isUndefined(d)){if(!v.isUndefined(c))return o(void 0,c)}else return o(void 0,d)}function s(c){let d=v.hasOwnProp(t,"transitional")?t.transitional:void 0;if(!v.isUndefined(d))if(v.isPlainObject(d)){if(v.hasOwnProp(d,c))return d[c]}else return;let p=v.hasOwnProp(e,"transitional")?e.transitional:void 0;if(v.isPlainObject(p)&&v.hasOwnProp(p,c))return p[c]}function u(c,d,p){if(v.hasOwnProp(t,p))return o(c,d);if(v.hasOwnProp(e,p))return o(void 0,c)}let i={url:l,method:l,data:l,baseURL:n,transformRequest:n,transformResponse:n,paramsSerializer:n,timeout:n,timeoutMessage:n,withCredentials:n,withXSRFToken:n,adapter:n,responseType:n,xsrfCookieName:n,xsrfHeaderName:n,onUploadProgress:n,onDownloadProgress:n,decompress:n,maxContentLength:n,maxBodyLength:n,beforeRedirect:n,transport:n,httpAgent:n,httpsAgent:n,cancelToken:n,socketPath:n,allowedSocketPaths:n,responseEncoding:n,validateStatus:u,headers:(c,d,p)=>r(yx(c),yx(d),p,!0)};return v.forEach(nR({...e,...t}),function(d){if(d==="__proto__"||d==="constructor"||d==="prototype")return;let p=v.hasOwnProp(i,d)?i[d]:r,g=v.hasOwnProp(e,d)?e[d]:void 0,S=v.hasOwnProp(t,d)?t[d]:void 0,y=p(g,S,d);v.isUndefined(y)&&p!==u||(a[d]=y)}),v.hasOwnProp(t,"validateStatus")&&v.isUndefined(t.validateStatus)&&s("validateStatusUndefinedResolves")===!1&&(v.hasOwnProp(e,"validateStatus")?a.validateStatus=o(void 0,e.validateStatus):delete a.validateStatus),a}var sR=["content-type","content-length"];function ep(e,t,a){if(a!=="content-only"){e.set(t);return}Object.entries(t||{}).forEach(([o,r])=>{sR.includes(o.toLowerCase())&&e.set(o,r)})}var uR=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16)));function iR(e){let t=Pa({},e),a=p=>v.hasOwnProp(t,p)?t[p]:void 0,o=a("data"),r=a("withXSRFToken"),l=a("xsrfHeaderName"),n=a("xsrfCookieName"),s=a("headers"),u=a("auth"),i=a("baseURL"),c=a("allowAbsoluteUrls"),d=a("url");if(t.headers=s=We.from(s),t.url=Es(Bs(i,d,c,t),a("params"),a("paramsSerializer")),u){let p=v.getSafeProp(u,"username")||"",g=v.getSafeProp(u,"password")||"";try{s.set("Authorization","Basic "+btoa(p+":"+(g?uR(g):"")))}catch(S){throw D.from(S,D.ERR_BAD_OPTION_VALUE,e)}}if(v.isFormData(o)&&(Fe.hasStandardBrowserEnv||Fe.hasStandardBrowserWebWorkerEnv||v.isReactNative(o)?s.setContentType(void 0):v.isFunction(o.getHeaders)&&ep(s,o.getHeaders(),a("formDataHeaderPolicy"))),Fe.hasStandardBrowserEnv&&(v.isFunction(r)&&(r=r(t)),r===!0||r==null&&px(t.url))){let g=l&&n&&hx.read(n);g&&s.set(l,g)}return t}var lc=iR;var cR=typeof XMLHttpRequest<"u",vx=cR&&function(e){return new Promise(function(a,o){let r=lc(e),l=r.data,n=We.from(r.headers).normalize(),{responseType:s,onUploadProgress:u,onDownloadProgress:i}=r,c,d,p,g,S;function y(){g&&g(),S&&S(),r.cancelToken&&r.cancelToken.unsubscribe(c),r.signal&&r.signal.removeEventListener("abort",c)}let x=new XMLHttpRequest;x.open(r.method.toUpperCase(),r.url,!0),x.timeout=r.timeout;function f(){if(!x)return;let h=We.from("getAllResponseHeaders"in x&&x.getAllResponseHeaders()),k={data:!s||s==="text"||s==="json"?x.responseText:x.response,status:x.status,statusText:x.statusText,headers:h,config:e,request:x};Os(function(L){a(L),y()},function(L){o(L),y()},k),x=null}"onloadend"in x?x.onloadend=f:x.onreadystatechange=function(){!x||x.readyState!==4||x.status===0&&!(x.responseURL&&x.responseURL.startsWith("file:"))||setTimeout(f)},x.onabort=function(){x&&(o(new D("Request aborted",D.ECONNABORTED,e,x)),y(),x=null)},x.onerror=function(b){let k=b&&b.message?b.message:"Network Error",w=new D(k,D.ERR_NETWORK,e,x);w.event=b||null,o(w),y(),x=null},x.ontimeout=function(){let b=r.timeout?"timeout of "+r.timeout+"ms exceeded":"timeout exceeded",k=r.transitional||Kl;r.timeoutErrorMessage&&(b=r.timeoutErrorMessage),o(new D(b,k.clarifyTimeoutError?D.ETIMEDOUT:D.ECONNABORTED,e,x)),y(),x=null},l===void 0&&n.setContentType(null),"setRequestHeader"in x&&v.forEach(tc(n),function(b,k){x.setRequestHeader(k,b)}),v.isUndefined(r.withCredentials)||(x.withCredentials=!!r.withCredentials),s&&s!=="json"&&(x.responseType=r.responseType),i&&([p,S]=$l(i,!0),x.addEventListener("progress",p)),u&&x.upload&&([d,g]=$l(u),x.upload.addEventListener("progress",d),x.upload.addEventListener("loadend",g)),(r.cancelToken||r.signal)&&(c=h=>{x&&(o(!h||h.type?new Ya(null,e,x):h),x.abort(),y(),x=null)},r.cancelToken&&r.cancelToken.subscribe(c),r.signal&&(r.signal.aborted?c():r.signal.addEventListener("abort",c)));let m=Ym(r.url);if(m&&!Fe.protocols.includes(m)){o(new D("Unsupported protocol "+m+":",D.ERR_BAD_REQUEST,e)),y();return}x.send(l||null)})};var dR=(e,t)=>{if(e=e?e.filter(Boolean):[],!t&&!e.length)return;let a=new AbortController,o=!1,r=function(u){if(!o){o=!0,n();let i=u instanceof Error?u:this.reason;a.abort(i instanceof D?i:new Ya(i instanceof Error?i.message:i))}},l=t&&setTimeout(()=>{l=null,r(new D(`timeout of ${t}ms exceeded`,D.ETIMEDOUT))},t),n=()=>{e&&(l&&clearTimeout(l),l=null,e.forEach(u=>{u.unsubscribe?u.unsubscribe(r):u.removeEventListener("abort",r)}),e=null)};e.forEach(u=>{if(!o){if(u.aborted){r.call(u);return}u.addEventListener("abort",r,{once:!0})}});let{signal:s}=a;return s.unsubscribe=()=>v.asap(n),s},kx=dR;var fR=function*(e,t){let a=e.byteLength;if(!t||a<t){yield e;return}let o=0,r;for(;o<a;)r=o+t,yield e.slice(o,r),o=r},mR=async function*(e,t){for await(let a of pR(e))yield*fR(a,t)},pR=async function*(e){if(e[Symbol.asyncIterator]){yield*e;return}let t=e.getReader();try{for(;;){let{done:a,value:o}=await t.read();if(a)break;yield o}}finally{await t.cancel()}},tp=(e,t,a,o)=>{let r=mR(e,t),l=0,n,s=u=>{n||(n=!0,o&&o(u))};return new ReadableStream({async pull(u){try{let{done:i,value:c}=await r.next();if(i){s(),u.close();return}let d=c.byteLength;if(a){let p=l+=d;a(p)}u.enqueue(new Uint8Array(c))}catch(i){throw s(i),i}},cancel(u){return s(u),r.return()}},{highWaterMark:2})};var bx=e=>e>=48&&e<=57||e>=65&&e<=70||e>=97&&e<=102,Sx=(e,t,a)=>t+2<a&&bx(e.charCodeAt(t+1))&&bx(e.charCodeAt(t+2)),xx=e=>e<=57?e-48:(e&223)-55,hR=e=>e>=65&&e<=90||e>=97&&e<=122||e>=48&&e<=57||e===43||e===47||e===45||e===95,gR=e=>e===9||e===10||e===12||e===13||e===32,yR=e=>{let t=Math.floor(e/4),a=e%4;return t*3+(a===2?1:a===3?2:0)},vR=e=>{let t=e.length,a=0;return t>0&&e.charCodeAt(t-1)===61&&(a++,t>1&&e.charCodeAt(t-2)===61&&a++),Math.floor((t-a)*3/4)},kR=e=>{let t=e.length,a=0,o=0,r=!1;for(let l=0;l<t;l++){let n=e.charCodeAt(l);if(n===37&&Sx(e,l,t)&&(n=xx(e.charCodeAt(l+1))*16+xx(e.charCodeAt(l+2)),l+=2),!gR(n)){if(n===61){o++;continue}if(!hR(n)||o>0){r=!0;continue}a++}}return r||o>2||o>0&&(a+o)%4!==0||a%4===1?vR(e):yR(a)},bR=(e,t)=>{if(!e||typeof e!="string"||!e.startsWith("data:"))return 0;let a=e.indexOf(",");if(a<0)return 0;let o=e.slice(5,a),r=e.slice(a+1);if(/;base64/i.test(o))return t(r);let n=0;for(let s=0,u=r.length;s<u;s++){let i=r.charCodeAt(s);if(i===37&&Sx(r,s,u))n+=1,s+=2;else if(i<128)n+=1;else if(i<2048)n+=2;else if(i>=55296&&i<=56319&&s+1<u){let c=r.charCodeAt(s+1);c>=56320&&c<=57343?(n+=4,s++):n+=3}else n+=3}return n};function ap(e){let t=typeof e=="string"?e.indexOf("#"):-1;return bR(t===-1?e:e.slice(0,t),kR)}var en="1.19.0";var Lx=64*1024,{isFunction:nc}=v,xR=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16))),Cx=e=>{if(!v.isString(e))return e;try{return decodeURIComponent(e)}catch{return e}},Ix=(e,...t)=>{try{return!!e(...t)}catch{return!1}},SR=e=>{let t=e.indexOf("://"),a=e;return t!==-1&&(a=a.slice(t+3)),a.includes("@")||a.includes(":")},LR=e=>{let t=v.global!==void 0&&v.global!==null?v.global:globalThis,{ReadableStream:a,TextEncoder:o}=t;e=v.merge.call({skipUndefined:!0},{Request:t.Request,Response:t.Response},e);let{fetch:r,Request:l,Response:n}=e,s=r?nc(r):typeof fetch=="function",u=nc(l),i=nc(n);if(!s)return!1;let c=s&&nc(a),d=s&&(typeof o=="function"?(f=>m=>f.encode(m))(new o):async f=>new Uint8Array(await new l(f).arrayBuffer())),p=u&&c&&Ix(()=>{let f=!1,m=new l(Fe.origin,{body:new a,method:"POST",get duplex(){return f=!0,"half"}}),h=m.headers.has("Content-Type");return m.body!=null&&m.body.cancel(),f&&!h}),g=i&&c&&Ix(()=>v.isReadableStream(new n("").body)),S={stream:g&&(f=>f.body)};s&&["text","arrayBuffer","blob","formData","stream"].forEach(f=>{!S[f]&&(S[f]=(m,h)=>{let b=m&&m[f];if(b)return b.call(m);throw new D(`Response type '${f}' is not supported`,D.ERR_NOT_SUPPORT,h)})});let y=async f=>{if(f==null)return 0;if(v.isBlob(f))return f.size;if(v.isSpecCompliantForm(f))return(await new l(Fe.origin,{method:"POST",body:f}).arrayBuffer()).byteLength;if(v.isArrayBufferView(f)||v.isArrayBuffer(f))return f.byteLength;if(v.isURLSearchParams(f)&&(f=f+""),v.isString(f))return(await d(f)).byteLength},x=async(f,m)=>{let h=v.toFiniteNumber(f.getContentLength());return h??y(m)};return async f=>{let{url:m,method:h,data:b,signal:k,cancelToken:w,timeout:L,onDownloadProgress:I,onUploadProgress:M,responseType:N,headers:H,withCredentials:oe="same-origin",fetchOptions:_,maxContentLength:O,maxBodyLength:j}=lc(f),Q=v.isNumber(O)&&O>-1,ke=v.isNumber(j)&&j>-1,z=W=>v.hasOwnProp(f,W)?f[W]:void 0,Ge=r||fetch;N=N?(N+"").toLowerCase():"text";let ie=kx([k,w&&w.toAbortSignal()],L),Y=null,se=ie&&ie.unsubscribe&&(()=>{ie.unsubscribe()}),be,Ae=null,Oe=()=>new D("Request body larger than maxBodyLength limit",D.ERR_BAD_REQUEST,f,Y);try{let W,ee=z("auth");if(ee){let F=v.getSafeProp(ee,"username")||"",me=v.getSafeProp(ee,"password")||"";W={username:F,password:me}}if(SR(m)){let F=new URL(m,Fe.origin);if(!W&&(F.username||F.password)){let me=Cx(F.username),Rt=Cx(F.password);W={username:me,password:Rt}}(F.username||F.password)&&(F.username="",F.password="",m=F.href)}if(W&&(H.delete("authorization"),H.set("Authorization","Basic "+btoa(xR((W.username||"")+":"+(W.password||""))))),Q&&typeof m=="string"&&m.startsWith("data:")&&ap(m)>O)throw new D("maxContentLength size of "+O+" exceeded",D.ERR_BAD_RESPONSE,f,Y);if(ke&&h!=="get"&&h!=="head"){let F=await y(b);if(typeof F=="number"&&isFinite(F)&&(be=F,F>j))throw Oe()}let Je=ke&&(v.isReadableStream(b)||v.isStream(b)),$t=(F,me,Rt)=>tp(F,Lx,pe=>{if(ke&&pe>j)throw Ae=Oe();me&&me(pe)},Rt);if(p&&h!=="get"&&h!=="head"&&(M||Je)){if(be=be??await x(H,b),be!==0||Je){let F=new l(m,{method:"POST",body:b,duplex:"half"}),me;if(v.isFormData(b)&&(me=F.headers.get("content-type"))&&H.setContentType(me),F.body){let[Rt,pe]=M&&Km(be,$l(Zm(M)))||[];b=$t(F.body,Rt,pe)}}}else if(Je&&!u&&c&&h!=="get"&&h!=="head")b=$t(b);else if(Je&&u&&!p&&h!=="get"&&h!=="head")throw new D("Stream request bodies are not supported by the current fetch implementation",D.ERR_NOT_SUPPORT,f,Y);v.isString(oe)||(oe=oe?"include":"omit");let ea=u&&"credentials"in l.prototype;if(v.isFormData(b)){let F=H.getContentType();F&&/^multipart\/form-data/i.test(F)&&!/boundary=/i.test(F)&&H.delete("content-type")}H.set("User-Agent","axios/"+en,!1);let Ft={..._,signal:ie,method:h.toUpperCase(),headers:tc(H.normalize()),body:b,duplex:"half",credentials:ea?oe:void 0};Y=u&&new l(m,Ft);let Be=await(u?Ge(Y,_):Ge(m,Ft)),Bt=We.from(Be.headers);if(Q){let F=v.toFiniteNumber(Bt.getContentLength());if(F!=null&&F>O)throw new D("maxContentLength size of "+O+" exceeded",D.ERR_BAD_RESPONSE,f,Y)}let za=g&&(N==="stream"||N==="response");if(g&&Be.body&&(I||Q||za&&se)){let F={};["status","statusText","headers"].forEach(At=>{F[At]=Be[At]});let me=v.toFiniteNumber(Bt.getContentLength()),[Rt,pe]=I&&Km(me,$l(Zm(I),!0))||[],Aa=0,he=At=>{if(Q&&(Aa=At,Aa>O))throw new D("maxContentLength size of "+O+" exceeded",D.ERR_BAD_RESPONSE,f,Y);Rt&&Rt(At)};Be=new n(tp(Be.body,Lx,he,()=>{pe&&pe(),se&&se()}),F)}N=N||"text";let wt=await S[v.findKey(S,N)||"text"](Be,f);if(Q&&!g&&!za){let F;if(wt!=null&&(typeof wt.byteLength=="number"?F=wt.byteLength:typeof wt.size=="number"?F=wt.size:typeof wt=="string"&&(F=typeof o=="function"?new o().encode(wt).byteLength:wt.length)),typeof F=="number"&&F>O)throw new D("maxContentLength size of "+O+" exceeded",D.ERR_BAD_RESPONSE,f,Y)}return!za&&se&&se(),await new Promise((F,me)=>{Os(F,me,{data:wt,headers:We.from(Be.headers),status:Be.status,statusText:Be.statusText,config:f,request:Y})})}catch(W){if(se&&se(),ie&&ie.aborted&&ie.reason instanceof D){let ee=ie.reason;throw ee.config=f,Y&&(ee.request=Y),W!==ee&&Object.defineProperty(ee,"cause",{__proto__:null,value:W,writable:!0,enumerable:!1,configurable:!0}),ee}if(Ae)throw Y&&!Ae.request&&(Ae.request=Y),Ae;if(W instanceof D)throw Y&&!W.request&&(W.request=Y),W;if(W&&W.name==="TypeError"&&/Load failed|fetch/i.test(W.message)){let ee=new D("Network Error",D.ERR_NETWORK,f,Y,W&&W.response);throw Object.defineProperty(ee,"cause",{__proto__:null,value:W.cause||W,writable:!0,enumerable:!1,configurable:!0}),ee}throw D.from(W,W&&W.code,f,Y,W&&W.response)}}},CR=new Map,op=e=>{let t=e&&e.env||{},{fetch:a,Request:o,Response:r}=t,l=[o,r,a],n=l.length,s=n,u,i,c=CR;for(;s--;)u=l[s],i=c.get(u),i===void 0&&c.set(u,i=s?new Map:LR(t)),c=i;return i},kD=op();var rp={http:ar,xhr:vx,fetch:{get:op}};v.forEach(rp,(e,t)=>{if(e){try{Object.defineProperty(e,"name",{__proto__:null,value:t})}catch{}Object.defineProperty(e,"adapterName",{__proto__:null,value:t})}});var wx=e=>`- ${e}`,wR=e=>v.isFunction(e)||e===null||e===!1;function RR(e,t){e=v.isArray(e)?e:[e];let{length:a}=e,o,r,l={};for(let n=0;n<a;n++){o=e[n];let s;if(r=o,!wR(o)&&(r=rp[(s=String(o)).toLowerCase()],r===void 0))throw new D(`Unknown adapter '${s}'`);if(r&&(v.isFunction(r)||(r=r.get(t))))break;l[s||"#"+n]=r}if(!r){let n=Object.entries(l).map(([u,i])=>`adapter ${u} `+(i===!1?"is not supported by the environment":"is not available in the build")),s=a?n.length>1?`since :
`+n.map(wx).join(`
`):" "+wx(n[0]):"as no adapter specified";throw new D("There is no suitable adapter to dispatch the request "+s,D.ERR_NOT_SUPPORT)}return r}var sc={getAdapter:RR,adapters:rp};function lp(e){if(e.cancelToken&&e.cancelToken.throwIfRequested(),e.signal&&e.signal.aborted)throw new Ya(null,e)}function Ps(e){return lp(e),e.headers=We.from(e.headers),e.data=Ds.call(e,e.transformRequest),["post","put","patch"].indexOf(e.method)!==-1&&e.headers.setContentType("application/x-www-form-urlencoded",!1),sc.getAdapter(e.adapter||Jl.adapter,e)(e).then(function(o){lp(e),e.response=o;try{o.data=Ds.call(e,e.transformResponse,o)}finally{delete e.response}return o.headers=We.from(o.headers),o},function(o){if(!Ms(o)&&(lp(e),o&&o.response)){e.response=o.response;try{o.response.data=Ds.call(e,e.transformResponse,o.response)}finally{delete e.response}o.response.headers=We.from(o.response.headers)}return Promise.reject(o)})}var uc={};["object","boolean","number","function","string","symbol"].forEach((e,t)=>{uc[e]=function(o){return typeof o===e||"a"+(t<1?"n ":" ")+e}});var Rx={};uc.transitional=function(t,a,o){function r(l,n){return"[Axios v"+en+"] Transitional option '"+l+"'"+n+(o?". "+o:"")}return(l,n,s)=>{if(t===!1)throw new D(r(n," has been removed"+(a?" in "+a:"")),D.ERR_DEPRECATED);return a&&!Rx[n]&&(Rx[n]=!0,console.warn(r(n," has been deprecated since v"+a+" and will be removed in the near future"))),t?t(l,n,s):!0}};uc.spelling=function(t){return(a,o)=>(console.warn(`${o} is likely a misspelling of ${t}`),!0)};function AR(e,t,a){if(typeof e!="object"||e===null)throw new D("options must be an object",D.ERR_BAD_OPTION_VALUE);let o=Object.keys(e),r=o.length;for(;r-- >0;){let l=o[r],n=Object.prototype.hasOwnProperty.call(t,l)?t[l]:void 0;if(n){let s=e[l],u=s===void 0||n(s,l,e);if(u!==!0)throw new D("option "+l+" must be "+u,D.ERR_BAD_OPTION_VALUE);continue}if(a!==!0)throw new D("Unknown option "+l,D.ERR_BAD_OPTION)}}var Us={assertOptions:AR,validators:uc};var Mt=Us.validators,tn=class{constructor(t){this.defaults=t||{},this.interceptors={request:new Fm,response:new Fm}}async request(t,a){try{return await this._request(t,a)}catch(o){if(o instanceof Error){let r={};Error.captureStackTrace?Error.captureStackTrace(r):r=new Error;let l=(()=>{if(!r.stack)return"";let n=r.stack.indexOf(`
`);return n===-1?"":r.stack.slice(n+1)})();try{if(!o.stack)o.stack=l;else if(l){let n=l.indexOf(`
`),s=n===-1?-1:l.indexOf(`
`,n+1),u=s===-1?"":l.slice(s+1);String(o.stack).endsWith(u)||(o.stack+=`
`+l)}}catch{}}throw o}}_request(t,a){typeof t=="string"?(a=a||{},a.url=t):a=t||{},a=Pa(this.defaults,a);let{transitional:o,paramsSerializer:r,headers:l}=a;o!==void 0&&Us.assertOptions(o,{silentJSONParsing:Mt.transitional(Mt.boolean),forcedJSONParsing:Mt.transitional(Mt.boolean),clarifyTimeoutError:Mt.transitional(Mt.boolean),legacyInterceptorReqResOrdering:Mt.transitional(Mt.boolean),advertiseZstdAcceptEncoding:Mt.transitional(Mt.boolean),validateStatusUndefinedResolves:Mt.transitional(Mt.boolean)},!1),r!=null&&(v.isFunction(r)?a.paramsSerializer={serialize:r}:Us.assertOptions(r,{encode:Mt.function,serialize:Mt.function},!0)),a.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?a.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:a.allowAbsoluteUrls=!0),Us.assertOptions(a,{baseUrl:Mt.spelling("baseURL"),withXsrfToken:Mt.spelling("withXSRFToken")},!0),a.method=(a.method||this.defaults.method||"get").toLowerCase();let n=l&&v.merge(l.common,l[a.method]);l&&v.forEach(["delete","get","head","post","put","patch","query","common"],S=>{delete l[S]}),a.headers=We.concat(n,l);let s=[],u=!0;this.interceptors.request.forEach(function(y){if(typeof y.runWhen=="function"&&y.runWhen(a)===!1)return;u=u&&y.synchronous;let x=a.transitional||Kl;x&&x.legacyInterceptorReqResOrdering?s.unshift(y.fulfilled,y.rejected):s.push(y.fulfilled,y.rejected)});let i=[];this.interceptors.response.forEach(function(y){i.push(y.fulfilled,y.rejected)});let c,d=0,p;if(!u){let S=[Ps.bind(this),void 0];for(S.unshift(...s),S.push(...i),p=S.length,c=Promise.resolve(a);d<p;)c=c.then(S[d++],S[d++]);return c}p=s.length;let g=a;for(;d<p;){let S=s[d++],y=s[d++];try{g=S?S(g):g}catch(x){if(!y){c=Promise.reject(x);break}try{let f=y.call(this,x);v.isThenable(f)&&(c=Promise.resolve(f).then(()=>Ps.call(this,g)))}catch(f){c=Promise.reject(f)}break}}if(!c)try{c=Ps.call(this,g)}catch(S){c=Promise.reject(S)}for(d=0,p=i.length;d<p;)c=c.then(i[d++],i[d++]);return c}getUri(t){t=Pa(this.defaults,t);let a=Bs(t.baseURL,t.url,t.allowAbsoluteUrls,t);return Es(a,t.params,t.paramsSerializer)}};v.forEach(["delete","get","head","options"],function(t){tn.prototype[t]=function(a,o){return this.request(Pa(o||{},{method:t,url:a,data:o&&v.hasOwnProp(o,"data")?o.data:void 0}))}});v.forEach(["post","put","patch","query"],function(t){function a(o){return function(l,n,s){return this.request(Pa(s||{},{method:t,headers:o?{"Content-Type":"multipart/form-data"}:{},url:l,data:n}))}}tn.prototype[t]=a(),t!=="query"&&(tn.prototype[t+"Form"]=a(!0))});var Ns=tn;var np=class e{constructor(t){if(typeof t!="function")throw new TypeError("executor must be a function.");let a;this.promise=new Promise(function(l){a=l});let o=this;this.promise.then(r=>{if(!o._listeners)return;let l=o._listeners.length;for(;l-- >0;)o._listeners[l](r);o._listeners=null}),this.promise.then=r=>{let l,n=new Promise(s=>{o.subscribe(s),l=s}).then(r);return n.cancel=function(){o.unsubscribe(l)},n},t(function(l,n,s){o.reason||(o.reason=new Ya(l,n,s),a(o.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(t){if(this.reason){t(this.reason);return}this._listeners?this._listeners.push(t):this._listeners=[t]}unsubscribe(t){if(!this._listeners)return;let a=this._listeners.indexOf(t);a!==-1&&this._listeners.splice(a,1)}toAbortSignal(){let t=new AbortController,a=o=>{t.abort(o)};return this.subscribe(a),t.signal.unsubscribe=()=>this.unsubscribe(a),t.signal}static source(){let t;return{token:new e(function(r){t=r}),cancel:t}}},Ax=np;function sp(e){return function(a){return e.apply(null,a)}}function up(e){return v.isObject(e)&&e.isAxiosError===!0}var ip={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(ip).forEach(([e,t])=>{ip[t]=e});var Tx=ip;function Ex(e){let t=new Ns(e),a=Cs(Ns.prototype.request,t);return v.extend(a,Ns.prototype,t,{allOwnKeys:!0}),v.extend(a,t,null,{allOwnKeys:!0}),a.create=function(r){return Ex(Pa(e,r))},a}var lt=Ex(Jl);lt.Axios=Ns;lt.CanceledError=Ya;lt.CancelToken=Ax;lt.isCancel=Ms;lt.VERSION=en;lt.toFormData=or;lt.AxiosError=D;lt.Cancel=lt.CanceledError;lt.all=function(t){return Promise.all(t)};lt.spread=sp;lt.isAxiosError=up;lt.mergeConfig=Pa;lt.AxiosHeaders=We;lt.formToJSON=e=>rc(v.isHTMLForm(e)?new FormData(e):e);lt.getAdapter=sc.getAdapter;lt.HttpStatusCode=Tx;lt.default=lt;var ic=lt;var{Axios:gM,AxiosError:yM,CanceledError:vM,isCancel:kM,CancelToken:bM,VERSION:xM,all:SM,Cancel:LM,isAxiosError:CM,spread:IM,toFormData:wM,AxiosHeaders:RM,HttpStatusCode:AM,formToJSON:TM,getAdapter:EM,mergeConfig:DM,create:MM}=ic;var _t=ic.create({baseURL:"/",withCredentials:!0,timeout:2e4});_t.interceptors.request.use(e=>{let t=new URL(e.url??"",window.location.origin);if(t.origin!==window.location.origin||!t.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("\u76D8\u70B9\u63A5\u53E3\u5730\u5740\u65E0\u6548");return e});_t.interceptors.response.use(e=>e,e=>((e?.response?.status===401||e?.response?.status===403&&e?.config?.method==="get")&&(String(e?.config?.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:e.response.status}))),Promise.reject(e)));function Ua(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let e=crypto.getRandomValues(new Uint8Array(16));e[6]=e[6]&15|64,e[8]=e[8]&63|128;let t=Array.from(e,a=>a.toString(16).padStart(2,"0")).join("");return[t.slice(0,8),t.slice(8,12),t.slice(12,16),t.slice(16,20),t.slice(20)].join("-")}function Ka(e,t,a){return!e.effectiveAuthorization||e.stocktakeReadOnly&&t!=="read"&&t!=="export"?!1:a?ch(e,{module:"stocktake",action:t,building:a.building,specialty:a.specialty}).allowed:dh(e,{module:"stocktake",action:t})}function xo(e,t,a){return Ka(e,t)&&a.every(o=>Ka(e,t,o.inventory))}function cc(e,t){if(!t?.latestBulk)return!1;let a=t.latestBulk.recordIds;if(!a)return xo(e,"delete",t.lines);if(a.length!==t.latestBulk.count||new Set(a).size!==a.length)return!1;let o=a.map(r=>t.lines.find(l=>l.inventory.recordId===r));return o.every(r=>!!r)&&xo(e,"delete",o)}var B=T(Z(),1);var fc=T(Z());var Dx=e=>e.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),TR=e=>e.replace(/^([A-Z])|[\s-_]+(\w)/g,(t,a,o)=>o?o.toUpperCase():a.toLowerCase()),cp=e=>{let t=TR(e);return t.charAt(0).toUpperCase()+t.slice(1)},dc=(...e)=>e.filter((t,a,o)=>!!t&&t.trim()!==""&&o.indexOf(t)===a).join(" ").trim(),Mx=e=>{for(let t in e)if(t.startsWith("aria-")||t==="role"||t==="title")return!0};var qs=T(Z());var Ox={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"};var Bx=(0,qs.forwardRef)(({color:e="currentColor",size:t=24,strokeWidth:a=2,absoluteStrokeWidth:o,className:r="",children:l,iconNode:n,...s},u)=>(0,qs.createElement)("svg",{ref:u,...Ox,width:t,height:t,stroke:e,strokeWidth:o?Number(a)*24/Number(t):a,className:dc("lucide",r),...!l&&!Mx(s)&&{"aria-hidden":"true"},...s},[...n.map(([i,c])=>(0,qs.createElement)(i,c)),...Array.isArray(l)?l:[l]]));var Ie=(e,t)=>{let a=(0,fc.forwardRef)(({className:o,...r},l)=>(0,fc.createElement)(Bx,{ref:l,iconNode:t,className:dc(`lucide-${Dx(cp(e))}`,`lucide-${e}`,o),...r}));return a.displayName=cp(e),a};var ER=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],_s=Ie("arrow-left",ER);var DR=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],zs=Ie("camera",DR);var MR=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],_r=Ie("chevron-left",MR);var OR=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],zr=Ie("chevron-right",OR);var BR=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],rr=Ie("clipboard-check",BR);var PR=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],Hs=Ie("download",PR);var UR=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],Fs=Ie("image-off",UR);var NR=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],Gs=Ie("images",NR);var qR=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],Vs=Ie("list-restart",qR);var _R=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],zt=Ie("loader-circle",_R);var zR=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],js=Ie("refresh-cw",zR);var HR=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],Xs=Ie("rotate-cw",HR);var FR=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Qs=Ie("search",FR);var GR=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],Hr=Ie("x",GR);var Fr=T(Z(),1);var Gr=T(ae(),1),dp=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",e),...t}));dp.displayName="Card";var fp=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("flex flex-col space-y-1.5 p-6",e),...t}));fp.displayName="CardHeader";var VR=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("text-2xl font-semibold leading-none tracking-tight",e),...t}));VR.displayName="CardTitle";var jR=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("text-sm text-muted-foreground",e),...t}));jR.displayName="CardDescription";var XR=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("p-6 pt-0",e),...t}));XR.displayName="CardContent";var QR=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("flex items-center p-6 pt-0",e),...t}));QR.displayName="CardFooter";var Px=T(ae(),1),WR=Yi("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function Vr({className:e,variant:t,color:a,asChild:o=!1,...r}){return(0,Px.jsx)(o?Wi:"span",{"data-slot":"badge",className:rt(WR({variant:t,color:a}),e),...r})}var lr=T(ae(),1);function Ux({title:e,updatedAt:t,actions:a}){return(0,lr.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,lr.jsxs)("div",{className:"flex items-center gap-3",children:[(0,lr.jsx)(rr,{"aria-hidden":"true",className:"size-7"}),(0,lr.jsxs)("div",{children:[(0,lr.jsx)("h1",{className:"text-xl font-semibold",children:e}),(0,lr.jsxs)("p",{className:"text-xs text-blue-100",children:["\u6570\u636E\u66F4\u65B0\u65F6\u95F4\uFF1A",t]})]})]}),a]})}var an="/api/inventory-management/stocktake";function mp(e,t,a){let o=new URLSearchParams({...e,id:t,variant:a,browse:"1"});return`${an}/photo?${o}`}async function Nx(e,t,a,o,r){let l=new FormData;for(let[s,u]of Object.entries({...e,source:a,clientMutationId:o}))l.append(s,u);l.append("file",t);let{data:n}=await _t({url:`${an}/photo`,method:"POST",data:l,timeout:9e4,signal:r});if(typeof n?.id!="string"||!n.id||n.source!==a||typeof n.uploadedAt!="string"||!Number.isFinite(Date.parse(n.uploadedAt))||typeof n.uploadedBy!="string"||!n.uploadedBy)throw new Error("\u672A\u53D6\u5F97\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5");return n}async function Ws(e,t){return(await _t({url:`${an}/${e}`,method:"GET",params:t,timeout:2e4})).data}async function on(e,t,a=2e4){return(await _t({url:`${an}/${e}`,method:"POST",data:t,timeout:a})).data}async function qx(e){let t=await _t({url:`${an}/people`,method:"GET",params:{query:e,limit:30},timeout:6e4});if(!Array.isArray(t.data))throw new Error("\u76D8\u70B9\u4EBA\u5458\u641C\u7D22\u8FD4\u56DE\u683C\u5F0F\u65E0\u6548");return t.data}var pp=e=>Ws("overview",{month:e,browse:"1"});async function _x(e,t,a,o,r=!1){let{data:l}=await _t.get(`${an}/pending-quantities`,{params:{month:e,building:t,scope:a,browse:"1",...r&&{refresh:"1"}},signal:o,timeout:3e4});if(!Array.isArray(l?.rows)||!Number.isSafeInteger(l.unavailable))throw new Error("\u53F0\u8D26\u6570\u636E\u6682\u672A\u8BFB\u5230");return l}var zx=(e,t,a)=>Ws("export",{month:e,building:t,scope:a});async function Ys(e,t,a="sample"){let o=await Ws("sheet",{browse:"1",month:e,building:t,scope:a});if(o===""||o===null)return null;if(!o||typeof o!="object"||!Array.isArray(o.lines))throw new Error("\u76D8\u70B9\u6E05\u5355\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");if(o.month!==e||o.building!==t||(o.scope??"sample")!==a)throw new Error("\u8FD4\u56DE\u7684\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u3001\u697C\u680B\u6216\u76D8\u70B9\u7C7B\u578B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u91CD\u8BD5");return o.scope?o:{...o,scope:a}}var Hx=e=>on("generate",e),Fx=e=>Ws("bulk-status",{id:e.id,month:e.month,building:e.building});async function hp(e,t){let a=Date.now()+12e4;for(;;){if(t?.(e),e.status==="error")throw new Error(e.error||"\u6279\u91CF\u786E\u8BA4\u5931\u8D25\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u8BD5");if(e.status==="success"){let o=await Ys(e.month,e.building,"review");if(!o)throw new Error("\u6279\u91CF\u786E\u8BA4\u7ED3\u679C\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u65B0\u67E5\u8BE2");return o}if(!["queued","running"].includes(e.status))throw new Error("\u6279\u91CF\u786E\u8BA4\u4EFB\u52A1\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38");if(Date.now()>=a)throw new Error("\u4EFB\u52A1\u4ECD\u5728\u540E\u53F0\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u67E5\u8BE2\u539F\u4EFB\u52A1\u7ED3\u679C");await new Promise(o=>setTimeout(o,2e3));try{e=await Fx(e)}catch{throw new Error("\u4EFB\u52A1\u7ED3\u679C\u67E5\u8BE2\u5931\u8D25\uFF0C\u539F\u4EFB\u52A1\u7EE7\u7EED\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u65B0\u67E5\u8BE2")}}}async function Gx(e,t){let a;try{a=await on("bulk-confirm",e)}catch(o){try{a=await Fx({...e,id:e.clientMutationId})}catch{throw o}}return"lines"in a&&Array.isArray(a.lines)?a:hp(a,t)}var Vx=e=>on("bulk-undo",e),jx=(e,t,a)=>Ws("sync-status",{month:e,building:t,scope:a}),Xx=e=>on("retry-sync",e);async function Qx(e,t){try{return await on(e,t,35e3)}catch(a){let o=a;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(o?.code||"")&&o?.name!=="TimeoutError"&&![502,503,504].includes(o?.response?.status||0))throw a;let r=await Ys(t.month,t.building,t.scope).catch(()=>null),l=r?.lines.find(n=>n.inventory.recordId===t.recordId);if(r&&l?.version===t.expectedVersion+1&&l.sync?.clientMutationId===t.clientMutationId&&l.sync.version===l.version)return{line:l,sheetVersion:r.version};throw a}}var Wx=e=>on("complete",e);function Zx(e){return JSON.stringify([e.accountId||e.principalFingerprint||"",e.impersonation?.actorAccountId||"",e.authorizationVersion??null,e.role,e.purchaseBuilding,e.buildings||[],e.specialties||[],e.effectiveAuthorization||null,e.personalRules||[]])}var YR="inventory-stocktake-drafts:v1:";function KR(e){let t=2166136261;for(let a=0;a<e.length;a++)t=Math.imul(t^e.charCodeAt(a),16777619);return(t>>>0).toString(16)}function So(e){return!!(e&&typeof e=="object"&&!Array.isArray(e))}function gp(e){return!So(e)||typeof e.quantity!="string"||e.quantity.length>100||typeof e.note!="string"||e.note.length>1e3||typeof e.dirty!="boolean"||e.baseVersion!==void 0&&(!Number.isSafeInteger(e.baseVersion)||e.baseVersion<0)||e.quantityUnit!==void 0&&typeof e.quantityUnit!="string"||e.person!==null&&(!So(e.person)||typeof e.person.recordId!="string"||typeof e.person.openId!="string"||typeof e.person.name!="string")?!1:e.retry===null||So(e.retry)&&typeof e.retry.signature=="string"&&So(e.retry.request)&&typeof e.retry.request.clientMutationId=="string"&&!!e.retry.request.clientMutationId}function Yx(e,t){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(e))return!1;if(!t.retry)return!0;try{let[a,o]=JSON.parse(t.retry.signature),{clientMutationId:r,...l}=t.retry.request;return["draft","confirm","refresh-line"].includes(a)&&JSON.stringify(o)===JSON.stringify(l)&&e===`${l.scope||"sample"}:${l.month}:${l.building}:${l.recordId}`}catch{return!1}}function Kx(e,t){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(e)||!So(t))return!1;if(t.retry!==null){if(!So(t.retry)||!So(t.retry.request)||typeof t.retry.signature!="string")return!1;let{clientMutationId:a,...o}=t.retry.request;if(typeof a!="string"||!a||!Number.isSafeInteger(o.expectedVersion)||!Array.isArray(o.lines)||!o.lines.length||o.scope!=="review"||e!==`bulk:review:${o.month}:${o.building}`||JSON.stringify(o)!==t.retry.signature)return!1}return t.accepted!==null&&(!So(t.accepted)||typeof t.accepted.id!="string"||!t.accepted.id||e!==`bulk:review:${t.accepted.month}:${t.accepted.building}`||!["queued","running","success","error"].includes(t.accepted.status))?!1:!!(t.retry||t.accepted)}var ct=class extends Map{constructor(a,o){super();Ja(this,"errors",new Map);Ja(this,"blocked",new Map);Ja(this,"tasks",new Map);Ja(this,"owner");Ja(this,"permission");Ja(this,"prefix");Ja(this,"storage");Ja(this,"hasIdentity");this.hasIdentity=!!(a.accountId||a.principalFingerprint),this.owner=JSON.stringify([a.accountId||a.principalFingerprint||"",a.impersonation?.actorAccountId||""]),this.permission=JSON.stringify([a.authorizationVersion??null,a.role,a.purchaseBuilding,a.buildings||[],a.specialties||[],a.effectiveAuthorization||null,a.personalRules||[]]);let r=YR+encodeURIComponent(this.owner)+":";this.prefix=r+KR(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!a.accountId&&!a.principalFingerprint))try{for(let l=0;l<this.storage.length;l++){let n=this.storage.key(l);if(n?.startsWith(r))try{let s=JSON.parse(this.storage.getItem(n)||"null");if(!So(s)||s.version!==1||s.owner!==this.owner||typeof s.key!="string")throw new Error("invalid");if(s.permission!==this.permission){this.blocked.set(s.key,[...this.blocked.get(s.key)||[],n]);continue}if(n!==this.prefix+encodeURIComponent(s.key))throw new Error("invalid");if(s.key.startsWith("bulk:")&&Kx(s.key,s.value))this.tasks.set(s.key,s.value);else if(gp(s.value)&&Yx(s.key,s.value))super.set(s.key,s.value);else throw new Error("invalid")}catch{this.errors.set("*","\u76D8\u70B9\u6062\u590D\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\u540E\u7EE7\u7EED")}}}catch{this.errors.set("*","\u672C\u6D4F\u89C8\u5668\u6682\u4E0D\u80FD\u8BFB\u53D6\u76D8\u70B9\u8349\u7A3F\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u540E\u91CD\u8BD5")}}issue(a){return this.errors.get("*")||this.errors.get(a)||(this.blocked.has(a)?"\u8BE5\u6761\u76D8\u70B9\u6709\u6743\u9650\u53D8\u66F4\u524D\u7684\u672A\u5B8C\u6210\u8BF7\u6C42\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559":"")}recoveryBlocked(a){return this.errors.has("*")||this.blocked.has(a)}write(a,o){if(!this.recoveryBlocked(a))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let r=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:a,value:o});if(r.length>2e6)throw new Error("too large");let l=this.prefix+encodeURIComponent(a);if(this.storage.setItem(l,r),this.storage.getItem(l)!==r)throw new Error("readback");this.errors.delete(a)}catch{this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u672A\u80FD\u5B89\u5168\u4FDD\u5B58\u5230\u6D4F\u89C8\u5668\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u5E76\u91CD\u8BD5\uFF1B\u672C\u6B21\u4E0D\u4F1A\u63D0\u4EA4")}}set(a,o){return!gp(o)||!Yx(a,o)?(this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u683C\u5F0F\u65E0\u6548\uFF0C\u672A\u63D0\u4EA4"),this):(this.write(a,o),super.set(a,o),this)}delete(a){if(this.recoveryBlocked(a))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(a);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(a)}catch{return this.errors.set(a,"\u672C\u5730\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),!1}return super.delete(a)}canDiscardObsoleteDraft(a){let o=this.blocked.get(a);if(!o?.length||!this.storage||this.errors.has("*")||a.startsWith("bulk:"))return!1;try{return o.every(r=>{let l=JSON.parse(this.storage.getItem(r)||"null");return l?.owner===this.owner&&l.key===a&&gp(l.value)&&l.value.retry===null})}catch{return!1}}discardObsoleteDraft(a){if(!this.canDiscardObsoleteDraft(a))return!1;try{for(let o of this.blocked.get(a)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(a),this.errors.delete(a),!0}catch{return!1}}clearConfirmed(a){try{for(let o of this.blocked.get(a)||[])this.storage?.removeItem(o);this.blocked.delete(a)}catch{this.errors.set(a,"\u5DF2\u786E\u8BA4\u7ED3\u679C\u7684\u65E7\u6062\u590D\u8BB0\u5F55\u6E05\u7406\u5931\u8D25\uFF0C\u8BF7\u5237\u65B0\u6838\u5BF9");return}this.delete(a)}saveTask(a,o){if(!Kx(a,o)){this.errors.set(a,"\u539F\u6279\u91CF\u76D8\u70B9\u8BF7\u6C42\u683C\u5F0F\u65E0\u6CD5\u6838\u9A8C\uFF0C\u5DF2\u4FDD\u7559\u539F\u8BB0\u5F55");return}this.write(a,o),this.tasks.set(a,o)}readTask(a){return this.issue(a)?null:this.tasks.get(a)||null}deleteTask(a){this.delete(a),this.tasks.delete(a)}assertSaved(a){let o=this.issue(a);if(o)throw new Error(o);if(!this.storage)throw new Error("\u76D8\u70B9\u8BF7\u6C42\u65E0\u6CD5\u5B89\u5168\u4FDD\u5B58\uFF0C\u672C\u6B21\u672A\u63D0\u4EA4")}};function Jx(e,t,a,o){return a||{signature:JSON.stringify([e,t]),request:{...t,clientMutationId:o()}}}function $x(e,t,a,o){if(a.status==="confirmed"){e instanceof ct?e.clearConfirmed(t):e.delete(t);return}let r=fu(a,o);r?e.set(t,{...o,baseVersion:a.version,quantityUnit:a.inventory.unit,dirty:r,retry:null}):e.delete(t)}function eS(e,t,a){return!a||e.get(t)?.retry||e instanceof ct&&e.recoveryBlocked(t)?!1:(e.delete(t),!e.has(t)&&!(e instanceof ct&&e.issue(t)))}var nt=T(Z(),1);function ZR(e){return e?.status==="error"&&e.error==="\u5386\u53F2\u56DE\u6267\u5F85\u6838\u5BF9\uFF0C\u672A\u52A0\u5165\u706F\u5854\u540C\u6B65\u961F\u5217"}function tS(e){return ZR(e.sync)?"historical":e.sync?.version===e.version?e.sync.status:"pending"}var da=T(Z(),1);var Na=T(ae(),1);function mc({value:e,onChange:t,search:a,disabled:o,label:r}){let[l,n]=(0,da.useState)(""),[s,u]=(0,da.useState)([]),[i,c]=(0,da.useState)("idle"),[d,p]=(0,da.useState)(!1),[g,S]=(0,da.useState)(0),y=(0,da.useRef)(0),x=(0,da.useId)();return(0,da.useEffect)(()=>{e&&(n(""),p(!1))},[e]),(0,da.useEffect)(()=>{let f=++y.current;if(!d||e||!l.trim()){c("idle");return}c("loading"),u([]);let m=window.setTimeout(()=>{a(l.trim()).then(h=>{y.current===f&&(u(h),c("ready"))}).catch(()=>{y.current===f&&c("error")})},180);return()=>{window.clearTimeout(m),y.current===f&&y.current++}},[l,d,e,a,g]),(0,Na.jsxs)("div",{className:"stocktake-person",onBlur:f=>{f.currentTarget.contains(f.relatedTarget)||p(!1)},children:[(0,Na.jsx)(Ba,{"aria-label":r,role:"combobox","aria-expanded":d&&!e&&!!l.trim(),"aria-controls":x,"aria-autocomplete":"list",value:e?.name??l,disabled:o,placeholder:"\u59D3\u540D / \u5DE5\u53F7",autoComplete:"off",onFocus:()=>p(!0),onKeyDown:f=>{f.key==="Escape"&&p(!1)},onChange:f=>{y.current++,n(f.target.value),p(!0),t(null)}}),d&&!e&&l.trim()&&(0,Na.jsxs)("div",{id:x,className:"stocktake-person-results",role:"listbox","aria-label":"\u5728\u804C\u5458\u5DE5",children:[i==="loading"&&(0,Na.jsx)("p",{role:"status",children:"\u67E5\u627E\u4E2D\u2026"}),i==="error"&&(0,Na.jsx)("button",{type:"button",onClick:()=>S(f=>f+1),children:"\u641C\u7D22\u5931\u8D25\uFF0C\u91CD\u8BD5"}),i==="ready"&&(s.length?s.map(f=>(0,Na.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{y.current++,t(f),n(""),p(!1)},children:[(0,Na.jsx)("span",{children:f.name}),(0,Na.jsx)("small",{children:[f.employeeNo,f.building,f.position].filter(Boolean).join(" \xB7 ")})]},`${f.recordId}:${f.openId}`)):(0,Na.jsx)("p",{children:"\u65E0\u5339\u914D\u5728\u804C\u5458\u5DE5"}))]})]})}var vt=T(Z(),1);var Yr=T(Z(),1),k0=T(Ln(),1);var De=T(Z(),1);var ZO=!!(typeof window<"u"&&window.document&&window.document.createElement);function Za(e,t,{checkForDefaultPrevented:a=!0}={}){return function(r){if(e?.(r),a===!1||!r.defaultPrevented)return t?.(r)}}var Ia=T(Z(),1),yp=T(ae(),1);function aS(e,t){let a=Ia.createContext(t),o=l=>{let{children:n,...s}=l,u=Ia.useMemo(()=>s,Object.values(s));return(0,yp.jsx)(a.Provider,{value:u,children:n})};o.displayName=e+"Provider";function r(l){let n=Ia.useContext(a);if(n)return n;if(t!==void 0)return t;throw new Error(`\`${l}\` must be used within \`${e}\``)}return[o,r]}function oS(e,t=[]){let a=[];function o(l,n){let s=Ia.createContext(n),u=a.length;a=[...a,n];let i=d=>{let{scope:p,children:g,...S}=d,y=p?.[e]?.[u]||s,x=Ia.useMemo(()=>S,Object.values(S));return(0,yp.jsx)(y.Provider,{value:x,children:g})};i.displayName=l+"Provider";function c(d,p){let g=p?.[e]?.[u]||s,S=Ia.useContext(g);if(S)return S;if(n!==void 0)return n;throw new Error(`\`${d}\` must be used within \`${l}\``)}return[i,c]}let r=()=>{let l=a.map(n=>Ia.createContext(n));return function(s){let u=s?.[e]||l;return Ia.useMemo(()=>({[`__scope${e}`]:{...s,[e]:u}}),[s,u])}};return r.scopeName=e,[o,JR(r,...t)]}function JR(...e){let t=e[0];if(e.length===1)return t;let a=()=>{let o=e.map(r=>({useScope:r(),scopeName:r.scopeName}));return function(l){let n=o.reduce((s,{useScope:u,scopeName:i})=>{let d=u(l)[`__scope${i}`];return{...s,...d}},{});return Ia.useMemo(()=>({[`__scope${t.scopeName}`]:n}),[n])}};return a.scopeName=t.scopeName,a}var vp=T(Z(),1);var rS=T(Z(),1),Lo=globalThis?.document?rS.useLayoutEffect:()=>{};var $R=vp[" useId ".trim().toString()]||(()=>{}),eA=0;function pc(e){let[t,a]=vp.useState($R());return Lo(()=>{e||a(o=>o??String(eA++))},[e]),e||(t?`radix-${t}`:"")}var wa=T(Z(),1);var hc=T(Z(),1);var tA=wa[" useInsertionEffect ".trim().toString()]||Lo;function lS({prop:e,defaultProp:t,onChange:a=()=>{},caller:o}){let[r,l,n]=aA({defaultProp:t,onChange:a}),s=e!==void 0,u=s?e:r;{let c=wa.useRef(e!==void 0);wa.useEffect(()=>{let d=c.current;d!==s&&console.warn(`${o} is changing from ${d?"controlled":"uncontrolled"} to ${s?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),c.current=s},[s,o])}let i=wa.useCallback(c=>{if(s){let d=oA(c)?c(e):c;d!==e&&n.current?.(d)}else l(c)},[s,e,l,n]);return[u,i]}function aA({defaultProp:e,onChange:t}){let[a,o]=wa.useState(e),r=wa.useRef(a),l=wa.useRef(t);return tA(()=>{l.current=t},[t]),wa.useEffect(()=>{r.current!==a&&(l.current?.(a),r.current=a)},[a,r]),[a,o,l]}function oA(e){return typeof e=="function"}var rB=Symbol("RADIX:SYNC_STATE");var Ve=T(Z(),1);var sS=T(Z(),1),uS=T(Ln(),1);var dt=T(Z(),1);var gc=T(ae(),1);function nS(e){let t=rA(e),a=dt.forwardRef((o,r)=>{let{children:l,...n}=o,s=dt.Children.toArray(l),u=s.find(nA);if(u){let i=u.props.children,c=s.map(d=>d===u?dt.Children.count(i)>1?dt.Children.only(null):dt.isValidElement(i)?i.props.children:null:d);return(0,gc.jsx)(t,{...n,ref:r,children:dt.isValidElement(i)?dt.cloneElement(i,void 0,c):null})}return(0,gc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function rA(e){let t=dt.forwardRef((a,o)=>{let{children:r,...l}=a;if(dt.isValidElement(r)){let n=uA(r),s=sA(l,r.props);return r.type!==dt.Fragment&&(s.ref=o?Br(o,n):n),dt.cloneElement(r,s)}return dt.Children.count(r)>1?dt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var lA=Symbol("radix.slottable");function nA(e){return dt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===lA}function sA(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function uA(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var iS=T(ae(),1),iA=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],fa=iA.reduce((e,t)=>{let a=nS(`Primitive.${t}`),o=sS.forwardRef((r,l)=>{let{asChild:n,...s}=r,u=n?a:t;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,iS.jsx)(u,{...s,ref:l})});return o.displayName=`Primitive.${t}`,{...e,[t]:o}},{});function cS(e,t){e&&uS.flushSync(()=>e.dispatchEvent(t))}var rn=T(Z(),1);function nr(e){let t=rn.useRef(e);return rn.useEffect(()=>{t.current=e}),rn.useMemo(()=>(...a)=>t.current?.(...a),[])}var dS=T(Z(),1);function fS(e,t=globalThis?.document){let a=nr(e);dS.useEffect(()=>{let o=r=>{r.key==="Escape"&&a(r)};return t.addEventListener("keydown",o,{capture:!0}),()=>t.removeEventListener("keydown",o,{capture:!0})},[a,t])}var bp=T(ae(),1),cA="DismissableLayer",kp="dismissableLayer.update",dA="dismissableLayer.pointerDownOutside",fA="dismissableLayer.focusOutside",mS,hS=Ve.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),xp=Ve.forwardRef((e,t)=>{let{disableOutsidePointerEvents:a=!1,onEscapeKeyDown:o,onPointerDownOutside:r,onFocusOutside:l,onInteractOutside:n,onDismiss:s,...u}=e,i=Ve.useContext(hS),[c,d]=Ve.useState(null),p=c?.ownerDocument??globalThis?.document,[,g]=Ve.useState({}),S=Oa(t,L=>d(L)),y=Array.from(i.layers),[x]=[...i.layersWithOutsidePointerEventsDisabled].slice(-1),f=y.indexOf(x),m=c?y.indexOf(c):-1,h=i.layersWithOutsidePointerEventsDisabled.size>0,b=m>=f,k=hA(L=>{let I=L.target,M=[...i.branches].some(N=>N.contains(I));!b||M||(r?.(L),n?.(L),L.defaultPrevented||s?.())},p),w=gA(L=>{let I=L.target;[...i.branches].some(N=>N.contains(I))||(l?.(L),n?.(L),L.defaultPrevented||s?.())},p);return fS(L=>{m===i.layers.size-1&&(o?.(L),!L.defaultPrevented&&s&&(L.preventDefault(),s()))},p),Ve.useEffect(()=>{if(c)return a&&(i.layersWithOutsidePointerEventsDisabled.size===0&&(mS=p.body.style.pointerEvents,p.body.style.pointerEvents="none"),i.layersWithOutsidePointerEventsDisabled.add(c)),i.layers.add(c),pS(),()=>{a&&i.layersWithOutsidePointerEventsDisabled.size===1&&(p.body.style.pointerEvents=mS)}},[c,p,a,i]),Ve.useEffect(()=>()=>{c&&(i.layers.delete(c),i.layersWithOutsidePointerEventsDisabled.delete(c),pS())},[c,i]),Ve.useEffect(()=>{let L=()=>g({});return document.addEventListener(kp,L),()=>document.removeEventListener(kp,L)},[]),(0,bp.jsx)(fa.div,{...u,ref:S,style:{pointerEvents:h?b?"auto":"none":void 0,...e.style},onFocusCapture:Za(e.onFocusCapture,w.onFocusCapture),onBlurCapture:Za(e.onBlurCapture,w.onBlurCapture),onPointerDownCapture:Za(e.onPointerDownCapture,k.onPointerDownCapture)})});xp.displayName=cA;var mA="DismissableLayerBranch",pA=Ve.forwardRef((e,t)=>{let a=Ve.useContext(hS),o=Ve.useRef(null),r=Oa(t,o);return Ve.useEffect(()=>{let l=o.current;if(l)return a.branches.add(l),()=>{a.branches.delete(l)}},[a.branches]),(0,bp.jsx)(fa.div,{...e,ref:r})});pA.displayName=mA;function hA(e,t=globalThis?.document){let a=nr(e),o=Ve.useRef(!1),r=Ve.useRef(()=>{});return Ve.useEffect(()=>{let l=s=>{if(s.target&&!o.current){let i=function(){gS(dA,a,c,{discrete:!0})};var u=i;let c={originalEvent:s};s.pointerType==="touch"?(t.removeEventListener("click",r.current),r.current=i,t.addEventListener("click",r.current,{once:!0})):i()}else t.removeEventListener("click",r.current);o.current=!1},n=window.setTimeout(()=>{t.addEventListener("pointerdown",l)},0);return()=>{window.clearTimeout(n),t.removeEventListener("pointerdown",l),t.removeEventListener("click",r.current)}},[t,a]),{onPointerDownCapture:()=>o.current=!0}}function gA(e,t=globalThis?.document){let a=nr(e),o=Ve.useRef(!1);return Ve.useEffect(()=>{let r=l=>{l.target&&!o.current&&gS(fA,a,{originalEvent:l},{discrete:!1})};return t.addEventListener("focusin",r),()=>t.removeEventListener("focusin",r)},[t,a]),{onFocusCapture:()=>o.current=!0,onBlurCapture:()=>o.current=!1}}function pS(){let e=new CustomEvent(kp);document.dispatchEvent(e)}function gS(e,t,a,{discrete:o}){let r=a.originalEvent.target,l=new CustomEvent(e,{bubbles:!1,cancelable:!0,detail:a});t&&r.addEventListener(e,t,{once:!0}),o?cS(r,l):r.dispatchEvent(l)}var Ra=T(Z(),1);var xS=T(ae(),1),Sp="focusScope.autoFocusOnMount",Lp="focusScope.autoFocusOnUnmount",yS={bubbles:!1,cancelable:!0},yA="FocusScope",Cp=Ra.forwardRef((e,t)=>{let{loop:a=!1,trapped:o=!1,onMountAutoFocus:r,onUnmountAutoFocus:l,...n}=e,[s,u]=Ra.useState(null),i=nr(r),c=nr(l),d=Ra.useRef(null),p=Oa(t,y=>u(y)),g=Ra.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Ra.useEffect(()=>{if(o){let m=function(w){if(g.paused||!s)return;let L=w.target;s.contains(L)?d.current=L:sr(d.current,{select:!0})},h=function(w){if(g.paused||!s)return;let L=w.relatedTarget;L!==null&&(s.contains(L)||sr(d.current,{select:!0}))},b=function(w){if(document.activeElement===document.body)for(let I of w)I.removedNodes.length>0&&sr(s)};var y=m,x=h,f=b;document.addEventListener("focusin",m),document.addEventListener("focusout",h);let k=new MutationObserver(b);return s&&k.observe(s,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",m),document.removeEventListener("focusout",h),k.disconnect()}}},[o,s,g.paused]),Ra.useEffect(()=>{if(s){kS.add(g);let y=document.activeElement;if(!s.contains(y)){let f=new CustomEvent(Sp,yS);s.addEventListener(Sp,i),s.dispatchEvent(f),f.defaultPrevented||(vA(LA(SS(s)),{select:!0}),document.activeElement===y&&sr(s))}return()=>{s.removeEventListener(Sp,i),setTimeout(()=>{let f=new CustomEvent(Lp,yS);s.addEventListener(Lp,c),s.dispatchEvent(f),f.defaultPrevented||sr(y??document.body,{select:!0}),s.removeEventListener(Lp,c),kS.remove(g)},0)}}},[s,i,c,g]);let S=Ra.useCallback(y=>{if(!a&&!o||g.paused)return;let x=y.key==="Tab"&&!y.altKey&&!y.ctrlKey&&!y.metaKey,f=document.activeElement;if(x&&f){let m=y.currentTarget,[h,b]=kA(m);h&&b?!y.shiftKey&&f===b?(y.preventDefault(),a&&sr(h,{select:!0})):y.shiftKey&&f===h&&(y.preventDefault(),a&&sr(b,{select:!0})):f===m&&y.preventDefault()}},[a,o,g.paused]);return(0,xS.jsx)(fa.div,{tabIndex:-1,...n,ref:p,onKeyDown:S})});Cp.displayName=yA;function vA(e,{select:t=!1}={}){let a=document.activeElement;for(let o of e)if(sr(o,{select:t}),document.activeElement!==a)return}function kA(e){let t=SS(e),a=vS(t,e),o=vS(t.reverse(),e);return[a,o]}function SS(e){let t=[],a=document.createTreeWalker(e,NodeFilter.SHOW_ELEMENT,{acceptNode:o=>{let r=o.tagName==="INPUT"&&o.type==="hidden";return o.disabled||o.hidden||r?NodeFilter.FILTER_SKIP:o.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;a.nextNode();)t.push(a.currentNode);return t}function vS(e,t){for(let a of e)if(!bA(a,{upTo:t}))return a}function bA(e,{upTo:t}){if(getComputedStyle(e).visibility==="hidden")return!0;for(;e;){if(t!==void 0&&e===t)return!1;if(getComputedStyle(e).display==="none")return!0;e=e.parentElement}return!1}function xA(e){return e instanceof HTMLInputElement&&"select"in e}function sr(e,{select:t=!1}={}){if(e&&e.focus){let a=document.activeElement;e.focus({preventScroll:!0}),e!==a&&xA(e)&&t&&e.select()}}var kS=SA();function SA(){let e=[];return{add(t){let a=e[0];t!==a&&a?.pause(),e=bS(e,t),e.unshift(t)},remove(t){e=bS(e,t),e[0]?.resume()}}}function bS(e,t){let a=[...e],o=a.indexOf(t);return o!==-1&&a.splice(o,1),a}function LA(e){return e.filter(t=>t.tagName!=="A")}var yc=T(Z(),1),LS=T(Ln(),1);var CS=T(ae(),1),CA="Portal",Ip=yc.forwardRef((e,t)=>{let{container:a,...o}=e,[r,l]=yc.useState(!1);Lo(()=>l(!0),[]);let n=a||r&&globalThis?.document?.body;return n?LS.default.createPortal((0,CS.jsx)(fa.div,{...o,ref:t}),n):null});Ip.displayName=CA;var Zt=T(Z(),1);var IS=T(Z(),1);function IA(e,t){return IS.useReducer((a,o)=>t[a][o]??a,e)}var Ks=e=>{let{present:t,children:a}=e,o=wA(t),r=typeof a=="function"?a({present:o.isPresent}):Zt.Children.only(a),l=Oa(o.ref,RA(r));return typeof a=="function"||o.isPresent?Zt.cloneElement(r,{ref:l}):null};Ks.displayName="Presence";function wA(e){let[t,a]=Zt.useState(),o=Zt.useRef(null),r=Zt.useRef(e),l=Zt.useRef("none"),n=e?"mounted":"unmounted",[s,u]=IA(n,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return Zt.useEffect(()=>{let i=vc(o.current);l.current=s==="mounted"?i:"none"},[s]),Lo(()=>{let i=o.current,c=r.current;if(c!==e){let p=l.current,g=vc(i);e?u("MOUNT"):g==="none"||i?.display==="none"?u("UNMOUNT"):u(c&&p!==g?"ANIMATION_OUT":"UNMOUNT"),r.current=e}},[e,u]),Lo(()=>{if(t){let i,c=t.ownerDocument.defaultView??window,d=g=>{let y=vc(o.current).includes(CSS.escape(g.animationName));if(g.target===t&&y&&(u("ANIMATION_END"),!r.current)){let x=t.style.animationFillMode;t.style.animationFillMode="forwards",i=c.setTimeout(()=>{t.style.animationFillMode==="forwards"&&(t.style.animationFillMode=x)})}},p=g=>{g.target===t&&(l.current=vc(o.current))};return t.addEventListener("animationstart",p),t.addEventListener("animationcancel",d),t.addEventListener("animationend",d),()=>{c.clearTimeout(i),t.removeEventListener("animationstart",p),t.removeEventListener("animationcancel",d),t.removeEventListener("animationend",d)}}else u("ANIMATION_END")},[t,u]),{isPresent:["mounted","unmountSuspended"].includes(s),ref:Zt.useCallback(i=>{o.current=i?getComputedStyle(i):null,a(i)},[])}}function vc(e){return e?.animationName||"none"}function RA(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var RS=T(Z(),1),wp=0;function AS(){RS.useEffect(()=>{let e=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",e[0]??wS()),document.body.insertAdjacentElement("beforeend",e[1]??wS()),wp++,()=>{wp===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(t=>t.remove()),wp--}},[])}function wS(){let e=document.createElement("span");return e.setAttribute("data-radix-focus-guard",""),e.tabIndex=0,e.style.outline="none",e.style.opacity="0",e.style.position="fixed",e.style.pointerEvents="none",e}var Jt=function(){return Jt=Object.assign||function(t){for(var a,o=1,r=arguments.length;o<r;o++){a=arguments[o];for(var l in a)Object.prototype.hasOwnProperty.call(a,l)&&(t[l]=a[l])}return t},Jt.apply(this,arguments)};function kc(e,t){var a={};for(var o in e)Object.prototype.hasOwnProperty.call(e,o)&&t.indexOf(o)<0&&(a[o]=e[o]);if(e!=null&&typeof Object.getOwnPropertySymbols=="function")for(var r=0,o=Object.getOwnPropertySymbols(e);r<o.length;r++)t.indexOf(o[r])<0&&Object.prototype.propertyIsEnumerable.call(e,o[r])&&(a[o[r]]=e[o[r]]);return a}function TS(e,t,a){if(a||arguments.length===2)for(var o=0,r=t.length,l;o<r;o++)(l||!(o in t))&&(l||(l=Array.prototype.slice.call(t,0,o)),l[o]=t[o]);return e.concat(l||Array.prototype.slice.call(t))}var Cc=T(Z());var Ot=T(Z());var jr="right-scroll-bar-position",Xr="width-before-scroll-bar",Rp="with-scroll-bars-hidden",Ap="--removed-body-scroll-bar-size";function bc(e,t){return typeof e=="function"?e(t):e&&(e.current=t),e}var ES=T(Z());function DS(e,t){var a=(0,ES.useState)(function(){return{value:e,callback:t,facade:{get current(){return a.value},set current(o){var r=a.value;r!==o&&(a.value=o,a.callback(o,r))}}}})[0];return a.callback=t,a.facade}var xc=T(Z());var AA=typeof window<"u"?xc.useLayoutEffect:xc.useEffect,MS=new WeakMap;function Tp(e,t){var a=DS(t||null,function(o){return e.forEach(function(r){return bc(r,o)})});return AA(function(){var o=MS.get(a);if(o){var r=new Set(o),l=new Set(e),n=a.current;r.forEach(function(s){l.has(s)||bc(s,null)}),l.forEach(function(s){r.has(s)||bc(s,n)})}MS.set(a,e)},[e]),a}function TA(e){return e}function EA(e,t){t===void 0&&(t=TA);var a=[],o=!1,r={read:function(){if(o)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return a.length?a[a.length-1]:e},useMedium:function(l){var n=t(l,o);return a.push(n),function(){a=a.filter(function(s){return s!==n})}},assignSyncMedium:function(l){for(o=!0;a.length;){var n=a;a=[],n.forEach(l)}a={push:function(s){return l(s)},filter:function(){return a}}},assignMedium:function(l){o=!0;var n=[];if(a.length){var s=a;a=[],s.forEach(l),n=a}var u=function(){var c=n;n=[],c.forEach(l)},i=function(){return Promise.resolve().then(u)};i(),a={push:function(c){n.push(c),i()},filter:function(c){return n=n.filter(c),a}}}};return r}function Ep(e){e===void 0&&(e={});var t=EA(null);return t.options=Jt({async:!0,ssr:!1},e),t}var OS=T(Z()),BS=function(e){var t=e.sideCar,a=kc(e,["sideCar"]);if(!t)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var o=t.read();if(!o)throw new Error("Sidecar medium not found");return OS.createElement(o,Jt({},a))};BS.isSideCarExport=!0;function Dp(e,t){return e.useMedium(t),BS}var Sc=Ep();var Mp=function(){},Zs=Ot.forwardRef(function(e,t){var a=Ot.useRef(null),o=Ot.useState({onScrollCapture:Mp,onWheelCapture:Mp,onTouchMoveCapture:Mp}),r=o[0],l=o[1],n=e.forwardProps,s=e.children,u=e.className,i=e.removeScrollBar,c=e.enabled,d=e.shards,p=e.sideCar,g=e.noRelative,S=e.noIsolation,y=e.inert,x=e.allowPinchZoom,f=e.as,m=f===void 0?"div":f,h=e.gapMode,b=kc(e,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),k=p,w=Tp([a,t]),L=Jt(Jt({},b),r);return Ot.createElement(Ot.Fragment,null,c&&Ot.createElement(k,{sideCar:Sc,removeScrollBar:i,shards:d,noRelative:g,noIsolation:S,inert:y,setCallbacks:l,allowPinchZoom:!!x,lockRef:a,gapMode:h}),n?Ot.cloneElement(Ot.Children.only(s),Jt(Jt({},L),{ref:w})):Ot.createElement(m,Jt({},L,{className:u,ref:w}),s))});Zs.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};Zs.classNames={fullWidth:Xr,zeroRight:jr};var _e=T(Z());var nn=T(Z());var NS=T(Z());var PS;var US=function(){if(PS)return PS;if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function DA(){if(!document)return null;var e=document.createElement("style");e.type="text/css";var t=US();return t&&e.setAttribute("nonce",t),e}function MA(e,t){e.styleSheet?e.styleSheet.cssText=t:e.appendChild(document.createTextNode(t))}function OA(e){var t=document.head||document.getElementsByTagName("head")[0];t.appendChild(e)}var Op=function(){var e=0,t=null;return{add:function(a){e==0&&(t=DA())&&(MA(t,a),OA(t)),e++},remove:function(){e--,!e&&t&&(t.parentNode&&t.parentNode.removeChild(t),t=null)}}};var Bp=function(){var e=Op();return function(t,a){NS.useEffect(function(){return e.add(t),function(){e.remove()}},[t&&a])}};var Js=function(){var e=Bp(),t=function(a){var o=a.styles,r=a.dynamic;return e(o,r),null};return t};var BA={left:0,top:0,right:0,gap:0},Pp=function(e){return parseInt(e||"",10)||0},PA=function(e){var t=window.getComputedStyle(document.body),a=t[e==="padding"?"paddingLeft":"marginLeft"],o=t[e==="padding"?"paddingTop":"marginTop"],r=t[e==="padding"?"paddingRight":"marginRight"];return[Pp(a),Pp(o),Pp(r)]},Up=function(e){if(e===void 0&&(e="margin"),typeof window>"u")return BA;var t=PA(e),a=document.documentElement.clientWidth,o=window.innerWidth;return{left:t[0],top:t[1],right:t[2],gap:Math.max(0,o-a+t[2]-t[0])}};var UA=Js(),ln="data-scroll-locked",NA=function(e,t,a,o){var r=e.left,l=e.top,n=e.right,s=e.gap;return a===void 0&&(a="margin"),`
  .`.concat(Rp,` {
   overflow: hidden `).concat(o,`;
   padding-right: `).concat(s,"px ").concat(o,`;
  }
  body[`).concat(ln,`] {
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
  
  .`).concat(jr,` {
    right: `).concat(s,"px ").concat(o,`;
  }
  
  .`).concat(Xr,` {
    margin-right: `).concat(s,"px ").concat(o,`;
  }
  
  .`).concat(jr," .").concat(jr,` {
    right: 0 `).concat(o,`;
  }
  
  .`).concat(Xr," .").concat(Xr,` {
    margin-right: 0 `).concat(o,`;
  }
  
  body[`).concat(ln,`] {
    `).concat(Ap,": ").concat(s,`px;
  }
`)},qS=function(){var e=parseInt(document.body.getAttribute(ln)||"0",10);return isFinite(e)?e:0},qA=function(){nn.useEffect(function(){return document.body.setAttribute(ln,(qS()+1).toString()),function(){var e=qS()-1;e<=0?document.body.removeAttribute(ln):document.body.setAttribute(ln,e.toString())}},[])},Np=function(e){var t=e.noRelative,a=e.noImportant,o=e.gapMode,r=o===void 0?"margin":o;qA();var l=nn.useMemo(function(){return Up(r)},[r]);return nn.createElement(UA,{styles:NA(l,!t,r,a?"":"!important")})};var qp=!1;if(typeof window<"u")try{$s=Object.defineProperty({},"passive",{get:function(){return qp=!0,!0}}),window.addEventListener("test",$s,$s),window.removeEventListener("test",$s,$s)}catch{qp=!1}var $s,Qr=qp?{passive:!1}:!1;var _A=function(e){return e.tagName==="TEXTAREA"},_S=function(e,t){if(!(e instanceof Element))return!1;var a=window.getComputedStyle(e);return a[t]!=="hidden"&&!(a.overflowY===a.overflowX&&!_A(e)&&a[t]==="visible")},zA=function(e){return _S(e,"overflowY")},HA=function(e){return _S(e,"overflowX")},_p=function(e,t){var a=t.ownerDocument,o=t;do{typeof ShadowRoot<"u"&&o instanceof ShadowRoot&&(o=o.host);var r=zS(e,o);if(r){var l=HS(e,o),n=l[1],s=l[2];if(n>s)return!0}o=o.parentNode}while(o&&o!==a.body);return!1},FA=function(e){var t=e.scrollTop,a=e.scrollHeight,o=e.clientHeight;return[t,a,o]},GA=function(e){var t=e.scrollLeft,a=e.scrollWidth,o=e.clientWidth;return[t,a,o]},zS=function(e,t){return e==="v"?zA(t):HA(t)},HS=function(e,t){return e==="v"?FA(t):GA(t)},VA=function(e,t){return e==="h"&&t==="rtl"?-1:1},FS=function(e,t,a,o,r){var l=VA(e,window.getComputedStyle(t).direction),n=l*o,s=a.target,u=t.contains(s),i=!1,c=n>0,d=0,p=0;do{if(!s)break;var g=HS(e,s),S=g[0],y=g[1],x=g[2],f=y-x-l*S;(S||f)&&zS(e,s)&&(d+=f,p+=S);var m=s.parentNode;s=m&&m.nodeType===Node.DOCUMENT_FRAGMENT_NODE?m.host:m}while(!u&&s!==document.body||u&&(t.contains(s)||t===s));return(c&&(r&&Math.abs(d)<1||!r&&n>d)||!c&&(r&&Math.abs(p)<1||!r&&-n>p))&&(i=!0),i};var Lc=function(e){return"changedTouches"in e?[e.changedTouches[0].clientX,e.changedTouches[0].clientY]:[0,0]},GS=function(e){return[e.deltaX,e.deltaY]},VS=function(e){return e&&"current"in e?e.current:e},jA=function(e,t){return e[0]===t[0]&&e[1]===t[1]},XA=function(e){return`
  .block-interactivity-`.concat(e,` {pointer-events: none;}
  .allow-interactivity-`).concat(e,` {pointer-events: all;}
`)},QA=0,sn=[];function jS(e){var t=_e.useRef([]),a=_e.useRef([0,0]),o=_e.useRef(),r=_e.useState(QA++)[0],l=_e.useState(Js)[0],n=_e.useRef(e);_e.useEffect(function(){n.current=e},[e]),_e.useEffect(function(){if(e.inert){document.body.classList.add("block-interactivity-".concat(r));var y=TS([e.lockRef.current],(e.shards||[]).map(VS),!0).filter(Boolean);return y.forEach(function(x){return x.classList.add("allow-interactivity-".concat(r))}),function(){document.body.classList.remove("block-interactivity-".concat(r)),y.forEach(function(x){return x.classList.remove("allow-interactivity-".concat(r))})}}},[e.inert,e.lockRef.current,e.shards]);var s=_e.useCallback(function(y,x){if("touches"in y&&y.touches.length===2||y.type==="wheel"&&y.ctrlKey)return!n.current.allowPinchZoom;var f=Lc(y),m=a.current,h="deltaX"in y?y.deltaX:m[0]-f[0],b="deltaY"in y?y.deltaY:m[1]-f[1],k,w=y.target,L=Math.abs(h)>Math.abs(b)?"h":"v";if("touches"in y&&L==="h"&&w.type==="range")return!1;var I=window.getSelection(),M=I&&I.anchorNode,N=M?M===w||M.contains(w):!1;if(N)return!1;var H=_p(L,w);if(!H)return!0;if(H?k=L:(k=L==="v"?"h":"v",H=_p(L,w)),!H)return!1;if(!o.current&&"changedTouches"in y&&(h||b)&&(o.current=k),!k)return!0;var oe=o.current||k;return FS(oe,x,y,oe==="h"?h:b,!0)},[]),u=_e.useCallback(function(y){var x=y;if(!(!sn.length||sn[sn.length-1]!==l)){var f="deltaY"in x?GS(x):Lc(x),m=t.current.filter(function(k){return k.name===x.type&&(k.target===x.target||x.target===k.shadowParent)&&jA(k.delta,f)})[0];if(m&&m.should){x.cancelable&&x.preventDefault();return}if(!m){var h=(n.current.shards||[]).map(VS).filter(Boolean).filter(function(k){return k.contains(x.target)}),b=h.length>0?s(x,h[0]):!n.current.noIsolation;b&&x.cancelable&&x.preventDefault()}}},[]),i=_e.useCallback(function(y,x,f,m){var h={name:y,delta:x,target:f,should:m,shadowParent:WA(f)};t.current.push(h),setTimeout(function(){t.current=t.current.filter(function(b){return b!==h})},1)},[]),c=_e.useCallback(function(y){a.current=Lc(y),o.current=void 0},[]),d=_e.useCallback(function(y){i(y.type,GS(y),y.target,s(y,e.lockRef.current))},[]),p=_e.useCallback(function(y){i(y.type,Lc(y),y.target,s(y,e.lockRef.current))},[]);_e.useEffect(function(){return sn.push(l),e.setCallbacks({onScrollCapture:d,onWheelCapture:d,onTouchMoveCapture:p}),document.addEventListener("wheel",u,Qr),document.addEventListener("touchmove",u,Qr),document.addEventListener("touchstart",c,Qr),function(){sn=sn.filter(function(y){return y!==l}),document.removeEventListener("wheel",u,Qr),document.removeEventListener("touchmove",u,Qr),document.removeEventListener("touchstart",c,Qr)}},[]);var g=e.removeScrollBar,S=e.inert;return _e.createElement(_e.Fragment,null,S?_e.createElement(l,{styles:XA(r)}):null,g?_e.createElement(Np,{noRelative:e.noRelative,gapMode:e.gapMode}):null)}function WA(e){for(var t=null;e!==null;)e instanceof ShadowRoot&&(t=e.host,e=e.host),e=e.parentNode;return t}var XS=Dp(Sc,jS);var QS=Cc.forwardRef(function(e,t){return Cc.createElement(Zs,Jt({},e,{ref:t,sideCar:XS}))});QS.classNames=Zs.classNames;var zp=QS;var YA=function(e){if(typeof document>"u")return null;var t=Array.isArray(e)?e[0]:e;return t.ownerDocument.body},un=new WeakMap,Ic=new WeakMap,wc={},Hp=0,WS=function(e){return e&&(e.host||WS(e.parentNode))},KA=function(e,t){return t.map(function(a){if(e.contains(a))return a;var o=WS(a);return o&&e.contains(o)?o:(console.error("aria-hidden",a,"in not contained inside",e,". Doing nothing"),null)}).filter(function(a){return!!a})},ZA=function(e,t,a,o){var r=KA(t,Array.isArray(e)?e:[e]);wc[a]||(wc[a]=new WeakMap);var l=wc[a],n=[],s=new Set,u=new Set(r),i=function(d){!d||s.has(d)||(s.add(d),i(d.parentNode))};r.forEach(i);var c=function(d){!d||u.has(d)||Array.prototype.forEach.call(d.children,function(p){if(s.has(p))c(p);else try{var g=p.getAttribute(o),S=g!==null&&g!=="false",y=(un.get(p)||0)+1,x=(l.get(p)||0)+1;un.set(p,y),l.set(p,x),n.push(p),y===1&&S&&Ic.set(p,!0),x===1&&p.setAttribute(a,"true"),S||p.setAttribute(o,"true")}catch(f){console.error("aria-hidden: cannot operate on ",p,f)}})};return c(t),s.clear(),Hp++,function(){n.forEach(function(d){var p=un.get(d)-1,g=l.get(d)-1;un.set(d,p),l.set(d,g),p||(Ic.has(d)||d.removeAttribute(o),Ic.delete(d)),g||d.removeAttribute(a)}),Hp--,Hp||(un=new WeakMap,un=new WeakMap,Ic=new WeakMap,wc={})}},YS=function(e,t,a){a===void 0&&(a="data-aria-hidden");var o=Array.from(Array.isArray(e)?e:[e]),r=t||YA(e);return r?(o.push.apply(o,Array.from(r.querySelectorAll("[aria-live], script"))),ZA(o,r,a,"aria-hidden")):function(){return null}};var ft=T(Z(),1);var Rc=T(ae(),1);function KS(e){let t=JA(e),a=ft.forwardRef((o,r)=>{let{children:l,...n}=o,s=ft.Children.toArray(l),u=s.find(e2);if(u){let i=u.props.children,c=s.map(d=>d===u?ft.Children.count(i)>1?ft.Children.only(null):ft.isValidElement(i)?i.props.children:null:d);return(0,Rc.jsx)(t,{...n,ref:r,children:ft.isValidElement(i)?ft.cloneElement(i,void 0,c):null})}return(0,Rc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function JA(e){let t=ft.forwardRef((a,o)=>{let{children:r,...l}=a;if(ft.isValidElement(r)){let n=a2(r),s=t2(l,r.props);return r.type!==ft.Fragment&&(s.ref=o?Br(o,n):n),ft.cloneElement(r,s)}return ft.Children.count(r)>1?ft.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var $A=Symbol("radix.slottable");function e2(e){return ft.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===$A}function t2(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function a2(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var we=T(ae(),1),Tc="Dialog",[ZS,tU]=oS(Tc),[o2,qa]=ZS(Tc),JS=e=>{let{__scopeDialog:t,children:a,open:o,defaultOpen:r,onOpenChange:l,modal:n=!0}=e,s=De.useRef(null),u=De.useRef(null),[i,c]=lS({prop:o,defaultProp:r??!1,onChange:l,caller:Tc});return(0,we.jsx)(o2,{scope:t,triggerRef:s,contentRef:u,contentId:pc(),titleId:pc(),descriptionId:pc(),open:i,onOpenChange:c,onOpenToggle:De.useCallback(()=>c(d=>!d),[c]),modal:n,children:a})};JS.displayName=Tc;var $S="DialogTrigger",r2=De.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=qa($S,a),l=Oa(t,r.triggerRef);return(0,we.jsx)(fa.button,{type:"button","aria-haspopup":"dialog","aria-expanded":r.open,"aria-controls":r.contentId,"data-state":Vp(r.open),...o,ref:l,onClick:Za(e.onClick,r.onOpenToggle)})});r2.displayName=$S;var Fp="DialogPortal",[l2,e0]=ZS(Fp,{forceMount:void 0}),t0=e=>{let{__scopeDialog:t,forceMount:a,children:o,container:r}=e,l=qa(Fp,t);return(0,we.jsx)(l2,{scope:t,forceMount:a,children:De.Children.map(o,n=>(0,we.jsx)(Ks,{present:a||l.open,children:(0,we.jsx)(Ip,{asChild:!0,container:r,children:n})}))})};t0.displayName=Fp;var Ac="DialogOverlay",a0=De.forwardRef((e,t)=>{let a=e0(Ac,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=qa(Ac,e.__scopeDialog);return l.modal?(0,we.jsx)(Ks,{present:o||l.open,children:(0,we.jsx)(s2,{...r,ref:t})}):null});a0.displayName=Ac;var n2=KS("DialogOverlay.RemoveScroll"),s2=De.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=qa(Ac,a);return(0,we.jsx)(zp,{as:n2,allowPinchZoom:!0,shards:[r.contentRef],children:(0,we.jsx)(fa.div,{"data-state":Vp(r.open),...o,ref:t,style:{pointerEvents:"auto",...o.style}})})}),Wr="DialogContent",o0=De.forwardRef((e,t)=>{let a=e0(Wr,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=qa(Wr,e.__scopeDialog);return(0,we.jsx)(Ks,{present:o||l.open,children:l.modal?(0,we.jsx)(u2,{...r,ref:t}):(0,we.jsx)(i2,{...r,ref:t})})});o0.displayName=Wr;var u2=De.forwardRef((e,t)=>{let a=qa(Wr,e.__scopeDialog),o=De.useRef(null),r=Oa(t,a.contentRef,o);return De.useEffect(()=>{let l=o.current;if(l)return YS(l)},[]),(0,we.jsx)(r0,{...e,ref:r,trapFocus:a.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:Za(e.onCloseAutoFocus,l=>{l.preventDefault(),a.triggerRef.current?.focus()}),onPointerDownOutside:Za(e.onPointerDownOutside,l=>{let n=l.detail.originalEvent,s=n.button===0&&n.ctrlKey===!0;(n.button===2||s)&&l.preventDefault()}),onFocusOutside:Za(e.onFocusOutside,l=>l.preventDefault())})}),i2=De.forwardRef((e,t)=>{let a=qa(Wr,e.__scopeDialog),o=De.useRef(!1),r=De.useRef(!1);return(0,we.jsx)(r0,{...e,ref:t,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:l=>{e.onCloseAutoFocus?.(l),l.defaultPrevented||(o.current||a.triggerRef.current?.focus(),l.preventDefault()),o.current=!1,r.current=!1},onInteractOutside:l=>{e.onInteractOutside?.(l),l.defaultPrevented||(o.current=!0,l.detail.originalEvent.type==="pointerdown"&&(r.current=!0));let n=l.target;a.triggerRef.current?.contains(n)&&l.preventDefault(),l.detail.originalEvent.type==="focusin"&&r.current&&l.preventDefault()}})}),r0=De.forwardRef((e,t)=>{let{__scopeDialog:a,trapFocus:o,onOpenAutoFocus:r,onCloseAutoFocus:l,...n}=e,s=qa(Wr,a),u=De.useRef(null),i=Oa(t,u);return AS(),(0,we.jsxs)(we.Fragment,{children:[(0,we.jsx)(Cp,{asChild:!0,loop:!0,trapped:o,onMountAutoFocus:r,onUnmountAutoFocus:l,children:(0,we.jsx)(xp,{role:"dialog",id:s.contentId,"aria-describedby":s.descriptionId,"aria-labelledby":s.titleId,"data-state":Vp(s.open),...n,ref:i,onDismiss:()=>s.onOpenChange(!1)})}),(0,we.jsxs)(we.Fragment,{children:[(0,we.jsx)(c2,{titleId:s.titleId}),(0,we.jsx)(f2,{contentRef:u,descriptionId:s.descriptionId})]})]})}),Gp="DialogTitle",l0=De.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=qa(Gp,a);return(0,we.jsx)(fa.h2,{id:r.titleId,...o,ref:t})});l0.displayName=Gp;var n0="DialogDescription",s0=De.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=qa(n0,a);return(0,we.jsx)(fa.p,{id:r.descriptionId,...o,ref:t})});s0.displayName=n0;var u0="DialogClose",i0=De.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=qa(u0,a);return(0,we.jsx)(fa.button,{type:"button",...o,ref:t,onClick:Za(e.onClick,()=>r.onOpenChange(!1))})});i0.displayName=u0;function Vp(e){return e?"open":"closed"}var c0="DialogTitleWarning",[aU,d0]=aS(c0,{contentName:Wr,titleName:Gp,docsSlug:"dialog"}),c2=({titleId:e})=>{let t=d0(c0),a=`\`${t.contentName}\` requires a \`${t.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${t.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${t.docsSlug}`;return De.useEffect(()=>{e&&(document.getElementById(e)||console.error(a))},[a,e]),null},d2="DialogDescriptionWarning",f2=({contentRef:e,descriptionId:t})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${d0(d2).contentName}}.`;return De.useEffect(()=>{let r=e.current?.getAttribute("aria-describedby");t&&r&&(document.getElementById(t)||console.warn(o))},[o,e,t]),null},f0=JS;var m0=t0,p0=a0,h0=o0,g0=l0,y0=s0,v0=i0;var Ht=T(ae(),1);function cn({...e}){return(0,Ht.jsx)(f0,{"data-slot":"dialog",...e})}function p2({...e}){let t=Yr.useContext(Ss);return t?(0,Ht.jsx)(m0,{"data-slot":"dialog-portal",container:t,...e}):null}function h2({children:e}){let t=Yr.useContext(Ss),[a,o]=Yr.useState(!1);return Yr.useEffect(()=>o(!0),[]),a&&t?(0,k0.createPortal)(e,t):null}function g2({className:e,...t}){return(0,Ht.jsx)(p0,{"data-slot":"dialog-overlay",className:rt("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",e),...t})}function dn({className:e,children:t,showCloseButton:a=!0,singleContainer:o=!1,...r}){return(0,Ht.jsxs)(o?h2:p2,{"data-slot":"dialog-portal",children:[(0,Ht.jsx)(g2,{}),(0,Ht.jsxs)(h0,{"data-slot":"dialog-content",className:rt("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",e),...r,children:[t,a&&(0,Ht.jsxs)(v0,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Ht.jsx)(Hr,{}),(0,Ht.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function b0({className:e,...t}){return(0,Ht.jsx)("div",{"data-slot":"dialog-header",className:rt("flex flex-col gap-2 text-center sm:text-left",e),...t})}function Ec({className:e,...t}){return(0,Ht.jsx)("div",{"data-slot":"dialog-footer",className:rt("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",e),...t})}function fn({className:e,...t}){return(0,Ht.jsx)(g0,{"data-slot":"dialog-title",className:rt("text-lg leading-none font-semibold",e),...t})}function mn({className:e,...t}){return(0,Ht.jsx)(y0,{"data-slot":"dialog-description",className:rt("text-muted-foreground text-sm",e),...t})}var ne=T(ae(),1),jp="image/jpeg,image/png,image/webp",y2={camera:"\u62CD\u7167\u5165\u53E3",album:"\u76F8\u518C\u6216\u6587\u4EF6",paste:"\u526A\u8D34\u677F",drop:"\u62D6\u653E"};function v2(e){let t=e;return t?.response?.status===400&&t.response.data?.detail==="Bad Request"?"\u7167\u7247\u8BF7\u6C42\u683C\u5F0F\u672A\u88AB\u63A5\u6536\uFF0C\u8BF7\u91CD\u65B0\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||[502,504].includes(t?.response?.status||0)?"\u6682\u672A\u6536\u5230\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u70B9\u51FB\u91CD\u8BD5\u4E0A\u4F20\u3002":pt(e)}function L0({target:e,name:t,photos:a=[],canUpload:o,onBusy:r,onPhotoSaved:l,children:n}){let s=(0,vt.useRef)(null),u=(0,vt.useRef)(null),i=(0,vt.useRef)(null),[c,d]=(0,vt.useState)(!1),[p,g]=(0,vt.useState)(!1),[S,y]=(0,vt.useState)([]),[x,f]=(0,vt.useState)(""),[m,h]=(0,vt.useState)(""),[b,k]=(0,vt.useState)(null),w=a.length>=6,L=w?`\u5DF2\u8FBE\u5230\u6BCF\u6761 ${6} \u5F20\u7167\u7247\u4E0A\u9650`:void 0,I=!o||c||w||S.length>0;(0,vt.useEffect)(()=>()=>i.current?.abort(),[]);async function M(_){if(!o||i.current||!_.length)return;let O=new AbortController;i.current=O,d(!0),f(""),h(""),y([]),r(!0);let j=0;try{for(;j<_.length;j++){let Q=_[j],ke=await Nx(e,Q.file,Q.source,Q.id,O.signal);l(e,ke)}h(`\u5DF2\u4FDD\u5B58 ${_.length} \u5F20`)}catch(Q){O.signal.aborted||(y(_.slice(j)),f(`${_[j].file.name}\uFF1A${v2(Q)}`))}finally{i.current=null,d(!1),r(!1)}}function N(_,O){if(!_.length||I||i.current)return;if(h(""),_.length+a.length>6){f(`\u6BCF\u6761\u8BB0\u5F55\u6700\u591A ${6} \u5F20\uFF0C\u8FD8\u53EF\u6DFB\u52A0 ${6-a.length} \u5F20\u3002`);return}let j=_.find(Q=>!jp.split(",").includes(Q.type)||!Q.size||Q.size>10485760);if(j){f(`${j.name}\uFF1A\u8BF7\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247\uFF0C\u6BCF\u5F20\u4E0D\u8D85\u8FC7 ${10485760/1024/1024} MB\u3002`);return}M(_.map(Q=>({file:Q,source:O,id:Ua()})))}function H(_){if(!_.currentTarget.contains(_.target))return;let O=Array.from(_.clipboardData.files),j=O.length?O:Array.from(_.clipboardData.items).filter(Q=>Q.kind==="file").map(Q=>Q.getAsFile()).filter(Q=>Q!==null);j.length&&!I&&(_.preventDefault(),N(j,"paste"))}function oe(_){_.dataTransfer.types.includes("Files")&&(_.preventDefault(),g(!1),_.currentTarget.contains(_.target)&&N(Array.from(_.dataTransfer.files),"drop"))}return(0,ne.jsxs)("article",{className:`stocktake-row stocktake-photo-row${p?" is-dragging":""}`,"aria-label":`${t}\u76D8\u70B9`,tabIndex:o?0:void 0,onPaste:H,onDrop:oe,onDragOver:_=>{!_.dataTransfer.types.includes("Files")||!_.currentTarget.contains(_.target)||(_.preventDefault(),_.dataTransfer.dropEffect=I?"none":"copy",I||g(!0))},onDragLeave:_=>{(!(_.relatedTarget instanceof Node)||!_.currentTarget.contains(_.relatedTarget))&&g(!1)},children:[n(o&&(0,ne.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247\u4E0A\u4F20`,title:L,children:[(0,ne.jsx)("input",{ref:s,type:"file",hidden:!0,accept:jp,capture:"environment",disabled:I,"aria-label":`\u62CD\u6444${t}\u6838\u9A8C\u7167\u7247`,onChange:_=>{let O=Array.from(_.target.files||[]);_.target.value="",N(O,"camera")}}),(0,ne.jsx)("input",{ref:u,type:"file",hidden:!0,accept:jp,multiple:!0,disabled:I,"aria-label":`\u9009\u62E9${t}\u6838\u9A8C\u7167\u7247`,onChange:_=>{let O=Array.from(_.target.files||[]);_.target.value="",N(O,"album")}}),S.length>0?(0,ne.jsxs)(ne.Fragment,{children:[(0,ne.jsx)($,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u91CD\u8BD5\u4E0A\u4F20",title:"\u91CD\u8BD5\u4E0A\u4F20",onClick:()=>void M(S),children:(0,ne.jsx)(Xs,{})}),(0,ne.jsx)($,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u53D6\u6D88\u91CD\u8BD5",title:"\u53D6\u6D88\u91CD\u8BD5",onClick:()=>{y([]),f("")},children:(0,ne.jsx)(Hr,{})})]}):(0,ne.jsxs)(ne.Fragment,{children:[(0,ne.jsx)($,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u62CD\u7167","aria-description":L,title:L||"\u62CD\u6444\u6838\u9A8C\u7167\u7247",disabled:I,onClick:()=>s.current?.click(),children:c?(0,ne.jsx)(zt,{className:"animate-spin","aria-hidden":"true"}):(0,ne.jsx)(zs,{"aria-hidden":"true"})}),(0,ne.jsx)($,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u9009\u62E9\u76F8\u518C","aria-description":L,title:L||"\u4ECE\u76F8\u518C\u6216\u6587\u4EF6\u9009\u62E9\u7167\u7247",disabled:I,onClick:()=>u.current?.click(),children:(0,ne.jsx)(Gs,{"aria-hidden":"true"})})]}),(0,ne.jsx)("span",{role:"status",className:"sr-only",children:c?"\u4FDD\u5B58\u7167\u7247\u4E2D":m})]}),a.length>0&&(0,ne.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247`,children:a.map((_,O)=>(0,ne.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`\u67E5\u770B${t}\u7B2C ${O+1} \u5F20\u6838\u9A8C\u7167\u7247`,onClick:()=>k(_),children:[(0,ne.jsx)(S0,{url:mp(e,_.id,"thumbnail"),thumbnail:!0}),O===0&&a.length>1&&(0,ne.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:a.length})]},_.id))})),x&&(0,ne.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:x}),b&&(0,ne.jsx)(cn,{open:!0,onOpenChange:_=>{_||k(null)},children:(0,ne.jsxs)(dn,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,ne.jsxs)(b0,{children:[(0,ne.jsxs)(fn,{children:[t," \xB7 \u6838\u9A8C\u7167\u7247"]}),(0,ne.jsxs)(mn,{children:[y2[b.source]," \xB7 ",b.uploadedBy," \xB7 \u767B\u8BB0\u4E8E ",new Date(b.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,ne.jsx)(S0,{url:mp(e,b.id,"original")})]})})]})}function S0({url:e,thumbnail:t=!1}){let a=(0,vt.useContext)(xs)?.stocktakeImpersonating,[o,r]=(0,vt.useState)(!1),[l,n]=(0,vt.useState)();if((0,vt.useEffect)(()=>{if(!a||o)return;let u=new AbortController,i="";return _t.get(e,{responseType:"blob",signal:u.signal}).then(({data:c})=>{u.signal.aborted||(i=URL.createObjectURL(c),n({url:e,src:i}))}).catch(()=>{u.signal.aborted||r(!0)}),()=>{u.abort(),i&&URL.revokeObjectURL(i)}},[o,a,e]),o)return t?(0,ne.jsx)(Fs,{"aria-hidden":"true"}):(0,ne.jsxs)("div",{className:"stocktake-evidence-status",children:["\u7167\u7247\u52A0\u8F7D\u5931\u8D25 ",(0,ne.jsx)($,{variant:"outline",onClick:()=>{n(void 0),r(!1)},children:"\u91CD\u65B0\u52A0\u8F7D"})]});let s=a?l?.url===e?l.src:"":e;return s?(0,ne.jsx)("img",{src:s,alt:t?"":"\u5E26\u6C34\u5370\u7684\u76D8\u70B9\u6838\u9A8C\u7167\u7247",loading:t?"lazy":void 0,decoding:"async",onError:()=>r(!0),className:t?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,ne.jsx)(zt,{className:"animate-spin","aria-label":"\u6B63\u5728\u8BFB\u53D6\u7167\u7247"})}var V=T(ae(),1),C0=(0,nt.memo)(function({line:t,month:a,scope:o="sample",readOnly:r,syncState:l,syncWorkerEnabled:n,searchPeople:s,onSaved:u,onPhotoSaved:i,onBusy:c,drafts:d}){let p=l??tS(t),g=er(),S=Ka(g,"update",t.inventory),y=Ka(g,"confirm",t.inventory),x=`${o}:${a}:${t.inventory.building}:${t.inventory.recordId}`,f=(0,nt.useId)(),m=t.status==="confirmed"||r||!S&&!y?void 0:d.get(x),h=t.inventory.unit,b=m&&!m.retry&&yh(t,m)?{...m,baseVersion:t.version,quantityUnit:h,quantity:""}:m,[k,w]=(0,nt.useState)(b?.quantity??(t.actualQuantity===null?"":String(t.actualQuantity))),[L,I]=(0,nt.useState)(b?b.person:t.confirmer),[M,N]=(0,nt.useState)(!1),[H,oe]=(0,nt.useState)(b?.note??t.note),[,_]=(0,nt.useState)(0),[O,j]=(0,nt.useState)(b?.retry?"error":"ready"),[Q,ke]=(0,nt.useState)(null),[z,Ge]=(0,nt.useState)(b?.retry?"\u4E0A\u6B21\u4FDD\u5B58\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5\u3002":""),ie=fu(t,{quantity:k,person:L,note:H}),Y=(0,nt.useRef)(!1),se=(0,nt.useRef)(b?.retry??null),[be,Ae]=(0,nt.useState)(t.version);be!==t.version&&(Ae(t.version),!b&&!se.current&&(w(t.actualQuantity===null?"":String(t.actualQuantity)),I(t.confirmer),oe(t.note))),(0,nt.useEffect)(()=>{if(r||!S&&!y)return;if(!ie&&!se.current){d.delete(x);return}d.set(x,{baseVersion:b?.baseVersion??t.version,quantityUnit:se.current?b?.quantityUnit:h,quantity:k,person:L,note:H,dirty:ie,retry:se.current});let me=d instanceof ct?d.issue(x):"";me&&(Ge(me),j("error"))},[d,x,k,L,H,ie,h,r,S,y]),(0,nt.useEffect)(()=>{t.status==="confirmed"&&(w(String(t.actualQuantity)),I(t.confirmer),oe(t.note),d instanceof ct?d.clearConfirmed(x):d.delete(x))},[t.status,t.actualQuantity,t.confirmer,t.note,d,x]);let Oe=!!se.current,W;try{W=se.current?JSON.parse(se.current.signature)[0]:void 0}catch{}let ee=d instanceof ct?d.issue(x):"",Je=o==="review"&&d instanceof ct&&!!d.readTask(`bulk:review:${a}:${t.inventory.building}`),$t=b?.baseVersion!==void 0&&b.baseVersion!==t.version&&!Oe,ea=M||!!Je||r||!S&&!y||t.status==="confirmed"||O==="submitting"||d instanceof ct&&d.recoveryBlocked(x)||$t,Ft=!r&&(S||y)&&!Je&&!Oe&&O!=="submitting"&&!(d instanceof ct&&d.recoveryBlocked(x)),Be=!!Je||Oe||$t||!!ee||r||!S&&!y||t.status==="confirmed"||O==="submitting",Bt=k.trim()&&Number.isFinite(Number(k))?Math.round((Number(k)-t.inventory.quantity)*1e3)/1e3:null,za=()=>{j("ready"),Ge("")};async function wt(me){if(Y.current||ea||se.current&&W!==me)return;let Rt=!!se.current;if(me==="confirm"?!y:!S)return;let pe;try{if(pe=se.current?se.current.request.actualQuantity:kh(k),me==="confirm"&&!se.current){if(pe===null)throw new Error("\u8BF7\u586B\u5199\u5B9E\u9645\u6570\u91CF");if(!L)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");if(Bt!==0&&!H.trim())throw new Error("\u8BF7\u586B\u5199\u5DEE\u5F02\u8BF4\u660E")}}catch(he){j("error"),Ge(pt(he));return}let Aa={scope:o,month:a,building:t.inventory.building,recordId:t.inventory.recordId,expectedVersion:t.version,...me==="confirm"?{expectedBookQuantity:t.inventory.quantity}:{},actualQuantity:pe,confirmer:L,note:H};se.current=Jx(me,Aa,se.current,()=>Ua()),d.set(x,{quantityUnit:Rt?b?.quantityUnit:h,quantity:k,person:L,note:H,dirty:ie,retry:se.current});try{d instanceof ct&&d.assertSaved(x)}catch(he){Rt||(se.current=null,d.set(x,{baseVersion:t.version,quantityUnit:h,quantity:k,person:L,note:H,dirty:ie,retry:null})),j("error"),Ge(pt(he));return}Y.current=!0,j("submitting"),ke(me),Ge(""),c(t.inventory.recordId,!0);try{let he=await Qx(me,se.current.request);se.current=null,$x(d,x,he.line,{quantity:he.line.inventory.unit===h?k:"",person:L,note:H}),u(he.line,he.sheetVersion);let At=d instanceof ct?d.issue(x):"";Ge(At),j(At?"error":"success")}catch(he){let At=he?.response?.status;!Rt&&At&&[400,403,404,409,422].includes(At)&&(se.current=null,d.set(x,{baseVersion:t.version,quantityUnit:h,quantity:k,person:L,note:H,dirty:ie,retry:null})),j("error"),Ge(pt(he))}finally{Y.current=!1,ke(null),c(t.inventory.recordId,!1)}}let F=(me,Rt)=>(0,V.jsxs)(V.Fragment,{children:[(0,V.jsxs)("div",{className:"stocktake-item",children:[(0,V.jsx)("strong",{title:t.inventory.name,children:t.inventory.name}),(0,V.jsx)("small",{children:[t.inventory.sku,t.inventory.specification,t.inventory.specialty||"\u672A\u586B\u4E13\u4E1A"].filter(Boolean).join(" \xB7 ")}),(0,V.jsx)("span",{className:"stocktake-mobile-location",children:t.inventory.location}),Rt]}),(0,V.jsx)("span",{className:"stocktake-location",children:t.inventory.location||"\u2014"}),(0,V.jsx)("div",{className:"stocktake-reasons",children:t.reasons.map(pe=>(0,V.jsx)(Vr,{variant:"outline",className:pe==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:pe==="random"?"\u62BD\u67E5":"\u53D8\u52A8"},pe))}),(0,V.jsxs)("div",{className:"stocktake-number",children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u53F0\u8D26"}),t.inventory.quantity,(0,V.jsx)("small",{children:t.inventory.unit})]}),(0,V.jsxs)("div",{className:"stocktake-actual",children:[(0,V.jsxs)("label",{children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u5B9E\u76D8"}),t.quantityReviewRequired&&(0,V.jsxs)("small",{children:["\u5355\u4F4D\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u6309",h||"\u65B0\u5355\u4F4D","\u91CD\u65B0\u586B\u5199\u6570\u91CF"]}),(0,V.jsx)(Ba,{"aria-label":`${t.inventory.name}\u5B9E\u9645\u6570\u91CF`,inputMode:"decimal",value:k,placeholder:"\u6570\u91CF",disabled:Be,onChange:pe=>{w(pe.target.value),za()}})]}),me]}),(0,V.jsxs)("div",{className:`stocktake-number ${Bt?"stocktake-difference":""}`,children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u5DEE\u5F02"}),Bt===null?"\u2014":Bt>0?`+${Bt}`:Bt]}),(0,V.jsxs)("div",{className:"stocktake-confirmer",children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u786E\u8BA4\u4EBA"}),t.status==="confirmed"?(0,V.jsxs)("span",{children:[t.confirmer?.name,(0,V.jsx)("small",{className:"stocktake-confirmed-time",children:t.confirmedAt?new Date(t.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,V.jsx)(mc,{label:`${t.inventory.name}\u786E\u8BA4\u4EBA`,value:L,disabled:Be,search:s,onChange:pe=>{I(pe),za()}})]}),(0,V.jsx)("div",{className:"stocktake-row-actions",children:t.status==="confirmed"?n&&p==="error"?(0,V.jsx)(Vr,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"\u5DF2\u786E\u8BA4 \xB7 \u7ED3\u679C\u5F85\u6838\u5BF9"}):n&&(p==="pending"||p==="syncing")?(0,V.jsx)(Vr,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"\u5DF2\u786E\u8BA4 \xB7 \u540E\u53F0\u540C\u6B65\u4E2D"}):(0,V.jsx)(Vr,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"\u5DF2\u786E\u8BA4"}):(0,V.jsxs)(V.Fragment,{children:[S&&(0,V.jsx)($,{size:"sm",variant:"ghost",disabled:ea||!S||Oe&&W!=="draft",onClick:()=>void wt("draft"),children:O==="submitting"&&Q==="draft"?"\u6682\u5B58\u4E2D":Oe&&W==="draft"?"\u6838\u5BF9\u539F\u6682\u5B58":"\u6682\u5B58"}),y&&(0,V.jsx)($,{size:"sm",disabled:ea||!y||Oe&&W!=="confirm",onClick:()=>void wt("confirm"),children:O==="submitting"&&Q==="confirm"?"\u786E\u8BA4\u4E2D":Oe&&W==="confirm"?"\u6838\u5BF9\u539F\u786E\u8BA4":"\u786E\u8BA4"})]})}),(H.length>0||Bt!==null&&Bt!==0)&&(0,V.jsxs)("label",{className:"stocktake-line-note",children:[(0,V.jsx)("span",{children:"\u5DEE\u5F02\u8BF4\u660E"}),(0,V.jsx)(Ba,{"aria-label":`${t.inventory.name}\u5DEE\u5F02\u8BF4\u660E`,value:H,disabled:Be,maxLength:1e3,onChange:pe=>{oe(pe.target.value),za()}})]}),Je&&(0,V.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"\u672C\u697C\u6279\u91CF\u8BF7\u6C42\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u6253\u5F00\u6279\u91CF\u786E\u8BA4\u67E5\u8BE2\u539F\u4EFB\u52A1\u3002"}),Oe&&W==="refresh-line"&&(0,V.jsx)($,{size:"sm",variant:"outline",disabled:ea||!S,onClick:()=>void wt("refresh-line"),children:"\u6838\u5BF9\u539F\u53F0\u8D26\u5237\u65B0"}),ee&&(0,V.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[ee,d instanceof ct&&d.canDiscardObsoleteDraft(x)&&(0,V.jsx)($,{size:"sm",variant:"outline",disabled:r||!S&&!y||!!Je||Oe||O==="submitting",onClick:()=>{if(!(r||!S&&!y||Je||Oe||O==="submitting")){if(!d.discardObsoleteDraft(x)){Ge("\u65E7\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),j("error");return}w(t.actualQuantity===null?"":String(t.actualQuantity)),I(t.confirmer),oe(t.note),Ge(""),j("ready"),_(pe=>pe+1)}},children:"\u653E\u5F03\u65E7\u8349\u7A3F\uFF0C\u91CD\u65B0\u6838\u5BF9"})]}),$t&&(0,V.jsxs)("div",{role:"alert",children:["\u670D\u52A1\u5668\u76D8\u70B9\u6570\u636E\u5DF2\u66F4\u65B0\uFF0C\u539F\u8349\u7A3F\u5DF2\u4FDD\u7559\u3002",(0,V.jsx)($,{variant:"outline",size:"sm",disabled:!Ft,onClick:()=>{if(!eS(d,x,Ft)){Ge("\u539F\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),j("error");return}w(t.actualQuantity===null?"":String(t.actualQuantity)),I(t.confirmer),oe(t.note),Ge(""),j("ready")},children:"\u4F7F\u7528\u670D\u52A1\u5668\u6700\u65B0\u6570\u636E"})]}),(ie||O==="error"||O==="success")&&t.status!=="confirmed"&&(0,V.jsx)("div",{className:"stocktake-line-feedback",role:O==="error"?"alert":"status",children:O==="error"?(0,V.jsxs)(V.Fragment,{children:[(0,V.jsx)("span",{children:z}),S&&!Oe&&z.includes("\u5E93\u5B58\u5DF2\u53D8\u5316")&&(0,V.jsx)($,{size:"sm",variant:"outline",onClick:()=>void wt("refresh-line"),children:"\u66F4\u65B0\u53F0\u8D26\u6570\u91CF"})]}):O==="success"&&!ie?"\u8349\u7A3F\u5DF2\u4FDD\u5B58":ie?"\u672A\u4FDD\u5B58":null})]});return(0,V.jsx)(L0,{target:{month:a,building:t.inventory.building,recordId:t.inventory.recordId,scope:o},name:t.inventory.name,photos:t.photos,canUpload:!Be&&S,onBusy:me=>{N(me),c(`photo:${x}:${f}`,me)},onPhotoSaved:i,children:F})});var ur=T(ae(),1);function I0({month:e,onChange:t,label:a,disabled:o=!1}){let r=cu();return(0,ur.jsxs)("div",{role:"group","aria-label":`${a}\u5207\u6362`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,ur.jsx)($,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0A\u4E2A\u6708`,disabled:o||e<="2000-01",onClick:()=>t(Gc(e,-1)),children:(0,ur.jsx)(_r,{})}),(0,ur.jsx)(Ba,{"aria-label":a,type:"month",value:e,min:"2000-01",max:r,disabled:o,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:l=>{let n=l.target.value;n&&du(n,r)===n&&t(n)}}),(0,ur.jsx)($,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0B\u4E2A\u6708`,disabled:o||e>=r,onClick:()=>t(Gc(e,1)),children:(0,ur.jsx)(zr,{})})]})}var _a=T(Z(),1);var Me=T(ae(),1);function w0({open:e,onOpenChange:t,sheet:a,drafts:o,searchPeople:r,onSubmitting:l,onSaved:n,onAccepted:s}){let u=o instanceof ct?o:null,i=`bulk:review:${a.month}:${a.building}`,c=u?.readTask(i),d=c?.retry?.request,p=!c||!!(d&&d.month===a.month&&d.building===a.building&&d.scope==="review"&&typeof d.clientMutationId=="string"&&Array.isArray(d.lines)||!d&&c.accepted?.month===a.month&&c.accepted?.building===a.building&&typeof c.accepted?.id=="string"),[g,S]=(0,_a.useState)(p&&d?.confirmer||null),[y,x]=(0,_a.useState)("ready"),[f,m]=(0,_a.useState)(""),[h,b]=(0,_a.useState)([]),k=(0,_a.useRef)(!1),w=(0,_a.useRef)(p&&c?.accepted||null),L=(0,_a.useRef)(p&&c?.retry||null),I=a.lines.filter(O=>O.status==="draft"),M=xo(er(),"confirm",I);(0,_a.useEffect)(()=>{e&&(x("ready"),m(""),a.bulkTask&&["queued","running"].includes(a.bulkTask.status)?(w.current=a.bulkTask,S(a.bulkTask.confirmer||null),oe()):a.bulkTask?.confirmer&&S(a.bulkTask.confirmer))},[e]);let N=O=>`review:${a.month}:${a.building}:${O}`,H=O=>{let j=w.current?.status==="success"?w.current.failures??[]:O.latestBulk?.failures??[],Q=L.current?.request.lines.map(ke=>ke.recordId)??I.map(ke=>ke.inventory.recordId);for(let ke of mh(O.lines,Q,j))o.delete(N(ke));L.current=null,w.current=null,u?.deleteTask(i),n(O),b(j),x("success")};async function oe(){if(k.current)return;if(!p||u?.recoveryBlocked(i)){m(u?.issue(i)||"\u539F\u6279\u91CF\u8BF7\u6C42\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),x("error");return}let O=!!(L.current||w.current);m("");try{let j=ie=>{w.current=ie.status==="error"?null:ie,u?.saveTask(i,{retry:L.current,accepted:w.current}),x("accepted"),s?.(ie)};if(w.current){k.current=!0,x("accepted"),l(!0);let ie=await hp(w.current,j);H(ie);return}if(!L.current&&I.some(ie=>o.get(N(ie.inventory.recordId))?.retry))throw new Error("\u8BF7\u5148\u6838\u5BF9\u539F\u5355\u6761\u76D8\u70B9\u8BF7\u6C42\uFF0C\u518D\u529E\u7406\u6279\u91CF\u786E\u8BA4");if(!M)throw new Error("\u5F53\u524D\u6743\u9650\u4E0D\u80FD\u786E\u8BA4\u6240\u9009\u76D8\u70B9\u6761\u76EE");if(!g)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");let Q=L.current?.request.lines||vh(a,o),ke={scope:"review",month:a.month,building:a.building,expectedVersion:a.version,confirmer:g,lines:Q},z=JSON.stringify(ke);L.current||(L.current={signature:z,request:{...ke,clientMutationId:Ua()}}),u?.saveTask(i,{retry:L.current,accepted:w.current}),u?.assertSaved(i),k.current=!0,x("submitting"),l(!0);let Ge=await Gx(L.current.request,j);H(Ge)}catch(j){let Q=j?.response?.status;L.current&&!O&&!w.current&&(!k.current||Q&&[400,403,404,409,422].includes(Q))&&(L.current=null,u?.deleteTask(i)),m(pt(j)),x("error")}finally{k.current=!1,l(!1)}}let _=O=>{y==="submitting"||y==="accepted"||(O&&(x("ready"),m("")),t(O))};return(0,Me.jsx)(cn,{open:e,onOpenChange:_,children:(0,Me.jsxs)(dn,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Me.jsx)(fn,{children:y==="success"?h.length?"\u6838\u76D8\u90E8\u5206\u786E\u8BA4":"\u6838\u76D8\u5DF2\u786E\u8BA4":"\u4E00\u952E\u786E\u8BA4\u5E93\u5B58\u6838\u76D8"}),(0,Me.jsx)(mn,{className:"sr-only",children:"\u786E\u8BA4\u5F53\u524D\u697C\u680B\u5168\u90E8\u5F85\u786E\u8BA4\u5E93\u5B58\u6761\u76EE"}),y==="success"?h.length?(0,Me.jsxs)("div",{className:"space-y-2",children:[(0,Me.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[a.building,"\u5E93\u5B58\u6838\u76D8\u90E8\u5206\u786E\u8BA4\uFF1A",h.length," \u9879\u672A\u786E\u8BA4\uFF0C\u4ECD\u4E3A\u8349\u7A3F\u53EF\u5355\u72EC\u91CD\u8BD5\uFF1B\u5DF2\u786E\u8BA4\u9879\u98DE\u4E66\u540C\u6B65\u4E2D"]}),(0,Me.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:h.map(O=>(0,Me.jsxs)("li",{children:[O.name,"\uFF1A",O.reason]},O.recordId))})]}):(0,Me.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[a.building,"\u5E93\u5B58\u6838\u76D8\u5DF2\u786E\u8BA4\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"]}):(0,Me.jsxs)(Me.Fragment,{children:[(0,Me.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Me.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,Me.jsxs)("strong",{children:[I.length," \u9879\u5F85\u786E\u8BA4"]})]}),(0,Me.jsx)("p",{className:"text-sm text-slate-600",children:"\u786E\u8BA4\u672C\u697C\u5168\u90E8\u5F85\u786E\u8BA4\u6761\u76EE\uFF08\u542B\u5176\u4ED6\u5206\u9875\uFF09\u3002\u624B\u586B\u6570\u91CF\u4FDD\u7559\uFF0C\u7A7A\u767D\u6570\u91CF\u6309\u53F0\u8D26\u8865\u9F50\u3002"}),(0,Me.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,Me.jsx)("span",{children:"\u6279\u91CF\u786E\u8BA4\u4EBA"}),(0,Me.jsx)(mc,{label:"\u6279\u91CF\u786E\u8BA4\u4EBA",value:g,onChange:S,search:r,disabled:y==="submitting"||y==="accepted"||!!L.current})]}),y==="accepted"&&(0,Me.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"\u8BF7\u6C42\u5DF2\u53D7\u7406\uFF0C\u6B63\u5728\u6838\u67E5\u4EBA\u5458\u548C\u5E93\u5B58\u2026"}),f&&(0,Me.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:f})]}),(0,Me.jsxs)(Ec,{children:[(0,Me.jsx)($,{variant:"outline",disabled:y==="submitting"||y==="accepted",onClick:()=>_(!1),children:y==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),y!=="success"&&(0,Me.jsx)($,{disabled:y==="submitting"||y==="accepted"||!w.current&&!M||!I.length&&!w.current&&!L.current,onClick:()=>void oe(),children:y==="accepted"?"\u5904\u7406\u4E2D\u2026":y==="submitting"?"\u6B63\u5728\u63D0\u4EA4\u2026":w.current?"\u67E5\u8BE2\u5904\u7406\u7ED3\u679C":L.current?"\u6838\u5BF9\u539F\u6279\u91CF\u8BF7\u6C42":"\u786E\u8BA4\u672C\u697C\u5168\u90E8\u6761\u76EE"})]})]})})}var ir=T(Z(),1);var mt=T(ae(),1);function R0({open:e,onOpenChange:t,sheet:a,onSubmitting:o,onSaved:r}){let l=cc(er(),a),[n,s]=(0,ir.useState)("ready"),[u,i]=(0,ir.useState)(""),c=(0,ir.useRef)(!1),d=(0,ir.useRef)(null);(0,ir.useEffect)(()=>{e&&(s("ready"),i(""))},[e]);let p=a.latestBulk;async function g(){if(!(!l||c.current||!p||p.status!=="confirmed")){c.current=!0,s("submitting"),i(""),o(!0);try{(!d.current||d.current.batchId!==p.id||d.current.expectedVersion!==a.version)&&(d.current={month:a.month,building:a.building,scope:"review",expectedVersion:a.version,batchId:p.id,clientMutationId:Ua()}),r(await Vx(d.current)),d.current=null,s("success")}catch(S){i(pt(S)),s("error")}finally{c.current=!1,o(!1)}}}return(0,mt.jsx)(cn,{open:e,onOpenChange:S=>{c.current||t(S)},children:(0,mt.jsxs)(dn,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,mt.jsx)(fn,{children:n==="success"?"\u6279\u91CF\u786E\u8BA4\u5DF2\u64A4\u9500":"\u64A4\u9500\u6700\u8FD1\u4E00\u6B21\u6279\u91CF\u786E\u8BA4"}),(0,mt.jsx)(mn,{className:"sr-only",children:"\u6062\u590D\u672C\u6279\u6761\u76EE\u7684\u786E\u8BA4\u524D\u8349\u7A3F\uFF0C\u4FDD\u7559\u5176\u4ED6\u786E\u8BA4\u8BB0\u5F55"}),n==="success"?(0,mt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"\u5DF2\u6062\u590D\u5F85\u76D8\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"}):(0,mt.jsxs)(mt.Fragment,{children:[(0,mt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,mt.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,mt.jsxs)("strong",{children:[p?.count||0," \u9879"]})]}),(0,mt.jsxs)("p",{className:"text-sm text-slate-600",children:["\u786E\u8BA4\u4EBA\uFF1A",p?.confirmer.name," \xB7"," ",p?.confirmedAt?new Date(p.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"\u2014"]}),(0,mt.jsx)("p",{className:"text-sm text-slate-600",children:"\u6062\u590D\u8FD9\u6279\u6761\u76EE\u786E\u8BA4\u524D\u7684\u6570\u91CF\u3001\u786E\u8BA4\u4EBA\u548C\u5F85\u76D8\u72B6\u6001\u3002\u6B64\u524D\u9010\u9879\u786E\u8BA4\u7684\u8BB0\u5F55\u4FDD\u7559\u3002"}),u&&(0,mt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:u})]}),(0,mt.jsxs)(Ec,{children:[(0,mt.jsx)($,{variant:"outline",disabled:n==="submitting",onClick:()=>t(!1),children:n==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),n!=="success"&&(0,mt.jsx)($,{disabled:!l||n==="submitting"||p?.status!=="confirmed",onClick:()=>void g(),children:n==="submitting"?"\u6B63\u5728\u64A4\u9500\u2026":"\u64A4\u9500\u672C\u6279\u786E\u8BA4"})]})]})})}var A=T(ae(),1),A0=50,T0=cu;function Xp({onBack:e,allowedBuildings:t=Gi,month:a,onMonthChange:o,scope:r,onScopeChange:l,initialBuilding:n,onBuildingChange:s,initialFilter:u,drafts:i,readOnlyReason:c}){let d=er(),p=d.specialties||[],[g,S]=(0,B.useState)(()=>p.length?"own":"all"),y=(0,B.useCallback)(C=>fh(C,g,d.specialties||[]),[g,d.specialties]),x=d.stocktakeReadOnly===!0,f=Ka(d,"create"),m=n&&t.includes(n)?n:t[0],[h,b]=(0,B.useState)(null),[k,w]=(0,B.useState)(null),L=!!k&&(k.lines.length>0?k.lines.every(C=>y(C.inventory.specialty)):!p.length&&g==="all"),I=xo(d,"confirm",k?.lines||[]),M=xo(d,"update",k?.lines||[]),N=cc(d,k),[H,oe]=(0,B.useState)("loading"),[_,O]=(0,B.useState)(""),[j,Q]=(0,B.useState)(!1),[ke,z]=(0,B.useState)(null),Ge=(0,B.useRef)(!1),ie=(0,B.useRef)(!0);(0,B.useEffect)(()=>(ie.current=!0,()=>{ie.current=!1}),[]);let[Y,se]=(0,B.useState)(null),[be,Ae]=(0,B.useState)("idle"),[Oe,W]=(0,B.useState)(""),[ee,Je]=(0,B.useState)(!1),[$t,ea]=(0,B.useState)(0),[Ft,Be]=(0,B.useState)(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),[Bt,za]=(0,B.useState)(""),[wt,F]=(0,B.useState)(1),[me,Rt]=(0,B.useState)(new Set),pe=(0,B.useRef)(0),Aa=(0,B.useRef)(!1),he=(0,B.useRef)(new Map),At=(0,B.useRef)(new Map),cr=(0,B.useRef)(new Map),Dc=(0,B.useRef)(new Map),[M0,Mc]=(0,B.useState)(!1),[O0,Oc]=(0,B.useState)(!1),[Bc,Qp]=(0,B.useState)(null),[tu,pn]=(0,B.useState)(""),[Wp,Yp]=(0,B.useState)(!1),[B0,au]=(0,B.useState)(0),[P0,Pc]=(0,B.useState)(0),Uc=(0,B.useRef)(""),[Kp,Zp]=(0,B.useState)(),ou=(0,B.useRef)(0),Nc=(0,B.useRef)(!1),ru=(0,B.useRef)(null),Tt=(0,B.useRef)(""),fe=`${r}:${a}:${m}`,je=Bc?.key===fe&&Bc.version===k?.version?Bc.status:null,U0=(0,B.useMemo)(()=>new Map(je?.lineStates?.map(C=>[C[0],C])),[je]),Jp=je?je.pending+je.syncing+je.success+je.error:0,hn=iu(k),dr=JSON.stringify([d.accountId,hn,fe]),lu=!x&&!!k&&(k.browseStatus||k.status)==="open"&&k.month===a&&k.building===m&&k.scope===r&&a===T0()&&(k.lines.some(C=>C.status==="draft")||!!k.browseLines?.some(C=>C.status==="draft")),fr=lu&&Kp?.key===dr?Kp:void 0,nu=(0,B.useMemo)(()=>{if(!k||!fr?.value?.rows.length)return k;let C=new Map(fr.value.rows.map(q=>[q.recordId,q])),E=q=>{let G=C.get(q.inventory.recordId);return q.status==="draft"&&G&&G.stockFingerprint===q.stockFingerprint&&Number.isFinite(G.quantity)&&G.quantity>=0&&G.quantity!==q.inventory.quantity?{...q,inventory:{...q.inventory,quantity:G.quantity}}:q};return{...k,lines:k.lines.map(E),browseLines:k.browseLines?.map(E)}},[k,fr?.value]);Tt.current=fe,(0,B.useEffect)(()=>z(null),[fe]),(0,B.useEffect)(()=>{if(!lu)return;let C=new AbortController,E=!1;async function q(){if(E||C.signal.aborted||document.visibilityState==="hidden")return;E=!0;let de=Uc.current===dr;Uc.current="";try{let ge=await _x(a,m,r,C.signal,de);C.signal.aborted||Zp({key:dr,value:ge,unavailable:!1})}catch{C.signal.aborted||Zp(ge=>({key:dr,value:ge?.key===dr?ge.value:null,unavailable:!0}))}finally{E=!1}}q();let G=setInterval(()=>void q(),3e4);return document.addEventListener("visibilitychange",q),()=>{C.abort(),clearInterval(G),document.removeEventListener("visibilitychange",q)}},[lu,dr,P0,a,m,r]),(0,B.useEffect)(()=>{let C=!1,E,q=Date.now();if(pn(""),x||!k||k.month!==a||k.building!==m||k.scope!==r||a<"2026-10")return;let G=k.version;async function de(){try{let ge=await jx(a,m,r);if(C)return;Qp({key:fe,version:G,status:ge}),pn("");let kt=Date.now()-q,Ta=ge.pending+ge.syncing>0;if(ge.workerEnabled!==!1&&(Ta||kt<12e4&&ge.error>0)){let Et=Ta&&Date.now()<ou.current?250:Ta&&kt<12e3?1200:kt<12e4?5e3:3e4;E=setTimeout(()=>void de(),Et)}}catch(ge){if(C)return;pn(pt(ge)),Date.now()-q<12e4&&(E=setTimeout(()=>void de(),5e3))}}return de(),()=>{C=!0,E&&clearTimeout(E)}},[a,m,r,k?.month,k?.building,k?.scope,k?.version,B0,x]);async function N0(){if(x||!M||!k||!je?.error||je.workerEnabled===!1||Nc.current)return;Nc.current=!0;let C=fe;ru.current?.key!==C&&(ru.current={key:C,id:Ua()}),Yp(!0),pn("");try{let E=await Xx({month:a,building:m,scope:r,clientMutationId:ru.current.id});ru.current=null,Tt.current===C&&(ou.current=Date.now()+3e3,Qp({key:C,version:k.version,status:E}),au(q=>q+1))}catch(E){Tt.current===C&&pn(pt(E))}finally{Yp(!1),Nc.current=!1}}let su=r==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8",Co=a===T0(),Kr=(0,B.useCallback)(async(C=!1)=>{let E=++pe.current;C&&(ea(G=>G+1),au(G=>G+1),Pc(G=>G+1)),O("");let q=`${r}:${a}:${m}`;if(!C&&he.current.get(q)){w(he.current.get(q)),b(At.current.get(a)||null),se(At.current.get(a)?.generation||null),oe("ready");return}he.current.get(q)||(w(null),oe("loading"));try{let[G,de]=await Promise.all([Ys(a,m,r),pp(a)]);if(E!==pe.current)return;let ge=he.current.get(q),kt=Fc(G,ge);he.current.set(q,kt),At.current.set(a,de),w(kt),b(de),se(de.generation||null),Je(!1),oe("ready")}catch(G){E===pe.current&&(O(pt(G)),oe("error"))}},[a,m,r]);(0,B.useEffect)(()=>(Kr(),()=>{pe.current++}),[Kr]),(0,B.useEffect)(()=>{F(1),za(""),Be(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),Mc(!1),Oc(!1)},[r,a,m,u]),(0,B.useEffect)(()=>{W(""),Ae("idle"),Je(!1)},[a]),(0,B.useEffect)(()=>{if(!Y||Y.month!==a||ee||!(Y.status==="queued"||Y.status==="running"||Y.status==="error"&&Y.retryAt))return;let C=!1,E,q=pe.current,G=Date.now()+12e4,de=async()=>{try{let ge=await pp(a);if(C||q!==pe.current)return;if(At.current.set(a,ge),b(ge),W(""),!he.current.get(fe)&&ge.buildings.some(Ta=>Ta.building===m&&(r==="review"?Ta.review?.status:Ta.status)!=="not_started")){let Ta=await Ys(a,m,r);if(C||q!==pe.current)return;let Et=Fc(Ta,he.current.get(fe));he.current.set(fe,Et),w(Et),oe("ready")}se(ge.generation||null);let kt=ge.generation;if(!kt||!(kt.status==="queued"||kt.status==="running"||kt.status==="error"&&kt.retryAt))return;if(Date.now()>=G){Je(!0);return}E=setTimeout(()=>void de(),2e3)}catch(ge){!C&&q===pe.current&&(W(`\u751F\u6210\u72B6\u6001\u8BFB\u53D6\u5931\u8D25\uFF1A${pt(ge)}`),Je(!0))}};return E=setTimeout(()=>void de(),500),()=>{C=!0,clearTimeout(E)}},[Y?.id,Y?.status,Y?.retryAt,a,m,fe,r,ee,$t]);let $p=(0,B.useCallback)(C=>{let E=C.toLocaleLowerCase(),q=cr.current.get(E);if(!q){q=qx(C),cr.current.set(E,q);let G=q;G.finally(()=>{cr.current.get(E)===G&&cr.current.delete(E)}).catch(()=>{}),cr.current.size>100&&cr.current.delete(cr.current.keys().next().value)}return q},[]),q0=(0,B.useCallback)((C,E)=>{let q=he.current.get(fe);if(!q||iu(q)!==hn)return;O(de=>de==="\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE"?"":de);let G={...q,version:Math.max(q.version,E),lines:q.lines.map(de=>de.inventory.recordId!==C.inventory.recordId||de.inventory.building!==C.inventory.building||de.inventory.specialty!==C.inventory.specialty?de:de.version>C.version?Hc(de,C):Hc(C,de))};he.current.set(fe,G),Tt.current===fe&&(C.status==="confirmed"&&(ou.current=Date.now()+3e3),C.status==="draft"&&q.lines.some(de=>de.inventory.recordId===C.inventory.recordId&&de.stockFingerprint!==C.stockFingerprint)&&Pc(de=>de+1),w(G))},[fe,hn]),_0=(0,B.useCallback)((C,E)=>{let q=`${C.scope}:${C.month}:${C.building}`,G=he.current.get(q);if(q!==fe||!G||iu(G)!==hn)return;let de={...G,lines:G.lines.map(ge=>ge.inventory.recordId===C.recordId&&!ge.photos?.some(kt=>kt.id===E.id)?{...ge,photos:[...ge.photos||[],E]}:ge)};he.current.set(q,de),Tt.current===q&&w(de)},[fe,hn]),z0=(0,B.useCallback)((C,E)=>Rt(q=>{let G=new Set(q);return E?G.add(C):G.delete(C),G}),[]),eh=(0,B.useMemo)(()=>({filter:Ft,search:Bt}),[Ft,Bt]),uu=(0,B.useDeferredValue)(eh),th=uu!==eh,Io=(0,B.useMemo)(()=>[...nu?.lines||[],...nu?.browseLines||[]].filter(C=>y(C.inventory.specialty)),[nu,y]),qc=Io.filter(C=>C.status==="confirmed").length,gn=(0,B.useMemo)(()=>bh(Io,uu.filter,uu.search),[Io,uu]),_c=Math.max(1,Math.ceil(gn.length/A0)),mr=Math.min(wt,_c),ah=(0,B.useMemo)(()=>hh(gn),[gn]),H0=(0,B.useMemo)(()=>gh(ah,mr,A0),[ah,mr]),oh=k?.lines.filter(C=>C.status==="confirmed").length||0,rh=C=>{let E=Dc.current.get(C);return E||(E=Ua(),Dc.current.set(C,E)),E};async function F0(){if(!(!f||Aa.current||!Co)){Aa.current=!0,Ae("submitting"),W("");try{let C=await Hx({month:a,clientMutationId:rh(`generate:${a}`)});if(Dc.current.delete(`generate:${a}`),Ae("idle"),Tt.current!==fe)return;se(C),Je(!1),(C.status==="success"||C.status==="error"&&!C.retryAt)&&await Kr(!0)}catch(C){if(Tt.current!==fe){Ae("idle");return}W(`\u751F\u6210\u8BF7\u6C42\u672A\u786E\u8BA4\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u6216\u91CD\u8BD5\uFF1A${pt(C)}`),Ae("error")}finally{Aa.current=!1}}}async function G0(){if(!(!I||!k||Aa.current||me.size)){if(oh!==k.lines.length){Be("pending"),F(1),O("\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE");return}Aa.current=!0,oe("submitting"),O("");try{let C=await Wx({scope:r,month:a,building:m,expectedVersion:k.version,clientMutationId:rh(`finish:${fe}:${k.version}`)}),E={...k,...C};he.current.set(fe,E),Tt.current===fe&&(w(E),oe("ready"))}catch(C){Tt.current===fe&&(O(pt(C)),oe("error"))}finally{Aa.current=!1}}}let Pt=me.size>0||H==="submitting"||be==="submitting",lh=xo(d,"export",k?.lines||[]),nh=!!(k&&k.month===a&&k.building===m&&k.scope===r&&k.lines.length&&t.includes(m)&&xo(d,"read",k.lines)&&lh);async function V0(){if(!nh||!k||Ge.current||Pt||H==="loading")return;Ge.current=!0,Q(!0),z(null);let C=fe;try{let[E,{downloadStocktakeExport:q}]=await Promise.all([zx(a,m,r),import("./chunks/inventory-stocktake.export-PLPSN7DV.mjs")]);if(!ie.current||Tt.current!==C)return;if(!E||E.month!==a||E.building!==m||E.scope!==r)throw new Error("\u5BFC\u51FA\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u6216\u697C\u680B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5");let G=q(E);z({error:!1,text:`\u5DF2\u751F\u6210 ${m}${su}\u8868\u683C\uFF0C\u5171 ${G} \u6761\u8BB0\u5F55`})}catch(E){ie.current&&Tt.current===C&&z({error:!0,text:`\u5BFC\u51FA\u5931\u8D25\uFF1A${pt(E)}`})}finally{Ge.current=!1,ie.current&&Q(!1)}}let yn=Y?.month===a&&(Y.status==="queued"||Y.status==="running"),vn=Y?.month===a?Y.buildings.filter(C=>C.status==="error")||[]:[],sh=Io.filter(C=>C.actualQuantity!==null&&C.actualQuantity!==C.inventory.quantity).length||0,uh=k?[k.createdAt,k.completedAt||"",...k.lines.map(C=>C.updatedAt)].sort().at(-1):null;return(0,A.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,A.jsx)(Ux,{title:su,updatedAt:uh?new Date(uh).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"\u2014",actions:(0,A.jsxs)($,{"aria-label":"\u8FD4\u56DE\u706F\u5854\u5DE5\u4F5C\u53F0",variant:"outline",disabled:Pt,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:e,children:[(0,A.jsx)(_s,{className:"h-4 w-4"}),"\u8FD4\u56DE\u5DE5\u4F5C\u53F0"]})}),(0,A.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[d.stocktakeImpersonating&&(0,A.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"\u4EE3\u767B\u5F55 \xB7 \u53EA\u8BFB"}),c==="unverified-ledger"&&(0,A.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"\u5386\u53F2\u76D8\u70B9\u53EA\u8BFB\uFF0C\u5C1A\u672A\u6838\u9A8C\u63A5\u7BA1"}),(0,A.jsxs)(dp,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,A.jsxs)(fp,{className:"stocktake-command border-b border-blue-100",children:[(0,A.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"\u76D8\u70B9\u9875\u9762",children:["sample","review"].map(C=>(0,A.jsx)($,{variant:r===C?"secondary":"ghost","aria-current":r===C?"page":void 0,disabled:Pt,onClick:()=>{C!==r&&(w(null),oe("loading"),l(C))},children:C==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8"},C))}),(0,A.jsxs)("div",{className:"stocktake-title",children:[(0,A.jsxs)("div",{className:"stocktake-title-left",children:[(0,A.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,A.jsx)(rr,{className:"h-5 w-5 text-blue-600"}),su,"\u6E05\u5355"]}),!!Io.length&&qc===Io.length&&(0,A.jsx)(Vr,{variant:"secondary",children:"\u5DF2\u5B8C\u6210"})]}),(0,A.jsxs)("div",{className:"stocktake-command-actions",children:[(0,A.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["\u4E13\u4E1A",(0,A.jsxs)("select",{"aria-label":"\u76D8\u70B9\u4E13\u4E1A",value:g,disabled:Pt,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:C=>{S(C.target.value),F(1)},children:[!!p.length&&(0,A.jsxs)("option",{value:"own",children:["\u672C\u4E13\u4E1A\uFF08",p.join("\u3001"),"\uFF09\u53CA\u672A\u586B\u4E13\u4E1A"]}),(0,A.jsx)("option",{value:"all",children:"\u5168\u90E8\u4E13\u4E1A"}),ih.map(C=>(0,A.jsx)("option",{value:C,children:C},C)),(0,A.jsx)("option",{value:"unassigned",children:"\u672A\u586B\u4E13\u4E1A"})]})]}),lh&&(0,A.jsxs)($,{variant:"outline",size:"sm",disabled:!nh||j||Pt||H==="loading",onClick:()=>void V0(),title:"\u5BFC\u51FA\u5F53\u524D\u697C\u680B\u6709\u5BFC\u51FA\u6743\u9650\u7684\u5168\u90E8\u8BB0\u5F55",children:[j?(0,A.jsx)(zt,{className:"h-4 w-4 animate-spin"}):(0,A.jsx)(Hs,{className:"h-4 w-4"}),j?"\u5BFC\u51FA\u4E2D\u2026":`\u5BFC\u51FA${m}${p.length?"\u672C\u4E13\u4E1A":"\u5168\u90E8"}\u8BB0\u5F55`]}),(0,A.jsx)(I0,{label:"\u76D8\u70B9\u6708\u4EFD",month:a,disabled:Pt,onChange:C=>{o(C),F(1),Be("all")}}),(0,A.jsxs)($,{variant:"outline",size:"sm",disabled:Pt||H==="loading",onClick:()=>{au(C=>C+1),lu&&(Uc.current=dr,Pc(C=>C+1)),Kr(!0)},"aria-label":"\u5237\u65B0\u76D8\u70B9\u72B6\u6001",children:[(0,A.jsx)(js,{className:"h-4 w-4"}),"\u5237\u65B0"]}),Co&&f&&(0,A.jsxs)($,{size:"sm",disabled:Pt||yn||H==="loading",onClick:()=>void F0(),children:[(0,A.jsx)(Vs,{className:"h-4 w-4"}),be==="submitting"?"\u63D0\u4EA4\u4E2D\u2026":yn?"\u751F\u6210\u4E2D":"\u751F\u6210\u672C\u6708\u6E05\u5355"]})]})]}),(0,A.jsx)("nav",{className:"stocktake-building-nav","aria-label":"\u76D8\u70B9\u697C\u680B",children:t.map(C=>{let E=he.current.get(`${r}:${a}:${C}`),q=h?.month===a?h.buildings.find(Et=>Et.building===C):null,G=r==="review"?q?.review:q,de=E&&[...E.lines,...E.browseLines||[]].filter(Et=>y(Et.inventory.specialty)),ge=G?.professionCounts?.filter(Et=>y(Et.specialty)),kt=de?.length??ge?.reduce((Et,zc)=>Et+zc.total,0)??(g==="all"?G?.total:void 0),Ta=de?.filter(Et=>Et.status==="confirmed").length??ge?.reduce((Et,zc)=>Et+zc.confirmed,0)??G?.confirmed??0;return(0,A.jsxs)($,{disabled:Pt,"aria-pressed":C===m,variant:"ghost",onClick:()=>{s(C),F(1),Be("all")},children:[C,(0,A.jsx)("span",{children:G?.status==="not_started"&&!E?"\u672A\u751F\u6210":kt===void 0?"\u2014":`${Ta}/${kt}`})]},C)})})]}),(be==="submitting"||yn||vn.length>0||Oe||Y?.month===a&&Y.status==="success")&&(0,A.jsxs)("div",{className:`stocktake-generation ${vn.length||Oe?"stocktake-generation-error":""}`,role:vn.length||Oe?"alert":"status",children:[be==="submitting"?(0,A.jsxs)(A.Fragment,{children:[(0,A.jsx)(zt,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u63D0\u4EA4\u751F\u6210\u4EFB\u52A1\u2026"]}):Oe?(0,A.jsx)("span",{children:Oe}):yn?(0,A.jsxs)(A.Fragment,{children:[(0,A.jsx)(zt,{className:`h-4 w-4 ${ee?"":"animate-spin"}`}),(0,A.jsx)("span",{children:ee?"\u540E\u53F0\u4ECD\u5728\u751F\u6210\uFF0C\u53EF\u79BB\u5F00\u9875\u9762":`\u6B63\u5728\u751F\u6210 \xB7 ${Y?.buildings.filter(C=>C.status==="done").length||0}/${Y?.buildings.length||0} \u680B`})]}):vn.length?(0,A.jsxs)("span",{children:[ph(vn),Y?.retryAt?" \xB7 \u5C06\u81EA\u52A8\u91CD\u8BD5":""]}):(0,A.jsx)("span",{children:"\u672C\u6708\u6E05\u5355\u5DF2\u751F\u6210"}),ee&&(0,A.jsx)($,{size:"sm",variant:"outline",onClick:()=>void Kr(!0),children:"\u67E5\u770B\u8FDB\u5EA6"})]}),ke&&(0,A.jsx)("div",{className:ke.error?"stocktake-error":"stocktake-generation",role:ke.error?"alert":"status",children:ke.text}),_&&(0,A.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,A.jsx)("span",{children:_}),(0,A.jsx)($,{size:"sm",variant:"outline",disabled:Pt,onClick:()=>void Kr(!0),children:"\u91CD\u65B0\u52A0\u8F7D"})]}),H==="loading"&&(0,A.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,A.jsx)(zt,{className:"animate-spin"}),"\u52A0\u8F7D\u4E2D"]}),H!=="loading"&&!k&&H!=="error"&&(0,A.jsxs)("div",{className:"stocktake-empty",children:[(0,A.jsx)(rr,{className:"h-7 w-7 text-slate-300"}),(0,A.jsxs)("span",{children:[m," \xB7"," ",yn?"\u6E05\u5355\u751F\u6210\u4E2D":Co?"\u5C1A\u672A\u751F\u6210\u76D8\u70B9\u6E05\u5355":"\u672C\u6708\u6682\u65E0\u76D8\u70B9\u660E\u7EC6"]})]}),k&&k.scope===r&&k.month===a&&k.building===m&&(0,A.jsxs)("section",{"aria-busy":th,className:"stocktake-list",children:[k.bulkTask&&(0,A.jsx)("div",{className:"stocktake-generation",role:k.bulkTask.status==="error"?"alert":"status",children:k.bulkTask.status==="error"?k.bulkTask.error:"\u6279\u91CF\u786E\u8BA4\u5904\u7406\u4E2D\uFF0C\u8349\u7A3F\u5DF2\u4FDD\u7559"}),!x&&(tu||Jp>0)&&(0,A.jsxs)("div",{className:"stocktake-generation",role:tu||je?.error?"alert":"status",children:[(0,A.jsx)("span",{children:je?.workerEnabled===!1?"\u98DE\u4E66\u7ED3\u679C\u540C\u6B65\u672A\u542F\u7528":tu||(je?.error?`\u98DE\u4E66\u540C\u6B65\u5931\u8D25 ${je.error} \u9879 \xB7 ${je.message}`:je&&je.pending+je.syncing>0?`\u98DE\u4E66\u540C\u6B65\u4E2D \xB7 \u5DF2\u540C\u6B65 ${je.success}/${Jp}`:"\u98DE\u4E66\u5DF2\u540C\u6B65")}),M&&je?.workerEnabled!==!1&&!!je?.error&&(0,A.jsx)($,{size:"sm",variant:"outline",disabled:Wp||!M,onClick:()=>void N0(),children:Wp?"\u63D0\u4EA4\u4E2D\u2026":"\u91CD\u8BD5\u540C\u6B65"}),tu&&!je?.error&&(0,A.jsx)($,{size:"sm",variant:"outline",onClick:()=>au(C=>C+1),children:"\u91CD\u65B0\u67E5\u8BE2\u540C\u6B65\u72B6\u6001"})]}),(0,A.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,A.jsxs)("div",{className:"stocktake-list-title",children:[m,su,"\u6E05\u5355",(0,A.jsxs)("span",{className:"stocktake-progress",children:["\u5DF2\u76D8 ",(0,A.jsx)("b",{children:qc})," / ",Io.length]}),(0,A.jsxs)("span",{className:"stocktake-progress",children:["\u5F85\u76D8 ",(0,A.jsx)("b",{children:Io.length-qc})]}),(0,A.jsxs)("span",{className:`stocktake-progress ${sh?"stocktake-difference":""}`,children:["\u5DEE\u5F02 ",(0,A.jsx)("b",{children:sh})]}),th&&(0,A.jsx)(zt,{"aria-label":"\u7B5B\u9009\u4E2D",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,A.jsxs)("div",{className:"stocktake-toolbar",children:[(0,A.jsx)("div",{className:"stocktake-filter","aria-label":"\u76D8\u70B9\u72B6\u6001",children:[["all","\u5168\u90E8"],["pending","\u5F85\u76D8"],["confirmed","\u5DF2\u76D8"],["difference","\u5DEE\u5F02"],["surplus","\u76D8\u76C8"],["shortage","\u76D8\u4E8F"],["matched","\u4E00\u81F4"]].map(([C,E])=>(0,A.jsx)($,{size:"sm",variant:Ft===C?"secondary":"ghost","aria-pressed":Ft===C,onClick:()=>{Be(C),F(1)},children:E},C))}),r==="review"&&I&&L&&Co&&k.status==="open"&&(0,A.jsx)($,{size:"sm",disabled:Pt||oh===k.lines.length,onClick:()=>Mc(!0),children:k.bulkTask&&["queued","running"].includes(k.bulkTask.status)?"\u67E5\u770B\u5904\u7406\u7ED3\u679C":p.length?"\u4E00\u952E\u786E\u8BA4\u672C\u4E13\u4E1A":"\u4E00\u952E\u786E\u8BA4"}),r==="review"&&N&&L&&Co&&k.latestBulk?.status==="confirmed"&&(0,A.jsx)($,{size:"sm",variant:"outline",disabled:Pt,onClick:()=>Oc(!0),children:"\u4E00\u952E\u64A4\u9500"}),(0,A.jsxs)("div",{className:"stocktake-search",children:[(0,A.jsx)(Qs,{"aria-hidden":"true"}),(0,A.jsx)(Ba,{"aria-label":"\u67E5\u627E\u76D8\u70B9\u6761\u76EE",placeholder:"\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u5E93\u4F4D",value:Bt,onChange:C=>{za(C.target.value),F(1)}})]})]})]}),k.shortfall>0&&(0,A.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["\u968F\u673A\u5019\u9009\u4E0D\u8DB3 ",k.shortfall," \u9879\uFF0C\u8FD1\u671F\u5DF2\u76D8\u6761\u76EE\u672A\u91CD\u590D\u62BD\u53D6\u3002"]}),Co&&k.status!=="completed"&&Ka(d,"update")&&(0,A.jsx)("p",{className:"stocktake-photo-hint",children:"\u53EF\u5C06\u7167\u7247\u62D6\u5230\u5BF9\u5E94\u8BB0\u5F55\uFF0C\u6216\u9009\u4E2D\u8BB0\u5F55\u540E\u6309 Ctrl+V \u7C98\u8D34\u3002"}),fr?.unavailable&&(0,A.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"\u53F0\u8D26\u6682\u672A\u66F4\u65B0\uFF0C\u663E\u793A\u6700\u8FD1\u53EF\u7528\u7684\u6570\u91CF\u3002"}),!fr?.unavailable&&!!fr?.value?.unavailable&&(0,A.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[fr.value.unavailable," \u9879\u6682\u672A\u53D6\u5F97\u53EF\u7528\u7684\u5269\u4F59\u5E93\u5B58\uFF0C\u8BF7\u6838\u5BF9\u5E93\u5B58\u6761\u76EE\u6216\u5355\u4F4D\u3002"]}),(0,A.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,A.jsx)("span",{children:"\u7269\u54C1 / \u7C7B\u522B\u53F7"}),(0,A.jsx)("span",{className:"stocktake-location",children:"\u5E93\u4F4D"}),(0,A.jsx)("span",{children:"\u6765\u6E90"}),(0,A.jsx)("span",{className:"stocktake-number",children:"\u53F0\u8D26\u6570\u91CF"}),(0,A.jsx)("span",{children:"\u5B9E\u76D8\u6570\u91CF"}),(0,A.jsx)("span",{className:"stocktake-number",children:"\u5DEE\u5F02"}),(0,A.jsx)("span",{children:"\u786E\u8BA4\u4EBA"}),(0,A.jsx)("span",{className:"stocktake-action-head",children:"\u64CD\u4F5C"})]}),H0.map(C=>(0,A.jsxs)("section",{"aria-label":`${C.name}\u76D8\u70B9\u5206\u7EC4`,children:[(0,A.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,A.jsx)("span",{children:C.name}),(0,A.jsxs)("small",{children:["\u5DF2\u76D8 ",C.confirmed," / ",C.total]})]}),C.lines.map(E=>{let q=U0.get(E.inventory.recordId);return(0,A.jsx)(C0,{line:E,scope:r,month:a,syncState:q?.[1]===E.version?q[2]:void 0,syncWorkerEnabled:je?.workerEnabled!==!1&&!x,readOnly:!Co||k.status==="completed"||!!(k.bulkTask&&["queued","running"].includes(k.bulkTask.status))||H==="submitting",searchPeople:$p,onSaved:q0,onPhotoSaved:_0,onBusy:z0,drafts:i},`${r}:${k.month}:${k.building}:${E.inventory.recordId}:${E.inventory.unit}:${E.lastUndoneAt||""}`)})]},C.name)),!gn.length&&(0,A.jsx)("div",{className:"stocktake-empty",children:k.lines.length||k.browseLines?.length?"\u5F53\u524D\u7B5B\u9009\u4E0B\u6CA1\u6709\u5339\u914D\u6761\u76EE":"\u672C\u697C\u672C\u6708\u65E0\u76D8\u70B9\u6761\u76EE"}),(0,A.jsxs)("div",{className:"stocktake-footer",children:[(0,A.jsxs)("span",{children:["\u7B2C ",mr," / ",_c," \u9875 \xB7 \u5171 ",gn.length," \u9879"]}),(0,A.jsxs)("div",{children:[(0,A.jsx)($,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0A\u4E00\u9875",disabled:mr<=1||Pt,onClick:()=>F(mr-1),children:(0,A.jsx)(_r,{})}),(0,A.jsx)($,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0B\u4E00\u9875",disabled:mr>=_c||Pt,onClick:()=>F(mr+1),children:(0,A.jsx)(zr,{})}),I&&L&&(0,A.jsx)($,{disabled:!Co||Pt||k.status==="completed",onClick:()=>void G0(),children:k.status==="completed"?"\u5DF2\u5B8C\u6210":H==="submitting"?"\u4FDD\u5B58\u4E2D\u2026":p.length?"\u5B8C\u6210\u672C\u4E13\u4E1A\u76D8\u70B9":"\u5B8C\u6210\u672C\u697C\u76D8\u70B9"})]})]})]})]})]}),r==="review"&&k?.scope===r&&k.month===a&&k.building===m&&(0,A.jsx)(w0,{open:M0,onOpenChange:Mc,sheet:nu||k,drafts:i,searchPeople:$p,onSubmitting:C=>{Tt.current===fe&&oe(C?"submitting":"ready")},onAccepted:C=>{let E={...k,bulkTask:C};he.current.set(fe,E),Tt.current===fe&&w(E)},onSaved:C=>{let E={...C,browseLines:C.browseLines??k.browseLines,browseStatus:C.browseStatus??k.browseStatus};he.current.set(fe,E),Tt.current===fe&&(ou.current=Date.now()+3e3,w(E),O(""))}},fe),r==="review"&&k?.scope===r&&k.month===a&&k.building===m&&(0,A.jsx)(R0,{open:O0,onOpenChange:Oc,sheet:k,onSubmitting:C=>{Tt.current===fe&&oe(C?"submitting":"ready")},onSaved:C=>{let E={...C,browseLines:C.browseLines??k.browseLines,browseStatus:C.browseStatus??k.browseStatus},q=new Set(k.lines.filter(G=>G.status==="confirmed").map(G=>G.inventory.recordId));E.lines.filter(G=>G.status==="draft"&&q.has(G.inventory.recordId)).forEach(G=>i.delete(`review:${a}:${m}:${G.inventory.recordId}`)),he.current.set(fe,E),Tt.current===fe&&(w(E),O(""))}},`undo:${fe}`)]})}var E0=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`;var Re=T(ae(),1);function b2(e,t){let a=e?.principal;if(!a?.accountId||!a.role||!a.effectiveAuthorization||!Array.isArray(e.allowedBuildings)||e.allowedBuildings.some(s=>!Gi.includes(s)))throw new Error("\u706F\u5854\u672A\u8FD4\u56DE\u6709\u6548\u7684\u76D8\u70B9\u8D26\u53F7\u6216\u697C\u680B\u8303\u56F4");let o=[...new Set(e.allowedBuildings)];if(!Ka(a,"read"))throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u67E5\u770B\u6743\u9650");if(!o.length)throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u53EF\u76D8\u70B9\u7684\u697C\u680B");let{mode:r,readOnlyReason:l}=e;return{principal:{...a,stocktakeReadOnly:t||r!=="active"&&r!=="fixture"||l==="unverified-ledger",stocktakeImpersonating:t},allowedBuildings:o,mode:r,readOnlyReason:l,historyMissing:e.historyMissing===!0,historyRestoring:e.historyRestoring===!0,canImportHistory:r==="readonly"&&e.canImportHistory===!0}}function x2({canImport:e,reload:t}){let[a,o]=(0,Ze.useState)(null),[r,l]=(0,Ze.useState)(""),[n,s]=(0,Ze.useState)(!1),u=(0,Ze.useRef)(null);(0,Ze.useEffect)(()=>()=>u.current?.abort(),[]);async function i(){if(!e||!a||u.current)return;let c=new AbortController;u.current=c,s(!0),l("");try{await _t.post("/api/inventory-management/stocktake/history-snapshot",a,{headers:{"Content-Type":"application/octet-stream"},signal:c.signal,timeout:9e4}),c.signal.aborted||await t(!0)}catch(d){if(c.signal.aborted)return;let p=d?.response,g=p?.data?.message;l(typeof g=="string"&&g?g:"\u672A\u80FD\u786E\u8BA4\u4E0A\u4F20\u7ED3\u679C\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u540E\u91CD\u8BD5"),p?.status===403&&await t()}finally{u.current=null,c.signal.aborted||s(!1)}}return(0,Re.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,Re.jsx)("h2",{className:"font-semibold",children:"\u76D8\u70B9\u5386\u53F2\u5FEB\u7167\u5C1A\u672A\u5B89\u88C5"}),e?(0,Re.jsxs)(Re.Fragment,{children:[(0,Re.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,Re.jsx)("span",{children:"\u9009\u62E9\u672A\u7ECF\u538B\u7F29\u7684\u539F\u59CB JSON \u5FEB\u7167\uFF08\u539F\u540D inventory-stocktake-ledger.json\uFF09"}),(0,Re.jsx)(Ba,{type:"file",accept:".json,application/json",disabled:n,onChange:c=>{o(c.currentTarget.files?.[0]??null),l("")}})]}),(0,Re.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u4EC5\u63A5\u53D7\u4E0E\u5168\u666F\u505C\u5199\u65F6\u6838\u9A8C\u7ED3\u679C\u4E00\u81F4\u7684\u5FEB\u7167\u3002"})]}):(0,Re.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u7BA1\u7406\u5458\u5B89\u88C5\u540E\uFF0C\u8BF7\u5237\u65B0\u67E5\u770B\u76D8\u70B9\u8BB0\u5F55\u3002"}),r&&(0,Re.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:r}),(0,Re.jsxs)("div",{className:"flex flex-wrap gap-2",children:[e&&(0,Re.jsx)($,{type:"button",size:"sm",disabled:!a||n,onClick:i,children:n?"\u6B63\u5728\u4E0A\u4F20\u2026":"\u4E0A\u4F20\u5386\u53F2\u5FEB\u7167"}),(0,Re.jsx)($,{type:"button",size:"sm",variant:"outline",disabled:n,onClick:()=>void t(),children:"\u5237\u65B0\u72B6\u6001"})]})]})}function S2({options:e,session:t}){let[a,o]=(0,Ze.useState)(e.readUrl);(0,Ze.useEffect)(()=>{let y=()=>o(e.readUrl());return window.addEventListener("popstate",y),()=>window.removeEventListener("popstate",y)},[e]);let r=(0,Ze.useMemo)(()=>new URL(a,window.location.origin),[a]),l=r.searchParams.get("scope"),n=l==="review"?"review":"sample",s=r.searchParams.get("month"),u=du(s),i=r.searchParams.get("building"),c=i&&t.allowedBuildings.includes(i)?i:t.allowedBuildings[0],d=r.searchParams.get("filter"),[p]=(0,Ze.useState)(()=>new ct(t.principal,t.principal.stocktakeReadOnly?null:void 0));(0,Ze.useEffect)(()=>{function y(x){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...p.values()].some(f=>f.dirty)&&(x.preventDefault(),x.returnValue="")}return window.addEventListener("beforeunload",y),()=>window.removeEventListener("beforeunload",y)},[p]);function g(y,x=!1){let f=new URL(e.readUrl(),window.location.origin);f.searchParams.set("scope",n==="sample"?"focus":"review"),f.searchParams.set("month",u),f.searchParams.set("building",c),f.searchParams.delete("filter");for(let[m,h]of Object.entries(y))f.searchParams.set(m,h);e.navigate("/stocktake?"+f.searchParams.toString(),x),o(e.readUrl())}let S=i!==null&&!t.allowedBuildings.includes(i)?"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u67E5\u770B\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u697C\u680B":s!==null&&s!==u?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u6708\u4EFD\u65E0\u6548":l!==null&&!["sample","focus","review"].includes(l)?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u7C7B\u578B\u65E0\u6548":"";return S?(0,Re.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,Re.jsx)("p",{role:"alert",children:S}),(0,Re.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>g({},!0),children:["\u6253\u5F00",u," \xB7 ",c,n==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8"]})]}):(0,Re.jsx)(xs.Provider,{value:t.principal,children:(0,Re.jsx)(Xp,{month:u,scope:n,initialBuilding:c,initialFilter:d,allowedBuildings:t.allowedBuildings,drafts:p,onBack:e.onBack,readOnlyReason:t.readOnlyReason,onBuildingChange:y=>g({building:y}),onMonthChange:y=>g({month:y}),onScopeChange:y=>g({scope:y==="sample"?"focus":"review"})})})}function L2({options:e}){let t=!!e.impersonationId,[a,o]=(0,Ze.useState)(null),[r,l]=(0,Ze.useState)(""),n=(0,Ze.useRef)(null),s=(0,Ze.useCallback)(async(i=!1)=>{n.current?.abort();let c=new AbortController;n.current=c,i&&o(null);try{let{data:d}=await _t.get("/api/inventory-management/stocktake/session",{signal:c.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(c.signal.aborted)return;let p=b2(d,t);o(p),l("")}catch(d){if(c.signal.aborted)return;o(null);let p=d?.response?.status;l(p===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":p===403?"\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u6743\u9650":p===409?"\u9875\u9762\u767B\u5F55\u8EAB\u4EFD\u5DF2\u53D8\u5316\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5":d instanceof Error&&!p&&!("isAxiosError"in d)?d.message:"\u76D8\u70B9\u8EAB\u4EFD\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5")}},[t]);if((0,Ze.useEffect)(()=>{s(!0);let i=()=>{document.visibilityState!=="hidden"&&s()},c=d=>{n.current?.abort(),o(null),l(d.detail===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u8BFB\u53D6\u8BE5\u76D8\u70B9\u8303\u56F4")};return window.addEventListener("focus",i),window.addEventListener("pageshow",i),document.addEventListener("visibilitychange",i),window.addEventListener("lighthouse-stocktake-access",c),()=>{n.current?.abort(),window.removeEventListener("focus",i),window.removeEventListener("pageshow",i),document.removeEventListener("visibilitychange",i),window.removeEventListener("lighthouse-stocktake-access",c)}},[s]),(0,Ze.useEffect)(()=>{if(!a?.historyRestoring)return;let i=window.setTimeout(()=>void s(),1200);return()=>window.clearTimeout(i)},[a,s]),!a)return(0,Re.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:r?"alert":"status",children:[r||"\u6B63\u5728\u6838\u5BF9\u76D8\u70B9\u6743\u9650\u2026"," ",r&&(0,Re.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void s(!0),children:"\u91CD\u65B0\u8BFB\u53D6"})]});let u=Zx(a.principal)+JSON.stringify([a.allowedBuildings,a.principal.stocktakeReadOnly]);return a.historyRestoring?(0,Re.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"\u6B63\u5728\u63A5\u5165\u5168\u666F\u76D8\u70B9\u5386\u53F2\u2026"}):a.historyMissing?(0,Re.jsx)(x2,{canImport:a.canImportHistory===!0,reload:s},u+a.canImportHistory):(0,Re.jsx)(S2,{options:e,session:a},u)}function TN(e,t){let a=document.createElement("style");a.textContent=E0;let o=document.createElement("div");o.className="lh-stocktake";let r=document.createElement("div");r.className="lh-stocktake",e.append(a,o),document.body.append(r);let l=_t.interceptors.request.use(s=>(s.headers.set("X-Clipflow-Impersonation",t.impersonationId||""),s)),n=(0,D0.createRoot)(o);return n.render((0,Re.jsx)(Ss.Provider,{value:r,children:(0,Re.jsx)(L2,{options:t})})),()=>{n.unmount(),_t.interceptors.request.eject(l),r.remove(),a.remove(),o.remove()}}export{TN as mountStocktake};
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
