import{b as Wa,c as TL,d as M,e as no,f as _h,g as Hh,h as Fh,i as Gh,j as Ou,k as md,l as pd,m as Vh,n as Bu,o as jh,p as hd,q as Pu,r as Xh,s as Qh,t as Nu,u as Wh,v as Yh,w as Kh,x as Zh,y as Jh,z as tt}from"./chunks/chunk-EZMVAEO4.mjs";var ig=Wa(te=>{"use strict";var yd=Symbol.for("react.transitional.element"),EL=Symbol.for("react.portal"),DL=Symbol.for("react.fragment"),ML=Symbol.for("react.strict_mode"),OL=Symbol.for("react.profiler"),BL=Symbol.for("react.consumer"),PL=Symbol.for("react.context"),NL=Symbol.for("react.forward_ref"),UL=Symbol.for("react.suspense"),qL=Symbol.for("react.memo"),og=Symbol.for("react.lazy"),zL=Symbol.for("react.activity"),$h=Symbol.iterator;function _L(e){return e===null||typeof e!="object"?null:(e=$h&&e[$h]||e["@@iterator"],typeof e=="function"?e:null)}var rg={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},lg=Object.assign,ng={};function yl(e,t,a){this.props=e,this.context=t,this.refs=ng,this.updater=a||rg}yl.prototype.isReactComponent={};yl.prototype.setState=function(e,t){if(typeof e!="object"&&typeof e!="function"&&e!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,e,t,"setState")};yl.prototype.forceUpdate=function(e){this.updater.enqueueForceUpdate(this,e,"forceUpdate")};function sg(){}sg.prototype=yl.prototype;function vd(e,t,a){this.props=e,this.context=t,this.refs=ng,this.updater=a||rg}var bd=vd.prototype=new sg;bd.constructor=vd;lg(bd,yl.prototype);bd.isPureReactComponent=!0;var eg=Array.isArray;function kd(){}var Be={H:null,A:null,T:null,S:null},ug=Object.prototype.hasOwnProperty;function xd(e,t,a){var o=a.ref;return{$$typeof:yd,type:e,key:t,ref:o!==void 0?o:null,props:a}}function HL(e,t){return xd(e.type,t,e.props)}function Sd(e){return typeof e=="object"&&e!==null&&e.$$typeof===yd}function FL(e){var t={"=":"=0",":":"=2"};return"$"+e.replace(/[=:]/g,function(a){return t[a]})}var tg=/\/+/g;function gd(e,t){return typeof e=="object"&&e!==null&&e.key!=null?FL(""+e.key):t.toString(36)}function GL(e){switch(e.status){case"fulfilled":return e.value;case"rejected":throw e.reason;default:switch(typeof e.status=="string"?e.then(kd,kd):(e.status="pending",e.then(function(t){e.status==="pending"&&(e.status="fulfilled",e.value=t)},function(t){e.status==="pending"&&(e.status="rejected",e.reason=t)})),e.status){case"fulfilled":return e.value;case"rejected":throw e.reason}}throw e}function kl(e,t,a,o,r){var l=typeof e;(l==="undefined"||l==="boolean")&&(e=null);var n=!1;if(e===null)n=!0;else switch(l){case"bigint":case"string":case"number":n=!0;break;case"object":switch(e.$$typeof){case yd:case EL:n=!0;break;case og:return n=e._init,kl(n(e._payload),t,a,o,r)}}if(n)return r=r(e),n=o===""?"."+gd(e,0):o,eg(r)?(a="",n!=null&&(a=n.replace(tg,"$&/")+"/"),kl(r,t,a,"",function(i){return i})):r!=null&&(Sd(r)&&(r=HL(r,a+(r.key==null||e&&e.key===r.key?"":(""+r.key).replace(tg,"$&/")+"/")+n)),t.push(r)),1;n=0;var s=o===""?".":o+":";if(eg(e))for(var u=0;u<e.length;u++)o=e[u],l=s+gd(o,u),n+=kl(o,t,a,l,r);else if(u=_L(e),typeof u=="function")for(e=u.call(e),u=0;!(o=e.next()).done;)o=o.value,l=s+gd(o,u++),n+=kl(o,t,a,l,r);else if(l==="object"){if(typeof e.then=="function")return kl(GL(e),t,a,o,r);throw t=String(e),Error("Objects are not valid as a React child (found: "+(t==="[object Object]"?"object with keys {"+Object.keys(e).join(", ")+"}":t)+"). If you meant to render a collection of children, use an array instead.")}return n}function Uu(e,t,a){if(e==null)return e;var o=[],r=0;return kl(e,o,"","",function(l){return t.call(a,l,r++)}),o}function VL(e){if(e._status===-1){var t=e._result;t=t(),t.then(function(a){(e._status===0||e._status===-1)&&(e._status=1,e._result=a)},function(a){(e._status===0||e._status===-1)&&(e._status=2,e._result=a)}),e._status===-1&&(e._status=0,e._result=t)}if(e._status===1)return e._result.default;throw e._result}var ag=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},jL={map:Uu,forEach:function(e,t,a){Uu(e,function(){t.apply(this,arguments)},a)},count:function(e){var t=0;return Uu(e,function(){t++}),t},toArray:function(e){return Uu(e,function(t){return t})||[]},only:function(e){if(!Sd(e))throw Error("React.Children.only expected to receive a single React element child.");return e}};te.Activity=zL;te.Children=jL;te.Component=yl;te.Fragment=DL;te.Profiler=OL;te.PureComponent=vd;te.StrictMode=ML;te.Suspense=UL;te.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Be;te.__COMPILER_RUNTIME={__proto__:null,c:function(e){return Be.H.useMemoCache(e)}};te.cache=function(e){return function(){return e.apply(null,arguments)}};te.cacheSignal=function(){return null};te.cloneElement=function(e,t,a){if(e==null)throw Error("The argument must be a React element, but you passed "+e+".");var o=lg({},e.props),r=e.key;if(t!=null)for(l in t.key!==void 0&&(r=""+t.key),t)!ug.call(t,l)||l==="key"||l==="__self"||l==="__source"||l==="ref"&&t.ref===void 0||(o[l]=t[l]);var l=arguments.length-2;if(l===1)o.children=a;else if(1<l){for(var n=Array(l),s=0;s<l;s++)n[s]=arguments[s+2];o.children=n}return xd(e.type,r,o)};te.createContext=function(e){return e={$$typeof:PL,_currentValue:e,_currentValue2:e,_threadCount:0,Provider:null,Consumer:null},e.Provider=e,e.Consumer={$$typeof:BL,_context:e},e};te.createElement=function(e,t,a){var o,r={},l=null;if(t!=null)for(o in t.key!==void 0&&(l=""+t.key),t)ug.call(t,o)&&o!=="key"&&o!=="__self"&&o!=="__source"&&(r[o]=t[o]);var n=arguments.length-2;if(n===1)r.children=a;else if(1<n){for(var s=Array(n),u=0;u<n;u++)s[u]=arguments[u+2];r.children=s}if(e&&e.defaultProps)for(o in n=e.defaultProps,n)r[o]===void 0&&(r[o]=n[o]);return xd(e,l,r)};te.createRef=function(){return{current:null}};te.forwardRef=function(e){return{$$typeof:NL,render:e}};te.isValidElement=Sd;te.lazy=function(e){return{$$typeof:og,_payload:{_status:-1,_result:e},_init:VL}};te.memo=function(e,t){return{$$typeof:qL,type:e,compare:t===void 0?null:t}};te.startTransition=function(e){var t=Be.T,a={};Be.T=a;try{var o=e(),r=Be.S;r!==null&&r(a,o),typeof o=="object"&&o!==null&&typeof o.then=="function"&&o.then(kd,ag)}catch(l){ag(l)}finally{t!==null&&a.types!==null&&(t.types=a.types),Be.T=t}};te.unstable_useCacheRefresh=function(){return Be.H.useCacheRefresh()};te.use=function(e){return Be.H.use(e)};te.useActionState=function(e,t,a){return Be.H.useActionState(e,t,a)};te.useCallback=function(e,t){return Be.H.useCallback(e,t)};te.useContext=function(e){return Be.H.useContext(e)};te.useDebugValue=function(){};te.useDeferredValue=function(e,t){return Be.H.useDeferredValue(e,t)};te.useEffect=function(e,t){return Be.H.useEffect(e,t)};te.useEffectEvent=function(e){return Be.H.useEffectEvent(e)};te.useId=function(){return Be.H.useId()};te.useImperativeHandle=function(e,t,a){return Be.H.useImperativeHandle(e,t,a)};te.useInsertionEffect=function(e,t){return Be.H.useInsertionEffect(e,t)};te.useLayoutEffect=function(e,t){return Be.H.useLayoutEffect(e,t)};te.useMemo=function(e,t){return Be.H.useMemo(e,t)};te.useOptimistic=function(e,t){return Be.H.useOptimistic(e,t)};te.useReducer=function(e,t,a){return Be.H.useReducer(e,t,a)};te.useRef=function(e){return Be.H.useRef(e)};te.useState=function(e){return Be.H.useState(e)};te.useSyncExternalStore=function(e,t,a){return Be.H.useSyncExternalStore(e,t,a)};te.useTransition=function(){return Be.H.useTransition()};te.version="19.2.4"});var ae=Wa((fT,cg)=>{"use strict";cg.exports=ig()});var bg=Wa(He=>{"use strict";function wd(e,t){var a=e.length;e.push(t);e:for(;0<a;){var o=a-1>>>1,r=e[o];if(0<qu(r,t))e[o]=t,e[a]=r,a=o;else break e}}function Ya(e){return e.length===0?null:e[0]}function _u(e){if(e.length===0)return null;var t=e[0],a=e.pop();if(a!==t){e[0]=a;e:for(var o=0,r=e.length,l=r>>>1;o<l;){var n=2*(o+1)-1,s=e[n],u=n+1,i=e[u];if(0>qu(s,a))u<r&&0>qu(i,s)?(e[o]=i,e[u]=a,o=u):(e[o]=s,e[n]=a,o=n);else if(u<r&&0>qu(i,a))e[o]=i,e[u]=a,o=u;else break e}}return t}function qu(e,t){var a=e.sortIndex-t.sortIndex;return a!==0?a:e.id-t.id}He.unstable_now=void 0;typeof performance=="object"&&typeof performance.now=="function"?(dg=performance,He.unstable_now=function(){return dg.now()}):(Ld=Date,fg=Ld.now(),He.unstable_now=function(){return Ld.now()-fg});var dg,Ld,fg,so=[],Oo=[],XL=1,va=null,qt=3,Rd=!1,_n=!1,Hn=!1,Ad=!1,hg=typeof setTimeout=="function"?setTimeout:null,gg=typeof clearTimeout=="function"?clearTimeout:null,mg=typeof setImmediate<"u"?setImmediate:null;function zu(e){for(var t=Ya(Oo);t!==null;){if(t.callback===null)_u(Oo);else if(t.startTime<=e)_u(Oo),t.sortIndex=t.expirationTime,wd(so,t);else break;t=Ya(Oo)}}function Td(e){if(Hn=!1,zu(e),!_n)if(Ya(so)!==null)_n=!0,bl||(bl=!0,vl());else{var t=Ya(Oo);t!==null&&Ed(Td,t.startTime-e)}}var bl=!1,Fn=-1,kg=5,yg=-1;function vg(){return Ad?!0:!(He.unstable_now()-yg<kg)}function Cd(){if(Ad=!1,bl){var e=He.unstable_now();yg=e;var t=!0;try{e:{_n=!1,Hn&&(Hn=!1,gg(Fn),Fn=-1),Rd=!0;var a=qt;try{t:{for(zu(e),va=Ya(so);va!==null&&!(va.expirationTime>e&&vg());){var o=va.callback;if(typeof o=="function"){va.callback=null,qt=va.priorityLevel;var r=o(va.expirationTime<=e);if(e=He.unstable_now(),typeof r=="function"){va.callback=r,zu(e),t=!0;break t}va===Ya(so)&&_u(so),zu(e)}else _u(so);va=Ya(so)}if(va!==null)t=!0;else{var l=Ya(Oo);l!==null&&Ed(Td,l.startTime-e),t=!1}}break e}finally{va=null,qt=a,Rd=!1}t=void 0}}finally{t?vl():bl=!1}}}var vl;typeof mg=="function"?vl=function(){mg(Cd)}:typeof MessageChannel<"u"?(Id=new MessageChannel,pg=Id.port2,Id.port1.onmessage=Cd,vl=function(){pg.postMessage(null)}):vl=function(){hg(Cd,0)};var Id,pg;function Ed(e,t){Fn=hg(function(){e(He.unstable_now())},t)}He.unstable_IdlePriority=5;He.unstable_ImmediatePriority=1;He.unstable_LowPriority=4;He.unstable_NormalPriority=3;He.unstable_Profiling=null;He.unstable_UserBlockingPriority=2;He.unstable_cancelCallback=function(e){e.callback=null};He.unstable_forceFrameRate=function(e){0>e||125<e?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):kg=0<e?Math.floor(1e3/e):5};He.unstable_getCurrentPriorityLevel=function(){return qt};He.unstable_next=function(e){switch(qt){case 1:case 2:case 3:var t=3;break;default:t=qt}var a=qt;qt=t;try{return e()}finally{qt=a}};He.unstable_requestPaint=function(){Ad=!0};He.unstable_runWithPriority=function(e,t){switch(e){case 1:case 2:case 3:case 4:case 5:break;default:e=3}var a=qt;qt=e;try{return t()}finally{qt=a}};He.unstable_scheduleCallback=function(e,t,a){var o=He.unstable_now();switch(typeof a=="object"&&a!==null?(a=a.delay,a=typeof a=="number"&&0<a?o+a:o):a=o,e){case 1:var r=-1;break;case 2:r=250;break;case 5:r=1073741823;break;case 4:r=1e4;break;default:r=5e3}return r=a+r,e={id:XL++,callback:t,priorityLevel:e,startTime:a,expirationTime:r,sortIndex:-1},a>o?(e.sortIndex=a,wd(Oo,e),Ya(so)===null&&e===Ya(Oo)&&(Hn?(gg(Fn),Fn=-1):Hn=!0,Ed(Td,a-o))):(e.sortIndex=r,wd(so,e),_n||Rd||(_n=!0,bl||(bl=!0,vl()))),e};He.unstable_shouldYield=vg;He.unstable_wrapCallback=function(e){var t=qt;return function(){var a=qt;qt=t;try{return e.apply(this,arguments)}finally{qt=a}}}});var Sg=Wa((pT,xg)=>{"use strict";xg.exports=bg()});var Cg=Wa(Vt=>{"use strict";var QL=ae();function Lg(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Bo(){}var Gt={d:{f:Bo,r:function(){throw Error(Lg(522))},D:Bo,C:Bo,L:Bo,m:Bo,X:Bo,S:Bo,M:Bo},p:0,findDOMNode:null},WL=Symbol.for("react.portal");function YL(e,t,a){var o=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:WL,key:o==null?null:""+o,children:e,containerInfo:t,implementation:a}}var Gn=QL.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function Hu(e,t){if(e==="font")return"";if(typeof t=="string")return t==="use-credentials"?t:""}Vt.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Gt;Vt.createPortal=function(e,t){var a=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!t||t.nodeType!==1&&t.nodeType!==9&&t.nodeType!==11)throw Error(Lg(299));return YL(e,t,null,a)};Vt.flushSync=function(e){var t=Gn.T,a=Gt.p;try{if(Gn.T=null,Gt.p=2,e)return e()}finally{Gn.T=t,Gt.p=a,Gt.d.f()}};Vt.preconnect=function(e,t){typeof e=="string"&&(t?(t=t.crossOrigin,t=typeof t=="string"?t==="use-credentials"?t:"":void 0):t=null,Gt.d.C(e,t))};Vt.prefetchDNS=function(e){typeof e=="string"&&Gt.d.D(e)};Vt.preinit=function(e,t){if(typeof e=="string"&&t&&typeof t.as=="string"){var a=t.as,o=Hu(a,t.crossOrigin),r=typeof t.integrity=="string"?t.integrity:void 0,l=typeof t.fetchPriority=="string"?t.fetchPriority:void 0;a==="style"?Gt.d.S(e,typeof t.precedence=="string"?t.precedence:void 0,{crossOrigin:o,integrity:r,fetchPriority:l}):a==="script"&&Gt.d.X(e,{crossOrigin:o,integrity:r,fetchPriority:l,nonce:typeof t.nonce=="string"?t.nonce:void 0})}};Vt.preinitModule=function(e,t){if(typeof e=="string")if(typeof t=="object"&&t!==null){if(t.as==null||t.as==="script"){var a=Hu(t.as,t.crossOrigin);Gt.d.M(e,{crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0})}}else t==null&&Gt.d.M(e)};Vt.preload=function(e,t){if(typeof e=="string"&&typeof t=="object"&&t!==null&&typeof t.as=="string"){var a=t.as,o=Hu(a,t.crossOrigin);Gt.d.L(e,a,{crossOrigin:o,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0,type:typeof t.type=="string"?t.type:void 0,fetchPriority:typeof t.fetchPriority=="string"?t.fetchPriority:void 0,referrerPolicy:typeof t.referrerPolicy=="string"?t.referrerPolicy:void 0,imageSrcSet:typeof t.imageSrcSet=="string"?t.imageSrcSet:void 0,imageSizes:typeof t.imageSizes=="string"?t.imageSizes:void 0,media:typeof t.media=="string"?t.media:void 0})}};Vt.preloadModule=function(e,t){if(typeof e=="string")if(t){var a=Hu(t.as,t.crossOrigin);Gt.d.m(e,{as:typeof t.as=="string"&&t.as!=="script"?t.as:void 0,crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0})}else Gt.d.m(e)};Vt.requestFormReset=function(e){Gt.d.r(e)};Vt.unstable_batchedUpdates=function(e,t){return e(t)};Vt.useFormState=function(e,t,a){return Gn.H.useFormState(e,t,a)};Vt.useFormStatus=function(){return Gn.H.useHostTransitionStatus()};Vt.version="19.2.4"});var Vn=Wa((gT,wg)=>{"use strict";function Ig(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(Ig)}catch(e){console.error(e)}}Ig(),wg.exports=Cg()});var qb=Wa(fc=>{"use strict";var gt=Sg(),Jk=ae(),KL=Vn();function T(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function $k(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function Es(e){var t=e,a=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(a=t.return),e=t.return;while(e)}return t.tag===3?a:null}function ey(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function ty(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Rg(e){if(Es(e)!==e)throw Error(T(188))}function ZL(e){var t=e.alternate;if(!t){if(t=Es(e),t===null)throw Error(T(188));return t!==e?null:e}for(var a=e,o=t;;){var r=a.return;if(r===null)break;var l=r.alternate;if(l===null){if(o=r.return,o!==null){a=o;continue}break}if(r.child===l.child){for(l=r.child;l;){if(l===a)return Rg(r),e;if(l===o)return Rg(r),t;l=l.sibling}throw Error(T(188))}if(a.return!==o.return)a=r,o=l;else{for(var n=!1,s=r.child;s;){if(s===a){n=!0,a=r,o=l;break}if(s===o){n=!0,o=r,a=l;break}s=s.sibling}if(!n){for(s=l.child;s;){if(s===a){n=!0,a=l,o=r;break}if(s===o){n=!0,o=l,a=r;break}s=s.sibling}if(!n)throw Error(T(189))}}if(a.alternate!==o)throw Error(T(190))}if(a.tag!==3)throw Error(T(188));return a.stateNode.current===a?e:t}function ay(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=ay(e),t!==null)return t;e=e.sibling}return null}var Ue=Object.assign,JL=Symbol.for("react.element"),Fu=Symbol.for("react.transitional.element"),Jn=Symbol.for("react.portal"),wl=Symbol.for("react.fragment"),oy=Symbol.for("react.strict_mode"),df=Symbol.for("react.profiler"),ry=Symbol.for("react.consumer"),go=Symbol.for("react.context"),nm=Symbol.for("react.forward_ref"),ff=Symbol.for("react.suspense"),mf=Symbol.for("react.suspense_list"),sm=Symbol.for("react.memo"),Po=Symbol.for("react.lazy");Symbol.for("react.scope");var pf=Symbol.for("react.activity");Symbol.for("react.legacy_hidden");Symbol.for("react.tracing_marker");var $L=Symbol.for("react.memo_cache_sentinel");Symbol.for("react.view_transition");var Ag=Symbol.iterator;function jn(e){return e===null||typeof e!="object"?null:(e=Ag&&e[Ag]||e["@@iterator"],typeof e=="function"?e:null)}var eC=Symbol.for("react.client.reference");function hf(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===eC?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case wl:return"Fragment";case df:return"Profiler";case oy:return"StrictMode";case ff:return"Suspense";case mf:return"SuspenseList";case pf:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case Jn:return"Portal";case go:return e.displayName||"Context";case ry:return(e._context.displayName||"Context")+".Consumer";case nm:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case sm:return t=e.displayName||null,t!==null?t:hf(e.type)||"Memo";case Po:t=e._payload,e=e._init;try{return hf(e(t))}catch{}}return null}var $n=Array.isArray,Z=Jk.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,ye=KL.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,Mr={pending:!1,data:null,method:null,action:null},gf=[],Rl=-1;function eo(e){return{current:e}}function wt(e){0>Rl||(e.current=gf[Rl],gf[Rl]=null,Rl--)}function De(e,t){Rl++,gf[Rl]=e.current,e.current=t}var $a=eo(null),gs=eo(null),Xo=eo(null),xi=eo(null);function Si(e,t){switch(De(Xo,t),De(gs,e),De($a,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?Pk(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=Pk(t),e=Cb(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}wt($a),De($a,e)}function jl(){wt($a),wt(gs),wt(Xo)}function kf(e){e.memoizedState!==null&&De(xi,e);var t=$a.current,a=Cb(t,e.type);t!==a&&(De(gs,e),De($a,a))}function Li(e){gs.current===e&&(wt($a),wt(gs)),xi.current===e&&(wt(xi),Rs._currentValue=Mr)}var Dd,Tg;function Ar(e){if(Dd===void 0)try{throw Error()}catch(a){var t=a.stack.trim().match(/\n( *(at )?)/);Dd=t&&t[1]||"",Tg=-1<a.stack.indexOf(`
    at`)?" (<anonymous>)":-1<a.stack.indexOf("@")?"@unknown:0:0":""}return`
`+Dd+e+Tg}var Md=!1;function Od(e,t){if(!e||Md)return"";Md=!0;var a=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var o={DetermineComponentFrameRoot:function(){try{if(t){var m=function(){throw Error()};if(Object.defineProperty(m.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(m,[])}catch(h){var f=h}Reflect.construct(e,[],m)}else{try{m.call()}catch(h){f=h}e.call(m.prototype)}}else{try{throw Error()}catch(h){f=h}(m=e())&&typeof m.catch=="function"&&m.catch(function(){})}}catch(h){if(h&&f&&typeof h.stack=="string")return[h.stack,f.stack]}return[null,null]}};o.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var r=Object.getOwnPropertyDescriptor(o.DetermineComponentFrameRoot,"name");r&&r.configurable&&Object.defineProperty(o.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var l=o.DetermineComponentFrameRoot(),n=l[0],s=l[1];if(n&&s){var u=n.split(`
`),i=s.split(`
`);for(r=o=0;o<u.length&&!u[o].includes("DetermineComponentFrameRoot");)o++;for(;r<i.length&&!i[r].includes("DetermineComponentFrameRoot");)r++;if(o===u.length||r===i.length)for(o=u.length-1,r=i.length-1;1<=o&&0<=r&&u[o]!==i[r];)r--;for(;1<=o&&0<=r;o--,r--)if(u[o]!==i[r]){if(o!==1||r!==1)do if(o--,r--,0>r||u[o]!==i[r]){var d=`
`+u[o].replace(" at new "," at ");return e.displayName&&d.includes("<anonymous>")&&(d=d.replace("<anonymous>",e.displayName)),d}while(1<=o&&0<=r);break}}}finally{Md=!1,Error.prepareStackTrace=a}return(a=e?e.displayName||e.name:"")?Ar(a):""}function tC(e,t){switch(e.tag){case 26:case 27:case 5:return Ar(e.type);case 16:return Ar("Lazy");case 13:return e.child!==t&&t!==null?Ar("Suspense Fallback"):Ar("Suspense");case 19:return Ar("SuspenseList");case 0:case 15:return Od(e.type,!1);case 11:return Od(e.type.render,!1);case 1:return Od(e.type,!0);case 31:return Ar("Activity");default:return""}}function Eg(e){try{var t="",a=null;do t+=tC(e,a),a=e,e=e.return;while(e);return t}catch(o){return`
Error generating stack: `+o.message+`
`+o.stack}}var yf=Object.prototype.hasOwnProperty,um=gt.unstable_scheduleCallback,Bd=gt.unstable_cancelCallback,aC=gt.unstable_shouldYield,oC=gt.unstable_requestPaint,da=gt.unstable_now,rC=gt.unstable_getCurrentPriorityLevel,ly=gt.unstable_ImmediatePriority,ny=gt.unstable_UserBlockingPriority,Ci=gt.unstable_NormalPriority,lC=gt.unstable_LowPriority,sy=gt.unstable_IdlePriority,nC=gt.log,sC=gt.unstable_setDisableYieldValue,Ds=null,fa=null;function Ho(e){if(typeof nC=="function"&&sC(e),fa&&typeof fa.setStrictMode=="function")try{fa.setStrictMode(Ds,e)}catch{}}var ma=Math.clz32?Math.clz32:cC,uC=Math.log,iC=Math.LN2;function cC(e){return e>>>=0,e===0?32:31-(uC(e)/iC|0)|0}var Gu=256,Vu=262144,ju=4194304;function Tr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Ki(e,t,a){var o=e.pendingLanes;if(o===0)return 0;var r=0,l=e.suspendedLanes,n=e.pingedLanes;e=e.warmLanes;var s=o&134217727;return s!==0?(o=s&~l,o!==0?r=Tr(o):(n&=s,n!==0?r=Tr(n):a||(a=s&~e,a!==0&&(r=Tr(a))))):(s=o&~l,s!==0?r=Tr(s):n!==0?r=Tr(n):a||(a=o&~e,a!==0&&(r=Tr(a)))),r===0?0:t!==0&&t!==r&&(t&l)===0&&(l=r&-r,a=t&-t,l>=a||l===32&&(a&4194048)!==0)?t:r}function Ms(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function dC(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function uy(){var e=ju;return ju<<=1,(ju&62914560)===0&&(ju=4194304),e}function Pd(e){for(var t=[],a=0;31>a;a++)t.push(e);return t}function Os(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function fC(e,t,a,o,r,l){var n=e.pendingLanes;e.pendingLanes=a,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=a,e.entangledLanes&=a,e.errorRecoveryDisabledLanes&=a,e.shellSuspendCounter=0;var s=e.entanglements,u=e.expirationTimes,i=e.hiddenUpdates;for(a=n&~a;0<a;){var d=31-ma(a),m=1<<d;s[d]=0,u[d]=-1;var f=i[d];if(f!==null)for(i[d]=null,d=0;d<f.length;d++){var h=f[d];h!==null&&(h.lane&=-536870913)}a&=~m}o!==0&&iy(e,o,0),l!==0&&r===0&&e.tag!==0&&(e.suspendedLanes|=l&~(n&~t))}function iy(e,t,a){e.pendingLanes|=t,e.suspendedLanes&=~t;var o=31-ma(t);e.entangledLanes|=t,e.entanglements[o]=e.entanglements[o]|1073741824|a&261930}function cy(e,t){var a=e.entangledLanes|=t;for(e=e.entanglements;a;){var o=31-ma(a),r=1<<o;r&t|e[o]&t&&(e[o]|=t),a&=~r}}function dy(e,t){var a=t&-t;return a=(a&42)!==0?1:im(a),(a&(e.suspendedLanes|t))!==0?0:a}function im(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function cm(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function fy(){var e=ye.p;return e!==0?e:(e=window.event,e===void 0?32:Pb(e.type))}function Dg(e,t){var a=ye.p;try{return ye.p=e,t()}finally{ye.p=a}}var lr=Math.random().toString(36).slice(2),Tt="__reactFiber$"+lr,ea="__reactProps$"+lr,an="__reactContainer$"+lr,vf="__reactEvents$"+lr,mC="__reactListeners$"+lr,pC="__reactHandles$"+lr,Mg="__reactResources$"+lr,Bs="__reactMarker$"+lr;function dm(e){delete e[Tt],delete e[ea],delete e[vf],delete e[mC],delete e[pC]}function Al(e){var t=e[Tt];if(t)return t;for(var a=e.parentNode;a;){if(t=a[an]||a[Tt]){if(a=t.alternate,t.child!==null||a!==null&&a.child!==null)for(e=_k(e);e!==null;){if(a=e[Tt])return a;e=_k(e)}return t}e=a,a=e.parentNode}return null}function on(e){if(e=e[Tt]||e[an]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function es(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(T(33))}function ql(e){var t=e[Mg];return t||(t=e[Mg]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function It(e){e[Bs]=!0}var my=new Set,py={};function Fr(e,t){Xl(e,t),Xl(e+"Capture",t)}function Xl(e,t){for(py[e]=t,e=0;e<t.length;e++)my.add(t[e])}var hC=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),Og={},Bg={};function gC(e){return yf.call(Bg,e)?!0:yf.call(Og,e)?!1:hC.test(e)?Bg[e]=!0:(Og[e]=!0,!1)}function ni(e,t,a){if(gC(t))if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var o=t.toLowerCase().slice(0,5);if(o!=="data-"&&o!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+a)}}function Xu(e,t,a){if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+a)}}function uo(e,t,a,o){if(o===null)e.removeAttribute(a);else{switch(typeof o){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(a);return}e.setAttributeNS(t,a,""+o)}}function xa(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function hy(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function kC(e,t,a){var o=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof o<"u"&&typeof o.get=="function"&&typeof o.set=="function"){var r=o.get,l=o.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return r.call(this)},set:function(n){a=""+n,l.call(this,n)}}),Object.defineProperty(e,t,{enumerable:o.enumerable}),{getValue:function(){return a},setValue:function(n){a=""+n},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function bf(e){if(!e._valueTracker){var t=hy(e)?"checked":"value";e._valueTracker=kC(e,t,""+e[t])}}function gy(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var a=t.getValue(),o="";return e&&(o=hy(e)?e.checked?"true":"false":e.value),e=o,e!==a?(t.setValue(e),!0):!1}function Ii(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var yC=/[\n"\\]/g;function Ca(e){return e.replace(yC,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function xf(e,t,a,o,r,l,n,s){e.name="",n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"?e.type=n:e.removeAttribute("type"),t!=null?n==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+xa(t)):e.value!==""+xa(t)&&(e.value=""+xa(t)):n!=="submit"&&n!=="reset"||e.removeAttribute("value"),t!=null?Sf(e,n,xa(t)):a!=null?Sf(e,n,xa(a)):o!=null&&e.removeAttribute("value"),r==null&&l!=null&&(e.defaultChecked=!!l),r!=null&&(e.checked=r&&typeof r!="function"&&typeof r!="symbol"),s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"?e.name=""+xa(s):e.removeAttribute("name")}function ky(e,t,a,o,r,l,n,s){if(l!=null&&typeof l!="function"&&typeof l!="symbol"&&typeof l!="boolean"&&(e.type=l),t!=null||a!=null){if(!(l!=="submit"&&l!=="reset"||t!=null)){bf(e);return}a=a!=null?""+xa(a):"",t=t!=null?""+xa(t):a,s||t===e.value||(e.value=t),e.defaultValue=t}o=o??r,o=typeof o!="function"&&typeof o!="symbol"&&!!o,e.checked=s?e.checked:!!o,e.defaultChecked=!!o,n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"&&(e.name=n),bf(e)}function Sf(e,t,a){t==="number"&&Ii(e.ownerDocument)===e||e.defaultValue===""+a||(e.defaultValue=""+a)}function zl(e,t,a,o){if(e=e.options,t){t={};for(var r=0;r<a.length;r++)t["$"+a[r]]=!0;for(a=0;a<e.length;a++)r=t.hasOwnProperty("$"+e[a].value),e[a].selected!==r&&(e[a].selected=r),r&&o&&(e[a].defaultSelected=!0)}else{for(a=""+xa(a),t=null,r=0;r<e.length;r++){if(e[r].value===a){e[r].selected=!0,o&&(e[r].defaultSelected=!0);return}t!==null||e[r].disabled||(t=e[r])}t!==null&&(t.selected=!0)}}function yy(e,t,a){if(t!=null&&(t=""+xa(t),t!==e.value&&(e.value=t),a==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=a!=null?""+xa(a):""}function vy(e,t,a,o){if(t==null){if(o!=null){if(a!=null)throw Error(T(92));if($n(o)){if(1<o.length)throw Error(T(93));o=o[0]}a=o}a==null&&(a=""),t=a}a=xa(t),e.defaultValue=a,o=e.textContent,o===a&&o!==""&&o!==null&&(e.value=o),bf(e)}function Ql(e,t){if(t){var a=e.firstChild;if(a&&a===e.lastChild&&a.nodeType===3){a.nodeValue=t;return}}e.textContent=t}var vC=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function Pg(e,t,a){var o=t.indexOf("--")===0;a==null||typeof a=="boolean"||a===""?o?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":o?e.setProperty(t,a):typeof a!="number"||a===0||vC.has(t)?t==="float"?e.cssFloat=a:e[t]=(""+a).trim():e[t]=a+"px"}function by(e,t,a){if(t!=null&&typeof t!="object")throw Error(T(62));if(e=e.style,a!=null){for(var o in a)!a.hasOwnProperty(o)||t!=null&&t.hasOwnProperty(o)||(o.indexOf("--")===0?e.setProperty(o,""):o==="float"?e.cssFloat="":e[o]="");for(var r in t)o=t[r],t.hasOwnProperty(r)&&a[r]!==o&&Pg(e,r,o)}else for(var l in t)t.hasOwnProperty(l)&&Pg(e,l,t[l])}function fm(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var bC=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),xC=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function si(e){return xC.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function ko(){}var Lf=null;function mm(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var Tl=null,_l=null;function Ng(e){var t=on(e);if(t&&(e=t.stateNode)){var a=e[ea]||null;e:switch(e=t.stateNode,t.type){case"input":if(xf(e,a.value,a.defaultValue,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name),t=a.name,a.type==="radio"&&t!=null){for(a=e;a.parentNode;)a=a.parentNode;for(a=a.querySelectorAll('input[name="'+Ca(""+t)+'"][type="radio"]'),t=0;t<a.length;t++){var o=a[t];if(o!==e&&o.form===e.form){var r=o[ea]||null;if(!r)throw Error(T(90));xf(o,r.value,r.defaultValue,r.defaultValue,r.checked,r.defaultChecked,r.type,r.name)}}for(t=0;t<a.length;t++)o=a[t],o.form===e.form&&gy(o)}break e;case"textarea":yy(e,a.value,a.defaultValue);break e;case"select":t=a.value,t!=null&&zl(e,!!a.multiple,t,!1)}}}var Nd=!1;function xy(e,t,a){if(Nd)return e(t,a);Nd=!0;try{var o=e(t);return o}finally{if(Nd=!1,(Tl!==null||_l!==null)&&(uc(),Tl&&(t=Tl,e=_l,_l=Tl=null,Ng(t),e)))for(t=0;t<e.length;t++)Ng(e[t])}}function ks(e,t){var a=e.stateNode;if(a===null)return null;var o=a[ea]||null;if(o===null)return null;a=o[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(o=!o.disabled)||(e=e.type,o=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!o;break e;default:e=!1}if(e)return null;if(a&&typeof a!="function")throw Error(T(231,t,typeof a));return a}var So=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),Cf=!1;if(So)try{xl={},Object.defineProperty(xl,"passive",{get:function(){Cf=!0}}),window.addEventListener("test",xl,xl),window.removeEventListener("test",xl,xl)}catch{Cf=!1}var xl,Fo=null,pm=null,ui=null;function Sy(){if(ui)return ui;var e,t=pm,a=t.length,o,r="value"in Fo?Fo.value:Fo.textContent,l=r.length;for(e=0;e<a&&t[e]===r[e];e++);var n=a-e;for(o=1;o<=n&&t[a-o]===r[l-o];o++);return ui=r.slice(e,1<o?1-o:void 0)}function ii(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function Qu(){return!0}function Ug(){return!1}function ta(e){function t(a,o,r,l,n){this._reactName=a,this._targetInst=r,this.type=o,this.nativeEvent=l,this.target=n,this.currentTarget=null;for(var s in e)e.hasOwnProperty(s)&&(a=e[s],this[s]=a?a(l):l[s]);return this.isDefaultPrevented=(l.defaultPrevented!=null?l.defaultPrevented:l.returnValue===!1)?Qu:Ug,this.isPropagationStopped=Ug,this}return Ue(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var a=this.nativeEvent;a&&(a.preventDefault?a.preventDefault():typeof a.returnValue!="unknown"&&(a.returnValue=!1),this.isDefaultPrevented=Qu)},stopPropagation:function(){var a=this.nativeEvent;a&&(a.stopPropagation?a.stopPropagation():typeof a.cancelBubble!="unknown"&&(a.cancelBubble=!0),this.isPropagationStopped=Qu)},persist:function(){},isPersistent:Qu}),t}var Gr={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Zi=ta(Gr),Ps=Ue({},Gr,{view:0,detail:0}),SC=ta(Ps),Ud,qd,Xn,Ji=Ue({},Ps,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:hm,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Xn&&(Xn&&e.type==="mousemove"?(Ud=e.screenX-Xn.screenX,qd=e.screenY-Xn.screenY):qd=Ud=0,Xn=e),Ud)},movementY:function(e){return"movementY"in e?e.movementY:qd}}),qg=ta(Ji),LC=Ue({},Ji,{dataTransfer:0}),CC=ta(LC),IC=Ue({},Ps,{relatedTarget:0}),zd=ta(IC),wC=Ue({},Gr,{animationName:0,elapsedTime:0,pseudoElement:0}),RC=ta(wC),AC=Ue({},Gr,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),TC=ta(AC),EC=Ue({},Gr,{data:0}),zg=ta(EC),DC={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},MC={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},OC={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function BC(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=OC[e])?!!t[e]:!1}function hm(){return BC}var PC=Ue({},Ps,{key:function(e){if(e.key){var t=DC[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=ii(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?MC[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:hm,charCode:function(e){return e.type==="keypress"?ii(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?ii(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),NC=ta(PC),UC=Ue({},Ji,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),_g=ta(UC),qC=Ue({},Ps,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:hm}),zC=ta(qC),_C=Ue({},Gr,{propertyName:0,elapsedTime:0,pseudoElement:0}),HC=ta(_C),FC=Ue({},Ji,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),GC=ta(FC),VC=Ue({},Gr,{newState:0,oldState:0}),jC=ta(VC),XC=[9,13,27,32],gm=So&&"CompositionEvent"in window,os=null;So&&"documentMode"in document&&(os=document.documentMode);var QC=So&&"TextEvent"in window&&!os,Ly=So&&(!gm||os&&8<os&&11>=os),Hg=" ",Fg=!1;function Cy(e,t){switch(e){case"keyup":return XC.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Iy(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var El=!1;function WC(e,t){switch(e){case"compositionend":return Iy(t);case"keypress":return t.which!==32?null:(Fg=!0,Hg);case"textInput":return e=t.data,e===Hg&&Fg?null:e;default:return null}}function YC(e,t){if(El)return e==="compositionend"||!gm&&Cy(e,t)?(e=Sy(),ui=pm=Fo=null,El=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return Ly&&t.locale!=="ko"?null:t.data;default:return null}}var KC={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function Gg(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!KC[e.type]:t==="textarea"}function wy(e,t,a,o){Tl?_l?_l.push(o):_l=[o]:Tl=o,t=Gi(t,"onChange"),0<t.length&&(a=new Zi("onChange","change",null,a,o),e.push({event:a,listeners:t}))}var rs=null,ys=null;function ZC(e){xb(e,0)}function $i(e){var t=es(e);if(gy(t))return e}function Vg(e,t){if(e==="change")return t}var Ry=!1;So&&(So?(Yu="oninput"in document,Yu||(_d=document.createElement("div"),_d.setAttribute("oninput","return;"),Yu=typeof _d.oninput=="function"),Wu=Yu):Wu=!1,Ry=Wu&&(!document.documentMode||9<document.documentMode));var Wu,Yu,_d;function jg(){rs&&(rs.detachEvent("onpropertychange",Ay),ys=rs=null)}function Ay(e){if(e.propertyName==="value"&&$i(ys)){var t=[];wy(t,ys,e,mm(e)),xy(ZC,t)}}function JC(e,t,a){e==="focusin"?(jg(),rs=t,ys=a,rs.attachEvent("onpropertychange",Ay)):e==="focusout"&&jg()}function $C(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return $i(ys)}function eI(e,t){if(e==="click")return $i(t)}function tI(e,t){if(e==="input"||e==="change")return $i(t)}function aI(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var ha=typeof Object.is=="function"?Object.is:aI;function vs(e,t){if(ha(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var a=Object.keys(e),o=Object.keys(t);if(a.length!==o.length)return!1;for(o=0;o<a.length;o++){var r=a[o];if(!yf.call(t,r)||!ha(e[r],t[r]))return!1}return!0}function Xg(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function Qg(e,t){var a=Xg(e);e=0;for(var o;a;){if(a.nodeType===3){if(o=e+a.textContent.length,e<=t&&o>=t)return{node:a,offset:t-e};e=o}e:{for(;a;){if(a.nextSibling){a=a.nextSibling;break e}a=a.parentNode}a=void 0}a=Xg(a)}}function Ty(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?Ty(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function Ey(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=Ii(e.document);t instanceof e.HTMLIFrameElement;){try{var a=typeof t.contentWindow.location.href=="string"}catch{a=!1}if(a)e=t.contentWindow;else break;t=Ii(e.document)}return t}function km(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var oI=So&&"documentMode"in document&&11>=document.documentMode,Dl=null,If=null,ls=null,wf=!1;function Wg(e,t,a){var o=a.window===a?a.document:a.nodeType===9?a:a.ownerDocument;wf||Dl==null||Dl!==Ii(o)||(o=Dl,"selectionStart"in o&&km(o)?o={start:o.selectionStart,end:o.selectionEnd}:(o=(o.ownerDocument&&o.ownerDocument.defaultView||window).getSelection(),o={anchorNode:o.anchorNode,anchorOffset:o.anchorOffset,focusNode:o.focusNode,focusOffset:o.focusOffset}),ls&&vs(ls,o)||(ls=o,o=Gi(If,"onSelect"),0<o.length&&(t=new Zi("onSelect","select",null,t,a),e.push({event:t,listeners:o}),t.target=Dl)))}function Rr(e,t){var a={};return a[e.toLowerCase()]=t.toLowerCase(),a["Webkit"+e]="webkit"+t,a["Moz"+e]="moz"+t,a}var Ml={animationend:Rr("Animation","AnimationEnd"),animationiteration:Rr("Animation","AnimationIteration"),animationstart:Rr("Animation","AnimationStart"),transitionrun:Rr("Transition","TransitionRun"),transitionstart:Rr("Transition","TransitionStart"),transitioncancel:Rr("Transition","TransitionCancel"),transitionend:Rr("Transition","TransitionEnd")},Hd={},Dy={};So&&(Dy=document.createElement("div").style,"AnimationEvent"in window||(delete Ml.animationend.animation,delete Ml.animationiteration.animation,delete Ml.animationstart.animation),"TransitionEvent"in window||delete Ml.transitionend.transition);function Vr(e){if(Hd[e])return Hd[e];if(!Ml[e])return e;var t=Ml[e],a;for(a in t)if(t.hasOwnProperty(a)&&a in Dy)return Hd[e]=t[a];return e}var My=Vr("animationend"),Oy=Vr("animationiteration"),By=Vr("animationstart"),rI=Vr("transitionrun"),lI=Vr("transitionstart"),nI=Vr("transitioncancel"),Py=Vr("transitionend"),Ny=new Map,Rf="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");Rf.push("scrollEnd");function _a(e,t){Ny.set(e,t),Fr(t,[e])}var wi=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},ba=[],Ol=0,ym=0;function ec(){for(var e=Ol,t=ym=Ol=0;t<e;){var a=ba[t];ba[t++]=null;var o=ba[t];ba[t++]=null;var r=ba[t];ba[t++]=null;var l=ba[t];if(ba[t++]=null,o!==null&&r!==null){var n=o.pending;n===null?r.next=r:(r.next=n.next,n.next=r),o.pending=r}l!==0&&Uy(a,r,l)}}function tc(e,t,a,o){ba[Ol++]=e,ba[Ol++]=t,ba[Ol++]=a,ba[Ol++]=o,ym|=o,e.lanes|=o,e=e.alternate,e!==null&&(e.lanes|=o)}function vm(e,t,a,o){return tc(e,t,a,o),Ri(e)}function jr(e,t){return tc(e,null,null,t),Ri(e)}function Uy(e,t,a){e.lanes|=a;var o=e.alternate;o!==null&&(o.lanes|=a);for(var r=!1,l=e.return;l!==null;)l.childLanes|=a,o=l.alternate,o!==null&&(o.childLanes|=a),l.tag===22&&(e=l.stateNode,e===null||e._visibility&1||(r=!0)),e=l,l=l.return;return e.tag===3?(l=e.stateNode,r&&t!==null&&(r=31-ma(a),e=l.hiddenUpdates,o=e[r],o===null?e[r]=[t]:o.push(t),t.lane=a|536870912),l):null}function Ri(e){if(50<ps)throw ps=0,Wf=null,Error(T(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var Bl={};function sI(e,t,a,o){this.tag=e,this.key=a,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=o,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function ia(e,t,a,o){return new sI(e,t,a,o)}function bm(e){return e=e.prototype,!(!e||!e.isReactComponent)}function vo(e,t){var a=e.alternate;return a===null?(a=ia(e.tag,t,e.key,e.mode),a.elementType=e.elementType,a.type=e.type,a.stateNode=e.stateNode,a.alternate=e,e.alternate=a):(a.pendingProps=t,a.type=e.type,a.flags=0,a.subtreeFlags=0,a.deletions=null),a.flags=e.flags&65011712,a.childLanes=e.childLanes,a.lanes=e.lanes,a.child=e.child,a.memoizedProps=e.memoizedProps,a.memoizedState=e.memoizedState,a.updateQueue=e.updateQueue,t=e.dependencies,a.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},a.sibling=e.sibling,a.index=e.index,a.ref=e.ref,a.refCleanup=e.refCleanup,a}function qy(e,t){e.flags&=65011714;var a=e.alternate;return a===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=a.childLanes,e.lanes=a.lanes,e.child=a.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=a.memoizedProps,e.memoizedState=a.memoizedState,e.updateQueue=a.updateQueue,e.type=a.type,t=a.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function ci(e,t,a,o,r,l){var n=0;if(o=e,typeof e=="function")bm(e)&&(n=1);else if(typeof e=="string")n=cw(e,a,$a.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case pf:return e=ia(31,a,t,r),e.elementType=pf,e.lanes=l,e;case wl:return Or(a.children,r,l,t);case oy:n=8,r|=24;break;case df:return e=ia(12,a,t,r|2),e.elementType=df,e.lanes=l,e;case ff:return e=ia(13,a,t,r),e.elementType=ff,e.lanes=l,e;case mf:return e=ia(19,a,t,r),e.elementType=mf,e.lanes=l,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case go:n=10;break e;case ry:n=9;break e;case nm:n=11;break e;case sm:n=14;break e;case Po:n=16,o=null;break e}n=29,a=Error(T(130,e===null?"null":typeof e,"")),o=null}return t=ia(n,a,t,r),t.elementType=e,t.type=o,t.lanes=l,t}function Or(e,t,a,o){return e=ia(7,e,o,t),e.lanes=a,e}function Fd(e,t,a){return e=ia(6,e,null,t),e.lanes=a,e}function zy(e){var t=ia(18,null,null,0);return t.stateNode=e,t}function Gd(e,t,a){return t=ia(4,e.children!==null?e.children:[],e.key,t),t.lanes=a,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var Yg=new WeakMap;function Ia(e,t){if(typeof e=="object"&&e!==null){var a=Yg.get(e);return a!==void 0?a:(t={value:e,source:t,stack:Eg(t)},Yg.set(e,t),t)}return{value:e,source:t,stack:Eg(t)}}var Pl=[],Nl=0,Ai=null,bs=0,Sa=[],La=0,tr=null,Ka=1,Za="";function po(e,t){Pl[Nl++]=bs,Pl[Nl++]=Ai,Ai=e,bs=t}function _y(e,t,a){Sa[La++]=Ka,Sa[La++]=Za,Sa[La++]=tr,tr=e;var o=Ka;e=Za;var r=32-ma(o)-1;o&=~(1<<r),a+=1;var l=32-ma(t)+r;if(30<l){var n=r-r%5;l=(o&(1<<n)-1).toString(32),o>>=n,r-=n,Ka=1<<32-ma(t)+r|a<<r|o,Za=l+e}else Ka=1<<l|a<<r|o,Za=e}function xm(e){e.return!==null&&(po(e,1),_y(e,1,0))}function Sm(e){for(;e===Ai;)Ai=Pl[--Nl],Pl[Nl]=null,bs=Pl[--Nl],Pl[Nl]=null;for(;e===tr;)tr=Sa[--La],Sa[La]=null,Za=Sa[--La],Sa[La]=null,Ka=Sa[--La],Sa[La]=null}function Hy(e,t){Sa[La++]=Ka,Sa[La++]=Za,Sa[La++]=tr,Ka=t.id,Za=t.overflow,tr=e}var Et=null,Ne=null,he=!1,Qo=null,wa=!1,Af=Error(T(519));function ar(e){var t=Error(T(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw xs(Ia(t,e)),Af}function Kg(e){var t=e.stateNode,a=e.type,o=e.memoizedProps;switch(t[Tt]=e,t[ea]=o,a){case"dialog":ue("cancel",t),ue("close",t);break;case"iframe":case"object":case"embed":ue("load",t);break;case"video":case"audio":for(a=0;a<Is.length;a++)ue(Is[a],t);break;case"source":ue("error",t);break;case"img":case"image":case"link":ue("error",t),ue("load",t);break;case"details":ue("toggle",t);break;case"input":ue("invalid",t),ky(t,o.value,o.defaultValue,o.checked,o.defaultChecked,o.type,o.name,!0);break;case"select":ue("invalid",t);break;case"textarea":ue("invalid",t),vy(t,o.value,o.defaultValue,o.children)}a=o.children,typeof a!="string"&&typeof a!="number"&&typeof a!="bigint"||t.textContent===""+a||o.suppressHydrationWarning===!0||Lb(t.textContent,a)?(o.popover!=null&&(ue("beforetoggle",t),ue("toggle",t)),o.onScroll!=null&&ue("scroll",t),o.onScrollEnd!=null&&ue("scrollend",t),o.onClick!=null&&(t.onclick=ko),t=!0):t=!1,t||ar(e,!0)}function Zg(e){for(Et=e.return;Et;)switch(Et.tag){case 5:case 31:case 13:wa=!1;return;case 27:case 3:wa=!0;return;default:Et=Et.return}}function Sl(e){if(e!==Et)return!1;if(!he)return Zg(e),he=!0,!1;var t=e.tag,a;if((a=t!==3&&t!==27)&&((a=t===5)&&(a=e.type,a=!(a!=="form"&&a!=="button")||$f(e.type,e.memoizedProps)),a=!a),a&&Ne&&ar(e),Zg(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(T(317));Ne=zk(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(T(317));Ne=zk(e)}else t===27?(t=Ne,nr(e.type)?(e=om,om=null,Ne=e):Ne=t):Ne=Et?Aa(e.stateNode.nextSibling):null;return!0}function Ur(){Ne=Et=null,he=!1}function Vd(){var e=Qo;return e!==null&&(Jt===null?Jt=e:Jt.push.apply(Jt,e),Qo=null),e}function xs(e){Qo===null?Qo=[e]:Qo.push(e)}var Tf=eo(null),Xr=null,yo=null;function Uo(e,t,a){De(Tf,t._currentValue),t._currentValue=a}function bo(e){e._currentValue=Tf.current,wt(Tf)}function Ef(e,t,a){for(;e!==null;){var o=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,o!==null&&(o.childLanes|=t)):o!==null&&(o.childLanes&t)!==t&&(o.childLanes|=t),e===a)break;e=e.return}}function Df(e,t,a,o){var r=e.child;for(r!==null&&(r.return=e);r!==null;){var l=r.dependencies;if(l!==null){var n=r.child;l=l.firstContext;e:for(;l!==null;){var s=l;l=r;for(var u=0;u<t.length;u++)if(s.context===t[u]){l.lanes|=a,s=l.alternate,s!==null&&(s.lanes|=a),Ef(l.return,a,e),o||(n=null);break e}l=s.next}}else if(r.tag===18){if(n=r.return,n===null)throw Error(T(341));n.lanes|=a,l=n.alternate,l!==null&&(l.lanes|=a),Ef(n,a,e),n=null}else n=r.child;if(n!==null)n.return=r;else for(n=r;n!==null;){if(n===e){n=null;break}if(r=n.sibling,r!==null){r.return=n.return,n=r;break}n=n.return}r=n}}function rn(e,t,a,o){e=null;for(var r=t,l=!1;r!==null;){if(!l){if((r.flags&524288)!==0)l=!0;else if((r.flags&262144)!==0)break}if(r.tag===10){var n=r.alternate;if(n===null)throw Error(T(387));if(n=n.memoizedProps,n!==null){var s=r.type;ha(r.pendingProps.value,n.value)||(e!==null?e.push(s):e=[s])}}else if(r===xi.current){if(n=r.alternate,n===null)throw Error(T(387));n.memoizedState.memoizedState!==r.memoizedState.memoizedState&&(e!==null?e.push(Rs):e=[Rs])}r=r.return}e!==null&&Df(t,e,a,o),t.flags|=262144}function Ti(e){for(e=e.firstContext;e!==null;){if(!ha(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function qr(e){Xr=e,yo=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function Dt(e){return Fy(Xr,e)}function Ku(e,t){return Xr===null&&qr(e),Fy(e,t)}function Fy(e,t){var a=t._currentValue;if(t={context:t,memoizedValue:a,next:null},yo===null){if(e===null)throw Error(T(308));yo=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else yo=yo.next=t;return a}var uI=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(a,o){e.push(o)}};this.abort=function(){t.aborted=!0,e.forEach(function(a){return a()})}},iI=gt.unstable_scheduleCallback,cI=gt.unstable_NormalPriority,ut={$$typeof:go,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function Lm(){return{controller:new uI,data:new Map,refCount:0}}function Ns(e){e.refCount--,e.refCount===0&&iI(cI,function(){e.controller.abort()})}var ns=null,Mf=0,Wl=0,Hl=null;function dI(e,t){if(ns===null){var a=ns=[];Mf=0,Wl=Wm(),Hl={status:"pending",value:void 0,then:function(o){a.push(o)}}}return Mf++,t.then(Jg,Jg),t}function Jg(){if(--Mf===0&&ns!==null){Hl!==null&&(Hl.status="fulfilled");var e=ns;ns=null,Wl=0,Hl=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function fI(e,t){var a=[],o={status:"pending",value:null,reason:null,then:function(r){a.push(r)}};return e.then(function(){o.status="fulfilled",o.value=t;for(var r=0;r<a.length;r++)(0,a[r])(t)},function(r){for(o.status="rejected",o.reason=r,r=0;r<a.length;r++)(0,a[r])(void 0)}),o}var $g=Z.S;Z.S=function(e,t){ab=da(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&dI(e,t),$g!==null&&$g(e,t)};var Br=eo(null);function Cm(){var e=Br.current;return e!==null?e:Te.pooledCache}function di(e,t){t===null?De(Br,Br.current):De(Br,t.pool)}function Gy(){var e=Cm();return e===null?null:{parent:ut._currentValue,pool:e}}var ln=Error(T(460)),Im=Error(T(474)),ac=Error(T(542)),Ei={then:function(){}};function ek(e){return e=e.status,e==="fulfilled"||e==="rejected"}function Vy(e,t,a){switch(a=e[a],a===void 0?e.push(t):a!==t&&(t.then(ko,ko),t=a),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,ak(e),e;default:if(typeof t.status=="string")t.then(ko,ko);else{if(e=Te,e!==null&&100<e.shellSuspendCounter)throw Error(T(482));e=t,e.status="pending",e.then(function(o){if(t.status==="pending"){var r=t;r.status="fulfilled",r.value=o}},function(o){if(t.status==="pending"){var r=t;r.status="rejected",r.reason=o}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,ak(e),e}throw Pr=t,ln}}function Er(e){try{var t=e._init;return t(e._payload)}catch(a){throw a!==null&&typeof a=="object"&&typeof a.then=="function"?(Pr=a,ln):a}}var Pr=null;function tk(){if(Pr===null)throw Error(T(459));var e=Pr;return Pr=null,e}function ak(e){if(e===ln||e===ac)throw Error(T(483))}var Fl=null,Ss=0;function Zu(e){var t=Ss;return Ss+=1,Fl===null&&(Fl=[]),Vy(Fl,e,t)}function Qn(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function Ju(e,t){throw t.$$typeof===JL?Error(T(525)):(e=Object.prototype.toString.call(t),Error(T(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function jy(e){function t(c,p){if(e){var g=c.deletions;g===null?(c.deletions=[p],c.flags|=16):g.push(p)}}function a(c,p){if(!e)return null;for(;p!==null;)t(c,p),p=p.sibling;return null}function o(c){for(var p=new Map;c!==null;)c.key!==null?p.set(c.key,c):p.set(c.index,c),c=c.sibling;return p}function r(c,p){return c=vo(c,p),c.index=0,c.sibling=null,c}function l(c,p,g){return c.index=g,e?(g=c.alternate,g!==null?(g=g.index,g<p?(c.flags|=67108866,p):g):(c.flags|=67108866,p)):(c.flags|=1048576,p)}function n(c){return e&&c.alternate===null&&(c.flags|=67108866),c}function s(c,p,g,x){return p===null||p.tag!==6?(p=Fd(g,c.mode,x),p.return=c,p):(p=r(p,g),p.return=c,p)}function u(c,p,g,x){var k=g.type;return k===wl?d(c,p,g.props.children,x,g.key):p!==null&&(p.elementType===k||typeof k=="object"&&k!==null&&k.$$typeof===Po&&Er(k)===p.type)?(p=r(p,g.props),Qn(p,g),p.return=c,p):(p=ci(g.type,g.key,g.props,null,c.mode,x),Qn(p,g),p.return=c,p)}function i(c,p,g,x){return p===null||p.tag!==4||p.stateNode.containerInfo!==g.containerInfo||p.stateNode.implementation!==g.implementation?(p=Gd(g,c.mode,x),p.return=c,p):(p=r(p,g.children||[]),p.return=c,p)}function d(c,p,g,x,k){return p===null||p.tag!==7?(p=Or(g,c.mode,x,k),p.return=c,p):(p=r(p,g),p.return=c,p)}function m(c,p,g){if(typeof p=="string"&&p!==""||typeof p=="number"||typeof p=="bigint")return p=Fd(""+p,c.mode,g),p.return=c,p;if(typeof p=="object"&&p!==null){switch(p.$$typeof){case Fu:return g=ci(p.type,p.key,p.props,null,c.mode,g),Qn(g,p),g.return=c,g;case Jn:return p=Gd(p,c.mode,g),p.return=c,p;case Po:return p=Er(p),m(c,p,g)}if($n(p)||jn(p))return p=Or(p,c.mode,g,null),p.return=c,p;if(typeof p.then=="function")return m(c,Zu(p),g);if(p.$$typeof===go)return m(c,Ku(c,p),g);Ju(c,p)}return null}function f(c,p,g,x){var k=p!==null?p.key:null;if(typeof g=="string"&&g!==""||typeof g=="number"||typeof g=="bigint")return k!==null?null:s(c,p,""+g,x);if(typeof g=="object"&&g!==null){switch(g.$$typeof){case Fu:return g.key===k?u(c,p,g,x):null;case Jn:return g.key===k?i(c,p,g,x):null;case Po:return g=Er(g),f(c,p,g,x)}if($n(g)||jn(g))return k!==null?null:d(c,p,g,x,null);if(typeof g.then=="function")return f(c,p,Zu(g),x);if(g.$$typeof===go)return f(c,p,Ku(c,g),x);Ju(c,g)}return null}function h(c,p,g,x,k){if(typeof x=="string"&&x!==""||typeof x=="number"||typeof x=="bigint")return c=c.get(g)||null,s(p,c,""+x,k);if(typeof x=="object"&&x!==null){switch(x.$$typeof){case Fu:return c=c.get(x.key===null?g:x.key)||null,u(p,c,x,k);case Jn:return c=c.get(x.key===null?g:x.key)||null,i(p,c,x,k);case Po:return x=Er(x),h(c,p,g,x,k)}if($n(x)||jn(x))return c=c.get(g)||null,d(p,c,x,k,null);if(typeof x.then=="function")return h(c,p,g,Zu(x),k);if(x.$$typeof===go)return h(c,p,g,Ku(p,x),k);Ju(p,x)}return null}function L(c,p,g,x){for(var k=null,R=null,I=p,w=p=0,B=null;I!==null&&w<g.length;w++){I.index>w?(B=I,I=null):B=I.sibling;var _=f(c,I,g[w],x);if(_===null){I===null&&(I=B);break}e&&I&&_.alternate===null&&t(c,I),p=l(_,p,w),R===null?k=_:R.sibling=_,R=_,I=B}if(w===g.length)return a(c,I),he&&po(c,w),k;if(I===null){for(;w<g.length;w++)I=m(c,g[w],x),I!==null&&(p=l(I,p,w),R===null?k=I:R.sibling=I,R=I);return he&&po(c,w),k}for(I=o(I);w<g.length;w++)B=h(I,c,w,g[w],x),B!==null&&(e&&B.alternate!==null&&I.delete(B.key===null?w:B.key),p=l(B,p,w),R===null?k=B:R.sibling=B,R=B);return e&&I.forEach(function(W){return t(c,W)}),he&&po(c,w),k}function y(c,p,g,x){if(g==null)throw Error(T(151));for(var k=null,R=null,I=p,w=p=0,B=null,_=g.next();I!==null&&!_.done;w++,_=g.next()){I.index>w?(B=I,I=null):B=I.sibling;var W=f(c,I,_.value,x);if(W===null){I===null&&(I=B);break}e&&I&&W.alternate===null&&t(c,I),p=l(W,p,w),R===null?k=W:R.sibling=W,R=W,I=B}if(_.done)return a(c,I),he&&po(c,w),k;if(I===null){for(;!_.done;w++,_=g.next())_=m(c,_.value,x),_!==null&&(p=l(_,p,w),R===null?k=_:R.sibling=_,R=_);return he&&po(c,w),k}for(I=o(I);!_.done;w++,_=g.next())_=h(I,c,w,_.value,x),_!==null&&(e&&_.alternate!==null&&I.delete(_.key===null?w:_.key),p=l(_,p,w),R===null?k=_:R.sibling=_,R=_);return e&&I.forEach(function(H){return t(c,H)}),he&&po(c,w),k}function S(c,p,g,x){if(typeof g=="object"&&g!==null&&g.type===wl&&g.key===null&&(g=g.props.children),typeof g=="object"&&g!==null){switch(g.$$typeof){case Fu:e:{for(var k=g.key;p!==null;){if(p.key===k){if(k=g.type,k===wl){if(p.tag===7){a(c,p.sibling),x=r(p,g.props.children),x.return=c,c=x;break e}}else if(p.elementType===k||typeof k=="object"&&k!==null&&k.$$typeof===Po&&Er(k)===p.type){a(c,p.sibling),x=r(p,g.props),Qn(x,g),x.return=c,c=x;break e}a(c,p);break}else t(c,p);p=p.sibling}g.type===wl?(x=Or(g.props.children,c.mode,x,g.key),x.return=c,c=x):(x=ci(g.type,g.key,g.props,null,c.mode,x),Qn(x,g),x.return=c,c=x)}return n(c);case Jn:e:{for(k=g.key;p!==null;){if(p.key===k)if(p.tag===4&&p.stateNode.containerInfo===g.containerInfo&&p.stateNode.implementation===g.implementation){a(c,p.sibling),x=r(p,g.children||[]),x.return=c,c=x;break e}else{a(c,p);break}else t(c,p);p=p.sibling}x=Gd(g,c.mode,x),x.return=c,c=x}return n(c);case Po:return g=Er(g),S(c,p,g,x)}if($n(g))return L(c,p,g,x);if(jn(g)){if(k=jn(g),typeof k!="function")throw Error(T(150));return g=k.call(g),y(c,p,g,x)}if(typeof g.then=="function")return S(c,p,Zu(g),x);if(g.$$typeof===go)return S(c,p,Ku(c,g),x);Ju(c,g)}return typeof g=="string"&&g!==""||typeof g=="number"||typeof g=="bigint"?(g=""+g,p!==null&&p.tag===6?(a(c,p.sibling),x=r(p,g),x.return=c,c=x):(a(c,p),x=Fd(g,c.mode,x),x.return=c,c=x),n(c)):a(c,p)}return function(c,p,g,x){try{Ss=0;var k=S(c,p,g,x);return Fl=null,k}catch(I){if(I===ln||I===ac)throw I;var R=ia(29,I,null,c.mode);return R.lanes=x,R.return=c,R}finally{}}}var zr=jy(!0),Xy=jy(!1),No=!1;function wm(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function Of(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function Wo(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function Yo(e,t,a){var o=e.updateQueue;if(o===null)return null;if(o=o.shared,(ke&2)!==0){var r=o.pending;return r===null?t.next=t:(t.next=r.next,r.next=t),o.pending=t,t=Ri(e),Uy(e,null,a),t}return tc(e,o,t,a),Ri(e)}function ss(e,t,a){if(t=t.updateQueue,t!==null&&(t=t.shared,(a&4194048)!==0)){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,cy(e,a)}}function jd(e,t){var a=e.updateQueue,o=e.alternate;if(o!==null&&(o=o.updateQueue,a===o)){var r=null,l=null;if(a=a.firstBaseUpdate,a!==null){do{var n={lane:a.lane,tag:a.tag,payload:a.payload,callback:null,next:null};l===null?r=l=n:l=l.next=n,a=a.next}while(a!==null);l===null?r=l=t:l=l.next=t}else r=l=t;a={baseState:o.baseState,firstBaseUpdate:r,lastBaseUpdate:l,shared:o.shared,callbacks:o.callbacks},e.updateQueue=a;return}e=a.lastBaseUpdate,e===null?a.firstBaseUpdate=t:e.next=t,a.lastBaseUpdate=t}var Bf=!1;function us(){if(Bf){var e=Hl;if(e!==null)throw e}}function is(e,t,a,o){Bf=!1;var r=e.updateQueue;No=!1;var l=r.firstBaseUpdate,n=r.lastBaseUpdate,s=r.shared.pending;if(s!==null){r.shared.pending=null;var u=s,i=u.next;u.next=null,n===null?l=i:n.next=i,n=u;var d=e.alternate;d!==null&&(d=d.updateQueue,s=d.lastBaseUpdate,s!==n&&(s===null?d.firstBaseUpdate=i:s.next=i,d.lastBaseUpdate=u))}if(l!==null){var m=r.baseState;n=0,d=i=u=null,s=l;do{var f=s.lane&-536870913,h=f!==s.lane;if(h?(fe&f)===f:(o&f)===f){f!==0&&f===Wl&&(Bf=!0),d!==null&&(d=d.next={lane:0,tag:s.tag,payload:s.payload,callback:null,next:null});e:{var L=e,y=s;f=t;var S=a;switch(y.tag){case 1:if(L=y.payload,typeof L=="function"){m=L.call(S,m,f);break e}m=L;break e;case 3:L.flags=L.flags&-65537|128;case 0:if(L=y.payload,f=typeof L=="function"?L.call(S,m,f):L,f==null)break e;m=Ue({},m,f);break e;case 2:No=!0}}f=s.callback,f!==null&&(e.flags|=64,h&&(e.flags|=8192),h=r.callbacks,h===null?r.callbacks=[f]:h.push(f))}else h={lane:f,tag:s.tag,payload:s.payload,callback:s.callback,next:null},d===null?(i=d=h,u=m):d=d.next=h,n|=f;if(s=s.next,s===null){if(s=r.shared.pending,s===null)break;h=s,s=h.next,h.next=null,r.lastBaseUpdate=h,r.shared.pending=null}}while(!0);d===null&&(u=m),r.baseState=u,r.firstBaseUpdate=i,r.lastBaseUpdate=d,l===null&&(r.shared.lanes=0),rr|=n,e.lanes=n,e.memoizedState=m}}function Qy(e,t){if(typeof e!="function")throw Error(T(191,e));e.call(t)}function Wy(e,t){var a=e.callbacks;if(a!==null)for(e.callbacks=null,e=0;e<a.length;e++)Qy(a[e],t)}var Yl=eo(null),Di=eo(0);function ok(e,t){e=wo,De(Di,e),De(Yl,t),wo=e|t.baseLanes}function Pf(){De(Di,wo),De(Yl,Yl.current)}function Rm(){wo=Di.current,wt(Yl),wt(Di)}var ga=eo(null),Ra=null;function qo(e){var t=e.alternate;De(at,at.current&1),De(ga,e),Ra===null&&(t===null||Yl.current!==null||t.memoizedState!==null)&&(Ra=e)}function Nf(e){De(at,at.current),De(ga,e),Ra===null&&(Ra=e)}function Yy(e){e.tag===22?(De(at,at.current),De(ga,e),Ra===null&&(Ra=e)):zo(e)}function zo(){De(at,at.current),De(ga,ga.current)}function ua(e){wt(ga),Ra===e&&(Ra=null),wt(at)}var at=eo(0);function Mi(e){for(var t=e;t!==null;){if(t.tag===13){var a=t.memoizedState;if(a!==null&&(a=a.dehydrated,a===null||tm(a)||am(a)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var Lo=0,le=null,Ce=null,nt=null,Oi=!1,Gl=!1,_r=!1,Bi=0,Ls=0,Vl=null,mI=0;function Ke(){throw Error(T(321))}function Am(e,t){if(t===null)return!1;for(var a=0;a<t.length&&a<e.length;a++)if(!ha(e[a],t[a]))return!1;return!0}function Tm(e,t,a,o,r,l){return Lo=l,le=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,Z.H=e===null||e.memoizedState===null?wv:_m,_r=!1,l=a(o,r),_r=!1,Gl&&(l=Zy(t,a,o,r)),Ky(e),l}function Ky(e){Z.H=Cs;var t=Ce!==null&&Ce.next!==null;if(Lo=0,nt=Ce=le=null,Oi=!1,Ls=0,Vl=null,t)throw Error(T(300));e===null||it||(e=e.dependencies,e!==null&&Ti(e)&&(it=!0))}function Zy(e,t,a,o){le=e;var r=0;do{if(Gl&&(Vl=null),Ls=0,Gl=!1,25<=r)throw Error(T(301));if(r+=1,nt=Ce=null,e.updateQueue!=null){var l=e.updateQueue;l.lastEffect=null,l.events=null,l.stores=null,l.memoCache!=null&&(l.memoCache.index=0)}Z.H=Rv,l=t(a,o)}while(Gl);return l}function pI(){var e=Z.H,t=e.useState()[0];return t=typeof t.then=="function"?Us(t):t,e=e.useState()[0],(Ce!==null?Ce.memoizedState:null)!==e&&(le.flags|=1024),t}function Em(){var e=Bi!==0;return Bi=0,e}function Dm(e,t,a){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~a}function Mm(e){if(Oi){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}Oi=!1}Lo=0,nt=Ce=le=null,Gl=!1,Ls=Bi=0,Vl=null}function jt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return nt===null?le.memoizedState=nt=e:nt=nt.next=e,nt}function ot(){if(Ce===null){var e=le.alternate;e=e!==null?e.memoizedState:null}else e=Ce.next;var t=nt===null?le.memoizedState:nt.next;if(t!==null)nt=t,Ce=e;else{if(e===null)throw le.alternate===null?Error(T(467)):Error(T(310));Ce=e,e={memoizedState:Ce.memoizedState,baseState:Ce.baseState,baseQueue:Ce.baseQueue,queue:Ce.queue,next:null},nt===null?le.memoizedState=nt=e:nt=nt.next=e}return nt}function oc(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function Us(e){var t=Ls;return Ls+=1,Vl===null&&(Vl=[]),e=Vy(Vl,e,t),t=le,(nt===null?t.memoizedState:nt.next)===null&&(t=t.alternate,Z.H=t===null||t.memoizedState===null?wv:_m),e}function rc(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return Us(e);if(e.$$typeof===go)return Dt(e)}throw Error(T(438,String(e)))}function Om(e){var t=null,a=le.updateQueue;if(a!==null&&(t=a.memoCache),t==null){var o=le.alternate;o!==null&&(o=o.updateQueue,o!==null&&(o=o.memoCache,o!=null&&(t={data:o.data.map(function(r){return r.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),a===null&&(a=oc(),le.updateQueue=a),a.memoCache=t,a=t.data[t.index],a===void 0)for(a=t.data[t.index]=Array(e),o=0;o<e;o++)a[o]=$L;return t.index++,a}function Co(e,t){return typeof t=="function"?t(e):t}function fi(e){var t=ot();return Bm(t,Ce,e)}function Bm(e,t,a){var o=e.queue;if(o===null)throw Error(T(311));o.lastRenderedReducer=a;var r=e.baseQueue,l=o.pending;if(l!==null){if(r!==null){var n=r.next;r.next=l.next,l.next=n}t.baseQueue=r=l,o.pending=null}if(l=e.baseState,r===null)e.memoizedState=l;else{t=r.next;var s=n=null,u=null,i=t,d=!1;do{var m=i.lane&-536870913;if(m!==i.lane?(fe&m)===m:(Lo&m)===m){var f=i.revertLane;if(f===0)u!==null&&(u=u.next={lane:0,revertLane:0,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null}),m===Wl&&(d=!0);else if((Lo&f)===f){i=i.next,f===Wl&&(d=!0);continue}else m={lane:0,revertLane:i.revertLane,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=m,n=l):u=u.next=m,le.lanes|=f,rr|=f;m=i.action,_r&&a(l,m),l=i.hasEagerState?i.eagerState:a(l,m)}else f={lane:m,revertLane:i.revertLane,gesture:i.gesture,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=f,n=l):u=u.next=f,le.lanes|=m,rr|=m;i=i.next}while(i!==null&&i!==t);if(u===null?n=l:u.next=s,!ha(l,e.memoizedState)&&(it=!0,d&&(a=Hl,a!==null)))throw a;e.memoizedState=l,e.baseState=n,e.baseQueue=u,o.lastRenderedState=l}return r===null&&(o.lanes=0),[e.memoizedState,o.dispatch]}function Xd(e){var t=ot(),a=t.queue;if(a===null)throw Error(T(311));a.lastRenderedReducer=e;var o=a.dispatch,r=a.pending,l=t.memoizedState;if(r!==null){a.pending=null;var n=r=r.next;do l=e(l,n.action),n=n.next;while(n!==r);ha(l,t.memoizedState)||(it=!0),t.memoizedState=l,t.baseQueue===null&&(t.baseState=l),a.lastRenderedState=l}return[l,o]}function Jy(e,t,a){var o=le,r=ot(),l=he;if(l){if(a===void 0)throw Error(T(407));a=a()}else a=t();var n=!ha((Ce||r).memoizedState,a);if(n&&(r.memoizedState=a,it=!0),r=r.queue,Pm(tv.bind(null,o,r,e),[e]),r.getSnapshot!==t||n||nt!==null&&nt.memoizedState.tag&1){if(o.flags|=2048,Kl(9,{destroy:void 0},ev.bind(null,o,r,a,t),null),Te===null)throw Error(T(349));l||(Lo&127)!==0||$y(o,t,a)}return a}function $y(e,t,a){e.flags|=16384,e={getSnapshot:t,value:a},t=le.updateQueue,t===null?(t=oc(),le.updateQueue=t,t.stores=[e]):(a=t.stores,a===null?t.stores=[e]:a.push(e))}function ev(e,t,a,o){t.value=a,t.getSnapshot=o,av(t)&&ov(e)}function tv(e,t,a){return a(function(){av(t)&&ov(e)})}function av(e){var t=e.getSnapshot;e=e.value;try{var a=t();return!ha(e,a)}catch{return!0}}function ov(e){var t=jr(e,2);t!==null&&$t(t,e,2)}function Uf(e){var t=jt();if(typeof e=="function"){var a=e;if(e=a(),_r){Ho(!0);try{a()}finally{Ho(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Co,lastRenderedState:e},t}function rv(e,t,a,o){return e.baseState=a,Bm(e,Ce,typeof o=="function"?o:Co)}function hI(e,t,a,o,r){if(nc(e))throw Error(T(485));if(e=t.action,e!==null){var l={payload:r,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(n){l.listeners.push(n)}};Z.T!==null?a(!0):l.isTransition=!1,o(l),a=t.pending,a===null?(l.next=t.pending=l,lv(t,l)):(l.next=a.next,t.pending=a.next=l)}}function lv(e,t){var a=t.action,o=t.payload,r=e.state;if(t.isTransition){var l=Z.T,n={};Z.T=n;try{var s=a(r,o),u=Z.S;u!==null&&u(n,s),rk(e,t,s)}catch(i){qf(e,t,i)}finally{l!==null&&n.types!==null&&(l.types=n.types),Z.T=l}}else try{l=a(r,o),rk(e,t,l)}catch(i){qf(e,t,i)}}function rk(e,t,a){a!==null&&typeof a=="object"&&typeof a.then=="function"?a.then(function(o){lk(e,t,o)},function(o){return qf(e,t,o)}):lk(e,t,a)}function lk(e,t,a){t.status="fulfilled",t.value=a,nv(t),e.state=a,t=e.pending,t!==null&&(a=t.next,a===t?e.pending=null:(a=a.next,t.next=a,lv(e,a)))}function qf(e,t,a){var o=e.pending;if(e.pending=null,o!==null){o=o.next;do t.status="rejected",t.reason=a,nv(t),t=t.next;while(t!==o)}e.action=null}function nv(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function sv(e,t){return t}function nk(e,t){if(he){var a=Te.formState;if(a!==null){e:{var o=le;if(he){if(Ne){t:{for(var r=Ne,l=wa;r.nodeType!==8;){if(!l){r=null;break t}if(r=Aa(r.nextSibling),r===null){r=null;break t}}l=r.data,r=l==="F!"||l==="F"?r:null}if(r){Ne=Aa(r.nextSibling),o=r.data==="F!";break e}}ar(o)}o=!1}o&&(t=a[0])}}return a=jt(),a.memoizedState=a.baseState=t,o={pending:null,lanes:0,dispatch:null,lastRenderedReducer:sv,lastRenderedState:t},a.queue=o,a=Lv.bind(null,le,o),o.dispatch=a,o=Uf(!1),l=zm.bind(null,le,!1,o.queue),o=jt(),r={state:t,dispatch:null,action:e,pending:null},o.queue=r,a=hI.bind(null,le,r,l,a),r.dispatch=a,o.memoizedState=e,[t,a,!1]}function sk(e){var t=ot();return uv(t,Ce,e)}function uv(e,t,a){if(t=Bm(e,t,sv)[0],e=fi(Co)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var o=Us(t)}catch(n){throw n===ln?ac:n}else o=t;t=ot();var r=t.queue,l=r.dispatch;return a!==t.memoizedState&&(le.flags|=2048,Kl(9,{destroy:void 0},gI.bind(null,r,a),null)),[o,l,e]}function gI(e,t){e.action=t}function uk(e){var t=ot(),a=Ce;if(a!==null)return uv(t,a,e);ot(),t=t.memoizedState,a=ot();var o=a.queue.dispatch;return a.memoizedState=e,[t,o,!1]}function Kl(e,t,a,o){return e={tag:e,create:a,deps:o,inst:t,next:null},t=le.updateQueue,t===null&&(t=oc(),le.updateQueue=t),a=t.lastEffect,a===null?t.lastEffect=e.next=e:(o=a.next,a.next=e,e.next=o,t.lastEffect=e),e}function iv(){return ot().memoizedState}function mi(e,t,a,o){var r=jt();le.flags|=e,r.memoizedState=Kl(1|t,{destroy:void 0},a,o===void 0?null:o)}function lc(e,t,a,o){var r=ot();o=o===void 0?null:o;var l=r.memoizedState.inst;Ce!==null&&o!==null&&Am(o,Ce.memoizedState.deps)?r.memoizedState=Kl(t,l,a,o):(le.flags|=e,r.memoizedState=Kl(1|t,l,a,o))}function ik(e,t){mi(8390656,8,e,t)}function Pm(e,t){lc(2048,8,e,t)}function kI(e){le.flags|=4;var t=le.updateQueue;if(t===null)t=oc(),le.updateQueue=t,t.events=[e];else{var a=t.events;a===null?t.events=[e]:a.push(e)}}function cv(e){var t=ot().memoizedState;return kI({ref:t,nextImpl:e}),function(){if((ke&2)!==0)throw Error(T(440));return t.impl.apply(void 0,arguments)}}function dv(e,t){return lc(4,2,e,t)}function fv(e,t){return lc(4,4,e,t)}function mv(e,t){if(typeof t=="function"){e=e();var a=t(e);return function(){typeof a=="function"?a():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function pv(e,t,a){a=a!=null?a.concat([e]):null,lc(4,4,mv.bind(null,t,e),a)}function Nm(){}function hv(e,t){var a=ot();t=t===void 0?null:t;var o=a.memoizedState;return t!==null&&Am(t,o[1])?o[0]:(a.memoizedState=[e,t],e)}function gv(e,t){var a=ot();t=t===void 0?null:t;var o=a.memoizedState;if(t!==null&&Am(t,o[1]))return o[0];if(o=e(),_r){Ho(!0);try{e()}finally{Ho(!1)}}return a.memoizedState=[o,t],o}function Um(e,t,a){return a===void 0||(Lo&1073741824)!==0&&(fe&261930)===0?e.memoizedState=t:(e.memoizedState=a,e=rb(),le.lanes|=e,rr|=e,a)}function kv(e,t,a,o){return ha(a,t)?a:Yl.current!==null?(e=Um(e,a,o),ha(e,t)||(it=!0),e):(Lo&42)===0||(Lo&1073741824)!==0&&(fe&261930)===0?(it=!0,e.memoizedState=a):(e=rb(),le.lanes|=e,rr|=e,t)}function yv(e,t,a,o,r){var l=ye.p;ye.p=l!==0&&8>l?l:8;var n=Z.T,s={};Z.T=s,zm(e,!1,t,a);try{var u=r(),i=Z.S;if(i!==null&&i(s,u),u!==null&&typeof u=="object"&&typeof u.then=="function"){var d=fI(u,o);cs(e,t,d,pa(e))}else cs(e,t,o,pa(e))}catch(m){cs(e,t,{then:function(){},status:"rejected",reason:m},pa())}finally{ye.p=l,n!==null&&s.types!==null&&(n.types=s.types),Z.T=n}}function yI(){}function zf(e,t,a,o){if(e.tag!==5)throw Error(T(476));var r=vv(e).queue;yv(e,r,t,Mr,a===null?yI:function(){return bv(e),a(o)})}function vv(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:Mr,baseState:Mr,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Co,lastRenderedState:Mr},next:null};var a={};return t.next={memoizedState:a,baseState:a,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Co,lastRenderedState:a},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function bv(e){var t=vv(e);t.next===null&&(t=e.alternate.memoizedState),cs(e,t.next.queue,{},pa())}function qm(){return Dt(Rs)}function xv(){return ot().memoizedState}function Sv(){return ot().memoizedState}function vI(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var a=pa();e=Wo(a);var o=Yo(t,e,a);o!==null&&($t(o,t,a),ss(o,t,a)),t={cache:Lm()},e.payload=t;return}t=t.return}}function bI(e,t,a){var o=pa();a={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},nc(e)?Cv(t,a):(a=vm(e,t,a,o),a!==null&&($t(a,e,o),Iv(a,t,o)))}function Lv(e,t,a){var o=pa();cs(e,t,a,o)}function cs(e,t,a,o){var r={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null};if(nc(e))Cv(t,r);else{var l=e.alternate;if(e.lanes===0&&(l===null||l.lanes===0)&&(l=t.lastRenderedReducer,l!==null))try{var n=t.lastRenderedState,s=l(n,a);if(r.hasEagerState=!0,r.eagerState=s,ha(s,n))return tc(e,t,r,0),Te===null&&ec(),!1}catch{}finally{}if(a=vm(e,t,r,o),a!==null)return $t(a,e,o),Iv(a,t,o),!0}return!1}function zm(e,t,a,o){if(o={lane:2,revertLane:Wm(),gesture:null,action:o,hasEagerState:!1,eagerState:null,next:null},nc(e)){if(t)throw Error(T(479))}else t=vm(e,a,o,2),t!==null&&$t(t,e,2)}function nc(e){var t=e.alternate;return e===le||t!==null&&t===le}function Cv(e,t){Gl=Oi=!0;var a=e.pending;a===null?t.next=t:(t.next=a.next,a.next=t),e.pending=t}function Iv(e,t,a){if((a&4194048)!==0){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,cy(e,a)}}var Cs={readContext:Dt,use:rc,useCallback:Ke,useContext:Ke,useEffect:Ke,useImperativeHandle:Ke,useLayoutEffect:Ke,useInsertionEffect:Ke,useMemo:Ke,useReducer:Ke,useRef:Ke,useState:Ke,useDebugValue:Ke,useDeferredValue:Ke,useTransition:Ke,useSyncExternalStore:Ke,useId:Ke,useHostTransitionStatus:Ke,useFormState:Ke,useActionState:Ke,useOptimistic:Ke,useMemoCache:Ke,useCacheRefresh:Ke};Cs.useEffectEvent=Ke;var wv={readContext:Dt,use:rc,useCallback:function(e,t){return jt().memoizedState=[e,t===void 0?null:t],e},useContext:Dt,useEffect:ik,useImperativeHandle:function(e,t,a){a=a!=null?a.concat([e]):null,mi(4194308,4,mv.bind(null,t,e),a)},useLayoutEffect:function(e,t){return mi(4194308,4,e,t)},useInsertionEffect:function(e,t){mi(4,2,e,t)},useMemo:function(e,t){var a=jt();t=t===void 0?null:t;var o=e();if(_r){Ho(!0);try{e()}finally{Ho(!1)}}return a.memoizedState=[o,t],o},useReducer:function(e,t,a){var o=jt();if(a!==void 0){var r=a(t);if(_r){Ho(!0);try{a(t)}finally{Ho(!1)}}}else r=t;return o.memoizedState=o.baseState=r,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:r},o.queue=e,e=e.dispatch=bI.bind(null,le,e),[o.memoizedState,e]},useRef:function(e){var t=jt();return e={current:e},t.memoizedState=e},useState:function(e){e=Uf(e);var t=e.queue,a=Lv.bind(null,le,t);return t.dispatch=a,[e.memoizedState,a]},useDebugValue:Nm,useDeferredValue:function(e,t){var a=jt();return Um(a,e,t)},useTransition:function(){var e=Uf(!1);return e=yv.bind(null,le,e.queue,!0,!1),jt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,a){var o=le,r=jt();if(he){if(a===void 0)throw Error(T(407));a=a()}else{if(a=t(),Te===null)throw Error(T(349));(fe&127)!==0||$y(o,t,a)}r.memoizedState=a;var l={value:a,getSnapshot:t};return r.queue=l,ik(tv.bind(null,o,l,e),[e]),o.flags|=2048,Kl(9,{destroy:void 0},ev.bind(null,o,l,a,t),null),a},useId:function(){var e=jt(),t=Te.identifierPrefix;if(he){var a=Za,o=Ka;a=(o&~(1<<32-ma(o)-1)).toString(32)+a,t="_"+t+"R_"+a,a=Bi++,0<a&&(t+="H"+a.toString(32)),t+="_"}else a=mI++,t="_"+t+"r_"+a.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:qm,useFormState:nk,useActionState:nk,useOptimistic:function(e){var t=jt();t.memoizedState=t.baseState=e;var a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=a,t=zm.bind(null,le,!0,a),a.dispatch=t,[e,t]},useMemoCache:Om,useCacheRefresh:function(){return jt().memoizedState=vI.bind(null,le)},useEffectEvent:function(e){var t=jt(),a={impl:e};return t.memoizedState=a,function(){if((ke&2)!==0)throw Error(T(440));return a.impl.apply(void 0,arguments)}}},_m={readContext:Dt,use:rc,useCallback:hv,useContext:Dt,useEffect:Pm,useImperativeHandle:pv,useInsertionEffect:dv,useLayoutEffect:fv,useMemo:gv,useReducer:fi,useRef:iv,useState:function(){return fi(Co)},useDebugValue:Nm,useDeferredValue:function(e,t){var a=ot();return kv(a,Ce.memoizedState,e,t)},useTransition:function(){var e=fi(Co)[0],t=ot().memoizedState;return[typeof e=="boolean"?e:Us(e),t]},useSyncExternalStore:Jy,useId:xv,useHostTransitionStatus:qm,useFormState:sk,useActionState:sk,useOptimistic:function(e,t){var a=ot();return rv(a,Ce,e,t)},useMemoCache:Om,useCacheRefresh:Sv};_m.useEffectEvent=cv;var Rv={readContext:Dt,use:rc,useCallback:hv,useContext:Dt,useEffect:Pm,useImperativeHandle:pv,useInsertionEffect:dv,useLayoutEffect:fv,useMemo:gv,useReducer:Xd,useRef:iv,useState:function(){return Xd(Co)},useDebugValue:Nm,useDeferredValue:function(e,t){var a=ot();return Ce===null?Um(a,e,t):kv(a,Ce.memoizedState,e,t)},useTransition:function(){var e=Xd(Co)[0],t=ot().memoizedState;return[typeof e=="boolean"?e:Us(e),t]},useSyncExternalStore:Jy,useId:xv,useHostTransitionStatus:qm,useFormState:uk,useActionState:uk,useOptimistic:function(e,t){var a=ot();return Ce!==null?rv(a,Ce,e,t):(a.baseState=e,[e,a.queue.dispatch])},useMemoCache:Om,useCacheRefresh:Sv};Rv.useEffectEvent=cv;function Qd(e,t,a,o){t=e.memoizedState,a=a(o,t),a=a==null?t:Ue({},t,a),e.memoizedState=a,e.lanes===0&&(e.updateQueue.baseState=a)}var _f={enqueueSetState:function(e,t,a){e=e._reactInternals;var o=pa(),r=Wo(o);r.payload=t,a!=null&&(r.callback=a),t=Yo(e,r,o),t!==null&&($t(t,e,o),ss(t,e,o))},enqueueReplaceState:function(e,t,a){e=e._reactInternals;var o=pa(),r=Wo(o);r.tag=1,r.payload=t,a!=null&&(r.callback=a),t=Yo(e,r,o),t!==null&&($t(t,e,o),ss(t,e,o))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var a=pa(),o=Wo(a);o.tag=2,t!=null&&(o.callback=t),t=Yo(e,o,a),t!==null&&($t(t,e,a),ss(t,e,a))}};function ck(e,t,a,o,r,l,n){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(o,l,n):t.prototype&&t.prototype.isPureReactComponent?!vs(a,o)||!vs(r,l):!0}function dk(e,t,a,o){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(a,o),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(a,o),t.state!==e&&_f.enqueueReplaceState(t,t.state,null)}function Hr(e,t){var a=t;if("ref"in t){a={};for(var o in t)o!=="ref"&&(a[o]=t[o])}if(e=e.defaultProps){a===t&&(a=Ue({},a));for(var r in e)a[r]===void 0&&(a[r]=e[r])}return a}function Av(e){wi(e)}function Tv(e){console.error(e)}function Ev(e){wi(e)}function Pi(e,t){try{var a=e.onUncaughtError;a(t.value,{componentStack:t.stack})}catch(o){setTimeout(function(){throw o})}}function fk(e,t,a){try{var o=e.onCaughtError;o(a.value,{componentStack:a.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(r){setTimeout(function(){throw r})}}function Hf(e,t,a){return a=Wo(a),a.tag=3,a.payload={element:null},a.callback=function(){Pi(e,t)},a}function Dv(e){return e=Wo(e),e.tag=3,e}function Mv(e,t,a,o){var r=a.type.getDerivedStateFromError;if(typeof r=="function"){var l=o.value;e.payload=function(){return r(l)},e.callback=function(){fk(t,a,o)}}var n=a.stateNode;n!==null&&typeof n.componentDidCatch=="function"&&(e.callback=function(){fk(t,a,o),typeof r!="function"&&(Ko===null?Ko=new Set([this]):Ko.add(this));var s=o.stack;this.componentDidCatch(o.value,{componentStack:s!==null?s:""})})}function xI(e,t,a,o,r){if(a.flags|=32768,o!==null&&typeof o=="object"&&typeof o.then=="function"){if(t=a.alternate,t!==null&&rn(t,a,r,!0),a=ga.current,a!==null){switch(a.tag){case 31:case 13:return Ra===null?_i():a.alternate===null&&Ze===0&&(Ze=3),a.flags&=-257,a.flags|=65536,a.lanes=r,o===Ei?a.flags|=16384:(t=a.updateQueue,t===null?a.updateQueue=new Set([o]):t.add(o),rf(e,o,r)),!1;case 22:return a.flags|=65536,o===Ei?a.flags|=16384:(t=a.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([o])},a.updateQueue=t):(a=t.retryQueue,a===null?t.retryQueue=new Set([o]):a.add(o)),rf(e,o,r)),!1}throw Error(T(435,a.tag))}return rf(e,o,r),_i(),!1}if(he)return t=ga.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=r,o!==Af&&(e=Error(T(422),{cause:o}),xs(Ia(e,a)))):(o!==Af&&(t=Error(T(423),{cause:o}),xs(Ia(t,a))),e=e.current.alternate,e.flags|=65536,r&=-r,e.lanes|=r,o=Ia(o,a),r=Hf(e.stateNode,o,r),jd(e,r),Ze!==4&&(Ze=2)),!1;var l=Error(T(520),{cause:o});if(l=Ia(l,a),ms===null?ms=[l]:ms.push(l),Ze!==4&&(Ze=2),t===null)return!0;o=Ia(o,a),a=t;do{switch(a.tag){case 3:return a.flags|=65536,e=r&-r,a.lanes|=e,e=Hf(a.stateNode,o,e),jd(a,e),!1;case 1:if(t=a.type,l=a.stateNode,(a.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||l!==null&&typeof l.componentDidCatch=="function"&&(Ko===null||!Ko.has(l))))return a.flags|=65536,r&=-r,a.lanes|=r,r=Dv(r),Mv(r,e,a,o),jd(a,r),!1}a=a.return}while(a!==null);return!1}var Hm=Error(T(461)),it=!1;function At(e,t,a,o){t.child=e===null?Xy(t,null,a,o):zr(t,e.child,a,o)}function mk(e,t,a,o,r){a=a.render;var l=t.ref;if("ref"in o){var n={};for(var s in o)s!=="ref"&&(n[s]=o[s])}else n=o;return qr(t),o=Tm(e,t,a,n,l,r),s=Em(),e!==null&&!it?(Dm(e,t,r),Io(e,t,r)):(he&&s&&xm(t),t.flags|=1,At(e,t,o,r),t.child)}function pk(e,t,a,o,r){if(e===null){var l=a.type;return typeof l=="function"&&!bm(l)&&l.defaultProps===void 0&&a.compare===null?(t.tag=15,t.type=l,Ov(e,t,l,o,r)):(e=ci(a.type,null,o,t,t.mode,r),e.ref=t.ref,e.return=t,t.child=e)}if(l=e.child,!Fm(e,r)){var n=l.memoizedProps;if(a=a.compare,a=a!==null?a:vs,a(n,o)&&e.ref===t.ref)return Io(e,t,r)}return t.flags|=1,e=vo(l,o),e.ref=t.ref,e.return=t,t.child=e}function Ov(e,t,a,o,r){if(e!==null){var l=e.memoizedProps;if(vs(l,o)&&e.ref===t.ref)if(it=!1,t.pendingProps=o=l,Fm(e,r))(e.flags&131072)!==0&&(it=!0);else return t.lanes=e.lanes,Io(e,t,r)}return Ff(e,t,a,o,r)}function Bv(e,t,a,o){var r=o.children,l=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),o.mode==="hidden"){if((t.flags&128)!==0){if(l=l!==null?l.baseLanes|a:a,e!==null){for(o=t.child=e.child,r=0;o!==null;)r=r|o.lanes|o.childLanes,o=o.sibling;o=r&~l}else o=0,t.child=null;return hk(e,t,l,a,o)}if((a&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&di(t,l!==null?l.cachePool:null),l!==null?ok(t,l):Pf(),Yy(t);else return o=t.lanes=536870912,hk(e,t,l!==null?l.baseLanes|a:a,a,o)}else l!==null?(di(t,l.cachePool),ok(t,l),zo(t),t.memoizedState=null):(e!==null&&di(t,null),Pf(),zo(t));return At(e,t,r,a),t.child}function ts(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function hk(e,t,a,o,r){var l=Cm();return l=l===null?null:{parent:ut._currentValue,pool:l},t.memoizedState={baseLanes:a,cachePool:l},e!==null&&di(t,null),Pf(),Yy(t),e!==null&&rn(e,t,o,!0),t.childLanes=r,null}function pi(e,t){return t=Ni({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function gk(e,t,a){return zr(t,e.child,null,a),e=pi(t,t.pendingProps),e.flags|=2,ua(t),t.memoizedState=null,e}function SI(e,t,a){var o=t.pendingProps,r=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(he){if(o.mode==="hidden")return e=pi(t,o),t.lanes=536870912,ts(null,e);if(Nf(t),(e=Ne)?(e=wb(e,wa),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:tr!==null?{id:Ka,overflow:Za}:null,retryLane:536870912,hydrationErrors:null},a=zy(e),a.return=t,t.child=a,Et=t,Ne=null)):e=null,e===null)throw ar(t);return t.lanes=536870912,null}return pi(t,o)}var l=e.memoizedState;if(l!==null){var n=l.dehydrated;if(Nf(t),r)if(t.flags&256)t.flags&=-257,t=gk(e,t,a);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(T(558));else if(it||rn(e,t,a,!1),r=(a&e.childLanes)!==0,it||r){if(o=Te,o!==null&&(n=dy(o,a),n!==0&&n!==l.retryLane))throw l.retryLane=n,jr(e,n),$t(o,e,n),Hm;_i(),t=gk(e,t,a)}else e=l.treeContext,Ne=Aa(n.nextSibling),Et=t,he=!0,Qo=null,wa=!1,e!==null&&Hy(t,e),t=pi(t,o),t.flags|=4096;return t}return e=vo(e.child,{mode:o.mode,children:o.children}),e.ref=t.ref,t.child=e,e.return=t,e}function hi(e,t){var a=t.ref;if(a===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof a!="function"&&typeof a!="object")throw Error(T(284));(e===null||e.ref!==a)&&(t.flags|=4194816)}}function Ff(e,t,a,o,r){return qr(t),a=Tm(e,t,a,o,void 0,r),o=Em(),e!==null&&!it?(Dm(e,t,r),Io(e,t,r)):(he&&o&&xm(t),t.flags|=1,At(e,t,a,r),t.child)}function kk(e,t,a,o,r,l){return qr(t),t.updateQueue=null,a=Zy(t,o,a,r),Ky(e),o=Em(),e!==null&&!it?(Dm(e,t,l),Io(e,t,l)):(he&&o&&xm(t),t.flags|=1,At(e,t,a,l),t.child)}function yk(e,t,a,o,r){if(qr(t),t.stateNode===null){var l=Bl,n=a.contextType;typeof n=="object"&&n!==null&&(l=Dt(n)),l=new a(o,l),t.memoizedState=l.state!==null&&l.state!==void 0?l.state:null,l.updater=_f,t.stateNode=l,l._reactInternals=t,l=t.stateNode,l.props=o,l.state=t.memoizedState,l.refs={},wm(t),n=a.contextType,l.context=typeof n=="object"&&n!==null?Dt(n):Bl,l.state=t.memoizedState,n=a.getDerivedStateFromProps,typeof n=="function"&&(Qd(t,a,n,o),l.state=t.memoizedState),typeof a.getDerivedStateFromProps=="function"||typeof l.getSnapshotBeforeUpdate=="function"||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(n=l.state,typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount(),n!==l.state&&_f.enqueueReplaceState(l,l.state,null),is(t,o,l,r),us(),l.state=t.memoizedState),typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!0}else if(e===null){l=t.stateNode;var s=t.memoizedProps,u=Hr(a,s);l.props=u;var i=l.context,d=a.contextType;n=Bl,typeof d=="object"&&d!==null&&(n=Dt(d));var m=a.getDerivedStateFromProps;d=typeof m=="function"||typeof l.getSnapshotBeforeUpdate=="function",s=t.pendingProps!==s,d||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(s||i!==n)&&dk(t,l,o,n),No=!1;var f=t.memoizedState;l.state=f,is(t,o,l,r),us(),i=t.memoizedState,s||f!==i||No?(typeof m=="function"&&(Qd(t,a,m,o),i=t.memoizedState),(u=No||ck(t,a,u,o,f,i,n))?(d||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount()),typeof l.componentDidMount=="function"&&(t.flags|=4194308)):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=o,t.memoizedState=i),l.props=o,l.state=i,l.context=n,o=u):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!1)}else{l=t.stateNode,Of(e,t),n=t.memoizedProps,d=Hr(a,n),l.props=d,m=t.pendingProps,f=l.context,i=a.contextType,u=Bl,typeof i=="object"&&i!==null&&(u=Dt(i)),s=a.getDerivedStateFromProps,(i=typeof s=="function"||typeof l.getSnapshotBeforeUpdate=="function")||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(n!==m||f!==u)&&dk(t,l,o,u),No=!1,f=t.memoizedState,l.state=f,is(t,o,l,r),us();var h=t.memoizedState;n!==m||f!==h||No||e!==null&&e.dependencies!==null&&Ti(e.dependencies)?(typeof s=="function"&&(Qd(t,a,s,o),h=t.memoizedState),(d=No||ck(t,a,d,o,f,h,u)||e!==null&&e.dependencies!==null&&Ti(e.dependencies))?(i||typeof l.UNSAFE_componentWillUpdate!="function"&&typeof l.componentWillUpdate!="function"||(typeof l.componentWillUpdate=="function"&&l.componentWillUpdate(o,h,u),typeof l.UNSAFE_componentWillUpdate=="function"&&l.UNSAFE_componentWillUpdate(o,h,u)),typeof l.componentDidUpdate=="function"&&(t.flags|=4),typeof l.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=1024),t.memoizedProps=o,t.memoizedState=h),l.props=o,l.state=h,l.context=u,o=d):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=1024),o=!1)}return l=o,hi(e,t),o=(t.flags&128)!==0,l||o?(l=t.stateNode,a=o&&typeof a.getDerivedStateFromError!="function"?null:l.render(),t.flags|=1,e!==null&&o?(t.child=zr(t,e.child,null,r),t.child=zr(t,null,a,r)):At(e,t,a,r),t.memoizedState=l.state,e=t.child):e=Io(e,t,r),e}function vk(e,t,a,o){return Ur(),t.flags|=256,At(e,t,a,o),t.child}var Wd={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Yd(e){return{baseLanes:e,cachePool:Gy()}}function Kd(e,t,a){return e=e!==null?e.childLanes&~a:0,t&&(e|=ca),e}function Pv(e,t,a){var o=t.pendingProps,r=!1,l=(t.flags&128)!==0,n;if((n=l)||(n=e!==null&&e.memoizedState===null?!1:(at.current&2)!==0),n&&(r=!0,t.flags&=-129),n=(t.flags&32)!==0,t.flags&=-33,e===null){if(he){if(r?qo(t):zo(t),(e=Ne)?(e=wb(e,wa),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:tr!==null?{id:Ka,overflow:Za}:null,retryLane:536870912,hydrationErrors:null},a=zy(e),a.return=t,t.child=a,Et=t,Ne=null)):e=null,e===null)throw ar(t);return am(e)?t.lanes=32:t.lanes=536870912,null}var s=o.children;return o=o.fallback,r?(zo(t),r=t.mode,s=Ni({mode:"hidden",children:s},r),o=Or(o,r,a,null),s.return=t,o.return=t,s.sibling=o,t.child=s,o=t.child,o.memoizedState=Yd(a),o.childLanes=Kd(e,n,a),t.memoizedState=Wd,ts(null,o)):(qo(t),Gf(t,s))}var u=e.memoizedState;if(u!==null&&(s=u.dehydrated,s!==null)){if(l)t.flags&256?(qo(t),t.flags&=-257,t=Zd(e,t,a)):t.memoizedState!==null?(zo(t),t.child=e.child,t.flags|=128,t=null):(zo(t),s=o.fallback,r=t.mode,o=Ni({mode:"visible",children:o.children},r),s=Or(s,r,a,null),s.flags|=2,o.return=t,s.return=t,o.sibling=s,t.child=o,zr(t,e.child,null,a),o=t.child,o.memoizedState=Yd(a),o.childLanes=Kd(e,n,a),t.memoizedState=Wd,t=ts(null,o));else if(qo(t),am(s)){if(n=s.nextSibling&&s.nextSibling.dataset,n)var i=n.dgst;n=i,o=Error(T(419)),o.stack="",o.digest=n,xs({value:o,source:null,stack:null}),t=Zd(e,t,a)}else if(it||rn(e,t,a,!1),n=(a&e.childLanes)!==0,it||n){if(n=Te,n!==null&&(o=dy(n,a),o!==0&&o!==u.retryLane))throw u.retryLane=o,jr(e,o),$t(n,e,o),Hm;tm(s)||_i(),t=Zd(e,t,a)}else tm(s)?(t.flags|=192,t.child=e.child,t=null):(e=u.treeContext,Ne=Aa(s.nextSibling),Et=t,he=!0,Qo=null,wa=!1,e!==null&&Hy(t,e),t=Gf(t,o.children),t.flags|=4096);return t}return r?(zo(t),s=o.fallback,r=t.mode,u=e.child,i=u.sibling,o=vo(u,{mode:"hidden",children:o.children}),o.subtreeFlags=u.subtreeFlags&65011712,i!==null?s=vo(i,s):(s=Or(s,r,a,null),s.flags|=2),s.return=t,o.return=t,o.sibling=s,t.child=o,ts(null,o),o=t.child,s=e.child.memoizedState,s===null?s=Yd(a):(r=s.cachePool,r!==null?(u=ut._currentValue,r=r.parent!==u?{parent:u,pool:u}:r):r=Gy(),s={baseLanes:s.baseLanes|a,cachePool:r}),o.memoizedState=s,o.childLanes=Kd(e,n,a),t.memoizedState=Wd,ts(e.child,o)):(qo(t),a=e.child,e=a.sibling,a=vo(a,{mode:"visible",children:o.children}),a.return=t,a.sibling=null,e!==null&&(n=t.deletions,n===null?(t.deletions=[e],t.flags|=16):n.push(e)),t.child=a,t.memoizedState=null,a)}function Gf(e,t){return t=Ni({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function Ni(e,t){return e=ia(22,e,null,t),e.lanes=0,e}function Zd(e,t,a){return zr(t,e.child,null,a),e=Gf(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function bk(e,t,a){e.lanes|=t;var o=e.alternate;o!==null&&(o.lanes|=t),Ef(e.return,t,a)}function Jd(e,t,a,o,r,l){var n=e.memoizedState;n===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:o,tail:a,tailMode:r,treeForkCount:l}:(n.isBackwards=t,n.rendering=null,n.renderingStartTime=0,n.last=o,n.tail=a,n.tailMode=r,n.treeForkCount=l)}function Nv(e,t,a){var o=t.pendingProps,r=o.revealOrder,l=o.tail;o=o.children;var n=at.current,s=(n&2)!==0;if(s?(n=n&1|2,t.flags|=128):n&=1,De(at,n),At(e,t,o,a),o=he?bs:0,!s&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&bk(e,a,t);else if(e.tag===19)bk(e,a,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(r){case"forwards":for(a=t.child,r=null;a!==null;)e=a.alternate,e!==null&&Mi(e)===null&&(r=a),a=a.sibling;a=r,a===null?(r=t.child,t.child=null):(r=a.sibling,a.sibling=null),Jd(t,!1,r,a,l,o);break;case"backwards":case"unstable_legacy-backwards":for(a=null,r=t.child,t.child=null;r!==null;){if(e=r.alternate,e!==null&&Mi(e)===null){t.child=r;break}e=r.sibling,r.sibling=a,a=r,r=e}Jd(t,!0,a,null,l,o);break;case"together":Jd(t,!1,null,null,void 0,o);break;default:t.memoizedState=null}return t.child}function Io(e,t,a){if(e!==null&&(t.dependencies=e.dependencies),rr|=t.lanes,(a&t.childLanes)===0)if(e!==null){if(rn(e,t,a,!1),(a&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(T(153));if(t.child!==null){for(e=t.child,a=vo(e,e.pendingProps),t.child=a,a.return=t;e.sibling!==null;)e=e.sibling,a=a.sibling=vo(e,e.pendingProps),a.return=t;a.sibling=null}return t.child}function Fm(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&Ti(e)))}function LI(e,t,a){switch(t.tag){case 3:Si(t,t.stateNode.containerInfo),Uo(t,ut,e.memoizedState.cache),Ur();break;case 27:case 5:kf(t);break;case 4:Si(t,t.stateNode.containerInfo);break;case 10:Uo(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,Nf(t),null;break;case 13:var o=t.memoizedState;if(o!==null)return o.dehydrated!==null?(qo(t),t.flags|=128,null):(a&t.child.childLanes)!==0?Pv(e,t,a):(qo(t),e=Io(e,t,a),e!==null?e.sibling:null);qo(t);break;case 19:var r=(e.flags&128)!==0;if(o=(a&t.childLanes)!==0,o||(rn(e,t,a,!1),o=(a&t.childLanes)!==0),r){if(o)return Nv(e,t,a);t.flags|=128}if(r=t.memoizedState,r!==null&&(r.rendering=null,r.tail=null,r.lastEffect=null),De(at,at.current),o)break;return null;case 22:return t.lanes=0,Bv(e,t,a,t.pendingProps);case 24:Uo(t,ut,e.memoizedState.cache)}return Io(e,t,a)}function Uv(e,t,a){if(e!==null)if(e.memoizedProps!==t.pendingProps)it=!0;else{if(!Fm(e,a)&&(t.flags&128)===0)return it=!1,LI(e,t,a);it=(e.flags&131072)!==0}else it=!1,he&&(t.flags&1048576)!==0&&_y(t,bs,t.index);switch(t.lanes=0,t.tag){case 16:e:{var o=t.pendingProps;if(e=Er(t.elementType),t.type=e,typeof e=="function")bm(e)?(o=Hr(e,o),t.tag=1,t=yk(null,t,e,o,a)):(t.tag=0,t=Ff(null,t,e,o,a));else{if(e!=null){var r=e.$$typeof;if(r===nm){t.tag=11,t=mk(null,t,e,o,a);break e}else if(r===sm){t.tag=14,t=pk(null,t,e,o,a);break e}}throw t=hf(e)||e,Error(T(306,t,""))}}return t;case 0:return Ff(e,t,t.type,t.pendingProps,a);case 1:return o=t.type,r=Hr(o,t.pendingProps),yk(e,t,o,r,a);case 3:e:{if(Si(t,t.stateNode.containerInfo),e===null)throw Error(T(387));o=t.pendingProps;var l=t.memoizedState;r=l.element,Of(e,t),is(t,o,null,a);var n=t.memoizedState;if(o=n.cache,Uo(t,ut,o),o!==l.cache&&Df(t,[ut],a,!0),us(),o=n.element,l.isDehydrated)if(l={element:o,isDehydrated:!1,cache:n.cache},t.updateQueue.baseState=l,t.memoizedState=l,t.flags&256){t=vk(e,t,o,a);break e}else if(o!==r){r=Ia(Error(T(424)),t),xs(r),t=vk(e,t,o,a);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(Ne=Aa(e.firstChild),Et=t,he=!0,Qo=null,wa=!0,a=Xy(t,null,o,a),t.child=a;a;)a.flags=a.flags&-3|4096,a=a.sibling}else{if(Ur(),o===r){t=Io(e,t,a);break e}At(e,t,o,a)}t=t.child}return t;case 26:return hi(e,t),e===null?(a=Fk(t.type,null,t.pendingProps,null))?t.memoizedState=a:he||(a=t.type,e=t.pendingProps,o=Vi(Xo.current).createElement(a),o[Tt]=t,o[ea]=e,Mt(o,a,e),It(o),t.stateNode=o):t.memoizedState=Fk(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return kf(t),e===null&&he&&(o=t.stateNode=Rb(t.type,t.pendingProps,Xo.current),Et=t,wa=!0,r=Ne,nr(t.type)?(om=r,Ne=Aa(o.firstChild)):Ne=r),At(e,t,t.pendingProps.children,a),hi(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&he&&((r=o=Ne)&&(o=ZI(o,t.type,t.pendingProps,wa),o!==null?(t.stateNode=o,Et=t,Ne=Aa(o.firstChild),wa=!1,r=!0):r=!1),r||ar(t)),kf(t),r=t.type,l=t.pendingProps,n=e!==null?e.memoizedProps:null,o=l.children,$f(r,l)?o=null:n!==null&&$f(r,n)&&(t.flags|=32),t.memoizedState!==null&&(r=Tm(e,t,pI,null,null,a),Rs._currentValue=r),hi(e,t),At(e,t,o,a),t.child;case 6:return e===null&&he&&((e=a=Ne)&&(a=JI(a,t.pendingProps,wa),a!==null?(t.stateNode=a,Et=t,Ne=null,e=!0):e=!1),e||ar(t)),null;case 13:return Pv(e,t,a);case 4:return Si(t,t.stateNode.containerInfo),o=t.pendingProps,e===null?t.child=zr(t,null,o,a):At(e,t,o,a),t.child;case 11:return mk(e,t,t.type,t.pendingProps,a);case 7:return At(e,t,t.pendingProps,a),t.child;case 8:return At(e,t,t.pendingProps.children,a),t.child;case 12:return At(e,t,t.pendingProps.children,a),t.child;case 10:return o=t.pendingProps,Uo(t,t.type,o.value),At(e,t,o.children,a),t.child;case 9:return r=t.type._context,o=t.pendingProps.children,qr(t),r=Dt(r),o=o(r),t.flags|=1,At(e,t,o,a),t.child;case 14:return pk(e,t,t.type,t.pendingProps,a);case 15:return Ov(e,t,t.type,t.pendingProps,a);case 19:return Nv(e,t,a);case 31:return SI(e,t,a);case 22:return Bv(e,t,a,t.pendingProps);case 24:return qr(t),o=Dt(ut),e===null?(r=Cm(),r===null&&(r=Te,l=Lm(),r.pooledCache=l,l.refCount++,l!==null&&(r.pooledCacheLanes|=a),r=l),t.memoizedState={parent:o,cache:r},wm(t),Uo(t,ut,r)):((e.lanes&a)!==0&&(Of(e,t),is(t,null,null,a),us()),r=e.memoizedState,l=t.memoizedState,r.parent!==o?(r={parent:o,cache:o},t.memoizedState=r,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=r),Uo(t,ut,o)):(o=l.cache,Uo(t,ut,o),o!==r.cache&&Df(t,[ut],a,!0))),At(e,t,t.pendingProps.children,a),t.child;case 29:throw t.pendingProps}throw Error(T(156,t.tag))}function io(e){e.flags|=4}function $d(e,t,a,o,r){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(r&335544128)===r)if(e.stateNode.complete)e.flags|=8192;else if(sb())e.flags|=8192;else throw Pr=Ei,Im}else e.flags&=-16777217}function xk(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!Eb(t))if(sb())e.flags|=8192;else throw Pr=Ei,Im}function $u(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?uy():536870912,e.lanes|=t,Zl|=t)}function Wn(e,t){if(!he)switch(e.tailMode){case"hidden":t=e.tail;for(var a=null;t!==null;)t.alternate!==null&&(a=t),t=t.sibling;a===null?e.tail=null:a.sibling=null;break;case"collapsed":a=e.tail;for(var o=null;a!==null;)a.alternate!==null&&(o=a),a=a.sibling;o===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:o.sibling=null}}function Pe(e){var t=e.alternate!==null&&e.alternate.child===e.child,a=0,o=0;if(t)for(var r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags&65011712,o|=r.flags&65011712,r.return=e,r=r.sibling;else for(r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags,o|=r.flags,r.return=e,r=r.sibling;return e.subtreeFlags|=o,e.childLanes=a,t}function CI(e,t,a){var o=t.pendingProps;switch(Sm(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return Pe(t),null;case 1:return Pe(t),null;case 3:return a=t.stateNode,o=null,e!==null&&(o=e.memoizedState.cache),t.memoizedState.cache!==o&&(t.flags|=2048),bo(ut),jl(),a.pendingContext&&(a.context=a.pendingContext,a.pendingContext=null),(e===null||e.child===null)&&(Sl(t)?io(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,Vd())),Pe(t),null;case 26:var r=t.type,l=t.memoizedState;return e===null?(io(t),l!==null?(Pe(t),xk(t,l)):(Pe(t),$d(t,r,null,o,a))):l?l!==e.memoizedState?(io(t),Pe(t),xk(t,l)):(Pe(t),t.flags&=-16777217):(e=e.memoizedProps,e!==o&&io(t),Pe(t),$d(t,r,e,o,a)),null;case 27:if(Li(t),a=Xo.current,r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&io(t);else{if(!o){if(t.stateNode===null)throw Error(T(166));return Pe(t),null}e=$a.current,Sl(t)?Kg(t,e):(e=Rb(r,o,a),t.stateNode=e,io(t))}return Pe(t),null;case 5:if(Li(t),r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&io(t);else{if(!o){if(t.stateNode===null)throw Error(T(166));return Pe(t),null}if(l=$a.current,Sl(t))Kg(t,l);else{var n=Vi(Xo.current);switch(l){case 1:l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case 2:l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;default:switch(r){case"svg":l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case"math":l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;case"script":l=n.createElement("div"),l.innerHTML="<script><\/script>",l=l.removeChild(l.firstChild);break;case"select":l=typeof o.is=="string"?n.createElement("select",{is:o.is}):n.createElement("select"),o.multiple?l.multiple=!0:o.size&&(l.size=o.size);break;default:l=typeof o.is=="string"?n.createElement(r,{is:o.is}):n.createElement(r)}}l[Tt]=t,l[ea]=o;e:for(n=t.child;n!==null;){if(n.tag===5||n.tag===6)l.appendChild(n.stateNode);else if(n.tag!==4&&n.tag!==27&&n.child!==null){n.child.return=n,n=n.child;continue}if(n===t)break e;for(;n.sibling===null;){if(n.return===null||n.return===t)break e;n=n.return}n.sibling.return=n.return,n=n.sibling}t.stateNode=l;e:switch(Mt(l,r,o),r){case"button":case"input":case"select":case"textarea":o=!!o.autoFocus;break e;case"img":o=!0;break e;default:o=!1}o&&io(t)}}return Pe(t),$d(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,a),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==o&&io(t);else{if(typeof o!="string"&&t.stateNode===null)throw Error(T(166));if(e=Xo.current,Sl(t)){if(e=t.stateNode,a=t.memoizedProps,o=null,r=Et,r!==null)switch(r.tag){case 27:case 5:o=r.memoizedProps}e[Tt]=t,e=!!(e.nodeValue===a||o!==null&&o.suppressHydrationWarning===!0||Lb(e.nodeValue,a)),e||ar(t,!0)}else e=Vi(e).createTextNode(o),e[Tt]=t,t.stateNode=e}return Pe(t),null;case 31:if(a=t.memoizedState,e===null||e.memoizedState!==null){if(o=Sl(t),a!==null){if(e===null){if(!o)throw Error(T(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(T(557));e[Tt]=t}else Ur(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Pe(t),e=!1}else a=Vd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=a),e=!0;if(!e)return t.flags&256?(ua(t),t):(ua(t),null);if((t.flags&128)!==0)throw Error(T(558))}return Pe(t),null;case 13:if(o=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(r=Sl(t),o!==null&&o.dehydrated!==null){if(e===null){if(!r)throw Error(T(318));if(r=t.memoizedState,r=r!==null?r.dehydrated:null,!r)throw Error(T(317));r[Tt]=t}else Ur(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Pe(t),r=!1}else r=Vd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=r),r=!0;if(!r)return t.flags&256?(ua(t),t):(ua(t),null)}return ua(t),(t.flags&128)!==0?(t.lanes=a,t):(a=o!==null,e=e!==null&&e.memoizedState!==null,a&&(o=t.child,r=null,o.alternate!==null&&o.alternate.memoizedState!==null&&o.alternate.memoizedState.cachePool!==null&&(r=o.alternate.memoizedState.cachePool.pool),l=null,o.memoizedState!==null&&o.memoizedState.cachePool!==null&&(l=o.memoizedState.cachePool.pool),l!==r&&(o.flags|=2048)),a!==e&&a&&(t.child.flags|=8192),$u(t,t.updateQueue),Pe(t),null);case 4:return jl(),e===null&&Ym(t.stateNode.containerInfo),Pe(t),null;case 10:return bo(t.type),Pe(t),null;case 19:if(wt(at),o=t.memoizedState,o===null)return Pe(t),null;if(r=(t.flags&128)!==0,l=o.rendering,l===null)if(r)Wn(o,!1);else{if(Ze!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(l=Mi(e),l!==null){for(t.flags|=128,Wn(o,!1),e=l.updateQueue,t.updateQueue=e,$u(t,e),t.subtreeFlags=0,e=a,a=t.child;a!==null;)qy(a,e),a=a.sibling;return De(at,at.current&1|2),he&&po(t,o.treeForkCount),t.child}e=e.sibling}o.tail!==null&&da()>qi&&(t.flags|=128,r=!0,Wn(o,!1),t.lanes=4194304)}else{if(!r)if(e=Mi(l),e!==null){if(t.flags|=128,r=!0,e=e.updateQueue,t.updateQueue=e,$u(t,e),Wn(o,!0),o.tail===null&&o.tailMode==="hidden"&&!l.alternate&&!he)return Pe(t),null}else 2*da()-o.renderingStartTime>qi&&a!==536870912&&(t.flags|=128,r=!0,Wn(o,!1),t.lanes=4194304);o.isBackwards?(l.sibling=t.child,t.child=l):(e=o.last,e!==null?e.sibling=l:t.child=l,o.last=l)}return o.tail!==null?(e=o.tail,o.rendering=e,o.tail=e.sibling,o.renderingStartTime=da(),e.sibling=null,a=at.current,De(at,r?a&1|2:a&1),he&&po(t,o.treeForkCount),e):(Pe(t),null);case 22:case 23:return ua(t),Rm(),o=t.memoizedState!==null,e!==null?e.memoizedState!==null!==o&&(t.flags|=8192):o&&(t.flags|=8192),o?(a&536870912)!==0&&(t.flags&128)===0&&(Pe(t),t.subtreeFlags&6&&(t.flags|=8192)):Pe(t),a=t.updateQueue,a!==null&&$u(t,a.retryQueue),a=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),o=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(o=t.memoizedState.cachePool.pool),o!==a&&(t.flags|=2048),e!==null&&wt(Br),null;case 24:return a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),bo(ut),Pe(t),null;case 25:return null;case 30:return null}throw Error(T(156,t.tag))}function II(e,t){switch(Sm(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return bo(ut),jl(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return Li(t),null;case 31:if(t.memoizedState!==null){if(ua(t),t.alternate===null)throw Error(T(340));Ur()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(ua(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(T(340));Ur()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return wt(at),null;case 4:return jl(),null;case 10:return bo(t.type),null;case 22:case 23:return ua(t),Rm(),e!==null&&wt(Br),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return bo(ut),null;case 25:return null;default:return null}}function qv(e,t){switch(Sm(t),t.tag){case 3:bo(ut),jl();break;case 26:case 27:case 5:Li(t);break;case 4:jl();break;case 31:t.memoizedState!==null&&ua(t);break;case 13:ua(t);break;case 19:wt(at);break;case 10:bo(t.type);break;case 22:case 23:ua(t),Rm(),e!==null&&wt(Br);break;case 24:bo(ut)}}function qs(e,t){try{var a=t.updateQueue,o=a!==null?a.lastEffect:null;if(o!==null){var r=o.next;a=r;do{if((a.tag&e)===e){o=void 0;var l=a.create,n=a.inst;o=l(),n.destroy=o}a=a.next}while(a!==r)}}catch(s){Se(t,t.return,s)}}function or(e,t,a){try{var o=t.updateQueue,r=o!==null?o.lastEffect:null;if(r!==null){var l=r.next;o=l;do{if((o.tag&e)===e){var n=o.inst,s=n.destroy;if(s!==void 0){n.destroy=void 0,r=t;var u=a,i=s;try{i()}catch(d){Se(r,u,d)}}}o=o.next}while(o!==l)}}catch(d){Se(t,t.return,d)}}function zv(e){var t=e.updateQueue;if(t!==null){var a=e.stateNode;try{Wy(t,a)}catch(o){Se(e,e.return,o)}}}function _v(e,t,a){a.props=Hr(e.type,e.memoizedProps),a.state=e.memoizedState;try{a.componentWillUnmount()}catch(o){Se(e,t,o)}}function ds(e,t){try{var a=e.ref;if(a!==null){switch(e.tag){case 26:case 27:case 5:var o=e.stateNode;break;case 30:o=e.stateNode;break;default:o=e.stateNode}typeof a=="function"?e.refCleanup=a(o):a.current=o}}catch(r){Se(e,t,r)}}function Ja(e,t){var a=e.ref,o=e.refCleanup;if(a!==null)if(typeof o=="function")try{o()}catch(r){Se(e,t,r)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof a=="function")try{a(null)}catch(r){Se(e,t,r)}else a.current=null}function Hv(e){var t=e.type,a=e.memoizedProps,o=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":a.autoFocus&&o.focus();break e;case"img":a.src?o.src=a.src:a.srcSet&&(o.srcset=a.srcSet)}}catch(r){Se(e,e.return,r)}}function ef(e,t,a){try{var o=e.stateNode;jI(o,e.type,a,t),o[ea]=t}catch(r){Se(e,e.return,r)}}function Fv(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&nr(e.type)||e.tag===4}function tf(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||Fv(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&nr(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function Vf(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?(a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a).insertBefore(e,t):(t=a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a,t.appendChild(e),a=a._reactRootContainer,a!=null||t.onclick!==null||(t.onclick=ko));else if(o!==4&&(o===27&&nr(e.type)&&(a=e.stateNode,t=null),e=e.child,e!==null))for(Vf(e,t,a),e=e.sibling;e!==null;)Vf(e,t,a),e=e.sibling}function Ui(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?a.insertBefore(e,t):a.appendChild(e);else if(o!==4&&(o===27&&nr(e.type)&&(a=e.stateNode),e=e.child,e!==null))for(Ui(e,t,a),e=e.sibling;e!==null;)Ui(e,t,a),e=e.sibling}function Gv(e){var t=e.stateNode,a=e.memoizedProps;try{for(var o=e.type,r=t.attributes;r.length;)t.removeAttributeNode(r[0]);Mt(t,o,a),t[Tt]=e,t[ea]=a}catch(l){Se(e,e.return,l)}}var ho=!1,st=!1,af=!1,Sk=typeof WeakSet=="function"?WeakSet:Set,Ct=null;function wI(e,t){if(e=e.containerInfo,Zf=Wi,e=Ey(e),km(e)){if("selectionStart"in e)var a={start:e.selectionStart,end:e.selectionEnd};else e:{a=(a=e.ownerDocument)&&a.defaultView||window;var o=a.getSelection&&a.getSelection();if(o&&o.rangeCount!==0){a=o.anchorNode;var r=o.anchorOffset,l=o.focusNode;o=o.focusOffset;try{a.nodeType,l.nodeType}catch{a=null;break e}var n=0,s=-1,u=-1,i=0,d=0,m=e,f=null;t:for(;;){for(var h;m!==a||r!==0&&m.nodeType!==3||(s=n+r),m!==l||o!==0&&m.nodeType!==3||(u=n+o),m.nodeType===3&&(n+=m.nodeValue.length),(h=m.firstChild)!==null;)f=m,m=h;for(;;){if(m===e)break t;if(f===a&&++i===r&&(s=n),f===l&&++d===o&&(u=n),(h=m.nextSibling)!==null)break;m=f,f=m.parentNode}m=h}a=s===-1||u===-1?null:{start:s,end:u}}else a=null}a=a||{start:0,end:0}}else a=null;for(Jf={focusedElem:e,selectionRange:a},Wi=!1,Ct=t;Ct!==null;)if(t=Ct,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,Ct=e;else for(;Ct!==null;){switch(t=Ct,l=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(a=0;a<e.length;a++)r=e[a],r.ref.impl=r.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&l!==null){e=void 0,a=t,r=l.memoizedProps,l=l.memoizedState,o=a.stateNode;try{var L=Hr(a.type,r);e=o.getSnapshotBeforeUpdate(L,l),o.__reactInternalSnapshotBeforeUpdate=e}catch(y){Se(a,a.return,y)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,a=e.nodeType,a===9)em(e);else if(a===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":em(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(T(163))}if(e=t.sibling,e!==null){e.return=t.return,Ct=e;break}Ct=t.return}}function Vv(e,t,a){var o=a.flags;switch(a.tag){case 0:case 11:case 15:fo(e,a),o&4&&qs(5,a);break;case 1:if(fo(e,a),o&4)if(e=a.stateNode,t===null)try{e.componentDidMount()}catch(n){Se(a,a.return,n)}else{var r=Hr(a.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(r,t,e.__reactInternalSnapshotBeforeUpdate)}catch(n){Se(a,a.return,n)}}o&64&&zv(a),o&512&&ds(a,a.return);break;case 3:if(fo(e,a),o&64&&(e=a.updateQueue,e!==null)){if(t=null,a.child!==null)switch(a.child.tag){case 27:case 5:t=a.child.stateNode;break;case 1:t=a.child.stateNode}try{Wy(e,t)}catch(n){Se(a,a.return,n)}}break;case 27:t===null&&o&4&&Gv(a);case 26:case 5:fo(e,a),t===null&&o&4&&Hv(a),o&512&&ds(a,a.return);break;case 12:fo(e,a);break;case 31:fo(e,a),o&4&&Qv(e,a);break;case 13:fo(e,a),o&4&&Wv(e,a),o&64&&(e=a.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(a=PI.bind(null,a),$I(e,a))));break;case 22:if(o=a.memoizedState!==null||ho,!o){t=t!==null&&t.memoizedState!==null||st,r=ho;var l=st;ho=o,(st=t)&&!l?mo(e,a,(a.subtreeFlags&8772)!==0):fo(e,a),ho=r,st=l}break;case 30:break;default:fo(e,a)}}function jv(e){var t=e.alternate;t!==null&&(e.alternate=null,jv(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&dm(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var Fe=null,Zt=!1;function co(e,t,a){for(a=a.child;a!==null;)Xv(e,t,a),a=a.sibling}function Xv(e,t,a){if(fa&&typeof fa.onCommitFiberUnmount=="function")try{fa.onCommitFiberUnmount(Ds,a)}catch{}switch(a.tag){case 26:st||Ja(a,t),co(e,t,a),a.memoizedState?a.memoizedState.count--:a.stateNode&&(a=a.stateNode,a.parentNode.removeChild(a));break;case 27:st||Ja(a,t);var o=Fe,r=Zt;nr(a.type)&&(Fe=a.stateNode,Zt=!1),co(e,t,a),hs(a.stateNode),Fe=o,Zt=r;break;case 5:st||Ja(a,t);case 6:if(o=Fe,r=Zt,Fe=null,co(e,t,a),Fe=o,Zt=r,Fe!==null)if(Zt)try{(Fe.nodeType===9?Fe.body:Fe.nodeName==="HTML"?Fe.ownerDocument.body:Fe).removeChild(a.stateNode)}catch(l){Se(a,t,l)}else try{Fe.removeChild(a.stateNode)}catch(l){Se(a,t,l)}break;case 18:Fe!==null&&(Zt?(e=Fe,Uk(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,a.stateNode),tn(e)):Uk(Fe,a.stateNode));break;case 4:o=Fe,r=Zt,Fe=a.stateNode.containerInfo,Zt=!0,co(e,t,a),Fe=o,Zt=r;break;case 0:case 11:case 14:case 15:or(2,a,t),st||or(4,a,t),co(e,t,a);break;case 1:st||(Ja(a,t),o=a.stateNode,typeof o.componentWillUnmount=="function"&&_v(a,t,o)),co(e,t,a);break;case 21:co(e,t,a);break;case 22:st=(o=st)||a.memoizedState!==null,co(e,t,a),st=o;break;default:co(e,t,a)}}function Qv(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{tn(e)}catch(a){Se(t,t.return,a)}}}function Wv(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{tn(e)}catch(a){Se(t,t.return,a)}}function RI(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Sk),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Sk),t;default:throw Error(T(435,e.tag))}}function ei(e,t){var a=RI(e);t.forEach(function(o){if(!a.has(o)){a.add(o);var r=NI.bind(null,e,o);o.then(r,r)}})}function Yt(e,t){var a=t.deletions;if(a!==null)for(var o=0;o<a.length;o++){var r=a[o],l=e,n=t,s=n;e:for(;s!==null;){switch(s.tag){case 27:if(nr(s.type)){Fe=s.stateNode,Zt=!1;break e}break;case 5:Fe=s.stateNode,Zt=!1;break e;case 3:case 4:Fe=s.stateNode.containerInfo,Zt=!0;break e}s=s.return}if(Fe===null)throw Error(T(160));Xv(l,n,r),Fe=null,Zt=!1,l=r.alternate,l!==null&&(l.return=null),r.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)Yv(t,e),t=t.sibling}var za=null;function Yv(e,t){var a=e.alternate,o=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:Yt(t,e),Kt(e),o&4&&(or(3,e,e.return),qs(3,e),or(5,e,e.return));break;case 1:Yt(t,e),Kt(e),o&512&&(st||a===null||Ja(a,a.return)),o&64&&ho&&(e=e.updateQueue,e!==null&&(o=e.callbacks,o!==null&&(a=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=a===null?o:a.concat(o))));break;case 26:var r=za;if(Yt(t,e),Kt(e),o&512&&(st||a===null||Ja(a,a.return)),o&4){var l=a!==null?a.memoizedState:null;if(o=e.memoizedState,a===null)if(o===null)if(e.stateNode===null){e:{o=e.type,a=e.memoizedProps,r=r.ownerDocument||r;t:switch(o){case"title":l=r.getElementsByTagName("title")[0],(!l||l[Bs]||l[Tt]||l.namespaceURI==="http://www.w3.org/2000/svg"||l.hasAttribute("itemprop"))&&(l=r.createElement(o),r.head.insertBefore(l,r.querySelector("head > title"))),Mt(l,o,a),l[Tt]=e,It(l),o=l;break e;case"link":var n=Vk("link","href",r).get(o+(a.href||""));if(n){for(var s=0;s<n.length;s++)if(l=n[s],l.getAttribute("href")===(a.href==null||a.href===""?null:a.href)&&l.getAttribute("rel")===(a.rel==null?null:a.rel)&&l.getAttribute("title")===(a.title==null?null:a.title)&&l.getAttribute("crossorigin")===(a.crossOrigin==null?null:a.crossOrigin)){n.splice(s,1);break t}}l=r.createElement(o),Mt(l,o,a),r.head.appendChild(l);break;case"meta":if(n=Vk("meta","content",r).get(o+(a.content||""))){for(s=0;s<n.length;s++)if(l=n[s],l.getAttribute("content")===(a.content==null?null:""+a.content)&&l.getAttribute("name")===(a.name==null?null:a.name)&&l.getAttribute("property")===(a.property==null?null:a.property)&&l.getAttribute("http-equiv")===(a.httpEquiv==null?null:a.httpEquiv)&&l.getAttribute("charset")===(a.charSet==null?null:a.charSet)){n.splice(s,1);break t}}l=r.createElement(o),Mt(l,o,a),r.head.appendChild(l);break;default:throw Error(T(468,o))}l[Tt]=e,It(l),o=l}e.stateNode=o}else jk(r,e.type,e.stateNode);else e.stateNode=Gk(r,o,e.memoizedProps);else l!==o?(l===null?a.stateNode!==null&&(a=a.stateNode,a.parentNode.removeChild(a)):l.count--,o===null?jk(r,e.type,e.stateNode):Gk(r,o,e.memoizedProps)):o===null&&e.stateNode!==null&&ef(e,e.memoizedProps,a.memoizedProps)}break;case 27:Yt(t,e),Kt(e),o&512&&(st||a===null||Ja(a,a.return)),a!==null&&o&4&&ef(e,e.memoizedProps,a.memoizedProps);break;case 5:if(Yt(t,e),Kt(e),o&512&&(st||a===null||Ja(a,a.return)),e.flags&32){r=e.stateNode;try{Ql(r,"")}catch(L){Se(e,e.return,L)}}o&4&&e.stateNode!=null&&(r=e.memoizedProps,ef(e,r,a!==null?a.memoizedProps:r)),o&1024&&(af=!0);break;case 6:if(Yt(t,e),Kt(e),o&4){if(e.stateNode===null)throw Error(T(162));o=e.memoizedProps,a=e.stateNode;try{a.nodeValue=o}catch(L){Se(e,e.return,L)}}break;case 3:if(yi=null,r=za,za=ji(t.containerInfo),Yt(t,e),za=r,Kt(e),o&4&&a!==null&&a.memoizedState.isDehydrated)try{tn(t.containerInfo)}catch(L){Se(e,e.return,L)}af&&(af=!1,Kv(e));break;case 4:o=za,za=ji(e.stateNode.containerInfo),Yt(t,e),Kt(e),za=o;break;case 12:Yt(t,e),Kt(e);break;case 31:Yt(t,e),Kt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,ei(e,o)));break;case 13:Yt(t,e),Kt(e),e.child.flags&8192&&e.memoizedState!==null!=(a!==null&&a.memoizedState!==null)&&(sc=da()),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,ei(e,o)));break;case 22:r=e.memoizedState!==null;var u=a!==null&&a.memoizedState!==null,i=ho,d=st;if(ho=i||r,st=d||u,Yt(t,e),st=d,ho=i,Kt(e),o&8192)e:for(t=e.stateNode,t._visibility=r?t._visibility&-2:t._visibility|1,r&&(a===null||u||ho||st||Dr(e)),a=null,t=e;;){if(t.tag===5||t.tag===26){if(a===null){u=a=t;try{if(l=u.stateNode,r)n=l.style,typeof n.setProperty=="function"?n.setProperty("display","none","important"):n.display="none";else{s=u.stateNode;var m=u.memoizedProps.style,f=m!=null&&m.hasOwnProperty("display")?m.display:null;s.style.display=f==null||typeof f=="boolean"?"":(""+f).trim()}}catch(L){Se(u,u.return,L)}}}else if(t.tag===6){if(a===null){u=t;try{u.stateNode.nodeValue=r?"":u.memoizedProps}catch(L){Se(u,u.return,L)}}}else if(t.tag===18){if(a===null){u=t;try{var h=u.stateNode;r?qk(h,!0):qk(u.stateNode,!1)}catch(L){Se(u,u.return,L)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;a===t&&(a=null),t=t.return}a===t&&(a=null),t.sibling.return=t.return,t=t.sibling}o&4&&(o=e.updateQueue,o!==null&&(a=o.retryQueue,a!==null&&(o.retryQueue=null,ei(e,a))));break;case 19:Yt(t,e),Kt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,ei(e,o)));break;case 30:break;case 21:break;default:Yt(t,e),Kt(e)}}function Kt(e){var t=e.flags;if(t&2){try{for(var a,o=e.return;o!==null;){if(Fv(o)){a=o;break}o=o.return}if(a==null)throw Error(T(160));switch(a.tag){case 27:var r=a.stateNode,l=tf(e);Ui(e,l,r);break;case 5:var n=a.stateNode;a.flags&32&&(Ql(n,""),a.flags&=-33);var s=tf(e);Ui(e,s,n);break;case 3:case 4:var u=a.stateNode.containerInfo,i=tf(e);Vf(e,i,u);break;default:throw Error(T(161))}}catch(d){Se(e,e.return,d)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Kv(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Kv(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function fo(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)Vv(e,t.alternate,t),t=t.sibling}function Dr(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:or(4,t,t.return),Dr(t);break;case 1:Ja(t,t.return);var a=t.stateNode;typeof a.componentWillUnmount=="function"&&_v(t,t.return,a),Dr(t);break;case 27:hs(t.stateNode);case 26:case 5:Ja(t,t.return),Dr(t);break;case 22:t.memoizedState===null&&Dr(t);break;case 30:Dr(t);break;default:Dr(t)}e=e.sibling}}function mo(e,t,a){for(a=a&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var o=t.alternate,r=e,l=t,n=l.flags;switch(l.tag){case 0:case 11:case 15:mo(r,l,a),qs(4,l);break;case 1:if(mo(r,l,a),o=l,r=o.stateNode,typeof r.componentDidMount=="function")try{r.componentDidMount()}catch(i){Se(o,o.return,i)}if(o=l,r=o.updateQueue,r!==null){var s=o.stateNode;try{var u=r.shared.hiddenCallbacks;if(u!==null)for(r.shared.hiddenCallbacks=null,r=0;r<u.length;r++)Qy(u[r],s)}catch(i){Se(o,o.return,i)}}a&&n&64&&zv(l),ds(l,l.return);break;case 27:Gv(l);case 26:case 5:mo(r,l,a),a&&o===null&&n&4&&Hv(l),ds(l,l.return);break;case 12:mo(r,l,a);break;case 31:mo(r,l,a),a&&n&4&&Qv(r,l);break;case 13:mo(r,l,a),a&&n&4&&Wv(r,l);break;case 22:l.memoizedState===null&&mo(r,l,a),ds(l,l.return);break;case 30:break;default:mo(r,l,a)}t=t.sibling}}function Gm(e,t){var a=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==a&&(e!=null&&e.refCount++,a!=null&&Ns(a))}function Vm(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ns(e))}function qa(e,t,a,o){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Zv(e,t,a,o),t=t.sibling}function Zv(e,t,a,o){var r=t.flags;switch(t.tag){case 0:case 11:case 15:qa(e,t,a,o),r&2048&&qs(9,t);break;case 1:qa(e,t,a,o);break;case 3:qa(e,t,a,o),r&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ns(e)));break;case 12:if(r&2048){qa(e,t,a,o),e=t.stateNode;try{var l=t.memoizedProps,n=l.id,s=l.onPostCommit;typeof s=="function"&&s(n,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(u){Se(t,t.return,u)}}else qa(e,t,a,o);break;case 31:qa(e,t,a,o);break;case 13:qa(e,t,a,o);break;case 23:break;case 22:l=t.stateNode,n=t.alternate,t.memoizedState!==null?l._visibility&2?qa(e,t,a,o):fs(e,t):l._visibility&2?qa(e,t,a,o):(l._visibility|=2,Cl(e,t,a,o,(t.subtreeFlags&10256)!==0||!1)),r&2048&&Gm(n,t);break;case 24:qa(e,t,a,o),r&2048&&Vm(t.alternate,t);break;default:qa(e,t,a,o)}}function Cl(e,t,a,o,r){for(r=r&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var l=e,n=t,s=a,u=o,i=n.flags;switch(n.tag){case 0:case 11:case 15:Cl(l,n,s,u,r),qs(8,n);break;case 23:break;case 22:var d=n.stateNode;n.memoizedState!==null?d._visibility&2?Cl(l,n,s,u,r):fs(l,n):(d._visibility|=2,Cl(l,n,s,u,r)),r&&i&2048&&Gm(n.alternate,n);break;case 24:Cl(l,n,s,u,r),r&&i&2048&&Vm(n.alternate,n);break;default:Cl(l,n,s,u,r)}t=t.sibling}}function fs(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var a=e,o=t,r=o.flags;switch(o.tag){case 22:fs(a,o),r&2048&&Gm(o.alternate,o);break;case 24:fs(a,o),r&2048&&Vm(o.alternate,o);break;default:fs(a,o)}t=t.sibling}}var as=8192;function Ll(e,t,a){if(e.subtreeFlags&as)for(e=e.child;e!==null;)Jv(e,t,a),e=e.sibling}function Jv(e,t,a){switch(e.tag){case 26:Ll(e,t,a),e.flags&as&&e.memoizedState!==null&&dw(a,za,e.memoizedState,e.memoizedProps);break;case 5:Ll(e,t,a);break;case 3:case 4:var o=za;za=ji(e.stateNode.containerInfo),Ll(e,t,a),za=o;break;case 22:e.memoizedState===null&&(o=e.alternate,o!==null&&o.memoizedState!==null?(o=as,as=16777216,Ll(e,t,a),as=o):Ll(e,t,a));break;default:Ll(e,t,a)}}function $v(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function Yn(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];Ct=o,tb(o,e)}$v(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)eb(e),e=e.sibling}function eb(e){switch(e.tag){case 0:case 11:case 15:Yn(e),e.flags&2048&&or(9,e,e.return);break;case 3:Yn(e);break;case 12:Yn(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,gi(e)):Yn(e);break;default:Yn(e)}}function gi(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];Ct=o,tb(o,e)}$v(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:or(8,t,t.return),gi(t);break;case 22:a=t.stateNode,a._visibility&2&&(a._visibility&=-3,gi(t));break;default:gi(t)}e=e.sibling}}function tb(e,t){for(;Ct!==null;){var a=Ct;switch(a.tag){case 0:case 11:case 15:or(8,a,t);break;case 23:case 22:if(a.memoizedState!==null&&a.memoizedState.cachePool!==null){var o=a.memoizedState.cachePool.pool;o!=null&&o.refCount++}break;case 24:Ns(a.memoizedState.cache)}if(o=a.child,o!==null)o.return=a,Ct=o;else e:for(a=e;Ct!==null;){o=Ct;var r=o.sibling,l=o.return;if(jv(o),o===a){Ct=null;break e}if(r!==null){r.return=l,Ct=r;break e}Ct=l}}}var AI={getCacheForType:function(e){var t=Dt(ut),a=t.data.get(e);return a===void 0&&(a=e(),t.data.set(e,a)),a},cacheSignal:function(){return Dt(ut).controller.signal}},TI=typeof WeakMap=="function"?WeakMap:Map,ke=0,Te=null,ie=null,fe=0,xe=0,sa=null,Go=!1,nn=!1,jm=!1,wo=0,Ze=0,rr=0,Nr=0,Xm=0,ca=0,Zl=0,ms=null,Jt=null,jf=!1,sc=0,ab=0,qi=1/0,zi=null,Ko=null,ht=0,Zo=null,Jl=null,xo=0,Xf=0,Qf=null,ob=null,ps=0,Wf=null;function pa(){return(ke&2)!==0&&fe!==0?fe&-fe:Z.T!==null?Wm():fy()}function rb(){if(ca===0)if((fe&536870912)===0||he){var e=Vu;Vu<<=1,(Vu&3932160)===0&&(Vu=262144),ca=e}else ca=536870912;return e=ga.current,e!==null&&(e.flags|=32),ca}function $t(e,t,a){(e===Te&&(xe===2||xe===9)||e.cancelPendingCommit!==null)&&($l(e,0),Vo(e,fe,ca,!1)),Os(e,a),((ke&2)===0||e!==Te)&&(e===Te&&((ke&2)===0&&(Nr|=a),Ze===4&&Vo(e,fe,ca,!1)),to(e))}function lb(e,t,a){if((ke&6)!==0)throw Error(T(327));var o=!a&&(t&127)===0&&(t&e.expiredLanes)===0||Ms(e,t),r=o?MI(e,t):of(e,t,!0),l=o;do{if(r===0){nn&&!o&&Vo(e,t,0,!1);break}else{if(a=e.current.alternate,l&&!EI(a)){r=of(e,t,!1),l=!1;continue}if(r===2){if(l=t,e.errorRecoveryDisabledLanes&l)var n=0;else n=e.pendingLanes&-536870913,n=n!==0?n:n&536870912?536870912:0;if(n!==0){t=n;e:{var s=e;r=ms;var u=s.current.memoizedState.isDehydrated;if(u&&($l(s,n).flags|=256),n=of(s,n,!1),n!==2){if(jm&&!u){s.errorRecoveryDisabledLanes|=l,Nr|=l,r=4;break e}l=Jt,Jt=r,l!==null&&(Jt===null?Jt=l:Jt.push.apply(Jt,l))}r=n}if(l=!1,r!==2)continue}}if(r===1){$l(e,0),Vo(e,t,0,!0);break}e:{switch(o=e,l=r,l){case 0:case 1:throw Error(T(345));case 4:if((t&4194048)!==t)break;case 6:Vo(o,t,ca,!Go);break e;case 2:Jt=null;break;case 3:case 5:break;default:throw Error(T(329))}if((t&62914560)===t&&(r=sc+300-da(),10<r)){if(Vo(o,t,ca,!Go),Ki(o,0,!0)!==0)break e;xo=t,o.timeoutHandle=Ib(Lk.bind(null,o,a,Jt,zi,jf,t,ca,Nr,Zl,Go,l,"Throttled",-0,0),r);break e}Lk(o,a,Jt,zi,jf,t,ca,Nr,Zl,Go,l,null,-0,0)}}break}while(!0);to(e)}function Lk(e,t,a,o,r,l,n,s,u,i,d,m,f,h){if(e.timeoutHandle=-1,m=t.subtreeFlags,m&8192||(m&16785408)===16785408){m={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:ko},Jv(t,l,m);var L=(l&62914560)===l?sc-da():(l&4194048)===l?ab-da():0;if(L=fw(m,L),L!==null){xo=l,e.cancelPendingCommit=L(Ik.bind(null,e,t,l,a,o,r,n,s,u,d,m,null,f,h)),Vo(e,l,n,!i);return}}Ik(e,t,l,a,o,r,n,s,u)}function EI(e){for(var t=e;;){var a=t.tag;if((a===0||a===11||a===15)&&t.flags&16384&&(a=t.updateQueue,a!==null&&(a=a.stores,a!==null)))for(var o=0;o<a.length;o++){var r=a[o],l=r.getSnapshot;r=r.value;try{if(!ha(l(),r))return!1}catch{return!1}}if(a=t.child,t.subtreeFlags&16384&&a!==null)a.return=t,t=a;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function Vo(e,t,a,o){t&=~Xm,t&=~Nr,e.suspendedLanes|=t,e.pingedLanes&=~t,o&&(e.warmLanes|=t),o=e.expirationTimes;for(var r=t;0<r;){var l=31-ma(r),n=1<<l;o[l]=-1,r&=~n}a!==0&&iy(e,a,t)}function uc(){return(ke&6)===0?(zs(0,!1),!1):!0}function Qm(){if(ie!==null){if(xe===0)var e=ie.return;else e=ie,yo=Xr=null,Mm(e),Fl=null,Ss=0,e=ie;for(;e!==null;)qv(e.alternate,e),e=e.return;ie=null}}function $l(e,t){var a=e.timeoutHandle;a!==-1&&(e.timeoutHandle=-1,WI(a)),a=e.cancelPendingCommit,a!==null&&(e.cancelPendingCommit=null,a()),xo=0,Qm(),Te=e,ie=a=vo(e.current,null),fe=t,xe=0,sa=null,Go=!1,nn=Ms(e,t),jm=!1,Zl=ca=Xm=Nr=rr=Ze=0,Jt=ms=null,jf=!1,(t&8)!==0&&(t|=t&32);var o=e.entangledLanes;if(o!==0)for(e=e.entanglements,o&=t;0<o;){var r=31-ma(o),l=1<<r;t|=e[r],o&=~l}return wo=t,ec(),a}function nb(e,t){le=null,Z.H=Cs,t===ln||t===ac?(t=tk(),xe=3):t===Im?(t=tk(),xe=4):xe=t===Hm?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,sa=t,ie===null&&(Ze=1,Pi(e,Ia(t,e.current)))}function sb(){var e=ga.current;return e===null?!0:(fe&4194048)===fe?Ra===null:(fe&62914560)===fe||(fe&536870912)!==0?e===Ra:!1}function ub(){var e=Z.H;return Z.H=Cs,e===null?Cs:e}function ib(){var e=Z.A;return Z.A=AI,e}function _i(){Ze=4,Go||(fe&4194048)!==fe&&ga.current!==null||(nn=!0),(rr&134217727)===0&&(Nr&134217727)===0||Te===null||Vo(Te,fe,ca,!1)}function of(e,t,a){var o=ke;ke|=2;var r=ub(),l=ib();(Te!==e||fe!==t)&&(zi=null,$l(e,t)),t=!1;var n=Ze;e:do try{if(xe!==0&&ie!==null){var s=ie,u=sa;switch(xe){case 8:Qm(),n=6;break e;case 3:case 2:case 9:case 6:ga.current===null&&(t=!0);var i=xe;if(xe=0,sa=null,Ul(e,s,u,i),a&&nn){n=0;break e}break;default:i=xe,xe=0,sa=null,Ul(e,s,u,i)}}DI(),n=Ze;break}catch(d){nb(e,d)}while(!0);return t&&e.shellSuspendCounter++,yo=Xr=null,ke=o,Z.H=r,Z.A=l,ie===null&&(Te=null,fe=0,ec()),n}function DI(){for(;ie!==null;)cb(ie)}function MI(e,t){var a=ke;ke|=2;var o=ub(),r=ib();Te!==e||fe!==t?(zi=null,qi=da()+500,$l(e,t)):nn=Ms(e,t);e:do try{if(xe!==0&&ie!==null){t=ie;var l=sa;t:switch(xe){case 1:xe=0,sa=null,Ul(e,t,l,1);break;case 2:case 9:if(ek(l)){xe=0,sa=null,Ck(t);break}t=function(){xe!==2&&xe!==9||Te!==e||(xe=7),to(e)},l.then(t,t);break e;case 3:xe=7;break e;case 4:xe=5;break e;case 7:ek(l)?(xe=0,sa=null,Ck(t)):(xe=0,sa=null,Ul(e,t,l,7));break;case 5:var n=null;switch(ie.tag){case 26:n=ie.memoizedState;case 5:case 27:var s=ie;if(n?Eb(n):s.stateNode.complete){xe=0,sa=null;var u=s.sibling;if(u!==null)ie=u;else{var i=s.return;i!==null?(ie=i,ic(i)):ie=null}break t}}xe=0,sa=null,Ul(e,t,l,5);break;case 6:xe=0,sa=null,Ul(e,t,l,6);break;case 8:Qm(),Ze=6;break e;default:throw Error(T(462))}}OI();break}catch(d){nb(e,d)}while(!0);return yo=Xr=null,Z.H=o,Z.A=r,ke=a,ie!==null?0:(Te=null,fe=0,ec(),Ze)}function OI(){for(;ie!==null&&!aC();)cb(ie)}function cb(e){var t=Uv(e.alternate,e,wo);e.memoizedProps=e.pendingProps,t===null?ic(e):ie=t}function Ck(e){var t=e,a=t.alternate;switch(t.tag){case 15:case 0:t=kk(a,t,t.pendingProps,t.type,void 0,fe);break;case 11:t=kk(a,t,t.pendingProps,t.type.render,t.ref,fe);break;case 5:Mm(t);default:qv(a,t),t=ie=qy(t,wo),t=Uv(a,t,wo)}e.memoizedProps=e.pendingProps,t===null?ic(e):ie=t}function Ul(e,t,a,o){yo=Xr=null,Mm(t),Fl=null,Ss=0;var r=t.return;try{if(xI(e,r,t,a,fe)){Ze=1,Pi(e,Ia(a,e.current)),ie=null;return}}catch(l){if(r!==null)throw ie=r,l;Ze=1,Pi(e,Ia(a,e.current)),ie=null;return}t.flags&32768?(he||o===1?e=!0:nn||(fe&536870912)!==0?e=!1:(Go=e=!0,(o===2||o===9||o===3||o===6)&&(o=ga.current,o!==null&&o.tag===13&&(o.flags|=16384))),db(t,e)):ic(t)}function ic(e){var t=e;do{if((t.flags&32768)!==0){db(t,Go);return}e=t.return;var a=CI(t.alternate,t,wo);if(a!==null){ie=a;return}if(t=t.sibling,t!==null){ie=t;return}ie=t=e}while(t!==null);Ze===0&&(Ze=5)}function db(e,t){do{var a=II(e.alternate,e);if(a!==null){a.flags&=32767,ie=a;return}if(a=e.return,a!==null&&(a.flags|=32768,a.subtreeFlags=0,a.deletions=null),!t&&(e=e.sibling,e!==null)){ie=e;return}ie=e=a}while(e!==null);Ze=6,ie=null}function Ik(e,t,a,o,r,l,n,s,u){e.cancelPendingCommit=null;do cc();while(ht!==0);if((ke&6)!==0)throw Error(T(327));if(t!==null){if(t===e.current)throw Error(T(177));if(l=t.lanes|t.childLanes,l|=ym,fC(e,a,l,n,s,u),e===Te&&(ie=Te=null,fe=0),Jl=t,Zo=e,xo=a,Xf=l,Qf=r,ob=o,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,UI(Ci,function(){return gb(),null})):(e.callbackNode=null,e.callbackPriority=0),o=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||o){o=Z.T,Z.T=null,r=ye.p,ye.p=2,n=ke,ke|=4;try{wI(e,t,a)}finally{ke=n,ye.p=r,Z.T=o}}ht=1,fb(),mb(),pb()}}function fb(){if(ht===1){ht=0;var e=Zo,t=Jl,a=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||a){a=Z.T,Z.T=null;var o=ye.p;ye.p=2;var r=ke;ke|=4;try{Yv(t,e);var l=Jf,n=Ey(e.containerInfo),s=l.focusedElem,u=l.selectionRange;if(n!==s&&s&&s.ownerDocument&&Ty(s.ownerDocument.documentElement,s)){if(u!==null&&km(s)){var i=u.start,d=u.end;if(d===void 0&&(d=i),"selectionStart"in s)s.selectionStart=i,s.selectionEnd=Math.min(d,s.value.length);else{var m=s.ownerDocument||document,f=m&&m.defaultView||window;if(f.getSelection){var h=f.getSelection(),L=s.textContent.length,y=Math.min(u.start,L),S=u.end===void 0?y:Math.min(u.end,L);!h.extend&&y>S&&(n=S,S=y,y=n);var c=Qg(s,y),p=Qg(s,S);if(c&&p&&(h.rangeCount!==1||h.anchorNode!==c.node||h.anchorOffset!==c.offset||h.focusNode!==p.node||h.focusOffset!==p.offset)){var g=m.createRange();g.setStart(c.node,c.offset),h.removeAllRanges(),y>S?(h.addRange(g),h.extend(p.node,p.offset)):(g.setEnd(p.node,p.offset),h.addRange(g))}}}}for(m=[],h=s;h=h.parentNode;)h.nodeType===1&&m.push({element:h,left:h.scrollLeft,top:h.scrollTop});for(typeof s.focus=="function"&&s.focus(),s=0;s<m.length;s++){var x=m[s];x.element.scrollLeft=x.left,x.element.scrollTop=x.top}}Wi=!!Zf,Jf=Zf=null}finally{ke=r,ye.p=o,Z.T=a}}e.current=t,ht=2}}function mb(){if(ht===2){ht=0;var e=Zo,t=Jl,a=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||a){a=Z.T,Z.T=null;var o=ye.p;ye.p=2;var r=ke;ke|=4;try{Vv(e,t.alternate,t)}finally{ke=r,ye.p=o,Z.T=a}}ht=3}}function pb(){if(ht===4||ht===3){ht=0,oC();var e=Zo,t=Jl,a=xo,o=ob;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?ht=5:(ht=0,Jl=Zo=null,hb(e,e.pendingLanes));var r=e.pendingLanes;if(r===0&&(Ko=null),cm(a),t=t.stateNode,fa&&typeof fa.onCommitFiberRoot=="function")try{fa.onCommitFiberRoot(Ds,t,void 0,(t.current.flags&128)===128)}catch{}if(o!==null){t=Z.T,r=ye.p,ye.p=2,Z.T=null;try{for(var l=e.onRecoverableError,n=0;n<o.length;n++){var s=o[n];l(s.value,{componentStack:s.stack})}}finally{Z.T=t,ye.p=r}}(xo&3)!==0&&cc(),to(e),r=e.pendingLanes,(a&261930)!==0&&(r&42)!==0?e===Wf?ps++:(ps=0,Wf=e):ps=0,zs(0,!1)}}function hb(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,Ns(t)))}function cc(){return fb(),mb(),pb(),gb()}function gb(){if(ht!==5)return!1;var e=Zo,t=Xf;Xf=0;var a=cm(xo),o=Z.T,r=ye.p;try{ye.p=32>a?32:a,Z.T=null,a=Qf,Qf=null;var l=Zo,n=xo;if(ht=0,Jl=Zo=null,xo=0,(ke&6)!==0)throw Error(T(331));var s=ke;if(ke|=4,eb(l.current),Zv(l,l.current,n,a),ke=s,zs(0,!1),fa&&typeof fa.onPostCommitFiberRoot=="function")try{fa.onPostCommitFiberRoot(Ds,l)}catch{}return!0}finally{ye.p=r,Z.T=o,hb(e,t)}}function wk(e,t,a){t=Ia(a,t),t=Hf(e.stateNode,t,2),e=Yo(e,t,2),e!==null&&(Os(e,2),to(e))}function Se(e,t,a){if(e.tag===3)wk(e,e,a);else for(;t!==null;){if(t.tag===3){wk(t,e,a);break}else if(t.tag===1){var o=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof o.componentDidCatch=="function"&&(Ko===null||!Ko.has(o))){e=Ia(a,e),a=Dv(2),o=Yo(t,a,2),o!==null&&(Mv(a,o,t,e),Os(o,2),to(o));break}}t=t.return}}function rf(e,t,a){var o=e.pingCache;if(o===null){o=e.pingCache=new TI;var r=new Set;o.set(t,r)}else r=o.get(t),r===void 0&&(r=new Set,o.set(t,r));r.has(a)||(jm=!0,r.add(a),e=BI.bind(null,e,t,a),t.then(e,e))}function BI(e,t,a){var o=e.pingCache;o!==null&&o.delete(t),e.pingedLanes|=e.suspendedLanes&a,e.warmLanes&=~a,Te===e&&(fe&a)===a&&(Ze===4||Ze===3&&(fe&62914560)===fe&&300>da()-sc?(ke&2)===0&&$l(e,0):Xm|=a,Zl===fe&&(Zl=0)),to(e)}function kb(e,t){t===0&&(t=uy()),e=jr(e,t),e!==null&&(Os(e,t),to(e))}function PI(e){var t=e.memoizedState,a=0;t!==null&&(a=t.retryLane),kb(e,a)}function NI(e,t){var a=0;switch(e.tag){case 31:case 13:var o=e.stateNode,r=e.memoizedState;r!==null&&(a=r.retryLane);break;case 19:o=e.stateNode;break;case 22:o=e.stateNode._retryCache;break;default:throw Error(T(314))}o!==null&&o.delete(t),kb(e,a)}function UI(e,t){return um(e,t)}var Hi=null,Il=null,Yf=!1,Fi=!1,lf=!1,jo=0;function to(e){e!==Il&&e.next===null&&(Il===null?Hi=Il=e:Il=Il.next=e),Fi=!0,Yf||(Yf=!0,zI())}function zs(e,t){if(!lf&&Fi){lf=!0;do for(var a=!1,o=Hi;o!==null;){if(!t)if(e!==0){var r=o.pendingLanes;if(r===0)var l=0;else{var n=o.suspendedLanes,s=o.pingedLanes;l=(1<<31-ma(42|e)+1)-1,l&=r&~(n&~s),l=l&201326741?l&201326741|1:l?l|2:0}l!==0&&(a=!0,Rk(o,l))}else l=fe,l=Ki(o,o===Te?l:0,o.cancelPendingCommit!==null||o.timeoutHandle!==-1),(l&3)===0||Ms(o,l)||(a=!0,Rk(o,l));o=o.next}while(a);lf=!1}}function qI(){yb()}function yb(){Fi=Yf=!1;var e=0;jo!==0&&QI()&&(e=jo);for(var t=da(),a=null,o=Hi;o!==null;){var r=o.next,l=vb(o,t);l===0?(o.next=null,a===null?Hi=r:a.next=r,r===null&&(Il=a)):(a=o,(e!==0||(l&3)!==0)&&(Fi=!0)),o=r}ht!==0&&ht!==5||zs(e,!1),jo!==0&&(jo=0)}function vb(e,t){for(var a=e.suspendedLanes,o=e.pingedLanes,r=e.expirationTimes,l=e.pendingLanes&-62914561;0<l;){var n=31-ma(l),s=1<<n,u=r[n];u===-1?((s&a)===0||(s&o)!==0)&&(r[n]=dC(s,t)):u<=t&&(e.expiredLanes|=s),l&=~s}if(t=Te,a=fe,a=Ki(e,e===t?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o=e.callbackNode,a===0||e===t&&(xe===2||xe===9)||e.cancelPendingCommit!==null)return o!==null&&o!==null&&Bd(o),e.callbackNode=null,e.callbackPriority=0;if((a&3)===0||Ms(e,a)){if(t=a&-a,t===e.callbackPriority)return t;switch(o!==null&&Bd(o),cm(a)){case 2:case 8:a=ny;break;case 32:a=Ci;break;case 268435456:a=sy;break;default:a=Ci}return o=bb.bind(null,e),a=um(a,o),e.callbackPriority=t,e.callbackNode=a,t}return o!==null&&o!==null&&Bd(o),e.callbackPriority=2,e.callbackNode=null,2}function bb(e,t){if(ht!==0&&ht!==5)return e.callbackNode=null,e.callbackPriority=0,null;var a=e.callbackNode;if(cc()&&e.callbackNode!==a)return null;var o=fe;return o=Ki(e,e===Te?o:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o===0?null:(lb(e,o,t),vb(e,da()),e.callbackNode!=null&&e.callbackNode===a?bb.bind(null,e):null)}function Rk(e,t){if(cc())return null;lb(e,t,!0)}function zI(){YI(function(){(ke&6)!==0?um(ly,qI):yb()})}function Wm(){if(jo===0){var e=Wl;e===0&&(e=Gu,Gu<<=1,(Gu&261888)===0&&(Gu=256)),jo=e}return jo}function Ak(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:si(""+e)}function Tk(e,t){var a=t.ownerDocument.createElement("input");return a.name=t.name,a.value=t.value,e.id&&a.setAttribute("form",e.id),t.parentNode.insertBefore(a,t),e=new FormData(e),a.parentNode.removeChild(a),e}function _I(e,t,a,o,r){if(t==="submit"&&a&&a.stateNode===r){var l=Ak((r[ea]||null).action),n=o.submitter;n&&(t=(t=n[ea]||null)?Ak(t.formAction):n.getAttribute("formAction"),t!==null&&(l=t,n=null));var s=new Zi("action","action",null,o,r);e.push({event:s,listeners:[{instance:null,listener:function(){if(o.defaultPrevented){if(jo!==0){var u=n?Tk(r,n):new FormData(r);zf(a,{pending:!0,data:u,method:r.method,action:l},null,u)}}else typeof l=="function"&&(s.preventDefault(),u=n?Tk(r,n):new FormData(r),zf(a,{pending:!0,data:u,method:r.method,action:l},l,u))},currentTarget:r}]})}}for(ti=0;ti<Rf.length;ti++)ai=Rf[ti],Ek=ai.toLowerCase(),Dk=ai[0].toUpperCase()+ai.slice(1),_a(Ek,"on"+Dk);var ai,Ek,Dk,ti;_a(My,"onAnimationEnd");_a(Oy,"onAnimationIteration");_a(By,"onAnimationStart");_a("dblclick","onDoubleClick");_a("focusin","onFocus");_a("focusout","onBlur");_a(rI,"onTransitionRun");_a(lI,"onTransitionStart");_a(nI,"onTransitionCancel");_a(Py,"onTransitionEnd");Xl("onMouseEnter",["mouseout","mouseover"]);Xl("onMouseLeave",["mouseout","mouseover"]);Xl("onPointerEnter",["pointerout","pointerover"]);Xl("onPointerLeave",["pointerout","pointerover"]);Fr("onChange","change click focusin focusout input keydown keyup selectionchange".split(" "));Fr("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" "));Fr("onBeforeInput",["compositionend","keypress","textInput","paste"]);Fr("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" "));Fr("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" "));Fr("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var Is="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),HI=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(Is));function xb(e,t){t=(t&4)!==0;for(var a=0;a<e.length;a++){var o=e[a],r=o.event;o=o.listeners;e:{var l=void 0;if(t)for(var n=o.length-1;0<=n;n--){var s=o[n],u=s.instance,i=s.currentTarget;if(s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(d){wi(d)}r.currentTarget=null,l=u}else for(n=0;n<o.length;n++){if(s=o[n],u=s.instance,i=s.currentTarget,s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(d){wi(d)}r.currentTarget=null,l=u}}}}function ue(e,t){var a=t[vf];a===void 0&&(a=t[vf]=new Set);var o=e+"__bubble";a.has(o)||(Sb(t,e,2,!1),a.add(o))}function nf(e,t,a){var o=0;t&&(o|=4),Sb(a,e,o,t)}var oi="_reactListening"+Math.random().toString(36).slice(2);function Ym(e){if(!e[oi]){e[oi]=!0,my.forEach(function(a){a!=="selectionchange"&&(HI.has(a)||nf(a,!1,e),nf(a,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[oi]||(t[oi]=!0,nf("selectionchange",!1,t))}}function Sb(e,t,a,o){switch(Pb(t)){case 2:var r=hw;break;case 8:r=gw;break;default:r=$m}a=r.bind(null,t,a,e),r=void 0,!Cf||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(r=!0),o?r!==void 0?e.addEventListener(t,a,{capture:!0,passive:r}):e.addEventListener(t,a,!0):r!==void 0?e.addEventListener(t,a,{passive:r}):e.addEventListener(t,a,!1)}function sf(e,t,a,o,r){var l=o;if((t&1)===0&&(t&2)===0&&o!==null)e:for(;;){if(o===null)return;var n=o.tag;if(n===3||n===4){var s=o.stateNode.containerInfo;if(s===r)break;if(n===4)for(n=o.return;n!==null;){var u=n.tag;if((u===3||u===4)&&n.stateNode.containerInfo===r)return;n=n.return}for(;s!==null;){if(n=Al(s),n===null)return;if(u=n.tag,u===5||u===6||u===26||u===27){o=l=n;continue e}s=s.parentNode}}o=o.return}xy(function(){var i=l,d=mm(a),m=[];e:{var f=Ny.get(e);if(f!==void 0){var h=Zi,L=e;switch(e){case"keypress":if(ii(a)===0)break e;case"keydown":case"keyup":h=NC;break;case"focusin":L="focus",h=zd;break;case"focusout":L="blur",h=zd;break;case"beforeblur":case"afterblur":h=zd;break;case"click":if(a.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":h=qg;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":h=CC;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":h=zC;break;case My:case Oy:case By:h=RC;break;case Py:h=HC;break;case"scroll":case"scrollend":h=SC;break;case"wheel":h=GC;break;case"copy":case"cut":case"paste":h=TC;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":h=_g;break;case"toggle":case"beforetoggle":h=jC}var y=(t&4)!==0,S=!y&&(e==="scroll"||e==="scrollend"),c=y?f!==null?f+"Capture":null:f;y=[];for(var p=i,g;p!==null;){var x=p;if(g=x.stateNode,x=x.tag,x!==5&&x!==26&&x!==27||g===null||c===null||(x=ks(p,c),x!=null&&y.push(ws(p,x,g))),S)break;p=p.return}0<y.length&&(f=new h(f,L,null,a,d),m.push({event:f,listeners:y}))}}if((t&7)===0){e:{if(f=e==="mouseover"||e==="pointerover",h=e==="mouseout"||e==="pointerout",f&&a!==Lf&&(L=a.relatedTarget||a.fromElement)&&(Al(L)||L[an]))break e;if((h||f)&&(f=d.window===d?d:(f=d.ownerDocument)?f.defaultView||f.parentWindow:window,h?(L=a.relatedTarget||a.toElement,h=i,L=L?Al(L):null,L!==null&&(S=Es(L),y=L.tag,L!==S||y!==5&&y!==27&&y!==6)&&(L=null)):(h=null,L=i),h!==L)){if(y=qg,x="onMouseLeave",c="onMouseEnter",p="mouse",(e==="pointerout"||e==="pointerover")&&(y=_g,x="onPointerLeave",c="onPointerEnter",p="pointer"),S=h==null?f:es(h),g=L==null?f:es(L),f=new y(x,p+"leave",h,a,d),f.target=S,f.relatedTarget=g,x=null,Al(d)===i&&(y=new y(c,p+"enter",L,a,d),y.target=g,y.relatedTarget=S,x=y),S=x,h&&L)t:{for(y=FI,c=h,p=L,g=0,x=c;x;x=y(x))g++;x=0;for(var k=p;k;k=y(k))x++;for(;0<g-x;)c=y(c),g--;for(;0<x-g;)p=y(p),x--;for(;g--;){if(c===p||p!==null&&c===p.alternate){y=c;break t}c=y(c),p=y(p)}y=null}else y=null;h!==null&&Mk(m,f,h,y,!1),L!==null&&S!==null&&Mk(m,S,L,y,!0)}}e:{if(f=i?es(i):window,h=f.nodeName&&f.nodeName.toLowerCase(),h==="select"||h==="input"&&f.type==="file")var R=Vg;else if(Gg(f))if(Ry)R=tI;else{R=$C;var I=JC}else h=f.nodeName,!h||h.toLowerCase()!=="input"||f.type!=="checkbox"&&f.type!=="radio"?i&&fm(i.elementType)&&(R=Vg):R=eI;if(R&&(R=R(e,i))){wy(m,R,a,d);break e}I&&I(e,f,i),e==="focusout"&&i&&f.type==="number"&&i.memoizedProps.value!=null&&Sf(f,"number",f.value)}switch(I=i?es(i):window,e){case"focusin":(Gg(I)||I.contentEditable==="true")&&(Dl=I,If=i,ls=null);break;case"focusout":ls=If=Dl=null;break;case"mousedown":wf=!0;break;case"contextmenu":case"mouseup":case"dragend":wf=!1,Wg(m,a,d);break;case"selectionchange":if(oI)break;case"keydown":case"keyup":Wg(m,a,d)}var w;if(gm)e:{switch(e){case"compositionstart":var B="onCompositionStart";break e;case"compositionend":B="onCompositionEnd";break e;case"compositionupdate":B="onCompositionUpdate";break e}B=void 0}else El?Cy(e,a)&&(B="onCompositionEnd"):e==="keydown"&&a.keyCode===229&&(B="onCompositionStart");B&&(Ly&&a.locale!=="ko"&&(El||B!=="onCompositionStart"?B==="onCompositionEnd"&&El&&(w=Sy()):(Fo=d,pm="value"in Fo?Fo.value:Fo.textContent,El=!0)),I=Gi(i,B),0<I.length&&(B=new zg(B,e,null,a,d),m.push({event:B,listeners:I}),w?B.data=w:(w=Iy(a),w!==null&&(B.data=w)))),(w=QC?WC(e,a):YC(e,a))&&(B=Gi(i,"onBeforeInput"),0<B.length&&(I=new zg("onBeforeInput","beforeinput",null,a,d),m.push({event:I,listeners:B}),I.data=w)),_I(m,e,i,a,d)}xb(m,t)})}function ws(e,t,a){return{instance:e,listener:t,currentTarget:a}}function Gi(e,t){for(var a=t+"Capture",o=[];e!==null;){var r=e,l=r.stateNode;if(r=r.tag,r!==5&&r!==26&&r!==27||l===null||(r=ks(e,a),r!=null&&o.unshift(ws(e,r,l)),r=ks(e,t),r!=null&&o.push(ws(e,r,l))),e.tag===3)return o;e=e.return}return[]}function FI(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function Mk(e,t,a,o,r){for(var l=t._reactName,n=[];a!==null&&a!==o;){var s=a,u=s.alternate,i=s.stateNode;if(s=s.tag,u!==null&&u===o)break;s!==5&&s!==26&&s!==27||i===null||(u=i,r?(i=ks(a,l),i!=null&&n.unshift(ws(a,i,u))):r||(i=ks(a,l),i!=null&&n.push(ws(a,i,u)))),a=a.return}n.length!==0&&e.push({event:t,listeners:n})}var GI=/\r\n?/g,VI=/\u0000|\uFFFD/g;function Ok(e){return(typeof e=="string"?e:""+e).replace(GI,`
`).replace(VI,"")}function Lb(e,t){return t=Ok(t),Ok(e)===t}function Le(e,t,a,o,r,l){switch(a){case"children":typeof o=="string"?t==="body"||t==="textarea"&&o===""||Ql(e,o):(typeof o=="number"||typeof o=="bigint")&&t!=="body"&&Ql(e,""+o);break;case"className":Xu(e,"class",o);break;case"tabIndex":Xu(e,"tabindex",o);break;case"dir":case"role":case"viewBox":case"width":case"height":Xu(e,a,o);break;case"style":by(e,o,l);break;case"data":if(t!=="object"){Xu(e,"data",o);break}case"src":case"href":if(o===""&&(t!=="a"||a!=="href")){e.removeAttribute(a);break}if(o==null||typeof o=="function"||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=si(""+o),e.setAttribute(a,o);break;case"action":case"formAction":if(typeof o=="function"){e.setAttribute(a,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof l=="function"&&(a==="formAction"?(t!=="input"&&Le(e,t,"name",r.name,r,null),Le(e,t,"formEncType",r.formEncType,r,null),Le(e,t,"formMethod",r.formMethod,r,null),Le(e,t,"formTarget",r.formTarget,r,null)):(Le(e,t,"encType",r.encType,r,null),Le(e,t,"method",r.method,r,null),Le(e,t,"target",r.target,r,null)));if(o==null||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=si(""+o),e.setAttribute(a,o);break;case"onClick":o!=null&&(e.onclick=ko);break;case"onScroll":o!=null&&ue("scroll",e);break;case"onScrollEnd":o!=null&&ue("scrollend",e);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(T(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(T(60));e.innerHTML=a}}break;case"multiple":e.multiple=o&&typeof o!="function"&&typeof o!="symbol";break;case"muted":e.muted=o&&typeof o!="function"&&typeof o!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(o==null||typeof o=="function"||typeof o=="boolean"||typeof o=="symbol"){e.removeAttribute("xlink:href");break}a=si(""+o),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",a);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""+o):e.removeAttribute(a);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":o&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""):e.removeAttribute(a);break;case"capture":case"download":o===!0?e.setAttribute(a,""):o!==!1&&o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,o):e.removeAttribute(a);break;case"cols":case"rows":case"size":case"span":o!=null&&typeof o!="function"&&typeof o!="symbol"&&!isNaN(o)&&1<=o?e.setAttribute(a,o):e.removeAttribute(a);break;case"rowSpan":case"start":o==null||typeof o=="function"||typeof o=="symbol"||isNaN(o)?e.removeAttribute(a):e.setAttribute(a,o);break;case"popover":ue("beforetoggle",e),ue("toggle",e),ni(e,"popover",o);break;case"xlinkActuate":uo(e,"http://www.w3.org/1999/xlink","xlink:actuate",o);break;case"xlinkArcrole":uo(e,"http://www.w3.org/1999/xlink","xlink:arcrole",o);break;case"xlinkRole":uo(e,"http://www.w3.org/1999/xlink","xlink:role",o);break;case"xlinkShow":uo(e,"http://www.w3.org/1999/xlink","xlink:show",o);break;case"xlinkTitle":uo(e,"http://www.w3.org/1999/xlink","xlink:title",o);break;case"xlinkType":uo(e,"http://www.w3.org/1999/xlink","xlink:type",o);break;case"xmlBase":uo(e,"http://www.w3.org/XML/1998/namespace","xml:base",o);break;case"xmlLang":uo(e,"http://www.w3.org/XML/1998/namespace","xml:lang",o);break;case"xmlSpace":uo(e,"http://www.w3.org/XML/1998/namespace","xml:space",o);break;case"is":ni(e,"is",o);break;case"innerText":case"textContent":break;default:(!(2<a.length)||a[0]!=="o"&&a[0]!=="O"||a[1]!=="n"&&a[1]!=="N")&&(a=bC.get(a)||a,ni(e,a,o))}}function Kf(e,t,a,o,r,l){switch(a){case"style":by(e,o,l);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(T(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(T(60));e.innerHTML=a}}break;case"children":typeof o=="string"?Ql(e,o):(typeof o=="number"||typeof o=="bigint")&&Ql(e,""+o);break;case"onScroll":o!=null&&ue("scroll",e);break;case"onScrollEnd":o!=null&&ue("scrollend",e);break;case"onClick":o!=null&&(e.onclick=ko);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!py.hasOwnProperty(a))e:{if(a[0]==="o"&&a[1]==="n"&&(r=a.endsWith("Capture"),t=a.slice(2,r?a.length-7:void 0),l=e[ea]||null,l=l!=null?l[a]:null,typeof l=="function"&&e.removeEventListener(t,l,r),typeof o=="function")){typeof l!="function"&&l!==null&&(a in e?e[a]=null:e.hasAttribute(a)&&e.removeAttribute(a)),e.addEventListener(t,o,r);break e}a in e?e[a]=o:o===!0?e.setAttribute(a,""):ni(e,a,o)}}}function Mt(e,t,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":ue("error",e),ue("load",e);var o=!1,r=!1,l;for(l in a)if(a.hasOwnProperty(l)){var n=a[l];if(n!=null)switch(l){case"src":o=!0;break;case"srcSet":r=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(T(137,t));default:Le(e,t,l,n,a,null)}}r&&Le(e,t,"srcSet",a.srcSet,a,null),o&&Le(e,t,"src",a.src,a,null);return;case"input":ue("invalid",e);var s=l=n=r=null,u=null,i=null;for(o in a)if(a.hasOwnProperty(o)){var d=a[o];if(d!=null)switch(o){case"name":r=d;break;case"type":n=d;break;case"checked":u=d;break;case"defaultChecked":i=d;break;case"value":l=d;break;case"defaultValue":s=d;break;case"children":case"dangerouslySetInnerHTML":if(d!=null)throw Error(T(137,t));break;default:Le(e,t,o,d,a,null)}}ky(e,l,s,u,i,n,r,!1);return;case"select":ue("invalid",e),o=n=l=null;for(r in a)if(a.hasOwnProperty(r)&&(s=a[r],s!=null))switch(r){case"value":l=s;break;case"defaultValue":n=s;break;case"multiple":o=s;default:Le(e,t,r,s,a,null)}t=l,a=n,e.multiple=!!o,t!=null?zl(e,!!o,t,!1):a!=null&&zl(e,!!o,a,!0);return;case"textarea":ue("invalid",e),l=r=o=null;for(n in a)if(a.hasOwnProperty(n)&&(s=a[n],s!=null))switch(n){case"value":o=s;break;case"defaultValue":r=s;break;case"children":l=s;break;case"dangerouslySetInnerHTML":if(s!=null)throw Error(T(91));break;default:Le(e,t,n,s,a,null)}vy(e,o,r,l);return;case"option":for(u in a)if(a.hasOwnProperty(u)&&(o=a[u],o!=null))switch(u){case"selected":e.selected=o&&typeof o!="function"&&typeof o!="symbol";break;default:Le(e,t,u,o,a,null)}return;case"dialog":ue("beforetoggle",e),ue("toggle",e),ue("cancel",e),ue("close",e);break;case"iframe":case"object":ue("load",e);break;case"video":case"audio":for(o=0;o<Is.length;o++)ue(Is[o],e);break;case"image":ue("error",e),ue("load",e);break;case"details":ue("toggle",e);break;case"embed":case"source":case"link":ue("error",e),ue("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(i in a)if(a.hasOwnProperty(i)&&(o=a[i],o!=null))switch(i){case"children":case"dangerouslySetInnerHTML":throw Error(T(137,t));default:Le(e,t,i,o,a,null)}return;default:if(fm(t)){for(d in a)a.hasOwnProperty(d)&&(o=a[d],o!==void 0&&Kf(e,t,d,o,a,void 0));return}}for(s in a)a.hasOwnProperty(s)&&(o=a[s],o!=null&&Le(e,t,s,o,a,null))}function jI(e,t,a,o){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var r=null,l=null,n=null,s=null,u=null,i=null,d=null;for(h in a){var m=a[h];if(a.hasOwnProperty(h)&&m!=null)switch(h){case"checked":break;case"value":break;case"defaultValue":u=m;default:o.hasOwnProperty(h)||Le(e,t,h,null,o,m)}}for(var f in o){var h=o[f];if(m=a[f],o.hasOwnProperty(f)&&(h!=null||m!=null))switch(f){case"type":l=h;break;case"name":r=h;break;case"checked":i=h;break;case"defaultChecked":d=h;break;case"value":n=h;break;case"defaultValue":s=h;break;case"children":case"dangerouslySetInnerHTML":if(h!=null)throw Error(T(137,t));break;default:h!==m&&Le(e,t,f,h,o,m)}}xf(e,n,s,u,i,d,l,r);return;case"select":h=n=s=f=null;for(l in a)if(u=a[l],a.hasOwnProperty(l)&&u!=null)switch(l){case"value":break;case"multiple":h=u;default:o.hasOwnProperty(l)||Le(e,t,l,null,o,u)}for(r in o)if(l=o[r],u=a[r],o.hasOwnProperty(r)&&(l!=null||u!=null))switch(r){case"value":f=l;break;case"defaultValue":s=l;break;case"multiple":n=l;default:l!==u&&Le(e,t,r,l,o,u)}t=s,a=n,o=h,f!=null?zl(e,!!a,f,!1):!!o!=!!a&&(t!=null?zl(e,!!a,t,!0):zl(e,!!a,a?[]:"",!1));return;case"textarea":h=f=null;for(s in a)if(r=a[s],a.hasOwnProperty(s)&&r!=null&&!o.hasOwnProperty(s))switch(s){case"value":break;case"children":break;default:Le(e,t,s,null,o,r)}for(n in o)if(r=o[n],l=a[n],o.hasOwnProperty(n)&&(r!=null||l!=null))switch(n){case"value":f=r;break;case"defaultValue":h=r;break;case"children":break;case"dangerouslySetInnerHTML":if(r!=null)throw Error(T(91));break;default:r!==l&&Le(e,t,n,r,o,l)}yy(e,f,h);return;case"option":for(var L in a)if(f=a[L],a.hasOwnProperty(L)&&f!=null&&!o.hasOwnProperty(L))switch(L){case"selected":e.selected=!1;break;default:Le(e,t,L,null,o,f)}for(u in o)if(f=o[u],h=a[u],o.hasOwnProperty(u)&&f!==h&&(f!=null||h!=null))switch(u){case"selected":e.selected=f&&typeof f!="function"&&typeof f!="symbol";break;default:Le(e,t,u,f,o,h)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var y in a)f=a[y],a.hasOwnProperty(y)&&f!=null&&!o.hasOwnProperty(y)&&Le(e,t,y,null,o,f);for(i in o)if(f=o[i],h=a[i],o.hasOwnProperty(i)&&f!==h&&(f!=null||h!=null))switch(i){case"children":case"dangerouslySetInnerHTML":if(f!=null)throw Error(T(137,t));break;default:Le(e,t,i,f,o,h)}return;default:if(fm(t)){for(var S in a)f=a[S],a.hasOwnProperty(S)&&f!==void 0&&!o.hasOwnProperty(S)&&Kf(e,t,S,void 0,o,f);for(d in o)f=o[d],h=a[d],!o.hasOwnProperty(d)||f===h||f===void 0&&h===void 0||Kf(e,t,d,f,o,h);return}}for(var c in a)f=a[c],a.hasOwnProperty(c)&&f!=null&&!o.hasOwnProperty(c)&&Le(e,t,c,null,o,f);for(m in o)f=o[m],h=a[m],!o.hasOwnProperty(m)||f===h||f==null&&h==null||Le(e,t,m,f,o,h)}function Bk(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function XI(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,a=performance.getEntriesByType("resource"),o=0;o<a.length;o++){var r=a[o],l=r.transferSize,n=r.initiatorType,s=r.duration;if(l&&s&&Bk(n)){for(n=0,s=r.responseEnd,o+=1;o<a.length;o++){var u=a[o],i=u.startTime;if(i>s)break;var d=u.transferSize,m=u.initiatorType;d&&Bk(m)&&(u=u.responseEnd,n+=d*(u<s?1:(s-i)/(u-i)))}if(--o,t+=8*(l+n)/(r.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var Zf=null,Jf=null;function Vi(e){return e.nodeType===9?e:e.ownerDocument}function Pk(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Cb(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function $f(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var uf=null;function QI(){var e=window.event;return e&&e.type==="popstate"?e===uf?!1:(uf=e,!0):(uf=null,!1)}var Ib=typeof setTimeout=="function"?setTimeout:void 0,WI=typeof clearTimeout=="function"?clearTimeout:void 0,Nk=typeof Promise=="function"?Promise:void 0,YI=typeof queueMicrotask=="function"?queueMicrotask:typeof Nk<"u"?function(e){return Nk.resolve(null).then(e).catch(KI)}:Ib;function KI(e){setTimeout(function(){throw e})}function nr(e){return e==="head"}function Uk(e,t){var a=t,o=0;do{var r=a.nextSibling;if(e.removeChild(a),r&&r.nodeType===8)if(a=r.data,a==="/$"||a==="/&"){if(o===0){e.removeChild(r),tn(t);return}o--}else if(a==="$"||a==="$?"||a==="$~"||a==="$!"||a==="&")o++;else if(a==="html")hs(e.ownerDocument.documentElement);else if(a==="head"){a=e.ownerDocument.head,hs(a);for(var l=a.firstChild;l;){var n=l.nextSibling,s=l.nodeName;l[Bs]||s==="SCRIPT"||s==="STYLE"||s==="LINK"&&l.rel.toLowerCase()==="stylesheet"||a.removeChild(l),l=n}}else a==="body"&&hs(e.ownerDocument.body);a=r}while(a);tn(t)}function qk(e,t){var a=e;e=0;do{var o=a.nextSibling;if(a.nodeType===1?t?(a._stashedDisplay=a.style.display,a.style.display="none"):(a.style.display=a._stashedDisplay||"",a.getAttribute("style")===""&&a.removeAttribute("style")):a.nodeType===3&&(t?(a._stashedText=a.nodeValue,a.nodeValue=""):a.nodeValue=a._stashedText||""),o&&o.nodeType===8)if(a=o.data,a==="/$"){if(e===0)break;e--}else a!=="$"&&a!=="$?"&&a!=="$~"&&a!=="$!"||e++;a=o}while(a)}function em(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var a=t;switch(t=t.nextSibling,a.nodeName){case"HTML":case"HEAD":case"BODY":em(a),dm(a);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(a.rel.toLowerCase()==="stylesheet")continue}e.removeChild(a)}}function ZI(e,t,a,o){for(;e.nodeType===1;){var r=a;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!o&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(o){if(!e[Bs])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(l=e.getAttribute("rel"),l==="stylesheet"&&e.hasAttribute("data-precedence"))break;if(l!==r.rel||e.getAttribute("href")!==(r.href==null||r.href===""?null:r.href)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin)||e.getAttribute("title")!==(r.title==null?null:r.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(l=e.getAttribute("src"),(l!==(r.src==null?null:r.src)||e.getAttribute("type")!==(r.type==null?null:r.type)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin))&&l&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var l=r.name==null?null:""+r.name;if(r.type==="hidden"&&e.getAttribute("name")===l)return e}else return e;if(e=Aa(e.nextSibling),e===null)break}return null}function JI(e,t,a){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!a||(e=Aa(e.nextSibling),e===null))return null;return e}function wb(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Aa(e.nextSibling),e===null))return null;return e}function tm(e){return e.data==="$?"||e.data==="$~"}function am(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function $I(e,t){var a=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||a.readyState!=="loading")t();else{var o=function(){t(),a.removeEventListener("DOMContentLoaded",o)};a.addEventListener("DOMContentLoaded",o),e._reactRetry=o}}function Aa(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var om=null;function zk(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="/$"||a==="/&"){if(t===0)return Aa(e.nextSibling);t--}else a!=="$"&&a!=="$!"&&a!=="$?"&&a!=="$~"&&a!=="&"||t++}e=e.nextSibling}return null}function _k(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="$"||a==="$!"||a==="$?"||a==="$~"||a==="&"){if(t===0)return e;t--}else a!=="/$"&&a!=="/&"||t++}e=e.previousSibling}return null}function Rb(e,t,a){switch(t=Vi(a),e){case"html":if(e=t.documentElement,!e)throw Error(T(452));return e;case"head":if(e=t.head,!e)throw Error(T(453));return e;case"body":if(e=t.body,!e)throw Error(T(454));return e;default:throw Error(T(451))}}function hs(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);dm(e)}var Ta=new Map,Hk=new Set;function ji(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var Ro=ye.d;ye.d={f:ew,r:tw,D:aw,C:ow,L:rw,m:lw,X:sw,S:nw,M:uw};function ew(){var e=Ro.f(),t=uc();return e||t}function tw(e){var t=on(e);t!==null&&t.tag===5&&t.type==="form"?bv(t):Ro.r(e)}var sn=typeof document>"u"?null:document;function Ab(e,t,a){var o=sn;if(o&&typeof t=="string"&&t){var r=Ca(t);r='link[rel="'+e+'"][href="'+r+'"]',typeof a=="string"&&(r+='[crossorigin="'+a+'"]'),Hk.has(r)||(Hk.add(r),e={rel:e,crossOrigin:a,href:t},o.querySelector(r)===null&&(t=o.createElement("link"),Mt(t,"link",e),It(t),o.head.appendChild(t)))}}function aw(e){Ro.D(e),Ab("dns-prefetch",e,null)}function ow(e,t){Ro.C(e,t),Ab("preconnect",e,t)}function rw(e,t,a){Ro.L(e,t,a);var o=sn;if(o&&e&&t){var r='link[rel="preload"][as="'+Ca(t)+'"]';t==="image"&&a&&a.imageSrcSet?(r+='[imagesrcset="'+Ca(a.imageSrcSet)+'"]',typeof a.imageSizes=="string"&&(r+='[imagesizes="'+Ca(a.imageSizes)+'"]')):r+='[href="'+Ca(e)+'"]';var l=r;switch(t){case"style":l=en(e);break;case"script":l=un(e)}Ta.has(l)||(e=Ue({rel:"preload",href:t==="image"&&a&&a.imageSrcSet?void 0:e,as:t},a),Ta.set(l,e),o.querySelector(r)!==null||t==="style"&&o.querySelector(_s(l))||t==="script"&&o.querySelector(Hs(l))||(t=o.createElement("link"),Mt(t,"link",e),It(t),o.head.appendChild(t)))}}function lw(e,t){Ro.m(e,t);var a=sn;if(a&&e){var o=t&&typeof t.as=="string"?t.as:"script",r='link[rel="modulepreload"][as="'+Ca(o)+'"][href="'+Ca(e)+'"]',l=r;switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":l=un(e)}if(!Ta.has(l)&&(e=Ue({rel:"modulepreload",href:e},t),Ta.set(l,e),a.querySelector(r)===null)){switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(a.querySelector(Hs(l)))return}o=a.createElement("link"),Mt(o,"link",e),It(o),a.head.appendChild(o)}}}function nw(e,t,a){Ro.S(e,t,a);var o=sn;if(o&&e){var r=ql(o).hoistableStyles,l=en(e);t=t||"default";var n=r.get(l);if(!n){var s={loading:0,preload:null};if(n=o.querySelector(_s(l)))s.loading=5;else{e=Ue({rel:"stylesheet",href:e,"data-precedence":t},a),(a=Ta.get(l))&&Km(e,a);var u=n=o.createElement("link");It(u),Mt(u,"link",e),u._p=new Promise(function(i,d){u.onload=i,u.onerror=d}),u.addEventListener("load",function(){s.loading|=1}),u.addEventListener("error",function(){s.loading|=2}),s.loading|=4,ki(n,t,o)}n={type:"stylesheet",instance:n,count:1,state:s},r.set(l,n)}}}function sw(e,t){Ro.X(e,t);var a=sn;if(a&&e){var o=ql(a).hoistableScripts,r=un(e),l=o.get(r);l||(l=a.querySelector(Hs(r)),l||(e=Ue({src:e,async:!0},t),(t=Ta.get(r))&&Zm(e,t),l=a.createElement("script"),It(l),Mt(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function uw(e,t){Ro.M(e,t);var a=sn;if(a&&e){var o=ql(a).hoistableScripts,r=un(e),l=o.get(r);l||(l=a.querySelector(Hs(r)),l||(e=Ue({src:e,async:!0,type:"module"},t),(t=Ta.get(r))&&Zm(e,t),l=a.createElement("script"),It(l),Mt(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function Fk(e,t,a,o){var r=(r=Xo.current)?ji(r):null;if(!r)throw Error(T(446));switch(e){case"meta":case"title":return null;case"style":return typeof a.precedence=="string"&&typeof a.href=="string"?(t=en(a.href),a=ql(r).hoistableStyles,o=a.get(t),o||(o={type:"style",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};case"link":if(a.rel==="stylesheet"&&typeof a.href=="string"&&typeof a.precedence=="string"){e=en(a.href);var l=ql(r).hoistableStyles,n=l.get(e);if(n||(r=r.ownerDocument||r,n={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},l.set(e,n),(l=r.querySelector(_s(e)))&&!l._p&&(n.instance=l,n.state.loading=5),Ta.has(e)||(a={rel:"preload",as:"style",href:a.href,crossOrigin:a.crossOrigin,integrity:a.integrity,media:a.media,hrefLang:a.hrefLang,referrerPolicy:a.referrerPolicy},Ta.set(e,a),l||iw(r,e,a,n.state))),t&&o===null)throw Error(T(528,""));return n}if(t&&o!==null)throw Error(T(529,""));return null;case"script":return t=a.async,a=a.src,typeof a=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=un(a),a=ql(r).hoistableScripts,o=a.get(t),o||(o={type:"script",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};default:throw Error(T(444,e))}}function en(e){return'href="'+Ca(e)+'"'}function _s(e){return'link[rel="stylesheet"]['+e+"]"}function Tb(e){return Ue({},e,{"data-precedence":e.precedence,precedence:null})}function iw(e,t,a,o){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?o.loading=1:(t=e.createElement("link"),o.preload=t,t.addEventListener("load",function(){return o.loading|=1}),t.addEventListener("error",function(){return o.loading|=2}),Mt(t,"link",a),It(t),e.head.appendChild(t))}function un(e){return'[src="'+Ca(e)+'"]'}function Hs(e){return"script[async]"+e}function Gk(e,t,a){if(t.count++,t.instance===null)switch(t.type){case"style":var o=e.querySelector('style[data-href~="'+Ca(a.href)+'"]');if(o)return t.instance=o,It(o),o;var r=Ue({},a,{"data-href":a.href,"data-precedence":a.precedence,href:null,precedence:null});return o=(e.ownerDocument||e).createElement("style"),It(o),Mt(o,"style",r),ki(o,a.precedence,e),t.instance=o;case"stylesheet":r=en(a.href);var l=e.querySelector(_s(r));if(l)return t.state.loading|=4,t.instance=l,It(l),l;o=Tb(a),(r=Ta.get(r))&&Km(o,r),l=(e.ownerDocument||e).createElement("link"),It(l);var n=l;return n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Mt(l,"link",o),t.state.loading|=4,ki(l,a.precedence,e),t.instance=l;case"script":return l=un(a.src),(r=e.querySelector(Hs(l)))?(t.instance=r,It(r),r):(o=a,(r=Ta.get(l))&&(o=Ue({},a),Zm(o,r)),e=e.ownerDocument||e,r=e.createElement("script"),It(r),Mt(r,"link",o),e.head.appendChild(r),t.instance=r);case"void":return null;default:throw Error(T(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(o=t.instance,t.state.loading|=4,ki(o,a.precedence,e));return t.instance}function ki(e,t,a){for(var o=a.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),r=o.length?o[o.length-1]:null,l=r,n=0;n<o.length;n++){var s=o[n];if(s.dataset.precedence===t)l=s;else if(l!==r)break}l?l.parentNode.insertBefore(e,l.nextSibling):(t=a.nodeType===9?a.head:a,t.insertBefore(e,t.firstChild))}function Km(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function Zm(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var yi=null;function Vk(e,t,a){if(yi===null){var o=new Map,r=yi=new Map;r.set(a,o)}else r=yi,o=r.get(a),o||(o=new Map,r.set(a,o));if(o.has(e))return o;for(o.set(e,null),a=a.getElementsByTagName(e),r=0;r<a.length;r++){var l=a[r];if(!(l[Bs]||l[Tt]||e==="link"&&l.getAttribute("rel")==="stylesheet")&&l.namespaceURI!=="http://www.w3.org/2000/svg"){var n=l.getAttribute(t)||"";n=e+n;var s=o.get(n);s?s.push(l):o.set(n,[l])}}return o}function jk(e,t,a){e=e.ownerDocument||e,e.head.insertBefore(a,t==="title"?e.querySelector("head > title"):null)}function cw(e,t,a){if(a===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function Eb(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function dw(e,t,a,o){if(a.type==="stylesheet"&&(typeof o.media!="string"||matchMedia(o.media).matches!==!1)&&(a.state.loading&4)===0){if(a.instance===null){var r=en(o.href),l=t.querySelector(_s(r));if(l){t=l._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Xi.bind(e),t.then(e,e)),a.state.loading|=4,a.instance=l,It(l);return}l=t.ownerDocument||t,o=Tb(o),(r=Ta.get(r))&&Km(o,r),l=l.createElement("link"),It(l);var n=l;n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Mt(l,"link",o),a.instance=l}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(a,t),(t=a.state.preload)&&(a.state.loading&3)===0&&(e.count++,a=Xi.bind(e),t.addEventListener("load",a),t.addEventListener("error",a))}}var cf=0;function fw(e,t){return e.stylesheets&&e.count===0&&vi(e,e.stylesheets),0<e.count||0<e.imgCount?function(a){var o=setTimeout(function(){if(e.stylesheets&&vi(e,e.stylesheets),e.unsuspend){var l=e.unsuspend;e.unsuspend=null,l()}},6e4+t);0<e.imgBytes&&cf===0&&(cf=62500*XI());var r=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&vi(e,e.stylesheets),e.unsuspend)){var l=e.unsuspend;e.unsuspend=null,l()}},(e.imgBytes>cf?50:800)+t);return e.unsuspend=a,function(){e.unsuspend=null,clearTimeout(o),clearTimeout(r)}}:null}function Xi(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)vi(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Qi=null;function vi(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Qi=new Map,t.forEach(mw,e),Qi=null,Xi.call(e))}function mw(e,t){if(!(t.state.loading&4)){var a=Qi.get(e);if(a)var o=a.get(null);else{a=new Map,Qi.set(e,a);for(var r=e.querySelectorAll("link[data-precedence],style[data-precedence]"),l=0;l<r.length;l++){var n=r[l];(n.nodeName==="LINK"||n.getAttribute("media")!=="not all")&&(a.set(n.dataset.precedence,n),o=n)}o&&a.set(null,o)}r=t.instance,n=r.getAttribute("data-precedence"),l=a.get(n)||o,l===o&&a.set(null,r),a.set(n,r),this.count++,o=Xi.bind(this),r.addEventListener("load",o),r.addEventListener("error",o),l?l.parentNode.insertBefore(r,l.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(r,e.firstChild)),t.state.loading|=4}}var Rs={$$typeof:go,Provider:null,Consumer:null,_currentValue:Mr,_currentValue2:Mr,_threadCount:0};function pw(e,t,a,o,r,l,n,s,u){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=Pd(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=Pd(0),this.hiddenUpdates=Pd(null),this.identifierPrefix=o,this.onUncaughtError=r,this.onCaughtError=l,this.onRecoverableError=n,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=u,this.incompleteTransitions=new Map}function Db(e,t,a,o,r,l,n,s,u,i,d,m){return e=new pw(e,t,a,n,u,i,d,m,s),t=1,l===!0&&(t|=24),l=ia(3,null,null,t),e.current=l,l.stateNode=e,t=Lm(),t.refCount++,e.pooledCache=t,t.refCount++,l.memoizedState={element:o,isDehydrated:a,cache:t},wm(l),e}function Mb(e){return e?(e=Bl,e):Bl}function Ob(e,t,a,o,r,l){r=Mb(r),o.context===null?o.context=r:o.pendingContext=r,o=Wo(t),o.payload={element:a},l=l===void 0?null:l,l!==null&&(o.callback=l),a=Yo(e,o,t),a!==null&&($t(a,e,t),ss(a,e,t))}function Xk(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var a=e.retryLane;e.retryLane=a!==0&&a<t?a:t}}function Jm(e,t){Xk(e,t),(e=e.alternate)&&Xk(e,t)}function Bb(e){if(e.tag===13||e.tag===31){var t=jr(e,67108864);t!==null&&$t(t,e,67108864),Jm(e,67108864)}}function Qk(e){if(e.tag===13||e.tag===31){var t=pa();t=im(t);var a=jr(e,t);a!==null&&$t(a,e,t),Jm(e,t)}}var Wi=!0;function hw(e,t,a,o){var r=Z.T;Z.T=null;var l=ye.p;try{ye.p=2,$m(e,t,a,o)}finally{ye.p=l,Z.T=r}}function gw(e,t,a,o){var r=Z.T;Z.T=null;var l=ye.p;try{ye.p=8,$m(e,t,a,o)}finally{ye.p=l,Z.T=r}}function $m(e,t,a,o){if(Wi){var r=rm(o);if(r===null)sf(e,t,o,Yi,a),Wk(e,o);else if(yw(r,e,t,a,o))o.stopPropagation();else if(Wk(e,o),t&4&&-1<kw.indexOf(e)){for(;r!==null;){var l=on(r);if(l!==null)switch(l.tag){case 3:if(l=l.stateNode,l.current.memoizedState.isDehydrated){var n=Tr(l.pendingLanes);if(n!==0){var s=l;for(s.pendingLanes|=2,s.entangledLanes|=2;n;){var u=1<<31-ma(n);s.entanglements[1]|=u,n&=~u}to(l),(ke&6)===0&&(qi=da()+500,zs(0,!1))}}break;case 31:case 13:s=jr(l,2),s!==null&&$t(s,l,2),uc(),Jm(l,2)}if(l=rm(o),l===null&&sf(e,t,o,Yi,a),l===r)break;r=l}r!==null&&o.stopPropagation()}else sf(e,t,o,null,a)}}function rm(e){return e=mm(e),ep(e)}var Yi=null;function ep(e){if(Yi=null,e=Al(e),e!==null){var t=Es(e);if(t===null)e=null;else{var a=t.tag;if(a===13){if(e=ey(t),e!==null)return e;e=null}else if(a===31){if(e=ty(t),e!==null)return e;e=null}else if(a===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Yi=e,null}function Pb(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(rC()){case ly:return 2;case ny:return 8;case Ci:case lC:return 32;case sy:return 268435456;default:return 32}default:return 32}}var lm=!1,Jo=null,$o=null,er=null,As=new Map,Ts=new Map,_o=[],kw="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function Wk(e,t){switch(e){case"focusin":case"focusout":Jo=null;break;case"dragenter":case"dragleave":$o=null;break;case"mouseover":case"mouseout":er=null;break;case"pointerover":case"pointerout":As.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":Ts.delete(t.pointerId)}}function Kn(e,t,a,o,r,l){return e===null||e.nativeEvent!==l?(e={blockedOn:t,domEventName:a,eventSystemFlags:o,nativeEvent:l,targetContainers:[r]},t!==null&&(t=on(t),t!==null&&Bb(t)),e):(e.eventSystemFlags|=o,t=e.targetContainers,r!==null&&t.indexOf(r)===-1&&t.push(r),e)}function yw(e,t,a,o,r){switch(t){case"focusin":return Jo=Kn(Jo,e,t,a,o,r),!0;case"dragenter":return $o=Kn($o,e,t,a,o,r),!0;case"mouseover":return er=Kn(er,e,t,a,o,r),!0;case"pointerover":var l=r.pointerId;return As.set(l,Kn(As.get(l)||null,e,t,a,o,r)),!0;case"gotpointercapture":return l=r.pointerId,Ts.set(l,Kn(Ts.get(l)||null,e,t,a,o,r)),!0}return!1}function Nb(e){var t=Al(e.target);if(t!==null){var a=Es(t);if(a!==null){if(t=a.tag,t===13){if(t=ey(a),t!==null){e.blockedOn=t,Dg(e.priority,function(){Qk(a)});return}}else if(t===31){if(t=ty(a),t!==null){e.blockedOn=t,Dg(e.priority,function(){Qk(a)});return}}else if(t===3&&a.stateNode.current.memoizedState.isDehydrated){e.blockedOn=a.tag===3?a.stateNode.containerInfo:null;return}}}e.blockedOn=null}function bi(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var a=rm(e.nativeEvent);if(a===null){a=e.nativeEvent;var o=new a.constructor(a.type,a);Lf=o,a.target.dispatchEvent(o),Lf=null}else return t=on(a),t!==null&&Bb(t),e.blockedOn=a,!1;t.shift()}return!0}function Yk(e,t,a){bi(e)&&a.delete(t)}function vw(){lm=!1,Jo!==null&&bi(Jo)&&(Jo=null),$o!==null&&bi($o)&&($o=null),er!==null&&bi(er)&&(er=null),As.forEach(Yk),Ts.forEach(Yk)}function ri(e,t){e.blockedOn===t&&(e.blockedOn=null,lm||(lm=!0,gt.unstable_scheduleCallback(gt.unstable_NormalPriority,vw)))}var li=null;function Kk(e){li!==e&&(li=e,gt.unstable_scheduleCallback(gt.unstable_NormalPriority,function(){li===e&&(li=null);for(var t=0;t<e.length;t+=3){var a=e[t],o=e[t+1],r=e[t+2];if(typeof o!="function"){if(ep(o||a)===null)continue;break}var l=on(a);l!==null&&(e.splice(t,3),t-=3,zf(l,{pending:!0,data:r,method:a.method,action:o},o,r))}}))}function tn(e){function t(u){return ri(u,e)}Jo!==null&&ri(Jo,e),$o!==null&&ri($o,e),er!==null&&ri(er,e),As.forEach(t),Ts.forEach(t);for(var a=0;a<_o.length;a++){var o=_o[a];o.blockedOn===e&&(o.blockedOn=null)}for(;0<_o.length&&(a=_o[0],a.blockedOn===null);)Nb(a),a.blockedOn===null&&_o.shift();if(a=(e.ownerDocument||e).$$reactFormReplay,a!=null)for(o=0;o<a.length;o+=3){var r=a[o],l=a[o+1],n=r[ea]||null;if(typeof l=="function")n||Kk(a);else if(n){var s=null;if(l&&l.hasAttribute("formAction")){if(r=l,n=l[ea]||null)s=n.formAction;else if(ep(r)!==null)continue}else s=n.action;typeof s=="function"?a[o+1]=s:(a.splice(o,3),o-=3),Kk(a)}}}function Ub(){function e(l){l.canIntercept&&l.info==="react-transition"&&l.intercept({handler:function(){return new Promise(function(n){return r=n})},focusReset:"manual",scroll:"manual"})}function t(){r!==null&&(r(),r=null),o||setTimeout(a,20)}function a(){if(!o&&!navigation.transition){var l=navigation.currentEntry;l&&l.url!=null&&navigation.navigate(l.url,{state:l.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var o=!1,r=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(a,100),function(){o=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),r!==null&&(r(),r=null)}}}function tp(e){this._internalRoot=e}dc.prototype.render=tp.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(T(409));var a=t.current,o=pa();Ob(a,o,e,t,null,null)};dc.prototype.unmount=tp.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;Ob(e.current,2,null,e,null,null),uc(),t[an]=null}};function dc(e){this._internalRoot=e}dc.prototype.unstable_scheduleHydration=function(e){if(e){var t=fy();e={blockedOn:null,target:e,priority:t};for(var a=0;a<_o.length&&t!==0&&t<_o[a].priority;a++);_o.splice(a,0,e),a===0&&Nb(e)}};var Zk=Jk.version;if(Zk!=="19.2.4")throw Error(T(527,Zk,"19.2.4"));ye.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(T(188)):(e=Object.keys(e).join(","),Error(T(268,e)));return e=ZL(t),e=e!==null?ay(e):null,e=e===null?null:e.stateNode,e};var bw={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:Z,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Zn=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Zn.isDisabled&&Zn.supportsFiber))try{Ds=Zn.inject(bw),fa=Zn}catch{}var Zn;fc.createRoot=function(e,t){if(!$k(e))throw Error(T(299));var a=!1,o="",r=Av,l=Tv,n=Ev;return t!=null&&(t.unstable_strictMode===!0&&(a=!0),t.identifierPrefix!==void 0&&(o=t.identifierPrefix),t.onUncaughtError!==void 0&&(r=t.onUncaughtError),t.onCaughtError!==void 0&&(l=t.onCaughtError),t.onRecoverableError!==void 0&&(n=t.onRecoverableError)),t=Db(e,1,!1,null,null,a,o,null,r,l,n,Ub),e[an]=t.current,Ym(e),new tp(t)};fc.hydrateRoot=function(e,t,a){if(!$k(e))throw Error(T(299));var o=!1,r="",l=Av,n=Tv,s=Ev,u=null;return a!=null&&(a.unstable_strictMode===!0&&(o=!0),a.identifierPrefix!==void 0&&(r=a.identifierPrefix),a.onUncaughtError!==void 0&&(l=a.onUncaughtError),a.onCaughtError!==void 0&&(n=a.onCaughtError),a.onRecoverableError!==void 0&&(s=a.onRecoverableError),a.formState!==void 0&&(u=a.formState)),t=Db(e,1,!0,t,a??null,o,r,u,l,n,s,Ub),t.context=Mb(null),a=t.current,o=pa(),o=im(o),r=Wo(o),r.callback=null,Yo(a,r,o),a=o,t.current.lanes=a,Os(t,a),to(t),e[an]=t.current,Ym(e),new dc(t)};fc.version="19.2.4"});var Hb=Wa((yT,_b)=>{"use strict";function zb(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(zb)}catch(e){console.error(e)}}zb(),_b.exports=qb()});var Xb=Wa(hc=>{"use strict";var xw=Symbol.for("react.transitional.element"),Sw=Symbol.for("react.fragment");function jb(e,t,a){var o=null;if(a!==void 0&&(o=""+a),t.key!==void 0&&(o=""+t.key),"key"in t){a={};for(var r in t)r!=="key"&&(a[r]=t[r])}else a=t;return t=a.ref,{$$typeof:xw,type:e,key:o,ref:t!==void 0?t:null,props:a}}hc.Fragment=Sw;hc.jsx=jb;hc.jsxs=jb});var se=Wa((CT,Qb)=>{"use strict";Qb.exports=Xb()});var rt=M(ae(),1),iL=M(Hb(),1);var mc=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var pc=M(ae(),1),Fs=(0,pc.createContext)(null);function sr(){let e=(0,pc.useContext)(Fs);if(!e)throw new Error("\u672A\u53D6\u5F97\u706F\u5854\u76D8\u70B9\u8EAB\u4EFD");return e}var Fb=M(ae(),1),Gs=(0,Fb.createContext)(null);var ct=M(ae(),1);var Vb=M(ae(),1);function Gb(e,t){if(typeof e=="function")return e(t);e!=null&&(e.current=t)}function Qr(...e){return t=>{let a=!1,o=e.map(r=>{let l=Gb(r,t);return!a&&typeof l=="function"&&(a=!0),l});if(a)return()=>{for(let r=0;r<o.length;r++){let l=o[r];typeof l=="function"?l():Gb(e[r],null)}}}}function Ha(...e){return Vb.useCallback(Qr(...e),e)}var gc=M(se(),1),Lw=Symbol.for("react.lazy"),kc=ct[" use ".trim().toString()];function Cw(e){return typeof e=="object"&&e!==null&&"then"in e}function Wb(e){return e!=null&&typeof e=="object"&&"$$typeof"in e&&e.$$typeof===Lw&&"_payload"in e&&Cw(e._payload)}function Iw(e){let t=ww(e),a=ct.forwardRef((o,r)=>{let{children:l,...n}=o;Wb(l)&&typeof kc=="function"&&(l=kc(l._payload));let s=ct.Children.toArray(l),u=s.find(Aw);if(u){let i=u.props.children,d=s.map(m=>m===u?ct.Children.count(i)>1?ct.Children.only(null):ct.isValidElement(i)?i.props.children:null:m);return(0,gc.jsx)(t,{...n,ref:r,children:ct.isValidElement(i)?ct.cloneElement(i,void 0,d):null})}return(0,gc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}var yc=Iw("Slot");function ww(e){let t=ct.forwardRef((a,o)=>{let{children:r,...l}=a;if(Wb(r)&&typeof kc=="function"&&(r=kc(r._payload)),ct.isValidElement(r)){let n=Ew(r),s=Tw(l,r.props);return r.type!==ct.Fragment&&(s.ref=o?Qr(o,n):n),ct.cloneElement(r,s)}return ct.Children.count(r)>1?ct.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var Rw=Symbol("radix.slottable");function Aw(e){return ct.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===Rw}function Tw(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function Ew(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}function Yb(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=Yb(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Kb(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=Yb(e))&&(o&&(o+=" "),o+=t);return o}var Zb=e=>typeof e=="boolean"?`${e}`:e===0?"0":e,Jb=Kb,vc=(e,t)=>a=>{var o;if(t?.variants==null)return Jb(e,a?.class,a?.className);let{variants:r,defaultVariants:l}=t,n=Object.keys(r).map(i=>{let d=a?.[i],m=l?.[i];if(d===null)return null;let f=Zb(d)||Zb(m);return r[i][f]}),s=a&&Object.entries(a).reduce((i,d)=>{let[m,f]=d;return f===void 0||(i[m]=f),i},{}),u=t==null||(o=t.compoundVariants)===null||o===void 0?void 0:o.reduce((i,d)=>{let{class:m,className:f,...h}=d;return Object.entries(h).every(L=>{let[y,S]=L;return Array.isArray(S)?S.includes({...l,...s}[y]):{...l,...s}[y]===S})?[...i,m,f]:i},[]);return Jb(e,n,u,a?.class,a?.className)};function $b(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=$b(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function ex(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=$b(e))&&(o&&(o+=" "),o+=t);return o}var Dw=(e,t)=>{let a=new Array(e.length+t.length);for(let o=0;o<e.length;o++)a[o]=e[o];for(let o=0;o<t.length;o++)a[e.length+o]=t[o];return a},Mw=(e,t)=>({classGroupId:e,validator:t}),lx=(e=new Map,t=null,a)=>({nextPart:e,validators:t,classGroupId:a});var tx=[],Ow="arbitrary..",Bw=e=>{let t=Nw(e),{conflictingClassGroups:a,conflictingClassGroupModifiers:o}=e;return{getClassGroupId:n=>{if(n.startsWith("[")&&n.endsWith("]"))return Pw(n);let s=n.split("-"),u=s[0]===""&&s.length>1?1:0;return nx(s,u,t)},getConflictingClassGroupIds:(n,s)=>{if(s){let u=o[n],i=a[n];return u?i?Dw(i,u):u:i||tx}return a[n]||tx}}},nx=(e,t,a)=>{if(e.length-t===0)return a.classGroupId;let r=e[t],l=a.nextPart.get(r);if(l){let i=nx(e,t+1,l);if(i)return i}let n=a.validators;if(n===null)return;let s=t===0?e.join("-"):e.slice(t).join("-"),u=n.length;for(let i=0;i<u;i++){let d=n[i];if(d.validator(s))return d.classGroupId}},Pw=e=>e.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let t=e.slice(1,-1),a=t.indexOf(":"),o=t.slice(0,a);return o?Ow+o:void 0})(),Nw=e=>{let{theme:t,classGroups:a}=e;return Uw(a,t)},Uw=(e,t)=>{let a=lx();for(let o in e){let r=e[o];rp(r,a,o,t)}return a},rp=(e,t,a,o)=>{let r=e.length;for(let l=0;l<r;l++){let n=e[l];qw(n,t,a,o)}},qw=(e,t,a,o)=>{if(typeof e=="string"){zw(e,t,a);return}if(typeof e=="function"){_w(e,t,a,o);return}Hw(e,t,a,o)},zw=(e,t,a)=>{let o=e===""?t:sx(t,e);o.classGroupId=a},_w=(e,t,a,o)=>{if(Fw(e)){rp(e(o),t,a,o);return}t.validators===null&&(t.validators=[]),t.validators.push(Mw(a,e))},Hw=(e,t,a,o)=>{let r=Object.entries(e),l=r.length;for(let n=0;n<l;n++){let[s,u]=r[n];rp(u,sx(t,s),a,o)}},sx=(e,t)=>{let a=e,o=t.split("-"),r=o.length;for(let l=0;l<r;l++){let n=o[l],s=a.nextPart.get(n);s||(s=lx(),a.nextPart.set(n,s)),a=s}return a},Fw=e=>"isThemeGetter"in e&&e.isThemeGetter===!0,Gw=e=>{if(e<1)return{get:()=>{},set:()=>{}};let t=0,a=Object.create(null),o=Object.create(null),r=(l,n)=>{a[l]=n,t++,t>e&&(t=0,o=a,a=Object.create(null))};return{get(l){let n=a[l];if(n!==void 0)return n;if((n=o[l])!==void 0)return r(l,n),n},set(l,n){l in a?a[l]=n:r(l,n)}}};var Vw=[],ax=(e,t,a,o,r)=>({modifiers:e,hasImportantModifier:t,baseClassName:a,maybePostfixModifierPosition:o,isExternal:r}),jw=e=>{let{prefix:t,experimentalParseClassName:a}=e,o=r=>{let l=[],n=0,s=0,u=0,i,d=r.length;for(let y=0;y<d;y++){let S=r[y];if(n===0&&s===0){if(S===":"){l.push(r.slice(u,y)),u=y+1;continue}if(S==="/"){i=y;continue}}S==="["?n++:S==="]"?n--:S==="("?s++:S===")"&&s--}let m=l.length===0?r:r.slice(u),f=m,h=!1;m.endsWith("!")?(f=m.slice(0,-1),h=!0):m.startsWith("!")&&(f=m.slice(1),h=!0);let L=i&&i>u?i-u:void 0;return ax(l,h,f,L)};if(t){let r=t+":",l=o;o=n=>n.startsWith(r)?l(n.slice(r.length)):ax(Vw,!1,n,void 0,!0)}if(a){let r=o;o=l=>a({className:l,parseClassName:r})}return o},Xw=e=>{let t=new Map;return e.orderSensitiveModifiers.forEach((a,o)=>{t.set(a,1e6+o)}),a=>{let o=[],r=[];for(let l=0;l<a.length;l++){let n=a[l],s=n[0]==="[",u=t.has(n);s||u?(r.length>0&&(r.sort(),o.push(...r),r=[]),o.push(n)):r.push(n)}return r.length>0&&(r.sort(),o.push(...r)),o}},Qw=e=>({cache:Gw(e.cacheSize),parseClassName:jw(e),sortModifiers:Xw(e),...Bw(e)}),Ww=/\s+/,Yw=(e,t)=>{let{parseClassName:a,getClassGroupId:o,getConflictingClassGroupIds:r,sortModifiers:l}=t,n=[],s=e.trim().split(Ww),u="";for(let i=s.length-1;i>=0;i-=1){let d=s[i],{isExternal:m,modifiers:f,hasImportantModifier:h,baseClassName:L,maybePostfixModifierPosition:y}=a(d);if(m){u=d+(u.length>0?" "+u:u);continue}let S=!!y,c=o(S?L.substring(0,y):L);if(!c){if(!S){u=d+(u.length>0?" "+u:u);continue}if(c=o(L),!c){u=d+(u.length>0?" "+u:u);continue}S=!1}let p=f.length===0?"":f.length===1?f[0]:l(f).join(":"),g=h?p+"!":p,x=g+c;if(n.indexOf(x)>-1)continue;n.push(x);let k=r(c,S);for(let R=0;R<k.length;++R){let I=k[R];n.push(g+I)}u=d+(u.length>0?" "+u:u)}return u},Kw=(...e)=>{let t=0,a,o,r="";for(;t<e.length;)(a=e[t++])&&(o=ux(a))&&(r&&(r+=" "),r+=o);return r},ux=e=>{if(typeof e=="string")return e;let t,a="";for(let o=0;o<e.length;o++)e[o]&&(t=ux(e[o]))&&(a&&(a+=" "),a+=t);return a},Zw=(e,...t)=>{let a,o,r,l,n=u=>{let i=t.reduce((d,m)=>m(d),e());return a=Qw(i),o=a.cache.get,r=a.cache.set,l=s,s(u)},s=u=>{let i=o(u);if(i)return i;let d=Yw(u,a);return r(u,d),d};return l=n,(...u)=>l(Kw(...u))},Jw=[],kt=e=>{let t=a=>a[e]||Jw;return t.isThemeGetter=!0,t},ix=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,cx=/^\((?:(\w[\w-]*):)?(.+)\)$/i,$w=/^\d+\/\d+$/,e1=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,t1=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,a1=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,o1=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,r1=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,cn=e=>$w.test(e),ne=e=>!!e&&!Number.isNaN(Number(e)),ur=e=>!!e&&Number.isInteger(Number(e)),ap=e=>e.endsWith("%")&&ne(e.slice(0,-1)),Ao=e=>e1.test(e),l1=()=>!0,n1=e=>t1.test(e)&&!a1.test(e),dx=()=>!1,s1=e=>o1.test(e),u1=e=>r1.test(e),i1=e=>!U(e)&&!q(e),c1=e=>dn(e,px,dx),U=e=>ix.test(e),Wr=e=>dn(e,hx,n1),op=e=>dn(e,h1,ne),ox=e=>dn(e,fx,dx),d1=e=>dn(e,mx,u1),bc=e=>dn(e,gx,s1),q=e=>cx.test(e),Vs=e=>fn(e,hx),f1=e=>fn(e,g1),rx=e=>fn(e,fx),m1=e=>fn(e,px),p1=e=>fn(e,mx),xc=e=>fn(e,gx,!0),dn=(e,t,a)=>{let o=ix.exec(e);return o?o[1]?t(o[1]):a(o[2]):!1},fn=(e,t,a=!1)=>{let o=cx.exec(e);return o?o[1]?t(o[1]):a:!1},fx=e=>e==="position"||e==="percentage",mx=e=>e==="image"||e==="url",px=e=>e==="length"||e==="size"||e==="bg-size",hx=e=>e==="length",h1=e=>e==="number",g1=e=>e==="family-name",gx=e=>e==="shadow";var k1=()=>{let e=kt("color"),t=kt("font"),a=kt("text"),o=kt("font-weight"),r=kt("tracking"),l=kt("leading"),n=kt("breakpoint"),s=kt("container"),u=kt("spacing"),i=kt("radius"),d=kt("shadow"),m=kt("inset-shadow"),f=kt("text-shadow"),h=kt("drop-shadow"),L=kt("blur"),y=kt("perspective"),S=kt("aspect"),c=kt("ease"),p=kt("animate"),g=()=>["auto","avoid","all","avoid-page","page","left","right","column"],x=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],k=()=>[...x(),q,U],R=()=>["auto","hidden","clip","visible","scroll"],I=()=>["auto","contain","none"],w=()=>[q,U,u],B=()=>[cn,"full","auto",...w()],_=()=>[ur,"none","subgrid",q,U],W=()=>["auto",{span:["full",ur,q,U]},ur,q,U],H=()=>[ur,"auto",q,U],O=()=>["auto","min","max","fr",q,U],ee=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],oe=()=>["start","end","center","stretch","center-safe","end-safe"],Q=()=>["auto",...w()],Re=()=>[cn,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...w()],z=()=>[e,q,U],Bt=()=>[...x(),rx,ox,{position:[q,U]}],ge=()=>["no-repeat",{repeat:["","x","y","space","round"]}],G=()=>["auto","cover","contain",m1,c1,{size:[q,U]}],Xe=()=>[ap,Vs,Wr],Y=()=>["","none","full",i,q,U],ve=()=>["",ne,Vs,Wr],xt=()=>["solid","dashed","dotted","double"],V=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],K=()=>[ne,ap,rx,ox],me=()=>["","none",L,q,U],Ee=()=>["none",ne,q,U],Ve=()=>["none",ne,q,U],ze=()=>[ne,q,U],Ae=()=>[cn,"full",...w()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[Ao],breakpoint:[Ao],color:[l1],container:[Ao],"drop-shadow":[Ao],ease:["in","out","in-out"],font:[i1],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[Ao],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[Ao],shadow:[Ao],spacing:["px",ne],text:[Ao],"text-shadow":[Ao],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",cn,U,q,S]}],container:["container"],columns:[{columns:[ne,U,q,s]}],"break-after":[{"break-after":g()}],"break-before":[{"break-before":g()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:k()}],overflow:[{overflow:R()}],"overflow-x":[{"overflow-x":R()}],"overflow-y":[{"overflow-y":R()}],overscroll:[{overscroll:I()}],"overscroll-x":[{"overscroll-x":I()}],"overscroll-y":[{"overscroll-y":I()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:B()}],"inset-x":[{"inset-x":B()}],"inset-y":[{"inset-y":B()}],start:[{start:B()}],end:[{end:B()}],top:[{top:B()}],right:[{right:B()}],bottom:[{bottom:B()}],left:[{left:B()}],visibility:["visible","invisible","collapse"],z:[{z:[ur,"auto",q,U]}],basis:[{basis:[cn,"full","auto",s,...w()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[ne,cn,"auto","initial","none",U]}],grow:[{grow:["",ne,q,U]}],shrink:[{shrink:["",ne,q,U]}],order:[{order:[ur,"first","last","none",q,U]}],"grid-cols":[{"grid-cols":_()}],"col-start-end":[{col:W()}],"col-start":[{"col-start":H()}],"col-end":[{"col-end":H()}],"grid-rows":[{"grid-rows":_()}],"row-start-end":[{row:W()}],"row-start":[{"row-start":H()}],"row-end":[{"row-end":H()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":O()}],"auto-rows":[{"auto-rows":O()}],gap:[{gap:w()}],"gap-x":[{"gap-x":w()}],"gap-y":[{"gap-y":w()}],"justify-content":[{justify:[...ee(),"normal"]}],"justify-items":[{"justify-items":[...oe(),"normal"]}],"justify-self":[{"justify-self":["auto",...oe()]}],"align-content":[{content:["normal",...ee()]}],"align-items":[{items:[...oe(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...oe(),{baseline:["","last"]}]}],"place-content":[{"place-content":ee()}],"place-items":[{"place-items":[...oe(),"baseline"]}],"place-self":[{"place-self":["auto",...oe()]}],p:[{p:w()}],px:[{px:w()}],py:[{py:w()}],ps:[{ps:w()}],pe:[{pe:w()}],pt:[{pt:w()}],pr:[{pr:w()}],pb:[{pb:w()}],pl:[{pl:w()}],m:[{m:Q()}],mx:[{mx:Q()}],my:[{my:Q()}],ms:[{ms:Q()}],me:[{me:Q()}],mt:[{mt:Q()}],mr:[{mr:Q()}],mb:[{mb:Q()}],ml:[{ml:Q()}],"space-x":[{"space-x":w()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":w()}],"space-y-reverse":["space-y-reverse"],size:[{size:Re()}],w:[{w:[s,"screen",...Re()]}],"min-w":[{"min-w":[s,"screen","none",...Re()]}],"max-w":[{"max-w":[s,"screen","none","prose",{screen:[n]},...Re()]}],h:[{h:["screen","lh",...Re()]}],"min-h":[{"min-h":["screen","lh","none",...Re()]}],"max-h":[{"max-h":["screen","lh",...Re()]}],"font-size":[{text:["base",a,Vs,Wr]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[o,q,op]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",ap,U]}],"font-family":[{font:[f1,U,t]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[r,q,U]}],"line-clamp":[{"line-clamp":[ne,"none",q,op]}],leading:[{leading:[l,...w()]}],"list-image":[{"list-image":["none",q,U]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",q,U]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:z()}],"text-color":[{text:z()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...xt(),"wavy"]}],"text-decoration-thickness":[{decoration:[ne,"from-font","auto",q,Wr]}],"text-decoration-color":[{decoration:z()}],"underline-offset":[{"underline-offset":[ne,"auto",q,U]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:w()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",q,U]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",q,U]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:Bt()}],"bg-repeat":[{bg:ge()}],"bg-size":[{bg:G()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},ur,q,U],radial:["",q,U],conic:[ur,q,U]},p1,d1]}],"bg-color":[{bg:z()}],"gradient-from-pos":[{from:Xe()}],"gradient-via-pos":[{via:Xe()}],"gradient-to-pos":[{to:Xe()}],"gradient-from":[{from:z()}],"gradient-via":[{via:z()}],"gradient-to":[{to:z()}],rounded:[{rounded:Y()}],"rounded-s":[{"rounded-s":Y()}],"rounded-e":[{"rounded-e":Y()}],"rounded-t":[{"rounded-t":Y()}],"rounded-r":[{"rounded-r":Y()}],"rounded-b":[{"rounded-b":Y()}],"rounded-l":[{"rounded-l":Y()}],"rounded-ss":[{"rounded-ss":Y()}],"rounded-se":[{"rounded-se":Y()}],"rounded-ee":[{"rounded-ee":Y()}],"rounded-es":[{"rounded-es":Y()}],"rounded-tl":[{"rounded-tl":Y()}],"rounded-tr":[{"rounded-tr":Y()}],"rounded-br":[{"rounded-br":Y()}],"rounded-bl":[{"rounded-bl":Y()}],"border-w":[{border:ve()}],"border-w-x":[{"border-x":ve()}],"border-w-y":[{"border-y":ve()}],"border-w-s":[{"border-s":ve()}],"border-w-e":[{"border-e":ve()}],"border-w-t":[{"border-t":ve()}],"border-w-r":[{"border-r":ve()}],"border-w-b":[{"border-b":ve()}],"border-w-l":[{"border-l":ve()}],"divide-x":[{"divide-x":ve()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":ve()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...xt(),"hidden","none"]}],"divide-style":[{divide:[...xt(),"hidden","none"]}],"border-color":[{border:z()}],"border-color-x":[{"border-x":z()}],"border-color-y":[{"border-y":z()}],"border-color-s":[{"border-s":z()}],"border-color-e":[{"border-e":z()}],"border-color-t":[{"border-t":z()}],"border-color-r":[{"border-r":z()}],"border-color-b":[{"border-b":z()}],"border-color-l":[{"border-l":z()}],"divide-color":[{divide:z()}],"outline-style":[{outline:[...xt(),"none","hidden"]}],"outline-offset":[{"outline-offset":[ne,q,U]}],"outline-w":[{outline:["",ne,Vs,Wr]}],"outline-color":[{outline:z()}],shadow:[{shadow:["","none",d,xc,bc]}],"shadow-color":[{shadow:z()}],"inset-shadow":[{"inset-shadow":["none",m,xc,bc]}],"inset-shadow-color":[{"inset-shadow":z()}],"ring-w":[{ring:ve()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:z()}],"ring-offset-w":[{"ring-offset":[ne,Wr]}],"ring-offset-color":[{"ring-offset":z()}],"inset-ring-w":[{"inset-ring":ve()}],"inset-ring-color":[{"inset-ring":z()}],"text-shadow":[{"text-shadow":["none",f,xc,bc]}],"text-shadow-color":[{"text-shadow":z()}],opacity:[{opacity:[ne,q,U]}],"mix-blend":[{"mix-blend":[...V(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":V()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[ne]}],"mask-image-linear-from-pos":[{"mask-linear-from":K()}],"mask-image-linear-to-pos":[{"mask-linear-to":K()}],"mask-image-linear-from-color":[{"mask-linear-from":z()}],"mask-image-linear-to-color":[{"mask-linear-to":z()}],"mask-image-t-from-pos":[{"mask-t-from":K()}],"mask-image-t-to-pos":[{"mask-t-to":K()}],"mask-image-t-from-color":[{"mask-t-from":z()}],"mask-image-t-to-color":[{"mask-t-to":z()}],"mask-image-r-from-pos":[{"mask-r-from":K()}],"mask-image-r-to-pos":[{"mask-r-to":K()}],"mask-image-r-from-color":[{"mask-r-from":z()}],"mask-image-r-to-color":[{"mask-r-to":z()}],"mask-image-b-from-pos":[{"mask-b-from":K()}],"mask-image-b-to-pos":[{"mask-b-to":K()}],"mask-image-b-from-color":[{"mask-b-from":z()}],"mask-image-b-to-color":[{"mask-b-to":z()}],"mask-image-l-from-pos":[{"mask-l-from":K()}],"mask-image-l-to-pos":[{"mask-l-to":K()}],"mask-image-l-from-color":[{"mask-l-from":z()}],"mask-image-l-to-color":[{"mask-l-to":z()}],"mask-image-x-from-pos":[{"mask-x-from":K()}],"mask-image-x-to-pos":[{"mask-x-to":K()}],"mask-image-x-from-color":[{"mask-x-from":z()}],"mask-image-x-to-color":[{"mask-x-to":z()}],"mask-image-y-from-pos":[{"mask-y-from":K()}],"mask-image-y-to-pos":[{"mask-y-to":K()}],"mask-image-y-from-color":[{"mask-y-from":z()}],"mask-image-y-to-color":[{"mask-y-to":z()}],"mask-image-radial":[{"mask-radial":[q,U]}],"mask-image-radial-from-pos":[{"mask-radial-from":K()}],"mask-image-radial-to-pos":[{"mask-radial-to":K()}],"mask-image-radial-from-color":[{"mask-radial-from":z()}],"mask-image-radial-to-color":[{"mask-radial-to":z()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":x()}],"mask-image-conic-pos":[{"mask-conic":[ne]}],"mask-image-conic-from-pos":[{"mask-conic-from":K()}],"mask-image-conic-to-pos":[{"mask-conic-to":K()}],"mask-image-conic-from-color":[{"mask-conic-from":z()}],"mask-image-conic-to-color":[{"mask-conic-to":z()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:Bt()}],"mask-repeat":[{mask:ge()}],"mask-size":[{mask:G()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",q,U]}],filter:[{filter:["","none",q,U]}],blur:[{blur:me()}],brightness:[{brightness:[ne,q,U]}],contrast:[{contrast:[ne,q,U]}],"drop-shadow":[{"drop-shadow":["","none",h,xc,bc]}],"drop-shadow-color":[{"drop-shadow":z()}],grayscale:[{grayscale:["",ne,q,U]}],"hue-rotate":[{"hue-rotate":[ne,q,U]}],invert:[{invert:["",ne,q,U]}],saturate:[{saturate:[ne,q,U]}],sepia:[{sepia:["",ne,q,U]}],"backdrop-filter":[{"backdrop-filter":["","none",q,U]}],"backdrop-blur":[{"backdrop-blur":me()}],"backdrop-brightness":[{"backdrop-brightness":[ne,q,U]}],"backdrop-contrast":[{"backdrop-contrast":[ne,q,U]}],"backdrop-grayscale":[{"backdrop-grayscale":["",ne,q,U]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[ne,q,U]}],"backdrop-invert":[{"backdrop-invert":["",ne,q,U]}],"backdrop-opacity":[{"backdrop-opacity":[ne,q,U]}],"backdrop-saturate":[{"backdrop-saturate":[ne,q,U]}],"backdrop-sepia":[{"backdrop-sepia":["",ne,q,U]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":w()}],"border-spacing-x":[{"border-spacing-x":w()}],"border-spacing-y":[{"border-spacing-y":w()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",q,U]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[ne,"initial",q,U]}],ease:[{ease:["linear","initial",c,q,U]}],delay:[{delay:[ne,q,U]}],animate:[{animate:["none",p,q,U]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[y,q,U]}],"perspective-origin":[{"perspective-origin":k()}],rotate:[{rotate:Ee()}],"rotate-x":[{"rotate-x":Ee()}],"rotate-y":[{"rotate-y":Ee()}],"rotate-z":[{"rotate-z":Ee()}],scale:[{scale:Ve()}],"scale-x":[{"scale-x":Ve()}],"scale-y":[{"scale-y":Ve()}],"scale-z":[{"scale-z":Ve()}],"scale-3d":["scale-3d"],skew:[{skew:ze()}],"skew-x":[{"skew-x":ze()}],"skew-y":[{"skew-y":ze()}],transform:[{transform:[q,U,"","none","gpu","cpu"]}],"transform-origin":[{origin:k()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Ae()}],"translate-x":[{"translate-x":Ae()}],"translate-y":[{"translate-y":Ae()}],"translate-z":[{"translate-z":Ae()}],"translate-none":["translate-none"],accent:[{accent:z()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:z()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",q,U]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":w()}],"scroll-mx":[{"scroll-mx":w()}],"scroll-my":[{"scroll-my":w()}],"scroll-ms":[{"scroll-ms":w()}],"scroll-me":[{"scroll-me":w()}],"scroll-mt":[{"scroll-mt":w()}],"scroll-mr":[{"scroll-mr":w()}],"scroll-mb":[{"scroll-mb":w()}],"scroll-ml":[{"scroll-ml":w()}],"scroll-p":[{"scroll-p":w()}],"scroll-px":[{"scroll-px":w()}],"scroll-py":[{"scroll-py":w()}],"scroll-ps":[{"scroll-ps":w()}],"scroll-pe":[{"scroll-pe":w()}],"scroll-pt":[{"scroll-pt":w()}],"scroll-pr":[{"scroll-pr":w()}],"scroll-pb":[{"scroll-pb":w()}],"scroll-pl":[{"scroll-pl":w()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",q,U]}],fill:[{fill:["none",...z()]}],"stroke-w":[{stroke:[ne,Vs,Wr,op]}],stroke:[{stroke:["none",...z()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}};var kx=Zw(k1);function dt(...e){return kx(ex(e))}var yx=M(se(),1),y1=vc("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function J({className:e,variant:t,size:a,asChild:o=!1,...r}){return(0,yx.jsx)(o?yc:"button",{"data-slot":"button",className:dt(y1({variant:t,size:a,className:e})),...r})}var vx=M(se(),1);function Fa({className:e,type:t,...a}){return(0,vx.jsx)("input",{type:t,"data-slot":"input",className:dt("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",e),...a})}function js(e,t){return function(){return e.apply(t,arguments)}}var{toString:v1}=Object.prototype,{getPrototypeOf:mn}=Object,{iterator:Qs,toStringTag:Sx}=Symbol,Lc=(({hasOwnProperty:e})=>(t,a)=>e.call(t,a))(Object.prototype),Xs=(e,t)=>{let a=e,o=[];for(;a!=null&&a!==Object.prototype;){if(o.indexOf(a)!==-1)return!1;if(o.push(a),Lc(a,t))return!0;a=mn(a)}return!1},b1=(e,t)=>e!=null&&Xs(e,t)?e[t]:void 0,np=(e=>t=>{let a=v1.call(t);return e[a]||(e[a]=a.slice(8,-1).toLowerCase())})(Object.create(null)),Ea=e=>(e=e.toLowerCase(),t=>np(t)===e),Cc=e=>t=>typeof t===e,{isArray:Kr}=Array,Zr=Cc("undefined");function pn(e){return e!==null&&!Zr(e)&&e.constructor!==null&&!Zr(e.constructor)&&aa(e.constructor.isBuffer)&&e.constructor.isBuffer(e)}var Lx=Ea("ArrayBuffer");function x1(e){let t;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?t=ArrayBuffer.isView(e):t=e&&e.buffer&&Lx(e.buffer),t}var S1=Cc("string"),aa=Cc("function"),Cx=Cc("number"),hn=e=>e!==null&&typeof e=="object",L1=e=>e===!0||e===!1,Sc=e=>{if(!hn(e))return!1;let t=mn(e);return(t===null||t===Object.prototype||mn(t)===null)&&!Xs(e,Sx)&&!Xs(e,Qs)},C1=e=>{if(!hn(e)||pn(e))return!1;try{return Object.keys(e).length===0&&Object.getPrototypeOf(e)===Object.prototype}catch{return!1}},I1=Ea("Date"),w1=Ea("File"),R1=e=>!!(e&&typeof e.uri<"u"),A1=e=>e&&typeof e.getParts<"u",T1=Ea("Blob"),E1=Ea("FileList"),D1=Ea("Set"),M1=e=>hn(e)&&aa(e.pipe);function O1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var bx=O1(),xx=typeof bx.FormData<"u"?bx.FormData:void 0,B1=e=>{if(!e)return!1;if(xx&&e instanceof xx)return!0;let t=mn(e);if(!t||t===Object.prototype||!aa(e.append))return!1;let a=np(e);return a==="formdata"||a==="object"&&aa(e.toString)&&e.toString()==="[object FormData]"},P1=Ea("URLSearchParams"),[N1,U1,q1,z1]=["ReadableStream","Request","Response","Headers"].map(Ea),_1=e=>e.trim?e.trim():e.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Ws(e,t,{allOwnKeys:a=!1}={}){if(e===null||typeof e>"u")return;let o,r;if(typeof e!="object"&&(e=[e]),Kr(e))for(o=0,r=e.length;o<r;o++)t.call(null,e[o],o,e);else{if(pn(e))return;let l=a?Object.getOwnPropertyNames(e):Object.keys(e),n=l.length,s;for(o=0;o<n;o++)s=l[o],t.call(null,e[s],s,e)}}function Ix(e,t){if(pn(e))return null;t=t.toLowerCase();let a=Object.keys(e),o=a.length,r;for(;o-- >0;)if(r=a[o],t===r.toLowerCase())return r;return null}var Yr=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,wx=e=>!Zr(e)&&e!==Yr;function lp(...e){let{caseless:t,skipUndefined:a}=wx(this)&&this||{},o={},r=(l,n)=>{if(n==="__proto__"||n==="constructor"||n==="prototype")return;let s=t&&typeof n=="string"&&Ix(o,n)||n,u=Lc(o,s)?o[s]:void 0;Sc(u)&&Sc(l)?o[s]=lp(u,l):Sc(l)?o[s]=lp({},l):Kr(l)?o[s]=l.slice():(!a||!Zr(l))&&(o[s]=l)};for(let l=0,n=e.length;l<n;l++){let s=e[l];if(!s||pn(s)||(Ws(s,r),typeof s!="object"||Kr(s)))continue;let u=Object.getOwnPropertySymbols(s);for(let i=0;i<u.length;i++){let d=u[i];J1.call(s,d)&&r(s[d],d)}}return o}var H1=(e,t,a,{allOwnKeys:o}={})=>(Ws(t,(r,l)=>{a&&aa(r)?Object.defineProperty(e,l,{__proto__:null,value:js(r,a),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(e,l,{__proto__:null,value:r,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:o}),e),F1=e=>(e.charCodeAt(0)===65279&&(e=e.slice(1)),e),G1=(e,t,a,o)=>{e.prototype=Object.create(t.prototype,o),Object.defineProperty(e.prototype,"constructor",{__proto__:null,value:e,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(e,"super",{__proto__:null,value:t.prototype}),a&&Object.assign(e.prototype,a)},V1=(e,t,a,o)=>{let r,l,n,s={};if(t=t||{},e==null)return t;do{for(r=Object.getOwnPropertyNames(e),l=r.length;l-- >0;)n=r[l],(!o||o(n,e,t))&&!s[n]&&(t[n]=e[n],s[n]=!0);e=a!==!1&&mn(e)}while(e&&(!a||a(e,t))&&e!==Object.prototype);return t},j1=(e,t,a)=>{e=String(e),(a===void 0||a>e.length)&&(a=e.length),a-=t.length;let o=e.indexOf(t,a);return o!==-1&&o===a},X1=e=>{if(!e)return null;if(Kr(e))return e;let t=e.length;if(!Cx(t))return null;let a=new Array(t);for(;t-- >0;)a[t]=e[t];return a},Q1=(e=>t=>e&&t instanceof e)(typeof Uint8Array<"u"&&mn(Uint8Array)),W1=(e,t)=>{let o=(e&&e[Qs]).call(e),r;for(;(r=o.next())&&!r.done;){let l=r.value;t.call(e,l[0],l[1])}},Y1=(e,t)=>{let a,o=[];for(;(a=e.exec(t))!==null;)o.push(a);return o},K1=Ea("HTMLFormElement"),Z1=e=>e.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(a,o,r){return o.toUpperCase()+r}),{propertyIsEnumerable:J1}=Object.prototype,$1=Ea("RegExp"),Rx=(e,t)=>{let a=Object.getOwnPropertyDescriptors(e),o={};Ws(a,(r,l)=>{let n;(n=t(r,l,e))!==!1&&(o[l]=n||r)}),Object.defineProperties(e,o)},eR=e=>{Rx(e,(t,a)=>{if(aa(e)&&["arguments","caller","callee"].includes(a))return!1;let o=e[a];if(aa(o)){if(t.enumerable=!1,"writable"in t){t.writable=!1;return}t.set||(t.set=()=>{throw Error("Can not rewrite read-only method '"+a+"'")})}})},tR=(e,t)=>{let a={},o=r=>{r.forEach(l=>{a[l]=!0})};return Kr(e)?o(e):o(String(e).split(t)),a},aR=()=>{},oR=(e,t)=>e!=null&&Number.isFinite(e=+e)?e:t;function rR(e){return!!(e&&aa(e.append)&&e[Sx]==="FormData"&&e[Qs])}var lR=e=>{let t=new WeakSet,a=o=>{if(hn(o)){if(t.has(o))return;if(pn(o))return o;if(!("toJSON"in o)){t.add(o);let r;if(D1(o)){r=[];for(let l of o){let n=a(l);!Zr(n)&&r.push(n)}}else r=Kr(o)?[]:{},Ws(o,(l,n)=>{let s=a(l);!Zr(s)&&(r[n]=s)});return t.delete(o),r}}return o};return a(e)},nR=Ea("AsyncFunction"),sR=e=>e&&(hn(e)||aa(e))&&aa(e.then)&&aa(e.catch),Ax=((e,t)=>e?setImmediate:t?((a,o)=>(Yr.addEventListener("message",({source:r,data:l})=>{r===Yr&&l===a&&o.length&&o.shift()()},!1),r=>{o.push(r),Yr.postMessage(a,"*")}))(`axios@${Math.random()}`,[]):a=>setTimeout(a))(typeof setImmediate=="function",aa(Yr.postMessage)),uR=typeof queueMicrotask<"u"?queueMicrotask.bind(Yr):typeof process<"u"&&process.nextTick||Ax,Tx=e=>e!=null&&aa(e[Qs]),iR=e=>e!=null&&Xs(e,Qs)&&Tx(e),v={isArray:Kr,isArrayBuffer:Lx,isBuffer:pn,isFormData:B1,isArrayBufferView:x1,isString:S1,isNumber:Cx,isBoolean:L1,isObject:hn,isPlainObject:Sc,isEmptyObject:C1,isReadableStream:N1,isRequest:U1,isResponse:q1,isHeaders:z1,isUndefined:Zr,isDate:I1,isFile:w1,isReactNativeBlob:R1,isReactNative:A1,isBlob:T1,isRegExp:$1,isFunction:aa,isStream:M1,isURLSearchParams:P1,isTypedArray:Q1,isFileList:E1,forEach:Ws,merge:lp,extend:H1,trim:_1,stripBOM:F1,inherits:G1,toFlatObject:V1,kindOf:np,kindOfTest:Ea,endsWith:j1,toArray:X1,forEachEntry:W1,matchAll:Y1,isHTMLForm:K1,hasOwnProperty:Lc,hasOwnProp:Lc,hasOwnInPrototypeChain:Xs,getSafeProp:b1,reduceDescriptors:Rx,freezeMethods:eR,toObjectSet:tR,toCamelCase:Z1,noop:aR,toFiniteNumber:oR,findKey:Ix,global:Yr,isContextDefined:wx,isSpecCompliantForm:rR,toJSONObject:lR,isAsyncFn:nR,isThenable:sR,setImmediate:Ax,asap:uR,isIterable:Tx,isSafeIterable:iR};var cR=v.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),Ex=e=>{let t={},a,o,r;return e&&e.split(`
`).forEach(function(n){r=n.indexOf(":"),a=n.substring(0,r).trim().toLowerCase(),o=n.substring(r+1).trim();let s=v.hasOwnProp(t,a);!a||s&&v.hasOwnProp(cR,a)||(a==="set-cookie"?s?t[a].push(o):t[a]=[o]:t[a]=s?t[a]+", "+o:o)}),t};function dR(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}var fR=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),mR=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function sp(e,t){return v.isArray(e)?e.map(a=>sp(a,t)):dR(String(e).replace(t,""))}var Dx=e=>sp(e,fR),pR=e=>sp(e,mR);function Ic(e){let t=Object.create(null);return v.forEach(e.toJSON(),(a,o)=>{t[o]=pR(a)}),t}var Mx=Symbol("internals");function Ys(e){return e&&String(e).trim().toLowerCase()}function wc(e){return e===!1||e==null?e:v.isArray(e)?e.map(wc):Dx(String(e))}function hR(e){let t=Object.create(null),a=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,o;for(;o=a.exec(e);)t[o[1]]=o[2];return t}var gR=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function up(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}function kR(e){let t=e.length-1;if(t<1||e.charCodeAt(0)!==34||e.charCodeAt(t)!==34)return e;let a="";for(let o=1;o<t;o++){let r=e.charCodeAt(o);if(r===34||r===92&&(o+=1,o>=t))return e;a+=e[o]}return a}function yR(e){let t=Object.create(null),a=String(e),o=0,r=!1,l=!1;function n(s){let u=up(a.slice(o,s)),i=u.indexOf("=");if(i<1)return;let d=up(u.slice(0,i));if(!gR.test(d))return;let m=d.toLowerCase();if(m==="__proto__"||m==="constructor"||m==="prototype")return;let f=up(u.slice(i+1));t[m]=kR(f)}for(let s=0;s<a.length;s++){let u=a.charCodeAt(s);r?l?l=!1:u===92?l=!0:u===34&&(r=!1):u===34?r=!0:(u===44||u===59)&&(n(s),o=s+1)}return n(a.length),t}var vR=e=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(e.trim());function ip(e,t,a,o,r){if(v.isFunction(o))return o.call(this,t,a);if(r&&(t=a),!!v.isString(t)){if(v.isString(o))return t.indexOf(o)!==-1;if(v.isRegExp(o))return o.test(t)}}function bR(e){return e.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(t,a,o)=>a.toUpperCase()+o)}function xR(e,t){let a=v.toCamelCase(" "+t);["get","set","has"].forEach(o=>{Object.defineProperty(e,o+a,{__proto__:null,value:function(r,l,n){return this[o].call(this,t,r,l,n)},configurable:!0})})}var gn=class{constructor(t){t&&this.set(t)}set(t,a,o){let r=this;function l(s,u,i){let d=Ys(u);if(!d)return;let m=v.findKey(r,d);(!m||r[m]===void 0||i===!0||i===void 0&&r[m]!==!1)&&(r[m||u]=wc(s))}let n=(s,u)=>v.forEach(s,(i,d)=>l(i,d,u));if(v.isPlainObject(t)||t instanceof this.constructor)n(t,a);else if(v.isString(t)&&(t=t.trim())&&!vR(t))n(Ex(t),a);else if(v.isObject(t)&&v.isSafeIterable(t)){let s=Object.create(null),u,i;for(let d of t){if(!v.isArray(d))throw new TypeError("Object iterator must return a key-value pair");i=d[0],v.hasOwnProp(s,i)?(u=s[i],s[i]=v.isArray(u)?[...u,d[1]]:[u,d[1]]):s[i]=d[1]}n(s,a)}else t!=null&&l(a,t,o);return this}get(t,a){if(t=Ys(t),t){let o=v.findKey(this,t);if(o){let r=this[o];if(!a)return r;if(a===!0)return hR(r);if(v.isFunction(a))return a.call(this,r,o);if(v.isRegExp(a))return a.exec(r);throw new TypeError("parser must be boolean|regexp|function")}}}has(t,a){if(t=Ys(t),t){let o=v.findKey(this,t);return!!(o&&this[o]!==void 0&&(!a||ip(this,this[o],o,a)))}return!1}delete(t,a){let o=this,r=!1;function l(n){if(n=Ys(n),n){let s=v.findKey(o,n);s&&(!a||ip(o,o[s],s,a))&&(delete o[s],r=!0)}}return v.isArray(t)?t.forEach(l):l(t),r}clear(t){let a=Object.keys(this),o=a.length,r=!1;for(;o--;){let l=a[o];(!t||ip(this,this[l],l,t,!0))&&(delete this[l],r=!0)}return r}normalize(t){let a=this,o={};return v.forEach(this,(r,l)=>{let n=v.findKey(o,l);if(n){a[n]=wc(r),delete a[l];return}let s=t?bR(l):String(l).trim();s!==l&&delete a[l],a[s]=wc(r),o[s]=!0}),this}concat(...t){return this.constructor.concat(this,...t)}toJSON(t){let a=Object.create(null);return v.forEach(this,(o,r)=>{o!=null&&o!==!1&&(a[r]=t&&v.isArray(o)?o.join(", "):o)}),a}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([t,a])=>t+": "+a).join(`
`)}getSetCookie(){let t=this.get("set-cookie");return v.isArray(t)?t:t==null||t===!1?[]:[t]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(t){return t instanceof this?t:new this(t)}static parseParameters(t){return yR(t)}static concat(t,...a){let o=new this(t);return a.forEach(r=>o.set(r)),o}static accessor(t){let o=(this[Mx]=this[Mx]={accessors:{}}).accessors,r=this.prototype;function l(n){let s=Ys(n);o[s]||(xR(r,n),o[s]=!0)}return v.isArray(t)?t.forEach(l):l(t),this}};gn.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);v.reduceDescriptors(gn.prototype,({value:e},t)=>{let a=t[0].toUpperCase()+t.slice(1);return{get:()=>e,set(o){this[a]=o}}});v.freezeMethods(gn);var Je=gn;var Ks="[REDACTED ****]";function SR(e){if(v.hasOwnProp(e,"toJSON"))return!0;let t=Object.getPrototypeOf(e);for(;t&&t!==Object.prototype;){if(v.hasOwnProp(t,"toJSON"))return!0;t=Object.getPrototypeOf(t)}return!1}function LR(e,t){let a=new Set(t.map(l=>String(l).toLowerCase())),o=[],r=l=>{if(l===null||typeof l!="object"||v.isBuffer(l))return l;if(o.indexOf(l)!==-1)return;l instanceof Je&&(l=l.toJSON()),o.push(l);let n;if(v.isArray(l))n=[],l.forEach((s,u)=>{let i=r(s);v.isUndefined(i)||(n[u]=i)});else{if(!v.isPlainObject(l)&&SR(l))return o.pop(),l;n=Object.create(null);for(let[s,u]of Object.entries(l)){let i=a.has(s.toLowerCase())?Ks:r(u);v.isUndefined(i)||(n[s]=i)}}return o.pop(),n};return r(e)}function Ox(e){try{return String(e)}catch{return""}}function CR(e){return e.errors.map(a=>{try{return a&&a.message?Ox(a.message):Ox(a)}catch{return""}}).filter(Boolean).join("; ")||e.name||"AggregateError"}var Ot=class e extends Error{static from(t,a,o,r,l,n){let s=t.message;!s&&v.isArray(t.errors)&&t.errors.length&&(s=CR(t));let u=new e(s,a||t.code,o,r,l);return Object.defineProperty(u,"cause",{__proto__:null,value:t,writable:!0,enumerable:!1,configurable:!0}),u.name=t.name,t.status!=null&&u.status==null&&(u.status=t.status),n&&Object.assign(u,n),u}constructor(t,a,o,r,l){super(t),Object.defineProperty(this,"message",{__proto__:null,value:t,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,a&&(this.code=a),o&&(this.config=o),r&&(this.request=r),l&&(this.response=l,this.status=l.status)}toJSON(){let t=this.config,a=t&&v.hasOwnProp(t,"redact")?t.redact:void 0,o=v.isArray(a)&&a.length>0?LR(t,a):v.toJSONObject(t);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:o,code:this.code,status:this.status}}};Ot.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";Ot.ERR_BAD_OPTION="ERR_BAD_OPTION";Ot.ECONNABORTED="ECONNABORTED";Ot.ETIMEDOUT="ETIMEDOUT";Ot.ECONNREFUSED="ECONNREFUSED";Ot.ERR_NETWORK="ERR_NETWORK";Ot.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";Ot.ERR_DEPRECATED="ERR_DEPRECATED";Ot.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";Ot.ERR_BAD_REQUEST="ERR_BAD_REQUEST";Ot.ERR_CANCELED="ERR_CANCELED";Ot.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";Ot.ERR_INVALID_URL="ERR_INVALID_URL";Ot.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var P=Ot;var ir=null;var fp=100;function dp(e){return v.isPlainObject(e)||v.isArray(e)}function Bx(e){return v.endsWith(e,"[]")?e.slice(0,-2):e}function cp(e,t,a){return e?e.concat(t).map(function(r,l){return r=Bx(r),!a&&l?"["+r+"]":r}).join(a?".":""):t}function IR(e){return v.isArray(e)&&!e.some(dp)}var wR=v.toFlatObject(v,{},null,function(t){return/^is[A-Z]/.test(t)});function RR(e,t,a){if(!v.isObject(e))throw new TypeError("target must be an object");t=t||new(ir||FormData),a=v.toFlatObject(a,{metaTokens:!0,dots:!1,indexes:!1},!1,function(p,g){return!v.isUndefined(g[p])});let o=a.metaTokens,r=a.visitor||L,l=a.dots,n=a.indexes,s=a.Blob||typeof Blob<"u"&&Blob,u=a.maxDepth===void 0?fp:a.maxDepth,i=s&&v.isSpecCompliantForm(t),d=[];if(!v.isFunction(r))throw new TypeError("visitor must be a function");function m(c){if(c===null)return"";if(v.isDate(c))return c.toISOString();if(v.isBoolean(c))return c.toString();if(!i&&v.isBlob(c))throw new P("Blob is not supported. Use a Buffer instead.");if(v.isArrayBuffer(c)||v.isTypedArray(c)){if(i&&typeof s=="function")return new s([c]);if(ir&&ir.isBufferAvailable())return ir.from(c);throw new P("Blob is not supported. Use a Buffer instead.",P.ERR_NOT_SUPPORT)}return c}function f(c){if(c>u)throw new P("Object is too deeply nested ("+c+" levels). Max depth: "+u,P.ERR_FORM_DATA_DEPTH_EXCEEDED)}function h(c,p){if(u===1/0)return JSON.stringify(c);let g=[];return JSON.stringify(c,function(k,R){if(!v.isObject(R))return R;for(;g.length&&g[g.length-1]!==this;)g.pop();return g.push(R),f(p+g.length-1),R})}function L(c,p,g){let x=c;if(v.isReactNative(t)&&v.isReactNativeBlob(c))return t.append(cp(g,p,l),m(c)),!1;if(c&&!g&&typeof c=="object"){if(v.endsWith(p,"{}"))p=o?p:p.slice(0,-2),c=h(c,1);else if(v.isArray(c)&&IR(c)||(v.isFileList(c)||v.endsWith(p,"[]"))&&(x=v.toArray(c)))return p=Bx(p),x.forEach(function(R,I){!(v.isUndefined(R)||R===null)&&t.append(n===!0?cp([p],I,l):n===null?p:p+"[]",m(R))}),!1}return dp(c)?!0:(t.append(cp(g,p,l),m(c)),!1)}let y=Object.assign(wR,{defaultVisitor:L,convertValue:m,isVisitable:dp});function S(c,p,g=0){if(!v.isUndefined(c)){if(f(g),d.indexOf(c)!==-1)throw new Error("Circular reference detected in "+p.join("."));d.push(c),v.forEach(c,function(k,R){(!(v.isUndefined(k)||k===null)&&r.call(t,k,v.isString(R)?R.trim():R,p,y))===!0&&S(k,p?p.concat(R):[R],g+1)}),d.pop()}}if(!v.isObject(e))throw new TypeError("data must be an object");return S(e),t}var cr=RR;function Px(e){let t={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(e).replace(/[!'()~]|%20/g,function(o){return t[o]})}function Nx(e,t){this._pairs=[],e&&cr(e,this,t)}var Ux=Nx.prototype;Ux.append=function(t,a){this._pairs.push([t,a])};Ux.toString=function(t){let a=t?o=>t.call(this,o,Px):Px;return this._pairs.map(function(r){return a(r[0])+"="+a(r[1])},"").join("&")};var Rc=Nx;function AR(e){return encodeURIComponent(e).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function Zs(e,t,a){if(!t)return e;e=e||"";let o=v.isFunction(a)?{serialize:a}:a,r=v.getSafeProp(o,"encode")||AR,l=v.getSafeProp(o,"serialize"),n;if(l?n=l(t,o):n=v.isURLSearchParams(t)?t.toString():new Rc(t,o).toString(r),n){let s=e.indexOf("#");s!==-1&&(e=e.slice(0,s)),e+=(e.indexOf("?")===-1?"?":"&")+n}return e}var mp=class{constructor(){this.handlers=[]}use(t,a,o){return this.handlers.push({fulfilled:t,rejected:a,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(t){this.handlers[t]&&(this.handlers[t]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(t){v.forEach(this.handlers,function(o){o!==null&&t(o)})}},pp=mp;var kn={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0};var qx=typeof URLSearchParams<"u"?URLSearchParams:Rc;var zx=typeof FormData<"u"?FormData:null;var _x=typeof Blob<"u"?Blob:null;var Hx={isBrowser:!0,classes:{URLSearchParams:qx,FormData:zx,Blob:_x},protocols:["http","https","file","blob","url","data"]};var kp={};TL(kp,{hasBrowserEnv:()=>gp,hasStandardBrowserEnv:()=>TR,hasStandardBrowserWebWorkerEnv:()=>ER,navigator:()=>hp,origin:()=>DR});var gp=typeof window<"u"&&typeof document<"u",hp=typeof navigator=="object"&&navigator||void 0,TR=gp&&(!hp||["ReactNative","NativeScript","NS"].indexOf(hp.product)<0),ER=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",DR=gp&&window.location.href||"http://localhost";var Ge={...kp,...Hx};function yp(e,t){return cr(e,new Ge.classes.URLSearchParams,{visitor:function(a,o,r,l){return Ge.isNode&&v.isBuffer(a)?(this.append(o,a.toString("base64")),!1):l.defaultVisitor.apply(this,arguments)},...t})}var Fx=fp;function Gx(e){if(e>Fx)throw new P("FormData field is too deeply nested ("+e+" levels). Max depth: "+Fx,P.ERR_FORM_DATA_DEPTH_EXCEEDED)}function MR(e){let t=[],a=/[^.[\]]+|\[([^.[\]]*)]/g,o;for(;(o=a.exec(e))!==null;)Gx(t.length),t.push(o[0]==="[]"?"":o[1]||o[0]);return t}function OR(e){let t={},a=Object.keys(e),o,r=a.length,l;for(o=0;o<r;o++)l=a[o],t[l]=e[l];return t}function BR(e){function t(a,o,r,l){Gx(l);let n=a[l++];if(n==="__proto__")return!0;let s=Number.isFinite(+n),u=l>=a.length;return n=!n&&v.isArray(r)?r.length:n,u?(v.hasOwnProp(r,n)?r[n]=v.isArray(r[n])?r[n].concat(o):[r[n],o]:r[n]=o,!s):((!v.hasOwnProp(r,n)||!v.isObject(r[n]))&&(r[n]=[]),t(a,o,r[n],l)&&v.isArray(r[n])&&(r[n]=OR(r[n])),!s)}if(v.isFormData(e)&&v.isFunction(e.entries)){let a={};return v.forEachEntry(e,(o,r)=>{t(MR(o),r,a,0)}),a}return null}var Ac=BR;var yn=(e,t)=>e!=null&&v.hasOwnProp(e,t)?e[t]:void 0;function PR(e,t,a){if(v.isString(e))try{return(t||JSON.parse)(e),v.trim(e)}catch(o){if(o.name!=="SyntaxError")throw o}return(a||JSON.stringify)(e)}var vp={transitional:kn,adapter:["xhr","http","fetch"],transformRequest:[function(t,a){let o=a.getContentType()||"",r=o.indexOf("application/json")>-1,l=v.isObject(t);if(l&&v.isHTMLForm(t)&&(t=new FormData(t)),v.isFormData(t))return r?JSON.stringify(Ac(t)):t;if(v.isArrayBuffer(t)||v.isBuffer(t)||v.isStream(t)||v.isFile(t)||v.isBlob(t)||v.isReadableStream(t))return t;if(v.isArrayBufferView(t))return t.buffer;if(v.isURLSearchParams(t))return a.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),t.toString();let s;if(l){let u=yn(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return yp(t,u).toString();if((s=v.isFileList(t))||o.indexOf("multipart/form-data")>-1){let i=yn(this,"env"),d=i&&i.FormData;return cr(s?{"files[]":t}:t,d&&new d,u)}}return l||r?(a.setContentType("application/json",!1),PR(t)):t}],transformResponse:[function(t){let a=yn(this,"transitional")||vp.transitional,o=a&&a.forcedJSONParsing,r=yn(this,"responseType"),l=r==="json";if(v.isResponse(t)||v.isReadableStream(t))return t;if(t&&v.isString(t)&&(o&&!r||l)){let s=!(a&&a.silentJSONParsing)&&l;try{return JSON.parse(t,yn(this,"parseReviver"))}catch(u){if(s)throw u.name==="SyntaxError"?P.from(u,P.ERR_BAD_RESPONSE,this,null,yn(this,"response")):u}}return t}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:Ge.classes.FormData,Blob:Ge.classes.Blob},validateStatus:function(t){return t>=200&&t<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};v.forEach(["delete","get","head","post","put","patch","query"],e=>{vp.headers[e]={}});var vn=vp;function Js(e,t){let a=this||vn,o=t||a,r=Je.from(o.headers),l=o.data;return v.forEach(e,function(s){l=s.call(a,l,r.normalize(),t?t.status:void 0)}),r.normalize(),l}function $s(e){return!!(e&&e.__CANCEL__)}var bp=class extends P{constructor(t,a,o){super(t??"canceled",P.ERR_CANCELED,a,o),this.name="CanceledError",this.__CANCEL__=!0}},ao=bp;function eu(e,t,a){let o=a.config.validateStatus;!a.status||!o||o(a.status)?e(a):t(new P("Request failed with status code "+a.status,a.status>=400&&a.status<500?P.ERR_BAD_REQUEST:P.ERR_BAD_RESPONSE,a.config,a.request,a))}function xp(e){let t=/^([-+\w]{1,25}):(?:\/\/)?/.exec(e);return t&&t[1]||""}function NR(e,t){e=e||10;let a=new Array(e),o=new Array(e),r=0,l=0,n;return t=t!==void 0?t:1e3,function(u){let i=Date.now(),d=o[l];n||(n=i),a[r]=u,o[r]=i;let m=l,f=0;for(;m!==r;)f+=a[m++],m=m%e;if(r=(r+1)%e,r===l&&(l=(l+1)%e),i-n<t)return;let h=d&&i-d;return h?Math.round(f*1e3/h):void 0}}var Vx=NR;function UR(e,t){let a=0,o=1e3/t,r,l,n=(i,d=Date.now())=>{a=d,r=null,l&&(clearTimeout(l),l=null),e(...i)};return[(...i)=>{let d=Date.now(),m=d-a;m>=o?n(i,d):(r=i,l||(l=setTimeout(()=>{l=null,n(r)},o-m)))},()=>r&&n(r)]}var jx=UR;var bn=(e,t,a=3)=>{let o=0,r=Vx(50,250);return jx(l=>{if(!l||typeof l.loaded!="number")return;let n=l.loaded,s=l.lengthComputable?l.total:void 0,u=Math.max(0,s!=null?Math.min(n,s):n),i=Math.max(0,u-o),d=r(i);o=Math.max(o,u);let m={loaded:u,total:s,progress:s?u/s:void 0,bytes:i,rate:d||void 0,estimated:d&&s?(s-u)/d:void 0,event:l,lengthComputable:s!=null,[t?"download":"upload"]:!0};e(m)},a)},Sp=(e,t)=>{let a=e!=null;return[o=>t[0]({lengthComputable:a,total:e,loaded:o}),t[1]]},Lp=(e,t=v.asap)=>(...a)=>t(()=>e(...a));var Xx=Ge.hasStandardBrowserEnv?((e,t)=>a=>(a=new URL(a,Ge.origin),e.protocol===a.protocol&&e.host===a.host&&(t||e.port===a.port)))(new URL(Ge.origin),Ge.navigator&&/(msie|trident)/i.test(Ge.navigator.userAgent)):()=>!0;var Qx=Ge.hasStandardBrowserEnv?{write(e,t,a,o,r,l,n){if(typeof document>"u")return;let s=[`${e}=${encodeURIComponent(t)}`];v.isNumber(a)&&s.push(`expires=${new Date(a).toUTCString()}`),v.isString(o)&&s.push(`path=${o}`),v.isString(r)&&s.push(`domain=${r}`),l===!0&&s.push("secure"),v.isString(n)&&s.push(`SameSite=${n}`),document.cookie=s.join("; ")},read(e){if(typeof document>"u")return null;let t=document.cookie.split(";");for(let a=0;a<t.length;a++){let o=t[a].replace(/^\s+/,""),r=o.indexOf("=");if(r!==-1&&o.slice(0,r)===e)try{return decodeURIComponent(o.slice(r+1))}catch{return o.slice(r+1)}}return null},remove(e){this.write(e,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function Cp(e){return typeof e!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(e)}function Ip(e,t){if(!t)return e;let a=e.length;for(;a>0&&e.charCodeAt(a-1)===47;)a--;return e.slice(0,a)+"/"+t.replace(/^\/+/,"")}var qR=/^https?:(?!\/\/)/i,zR=/[\t\n\r]/g;function _R(e){let t=0;for(;t<e.length&&e.charCodeAt(t)<=32;)t++;return e.slice(t)}function HR(e){return _R(e).replace(zR,"")}function FR(e){return e&&e.replace(/(^|&)([^=&]*=)?[^&]+/g,(t,a,o="")=>`${a}${o}${Ks}`)}function GR(e){let t=e.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Ks}@`),a=t.indexOf("#"),r=(a===-1?t:t.slice(0,a)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Ks}`);return a===-1?r:`${r}#${FR(t.slice(a+1))}`}function Wx(e,t){if(typeof e=="string"){let a=HR(e);if(qR.test(a))throw new P(`Invalid URL ${JSON.stringify(GR(a))}: missing "//" after protocol`,P.ERR_INVALID_URL,t)}}function tu(e,t,a,o){Wx(t,o);let r=!Cp(t);return e&&(r||a===!1)?(Wx(e,o),Ip(e,t)):t}var Yx=e=>e instanceof Je?{...e}:e,VR=e=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(e).concat(Object.getOwnPropertySymbols(e).filter(t=>Object.getOwnPropertyDescriptor(e,t).enumerable)):Object.keys(e);function Ga(e,t){e=e||{},t=t||{};let a=Object.create(null);Object.defineProperty(a,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function o(d,m,f,h){return v.isPlainObject(d)&&v.isPlainObject(m)?v.merge.call({caseless:h},d,m):v.isPlainObject(m)?v.merge({},m):v.isArray(m)?m.slice():m}function r(d,m,f,h){if(v.isUndefined(m)){if(!v.isUndefined(d))return o(void 0,d,f,h)}else return o(d,m,f,h)}function l(d,m){if(!v.isUndefined(m))return o(void 0,m)}function n(d,m){if(v.isUndefined(m)){if(!v.isUndefined(d))return o(void 0,d)}else return o(void 0,m)}function s(d){let m=v.hasOwnProp(t,"transitional")?t.transitional:void 0;if(!v.isUndefined(m))if(v.isPlainObject(m)){if(v.hasOwnProp(m,d))return m[d]}else return;let f=v.hasOwnProp(e,"transitional")?e.transitional:void 0;if(v.isPlainObject(f)&&v.hasOwnProp(f,d))return f[d]}function u(d,m,f){if(v.hasOwnProp(t,f))return o(d,m);if(v.hasOwnProp(e,f))return o(void 0,d)}let i={url:l,method:l,data:l,baseURL:n,transformRequest:n,transformResponse:n,paramsSerializer:n,timeout:n,timeoutMessage:n,withCredentials:n,withXSRFToken:n,adapter:n,responseType:n,xsrfCookieName:n,xsrfHeaderName:n,onUploadProgress:n,onDownloadProgress:n,decompress:n,maxContentLength:n,maxBodyLength:n,beforeRedirect:n,transport:n,httpAgent:n,httpsAgent:n,cancelToken:n,socketPath:n,allowedSocketPaths:n,responseEncoding:n,validateStatus:u,headers:(d,m,f)=>r(Yx(d),Yx(m),f,!0)};return v.forEach(VR({...e,...t}),function(m){if(m==="__proto__"||m==="constructor"||m==="prototype")return;let f=v.hasOwnProp(i,m)?i[m]:r,h=v.hasOwnProp(e,m)?e[m]:void 0,L=v.hasOwnProp(t,m)?t[m]:void 0,y=f(h,L,m);v.isUndefined(y)&&f!==u||(a[m]=y)}),v.hasOwnProp(t,"validateStatus")&&v.isUndefined(t.validateStatus)&&s("validateStatusUndefinedResolves")===!1&&(v.hasOwnProp(e,"validateStatus")?a.validateStatus=o(void 0,e.validateStatus):delete a.validateStatus),a}var jR=["content-type","content-length"];function wp(e,t,a){if(a!=="content-only"){e.set(t);return}Object.entries(t||{}).forEach(([o,r])=>{jR.includes(o.toLowerCase())&&e.set(o,r)})}var XR=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16)));function QR(e){let t=Ga({},e),a=f=>v.hasOwnProp(t,f)?t[f]:void 0,o=a("data"),r=a("withXSRFToken"),l=a("xsrfHeaderName"),n=a("xsrfCookieName"),s=a("headers"),u=a("auth"),i=a("baseURL"),d=a("allowAbsoluteUrls"),m=a("url");if(t.headers=s=Je.from(s),t.url=Zs(tu(i,m,d,t),a("params"),a("paramsSerializer")),u){let f=v.getSafeProp(u,"username")||"",h=v.getSafeProp(u,"password")||"";try{s.set("Authorization","Basic "+btoa(f+":"+(h?XR(h):"")))}catch(L){throw P.from(L,P.ERR_BAD_OPTION_VALUE,e)}}if(v.isFormData(o)&&(Ge.hasStandardBrowserEnv||Ge.hasStandardBrowserWebWorkerEnv||v.isReactNative(o)?s.setContentType(void 0):v.isFunction(o.getHeaders)&&wp(s,o.getHeaders(),a("formDataHeaderPolicy"))),Ge.hasStandardBrowserEnv&&(v.isFunction(r)&&(r=r(t)),r===!0||r==null&&Xx(t.url))){let h=l&&n&&Qx.read(n);h&&s.set(l,h)}return t}var Tc=QR;var WR=typeof XMLHttpRequest<"u",Kx=WR&&function(e){return new Promise(function(a,o){let r=Tc(e),l=r.data,n=Je.from(r.headers).normalize(),{responseType:s,onUploadProgress:u,onDownloadProgress:i}=r,d,m,f,h,L;function y(){h&&h(),L&&L(),r.cancelToken&&r.cancelToken.unsubscribe(d),r.signal&&r.signal.removeEventListener("abort",d)}let S=new XMLHttpRequest;S.open(r.method.toUpperCase(),r.url,!0),S.timeout=r.timeout;function c(){if(!S)return;let g=Je.from("getAllResponseHeaders"in S&&S.getAllResponseHeaders()),k={data:!s||s==="text"||s==="json"?S.responseText:S.response,status:S.status,statusText:S.statusText,headers:g,config:e,request:S};eu(function(I){a(I),y()},function(I){o(I),y()},k),S=null}"onloadend"in S?S.onloadend=c:S.onreadystatechange=function(){!S||S.readyState!==4||S.status===0&&!(S.responseURL&&S.responseURL.startsWith("file:"))||setTimeout(c)},S.onabort=function(){S&&(o(new P("Request aborted",P.ECONNABORTED,e,S)),y(),S=null)},S.onerror=function(x){let k=x&&x.message?x.message:"Network Error",R=new P(k,P.ERR_NETWORK,e,S);R.event=x||null,o(R),y(),S=null},S.ontimeout=function(){let x=r.timeout?"timeout of "+r.timeout+"ms exceeded":"timeout exceeded",k=r.transitional||kn;r.timeoutErrorMessage&&(x=r.timeoutErrorMessage),o(new P(x,k.clarifyTimeoutError?P.ETIMEDOUT:P.ECONNABORTED,e,S)),y(),S=null},l===void 0&&n.setContentType(null),"setRequestHeader"in S&&v.forEach(Ic(n),function(x,k){S.setRequestHeader(k,x)}),v.isUndefined(r.withCredentials)||(S.withCredentials=!!r.withCredentials),s&&s!=="json"&&(S.responseType=r.responseType),i&&([f,L]=bn(i,!0),S.addEventListener("progress",f)),u&&S.upload&&([m,h]=bn(u),S.upload.addEventListener("progress",m),S.upload.addEventListener("loadend",h)),(r.cancelToken||r.signal)&&(d=g=>{S&&(o(!g||g.type?new ao(null,e,S):g),S.abort(),y(),S=null)},r.cancelToken&&r.cancelToken.subscribe(d),r.signal&&(r.signal.aborted?d():r.signal.addEventListener("abort",d)));let p=xp(r.url);if(p&&!Ge.protocols.includes(p)){o(new P("Unsupported protocol "+p+":",P.ERR_BAD_REQUEST,e)),y();return}S.send(l||null)})};var YR=(e,t)=>{if(e=e?e.filter(Boolean):[],!t&&!e.length)return;let a=new AbortController,o=!1,r=function(u){if(!o){o=!0,n();let i=u instanceof Error?u:this.reason;a.abort(i instanceof P?i:new ao(i instanceof Error?i.message:i))}},l=t&&setTimeout(()=>{l=null,r(new P(`timeout of ${t}ms exceeded`,P.ETIMEDOUT))},t),n=()=>{e&&(l&&clearTimeout(l),l=null,e.forEach(u=>{u.unsubscribe?u.unsubscribe(r):u.removeEventListener("abort",r)}),e=null)};e.forEach(u=>{if(!o){if(u.aborted){r.call(u);return}u.addEventListener("abort",r,{once:!0})}});let{signal:s}=a;return s.unsubscribe=()=>v.asap(n),s},Zx=YR;var KR=function*(e,t){let a=e.byteLength;if(!t||a<t){yield e;return}let o=0,r;for(;o<a;)r=o+t,yield e.slice(o,r),o=r},ZR=async function*(e,t){for await(let a of JR(e))yield*KR(a,t)},JR=async function*(e){if(e[Symbol.asyncIterator]){yield*e;return}let t=e.getReader();try{for(;;){let{done:a,value:o}=await t.read();if(a)break;yield o}}finally{await t.cancel()}},Rp=(e,t,a,o)=>{let r=ZR(e,t),l=0,n,s=u=>{n||(n=!0,o&&o(u))};return new ReadableStream({async pull(u){try{let{done:i,value:d}=await r.next();if(i){s(),u.close();return}let m=d.byteLength;if(a){let f=l+=m;a(f)}u.enqueue(new Uint8Array(d))}catch(i){throw s(i),i}},cancel(u){return s(u),r.return()}},{highWaterMark:2})};var Jx=e=>e>=48&&e<=57||e>=65&&e<=70||e>=97&&e<=102,eS=(e,t,a)=>t+2<a&&Jx(e.charCodeAt(t+1))&&Jx(e.charCodeAt(t+2)),$x=e=>e<=57?e-48:(e&223)-55,$R=e=>e>=65&&e<=90||e>=97&&e<=122||e>=48&&e<=57||e===43||e===47||e===45||e===95,eA=e=>e===9||e===10||e===12||e===13||e===32,tA=e=>{let t=Math.floor(e/4),a=e%4;return t*3+(a===2?1:a===3?2:0)},aA=e=>{let t=e.length,a=0;return t>0&&e.charCodeAt(t-1)===61&&(a++,t>1&&e.charCodeAt(t-2)===61&&a++),Math.floor((t-a)*3/4)},oA=e=>{let t=e.length,a=0,o=0,r=!1;for(let l=0;l<t;l++){let n=e.charCodeAt(l);if(n===37&&eS(e,l,t)&&(n=$x(e.charCodeAt(l+1))*16+$x(e.charCodeAt(l+2)),l+=2),!eA(n)){if(n===61){o++;continue}if(!$R(n)||o>0){r=!0;continue}a++}}return r||o>2||o>0&&(a+o)%4!==0||a%4===1?aA(e):tA(a)},rA=(e,t)=>{if(!e||typeof e!="string"||!e.startsWith("data:"))return 0;let a=e.indexOf(",");if(a<0)return 0;let o=e.slice(5,a),r=e.slice(a+1);if(/;base64/i.test(o))return t(r);let n=0;for(let s=0,u=r.length;s<u;s++){let i=r.charCodeAt(s);if(i===37&&eS(r,s,u))n+=1,s+=2;else if(i<128)n+=1;else if(i<2048)n+=2;else if(i>=55296&&i<=56319&&s+1<u){let d=r.charCodeAt(s+1);d>=56320&&d<=57343?(n+=4,s++):n+=3}else n+=3}return n};function Ap(e){let t=typeof e=="string"?e.indexOf("#"):-1;return rA(t===-1?e:e.slice(0,t),oA)}var xn="1.19.0";var tS=64*1024,{isFunction:Ec}=v,lA=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16))),aS=e=>{if(!v.isString(e))return e;try{return decodeURIComponent(e)}catch{return e}},oS=(e,...t)=>{try{return!!e(...t)}catch{return!1}},nA=e=>{let t=e.indexOf("://"),a=e;return t!==-1&&(a=a.slice(t+3)),a.includes("@")||a.includes(":")},sA=e=>{let t=v.global!==void 0&&v.global!==null?v.global:globalThis,{ReadableStream:a,TextEncoder:o}=t;e=v.merge.call({skipUndefined:!0},{Request:t.Request,Response:t.Response},e);let{fetch:r,Request:l,Response:n}=e,s=r?Ec(r):typeof fetch=="function",u=Ec(l),i=Ec(n);if(!s)return!1;let d=s&&Ec(a),m=s&&(typeof o=="function"?(c=>p=>c.encode(p))(new o):async c=>new Uint8Array(await new l(c).arrayBuffer())),f=u&&d&&oS(()=>{let c=!1,p=new l(Ge.origin,{body:new a,method:"POST",get duplex(){return c=!0,"half"}}),g=p.headers.has("Content-Type");return p.body!=null&&p.body.cancel(),c&&!g}),h=i&&d&&oS(()=>v.isReadableStream(new n("").body)),L={stream:h&&(c=>c.body)};s&&["text","arrayBuffer","blob","formData","stream"].forEach(c=>{!L[c]&&(L[c]=(p,g)=>{let x=p&&p[c];if(x)return x.call(p);throw new P(`Response type '${c}' is not supported`,P.ERR_NOT_SUPPORT,g)})});let y=async c=>{if(c==null)return 0;if(v.isBlob(c))return c.size;if(v.isSpecCompliantForm(c))return(await new l(Ge.origin,{method:"POST",body:c}).arrayBuffer()).byteLength;if(v.isArrayBufferView(c)||v.isArrayBuffer(c))return c.byteLength;if(v.isURLSearchParams(c)&&(c=c+""),v.isString(c))return(await m(c)).byteLength},S=async(c,p)=>{let g=v.toFiniteNumber(c.getContentLength());return g??y(p)};return async c=>{let{url:p,method:g,data:x,signal:k,cancelToken:R,timeout:I,onDownloadProgress:w,onUploadProgress:B,responseType:_,headers:W,withCredentials:H="same-origin",fetchOptions:O,maxContentLength:ee,maxBodyLength:oe}=Tc(c),Q=v.isNumber(ee)&&ee>-1,Re=v.isNumber(oe)&&oe>-1,z=V=>v.hasOwnProp(c,V)?c[V]:void 0,Bt=r||fetch;_=_?(_+"").toLowerCase():"text";let ge=Zx([k,R&&R.toAbortSignal()],I),G=null,Xe=ge&&ge.unsubscribe&&(()=>{ge.unsubscribe()}),Y,ve=null,xt=()=>new P("Request body larger than maxBodyLength limit",P.ERR_BAD_REQUEST,c,G);try{let V,K=z("auth");if(K){let F=v.getSafeProp(K,"username")||"",lt=v.getSafeProp(K,"password")||"";V={username:F,password:lt}}if(nA(p)){let F=new URL(p,Ge.origin);if(!V&&(F.username||F.password)){let lt=aS(F.username),$=aS(F.password);V={username:lt,password:$}}(F.username||F.password)&&(F.username="",F.password="",p=F.href)}if(V&&(W.delete("authorization"),W.set("Authorization","Basic "+btoa(lA((V.username||"")+":"+(V.password||""))))),Q&&typeof p=="string"&&p.startsWith("data:")&&Ap(p)>ee)throw new P("maxContentLength size of "+ee+" exceeded",P.ERR_BAD_RESPONSE,c,G);if(Re&&g!=="get"&&g!=="head"){let F=await y(x);if(typeof F=="number"&&isFinite(F)&&(Y=F,F>oe))throw xt()}let me=Re&&(v.isReadableStream(x)||v.isStream(x)),Ee=(F,lt,$)=>Rp(F,tS,Qe=>{if(Re&&Qe>oe)throw ve=xt();lt&&lt(Qe)},$);if(f&&g!=="get"&&g!=="head"&&(B||me)){if(Y=Y??await S(W,x),Y!==0||me){let F=new l(p,{method:"POST",body:x,duplex:"half"}),lt;if(v.isFormData(x)&&(lt=F.headers.get("content-type"))&&W.setContentType(lt),F.body){let[$,Qe]=B&&Sp(Y,bn(Lp(B)))||[];x=Ee(F.body,$,Qe)}}}else if(me&&!u&&d&&g!=="get"&&g!=="head")x=Ee(x);else if(me&&u&&!f&&g!=="get"&&g!=="head")throw new P("Stream request bodies are not supported by the current fetch implementation",P.ERR_NOT_SUPPORT,c,G);v.isString(H)||(H=H?"include":"omit");let Ve=u&&"credentials"in l.prototype;if(v.isFormData(x)){let F=W.getContentType();F&&/^multipart\/form-data/i.test(F)&&!/boundary=/i.test(F)&&W.delete("content-type")}W.set("User-Agent","axios/"+xn,!1);let ze={...O,signal:ge,method:g.toUpperCase(),headers:Ic(W.normalize()),body:x,duplex:"half",credentials:Ve?H:void 0};G=u&&new l(p,ze);let Ae=await(u?Bt(G,O):Bt(p,ze)),Ft=Je.from(Ae.headers);if(Q){let F=v.toFiniteNumber(Ft.getContentLength());if(F!=null&&F>ee)throw new P("maxContentLength size of "+ee+" exceeded",P.ERR_BAD_RESPONSE,c,G)}let pt=h&&(_==="stream"||_==="response");if(h&&Ae.body&&(w||Q||pt&&Xe)){let F={};["status","statusText","headers"].forEach(_e=>{F[_e]=Ae[_e]});let lt=v.toFiniteNumber(Ft.getContentLength()),[$,Qe]=w&&Sp(lt,bn(Lp(w),!0))||[],Oe=0,et=_e=>{if(Q&&(Oe=_e,Oe>ee))throw new P("maxContentLength size of "+ee+" exceeded",P.ERR_BAD_RESPONSE,c,G);$&&$(_e)};Ae=new n(Rp(Ae.body,tS,et,()=>{Qe&&Qe(),Xe&&Xe()}),F)}_=_||"text";let St=await L[v.findKey(L,_)||"text"](Ae,c);if(Q&&!h&&!pt){let F;if(St!=null&&(typeof St.byteLength=="number"?F=St.byteLength:typeof St.size=="number"?F=St.size:typeof St=="string"&&(F=typeof o=="function"?new o().encode(St).byteLength:St.length)),typeof F=="number"&&F>ee)throw new P("maxContentLength size of "+ee+" exceeded",P.ERR_BAD_RESPONSE,c,G)}return!pt&&Xe&&Xe(),await new Promise((F,lt)=>{eu(F,lt,{data:St,headers:Je.from(Ae.headers),status:Ae.status,statusText:Ae.statusText,config:c,request:G})})}catch(V){if(Xe&&Xe(),ge&&ge.aborted&&ge.reason instanceof P){let K=ge.reason;throw K.config=c,G&&(K.request=G),V!==K&&Object.defineProperty(K,"cause",{__proto__:null,value:V,writable:!0,enumerable:!1,configurable:!0}),K}if(ve)throw G&&!ve.request&&(ve.request=G),ve;if(V instanceof P)throw G&&!V.request&&(V.request=G),V;if(V&&V.name==="TypeError"&&/Load failed|fetch/i.test(V.message)){let K=new P("Network Error",P.ERR_NETWORK,c,G,V&&V.response);throw Object.defineProperty(K,"cause",{__proto__:null,value:V.cause||V,writable:!0,enumerable:!1,configurable:!0}),K}throw P.from(V,V&&V.code,c,G,V&&V.response)}}},uA=new Map,Tp=e=>{let t=e&&e.env||{},{fetch:a,Request:o,Response:r}=t,l=[o,r,a],n=l.length,s=n,u,i,d=uA;for(;s--;)u=l[s],i=d.get(u),i===void 0&&d.set(u,i=s?new Map:sA(t)),d=i;return i},nM=Tp();var Ep={http:ir,xhr:Kx,fetch:{get:Tp}};v.forEach(Ep,(e,t)=>{if(e){try{Object.defineProperty(e,"name",{__proto__:null,value:t})}catch{}Object.defineProperty(e,"adapterName",{__proto__:null,value:t})}});var rS=e=>`- ${e}`,cA=e=>v.isFunction(e)||e===null||e===!1;function dA(e,t){e=v.isArray(e)?e:[e];let{length:a}=e,o,r,l={};for(let n=0;n<a;n++){o=e[n];let s;if(r=o,!cA(o)&&(r=Ep[(s=String(o)).toLowerCase()],r===void 0))throw new P(`Unknown adapter '${s}'`);if(r&&(v.isFunction(r)||(r=r.get(t))))break;l[s||"#"+n]=r}if(!r){let n=Object.entries(l).map(([u,i])=>`adapter ${u} `+(i===!1?"is not supported by the environment":"is not available in the build")),s=a?n.length>1?`since :
`+n.map(rS).join(`
`):" "+rS(n[0]):"as no adapter specified";throw new P("There is no suitable adapter to dispatch the request "+s,P.ERR_NOT_SUPPORT)}return r}var Dc={getAdapter:dA,adapters:Ep};function Dp(e){if(e.cancelToken&&e.cancelToken.throwIfRequested(),e.signal&&e.signal.aborted)throw new ao(null,e)}function au(e){return Dp(e),e.headers=Je.from(e.headers),e.data=Js.call(e,e.transformRequest),["post","put","patch"].indexOf(e.method)!==-1&&e.headers.setContentType("application/x-www-form-urlencoded",!1),Dc.getAdapter(e.adapter||vn.adapter,e)(e).then(function(o){Dp(e),e.response=o;try{o.data=Js.call(e,e.transformResponse,o)}finally{delete e.response}return o.headers=Je.from(o.headers),o},function(o){if(!$s(o)&&(Dp(e),o&&o.response)){e.response=o.response;try{o.response.data=Js.call(e,e.transformResponse,o.response)}finally{delete e.response}o.response.headers=Je.from(o.response.headers)}return Promise.reject(o)})}var Mc={};["object","boolean","number","function","string","symbol"].forEach((e,t)=>{Mc[e]=function(o){return typeof o===e||"a"+(t<1?"n ":" ")+e}});var lS={};Mc.transitional=function(t,a,o){function r(l,n){return"[Axios v"+xn+"] Transitional option '"+l+"'"+n+(o?". "+o:"")}return(l,n,s)=>{if(t===!1)throw new P(r(n," has been removed"+(a?" in "+a:"")),P.ERR_DEPRECATED);return a&&!lS[n]&&(lS[n]=!0,console.warn(r(n," has been deprecated since v"+a+" and will be removed in the near future"))),t?t(l,n,s):!0}};Mc.spelling=function(t){return(a,o)=>(console.warn(`${o} is likely a misspelling of ${t}`),!0)};function fA(e,t,a){if(typeof e!="object"||e===null)throw new P("options must be an object",P.ERR_BAD_OPTION_VALUE);let o=Object.keys(e),r=o.length;for(;r-- >0;){let l=o[r],n=Object.prototype.hasOwnProperty.call(t,l)?t[l]:void 0;if(n){let s=e[l],u=s===void 0||n(s,l,e);if(u!==!0)throw new P("option "+l+" must be "+u,P.ERR_BAD_OPTION_VALUE);continue}if(a!==!0)throw new P("Unknown option "+l,P.ERR_BAD_OPTION)}}var ou={assertOptions:fA,validators:Mc};var zt=ou.validators,Sn=class{constructor(t){this.defaults=t||{},this.interceptors={request:new pp,response:new pp}}async request(t,a){try{return await this._request(t,a)}catch(o){if(o instanceof Error){let r={};Error.captureStackTrace?Error.captureStackTrace(r):r=new Error;let l=(()=>{if(!r.stack)return"";let n=r.stack.indexOf(`
`);return n===-1?"":r.stack.slice(n+1)})();try{if(!o.stack)o.stack=l;else if(l){let n=l.indexOf(`
`),s=n===-1?-1:l.indexOf(`
`,n+1),u=s===-1?"":l.slice(s+1);String(o.stack).endsWith(u)||(o.stack+=`
`+l)}}catch{}}throw o}}_request(t,a){typeof t=="string"?(a=a||{},a.url=t):a=t||{},a=Ga(this.defaults,a);let{transitional:o,paramsSerializer:r,headers:l}=a;o!==void 0&&ou.assertOptions(o,{silentJSONParsing:zt.transitional(zt.boolean),forcedJSONParsing:zt.transitional(zt.boolean),clarifyTimeoutError:zt.transitional(zt.boolean),legacyInterceptorReqResOrdering:zt.transitional(zt.boolean),advertiseZstdAcceptEncoding:zt.transitional(zt.boolean),validateStatusUndefinedResolves:zt.transitional(zt.boolean)},!1),r!=null&&(v.isFunction(r)?a.paramsSerializer={serialize:r}:ou.assertOptions(r,{encode:zt.function,serialize:zt.function},!0)),a.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?a.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:a.allowAbsoluteUrls=!0),ou.assertOptions(a,{baseUrl:zt.spelling("baseURL"),withXsrfToken:zt.spelling("withXSRFToken")},!0),a.method=(a.method||this.defaults.method||"get").toLowerCase();let n=l&&v.merge(l.common,l[a.method]);l&&v.forEach(["delete","get","head","post","put","patch","query","common"],L=>{delete l[L]}),a.headers=Je.concat(n,l);let s=[],u=!0;this.interceptors.request.forEach(function(y){if(typeof y.runWhen=="function"&&y.runWhen(a)===!1)return;u=u&&y.synchronous;let S=a.transitional||kn;S&&S.legacyInterceptorReqResOrdering?s.unshift(y.fulfilled,y.rejected):s.push(y.fulfilled,y.rejected)});let i=[];this.interceptors.response.forEach(function(y){i.push(y.fulfilled,y.rejected)});let d,m=0,f;if(!u){let L=[au.bind(this),void 0];for(L.unshift(...s),L.push(...i),f=L.length,d=Promise.resolve(a);m<f;)d=d.then(L[m++],L[m++]);return d}f=s.length;let h=a;for(;m<f;){let L=s[m++],y=s[m++];try{h=L?L(h):h}catch(S){if(!y){d=Promise.reject(S);break}try{let c=y.call(this,S);v.isThenable(c)&&(d=Promise.resolve(c).then(()=>au.call(this,h)))}catch(c){d=Promise.reject(c)}break}}if(!d)try{d=au.call(this,h)}catch(L){d=Promise.reject(L)}for(m=0,f=i.length;m<f;)d=d.then(i[m++],i[m++]);return d}getUri(t){t=Ga(this.defaults,t);let a=tu(t.baseURL,t.url,t.allowAbsoluteUrls,t);return Zs(a,t.params,t.paramsSerializer)}};v.forEach(["delete","get","head","options"],function(t){Sn.prototype[t]=function(a,o){return this.request(Ga(o||{},{method:t,url:a,data:o&&v.hasOwnProp(o,"data")?o.data:void 0}))}});v.forEach(["post","put","patch","query"],function(t){function a(o){return function(l,n,s){return this.request(Ga(s||{},{method:t,headers:o?{"Content-Type":"multipart/form-data"}:{},url:l,data:n}))}}Sn.prototype[t]=a(),t!=="query"&&(Sn.prototype[t+"Form"]=a(!0))});var ru=Sn;var Mp=class e{constructor(t){if(typeof t!="function")throw new TypeError("executor must be a function.");let a;this.promise=new Promise(function(l){a=l});let o=this;this.promise.then(r=>{if(!o._listeners)return;let l=o._listeners.length;for(;l-- >0;)o._listeners[l](r);o._listeners=null}),this.promise.then=r=>{let l,n=new Promise(s=>{o.subscribe(s),l=s}).then(r);return n.cancel=function(){o.unsubscribe(l)},n},t(function(l,n,s){o.reason||(o.reason=new ao(l,n,s),a(o.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(t){if(this.reason){t(this.reason);return}this._listeners?this._listeners.push(t):this._listeners=[t]}unsubscribe(t){if(!this._listeners)return;let a=this._listeners.indexOf(t);a!==-1&&this._listeners.splice(a,1)}toAbortSignal(){let t=new AbortController,a=o=>{t.abort(o)};return this.subscribe(a),t.signal.unsubscribe=()=>this.unsubscribe(a),t.signal}static source(){let t;return{token:new e(function(r){t=r}),cancel:t}}},nS=Mp;function Op(e){return function(a){return e.apply(null,a)}}function Bp(e){return v.isObject(e)&&e.isAxiosError===!0}var Pp={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(Pp).forEach(([e,t])=>{Pp[t]=e});var sS=Pp;function uS(e){let t=new ru(e),a=js(ru.prototype.request,t);return v.extend(a,ru.prototype,t,{allOwnKeys:!0}),v.extend(a,t,null,{allOwnKeys:!0}),a.create=function(r){return uS(Ga(e,r))},a}var ft=uS(vn);ft.Axios=ru;ft.CanceledError=ao;ft.CancelToken=nS;ft.isCancel=$s;ft.VERSION=xn;ft.toFormData=cr;ft.AxiosError=P;ft.Cancel=ft.CanceledError;ft.all=function(t){return Promise.all(t)};ft.spread=Op;ft.isAxiosError=Bp;ft.mergeConfig=Ga;ft.AxiosHeaders=Je;ft.formToJSON=e=>Ac(v.isHTMLForm(e)?new FormData(e):e);ft.getAdapter=Dc.getAdapter;ft.HttpStatusCode=sS;ft.default=ft;var Oc=ft;var{Axios:oO,AxiosError:rO,CanceledError:lO,isCancel:nO,CancelToken:sO,VERSION:uO,all:iO,Cancel:cO,isAxiosError:dO,spread:fO,toFormData:mO,AxiosHeaders:pO,HttpStatusCode:hO,formToJSON:gO,getAdapter:kO,mergeConfig:yO,create:vO}=Oc;var Xt=Oc.create({baseURL:"/",withCredentials:!0,timeout:2e4});Xt.interceptors.request.use(e=>{let t=new URL(e.url??"",window.location.origin);if(t.origin!==window.location.origin||!t.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("\u76D8\u70B9\u63A5\u53E3\u5730\u5740\u65E0\u6548");return e});Xt.interceptors.response.use(e=>e,e=>((e?.response?.status===401||e?.response?.status===403&&e?.config?.method==="get")&&(String(e?.config?.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:e.response.status}))),Promise.reject(e)));function Da(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let e=crypto.getRandomValues(new Uint8Array(16));e[6]=e[6]&15|64,e[8]=e[8]&63|128;let t=Array.from(e,a=>a.toString(16).padStart(2,"0")).join("");return[t.slice(0,8),t.slice(8,12),t.slice(12,16),t.slice(16,20),t.slice(20)].join("-")}function Ma(e,t,a){return!e.effectiveAuthorization||e.stocktakeReadOnly&&t!=="read"&&t!=="export"?!1:a?Hh(e,{module:"stocktake",action:t,building:a.building,specialty:a.specialty}).allowed:Fh(e,{module:"stocktake",action:t})}function To(e,t,a){return Ma(e,t)&&a.every(o=>Ma(e,t,o.inventory))}function Bc(e,t){if(!t?.latestBulk)return!1;let a=t.latestBulk.recordIds;if(!a)return To(e,"delete",t.lines);if(a.length!==t.latestBulk.count||new Set(a).size!==a.length)return!1;let o=a.map(r=>t.lines.find(l=>l.inventory.recordId===r));return o.every(r=>!!r)&&To(e,"delete",o)}var D=M(ae(),1);var Nc=M(ae());var iS=e=>e.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),mA=e=>e.replace(/^([A-Z])|[\s-_]+(\w)/g,(t,a,o)=>o?o.toUpperCase():a.toLowerCase()),Np=e=>{let t=mA(e);return t.charAt(0).toUpperCase()+t.slice(1)},Pc=(...e)=>e.filter((t,a,o)=>!!t&&t.trim()!==""&&o.indexOf(t)===a).join(" ").trim(),cS=e=>{for(let t in e)if(t.startsWith("aria-")||t==="role"||t==="title")return!0};var lu=M(ae());var dS={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"};var fS=(0,lu.forwardRef)(({color:e="currentColor",size:t=24,strokeWidth:a=2,absoluteStrokeWidth:o,className:r="",children:l,iconNode:n,...s},u)=>(0,lu.createElement)("svg",{ref:u,...dS,width:t,height:t,stroke:e,strokeWidth:o?Number(a)*24/Number(t):a,className:Pc("lucide",r),...!l&&!cS(s)&&{"aria-hidden":"true"},...s},[...n.map(([i,d])=>(0,lu.createElement)(i,d)),...Array.isArray(l)?l:[l]]));var be=(e,t)=>{let a=(0,Nc.forwardRef)(({className:o,...r},l)=>(0,Nc.createElement)(fS,{ref:l,iconNode:t,className:Pc(`lucide-${iS(Np(e))}`,`lucide-${e}`,o),...r}));return a.displayName=Np(e),a};var pA=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],nu=be("arrow-left",pA);var hA=[["path",{d:"M10.268 21a2 2 0 0 0 3.464 0",key:"vwvbt9"}],["path",{d:"M22 8c0-2.3-.8-4.3-2-6",key:"5bb3ad"}],["path",{d:"M3.262 15.326A1 1 0 0 0 4 17h16a1 1 0 0 0 .74-1.673C19.41 13.956 18 12.499 18 8A6 6 0 0 0 6 8c0 4.499-1.411 5.956-2.738 7.326",key:"11g9vi"}],["path",{d:"M4 2C2.8 3.7 2 5.7 2 8",key:"tap9e0"}]],su=be("bell-ring",hA);var gA=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],uu=be("camera",gA);var kA=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Jr=be("chevron-left",kA);var yA=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],$r=be("chevron-right",yA);var vA=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],dr=be("clipboard-check",vA);var bA=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],iu=be("download",bA);var xA=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],cu=be("image-off",xA);var SA=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],du=be("images",SA);var LA=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],fu=be("list-restart",LA);var CA=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],_t=be("loader-circle",CA);var IA=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],mu=be("refresh-cw",IA);var wA=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],pu=be("rotate-cw",wA);var RA=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],hu=be("search",RA);var AA=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],el=be("x",AA);var tl=M(ae(),1);var al=M(se(),1),Up=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:dt("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",e),...t}));Up.displayName="Card";var qp=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:dt("flex flex-col space-y-1.5 p-6",e),...t}));qp.displayName="CardHeader";var TA=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:dt("text-2xl font-semibold leading-none tracking-tight",e),...t}));TA.displayName="CardTitle";var EA=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:dt("text-sm text-muted-foreground",e),...t}));EA.displayName="CardDescription";var DA=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:dt("p-6 pt-0",e),...t}));DA.displayName="CardContent";var MA=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:dt("flex items-center p-6 pt-0",e),...t}));MA.displayName="CardFooter";var mS=M(se(),1),OA=vc("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function ol({className:e,variant:t,color:a,asChild:o=!1,...r}){return(0,mS.jsx)(o?yc:"span",{"data-slot":"badge",className:dt(OA({variant:t,color:a}),e),...r})}var ul=M(ae(),1),D0=M(Vn(),1);var Me=M(ae(),1);var DB=!!(typeof window<"u"&&window.document&&window.document.createElement);function oo(e,t,{checkForDefaultPrevented:a=!0}={}){return function(r){if(e?.(r),a===!1||!r.defaultPrevented)return t?.(r)}}var Oa=M(ae(),1),zp=M(se(),1);function pS(e,t){let a=Oa.createContext(t),o=l=>{let{children:n,...s}=l,u=Oa.useMemo(()=>s,Object.values(s));return(0,zp.jsx)(a.Provider,{value:u,children:n})};o.displayName=e+"Provider";function r(l){let n=Oa.useContext(a);if(n)return n;if(t!==void 0)return t;throw new Error(`\`${l}\` must be used within \`${e}\``)}return[o,r]}function hS(e,t=[]){let a=[];function o(l,n){let s=Oa.createContext(n),u=a.length;a=[...a,n];let i=m=>{let{scope:f,children:h,...L}=m,y=f?.[e]?.[u]||s,S=Oa.useMemo(()=>L,Object.values(L));return(0,zp.jsx)(y.Provider,{value:S,children:h})};i.displayName=l+"Provider";function d(m,f){let h=f?.[e]?.[u]||s,L=Oa.useContext(h);if(L)return L;if(n!==void 0)return n;throw new Error(`\`${m}\` must be used within \`${l}\``)}return[i,d]}let r=()=>{let l=a.map(n=>Oa.createContext(n));return function(s){let u=s?.[e]||l;return Oa.useMemo(()=>({[`__scope${e}`]:{...s,[e]:u}}),[s,u])}};return r.scopeName=e,[o,BA(r,...t)]}function BA(...e){let t=e[0];if(e.length===1)return t;let a=()=>{let o=e.map(r=>({useScope:r(),scopeName:r.scopeName}));return function(l){let n=o.reduce((s,{useScope:u,scopeName:i})=>{let m=u(l)[`__scope${i}`];return{...s,...m}},{});return Oa.useMemo(()=>({[`__scope${t.scopeName}`]:n}),[n])}};return a.scopeName=t.scopeName,a}var _p=M(ae(),1);var gS=M(ae(),1),Eo=globalThis?.document?gS.useLayoutEffect:()=>{};var PA=_p[" useId ".trim().toString()]||(()=>{}),NA=0;function Uc(e){let[t,a]=_p.useState(PA());return Eo(()=>{e||a(o=>o??String(NA++))},[e]),e||(t?`radix-${t}`:"")}var Ba=M(ae(),1);var qc=M(ae(),1);var UA=Ba[" useInsertionEffect ".trim().toString()]||Eo;function kS({prop:e,defaultProp:t,onChange:a=()=>{},caller:o}){let[r,l,n]=qA({defaultProp:t,onChange:a}),s=e!==void 0,u=s?e:r;{let d=Ba.useRef(e!==void 0);Ba.useEffect(()=>{let m=d.current;m!==s&&console.warn(`${o} is changing from ${m?"controlled":"uncontrolled"} to ${s?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),d.current=s},[s,o])}let i=Ba.useCallback(d=>{if(s){let m=zA(d)?d(e):d;m!==e&&n.current?.(m)}else l(d)},[s,e,l,n]);return[u,i]}function qA({defaultProp:e,onChange:t}){let[a,o]=Ba.useState(e),r=Ba.useRef(a),l=Ba.useRef(t);return UA(()=>{l.current=t},[t]),Ba.useEffect(()=>{r.current!==a&&(l.current?.(a),r.current=a)},[a,r]),[a,o,l]}function zA(e){return typeof e=="function"}var qB=Symbol("RADIX:SYNC_STATE");var je=M(ae(),1);var vS=M(ae(),1),bS=M(Vn(),1);var yt=M(ae(),1);var zc=M(se(),1);function yS(e){let t=_A(e),a=yt.forwardRef((o,r)=>{let{children:l,...n}=o,s=yt.Children.toArray(l),u=s.find(FA);if(u){let i=u.props.children,d=s.map(m=>m===u?yt.Children.count(i)>1?yt.Children.only(null):yt.isValidElement(i)?i.props.children:null:m);return(0,zc.jsx)(t,{...n,ref:r,children:yt.isValidElement(i)?yt.cloneElement(i,void 0,d):null})}return(0,zc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function _A(e){let t=yt.forwardRef((a,o)=>{let{children:r,...l}=a;if(yt.isValidElement(r)){let n=VA(r),s=GA(l,r.props);return r.type!==yt.Fragment&&(s.ref=o?Qr(o,n):n),yt.cloneElement(r,s)}return yt.Children.count(r)>1?yt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var HA=Symbol("radix.slottable");function FA(e){return yt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===HA}function GA(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function VA(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var xS=M(se(),1),jA=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],ka=jA.reduce((e,t)=>{let a=yS(`Primitive.${t}`),o=vS.forwardRef((r,l)=>{let{asChild:n,...s}=r,u=n?a:t;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,xS.jsx)(u,{...s,ref:l})});return o.displayName=`Primitive.${t}`,{...e,[t]:o}},{});function SS(e,t){e&&bS.flushSync(()=>e.dispatchEvent(t))}var Ln=M(ae(),1);function fr(e){let t=Ln.useRef(e);return Ln.useEffect(()=>{t.current=e}),Ln.useMemo(()=>(...a)=>t.current?.(...a),[])}var LS=M(ae(),1);function CS(e,t=globalThis?.document){let a=fr(e);LS.useEffect(()=>{let o=r=>{r.key==="Escape"&&a(r)};return t.addEventListener("keydown",o,{capture:!0}),()=>t.removeEventListener("keydown",o,{capture:!0})},[a,t])}var Fp=M(se(),1),XA="DismissableLayer",Hp="dismissableLayer.update",QA="dismissableLayer.pointerDownOutside",WA="dismissableLayer.focusOutside",IS,RS=je.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Gp=je.forwardRef((e,t)=>{let{disableOutsidePointerEvents:a=!1,onEscapeKeyDown:o,onPointerDownOutside:r,onFocusOutside:l,onInteractOutside:n,onDismiss:s,...u}=e,i=je.useContext(RS),[d,m]=je.useState(null),f=d?.ownerDocument??globalThis?.document,[,h]=je.useState({}),L=Ha(t,I=>m(I)),y=Array.from(i.layers),[S]=[...i.layersWithOutsidePointerEventsDisabled].slice(-1),c=y.indexOf(S),p=d?y.indexOf(d):-1,g=i.layersWithOutsidePointerEventsDisabled.size>0,x=p>=c,k=ZA(I=>{let w=I.target,B=[...i.branches].some(_=>_.contains(w));!x||B||(r?.(I),n?.(I),I.defaultPrevented||s?.())},f),R=JA(I=>{let w=I.target;[...i.branches].some(_=>_.contains(w))||(l?.(I),n?.(I),I.defaultPrevented||s?.())},f);return CS(I=>{p===i.layers.size-1&&(o?.(I),!I.defaultPrevented&&s&&(I.preventDefault(),s()))},f),je.useEffect(()=>{if(d)return a&&(i.layersWithOutsidePointerEventsDisabled.size===0&&(IS=f.body.style.pointerEvents,f.body.style.pointerEvents="none"),i.layersWithOutsidePointerEventsDisabled.add(d)),i.layers.add(d),wS(),()=>{a&&i.layersWithOutsidePointerEventsDisabled.size===1&&(f.body.style.pointerEvents=IS)}},[d,f,a,i]),je.useEffect(()=>()=>{d&&(i.layers.delete(d),i.layersWithOutsidePointerEventsDisabled.delete(d),wS())},[d,i]),je.useEffect(()=>{let I=()=>h({});return document.addEventListener(Hp,I),()=>document.removeEventListener(Hp,I)},[]),(0,Fp.jsx)(ka.div,{...u,ref:L,style:{pointerEvents:g?x?"auto":"none":void 0,...e.style},onFocusCapture:oo(e.onFocusCapture,R.onFocusCapture),onBlurCapture:oo(e.onBlurCapture,R.onBlurCapture),onPointerDownCapture:oo(e.onPointerDownCapture,k.onPointerDownCapture)})});Gp.displayName=XA;var YA="DismissableLayerBranch",KA=je.forwardRef((e,t)=>{let a=je.useContext(RS),o=je.useRef(null),r=Ha(t,o);return je.useEffect(()=>{let l=o.current;if(l)return a.branches.add(l),()=>{a.branches.delete(l)}},[a.branches]),(0,Fp.jsx)(ka.div,{...e,ref:r})});KA.displayName=YA;function ZA(e,t=globalThis?.document){let a=fr(e),o=je.useRef(!1),r=je.useRef(()=>{});return je.useEffect(()=>{let l=s=>{if(s.target&&!o.current){let i=function(){AS(QA,a,d,{discrete:!0})};var u=i;let d={originalEvent:s};s.pointerType==="touch"?(t.removeEventListener("click",r.current),r.current=i,t.addEventListener("click",r.current,{once:!0})):i()}else t.removeEventListener("click",r.current);o.current=!1},n=window.setTimeout(()=>{t.addEventListener("pointerdown",l)},0);return()=>{window.clearTimeout(n),t.removeEventListener("pointerdown",l),t.removeEventListener("click",r.current)}},[t,a]),{onPointerDownCapture:()=>o.current=!0}}function JA(e,t=globalThis?.document){let a=fr(e),o=je.useRef(!1);return je.useEffect(()=>{let r=l=>{l.target&&!o.current&&AS(WA,a,{originalEvent:l},{discrete:!1})};return t.addEventListener("focusin",r),()=>t.removeEventListener("focusin",r)},[t,a]),{onFocusCapture:()=>o.current=!0,onBlurCapture:()=>o.current=!1}}function wS(){let e=new CustomEvent(Hp);document.dispatchEvent(e)}function AS(e,t,a,{discrete:o}){let r=a.originalEvent.target,l=new CustomEvent(e,{bubbles:!1,cancelable:!0,detail:a});t&&r.addEventListener(e,t,{once:!0}),o?SS(r,l):r.dispatchEvent(l)}var Pa=M(ae(),1);var OS=M(se(),1),Vp="focusScope.autoFocusOnMount",jp="focusScope.autoFocusOnUnmount",TS={bubbles:!1,cancelable:!0},$A="FocusScope",Xp=Pa.forwardRef((e,t)=>{let{loop:a=!1,trapped:o=!1,onMountAutoFocus:r,onUnmountAutoFocus:l,...n}=e,[s,u]=Pa.useState(null),i=fr(r),d=fr(l),m=Pa.useRef(null),f=Ha(t,y=>u(y)),h=Pa.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Pa.useEffect(()=>{if(o){let p=function(R){if(h.paused||!s)return;let I=R.target;s.contains(I)?m.current=I:mr(m.current,{select:!0})},g=function(R){if(h.paused||!s)return;let I=R.relatedTarget;I!==null&&(s.contains(I)||mr(m.current,{select:!0}))},x=function(R){if(document.activeElement===document.body)for(let w of R)w.removedNodes.length>0&&mr(s)};var y=p,S=g,c=x;document.addEventListener("focusin",p),document.addEventListener("focusout",g);let k=new MutationObserver(x);return s&&k.observe(s,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",p),document.removeEventListener("focusout",g),k.disconnect()}}},[o,s,h.paused]),Pa.useEffect(()=>{if(s){DS.add(h);let y=document.activeElement;if(!s.contains(y)){let c=new CustomEvent(Vp,TS);s.addEventListener(Vp,i),s.dispatchEvent(c),c.defaultPrevented||(e2(l2(BS(s)),{select:!0}),document.activeElement===y&&mr(s))}return()=>{s.removeEventListener(Vp,i),setTimeout(()=>{let c=new CustomEvent(jp,TS);s.addEventListener(jp,d),s.dispatchEvent(c),c.defaultPrevented||mr(y??document.body,{select:!0}),s.removeEventListener(jp,d),DS.remove(h)},0)}}},[s,i,d,h]);let L=Pa.useCallback(y=>{if(!a&&!o||h.paused)return;let S=y.key==="Tab"&&!y.altKey&&!y.ctrlKey&&!y.metaKey,c=document.activeElement;if(S&&c){let p=y.currentTarget,[g,x]=t2(p);g&&x?!y.shiftKey&&c===x?(y.preventDefault(),a&&mr(g,{select:!0})):y.shiftKey&&c===g&&(y.preventDefault(),a&&mr(x,{select:!0})):c===p&&y.preventDefault()}},[a,o,h.paused]);return(0,OS.jsx)(ka.div,{tabIndex:-1,...n,ref:f,onKeyDown:L})});Xp.displayName=$A;function e2(e,{select:t=!1}={}){let a=document.activeElement;for(let o of e)if(mr(o,{select:t}),document.activeElement!==a)return}function t2(e){let t=BS(e),a=ES(t,e),o=ES(t.reverse(),e);return[a,o]}function BS(e){let t=[],a=document.createTreeWalker(e,NodeFilter.SHOW_ELEMENT,{acceptNode:o=>{let r=o.tagName==="INPUT"&&o.type==="hidden";return o.disabled||o.hidden||r?NodeFilter.FILTER_SKIP:o.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;a.nextNode();)t.push(a.currentNode);return t}function ES(e,t){for(let a of e)if(!a2(a,{upTo:t}))return a}function a2(e,{upTo:t}){if(getComputedStyle(e).visibility==="hidden")return!0;for(;e;){if(t!==void 0&&e===t)return!1;if(getComputedStyle(e).display==="none")return!0;e=e.parentElement}return!1}function o2(e){return e instanceof HTMLInputElement&&"select"in e}function mr(e,{select:t=!1}={}){if(e&&e.focus){let a=document.activeElement;e.focus({preventScroll:!0}),e!==a&&o2(e)&&t&&e.select()}}var DS=r2();function r2(){let e=[];return{add(t){let a=e[0];t!==a&&a?.pause(),e=MS(e,t),e.unshift(t)},remove(t){e=MS(e,t),e[0]?.resume()}}}function MS(e,t){let a=[...e],o=a.indexOf(t);return o!==-1&&a.splice(o,1),a}function l2(e){return e.filter(t=>t.tagName!=="A")}var _c=M(ae(),1),PS=M(Vn(),1);var NS=M(se(),1),n2="Portal",Qp=_c.forwardRef((e,t)=>{let{container:a,...o}=e,[r,l]=_c.useState(!1);Eo(()=>l(!0),[]);let n=a||r&&globalThis?.document?.body;return n?PS.default.createPortal((0,NS.jsx)(ka.div,{...o,ref:t}),n):null});Qp.displayName=n2;var oa=M(ae(),1);var US=M(ae(),1);function s2(e,t){return US.useReducer((a,o)=>t[a][o]??a,e)}var gu=e=>{let{present:t,children:a}=e,o=u2(t),r=typeof a=="function"?a({present:o.isPresent}):oa.Children.only(a),l=Ha(o.ref,i2(r));return typeof a=="function"||o.isPresent?oa.cloneElement(r,{ref:l}):null};gu.displayName="Presence";function u2(e){let[t,a]=oa.useState(),o=oa.useRef(null),r=oa.useRef(e),l=oa.useRef("none"),n=e?"mounted":"unmounted",[s,u]=s2(n,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return oa.useEffect(()=>{let i=Hc(o.current);l.current=s==="mounted"?i:"none"},[s]),Eo(()=>{let i=o.current,d=r.current;if(d!==e){let f=l.current,h=Hc(i);e?u("MOUNT"):h==="none"||i?.display==="none"?u("UNMOUNT"):u(d&&f!==h?"ANIMATION_OUT":"UNMOUNT"),r.current=e}},[e,u]),Eo(()=>{if(t){let i,d=t.ownerDocument.defaultView??window,m=h=>{let y=Hc(o.current).includes(CSS.escape(h.animationName));if(h.target===t&&y&&(u("ANIMATION_END"),!r.current)){let S=t.style.animationFillMode;t.style.animationFillMode="forwards",i=d.setTimeout(()=>{t.style.animationFillMode==="forwards"&&(t.style.animationFillMode=S)})}},f=h=>{h.target===t&&(l.current=Hc(o.current))};return t.addEventListener("animationstart",f),t.addEventListener("animationcancel",m),t.addEventListener("animationend",m),()=>{d.clearTimeout(i),t.removeEventListener("animationstart",f),t.removeEventListener("animationcancel",m),t.removeEventListener("animationend",m)}}else u("ANIMATION_END")},[t,u]),{isPresent:["mounted","unmountSuspended"].includes(s),ref:oa.useCallback(i=>{o.current=i?getComputedStyle(i):null,a(i)},[])}}function Hc(e){return e?.animationName||"none"}function i2(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var zS=M(ae(),1),Wp=0;function _S(){zS.useEffect(()=>{let e=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",e[0]??qS()),document.body.insertAdjacentElement("beforeend",e[1]??qS()),Wp++,()=>{Wp===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(t=>t.remove()),Wp--}},[])}function qS(){let e=document.createElement("span");return e.setAttribute("data-radix-focus-guard",""),e.tabIndex=0,e.style.outline="none",e.style.opacity="0",e.style.position="fixed",e.style.pointerEvents="none",e}var ra=function(){return ra=Object.assign||function(t){for(var a,o=1,r=arguments.length;o<r;o++){a=arguments[o];for(var l in a)Object.prototype.hasOwnProperty.call(a,l)&&(t[l]=a[l])}return t},ra.apply(this,arguments)};function Fc(e,t){var a={};for(var o in e)Object.prototype.hasOwnProperty.call(e,o)&&t.indexOf(o)<0&&(a[o]=e[o]);if(e!=null&&typeof Object.getOwnPropertySymbols=="function")for(var r=0,o=Object.getOwnPropertySymbols(e);r<o.length;r++)t.indexOf(o[r])<0&&Object.prototype.propertyIsEnumerable.call(e,o[r])&&(a[o[r]]=e[o[r]]);return a}function HS(e,t,a){if(a||arguments.length===2)for(var o=0,r=t.length,l;o<r;o++)(l||!(o in t))&&(l||(l=Array.prototype.slice.call(t,0,o)),l[o]=t[o]);return e.concat(l||Array.prototype.slice.call(t))}var Qc=M(ae());var Ht=M(ae());var rl="right-scroll-bar-position",ll="width-before-scroll-bar",Yp="with-scroll-bars-hidden",Kp="--removed-body-scroll-bar-size";function Gc(e,t){return typeof e=="function"?e(t):e&&(e.current=t),e}var FS=M(ae());function GS(e,t){var a=(0,FS.useState)(function(){return{value:e,callback:t,facade:{get current(){return a.value},set current(o){var r=a.value;r!==o&&(a.value=o,a.callback(o,r))}}}})[0];return a.callback=t,a.facade}var Vc=M(ae());var c2=typeof window<"u"?Vc.useLayoutEffect:Vc.useEffect,VS=new WeakMap;function Zp(e,t){var a=GS(t||null,function(o){return e.forEach(function(r){return Gc(r,o)})});return c2(function(){var o=VS.get(a);if(o){var r=new Set(o),l=new Set(e),n=a.current;r.forEach(function(s){l.has(s)||Gc(s,null)}),l.forEach(function(s){r.has(s)||Gc(s,n)})}VS.set(a,e)},[e]),a}function d2(e){return e}function f2(e,t){t===void 0&&(t=d2);var a=[],o=!1,r={read:function(){if(o)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return a.length?a[a.length-1]:e},useMedium:function(l){var n=t(l,o);return a.push(n),function(){a=a.filter(function(s){return s!==n})}},assignSyncMedium:function(l){for(o=!0;a.length;){var n=a;a=[],n.forEach(l)}a={push:function(s){return l(s)},filter:function(){return a}}},assignMedium:function(l){o=!0;var n=[];if(a.length){var s=a;a=[],s.forEach(l),n=a}var u=function(){var d=n;n=[],d.forEach(l)},i=function(){return Promise.resolve().then(u)};i(),a={push:function(d){n.push(d),i()},filter:function(d){return n=n.filter(d),a}}}};return r}function Jp(e){e===void 0&&(e={});var t=f2(null);return t.options=ra({async:!0,ssr:!1},e),t}var jS=M(ae()),XS=function(e){var t=e.sideCar,a=Fc(e,["sideCar"]);if(!t)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var o=t.read();if(!o)throw new Error("Sidecar medium not found");return jS.createElement(o,ra({},a))};XS.isSideCarExport=!0;function $p(e,t){return e.useMedium(t),XS}var jc=Jp();var eh=function(){},ku=Ht.forwardRef(function(e,t){var a=Ht.useRef(null),o=Ht.useState({onScrollCapture:eh,onWheelCapture:eh,onTouchMoveCapture:eh}),r=o[0],l=o[1],n=e.forwardProps,s=e.children,u=e.className,i=e.removeScrollBar,d=e.enabled,m=e.shards,f=e.sideCar,h=e.noRelative,L=e.noIsolation,y=e.inert,S=e.allowPinchZoom,c=e.as,p=c===void 0?"div":c,g=e.gapMode,x=Fc(e,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),k=f,R=Zp([a,t]),I=ra(ra({},x),r);return Ht.createElement(Ht.Fragment,null,d&&Ht.createElement(k,{sideCar:jc,removeScrollBar:i,shards:m,noRelative:h,noIsolation:L,inert:y,setCallbacks:l,allowPinchZoom:!!S,lockRef:a,gapMode:g}),n?Ht.cloneElement(Ht.Children.only(s),ra(ra({},I),{ref:R})):Ht.createElement(p,ra({},I,{className:u,ref:R}),s))});ku.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};ku.classNames={fullWidth:ll,zeroRight:rl};var qe=M(ae());var In=M(ae());var YS=M(ae());var QS;var WS=function(){if(QS)return QS;if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function m2(){if(!document)return null;var e=document.createElement("style");e.type="text/css";var t=WS();return t&&e.setAttribute("nonce",t),e}function p2(e,t){e.styleSheet?e.styleSheet.cssText=t:e.appendChild(document.createTextNode(t))}function h2(e){var t=document.head||document.getElementsByTagName("head")[0];t.appendChild(e)}var th=function(){var e=0,t=null;return{add:function(a){e==0&&(t=m2())&&(p2(t,a),h2(t)),e++},remove:function(){e--,!e&&t&&(t.parentNode&&t.parentNode.removeChild(t),t=null)}}};var ah=function(){var e=th();return function(t,a){YS.useEffect(function(){return e.add(t),function(){e.remove()}},[t&&a])}};var yu=function(){var e=ah(),t=function(a){var o=a.styles,r=a.dynamic;return e(o,r),null};return t};var g2={left:0,top:0,right:0,gap:0},oh=function(e){return parseInt(e||"",10)||0},k2=function(e){var t=window.getComputedStyle(document.body),a=t[e==="padding"?"paddingLeft":"marginLeft"],o=t[e==="padding"?"paddingTop":"marginTop"],r=t[e==="padding"?"paddingRight":"marginRight"];return[oh(a),oh(o),oh(r)]},rh=function(e){if(e===void 0&&(e="margin"),typeof window>"u")return g2;var t=k2(e),a=document.documentElement.clientWidth,o=window.innerWidth;return{left:t[0],top:t[1],right:t[2],gap:Math.max(0,o-a+t[2]-t[0])}};var y2=yu(),Cn="data-scroll-locked",v2=function(e,t,a,o){var r=e.left,l=e.top,n=e.right,s=e.gap;return a===void 0&&(a="margin"),`
  .`.concat(Yp,` {
   overflow: hidden `).concat(o,`;
   padding-right: `).concat(s,"px ").concat(o,`;
  }
  body[`).concat(Cn,`] {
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
  
  .`).concat(rl,` {
    right: `).concat(s,"px ").concat(o,`;
  }
  
  .`).concat(ll,` {
    margin-right: `).concat(s,"px ").concat(o,`;
  }
  
  .`).concat(rl," .").concat(rl,` {
    right: 0 `).concat(o,`;
  }
  
  .`).concat(ll," .").concat(ll,` {
    margin-right: 0 `).concat(o,`;
  }
  
  body[`).concat(Cn,`] {
    `).concat(Kp,": ").concat(s,`px;
  }
`)},KS=function(){var e=parseInt(document.body.getAttribute(Cn)||"0",10);return isFinite(e)?e:0},b2=function(){In.useEffect(function(){return document.body.setAttribute(Cn,(KS()+1).toString()),function(){var e=KS()-1;e<=0?document.body.removeAttribute(Cn):document.body.setAttribute(Cn,e.toString())}},[])},lh=function(e){var t=e.noRelative,a=e.noImportant,o=e.gapMode,r=o===void 0?"margin":o;b2();var l=In.useMemo(function(){return rh(r)},[r]);return In.createElement(y2,{styles:v2(l,!t,r,a?"":"!important")})};var nh=!1;if(typeof window<"u")try{vu=Object.defineProperty({},"passive",{get:function(){return nh=!0,!0}}),window.addEventListener("test",vu,vu),window.removeEventListener("test",vu,vu)}catch{nh=!1}var vu,nl=nh?{passive:!1}:!1;var x2=function(e){return e.tagName==="TEXTAREA"},ZS=function(e,t){if(!(e instanceof Element))return!1;var a=window.getComputedStyle(e);return a[t]!=="hidden"&&!(a.overflowY===a.overflowX&&!x2(e)&&a[t]==="visible")},S2=function(e){return ZS(e,"overflowY")},L2=function(e){return ZS(e,"overflowX")},sh=function(e,t){var a=t.ownerDocument,o=t;do{typeof ShadowRoot<"u"&&o instanceof ShadowRoot&&(o=o.host);var r=JS(e,o);if(r){var l=$S(e,o),n=l[1],s=l[2];if(n>s)return!0}o=o.parentNode}while(o&&o!==a.body);return!1},C2=function(e){var t=e.scrollTop,a=e.scrollHeight,o=e.clientHeight;return[t,a,o]},I2=function(e){var t=e.scrollLeft,a=e.scrollWidth,o=e.clientWidth;return[t,a,o]},JS=function(e,t){return e==="v"?S2(t):L2(t)},$S=function(e,t){return e==="v"?C2(t):I2(t)},w2=function(e,t){return e==="h"&&t==="rtl"?-1:1},e0=function(e,t,a,o,r){var l=w2(e,window.getComputedStyle(t).direction),n=l*o,s=a.target,u=t.contains(s),i=!1,d=n>0,m=0,f=0;do{if(!s)break;var h=$S(e,s),L=h[0],y=h[1],S=h[2],c=y-S-l*L;(L||c)&&JS(e,s)&&(m+=c,f+=L);var p=s.parentNode;s=p&&p.nodeType===Node.DOCUMENT_FRAGMENT_NODE?p.host:p}while(!u&&s!==document.body||u&&(t.contains(s)||t===s));return(d&&(r&&Math.abs(m)<1||!r&&n>m)||!d&&(r&&Math.abs(f)<1||!r&&-n>f))&&(i=!0),i};var Xc=function(e){return"changedTouches"in e?[e.changedTouches[0].clientX,e.changedTouches[0].clientY]:[0,0]},t0=function(e){return[e.deltaX,e.deltaY]},a0=function(e){return e&&"current"in e?e.current:e},R2=function(e,t){return e[0]===t[0]&&e[1]===t[1]},A2=function(e){return`
  .block-interactivity-`.concat(e,` {pointer-events: none;}
  .allow-interactivity-`).concat(e,` {pointer-events: all;}
`)},T2=0,wn=[];function o0(e){var t=qe.useRef([]),a=qe.useRef([0,0]),o=qe.useRef(),r=qe.useState(T2++)[0],l=qe.useState(yu)[0],n=qe.useRef(e);qe.useEffect(function(){n.current=e},[e]),qe.useEffect(function(){if(e.inert){document.body.classList.add("block-interactivity-".concat(r));var y=HS([e.lockRef.current],(e.shards||[]).map(a0),!0).filter(Boolean);return y.forEach(function(S){return S.classList.add("allow-interactivity-".concat(r))}),function(){document.body.classList.remove("block-interactivity-".concat(r)),y.forEach(function(S){return S.classList.remove("allow-interactivity-".concat(r))})}}},[e.inert,e.lockRef.current,e.shards]);var s=qe.useCallback(function(y,S){if("touches"in y&&y.touches.length===2||y.type==="wheel"&&y.ctrlKey)return!n.current.allowPinchZoom;var c=Xc(y),p=a.current,g="deltaX"in y?y.deltaX:p[0]-c[0],x="deltaY"in y?y.deltaY:p[1]-c[1],k,R=y.target,I=Math.abs(g)>Math.abs(x)?"h":"v";if("touches"in y&&I==="h"&&R.type==="range")return!1;var w=window.getSelection(),B=w&&w.anchorNode,_=B?B===R||B.contains(R):!1;if(_)return!1;var W=sh(I,R);if(!W)return!0;if(W?k=I:(k=I==="v"?"h":"v",W=sh(I,R)),!W)return!1;if(!o.current&&"changedTouches"in y&&(g||x)&&(o.current=k),!k)return!0;var H=o.current||k;return e0(H,S,y,H==="h"?g:x,!0)},[]),u=qe.useCallback(function(y){var S=y;if(!(!wn.length||wn[wn.length-1]!==l)){var c="deltaY"in S?t0(S):Xc(S),p=t.current.filter(function(k){return k.name===S.type&&(k.target===S.target||S.target===k.shadowParent)&&R2(k.delta,c)})[0];if(p&&p.should){S.cancelable&&S.preventDefault();return}if(!p){var g=(n.current.shards||[]).map(a0).filter(Boolean).filter(function(k){return k.contains(S.target)}),x=g.length>0?s(S,g[0]):!n.current.noIsolation;x&&S.cancelable&&S.preventDefault()}}},[]),i=qe.useCallback(function(y,S,c,p){var g={name:y,delta:S,target:c,should:p,shadowParent:E2(c)};t.current.push(g),setTimeout(function(){t.current=t.current.filter(function(x){return x!==g})},1)},[]),d=qe.useCallback(function(y){a.current=Xc(y),o.current=void 0},[]),m=qe.useCallback(function(y){i(y.type,t0(y),y.target,s(y,e.lockRef.current))},[]),f=qe.useCallback(function(y){i(y.type,Xc(y),y.target,s(y,e.lockRef.current))},[]);qe.useEffect(function(){return wn.push(l),e.setCallbacks({onScrollCapture:m,onWheelCapture:m,onTouchMoveCapture:f}),document.addEventListener("wheel",u,nl),document.addEventListener("touchmove",u,nl),document.addEventListener("touchstart",d,nl),function(){wn=wn.filter(function(y){return y!==l}),document.removeEventListener("wheel",u,nl),document.removeEventListener("touchmove",u,nl),document.removeEventListener("touchstart",d,nl)}},[]);var h=e.removeScrollBar,L=e.inert;return qe.createElement(qe.Fragment,null,L?qe.createElement(l,{styles:A2(r)}):null,h?qe.createElement(lh,{noRelative:e.noRelative,gapMode:e.gapMode}):null)}function E2(e){for(var t=null;e!==null;)e instanceof ShadowRoot&&(t=e.host,e=e.host),e=e.parentNode;return t}var r0=$p(jc,o0);var l0=Qc.forwardRef(function(e,t){return Qc.createElement(ku,ra({},e,{ref:t,sideCar:r0}))});l0.classNames=ku.classNames;var uh=l0;var D2=function(e){if(typeof document>"u")return null;var t=Array.isArray(e)?e[0]:e;return t.ownerDocument.body},Rn=new WeakMap,Wc=new WeakMap,Yc={},ih=0,n0=function(e){return e&&(e.host||n0(e.parentNode))},M2=function(e,t){return t.map(function(a){if(e.contains(a))return a;var o=n0(a);return o&&e.contains(o)?o:(console.error("aria-hidden",a,"in not contained inside",e,". Doing nothing"),null)}).filter(function(a){return!!a})},O2=function(e,t,a,o){var r=M2(t,Array.isArray(e)?e:[e]);Yc[a]||(Yc[a]=new WeakMap);var l=Yc[a],n=[],s=new Set,u=new Set(r),i=function(m){!m||s.has(m)||(s.add(m),i(m.parentNode))};r.forEach(i);var d=function(m){!m||u.has(m)||Array.prototype.forEach.call(m.children,function(f){if(s.has(f))d(f);else try{var h=f.getAttribute(o),L=h!==null&&h!=="false",y=(Rn.get(f)||0)+1,S=(l.get(f)||0)+1;Rn.set(f,y),l.set(f,S),n.push(f),y===1&&L&&Wc.set(f,!0),S===1&&f.setAttribute(a,"true"),L||f.setAttribute(o,"true")}catch(c){console.error("aria-hidden: cannot operate on ",f,c)}})};return d(t),s.clear(),ih++,function(){n.forEach(function(m){var f=Rn.get(m)-1,h=l.get(m)-1;Rn.set(m,f),l.set(m,h),f||(Wc.has(m)||m.removeAttribute(o),Wc.delete(m)),h||m.removeAttribute(a)}),ih--,ih||(Rn=new WeakMap,Rn=new WeakMap,Wc=new WeakMap,Yc={})}},s0=function(e,t,a){a===void 0&&(a="data-aria-hidden");var o=Array.from(Array.isArray(e)?e:[e]),r=t||D2(e);return r?(o.push.apply(o,Array.from(r.querySelectorAll("[aria-live], script"))),O2(o,r,a,"aria-hidden")):function(){return null}};var vt=M(ae(),1);var Kc=M(se(),1);function u0(e){let t=B2(e),a=vt.forwardRef((o,r)=>{let{children:l,...n}=o,s=vt.Children.toArray(l),u=s.find(N2);if(u){let i=u.props.children,d=s.map(m=>m===u?vt.Children.count(i)>1?vt.Children.only(null):vt.isValidElement(i)?i.props.children:null:m);return(0,Kc.jsx)(t,{...n,ref:r,children:vt.isValidElement(i)?vt.cloneElement(i,void 0,d):null})}return(0,Kc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function B2(e){let t=vt.forwardRef((a,o)=>{let{children:r,...l}=a;if(vt.isValidElement(r)){let n=q2(r),s=U2(l,r.props);return r.type!==vt.Fragment&&(s.ref=o?Qr(o,n):n),vt.cloneElement(r,s)}return vt.Children.count(r)>1?vt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var P2=Symbol("radix.slottable");function N2(e){return vt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===P2}function U2(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function q2(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var Ie=M(se(),1),Jc="Dialog",[i0,PN]=hS(Jc),[z2,Va]=i0(Jc),c0=e=>{let{__scopeDialog:t,children:a,open:o,defaultOpen:r,onOpenChange:l,modal:n=!0}=e,s=Me.useRef(null),u=Me.useRef(null),[i,d]=kS({prop:o,defaultProp:r??!1,onChange:l,caller:Jc});return(0,Ie.jsx)(z2,{scope:t,triggerRef:s,contentRef:u,contentId:Uc(),titleId:Uc(),descriptionId:Uc(),open:i,onOpenChange:d,onOpenToggle:Me.useCallback(()=>d(m=>!m),[d]),modal:n,children:a})};c0.displayName=Jc;var d0="DialogTrigger",_2=Me.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Va(d0,a),l=Ha(t,r.triggerRef);return(0,Ie.jsx)(ka.button,{type:"button","aria-haspopup":"dialog","aria-expanded":r.open,"aria-controls":r.contentId,"data-state":fh(r.open),...o,ref:l,onClick:oo(e.onClick,r.onOpenToggle)})});_2.displayName=d0;var ch="DialogPortal",[H2,f0]=i0(ch,{forceMount:void 0}),m0=e=>{let{__scopeDialog:t,forceMount:a,children:o,container:r}=e,l=Va(ch,t);return(0,Ie.jsx)(H2,{scope:t,forceMount:a,children:Me.Children.map(o,n=>(0,Ie.jsx)(gu,{present:a||l.open,children:(0,Ie.jsx)(Qp,{asChild:!0,container:r,children:n})}))})};m0.displayName=ch;var Zc="DialogOverlay",p0=Me.forwardRef((e,t)=>{let a=f0(Zc,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=Va(Zc,e.__scopeDialog);return l.modal?(0,Ie.jsx)(gu,{present:o||l.open,children:(0,Ie.jsx)(G2,{...r,ref:t})}):null});p0.displayName=Zc;var F2=u0("DialogOverlay.RemoveScroll"),G2=Me.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Va(Zc,a);return(0,Ie.jsx)(uh,{as:F2,allowPinchZoom:!0,shards:[r.contentRef],children:(0,Ie.jsx)(ka.div,{"data-state":fh(r.open),...o,ref:t,style:{pointerEvents:"auto",...o.style}})})}),sl="DialogContent",h0=Me.forwardRef((e,t)=>{let a=f0(sl,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=Va(sl,e.__scopeDialog);return(0,Ie.jsx)(gu,{present:o||l.open,children:l.modal?(0,Ie.jsx)(V2,{...r,ref:t}):(0,Ie.jsx)(j2,{...r,ref:t})})});h0.displayName=sl;var V2=Me.forwardRef((e,t)=>{let a=Va(sl,e.__scopeDialog),o=Me.useRef(null),r=Ha(t,a.contentRef,o);return Me.useEffect(()=>{let l=o.current;if(l)return s0(l)},[]),(0,Ie.jsx)(g0,{...e,ref:r,trapFocus:a.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:oo(e.onCloseAutoFocus,l=>{l.preventDefault(),a.triggerRef.current?.focus()}),onPointerDownOutside:oo(e.onPointerDownOutside,l=>{let n=l.detail.originalEvent,s=n.button===0&&n.ctrlKey===!0;(n.button===2||s)&&l.preventDefault()}),onFocusOutside:oo(e.onFocusOutside,l=>l.preventDefault())})}),j2=Me.forwardRef((e,t)=>{let a=Va(sl,e.__scopeDialog),o=Me.useRef(!1),r=Me.useRef(!1);return(0,Ie.jsx)(g0,{...e,ref:t,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:l=>{e.onCloseAutoFocus?.(l),l.defaultPrevented||(o.current||a.triggerRef.current?.focus(),l.preventDefault()),o.current=!1,r.current=!1},onInteractOutside:l=>{e.onInteractOutside?.(l),l.defaultPrevented||(o.current=!0,l.detail.originalEvent.type==="pointerdown"&&(r.current=!0));let n=l.target;a.triggerRef.current?.contains(n)&&l.preventDefault(),l.detail.originalEvent.type==="focusin"&&r.current&&l.preventDefault()}})}),g0=Me.forwardRef((e,t)=>{let{__scopeDialog:a,trapFocus:o,onOpenAutoFocus:r,onCloseAutoFocus:l,...n}=e,s=Va(sl,a),u=Me.useRef(null),i=Ha(t,u);return _S(),(0,Ie.jsxs)(Ie.Fragment,{children:[(0,Ie.jsx)(Xp,{asChild:!0,loop:!0,trapped:o,onMountAutoFocus:r,onUnmountAutoFocus:l,children:(0,Ie.jsx)(Gp,{role:"dialog",id:s.contentId,"aria-describedby":s.descriptionId,"aria-labelledby":s.titleId,"data-state":fh(s.open),...n,ref:i,onDismiss:()=>s.onOpenChange(!1)})}),(0,Ie.jsxs)(Ie.Fragment,{children:[(0,Ie.jsx)(X2,{titleId:s.titleId}),(0,Ie.jsx)(W2,{contentRef:u,descriptionId:s.descriptionId})]})]})}),dh="DialogTitle",k0=Me.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Va(dh,a);return(0,Ie.jsx)(ka.h2,{id:r.titleId,...o,ref:t})});k0.displayName=dh;var y0="DialogDescription",v0=Me.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Va(y0,a);return(0,Ie.jsx)(ka.p,{id:r.descriptionId,...o,ref:t})});v0.displayName=y0;var b0="DialogClose",x0=Me.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Va(b0,a);return(0,Ie.jsx)(ka.button,{type:"button",...o,ref:t,onClick:oo(e.onClick,()=>r.onOpenChange(!1))})});x0.displayName=b0;function fh(e){return e?"open":"closed"}var S0="DialogTitleWarning",[NN,L0]=pS(S0,{contentName:sl,titleName:dh,docsSlug:"dialog"}),X2=({titleId:e})=>{let t=L0(S0),a=`\`${t.contentName}\` requires a \`${t.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${t.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${t.docsSlug}`;return Me.useEffect(()=>{e&&(document.getElementById(e)||console.error(a))},[a,e]),null},Q2="DialogDescriptionWarning",W2=({contentRef:e,descriptionId:t})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${L0(Q2).contentName}}.`;return Me.useEffect(()=>{let r=e.current?.getAttribute("aria-describedby");t&&r&&(document.getElementById(t)||console.warn(o))},[o,e,t]),null},C0=c0;var I0=m0,w0=p0,R0=h0,A0=k0,T0=v0,E0=x0;var Qt=M(se(),1);function pr({...e}){return(0,Qt.jsx)(C0,{"data-slot":"dialog",...e})}function K2({...e}){let t=ul.useContext(Gs);return t?(0,Qt.jsx)(I0,{"data-slot":"dialog-portal",container:t,...e}):null}function Z2({children:e}){let t=ul.useContext(Gs),[a,o]=ul.useState(!1);return ul.useEffect(()=>o(!0),[]),a&&t?(0,D0.createPortal)(e,t):null}function J2({className:e,...t}){return(0,Qt.jsx)(w0,{"data-slot":"dialog-overlay",className:dt("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",e),...t})}function hr({className:e,children:t,showCloseButton:a=!0,singleContainer:o=!1,...r}){return(0,Qt.jsxs)(o?Z2:K2,{"data-slot":"dialog-portal",children:[(0,Qt.jsx)(J2,{}),(0,Qt.jsxs)(R0,{"data-slot":"dialog-content",className:dt("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",e),...r,children:[t,a&&(0,Qt.jsxs)(E0,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Qt.jsx)(el,{}),(0,Qt.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function M0({className:e,...t}){return(0,Qt.jsx)("div",{"data-slot":"dialog-header",className:dt("flex flex-col gap-2 text-center sm:text-left",e),...t})}function An({className:e,...t}){return(0,Qt.jsx)("div",{"data-slot":"dialog-footer",className:dt("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",e),...t})}function gr({className:e,...t}){return(0,Qt.jsx)(A0,{"data-slot":"dialog-title",className:dt("text-lg leading-none font-semibold",e),...t})}function kr({className:e,...t}){return(0,Qt.jsx)(T0,{"data-slot":"dialog-description",className:dt("text-muted-foreground text-sm",e),...t})}var yr=M(se(),1);function O0({title:e,updatedAt:t,actions:a}){return(0,yr.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,yr.jsxs)("div",{className:"flex items-center gap-3",children:[(0,yr.jsx)(dr,{"aria-hidden":"true",className:"size-7"}),(0,yr.jsxs)("div",{children:[(0,yr.jsx)("h1",{className:"text-xl font-semibold",children:e}),(0,yr.jsxs)("p",{className:"text-xs text-blue-100",children:["\u6570\u636E\u66F4\u65B0\u65F6\u95F4\uFF1A",t]})]})]}),a]})}var Tn="/api/inventory-management/stocktake";function mh(e,t,a){let o=new URLSearchParams({...e,id:t,variant:a,browse:"1"});return`${Tn}/photo?${o}`}async function B0(e,t,a,o,r){let l=new FormData;for(let[s,u]of Object.entries({...e,source:a,clientMutationId:o}))l.append(s,u);l.append("file",t);let{data:n}=await Xt({url:`${Tn}/photo`,method:"POST",data:l,timeout:9e4,signal:r});if(typeof n?.id!="string"||!n.id||n.source!==a||typeof n.uploadedAt!="string"||!Number.isFinite(Date.parse(n.uploadedAt))||typeof n.uploadedBy!="string"||!n.uploadedBy)throw new Error("\u672A\u53D6\u5F97\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5");return n}async function bu(e,t){return(await Xt({url:`${Tn}/${e}`,method:"GET",params:t,timeout:2e4})).data}async function il(e,t,a=2e4){return(await Xt({url:`${Tn}/${e}`,method:"POST",data:t,timeout:a})).data}async function P0(e){let t=await Xt({url:`${Tn}/people`,method:"GET",params:{query:e,limit:30},timeout:6e4});if(!Array.isArray(t.data))throw new Error("\u76D8\u70B9\u4EBA\u5458\u641C\u7D22\u8FD4\u56DE\u683C\u5F0F\u65E0\u6548");return t.data}var xu=e=>bu("overview",{month:e,browse:"1"});async function N0(e,t,a,o,r=!1){let{data:l}=await Xt.get(`${Tn}/pending-quantities`,{params:{month:e,building:t,scope:a,browse:"1",...r&&{refresh:"1"}},signal:o,timeout:3e4});if(!Array.isArray(l?.rows)||!Number.isSafeInteger(l.unavailable))throw new Error("\u53F0\u8D26\u6570\u636E\u6682\u672A\u8BFB\u5230");return l}var U0=(e,t,a)=>bu("export",{month:e,building:t,scope:a});async function Su(e,t,a="sample"){let o=await bu("sheet",{browse:"1",month:e,building:t,scope:a});if(o===""||o===null)return null;if(!o||typeof o!="object"||!Array.isArray(o.lines))throw new Error("\u76D8\u70B9\u6E05\u5355\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");if(o.month!==e||o.building!==t||(o.scope??"sample")!==a)throw new Error("\u8FD4\u56DE\u7684\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u3001\u697C\u680B\u6216\u76D8\u70B9\u7C7B\u578B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u91CD\u8BD5");return o.scope?o:{...o,scope:a}}var q0=e=>il("generate",e);function z0(e){let t=e;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||t?.name==="TimeoutError"}async function _0(e){let t=await il("notify",e),a=["sent","completed","missing","pending","review","unavailable"];if(!Array.isArray(t?.results)||t.results.some(o=>!o||typeof o.building!="string"||!a.includes(o.status)||!Number.isSafeInteger(o.sent)||o.sent<0))throw new Error("\u901A\u77E5\u7ED3\u679C\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");return t}var $c=e=>bu("bulk-status",{id:e.id,month:e.month,building:e.building});async function ph(e,t){let a=Date.now()+12e4;for(;;){if(t?.(e),e.status==="error")throw new Error(e.error||"\u6279\u91CF\u786E\u8BA4\u5931\u8D25\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u8BD5");if(e.status==="success"){let o=await Su(e.month,e.building,e.scope||"review");if(!o)throw new Error("\u6279\u91CF\u786E\u8BA4\u7ED3\u679C\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u65B0\u67E5\u8BE2");return o}if(!["queued","running"].includes(e.status))throw new Error("\u6279\u91CF\u786E\u8BA4\u4EFB\u52A1\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38");if(Date.now()>=a)throw new Error("\u4EFB\u52A1\u4ECD\u5728\u540E\u53F0\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u67E5\u8BE2\u539F\u4EFB\u52A1\u7ED3\u679C");await new Promise(o=>setTimeout(o,2e3));try{e=await $c(e)}catch{throw new Error("\u4EFB\u52A1\u7ED3\u679C\u67E5\u8BE2\u5931\u8D25\uFF0C\u539F\u4EFB\u52A1\u7EE7\u7EED\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u65B0\u67E5\u8BE2")}}}async function H0(e,t){let a;try{a=await il("bulk-confirm",e)}catch(o){try{a=await $c({...e,id:e.clientMutationId})}catch{throw o}}return"lines"in a&&Array.isArray(a.lines)?a:ph(a,t)}var F0=e=>il("bulk-undo",e),G0=(e,t,a)=>bu("sync-status",{month:e,building:t,scope:a}),V0=e=>il("retry-sync",e);async function j0(e,t){try{return await il(e,t,35e3)}catch(a){let o=a;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(o?.code||"")&&o?.name!=="TimeoutError"&&![502,503,504].includes(o?.response?.status||0))throw a;let r=await Su(t.month,t.building,t.scope).catch(()=>null),l=r?.lines.find(n=>n.inventory.recordId===t.recordId);if(r&&l?.version===t.expectedVersion+1&&l.sync?.clientMutationId===t.clientMutationId&&l.sync.version===l.version)return{line:l,sheetVersion:r.version};throw a}}var X0=e=>il("complete",e);function Y0(e){return JSON.stringify([e.accountId||e.principalFingerprint||"",e.impersonation?.actorAccountId||"",e.authorizationVersion??null,e.role,e.purchaseBuilding,e.buildings||[],e.specialties||[],e.effectiveAuthorization||null,e.personalRules||[]])}var $2="inventory-stocktake-drafts:v1:";function eT(e){let t=2166136261;for(let a=0;a<e.length;a++)t=Math.imul(t^e.charCodeAt(a),16777619);return(t>>>0).toString(16)}function Do(e){return!!(e&&typeof e=="object"&&!Array.isArray(e))}function hh(e){return!Do(e)||typeof e.quantity!="string"||e.quantity.length>100||typeof e.note!="string"||e.note.length>1e3||typeof e.dirty!="boolean"||e.baseVersion!==void 0&&(!Number.isSafeInteger(e.baseVersion)||e.baseVersion<0)||e.quantityUnit!==void 0&&typeof e.quantityUnit!="string"||e.person!==null&&(!Do(e.person)||typeof e.person.recordId!="string"||typeof e.person.openId!="string"||typeof e.person.name!="string")?!1:e.retry===null||Do(e.retry)&&typeof e.retry.signature=="string"&&Do(e.retry.request)&&typeof e.retry.request.clientMutationId=="string"&&!!e.retry.request.clientMutationId}function Q0(e,t){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(e))return!1;if(!t.retry)return!0;try{let[a,o]=JSON.parse(t.retry.signature),{clientMutationId:r,...l}=t.retry.request;return["draft","confirm","refresh-line"].includes(a)&&JSON.stringify(o)===JSON.stringify(l)&&e===`${l.scope||"sample"}:${l.month}:${l.building}:${l.recordId}`}catch{return!1}}function W0(e,t){if(!/^bulk:(review|sample):\d{4}-\d{2}:[^:]+$/.test(e)||!Do(t))return!1;if(t.retry!==null){if(!Do(t.retry)||!Do(t.retry.request)||typeof t.retry.signature!="string")return!1;let{clientMutationId:a,...o}=t.retry.request;if(typeof a!="string"||!a||!Number.isSafeInteger(o.expectedVersion)||!Array.isArray(o.lines)||!o.lines.length||o.scope!=="review"&&!(o.scope==="sample"&&o.balance===!0)||e!==`bulk:${o.scope}:${o.month}:${o.building}`||JSON.stringify(o)!==t.retry.signature)return!1}return t.accepted!==null&&(!Do(t.accepted)||typeof t.accepted.id!="string"||!t.accepted.id||e!==`bulk:${t.accepted.scope||"review"}:${t.accepted.month}:${t.accepted.building}`||!["queued","running","success","error"].includes(t.accepted.status))?!1:!!(t.retry||t.accepted)}var $e=class extends Map{constructor(a,o){super();no(this,"errors",new Map);no(this,"blocked",new Map);no(this,"tasks",new Map);no(this,"owner");no(this,"permission");no(this,"prefix");no(this,"storage");no(this,"hasIdentity");this.hasIdentity=!!(a.accountId||a.principalFingerprint),this.owner=JSON.stringify([a.accountId||a.principalFingerprint||"",a.impersonation?.actorAccountId||""]),this.permission=JSON.stringify([a.authorizationVersion??null,a.role,a.purchaseBuilding,a.buildings||[],a.specialties||[],a.effectiveAuthorization||null,a.personalRules||[]]);let r=$2+encodeURIComponent(this.owner)+":";this.prefix=r+eT(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!a.accountId&&!a.principalFingerprint))try{for(let l=0;l<this.storage.length;l++){let n=this.storage.key(l);if(n?.startsWith(r))try{let s=JSON.parse(this.storage.getItem(n)||"null");if(!Do(s)||s.version!==1||s.owner!==this.owner||typeof s.key!="string")throw new Error("invalid");if(s.permission!==this.permission){this.blocked.set(s.key,[...this.blocked.get(s.key)||[],n]);continue}if(n!==this.prefix+encodeURIComponent(s.key))throw new Error("invalid");if(s.key.startsWith("bulk:")&&W0(s.key,s.value))this.tasks.set(s.key,s.value);else if(hh(s.value)&&Q0(s.key,s.value))super.set(s.key,s.value);else throw new Error("invalid")}catch{this.errors.set("*","\u76D8\u70B9\u6062\u590D\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\u540E\u7EE7\u7EED")}}}catch{this.errors.set("*","\u672C\u6D4F\u89C8\u5668\u6682\u4E0D\u80FD\u8BFB\u53D6\u76D8\u70B9\u8349\u7A3F\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u540E\u91CD\u8BD5")}}issue(a){return this.errors.get("*")||this.errors.get(a)||(this.blocked.has(a)?"\u8BE5\u6761\u76D8\u70B9\u6709\u6743\u9650\u53D8\u66F4\u524D\u7684\u672A\u5B8C\u6210\u8BF7\u6C42\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559":"")}recoveryBlocked(a){return this.errors.has("*")||this.blocked.has(a)}write(a,o){if(!this.recoveryBlocked(a))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let r=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:a,value:o});if(r.length>2e6)throw new Error("too large");let l=this.prefix+encodeURIComponent(a);if(this.storage.setItem(l,r),this.storage.getItem(l)!==r)throw new Error("readback");this.errors.delete(a)}catch{this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u672A\u80FD\u5B89\u5168\u4FDD\u5B58\u5230\u6D4F\u89C8\u5668\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u5E76\u91CD\u8BD5\uFF1B\u672C\u6B21\u4E0D\u4F1A\u63D0\u4EA4")}}set(a,o){return!hh(o)||!Q0(a,o)?(this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u683C\u5F0F\u65E0\u6548\uFF0C\u672A\u63D0\u4EA4"),this):(this.write(a,o),super.set(a,o),this)}delete(a){if(this.recoveryBlocked(a))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(a);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(a)}catch{return this.errors.set(a,"\u672C\u5730\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),!1}return super.delete(a)}canDiscardObsoleteDraft(a){let o=this.blocked.get(a);if(!o?.length||!this.storage||this.errors.has("*")||a.startsWith("bulk:"))return!1;try{return o.every(r=>{let l=JSON.parse(this.storage.getItem(r)||"null");return l?.owner===this.owner&&l.key===a&&hh(l.value)&&l.value.retry===null})}catch{return!1}}discardObsoleteDraft(a){if(!this.canDiscardObsoleteDraft(a))return!1;try{for(let o of this.blocked.get(a)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(a),this.errors.delete(a),!0}catch{return!1}}clearConfirmed(a){try{for(let o of this.blocked.get(a)||[])this.storage?.removeItem(o);this.blocked.delete(a)}catch{this.errors.set(a,"\u5DF2\u786E\u8BA4\u7ED3\u679C\u7684\u65E7\u6062\u590D\u8BB0\u5F55\u6E05\u7406\u5931\u8D25\uFF0C\u8BF7\u5237\u65B0\u6838\u5BF9");return}this.delete(a)}saveTask(a,o){if(!W0(a,o)){this.errors.set(a,"\u539F\u6279\u91CF\u76D8\u70B9\u8BF7\u6C42\u683C\u5F0F\u65E0\u6CD5\u6838\u9A8C\uFF0C\u5DF2\u4FDD\u7559\u539F\u8BB0\u5F55");return}this.write(a,o),this.tasks.set(a,o)}readTask(a){return this.issue(a)?null:this.tasks.get(a)||null}deleteTask(a){this.delete(a),this.tasks.delete(a)}assertSaved(a){let o=this.issue(a);if(o)throw new Error(o);if(!this.storage)throw new Error("\u76D8\u70B9\u8BF7\u6C42\u65E0\u6CD5\u5B89\u5168\u4FDD\u5B58\uFF0C\u672C\u6B21\u672A\u63D0\u4EA4")}};function K0(e,t,a,o){return a||{signature:JSON.stringify([e,t]),request:{...t,clientMutationId:o()}}}function Z0(e,t,a,o){if(a.status==="confirmed"){e instanceof $e?e.clearConfirmed(t):e.delete(t);return}let r=Nu(a,o);r?e.set(t,{...o,baseVersion:a.version,quantityUnit:a.inventory.unit,dirty:r,retry:null}):e.delete(t)}function J0(e,t,a){return!a||e.get(t)?.retry||e instanceof $e&&e.recoveryBlocked(t)?!1:(e.delete(t),!e.has(t)&&!(e instanceof $e&&e.issue(t)))}var mt=M(ae(),1);function tT(e){return e?.status==="error"&&e.error==="\u5386\u53F2\u56DE\u6267\u5F85\u6838\u5BF9\uFF0C\u672A\u52A0\u5165\u706F\u5854\u540C\u6B65\u961F\u5217"}function $0(e){return tT(e.sync)?"historical":e.sync?.version===e.version?e.sync.status:"pending"}var ya=M(ae(),1);var ja=M(se(),1);function ed({value:e,onChange:t,search:a,disabled:o,label:r}){let[l,n]=(0,ya.useState)(""),[s,u]=(0,ya.useState)([]),[i,d]=(0,ya.useState)("idle"),[m,f]=(0,ya.useState)(!1),[h,L]=(0,ya.useState)(0),y=(0,ya.useRef)(0),S=(0,ya.useId)();return(0,ya.useEffect)(()=>{e&&(n(""),f(!1))},[e]),(0,ya.useEffect)(()=>{let c=++y.current;if(!m||e||!l.trim()){d("idle");return}d("loading"),u([]);let p=window.setTimeout(()=>{a(l.trim()).then(g=>{y.current===c&&(u(g),d("ready"))}).catch(()=>{y.current===c&&d("error")})},180);return()=>{window.clearTimeout(p),y.current===c&&y.current++}},[l,m,e,a,h]),(0,ja.jsxs)("div",{className:"stocktake-person",onBlur:c=>{c.currentTarget.contains(c.relatedTarget)||f(!1)},children:[(0,ja.jsx)(Fa,{"aria-label":r,role:"combobox","aria-expanded":m&&!e&&!!l.trim(),"aria-controls":S,"aria-autocomplete":"list",value:e?.name??l,disabled:o,placeholder:"\u59D3\u540D / \u5DE5\u53F7",autoComplete:"off",onFocus:()=>f(!0),onKeyDown:c=>{c.key==="Escape"&&f(!1)},onChange:c=>{y.current++,n(c.target.value),f(!0),t(null)}}),m&&!e&&l.trim()&&(0,ja.jsxs)("div",{id:S,className:"stocktake-person-results",role:"listbox","aria-label":"\u5728\u804C\u5458\u5DE5",children:[i==="loading"&&(0,ja.jsx)("p",{role:"status",children:"\u67E5\u627E\u4E2D\u2026"}),i==="error"&&(0,ja.jsx)("button",{type:"button",onClick:()=>L(c=>c+1),children:"\u641C\u7D22\u5931\u8D25\uFF0C\u91CD\u8BD5"}),i==="ready"&&(s.length?s.map(c=>(0,ja.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{y.current++,t(c),n(""),f(!1)},children:[(0,ja.jsx)("span",{children:c.name}),(0,ja.jsx)("small",{children:[c.employeeNo,c.building,c.position].filter(Boolean).join(" \xB7 ")})]},`${c.recordId}:${c.openId}`)):(0,ja.jsx)("p",{children:"\u65E0\u5339\u914D\u5728\u804C\u5458\u5DE5"}))]})]})}var Rt=M(ae(),1);var ce=M(se(),1),gh="image/jpeg,image/png,image/webp",aT={camera:"\u62CD\u7167\u5165\u53E3",album:"\u76F8\u518C\u6216\u6587\u4EF6",paste:"\u526A\u8D34\u677F",drop:"\u62D6\u653E"};function oT(e){let t=e;return t?.response?.status===400&&t.response.data?.detail==="Bad Request"?"\u7167\u7247\u8BF7\u6C42\u683C\u5F0F\u672A\u88AB\u63A5\u6536\uFF0C\u8BF7\u91CD\u65B0\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||[502,504].includes(t?.response?.status||0)?"\u6682\u672A\u6536\u5230\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u70B9\u51FB\u91CD\u8BD5\u4E0A\u4F20\u3002":tt(e)}function aL({target:e,name:t,photos:a=[],canUpload:o,onBusy:r,onPhotoSaved:l,children:n}){let s=(0,Rt.useRef)(null),u=(0,Rt.useRef)(null),i=(0,Rt.useRef)(null),[d,m]=(0,Rt.useState)(!1),[f,h]=(0,Rt.useState)(!1),[L,y]=(0,Rt.useState)([]),[S,c]=(0,Rt.useState)(""),[p,g]=(0,Rt.useState)(""),[x,k]=(0,Rt.useState)(null),R=a.length>=6,I=R?`\u5DF2\u8FBE\u5230\u6BCF\u6761 ${6} \u5F20\u7167\u7247\u4E0A\u9650`:void 0,w=!o||d||R||L.length>0;(0,Rt.useEffect)(()=>()=>i.current?.abort(),[]);async function B(O){if(!o||i.current||!O.length)return;let ee=new AbortController;i.current=ee,m(!0),c(""),g(""),y([]),r(!0);let oe=0;try{for(;oe<O.length;oe++){let Q=O[oe],Re=await B0(e,Q.file,Q.source,Q.id,ee.signal);l(e,Re)}g(`\u5DF2\u4FDD\u5B58 ${O.length} \u5F20`)}catch(Q){ee.signal.aborted||(y(O.slice(oe)),c(`${O[oe].file.name}\uFF1A${oT(Q)}`))}finally{i.current=null,m(!1),r(!1)}}function _(O,ee){if(!O.length||w||i.current)return;if(g(""),O.length+a.length>6){c(`\u6BCF\u6761\u8BB0\u5F55\u6700\u591A ${6} \u5F20\uFF0C\u8FD8\u53EF\u6DFB\u52A0 ${6-a.length} \u5F20\u3002`);return}let oe=O.find(Q=>!gh.split(",").includes(Q.type)||!Q.size||Q.size>10485760);if(oe){c(`${oe.name}\uFF1A\u8BF7\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247\uFF0C\u6BCF\u5F20\u4E0D\u8D85\u8FC7 ${10485760/1024/1024} MB\u3002`);return}B(O.map(Q=>({file:Q,source:ee,id:Da()})))}function W(O){if(!O.currentTarget.contains(O.target))return;let ee=Array.from(O.clipboardData.files),oe=ee.length?ee:Array.from(O.clipboardData.items).filter(Q=>Q.kind==="file").map(Q=>Q.getAsFile()).filter(Q=>Q!==null);oe.length&&!w&&(O.preventDefault(),_(oe,"paste"))}function H(O){O.dataTransfer.types.includes("Files")&&(O.preventDefault(),h(!1),O.currentTarget.contains(O.target)&&_(Array.from(O.dataTransfer.files),"drop"))}return(0,ce.jsxs)("article",{className:`stocktake-row stocktake-photo-row${f?" is-dragging":""}`,"aria-label":`${t}\u76D8\u70B9`,tabIndex:o?0:void 0,onPaste:W,onDrop:H,onDragOver:O=>{!O.dataTransfer.types.includes("Files")||!O.currentTarget.contains(O.target)||(O.preventDefault(),O.dataTransfer.dropEffect=w?"none":"copy",w||h(!0))},onDragLeave:O=>{(!(O.relatedTarget instanceof Node)||!O.currentTarget.contains(O.relatedTarget))&&h(!1)},children:[n(o&&(0,ce.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247\u4E0A\u4F20`,title:I,children:[(0,ce.jsx)("input",{ref:s,type:"file",hidden:!0,accept:gh,capture:"environment",disabled:w,"aria-label":`\u62CD\u6444${t}\u6838\u9A8C\u7167\u7247`,onChange:O=>{let ee=Array.from(O.target.files||[]);O.target.value="",_(ee,"camera")}}),(0,ce.jsx)("input",{ref:u,type:"file",hidden:!0,accept:gh,multiple:!0,disabled:w,"aria-label":`\u9009\u62E9${t}\u6838\u9A8C\u7167\u7247`,onChange:O=>{let ee=Array.from(O.target.files||[]);O.target.value="",_(ee,"album")}}),L.length>0?(0,ce.jsxs)(ce.Fragment,{children:[(0,ce.jsx)(J,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u91CD\u8BD5\u4E0A\u4F20",title:"\u91CD\u8BD5\u4E0A\u4F20",onClick:()=>void B(L),children:(0,ce.jsx)(pu,{})}),(0,ce.jsx)(J,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u53D6\u6D88\u91CD\u8BD5",title:"\u53D6\u6D88\u91CD\u8BD5",onClick:()=>{y([]),c("")},children:(0,ce.jsx)(el,{})})]}):(0,ce.jsxs)(ce.Fragment,{children:[(0,ce.jsx)(J,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u62CD\u7167","aria-description":I,title:I||"\u62CD\u6444\u6838\u9A8C\u7167\u7247",disabled:w,onClick:()=>s.current?.click(),children:d?(0,ce.jsx)(_t,{className:"animate-spin","aria-hidden":"true"}):(0,ce.jsx)(uu,{"aria-hidden":"true"})}),(0,ce.jsx)(J,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u9009\u62E9\u76F8\u518C","aria-description":I,title:I||"\u4ECE\u76F8\u518C\u6216\u6587\u4EF6\u9009\u62E9\u7167\u7247",disabled:w,onClick:()=>u.current?.click(),children:(0,ce.jsx)(du,{"aria-hidden":"true"})})]}),(0,ce.jsx)("span",{role:"status",className:"sr-only",children:d?"\u4FDD\u5B58\u7167\u7247\u4E2D":p})]}),a.length>0&&(0,ce.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247`,children:a.map((O,ee)=>(0,ce.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`\u67E5\u770B${t}\u7B2C ${ee+1} \u5F20\u6838\u9A8C\u7167\u7247`,onClick:()=>k(O),children:[(0,ce.jsx)(tL,{url:mh(e,O.id,"thumbnail"),thumbnail:!0}),ee===0&&a.length>1&&(0,ce.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:a.length})]},O.id))})),S&&(0,ce.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:S}),x&&(0,ce.jsx)(pr,{open:!0,onOpenChange:O=>{O||k(null)},children:(0,ce.jsxs)(hr,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,ce.jsxs)(M0,{children:[(0,ce.jsxs)(gr,{children:[t," \xB7 \u6838\u9A8C\u7167\u7247"]}),(0,ce.jsxs)(kr,{children:[aT[x.source]," \xB7 ",x.uploadedBy," \xB7 \u767B\u8BB0\u4E8E ",new Date(x.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,ce.jsx)(tL,{url:mh(e,x.id,"original")})]})})]})}function tL({url:e,thumbnail:t=!1}){let a=(0,Rt.useContext)(Fs)?.stocktakeImpersonating,[o,r]=(0,Rt.useState)(!1),[l,n]=(0,Rt.useState)();if((0,Rt.useEffect)(()=>{if(!a||o)return;let u=new AbortController,i="";return Xt.get(e,{responseType:"blob",signal:u.signal}).then(({data:d})=>{u.signal.aborted||(i=URL.createObjectURL(d),n({url:e,src:i}))}).catch(()=>{u.signal.aborted||r(!0)}),()=>{u.abort(),i&&URL.revokeObjectURL(i)}},[o,a,e]),o)return t?(0,ce.jsx)(cu,{"aria-hidden":"true"}):(0,ce.jsxs)("div",{className:"stocktake-evidence-status",children:["\u7167\u7247\u52A0\u8F7D\u5931\u8D25 ",(0,ce.jsx)(J,{variant:"outline",onClick:()=>{n(void 0),r(!1)},children:"\u91CD\u65B0\u52A0\u8F7D"})]});let s=a?l?.url===e?l.src:"":e;return s?(0,ce.jsx)("img",{src:s,alt:t?"":"\u5E26\u6C34\u5370\u7684\u76D8\u70B9\u6838\u9A8C\u7167\u7247",loading:t?"lazy":void 0,decoding:"async",onError:()=>r(!0),className:t?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,ce.jsx)(_t,{className:"animate-spin","aria-label":"\u6B63\u5728\u8BFB\u53D6\u7167\u7247"})}var X=M(se(),1),oL=(0,mt.memo)(function({line:t,inventoryIssue:a,month:o,scope:r="sample",readOnly:l,syncState:n,syncWorkerEnabled:s,searchPeople:u,onSaved:i,onPhotoSaved:d,onBusy:m,drafts:f}){let h=n??$0(t),L=sr(),y=Ma(L,"update",t.inventory),S=Ma(L,"confirm",t.inventory),c=`${r}:${o}:${t.inventory.building}:${t.inventory.recordId}`,p=(0,mt.useId)(),g=t.status==="confirmed"||l||!y&&!S?void 0:f.get(c),x=t.inventory.unit,k=g&&!g.retry&&Wh(t,g)?{...g,baseVersion:t.version,quantityUnit:x,quantity:""}:g,[R,I]=(0,mt.useState)(k?.quantity??(t.actualQuantity===null?"":String(t.actualQuantity))),[w,B]=(0,mt.useState)(k?k.person:t.confirmer),[_,W]=(0,mt.useState)(!1),[H,O]=(0,mt.useState)(k?.note??t.note),[,ee]=(0,mt.useState)(0),[oe,Q]=(0,mt.useState)(k?.retry?"error":"ready"),[Re,z]=(0,mt.useState)(null),[Bt,ge]=(0,mt.useState)(k?.retry?"\u4E0A\u6B21\u4FDD\u5B58\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5\u3002":""),G=Nu(t,{quantity:R,person:w,note:H}),Xe=(0,mt.useRef)(!1),Y=(0,mt.useRef)(k?.retry??null),[ve,xt]=(0,mt.useState)(t.version);ve!==t.version&&(xt(t.version),!k&&!Y.current&&(I(t.actualQuantity===null?"":String(t.actualQuantity)),B(t.confirmer),O(t.note))),(0,mt.useEffect)(()=>{if(l||!y&&!S)return;if(!G&&!Y.current){f.delete(c);return}f.set(c,{baseVersion:k?.baseVersion??t.version,quantityUnit:Y.current?k?.quantityUnit:x,quantity:R,person:w,note:H,dirty:G,retry:Y.current});let $=f instanceof $e?f.issue(c):"";$&&(ge($),Q("error"))},[f,c,R,w,H,G,x,l,y,S]),(0,mt.useEffect)(()=>{t.status==="confirmed"&&(I(String(t.actualQuantity)),B(t.confirmer),O(t.note),f instanceof $e?f.clearConfirmed(c):f.delete(c))},[t.status,t.actualQuantity,t.confirmer,t.note,f,c]);let V=!!Y.current,K;try{K=Y.current?JSON.parse(Y.current.signature)[0]:void 0}catch{}let me=f instanceof $e?f.issue(c):"",Ee=f instanceof $e&&!!f.readTask(`bulk:${r}:${o}:${t.inventory.building}`),Ve=k?.baseVersion!==void 0&&k.baseVersion!==t.version&&!V,ze=_||!!Ee||l||!y&&!S||t.status==="confirmed"||oe==="submitting"||f instanceof $e&&f.recoveryBlocked(c)||Ve,Ae=!l&&(y||S)&&!Ee&&!V&&oe!=="submitting"&&!(f instanceof $e&&f.recoveryBlocked(c)),Ft=!!Ee||V||Ve||!!me||l||!y&&!S||t.status==="confirmed"||oe==="submitting",pt=R.trim()&&Number.isFinite(Number(R))?Math.round((Number(R)-t.inventory.quantity)*1e3)/1e3:null,St=()=>{Q("ready"),ge("")};async function F($){if(Xe.current||ze||Y.current&&K!==$)return;let Qe=!!Y.current;if($==="confirm"?!S:!y)return;let Oe;try{if(Oe=Y.current?Y.current.request.actualQuantity:Kh(R),$==="confirm"&&!Y.current){if(Oe===null)throw new Error("\u8BF7\u586B\u5199\u5B9E\u9645\u6570\u91CF");if(!w)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");if(pt!==0&&!H.trim())throw new Error("\u8BF7\u586B\u5199\u5DEE\u5F02\u8BF4\u660E")}}catch(_e){Q("error"),ge(tt(_e));return}let et={scope:r,month:o,building:t.inventory.building,recordId:t.inventory.recordId,expectedVersion:t.version,...$==="confirm"?{expectedBookQuantity:t.inventory.quantity}:{},actualQuantity:Oe,confirmer:w,note:H};Y.current=K0($,et,Y.current,()=>Da()),f.set(c,{quantityUnit:Qe?k?.quantityUnit:x,quantity:R,person:w,note:H,dirty:G,retry:Y.current});try{f instanceof $e&&f.assertSaved(c)}catch(_e){Qe||(Y.current=null,f.set(c,{baseVersion:t.version,quantityUnit:x,quantity:R,person:w,note:H,dirty:G,retry:null})),Q("error"),ge(tt(_e));return}Xe.current=!0,Q("submitting"),z($),ge(""),m(t.inventory.recordId,!0);try{let _e=await j0($,Y.current.request);Y.current=null,Z0(f,c,_e.line,{quantity:_e.line.inventory.unit===x?R:"",person:w,note:H}),i(_e.line,_e.sheetVersion);let la=f instanceof $e?f.issue(c):"";ge(la),Q(la?"error":"success")}catch(_e){let la=_e?.response?.status;!Qe&&la&&[400,403,404,409,422].includes(la)&&(Y.current=null,f.set(c,{baseVersion:t.version,quantityUnit:x,quantity:R,person:w,note:H,dirty:G,retry:null})),Q("error"),ge(tt(_e))}finally{Xe.current=!1,z(null),m(t.inventory.recordId,!1)}}let lt=($,Qe)=>(0,X.jsxs)(X.Fragment,{children:[(0,X.jsxs)("div",{className:"stocktake-item",children:[(0,X.jsx)("strong",{title:t.inventory.name,children:t.inventory.name}),(0,X.jsx)("small",{children:[t.inventory.sku,t.inventory.specification,t.inventory.specialty||"\u672A\u586B\u4E13\u4E1A"].filter(Boolean).join(" \xB7 ")}),(0,X.jsx)("span",{className:"stocktake-mobile-location",children:t.inventory.location}),Qe]}),(0,X.jsx)("span",{className:"stocktake-location",children:t.inventory.location||"\u2014"}),(0,X.jsx)("div",{className:"stocktake-reasons",children:t.reasons.map(Oe=>(0,X.jsx)(ol,{variant:"outline",className:Oe==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:Oe==="random"?"\u62BD\u67E5":"\u53D8\u52A8"},Oe))}),(0,X.jsxs)("div",{className:"stocktake-number",children:[(0,X.jsx)("span",{className:"stocktake-mobile-label",children:"\u53F0\u8D26"}),a?(0,X.jsx)("small",{title:"\u8BF7\u6838\u5BF9\u5E93\u5B58\u53F0\u8D26",children:a}):t.inventory.quantity,(0,X.jsx)("small",{children:t.inventory.unit})]}),(0,X.jsxs)("div",{className:"stocktake-actual",children:[(0,X.jsxs)("label",{children:[(0,X.jsx)("span",{className:"stocktake-mobile-label",children:"\u5B9E\u76D8"}),t.quantityReviewRequired&&(0,X.jsxs)("small",{children:["\u5355\u4F4D\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u6309",x||"\u65B0\u5355\u4F4D","\u91CD\u65B0\u586B\u5199\u6570\u91CF"]}),(0,X.jsx)(Fa,{"aria-label":`${t.inventory.name}\u5B9E\u9645\u6570\u91CF`,inputMode:"decimal",value:R,placeholder:"\u6570\u91CF",disabled:Ft,onChange:Oe=>{I(Oe.target.value),St()}})]}),$]}),(0,X.jsxs)("div",{className:`stocktake-number ${pt?"stocktake-difference":""}`,children:[(0,X.jsx)("span",{className:"stocktake-mobile-label",children:"\u5DEE\u5F02"}),pt===null?"\u2014":pt>0?`+${pt}`:pt]}),(0,X.jsxs)("div",{className:"stocktake-confirmer",children:[(0,X.jsx)("span",{className:"stocktake-mobile-label",children:"\u786E\u8BA4\u4EBA"}),t.status==="confirmed"?(0,X.jsxs)("span",{children:[t.confirmer?.name,(0,X.jsx)("small",{className:"stocktake-confirmed-time",children:t.confirmedAt?new Date(t.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,X.jsx)(ed,{label:`${t.inventory.name}\u786E\u8BA4\u4EBA`,value:w,disabled:Ft,search:u,onChange:Oe=>{B(Oe),St()}})]}),(0,X.jsx)("div",{className:"stocktake-row-actions",children:t.status==="confirmed"?s&&h==="error"?(0,X.jsx)(ol,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"\u5DF2\u786E\u8BA4 \xB7 \u7ED3\u679C\u5F85\u6838\u5BF9"}):s&&(h==="pending"||h==="syncing")?(0,X.jsx)(ol,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"\u5DF2\u786E\u8BA4 \xB7 \u540E\u53F0\u540C\u6B65\u4E2D"}):(0,X.jsx)(ol,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"\u5DF2\u786E\u8BA4"}):(0,X.jsxs)(X.Fragment,{children:[y&&(0,X.jsx)(J,{size:"sm",variant:"ghost",disabled:ze||!y||V&&K!=="draft",onClick:()=>void F("draft"),children:oe==="submitting"&&Re==="draft"?"\u6682\u5B58\u4E2D":V&&K==="draft"?"\u6838\u5BF9\u539F\u6682\u5B58":"\u6682\u5B58"}),S&&(0,X.jsx)(J,{size:"sm",disabled:ze||!S||V&&K!=="confirm",onClick:()=>void F("confirm"),children:oe==="submitting"&&Re==="confirm"?"\u786E\u8BA4\u4E2D":V&&K==="confirm"?"\u6838\u5BF9\u539F\u786E\u8BA4":"\u786E\u8BA4"})]})}),(H.length>0||pt!==null&&pt!==0)&&(0,X.jsxs)("label",{className:"stocktake-line-note",children:[(0,X.jsx)("span",{children:"\u5DEE\u5F02\u8BF4\u660E"}),(0,X.jsx)(Fa,{"aria-label":`${t.inventory.name}\u5DEE\u5F02\u8BF4\u660E`,value:H,disabled:Ft,maxLength:1e3,onChange:Oe=>{O(Oe.target.value),St()}})]}),!y&&!S&&t.status==="draft"&&(0,X.jsx)("div",{className:"stocktake-line-feedback",children:L.stocktakeReadOnly?"\u5F53\u524D\u4F1A\u8BDD\u53EA\u8BFB":Ma(L,"update")||Ma(L,"confirm")?"\u6B64\u6761\u76EE\u4E0D\u5728\u53EF\u529E\u7406\u7684\u4E13\u4E1A\u8303\u56F4\u5185\uFF0C\u4EC5\u4F9B\u67E5\u770B":"\u5F53\u524D\u8D26\u53F7\u4EC5\u6709\u67E5\u770B\u6743\u9650"}),Ee&&(0,X.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"\u672C\u697C\u6279\u91CF\u8BF7\u6C42\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u6253\u5F00\u6279\u91CF\u786E\u8BA4\u67E5\u8BE2\u539F\u4EFB\u52A1\u3002"}),V&&K==="refresh-line"&&(0,X.jsx)(J,{size:"sm",variant:"outline",disabled:ze||!y,onClick:()=>void F("refresh-line"),children:"\u6838\u5BF9\u539F\u53F0\u8D26\u5237\u65B0"}),me&&(0,X.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[me,f instanceof $e&&f.canDiscardObsoleteDraft(c)&&(0,X.jsx)(J,{size:"sm",variant:"outline",disabled:l||!y&&!S||!!Ee||V||oe==="submitting",onClick:()=>{if(!(l||!y&&!S||Ee||V||oe==="submitting")){if(!f.discardObsoleteDraft(c)){ge("\u65E7\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),Q("error");return}I(t.actualQuantity===null?"":String(t.actualQuantity)),B(t.confirmer),O(t.note),ge(""),Q("ready"),ee(Oe=>Oe+1)}},children:"\u653E\u5F03\u65E7\u8349\u7A3F\uFF0C\u91CD\u65B0\u6838\u5BF9"})]}),Ve&&(0,X.jsxs)("div",{role:"alert",children:["\u670D\u52A1\u5668\u76D8\u70B9\u6570\u636E\u5DF2\u66F4\u65B0\uFF0C\u539F\u8349\u7A3F\u5DF2\u4FDD\u7559\u3002",(0,X.jsx)(J,{variant:"outline",size:"sm",disabled:!Ae,onClick:()=>{if(!J0(f,c,Ae)){ge("\u539F\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),Q("error");return}I(t.actualQuantity===null?"":String(t.actualQuantity)),B(t.confirmer),O(t.note),ge(""),Q("ready")},children:"\u4F7F\u7528\u670D\u52A1\u5668\u6700\u65B0\u6570\u636E"})]}),(G||oe==="error"||oe==="success")&&t.status!=="confirmed"&&(0,X.jsx)("div",{className:"stocktake-line-feedback",role:oe==="error"?"alert":"status",children:oe==="error"?(0,X.jsxs)(X.Fragment,{children:[(0,X.jsx)("span",{children:Bt}),y&&!V&&Bt.includes("\u5E93\u5B58\u5DF2\u53D8\u5316")&&(0,X.jsx)(J,{size:"sm",variant:"outline",onClick:()=>void F("refresh-line"),children:"\u66F4\u65B0\u53F0\u8D26\u6570\u91CF"})]}):oe==="success"&&!G?"\u8349\u7A3F\u5DF2\u4FDD\u5B58":G?"\u672A\u4FDD\u5B58":null})]});return(0,X.jsx)(aL,{target:{month:o,building:t.inventory.building,recordId:t.inventory.recordId,scope:r},name:t.inventory.name,photos:t.photos,canUpload:!Ft&&y,onBusy:$=>{W($),m(`photo:${c}:${p}`,$)},onPhotoSaved:d,children:lt})});var vr=M(se(),1);function rL({month:e,onChange:t,label:a,disabled:o=!1}){let r=Bu();return(0,vr.jsxs)("div",{role:"group","aria-label":`${a}\u5207\u6362`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,vr.jsx)(J,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0A\u4E2A\u6708`,disabled:o||e<="2000-01",onClick:()=>t(hd(e,-1)),children:(0,vr.jsx)(Jr,{})}),(0,vr.jsx)(Fa,{"aria-label":a,type:"month",value:e,min:"2000-01",max:r,disabled:o,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:l=>{let n=l.target.value;n&&Pu(n,r)===n&&t(n)}}),(0,vr.jsx)(J,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0B\u4E2A\u6708`,disabled:o||e>=r,onClick:()=>t(hd(e,1)),children:(0,vr.jsx)($r,{})})]})}var Na=M(ae(),1);var de=M(se(),1);function lL({open:e,onOpenChange:t,sheet:a,pending:o,currentMatches:r,balance:l=!1,profession:n,search:s,drafts:u,searchPeople:i,onSubmitting:d,onSaved:m,onAccepted:f}){let h=u instanceof $e?u:null,L=a.scope||"review",y=`bulk:${L}:${a.month}:${a.building}`,S=h?.readTask(y),c=S?.retry?.request,p=!S||!!(c&&c.month===a.month&&c.building===a.building&&c.scope===L&&typeof c.clientMutationId=="string"&&Array.isArray(c.lines)||!c&&S.accepted?.month===a.month&&S.accepted?.building===a.building&&typeof S.accepted?.id=="string"),[g,x]=(0,Na.useState)(p&&c?.confirmer||null),[k,R]=(0,Na.useState)("ready"),[I,w]=(0,Na.useState)(""),[B,_]=(0,Na.useState)([]),W=(0,Na.useRef)(!1),H=(0,Na.useRef)(p&&S?.accepted||null),O=(0,Na.useRef)(p&&S?.retry||null),[ee,oe]=(0,Na.useState)(0),Q=O.current?.request,Re=!!(Q||H.current),z=Q?.lines.length??H.current?.count??o.length,Bt=sr(),ge=Bt.specialties||[],G=To(Bt,"confirm",o),Xe=Bt.effectiveAuthorization?.baseline.rules.some(me=>me.id==="lighthouse-stocktake-manage"),Y=n==="unassigned"?"\u672A\u586B\u4E13\u4E1A":n==="all"||n==="own"?ge.length?ge.join("\u3001")+(Xe?"\u53CA\u672A\u586B\u4E13\u4E1A":""):"\u5168\u90E8\u4E13\u4E1A":n;(0,Na.useEffect)(()=>{e&&(R("ready"),w(""),a.bulkTask&&["queued","running"].includes(a.bulkTask.status)?(H.current=a.bulkTask,x(a.bulkTask.confirmer||null),V()):a.bulkTask?.confirmer&&x(a.bulkTask.confirmer))},[e]);let ve=me=>`${L}:${a.month}:${a.building}:${me}`,xt=me=>{let Ee=H.current?.status==="success"?H.current.failures??[]:me.latestBulk?.failures??[],Ve=O.current?.request.lines.map(ze=>ze.recordId)??me.latestBulk?.recordIds??[];oe(H.current?.confirmedCount??Ve.length-Ee.length);for(let ze of Vh(me.lines,Ve,Ee))u.delete(ve(ze));O.current=null,H.current=null,h?.deleteTask(y),m(me),_(Ee),R("success")};async function V(){if(W.current)return;if(!p||h?.recoveryBlocked(y)){w(h?.issue(y)||"\u539F\u6279\u91CF\u8BF7\u6C42\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),R("error");return}let me=!!(O.current||H.current);w("");try{let Ee=$=>{H.current=$.status==="error"?null:$,h?.saveTask(y,{retry:O.current,accepted:H.current}),R("accepted"),f?.($)},Ve=O.current?.request,ze=Ve?.lines??o.map($=>({recordId:$.inventory.recordId,expectedVersion:$.version})),Ae=new Map(r.map($=>[$.inventory.recordId,$.version])),Ft=ze.length===Ae.size&&ze.every($=>Ae.get($.recordId)===$.expectedVersion);if(Ve&&!H.current&&!Ft){W.current=!0,R("accepted"),d(!0);let $=await $c({...Ve,id:Ve.clientMutationId});if($.status==="error")throw new Error("\u539F\u6279\u6B21\u672A\u5B8C\u6210\uFF0C\u8BF7\u6062\u590D\u539F\u7B5B\u9009\u8303\u56F4\u540E\u91CD\u8BD5\u3002");H.current=$}if(H.current){W.current=!0,R("accepted"),d(!0);let $=await ph(H.current,Ee);xt($);return}if(!Ft||!o.length)throw new Error("\u7B5B\u9009\u7ED3\u679C\u5DF2\u53D8\u5316\uFF0C\u8BF7\u5173\u95ED\u540E\u91CD\u65B0\u6838\u5BF9\u3002");if(!O.current&&o.some($=>u.get(ve($.inventory.recordId))?.retry))throw new Error("\u8BF7\u5148\u6838\u5BF9\u539F\u5355\u6761\u76D8\u70B9\u8BF7\u6C42\uFF0C\u518D\u529E\u7406\u6279\u91CF\u786E\u8BA4");if(!G)throw new Error("\u5F53\u524D\u6743\u9650\u4E0D\u80FD\u786E\u8BA4\u6240\u9009\u76D8\u70B9\u6761\u76EE");if(!g)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");let pt=O.current?.request.lines||Yh({...a,lines:o},u),St={scope:L,...l?{balance:!0}:{},month:a.month,building:a.building,expectedVersion:a.version,confirmer:g,lines:pt},F=JSON.stringify(St);O.current||(O.current={signature:F,request:{...St,clientMutationId:Da()}}),h?.saveTask(y,{retry:O.current,accepted:H.current}),h?.assertSaved(y),W.current=!0,R("submitting"),d(!0);let lt=await H0(O.current.request,Ee);xt(lt)}catch(Ee){let Ve=Ee?.response?.status;O.current&&!me&&!H.current&&(!W.current||Ve&&[400,403,404,409,422].includes(Ve))&&(O.current=null,h?.deleteTask(y)),w(tt(Ee)),R("error")}finally{W.current=!1,d(!1)}}let K=me=>{k==="submitting"||k==="accepted"||(me&&(R("ready"),w("")),t(me))};return(0,de.jsx)(pr,{open:e,onOpenChange:K,children:(0,de.jsxs)(hr,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,de.jsx)(gr,{children:k==="success"?B.length?"\u90E8\u5206\u6761\u76EE\u5DF2\u786E\u8BA4":"\u6279\u91CF\u786E\u8BA4\u6210\u529F":l?"\u4E00\u952E\u76D8\u5E73 \xB7 "+(L==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8"):Re?"\u6838\u5BF9\u6279\u91CF\u786E\u8BA4\u7ED3\u679C":"\u4E00\u952E\u786E\u8BA4\u5E93\u5B58\u6838\u76D8"}),(0,de.jsx)(kr,{className:"sr-only",children:Re?"\u6838\u5BF9\u4E0A\u6B21\u6279\u91CF\u786E\u8BA4\u7684\u7ED3\u679C":"\u786E\u8BA4\u5F53\u524D\u7B5B\u9009\u8303\u56F4\u5185\u6240\u6709\u5206\u9875\u7684\u5F85\u76D8\u6761\u76EE"}),k==="success"?B.length?(0,de.jsxs)("div",{className:"space-y-2",children:[(0,de.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[a.building,"\u672C\u6B21\u5DF2\u786E\u8BA4 ",ee," \u9879\uFF0C",B.length," \u9879\u672A\u786E\u8BA4\uFF0C\u5DF2\u4FDD\u7559\u8349\u7A3F\u4F9B\u91CD\u8BD5\u3002"]}),(0,de.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:B.map(me=>(0,de.jsxs)("li",{children:[me.name,"\uFF1A",me.reason]},me.recordId))})]}):(0,de.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[a.building,L==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8","\u5DF2\u786E\u8BA4 ",ee," \u9879\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"]}):(0,de.jsxs)(de.Fragment,{children:[(0,de.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,de.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,de.jsx)("strong",{children:Re?`\u539F\u6279\u6B21 ${z} \u9879`:`${z} \u9879\u5F85\u786E\u8BA4`})]}),Re?(0,de.jsx)("p",{className:"text-sm text-slate-600",children:"\u6B63\u5728\u6838\u5BF9\u539F\u6279\u6B21\u3002\u7B5B\u9009\u8303\u56F4\u53D8\u5316\u540E\u53EA\u67E5\u8BE2\u539F\u7ED3\u679C\uFF0C\u4E0D\u63D0\u4EA4\u65B0\u8BB0\u5F55\u3002"}):(0,de.jsxs)("div",{className:"space-y-1 text-sm text-slate-600",children:[(0,de.jsxs)("p",{className:"break-all",children:[Y,s&&` \xB7 \u641C\u7D22\u201C${s}\u201D`]}),l?(0,de.jsxs)(de.Fragment,{children:[(0,de.jsx)("p",{children:"\u4EC5\u5C06\u672C\u6E05\u5355\u5F53\u524D\u7B5B\u9009\u4E0B\u5404\u9875\u7684\u7A7A\u767D\u5F85\u76D8\u9879\u6309\u53F0\u8D26\u6570\u91CF\u786E\u8BA4\u3002\u8BF7\u5148\u6838\u5B9E\u5B9E\u7269\u4E0E\u53F0\u8D26\u4E00\u81F4\u3002"}),(0,de.jsx)("p",{children:"\u8DF3\u8FC7\u5DF2\u586B\u5199\u3001\u5DF2\u6709\u8349\u7A3F\u548C\u9700\u6838\u67E5\u7684\u6761\u76EE\uFF0C\u4E0D\u4FEE\u6539\u5E93\u5B58\uFF0C\u4E5F\u4E0D\u81EA\u52A8\u7ED3\u5355\u3002"}),!z&&(0,de.jsx)("p",{role:"status",children:"\u5F53\u524D\u8303\u56F4\u5185\u6CA1\u6709\u53EF\u76D8\u5E73\u7684\u7A7A\u767D\u6761\u76EE\u3002"})]}):(0,de.jsxs)(de.Fragment,{children:[(0,de.jsx)("p",{children:"\u4EC5\u786E\u8BA4\u5F53\u524D\u7B5B\u9009\u547D\u4E2D\u7684\u53EF\u529E\u7406\u5F85\u76D8\u9879\uFF0C\u5305\u542B\u5176\u4ED6\u5206\u9875\u3002\u5DF2\u76D8\u548C\u7B5B\u9009\u5916\u7684\u8BB0\u5F55\u4FDD\u6301\u4E0D\u53D8\u3002"}),(0,de.jsx)("p",{children:"\u4FDD\u7559\u624B\u586B\u6570\u91CF\uFF0C\u7A7A\u767D\u6570\u91CF\u6309\u53F0\u8D26\u8865\u9F50\u3002"})]})]}),(0,de.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,de.jsx)("span",{children:"\u6279\u91CF\u786E\u8BA4\u4EBA"}),(0,de.jsx)(ed,{label:"\u6279\u91CF\u786E\u8BA4\u4EBA",value:g,onChange:x,search:i,disabled:k==="submitting"||k==="accepted"||!!O.current})]}),k==="accepted"&&(0,de.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"\u8BF7\u6C42\u5DF2\u53D7\u7406\uFF0C\u6B63\u5728\u6838\u67E5\u4EBA\u5458\u548C\u5E93\u5B58\u2026"}),I&&(0,de.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:I})]}),(0,de.jsxs)(An,{children:[(0,de.jsx)(J,{variant:"outline",disabled:k==="submitting"||k==="accepted",onClick:()=>K(!1),children:k==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),k!=="success"&&(0,de.jsx)(J,{disabled:k==="submitting"||k==="accepted"||!Re&&!G||!o.length&&!H.current&&!O.current,onClick:()=>void V(),children:k==="accepted"?"\u5904\u7406\u4E2D\u2026":k==="submitting"?"\u6B63\u5728\u63D0\u4EA4\u2026":H.current?"\u67E5\u8BE2\u5904\u7406\u7ED3\u679C":O.current?"\u6838\u5BF9\u539F\u6279\u91CF\u8BF7\u6C42":`\u786E\u8BA4\u8FD9 ${z} \u9879`})]})]})})}var br=M(ae(),1);var bt=M(se(),1);function nL({open:e,onOpenChange:t,sheet:a,onSubmitting:o,onSaved:r}){let l=Bc(sr(),a),[n,s]=(0,br.useState)("ready"),[u,i]=(0,br.useState)(""),d=(0,br.useRef)(!1),m=(0,br.useRef)(null);(0,br.useEffect)(()=>{e&&(s("ready"),i(""))},[e]);let f=a.latestBulk;async function h(){if(!(!l||d.current||!f||f.status!=="confirmed")){d.current=!0,s("submitting"),i(""),o(!0);try{(!m.current||m.current.batchId!==f.id||m.current.expectedVersion!==a.version)&&(m.current={month:a.month,building:a.building,scope:a.scope||"review",expectedVersion:a.version,batchId:f.id,clientMutationId:Da()}),r(await F0(m.current)),m.current=null,s("success")}catch(L){i(tt(L)),s("error")}finally{d.current=!1,o(!1)}}}return(0,bt.jsx)(pr,{open:e,onOpenChange:L=>{d.current||t(L)},children:(0,bt.jsxs)(hr,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,bt.jsx)(gr,{children:n==="success"?"\u6279\u91CF\u786E\u8BA4\u5DF2\u64A4\u9500":"\u64A4\u9500\u6700\u8FD1\u4E00\u6B21\u6279\u91CF\u786E\u8BA4"}),(0,bt.jsx)(kr,{className:"sr-only",children:"\u6062\u590D\u672C\u6279\u6761\u76EE\u7684\u786E\u8BA4\u524D\u8349\u7A3F\uFF0C\u4FDD\u7559\u5176\u4ED6\u786E\u8BA4\u8BB0\u5F55"}),n==="success"?(0,bt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"\u5DF2\u6062\u590D\u5F85\u76D8\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"}):(0,bt.jsxs)(bt.Fragment,{children:[(0,bt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,bt.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,bt.jsxs)("strong",{children:[f?.count||0," \u9879"]})]}),(0,bt.jsxs)("p",{className:"text-sm text-slate-600",children:["\u786E\u8BA4\u4EBA\uFF1A",f?.confirmer.name," \xB7"," ",f?.confirmedAt?new Date(f.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"\u2014"]}),(0,bt.jsx)("p",{className:"text-sm text-slate-600",children:"\u6062\u590D\u8FD9\u6279\u6761\u76EE\u786E\u8BA4\u524D\u7684\u6570\u91CF\u3001\u786E\u8BA4\u4EBA\u548C\u5F85\u76D8\u72B6\u6001\u3002\u6B64\u524D\u9010\u9879\u786E\u8BA4\u7684\u8BB0\u5F55\u4FDD\u7559\u3002"}),u&&(0,bt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:u})]}),(0,bt.jsxs)(An,{children:[(0,bt.jsx)(J,{variant:"outline",disabled:n==="submitting",onClick:()=>t(!1),children:n==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),n!=="success"&&(0,bt.jsx)(J,{disabled:!l||n==="submitting"||f?.status!=="confirmed",onClick:()=>void h(),children:n==="submitting"?"\u6B63\u5728\u64A4\u9500\u2026":"\u64A4\u9500\u672C\u6279\u786E\u8BA4"})]})]})})}var C=M(se(),1),sL=50,rT={sent:"\u5DF2\u53D1\u9001\u901A\u77E5",completed:"\u5DF2\u5B8C\u6210\uFF0C\u672A\u53D1\u9001",missing:"\u672A\u751F\u6210\uFF0C\u672A\u53D1\u9001",pending:"\u53D1\u9001\u7ED3\u679C\u5F85\u786E\u8BA4\uFF0C\u8BF7\u52FF\u91CD\u590D\u53D1\u9001",review:"\u56DE\u6267\u5F85\u6838\u5BF9\uFF0C\u8BF7\u52FF\u91CD\u590D\u53D1\u9001",unavailable:"\u672A\u80FD\u53D1\u9001\uFF0C\u8BF7\u6838\u5BF9\u8D23\u4EFB\u4EBA\u548C\u901A\u77E5\u914D\u7F6E"},lT=e=>`${rT[e.status]}${e.sent>0?` \xB7 \u5DF2\u901A\u77E5\u5E93\u623F\u8D23\u4EFB\u4EBA ${e.sent} \u4EBA`:""}`,td=Bu;function kh({onBack:e,allowedBuildings:t=mc,month:a,onMonthChange:o,scope:r,onScopeChange:l,initialBuilding:n,onBuildingChange:s,initialFilter:u,drafts:i,readOnlyReason:d}){let m=sr(),f=m.specialties||[],[h,L]=(0,D.useState)(()=>f.length?"own":"all"),y=(0,D.useCallback)(b=>Gh(b,h,m.specialties||[]),[h,m.specialties]),S=m.stocktakeReadOnly===!0,c=Ma(m,"create"),p=n&&t.includes(n)?n:t[0],[g,x]=(0,D.useState)(null),[k,R]=(0,D.useState)(null),I=!!k&&(k.lines.length>0?k.lines.every(b=>y(b.inventory.specialty)):!f.length&&h==="all"),w=To(m,"confirm",k?.lines||[]),B=To(m,"update",k?.lines||[]),_=Bc(m,k),[W,H]=(0,D.useState)("loading"),[O,ee]=(0,D.useState)(""),[oe,Q]=(0,D.useState)(!1),[Re,z]=(0,D.useState)(null),Bt=(0,D.useRef)(!1),ge=(0,D.useRef)(!0);(0,D.useEffect)(()=>(ge.current=!0,()=>{ge.current=!1}),[]);let[G,Xe]=(0,D.useState)(null),[Y,ve]=(0,D.useState)("idle"),[xt,V]=(0,D.useState)(""),[K,me]=(0,D.useState)(!1),[Ee,Ve]=(0,D.useState)(0),[ze,Ae]=(0,D.useState)(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),[Ft,pt]=(0,D.useState)(""),[St,F]=(0,D.useState)(1),[lt,$]=(0,D.useState)(new Set),Qe=(0,D.useRef)(0),Oe=(0,D.useRef)(!1),et=(0,D.useRef)(new Map),_e=(0,D.useRef)(new Map),la=(0,D.useRef)(new Map),ad=(0,D.useRef)(new Map),[yh,Cu]=(0,D.useState)(null),[vh,bh]=(0,D.useState)(!1),En=m.lighthouseStocktakeBalance===!0&&w&&B,[cL,od]=(0,D.useState)(!1),[rd,xh]=(0,D.useState)(null),[Iu,Dn]=(0,D.useState)(""),[Sh,Lh]=(0,D.useState)(!1),[dL,wu]=(0,D.useState)(0),[fL,ld]=(0,D.useState)(0),nd=(0,D.useRef)(""),[Ch,Ih]=(0,D.useState)(),Ru=(0,D.useRef)(0),sd=(0,D.useRef)(!1),Au=(0,D.useRef)(null),Pt=(0,D.useRef)(""),pe=`${r}:${a}:${p}`,[Mn,ud]=(0,D.useState)(!1),[Xa,wh]=(0,D.useState)(a),[cl,On]=(0,D.useState)([]),[Nt,xr]=(0,D.useState)("ready"),[Tu,ro]=(0,D.useState)(""),[Rh,dl]=(0,D.useState)(null),Sr=(0,D.useRef)(!1),fl=(0,D.useRef)(!0),lo=(0,D.useRef)(null),ml=(b,A)=>JSON.stringify([b,[...A].sort()]),[mL,Eu]=(0,D.useState)("");(0,D.useEffect)(()=>(fl.current=!0,()=>{fl.current=!1}),[]);let pl=Mn&&g?.month===Xa&&mL===Xa,Ah=(0,D.useMemo)(()=>t.map(b=>{let A=pl?g?.buildings.find(j=>j.building===b):void 0,E=A?.review,N=pl?!A||A.status==="not_started"||!E||E.status==="not_started"?"missing":E.status==="completed"&&A.status==="completed"?"completed":"open":void 0;return{building:b,status:N,disabled:N!=="open",progress:A&&E&&N==="open"?`\u62BD\u76D8 ${A.confirmed}/${A.total} \xB7 \u6838\u76D8 ${E.confirmed}/${E.total}`:void 0}}),[t,pl,g,Xa]),hl=Ah.filter(b=>!b.disabled);(0,D.useEffect)(()=>{if(Mn&&Nt==="done"||!Mn||Sr.current)return;let b=!1;return wh(a),Eu(""),xr("ready"),ro(""),dl(null),On([]),xu(a).then(A=>{b||(_e.current.set(a,A),x(A),Eu(a))}).catch(A=>{b||ro(`\u76D8\u70B9\u8303\u56F4\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5\uFF1A${tt(A)}`)}),()=>{b=!0}},[Mn,a]);let We=rd?.key===pe&&rd.version===k?.version?rd.status:null,pL=(0,D.useMemo)(()=>new Map(We?.lineStates?.map(b=>[b[0],b])),[We]),Th=We?We.pending+We.syncing+We.success+We.error:0,Bn=Ou(k),Lr=JSON.stringify([m.accountId,Bn,pe]),Du=!S&&!!k&&(k.browseStatus||k.status)==="open"&&k.month===a&&k.building===p&&k.scope===r&&a===td()&&(k.lines.some(b=>b.status==="draft")||!!k.browseLines?.some(b=>b.status==="draft")),Qa=Du&&Ch?.key===Lr?Ch:void 0,Cr=(0,D.useMemo)(()=>{if(!k||!Qa?.value?.rows.length)return k;let b=new Map(Qa.value.rows.map(E=>[E.recordId,E])),A=E=>{let N=b.get(E.inventory.recordId);return E.status==="draft"&&N&&N.stockFingerprint===E.stockFingerprint&&Number.isFinite(N.quantity)&&N.quantity>=0&&N.quantity!==E.inventory.quantity?{...E,inventory:{...E.inventory,quantity:N.quantity}}:E};return{...k,lines:k.lines.map(A),browseLines:k.browseLines?.map(A)}},[k,Qa?.value]);Pt.current=pe,(0,D.useEffect)(()=>z(null),[pe]),(0,D.useEffect)(()=>{if(!Du)return;let b=new AbortController,A=!1;async function E(){if(A||b.signal.aborted||document.visibilityState==="hidden")return;A=!0;let j=nd.current===Lr;nd.current="";try{let re=await N0(a,p,r,b.signal,j);if(!b.signal.aborted&&re.sheetVersion&&re.sheetVersion!==k?.version){await Ir(!0);return}b.signal.aborted||Ih({key:Lr,value:re,unavailable:!1})}catch{b.signal.aborted||Ih(re=>({key:Lr,value:re?.key===Lr?re.value:null,unavailable:!0}))}finally{A=!1}}E();let N=setInterval(()=>void E(),3e4);return document.addEventListener("visibilitychange",E),()=>{b.abort(),clearInterval(N),document.removeEventListener("visibilitychange",E)}},[Du,Lr,fL,a,p,r,k?.version]),(0,D.useEffect)(()=>{let b=!1,A,E=Date.now();if(Dn(""),S||!k||k.month!==a||k.building!==p||k.scope!==r||a<"2026-10")return;let N=k.version;async function j(){try{let re=await G0(a,p,r);if(b)return;xh({key:pe,version:N,status:re}),Dn("");let Ye=Date.now()-E,Ua=re.pending+re.syncing>0;if(re.workerEnabled!==!1&&(Ua||Ye<12e4&&re.error>0)){let Ut=Ua&&Date.now()<Ru.current?250:Ua&&Ye<12e3?1200:Ye<12e4?5e3:3e4;A=setTimeout(()=>void j(),Ut)}}catch(re){if(b)return;Dn(tt(re)),Date.now()-E<12e4&&(A=setTimeout(()=>void j(),5e3))}}return j(),()=>{b=!0,A&&clearTimeout(A)}},[a,p,r,k?.month,k?.building,k?.scope,k?.version,dL,S]);async function hL(){if(S||!B||!k||!We?.error||We.workerEnabled===!1||sd.current)return;sd.current=!0;let b=pe;Au.current?.key!==b&&(Au.current={key:b,id:Da()}),Lh(!0),Dn("");try{let A=await V0({month:a,building:p,scope:r,clientMutationId:Au.current.id});Au.current=null,Pt.current===b&&(Ru.current=Date.now()+3e3,xh({key:b,version:k.version,status:A}),wu(E=>E+1))}catch(A){Pt.current===b&&Dn(tt(A))}finally{Lh(!1),sd.current=!1}}let Mu=r==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8",Wt=a===td(),Ir=(0,D.useCallback)(async(b=!1)=>{let A=++Qe.current;b&&(Ve(N=>N+1),wu(N=>N+1),ld(N=>N+1)),ee("");let E=`${r}:${a}:${p}`;if(!b&&et.current.get(E)){R(et.current.get(E)),x(_e.current.get(a)||null),Xe(_e.current.get(a)?.generation||null),H("ready");return}et.current.get(E)||(R(null),H("loading"));try{let[N,j]=await Promise.all([Su(a,p,r),xu(a)]);if(A!==Qe.current)return;let re=et.current.get(E),Ye=pd(N,re);et.current.set(E,Ye),_e.current.set(a,j),R(Ye),x(j),Xe(j.generation||null),me(!1),H("ready")}catch(N){A===Qe.current&&(ee(tt(N)),H("error"))}},[a,p,r]);(0,D.useEffect)(()=>(Ir(),()=>{Qe.current++}),[Ir]),(0,D.useEffect)(()=>{F(1),pt(""),Ae(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),Cu(null),od(!1)},[r,a,p,u]),(0,D.useEffect)(()=>{V(""),ve("idle"),me(!1)},[a]),(0,D.useEffect)(()=>{if(!G||G.month!==a||K||!(G.status==="queued"||G.status==="running"||G.status==="error"&&G.retryAt))return;let b=!1,A,E=Qe.current,N=Date.now()+12e4,j=async()=>{try{let re=await xu(a);if(b||E!==Qe.current)return;if(_e.current.set(a,re),x(re),V(""),!et.current.get(pe)&&re.buildings.some(Ua=>Ua.building===p&&(r==="review"?Ua.review?.status:Ua.status)!=="not_started")){let Ua=await Su(a,p,r);if(b||E!==Qe.current)return;let Ut=pd(Ua,et.current.get(pe));et.current.set(pe,Ut),R(Ut),H("ready")}Xe(re.generation||null);let Ye=re.generation;if(!Ye||!(Ye.status==="queued"||Ye.status==="running"||Ye.status==="error"&&Ye.retryAt))return;if(Date.now()>=N){me(!0);return}A=setTimeout(()=>void j(),2e3)}catch(re){!b&&E===Qe.current&&(V(`\u751F\u6210\u72B6\u6001\u8BFB\u53D6\u5931\u8D25\uFF1A${tt(re)}`),me(!0))}};return A=setTimeout(()=>void j(),500),()=>{b=!0,clearTimeout(A)}},[G?.id,G?.status,G?.retryAt,a,p,pe,r,K,Ee]);let Eh=(0,D.useCallback)(b=>{let A=b.toLocaleLowerCase(),E=la.current.get(A);if(!E){E=P0(b),la.current.set(A,E);let N=E;N.finally(()=>{la.current.get(A)===N&&la.current.delete(A)}).catch(()=>{}),la.current.size>100&&la.current.delete(la.current.keys().next().value)}return E},[]),gL=(0,D.useCallback)((b,A)=>{let E=et.current.get(pe);if(!E||Ou(E)!==Bn)return;ee(j=>j==="\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE"?"":j);let N={...E,version:Math.max(E.version,A),lines:E.lines.map(j=>j.inventory.recordId!==b.inventory.recordId||j.inventory.building!==b.inventory.building||j.inventory.specialty!==b.inventory.specialty?j:j.version>b.version?md(j,b):md(b,j))};et.current.set(pe,N),Pt.current===pe&&(b.status==="confirmed"&&(Ru.current=Date.now()+3e3),b.status==="draft"&&E.lines.some(j=>j.inventory.recordId===b.inventory.recordId&&j.stockFingerprint!==b.stockFingerprint)&&ld(j=>j+1),R(N))},[pe,Bn]),kL=(0,D.useCallback)((b,A)=>{let E=`${b.scope}:${b.month}:${b.building}`,N=et.current.get(E);if(E!==pe||!N||Ou(N)!==Bn)return;let j={...N,lines:N.lines.map(re=>re.inventory.recordId===b.recordId&&!re.photos?.some(Ye=>Ye.id===A.id)?{...re,photos:[...re.photos||[],A]}:re)};et.current.set(E,j),Pt.current===E&&R(j)},[pe,Bn]),yL=(0,D.useCallback)((b,A)=>$(E=>{let N=new Set(E);return A?N.add(b):N.delete(b),N}),[]),Dh=(0,D.useMemo)(()=>({filter:ze,search:Ft}),[ze,Ft]),Pn=(0,D.useDeferredValue)(Dh),Nn=Pn!==Dh,na=(0,D.useMemo)(()=>[...Cr?.lines||[],...Cr?.browseLines||[]].filter(b=>y(b.inventory.specialty)),[Cr,y]),id=(0,D.useMemo)(()=>na.filter(b=>b.status==="confirmed").length,[na]),Mh=(0,D.useMemo)(()=>na.filter(Zh).length,[na]),Mo=(0,D.useMemo)(()=>Jh(na,Pn.filter,Pn.search),[na,Pn]),gl=(0,D.useMemo)(()=>{if(!Cr)return[];let b=new Set(Mo);return Cr.lines.filter(A=>A.status==="draft"&&b.has(A))},[r,Cr,Mo]),Oh=()=>gl.filter(b=>{let A=`${pe}:${b.inventory.recordId}`;return b.actualQuantity===null&&!b.confirmer&&!b.note&&!b.quantityReviewRequired&&!i.has(A)&&!(i instanceof $e&&i.issue(A))&&!Qa?.value?.issues?.[b.inventory.recordId]}),Un=k?.bulkTask?.status==="queued"||k?.bulkTask?.status==="running"||i instanceof $e&&!!i.readTask(`bulk:${pe}`),vL=(0,D.useMemo)(()=>{let b=k?.latestBulk?.recordIds;if(I||!b?.length)return I;let A=new Set(na.map(E=>E.inventory.recordId));return b.every(E=>A.has(E))},[I,k?.latestBulk,na]),cd=Math.max(1,Math.ceil(Mo.length/sL)),wr=Math.min(St,cd),Bh=(0,D.useMemo)(()=>Xh(Mo),[Mo]),bL=(0,D.useMemo)(()=>Qh(Bh,wr,sL),[Bh,wr]),xL=k?.lines.filter(b=>b.status==="confirmed").length||0,Ph=b=>{let A=ad.current.get(b);return A||(A=Da(),ad.current.set(b,A)),A};async function SL(){if(!(!c||Oe.current||!Wt)){Oe.current=!0,ve("submitting"),V("");try{let b=await q0({month:a,clientMutationId:Ph(`generate:${a}`)});if(ad.current.delete(`generate:${a}`),ve("idle"),Pt.current!==pe)return;Xe(b),me(!1),(b.status==="success"||b.status==="error"&&!b.retryAt)&&await Ir(!0)}catch(b){if(Pt.current!==pe){ve("idle");return}V(`\u751F\u6210\u8BF7\u6C42\u672A\u786E\u8BA4\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u6216\u91CD\u8BD5\uFF1A${tt(b)}`),ve("error")}finally{Oe.current=!1}}}function LL(b,A){if(Sr.current||Xa!==a||!Wt||!c||Nt==="done")return;let E=A?[...new Set([...cl,b])].filter(j=>hl.some(re=>re.building===j)):cl.filter(j=>j!==b),N=t.filter(j=>E.includes(j));On(N),lo.current&&ml(Xa,lo.current.buildings)!==ml(a,N)&&(xr("ready"),ro(""),dl(null))}async function CL(){if(!Wt||!c||a!==td()||Sr.current||Nt==="submitting"||Nt==="done"||!pl||!g||g.month!==a)return;let b=t.filter(j=>cl.includes(j)&&hl.some(re=>re.building===j));if(!b.length)return;let A=ml(a,b),E=lo.current,N=E&&ml(E.month,E.buildings)===A?E:{month:a,buildings:b,clientMutationId:Da()};lo.current=N,Sr.current=!0,xr("submitting"),ro(""),dl(null);try{let j=await _0(N),re=new Map(j.results.map(Ye=>[Ye.building,Ye]));if(re.size!==j.results.length||b.some(Ye=>!re.has(Ye)))throw new Error("\u8FD4\u56DE\u7684\u697C\u680B\u4E0E\u672C\u6B21\u9009\u62E9\u4E0D\u4E00\u81F4");if(!fl.current)return;lo.current=null,dl(j.results),On([]),xr("done")}catch(j){if(!fl.current)return;let re=z0(j);ro(re?"\u8BF7\u6C42\u8D85\u65F6\uFF0C\u53D1\u9001\u7ED3\u679C\u672A\u786E\u8BA4\u3002\u5BF9\u76F8\u540C\u697C\u680B\u91CD\u8BD5\u4F1A\u6CBF\u7528\u672C\u6B21\u8BF7\u6C42\u7F16\u53F7\u3002":`\u53D1\u9001\u7ED3\u679C\u672A\u786E\u8BA4\u6216\u8BF7\u6C42\u5931\u8D25\uFF1A${tt(j)}`),xr("error")}finally{Sr.current=!1}}let IL=!!hl.length&&hl.every(b=>cl.includes(b.building)),dd=t.filter(b=>cl.includes(b)),Nh=!!lo.current&&ml(lo.current.month,lo.current.buildings)!==ml(a,dd),wL=Wt&&c&&a===td()&&pl&&g?.month===a&&dd.length>0;async function RL(){if(!(!w||!k||Oe.current||lt.size)){if(xL!==k.lines.length){Ae("pending"),pt(""),F(1),ee("\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE");return}Oe.current=!0,H("submitting"),ee("");try{let b=await X0({scope:r,month:a,building:p,expectedVersion:k.version,clientMutationId:Ph(`finish:${pe}:${k.version}`)}),A={...k,...b};et.current.set(pe,A),Pt.current===pe&&(R(A),H("ready"))}catch(b){Pt.current===pe&&(ee(tt(b)),H("error"))}finally{Oe.current=!1}}}let Lt=lt.size>0||W==="submitting"||Y==="submitting",Uh=To(m,"export",k?.lines||[]),qh=!!(k&&k.month===a&&k.building===p&&k.scope===r&&k.lines.length&&t.includes(p)&&To(m,"read",k.lines)&&Uh);async function AL(){if(!qh||!k||Bt.current||Lt||W==="loading")return;Bt.current=!0,Q(!0),z(null);let b=pe;try{let[A,{downloadStocktakeExport:E}]=await Promise.all([U0(a,p,r),import("./chunks/inventory-stocktake.export-MJAKYT36.mjs")]);if(!ge.current||Pt.current!==b)return;if(!A||A.month!==a||A.building!==p||A.scope!==r)throw new Error("\u5BFC\u51FA\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u6216\u697C\u680B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5");let N=E(A);z({error:!1,text:`\u5DF2\u751F\u6210 ${p}${Mu}\u8868\u683C\uFF0C\u5171 ${N} \u6761\u8BB0\u5F55`})}catch(A){ge.current&&Pt.current===b&&z({error:!0,text:`\u5BFC\u51FA\u5931\u8D25\uFF1A${tt(A)}`})}finally{Bt.current=!1,ge.current&&Q(!1)}}let qn=G?.month===a&&(G.status==="queued"||G.status==="running"),zn=G?.month===a?G.buildings.filter(b=>b.status==="error")||[]:[],zh=(0,D.useMemo)(()=>{if(!k)return null;let b=k.createdAt;k.completedAt&&k.completedAt>b&&(b=k.completedAt);for(let A of[k.lines,k.browseLines??[]])for(let E of A)E.updatedAt>b&&(b=E.updatedAt);return b},[k]);return(0,C.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,C.jsx)(O0,{title:Mu,updatedAt:zh?new Date(zh).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"\u2014",actions:(0,C.jsxs)(J,{"aria-label":"\u8FD4\u56DE\u706F\u5854\u5DE5\u4F5C\u53F0",variant:"outline",disabled:Lt,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:e,children:[(0,C.jsx)(nu,{className:"h-4 w-4"}),"\u8FD4\u56DE\u5DE5\u4F5C\u53F0"]})}),(0,C.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[m.stocktakeImpersonating&&(0,C.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"\u4EE3\u767B\u5F55 \xB7 \u53EA\u8BFB"}),d==="unverified-ledger"&&(0,C.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"\u5386\u53F2\u76D8\u70B9\u53EA\u8BFB\uFF0C\u5C1A\u672A\u6838\u9A8C\u63A5\u7BA1"}),(0,C.jsxs)(Up,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,C.jsxs)(qp,{className:"stocktake-command border-b border-blue-100",children:[(0,C.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"\u76D8\u70B9\u9875\u9762",children:["sample","review"].map(b=>(0,C.jsx)(J,{variant:r===b?"secondary":"ghost","aria-current":r===b?"page":void 0,disabled:Lt,onClick:()=>{b!==r&&(R(null),H("loading"),l(b))},children:b==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8"},b))}),(0,C.jsxs)("div",{className:"stocktake-title",children:[(0,C.jsxs)("div",{className:"stocktake-title-left",children:[(0,C.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,C.jsx)(dr,{className:"h-5 w-5 text-blue-600"}),Mu,"\u6E05\u5355"]}),!!na.length&&id===na.length&&(0,C.jsx)(ol,{variant:"secondary",children:"\u5DF2\u5B8C\u6210"})]}),(0,C.jsxs)("div",{className:"stocktake-command-actions",children:[(0,C.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["\u4E13\u4E1A",(0,C.jsxs)("select",{"aria-label":"\u76D8\u70B9\u4E13\u4E1A",value:h,disabled:Lt,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:b=>{L(b.target.value),F(1)},children:[!!f.length&&(0,C.jsxs)("option",{value:"own",children:["\u672C\u4E13\u4E1A\uFF08",f.join("\u3001"),"\uFF09\u53CA\u672A\u586B\u4E13\u4E1A"]}),(0,C.jsx)("option",{value:"all",children:"\u5168\u90E8\u4E13\u4E1A"}),_h.map(b=>(0,C.jsx)("option",{value:b,children:b},b)),(0,C.jsx)("option",{value:"unassigned",children:"\u672A\u586B\u4E13\u4E1A"})]})]}),Uh&&(0,C.jsxs)(J,{variant:"outline",size:"sm",disabled:!qh||oe||Lt||W==="loading",onClick:()=>void AL(),title:"\u5BFC\u51FA\u5F53\u524D\u697C\u680B\u6709\u5BFC\u51FA\u6743\u9650\u7684\u5168\u90E8\u8BB0\u5F55",children:[oe?(0,C.jsx)(_t,{className:"h-4 w-4 animate-spin"}):(0,C.jsx)(iu,{className:"h-4 w-4"}),oe?"\u5BFC\u51FA\u4E2D\u2026":`\u5BFC\u51FA${p}${f.length?"\u672C\u4E13\u4E1A":"\u5168\u90E8"}\u8BB0\u5F55`]}),(0,C.jsx)(rL,{label:"\u76D8\u70B9\u6708\u4EFD",month:a,disabled:Lt,onChange:b=>{o(b),F(1),Ae("all")}}),(0,C.jsxs)(J,{variant:"outline",size:"sm",disabled:Lt||W==="loading",onClick:()=>{wu(b=>b+1),Du&&(nd.current=Lr,ld(b=>b+1)),Ir(!0)},"aria-label":"\u5237\u65B0\u76D8\u70B9\u72B6\u6001",children:[(0,C.jsx)(mu,{className:"h-4 w-4"}),"\u5237\u65B0"]}),Wt&&c&&(0,C.jsxs)(J,{size:"sm",disabled:Lt||qn||W==="loading",onClick:()=>void SL(),children:[(0,C.jsx)(fu,{className:"h-4 w-4"}),Y==="submitting"?"\u63D0\u4EA4\u4E2D\u2026":qn?"\u751F\u6210\u4E2D":"\u751F\u6210\u672C\u6708\u6E05\u5355"]}),Wt&&c&&(0,C.jsxs)(J,{size:"sm",variant:"outline",disabled:Lt||W==="loading",onClick:()=>{wh(a),On([]),xr("ready"),ro(""),dl(null),ud(!0)},children:[(0,C.jsx)(su,{className:"h-4 w-4"}),"\u53D1\u9001\u76D8\u70B9\u901A\u77E5"]})]})]}),(0,C.jsx)("nav",{className:"stocktake-building-nav","aria-label":"\u76D8\u70B9\u697C\u680B",children:t.map(b=>{let A=et.current.get(`${r}:${a}:${b}`),E=g?.month===a?g.buildings.find(Ut=>Ut.building===b):null,N=r==="review"?E?.review:E,j=A&&[...A.lines,...A.browseLines||[]].filter(Ut=>y(Ut.inventory.specialty)),re=N?.professionCounts?.filter(Ut=>y(Ut.specialty)),Ye=j?.length??re?.reduce((Ut,fd)=>Ut+fd.total,0)??(h==="all"?N?.total:void 0),Ua=j?.filter(Ut=>Ut.status==="confirmed").length??re?.reduce((Ut,fd)=>Ut+fd.confirmed,0)??N?.confirmed??0;return(0,C.jsxs)(J,{disabled:Lt,"aria-pressed":b===p,variant:"ghost",onClick:()=>{s(b),F(1),Ae("all")},children:[b,(0,C.jsx)("span",{children:N?.status==="not_started"&&!A?"\u672A\u751F\u6210":Ye===void 0?"\u2014":`${Ua}/${Ye}`})]},b)})})]}),(Y==="submitting"||qn||zn.length>0||xt||G?.month===a&&G.status==="success")&&(0,C.jsxs)("div",{className:`stocktake-generation ${zn.length||xt?"stocktake-generation-error":""}`,role:zn.length||xt?"alert":"status",children:[Y==="submitting"?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(_t,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u63D0\u4EA4\u751F\u6210\u4EFB\u52A1\u2026"]}):xt?(0,C.jsx)("span",{children:xt}):qn?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(_t,{className:`h-4 w-4 ${K?"":"animate-spin"}`}),(0,C.jsx)("span",{children:K?"\u540E\u53F0\u4ECD\u5728\u751F\u6210\uFF0C\u53EF\u79BB\u5F00\u9875\u9762":`\u6B63\u5728\u751F\u6210 \xB7 ${G?.buildings.filter(b=>b.status==="done").length||0}/${G?.buildings.length||0} \u680B`})]}):zn.length?(0,C.jsxs)("span",{children:[jh(zn),G?.retryAt?" \xB7 \u5C06\u81EA\u52A8\u91CD\u8BD5":""]}):(0,C.jsx)("span",{children:"\u672C\u6708\u6E05\u5355\u5DF2\u751F\u6210"}),K&&(0,C.jsx)(J,{size:"sm",variant:"outline",onClick:()=>void Ir(!0),children:"\u67E5\u770B\u8FDB\u5EA6"})]}),Re&&(0,C.jsx)("div",{className:Re.error?"stocktake-error":"stocktake-generation",role:Re.error?"alert":"status",children:Re.text}),O&&(0,C.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,C.jsx)("span",{children:O}),(0,C.jsx)(J,{size:"sm",variant:"outline",disabled:Lt,onClick:()=>void Ir(!0),children:"\u91CD\u65B0\u52A0\u8F7D"})]}),W==="loading"&&(0,C.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,C.jsx)(_t,{className:"animate-spin"}),"\u52A0\u8F7D\u4E2D"]}),W!=="loading"&&!k&&W!=="error"&&(0,C.jsxs)("div",{className:"stocktake-empty",children:[(0,C.jsx)(dr,{className:"h-7 w-7 text-slate-300"}),(0,C.jsxs)("span",{children:[p," \xB7"," ",qn?"\u6E05\u5355\u751F\u6210\u4E2D":Wt?"\u5C1A\u672A\u751F\u6210\u76D8\u70B9\u6E05\u5355":"\u672C\u6708\u6682\u65E0\u76D8\u70B9\u660E\u7EC6"]})]}),k&&k.scope===r&&k.month===a&&k.building===p&&(0,C.jsxs)("section",{"aria-busy":Nn,className:"stocktake-list",children:[k.bulkTask&&(0,C.jsx)("div",{className:"stocktake-generation",role:k.bulkTask.status==="error"?"alert":"status",children:k.bulkTask.status==="error"?k.bulkTask.error:"\u6279\u91CF\u786E\u8BA4\u5904\u7406\u4E2D\uFF0C\u8349\u7A3F\u5DF2\u4FDD\u7559"}),!S&&(Iu||Th>0)&&(0,C.jsxs)("div",{className:"stocktake-generation",role:Iu||We?.error?"alert":"status",children:[(0,C.jsx)("span",{children:We?.workerEnabled===!1?"\u98DE\u4E66\u7ED3\u679C\u540C\u6B65\u672A\u542F\u7528":Iu||(We?.error?`\u98DE\u4E66\u540C\u6B65\u5931\u8D25 ${We.error} \u9879 \xB7 ${We.message}`:We&&We.pending+We.syncing>0?`\u98DE\u4E66\u540C\u6B65\u4E2D \xB7 \u5DF2\u540C\u6B65 ${We.success}/${Th}`:"\u98DE\u4E66\u5DF2\u540C\u6B65")}),B&&We?.workerEnabled!==!1&&!!We?.error&&(0,C.jsx)(J,{size:"sm",variant:"outline",disabled:Sh||!B,onClick:()=>void hL(),children:Sh?"\u63D0\u4EA4\u4E2D\u2026":"\u91CD\u8BD5\u540C\u6B65"}),Iu&&!We?.error&&(0,C.jsx)(J,{size:"sm",variant:"outline",onClick:()=>wu(b=>b+1),children:"\u91CD\u65B0\u67E5\u8BE2\u540C\u6B65\u72B6\u6001"})]}),(0,C.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,C.jsxs)("div",{className:"stocktake-list-title",children:[p,Mu,"\u6E05\u5355",(0,C.jsxs)("span",{className:"stocktake-progress",children:["\u5DF2\u76D8 ",(0,C.jsx)("b",{children:id})," / ",na.length]}),(0,C.jsxs)("span",{className:"stocktake-progress",children:["\u5F85\u76D8 ",(0,C.jsx)("b",{children:na.length-id})]}),(0,C.jsxs)("span",{className:`stocktake-progress ${Mh?"stocktake-difference":""}`,children:["\u5DEE\u5F02 ",(0,C.jsx)("b",{children:Mh})]}),Nn&&(0,C.jsx)(_t,{"aria-label":"\u7B5B\u9009\u4E2D",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,C.jsxs)("div",{className:"stocktake-toolbar",children:[(0,C.jsx)("div",{className:"stocktake-filter","aria-label":"\u76D8\u70B9\u72B6\u6001",children:[["all","\u5168\u90E8"],["pending","\u5F85\u76D8"],["confirmed","\u5DF2\u76D8"],["difference","\u5DEE\u5F02"],["surplus","\u76D8\u76C8"],["shortage","\u76D8\u4E8F"],["matched","\u4E00\u81F4"]].map(([b,A])=>(0,C.jsx)(J,{size:"sm",variant:ze===b?"secondary":"ghost","aria-pressed":ze===b,onClick:()=>{Ae(b),F(1)},children:A},b))}),En&&Wt&&!Un&&k.status==="open"&&(0,C.jsx)(J,{size:"sm",disabled:Lt||W==="loading"||Nn||!gl.length,onClick:()=>{bh(!0),Cu(Oh())},children:"\u4E00\u952E\u76D8\u5E73"}),(r==="review"||En&&Un)&&w&&Wt&&(Un||k.status==="open"&&(I||gl.length>0))&&(0,C.jsx)(J,{size:"sm",disabled:Lt||W==="loading"||Nn||!Un&&!gl.length,onClick:()=>{bh(!1),Cu(gl)},children:Un?"\u67E5\u770B\u5904\u7406\u7ED3\u679C":f.length?"\u4E00\u952E\u786E\u8BA4\u672C\u4E13\u4E1A":"\u4E00\u952E\u786E\u8BA4"}),(r==="review"||En)&&_&&vL&&Wt&&k.latestBulk?.status==="confirmed"&&(0,C.jsx)(J,{size:"sm",variant:"outline",disabled:Lt,onClick:()=>od(!0),children:"\u4E00\u952E\u64A4\u9500"}),(0,C.jsxs)("div",{className:"stocktake-search",children:[(0,C.jsx)(hu,{"aria-hidden":"true"}),(0,C.jsx)(Fa,{"aria-label":"\u67E5\u627E\u76D8\u70B9\u6761\u76EE",placeholder:"\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u5E93\u4F4D\u7B49",title:"\u53EF\u6309\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u89C4\u683C\u3001\u54C1\u724C\u3001\u5E93\u4F4D\u3001\u4E13\u4E1A\u3001\u786E\u8BA4\u4EBA\u6216\u5DE5\u53F7\u7EC4\u5408\u641C\u7D22\uFF0C\u5173\u952E\u8BCD\u7528\u7A7A\u683C\u5206\u9694",value:Ft,onChange:b=>{pt(b.target.value),F(1)}})]})]}),(ze!=="all"||Ft.trim())&&(0,C.jsxs)("div",{className:"stocktake-filter-summary",children:[(0,C.jsx)("span",{role:"status",children:Nn?"\u7B5B\u9009\u4E2D\u2026":`\u7B5B\u9009\u7ED3\u679C ${Mo.length} / ${na.length} \u9879`}),(0,C.jsx)(J,{size:"sm",variant:"ghost",onClick:()=>{pt(""),Ae("all"),F(1)},children:"\u6E05\u9664\u641C\u7D22\u548C\u72B6\u6001\u7B5B\u9009"})]})]}),k.shortfall>0&&(0,C.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["\u968F\u673A\u5019\u9009\u4E0D\u8DB3 ",k.shortfall," \u9879\uFF0C\u8FD1\u671F\u5DF2\u76D8\u6761\u76EE\u672A\u91CD\u590D\u62BD\u53D6\u3002"]}),Wt&&k.status!=="completed"&&Ma(m,"update")&&(0,C.jsx)("p",{className:"stocktake-photo-hint",children:"\u53EF\u5C06\u7167\u7247\u62D6\u5230\u5BF9\u5E94\u8BB0\u5F55\uFF0C\u6216\u9009\u4E2D\u8BB0\u5F55\u540E\u6309 Ctrl+V \u7C98\u8D34\u3002"}),Qa?.unavailable&&(0,C.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"\u53F0\u8D26\u6682\u672A\u66F4\u65B0\uFF0C\u663E\u793A\u6700\u8FD1\u53EF\u7528\u7684\u6570\u91CF\u3002"}),!Qa?.unavailable&&!!Qa?.value?.unavailable&&(0,C.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[Qa.value.unavailable," \u9879\u5F85\u6838\u5BF9",Object.entries(Qa.value.reasons||{}).map(([b,A])=>` \xB7 ${b} ${A} \u9879`)]}),(0,C.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,C.jsx)("span",{children:"\u7269\u54C1 / \u7C7B\u522B\u53F7"}),(0,C.jsx)("span",{className:"stocktake-location",children:"\u5E93\u4F4D"}),(0,C.jsx)("span",{children:"\u6765\u6E90"}),(0,C.jsx)("span",{className:"stocktake-number",children:"\u53F0\u8D26\u6570\u91CF"}),(0,C.jsx)("span",{children:"\u5B9E\u76D8\u6570\u91CF"}),(0,C.jsx)("span",{className:"stocktake-number",children:"\u5DEE\u5F02"}),(0,C.jsx)("span",{children:"\u786E\u8BA4\u4EBA"}),(0,C.jsx)("span",{className:"stocktake-action-head",children:"\u64CD\u4F5C"})]}),bL.map(b=>(0,C.jsxs)("section",{"aria-label":`${b.name}\u76D8\u70B9\u5206\u7EC4`,children:[(0,C.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,C.jsx)("span",{children:b.name}),(0,C.jsxs)("small",{children:["\u5DF2\u76D8 ",b.confirmed," / ",b.total]})]}),b.lines.map(A=>{let E=pL.get(A.inventory.recordId);return(0,C.jsx)(oL,{line:A,inventoryIssue:A.status==="draft"?Qa?.value?.issues?.[A.inventory.recordId]:void 0,scope:r,month:a,syncState:E?.[1]===A.version?E[2]:void 0,syncWorkerEnabled:We?.workerEnabled!==!1&&!S,readOnly:!Wt||k.status==="completed"||!!(k.bulkTask&&["queued","running"].includes(k.bulkTask.status))||W==="submitting",searchPeople:Eh,onSaved:gL,onPhotoSaved:kL,onBusy:yL,drafts:i},`${r}:${k.month}:${k.building}:${A.inventory.recordId}:${A.inventory.unit}:${A.lastUndoneAt||""}`)})]},b.name)),!Mo.length&&(0,C.jsx)("div",{className:"stocktake-empty",children:k.lines.length||k.browseLines?.length?"\u5F53\u524D\u7B5B\u9009\u4E0B\u6CA1\u6709\u5339\u914D\u6761\u76EE":"\u672C\u697C\u672C\u6708\u65E0\u76D8\u70B9\u6761\u76EE"}),(0,C.jsxs)("div",{className:"stocktake-footer",children:[(0,C.jsxs)("span",{children:["\u7B2C ",wr," / ",cd," \u9875 \xB7 \u5171 ",Mo.length," \u9879"]}),(0,C.jsxs)("div",{children:[(0,C.jsx)(J,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0A\u4E00\u9875",disabled:wr<=1||Lt,onClick:()=>F(wr-1),children:(0,C.jsx)(Jr,{})}),(0,C.jsx)(J,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0B\u4E00\u9875",disabled:wr>=cd||Lt,onClick:()=>F(wr+1),children:(0,C.jsx)($r,{})}),w&&I&&(0,C.jsx)(J,{disabled:!Wt||Lt||k.status==="completed",onClick:()=>void RL(),children:k.status==="completed"?"\u5DF2\u5B8C\u6210":W==="submitting"?"\u4FDD\u5B58\u4E2D\u2026":f.length?"\u5B8C\u6210\u672C\u4E13\u4E1A\u76D8\u70B9":"\u5B8C\u6210\u672C\u697C\u76D8\u70B9"})]})]})]})]})]}),(r==="review"||En)&&k?.scope===r&&k.month===a&&k.building===p&&(0,C.jsx)(lL,{open:yh!==null,onOpenChange:b=>{b||Cu(null)},sheet:Cr||k,pending:yh??[],balance:vh,currentMatches:vh?Oh():gl,profession:h,search:Pn.search.trim(),drafts:i,searchPeople:Eh,onSubmitting:b=>{Pt.current===pe&&H(b?"submitting":"ready")},onAccepted:b=>{let A={...k,bulkTask:b};et.current.set(pe,A),Pt.current===pe&&R(A)},onSaved:b=>{let A={...b,browseLines:b.browseLines??k.browseLines,browseStatus:b.browseStatus??k.browseStatus};et.current.set(pe,A),Pt.current===pe&&(Ru.current=Date.now()+3e3,R(A),ee(""))}},pe),Mn&&Wt&&c&&(0,C.jsx)(pr,{open:!0,onOpenChange:b=>{!b&&!Sr.current&&ud(!1)},children:(0,C.jsxs)(hr,{className:"max-h-[90dvh] max-w-[min(32rem,calc(100vw-2rem))] overflow-y-auto border-blue-100 bg-white",children:[(0,C.jsx)(gr,{className:"break-words",children:"\u53D1\u9001\u76D8\u70B9\u901A\u77E5"}),(0,C.jsxs)(kr,{className:"text-sm text-slate-600",children:["\u9009\u62E9 ",Xa," \u7684\u5DF2\u6388\u6743\u697C\u680B\uFF0C\u5411\u6240\u9009\u697C\u680B\u7684",(0,C.jsx)("strong",{children:"\u5E93\u623F\u8D23\u4EFB\u4EBA"}),"\u53D1\u9001\u76D8\u70B9\u901A\u77E5\u3002"]}),pl?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsxs)("div",{className:"flex flex-wrap items-center justify-between gap-2 text-sm",children:[(0,C.jsxs)("label",{className:"flex items-center gap-2",children:[(0,C.jsx)("input",{type:"checkbox",checked:IL,disabled:!hl.length||Nt==="submitting"||Nt==="done",onChange:b=>{if(Sr.current||Nt==="done")return;let A=b.target.checked?hl.map(N=>N.building):[],E=t.filter(N=>A.includes(N));On(E),Nh&&(xr("ready"),ro(""),dl(null))}}),"\u5168\u9009\u53EF\u901A\u77E5\u697C\u680B"]}),(0,C.jsxs)("span",{role:"status",children:["\u5DF2\u9009 ",dd.length," \u680B"]})]}),(0,C.jsx)("div",{className:"max-h-[min(18rem,40vh)] overflow-y-auto rounded-lg border border-blue-100",children:Ah.map(b=>{let A=b.status==="open"?"\u672A\u5B8C\u6210":b.status==="completed"?"\u4E24\u9879\u5747\u5DF2\u5B8C\u6210":b.status==="missing"?"\u5C1A\u672A\u751F\u6210\u5B8C\u6574\u6E05\u5355":"\u6B63\u5728\u8BFB\u53D6\u76D8\u70B9\u72B6\u6001";return(0,C.jsxs)("div",{className:"flex min-h-11 items-center gap-3 border-b border-blue-50 px-3 py-2 last:border-0",children:[(0,C.jsx)("input",{type:"checkbox","aria-label":`\u9009\u62E9${b.building}`,checked:cl.includes(b.building),disabled:b.disabled||Nt==="submitting"||Nt==="done",onChange:E=>LL(b.building,E.target.checked)}),(0,C.jsxs)("span",{className:"min-w-0 flex-1 break-words text-sm",children:[(0,C.jsx)("strong",{className:"mr-2",children:b.building}),(0,C.jsxs)("span",{className:"text-slate-600",children:[A,b.progress?` \xB7 ${b.progress}`:""]})]})]},b.building)})}),Nt==="done"&&Rh&&(0,C.jsxs)("div",{role:"status",className:"rounded-lg border border-blue-100 bg-blue-50/50 p-3 text-sm",children:[(0,C.jsx)("p",{className:"mb-2 font-medium",children:"\u672C\u6B21\u5B9E\u9645\u53D1\u9001\u7ED3\u679C\uFF08\u6309\u697C\u680B\uFF09"}),(0,C.jsx)("ul",{className:"space-y-1",children:Rh.map(b=>(0,C.jsxs)("li",{className:"break-words",children:[(0,C.jsx)("strong",{children:b.building}),"\uFF1A",lT(b)]},b.building))})]}),Tu&&(0,C.jsx)("p",{role:"alert",className:"break-words text-sm text-red-600",children:Tu})]}):(0,C.jsx)("div",{role:"status",className:"flex flex-wrap items-center gap-2 rounded-lg bg-slate-50 p-3 text-sm",children:Tu?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)("span",{role:"alert",className:"break-words",children:Tu}),(0,C.jsx)(J,{size:"sm",variant:"outline",onClick:()=>{if(g?.month!==Xa)return;ro(""),Eu("");let b=Xa;xu(b).then(A=>{!fl.current||Xa!==b||(_e.current.set(b,A),x(A),Eu(b))}).catch(A=>{fl.current&&Xa===b&&ro(`\u76D8\u70B9\u8303\u56F4\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5\uFF1A${tt(A)}`)})},children:"\u91CD\u8BD5\u8BFB\u53D6"})]}):(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(_t,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u8BFB\u53D6\u697C\u680B\u76D8\u70B9\u8303\u56F4\u2026"]})}),(0,C.jsxs)(An,{className:"flex flex-wrap gap-2",children:[(0,C.jsx)(J,{variant:"outline",disabled:Nt==="submitting",onClick:()=>ud(!1),children:Nt==="done"?"\u5173\u95ED":"\u53D6\u6D88"}),Nt!=="done"&&(0,C.jsx)(J,{disabled:!wL||Nt==="submitting"||Lt,onClick:()=>void CL(),children:Nt==="submitting"?"\u53D1\u9001\u4E2D\u2026":Nt==="error"&&lo.current&&!Nh?"\u4F7F\u7528\u76F8\u540C\u697C\u680B\u91CD\u8BD5":"\u53D1\u9001\u901A\u77E5"})]})]})}),(r==="review"||En)&&k?.scope===r&&k.month===a&&k.building===p&&(0,C.jsx)(nL,{open:cL,onOpenChange:od,sheet:k,onSubmitting:b=>{Pt.current===pe&&H(b?"submitting":"ready")},onSaved:b=>{let A={...b,browseLines:b.browseLines??k.browseLines,browseStatus:b.browseStatus??k.browseStatus},E=new Set(k.lines.filter(N=>N.status==="confirmed").map(N=>N.inventory.recordId));A.lines.filter(N=>N.status==="draft"&&E.has(N.inventory.recordId)).forEach(N=>i.delete(`${r}:${a}:${p}:${N.inventory.recordId}`)),et.current.set(pe,A),Pt.current===pe&&(R(A),ee(""))}},`undo:${pe}`)]})}var uL=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
.lh-stocktake .mr-2 {
  margin-right: calc(var(--spacing) * 2);
}
.lh-stocktake .mb-2 {
  margin-bottom: calc(var(--spacing) * 2);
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
.lh-stocktake .max-h-\\[min\\(18rem\\,40vh\\)\\] {
  max-height: min(18rem, 40vh);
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
.lh-stocktake .min-h-11 {
  min-height: calc(var(--spacing) * 11);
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
.lh-stocktake .max-w-\\[min\\(32rem\\,calc\\(100vw-2rem\\)\\)\\] {
  max-width: min(32rem, calc(100vw - 2rem));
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
.lh-stocktake .flex-1 {
  flex: 1;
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
.lh-stocktake .border-blue-50 {
  border-color: var(--color-blue-50);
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
.lh-stocktake .bg-blue-50\\/50 {
  background-color: color-mix(in srgb, oklch(97% 0.014 254.604) 50%, transparent);
  @supports (color: color-mix(in lab, red, red)) {
    background-color: color-mix(in oklab, var(--color-blue-50) 50%, transparent);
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
.lh-stocktake .bg-slate-50 {
  background-color: var(--color-slate-50);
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
.lh-stocktake .font-medium {
  --lh-st-font-weight: var(--font-weight-medium);
  font-weight: var(--font-weight-medium);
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
.lh-stocktake .break-words {
  overflow-wrap: break-word;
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
.lh-stocktake .last\\:border-0 {
  &:last-child {
    border-style: var(--lh-st-border-style);
    border-width: 0px;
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
`;var we=M(se(),1);function sT(e,t){let a=e?.principal;if(!a?.accountId||!a.role||!a.effectiveAuthorization||!Array.isArray(e.allowedBuildings)||e.allowedBuildings.some(s=>!mc.includes(s)))throw new Error("\u706F\u5854\u672A\u8FD4\u56DE\u6709\u6548\u7684\u76D8\u70B9\u8D26\u53F7\u6216\u697C\u680B\u8303\u56F4");let o=[...new Set(e.allowedBuildings)];if(!Ma(a,"read"))throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u67E5\u770B\u6743\u9650");if(!o.length)throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u53EF\u76D8\u70B9\u7684\u697C\u680B");let{mode:r,readOnlyReason:l}=e;return{principal:{...a,stocktakeReadOnly:t||r!=="active"&&r!=="fixture"||l==="unverified-ledger",stocktakeImpersonating:t},allowedBuildings:o,mode:r,readOnlyReason:l,historyMissing:e.historyMissing===!0,historyRestoring:e.historyRestoring===!0,canImportHistory:r==="readonly"&&e.canImportHistory===!0}}function uT({canImport:e,reload:t}){let[a,o]=(0,rt.useState)(null),[r,l]=(0,rt.useState)(""),[n,s]=(0,rt.useState)(!1),u=(0,rt.useRef)(null);(0,rt.useEffect)(()=>()=>u.current?.abort(),[]);async function i(){if(!e||!a||u.current)return;let d=new AbortController;u.current=d,s(!0),l("");try{await Xt.post("/api/inventory-management/stocktake/history-snapshot",a,{headers:{"Content-Type":"application/octet-stream"},signal:d.signal,timeout:9e4}),d.signal.aborted||await t(!0)}catch(m){if(d.signal.aborted)return;let f=m?.response,h=f?.data?.message;l(typeof h=="string"&&h?h:"\u672A\u80FD\u786E\u8BA4\u4E0A\u4F20\u7ED3\u679C\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u540E\u91CD\u8BD5"),f?.status===403&&await t()}finally{u.current=null,d.signal.aborted||s(!1)}}return(0,we.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,we.jsx)("h2",{className:"font-semibold",children:"\u76D8\u70B9\u5386\u53F2\u5FEB\u7167\u5C1A\u672A\u5B89\u88C5"}),e?(0,we.jsxs)(we.Fragment,{children:[(0,we.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,we.jsx)("span",{children:"\u9009\u62E9\u672A\u7ECF\u538B\u7F29\u7684\u539F\u59CB JSON \u5FEB\u7167\uFF08\u539F\u540D inventory-stocktake-ledger.json\uFF09"}),(0,we.jsx)(Fa,{type:"file",accept:".json,application/json",disabled:n,onChange:d=>{o(d.currentTarget.files?.[0]??null),l("")}})]}),(0,we.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u4EC5\u63A5\u53D7\u4E0E\u5168\u666F\u505C\u5199\u65F6\u6838\u9A8C\u7ED3\u679C\u4E00\u81F4\u7684\u5FEB\u7167\u3002"})]}):(0,we.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u7BA1\u7406\u5458\u5B89\u88C5\u540E\uFF0C\u8BF7\u5237\u65B0\u67E5\u770B\u76D8\u70B9\u8BB0\u5F55\u3002"}),r&&(0,we.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:r}),(0,we.jsxs)("div",{className:"flex flex-wrap gap-2",children:[e&&(0,we.jsx)(J,{type:"button",size:"sm",disabled:!a||n,onClick:i,children:n?"\u6B63\u5728\u4E0A\u4F20\u2026":"\u4E0A\u4F20\u5386\u53F2\u5FEB\u7167"}),(0,we.jsx)(J,{type:"button",size:"sm",variant:"outline",disabled:n,onClick:()=>void t(),children:"\u5237\u65B0\u72B6\u6001"})]})]})}function iT({options:e,session:t}){let[a,o]=(0,rt.useState)(e.readUrl);(0,rt.useEffect)(()=>{let y=()=>o(e.readUrl());return window.addEventListener("popstate",y),()=>window.removeEventListener("popstate",y)},[e]);let r=(0,rt.useMemo)(()=>new URL(a,window.location.origin),[a]),l=r.searchParams.get("scope"),n=l==="review"?"review":"sample",s=r.searchParams.get("month"),u=Pu(s),i=r.searchParams.get("building"),d=i&&t.allowedBuildings.includes(i)?i:t.allowedBuildings[0],m=r.searchParams.get("filter"),[f]=(0,rt.useState)(()=>new $e(t.principal,t.principal.stocktakeReadOnly?null:void 0));(0,rt.useEffect)(()=>{function y(S){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...f.values()].some(c=>c.dirty)&&(S.preventDefault(),S.returnValue="")}return window.addEventListener("beforeunload",y),()=>window.removeEventListener("beforeunload",y)},[f]);function h(y,S=!1){let c=new URL(e.readUrl(),window.location.origin);c.searchParams.set("scope",n==="sample"?"focus":"review"),c.searchParams.set("month",u),c.searchParams.set("building",d),c.searchParams.delete("filter");for(let[p,g]of Object.entries(y))c.searchParams.set(p,g);e.navigate("/stocktake?"+c.searchParams.toString(),S),o(e.readUrl())}let L=i!==null&&!t.allowedBuildings.includes(i)?"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u67E5\u770B\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u697C\u680B":s!==null&&s!==u?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u6708\u4EFD\u65E0\u6548":l!==null&&!["sample","focus","review"].includes(l)?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u7C7B\u578B\u65E0\u6548":"";return L?(0,we.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,we.jsx)("p",{role:"alert",children:L}),(0,we.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>h({},!0),children:["\u6253\u5F00",u," \xB7 ",d,n==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8"]})]}):(0,we.jsx)(Fs.Provider,{value:t.principal,children:(0,we.jsx)(kh,{month:u,scope:n,initialBuilding:d,initialFilter:m,allowedBuildings:t.allowedBuildings,drafts:f,onBack:e.onBack,readOnlyReason:t.readOnlyReason,onBuildingChange:y=>h({building:y}),onMonthChange:y=>h({month:y}),onScopeChange:y=>h({scope:y==="sample"?"focus":"review"})})})}function cT({options:e}){let t=!!e.impersonationId,[a,o]=(0,rt.useState)(null),[r,l]=(0,rt.useState)(""),n=(0,rt.useRef)(null),s=(0,rt.useCallback)(async(i=!1)=>{n.current?.abort();let d=new AbortController;n.current=d,i&&o(null);try{let{data:m}=await Xt.get("/api/inventory-management/stocktake/session",{signal:d.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(d.signal.aborted)return;let f=sT(m,t);o(f),l("")}catch(m){if(d.signal.aborted)return;o(null);let f=m?.response?.status;l(f===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":f===403?"\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u6743\u9650":f===409?"\u9875\u9762\u767B\u5F55\u8EAB\u4EFD\u5DF2\u53D8\u5316\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5":m instanceof Error&&!f&&!("isAxiosError"in m)?m.message:"\u76D8\u70B9\u8EAB\u4EFD\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5")}},[t]);if((0,rt.useEffect)(()=>{s(!0);let i=()=>{document.visibilityState!=="hidden"&&s()},d=m=>{n.current?.abort(),o(null),l(m.detail===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u8BFB\u53D6\u8BE5\u76D8\u70B9\u8303\u56F4")};return window.addEventListener("focus",i),window.addEventListener("pageshow",i),document.addEventListener("visibilitychange",i),window.addEventListener("lighthouse-stocktake-access",d),()=>{n.current?.abort(),window.removeEventListener("focus",i),window.removeEventListener("pageshow",i),document.removeEventListener("visibilitychange",i),window.removeEventListener("lighthouse-stocktake-access",d)}},[s]),(0,rt.useEffect)(()=>{if(!a?.historyRestoring)return;let i=window.setTimeout(()=>void s(),1200);return()=>window.clearTimeout(i)},[a,s]),!a)return(0,we.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:r?"alert":"status",children:[r||"\u6B63\u5728\u6838\u5BF9\u76D8\u70B9\u6743\u9650\u2026"," ",r&&(0,we.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void s(!0),children:"\u91CD\u65B0\u8BFB\u53D6"})]});let u=Y0(a.principal)+JSON.stringify([a.allowedBuildings,a.principal.stocktakeReadOnly]);return a.historyRestoring?(0,we.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"\u6B63\u5728\u63A5\u5165\u5168\u666F\u76D8\u70B9\u5386\u53F2\u2026"}):a.historyMissing?(0,we.jsx)(uT,{canImport:a.canImportHistory===!0,reload:s},u+a.canImportHistory):(0,we.jsx)(iT,{options:e,session:a},u)}function xq(e,t){let a=document.createElement("style");a.textContent=uL;let o=document.createElement("div");o.className="lh-stocktake";let r=document.createElement("div");r.className="lh-stocktake",e.append(a,o),document.body.append(r);let l=Xt.interceptors.request.use(s=>(s.headers.set("X-Clipflow-Impersonation",t.impersonationId||""),s)),n=(0,iL.createRoot)(o);return n.render((0,we.jsx)(Gs.Provider,{value:r,children:(0,we.jsx)(cT,{options:t})})),()=>{n.unmount(),Xt.interceptors.request.eject(l),r.remove(),a.remove(),o.remove()}}export{xq as mountStocktake};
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
lucide-react/dist/esm/icons/bell-ring.js:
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
