import{b as Qa,c as TL,d as M,e as lo,f as _h,g as Hh,h as Fh,i as Gh,j as Ou,k as md,l as pd,m as Vh,n as Bu,o as jh,p as hd,q as Pu,r as Xh,s as Qh,t as Nu,u as Wh,v as Yh,w as Kh,x as Zh,y as Jh,z as et}from"./chunks/chunk-EZMVAEO4.mjs";var ig=Qa(oe=>{"use strict";var yd=Symbol.for("react.transitional.element"),EL=Symbol.for("react.portal"),DL=Symbol.for("react.fragment"),ML=Symbol.for("react.strict_mode"),OL=Symbol.for("react.profiler"),BL=Symbol.for("react.consumer"),PL=Symbol.for("react.context"),NL=Symbol.for("react.forward_ref"),UL=Symbol.for("react.suspense"),qL=Symbol.for("react.memo"),og=Symbol.for("react.lazy"),zL=Symbol.for("react.activity"),$h=Symbol.iterator;function _L(e){return e===null||typeof e!="object"?null:(e=$h&&e[$h]||e["@@iterator"],typeof e=="function"?e:null)}var rg={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},lg=Object.assign,ng={};function yl(e,t,a){this.props=e,this.context=t,this.refs=ng,this.updater=a||rg}yl.prototype.isReactComponent={};yl.prototype.setState=function(e,t){if(typeof e!="object"&&typeof e!="function"&&e!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,e,t,"setState")};yl.prototype.forceUpdate=function(e){this.updater.enqueueForceUpdate(this,e,"forceUpdate")};function sg(){}sg.prototype=yl.prototype;function vd(e,t,a){this.props=e,this.context=t,this.refs=ng,this.updater=a||rg}var bd=vd.prototype=new sg;bd.constructor=vd;lg(bd,yl.prototype);bd.isPureReactComponent=!0;var eg=Array.isArray;function kd(){}var Be={H:null,A:null,T:null,S:null},ug=Object.prototype.hasOwnProperty;function xd(e,t,a){var o=a.ref;return{$$typeof:yd,type:e,key:t,ref:o!==void 0?o:null,props:a}}function HL(e,t){return xd(e.type,t,e.props)}function Sd(e){return typeof e=="object"&&e!==null&&e.$$typeof===yd}function FL(e){var t={"=":"=0",":":"=2"};return"$"+e.replace(/[=:]/g,function(a){return t[a]})}var tg=/\/+/g;function gd(e,t){return typeof e=="object"&&e!==null&&e.key!=null?FL(""+e.key):t.toString(36)}function GL(e){switch(e.status){case"fulfilled":return e.value;case"rejected":throw e.reason;default:switch(typeof e.status=="string"?e.then(kd,kd):(e.status="pending",e.then(function(t){e.status==="pending"&&(e.status="fulfilled",e.value=t)},function(t){e.status==="pending"&&(e.status="rejected",e.reason=t)})),e.status){case"fulfilled":return e.value;case"rejected":throw e.reason}}throw e}function kl(e,t,a,o,r){var l=typeof e;(l==="undefined"||l==="boolean")&&(e=null);var n=!1;if(e===null)n=!0;else switch(l){case"bigint":case"string":case"number":n=!0;break;case"object":switch(e.$$typeof){case yd:case EL:n=!0;break;case og:return n=e._init,kl(n(e._payload),t,a,o,r)}}if(n)return r=r(e),n=o===""?"."+gd(e,0):o,eg(r)?(a="",n!=null&&(a=n.replace(tg,"$&/")+"/"),kl(r,t,a,"",function(i){return i})):r!=null&&(Sd(r)&&(r=HL(r,a+(r.key==null||e&&e.key===r.key?"":(""+r.key).replace(tg,"$&/")+"/")+n)),t.push(r)),1;n=0;var s=o===""?".":o+":";if(eg(e))for(var u=0;u<e.length;u++)o=e[u],l=s+gd(o,u),n+=kl(o,t,a,l,r);else if(u=_L(e),typeof u=="function")for(e=u.call(e),u=0;!(o=e.next()).done;)o=o.value,l=s+gd(o,u++),n+=kl(o,t,a,l,r);else if(l==="object"){if(typeof e.then=="function")return kl(GL(e),t,a,o,r);throw t=String(e),Error("Objects are not valid as a React child (found: "+(t==="[object Object]"?"object with keys {"+Object.keys(e).join(", ")+"}":t)+"). If you meant to render a collection of children, use an array instead.")}return n}function Uu(e,t,a){if(e==null)return e;var o=[],r=0;return kl(e,o,"","",function(l){return t.call(a,l,r++)}),o}function VL(e){if(e._status===-1){var t=e._result;t=t(),t.then(function(a){(e._status===0||e._status===-1)&&(e._status=1,e._result=a)},function(a){(e._status===0||e._status===-1)&&(e._status=2,e._result=a)}),e._status===-1&&(e._status=0,e._result=t)}if(e._status===1)return e._result.default;throw e._result}var ag=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},jL={map:Uu,forEach:function(e,t,a){Uu(e,function(){t.apply(this,arguments)},a)},count:function(e){var t=0;return Uu(e,function(){t++}),t},toArray:function(e){return Uu(e,function(t){return t})||[]},only:function(e){if(!Sd(e))throw Error("React.Children.only expected to receive a single React element child.");return e}};oe.Activity=zL;oe.Children=jL;oe.Component=yl;oe.Fragment=DL;oe.Profiler=OL;oe.PureComponent=vd;oe.StrictMode=ML;oe.Suspense=UL;oe.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Be;oe.__COMPILER_RUNTIME={__proto__:null,c:function(e){return Be.H.useMemoCache(e)}};oe.cache=function(e){return function(){return e.apply(null,arguments)}};oe.cacheSignal=function(){return null};oe.cloneElement=function(e,t,a){if(e==null)throw Error("The argument must be a React element, but you passed "+e+".");var o=lg({},e.props),r=e.key;if(t!=null)for(l in t.key!==void 0&&(r=""+t.key),t)!ug.call(t,l)||l==="key"||l==="__self"||l==="__source"||l==="ref"&&t.ref===void 0||(o[l]=t[l]);var l=arguments.length-2;if(l===1)o.children=a;else if(1<l){for(var n=Array(l),s=0;s<l;s++)n[s]=arguments[s+2];o.children=n}return xd(e.type,r,o)};oe.createContext=function(e){return e={$$typeof:PL,_currentValue:e,_currentValue2:e,_threadCount:0,Provider:null,Consumer:null},e.Provider=e,e.Consumer={$$typeof:BL,_context:e},e};oe.createElement=function(e,t,a){var o,r={},l=null;if(t!=null)for(o in t.key!==void 0&&(l=""+t.key),t)ug.call(t,o)&&o!=="key"&&o!=="__self"&&o!=="__source"&&(r[o]=t[o]);var n=arguments.length-2;if(n===1)r.children=a;else if(1<n){for(var s=Array(n),u=0;u<n;u++)s[u]=arguments[u+2];r.children=s}if(e&&e.defaultProps)for(o in n=e.defaultProps,n)r[o]===void 0&&(r[o]=n[o]);return xd(e,l,r)};oe.createRef=function(){return{current:null}};oe.forwardRef=function(e){return{$$typeof:NL,render:e}};oe.isValidElement=Sd;oe.lazy=function(e){return{$$typeof:og,_payload:{_status:-1,_result:e},_init:VL}};oe.memo=function(e,t){return{$$typeof:qL,type:e,compare:t===void 0?null:t}};oe.startTransition=function(e){var t=Be.T,a={};Be.T=a;try{var o=e(),r=Be.S;r!==null&&r(a,o),typeof o=="object"&&o!==null&&typeof o.then=="function"&&o.then(kd,ag)}catch(l){ag(l)}finally{t!==null&&a.types!==null&&(t.types=a.types),Be.T=t}};oe.unstable_useCacheRefresh=function(){return Be.H.useCacheRefresh()};oe.use=function(e){return Be.H.use(e)};oe.useActionState=function(e,t,a){return Be.H.useActionState(e,t,a)};oe.useCallback=function(e,t){return Be.H.useCallback(e,t)};oe.useContext=function(e){return Be.H.useContext(e)};oe.useDebugValue=function(){};oe.useDeferredValue=function(e,t){return Be.H.useDeferredValue(e,t)};oe.useEffect=function(e,t){return Be.H.useEffect(e,t)};oe.useEffectEvent=function(e){return Be.H.useEffectEvent(e)};oe.useId=function(){return Be.H.useId()};oe.useImperativeHandle=function(e,t,a){return Be.H.useImperativeHandle(e,t,a)};oe.useInsertionEffect=function(e,t){return Be.H.useInsertionEffect(e,t)};oe.useLayoutEffect=function(e,t){return Be.H.useLayoutEffect(e,t)};oe.useMemo=function(e,t){return Be.H.useMemo(e,t)};oe.useOptimistic=function(e,t){return Be.H.useOptimistic(e,t)};oe.useReducer=function(e,t,a){return Be.H.useReducer(e,t,a)};oe.useRef=function(e){return Be.H.useRef(e)};oe.useState=function(e){return Be.H.useState(e)};oe.useSyncExternalStore=function(e,t,a){return Be.H.useSyncExternalStore(e,t,a)};oe.useTransition=function(){return Be.H.useTransition()};oe.version="19.2.4"});var re=Qa((fT,cg)=>{"use strict";cg.exports=ig()});var bg=Qa(He=>{"use strict";function wd(e,t){var a=e.length;e.push(t);e:for(;0<a;){var o=a-1>>>1,r=e[o];if(0<qu(r,t))e[o]=t,e[a]=r,a=o;else break e}}function Wa(e){return e.length===0?null:e[0]}function _u(e){if(e.length===0)return null;var t=e[0],a=e.pop();if(a!==t){e[0]=a;e:for(var o=0,r=e.length,l=r>>>1;o<l;){var n=2*(o+1)-1,s=e[n],u=n+1,i=e[u];if(0>qu(s,a))u<r&&0>qu(i,s)?(e[o]=i,e[u]=a,o=u):(e[o]=s,e[n]=a,o=n);else if(u<r&&0>qu(i,a))e[o]=i,e[u]=a,o=u;else break e}}return t}function qu(e,t){var a=e.sortIndex-t.sortIndex;return a!==0?a:e.id-t.id}He.unstable_now=void 0;typeof performance=="object"&&typeof performance.now=="function"?(dg=performance,He.unstable_now=function(){return dg.now()}):(Ld=Date,fg=Ld.now(),He.unstable_now=function(){return Ld.now()-fg});var dg,Ld,fg,no=[],Mo=[],XL=1,ba=null,qt=3,Rd=!1,_n=!1,Hn=!1,Ad=!1,hg=typeof setTimeout=="function"?setTimeout:null,gg=typeof clearTimeout=="function"?clearTimeout:null,mg=typeof setImmediate<"u"?setImmediate:null;function zu(e){for(var t=Wa(Mo);t!==null;){if(t.callback===null)_u(Mo);else if(t.startTime<=e)_u(Mo),t.sortIndex=t.expirationTime,wd(no,t);else break;t=Wa(Mo)}}function Td(e){if(Hn=!1,zu(e),!_n)if(Wa(no)!==null)_n=!0,bl||(bl=!0,vl());else{var t=Wa(Mo);t!==null&&Ed(Td,t.startTime-e)}}var bl=!1,Fn=-1,kg=5,yg=-1;function vg(){return Ad?!0:!(He.unstable_now()-yg<kg)}function Cd(){if(Ad=!1,bl){var e=He.unstable_now();yg=e;var t=!0;try{e:{_n=!1,Hn&&(Hn=!1,gg(Fn),Fn=-1),Rd=!0;var a=qt;try{t:{for(zu(e),ba=Wa(no);ba!==null&&!(ba.expirationTime>e&&vg());){var o=ba.callback;if(typeof o=="function"){ba.callback=null,qt=ba.priorityLevel;var r=o(ba.expirationTime<=e);if(e=He.unstable_now(),typeof r=="function"){ba.callback=r,zu(e),t=!0;break t}ba===Wa(no)&&_u(no),zu(e)}else _u(no);ba=Wa(no)}if(ba!==null)t=!0;else{var l=Wa(Mo);l!==null&&Ed(Td,l.startTime-e),t=!1}}break e}finally{ba=null,qt=a,Rd=!1}t=void 0}}finally{t?vl():bl=!1}}}var vl;typeof mg=="function"?vl=function(){mg(Cd)}:typeof MessageChannel<"u"?(Id=new MessageChannel,pg=Id.port2,Id.port1.onmessage=Cd,vl=function(){pg.postMessage(null)}):vl=function(){hg(Cd,0)};var Id,pg;function Ed(e,t){Fn=hg(function(){e(He.unstable_now())},t)}He.unstable_IdlePriority=5;He.unstable_ImmediatePriority=1;He.unstable_LowPriority=4;He.unstable_NormalPriority=3;He.unstable_Profiling=null;He.unstable_UserBlockingPriority=2;He.unstable_cancelCallback=function(e){e.callback=null};He.unstable_forceFrameRate=function(e){0>e||125<e?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):kg=0<e?Math.floor(1e3/e):5};He.unstable_getCurrentPriorityLevel=function(){return qt};He.unstable_next=function(e){switch(qt){case 1:case 2:case 3:var t=3;break;default:t=qt}var a=qt;qt=t;try{return e()}finally{qt=a}};He.unstable_requestPaint=function(){Ad=!0};He.unstable_runWithPriority=function(e,t){switch(e){case 1:case 2:case 3:case 4:case 5:break;default:e=3}var a=qt;qt=e;try{return t()}finally{qt=a}};He.unstable_scheduleCallback=function(e,t,a){var o=He.unstable_now();switch(typeof a=="object"&&a!==null?(a=a.delay,a=typeof a=="number"&&0<a?o+a:o):a=o,e){case 1:var r=-1;break;case 2:r=250;break;case 5:r=1073741823;break;case 4:r=1e4;break;default:r=5e3}return r=a+r,e={id:XL++,callback:t,priorityLevel:e,startTime:a,expirationTime:r,sortIndex:-1},a>o?(e.sortIndex=a,wd(Mo,e),Wa(no)===null&&e===Wa(Mo)&&(Hn?(gg(Fn),Fn=-1):Hn=!0,Ed(Td,a-o))):(e.sortIndex=r,wd(no,e),_n||Rd||(_n=!0,bl||(bl=!0,vl()))),e};He.unstable_shouldYield=vg;He.unstable_wrapCallback=function(e){var t=qt;return function(){var a=qt;qt=t;try{return e.apply(this,arguments)}finally{qt=a}}}});var Sg=Qa((pT,xg)=>{"use strict";xg.exports=bg()});var Cg=Qa(Vt=>{"use strict";var QL=re();function Lg(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Oo(){}var Gt={d:{f:Oo,r:function(){throw Error(Lg(522))},D:Oo,C:Oo,L:Oo,m:Oo,X:Oo,S:Oo,M:Oo},p:0,findDOMNode:null},WL=Symbol.for("react.portal");function YL(e,t,a){var o=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:WL,key:o==null?null:""+o,children:e,containerInfo:t,implementation:a}}var Gn=QL.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function Hu(e,t){if(e==="font")return"";if(typeof t=="string")return t==="use-credentials"?t:""}Vt.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Gt;Vt.createPortal=function(e,t){var a=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!t||t.nodeType!==1&&t.nodeType!==9&&t.nodeType!==11)throw Error(Lg(299));return YL(e,t,null,a)};Vt.flushSync=function(e){var t=Gn.T,a=Gt.p;try{if(Gn.T=null,Gt.p=2,e)return e()}finally{Gn.T=t,Gt.p=a,Gt.d.f()}};Vt.preconnect=function(e,t){typeof e=="string"&&(t?(t=t.crossOrigin,t=typeof t=="string"?t==="use-credentials"?t:"":void 0):t=null,Gt.d.C(e,t))};Vt.prefetchDNS=function(e){typeof e=="string"&&Gt.d.D(e)};Vt.preinit=function(e,t){if(typeof e=="string"&&t&&typeof t.as=="string"){var a=t.as,o=Hu(a,t.crossOrigin),r=typeof t.integrity=="string"?t.integrity:void 0,l=typeof t.fetchPriority=="string"?t.fetchPriority:void 0;a==="style"?Gt.d.S(e,typeof t.precedence=="string"?t.precedence:void 0,{crossOrigin:o,integrity:r,fetchPriority:l}):a==="script"&&Gt.d.X(e,{crossOrigin:o,integrity:r,fetchPriority:l,nonce:typeof t.nonce=="string"?t.nonce:void 0})}};Vt.preinitModule=function(e,t){if(typeof e=="string")if(typeof t=="object"&&t!==null){if(t.as==null||t.as==="script"){var a=Hu(t.as,t.crossOrigin);Gt.d.M(e,{crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0})}}else t==null&&Gt.d.M(e)};Vt.preload=function(e,t){if(typeof e=="string"&&typeof t=="object"&&t!==null&&typeof t.as=="string"){var a=t.as,o=Hu(a,t.crossOrigin);Gt.d.L(e,a,{crossOrigin:o,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0,type:typeof t.type=="string"?t.type:void 0,fetchPriority:typeof t.fetchPriority=="string"?t.fetchPriority:void 0,referrerPolicy:typeof t.referrerPolicy=="string"?t.referrerPolicy:void 0,imageSrcSet:typeof t.imageSrcSet=="string"?t.imageSrcSet:void 0,imageSizes:typeof t.imageSizes=="string"?t.imageSizes:void 0,media:typeof t.media=="string"?t.media:void 0})}};Vt.preloadModule=function(e,t){if(typeof e=="string")if(t){var a=Hu(t.as,t.crossOrigin);Gt.d.m(e,{as:typeof t.as=="string"&&t.as!=="script"?t.as:void 0,crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0})}else Gt.d.m(e)};Vt.requestFormReset=function(e){Gt.d.r(e)};Vt.unstable_batchedUpdates=function(e,t){return e(t)};Vt.useFormState=function(e,t,a){return Gn.H.useFormState(e,t,a)};Vt.useFormStatus=function(){return Gn.H.useHostTransitionStatus()};Vt.version="19.2.4"});var Vn=Qa((gT,wg)=>{"use strict";function Ig(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(Ig)}catch(e){console.error(e)}}Ig(),wg.exports=Cg()});var qb=Qa(fc=>{"use strict";var gt=Sg(),Jk=re(),KL=Vn();function A(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function $k(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function Es(e){var t=e,a=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(a=t.return),e=t.return;while(e)}return t.tag===3?a:null}function ey(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function ty(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Rg(e){if(Es(e)!==e)throw Error(A(188))}function ZL(e){var t=e.alternate;if(!t){if(t=Es(e),t===null)throw Error(A(188));return t!==e?null:e}for(var a=e,o=t;;){var r=a.return;if(r===null)break;var l=r.alternate;if(l===null){if(o=r.return,o!==null){a=o;continue}break}if(r.child===l.child){for(l=r.child;l;){if(l===a)return Rg(r),e;if(l===o)return Rg(r),t;l=l.sibling}throw Error(A(188))}if(a.return!==o.return)a=r,o=l;else{for(var n=!1,s=r.child;s;){if(s===a){n=!0,a=r,o=l;break}if(s===o){n=!0,o=r,a=l;break}s=s.sibling}if(!n){for(s=l.child;s;){if(s===a){n=!0,a=l,o=r;break}if(s===o){n=!0,o=l,a=r;break}s=s.sibling}if(!n)throw Error(A(189))}}if(a.alternate!==o)throw Error(A(190))}if(a.tag!==3)throw Error(A(188));return a.stateNode.current===a?e:t}function ay(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=ay(e),t!==null)return t;e=e.sibling}return null}var Ue=Object.assign,JL=Symbol.for("react.element"),Fu=Symbol.for("react.transitional.element"),Jn=Symbol.for("react.portal"),wl=Symbol.for("react.fragment"),oy=Symbol.for("react.strict_mode"),df=Symbol.for("react.profiler"),ry=Symbol.for("react.consumer"),ho=Symbol.for("react.context"),nm=Symbol.for("react.forward_ref"),ff=Symbol.for("react.suspense"),mf=Symbol.for("react.suspense_list"),sm=Symbol.for("react.memo"),Bo=Symbol.for("react.lazy");Symbol.for("react.scope");var pf=Symbol.for("react.activity");Symbol.for("react.legacy_hidden");Symbol.for("react.tracing_marker");var $L=Symbol.for("react.memo_cache_sentinel");Symbol.for("react.view_transition");var Ag=Symbol.iterator;function jn(e){return e===null||typeof e!="object"?null:(e=Ag&&e[Ag]||e["@@iterator"],typeof e=="function"?e:null)}var eC=Symbol.for("react.client.reference");function hf(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===eC?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case wl:return"Fragment";case df:return"Profiler";case oy:return"StrictMode";case ff:return"Suspense";case mf:return"SuspenseList";case pf:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case Jn:return"Portal";case ho:return e.displayName||"Context";case ry:return(e._context.displayName||"Context")+".Consumer";case nm:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case sm:return t=e.displayName||null,t!==null?t:hf(e.type)||"Memo";case Bo:t=e._payload,e=e._init;try{return hf(e(t))}catch{}}return null}var $n=Array.isArray,K=Jk.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,be=KL.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,Dr={pending:!1,data:null,method:null,action:null},gf=[],Rl=-1;function $a(e){return{current:e}}function It(e){0>Rl||(e.current=gf[Rl],gf[Rl]=null,Rl--)}function De(e,t){Rl++,gf[Rl]=e.current,e.current=t}var Ja=$a(null),gs=$a(null),jo=$a(null),xi=$a(null);function Si(e,t){switch(De(jo,t),De(gs,e),De(Ja,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?Pk(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=Pk(t),e=Cb(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}It(Ja),De(Ja,e)}function jl(){It(Ja),It(gs),It(jo)}function kf(e){e.memoizedState!==null&&De(xi,e);var t=Ja.current,a=Cb(t,e.type);t!==a&&(De(gs,e),De(Ja,a))}function Li(e){gs.current===e&&(It(Ja),It(gs)),xi.current===e&&(It(xi),Rs._currentValue=Dr)}var Dd,Tg;function Rr(e){if(Dd===void 0)try{throw Error()}catch(a){var t=a.stack.trim().match(/\n( *(at )?)/);Dd=t&&t[1]||"",Tg=-1<a.stack.indexOf(`
    at`)?" (<anonymous>)":-1<a.stack.indexOf("@")?"@unknown:0:0":""}return`
`+Dd+e+Tg}var Md=!1;function Od(e,t){if(!e||Md)return"";Md=!0;var a=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var o={DetermineComponentFrameRoot:function(){try{if(t){var p=function(){throw Error()};if(Object.defineProperty(p.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(p,[])}catch(g){var f=g}Reflect.construct(e,[],p)}else{try{p.call()}catch(g){f=g}e.call(p.prototype)}}else{try{throw Error()}catch(g){f=g}(p=e())&&typeof p.catch=="function"&&p.catch(function(){})}}catch(g){if(g&&f&&typeof g.stack=="string")return[g.stack,f.stack]}return[null,null]}};o.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var r=Object.getOwnPropertyDescriptor(o.DetermineComponentFrameRoot,"name");r&&r.configurable&&Object.defineProperty(o.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var l=o.DetermineComponentFrameRoot(),n=l[0],s=l[1];if(n&&s){var u=n.split(`
`),i=s.split(`
`);for(r=o=0;o<u.length&&!u[o].includes("DetermineComponentFrameRoot");)o++;for(;r<i.length&&!i[r].includes("DetermineComponentFrameRoot");)r++;if(o===u.length||r===i.length)for(o=u.length-1,r=i.length-1;1<=o&&0<=r&&u[o]!==i[r];)r--;for(;1<=o&&0<=r;o--,r--)if(u[o]!==i[r]){if(o!==1||r!==1)do if(o--,r--,0>r||u[o]!==i[r]){var d=`
`+u[o].replace(" at new "," at ");return e.displayName&&d.includes("<anonymous>")&&(d=d.replace("<anonymous>",e.displayName)),d}while(1<=o&&0<=r);break}}}finally{Md=!1,Error.prepareStackTrace=a}return(a=e?e.displayName||e.name:"")?Rr(a):""}function tC(e,t){switch(e.tag){case 26:case 27:case 5:return Rr(e.type);case 16:return Rr("Lazy");case 13:return e.child!==t&&t!==null?Rr("Suspense Fallback"):Rr("Suspense");case 19:return Rr("SuspenseList");case 0:case 15:return Od(e.type,!1);case 11:return Od(e.type.render,!1);case 1:return Od(e.type,!0);case 31:return Rr("Activity");default:return""}}function Eg(e){try{var t="",a=null;do t+=tC(e,a),a=e,e=e.return;while(e);return t}catch(o){return`
Error generating stack: `+o.message+`
`+o.stack}}var yf=Object.prototype.hasOwnProperty,um=gt.unstable_scheduleCallback,Bd=gt.unstable_cancelCallback,aC=gt.unstable_shouldYield,oC=gt.unstable_requestPaint,fa=gt.unstable_now,rC=gt.unstable_getCurrentPriorityLevel,ly=gt.unstable_ImmediatePriority,ny=gt.unstable_UserBlockingPriority,Ci=gt.unstable_NormalPriority,lC=gt.unstable_LowPriority,sy=gt.unstable_IdlePriority,nC=gt.log,sC=gt.unstable_setDisableYieldValue,Ds=null,ma=null;function _o(e){if(typeof nC=="function"&&sC(e),ma&&typeof ma.setStrictMode=="function")try{ma.setStrictMode(Ds,e)}catch{}}var pa=Math.clz32?Math.clz32:cC,uC=Math.log,iC=Math.LN2;function cC(e){return e>>>=0,e===0?32:31-(uC(e)/iC|0)|0}var Gu=256,Vu=262144,ju=4194304;function Ar(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Ki(e,t,a){var o=e.pendingLanes;if(o===0)return 0;var r=0,l=e.suspendedLanes,n=e.pingedLanes;e=e.warmLanes;var s=o&134217727;return s!==0?(o=s&~l,o!==0?r=Ar(o):(n&=s,n!==0?r=Ar(n):a||(a=s&~e,a!==0&&(r=Ar(a))))):(s=o&~l,s!==0?r=Ar(s):n!==0?r=Ar(n):a||(a=o&~e,a!==0&&(r=Ar(a)))),r===0?0:t!==0&&t!==r&&(t&l)===0&&(l=r&-r,a=t&-t,l>=a||l===32&&(a&4194048)!==0)?t:r}function Ms(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function dC(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function uy(){var e=ju;return ju<<=1,(ju&62914560)===0&&(ju=4194304),e}function Pd(e){for(var t=[],a=0;31>a;a++)t.push(e);return t}function Os(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function fC(e,t,a,o,r,l){var n=e.pendingLanes;e.pendingLanes=a,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=a,e.entangledLanes&=a,e.errorRecoveryDisabledLanes&=a,e.shellSuspendCounter=0;var s=e.entanglements,u=e.expirationTimes,i=e.hiddenUpdates;for(a=n&~a;0<a;){var d=31-pa(a),p=1<<d;s[d]=0,u[d]=-1;var f=i[d];if(f!==null)for(i[d]=null,d=0;d<f.length;d++){var g=f[d];g!==null&&(g.lane&=-536870913)}a&=~p}o!==0&&iy(e,o,0),l!==0&&r===0&&e.tag!==0&&(e.suspendedLanes|=l&~(n&~t))}function iy(e,t,a){e.pendingLanes|=t,e.suspendedLanes&=~t;var o=31-pa(t);e.entangledLanes|=t,e.entanglements[o]=e.entanglements[o]|1073741824|a&261930}function cy(e,t){var a=e.entangledLanes|=t;for(e=e.entanglements;a;){var o=31-pa(a),r=1<<o;r&t|e[o]&t&&(e[o]|=t),a&=~r}}function dy(e,t){var a=t&-t;return a=(a&42)!==0?1:im(a),(a&(e.suspendedLanes|t))!==0?0:a}function im(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function cm(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function fy(){var e=be.p;return e!==0?e:(e=window.event,e===void 0?32:Pb(e.type))}function Dg(e,t){var a=be.p;try{return be.p=e,t()}finally{be.p=a}}var rr=Math.random().toString(36).slice(2),Et="__reactFiber$"+rr,ta="__reactProps$"+rr,an="__reactContainer$"+rr,vf="__reactEvents$"+rr,mC="__reactListeners$"+rr,pC="__reactHandles$"+rr,Mg="__reactResources$"+rr,Bs="__reactMarker$"+rr;function dm(e){delete e[Et],delete e[ta],delete e[vf],delete e[mC],delete e[pC]}function Al(e){var t=e[Et];if(t)return t;for(var a=e.parentNode;a;){if(t=a[an]||a[Et]){if(a=t.alternate,t.child!==null||a!==null&&a.child!==null)for(e=_k(e);e!==null;){if(a=e[Et])return a;e=_k(e)}return t}e=a,a=e.parentNode}return null}function on(e){if(e=e[Et]||e[an]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function es(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(A(33))}function ql(e){var t=e[Mg];return t||(t=e[Mg]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function Ct(e){e[Bs]=!0}var my=new Set,py={};function Hr(e,t){Xl(e,t),Xl(e+"Capture",t)}function Xl(e,t){for(py[e]=t,e=0;e<t.length;e++)my.add(t[e])}var hC=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),Og={},Bg={};function gC(e){return yf.call(Bg,e)?!0:yf.call(Og,e)?!1:hC.test(e)?Bg[e]=!0:(Og[e]=!0,!1)}function ni(e,t,a){if(gC(t))if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var o=t.toLowerCase().slice(0,5);if(o!=="data-"&&o!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+a)}}function Xu(e,t,a){if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+a)}}function so(e,t,a,o){if(o===null)e.removeAttribute(a);else{switch(typeof o){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(a);return}e.setAttributeNS(t,a,""+o)}}function Sa(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function hy(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function kC(e,t,a){var o=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof o<"u"&&typeof o.get=="function"&&typeof o.set=="function"){var r=o.get,l=o.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return r.call(this)},set:function(n){a=""+n,l.call(this,n)}}),Object.defineProperty(e,t,{enumerable:o.enumerable}),{getValue:function(){return a},setValue:function(n){a=""+n},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function bf(e){if(!e._valueTracker){var t=hy(e)?"checked":"value";e._valueTracker=kC(e,t,""+e[t])}}function gy(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var a=t.getValue(),o="";return e&&(o=hy(e)?e.checked?"true":"false":e.value),e=o,e!==a?(t.setValue(e),!0):!1}function Ii(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var yC=/[\n"\\]/g;function Ia(e){return e.replace(yC,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function xf(e,t,a,o,r,l,n,s){e.name="",n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"?e.type=n:e.removeAttribute("type"),t!=null?n==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+Sa(t)):e.value!==""+Sa(t)&&(e.value=""+Sa(t)):n!=="submit"&&n!=="reset"||e.removeAttribute("value"),t!=null?Sf(e,n,Sa(t)):a!=null?Sf(e,n,Sa(a)):o!=null&&e.removeAttribute("value"),r==null&&l!=null&&(e.defaultChecked=!!l),r!=null&&(e.checked=r&&typeof r!="function"&&typeof r!="symbol"),s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"?e.name=""+Sa(s):e.removeAttribute("name")}function ky(e,t,a,o,r,l,n,s){if(l!=null&&typeof l!="function"&&typeof l!="symbol"&&typeof l!="boolean"&&(e.type=l),t!=null||a!=null){if(!(l!=="submit"&&l!=="reset"||t!=null)){bf(e);return}a=a!=null?""+Sa(a):"",t=t!=null?""+Sa(t):a,s||t===e.value||(e.value=t),e.defaultValue=t}o=o??r,o=typeof o!="function"&&typeof o!="symbol"&&!!o,e.checked=s?e.checked:!!o,e.defaultChecked=!!o,n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"&&(e.name=n),bf(e)}function Sf(e,t,a){t==="number"&&Ii(e.ownerDocument)===e||e.defaultValue===""+a||(e.defaultValue=""+a)}function zl(e,t,a,o){if(e=e.options,t){t={};for(var r=0;r<a.length;r++)t["$"+a[r]]=!0;for(a=0;a<e.length;a++)r=t.hasOwnProperty("$"+e[a].value),e[a].selected!==r&&(e[a].selected=r),r&&o&&(e[a].defaultSelected=!0)}else{for(a=""+Sa(a),t=null,r=0;r<e.length;r++){if(e[r].value===a){e[r].selected=!0,o&&(e[r].defaultSelected=!0);return}t!==null||e[r].disabled||(t=e[r])}t!==null&&(t.selected=!0)}}function yy(e,t,a){if(t!=null&&(t=""+Sa(t),t!==e.value&&(e.value=t),a==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=a!=null?""+Sa(a):""}function vy(e,t,a,o){if(t==null){if(o!=null){if(a!=null)throw Error(A(92));if($n(o)){if(1<o.length)throw Error(A(93));o=o[0]}a=o}a==null&&(a=""),t=a}a=Sa(t),e.defaultValue=a,o=e.textContent,o===a&&o!==""&&o!==null&&(e.value=o),bf(e)}function Ql(e,t){if(t){var a=e.firstChild;if(a&&a===e.lastChild&&a.nodeType===3){a.nodeValue=t;return}}e.textContent=t}var vC=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function Pg(e,t,a){var o=t.indexOf("--")===0;a==null||typeof a=="boolean"||a===""?o?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":o?e.setProperty(t,a):typeof a!="number"||a===0||vC.has(t)?t==="float"?e.cssFloat=a:e[t]=(""+a).trim():e[t]=a+"px"}function by(e,t,a){if(t!=null&&typeof t!="object")throw Error(A(62));if(e=e.style,a!=null){for(var o in a)!a.hasOwnProperty(o)||t!=null&&t.hasOwnProperty(o)||(o.indexOf("--")===0?e.setProperty(o,""):o==="float"?e.cssFloat="":e[o]="");for(var r in t)o=t[r],t.hasOwnProperty(r)&&a[r]!==o&&Pg(e,r,o)}else for(var l in t)t.hasOwnProperty(l)&&Pg(e,l,t[l])}function fm(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var bC=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),xC=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function si(e){return xC.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function go(){}var Lf=null;function mm(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var Tl=null,_l=null;function Ng(e){var t=on(e);if(t&&(e=t.stateNode)){var a=e[ta]||null;e:switch(e=t.stateNode,t.type){case"input":if(xf(e,a.value,a.defaultValue,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name),t=a.name,a.type==="radio"&&t!=null){for(a=e;a.parentNode;)a=a.parentNode;for(a=a.querySelectorAll('input[name="'+Ia(""+t)+'"][type="radio"]'),t=0;t<a.length;t++){var o=a[t];if(o!==e&&o.form===e.form){var r=o[ta]||null;if(!r)throw Error(A(90));xf(o,r.value,r.defaultValue,r.defaultValue,r.checked,r.defaultChecked,r.type,r.name)}}for(t=0;t<a.length;t++)o=a[t],o.form===e.form&&gy(o)}break e;case"textarea":yy(e,a.value,a.defaultValue);break e;case"select":t=a.value,t!=null&&zl(e,!!a.multiple,t,!1)}}}var Nd=!1;function xy(e,t,a){if(Nd)return e(t,a);Nd=!0;try{var o=e(t);return o}finally{if(Nd=!1,(Tl!==null||_l!==null)&&(uc(),Tl&&(t=Tl,e=_l,_l=Tl=null,Ng(t),e)))for(t=0;t<e.length;t++)Ng(e[t])}}function ks(e,t){var a=e.stateNode;if(a===null)return null;var o=a[ta]||null;if(o===null)return null;a=o[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(o=!o.disabled)||(e=e.type,o=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!o;break e;default:e=!1}if(e)return null;if(a&&typeof a!="function")throw Error(A(231,t,typeof a));return a}var xo=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),Cf=!1;if(xo)try{xl={},Object.defineProperty(xl,"passive",{get:function(){Cf=!0}}),window.addEventListener("test",xl,xl),window.removeEventListener("test",xl,xl)}catch{Cf=!1}var xl,Ho=null,pm=null,ui=null;function Sy(){if(ui)return ui;var e,t=pm,a=t.length,o,r="value"in Ho?Ho.value:Ho.textContent,l=r.length;for(e=0;e<a&&t[e]===r[e];e++);var n=a-e;for(o=1;o<=n&&t[a-o]===r[l-o];o++);return ui=r.slice(e,1<o?1-o:void 0)}function ii(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function Qu(){return!0}function Ug(){return!1}function aa(e){function t(a,o,r,l,n){this._reactName=a,this._targetInst=r,this.type=o,this.nativeEvent=l,this.target=n,this.currentTarget=null;for(var s in e)e.hasOwnProperty(s)&&(a=e[s],this[s]=a?a(l):l[s]);return this.isDefaultPrevented=(l.defaultPrevented!=null?l.defaultPrevented:l.returnValue===!1)?Qu:Ug,this.isPropagationStopped=Ug,this}return Ue(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var a=this.nativeEvent;a&&(a.preventDefault?a.preventDefault():typeof a.returnValue!="unknown"&&(a.returnValue=!1),this.isDefaultPrevented=Qu)},stopPropagation:function(){var a=this.nativeEvent;a&&(a.stopPropagation?a.stopPropagation():typeof a.cancelBubble!="unknown"&&(a.cancelBubble=!0),this.isPropagationStopped=Qu)},persist:function(){},isPersistent:Qu}),t}var Fr={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Zi=aa(Fr),Ps=Ue({},Fr,{view:0,detail:0}),SC=aa(Ps),Ud,qd,Xn,Ji=Ue({},Ps,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:hm,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Xn&&(Xn&&e.type==="mousemove"?(Ud=e.screenX-Xn.screenX,qd=e.screenY-Xn.screenY):qd=Ud=0,Xn=e),Ud)},movementY:function(e){return"movementY"in e?e.movementY:qd}}),qg=aa(Ji),LC=Ue({},Ji,{dataTransfer:0}),CC=aa(LC),IC=Ue({},Ps,{relatedTarget:0}),zd=aa(IC),wC=Ue({},Fr,{animationName:0,elapsedTime:0,pseudoElement:0}),RC=aa(wC),AC=Ue({},Fr,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),TC=aa(AC),EC=Ue({},Fr,{data:0}),zg=aa(EC),DC={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},MC={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},OC={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function BC(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=OC[e])?!!t[e]:!1}function hm(){return BC}var PC=Ue({},Ps,{key:function(e){if(e.key){var t=DC[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=ii(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?MC[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:hm,charCode:function(e){return e.type==="keypress"?ii(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?ii(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),NC=aa(PC),UC=Ue({},Ji,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),_g=aa(UC),qC=Ue({},Ps,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:hm}),zC=aa(qC),_C=Ue({},Fr,{propertyName:0,elapsedTime:0,pseudoElement:0}),HC=aa(_C),FC=Ue({},Ji,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),GC=aa(FC),VC=Ue({},Fr,{newState:0,oldState:0}),jC=aa(VC),XC=[9,13,27,32],gm=xo&&"CompositionEvent"in window,os=null;xo&&"documentMode"in document&&(os=document.documentMode);var QC=xo&&"TextEvent"in window&&!os,Ly=xo&&(!gm||os&&8<os&&11>=os),Hg=" ",Fg=!1;function Cy(e,t){switch(e){case"keyup":return XC.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Iy(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var El=!1;function WC(e,t){switch(e){case"compositionend":return Iy(t);case"keypress":return t.which!==32?null:(Fg=!0,Hg);case"textInput":return e=t.data,e===Hg&&Fg?null:e;default:return null}}function YC(e,t){if(El)return e==="compositionend"||!gm&&Cy(e,t)?(e=Sy(),ui=pm=Ho=null,El=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return Ly&&t.locale!=="ko"?null:t.data;default:return null}}var KC={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function Gg(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!KC[e.type]:t==="textarea"}function wy(e,t,a,o){Tl?_l?_l.push(o):_l=[o]:Tl=o,t=Gi(t,"onChange"),0<t.length&&(a=new Zi("onChange","change",null,a,o),e.push({event:a,listeners:t}))}var rs=null,ys=null;function ZC(e){xb(e,0)}function $i(e){var t=es(e);if(gy(t))return e}function Vg(e,t){if(e==="change")return t}var Ry=!1;xo&&(xo?(Yu="oninput"in document,Yu||(_d=document.createElement("div"),_d.setAttribute("oninput","return;"),Yu=typeof _d.oninput=="function"),Wu=Yu):Wu=!1,Ry=Wu&&(!document.documentMode||9<document.documentMode));var Wu,Yu,_d;function jg(){rs&&(rs.detachEvent("onpropertychange",Ay),ys=rs=null)}function Ay(e){if(e.propertyName==="value"&&$i(ys)){var t=[];wy(t,ys,e,mm(e)),xy(ZC,t)}}function JC(e,t,a){e==="focusin"?(jg(),rs=t,ys=a,rs.attachEvent("onpropertychange",Ay)):e==="focusout"&&jg()}function $C(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return $i(ys)}function eI(e,t){if(e==="click")return $i(t)}function tI(e,t){if(e==="input"||e==="change")return $i(t)}function aI(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var ga=typeof Object.is=="function"?Object.is:aI;function vs(e,t){if(ga(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var a=Object.keys(e),o=Object.keys(t);if(a.length!==o.length)return!1;for(o=0;o<a.length;o++){var r=a[o];if(!yf.call(t,r)||!ga(e[r],t[r]))return!1}return!0}function Xg(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function Qg(e,t){var a=Xg(e);e=0;for(var o;a;){if(a.nodeType===3){if(o=e+a.textContent.length,e<=t&&o>=t)return{node:a,offset:t-e};e=o}e:{for(;a;){if(a.nextSibling){a=a.nextSibling;break e}a=a.parentNode}a=void 0}a=Xg(a)}}function Ty(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?Ty(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function Ey(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=Ii(e.document);t instanceof e.HTMLIFrameElement;){try{var a=typeof t.contentWindow.location.href=="string"}catch{a=!1}if(a)e=t.contentWindow;else break;t=Ii(e.document)}return t}function km(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var oI=xo&&"documentMode"in document&&11>=document.documentMode,Dl=null,If=null,ls=null,wf=!1;function Wg(e,t,a){var o=a.window===a?a.document:a.nodeType===9?a:a.ownerDocument;wf||Dl==null||Dl!==Ii(o)||(o=Dl,"selectionStart"in o&&km(o)?o={start:o.selectionStart,end:o.selectionEnd}:(o=(o.ownerDocument&&o.ownerDocument.defaultView||window).getSelection(),o={anchorNode:o.anchorNode,anchorOffset:o.anchorOffset,focusNode:o.focusNode,focusOffset:o.focusOffset}),ls&&vs(ls,o)||(ls=o,o=Gi(If,"onSelect"),0<o.length&&(t=new Zi("onSelect","select",null,t,a),e.push({event:t,listeners:o}),t.target=Dl)))}function wr(e,t){var a={};return a[e.toLowerCase()]=t.toLowerCase(),a["Webkit"+e]="webkit"+t,a["Moz"+e]="moz"+t,a}var Ml={animationend:wr("Animation","AnimationEnd"),animationiteration:wr("Animation","AnimationIteration"),animationstart:wr("Animation","AnimationStart"),transitionrun:wr("Transition","TransitionRun"),transitionstart:wr("Transition","TransitionStart"),transitioncancel:wr("Transition","TransitionCancel"),transitionend:wr("Transition","TransitionEnd")},Hd={},Dy={};xo&&(Dy=document.createElement("div").style,"AnimationEvent"in window||(delete Ml.animationend.animation,delete Ml.animationiteration.animation,delete Ml.animationstart.animation),"TransitionEvent"in window||delete Ml.transitionend.transition);function Gr(e){if(Hd[e])return Hd[e];if(!Ml[e])return e;var t=Ml[e],a;for(a in t)if(t.hasOwnProperty(a)&&a in Dy)return Hd[e]=t[a];return e}var My=Gr("animationend"),Oy=Gr("animationiteration"),By=Gr("animationstart"),rI=Gr("transitionrun"),lI=Gr("transitionstart"),nI=Gr("transitioncancel"),Py=Gr("transitionend"),Ny=new Map,Rf="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");Rf.push("scrollEnd");function _a(e,t){Ny.set(e,t),Hr(t,[e])}var wi=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},xa=[],Ol=0,ym=0;function ec(){for(var e=Ol,t=ym=Ol=0;t<e;){var a=xa[t];xa[t++]=null;var o=xa[t];xa[t++]=null;var r=xa[t];xa[t++]=null;var l=xa[t];if(xa[t++]=null,o!==null&&r!==null){var n=o.pending;n===null?r.next=r:(r.next=n.next,n.next=r),o.pending=r}l!==0&&Uy(a,r,l)}}function tc(e,t,a,o){xa[Ol++]=e,xa[Ol++]=t,xa[Ol++]=a,xa[Ol++]=o,ym|=o,e.lanes|=o,e=e.alternate,e!==null&&(e.lanes|=o)}function vm(e,t,a,o){return tc(e,t,a,o),Ri(e)}function Vr(e,t){return tc(e,null,null,t),Ri(e)}function Uy(e,t,a){e.lanes|=a;var o=e.alternate;o!==null&&(o.lanes|=a);for(var r=!1,l=e.return;l!==null;)l.childLanes|=a,o=l.alternate,o!==null&&(o.childLanes|=a),l.tag===22&&(e=l.stateNode,e===null||e._visibility&1||(r=!0)),e=l,l=l.return;return e.tag===3?(l=e.stateNode,r&&t!==null&&(r=31-pa(a),e=l.hiddenUpdates,o=e[r],o===null?e[r]=[t]:o.push(t),t.lane=a|536870912),l):null}function Ri(e){if(50<ps)throw ps=0,Wf=null,Error(A(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var Bl={};function sI(e,t,a,o){this.tag=e,this.key=a,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=o,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function ca(e,t,a,o){return new sI(e,t,a,o)}function bm(e){return e=e.prototype,!(!e||!e.isReactComponent)}function yo(e,t){var a=e.alternate;return a===null?(a=ca(e.tag,t,e.key,e.mode),a.elementType=e.elementType,a.type=e.type,a.stateNode=e.stateNode,a.alternate=e,e.alternate=a):(a.pendingProps=t,a.type=e.type,a.flags=0,a.subtreeFlags=0,a.deletions=null),a.flags=e.flags&65011712,a.childLanes=e.childLanes,a.lanes=e.lanes,a.child=e.child,a.memoizedProps=e.memoizedProps,a.memoizedState=e.memoizedState,a.updateQueue=e.updateQueue,t=e.dependencies,a.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},a.sibling=e.sibling,a.index=e.index,a.ref=e.ref,a.refCleanup=e.refCleanup,a}function qy(e,t){e.flags&=65011714;var a=e.alternate;return a===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=a.childLanes,e.lanes=a.lanes,e.child=a.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=a.memoizedProps,e.memoizedState=a.memoizedState,e.updateQueue=a.updateQueue,e.type=a.type,t=a.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function ci(e,t,a,o,r,l){var n=0;if(o=e,typeof e=="function")bm(e)&&(n=1);else if(typeof e=="string")n=cw(e,a,Ja.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case pf:return e=ca(31,a,t,r),e.elementType=pf,e.lanes=l,e;case wl:return Mr(a.children,r,l,t);case oy:n=8,r|=24;break;case df:return e=ca(12,a,t,r|2),e.elementType=df,e.lanes=l,e;case ff:return e=ca(13,a,t,r),e.elementType=ff,e.lanes=l,e;case mf:return e=ca(19,a,t,r),e.elementType=mf,e.lanes=l,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case ho:n=10;break e;case ry:n=9;break e;case nm:n=11;break e;case sm:n=14;break e;case Bo:n=16,o=null;break e}n=29,a=Error(A(130,e===null?"null":typeof e,"")),o=null}return t=ca(n,a,t,r),t.elementType=e,t.type=o,t.lanes=l,t}function Mr(e,t,a,o){return e=ca(7,e,o,t),e.lanes=a,e}function Fd(e,t,a){return e=ca(6,e,null,t),e.lanes=a,e}function zy(e){var t=ca(18,null,null,0);return t.stateNode=e,t}function Gd(e,t,a){return t=ca(4,e.children!==null?e.children:[],e.key,t),t.lanes=a,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var Yg=new WeakMap;function wa(e,t){if(typeof e=="object"&&e!==null){var a=Yg.get(e);return a!==void 0?a:(t={value:e,source:t,stack:Eg(t)},Yg.set(e,t),t)}return{value:e,source:t,stack:Eg(t)}}var Pl=[],Nl=0,Ai=null,bs=0,La=[],Ca=0,er=null,Ya=1,Ka="";function mo(e,t){Pl[Nl++]=bs,Pl[Nl++]=Ai,Ai=e,bs=t}function _y(e,t,a){La[Ca++]=Ya,La[Ca++]=Ka,La[Ca++]=er,er=e;var o=Ya;e=Ka;var r=32-pa(o)-1;o&=~(1<<r),a+=1;var l=32-pa(t)+r;if(30<l){var n=r-r%5;l=(o&(1<<n)-1).toString(32),o>>=n,r-=n,Ya=1<<32-pa(t)+r|a<<r|o,Ka=l+e}else Ya=1<<l|a<<r|o,Ka=e}function xm(e){e.return!==null&&(mo(e,1),_y(e,1,0))}function Sm(e){for(;e===Ai;)Ai=Pl[--Nl],Pl[Nl]=null,bs=Pl[--Nl],Pl[Nl]=null;for(;e===er;)er=La[--Ca],La[Ca]=null,Ka=La[--Ca],La[Ca]=null,Ya=La[--Ca],La[Ca]=null}function Hy(e,t){La[Ca++]=Ya,La[Ca++]=Ka,La[Ca++]=er,Ya=t.id,Ka=t.overflow,er=e}var Dt=null,Ne=null,pe=!1,Xo=null,Ra=!1,Af=Error(A(519));function tr(e){var t=Error(A(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw xs(wa(t,e)),Af}function Kg(e){var t=e.stateNode,a=e.type,o=e.memoizedProps;switch(t[Et]=e,t[ta]=o,a){case"dialog":ue("cancel",t),ue("close",t);break;case"iframe":case"object":case"embed":ue("load",t);break;case"video":case"audio":for(a=0;a<Is.length;a++)ue(Is[a],t);break;case"source":ue("error",t);break;case"img":case"image":case"link":ue("error",t),ue("load",t);break;case"details":ue("toggle",t);break;case"input":ue("invalid",t),ky(t,o.value,o.defaultValue,o.checked,o.defaultChecked,o.type,o.name,!0);break;case"select":ue("invalid",t);break;case"textarea":ue("invalid",t),vy(t,o.value,o.defaultValue,o.children)}a=o.children,typeof a!="string"&&typeof a!="number"&&typeof a!="bigint"||t.textContent===""+a||o.suppressHydrationWarning===!0||Lb(t.textContent,a)?(o.popover!=null&&(ue("beforetoggle",t),ue("toggle",t)),o.onScroll!=null&&ue("scroll",t),o.onScrollEnd!=null&&ue("scrollend",t),o.onClick!=null&&(t.onclick=go),t=!0):t=!1,t||tr(e,!0)}function Zg(e){for(Dt=e.return;Dt;)switch(Dt.tag){case 5:case 31:case 13:Ra=!1;return;case 27:case 3:Ra=!0;return;default:Dt=Dt.return}}function Sl(e){if(e!==Dt)return!1;if(!pe)return Zg(e),pe=!0,!1;var t=e.tag,a;if((a=t!==3&&t!==27)&&((a=t===5)&&(a=e.type,a=!(a!=="form"&&a!=="button")||$f(e.type,e.memoizedProps)),a=!a),a&&Ne&&tr(e),Zg(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(A(317));Ne=zk(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(A(317));Ne=zk(e)}else t===27?(t=Ne,lr(e.type)?(e=om,om=null,Ne=e):Ne=t):Ne=Dt?Ta(e.stateNode.nextSibling):null;return!0}function Nr(){Ne=Dt=null,pe=!1}function Vd(){var e=Xo;return e!==null&&($t===null?$t=e:$t.push.apply($t,e),Xo=null),e}function xs(e){Xo===null?Xo=[e]:Xo.push(e)}var Tf=$a(null),jr=null,ko=null;function No(e,t,a){De(Tf,t._currentValue),t._currentValue=a}function vo(e){e._currentValue=Tf.current,It(Tf)}function Ef(e,t,a){for(;e!==null;){var o=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,o!==null&&(o.childLanes|=t)):o!==null&&(o.childLanes&t)!==t&&(o.childLanes|=t),e===a)break;e=e.return}}function Df(e,t,a,o){var r=e.child;for(r!==null&&(r.return=e);r!==null;){var l=r.dependencies;if(l!==null){var n=r.child;l=l.firstContext;e:for(;l!==null;){var s=l;l=r;for(var u=0;u<t.length;u++)if(s.context===t[u]){l.lanes|=a,s=l.alternate,s!==null&&(s.lanes|=a),Ef(l.return,a,e),o||(n=null);break e}l=s.next}}else if(r.tag===18){if(n=r.return,n===null)throw Error(A(341));n.lanes|=a,l=n.alternate,l!==null&&(l.lanes|=a),Ef(n,a,e),n=null}else n=r.child;if(n!==null)n.return=r;else for(n=r;n!==null;){if(n===e){n=null;break}if(r=n.sibling,r!==null){r.return=n.return,n=r;break}n=n.return}r=n}}function rn(e,t,a,o){e=null;for(var r=t,l=!1;r!==null;){if(!l){if((r.flags&524288)!==0)l=!0;else if((r.flags&262144)!==0)break}if(r.tag===10){var n=r.alternate;if(n===null)throw Error(A(387));if(n=n.memoizedProps,n!==null){var s=r.type;ga(r.pendingProps.value,n.value)||(e!==null?e.push(s):e=[s])}}else if(r===xi.current){if(n=r.alternate,n===null)throw Error(A(387));n.memoizedState.memoizedState!==r.memoizedState.memoizedState&&(e!==null?e.push(Rs):e=[Rs])}r=r.return}e!==null&&Df(t,e,a,o),t.flags|=262144}function Ti(e){for(e=e.firstContext;e!==null;){if(!ga(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function Ur(e){jr=e,ko=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function Mt(e){return Fy(jr,e)}function Ku(e,t){return jr===null&&Ur(e),Fy(e,t)}function Fy(e,t){var a=t._currentValue;if(t={context:t,memoizedValue:a,next:null},ko===null){if(e===null)throw Error(A(308));ko=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else ko=ko.next=t;return a}var uI=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(a,o){e.push(o)}};this.abort=function(){t.aborted=!0,e.forEach(function(a){return a()})}},iI=gt.unstable_scheduleCallback,cI=gt.unstable_NormalPriority,it={$$typeof:ho,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function Lm(){return{controller:new uI,data:new Map,refCount:0}}function Ns(e){e.refCount--,e.refCount===0&&iI(cI,function(){e.controller.abort()})}var ns=null,Mf=0,Wl=0,Hl=null;function dI(e,t){if(ns===null){var a=ns=[];Mf=0,Wl=Wm(),Hl={status:"pending",value:void 0,then:function(o){a.push(o)}}}return Mf++,t.then(Jg,Jg),t}function Jg(){if(--Mf===0&&ns!==null){Hl!==null&&(Hl.status="fulfilled");var e=ns;ns=null,Wl=0,Hl=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function fI(e,t){var a=[],o={status:"pending",value:null,reason:null,then:function(r){a.push(r)}};return e.then(function(){o.status="fulfilled",o.value=t;for(var r=0;r<a.length;r++)(0,a[r])(t)},function(r){for(o.status="rejected",o.reason=r,r=0;r<a.length;r++)(0,a[r])(void 0)}),o}var $g=K.S;K.S=function(e,t){ab=fa(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&dI(e,t),$g!==null&&$g(e,t)};var Or=$a(null);function Cm(){var e=Or.current;return e!==null?e:Ee.pooledCache}function di(e,t){t===null?De(Or,Or.current):De(Or,t.pool)}function Gy(){var e=Cm();return e===null?null:{parent:it._currentValue,pool:e}}var ln=Error(A(460)),Im=Error(A(474)),ac=Error(A(542)),Ei={then:function(){}};function ek(e){return e=e.status,e==="fulfilled"||e==="rejected"}function Vy(e,t,a){switch(a=e[a],a===void 0?e.push(t):a!==t&&(t.then(go,go),t=a),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,ak(e),e;default:if(typeof t.status=="string")t.then(go,go);else{if(e=Ee,e!==null&&100<e.shellSuspendCounter)throw Error(A(482));e=t,e.status="pending",e.then(function(o){if(t.status==="pending"){var r=t;r.status="fulfilled",r.value=o}},function(o){if(t.status==="pending"){var r=t;r.status="rejected",r.reason=o}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,ak(e),e}throw Br=t,ln}}function Tr(e){try{var t=e._init;return t(e._payload)}catch(a){throw a!==null&&typeof a=="object"&&typeof a.then=="function"?(Br=a,ln):a}}var Br=null;function tk(){if(Br===null)throw Error(A(459));var e=Br;return Br=null,e}function ak(e){if(e===ln||e===ac)throw Error(A(483))}var Fl=null,Ss=0;function Zu(e){var t=Ss;return Ss+=1,Fl===null&&(Fl=[]),Vy(Fl,e,t)}function Qn(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function Ju(e,t){throw t.$$typeof===JL?Error(A(525)):(e=Object.prototype.toString.call(t),Error(A(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function jy(e){function t(c,m){if(e){var h=c.deletions;h===null?(c.deletions=[m],c.flags|=16):h.push(m)}}function a(c,m){if(!e)return null;for(;m!==null;)t(c,m),m=m.sibling;return null}function o(c){for(var m=new Map;c!==null;)c.key!==null?m.set(c.key,c):m.set(c.index,c),c=c.sibling;return m}function r(c,m){return c=yo(c,m),c.index=0,c.sibling=null,c}function l(c,m,h){return c.index=h,e?(h=c.alternate,h!==null?(h=h.index,h<m?(c.flags|=67108866,m):h):(c.flags|=67108866,m)):(c.flags|=1048576,m)}function n(c){return e&&c.alternate===null&&(c.flags|=67108866),c}function s(c,m,h,x){return m===null||m.tag!==6?(m=Fd(h,c.mode,x),m.return=c,m):(m=r(m,h),m.return=c,m)}function u(c,m,h,x){var k=h.type;return k===wl?d(c,m,h.props.children,x,h.key):m!==null&&(m.elementType===k||typeof k=="object"&&k!==null&&k.$$typeof===Bo&&Tr(k)===m.type)?(m=r(m,h.props),Qn(m,h),m.return=c,m):(m=ci(h.type,h.key,h.props,null,c.mode,x),Qn(m,h),m.return=c,m)}function i(c,m,h,x){return m===null||m.tag!==4||m.stateNode.containerInfo!==h.containerInfo||m.stateNode.implementation!==h.implementation?(m=Gd(h,c.mode,x),m.return=c,m):(m=r(m,h.children||[]),m.return=c,m)}function d(c,m,h,x,k){return m===null||m.tag!==7?(m=Mr(h,c.mode,x,k),m.return=c,m):(m=r(m,h),m.return=c,m)}function p(c,m,h){if(typeof m=="string"&&m!==""||typeof m=="number"||typeof m=="bigint")return m=Fd(""+m,c.mode,h),m.return=c,m;if(typeof m=="object"&&m!==null){switch(m.$$typeof){case Fu:return h=ci(m.type,m.key,m.props,null,c.mode,h),Qn(h,m),h.return=c,h;case Jn:return m=Gd(m,c.mode,h),m.return=c,m;case Bo:return m=Tr(m),p(c,m,h)}if($n(m)||jn(m))return m=Mr(m,c.mode,h,null),m.return=c,m;if(typeof m.then=="function")return p(c,Zu(m),h);if(m.$$typeof===ho)return p(c,Ku(c,m),h);Ju(c,m)}return null}function f(c,m,h,x){var k=m!==null?m.key:null;if(typeof h=="string"&&h!==""||typeof h=="number"||typeof h=="bigint")return k!==null?null:s(c,m,""+h,x);if(typeof h=="object"&&h!==null){switch(h.$$typeof){case Fu:return h.key===k?u(c,m,h,x):null;case Jn:return h.key===k?i(c,m,h,x):null;case Bo:return h=Tr(h),f(c,m,h,x)}if($n(h)||jn(h))return k!==null?null:d(c,m,h,x,null);if(typeof h.then=="function")return f(c,m,Zu(h),x);if(h.$$typeof===ho)return f(c,m,Ku(c,h),x);Ju(c,h)}return null}function g(c,m,h,x,k){if(typeof x=="string"&&x!==""||typeof x=="number"||typeof x=="bigint")return c=c.get(h)||null,s(m,c,""+x,k);if(typeof x=="object"&&x!==null){switch(x.$$typeof){case Fu:return c=c.get(x.key===null?h:x.key)||null,u(m,c,x,k);case Jn:return c=c.get(x.key===null?h:x.key)||null,i(m,c,x,k);case Bo:return x=Tr(x),g(c,m,h,x,k)}if($n(x)||jn(x))return c=c.get(h)||null,d(m,c,x,k,null);if(typeof x.then=="function")return g(c,m,h,Zu(x),k);if(x.$$typeof===ho)return g(c,m,h,Ku(m,x),k);Ju(m,x)}return null}function L(c,m,h,x){for(var k=null,R=null,I=m,w=m=0,B=null;I!==null&&w<h.length;w++){I.index>w?(B=I,I=null):B=I.sibling;var N=f(c,I,h[w],x);if(N===null){I===null&&(I=B);break}e&&I&&N.alternate===null&&t(c,I),m=l(N,m,w),R===null?k=N:R.sibling=N,R=N,I=B}if(w===h.length)return a(c,I),pe&&mo(c,w),k;if(I===null){for(;w<h.length;w++)I=p(c,h[w],x),I!==null&&(m=l(I,m,w),R===null?k=I:R.sibling=I,R=I);return pe&&mo(c,w),k}for(I=o(I);w<h.length;w++)B=g(I,c,w,h[w],x),B!==null&&(e&&B.alternate!==null&&I.delete(B.key===null?w:B.key),m=l(B,m,w),R===null?k=B:R.sibling=B,R=B);return e&&I.forEach(function(ee){return t(c,ee)}),pe&&mo(c,w),k}function y(c,m,h,x){if(h==null)throw Error(A(151));for(var k=null,R=null,I=m,w=m=0,B=null,N=h.next();I!==null&&!N.done;w++,N=h.next()){I.index>w?(B=I,I=null):B=I.sibling;var ee=f(c,I,N.value,x);if(ee===null){I===null&&(I=B);break}e&&I&&ee.alternate===null&&t(c,I),m=l(ee,m,w),R===null?k=ee:R.sibling=ee,R=ee,I=B}if(N.done)return a(c,I),pe&&mo(c,w),k;if(I===null){for(;!N.done;w++,N=h.next())N=p(c,N.value,x),N!==null&&(m=l(N,m,w),R===null?k=N:R.sibling=N,R=N);return pe&&mo(c,w),k}for(I=o(I);!N.done;w++,N=h.next())N=g(I,c,w,N.value,x),N!==null&&(e&&N.alternate!==null&&I.delete(N.key===null?w:N.key),m=l(N,m,w),R===null?k=N:R.sibling=N,R=N);return e&&I.forEach(function(J){return t(c,J)}),pe&&mo(c,w),k}function S(c,m,h,x){if(typeof h=="object"&&h!==null&&h.type===wl&&h.key===null&&(h=h.props.children),typeof h=="object"&&h!==null){switch(h.$$typeof){case Fu:e:{for(var k=h.key;m!==null;){if(m.key===k){if(k=h.type,k===wl){if(m.tag===7){a(c,m.sibling),x=r(m,h.props.children),x.return=c,c=x;break e}}else if(m.elementType===k||typeof k=="object"&&k!==null&&k.$$typeof===Bo&&Tr(k)===m.type){a(c,m.sibling),x=r(m,h.props),Qn(x,h),x.return=c,c=x;break e}a(c,m);break}else t(c,m);m=m.sibling}h.type===wl?(x=Mr(h.props.children,c.mode,x,h.key),x.return=c,c=x):(x=ci(h.type,h.key,h.props,null,c.mode,x),Qn(x,h),x.return=c,c=x)}return n(c);case Jn:e:{for(k=h.key;m!==null;){if(m.key===k)if(m.tag===4&&m.stateNode.containerInfo===h.containerInfo&&m.stateNode.implementation===h.implementation){a(c,m.sibling),x=r(m,h.children||[]),x.return=c,c=x;break e}else{a(c,m);break}else t(c,m);m=m.sibling}x=Gd(h,c.mode,x),x.return=c,c=x}return n(c);case Bo:return h=Tr(h),S(c,m,h,x)}if($n(h))return L(c,m,h,x);if(jn(h)){if(k=jn(h),typeof k!="function")throw Error(A(150));return h=k.call(h),y(c,m,h,x)}if(typeof h.then=="function")return S(c,m,Zu(h),x);if(h.$$typeof===ho)return S(c,m,Ku(c,h),x);Ju(c,h)}return typeof h=="string"&&h!==""||typeof h=="number"||typeof h=="bigint"?(h=""+h,m!==null&&m.tag===6?(a(c,m.sibling),x=r(m,h),x.return=c,c=x):(a(c,m),x=Fd(h,c.mode,x),x.return=c,c=x),n(c)):a(c,m)}return function(c,m,h,x){try{Ss=0;var k=S(c,m,h,x);return Fl=null,k}catch(I){if(I===ln||I===ac)throw I;var R=ca(29,I,null,c.mode);return R.lanes=x,R.return=c,R}finally{}}}var qr=jy(!0),Xy=jy(!1),Po=!1;function wm(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function Of(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function Qo(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function Wo(e,t,a){var o=e.updateQueue;if(o===null)return null;if(o=o.shared,(ve&2)!==0){var r=o.pending;return r===null?t.next=t:(t.next=r.next,r.next=t),o.pending=t,t=Ri(e),Uy(e,null,a),t}return tc(e,o,t,a),Ri(e)}function ss(e,t,a){if(t=t.updateQueue,t!==null&&(t=t.shared,(a&4194048)!==0)){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,cy(e,a)}}function jd(e,t){var a=e.updateQueue,o=e.alternate;if(o!==null&&(o=o.updateQueue,a===o)){var r=null,l=null;if(a=a.firstBaseUpdate,a!==null){do{var n={lane:a.lane,tag:a.tag,payload:a.payload,callback:null,next:null};l===null?r=l=n:l=l.next=n,a=a.next}while(a!==null);l===null?r=l=t:l=l.next=t}else r=l=t;a={baseState:o.baseState,firstBaseUpdate:r,lastBaseUpdate:l,shared:o.shared,callbacks:o.callbacks},e.updateQueue=a;return}e=a.lastBaseUpdate,e===null?a.firstBaseUpdate=t:e.next=t,a.lastBaseUpdate=t}var Bf=!1;function us(){if(Bf){var e=Hl;if(e!==null)throw e}}function is(e,t,a,o){Bf=!1;var r=e.updateQueue;Po=!1;var l=r.firstBaseUpdate,n=r.lastBaseUpdate,s=r.shared.pending;if(s!==null){r.shared.pending=null;var u=s,i=u.next;u.next=null,n===null?l=i:n.next=i,n=u;var d=e.alternate;d!==null&&(d=d.updateQueue,s=d.lastBaseUpdate,s!==n&&(s===null?d.firstBaseUpdate=i:s.next=i,d.lastBaseUpdate=u))}if(l!==null){var p=r.baseState;n=0,d=i=u=null,s=l;do{var f=s.lane&-536870913,g=f!==s.lane;if(g?(fe&f)===f:(o&f)===f){f!==0&&f===Wl&&(Bf=!0),d!==null&&(d=d.next={lane:0,tag:s.tag,payload:s.payload,callback:null,next:null});e:{var L=e,y=s;f=t;var S=a;switch(y.tag){case 1:if(L=y.payload,typeof L=="function"){p=L.call(S,p,f);break e}p=L;break e;case 3:L.flags=L.flags&-65537|128;case 0:if(L=y.payload,f=typeof L=="function"?L.call(S,p,f):L,f==null)break e;p=Ue({},p,f);break e;case 2:Po=!0}}f=s.callback,f!==null&&(e.flags|=64,g&&(e.flags|=8192),g=r.callbacks,g===null?r.callbacks=[f]:g.push(f))}else g={lane:f,tag:s.tag,payload:s.payload,callback:s.callback,next:null},d===null?(i=d=g,u=p):d=d.next=g,n|=f;if(s=s.next,s===null){if(s=r.shared.pending,s===null)break;g=s,s=g.next,g.next=null,r.lastBaseUpdate=g,r.shared.pending=null}}while(!0);d===null&&(u=p),r.baseState=u,r.firstBaseUpdate=i,r.lastBaseUpdate=d,l===null&&(r.shared.lanes=0),or|=n,e.lanes=n,e.memoizedState=p}}function Qy(e,t){if(typeof e!="function")throw Error(A(191,e));e.call(t)}function Wy(e,t){var a=e.callbacks;if(a!==null)for(e.callbacks=null,e=0;e<a.length;e++)Qy(a[e],t)}var Yl=$a(null),Di=$a(0);function ok(e,t){e=Io,De(Di,e),De(Yl,t),Io=e|t.baseLanes}function Pf(){De(Di,Io),De(Yl,Yl.current)}function Rm(){Io=Di.current,It(Yl),It(Di)}var ka=$a(null),Aa=null;function Uo(e){var t=e.alternate;De(tt,tt.current&1),De(ka,e),Aa===null&&(t===null||Yl.current!==null||t.memoizedState!==null)&&(Aa=e)}function Nf(e){De(tt,tt.current),De(ka,e),Aa===null&&(Aa=e)}function Yy(e){e.tag===22?(De(tt,tt.current),De(ka,e),Aa===null&&(Aa=e)):qo(e)}function qo(){De(tt,tt.current),De(ka,ka.current)}function ia(e){It(ka),Aa===e&&(Aa=null),It(tt)}var tt=$a(0);function Mi(e){for(var t=e;t!==null;){if(t.tag===13){var a=t.memoizedState;if(a!==null&&(a=a.dehydrated,a===null||tm(a)||am(a)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var So=0,le=null,Re=null,st=null,Oi=!1,Gl=!1,zr=!1,Bi=0,Ls=0,Vl=null,mI=0;function We(){throw Error(A(321))}function Am(e,t){if(t===null)return!1;for(var a=0;a<t.length&&a<e.length;a++)if(!ga(e[a],t[a]))return!1;return!0}function Tm(e,t,a,o,r,l){return So=l,le=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,K.H=e===null||e.memoizedState===null?wv:_m,zr=!1,l=a(o,r),zr=!1,Gl&&(l=Zy(t,a,o,r)),Ky(e),l}function Ky(e){K.H=Cs;var t=Re!==null&&Re.next!==null;if(So=0,st=Re=le=null,Oi=!1,Ls=0,Vl=null,t)throw Error(A(300));e===null||ct||(e=e.dependencies,e!==null&&Ti(e)&&(ct=!0))}function Zy(e,t,a,o){le=e;var r=0;do{if(Gl&&(Vl=null),Ls=0,Gl=!1,25<=r)throw Error(A(301));if(r+=1,st=Re=null,e.updateQueue!=null){var l=e.updateQueue;l.lastEffect=null,l.events=null,l.stores=null,l.memoCache!=null&&(l.memoCache.index=0)}K.H=Rv,l=t(a,o)}while(Gl);return l}function pI(){var e=K.H,t=e.useState()[0];return t=typeof t.then=="function"?Us(t):t,e=e.useState()[0],(Re!==null?Re.memoizedState:null)!==e&&(le.flags|=1024),t}function Em(){var e=Bi!==0;return Bi=0,e}function Dm(e,t,a){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~a}function Mm(e){if(Oi){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}Oi=!1}So=0,st=Re=le=null,Gl=!1,Ls=Bi=0,Vl=null}function jt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return st===null?le.memoizedState=st=e:st=st.next=e,st}function at(){if(Re===null){var e=le.alternate;e=e!==null?e.memoizedState:null}else e=Re.next;var t=st===null?le.memoizedState:st.next;if(t!==null)st=t,Re=e;else{if(e===null)throw le.alternate===null?Error(A(467)):Error(A(310));Re=e,e={memoizedState:Re.memoizedState,baseState:Re.baseState,baseQueue:Re.baseQueue,queue:Re.queue,next:null},st===null?le.memoizedState=st=e:st=st.next=e}return st}function oc(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function Us(e){var t=Ls;return Ls+=1,Vl===null&&(Vl=[]),e=Vy(Vl,e,t),t=le,(st===null?t.memoizedState:st.next)===null&&(t=t.alternate,K.H=t===null||t.memoizedState===null?wv:_m),e}function rc(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return Us(e);if(e.$$typeof===ho)return Mt(e)}throw Error(A(438,String(e)))}function Om(e){var t=null,a=le.updateQueue;if(a!==null&&(t=a.memoCache),t==null){var o=le.alternate;o!==null&&(o=o.updateQueue,o!==null&&(o=o.memoCache,o!=null&&(t={data:o.data.map(function(r){return r.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),a===null&&(a=oc(),le.updateQueue=a),a.memoCache=t,a=t.data[t.index],a===void 0)for(a=t.data[t.index]=Array(e),o=0;o<e;o++)a[o]=$L;return t.index++,a}function Lo(e,t){return typeof t=="function"?t(e):t}function fi(e){var t=at();return Bm(t,Re,e)}function Bm(e,t,a){var o=e.queue;if(o===null)throw Error(A(311));o.lastRenderedReducer=a;var r=e.baseQueue,l=o.pending;if(l!==null){if(r!==null){var n=r.next;r.next=l.next,l.next=n}t.baseQueue=r=l,o.pending=null}if(l=e.baseState,r===null)e.memoizedState=l;else{t=r.next;var s=n=null,u=null,i=t,d=!1;do{var p=i.lane&-536870913;if(p!==i.lane?(fe&p)===p:(So&p)===p){var f=i.revertLane;if(f===0)u!==null&&(u=u.next={lane:0,revertLane:0,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null}),p===Wl&&(d=!0);else if((So&f)===f){i=i.next,f===Wl&&(d=!0);continue}else p={lane:0,revertLane:i.revertLane,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=p,n=l):u=u.next=p,le.lanes|=f,or|=f;p=i.action,zr&&a(l,p),l=i.hasEagerState?i.eagerState:a(l,p)}else f={lane:p,revertLane:i.revertLane,gesture:i.gesture,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=f,n=l):u=u.next=f,le.lanes|=p,or|=p;i=i.next}while(i!==null&&i!==t);if(u===null?n=l:u.next=s,!ga(l,e.memoizedState)&&(ct=!0,d&&(a=Hl,a!==null)))throw a;e.memoizedState=l,e.baseState=n,e.baseQueue=u,o.lastRenderedState=l}return r===null&&(o.lanes=0),[e.memoizedState,o.dispatch]}function Xd(e){var t=at(),a=t.queue;if(a===null)throw Error(A(311));a.lastRenderedReducer=e;var o=a.dispatch,r=a.pending,l=t.memoizedState;if(r!==null){a.pending=null;var n=r=r.next;do l=e(l,n.action),n=n.next;while(n!==r);ga(l,t.memoizedState)||(ct=!0),t.memoizedState=l,t.baseQueue===null&&(t.baseState=l),a.lastRenderedState=l}return[l,o]}function Jy(e,t,a){var o=le,r=at(),l=pe;if(l){if(a===void 0)throw Error(A(407));a=a()}else a=t();var n=!ga((Re||r).memoizedState,a);if(n&&(r.memoizedState=a,ct=!0),r=r.queue,Pm(tv.bind(null,o,r,e),[e]),r.getSnapshot!==t||n||st!==null&&st.memoizedState.tag&1){if(o.flags|=2048,Kl(9,{destroy:void 0},ev.bind(null,o,r,a,t),null),Ee===null)throw Error(A(349));l||(So&127)!==0||$y(o,t,a)}return a}function $y(e,t,a){e.flags|=16384,e={getSnapshot:t,value:a},t=le.updateQueue,t===null?(t=oc(),le.updateQueue=t,t.stores=[e]):(a=t.stores,a===null?t.stores=[e]:a.push(e))}function ev(e,t,a,o){t.value=a,t.getSnapshot=o,av(t)&&ov(e)}function tv(e,t,a){return a(function(){av(t)&&ov(e)})}function av(e){var t=e.getSnapshot;e=e.value;try{var a=t();return!ga(e,a)}catch{return!0}}function ov(e){var t=Vr(e,2);t!==null&&ea(t,e,2)}function Uf(e){var t=jt();if(typeof e=="function"){var a=e;if(e=a(),zr){_o(!0);try{a()}finally{_o(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Lo,lastRenderedState:e},t}function rv(e,t,a,o){return e.baseState=a,Bm(e,Re,typeof o=="function"?o:Lo)}function hI(e,t,a,o,r){if(nc(e))throw Error(A(485));if(e=t.action,e!==null){var l={payload:r,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(n){l.listeners.push(n)}};K.T!==null?a(!0):l.isTransition=!1,o(l),a=t.pending,a===null?(l.next=t.pending=l,lv(t,l)):(l.next=a.next,t.pending=a.next=l)}}function lv(e,t){var a=t.action,o=t.payload,r=e.state;if(t.isTransition){var l=K.T,n={};K.T=n;try{var s=a(r,o),u=K.S;u!==null&&u(n,s),rk(e,t,s)}catch(i){qf(e,t,i)}finally{l!==null&&n.types!==null&&(l.types=n.types),K.T=l}}else try{l=a(r,o),rk(e,t,l)}catch(i){qf(e,t,i)}}function rk(e,t,a){a!==null&&typeof a=="object"&&typeof a.then=="function"?a.then(function(o){lk(e,t,o)},function(o){return qf(e,t,o)}):lk(e,t,a)}function lk(e,t,a){t.status="fulfilled",t.value=a,nv(t),e.state=a,t=e.pending,t!==null&&(a=t.next,a===t?e.pending=null:(a=a.next,t.next=a,lv(e,a)))}function qf(e,t,a){var o=e.pending;if(e.pending=null,o!==null){o=o.next;do t.status="rejected",t.reason=a,nv(t),t=t.next;while(t!==o)}e.action=null}function nv(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function sv(e,t){return t}function nk(e,t){if(pe){var a=Ee.formState;if(a!==null){e:{var o=le;if(pe){if(Ne){t:{for(var r=Ne,l=Ra;r.nodeType!==8;){if(!l){r=null;break t}if(r=Ta(r.nextSibling),r===null){r=null;break t}}l=r.data,r=l==="F!"||l==="F"?r:null}if(r){Ne=Ta(r.nextSibling),o=r.data==="F!";break e}}tr(o)}o=!1}o&&(t=a[0])}}return a=jt(),a.memoizedState=a.baseState=t,o={pending:null,lanes:0,dispatch:null,lastRenderedReducer:sv,lastRenderedState:t},a.queue=o,a=Lv.bind(null,le,o),o.dispatch=a,o=Uf(!1),l=zm.bind(null,le,!1,o.queue),o=jt(),r={state:t,dispatch:null,action:e,pending:null},o.queue=r,a=hI.bind(null,le,r,l,a),r.dispatch=a,o.memoizedState=e,[t,a,!1]}function sk(e){var t=at();return uv(t,Re,e)}function uv(e,t,a){if(t=Bm(e,t,sv)[0],e=fi(Lo)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var o=Us(t)}catch(n){throw n===ln?ac:n}else o=t;t=at();var r=t.queue,l=r.dispatch;return a!==t.memoizedState&&(le.flags|=2048,Kl(9,{destroy:void 0},gI.bind(null,r,a),null)),[o,l,e]}function gI(e,t){e.action=t}function uk(e){var t=at(),a=Re;if(a!==null)return uv(t,a,e);at(),t=t.memoizedState,a=at();var o=a.queue.dispatch;return a.memoizedState=e,[t,o,!1]}function Kl(e,t,a,o){return e={tag:e,create:a,deps:o,inst:t,next:null},t=le.updateQueue,t===null&&(t=oc(),le.updateQueue=t),a=t.lastEffect,a===null?t.lastEffect=e.next=e:(o=a.next,a.next=e,e.next=o,t.lastEffect=e),e}function iv(){return at().memoizedState}function mi(e,t,a,o){var r=jt();le.flags|=e,r.memoizedState=Kl(1|t,{destroy:void 0},a,o===void 0?null:o)}function lc(e,t,a,o){var r=at();o=o===void 0?null:o;var l=r.memoizedState.inst;Re!==null&&o!==null&&Am(o,Re.memoizedState.deps)?r.memoizedState=Kl(t,l,a,o):(le.flags|=e,r.memoizedState=Kl(1|t,l,a,o))}function ik(e,t){mi(8390656,8,e,t)}function Pm(e,t){lc(2048,8,e,t)}function kI(e){le.flags|=4;var t=le.updateQueue;if(t===null)t=oc(),le.updateQueue=t,t.events=[e];else{var a=t.events;a===null?t.events=[e]:a.push(e)}}function cv(e){var t=at().memoizedState;return kI({ref:t,nextImpl:e}),function(){if((ve&2)!==0)throw Error(A(440));return t.impl.apply(void 0,arguments)}}function dv(e,t){return lc(4,2,e,t)}function fv(e,t){return lc(4,4,e,t)}function mv(e,t){if(typeof t=="function"){e=e();var a=t(e);return function(){typeof a=="function"?a():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function pv(e,t,a){a=a!=null?a.concat([e]):null,lc(4,4,mv.bind(null,t,e),a)}function Nm(){}function hv(e,t){var a=at();t=t===void 0?null:t;var o=a.memoizedState;return t!==null&&Am(t,o[1])?o[0]:(a.memoizedState=[e,t],e)}function gv(e,t){var a=at();t=t===void 0?null:t;var o=a.memoizedState;if(t!==null&&Am(t,o[1]))return o[0];if(o=e(),zr){_o(!0);try{e()}finally{_o(!1)}}return a.memoizedState=[o,t],o}function Um(e,t,a){return a===void 0||(So&1073741824)!==0&&(fe&261930)===0?e.memoizedState=t:(e.memoizedState=a,e=rb(),le.lanes|=e,or|=e,a)}function kv(e,t,a,o){return ga(a,t)?a:Yl.current!==null?(e=Um(e,a,o),ga(e,t)||(ct=!0),e):(So&42)===0||(So&1073741824)!==0&&(fe&261930)===0?(ct=!0,e.memoizedState=a):(e=rb(),le.lanes|=e,or|=e,t)}function yv(e,t,a,o,r){var l=be.p;be.p=l!==0&&8>l?l:8;var n=K.T,s={};K.T=s,zm(e,!1,t,a);try{var u=r(),i=K.S;if(i!==null&&i(s,u),u!==null&&typeof u=="object"&&typeof u.then=="function"){var d=fI(u,o);cs(e,t,d,ha(e))}else cs(e,t,o,ha(e))}catch(p){cs(e,t,{then:function(){},status:"rejected",reason:p},ha())}finally{be.p=l,n!==null&&s.types!==null&&(n.types=s.types),K.T=n}}function yI(){}function zf(e,t,a,o){if(e.tag!==5)throw Error(A(476));var r=vv(e).queue;yv(e,r,t,Dr,a===null?yI:function(){return bv(e),a(o)})}function vv(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:Dr,baseState:Dr,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Lo,lastRenderedState:Dr},next:null};var a={};return t.next={memoizedState:a,baseState:a,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Lo,lastRenderedState:a},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function bv(e){var t=vv(e);t.next===null&&(t=e.alternate.memoizedState),cs(e,t.next.queue,{},ha())}function qm(){return Mt(Rs)}function xv(){return at().memoizedState}function Sv(){return at().memoizedState}function vI(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var a=ha();e=Qo(a);var o=Wo(t,e,a);o!==null&&(ea(o,t,a),ss(o,t,a)),t={cache:Lm()},e.payload=t;return}t=t.return}}function bI(e,t,a){var o=ha();a={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},nc(e)?Cv(t,a):(a=vm(e,t,a,o),a!==null&&(ea(a,e,o),Iv(a,t,o)))}function Lv(e,t,a){var o=ha();cs(e,t,a,o)}function cs(e,t,a,o){var r={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null};if(nc(e))Cv(t,r);else{var l=e.alternate;if(e.lanes===0&&(l===null||l.lanes===0)&&(l=t.lastRenderedReducer,l!==null))try{var n=t.lastRenderedState,s=l(n,a);if(r.hasEagerState=!0,r.eagerState=s,ga(s,n))return tc(e,t,r,0),Ee===null&&ec(),!1}catch{}finally{}if(a=vm(e,t,r,o),a!==null)return ea(a,e,o),Iv(a,t,o),!0}return!1}function zm(e,t,a,o){if(o={lane:2,revertLane:Wm(),gesture:null,action:o,hasEagerState:!1,eagerState:null,next:null},nc(e)){if(t)throw Error(A(479))}else t=vm(e,a,o,2),t!==null&&ea(t,e,2)}function nc(e){var t=e.alternate;return e===le||t!==null&&t===le}function Cv(e,t){Gl=Oi=!0;var a=e.pending;a===null?t.next=t:(t.next=a.next,a.next=t),e.pending=t}function Iv(e,t,a){if((a&4194048)!==0){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,cy(e,a)}}var Cs={readContext:Mt,use:rc,useCallback:We,useContext:We,useEffect:We,useImperativeHandle:We,useLayoutEffect:We,useInsertionEffect:We,useMemo:We,useReducer:We,useRef:We,useState:We,useDebugValue:We,useDeferredValue:We,useTransition:We,useSyncExternalStore:We,useId:We,useHostTransitionStatus:We,useFormState:We,useActionState:We,useOptimistic:We,useMemoCache:We,useCacheRefresh:We};Cs.useEffectEvent=We;var wv={readContext:Mt,use:rc,useCallback:function(e,t){return jt().memoizedState=[e,t===void 0?null:t],e},useContext:Mt,useEffect:ik,useImperativeHandle:function(e,t,a){a=a!=null?a.concat([e]):null,mi(4194308,4,mv.bind(null,t,e),a)},useLayoutEffect:function(e,t){return mi(4194308,4,e,t)},useInsertionEffect:function(e,t){mi(4,2,e,t)},useMemo:function(e,t){var a=jt();t=t===void 0?null:t;var o=e();if(zr){_o(!0);try{e()}finally{_o(!1)}}return a.memoizedState=[o,t],o},useReducer:function(e,t,a){var o=jt();if(a!==void 0){var r=a(t);if(zr){_o(!0);try{a(t)}finally{_o(!1)}}}else r=t;return o.memoizedState=o.baseState=r,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:r},o.queue=e,e=e.dispatch=bI.bind(null,le,e),[o.memoizedState,e]},useRef:function(e){var t=jt();return e={current:e},t.memoizedState=e},useState:function(e){e=Uf(e);var t=e.queue,a=Lv.bind(null,le,t);return t.dispatch=a,[e.memoizedState,a]},useDebugValue:Nm,useDeferredValue:function(e,t){var a=jt();return Um(a,e,t)},useTransition:function(){var e=Uf(!1);return e=yv.bind(null,le,e.queue,!0,!1),jt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,a){var o=le,r=jt();if(pe){if(a===void 0)throw Error(A(407));a=a()}else{if(a=t(),Ee===null)throw Error(A(349));(fe&127)!==0||$y(o,t,a)}r.memoizedState=a;var l={value:a,getSnapshot:t};return r.queue=l,ik(tv.bind(null,o,l,e),[e]),o.flags|=2048,Kl(9,{destroy:void 0},ev.bind(null,o,l,a,t),null),a},useId:function(){var e=jt(),t=Ee.identifierPrefix;if(pe){var a=Ka,o=Ya;a=(o&~(1<<32-pa(o)-1)).toString(32)+a,t="_"+t+"R_"+a,a=Bi++,0<a&&(t+="H"+a.toString(32)),t+="_"}else a=mI++,t="_"+t+"r_"+a.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:qm,useFormState:nk,useActionState:nk,useOptimistic:function(e){var t=jt();t.memoizedState=t.baseState=e;var a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=a,t=zm.bind(null,le,!0,a),a.dispatch=t,[e,t]},useMemoCache:Om,useCacheRefresh:function(){return jt().memoizedState=vI.bind(null,le)},useEffectEvent:function(e){var t=jt(),a={impl:e};return t.memoizedState=a,function(){if((ve&2)!==0)throw Error(A(440));return a.impl.apply(void 0,arguments)}}},_m={readContext:Mt,use:rc,useCallback:hv,useContext:Mt,useEffect:Pm,useImperativeHandle:pv,useInsertionEffect:dv,useLayoutEffect:fv,useMemo:gv,useReducer:fi,useRef:iv,useState:function(){return fi(Lo)},useDebugValue:Nm,useDeferredValue:function(e,t){var a=at();return kv(a,Re.memoizedState,e,t)},useTransition:function(){var e=fi(Lo)[0],t=at().memoizedState;return[typeof e=="boolean"?e:Us(e),t]},useSyncExternalStore:Jy,useId:xv,useHostTransitionStatus:qm,useFormState:sk,useActionState:sk,useOptimistic:function(e,t){var a=at();return rv(a,Re,e,t)},useMemoCache:Om,useCacheRefresh:Sv};_m.useEffectEvent=cv;var Rv={readContext:Mt,use:rc,useCallback:hv,useContext:Mt,useEffect:Pm,useImperativeHandle:pv,useInsertionEffect:dv,useLayoutEffect:fv,useMemo:gv,useReducer:Xd,useRef:iv,useState:function(){return Xd(Lo)},useDebugValue:Nm,useDeferredValue:function(e,t){var a=at();return Re===null?Um(a,e,t):kv(a,Re.memoizedState,e,t)},useTransition:function(){var e=Xd(Lo)[0],t=at().memoizedState;return[typeof e=="boolean"?e:Us(e),t]},useSyncExternalStore:Jy,useId:xv,useHostTransitionStatus:qm,useFormState:uk,useActionState:uk,useOptimistic:function(e,t){var a=at();return Re!==null?rv(a,Re,e,t):(a.baseState=e,[e,a.queue.dispatch])},useMemoCache:Om,useCacheRefresh:Sv};Rv.useEffectEvent=cv;function Qd(e,t,a,o){t=e.memoizedState,a=a(o,t),a=a==null?t:Ue({},t,a),e.memoizedState=a,e.lanes===0&&(e.updateQueue.baseState=a)}var _f={enqueueSetState:function(e,t,a){e=e._reactInternals;var o=ha(),r=Qo(o);r.payload=t,a!=null&&(r.callback=a),t=Wo(e,r,o),t!==null&&(ea(t,e,o),ss(t,e,o))},enqueueReplaceState:function(e,t,a){e=e._reactInternals;var o=ha(),r=Qo(o);r.tag=1,r.payload=t,a!=null&&(r.callback=a),t=Wo(e,r,o),t!==null&&(ea(t,e,o),ss(t,e,o))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var a=ha(),o=Qo(a);o.tag=2,t!=null&&(o.callback=t),t=Wo(e,o,a),t!==null&&(ea(t,e,a),ss(t,e,a))}};function ck(e,t,a,o,r,l,n){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(o,l,n):t.prototype&&t.prototype.isPureReactComponent?!vs(a,o)||!vs(r,l):!0}function dk(e,t,a,o){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(a,o),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(a,o),t.state!==e&&_f.enqueueReplaceState(t,t.state,null)}function _r(e,t){var a=t;if("ref"in t){a={};for(var o in t)o!=="ref"&&(a[o]=t[o])}if(e=e.defaultProps){a===t&&(a=Ue({},a));for(var r in e)a[r]===void 0&&(a[r]=e[r])}return a}function Av(e){wi(e)}function Tv(e){console.error(e)}function Ev(e){wi(e)}function Pi(e,t){try{var a=e.onUncaughtError;a(t.value,{componentStack:t.stack})}catch(o){setTimeout(function(){throw o})}}function fk(e,t,a){try{var o=e.onCaughtError;o(a.value,{componentStack:a.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(r){setTimeout(function(){throw r})}}function Hf(e,t,a){return a=Qo(a),a.tag=3,a.payload={element:null},a.callback=function(){Pi(e,t)},a}function Dv(e){return e=Qo(e),e.tag=3,e}function Mv(e,t,a,o){var r=a.type.getDerivedStateFromError;if(typeof r=="function"){var l=o.value;e.payload=function(){return r(l)},e.callback=function(){fk(t,a,o)}}var n=a.stateNode;n!==null&&typeof n.componentDidCatch=="function"&&(e.callback=function(){fk(t,a,o),typeof r!="function"&&(Yo===null?Yo=new Set([this]):Yo.add(this));var s=o.stack;this.componentDidCatch(o.value,{componentStack:s!==null?s:""})})}function xI(e,t,a,o,r){if(a.flags|=32768,o!==null&&typeof o=="object"&&typeof o.then=="function"){if(t=a.alternate,t!==null&&rn(t,a,r,!0),a=ka.current,a!==null){switch(a.tag){case 31:case 13:return Aa===null?_i():a.alternate===null&&Ye===0&&(Ye=3),a.flags&=-257,a.flags|=65536,a.lanes=r,o===Ei?a.flags|=16384:(t=a.updateQueue,t===null?a.updateQueue=new Set([o]):t.add(o),rf(e,o,r)),!1;case 22:return a.flags|=65536,o===Ei?a.flags|=16384:(t=a.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([o])},a.updateQueue=t):(a=t.retryQueue,a===null?t.retryQueue=new Set([o]):a.add(o)),rf(e,o,r)),!1}throw Error(A(435,a.tag))}return rf(e,o,r),_i(),!1}if(pe)return t=ka.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=r,o!==Af&&(e=Error(A(422),{cause:o}),xs(wa(e,a)))):(o!==Af&&(t=Error(A(423),{cause:o}),xs(wa(t,a))),e=e.current.alternate,e.flags|=65536,r&=-r,e.lanes|=r,o=wa(o,a),r=Hf(e.stateNode,o,r),jd(e,r),Ye!==4&&(Ye=2)),!1;var l=Error(A(520),{cause:o});if(l=wa(l,a),ms===null?ms=[l]:ms.push(l),Ye!==4&&(Ye=2),t===null)return!0;o=wa(o,a),a=t;do{switch(a.tag){case 3:return a.flags|=65536,e=r&-r,a.lanes|=e,e=Hf(a.stateNode,o,e),jd(a,e),!1;case 1:if(t=a.type,l=a.stateNode,(a.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||l!==null&&typeof l.componentDidCatch=="function"&&(Yo===null||!Yo.has(l))))return a.flags|=65536,r&=-r,a.lanes|=r,r=Dv(r),Mv(r,e,a,o),jd(a,r),!1}a=a.return}while(a!==null);return!1}var Hm=Error(A(461)),ct=!1;function Tt(e,t,a,o){t.child=e===null?Xy(t,null,a,o):qr(t,e.child,a,o)}function mk(e,t,a,o,r){a=a.render;var l=t.ref;if("ref"in o){var n={};for(var s in o)s!=="ref"&&(n[s]=o[s])}else n=o;return Ur(t),o=Tm(e,t,a,n,l,r),s=Em(),e!==null&&!ct?(Dm(e,t,r),Co(e,t,r)):(pe&&s&&xm(t),t.flags|=1,Tt(e,t,o,r),t.child)}function pk(e,t,a,o,r){if(e===null){var l=a.type;return typeof l=="function"&&!bm(l)&&l.defaultProps===void 0&&a.compare===null?(t.tag=15,t.type=l,Ov(e,t,l,o,r)):(e=ci(a.type,null,o,t,t.mode,r),e.ref=t.ref,e.return=t,t.child=e)}if(l=e.child,!Fm(e,r)){var n=l.memoizedProps;if(a=a.compare,a=a!==null?a:vs,a(n,o)&&e.ref===t.ref)return Co(e,t,r)}return t.flags|=1,e=yo(l,o),e.ref=t.ref,e.return=t,t.child=e}function Ov(e,t,a,o,r){if(e!==null){var l=e.memoizedProps;if(vs(l,o)&&e.ref===t.ref)if(ct=!1,t.pendingProps=o=l,Fm(e,r))(e.flags&131072)!==0&&(ct=!0);else return t.lanes=e.lanes,Co(e,t,r)}return Ff(e,t,a,o,r)}function Bv(e,t,a,o){var r=o.children,l=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),o.mode==="hidden"){if((t.flags&128)!==0){if(l=l!==null?l.baseLanes|a:a,e!==null){for(o=t.child=e.child,r=0;o!==null;)r=r|o.lanes|o.childLanes,o=o.sibling;o=r&~l}else o=0,t.child=null;return hk(e,t,l,a,o)}if((a&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&di(t,l!==null?l.cachePool:null),l!==null?ok(t,l):Pf(),Yy(t);else return o=t.lanes=536870912,hk(e,t,l!==null?l.baseLanes|a:a,a,o)}else l!==null?(di(t,l.cachePool),ok(t,l),qo(t),t.memoizedState=null):(e!==null&&di(t,null),Pf(),qo(t));return Tt(e,t,r,a),t.child}function ts(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function hk(e,t,a,o,r){var l=Cm();return l=l===null?null:{parent:it._currentValue,pool:l},t.memoizedState={baseLanes:a,cachePool:l},e!==null&&di(t,null),Pf(),Yy(t),e!==null&&rn(e,t,o,!0),t.childLanes=r,null}function pi(e,t){return t=Ni({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function gk(e,t,a){return qr(t,e.child,null,a),e=pi(t,t.pendingProps),e.flags|=2,ia(t),t.memoizedState=null,e}function SI(e,t,a){var o=t.pendingProps,r=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(pe){if(o.mode==="hidden")return e=pi(t,o),t.lanes=536870912,ts(null,e);if(Nf(t),(e=Ne)?(e=wb(e,Ra),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:er!==null?{id:Ya,overflow:Ka}:null,retryLane:536870912,hydrationErrors:null},a=zy(e),a.return=t,t.child=a,Dt=t,Ne=null)):e=null,e===null)throw tr(t);return t.lanes=536870912,null}return pi(t,o)}var l=e.memoizedState;if(l!==null){var n=l.dehydrated;if(Nf(t),r)if(t.flags&256)t.flags&=-257,t=gk(e,t,a);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(A(558));else if(ct||rn(e,t,a,!1),r=(a&e.childLanes)!==0,ct||r){if(o=Ee,o!==null&&(n=dy(o,a),n!==0&&n!==l.retryLane))throw l.retryLane=n,Vr(e,n),ea(o,e,n),Hm;_i(),t=gk(e,t,a)}else e=l.treeContext,Ne=Ta(n.nextSibling),Dt=t,pe=!0,Xo=null,Ra=!1,e!==null&&Hy(t,e),t=pi(t,o),t.flags|=4096;return t}return e=yo(e.child,{mode:o.mode,children:o.children}),e.ref=t.ref,t.child=e,e.return=t,e}function hi(e,t){var a=t.ref;if(a===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof a!="function"&&typeof a!="object")throw Error(A(284));(e===null||e.ref!==a)&&(t.flags|=4194816)}}function Ff(e,t,a,o,r){return Ur(t),a=Tm(e,t,a,o,void 0,r),o=Em(),e!==null&&!ct?(Dm(e,t,r),Co(e,t,r)):(pe&&o&&xm(t),t.flags|=1,Tt(e,t,a,r),t.child)}function kk(e,t,a,o,r,l){return Ur(t),t.updateQueue=null,a=Zy(t,o,a,r),Ky(e),o=Em(),e!==null&&!ct?(Dm(e,t,l),Co(e,t,l)):(pe&&o&&xm(t),t.flags|=1,Tt(e,t,a,l),t.child)}function yk(e,t,a,o,r){if(Ur(t),t.stateNode===null){var l=Bl,n=a.contextType;typeof n=="object"&&n!==null&&(l=Mt(n)),l=new a(o,l),t.memoizedState=l.state!==null&&l.state!==void 0?l.state:null,l.updater=_f,t.stateNode=l,l._reactInternals=t,l=t.stateNode,l.props=o,l.state=t.memoizedState,l.refs={},wm(t),n=a.contextType,l.context=typeof n=="object"&&n!==null?Mt(n):Bl,l.state=t.memoizedState,n=a.getDerivedStateFromProps,typeof n=="function"&&(Qd(t,a,n,o),l.state=t.memoizedState),typeof a.getDerivedStateFromProps=="function"||typeof l.getSnapshotBeforeUpdate=="function"||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(n=l.state,typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount(),n!==l.state&&_f.enqueueReplaceState(l,l.state,null),is(t,o,l,r),us(),l.state=t.memoizedState),typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!0}else if(e===null){l=t.stateNode;var s=t.memoizedProps,u=_r(a,s);l.props=u;var i=l.context,d=a.contextType;n=Bl,typeof d=="object"&&d!==null&&(n=Mt(d));var p=a.getDerivedStateFromProps;d=typeof p=="function"||typeof l.getSnapshotBeforeUpdate=="function",s=t.pendingProps!==s,d||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(s||i!==n)&&dk(t,l,o,n),Po=!1;var f=t.memoizedState;l.state=f,is(t,o,l,r),us(),i=t.memoizedState,s||f!==i||Po?(typeof p=="function"&&(Qd(t,a,p,o),i=t.memoizedState),(u=Po||ck(t,a,u,o,f,i,n))?(d||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount()),typeof l.componentDidMount=="function"&&(t.flags|=4194308)):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=o,t.memoizedState=i),l.props=o,l.state=i,l.context=n,o=u):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!1)}else{l=t.stateNode,Of(e,t),n=t.memoizedProps,d=_r(a,n),l.props=d,p=t.pendingProps,f=l.context,i=a.contextType,u=Bl,typeof i=="object"&&i!==null&&(u=Mt(i)),s=a.getDerivedStateFromProps,(i=typeof s=="function"||typeof l.getSnapshotBeforeUpdate=="function")||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(n!==p||f!==u)&&dk(t,l,o,u),Po=!1,f=t.memoizedState,l.state=f,is(t,o,l,r),us();var g=t.memoizedState;n!==p||f!==g||Po||e!==null&&e.dependencies!==null&&Ti(e.dependencies)?(typeof s=="function"&&(Qd(t,a,s,o),g=t.memoizedState),(d=Po||ck(t,a,d,o,f,g,u)||e!==null&&e.dependencies!==null&&Ti(e.dependencies))?(i||typeof l.UNSAFE_componentWillUpdate!="function"&&typeof l.componentWillUpdate!="function"||(typeof l.componentWillUpdate=="function"&&l.componentWillUpdate(o,g,u),typeof l.UNSAFE_componentWillUpdate=="function"&&l.UNSAFE_componentWillUpdate(o,g,u)),typeof l.componentDidUpdate=="function"&&(t.flags|=4),typeof l.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=1024),t.memoizedProps=o,t.memoizedState=g),l.props=o,l.state=g,l.context=u,o=d):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=1024),o=!1)}return l=o,hi(e,t),o=(t.flags&128)!==0,l||o?(l=t.stateNode,a=o&&typeof a.getDerivedStateFromError!="function"?null:l.render(),t.flags|=1,e!==null&&o?(t.child=qr(t,e.child,null,r),t.child=qr(t,null,a,r)):Tt(e,t,a,r),t.memoizedState=l.state,e=t.child):e=Co(e,t,r),e}function vk(e,t,a,o){return Nr(),t.flags|=256,Tt(e,t,a,o),t.child}var Wd={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Yd(e){return{baseLanes:e,cachePool:Gy()}}function Kd(e,t,a){return e=e!==null?e.childLanes&~a:0,t&&(e|=da),e}function Pv(e,t,a){var o=t.pendingProps,r=!1,l=(t.flags&128)!==0,n;if((n=l)||(n=e!==null&&e.memoizedState===null?!1:(tt.current&2)!==0),n&&(r=!0,t.flags&=-129),n=(t.flags&32)!==0,t.flags&=-33,e===null){if(pe){if(r?Uo(t):qo(t),(e=Ne)?(e=wb(e,Ra),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:er!==null?{id:Ya,overflow:Ka}:null,retryLane:536870912,hydrationErrors:null},a=zy(e),a.return=t,t.child=a,Dt=t,Ne=null)):e=null,e===null)throw tr(t);return am(e)?t.lanes=32:t.lanes=536870912,null}var s=o.children;return o=o.fallback,r?(qo(t),r=t.mode,s=Ni({mode:"hidden",children:s},r),o=Mr(o,r,a,null),s.return=t,o.return=t,s.sibling=o,t.child=s,o=t.child,o.memoizedState=Yd(a),o.childLanes=Kd(e,n,a),t.memoizedState=Wd,ts(null,o)):(Uo(t),Gf(t,s))}var u=e.memoizedState;if(u!==null&&(s=u.dehydrated,s!==null)){if(l)t.flags&256?(Uo(t),t.flags&=-257,t=Zd(e,t,a)):t.memoizedState!==null?(qo(t),t.child=e.child,t.flags|=128,t=null):(qo(t),s=o.fallback,r=t.mode,o=Ni({mode:"visible",children:o.children},r),s=Mr(s,r,a,null),s.flags|=2,o.return=t,s.return=t,o.sibling=s,t.child=o,qr(t,e.child,null,a),o=t.child,o.memoizedState=Yd(a),o.childLanes=Kd(e,n,a),t.memoizedState=Wd,t=ts(null,o));else if(Uo(t),am(s)){if(n=s.nextSibling&&s.nextSibling.dataset,n)var i=n.dgst;n=i,o=Error(A(419)),o.stack="",o.digest=n,xs({value:o,source:null,stack:null}),t=Zd(e,t,a)}else if(ct||rn(e,t,a,!1),n=(a&e.childLanes)!==0,ct||n){if(n=Ee,n!==null&&(o=dy(n,a),o!==0&&o!==u.retryLane))throw u.retryLane=o,Vr(e,o),ea(n,e,o),Hm;tm(s)||_i(),t=Zd(e,t,a)}else tm(s)?(t.flags|=192,t.child=e.child,t=null):(e=u.treeContext,Ne=Ta(s.nextSibling),Dt=t,pe=!0,Xo=null,Ra=!1,e!==null&&Hy(t,e),t=Gf(t,o.children),t.flags|=4096);return t}return r?(qo(t),s=o.fallback,r=t.mode,u=e.child,i=u.sibling,o=yo(u,{mode:"hidden",children:o.children}),o.subtreeFlags=u.subtreeFlags&65011712,i!==null?s=yo(i,s):(s=Mr(s,r,a,null),s.flags|=2),s.return=t,o.return=t,o.sibling=s,t.child=o,ts(null,o),o=t.child,s=e.child.memoizedState,s===null?s=Yd(a):(r=s.cachePool,r!==null?(u=it._currentValue,r=r.parent!==u?{parent:u,pool:u}:r):r=Gy(),s={baseLanes:s.baseLanes|a,cachePool:r}),o.memoizedState=s,o.childLanes=Kd(e,n,a),t.memoizedState=Wd,ts(e.child,o)):(Uo(t),a=e.child,e=a.sibling,a=yo(a,{mode:"visible",children:o.children}),a.return=t,a.sibling=null,e!==null&&(n=t.deletions,n===null?(t.deletions=[e],t.flags|=16):n.push(e)),t.child=a,t.memoizedState=null,a)}function Gf(e,t){return t=Ni({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function Ni(e,t){return e=ca(22,e,null,t),e.lanes=0,e}function Zd(e,t,a){return qr(t,e.child,null,a),e=Gf(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function bk(e,t,a){e.lanes|=t;var o=e.alternate;o!==null&&(o.lanes|=t),Ef(e.return,t,a)}function Jd(e,t,a,o,r,l){var n=e.memoizedState;n===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:o,tail:a,tailMode:r,treeForkCount:l}:(n.isBackwards=t,n.rendering=null,n.renderingStartTime=0,n.last=o,n.tail=a,n.tailMode=r,n.treeForkCount=l)}function Nv(e,t,a){var o=t.pendingProps,r=o.revealOrder,l=o.tail;o=o.children;var n=tt.current,s=(n&2)!==0;if(s?(n=n&1|2,t.flags|=128):n&=1,De(tt,n),Tt(e,t,o,a),o=pe?bs:0,!s&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&bk(e,a,t);else if(e.tag===19)bk(e,a,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(r){case"forwards":for(a=t.child,r=null;a!==null;)e=a.alternate,e!==null&&Mi(e)===null&&(r=a),a=a.sibling;a=r,a===null?(r=t.child,t.child=null):(r=a.sibling,a.sibling=null),Jd(t,!1,r,a,l,o);break;case"backwards":case"unstable_legacy-backwards":for(a=null,r=t.child,t.child=null;r!==null;){if(e=r.alternate,e!==null&&Mi(e)===null){t.child=r;break}e=r.sibling,r.sibling=a,a=r,r=e}Jd(t,!0,a,null,l,o);break;case"together":Jd(t,!1,null,null,void 0,o);break;default:t.memoizedState=null}return t.child}function Co(e,t,a){if(e!==null&&(t.dependencies=e.dependencies),or|=t.lanes,(a&t.childLanes)===0)if(e!==null){if(rn(e,t,a,!1),(a&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(A(153));if(t.child!==null){for(e=t.child,a=yo(e,e.pendingProps),t.child=a,a.return=t;e.sibling!==null;)e=e.sibling,a=a.sibling=yo(e,e.pendingProps),a.return=t;a.sibling=null}return t.child}function Fm(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&Ti(e)))}function LI(e,t,a){switch(t.tag){case 3:Si(t,t.stateNode.containerInfo),No(t,it,e.memoizedState.cache),Nr();break;case 27:case 5:kf(t);break;case 4:Si(t,t.stateNode.containerInfo);break;case 10:No(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,Nf(t),null;break;case 13:var o=t.memoizedState;if(o!==null)return o.dehydrated!==null?(Uo(t),t.flags|=128,null):(a&t.child.childLanes)!==0?Pv(e,t,a):(Uo(t),e=Co(e,t,a),e!==null?e.sibling:null);Uo(t);break;case 19:var r=(e.flags&128)!==0;if(o=(a&t.childLanes)!==0,o||(rn(e,t,a,!1),o=(a&t.childLanes)!==0),r){if(o)return Nv(e,t,a);t.flags|=128}if(r=t.memoizedState,r!==null&&(r.rendering=null,r.tail=null,r.lastEffect=null),De(tt,tt.current),o)break;return null;case 22:return t.lanes=0,Bv(e,t,a,t.pendingProps);case 24:No(t,it,e.memoizedState.cache)}return Co(e,t,a)}function Uv(e,t,a){if(e!==null)if(e.memoizedProps!==t.pendingProps)ct=!0;else{if(!Fm(e,a)&&(t.flags&128)===0)return ct=!1,LI(e,t,a);ct=(e.flags&131072)!==0}else ct=!1,pe&&(t.flags&1048576)!==0&&_y(t,bs,t.index);switch(t.lanes=0,t.tag){case 16:e:{var o=t.pendingProps;if(e=Tr(t.elementType),t.type=e,typeof e=="function")bm(e)?(o=_r(e,o),t.tag=1,t=yk(null,t,e,o,a)):(t.tag=0,t=Ff(null,t,e,o,a));else{if(e!=null){var r=e.$$typeof;if(r===nm){t.tag=11,t=mk(null,t,e,o,a);break e}else if(r===sm){t.tag=14,t=pk(null,t,e,o,a);break e}}throw t=hf(e)||e,Error(A(306,t,""))}}return t;case 0:return Ff(e,t,t.type,t.pendingProps,a);case 1:return o=t.type,r=_r(o,t.pendingProps),yk(e,t,o,r,a);case 3:e:{if(Si(t,t.stateNode.containerInfo),e===null)throw Error(A(387));o=t.pendingProps;var l=t.memoizedState;r=l.element,Of(e,t),is(t,o,null,a);var n=t.memoizedState;if(o=n.cache,No(t,it,o),o!==l.cache&&Df(t,[it],a,!0),us(),o=n.element,l.isDehydrated)if(l={element:o,isDehydrated:!1,cache:n.cache},t.updateQueue.baseState=l,t.memoizedState=l,t.flags&256){t=vk(e,t,o,a);break e}else if(o!==r){r=wa(Error(A(424)),t),xs(r),t=vk(e,t,o,a);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(Ne=Ta(e.firstChild),Dt=t,pe=!0,Xo=null,Ra=!0,a=Xy(t,null,o,a),t.child=a;a;)a.flags=a.flags&-3|4096,a=a.sibling}else{if(Nr(),o===r){t=Co(e,t,a);break e}Tt(e,t,o,a)}t=t.child}return t;case 26:return hi(e,t),e===null?(a=Fk(t.type,null,t.pendingProps,null))?t.memoizedState=a:pe||(a=t.type,e=t.pendingProps,o=Vi(jo.current).createElement(a),o[Et]=t,o[ta]=e,Ot(o,a,e),Ct(o),t.stateNode=o):t.memoizedState=Fk(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return kf(t),e===null&&pe&&(o=t.stateNode=Rb(t.type,t.pendingProps,jo.current),Dt=t,Ra=!0,r=Ne,lr(t.type)?(om=r,Ne=Ta(o.firstChild)):Ne=r),Tt(e,t,t.pendingProps.children,a),hi(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&pe&&((r=o=Ne)&&(o=ZI(o,t.type,t.pendingProps,Ra),o!==null?(t.stateNode=o,Dt=t,Ne=Ta(o.firstChild),Ra=!1,r=!0):r=!1),r||tr(t)),kf(t),r=t.type,l=t.pendingProps,n=e!==null?e.memoizedProps:null,o=l.children,$f(r,l)?o=null:n!==null&&$f(r,n)&&(t.flags|=32),t.memoizedState!==null&&(r=Tm(e,t,pI,null,null,a),Rs._currentValue=r),hi(e,t),Tt(e,t,o,a),t.child;case 6:return e===null&&pe&&((e=a=Ne)&&(a=JI(a,t.pendingProps,Ra),a!==null?(t.stateNode=a,Dt=t,Ne=null,e=!0):e=!1),e||tr(t)),null;case 13:return Pv(e,t,a);case 4:return Si(t,t.stateNode.containerInfo),o=t.pendingProps,e===null?t.child=qr(t,null,o,a):Tt(e,t,o,a),t.child;case 11:return mk(e,t,t.type,t.pendingProps,a);case 7:return Tt(e,t,t.pendingProps,a),t.child;case 8:return Tt(e,t,t.pendingProps.children,a),t.child;case 12:return Tt(e,t,t.pendingProps.children,a),t.child;case 10:return o=t.pendingProps,No(t,t.type,o.value),Tt(e,t,o.children,a),t.child;case 9:return r=t.type._context,o=t.pendingProps.children,Ur(t),r=Mt(r),o=o(r),t.flags|=1,Tt(e,t,o,a),t.child;case 14:return pk(e,t,t.type,t.pendingProps,a);case 15:return Ov(e,t,t.type,t.pendingProps,a);case 19:return Nv(e,t,a);case 31:return SI(e,t,a);case 22:return Bv(e,t,a,t.pendingProps);case 24:return Ur(t),o=Mt(it),e===null?(r=Cm(),r===null&&(r=Ee,l=Lm(),r.pooledCache=l,l.refCount++,l!==null&&(r.pooledCacheLanes|=a),r=l),t.memoizedState={parent:o,cache:r},wm(t),No(t,it,r)):((e.lanes&a)!==0&&(Of(e,t),is(t,null,null,a),us()),r=e.memoizedState,l=t.memoizedState,r.parent!==o?(r={parent:o,cache:o},t.memoizedState=r,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=r),No(t,it,o)):(o=l.cache,No(t,it,o),o!==r.cache&&Df(t,[it],a,!0))),Tt(e,t,t.pendingProps.children,a),t.child;case 29:throw t.pendingProps}throw Error(A(156,t.tag))}function uo(e){e.flags|=4}function $d(e,t,a,o,r){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(r&335544128)===r)if(e.stateNode.complete)e.flags|=8192;else if(sb())e.flags|=8192;else throw Br=Ei,Im}else e.flags&=-16777217}function xk(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!Eb(t))if(sb())e.flags|=8192;else throw Br=Ei,Im}function $u(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?uy():536870912,e.lanes|=t,Zl|=t)}function Wn(e,t){if(!pe)switch(e.tailMode){case"hidden":t=e.tail;for(var a=null;t!==null;)t.alternate!==null&&(a=t),t=t.sibling;a===null?e.tail=null:a.sibling=null;break;case"collapsed":a=e.tail;for(var o=null;a!==null;)a.alternate!==null&&(o=a),a=a.sibling;o===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:o.sibling=null}}function Pe(e){var t=e.alternate!==null&&e.alternate.child===e.child,a=0,o=0;if(t)for(var r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags&65011712,o|=r.flags&65011712,r.return=e,r=r.sibling;else for(r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags,o|=r.flags,r.return=e,r=r.sibling;return e.subtreeFlags|=o,e.childLanes=a,t}function CI(e,t,a){var o=t.pendingProps;switch(Sm(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return Pe(t),null;case 1:return Pe(t),null;case 3:return a=t.stateNode,o=null,e!==null&&(o=e.memoizedState.cache),t.memoizedState.cache!==o&&(t.flags|=2048),vo(it),jl(),a.pendingContext&&(a.context=a.pendingContext,a.pendingContext=null),(e===null||e.child===null)&&(Sl(t)?uo(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,Vd())),Pe(t),null;case 26:var r=t.type,l=t.memoizedState;return e===null?(uo(t),l!==null?(Pe(t),xk(t,l)):(Pe(t),$d(t,r,null,o,a))):l?l!==e.memoizedState?(uo(t),Pe(t),xk(t,l)):(Pe(t),t.flags&=-16777217):(e=e.memoizedProps,e!==o&&uo(t),Pe(t),$d(t,r,e,o,a)),null;case 27:if(Li(t),a=jo.current,r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&uo(t);else{if(!o){if(t.stateNode===null)throw Error(A(166));return Pe(t),null}e=Ja.current,Sl(t)?Kg(t,e):(e=Rb(r,o,a),t.stateNode=e,uo(t))}return Pe(t),null;case 5:if(Li(t),r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&uo(t);else{if(!o){if(t.stateNode===null)throw Error(A(166));return Pe(t),null}if(l=Ja.current,Sl(t))Kg(t,l);else{var n=Vi(jo.current);switch(l){case 1:l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case 2:l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;default:switch(r){case"svg":l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case"math":l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;case"script":l=n.createElement("div"),l.innerHTML="<script><\/script>",l=l.removeChild(l.firstChild);break;case"select":l=typeof o.is=="string"?n.createElement("select",{is:o.is}):n.createElement("select"),o.multiple?l.multiple=!0:o.size&&(l.size=o.size);break;default:l=typeof o.is=="string"?n.createElement(r,{is:o.is}):n.createElement(r)}}l[Et]=t,l[ta]=o;e:for(n=t.child;n!==null;){if(n.tag===5||n.tag===6)l.appendChild(n.stateNode);else if(n.tag!==4&&n.tag!==27&&n.child!==null){n.child.return=n,n=n.child;continue}if(n===t)break e;for(;n.sibling===null;){if(n.return===null||n.return===t)break e;n=n.return}n.sibling.return=n.return,n=n.sibling}t.stateNode=l;e:switch(Ot(l,r,o),r){case"button":case"input":case"select":case"textarea":o=!!o.autoFocus;break e;case"img":o=!0;break e;default:o=!1}o&&uo(t)}}return Pe(t),$d(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,a),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==o&&uo(t);else{if(typeof o!="string"&&t.stateNode===null)throw Error(A(166));if(e=jo.current,Sl(t)){if(e=t.stateNode,a=t.memoizedProps,o=null,r=Dt,r!==null)switch(r.tag){case 27:case 5:o=r.memoizedProps}e[Et]=t,e=!!(e.nodeValue===a||o!==null&&o.suppressHydrationWarning===!0||Lb(e.nodeValue,a)),e||tr(t,!0)}else e=Vi(e).createTextNode(o),e[Et]=t,t.stateNode=e}return Pe(t),null;case 31:if(a=t.memoizedState,e===null||e.memoizedState!==null){if(o=Sl(t),a!==null){if(e===null){if(!o)throw Error(A(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(A(557));e[Et]=t}else Nr(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Pe(t),e=!1}else a=Vd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=a),e=!0;if(!e)return t.flags&256?(ia(t),t):(ia(t),null);if((t.flags&128)!==0)throw Error(A(558))}return Pe(t),null;case 13:if(o=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(r=Sl(t),o!==null&&o.dehydrated!==null){if(e===null){if(!r)throw Error(A(318));if(r=t.memoizedState,r=r!==null?r.dehydrated:null,!r)throw Error(A(317));r[Et]=t}else Nr(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Pe(t),r=!1}else r=Vd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=r),r=!0;if(!r)return t.flags&256?(ia(t),t):(ia(t),null)}return ia(t),(t.flags&128)!==0?(t.lanes=a,t):(a=o!==null,e=e!==null&&e.memoizedState!==null,a&&(o=t.child,r=null,o.alternate!==null&&o.alternate.memoizedState!==null&&o.alternate.memoizedState.cachePool!==null&&(r=o.alternate.memoizedState.cachePool.pool),l=null,o.memoizedState!==null&&o.memoizedState.cachePool!==null&&(l=o.memoizedState.cachePool.pool),l!==r&&(o.flags|=2048)),a!==e&&a&&(t.child.flags|=8192),$u(t,t.updateQueue),Pe(t),null);case 4:return jl(),e===null&&Ym(t.stateNode.containerInfo),Pe(t),null;case 10:return vo(t.type),Pe(t),null;case 19:if(It(tt),o=t.memoizedState,o===null)return Pe(t),null;if(r=(t.flags&128)!==0,l=o.rendering,l===null)if(r)Wn(o,!1);else{if(Ye!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(l=Mi(e),l!==null){for(t.flags|=128,Wn(o,!1),e=l.updateQueue,t.updateQueue=e,$u(t,e),t.subtreeFlags=0,e=a,a=t.child;a!==null;)qy(a,e),a=a.sibling;return De(tt,tt.current&1|2),pe&&mo(t,o.treeForkCount),t.child}e=e.sibling}o.tail!==null&&fa()>qi&&(t.flags|=128,r=!0,Wn(o,!1),t.lanes=4194304)}else{if(!r)if(e=Mi(l),e!==null){if(t.flags|=128,r=!0,e=e.updateQueue,t.updateQueue=e,$u(t,e),Wn(o,!0),o.tail===null&&o.tailMode==="hidden"&&!l.alternate&&!pe)return Pe(t),null}else 2*fa()-o.renderingStartTime>qi&&a!==536870912&&(t.flags|=128,r=!0,Wn(o,!1),t.lanes=4194304);o.isBackwards?(l.sibling=t.child,t.child=l):(e=o.last,e!==null?e.sibling=l:t.child=l,o.last=l)}return o.tail!==null?(e=o.tail,o.rendering=e,o.tail=e.sibling,o.renderingStartTime=fa(),e.sibling=null,a=tt.current,De(tt,r?a&1|2:a&1),pe&&mo(t,o.treeForkCount),e):(Pe(t),null);case 22:case 23:return ia(t),Rm(),o=t.memoizedState!==null,e!==null?e.memoizedState!==null!==o&&(t.flags|=8192):o&&(t.flags|=8192),o?(a&536870912)!==0&&(t.flags&128)===0&&(Pe(t),t.subtreeFlags&6&&(t.flags|=8192)):Pe(t),a=t.updateQueue,a!==null&&$u(t,a.retryQueue),a=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),o=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(o=t.memoizedState.cachePool.pool),o!==a&&(t.flags|=2048),e!==null&&It(Or),null;case 24:return a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),vo(it),Pe(t),null;case 25:return null;case 30:return null}throw Error(A(156,t.tag))}function II(e,t){switch(Sm(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return vo(it),jl(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return Li(t),null;case 31:if(t.memoizedState!==null){if(ia(t),t.alternate===null)throw Error(A(340));Nr()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(ia(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(A(340));Nr()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return It(tt),null;case 4:return jl(),null;case 10:return vo(t.type),null;case 22:case 23:return ia(t),Rm(),e!==null&&It(Or),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return vo(it),null;case 25:return null;default:return null}}function qv(e,t){switch(Sm(t),t.tag){case 3:vo(it),jl();break;case 26:case 27:case 5:Li(t);break;case 4:jl();break;case 31:t.memoizedState!==null&&ia(t);break;case 13:ia(t);break;case 19:It(tt);break;case 10:vo(t.type);break;case 22:case 23:ia(t),Rm(),e!==null&&It(Or);break;case 24:vo(it)}}function qs(e,t){try{var a=t.updateQueue,o=a!==null?a.lastEffect:null;if(o!==null){var r=o.next;a=r;do{if((a.tag&e)===e){o=void 0;var l=a.create,n=a.inst;o=l(),n.destroy=o}a=a.next}while(a!==r)}}catch(s){Ce(t,t.return,s)}}function ar(e,t,a){try{var o=t.updateQueue,r=o!==null?o.lastEffect:null;if(r!==null){var l=r.next;o=l;do{if((o.tag&e)===e){var n=o.inst,s=n.destroy;if(s!==void 0){n.destroy=void 0,r=t;var u=a,i=s;try{i()}catch(d){Ce(r,u,d)}}}o=o.next}while(o!==l)}}catch(d){Ce(t,t.return,d)}}function zv(e){var t=e.updateQueue;if(t!==null){var a=e.stateNode;try{Wy(t,a)}catch(o){Ce(e,e.return,o)}}}function _v(e,t,a){a.props=_r(e.type,e.memoizedProps),a.state=e.memoizedState;try{a.componentWillUnmount()}catch(o){Ce(e,t,o)}}function ds(e,t){try{var a=e.ref;if(a!==null){switch(e.tag){case 26:case 27:case 5:var o=e.stateNode;break;case 30:o=e.stateNode;break;default:o=e.stateNode}typeof a=="function"?e.refCleanup=a(o):a.current=o}}catch(r){Ce(e,t,r)}}function Za(e,t){var a=e.ref,o=e.refCleanup;if(a!==null)if(typeof o=="function")try{o()}catch(r){Ce(e,t,r)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof a=="function")try{a(null)}catch(r){Ce(e,t,r)}else a.current=null}function Hv(e){var t=e.type,a=e.memoizedProps,o=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":a.autoFocus&&o.focus();break e;case"img":a.src?o.src=a.src:a.srcSet&&(o.srcset=a.srcSet)}}catch(r){Ce(e,e.return,r)}}function ef(e,t,a){try{var o=e.stateNode;jI(o,e.type,a,t),o[ta]=t}catch(r){Ce(e,e.return,r)}}function Fv(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&lr(e.type)||e.tag===4}function tf(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||Fv(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&lr(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function Vf(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?(a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a).insertBefore(e,t):(t=a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a,t.appendChild(e),a=a._reactRootContainer,a!=null||t.onclick!==null||(t.onclick=go));else if(o!==4&&(o===27&&lr(e.type)&&(a=e.stateNode,t=null),e=e.child,e!==null))for(Vf(e,t,a),e=e.sibling;e!==null;)Vf(e,t,a),e=e.sibling}function Ui(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?a.insertBefore(e,t):a.appendChild(e);else if(o!==4&&(o===27&&lr(e.type)&&(a=e.stateNode),e=e.child,e!==null))for(Ui(e,t,a),e=e.sibling;e!==null;)Ui(e,t,a),e=e.sibling}function Gv(e){var t=e.stateNode,a=e.memoizedProps;try{for(var o=e.type,r=t.attributes;r.length;)t.removeAttributeNode(r[0]);Ot(t,o,a),t[Et]=e,t[ta]=a}catch(l){Ce(e,e.return,l)}}var po=!1,ut=!1,af=!1,Sk=typeof WeakSet=="function"?WeakSet:Set,Lt=null;function wI(e,t){if(e=e.containerInfo,Zf=Wi,e=Ey(e),km(e)){if("selectionStart"in e)var a={start:e.selectionStart,end:e.selectionEnd};else e:{a=(a=e.ownerDocument)&&a.defaultView||window;var o=a.getSelection&&a.getSelection();if(o&&o.rangeCount!==0){a=o.anchorNode;var r=o.anchorOffset,l=o.focusNode;o=o.focusOffset;try{a.nodeType,l.nodeType}catch{a=null;break e}var n=0,s=-1,u=-1,i=0,d=0,p=e,f=null;t:for(;;){for(var g;p!==a||r!==0&&p.nodeType!==3||(s=n+r),p!==l||o!==0&&p.nodeType!==3||(u=n+o),p.nodeType===3&&(n+=p.nodeValue.length),(g=p.firstChild)!==null;)f=p,p=g;for(;;){if(p===e)break t;if(f===a&&++i===r&&(s=n),f===l&&++d===o&&(u=n),(g=p.nextSibling)!==null)break;p=f,f=p.parentNode}p=g}a=s===-1||u===-1?null:{start:s,end:u}}else a=null}a=a||{start:0,end:0}}else a=null;for(Jf={focusedElem:e,selectionRange:a},Wi=!1,Lt=t;Lt!==null;)if(t=Lt,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,Lt=e;else for(;Lt!==null;){switch(t=Lt,l=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(a=0;a<e.length;a++)r=e[a],r.ref.impl=r.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&l!==null){e=void 0,a=t,r=l.memoizedProps,l=l.memoizedState,o=a.stateNode;try{var L=_r(a.type,r);e=o.getSnapshotBeforeUpdate(L,l),o.__reactInternalSnapshotBeforeUpdate=e}catch(y){Ce(a,a.return,y)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,a=e.nodeType,a===9)em(e);else if(a===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":em(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(A(163))}if(e=t.sibling,e!==null){e.return=t.return,Lt=e;break}Lt=t.return}}function Vv(e,t,a){var o=a.flags;switch(a.tag){case 0:case 11:case 15:co(e,a),o&4&&qs(5,a);break;case 1:if(co(e,a),o&4)if(e=a.stateNode,t===null)try{e.componentDidMount()}catch(n){Ce(a,a.return,n)}else{var r=_r(a.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(r,t,e.__reactInternalSnapshotBeforeUpdate)}catch(n){Ce(a,a.return,n)}}o&64&&zv(a),o&512&&ds(a,a.return);break;case 3:if(co(e,a),o&64&&(e=a.updateQueue,e!==null)){if(t=null,a.child!==null)switch(a.child.tag){case 27:case 5:t=a.child.stateNode;break;case 1:t=a.child.stateNode}try{Wy(e,t)}catch(n){Ce(a,a.return,n)}}break;case 27:t===null&&o&4&&Gv(a);case 26:case 5:co(e,a),t===null&&o&4&&Hv(a),o&512&&ds(a,a.return);break;case 12:co(e,a);break;case 31:co(e,a),o&4&&Qv(e,a);break;case 13:co(e,a),o&4&&Wv(e,a),o&64&&(e=a.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(a=PI.bind(null,a),$I(e,a))));break;case 22:if(o=a.memoizedState!==null||po,!o){t=t!==null&&t.memoizedState!==null||ut,r=po;var l=ut;po=o,(ut=t)&&!l?fo(e,a,(a.subtreeFlags&8772)!==0):co(e,a),po=r,ut=l}break;case 30:break;default:co(e,a)}}function jv(e){var t=e.alternate;t!==null&&(e.alternate=null,jv(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&dm(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var Fe=null,Jt=!1;function io(e,t,a){for(a=a.child;a!==null;)Xv(e,t,a),a=a.sibling}function Xv(e,t,a){if(ma&&typeof ma.onCommitFiberUnmount=="function")try{ma.onCommitFiberUnmount(Ds,a)}catch{}switch(a.tag){case 26:ut||Za(a,t),io(e,t,a),a.memoizedState?a.memoizedState.count--:a.stateNode&&(a=a.stateNode,a.parentNode.removeChild(a));break;case 27:ut||Za(a,t);var o=Fe,r=Jt;lr(a.type)&&(Fe=a.stateNode,Jt=!1),io(e,t,a),hs(a.stateNode),Fe=o,Jt=r;break;case 5:ut||Za(a,t);case 6:if(o=Fe,r=Jt,Fe=null,io(e,t,a),Fe=o,Jt=r,Fe!==null)if(Jt)try{(Fe.nodeType===9?Fe.body:Fe.nodeName==="HTML"?Fe.ownerDocument.body:Fe).removeChild(a.stateNode)}catch(l){Ce(a,t,l)}else try{Fe.removeChild(a.stateNode)}catch(l){Ce(a,t,l)}break;case 18:Fe!==null&&(Jt?(e=Fe,Uk(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,a.stateNode),tn(e)):Uk(Fe,a.stateNode));break;case 4:o=Fe,r=Jt,Fe=a.stateNode.containerInfo,Jt=!0,io(e,t,a),Fe=o,Jt=r;break;case 0:case 11:case 14:case 15:ar(2,a,t),ut||ar(4,a,t),io(e,t,a);break;case 1:ut||(Za(a,t),o=a.stateNode,typeof o.componentWillUnmount=="function"&&_v(a,t,o)),io(e,t,a);break;case 21:io(e,t,a);break;case 22:ut=(o=ut)||a.memoizedState!==null,io(e,t,a),ut=o;break;default:io(e,t,a)}}function Qv(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{tn(e)}catch(a){Ce(t,t.return,a)}}}function Wv(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{tn(e)}catch(a){Ce(t,t.return,a)}}function RI(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Sk),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Sk),t;default:throw Error(A(435,e.tag))}}function ei(e,t){var a=RI(e);t.forEach(function(o){if(!a.has(o)){a.add(o);var r=NI.bind(null,e,o);o.then(r,r)}})}function Kt(e,t){var a=t.deletions;if(a!==null)for(var o=0;o<a.length;o++){var r=a[o],l=e,n=t,s=n;e:for(;s!==null;){switch(s.tag){case 27:if(lr(s.type)){Fe=s.stateNode,Jt=!1;break e}break;case 5:Fe=s.stateNode,Jt=!1;break e;case 3:case 4:Fe=s.stateNode.containerInfo,Jt=!0;break e}s=s.return}if(Fe===null)throw Error(A(160));Xv(l,n,r),Fe=null,Jt=!1,l=r.alternate,l!==null&&(l.return=null),r.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)Yv(t,e),t=t.sibling}var za=null;function Yv(e,t){var a=e.alternate,o=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:Kt(t,e),Zt(e),o&4&&(ar(3,e,e.return),qs(3,e),ar(5,e,e.return));break;case 1:Kt(t,e),Zt(e),o&512&&(ut||a===null||Za(a,a.return)),o&64&&po&&(e=e.updateQueue,e!==null&&(o=e.callbacks,o!==null&&(a=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=a===null?o:a.concat(o))));break;case 26:var r=za;if(Kt(t,e),Zt(e),o&512&&(ut||a===null||Za(a,a.return)),o&4){var l=a!==null?a.memoizedState:null;if(o=e.memoizedState,a===null)if(o===null)if(e.stateNode===null){e:{o=e.type,a=e.memoizedProps,r=r.ownerDocument||r;t:switch(o){case"title":l=r.getElementsByTagName("title")[0],(!l||l[Bs]||l[Et]||l.namespaceURI==="http://www.w3.org/2000/svg"||l.hasAttribute("itemprop"))&&(l=r.createElement(o),r.head.insertBefore(l,r.querySelector("head > title"))),Ot(l,o,a),l[Et]=e,Ct(l),o=l;break e;case"link":var n=Vk("link","href",r).get(o+(a.href||""));if(n){for(var s=0;s<n.length;s++)if(l=n[s],l.getAttribute("href")===(a.href==null||a.href===""?null:a.href)&&l.getAttribute("rel")===(a.rel==null?null:a.rel)&&l.getAttribute("title")===(a.title==null?null:a.title)&&l.getAttribute("crossorigin")===(a.crossOrigin==null?null:a.crossOrigin)){n.splice(s,1);break t}}l=r.createElement(o),Ot(l,o,a),r.head.appendChild(l);break;case"meta":if(n=Vk("meta","content",r).get(o+(a.content||""))){for(s=0;s<n.length;s++)if(l=n[s],l.getAttribute("content")===(a.content==null?null:""+a.content)&&l.getAttribute("name")===(a.name==null?null:a.name)&&l.getAttribute("property")===(a.property==null?null:a.property)&&l.getAttribute("http-equiv")===(a.httpEquiv==null?null:a.httpEquiv)&&l.getAttribute("charset")===(a.charSet==null?null:a.charSet)){n.splice(s,1);break t}}l=r.createElement(o),Ot(l,o,a),r.head.appendChild(l);break;default:throw Error(A(468,o))}l[Et]=e,Ct(l),o=l}e.stateNode=o}else jk(r,e.type,e.stateNode);else e.stateNode=Gk(r,o,e.memoizedProps);else l!==o?(l===null?a.stateNode!==null&&(a=a.stateNode,a.parentNode.removeChild(a)):l.count--,o===null?jk(r,e.type,e.stateNode):Gk(r,o,e.memoizedProps)):o===null&&e.stateNode!==null&&ef(e,e.memoizedProps,a.memoizedProps)}break;case 27:Kt(t,e),Zt(e),o&512&&(ut||a===null||Za(a,a.return)),a!==null&&o&4&&ef(e,e.memoizedProps,a.memoizedProps);break;case 5:if(Kt(t,e),Zt(e),o&512&&(ut||a===null||Za(a,a.return)),e.flags&32){r=e.stateNode;try{Ql(r,"")}catch(L){Ce(e,e.return,L)}}o&4&&e.stateNode!=null&&(r=e.memoizedProps,ef(e,r,a!==null?a.memoizedProps:r)),o&1024&&(af=!0);break;case 6:if(Kt(t,e),Zt(e),o&4){if(e.stateNode===null)throw Error(A(162));o=e.memoizedProps,a=e.stateNode;try{a.nodeValue=o}catch(L){Ce(e,e.return,L)}}break;case 3:if(yi=null,r=za,za=ji(t.containerInfo),Kt(t,e),za=r,Zt(e),o&4&&a!==null&&a.memoizedState.isDehydrated)try{tn(t.containerInfo)}catch(L){Ce(e,e.return,L)}af&&(af=!1,Kv(e));break;case 4:o=za,za=ji(e.stateNode.containerInfo),Kt(t,e),Zt(e),za=o;break;case 12:Kt(t,e),Zt(e);break;case 31:Kt(t,e),Zt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,ei(e,o)));break;case 13:Kt(t,e),Zt(e),e.child.flags&8192&&e.memoizedState!==null!=(a!==null&&a.memoizedState!==null)&&(sc=fa()),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,ei(e,o)));break;case 22:r=e.memoizedState!==null;var u=a!==null&&a.memoizedState!==null,i=po,d=ut;if(po=i||r,ut=d||u,Kt(t,e),ut=d,po=i,Zt(e),o&8192)e:for(t=e.stateNode,t._visibility=r?t._visibility&-2:t._visibility|1,r&&(a===null||u||po||ut||Er(e)),a=null,t=e;;){if(t.tag===5||t.tag===26){if(a===null){u=a=t;try{if(l=u.stateNode,r)n=l.style,typeof n.setProperty=="function"?n.setProperty("display","none","important"):n.display="none";else{s=u.stateNode;var p=u.memoizedProps.style,f=p!=null&&p.hasOwnProperty("display")?p.display:null;s.style.display=f==null||typeof f=="boolean"?"":(""+f).trim()}}catch(L){Ce(u,u.return,L)}}}else if(t.tag===6){if(a===null){u=t;try{u.stateNode.nodeValue=r?"":u.memoizedProps}catch(L){Ce(u,u.return,L)}}}else if(t.tag===18){if(a===null){u=t;try{var g=u.stateNode;r?qk(g,!0):qk(u.stateNode,!1)}catch(L){Ce(u,u.return,L)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;a===t&&(a=null),t=t.return}a===t&&(a=null),t.sibling.return=t.return,t=t.sibling}o&4&&(o=e.updateQueue,o!==null&&(a=o.retryQueue,a!==null&&(o.retryQueue=null,ei(e,a))));break;case 19:Kt(t,e),Zt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,ei(e,o)));break;case 30:break;case 21:break;default:Kt(t,e),Zt(e)}}function Zt(e){var t=e.flags;if(t&2){try{for(var a,o=e.return;o!==null;){if(Fv(o)){a=o;break}o=o.return}if(a==null)throw Error(A(160));switch(a.tag){case 27:var r=a.stateNode,l=tf(e);Ui(e,l,r);break;case 5:var n=a.stateNode;a.flags&32&&(Ql(n,""),a.flags&=-33);var s=tf(e);Ui(e,s,n);break;case 3:case 4:var u=a.stateNode.containerInfo,i=tf(e);Vf(e,i,u);break;default:throw Error(A(161))}}catch(d){Ce(e,e.return,d)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Kv(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Kv(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function co(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)Vv(e,t.alternate,t),t=t.sibling}function Er(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:ar(4,t,t.return),Er(t);break;case 1:Za(t,t.return);var a=t.stateNode;typeof a.componentWillUnmount=="function"&&_v(t,t.return,a),Er(t);break;case 27:hs(t.stateNode);case 26:case 5:Za(t,t.return),Er(t);break;case 22:t.memoizedState===null&&Er(t);break;case 30:Er(t);break;default:Er(t)}e=e.sibling}}function fo(e,t,a){for(a=a&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var o=t.alternate,r=e,l=t,n=l.flags;switch(l.tag){case 0:case 11:case 15:fo(r,l,a),qs(4,l);break;case 1:if(fo(r,l,a),o=l,r=o.stateNode,typeof r.componentDidMount=="function")try{r.componentDidMount()}catch(i){Ce(o,o.return,i)}if(o=l,r=o.updateQueue,r!==null){var s=o.stateNode;try{var u=r.shared.hiddenCallbacks;if(u!==null)for(r.shared.hiddenCallbacks=null,r=0;r<u.length;r++)Qy(u[r],s)}catch(i){Ce(o,o.return,i)}}a&&n&64&&zv(l),ds(l,l.return);break;case 27:Gv(l);case 26:case 5:fo(r,l,a),a&&o===null&&n&4&&Hv(l),ds(l,l.return);break;case 12:fo(r,l,a);break;case 31:fo(r,l,a),a&&n&4&&Qv(r,l);break;case 13:fo(r,l,a),a&&n&4&&Wv(r,l);break;case 22:l.memoizedState===null&&fo(r,l,a),ds(l,l.return);break;case 30:break;default:fo(r,l,a)}t=t.sibling}}function Gm(e,t){var a=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==a&&(e!=null&&e.refCount++,a!=null&&Ns(a))}function Vm(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ns(e))}function qa(e,t,a,o){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Zv(e,t,a,o),t=t.sibling}function Zv(e,t,a,o){var r=t.flags;switch(t.tag){case 0:case 11:case 15:qa(e,t,a,o),r&2048&&qs(9,t);break;case 1:qa(e,t,a,o);break;case 3:qa(e,t,a,o),r&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ns(e)));break;case 12:if(r&2048){qa(e,t,a,o),e=t.stateNode;try{var l=t.memoizedProps,n=l.id,s=l.onPostCommit;typeof s=="function"&&s(n,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(u){Ce(t,t.return,u)}}else qa(e,t,a,o);break;case 31:qa(e,t,a,o);break;case 13:qa(e,t,a,o);break;case 23:break;case 22:l=t.stateNode,n=t.alternate,t.memoizedState!==null?l._visibility&2?qa(e,t,a,o):fs(e,t):l._visibility&2?qa(e,t,a,o):(l._visibility|=2,Cl(e,t,a,o,(t.subtreeFlags&10256)!==0||!1)),r&2048&&Gm(n,t);break;case 24:qa(e,t,a,o),r&2048&&Vm(t.alternate,t);break;default:qa(e,t,a,o)}}function Cl(e,t,a,o,r){for(r=r&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var l=e,n=t,s=a,u=o,i=n.flags;switch(n.tag){case 0:case 11:case 15:Cl(l,n,s,u,r),qs(8,n);break;case 23:break;case 22:var d=n.stateNode;n.memoizedState!==null?d._visibility&2?Cl(l,n,s,u,r):fs(l,n):(d._visibility|=2,Cl(l,n,s,u,r)),r&&i&2048&&Gm(n.alternate,n);break;case 24:Cl(l,n,s,u,r),r&&i&2048&&Vm(n.alternate,n);break;default:Cl(l,n,s,u,r)}t=t.sibling}}function fs(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var a=e,o=t,r=o.flags;switch(o.tag){case 22:fs(a,o),r&2048&&Gm(o.alternate,o);break;case 24:fs(a,o),r&2048&&Vm(o.alternate,o);break;default:fs(a,o)}t=t.sibling}}var as=8192;function Ll(e,t,a){if(e.subtreeFlags&as)for(e=e.child;e!==null;)Jv(e,t,a),e=e.sibling}function Jv(e,t,a){switch(e.tag){case 26:Ll(e,t,a),e.flags&as&&e.memoizedState!==null&&dw(a,za,e.memoizedState,e.memoizedProps);break;case 5:Ll(e,t,a);break;case 3:case 4:var o=za;za=ji(e.stateNode.containerInfo),Ll(e,t,a),za=o;break;case 22:e.memoizedState===null&&(o=e.alternate,o!==null&&o.memoizedState!==null?(o=as,as=16777216,Ll(e,t,a),as=o):Ll(e,t,a));break;default:Ll(e,t,a)}}function $v(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function Yn(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];Lt=o,tb(o,e)}$v(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)eb(e),e=e.sibling}function eb(e){switch(e.tag){case 0:case 11:case 15:Yn(e),e.flags&2048&&ar(9,e,e.return);break;case 3:Yn(e);break;case 12:Yn(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,gi(e)):Yn(e);break;default:Yn(e)}}function gi(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];Lt=o,tb(o,e)}$v(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:ar(8,t,t.return),gi(t);break;case 22:a=t.stateNode,a._visibility&2&&(a._visibility&=-3,gi(t));break;default:gi(t)}e=e.sibling}}function tb(e,t){for(;Lt!==null;){var a=Lt;switch(a.tag){case 0:case 11:case 15:ar(8,a,t);break;case 23:case 22:if(a.memoizedState!==null&&a.memoizedState.cachePool!==null){var o=a.memoizedState.cachePool.pool;o!=null&&o.refCount++}break;case 24:Ns(a.memoizedState.cache)}if(o=a.child,o!==null)o.return=a,Lt=o;else e:for(a=e;Lt!==null;){o=Lt;var r=o.sibling,l=o.return;if(jv(o),o===a){Lt=null;break e}if(r!==null){r.return=l,Lt=r;break e}Lt=l}}}var AI={getCacheForType:function(e){var t=Mt(it),a=t.data.get(e);return a===void 0&&(a=e(),t.data.set(e,a)),a},cacheSignal:function(){return Mt(it).controller.signal}},TI=typeof WeakMap=="function"?WeakMap:Map,ve=0,Ee=null,ie=null,fe=0,Le=0,ua=null,Fo=!1,nn=!1,jm=!1,Io=0,Ye=0,or=0,Pr=0,Xm=0,da=0,Zl=0,ms=null,$t=null,jf=!1,sc=0,ab=0,qi=1/0,zi=null,Yo=null,ht=0,Ko=null,Jl=null,bo=0,Xf=0,Qf=null,ob=null,ps=0,Wf=null;function ha(){return(ve&2)!==0&&fe!==0?fe&-fe:K.T!==null?Wm():fy()}function rb(){if(da===0)if((fe&536870912)===0||pe){var e=Vu;Vu<<=1,(Vu&3932160)===0&&(Vu=262144),da=e}else da=536870912;return e=ka.current,e!==null&&(e.flags|=32),da}function ea(e,t,a){(e===Ee&&(Le===2||Le===9)||e.cancelPendingCommit!==null)&&($l(e,0),Go(e,fe,da,!1)),Os(e,a),((ve&2)===0||e!==Ee)&&(e===Ee&&((ve&2)===0&&(Pr|=a),Ye===4&&Go(e,fe,da,!1)),eo(e))}function lb(e,t,a){if((ve&6)!==0)throw Error(A(327));var o=!a&&(t&127)===0&&(t&e.expiredLanes)===0||Ms(e,t),r=o?MI(e,t):of(e,t,!0),l=o;do{if(r===0){nn&&!o&&Go(e,t,0,!1);break}else{if(a=e.current.alternate,l&&!EI(a)){r=of(e,t,!1),l=!1;continue}if(r===2){if(l=t,e.errorRecoveryDisabledLanes&l)var n=0;else n=e.pendingLanes&-536870913,n=n!==0?n:n&536870912?536870912:0;if(n!==0){t=n;e:{var s=e;r=ms;var u=s.current.memoizedState.isDehydrated;if(u&&($l(s,n).flags|=256),n=of(s,n,!1),n!==2){if(jm&&!u){s.errorRecoveryDisabledLanes|=l,Pr|=l,r=4;break e}l=$t,$t=r,l!==null&&($t===null?$t=l:$t.push.apply($t,l))}r=n}if(l=!1,r!==2)continue}}if(r===1){$l(e,0),Go(e,t,0,!0);break}e:{switch(o=e,l=r,l){case 0:case 1:throw Error(A(345));case 4:if((t&4194048)!==t)break;case 6:Go(o,t,da,!Fo);break e;case 2:$t=null;break;case 3:case 5:break;default:throw Error(A(329))}if((t&62914560)===t&&(r=sc+300-fa(),10<r)){if(Go(o,t,da,!Fo),Ki(o,0,!0)!==0)break e;bo=t,o.timeoutHandle=Ib(Lk.bind(null,o,a,$t,zi,jf,t,da,Pr,Zl,Fo,l,"Throttled",-0,0),r);break e}Lk(o,a,$t,zi,jf,t,da,Pr,Zl,Fo,l,null,-0,0)}}break}while(!0);eo(e)}function Lk(e,t,a,o,r,l,n,s,u,i,d,p,f,g){if(e.timeoutHandle=-1,p=t.subtreeFlags,p&8192||(p&16785408)===16785408){p={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:go},Jv(t,l,p);var L=(l&62914560)===l?sc-fa():(l&4194048)===l?ab-fa():0;if(L=fw(p,L),L!==null){bo=l,e.cancelPendingCommit=L(Ik.bind(null,e,t,l,a,o,r,n,s,u,d,p,null,f,g)),Go(e,l,n,!i);return}}Ik(e,t,l,a,o,r,n,s,u)}function EI(e){for(var t=e;;){var a=t.tag;if((a===0||a===11||a===15)&&t.flags&16384&&(a=t.updateQueue,a!==null&&(a=a.stores,a!==null)))for(var o=0;o<a.length;o++){var r=a[o],l=r.getSnapshot;r=r.value;try{if(!ga(l(),r))return!1}catch{return!1}}if(a=t.child,t.subtreeFlags&16384&&a!==null)a.return=t,t=a;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function Go(e,t,a,o){t&=~Xm,t&=~Pr,e.suspendedLanes|=t,e.pingedLanes&=~t,o&&(e.warmLanes|=t),o=e.expirationTimes;for(var r=t;0<r;){var l=31-pa(r),n=1<<l;o[l]=-1,r&=~n}a!==0&&iy(e,a,t)}function uc(){return(ve&6)===0?(zs(0,!1),!1):!0}function Qm(){if(ie!==null){if(Le===0)var e=ie.return;else e=ie,ko=jr=null,Mm(e),Fl=null,Ss=0,e=ie;for(;e!==null;)qv(e.alternate,e),e=e.return;ie=null}}function $l(e,t){var a=e.timeoutHandle;a!==-1&&(e.timeoutHandle=-1,WI(a)),a=e.cancelPendingCommit,a!==null&&(e.cancelPendingCommit=null,a()),bo=0,Qm(),Ee=e,ie=a=yo(e.current,null),fe=t,Le=0,ua=null,Fo=!1,nn=Ms(e,t),jm=!1,Zl=da=Xm=Pr=or=Ye=0,$t=ms=null,jf=!1,(t&8)!==0&&(t|=t&32);var o=e.entangledLanes;if(o!==0)for(e=e.entanglements,o&=t;0<o;){var r=31-pa(o),l=1<<r;t|=e[r],o&=~l}return Io=t,ec(),a}function nb(e,t){le=null,K.H=Cs,t===ln||t===ac?(t=tk(),Le=3):t===Im?(t=tk(),Le=4):Le=t===Hm?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,ua=t,ie===null&&(Ye=1,Pi(e,wa(t,e.current)))}function sb(){var e=ka.current;return e===null?!0:(fe&4194048)===fe?Aa===null:(fe&62914560)===fe||(fe&536870912)!==0?e===Aa:!1}function ub(){var e=K.H;return K.H=Cs,e===null?Cs:e}function ib(){var e=K.A;return K.A=AI,e}function _i(){Ye=4,Fo||(fe&4194048)!==fe&&ka.current!==null||(nn=!0),(or&134217727)===0&&(Pr&134217727)===0||Ee===null||Go(Ee,fe,da,!1)}function of(e,t,a){var o=ve;ve|=2;var r=ub(),l=ib();(Ee!==e||fe!==t)&&(zi=null,$l(e,t)),t=!1;var n=Ye;e:do try{if(Le!==0&&ie!==null){var s=ie,u=ua;switch(Le){case 8:Qm(),n=6;break e;case 3:case 2:case 9:case 6:ka.current===null&&(t=!0);var i=Le;if(Le=0,ua=null,Ul(e,s,u,i),a&&nn){n=0;break e}break;default:i=Le,Le=0,ua=null,Ul(e,s,u,i)}}DI(),n=Ye;break}catch(d){nb(e,d)}while(!0);return t&&e.shellSuspendCounter++,ko=jr=null,ve=o,K.H=r,K.A=l,ie===null&&(Ee=null,fe=0,ec()),n}function DI(){for(;ie!==null;)cb(ie)}function MI(e,t){var a=ve;ve|=2;var o=ub(),r=ib();Ee!==e||fe!==t?(zi=null,qi=fa()+500,$l(e,t)):nn=Ms(e,t);e:do try{if(Le!==0&&ie!==null){t=ie;var l=ua;t:switch(Le){case 1:Le=0,ua=null,Ul(e,t,l,1);break;case 2:case 9:if(ek(l)){Le=0,ua=null,Ck(t);break}t=function(){Le!==2&&Le!==9||Ee!==e||(Le=7),eo(e)},l.then(t,t);break e;case 3:Le=7;break e;case 4:Le=5;break e;case 7:ek(l)?(Le=0,ua=null,Ck(t)):(Le=0,ua=null,Ul(e,t,l,7));break;case 5:var n=null;switch(ie.tag){case 26:n=ie.memoizedState;case 5:case 27:var s=ie;if(n?Eb(n):s.stateNode.complete){Le=0,ua=null;var u=s.sibling;if(u!==null)ie=u;else{var i=s.return;i!==null?(ie=i,ic(i)):ie=null}break t}}Le=0,ua=null,Ul(e,t,l,5);break;case 6:Le=0,ua=null,Ul(e,t,l,6);break;case 8:Qm(),Ye=6;break e;default:throw Error(A(462))}}OI();break}catch(d){nb(e,d)}while(!0);return ko=jr=null,K.H=o,K.A=r,ve=a,ie!==null?0:(Ee=null,fe=0,ec(),Ye)}function OI(){for(;ie!==null&&!aC();)cb(ie)}function cb(e){var t=Uv(e.alternate,e,Io);e.memoizedProps=e.pendingProps,t===null?ic(e):ie=t}function Ck(e){var t=e,a=t.alternate;switch(t.tag){case 15:case 0:t=kk(a,t,t.pendingProps,t.type,void 0,fe);break;case 11:t=kk(a,t,t.pendingProps,t.type.render,t.ref,fe);break;case 5:Mm(t);default:qv(a,t),t=ie=qy(t,Io),t=Uv(a,t,Io)}e.memoizedProps=e.pendingProps,t===null?ic(e):ie=t}function Ul(e,t,a,o){ko=jr=null,Mm(t),Fl=null,Ss=0;var r=t.return;try{if(xI(e,r,t,a,fe)){Ye=1,Pi(e,wa(a,e.current)),ie=null;return}}catch(l){if(r!==null)throw ie=r,l;Ye=1,Pi(e,wa(a,e.current)),ie=null;return}t.flags&32768?(pe||o===1?e=!0:nn||(fe&536870912)!==0?e=!1:(Fo=e=!0,(o===2||o===9||o===3||o===6)&&(o=ka.current,o!==null&&o.tag===13&&(o.flags|=16384))),db(t,e)):ic(t)}function ic(e){var t=e;do{if((t.flags&32768)!==0){db(t,Fo);return}e=t.return;var a=CI(t.alternate,t,Io);if(a!==null){ie=a;return}if(t=t.sibling,t!==null){ie=t;return}ie=t=e}while(t!==null);Ye===0&&(Ye=5)}function db(e,t){do{var a=II(e.alternate,e);if(a!==null){a.flags&=32767,ie=a;return}if(a=e.return,a!==null&&(a.flags|=32768,a.subtreeFlags=0,a.deletions=null),!t&&(e=e.sibling,e!==null)){ie=e;return}ie=e=a}while(e!==null);Ye=6,ie=null}function Ik(e,t,a,o,r,l,n,s,u){e.cancelPendingCommit=null;do cc();while(ht!==0);if((ve&6)!==0)throw Error(A(327));if(t!==null){if(t===e.current)throw Error(A(177));if(l=t.lanes|t.childLanes,l|=ym,fC(e,a,l,n,s,u),e===Ee&&(ie=Ee=null,fe=0),Jl=t,Ko=e,bo=a,Xf=l,Qf=r,ob=o,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,UI(Ci,function(){return gb(),null})):(e.callbackNode=null,e.callbackPriority=0),o=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||o){o=K.T,K.T=null,r=be.p,be.p=2,n=ve,ve|=4;try{wI(e,t,a)}finally{ve=n,be.p=r,K.T=o}}ht=1,fb(),mb(),pb()}}function fb(){if(ht===1){ht=0;var e=Ko,t=Jl,a=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||a){a=K.T,K.T=null;var o=be.p;be.p=2;var r=ve;ve|=4;try{Yv(t,e);var l=Jf,n=Ey(e.containerInfo),s=l.focusedElem,u=l.selectionRange;if(n!==s&&s&&s.ownerDocument&&Ty(s.ownerDocument.documentElement,s)){if(u!==null&&km(s)){var i=u.start,d=u.end;if(d===void 0&&(d=i),"selectionStart"in s)s.selectionStart=i,s.selectionEnd=Math.min(d,s.value.length);else{var p=s.ownerDocument||document,f=p&&p.defaultView||window;if(f.getSelection){var g=f.getSelection(),L=s.textContent.length,y=Math.min(u.start,L),S=u.end===void 0?y:Math.min(u.end,L);!g.extend&&y>S&&(n=S,S=y,y=n);var c=Qg(s,y),m=Qg(s,S);if(c&&m&&(g.rangeCount!==1||g.anchorNode!==c.node||g.anchorOffset!==c.offset||g.focusNode!==m.node||g.focusOffset!==m.offset)){var h=p.createRange();h.setStart(c.node,c.offset),g.removeAllRanges(),y>S?(g.addRange(h),g.extend(m.node,m.offset)):(h.setEnd(m.node,m.offset),g.addRange(h))}}}}for(p=[],g=s;g=g.parentNode;)g.nodeType===1&&p.push({element:g,left:g.scrollLeft,top:g.scrollTop});for(typeof s.focus=="function"&&s.focus(),s=0;s<p.length;s++){var x=p[s];x.element.scrollLeft=x.left,x.element.scrollTop=x.top}}Wi=!!Zf,Jf=Zf=null}finally{ve=r,be.p=o,K.T=a}}e.current=t,ht=2}}function mb(){if(ht===2){ht=0;var e=Ko,t=Jl,a=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||a){a=K.T,K.T=null;var o=be.p;be.p=2;var r=ve;ve|=4;try{Vv(e,t.alternate,t)}finally{ve=r,be.p=o,K.T=a}}ht=3}}function pb(){if(ht===4||ht===3){ht=0,oC();var e=Ko,t=Jl,a=bo,o=ob;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?ht=5:(ht=0,Jl=Ko=null,hb(e,e.pendingLanes));var r=e.pendingLanes;if(r===0&&(Yo=null),cm(a),t=t.stateNode,ma&&typeof ma.onCommitFiberRoot=="function")try{ma.onCommitFiberRoot(Ds,t,void 0,(t.current.flags&128)===128)}catch{}if(o!==null){t=K.T,r=be.p,be.p=2,K.T=null;try{for(var l=e.onRecoverableError,n=0;n<o.length;n++){var s=o[n];l(s.value,{componentStack:s.stack})}}finally{K.T=t,be.p=r}}(bo&3)!==0&&cc(),eo(e),r=e.pendingLanes,(a&261930)!==0&&(r&42)!==0?e===Wf?ps++:(ps=0,Wf=e):ps=0,zs(0,!1)}}function hb(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,Ns(t)))}function cc(){return fb(),mb(),pb(),gb()}function gb(){if(ht!==5)return!1;var e=Ko,t=Xf;Xf=0;var a=cm(bo),o=K.T,r=be.p;try{be.p=32>a?32:a,K.T=null,a=Qf,Qf=null;var l=Ko,n=bo;if(ht=0,Jl=Ko=null,bo=0,(ve&6)!==0)throw Error(A(331));var s=ve;if(ve|=4,eb(l.current),Zv(l,l.current,n,a),ve=s,zs(0,!1),ma&&typeof ma.onPostCommitFiberRoot=="function")try{ma.onPostCommitFiberRoot(Ds,l)}catch{}return!0}finally{be.p=r,K.T=o,hb(e,t)}}function wk(e,t,a){t=wa(a,t),t=Hf(e.stateNode,t,2),e=Wo(e,t,2),e!==null&&(Os(e,2),eo(e))}function Ce(e,t,a){if(e.tag===3)wk(e,e,a);else for(;t!==null;){if(t.tag===3){wk(t,e,a);break}else if(t.tag===1){var o=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof o.componentDidCatch=="function"&&(Yo===null||!Yo.has(o))){e=wa(a,e),a=Dv(2),o=Wo(t,a,2),o!==null&&(Mv(a,o,t,e),Os(o,2),eo(o));break}}t=t.return}}function rf(e,t,a){var o=e.pingCache;if(o===null){o=e.pingCache=new TI;var r=new Set;o.set(t,r)}else r=o.get(t),r===void 0&&(r=new Set,o.set(t,r));r.has(a)||(jm=!0,r.add(a),e=BI.bind(null,e,t,a),t.then(e,e))}function BI(e,t,a){var o=e.pingCache;o!==null&&o.delete(t),e.pingedLanes|=e.suspendedLanes&a,e.warmLanes&=~a,Ee===e&&(fe&a)===a&&(Ye===4||Ye===3&&(fe&62914560)===fe&&300>fa()-sc?(ve&2)===0&&$l(e,0):Xm|=a,Zl===fe&&(Zl=0)),eo(e)}function kb(e,t){t===0&&(t=uy()),e=Vr(e,t),e!==null&&(Os(e,t),eo(e))}function PI(e){var t=e.memoizedState,a=0;t!==null&&(a=t.retryLane),kb(e,a)}function NI(e,t){var a=0;switch(e.tag){case 31:case 13:var o=e.stateNode,r=e.memoizedState;r!==null&&(a=r.retryLane);break;case 19:o=e.stateNode;break;case 22:o=e.stateNode._retryCache;break;default:throw Error(A(314))}o!==null&&o.delete(t),kb(e,a)}function UI(e,t){return um(e,t)}var Hi=null,Il=null,Yf=!1,Fi=!1,lf=!1,Vo=0;function eo(e){e!==Il&&e.next===null&&(Il===null?Hi=Il=e:Il=Il.next=e),Fi=!0,Yf||(Yf=!0,zI())}function zs(e,t){if(!lf&&Fi){lf=!0;do for(var a=!1,o=Hi;o!==null;){if(!t)if(e!==0){var r=o.pendingLanes;if(r===0)var l=0;else{var n=o.suspendedLanes,s=o.pingedLanes;l=(1<<31-pa(42|e)+1)-1,l&=r&~(n&~s),l=l&201326741?l&201326741|1:l?l|2:0}l!==0&&(a=!0,Rk(o,l))}else l=fe,l=Ki(o,o===Ee?l:0,o.cancelPendingCommit!==null||o.timeoutHandle!==-1),(l&3)===0||Ms(o,l)||(a=!0,Rk(o,l));o=o.next}while(a);lf=!1}}function qI(){yb()}function yb(){Fi=Yf=!1;var e=0;Vo!==0&&QI()&&(e=Vo);for(var t=fa(),a=null,o=Hi;o!==null;){var r=o.next,l=vb(o,t);l===0?(o.next=null,a===null?Hi=r:a.next=r,r===null&&(Il=a)):(a=o,(e!==0||(l&3)!==0)&&(Fi=!0)),o=r}ht!==0&&ht!==5||zs(e,!1),Vo!==0&&(Vo=0)}function vb(e,t){for(var a=e.suspendedLanes,o=e.pingedLanes,r=e.expirationTimes,l=e.pendingLanes&-62914561;0<l;){var n=31-pa(l),s=1<<n,u=r[n];u===-1?((s&a)===0||(s&o)!==0)&&(r[n]=dC(s,t)):u<=t&&(e.expiredLanes|=s),l&=~s}if(t=Ee,a=fe,a=Ki(e,e===t?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o=e.callbackNode,a===0||e===t&&(Le===2||Le===9)||e.cancelPendingCommit!==null)return o!==null&&o!==null&&Bd(o),e.callbackNode=null,e.callbackPriority=0;if((a&3)===0||Ms(e,a)){if(t=a&-a,t===e.callbackPriority)return t;switch(o!==null&&Bd(o),cm(a)){case 2:case 8:a=ny;break;case 32:a=Ci;break;case 268435456:a=sy;break;default:a=Ci}return o=bb.bind(null,e),a=um(a,o),e.callbackPriority=t,e.callbackNode=a,t}return o!==null&&o!==null&&Bd(o),e.callbackPriority=2,e.callbackNode=null,2}function bb(e,t){if(ht!==0&&ht!==5)return e.callbackNode=null,e.callbackPriority=0,null;var a=e.callbackNode;if(cc()&&e.callbackNode!==a)return null;var o=fe;return o=Ki(e,e===Ee?o:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o===0?null:(lb(e,o,t),vb(e,fa()),e.callbackNode!=null&&e.callbackNode===a?bb.bind(null,e):null)}function Rk(e,t){if(cc())return null;lb(e,t,!0)}function zI(){YI(function(){(ve&6)!==0?um(ly,qI):yb()})}function Wm(){if(Vo===0){var e=Wl;e===0&&(e=Gu,Gu<<=1,(Gu&261888)===0&&(Gu=256)),Vo=e}return Vo}function Ak(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:si(""+e)}function Tk(e,t){var a=t.ownerDocument.createElement("input");return a.name=t.name,a.value=t.value,e.id&&a.setAttribute("form",e.id),t.parentNode.insertBefore(a,t),e=new FormData(e),a.parentNode.removeChild(a),e}function _I(e,t,a,o,r){if(t==="submit"&&a&&a.stateNode===r){var l=Ak((r[ta]||null).action),n=o.submitter;n&&(t=(t=n[ta]||null)?Ak(t.formAction):n.getAttribute("formAction"),t!==null&&(l=t,n=null));var s=new Zi("action","action",null,o,r);e.push({event:s,listeners:[{instance:null,listener:function(){if(o.defaultPrevented){if(Vo!==0){var u=n?Tk(r,n):new FormData(r);zf(a,{pending:!0,data:u,method:r.method,action:l},null,u)}}else typeof l=="function"&&(s.preventDefault(),u=n?Tk(r,n):new FormData(r),zf(a,{pending:!0,data:u,method:r.method,action:l},l,u))},currentTarget:r}]})}}for(ti=0;ti<Rf.length;ti++)ai=Rf[ti],Ek=ai.toLowerCase(),Dk=ai[0].toUpperCase()+ai.slice(1),_a(Ek,"on"+Dk);var ai,Ek,Dk,ti;_a(My,"onAnimationEnd");_a(Oy,"onAnimationIteration");_a(By,"onAnimationStart");_a("dblclick","onDoubleClick");_a("focusin","onFocus");_a("focusout","onBlur");_a(rI,"onTransitionRun");_a(lI,"onTransitionStart");_a(nI,"onTransitionCancel");_a(Py,"onTransitionEnd");Xl("onMouseEnter",["mouseout","mouseover"]);Xl("onMouseLeave",["mouseout","mouseover"]);Xl("onPointerEnter",["pointerout","pointerover"]);Xl("onPointerLeave",["pointerout","pointerover"]);Hr("onChange","change click focusin focusout input keydown keyup selectionchange".split(" "));Hr("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" "));Hr("onBeforeInput",["compositionend","keypress","textInput","paste"]);Hr("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" "));Hr("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" "));Hr("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var Is="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),HI=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(Is));function xb(e,t){t=(t&4)!==0;for(var a=0;a<e.length;a++){var o=e[a],r=o.event;o=o.listeners;e:{var l=void 0;if(t)for(var n=o.length-1;0<=n;n--){var s=o[n],u=s.instance,i=s.currentTarget;if(s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(d){wi(d)}r.currentTarget=null,l=u}else for(n=0;n<o.length;n++){if(s=o[n],u=s.instance,i=s.currentTarget,s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(d){wi(d)}r.currentTarget=null,l=u}}}}function ue(e,t){var a=t[vf];a===void 0&&(a=t[vf]=new Set);var o=e+"__bubble";a.has(o)||(Sb(t,e,2,!1),a.add(o))}function nf(e,t,a){var o=0;t&&(o|=4),Sb(a,e,o,t)}var oi="_reactListening"+Math.random().toString(36).slice(2);function Ym(e){if(!e[oi]){e[oi]=!0,my.forEach(function(a){a!=="selectionchange"&&(HI.has(a)||nf(a,!1,e),nf(a,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[oi]||(t[oi]=!0,nf("selectionchange",!1,t))}}function Sb(e,t,a,o){switch(Pb(t)){case 2:var r=hw;break;case 8:r=gw;break;default:r=$m}a=r.bind(null,t,a,e),r=void 0,!Cf||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(r=!0),o?r!==void 0?e.addEventListener(t,a,{capture:!0,passive:r}):e.addEventListener(t,a,!0):r!==void 0?e.addEventListener(t,a,{passive:r}):e.addEventListener(t,a,!1)}function sf(e,t,a,o,r){var l=o;if((t&1)===0&&(t&2)===0&&o!==null)e:for(;;){if(o===null)return;var n=o.tag;if(n===3||n===4){var s=o.stateNode.containerInfo;if(s===r)break;if(n===4)for(n=o.return;n!==null;){var u=n.tag;if((u===3||u===4)&&n.stateNode.containerInfo===r)return;n=n.return}for(;s!==null;){if(n=Al(s),n===null)return;if(u=n.tag,u===5||u===6||u===26||u===27){o=l=n;continue e}s=s.parentNode}}o=o.return}xy(function(){var i=l,d=mm(a),p=[];e:{var f=Ny.get(e);if(f!==void 0){var g=Zi,L=e;switch(e){case"keypress":if(ii(a)===0)break e;case"keydown":case"keyup":g=NC;break;case"focusin":L="focus",g=zd;break;case"focusout":L="blur",g=zd;break;case"beforeblur":case"afterblur":g=zd;break;case"click":if(a.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":g=qg;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":g=CC;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":g=zC;break;case My:case Oy:case By:g=RC;break;case Py:g=HC;break;case"scroll":case"scrollend":g=SC;break;case"wheel":g=GC;break;case"copy":case"cut":case"paste":g=TC;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":g=_g;break;case"toggle":case"beforetoggle":g=jC}var y=(t&4)!==0,S=!y&&(e==="scroll"||e==="scrollend"),c=y?f!==null?f+"Capture":null:f;y=[];for(var m=i,h;m!==null;){var x=m;if(h=x.stateNode,x=x.tag,x!==5&&x!==26&&x!==27||h===null||c===null||(x=ks(m,c),x!=null&&y.push(ws(m,x,h))),S)break;m=m.return}0<y.length&&(f=new g(f,L,null,a,d),p.push({event:f,listeners:y}))}}if((t&7)===0){e:{if(f=e==="mouseover"||e==="pointerover",g=e==="mouseout"||e==="pointerout",f&&a!==Lf&&(L=a.relatedTarget||a.fromElement)&&(Al(L)||L[an]))break e;if((g||f)&&(f=d.window===d?d:(f=d.ownerDocument)?f.defaultView||f.parentWindow:window,g?(L=a.relatedTarget||a.toElement,g=i,L=L?Al(L):null,L!==null&&(S=Es(L),y=L.tag,L!==S||y!==5&&y!==27&&y!==6)&&(L=null)):(g=null,L=i),g!==L)){if(y=qg,x="onMouseLeave",c="onMouseEnter",m="mouse",(e==="pointerout"||e==="pointerover")&&(y=_g,x="onPointerLeave",c="onPointerEnter",m="pointer"),S=g==null?f:es(g),h=L==null?f:es(L),f=new y(x,m+"leave",g,a,d),f.target=S,f.relatedTarget=h,x=null,Al(d)===i&&(y=new y(c,m+"enter",L,a,d),y.target=h,y.relatedTarget=S,x=y),S=x,g&&L)t:{for(y=FI,c=g,m=L,h=0,x=c;x;x=y(x))h++;x=0;for(var k=m;k;k=y(k))x++;for(;0<h-x;)c=y(c),h--;for(;0<x-h;)m=y(m),x--;for(;h--;){if(c===m||m!==null&&c===m.alternate){y=c;break t}c=y(c),m=y(m)}y=null}else y=null;g!==null&&Mk(p,f,g,y,!1),L!==null&&S!==null&&Mk(p,S,L,y,!0)}}e:{if(f=i?es(i):window,g=f.nodeName&&f.nodeName.toLowerCase(),g==="select"||g==="input"&&f.type==="file")var R=Vg;else if(Gg(f))if(Ry)R=tI;else{R=$C;var I=JC}else g=f.nodeName,!g||g.toLowerCase()!=="input"||f.type!=="checkbox"&&f.type!=="radio"?i&&fm(i.elementType)&&(R=Vg):R=eI;if(R&&(R=R(e,i))){wy(p,R,a,d);break e}I&&I(e,f,i),e==="focusout"&&i&&f.type==="number"&&i.memoizedProps.value!=null&&Sf(f,"number",f.value)}switch(I=i?es(i):window,e){case"focusin":(Gg(I)||I.contentEditable==="true")&&(Dl=I,If=i,ls=null);break;case"focusout":ls=If=Dl=null;break;case"mousedown":wf=!0;break;case"contextmenu":case"mouseup":case"dragend":wf=!1,Wg(p,a,d);break;case"selectionchange":if(oI)break;case"keydown":case"keyup":Wg(p,a,d)}var w;if(gm)e:{switch(e){case"compositionstart":var B="onCompositionStart";break e;case"compositionend":B="onCompositionEnd";break e;case"compositionupdate":B="onCompositionUpdate";break e}B=void 0}else El?Cy(e,a)&&(B="onCompositionEnd"):e==="keydown"&&a.keyCode===229&&(B="onCompositionStart");B&&(Ly&&a.locale!=="ko"&&(El||B!=="onCompositionStart"?B==="onCompositionEnd"&&El&&(w=Sy()):(Ho=d,pm="value"in Ho?Ho.value:Ho.textContent,El=!0)),I=Gi(i,B),0<I.length&&(B=new zg(B,e,null,a,d),p.push({event:B,listeners:I}),w?B.data=w:(w=Iy(a),w!==null&&(B.data=w)))),(w=QC?WC(e,a):YC(e,a))&&(B=Gi(i,"onBeforeInput"),0<B.length&&(I=new zg("onBeforeInput","beforeinput",null,a,d),p.push({event:I,listeners:B}),I.data=w)),_I(p,e,i,a,d)}xb(p,t)})}function ws(e,t,a){return{instance:e,listener:t,currentTarget:a}}function Gi(e,t){for(var a=t+"Capture",o=[];e!==null;){var r=e,l=r.stateNode;if(r=r.tag,r!==5&&r!==26&&r!==27||l===null||(r=ks(e,a),r!=null&&o.unshift(ws(e,r,l)),r=ks(e,t),r!=null&&o.push(ws(e,r,l))),e.tag===3)return o;e=e.return}return[]}function FI(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function Mk(e,t,a,o,r){for(var l=t._reactName,n=[];a!==null&&a!==o;){var s=a,u=s.alternate,i=s.stateNode;if(s=s.tag,u!==null&&u===o)break;s!==5&&s!==26&&s!==27||i===null||(u=i,r?(i=ks(a,l),i!=null&&n.unshift(ws(a,i,u))):r||(i=ks(a,l),i!=null&&n.push(ws(a,i,u)))),a=a.return}n.length!==0&&e.push({event:t,listeners:n})}var GI=/\r\n?/g,VI=/\u0000|\uFFFD/g;function Ok(e){return(typeof e=="string"?e:""+e).replace(GI,`
`).replace(VI,"")}function Lb(e,t){return t=Ok(t),Ok(e)===t}function we(e,t,a,o,r,l){switch(a){case"children":typeof o=="string"?t==="body"||t==="textarea"&&o===""||Ql(e,o):(typeof o=="number"||typeof o=="bigint")&&t!=="body"&&Ql(e,""+o);break;case"className":Xu(e,"class",o);break;case"tabIndex":Xu(e,"tabindex",o);break;case"dir":case"role":case"viewBox":case"width":case"height":Xu(e,a,o);break;case"style":by(e,o,l);break;case"data":if(t!=="object"){Xu(e,"data",o);break}case"src":case"href":if(o===""&&(t!=="a"||a!=="href")){e.removeAttribute(a);break}if(o==null||typeof o=="function"||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=si(""+o),e.setAttribute(a,o);break;case"action":case"formAction":if(typeof o=="function"){e.setAttribute(a,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof l=="function"&&(a==="formAction"?(t!=="input"&&we(e,t,"name",r.name,r,null),we(e,t,"formEncType",r.formEncType,r,null),we(e,t,"formMethod",r.formMethod,r,null),we(e,t,"formTarget",r.formTarget,r,null)):(we(e,t,"encType",r.encType,r,null),we(e,t,"method",r.method,r,null),we(e,t,"target",r.target,r,null)));if(o==null||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=si(""+o),e.setAttribute(a,o);break;case"onClick":o!=null&&(e.onclick=go);break;case"onScroll":o!=null&&ue("scroll",e);break;case"onScrollEnd":o!=null&&ue("scrollend",e);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(A(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(A(60));e.innerHTML=a}}break;case"multiple":e.multiple=o&&typeof o!="function"&&typeof o!="symbol";break;case"muted":e.muted=o&&typeof o!="function"&&typeof o!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(o==null||typeof o=="function"||typeof o=="boolean"||typeof o=="symbol"){e.removeAttribute("xlink:href");break}a=si(""+o),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",a);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""+o):e.removeAttribute(a);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":o&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""):e.removeAttribute(a);break;case"capture":case"download":o===!0?e.setAttribute(a,""):o!==!1&&o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,o):e.removeAttribute(a);break;case"cols":case"rows":case"size":case"span":o!=null&&typeof o!="function"&&typeof o!="symbol"&&!isNaN(o)&&1<=o?e.setAttribute(a,o):e.removeAttribute(a);break;case"rowSpan":case"start":o==null||typeof o=="function"||typeof o=="symbol"||isNaN(o)?e.removeAttribute(a):e.setAttribute(a,o);break;case"popover":ue("beforetoggle",e),ue("toggle",e),ni(e,"popover",o);break;case"xlinkActuate":so(e,"http://www.w3.org/1999/xlink","xlink:actuate",o);break;case"xlinkArcrole":so(e,"http://www.w3.org/1999/xlink","xlink:arcrole",o);break;case"xlinkRole":so(e,"http://www.w3.org/1999/xlink","xlink:role",o);break;case"xlinkShow":so(e,"http://www.w3.org/1999/xlink","xlink:show",o);break;case"xlinkTitle":so(e,"http://www.w3.org/1999/xlink","xlink:title",o);break;case"xlinkType":so(e,"http://www.w3.org/1999/xlink","xlink:type",o);break;case"xmlBase":so(e,"http://www.w3.org/XML/1998/namespace","xml:base",o);break;case"xmlLang":so(e,"http://www.w3.org/XML/1998/namespace","xml:lang",o);break;case"xmlSpace":so(e,"http://www.w3.org/XML/1998/namespace","xml:space",o);break;case"is":ni(e,"is",o);break;case"innerText":case"textContent":break;default:(!(2<a.length)||a[0]!=="o"&&a[0]!=="O"||a[1]!=="n"&&a[1]!=="N")&&(a=bC.get(a)||a,ni(e,a,o))}}function Kf(e,t,a,o,r,l){switch(a){case"style":by(e,o,l);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(A(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(A(60));e.innerHTML=a}}break;case"children":typeof o=="string"?Ql(e,o):(typeof o=="number"||typeof o=="bigint")&&Ql(e,""+o);break;case"onScroll":o!=null&&ue("scroll",e);break;case"onScrollEnd":o!=null&&ue("scrollend",e);break;case"onClick":o!=null&&(e.onclick=go);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!py.hasOwnProperty(a))e:{if(a[0]==="o"&&a[1]==="n"&&(r=a.endsWith("Capture"),t=a.slice(2,r?a.length-7:void 0),l=e[ta]||null,l=l!=null?l[a]:null,typeof l=="function"&&e.removeEventListener(t,l,r),typeof o=="function")){typeof l!="function"&&l!==null&&(a in e?e[a]=null:e.hasAttribute(a)&&e.removeAttribute(a)),e.addEventListener(t,o,r);break e}a in e?e[a]=o:o===!0?e.setAttribute(a,""):ni(e,a,o)}}}function Ot(e,t,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":ue("error",e),ue("load",e);var o=!1,r=!1,l;for(l in a)if(a.hasOwnProperty(l)){var n=a[l];if(n!=null)switch(l){case"src":o=!0;break;case"srcSet":r=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(A(137,t));default:we(e,t,l,n,a,null)}}r&&we(e,t,"srcSet",a.srcSet,a,null),o&&we(e,t,"src",a.src,a,null);return;case"input":ue("invalid",e);var s=l=n=r=null,u=null,i=null;for(o in a)if(a.hasOwnProperty(o)){var d=a[o];if(d!=null)switch(o){case"name":r=d;break;case"type":n=d;break;case"checked":u=d;break;case"defaultChecked":i=d;break;case"value":l=d;break;case"defaultValue":s=d;break;case"children":case"dangerouslySetInnerHTML":if(d!=null)throw Error(A(137,t));break;default:we(e,t,o,d,a,null)}}ky(e,l,s,u,i,n,r,!1);return;case"select":ue("invalid",e),o=n=l=null;for(r in a)if(a.hasOwnProperty(r)&&(s=a[r],s!=null))switch(r){case"value":l=s;break;case"defaultValue":n=s;break;case"multiple":o=s;default:we(e,t,r,s,a,null)}t=l,a=n,e.multiple=!!o,t!=null?zl(e,!!o,t,!1):a!=null&&zl(e,!!o,a,!0);return;case"textarea":ue("invalid",e),l=r=o=null;for(n in a)if(a.hasOwnProperty(n)&&(s=a[n],s!=null))switch(n){case"value":o=s;break;case"defaultValue":r=s;break;case"children":l=s;break;case"dangerouslySetInnerHTML":if(s!=null)throw Error(A(91));break;default:we(e,t,n,s,a,null)}vy(e,o,r,l);return;case"option":for(u in a)if(a.hasOwnProperty(u)&&(o=a[u],o!=null))switch(u){case"selected":e.selected=o&&typeof o!="function"&&typeof o!="symbol";break;default:we(e,t,u,o,a,null)}return;case"dialog":ue("beforetoggle",e),ue("toggle",e),ue("cancel",e),ue("close",e);break;case"iframe":case"object":ue("load",e);break;case"video":case"audio":for(o=0;o<Is.length;o++)ue(Is[o],e);break;case"image":ue("error",e),ue("load",e);break;case"details":ue("toggle",e);break;case"embed":case"source":case"link":ue("error",e),ue("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(i in a)if(a.hasOwnProperty(i)&&(o=a[i],o!=null))switch(i){case"children":case"dangerouslySetInnerHTML":throw Error(A(137,t));default:we(e,t,i,o,a,null)}return;default:if(fm(t)){for(d in a)a.hasOwnProperty(d)&&(o=a[d],o!==void 0&&Kf(e,t,d,o,a,void 0));return}}for(s in a)a.hasOwnProperty(s)&&(o=a[s],o!=null&&we(e,t,s,o,a,null))}function jI(e,t,a,o){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var r=null,l=null,n=null,s=null,u=null,i=null,d=null;for(g in a){var p=a[g];if(a.hasOwnProperty(g)&&p!=null)switch(g){case"checked":break;case"value":break;case"defaultValue":u=p;default:o.hasOwnProperty(g)||we(e,t,g,null,o,p)}}for(var f in o){var g=o[f];if(p=a[f],o.hasOwnProperty(f)&&(g!=null||p!=null))switch(f){case"type":l=g;break;case"name":r=g;break;case"checked":i=g;break;case"defaultChecked":d=g;break;case"value":n=g;break;case"defaultValue":s=g;break;case"children":case"dangerouslySetInnerHTML":if(g!=null)throw Error(A(137,t));break;default:g!==p&&we(e,t,f,g,o,p)}}xf(e,n,s,u,i,d,l,r);return;case"select":g=n=s=f=null;for(l in a)if(u=a[l],a.hasOwnProperty(l)&&u!=null)switch(l){case"value":break;case"multiple":g=u;default:o.hasOwnProperty(l)||we(e,t,l,null,o,u)}for(r in o)if(l=o[r],u=a[r],o.hasOwnProperty(r)&&(l!=null||u!=null))switch(r){case"value":f=l;break;case"defaultValue":s=l;break;case"multiple":n=l;default:l!==u&&we(e,t,r,l,o,u)}t=s,a=n,o=g,f!=null?zl(e,!!a,f,!1):!!o!=!!a&&(t!=null?zl(e,!!a,t,!0):zl(e,!!a,a?[]:"",!1));return;case"textarea":g=f=null;for(s in a)if(r=a[s],a.hasOwnProperty(s)&&r!=null&&!o.hasOwnProperty(s))switch(s){case"value":break;case"children":break;default:we(e,t,s,null,o,r)}for(n in o)if(r=o[n],l=a[n],o.hasOwnProperty(n)&&(r!=null||l!=null))switch(n){case"value":f=r;break;case"defaultValue":g=r;break;case"children":break;case"dangerouslySetInnerHTML":if(r!=null)throw Error(A(91));break;default:r!==l&&we(e,t,n,r,o,l)}yy(e,f,g);return;case"option":for(var L in a)if(f=a[L],a.hasOwnProperty(L)&&f!=null&&!o.hasOwnProperty(L))switch(L){case"selected":e.selected=!1;break;default:we(e,t,L,null,o,f)}for(u in o)if(f=o[u],g=a[u],o.hasOwnProperty(u)&&f!==g&&(f!=null||g!=null))switch(u){case"selected":e.selected=f&&typeof f!="function"&&typeof f!="symbol";break;default:we(e,t,u,f,o,g)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var y in a)f=a[y],a.hasOwnProperty(y)&&f!=null&&!o.hasOwnProperty(y)&&we(e,t,y,null,o,f);for(i in o)if(f=o[i],g=a[i],o.hasOwnProperty(i)&&f!==g&&(f!=null||g!=null))switch(i){case"children":case"dangerouslySetInnerHTML":if(f!=null)throw Error(A(137,t));break;default:we(e,t,i,f,o,g)}return;default:if(fm(t)){for(var S in a)f=a[S],a.hasOwnProperty(S)&&f!==void 0&&!o.hasOwnProperty(S)&&Kf(e,t,S,void 0,o,f);for(d in o)f=o[d],g=a[d],!o.hasOwnProperty(d)||f===g||f===void 0&&g===void 0||Kf(e,t,d,f,o,g);return}}for(var c in a)f=a[c],a.hasOwnProperty(c)&&f!=null&&!o.hasOwnProperty(c)&&we(e,t,c,null,o,f);for(p in o)f=o[p],g=a[p],!o.hasOwnProperty(p)||f===g||f==null&&g==null||we(e,t,p,f,o,g)}function Bk(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function XI(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,a=performance.getEntriesByType("resource"),o=0;o<a.length;o++){var r=a[o],l=r.transferSize,n=r.initiatorType,s=r.duration;if(l&&s&&Bk(n)){for(n=0,s=r.responseEnd,o+=1;o<a.length;o++){var u=a[o],i=u.startTime;if(i>s)break;var d=u.transferSize,p=u.initiatorType;d&&Bk(p)&&(u=u.responseEnd,n+=d*(u<s?1:(s-i)/(u-i)))}if(--o,t+=8*(l+n)/(r.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var Zf=null,Jf=null;function Vi(e){return e.nodeType===9?e:e.ownerDocument}function Pk(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Cb(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function $f(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var uf=null;function QI(){var e=window.event;return e&&e.type==="popstate"?e===uf?!1:(uf=e,!0):(uf=null,!1)}var Ib=typeof setTimeout=="function"?setTimeout:void 0,WI=typeof clearTimeout=="function"?clearTimeout:void 0,Nk=typeof Promise=="function"?Promise:void 0,YI=typeof queueMicrotask=="function"?queueMicrotask:typeof Nk<"u"?function(e){return Nk.resolve(null).then(e).catch(KI)}:Ib;function KI(e){setTimeout(function(){throw e})}function lr(e){return e==="head"}function Uk(e,t){var a=t,o=0;do{var r=a.nextSibling;if(e.removeChild(a),r&&r.nodeType===8)if(a=r.data,a==="/$"||a==="/&"){if(o===0){e.removeChild(r),tn(t);return}o--}else if(a==="$"||a==="$?"||a==="$~"||a==="$!"||a==="&")o++;else if(a==="html")hs(e.ownerDocument.documentElement);else if(a==="head"){a=e.ownerDocument.head,hs(a);for(var l=a.firstChild;l;){var n=l.nextSibling,s=l.nodeName;l[Bs]||s==="SCRIPT"||s==="STYLE"||s==="LINK"&&l.rel.toLowerCase()==="stylesheet"||a.removeChild(l),l=n}}else a==="body"&&hs(e.ownerDocument.body);a=r}while(a);tn(t)}function qk(e,t){var a=e;e=0;do{var o=a.nextSibling;if(a.nodeType===1?t?(a._stashedDisplay=a.style.display,a.style.display="none"):(a.style.display=a._stashedDisplay||"",a.getAttribute("style")===""&&a.removeAttribute("style")):a.nodeType===3&&(t?(a._stashedText=a.nodeValue,a.nodeValue=""):a.nodeValue=a._stashedText||""),o&&o.nodeType===8)if(a=o.data,a==="/$"){if(e===0)break;e--}else a!=="$"&&a!=="$?"&&a!=="$~"&&a!=="$!"||e++;a=o}while(a)}function em(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var a=t;switch(t=t.nextSibling,a.nodeName){case"HTML":case"HEAD":case"BODY":em(a),dm(a);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(a.rel.toLowerCase()==="stylesheet")continue}e.removeChild(a)}}function ZI(e,t,a,o){for(;e.nodeType===1;){var r=a;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!o&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(o){if(!e[Bs])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(l=e.getAttribute("rel"),l==="stylesheet"&&e.hasAttribute("data-precedence"))break;if(l!==r.rel||e.getAttribute("href")!==(r.href==null||r.href===""?null:r.href)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin)||e.getAttribute("title")!==(r.title==null?null:r.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(l=e.getAttribute("src"),(l!==(r.src==null?null:r.src)||e.getAttribute("type")!==(r.type==null?null:r.type)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin))&&l&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var l=r.name==null?null:""+r.name;if(r.type==="hidden"&&e.getAttribute("name")===l)return e}else return e;if(e=Ta(e.nextSibling),e===null)break}return null}function JI(e,t,a){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!a||(e=Ta(e.nextSibling),e===null))return null;return e}function wb(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Ta(e.nextSibling),e===null))return null;return e}function tm(e){return e.data==="$?"||e.data==="$~"}function am(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function $I(e,t){var a=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||a.readyState!=="loading")t();else{var o=function(){t(),a.removeEventListener("DOMContentLoaded",o)};a.addEventListener("DOMContentLoaded",o),e._reactRetry=o}}function Ta(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var om=null;function zk(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="/$"||a==="/&"){if(t===0)return Ta(e.nextSibling);t--}else a!=="$"&&a!=="$!"&&a!=="$?"&&a!=="$~"&&a!=="&"||t++}e=e.nextSibling}return null}function _k(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="$"||a==="$!"||a==="$?"||a==="$~"||a==="&"){if(t===0)return e;t--}else a!=="/$"&&a!=="/&"||t++}e=e.previousSibling}return null}function Rb(e,t,a){switch(t=Vi(a),e){case"html":if(e=t.documentElement,!e)throw Error(A(452));return e;case"head":if(e=t.head,!e)throw Error(A(453));return e;case"body":if(e=t.body,!e)throw Error(A(454));return e;default:throw Error(A(451))}}function hs(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);dm(e)}var Ea=new Map,Hk=new Set;function ji(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var wo=be.d;be.d={f:ew,r:tw,D:aw,C:ow,L:rw,m:lw,X:sw,S:nw,M:uw};function ew(){var e=wo.f(),t=uc();return e||t}function tw(e){var t=on(e);t!==null&&t.tag===5&&t.type==="form"?bv(t):wo.r(e)}var sn=typeof document>"u"?null:document;function Ab(e,t,a){var o=sn;if(o&&typeof t=="string"&&t){var r=Ia(t);r='link[rel="'+e+'"][href="'+r+'"]',typeof a=="string"&&(r+='[crossorigin="'+a+'"]'),Hk.has(r)||(Hk.add(r),e={rel:e,crossOrigin:a,href:t},o.querySelector(r)===null&&(t=o.createElement("link"),Ot(t,"link",e),Ct(t),o.head.appendChild(t)))}}function aw(e){wo.D(e),Ab("dns-prefetch",e,null)}function ow(e,t){wo.C(e,t),Ab("preconnect",e,t)}function rw(e,t,a){wo.L(e,t,a);var o=sn;if(o&&e&&t){var r='link[rel="preload"][as="'+Ia(t)+'"]';t==="image"&&a&&a.imageSrcSet?(r+='[imagesrcset="'+Ia(a.imageSrcSet)+'"]',typeof a.imageSizes=="string"&&(r+='[imagesizes="'+Ia(a.imageSizes)+'"]')):r+='[href="'+Ia(e)+'"]';var l=r;switch(t){case"style":l=en(e);break;case"script":l=un(e)}Ea.has(l)||(e=Ue({rel:"preload",href:t==="image"&&a&&a.imageSrcSet?void 0:e,as:t},a),Ea.set(l,e),o.querySelector(r)!==null||t==="style"&&o.querySelector(_s(l))||t==="script"&&o.querySelector(Hs(l))||(t=o.createElement("link"),Ot(t,"link",e),Ct(t),o.head.appendChild(t)))}}function lw(e,t){wo.m(e,t);var a=sn;if(a&&e){var o=t&&typeof t.as=="string"?t.as:"script",r='link[rel="modulepreload"][as="'+Ia(o)+'"][href="'+Ia(e)+'"]',l=r;switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":l=un(e)}if(!Ea.has(l)&&(e=Ue({rel:"modulepreload",href:e},t),Ea.set(l,e),a.querySelector(r)===null)){switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(a.querySelector(Hs(l)))return}o=a.createElement("link"),Ot(o,"link",e),Ct(o),a.head.appendChild(o)}}}function nw(e,t,a){wo.S(e,t,a);var o=sn;if(o&&e){var r=ql(o).hoistableStyles,l=en(e);t=t||"default";var n=r.get(l);if(!n){var s={loading:0,preload:null};if(n=o.querySelector(_s(l)))s.loading=5;else{e=Ue({rel:"stylesheet",href:e,"data-precedence":t},a),(a=Ea.get(l))&&Km(e,a);var u=n=o.createElement("link");Ct(u),Ot(u,"link",e),u._p=new Promise(function(i,d){u.onload=i,u.onerror=d}),u.addEventListener("load",function(){s.loading|=1}),u.addEventListener("error",function(){s.loading|=2}),s.loading|=4,ki(n,t,o)}n={type:"stylesheet",instance:n,count:1,state:s},r.set(l,n)}}}function sw(e,t){wo.X(e,t);var a=sn;if(a&&e){var o=ql(a).hoistableScripts,r=un(e),l=o.get(r);l||(l=a.querySelector(Hs(r)),l||(e=Ue({src:e,async:!0},t),(t=Ea.get(r))&&Zm(e,t),l=a.createElement("script"),Ct(l),Ot(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function uw(e,t){wo.M(e,t);var a=sn;if(a&&e){var o=ql(a).hoistableScripts,r=un(e),l=o.get(r);l||(l=a.querySelector(Hs(r)),l||(e=Ue({src:e,async:!0,type:"module"},t),(t=Ea.get(r))&&Zm(e,t),l=a.createElement("script"),Ct(l),Ot(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function Fk(e,t,a,o){var r=(r=jo.current)?ji(r):null;if(!r)throw Error(A(446));switch(e){case"meta":case"title":return null;case"style":return typeof a.precedence=="string"&&typeof a.href=="string"?(t=en(a.href),a=ql(r).hoistableStyles,o=a.get(t),o||(o={type:"style",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};case"link":if(a.rel==="stylesheet"&&typeof a.href=="string"&&typeof a.precedence=="string"){e=en(a.href);var l=ql(r).hoistableStyles,n=l.get(e);if(n||(r=r.ownerDocument||r,n={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},l.set(e,n),(l=r.querySelector(_s(e)))&&!l._p&&(n.instance=l,n.state.loading=5),Ea.has(e)||(a={rel:"preload",as:"style",href:a.href,crossOrigin:a.crossOrigin,integrity:a.integrity,media:a.media,hrefLang:a.hrefLang,referrerPolicy:a.referrerPolicy},Ea.set(e,a),l||iw(r,e,a,n.state))),t&&o===null)throw Error(A(528,""));return n}if(t&&o!==null)throw Error(A(529,""));return null;case"script":return t=a.async,a=a.src,typeof a=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=un(a),a=ql(r).hoistableScripts,o=a.get(t),o||(o={type:"script",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};default:throw Error(A(444,e))}}function en(e){return'href="'+Ia(e)+'"'}function _s(e){return'link[rel="stylesheet"]['+e+"]"}function Tb(e){return Ue({},e,{"data-precedence":e.precedence,precedence:null})}function iw(e,t,a,o){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?o.loading=1:(t=e.createElement("link"),o.preload=t,t.addEventListener("load",function(){return o.loading|=1}),t.addEventListener("error",function(){return o.loading|=2}),Ot(t,"link",a),Ct(t),e.head.appendChild(t))}function un(e){return'[src="'+Ia(e)+'"]'}function Hs(e){return"script[async]"+e}function Gk(e,t,a){if(t.count++,t.instance===null)switch(t.type){case"style":var o=e.querySelector('style[data-href~="'+Ia(a.href)+'"]');if(o)return t.instance=o,Ct(o),o;var r=Ue({},a,{"data-href":a.href,"data-precedence":a.precedence,href:null,precedence:null});return o=(e.ownerDocument||e).createElement("style"),Ct(o),Ot(o,"style",r),ki(o,a.precedence,e),t.instance=o;case"stylesheet":r=en(a.href);var l=e.querySelector(_s(r));if(l)return t.state.loading|=4,t.instance=l,Ct(l),l;o=Tb(a),(r=Ea.get(r))&&Km(o,r),l=(e.ownerDocument||e).createElement("link"),Ct(l);var n=l;return n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Ot(l,"link",o),t.state.loading|=4,ki(l,a.precedence,e),t.instance=l;case"script":return l=un(a.src),(r=e.querySelector(Hs(l)))?(t.instance=r,Ct(r),r):(o=a,(r=Ea.get(l))&&(o=Ue({},a),Zm(o,r)),e=e.ownerDocument||e,r=e.createElement("script"),Ct(r),Ot(r,"link",o),e.head.appendChild(r),t.instance=r);case"void":return null;default:throw Error(A(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(o=t.instance,t.state.loading|=4,ki(o,a.precedence,e));return t.instance}function ki(e,t,a){for(var o=a.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),r=o.length?o[o.length-1]:null,l=r,n=0;n<o.length;n++){var s=o[n];if(s.dataset.precedence===t)l=s;else if(l!==r)break}l?l.parentNode.insertBefore(e,l.nextSibling):(t=a.nodeType===9?a.head:a,t.insertBefore(e,t.firstChild))}function Km(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function Zm(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var yi=null;function Vk(e,t,a){if(yi===null){var o=new Map,r=yi=new Map;r.set(a,o)}else r=yi,o=r.get(a),o||(o=new Map,r.set(a,o));if(o.has(e))return o;for(o.set(e,null),a=a.getElementsByTagName(e),r=0;r<a.length;r++){var l=a[r];if(!(l[Bs]||l[Et]||e==="link"&&l.getAttribute("rel")==="stylesheet")&&l.namespaceURI!=="http://www.w3.org/2000/svg"){var n=l.getAttribute(t)||"";n=e+n;var s=o.get(n);s?s.push(l):o.set(n,[l])}}return o}function jk(e,t,a){e=e.ownerDocument||e,e.head.insertBefore(a,t==="title"?e.querySelector("head > title"):null)}function cw(e,t,a){if(a===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function Eb(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function dw(e,t,a,o){if(a.type==="stylesheet"&&(typeof o.media!="string"||matchMedia(o.media).matches!==!1)&&(a.state.loading&4)===0){if(a.instance===null){var r=en(o.href),l=t.querySelector(_s(r));if(l){t=l._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Xi.bind(e),t.then(e,e)),a.state.loading|=4,a.instance=l,Ct(l);return}l=t.ownerDocument||t,o=Tb(o),(r=Ea.get(r))&&Km(o,r),l=l.createElement("link"),Ct(l);var n=l;n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Ot(l,"link",o),a.instance=l}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(a,t),(t=a.state.preload)&&(a.state.loading&3)===0&&(e.count++,a=Xi.bind(e),t.addEventListener("load",a),t.addEventListener("error",a))}}var cf=0;function fw(e,t){return e.stylesheets&&e.count===0&&vi(e,e.stylesheets),0<e.count||0<e.imgCount?function(a){var o=setTimeout(function(){if(e.stylesheets&&vi(e,e.stylesheets),e.unsuspend){var l=e.unsuspend;e.unsuspend=null,l()}},6e4+t);0<e.imgBytes&&cf===0&&(cf=62500*XI());var r=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&vi(e,e.stylesheets),e.unsuspend)){var l=e.unsuspend;e.unsuspend=null,l()}},(e.imgBytes>cf?50:800)+t);return e.unsuspend=a,function(){e.unsuspend=null,clearTimeout(o),clearTimeout(r)}}:null}function Xi(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)vi(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Qi=null;function vi(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Qi=new Map,t.forEach(mw,e),Qi=null,Xi.call(e))}function mw(e,t){if(!(t.state.loading&4)){var a=Qi.get(e);if(a)var o=a.get(null);else{a=new Map,Qi.set(e,a);for(var r=e.querySelectorAll("link[data-precedence],style[data-precedence]"),l=0;l<r.length;l++){var n=r[l];(n.nodeName==="LINK"||n.getAttribute("media")!=="not all")&&(a.set(n.dataset.precedence,n),o=n)}o&&a.set(null,o)}r=t.instance,n=r.getAttribute("data-precedence"),l=a.get(n)||o,l===o&&a.set(null,r),a.set(n,r),this.count++,o=Xi.bind(this),r.addEventListener("load",o),r.addEventListener("error",o),l?l.parentNode.insertBefore(r,l.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(r,e.firstChild)),t.state.loading|=4}}var Rs={$$typeof:ho,Provider:null,Consumer:null,_currentValue:Dr,_currentValue2:Dr,_threadCount:0};function pw(e,t,a,o,r,l,n,s,u){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=Pd(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=Pd(0),this.hiddenUpdates=Pd(null),this.identifierPrefix=o,this.onUncaughtError=r,this.onCaughtError=l,this.onRecoverableError=n,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=u,this.incompleteTransitions=new Map}function Db(e,t,a,o,r,l,n,s,u,i,d,p){return e=new pw(e,t,a,n,u,i,d,p,s),t=1,l===!0&&(t|=24),l=ca(3,null,null,t),e.current=l,l.stateNode=e,t=Lm(),t.refCount++,e.pooledCache=t,t.refCount++,l.memoizedState={element:o,isDehydrated:a,cache:t},wm(l),e}function Mb(e){return e?(e=Bl,e):Bl}function Ob(e,t,a,o,r,l){r=Mb(r),o.context===null?o.context=r:o.pendingContext=r,o=Qo(t),o.payload={element:a},l=l===void 0?null:l,l!==null&&(o.callback=l),a=Wo(e,o,t),a!==null&&(ea(a,e,t),ss(a,e,t))}function Xk(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var a=e.retryLane;e.retryLane=a!==0&&a<t?a:t}}function Jm(e,t){Xk(e,t),(e=e.alternate)&&Xk(e,t)}function Bb(e){if(e.tag===13||e.tag===31){var t=Vr(e,67108864);t!==null&&ea(t,e,67108864),Jm(e,67108864)}}function Qk(e){if(e.tag===13||e.tag===31){var t=ha();t=im(t);var a=Vr(e,t);a!==null&&ea(a,e,t),Jm(e,t)}}var Wi=!0;function hw(e,t,a,o){var r=K.T;K.T=null;var l=be.p;try{be.p=2,$m(e,t,a,o)}finally{be.p=l,K.T=r}}function gw(e,t,a,o){var r=K.T;K.T=null;var l=be.p;try{be.p=8,$m(e,t,a,o)}finally{be.p=l,K.T=r}}function $m(e,t,a,o){if(Wi){var r=rm(o);if(r===null)sf(e,t,o,Yi,a),Wk(e,o);else if(yw(r,e,t,a,o))o.stopPropagation();else if(Wk(e,o),t&4&&-1<kw.indexOf(e)){for(;r!==null;){var l=on(r);if(l!==null)switch(l.tag){case 3:if(l=l.stateNode,l.current.memoizedState.isDehydrated){var n=Ar(l.pendingLanes);if(n!==0){var s=l;for(s.pendingLanes|=2,s.entangledLanes|=2;n;){var u=1<<31-pa(n);s.entanglements[1]|=u,n&=~u}eo(l),(ve&6)===0&&(qi=fa()+500,zs(0,!1))}}break;case 31:case 13:s=Vr(l,2),s!==null&&ea(s,l,2),uc(),Jm(l,2)}if(l=rm(o),l===null&&sf(e,t,o,Yi,a),l===r)break;r=l}r!==null&&o.stopPropagation()}else sf(e,t,o,null,a)}}function rm(e){return e=mm(e),ep(e)}var Yi=null;function ep(e){if(Yi=null,e=Al(e),e!==null){var t=Es(e);if(t===null)e=null;else{var a=t.tag;if(a===13){if(e=ey(t),e!==null)return e;e=null}else if(a===31){if(e=ty(t),e!==null)return e;e=null}else if(a===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Yi=e,null}function Pb(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(rC()){case ly:return 2;case ny:return 8;case Ci:case lC:return 32;case sy:return 268435456;default:return 32}default:return 32}}var lm=!1,Zo=null,Jo=null,$o=null,As=new Map,Ts=new Map,zo=[],kw="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function Wk(e,t){switch(e){case"focusin":case"focusout":Zo=null;break;case"dragenter":case"dragleave":Jo=null;break;case"mouseover":case"mouseout":$o=null;break;case"pointerover":case"pointerout":As.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":Ts.delete(t.pointerId)}}function Kn(e,t,a,o,r,l){return e===null||e.nativeEvent!==l?(e={blockedOn:t,domEventName:a,eventSystemFlags:o,nativeEvent:l,targetContainers:[r]},t!==null&&(t=on(t),t!==null&&Bb(t)),e):(e.eventSystemFlags|=o,t=e.targetContainers,r!==null&&t.indexOf(r)===-1&&t.push(r),e)}function yw(e,t,a,o,r){switch(t){case"focusin":return Zo=Kn(Zo,e,t,a,o,r),!0;case"dragenter":return Jo=Kn(Jo,e,t,a,o,r),!0;case"mouseover":return $o=Kn($o,e,t,a,o,r),!0;case"pointerover":var l=r.pointerId;return As.set(l,Kn(As.get(l)||null,e,t,a,o,r)),!0;case"gotpointercapture":return l=r.pointerId,Ts.set(l,Kn(Ts.get(l)||null,e,t,a,o,r)),!0}return!1}function Nb(e){var t=Al(e.target);if(t!==null){var a=Es(t);if(a!==null){if(t=a.tag,t===13){if(t=ey(a),t!==null){e.blockedOn=t,Dg(e.priority,function(){Qk(a)});return}}else if(t===31){if(t=ty(a),t!==null){e.blockedOn=t,Dg(e.priority,function(){Qk(a)});return}}else if(t===3&&a.stateNode.current.memoizedState.isDehydrated){e.blockedOn=a.tag===3?a.stateNode.containerInfo:null;return}}}e.blockedOn=null}function bi(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var a=rm(e.nativeEvent);if(a===null){a=e.nativeEvent;var o=new a.constructor(a.type,a);Lf=o,a.target.dispatchEvent(o),Lf=null}else return t=on(a),t!==null&&Bb(t),e.blockedOn=a,!1;t.shift()}return!0}function Yk(e,t,a){bi(e)&&a.delete(t)}function vw(){lm=!1,Zo!==null&&bi(Zo)&&(Zo=null),Jo!==null&&bi(Jo)&&(Jo=null),$o!==null&&bi($o)&&($o=null),As.forEach(Yk),Ts.forEach(Yk)}function ri(e,t){e.blockedOn===t&&(e.blockedOn=null,lm||(lm=!0,gt.unstable_scheduleCallback(gt.unstable_NormalPriority,vw)))}var li=null;function Kk(e){li!==e&&(li=e,gt.unstable_scheduleCallback(gt.unstable_NormalPriority,function(){li===e&&(li=null);for(var t=0;t<e.length;t+=3){var a=e[t],o=e[t+1],r=e[t+2];if(typeof o!="function"){if(ep(o||a)===null)continue;break}var l=on(a);l!==null&&(e.splice(t,3),t-=3,zf(l,{pending:!0,data:r,method:a.method,action:o},o,r))}}))}function tn(e){function t(u){return ri(u,e)}Zo!==null&&ri(Zo,e),Jo!==null&&ri(Jo,e),$o!==null&&ri($o,e),As.forEach(t),Ts.forEach(t);for(var a=0;a<zo.length;a++){var o=zo[a];o.blockedOn===e&&(o.blockedOn=null)}for(;0<zo.length&&(a=zo[0],a.blockedOn===null);)Nb(a),a.blockedOn===null&&zo.shift();if(a=(e.ownerDocument||e).$$reactFormReplay,a!=null)for(o=0;o<a.length;o+=3){var r=a[o],l=a[o+1],n=r[ta]||null;if(typeof l=="function")n||Kk(a);else if(n){var s=null;if(l&&l.hasAttribute("formAction")){if(r=l,n=l[ta]||null)s=n.formAction;else if(ep(r)!==null)continue}else s=n.action;typeof s=="function"?a[o+1]=s:(a.splice(o,3),o-=3),Kk(a)}}}function Ub(){function e(l){l.canIntercept&&l.info==="react-transition"&&l.intercept({handler:function(){return new Promise(function(n){return r=n})},focusReset:"manual",scroll:"manual"})}function t(){r!==null&&(r(),r=null),o||setTimeout(a,20)}function a(){if(!o&&!navigation.transition){var l=navigation.currentEntry;l&&l.url!=null&&navigation.navigate(l.url,{state:l.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var o=!1,r=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(a,100),function(){o=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),r!==null&&(r(),r=null)}}}function tp(e){this._internalRoot=e}dc.prototype.render=tp.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(A(409));var a=t.current,o=ha();Ob(a,o,e,t,null,null)};dc.prototype.unmount=tp.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;Ob(e.current,2,null,e,null,null),uc(),t[an]=null}};function dc(e){this._internalRoot=e}dc.prototype.unstable_scheduleHydration=function(e){if(e){var t=fy();e={blockedOn:null,target:e,priority:t};for(var a=0;a<zo.length&&t!==0&&t<zo[a].priority;a++);zo.splice(a,0,e),a===0&&Nb(e)}};var Zk=Jk.version;if(Zk!=="19.2.4")throw Error(A(527,Zk,"19.2.4"));be.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(A(188)):(e=Object.keys(e).join(","),Error(A(268,e)));return e=ZL(t),e=e!==null?ay(e):null,e=e===null?null:e.stateNode,e};var bw={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:K,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Zn=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Zn.isDisabled&&Zn.supportsFiber))try{Ds=Zn.inject(bw),ma=Zn}catch{}var Zn;fc.createRoot=function(e,t){if(!$k(e))throw Error(A(299));var a=!1,o="",r=Av,l=Tv,n=Ev;return t!=null&&(t.unstable_strictMode===!0&&(a=!0),t.identifierPrefix!==void 0&&(o=t.identifierPrefix),t.onUncaughtError!==void 0&&(r=t.onUncaughtError),t.onCaughtError!==void 0&&(l=t.onCaughtError),t.onRecoverableError!==void 0&&(n=t.onRecoverableError)),t=Db(e,1,!1,null,null,a,o,null,r,l,n,Ub),e[an]=t.current,Ym(e),new tp(t)};fc.hydrateRoot=function(e,t,a){if(!$k(e))throw Error(A(299));var o=!1,r="",l=Av,n=Tv,s=Ev,u=null;return a!=null&&(a.unstable_strictMode===!0&&(o=!0),a.identifierPrefix!==void 0&&(r=a.identifierPrefix),a.onUncaughtError!==void 0&&(l=a.onUncaughtError),a.onCaughtError!==void 0&&(n=a.onCaughtError),a.onRecoverableError!==void 0&&(s=a.onRecoverableError),a.formState!==void 0&&(u=a.formState)),t=Db(e,1,!0,t,a??null,o,r,u,l,n,s,Ub),t.context=Mb(null),a=t.current,o=ha(),o=im(o),r=Qo(o),r.callback=null,Wo(a,r,o),a=o,t.current.lanes=a,Os(t,a),eo(t),e[an]=t.current,Ym(e),new dc(t)};fc.version="19.2.4"});var Hb=Qa((yT,_b)=>{"use strict";function zb(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(zb)}catch(e){console.error(e)}}zb(),_b.exports=qb()});var Xb=Qa(hc=>{"use strict";var xw=Symbol.for("react.transitional.element"),Sw=Symbol.for("react.fragment");function jb(e,t,a){var o=null;if(a!==void 0&&(o=""+a),t.key!==void 0&&(o=""+t.key),"key"in t){a={};for(var r in t)r!=="key"&&(a[r]=t[r])}else a=t;return t=a.ref,{$$typeof:xw,type:e,key:o,ref:t!==void 0?t:null,props:a}}hc.Fragment=Sw;hc.jsx=jb;hc.jsxs=jb});var se=Qa((CT,Qb)=>{"use strict";Qb.exports=Xb()});var ot=M(re(),1),iL=M(Hb(),1);var mc=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var pc=M(re(),1),Fs=(0,pc.createContext)(null);function nr(){let e=(0,pc.useContext)(Fs);if(!e)throw new Error("\u672A\u53D6\u5F97\u706F\u5854\u76D8\u70B9\u8EAB\u4EFD");return e}var Fb=M(re(),1),Gs=(0,Fb.createContext)(null);var dt=M(re(),1);var Vb=M(re(),1);function Gb(e,t){if(typeof e=="function")return e(t);e!=null&&(e.current=t)}function Xr(...e){return t=>{let a=!1,o=e.map(r=>{let l=Gb(r,t);return!a&&typeof l=="function"&&(a=!0),l});if(a)return()=>{for(let r=0;r<o.length;r++){let l=o[r];typeof l=="function"?l():Gb(e[r],null)}}}}function Ha(...e){return Vb.useCallback(Xr(...e),e)}var gc=M(se(),1),Lw=Symbol.for("react.lazy"),kc=dt[" use ".trim().toString()];function Cw(e){return typeof e=="object"&&e!==null&&"then"in e}function Wb(e){return e!=null&&typeof e=="object"&&"$$typeof"in e&&e.$$typeof===Lw&&"_payload"in e&&Cw(e._payload)}function Iw(e){let t=ww(e),a=dt.forwardRef((o,r)=>{let{children:l,...n}=o;Wb(l)&&typeof kc=="function"&&(l=kc(l._payload));let s=dt.Children.toArray(l),u=s.find(Aw);if(u){let i=u.props.children,d=s.map(p=>p===u?dt.Children.count(i)>1?dt.Children.only(null):dt.isValidElement(i)?i.props.children:null:p);return(0,gc.jsx)(t,{...n,ref:r,children:dt.isValidElement(i)?dt.cloneElement(i,void 0,d):null})}return(0,gc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}var yc=Iw("Slot");function ww(e){let t=dt.forwardRef((a,o)=>{let{children:r,...l}=a;if(Wb(r)&&typeof kc=="function"&&(r=kc(r._payload)),dt.isValidElement(r)){let n=Ew(r),s=Tw(l,r.props);return r.type!==dt.Fragment&&(s.ref=o?Xr(o,n):n),dt.cloneElement(r,s)}return dt.Children.count(r)>1?dt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var Rw=Symbol("radix.slottable");function Aw(e){return dt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===Rw}function Tw(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function Ew(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}function Yb(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=Yb(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Kb(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=Yb(e))&&(o&&(o+=" "),o+=t);return o}var Zb=e=>typeof e=="boolean"?`${e}`:e===0?"0":e,Jb=Kb,vc=(e,t)=>a=>{var o;if(t?.variants==null)return Jb(e,a?.class,a?.className);let{variants:r,defaultVariants:l}=t,n=Object.keys(r).map(i=>{let d=a?.[i],p=l?.[i];if(d===null)return null;let f=Zb(d)||Zb(p);return r[i][f]}),s=a&&Object.entries(a).reduce((i,d)=>{let[p,f]=d;return f===void 0||(i[p]=f),i},{}),u=t==null||(o=t.compoundVariants)===null||o===void 0?void 0:o.reduce((i,d)=>{let{class:p,className:f,...g}=d;return Object.entries(g).every(L=>{let[y,S]=L;return Array.isArray(S)?S.includes({...l,...s}[y]):{...l,...s}[y]===S})?[...i,p,f]:i},[]);return Jb(e,n,u,a?.class,a?.className)};function $b(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=$b(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function ex(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=$b(e))&&(o&&(o+=" "),o+=t);return o}var Dw=(e,t)=>{let a=new Array(e.length+t.length);for(let o=0;o<e.length;o++)a[o]=e[o];for(let o=0;o<t.length;o++)a[e.length+o]=t[o];return a},Mw=(e,t)=>({classGroupId:e,validator:t}),lx=(e=new Map,t=null,a)=>({nextPart:e,validators:t,classGroupId:a});var tx=[],Ow="arbitrary..",Bw=e=>{let t=Nw(e),{conflictingClassGroups:a,conflictingClassGroupModifiers:o}=e;return{getClassGroupId:n=>{if(n.startsWith("[")&&n.endsWith("]"))return Pw(n);let s=n.split("-"),u=s[0]===""&&s.length>1?1:0;return nx(s,u,t)},getConflictingClassGroupIds:(n,s)=>{if(s){let u=o[n],i=a[n];return u?i?Dw(i,u):u:i||tx}return a[n]||tx}}},nx=(e,t,a)=>{if(e.length-t===0)return a.classGroupId;let r=e[t],l=a.nextPart.get(r);if(l){let i=nx(e,t+1,l);if(i)return i}let n=a.validators;if(n===null)return;let s=t===0?e.join("-"):e.slice(t).join("-"),u=n.length;for(let i=0;i<u;i++){let d=n[i];if(d.validator(s))return d.classGroupId}},Pw=e=>e.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let t=e.slice(1,-1),a=t.indexOf(":"),o=t.slice(0,a);return o?Ow+o:void 0})(),Nw=e=>{let{theme:t,classGroups:a}=e;return Uw(a,t)},Uw=(e,t)=>{let a=lx();for(let o in e){let r=e[o];rp(r,a,o,t)}return a},rp=(e,t,a,o)=>{let r=e.length;for(let l=0;l<r;l++){let n=e[l];qw(n,t,a,o)}},qw=(e,t,a,o)=>{if(typeof e=="string"){zw(e,t,a);return}if(typeof e=="function"){_w(e,t,a,o);return}Hw(e,t,a,o)},zw=(e,t,a)=>{let o=e===""?t:sx(t,e);o.classGroupId=a},_w=(e,t,a,o)=>{if(Fw(e)){rp(e(o),t,a,o);return}t.validators===null&&(t.validators=[]),t.validators.push(Mw(a,e))},Hw=(e,t,a,o)=>{let r=Object.entries(e),l=r.length;for(let n=0;n<l;n++){let[s,u]=r[n];rp(u,sx(t,s),a,o)}},sx=(e,t)=>{let a=e,o=t.split("-"),r=o.length;for(let l=0;l<r;l++){let n=o[l],s=a.nextPart.get(n);s||(s=lx(),a.nextPart.set(n,s)),a=s}return a},Fw=e=>"isThemeGetter"in e&&e.isThemeGetter===!0,Gw=e=>{if(e<1)return{get:()=>{},set:()=>{}};let t=0,a=Object.create(null),o=Object.create(null),r=(l,n)=>{a[l]=n,t++,t>e&&(t=0,o=a,a=Object.create(null))};return{get(l){let n=a[l];if(n!==void 0)return n;if((n=o[l])!==void 0)return r(l,n),n},set(l,n){l in a?a[l]=n:r(l,n)}}};var Vw=[],ax=(e,t,a,o,r)=>({modifiers:e,hasImportantModifier:t,baseClassName:a,maybePostfixModifierPosition:o,isExternal:r}),jw=e=>{let{prefix:t,experimentalParseClassName:a}=e,o=r=>{let l=[],n=0,s=0,u=0,i,d=r.length;for(let y=0;y<d;y++){let S=r[y];if(n===0&&s===0){if(S===":"){l.push(r.slice(u,y)),u=y+1;continue}if(S==="/"){i=y;continue}}S==="["?n++:S==="]"?n--:S==="("?s++:S===")"&&s--}let p=l.length===0?r:r.slice(u),f=p,g=!1;p.endsWith("!")?(f=p.slice(0,-1),g=!0):p.startsWith("!")&&(f=p.slice(1),g=!0);let L=i&&i>u?i-u:void 0;return ax(l,g,f,L)};if(t){let r=t+":",l=o;o=n=>n.startsWith(r)?l(n.slice(r.length)):ax(Vw,!1,n,void 0,!0)}if(a){let r=o;o=l=>a({className:l,parseClassName:r})}return o},Xw=e=>{let t=new Map;return e.orderSensitiveModifiers.forEach((a,o)=>{t.set(a,1e6+o)}),a=>{let o=[],r=[];for(let l=0;l<a.length;l++){let n=a[l],s=n[0]==="[",u=t.has(n);s||u?(r.length>0&&(r.sort(),o.push(...r),r=[]),o.push(n)):r.push(n)}return r.length>0&&(r.sort(),o.push(...r)),o}},Qw=e=>({cache:Gw(e.cacheSize),parseClassName:jw(e),sortModifiers:Xw(e),...Bw(e)}),Ww=/\s+/,Yw=(e,t)=>{let{parseClassName:a,getClassGroupId:o,getConflictingClassGroupIds:r,sortModifiers:l}=t,n=[],s=e.trim().split(Ww),u="";for(let i=s.length-1;i>=0;i-=1){let d=s[i],{isExternal:p,modifiers:f,hasImportantModifier:g,baseClassName:L,maybePostfixModifierPosition:y}=a(d);if(p){u=d+(u.length>0?" "+u:u);continue}let S=!!y,c=o(S?L.substring(0,y):L);if(!c){if(!S){u=d+(u.length>0?" "+u:u);continue}if(c=o(L),!c){u=d+(u.length>0?" "+u:u);continue}S=!1}let m=f.length===0?"":f.length===1?f[0]:l(f).join(":"),h=g?m+"!":m,x=h+c;if(n.indexOf(x)>-1)continue;n.push(x);let k=r(c,S);for(let R=0;R<k.length;++R){let I=k[R];n.push(h+I)}u=d+(u.length>0?" "+u:u)}return u},Kw=(...e)=>{let t=0,a,o,r="";for(;t<e.length;)(a=e[t++])&&(o=ux(a))&&(r&&(r+=" "),r+=o);return r},ux=e=>{if(typeof e=="string")return e;let t,a="";for(let o=0;o<e.length;o++)e[o]&&(t=ux(e[o]))&&(a&&(a+=" "),a+=t);return a},Zw=(e,...t)=>{let a,o,r,l,n=u=>{let i=t.reduce((d,p)=>p(d),e());return a=Qw(i),o=a.cache.get,r=a.cache.set,l=s,s(u)},s=u=>{let i=o(u);if(i)return i;let d=Yw(u,a);return r(u,d),d};return l=n,(...u)=>l(Kw(...u))},Jw=[],kt=e=>{let t=a=>a[e]||Jw;return t.isThemeGetter=!0,t},ix=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,cx=/^\((?:(\w[\w-]*):)?(.+)\)$/i,$w=/^\d+\/\d+$/,e1=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,t1=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,a1=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,o1=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,r1=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,cn=e=>$w.test(e),ne=e=>!!e&&!Number.isNaN(Number(e)),sr=e=>!!e&&Number.isInteger(Number(e)),ap=e=>e.endsWith("%")&&ne(e.slice(0,-1)),Ro=e=>e1.test(e),l1=()=>!0,n1=e=>t1.test(e)&&!a1.test(e),dx=()=>!1,s1=e=>o1.test(e),u1=e=>r1.test(e),i1=e=>!U(e)&&!q(e),c1=e=>dn(e,px,dx),U=e=>ix.test(e),Qr=e=>dn(e,hx,n1),op=e=>dn(e,h1,ne),ox=e=>dn(e,fx,dx),d1=e=>dn(e,mx,u1),bc=e=>dn(e,gx,s1),q=e=>cx.test(e),Vs=e=>fn(e,hx),f1=e=>fn(e,g1),rx=e=>fn(e,fx),m1=e=>fn(e,px),p1=e=>fn(e,mx),xc=e=>fn(e,gx,!0),dn=(e,t,a)=>{let o=ix.exec(e);return o?o[1]?t(o[1]):a(o[2]):!1},fn=(e,t,a=!1)=>{let o=cx.exec(e);return o?o[1]?t(o[1]):a:!1},fx=e=>e==="position"||e==="percentage",mx=e=>e==="image"||e==="url",px=e=>e==="length"||e==="size"||e==="bg-size",hx=e=>e==="length",h1=e=>e==="number",g1=e=>e==="family-name",gx=e=>e==="shadow";var k1=()=>{let e=kt("color"),t=kt("font"),a=kt("text"),o=kt("font-weight"),r=kt("tracking"),l=kt("leading"),n=kt("breakpoint"),s=kt("container"),u=kt("spacing"),i=kt("radius"),d=kt("shadow"),p=kt("inset-shadow"),f=kt("text-shadow"),g=kt("drop-shadow"),L=kt("blur"),y=kt("perspective"),S=kt("aspect"),c=kt("ease"),m=kt("animate"),h=()=>["auto","avoid","all","avoid-page","page","left","right","column"],x=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],k=()=>[...x(),q,U],R=()=>["auto","hidden","clip","visible","scroll"],I=()=>["auto","contain","none"],w=()=>[q,U,u],B=()=>[cn,"full","auto",...w()],N=()=>[sr,"none","subgrid",q,U],ee=()=>["auto",{span:["full",sr,q,U]},sr,q,U],J=()=>[sr,"auto",q,U],O=()=>["auto","min","max","fr",q,U],H=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],ae=()=>["start","end","center","stretch","center-safe","end-safe"],Q=()=>["auto",...w()],ze=()=>[cn,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...w()],z=()=>[e,q,U],Rt=()=>[...x(),rx,ox,{position:[q,U]}],ge=()=>["no-repeat",{repeat:["","x","y","space","round"]}],j=()=>["auto","cover","contain",m1,c1,{size:[q,U]}],Ve=()=>[ap,Vs,Qr],W=()=>["","none","full",i,q,U],Se=()=>["",ne,Vs,Qr],xt=()=>["solid","dashed","dotted","double"],X=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],Y=()=>[ne,ap,rx,ox],rt=()=>["","none",L,q,U],he=()=>["none",ne,q,U],Xe=()=>["none",ne,q,U],ke=()=>[ne,q,U],ye=()=>[cn,"full",...w()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[Ro],breakpoint:[Ro],color:[l1],container:[Ro],"drop-shadow":[Ro],ease:["in","out","in-out"],font:[i1],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[Ro],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[Ro],shadow:[Ro],spacing:["px",ne],text:[Ro],"text-shadow":[Ro],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",cn,U,q,S]}],container:["container"],columns:[{columns:[ne,U,q,s]}],"break-after":[{"break-after":h()}],"break-before":[{"break-before":h()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:k()}],overflow:[{overflow:R()}],"overflow-x":[{"overflow-x":R()}],"overflow-y":[{"overflow-y":R()}],overscroll:[{overscroll:I()}],"overscroll-x":[{"overscroll-x":I()}],"overscroll-y":[{"overscroll-y":I()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:B()}],"inset-x":[{"inset-x":B()}],"inset-y":[{"inset-y":B()}],start:[{start:B()}],end:[{end:B()}],top:[{top:B()}],right:[{right:B()}],bottom:[{bottom:B()}],left:[{left:B()}],visibility:["visible","invisible","collapse"],z:[{z:[sr,"auto",q,U]}],basis:[{basis:[cn,"full","auto",s,...w()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[ne,cn,"auto","initial","none",U]}],grow:[{grow:["",ne,q,U]}],shrink:[{shrink:["",ne,q,U]}],order:[{order:[sr,"first","last","none",q,U]}],"grid-cols":[{"grid-cols":N()}],"col-start-end":[{col:ee()}],"col-start":[{"col-start":J()}],"col-end":[{"col-end":J()}],"grid-rows":[{"grid-rows":N()}],"row-start-end":[{row:ee()}],"row-start":[{"row-start":J()}],"row-end":[{"row-end":J()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":O()}],"auto-rows":[{"auto-rows":O()}],gap:[{gap:w()}],"gap-x":[{"gap-x":w()}],"gap-y":[{"gap-y":w()}],"justify-content":[{justify:[...H(),"normal"]}],"justify-items":[{"justify-items":[...ae(),"normal"]}],"justify-self":[{"justify-self":["auto",...ae()]}],"align-content":[{content:["normal",...H()]}],"align-items":[{items:[...ae(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...ae(),{baseline:["","last"]}]}],"place-content":[{"place-content":H()}],"place-items":[{"place-items":[...ae(),"baseline"]}],"place-self":[{"place-self":["auto",...ae()]}],p:[{p:w()}],px:[{px:w()}],py:[{py:w()}],ps:[{ps:w()}],pe:[{pe:w()}],pt:[{pt:w()}],pr:[{pr:w()}],pb:[{pb:w()}],pl:[{pl:w()}],m:[{m:Q()}],mx:[{mx:Q()}],my:[{my:Q()}],ms:[{ms:Q()}],me:[{me:Q()}],mt:[{mt:Q()}],mr:[{mr:Q()}],mb:[{mb:Q()}],ml:[{ml:Q()}],"space-x":[{"space-x":w()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":w()}],"space-y-reverse":["space-y-reverse"],size:[{size:ze()}],w:[{w:[s,"screen",...ze()]}],"min-w":[{"min-w":[s,"screen","none",...ze()]}],"max-w":[{"max-w":[s,"screen","none","prose",{screen:[n]},...ze()]}],h:[{h:["screen","lh",...ze()]}],"min-h":[{"min-h":["screen","lh","none",...ze()]}],"max-h":[{"max-h":["screen","lh",...ze()]}],"font-size":[{text:["base",a,Vs,Qr]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[o,q,op]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",ap,U]}],"font-family":[{font:[f1,U,t]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[r,q,U]}],"line-clamp":[{"line-clamp":[ne,"none",q,op]}],leading:[{leading:[l,...w()]}],"list-image":[{"list-image":["none",q,U]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",q,U]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:z()}],"text-color":[{text:z()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...xt(),"wavy"]}],"text-decoration-thickness":[{decoration:[ne,"from-font","auto",q,Qr]}],"text-decoration-color":[{decoration:z()}],"underline-offset":[{"underline-offset":[ne,"auto",q,U]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:w()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",q,U]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",q,U]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:Rt()}],"bg-repeat":[{bg:ge()}],"bg-size":[{bg:j()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},sr,q,U],radial:["",q,U],conic:[sr,q,U]},p1,d1]}],"bg-color":[{bg:z()}],"gradient-from-pos":[{from:Ve()}],"gradient-via-pos":[{via:Ve()}],"gradient-to-pos":[{to:Ve()}],"gradient-from":[{from:z()}],"gradient-via":[{via:z()}],"gradient-to":[{to:z()}],rounded:[{rounded:W()}],"rounded-s":[{"rounded-s":W()}],"rounded-e":[{"rounded-e":W()}],"rounded-t":[{"rounded-t":W()}],"rounded-r":[{"rounded-r":W()}],"rounded-b":[{"rounded-b":W()}],"rounded-l":[{"rounded-l":W()}],"rounded-ss":[{"rounded-ss":W()}],"rounded-se":[{"rounded-se":W()}],"rounded-ee":[{"rounded-ee":W()}],"rounded-es":[{"rounded-es":W()}],"rounded-tl":[{"rounded-tl":W()}],"rounded-tr":[{"rounded-tr":W()}],"rounded-br":[{"rounded-br":W()}],"rounded-bl":[{"rounded-bl":W()}],"border-w":[{border:Se()}],"border-w-x":[{"border-x":Se()}],"border-w-y":[{"border-y":Se()}],"border-w-s":[{"border-s":Se()}],"border-w-e":[{"border-e":Se()}],"border-w-t":[{"border-t":Se()}],"border-w-r":[{"border-r":Se()}],"border-w-b":[{"border-b":Se()}],"border-w-l":[{"border-l":Se()}],"divide-x":[{"divide-x":Se()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":Se()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...xt(),"hidden","none"]}],"divide-style":[{divide:[...xt(),"hidden","none"]}],"border-color":[{border:z()}],"border-color-x":[{"border-x":z()}],"border-color-y":[{"border-y":z()}],"border-color-s":[{"border-s":z()}],"border-color-e":[{"border-e":z()}],"border-color-t":[{"border-t":z()}],"border-color-r":[{"border-r":z()}],"border-color-b":[{"border-b":z()}],"border-color-l":[{"border-l":z()}],"divide-color":[{divide:z()}],"outline-style":[{outline:[...xt(),"none","hidden"]}],"outline-offset":[{"outline-offset":[ne,q,U]}],"outline-w":[{outline:["",ne,Vs,Qr]}],"outline-color":[{outline:z()}],shadow:[{shadow:["","none",d,xc,bc]}],"shadow-color":[{shadow:z()}],"inset-shadow":[{"inset-shadow":["none",p,xc,bc]}],"inset-shadow-color":[{"inset-shadow":z()}],"ring-w":[{ring:Se()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:z()}],"ring-offset-w":[{"ring-offset":[ne,Qr]}],"ring-offset-color":[{"ring-offset":z()}],"inset-ring-w":[{"inset-ring":Se()}],"inset-ring-color":[{"inset-ring":z()}],"text-shadow":[{"text-shadow":["none",f,xc,bc]}],"text-shadow-color":[{"text-shadow":z()}],opacity:[{opacity:[ne,q,U]}],"mix-blend":[{"mix-blend":[...X(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":X()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[ne]}],"mask-image-linear-from-pos":[{"mask-linear-from":Y()}],"mask-image-linear-to-pos":[{"mask-linear-to":Y()}],"mask-image-linear-from-color":[{"mask-linear-from":z()}],"mask-image-linear-to-color":[{"mask-linear-to":z()}],"mask-image-t-from-pos":[{"mask-t-from":Y()}],"mask-image-t-to-pos":[{"mask-t-to":Y()}],"mask-image-t-from-color":[{"mask-t-from":z()}],"mask-image-t-to-color":[{"mask-t-to":z()}],"mask-image-r-from-pos":[{"mask-r-from":Y()}],"mask-image-r-to-pos":[{"mask-r-to":Y()}],"mask-image-r-from-color":[{"mask-r-from":z()}],"mask-image-r-to-color":[{"mask-r-to":z()}],"mask-image-b-from-pos":[{"mask-b-from":Y()}],"mask-image-b-to-pos":[{"mask-b-to":Y()}],"mask-image-b-from-color":[{"mask-b-from":z()}],"mask-image-b-to-color":[{"mask-b-to":z()}],"mask-image-l-from-pos":[{"mask-l-from":Y()}],"mask-image-l-to-pos":[{"mask-l-to":Y()}],"mask-image-l-from-color":[{"mask-l-from":z()}],"mask-image-l-to-color":[{"mask-l-to":z()}],"mask-image-x-from-pos":[{"mask-x-from":Y()}],"mask-image-x-to-pos":[{"mask-x-to":Y()}],"mask-image-x-from-color":[{"mask-x-from":z()}],"mask-image-x-to-color":[{"mask-x-to":z()}],"mask-image-y-from-pos":[{"mask-y-from":Y()}],"mask-image-y-to-pos":[{"mask-y-to":Y()}],"mask-image-y-from-color":[{"mask-y-from":z()}],"mask-image-y-to-color":[{"mask-y-to":z()}],"mask-image-radial":[{"mask-radial":[q,U]}],"mask-image-radial-from-pos":[{"mask-radial-from":Y()}],"mask-image-radial-to-pos":[{"mask-radial-to":Y()}],"mask-image-radial-from-color":[{"mask-radial-from":z()}],"mask-image-radial-to-color":[{"mask-radial-to":z()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":x()}],"mask-image-conic-pos":[{"mask-conic":[ne]}],"mask-image-conic-from-pos":[{"mask-conic-from":Y()}],"mask-image-conic-to-pos":[{"mask-conic-to":Y()}],"mask-image-conic-from-color":[{"mask-conic-from":z()}],"mask-image-conic-to-color":[{"mask-conic-to":z()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:Rt()}],"mask-repeat":[{mask:ge()}],"mask-size":[{mask:j()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",q,U]}],filter:[{filter:["","none",q,U]}],blur:[{blur:rt()}],brightness:[{brightness:[ne,q,U]}],contrast:[{contrast:[ne,q,U]}],"drop-shadow":[{"drop-shadow":["","none",g,xc,bc]}],"drop-shadow-color":[{"drop-shadow":z()}],grayscale:[{grayscale:["",ne,q,U]}],"hue-rotate":[{"hue-rotate":[ne,q,U]}],invert:[{invert:["",ne,q,U]}],saturate:[{saturate:[ne,q,U]}],sepia:[{sepia:["",ne,q,U]}],"backdrop-filter":[{"backdrop-filter":["","none",q,U]}],"backdrop-blur":[{"backdrop-blur":rt()}],"backdrop-brightness":[{"backdrop-brightness":[ne,q,U]}],"backdrop-contrast":[{"backdrop-contrast":[ne,q,U]}],"backdrop-grayscale":[{"backdrop-grayscale":["",ne,q,U]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[ne,q,U]}],"backdrop-invert":[{"backdrop-invert":["",ne,q,U]}],"backdrop-opacity":[{"backdrop-opacity":[ne,q,U]}],"backdrop-saturate":[{"backdrop-saturate":[ne,q,U]}],"backdrop-sepia":[{"backdrop-sepia":["",ne,q,U]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":w()}],"border-spacing-x":[{"border-spacing-x":w()}],"border-spacing-y":[{"border-spacing-y":w()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",q,U]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[ne,"initial",q,U]}],ease:[{ease:["linear","initial",c,q,U]}],delay:[{delay:[ne,q,U]}],animate:[{animate:["none",m,q,U]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[y,q,U]}],"perspective-origin":[{"perspective-origin":k()}],rotate:[{rotate:he()}],"rotate-x":[{"rotate-x":he()}],"rotate-y":[{"rotate-y":he()}],"rotate-z":[{"rotate-z":he()}],scale:[{scale:Xe()}],"scale-x":[{"scale-x":Xe()}],"scale-y":[{"scale-y":Xe()}],"scale-z":[{"scale-z":Xe()}],"scale-3d":["scale-3d"],skew:[{skew:ke()}],"skew-x":[{"skew-x":ke()}],"skew-y":[{"skew-y":ke()}],transform:[{transform:[q,U,"","none","gpu","cpu"]}],"transform-origin":[{origin:k()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:ye()}],"translate-x":[{"translate-x":ye()}],"translate-y":[{"translate-y":ye()}],"translate-z":[{"translate-z":ye()}],"translate-none":["translate-none"],accent:[{accent:z()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:z()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",q,U]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":w()}],"scroll-mx":[{"scroll-mx":w()}],"scroll-my":[{"scroll-my":w()}],"scroll-ms":[{"scroll-ms":w()}],"scroll-me":[{"scroll-me":w()}],"scroll-mt":[{"scroll-mt":w()}],"scroll-mr":[{"scroll-mr":w()}],"scroll-mb":[{"scroll-mb":w()}],"scroll-ml":[{"scroll-ml":w()}],"scroll-p":[{"scroll-p":w()}],"scroll-px":[{"scroll-px":w()}],"scroll-py":[{"scroll-py":w()}],"scroll-ps":[{"scroll-ps":w()}],"scroll-pe":[{"scroll-pe":w()}],"scroll-pt":[{"scroll-pt":w()}],"scroll-pr":[{"scroll-pr":w()}],"scroll-pb":[{"scroll-pb":w()}],"scroll-pl":[{"scroll-pl":w()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",q,U]}],fill:[{fill:["none",...z()]}],"stroke-w":[{stroke:[ne,Vs,Qr,op]}],stroke:[{stroke:["none",...z()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}};var kx=Zw(k1);function ft(...e){return kx(ex(e))}var yx=M(se(),1),y1=vc("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Z({className:e,variant:t,size:a,asChild:o=!1,...r}){return(0,yx.jsx)(o?yc:"button",{"data-slot":"button",className:ft(y1({variant:t,size:a,className:e})),...r})}var vx=M(se(),1);function Fa({className:e,type:t,...a}){return(0,vx.jsx)("input",{type:t,"data-slot":"input",className:ft("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",e),...a})}function js(e,t){return function(){return e.apply(t,arguments)}}var{toString:v1}=Object.prototype,{getPrototypeOf:mn}=Object,{iterator:Qs,toStringTag:Sx}=Symbol,Lc=(({hasOwnProperty:e})=>(t,a)=>e.call(t,a))(Object.prototype),Xs=(e,t)=>{let a=e,o=[];for(;a!=null&&a!==Object.prototype;){if(o.indexOf(a)!==-1)return!1;if(o.push(a),Lc(a,t))return!0;a=mn(a)}return!1},b1=(e,t)=>e!=null&&Xs(e,t)?e[t]:void 0,np=(e=>t=>{let a=v1.call(t);return e[a]||(e[a]=a.slice(8,-1).toLowerCase())})(Object.create(null)),Da=e=>(e=e.toLowerCase(),t=>np(t)===e),Cc=e=>t=>typeof t===e,{isArray:Yr}=Array,Kr=Cc("undefined");function pn(e){return e!==null&&!Kr(e)&&e.constructor!==null&&!Kr(e.constructor)&&oa(e.constructor.isBuffer)&&e.constructor.isBuffer(e)}var Lx=Da("ArrayBuffer");function x1(e){let t;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?t=ArrayBuffer.isView(e):t=e&&e.buffer&&Lx(e.buffer),t}var S1=Cc("string"),oa=Cc("function"),Cx=Cc("number"),hn=e=>e!==null&&typeof e=="object",L1=e=>e===!0||e===!1,Sc=e=>{if(!hn(e))return!1;let t=mn(e);return(t===null||t===Object.prototype||mn(t)===null)&&!Xs(e,Sx)&&!Xs(e,Qs)},C1=e=>{if(!hn(e)||pn(e))return!1;try{return Object.keys(e).length===0&&Object.getPrototypeOf(e)===Object.prototype}catch{return!1}},I1=Da("Date"),w1=Da("File"),R1=e=>!!(e&&typeof e.uri<"u"),A1=e=>e&&typeof e.getParts<"u",T1=Da("Blob"),E1=Da("FileList"),D1=Da("Set"),M1=e=>hn(e)&&oa(e.pipe);function O1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var bx=O1(),xx=typeof bx.FormData<"u"?bx.FormData:void 0,B1=e=>{if(!e)return!1;if(xx&&e instanceof xx)return!0;let t=mn(e);if(!t||t===Object.prototype||!oa(e.append))return!1;let a=np(e);return a==="formdata"||a==="object"&&oa(e.toString)&&e.toString()==="[object FormData]"},P1=Da("URLSearchParams"),[N1,U1,q1,z1]=["ReadableStream","Request","Response","Headers"].map(Da),_1=e=>e.trim?e.trim():e.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Ws(e,t,{allOwnKeys:a=!1}={}){if(e===null||typeof e>"u")return;let o,r;if(typeof e!="object"&&(e=[e]),Yr(e))for(o=0,r=e.length;o<r;o++)t.call(null,e[o],o,e);else{if(pn(e))return;let l=a?Object.getOwnPropertyNames(e):Object.keys(e),n=l.length,s;for(o=0;o<n;o++)s=l[o],t.call(null,e[s],s,e)}}function Ix(e,t){if(pn(e))return null;t=t.toLowerCase();let a=Object.keys(e),o=a.length,r;for(;o-- >0;)if(r=a[o],t===r.toLowerCase())return r;return null}var Wr=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,wx=e=>!Kr(e)&&e!==Wr;function lp(...e){let{caseless:t,skipUndefined:a}=wx(this)&&this||{},o={},r=(l,n)=>{if(n==="__proto__"||n==="constructor"||n==="prototype")return;let s=t&&typeof n=="string"&&Ix(o,n)||n,u=Lc(o,s)?o[s]:void 0;Sc(u)&&Sc(l)?o[s]=lp(u,l):Sc(l)?o[s]=lp({},l):Yr(l)?o[s]=l.slice():(!a||!Kr(l))&&(o[s]=l)};for(let l=0,n=e.length;l<n;l++){let s=e[l];if(!s||pn(s)||(Ws(s,r),typeof s!="object"||Yr(s)))continue;let u=Object.getOwnPropertySymbols(s);for(let i=0;i<u.length;i++){let d=u[i];J1.call(s,d)&&r(s[d],d)}}return o}var H1=(e,t,a,{allOwnKeys:o}={})=>(Ws(t,(r,l)=>{a&&oa(r)?Object.defineProperty(e,l,{__proto__:null,value:js(r,a),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(e,l,{__proto__:null,value:r,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:o}),e),F1=e=>(e.charCodeAt(0)===65279&&(e=e.slice(1)),e),G1=(e,t,a,o)=>{e.prototype=Object.create(t.prototype,o),Object.defineProperty(e.prototype,"constructor",{__proto__:null,value:e,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(e,"super",{__proto__:null,value:t.prototype}),a&&Object.assign(e.prototype,a)},V1=(e,t,a,o)=>{let r,l,n,s={};if(t=t||{},e==null)return t;do{for(r=Object.getOwnPropertyNames(e),l=r.length;l-- >0;)n=r[l],(!o||o(n,e,t))&&!s[n]&&(t[n]=e[n],s[n]=!0);e=a!==!1&&mn(e)}while(e&&(!a||a(e,t))&&e!==Object.prototype);return t},j1=(e,t,a)=>{e=String(e),(a===void 0||a>e.length)&&(a=e.length),a-=t.length;let o=e.indexOf(t,a);return o!==-1&&o===a},X1=e=>{if(!e)return null;if(Yr(e))return e;let t=e.length;if(!Cx(t))return null;let a=new Array(t);for(;t-- >0;)a[t]=e[t];return a},Q1=(e=>t=>e&&t instanceof e)(typeof Uint8Array<"u"&&mn(Uint8Array)),W1=(e,t)=>{let o=(e&&e[Qs]).call(e),r;for(;(r=o.next())&&!r.done;){let l=r.value;t.call(e,l[0],l[1])}},Y1=(e,t)=>{let a,o=[];for(;(a=e.exec(t))!==null;)o.push(a);return o},K1=Da("HTMLFormElement"),Z1=e=>e.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(a,o,r){return o.toUpperCase()+r}),{propertyIsEnumerable:J1}=Object.prototype,$1=Da("RegExp"),Rx=(e,t)=>{let a=Object.getOwnPropertyDescriptors(e),o={};Ws(a,(r,l)=>{let n;(n=t(r,l,e))!==!1&&(o[l]=n||r)}),Object.defineProperties(e,o)},eR=e=>{Rx(e,(t,a)=>{if(oa(e)&&["arguments","caller","callee"].includes(a))return!1;let o=e[a];if(oa(o)){if(t.enumerable=!1,"writable"in t){t.writable=!1;return}t.set||(t.set=()=>{throw Error("Can not rewrite read-only method '"+a+"'")})}})},tR=(e,t)=>{let a={},o=r=>{r.forEach(l=>{a[l]=!0})};return Yr(e)?o(e):o(String(e).split(t)),a},aR=()=>{},oR=(e,t)=>e!=null&&Number.isFinite(e=+e)?e:t;function rR(e){return!!(e&&oa(e.append)&&e[Sx]==="FormData"&&e[Qs])}var lR=e=>{let t=new WeakSet,a=o=>{if(hn(o)){if(t.has(o))return;if(pn(o))return o;if(!("toJSON"in o)){t.add(o);let r;if(D1(o)){r=[];for(let l of o){let n=a(l);!Kr(n)&&r.push(n)}}else r=Yr(o)?[]:{},Ws(o,(l,n)=>{let s=a(l);!Kr(s)&&(r[n]=s)});return t.delete(o),r}}return o};return a(e)},nR=Da("AsyncFunction"),sR=e=>e&&(hn(e)||oa(e))&&oa(e.then)&&oa(e.catch),Ax=((e,t)=>e?setImmediate:t?((a,o)=>(Wr.addEventListener("message",({source:r,data:l})=>{r===Wr&&l===a&&o.length&&o.shift()()},!1),r=>{o.push(r),Wr.postMessage(a,"*")}))(`axios@${Math.random()}`,[]):a=>setTimeout(a))(typeof setImmediate=="function",oa(Wr.postMessage)),uR=typeof queueMicrotask<"u"?queueMicrotask.bind(Wr):typeof process<"u"&&process.nextTick||Ax,Tx=e=>e!=null&&oa(e[Qs]),iR=e=>e!=null&&Xs(e,Qs)&&Tx(e),v={isArray:Yr,isArrayBuffer:Lx,isBuffer:pn,isFormData:B1,isArrayBufferView:x1,isString:S1,isNumber:Cx,isBoolean:L1,isObject:hn,isPlainObject:Sc,isEmptyObject:C1,isReadableStream:N1,isRequest:U1,isResponse:q1,isHeaders:z1,isUndefined:Kr,isDate:I1,isFile:w1,isReactNativeBlob:R1,isReactNative:A1,isBlob:T1,isRegExp:$1,isFunction:oa,isStream:M1,isURLSearchParams:P1,isTypedArray:Q1,isFileList:E1,forEach:Ws,merge:lp,extend:H1,trim:_1,stripBOM:F1,inherits:G1,toFlatObject:V1,kindOf:np,kindOfTest:Da,endsWith:j1,toArray:X1,forEachEntry:W1,matchAll:Y1,isHTMLForm:K1,hasOwnProperty:Lc,hasOwnProp:Lc,hasOwnInPrototypeChain:Xs,getSafeProp:b1,reduceDescriptors:Rx,freezeMethods:eR,toObjectSet:tR,toCamelCase:Z1,noop:aR,toFiniteNumber:oR,findKey:Ix,global:Wr,isContextDefined:wx,isSpecCompliantForm:rR,toJSONObject:lR,isAsyncFn:nR,isThenable:sR,setImmediate:Ax,asap:uR,isIterable:Tx,isSafeIterable:iR};var cR=v.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),Ex=e=>{let t={},a,o,r;return e&&e.split(`
`).forEach(function(n){r=n.indexOf(":"),a=n.substring(0,r).trim().toLowerCase(),o=n.substring(r+1).trim();let s=v.hasOwnProp(t,a);!a||s&&v.hasOwnProp(cR,a)||(a==="set-cookie"?s?t[a].push(o):t[a]=[o]:t[a]=s?t[a]+", "+o:o)}),t};function dR(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}var fR=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),mR=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function sp(e,t){return v.isArray(e)?e.map(a=>sp(a,t)):dR(String(e).replace(t,""))}var Dx=e=>sp(e,fR),pR=e=>sp(e,mR);function Ic(e){let t=Object.create(null);return v.forEach(e.toJSON(),(a,o)=>{t[o]=pR(a)}),t}var Mx=Symbol("internals");function Ys(e){return e&&String(e).trim().toLowerCase()}function wc(e){return e===!1||e==null?e:v.isArray(e)?e.map(wc):Dx(String(e))}function hR(e){let t=Object.create(null),a=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,o;for(;o=a.exec(e);)t[o[1]]=o[2];return t}var gR=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function up(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}function kR(e){let t=e.length-1;if(t<1||e.charCodeAt(0)!==34||e.charCodeAt(t)!==34)return e;let a="";for(let o=1;o<t;o++){let r=e.charCodeAt(o);if(r===34||r===92&&(o+=1,o>=t))return e;a+=e[o]}return a}function yR(e){let t=Object.create(null),a=String(e),o=0,r=!1,l=!1;function n(s){let u=up(a.slice(o,s)),i=u.indexOf("=");if(i<1)return;let d=up(u.slice(0,i));if(!gR.test(d))return;let p=d.toLowerCase();if(p==="__proto__"||p==="constructor"||p==="prototype")return;let f=up(u.slice(i+1));t[p]=kR(f)}for(let s=0;s<a.length;s++){let u=a.charCodeAt(s);r?l?l=!1:u===92?l=!0:u===34&&(r=!1):u===34?r=!0:(u===44||u===59)&&(n(s),o=s+1)}return n(a.length),t}var vR=e=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(e.trim());function ip(e,t,a,o,r){if(v.isFunction(o))return o.call(this,t,a);if(r&&(t=a),!!v.isString(t)){if(v.isString(o))return t.indexOf(o)!==-1;if(v.isRegExp(o))return o.test(t)}}function bR(e){return e.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(t,a,o)=>a.toUpperCase()+o)}function xR(e,t){let a=v.toCamelCase(" "+t);["get","set","has"].forEach(o=>{Object.defineProperty(e,o+a,{__proto__:null,value:function(r,l,n){return this[o].call(this,t,r,l,n)},configurable:!0})})}var gn=class{constructor(t){t&&this.set(t)}set(t,a,o){let r=this;function l(s,u,i){let d=Ys(u);if(!d)return;let p=v.findKey(r,d);(!p||r[p]===void 0||i===!0||i===void 0&&r[p]!==!1)&&(r[p||u]=wc(s))}let n=(s,u)=>v.forEach(s,(i,d)=>l(i,d,u));if(v.isPlainObject(t)||t instanceof this.constructor)n(t,a);else if(v.isString(t)&&(t=t.trim())&&!vR(t))n(Ex(t),a);else if(v.isObject(t)&&v.isSafeIterable(t)){let s=Object.create(null),u,i;for(let d of t){if(!v.isArray(d))throw new TypeError("Object iterator must return a key-value pair");i=d[0],v.hasOwnProp(s,i)?(u=s[i],s[i]=v.isArray(u)?[...u,d[1]]:[u,d[1]]):s[i]=d[1]}n(s,a)}else t!=null&&l(a,t,o);return this}get(t,a){if(t=Ys(t),t){let o=v.findKey(this,t);if(o){let r=this[o];if(!a)return r;if(a===!0)return hR(r);if(v.isFunction(a))return a.call(this,r,o);if(v.isRegExp(a))return a.exec(r);throw new TypeError("parser must be boolean|regexp|function")}}}has(t,a){if(t=Ys(t),t){let o=v.findKey(this,t);return!!(o&&this[o]!==void 0&&(!a||ip(this,this[o],o,a)))}return!1}delete(t,a){let o=this,r=!1;function l(n){if(n=Ys(n),n){let s=v.findKey(o,n);s&&(!a||ip(o,o[s],s,a))&&(delete o[s],r=!0)}}return v.isArray(t)?t.forEach(l):l(t),r}clear(t){let a=Object.keys(this),o=a.length,r=!1;for(;o--;){let l=a[o];(!t||ip(this,this[l],l,t,!0))&&(delete this[l],r=!0)}return r}normalize(t){let a=this,o={};return v.forEach(this,(r,l)=>{let n=v.findKey(o,l);if(n){a[n]=wc(r),delete a[l];return}let s=t?bR(l):String(l).trim();s!==l&&delete a[l],a[s]=wc(r),o[s]=!0}),this}concat(...t){return this.constructor.concat(this,...t)}toJSON(t){let a=Object.create(null);return v.forEach(this,(o,r)=>{o!=null&&o!==!1&&(a[r]=t&&v.isArray(o)?o.join(", "):o)}),a}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([t,a])=>t+": "+a).join(`
`)}getSetCookie(){let t=this.get("set-cookie");return v.isArray(t)?t:t==null||t===!1?[]:[t]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(t){return t instanceof this?t:new this(t)}static parseParameters(t){return yR(t)}static concat(t,...a){let o=new this(t);return a.forEach(r=>o.set(r)),o}static accessor(t){let o=(this[Mx]=this[Mx]={accessors:{}}).accessors,r=this.prototype;function l(n){let s=Ys(n);o[s]||(xR(r,n),o[s]=!0)}return v.isArray(t)?t.forEach(l):l(t),this}};gn.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);v.reduceDescriptors(gn.prototype,({value:e},t)=>{let a=t[0].toUpperCase()+t.slice(1);return{get:()=>e,set(o){this[a]=o}}});v.freezeMethods(gn);var Ke=gn;var Ks="[REDACTED ****]";function SR(e){if(v.hasOwnProp(e,"toJSON"))return!0;let t=Object.getPrototypeOf(e);for(;t&&t!==Object.prototype;){if(v.hasOwnProp(t,"toJSON"))return!0;t=Object.getPrototypeOf(t)}return!1}function LR(e,t){let a=new Set(t.map(l=>String(l).toLowerCase())),o=[],r=l=>{if(l===null||typeof l!="object"||v.isBuffer(l))return l;if(o.indexOf(l)!==-1)return;l instanceof Ke&&(l=l.toJSON()),o.push(l);let n;if(v.isArray(l))n=[],l.forEach((s,u)=>{let i=r(s);v.isUndefined(i)||(n[u]=i)});else{if(!v.isPlainObject(l)&&SR(l))return o.pop(),l;n=Object.create(null);for(let[s,u]of Object.entries(l)){let i=a.has(s.toLowerCase())?Ks:r(u);v.isUndefined(i)||(n[s]=i)}}return o.pop(),n};return r(e)}function Ox(e){try{return String(e)}catch{return""}}function CR(e){return e.errors.map(a=>{try{return a&&a.message?Ox(a.message):Ox(a)}catch{return""}}).filter(Boolean).join("; ")||e.name||"AggregateError"}var Bt=class e extends Error{static from(t,a,o,r,l,n){let s=t.message;!s&&v.isArray(t.errors)&&t.errors.length&&(s=CR(t));let u=new e(s,a||t.code,o,r,l);return Object.defineProperty(u,"cause",{__proto__:null,value:t,writable:!0,enumerable:!1,configurable:!0}),u.name=t.name,t.status!=null&&u.status==null&&(u.status=t.status),n&&Object.assign(u,n),u}constructor(t,a,o,r,l){super(t),Object.defineProperty(this,"message",{__proto__:null,value:t,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,a&&(this.code=a),o&&(this.config=o),r&&(this.request=r),l&&(this.response=l,this.status=l.status)}toJSON(){let t=this.config,a=t&&v.hasOwnProp(t,"redact")?t.redact:void 0,o=v.isArray(a)&&a.length>0?LR(t,a):v.toJSONObject(t);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:o,code:this.code,status:this.status}}};Bt.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";Bt.ERR_BAD_OPTION="ERR_BAD_OPTION";Bt.ECONNABORTED="ECONNABORTED";Bt.ETIMEDOUT="ETIMEDOUT";Bt.ECONNREFUSED="ECONNREFUSED";Bt.ERR_NETWORK="ERR_NETWORK";Bt.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";Bt.ERR_DEPRECATED="ERR_DEPRECATED";Bt.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";Bt.ERR_BAD_REQUEST="ERR_BAD_REQUEST";Bt.ERR_CANCELED="ERR_CANCELED";Bt.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";Bt.ERR_INVALID_URL="ERR_INVALID_URL";Bt.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var P=Bt;var ur=null;var fp=100;function dp(e){return v.isPlainObject(e)||v.isArray(e)}function Bx(e){return v.endsWith(e,"[]")?e.slice(0,-2):e}function cp(e,t,a){return e?e.concat(t).map(function(r,l){return r=Bx(r),!a&&l?"["+r+"]":r}).join(a?".":""):t}function IR(e){return v.isArray(e)&&!e.some(dp)}var wR=v.toFlatObject(v,{},null,function(t){return/^is[A-Z]/.test(t)});function RR(e,t,a){if(!v.isObject(e))throw new TypeError("target must be an object");t=t||new(ur||FormData),a=v.toFlatObject(a,{metaTokens:!0,dots:!1,indexes:!1},!1,function(m,h){return!v.isUndefined(h[m])});let o=a.metaTokens,r=a.visitor||L,l=a.dots,n=a.indexes,s=a.Blob||typeof Blob<"u"&&Blob,u=a.maxDepth===void 0?fp:a.maxDepth,i=s&&v.isSpecCompliantForm(t),d=[];if(!v.isFunction(r))throw new TypeError("visitor must be a function");function p(c){if(c===null)return"";if(v.isDate(c))return c.toISOString();if(v.isBoolean(c))return c.toString();if(!i&&v.isBlob(c))throw new P("Blob is not supported. Use a Buffer instead.");if(v.isArrayBuffer(c)||v.isTypedArray(c)){if(i&&typeof s=="function")return new s([c]);if(ur&&ur.isBufferAvailable())return ur.from(c);throw new P("Blob is not supported. Use a Buffer instead.",P.ERR_NOT_SUPPORT)}return c}function f(c){if(c>u)throw new P("Object is too deeply nested ("+c+" levels). Max depth: "+u,P.ERR_FORM_DATA_DEPTH_EXCEEDED)}function g(c,m){if(u===1/0)return JSON.stringify(c);let h=[];return JSON.stringify(c,function(k,R){if(!v.isObject(R))return R;for(;h.length&&h[h.length-1]!==this;)h.pop();return h.push(R),f(m+h.length-1),R})}function L(c,m,h){let x=c;if(v.isReactNative(t)&&v.isReactNativeBlob(c))return t.append(cp(h,m,l),p(c)),!1;if(c&&!h&&typeof c=="object"){if(v.endsWith(m,"{}"))m=o?m:m.slice(0,-2),c=g(c,1);else if(v.isArray(c)&&IR(c)||(v.isFileList(c)||v.endsWith(m,"[]"))&&(x=v.toArray(c)))return m=Bx(m),x.forEach(function(R,I){!(v.isUndefined(R)||R===null)&&t.append(n===!0?cp([m],I,l):n===null?m:m+"[]",p(R))}),!1}return dp(c)?!0:(t.append(cp(h,m,l),p(c)),!1)}let y=Object.assign(wR,{defaultVisitor:L,convertValue:p,isVisitable:dp});function S(c,m,h=0){if(!v.isUndefined(c)){if(f(h),d.indexOf(c)!==-1)throw new Error("Circular reference detected in "+m.join("."));d.push(c),v.forEach(c,function(k,R){(!(v.isUndefined(k)||k===null)&&r.call(t,k,v.isString(R)?R.trim():R,m,y))===!0&&S(k,m?m.concat(R):[R],h+1)}),d.pop()}}if(!v.isObject(e))throw new TypeError("data must be an object");return S(e),t}var ir=RR;function Px(e){let t={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(e).replace(/[!'()~]|%20/g,function(o){return t[o]})}function Nx(e,t){this._pairs=[],e&&ir(e,this,t)}var Ux=Nx.prototype;Ux.append=function(t,a){this._pairs.push([t,a])};Ux.toString=function(t){let a=t?o=>t.call(this,o,Px):Px;return this._pairs.map(function(r){return a(r[0])+"="+a(r[1])},"").join("&")};var Rc=Nx;function AR(e){return encodeURIComponent(e).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function Zs(e,t,a){if(!t)return e;e=e||"";let o=v.isFunction(a)?{serialize:a}:a,r=v.getSafeProp(o,"encode")||AR,l=v.getSafeProp(o,"serialize"),n;if(l?n=l(t,o):n=v.isURLSearchParams(t)?t.toString():new Rc(t,o).toString(r),n){let s=e.indexOf("#");s!==-1&&(e=e.slice(0,s)),e+=(e.indexOf("?")===-1?"?":"&")+n}return e}var mp=class{constructor(){this.handlers=[]}use(t,a,o){return this.handlers.push({fulfilled:t,rejected:a,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(t){this.handlers[t]&&(this.handlers[t]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(t){v.forEach(this.handlers,function(o){o!==null&&t(o)})}},pp=mp;var kn={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0};var qx=typeof URLSearchParams<"u"?URLSearchParams:Rc;var zx=typeof FormData<"u"?FormData:null;var _x=typeof Blob<"u"?Blob:null;var Hx={isBrowser:!0,classes:{URLSearchParams:qx,FormData:zx,Blob:_x},protocols:["http","https","file","blob","url","data"]};var kp={};TL(kp,{hasBrowserEnv:()=>gp,hasStandardBrowserEnv:()=>TR,hasStandardBrowserWebWorkerEnv:()=>ER,navigator:()=>hp,origin:()=>DR});var gp=typeof window<"u"&&typeof document<"u",hp=typeof navigator=="object"&&navigator||void 0,TR=gp&&(!hp||["ReactNative","NativeScript","NS"].indexOf(hp.product)<0),ER=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",DR=gp&&window.location.href||"http://localhost";var Ge={...kp,...Hx};function yp(e,t){return ir(e,new Ge.classes.URLSearchParams,{visitor:function(a,o,r,l){return Ge.isNode&&v.isBuffer(a)?(this.append(o,a.toString("base64")),!1):l.defaultVisitor.apply(this,arguments)},...t})}var Fx=fp;function Gx(e){if(e>Fx)throw new P("FormData field is too deeply nested ("+e+" levels). Max depth: "+Fx,P.ERR_FORM_DATA_DEPTH_EXCEEDED)}function MR(e){let t=[],a=/[^.[\]]+|\[([^.[\]]*)]/g,o;for(;(o=a.exec(e))!==null;)Gx(t.length),t.push(o[0]==="[]"?"":o[1]||o[0]);return t}function OR(e){let t={},a=Object.keys(e),o,r=a.length,l;for(o=0;o<r;o++)l=a[o],t[l]=e[l];return t}function BR(e){function t(a,o,r,l){Gx(l);let n=a[l++];if(n==="__proto__")return!0;let s=Number.isFinite(+n),u=l>=a.length;return n=!n&&v.isArray(r)?r.length:n,u?(v.hasOwnProp(r,n)?r[n]=v.isArray(r[n])?r[n].concat(o):[r[n],o]:r[n]=o,!s):((!v.hasOwnProp(r,n)||!v.isObject(r[n]))&&(r[n]=[]),t(a,o,r[n],l)&&v.isArray(r[n])&&(r[n]=OR(r[n])),!s)}if(v.isFormData(e)&&v.isFunction(e.entries)){let a={};return v.forEachEntry(e,(o,r)=>{t(MR(o),r,a,0)}),a}return null}var Ac=BR;var yn=(e,t)=>e!=null&&v.hasOwnProp(e,t)?e[t]:void 0;function PR(e,t,a){if(v.isString(e))try{return(t||JSON.parse)(e),v.trim(e)}catch(o){if(o.name!=="SyntaxError")throw o}return(a||JSON.stringify)(e)}var vp={transitional:kn,adapter:["xhr","http","fetch"],transformRequest:[function(t,a){let o=a.getContentType()||"",r=o.indexOf("application/json")>-1,l=v.isObject(t);if(l&&v.isHTMLForm(t)&&(t=new FormData(t)),v.isFormData(t))return r?JSON.stringify(Ac(t)):t;if(v.isArrayBuffer(t)||v.isBuffer(t)||v.isStream(t)||v.isFile(t)||v.isBlob(t)||v.isReadableStream(t))return t;if(v.isArrayBufferView(t))return t.buffer;if(v.isURLSearchParams(t))return a.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),t.toString();let s;if(l){let u=yn(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return yp(t,u).toString();if((s=v.isFileList(t))||o.indexOf("multipart/form-data")>-1){let i=yn(this,"env"),d=i&&i.FormData;return ir(s?{"files[]":t}:t,d&&new d,u)}}return l||r?(a.setContentType("application/json",!1),PR(t)):t}],transformResponse:[function(t){let a=yn(this,"transitional")||vp.transitional,o=a&&a.forcedJSONParsing,r=yn(this,"responseType"),l=r==="json";if(v.isResponse(t)||v.isReadableStream(t))return t;if(t&&v.isString(t)&&(o&&!r||l)){let s=!(a&&a.silentJSONParsing)&&l;try{return JSON.parse(t,yn(this,"parseReviver"))}catch(u){if(s)throw u.name==="SyntaxError"?P.from(u,P.ERR_BAD_RESPONSE,this,null,yn(this,"response")):u}}return t}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:Ge.classes.FormData,Blob:Ge.classes.Blob},validateStatus:function(t){return t>=200&&t<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};v.forEach(["delete","get","head","post","put","patch","query"],e=>{vp.headers[e]={}});var vn=vp;function Js(e,t){let a=this||vn,o=t||a,r=Ke.from(o.headers),l=o.data;return v.forEach(e,function(s){l=s.call(a,l,r.normalize(),t?t.status:void 0)}),r.normalize(),l}function $s(e){return!!(e&&e.__CANCEL__)}var bp=class extends P{constructor(t,a,o){super(t??"canceled",P.ERR_CANCELED,a,o),this.name="CanceledError",this.__CANCEL__=!0}},to=bp;function eu(e,t,a){let o=a.config.validateStatus;!a.status||!o||o(a.status)?e(a):t(new P("Request failed with status code "+a.status,a.status>=400&&a.status<500?P.ERR_BAD_REQUEST:P.ERR_BAD_RESPONSE,a.config,a.request,a))}function xp(e){let t=/^([-+\w]{1,25}):(?:\/\/)?/.exec(e);return t&&t[1]||""}function NR(e,t){e=e||10;let a=new Array(e),o=new Array(e),r=0,l=0,n;return t=t!==void 0?t:1e3,function(u){let i=Date.now(),d=o[l];n||(n=i),a[r]=u,o[r]=i;let p=l,f=0;for(;p!==r;)f+=a[p++],p=p%e;if(r=(r+1)%e,r===l&&(l=(l+1)%e),i-n<t)return;let g=d&&i-d;return g?Math.round(f*1e3/g):void 0}}var Vx=NR;function UR(e,t){let a=0,o=1e3/t,r,l,n=(i,d=Date.now())=>{a=d,r=null,l&&(clearTimeout(l),l=null),e(...i)};return[(...i)=>{let d=Date.now(),p=d-a;p>=o?n(i,d):(r=i,l||(l=setTimeout(()=>{l=null,n(r)},o-p)))},()=>r&&n(r)]}var jx=UR;var bn=(e,t,a=3)=>{let o=0,r=Vx(50,250);return jx(l=>{if(!l||typeof l.loaded!="number")return;let n=l.loaded,s=l.lengthComputable?l.total:void 0,u=Math.max(0,s!=null?Math.min(n,s):n),i=Math.max(0,u-o),d=r(i);o=Math.max(o,u);let p={loaded:u,total:s,progress:s?u/s:void 0,bytes:i,rate:d||void 0,estimated:d&&s?(s-u)/d:void 0,event:l,lengthComputable:s!=null,[t?"download":"upload"]:!0};e(p)},a)},Sp=(e,t)=>{let a=e!=null;return[o=>t[0]({lengthComputable:a,total:e,loaded:o}),t[1]]},Lp=(e,t=v.asap)=>(...a)=>t(()=>e(...a));var Xx=Ge.hasStandardBrowserEnv?((e,t)=>a=>(a=new URL(a,Ge.origin),e.protocol===a.protocol&&e.host===a.host&&(t||e.port===a.port)))(new URL(Ge.origin),Ge.navigator&&/(msie|trident)/i.test(Ge.navigator.userAgent)):()=>!0;var Qx=Ge.hasStandardBrowserEnv?{write(e,t,a,o,r,l,n){if(typeof document>"u")return;let s=[`${e}=${encodeURIComponent(t)}`];v.isNumber(a)&&s.push(`expires=${new Date(a).toUTCString()}`),v.isString(o)&&s.push(`path=${o}`),v.isString(r)&&s.push(`domain=${r}`),l===!0&&s.push("secure"),v.isString(n)&&s.push(`SameSite=${n}`),document.cookie=s.join("; ")},read(e){if(typeof document>"u")return null;let t=document.cookie.split(";");for(let a=0;a<t.length;a++){let o=t[a].replace(/^\s+/,""),r=o.indexOf("=");if(r!==-1&&o.slice(0,r)===e)try{return decodeURIComponent(o.slice(r+1))}catch{return o.slice(r+1)}}return null},remove(e){this.write(e,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function Cp(e){return typeof e!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(e)}function Ip(e,t){if(!t)return e;let a=e.length;for(;a>0&&e.charCodeAt(a-1)===47;)a--;return e.slice(0,a)+"/"+t.replace(/^\/+/,"")}var qR=/^https?:(?!\/\/)/i,zR=/[\t\n\r]/g;function _R(e){let t=0;for(;t<e.length&&e.charCodeAt(t)<=32;)t++;return e.slice(t)}function HR(e){return _R(e).replace(zR,"")}function FR(e){return e&&e.replace(/(^|&)([^=&]*=)?[^&]+/g,(t,a,o="")=>`${a}${o}${Ks}`)}function GR(e){let t=e.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Ks}@`),a=t.indexOf("#"),r=(a===-1?t:t.slice(0,a)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Ks}`);return a===-1?r:`${r}#${FR(t.slice(a+1))}`}function Wx(e,t){if(typeof e=="string"){let a=HR(e);if(qR.test(a))throw new P(`Invalid URL ${JSON.stringify(GR(a))}: missing "//" after protocol`,P.ERR_INVALID_URL,t)}}function tu(e,t,a,o){Wx(t,o);let r=!Cp(t);return e&&(r||a===!1)?(Wx(e,o),Ip(e,t)):t}var Yx=e=>e instanceof Ke?{...e}:e,VR=e=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(e).concat(Object.getOwnPropertySymbols(e).filter(t=>Object.getOwnPropertyDescriptor(e,t).enumerable)):Object.keys(e);function Ga(e,t){e=e||{},t=t||{};let a=Object.create(null);Object.defineProperty(a,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function o(d,p,f,g){return v.isPlainObject(d)&&v.isPlainObject(p)?v.merge.call({caseless:g},d,p):v.isPlainObject(p)?v.merge({},p):v.isArray(p)?p.slice():p}function r(d,p,f,g){if(v.isUndefined(p)){if(!v.isUndefined(d))return o(void 0,d,f,g)}else return o(d,p,f,g)}function l(d,p){if(!v.isUndefined(p))return o(void 0,p)}function n(d,p){if(v.isUndefined(p)){if(!v.isUndefined(d))return o(void 0,d)}else return o(void 0,p)}function s(d){let p=v.hasOwnProp(t,"transitional")?t.transitional:void 0;if(!v.isUndefined(p))if(v.isPlainObject(p)){if(v.hasOwnProp(p,d))return p[d]}else return;let f=v.hasOwnProp(e,"transitional")?e.transitional:void 0;if(v.isPlainObject(f)&&v.hasOwnProp(f,d))return f[d]}function u(d,p,f){if(v.hasOwnProp(t,f))return o(d,p);if(v.hasOwnProp(e,f))return o(void 0,d)}let i={url:l,method:l,data:l,baseURL:n,transformRequest:n,transformResponse:n,paramsSerializer:n,timeout:n,timeoutMessage:n,withCredentials:n,withXSRFToken:n,adapter:n,responseType:n,xsrfCookieName:n,xsrfHeaderName:n,onUploadProgress:n,onDownloadProgress:n,decompress:n,maxContentLength:n,maxBodyLength:n,beforeRedirect:n,transport:n,httpAgent:n,httpsAgent:n,cancelToken:n,socketPath:n,allowedSocketPaths:n,responseEncoding:n,validateStatus:u,headers:(d,p,f)=>r(Yx(d),Yx(p),f,!0)};return v.forEach(VR({...e,...t}),function(p){if(p==="__proto__"||p==="constructor"||p==="prototype")return;let f=v.hasOwnProp(i,p)?i[p]:r,g=v.hasOwnProp(e,p)?e[p]:void 0,L=v.hasOwnProp(t,p)?t[p]:void 0,y=f(g,L,p);v.isUndefined(y)&&f!==u||(a[p]=y)}),v.hasOwnProp(t,"validateStatus")&&v.isUndefined(t.validateStatus)&&s("validateStatusUndefinedResolves")===!1&&(v.hasOwnProp(e,"validateStatus")?a.validateStatus=o(void 0,e.validateStatus):delete a.validateStatus),a}var jR=["content-type","content-length"];function wp(e,t,a){if(a!=="content-only"){e.set(t);return}Object.entries(t||{}).forEach(([o,r])=>{jR.includes(o.toLowerCase())&&e.set(o,r)})}var XR=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16)));function QR(e){let t=Ga({},e),a=f=>v.hasOwnProp(t,f)?t[f]:void 0,o=a("data"),r=a("withXSRFToken"),l=a("xsrfHeaderName"),n=a("xsrfCookieName"),s=a("headers"),u=a("auth"),i=a("baseURL"),d=a("allowAbsoluteUrls"),p=a("url");if(t.headers=s=Ke.from(s),t.url=Zs(tu(i,p,d,t),a("params"),a("paramsSerializer")),u){let f=v.getSafeProp(u,"username")||"",g=v.getSafeProp(u,"password")||"";try{s.set("Authorization","Basic "+btoa(f+":"+(g?XR(g):"")))}catch(L){throw P.from(L,P.ERR_BAD_OPTION_VALUE,e)}}if(v.isFormData(o)&&(Ge.hasStandardBrowserEnv||Ge.hasStandardBrowserWebWorkerEnv||v.isReactNative(o)?s.setContentType(void 0):v.isFunction(o.getHeaders)&&wp(s,o.getHeaders(),a("formDataHeaderPolicy"))),Ge.hasStandardBrowserEnv&&(v.isFunction(r)&&(r=r(t)),r===!0||r==null&&Xx(t.url))){let g=l&&n&&Qx.read(n);g&&s.set(l,g)}return t}var Tc=QR;var WR=typeof XMLHttpRequest<"u",Kx=WR&&function(e){return new Promise(function(a,o){let r=Tc(e),l=r.data,n=Ke.from(r.headers).normalize(),{responseType:s,onUploadProgress:u,onDownloadProgress:i}=r,d,p,f,g,L;function y(){g&&g(),L&&L(),r.cancelToken&&r.cancelToken.unsubscribe(d),r.signal&&r.signal.removeEventListener("abort",d)}let S=new XMLHttpRequest;S.open(r.method.toUpperCase(),r.url,!0),S.timeout=r.timeout;function c(){if(!S)return;let h=Ke.from("getAllResponseHeaders"in S&&S.getAllResponseHeaders()),k={data:!s||s==="text"||s==="json"?S.responseText:S.response,status:S.status,statusText:S.statusText,headers:h,config:e,request:S};eu(function(I){a(I),y()},function(I){o(I),y()},k),S=null}"onloadend"in S?S.onloadend=c:S.onreadystatechange=function(){!S||S.readyState!==4||S.status===0&&!(S.responseURL&&S.responseURL.startsWith("file:"))||setTimeout(c)},S.onabort=function(){S&&(o(new P("Request aborted",P.ECONNABORTED,e,S)),y(),S=null)},S.onerror=function(x){let k=x&&x.message?x.message:"Network Error",R=new P(k,P.ERR_NETWORK,e,S);R.event=x||null,o(R),y(),S=null},S.ontimeout=function(){let x=r.timeout?"timeout of "+r.timeout+"ms exceeded":"timeout exceeded",k=r.transitional||kn;r.timeoutErrorMessage&&(x=r.timeoutErrorMessage),o(new P(x,k.clarifyTimeoutError?P.ETIMEDOUT:P.ECONNABORTED,e,S)),y(),S=null},l===void 0&&n.setContentType(null),"setRequestHeader"in S&&v.forEach(Ic(n),function(x,k){S.setRequestHeader(k,x)}),v.isUndefined(r.withCredentials)||(S.withCredentials=!!r.withCredentials),s&&s!=="json"&&(S.responseType=r.responseType),i&&([f,L]=bn(i,!0),S.addEventListener("progress",f)),u&&S.upload&&([p,g]=bn(u),S.upload.addEventListener("progress",p),S.upload.addEventListener("loadend",g)),(r.cancelToken||r.signal)&&(d=h=>{S&&(o(!h||h.type?new to(null,e,S):h),S.abort(),y(),S=null)},r.cancelToken&&r.cancelToken.subscribe(d),r.signal&&(r.signal.aborted?d():r.signal.addEventListener("abort",d)));let m=xp(r.url);if(m&&!Ge.protocols.includes(m)){o(new P("Unsupported protocol "+m+":",P.ERR_BAD_REQUEST,e)),y();return}S.send(l||null)})};var YR=(e,t)=>{if(e=e?e.filter(Boolean):[],!t&&!e.length)return;let a=new AbortController,o=!1,r=function(u){if(!o){o=!0,n();let i=u instanceof Error?u:this.reason;a.abort(i instanceof P?i:new to(i instanceof Error?i.message:i))}},l=t&&setTimeout(()=>{l=null,r(new P(`timeout of ${t}ms exceeded`,P.ETIMEDOUT))},t),n=()=>{e&&(l&&clearTimeout(l),l=null,e.forEach(u=>{u.unsubscribe?u.unsubscribe(r):u.removeEventListener("abort",r)}),e=null)};e.forEach(u=>{if(!o){if(u.aborted){r.call(u);return}u.addEventListener("abort",r,{once:!0})}});let{signal:s}=a;return s.unsubscribe=()=>v.asap(n),s},Zx=YR;var KR=function*(e,t){let a=e.byteLength;if(!t||a<t){yield e;return}let o=0,r;for(;o<a;)r=o+t,yield e.slice(o,r),o=r},ZR=async function*(e,t){for await(let a of JR(e))yield*KR(a,t)},JR=async function*(e){if(e[Symbol.asyncIterator]){yield*e;return}let t=e.getReader();try{for(;;){let{done:a,value:o}=await t.read();if(a)break;yield o}}finally{await t.cancel()}},Rp=(e,t,a,o)=>{let r=ZR(e,t),l=0,n,s=u=>{n||(n=!0,o&&o(u))};return new ReadableStream({async pull(u){try{let{done:i,value:d}=await r.next();if(i){s(),u.close();return}let p=d.byteLength;if(a){let f=l+=p;a(f)}u.enqueue(new Uint8Array(d))}catch(i){throw s(i),i}},cancel(u){return s(u),r.return()}},{highWaterMark:2})};var Jx=e=>e>=48&&e<=57||e>=65&&e<=70||e>=97&&e<=102,eS=(e,t,a)=>t+2<a&&Jx(e.charCodeAt(t+1))&&Jx(e.charCodeAt(t+2)),$x=e=>e<=57?e-48:(e&223)-55,$R=e=>e>=65&&e<=90||e>=97&&e<=122||e>=48&&e<=57||e===43||e===47||e===45||e===95,eA=e=>e===9||e===10||e===12||e===13||e===32,tA=e=>{let t=Math.floor(e/4),a=e%4;return t*3+(a===2?1:a===3?2:0)},aA=e=>{let t=e.length,a=0;return t>0&&e.charCodeAt(t-1)===61&&(a++,t>1&&e.charCodeAt(t-2)===61&&a++),Math.floor((t-a)*3/4)},oA=e=>{let t=e.length,a=0,o=0,r=!1;for(let l=0;l<t;l++){let n=e.charCodeAt(l);if(n===37&&eS(e,l,t)&&(n=$x(e.charCodeAt(l+1))*16+$x(e.charCodeAt(l+2)),l+=2),!eA(n)){if(n===61){o++;continue}if(!$R(n)||o>0){r=!0;continue}a++}}return r||o>2||o>0&&(a+o)%4!==0||a%4===1?aA(e):tA(a)},rA=(e,t)=>{if(!e||typeof e!="string"||!e.startsWith("data:"))return 0;let a=e.indexOf(",");if(a<0)return 0;let o=e.slice(5,a),r=e.slice(a+1);if(/;base64/i.test(o))return t(r);let n=0;for(let s=0,u=r.length;s<u;s++){let i=r.charCodeAt(s);if(i===37&&eS(r,s,u))n+=1,s+=2;else if(i<128)n+=1;else if(i<2048)n+=2;else if(i>=55296&&i<=56319&&s+1<u){let d=r.charCodeAt(s+1);d>=56320&&d<=57343?(n+=4,s++):n+=3}else n+=3}return n};function Ap(e){let t=typeof e=="string"?e.indexOf("#"):-1;return rA(t===-1?e:e.slice(0,t),oA)}var xn="1.19.0";var tS=64*1024,{isFunction:Ec}=v,lA=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16))),aS=e=>{if(!v.isString(e))return e;try{return decodeURIComponent(e)}catch{return e}},oS=(e,...t)=>{try{return!!e(...t)}catch{return!1}},nA=e=>{let t=e.indexOf("://"),a=e;return t!==-1&&(a=a.slice(t+3)),a.includes("@")||a.includes(":")},sA=e=>{let t=v.global!==void 0&&v.global!==null?v.global:globalThis,{ReadableStream:a,TextEncoder:o}=t;e=v.merge.call({skipUndefined:!0},{Request:t.Request,Response:t.Response},e);let{fetch:r,Request:l,Response:n}=e,s=r?Ec(r):typeof fetch=="function",u=Ec(l),i=Ec(n);if(!s)return!1;let d=s&&Ec(a),p=s&&(typeof o=="function"?(c=>m=>c.encode(m))(new o):async c=>new Uint8Array(await new l(c).arrayBuffer())),f=u&&d&&oS(()=>{let c=!1,m=new l(Ge.origin,{body:new a,method:"POST",get duplex(){return c=!0,"half"}}),h=m.headers.has("Content-Type");return m.body!=null&&m.body.cancel(),c&&!h}),g=i&&d&&oS(()=>v.isReadableStream(new n("").body)),L={stream:g&&(c=>c.body)};s&&["text","arrayBuffer","blob","formData","stream"].forEach(c=>{!L[c]&&(L[c]=(m,h)=>{let x=m&&m[c];if(x)return x.call(m);throw new P(`Response type '${c}' is not supported`,P.ERR_NOT_SUPPORT,h)})});let y=async c=>{if(c==null)return 0;if(v.isBlob(c))return c.size;if(v.isSpecCompliantForm(c))return(await new l(Ge.origin,{method:"POST",body:c}).arrayBuffer()).byteLength;if(v.isArrayBufferView(c)||v.isArrayBuffer(c))return c.byteLength;if(v.isURLSearchParams(c)&&(c=c+""),v.isString(c))return(await p(c)).byteLength},S=async(c,m)=>{let h=v.toFiniteNumber(c.getContentLength());return h??y(m)};return async c=>{let{url:m,method:h,data:x,signal:k,cancelToken:R,timeout:I,onDownloadProgress:w,onUploadProgress:B,responseType:N,headers:ee,withCredentials:J="same-origin",fetchOptions:O,maxContentLength:H,maxBodyLength:ae}=Tc(c),Q=v.isNumber(H)&&H>-1,ze=v.isNumber(ae)&&ae>-1,z=X=>v.hasOwnProp(c,X)?c[X]:void 0,Rt=r||fetch;N=N?(N+"").toLowerCase():"text";let ge=Zx([k,R&&R.toAbortSignal()],I),j=null,Ve=ge&&ge.unsubscribe&&(()=>{ge.unsubscribe()}),W,Se=null,xt=()=>new P("Request body larger than maxBodyLength limit",P.ERR_BAD_REQUEST,c,j);try{let X,Y=z("auth");if(Y){let F=v.getSafeProp(Y,"username")||"",nt=v.getSafeProp(Y,"password")||"";X={username:F,password:nt}}if(nA(m)){let F=new URL(m,Ge.origin);if(!X&&(F.username||F.password)){let nt=aS(F.username),Ie=aS(F.password);X={username:nt,password:Ie}}(F.username||F.password)&&(F.username="",F.password="",m=F.href)}if(X&&(ee.delete("authorization"),ee.set("Authorization","Basic "+btoa(lA((X.username||"")+":"+(X.password||""))))),Q&&typeof m=="string"&&m.startsWith("data:")&&Ap(m)>H)throw new P("maxContentLength size of "+H+" exceeded",P.ERR_BAD_RESPONSE,c,j);if(ze&&h!=="get"&&h!=="head"){let F=await y(x);if(typeof F=="number"&&isFinite(F)&&(W=F,F>ae))throw xt()}let rt=ze&&(v.isReadableStream(x)||v.isStream(x)),he=(F,nt,Ie)=>Rp(F,tS,$=>{if(ze&&$>ae)throw Se=xt();nt&&nt($)},Ie);if(f&&h!=="get"&&h!=="head"&&(B||rt)){if(W=W??await S(ee,x),W!==0||rt){let F=new l(m,{method:"POST",body:x,duplex:"half"}),nt;if(v.isFormData(x)&&(nt=F.headers.get("content-type"))&&ee.setContentType(nt),F.body){let[Ie,$]=B&&Sp(W,bn(Lp(B)))||[];x=he(F.body,Ie,$)}}}else if(rt&&!u&&d&&h!=="get"&&h!=="head")x=he(x);else if(rt&&u&&!f&&h!=="get"&&h!=="head")throw new P("Stream request bodies are not supported by the current fetch implementation",P.ERR_NOT_SUPPORT,c,j);v.isString(J)||(J=J?"include":"omit");let Xe=u&&"credentials"in l.prototype;if(v.isFormData(x)){let F=ee.getContentType();F&&/^multipart\/form-data/i.test(F)&&!/boundary=/i.test(F)&&ee.delete("content-type")}ee.set("User-Agent","axios/"+xn,!1);let ke={...O,signal:ge,method:h.toUpperCase(),headers:Ic(ee.normalize()),body:x,duplex:"half",credentials:Xe?J:void 0};j=u&&new l(m,ke);let ye=await(u?Rt(j,O):Rt(m,ke)),Ft=Ke.from(ye.headers);if(Q){let F=v.toFiniteNumber(Ft.getContentLength());if(F!=null&&F>H)throw new P("maxContentLength size of "+H+" exceeded",P.ERR_BAD_RESPONSE,c,j)}let lt=g&&(N==="stream"||N==="response");if(g&&ye.body&&(w||Q||lt&&Ve)){let F={};["status","statusText","headers"].forEach(_e=>{F[_e]=ye[_e]});let nt=v.toFiniteNumber(Ft.getContentLength()),[Ie,$]=w&&Sp(nt,bn(Lp(w),!0))||[],Oe=0,Je=_e=>{if(Q&&(Oe=_e,Oe>H))throw new P("maxContentLength size of "+H+" exceeded",P.ERR_BAD_RESPONSE,c,j);Ie&&Ie(_e)};ye=new n(Rp(ye.body,tS,Je,()=>{$&&$(),Ve&&Ve()}),F)}N=N||"text";let At=await L[v.findKey(L,N)||"text"](ye,c);if(Q&&!g&&!lt){let F;if(At!=null&&(typeof At.byteLength=="number"?F=At.byteLength:typeof At.size=="number"?F=At.size:typeof At=="string"&&(F=typeof o=="function"?new o().encode(At).byteLength:At.length)),typeof F=="number"&&F>H)throw new P("maxContentLength size of "+H+" exceeded",P.ERR_BAD_RESPONSE,c,j)}return!lt&&Ve&&Ve(),await new Promise((F,nt)=>{eu(F,nt,{data:At,headers:Ke.from(ye.headers),status:ye.status,statusText:ye.statusText,config:c,request:j})})}catch(X){if(Ve&&Ve(),ge&&ge.aborted&&ge.reason instanceof P){let Y=ge.reason;throw Y.config=c,j&&(Y.request=j),X!==Y&&Object.defineProperty(Y,"cause",{__proto__:null,value:X,writable:!0,enumerable:!1,configurable:!0}),Y}if(Se)throw j&&!Se.request&&(Se.request=j),Se;if(X instanceof P)throw j&&!X.request&&(X.request=j),X;if(X&&X.name==="TypeError"&&/Load failed|fetch/i.test(X.message)){let Y=new P("Network Error",P.ERR_NETWORK,c,j,X&&X.response);throw Object.defineProperty(Y,"cause",{__proto__:null,value:X.cause||X,writable:!0,enumerable:!1,configurable:!0}),Y}throw P.from(X,X&&X.code,c,j,X&&X.response)}}},uA=new Map,Tp=e=>{let t=e&&e.env||{},{fetch:a,Request:o,Response:r}=t,l=[o,r,a],n=l.length,s=n,u,i,d=uA;for(;s--;)u=l[s],i=d.get(u),i===void 0&&d.set(u,i=s?new Map:sA(t)),d=i;return i},nM=Tp();var Ep={http:ur,xhr:Kx,fetch:{get:Tp}};v.forEach(Ep,(e,t)=>{if(e){try{Object.defineProperty(e,"name",{__proto__:null,value:t})}catch{}Object.defineProperty(e,"adapterName",{__proto__:null,value:t})}});var rS=e=>`- ${e}`,cA=e=>v.isFunction(e)||e===null||e===!1;function dA(e,t){e=v.isArray(e)?e:[e];let{length:a}=e,o,r,l={};for(let n=0;n<a;n++){o=e[n];let s;if(r=o,!cA(o)&&(r=Ep[(s=String(o)).toLowerCase()],r===void 0))throw new P(`Unknown adapter '${s}'`);if(r&&(v.isFunction(r)||(r=r.get(t))))break;l[s||"#"+n]=r}if(!r){let n=Object.entries(l).map(([u,i])=>`adapter ${u} `+(i===!1?"is not supported by the environment":"is not available in the build")),s=a?n.length>1?`since :
`+n.map(rS).join(`
`):" "+rS(n[0]):"as no adapter specified";throw new P("There is no suitable adapter to dispatch the request "+s,P.ERR_NOT_SUPPORT)}return r}var Dc={getAdapter:dA,adapters:Ep};function Dp(e){if(e.cancelToken&&e.cancelToken.throwIfRequested(),e.signal&&e.signal.aborted)throw new to(null,e)}function au(e){return Dp(e),e.headers=Ke.from(e.headers),e.data=Js.call(e,e.transformRequest),["post","put","patch"].indexOf(e.method)!==-1&&e.headers.setContentType("application/x-www-form-urlencoded",!1),Dc.getAdapter(e.adapter||vn.adapter,e)(e).then(function(o){Dp(e),e.response=o;try{o.data=Js.call(e,e.transformResponse,o)}finally{delete e.response}return o.headers=Ke.from(o.headers),o},function(o){if(!$s(o)&&(Dp(e),o&&o.response)){e.response=o.response;try{o.response.data=Js.call(e,e.transformResponse,o.response)}finally{delete e.response}o.response.headers=Ke.from(o.response.headers)}return Promise.reject(o)})}var Mc={};["object","boolean","number","function","string","symbol"].forEach((e,t)=>{Mc[e]=function(o){return typeof o===e||"a"+(t<1?"n ":" ")+e}});var lS={};Mc.transitional=function(t,a,o){function r(l,n){return"[Axios v"+xn+"] Transitional option '"+l+"'"+n+(o?". "+o:"")}return(l,n,s)=>{if(t===!1)throw new P(r(n," has been removed"+(a?" in "+a:"")),P.ERR_DEPRECATED);return a&&!lS[n]&&(lS[n]=!0,console.warn(r(n," has been deprecated since v"+a+" and will be removed in the near future"))),t?t(l,n,s):!0}};Mc.spelling=function(t){return(a,o)=>(console.warn(`${o} is likely a misspelling of ${t}`),!0)};function fA(e,t,a){if(typeof e!="object"||e===null)throw new P("options must be an object",P.ERR_BAD_OPTION_VALUE);let o=Object.keys(e),r=o.length;for(;r-- >0;){let l=o[r],n=Object.prototype.hasOwnProperty.call(t,l)?t[l]:void 0;if(n){let s=e[l],u=s===void 0||n(s,l,e);if(u!==!0)throw new P("option "+l+" must be "+u,P.ERR_BAD_OPTION_VALUE);continue}if(a!==!0)throw new P("Unknown option "+l,P.ERR_BAD_OPTION)}}var ou={assertOptions:fA,validators:Mc};var zt=ou.validators,Sn=class{constructor(t){this.defaults=t||{},this.interceptors={request:new pp,response:new pp}}async request(t,a){try{return await this._request(t,a)}catch(o){if(o instanceof Error){let r={};Error.captureStackTrace?Error.captureStackTrace(r):r=new Error;let l=(()=>{if(!r.stack)return"";let n=r.stack.indexOf(`
`);return n===-1?"":r.stack.slice(n+1)})();try{if(!o.stack)o.stack=l;else if(l){let n=l.indexOf(`
`),s=n===-1?-1:l.indexOf(`
`,n+1),u=s===-1?"":l.slice(s+1);String(o.stack).endsWith(u)||(o.stack+=`
`+l)}}catch{}}throw o}}_request(t,a){typeof t=="string"?(a=a||{},a.url=t):a=t||{},a=Ga(this.defaults,a);let{transitional:o,paramsSerializer:r,headers:l}=a;o!==void 0&&ou.assertOptions(o,{silentJSONParsing:zt.transitional(zt.boolean),forcedJSONParsing:zt.transitional(zt.boolean),clarifyTimeoutError:zt.transitional(zt.boolean),legacyInterceptorReqResOrdering:zt.transitional(zt.boolean),advertiseZstdAcceptEncoding:zt.transitional(zt.boolean),validateStatusUndefinedResolves:zt.transitional(zt.boolean)},!1),r!=null&&(v.isFunction(r)?a.paramsSerializer={serialize:r}:ou.assertOptions(r,{encode:zt.function,serialize:zt.function},!0)),a.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?a.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:a.allowAbsoluteUrls=!0),ou.assertOptions(a,{baseUrl:zt.spelling("baseURL"),withXsrfToken:zt.spelling("withXSRFToken")},!0),a.method=(a.method||this.defaults.method||"get").toLowerCase();let n=l&&v.merge(l.common,l[a.method]);l&&v.forEach(["delete","get","head","post","put","patch","query","common"],L=>{delete l[L]}),a.headers=Ke.concat(n,l);let s=[],u=!0;this.interceptors.request.forEach(function(y){if(typeof y.runWhen=="function"&&y.runWhen(a)===!1)return;u=u&&y.synchronous;let S=a.transitional||kn;S&&S.legacyInterceptorReqResOrdering?s.unshift(y.fulfilled,y.rejected):s.push(y.fulfilled,y.rejected)});let i=[];this.interceptors.response.forEach(function(y){i.push(y.fulfilled,y.rejected)});let d,p=0,f;if(!u){let L=[au.bind(this),void 0];for(L.unshift(...s),L.push(...i),f=L.length,d=Promise.resolve(a);p<f;)d=d.then(L[p++],L[p++]);return d}f=s.length;let g=a;for(;p<f;){let L=s[p++],y=s[p++];try{g=L?L(g):g}catch(S){if(!y){d=Promise.reject(S);break}try{let c=y.call(this,S);v.isThenable(c)&&(d=Promise.resolve(c).then(()=>au.call(this,g)))}catch(c){d=Promise.reject(c)}break}}if(!d)try{d=au.call(this,g)}catch(L){d=Promise.reject(L)}for(p=0,f=i.length;p<f;)d=d.then(i[p++],i[p++]);return d}getUri(t){t=Ga(this.defaults,t);let a=tu(t.baseURL,t.url,t.allowAbsoluteUrls,t);return Zs(a,t.params,t.paramsSerializer)}};v.forEach(["delete","get","head","options"],function(t){Sn.prototype[t]=function(a,o){return this.request(Ga(o||{},{method:t,url:a,data:o&&v.hasOwnProp(o,"data")?o.data:void 0}))}});v.forEach(["post","put","patch","query"],function(t){function a(o){return function(l,n,s){return this.request(Ga(s||{},{method:t,headers:o?{"Content-Type":"multipart/form-data"}:{},url:l,data:n}))}}Sn.prototype[t]=a(),t!=="query"&&(Sn.prototype[t+"Form"]=a(!0))});var ru=Sn;var Mp=class e{constructor(t){if(typeof t!="function")throw new TypeError("executor must be a function.");let a;this.promise=new Promise(function(l){a=l});let o=this;this.promise.then(r=>{if(!o._listeners)return;let l=o._listeners.length;for(;l-- >0;)o._listeners[l](r);o._listeners=null}),this.promise.then=r=>{let l,n=new Promise(s=>{o.subscribe(s),l=s}).then(r);return n.cancel=function(){o.unsubscribe(l)},n},t(function(l,n,s){o.reason||(o.reason=new to(l,n,s),a(o.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(t){if(this.reason){t(this.reason);return}this._listeners?this._listeners.push(t):this._listeners=[t]}unsubscribe(t){if(!this._listeners)return;let a=this._listeners.indexOf(t);a!==-1&&this._listeners.splice(a,1)}toAbortSignal(){let t=new AbortController,a=o=>{t.abort(o)};return this.subscribe(a),t.signal.unsubscribe=()=>this.unsubscribe(a),t.signal}static source(){let t;return{token:new e(function(r){t=r}),cancel:t}}},nS=Mp;function Op(e){return function(a){return e.apply(null,a)}}function Bp(e){return v.isObject(e)&&e.isAxiosError===!0}var Pp={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(Pp).forEach(([e,t])=>{Pp[t]=e});var sS=Pp;function uS(e){let t=new ru(e),a=js(ru.prototype.request,t);return v.extend(a,ru.prototype,t,{allOwnKeys:!0}),v.extend(a,t,null,{allOwnKeys:!0}),a.create=function(r){return uS(Ga(e,r))},a}var mt=uS(vn);mt.Axios=ru;mt.CanceledError=to;mt.CancelToken=nS;mt.isCancel=$s;mt.VERSION=xn;mt.toFormData=ir;mt.AxiosError=P;mt.Cancel=mt.CanceledError;mt.all=function(t){return Promise.all(t)};mt.spread=Op;mt.isAxiosError=Bp;mt.mergeConfig=Ga;mt.AxiosHeaders=Ke;mt.formToJSON=e=>Ac(v.isHTMLForm(e)?new FormData(e):e);mt.getAdapter=Dc.getAdapter;mt.HttpStatusCode=sS;mt.default=mt;var Oc=mt;var{Axios:oO,AxiosError:rO,CanceledError:lO,isCancel:nO,CancelToken:sO,VERSION:uO,all:iO,Cancel:cO,isAxiosError:dO,spread:fO,toFormData:mO,AxiosHeaders:pO,HttpStatusCode:hO,formToJSON:gO,getAdapter:kO,mergeConfig:yO,create:vO}=Oc;var Xt=Oc.create({baseURL:"/",withCredentials:!0,timeout:2e4});Xt.interceptors.request.use(e=>{let t=new URL(e.url??"",window.location.origin);if(t.origin!==window.location.origin||!t.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("\u76D8\u70B9\u63A5\u53E3\u5730\u5740\u65E0\u6548");return e});Xt.interceptors.response.use(e=>e,e=>((e?.response?.status===401||e?.response?.status===403&&e?.config?.method==="get")&&(String(e?.config?.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:e.response.status}))),Promise.reject(e)));function Ma(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let e=crypto.getRandomValues(new Uint8Array(16));e[6]=e[6]&15|64,e[8]=e[8]&63|128;let t=Array.from(e,a=>a.toString(16).padStart(2,"0")).join("");return[t.slice(0,8),t.slice(8,12),t.slice(12,16),t.slice(16,20),t.slice(20)].join("-")}function Oa(e,t,a){return!e.effectiveAuthorization||e.stocktakeReadOnly&&t!=="read"&&t!=="export"?!1:a?Hh(e,{module:"stocktake",action:t,building:a.building,specialty:a.specialty}).allowed:Fh(e,{module:"stocktake",action:t})}function Ao(e,t,a){return Oa(e,t)&&a.every(o=>Oa(e,t,o.inventory))}function Bc(e,t){if(!t?.latestBulk)return!1;let a=t.latestBulk.recordIds;if(!a)return Ao(e,"delete",t.lines);if(a.length!==t.latestBulk.count||new Set(a).size!==a.length)return!1;let o=a.map(r=>t.lines.find(l=>l.inventory.recordId===r));return o.every(r=>!!r)&&Ao(e,"delete",o)}var D=M(re(),1);var Nc=M(re());var iS=e=>e.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),mA=e=>e.replace(/^([A-Z])|[\s-_]+(\w)/g,(t,a,o)=>o?o.toUpperCase():a.toLowerCase()),Np=e=>{let t=mA(e);return t.charAt(0).toUpperCase()+t.slice(1)},Pc=(...e)=>e.filter((t,a,o)=>!!t&&t.trim()!==""&&o.indexOf(t)===a).join(" ").trim(),cS=e=>{for(let t in e)if(t.startsWith("aria-")||t==="role"||t==="title")return!0};var lu=M(re());var dS={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"};var fS=(0,lu.forwardRef)(({color:e="currentColor",size:t=24,strokeWidth:a=2,absoluteStrokeWidth:o,className:r="",children:l,iconNode:n,...s},u)=>(0,lu.createElement)("svg",{ref:u,...dS,width:t,height:t,stroke:e,strokeWidth:o?Number(a)*24/Number(t):a,className:Pc("lucide",r),...!l&&!cS(s)&&{"aria-hidden":"true"},...s},[...n.map(([i,d])=>(0,lu.createElement)(i,d)),...Array.isArray(l)?l:[l]]));var xe=(e,t)=>{let a=(0,Nc.forwardRef)(({className:o,...r},l)=>(0,Nc.createElement)(fS,{ref:l,iconNode:t,className:Pc(`lucide-${iS(Np(e))}`,`lucide-${e}`,o),...r}));return a.displayName=Np(e),a};var pA=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],nu=xe("arrow-left",pA);var hA=[["path",{d:"M10.268 21a2 2 0 0 0 3.464 0",key:"vwvbt9"}],["path",{d:"M22 8c0-2.3-.8-4.3-2-6",key:"5bb3ad"}],["path",{d:"M3.262 15.326A1 1 0 0 0 4 17h16a1 1 0 0 0 .74-1.673C19.41 13.956 18 12.499 18 8A6 6 0 0 0 6 8c0 4.499-1.411 5.956-2.738 7.326",key:"11g9vi"}],["path",{d:"M4 2C2.8 3.7 2 5.7 2 8",key:"tap9e0"}]],su=xe("bell-ring",hA);var gA=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],uu=xe("camera",gA);var kA=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Zr=xe("chevron-left",kA);var yA=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],Jr=xe("chevron-right",yA);var vA=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],cr=xe("clipboard-check",vA);var bA=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],iu=xe("download",bA);var xA=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],cu=xe("image-off",xA);var SA=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],du=xe("images",SA);var LA=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],fu=xe("list-restart",LA);var CA=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],_t=xe("loader-circle",CA);var IA=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],mu=xe("refresh-cw",IA);var wA=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],pu=xe("rotate-cw",wA);var RA=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],hu=xe("search",RA);var AA=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],$r=xe("x",AA);var el=M(re(),1);var tl=M(se(),1),Up=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ft("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",e),...t}));Up.displayName="Card";var qp=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ft("flex flex-col space-y-1.5 p-6",e),...t}));qp.displayName="CardHeader";var TA=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ft("text-2xl font-semibold leading-none tracking-tight",e),...t}));TA.displayName="CardTitle";var EA=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ft("text-sm text-muted-foreground",e),...t}));EA.displayName="CardDescription";var DA=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ft("p-6 pt-0",e),...t}));DA.displayName="CardContent";var MA=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ft("flex items-center p-6 pt-0",e),...t}));MA.displayName="CardFooter";var mS=M(se(),1),OA=vc("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function al({className:e,variant:t,color:a,asChild:o=!1,...r}){return(0,mS.jsx)(o?yc:"span",{"data-slot":"badge",className:ft(OA({variant:t,color:a}),e),...r})}var sl=M(re(),1),D0=M(Vn(),1);var Me=M(re(),1);var DB=!!(typeof window<"u"&&window.document&&window.document.createElement);function ao(e,t,{checkForDefaultPrevented:a=!0}={}){return function(r){if(e?.(r),a===!1||!r.defaultPrevented)return t?.(r)}}var Ba=M(re(),1),zp=M(se(),1);function pS(e,t){let a=Ba.createContext(t),o=l=>{let{children:n,...s}=l,u=Ba.useMemo(()=>s,Object.values(s));return(0,zp.jsx)(a.Provider,{value:u,children:n})};o.displayName=e+"Provider";function r(l){let n=Ba.useContext(a);if(n)return n;if(t!==void 0)return t;throw new Error(`\`${l}\` must be used within \`${e}\``)}return[o,r]}function hS(e,t=[]){let a=[];function o(l,n){let s=Ba.createContext(n),u=a.length;a=[...a,n];let i=p=>{let{scope:f,children:g,...L}=p,y=f?.[e]?.[u]||s,S=Ba.useMemo(()=>L,Object.values(L));return(0,zp.jsx)(y.Provider,{value:S,children:g})};i.displayName=l+"Provider";function d(p,f){let g=f?.[e]?.[u]||s,L=Ba.useContext(g);if(L)return L;if(n!==void 0)return n;throw new Error(`\`${p}\` must be used within \`${l}\``)}return[i,d]}let r=()=>{let l=a.map(n=>Ba.createContext(n));return function(s){let u=s?.[e]||l;return Ba.useMemo(()=>({[`__scope${e}`]:{...s,[e]:u}}),[s,u])}};return r.scopeName=e,[o,BA(r,...t)]}function BA(...e){let t=e[0];if(e.length===1)return t;let a=()=>{let o=e.map(r=>({useScope:r(),scopeName:r.scopeName}));return function(l){let n=o.reduce((s,{useScope:u,scopeName:i})=>{let p=u(l)[`__scope${i}`];return{...s,...p}},{});return Ba.useMemo(()=>({[`__scope${t.scopeName}`]:n}),[n])}};return a.scopeName=t.scopeName,a}var _p=M(re(),1);var gS=M(re(),1),To=globalThis?.document?gS.useLayoutEffect:()=>{};var PA=_p[" useId ".trim().toString()]||(()=>{}),NA=0;function Uc(e){let[t,a]=_p.useState(PA());return To(()=>{e||a(o=>o??String(NA++))},[e]),e||(t?`radix-${t}`:"")}var Pa=M(re(),1);var qc=M(re(),1);var UA=Pa[" useInsertionEffect ".trim().toString()]||To;function kS({prop:e,defaultProp:t,onChange:a=()=>{},caller:o}){let[r,l,n]=qA({defaultProp:t,onChange:a}),s=e!==void 0,u=s?e:r;{let d=Pa.useRef(e!==void 0);Pa.useEffect(()=>{let p=d.current;p!==s&&console.warn(`${o} is changing from ${p?"controlled":"uncontrolled"} to ${s?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),d.current=s},[s,o])}let i=Pa.useCallback(d=>{if(s){let p=zA(d)?d(e):d;p!==e&&n.current?.(p)}else l(d)},[s,e,l,n]);return[u,i]}function qA({defaultProp:e,onChange:t}){let[a,o]=Pa.useState(e),r=Pa.useRef(a),l=Pa.useRef(t);return UA(()=>{l.current=t},[t]),Pa.useEffect(()=>{r.current!==a&&(l.current?.(a),r.current=a)},[a,r]),[a,o,l]}function zA(e){return typeof e=="function"}var qB=Symbol("RADIX:SYNC_STATE");var je=M(re(),1);var vS=M(re(),1),bS=M(Vn(),1);var yt=M(re(),1);var zc=M(se(),1);function yS(e){let t=_A(e),a=yt.forwardRef((o,r)=>{let{children:l,...n}=o,s=yt.Children.toArray(l),u=s.find(FA);if(u){let i=u.props.children,d=s.map(p=>p===u?yt.Children.count(i)>1?yt.Children.only(null):yt.isValidElement(i)?i.props.children:null:p);return(0,zc.jsx)(t,{...n,ref:r,children:yt.isValidElement(i)?yt.cloneElement(i,void 0,d):null})}return(0,zc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function _A(e){let t=yt.forwardRef((a,o)=>{let{children:r,...l}=a;if(yt.isValidElement(r)){let n=VA(r),s=GA(l,r.props);return r.type!==yt.Fragment&&(s.ref=o?Xr(o,n):n),yt.cloneElement(r,s)}return yt.Children.count(r)>1?yt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var HA=Symbol("radix.slottable");function FA(e){return yt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===HA}function GA(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function VA(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var xS=M(se(),1),jA=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],ya=jA.reduce((e,t)=>{let a=yS(`Primitive.${t}`),o=vS.forwardRef((r,l)=>{let{asChild:n,...s}=r,u=n?a:t;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,xS.jsx)(u,{...s,ref:l})});return o.displayName=`Primitive.${t}`,{...e,[t]:o}},{});function SS(e,t){e&&bS.flushSync(()=>e.dispatchEvent(t))}var Ln=M(re(),1);function dr(e){let t=Ln.useRef(e);return Ln.useEffect(()=>{t.current=e}),Ln.useMemo(()=>(...a)=>t.current?.(...a),[])}var LS=M(re(),1);function CS(e,t=globalThis?.document){let a=dr(e);LS.useEffect(()=>{let o=r=>{r.key==="Escape"&&a(r)};return t.addEventListener("keydown",o,{capture:!0}),()=>t.removeEventListener("keydown",o,{capture:!0})},[a,t])}var Fp=M(se(),1),XA="DismissableLayer",Hp="dismissableLayer.update",QA="dismissableLayer.pointerDownOutside",WA="dismissableLayer.focusOutside",IS,RS=je.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Gp=je.forwardRef((e,t)=>{let{disableOutsidePointerEvents:a=!1,onEscapeKeyDown:o,onPointerDownOutside:r,onFocusOutside:l,onInteractOutside:n,onDismiss:s,...u}=e,i=je.useContext(RS),[d,p]=je.useState(null),f=d?.ownerDocument??globalThis?.document,[,g]=je.useState({}),L=Ha(t,I=>p(I)),y=Array.from(i.layers),[S]=[...i.layersWithOutsidePointerEventsDisabled].slice(-1),c=y.indexOf(S),m=d?y.indexOf(d):-1,h=i.layersWithOutsidePointerEventsDisabled.size>0,x=m>=c,k=ZA(I=>{let w=I.target,B=[...i.branches].some(N=>N.contains(w));!x||B||(r?.(I),n?.(I),I.defaultPrevented||s?.())},f),R=JA(I=>{let w=I.target;[...i.branches].some(N=>N.contains(w))||(l?.(I),n?.(I),I.defaultPrevented||s?.())},f);return CS(I=>{m===i.layers.size-1&&(o?.(I),!I.defaultPrevented&&s&&(I.preventDefault(),s()))},f),je.useEffect(()=>{if(d)return a&&(i.layersWithOutsidePointerEventsDisabled.size===0&&(IS=f.body.style.pointerEvents,f.body.style.pointerEvents="none"),i.layersWithOutsidePointerEventsDisabled.add(d)),i.layers.add(d),wS(),()=>{a&&i.layersWithOutsidePointerEventsDisabled.size===1&&(f.body.style.pointerEvents=IS)}},[d,f,a,i]),je.useEffect(()=>()=>{d&&(i.layers.delete(d),i.layersWithOutsidePointerEventsDisabled.delete(d),wS())},[d,i]),je.useEffect(()=>{let I=()=>g({});return document.addEventListener(Hp,I),()=>document.removeEventListener(Hp,I)},[]),(0,Fp.jsx)(ya.div,{...u,ref:L,style:{pointerEvents:h?x?"auto":"none":void 0,...e.style},onFocusCapture:ao(e.onFocusCapture,R.onFocusCapture),onBlurCapture:ao(e.onBlurCapture,R.onBlurCapture),onPointerDownCapture:ao(e.onPointerDownCapture,k.onPointerDownCapture)})});Gp.displayName=XA;var YA="DismissableLayerBranch",KA=je.forwardRef((e,t)=>{let a=je.useContext(RS),o=je.useRef(null),r=Ha(t,o);return je.useEffect(()=>{let l=o.current;if(l)return a.branches.add(l),()=>{a.branches.delete(l)}},[a.branches]),(0,Fp.jsx)(ya.div,{...e,ref:r})});KA.displayName=YA;function ZA(e,t=globalThis?.document){let a=dr(e),o=je.useRef(!1),r=je.useRef(()=>{});return je.useEffect(()=>{let l=s=>{if(s.target&&!o.current){let i=function(){AS(QA,a,d,{discrete:!0})};var u=i;let d={originalEvent:s};s.pointerType==="touch"?(t.removeEventListener("click",r.current),r.current=i,t.addEventListener("click",r.current,{once:!0})):i()}else t.removeEventListener("click",r.current);o.current=!1},n=window.setTimeout(()=>{t.addEventListener("pointerdown",l)},0);return()=>{window.clearTimeout(n),t.removeEventListener("pointerdown",l),t.removeEventListener("click",r.current)}},[t,a]),{onPointerDownCapture:()=>o.current=!0}}function JA(e,t=globalThis?.document){let a=dr(e),o=je.useRef(!1);return je.useEffect(()=>{let r=l=>{l.target&&!o.current&&AS(WA,a,{originalEvent:l},{discrete:!1})};return t.addEventListener("focusin",r),()=>t.removeEventListener("focusin",r)},[t,a]),{onFocusCapture:()=>o.current=!0,onBlurCapture:()=>o.current=!1}}function wS(){let e=new CustomEvent(Hp);document.dispatchEvent(e)}function AS(e,t,a,{discrete:o}){let r=a.originalEvent.target,l=new CustomEvent(e,{bubbles:!1,cancelable:!0,detail:a});t&&r.addEventListener(e,t,{once:!0}),o?SS(r,l):r.dispatchEvent(l)}var Na=M(re(),1);var OS=M(se(),1),Vp="focusScope.autoFocusOnMount",jp="focusScope.autoFocusOnUnmount",TS={bubbles:!1,cancelable:!0},$A="FocusScope",Xp=Na.forwardRef((e,t)=>{let{loop:a=!1,trapped:o=!1,onMountAutoFocus:r,onUnmountAutoFocus:l,...n}=e,[s,u]=Na.useState(null),i=dr(r),d=dr(l),p=Na.useRef(null),f=Ha(t,y=>u(y)),g=Na.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Na.useEffect(()=>{if(o){let m=function(R){if(g.paused||!s)return;let I=R.target;s.contains(I)?p.current=I:fr(p.current,{select:!0})},h=function(R){if(g.paused||!s)return;let I=R.relatedTarget;I!==null&&(s.contains(I)||fr(p.current,{select:!0}))},x=function(R){if(document.activeElement===document.body)for(let w of R)w.removedNodes.length>0&&fr(s)};var y=m,S=h,c=x;document.addEventListener("focusin",m),document.addEventListener("focusout",h);let k=new MutationObserver(x);return s&&k.observe(s,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",m),document.removeEventListener("focusout",h),k.disconnect()}}},[o,s,g.paused]),Na.useEffect(()=>{if(s){DS.add(g);let y=document.activeElement;if(!s.contains(y)){let c=new CustomEvent(Vp,TS);s.addEventListener(Vp,i),s.dispatchEvent(c),c.defaultPrevented||(e2(l2(BS(s)),{select:!0}),document.activeElement===y&&fr(s))}return()=>{s.removeEventListener(Vp,i),setTimeout(()=>{let c=new CustomEvent(jp,TS);s.addEventListener(jp,d),s.dispatchEvent(c),c.defaultPrevented||fr(y??document.body,{select:!0}),s.removeEventListener(jp,d),DS.remove(g)},0)}}},[s,i,d,g]);let L=Na.useCallback(y=>{if(!a&&!o||g.paused)return;let S=y.key==="Tab"&&!y.altKey&&!y.ctrlKey&&!y.metaKey,c=document.activeElement;if(S&&c){let m=y.currentTarget,[h,x]=t2(m);h&&x?!y.shiftKey&&c===x?(y.preventDefault(),a&&fr(h,{select:!0})):y.shiftKey&&c===h&&(y.preventDefault(),a&&fr(x,{select:!0})):c===m&&y.preventDefault()}},[a,o,g.paused]);return(0,OS.jsx)(ya.div,{tabIndex:-1,...n,ref:f,onKeyDown:L})});Xp.displayName=$A;function e2(e,{select:t=!1}={}){let a=document.activeElement;for(let o of e)if(fr(o,{select:t}),document.activeElement!==a)return}function t2(e){let t=BS(e),a=ES(t,e),o=ES(t.reverse(),e);return[a,o]}function BS(e){let t=[],a=document.createTreeWalker(e,NodeFilter.SHOW_ELEMENT,{acceptNode:o=>{let r=o.tagName==="INPUT"&&o.type==="hidden";return o.disabled||o.hidden||r?NodeFilter.FILTER_SKIP:o.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;a.nextNode();)t.push(a.currentNode);return t}function ES(e,t){for(let a of e)if(!a2(a,{upTo:t}))return a}function a2(e,{upTo:t}){if(getComputedStyle(e).visibility==="hidden")return!0;for(;e;){if(t!==void 0&&e===t)return!1;if(getComputedStyle(e).display==="none")return!0;e=e.parentElement}return!1}function o2(e){return e instanceof HTMLInputElement&&"select"in e}function fr(e,{select:t=!1}={}){if(e&&e.focus){let a=document.activeElement;e.focus({preventScroll:!0}),e!==a&&o2(e)&&t&&e.select()}}var DS=r2();function r2(){let e=[];return{add(t){let a=e[0];t!==a&&a?.pause(),e=MS(e,t),e.unshift(t)},remove(t){e=MS(e,t),e[0]?.resume()}}}function MS(e,t){let a=[...e],o=a.indexOf(t);return o!==-1&&a.splice(o,1),a}function l2(e){return e.filter(t=>t.tagName!=="A")}var _c=M(re(),1),PS=M(Vn(),1);var NS=M(se(),1),n2="Portal",Qp=_c.forwardRef((e,t)=>{let{container:a,...o}=e,[r,l]=_c.useState(!1);To(()=>l(!0),[]);let n=a||r&&globalThis?.document?.body;return n?PS.default.createPortal((0,NS.jsx)(ya.div,{...o,ref:t}),n):null});Qp.displayName=n2;var ra=M(re(),1);var US=M(re(),1);function s2(e,t){return US.useReducer((a,o)=>t[a][o]??a,e)}var gu=e=>{let{present:t,children:a}=e,o=u2(t),r=typeof a=="function"?a({present:o.isPresent}):ra.Children.only(a),l=Ha(o.ref,i2(r));return typeof a=="function"||o.isPresent?ra.cloneElement(r,{ref:l}):null};gu.displayName="Presence";function u2(e){let[t,a]=ra.useState(),o=ra.useRef(null),r=ra.useRef(e),l=ra.useRef("none"),n=e?"mounted":"unmounted",[s,u]=s2(n,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return ra.useEffect(()=>{let i=Hc(o.current);l.current=s==="mounted"?i:"none"},[s]),To(()=>{let i=o.current,d=r.current;if(d!==e){let f=l.current,g=Hc(i);e?u("MOUNT"):g==="none"||i?.display==="none"?u("UNMOUNT"):u(d&&f!==g?"ANIMATION_OUT":"UNMOUNT"),r.current=e}},[e,u]),To(()=>{if(t){let i,d=t.ownerDocument.defaultView??window,p=g=>{let y=Hc(o.current).includes(CSS.escape(g.animationName));if(g.target===t&&y&&(u("ANIMATION_END"),!r.current)){let S=t.style.animationFillMode;t.style.animationFillMode="forwards",i=d.setTimeout(()=>{t.style.animationFillMode==="forwards"&&(t.style.animationFillMode=S)})}},f=g=>{g.target===t&&(l.current=Hc(o.current))};return t.addEventListener("animationstart",f),t.addEventListener("animationcancel",p),t.addEventListener("animationend",p),()=>{d.clearTimeout(i),t.removeEventListener("animationstart",f),t.removeEventListener("animationcancel",p),t.removeEventListener("animationend",p)}}else u("ANIMATION_END")},[t,u]),{isPresent:["mounted","unmountSuspended"].includes(s),ref:ra.useCallback(i=>{o.current=i?getComputedStyle(i):null,a(i)},[])}}function Hc(e){return e?.animationName||"none"}function i2(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var zS=M(re(),1),Wp=0;function _S(){zS.useEffect(()=>{let e=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",e[0]??qS()),document.body.insertAdjacentElement("beforeend",e[1]??qS()),Wp++,()=>{Wp===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(t=>t.remove()),Wp--}},[])}function qS(){let e=document.createElement("span");return e.setAttribute("data-radix-focus-guard",""),e.tabIndex=0,e.style.outline="none",e.style.opacity="0",e.style.position="fixed",e.style.pointerEvents="none",e}var la=function(){return la=Object.assign||function(t){for(var a,o=1,r=arguments.length;o<r;o++){a=arguments[o];for(var l in a)Object.prototype.hasOwnProperty.call(a,l)&&(t[l]=a[l])}return t},la.apply(this,arguments)};function Fc(e,t){var a={};for(var o in e)Object.prototype.hasOwnProperty.call(e,o)&&t.indexOf(o)<0&&(a[o]=e[o]);if(e!=null&&typeof Object.getOwnPropertySymbols=="function")for(var r=0,o=Object.getOwnPropertySymbols(e);r<o.length;r++)t.indexOf(o[r])<0&&Object.prototype.propertyIsEnumerable.call(e,o[r])&&(a[o[r]]=e[o[r]]);return a}function HS(e,t,a){if(a||arguments.length===2)for(var o=0,r=t.length,l;o<r;o++)(l||!(o in t))&&(l||(l=Array.prototype.slice.call(t,0,o)),l[o]=t[o]);return e.concat(l||Array.prototype.slice.call(t))}var Qc=M(re());var Ht=M(re());var ol="right-scroll-bar-position",rl="width-before-scroll-bar",Yp="with-scroll-bars-hidden",Kp="--removed-body-scroll-bar-size";function Gc(e,t){return typeof e=="function"?e(t):e&&(e.current=t),e}var FS=M(re());function GS(e,t){var a=(0,FS.useState)(function(){return{value:e,callback:t,facade:{get current(){return a.value},set current(o){var r=a.value;r!==o&&(a.value=o,a.callback(o,r))}}}})[0];return a.callback=t,a.facade}var Vc=M(re());var c2=typeof window<"u"?Vc.useLayoutEffect:Vc.useEffect,VS=new WeakMap;function Zp(e,t){var a=GS(t||null,function(o){return e.forEach(function(r){return Gc(r,o)})});return c2(function(){var o=VS.get(a);if(o){var r=new Set(o),l=new Set(e),n=a.current;r.forEach(function(s){l.has(s)||Gc(s,null)}),l.forEach(function(s){r.has(s)||Gc(s,n)})}VS.set(a,e)},[e]),a}function d2(e){return e}function f2(e,t){t===void 0&&(t=d2);var a=[],o=!1,r={read:function(){if(o)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return a.length?a[a.length-1]:e},useMedium:function(l){var n=t(l,o);return a.push(n),function(){a=a.filter(function(s){return s!==n})}},assignSyncMedium:function(l){for(o=!0;a.length;){var n=a;a=[],n.forEach(l)}a={push:function(s){return l(s)},filter:function(){return a}}},assignMedium:function(l){o=!0;var n=[];if(a.length){var s=a;a=[],s.forEach(l),n=a}var u=function(){var d=n;n=[],d.forEach(l)},i=function(){return Promise.resolve().then(u)};i(),a={push:function(d){n.push(d),i()},filter:function(d){return n=n.filter(d),a}}}};return r}function Jp(e){e===void 0&&(e={});var t=f2(null);return t.options=la({async:!0,ssr:!1},e),t}var jS=M(re()),XS=function(e){var t=e.sideCar,a=Fc(e,["sideCar"]);if(!t)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var o=t.read();if(!o)throw new Error("Sidecar medium not found");return jS.createElement(o,la({},a))};XS.isSideCarExport=!0;function $p(e,t){return e.useMedium(t),XS}var jc=Jp();var eh=function(){},ku=Ht.forwardRef(function(e,t){var a=Ht.useRef(null),o=Ht.useState({onScrollCapture:eh,onWheelCapture:eh,onTouchMoveCapture:eh}),r=o[0],l=o[1],n=e.forwardProps,s=e.children,u=e.className,i=e.removeScrollBar,d=e.enabled,p=e.shards,f=e.sideCar,g=e.noRelative,L=e.noIsolation,y=e.inert,S=e.allowPinchZoom,c=e.as,m=c===void 0?"div":c,h=e.gapMode,x=Fc(e,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),k=f,R=Zp([a,t]),I=la(la({},x),r);return Ht.createElement(Ht.Fragment,null,d&&Ht.createElement(k,{sideCar:jc,removeScrollBar:i,shards:p,noRelative:g,noIsolation:L,inert:y,setCallbacks:l,allowPinchZoom:!!S,lockRef:a,gapMode:h}),n?Ht.cloneElement(Ht.Children.only(s),la(la({},I),{ref:R})):Ht.createElement(m,la({},I,{className:u,ref:R}),s))});ku.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};ku.classNames={fullWidth:rl,zeroRight:ol};var qe=M(re());var In=M(re());var YS=M(re());var QS;var WS=function(){if(QS)return QS;if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function m2(){if(!document)return null;var e=document.createElement("style");e.type="text/css";var t=WS();return t&&e.setAttribute("nonce",t),e}function p2(e,t){e.styleSheet?e.styleSheet.cssText=t:e.appendChild(document.createTextNode(t))}function h2(e){var t=document.head||document.getElementsByTagName("head")[0];t.appendChild(e)}var th=function(){var e=0,t=null;return{add:function(a){e==0&&(t=m2())&&(p2(t,a),h2(t)),e++},remove:function(){e--,!e&&t&&(t.parentNode&&t.parentNode.removeChild(t),t=null)}}};var ah=function(){var e=th();return function(t,a){YS.useEffect(function(){return e.add(t),function(){e.remove()}},[t&&a])}};var yu=function(){var e=ah(),t=function(a){var o=a.styles,r=a.dynamic;return e(o,r),null};return t};var g2={left:0,top:0,right:0,gap:0},oh=function(e){return parseInt(e||"",10)||0},k2=function(e){var t=window.getComputedStyle(document.body),a=t[e==="padding"?"paddingLeft":"marginLeft"],o=t[e==="padding"?"paddingTop":"marginTop"],r=t[e==="padding"?"paddingRight":"marginRight"];return[oh(a),oh(o),oh(r)]},rh=function(e){if(e===void 0&&(e="margin"),typeof window>"u")return g2;var t=k2(e),a=document.documentElement.clientWidth,o=window.innerWidth;return{left:t[0],top:t[1],right:t[2],gap:Math.max(0,o-a+t[2]-t[0])}};var y2=yu(),Cn="data-scroll-locked",v2=function(e,t,a,o){var r=e.left,l=e.top,n=e.right,s=e.gap;return a===void 0&&(a="margin"),`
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
  
  .`).concat(ol,` {
    right: `).concat(s,"px ").concat(o,`;
  }
  
  .`).concat(rl,` {
    margin-right: `).concat(s,"px ").concat(o,`;
  }
  
  .`).concat(ol," .").concat(ol,` {
    right: 0 `).concat(o,`;
  }
  
  .`).concat(rl," .").concat(rl,` {
    margin-right: 0 `).concat(o,`;
  }
  
  body[`).concat(Cn,`] {
    `).concat(Kp,": ").concat(s,`px;
  }
`)},KS=function(){var e=parseInt(document.body.getAttribute(Cn)||"0",10);return isFinite(e)?e:0},b2=function(){In.useEffect(function(){return document.body.setAttribute(Cn,(KS()+1).toString()),function(){var e=KS()-1;e<=0?document.body.removeAttribute(Cn):document.body.setAttribute(Cn,e.toString())}},[])},lh=function(e){var t=e.noRelative,a=e.noImportant,o=e.gapMode,r=o===void 0?"margin":o;b2();var l=In.useMemo(function(){return rh(r)},[r]);return In.createElement(y2,{styles:v2(l,!t,r,a?"":"!important")})};var nh=!1;if(typeof window<"u")try{vu=Object.defineProperty({},"passive",{get:function(){return nh=!0,!0}}),window.addEventListener("test",vu,vu),window.removeEventListener("test",vu,vu)}catch{nh=!1}var vu,ll=nh?{passive:!1}:!1;var x2=function(e){return e.tagName==="TEXTAREA"},ZS=function(e,t){if(!(e instanceof Element))return!1;var a=window.getComputedStyle(e);return a[t]!=="hidden"&&!(a.overflowY===a.overflowX&&!x2(e)&&a[t]==="visible")},S2=function(e){return ZS(e,"overflowY")},L2=function(e){return ZS(e,"overflowX")},sh=function(e,t){var a=t.ownerDocument,o=t;do{typeof ShadowRoot<"u"&&o instanceof ShadowRoot&&(o=o.host);var r=JS(e,o);if(r){var l=$S(e,o),n=l[1],s=l[2];if(n>s)return!0}o=o.parentNode}while(o&&o!==a.body);return!1},C2=function(e){var t=e.scrollTop,a=e.scrollHeight,o=e.clientHeight;return[t,a,o]},I2=function(e){var t=e.scrollLeft,a=e.scrollWidth,o=e.clientWidth;return[t,a,o]},JS=function(e,t){return e==="v"?S2(t):L2(t)},$S=function(e,t){return e==="v"?C2(t):I2(t)},w2=function(e,t){return e==="h"&&t==="rtl"?-1:1},e0=function(e,t,a,o,r){var l=w2(e,window.getComputedStyle(t).direction),n=l*o,s=a.target,u=t.contains(s),i=!1,d=n>0,p=0,f=0;do{if(!s)break;var g=$S(e,s),L=g[0],y=g[1],S=g[2],c=y-S-l*L;(L||c)&&JS(e,s)&&(p+=c,f+=L);var m=s.parentNode;s=m&&m.nodeType===Node.DOCUMENT_FRAGMENT_NODE?m.host:m}while(!u&&s!==document.body||u&&(t.contains(s)||t===s));return(d&&(r&&Math.abs(p)<1||!r&&n>p)||!d&&(r&&Math.abs(f)<1||!r&&-n>f))&&(i=!0),i};var Xc=function(e){return"changedTouches"in e?[e.changedTouches[0].clientX,e.changedTouches[0].clientY]:[0,0]},t0=function(e){return[e.deltaX,e.deltaY]},a0=function(e){return e&&"current"in e?e.current:e},R2=function(e,t){return e[0]===t[0]&&e[1]===t[1]},A2=function(e){return`
  .block-interactivity-`.concat(e,` {pointer-events: none;}
  .allow-interactivity-`).concat(e,` {pointer-events: all;}
`)},T2=0,wn=[];function o0(e){var t=qe.useRef([]),a=qe.useRef([0,0]),o=qe.useRef(),r=qe.useState(T2++)[0],l=qe.useState(yu)[0],n=qe.useRef(e);qe.useEffect(function(){n.current=e},[e]),qe.useEffect(function(){if(e.inert){document.body.classList.add("block-interactivity-".concat(r));var y=HS([e.lockRef.current],(e.shards||[]).map(a0),!0).filter(Boolean);return y.forEach(function(S){return S.classList.add("allow-interactivity-".concat(r))}),function(){document.body.classList.remove("block-interactivity-".concat(r)),y.forEach(function(S){return S.classList.remove("allow-interactivity-".concat(r))})}}},[e.inert,e.lockRef.current,e.shards]);var s=qe.useCallback(function(y,S){if("touches"in y&&y.touches.length===2||y.type==="wheel"&&y.ctrlKey)return!n.current.allowPinchZoom;var c=Xc(y),m=a.current,h="deltaX"in y?y.deltaX:m[0]-c[0],x="deltaY"in y?y.deltaY:m[1]-c[1],k,R=y.target,I=Math.abs(h)>Math.abs(x)?"h":"v";if("touches"in y&&I==="h"&&R.type==="range")return!1;var w=window.getSelection(),B=w&&w.anchorNode,N=B?B===R||B.contains(R):!1;if(N)return!1;var ee=sh(I,R);if(!ee)return!0;if(ee?k=I:(k=I==="v"?"h":"v",ee=sh(I,R)),!ee)return!1;if(!o.current&&"changedTouches"in y&&(h||x)&&(o.current=k),!k)return!0;var J=o.current||k;return e0(J,S,y,J==="h"?h:x,!0)},[]),u=qe.useCallback(function(y){var S=y;if(!(!wn.length||wn[wn.length-1]!==l)){var c="deltaY"in S?t0(S):Xc(S),m=t.current.filter(function(k){return k.name===S.type&&(k.target===S.target||S.target===k.shadowParent)&&R2(k.delta,c)})[0];if(m&&m.should){S.cancelable&&S.preventDefault();return}if(!m){var h=(n.current.shards||[]).map(a0).filter(Boolean).filter(function(k){return k.contains(S.target)}),x=h.length>0?s(S,h[0]):!n.current.noIsolation;x&&S.cancelable&&S.preventDefault()}}},[]),i=qe.useCallback(function(y,S,c,m){var h={name:y,delta:S,target:c,should:m,shadowParent:E2(c)};t.current.push(h),setTimeout(function(){t.current=t.current.filter(function(x){return x!==h})},1)},[]),d=qe.useCallback(function(y){a.current=Xc(y),o.current=void 0},[]),p=qe.useCallback(function(y){i(y.type,t0(y),y.target,s(y,e.lockRef.current))},[]),f=qe.useCallback(function(y){i(y.type,Xc(y),y.target,s(y,e.lockRef.current))},[]);qe.useEffect(function(){return wn.push(l),e.setCallbacks({onScrollCapture:p,onWheelCapture:p,onTouchMoveCapture:f}),document.addEventListener("wheel",u,ll),document.addEventListener("touchmove",u,ll),document.addEventListener("touchstart",d,ll),function(){wn=wn.filter(function(y){return y!==l}),document.removeEventListener("wheel",u,ll),document.removeEventListener("touchmove",u,ll),document.removeEventListener("touchstart",d,ll)}},[]);var g=e.removeScrollBar,L=e.inert;return qe.createElement(qe.Fragment,null,L?qe.createElement(l,{styles:A2(r)}):null,g?qe.createElement(lh,{noRelative:e.noRelative,gapMode:e.gapMode}):null)}function E2(e){for(var t=null;e!==null;)e instanceof ShadowRoot&&(t=e.host,e=e.host),e=e.parentNode;return t}var r0=$p(jc,o0);var l0=Qc.forwardRef(function(e,t){return Qc.createElement(ku,la({},e,{ref:t,sideCar:r0}))});l0.classNames=ku.classNames;var uh=l0;var D2=function(e){if(typeof document>"u")return null;var t=Array.isArray(e)?e[0]:e;return t.ownerDocument.body},Rn=new WeakMap,Wc=new WeakMap,Yc={},ih=0,n0=function(e){return e&&(e.host||n0(e.parentNode))},M2=function(e,t){return t.map(function(a){if(e.contains(a))return a;var o=n0(a);return o&&e.contains(o)?o:(console.error("aria-hidden",a,"in not contained inside",e,". Doing nothing"),null)}).filter(function(a){return!!a})},O2=function(e,t,a,o){var r=M2(t,Array.isArray(e)?e:[e]);Yc[a]||(Yc[a]=new WeakMap);var l=Yc[a],n=[],s=new Set,u=new Set(r),i=function(p){!p||s.has(p)||(s.add(p),i(p.parentNode))};r.forEach(i);var d=function(p){!p||u.has(p)||Array.prototype.forEach.call(p.children,function(f){if(s.has(f))d(f);else try{var g=f.getAttribute(o),L=g!==null&&g!=="false",y=(Rn.get(f)||0)+1,S=(l.get(f)||0)+1;Rn.set(f,y),l.set(f,S),n.push(f),y===1&&L&&Wc.set(f,!0),S===1&&f.setAttribute(a,"true"),L||f.setAttribute(o,"true")}catch(c){console.error("aria-hidden: cannot operate on ",f,c)}})};return d(t),s.clear(),ih++,function(){n.forEach(function(p){var f=Rn.get(p)-1,g=l.get(p)-1;Rn.set(p,f),l.set(p,g),f||(Wc.has(p)||p.removeAttribute(o),Wc.delete(p)),g||p.removeAttribute(a)}),ih--,ih||(Rn=new WeakMap,Rn=new WeakMap,Wc=new WeakMap,Yc={})}},s0=function(e,t,a){a===void 0&&(a="data-aria-hidden");var o=Array.from(Array.isArray(e)?e:[e]),r=t||D2(e);return r?(o.push.apply(o,Array.from(r.querySelectorAll("[aria-live], script"))),O2(o,r,a,"aria-hidden")):function(){return null}};var vt=M(re(),1);var Kc=M(se(),1);function u0(e){let t=B2(e),a=vt.forwardRef((o,r)=>{let{children:l,...n}=o,s=vt.Children.toArray(l),u=s.find(N2);if(u){let i=u.props.children,d=s.map(p=>p===u?vt.Children.count(i)>1?vt.Children.only(null):vt.isValidElement(i)?i.props.children:null:p);return(0,Kc.jsx)(t,{...n,ref:r,children:vt.isValidElement(i)?vt.cloneElement(i,void 0,d):null})}return(0,Kc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function B2(e){let t=vt.forwardRef((a,o)=>{let{children:r,...l}=a;if(vt.isValidElement(r)){let n=q2(r),s=U2(l,r.props);return r.type!==vt.Fragment&&(s.ref=o?Xr(o,n):n),vt.cloneElement(r,s)}return vt.Children.count(r)>1?vt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var P2=Symbol("radix.slottable");function N2(e){return vt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===P2}function U2(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function q2(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var Ae=M(se(),1),Jc="Dialog",[i0,PN]=hS(Jc),[z2,Va]=i0(Jc),c0=e=>{let{__scopeDialog:t,children:a,open:o,defaultOpen:r,onOpenChange:l,modal:n=!0}=e,s=Me.useRef(null),u=Me.useRef(null),[i,d]=kS({prop:o,defaultProp:r??!1,onChange:l,caller:Jc});return(0,Ae.jsx)(z2,{scope:t,triggerRef:s,contentRef:u,contentId:Uc(),titleId:Uc(),descriptionId:Uc(),open:i,onOpenChange:d,onOpenToggle:Me.useCallback(()=>d(p=>!p),[d]),modal:n,children:a})};c0.displayName=Jc;var d0="DialogTrigger",_2=Me.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Va(d0,a),l=Ha(t,r.triggerRef);return(0,Ae.jsx)(ya.button,{type:"button","aria-haspopup":"dialog","aria-expanded":r.open,"aria-controls":r.contentId,"data-state":fh(r.open),...o,ref:l,onClick:ao(e.onClick,r.onOpenToggle)})});_2.displayName=d0;var ch="DialogPortal",[H2,f0]=i0(ch,{forceMount:void 0}),m0=e=>{let{__scopeDialog:t,forceMount:a,children:o,container:r}=e,l=Va(ch,t);return(0,Ae.jsx)(H2,{scope:t,forceMount:a,children:Me.Children.map(o,n=>(0,Ae.jsx)(gu,{present:a||l.open,children:(0,Ae.jsx)(Qp,{asChild:!0,container:r,children:n})}))})};m0.displayName=ch;var Zc="DialogOverlay",p0=Me.forwardRef((e,t)=>{let a=f0(Zc,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=Va(Zc,e.__scopeDialog);return l.modal?(0,Ae.jsx)(gu,{present:o||l.open,children:(0,Ae.jsx)(G2,{...r,ref:t})}):null});p0.displayName=Zc;var F2=u0("DialogOverlay.RemoveScroll"),G2=Me.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Va(Zc,a);return(0,Ae.jsx)(uh,{as:F2,allowPinchZoom:!0,shards:[r.contentRef],children:(0,Ae.jsx)(ya.div,{"data-state":fh(r.open),...o,ref:t,style:{pointerEvents:"auto",...o.style}})})}),nl="DialogContent",h0=Me.forwardRef((e,t)=>{let a=f0(nl,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=Va(nl,e.__scopeDialog);return(0,Ae.jsx)(gu,{present:o||l.open,children:l.modal?(0,Ae.jsx)(V2,{...r,ref:t}):(0,Ae.jsx)(j2,{...r,ref:t})})});h0.displayName=nl;var V2=Me.forwardRef((e,t)=>{let a=Va(nl,e.__scopeDialog),o=Me.useRef(null),r=Ha(t,a.contentRef,o);return Me.useEffect(()=>{let l=o.current;if(l)return s0(l)},[]),(0,Ae.jsx)(g0,{...e,ref:r,trapFocus:a.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:ao(e.onCloseAutoFocus,l=>{l.preventDefault(),a.triggerRef.current?.focus()}),onPointerDownOutside:ao(e.onPointerDownOutside,l=>{let n=l.detail.originalEvent,s=n.button===0&&n.ctrlKey===!0;(n.button===2||s)&&l.preventDefault()}),onFocusOutside:ao(e.onFocusOutside,l=>l.preventDefault())})}),j2=Me.forwardRef((e,t)=>{let a=Va(nl,e.__scopeDialog),o=Me.useRef(!1),r=Me.useRef(!1);return(0,Ae.jsx)(g0,{...e,ref:t,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:l=>{e.onCloseAutoFocus?.(l),l.defaultPrevented||(o.current||a.triggerRef.current?.focus(),l.preventDefault()),o.current=!1,r.current=!1},onInteractOutside:l=>{e.onInteractOutside?.(l),l.defaultPrevented||(o.current=!0,l.detail.originalEvent.type==="pointerdown"&&(r.current=!0));let n=l.target;a.triggerRef.current?.contains(n)&&l.preventDefault(),l.detail.originalEvent.type==="focusin"&&r.current&&l.preventDefault()}})}),g0=Me.forwardRef((e,t)=>{let{__scopeDialog:a,trapFocus:o,onOpenAutoFocus:r,onCloseAutoFocus:l,...n}=e,s=Va(nl,a),u=Me.useRef(null),i=Ha(t,u);return _S(),(0,Ae.jsxs)(Ae.Fragment,{children:[(0,Ae.jsx)(Xp,{asChild:!0,loop:!0,trapped:o,onMountAutoFocus:r,onUnmountAutoFocus:l,children:(0,Ae.jsx)(Gp,{role:"dialog",id:s.contentId,"aria-describedby":s.descriptionId,"aria-labelledby":s.titleId,"data-state":fh(s.open),...n,ref:i,onDismiss:()=>s.onOpenChange(!1)})}),(0,Ae.jsxs)(Ae.Fragment,{children:[(0,Ae.jsx)(X2,{titleId:s.titleId}),(0,Ae.jsx)(W2,{contentRef:u,descriptionId:s.descriptionId})]})]})}),dh="DialogTitle",k0=Me.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Va(dh,a);return(0,Ae.jsx)(ya.h2,{id:r.titleId,...o,ref:t})});k0.displayName=dh;var y0="DialogDescription",v0=Me.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Va(y0,a);return(0,Ae.jsx)(ya.p,{id:r.descriptionId,...o,ref:t})});v0.displayName=y0;var b0="DialogClose",x0=Me.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Va(b0,a);return(0,Ae.jsx)(ya.button,{type:"button",...o,ref:t,onClick:ao(e.onClick,()=>r.onOpenChange(!1))})});x0.displayName=b0;function fh(e){return e?"open":"closed"}var S0="DialogTitleWarning",[NN,L0]=pS(S0,{contentName:nl,titleName:dh,docsSlug:"dialog"}),X2=({titleId:e})=>{let t=L0(S0),a=`\`${t.contentName}\` requires a \`${t.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${t.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${t.docsSlug}`;return Me.useEffect(()=>{e&&(document.getElementById(e)||console.error(a))},[a,e]),null},Q2="DialogDescriptionWarning",W2=({contentRef:e,descriptionId:t})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${L0(Q2).contentName}}.`;return Me.useEffect(()=>{let r=e.current?.getAttribute("aria-describedby");t&&r&&(document.getElementById(t)||console.warn(o))},[o,e,t]),null},C0=c0;var I0=m0,w0=p0,R0=h0,A0=k0,T0=v0,E0=x0;var Qt=M(se(),1);function mr({...e}){return(0,Qt.jsx)(C0,{"data-slot":"dialog",...e})}function K2({...e}){let t=sl.useContext(Gs);return t?(0,Qt.jsx)(I0,{"data-slot":"dialog-portal",container:t,...e}):null}function Z2({children:e}){let t=sl.useContext(Gs),[a,o]=sl.useState(!1);return sl.useEffect(()=>o(!0),[]),a&&t?(0,D0.createPortal)(e,t):null}function J2({className:e,...t}){return(0,Qt.jsx)(w0,{"data-slot":"dialog-overlay",className:ft("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",e),...t})}function pr({className:e,children:t,showCloseButton:a=!0,singleContainer:o=!1,...r}){return(0,Qt.jsxs)(o?Z2:K2,{"data-slot":"dialog-portal",children:[(0,Qt.jsx)(J2,{}),(0,Qt.jsxs)(R0,{"data-slot":"dialog-content",className:ft("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",e),...r,children:[t,a&&(0,Qt.jsxs)(E0,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Qt.jsx)($r,{}),(0,Qt.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function M0({className:e,...t}){return(0,Qt.jsx)("div",{"data-slot":"dialog-header",className:ft("flex flex-col gap-2 text-center sm:text-left",e),...t})}function An({className:e,...t}){return(0,Qt.jsx)("div",{"data-slot":"dialog-footer",className:ft("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",e),...t})}function hr({className:e,...t}){return(0,Qt.jsx)(A0,{"data-slot":"dialog-title",className:ft("text-lg leading-none font-semibold",e),...t})}function gr({className:e,...t}){return(0,Qt.jsx)(T0,{"data-slot":"dialog-description",className:ft("text-muted-foreground text-sm",e),...t})}var kr=M(se(),1);function O0({title:e,updatedAt:t,actions:a}){return(0,kr.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,kr.jsxs)("div",{className:"flex items-center gap-3",children:[(0,kr.jsx)(cr,{"aria-hidden":"true",className:"size-7"}),(0,kr.jsxs)("div",{children:[(0,kr.jsx)("h1",{className:"text-xl font-semibold",children:e}),(0,kr.jsxs)("p",{className:"text-xs text-blue-100",children:["\u6570\u636E\u66F4\u65B0\u65F6\u95F4\uFF1A",t]})]})]}),a]})}var Tn="/api/inventory-management/stocktake";function mh(e,t,a){let o=new URLSearchParams({...e,id:t,variant:a,browse:"1"});return`${Tn}/photo?${o}`}async function B0(e,t,a,o,r){let l=new FormData;for(let[s,u]of Object.entries({...e,source:a,clientMutationId:o}))l.append(s,u);l.append("file",t);let{data:n}=await Xt({url:`${Tn}/photo`,method:"POST",data:l,timeout:9e4,signal:r});if(typeof n?.id!="string"||!n.id||n.source!==a||typeof n.uploadedAt!="string"||!Number.isFinite(Date.parse(n.uploadedAt))||typeof n.uploadedBy!="string"||!n.uploadedBy)throw new Error("\u672A\u53D6\u5F97\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5");return n}async function bu(e,t){return(await Xt({url:`${Tn}/${e}`,method:"GET",params:t,timeout:2e4})).data}async function ul(e,t,a=2e4){return(await Xt({url:`${Tn}/${e}`,method:"POST",data:t,timeout:a})).data}async function P0(e){let t=await Xt({url:`${Tn}/people`,method:"GET",params:{query:e,limit:30},timeout:6e4});if(!Array.isArray(t.data))throw new Error("\u76D8\u70B9\u4EBA\u5458\u641C\u7D22\u8FD4\u56DE\u683C\u5F0F\u65E0\u6548");return t.data}var xu=e=>bu("overview",{month:e,browse:"1"});async function N0(e,t,a,o,r=!1){let{data:l}=await Xt.get(`${Tn}/pending-quantities`,{params:{month:e,building:t,scope:a,browse:"1",...r&&{refresh:"1"}},signal:o,timeout:3e4});if(!Array.isArray(l?.rows)||!Number.isSafeInteger(l.unavailable))throw new Error("\u53F0\u8D26\u6570\u636E\u6682\u672A\u8BFB\u5230");return l}var U0=(e,t,a)=>bu("export",{month:e,building:t,scope:a});async function Su(e,t,a="sample"){let o=await bu("sheet",{browse:"1",month:e,building:t,scope:a});if(o===""||o===null)return null;if(!o||typeof o!="object"||!Array.isArray(o.lines))throw new Error("\u76D8\u70B9\u6E05\u5355\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");if(o.month!==e||o.building!==t||(o.scope??"sample")!==a)throw new Error("\u8FD4\u56DE\u7684\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u3001\u697C\u680B\u6216\u76D8\u70B9\u7C7B\u578B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u91CD\u8BD5");return o.scope?o:{...o,scope:a}}var q0=e=>ul("generate",e);function z0(e){let t=e;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||t?.name==="TimeoutError"}async function _0(e){let t=await ul("notify",e),a=["sent","completed","missing","pending","review","unavailable"];if(!Array.isArray(t?.results)||t.results.some(o=>!o||typeof o.building!="string"||!a.includes(o.status)||!Number.isSafeInteger(o.sent)||o.sent<0))throw new Error("\u901A\u77E5\u7ED3\u679C\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");return t}var $c=e=>bu("bulk-status",{id:e.id,month:e.month,building:e.building});async function ph(e,t){let a=Date.now()+12e4;for(;;){if(t?.(e),e.status==="error")throw new Error(e.error||"\u6279\u91CF\u786E\u8BA4\u5931\u8D25\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u8BD5");if(e.status==="success"){let o=await Su(e.month,e.building,e.scope||"review");if(!o)throw new Error("\u6279\u91CF\u786E\u8BA4\u7ED3\u679C\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u65B0\u67E5\u8BE2");return o}if(!["queued","running"].includes(e.status))throw new Error("\u6279\u91CF\u786E\u8BA4\u4EFB\u52A1\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38");if(Date.now()>=a)throw new Error("\u4EFB\u52A1\u4ECD\u5728\u540E\u53F0\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u67E5\u8BE2\u539F\u4EFB\u52A1\u7ED3\u679C");await new Promise(o=>setTimeout(o,2e3));try{e=await $c(e)}catch{throw new Error("\u4EFB\u52A1\u7ED3\u679C\u67E5\u8BE2\u5931\u8D25\uFF0C\u539F\u4EFB\u52A1\u7EE7\u7EED\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u65B0\u67E5\u8BE2")}}}async function H0(e,t){let a;try{a=await ul("bulk-confirm",e)}catch(o){try{a=await $c({...e,id:e.clientMutationId})}catch{throw o}}return"lines"in a&&Array.isArray(a.lines)?a:ph(a,t)}var F0=e=>ul("bulk-undo",e),G0=(e,t,a)=>bu("sync-status",{month:e,building:t,scope:a}),V0=e=>ul("retry-sync",e);async function j0(e,t){try{return await ul(e,t,35e3)}catch(a){let o=a;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(o?.code||"")&&o?.name!=="TimeoutError"&&![502,503,504].includes(o?.response?.status||0))throw a;let r=await Su(t.month,t.building,t.scope).catch(()=>null),l=r?.lines.find(n=>n.inventory.recordId===t.recordId);if(r&&l?.version===t.expectedVersion+1&&l.sync?.clientMutationId===t.clientMutationId&&l.sync.version===l.version)return{line:l,sheetVersion:r.version};throw a}}var X0=e=>ul("complete",e);function Y0(e){return JSON.stringify([e.accountId||e.principalFingerprint||"",e.impersonation?.actorAccountId||"",e.authorizationVersion??null,e.role,e.purchaseBuilding,e.buildings||[],e.specialties||[],e.effectiveAuthorization||null,e.personalRules||[]])}var $2="inventory-stocktake-drafts:v1:";function eT(e){let t=2166136261;for(let a=0;a<e.length;a++)t=Math.imul(t^e.charCodeAt(a),16777619);return(t>>>0).toString(16)}function Eo(e){return!!(e&&typeof e=="object"&&!Array.isArray(e))}function hh(e){return!Eo(e)||typeof e.quantity!="string"||e.quantity.length>100||typeof e.note!="string"||e.note.length>1e3||typeof e.dirty!="boolean"||e.baseVersion!==void 0&&(!Number.isSafeInteger(e.baseVersion)||e.baseVersion<0)||e.quantityUnit!==void 0&&typeof e.quantityUnit!="string"||e.person!==null&&(!Eo(e.person)||typeof e.person.recordId!="string"||typeof e.person.openId!="string"||typeof e.person.name!="string")?!1:e.retry===null||Eo(e.retry)&&typeof e.retry.signature=="string"&&Eo(e.retry.request)&&typeof e.retry.request.clientMutationId=="string"&&!!e.retry.request.clientMutationId}function Q0(e,t){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(e))return!1;if(!t.retry)return!0;try{let[a,o]=JSON.parse(t.retry.signature),{clientMutationId:r,...l}=t.retry.request;return["draft","confirm","refresh-line"].includes(a)&&JSON.stringify(o)===JSON.stringify(l)&&e===`${l.scope||"sample"}:${l.month}:${l.building}:${l.recordId}`}catch{return!1}}function W0(e,t){if(!/^bulk:(review|sample):\d{4}-\d{2}:[^:]+$/.test(e)||!Eo(t))return!1;if(t.retry!==null){if(!Eo(t.retry)||!Eo(t.retry.request)||typeof t.retry.signature!="string")return!1;let{clientMutationId:a,...o}=t.retry.request;if(typeof a!="string"||!a||!Number.isSafeInteger(o.expectedVersion)||!Array.isArray(o.lines)||!o.lines.length||o.scope!=="review"&&!(o.scope==="sample"&&o.balance===!0)||e!==`bulk:${o.scope}:${o.month}:${o.building}`||JSON.stringify(o)!==t.retry.signature)return!1}return t.accepted!==null&&(!Eo(t.accepted)||typeof t.accepted.id!="string"||!t.accepted.id||e!==`bulk:${t.accepted.scope||"review"}:${t.accepted.month}:${t.accepted.building}`||!["queued","running","success","error"].includes(t.accepted.status))?!1:!!(t.retry||t.accepted)}var Ze=class extends Map{constructor(a,o){super();lo(this,"errors",new Map);lo(this,"blocked",new Map);lo(this,"tasks",new Map);lo(this,"owner");lo(this,"permission");lo(this,"prefix");lo(this,"storage");lo(this,"hasIdentity");this.hasIdentity=!!(a.accountId||a.principalFingerprint),this.owner=JSON.stringify([a.accountId||a.principalFingerprint||"",a.impersonation?.actorAccountId||""]),this.permission=JSON.stringify([a.authorizationVersion??null,a.role,a.purchaseBuilding,a.buildings||[],a.specialties||[],a.effectiveAuthorization||null,a.personalRules||[]]);let r=$2+encodeURIComponent(this.owner)+":";this.prefix=r+eT(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!a.accountId&&!a.principalFingerprint))try{for(let l=0;l<this.storage.length;l++){let n=this.storage.key(l);if(n?.startsWith(r))try{let s=JSON.parse(this.storage.getItem(n)||"null");if(!Eo(s)||s.version!==1||s.owner!==this.owner||typeof s.key!="string")throw new Error("invalid");if(s.permission!==this.permission){this.blocked.set(s.key,[...this.blocked.get(s.key)||[],n]);continue}if(n!==this.prefix+encodeURIComponent(s.key))throw new Error("invalid");if(s.key.startsWith("bulk:")&&W0(s.key,s.value))this.tasks.set(s.key,s.value);else if(hh(s.value)&&Q0(s.key,s.value))super.set(s.key,s.value);else throw new Error("invalid")}catch{this.errors.set("*","\u76D8\u70B9\u6062\u590D\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\u540E\u7EE7\u7EED")}}}catch{this.errors.set("*","\u672C\u6D4F\u89C8\u5668\u6682\u4E0D\u80FD\u8BFB\u53D6\u76D8\u70B9\u8349\u7A3F\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u540E\u91CD\u8BD5")}}issue(a){return this.errors.get("*")||this.errors.get(a)||(this.blocked.has(a)?"\u8BE5\u6761\u76D8\u70B9\u6709\u6743\u9650\u53D8\u66F4\u524D\u7684\u672A\u5B8C\u6210\u8BF7\u6C42\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559":"")}recoveryBlocked(a){return this.errors.has("*")||this.blocked.has(a)}write(a,o){if(!this.recoveryBlocked(a))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let r=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:a,value:o});if(r.length>2e6)throw new Error("too large");let l=this.prefix+encodeURIComponent(a);if(this.storage.setItem(l,r),this.storage.getItem(l)!==r)throw new Error("readback");this.errors.delete(a)}catch{this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u672A\u80FD\u5B89\u5168\u4FDD\u5B58\u5230\u6D4F\u89C8\u5668\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u5E76\u91CD\u8BD5\uFF1B\u672C\u6B21\u4E0D\u4F1A\u63D0\u4EA4")}}set(a,o){return!hh(o)||!Q0(a,o)?(this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u683C\u5F0F\u65E0\u6548\uFF0C\u672A\u63D0\u4EA4"),this):(this.write(a,o),super.set(a,o),this)}delete(a){if(this.recoveryBlocked(a))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(a);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(a)}catch{return this.errors.set(a,"\u672C\u5730\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),!1}return super.delete(a)}canDiscardObsoleteDraft(a){let o=this.blocked.get(a);if(!o?.length||!this.storage||this.errors.has("*")||a.startsWith("bulk:"))return!1;try{return o.every(r=>{let l=JSON.parse(this.storage.getItem(r)||"null");return l?.owner===this.owner&&l.key===a&&hh(l.value)&&l.value.retry===null})}catch{return!1}}discardObsoleteDraft(a){if(!this.canDiscardObsoleteDraft(a))return!1;try{for(let o of this.blocked.get(a)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(a),this.errors.delete(a),!0}catch{return!1}}clearConfirmed(a){try{for(let o of this.blocked.get(a)||[])this.storage?.removeItem(o);this.blocked.delete(a)}catch{this.errors.set(a,"\u5DF2\u786E\u8BA4\u7ED3\u679C\u7684\u65E7\u6062\u590D\u8BB0\u5F55\u6E05\u7406\u5931\u8D25\uFF0C\u8BF7\u5237\u65B0\u6838\u5BF9");return}this.delete(a)}saveTask(a,o){if(!W0(a,o)){this.errors.set(a,"\u539F\u6279\u91CF\u76D8\u70B9\u8BF7\u6C42\u683C\u5F0F\u65E0\u6CD5\u6838\u9A8C\uFF0C\u5DF2\u4FDD\u7559\u539F\u8BB0\u5F55");return}this.write(a,o),this.tasks.set(a,o)}readTask(a){return this.issue(a)?null:this.tasks.get(a)||null}deleteTask(a){this.delete(a),this.tasks.delete(a)}assertSaved(a){let o=this.issue(a);if(o)throw new Error(o);if(!this.storage)throw new Error("\u76D8\u70B9\u8BF7\u6C42\u65E0\u6CD5\u5B89\u5168\u4FDD\u5B58\uFF0C\u672C\u6B21\u672A\u63D0\u4EA4")}};function K0(e,t,a,o){return a||{signature:JSON.stringify([e,t]),request:{...t,clientMutationId:o()}}}function Z0(e,t,a,o){if(a.status==="confirmed"){e instanceof Ze?e.clearConfirmed(t):e.delete(t);return}let r=Nu(a,o);r?e.set(t,{...o,baseVersion:a.version,quantityUnit:a.inventory.unit,dirty:r,retry:null}):e.delete(t)}function J0(e,t,a){return!a||e.get(t)?.retry||e instanceof Ze&&e.recoveryBlocked(t)?!1:(e.delete(t),!e.has(t)&&!(e instanceof Ze&&e.issue(t)))}var pt=M(re(),1);function tT(e){return e?.status==="error"&&e.error==="\u5386\u53F2\u56DE\u6267\u5F85\u6838\u5BF9\uFF0C\u672A\u52A0\u5165\u706F\u5854\u540C\u6B65\u961F\u5217"}function $0(e){return tT(e.sync)?"historical":e.sync?.version===e.version?e.sync.status:"pending"}var va=M(re(),1);var ja=M(se(),1);function ed({value:e,onChange:t,search:a,disabled:o,label:r}){let[l,n]=(0,va.useState)(""),[s,u]=(0,va.useState)([]),[i,d]=(0,va.useState)("idle"),[p,f]=(0,va.useState)(!1),[g,L]=(0,va.useState)(0),y=(0,va.useRef)(0),S=(0,va.useId)();return(0,va.useEffect)(()=>{e&&(n(""),f(!1))},[e]),(0,va.useEffect)(()=>{let c=++y.current;if(!p||e||!l.trim()){d("idle");return}d("loading"),u([]);let m=window.setTimeout(()=>{a(l.trim()).then(h=>{y.current===c&&(u(h),d("ready"))}).catch(()=>{y.current===c&&d("error")})},180);return()=>{window.clearTimeout(m),y.current===c&&y.current++}},[l,p,e,a,g]),(0,ja.jsxs)("div",{className:"stocktake-person",onBlur:c=>{c.currentTarget.contains(c.relatedTarget)||f(!1)},children:[(0,ja.jsx)(Fa,{"aria-label":r,role:"combobox","aria-expanded":p&&!e&&!!l.trim(),"aria-controls":S,"aria-autocomplete":"list",value:e?.name??l,disabled:o,placeholder:"\u59D3\u540D / \u5DE5\u53F7",autoComplete:"off",onFocus:()=>f(!0),onKeyDown:c=>{c.key==="Escape"&&f(!1)},onChange:c=>{y.current++,n(c.target.value),f(!0),t(null)}}),p&&!e&&l.trim()&&(0,ja.jsxs)("div",{id:S,className:"stocktake-person-results",role:"listbox","aria-label":"\u5728\u804C\u5458\u5DE5",children:[i==="loading"&&(0,ja.jsx)("p",{role:"status",children:"\u67E5\u627E\u4E2D\u2026"}),i==="error"&&(0,ja.jsx)("button",{type:"button",onClick:()=>L(c=>c+1),children:"\u641C\u7D22\u5931\u8D25\uFF0C\u91CD\u8BD5"}),i==="ready"&&(s.length?s.map(c=>(0,ja.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{y.current++,t(c),n(""),f(!1)},children:[(0,ja.jsx)("span",{children:c.name}),(0,ja.jsx)("small",{children:[c.employeeNo,c.building,c.position].filter(Boolean).join(" \xB7 ")})]},`${c.recordId}:${c.openId}`)):(0,ja.jsx)("p",{children:"\u65E0\u5339\u914D\u5728\u804C\u5458\u5DE5"}))]})]})}var wt=M(re(),1);var ce=M(se(),1),gh="image/jpeg,image/png,image/webp",aT={camera:"\u62CD\u7167\u5165\u53E3",album:"\u76F8\u518C\u6216\u6587\u4EF6",paste:"\u526A\u8D34\u677F",drop:"\u62D6\u653E"};function oT(e){let t=e;return t?.response?.status===400&&t.response.data?.detail==="Bad Request"?"\u7167\u7247\u8BF7\u6C42\u683C\u5F0F\u672A\u88AB\u63A5\u6536\uFF0C\u8BF7\u91CD\u65B0\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||[502,504].includes(t?.response?.status||0)?"\u6682\u672A\u6536\u5230\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u70B9\u51FB\u91CD\u8BD5\u4E0A\u4F20\u3002":et(e)}function aL({target:e,name:t,photos:a=[],canUpload:o,onBusy:r,onPhotoSaved:l,children:n}){let s=(0,wt.useRef)(null),u=(0,wt.useRef)(null),i=(0,wt.useRef)(null),[d,p]=(0,wt.useState)(!1),[f,g]=(0,wt.useState)(!1),[L,y]=(0,wt.useState)([]),[S,c]=(0,wt.useState)(""),[m,h]=(0,wt.useState)(""),[x,k]=(0,wt.useState)(null),R=a.length>=6,I=R?`\u5DF2\u8FBE\u5230\u6BCF\u6761 ${6} \u5F20\u7167\u7247\u4E0A\u9650`:void 0,w=!o||d||R||L.length>0;(0,wt.useEffect)(()=>()=>i.current?.abort(),[]);async function B(O){if(!o||i.current||!O.length)return;let H=new AbortController;i.current=H,p(!0),c(""),h(""),y([]),r(!0);let ae=0;try{for(;ae<O.length;ae++){let Q=O[ae],ze=await B0(e,Q.file,Q.source,Q.id,H.signal);l(e,ze)}h(`\u5DF2\u4FDD\u5B58 ${O.length} \u5F20`)}catch(Q){H.signal.aborted||(y(O.slice(ae)),c(`${O[ae].file.name}\uFF1A${oT(Q)}`))}finally{i.current=null,p(!1),r(!1)}}function N(O,H){if(!O.length||w||i.current)return;if(h(""),O.length+a.length>6){c(`\u6BCF\u6761\u8BB0\u5F55\u6700\u591A ${6} \u5F20\uFF0C\u8FD8\u53EF\u6DFB\u52A0 ${6-a.length} \u5F20\u3002`);return}let ae=O.find(Q=>!gh.split(",").includes(Q.type)||!Q.size||Q.size>10485760);if(ae){c(`${ae.name}\uFF1A\u8BF7\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247\uFF0C\u6BCF\u5F20\u4E0D\u8D85\u8FC7 ${10485760/1024/1024} MB\u3002`);return}B(O.map(Q=>({file:Q,source:H,id:Ma()})))}function ee(O){if(!O.currentTarget.contains(O.target))return;let H=Array.from(O.clipboardData.files),ae=H.length?H:Array.from(O.clipboardData.items).filter(Q=>Q.kind==="file").map(Q=>Q.getAsFile()).filter(Q=>Q!==null);ae.length&&!w&&(O.preventDefault(),N(ae,"paste"))}function J(O){O.dataTransfer.types.includes("Files")&&(O.preventDefault(),g(!1),O.currentTarget.contains(O.target)&&N(Array.from(O.dataTransfer.files),"drop"))}return(0,ce.jsxs)("article",{className:`stocktake-row stocktake-photo-row${f?" is-dragging":""}`,"aria-label":`${t}\u76D8\u70B9`,tabIndex:o?0:void 0,onPaste:ee,onDrop:J,onDragOver:O=>{!O.dataTransfer.types.includes("Files")||!O.currentTarget.contains(O.target)||(O.preventDefault(),O.dataTransfer.dropEffect=w?"none":"copy",w||g(!0))},onDragLeave:O=>{(!(O.relatedTarget instanceof Node)||!O.currentTarget.contains(O.relatedTarget))&&g(!1)},children:[n(o&&(0,ce.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247\u4E0A\u4F20`,title:I,children:[(0,ce.jsx)("input",{ref:s,type:"file",hidden:!0,accept:gh,capture:"environment",disabled:w,"aria-label":`\u62CD\u6444${t}\u6838\u9A8C\u7167\u7247`,onChange:O=>{let H=Array.from(O.target.files||[]);O.target.value="",N(H,"camera")}}),(0,ce.jsx)("input",{ref:u,type:"file",hidden:!0,accept:gh,multiple:!0,disabled:w,"aria-label":`\u9009\u62E9${t}\u6838\u9A8C\u7167\u7247`,onChange:O=>{let H=Array.from(O.target.files||[]);O.target.value="",N(H,"album")}}),L.length>0?(0,ce.jsxs)(ce.Fragment,{children:[(0,ce.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u91CD\u8BD5\u4E0A\u4F20",title:"\u91CD\u8BD5\u4E0A\u4F20",onClick:()=>void B(L),children:(0,ce.jsx)(pu,{})}),(0,ce.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u53D6\u6D88\u91CD\u8BD5",title:"\u53D6\u6D88\u91CD\u8BD5",onClick:()=>{y([]),c("")},children:(0,ce.jsx)($r,{})})]}):(0,ce.jsxs)(ce.Fragment,{children:[(0,ce.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u62CD\u7167","aria-description":I,title:I||"\u62CD\u6444\u6838\u9A8C\u7167\u7247",disabled:w,onClick:()=>s.current?.click(),children:d?(0,ce.jsx)(_t,{className:"animate-spin","aria-hidden":"true"}):(0,ce.jsx)(uu,{"aria-hidden":"true"})}),(0,ce.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u9009\u62E9\u76F8\u518C","aria-description":I,title:I||"\u4ECE\u76F8\u518C\u6216\u6587\u4EF6\u9009\u62E9\u7167\u7247",disabled:w,onClick:()=>u.current?.click(),children:(0,ce.jsx)(du,{"aria-hidden":"true"})})]}),(0,ce.jsx)("span",{role:"status",className:"sr-only",children:d?"\u4FDD\u5B58\u7167\u7247\u4E2D":m})]}),a.length>0&&(0,ce.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247`,children:a.map((O,H)=>(0,ce.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`\u67E5\u770B${t}\u7B2C ${H+1} \u5F20\u6838\u9A8C\u7167\u7247`,onClick:()=>k(O),children:[(0,ce.jsx)(tL,{url:mh(e,O.id,"thumbnail"),thumbnail:!0}),H===0&&a.length>1&&(0,ce.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:a.length})]},O.id))})),S&&(0,ce.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:S}),x&&(0,ce.jsx)(mr,{open:!0,onOpenChange:O=>{O||k(null)},children:(0,ce.jsxs)(pr,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,ce.jsxs)(M0,{children:[(0,ce.jsxs)(hr,{children:[t," \xB7 \u6838\u9A8C\u7167\u7247"]}),(0,ce.jsxs)(gr,{children:[aT[x.source]," \xB7 ",x.uploadedBy," \xB7 \u767B\u8BB0\u4E8E ",new Date(x.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,ce.jsx)(tL,{url:mh(e,x.id,"original")})]})})]})}function tL({url:e,thumbnail:t=!1}){let a=(0,wt.useContext)(Fs)?.stocktakeImpersonating,[o,r]=(0,wt.useState)(!1),[l,n]=(0,wt.useState)();if((0,wt.useEffect)(()=>{if(!a||o)return;let u=new AbortController,i="";return Xt.get(e,{responseType:"blob",signal:u.signal}).then(({data:d})=>{u.signal.aborted||(i=URL.createObjectURL(d),n({url:e,src:i}))}).catch(()=>{u.signal.aborted||r(!0)}),()=>{u.abort(),i&&URL.revokeObjectURL(i)}},[o,a,e]),o)return t?(0,ce.jsx)(cu,{"aria-hidden":"true"}):(0,ce.jsxs)("div",{className:"stocktake-evidence-status",children:["\u7167\u7247\u52A0\u8F7D\u5931\u8D25 ",(0,ce.jsx)(Z,{variant:"outline",onClick:()=>{n(void 0),r(!1)},children:"\u91CD\u65B0\u52A0\u8F7D"})]});let s=a?l?.url===e?l.src:"":e;return s?(0,ce.jsx)("img",{src:s,alt:t?"":"\u5E26\u6C34\u5370\u7684\u76D8\u70B9\u6838\u9A8C\u7167\u7247",loading:t?"lazy":void 0,decoding:"async",onError:()=>r(!0),className:t?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,ce.jsx)(_t,{className:"animate-spin","aria-label":"\u6B63\u5728\u8BFB\u53D6\u7167\u7247"})}var V=M(se(),1),oL=(0,pt.memo)(function({line:t,inventoryIssue:a,month:o,scope:r="sample",readOnly:l,syncState:n,syncWorkerEnabled:s,searchPeople:u,onSaved:i,onPhotoSaved:d,onBusy:p,drafts:f}){let g=n??$0(t),L=nr(),y=Oa(L,"update",t.inventory),S=Oa(L,"confirm",t.inventory),c=`${r}:${o}:${t.inventory.building}:${t.inventory.recordId}`,m=(0,pt.useId)(),h=t.status==="confirmed"||l||!y&&!S?void 0:f.get(c),x=t.inventory.unit,k=h&&!h.retry&&Wh(t,h)?{...h,baseVersion:t.version,quantityUnit:x,quantity:""}:h,[R,I]=(0,pt.useState)(k?.quantity??(t.actualQuantity===null?"":String(t.actualQuantity))),[w,B]=(0,pt.useState)(k?k.person:t.confirmer),[N,ee]=(0,pt.useState)(!1),[J,O]=(0,pt.useState)(k?.note??t.note),[,H]=(0,pt.useState)(0),[ae,Q]=(0,pt.useState)(k?.retry?"error":"ready"),[ze,z]=(0,pt.useState)(null),[Rt,ge]=(0,pt.useState)(k?.retry?"\u4E0A\u6B21\u4FDD\u5B58\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5\u3002":""),j=Nu(t,{quantity:R,person:w,note:J}),Ve=(0,pt.useRef)(!1),W=(0,pt.useRef)(k?.retry??null),[Se,xt]=(0,pt.useState)(t.version);Se!==t.version&&(xt(t.version),!k&&!W.current&&(I(t.actualQuantity===null?"":String(t.actualQuantity)),B(t.confirmer),O(t.note))),(0,pt.useEffect)(()=>{if(l||!y&&!S)return;if(!j&&!W.current){f.delete(c);return}f.set(c,{baseVersion:k?.baseVersion??t.version,quantityUnit:W.current?k?.quantityUnit:x,quantity:R,person:w,note:J,dirty:j,retry:W.current});let Ie=f instanceof Ze?f.issue(c):"";Ie&&(ge(Ie),Q("error"))},[f,c,R,w,J,j,x,l,y,S]),(0,pt.useEffect)(()=>{t.status==="confirmed"&&(I(String(t.actualQuantity)),B(t.confirmer),O(t.note),f instanceof Ze?f.clearConfirmed(c):f.delete(c))},[t.status,t.actualQuantity,t.confirmer,t.note,f,c]);let X=!!W.current,Y;try{Y=W.current?JSON.parse(W.current.signature)[0]:void 0}catch{}let rt=f instanceof Ze?f.issue(c):"",he=f instanceof Ze&&!!f.readTask(`bulk:${r}:${o}:${t.inventory.building}`),Xe=k?.baseVersion!==void 0&&k.baseVersion!==t.version&&!X,ke=N||!!he||l||!y&&!S||t.status==="confirmed"||ae==="submitting"||f instanceof Ze&&f.recoveryBlocked(c)||Xe,ye=!l&&(y||S)&&!he&&!X&&ae!=="submitting"&&!(f instanceof Ze&&f.recoveryBlocked(c)),Ft=!!he||X||Xe||!!rt||l||!y&&!S||t.status==="confirmed"||ae==="submitting",lt=R.trim()&&Number.isFinite(Number(R))?Math.round((Number(R)-t.inventory.quantity)*1e3)/1e3:null,At=()=>{Q("ready"),ge("")};async function F(Ie){if(Ve.current||ke||W.current&&Y!==Ie)return;let $=!!W.current;if(Ie==="confirm"?!S:!y)return;let Oe;try{if(Oe=W.current?W.current.request.actualQuantity:Kh(R),Ie==="confirm"&&!W.current){if(Oe===null)throw new Error("\u8BF7\u586B\u5199\u5B9E\u9645\u6570\u91CF");if(!w)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");if(lt!==0&&!J.trim())throw new Error("\u8BF7\u586B\u5199\u5DEE\u5F02\u8BF4\u660E")}}catch(_e){Q("error"),ge(et(_e));return}let Je={scope:r,month:o,building:t.inventory.building,recordId:t.inventory.recordId,expectedVersion:t.version,...Ie==="confirm"?{expectedBookQuantity:t.inventory.quantity}:{},actualQuantity:Oe,confirmer:w,note:J};W.current=K0(Ie,Je,W.current,()=>Ma()),f.set(c,{quantityUnit:$?k?.quantityUnit:x,quantity:R,person:w,note:J,dirty:j,retry:W.current});try{f instanceof Ze&&f.assertSaved(c)}catch(_e){$||(W.current=null,f.set(c,{baseVersion:t.version,quantityUnit:x,quantity:R,person:w,note:J,dirty:j,retry:null})),Q("error"),ge(et(_e));return}Ve.current=!0,Q("submitting"),z(Ie),ge(""),p(t.inventory.recordId,!0);try{let _e=await j0(Ie,W.current.request);W.current=null,Z0(f,c,_e.line,{quantity:_e.line.inventory.unit===x?R:"",person:w,note:J}),i(_e.line,_e.sheetVersion);let na=f instanceof Ze?f.issue(c):"";ge(na),Q(na?"error":"success")}catch(_e){let na=_e?.response?.status;!$&&na&&[400,403,404,409,422].includes(na)&&(W.current=null,f.set(c,{baseVersion:t.version,quantityUnit:x,quantity:R,person:w,note:J,dirty:j,retry:null})),Q("error"),ge(et(_e))}finally{Ve.current=!1,z(null),p(t.inventory.recordId,!1)}}let nt=(Ie,$)=>(0,V.jsxs)(V.Fragment,{children:[(0,V.jsxs)("div",{className:"stocktake-item",children:[(0,V.jsx)("strong",{title:t.inventory.name,children:t.inventory.name}),(0,V.jsx)("small",{children:[t.inventory.sku,t.inventory.specification,t.inventory.specialty||"\u672A\u586B\u4E13\u4E1A"].filter(Boolean).join(" \xB7 ")}),(0,V.jsx)("span",{className:"stocktake-mobile-location",children:t.inventory.location}),$]}),(0,V.jsx)("span",{className:"stocktake-location",children:t.inventory.location||"\u2014"}),(0,V.jsx)("div",{className:"stocktake-reasons",children:t.reasons.map(Oe=>(0,V.jsx)(al,{variant:"outline",className:Oe==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:Oe==="random"?"\u62BD\u67E5":"\u53D8\u52A8"},Oe))}),(0,V.jsxs)("div",{className:"stocktake-number",children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u53F0\u8D26"}),a?(0,V.jsx)("small",{title:"\u8BF7\u6838\u5BF9\u5E93\u5B58\u53F0\u8D26",children:a}):t.inventory.quantity,(0,V.jsx)("small",{children:t.inventory.unit})]}),(0,V.jsxs)("div",{className:"stocktake-actual",children:[(0,V.jsxs)("label",{children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u5B9E\u76D8"}),t.quantityReviewRequired&&(0,V.jsxs)("small",{children:[t.previousCount&&(0,V.jsxs)(V.Fragment,{children:["\u539F\u5B9E\u76D8 ",t.previousCount.quantity,t.previousCount.unit,"\uFF0C"]}),"\u8BF7\u6309",x||"\u5F53\u524D\u5355\u4F4D","\u586B\u5199\u5B9E\u76D8\u6570\u91CF"]}),(0,V.jsx)(Fa,{"aria-label":`${t.inventory.name}\u5B9E\u9645\u6570\u91CF`,inputMode:"decimal",value:R,placeholder:"\u6570\u91CF",disabled:Ft,onChange:Oe=>{I(Oe.target.value),At()}})]}),Ie]}),(0,V.jsxs)("div",{className:`stocktake-number ${lt?"stocktake-difference":""}`,children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u5DEE\u5F02"}),lt===null?"\u2014":lt>0?`+${lt}`:lt]}),(0,V.jsxs)("div",{className:"stocktake-confirmer",children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u786E\u8BA4\u4EBA"}),t.status==="confirmed"?(0,V.jsxs)("span",{children:[t.confirmer?.name,(0,V.jsx)("small",{className:"stocktake-confirmed-time",children:t.confirmedAt?new Date(t.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,V.jsx)(ed,{label:`${t.inventory.name}\u786E\u8BA4\u4EBA`,value:w,disabled:Ft,search:u,onChange:Oe=>{B(Oe),At()}})]}),(0,V.jsx)("div",{className:"stocktake-row-actions",children:t.status==="confirmed"?s&&g==="error"?(0,V.jsx)(al,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"\u5DF2\u786E\u8BA4 \xB7 \u7ED3\u679C\u5F85\u6838\u5BF9"}):s&&(g==="pending"||g==="syncing")?(0,V.jsx)(al,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"\u5DF2\u786E\u8BA4 \xB7 \u540E\u53F0\u540C\u6B65\u4E2D"}):(0,V.jsx)(al,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"\u5DF2\u786E\u8BA4"}):(0,V.jsxs)(V.Fragment,{children:[y&&(0,V.jsx)(Z,{size:"sm",variant:"ghost",disabled:ke||!y||X&&Y!=="draft",onClick:()=>void F("draft"),children:ae==="submitting"&&ze==="draft"?"\u6682\u5B58\u4E2D":X&&Y==="draft"?"\u6838\u5BF9\u539F\u6682\u5B58":"\u6682\u5B58"}),S&&(0,V.jsx)(Z,{size:"sm",disabled:ke||!S||X&&Y!=="confirm",onClick:()=>void F("confirm"),children:ae==="submitting"&&ze==="confirm"?"\u786E\u8BA4\u4E2D":X&&Y==="confirm"?"\u6838\u5BF9\u539F\u786E\u8BA4":"\u786E\u8BA4"})]})}),(J.length>0||lt!==null&&lt!==0)&&(0,V.jsxs)("label",{className:"stocktake-line-note",children:[(0,V.jsx)("span",{children:"\u5DEE\u5F02\u8BF4\u660E"}),(0,V.jsx)(Fa,{"aria-label":`${t.inventory.name}\u5DEE\u5F02\u8BF4\u660E`,value:J,disabled:Ft,maxLength:1e3,onChange:Oe=>{O(Oe.target.value),At()}})]}),!y&&!S&&t.status==="draft"&&(0,V.jsx)("div",{className:"stocktake-line-feedback",children:L.stocktakeReadOnly?"\u5F53\u524D\u4F1A\u8BDD\u53EA\u8BFB":Oa(L,"update")||Oa(L,"confirm")?"\u6B64\u6761\u76EE\u4E0D\u5728\u53EF\u529E\u7406\u7684\u4E13\u4E1A\u8303\u56F4\u5185\uFF0C\u4EC5\u4F9B\u67E5\u770B":"\u5F53\u524D\u8D26\u53F7\u4EC5\u6709\u67E5\u770B\u6743\u9650"}),he&&(0,V.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"\u672C\u697C\u6279\u91CF\u8BF7\u6C42\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u6253\u5F00\u6279\u91CF\u786E\u8BA4\u67E5\u8BE2\u539F\u4EFB\u52A1\u3002"}),X&&Y==="refresh-line"&&(0,V.jsx)(Z,{size:"sm",variant:"outline",disabled:ke||!y,onClick:()=>void F("refresh-line"),children:"\u6838\u5BF9\u539F\u53F0\u8D26\u5237\u65B0"}),rt&&(0,V.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[rt,f instanceof Ze&&f.canDiscardObsoleteDraft(c)&&(0,V.jsx)(Z,{size:"sm",variant:"outline",disabled:l||!y&&!S||!!he||X||ae==="submitting",onClick:()=>{if(!(l||!y&&!S||he||X||ae==="submitting")){if(!f.discardObsoleteDraft(c)){ge("\u65E7\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),Q("error");return}I(t.actualQuantity===null?"":String(t.actualQuantity)),B(t.confirmer),O(t.note),ge(""),Q("ready"),H(Oe=>Oe+1)}},children:"\u653E\u5F03\u65E7\u8349\u7A3F\uFF0C\u91CD\u65B0\u6838\u5BF9"})]}),Xe&&(0,V.jsxs)("div",{role:"alert",children:["\u670D\u52A1\u5668\u76D8\u70B9\u6570\u636E\u5DF2\u66F4\u65B0\uFF0C\u539F\u8349\u7A3F\u5DF2\u4FDD\u7559\u3002",(0,V.jsx)(Z,{variant:"outline",size:"sm",disabled:!ye,onClick:()=>{if(!J0(f,c,ye)){ge("\u539F\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),Q("error");return}I(t.actualQuantity===null?"":String(t.actualQuantity)),B(t.confirmer),O(t.note),ge(""),Q("ready")},children:"\u4F7F\u7528\u670D\u52A1\u5668\u6700\u65B0\u6570\u636E"})]}),(j||ae==="error"||ae==="success")&&t.status!=="confirmed"&&(0,V.jsx)("div",{className:"stocktake-line-feedback",role:ae==="error"?"alert":"status",children:ae==="error"?(0,V.jsxs)(V.Fragment,{children:[(0,V.jsx)("span",{children:Rt}),y&&!X&&Rt.includes("\u5E93\u5B58\u5DF2\u53D8\u5316")&&(0,V.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>void F("refresh-line"),children:"\u66F4\u65B0\u53F0\u8D26\u6570\u91CF"})]}):ae==="success"&&!j?"\u8349\u7A3F\u5DF2\u4FDD\u5B58":j?"\u672A\u4FDD\u5B58":null})]});return(0,V.jsx)(aL,{target:{month:o,building:t.inventory.building,recordId:t.inventory.recordId,scope:r},name:t.inventory.name,photos:t.photos,canUpload:!Ft&&y,onBusy:Ie=>{ee(Ie),p(`photo:${c}:${m}`,Ie)},onPhotoSaved:d,children:nt})});var yr=M(se(),1);function rL({month:e,onChange:t,label:a,disabled:o=!1}){let r=Bu();return(0,yr.jsxs)("div",{role:"group","aria-label":`${a}\u5207\u6362`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,yr.jsx)(Z,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0A\u4E2A\u6708`,disabled:o||e<="2000-01",onClick:()=>t(hd(e,-1)),children:(0,yr.jsx)(Zr,{})}),(0,yr.jsx)(Fa,{"aria-label":a,type:"month",value:e,min:"2000-01",max:r,disabled:o,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:l=>{let n=l.target.value;n&&Pu(n,r)===n&&t(n)}}),(0,yr.jsx)(Z,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0B\u4E2A\u6708`,disabled:o||e>=r,onClick:()=>t(hd(e,1)),children:(0,yr.jsx)(Jr,{})})]})}var Ua=M(re(),1);var de=M(se(),1);function lL({open:e,onOpenChange:t,sheet:a,pending:o,currentMatches:r,balance:l=!1,profession:n,search:s,drafts:u,searchPeople:i,onSubmitting:d,onSaved:p,onAccepted:f,onSelectionExpired:g}){let L=u instanceof Ze?u:null,y=a.scope||"review",S=`bulk:${y}:${a.month}:${a.building}`,c=L?.readTask(S),m=c?.retry?.request,h=!c||!!(m&&m.month===a.month&&m.building===a.building&&m.scope===y&&typeof m.clientMutationId=="string"&&Array.isArray(m.lines)||!m&&c.accepted?.month===a.month&&c.accepted?.building===a.building&&typeof c.accepted?.id=="string"),[x,k]=(0,Ua.useState)(h&&m?.confirmer||null),[R,I]=(0,Ua.useState)("ready"),[w,B]=(0,Ua.useState)(""),[N,ee]=(0,Ua.useState)([]),J=(0,Ua.useRef)(!1),O=(0,Ua.useRef)(h&&c?.accepted||null),H=(0,Ua.useRef)(h&&c?.retry||null),[ae,Q]=(0,Ua.useState)(0),ze=H.current?.request,z=!!(ze||O.current),Rt=ze?.lines.length??O.current?.count??o.length,ge=nr(),j=ge.specialties||[],Ve=Ao(ge,"confirm",o),W=ge.effectiveAuthorization?.baseline.rules.some(he=>he.id==="lighthouse-stocktake-manage"),Se=n==="unassigned"?"\u672A\u586B\u4E13\u4E1A":n==="all"||n==="own"?j.length?j.join("\u3001")+(W?"\u53CA\u672A\u586B\u4E13\u4E1A":""):"\u5168\u90E8\u4E13\u4E1A":n;(0,Ua.useEffect)(()=>{e&&(I("ready"),B(""),a.bulkTask&&["queued","running"].includes(a.bulkTask.status)?(O.current=a.bulkTask,k(a.bulkTask.confirmer||null),Y()):a.bulkTask?.confirmer&&k(a.bulkTask.confirmer))},[e]);let xt=he=>`${y}:${a.month}:${a.building}:${he}`,X=he=>{let Xe=O.current?.status==="success"?O.current.failures??[]:he.latestBulk?.failures??[],ke=H.current?.request.lines.map(ye=>ye.recordId)??he.latestBulk?.recordIds??[];Q(O.current?.confirmedCount??ke.length-Xe.length);for(let ye of Vh(he.lines,ke,Xe))u.delete(xt(ye));H.current=null,O.current=null,L?.deleteTask(S),p(he),ee(Xe),I("success")};async function Y(){if(J.current)return;if(!h||L?.recoveryBlocked(S)){B(L?.issue(S)||"\u539F\u6279\u91CF\u8BF7\u6C42\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),I("error");return}let he=!!(H.current||O.current);B("");try{let Xe=$=>{O.current=$.status==="error"?null:$,L?.saveTask(S,{retry:H.current,accepted:O.current}),I("accepted"),f?.($)},ke=H.current?.request,ye=ke?.lines??o.map($=>({recordId:$.inventory.recordId,expectedVersion:$.version})),Ft=new Map(r.map($=>[$.inventory.recordId,$.version])),lt=ye.length===Ft.size&&ye.every($=>Ft.get($.recordId)===$.expectedVersion);if(ke&&!O.current&&(!lt||ke.expectedVersion!==a.version)){J.current=!0,I("accepted"),d(!0);let $=await $c({...ke,id:ke.clientMutationId});if($.id!==ke.clientMutationId||$.month!==a.month||$.building!==a.building||($.scope||"review")!==y)throw new Error("\u539F\u6279\u6B21\u4FE1\u606F\u4E0D\u5339\u914D\uFF0C\u5DF2\u4FDD\u7559\u8BF7\u6C42\uFF0C\u8BF7\u7A0D\u540E\u6838\u5BF9\u3002");if($.status==="error"){if(ke.expectedVersion!==a.version&&!$.confirmedCount){H.current=null,L?.deleteTask(S),t(!1),g?.();return}throw new Error("\u539F\u6279\u6B21\u672A\u5B8C\u6210\uFF0C\u8BF7\u6062\u590D\u539F\u7B5B\u9009\u8303\u56F4\u540E\u91CD\u8BD5\u3002")}O.current=$}if(O.current){J.current=!0,I("accepted"),d(!0);let $=await ph(O.current,Xe);X($);return}if(!lt||!o.length)throw new Error("\u7B5B\u9009\u7ED3\u679C\u5DF2\u53D8\u5316\uFF0C\u8BF7\u5173\u95ED\u540E\u91CD\u65B0\u6838\u5BF9\u3002");if(!H.current&&o.some($=>u.get(xt($.inventory.recordId))?.retry))throw new Error("\u8BF7\u5148\u6838\u5BF9\u539F\u5355\u6761\u76D8\u70B9\u8BF7\u6C42\uFF0C\u518D\u529E\u7406\u6279\u91CF\u786E\u8BA4");if(!Ve)throw new Error("\u5F53\u524D\u6743\u9650\u4E0D\u80FD\u786E\u8BA4\u6240\u9009\u76D8\u70B9\u6761\u76EE");if(!x)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");let At=H.current?.request.lines||Yh({...a,lines:o},u),F={scope:y,...l?{balance:!0}:{},month:a.month,building:a.building,expectedVersion:a.version,confirmer:x,lines:At},nt=JSON.stringify(F);H.current||(H.current={signature:nt,request:{...F,clientMutationId:Ma()}}),L?.saveTask(S,{retry:H.current,accepted:O.current}),L?.assertSaved(S),J.current=!0,I("submitting"),d(!0);let Ie=await H0(H.current.request,Xe);X(Ie)}catch(Xe){let ke=Xe?.response?.status;H.current&&!he&&!O.current&&(!J.current||ke&&[400,403,404,409,422].includes(ke))&&(H.current=null,L?.deleteTask(S)),B(et(Xe)),I("error")}finally{J.current=!1,d(!1)}}let rt=he=>{R==="submitting"||R==="accepted"||(he&&(I("ready"),B("")),t(he))};return(0,de.jsx)(mr,{open:e,onOpenChange:rt,children:(0,de.jsxs)(pr,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,de.jsx)(hr,{children:R==="success"?N.length?"\u90E8\u5206\u6761\u76EE\u5DF2\u786E\u8BA4":"\u6279\u91CF\u786E\u8BA4\u6210\u529F":l?"\u4E00\u952E\u76D8\u5E73 \xB7 "+(y==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8"):z?"\u6838\u5BF9\u6279\u91CF\u786E\u8BA4\u7ED3\u679C":"\u4E00\u952E\u786E\u8BA4\u5E93\u5B58\u6838\u76D8"}),(0,de.jsx)(gr,{className:"sr-only",children:z?"\u6838\u5BF9\u4E0A\u6B21\u6279\u91CF\u786E\u8BA4\u7684\u7ED3\u679C":"\u786E\u8BA4\u5F53\u524D\u7B5B\u9009\u8303\u56F4\u5185\u6240\u6709\u5206\u9875\u7684\u5F85\u76D8\u6761\u76EE"}),R==="success"?N.length?(0,de.jsxs)("div",{className:"space-y-2",children:[(0,de.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[a.building,"\u672C\u6B21\u5DF2\u786E\u8BA4 ",ae," \u9879\uFF0C",N.length," \u9879\u672A\u786E\u8BA4\uFF0C\u5DF2\u4FDD\u7559\u8349\u7A3F\u4F9B\u91CD\u8BD5\u3002"]}),(0,de.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:N.map(he=>(0,de.jsxs)("li",{children:[he.name,"\uFF1A",he.reason]},he.recordId))})]}):(0,de.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[a.building,y==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8","\u5DF2\u786E\u8BA4 ",ae," \u9879\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"]}):(0,de.jsxs)(de.Fragment,{children:[(0,de.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,de.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,de.jsx)("strong",{children:z?`\u539F\u6279\u6B21 ${Rt} \u9879`:`${Rt} \u9879\u5F85\u786E\u8BA4`})]}),z?(0,de.jsx)("p",{className:"text-sm text-slate-600",children:"\u6B63\u5728\u6838\u5BF9\u539F\u6279\u6B21\u3002\u7B5B\u9009\u8303\u56F4\u53D8\u5316\u540E\u53EA\u67E5\u8BE2\u539F\u7ED3\u679C\uFF0C\u4E0D\u63D0\u4EA4\u65B0\u8BB0\u5F55\u3002"}):(0,de.jsxs)("div",{className:"space-y-1 text-sm text-slate-600",children:[(0,de.jsxs)("p",{className:"break-all",children:[Se,s&&` \xB7 \u641C\u7D22\u201C${s}\u201D`]}),l?(0,de.jsxs)(de.Fragment,{children:[(0,de.jsx)("p",{children:"\u4EC5\u5C06\u672C\u6E05\u5355\u5F53\u524D\u7B5B\u9009\u4E0B\u5404\u9875\u7684\u7A7A\u767D\u5F85\u76D8\u9879\u6309\u53F0\u8D26\u6570\u91CF\u786E\u8BA4\u3002\u8BF7\u5148\u6838\u5B9E\u5B9E\u7269\u4E0E\u53F0\u8D26\u4E00\u81F4\u3002"}),(0,de.jsx)("p",{children:"\u8DF3\u8FC7\u5DF2\u586B\u5199\u3001\u5DF2\u6709\u8349\u7A3F\u548C\u9700\u6838\u67E5\u7684\u6761\u76EE\uFF0C\u4E0D\u4FEE\u6539\u5E93\u5B58\uFF0C\u4E5F\u4E0D\u81EA\u52A8\u7ED3\u5355\u3002"}),!Rt&&(0,de.jsx)("p",{role:"status",children:"\u5F53\u524D\u8303\u56F4\u5185\u6CA1\u6709\u53EF\u76D8\u5E73\u7684\u7A7A\u767D\u6761\u76EE\u3002"})]}):(0,de.jsxs)(de.Fragment,{children:[(0,de.jsx)("p",{children:"\u4EC5\u786E\u8BA4\u5F53\u524D\u7B5B\u9009\u547D\u4E2D\u7684\u53EF\u529E\u7406\u5F85\u76D8\u9879\uFF0C\u5305\u542B\u5176\u4ED6\u5206\u9875\u3002\u5DF2\u76D8\u548C\u7B5B\u9009\u5916\u7684\u8BB0\u5F55\u4FDD\u6301\u4E0D\u53D8\u3002"}),(0,de.jsx)("p",{children:"\u4FDD\u7559\u624B\u586B\u6570\u91CF\uFF0C\u7A7A\u767D\u6570\u91CF\u6309\u53F0\u8D26\u8865\u9F50\u3002"})]})]}),(0,de.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,de.jsx)("span",{children:"\u6279\u91CF\u786E\u8BA4\u4EBA"}),(0,de.jsx)(ed,{label:"\u6279\u91CF\u786E\u8BA4\u4EBA",value:x,onChange:k,search:i,disabled:R==="submitting"||R==="accepted"||!!H.current})]}),R==="accepted"&&(0,de.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"\u8BF7\u6C42\u5DF2\u53D7\u7406\uFF0C\u6B63\u5728\u6838\u67E5\u4EBA\u5458\u548C\u5E93\u5B58\u2026"}),w&&(0,de.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:w})]}),(0,de.jsxs)(An,{children:[(0,de.jsx)(Z,{variant:"outline",disabled:R==="submitting"||R==="accepted",onClick:()=>rt(!1),children:R==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),R!=="success"&&(0,de.jsx)(Z,{disabled:R==="submitting"||R==="accepted"||!z&&!Ve||!o.length&&!O.current&&!H.current,onClick:()=>void Y(),children:R==="accepted"?"\u5904\u7406\u4E2D\u2026":R==="submitting"?"\u6B63\u5728\u63D0\u4EA4\u2026":O.current?"\u67E5\u8BE2\u5904\u7406\u7ED3\u679C":H.current?"\u6838\u5BF9\u539F\u6279\u91CF\u8BF7\u6C42":`\u786E\u8BA4\u8FD9 ${Rt} \u9879`})]})]})})}var vr=M(re(),1);var bt=M(se(),1);function nL({open:e,onOpenChange:t,sheet:a,onSubmitting:o,onSaved:r}){let l=Bc(nr(),a),[n,s]=(0,vr.useState)("ready"),[u,i]=(0,vr.useState)(""),d=(0,vr.useRef)(!1),p=(0,vr.useRef)(null);(0,vr.useEffect)(()=>{e&&(s("ready"),i(""))},[e]);let f=a.latestBulk;async function g(){if(!(!l||d.current||!f||f.status!=="confirmed")){d.current=!0,s("submitting"),i(""),o(!0);try{(!p.current||p.current.batchId!==f.id||p.current.expectedVersion!==a.version)&&(p.current={month:a.month,building:a.building,scope:a.scope||"review",expectedVersion:a.version,batchId:f.id,clientMutationId:Ma()}),r(await F0(p.current)),p.current=null,s("success")}catch(L){i(et(L)),s("error")}finally{d.current=!1,o(!1)}}}return(0,bt.jsx)(mr,{open:e,onOpenChange:L=>{d.current||t(L)},children:(0,bt.jsxs)(pr,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,bt.jsx)(hr,{children:n==="success"?"\u6279\u91CF\u786E\u8BA4\u5DF2\u64A4\u9500":"\u64A4\u9500\u6700\u8FD1\u4E00\u6B21\u6279\u91CF\u786E\u8BA4"}),(0,bt.jsx)(gr,{className:"sr-only",children:"\u6062\u590D\u672C\u6279\u6761\u76EE\u7684\u786E\u8BA4\u524D\u8349\u7A3F\uFF0C\u4FDD\u7559\u5176\u4ED6\u786E\u8BA4\u8BB0\u5F55"}),n==="success"?(0,bt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"\u5DF2\u6062\u590D\u5F85\u76D8\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"}):(0,bt.jsxs)(bt.Fragment,{children:[(0,bt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,bt.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,bt.jsxs)("strong",{children:[f?.count||0," \u9879"]})]}),(0,bt.jsxs)("p",{className:"text-sm text-slate-600",children:["\u786E\u8BA4\u4EBA\uFF1A",f?.confirmer.name," \xB7"," ",f?.confirmedAt?new Date(f.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"\u2014"]}),(0,bt.jsx)("p",{className:"text-sm text-slate-600",children:"\u6062\u590D\u8FD9\u6279\u6761\u76EE\u786E\u8BA4\u524D\u7684\u6570\u91CF\u3001\u786E\u8BA4\u4EBA\u548C\u5F85\u76D8\u72B6\u6001\u3002\u6B64\u524D\u9010\u9879\u786E\u8BA4\u7684\u8BB0\u5F55\u4FDD\u7559\u3002"}),u&&(0,bt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:u})]}),(0,bt.jsxs)(An,{children:[(0,bt.jsx)(Z,{variant:"outline",disabled:n==="submitting",onClick:()=>t(!1),children:n==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),n!=="success"&&(0,bt.jsx)(Z,{disabled:!l||n==="submitting"||f?.status!=="confirmed",onClick:()=>void g(),children:n==="submitting"?"\u6B63\u5728\u64A4\u9500\u2026":"\u64A4\u9500\u672C\u6279\u786E\u8BA4"})]})]})})}var C=M(se(),1),sL=50,rT={sent:"\u5DF2\u53D1\u9001\u901A\u77E5",completed:"\u5DF2\u5B8C\u6210\uFF0C\u672A\u53D1\u9001",missing:"\u672A\u751F\u6210\uFF0C\u672A\u53D1\u9001",pending:"\u53D1\u9001\u7ED3\u679C\u5F85\u786E\u8BA4\uFF0C\u8BF7\u52FF\u91CD\u590D\u53D1\u9001",review:"\u56DE\u6267\u5F85\u6838\u5BF9\uFF0C\u8BF7\u52FF\u91CD\u590D\u53D1\u9001",unavailable:"\u672A\u80FD\u53D1\u9001\uFF0C\u8BF7\u6838\u5BF9\u8D23\u4EFB\u4EBA\u548C\u901A\u77E5\u914D\u7F6E"},lT=e=>`${rT[e.status]}${e.sent>0?` \xB7 \u5DF2\u901A\u77E5\u5E93\u623F\u8D23\u4EFB\u4EBA ${e.sent} \u4EBA`:""}`,td=Bu;function kh({onBack:e,allowedBuildings:t=mc,month:a,onMonthChange:o,scope:r,onScopeChange:l,initialBuilding:n,onBuildingChange:s,initialFilter:u,drafts:i,readOnlyReason:d}){let p=nr(),f=p.specialties||[],[g,L]=(0,D.useState)(()=>f.length?"own":"all"),y=(0,D.useCallback)(b=>Gh(b,g,p.specialties||[]),[g,p.specialties]),S=p.stocktakeReadOnly===!0,c=Oa(p,"create"),m=n&&t.includes(n)?n:t[0],[h,x]=(0,D.useState)(null),[k,R]=(0,D.useState)(null),I=!!k&&(k.lines.length>0?k.lines.every(b=>y(b.inventory.specialty)):!f.length&&g==="all"),w=Ao(p,"confirm",k?.lines||[]),B=Ao(p,"update",k?.lines||[]),N=Bc(p,k),[ee,J]=(0,D.useState)("loading"),[O,H]=(0,D.useState)(""),[ae,Q]=(0,D.useState)(!1),[ze,z]=(0,D.useState)(null),Rt=(0,D.useRef)(!1),ge=(0,D.useRef)(!0);(0,D.useEffect)(()=>(ge.current=!0,()=>{ge.current=!1}),[]);let[j,Ve]=(0,D.useState)(null),[W,Se]=(0,D.useState)("idle"),[xt,X]=(0,D.useState)(""),[Y,rt]=(0,D.useState)(!1),[he,Xe]=(0,D.useState)(0),[ke,ye]=(0,D.useState)(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),[Ft,lt]=(0,D.useState)(""),[At,F]=(0,D.useState)(1),[nt,Ie]=(0,D.useState)(new Set),$=(0,D.useRef)(0),Oe=(0,D.useRef)(!1),Je=(0,D.useRef)(new Map),_e=(0,D.useRef)(new Map),na=(0,D.useRef)(new Map),ad=(0,D.useRef)(new Map),[yh,Cu]=(0,D.useState)(null),[vh,bh]=(0,D.useState)(!1),En=p.lighthouseStocktakeBalance===!0&&w&&B,[cL,od]=(0,D.useState)(!1),[rd,xh]=(0,D.useState)(null),[Iu,Dn]=(0,D.useState)(""),[Sh,Lh]=(0,D.useState)(!1),[dL,wu]=(0,D.useState)(0),[fL,ld]=(0,D.useState)(0),nd=(0,D.useRef)(""),[Ch,Ih]=(0,D.useState)(),Ru=(0,D.useRef)(0),sd=(0,D.useRef)(!1),Au=(0,D.useRef)(null),Pt=(0,D.useRef)(""),me=`${r}:${a}:${m}`,[Mn,ud]=(0,D.useState)(!1),[Xa,wh]=(0,D.useState)(a),[il,On]=(0,D.useState)([]),[Nt,br]=(0,D.useState)("ready"),[Tu,oo]=(0,D.useState)(""),[Rh,cl]=(0,D.useState)(null),xr=(0,D.useRef)(!1),dl=(0,D.useRef)(!0),ro=(0,D.useRef)(null),fl=(b,T)=>JSON.stringify([b,[...T].sort()]),[mL,Eu]=(0,D.useState)("");(0,D.useEffect)(()=>(dl.current=!0,()=>{dl.current=!1}),[]);let ml=Mn&&h?.month===Xa&&mL===Xa,Ah=(0,D.useMemo)(()=>t.map(b=>{let T=ml?h?.buildings.find(G=>G.building===b):void 0,E=T?.review,_=ml?!T||T.status==="not_started"||!E||E.status==="not_started"?"missing":E.status==="completed"&&T.status==="completed"?"completed":"open":void 0;return{building:b,status:_,disabled:_!=="open",progress:T&&E&&_==="open"?`\u62BD\u76D8 ${T.confirmed}/${T.total} \xB7 \u6838\u76D8 ${E.confirmed}/${E.total}`:void 0}}),[t,ml,h,Xa]),pl=Ah.filter(b=>!b.disabled);(0,D.useEffect)(()=>{if(Mn&&Nt==="done"||!Mn||xr.current)return;let b=!1;return wh(a),Eu(""),br("ready"),oo(""),cl(null),On([]),xu(a).then(T=>{b||(_e.current.set(a,T),x(T),Eu(a))}).catch(T=>{b||oo(`\u76D8\u70B9\u8303\u56F4\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5\uFF1A${et(T)}`)}),()=>{b=!0}},[Mn,a]);let Qe=rd?.key===me&&rd.version===k?.version?rd.status:null,pL=(0,D.useMemo)(()=>new Map(Qe?.lineStates?.map(b=>[b[0],b])),[Qe]),Th=Qe?Qe.pending+Qe.syncing+Qe.success+Qe.error:0,Bn=Ou(k),Sr=JSON.stringify([p.accountId,Bn,me]),Du=!S&&!!k&&(k.browseStatus||k.status)==="open"&&k.month===a&&k.building===m&&k.scope===r&&a===td()&&(r==="review"||k.lines.some(b=>b.status==="draft")||!!k.browseLines?.some(b=>b.status==="draft")),hl=Du&&Ch?.key===Sr?Ch:void 0,Lr=(0,D.useMemo)(()=>{if(!k||!hl?.value?.rows.length)return k;let b=new Map(hl.value.rows.map(E=>[E.recordId,E])),T=E=>{let _=b.get(E.inventory.recordId);return E.status==="draft"&&_&&_.stockFingerprint===E.stockFingerprint&&Number.isFinite(_.quantity)&&_.quantity>=0&&_.quantity!==E.inventory.quantity?{...E,inventory:{...E.inventory,quantity:_.quantity}}:E};return{...k,lines:k.lines.map(T),browseLines:k.browseLines?.map(T)}},[k,hl?.value]);Pt.current=me,(0,D.useEffect)(()=>z(null),[me]),(0,D.useEffect)(()=>{if(!Du)return;let b=new AbortController,T=!1;async function E(){if(T||b.signal.aborted||document.visibilityState==="hidden")return;T=!0;let G=nd.current===Sr;nd.current="";try{let te=await N0(a,m,r,b.signal,G);if(!b.signal.aborted&&te.sheetVersion&&te.sheetVersion!==k?.version){await Cr(!0,!1);return}b.signal.aborted||Ih({key:Sr,value:te,unavailable:!1})}catch{b.signal.aborted||Ih(te=>({key:Sr,value:te?.key===Sr?te.value:null,unavailable:!0}))}finally{T=!1}}E();let _=setInterval(()=>void E(),1e4);return window.addEventListener("focus",E),document.addEventListener("visibilitychange",E),()=>{b.abort(),clearInterval(_),window.removeEventListener("focus",E),document.removeEventListener("visibilitychange",E)}},[Du,Sr,fL,a,m,r,k?.version]),(0,D.useEffect)(()=>{let b=!1,T,E=Date.now();if(Dn(""),S||!k||k.month!==a||k.building!==m||k.scope!==r||a<"2026-10")return;let _=k.version;async function G(){try{let te=await G0(a,m,r);if(b)return;xh({key:me,version:_,status:te}),Dn("");let $e=Date.now()-E,Yt=te.pending+te.syncing>0;if(te.workerEnabled!==!1&&(Yt||$e<12e4&&te.error>0)){let Ut=Yt&&Date.now()<Ru.current?250:Yt&&$e<12e3?1200:$e<12e4?5e3:3e4;T=setTimeout(()=>void G(),Ut)}}catch(te){if(b)return;Dn(et(te)),Date.now()-E<12e4&&(T=setTimeout(()=>void G(),5e3))}}return G(),()=>{b=!0,T&&clearTimeout(T)}},[a,m,r,k?.month,k?.building,k?.scope,k?.version,dL,S]);async function hL(){if(S||!B||!k||!Qe?.error||Qe.workerEnabled===!1||sd.current)return;sd.current=!0;let b=me;Au.current?.key!==b&&(Au.current={key:b,id:Ma()}),Lh(!0),Dn("");try{let T=await V0({month:a,building:m,scope:r,clientMutationId:Au.current.id});Au.current=null,Pt.current===b&&(Ru.current=Date.now()+3e3,xh({key:b,version:k.version,status:T}),wu(E=>E+1))}catch(T){Pt.current===b&&Dn(et(T))}finally{Lh(!1),sd.current=!1}}let Mu=r==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8",Wt=a===td(),Cr=(0,D.useCallback)(async(b=!1,T=!0)=>{let E=++$.current;b&&(Xe(G=>G+1),wu(G=>G+1),T&&ld(G=>G+1)),H("");let _=`${r}:${a}:${m}`;if(!b&&Je.current.get(_)){R(Je.current.get(_)),x(_e.current.get(a)||null),Ve(_e.current.get(a)?.generation||null),J("ready");return}Je.current.get(_)||(R(null),J("loading"));try{let[G,te]=await Promise.all([Su(a,m,r),xu(a)]);if(E!==$.current)return;let $e=Je.current.get(_),Yt=pd(G,$e);Je.current.set(_,Yt),_e.current.set(a,te),R(Yt),x(te),Ve(te.generation||null),rt(!1),J("ready")}catch(G){E===$.current&&(H(et(G)),J("error"))}},[a,m,r]);(0,D.useEffect)(()=>(Cr(),()=>{$.current++}),[Cr]),(0,D.useEffect)(()=>{F(1),lt(""),ye(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),Cu(null),od(!1)},[r,a,m,u]),(0,D.useEffect)(()=>{X(""),Se("idle"),rt(!1)},[a]),(0,D.useEffect)(()=>{if(!j||j.month!==a||Y||!(j.status==="queued"||j.status==="running"||j.status==="error"&&j.retryAt))return;let b=!1,T,E=$.current,_=Date.now()+12e4,G=async()=>{try{let te=await xu(a);if(b||E!==$.current)return;if(_e.current.set(a,te),x(te),X(""),!Je.current.get(me)&&te.buildings.some(Yt=>Yt.building===m&&(r==="review"?Yt.review?.status:Yt.status)!=="not_started")){let Yt=await Su(a,m,r);if(b||E!==$.current)return;let Ut=pd(Yt,Je.current.get(me));Je.current.set(me,Ut),R(Ut),J("ready")}Ve(te.generation||null);let $e=te.generation;if(!$e||!($e.status==="queued"||$e.status==="running"||$e.status==="error"&&$e.retryAt))return;if(Date.now()>=_){rt(!0);return}T=setTimeout(()=>void G(),2e3)}catch(te){!b&&E===$.current&&(X(`\u751F\u6210\u72B6\u6001\u8BFB\u53D6\u5931\u8D25\uFF1A${et(te)}`),rt(!0))}};return T=setTimeout(()=>void G(),500),()=>{b=!0,clearTimeout(T)}},[j?.id,j?.status,j?.retryAt,a,m,me,r,Y,he]);let Eh=(0,D.useCallback)(b=>{let T=b.toLocaleLowerCase(),E=na.current.get(T);if(!E){E=P0(b),na.current.set(T,E);let _=E;_.finally(()=>{na.current.get(T)===_&&na.current.delete(T)}).catch(()=>{}),na.current.size>100&&na.current.delete(na.current.keys().next().value)}return E},[]),gL=(0,D.useCallback)((b,T)=>{let E=Je.current.get(me);if(!E||Ou(E)!==Bn)return;H(G=>G==="\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE"?"":G);let _={...E,version:Math.max(E.version,T),lines:E.lines.map(G=>G.inventory.recordId!==b.inventory.recordId||G.inventory.building!==b.inventory.building||G.inventory.specialty!==b.inventory.specialty?G:G.version>b.version?md(G,b):md(b,G))};Je.current.set(me,_),Pt.current===me&&(b.status==="confirmed"&&(Ru.current=Date.now()+3e3),b.status==="draft"&&E.lines.some(G=>G.inventory.recordId===b.inventory.recordId&&G.stockFingerprint!==b.stockFingerprint)&&ld(G=>G+1),R(_))},[me,Bn]),kL=(0,D.useCallback)((b,T)=>{let E=`${b.scope}:${b.month}:${b.building}`,_=Je.current.get(E);if(E!==me||!_||Ou(_)!==Bn)return;let G={..._,lines:_.lines.map(te=>te.inventory.recordId===b.recordId&&!te.photos?.some($e=>$e.id===T.id)?{...te,photos:[...te.photos||[],T]}:te)};Je.current.set(E,G),Pt.current===E&&R(G)},[me,Bn]),yL=(0,D.useCallback)((b,T)=>Ie(E=>{let _=new Set(E);return T?_.add(b):_.delete(b),_}),[]),Dh=(0,D.useMemo)(()=>({filter:ke,search:Ft}),[ke,Ft]),Pn=(0,D.useDeferredValue)(Dh),Nn=Pn!==Dh,sa=(0,D.useMemo)(()=>[...Lr?.lines||[],...Lr?.browseLines||[]].filter(b=>y(b.inventory.specialty)),[Lr,y]),id=(0,D.useMemo)(()=>sa.filter(b=>b.status==="confirmed").length,[sa]),Mh=(0,D.useMemo)(()=>sa.filter(Zh).length,[sa]),Do=(0,D.useMemo)(()=>Jh(sa,Pn.filter,Pn.search),[sa,Pn]),gl=(0,D.useMemo)(()=>{if(!Lr)return[];let b=new Set(Do);return Lr.lines.filter(T=>T.status==="draft"&&b.has(T))},[r,Lr,Do]),Oh=()=>gl.filter(b=>{let T=`${me}:${b.inventory.recordId}`;return b.actualQuantity===null&&!b.confirmer&&!b.note&&!b.quantityReviewRequired&&!i.has(T)&&!(i instanceof Ze&&i.issue(T))&&!hl?.value?.issues?.[b.inventory.recordId]}),Un=k?.bulkTask?.status==="queued"||k?.bulkTask?.status==="running"||i instanceof Ze&&!!i.readTask(`bulk:${me}`),vL=(0,D.useMemo)(()=>{let b=k?.latestBulk?.recordIds;if(I||!b?.length)return I;let T=new Set(sa.map(E=>E.inventory.recordId));return b.every(E=>T.has(E))},[I,k?.latestBulk,sa]),cd=Math.max(1,Math.ceil(Do.length/sL)),Ir=Math.min(At,cd),Bh=(0,D.useMemo)(()=>Xh(Do),[Do]),bL=(0,D.useMemo)(()=>Qh(Bh,Ir,sL),[Bh,Ir]),xL=k?.lines.filter(b=>b.status==="confirmed").length||0,Ph=b=>{let T=ad.current.get(b);return T||(T=Ma(),ad.current.set(b,T)),T};async function SL(){if(!(!c||Oe.current||!Wt)){Oe.current=!0,Se("submitting"),X("");try{let b=await q0({month:a,clientMutationId:Ph(`generate:${a}`)});if(ad.current.delete(`generate:${a}`),Se("idle"),Pt.current!==me)return;Ve(b),rt(!1),(b.status==="success"||b.status==="error"&&!b.retryAt)&&await Cr(!0)}catch(b){if(Pt.current!==me){Se("idle");return}X(`\u751F\u6210\u8BF7\u6C42\u672A\u786E\u8BA4\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u6216\u91CD\u8BD5\uFF1A${et(b)}`),Se("error")}finally{Oe.current=!1}}}function LL(b,T){if(xr.current||Xa!==a||!Wt||!c||Nt==="done")return;let E=T?[...new Set([...il,b])].filter(G=>pl.some(te=>te.building===G)):il.filter(G=>G!==b),_=t.filter(G=>E.includes(G));On(_),ro.current&&fl(Xa,ro.current.buildings)!==fl(a,_)&&(br("ready"),oo(""),cl(null))}async function CL(){if(!Wt||!c||a!==td()||xr.current||Nt==="submitting"||Nt==="done"||!ml||!h||h.month!==a)return;let b=t.filter(G=>il.includes(G)&&pl.some(te=>te.building===G));if(!b.length)return;let T=fl(a,b),E=ro.current,_=E&&fl(E.month,E.buildings)===T?E:{month:a,buildings:b,clientMutationId:Ma()};ro.current=_,xr.current=!0,br("submitting"),oo(""),cl(null);try{let G=await _0(_),te=new Map(G.results.map($e=>[$e.building,$e]));if(te.size!==G.results.length||b.some($e=>!te.has($e)))throw new Error("\u8FD4\u56DE\u7684\u697C\u680B\u4E0E\u672C\u6B21\u9009\u62E9\u4E0D\u4E00\u81F4");if(!dl.current)return;ro.current=null,cl(G.results),On([]),br("done")}catch(G){if(!dl.current)return;let te=z0(G);oo(te?"\u8BF7\u6C42\u8D85\u65F6\uFF0C\u53D1\u9001\u7ED3\u679C\u672A\u786E\u8BA4\u3002\u5BF9\u76F8\u540C\u697C\u680B\u91CD\u8BD5\u4F1A\u6CBF\u7528\u672C\u6B21\u8BF7\u6C42\u7F16\u53F7\u3002":`\u53D1\u9001\u7ED3\u679C\u672A\u786E\u8BA4\u6216\u8BF7\u6C42\u5931\u8D25\uFF1A${et(G)}`),br("error")}finally{xr.current=!1}}let IL=!!pl.length&&pl.every(b=>il.includes(b.building)),dd=t.filter(b=>il.includes(b)),Nh=!!ro.current&&fl(ro.current.month,ro.current.buildings)!==fl(a,dd),wL=Wt&&c&&a===td()&&ml&&h?.month===a&&dd.length>0;async function RL(){if(!(!w||!k||Oe.current||nt.size)){if(xL!==k.lines.length){ye("pending"),lt(""),F(1),H("\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE");return}Oe.current=!0,J("submitting"),H("");try{let b=await X0({scope:r,month:a,building:m,expectedVersion:k.version,clientMutationId:Ph(`finish:${me}:${k.version}`)}),T={...k,...b};Je.current.set(me,T),Pt.current===me&&(R(T),J("ready"))}catch(b){Pt.current===me&&(H(et(b)),J("error"))}finally{Oe.current=!1}}}let St=nt.size>0||ee==="submitting"||W==="submitting",Uh=Ao(p,"export",k?.lines||[]),qh=!!(k&&k.month===a&&k.building===m&&k.scope===r&&k.lines.length&&t.includes(m)&&Ao(p,"read",k.lines)&&Uh);async function AL(){if(!qh||!k||Rt.current||St||ee==="loading")return;Rt.current=!0,Q(!0),z(null);let b=me;try{let[T,{downloadStocktakeExport:E}]=await Promise.all([U0(a,m,r),import("./chunks/inventory-stocktake.export-MJAKYT36.mjs")]);if(!ge.current||Pt.current!==b)return;if(!T||T.month!==a||T.building!==m||T.scope!==r)throw new Error("\u5BFC\u51FA\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u6216\u697C\u680B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5");let _=E(T);z({error:!1,text:`\u5DF2\u751F\u6210 ${m}${Mu}\u8868\u683C\uFF0C\u5171 ${_} \u6761\u8BB0\u5F55`})}catch(T){ge.current&&Pt.current===b&&z({error:!0,text:`\u5BFC\u51FA\u5931\u8D25\uFF1A${et(T)}`})}finally{Rt.current=!1,ge.current&&Q(!1)}}let qn=j?.month===a&&(j.status==="queued"||j.status==="running"),zn=j?.month===a?j.buildings.filter(b=>b.status==="error")||[]:[],zh=(0,D.useMemo)(()=>{if(!k)return null;let b=k.createdAt;k.completedAt&&k.completedAt>b&&(b=k.completedAt);for(let T of[k.lines,k.browseLines??[]])for(let E of T)E.updatedAt>b&&(b=E.updatedAt);return b},[k]);return(0,C.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,C.jsx)(O0,{title:Mu,updatedAt:zh?new Date(zh).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"\u2014",actions:(0,C.jsxs)(Z,{"aria-label":"\u8FD4\u56DE\u706F\u5854\u5DE5\u4F5C\u53F0",variant:"outline",disabled:St,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:e,children:[(0,C.jsx)(nu,{className:"h-4 w-4"}),"\u8FD4\u56DE\u5DE5\u4F5C\u53F0"]})}),(0,C.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[p.stocktakeImpersonating&&(0,C.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"\u4EE3\u767B\u5F55 \xB7 \u53EA\u8BFB"}),d==="unverified-ledger"&&(0,C.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"\u5386\u53F2\u76D8\u70B9\u53EA\u8BFB\uFF0C\u5C1A\u672A\u6838\u9A8C\u63A5\u7BA1"}),(0,C.jsxs)(Up,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,C.jsxs)(qp,{className:"stocktake-command border-b border-blue-100",children:[(0,C.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"\u76D8\u70B9\u9875\u9762",children:["sample","review"].map(b=>(0,C.jsx)(Z,{variant:r===b?"secondary":"ghost","aria-current":r===b?"page":void 0,disabled:St,onClick:()=>{b!==r&&(R(null),J("loading"),l(b))},children:b==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8"},b))}),(0,C.jsxs)("div",{className:"stocktake-title",children:[(0,C.jsxs)("div",{className:"stocktake-title-left",children:[(0,C.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,C.jsx)(cr,{className:"h-5 w-5 text-blue-600"}),Mu,"\u6E05\u5355"]}),!!sa.length&&id===sa.length&&(0,C.jsx)(al,{variant:"secondary",children:"\u5DF2\u5B8C\u6210"})]}),(0,C.jsxs)("div",{className:"stocktake-command-actions",children:[(0,C.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["\u4E13\u4E1A",(0,C.jsxs)("select",{"aria-label":"\u76D8\u70B9\u4E13\u4E1A",value:g,disabled:St,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:b=>{L(b.target.value),F(1)},children:[!!f.length&&(0,C.jsxs)("option",{value:"own",children:["\u672C\u4E13\u4E1A\uFF08",f.join("\u3001"),"\uFF09\u53CA\u672A\u586B\u4E13\u4E1A"]}),(0,C.jsx)("option",{value:"all",children:"\u5168\u90E8\u4E13\u4E1A"}),_h.map(b=>(0,C.jsx)("option",{value:b,children:b},b)),(0,C.jsx)("option",{value:"unassigned",children:"\u672A\u586B\u4E13\u4E1A"})]})]}),Uh&&(0,C.jsxs)(Z,{variant:"outline",size:"sm",disabled:!qh||ae||St||ee==="loading",onClick:()=>void AL(),title:"\u5BFC\u51FA\u5F53\u524D\u697C\u680B\u6709\u5BFC\u51FA\u6743\u9650\u7684\u5168\u90E8\u8BB0\u5F55",children:[ae?(0,C.jsx)(_t,{className:"h-4 w-4 animate-spin"}):(0,C.jsx)(iu,{className:"h-4 w-4"}),ae?"\u5BFC\u51FA\u4E2D\u2026":`\u5BFC\u51FA${m}${f.length?"\u672C\u4E13\u4E1A":"\u5168\u90E8"}\u8BB0\u5F55`]}),(0,C.jsx)(rL,{label:"\u76D8\u70B9\u6708\u4EFD",month:a,disabled:St,onChange:b=>{o(b),F(1),ye("all")}}),(0,C.jsxs)(Z,{variant:"outline",size:"sm",disabled:St||ee==="loading",onClick:()=>{wu(b=>b+1),Du&&(nd.current=Sr,ld(b=>b+1)),Cr(!0)},"aria-label":"\u5237\u65B0\u76D8\u70B9\u72B6\u6001",children:[(0,C.jsx)(mu,{className:"h-4 w-4"}),"\u5237\u65B0"]}),Wt&&c&&(0,C.jsxs)(Z,{size:"sm",disabled:St||qn||ee==="loading",onClick:()=>void SL(),children:[(0,C.jsx)(fu,{className:"h-4 w-4"}),W==="submitting"?"\u63D0\u4EA4\u4E2D\u2026":qn?"\u751F\u6210\u4E2D":"\u751F\u6210\u672C\u6708\u6E05\u5355"]}),Wt&&c&&(0,C.jsxs)(Z,{size:"sm",variant:"outline",disabled:St||ee==="loading",onClick:()=>{wh(a),On([]),br("ready"),oo(""),cl(null),ud(!0)},children:[(0,C.jsx)(su,{className:"h-4 w-4"}),"\u53D1\u9001\u76D8\u70B9\u901A\u77E5"]})]})]}),(0,C.jsx)("nav",{className:"stocktake-building-nav","aria-label":"\u76D8\u70B9\u697C\u680B",children:t.map(b=>{let T=Je.current.get(`${r}:${a}:${b}`),E=h?.month===a?h.buildings.find(Ut=>Ut.building===b):null,_=r==="review"?E?.review:E,G=T&&[...T.lines,...T.browseLines||[]].filter(Ut=>y(Ut.inventory.specialty)),te=_?.professionCounts?.filter(Ut=>y(Ut.specialty)),$e=G?.length??te?.reduce((Ut,fd)=>Ut+fd.total,0)??(g==="all"?_?.total:void 0),Yt=G?.filter(Ut=>Ut.status==="confirmed").length??te?.reduce((Ut,fd)=>Ut+fd.confirmed,0)??_?.confirmed??0;return(0,C.jsxs)(Z,{disabled:St,"aria-pressed":b===m,variant:"ghost",onClick:()=>{s(b),F(1),ye("all")},children:[b,(0,C.jsx)("span",{children:_?.status==="not_started"&&!T?"\u672A\u751F\u6210":$e===void 0?"\u2014":`${Yt}/${$e}`})]},b)})})]}),(W==="submitting"||qn||zn.length>0||xt||j?.month===a&&j.status==="success")&&(0,C.jsxs)("div",{className:`stocktake-generation ${zn.length||xt?"stocktake-generation-error":""}`,role:zn.length||xt?"alert":"status",children:[W==="submitting"?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(_t,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u63D0\u4EA4\u751F\u6210\u4EFB\u52A1\u2026"]}):xt?(0,C.jsx)("span",{children:xt}):qn?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(_t,{className:`h-4 w-4 ${Y?"":"animate-spin"}`}),(0,C.jsx)("span",{children:Y?"\u540E\u53F0\u4ECD\u5728\u751F\u6210\uFF0C\u53EF\u79BB\u5F00\u9875\u9762":`\u6B63\u5728\u751F\u6210 \xB7 ${j?.buildings.filter(b=>b.status==="done").length||0}/${j?.buildings.length||0} \u680B`})]}):zn.length?(0,C.jsxs)("span",{children:[jh(zn),j?.retryAt?" \xB7 \u5C06\u81EA\u52A8\u91CD\u8BD5":""]}):(0,C.jsx)("span",{children:"\u672C\u6708\u6E05\u5355\u5DF2\u751F\u6210"}),Y&&(0,C.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>void Cr(!0),children:"\u67E5\u770B\u8FDB\u5EA6"})]}),ze&&(0,C.jsx)("div",{className:ze.error?"stocktake-error":"stocktake-generation",role:ze.error?"alert":"status",children:ze.text}),O&&(0,C.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,C.jsx)("span",{children:O}),(0,C.jsx)(Z,{size:"sm",variant:"outline",disabled:St,onClick:()=>void Cr(!0),children:"\u91CD\u65B0\u52A0\u8F7D"})]}),ee==="loading"&&(0,C.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,C.jsx)(_t,{className:"animate-spin"}),"\u52A0\u8F7D\u4E2D"]}),ee!=="loading"&&!k&&ee!=="error"&&(0,C.jsxs)("div",{className:"stocktake-empty",children:[(0,C.jsx)(cr,{className:"h-7 w-7 text-slate-300"}),(0,C.jsxs)("span",{children:[m," \xB7"," ",qn?"\u6E05\u5355\u751F\u6210\u4E2D":Wt?"\u5C1A\u672A\u751F\u6210\u76D8\u70B9\u6E05\u5355":"\u672C\u6708\u6682\u65E0\u76D8\u70B9\u660E\u7EC6"]})]}),k&&k.scope===r&&k.month===a&&k.building===m&&(0,C.jsxs)("section",{"aria-busy":Nn,className:"stocktake-list",children:[k.bulkTask&&(0,C.jsx)("div",{className:"stocktake-generation",role:k.bulkTask.status==="error"?"alert":"status",children:k.bulkTask.status==="error"?k.bulkTask.error:"\u6279\u91CF\u786E\u8BA4\u5904\u7406\u4E2D\uFF0C\u8349\u7A3F\u5DF2\u4FDD\u7559"}),!S&&(Iu||Th>0)&&(0,C.jsxs)("div",{className:"stocktake-generation",role:Iu||Qe?.error?"alert":"status",children:[(0,C.jsx)("span",{children:Qe?.workerEnabled===!1?"\u98DE\u4E66\u7ED3\u679C\u540C\u6B65\u672A\u542F\u7528":Iu||(Qe?.error?`\u98DE\u4E66\u540C\u6B65\u5931\u8D25 ${Qe.error} \u9879 \xB7 ${Qe.message}`:Qe&&Qe.pending+Qe.syncing>0?`\u98DE\u4E66\u540C\u6B65\u4E2D \xB7 \u5DF2\u540C\u6B65 ${Qe.success}/${Th}`:"\u98DE\u4E66\u5DF2\u540C\u6B65")}),B&&Qe?.workerEnabled!==!1&&!!Qe?.error&&(0,C.jsx)(Z,{size:"sm",variant:"outline",disabled:Sh||!B,onClick:()=>void hL(),children:Sh?"\u63D0\u4EA4\u4E2D\u2026":"\u91CD\u8BD5\u540C\u6B65"}),Iu&&!Qe?.error&&(0,C.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>wu(b=>b+1),children:"\u91CD\u65B0\u67E5\u8BE2\u540C\u6B65\u72B6\u6001"})]}),(0,C.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,C.jsxs)("div",{className:"stocktake-list-title",children:[m,Mu,"\u6E05\u5355",(0,C.jsxs)("span",{className:"stocktake-progress",children:["\u5DF2\u76D8 ",(0,C.jsx)("b",{children:id})," / ",sa.length]}),(0,C.jsxs)("span",{className:"stocktake-progress",children:["\u5F85\u76D8 ",(0,C.jsx)("b",{children:sa.length-id})]}),(0,C.jsxs)("span",{className:`stocktake-progress ${Mh?"stocktake-difference":""}`,children:["\u5DEE\u5F02 ",(0,C.jsx)("b",{children:Mh})]}),Nn&&(0,C.jsx)(_t,{"aria-label":"\u7B5B\u9009\u4E2D",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,C.jsxs)("div",{className:"stocktake-toolbar",children:[(0,C.jsx)("div",{className:"stocktake-filter","aria-label":"\u76D8\u70B9\u72B6\u6001",children:[["all","\u5168\u90E8"],["pending","\u5F85\u76D8"],["confirmed","\u5DF2\u76D8"],["difference","\u5DEE\u5F02"],["surplus","\u76D8\u76C8"],["shortage","\u76D8\u4E8F"],["matched","\u4E00\u81F4"]].map(([b,T])=>(0,C.jsx)(Z,{size:"sm",variant:ke===b?"secondary":"ghost","aria-pressed":ke===b,onClick:()=>{ye(b),F(1)},children:T},b))}),En&&Wt&&!Un&&k.status==="open"&&(0,C.jsx)(Z,{size:"sm",disabled:St||ee==="loading"||Nn||!gl.length,onClick:()=>{bh(!0),Cu(Oh())},children:"\u4E00\u952E\u76D8\u5E73"}),(r==="review"||En&&Un)&&w&&Wt&&(Un||k.status==="open"&&(I||gl.length>0))&&(0,C.jsx)(Z,{size:"sm",disabled:St||ee==="loading"||Nn||!Un&&!gl.length,onClick:()=>{bh(!1),Cu(gl)},children:Un?"\u67E5\u770B\u5904\u7406\u7ED3\u679C":f.length?"\u4E00\u952E\u786E\u8BA4\u672C\u4E13\u4E1A":"\u4E00\u952E\u786E\u8BA4"}),(r==="review"||En)&&N&&vL&&Wt&&k.latestBulk?.status==="confirmed"&&(0,C.jsx)(Z,{size:"sm",variant:"outline",disabled:St,onClick:()=>od(!0),children:"\u4E00\u952E\u64A4\u9500"}),(0,C.jsxs)("div",{className:"stocktake-search",children:[(0,C.jsx)(hu,{"aria-hidden":"true"}),(0,C.jsx)(Fa,{"aria-label":"\u67E5\u627E\u76D8\u70B9\u6761\u76EE",placeholder:"\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u5E93\u4F4D\u7B49",title:"\u53EF\u6309\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u89C4\u683C\u3001\u54C1\u724C\u3001\u5E93\u4F4D\u3001\u4E13\u4E1A\u3001\u786E\u8BA4\u4EBA\u6216\u5DE5\u53F7\u7EC4\u5408\u641C\u7D22\uFF0C\u5173\u952E\u8BCD\u7528\u7A7A\u683C\u5206\u9694",value:Ft,onChange:b=>{lt(b.target.value),F(1)}})]})]}),(ke!=="all"||Ft.trim())&&(0,C.jsxs)("div",{className:"stocktake-filter-summary",children:[(0,C.jsx)("span",{role:"status",children:Nn?"\u7B5B\u9009\u4E2D\u2026":`\u7B5B\u9009\u7ED3\u679C ${Do.length} / ${sa.length} \u9879`}),(0,C.jsx)(Z,{size:"sm",variant:"ghost",onClick:()=>{lt(""),ye("all"),F(1)},children:"\u6E05\u9664\u641C\u7D22\u548C\u72B6\u6001\u7B5B\u9009"})]})]}),k.shortfall>0&&(0,C.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["\u968F\u673A\u5019\u9009\u4E0D\u8DB3 ",k.shortfall," \u9879\uFF0C\u8FD1\u671F\u5DF2\u76D8\u6761\u76EE\u672A\u91CD\u590D\u62BD\u53D6\u3002"]}),Wt&&k.status!=="completed"&&Oa(p,"update")&&(0,C.jsx)("p",{className:"stocktake-photo-hint",children:"\u53EF\u5C06\u7167\u7247\u62D6\u5230\u5BF9\u5E94\u8BB0\u5F55\uFF0C\u6216\u9009\u4E2D\u8BB0\u5F55\u540E\u6309 Ctrl+V \u7C98\u8D34\u3002"}),hl?.unavailable&&(0,C.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"\u53F0\u8D26\u6682\u672A\u66F4\u65B0\uFF0C\u663E\u793A\u6700\u8FD1\u53EF\u7528\u7684\u6570\u91CF\u3002"}),(0,C.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,C.jsx)("span",{children:"\u7269\u54C1 / \u7C7B\u522B\u53F7"}),(0,C.jsx)("span",{className:"stocktake-location",children:"\u5E93\u4F4D"}),(0,C.jsx)("span",{children:"\u6765\u6E90"}),(0,C.jsx)("span",{className:"stocktake-number",children:"\u53F0\u8D26\u6570\u91CF"}),(0,C.jsx)("span",{children:"\u5B9E\u76D8\u6570\u91CF"}),(0,C.jsx)("span",{className:"stocktake-number",children:"\u5DEE\u5F02"}),(0,C.jsx)("span",{children:"\u786E\u8BA4\u4EBA"}),(0,C.jsx)("span",{className:"stocktake-action-head",children:"\u64CD\u4F5C"})]}),bL.map(b=>(0,C.jsxs)("section",{"aria-label":`${b.name}\u76D8\u70B9\u5206\u7EC4`,children:[(0,C.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,C.jsx)("span",{children:b.name}),(0,C.jsxs)("small",{children:["\u5DF2\u76D8 ",b.confirmed," / ",b.total]})]}),b.lines.map(T=>{let E=pL.get(T.inventory.recordId);return(0,C.jsx)(oL,{line:T,inventoryIssue:T.status==="draft"?hl?.value?.issues?.[T.inventory.recordId]:void 0,scope:r,month:a,syncState:E?.[1]===T.version?E[2]:void 0,syncWorkerEnabled:Qe?.workerEnabled!==!1&&!S,readOnly:!Wt||k.status==="completed"||!!(k.bulkTask&&["queued","running"].includes(k.bulkTask.status))||ee==="submitting",searchPeople:Eh,onSaved:gL,onPhotoSaved:kL,onBusy:yL,drafts:i},`${r}:${k.month}:${k.building}:${T.inventory.recordId}:${T.inventory.unit}:${T.lastUndoneAt||""}`)})]},b.name)),!Do.length&&(0,C.jsx)("div",{className:"stocktake-empty",children:k.lines.length||k.browseLines?.length?"\u5F53\u524D\u7B5B\u9009\u4E0B\u6CA1\u6709\u5339\u914D\u6761\u76EE":"\u672C\u697C\u672C\u6708\u65E0\u76D8\u70B9\u6761\u76EE"}),(0,C.jsxs)("div",{className:"stocktake-footer",children:[(0,C.jsxs)("span",{children:["\u7B2C ",Ir," / ",cd," \u9875 \xB7 \u5171 ",Do.length," \u9879"]}),(0,C.jsxs)("div",{children:[(0,C.jsx)(Z,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0A\u4E00\u9875",disabled:Ir<=1||St,onClick:()=>F(Ir-1),children:(0,C.jsx)(Zr,{})}),(0,C.jsx)(Z,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0B\u4E00\u9875",disabled:Ir>=cd||St,onClick:()=>F(Ir+1),children:(0,C.jsx)(Jr,{})}),w&&I&&(0,C.jsx)(Z,{disabled:!Wt||St||k.status==="completed",onClick:()=>void RL(),children:k.status==="completed"?"\u5DF2\u5B8C\u6210":ee==="submitting"?"\u4FDD\u5B58\u4E2D\u2026":f.length?"\u5B8C\u6210\u672C\u4E13\u4E1A\u76D8\u70B9":"\u5B8C\u6210\u672C\u697C\u76D8\u70B9"})]})]})]})]})]}),(r==="review"||En)&&k?.scope===r&&k.month===a&&k.building===m&&(0,C.jsx)(lL,{open:yh!==null,onOpenChange:b=>{b||Cu(null)},sheet:Lr||k,pending:yh??[],balance:vh,currentMatches:vh?Oh():gl,onSelectionExpired:()=>H("\u539F\u6279\u6B21\u672A\u5199\u5165\uFF0C\u5E93\u5B58\u6E05\u5355\u5DF2\u66F4\u65B0\u3002\u8BF7\u6309\u5F53\u524D\u6E05\u5355\u91CD\u65B0\u9009\u62E9\u786E\u8BA4\u4EBA\u5E76\u529E\u7406\u3002"),profession:g,search:Pn.search.trim(),drafts:i,searchPeople:Eh,onSubmitting:b=>{Pt.current===me&&J(b?"submitting":"ready")},onAccepted:b=>{let T={...k,bulkTask:b};Je.current.set(me,T),Pt.current===me&&R(T)},onSaved:b=>{let T={...b,browseLines:b.browseLines??k.browseLines,browseStatus:b.browseStatus??k.browseStatus};Je.current.set(me,T),Pt.current===me&&(Ru.current=Date.now()+3e3,R(T),H(""))}},me),Mn&&Wt&&c&&(0,C.jsx)(mr,{open:!0,onOpenChange:b=>{!b&&!xr.current&&ud(!1)},children:(0,C.jsxs)(pr,{className:"max-h-[90dvh] max-w-[min(32rem,calc(100vw-2rem))] overflow-y-auto border-blue-100 bg-white",children:[(0,C.jsx)(hr,{className:"break-words",children:"\u53D1\u9001\u76D8\u70B9\u901A\u77E5"}),(0,C.jsxs)(gr,{className:"text-sm text-slate-600",children:["\u9009\u62E9 ",Xa," \u7684\u5DF2\u6388\u6743\u697C\u680B\uFF0C\u5411\u6240\u9009\u697C\u680B\u7684",(0,C.jsx)("strong",{children:"\u5E93\u623F\u8D23\u4EFB\u4EBA"}),"\u53D1\u9001\u76D8\u70B9\u901A\u77E5\u3002"]}),ml?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsxs)("div",{className:"flex flex-wrap items-center justify-between gap-2 text-sm",children:[(0,C.jsxs)("label",{className:"flex items-center gap-2",children:[(0,C.jsx)("input",{type:"checkbox",checked:IL,disabled:!pl.length||Nt==="submitting"||Nt==="done",onChange:b=>{if(xr.current||Nt==="done")return;let T=b.target.checked?pl.map(_=>_.building):[],E=t.filter(_=>T.includes(_));On(E),Nh&&(br("ready"),oo(""),cl(null))}}),"\u5168\u9009\u53EF\u901A\u77E5\u697C\u680B"]}),(0,C.jsxs)("span",{role:"status",children:["\u5DF2\u9009 ",dd.length," \u680B"]})]}),(0,C.jsx)("div",{className:"max-h-[min(18rem,40vh)] overflow-y-auto rounded-lg border border-blue-100",children:Ah.map(b=>{let T=b.status==="open"?"\u672A\u5B8C\u6210":b.status==="completed"?"\u4E24\u9879\u5747\u5DF2\u5B8C\u6210":b.status==="missing"?"\u5C1A\u672A\u751F\u6210\u5B8C\u6574\u6E05\u5355":"\u6B63\u5728\u8BFB\u53D6\u76D8\u70B9\u72B6\u6001";return(0,C.jsxs)("div",{className:"flex min-h-11 items-center gap-3 border-b border-blue-50 px-3 py-2 last:border-0",children:[(0,C.jsx)("input",{type:"checkbox","aria-label":`\u9009\u62E9${b.building}`,checked:il.includes(b.building),disabled:b.disabled||Nt==="submitting"||Nt==="done",onChange:E=>LL(b.building,E.target.checked)}),(0,C.jsxs)("span",{className:"min-w-0 flex-1 break-words text-sm",children:[(0,C.jsx)("strong",{className:"mr-2",children:b.building}),(0,C.jsxs)("span",{className:"text-slate-600",children:[T,b.progress?` \xB7 ${b.progress}`:""]})]})]},b.building)})}),Nt==="done"&&Rh&&(0,C.jsxs)("div",{role:"status",className:"rounded-lg border border-blue-100 bg-blue-50/50 p-3 text-sm",children:[(0,C.jsx)("p",{className:"mb-2 font-medium",children:"\u672C\u6B21\u5B9E\u9645\u53D1\u9001\u7ED3\u679C\uFF08\u6309\u697C\u680B\uFF09"}),(0,C.jsx)("ul",{className:"space-y-1",children:Rh.map(b=>(0,C.jsxs)("li",{className:"break-words",children:[(0,C.jsx)("strong",{children:b.building}),"\uFF1A",lT(b)]},b.building))})]}),Tu&&(0,C.jsx)("p",{role:"alert",className:"break-words text-sm text-red-600",children:Tu})]}):(0,C.jsx)("div",{role:"status",className:"flex flex-wrap items-center gap-2 rounded-lg bg-slate-50 p-3 text-sm",children:Tu?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)("span",{role:"alert",className:"break-words",children:Tu}),(0,C.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>{if(h?.month!==Xa)return;oo(""),Eu("");let b=Xa;xu(b).then(T=>{!dl.current||Xa!==b||(_e.current.set(b,T),x(T),Eu(b))}).catch(T=>{dl.current&&Xa===b&&oo(`\u76D8\u70B9\u8303\u56F4\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5\uFF1A${et(T)}`)})},children:"\u91CD\u8BD5\u8BFB\u53D6"})]}):(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(_t,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u8BFB\u53D6\u697C\u680B\u76D8\u70B9\u8303\u56F4\u2026"]})}),(0,C.jsxs)(An,{className:"flex flex-wrap gap-2",children:[(0,C.jsx)(Z,{variant:"outline",disabled:Nt==="submitting",onClick:()=>ud(!1),children:Nt==="done"?"\u5173\u95ED":"\u53D6\u6D88"}),Nt!=="done"&&(0,C.jsx)(Z,{disabled:!wL||Nt==="submitting"||St,onClick:()=>void CL(),children:Nt==="submitting"?"\u53D1\u9001\u4E2D\u2026":Nt==="error"&&ro.current&&!Nh?"\u4F7F\u7528\u76F8\u540C\u697C\u680B\u91CD\u8BD5":"\u53D1\u9001\u901A\u77E5"})]})]})}),(r==="review"||En)&&k?.scope===r&&k.month===a&&k.building===m&&(0,C.jsx)(nL,{open:cL,onOpenChange:od,sheet:k,onSubmitting:b=>{Pt.current===me&&J(b?"submitting":"ready")},onSaved:b=>{let T={...b,browseLines:b.browseLines??k.browseLines,browseStatus:b.browseStatus??k.browseStatus},E=new Set(k.lines.filter(_=>_.status==="confirmed").map(_=>_.inventory.recordId));T.lines.filter(_=>_.status==="draft"&&E.has(_.inventory.recordId)).forEach(_=>i.delete(`${r}:${a}:${m}:${_.inventory.recordId}`)),Je.current.set(me,T),Pt.current===me&&(R(T),H(""))}},`undo:${me}`)]})}var uL=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`;var Te=M(se(),1);function sT(e,t){let a=e?.principal;if(!a?.accountId||!a.role||!a.effectiveAuthorization||!Array.isArray(e.allowedBuildings)||e.allowedBuildings.some(s=>!mc.includes(s)))throw new Error("\u706F\u5854\u672A\u8FD4\u56DE\u6709\u6548\u7684\u76D8\u70B9\u8D26\u53F7\u6216\u697C\u680B\u8303\u56F4");let o=[...new Set(e.allowedBuildings)];if(!Oa(a,"read"))throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u67E5\u770B\u6743\u9650");if(!o.length)throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u53EF\u76D8\u70B9\u7684\u697C\u680B");let{mode:r,readOnlyReason:l}=e;return{principal:{...a,stocktakeReadOnly:t||r!=="active"&&r!=="fixture"||l==="unverified-ledger",stocktakeImpersonating:t},allowedBuildings:o,mode:r,readOnlyReason:l,historyMissing:e.historyMissing===!0,historyRestoring:e.historyRestoring===!0,canImportHistory:r==="readonly"&&e.canImportHistory===!0}}function uT({canImport:e,reload:t}){let[a,o]=(0,ot.useState)(null),[r,l]=(0,ot.useState)(""),[n,s]=(0,ot.useState)(!1),u=(0,ot.useRef)(null);(0,ot.useEffect)(()=>()=>u.current?.abort(),[]);async function i(){if(!e||!a||u.current)return;let d=new AbortController;u.current=d,s(!0),l("");try{await Xt.post("/api/inventory-management/stocktake/history-snapshot",a,{headers:{"Content-Type":"application/octet-stream"},signal:d.signal,timeout:9e4}),d.signal.aborted||await t(!0)}catch(p){if(d.signal.aborted)return;let f=p?.response,g=f?.data?.message;l(typeof g=="string"&&g?g:"\u672A\u80FD\u786E\u8BA4\u4E0A\u4F20\u7ED3\u679C\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u540E\u91CD\u8BD5"),f?.status===403&&await t()}finally{u.current=null,d.signal.aborted||s(!1)}}return(0,Te.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,Te.jsx)("h2",{className:"font-semibold",children:"\u76D8\u70B9\u5386\u53F2\u5FEB\u7167\u5C1A\u672A\u5B89\u88C5"}),e?(0,Te.jsxs)(Te.Fragment,{children:[(0,Te.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,Te.jsx)("span",{children:"\u9009\u62E9\u672A\u7ECF\u538B\u7F29\u7684\u539F\u59CB JSON \u5FEB\u7167\uFF08\u539F\u540D inventory-stocktake-ledger.json\uFF09"}),(0,Te.jsx)(Fa,{type:"file",accept:".json,application/json",disabled:n,onChange:d=>{o(d.currentTarget.files?.[0]??null),l("")}})]}),(0,Te.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u4EC5\u63A5\u53D7\u4E0E\u5168\u666F\u505C\u5199\u65F6\u6838\u9A8C\u7ED3\u679C\u4E00\u81F4\u7684\u5FEB\u7167\u3002"})]}):(0,Te.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u7BA1\u7406\u5458\u5B89\u88C5\u540E\uFF0C\u8BF7\u5237\u65B0\u67E5\u770B\u76D8\u70B9\u8BB0\u5F55\u3002"}),r&&(0,Te.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:r}),(0,Te.jsxs)("div",{className:"flex flex-wrap gap-2",children:[e&&(0,Te.jsx)(Z,{type:"button",size:"sm",disabled:!a||n,onClick:i,children:n?"\u6B63\u5728\u4E0A\u4F20\u2026":"\u4E0A\u4F20\u5386\u53F2\u5FEB\u7167"}),(0,Te.jsx)(Z,{type:"button",size:"sm",variant:"outline",disabled:n,onClick:()=>void t(),children:"\u5237\u65B0\u72B6\u6001"})]})]})}function iT({options:e,session:t}){let[a,o]=(0,ot.useState)(e.readUrl);(0,ot.useEffect)(()=>{let y=()=>o(e.readUrl());return window.addEventListener("popstate",y),()=>window.removeEventListener("popstate",y)},[e]);let r=(0,ot.useMemo)(()=>new URL(a,window.location.origin),[a]),l=r.searchParams.get("scope"),n=l==="review"?"review":"sample",s=r.searchParams.get("month"),u=Pu(s),i=r.searchParams.get("building"),d=i&&t.allowedBuildings.includes(i)?i:t.allowedBuildings[0],p=r.searchParams.get("filter"),[f]=(0,ot.useState)(()=>new Ze(t.principal,t.principal.stocktakeReadOnly?null:void 0));(0,ot.useEffect)(()=>{function y(S){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...f.values()].some(c=>c.dirty)&&(S.preventDefault(),S.returnValue="")}return window.addEventListener("beforeunload",y),()=>window.removeEventListener("beforeunload",y)},[f]);function g(y,S=!1){let c=new URL(e.readUrl(),window.location.origin);c.searchParams.set("scope",n==="sample"?"focus":"review"),c.searchParams.set("month",u),c.searchParams.set("building",d),c.searchParams.delete("filter");for(let[m,h]of Object.entries(y))c.searchParams.set(m,h);e.navigate("/stocktake?"+c.searchParams.toString(),S),o(e.readUrl())}let L=i!==null&&!t.allowedBuildings.includes(i)?"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u67E5\u770B\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u697C\u680B":s!==null&&s!==u?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u6708\u4EFD\u65E0\u6548":l!==null&&!["sample","focus","review"].includes(l)?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u7C7B\u578B\u65E0\u6548":"";return L?(0,Te.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,Te.jsx)("p",{role:"alert",children:L}),(0,Te.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>g({},!0),children:["\u6253\u5F00",u," \xB7 ",d,n==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8"]})]}):(0,Te.jsx)(Fs.Provider,{value:t.principal,children:(0,Te.jsx)(kh,{month:u,scope:n,initialBuilding:d,initialFilter:p,allowedBuildings:t.allowedBuildings,drafts:f,onBack:e.onBack,readOnlyReason:t.readOnlyReason,onBuildingChange:y=>g({building:y}),onMonthChange:y=>g({month:y}),onScopeChange:y=>g({scope:y==="sample"?"focus":"review"})})})}function cT({options:e}){let t=!!e.impersonationId,[a,o]=(0,ot.useState)(null),[r,l]=(0,ot.useState)(""),n=(0,ot.useRef)(null),s=(0,ot.useCallback)(async(i=!1)=>{n.current?.abort();let d=new AbortController;n.current=d,i&&o(null);try{let{data:p}=await Xt.get("/api/inventory-management/stocktake/session",{signal:d.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(d.signal.aborted)return;let f=sT(p,t);o(f),l("")}catch(p){if(d.signal.aborted)return;o(null);let f=p?.response?.status;l(f===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":f===403?"\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u6743\u9650":f===409?"\u9875\u9762\u767B\u5F55\u8EAB\u4EFD\u5DF2\u53D8\u5316\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5":p instanceof Error&&!f&&!("isAxiosError"in p)?p.message:"\u76D8\u70B9\u8EAB\u4EFD\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5")}},[t]);if((0,ot.useEffect)(()=>{s(!0);let i=()=>{document.visibilityState!=="hidden"&&s()},d=p=>{n.current?.abort(),o(null),l(p.detail===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u8BFB\u53D6\u8BE5\u76D8\u70B9\u8303\u56F4")};return window.addEventListener("focus",i),window.addEventListener("pageshow",i),document.addEventListener("visibilitychange",i),window.addEventListener("lighthouse-stocktake-access",d),()=>{n.current?.abort(),window.removeEventListener("focus",i),window.removeEventListener("pageshow",i),document.removeEventListener("visibilitychange",i),window.removeEventListener("lighthouse-stocktake-access",d)}},[s]),(0,ot.useEffect)(()=>{if(!a?.historyRestoring)return;let i=window.setTimeout(()=>void s(),1200);return()=>window.clearTimeout(i)},[a,s]),!a)return(0,Te.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:r?"alert":"status",children:[r||"\u6B63\u5728\u6838\u5BF9\u76D8\u70B9\u6743\u9650\u2026"," ",r&&(0,Te.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void s(!0),children:"\u91CD\u65B0\u8BFB\u53D6"})]});let u=Y0(a.principal)+JSON.stringify([a.allowedBuildings,a.principal.stocktakeReadOnly]);return a.historyRestoring?(0,Te.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"\u6B63\u5728\u63A5\u5165\u5168\u666F\u76D8\u70B9\u5386\u53F2\u2026"}):a.historyMissing?(0,Te.jsx)(uT,{canImport:a.canImportHistory===!0,reload:s},u+a.canImportHistory):(0,Te.jsx)(iT,{options:e,session:a},u)}function xq(e,t){let a=document.createElement("style");a.textContent=uL;let o=document.createElement("div");o.className="lh-stocktake";let r=document.createElement("div");r.className="lh-stocktake",e.append(a,o),document.body.append(r);let l=Xt.interceptors.request.use(s=>(s.headers.set("X-Clipflow-Impersonation",t.impersonationId||""),s)),n=(0,iL.createRoot)(o);return n.render((0,Te.jsx)(Gs.Provider,{value:r,children:(0,Te.jsx)(cT,{options:t})})),()=>{n.unmount(),Xt.interceptors.request.eject(l),r.remove(),a.remove(),o.remove()}}export{xq as mountStocktake};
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
