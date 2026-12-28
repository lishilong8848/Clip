import{b as ja,c as IL,d as M,e as ro,f as Nh,g as Uh,h as qh,i as zh,j as Eu,k as fd,l as md,m as _h,n as Du,o as Hh,p as pd,q as Mu,r as Fh,s as Gh,t as Ou,u as Vh,v as jh,w as Xh,x as Qh,y as Wh,z as Je}from"./chunks/chunk-MAUTU5AG.mjs";var lg=ja($=>{"use strict";var kd=Symbol.for("react.transitional.element"),wL=Symbol.for("react.portal"),RL=Symbol.for("react.fragment"),AL=Symbol.for("react.strict_mode"),TL=Symbol.for("react.profiler"),EL=Symbol.for("react.consumer"),DL=Symbol.for("react.context"),ML=Symbol.for("react.forward_ref"),OL=Symbol.for("react.suspense"),BL=Symbol.for("react.memo"),$h=Symbol.for("react.lazy"),PL=Symbol.for("react.activity"),Yh=Symbol.iterator;function NL(e){return e===null||typeof e!="object"?null:(e=Yh&&e[Yh]||e["@@iterator"],typeof e=="function"?e:null)}var eg={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},tg=Object.assign,ag={};function kl(e,t,a){this.props=e,this.context=t,this.refs=ag,this.updater=a||eg}kl.prototype.isReactComponent={};kl.prototype.setState=function(e,t){if(typeof e!="object"&&typeof e!="function"&&e!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,e,t,"setState")};kl.prototype.forceUpdate=function(e){this.updater.enqueueForceUpdate(this,e,"forceUpdate")};function og(){}og.prototype=kl.prototype;function yd(e,t,a){this.props=e,this.context=t,this.refs=ag,this.updater=a||eg}var vd=yd.prototype=new og;vd.constructor=yd;tg(vd,kl.prototype);vd.isPureReactComponent=!0;var Kh=Array.isArray;function gd(){}var Ne={H:null,A:null,T:null,S:null},rg=Object.prototype.hasOwnProperty;function bd(e,t,a){var o=a.ref;return{$$typeof:kd,type:e,key:t,ref:o!==void 0?o:null,props:a}}function UL(e,t){return bd(e.type,t,e.props)}function xd(e){return typeof e=="object"&&e!==null&&e.$$typeof===kd}function qL(e){var t={"=":"=0",":":"=2"};return"$"+e.replace(/[=:]/g,function(a){return t[a]})}var Zh=/\/+/g;function hd(e,t){return typeof e=="object"&&e!==null&&e.key!=null?qL(""+e.key):t.toString(36)}function zL(e){switch(e.status){case"fulfilled":return e.value;case"rejected":throw e.reason;default:switch(typeof e.status=="string"?e.then(gd,gd):(e.status="pending",e.then(function(t){e.status==="pending"&&(e.status="fulfilled",e.value=t)},function(t){e.status==="pending"&&(e.status="rejected",e.reason=t)})),e.status){case"fulfilled":return e.value;case"rejected":throw e.reason}}throw e}function gl(e,t,a,o,r){var l=typeof e;(l==="undefined"||l==="boolean")&&(e=null);var n=!1;if(e===null)n=!0;else switch(l){case"bigint":case"string":case"number":n=!0;break;case"object":switch(e.$$typeof){case kd:case wL:n=!0;break;case $h:return n=e._init,gl(n(e._payload),t,a,o,r)}}if(n)return r=r(e),n=o===""?"."+hd(e,0):o,Kh(r)?(a="",n!=null&&(a=n.replace(Zh,"$&/")+"/"),gl(r,t,a,"",function(i){return i})):r!=null&&(xd(r)&&(r=UL(r,a+(r.key==null||e&&e.key===r.key?"":(""+r.key).replace(Zh,"$&/")+"/")+n)),t.push(r)),1;n=0;var s=o===""?".":o+":";if(Kh(e))for(var u=0;u<e.length;u++)o=e[u],l=s+hd(o,u),n+=gl(o,t,a,l,r);else if(u=NL(e),typeof u=="function")for(e=u.call(e),u=0;!(o=e.next()).done;)o=o.value,l=s+hd(o,u++),n+=gl(o,t,a,l,r);else if(l==="object"){if(typeof e.then=="function")return gl(zL(e),t,a,o,r);throw t=String(e),Error("Objects are not valid as a React child (found: "+(t==="[object Object]"?"object with keys {"+Object.keys(e).join(", ")+"}":t)+"). If you meant to render a collection of children, use an array instead.")}return n}function Bu(e,t,a){if(e==null)return e;var o=[],r=0;return gl(e,o,"","",function(l){return t.call(a,l,r++)}),o}function _L(e){if(e._status===-1){var t=e._result;t=t(),t.then(function(a){(e._status===0||e._status===-1)&&(e._status=1,e._result=a)},function(a){(e._status===0||e._status===-1)&&(e._status=2,e._result=a)}),e._status===-1&&(e._status=0,e._result=t)}if(e._status===1)return e._result.default;throw e._result}var Jh=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},HL={map:Bu,forEach:function(e,t,a){Bu(e,function(){t.apply(this,arguments)},a)},count:function(e){var t=0;return Bu(e,function(){t++}),t},toArray:function(e){return Bu(e,function(t){return t})||[]},only:function(e){if(!xd(e))throw Error("React.Children.only expected to receive a single React element child.");return e}};$.Activity=PL;$.Children=HL;$.Component=kl;$.Fragment=RL;$.Profiler=TL;$.PureComponent=yd;$.StrictMode=AL;$.Suspense=OL;$.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Ne;$.__COMPILER_RUNTIME={__proto__:null,c:function(e){return Ne.H.useMemoCache(e)}};$.cache=function(e){return function(){return e.apply(null,arguments)}};$.cacheSignal=function(){return null};$.cloneElement=function(e,t,a){if(e==null)throw Error("The argument must be a React element, but you passed "+e+".");var o=tg({},e.props),r=e.key;if(t!=null)for(l in t.key!==void 0&&(r=""+t.key),t)!rg.call(t,l)||l==="key"||l==="__self"||l==="__source"||l==="ref"&&t.ref===void 0||(o[l]=t[l]);var l=arguments.length-2;if(l===1)o.children=a;else if(1<l){for(var n=Array(l),s=0;s<l;s++)n[s]=arguments[s+2];o.children=n}return bd(e.type,r,o)};$.createContext=function(e){return e={$$typeof:DL,_currentValue:e,_currentValue2:e,_threadCount:0,Provider:null,Consumer:null},e.Provider=e,e.Consumer={$$typeof:EL,_context:e},e};$.createElement=function(e,t,a){var o,r={},l=null;if(t!=null)for(o in t.key!==void 0&&(l=""+t.key),t)rg.call(t,o)&&o!=="key"&&o!=="__self"&&o!=="__source"&&(r[o]=t[o]);var n=arguments.length-2;if(n===1)r.children=a;else if(1<n){for(var s=Array(n),u=0;u<n;u++)s[u]=arguments[u+2];r.children=s}if(e&&e.defaultProps)for(o in n=e.defaultProps,n)r[o]===void 0&&(r[o]=n[o]);return bd(e,l,r)};$.createRef=function(){return{current:null}};$.forwardRef=function(e){return{$$typeof:ML,render:e}};$.isValidElement=xd;$.lazy=function(e){return{$$typeof:$h,_payload:{_status:-1,_result:e},_init:_L}};$.memo=function(e,t){return{$$typeof:BL,type:e,compare:t===void 0?null:t}};$.startTransition=function(e){var t=Ne.T,a={};Ne.T=a;try{var o=e(),r=Ne.S;r!==null&&r(a,o),typeof o=="object"&&o!==null&&typeof o.then=="function"&&o.then(gd,Jh)}catch(l){Jh(l)}finally{t!==null&&a.types!==null&&(t.types=a.types),Ne.T=t}};$.unstable_useCacheRefresh=function(){return Ne.H.useCacheRefresh()};$.use=function(e){return Ne.H.use(e)};$.useActionState=function(e,t,a){return Ne.H.useActionState(e,t,a)};$.useCallback=function(e,t){return Ne.H.useCallback(e,t)};$.useContext=function(e){return Ne.H.useContext(e)};$.useDebugValue=function(){};$.useDeferredValue=function(e,t){return Ne.H.useDeferredValue(e,t)};$.useEffect=function(e,t){return Ne.H.useEffect(e,t)};$.useEffectEvent=function(e){return Ne.H.useEffectEvent(e)};$.useId=function(){return Ne.H.useId()};$.useImperativeHandle=function(e,t,a){return Ne.H.useImperativeHandle(e,t,a)};$.useInsertionEffect=function(e,t){return Ne.H.useInsertionEffect(e,t)};$.useLayoutEffect=function(e,t){return Ne.H.useLayoutEffect(e,t)};$.useMemo=function(e,t){return Ne.H.useMemo(e,t)};$.useOptimistic=function(e,t){return Ne.H.useOptimistic(e,t)};$.useReducer=function(e,t,a){return Ne.H.useReducer(e,t,a)};$.useRef=function(e){return Ne.H.useRef(e)};$.useState=function(e){return Ne.H.useState(e)};$.useSyncExternalStore=function(e,t,a){return Ne.H.useSyncExternalStore(e,t,a)};$.useTransition=function(){return Ne.H.useTransition()};$.version="19.2.4"});var ee=ja((uT,ng)=>{"use strict";ng.exports=lg()});var gg=ja(Ge=>{"use strict";function Id(e,t){var a=e.length;e.push(t);e:for(;0<a;){var o=a-1>>>1,r=e[o];if(0<Pu(r,t))e[o]=t,e[a]=r,a=o;else break e}}function Xa(e){return e.length===0?null:e[0]}function Uu(e){if(e.length===0)return null;var t=e[0],a=e.pop();if(a!==t){e[0]=a;e:for(var o=0,r=e.length,l=r>>>1;o<l;){var n=2*(o+1)-1,s=e[n],u=n+1,i=e[u];if(0>Pu(s,a))u<r&&0>Pu(i,s)?(e[o]=i,e[u]=a,o=u):(e[o]=s,e[n]=a,o=n);else if(u<r&&0>Pu(i,a))e[o]=i,e[u]=a,o=u;else break e}}return t}function Pu(e,t){var a=e.sortIndex-t.sortIndex;return a!==0?a:e.id-t.id}Ge.unstable_now=void 0;typeof performance=="object"&&typeof performance.now=="function"?(sg=performance,Ge.unstable_now=function(){return sg.now()}):(Sd=Date,ug=Sd.now(),Ge.unstable_now=function(){return Sd.now()-ug});var sg,Sd,ug,lo=[],Do=[],FL=1,ka=null,Ut=3,wd=!1,Nn=!1,Un=!1,Rd=!1,dg=typeof setTimeout=="function"?setTimeout:null,fg=typeof clearTimeout=="function"?clearTimeout:null,ig=typeof setImmediate<"u"?setImmediate:null;function Nu(e){for(var t=Xa(Do);t!==null;){if(t.callback===null)Uu(Do);else if(t.startTime<=e)Uu(Do),t.sortIndex=t.expirationTime,Id(lo,t);else break;t=Xa(Do)}}function Ad(e){if(Un=!1,Nu(e),!Nn)if(Xa(lo)!==null)Nn=!0,vl||(vl=!0,yl());else{var t=Xa(Do);t!==null&&Td(Ad,t.startTime-e)}}var vl=!1,qn=-1,mg=5,pg=-1;function hg(){return Rd?!0:!(Ge.unstable_now()-pg<mg)}function Ld(){if(Rd=!1,vl){var e=Ge.unstable_now();pg=e;var t=!0;try{e:{Nn=!1,Un&&(Un=!1,fg(qn),qn=-1),wd=!0;var a=Ut;try{t:{for(Nu(e),ka=Xa(lo);ka!==null&&!(ka.expirationTime>e&&hg());){var o=ka.callback;if(typeof o=="function"){ka.callback=null,Ut=ka.priorityLevel;var r=o(ka.expirationTime<=e);if(e=Ge.unstable_now(),typeof r=="function"){ka.callback=r,Nu(e),t=!0;break t}ka===Xa(lo)&&Uu(lo),Nu(e)}else Uu(lo);ka=Xa(lo)}if(ka!==null)t=!0;else{var l=Xa(Do);l!==null&&Td(Ad,l.startTime-e),t=!1}}break e}finally{ka=null,Ut=a,wd=!1}t=void 0}}finally{t?yl():vl=!1}}}var yl;typeof ig=="function"?yl=function(){ig(Ld)}:typeof MessageChannel<"u"?(Cd=new MessageChannel,cg=Cd.port2,Cd.port1.onmessage=Ld,yl=function(){cg.postMessage(null)}):yl=function(){dg(Ld,0)};var Cd,cg;function Td(e,t){qn=dg(function(){e(Ge.unstable_now())},t)}Ge.unstable_IdlePriority=5;Ge.unstable_ImmediatePriority=1;Ge.unstable_LowPriority=4;Ge.unstable_NormalPriority=3;Ge.unstable_Profiling=null;Ge.unstable_UserBlockingPriority=2;Ge.unstable_cancelCallback=function(e){e.callback=null};Ge.unstable_forceFrameRate=function(e){0>e||125<e?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):mg=0<e?Math.floor(1e3/e):5};Ge.unstable_getCurrentPriorityLevel=function(){return Ut};Ge.unstable_next=function(e){switch(Ut){case 1:case 2:case 3:var t=3;break;default:t=Ut}var a=Ut;Ut=t;try{return e()}finally{Ut=a}};Ge.unstable_requestPaint=function(){Rd=!0};Ge.unstable_runWithPriority=function(e,t){switch(e){case 1:case 2:case 3:case 4:case 5:break;default:e=3}var a=Ut;Ut=e;try{return t()}finally{Ut=a}};Ge.unstable_scheduleCallback=function(e,t,a){var o=Ge.unstable_now();switch(typeof a=="object"&&a!==null?(a=a.delay,a=typeof a=="number"&&0<a?o+a:o):a=o,e){case 1:var r=-1;break;case 2:r=250;break;case 5:r=1073741823;break;case 4:r=1e4;break;default:r=5e3}return r=a+r,e={id:FL++,callback:t,priorityLevel:e,startTime:a,expirationTime:r,sortIndex:-1},a>o?(e.sortIndex=a,Id(Do,e),Xa(lo)===null&&e===Xa(Do)&&(Un?(fg(qn),qn=-1):Un=!0,Td(Ad,a-o))):(e.sortIndex=r,Id(lo,e),Nn||wd||(Nn=!0,vl||(vl=!0,yl()))),e};Ge.unstable_shouldYield=hg;Ge.unstable_wrapCallback=function(e){var t=Ut;return function(){var a=Ut;Ut=t;try{return e.apply(this,arguments)}finally{Ut=a}}}});var yg=ja((cT,kg)=>{"use strict";kg.exports=gg()});var bg=ja(Ft=>{"use strict";var GL=ee();function vg(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Mo(){}var Ht={d:{f:Mo,r:function(){throw Error(vg(522))},D:Mo,C:Mo,L:Mo,m:Mo,X:Mo,S:Mo,M:Mo},p:0,findDOMNode:null},VL=Symbol.for("react.portal");function jL(e,t,a){var o=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:VL,key:o==null?null:""+o,children:e,containerInfo:t,implementation:a}}var zn=GL.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function qu(e,t){if(e==="font")return"";if(typeof t=="string")return t==="use-credentials"?t:""}Ft.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Ht;Ft.createPortal=function(e,t){var a=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!t||t.nodeType!==1&&t.nodeType!==9&&t.nodeType!==11)throw Error(vg(299));return jL(e,t,null,a)};Ft.flushSync=function(e){var t=zn.T,a=Ht.p;try{if(zn.T=null,Ht.p=2,e)return e()}finally{zn.T=t,Ht.p=a,Ht.d.f()}};Ft.preconnect=function(e,t){typeof e=="string"&&(t?(t=t.crossOrigin,t=typeof t=="string"?t==="use-credentials"?t:"":void 0):t=null,Ht.d.C(e,t))};Ft.prefetchDNS=function(e){typeof e=="string"&&Ht.d.D(e)};Ft.preinit=function(e,t){if(typeof e=="string"&&t&&typeof t.as=="string"){var a=t.as,o=qu(a,t.crossOrigin),r=typeof t.integrity=="string"?t.integrity:void 0,l=typeof t.fetchPriority=="string"?t.fetchPriority:void 0;a==="style"?Ht.d.S(e,typeof t.precedence=="string"?t.precedence:void 0,{crossOrigin:o,integrity:r,fetchPriority:l}):a==="script"&&Ht.d.X(e,{crossOrigin:o,integrity:r,fetchPriority:l,nonce:typeof t.nonce=="string"?t.nonce:void 0})}};Ft.preinitModule=function(e,t){if(typeof e=="string")if(typeof t=="object"&&t!==null){if(t.as==null||t.as==="script"){var a=qu(t.as,t.crossOrigin);Ht.d.M(e,{crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0})}}else t==null&&Ht.d.M(e)};Ft.preload=function(e,t){if(typeof e=="string"&&typeof t=="object"&&t!==null&&typeof t.as=="string"){var a=t.as,o=qu(a,t.crossOrigin);Ht.d.L(e,a,{crossOrigin:o,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0,type:typeof t.type=="string"?t.type:void 0,fetchPriority:typeof t.fetchPriority=="string"?t.fetchPriority:void 0,referrerPolicy:typeof t.referrerPolicy=="string"?t.referrerPolicy:void 0,imageSrcSet:typeof t.imageSrcSet=="string"?t.imageSrcSet:void 0,imageSizes:typeof t.imageSizes=="string"?t.imageSizes:void 0,media:typeof t.media=="string"?t.media:void 0})}};Ft.preloadModule=function(e,t){if(typeof e=="string")if(t){var a=qu(t.as,t.crossOrigin);Ht.d.m(e,{as:typeof t.as=="string"&&t.as!=="script"?t.as:void 0,crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0})}else Ht.d.m(e)};Ft.requestFormReset=function(e){Ht.d.r(e)};Ft.unstable_batchedUpdates=function(e,t){return e(t)};Ft.useFormState=function(e,t,a){return zn.H.useFormState(e,t,a)};Ft.useFormStatus=function(){return zn.H.useHostTransitionStatus()};Ft.version="19.2.4"});var _n=ja((fT,Sg)=>{"use strict";function xg(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(xg)}catch(e){console.error(e)}}xg(),Sg.exports=bg()});var Bb=ja(ic=>{"use strict";var ft=yg(),Wk=ee(),XL=_n();function R(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Yk(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function ws(e){var t=e,a=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(a=t.return),e=t.return;while(e)}return t.tag===3?a:null}function Kk(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Zk(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Lg(e){if(ws(e)!==e)throw Error(R(188))}function QL(e){var t=e.alternate;if(!t){if(t=ws(e),t===null)throw Error(R(188));return t!==e?null:e}for(var a=e,o=t;;){var r=a.return;if(r===null)break;var l=r.alternate;if(l===null){if(o=r.return,o!==null){a=o;continue}break}if(r.child===l.child){for(l=r.child;l;){if(l===a)return Lg(r),e;if(l===o)return Lg(r),t;l=l.sibling}throw Error(R(188))}if(a.return!==o.return)a=r,o=l;else{for(var n=!1,s=r.child;s;){if(s===a){n=!0,a=r,o=l;break}if(s===o){n=!0,o=r,a=l;break}s=s.sibling}if(!n){for(s=l.child;s;){if(s===a){n=!0,a=l,o=r;break}if(s===o){n=!0,o=l,a=r;break}s=s.sibling}if(!n)throw Error(R(189))}}if(a.alternate!==o)throw Error(R(190))}if(a.tag!==3)throw Error(R(188));return a.stateNode.current===a?e:t}function Jk(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=Jk(e),t!==null)return t;e=e.sibling}return null}var ze=Object.assign,WL=Symbol.for("react.element"),zu=Symbol.for("react.transitional.element"),Wn=Symbol.for("react.portal"),Il=Symbol.for("react.fragment"),$k=Symbol.for("react.strict_mode"),cf=Symbol.for("react.profiler"),ey=Symbol.for("react.consumer"),po=Symbol.for("react.context"),lm=Symbol.for("react.forward_ref"),df=Symbol.for("react.suspense"),ff=Symbol.for("react.suspense_list"),nm=Symbol.for("react.memo"),Oo=Symbol.for("react.lazy");Symbol.for("react.scope");var mf=Symbol.for("react.activity");Symbol.for("react.legacy_hidden");Symbol.for("react.tracing_marker");var YL=Symbol.for("react.memo_cache_sentinel");Symbol.for("react.view_transition");var Cg=Symbol.iterator;function Hn(e){return e===null||typeof e!="object"?null:(e=Cg&&e[Cg]||e["@@iterator"],typeof e=="function"?e:null)}var KL=Symbol.for("react.client.reference");function pf(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===KL?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case Il:return"Fragment";case cf:return"Profiler";case $k:return"StrictMode";case df:return"Suspense";case ff:return"SuspenseList";case mf:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case Wn:return"Portal";case po:return e.displayName||"Context";case ey:return(e._context.displayName||"Context")+".Consumer";case lm:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case nm:return t=e.displayName||null,t!==null?t:pf(e.type)||"Memo";case Oo:t=e._payload,e=e._init;try{return pf(e(t))}catch{}}return null}var Yn=Array.isArray,W=Wk.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,be=XL.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,Dr={pending:!1,data:null,method:null,action:null},hf=[],wl=-1;function Za(e){return{current:e}}function xt(e){0>wl||(e.current=hf[wl],hf[wl]=null,wl--)}function Be(e,t){wl++,hf[wl]=e.current,e.current=t}var Ka=Za(null),fs=Za(null),Vo=Za(null),yi=Za(null);function vi(e,t){switch(Be(Vo,t),Be(fs,e),Be(Ka,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?Dk(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=Dk(t),e=bb(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}xt(Ka),Be(Ka,e)}function Vl(){xt(Ka),xt(fs),xt(Vo)}function gf(e){e.memoizedState!==null&&Be(yi,e);var t=Ka.current,a=bb(t,e.type);t!==a&&(Be(fs,e),Be(Ka,a))}function bi(e){fs.current===e&&(xt(Ka),xt(fs)),yi.current===e&&(xt(yi),Ls._currentValue=Dr)}var Ed,Ig;function Rr(e){if(Ed===void 0)try{throw Error()}catch(a){var t=a.stack.trim().match(/\n( *(at )?)/);Ed=t&&t[1]||"",Ig=-1<a.stack.indexOf(`
    at`)?" (<anonymous>)":-1<a.stack.indexOf("@")?"@unknown:0:0":""}return`
`+Ed+e+Ig}var Dd=!1;function Md(e,t){if(!e||Dd)return"";Dd=!0;var a=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var o={DetermineComponentFrameRoot:function(){try{if(t){var f=function(){throw Error()};if(Object.defineProperty(f.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(f,[])}catch(g){var p=g}Reflect.construct(e,[],f)}else{try{f.call()}catch(g){p=g}e.call(f.prototype)}}else{try{throw Error()}catch(g){p=g}(f=e())&&typeof f.catch=="function"&&f.catch(function(){})}}catch(g){if(g&&p&&typeof g.stack=="string")return[g.stack,p.stack]}return[null,null]}};o.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var r=Object.getOwnPropertyDescriptor(o.DetermineComponentFrameRoot,"name");r&&r.configurable&&Object.defineProperty(o.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var l=o.DetermineComponentFrameRoot(),n=l[0],s=l[1];if(n&&s){var u=n.split(`
`),i=s.split(`
`);for(r=o=0;o<u.length&&!u[o].includes("DetermineComponentFrameRoot");)o++;for(;r<i.length&&!i[r].includes("DetermineComponentFrameRoot");)r++;if(o===u.length||r===i.length)for(o=u.length-1,r=i.length-1;1<=o&&0<=r&&u[o]!==i[r];)r--;for(;1<=o&&0<=r;o--,r--)if(u[o]!==i[r]){if(o!==1||r!==1)do if(o--,r--,0>r||u[o]!==i[r]){var d=`
`+u[o].replace(" at new "," at ");return e.displayName&&d.includes("<anonymous>")&&(d=d.replace("<anonymous>",e.displayName)),d}while(1<=o&&0<=r);break}}}finally{Dd=!1,Error.prepareStackTrace=a}return(a=e?e.displayName||e.name:"")?Rr(a):""}function ZL(e,t){switch(e.tag){case 26:case 27:case 5:return Rr(e.type);case 16:return Rr("Lazy");case 13:return e.child!==t&&t!==null?Rr("Suspense Fallback"):Rr("Suspense");case 19:return Rr("SuspenseList");case 0:case 15:return Md(e.type,!1);case 11:return Md(e.type.render,!1);case 1:return Md(e.type,!0);case 31:return Rr("Activity");default:return""}}function wg(e){try{var t="",a=null;do t+=ZL(e,a),a=e,e=e.return;while(e);return t}catch(o){return`
Error generating stack: `+o.message+`
`+o.stack}}var kf=Object.prototype.hasOwnProperty,sm=ft.unstable_scheduleCallback,Od=ft.unstable_cancelCallback,JL=ft.unstable_shouldYield,$L=ft.unstable_requestPaint,ia=ft.unstable_now,eC=ft.unstable_getCurrentPriorityLevel,ty=ft.unstable_ImmediatePriority,ay=ft.unstable_UserBlockingPriority,xi=ft.unstable_NormalPriority,tC=ft.unstable_LowPriority,oy=ft.unstable_IdlePriority,aC=ft.log,oC=ft.unstable_setDisableYieldValue,Rs=null,ca=null;function zo(e){if(typeof aC=="function"&&oC(e),ca&&typeof ca.setStrictMode=="function")try{ca.setStrictMode(Rs,e)}catch{}}var da=Math.clz32?Math.clz32:nC,rC=Math.log,lC=Math.LN2;function nC(e){return e>>>=0,e===0?32:31-(rC(e)/lC|0)|0}var _u=256,Hu=262144,Fu=4194304;function Ar(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Qi(e,t,a){var o=e.pendingLanes;if(o===0)return 0;var r=0,l=e.suspendedLanes,n=e.pingedLanes;e=e.warmLanes;var s=o&134217727;return s!==0?(o=s&~l,o!==0?r=Ar(o):(n&=s,n!==0?r=Ar(n):a||(a=s&~e,a!==0&&(r=Ar(a))))):(s=o&~l,s!==0?r=Ar(s):n!==0?r=Ar(n):a||(a=o&~e,a!==0&&(r=Ar(a)))),r===0?0:t!==0&&t!==r&&(t&l)===0&&(l=r&-r,a=t&-t,l>=a||l===32&&(a&4194048)!==0)?t:r}function As(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function sC(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function ry(){var e=Fu;return Fu<<=1,(Fu&62914560)===0&&(Fu=4194304),e}function Bd(e){for(var t=[],a=0;31>a;a++)t.push(e);return t}function Ts(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function uC(e,t,a,o,r,l){var n=e.pendingLanes;e.pendingLanes=a,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=a,e.entangledLanes&=a,e.errorRecoveryDisabledLanes&=a,e.shellSuspendCounter=0;var s=e.entanglements,u=e.expirationTimes,i=e.hiddenUpdates;for(a=n&~a;0<a;){var d=31-da(a),f=1<<d;s[d]=0,u[d]=-1;var p=i[d];if(p!==null)for(i[d]=null,d=0;d<p.length;d++){var g=p[d];g!==null&&(g.lane&=-536870913)}a&=~f}o!==0&&ly(e,o,0),l!==0&&r===0&&e.tag!==0&&(e.suspendedLanes|=l&~(n&~t))}function ly(e,t,a){e.pendingLanes|=t,e.suspendedLanes&=~t;var o=31-da(t);e.entangledLanes|=t,e.entanglements[o]=e.entanglements[o]|1073741824|a&261930}function ny(e,t){var a=e.entangledLanes|=t;for(e=e.entanglements;a;){var o=31-da(a),r=1<<o;r&t|e[o]&t&&(e[o]|=t),a&=~r}}function sy(e,t){var a=t&-t;return a=(a&42)!==0?1:um(a),(a&(e.suspendedLanes|t))!==0?0:a}function um(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function im(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function uy(){var e=be.p;return e!==0?e:(e=window.event,e===void 0?32:Db(e.type))}function Rg(e,t){var a=be.p;try{return be.p=e,t()}finally{be.p=a}}var or=Math.random().toString(36).slice(2),wt="__reactFiber$"+or,Jt="__reactProps$"+or,tn="__reactContainer$"+or,yf="__reactEvents$"+or,iC="__reactListeners$"+or,cC="__reactHandles$"+or,Ag="__reactResources$"+or,Es="__reactMarker$"+or;function cm(e){delete e[wt],delete e[Jt],delete e[yf],delete e[iC],delete e[cC]}function Rl(e){var t=e[wt];if(t)return t;for(var a=e.parentNode;a;){if(t=a[tn]||a[wt]){if(a=t.alternate,t.child!==null||a!==null&&a.child!==null)for(e=Nk(e);e!==null;){if(a=e[wt])return a;e=Nk(e)}return t}e=a,a=e.parentNode}return null}function an(e){if(e=e[wt]||e[tn]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function Kn(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(R(33))}function Ul(e){var t=e[Ag];return t||(t=e[Ag]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function bt(e){e[Es]=!0}var iy=new Set,cy={};function Hr(e,t){jl(e,t),jl(e+"Capture",t)}function jl(e,t){for(cy[e]=t,e=0;e<t.length;e++)iy.add(t[e])}var dC=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),Tg={},Eg={};function fC(e){return kf.call(Eg,e)?!0:kf.call(Tg,e)?!1:dC.test(e)?Eg[e]=!0:(Tg[e]=!0,!1)}function oi(e,t,a){if(fC(t))if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var o=t.toLowerCase().slice(0,5);if(o!=="data-"&&o!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+a)}}function Gu(e,t,a){if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+a)}}function no(e,t,a,o){if(o===null)e.removeAttribute(a);else{switch(typeof o){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(a);return}e.setAttributeNS(t,a,""+o)}}function va(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function dy(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function mC(e,t,a){var o=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof o<"u"&&typeof o.get=="function"&&typeof o.set=="function"){var r=o.get,l=o.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return r.call(this)},set:function(n){a=""+n,l.call(this,n)}}),Object.defineProperty(e,t,{enumerable:o.enumerable}),{getValue:function(){return a},setValue:function(n){a=""+n},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function vf(e){if(!e._valueTracker){var t=dy(e)?"checked":"value";e._valueTracker=mC(e,t,""+e[t])}}function fy(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var a=t.getValue(),o="";return e&&(o=dy(e)?e.checked?"true":"false":e.value),e=o,e!==a?(t.setValue(e),!0):!1}function Si(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var pC=/[\n"\\]/g;function Sa(e){return e.replace(pC,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function bf(e,t,a,o,r,l,n,s){e.name="",n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"?e.type=n:e.removeAttribute("type"),t!=null?n==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+va(t)):e.value!==""+va(t)&&(e.value=""+va(t)):n!=="submit"&&n!=="reset"||e.removeAttribute("value"),t!=null?xf(e,n,va(t)):a!=null?xf(e,n,va(a)):o!=null&&e.removeAttribute("value"),r==null&&l!=null&&(e.defaultChecked=!!l),r!=null&&(e.checked=r&&typeof r!="function"&&typeof r!="symbol"),s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"?e.name=""+va(s):e.removeAttribute("name")}function my(e,t,a,o,r,l,n,s){if(l!=null&&typeof l!="function"&&typeof l!="symbol"&&typeof l!="boolean"&&(e.type=l),t!=null||a!=null){if(!(l!=="submit"&&l!=="reset"||t!=null)){vf(e);return}a=a!=null?""+va(a):"",t=t!=null?""+va(t):a,s||t===e.value||(e.value=t),e.defaultValue=t}o=o??r,o=typeof o!="function"&&typeof o!="symbol"&&!!o,e.checked=s?e.checked:!!o,e.defaultChecked=!!o,n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"&&(e.name=n),vf(e)}function xf(e,t,a){t==="number"&&Si(e.ownerDocument)===e||e.defaultValue===""+a||(e.defaultValue=""+a)}function ql(e,t,a,o){if(e=e.options,t){t={};for(var r=0;r<a.length;r++)t["$"+a[r]]=!0;for(a=0;a<e.length;a++)r=t.hasOwnProperty("$"+e[a].value),e[a].selected!==r&&(e[a].selected=r),r&&o&&(e[a].defaultSelected=!0)}else{for(a=""+va(a),t=null,r=0;r<e.length;r++){if(e[r].value===a){e[r].selected=!0,o&&(e[r].defaultSelected=!0);return}t!==null||e[r].disabled||(t=e[r])}t!==null&&(t.selected=!0)}}function py(e,t,a){if(t!=null&&(t=""+va(t),t!==e.value&&(e.value=t),a==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=a!=null?""+va(a):""}function hy(e,t,a,o){if(t==null){if(o!=null){if(a!=null)throw Error(R(92));if(Yn(o)){if(1<o.length)throw Error(R(93));o=o[0]}a=o}a==null&&(a=""),t=a}a=va(t),e.defaultValue=a,o=e.textContent,o===a&&o!==""&&o!==null&&(e.value=o),vf(e)}function Xl(e,t){if(t){var a=e.firstChild;if(a&&a===e.lastChild&&a.nodeType===3){a.nodeValue=t;return}}e.textContent=t}var hC=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function Dg(e,t,a){var o=t.indexOf("--")===0;a==null||typeof a=="boolean"||a===""?o?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":o?e.setProperty(t,a):typeof a!="number"||a===0||hC.has(t)?t==="float"?e.cssFloat=a:e[t]=(""+a).trim():e[t]=a+"px"}function gy(e,t,a){if(t!=null&&typeof t!="object")throw Error(R(62));if(e=e.style,a!=null){for(var o in a)!a.hasOwnProperty(o)||t!=null&&t.hasOwnProperty(o)||(o.indexOf("--")===0?e.setProperty(o,""):o==="float"?e.cssFloat="":e[o]="");for(var r in t)o=t[r],t.hasOwnProperty(r)&&a[r]!==o&&Dg(e,r,o)}else for(var l in t)t.hasOwnProperty(l)&&Dg(e,l,t[l])}function dm(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var gC=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),kC=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function ri(e){return kC.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function ho(){}var Sf=null;function fm(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var Al=null,zl=null;function Mg(e){var t=an(e);if(t&&(e=t.stateNode)){var a=e[Jt]||null;e:switch(e=t.stateNode,t.type){case"input":if(bf(e,a.value,a.defaultValue,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name),t=a.name,a.type==="radio"&&t!=null){for(a=e;a.parentNode;)a=a.parentNode;for(a=a.querySelectorAll('input[name="'+Sa(""+t)+'"][type="radio"]'),t=0;t<a.length;t++){var o=a[t];if(o!==e&&o.form===e.form){var r=o[Jt]||null;if(!r)throw Error(R(90));bf(o,r.value,r.defaultValue,r.defaultValue,r.checked,r.defaultChecked,r.type,r.name)}}for(t=0;t<a.length;t++)o=a[t],o.form===e.form&&fy(o)}break e;case"textarea":py(e,a.value,a.defaultValue);break e;case"select":t=a.value,t!=null&&ql(e,!!a.multiple,t,!1)}}}var Pd=!1;function ky(e,t,a){if(Pd)return e(t,a);Pd=!0;try{var o=e(t);return o}finally{if(Pd=!1,(Al!==null||zl!==null)&&(lc(),Al&&(t=Al,e=zl,zl=Al=null,Mg(t),e)))for(t=0;t<e.length;t++)Mg(e[t])}}function ms(e,t){var a=e.stateNode;if(a===null)return null;var o=a[Jt]||null;if(o===null)return null;a=o[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(o=!o.disabled)||(e=e.type,o=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!o;break e;default:e=!1}if(e)return null;if(a&&typeof a!="function")throw Error(R(231,t,typeof a));return a}var bo=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),Lf=!1;if(bo)try{bl={},Object.defineProperty(bl,"passive",{get:function(){Lf=!0}}),window.addEventListener("test",bl,bl),window.removeEventListener("test",bl,bl)}catch{Lf=!1}var bl,_o=null,mm=null,li=null;function yy(){if(li)return li;var e,t=mm,a=t.length,o,r="value"in _o?_o.value:_o.textContent,l=r.length;for(e=0;e<a&&t[e]===r[e];e++);var n=a-e;for(o=1;o<=n&&t[a-o]===r[l-o];o++);return li=r.slice(e,1<o?1-o:void 0)}function ni(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function Vu(){return!0}function Og(){return!1}function $t(e){function t(a,o,r,l,n){this._reactName=a,this._targetInst=r,this.type=o,this.nativeEvent=l,this.target=n,this.currentTarget=null;for(var s in e)e.hasOwnProperty(s)&&(a=e[s],this[s]=a?a(l):l[s]);return this.isDefaultPrevented=(l.defaultPrevented!=null?l.defaultPrevented:l.returnValue===!1)?Vu:Og,this.isPropagationStopped=Og,this}return ze(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var a=this.nativeEvent;a&&(a.preventDefault?a.preventDefault():typeof a.returnValue!="unknown"&&(a.returnValue=!1),this.isDefaultPrevented=Vu)},stopPropagation:function(){var a=this.nativeEvent;a&&(a.stopPropagation?a.stopPropagation():typeof a.cancelBubble!="unknown"&&(a.cancelBubble=!0),this.isPropagationStopped=Vu)},persist:function(){},isPersistent:Vu}),t}var Fr={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Wi=$t(Fr),Ds=ze({},Fr,{view:0,detail:0}),yC=$t(Ds),Nd,Ud,Fn,Yi=ze({},Ds,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:pm,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Fn&&(Fn&&e.type==="mousemove"?(Nd=e.screenX-Fn.screenX,Ud=e.screenY-Fn.screenY):Ud=Nd=0,Fn=e),Nd)},movementY:function(e){return"movementY"in e?e.movementY:Ud}}),Bg=$t(Yi),vC=ze({},Yi,{dataTransfer:0}),bC=$t(vC),xC=ze({},Ds,{relatedTarget:0}),qd=$t(xC),SC=ze({},Fr,{animationName:0,elapsedTime:0,pseudoElement:0}),LC=$t(SC),CC=ze({},Fr,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),IC=$t(CC),wC=ze({},Fr,{data:0}),Pg=$t(wC),RC={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},AC={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},TC={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function EC(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=TC[e])?!!t[e]:!1}function pm(){return EC}var DC=ze({},Ds,{key:function(e){if(e.key){var t=RC[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=ni(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?AC[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:pm,charCode:function(e){return e.type==="keypress"?ni(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?ni(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),MC=$t(DC),OC=ze({},Yi,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),Ng=$t(OC),BC=ze({},Ds,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:pm}),PC=$t(BC),NC=ze({},Fr,{propertyName:0,elapsedTime:0,pseudoElement:0}),UC=$t(NC),qC=ze({},Yi,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),zC=$t(qC),_C=ze({},Fr,{newState:0,oldState:0}),HC=$t(_C),FC=[9,13,27,32],hm=bo&&"CompositionEvent"in window,$n=null;bo&&"documentMode"in document&&($n=document.documentMode);var GC=bo&&"TextEvent"in window&&!$n,vy=bo&&(!hm||$n&&8<$n&&11>=$n),Ug=" ",qg=!1;function by(e,t){switch(e){case"keyup":return FC.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function xy(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var Tl=!1;function VC(e,t){switch(e){case"compositionend":return xy(t);case"keypress":return t.which!==32?null:(qg=!0,Ug);case"textInput":return e=t.data,e===Ug&&qg?null:e;default:return null}}function jC(e,t){if(Tl)return e==="compositionend"||!hm&&by(e,t)?(e=yy(),li=mm=_o=null,Tl=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return vy&&t.locale!=="ko"?null:t.data;default:return null}}var XC={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function zg(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!XC[e.type]:t==="textarea"}function Sy(e,t,a,o){Al?zl?zl.push(o):zl=[o]:Al=o,t=_i(t,"onChange"),0<t.length&&(a=new Wi("onChange","change",null,a,o),e.push({event:a,listeners:t}))}var es=null,ps=null;function QC(e){kb(e,0)}function Ki(e){var t=Kn(e);if(fy(t))return e}function _g(e,t){if(e==="change")return t}var Ly=!1;bo&&(bo?(Xu="oninput"in document,Xu||(zd=document.createElement("div"),zd.setAttribute("oninput","return;"),Xu=typeof zd.oninput=="function"),ju=Xu):ju=!1,Ly=ju&&(!document.documentMode||9<document.documentMode));var ju,Xu,zd;function Hg(){es&&(es.detachEvent("onpropertychange",Cy),ps=es=null)}function Cy(e){if(e.propertyName==="value"&&Ki(ps)){var t=[];Sy(t,ps,e,fm(e)),ky(QC,t)}}function WC(e,t,a){e==="focusin"?(Hg(),es=t,ps=a,es.attachEvent("onpropertychange",Cy)):e==="focusout"&&Hg()}function YC(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Ki(ps)}function KC(e,t){if(e==="click")return Ki(t)}function ZC(e,t){if(e==="input"||e==="change")return Ki(t)}function JC(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var ma=typeof Object.is=="function"?Object.is:JC;function hs(e,t){if(ma(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var a=Object.keys(e),o=Object.keys(t);if(a.length!==o.length)return!1;for(o=0;o<a.length;o++){var r=a[o];if(!kf.call(t,r)||!ma(e[r],t[r]))return!1}return!0}function Fg(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function Gg(e,t){var a=Fg(e);e=0;for(var o;a;){if(a.nodeType===3){if(o=e+a.textContent.length,e<=t&&o>=t)return{node:a,offset:t-e};e=o}e:{for(;a;){if(a.nextSibling){a=a.nextSibling;break e}a=a.parentNode}a=void 0}a=Fg(a)}}function Iy(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?Iy(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function wy(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=Si(e.document);t instanceof e.HTMLIFrameElement;){try{var a=typeof t.contentWindow.location.href=="string"}catch{a=!1}if(a)e=t.contentWindow;else break;t=Si(e.document)}return t}function gm(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var $C=bo&&"documentMode"in document&&11>=document.documentMode,El=null,Cf=null,ts=null,If=!1;function Vg(e,t,a){var o=a.window===a?a.document:a.nodeType===9?a:a.ownerDocument;If||El==null||El!==Si(o)||(o=El,"selectionStart"in o&&gm(o)?o={start:o.selectionStart,end:o.selectionEnd}:(o=(o.ownerDocument&&o.ownerDocument.defaultView||window).getSelection(),o={anchorNode:o.anchorNode,anchorOffset:o.anchorOffset,focusNode:o.focusNode,focusOffset:o.focusOffset}),ts&&hs(ts,o)||(ts=o,o=_i(Cf,"onSelect"),0<o.length&&(t=new Wi("onSelect","select",null,t,a),e.push({event:t,listeners:o}),t.target=El)))}function wr(e,t){var a={};return a[e.toLowerCase()]=t.toLowerCase(),a["Webkit"+e]="webkit"+t,a["Moz"+e]="moz"+t,a}var Dl={animationend:wr("Animation","AnimationEnd"),animationiteration:wr("Animation","AnimationIteration"),animationstart:wr("Animation","AnimationStart"),transitionrun:wr("Transition","TransitionRun"),transitionstart:wr("Transition","TransitionStart"),transitioncancel:wr("Transition","TransitionCancel"),transitionend:wr("Transition","TransitionEnd")},_d={},Ry={};bo&&(Ry=document.createElement("div").style,"AnimationEvent"in window||(delete Dl.animationend.animation,delete Dl.animationiteration.animation,delete Dl.animationstart.animation),"TransitionEvent"in window||delete Dl.transitionend.transition);function Gr(e){if(_d[e])return _d[e];if(!Dl[e])return e;var t=Dl[e],a;for(a in t)if(t.hasOwnProperty(a)&&a in Ry)return _d[e]=t[a];return e}var Ay=Gr("animationend"),Ty=Gr("animationiteration"),Ey=Gr("animationstart"),eI=Gr("transitionrun"),tI=Gr("transitionstart"),aI=Gr("transitioncancel"),Dy=Gr("transitionend"),My=new Map,wf="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");wf.push("scrollEnd");function qa(e,t){My.set(e,t),Hr(t,[e])}var Li=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},ya=[],Ml=0,km=0;function Zi(){for(var e=Ml,t=km=Ml=0;t<e;){var a=ya[t];ya[t++]=null;var o=ya[t];ya[t++]=null;var r=ya[t];ya[t++]=null;var l=ya[t];if(ya[t++]=null,o!==null&&r!==null){var n=o.pending;n===null?r.next=r:(r.next=n.next,n.next=r),o.pending=r}l!==0&&Oy(a,r,l)}}function Ji(e,t,a,o){ya[Ml++]=e,ya[Ml++]=t,ya[Ml++]=a,ya[Ml++]=o,km|=o,e.lanes|=o,e=e.alternate,e!==null&&(e.lanes|=o)}function ym(e,t,a,o){return Ji(e,t,a,o),Ci(e)}function Vr(e,t){return Ji(e,null,null,t),Ci(e)}function Oy(e,t,a){e.lanes|=a;var o=e.alternate;o!==null&&(o.lanes|=a);for(var r=!1,l=e.return;l!==null;)l.childLanes|=a,o=l.alternate,o!==null&&(o.childLanes|=a),l.tag===22&&(e=l.stateNode,e===null||e._visibility&1||(r=!0)),e=l,l=l.return;return e.tag===3?(l=e.stateNode,r&&t!==null&&(r=31-da(a),e=l.hiddenUpdates,o=e[r],o===null?e[r]=[t]:o.push(t),t.lane=a|536870912),l):null}function Ci(e){if(50<cs)throw cs=0,Qf=null,Error(R(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var Ol={};function oI(e,t,a,o){this.tag=e,this.key=a,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=o,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function sa(e,t,a,o){return new oI(e,t,a,o)}function vm(e){return e=e.prototype,!(!e||!e.isReactComponent)}function ko(e,t){var a=e.alternate;return a===null?(a=sa(e.tag,t,e.key,e.mode),a.elementType=e.elementType,a.type=e.type,a.stateNode=e.stateNode,a.alternate=e,e.alternate=a):(a.pendingProps=t,a.type=e.type,a.flags=0,a.subtreeFlags=0,a.deletions=null),a.flags=e.flags&65011712,a.childLanes=e.childLanes,a.lanes=e.lanes,a.child=e.child,a.memoizedProps=e.memoizedProps,a.memoizedState=e.memoizedState,a.updateQueue=e.updateQueue,t=e.dependencies,a.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},a.sibling=e.sibling,a.index=e.index,a.ref=e.ref,a.refCleanup=e.refCleanup,a}function By(e,t){e.flags&=65011714;var a=e.alternate;return a===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=a.childLanes,e.lanes=a.lanes,e.child=a.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=a.memoizedProps,e.memoizedState=a.memoizedState,e.updateQueue=a.updateQueue,e.type=a.type,t=a.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function si(e,t,a,o,r,l){var n=0;if(o=e,typeof e=="function")vm(e)&&(n=1);else if(typeof e=="string")n=nw(e,a,Ka.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case mf:return e=sa(31,a,t,r),e.elementType=mf,e.lanes=l,e;case Il:return Mr(a.children,r,l,t);case $k:n=8,r|=24;break;case cf:return e=sa(12,a,t,r|2),e.elementType=cf,e.lanes=l,e;case df:return e=sa(13,a,t,r),e.elementType=df,e.lanes=l,e;case ff:return e=sa(19,a,t,r),e.elementType=ff,e.lanes=l,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case po:n=10;break e;case ey:n=9;break e;case lm:n=11;break e;case nm:n=14;break e;case Oo:n=16,o=null;break e}n=29,a=Error(R(130,e===null?"null":typeof e,"")),o=null}return t=sa(n,a,t,r),t.elementType=e,t.type=o,t.lanes=l,t}function Mr(e,t,a,o){return e=sa(7,e,o,t),e.lanes=a,e}function Hd(e,t,a){return e=sa(6,e,null,t),e.lanes=a,e}function Py(e){var t=sa(18,null,null,0);return t.stateNode=e,t}function Fd(e,t,a){return t=sa(4,e.children!==null?e.children:[],e.key,t),t.lanes=a,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var jg=new WeakMap;function La(e,t){if(typeof e=="object"&&e!==null){var a=jg.get(e);return a!==void 0?a:(t={value:e,source:t,stack:wg(t)},jg.set(e,t),t)}return{value:e,source:t,stack:wg(t)}}var Bl=[],Pl=0,Ii=null,gs=0,ba=[],xa=0,$o=null,Qa=1,Wa="";function fo(e,t){Bl[Pl++]=gs,Bl[Pl++]=Ii,Ii=e,gs=t}function Ny(e,t,a){ba[xa++]=Qa,ba[xa++]=Wa,ba[xa++]=$o,$o=e;var o=Qa;e=Wa;var r=32-da(o)-1;o&=~(1<<r),a+=1;var l=32-da(t)+r;if(30<l){var n=r-r%5;l=(o&(1<<n)-1).toString(32),o>>=n,r-=n,Qa=1<<32-da(t)+r|a<<r|o,Wa=l+e}else Qa=1<<l|a<<r|o,Wa=e}function bm(e){e.return!==null&&(fo(e,1),Ny(e,1,0))}function xm(e){for(;e===Ii;)Ii=Bl[--Pl],Bl[Pl]=null,gs=Bl[--Pl],Bl[Pl]=null;for(;e===$o;)$o=ba[--xa],ba[xa]=null,Wa=ba[--xa],ba[xa]=null,Qa=ba[--xa],ba[xa]=null}function Uy(e,t){ba[xa++]=Qa,ba[xa++]=Wa,ba[xa++]=$o,Qa=t.id,Wa=t.overflow,$o=e}var Rt=null,qe=null,me=!1,jo=null,Ca=!1,Rf=Error(R(519));function er(e){var t=Error(R(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw ks(La(t,e)),Rf}function Xg(e){var t=e.stateNode,a=e.type,o=e.memoizedProps;switch(t[wt]=e,t[Jt]=o,a){case"dialog":ue("cancel",t),ue("close",t);break;case"iframe":case"object":case"embed":ue("load",t);break;case"video":case"audio":for(a=0;a<xs.length;a++)ue(xs[a],t);break;case"source":ue("error",t);break;case"img":case"image":case"link":ue("error",t),ue("load",t);break;case"details":ue("toggle",t);break;case"input":ue("invalid",t),my(t,o.value,o.defaultValue,o.checked,o.defaultChecked,o.type,o.name,!0);break;case"select":ue("invalid",t);break;case"textarea":ue("invalid",t),hy(t,o.value,o.defaultValue,o.children)}a=o.children,typeof a!="string"&&typeof a!="number"&&typeof a!="bigint"||t.textContent===""+a||o.suppressHydrationWarning===!0||vb(t.textContent,a)?(o.popover!=null&&(ue("beforetoggle",t),ue("toggle",t)),o.onScroll!=null&&ue("scroll",t),o.onScrollEnd!=null&&ue("scrollend",t),o.onClick!=null&&(t.onclick=ho),t=!0):t=!1,t||er(e,!0)}function Qg(e){for(Rt=e.return;Rt;)switch(Rt.tag){case 5:case 31:case 13:Ca=!1;return;case 27:case 3:Ca=!0;return;default:Rt=Rt.return}}function xl(e){if(e!==Rt)return!1;if(!me)return Qg(e),me=!0,!1;var t=e.tag,a;if((a=t!==3&&t!==27)&&((a=t===5)&&(a=e.type,a=!(a!=="form"&&a!=="button")||Jf(e.type,e.memoizedProps)),a=!a),a&&qe&&er(e),Qg(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(R(317));qe=Pk(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(R(317));qe=Pk(e)}else t===27?(t=qe,rr(e.type)?(e=am,am=null,qe=e):qe=t):qe=Rt?wa(e.stateNode.nextSibling):null;return!0}function Nr(){qe=Rt=null,me=!1}function Gd(){var e=jo;return e!==null&&(Kt===null?Kt=e:Kt.push.apply(Kt,e),jo=null),e}function ks(e){jo===null?jo=[e]:jo.push(e)}var Af=Za(null),jr=null,go=null;function Po(e,t,a){Be(Af,t._currentValue),t._currentValue=a}function yo(e){e._currentValue=Af.current,xt(Af)}function Tf(e,t,a){for(;e!==null;){var o=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,o!==null&&(o.childLanes|=t)):o!==null&&(o.childLanes&t)!==t&&(o.childLanes|=t),e===a)break;e=e.return}}function Ef(e,t,a,o){var r=e.child;for(r!==null&&(r.return=e);r!==null;){var l=r.dependencies;if(l!==null){var n=r.child;l=l.firstContext;e:for(;l!==null;){var s=l;l=r;for(var u=0;u<t.length;u++)if(s.context===t[u]){l.lanes|=a,s=l.alternate,s!==null&&(s.lanes|=a),Tf(l.return,a,e),o||(n=null);break e}l=s.next}}else if(r.tag===18){if(n=r.return,n===null)throw Error(R(341));n.lanes|=a,l=n.alternate,l!==null&&(l.lanes|=a),Tf(n,a,e),n=null}else n=r.child;if(n!==null)n.return=r;else for(n=r;n!==null;){if(n===e){n=null;break}if(r=n.sibling,r!==null){r.return=n.return,n=r;break}n=n.return}r=n}}function on(e,t,a,o){e=null;for(var r=t,l=!1;r!==null;){if(!l){if((r.flags&524288)!==0)l=!0;else if((r.flags&262144)!==0)break}if(r.tag===10){var n=r.alternate;if(n===null)throw Error(R(387));if(n=n.memoizedProps,n!==null){var s=r.type;ma(r.pendingProps.value,n.value)||(e!==null?e.push(s):e=[s])}}else if(r===yi.current){if(n=r.alternate,n===null)throw Error(R(387));n.memoizedState.memoizedState!==r.memoizedState.memoizedState&&(e!==null?e.push(Ls):e=[Ls])}r=r.return}e!==null&&Ef(t,e,a,o),t.flags|=262144}function wi(e){for(e=e.firstContext;e!==null;){if(!ma(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function Ur(e){jr=e,go=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function At(e){return qy(jr,e)}function Qu(e,t){return jr===null&&Ur(e),qy(e,t)}function qy(e,t){var a=t._currentValue;if(t={context:t,memoizedValue:a,next:null},go===null){if(e===null)throw Error(R(308));go=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else go=go.next=t;return a}var rI=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(a,o){e.push(o)}};this.abort=function(){t.aborted=!0,e.forEach(function(a){return a()})}},lI=ft.unstable_scheduleCallback,nI=ft.unstable_NormalPriority,lt={$$typeof:po,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function Sm(){return{controller:new rI,data:new Map,refCount:0}}function Ms(e){e.refCount--,e.refCount===0&&lI(nI,function(){e.controller.abort()})}var as=null,Df=0,Ql=0,_l=null;function sI(e,t){if(as===null){var a=as=[];Df=0,Ql=Qm(),_l={status:"pending",value:void 0,then:function(o){a.push(o)}}}return Df++,t.then(Wg,Wg),t}function Wg(){if(--Df===0&&as!==null){_l!==null&&(_l.status="fulfilled");var e=as;as=null,Ql=0,_l=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function uI(e,t){var a=[],o={status:"pending",value:null,reason:null,then:function(r){a.push(r)}};return e.then(function(){o.status="fulfilled",o.value=t;for(var r=0;r<a.length;r++)(0,a[r])(t)},function(r){for(o.status="rejected",o.reason=r,r=0;r<a.length;r++)(0,a[r])(void 0)}),o}var Yg=W.S;W.S=function(e,t){Jv=ia(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&sI(e,t),Yg!==null&&Yg(e,t)};var Or=Za(null);function Lm(){var e=Or.current;return e!==null?e:Oe.pooledCache}function ui(e,t){t===null?Be(Or,Or.current):Be(Or,t.pool)}function zy(){var e=Lm();return e===null?null:{parent:lt._currentValue,pool:e}}var rn=Error(R(460)),Cm=Error(R(474)),$i=Error(R(542)),Ri={then:function(){}};function Kg(e){return e=e.status,e==="fulfilled"||e==="rejected"}function _y(e,t,a){switch(a=e[a],a===void 0?e.push(t):a!==t&&(t.then(ho,ho),t=a),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Jg(e),e;default:if(typeof t.status=="string")t.then(ho,ho);else{if(e=Oe,e!==null&&100<e.shellSuspendCounter)throw Error(R(482));e=t,e.status="pending",e.then(function(o){if(t.status==="pending"){var r=t;r.status="fulfilled",r.value=o}},function(o){if(t.status==="pending"){var r=t;r.status="rejected",r.reason=o}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Jg(e),e}throw Br=t,rn}}function Tr(e){try{var t=e._init;return t(e._payload)}catch(a){throw a!==null&&typeof a=="object"&&typeof a.then=="function"?(Br=a,rn):a}}var Br=null;function Zg(){if(Br===null)throw Error(R(459));var e=Br;return Br=null,e}function Jg(e){if(e===rn||e===$i)throw Error(R(483))}var Hl=null,ys=0;function Wu(e){var t=ys;return ys+=1,Hl===null&&(Hl=[]),_y(Hl,e,t)}function Gn(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function Yu(e,t){throw t.$$typeof===WL?Error(R(525)):(e=Object.prototype.toString.call(t),Error(R(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function Hy(e){function t(c,m){if(e){var h=c.deletions;h===null?(c.deletions=[m],c.flags|=16):h.push(m)}}function a(c,m){if(!e)return null;for(;m!==null;)t(c,m),m=m.sibling;return null}function o(c){for(var m=new Map;c!==null;)c.key!==null?m.set(c.key,c):m.set(c.index,c),c=c.sibling;return m}function r(c,m){return c=ko(c,m),c.index=0,c.sibling=null,c}function l(c,m,h){return c.index=h,e?(h=c.alternate,h!==null?(h=h.index,h<m?(c.flags|=67108866,m):h):(c.flags|=67108866,m)):(c.flags|=1048576,m)}function n(c){return e&&c.alternate===null&&(c.flags|=67108866),c}function s(c,m,h,b){return m===null||m.tag!==6?(m=Hd(h,c.mode,b),m.return=c,m):(m=r(m,h),m.return=c,m)}function u(c,m,h,b){var v=h.type;return v===Il?d(c,m,h.props.children,b,h.key):m!==null&&(m.elementType===v||typeof v=="object"&&v!==null&&v.$$typeof===Oo&&Tr(v)===m.type)?(m=r(m,h.props),Gn(m,h),m.return=c,m):(m=si(h.type,h.key,h.props,null,c.mode,b),Gn(m,h),m.return=c,m)}function i(c,m,h,b){return m===null||m.tag!==4||m.stateNode.containerInfo!==h.containerInfo||m.stateNode.implementation!==h.implementation?(m=Fd(h,c.mode,b),m.return=c,m):(m=r(m,h.children||[]),m.return=c,m)}function d(c,m,h,b,v){return m===null||m.tag!==7?(m=Mr(h,c.mode,b,v),m.return=c,m):(m=r(m,h),m.return=c,m)}function f(c,m,h){if(typeof m=="string"&&m!==""||typeof m=="number"||typeof m=="bigint")return m=Hd(""+m,c.mode,h),m.return=c,m;if(typeof m=="object"&&m!==null){switch(m.$$typeof){case zu:return h=si(m.type,m.key,m.props,null,c.mode,h),Gn(h,m),h.return=c,h;case Wn:return m=Fd(m,c.mode,h),m.return=c,m;case Oo:return m=Tr(m),f(c,m,h)}if(Yn(m)||Hn(m))return m=Mr(m,c.mode,h,null),m.return=c,m;if(typeof m.then=="function")return f(c,Wu(m),h);if(m.$$typeof===po)return f(c,Qu(c,m),h);Yu(c,m)}return null}function p(c,m,h,b){var v=m!==null?m.key:null;if(typeof h=="string"&&h!==""||typeof h=="number"||typeof h=="bigint")return v!==null?null:s(c,m,""+h,b);if(typeof h=="object"&&h!==null){switch(h.$$typeof){case zu:return h.key===v?u(c,m,h,b):null;case Wn:return h.key===v?i(c,m,h,b):null;case Oo:return h=Tr(h),p(c,m,h,b)}if(Yn(h)||Hn(h))return v!==null?null:d(c,m,h,b,null);if(typeof h.then=="function")return p(c,m,Wu(h),b);if(h.$$typeof===po)return p(c,m,Qu(c,h),b);Yu(c,h)}return null}function g(c,m,h,b,v){if(typeof b=="string"&&b!==""||typeof b=="number"||typeof b=="bigint")return c=c.get(h)||null,s(m,c,""+b,v);if(typeof b=="object"&&b!==null){switch(b.$$typeof){case zu:return c=c.get(b.key===null?h:b.key)||null,u(m,c,b,v);case Wn:return c=c.get(b.key===null?h:b.key)||null,i(m,c,b,v);case Oo:return b=Tr(b),g(c,m,h,b,v)}if(Yn(b)||Hn(b))return c=c.get(h)||null,d(m,c,b,v,null);if(typeof b.then=="function")return g(c,m,h,Wu(b),v);if(b.$$typeof===po)return g(c,m,h,Qu(m,b),v);Yu(m,b)}return null}function L(c,m,h,b){for(var v=null,T=null,I=m,w=m=0,P=null;I!==null&&w<h.length;w++){I.index>w?(P=I,I=null):P=I.sibling;var O=p(c,I,h[w],b);if(O===null){I===null&&(I=P);break}e&&I&&O.alternate===null&&t(c,I),m=l(O,m,w),T===null?v=O:T.sibling=O,T=O,I=P}if(w===h.length)return a(c,I),me&&fo(c,w),v;if(I===null){for(;w<h.length;w++)I=f(c,h[w],b),I!==null&&(m=l(I,m,w),T===null?v=I:T.sibling=I,T=I);return me&&fo(c,w),v}for(I=o(I);w<h.length;w++)P=g(I,c,w,h[w],b),P!==null&&(e&&P.alternate!==null&&I.delete(P.key===null?w:P.key),m=l(P,m,w),T===null?v=P:T.sibling=P,T=P);return e&&I.forEach(function(N){return t(c,N)}),me&&fo(c,w),v}function y(c,m,h,b){if(h==null)throw Error(R(151));for(var v=null,T=null,I=m,w=m=0,P=null,O=h.next();I!==null&&!O.done;w++,O=h.next()){I.index>w?(P=I,I=null):P=I.sibling;var N=p(c,I,O.value,b);if(N===null){I===null&&(I=P);break}e&&I&&N.alternate===null&&t(c,I),m=l(N,m,w),T===null?v=N:T.sibling=N,T=N,I=P}if(O.done)return a(c,I),me&&fo(c,w),v;if(I===null){for(;!O.done;w++,O=h.next())O=f(c,O.value,b),O!==null&&(m=l(O,m,w),T===null?v=O:T.sibling=O,T=O);return me&&fo(c,w),v}for(I=o(I);!O.done;w++,O=h.next())O=g(I,c,w,O.value,b),O!==null&&(e&&O.alternate!==null&&I.delete(O.key===null?w:O.key),m=l(O,m,w),T===null?v=O:T.sibling=O,T=O);return e&&I.forEach(function(se){return t(c,se)}),me&&fo(c,w),v}function S(c,m,h,b){if(typeof h=="object"&&h!==null&&h.type===Il&&h.key===null&&(h=h.props.children),typeof h=="object"&&h!==null){switch(h.$$typeof){case zu:e:{for(var v=h.key;m!==null;){if(m.key===v){if(v=h.type,v===Il){if(m.tag===7){a(c,m.sibling),b=r(m,h.props.children),b.return=c,c=b;break e}}else if(m.elementType===v||typeof v=="object"&&v!==null&&v.$$typeof===Oo&&Tr(v)===m.type){a(c,m.sibling),b=r(m,h.props),Gn(b,h),b.return=c,c=b;break e}a(c,m);break}else t(c,m);m=m.sibling}h.type===Il?(b=Mr(h.props.children,c.mode,b,h.key),b.return=c,c=b):(b=si(h.type,h.key,h.props,null,c.mode,b),Gn(b,h),b.return=c,c=b)}return n(c);case Wn:e:{for(v=h.key;m!==null;){if(m.key===v)if(m.tag===4&&m.stateNode.containerInfo===h.containerInfo&&m.stateNode.implementation===h.implementation){a(c,m.sibling),b=r(m,h.children||[]),b.return=c,c=b;break e}else{a(c,m);break}else t(c,m);m=m.sibling}b=Fd(h,c.mode,b),b.return=c,c=b}return n(c);case Oo:return h=Tr(h),S(c,m,h,b)}if(Yn(h))return L(c,m,h,b);if(Hn(h)){if(v=Hn(h),typeof v!="function")throw Error(R(150));return h=v.call(h),y(c,m,h,b)}if(typeof h.then=="function")return S(c,m,Wu(h),b);if(h.$$typeof===po)return S(c,m,Qu(c,h),b);Yu(c,h)}return typeof h=="string"&&h!==""||typeof h=="number"||typeof h=="bigint"?(h=""+h,m!==null&&m.tag===6?(a(c,m.sibling),b=r(m,h),b.return=c,c=b):(a(c,m),b=Hd(h,c.mode,b),b.return=c,c=b),n(c)):a(c,m)}return function(c,m,h,b){try{ys=0;var v=S(c,m,h,b);return Hl=null,v}catch(I){if(I===rn||I===$i)throw I;var T=sa(29,I,null,c.mode);return T.lanes=b,T.return=c,T}finally{}}}var qr=Hy(!0),Fy=Hy(!1),Bo=!1;function Im(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function Mf(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function Xo(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function Qo(e,t,a){var o=e.updateQueue;if(o===null)return null;if(o=o.shared,(ve&2)!==0){var r=o.pending;return r===null?t.next=t:(t.next=r.next,r.next=t),o.pending=t,t=Ci(e),Oy(e,null,a),t}return Ji(e,o,t,a),Ci(e)}function os(e,t,a){if(t=t.updateQueue,t!==null&&(t=t.shared,(a&4194048)!==0)){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,ny(e,a)}}function Vd(e,t){var a=e.updateQueue,o=e.alternate;if(o!==null&&(o=o.updateQueue,a===o)){var r=null,l=null;if(a=a.firstBaseUpdate,a!==null){do{var n={lane:a.lane,tag:a.tag,payload:a.payload,callback:null,next:null};l===null?r=l=n:l=l.next=n,a=a.next}while(a!==null);l===null?r=l=t:l=l.next=t}else r=l=t;a={baseState:o.baseState,firstBaseUpdate:r,lastBaseUpdate:l,shared:o.shared,callbacks:o.callbacks},e.updateQueue=a;return}e=a.lastBaseUpdate,e===null?a.firstBaseUpdate=t:e.next=t,a.lastBaseUpdate=t}var Of=!1;function rs(){if(Of){var e=_l;if(e!==null)throw e}}function ls(e,t,a,o){Of=!1;var r=e.updateQueue;Bo=!1;var l=r.firstBaseUpdate,n=r.lastBaseUpdate,s=r.shared.pending;if(s!==null){r.shared.pending=null;var u=s,i=u.next;u.next=null,n===null?l=i:n.next=i,n=u;var d=e.alternate;d!==null&&(d=d.updateQueue,s=d.lastBaseUpdate,s!==n&&(s===null?d.firstBaseUpdate=i:s.next=i,d.lastBaseUpdate=u))}if(l!==null){var f=r.baseState;n=0,d=i=u=null,s=l;do{var p=s.lane&-536870913,g=p!==s.lane;if(g?(fe&p)===p:(o&p)===p){p!==0&&p===Ql&&(Of=!0),d!==null&&(d=d.next={lane:0,tag:s.tag,payload:s.payload,callback:null,next:null});e:{var L=e,y=s;p=t;var S=a;switch(y.tag){case 1:if(L=y.payload,typeof L=="function"){f=L.call(S,f,p);break e}f=L;break e;case 3:L.flags=L.flags&-65537|128;case 0:if(L=y.payload,p=typeof L=="function"?L.call(S,f,p):L,p==null)break e;f=ze({},f,p);break e;case 2:Bo=!0}}p=s.callback,p!==null&&(e.flags|=64,g&&(e.flags|=8192),g=r.callbacks,g===null?r.callbacks=[p]:g.push(p))}else g={lane:p,tag:s.tag,payload:s.payload,callback:s.callback,next:null},d===null?(i=d=g,u=f):d=d.next=g,n|=p;if(s=s.next,s===null){if(s=r.shared.pending,s===null)break;g=s,s=g.next,g.next=null,r.lastBaseUpdate=g,r.shared.pending=null}}while(!0);d===null&&(u=f),r.baseState=u,r.firstBaseUpdate=i,r.lastBaseUpdate=d,l===null&&(r.shared.lanes=0),ar|=n,e.lanes=n,e.memoizedState=f}}function Gy(e,t){if(typeof e!="function")throw Error(R(191,e));e.call(t)}function Vy(e,t){var a=e.callbacks;if(a!==null)for(e.callbacks=null,e=0;e<a.length;e++)Gy(a[e],t)}var Wl=Za(null),Ai=Za(0);function $g(e,t){e=Co,Be(Ai,e),Be(Wl,t),Co=e|t.baseLanes}function Bf(){Be(Ai,Co),Be(Wl,Wl.current)}function wm(){Co=Ai.current,xt(Wl),xt(Ai)}var pa=Za(null),Ia=null;function No(e){var t=e.alternate;Be($e,$e.current&1),Be(pa,e),Ia===null&&(t===null||Wl.current!==null||t.memoizedState!==null)&&(Ia=e)}function Pf(e){Be($e,$e.current),Be(pa,e),Ia===null&&(Ia=e)}function jy(e){e.tag===22?(Be($e,$e.current),Be(pa,e),Ia===null&&(Ia=e)):Uo(e)}function Uo(){Be($e,$e.current),Be(pa,pa.current)}function na(e){xt(pa),Ia===e&&(Ia=null),xt($e)}var $e=Za(0);function Ti(e){for(var t=e;t!==null;){if(t.tag===13){var a=t.memoizedState;if(a!==null&&(a=a.dehydrated,a===null||em(a)||tm(a)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var xo=0,te=null,Te=null,ot=null,Ei=!1,Fl=!1,zr=!1,Di=0,vs=0,Gl=null,iI=0;function Ye(){throw Error(R(321))}function Rm(e,t){if(t===null)return!1;for(var a=0;a<t.length&&a<e.length;a++)if(!ma(e[a],t[a]))return!1;return!0}function Am(e,t,a,o,r,l){return xo=l,te=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,W.H=e===null||e.memoizedState===null?Sv:zm,zr=!1,l=a(o,r),zr=!1,Fl&&(l=Qy(t,a,o,r)),Xy(e),l}function Xy(e){W.H=bs;var t=Te!==null&&Te.next!==null;if(xo=0,ot=Te=te=null,Ei=!1,vs=0,Gl=null,t)throw Error(R(300));e===null||nt||(e=e.dependencies,e!==null&&wi(e)&&(nt=!0))}function Qy(e,t,a,o){te=e;var r=0;do{if(Fl&&(Gl=null),vs=0,Fl=!1,25<=r)throw Error(R(301));if(r+=1,ot=Te=null,e.updateQueue!=null){var l=e.updateQueue;l.lastEffect=null,l.events=null,l.stores=null,l.memoCache!=null&&(l.memoCache.index=0)}W.H=Lv,l=t(a,o)}while(Fl);return l}function cI(){var e=W.H,t=e.useState()[0];return t=typeof t.then=="function"?Os(t):t,e=e.useState()[0],(Te!==null?Te.memoizedState:null)!==e&&(te.flags|=1024),t}function Tm(){var e=Di!==0;return Di=0,e}function Em(e,t,a){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~a}function Dm(e){if(Ei){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}Ei=!1}xo=0,ot=Te=te=null,Fl=!1,vs=Di=0,Gl=null}function Gt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return ot===null?te.memoizedState=ot=e:ot=ot.next=e,ot}function et(){if(Te===null){var e=te.alternate;e=e!==null?e.memoizedState:null}else e=Te.next;var t=ot===null?te.memoizedState:ot.next;if(t!==null)ot=t,Te=e;else{if(e===null)throw te.alternate===null?Error(R(467)):Error(R(310));Te=e,e={memoizedState:Te.memoizedState,baseState:Te.baseState,baseQueue:Te.baseQueue,queue:Te.queue,next:null},ot===null?te.memoizedState=ot=e:ot=ot.next=e}return ot}function ec(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function Os(e){var t=vs;return vs+=1,Gl===null&&(Gl=[]),e=_y(Gl,e,t),t=te,(ot===null?t.memoizedState:ot.next)===null&&(t=t.alternate,W.H=t===null||t.memoizedState===null?Sv:zm),e}function tc(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return Os(e);if(e.$$typeof===po)return At(e)}throw Error(R(438,String(e)))}function Mm(e){var t=null,a=te.updateQueue;if(a!==null&&(t=a.memoCache),t==null){var o=te.alternate;o!==null&&(o=o.updateQueue,o!==null&&(o=o.memoCache,o!=null&&(t={data:o.data.map(function(r){return r.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),a===null&&(a=ec(),te.updateQueue=a),a.memoCache=t,a=t.data[t.index],a===void 0)for(a=t.data[t.index]=Array(e),o=0;o<e;o++)a[o]=YL;return t.index++,a}function So(e,t){return typeof t=="function"?t(e):t}function ii(e){var t=et();return Om(t,Te,e)}function Om(e,t,a){var o=e.queue;if(o===null)throw Error(R(311));o.lastRenderedReducer=a;var r=e.baseQueue,l=o.pending;if(l!==null){if(r!==null){var n=r.next;r.next=l.next,l.next=n}t.baseQueue=r=l,o.pending=null}if(l=e.baseState,r===null)e.memoizedState=l;else{t=r.next;var s=n=null,u=null,i=t,d=!1;do{var f=i.lane&-536870913;if(f!==i.lane?(fe&f)===f:(xo&f)===f){var p=i.revertLane;if(p===0)u!==null&&(u=u.next={lane:0,revertLane:0,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null}),f===Ql&&(d=!0);else if((xo&p)===p){i=i.next,p===Ql&&(d=!0);continue}else f={lane:0,revertLane:i.revertLane,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=f,n=l):u=u.next=f,te.lanes|=p,ar|=p;f=i.action,zr&&a(l,f),l=i.hasEagerState?i.eagerState:a(l,f)}else p={lane:f,revertLane:i.revertLane,gesture:i.gesture,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=p,n=l):u=u.next=p,te.lanes|=f,ar|=f;i=i.next}while(i!==null&&i!==t);if(u===null?n=l:u.next=s,!ma(l,e.memoizedState)&&(nt=!0,d&&(a=_l,a!==null)))throw a;e.memoizedState=l,e.baseState=n,e.baseQueue=u,o.lastRenderedState=l}return r===null&&(o.lanes=0),[e.memoizedState,o.dispatch]}function jd(e){var t=et(),a=t.queue;if(a===null)throw Error(R(311));a.lastRenderedReducer=e;var o=a.dispatch,r=a.pending,l=t.memoizedState;if(r!==null){a.pending=null;var n=r=r.next;do l=e(l,n.action),n=n.next;while(n!==r);ma(l,t.memoizedState)||(nt=!0),t.memoizedState=l,t.baseQueue===null&&(t.baseState=l),a.lastRenderedState=l}return[l,o]}function Wy(e,t,a){var o=te,r=et(),l=me;if(l){if(a===void 0)throw Error(R(407));a=a()}else a=t();var n=!ma((Te||r).memoizedState,a);if(n&&(r.memoizedState=a,nt=!0),r=r.queue,Bm(Zy.bind(null,o,r,e),[e]),r.getSnapshot!==t||n||ot!==null&&ot.memoizedState.tag&1){if(o.flags|=2048,Yl(9,{destroy:void 0},Ky.bind(null,o,r,a,t),null),Oe===null)throw Error(R(349));l||(xo&127)!==0||Yy(o,t,a)}return a}function Yy(e,t,a){e.flags|=16384,e={getSnapshot:t,value:a},t=te.updateQueue,t===null?(t=ec(),te.updateQueue=t,t.stores=[e]):(a=t.stores,a===null?t.stores=[e]:a.push(e))}function Ky(e,t,a,o){t.value=a,t.getSnapshot=o,Jy(t)&&$y(e)}function Zy(e,t,a){return a(function(){Jy(t)&&$y(e)})}function Jy(e){var t=e.getSnapshot;e=e.value;try{var a=t();return!ma(e,a)}catch{return!0}}function $y(e){var t=Vr(e,2);t!==null&&Zt(t,e,2)}function Nf(e){var t=Gt();if(typeof e=="function"){var a=e;if(e=a(),zr){zo(!0);try{a()}finally{zo(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:So,lastRenderedState:e},t}function ev(e,t,a,o){return e.baseState=a,Om(e,Te,typeof o=="function"?o:So)}function dI(e,t,a,o,r){if(oc(e))throw Error(R(485));if(e=t.action,e!==null){var l={payload:r,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(n){l.listeners.push(n)}};W.T!==null?a(!0):l.isTransition=!1,o(l),a=t.pending,a===null?(l.next=t.pending=l,tv(t,l)):(l.next=a.next,t.pending=a.next=l)}}function tv(e,t){var a=t.action,o=t.payload,r=e.state;if(t.isTransition){var l=W.T,n={};W.T=n;try{var s=a(r,o),u=W.S;u!==null&&u(n,s),ek(e,t,s)}catch(i){Uf(e,t,i)}finally{l!==null&&n.types!==null&&(l.types=n.types),W.T=l}}else try{l=a(r,o),ek(e,t,l)}catch(i){Uf(e,t,i)}}function ek(e,t,a){a!==null&&typeof a=="object"&&typeof a.then=="function"?a.then(function(o){tk(e,t,o)},function(o){return Uf(e,t,o)}):tk(e,t,a)}function tk(e,t,a){t.status="fulfilled",t.value=a,av(t),e.state=a,t=e.pending,t!==null&&(a=t.next,a===t?e.pending=null:(a=a.next,t.next=a,tv(e,a)))}function Uf(e,t,a){var o=e.pending;if(e.pending=null,o!==null){o=o.next;do t.status="rejected",t.reason=a,av(t),t=t.next;while(t!==o)}e.action=null}function av(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function ov(e,t){return t}function ak(e,t){if(me){var a=Oe.formState;if(a!==null){e:{var o=te;if(me){if(qe){t:{for(var r=qe,l=Ca;r.nodeType!==8;){if(!l){r=null;break t}if(r=wa(r.nextSibling),r===null){r=null;break t}}l=r.data,r=l==="F!"||l==="F"?r:null}if(r){qe=wa(r.nextSibling),o=r.data==="F!";break e}}er(o)}o=!1}o&&(t=a[0])}}return a=Gt(),a.memoizedState=a.baseState=t,o={pending:null,lanes:0,dispatch:null,lastRenderedReducer:ov,lastRenderedState:t},a.queue=o,a=vv.bind(null,te,o),o.dispatch=a,o=Nf(!1),l=qm.bind(null,te,!1,o.queue),o=Gt(),r={state:t,dispatch:null,action:e,pending:null},o.queue=r,a=dI.bind(null,te,r,l,a),r.dispatch=a,o.memoizedState=e,[t,a,!1]}function ok(e){var t=et();return rv(t,Te,e)}function rv(e,t,a){if(t=Om(e,t,ov)[0],e=ii(So)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var o=Os(t)}catch(n){throw n===rn?$i:n}else o=t;t=et();var r=t.queue,l=r.dispatch;return a!==t.memoizedState&&(te.flags|=2048,Yl(9,{destroy:void 0},fI.bind(null,r,a),null)),[o,l,e]}function fI(e,t){e.action=t}function rk(e){var t=et(),a=Te;if(a!==null)return rv(t,a,e);et(),t=t.memoizedState,a=et();var o=a.queue.dispatch;return a.memoizedState=e,[t,o,!1]}function Yl(e,t,a,o){return e={tag:e,create:a,deps:o,inst:t,next:null},t=te.updateQueue,t===null&&(t=ec(),te.updateQueue=t),a=t.lastEffect,a===null?t.lastEffect=e.next=e:(o=a.next,a.next=e,e.next=o,t.lastEffect=e),e}function lv(){return et().memoizedState}function ci(e,t,a,o){var r=Gt();te.flags|=e,r.memoizedState=Yl(1|t,{destroy:void 0},a,o===void 0?null:o)}function ac(e,t,a,o){var r=et();o=o===void 0?null:o;var l=r.memoizedState.inst;Te!==null&&o!==null&&Rm(o,Te.memoizedState.deps)?r.memoizedState=Yl(t,l,a,o):(te.flags|=e,r.memoizedState=Yl(1|t,l,a,o))}function lk(e,t){ci(8390656,8,e,t)}function Bm(e,t){ac(2048,8,e,t)}function mI(e){te.flags|=4;var t=te.updateQueue;if(t===null)t=ec(),te.updateQueue=t,t.events=[e];else{var a=t.events;a===null?t.events=[e]:a.push(e)}}function nv(e){var t=et().memoizedState;return mI({ref:t,nextImpl:e}),function(){if((ve&2)!==0)throw Error(R(440));return t.impl.apply(void 0,arguments)}}function sv(e,t){return ac(4,2,e,t)}function uv(e,t){return ac(4,4,e,t)}function iv(e,t){if(typeof t=="function"){e=e();var a=t(e);return function(){typeof a=="function"?a():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function cv(e,t,a){a=a!=null?a.concat([e]):null,ac(4,4,iv.bind(null,t,e),a)}function Pm(){}function dv(e,t){var a=et();t=t===void 0?null:t;var o=a.memoizedState;return t!==null&&Rm(t,o[1])?o[0]:(a.memoizedState=[e,t],e)}function fv(e,t){var a=et();t=t===void 0?null:t;var o=a.memoizedState;if(t!==null&&Rm(t,o[1]))return o[0];if(o=e(),zr){zo(!0);try{e()}finally{zo(!1)}}return a.memoizedState=[o,t],o}function Nm(e,t,a){return a===void 0||(xo&1073741824)!==0&&(fe&261930)===0?e.memoizedState=t:(e.memoizedState=a,e=eb(),te.lanes|=e,ar|=e,a)}function mv(e,t,a,o){return ma(a,t)?a:Wl.current!==null?(e=Nm(e,a,o),ma(e,t)||(nt=!0),e):(xo&42)===0||(xo&1073741824)!==0&&(fe&261930)===0?(nt=!0,e.memoizedState=a):(e=eb(),te.lanes|=e,ar|=e,t)}function pv(e,t,a,o,r){var l=be.p;be.p=l!==0&&8>l?l:8;var n=W.T,s={};W.T=s,qm(e,!1,t,a);try{var u=r(),i=W.S;if(i!==null&&i(s,u),u!==null&&typeof u=="object"&&typeof u.then=="function"){var d=uI(u,o);ns(e,t,d,fa(e))}else ns(e,t,o,fa(e))}catch(f){ns(e,t,{then:function(){},status:"rejected",reason:f},fa())}finally{be.p=l,n!==null&&s.types!==null&&(n.types=s.types),W.T=n}}function pI(){}function qf(e,t,a,o){if(e.tag!==5)throw Error(R(476));var r=hv(e).queue;pv(e,r,t,Dr,a===null?pI:function(){return gv(e),a(o)})}function hv(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:Dr,baseState:Dr,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:So,lastRenderedState:Dr},next:null};var a={};return t.next={memoizedState:a,baseState:a,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:So,lastRenderedState:a},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function gv(e){var t=hv(e);t.next===null&&(t=e.alternate.memoizedState),ns(e,t.next.queue,{},fa())}function Um(){return At(Ls)}function kv(){return et().memoizedState}function yv(){return et().memoizedState}function hI(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var a=fa();e=Xo(a);var o=Qo(t,e,a);o!==null&&(Zt(o,t,a),os(o,t,a)),t={cache:Sm()},e.payload=t;return}t=t.return}}function gI(e,t,a){var o=fa();a={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},oc(e)?bv(t,a):(a=ym(e,t,a,o),a!==null&&(Zt(a,e,o),xv(a,t,o)))}function vv(e,t,a){var o=fa();ns(e,t,a,o)}function ns(e,t,a,o){var r={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null};if(oc(e))bv(t,r);else{var l=e.alternate;if(e.lanes===0&&(l===null||l.lanes===0)&&(l=t.lastRenderedReducer,l!==null))try{var n=t.lastRenderedState,s=l(n,a);if(r.hasEagerState=!0,r.eagerState=s,ma(s,n))return Ji(e,t,r,0),Oe===null&&Zi(),!1}catch{}finally{}if(a=ym(e,t,r,o),a!==null)return Zt(a,e,o),xv(a,t,o),!0}return!1}function qm(e,t,a,o){if(o={lane:2,revertLane:Qm(),gesture:null,action:o,hasEagerState:!1,eagerState:null,next:null},oc(e)){if(t)throw Error(R(479))}else t=ym(e,a,o,2),t!==null&&Zt(t,e,2)}function oc(e){var t=e.alternate;return e===te||t!==null&&t===te}function bv(e,t){Fl=Ei=!0;var a=e.pending;a===null?t.next=t:(t.next=a.next,a.next=t),e.pending=t}function xv(e,t,a){if((a&4194048)!==0){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,ny(e,a)}}var bs={readContext:At,use:tc,useCallback:Ye,useContext:Ye,useEffect:Ye,useImperativeHandle:Ye,useLayoutEffect:Ye,useInsertionEffect:Ye,useMemo:Ye,useReducer:Ye,useRef:Ye,useState:Ye,useDebugValue:Ye,useDeferredValue:Ye,useTransition:Ye,useSyncExternalStore:Ye,useId:Ye,useHostTransitionStatus:Ye,useFormState:Ye,useActionState:Ye,useOptimistic:Ye,useMemoCache:Ye,useCacheRefresh:Ye};bs.useEffectEvent=Ye;var Sv={readContext:At,use:tc,useCallback:function(e,t){return Gt().memoizedState=[e,t===void 0?null:t],e},useContext:At,useEffect:lk,useImperativeHandle:function(e,t,a){a=a!=null?a.concat([e]):null,ci(4194308,4,iv.bind(null,t,e),a)},useLayoutEffect:function(e,t){return ci(4194308,4,e,t)},useInsertionEffect:function(e,t){ci(4,2,e,t)},useMemo:function(e,t){var a=Gt();t=t===void 0?null:t;var o=e();if(zr){zo(!0);try{e()}finally{zo(!1)}}return a.memoizedState=[o,t],o},useReducer:function(e,t,a){var o=Gt();if(a!==void 0){var r=a(t);if(zr){zo(!0);try{a(t)}finally{zo(!1)}}}else r=t;return o.memoizedState=o.baseState=r,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:r},o.queue=e,e=e.dispatch=gI.bind(null,te,e),[o.memoizedState,e]},useRef:function(e){var t=Gt();return e={current:e},t.memoizedState=e},useState:function(e){e=Nf(e);var t=e.queue,a=vv.bind(null,te,t);return t.dispatch=a,[e.memoizedState,a]},useDebugValue:Pm,useDeferredValue:function(e,t){var a=Gt();return Nm(a,e,t)},useTransition:function(){var e=Nf(!1);return e=pv.bind(null,te,e.queue,!0,!1),Gt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,a){var o=te,r=Gt();if(me){if(a===void 0)throw Error(R(407));a=a()}else{if(a=t(),Oe===null)throw Error(R(349));(fe&127)!==0||Yy(o,t,a)}r.memoizedState=a;var l={value:a,getSnapshot:t};return r.queue=l,lk(Zy.bind(null,o,l,e),[e]),o.flags|=2048,Yl(9,{destroy:void 0},Ky.bind(null,o,l,a,t),null),a},useId:function(){var e=Gt(),t=Oe.identifierPrefix;if(me){var a=Wa,o=Qa;a=(o&~(1<<32-da(o)-1)).toString(32)+a,t="_"+t+"R_"+a,a=Di++,0<a&&(t+="H"+a.toString(32)),t+="_"}else a=iI++,t="_"+t+"r_"+a.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:Um,useFormState:ak,useActionState:ak,useOptimistic:function(e){var t=Gt();t.memoizedState=t.baseState=e;var a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=a,t=qm.bind(null,te,!0,a),a.dispatch=t,[e,t]},useMemoCache:Mm,useCacheRefresh:function(){return Gt().memoizedState=hI.bind(null,te)},useEffectEvent:function(e){var t=Gt(),a={impl:e};return t.memoizedState=a,function(){if((ve&2)!==0)throw Error(R(440));return a.impl.apply(void 0,arguments)}}},zm={readContext:At,use:tc,useCallback:dv,useContext:At,useEffect:Bm,useImperativeHandle:cv,useInsertionEffect:sv,useLayoutEffect:uv,useMemo:fv,useReducer:ii,useRef:lv,useState:function(){return ii(So)},useDebugValue:Pm,useDeferredValue:function(e,t){var a=et();return mv(a,Te.memoizedState,e,t)},useTransition:function(){var e=ii(So)[0],t=et().memoizedState;return[typeof e=="boolean"?e:Os(e),t]},useSyncExternalStore:Wy,useId:kv,useHostTransitionStatus:Um,useFormState:ok,useActionState:ok,useOptimistic:function(e,t){var a=et();return ev(a,Te,e,t)},useMemoCache:Mm,useCacheRefresh:yv};zm.useEffectEvent=nv;var Lv={readContext:At,use:tc,useCallback:dv,useContext:At,useEffect:Bm,useImperativeHandle:cv,useInsertionEffect:sv,useLayoutEffect:uv,useMemo:fv,useReducer:jd,useRef:lv,useState:function(){return jd(So)},useDebugValue:Pm,useDeferredValue:function(e,t){var a=et();return Te===null?Nm(a,e,t):mv(a,Te.memoizedState,e,t)},useTransition:function(){var e=jd(So)[0],t=et().memoizedState;return[typeof e=="boolean"?e:Os(e),t]},useSyncExternalStore:Wy,useId:kv,useHostTransitionStatus:Um,useFormState:rk,useActionState:rk,useOptimistic:function(e,t){var a=et();return Te!==null?ev(a,Te,e,t):(a.baseState=e,[e,a.queue.dispatch])},useMemoCache:Mm,useCacheRefresh:yv};Lv.useEffectEvent=nv;function Xd(e,t,a,o){t=e.memoizedState,a=a(o,t),a=a==null?t:ze({},t,a),e.memoizedState=a,e.lanes===0&&(e.updateQueue.baseState=a)}var zf={enqueueSetState:function(e,t,a){e=e._reactInternals;var o=fa(),r=Xo(o);r.payload=t,a!=null&&(r.callback=a),t=Qo(e,r,o),t!==null&&(Zt(t,e,o),os(t,e,o))},enqueueReplaceState:function(e,t,a){e=e._reactInternals;var o=fa(),r=Xo(o);r.tag=1,r.payload=t,a!=null&&(r.callback=a),t=Qo(e,r,o),t!==null&&(Zt(t,e,o),os(t,e,o))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var a=fa(),o=Xo(a);o.tag=2,t!=null&&(o.callback=t),t=Qo(e,o,a),t!==null&&(Zt(t,e,a),os(t,e,a))}};function nk(e,t,a,o,r,l,n){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(o,l,n):t.prototype&&t.prototype.isPureReactComponent?!hs(a,o)||!hs(r,l):!0}function sk(e,t,a,o){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(a,o),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(a,o),t.state!==e&&zf.enqueueReplaceState(t,t.state,null)}function _r(e,t){var a=t;if("ref"in t){a={};for(var o in t)o!=="ref"&&(a[o]=t[o])}if(e=e.defaultProps){a===t&&(a=ze({},a));for(var r in e)a[r]===void 0&&(a[r]=e[r])}return a}function Cv(e){Li(e)}function Iv(e){console.error(e)}function wv(e){Li(e)}function Mi(e,t){try{var a=e.onUncaughtError;a(t.value,{componentStack:t.stack})}catch(o){setTimeout(function(){throw o})}}function uk(e,t,a){try{var o=e.onCaughtError;o(a.value,{componentStack:a.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(r){setTimeout(function(){throw r})}}function _f(e,t,a){return a=Xo(a),a.tag=3,a.payload={element:null},a.callback=function(){Mi(e,t)},a}function Rv(e){return e=Xo(e),e.tag=3,e}function Av(e,t,a,o){var r=a.type.getDerivedStateFromError;if(typeof r=="function"){var l=o.value;e.payload=function(){return r(l)},e.callback=function(){uk(t,a,o)}}var n=a.stateNode;n!==null&&typeof n.componentDidCatch=="function"&&(e.callback=function(){uk(t,a,o),typeof r!="function"&&(Wo===null?Wo=new Set([this]):Wo.add(this));var s=o.stack;this.componentDidCatch(o.value,{componentStack:s!==null?s:""})})}function kI(e,t,a,o,r){if(a.flags|=32768,o!==null&&typeof o=="object"&&typeof o.then=="function"){if(t=a.alternate,t!==null&&on(t,a,r,!0),a=pa.current,a!==null){switch(a.tag){case 31:case 13:return Ia===null?Ui():a.alternate===null&&Ke===0&&(Ke=3),a.flags&=-257,a.flags|=65536,a.lanes=r,o===Ri?a.flags|=16384:(t=a.updateQueue,t===null?a.updateQueue=new Set([o]):t.add(o),of(e,o,r)),!1;case 22:return a.flags|=65536,o===Ri?a.flags|=16384:(t=a.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([o])},a.updateQueue=t):(a=t.retryQueue,a===null?t.retryQueue=new Set([o]):a.add(o)),of(e,o,r)),!1}throw Error(R(435,a.tag))}return of(e,o,r),Ui(),!1}if(me)return t=pa.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=r,o!==Rf&&(e=Error(R(422),{cause:o}),ks(La(e,a)))):(o!==Rf&&(t=Error(R(423),{cause:o}),ks(La(t,a))),e=e.current.alternate,e.flags|=65536,r&=-r,e.lanes|=r,o=La(o,a),r=_f(e.stateNode,o,r),Vd(e,r),Ke!==4&&(Ke=2)),!1;var l=Error(R(520),{cause:o});if(l=La(l,a),is===null?is=[l]:is.push(l),Ke!==4&&(Ke=2),t===null)return!0;o=La(o,a),a=t;do{switch(a.tag){case 3:return a.flags|=65536,e=r&-r,a.lanes|=e,e=_f(a.stateNode,o,e),Vd(a,e),!1;case 1:if(t=a.type,l=a.stateNode,(a.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||l!==null&&typeof l.componentDidCatch=="function"&&(Wo===null||!Wo.has(l))))return a.flags|=65536,r&=-r,a.lanes|=r,r=Rv(r),Av(r,e,a,o),Vd(a,r),!1}a=a.return}while(a!==null);return!1}var _m=Error(R(461)),nt=!1;function It(e,t,a,o){t.child=e===null?Fy(t,null,a,o):qr(t,e.child,a,o)}function ik(e,t,a,o,r){a=a.render;var l=t.ref;if("ref"in o){var n={};for(var s in o)s!=="ref"&&(n[s]=o[s])}else n=o;return Ur(t),o=Am(e,t,a,n,l,r),s=Tm(),e!==null&&!nt?(Em(e,t,r),Lo(e,t,r)):(me&&s&&bm(t),t.flags|=1,It(e,t,o,r),t.child)}function ck(e,t,a,o,r){if(e===null){var l=a.type;return typeof l=="function"&&!vm(l)&&l.defaultProps===void 0&&a.compare===null?(t.tag=15,t.type=l,Tv(e,t,l,o,r)):(e=si(a.type,null,o,t,t.mode,r),e.ref=t.ref,e.return=t,t.child=e)}if(l=e.child,!Hm(e,r)){var n=l.memoizedProps;if(a=a.compare,a=a!==null?a:hs,a(n,o)&&e.ref===t.ref)return Lo(e,t,r)}return t.flags|=1,e=ko(l,o),e.ref=t.ref,e.return=t,t.child=e}function Tv(e,t,a,o,r){if(e!==null){var l=e.memoizedProps;if(hs(l,o)&&e.ref===t.ref)if(nt=!1,t.pendingProps=o=l,Hm(e,r))(e.flags&131072)!==0&&(nt=!0);else return t.lanes=e.lanes,Lo(e,t,r)}return Hf(e,t,a,o,r)}function Ev(e,t,a,o){var r=o.children,l=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),o.mode==="hidden"){if((t.flags&128)!==0){if(l=l!==null?l.baseLanes|a:a,e!==null){for(o=t.child=e.child,r=0;o!==null;)r=r|o.lanes|o.childLanes,o=o.sibling;o=r&~l}else o=0,t.child=null;return dk(e,t,l,a,o)}if((a&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&ui(t,l!==null?l.cachePool:null),l!==null?$g(t,l):Bf(),jy(t);else return o=t.lanes=536870912,dk(e,t,l!==null?l.baseLanes|a:a,a,o)}else l!==null?(ui(t,l.cachePool),$g(t,l),Uo(t),t.memoizedState=null):(e!==null&&ui(t,null),Bf(),Uo(t));return It(e,t,r,a),t.child}function Zn(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function dk(e,t,a,o,r){var l=Lm();return l=l===null?null:{parent:lt._currentValue,pool:l},t.memoizedState={baseLanes:a,cachePool:l},e!==null&&ui(t,null),Bf(),jy(t),e!==null&&on(e,t,o,!0),t.childLanes=r,null}function di(e,t){return t=Oi({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function fk(e,t,a){return qr(t,e.child,null,a),e=di(t,t.pendingProps),e.flags|=2,na(t),t.memoizedState=null,e}function yI(e,t,a){var o=t.pendingProps,r=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(me){if(o.mode==="hidden")return e=di(t,o),t.lanes=536870912,Zn(null,e);if(Pf(t),(e=qe)?(e=Sb(e,Ca),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:$o!==null?{id:Qa,overflow:Wa}:null,retryLane:536870912,hydrationErrors:null},a=Py(e),a.return=t,t.child=a,Rt=t,qe=null)):e=null,e===null)throw er(t);return t.lanes=536870912,null}return di(t,o)}var l=e.memoizedState;if(l!==null){var n=l.dehydrated;if(Pf(t),r)if(t.flags&256)t.flags&=-257,t=fk(e,t,a);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(R(558));else if(nt||on(e,t,a,!1),r=(a&e.childLanes)!==0,nt||r){if(o=Oe,o!==null&&(n=sy(o,a),n!==0&&n!==l.retryLane))throw l.retryLane=n,Vr(e,n),Zt(o,e,n),_m;Ui(),t=fk(e,t,a)}else e=l.treeContext,qe=wa(n.nextSibling),Rt=t,me=!0,jo=null,Ca=!1,e!==null&&Uy(t,e),t=di(t,o),t.flags|=4096;return t}return e=ko(e.child,{mode:o.mode,children:o.children}),e.ref=t.ref,t.child=e,e.return=t,e}function fi(e,t){var a=t.ref;if(a===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof a!="function"&&typeof a!="object")throw Error(R(284));(e===null||e.ref!==a)&&(t.flags|=4194816)}}function Hf(e,t,a,o,r){return Ur(t),a=Am(e,t,a,o,void 0,r),o=Tm(),e!==null&&!nt?(Em(e,t,r),Lo(e,t,r)):(me&&o&&bm(t),t.flags|=1,It(e,t,a,r),t.child)}function mk(e,t,a,o,r,l){return Ur(t),t.updateQueue=null,a=Qy(t,o,a,r),Xy(e),o=Tm(),e!==null&&!nt?(Em(e,t,l),Lo(e,t,l)):(me&&o&&bm(t),t.flags|=1,It(e,t,a,l),t.child)}function pk(e,t,a,o,r){if(Ur(t),t.stateNode===null){var l=Ol,n=a.contextType;typeof n=="object"&&n!==null&&(l=At(n)),l=new a(o,l),t.memoizedState=l.state!==null&&l.state!==void 0?l.state:null,l.updater=zf,t.stateNode=l,l._reactInternals=t,l=t.stateNode,l.props=o,l.state=t.memoizedState,l.refs={},Im(t),n=a.contextType,l.context=typeof n=="object"&&n!==null?At(n):Ol,l.state=t.memoizedState,n=a.getDerivedStateFromProps,typeof n=="function"&&(Xd(t,a,n,o),l.state=t.memoizedState),typeof a.getDerivedStateFromProps=="function"||typeof l.getSnapshotBeforeUpdate=="function"||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(n=l.state,typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount(),n!==l.state&&zf.enqueueReplaceState(l,l.state,null),ls(t,o,l,r),rs(),l.state=t.memoizedState),typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!0}else if(e===null){l=t.stateNode;var s=t.memoizedProps,u=_r(a,s);l.props=u;var i=l.context,d=a.contextType;n=Ol,typeof d=="object"&&d!==null&&(n=At(d));var f=a.getDerivedStateFromProps;d=typeof f=="function"||typeof l.getSnapshotBeforeUpdate=="function",s=t.pendingProps!==s,d||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(s||i!==n)&&sk(t,l,o,n),Bo=!1;var p=t.memoizedState;l.state=p,ls(t,o,l,r),rs(),i=t.memoizedState,s||p!==i||Bo?(typeof f=="function"&&(Xd(t,a,f,o),i=t.memoizedState),(u=Bo||nk(t,a,u,o,p,i,n))?(d||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount()),typeof l.componentDidMount=="function"&&(t.flags|=4194308)):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=o,t.memoizedState=i),l.props=o,l.state=i,l.context=n,o=u):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!1)}else{l=t.stateNode,Mf(e,t),n=t.memoizedProps,d=_r(a,n),l.props=d,f=t.pendingProps,p=l.context,i=a.contextType,u=Ol,typeof i=="object"&&i!==null&&(u=At(i)),s=a.getDerivedStateFromProps,(i=typeof s=="function"||typeof l.getSnapshotBeforeUpdate=="function")||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(n!==f||p!==u)&&sk(t,l,o,u),Bo=!1,p=t.memoizedState,l.state=p,ls(t,o,l,r),rs();var g=t.memoizedState;n!==f||p!==g||Bo||e!==null&&e.dependencies!==null&&wi(e.dependencies)?(typeof s=="function"&&(Xd(t,a,s,o),g=t.memoizedState),(d=Bo||nk(t,a,d,o,p,g,u)||e!==null&&e.dependencies!==null&&wi(e.dependencies))?(i||typeof l.UNSAFE_componentWillUpdate!="function"&&typeof l.componentWillUpdate!="function"||(typeof l.componentWillUpdate=="function"&&l.componentWillUpdate(o,g,u),typeof l.UNSAFE_componentWillUpdate=="function"&&l.UNSAFE_componentWillUpdate(o,g,u)),typeof l.componentDidUpdate=="function"&&(t.flags|=4),typeof l.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=1024),t.memoizedProps=o,t.memoizedState=g),l.props=o,l.state=g,l.context=u,o=d):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&p===e.memoizedState||(t.flags|=1024),o=!1)}return l=o,fi(e,t),o=(t.flags&128)!==0,l||o?(l=t.stateNode,a=o&&typeof a.getDerivedStateFromError!="function"?null:l.render(),t.flags|=1,e!==null&&o?(t.child=qr(t,e.child,null,r),t.child=qr(t,null,a,r)):It(e,t,a,r),t.memoizedState=l.state,e=t.child):e=Lo(e,t,r),e}function hk(e,t,a,o){return Nr(),t.flags|=256,It(e,t,a,o),t.child}var Qd={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Wd(e){return{baseLanes:e,cachePool:zy()}}function Yd(e,t,a){return e=e!==null?e.childLanes&~a:0,t&&(e|=ua),e}function Dv(e,t,a){var o=t.pendingProps,r=!1,l=(t.flags&128)!==0,n;if((n=l)||(n=e!==null&&e.memoizedState===null?!1:($e.current&2)!==0),n&&(r=!0,t.flags&=-129),n=(t.flags&32)!==0,t.flags&=-33,e===null){if(me){if(r?No(t):Uo(t),(e=qe)?(e=Sb(e,Ca),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:$o!==null?{id:Qa,overflow:Wa}:null,retryLane:536870912,hydrationErrors:null},a=Py(e),a.return=t,t.child=a,Rt=t,qe=null)):e=null,e===null)throw er(t);return tm(e)?t.lanes=32:t.lanes=536870912,null}var s=o.children;return o=o.fallback,r?(Uo(t),r=t.mode,s=Oi({mode:"hidden",children:s},r),o=Mr(o,r,a,null),s.return=t,o.return=t,s.sibling=o,t.child=s,o=t.child,o.memoizedState=Wd(a),o.childLanes=Yd(e,n,a),t.memoizedState=Qd,Zn(null,o)):(No(t),Ff(t,s))}var u=e.memoizedState;if(u!==null&&(s=u.dehydrated,s!==null)){if(l)t.flags&256?(No(t),t.flags&=-257,t=Kd(e,t,a)):t.memoizedState!==null?(Uo(t),t.child=e.child,t.flags|=128,t=null):(Uo(t),s=o.fallback,r=t.mode,o=Oi({mode:"visible",children:o.children},r),s=Mr(s,r,a,null),s.flags|=2,o.return=t,s.return=t,o.sibling=s,t.child=o,qr(t,e.child,null,a),o=t.child,o.memoizedState=Wd(a),o.childLanes=Yd(e,n,a),t.memoizedState=Qd,t=Zn(null,o));else if(No(t),tm(s)){if(n=s.nextSibling&&s.nextSibling.dataset,n)var i=n.dgst;n=i,o=Error(R(419)),o.stack="",o.digest=n,ks({value:o,source:null,stack:null}),t=Kd(e,t,a)}else if(nt||on(e,t,a,!1),n=(a&e.childLanes)!==0,nt||n){if(n=Oe,n!==null&&(o=sy(n,a),o!==0&&o!==u.retryLane))throw u.retryLane=o,Vr(e,o),Zt(n,e,o),_m;em(s)||Ui(),t=Kd(e,t,a)}else em(s)?(t.flags|=192,t.child=e.child,t=null):(e=u.treeContext,qe=wa(s.nextSibling),Rt=t,me=!0,jo=null,Ca=!1,e!==null&&Uy(t,e),t=Ff(t,o.children),t.flags|=4096);return t}return r?(Uo(t),s=o.fallback,r=t.mode,u=e.child,i=u.sibling,o=ko(u,{mode:"hidden",children:o.children}),o.subtreeFlags=u.subtreeFlags&65011712,i!==null?s=ko(i,s):(s=Mr(s,r,a,null),s.flags|=2),s.return=t,o.return=t,o.sibling=s,t.child=o,Zn(null,o),o=t.child,s=e.child.memoizedState,s===null?s=Wd(a):(r=s.cachePool,r!==null?(u=lt._currentValue,r=r.parent!==u?{parent:u,pool:u}:r):r=zy(),s={baseLanes:s.baseLanes|a,cachePool:r}),o.memoizedState=s,o.childLanes=Yd(e,n,a),t.memoizedState=Qd,Zn(e.child,o)):(No(t),a=e.child,e=a.sibling,a=ko(a,{mode:"visible",children:o.children}),a.return=t,a.sibling=null,e!==null&&(n=t.deletions,n===null?(t.deletions=[e],t.flags|=16):n.push(e)),t.child=a,t.memoizedState=null,a)}function Ff(e,t){return t=Oi({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function Oi(e,t){return e=sa(22,e,null,t),e.lanes=0,e}function Kd(e,t,a){return qr(t,e.child,null,a),e=Ff(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function gk(e,t,a){e.lanes|=t;var o=e.alternate;o!==null&&(o.lanes|=t),Tf(e.return,t,a)}function Zd(e,t,a,o,r,l){var n=e.memoizedState;n===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:o,tail:a,tailMode:r,treeForkCount:l}:(n.isBackwards=t,n.rendering=null,n.renderingStartTime=0,n.last=o,n.tail=a,n.tailMode=r,n.treeForkCount=l)}function Mv(e,t,a){var o=t.pendingProps,r=o.revealOrder,l=o.tail;o=o.children;var n=$e.current,s=(n&2)!==0;if(s?(n=n&1|2,t.flags|=128):n&=1,Be($e,n),It(e,t,o,a),o=me?gs:0,!s&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&gk(e,a,t);else if(e.tag===19)gk(e,a,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(r){case"forwards":for(a=t.child,r=null;a!==null;)e=a.alternate,e!==null&&Ti(e)===null&&(r=a),a=a.sibling;a=r,a===null?(r=t.child,t.child=null):(r=a.sibling,a.sibling=null),Zd(t,!1,r,a,l,o);break;case"backwards":case"unstable_legacy-backwards":for(a=null,r=t.child,t.child=null;r!==null;){if(e=r.alternate,e!==null&&Ti(e)===null){t.child=r;break}e=r.sibling,r.sibling=a,a=r,r=e}Zd(t,!0,a,null,l,o);break;case"together":Zd(t,!1,null,null,void 0,o);break;default:t.memoizedState=null}return t.child}function Lo(e,t,a){if(e!==null&&(t.dependencies=e.dependencies),ar|=t.lanes,(a&t.childLanes)===0)if(e!==null){if(on(e,t,a,!1),(a&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(R(153));if(t.child!==null){for(e=t.child,a=ko(e,e.pendingProps),t.child=a,a.return=t;e.sibling!==null;)e=e.sibling,a=a.sibling=ko(e,e.pendingProps),a.return=t;a.sibling=null}return t.child}function Hm(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&wi(e)))}function vI(e,t,a){switch(t.tag){case 3:vi(t,t.stateNode.containerInfo),Po(t,lt,e.memoizedState.cache),Nr();break;case 27:case 5:gf(t);break;case 4:vi(t,t.stateNode.containerInfo);break;case 10:Po(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,Pf(t),null;break;case 13:var o=t.memoizedState;if(o!==null)return o.dehydrated!==null?(No(t),t.flags|=128,null):(a&t.child.childLanes)!==0?Dv(e,t,a):(No(t),e=Lo(e,t,a),e!==null?e.sibling:null);No(t);break;case 19:var r=(e.flags&128)!==0;if(o=(a&t.childLanes)!==0,o||(on(e,t,a,!1),o=(a&t.childLanes)!==0),r){if(o)return Mv(e,t,a);t.flags|=128}if(r=t.memoizedState,r!==null&&(r.rendering=null,r.tail=null,r.lastEffect=null),Be($e,$e.current),o)break;return null;case 22:return t.lanes=0,Ev(e,t,a,t.pendingProps);case 24:Po(t,lt,e.memoizedState.cache)}return Lo(e,t,a)}function Ov(e,t,a){if(e!==null)if(e.memoizedProps!==t.pendingProps)nt=!0;else{if(!Hm(e,a)&&(t.flags&128)===0)return nt=!1,vI(e,t,a);nt=(e.flags&131072)!==0}else nt=!1,me&&(t.flags&1048576)!==0&&Ny(t,gs,t.index);switch(t.lanes=0,t.tag){case 16:e:{var o=t.pendingProps;if(e=Tr(t.elementType),t.type=e,typeof e=="function")vm(e)?(o=_r(e,o),t.tag=1,t=pk(null,t,e,o,a)):(t.tag=0,t=Hf(null,t,e,o,a));else{if(e!=null){var r=e.$$typeof;if(r===lm){t.tag=11,t=ik(null,t,e,o,a);break e}else if(r===nm){t.tag=14,t=ck(null,t,e,o,a);break e}}throw t=pf(e)||e,Error(R(306,t,""))}}return t;case 0:return Hf(e,t,t.type,t.pendingProps,a);case 1:return o=t.type,r=_r(o,t.pendingProps),pk(e,t,o,r,a);case 3:e:{if(vi(t,t.stateNode.containerInfo),e===null)throw Error(R(387));o=t.pendingProps;var l=t.memoizedState;r=l.element,Mf(e,t),ls(t,o,null,a);var n=t.memoizedState;if(o=n.cache,Po(t,lt,o),o!==l.cache&&Ef(t,[lt],a,!0),rs(),o=n.element,l.isDehydrated)if(l={element:o,isDehydrated:!1,cache:n.cache},t.updateQueue.baseState=l,t.memoizedState=l,t.flags&256){t=hk(e,t,o,a);break e}else if(o!==r){r=La(Error(R(424)),t),ks(r),t=hk(e,t,o,a);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(qe=wa(e.firstChild),Rt=t,me=!0,jo=null,Ca=!0,a=Fy(t,null,o,a),t.child=a;a;)a.flags=a.flags&-3|4096,a=a.sibling}else{if(Nr(),o===r){t=Lo(e,t,a);break e}It(e,t,o,a)}t=t.child}return t;case 26:return fi(e,t),e===null?(a=qk(t.type,null,t.pendingProps,null))?t.memoizedState=a:me||(a=t.type,e=t.pendingProps,o=Hi(Vo.current).createElement(a),o[wt]=t,o[Jt]=e,Tt(o,a,e),bt(o),t.stateNode=o):t.memoizedState=qk(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return gf(t),e===null&&me&&(o=t.stateNode=Lb(t.type,t.pendingProps,Vo.current),Rt=t,Ca=!0,r=qe,rr(t.type)?(am=r,qe=wa(o.firstChild)):qe=r),It(e,t,t.pendingProps.children,a),fi(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&me&&((r=o=qe)&&(o=QI(o,t.type,t.pendingProps,Ca),o!==null?(t.stateNode=o,Rt=t,qe=wa(o.firstChild),Ca=!1,r=!0):r=!1),r||er(t)),gf(t),r=t.type,l=t.pendingProps,n=e!==null?e.memoizedProps:null,o=l.children,Jf(r,l)?o=null:n!==null&&Jf(r,n)&&(t.flags|=32),t.memoizedState!==null&&(r=Am(e,t,cI,null,null,a),Ls._currentValue=r),fi(e,t),It(e,t,o,a),t.child;case 6:return e===null&&me&&((e=a=qe)&&(a=WI(a,t.pendingProps,Ca),a!==null?(t.stateNode=a,Rt=t,qe=null,e=!0):e=!1),e||er(t)),null;case 13:return Dv(e,t,a);case 4:return vi(t,t.stateNode.containerInfo),o=t.pendingProps,e===null?t.child=qr(t,null,o,a):It(e,t,o,a),t.child;case 11:return ik(e,t,t.type,t.pendingProps,a);case 7:return It(e,t,t.pendingProps,a),t.child;case 8:return It(e,t,t.pendingProps.children,a),t.child;case 12:return It(e,t,t.pendingProps.children,a),t.child;case 10:return o=t.pendingProps,Po(t,t.type,o.value),It(e,t,o.children,a),t.child;case 9:return r=t.type._context,o=t.pendingProps.children,Ur(t),r=At(r),o=o(r),t.flags|=1,It(e,t,o,a),t.child;case 14:return ck(e,t,t.type,t.pendingProps,a);case 15:return Tv(e,t,t.type,t.pendingProps,a);case 19:return Mv(e,t,a);case 31:return yI(e,t,a);case 22:return Ev(e,t,a,t.pendingProps);case 24:return Ur(t),o=At(lt),e===null?(r=Lm(),r===null&&(r=Oe,l=Sm(),r.pooledCache=l,l.refCount++,l!==null&&(r.pooledCacheLanes|=a),r=l),t.memoizedState={parent:o,cache:r},Im(t),Po(t,lt,r)):((e.lanes&a)!==0&&(Mf(e,t),ls(t,null,null,a),rs()),r=e.memoizedState,l=t.memoizedState,r.parent!==o?(r={parent:o,cache:o},t.memoizedState=r,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=r),Po(t,lt,o)):(o=l.cache,Po(t,lt,o),o!==r.cache&&Ef(t,[lt],a,!0))),It(e,t,t.pendingProps.children,a),t.child;case 29:throw t.pendingProps}throw Error(R(156,t.tag))}function so(e){e.flags|=4}function Jd(e,t,a,o,r){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(r&335544128)===r)if(e.stateNode.complete)e.flags|=8192;else if(ob())e.flags|=8192;else throw Br=Ri,Cm}else e.flags&=-16777217}function kk(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!wb(t))if(ob())e.flags|=8192;else throw Br=Ri,Cm}function Ku(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?ry():536870912,e.lanes|=t,Kl|=t)}function Vn(e,t){if(!me)switch(e.tailMode){case"hidden":t=e.tail;for(var a=null;t!==null;)t.alternate!==null&&(a=t),t=t.sibling;a===null?e.tail=null:a.sibling=null;break;case"collapsed":a=e.tail;for(var o=null;a!==null;)a.alternate!==null&&(o=a),a=a.sibling;o===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:o.sibling=null}}function Ue(e){var t=e.alternate!==null&&e.alternate.child===e.child,a=0,o=0;if(t)for(var r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags&65011712,o|=r.flags&65011712,r.return=e,r=r.sibling;else for(r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags,o|=r.flags,r.return=e,r=r.sibling;return e.subtreeFlags|=o,e.childLanes=a,t}function bI(e,t,a){var o=t.pendingProps;switch(xm(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return Ue(t),null;case 1:return Ue(t),null;case 3:return a=t.stateNode,o=null,e!==null&&(o=e.memoizedState.cache),t.memoizedState.cache!==o&&(t.flags|=2048),yo(lt),Vl(),a.pendingContext&&(a.context=a.pendingContext,a.pendingContext=null),(e===null||e.child===null)&&(xl(t)?so(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,Gd())),Ue(t),null;case 26:var r=t.type,l=t.memoizedState;return e===null?(so(t),l!==null?(Ue(t),kk(t,l)):(Ue(t),Jd(t,r,null,o,a))):l?l!==e.memoizedState?(so(t),Ue(t),kk(t,l)):(Ue(t),t.flags&=-16777217):(e=e.memoizedProps,e!==o&&so(t),Ue(t),Jd(t,r,e,o,a)),null;case 27:if(bi(t),a=Vo.current,r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&so(t);else{if(!o){if(t.stateNode===null)throw Error(R(166));return Ue(t),null}e=Ka.current,xl(t)?Xg(t,e):(e=Lb(r,o,a),t.stateNode=e,so(t))}return Ue(t),null;case 5:if(bi(t),r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&so(t);else{if(!o){if(t.stateNode===null)throw Error(R(166));return Ue(t),null}if(l=Ka.current,xl(t))Xg(t,l);else{var n=Hi(Vo.current);switch(l){case 1:l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case 2:l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;default:switch(r){case"svg":l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case"math":l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;case"script":l=n.createElement("div"),l.innerHTML="<script><\/script>",l=l.removeChild(l.firstChild);break;case"select":l=typeof o.is=="string"?n.createElement("select",{is:o.is}):n.createElement("select"),o.multiple?l.multiple=!0:o.size&&(l.size=o.size);break;default:l=typeof o.is=="string"?n.createElement(r,{is:o.is}):n.createElement(r)}}l[wt]=t,l[Jt]=o;e:for(n=t.child;n!==null;){if(n.tag===5||n.tag===6)l.appendChild(n.stateNode);else if(n.tag!==4&&n.tag!==27&&n.child!==null){n.child.return=n,n=n.child;continue}if(n===t)break e;for(;n.sibling===null;){if(n.return===null||n.return===t)break e;n=n.return}n.sibling.return=n.return,n=n.sibling}t.stateNode=l;e:switch(Tt(l,r,o),r){case"button":case"input":case"select":case"textarea":o=!!o.autoFocus;break e;case"img":o=!0;break e;default:o=!1}o&&so(t)}}return Ue(t),Jd(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,a),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==o&&so(t);else{if(typeof o!="string"&&t.stateNode===null)throw Error(R(166));if(e=Vo.current,xl(t)){if(e=t.stateNode,a=t.memoizedProps,o=null,r=Rt,r!==null)switch(r.tag){case 27:case 5:o=r.memoizedProps}e[wt]=t,e=!!(e.nodeValue===a||o!==null&&o.suppressHydrationWarning===!0||vb(e.nodeValue,a)),e||er(t,!0)}else e=Hi(e).createTextNode(o),e[wt]=t,t.stateNode=e}return Ue(t),null;case 31:if(a=t.memoizedState,e===null||e.memoizedState!==null){if(o=xl(t),a!==null){if(e===null){if(!o)throw Error(R(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(R(557));e[wt]=t}else Nr(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Ue(t),e=!1}else a=Gd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=a),e=!0;if(!e)return t.flags&256?(na(t),t):(na(t),null);if((t.flags&128)!==0)throw Error(R(558))}return Ue(t),null;case 13:if(o=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(r=xl(t),o!==null&&o.dehydrated!==null){if(e===null){if(!r)throw Error(R(318));if(r=t.memoizedState,r=r!==null?r.dehydrated:null,!r)throw Error(R(317));r[wt]=t}else Nr(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Ue(t),r=!1}else r=Gd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=r),r=!0;if(!r)return t.flags&256?(na(t),t):(na(t),null)}return na(t),(t.flags&128)!==0?(t.lanes=a,t):(a=o!==null,e=e!==null&&e.memoizedState!==null,a&&(o=t.child,r=null,o.alternate!==null&&o.alternate.memoizedState!==null&&o.alternate.memoizedState.cachePool!==null&&(r=o.alternate.memoizedState.cachePool.pool),l=null,o.memoizedState!==null&&o.memoizedState.cachePool!==null&&(l=o.memoizedState.cachePool.pool),l!==r&&(o.flags|=2048)),a!==e&&a&&(t.child.flags|=8192),Ku(t,t.updateQueue),Ue(t),null);case 4:return Vl(),e===null&&Wm(t.stateNode.containerInfo),Ue(t),null;case 10:return yo(t.type),Ue(t),null;case 19:if(xt($e),o=t.memoizedState,o===null)return Ue(t),null;if(r=(t.flags&128)!==0,l=o.rendering,l===null)if(r)Vn(o,!1);else{if(Ke!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(l=Ti(e),l!==null){for(t.flags|=128,Vn(o,!1),e=l.updateQueue,t.updateQueue=e,Ku(t,e),t.subtreeFlags=0,e=a,a=t.child;a!==null;)By(a,e),a=a.sibling;return Be($e,$e.current&1|2),me&&fo(t,o.treeForkCount),t.child}e=e.sibling}o.tail!==null&&ia()>Pi&&(t.flags|=128,r=!0,Vn(o,!1),t.lanes=4194304)}else{if(!r)if(e=Ti(l),e!==null){if(t.flags|=128,r=!0,e=e.updateQueue,t.updateQueue=e,Ku(t,e),Vn(o,!0),o.tail===null&&o.tailMode==="hidden"&&!l.alternate&&!me)return Ue(t),null}else 2*ia()-o.renderingStartTime>Pi&&a!==536870912&&(t.flags|=128,r=!0,Vn(o,!1),t.lanes=4194304);o.isBackwards?(l.sibling=t.child,t.child=l):(e=o.last,e!==null?e.sibling=l:t.child=l,o.last=l)}return o.tail!==null?(e=o.tail,o.rendering=e,o.tail=e.sibling,o.renderingStartTime=ia(),e.sibling=null,a=$e.current,Be($e,r?a&1|2:a&1),me&&fo(t,o.treeForkCount),e):(Ue(t),null);case 22:case 23:return na(t),wm(),o=t.memoizedState!==null,e!==null?e.memoizedState!==null!==o&&(t.flags|=8192):o&&(t.flags|=8192),o?(a&536870912)!==0&&(t.flags&128)===0&&(Ue(t),t.subtreeFlags&6&&(t.flags|=8192)):Ue(t),a=t.updateQueue,a!==null&&Ku(t,a.retryQueue),a=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),o=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(o=t.memoizedState.cachePool.pool),o!==a&&(t.flags|=2048),e!==null&&xt(Or),null;case 24:return a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),yo(lt),Ue(t),null;case 25:return null;case 30:return null}throw Error(R(156,t.tag))}function xI(e,t){switch(xm(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return yo(lt),Vl(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return bi(t),null;case 31:if(t.memoizedState!==null){if(na(t),t.alternate===null)throw Error(R(340));Nr()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(na(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(R(340));Nr()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return xt($e),null;case 4:return Vl(),null;case 10:return yo(t.type),null;case 22:case 23:return na(t),wm(),e!==null&&xt(Or),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return yo(lt),null;case 25:return null;default:return null}}function Bv(e,t){switch(xm(t),t.tag){case 3:yo(lt),Vl();break;case 26:case 27:case 5:bi(t);break;case 4:Vl();break;case 31:t.memoizedState!==null&&na(t);break;case 13:na(t);break;case 19:xt($e);break;case 10:yo(t.type);break;case 22:case 23:na(t),wm(),e!==null&&xt(Or);break;case 24:yo(lt)}}function Bs(e,t){try{var a=t.updateQueue,o=a!==null?a.lastEffect:null;if(o!==null){var r=o.next;a=r;do{if((a.tag&e)===e){o=void 0;var l=a.create,n=a.inst;o=l(),n.destroy=o}a=a.next}while(a!==r)}}catch(s){Re(t,t.return,s)}}function tr(e,t,a){try{var o=t.updateQueue,r=o!==null?o.lastEffect:null;if(r!==null){var l=r.next;o=l;do{if((o.tag&e)===e){var n=o.inst,s=n.destroy;if(s!==void 0){n.destroy=void 0,r=t;var u=a,i=s;try{i()}catch(d){Re(r,u,d)}}}o=o.next}while(o!==l)}}catch(d){Re(t,t.return,d)}}function Pv(e){var t=e.updateQueue;if(t!==null){var a=e.stateNode;try{Vy(t,a)}catch(o){Re(e,e.return,o)}}}function Nv(e,t,a){a.props=_r(e.type,e.memoizedProps),a.state=e.memoizedState;try{a.componentWillUnmount()}catch(o){Re(e,t,o)}}function ss(e,t){try{var a=e.ref;if(a!==null){switch(e.tag){case 26:case 27:case 5:var o=e.stateNode;break;case 30:o=e.stateNode;break;default:o=e.stateNode}typeof a=="function"?e.refCleanup=a(o):a.current=o}}catch(r){Re(e,t,r)}}function Ya(e,t){var a=e.ref,o=e.refCleanup;if(a!==null)if(typeof o=="function")try{o()}catch(r){Re(e,t,r)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof a=="function")try{a(null)}catch(r){Re(e,t,r)}else a.current=null}function Uv(e){var t=e.type,a=e.memoizedProps,o=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":a.autoFocus&&o.focus();break e;case"img":a.src?o.src=a.src:a.srcSet&&(o.srcset=a.srcSet)}}catch(r){Re(e,e.return,r)}}function $d(e,t,a){try{var o=e.stateNode;HI(o,e.type,a,t),o[Jt]=t}catch(r){Re(e,e.return,r)}}function qv(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&rr(e.type)||e.tag===4}function ef(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||qv(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&rr(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function Gf(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?(a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a).insertBefore(e,t):(t=a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a,t.appendChild(e),a=a._reactRootContainer,a!=null||t.onclick!==null||(t.onclick=ho));else if(o!==4&&(o===27&&rr(e.type)&&(a=e.stateNode,t=null),e=e.child,e!==null))for(Gf(e,t,a),e=e.sibling;e!==null;)Gf(e,t,a),e=e.sibling}function Bi(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?a.insertBefore(e,t):a.appendChild(e);else if(o!==4&&(o===27&&rr(e.type)&&(a=e.stateNode),e=e.child,e!==null))for(Bi(e,t,a),e=e.sibling;e!==null;)Bi(e,t,a),e=e.sibling}function zv(e){var t=e.stateNode,a=e.memoizedProps;try{for(var o=e.type,r=t.attributes;r.length;)t.removeAttributeNode(r[0]);Tt(t,o,a),t[wt]=e,t[Jt]=a}catch(l){Re(e,e.return,l)}}var mo=!1,rt=!1,tf=!1,yk=typeof WeakSet=="function"?WeakSet:Set,vt=null;function SI(e,t){if(e=e.containerInfo,Kf=ji,e=wy(e),gm(e)){if("selectionStart"in e)var a={start:e.selectionStart,end:e.selectionEnd};else e:{a=(a=e.ownerDocument)&&a.defaultView||window;var o=a.getSelection&&a.getSelection();if(o&&o.rangeCount!==0){a=o.anchorNode;var r=o.anchorOffset,l=o.focusNode;o=o.focusOffset;try{a.nodeType,l.nodeType}catch{a=null;break e}var n=0,s=-1,u=-1,i=0,d=0,f=e,p=null;t:for(;;){for(var g;f!==a||r!==0&&f.nodeType!==3||(s=n+r),f!==l||o!==0&&f.nodeType!==3||(u=n+o),f.nodeType===3&&(n+=f.nodeValue.length),(g=f.firstChild)!==null;)p=f,f=g;for(;;){if(f===e)break t;if(p===a&&++i===r&&(s=n),p===l&&++d===o&&(u=n),(g=f.nextSibling)!==null)break;f=p,p=f.parentNode}f=g}a=s===-1||u===-1?null:{start:s,end:u}}else a=null}a=a||{start:0,end:0}}else a=null;for(Zf={focusedElem:e,selectionRange:a},ji=!1,vt=t;vt!==null;)if(t=vt,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,vt=e;else for(;vt!==null;){switch(t=vt,l=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(a=0;a<e.length;a++)r=e[a],r.ref.impl=r.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&l!==null){e=void 0,a=t,r=l.memoizedProps,l=l.memoizedState,o=a.stateNode;try{var L=_r(a.type,r);e=o.getSnapshotBeforeUpdate(L,l),o.__reactInternalSnapshotBeforeUpdate=e}catch(y){Re(a,a.return,y)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,a=e.nodeType,a===9)$f(e);else if(a===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":$f(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(R(163))}if(e=t.sibling,e!==null){e.return=t.return,vt=e;break}vt=t.return}}function _v(e,t,a){var o=a.flags;switch(a.tag){case 0:case 11:case 15:io(e,a),o&4&&Bs(5,a);break;case 1:if(io(e,a),o&4)if(e=a.stateNode,t===null)try{e.componentDidMount()}catch(n){Re(a,a.return,n)}else{var r=_r(a.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(r,t,e.__reactInternalSnapshotBeforeUpdate)}catch(n){Re(a,a.return,n)}}o&64&&Pv(a),o&512&&ss(a,a.return);break;case 3:if(io(e,a),o&64&&(e=a.updateQueue,e!==null)){if(t=null,a.child!==null)switch(a.child.tag){case 27:case 5:t=a.child.stateNode;break;case 1:t=a.child.stateNode}try{Vy(e,t)}catch(n){Re(a,a.return,n)}}break;case 27:t===null&&o&4&&zv(a);case 26:case 5:io(e,a),t===null&&o&4&&Uv(a),o&512&&ss(a,a.return);break;case 12:io(e,a);break;case 31:io(e,a),o&4&&Gv(e,a);break;case 13:io(e,a),o&4&&Vv(e,a),o&64&&(e=a.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(a=DI.bind(null,a),YI(e,a))));break;case 22:if(o=a.memoizedState!==null||mo,!o){t=t!==null&&t.memoizedState!==null||rt,r=mo;var l=rt;mo=o,(rt=t)&&!l?co(e,a,(a.subtreeFlags&8772)!==0):io(e,a),mo=r,rt=l}break;case 30:break;default:io(e,a)}}function Hv(e){var t=e.alternate;t!==null&&(e.alternate=null,Hv(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&cm(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var Ve=null,Yt=!1;function uo(e,t,a){for(a=a.child;a!==null;)Fv(e,t,a),a=a.sibling}function Fv(e,t,a){if(ca&&typeof ca.onCommitFiberUnmount=="function")try{ca.onCommitFiberUnmount(Rs,a)}catch{}switch(a.tag){case 26:rt||Ya(a,t),uo(e,t,a),a.memoizedState?a.memoizedState.count--:a.stateNode&&(a=a.stateNode,a.parentNode.removeChild(a));break;case 27:rt||Ya(a,t);var o=Ve,r=Yt;rr(a.type)&&(Ve=a.stateNode,Yt=!1),uo(e,t,a),ds(a.stateNode),Ve=o,Yt=r;break;case 5:rt||Ya(a,t);case 6:if(o=Ve,r=Yt,Ve=null,uo(e,t,a),Ve=o,Yt=r,Ve!==null)if(Yt)try{(Ve.nodeType===9?Ve.body:Ve.nodeName==="HTML"?Ve.ownerDocument.body:Ve).removeChild(a.stateNode)}catch(l){Re(a,t,l)}else try{Ve.removeChild(a.stateNode)}catch(l){Re(a,t,l)}break;case 18:Ve!==null&&(Yt?(e=Ve,Ok(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,a.stateNode),en(e)):Ok(Ve,a.stateNode));break;case 4:o=Ve,r=Yt,Ve=a.stateNode.containerInfo,Yt=!0,uo(e,t,a),Ve=o,Yt=r;break;case 0:case 11:case 14:case 15:tr(2,a,t),rt||tr(4,a,t),uo(e,t,a);break;case 1:rt||(Ya(a,t),o=a.stateNode,typeof o.componentWillUnmount=="function"&&Nv(a,t,o)),uo(e,t,a);break;case 21:uo(e,t,a);break;case 22:rt=(o=rt)||a.memoizedState!==null,uo(e,t,a),rt=o;break;default:uo(e,t,a)}}function Gv(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{en(e)}catch(a){Re(t,t.return,a)}}}function Vv(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{en(e)}catch(a){Re(t,t.return,a)}}function LI(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new yk),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new yk),t;default:throw Error(R(435,e.tag))}}function Zu(e,t){var a=LI(e);t.forEach(function(o){if(!a.has(o)){a.add(o);var r=MI.bind(null,e,o);o.then(r,r)}})}function Qt(e,t){var a=t.deletions;if(a!==null)for(var o=0;o<a.length;o++){var r=a[o],l=e,n=t,s=n;e:for(;s!==null;){switch(s.tag){case 27:if(rr(s.type)){Ve=s.stateNode,Yt=!1;break e}break;case 5:Ve=s.stateNode,Yt=!1;break e;case 3:case 4:Ve=s.stateNode.containerInfo,Yt=!0;break e}s=s.return}if(Ve===null)throw Error(R(160));Fv(l,n,r),Ve=null,Yt=!1,l=r.alternate,l!==null&&(l.return=null),r.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)jv(t,e),t=t.sibling}var Ua=null;function jv(e,t){var a=e.alternate,o=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:Qt(t,e),Wt(e),o&4&&(tr(3,e,e.return),Bs(3,e),tr(5,e,e.return));break;case 1:Qt(t,e),Wt(e),o&512&&(rt||a===null||Ya(a,a.return)),o&64&&mo&&(e=e.updateQueue,e!==null&&(o=e.callbacks,o!==null&&(a=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=a===null?o:a.concat(o))));break;case 26:var r=Ua;if(Qt(t,e),Wt(e),o&512&&(rt||a===null||Ya(a,a.return)),o&4){var l=a!==null?a.memoizedState:null;if(o=e.memoizedState,a===null)if(o===null)if(e.stateNode===null){e:{o=e.type,a=e.memoizedProps,r=r.ownerDocument||r;t:switch(o){case"title":l=r.getElementsByTagName("title")[0],(!l||l[Es]||l[wt]||l.namespaceURI==="http://www.w3.org/2000/svg"||l.hasAttribute("itemprop"))&&(l=r.createElement(o),r.head.insertBefore(l,r.querySelector("head > title"))),Tt(l,o,a),l[wt]=e,bt(l),o=l;break e;case"link":var n=_k("link","href",r).get(o+(a.href||""));if(n){for(var s=0;s<n.length;s++)if(l=n[s],l.getAttribute("href")===(a.href==null||a.href===""?null:a.href)&&l.getAttribute("rel")===(a.rel==null?null:a.rel)&&l.getAttribute("title")===(a.title==null?null:a.title)&&l.getAttribute("crossorigin")===(a.crossOrigin==null?null:a.crossOrigin)){n.splice(s,1);break t}}l=r.createElement(o),Tt(l,o,a),r.head.appendChild(l);break;case"meta":if(n=_k("meta","content",r).get(o+(a.content||""))){for(s=0;s<n.length;s++)if(l=n[s],l.getAttribute("content")===(a.content==null?null:""+a.content)&&l.getAttribute("name")===(a.name==null?null:a.name)&&l.getAttribute("property")===(a.property==null?null:a.property)&&l.getAttribute("http-equiv")===(a.httpEquiv==null?null:a.httpEquiv)&&l.getAttribute("charset")===(a.charSet==null?null:a.charSet)){n.splice(s,1);break t}}l=r.createElement(o),Tt(l,o,a),r.head.appendChild(l);break;default:throw Error(R(468,o))}l[wt]=e,bt(l),o=l}e.stateNode=o}else Hk(r,e.type,e.stateNode);else e.stateNode=zk(r,o,e.memoizedProps);else l!==o?(l===null?a.stateNode!==null&&(a=a.stateNode,a.parentNode.removeChild(a)):l.count--,o===null?Hk(r,e.type,e.stateNode):zk(r,o,e.memoizedProps)):o===null&&e.stateNode!==null&&$d(e,e.memoizedProps,a.memoizedProps)}break;case 27:Qt(t,e),Wt(e),o&512&&(rt||a===null||Ya(a,a.return)),a!==null&&o&4&&$d(e,e.memoizedProps,a.memoizedProps);break;case 5:if(Qt(t,e),Wt(e),o&512&&(rt||a===null||Ya(a,a.return)),e.flags&32){r=e.stateNode;try{Xl(r,"")}catch(L){Re(e,e.return,L)}}o&4&&e.stateNode!=null&&(r=e.memoizedProps,$d(e,r,a!==null?a.memoizedProps:r)),o&1024&&(tf=!0);break;case 6:if(Qt(t,e),Wt(e),o&4){if(e.stateNode===null)throw Error(R(162));o=e.memoizedProps,a=e.stateNode;try{a.nodeValue=o}catch(L){Re(e,e.return,L)}}break;case 3:if(hi=null,r=Ua,Ua=Fi(t.containerInfo),Qt(t,e),Ua=r,Wt(e),o&4&&a!==null&&a.memoizedState.isDehydrated)try{en(t.containerInfo)}catch(L){Re(e,e.return,L)}tf&&(tf=!1,Xv(e));break;case 4:o=Ua,Ua=Fi(e.stateNode.containerInfo),Qt(t,e),Wt(e),Ua=o;break;case 12:Qt(t,e),Wt(e);break;case 31:Qt(t,e),Wt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Zu(e,o)));break;case 13:Qt(t,e),Wt(e),e.child.flags&8192&&e.memoizedState!==null!=(a!==null&&a.memoizedState!==null)&&(rc=ia()),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Zu(e,o)));break;case 22:r=e.memoizedState!==null;var u=a!==null&&a.memoizedState!==null,i=mo,d=rt;if(mo=i||r,rt=d||u,Qt(t,e),rt=d,mo=i,Wt(e),o&8192)e:for(t=e.stateNode,t._visibility=r?t._visibility&-2:t._visibility|1,r&&(a===null||u||mo||rt||Er(e)),a=null,t=e;;){if(t.tag===5||t.tag===26){if(a===null){u=a=t;try{if(l=u.stateNode,r)n=l.style,typeof n.setProperty=="function"?n.setProperty("display","none","important"):n.display="none";else{s=u.stateNode;var f=u.memoizedProps.style,p=f!=null&&f.hasOwnProperty("display")?f.display:null;s.style.display=p==null||typeof p=="boolean"?"":(""+p).trim()}}catch(L){Re(u,u.return,L)}}}else if(t.tag===6){if(a===null){u=t;try{u.stateNode.nodeValue=r?"":u.memoizedProps}catch(L){Re(u,u.return,L)}}}else if(t.tag===18){if(a===null){u=t;try{var g=u.stateNode;r?Bk(g,!0):Bk(u.stateNode,!1)}catch(L){Re(u,u.return,L)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;a===t&&(a=null),t=t.return}a===t&&(a=null),t.sibling.return=t.return,t=t.sibling}o&4&&(o=e.updateQueue,o!==null&&(a=o.retryQueue,a!==null&&(o.retryQueue=null,Zu(e,a))));break;case 19:Qt(t,e),Wt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Zu(e,o)));break;case 30:break;case 21:break;default:Qt(t,e),Wt(e)}}function Wt(e){var t=e.flags;if(t&2){try{for(var a,o=e.return;o!==null;){if(qv(o)){a=o;break}o=o.return}if(a==null)throw Error(R(160));switch(a.tag){case 27:var r=a.stateNode,l=ef(e);Bi(e,l,r);break;case 5:var n=a.stateNode;a.flags&32&&(Xl(n,""),a.flags&=-33);var s=ef(e);Bi(e,s,n);break;case 3:case 4:var u=a.stateNode.containerInfo,i=ef(e);Gf(e,i,u);break;default:throw Error(R(161))}}catch(d){Re(e,e.return,d)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Xv(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Xv(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function io(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)_v(e,t.alternate,t),t=t.sibling}function Er(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:tr(4,t,t.return),Er(t);break;case 1:Ya(t,t.return);var a=t.stateNode;typeof a.componentWillUnmount=="function"&&Nv(t,t.return,a),Er(t);break;case 27:ds(t.stateNode);case 26:case 5:Ya(t,t.return),Er(t);break;case 22:t.memoizedState===null&&Er(t);break;case 30:Er(t);break;default:Er(t)}e=e.sibling}}function co(e,t,a){for(a=a&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var o=t.alternate,r=e,l=t,n=l.flags;switch(l.tag){case 0:case 11:case 15:co(r,l,a),Bs(4,l);break;case 1:if(co(r,l,a),o=l,r=o.stateNode,typeof r.componentDidMount=="function")try{r.componentDidMount()}catch(i){Re(o,o.return,i)}if(o=l,r=o.updateQueue,r!==null){var s=o.stateNode;try{var u=r.shared.hiddenCallbacks;if(u!==null)for(r.shared.hiddenCallbacks=null,r=0;r<u.length;r++)Gy(u[r],s)}catch(i){Re(o,o.return,i)}}a&&n&64&&Pv(l),ss(l,l.return);break;case 27:zv(l);case 26:case 5:co(r,l,a),a&&o===null&&n&4&&Uv(l),ss(l,l.return);break;case 12:co(r,l,a);break;case 31:co(r,l,a),a&&n&4&&Gv(r,l);break;case 13:co(r,l,a),a&&n&4&&Vv(r,l);break;case 22:l.memoizedState===null&&co(r,l,a),ss(l,l.return);break;case 30:break;default:co(r,l,a)}t=t.sibling}}function Fm(e,t){var a=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==a&&(e!=null&&e.refCount++,a!=null&&Ms(a))}function Gm(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ms(e))}function Na(e,t,a,o){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Qv(e,t,a,o),t=t.sibling}function Qv(e,t,a,o){var r=t.flags;switch(t.tag){case 0:case 11:case 15:Na(e,t,a,o),r&2048&&Bs(9,t);break;case 1:Na(e,t,a,o);break;case 3:Na(e,t,a,o),r&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ms(e)));break;case 12:if(r&2048){Na(e,t,a,o),e=t.stateNode;try{var l=t.memoizedProps,n=l.id,s=l.onPostCommit;typeof s=="function"&&s(n,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(u){Re(t,t.return,u)}}else Na(e,t,a,o);break;case 31:Na(e,t,a,o);break;case 13:Na(e,t,a,o);break;case 23:break;case 22:l=t.stateNode,n=t.alternate,t.memoizedState!==null?l._visibility&2?Na(e,t,a,o):us(e,t):l._visibility&2?Na(e,t,a,o):(l._visibility|=2,Ll(e,t,a,o,(t.subtreeFlags&10256)!==0||!1)),r&2048&&Fm(n,t);break;case 24:Na(e,t,a,o),r&2048&&Gm(t.alternate,t);break;default:Na(e,t,a,o)}}function Ll(e,t,a,o,r){for(r=r&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var l=e,n=t,s=a,u=o,i=n.flags;switch(n.tag){case 0:case 11:case 15:Ll(l,n,s,u,r),Bs(8,n);break;case 23:break;case 22:var d=n.stateNode;n.memoizedState!==null?d._visibility&2?Ll(l,n,s,u,r):us(l,n):(d._visibility|=2,Ll(l,n,s,u,r)),r&&i&2048&&Fm(n.alternate,n);break;case 24:Ll(l,n,s,u,r),r&&i&2048&&Gm(n.alternate,n);break;default:Ll(l,n,s,u,r)}t=t.sibling}}function us(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var a=e,o=t,r=o.flags;switch(o.tag){case 22:us(a,o),r&2048&&Fm(o.alternate,o);break;case 24:us(a,o),r&2048&&Gm(o.alternate,o);break;default:us(a,o)}t=t.sibling}}var Jn=8192;function Sl(e,t,a){if(e.subtreeFlags&Jn)for(e=e.child;e!==null;)Wv(e,t,a),e=e.sibling}function Wv(e,t,a){switch(e.tag){case 26:Sl(e,t,a),e.flags&Jn&&e.memoizedState!==null&&sw(a,Ua,e.memoizedState,e.memoizedProps);break;case 5:Sl(e,t,a);break;case 3:case 4:var o=Ua;Ua=Fi(e.stateNode.containerInfo),Sl(e,t,a),Ua=o;break;case 22:e.memoizedState===null&&(o=e.alternate,o!==null&&o.memoizedState!==null?(o=Jn,Jn=16777216,Sl(e,t,a),Jn=o):Sl(e,t,a));break;default:Sl(e,t,a)}}function Yv(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function jn(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];vt=o,Zv(o,e)}Yv(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)Kv(e),e=e.sibling}function Kv(e){switch(e.tag){case 0:case 11:case 15:jn(e),e.flags&2048&&tr(9,e,e.return);break;case 3:jn(e);break;case 12:jn(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,mi(e)):jn(e);break;default:jn(e)}}function mi(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];vt=o,Zv(o,e)}Yv(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:tr(8,t,t.return),mi(t);break;case 22:a=t.stateNode,a._visibility&2&&(a._visibility&=-3,mi(t));break;default:mi(t)}e=e.sibling}}function Zv(e,t){for(;vt!==null;){var a=vt;switch(a.tag){case 0:case 11:case 15:tr(8,a,t);break;case 23:case 22:if(a.memoizedState!==null&&a.memoizedState.cachePool!==null){var o=a.memoizedState.cachePool.pool;o!=null&&o.refCount++}break;case 24:Ms(a.memoizedState.cache)}if(o=a.child,o!==null)o.return=a,vt=o;else e:for(a=e;vt!==null;){o=vt;var r=o.sibling,l=o.return;if(Hv(o),o===a){vt=null;break e}if(r!==null){r.return=l,vt=r;break e}vt=l}}}var CI={getCacheForType:function(e){var t=At(lt),a=t.data.get(e);return a===void 0&&(a=e(),t.data.set(e,a)),a},cacheSignal:function(){return At(lt).controller.signal}},II=typeof WeakMap=="function"?WeakMap:Map,ve=0,Oe=null,ie=null,fe=0,we=0,la=null,Ho=!1,ln=!1,Vm=!1,Co=0,Ke=0,ar=0,Pr=0,jm=0,ua=0,Kl=0,is=null,Kt=null,Vf=!1,rc=0,Jv=0,Pi=1/0,Ni=null,Wo=null,dt=0,Yo=null,Zl=null,vo=0,jf=0,Xf=null,$v=null,cs=0,Qf=null;function fa(){return(ve&2)!==0&&fe!==0?fe&-fe:W.T!==null?Qm():uy()}function eb(){if(ua===0)if((fe&536870912)===0||me){var e=Hu;Hu<<=1,(Hu&3932160)===0&&(Hu=262144),ua=e}else ua=536870912;return e=pa.current,e!==null&&(e.flags|=32),ua}function Zt(e,t,a){(e===Oe&&(we===2||we===9)||e.cancelPendingCommit!==null)&&(Jl(e,0),Fo(e,fe,ua,!1)),Ts(e,a),((ve&2)===0||e!==Oe)&&(e===Oe&&((ve&2)===0&&(Pr|=a),Ke===4&&Fo(e,fe,ua,!1)),Ja(e))}function tb(e,t,a){if((ve&6)!==0)throw Error(R(327));var o=!a&&(t&127)===0&&(t&e.expiredLanes)===0||As(e,t),r=o?AI(e,t):af(e,t,!0),l=o;do{if(r===0){ln&&!o&&Fo(e,t,0,!1);break}else{if(a=e.current.alternate,l&&!wI(a)){r=af(e,t,!1),l=!1;continue}if(r===2){if(l=t,e.errorRecoveryDisabledLanes&l)var n=0;else n=e.pendingLanes&-536870913,n=n!==0?n:n&536870912?536870912:0;if(n!==0){t=n;e:{var s=e;r=is;var u=s.current.memoizedState.isDehydrated;if(u&&(Jl(s,n).flags|=256),n=af(s,n,!1),n!==2){if(Vm&&!u){s.errorRecoveryDisabledLanes|=l,Pr|=l,r=4;break e}l=Kt,Kt=r,l!==null&&(Kt===null?Kt=l:Kt.push.apply(Kt,l))}r=n}if(l=!1,r!==2)continue}}if(r===1){Jl(e,0),Fo(e,t,0,!0);break}e:{switch(o=e,l=r,l){case 0:case 1:throw Error(R(345));case 4:if((t&4194048)!==t)break;case 6:Fo(o,t,ua,!Ho);break e;case 2:Kt=null;break;case 3:case 5:break;default:throw Error(R(329))}if((t&62914560)===t&&(r=rc+300-ia(),10<r)){if(Fo(o,t,ua,!Ho),Qi(o,0,!0)!==0)break e;vo=t,o.timeoutHandle=xb(vk.bind(null,o,a,Kt,Ni,Vf,t,ua,Pr,Kl,Ho,l,"Throttled",-0,0),r);break e}vk(o,a,Kt,Ni,Vf,t,ua,Pr,Kl,Ho,l,null,-0,0)}}break}while(!0);Ja(e)}function vk(e,t,a,o,r,l,n,s,u,i,d,f,p,g){if(e.timeoutHandle=-1,f=t.subtreeFlags,f&8192||(f&16785408)===16785408){f={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:ho},Wv(t,l,f);var L=(l&62914560)===l?rc-ia():(l&4194048)===l?Jv-ia():0;if(L=uw(f,L),L!==null){vo=l,e.cancelPendingCommit=L(xk.bind(null,e,t,l,a,o,r,n,s,u,d,f,null,p,g)),Fo(e,l,n,!i);return}}xk(e,t,l,a,o,r,n,s,u)}function wI(e){for(var t=e;;){var a=t.tag;if((a===0||a===11||a===15)&&t.flags&16384&&(a=t.updateQueue,a!==null&&(a=a.stores,a!==null)))for(var o=0;o<a.length;o++){var r=a[o],l=r.getSnapshot;r=r.value;try{if(!ma(l(),r))return!1}catch{return!1}}if(a=t.child,t.subtreeFlags&16384&&a!==null)a.return=t,t=a;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function Fo(e,t,a,o){t&=~jm,t&=~Pr,e.suspendedLanes|=t,e.pingedLanes&=~t,o&&(e.warmLanes|=t),o=e.expirationTimes;for(var r=t;0<r;){var l=31-da(r),n=1<<l;o[l]=-1,r&=~n}a!==0&&ly(e,a,t)}function lc(){return(ve&6)===0?(Ps(0,!1),!1):!0}function Xm(){if(ie!==null){if(we===0)var e=ie.return;else e=ie,go=jr=null,Dm(e),Hl=null,ys=0,e=ie;for(;e!==null;)Bv(e.alternate,e),e=e.return;ie=null}}function Jl(e,t){var a=e.timeoutHandle;a!==-1&&(e.timeoutHandle=-1,VI(a)),a=e.cancelPendingCommit,a!==null&&(e.cancelPendingCommit=null,a()),vo=0,Xm(),Oe=e,ie=a=ko(e.current,null),fe=t,we=0,la=null,Ho=!1,ln=As(e,t),Vm=!1,Kl=ua=jm=Pr=ar=Ke=0,Kt=is=null,Vf=!1,(t&8)!==0&&(t|=t&32);var o=e.entangledLanes;if(o!==0)for(e=e.entanglements,o&=t;0<o;){var r=31-da(o),l=1<<r;t|=e[r],o&=~l}return Co=t,Zi(),a}function ab(e,t){te=null,W.H=bs,t===rn||t===$i?(t=Zg(),we=3):t===Cm?(t=Zg(),we=4):we=t===_m?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,la=t,ie===null&&(Ke=1,Mi(e,La(t,e.current)))}function ob(){var e=pa.current;return e===null?!0:(fe&4194048)===fe?Ia===null:(fe&62914560)===fe||(fe&536870912)!==0?e===Ia:!1}function rb(){var e=W.H;return W.H=bs,e===null?bs:e}function lb(){var e=W.A;return W.A=CI,e}function Ui(){Ke=4,Ho||(fe&4194048)!==fe&&pa.current!==null||(ln=!0),(ar&134217727)===0&&(Pr&134217727)===0||Oe===null||Fo(Oe,fe,ua,!1)}function af(e,t,a){var o=ve;ve|=2;var r=rb(),l=lb();(Oe!==e||fe!==t)&&(Ni=null,Jl(e,t)),t=!1;var n=Ke;e:do try{if(we!==0&&ie!==null){var s=ie,u=la;switch(we){case 8:Xm(),n=6;break e;case 3:case 2:case 9:case 6:pa.current===null&&(t=!0);var i=we;if(we=0,la=null,Nl(e,s,u,i),a&&ln){n=0;break e}break;default:i=we,we=0,la=null,Nl(e,s,u,i)}}RI(),n=Ke;break}catch(d){ab(e,d)}while(!0);return t&&e.shellSuspendCounter++,go=jr=null,ve=o,W.H=r,W.A=l,ie===null&&(Oe=null,fe=0,Zi()),n}function RI(){for(;ie!==null;)nb(ie)}function AI(e,t){var a=ve;ve|=2;var o=rb(),r=lb();Oe!==e||fe!==t?(Ni=null,Pi=ia()+500,Jl(e,t)):ln=As(e,t);e:do try{if(we!==0&&ie!==null){t=ie;var l=la;t:switch(we){case 1:we=0,la=null,Nl(e,t,l,1);break;case 2:case 9:if(Kg(l)){we=0,la=null,bk(t);break}t=function(){we!==2&&we!==9||Oe!==e||(we=7),Ja(e)},l.then(t,t);break e;case 3:we=7;break e;case 4:we=5;break e;case 7:Kg(l)?(we=0,la=null,bk(t)):(we=0,la=null,Nl(e,t,l,7));break;case 5:var n=null;switch(ie.tag){case 26:n=ie.memoizedState;case 5:case 27:var s=ie;if(n?wb(n):s.stateNode.complete){we=0,la=null;var u=s.sibling;if(u!==null)ie=u;else{var i=s.return;i!==null?(ie=i,nc(i)):ie=null}break t}}we=0,la=null,Nl(e,t,l,5);break;case 6:we=0,la=null,Nl(e,t,l,6);break;case 8:Xm(),Ke=6;break e;default:throw Error(R(462))}}TI();break}catch(d){ab(e,d)}while(!0);return go=jr=null,W.H=o,W.A=r,ve=a,ie!==null?0:(Oe=null,fe=0,Zi(),Ke)}function TI(){for(;ie!==null&&!JL();)nb(ie)}function nb(e){var t=Ov(e.alternate,e,Co);e.memoizedProps=e.pendingProps,t===null?nc(e):ie=t}function bk(e){var t=e,a=t.alternate;switch(t.tag){case 15:case 0:t=mk(a,t,t.pendingProps,t.type,void 0,fe);break;case 11:t=mk(a,t,t.pendingProps,t.type.render,t.ref,fe);break;case 5:Dm(t);default:Bv(a,t),t=ie=By(t,Co),t=Ov(a,t,Co)}e.memoizedProps=e.pendingProps,t===null?nc(e):ie=t}function Nl(e,t,a,o){go=jr=null,Dm(t),Hl=null,ys=0;var r=t.return;try{if(kI(e,r,t,a,fe)){Ke=1,Mi(e,La(a,e.current)),ie=null;return}}catch(l){if(r!==null)throw ie=r,l;Ke=1,Mi(e,La(a,e.current)),ie=null;return}t.flags&32768?(me||o===1?e=!0:ln||(fe&536870912)!==0?e=!1:(Ho=e=!0,(o===2||o===9||o===3||o===6)&&(o=pa.current,o!==null&&o.tag===13&&(o.flags|=16384))),sb(t,e)):nc(t)}function nc(e){var t=e;do{if((t.flags&32768)!==0){sb(t,Ho);return}e=t.return;var a=bI(t.alternate,t,Co);if(a!==null){ie=a;return}if(t=t.sibling,t!==null){ie=t;return}ie=t=e}while(t!==null);Ke===0&&(Ke=5)}function sb(e,t){do{var a=xI(e.alternate,e);if(a!==null){a.flags&=32767,ie=a;return}if(a=e.return,a!==null&&(a.flags|=32768,a.subtreeFlags=0,a.deletions=null),!t&&(e=e.sibling,e!==null)){ie=e;return}ie=e=a}while(e!==null);Ke=6,ie=null}function xk(e,t,a,o,r,l,n,s,u){e.cancelPendingCommit=null;do sc();while(dt!==0);if((ve&6)!==0)throw Error(R(327));if(t!==null){if(t===e.current)throw Error(R(177));if(l=t.lanes|t.childLanes,l|=km,uC(e,a,l,n,s,u),e===Oe&&(ie=Oe=null,fe=0),Zl=t,Yo=e,vo=a,jf=l,Xf=r,$v=o,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,OI(xi,function(){return fb(),null})):(e.callbackNode=null,e.callbackPriority=0),o=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||o){o=W.T,W.T=null,r=be.p,be.p=2,n=ve,ve|=4;try{SI(e,t,a)}finally{ve=n,be.p=r,W.T=o}}dt=1,ub(),ib(),cb()}}function ub(){if(dt===1){dt=0;var e=Yo,t=Zl,a=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||a){a=W.T,W.T=null;var o=be.p;be.p=2;var r=ve;ve|=4;try{jv(t,e);var l=Zf,n=wy(e.containerInfo),s=l.focusedElem,u=l.selectionRange;if(n!==s&&s&&s.ownerDocument&&Iy(s.ownerDocument.documentElement,s)){if(u!==null&&gm(s)){var i=u.start,d=u.end;if(d===void 0&&(d=i),"selectionStart"in s)s.selectionStart=i,s.selectionEnd=Math.min(d,s.value.length);else{var f=s.ownerDocument||document,p=f&&f.defaultView||window;if(p.getSelection){var g=p.getSelection(),L=s.textContent.length,y=Math.min(u.start,L),S=u.end===void 0?y:Math.min(u.end,L);!g.extend&&y>S&&(n=S,S=y,y=n);var c=Gg(s,y),m=Gg(s,S);if(c&&m&&(g.rangeCount!==1||g.anchorNode!==c.node||g.anchorOffset!==c.offset||g.focusNode!==m.node||g.focusOffset!==m.offset)){var h=f.createRange();h.setStart(c.node,c.offset),g.removeAllRanges(),y>S?(g.addRange(h),g.extend(m.node,m.offset)):(h.setEnd(m.node,m.offset),g.addRange(h))}}}}for(f=[],g=s;g=g.parentNode;)g.nodeType===1&&f.push({element:g,left:g.scrollLeft,top:g.scrollTop});for(typeof s.focus=="function"&&s.focus(),s=0;s<f.length;s++){var b=f[s];b.element.scrollLeft=b.left,b.element.scrollTop=b.top}}ji=!!Kf,Zf=Kf=null}finally{ve=r,be.p=o,W.T=a}}e.current=t,dt=2}}function ib(){if(dt===2){dt=0;var e=Yo,t=Zl,a=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||a){a=W.T,W.T=null;var o=be.p;be.p=2;var r=ve;ve|=4;try{_v(e,t.alternate,t)}finally{ve=r,be.p=o,W.T=a}}dt=3}}function cb(){if(dt===4||dt===3){dt=0,$L();var e=Yo,t=Zl,a=vo,o=$v;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?dt=5:(dt=0,Zl=Yo=null,db(e,e.pendingLanes));var r=e.pendingLanes;if(r===0&&(Wo=null),im(a),t=t.stateNode,ca&&typeof ca.onCommitFiberRoot=="function")try{ca.onCommitFiberRoot(Rs,t,void 0,(t.current.flags&128)===128)}catch{}if(o!==null){t=W.T,r=be.p,be.p=2,W.T=null;try{for(var l=e.onRecoverableError,n=0;n<o.length;n++){var s=o[n];l(s.value,{componentStack:s.stack})}}finally{W.T=t,be.p=r}}(vo&3)!==0&&sc(),Ja(e),r=e.pendingLanes,(a&261930)!==0&&(r&42)!==0?e===Qf?cs++:(cs=0,Qf=e):cs=0,Ps(0,!1)}}function db(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,Ms(t)))}function sc(){return ub(),ib(),cb(),fb()}function fb(){if(dt!==5)return!1;var e=Yo,t=jf;jf=0;var a=im(vo),o=W.T,r=be.p;try{be.p=32>a?32:a,W.T=null,a=Xf,Xf=null;var l=Yo,n=vo;if(dt=0,Zl=Yo=null,vo=0,(ve&6)!==0)throw Error(R(331));var s=ve;if(ve|=4,Kv(l.current),Qv(l,l.current,n,a),ve=s,Ps(0,!1),ca&&typeof ca.onPostCommitFiberRoot=="function")try{ca.onPostCommitFiberRoot(Rs,l)}catch{}return!0}finally{be.p=r,W.T=o,db(e,t)}}function Sk(e,t,a){t=La(a,t),t=_f(e.stateNode,t,2),e=Qo(e,t,2),e!==null&&(Ts(e,2),Ja(e))}function Re(e,t,a){if(e.tag===3)Sk(e,e,a);else for(;t!==null;){if(t.tag===3){Sk(t,e,a);break}else if(t.tag===1){var o=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof o.componentDidCatch=="function"&&(Wo===null||!Wo.has(o))){e=La(a,e),a=Rv(2),o=Qo(t,a,2),o!==null&&(Av(a,o,t,e),Ts(o,2),Ja(o));break}}t=t.return}}function of(e,t,a){var o=e.pingCache;if(o===null){o=e.pingCache=new II;var r=new Set;o.set(t,r)}else r=o.get(t),r===void 0&&(r=new Set,o.set(t,r));r.has(a)||(Vm=!0,r.add(a),e=EI.bind(null,e,t,a),t.then(e,e))}function EI(e,t,a){var o=e.pingCache;o!==null&&o.delete(t),e.pingedLanes|=e.suspendedLanes&a,e.warmLanes&=~a,Oe===e&&(fe&a)===a&&(Ke===4||Ke===3&&(fe&62914560)===fe&&300>ia()-rc?(ve&2)===0&&Jl(e,0):jm|=a,Kl===fe&&(Kl=0)),Ja(e)}function mb(e,t){t===0&&(t=ry()),e=Vr(e,t),e!==null&&(Ts(e,t),Ja(e))}function DI(e){var t=e.memoizedState,a=0;t!==null&&(a=t.retryLane),mb(e,a)}function MI(e,t){var a=0;switch(e.tag){case 31:case 13:var o=e.stateNode,r=e.memoizedState;r!==null&&(a=r.retryLane);break;case 19:o=e.stateNode;break;case 22:o=e.stateNode._retryCache;break;default:throw Error(R(314))}o!==null&&o.delete(t),mb(e,a)}function OI(e,t){return sm(e,t)}var qi=null,Cl=null,Wf=!1,zi=!1,rf=!1,Go=0;function Ja(e){e!==Cl&&e.next===null&&(Cl===null?qi=Cl=e:Cl=Cl.next=e),zi=!0,Wf||(Wf=!0,PI())}function Ps(e,t){if(!rf&&zi){rf=!0;do for(var a=!1,o=qi;o!==null;){if(!t)if(e!==0){var r=o.pendingLanes;if(r===0)var l=0;else{var n=o.suspendedLanes,s=o.pingedLanes;l=(1<<31-da(42|e)+1)-1,l&=r&~(n&~s),l=l&201326741?l&201326741|1:l?l|2:0}l!==0&&(a=!0,Lk(o,l))}else l=fe,l=Qi(o,o===Oe?l:0,o.cancelPendingCommit!==null||o.timeoutHandle!==-1),(l&3)===0||As(o,l)||(a=!0,Lk(o,l));o=o.next}while(a);rf=!1}}function BI(){pb()}function pb(){zi=Wf=!1;var e=0;Go!==0&&GI()&&(e=Go);for(var t=ia(),a=null,o=qi;o!==null;){var r=o.next,l=hb(o,t);l===0?(o.next=null,a===null?qi=r:a.next=r,r===null&&(Cl=a)):(a=o,(e!==0||(l&3)!==0)&&(zi=!0)),o=r}dt!==0&&dt!==5||Ps(e,!1),Go!==0&&(Go=0)}function hb(e,t){for(var a=e.suspendedLanes,o=e.pingedLanes,r=e.expirationTimes,l=e.pendingLanes&-62914561;0<l;){var n=31-da(l),s=1<<n,u=r[n];u===-1?((s&a)===0||(s&o)!==0)&&(r[n]=sC(s,t)):u<=t&&(e.expiredLanes|=s),l&=~s}if(t=Oe,a=fe,a=Qi(e,e===t?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o=e.callbackNode,a===0||e===t&&(we===2||we===9)||e.cancelPendingCommit!==null)return o!==null&&o!==null&&Od(o),e.callbackNode=null,e.callbackPriority=0;if((a&3)===0||As(e,a)){if(t=a&-a,t===e.callbackPriority)return t;switch(o!==null&&Od(o),im(a)){case 2:case 8:a=ay;break;case 32:a=xi;break;case 268435456:a=oy;break;default:a=xi}return o=gb.bind(null,e),a=sm(a,o),e.callbackPriority=t,e.callbackNode=a,t}return o!==null&&o!==null&&Od(o),e.callbackPriority=2,e.callbackNode=null,2}function gb(e,t){if(dt!==0&&dt!==5)return e.callbackNode=null,e.callbackPriority=0,null;var a=e.callbackNode;if(sc()&&e.callbackNode!==a)return null;var o=fe;return o=Qi(e,e===Oe?o:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o===0?null:(tb(e,o,t),hb(e,ia()),e.callbackNode!=null&&e.callbackNode===a?gb.bind(null,e):null)}function Lk(e,t){if(sc())return null;tb(e,t,!0)}function PI(){jI(function(){(ve&6)!==0?sm(ty,BI):pb()})}function Qm(){if(Go===0){var e=Ql;e===0&&(e=_u,_u<<=1,(_u&261888)===0&&(_u=256)),Go=e}return Go}function Ck(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:ri(""+e)}function Ik(e,t){var a=t.ownerDocument.createElement("input");return a.name=t.name,a.value=t.value,e.id&&a.setAttribute("form",e.id),t.parentNode.insertBefore(a,t),e=new FormData(e),a.parentNode.removeChild(a),e}function NI(e,t,a,o,r){if(t==="submit"&&a&&a.stateNode===r){var l=Ck((r[Jt]||null).action),n=o.submitter;n&&(t=(t=n[Jt]||null)?Ck(t.formAction):n.getAttribute("formAction"),t!==null&&(l=t,n=null));var s=new Wi("action","action",null,o,r);e.push({event:s,listeners:[{instance:null,listener:function(){if(o.defaultPrevented){if(Go!==0){var u=n?Ik(r,n):new FormData(r);qf(a,{pending:!0,data:u,method:r.method,action:l},null,u)}}else typeof l=="function"&&(s.preventDefault(),u=n?Ik(r,n):new FormData(r),qf(a,{pending:!0,data:u,method:r.method,action:l},l,u))},currentTarget:r}]})}}for(Ju=0;Ju<wf.length;Ju++)$u=wf[Ju],wk=$u.toLowerCase(),Rk=$u[0].toUpperCase()+$u.slice(1),qa(wk,"on"+Rk);var $u,wk,Rk,Ju;qa(Ay,"onAnimationEnd");qa(Ty,"onAnimationIteration");qa(Ey,"onAnimationStart");qa("dblclick","onDoubleClick");qa("focusin","onFocus");qa("focusout","onBlur");qa(eI,"onTransitionRun");qa(tI,"onTransitionStart");qa(aI,"onTransitionCancel");qa(Dy,"onTransitionEnd");jl("onMouseEnter",["mouseout","mouseover"]);jl("onMouseLeave",["mouseout","mouseover"]);jl("onPointerEnter",["pointerout","pointerover"]);jl("onPointerLeave",["pointerout","pointerover"]);Hr("onChange","change click focusin focusout input keydown keyup selectionchange".split(" "));Hr("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" "));Hr("onBeforeInput",["compositionend","keypress","textInput","paste"]);Hr("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" "));Hr("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" "));Hr("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var xs="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),UI=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(xs));function kb(e,t){t=(t&4)!==0;for(var a=0;a<e.length;a++){var o=e[a],r=o.event;o=o.listeners;e:{var l=void 0;if(t)for(var n=o.length-1;0<=n;n--){var s=o[n],u=s.instance,i=s.currentTarget;if(s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(d){Li(d)}r.currentTarget=null,l=u}else for(n=0;n<o.length;n++){if(s=o[n],u=s.instance,i=s.currentTarget,s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(d){Li(d)}r.currentTarget=null,l=u}}}}function ue(e,t){var a=t[yf];a===void 0&&(a=t[yf]=new Set);var o=e+"__bubble";a.has(o)||(yb(t,e,2,!1),a.add(o))}function lf(e,t,a){var o=0;t&&(o|=4),yb(a,e,o,t)}var ei="_reactListening"+Math.random().toString(36).slice(2);function Wm(e){if(!e[ei]){e[ei]=!0,iy.forEach(function(a){a!=="selectionchange"&&(UI.has(a)||lf(a,!1,e),lf(a,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[ei]||(t[ei]=!0,lf("selectionchange",!1,t))}}function yb(e,t,a,o){switch(Db(t)){case 2:var r=dw;break;case 8:r=fw;break;default:r=Jm}a=r.bind(null,t,a,e),r=void 0,!Lf||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(r=!0),o?r!==void 0?e.addEventListener(t,a,{capture:!0,passive:r}):e.addEventListener(t,a,!0):r!==void 0?e.addEventListener(t,a,{passive:r}):e.addEventListener(t,a,!1)}function nf(e,t,a,o,r){var l=o;if((t&1)===0&&(t&2)===0&&o!==null)e:for(;;){if(o===null)return;var n=o.tag;if(n===3||n===4){var s=o.stateNode.containerInfo;if(s===r)break;if(n===4)for(n=o.return;n!==null;){var u=n.tag;if((u===3||u===4)&&n.stateNode.containerInfo===r)return;n=n.return}for(;s!==null;){if(n=Rl(s),n===null)return;if(u=n.tag,u===5||u===6||u===26||u===27){o=l=n;continue e}s=s.parentNode}}o=o.return}ky(function(){var i=l,d=fm(a),f=[];e:{var p=My.get(e);if(p!==void 0){var g=Wi,L=e;switch(e){case"keypress":if(ni(a)===0)break e;case"keydown":case"keyup":g=MC;break;case"focusin":L="focus",g=qd;break;case"focusout":L="blur",g=qd;break;case"beforeblur":case"afterblur":g=qd;break;case"click":if(a.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":g=Bg;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":g=bC;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":g=PC;break;case Ay:case Ty:case Ey:g=LC;break;case Dy:g=UC;break;case"scroll":case"scrollend":g=yC;break;case"wheel":g=zC;break;case"copy":case"cut":case"paste":g=IC;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":g=Ng;break;case"toggle":case"beforetoggle":g=HC}var y=(t&4)!==0,S=!y&&(e==="scroll"||e==="scrollend"),c=y?p!==null?p+"Capture":null:p;y=[];for(var m=i,h;m!==null;){var b=m;if(h=b.stateNode,b=b.tag,b!==5&&b!==26&&b!==27||h===null||c===null||(b=ms(m,c),b!=null&&y.push(Ss(m,b,h))),S)break;m=m.return}0<y.length&&(p=new g(p,L,null,a,d),f.push({event:p,listeners:y}))}}if((t&7)===0){e:{if(p=e==="mouseover"||e==="pointerover",g=e==="mouseout"||e==="pointerout",p&&a!==Sf&&(L=a.relatedTarget||a.fromElement)&&(Rl(L)||L[tn]))break e;if((g||p)&&(p=d.window===d?d:(p=d.ownerDocument)?p.defaultView||p.parentWindow:window,g?(L=a.relatedTarget||a.toElement,g=i,L=L?Rl(L):null,L!==null&&(S=ws(L),y=L.tag,L!==S||y!==5&&y!==27&&y!==6)&&(L=null)):(g=null,L=i),g!==L)){if(y=Bg,b="onMouseLeave",c="onMouseEnter",m="mouse",(e==="pointerout"||e==="pointerover")&&(y=Ng,b="onPointerLeave",c="onPointerEnter",m="pointer"),S=g==null?p:Kn(g),h=L==null?p:Kn(L),p=new y(b,m+"leave",g,a,d),p.target=S,p.relatedTarget=h,b=null,Rl(d)===i&&(y=new y(c,m+"enter",L,a,d),y.target=h,y.relatedTarget=S,b=y),S=b,g&&L)t:{for(y=qI,c=g,m=L,h=0,b=c;b;b=y(b))h++;b=0;for(var v=m;v;v=y(v))b++;for(;0<h-b;)c=y(c),h--;for(;0<b-h;)m=y(m),b--;for(;h--;){if(c===m||m!==null&&c===m.alternate){y=c;break t}c=y(c),m=y(m)}y=null}else y=null;g!==null&&Ak(f,p,g,y,!1),L!==null&&S!==null&&Ak(f,S,L,y,!0)}}e:{if(p=i?Kn(i):window,g=p.nodeName&&p.nodeName.toLowerCase(),g==="select"||g==="input"&&p.type==="file")var T=_g;else if(zg(p))if(Ly)T=ZC;else{T=YC;var I=WC}else g=p.nodeName,!g||g.toLowerCase()!=="input"||p.type!=="checkbox"&&p.type!=="radio"?i&&dm(i.elementType)&&(T=_g):T=KC;if(T&&(T=T(e,i))){Sy(f,T,a,d);break e}I&&I(e,p,i),e==="focusout"&&i&&p.type==="number"&&i.memoizedProps.value!=null&&xf(p,"number",p.value)}switch(I=i?Kn(i):window,e){case"focusin":(zg(I)||I.contentEditable==="true")&&(El=I,Cf=i,ts=null);break;case"focusout":ts=Cf=El=null;break;case"mousedown":If=!0;break;case"contextmenu":case"mouseup":case"dragend":If=!1,Vg(f,a,d);break;case"selectionchange":if($C)break;case"keydown":case"keyup":Vg(f,a,d)}var w;if(hm)e:{switch(e){case"compositionstart":var P="onCompositionStart";break e;case"compositionend":P="onCompositionEnd";break e;case"compositionupdate":P="onCompositionUpdate";break e}P=void 0}else Tl?by(e,a)&&(P="onCompositionEnd"):e==="keydown"&&a.keyCode===229&&(P="onCompositionStart");P&&(vy&&a.locale!=="ko"&&(Tl||P!=="onCompositionStart"?P==="onCompositionEnd"&&Tl&&(w=yy()):(_o=d,mm="value"in _o?_o.value:_o.textContent,Tl=!0)),I=_i(i,P),0<I.length&&(P=new Pg(P,e,null,a,d),f.push({event:P,listeners:I}),w?P.data=w:(w=xy(a),w!==null&&(P.data=w)))),(w=GC?VC(e,a):jC(e,a))&&(P=_i(i,"onBeforeInput"),0<P.length&&(I=new Pg("onBeforeInput","beforeinput",null,a,d),f.push({event:I,listeners:P}),I.data=w)),NI(f,e,i,a,d)}kb(f,t)})}function Ss(e,t,a){return{instance:e,listener:t,currentTarget:a}}function _i(e,t){for(var a=t+"Capture",o=[];e!==null;){var r=e,l=r.stateNode;if(r=r.tag,r!==5&&r!==26&&r!==27||l===null||(r=ms(e,a),r!=null&&o.unshift(Ss(e,r,l)),r=ms(e,t),r!=null&&o.push(Ss(e,r,l))),e.tag===3)return o;e=e.return}return[]}function qI(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function Ak(e,t,a,o,r){for(var l=t._reactName,n=[];a!==null&&a!==o;){var s=a,u=s.alternate,i=s.stateNode;if(s=s.tag,u!==null&&u===o)break;s!==5&&s!==26&&s!==27||i===null||(u=i,r?(i=ms(a,l),i!=null&&n.unshift(Ss(a,i,u))):r||(i=ms(a,l),i!=null&&n.push(Ss(a,i,u)))),a=a.return}n.length!==0&&e.push({event:t,listeners:n})}var zI=/\r\n?/g,_I=/\u0000|\uFFFD/g;function Tk(e){return(typeof e=="string"?e:""+e).replace(zI,`
`).replace(_I,"")}function vb(e,t){return t=Tk(t),Tk(e)===t}function Ae(e,t,a,o,r,l){switch(a){case"children":typeof o=="string"?t==="body"||t==="textarea"&&o===""||Xl(e,o):(typeof o=="number"||typeof o=="bigint")&&t!=="body"&&Xl(e,""+o);break;case"className":Gu(e,"class",o);break;case"tabIndex":Gu(e,"tabindex",o);break;case"dir":case"role":case"viewBox":case"width":case"height":Gu(e,a,o);break;case"style":gy(e,o,l);break;case"data":if(t!=="object"){Gu(e,"data",o);break}case"src":case"href":if(o===""&&(t!=="a"||a!=="href")){e.removeAttribute(a);break}if(o==null||typeof o=="function"||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=ri(""+o),e.setAttribute(a,o);break;case"action":case"formAction":if(typeof o=="function"){e.setAttribute(a,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof l=="function"&&(a==="formAction"?(t!=="input"&&Ae(e,t,"name",r.name,r,null),Ae(e,t,"formEncType",r.formEncType,r,null),Ae(e,t,"formMethod",r.formMethod,r,null),Ae(e,t,"formTarget",r.formTarget,r,null)):(Ae(e,t,"encType",r.encType,r,null),Ae(e,t,"method",r.method,r,null),Ae(e,t,"target",r.target,r,null)));if(o==null||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=ri(""+o),e.setAttribute(a,o);break;case"onClick":o!=null&&(e.onclick=ho);break;case"onScroll":o!=null&&ue("scroll",e);break;case"onScrollEnd":o!=null&&ue("scrollend",e);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(R(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(R(60));e.innerHTML=a}}break;case"multiple":e.multiple=o&&typeof o!="function"&&typeof o!="symbol";break;case"muted":e.muted=o&&typeof o!="function"&&typeof o!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(o==null||typeof o=="function"||typeof o=="boolean"||typeof o=="symbol"){e.removeAttribute("xlink:href");break}a=ri(""+o),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",a);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""+o):e.removeAttribute(a);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":o&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""):e.removeAttribute(a);break;case"capture":case"download":o===!0?e.setAttribute(a,""):o!==!1&&o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,o):e.removeAttribute(a);break;case"cols":case"rows":case"size":case"span":o!=null&&typeof o!="function"&&typeof o!="symbol"&&!isNaN(o)&&1<=o?e.setAttribute(a,o):e.removeAttribute(a);break;case"rowSpan":case"start":o==null||typeof o=="function"||typeof o=="symbol"||isNaN(o)?e.removeAttribute(a):e.setAttribute(a,o);break;case"popover":ue("beforetoggle",e),ue("toggle",e),oi(e,"popover",o);break;case"xlinkActuate":no(e,"http://www.w3.org/1999/xlink","xlink:actuate",o);break;case"xlinkArcrole":no(e,"http://www.w3.org/1999/xlink","xlink:arcrole",o);break;case"xlinkRole":no(e,"http://www.w3.org/1999/xlink","xlink:role",o);break;case"xlinkShow":no(e,"http://www.w3.org/1999/xlink","xlink:show",o);break;case"xlinkTitle":no(e,"http://www.w3.org/1999/xlink","xlink:title",o);break;case"xlinkType":no(e,"http://www.w3.org/1999/xlink","xlink:type",o);break;case"xmlBase":no(e,"http://www.w3.org/XML/1998/namespace","xml:base",o);break;case"xmlLang":no(e,"http://www.w3.org/XML/1998/namespace","xml:lang",o);break;case"xmlSpace":no(e,"http://www.w3.org/XML/1998/namespace","xml:space",o);break;case"is":oi(e,"is",o);break;case"innerText":case"textContent":break;default:(!(2<a.length)||a[0]!=="o"&&a[0]!=="O"||a[1]!=="n"&&a[1]!=="N")&&(a=gC.get(a)||a,oi(e,a,o))}}function Yf(e,t,a,o,r,l){switch(a){case"style":gy(e,o,l);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(R(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(R(60));e.innerHTML=a}}break;case"children":typeof o=="string"?Xl(e,o):(typeof o=="number"||typeof o=="bigint")&&Xl(e,""+o);break;case"onScroll":o!=null&&ue("scroll",e);break;case"onScrollEnd":o!=null&&ue("scrollend",e);break;case"onClick":o!=null&&(e.onclick=ho);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!cy.hasOwnProperty(a))e:{if(a[0]==="o"&&a[1]==="n"&&(r=a.endsWith("Capture"),t=a.slice(2,r?a.length-7:void 0),l=e[Jt]||null,l=l!=null?l[a]:null,typeof l=="function"&&e.removeEventListener(t,l,r),typeof o=="function")){typeof l!="function"&&l!==null&&(a in e?e[a]=null:e.hasAttribute(a)&&e.removeAttribute(a)),e.addEventListener(t,o,r);break e}a in e?e[a]=o:o===!0?e.setAttribute(a,""):oi(e,a,o)}}}function Tt(e,t,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":ue("error",e),ue("load",e);var o=!1,r=!1,l;for(l in a)if(a.hasOwnProperty(l)){var n=a[l];if(n!=null)switch(l){case"src":o=!0;break;case"srcSet":r=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(R(137,t));default:Ae(e,t,l,n,a,null)}}r&&Ae(e,t,"srcSet",a.srcSet,a,null),o&&Ae(e,t,"src",a.src,a,null);return;case"input":ue("invalid",e);var s=l=n=r=null,u=null,i=null;for(o in a)if(a.hasOwnProperty(o)){var d=a[o];if(d!=null)switch(o){case"name":r=d;break;case"type":n=d;break;case"checked":u=d;break;case"defaultChecked":i=d;break;case"value":l=d;break;case"defaultValue":s=d;break;case"children":case"dangerouslySetInnerHTML":if(d!=null)throw Error(R(137,t));break;default:Ae(e,t,o,d,a,null)}}my(e,l,s,u,i,n,r,!1);return;case"select":ue("invalid",e),o=n=l=null;for(r in a)if(a.hasOwnProperty(r)&&(s=a[r],s!=null))switch(r){case"value":l=s;break;case"defaultValue":n=s;break;case"multiple":o=s;default:Ae(e,t,r,s,a,null)}t=l,a=n,e.multiple=!!o,t!=null?ql(e,!!o,t,!1):a!=null&&ql(e,!!o,a,!0);return;case"textarea":ue("invalid",e),l=r=o=null;for(n in a)if(a.hasOwnProperty(n)&&(s=a[n],s!=null))switch(n){case"value":o=s;break;case"defaultValue":r=s;break;case"children":l=s;break;case"dangerouslySetInnerHTML":if(s!=null)throw Error(R(91));break;default:Ae(e,t,n,s,a,null)}hy(e,o,r,l);return;case"option":for(u in a)if(a.hasOwnProperty(u)&&(o=a[u],o!=null))switch(u){case"selected":e.selected=o&&typeof o!="function"&&typeof o!="symbol";break;default:Ae(e,t,u,o,a,null)}return;case"dialog":ue("beforetoggle",e),ue("toggle",e),ue("cancel",e),ue("close",e);break;case"iframe":case"object":ue("load",e);break;case"video":case"audio":for(o=0;o<xs.length;o++)ue(xs[o],e);break;case"image":ue("error",e),ue("load",e);break;case"details":ue("toggle",e);break;case"embed":case"source":case"link":ue("error",e),ue("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(i in a)if(a.hasOwnProperty(i)&&(o=a[i],o!=null))switch(i){case"children":case"dangerouslySetInnerHTML":throw Error(R(137,t));default:Ae(e,t,i,o,a,null)}return;default:if(dm(t)){for(d in a)a.hasOwnProperty(d)&&(o=a[d],o!==void 0&&Yf(e,t,d,o,a,void 0));return}}for(s in a)a.hasOwnProperty(s)&&(o=a[s],o!=null&&Ae(e,t,s,o,a,null))}function HI(e,t,a,o){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var r=null,l=null,n=null,s=null,u=null,i=null,d=null;for(g in a){var f=a[g];if(a.hasOwnProperty(g)&&f!=null)switch(g){case"checked":break;case"value":break;case"defaultValue":u=f;default:o.hasOwnProperty(g)||Ae(e,t,g,null,o,f)}}for(var p in o){var g=o[p];if(f=a[p],o.hasOwnProperty(p)&&(g!=null||f!=null))switch(p){case"type":l=g;break;case"name":r=g;break;case"checked":i=g;break;case"defaultChecked":d=g;break;case"value":n=g;break;case"defaultValue":s=g;break;case"children":case"dangerouslySetInnerHTML":if(g!=null)throw Error(R(137,t));break;default:g!==f&&Ae(e,t,p,g,o,f)}}bf(e,n,s,u,i,d,l,r);return;case"select":g=n=s=p=null;for(l in a)if(u=a[l],a.hasOwnProperty(l)&&u!=null)switch(l){case"value":break;case"multiple":g=u;default:o.hasOwnProperty(l)||Ae(e,t,l,null,o,u)}for(r in o)if(l=o[r],u=a[r],o.hasOwnProperty(r)&&(l!=null||u!=null))switch(r){case"value":p=l;break;case"defaultValue":s=l;break;case"multiple":n=l;default:l!==u&&Ae(e,t,r,l,o,u)}t=s,a=n,o=g,p!=null?ql(e,!!a,p,!1):!!o!=!!a&&(t!=null?ql(e,!!a,t,!0):ql(e,!!a,a?[]:"",!1));return;case"textarea":g=p=null;for(s in a)if(r=a[s],a.hasOwnProperty(s)&&r!=null&&!o.hasOwnProperty(s))switch(s){case"value":break;case"children":break;default:Ae(e,t,s,null,o,r)}for(n in o)if(r=o[n],l=a[n],o.hasOwnProperty(n)&&(r!=null||l!=null))switch(n){case"value":p=r;break;case"defaultValue":g=r;break;case"children":break;case"dangerouslySetInnerHTML":if(r!=null)throw Error(R(91));break;default:r!==l&&Ae(e,t,n,r,o,l)}py(e,p,g);return;case"option":for(var L in a)if(p=a[L],a.hasOwnProperty(L)&&p!=null&&!o.hasOwnProperty(L))switch(L){case"selected":e.selected=!1;break;default:Ae(e,t,L,null,o,p)}for(u in o)if(p=o[u],g=a[u],o.hasOwnProperty(u)&&p!==g&&(p!=null||g!=null))switch(u){case"selected":e.selected=p&&typeof p!="function"&&typeof p!="symbol";break;default:Ae(e,t,u,p,o,g)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var y in a)p=a[y],a.hasOwnProperty(y)&&p!=null&&!o.hasOwnProperty(y)&&Ae(e,t,y,null,o,p);for(i in o)if(p=o[i],g=a[i],o.hasOwnProperty(i)&&p!==g&&(p!=null||g!=null))switch(i){case"children":case"dangerouslySetInnerHTML":if(p!=null)throw Error(R(137,t));break;default:Ae(e,t,i,p,o,g)}return;default:if(dm(t)){for(var S in a)p=a[S],a.hasOwnProperty(S)&&p!==void 0&&!o.hasOwnProperty(S)&&Yf(e,t,S,void 0,o,p);for(d in o)p=o[d],g=a[d],!o.hasOwnProperty(d)||p===g||p===void 0&&g===void 0||Yf(e,t,d,p,o,g);return}}for(var c in a)p=a[c],a.hasOwnProperty(c)&&p!=null&&!o.hasOwnProperty(c)&&Ae(e,t,c,null,o,p);for(f in o)p=o[f],g=a[f],!o.hasOwnProperty(f)||p===g||p==null&&g==null||Ae(e,t,f,p,o,g)}function Ek(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function FI(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,a=performance.getEntriesByType("resource"),o=0;o<a.length;o++){var r=a[o],l=r.transferSize,n=r.initiatorType,s=r.duration;if(l&&s&&Ek(n)){for(n=0,s=r.responseEnd,o+=1;o<a.length;o++){var u=a[o],i=u.startTime;if(i>s)break;var d=u.transferSize,f=u.initiatorType;d&&Ek(f)&&(u=u.responseEnd,n+=d*(u<s?1:(s-i)/(u-i)))}if(--o,t+=8*(l+n)/(r.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var Kf=null,Zf=null;function Hi(e){return e.nodeType===9?e:e.ownerDocument}function Dk(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function bb(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Jf(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var sf=null;function GI(){var e=window.event;return e&&e.type==="popstate"?e===sf?!1:(sf=e,!0):(sf=null,!1)}var xb=typeof setTimeout=="function"?setTimeout:void 0,VI=typeof clearTimeout=="function"?clearTimeout:void 0,Mk=typeof Promise=="function"?Promise:void 0,jI=typeof queueMicrotask=="function"?queueMicrotask:typeof Mk<"u"?function(e){return Mk.resolve(null).then(e).catch(XI)}:xb;function XI(e){setTimeout(function(){throw e})}function rr(e){return e==="head"}function Ok(e,t){var a=t,o=0;do{var r=a.nextSibling;if(e.removeChild(a),r&&r.nodeType===8)if(a=r.data,a==="/$"||a==="/&"){if(o===0){e.removeChild(r),en(t);return}o--}else if(a==="$"||a==="$?"||a==="$~"||a==="$!"||a==="&")o++;else if(a==="html")ds(e.ownerDocument.documentElement);else if(a==="head"){a=e.ownerDocument.head,ds(a);for(var l=a.firstChild;l;){var n=l.nextSibling,s=l.nodeName;l[Es]||s==="SCRIPT"||s==="STYLE"||s==="LINK"&&l.rel.toLowerCase()==="stylesheet"||a.removeChild(l),l=n}}else a==="body"&&ds(e.ownerDocument.body);a=r}while(a);en(t)}function Bk(e,t){var a=e;e=0;do{var o=a.nextSibling;if(a.nodeType===1?t?(a._stashedDisplay=a.style.display,a.style.display="none"):(a.style.display=a._stashedDisplay||"",a.getAttribute("style")===""&&a.removeAttribute("style")):a.nodeType===3&&(t?(a._stashedText=a.nodeValue,a.nodeValue=""):a.nodeValue=a._stashedText||""),o&&o.nodeType===8)if(a=o.data,a==="/$"){if(e===0)break;e--}else a!=="$"&&a!=="$?"&&a!=="$~"&&a!=="$!"||e++;a=o}while(a)}function $f(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var a=t;switch(t=t.nextSibling,a.nodeName){case"HTML":case"HEAD":case"BODY":$f(a),cm(a);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(a.rel.toLowerCase()==="stylesheet")continue}e.removeChild(a)}}function QI(e,t,a,o){for(;e.nodeType===1;){var r=a;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!o&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(o){if(!e[Es])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(l=e.getAttribute("rel"),l==="stylesheet"&&e.hasAttribute("data-precedence"))break;if(l!==r.rel||e.getAttribute("href")!==(r.href==null||r.href===""?null:r.href)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin)||e.getAttribute("title")!==(r.title==null?null:r.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(l=e.getAttribute("src"),(l!==(r.src==null?null:r.src)||e.getAttribute("type")!==(r.type==null?null:r.type)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin))&&l&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var l=r.name==null?null:""+r.name;if(r.type==="hidden"&&e.getAttribute("name")===l)return e}else return e;if(e=wa(e.nextSibling),e===null)break}return null}function WI(e,t,a){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!a||(e=wa(e.nextSibling),e===null))return null;return e}function Sb(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=wa(e.nextSibling),e===null))return null;return e}function em(e){return e.data==="$?"||e.data==="$~"}function tm(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function YI(e,t){var a=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||a.readyState!=="loading")t();else{var o=function(){t(),a.removeEventListener("DOMContentLoaded",o)};a.addEventListener("DOMContentLoaded",o),e._reactRetry=o}}function wa(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var am=null;function Pk(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="/$"||a==="/&"){if(t===0)return wa(e.nextSibling);t--}else a!=="$"&&a!=="$!"&&a!=="$?"&&a!=="$~"&&a!=="&"||t++}e=e.nextSibling}return null}function Nk(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="$"||a==="$!"||a==="$?"||a==="$~"||a==="&"){if(t===0)return e;t--}else a!=="/$"&&a!=="/&"||t++}e=e.previousSibling}return null}function Lb(e,t,a){switch(t=Hi(a),e){case"html":if(e=t.documentElement,!e)throw Error(R(452));return e;case"head":if(e=t.head,!e)throw Error(R(453));return e;case"body":if(e=t.body,!e)throw Error(R(454));return e;default:throw Error(R(451))}}function ds(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);cm(e)}var Ra=new Map,Uk=new Set;function Fi(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var Io=be.d;be.d={f:KI,r:ZI,D:JI,C:$I,L:ew,m:tw,X:ow,S:aw,M:rw};function KI(){var e=Io.f(),t=lc();return e||t}function ZI(e){var t=an(e);t!==null&&t.tag===5&&t.type==="form"?gv(t):Io.r(e)}var nn=typeof document>"u"?null:document;function Cb(e,t,a){var o=nn;if(o&&typeof t=="string"&&t){var r=Sa(t);r='link[rel="'+e+'"][href="'+r+'"]',typeof a=="string"&&(r+='[crossorigin="'+a+'"]'),Uk.has(r)||(Uk.add(r),e={rel:e,crossOrigin:a,href:t},o.querySelector(r)===null&&(t=o.createElement("link"),Tt(t,"link",e),bt(t),o.head.appendChild(t)))}}function JI(e){Io.D(e),Cb("dns-prefetch",e,null)}function $I(e,t){Io.C(e,t),Cb("preconnect",e,t)}function ew(e,t,a){Io.L(e,t,a);var o=nn;if(o&&e&&t){var r='link[rel="preload"][as="'+Sa(t)+'"]';t==="image"&&a&&a.imageSrcSet?(r+='[imagesrcset="'+Sa(a.imageSrcSet)+'"]',typeof a.imageSizes=="string"&&(r+='[imagesizes="'+Sa(a.imageSizes)+'"]')):r+='[href="'+Sa(e)+'"]';var l=r;switch(t){case"style":l=$l(e);break;case"script":l=sn(e)}Ra.has(l)||(e=ze({rel:"preload",href:t==="image"&&a&&a.imageSrcSet?void 0:e,as:t},a),Ra.set(l,e),o.querySelector(r)!==null||t==="style"&&o.querySelector(Ns(l))||t==="script"&&o.querySelector(Us(l))||(t=o.createElement("link"),Tt(t,"link",e),bt(t),o.head.appendChild(t)))}}function tw(e,t){Io.m(e,t);var a=nn;if(a&&e){var o=t&&typeof t.as=="string"?t.as:"script",r='link[rel="modulepreload"][as="'+Sa(o)+'"][href="'+Sa(e)+'"]',l=r;switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":l=sn(e)}if(!Ra.has(l)&&(e=ze({rel:"modulepreload",href:e},t),Ra.set(l,e),a.querySelector(r)===null)){switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(a.querySelector(Us(l)))return}o=a.createElement("link"),Tt(o,"link",e),bt(o),a.head.appendChild(o)}}}function aw(e,t,a){Io.S(e,t,a);var o=nn;if(o&&e){var r=Ul(o).hoistableStyles,l=$l(e);t=t||"default";var n=r.get(l);if(!n){var s={loading:0,preload:null};if(n=o.querySelector(Ns(l)))s.loading=5;else{e=ze({rel:"stylesheet",href:e,"data-precedence":t},a),(a=Ra.get(l))&&Ym(e,a);var u=n=o.createElement("link");bt(u),Tt(u,"link",e),u._p=new Promise(function(i,d){u.onload=i,u.onerror=d}),u.addEventListener("load",function(){s.loading|=1}),u.addEventListener("error",function(){s.loading|=2}),s.loading|=4,pi(n,t,o)}n={type:"stylesheet",instance:n,count:1,state:s},r.set(l,n)}}}function ow(e,t){Io.X(e,t);var a=nn;if(a&&e){var o=Ul(a).hoistableScripts,r=sn(e),l=o.get(r);l||(l=a.querySelector(Us(r)),l||(e=ze({src:e,async:!0},t),(t=Ra.get(r))&&Km(e,t),l=a.createElement("script"),bt(l),Tt(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function rw(e,t){Io.M(e,t);var a=nn;if(a&&e){var o=Ul(a).hoistableScripts,r=sn(e),l=o.get(r);l||(l=a.querySelector(Us(r)),l||(e=ze({src:e,async:!0,type:"module"},t),(t=Ra.get(r))&&Km(e,t),l=a.createElement("script"),bt(l),Tt(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function qk(e,t,a,o){var r=(r=Vo.current)?Fi(r):null;if(!r)throw Error(R(446));switch(e){case"meta":case"title":return null;case"style":return typeof a.precedence=="string"&&typeof a.href=="string"?(t=$l(a.href),a=Ul(r).hoistableStyles,o=a.get(t),o||(o={type:"style",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};case"link":if(a.rel==="stylesheet"&&typeof a.href=="string"&&typeof a.precedence=="string"){e=$l(a.href);var l=Ul(r).hoistableStyles,n=l.get(e);if(n||(r=r.ownerDocument||r,n={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},l.set(e,n),(l=r.querySelector(Ns(e)))&&!l._p&&(n.instance=l,n.state.loading=5),Ra.has(e)||(a={rel:"preload",as:"style",href:a.href,crossOrigin:a.crossOrigin,integrity:a.integrity,media:a.media,hrefLang:a.hrefLang,referrerPolicy:a.referrerPolicy},Ra.set(e,a),l||lw(r,e,a,n.state))),t&&o===null)throw Error(R(528,""));return n}if(t&&o!==null)throw Error(R(529,""));return null;case"script":return t=a.async,a=a.src,typeof a=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=sn(a),a=Ul(r).hoistableScripts,o=a.get(t),o||(o={type:"script",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};default:throw Error(R(444,e))}}function $l(e){return'href="'+Sa(e)+'"'}function Ns(e){return'link[rel="stylesheet"]['+e+"]"}function Ib(e){return ze({},e,{"data-precedence":e.precedence,precedence:null})}function lw(e,t,a,o){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?o.loading=1:(t=e.createElement("link"),o.preload=t,t.addEventListener("load",function(){return o.loading|=1}),t.addEventListener("error",function(){return o.loading|=2}),Tt(t,"link",a),bt(t),e.head.appendChild(t))}function sn(e){return'[src="'+Sa(e)+'"]'}function Us(e){return"script[async]"+e}function zk(e,t,a){if(t.count++,t.instance===null)switch(t.type){case"style":var o=e.querySelector('style[data-href~="'+Sa(a.href)+'"]');if(o)return t.instance=o,bt(o),o;var r=ze({},a,{"data-href":a.href,"data-precedence":a.precedence,href:null,precedence:null});return o=(e.ownerDocument||e).createElement("style"),bt(o),Tt(o,"style",r),pi(o,a.precedence,e),t.instance=o;case"stylesheet":r=$l(a.href);var l=e.querySelector(Ns(r));if(l)return t.state.loading|=4,t.instance=l,bt(l),l;o=Ib(a),(r=Ra.get(r))&&Ym(o,r),l=(e.ownerDocument||e).createElement("link"),bt(l);var n=l;return n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Tt(l,"link",o),t.state.loading|=4,pi(l,a.precedence,e),t.instance=l;case"script":return l=sn(a.src),(r=e.querySelector(Us(l)))?(t.instance=r,bt(r),r):(o=a,(r=Ra.get(l))&&(o=ze({},a),Km(o,r)),e=e.ownerDocument||e,r=e.createElement("script"),bt(r),Tt(r,"link",o),e.head.appendChild(r),t.instance=r);case"void":return null;default:throw Error(R(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(o=t.instance,t.state.loading|=4,pi(o,a.precedence,e));return t.instance}function pi(e,t,a){for(var o=a.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),r=o.length?o[o.length-1]:null,l=r,n=0;n<o.length;n++){var s=o[n];if(s.dataset.precedence===t)l=s;else if(l!==r)break}l?l.parentNode.insertBefore(e,l.nextSibling):(t=a.nodeType===9?a.head:a,t.insertBefore(e,t.firstChild))}function Ym(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function Km(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var hi=null;function _k(e,t,a){if(hi===null){var o=new Map,r=hi=new Map;r.set(a,o)}else r=hi,o=r.get(a),o||(o=new Map,r.set(a,o));if(o.has(e))return o;for(o.set(e,null),a=a.getElementsByTagName(e),r=0;r<a.length;r++){var l=a[r];if(!(l[Es]||l[wt]||e==="link"&&l.getAttribute("rel")==="stylesheet")&&l.namespaceURI!=="http://www.w3.org/2000/svg"){var n=l.getAttribute(t)||"";n=e+n;var s=o.get(n);s?s.push(l):o.set(n,[l])}}return o}function Hk(e,t,a){e=e.ownerDocument||e,e.head.insertBefore(a,t==="title"?e.querySelector("head > title"):null)}function nw(e,t,a){if(a===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function wb(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function sw(e,t,a,o){if(a.type==="stylesheet"&&(typeof o.media!="string"||matchMedia(o.media).matches!==!1)&&(a.state.loading&4)===0){if(a.instance===null){var r=$l(o.href),l=t.querySelector(Ns(r));if(l){t=l._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Gi.bind(e),t.then(e,e)),a.state.loading|=4,a.instance=l,bt(l);return}l=t.ownerDocument||t,o=Ib(o),(r=Ra.get(r))&&Ym(o,r),l=l.createElement("link"),bt(l);var n=l;n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Tt(l,"link",o),a.instance=l}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(a,t),(t=a.state.preload)&&(a.state.loading&3)===0&&(e.count++,a=Gi.bind(e),t.addEventListener("load",a),t.addEventListener("error",a))}}var uf=0;function uw(e,t){return e.stylesheets&&e.count===0&&gi(e,e.stylesheets),0<e.count||0<e.imgCount?function(a){var o=setTimeout(function(){if(e.stylesheets&&gi(e,e.stylesheets),e.unsuspend){var l=e.unsuspend;e.unsuspend=null,l()}},6e4+t);0<e.imgBytes&&uf===0&&(uf=62500*FI());var r=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&gi(e,e.stylesheets),e.unsuspend)){var l=e.unsuspend;e.unsuspend=null,l()}},(e.imgBytes>uf?50:800)+t);return e.unsuspend=a,function(){e.unsuspend=null,clearTimeout(o),clearTimeout(r)}}:null}function Gi(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)gi(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Vi=null;function gi(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Vi=new Map,t.forEach(iw,e),Vi=null,Gi.call(e))}function iw(e,t){if(!(t.state.loading&4)){var a=Vi.get(e);if(a)var o=a.get(null);else{a=new Map,Vi.set(e,a);for(var r=e.querySelectorAll("link[data-precedence],style[data-precedence]"),l=0;l<r.length;l++){var n=r[l];(n.nodeName==="LINK"||n.getAttribute("media")!=="not all")&&(a.set(n.dataset.precedence,n),o=n)}o&&a.set(null,o)}r=t.instance,n=r.getAttribute("data-precedence"),l=a.get(n)||o,l===o&&a.set(null,r),a.set(n,r),this.count++,o=Gi.bind(this),r.addEventListener("load",o),r.addEventListener("error",o),l?l.parentNode.insertBefore(r,l.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(r,e.firstChild)),t.state.loading|=4}}var Ls={$$typeof:po,Provider:null,Consumer:null,_currentValue:Dr,_currentValue2:Dr,_threadCount:0};function cw(e,t,a,o,r,l,n,s,u){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=Bd(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=Bd(0),this.hiddenUpdates=Bd(null),this.identifierPrefix=o,this.onUncaughtError=r,this.onCaughtError=l,this.onRecoverableError=n,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=u,this.incompleteTransitions=new Map}function Rb(e,t,a,o,r,l,n,s,u,i,d,f){return e=new cw(e,t,a,n,u,i,d,f,s),t=1,l===!0&&(t|=24),l=sa(3,null,null,t),e.current=l,l.stateNode=e,t=Sm(),t.refCount++,e.pooledCache=t,t.refCount++,l.memoizedState={element:o,isDehydrated:a,cache:t},Im(l),e}function Ab(e){return e?(e=Ol,e):Ol}function Tb(e,t,a,o,r,l){r=Ab(r),o.context===null?o.context=r:o.pendingContext=r,o=Xo(t),o.payload={element:a},l=l===void 0?null:l,l!==null&&(o.callback=l),a=Qo(e,o,t),a!==null&&(Zt(a,e,t),os(a,e,t))}function Fk(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var a=e.retryLane;e.retryLane=a!==0&&a<t?a:t}}function Zm(e,t){Fk(e,t),(e=e.alternate)&&Fk(e,t)}function Eb(e){if(e.tag===13||e.tag===31){var t=Vr(e,67108864);t!==null&&Zt(t,e,67108864),Zm(e,67108864)}}function Gk(e){if(e.tag===13||e.tag===31){var t=fa();t=um(t);var a=Vr(e,t);a!==null&&Zt(a,e,t),Zm(e,t)}}var ji=!0;function dw(e,t,a,o){var r=W.T;W.T=null;var l=be.p;try{be.p=2,Jm(e,t,a,o)}finally{be.p=l,W.T=r}}function fw(e,t,a,o){var r=W.T;W.T=null;var l=be.p;try{be.p=8,Jm(e,t,a,o)}finally{be.p=l,W.T=r}}function Jm(e,t,a,o){if(ji){var r=om(o);if(r===null)nf(e,t,o,Xi,a),Vk(e,o);else if(pw(r,e,t,a,o))o.stopPropagation();else if(Vk(e,o),t&4&&-1<mw.indexOf(e)){for(;r!==null;){var l=an(r);if(l!==null)switch(l.tag){case 3:if(l=l.stateNode,l.current.memoizedState.isDehydrated){var n=Ar(l.pendingLanes);if(n!==0){var s=l;for(s.pendingLanes|=2,s.entangledLanes|=2;n;){var u=1<<31-da(n);s.entanglements[1]|=u,n&=~u}Ja(l),(ve&6)===0&&(Pi=ia()+500,Ps(0,!1))}}break;case 31:case 13:s=Vr(l,2),s!==null&&Zt(s,l,2),lc(),Zm(l,2)}if(l=om(o),l===null&&nf(e,t,o,Xi,a),l===r)break;r=l}r!==null&&o.stopPropagation()}else nf(e,t,o,null,a)}}function om(e){return e=fm(e),$m(e)}var Xi=null;function $m(e){if(Xi=null,e=Rl(e),e!==null){var t=ws(e);if(t===null)e=null;else{var a=t.tag;if(a===13){if(e=Kk(t),e!==null)return e;e=null}else if(a===31){if(e=Zk(t),e!==null)return e;e=null}else if(a===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Xi=e,null}function Db(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(eC()){case ty:return 2;case ay:return 8;case xi:case tC:return 32;case oy:return 268435456;default:return 32}default:return 32}}var rm=!1,Ko=null,Zo=null,Jo=null,Cs=new Map,Is=new Map,qo=[],mw="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function Vk(e,t){switch(e){case"focusin":case"focusout":Ko=null;break;case"dragenter":case"dragleave":Zo=null;break;case"mouseover":case"mouseout":Jo=null;break;case"pointerover":case"pointerout":Cs.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":Is.delete(t.pointerId)}}function Xn(e,t,a,o,r,l){return e===null||e.nativeEvent!==l?(e={blockedOn:t,domEventName:a,eventSystemFlags:o,nativeEvent:l,targetContainers:[r]},t!==null&&(t=an(t),t!==null&&Eb(t)),e):(e.eventSystemFlags|=o,t=e.targetContainers,r!==null&&t.indexOf(r)===-1&&t.push(r),e)}function pw(e,t,a,o,r){switch(t){case"focusin":return Ko=Xn(Ko,e,t,a,o,r),!0;case"dragenter":return Zo=Xn(Zo,e,t,a,o,r),!0;case"mouseover":return Jo=Xn(Jo,e,t,a,o,r),!0;case"pointerover":var l=r.pointerId;return Cs.set(l,Xn(Cs.get(l)||null,e,t,a,o,r)),!0;case"gotpointercapture":return l=r.pointerId,Is.set(l,Xn(Is.get(l)||null,e,t,a,o,r)),!0}return!1}function Mb(e){var t=Rl(e.target);if(t!==null){var a=ws(t);if(a!==null){if(t=a.tag,t===13){if(t=Kk(a),t!==null){e.blockedOn=t,Rg(e.priority,function(){Gk(a)});return}}else if(t===31){if(t=Zk(a),t!==null){e.blockedOn=t,Rg(e.priority,function(){Gk(a)});return}}else if(t===3&&a.stateNode.current.memoizedState.isDehydrated){e.blockedOn=a.tag===3?a.stateNode.containerInfo:null;return}}}e.blockedOn=null}function ki(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var a=om(e.nativeEvent);if(a===null){a=e.nativeEvent;var o=new a.constructor(a.type,a);Sf=o,a.target.dispatchEvent(o),Sf=null}else return t=an(a),t!==null&&Eb(t),e.blockedOn=a,!1;t.shift()}return!0}function jk(e,t,a){ki(e)&&a.delete(t)}function hw(){rm=!1,Ko!==null&&ki(Ko)&&(Ko=null),Zo!==null&&ki(Zo)&&(Zo=null),Jo!==null&&ki(Jo)&&(Jo=null),Cs.forEach(jk),Is.forEach(jk)}function ti(e,t){e.blockedOn===t&&(e.blockedOn=null,rm||(rm=!0,ft.unstable_scheduleCallback(ft.unstable_NormalPriority,hw)))}var ai=null;function Xk(e){ai!==e&&(ai=e,ft.unstable_scheduleCallback(ft.unstable_NormalPriority,function(){ai===e&&(ai=null);for(var t=0;t<e.length;t+=3){var a=e[t],o=e[t+1],r=e[t+2];if(typeof o!="function"){if($m(o||a)===null)continue;break}var l=an(a);l!==null&&(e.splice(t,3),t-=3,qf(l,{pending:!0,data:r,method:a.method,action:o},o,r))}}))}function en(e){function t(u){return ti(u,e)}Ko!==null&&ti(Ko,e),Zo!==null&&ti(Zo,e),Jo!==null&&ti(Jo,e),Cs.forEach(t),Is.forEach(t);for(var a=0;a<qo.length;a++){var o=qo[a];o.blockedOn===e&&(o.blockedOn=null)}for(;0<qo.length&&(a=qo[0],a.blockedOn===null);)Mb(a),a.blockedOn===null&&qo.shift();if(a=(e.ownerDocument||e).$$reactFormReplay,a!=null)for(o=0;o<a.length;o+=3){var r=a[o],l=a[o+1],n=r[Jt]||null;if(typeof l=="function")n||Xk(a);else if(n){var s=null;if(l&&l.hasAttribute("formAction")){if(r=l,n=l[Jt]||null)s=n.formAction;else if($m(r)!==null)continue}else s=n.action;typeof s=="function"?a[o+1]=s:(a.splice(o,3),o-=3),Xk(a)}}}function Ob(){function e(l){l.canIntercept&&l.info==="react-transition"&&l.intercept({handler:function(){return new Promise(function(n){return r=n})},focusReset:"manual",scroll:"manual"})}function t(){r!==null&&(r(),r=null),o||setTimeout(a,20)}function a(){if(!o&&!navigation.transition){var l=navigation.currentEntry;l&&l.url!=null&&navigation.navigate(l.url,{state:l.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var o=!1,r=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(a,100),function(){o=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),r!==null&&(r(),r=null)}}}function ep(e){this._internalRoot=e}uc.prototype.render=ep.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(R(409));var a=t.current,o=fa();Tb(a,o,e,t,null,null)};uc.prototype.unmount=ep.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;Tb(e.current,2,null,e,null,null),lc(),t[tn]=null}};function uc(e){this._internalRoot=e}uc.prototype.unstable_scheduleHydration=function(e){if(e){var t=uy();e={blockedOn:null,target:e,priority:t};for(var a=0;a<qo.length&&t!==0&&t<qo[a].priority;a++);qo.splice(a,0,e),a===0&&Mb(e)}};var Qk=Wk.version;if(Qk!=="19.2.4")throw Error(R(527,Qk,"19.2.4"));be.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(R(188)):(e=Object.keys(e).join(","),Error(R(268,e)));return e=QL(t),e=e!==null?Jk(e):null,e=e===null?null:e.stateNode,e};var gw={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:W,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Qn=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Qn.isDisabled&&Qn.supportsFiber))try{Rs=Qn.inject(gw),ca=Qn}catch{}var Qn;ic.createRoot=function(e,t){if(!Yk(e))throw Error(R(299));var a=!1,o="",r=Cv,l=Iv,n=wv;return t!=null&&(t.unstable_strictMode===!0&&(a=!0),t.identifierPrefix!==void 0&&(o=t.identifierPrefix),t.onUncaughtError!==void 0&&(r=t.onUncaughtError),t.onCaughtError!==void 0&&(l=t.onCaughtError),t.onRecoverableError!==void 0&&(n=t.onRecoverableError)),t=Rb(e,1,!1,null,null,a,o,null,r,l,n,Ob),e[tn]=t.current,Wm(e),new ep(t)};ic.hydrateRoot=function(e,t,a){if(!Yk(e))throw Error(R(299));var o=!1,r="",l=Cv,n=Iv,s=wv,u=null;return a!=null&&(a.unstable_strictMode===!0&&(o=!0),a.identifierPrefix!==void 0&&(r=a.identifierPrefix),a.onUncaughtError!==void 0&&(l=a.onUncaughtError),a.onCaughtError!==void 0&&(n=a.onCaughtError),a.onRecoverableError!==void 0&&(s=a.onRecoverableError),a.formState!==void 0&&(u=a.formState)),t=Rb(e,1,!0,t,a??null,o,r,u,l,n,s,Ob),t.context=Ab(null),a=t.current,o=fa(),o=um(o),r=Xo(o),r.callback=null,Qo(a,r,o),a=o,t.current.lanes=a,Ts(t,a),Ja(t),e[tn]=t.current,Wm(e),new uc(t)};ic.version="19.2.4"});var Ub=ja((pT,Nb)=>{"use strict";function Pb(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(Pb)}catch(e){console.error(e)}}Pb(),Nb.exports=Bb()});var Fb=ja(fc=>{"use strict";var kw=Symbol.for("react.transitional.element"),yw=Symbol.for("react.fragment");function Hb(e,t,a){var o=null;if(a!==void 0&&(o=""+a),t.key!==void 0&&(o=""+t.key),"key"in t){a={};for(var r in t)r!=="key"&&(a[r]=t[r])}else a=t;return t=a.ref,{$$typeof:kw,type:e,key:o,ref:t!==void 0?t:null,props:a}}fc.Fragment=yw;fc.jsx=Hb;fc.jsxs=Hb});var ne=ja((bT,Gb)=>{"use strict";Gb.exports=Fb()});var at=M(ee(),1),lL=M(Ub(),1);var cc=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var dc=M(ee(),1),qs=(0,dc.createContext)(null);function lr(){let e=(0,dc.useContext)(qs);if(!e)throw new Error("\u672A\u53D6\u5F97\u706F\u5854\u76D8\u70B9\u8EAB\u4EFD");return e}var qb=M(ee(),1),zs=(0,qb.createContext)(null);var st=M(ee(),1);var _b=M(ee(),1);function zb(e,t){if(typeof e=="function")return e(t);e!=null&&(e.current=t)}function Xr(...e){return t=>{let a=!1,o=e.map(r=>{let l=zb(r,t);return!a&&typeof l=="function"&&(a=!0),l});if(a)return()=>{for(let r=0;r<o.length;r++){let l=o[r];typeof l=="function"?l():zb(e[r],null)}}}}function za(...e){return _b.useCallback(Xr(...e),e)}var mc=M(ne(),1),vw=Symbol.for("react.lazy"),pc=st[" use ".trim().toString()];function bw(e){return typeof e=="object"&&e!==null&&"then"in e}function Vb(e){return e!=null&&typeof e=="object"&&"$$typeof"in e&&e.$$typeof===vw&&"_payload"in e&&bw(e._payload)}function xw(e){let t=Sw(e),a=st.forwardRef((o,r)=>{let{children:l,...n}=o;Vb(l)&&typeof pc=="function"&&(l=pc(l._payload));let s=st.Children.toArray(l),u=s.find(Cw);if(u){let i=u.props.children,d=s.map(f=>f===u?st.Children.count(i)>1?st.Children.only(null):st.isValidElement(i)?i.props.children:null:f);return(0,mc.jsx)(t,{...n,ref:r,children:st.isValidElement(i)?st.cloneElement(i,void 0,d):null})}return(0,mc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}var hc=xw("Slot");function Sw(e){let t=st.forwardRef((a,o)=>{let{children:r,...l}=a;if(Vb(r)&&typeof pc=="function"&&(r=pc(r._payload)),st.isValidElement(r)){let n=ww(r),s=Iw(l,r.props);return r.type!==st.Fragment&&(s.ref=o?Xr(o,n):n),st.cloneElement(r,s)}return st.Children.count(r)>1?st.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var Lw=Symbol("radix.slottable");function Cw(e){return st.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===Lw}function Iw(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function ww(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}function jb(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=jb(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Xb(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=jb(e))&&(o&&(o+=" "),o+=t);return o}var Qb=e=>typeof e=="boolean"?`${e}`:e===0?"0":e,Wb=Xb,gc=(e,t)=>a=>{var o;if(t?.variants==null)return Wb(e,a?.class,a?.className);let{variants:r,defaultVariants:l}=t,n=Object.keys(r).map(i=>{let d=a?.[i],f=l?.[i];if(d===null)return null;let p=Qb(d)||Qb(f);return r[i][p]}),s=a&&Object.entries(a).reduce((i,d)=>{let[f,p]=d;return p===void 0||(i[f]=p),i},{}),u=t==null||(o=t.compoundVariants)===null||o===void 0?void 0:o.reduce((i,d)=>{let{class:f,className:p,...g}=d;return Object.entries(g).every(L=>{let[y,S]=L;return Array.isArray(S)?S.includes({...l,...s}[y]):{...l,...s}[y]===S})?[...i,f,p]:i},[]);return Wb(e,n,u,a?.class,a?.className)};function Yb(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=Yb(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Kb(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=Yb(e))&&(o&&(o+=" "),o+=t);return o}var Rw=(e,t)=>{let a=new Array(e.length+t.length);for(let o=0;o<e.length;o++)a[o]=e[o];for(let o=0;o<t.length;o++)a[e.length+o]=t[o];return a},Aw=(e,t)=>({classGroupId:e,validator:t}),tx=(e=new Map,t=null,a)=>({nextPart:e,validators:t,classGroupId:a});var Zb=[],Tw="arbitrary..",Ew=e=>{let t=Mw(e),{conflictingClassGroups:a,conflictingClassGroupModifiers:o}=e;return{getClassGroupId:n=>{if(n.startsWith("[")&&n.endsWith("]"))return Dw(n);let s=n.split("-"),u=s[0]===""&&s.length>1?1:0;return ax(s,u,t)},getConflictingClassGroupIds:(n,s)=>{if(s){let u=o[n],i=a[n];return u?i?Rw(i,u):u:i||Zb}return a[n]||Zb}}},ax=(e,t,a)=>{if(e.length-t===0)return a.classGroupId;let r=e[t],l=a.nextPart.get(r);if(l){let i=ax(e,t+1,l);if(i)return i}let n=a.validators;if(n===null)return;let s=t===0?e.join("-"):e.slice(t).join("-"),u=n.length;for(let i=0;i<u;i++){let d=n[i];if(d.validator(s))return d.classGroupId}},Dw=e=>e.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let t=e.slice(1,-1),a=t.indexOf(":"),o=t.slice(0,a);return o?Tw+o:void 0})(),Mw=e=>{let{theme:t,classGroups:a}=e;return Ow(a,t)},Ow=(e,t)=>{let a=tx();for(let o in e){let r=e[o];op(r,a,o,t)}return a},op=(e,t,a,o)=>{let r=e.length;for(let l=0;l<r;l++){let n=e[l];Bw(n,t,a,o)}},Bw=(e,t,a,o)=>{if(typeof e=="string"){Pw(e,t,a);return}if(typeof e=="function"){Nw(e,t,a,o);return}Uw(e,t,a,o)},Pw=(e,t,a)=>{let o=e===""?t:ox(t,e);o.classGroupId=a},Nw=(e,t,a,o)=>{if(qw(e)){op(e(o),t,a,o);return}t.validators===null&&(t.validators=[]),t.validators.push(Aw(a,e))},Uw=(e,t,a,o)=>{let r=Object.entries(e),l=r.length;for(let n=0;n<l;n++){let[s,u]=r[n];op(u,ox(t,s),a,o)}},ox=(e,t)=>{let a=e,o=t.split("-"),r=o.length;for(let l=0;l<r;l++){let n=o[l],s=a.nextPart.get(n);s||(s=tx(),a.nextPart.set(n,s)),a=s}return a},qw=e=>"isThemeGetter"in e&&e.isThemeGetter===!0,zw=e=>{if(e<1)return{get:()=>{},set:()=>{}};let t=0,a=Object.create(null),o=Object.create(null),r=(l,n)=>{a[l]=n,t++,t>e&&(t=0,o=a,a=Object.create(null))};return{get(l){let n=a[l];if(n!==void 0)return n;if((n=o[l])!==void 0)return r(l,n),n},set(l,n){l in a?a[l]=n:r(l,n)}}};var _w=[],Jb=(e,t,a,o,r)=>({modifiers:e,hasImportantModifier:t,baseClassName:a,maybePostfixModifierPosition:o,isExternal:r}),Hw=e=>{let{prefix:t,experimentalParseClassName:a}=e,o=r=>{let l=[],n=0,s=0,u=0,i,d=r.length;for(let y=0;y<d;y++){let S=r[y];if(n===0&&s===0){if(S===":"){l.push(r.slice(u,y)),u=y+1;continue}if(S==="/"){i=y;continue}}S==="["?n++:S==="]"?n--:S==="("?s++:S===")"&&s--}let f=l.length===0?r:r.slice(u),p=f,g=!1;f.endsWith("!")?(p=f.slice(0,-1),g=!0):f.startsWith("!")&&(p=f.slice(1),g=!0);let L=i&&i>u?i-u:void 0;return Jb(l,g,p,L)};if(t){let r=t+":",l=o;o=n=>n.startsWith(r)?l(n.slice(r.length)):Jb(_w,!1,n,void 0,!0)}if(a){let r=o;o=l=>a({className:l,parseClassName:r})}return o},Fw=e=>{let t=new Map;return e.orderSensitiveModifiers.forEach((a,o)=>{t.set(a,1e6+o)}),a=>{let o=[],r=[];for(let l=0;l<a.length;l++){let n=a[l],s=n[0]==="[",u=t.has(n);s||u?(r.length>0&&(r.sort(),o.push(...r),r=[]),o.push(n)):r.push(n)}return r.length>0&&(r.sort(),o.push(...r)),o}},Gw=e=>({cache:zw(e.cacheSize),parseClassName:Hw(e),sortModifiers:Fw(e),...Ew(e)}),Vw=/\s+/,jw=(e,t)=>{let{parseClassName:a,getClassGroupId:o,getConflictingClassGroupIds:r,sortModifiers:l}=t,n=[],s=e.trim().split(Vw),u="";for(let i=s.length-1;i>=0;i-=1){let d=s[i],{isExternal:f,modifiers:p,hasImportantModifier:g,baseClassName:L,maybePostfixModifierPosition:y}=a(d);if(f){u=d+(u.length>0?" "+u:u);continue}let S=!!y,c=o(S?L.substring(0,y):L);if(!c){if(!S){u=d+(u.length>0?" "+u:u);continue}if(c=o(L),!c){u=d+(u.length>0?" "+u:u);continue}S=!1}let m=p.length===0?"":p.length===1?p[0]:l(p).join(":"),h=g?m+"!":m,b=h+c;if(n.indexOf(b)>-1)continue;n.push(b);let v=r(c,S);for(let T=0;T<v.length;++T){let I=v[T];n.push(h+I)}u=d+(u.length>0?" "+u:u)}return u},Xw=(...e)=>{let t=0,a,o,r="";for(;t<e.length;)(a=e[t++])&&(o=rx(a))&&(r&&(r+=" "),r+=o);return r},rx=e=>{if(typeof e=="string")return e;let t,a="";for(let o=0;o<e.length;o++)e[o]&&(t=rx(e[o]))&&(a&&(a+=" "),a+=t);return a},Qw=(e,...t)=>{let a,o,r,l,n=u=>{let i=t.reduce((d,f)=>f(d),e());return a=Gw(i),o=a.cache.get,r=a.cache.set,l=s,s(u)},s=u=>{let i=o(u);if(i)return i;let d=jw(u,a);return r(u,d),d};return l=n,(...u)=>l(Xw(...u))},Ww=[],mt=e=>{let t=a=>a[e]||Ww;return t.isThemeGetter=!0,t},lx=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,nx=/^\((?:(\w[\w-]*):)?(.+)\)$/i,Yw=/^\d+\/\d+$/,Kw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,Zw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Jw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,$w=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,e1=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,un=e=>Yw.test(e),le=e=>!!e&&!Number.isNaN(Number(e)),nr=e=>!!e&&Number.isInteger(Number(e)),tp=e=>e.endsWith("%")&&le(e.slice(0,-1)),wo=e=>Kw.test(e),t1=()=>!0,a1=e=>Zw.test(e)&&!Jw.test(e),sx=()=>!1,o1=e=>$w.test(e),r1=e=>e1.test(e),l1=e=>!q(e)&&!z(e),n1=e=>cn(e,cx,sx),q=e=>lx.test(e),Qr=e=>cn(e,dx,a1),ap=e=>cn(e,d1,le),$b=e=>cn(e,ux,sx),s1=e=>cn(e,ix,r1),kc=e=>cn(e,fx,o1),z=e=>nx.test(e),_s=e=>dn(e,dx),u1=e=>dn(e,f1),ex=e=>dn(e,ux),i1=e=>dn(e,cx),c1=e=>dn(e,ix),yc=e=>dn(e,fx,!0),cn=(e,t,a)=>{let o=lx.exec(e);return o?o[1]?t(o[1]):a(o[2]):!1},dn=(e,t,a=!1)=>{let o=nx.exec(e);return o?o[1]?t(o[1]):a:!1},ux=e=>e==="position"||e==="percentage",ix=e=>e==="image"||e==="url",cx=e=>e==="length"||e==="size"||e==="bg-size",dx=e=>e==="length",d1=e=>e==="number",f1=e=>e==="family-name",fx=e=>e==="shadow";var m1=()=>{let e=mt("color"),t=mt("font"),a=mt("text"),o=mt("font-weight"),r=mt("tracking"),l=mt("leading"),n=mt("breakpoint"),s=mt("container"),u=mt("spacing"),i=mt("radius"),d=mt("shadow"),f=mt("inset-shadow"),p=mt("text-shadow"),g=mt("drop-shadow"),L=mt("blur"),y=mt("perspective"),S=mt("aspect"),c=mt("ease"),m=mt("animate"),h=()=>["auto","avoid","all","avoid-page","page","left","right","column"],b=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],v=()=>[...b(),z,q],T=()=>["auto","hidden","clip","visible","scroll"],I=()=>["auto","contain","none"],w=()=>[z,q,u],P=()=>[un,"full","auto",...w()],O=()=>[nr,"none","subgrid",z,q],N=()=>["auto",{span:["full",nr,z,q]},nr,z,q],se=()=>[nr,"auto",z,q],H=()=>["auto","min","max","fr",z,q],F=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],Z=()=>["start","end","center","stretch","center-safe","end-safe"],J=()=>["auto",...w()],He=()=>[un,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...w()],_=()=>[e,z,q],Fe=()=>[...b(),ex,$b,{position:[z,q]}],Ce=()=>["no-repeat",{repeat:["","x","y","space","round"]}],Y=()=>["auto","cover","contain",i1,n1,{size:[z,q]}],re=()=>[tp,_s,Qr],he=()=>["","none","full",i,z,q],xe=()=>["",le,_s,Qr],ae=()=>["solid","dashed","dotted","double"],G=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],j=()=>[le,tp,ex,$b],Me=()=>["","none",L,z,q],Dt=()=>["none",le,z,q],Mt=()=>["none",le,z,q],Lt=()=>[le,z,q],Ie=()=>[un,"full",...w()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[wo],breakpoint:[wo],color:[t1],container:[wo],"drop-shadow":[wo],ease:["in","out","in-out"],font:[l1],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[wo],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[wo],shadow:[wo],spacing:["px",le],text:[wo],"text-shadow":[wo],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",un,q,z,S]}],container:["container"],columns:[{columns:[le,q,z,s]}],"break-after":[{"break-after":h()}],"break-before":[{"break-before":h()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:v()}],overflow:[{overflow:T()}],"overflow-x":[{"overflow-x":T()}],"overflow-y":[{"overflow-y":T()}],overscroll:[{overscroll:I()}],"overscroll-x":[{"overscroll-x":I()}],"overscroll-y":[{"overscroll-y":I()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:P()}],"inset-x":[{"inset-x":P()}],"inset-y":[{"inset-y":P()}],start:[{start:P()}],end:[{end:P()}],top:[{top:P()}],right:[{right:P()}],bottom:[{bottom:P()}],left:[{left:P()}],visibility:["visible","invisible","collapse"],z:[{z:[nr,"auto",z,q]}],basis:[{basis:[un,"full","auto",s,...w()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[le,un,"auto","initial","none",q]}],grow:[{grow:["",le,z,q]}],shrink:[{shrink:["",le,z,q]}],order:[{order:[nr,"first","last","none",z,q]}],"grid-cols":[{"grid-cols":O()}],"col-start-end":[{col:N()}],"col-start":[{"col-start":se()}],"col-end":[{"col-end":se()}],"grid-rows":[{"grid-rows":O()}],"row-start-end":[{row:N()}],"row-start":[{"row-start":se()}],"row-end":[{"row-end":se()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":H()}],"auto-rows":[{"auto-rows":H()}],gap:[{gap:w()}],"gap-x":[{"gap-x":w()}],"gap-y":[{"gap-y":w()}],"justify-content":[{justify:[...F(),"normal"]}],"justify-items":[{"justify-items":[...Z(),"normal"]}],"justify-self":[{"justify-self":["auto",...Z()]}],"align-content":[{content:["normal",...F()]}],"align-items":[{items:[...Z(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...Z(),{baseline:["","last"]}]}],"place-content":[{"place-content":F()}],"place-items":[{"place-items":[...Z(),"baseline"]}],"place-self":[{"place-self":["auto",...Z()]}],p:[{p:w()}],px:[{px:w()}],py:[{py:w()}],ps:[{ps:w()}],pe:[{pe:w()}],pt:[{pt:w()}],pr:[{pr:w()}],pb:[{pb:w()}],pl:[{pl:w()}],m:[{m:J()}],mx:[{mx:J()}],my:[{my:J()}],ms:[{ms:J()}],me:[{me:J()}],mt:[{mt:J()}],mr:[{mr:J()}],mb:[{mb:J()}],ml:[{ml:J()}],"space-x":[{"space-x":w()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":w()}],"space-y-reverse":["space-y-reverse"],size:[{size:He()}],w:[{w:[s,"screen",...He()]}],"min-w":[{"min-w":[s,"screen","none",...He()]}],"max-w":[{"max-w":[s,"screen","none","prose",{screen:[n]},...He()]}],h:[{h:["screen","lh",...He()]}],"min-h":[{"min-h":["screen","lh","none",...He()]}],"max-h":[{"max-h":["screen","lh",...He()]}],"font-size":[{text:["base",a,_s,Qr]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[o,z,ap]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",tp,q]}],"font-family":[{font:[u1,q,t]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[r,z,q]}],"line-clamp":[{"line-clamp":[le,"none",z,ap]}],leading:[{leading:[l,...w()]}],"list-image":[{"list-image":["none",z,q]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",z,q]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:_()}],"text-color":[{text:_()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...ae(),"wavy"]}],"text-decoration-thickness":[{decoration:[le,"from-font","auto",z,Qr]}],"text-decoration-color":[{decoration:_()}],"underline-offset":[{"underline-offset":[le,"auto",z,q]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:w()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",z,q]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",z,q]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:Fe()}],"bg-repeat":[{bg:Ce()}],"bg-size":[{bg:Y()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},nr,z,q],radial:["",z,q],conic:[nr,z,q]},c1,s1]}],"bg-color":[{bg:_()}],"gradient-from-pos":[{from:re()}],"gradient-via-pos":[{via:re()}],"gradient-to-pos":[{to:re()}],"gradient-from":[{from:_()}],"gradient-via":[{via:_()}],"gradient-to":[{to:_()}],rounded:[{rounded:he()}],"rounded-s":[{"rounded-s":he()}],"rounded-e":[{"rounded-e":he()}],"rounded-t":[{"rounded-t":he()}],"rounded-r":[{"rounded-r":he()}],"rounded-b":[{"rounded-b":he()}],"rounded-l":[{"rounded-l":he()}],"rounded-ss":[{"rounded-ss":he()}],"rounded-se":[{"rounded-se":he()}],"rounded-ee":[{"rounded-ee":he()}],"rounded-es":[{"rounded-es":he()}],"rounded-tl":[{"rounded-tl":he()}],"rounded-tr":[{"rounded-tr":he()}],"rounded-br":[{"rounded-br":he()}],"rounded-bl":[{"rounded-bl":he()}],"border-w":[{border:xe()}],"border-w-x":[{"border-x":xe()}],"border-w-y":[{"border-y":xe()}],"border-w-s":[{"border-s":xe()}],"border-w-e":[{"border-e":xe()}],"border-w-t":[{"border-t":xe()}],"border-w-r":[{"border-r":xe()}],"border-w-b":[{"border-b":xe()}],"border-w-l":[{"border-l":xe()}],"divide-x":[{"divide-x":xe()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":xe()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...ae(),"hidden","none"]}],"divide-style":[{divide:[...ae(),"hidden","none"]}],"border-color":[{border:_()}],"border-color-x":[{"border-x":_()}],"border-color-y":[{"border-y":_()}],"border-color-s":[{"border-s":_()}],"border-color-e":[{"border-e":_()}],"border-color-t":[{"border-t":_()}],"border-color-r":[{"border-r":_()}],"border-color-b":[{"border-b":_()}],"border-color-l":[{"border-l":_()}],"divide-color":[{divide:_()}],"outline-style":[{outline:[...ae(),"none","hidden"]}],"outline-offset":[{"outline-offset":[le,z,q]}],"outline-w":[{outline:["",le,_s,Qr]}],"outline-color":[{outline:_()}],shadow:[{shadow:["","none",d,yc,kc]}],"shadow-color":[{shadow:_()}],"inset-shadow":[{"inset-shadow":["none",f,yc,kc]}],"inset-shadow-color":[{"inset-shadow":_()}],"ring-w":[{ring:xe()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:_()}],"ring-offset-w":[{"ring-offset":[le,Qr]}],"ring-offset-color":[{"ring-offset":_()}],"inset-ring-w":[{"inset-ring":xe()}],"inset-ring-color":[{"inset-ring":_()}],"text-shadow":[{"text-shadow":["none",p,yc,kc]}],"text-shadow-color":[{"text-shadow":_()}],opacity:[{opacity:[le,z,q]}],"mix-blend":[{"mix-blend":[...G(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":G()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[le]}],"mask-image-linear-from-pos":[{"mask-linear-from":j()}],"mask-image-linear-to-pos":[{"mask-linear-to":j()}],"mask-image-linear-from-color":[{"mask-linear-from":_()}],"mask-image-linear-to-color":[{"mask-linear-to":_()}],"mask-image-t-from-pos":[{"mask-t-from":j()}],"mask-image-t-to-pos":[{"mask-t-to":j()}],"mask-image-t-from-color":[{"mask-t-from":_()}],"mask-image-t-to-color":[{"mask-t-to":_()}],"mask-image-r-from-pos":[{"mask-r-from":j()}],"mask-image-r-to-pos":[{"mask-r-to":j()}],"mask-image-r-from-color":[{"mask-r-from":_()}],"mask-image-r-to-color":[{"mask-r-to":_()}],"mask-image-b-from-pos":[{"mask-b-from":j()}],"mask-image-b-to-pos":[{"mask-b-to":j()}],"mask-image-b-from-color":[{"mask-b-from":_()}],"mask-image-b-to-color":[{"mask-b-to":_()}],"mask-image-l-from-pos":[{"mask-l-from":j()}],"mask-image-l-to-pos":[{"mask-l-to":j()}],"mask-image-l-from-color":[{"mask-l-from":_()}],"mask-image-l-to-color":[{"mask-l-to":_()}],"mask-image-x-from-pos":[{"mask-x-from":j()}],"mask-image-x-to-pos":[{"mask-x-to":j()}],"mask-image-x-from-color":[{"mask-x-from":_()}],"mask-image-x-to-color":[{"mask-x-to":_()}],"mask-image-y-from-pos":[{"mask-y-from":j()}],"mask-image-y-to-pos":[{"mask-y-to":j()}],"mask-image-y-from-color":[{"mask-y-from":_()}],"mask-image-y-to-color":[{"mask-y-to":_()}],"mask-image-radial":[{"mask-radial":[z,q]}],"mask-image-radial-from-pos":[{"mask-radial-from":j()}],"mask-image-radial-to-pos":[{"mask-radial-to":j()}],"mask-image-radial-from-color":[{"mask-radial-from":_()}],"mask-image-radial-to-color":[{"mask-radial-to":_()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":b()}],"mask-image-conic-pos":[{"mask-conic":[le]}],"mask-image-conic-from-pos":[{"mask-conic-from":j()}],"mask-image-conic-to-pos":[{"mask-conic-to":j()}],"mask-image-conic-from-color":[{"mask-conic-from":_()}],"mask-image-conic-to-color":[{"mask-conic-to":_()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:Fe()}],"mask-repeat":[{mask:Ce()}],"mask-size":[{mask:Y()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",z,q]}],filter:[{filter:["","none",z,q]}],blur:[{blur:Me()}],brightness:[{brightness:[le,z,q]}],contrast:[{contrast:[le,z,q]}],"drop-shadow":[{"drop-shadow":["","none",g,yc,kc]}],"drop-shadow-color":[{"drop-shadow":_()}],grayscale:[{grayscale:["",le,z,q]}],"hue-rotate":[{"hue-rotate":[le,z,q]}],invert:[{invert:["",le,z,q]}],saturate:[{saturate:[le,z,q]}],sepia:[{sepia:["",le,z,q]}],"backdrop-filter":[{"backdrop-filter":["","none",z,q]}],"backdrop-blur":[{"backdrop-blur":Me()}],"backdrop-brightness":[{"backdrop-brightness":[le,z,q]}],"backdrop-contrast":[{"backdrop-contrast":[le,z,q]}],"backdrop-grayscale":[{"backdrop-grayscale":["",le,z,q]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[le,z,q]}],"backdrop-invert":[{"backdrop-invert":["",le,z,q]}],"backdrop-opacity":[{"backdrop-opacity":[le,z,q]}],"backdrop-saturate":[{"backdrop-saturate":[le,z,q]}],"backdrop-sepia":[{"backdrop-sepia":["",le,z,q]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":w()}],"border-spacing-x":[{"border-spacing-x":w()}],"border-spacing-y":[{"border-spacing-y":w()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",z,q]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[le,"initial",z,q]}],ease:[{ease:["linear","initial",c,z,q]}],delay:[{delay:[le,z,q]}],animate:[{animate:["none",m,z,q]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[y,z,q]}],"perspective-origin":[{"perspective-origin":v()}],rotate:[{rotate:Dt()}],"rotate-x":[{"rotate-x":Dt()}],"rotate-y":[{"rotate-y":Dt()}],"rotate-z":[{"rotate-z":Dt()}],scale:[{scale:Mt()}],"scale-x":[{"scale-x":Mt()}],"scale-y":[{"scale-y":Mt()}],"scale-z":[{"scale-z":Mt()}],"scale-3d":["scale-3d"],skew:[{skew:Lt()}],"skew-x":[{"skew-x":Lt()}],"skew-y":[{"skew-y":Lt()}],transform:[{transform:[z,q,"","none","gpu","cpu"]}],"transform-origin":[{origin:v()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Ie()}],"translate-x":[{"translate-x":Ie()}],"translate-y":[{"translate-y":Ie()}],"translate-z":[{"translate-z":Ie()}],"translate-none":["translate-none"],accent:[{accent:_()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:_()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",z,q]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":w()}],"scroll-mx":[{"scroll-mx":w()}],"scroll-my":[{"scroll-my":w()}],"scroll-ms":[{"scroll-ms":w()}],"scroll-me":[{"scroll-me":w()}],"scroll-mt":[{"scroll-mt":w()}],"scroll-mr":[{"scroll-mr":w()}],"scroll-mb":[{"scroll-mb":w()}],"scroll-ml":[{"scroll-ml":w()}],"scroll-p":[{"scroll-p":w()}],"scroll-px":[{"scroll-px":w()}],"scroll-py":[{"scroll-py":w()}],"scroll-ps":[{"scroll-ps":w()}],"scroll-pe":[{"scroll-pe":w()}],"scroll-pt":[{"scroll-pt":w()}],"scroll-pr":[{"scroll-pr":w()}],"scroll-pb":[{"scroll-pb":w()}],"scroll-pl":[{"scroll-pl":w()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",z,q]}],fill:[{fill:["none",..._()]}],"stroke-w":[{stroke:[le,_s,Qr,ap]}],stroke:[{stroke:["none",..._()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}};var mx=Qw(m1);function ut(...e){return mx(Kb(e))}var px=M(ne(),1),p1=gc("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function K({className:e,variant:t,size:a,asChild:o=!1,...r}){return(0,px.jsx)(o?hc:"button",{"data-slot":"button",className:ut(p1({variant:t,size:a,className:e})),...r})}var hx=M(ne(),1);function _a({className:e,type:t,...a}){return(0,hx.jsx)("input",{type:t,"data-slot":"input",className:ut("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",e),...a})}function Hs(e,t){return function(){return e.apply(t,arguments)}}var{toString:h1}=Object.prototype,{getPrototypeOf:fn}=Object,{iterator:Gs,toStringTag:yx}=Symbol,bc=(({hasOwnProperty:e})=>(t,a)=>e.call(t,a))(Object.prototype),Fs=(e,t)=>{let a=e,o=[];for(;a!=null&&a!==Object.prototype;){if(o.indexOf(a)!==-1)return!1;if(o.push(a),bc(a,t))return!0;a=fn(a)}return!1},g1=(e,t)=>e!=null&&Fs(e,t)?e[t]:void 0,lp=(e=>t=>{let a=h1.call(t);return e[a]||(e[a]=a.slice(8,-1).toLowerCase())})(Object.create(null)),Aa=e=>(e=e.toLowerCase(),t=>lp(t)===e),xc=e=>t=>typeof t===e,{isArray:Yr}=Array,Kr=xc("undefined");function mn(e){return e!==null&&!Kr(e)&&e.constructor!==null&&!Kr(e.constructor)&&ea(e.constructor.isBuffer)&&e.constructor.isBuffer(e)}var vx=Aa("ArrayBuffer");function k1(e){let t;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?t=ArrayBuffer.isView(e):t=e&&e.buffer&&vx(e.buffer),t}var y1=xc("string"),ea=xc("function"),bx=xc("number"),pn=e=>e!==null&&typeof e=="object",v1=e=>e===!0||e===!1,vc=e=>{if(!pn(e))return!1;let t=fn(e);return(t===null||t===Object.prototype||fn(t)===null)&&!Fs(e,yx)&&!Fs(e,Gs)},b1=e=>{if(!pn(e)||mn(e))return!1;try{return Object.keys(e).length===0&&Object.getPrototypeOf(e)===Object.prototype}catch{return!1}},x1=Aa("Date"),S1=Aa("File"),L1=e=>!!(e&&typeof e.uri<"u"),C1=e=>e&&typeof e.getParts<"u",I1=Aa("Blob"),w1=Aa("FileList"),R1=Aa("Set"),A1=e=>pn(e)&&ea(e.pipe);function T1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var gx=T1(),kx=typeof gx.FormData<"u"?gx.FormData:void 0,E1=e=>{if(!e)return!1;if(kx&&e instanceof kx)return!0;let t=fn(e);if(!t||t===Object.prototype||!ea(e.append))return!1;let a=lp(e);return a==="formdata"||a==="object"&&ea(e.toString)&&e.toString()==="[object FormData]"},D1=Aa("URLSearchParams"),[M1,O1,B1,P1]=["ReadableStream","Request","Response","Headers"].map(Aa),N1=e=>e.trim?e.trim():e.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Vs(e,t,{allOwnKeys:a=!1}={}){if(e===null||typeof e>"u")return;let o,r;if(typeof e!="object"&&(e=[e]),Yr(e))for(o=0,r=e.length;o<r;o++)t.call(null,e[o],o,e);else{if(mn(e))return;let l=a?Object.getOwnPropertyNames(e):Object.keys(e),n=l.length,s;for(o=0;o<n;o++)s=l[o],t.call(null,e[s],s,e)}}function xx(e,t){if(mn(e))return null;t=t.toLowerCase();let a=Object.keys(e),o=a.length,r;for(;o-- >0;)if(r=a[o],t===r.toLowerCase())return r;return null}var Wr=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,Sx=e=>!Kr(e)&&e!==Wr;function rp(...e){let{caseless:t,skipUndefined:a}=Sx(this)&&this||{},o={},r=(l,n)=>{if(n==="__proto__"||n==="constructor"||n==="prototype")return;let s=t&&typeof n=="string"&&xx(o,n)||n,u=bc(o,s)?o[s]:void 0;vc(u)&&vc(l)?o[s]=rp(u,l):vc(l)?o[s]=rp({},l):Yr(l)?o[s]=l.slice():(!a||!Kr(l))&&(o[s]=l)};for(let l=0,n=e.length;l<n;l++){let s=e[l];if(!s||mn(s)||(Vs(s,r),typeof s!="object"||Yr(s)))continue;let u=Object.getOwnPropertySymbols(s);for(let i=0;i<u.length;i++){let d=u[i];W1.call(s,d)&&r(s[d],d)}}return o}var U1=(e,t,a,{allOwnKeys:o}={})=>(Vs(t,(r,l)=>{a&&ea(r)?Object.defineProperty(e,l,{__proto__:null,value:Hs(r,a),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(e,l,{__proto__:null,value:r,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:o}),e),q1=e=>(e.charCodeAt(0)===65279&&(e=e.slice(1)),e),z1=(e,t,a,o)=>{e.prototype=Object.create(t.prototype,o),Object.defineProperty(e.prototype,"constructor",{__proto__:null,value:e,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(e,"super",{__proto__:null,value:t.prototype}),a&&Object.assign(e.prototype,a)},_1=(e,t,a,o)=>{let r,l,n,s={};if(t=t||{},e==null)return t;do{for(r=Object.getOwnPropertyNames(e),l=r.length;l-- >0;)n=r[l],(!o||o(n,e,t))&&!s[n]&&(t[n]=e[n],s[n]=!0);e=a!==!1&&fn(e)}while(e&&(!a||a(e,t))&&e!==Object.prototype);return t},H1=(e,t,a)=>{e=String(e),(a===void 0||a>e.length)&&(a=e.length),a-=t.length;let o=e.indexOf(t,a);return o!==-1&&o===a},F1=e=>{if(!e)return null;if(Yr(e))return e;let t=e.length;if(!bx(t))return null;let a=new Array(t);for(;t-- >0;)a[t]=e[t];return a},G1=(e=>t=>e&&t instanceof e)(typeof Uint8Array<"u"&&fn(Uint8Array)),V1=(e,t)=>{let o=(e&&e[Gs]).call(e),r;for(;(r=o.next())&&!r.done;){let l=r.value;t.call(e,l[0],l[1])}},j1=(e,t)=>{let a,o=[];for(;(a=e.exec(t))!==null;)o.push(a);return o},X1=Aa("HTMLFormElement"),Q1=e=>e.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(a,o,r){return o.toUpperCase()+r}),{propertyIsEnumerable:W1}=Object.prototype,Y1=Aa("RegExp"),Lx=(e,t)=>{let a=Object.getOwnPropertyDescriptors(e),o={};Vs(a,(r,l)=>{let n;(n=t(r,l,e))!==!1&&(o[l]=n||r)}),Object.defineProperties(e,o)},K1=e=>{Lx(e,(t,a)=>{if(ea(e)&&["arguments","caller","callee"].includes(a))return!1;let o=e[a];if(ea(o)){if(t.enumerable=!1,"writable"in t){t.writable=!1;return}t.set||(t.set=()=>{throw Error("Can not rewrite read-only method '"+a+"'")})}})},Z1=(e,t)=>{let a={},o=r=>{r.forEach(l=>{a[l]=!0})};return Yr(e)?o(e):o(String(e).split(t)),a},J1=()=>{},$1=(e,t)=>e!=null&&Number.isFinite(e=+e)?e:t;function eR(e){return!!(e&&ea(e.append)&&e[yx]==="FormData"&&e[Gs])}var tR=e=>{let t=new WeakSet,a=o=>{if(pn(o)){if(t.has(o))return;if(mn(o))return o;if(!("toJSON"in o)){t.add(o);let r;if(R1(o)){r=[];for(let l of o){let n=a(l);!Kr(n)&&r.push(n)}}else r=Yr(o)?[]:{},Vs(o,(l,n)=>{let s=a(l);!Kr(s)&&(r[n]=s)});return t.delete(o),r}}return o};return a(e)},aR=Aa("AsyncFunction"),oR=e=>e&&(pn(e)||ea(e))&&ea(e.then)&&ea(e.catch),Cx=((e,t)=>e?setImmediate:t?((a,o)=>(Wr.addEventListener("message",({source:r,data:l})=>{r===Wr&&l===a&&o.length&&o.shift()()},!1),r=>{o.push(r),Wr.postMessage(a,"*")}))(`axios@${Math.random()}`,[]):a=>setTimeout(a))(typeof setImmediate=="function",ea(Wr.postMessage)),rR=typeof queueMicrotask<"u"?queueMicrotask.bind(Wr):typeof process<"u"&&process.nextTick||Cx,Ix=e=>e!=null&&ea(e[Gs]),lR=e=>e!=null&&Fs(e,Gs)&&Ix(e),k={isArray:Yr,isArrayBuffer:vx,isBuffer:mn,isFormData:E1,isArrayBufferView:k1,isString:y1,isNumber:bx,isBoolean:v1,isObject:pn,isPlainObject:vc,isEmptyObject:b1,isReadableStream:M1,isRequest:O1,isResponse:B1,isHeaders:P1,isUndefined:Kr,isDate:x1,isFile:S1,isReactNativeBlob:L1,isReactNative:C1,isBlob:I1,isRegExp:Y1,isFunction:ea,isStream:A1,isURLSearchParams:D1,isTypedArray:G1,isFileList:w1,forEach:Vs,merge:rp,extend:U1,trim:N1,stripBOM:q1,inherits:z1,toFlatObject:_1,kindOf:lp,kindOfTest:Aa,endsWith:H1,toArray:F1,forEachEntry:V1,matchAll:j1,isHTMLForm:X1,hasOwnProperty:bc,hasOwnProp:bc,hasOwnInPrototypeChain:Fs,getSafeProp:g1,reduceDescriptors:Lx,freezeMethods:K1,toObjectSet:Z1,toCamelCase:Q1,noop:J1,toFiniteNumber:$1,findKey:xx,global:Wr,isContextDefined:Sx,isSpecCompliantForm:eR,toJSONObject:tR,isAsyncFn:aR,isThenable:oR,setImmediate:Cx,asap:rR,isIterable:Ix,isSafeIterable:lR};var nR=k.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),wx=e=>{let t={},a,o,r;return e&&e.split(`
`).forEach(function(n){r=n.indexOf(":"),a=n.substring(0,r).trim().toLowerCase(),o=n.substring(r+1).trim();let s=k.hasOwnProp(t,a);!a||s&&k.hasOwnProp(nR,a)||(a==="set-cookie"?s?t[a].push(o):t[a]=[o]:t[a]=s?t[a]+", "+o:o)}),t};function sR(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}var uR=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),iR=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function np(e,t){return k.isArray(e)?e.map(a=>np(a,t)):sR(String(e).replace(t,""))}var Rx=e=>np(e,uR),cR=e=>np(e,iR);function Sc(e){let t=Object.create(null);return k.forEach(e.toJSON(),(a,o)=>{t[o]=cR(a)}),t}var Ax=Symbol("internals");function js(e){return e&&String(e).trim().toLowerCase()}function Lc(e){return e===!1||e==null?e:k.isArray(e)?e.map(Lc):Rx(String(e))}function dR(e){let t=Object.create(null),a=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,o;for(;o=a.exec(e);)t[o[1]]=o[2];return t}var fR=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function sp(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}function mR(e){let t=e.length-1;if(t<1||e.charCodeAt(0)!==34||e.charCodeAt(t)!==34)return e;let a="";for(let o=1;o<t;o++){let r=e.charCodeAt(o);if(r===34||r===92&&(o+=1,o>=t))return e;a+=e[o]}return a}function pR(e){let t=Object.create(null),a=String(e),o=0,r=!1,l=!1;function n(s){let u=sp(a.slice(o,s)),i=u.indexOf("=");if(i<1)return;let d=sp(u.slice(0,i));if(!fR.test(d))return;let f=d.toLowerCase();if(f==="__proto__"||f==="constructor"||f==="prototype")return;let p=sp(u.slice(i+1));t[f]=mR(p)}for(let s=0;s<a.length;s++){let u=a.charCodeAt(s);r?l?l=!1:u===92?l=!0:u===34&&(r=!1):u===34?r=!0:(u===44||u===59)&&(n(s),o=s+1)}return n(a.length),t}var hR=e=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(e.trim());function up(e,t,a,o,r){if(k.isFunction(o))return o.call(this,t,a);if(r&&(t=a),!!k.isString(t)){if(k.isString(o))return t.indexOf(o)!==-1;if(k.isRegExp(o))return o.test(t)}}function gR(e){return e.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(t,a,o)=>a.toUpperCase()+o)}function kR(e,t){let a=k.toCamelCase(" "+t);["get","set","has"].forEach(o=>{Object.defineProperty(e,o+a,{__proto__:null,value:function(r,l,n){return this[o].call(this,t,r,l,n)},configurable:!0})})}var hn=class{constructor(t){t&&this.set(t)}set(t,a,o){let r=this;function l(s,u,i){let d=js(u);if(!d)return;let f=k.findKey(r,d);(!f||r[f]===void 0||i===!0||i===void 0&&r[f]!==!1)&&(r[f||u]=Lc(s))}let n=(s,u)=>k.forEach(s,(i,d)=>l(i,d,u));if(k.isPlainObject(t)||t instanceof this.constructor)n(t,a);else if(k.isString(t)&&(t=t.trim())&&!hR(t))n(wx(t),a);else if(k.isObject(t)&&k.isSafeIterable(t)){let s=Object.create(null),u,i;for(let d of t){if(!k.isArray(d))throw new TypeError("Object iterator must return a key-value pair");i=d[0],k.hasOwnProp(s,i)?(u=s[i],s[i]=k.isArray(u)?[...u,d[1]]:[u,d[1]]):s[i]=d[1]}n(s,a)}else t!=null&&l(a,t,o);return this}get(t,a){if(t=js(t),t){let o=k.findKey(this,t);if(o){let r=this[o];if(!a)return r;if(a===!0)return dR(r);if(k.isFunction(a))return a.call(this,r,o);if(k.isRegExp(a))return a.exec(r);throw new TypeError("parser must be boolean|regexp|function")}}}has(t,a){if(t=js(t),t){let o=k.findKey(this,t);return!!(o&&this[o]!==void 0&&(!a||up(this,this[o],o,a)))}return!1}delete(t,a){let o=this,r=!1;function l(n){if(n=js(n),n){let s=k.findKey(o,n);s&&(!a||up(o,o[s],s,a))&&(delete o[s],r=!0)}}return k.isArray(t)?t.forEach(l):l(t),r}clear(t){let a=Object.keys(this),o=a.length,r=!1;for(;o--;){let l=a[o];(!t||up(this,this[l],l,t,!0))&&(delete this[l],r=!0)}return r}normalize(t){let a=this,o={};return k.forEach(this,(r,l)=>{let n=k.findKey(o,l);if(n){a[n]=Lc(r),delete a[l];return}let s=t?gR(l):String(l).trim();s!==l&&delete a[l],a[s]=Lc(r),o[s]=!0}),this}concat(...t){return this.constructor.concat(this,...t)}toJSON(t){let a=Object.create(null);return k.forEach(this,(o,r)=>{o!=null&&o!==!1&&(a[r]=t&&k.isArray(o)?o.join(", "):o)}),a}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([t,a])=>t+": "+a).join(`
`)}getSetCookie(){let t=this.get("set-cookie");return k.isArray(t)?t:t==null||t===!1?[]:[t]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(t){return t instanceof this?t:new this(t)}static parseParameters(t){return pR(t)}static concat(t,...a){let o=new this(t);return a.forEach(r=>o.set(r)),o}static accessor(t){let o=(this[Ax]=this[Ax]={accessors:{}}).accessors,r=this.prototype;function l(n){let s=js(n);o[s]||(kR(r,n),o[s]=!0)}return k.isArray(t)?t.forEach(l):l(t),this}};hn.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);k.reduceDescriptors(hn.prototype,({value:e},t)=>{let a=t[0].toUpperCase()+t.slice(1);return{get:()=>e,set(o){this[a]=o}}});k.freezeMethods(hn);var Ze=hn;var Xs="[REDACTED ****]";function yR(e){if(k.hasOwnProp(e,"toJSON"))return!0;let t=Object.getPrototypeOf(e);for(;t&&t!==Object.prototype;){if(k.hasOwnProp(t,"toJSON"))return!0;t=Object.getPrototypeOf(t)}return!1}function vR(e,t){let a=new Set(t.map(l=>String(l).toLowerCase())),o=[],r=l=>{if(l===null||typeof l!="object"||k.isBuffer(l))return l;if(o.indexOf(l)!==-1)return;l instanceof Ze&&(l=l.toJSON()),o.push(l);let n;if(k.isArray(l))n=[],l.forEach((s,u)=>{let i=r(s);k.isUndefined(i)||(n[u]=i)});else{if(!k.isPlainObject(l)&&yR(l))return o.pop(),l;n=Object.create(null);for(let[s,u]of Object.entries(l)){let i=a.has(s.toLowerCase())?Xs:r(u);k.isUndefined(i)||(n[s]=i)}}return o.pop(),n};return r(e)}function Tx(e){try{return String(e)}catch{return""}}function bR(e){return e.errors.map(a=>{try{return a&&a.message?Tx(a.message):Tx(a)}catch{return""}}).filter(Boolean).join("; ")||e.name||"AggregateError"}var Et=class e extends Error{static from(t,a,o,r,l,n){let s=t.message;!s&&k.isArray(t.errors)&&t.errors.length&&(s=bR(t));let u=new e(s,a||t.code,o,r,l);return Object.defineProperty(u,"cause",{__proto__:null,value:t,writable:!0,enumerable:!1,configurable:!0}),u.name=t.name,t.status!=null&&u.status==null&&(u.status=t.status),n&&Object.assign(u,n),u}constructor(t,a,o,r,l){super(t),Object.defineProperty(this,"message",{__proto__:null,value:t,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,a&&(this.code=a),o&&(this.config=o),r&&(this.request=r),l&&(this.response=l,this.status=l.status)}toJSON(){let t=this.config,a=t&&k.hasOwnProp(t,"redact")?t.redact:void 0,o=k.isArray(a)&&a.length>0?vR(t,a):k.toJSONObject(t);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:o,code:this.code,status:this.status}}};Et.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";Et.ERR_BAD_OPTION="ERR_BAD_OPTION";Et.ECONNABORTED="ECONNABORTED";Et.ETIMEDOUT="ETIMEDOUT";Et.ECONNREFUSED="ECONNREFUSED";Et.ERR_NETWORK="ERR_NETWORK";Et.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";Et.ERR_DEPRECATED="ERR_DEPRECATED";Et.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";Et.ERR_BAD_REQUEST="ERR_BAD_REQUEST";Et.ERR_CANCELED="ERR_CANCELED";Et.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";Et.ERR_INVALID_URL="ERR_INVALID_URL";Et.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var B=Et;var sr=null;var dp=100;function cp(e){return k.isPlainObject(e)||k.isArray(e)}function Ex(e){return k.endsWith(e,"[]")?e.slice(0,-2):e}function ip(e,t,a){return e?e.concat(t).map(function(r,l){return r=Ex(r),!a&&l?"["+r+"]":r}).join(a?".":""):t}function xR(e){return k.isArray(e)&&!e.some(cp)}var SR=k.toFlatObject(k,{},null,function(t){return/^is[A-Z]/.test(t)});function LR(e,t,a){if(!k.isObject(e))throw new TypeError("target must be an object");t=t||new(sr||FormData),a=k.toFlatObject(a,{metaTokens:!0,dots:!1,indexes:!1},!1,function(m,h){return!k.isUndefined(h[m])});let o=a.metaTokens,r=a.visitor||L,l=a.dots,n=a.indexes,s=a.Blob||typeof Blob<"u"&&Blob,u=a.maxDepth===void 0?dp:a.maxDepth,i=s&&k.isSpecCompliantForm(t),d=[];if(!k.isFunction(r))throw new TypeError("visitor must be a function");function f(c){if(c===null)return"";if(k.isDate(c))return c.toISOString();if(k.isBoolean(c))return c.toString();if(!i&&k.isBlob(c))throw new B("Blob is not supported. Use a Buffer instead.");if(k.isArrayBuffer(c)||k.isTypedArray(c)){if(i&&typeof s=="function")return new s([c]);if(sr&&sr.isBufferAvailable())return sr.from(c);throw new B("Blob is not supported. Use a Buffer instead.",B.ERR_NOT_SUPPORT)}return c}function p(c){if(c>u)throw new B("Object is too deeply nested ("+c+" levels). Max depth: "+u,B.ERR_FORM_DATA_DEPTH_EXCEEDED)}function g(c,m){if(u===1/0)return JSON.stringify(c);let h=[];return JSON.stringify(c,function(v,T){if(!k.isObject(T))return T;for(;h.length&&h[h.length-1]!==this;)h.pop();return h.push(T),p(m+h.length-1),T})}function L(c,m,h){let b=c;if(k.isReactNative(t)&&k.isReactNativeBlob(c))return t.append(ip(h,m,l),f(c)),!1;if(c&&!h&&typeof c=="object"){if(k.endsWith(m,"{}"))m=o?m:m.slice(0,-2),c=g(c,1);else if(k.isArray(c)&&xR(c)||(k.isFileList(c)||k.endsWith(m,"[]"))&&(b=k.toArray(c)))return m=Ex(m),b.forEach(function(T,I){!(k.isUndefined(T)||T===null)&&t.append(n===!0?ip([m],I,l):n===null?m:m+"[]",f(T))}),!1}return cp(c)?!0:(t.append(ip(h,m,l),f(c)),!1)}let y=Object.assign(SR,{defaultVisitor:L,convertValue:f,isVisitable:cp});function S(c,m,h=0){if(!k.isUndefined(c)){if(p(h),d.indexOf(c)!==-1)throw new Error("Circular reference detected in "+m.join("."));d.push(c),k.forEach(c,function(v,T){(!(k.isUndefined(v)||v===null)&&r.call(t,v,k.isString(T)?T.trim():T,m,y))===!0&&S(v,m?m.concat(T):[T],h+1)}),d.pop()}}if(!k.isObject(e))throw new TypeError("data must be an object");return S(e),t}var ur=LR;function Dx(e){let t={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(e).replace(/[!'()~]|%20/g,function(o){return t[o]})}function Mx(e,t){this._pairs=[],e&&ur(e,this,t)}var Ox=Mx.prototype;Ox.append=function(t,a){this._pairs.push([t,a])};Ox.toString=function(t){let a=t?o=>t.call(this,o,Dx):Dx;return this._pairs.map(function(r){return a(r[0])+"="+a(r[1])},"").join("&")};var Cc=Mx;function CR(e){return encodeURIComponent(e).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function Qs(e,t,a){if(!t)return e;e=e||"";let o=k.isFunction(a)?{serialize:a}:a,r=k.getSafeProp(o,"encode")||CR,l=k.getSafeProp(o,"serialize"),n;if(l?n=l(t,o):n=k.isURLSearchParams(t)?t.toString():new Cc(t,o).toString(r),n){let s=e.indexOf("#");s!==-1&&(e=e.slice(0,s)),e+=(e.indexOf("?")===-1?"?":"&")+n}return e}var fp=class{constructor(){this.handlers=[]}use(t,a,o){return this.handlers.push({fulfilled:t,rejected:a,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(t){this.handlers[t]&&(this.handlers[t]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(t){k.forEach(this.handlers,function(o){o!==null&&t(o)})}},mp=fp;var gn={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0};var Bx=typeof URLSearchParams<"u"?URLSearchParams:Cc;var Px=typeof FormData<"u"?FormData:null;var Nx=typeof Blob<"u"?Blob:null;var Ux={isBrowser:!0,classes:{URLSearchParams:Bx,FormData:Px,Blob:Nx},protocols:["http","https","file","blob","url","data"]};var gp={};IL(gp,{hasBrowserEnv:()=>hp,hasStandardBrowserEnv:()=>IR,hasStandardBrowserWebWorkerEnv:()=>wR,navigator:()=>pp,origin:()=>RR});var hp=typeof window<"u"&&typeof document<"u",pp=typeof navigator=="object"&&navigator||void 0,IR=hp&&(!pp||["ReactNative","NativeScript","NS"].indexOf(pp.product)<0),wR=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",RR=hp&&window.location.href||"http://localhost";var je={...gp,...Ux};function kp(e,t){return ur(e,new je.classes.URLSearchParams,{visitor:function(a,o,r,l){return je.isNode&&k.isBuffer(a)?(this.append(o,a.toString("base64")),!1):l.defaultVisitor.apply(this,arguments)},...t})}var qx=dp;function zx(e){if(e>qx)throw new B("FormData field is too deeply nested ("+e+" levels). Max depth: "+qx,B.ERR_FORM_DATA_DEPTH_EXCEEDED)}function AR(e){let t=[],a=/[^.[\]]+|\[([^.[\]]*)]/g,o;for(;(o=a.exec(e))!==null;)zx(t.length),t.push(o[0]==="[]"?"":o[1]||o[0]);return t}function TR(e){let t={},a=Object.keys(e),o,r=a.length,l;for(o=0;o<r;o++)l=a[o],t[l]=e[l];return t}function ER(e){function t(a,o,r,l){zx(l);let n=a[l++];if(n==="__proto__")return!0;let s=Number.isFinite(+n),u=l>=a.length;return n=!n&&k.isArray(r)?r.length:n,u?(k.hasOwnProp(r,n)?r[n]=k.isArray(r[n])?r[n].concat(o):[r[n],o]:r[n]=o,!s):((!k.hasOwnProp(r,n)||!k.isObject(r[n]))&&(r[n]=[]),t(a,o,r[n],l)&&k.isArray(r[n])&&(r[n]=TR(r[n])),!s)}if(k.isFormData(e)&&k.isFunction(e.entries)){let a={};return k.forEachEntry(e,(o,r)=>{t(AR(o),r,a,0)}),a}return null}var Ic=ER;var kn=(e,t)=>e!=null&&k.hasOwnProp(e,t)?e[t]:void 0;function DR(e,t,a){if(k.isString(e))try{return(t||JSON.parse)(e),k.trim(e)}catch(o){if(o.name!=="SyntaxError")throw o}return(a||JSON.stringify)(e)}var yp={transitional:gn,adapter:["xhr","http","fetch"],transformRequest:[function(t,a){let o=a.getContentType()||"",r=o.indexOf("application/json")>-1,l=k.isObject(t);if(l&&k.isHTMLForm(t)&&(t=new FormData(t)),k.isFormData(t))return r?JSON.stringify(Ic(t)):t;if(k.isArrayBuffer(t)||k.isBuffer(t)||k.isStream(t)||k.isFile(t)||k.isBlob(t)||k.isReadableStream(t))return t;if(k.isArrayBufferView(t))return t.buffer;if(k.isURLSearchParams(t))return a.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),t.toString();let s;if(l){let u=kn(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return kp(t,u).toString();if((s=k.isFileList(t))||o.indexOf("multipart/form-data")>-1){let i=kn(this,"env"),d=i&&i.FormData;return ur(s?{"files[]":t}:t,d&&new d,u)}}return l||r?(a.setContentType("application/json",!1),DR(t)):t}],transformResponse:[function(t){let a=kn(this,"transitional")||yp.transitional,o=a&&a.forcedJSONParsing,r=kn(this,"responseType"),l=r==="json";if(k.isResponse(t)||k.isReadableStream(t))return t;if(t&&k.isString(t)&&(o&&!r||l)){let s=!(a&&a.silentJSONParsing)&&l;try{return JSON.parse(t,kn(this,"parseReviver"))}catch(u){if(s)throw u.name==="SyntaxError"?B.from(u,B.ERR_BAD_RESPONSE,this,null,kn(this,"response")):u}}return t}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:je.classes.FormData,Blob:je.classes.Blob},validateStatus:function(t){return t>=200&&t<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};k.forEach(["delete","get","head","post","put","patch","query"],e=>{yp.headers[e]={}});var yn=yp;function Ws(e,t){let a=this||yn,o=t||a,r=Ze.from(o.headers),l=o.data;return k.forEach(e,function(s){l=s.call(a,l,r.normalize(),t?t.status:void 0)}),r.normalize(),l}function Ys(e){return!!(e&&e.__CANCEL__)}var vp=class extends B{constructor(t,a,o){super(t??"canceled",B.ERR_CANCELED,a,o),this.name="CanceledError",this.__CANCEL__=!0}},$a=vp;function Ks(e,t,a){let o=a.config.validateStatus;!a.status||!o||o(a.status)?e(a):t(new B("Request failed with status code "+a.status,a.status>=400&&a.status<500?B.ERR_BAD_REQUEST:B.ERR_BAD_RESPONSE,a.config,a.request,a))}function bp(e){let t=/^([-+\w]{1,25}):(?:\/\/)?/.exec(e);return t&&t[1]||""}function MR(e,t){e=e||10;let a=new Array(e),o=new Array(e),r=0,l=0,n;return t=t!==void 0?t:1e3,function(u){let i=Date.now(),d=o[l];n||(n=i),a[r]=u,o[r]=i;let f=l,p=0;for(;f!==r;)p+=a[f++],f=f%e;if(r=(r+1)%e,r===l&&(l=(l+1)%e),i-n<t)return;let g=d&&i-d;return g?Math.round(p*1e3/g):void 0}}var _x=MR;function OR(e,t){let a=0,o=1e3/t,r,l,n=(i,d=Date.now())=>{a=d,r=null,l&&(clearTimeout(l),l=null),e(...i)};return[(...i)=>{let d=Date.now(),f=d-a;f>=o?n(i,d):(r=i,l||(l=setTimeout(()=>{l=null,n(r)},o-f)))},()=>r&&n(r)]}var Hx=OR;var vn=(e,t,a=3)=>{let o=0,r=_x(50,250);return Hx(l=>{if(!l||typeof l.loaded!="number")return;let n=l.loaded,s=l.lengthComputable?l.total:void 0,u=Math.max(0,s!=null?Math.min(n,s):n),i=Math.max(0,u-o),d=r(i);o=Math.max(o,u);let f={loaded:u,total:s,progress:s?u/s:void 0,bytes:i,rate:d||void 0,estimated:d&&s?(s-u)/d:void 0,event:l,lengthComputable:s!=null,[t?"download":"upload"]:!0};e(f)},a)},xp=(e,t)=>{let a=e!=null;return[o=>t[0]({lengthComputable:a,total:e,loaded:o}),t[1]]},Sp=(e,t=k.asap)=>(...a)=>t(()=>e(...a));var Fx=je.hasStandardBrowserEnv?((e,t)=>a=>(a=new URL(a,je.origin),e.protocol===a.protocol&&e.host===a.host&&(t||e.port===a.port)))(new URL(je.origin),je.navigator&&/(msie|trident)/i.test(je.navigator.userAgent)):()=>!0;var Gx=je.hasStandardBrowserEnv?{write(e,t,a,o,r,l,n){if(typeof document>"u")return;let s=[`${e}=${encodeURIComponent(t)}`];k.isNumber(a)&&s.push(`expires=${new Date(a).toUTCString()}`),k.isString(o)&&s.push(`path=${o}`),k.isString(r)&&s.push(`domain=${r}`),l===!0&&s.push("secure"),k.isString(n)&&s.push(`SameSite=${n}`),document.cookie=s.join("; ")},read(e){if(typeof document>"u")return null;let t=document.cookie.split(";");for(let a=0;a<t.length;a++){let o=t[a].replace(/^\s+/,""),r=o.indexOf("=");if(r!==-1&&o.slice(0,r)===e)try{return decodeURIComponent(o.slice(r+1))}catch{return o.slice(r+1)}}return null},remove(e){this.write(e,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function Lp(e){return typeof e!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(e)}function Cp(e,t){if(!t)return e;let a=e.length;for(;a>0&&e.charCodeAt(a-1)===47;)a--;return e.slice(0,a)+"/"+t.replace(/^\/+/,"")}var BR=/^https?:(?!\/\/)/i,PR=/[\t\n\r]/g;function NR(e){let t=0;for(;t<e.length&&e.charCodeAt(t)<=32;)t++;return e.slice(t)}function UR(e){return NR(e).replace(PR,"")}function qR(e){return e&&e.replace(/(^|&)([^=&]*=)?[^&]+/g,(t,a,o="")=>`${a}${o}${Xs}`)}function zR(e){let t=e.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Xs}@`),a=t.indexOf("#"),r=(a===-1?t:t.slice(0,a)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Xs}`);return a===-1?r:`${r}#${qR(t.slice(a+1))}`}function Vx(e,t){if(typeof e=="string"){let a=UR(e);if(BR.test(a))throw new B(`Invalid URL ${JSON.stringify(zR(a))}: missing "//" after protocol`,B.ERR_INVALID_URL,t)}}function Zs(e,t,a,o){Vx(t,o);let r=!Lp(t);return e&&(r||a===!1)?(Vx(e,o),Cp(e,t)):t}var jx=e=>e instanceof Ze?{...e}:e,_R=e=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(e).concat(Object.getOwnPropertySymbols(e).filter(t=>Object.getOwnPropertyDescriptor(e,t).enumerable)):Object.keys(e);function Ha(e,t){e=e||{},t=t||{};let a=Object.create(null);Object.defineProperty(a,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function o(d,f,p,g){return k.isPlainObject(d)&&k.isPlainObject(f)?k.merge.call({caseless:g},d,f):k.isPlainObject(f)?k.merge({},f):k.isArray(f)?f.slice():f}function r(d,f,p,g){if(k.isUndefined(f)){if(!k.isUndefined(d))return o(void 0,d,p,g)}else return o(d,f,p,g)}function l(d,f){if(!k.isUndefined(f))return o(void 0,f)}function n(d,f){if(k.isUndefined(f)){if(!k.isUndefined(d))return o(void 0,d)}else return o(void 0,f)}function s(d){let f=k.hasOwnProp(t,"transitional")?t.transitional:void 0;if(!k.isUndefined(f))if(k.isPlainObject(f)){if(k.hasOwnProp(f,d))return f[d]}else return;let p=k.hasOwnProp(e,"transitional")?e.transitional:void 0;if(k.isPlainObject(p)&&k.hasOwnProp(p,d))return p[d]}function u(d,f,p){if(k.hasOwnProp(t,p))return o(d,f);if(k.hasOwnProp(e,p))return o(void 0,d)}let i={url:l,method:l,data:l,baseURL:n,transformRequest:n,transformResponse:n,paramsSerializer:n,timeout:n,timeoutMessage:n,withCredentials:n,withXSRFToken:n,adapter:n,responseType:n,xsrfCookieName:n,xsrfHeaderName:n,onUploadProgress:n,onDownloadProgress:n,decompress:n,maxContentLength:n,maxBodyLength:n,beforeRedirect:n,transport:n,httpAgent:n,httpsAgent:n,cancelToken:n,socketPath:n,allowedSocketPaths:n,responseEncoding:n,validateStatus:u,headers:(d,f,p)=>r(jx(d),jx(f),p,!0)};return k.forEach(_R({...e,...t}),function(f){if(f==="__proto__"||f==="constructor"||f==="prototype")return;let p=k.hasOwnProp(i,f)?i[f]:r,g=k.hasOwnProp(e,f)?e[f]:void 0,L=k.hasOwnProp(t,f)?t[f]:void 0,y=p(g,L,f);k.isUndefined(y)&&p!==u||(a[f]=y)}),k.hasOwnProp(t,"validateStatus")&&k.isUndefined(t.validateStatus)&&s("validateStatusUndefinedResolves")===!1&&(k.hasOwnProp(e,"validateStatus")?a.validateStatus=o(void 0,e.validateStatus):delete a.validateStatus),a}var HR=["content-type","content-length"];function Ip(e,t,a){if(a!=="content-only"){e.set(t);return}Object.entries(t||{}).forEach(([o,r])=>{HR.includes(o.toLowerCase())&&e.set(o,r)})}var FR=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16)));function GR(e){let t=Ha({},e),a=p=>k.hasOwnProp(t,p)?t[p]:void 0,o=a("data"),r=a("withXSRFToken"),l=a("xsrfHeaderName"),n=a("xsrfCookieName"),s=a("headers"),u=a("auth"),i=a("baseURL"),d=a("allowAbsoluteUrls"),f=a("url");if(t.headers=s=Ze.from(s),t.url=Qs(Zs(i,f,d,t),a("params"),a("paramsSerializer")),u){let p=k.getSafeProp(u,"username")||"",g=k.getSafeProp(u,"password")||"";try{s.set("Authorization","Basic "+btoa(p+":"+(g?FR(g):"")))}catch(L){throw B.from(L,B.ERR_BAD_OPTION_VALUE,e)}}if(k.isFormData(o)&&(je.hasStandardBrowserEnv||je.hasStandardBrowserWebWorkerEnv||k.isReactNative(o)?s.setContentType(void 0):k.isFunction(o.getHeaders)&&Ip(s,o.getHeaders(),a("formDataHeaderPolicy"))),je.hasStandardBrowserEnv&&(k.isFunction(r)&&(r=r(t)),r===!0||r==null&&Fx(t.url))){let g=l&&n&&Gx.read(n);g&&s.set(l,g)}return t}var wc=GR;var VR=typeof XMLHttpRequest<"u",Xx=VR&&function(e){return new Promise(function(a,o){let r=wc(e),l=r.data,n=Ze.from(r.headers).normalize(),{responseType:s,onUploadProgress:u,onDownloadProgress:i}=r,d,f,p,g,L;function y(){g&&g(),L&&L(),r.cancelToken&&r.cancelToken.unsubscribe(d),r.signal&&r.signal.removeEventListener("abort",d)}let S=new XMLHttpRequest;S.open(r.method.toUpperCase(),r.url,!0),S.timeout=r.timeout;function c(){if(!S)return;let h=Ze.from("getAllResponseHeaders"in S&&S.getAllResponseHeaders()),v={data:!s||s==="text"||s==="json"?S.responseText:S.response,status:S.status,statusText:S.statusText,headers:h,config:e,request:S};Ks(function(I){a(I),y()},function(I){o(I),y()},v),S=null}"onloadend"in S?S.onloadend=c:S.onreadystatechange=function(){!S||S.readyState!==4||S.status===0&&!(S.responseURL&&S.responseURL.startsWith("file:"))||setTimeout(c)},S.onabort=function(){S&&(o(new B("Request aborted",B.ECONNABORTED,e,S)),y(),S=null)},S.onerror=function(b){let v=b&&b.message?b.message:"Network Error",T=new B(v,B.ERR_NETWORK,e,S);T.event=b||null,o(T),y(),S=null},S.ontimeout=function(){let b=r.timeout?"timeout of "+r.timeout+"ms exceeded":"timeout exceeded",v=r.transitional||gn;r.timeoutErrorMessage&&(b=r.timeoutErrorMessage),o(new B(b,v.clarifyTimeoutError?B.ETIMEDOUT:B.ECONNABORTED,e,S)),y(),S=null},l===void 0&&n.setContentType(null),"setRequestHeader"in S&&k.forEach(Sc(n),function(b,v){S.setRequestHeader(v,b)}),k.isUndefined(r.withCredentials)||(S.withCredentials=!!r.withCredentials),s&&s!=="json"&&(S.responseType=r.responseType),i&&([p,L]=vn(i,!0),S.addEventListener("progress",p)),u&&S.upload&&([f,g]=vn(u),S.upload.addEventListener("progress",f),S.upload.addEventListener("loadend",g)),(r.cancelToken||r.signal)&&(d=h=>{S&&(o(!h||h.type?new $a(null,e,S):h),S.abort(),y(),S=null)},r.cancelToken&&r.cancelToken.subscribe(d),r.signal&&(r.signal.aborted?d():r.signal.addEventListener("abort",d)));let m=bp(r.url);if(m&&!je.protocols.includes(m)){o(new B("Unsupported protocol "+m+":",B.ERR_BAD_REQUEST,e)),y();return}S.send(l||null)})};var jR=(e,t)=>{if(e=e?e.filter(Boolean):[],!t&&!e.length)return;let a=new AbortController,o=!1,r=function(u){if(!o){o=!0,n();let i=u instanceof Error?u:this.reason;a.abort(i instanceof B?i:new $a(i instanceof Error?i.message:i))}},l=t&&setTimeout(()=>{l=null,r(new B(`timeout of ${t}ms exceeded`,B.ETIMEDOUT))},t),n=()=>{e&&(l&&clearTimeout(l),l=null,e.forEach(u=>{u.unsubscribe?u.unsubscribe(r):u.removeEventListener("abort",r)}),e=null)};e.forEach(u=>{if(!o){if(u.aborted){r.call(u);return}u.addEventListener("abort",r,{once:!0})}});let{signal:s}=a;return s.unsubscribe=()=>k.asap(n),s},Qx=jR;var XR=function*(e,t){let a=e.byteLength;if(!t||a<t){yield e;return}let o=0,r;for(;o<a;)r=o+t,yield e.slice(o,r),o=r},QR=async function*(e,t){for await(let a of WR(e))yield*XR(a,t)},WR=async function*(e){if(e[Symbol.asyncIterator]){yield*e;return}let t=e.getReader();try{for(;;){let{done:a,value:o}=await t.read();if(a)break;yield o}}finally{await t.cancel()}},wp=(e,t,a,o)=>{let r=QR(e,t),l=0,n,s=u=>{n||(n=!0,o&&o(u))};return new ReadableStream({async pull(u){try{let{done:i,value:d}=await r.next();if(i){s(),u.close();return}let f=d.byteLength;if(a){let p=l+=f;a(p)}u.enqueue(new Uint8Array(d))}catch(i){throw s(i),i}},cancel(u){return s(u),r.return()}},{highWaterMark:2})};var Wx=e=>e>=48&&e<=57||e>=65&&e<=70||e>=97&&e<=102,Kx=(e,t,a)=>t+2<a&&Wx(e.charCodeAt(t+1))&&Wx(e.charCodeAt(t+2)),Yx=e=>e<=57?e-48:(e&223)-55,YR=e=>e>=65&&e<=90||e>=97&&e<=122||e>=48&&e<=57||e===43||e===47||e===45||e===95,KR=e=>e===9||e===10||e===12||e===13||e===32,ZR=e=>{let t=Math.floor(e/4),a=e%4;return t*3+(a===2?1:a===3?2:0)},JR=e=>{let t=e.length,a=0;return t>0&&e.charCodeAt(t-1)===61&&(a++,t>1&&e.charCodeAt(t-2)===61&&a++),Math.floor((t-a)*3/4)},$R=e=>{let t=e.length,a=0,o=0,r=!1;for(let l=0;l<t;l++){let n=e.charCodeAt(l);if(n===37&&Kx(e,l,t)&&(n=Yx(e.charCodeAt(l+1))*16+Yx(e.charCodeAt(l+2)),l+=2),!KR(n)){if(n===61){o++;continue}if(!YR(n)||o>0){r=!0;continue}a++}}return r||o>2||o>0&&(a+o)%4!==0||a%4===1?JR(e):ZR(a)},eA=(e,t)=>{if(!e||typeof e!="string"||!e.startsWith("data:"))return 0;let a=e.indexOf(",");if(a<0)return 0;let o=e.slice(5,a),r=e.slice(a+1);if(/;base64/i.test(o))return t(r);let n=0;for(let s=0,u=r.length;s<u;s++){let i=r.charCodeAt(s);if(i===37&&Kx(r,s,u))n+=1,s+=2;else if(i<128)n+=1;else if(i<2048)n+=2;else if(i>=55296&&i<=56319&&s+1<u){let d=r.charCodeAt(s+1);d>=56320&&d<=57343?(n+=4,s++):n+=3}else n+=3}return n};function Rp(e){let t=typeof e=="string"?e.indexOf("#"):-1;return eA(t===-1?e:e.slice(0,t),$R)}var bn="1.19.0";var Zx=64*1024,{isFunction:Rc}=k,tA=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16))),Jx=e=>{if(!k.isString(e))return e;try{return decodeURIComponent(e)}catch{return e}},$x=(e,...t)=>{try{return!!e(...t)}catch{return!1}},aA=e=>{let t=e.indexOf("://"),a=e;return t!==-1&&(a=a.slice(t+3)),a.includes("@")||a.includes(":")},oA=e=>{let t=k.global!==void 0&&k.global!==null?k.global:globalThis,{ReadableStream:a,TextEncoder:o}=t;e=k.merge.call({skipUndefined:!0},{Request:t.Request,Response:t.Response},e);let{fetch:r,Request:l,Response:n}=e,s=r?Rc(r):typeof fetch=="function",u=Rc(l),i=Rc(n);if(!s)return!1;let d=s&&Rc(a),f=s&&(typeof o=="function"?(c=>m=>c.encode(m))(new o):async c=>new Uint8Array(await new l(c).arrayBuffer())),p=u&&d&&$x(()=>{let c=!1,m=new l(je.origin,{body:new a,method:"POST",get duplex(){return c=!0,"half"}}),h=m.headers.has("Content-Type");return m.body!=null&&m.body.cancel(),c&&!h}),g=i&&d&&$x(()=>k.isReadableStream(new n("").body)),L={stream:g&&(c=>c.body)};s&&["text","arrayBuffer","blob","formData","stream"].forEach(c=>{!L[c]&&(L[c]=(m,h)=>{let b=m&&m[c];if(b)return b.call(m);throw new B(`Response type '${c}' is not supported`,B.ERR_NOT_SUPPORT,h)})});let y=async c=>{if(c==null)return 0;if(k.isBlob(c))return c.size;if(k.isSpecCompliantForm(c))return(await new l(je.origin,{method:"POST",body:c}).arrayBuffer()).byteLength;if(k.isArrayBufferView(c)||k.isArrayBuffer(c))return c.byteLength;if(k.isURLSearchParams(c)&&(c=c+""),k.isString(c))return(await f(c)).byteLength},S=async(c,m)=>{let h=k.toFiniteNumber(c.getContentLength());return h??y(m)};return async c=>{let{url:m,method:h,data:b,signal:v,cancelToken:T,timeout:I,onDownloadProgress:w,onUploadProgress:P,responseType:O,headers:N,withCredentials:se="same-origin",fetchOptions:H,maxContentLength:F,maxBodyLength:Z}=wc(c),J=k.isNumber(F)&&F>-1,He=k.isNumber(Z)&&Z>-1,_=G=>k.hasOwnProp(c,G)?c[G]:void 0,Fe=r||fetch;O=O?(O+"").toLowerCase():"text";let Ce=Qx([v,T&&T.toAbortSignal()],I),Y=null,re=Ce&&Ce.unsubscribe&&(()=>{Ce.unsubscribe()}),he,xe=null,ae=()=>new B("Request body larger than maxBodyLength limit",B.ERR_BAD_REQUEST,c,Y);try{let G,j=_("auth");if(j){let V=k.getSafeProp(j,"username")||"",ge=k.getSafeProp(j,"password")||"";G={username:V,password:ge}}if(aA(m)){let V=new URL(m,je.origin);if(!G&&(V.username||V.password)){let ge=Jx(V.username),Ot=Jx(V.password);G={username:ge,password:Ot}}(V.username||V.password)&&(V.username="",V.password="",m=V.href)}if(G&&(N.delete("authorization"),N.set("Authorization","Basic "+btoa(tA((G.username||"")+":"+(G.password||""))))),J&&typeof m=="string"&&m.startsWith("data:")&&Rp(m)>F)throw new B("maxContentLength size of "+F+" exceeded",B.ERR_BAD_RESPONSE,c,Y);if(He&&h!=="get"&&h!=="head"){let V=await y(b);if(typeof V=="number"&&isFinite(V)&&(he=V,V>Z))throw ae()}let Me=He&&(k.isReadableStream(b)||k.isStream(b)),Dt=(V,ge,Ot)=>wp(V,Zx,ke=>{if(He&&ke>Z)throw xe=ae();ge&&ge(ke)},Ot);if(p&&h!=="get"&&h!=="head"&&(P||Me)){if(he=he??await S(N,b),he!==0||Me){let V=new l(m,{method:"POST",body:b,duplex:"half"}),ge;if(k.isFormData(b)&&(ge=V.headers.get("content-type"))&&N.setContentType(ge),V.body){let[Ot,ke]=P&&xp(he,vn(Sp(P)))||[];b=Dt(V.body,Ot,ke)}}}else if(Me&&!u&&d&&h!=="get"&&h!=="head")b=Dt(b);else if(Me&&u&&!p&&h!=="get"&&h!=="head")throw new B("Stream request bodies are not supported by the current fetch implementation",B.ERR_NOT_SUPPORT,c,Y);k.isString(se)||(se=se?"include":"omit");let Mt=u&&"credentials"in l.prototype;if(k.isFormData(b)){let V=N.getContentType();V&&/^multipart\/form-data/i.test(V)&&!/boundary=/i.test(V)&&N.delete("content-type")}N.set("User-Agent","axios/"+bn,!1);let Lt={...H,signal:Ce,method:h.toUpperCase(),headers:Sc(N.normalize()),body:b,duplex:"half",credentials:Mt?se:void 0};Y=u&&new l(m,Lt);let Ie=await(u?Fe(Y,H):Fe(m,Lt)),kt=Ze.from(Ie.headers);if(J){let V=k.toFiniteNumber(kt.getContentLength());if(V!=null&&V>F)throw new B("maxContentLength size of "+F+" exceeded",B.ERR_BAD_RESPONSE,c,Y)}let Xt=g&&(O==="stream"||O==="response");if(g&&Ie.body&&(w||J||Xt&&re)){let V={};["status","statusText","headers"].forEach(yt=>{V[yt]=Ie[yt]});let ge=k.toFiniteNumber(kt.getContentLength()),[Ot,ke]=w&&xp(ge,vn(Sp(w),!0))||[],Ba=0,ye=yt=>{if(J&&(Ba=yt,Ba>F))throw new B("maxContentLength size of "+F+" exceeded",B.ERR_BAD_RESPONSE,c,Y);Ot&&Ot(yt)};Ie=new n(wp(Ie.body,Zx,ye,()=>{ke&&ke(),re&&re()}),V)}O=O||"text";let de=await L[k.findKey(L,O)||"text"](Ie,c);if(J&&!g&&!Xt){let V;if(de!=null&&(typeof de.byteLength=="number"?V=de.byteLength:typeof de.size=="number"?V=de.size:typeof de=="string"&&(V=typeof o=="function"?new o().encode(de).byteLength:de.length)),typeof V=="number"&&V>F)throw new B("maxContentLength size of "+F+" exceeded",B.ERR_BAD_RESPONSE,c,Y)}return!Xt&&re&&re(),await new Promise((V,ge)=>{Ks(V,ge,{data:de,headers:Ze.from(Ie.headers),status:Ie.status,statusText:Ie.statusText,config:c,request:Y})})}catch(G){if(re&&re(),Ce&&Ce.aborted&&Ce.reason instanceof B){let j=Ce.reason;throw j.config=c,Y&&(j.request=Y),G!==j&&Object.defineProperty(j,"cause",{__proto__:null,value:G,writable:!0,enumerable:!1,configurable:!0}),j}if(xe)throw Y&&!xe.request&&(xe.request=Y),xe;if(G instanceof B)throw Y&&!G.request&&(G.request=Y),G;if(G&&G.name==="TypeError"&&/Load failed|fetch/i.test(G.message)){let j=new B("Network Error",B.ERR_NETWORK,c,Y,G&&G.response);throw Object.defineProperty(j,"cause",{__proto__:null,value:G.cause||G,writable:!0,enumerable:!1,configurable:!0}),j}throw B.from(G,G&&G.code,c,Y,G&&G.response)}}},rA=new Map,Ap=e=>{let t=e&&e.env||{},{fetch:a,Request:o,Response:r}=t,l=[o,r,a],n=l.length,s=n,u,i,d=rA;for(;s--;)u=l[s],i=d.get(u),i===void 0&&d.set(u,i=s?new Map:oA(t)),d=i;return i},aM=Ap();var Tp={http:sr,xhr:Xx,fetch:{get:Ap}};k.forEach(Tp,(e,t)=>{if(e){try{Object.defineProperty(e,"name",{__proto__:null,value:t})}catch{}Object.defineProperty(e,"adapterName",{__proto__:null,value:t})}});var eS=e=>`- ${e}`,nA=e=>k.isFunction(e)||e===null||e===!1;function sA(e,t){e=k.isArray(e)?e:[e];let{length:a}=e,o,r,l={};for(let n=0;n<a;n++){o=e[n];let s;if(r=o,!nA(o)&&(r=Tp[(s=String(o)).toLowerCase()],r===void 0))throw new B(`Unknown adapter '${s}'`);if(r&&(k.isFunction(r)||(r=r.get(t))))break;l[s||"#"+n]=r}if(!r){let n=Object.entries(l).map(([u,i])=>`adapter ${u} `+(i===!1?"is not supported by the environment":"is not available in the build")),s=a?n.length>1?`since :
`+n.map(eS).join(`
`):" "+eS(n[0]):"as no adapter specified";throw new B("There is no suitable adapter to dispatch the request "+s,B.ERR_NOT_SUPPORT)}return r}var Ac={getAdapter:sA,adapters:Tp};function Ep(e){if(e.cancelToken&&e.cancelToken.throwIfRequested(),e.signal&&e.signal.aborted)throw new $a(null,e)}function Js(e){return Ep(e),e.headers=Ze.from(e.headers),e.data=Ws.call(e,e.transformRequest),["post","put","patch"].indexOf(e.method)!==-1&&e.headers.setContentType("application/x-www-form-urlencoded",!1),Ac.getAdapter(e.adapter||yn.adapter,e)(e).then(function(o){Ep(e),e.response=o;try{o.data=Ws.call(e,e.transformResponse,o)}finally{delete e.response}return o.headers=Ze.from(o.headers),o},function(o){if(!Ys(o)&&(Ep(e),o&&o.response)){e.response=o.response;try{o.response.data=Ws.call(e,e.transformResponse,o.response)}finally{delete e.response}o.response.headers=Ze.from(o.response.headers)}return Promise.reject(o)})}var Tc={};["object","boolean","number","function","string","symbol"].forEach((e,t)=>{Tc[e]=function(o){return typeof o===e||"a"+(t<1?"n ":" ")+e}});var tS={};Tc.transitional=function(t,a,o){function r(l,n){return"[Axios v"+bn+"] Transitional option '"+l+"'"+n+(o?". "+o:"")}return(l,n,s)=>{if(t===!1)throw new B(r(n," has been removed"+(a?" in "+a:"")),B.ERR_DEPRECATED);return a&&!tS[n]&&(tS[n]=!0,console.warn(r(n," has been deprecated since v"+a+" and will be removed in the near future"))),t?t(l,n,s):!0}};Tc.spelling=function(t){return(a,o)=>(console.warn(`${o} is likely a misspelling of ${t}`),!0)};function uA(e,t,a){if(typeof e!="object"||e===null)throw new B("options must be an object",B.ERR_BAD_OPTION_VALUE);let o=Object.keys(e),r=o.length;for(;r-- >0;){let l=o[r],n=Object.prototype.hasOwnProperty.call(t,l)?t[l]:void 0;if(n){let s=e[l],u=s===void 0||n(s,l,e);if(u!==!0)throw new B("option "+l+" must be "+u,B.ERR_BAD_OPTION_VALUE);continue}if(a!==!0)throw new B("Unknown option "+l,B.ERR_BAD_OPTION)}}var $s={assertOptions:uA,validators:Tc};var qt=$s.validators,xn=class{constructor(t){this.defaults=t||{},this.interceptors={request:new mp,response:new mp}}async request(t,a){try{return await this._request(t,a)}catch(o){if(o instanceof Error){let r={};Error.captureStackTrace?Error.captureStackTrace(r):r=new Error;let l=(()=>{if(!r.stack)return"";let n=r.stack.indexOf(`
`);return n===-1?"":r.stack.slice(n+1)})();try{if(!o.stack)o.stack=l;else if(l){let n=l.indexOf(`
`),s=n===-1?-1:l.indexOf(`
`,n+1),u=s===-1?"":l.slice(s+1);String(o.stack).endsWith(u)||(o.stack+=`
`+l)}}catch{}}throw o}}_request(t,a){typeof t=="string"?(a=a||{},a.url=t):a=t||{},a=Ha(this.defaults,a);let{transitional:o,paramsSerializer:r,headers:l}=a;o!==void 0&&$s.assertOptions(o,{silentJSONParsing:qt.transitional(qt.boolean),forcedJSONParsing:qt.transitional(qt.boolean),clarifyTimeoutError:qt.transitional(qt.boolean),legacyInterceptorReqResOrdering:qt.transitional(qt.boolean),advertiseZstdAcceptEncoding:qt.transitional(qt.boolean),validateStatusUndefinedResolves:qt.transitional(qt.boolean)},!1),r!=null&&(k.isFunction(r)?a.paramsSerializer={serialize:r}:$s.assertOptions(r,{encode:qt.function,serialize:qt.function},!0)),a.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?a.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:a.allowAbsoluteUrls=!0),$s.assertOptions(a,{baseUrl:qt.spelling("baseURL"),withXsrfToken:qt.spelling("withXSRFToken")},!0),a.method=(a.method||this.defaults.method||"get").toLowerCase();let n=l&&k.merge(l.common,l[a.method]);l&&k.forEach(["delete","get","head","post","put","patch","query","common"],L=>{delete l[L]}),a.headers=Ze.concat(n,l);let s=[],u=!0;this.interceptors.request.forEach(function(y){if(typeof y.runWhen=="function"&&y.runWhen(a)===!1)return;u=u&&y.synchronous;let S=a.transitional||gn;S&&S.legacyInterceptorReqResOrdering?s.unshift(y.fulfilled,y.rejected):s.push(y.fulfilled,y.rejected)});let i=[];this.interceptors.response.forEach(function(y){i.push(y.fulfilled,y.rejected)});let d,f=0,p;if(!u){let L=[Js.bind(this),void 0];for(L.unshift(...s),L.push(...i),p=L.length,d=Promise.resolve(a);f<p;)d=d.then(L[f++],L[f++]);return d}p=s.length;let g=a;for(;f<p;){let L=s[f++],y=s[f++];try{g=L?L(g):g}catch(S){if(!y){d=Promise.reject(S);break}try{let c=y.call(this,S);k.isThenable(c)&&(d=Promise.resolve(c).then(()=>Js.call(this,g)))}catch(c){d=Promise.reject(c)}break}}if(!d)try{d=Js.call(this,g)}catch(L){d=Promise.reject(L)}for(f=0,p=i.length;f<p;)d=d.then(i[f++],i[f++]);return d}getUri(t){t=Ha(this.defaults,t);let a=Zs(t.baseURL,t.url,t.allowAbsoluteUrls,t);return Qs(a,t.params,t.paramsSerializer)}};k.forEach(["delete","get","head","options"],function(t){xn.prototype[t]=function(a,o){return this.request(Ha(o||{},{method:t,url:a,data:o&&k.hasOwnProp(o,"data")?o.data:void 0}))}});k.forEach(["post","put","patch","query"],function(t){function a(o){return function(l,n,s){return this.request(Ha(s||{},{method:t,headers:o?{"Content-Type":"multipart/form-data"}:{},url:l,data:n}))}}xn.prototype[t]=a(),t!=="query"&&(xn.prototype[t+"Form"]=a(!0))});var eu=xn;var Dp=class e{constructor(t){if(typeof t!="function")throw new TypeError("executor must be a function.");let a;this.promise=new Promise(function(l){a=l});let o=this;this.promise.then(r=>{if(!o._listeners)return;let l=o._listeners.length;for(;l-- >0;)o._listeners[l](r);o._listeners=null}),this.promise.then=r=>{let l,n=new Promise(s=>{o.subscribe(s),l=s}).then(r);return n.cancel=function(){o.unsubscribe(l)},n},t(function(l,n,s){o.reason||(o.reason=new $a(l,n,s),a(o.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(t){if(this.reason){t(this.reason);return}this._listeners?this._listeners.push(t):this._listeners=[t]}unsubscribe(t){if(!this._listeners)return;let a=this._listeners.indexOf(t);a!==-1&&this._listeners.splice(a,1)}toAbortSignal(){let t=new AbortController,a=o=>{t.abort(o)};return this.subscribe(a),t.signal.unsubscribe=()=>this.unsubscribe(a),t.signal}static source(){let t;return{token:new e(function(r){t=r}),cancel:t}}},aS=Dp;function Mp(e){return function(a){return e.apply(null,a)}}function Op(e){return k.isObject(e)&&e.isAxiosError===!0}var Bp={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(Bp).forEach(([e,t])=>{Bp[t]=e});var oS=Bp;function rS(e){let t=new eu(e),a=Hs(eu.prototype.request,t);return k.extend(a,eu.prototype,t,{allOwnKeys:!0}),k.extend(a,t,null,{allOwnKeys:!0}),a.create=function(r){return rS(Ha(e,r))},a}var it=rS(yn);it.Axios=eu;it.CanceledError=$a;it.CancelToken=aS;it.isCancel=Ys;it.VERSION=bn;it.toFormData=ur;it.AxiosError=B;it.Cancel=it.CanceledError;it.all=function(t){return Promise.all(t)};it.spread=Mp;it.isAxiosError=Op;it.mergeConfig=Ha;it.AxiosHeaders=Ze;it.formToJSON=e=>Ic(k.isHTMLForm(e)?new FormData(e):e);it.getAdapter=Ac.getAdapter;it.HttpStatusCode=oS;it.default=it;var Ec=it;var{Axios:$M,AxiosError:eO,CanceledError:tO,isCancel:aO,CancelToken:oO,VERSION:rO,all:lO,Cancel:nO,isAxiosError:sO,spread:uO,toFormData:iO,AxiosHeaders:cO,HttpStatusCode:dO,formToJSON:fO,getAdapter:mO,mergeConfig:pO,create:hO}=Ec;var Vt=Ec.create({baseURL:"/",withCredentials:!0,timeout:2e4});Vt.interceptors.request.use(e=>{let t=new URL(e.url??"",window.location.origin);if(t.origin!==window.location.origin||!t.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("\u76D8\u70B9\u63A5\u53E3\u5730\u5740\u65E0\u6548");return e});Vt.interceptors.response.use(e=>e,e=>((e?.response?.status===401||e?.response?.status===403&&e?.config?.method==="get")&&(String(e?.config?.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:e.response.status}))),Promise.reject(e)));function Ta(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let e=crypto.getRandomValues(new Uint8Array(16));e[6]=e[6]&15|64,e[8]=e[8]&63|128;let t=Array.from(e,a=>a.toString(16).padStart(2,"0")).join("");return[t.slice(0,8),t.slice(8,12),t.slice(12,16),t.slice(16,20),t.slice(20)].join("-")}function eo(e,t,a){return!e.effectiveAuthorization||e.stocktakeReadOnly&&t!=="read"&&t!=="export"?!1:a?Uh(e,{module:"stocktake",action:t,building:a.building,specialty:a.specialty}).allowed:qh(e,{module:"stocktake",action:t})}function Ro(e,t,a){return eo(e,t)&&a.every(o=>eo(e,t,o.inventory))}function Dc(e,t){if(!t?.latestBulk)return!1;let a=t.latestBulk.recordIds;if(!a)return Ro(e,"delete",t.lines);if(a.length!==t.latestBulk.count||new Set(a).size!==a.length)return!1;let o=a.map(r=>t.lines.find(l=>l.inventory.recordId===r));return o.every(r=>!!r)&&Ro(e,"delete",o)}var D=M(ee(),1);var Oc=M(ee());var lS=e=>e.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),iA=e=>e.replace(/^([A-Z])|[\s-_]+(\w)/g,(t,a,o)=>o?o.toUpperCase():a.toLowerCase()),Pp=e=>{let t=iA(e);return t.charAt(0).toUpperCase()+t.slice(1)},Mc=(...e)=>e.filter((t,a,o)=>!!t&&t.trim()!==""&&o.indexOf(t)===a).join(" ").trim(),nS=e=>{for(let t in e)if(t.startsWith("aria-")||t==="role"||t==="title")return!0};var tu=M(ee());var sS={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"};var uS=(0,tu.forwardRef)(({color:e="currentColor",size:t=24,strokeWidth:a=2,absoluteStrokeWidth:o,className:r="",children:l,iconNode:n,...s},u)=>(0,tu.createElement)("svg",{ref:u,...sS,width:t,height:t,stroke:e,strokeWidth:o?Number(a)*24/Number(t):a,className:Mc("lucide",r),...!l&&!nS(s)&&{"aria-hidden":"true"},...s},[...n.map(([i,d])=>(0,tu.createElement)(i,d)),...Array.isArray(l)?l:[l]]));var Se=(e,t)=>{let a=(0,Oc.forwardRef)(({className:o,...r},l)=>(0,Oc.createElement)(uS,{ref:l,iconNode:t,className:Mc(`lucide-${lS(Pp(e))}`,`lucide-${e}`,o),...r}));return a.displayName=Pp(e),a};var cA=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],au=Se("arrow-left",cA);var dA=[["path",{d:"M10.268 21a2 2 0 0 0 3.464 0",key:"vwvbt9"}],["path",{d:"M22 8c0-2.3-.8-4.3-2-6",key:"5bb3ad"}],["path",{d:"M3.262 15.326A1 1 0 0 0 4 17h16a1 1 0 0 0 .74-1.673C19.41 13.956 18 12.499 18 8A6 6 0 0 0 6 8c0 4.499-1.411 5.956-2.738 7.326",key:"11g9vi"}],["path",{d:"M4 2C2.8 3.7 2 5.7 2 8",key:"tap9e0"}]],ou=Se("bell-ring",dA);var fA=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],ru=Se("camera",fA);var mA=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Zr=Se("chevron-left",mA);var pA=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],Jr=Se("chevron-right",pA);var hA=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],ir=Se("clipboard-check",hA);var gA=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],lu=Se("download",gA);var kA=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],nu=Se("image-off",kA);var yA=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],su=Se("images",yA);var vA=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],uu=Se("list-restart",vA);var bA=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],zt=Se("loader-circle",bA);var xA=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],iu=Se("refresh-cw",xA);var SA=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],cu=Se("rotate-cw",SA);var LA=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],du=Se("search",LA);var CA=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],$r=Se("x",CA);var el=M(ee(),1);var tl=M(ne(),1),Np=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ut("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",e),...t}));Np.displayName="Card";var Up=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ut("flex flex-col space-y-1.5 p-6",e),...t}));Up.displayName="CardHeader";var IA=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ut("text-2xl font-semibold leading-none tracking-tight",e),...t}));IA.displayName="CardTitle";var wA=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ut("text-sm text-muted-foreground",e),...t}));wA.displayName="CardDescription";var RA=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ut("p-6 pt-0",e),...t}));RA.displayName="CardContent";var AA=el.forwardRef(({className:e,...t},a)=>(0,tl.jsx)("div",{ref:a,className:ut("flex items-center p-6 pt-0",e),...t}));AA.displayName="CardFooter";var iS=M(ne(),1),TA=gc("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function al({className:e,variant:t,color:a,asChild:o=!1,...r}){return(0,iS.jsx)(o?hc:"span",{"data-slot":"badge",className:ut(TA({variant:t,color:a}),e),...r})}var sl=M(ee(),1),R0=M(_n(),1);var Pe=M(ee(),1);var RB=!!(typeof window<"u"&&window.document&&window.document.createElement);function to(e,t,{checkForDefaultPrevented:a=!0}={}){return function(r){if(e?.(r),a===!1||!r.defaultPrevented)return t?.(r)}}var Ea=M(ee(),1),qp=M(ne(),1);function cS(e,t){let a=Ea.createContext(t),o=l=>{let{children:n,...s}=l,u=Ea.useMemo(()=>s,Object.values(s));return(0,qp.jsx)(a.Provider,{value:u,children:n})};o.displayName=e+"Provider";function r(l){let n=Ea.useContext(a);if(n)return n;if(t!==void 0)return t;throw new Error(`\`${l}\` must be used within \`${e}\``)}return[o,r]}function dS(e,t=[]){let a=[];function o(l,n){let s=Ea.createContext(n),u=a.length;a=[...a,n];let i=f=>{let{scope:p,children:g,...L}=f,y=p?.[e]?.[u]||s,S=Ea.useMemo(()=>L,Object.values(L));return(0,qp.jsx)(y.Provider,{value:S,children:g})};i.displayName=l+"Provider";function d(f,p){let g=p?.[e]?.[u]||s,L=Ea.useContext(g);if(L)return L;if(n!==void 0)return n;throw new Error(`\`${f}\` must be used within \`${l}\``)}return[i,d]}let r=()=>{let l=a.map(n=>Ea.createContext(n));return function(s){let u=s?.[e]||l;return Ea.useMemo(()=>({[`__scope${e}`]:{...s,[e]:u}}),[s,u])}};return r.scopeName=e,[o,EA(r,...t)]}function EA(...e){let t=e[0];if(e.length===1)return t;let a=()=>{let o=e.map(r=>({useScope:r(),scopeName:r.scopeName}));return function(l){let n=o.reduce((s,{useScope:u,scopeName:i})=>{let f=u(l)[`__scope${i}`];return{...s,...f}},{});return Ea.useMemo(()=>({[`__scope${t.scopeName}`]:n}),[n])}};return a.scopeName=t.scopeName,a}var zp=M(ee(),1);var fS=M(ee(),1),Ao=globalThis?.document?fS.useLayoutEffect:()=>{};var DA=zp[" useId ".trim().toString()]||(()=>{}),MA=0;function Bc(e){let[t,a]=zp.useState(DA());return Ao(()=>{e||a(o=>o??String(MA++))},[e]),e||(t?`radix-${t}`:"")}var Da=M(ee(),1);var Pc=M(ee(),1);var OA=Da[" useInsertionEffect ".trim().toString()]||Ao;function mS({prop:e,defaultProp:t,onChange:a=()=>{},caller:o}){let[r,l,n]=BA({defaultProp:t,onChange:a}),s=e!==void 0,u=s?e:r;{let d=Da.useRef(e!==void 0);Da.useEffect(()=>{let f=d.current;f!==s&&console.warn(`${o} is changing from ${f?"controlled":"uncontrolled"} to ${s?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),d.current=s},[s,o])}let i=Da.useCallback(d=>{if(s){let f=PA(d)?d(e):d;f!==e&&n.current?.(f)}else l(d)},[s,e,l,n]);return[u,i]}function BA({defaultProp:e,onChange:t}){let[a,o]=Da.useState(e),r=Da.useRef(a),l=Da.useRef(t);return OA(()=>{l.current=t},[t]),Da.useEffect(()=>{r.current!==a&&(l.current?.(a),r.current=a)},[a,r]),[a,o,l]}function PA(e){return typeof e=="function"}var BB=Symbol("RADIX:SYNC_STATE");var Xe=M(ee(),1);var hS=M(ee(),1),gS=M(_n(),1);var pt=M(ee(),1);var Nc=M(ne(),1);function pS(e){let t=NA(e),a=pt.forwardRef((o,r)=>{let{children:l,...n}=o,s=pt.Children.toArray(l),u=s.find(qA);if(u){let i=u.props.children,d=s.map(f=>f===u?pt.Children.count(i)>1?pt.Children.only(null):pt.isValidElement(i)?i.props.children:null:f);return(0,Nc.jsx)(t,{...n,ref:r,children:pt.isValidElement(i)?pt.cloneElement(i,void 0,d):null})}return(0,Nc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function NA(e){let t=pt.forwardRef((a,o)=>{let{children:r,...l}=a;if(pt.isValidElement(r)){let n=_A(r),s=zA(l,r.props);return r.type!==pt.Fragment&&(s.ref=o?Xr(o,n):n),pt.cloneElement(r,s)}return pt.Children.count(r)>1?pt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var UA=Symbol("radix.slottable");function qA(e){return pt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===UA}function zA(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function _A(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var kS=M(ne(),1),HA=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],ha=HA.reduce((e,t)=>{let a=pS(`Primitive.${t}`),o=hS.forwardRef((r,l)=>{let{asChild:n,...s}=r,u=n?a:t;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,kS.jsx)(u,{...s,ref:l})});return o.displayName=`Primitive.${t}`,{...e,[t]:o}},{});function yS(e,t){e&&gS.flushSync(()=>e.dispatchEvent(t))}var Sn=M(ee(),1);function cr(e){let t=Sn.useRef(e);return Sn.useEffect(()=>{t.current=e}),Sn.useMemo(()=>(...a)=>t.current?.(...a),[])}var vS=M(ee(),1);function bS(e,t=globalThis?.document){let a=cr(e);vS.useEffect(()=>{let o=r=>{r.key==="Escape"&&a(r)};return t.addEventListener("keydown",o,{capture:!0}),()=>t.removeEventListener("keydown",o,{capture:!0})},[a,t])}var Hp=M(ne(),1),FA="DismissableLayer",_p="dismissableLayer.update",GA="dismissableLayer.pointerDownOutside",VA="dismissableLayer.focusOutside",xS,LS=Xe.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Fp=Xe.forwardRef((e,t)=>{let{disableOutsidePointerEvents:a=!1,onEscapeKeyDown:o,onPointerDownOutside:r,onFocusOutside:l,onInteractOutside:n,onDismiss:s,...u}=e,i=Xe.useContext(LS),[d,f]=Xe.useState(null),p=d?.ownerDocument??globalThis?.document,[,g]=Xe.useState({}),L=za(t,I=>f(I)),y=Array.from(i.layers),[S]=[...i.layersWithOutsidePointerEventsDisabled].slice(-1),c=y.indexOf(S),m=d?y.indexOf(d):-1,h=i.layersWithOutsidePointerEventsDisabled.size>0,b=m>=c,v=QA(I=>{let w=I.target,P=[...i.branches].some(O=>O.contains(w));!b||P||(r?.(I),n?.(I),I.defaultPrevented||s?.())},p),T=WA(I=>{let w=I.target;[...i.branches].some(O=>O.contains(w))||(l?.(I),n?.(I),I.defaultPrevented||s?.())},p);return bS(I=>{m===i.layers.size-1&&(o?.(I),!I.defaultPrevented&&s&&(I.preventDefault(),s()))},p),Xe.useEffect(()=>{if(d)return a&&(i.layersWithOutsidePointerEventsDisabled.size===0&&(xS=p.body.style.pointerEvents,p.body.style.pointerEvents="none"),i.layersWithOutsidePointerEventsDisabled.add(d)),i.layers.add(d),SS(),()=>{a&&i.layersWithOutsidePointerEventsDisabled.size===1&&(p.body.style.pointerEvents=xS)}},[d,p,a,i]),Xe.useEffect(()=>()=>{d&&(i.layers.delete(d),i.layersWithOutsidePointerEventsDisabled.delete(d),SS())},[d,i]),Xe.useEffect(()=>{let I=()=>g({});return document.addEventListener(_p,I),()=>document.removeEventListener(_p,I)},[]),(0,Hp.jsx)(ha.div,{...u,ref:L,style:{pointerEvents:h?b?"auto":"none":void 0,...e.style},onFocusCapture:to(e.onFocusCapture,T.onFocusCapture),onBlurCapture:to(e.onBlurCapture,T.onBlurCapture),onPointerDownCapture:to(e.onPointerDownCapture,v.onPointerDownCapture)})});Fp.displayName=FA;var jA="DismissableLayerBranch",XA=Xe.forwardRef((e,t)=>{let a=Xe.useContext(LS),o=Xe.useRef(null),r=za(t,o);return Xe.useEffect(()=>{let l=o.current;if(l)return a.branches.add(l),()=>{a.branches.delete(l)}},[a.branches]),(0,Hp.jsx)(ha.div,{...e,ref:r})});XA.displayName=jA;function QA(e,t=globalThis?.document){let a=cr(e),o=Xe.useRef(!1),r=Xe.useRef(()=>{});return Xe.useEffect(()=>{let l=s=>{if(s.target&&!o.current){let i=function(){CS(GA,a,d,{discrete:!0})};var u=i;let d={originalEvent:s};s.pointerType==="touch"?(t.removeEventListener("click",r.current),r.current=i,t.addEventListener("click",r.current,{once:!0})):i()}else t.removeEventListener("click",r.current);o.current=!1},n=window.setTimeout(()=>{t.addEventListener("pointerdown",l)},0);return()=>{window.clearTimeout(n),t.removeEventListener("pointerdown",l),t.removeEventListener("click",r.current)}},[t,a]),{onPointerDownCapture:()=>o.current=!0}}function WA(e,t=globalThis?.document){let a=cr(e),o=Xe.useRef(!1);return Xe.useEffect(()=>{let r=l=>{l.target&&!o.current&&CS(VA,a,{originalEvent:l},{discrete:!1})};return t.addEventListener("focusin",r),()=>t.removeEventListener("focusin",r)},[t,a]),{onFocusCapture:()=>o.current=!0,onBlurCapture:()=>o.current=!1}}function SS(){let e=new CustomEvent(_p);document.dispatchEvent(e)}function CS(e,t,a,{discrete:o}){let r=a.originalEvent.target,l=new CustomEvent(e,{bubbles:!1,cancelable:!0,detail:a});t&&r.addEventListener(e,t,{once:!0}),o?yS(r,l):r.dispatchEvent(l)}var Ma=M(ee(),1);var TS=M(ne(),1),Gp="focusScope.autoFocusOnMount",Vp="focusScope.autoFocusOnUnmount",IS={bubbles:!1,cancelable:!0},YA="FocusScope",jp=Ma.forwardRef((e,t)=>{let{loop:a=!1,trapped:o=!1,onMountAutoFocus:r,onUnmountAutoFocus:l,...n}=e,[s,u]=Ma.useState(null),i=cr(r),d=cr(l),f=Ma.useRef(null),p=za(t,y=>u(y)),g=Ma.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Ma.useEffect(()=>{if(o){let m=function(T){if(g.paused||!s)return;let I=T.target;s.contains(I)?f.current=I:dr(f.current,{select:!0})},h=function(T){if(g.paused||!s)return;let I=T.relatedTarget;I!==null&&(s.contains(I)||dr(f.current,{select:!0}))},b=function(T){if(document.activeElement===document.body)for(let w of T)w.removedNodes.length>0&&dr(s)};var y=m,S=h,c=b;document.addEventListener("focusin",m),document.addEventListener("focusout",h);let v=new MutationObserver(b);return s&&v.observe(s,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",m),document.removeEventListener("focusout",h),v.disconnect()}}},[o,s,g.paused]),Ma.useEffect(()=>{if(s){RS.add(g);let y=document.activeElement;if(!s.contains(y)){let c=new CustomEvent(Gp,IS);s.addEventListener(Gp,i),s.dispatchEvent(c),c.defaultPrevented||(KA(t2(ES(s)),{select:!0}),document.activeElement===y&&dr(s))}return()=>{s.removeEventListener(Gp,i),setTimeout(()=>{let c=new CustomEvent(Vp,IS);s.addEventListener(Vp,d),s.dispatchEvent(c),c.defaultPrevented||dr(y??document.body,{select:!0}),s.removeEventListener(Vp,d),RS.remove(g)},0)}}},[s,i,d,g]);let L=Ma.useCallback(y=>{if(!a&&!o||g.paused)return;let S=y.key==="Tab"&&!y.altKey&&!y.ctrlKey&&!y.metaKey,c=document.activeElement;if(S&&c){let m=y.currentTarget,[h,b]=ZA(m);h&&b?!y.shiftKey&&c===b?(y.preventDefault(),a&&dr(h,{select:!0})):y.shiftKey&&c===h&&(y.preventDefault(),a&&dr(b,{select:!0})):c===m&&y.preventDefault()}},[a,o,g.paused]);return(0,TS.jsx)(ha.div,{tabIndex:-1,...n,ref:p,onKeyDown:L})});jp.displayName=YA;function KA(e,{select:t=!1}={}){let a=document.activeElement;for(let o of e)if(dr(o,{select:t}),document.activeElement!==a)return}function ZA(e){let t=ES(e),a=wS(t,e),o=wS(t.reverse(),e);return[a,o]}function ES(e){let t=[],a=document.createTreeWalker(e,NodeFilter.SHOW_ELEMENT,{acceptNode:o=>{let r=o.tagName==="INPUT"&&o.type==="hidden";return o.disabled||o.hidden||r?NodeFilter.FILTER_SKIP:o.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;a.nextNode();)t.push(a.currentNode);return t}function wS(e,t){for(let a of e)if(!JA(a,{upTo:t}))return a}function JA(e,{upTo:t}){if(getComputedStyle(e).visibility==="hidden")return!0;for(;e;){if(t!==void 0&&e===t)return!1;if(getComputedStyle(e).display==="none")return!0;e=e.parentElement}return!1}function $A(e){return e instanceof HTMLInputElement&&"select"in e}function dr(e,{select:t=!1}={}){if(e&&e.focus){let a=document.activeElement;e.focus({preventScroll:!0}),e!==a&&$A(e)&&t&&e.select()}}var RS=e2();function e2(){let e=[];return{add(t){let a=e[0];t!==a&&a?.pause(),e=AS(e,t),e.unshift(t)},remove(t){e=AS(e,t),e[0]?.resume()}}}function AS(e,t){let a=[...e],o=a.indexOf(t);return o!==-1&&a.splice(o,1),a}function t2(e){return e.filter(t=>t.tagName!=="A")}var Uc=M(ee(),1),DS=M(_n(),1);var MS=M(ne(),1),a2="Portal",Xp=Uc.forwardRef((e,t)=>{let{container:a,...o}=e,[r,l]=Uc.useState(!1);Ao(()=>l(!0),[]);let n=a||r&&globalThis?.document?.body;return n?DS.default.createPortal((0,MS.jsx)(ha.div,{...o,ref:t}),n):null});Xp.displayName=a2;var ta=M(ee(),1);var OS=M(ee(),1);function o2(e,t){return OS.useReducer((a,o)=>t[a][o]??a,e)}var fu=e=>{let{present:t,children:a}=e,o=r2(t),r=typeof a=="function"?a({present:o.isPresent}):ta.Children.only(a),l=za(o.ref,l2(r));return typeof a=="function"||o.isPresent?ta.cloneElement(r,{ref:l}):null};fu.displayName="Presence";function r2(e){let[t,a]=ta.useState(),o=ta.useRef(null),r=ta.useRef(e),l=ta.useRef("none"),n=e?"mounted":"unmounted",[s,u]=o2(n,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return ta.useEffect(()=>{let i=qc(o.current);l.current=s==="mounted"?i:"none"},[s]),Ao(()=>{let i=o.current,d=r.current;if(d!==e){let p=l.current,g=qc(i);e?u("MOUNT"):g==="none"||i?.display==="none"?u("UNMOUNT"):u(d&&p!==g?"ANIMATION_OUT":"UNMOUNT"),r.current=e}},[e,u]),Ao(()=>{if(t){let i,d=t.ownerDocument.defaultView??window,f=g=>{let y=qc(o.current).includes(CSS.escape(g.animationName));if(g.target===t&&y&&(u("ANIMATION_END"),!r.current)){let S=t.style.animationFillMode;t.style.animationFillMode="forwards",i=d.setTimeout(()=>{t.style.animationFillMode==="forwards"&&(t.style.animationFillMode=S)})}},p=g=>{g.target===t&&(l.current=qc(o.current))};return t.addEventListener("animationstart",p),t.addEventListener("animationcancel",f),t.addEventListener("animationend",f),()=>{d.clearTimeout(i),t.removeEventListener("animationstart",p),t.removeEventListener("animationcancel",f),t.removeEventListener("animationend",f)}}else u("ANIMATION_END")},[t,u]),{isPresent:["mounted","unmountSuspended"].includes(s),ref:ta.useCallback(i=>{o.current=i?getComputedStyle(i):null,a(i)},[])}}function qc(e){return e?.animationName||"none"}function l2(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var PS=M(ee(),1),Qp=0;function NS(){PS.useEffect(()=>{let e=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",e[0]??BS()),document.body.insertAdjacentElement("beforeend",e[1]??BS()),Qp++,()=>{Qp===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(t=>t.remove()),Qp--}},[])}function BS(){let e=document.createElement("span");return e.setAttribute("data-radix-focus-guard",""),e.tabIndex=0,e.style.outline="none",e.style.opacity="0",e.style.position="fixed",e.style.pointerEvents="none",e}var aa=function(){return aa=Object.assign||function(t){for(var a,o=1,r=arguments.length;o<r;o++){a=arguments[o];for(var l in a)Object.prototype.hasOwnProperty.call(a,l)&&(t[l]=a[l])}return t},aa.apply(this,arguments)};function zc(e,t){var a={};for(var o in e)Object.prototype.hasOwnProperty.call(e,o)&&t.indexOf(o)<0&&(a[o]=e[o]);if(e!=null&&typeof Object.getOwnPropertySymbols=="function")for(var r=0,o=Object.getOwnPropertySymbols(e);r<o.length;r++)t.indexOf(o[r])<0&&Object.prototype.propertyIsEnumerable.call(e,o[r])&&(a[o[r]]=e[o[r]]);return a}function US(e,t,a){if(a||arguments.length===2)for(var o=0,r=t.length,l;o<r;o++)(l||!(o in t))&&(l||(l=Array.prototype.slice.call(t,0,o)),l[o]=t[o]);return e.concat(l||Array.prototype.slice.call(t))}var Vc=M(ee());var _t=M(ee());var ol="right-scroll-bar-position",rl="width-before-scroll-bar",Wp="with-scroll-bars-hidden",Yp="--removed-body-scroll-bar-size";function _c(e,t){return typeof e=="function"?e(t):e&&(e.current=t),e}var qS=M(ee());function zS(e,t){var a=(0,qS.useState)(function(){return{value:e,callback:t,facade:{get current(){return a.value},set current(o){var r=a.value;r!==o&&(a.value=o,a.callback(o,r))}}}})[0];return a.callback=t,a.facade}var Hc=M(ee());var n2=typeof window<"u"?Hc.useLayoutEffect:Hc.useEffect,_S=new WeakMap;function Kp(e,t){var a=zS(t||null,function(o){return e.forEach(function(r){return _c(r,o)})});return n2(function(){var o=_S.get(a);if(o){var r=new Set(o),l=new Set(e),n=a.current;r.forEach(function(s){l.has(s)||_c(s,null)}),l.forEach(function(s){r.has(s)||_c(s,n)})}_S.set(a,e)},[e]),a}function s2(e){return e}function u2(e,t){t===void 0&&(t=s2);var a=[],o=!1,r={read:function(){if(o)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return a.length?a[a.length-1]:e},useMedium:function(l){var n=t(l,o);return a.push(n),function(){a=a.filter(function(s){return s!==n})}},assignSyncMedium:function(l){for(o=!0;a.length;){var n=a;a=[],n.forEach(l)}a={push:function(s){return l(s)},filter:function(){return a}}},assignMedium:function(l){o=!0;var n=[];if(a.length){var s=a;a=[],s.forEach(l),n=a}var u=function(){var d=n;n=[],d.forEach(l)},i=function(){return Promise.resolve().then(u)};i(),a={push:function(d){n.push(d),i()},filter:function(d){return n=n.filter(d),a}}}};return r}function Zp(e){e===void 0&&(e={});var t=u2(null);return t.options=aa({async:!0,ssr:!1},e),t}var HS=M(ee()),FS=function(e){var t=e.sideCar,a=zc(e,["sideCar"]);if(!t)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var o=t.read();if(!o)throw new Error("Sidecar medium not found");return HS.createElement(o,aa({},a))};FS.isSideCarExport=!0;function Jp(e,t){return e.useMedium(t),FS}var Fc=Zp();var $p=function(){},mu=_t.forwardRef(function(e,t){var a=_t.useRef(null),o=_t.useState({onScrollCapture:$p,onWheelCapture:$p,onTouchMoveCapture:$p}),r=o[0],l=o[1],n=e.forwardProps,s=e.children,u=e.className,i=e.removeScrollBar,d=e.enabled,f=e.shards,p=e.sideCar,g=e.noRelative,L=e.noIsolation,y=e.inert,S=e.allowPinchZoom,c=e.as,m=c===void 0?"div":c,h=e.gapMode,b=zc(e,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),v=p,T=Kp([a,t]),I=aa(aa({},b),r);return _t.createElement(_t.Fragment,null,d&&_t.createElement(v,{sideCar:Fc,removeScrollBar:i,shards:f,noRelative:g,noIsolation:L,inert:y,setCallbacks:l,allowPinchZoom:!!S,lockRef:a,gapMode:h}),n?_t.cloneElement(_t.Children.only(s),aa(aa({},I),{ref:T})):_t.createElement(m,aa({},I,{className:u,ref:T}),s))});mu.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};mu.classNames={fullWidth:rl,zeroRight:ol};var _e=M(ee());var Cn=M(ee());var jS=M(ee());var GS;var VS=function(){if(GS)return GS;if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function i2(){if(!document)return null;var e=document.createElement("style");e.type="text/css";var t=VS();return t&&e.setAttribute("nonce",t),e}function c2(e,t){e.styleSheet?e.styleSheet.cssText=t:e.appendChild(document.createTextNode(t))}function d2(e){var t=document.head||document.getElementsByTagName("head")[0];t.appendChild(e)}var eh=function(){var e=0,t=null;return{add:function(a){e==0&&(t=i2())&&(c2(t,a),d2(t)),e++},remove:function(){e--,!e&&t&&(t.parentNode&&t.parentNode.removeChild(t),t=null)}}};var th=function(){var e=eh();return function(t,a){jS.useEffect(function(){return e.add(t),function(){e.remove()}},[t&&a])}};var pu=function(){var e=th(),t=function(a){var o=a.styles,r=a.dynamic;return e(o,r),null};return t};var f2={left:0,top:0,right:0,gap:0},ah=function(e){return parseInt(e||"",10)||0},m2=function(e){var t=window.getComputedStyle(document.body),a=t[e==="padding"?"paddingLeft":"marginLeft"],o=t[e==="padding"?"paddingTop":"marginTop"],r=t[e==="padding"?"paddingRight":"marginRight"];return[ah(a),ah(o),ah(r)]},oh=function(e){if(e===void 0&&(e="margin"),typeof window>"u")return f2;var t=m2(e),a=document.documentElement.clientWidth,o=window.innerWidth;return{left:t[0],top:t[1],right:t[2],gap:Math.max(0,o-a+t[2]-t[0])}};var p2=pu(),Ln="data-scroll-locked",h2=function(e,t,a,o){var r=e.left,l=e.top,n=e.right,s=e.gap;return a===void 0&&(a="margin"),`
  .`.concat(Wp,` {
   overflow: hidden `).concat(o,`;
   padding-right: `).concat(s,"px ").concat(o,`;
  }
  body[`).concat(Ln,`] {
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
  
  body[`).concat(Ln,`] {
    `).concat(Yp,": ").concat(s,`px;
  }
`)},XS=function(){var e=parseInt(document.body.getAttribute(Ln)||"0",10);return isFinite(e)?e:0},g2=function(){Cn.useEffect(function(){return document.body.setAttribute(Ln,(XS()+1).toString()),function(){var e=XS()-1;e<=0?document.body.removeAttribute(Ln):document.body.setAttribute(Ln,e.toString())}},[])},rh=function(e){var t=e.noRelative,a=e.noImportant,o=e.gapMode,r=o===void 0?"margin":o;g2();var l=Cn.useMemo(function(){return oh(r)},[r]);return Cn.createElement(p2,{styles:h2(l,!t,r,a?"":"!important")})};var lh=!1;if(typeof window<"u")try{hu=Object.defineProperty({},"passive",{get:function(){return lh=!0,!0}}),window.addEventListener("test",hu,hu),window.removeEventListener("test",hu,hu)}catch{lh=!1}var hu,ll=lh?{passive:!1}:!1;var k2=function(e){return e.tagName==="TEXTAREA"},QS=function(e,t){if(!(e instanceof Element))return!1;var a=window.getComputedStyle(e);return a[t]!=="hidden"&&!(a.overflowY===a.overflowX&&!k2(e)&&a[t]==="visible")},y2=function(e){return QS(e,"overflowY")},v2=function(e){return QS(e,"overflowX")},nh=function(e,t){var a=t.ownerDocument,o=t;do{typeof ShadowRoot<"u"&&o instanceof ShadowRoot&&(o=o.host);var r=WS(e,o);if(r){var l=YS(e,o),n=l[1],s=l[2];if(n>s)return!0}o=o.parentNode}while(o&&o!==a.body);return!1},b2=function(e){var t=e.scrollTop,a=e.scrollHeight,o=e.clientHeight;return[t,a,o]},x2=function(e){var t=e.scrollLeft,a=e.scrollWidth,o=e.clientWidth;return[t,a,o]},WS=function(e,t){return e==="v"?y2(t):v2(t)},YS=function(e,t){return e==="v"?b2(t):x2(t)},S2=function(e,t){return e==="h"&&t==="rtl"?-1:1},KS=function(e,t,a,o,r){var l=S2(e,window.getComputedStyle(t).direction),n=l*o,s=a.target,u=t.contains(s),i=!1,d=n>0,f=0,p=0;do{if(!s)break;var g=YS(e,s),L=g[0],y=g[1],S=g[2],c=y-S-l*L;(L||c)&&WS(e,s)&&(f+=c,p+=L);var m=s.parentNode;s=m&&m.nodeType===Node.DOCUMENT_FRAGMENT_NODE?m.host:m}while(!u&&s!==document.body||u&&(t.contains(s)||t===s));return(d&&(r&&Math.abs(f)<1||!r&&n>f)||!d&&(r&&Math.abs(p)<1||!r&&-n>p))&&(i=!0),i};var Gc=function(e){return"changedTouches"in e?[e.changedTouches[0].clientX,e.changedTouches[0].clientY]:[0,0]},ZS=function(e){return[e.deltaX,e.deltaY]},JS=function(e){return e&&"current"in e?e.current:e},L2=function(e,t){return e[0]===t[0]&&e[1]===t[1]},C2=function(e){return`
  .block-interactivity-`.concat(e,` {pointer-events: none;}
  .allow-interactivity-`).concat(e,` {pointer-events: all;}
`)},I2=0,In=[];function $S(e){var t=_e.useRef([]),a=_e.useRef([0,0]),o=_e.useRef(),r=_e.useState(I2++)[0],l=_e.useState(pu)[0],n=_e.useRef(e);_e.useEffect(function(){n.current=e},[e]),_e.useEffect(function(){if(e.inert){document.body.classList.add("block-interactivity-".concat(r));var y=US([e.lockRef.current],(e.shards||[]).map(JS),!0).filter(Boolean);return y.forEach(function(S){return S.classList.add("allow-interactivity-".concat(r))}),function(){document.body.classList.remove("block-interactivity-".concat(r)),y.forEach(function(S){return S.classList.remove("allow-interactivity-".concat(r))})}}},[e.inert,e.lockRef.current,e.shards]);var s=_e.useCallback(function(y,S){if("touches"in y&&y.touches.length===2||y.type==="wheel"&&y.ctrlKey)return!n.current.allowPinchZoom;var c=Gc(y),m=a.current,h="deltaX"in y?y.deltaX:m[0]-c[0],b="deltaY"in y?y.deltaY:m[1]-c[1],v,T=y.target,I=Math.abs(h)>Math.abs(b)?"h":"v";if("touches"in y&&I==="h"&&T.type==="range")return!1;var w=window.getSelection(),P=w&&w.anchorNode,O=P?P===T||P.contains(T):!1;if(O)return!1;var N=nh(I,T);if(!N)return!0;if(N?v=I:(v=I==="v"?"h":"v",N=nh(I,T)),!N)return!1;if(!o.current&&"changedTouches"in y&&(h||b)&&(o.current=v),!v)return!0;var se=o.current||v;return KS(se,S,y,se==="h"?h:b,!0)},[]),u=_e.useCallback(function(y){var S=y;if(!(!In.length||In[In.length-1]!==l)){var c="deltaY"in S?ZS(S):Gc(S),m=t.current.filter(function(v){return v.name===S.type&&(v.target===S.target||S.target===v.shadowParent)&&L2(v.delta,c)})[0];if(m&&m.should){S.cancelable&&S.preventDefault();return}if(!m){var h=(n.current.shards||[]).map(JS).filter(Boolean).filter(function(v){return v.contains(S.target)}),b=h.length>0?s(S,h[0]):!n.current.noIsolation;b&&S.cancelable&&S.preventDefault()}}},[]),i=_e.useCallback(function(y,S,c,m){var h={name:y,delta:S,target:c,should:m,shadowParent:w2(c)};t.current.push(h),setTimeout(function(){t.current=t.current.filter(function(b){return b!==h})},1)},[]),d=_e.useCallback(function(y){a.current=Gc(y),o.current=void 0},[]),f=_e.useCallback(function(y){i(y.type,ZS(y),y.target,s(y,e.lockRef.current))},[]),p=_e.useCallback(function(y){i(y.type,Gc(y),y.target,s(y,e.lockRef.current))},[]);_e.useEffect(function(){return In.push(l),e.setCallbacks({onScrollCapture:f,onWheelCapture:f,onTouchMoveCapture:p}),document.addEventListener("wheel",u,ll),document.addEventListener("touchmove",u,ll),document.addEventListener("touchstart",d,ll),function(){In=In.filter(function(y){return y!==l}),document.removeEventListener("wheel",u,ll),document.removeEventListener("touchmove",u,ll),document.removeEventListener("touchstart",d,ll)}},[]);var g=e.removeScrollBar,L=e.inert;return _e.createElement(_e.Fragment,null,L?_e.createElement(l,{styles:C2(r)}):null,g?_e.createElement(rh,{noRelative:e.noRelative,gapMode:e.gapMode}):null)}function w2(e){for(var t=null;e!==null;)e instanceof ShadowRoot&&(t=e.host,e=e.host),e=e.parentNode;return t}var e0=Jp(Fc,$S);var t0=Vc.forwardRef(function(e,t){return Vc.createElement(mu,aa({},e,{ref:t,sideCar:e0}))});t0.classNames=mu.classNames;var sh=t0;var R2=function(e){if(typeof document>"u")return null;var t=Array.isArray(e)?e[0]:e;return t.ownerDocument.body},wn=new WeakMap,jc=new WeakMap,Xc={},uh=0,a0=function(e){return e&&(e.host||a0(e.parentNode))},A2=function(e,t){return t.map(function(a){if(e.contains(a))return a;var o=a0(a);return o&&e.contains(o)?o:(console.error("aria-hidden",a,"in not contained inside",e,". Doing nothing"),null)}).filter(function(a){return!!a})},T2=function(e,t,a,o){var r=A2(t,Array.isArray(e)?e:[e]);Xc[a]||(Xc[a]=new WeakMap);var l=Xc[a],n=[],s=new Set,u=new Set(r),i=function(f){!f||s.has(f)||(s.add(f),i(f.parentNode))};r.forEach(i);var d=function(f){!f||u.has(f)||Array.prototype.forEach.call(f.children,function(p){if(s.has(p))d(p);else try{var g=p.getAttribute(o),L=g!==null&&g!=="false",y=(wn.get(p)||0)+1,S=(l.get(p)||0)+1;wn.set(p,y),l.set(p,S),n.push(p),y===1&&L&&jc.set(p,!0),S===1&&p.setAttribute(a,"true"),L||p.setAttribute(o,"true")}catch(c){console.error("aria-hidden: cannot operate on ",p,c)}})};return d(t),s.clear(),uh++,function(){n.forEach(function(f){var p=wn.get(f)-1,g=l.get(f)-1;wn.set(f,p),l.set(f,g),p||(jc.has(f)||f.removeAttribute(o),jc.delete(f)),g||f.removeAttribute(a)}),uh--,uh||(wn=new WeakMap,wn=new WeakMap,jc=new WeakMap,Xc={})}},o0=function(e,t,a){a===void 0&&(a="data-aria-hidden");var o=Array.from(Array.isArray(e)?e:[e]),r=t||R2(e);return r?(o.push.apply(o,Array.from(r.querySelectorAll("[aria-live], script"))),T2(o,r,a,"aria-hidden")):function(){return null}};var ht=M(ee(),1);var Qc=M(ne(),1);function r0(e){let t=E2(e),a=ht.forwardRef((o,r)=>{let{children:l,...n}=o,s=ht.Children.toArray(l),u=s.find(M2);if(u){let i=u.props.children,d=s.map(f=>f===u?ht.Children.count(i)>1?ht.Children.only(null):ht.isValidElement(i)?i.props.children:null:f);return(0,Qc.jsx)(t,{...n,ref:r,children:ht.isValidElement(i)?ht.cloneElement(i,void 0,d):null})}return(0,Qc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function E2(e){let t=ht.forwardRef((a,o)=>{let{children:r,...l}=a;if(ht.isValidElement(r)){let n=B2(r),s=O2(l,r.props);return r.type!==ht.Fragment&&(s.ref=o?Xr(o,n):n),ht.cloneElement(r,s)}return ht.Children.count(r)>1?ht.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var D2=Symbol("radix.slottable");function M2(e){return ht.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===D2}function O2(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function B2(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var Ee=M(ne(),1),Yc="Dialog",[l0,DN]=dS(Yc),[P2,Fa]=l0(Yc),n0=e=>{let{__scopeDialog:t,children:a,open:o,defaultOpen:r,onOpenChange:l,modal:n=!0}=e,s=Pe.useRef(null),u=Pe.useRef(null),[i,d]=mS({prop:o,defaultProp:r??!1,onChange:l,caller:Yc});return(0,Ee.jsx)(P2,{scope:t,triggerRef:s,contentRef:u,contentId:Bc(),titleId:Bc(),descriptionId:Bc(),open:i,onOpenChange:d,onOpenToggle:Pe.useCallback(()=>d(f=>!f),[d]),modal:n,children:a})};n0.displayName=Yc;var s0="DialogTrigger",N2=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Fa(s0,a),l=za(t,r.triggerRef);return(0,Ee.jsx)(ha.button,{type:"button","aria-haspopup":"dialog","aria-expanded":r.open,"aria-controls":r.contentId,"data-state":dh(r.open),...o,ref:l,onClick:to(e.onClick,r.onOpenToggle)})});N2.displayName=s0;var ih="DialogPortal",[U2,u0]=l0(ih,{forceMount:void 0}),i0=e=>{let{__scopeDialog:t,forceMount:a,children:o,container:r}=e,l=Fa(ih,t);return(0,Ee.jsx)(U2,{scope:t,forceMount:a,children:Pe.Children.map(o,n=>(0,Ee.jsx)(fu,{present:a||l.open,children:(0,Ee.jsx)(Xp,{asChild:!0,container:r,children:n})}))})};i0.displayName=ih;var Wc="DialogOverlay",c0=Pe.forwardRef((e,t)=>{let a=u0(Wc,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=Fa(Wc,e.__scopeDialog);return l.modal?(0,Ee.jsx)(fu,{present:o||l.open,children:(0,Ee.jsx)(z2,{...r,ref:t})}):null});c0.displayName=Wc;var q2=r0("DialogOverlay.RemoveScroll"),z2=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Fa(Wc,a);return(0,Ee.jsx)(sh,{as:q2,allowPinchZoom:!0,shards:[r.contentRef],children:(0,Ee.jsx)(ha.div,{"data-state":dh(r.open),...o,ref:t,style:{pointerEvents:"auto",...o.style}})})}),nl="DialogContent",d0=Pe.forwardRef((e,t)=>{let a=u0(nl,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=Fa(nl,e.__scopeDialog);return(0,Ee.jsx)(fu,{present:o||l.open,children:l.modal?(0,Ee.jsx)(_2,{...r,ref:t}):(0,Ee.jsx)(H2,{...r,ref:t})})});d0.displayName=nl;var _2=Pe.forwardRef((e,t)=>{let a=Fa(nl,e.__scopeDialog),o=Pe.useRef(null),r=za(t,a.contentRef,o);return Pe.useEffect(()=>{let l=o.current;if(l)return o0(l)},[]),(0,Ee.jsx)(f0,{...e,ref:r,trapFocus:a.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:to(e.onCloseAutoFocus,l=>{l.preventDefault(),a.triggerRef.current?.focus()}),onPointerDownOutside:to(e.onPointerDownOutside,l=>{let n=l.detail.originalEvent,s=n.button===0&&n.ctrlKey===!0;(n.button===2||s)&&l.preventDefault()}),onFocusOutside:to(e.onFocusOutside,l=>l.preventDefault())})}),H2=Pe.forwardRef((e,t)=>{let a=Fa(nl,e.__scopeDialog),o=Pe.useRef(!1),r=Pe.useRef(!1);return(0,Ee.jsx)(f0,{...e,ref:t,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:l=>{e.onCloseAutoFocus?.(l),l.defaultPrevented||(o.current||a.triggerRef.current?.focus(),l.preventDefault()),o.current=!1,r.current=!1},onInteractOutside:l=>{e.onInteractOutside?.(l),l.defaultPrevented||(o.current=!0,l.detail.originalEvent.type==="pointerdown"&&(r.current=!0));let n=l.target;a.triggerRef.current?.contains(n)&&l.preventDefault(),l.detail.originalEvent.type==="focusin"&&r.current&&l.preventDefault()}})}),f0=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,trapFocus:o,onOpenAutoFocus:r,onCloseAutoFocus:l,...n}=e,s=Fa(nl,a),u=Pe.useRef(null),i=za(t,u);return NS(),(0,Ee.jsxs)(Ee.Fragment,{children:[(0,Ee.jsx)(jp,{asChild:!0,loop:!0,trapped:o,onMountAutoFocus:r,onUnmountAutoFocus:l,children:(0,Ee.jsx)(Fp,{role:"dialog",id:s.contentId,"aria-describedby":s.descriptionId,"aria-labelledby":s.titleId,"data-state":dh(s.open),...n,ref:i,onDismiss:()=>s.onOpenChange(!1)})}),(0,Ee.jsxs)(Ee.Fragment,{children:[(0,Ee.jsx)(F2,{titleId:s.titleId}),(0,Ee.jsx)(V2,{contentRef:u,descriptionId:s.descriptionId})]})]})}),ch="DialogTitle",m0=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Fa(ch,a);return(0,Ee.jsx)(ha.h2,{id:r.titleId,...o,ref:t})});m0.displayName=ch;var p0="DialogDescription",h0=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Fa(p0,a);return(0,Ee.jsx)(ha.p,{id:r.descriptionId,...o,ref:t})});h0.displayName=p0;var g0="DialogClose",k0=Pe.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Fa(g0,a);return(0,Ee.jsx)(ha.button,{type:"button",...o,ref:t,onClick:to(e.onClick,()=>r.onOpenChange(!1))})});k0.displayName=g0;function dh(e){return e?"open":"closed"}var y0="DialogTitleWarning",[MN,v0]=cS(y0,{contentName:nl,titleName:ch,docsSlug:"dialog"}),F2=({titleId:e})=>{let t=v0(y0),a=`\`${t.contentName}\` requires a \`${t.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${t.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${t.docsSlug}`;return Pe.useEffect(()=>{e&&(document.getElementById(e)||console.error(a))},[a,e]),null},G2="DialogDescriptionWarning",V2=({contentRef:e,descriptionId:t})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${v0(G2).contentName}}.`;return Pe.useEffect(()=>{let r=e.current?.getAttribute("aria-describedby");t&&r&&(document.getElementById(t)||console.warn(o))},[o,e,t]),null},b0=n0;var x0=i0,S0=c0,L0=d0,C0=m0,I0=h0,w0=k0;var jt=M(ne(),1);function fr({...e}){return(0,jt.jsx)(b0,{"data-slot":"dialog",...e})}function X2({...e}){let t=sl.useContext(zs);return t?(0,jt.jsx)(x0,{"data-slot":"dialog-portal",container:t,...e}):null}function Q2({children:e}){let t=sl.useContext(zs),[a,o]=sl.useState(!1);return sl.useEffect(()=>o(!0),[]),a&&t?(0,R0.createPortal)(e,t):null}function W2({className:e,...t}){return(0,jt.jsx)(S0,{"data-slot":"dialog-overlay",className:ut("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",e),...t})}function mr({className:e,children:t,showCloseButton:a=!0,singleContainer:o=!1,...r}){return(0,jt.jsxs)(o?Q2:X2,{"data-slot":"dialog-portal",children:[(0,jt.jsx)(W2,{}),(0,jt.jsxs)(L0,{"data-slot":"dialog-content",className:ut("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",e),...r,children:[t,a&&(0,jt.jsxs)(w0,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,jt.jsx)($r,{}),(0,jt.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function A0({className:e,...t}){return(0,jt.jsx)("div",{"data-slot":"dialog-header",className:ut("flex flex-col gap-2 text-center sm:text-left",e),...t})}function Rn({className:e,...t}){return(0,jt.jsx)("div",{"data-slot":"dialog-footer",className:ut("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",e),...t})}function pr({className:e,...t}){return(0,jt.jsx)(C0,{"data-slot":"dialog-title",className:ut("text-lg leading-none font-semibold",e),...t})}function hr({className:e,...t}){return(0,jt.jsx)(I0,{"data-slot":"dialog-description",className:ut("text-muted-foreground text-sm",e),...t})}var gr=M(ne(),1);function T0({title:e,updatedAt:t,actions:a}){return(0,gr.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,gr.jsxs)("div",{className:"flex items-center gap-3",children:[(0,gr.jsx)(ir,{"aria-hidden":"true",className:"size-7"}),(0,gr.jsxs)("div",{children:[(0,gr.jsx)("h1",{className:"text-xl font-semibold",children:e}),(0,gr.jsxs)("p",{className:"text-xs text-blue-100",children:["\u6570\u636E\u66F4\u65B0\u65F6\u95F4\uFF1A",t]})]})]}),a]})}var An="/api/inventory-management/stocktake";function fh(e,t,a){let o=new URLSearchParams({...e,id:t,variant:a,browse:"1"});return`${An}/photo?${o}`}async function E0(e,t,a,o,r){let l=new FormData;for(let[s,u]of Object.entries({...e,source:a,clientMutationId:o}))l.append(s,u);l.append("file",t);let{data:n}=await Vt({url:`${An}/photo`,method:"POST",data:l,timeout:9e4,signal:r});if(typeof n?.id!="string"||!n.id||n.source!==a||typeof n.uploadedAt!="string"||!Number.isFinite(Date.parse(n.uploadedAt))||typeof n.uploadedBy!="string"||!n.uploadedBy)throw new Error("\u672A\u53D6\u5F97\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5");return n}async function gu(e,t){return(await Vt({url:`${An}/${e}`,method:"GET",params:t,timeout:2e4})).data}async function ul(e,t,a=2e4){return(await Vt({url:`${An}/${e}`,method:"POST",data:t,timeout:a})).data}async function D0(e){let t=await Vt({url:`${An}/people`,method:"GET",params:{query:e,limit:30},timeout:6e4});if(!Array.isArray(t.data))throw new Error("\u76D8\u70B9\u4EBA\u5458\u641C\u7D22\u8FD4\u56DE\u683C\u5F0F\u65E0\u6548");return t.data}var ku=e=>gu("overview",{month:e,browse:"1"});async function M0(e,t,a,o,r=!1){let{data:l}=await Vt.get(`${An}/pending-quantities`,{params:{month:e,building:t,scope:a,browse:"1",...r&&{refresh:"1"}},signal:o,timeout:3e4});if(!Array.isArray(l?.rows)||!Number.isSafeInteger(l.unavailable))throw new Error("\u53F0\u8D26\u6570\u636E\u6682\u672A\u8BFB\u5230");return l}var O0=(e,t,a)=>gu("export",{month:e,building:t,scope:a});async function yu(e,t,a="sample"){let o=await gu("sheet",{browse:"1",month:e,building:t,scope:a});if(o===""||o===null)return null;if(!o||typeof o!="object"||!Array.isArray(o.lines))throw new Error("\u76D8\u70B9\u6E05\u5355\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");if(o.month!==e||o.building!==t||(o.scope??"sample")!==a)throw new Error("\u8FD4\u56DE\u7684\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u3001\u697C\u680B\u6216\u76D8\u70B9\u7C7B\u578B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u91CD\u8BD5");return o.scope?o:{...o,scope:a}}var B0=e=>ul("generate",e);function P0(e){let t=e;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||t?.name==="TimeoutError"}async function N0(e){let t=await ul("notify",e),a=["sent","completed","missing","pending","review","unavailable"];if(!Array.isArray(t?.results)||t.results.some(o=>!o||typeof o.building!="string"||!a.includes(o.status)||!Number.isSafeInteger(o.sent)||o.sent<0))throw new Error("\u901A\u77E5\u7ED3\u679C\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");return t}var Kc=e=>gu("bulk-status",{id:e.id,month:e.month,building:e.building});async function mh(e,t){let a=Date.now()+12e4;for(;;){if(t?.(e),e.status==="error")throw new Error(e.error||"\u6279\u91CF\u786E\u8BA4\u5931\u8D25\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u8BD5");if(e.status==="success"){let o=await yu(e.month,e.building,"review");if(!o)throw new Error("\u6279\u91CF\u786E\u8BA4\u7ED3\u679C\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u65B0\u67E5\u8BE2");return o}if(!["queued","running"].includes(e.status))throw new Error("\u6279\u91CF\u786E\u8BA4\u4EFB\u52A1\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38");if(Date.now()>=a)throw new Error("\u4EFB\u52A1\u4ECD\u5728\u540E\u53F0\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u67E5\u8BE2\u539F\u4EFB\u52A1\u7ED3\u679C");await new Promise(o=>setTimeout(o,2e3));try{e=await Kc(e)}catch{throw new Error("\u4EFB\u52A1\u7ED3\u679C\u67E5\u8BE2\u5931\u8D25\uFF0C\u539F\u4EFB\u52A1\u7EE7\u7EED\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u65B0\u67E5\u8BE2")}}}async function U0(e,t){let a;try{a=await ul("bulk-confirm",e)}catch(o){try{a=await Kc({...e,id:e.clientMutationId})}catch{throw o}}return"lines"in a&&Array.isArray(a.lines)?a:mh(a,t)}var q0=e=>ul("bulk-undo",e),z0=(e,t,a)=>gu("sync-status",{month:e,building:t,scope:a}),_0=e=>ul("retry-sync",e);async function H0(e,t){try{return await ul(e,t,35e3)}catch(a){let o=a;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(o?.code||"")&&o?.name!=="TimeoutError"&&![502,503,504].includes(o?.response?.status||0))throw a;let r=await yu(t.month,t.building,t.scope).catch(()=>null),l=r?.lines.find(n=>n.inventory.recordId===t.recordId);if(r&&l?.version===t.expectedVersion+1&&l.sync?.clientMutationId===t.clientMutationId&&l.sync.version===l.version)return{line:l,sheetVersion:r.version};throw a}}var F0=e=>ul("complete",e);function j0(e){return JSON.stringify([e.accountId||e.principalFingerprint||"",e.impersonation?.actorAccountId||"",e.authorizationVersion??null,e.role,e.purchaseBuilding,e.buildings||[],e.specialties||[],e.effectiveAuthorization||null,e.personalRules||[]])}var Y2="inventory-stocktake-drafts:v1:";function K2(e){let t=2166136261;for(let a=0;a<e.length;a++)t=Math.imul(t^e.charCodeAt(a),16777619);return(t>>>0).toString(16)}function To(e){return!!(e&&typeof e=="object"&&!Array.isArray(e))}function ph(e){return!To(e)||typeof e.quantity!="string"||e.quantity.length>100||typeof e.note!="string"||e.note.length>1e3||typeof e.dirty!="boolean"||e.baseVersion!==void 0&&(!Number.isSafeInteger(e.baseVersion)||e.baseVersion<0)||e.quantityUnit!==void 0&&typeof e.quantityUnit!="string"||e.person!==null&&(!To(e.person)||typeof e.person.recordId!="string"||typeof e.person.openId!="string"||typeof e.person.name!="string")?!1:e.retry===null||To(e.retry)&&typeof e.retry.signature=="string"&&To(e.retry.request)&&typeof e.retry.request.clientMutationId=="string"&&!!e.retry.request.clientMutationId}function G0(e,t){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(e))return!1;if(!t.retry)return!0;try{let[a,o]=JSON.parse(t.retry.signature),{clientMutationId:r,...l}=t.retry.request;return["draft","confirm","refresh-line"].includes(a)&&JSON.stringify(o)===JSON.stringify(l)&&e===`${l.scope||"sample"}:${l.month}:${l.building}:${l.recordId}`}catch{return!1}}function V0(e,t){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(e)||!To(t))return!1;if(t.retry!==null){if(!To(t.retry)||!To(t.retry.request)||typeof t.retry.signature!="string")return!1;let{clientMutationId:a,...o}=t.retry.request;if(typeof a!="string"||!a||!Number.isSafeInteger(o.expectedVersion)||!Array.isArray(o.lines)||!o.lines.length||o.scope!=="review"||e!==`bulk:review:${o.month}:${o.building}`||JSON.stringify(o)!==t.retry.signature)return!1}return t.accepted!==null&&(!To(t.accepted)||typeof t.accepted.id!="string"||!t.accepted.id||e!==`bulk:review:${t.accepted.month}:${t.accepted.building}`||!["queued","running","success","error"].includes(t.accepted.status))?!1:!!(t.retry||t.accepted)}var tt=class extends Map{constructor(a,o){super();ro(this,"errors",new Map);ro(this,"blocked",new Map);ro(this,"tasks",new Map);ro(this,"owner");ro(this,"permission");ro(this,"prefix");ro(this,"storage");ro(this,"hasIdentity");this.hasIdentity=!!(a.accountId||a.principalFingerprint),this.owner=JSON.stringify([a.accountId||a.principalFingerprint||"",a.impersonation?.actorAccountId||""]),this.permission=JSON.stringify([a.authorizationVersion??null,a.role,a.purchaseBuilding,a.buildings||[],a.specialties||[],a.effectiveAuthorization||null,a.personalRules||[]]);let r=Y2+encodeURIComponent(this.owner)+":";this.prefix=r+K2(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!a.accountId&&!a.principalFingerprint))try{for(let l=0;l<this.storage.length;l++){let n=this.storage.key(l);if(n?.startsWith(r))try{let s=JSON.parse(this.storage.getItem(n)||"null");if(!To(s)||s.version!==1||s.owner!==this.owner||typeof s.key!="string")throw new Error("invalid");if(s.permission!==this.permission){this.blocked.set(s.key,[...this.blocked.get(s.key)||[],n]);continue}if(n!==this.prefix+encodeURIComponent(s.key))throw new Error("invalid");if(s.key.startsWith("bulk:")&&V0(s.key,s.value))this.tasks.set(s.key,s.value);else if(ph(s.value)&&G0(s.key,s.value))super.set(s.key,s.value);else throw new Error("invalid")}catch{this.errors.set("*","\u76D8\u70B9\u6062\u590D\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\u540E\u7EE7\u7EED")}}}catch{this.errors.set("*","\u672C\u6D4F\u89C8\u5668\u6682\u4E0D\u80FD\u8BFB\u53D6\u76D8\u70B9\u8349\u7A3F\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u540E\u91CD\u8BD5")}}issue(a){return this.errors.get("*")||this.errors.get(a)||(this.blocked.has(a)?"\u8BE5\u6761\u76D8\u70B9\u6709\u6743\u9650\u53D8\u66F4\u524D\u7684\u672A\u5B8C\u6210\u8BF7\u6C42\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559":"")}recoveryBlocked(a){return this.errors.has("*")||this.blocked.has(a)}write(a,o){if(!this.recoveryBlocked(a))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let r=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:a,value:o});if(r.length>2e6)throw new Error("too large");let l=this.prefix+encodeURIComponent(a);if(this.storage.setItem(l,r),this.storage.getItem(l)!==r)throw new Error("readback");this.errors.delete(a)}catch{this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u672A\u80FD\u5B89\u5168\u4FDD\u5B58\u5230\u6D4F\u89C8\u5668\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u5E76\u91CD\u8BD5\uFF1B\u672C\u6B21\u4E0D\u4F1A\u63D0\u4EA4")}}set(a,o){return!ph(o)||!G0(a,o)?(this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u683C\u5F0F\u65E0\u6548\uFF0C\u672A\u63D0\u4EA4"),this):(this.write(a,o),super.set(a,o),this)}delete(a){if(this.recoveryBlocked(a))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(a);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(a)}catch{return this.errors.set(a,"\u672C\u5730\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),!1}return super.delete(a)}canDiscardObsoleteDraft(a){let o=this.blocked.get(a);if(!o?.length||!this.storage||this.errors.has("*")||a.startsWith("bulk:"))return!1;try{return o.every(r=>{let l=JSON.parse(this.storage.getItem(r)||"null");return l?.owner===this.owner&&l.key===a&&ph(l.value)&&l.value.retry===null})}catch{return!1}}discardObsoleteDraft(a){if(!this.canDiscardObsoleteDraft(a))return!1;try{for(let o of this.blocked.get(a)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(a),this.errors.delete(a),!0}catch{return!1}}clearConfirmed(a){try{for(let o of this.blocked.get(a)||[])this.storage?.removeItem(o);this.blocked.delete(a)}catch{this.errors.set(a,"\u5DF2\u786E\u8BA4\u7ED3\u679C\u7684\u65E7\u6062\u590D\u8BB0\u5F55\u6E05\u7406\u5931\u8D25\uFF0C\u8BF7\u5237\u65B0\u6838\u5BF9");return}this.delete(a)}saveTask(a,o){if(!V0(a,o)){this.errors.set(a,"\u539F\u6279\u91CF\u76D8\u70B9\u8BF7\u6C42\u683C\u5F0F\u65E0\u6CD5\u6838\u9A8C\uFF0C\u5DF2\u4FDD\u7559\u539F\u8BB0\u5F55");return}this.write(a,o),this.tasks.set(a,o)}readTask(a){return this.issue(a)?null:this.tasks.get(a)||null}deleteTask(a){this.delete(a),this.tasks.delete(a)}assertSaved(a){let o=this.issue(a);if(o)throw new Error(o);if(!this.storage)throw new Error("\u76D8\u70B9\u8BF7\u6C42\u65E0\u6CD5\u5B89\u5168\u4FDD\u5B58\uFF0C\u672C\u6B21\u672A\u63D0\u4EA4")}};function X0(e,t,a,o){return a||{signature:JSON.stringify([e,t]),request:{...t,clientMutationId:o()}}}function Q0(e,t,a,o){if(a.status==="confirmed"){e instanceof tt?e.clearConfirmed(t):e.delete(t);return}let r=Ou(a,o);r?e.set(t,{...o,baseVersion:a.version,quantityUnit:a.inventory.unit,dirty:r,retry:null}):e.delete(t)}function W0(e,t,a){return!a||e.get(t)?.retry||e instanceof tt&&e.recoveryBlocked(t)?!1:(e.delete(t),!e.has(t)&&!(e instanceof tt&&e.issue(t)))}var ct=M(ee(),1);function Z2(e){return e?.status==="error"&&e.error==="\u5386\u53F2\u56DE\u6267\u5F85\u6838\u5BF9\uFF0C\u672A\u52A0\u5165\u706F\u5854\u540C\u6B65\u961F\u5217"}function Y0(e){return Z2(e.sync)?"historical":e.sync?.version===e.version?e.sync.status:"pending"}var ga=M(ee(),1);var Ga=M(ne(),1);function Zc({value:e,onChange:t,search:a,disabled:o,label:r}){let[l,n]=(0,ga.useState)(""),[s,u]=(0,ga.useState)([]),[i,d]=(0,ga.useState)("idle"),[f,p]=(0,ga.useState)(!1),[g,L]=(0,ga.useState)(0),y=(0,ga.useRef)(0),S=(0,ga.useId)();return(0,ga.useEffect)(()=>{e&&(n(""),p(!1))},[e]),(0,ga.useEffect)(()=>{let c=++y.current;if(!f||e||!l.trim()){d("idle");return}d("loading"),u([]);let m=window.setTimeout(()=>{a(l.trim()).then(h=>{y.current===c&&(u(h),d("ready"))}).catch(()=>{y.current===c&&d("error")})},180);return()=>{window.clearTimeout(m),y.current===c&&y.current++}},[l,f,e,a,g]),(0,Ga.jsxs)("div",{className:"stocktake-person",onBlur:c=>{c.currentTarget.contains(c.relatedTarget)||p(!1)},children:[(0,Ga.jsx)(_a,{"aria-label":r,role:"combobox","aria-expanded":f&&!e&&!!l.trim(),"aria-controls":S,"aria-autocomplete":"list",value:e?.name??l,disabled:o,placeholder:"\u59D3\u540D / \u5DE5\u53F7",autoComplete:"off",onFocus:()=>p(!0),onKeyDown:c=>{c.key==="Escape"&&p(!1)},onChange:c=>{y.current++,n(c.target.value),p(!0),t(null)}}),f&&!e&&l.trim()&&(0,Ga.jsxs)("div",{id:S,className:"stocktake-person-results",role:"listbox","aria-label":"\u5728\u804C\u5458\u5DE5",children:[i==="loading"&&(0,Ga.jsx)("p",{role:"status",children:"\u67E5\u627E\u4E2D\u2026"}),i==="error"&&(0,Ga.jsx)("button",{type:"button",onClick:()=>L(c=>c+1),children:"\u641C\u7D22\u5931\u8D25\uFF0C\u91CD\u8BD5"}),i==="ready"&&(s.length?s.map(c=>(0,Ga.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{y.current++,t(c),n(""),p(!1)},children:[(0,Ga.jsx)("span",{children:c.name}),(0,Ga.jsx)("small",{children:[c.employeeNo,c.building,c.position].filter(Boolean).join(" \xB7 ")})]},`${c.recordId}:${c.openId}`)):(0,Ga.jsx)("p",{children:"\u65E0\u5339\u914D\u5728\u804C\u5458\u5DE5"}))]})]})}var St=M(ee(),1);var ce=M(ne(),1),hh="image/jpeg,image/png,image/webp",J2={camera:"\u62CD\u7167\u5165\u53E3",album:"\u76F8\u518C\u6216\u6587\u4EF6",paste:"\u526A\u8D34\u677F",drop:"\u62D6\u653E"};function $2(e){let t=e;return t?.response?.status===400&&t.response.data?.detail==="Bad Request"?"\u7167\u7247\u8BF7\u6C42\u683C\u5F0F\u672A\u88AB\u63A5\u6536\uFF0C\u8BF7\u91CD\u65B0\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||[502,504].includes(t?.response?.status||0)?"\u6682\u672A\u6536\u5230\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u70B9\u51FB\u91CD\u8BD5\u4E0A\u4F20\u3002":Je(e)}function J0({target:e,name:t,photos:a=[],canUpload:o,onBusy:r,onPhotoSaved:l,children:n}){let s=(0,St.useRef)(null),u=(0,St.useRef)(null),i=(0,St.useRef)(null),[d,f]=(0,St.useState)(!1),[p,g]=(0,St.useState)(!1),[L,y]=(0,St.useState)([]),[S,c]=(0,St.useState)(""),[m,h]=(0,St.useState)(""),[b,v]=(0,St.useState)(null),T=a.length>=6,I=T?`\u5DF2\u8FBE\u5230\u6BCF\u6761 ${6} \u5F20\u7167\u7247\u4E0A\u9650`:void 0,w=!o||d||T||L.length>0;(0,St.useEffect)(()=>()=>i.current?.abort(),[]);async function P(H){if(!o||i.current||!H.length)return;let F=new AbortController;i.current=F,f(!0),c(""),h(""),y([]),r(!0);let Z=0;try{for(;Z<H.length;Z++){let J=H[Z],He=await E0(e,J.file,J.source,J.id,F.signal);l(e,He)}h(`\u5DF2\u4FDD\u5B58 ${H.length} \u5F20`)}catch(J){F.signal.aborted||(y(H.slice(Z)),c(`${H[Z].file.name}\uFF1A${$2(J)}`))}finally{i.current=null,f(!1),r(!1)}}function O(H,F){if(!H.length||w||i.current)return;if(h(""),H.length+a.length>6){c(`\u6BCF\u6761\u8BB0\u5F55\u6700\u591A ${6} \u5F20\uFF0C\u8FD8\u53EF\u6DFB\u52A0 ${6-a.length} \u5F20\u3002`);return}let Z=H.find(J=>!hh.split(",").includes(J.type)||!J.size||J.size>10485760);if(Z){c(`${Z.name}\uFF1A\u8BF7\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247\uFF0C\u6BCF\u5F20\u4E0D\u8D85\u8FC7 ${10485760/1024/1024} MB\u3002`);return}P(H.map(J=>({file:J,source:F,id:Ta()})))}function N(H){if(!H.currentTarget.contains(H.target))return;let F=Array.from(H.clipboardData.files),Z=F.length?F:Array.from(H.clipboardData.items).filter(J=>J.kind==="file").map(J=>J.getAsFile()).filter(J=>J!==null);Z.length&&!w&&(H.preventDefault(),O(Z,"paste"))}function se(H){H.dataTransfer.types.includes("Files")&&(H.preventDefault(),g(!1),H.currentTarget.contains(H.target)&&O(Array.from(H.dataTransfer.files),"drop"))}return(0,ce.jsxs)("article",{className:`stocktake-row stocktake-photo-row${p?" is-dragging":""}`,"aria-label":`${t}\u76D8\u70B9`,tabIndex:o?0:void 0,onPaste:N,onDrop:se,onDragOver:H=>{!H.dataTransfer.types.includes("Files")||!H.currentTarget.contains(H.target)||(H.preventDefault(),H.dataTransfer.dropEffect=w?"none":"copy",w||g(!0))},onDragLeave:H=>{(!(H.relatedTarget instanceof Node)||!H.currentTarget.contains(H.relatedTarget))&&g(!1)},children:[n(o&&(0,ce.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247\u4E0A\u4F20`,title:I,children:[(0,ce.jsx)("input",{ref:s,type:"file",hidden:!0,accept:hh,capture:"environment",disabled:w,"aria-label":`\u62CD\u6444${t}\u6838\u9A8C\u7167\u7247`,onChange:H=>{let F=Array.from(H.target.files||[]);H.target.value="",O(F,"camera")}}),(0,ce.jsx)("input",{ref:u,type:"file",hidden:!0,accept:hh,multiple:!0,disabled:w,"aria-label":`\u9009\u62E9${t}\u6838\u9A8C\u7167\u7247`,onChange:H=>{let F=Array.from(H.target.files||[]);H.target.value="",O(F,"album")}}),L.length>0?(0,ce.jsxs)(ce.Fragment,{children:[(0,ce.jsx)(K,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u91CD\u8BD5\u4E0A\u4F20",title:"\u91CD\u8BD5\u4E0A\u4F20",onClick:()=>void P(L),children:(0,ce.jsx)(cu,{})}),(0,ce.jsx)(K,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u53D6\u6D88\u91CD\u8BD5",title:"\u53D6\u6D88\u91CD\u8BD5",onClick:()=>{y([]),c("")},children:(0,ce.jsx)($r,{})})]}):(0,ce.jsxs)(ce.Fragment,{children:[(0,ce.jsx)(K,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u62CD\u7167","aria-description":I,title:I||"\u62CD\u6444\u6838\u9A8C\u7167\u7247",disabled:w,onClick:()=>s.current?.click(),children:d?(0,ce.jsx)(zt,{className:"animate-spin","aria-hidden":"true"}):(0,ce.jsx)(ru,{"aria-hidden":"true"})}),(0,ce.jsx)(K,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u9009\u62E9\u76F8\u518C","aria-description":I,title:I||"\u4ECE\u76F8\u518C\u6216\u6587\u4EF6\u9009\u62E9\u7167\u7247",disabled:w,onClick:()=>u.current?.click(),children:(0,ce.jsx)(su,{"aria-hidden":"true"})})]}),(0,ce.jsx)("span",{role:"status",className:"sr-only",children:d?"\u4FDD\u5B58\u7167\u7247\u4E2D":m})]}),a.length>0&&(0,ce.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247`,children:a.map((H,F)=>(0,ce.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`\u67E5\u770B${t}\u7B2C ${F+1} \u5F20\u6838\u9A8C\u7167\u7247`,onClick:()=>v(H),children:[(0,ce.jsx)(Z0,{url:fh(e,H.id,"thumbnail"),thumbnail:!0}),F===0&&a.length>1&&(0,ce.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:a.length})]},H.id))})),S&&(0,ce.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:S}),b&&(0,ce.jsx)(fr,{open:!0,onOpenChange:H=>{H||v(null)},children:(0,ce.jsxs)(mr,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,ce.jsxs)(A0,{children:[(0,ce.jsxs)(pr,{children:[t," \xB7 \u6838\u9A8C\u7167\u7247"]}),(0,ce.jsxs)(hr,{children:[J2[b.source]," \xB7 ",b.uploadedBy," \xB7 \u767B\u8BB0\u4E8E ",new Date(b.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,ce.jsx)(Z0,{url:fh(e,b.id,"original")})]})})]})}function Z0({url:e,thumbnail:t=!1}){let a=(0,St.useContext)(qs)?.stocktakeImpersonating,[o,r]=(0,St.useState)(!1),[l,n]=(0,St.useState)();if((0,St.useEffect)(()=>{if(!a||o)return;let u=new AbortController,i="";return Vt.get(e,{responseType:"blob",signal:u.signal}).then(({data:d})=>{u.signal.aborted||(i=URL.createObjectURL(d),n({url:e,src:i}))}).catch(()=>{u.signal.aborted||r(!0)}),()=>{u.abort(),i&&URL.revokeObjectURL(i)}},[o,a,e]),o)return t?(0,ce.jsx)(nu,{"aria-hidden":"true"}):(0,ce.jsxs)("div",{className:"stocktake-evidence-status",children:["\u7167\u7247\u52A0\u8F7D\u5931\u8D25 ",(0,ce.jsx)(K,{variant:"outline",onClick:()=>{n(void 0),r(!1)},children:"\u91CD\u65B0\u52A0\u8F7D"})]});let s=a?l?.url===e?l.src:"":e;return s?(0,ce.jsx)("img",{src:s,alt:t?"":"\u5E26\u6C34\u5370\u7684\u76D8\u70B9\u6838\u9A8C\u7167\u7247",loading:t?"lazy":void 0,decoding:"async",onError:()=>r(!0),className:t?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,ce.jsx)(zt,{className:"animate-spin","aria-label":"\u6B63\u5728\u8BFB\u53D6\u7167\u7247"})}var Q=M(ne(),1),$0=(0,ct.memo)(function({line:t,month:a,scope:o="sample",readOnly:r,syncState:l,syncWorkerEnabled:n,searchPeople:s,onSaved:u,onPhotoSaved:i,onBusy:d,drafts:f}){let p=l??Y0(t),g=lr(),L=eo(g,"update",t.inventory),y=eo(g,"confirm",t.inventory),S=`${o}:${a}:${t.inventory.building}:${t.inventory.recordId}`,c=(0,ct.useId)(),m=t.status==="confirmed"||r||!L&&!y?void 0:f.get(S),h=t.inventory.unit,b=m&&!m.retry&&Vh(t,m)?{...m,baseVersion:t.version,quantityUnit:h,quantity:""}:m,[v,T]=(0,ct.useState)(b?.quantity??(t.actualQuantity===null?"":String(t.actualQuantity))),[I,w]=(0,ct.useState)(b?b.person:t.confirmer),[P,O]=(0,ct.useState)(!1),[N,se]=(0,ct.useState)(b?.note??t.note),[,H]=(0,ct.useState)(0),[F,Z]=(0,ct.useState)(b?.retry?"error":"ready"),[J,He]=(0,ct.useState)(null),[_,Fe]=(0,ct.useState)(b?.retry?"\u4E0A\u6B21\u4FDD\u5B58\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5\u3002":""),Ce=Ou(t,{quantity:v,person:I,note:N}),Y=(0,ct.useRef)(!1),re=(0,ct.useRef)(b?.retry??null),[he,xe]=(0,ct.useState)(t.version);he!==t.version&&(xe(t.version),!b&&!re.current&&(T(t.actualQuantity===null?"":String(t.actualQuantity)),w(t.confirmer),se(t.note))),(0,ct.useEffect)(()=>{if(r||!L&&!y)return;if(!Ce&&!re.current){f.delete(S);return}f.set(S,{baseVersion:b?.baseVersion??t.version,quantityUnit:re.current?b?.quantityUnit:h,quantity:v,person:I,note:N,dirty:Ce,retry:re.current});let ge=f instanceof tt?f.issue(S):"";ge&&(Fe(ge),Z("error"))},[f,S,v,I,N,Ce,h,r,L,y]),(0,ct.useEffect)(()=>{t.status==="confirmed"&&(T(String(t.actualQuantity)),w(t.confirmer),se(t.note),f instanceof tt?f.clearConfirmed(S):f.delete(S))},[t.status,t.actualQuantity,t.confirmer,t.note,f,S]);let ae=!!re.current,G;try{G=re.current?JSON.parse(re.current.signature)[0]:void 0}catch{}let j=f instanceof tt?f.issue(S):"",Me=o==="review"&&f instanceof tt&&!!f.readTask(`bulk:review:${a}:${t.inventory.building}`),Dt=b?.baseVersion!==void 0&&b.baseVersion!==t.version&&!ae,Mt=P||!!Me||r||!L&&!y||t.status==="confirmed"||F==="submitting"||f instanceof tt&&f.recoveryBlocked(S)||Dt,Lt=!r&&(L||y)&&!Me&&!ae&&F!=="submitting"&&!(f instanceof tt&&f.recoveryBlocked(S)),Ie=!!Me||ae||Dt||!!j||r||!L&&!y||t.status==="confirmed"||F==="submitting",kt=v.trim()&&Number.isFinite(Number(v))?Math.round((Number(v)-t.inventory.quantity)*1e3)/1e3:null,Xt=()=>{Z("ready"),Fe("")};async function de(ge){if(Y.current||Mt||re.current&&G!==ge)return;let Ot=!!re.current;if(ge==="confirm"?!y:!L)return;let ke;try{if(ke=re.current?re.current.request.actualQuantity:Xh(v),ge==="confirm"&&!re.current){if(ke===null)throw new Error("\u8BF7\u586B\u5199\u5B9E\u9645\u6570\u91CF");if(!I)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");if(kt!==0&&!N.trim())throw new Error("\u8BF7\u586B\u5199\u5DEE\u5F02\u8BF4\u660E")}}catch(ye){Z("error"),Fe(Je(ye));return}let Ba={scope:o,month:a,building:t.inventory.building,recordId:t.inventory.recordId,expectedVersion:t.version,...ge==="confirm"?{expectedBookQuantity:t.inventory.quantity}:{},actualQuantity:ke,confirmer:I,note:N};re.current=X0(ge,Ba,re.current,()=>Ta()),f.set(S,{quantityUnit:Ot?b?.quantityUnit:h,quantity:v,person:I,note:N,dirty:Ce,retry:re.current});try{f instanceof tt&&f.assertSaved(S)}catch(ye){Ot||(re.current=null,f.set(S,{baseVersion:t.version,quantityUnit:h,quantity:v,person:I,note:N,dirty:Ce,retry:null})),Z("error"),Fe(Je(ye));return}Y.current=!0,Z("submitting"),He(ge),Fe(""),d(t.inventory.recordId,!0);try{let ye=await H0(ge,re.current.request);re.current=null,Q0(f,S,ye.line,{quantity:ye.line.inventory.unit===h?v:"",person:I,note:N}),u(ye.line,ye.sheetVersion);let yt=f instanceof tt?f.issue(S):"";Fe(yt),Z(yt?"error":"success")}catch(ye){let yt=ye?.response?.status;!Ot&&yt&&[400,403,404,409,422].includes(yt)&&(re.current=null,f.set(S,{baseVersion:t.version,quantityUnit:h,quantity:v,person:I,note:N,dirty:Ce,retry:null})),Z("error"),Fe(Je(ye))}finally{Y.current=!1,He(null),d(t.inventory.recordId,!1)}}let V=(ge,Ot)=>(0,Q.jsxs)(Q.Fragment,{children:[(0,Q.jsxs)("div",{className:"stocktake-item",children:[(0,Q.jsx)("strong",{title:t.inventory.name,children:t.inventory.name}),(0,Q.jsx)("small",{children:[t.inventory.sku,t.inventory.specification,t.inventory.specialty||"\u672A\u586B\u4E13\u4E1A"].filter(Boolean).join(" \xB7 ")}),(0,Q.jsx)("span",{className:"stocktake-mobile-location",children:t.inventory.location}),Ot]}),(0,Q.jsx)("span",{className:"stocktake-location",children:t.inventory.location||"\u2014"}),(0,Q.jsx)("div",{className:"stocktake-reasons",children:t.reasons.map(ke=>(0,Q.jsx)(al,{variant:"outline",className:ke==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:ke==="random"?"\u62BD\u67E5":"\u53D8\u52A8"},ke))}),(0,Q.jsxs)("div",{className:"stocktake-number",children:[(0,Q.jsx)("span",{className:"stocktake-mobile-label",children:"\u53F0\u8D26"}),t.inventory.quantity,(0,Q.jsx)("small",{children:t.inventory.unit})]}),(0,Q.jsxs)("div",{className:"stocktake-actual",children:[(0,Q.jsxs)("label",{children:[(0,Q.jsx)("span",{className:"stocktake-mobile-label",children:"\u5B9E\u76D8"}),t.quantityReviewRequired&&(0,Q.jsxs)("small",{children:["\u5355\u4F4D\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u6309",h||"\u65B0\u5355\u4F4D","\u91CD\u65B0\u586B\u5199\u6570\u91CF"]}),(0,Q.jsx)(_a,{"aria-label":`${t.inventory.name}\u5B9E\u9645\u6570\u91CF`,inputMode:"decimal",value:v,placeholder:"\u6570\u91CF",disabled:Ie,onChange:ke=>{T(ke.target.value),Xt()}})]}),ge]}),(0,Q.jsxs)("div",{className:`stocktake-number ${kt?"stocktake-difference":""}`,children:[(0,Q.jsx)("span",{className:"stocktake-mobile-label",children:"\u5DEE\u5F02"}),kt===null?"\u2014":kt>0?`+${kt}`:kt]}),(0,Q.jsxs)("div",{className:"stocktake-confirmer",children:[(0,Q.jsx)("span",{className:"stocktake-mobile-label",children:"\u786E\u8BA4\u4EBA"}),t.status==="confirmed"?(0,Q.jsxs)("span",{children:[t.confirmer?.name,(0,Q.jsx)("small",{className:"stocktake-confirmed-time",children:t.confirmedAt?new Date(t.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,Q.jsx)(Zc,{label:`${t.inventory.name}\u786E\u8BA4\u4EBA`,value:I,disabled:Ie,search:s,onChange:ke=>{w(ke),Xt()}})]}),(0,Q.jsx)("div",{className:"stocktake-row-actions",children:t.status==="confirmed"?n&&p==="error"?(0,Q.jsx)(al,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"\u5DF2\u786E\u8BA4 \xB7 \u7ED3\u679C\u5F85\u6838\u5BF9"}):n&&(p==="pending"||p==="syncing")?(0,Q.jsx)(al,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"\u5DF2\u786E\u8BA4 \xB7 \u540E\u53F0\u540C\u6B65\u4E2D"}):(0,Q.jsx)(al,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"\u5DF2\u786E\u8BA4"}):(0,Q.jsxs)(Q.Fragment,{children:[L&&(0,Q.jsx)(K,{size:"sm",variant:"ghost",disabled:Mt||!L||ae&&G!=="draft",onClick:()=>void de("draft"),children:F==="submitting"&&J==="draft"?"\u6682\u5B58\u4E2D":ae&&G==="draft"?"\u6838\u5BF9\u539F\u6682\u5B58":"\u6682\u5B58"}),y&&(0,Q.jsx)(K,{size:"sm",disabled:Mt||!y||ae&&G!=="confirm",onClick:()=>void de("confirm"),children:F==="submitting"&&J==="confirm"?"\u786E\u8BA4\u4E2D":ae&&G==="confirm"?"\u6838\u5BF9\u539F\u786E\u8BA4":"\u786E\u8BA4"})]})}),(N.length>0||kt!==null&&kt!==0)&&(0,Q.jsxs)("label",{className:"stocktake-line-note",children:[(0,Q.jsx)("span",{children:"\u5DEE\u5F02\u8BF4\u660E"}),(0,Q.jsx)(_a,{"aria-label":`${t.inventory.name}\u5DEE\u5F02\u8BF4\u660E`,value:N,disabled:Ie,maxLength:1e3,onChange:ke=>{se(ke.target.value),Xt()}})]}),Me&&(0,Q.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"\u672C\u697C\u6279\u91CF\u8BF7\u6C42\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u6253\u5F00\u6279\u91CF\u786E\u8BA4\u67E5\u8BE2\u539F\u4EFB\u52A1\u3002"}),ae&&G==="refresh-line"&&(0,Q.jsx)(K,{size:"sm",variant:"outline",disabled:Mt||!L,onClick:()=>void de("refresh-line"),children:"\u6838\u5BF9\u539F\u53F0\u8D26\u5237\u65B0"}),j&&(0,Q.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[j,f instanceof tt&&f.canDiscardObsoleteDraft(S)&&(0,Q.jsx)(K,{size:"sm",variant:"outline",disabled:r||!L&&!y||!!Me||ae||F==="submitting",onClick:()=>{if(!(r||!L&&!y||Me||ae||F==="submitting")){if(!f.discardObsoleteDraft(S)){Fe("\u65E7\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),Z("error");return}T(t.actualQuantity===null?"":String(t.actualQuantity)),w(t.confirmer),se(t.note),Fe(""),Z("ready"),H(ke=>ke+1)}},children:"\u653E\u5F03\u65E7\u8349\u7A3F\uFF0C\u91CD\u65B0\u6838\u5BF9"})]}),Dt&&(0,Q.jsxs)("div",{role:"alert",children:["\u670D\u52A1\u5668\u76D8\u70B9\u6570\u636E\u5DF2\u66F4\u65B0\uFF0C\u539F\u8349\u7A3F\u5DF2\u4FDD\u7559\u3002",(0,Q.jsx)(K,{variant:"outline",size:"sm",disabled:!Lt,onClick:()=>{if(!W0(f,S,Lt)){Fe("\u539F\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),Z("error");return}T(t.actualQuantity===null?"":String(t.actualQuantity)),w(t.confirmer),se(t.note),Fe(""),Z("ready")},children:"\u4F7F\u7528\u670D\u52A1\u5668\u6700\u65B0\u6570\u636E"})]}),(Ce||F==="error"||F==="success")&&t.status!=="confirmed"&&(0,Q.jsx)("div",{className:"stocktake-line-feedback",role:F==="error"?"alert":"status",children:F==="error"?(0,Q.jsxs)(Q.Fragment,{children:[(0,Q.jsx)("span",{children:_}),L&&!ae&&_.includes("\u5E93\u5B58\u5DF2\u53D8\u5316")&&(0,Q.jsx)(K,{size:"sm",variant:"outline",onClick:()=>void de("refresh-line"),children:"\u66F4\u65B0\u53F0\u8D26\u6570\u91CF"})]}):F==="success"&&!Ce?"\u8349\u7A3F\u5DF2\u4FDD\u5B58":Ce?"\u672A\u4FDD\u5B58":null})]});return(0,Q.jsx)(J0,{target:{month:a,building:t.inventory.building,recordId:t.inventory.recordId,scope:o},name:t.inventory.name,photos:t.photos,canUpload:!Ie&&L,onBusy:ge=>{O(ge),d(`photo:${S}:${c}`,ge)},onPhotoSaved:i,children:V})});var kr=M(ne(),1);function eL({month:e,onChange:t,label:a,disabled:o=!1}){let r=Du();return(0,kr.jsxs)("div",{role:"group","aria-label":`${a}\u5207\u6362`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,kr.jsx)(K,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0A\u4E2A\u6708`,disabled:o||e<="2000-01",onClick:()=>t(pd(e,-1)),children:(0,kr.jsx)(Zr,{})}),(0,kr.jsx)(_a,{"aria-label":a,type:"month",value:e,min:"2000-01",max:r,disabled:o,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:l=>{let n=l.target.value;n&&Mu(n,r)===n&&t(n)}}),(0,kr.jsx)(K,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0B\u4E2A\u6708`,disabled:o||e>=r,onClick:()=>t(pd(e,1)),children:(0,kr.jsx)(Jr,{})})]})}var Oa=M(ee(),1);var Le=M(ne(),1);function tL({open:e,onOpenChange:t,sheet:a,pending:o,currentMatches:r,profession:l,search:n,drafts:s,searchPeople:u,onSubmitting:i,onSaved:d,onAccepted:f}){let p=s instanceof tt?s:null,g=`bulk:review:${a.month}:${a.building}`,L=p?.readTask(g),y=L?.retry?.request,S=!L||!!(y&&y.month===a.month&&y.building===a.building&&y.scope==="review"&&typeof y.clientMutationId=="string"&&Array.isArray(y.lines)||!y&&L.accepted?.month===a.month&&L.accepted?.building===a.building&&typeof L.accepted?.id=="string"),[c,m]=(0,Oa.useState)(S&&y?.confirmer||null),[h,b]=(0,Oa.useState)("ready"),[v,T]=(0,Oa.useState)(""),[I,w]=(0,Oa.useState)([]),P=(0,Oa.useRef)(!1),O=(0,Oa.useRef)(S&&L?.accepted||null),N=(0,Oa.useRef)(S&&L?.retry||null),[se,H]=(0,Oa.useState)(0),F=N.current?.request,Z=!!(F||O.current),J=F?.lines.length??O.current?.count??o.length,He=lr(),_=He.specialties||[],Fe=Ro(He,"confirm",o),Ce=l==="unassigned"?"\u672A\u586B\u4E13\u4E1A":l==="all"||l==="own"?_.join("\u3001")||"\u5168\u90E8\u4E13\u4E1A":l;(0,Oa.useEffect)(()=>{e&&(b("ready"),T(""),a.bulkTask&&["queued","running"].includes(a.bulkTask.status)?(O.current=a.bulkTask,m(a.bulkTask.confirmer||null),he()):a.bulkTask?.confirmer&&m(a.bulkTask.confirmer))},[e]);let Y=ae=>`review:${a.month}:${a.building}:${ae}`,re=ae=>{let G=O.current?.status==="success"?O.current.failures??[]:ae.latestBulk?.failures??[],j=N.current?.request.lines.map(Me=>Me.recordId)??ae.latestBulk?.recordIds??[];H(O.current?.confirmedCount??j.length-G.length);for(let Me of _h(ae.lines,j,G))s.delete(Y(Me));N.current=null,O.current=null,p?.deleteTask(g),d(ae),w(G),b("success")};async function he(){if(P.current)return;if(!S||p?.recoveryBlocked(g)){T(p?.issue(g)||"\u539F\u6279\u91CF\u8BF7\u6C42\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),b("error");return}let ae=!!(N.current||O.current);T("");try{let G=de=>{O.current=de.status==="error"?null:de,p?.saveTask(g,{retry:N.current,accepted:O.current}),b("accepted"),f?.(de)},j=N.current?.request,Me=j?.lines??o.map(de=>({recordId:de.inventory.recordId,expectedVersion:de.version})),Dt=new Map(r.map(de=>[de.inventory.recordId,de.version])),Mt=Me.length===Dt.size&&Me.every(de=>Dt.get(de.recordId)===de.expectedVersion);if(j&&!O.current&&!Mt){P.current=!0,b("accepted"),i(!0);let de=await Kc({...j,id:j.clientMutationId});if(de.status==="error")throw new Error("\u539F\u6279\u6B21\u672A\u5B8C\u6210\uFF0C\u8BF7\u6062\u590D\u539F\u7B5B\u9009\u8303\u56F4\u540E\u91CD\u8BD5\u3002");O.current=de}if(O.current){P.current=!0,b("accepted"),i(!0);let de=await mh(O.current,G);re(de);return}if(!Mt||!o.length)throw new Error("\u7B5B\u9009\u7ED3\u679C\u5DF2\u53D8\u5316\uFF0C\u8BF7\u5173\u95ED\u540E\u91CD\u65B0\u6838\u5BF9\u3002");if(!N.current&&o.some(de=>s.get(Y(de.inventory.recordId))?.retry))throw new Error("\u8BF7\u5148\u6838\u5BF9\u539F\u5355\u6761\u76D8\u70B9\u8BF7\u6C42\uFF0C\u518D\u529E\u7406\u6279\u91CF\u786E\u8BA4");if(!Fe)throw new Error("\u5F53\u524D\u6743\u9650\u4E0D\u80FD\u786E\u8BA4\u6240\u9009\u76D8\u70B9\u6761\u76EE");if(!c)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");let Lt=N.current?.request.lines||jh({...a,lines:o},s),Ie={scope:"review",month:a.month,building:a.building,expectedVersion:a.version,confirmer:c,lines:Lt},kt=JSON.stringify(Ie);N.current||(N.current={signature:kt,request:{...Ie,clientMutationId:Ta()}}),p?.saveTask(g,{retry:N.current,accepted:O.current}),p?.assertSaved(g),P.current=!0,b("submitting"),i(!0);let Xt=await U0(N.current.request,G);re(Xt)}catch(G){let j=G?.response?.status;N.current&&!ae&&!O.current&&(!P.current||j&&[400,403,404,409,422].includes(j))&&(N.current=null,p?.deleteTask(g)),T(Je(G)),b("error")}finally{P.current=!1,i(!1)}}let xe=ae=>{h==="submitting"||h==="accepted"||(ae&&(b("ready"),T("")),t(ae))};return(0,Le.jsx)(fr,{open:e,onOpenChange:xe,children:(0,Le.jsxs)(mr,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Le.jsx)(pr,{children:h==="success"?I.length?"\u6838\u76D8\u90E8\u5206\u786E\u8BA4":"\u6838\u76D8\u5DF2\u786E\u8BA4":"\u4E00\u952E\u786E\u8BA4\u5E93\u5B58\u6838\u76D8"}),(0,Le.jsx)(hr,{className:"sr-only",children:Z?"\u6838\u5BF9\u4E0A\u6B21\u6279\u91CF\u786E\u8BA4\u7684\u7ED3\u679C":"\u786E\u8BA4\u5F53\u524D\u7B5B\u9009\u8303\u56F4\u5185\u6240\u6709\u5206\u9875\u7684\u5F85\u76D8\u6761\u76EE"}),h==="success"?I.length?(0,Le.jsxs)("div",{className:"space-y-2",children:[(0,Le.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[a.building,"\u672C\u6B21\u5DF2\u786E\u8BA4 ",se," \u9879\uFF0C",I.length," \u9879\u672A\u786E\u8BA4\uFF0C\u5DF2\u4FDD\u7559\u8349\u7A3F\u4F9B\u91CD\u8BD5\u3002"]}),(0,Le.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:I.map(ae=>(0,Le.jsxs)("li",{children:[ae.name,"\uFF1A",ae.reason]},ae.recordId))})]}):(0,Le.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[a.building,"\u5E93\u5B58\u6838\u76D8\u5DF2\u786E\u8BA4 ",se," \u9879\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"]}):(0,Le.jsxs)(Le.Fragment,{children:[(0,Le.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Le.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,Le.jsx)("strong",{children:Z?`\u539F\u6279\u6B21 ${J} \u9879`:`${J} \u9879\u5F85\u786E\u8BA4`})]}),Z?(0,Le.jsx)("p",{className:"text-sm text-slate-600",children:"\u6B63\u5728\u6838\u5BF9\u539F\u6279\u6B21\u3002\u7B5B\u9009\u8303\u56F4\u53D8\u5316\u540E\u53EA\u67E5\u8BE2\u539F\u7ED3\u679C\uFF0C\u4E0D\u63D0\u4EA4\u65B0\u8BB0\u5F55\u3002"}):(0,Le.jsxs)("div",{className:"space-y-1 text-sm text-slate-600",children:[(0,Le.jsxs)("p",{className:"break-all",children:[Ce,n&&` \xB7 \u641C\u7D22\u201C${n}\u201D`]}),(0,Le.jsx)("p",{children:"\u4EC5\u786E\u8BA4\u5F53\u524D\u7B5B\u9009\u547D\u4E2D\u7684\u53EF\u529E\u7406\u5F85\u76D8\u9879\uFF0C\u5305\u542B\u5176\u4ED6\u5206\u9875\u3002\u5DF2\u76D8\u548C\u7B5B\u9009\u5916\u7684\u8BB0\u5F55\u4FDD\u6301\u4E0D\u53D8\u3002"}),(0,Le.jsx)("p",{children:"\u4FDD\u7559\u624B\u586B\u6570\u91CF\uFF0C\u7A7A\u767D\u6570\u91CF\u6309\u53F0\u8D26\u8865\u9F50\u3002"})]}),(0,Le.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,Le.jsx)("span",{children:"\u6279\u91CF\u786E\u8BA4\u4EBA"}),(0,Le.jsx)(Zc,{label:"\u6279\u91CF\u786E\u8BA4\u4EBA",value:c,onChange:m,search:u,disabled:h==="submitting"||h==="accepted"||!!N.current})]}),h==="accepted"&&(0,Le.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"\u8BF7\u6C42\u5DF2\u53D7\u7406\uFF0C\u6B63\u5728\u6838\u67E5\u4EBA\u5458\u548C\u5E93\u5B58\u2026"}),v&&(0,Le.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:v})]}),(0,Le.jsxs)(Rn,{children:[(0,Le.jsx)(K,{variant:"outline",disabled:h==="submitting"||h==="accepted",onClick:()=>xe(!1),children:h==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),h!=="success"&&(0,Le.jsx)(K,{disabled:h==="submitting"||h==="accepted"||!Z&&!Fe||!o.length&&!O.current&&!N.current,onClick:()=>void he(),children:h==="accepted"?"\u5904\u7406\u4E2D\u2026":h==="submitting"?"\u6B63\u5728\u63D0\u4EA4\u2026":O.current?"\u67E5\u8BE2\u5904\u7406\u7ED3\u679C":N.current?"\u6838\u5BF9\u539F\u6279\u91CF\u8BF7\u6C42":`\u786E\u8BA4\u8FD9 ${J} \u9879`})]})]})})}var yr=M(ee(),1);var gt=M(ne(),1);function aL({open:e,onOpenChange:t,sheet:a,onSubmitting:o,onSaved:r}){let l=Dc(lr(),a),[n,s]=(0,yr.useState)("ready"),[u,i]=(0,yr.useState)(""),d=(0,yr.useRef)(!1),f=(0,yr.useRef)(null);(0,yr.useEffect)(()=>{e&&(s("ready"),i(""))},[e]);let p=a.latestBulk;async function g(){if(!(!l||d.current||!p||p.status!=="confirmed")){d.current=!0,s("submitting"),i(""),o(!0);try{(!f.current||f.current.batchId!==p.id||f.current.expectedVersion!==a.version)&&(f.current={month:a.month,building:a.building,scope:"review",expectedVersion:a.version,batchId:p.id,clientMutationId:Ta()}),r(await q0(f.current)),f.current=null,s("success")}catch(L){i(Je(L)),s("error")}finally{d.current=!1,o(!1)}}}return(0,gt.jsx)(fr,{open:e,onOpenChange:L=>{d.current||t(L)},children:(0,gt.jsxs)(mr,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,gt.jsx)(pr,{children:n==="success"?"\u6279\u91CF\u786E\u8BA4\u5DF2\u64A4\u9500":"\u64A4\u9500\u6700\u8FD1\u4E00\u6B21\u6279\u91CF\u786E\u8BA4"}),(0,gt.jsx)(hr,{className:"sr-only",children:"\u6062\u590D\u672C\u6279\u6761\u76EE\u7684\u786E\u8BA4\u524D\u8349\u7A3F\uFF0C\u4FDD\u7559\u5176\u4ED6\u786E\u8BA4\u8BB0\u5F55"}),n==="success"?(0,gt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"\u5DF2\u6062\u590D\u5F85\u76D8\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"}):(0,gt.jsxs)(gt.Fragment,{children:[(0,gt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,gt.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,gt.jsxs)("strong",{children:[p?.count||0," \u9879"]})]}),(0,gt.jsxs)("p",{className:"text-sm text-slate-600",children:["\u786E\u8BA4\u4EBA\uFF1A",p?.confirmer.name," \xB7"," ",p?.confirmedAt?new Date(p.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"\u2014"]}),(0,gt.jsx)("p",{className:"text-sm text-slate-600",children:"\u6062\u590D\u8FD9\u6279\u6761\u76EE\u786E\u8BA4\u524D\u7684\u6570\u91CF\u3001\u786E\u8BA4\u4EBA\u548C\u5F85\u76D8\u72B6\u6001\u3002\u6B64\u524D\u9010\u9879\u786E\u8BA4\u7684\u8BB0\u5F55\u4FDD\u7559\u3002"}),u&&(0,gt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:u})]}),(0,gt.jsxs)(Rn,{children:[(0,gt.jsx)(K,{variant:"outline",disabled:n==="submitting",onClick:()=>t(!1),children:n==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),n!=="success"&&(0,gt.jsx)(K,{disabled:!l||n==="submitting"||p?.status!=="confirmed",onClick:()=>void g(),children:n==="submitting"?"\u6B63\u5728\u64A4\u9500\u2026":"\u64A4\u9500\u672C\u6279\u786E\u8BA4"})]})]})})}var C=M(ne(),1),oL=50,eT={sent:"\u5DF2\u53D1\u9001\u901A\u77E5",completed:"\u5DF2\u5B8C\u6210\uFF0C\u672A\u53D1\u9001",missing:"\u672A\u751F\u6210\uFF0C\u672A\u53D1\u9001",pending:"\u53D1\u9001\u7ED3\u679C\u5F85\u786E\u8BA4\uFF0C\u8BF7\u52FF\u91CD\u590D\u53D1\u9001",review:"\u56DE\u6267\u5F85\u6838\u5BF9\uFF0C\u8BF7\u52FF\u91CD\u590D\u53D1\u9001",unavailable:"\u672A\u80FD\u53D1\u9001\uFF0C\u8BF7\u6838\u5BF9\u8D23\u4EFB\u4EBA\u548C\u901A\u77E5\u914D\u7F6E"},tT=e=>`${eT[e.status]}${e.sent>0?` \xB7 \u5DF2\u901A\u77E5\u5E93\u623F\u8D23\u4EFB\u4EBA ${e.sent} \u4EBA`:""}`,Jc=Du;function gh({onBack:e,allowedBuildings:t=cc,month:a,onMonthChange:o,scope:r,onScopeChange:l,initialBuilding:n,onBuildingChange:s,initialFilter:u,drafts:i,readOnlyReason:d}){let f=lr(),p=f.specialties||[],[g,L]=(0,D.useState)(()=>p.length?"own":"all"),y=(0,D.useCallback)(x=>zh(x,g,f.specialties||[]),[g,f.specialties]),S=f.stocktakeReadOnly===!0,c=eo(f,"create"),m=n&&t.includes(n)?n:t[0],[h,b]=(0,D.useState)(null),[v,T]=(0,D.useState)(null),I=!!v&&(v.lines.length>0?v.lines.every(x=>y(x.inventory.specialty)):!p.length&&g==="all"),w=Ro(f,"confirm",v?.lines||[]),P=Ro(f,"update",v?.lines||[]),O=Dc(f,v),[N,se]=(0,D.useState)("loading"),[H,F]=(0,D.useState)(""),[Z,J]=(0,D.useState)(!1),[He,_]=(0,D.useState)(null),Fe=(0,D.useRef)(!1),Ce=(0,D.useRef)(!0);(0,D.useEffect)(()=>(Ce.current=!0,()=>{Ce.current=!1}),[]);let[Y,re]=(0,D.useState)(null),[he,xe]=(0,D.useState)("idle"),[ae,G]=(0,D.useState)(""),[j,Me]=(0,D.useState)(!1),[Dt,Mt]=(0,D.useState)(0),[Lt,Ie]=(0,D.useState)(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),[kt,Xt]=(0,D.useState)(""),[de,V]=(0,D.useState)(1),[ge,Ot]=(0,D.useState)(new Set),ke=(0,D.useRef)(0),Ba=(0,D.useRef)(!1),ye=(0,D.useRef)(new Map),yt=(0,D.useRef)(new Map),vr=(0,D.useRef)(new Map),$c=(0,D.useRef)(new Map),[kh,ed]=(0,D.useState)(null),[nL,td]=(0,D.useState)(!1),[ad,yh]=(0,D.useState)(null),[bu,Tn]=(0,D.useState)(""),[vh,bh]=(0,D.useState)(!1),[sL,xu]=(0,D.useState)(0),[uL,od]=(0,D.useState)(0),rd=(0,D.useRef)(""),[xh,Sh]=(0,D.useState)(),Su=(0,D.useRef)(0),ld=(0,D.useRef)(!1),Lu=(0,D.useRef)(null),Bt=(0,D.useRef)(""),pe=`${r}:${a}:${m}`,[En,nd]=(0,D.useState)(!1),[Va,Lh]=(0,D.useState)(a),[il,Dn]=(0,D.useState)([]),[Pt,br]=(0,D.useState)("ready"),[Cu,ao]=(0,D.useState)(""),[Ch,cl]=(0,D.useState)(null),xr=(0,D.useRef)(!1),dl=(0,D.useRef)(!0),oo=(0,D.useRef)(null),fl=(x,A)=>JSON.stringify([x,[...A].sort()]),[iL,Iu]=(0,D.useState)("");(0,D.useEffect)(()=>(dl.current=!0,()=>{dl.current=!1}),[]);let ml=En&&h?.month===Va&&iL===Va,Ih=(0,D.useMemo)(()=>t.map(x=>{let A=ml?h?.buildings.find(X=>X.building===x):void 0,E=A?.review,U=ml?!A||A.status==="not_started"||!E||E.status==="not_started"?"missing":E.status==="completed"&&A.status==="completed"?"completed":"open":void 0;return{building:x,status:U,disabled:U!=="open",progress:A&&E&&U==="open"?`\u62BD\u76D8 ${A.confirmed}/${A.total} \xB7 \u6838\u76D8 ${E.confirmed}/${E.total}`:void 0}}),[t,ml,h,Va]),pl=Ih.filter(x=>!x.disabled);(0,D.useEffect)(()=>{if(En&&Pt==="done"||!En||xr.current)return;let x=!1;return Lh(a),Iu(""),br("ready"),ao(""),cl(null),Dn([]),ku(a).then(A=>{x||(yt.current.set(a,A),b(A),Iu(a))}).catch(A=>{x||ao(`\u76D8\u70B9\u8303\u56F4\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5\uFF1A${Je(A)}`)}),()=>{x=!0}},[En,a]);let Qe=ad?.key===pe&&ad.version===v?.version?ad.status:null,cL=(0,D.useMemo)(()=>new Map(Qe?.lineStates?.map(x=>[x[0],x])),[Qe]),wh=Qe?Qe.pending+Qe.syncing+Qe.success+Qe.error:0,Mn=Eu(v),Sr=JSON.stringify([f.accountId,Mn,pe]),wu=!S&&!!v&&(v.browseStatus||v.status)==="open"&&v.month===a&&v.building===m&&v.scope===r&&a===Jc()&&(v.lines.some(x=>x.status==="draft")||!!v.browseLines?.some(x=>x.status==="draft")),Lr=wu&&xh?.key===Sr?xh:void 0,Cr=(0,D.useMemo)(()=>{if(!v||!Lr?.value?.rows.length)return v;let x=new Map(Lr.value.rows.map(E=>[E.recordId,E])),A=E=>{let U=x.get(E.inventory.recordId);return E.status==="draft"&&U&&U.stockFingerprint===E.stockFingerprint&&Number.isFinite(U.quantity)&&U.quantity>=0&&U.quantity!==E.inventory.quantity?{...E,inventory:{...E.inventory,quantity:U.quantity}}:E};return{...v,lines:v.lines.map(A),browseLines:v.browseLines?.map(A)}},[v,Lr?.value]);Bt.current=pe,(0,D.useEffect)(()=>_(null),[pe]),(0,D.useEffect)(()=>{if(!wu)return;let x=new AbortController,A=!1;async function E(){if(A||x.signal.aborted||document.visibilityState==="hidden")return;A=!0;let X=rd.current===Sr;rd.current="";try{let oe=await M0(a,m,r,x.signal,X);x.signal.aborted||Sh({key:Sr,value:oe,unavailable:!1})}catch{x.signal.aborted||Sh(oe=>({key:Sr,value:oe?.key===Sr?oe.value:null,unavailable:!0}))}finally{A=!1}}E();let U=setInterval(()=>void E(),3e4);return document.addEventListener("visibilitychange",E),()=>{x.abort(),clearInterval(U),document.removeEventListener("visibilitychange",E)}},[wu,Sr,uL,a,m,r]),(0,D.useEffect)(()=>{let x=!1,A,E=Date.now();if(Tn(""),S||!v||v.month!==a||v.building!==m||v.scope!==r||a<"2026-10")return;let U=v.version;async function X(){try{let oe=await z0(a,m,r);if(x)return;yh({key:pe,version:U,status:oe}),Tn("");let We=Date.now()-E,Pa=oe.pending+oe.syncing>0;if(oe.workerEnabled!==!1&&(Pa||We<12e4&&oe.error>0)){let Nt=Pa&&Date.now()<Su.current?250:Pa&&We<12e3?1200:We<12e4?5e3:3e4;A=setTimeout(()=>void X(),Nt)}}catch(oe){if(x)return;Tn(Je(oe)),Date.now()-E<12e4&&(A=setTimeout(()=>void X(),5e3))}}return X(),()=>{x=!0,A&&clearTimeout(A)}},[a,m,r,v?.month,v?.building,v?.scope,v?.version,sL,S]);async function dL(){if(S||!P||!v||!Qe?.error||Qe.workerEnabled===!1||ld.current)return;ld.current=!0;let x=pe;Lu.current?.key!==x&&(Lu.current={key:x,id:Ta()}),bh(!0),Tn("");try{let A=await _0({month:a,building:m,scope:r,clientMutationId:Lu.current.id});Lu.current=null,Bt.current===x&&(Su.current=Date.now()+3e3,yh({key:x,version:v.version,status:A}),xu(E=>E+1))}catch(A){Bt.current===x&&Tn(Je(A))}finally{bh(!1),ld.current=!1}}let Ru=r==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8",oa=a===Jc(),hl=(0,D.useCallback)(async(x=!1)=>{let A=++ke.current;x&&(Mt(U=>U+1),xu(U=>U+1),od(U=>U+1)),F("");let E=`${r}:${a}:${m}`;if(!x&&ye.current.get(E)){T(ye.current.get(E)),b(yt.current.get(a)||null),re(yt.current.get(a)?.generation||null),se("ready");return}ye.current.get(E)||(T(null),se("loading"));try{let[U,X]=await Promise.all([yu(a,m,r),ku(a)]);if(A!==ke.current)return;let oe=ye.current.get(E),We=md(U,oe);ye.current.set(E,We),yt.current.set(a,X),T(We),b(X),re(X.generation||null),Me(!1),se("ready")}catch(U){A===ke.current&&(F(Je(U)),se("error"))}},[a,m,r]);(0,D.useEffect)(()=>(hl(),()=>{ke.current++}),[hl]),(0,D.useEffect)(()=>{V(1),Xt(""),Ie(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),ed(null),td(!1)},[r,a,m,u]),(0,D.useEffect)(()=>{G(""),xe("idle"),Me(!1)},[a]),(0,D.useEffect)(()=>{if(!Y||Y.month!==a||j||!(Y.status==="queued"||Y.status==="running"||Y.status==="error"&&Y.retryAt))return;let x=!1,A,E=ke.current,U=Date.now()+12e4,X=async()=>{try{let oe=await ku(a);if(x||E!==ke.current)return;if(yt.current.set(a,oe),b(oe),G(""),!ye.current.get(pe)&&oe.buildings.some(Pa=>Pa.building===m&&(r==="review"?Pa.review?.status:Pa.status)!=="not_started")){let Pa=await yu(a,m,r);if(x||E!==ke.current)return;let Nt=md(Pa,ye.current.get(pe));ye.current.set(pe,Nt),T(Nt),se("ready")}re(oe.generation||null);let We=oe.generation;if(!We||!(We.status==="queued"||We.status==="running"||We.status==="error"&&We.retryAt))return;if(Date.now()>=U){Me(!0);return}A=setTimeout(()=>void X(),2e3)}catch(oe){!x&&E===ke.current&&(G(`\u751F\u6210\u72B6\u6001\u8BFB\u53D6\u5931\u8D25\uFF1A${Je(oe)}`),Me(!0))}};return A=setTimeout(()=>void X(),500),()=>{x=!0,clearTimeout(A)}},[Y?.id,Y?.status,Y?.retryAt,a,m,pe,r,j,Dt]);let Rh=(0,D.useCallback)(x=>{let A=x.toLocaleLowerCase(),E=vr.current.get(A);if(!E){E=D0(x),vr.current.set(A,E);let U=E;U.finally(()=>{vr.current.get(A)===U&&vr.current.delete(A)}).catch(()=>{}),vr.current.size>100&&vr.current.delete(vr.current.keys().next().value)}return E},[]),fL=(0,D.useCallback)((x,A)=>{let E=ye.current.get(pe);if(!E||Eu(E)!==Mn)return;F(X=>X==="\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE"?"":X);let U={...E,version:Math.max(E.version,A),lines:E.lines.map(X=>X.inventory.recordId!==x.inventory.recordId||X.inventory.building!==x.inventory.building||X.inventory.specialty!==x.inventory.specialty?X:X.version>x.version?fd(X,x):fd(x,X))};ye.current.set(pe,U),Bt.current===pe&&(x.status==="confirmed"&&(Su.current=Date.now()+3e3),x.status==="draft"&&E.lines.some(X=>X.inventory.recordId===x.inventory.recordId&&X.stockFingerprint!==x.stockFingerprint)&&od(X=>X+1),T(U))},[pe,Mn]),mL=(0,D.useCallback)((x,A)=>{let E=`${x.scope}:${x.month}:${x.building}`,U=ye.current.get(E);if(E!==pe||!U||Eu(U)!==Mn)return;let X={...U,lines:U.lines.map(oe=>oe.inventory.recordId===x.recordId&&!oe.photos?.some(We=>We.id===A.id)?{...oe,photos:[...oe.photos||[],A]}:oe)};ye.current.set(E,X),Bt.current===E&&T(X)},[pe,Mn]),pL=(0,D.useCallback)((x,A)=>Ot(E=>{let U=new Set(E);return A?U.add(x):U.delete(x),U}),[]),Ah=(0,D.useMemo)(()=>({filter:Lt,search:kt}),[Lt,kt]),On=(0,D.useDeferredValue)(Ah),Au=On!==Ah,ra=(0,D.useMemo)(()=>[...Cr?.lines||[],...Cr?.browseLines||[]].filter(x=>y(x.inventory.specialty)),[Cr,y]),sd=(0,D.useMemo)(()=>ra.filter(x=>x.status==="confirmed").length,[ra]),Th=(0,D.useMemo)(()=>ra.filter(Qh).length,[ra]),Eo=(0,D.useMemo)(()=>Wh(ra,On.filter,On.search),[ra,On]),Tu=(0,D.useMemo)(()=>{if(r!=="review"||!Cr)return[];let x=new Set(Eo);return Cr.lines.filter(A=>A.status==="draft"&&x.has(A))},[r,Cr,Eo]),ud=r==="review"&&(v?.bulkTask?.status==="queued"||v?.bulkTask?.status==="running"||i instanceof tt&&!!i.readTask(`bulk:${pe}`)),hL=(0,D.useMemo)(()=>{let x=v?.latestBulk?.recordIds;if(I||!x?.length)return I;let A=new Set(ra.map(E=>E.inventory.recordId));return x.every(E=>A.has(E))},[I,v?.latestBulk,ra]),id=Math.max(1,Math.ceil(Eo.length/oL)),Ir=Math.min(de,id),Eh=(0,D.useMemo)(()=>Fh(Eo),[Eo]),gL=(0,D.useMemo)(()=>Gh(Eh,Ir,oL),[Eh,Ir]),kL=v?.lines.filter(x=>x.status==="confirmed").length||0,Dh=x=>{let A=$c.current.get(x);return A||(A=Ta(),$c.current.set(x,A)),A};async function yL(){if(!(!c||Ba.current||!oa)){Ba.current=!0,xe("submitting"),G("");try{let x=await B0({month:a,clientMutationId:Dh(`generate:${a}`)});if($c.current.delete(`generate:${a}`),xe("idle"),Bt.current!==pe)return;re(x),Me(!1),(x.status==="success"||x.status==="error"&&!x.retryAt)&&await hl(!0)}catch(x){if(Bt.current!==pe){xe("idle");return}G(`\u751F\u6210\u8BF7\u6C42\u672A\u786E\u8BA4\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u6216\u91CD\u8BD5\uFF1A${Je(x)}`),xe("error")}finally{Ba.current=!1}}}function vL(x,A){if(xr.current||Va!==a||!oa||!c||Pt==="done")return;let E=A?[...new Set([...il,x])].filter(X=>pl.some(oe=>oe.building===X)):il.filter(X=>X!==x),U=t.filter(X=>E.includes(X));Dn(U),oo.current&&fl(Va,oo.current.buildings)!==fl(a,U)&&(br("ready"),ao(""),cl(null))}async function bL(){if(!oa||!c||a!==Jc()||xr.current||Pt==="submitting"||Pt==="done"||!ml||!h||h.month!==a)return;let x=t.filter(X=>il.includes(X)&&pl.some(oe=>oe.building===X));if(!x.length)return;let A=fl(a,x),E=oo.current,U=E&&fl(E.month,E.buildings)===A?E:{month:a,buildings:x,clientMutationId:Ta()};oo.current=U,xr.current=!0,br("submitting"),ao(""),cl(null);try{let X=await N0(U),oe=new Map(X.results.map(We=>[We.building,We]));if(oe.size!==X.results.length||x.some(We=>!oe.has(We)))throw new Error("\u8FD4\u56DE\u7684\u697C\u680B\u4E0E\u672C\u6B21\u9009\u62E9\u4E0D\u4E00\u81F4");if(!dl.current)return;oo.current=null,cl(X.results),Dn([]),br("done")}catch(X){if(!dl.current)return;let oe=P0(X);ao(oe?"\u8BF7\u6C42\u8D85\u65F6\uFF0C\u53D1\u9001\u7ED3\u679C\u672A\u786E\u8BA4\u3002\u5BF9\u76F8\u540C\u697C\u680B\u91CD\u8BD5\u4F1A\u6CBF\u7528\u672C\u6B21\u8BF7\u6C42\u7F16\u53F7\u3002":`\u53D1\u9001\u7ED3\u679C\u672A\u786E\u8BA4\u6216\u8BF7\u6C42\u5931\u8D25\uFF1A${Je(X)}`),br("error")}finally{xr.current=!1}}let xL=!!pl.length&&pl.every(x=>il.includes(x.building)),cd=t.filter(x=>il.includes(x)),Mh=!!oo.current&&fl(oo.current.month,oo.current.buildings)!==fl(a,cd),SL=oa&&c&&a===Jc()&&ml&&h?.month===a&&cd.length>0;async function LL(){if(!(!w||!v||Ba.current||ge.size)){if(kL!==v.lines.length){Ie("pending"),Xt(""),V(1),F("\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE");return}Ba.current=!0,se("submitting"),F("");try{let x=await F0({scope:r,month:a,building:m,expectedVersion:v.version,clientMutationId:Dh(`finish:${pe}:${v.version}`)}),A={...v,...x};ye.current.set(pe,A),Bt.current===pe&&(T(A),se("ready"))}catch(x){Bt.current===pe&&(F(Je(x)),se("error"))}finally{Ba.current=!1}}}let Ct=ge.size>0||N==="submitting"||he==="submitting",Oh=Ro(f,"export",v?.lines||[]),Bh=!!(v&&v.month===a&&v.building===m&&v.scope===r&&v.lines.length&&t.includes(m)&&Ro(f,"read",v.lines)&&Oh);async function CL(){if(!Bh||!v||Fe.current||Ct||N==="loading")return;Fe.current=!0,J(!0),_(null);let x=pe;try{let[A,{downloadStocktakeExport:E}]=await Promise.all([O0(a,m,r),import("./chunks/inventory-stocktake.export-KYKNKRCN.mjs")]);if(!Ce.current||Bt.current!==x)return;if(!A||A.month!==a||A.building!==m||A.scope!==r)throw new Error("\u5BFC\u51FA\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u6216\u697C\u680B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5");let U=E(A);_({error:!1,text:`\u5DF2\u751F\u6210 ${m}${Ru}\u8868\u683C\uFF0C\u5171 ${U} \u6761\u8BB0\u5F55`})}catch(A){Ce.current&&Bt.current===x&&_({error:!0,text:`\u5BFC\u51FA\u5931\u8D25\uFF1A${Je(A)}`})}finally{Fe.current=!1,Ce.current&&J(!1)}}let Bn=Y?.month===a&&(Y.status==="queued"||Y.status==="running"),Pn=Y?.month===a?Y.buildings.filter(x=>x.status==="error")||[]:[],Ph=(0,D.useMemo)(()=>{if(!v)return null;let x=v.createdAt;v.completedAt&&v.completedAt>x&&(x=v.completedAt);for(let A of[v.lines,v.browseLines??[]])for(let E of A)E.updatedAt>x&&(x=E.updatedAt);return x},[v]);return(0,C.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,C.jsx)(T0,{title:Ru,updatedAt:Ph?new Date(Ph).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"\u2014",actions:(0,C.jsxs)(K,{"aria-label":"\u8FD4\u56DE\u706F\u5854\u5DE5\u4F5C\u53F0",variant:"outline",disabled:Ct,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:e,children:[(0,C.jsx)(au,{className:"h-4 w-4"}),"\u8FD4\u56DE\u5DE5\u4F5C\u53F0"]})}),(0,C.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[f.stocktakeImpersonating&&(0,C.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"\u4EE3\u767B\u5F55 \xB7 \u53EA\u8BFB"}),d==="unverified-ledger"&&(0,C.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"\u5386\u53F2\u76D8\u70B9\u53EA\u8BFB\uFF0C\u5C1A\u672A\u6838\u9A8C\u63A5\u7BA1"}),(0,C.jsxs)(Np,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,C.jsxs)(Up,{className:"stocktake-command border-b border-blue-100",children:[(0,C.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"\u76D8\u70B9\u9875\u9762",children:["sample","review"].map(x=>(0,C.jsx)(K,{variant:r===x?"secondary":"ghost","aria-current":r===x?"page":void 0,disabled:Ct,onClick:()=>{x!==r&&(T(null),se("loading"),l(x))},children:x==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8"},x))}),(0,C.jsxs)("div",{className:"stocktake-title",children:[(0,C.jsxs)("div",{className:"stocktake-title-left",children:[(0,C.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,C.jsx)(ir,{className:"h-5 w-5 text-blue-600"}),Ru,"\u6E05\u5355"]}),!!ra.length&&sd===ra.length&&(0,C.jsx)(al,{variant:"secondary",children:"\u5DF2\u5B8C\u6210"})]}),(0,C.jsxs)("div",{className:"stocktake-command-actions",children:[(0,C.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["\u4E13\u4E1A",(0,C.jsxs)("select",{"aria-label":"\u76D8\u70B9\u4E13\u4E1A",value:g,disabled:Ct,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:x=>{L(x.target.value),V(1)},children:[!!p.length&&(0,C.jsxs)("option",{value:"own",children:["\u672C\u4E13\u4E1A\uFF08",p.join("\u3001"),"\uFF09\u53CA\u672A\u586B\u4E13\u4E1A"]}),(0,C.jsx)("option",{value:"all",children:"\u5168\u90E8\u4E13\u4E1A"}),Nh.map(x=>(0,C.jsx)("option",{value:x,children:x},x)),(0,C.jsx)("option",{value:"unassigned",children:"\u672A\u586B\u4E13\u4E1A"})]})]}),Oh&&(0,C.jsxs)(K,{variant:"outline",size:"sm",disabled:!Bh||Z||Ct||N==="loading",onClick:()=>void CL(),title:"\u5BFC\u51FA\u5F53\u524D\u697C\u680B\u6709\u5BFC\u51FA\u6743\u9650\u7684\u5168\u90E8\u8BB0\u5F55",children:[Z?(0,C.jsx)(zt,{className:"h-4 w-4 animate-spin"}):(0,C.jsx)(lu,{className:"h-4 w-4"}),Z?"\u5BFC\u51FA\u4E2D\u2026":`\u5BFC\u51FA${m}${p.length?"\u672C\u4E13\u4E1A":"\u5168\u90E8"}\u8BB0\u5F55`]}),(0,C.jsx)(eL,{label:"\u76D8\u70B9\u6708\u4EFD",month:a,disabled:Ct,onChange:x=>{o(x),V(1),Ie("all")}}),(0,C.jsxs)(K,{variant:"outline",size:"sm",disabled:Ct||N==="loading",onClick:()=>{xu(x=>x+1),wu&&(rd.current=Sr,od(x=>x+1)),hl(!0)},"aria-label":"\u5237\u65B0\u76D8\u70B9\u72B6\u6001",children:[(0,C.jsx)(iu,{className:"h-4 w-4"}),"\u5237\u65B0"]}),oa&&c&&(0,C.jsxs)(K,{size:"sm",disabled:Ct||Bn||N==="loading",onClick:()=>void yL(),children:[(0,C.jsx)(uu,{className:"h-4 w-4"}),he==="submitting"?"\u63D0\u4EA4\u4E2D\u2026":Bn?"\u751F\u6210\u4E2D":"\u751F\u6210\u672C\u6708\u6E05\u5355"]}),oa&&c&&(0,C.jsxs)(K,{size:"sm",variant:"outline",disabled:Ct||N==="loading",onClick:()=>{Lh(a),Dn([]),br("ready"),ao(""),cl(null),nd(!0)},children:[(0,C.jsx)(ou,{className:"h-4 w-4"}),"\u53D1\u9001\u76D8\u70B9\u901A\u77E5"]})]})]}),(0,C.jsx)("nav",{className:"stocktake-building-nav","aria-label":"\u76D8\u70B9\u697C\u680B",children:t.map(x=>{let A=ye.current.get(`${r}:${a}:${x}`),E=h?.month===a?h.buildings.find(Nt=>Nt.building===x):null,U=r==="review"?E?.review:E,X=A&&[...A.lines,...A.browseLines||[]].filter(Nt=>y(Nt.inventory.specialty)),oe=U?.professionCounts?.filter(Nt=>y(Nt.specialty)),We=X?.length??oe?.reduce((Nt,dd)=>Nt+dd.total,0)??(g==="all"?U?.total:void 0),Pa=X?.filter(Nt=>Nt.status==="confirmed").length??oe?.reduce((Nt,dd)=>Nt+dd.confirmed,0)??U?.confirmed??0;return(0,C.jsxs)(K,{disabled:Ct,"aria-pressed":x===m,variant:"ghost",onClick:()=>{s(x),V(1),Ie("all")},children:[x,(0,C.jsx)("span",{children:U?.status==="not_started"&&!A?"\u672A\u751F\u6210":We===void 0?"\u2014":`${Pa}/${We}`})]},x)})})]}),(he==="submitting"||Bn||Pn.length>0||ae||Y?.month===a&&Y.status==="success")&&(0,C.jsxs)("div",{className:`stocktake-generation ${Pn.length||ae?"stocktake-generation-error":""}`,role:Pn.length||ae?"alert":"status",children:[he==="submitting"?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(zt,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u63D0\u4EA4\u751F\u6210\u4EFB\u52A1\u2026"]}):ae?(0,C.jsx)("span",{children:ae}):Bn?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(zt,{className:`h-4 w-4 ${j?"":"animate-spin"}`}),(0,C.jsx)("span",{children:j?"\u540E\u53F0\u4ECD\u5728\u751F\u6210\uFF0C\u53EF\u79BB\u5F00\u9875\u9762":`\u6B63\u5728\u751F\u6210 \xB7 ${Y?.buildings.filter(x=>x.status==="done").length||0}/${Y?.buildings.length||0} \u680B`})]}):Pn.length?(0,C.jsxs)("span",{children:[Hh(Pn),Y?.retryAt?" \xB7 \u5C06\u81EA\u52A8\u91CD\u8BD5":""]}):(0,C.jsx)("span",{children:"\u672C\u6708\u6E05\u5355\u5DF2\u751F\u6210"}),j&&(0,C.jsx)(K,{size:"sm",variant:"outline",onClick:()=>void hl(!0),children:"\u67E5\u770B\u8FDB\u5EA6"})]}),He&&(0,C.jsx)("div",{className:He.error?"stocktake-error":"stocktake-generation",role:He.error?"alert":"status",children:He.text}),H&&(0,C.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,C.jsx)("span",{children:H}),(0,C.jsx)(K,{size:"sm",variant:"outline",disabled:Ct,onClick:()=>void hl(!0),children:"\u91CD\u65B0\u52A0\u8F7D"})]}),N==="loading"&&(0,C.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,C.jsx)(zt,{className:"animate-spin"}),"\u52A0\u8F7D\u4E2D"]}),N!=="loading"&&!v&&N!=="error"&&(0,C.jsxs)("div",{className:"stocktake-empty",children:[(0,C.jsx)(ir,{className:"h-7 w-7 text-slate-300"}),(0,C.jsxs)("span",{children:[m," \xB7"," ",Bn?"\u6E05\u5355\u751F\u6210\u4E2D":oa?"\u5C1A\u672A\u751F\u6210\u76D8\u70B9\u6E05\u5355":"\u672C\u6708\u6682\u65E0\u76D8\u70B9\u660E\u7EC6"]})]}),v&&v.scope===r&&v.month===a&&v.building===m&&(0,C.jsxs)("section",{"aria-busy":Au,className:"stocktake-list",children:[v.bulkTask&&(0,C.jsx)("div",{className:"stocktake-generation",role:v.bulkTask.status==="error"?"alert":"status",children:v.bulkTask.status==="error"?v.bulkTask.error:"\u6279\u91CF\u786E\u8BA4\u5904\u7406\u4E2D\uFF0C\u8349\u7A3F\u5DF2\u4FDD\u7559"}),!S&&(bu||wh>0)&&(0,C.jsxs)("div",{className:"stocktake-generation",role:bu||Qe?.error?"alert":"status",children:[(0,C.jsx)("span",{children:Qe?.workerEnabled===!1?"\u98DE\u4E66\u7ED3\u679C\u540C\u6B65\u672A\u542F\u7528":bu||(Qe?.error?`\u98DE\u4E66\u540C\u6B65\u5931\u8D25 ${Qe.error} \u9879 \xB7 ${Qe.message}`:Qe&&Qe.pending+Qe.syncing>0?`\u98DE\u4E66\u540C\u6B65\u4E2D \xB7 \u5DF2\u540C\u6B65 ${Qe.success}/${wh}`:"\u98DE\u4E66\u5DF2\u540C\u6B65")}),P&&Qe?.workerEnabled!==!1&&!!Qe?.error&&(0,C.jsx)(K,{size:"sm",variant:"outline",disabled:vh||!P,onClick:()=>void dL(),children:vh?"\u63D0\u4EA4\u4E2D\u2026":"\u91CD\u8BD5\u540C\u6B65"}),bu&&!Qe?.error&&(0,C.jsx)(K,{size:"sm",variant:"outline",onClick:()=>xu(x=>x+1),children:"\u91CD\u65B0\u67E5\u8BE2\u540C\u6B65\u72B6\u6001"})]}),(0,C.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,C.jsxs)("div",{className:"stocktake-list-title",children:[m,Ru,"\u6E05\u5355",(0,C.jsxs)("span",{className:"stocktake-progress",children:["\u5DF2\u76D8 ",(0,C.jsx)("b",{children:sd})," / ",ra.length]}),(0,C.jsxs)("span",{className:"stocktake-progress",children:["\u5F85\u76D8 ",(0,C.jsx)("b",{children:ra.length-sd})]}),(0,C.jsxs)("span",{className:`stocktake-progress ${Th?"stocktake-difference":""}`,children:["\u5DEE\u5F02 ",(0,C.jsx)("b",{children:Th})]}),Au&&(0,C.jsx)(zt,{"aria-label":"\u7B5B\u9009\u4E2D",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,C.jsxs)("div",{className:"stocktake-toolbar",children:[(0,C.jsx)("div",{className:"stocktake-filter","aria-label":"\u76D8\u70B9\u72B6\u6001",children:[["all","\u5168\u90E8"],["pending","\u5F85\u76D8"],["confirmed","\u5DF2\u76D8"],["difference","\u5DEE\u5F02"],["surplus","\u76D8\u76C8"],["shortage","\u76D8\u4E8F"],["matched","\u4E00\u81F4"]].map(([x,A])=>(0,C.jsx)(K,{size:"sm",variant:Lt===x?"secondary":"ghost","aria-pressed":Lt===x,onClick:()=>{Ie(x),V(1)},children:A},x))}),r==="review"&&w&&oa&&(ud||v.status==="open"&&(I||Tu.length>0))&&(0,C.jsx)(K,{size:"sm",disabled:Ct||N==="loading"||Au||!ud&&!Tu.length,onClick:()=>ed(Tu),children:ud?"\u67E5\u770B\u5904\u7406\u7ED3\u679C":p.length?"\u4E00\u952E\u786E\u8BA4\u672C\u4E13\u4E1A":"\u4E00\u952E\u786E\u8BA4"}),r==="review"&&O&&hL&&oa&&v.latestBulk?.status==="confirmed"&&(0,C.jsx)(K,{size:"sm",variant:"outline",disabled:Ct,onClick:()=>td(!0),children:"\u4E00\u952E\u64A4\u9500"}),(0,C.jsxs)("div",{className:"stocktake-search",children:[(0,C.jsx)(du,{"aria-hidden":"true"}),(0,C.jsx)(_a,{"aria-label":"\u67E5\u627E\u76D8\u70B9\u6761\u76EE",placeholder:"\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u5E93\u4F4D\u7B49",title:"\u53EF\u6309\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u89C4\u683C\u3001\u54C1\u724C\u3001\u5E93\u4F4D\u3001\u4E13\u4E1A\u3001\u786E\u8BA4\u4EBA\u6216\u5DE5\u53F7\u7EC4\u5408\u641C\u7D22\uFF0C\u5173\u952E\u8BCD\u7528\u7A7A\u683C\u5206\u9694",value:kt,onChange:x=>{Xt(x.target.value),V(1)}})]})]}),(Lt!=="all"||kt.trim())&&(0,C.jsxs)("div",{className:"stocktake-filter-summary",children:[(0,C.jsx)("span",{role:"status",children:Au?"\u7B5B\u9009\u4E2D\u2026":`\u7B5B\u9009\u7ED3\u679C ${Eo.length} / ${ra.length} \u9879`}),(0,C.jsx)(K,{size:"sm",variant:"ghost",onClick:()=>{Xt(""),Ie("all"),V(1)},children:"\u6E05\u9664\u641C\u7D22\u548C\u72B6\u6001\u7B5B\u9009"})]})]}),v.shortfall>0&&(0,C.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["\u968F\u673A\u5019\u9009\u4E0D\u8DB3 ",v.shortfall," \u9879\uFF0C\u8FD1\u671F\u5DF2\u76D8\u6761\u76EE\u672A\u91CD\u590D\u62BD\u53D6\u3002"]}),oa&&v.status!=="completed"&&eo(f,"update")&&(0,C.jsx)("p",{className:"stocktake-photo-hint",children:"\u53EF\u5C06\u7167\u7247\u62D6\u5230\u5BF9\u5E94\u8BB0\u5F55\uFF0C\u6216\u9009\u4E2D\u8BB0\u5F55\u540E\u6309 Ctrl+V \u7C98\u8D34\u3002"}),Lr?.unavailable&&(0,C.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"\u53F0\u8D26\u6682\u672A\u66F4\u65B0\uFF0C\u663E\u793A\u6700\u8FD1\u53EF\u7528\u7684\u6570\u91CF\u3002"}),!Lr?.unavailable&&!!Lr?.value?.unavailable&&(0,C.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[Lr.value.unavailable," \u9879\u6682\u672A\u53D6\u5F97\u53EF\u7528\u7684\u5269\u4F59\u5E93\u5B58\uFF0C\u8BF7\u6838\u5BF9\u5E93\u5B58\u6761\u76EE\u6216\u5355\u4F4D\u3002"]}),(0,C.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,C.jsx)("span",{children:"\u7269\u54C1 / \u7C7B\u522B\u53F7"}),(0,C.jsx)("span",{className:"stocktake-location",children:"\u5E93\u4F4D"}),(0,C.jsx)("span",{children:"\u6765\u6E90"}),(0,C.jsx)("span",{className:"stocktake-number",children:"\u53F0\u8D26\u6570\u91CF"}),(0,C.jsx)("span",{children:"\u5B9E\u76D8\u6570\u91CF"}),(0,C.jsx)("span",{className:"stocktake-number",children:"\u5DEE\u5F02"}),(0,C.jsx)("span",{children:"\u786E\u8BA4\u4EBA"}),(0,C.jsx)("span",{className:"stocktake-action-head",children:"\u64CD\u4F5C"})]}),gL.map(x=>(0,C.jsxs)("section",{"aria-label":`${x.name}\u76D8\u70B9\u5206\u7EC4`,children:[(0,C.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,C.jsx)("span",{children:x.name}),(0,C.jsxs)("small",{children:["\u5DF2\u76D8 ",x.confirmed," / ",x.total]})]}),x.lines.map(A=>{let E=cL.get(A.inventory.recordId);return(0,C.jsx)($0,{line:A,scope:r,month:a,syncState:E?.[1]===A.version?E[2]:void 0,syncWorkerEnabled:Qe?.workerEnabled!==!1&&!S,readOnly:!oa||v.status==="completed"||!!(v.bulkTask&&["queued","running"].includes(v.bulkTask.status))||N==="submitting",searchPeople:Rh,onSaved:fL,onPhotoSaved:mL,onBusy:pL,drafts:i},`${r}:${v.month}:${v.building}:${A.inventory.recordId}:${A.inventory.unit}:${A.lastUndoneAt||""}`)})]},x.name)),!Eo.length&&(0,C.jsx)("div",{className:"stocktake-empty",children:v.lines.length||v.browseLines?.length?"\u5F53\u524D\u7B5B\u9009\u4E0B\u6CA1\u6709\u5339\u914D\u6761\u76EE":"\u672C\u697C\u672C\u6708\u65E0\u76D8\u70B9\u6761\u76EE"}),(0,C.jsxs)("div",{className:"stocktake-footer",children:[(0,C.jsxs)("span",{children:["\u7B2C ",Ir," / ",id," \u9875 \xB7 \u5171 ",Eo.length," \u9879"]}),(0,C.jsxs)("div",{children:[(0,C.jsx)(K,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0A\u4E00\u9875",disabled:Ir<=1||Ct,onClick:()=>V(Ir-1),children:(0,C.jsx)(Zr,{})}),(0,C.jsx)(K,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0B\u4E00\u9875",disabled:Ir>=id||Ct,onClick:()=>V(Ir+1),children:(0,C.jsx)(Jr,{})}),w&&I&&(0,C.jsx)(K,{disabled:!oa||Ct||v.status==="completed",onClick:()=>void LL(),children:v.status==="completed"?"\u5DF2\u5B8C\u6210":N==="submitting"?"\u4FDD\u5B58\u4E2D\u2026":p.length?"\u5B8C\u6210\u672C\u4E13\u4E1A\u76D8\u70B9":"\u5B8C\u6210\u672C\u697C\u76D8\u70B9"})]})]})]})]})]}),r==="review"&&v?.scope===r&&v.month===a&&v.building===m&&(0,C.jsx)(tL,{open:kh!==null,onOpenChange:x=>{x||ed(null)},sheet:Cr||v,pending:kh??[],currentMatches:Tu,profession:g,search:On.search.trim(),drafts:i,searchPeople:Rh,onSubmitting:x=>{Bt.current===pe&&se(x?"submitting":"ready")},onAccepted:x=>{let A={...v,bulkTask:x};ye.current.set(pe,A),Bt.current===pe&&T(A)},onSaved:x=>{let A={...x,browseLines:x.browseLines??v.browseLines,browseStatus:x.browseStatus??v.browseStatus};ye.current.set(pe,A),Bt.current===pe&&(Su.current=Date.now()+3e3,T(A),F(""))}},pe),En&&oa&&c&&(0,C.jsx)(fr,{open:!0,onOpenChange:x=>{!x&&!xr.current&&nd(!1)},children:(0,C.jsxs)(mr,{className:"max-h-[90dvh] max-w-[min(32rem,calc(100vw-2rem))] overflow-y-auto border-blue-100 bg-white",children:[(0,C.jsx)(pr,{className:"break-words",children:"\u53D1\u9001\u76D8\u70B9\u901A\u77E5"}),(0,C.jsxs)(hr,{className:"text-sm text-slate-600",children:["\u9009\u62E9 ",Va," \u7684\u5DF2\u6388\u6743\u697C\u680B\uFF0C\u5411\u6240\u9009\u697C\u680B\u7684",(0,C.jsx)("strong",{children:"\u5E93\u623F\u8D23\u4EFB\u4EBA"}),"\u53D1\u9001\u76D8\u70B9\u901A\u77E5\u3002"]}),ml?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsxs)("div",{className:"flex flex-wrap items-center justify-between gap-2 text-sm",children:[(0,C.jsxs)("label",{className:"flex items-center gap-2",children:[(0,C.jsx)("input",{type:"checkbox",checked:xL,disabled:!pl.length||Pt==="submitting"||Pt==="done",onChange:x=>{if(xr.current||Pt==="done")return;let A=x.target.checked?pl.map(U=>U.building):[],E=t.filter(U=>A.includes(U));Dn(E),Mh&&(br("ready"),ao(""),cl(null))}}),"\u5168\u9009\u53EF\u901A\u77E5\u697C\u680B"]}),(0,C.jsxs)("span",{role:"status",children:["\u5DF2\u9009 ",cd.length," \u680B"]})]}),(0,C.jsx)("div",{className:"max-h-[min(18rem,40vh)] overflow-y-auto rounded-lg border border-blue-100",children:Ih.map(x=>{let A=x.status==="open"?"\u672A\u5B8C\u6210":x.status==="completed"?"\u4E24\u9879\u5747\u5DF2\u5B8C\u6210":x.status==="missing"?"\u5C1A\u672A\u751F\u6210\u5B8C\u6574\u6E05\u5355":"\u6B63\u5728\u8BFB\u53D6\u76D8\u70B9\u72B6\u6001";return(0,C.jsxs)("div",{className:"flex min-h-11 items-center gap-3 border-b border-blue-50 px-3 py-2 last:border-0",children:[(0,C.jsx)("input",{type:"checkbox","aria-label":`\u9009\u62E9${x.building}`,checked:il.includes(x.building),disabled:x.disabled||Pt==="submitting"||Pt==="done",onChange:E=>vL(x.building,E.target.checked)}),(0,C.jsxs)("span",{className:"min-w-0 flex-1 break-words text-sm",children:[(0,C.jsx)("strong",{className:"mr-2",children:x.building}),(0,C.jsxs)("span",{className:"text-slate-600",children:[A,x.progress?` \xB7 ${x.progress}`:""]})]})]},x.building)})}),Pt==="done"&&Ch&&(0,C.jsxs)("div",{role:"status",className:"rounded-lg border border-blue-100 bg-blue-50/50 p-3 text-sm",children:[(0,C.jsx)("p",{className:"mb-2 font-medium",children:"\u672C\u6B21\u5B9E\u9645\u53D1\u9001\u7ED3\u679C\uFF08\u6309\u697C\u680B\uFF09"}),(0,C.jsx)("ul",{className:"space-y-1",children:Ch.map(x=>(0,C.jsxs)("li",{className:"break-words",children:[(0,C.jsx)("strong",{children:x.building}),"\uFF1A",tT(x)]},x.building))})]}),Cu&&(0,C.jsx)("p",{role:"alert",className:"break-words text-sm text-red-600",children:Cu})]}):(0,C.jsx)("div",{role:"status",className:"flex flex-wrap items-center gap-2 rounded-lg bg-slate-50 p-3 text-sm",children:Cu?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)("span",{role:"alert",className:"break-words",children:Cu}),(0,C.jsx)(K,{size:"sm",variant:"outline",onClick:()=>{if(h?.month!==Va)return;ao(""),Iu("");let x=Va;ku(x).then(A=>{!dl.current||Va!==x||(yt.current.set(x,A),b(A),Iu(x))}).catch(A=>{dl.current&&Va===x&&ao(`\u76D8\u70B9\u8303\u56F4\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5\uFF1A${Je(A)}`)})},children:"\u91CD\u8BD5\u8BFB\u53D6"})]}):(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(zt,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u8BFB\u53D6\u697C\u680B\u76D8\u70B9\u8303\u56F4\u2026"]})}),(0,C.jsxs)(Rn,{className:"flex flex-wrap gap-2",children:[(0,C.jsx)(K,{variant:"outline",disabled:Pt==="submitting",onClick:()=>nd(!1),children:Pt==="done"?"\u5173\u95ED":"\u53D6\u6D88"}),Pt!=="done"&&(0,C.jsx)(K,{disabled:!SL||Pt==="submitting"||Ct,onClick:()=>void bL(),children:Pt==="submitting"?"\u53D1\u9001\u4E2D\u2026":Pt==="error"&&oo.current&&!Mh?"\u4F7F\u7528\u76F8\u540C\u697C\u680B\u91CD\u8BD5":"\u53D1\u9001\u901A\u77E5"})]})]})}),r==="review"&&v?.scope===r&&v.month===a&&v.building===m&&(0,C.jsx)(aL,{open:nL,onOpenChange:td,sheet:v,onSubmitting:x=>{Bt.current===pe&&se(x?"submitting":"ready")},onSaved:x=>{let A={...x,browseLines:x.browseLines??v.browseLines,browseStatus:x.browseStatus??v.browseStatus},E=new Set(v.lines.filter(U=>U.status==="confirmed").map(U=>U.inventory.recordId));A.lines.filter(U=>U.status==="draft"&&E.has(U.inventory.recordId)).forEach(U=>i.delete(`review:${a}:${m}:${U.inventory.recordId}`)),ye.current.set(pe,A),Bt.current===pe&&(T(A),F(""))}},`undo:${pe}`)]})}var rL=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`;var De=M(ne(),1);function oT(e,t){let a=e?.principal;if(!a?.accountId||!a.role||!a.effectiveAuthorization||!Array.isArray(e.allowedBuildings)||e.allowedBuildings.some(s=>!cc.includes(s)))throw new Error("\u706F\u5854\u672A\u8FD4\u56DE\u6709\u6548\u7684\u76D8\u70B9\u8D26\u53F7\u6216\u697C\u680B\u8303\u56F4");let o=[...new Set(e.allowedBuildings)];if(!eo(a,"read"))throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u67E5\u770B\u6743\u9650");if(!o.length)throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u53EF\u76D8\u70B9\u7684\u697C\u680B");let{mode:r,readOnlyReason:l}=e;return{principal:{...a,stocktakeReadOnly:t||r!=="active"&&r!=="fixture"||l==="unverified-ledger",stocktakeImpersonating:t},allowedBuildings:o,mode:r,readOnlyReason:l,historyMissing:e.historyMissing===!0,historyRestoring:e.historyRestoring===!0,canImportHistory:r==="readonly"&&e.canImportHistory===!0}}function rT({canImport:e,reload:t}){let[a,o]=(0,at.useState)(null),[r,l]=(0,at.useState)(""),[n,s]=(0,at.useState)(!1),u=(0,at.useRef)(null);(0,at.useEffect)(()=>()=>u.current?.abort(),[]);async function i(){if(!e||!a||u.current)return;let d=new AbortController;u.current=d,s(!0),l("");try{await Vt.post("/api/inventory-management/stocktake/history-snapshot",a,{headers:{"Content-Type":"application/octet-stream"},signal:d.signal,timeout:9e4}),d.signal.aborted||await t(!0)}catch(f){if(d.signal.aborted)return;let p=f?.response,g=p?.data?.message;l(typeof g=="string"&&g?g:"\u672A\u80FD\u786E\u8BA4\u4E0A\u4F20\u7ED3\u679C\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u540E\u91CD\u8BD5"),p?.status===403&&await t()}finally{u.current=null,d.signal.aborted||s(!1)}}return(0,De.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,De.jsx)("h2",{className:"font-semibold",children:"\u76D8\u70B9\u5386\u53F2\u5FEB\u7167\u5C1A\u672A\u5B89\u88C5"}),e?(0,De.jsxs)(De.Fragment,{children:[(0,De.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,De.jsx)("span",{children:"\u9009\u62E9\u672A\u7ECF\u538B\u7F29\u7684\u539F\u59CB JSON \u5FEB\u7167\uFF08\u539F\u540D inventory-stocktake-ledger.json\uFF09"}),(0,De.jsx)(_a,{type:"file",accept:".json,application/json",disabled:n,onChange:d=>{o(d.currentTarget.files?.[0]??null),l("")}})]}),(0,De.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u4EC5\u63A5\u53D7\u4E0E\u5168\u666F\u505C\u5199\u65F6\u6838\u9A8C\u7ED3\u679C\u4E00\u81F4\u7684\u5FEB\u7167\u3002"})]}):(0,De.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u7BA1\u7406\u5458\u5B89\u88C5\u540E\uFF0C\u8BF7\u5237\u65B0\u67E5\u770B\u76D8\u70B9\u8BB0\u5F55\u3002"}),r&&(0,De.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:r}),(0,De.jsxs)("div",{className:"flex flex-wrap gap-2",children:[e&&(0,De.jsx)(K,{type:"button",size:"sm",disabled:!a||n,onClick:i,children:n?"\u6B63\u5728\u4E0A\u4F20\u2026":"\u4E0A\u4F20\u5386\u53F2\u5FEB\u7167"}),(0,De.jsx)(K,{type:"button",size:"sm",variant:"outline",disabled:n,onClick:()=>void t(),children:"\u5237\u65B0\u72B6\u6001"})]})]})}function lT({options:e,session:t}){let[a,o]=(0,at.useState)(e.readUrl);(0,at.useEffect)(()=>{let y=()=>o(e.readUrl());return window.addEventListener("popstate",y),()=>window.removeEventListener("popstate",y)},[e]);let r=(0,at.useMemo)(()=>new URL(a,window.location.origin),[a]),l=r.searchParams.get("scope"),n=l==="review"?"review":"sample",s=r.searchParams.get("month"),u=Mu(s),i=r.searchParams.get("building"),d=i&&t.allowedBuildings.includes(i)?i:t.allowedBuildings[0],f=r.searchParams.get("filter"),[p]=(0,at.useState)(()=>new tt(t.principal,t.principal.stocktakeReadOnly?null:void 0));(0,at.useEffect)(()=>{function y(S){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...p.values()].some(c=>c.dirty)&&(S.preventDefault(),S.returnValue="")}return window.addEventListener("beforeunload",y),()=>window.removeEventListener("beforeunload",y)},[p]);function g(y,S=!1){let c=new URL(e.readUrl(),window.location.origin);c.searchParams.set("scope",n==="sample"?"focus":"review"),c.searchParams.set("month",u),c.searchParams.set("building",d),c.searchParams.delete("filter");for(let[m,h]of Object.entries(y))c.searchParams.set(m,h);e.navigate("/stocktake?"+c.searchParams.toString(),S),o(e.readUrl())}let L=i!==null&&!t.allowedBuildings.includes(i)?"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u67E5\u770B\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u697C\u680B":s!==null&&s!==u?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u6708\u4EFD\u65E0\u6548":l!==null&&!["sample","focus","review"].includes(l)?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u7C7B\u578B\u65E0\u6548":"";return L?(0,De.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,De.jsx)("p",{role:"alert",children:L}),(0,De.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>g({},!0),children:["\u6253\u5F00",u," \xB7 ",d,n==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8"]})]}):(0,De.jsx)(qs.Provider,{value:t.principal,children:(0,De.jsx)(gh,{month:u,scope:n,initialBuilding:d,initialFilter:f,allowedBuildings:t.allowedBuildings,drafts:p,onBack:e.onBack,readOnlyReason:t.readOnlyReason,onBuildingChange:y=>g({building:y}),onMonthChange:y=>g({month:y}),onScopeChange:y=>g({scope:y==="sample"?"focus":"review"})})})}function nT({options:e}){let t=!!e.impersonationId,[a,o]=(0,at.useState)(null),[r,l]=(0,at.useState)(""),n=(0,at.useRef)(null),s=(0,at.useCallback)(async(i=!1)=>{n.current?.abort();let d=new AbortController;n.current=d,i&&o(null);try{let{data:f}=await Vt.get("/api/inventory-management/stocktake/session",{signal:d.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(d.signal.aborted)return;let p=oT(f,t);o(p),l("")}catch(f){if(d.signal.aborted)return;o(null);let p=f?.response?.status;l(p===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":p===403?"\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u6743\u9650":p===409?"\u9875\u9762\u767B\u5F55\u8EAB\u4EFD\u5DF2\u53D8\u5316\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5":f instanceof Error&&!p&&!("isAxiosError"in f)?f.message:"\u76D8\u70B9\u8EAB\u4EFD\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5")}},[t]);if((0,at.useEffect)(()=>{s(!0);let i=()=>{document.visibilityState!=="hidden"&&s()},d=f=>{n.current?.abort(),o(null),l(f.detail===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u8BFB\u53D6\u8BE5\u76D8\u70B9\u8303\u56F4")};return window.addEventListener("focus",i),window.addEventListener("pageshow",i),document.addEventListener("visibilitychange",i),window.addEventListener("lighthouse-stocktake-access",d),()=>{n.current?.abort(),window.removeEventListener("focus",i),window.removeEventListener("pageshow",i),document.removeEventListener("visibilitychange",i),window.removeEventListener("lighthouse-stocktake-access",d)}},[s]),(0,at.useEffect)(()=>{if(!a?.historyRestoring)return;let i=window.setTimeout(()=>void s(),1200);return()=>window.clearTimeout(i)},[a,s]),!a)return(0,De.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:r?"alert":"status",children:[r||"\u6B63\u5728\u6838\u5BF9\u76D8\u70B9\u6743\u9650\u2026"," ",r&&(0,De.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void s(!0),children:"\u91CD\u65B0\u8BFB\u53D6"})]});let u=j0(a.principal)+JSON.stringify([a.allowedBuildings,a.principal.stocktakeReadOnly]);return a.historyRestoring?(0,De.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"\u6B63\u5728\u63A5\u5165\u5168\u666F\u76D8\u70B9\u5386\u53F2\u2026"}):a.historyMissing?(0,De.jsx)(rT,{canImport:a.canImportHistory===!0,reload:s},u+a.canImportHistory):(0,De.jsx)(lT,{options:e,session:a},u)}function kq(e,t){let a=document.createElement("style");a.textContent=rL;let o=document.createElement("div");o.className="lh-stocktake";let r=document.createElement("div");r.className="lh-stocktake",e.append(a,o),document.body.append(r);let l=Vt.interceptors.request.use(s=>(s.headers.set("X-Clipflow-Impersonation",t.impersonationId||""),s)),n=(0,lL.createRoot)(o);return n.render((0,De.jsx)(zs.Provider,{value:r,children:(0,De.jsx)(nT,{options:t})})),()=>{n.unmount(),Vt.interceptors.request.eject(l),r.remove(),a.remove(),o.remove()}}export{kq as mountStocktake};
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
