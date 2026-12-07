import{b as Ua,c as bL,d as R,e as Za,f as vi,g as Wc,h as Yc,i as wh,j as bi,k as Ah,l as Kc,m as ki,n as Th,o as Rh,p as xi,q as Eh,r as Oh,s as Dh,t as Ph,u as yt}from"./chunks/chunk-P7RKULEV.mjs";var Vh=Ua(W=>{"use strict";var $c=Symbol.for("react.transitional.element"),kL=Symbol.for("react.portal"),xL=Symbol.for("react.fragment"),SL=Symbol.for("react.strict_mode"),LL=Symbol.for("react.profiler"),CL=Symbol.for("react.consumer"),IL=Symbol.for("react.context"),wL=Symbol.for("react.forward_ref"),AL=Symbol.for("react.suspense"),TL=Symbol.for("react.memo"),Nh=Symbol.for("react.lazy"),RL=Symbol.for("react.activity"),Mh=Symbol.iterator;function EL(e){return e===null||typeof e!="object"?null:(e=Mh&&e[Mh]||e["@@iterator"],typeof e=="function"?e:null)}var Uh={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},zh=Object.assign,Hh={};function $r(e,t,a){this.props=e,this.context=t,this.refs=Hh,this.updater=a||Uh}$r.prototype.isReactComponent={};$r.prototype.setState=function(e,t){if(typeof e!="object"&&typeof e!="function"&&e!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,e,t,"setState")};$r.prototype.forceUpdate=function(e){this.updater.enqueueForceUpdate(this,e,"forceUpdate")};function Fh(){}Fh.prototype=$r.prototype;function ed(e,t,a){this.props=e,this.context=t,this.refs=Hh,this.updater=a||Uh}var td=ed.prototype=new Fh;td.constructor=ed;zh(td,$r.prototype);td.isPureReactComponent=!0;var Bh=Array.isArray;function Jc(){}var De={H:null,A:null,T:null,S:null},Gh=Object.prototype.hasOwnProperty;function ad(e,t,a){var o=a.ref;return{$$typeof:$c,type:e,key:t,ref:o!==void 0?o:null,props:a}}function OL(e,t){return ad(e.type,t,e.props)}function od(e){return typeof e=="object"&&e!==null&&e.$$typeof===$c}function DL(e){var t={"=":"=0",":":"=2"};return"$"+e.replace(/[=:]/g,function(a){return t[a]})}var _h=/\/+/g;function Zc(e,t){return typeof e=="object"&&e!==null&&e.key!=null?DL(""+e.key):t.toString(36)}function PL(e){switch(e.status){case"fulfilled":return e.value;case"rejected":throw e.reason;default:switch(typeof e.status=="string"?e.then(Jc,Jc):(e.status="pending",e.then(function(t){e.status==="pending"&&(e.status="fulfilled",e.value=t)},function(t){e.status==="pending"&&(e.status="rejected",e.reason=t)})),e.status){case"fulfilled":return e.value;case"rejected":throw e.reason}}throw e}function Jr(e,t,a,o,r){var n=typeof e;(n==="undefined"||n==="boolean")&&(e=null);var s=!1;if(e===null)s=!0;else switch(n){case"bigint":case"string":case"number":s=!0;break;case"object":switch(e.$$typeof){case $c:case kL:s=!0;break;case Nh:return s=e._init,Jr(s(e._payload),t,a,o,r)}}if(s)return r=r(e),s=o===""?"."+Zc(e,0):o,Bh(r)?(a="",s!=null&&(a=s.replace(_h,"$&/")+"/"),Jr(r,t,a,"",function(u){return u})):r!=null&&(od(r)&&(r=OL(r,a+(r.key==null||e&&e.key===r.key?"":(""+r.key).replace(_h,"$&/")+"/")+s)),t.push(r)),1;s=0;var l=o===""?".":o+":";if(Bh(e))for(var i=0;i<e.length;i++)o=e[i],n=l+Zc(o,i),s+=Jr(o,t,a,n,r);else if(i=EL(e),typeof i=="function")for(e=i.call(e),i=0;!(o=e.next()).done;)o=o.value,n=l+Zc(o,i++),s+=Jr(o,t,a,n,r);else if(n==="object"){if(typeof e.then=="function")return Jr(PL(e),t,a,o,r);throw t=String(e),Error("Objects are not valid as a React child (found: "+(t==="[object Object]"?"object with keys {"+Object.keys(e).join(", ")+"}":t)+"). If you meant to render a collection of children, use an array instead.")}return s}function Si(e,t,a){if(e==null)return e;var o=[],r=0;return Jr(e,o,"","",function(n){return t.call(a,n,r++)}),o}function ML(e){if(e._status===-1){var t=e._result;t=t(),t.then(function(a){(e._status===0||e._status===-1)&&(e._status=1,e._result=a)},function(a){(e._status===0||e._status===-1)&&(e._status=2,e._result=a)}),e._status===-1&&(e._status=0,e._result=t)}if(e._status===1)return e._result.default;throw e._result}var qh=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},BL={map:Si,forEach:function(e,t,a){Si(e,function(){t.apply(this,arguments)},a)},count:function(e){var t=0;return Si(e,function(){t++}),t},toArray:function(e){return Si(e,function(t){return t})||[]},only:function(e){if(!od(e))throw Error("React.Children.only expected to receive a single React element child.");return e}};W.Activity=RL;W.Children=BL;W.Component=$r;W.Fragment=xL;W.Profiler=LL;W.PureComponent=ed;W.StrictMode=SL;W.Suspense=AL;W.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=De;W.__COMPILER_RUNTIME={__proto__:null,c:function(e){return De.H.useMemoCache(e)}};W.cache=function(e){return function(){return e.apply(null,arguments)}};W.cacheSignal=function(){return null};W.cloneElement=function(e,t,a){if(e==null)throw Error("The argument must be a React element, but you passed "+e+".");var o=zh({},e.props),r=e.key;if(t!=null)for(n in t.key!==void 0&&(r=""+t.key),t)!Gh.call(t,n)||n==="key"||n==="__self"||n==="__source"||n==="ref"&&t.ref===void 0||(o[n]=t[n]);var n=arguments.length-2;if(n===1)o.children=a;else if(1<n){for(var s=Array(n),l=0;l<n;l++)s[l]=arguments[l+2];o.children=s}return ad(e.type,r,o)};W.createContext=function(e){return e={$$typeof:IL,_currentValue:e,_currentValue2:e,_threadCount:0,Provider:null,Consumer:null},e.Provider=e,e.Consumer={$$typeof:CL,_context:e},e};W.createElement=function(e,t,a){var o,r={},n=null;if(t!=null)for(o in t.key!==void 0&&(n=""+t.key),t)Gh.call(t,o)&&o!=="key"&&o!=="__self"&&o!=="__source"&&(r[o]=t[o]);var s=arguments.length-2;if(s===1)r.children=a;else if(1<s){for(var l=Array(s),i=0;i<s;i++)l[i]=arguments[i+2];r.children=l}if(e&&e.defaultProps)for(o in s=e.defaultProps,s)r[o]===void 0&&(r[o]=s[o]);return ad(e,n,r)};W.createRef=function(){return{current:null}};W.forwardRef=function(e){return{$$typeof:wL,render:e}};W.isValidElement=od;W.lazy=function(e){return{$$typeof:Nh,_payload:{_status:-1,_result:e},_init:ML}};W.memo=function(e,t){return{$$typeof:TL,type:e,compare:t===void 0?null:t}};W.startTransition=function(e){var t=De.T,a={};De.T=a;try{var o=e(),r=De.S;r!==null&&r(a,o),typeof o=="object"&&o!==null&&typeof o.then=="function"&&o.then(Jc,qh)}catch(n){qh(n)}finally{t!==null&&a.types!==null&&(t.types=a.types),De.T=t}};W.unstable_useCacheRefresh=function(){return De.H.useCacheRefresh()};W.use=function(e){return De.H.use(e)};W.useActionState=function(e,t,a){return De.H.useActionState(e,t,a)};W.useCallback=function(e,t){return De.H.useCallback(e,t)};W.useContext=function(e){return De.H.useContext(e)};W.useDebugValue=function(){};W.useDeferredValue=function(e,t){return De.H.useDeferredValue(e,t)};W.useEffect=function(e,t){return De.H.useEffect(e,t)};W.useEffectEvent=function(e){return De.H.useEffectEvent(e)};W.useId=function(){return De.H.useId()};W.useImperativeHandle=function(e,t,a){return De.H.useImperativeHandle(e,t,a)};W.useInsertionEffect=function(e,t){return De.H.useInsertionEffect(e,t)};W.useLayoutEffect=function(e,t){return De.H.useLayoutEffect(e,t)};W.useMemo=function(e,t){return De.H.useMemo(e,t)};W.useOptimistic=function(e,t){return De.H.useOptimistic(e,t)};W.useReducer=function(e,t,a){return De.H.useReducer(e,t,a)};W.useRef=function(e){return De.H.useRef(e)};W.useState=function(e){return De.H.useState(e)};W.useSyncExternalStore=function(e,t,a){return De.H.useSyncExternalStore(e,t,a)};W.useTransition=function(){return De.H.useTransition()};W.version="19.2.4"});var Y=Ua((uE,jh)=>{"use strict";jh.exports=Vh()});var tg=Ua(qe=>{"use strict";function ld(e,t){var a=e.length;e.push(t);e:for(;0<a;){var o=a-1>>>1,r=e[o];if(0<Li(r,t))e[o]=t,e[a]=r,a=o;else break e}}function za(e){return e.length===0?null:e[0]}function Ii(e){if(e.length===0)return null;var t=e[0],a=e.pop();if(a!==t){e[0]=a;e:for(var o=0,r=e.length,n=r>>>1;o<n;){var s=2*(o+1)-1,l=e[s],i=s+1,u=e[i];if(0>Li(l,a))i<r&&0>Li(u,l)?(e[o]=u,e[i]=a,o=i):(e[o]=l,e[s]=a,o=s);else if(i<r&&0>Li(u,a))e[o]=u,e[i]=a,o=i;else break e}}return t}function Li(e,t){var a=e.sortIndex-t.sortIndex;return a!==0?a:e.id-t.id}qe.unstable_now=void 0;typeof performance=="object"&&typeof performance.now=="function"?(Xh=performance,qe.unstable_now=function(){return Xh.now()}):(rd=Date,Qh=rd.now(),qe.unstable_now=function(){return rd.now()-Qh});var Xh,rd,Qh,Ja=[],Co=[],_L=1,fa=null,Et=3,id=!1,Cs=!1,Is=!1,ud=!1,Kh=typeof setTimeout=="function"?setTimeout:null,Zh=typeof clearTimeout=="function"?clearTimeout:null,Wh=typeof setImmediate<"u"?setImmediate:null;function Ci(e){for(var t=za(Co);t!==null;){if(t.callback===null)Ii(Co);else if(t.startTime<=e)Ii(Co),t.sortIndex=t.expirationTime,ld(Ja,t);else break;t=za(Co)}}function cd(e){if(Is=!1,Ci(e),!Cs)if(za(Ja)!==null)Cs=!0,tn||(tn=!0,en());else{var t=za(Co);t!==null&&dd(cd,t.startTime-e)}}var tn=!1,ws=-1,Jh=5,$h=-1;function eg(){return ud?!0:!(qe.unstable_now()-$h<Jh)}function nd(){if(ud=!1,tn){var e=qe.unstable_now();$h=e;var t=!0;try{e:{Cs=!1,Is&&(Is=!1,Zh(ws),ws=-1),id=!0;var a=Et;try{t:{for(Ci(e),fa=za(Ja);fa!==null&&!(fa.expirationTime>e&&eg());){var o=fa.callback;if(typeof o=="function"){fa.callback=null,Et=fa.priorityLevel;var r=o(fa.expirationTime<=e);if(e=qe.unstable_now(),typeof r=="function"){fa.callback=r,Ci(e),t=!0;break t}fa===za(Ja)&&Ii(Ja),Ci(e)}else Ii(Ja);fa=za(Ja)}if(fa!==null)t=!0;else{var n=za(Co);n!==null&&dd(cd,n.startTime-e),t=!1}}break e}finally{fa=null,Et=a,id=!1}t=void 0}}finally{t?en():tn=!1}}}var en;typeof Wh=="function"?en=function(){Wh(nd)}:typeof MessageChannel<"u"?(sd=new MessageChannel,Yh=sd.port2,sd.port1.onmessage=nd,en=function(){Yh.postMessage(null)}):en=function(){Kh(nd,0)};var sd,Yh;function dd(e,t){ws=Kh(function(){e(qe.unstable_now())},t)}qe.unstable_IdlePriority=5;qe.unstable_ImmediatePriority=1;qe.unstable_LowPriority=4;qe.unstable_NormalPriority=3;qe.unstable_Profiling=null;qe.unstable_UserBlockingPriority=2;qe.unstable_cancelCallback=function(e){e.callback=null};qe.unstable_forceFrameRate=function(e){0>e||125<e?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):Jh=0<e?Math.floor(1e3/e):5};qe.unstable_getCurrentPriorityLevel=function(){return Et};qe.unstable_next=function(e){switch(Et){case 1:case 2:case 3:var t=3;break;default:t=Et}var a=Et;Et=t;try{return e()}finally{Et=a}};qe.unstable_requestPaint=function(){ud=!0};qe.unstable_runWithPriority=function(e,t){switch(e){case 1:case 2:case 3:case 4:case 5:break;default:e=3}var a=Et;Et=e;try{return t()}finally{Et=a}};qe.unstable_scheduleCallback=function(e,t,a){var o=qe.unstable_now();switch(typeof a=="object"&&a!==null?(a=a.delay,a=typeof a=="number"&&0<a?o+a:o):a=o,e){case 1:var r=-1;break;case 2:r=250;break;case 5:r=1073741823;break;case 4:r=1e4;break;default:r=5e3}return r=a+r,e={id:_L++,callback:t,priorityLevel:e,startTime:a,expirationTime:r,sortIndex:-1},a>o?(e.sortIndex=a,ld(Co,e),za(Ja)===null&&e===za(Co)&&(Is?(Zh(ws),ws=-1):Is=!0,dd(cd,a-o))):(e.sortIndex=r,ld(Ja,e),Cs||id||(Cs=!0,tn||(tn=!0,en()))),e};qe.unstable_shouldYield=eg;qe.unstable_wrapCallback=function(e){var t=Et;return function(){var a=Et;Et=t;try{return e.apply(this,arguments)}finally{Et=a}}}});var og=Ua((dE,ag)=>{"use strict";ag.exports=tg()});var ng=Ua(Mt=>{"use strict";var qL=Y();function rg(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Io(){}var Pt={d:{f:Io,r:function(){throw Error(rg(522))},D:Io,C:Io,L:Io,m:Io,X:Io,S:Io,M:Io},p:0,findDOMNode:null},NL=Symbol.for("react.portal");function UL(e,t,a){var o=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:NL,key:o==null?null:""+o,children:e,containerInfo:t,implementation:a}}var As=qL.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function wi(e,t){if(e==="font")return"";if(typeof t=="string")return t==="use-credentials"?t:""}Mt.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Pt;Mt.createPortal=function(e,t){var a=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!t||t.nodeType!==1&&t.nodeType!==9&&t.nodeType!==11)throw Error(rg(299));return UL(e,t,null,a)};Mt.flushSync=function(e){var t=As.T,a=Pt.p;try{if(As.T=null,Pt.p=2,e)return e()}finally{As.T=t,Pt.p=a,Pt.d.f()}};Mt.preconnect=function(e,t){typeof e=="string"&&(t?(t=t.crossOrigin,t=typeof t=="string"?t==="use-credentials"?t:"":void 0):t=null,Pt.d.C(e,t))};Mt.prefetchDNS=function(e){typeof e=="string"&&Pt.d.D(e)};Mt.preinit=function(e,t){if(typeof e=="string"&&t&&typeof t.as=="string"){var a=t.as,o=wi(a,t.crossOrigin),r=typeof t.integrity=="string"?t.integrity:void 0,n=typeof t.fetchPriority=="string"?t.fetchPriority:void 0;a==="style"?Pt.d.S(e,typeof t.precedence=="string"?t.precedence:void 0,{crossOrigin:o,integrity:r,fetchPriority:n}):a==="script"&&Pt.d.X(e,{crossOrigin:o,integrity:r,fetchPriority:n,nonce:typeof t.nonce=="string"?t.nonce:void 0})}};Mt.preinitModule=function(e,t){if(typeof e=="string")if(typeof t=="object"&&t!==null){if(t.as==null||t.as==="script"){var a=wi(t.as,t.crossOrigin);Pt.d.M(e,{crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0})}}else t==null&&Pt.d.M(e)};Mt.preload=function(e,t){if(typeof e=="string"&&typeof t=="object"&&t!==null&&typeof t.as=="string"){var a=t.as,o=wi(a,t.crossOrigin);Pt.d.L(e,a,{crossOrigin:o,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0,type:typeof t.type=="string"?t.type:void 0,fetchPriority:typeof t.fetchPriority=="string"?t.fetchPriority:void 0,referrerPolicy:typeof t.referrerPolicy=="string"?t.referrerPolicy:void 0,imageSrcSet:typeof t.imageSrcSet=="string"?t.imageSrcSet:void 0,imageSizes:typeof t.imageSizes=="string"?t.imageSizes:void 0,media:typeof t.media=="string"?t.media:void 0})}};Mt.preloadModule=function(e,t){if(typeof e=="string")if(t){var a=wi(t.as,t.crossOrigin);Pt.d.m(e,{as:typeof t.as=="string"&&t.as!=="script"?t.as:void 0,crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0})}else Pt.d.m(e)};Mt.requestFormReset=function(e){Pt.d.r(e)};Mt.unstable_batchedUpdates=function(e,t){return e(t)};Mt.useFormState=function(e,t,a){return As.H.useFormState(e,t,a)};Mt.useFormStatus=function(){return As.H.useHostTransitionStatus()};Mt.version="19.2.4"});var Ts=Ua((mE,lg)=>{"use strict";function sg(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(sg)}catch(e){console.error(e)}}sg(),lg.exports=ng()});var bk=Ua(Zu=>{"use strict";var it=og(),Py=Y(),zL=Ts();function A(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function My(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function pl(e){var t=e,a=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(a=t.return),e=t.return;while(e)}return t.tag===3?a:null}function By(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function _y(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function ig(e){if(pl(e)!==e)throw Error(A(188))}function HL(e){var t=e.alternate;if(!t){if(t=pl(e),t===null)throw Error(A(188));return t!==e?null:e}for(var a=e,o=t;;){var r=a.return;if(r===null)break;var n=r.alternate;if(n===null){if(o=r.return,o!==null){a=o;continue}break}if(r.child===n.child){for(n=r.child;n;){if(n===a)return ig(r),e;if(n===o)return ig(r),t;n=n.sibling}throw Error(A(188))}if(a.return!==o.return)a=r,o=n;else{for(var s=!1,l=r.child;l;){if(l===a){s=!0,a=r,o=n;break}if(l===o){s=!0,o=r,a=n;break}l=l.sibling}if(!s){for(l=n.child;l;){if(l===a){s=!0,a=n,o=r;break}if(l===o){s=!0,o=n,a=r;break}l=l.sibling}if(!s)throw Error(A(189))}}if(a.alternate!==o)throw Error(A(190))}if(a.tag!==3)throw Error(A(188));return a.stateNode.current===a?e:t}function qy(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=qy(e),t!==null)return t;e=e.sibling}return null}var Be=Object.assign,FL=Symbol.for("react.element"),Ai=Symbol.for("react.transitional.element"),_s=Symbol.for("react.portal"),ln=Symbol.for("react.fragment"),Ny=Symbol.for("react.strict_mode"),jd=Symbol.for("react.profiler"),Uy=Symbol.for("react.consumer"),so=Symbol.for("react.context"),Hf=Symbol.for("react.forward_ref"),Xd=Symbol.for("react.suspense"),Qd=Symbol.for("react.suspense_list"),Ff=Symbol.for("react.memo"),wo=Symbol.for("react.lazy");Symbol.for("react.scope");var Wd=Symbol.for("react.activity");Symbol.for("react.legacy_hidden");Symbol.for("react.tracing_marker");var GL=Symbol.for("react.memo_cache_sentinel");Symbol.for("react.view_transition");var ug=Symbol.iterator;function Rs(e){return e===null||typeof e!="object"?null:(e=ug&&e[ug]||e["@@iterator"],typeof e=="function"?e:null)}var VL=Symbol.for("react.client.reference");function Yd(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===VL?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case ln:return"Fragment";case jd:return"Profiler";case Ny:return"StrictMode";case Xd:return"Suspense";case Qd:return"SuspenseList";case Wd:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case _s:return"Portal";case so:return e.displayName||"Context";case Uy:return(e._context.displayName||"Context")+".Consumer";case Hf:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case Ff:return t=e.displayName||null,t!==null?t:Yd(e.type)||"Memo";case wo:t=e._payload,e=e._init;try{return Yd(e(t))}catch{}}return null}var qs=Array.isArray,j=Py.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,me=zL.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,vr={pending:!1,data:null,method:null,action:null},Kd=[],un=-1;function ja(e){return{current:e}}function kt(e){0>un||(e.current=Kd[un],Kd[un]=null,un--)}function Te(e,t){un++,Kd[un]=e.current,e.current=t}var Va=ja(null),el=ja(null),qo=ja(null),su=ja(null);function lu(e,t){switch(Te(qo,t),Te(el,e),Te(Va,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?gy(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=gy(t),e=nk(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}kt(Va),Te(Va,e)}function An(){kt(Va),kt(el),kt(qo)}function Zd(e){e.memoizedState!==null&&Te(su,e);var t=Va.current,a=nk(t,e.type);t!==a&&(Te(el,e),Te(Va,a))}function iu(e){el.current===e&&(kt(Va),kt(el)),su.current===e&&(kt(su),dl._currentValue=vr)}var fd,cg;function pr(e){if(fd===void 0)try{throw Error()}catch(a){var t=a.stack.trim().match(/\n( *(at )?)/);fd=t&&t[1]||"",cg=-1<a.stack.indexOf(`
    at`)?" (<anonymous>)":-1<a.stack.indexOf("@")?"@unknown:0:0":""}return`
`+fd+e+cg}var md=!1;function pd(e,t){if(!e||md)return"";md=!0;var a=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var o={DetermineComponentFrameRoot:function(){try{if(t){var f=function(){throw Error()};if(Object.defineProperty(f.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(f,[])}catch(h){var p=h}Reflect.construct(e,[],f)}else{try{f.call()}catch(h){p=h}e.call(f.prototype)}}else{try{throw Error()}catch(h){p=h}(f=e())&&typeof f.catch=="function"&&f.catch(function(){})}}catch(h){if(h&&p&&typeof h.stack=="string")return[h.stack,p.stack]}return[null,null]}};o.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var r=Object.getOwnPropertyDescriptor(o.DetermineComponentFrameRoot,"name");r&&r.configurable&&Object.defineProperty(o.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var n=o.DetermineComponentFrameRoot(),s=n[0],l=n[1];if(s&&l){var i=s.split(`
`),u=l.split(`
`);for(r=o=0;o<i.length&&!i[o].includes("DetermineComponentFrameRoot");)o++;for(;r<u.length&&!u[r].includes("DetermineComponentFrameRoot");)r++;if(o===i.length||r===u.length)for(o=i.length-1,r=u.length-1;1<=o&&0<=r&&i[o]!==u[r];)r--;for(;1<=o&&0<=r;o--,r--)if(i[o]!==u[r]){if(o!==1||r!==1)do if(o--,r--,0>r||i[o]!==u[r]){var d=`
`+i[o].replace(" at new "," at ");return e.displayName&&d.includes("<anonymous>")&&(d=d.replace("<anonymous>",e.displayName)),d}while(1<=o&&0<=r);break}}}finally{md=!1,Error.prepareStackTrace=a}return(a=e?e.displayName||e.name:"")?pr(a):""}function jL(e,t){switch(e.tag){case 26:case 27:case 5:return pr(e.type);case 16:return pr("Lazy");case 13:return e.child!==t&&t!==null?pr("Suspense Fallback"):pr("Suspense");case 19:return pr("SuspenseList");case 0:case 15:return pd(e.type,!1);case 11:return pd(e.type.render,!1);case 1:return pd(e.type,!0);case 31:return pr("Activity");default:return""}}function dg(e){try{var t="",a=null;do t+=jL(e,a),a=e,e=e.return;while(e);return t}catch(o){return`
Error generating stack: `+o.message+`
`+o.stack}}var Jd=Object.prototype.hasOwnProperty,Gf=it.unstable_scheduleCallback,hd=it.unstable_cancelCallback,XL=it.unstable_shouldYield,QL=it.unstable_requestPaint,ra=it.unstable_now,WL=it.unstable_getCurrentPriorityLevel,zy=it.unstable_ImmediatePriority,Hy=it.unstable_UserBlockingPriority,uu=it.unstable_NormalPriority,YL=it.unstable_LowPriority,Fy=it.unstable_IdlePriority,KL=it.log,ZL=it.unstable_setDisableYieldValue,hl=null,na=null;function Do(e){if(typeof KL=="function"&&ZL(e),na&&typeof na.setStrictMode=="function")try{na.setStrictMode(hl,e)}catch{}}var sa=Math.clz32?Math.clz32:eC,JL=Math.log,$L=Math.LN2;function eC(e){return e>>>=0,e===0?32:31-(JL(e)/$L|0)|0}var Ti=256,Ri=262144,Ei=4194304;function hr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Bu(e,t,a){var o=e.pendingLanes;if(o===0)return 0;var r=0,n=e.suspendedLanes,s=e.pingedLanes;e=e.warmLanes;var l=o&134217727;return l!==0?(o=l&~n,o!==0?r=hr(o):(s&=l,s!==0?r=hr(s):a||(a=l&~e,a!==0&&(r=hr(a))))):(l=o&~n,l!==0?r=hr(l):s!==0?r=hr(s):a||(a=o&~e,a!==0&&(r=hr(a)))),r===0?0:t!==0&&t!==r&&(t&n)===0&&(n=r&-r,a=t&-t,n>=a||n===32&&(a&4194048)!==0)?t:r}function gl(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function tC(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function Gy(){var e=Ei;return Ei<<=1,(Ei&62914560)===0&&(Ei=4194304),e}function gd(e){for(var t=[],a=0;31>a;a++)t.push(e);return t}function yl(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function aC(e,t,a,o,r,n){var s=e.pendingLanes;e.pendingLanes=a,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=a,e.entangledLanes&=a,e.errorRecoveryDisabledLanes&=a,e.shellSuspendCounter=0;var l=e.entanglements,i=e.expirationTimes,u=e.hiddenUpdates;for(a=s&~a;0<a;){var d=31-sa(a),f=1<<d;l[d]=0,i[d]=-1;var p=u[d];if(p!==null)for(u[d]=null,d=0;d<p.length;d++){var h=p[d];h!==null&&(h.lane&=-536870913)}a&=~f}o!==0&&Vy(e,o,0),n!==0&&r===0&&e.tag!==0&&(e.suspendedLanes|=n&~(s&~t))}function Vy(e,t,a){e.pendingLanes|=t,e.suspendedLanes&=~t;var o=31-sa(t);e.entangledLanes|=t,e.entanglements[o]=e.entanglements[o]|1073741824|a&261930}function jy(e,t){var a=e.entangledLanes|=t;for(e=e.entanglements;a;){var o=31-sa(a),r=1<<o;r&t|e[o]&t&&(e[o]|=t),a&=~r}}function Xy(e,t){var a=t&-t;return a=(a&42)!==0?1:Vf(a),(a&(e.suspendedLanes|t))!==0?0:a}function Vf(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function jf(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function Qy(){var e=me.p;return e!==0?e:(e=window.event,e===void 0?32:gk(e.type))}function fg(e,t){var a=me.p;try{return me.p=e,t()}finally{me.p=a}}var Ko=Math.random().toString(36).slice(2),Lt="__reactFiber$"+Ko,Vt="__reactProps$"+Ko,Nn="__reactContainer$"+Ko,$d="__reactEvents$"+Ko,oC="__reactListeners$"+Ko,rC="__reactHandles$"+Ko,mg="__reactResources$"+Ko,vl="__reactMarker$"+Ko;function Xf(e){delete e[Lt],delete e[Vt],delete e[$d],delete e[oC],delete e[rC]}function cn(e){var t=e[Lt];if(t)return t;for(var a=e.parentNode;a;){if(t=a[Nn]||a[Lt]){if(a=t.alternate,t.child!==null||a!==null&&a.child!==null)for(e=xy(e);e!==null;){if(a=e[Lt])return a;e=xy(e)}return t}e=a,a=e.parentNode}return null}function Un(e){if(e=e[Lt]||e[Nn]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function Ns(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(A(33))}function kn(e){var t=e[mg];return t||(t=e[mg]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function bt(e){e[vl]=!0}var Wy=new Set,Yy={};function Tr(e,t){Tn(e,t),Tn(e+"Capture",t)}function Tn(e,t){for(Yy[e]=t,e=0;e<t.length;e++)Wy.add(t[e])}var nC=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),pg={},hg={};function sC(e){return Jd.call(hg,e)?!0:Jd.call(pg,e)?!1:nC.test(e)?hg[e]=!0:(pg[e]=!0,!1)}function ji(e,t,a){if(sC(t))if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var o=t.toLowerCase().slice(0,5);if(o!=="data-"&&o!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+a)}}function Oi(e,t,a){if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+a)}}function $a(e,t,a,o){if(o===null)e.removeAttribute(a);else{switch(typeof o){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(a);return}e.setAttributeNS(t,a,""+o)}}function pa(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function Ky(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function lC(e,t,a){var o=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof o<"u"&&typeof o.get=="function"&&typeof o.set=="function"){var r=o.get,n=o.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return r.call(this)},set:function(s){a=""+s,n.call(this,s)}}),Object.defineProperty(e,t,{enumerable:o.enumerable}),{getValue:function(){return a},setValue:function(s){a=""+s},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function ef(e){if(!e._valueTracker){var t=Ky(e)?"checked":"value";e._valueTracker=lC(e,t,""+e[t])}}function Zy(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var a=t.getValue(),o="";return e&&(o=Ky(e)?e.checked?"true":"false":e.value),e=o,e!==a?(t.setValue(e),!0):!1}function cu(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var iC=/[\n"\\]/g;function ya(e){return e.replace(iC,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function tf(e,t,a,o,r,n,s,l){e.name="",s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"?e.type=s:e.removeAttribute("type"),t!=null?s==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+pa(t)):e.value!==""+pa(t)&&(e.value=""+pa(t)):s!=="submit"&&s!=="reset"||e.removeAttribute("value"),t!=null?af(e,s,pa(t)):a!=null?af(e,s,pa(a)):o!=null&&e.removeAttribute("value"),r==null&&n!=null&&(e.defaultChecked=!!n),r!=null&&(e.checked=r&&typeof r!="function"&&typeof r!="symbol"),l!=null&&typeof l!="function"&&typeof l!="symbol"&&typeof l!="boolean"?e.name=""+pa(l):e.removeAttribute("name")}function Jy(e,t,a,o,r,n,s,l){if(n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"&&(e.type=n),t!=null||a!=null){if(!(n!=="submit"&&n!=="reset"||t!=null)){ef(e);return}a=a!=null?""+pa(a):"",t=t!=null?""+pa(t):a,l||t===e.value||(e.value=t),e.defaultValue=t}o=o??r,o=typeof o!="function"&&typeof o!="symbol"&&!!o,e.checked=l?e.checked:!!o,e.defaultChecked=!!o,s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"&&(e.name=s),ef(e)}function af(e,t,a){t==="number"&&cu(e.ownerDocument)===e||e.defaultValue===""+a||(e.defaultValue=""+a)}function xn(e,t,a,o){if(e=e.options,t){t={};for(var r=0;r<a.length;r++)t["$"+a[r]]=!0;for(a=0;a<e.length;a++)r=t.hasOwnProperty("$"+e[a].value),e[a].selected!==r&&(e[a].selected=r),r&&o&&(e[a].defaultSelected=!0)}else{for(a=""+pa(a),t=null,r=0;r<e.length;r++){if(e[r].value===a){e[r].selected=!0,o&&(e[r].defaultSelected=!0);return}t!==null||e[r].disabled||(t=e[r])}t!==null&&(t.selected=!0)}}function $y(e,t,a){if(t!=null&&(t=""+pa(t),t!==e.value&&(e.value=t),a==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=a!=null?""+pa(a):""}function ev(e,t,a,o){if(t==null){if(o!=null){if(a!=null)throw Error(A(92));if(qs(o)){if(1<o.length)throw Error(A(93));o=o[0]}a=o}a==null&&(a=""),t=a}a=pa(t),e.defaultValue=a,o=e.textContent,o===a&&o!==""&&o!==null&&(e.value=o),ef(e)}function Rn(e,t){if(t){var a=e.firstChild;if(a&&a===e.lastChild&&a.nodeType===3){a.nodeValue=t;return}}e.textContent=t}var uC=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function gg(e,t,a){var o=t.indexOf("--")===0;a==null||typeof a=="boolean"||a===""?o?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":o?e.setProperty(t,a):typeof a!="number"||a===0||uC.has(t)?t==="float"?e.cssFloat=a:e[t]=(""+a).trim():e[t]=a+"px"}function tv(e,t,a){if(t!=null&&typeof t!="object")throw Error(A(62));if(e=e.style,a!=null){for(var o in a)!a.hasOwnProperty(o)||t!=null&&t.hasOwnProperty(o)||(o.indexOf("--")===0?e.setProperty(o,""):o==="float"?e.cssFloat="":e[o]="");for(var r in t)o=t[r],t.hasOwnProperty(r)&&a[r]!==o&&gg(e,r,o)}else for(var n in t)t.hasOwnProperty(n)&&gg(e,n,t[n])}function Qf(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var cC=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),dC=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function Xi(e){return dC.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function lo(){}var of=null;function Wf(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var dn=null,Sn=null;function yg(e){var t=Un(e);if(t&&(e=t.stateNode)){var a=e[Vt]||null;e:switch(e=t.stateNode,t.type){case"input":if(tf(e,a.value,a.defaultValue,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name),t=a.name,a.type==="radio"&&t!=null){for(a=e;a.parentNode;)a=a.parentNode;for(a=a.querySelectorAll('input[name="'+ya(""+t)+'"][type="radio"]'),t=0;t<a.length;t++){var o=a[t];if(o!==e&&o.form===e.form){var r=o[Vt]||null;if(!r)throw Error(A(90));tf(o,r.value,r.defaultValue,r.defaultValue,r.checked,r.defaultChecked,r.type,r.name)}}for(t=0;t<a.length;t++)o=a[t],o.form===e.form&&Zy(o)}break e;case"textarea":$y(e,a.value,a.defaultValue);break e;case"select":t=a.value,t!=null&&xn(e,!!a.multiple,t,!1)}}}var yd=!1;function av(e,t,a){if(yd)return e(t,a);yd=!0;try{var o=e(t);return o}finally{if(yd=!1,(dn!==null||Sn!==null)&&(Qu(),dn&&(t=dn,e=Sn,Sn=dn=null,yg(t),e)))for(t=0;t<e.length;t++)yg(e[t])}}function tl(e,t){var a=e.stateNode;if(a===null)return null;var o=a[Vt]||null;if(o===null)return null;a=o[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(o=!o.disabled)||(e=e.type,o=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!o;break e;default:e=!1}if(e)return null;if(a&&typeof a!="function")throw Error(A(231,t,typeof a));return a}var mo=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),rf=!1;if(mo)try{an={},Object.defineProperty(an,"passive",{get:function(){rf=!0}}),window.addEventListener("test",an,an),window.removeEventListener("test",an,an)}catch{rf=!1}var an,Po=null,Yf=null,Qi=null;function ov(){if(Qi)return Qi;var e,t=Yf,a=t.length,o,r="value"in Po?Po.value:Po.textContent,n=r.length;for(e=0;e<a&&t[e]===r[e];e++);var s=a-e;for(o=1;o<=s&&t[a-o]===r[n-o];o++);return Qi=r.slice(e,1<o?1-o:void 0)}function Wi(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function Di(){return!0}function vg(){return!1}function jt(e){function t(a,o,r,n,s){this._reactName=a,this._targetInst=r,this.type=o,this.nativeEvent=n,this.target=s,this.currentTarget=null;for(var l in e)e.hasOwnProperty(l)&&(a=e[l],this[l]=a?a(n):n[l]);return this.isDefaultPrevented=(n.defaultPrevented!=null?n.defaultPrevented:n.returnValue===!1)?Di:vg,this.isPropagationStopped=vg,this}return Be(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var a=this.nativeEvent;a&&(a.preventDefault?a.preventDefault():typeof a.returnValue!="unknown"&&(a.returnValue=!1),this.isDefaultPrevented=Di)},stopPropagation:function(){var a=this.nativeEvent;a&&(a.stopPropagation?a.stopPropagation():typeof a.cancelBubble!="unknown"&&(a.cancelBubble=!0),this.isPropagationStopped=Di)},persist:function(){},isPersistent:Di}),t}var Rr={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},_u=jt(Rr),bl=Be({},Rr,{view:0,detail:0}),fC=jt(bl),vd,bd,Es,qu=Be({},bl,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:Kf,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Es&&(Es&&e.type==="mousemove"?(vd=e.screenX-Es.screenX,bd=e.screenY-Es.screenY):bd=vd=0,Es=e),vd)},movementY:function(e){return"movementY"in e?e.movementY:bd}}),bg=jt(qu),mC=Be({},qu,{dataTransfer:0}),pC=jt(mC),hC=Be({},bl,{relatedTarget:0}),kd=jt(hC),gC=Be({},Rr,{animationName:0,elapsedTime:0,pseudoElement:0}),yC=jt(gC),vC=Be({},Rr,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),bC=jt(vC),kC=Be({},Rr,{data:0}),kg=jt(kC),xC={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},SC={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},LC={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function CC(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=LC[e])?!!t[e]:!1}function Kf(){return CC}var IC=Be({},bl,{key:function(e){if(e.key){var t=xC[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=Wi(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?SC[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:Kf,charCode:function(e){return e.type==="keypress"?Wi(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?Wi(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),wC=jt(IC),AC=Be({},qu,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),xg=jt(AC),TC=Be({},bl,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:Kf}),RC=jt(TC),EC=Be({},Rr,{propertyName:0,elapsedTime:0,pseudoElement:0}),OC=jt(EC),DC=Be({},qu,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),PC=jt(DC),MC=Be({},Rr,{newState:0,oldState:0}),BC=jt(MC),_C=[9,13,27,32],Zf=mo&&"CompositionEvent"in window,Hs=null;mo&&"documentMode"in document&&(Hs=document.documentMode);var qC=mo&&"TextEvent"in window&&!Hs,rv=mo&&(!Zf||Hs&&8<Hs&&11>=Hs),Sg=" ",Lg=!1;function nv(e,t){switch(e){case"keyup":return _C.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function sv(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var fn=!1;function NC(e,t){switch(e){case"compositionend":return sv(t);case"keypress":return t.which!==32?null:(Lg=!0,Sg);case"textInput":return e=t.data,e===Sg&&Lg?null:e;default:return null}}function UC(e,t){if(fn)return e==="compositionend"||!Zf&&nv(e,t)?(e=ov(),Qi=Yf=Po=null,fn=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return rv&&t.locale!=="ko"?null:t.data;default:return null}}var zC={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function Cg(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!zC[e.type]:t==="textarea"}function lv(e,t,a,o){dn?Sn?Sn.push(o):Sn=[o]:dn=o,t=Tu(t,"onChange"),0<t.length&&(a=new _u("onChange","change",null,a,o),e.push({event:a,listeners:t}))}var Fs=null,al=null;function HC(e){ak(e,0)}function Nu(e){var t=Ns(e);if(Zy(t))return e}function Ig(e,t){if(e==="change")return t}var iv=!1;mo&&(mo?(Mi="oninput"in document,Mi||(xd=document.createElement("div"),xd.setAttribute("oninput","return;"),Mi=typeof xd.oninput=="function"),Pi=Mi):Pi=!1,iv=Pi&&(!document.documentMode||9<document.documentMode));var Pi,Mi,xd;function wg(){Fs&&(Fs.detachEvent("onpropertychange",uv),al=Fs=null)}function uv(e){if(e.propertyName==="value"&&Nu(al)){var t=[];lv(t,al,e,Wf(e)),av(HC,t)}}function FC(e,t,a){e==="focusin"?(wg(),Fs=t,al=a,Fs.attachEvent("onpropertychange",uv)):e==="focusout"&&wg()}function GC(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Nu(al)}function VC(e,t){if(e==="click")return Nu(t)}function jC(e,t){if(e==="input"||e==="change")return Nu(t)}function XC(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var ia=typeof Object.is=="function"?Object.is:XC;function ol(e,t){if(ia(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var a=Object.keys(e),o=Object.keys(t);if(a.length!==o.length)return!1;for(o=0;o<a.length;o++){var r=a[o];if(!Jd.call(t,r)||!ia(e[r],t[r]))return!1}return!0}function Ag(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function Tg(e,t){var a=Ag(e);e=0;for(var o;a;){if(a.nodeType===3){if(o=e+a.textContent.length,e<=t&&o>=t)return{node:a,offset:t-e};e=o}e:{for(;a;){if(a.nextSibling){a=a.nextSibling;break e}a=a.parentNode}a=void 0}a=Ag(a)}}function cv(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?cv(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function dv(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=cu(e.document);t instanceof e.HTMLIFrameElement;){try{var a=typeof t.contentWindow.location.href=="string"}catch{a=!1}if(a)e=t.contentWindow;else break;t=cu(e.document)}return t}function Jf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var QC=mo&&"documentMode"in document&&11>=document.documentMode,mn=null,nf=null,Gs=null,sf=!1;function Rg(e,t,a){var o=a.window===a?a.document:a.nodeType===9?a:a.ownerDocument;sf||mn==null||mn!==cu(o)||(o=mn,"selectionStart"in o&&Jf(o)?o={start:o.selectionStart,end:o.selectionEnd}:(o=(o.ownerDocument&&o.ownerDocument.defaultView||window).getSelection(),o={anchorNode:o.anchorNode,anchorOffset:o.anchorOffset,focusNode:o.focusNode,focusOffset:o.focusOffset}),Gs&&ol(Gs,o)||(Gs=o,o=Tu(nf,"onSelect"),0<o.length&&(t=new _u("onSelect","select",null,t,a),e.push({event:t,listeners:o}),t.target=mn)))}function mr(e,t){var a={};return a[e.toLowerCase()]=t.toLowerCase(),a["Webkit"+e]="webkit"+t,a["Moz"+e]="moz"+t,a}var pn={animationend:mr("Animation","AnimationEnd"),animationiteration:mr("Animation","AnimationIteration"),animationstart:mr("Animation","AnimationStart"),transitionrun:mr("Transition","TransitionRun"),transitionstart:mr("Transition","TransitionStart"),transitioncancel:mr("Transition","TransitionCancel"),transitionend:mr("Transition","TransitionEnd")},Sd={},fv={};mo&&(fv=document.createElement("div").style,"AnimationEvent"in window||(delete pn.animationend.animation,delete pn.animationiteration.animation,delete pn.animationstart.animation),"TransitionEvent"in window||delete pn.transitionend.transition);function Er(e){if(Sd[e])return Sd[e];if(!pn[e])return e;var t=pn[e],a;for(a in t)if(t.hasOwnProperty(a)&&a in fv)return Sd[e]=t[a];return e}var mv=Er("animationend"),pv=Er("animationiteration"),hv=Er("animationstart"),WC=Er("transitionrun"),YC=Er("transitionstart"),KC=Er("transitioncancel"),gv=Er("transitionend"),yv=new Map,lf="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");lf.push("scrollEnd");function Ea(e,t){yv.set(e,t),Tr(t,[e])}var du=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},ma=[],hn=0,$f=0;function Uu(){for(var e=hn,t=$f=hn=0;t<e;){var a=ma[t];ma[t++]=null;var o=ma[t];ma[t++]=null;var r=ma[t];ma[t++]=null;var n=ma[t];if(ma[t++]=null,o!==null&&r!==null){var s=o.pending;s===null?r.next=r:(r.next=s.next,s.next=r),o.pending=r}n!==0&&vv(a,r,n)}}function zu(e,t,a,o){ma[hn++]=e,ma[hn++]=t,ma[hn++]=a,ma[hn++]=o,$f|=o,e.lanes|=o,e=e.alternate,e!==null&&(e.lanes|=o)}function em(e,t,a,o){return zu(e,t,a,o),fu(e)}function Or(e,t){return zu(e,null,null,t),fu(e)}function vv(e,t,a){e.lanes|=a;var o=e.alternate;o!==null&&(o.lanes|=a);for(var r=!1,n=e.return;n!==null;)n.childLanes|=a,o=n.alternate,o!==null&&(o.childLanes|=a),n.tag===22&&(e=n.stateNode,e===null||e._visibility&1||(r=!0)),e=n,n=n.return;return e.tag===3?(n=e.stateNode,r&&t!==null&&(r=31-sa(a),e=n.hiddenUpdates,o=e[r],o===null?e[r]=[t]:o.push(t),t.lane=a|536870912),n):null}function fu(e){if(50<Js)throw Js=0,Rf=null,Error(A(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var gn={};function ZC(e,t,a,o){this.tag=e,this.key=a,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=o,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function aa(e,t,a,o){return new ZC(e,t,a,o)}function tm(e){return e=e.prototype,!(!e||!e.isReactComponent)}function uo(e,t){var a=e.alternate;return a===null?(a=aa(e.tag,t,e.key,e.mode),a.elementType=e.elementType,a.type=e.type,a.stateNode=e.stateNode,a.alternate=e,e.alternate=a):(a.pendingProps=t,a.type=e.type,a.flags=0,a.subtreeFlags=0,a.deletions=null),a.flags=e.flags&65011712,a.childLanes=e.childLanes,a.lanes=e.lanes,a.child=e.child,a.memoizedProps=e.memoizedProps,a.memoizedState=e.memoizedState,a.updateQueue=e.updateQueue,t=e.dependencies,a.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},a.sibling=e.sibling,a.index=e.index,a.ref=e.ref,a.refCleanup=e.refCleanup,a}function bv(e,t){e.flags&=65011714;var a=e.alternate;return a===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=a.childLanes,e.lanes=a.lanes,e.child=a.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=a.memoizedProps,e.memoizedState=a.memoizedState,e.updateQueue=a.updateQueue,e.type=a.type,t=a.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function Yi(e,t,a,o,r,n){var s=0;if(o=e,typeof e=="function")tm(e)&&(s=1);else if(typeof e=="string")s=ew(e,a,Va.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case Wd:return e=aa(31,a,t,r),e.elementType=Wd,e.lanes=n,e;case ln:return br(a.children,r,n,t);case Ny:s=8,r|=24;break;case jd:return e=aa(12,a,t,r|2),e.elementType=jd,e.lanes=n,e;case Xd:return e=aa(13,a,t,r),e.elementType=Xd,e.lanes=n,e;case Qd:return e=aa(19,a,t,r),e.elementType=Qd,e.lanes=n,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case so:s=10;break e;case Uy:s=9;break e;case Hf:s=11;break e;case Ff:s=14;break e;case wo:s=16,o=null;break e}s=29,a=Error(A(130,e===null?"null":typeof e,"")),o=null}return t=aa(s,a,t,r),t.elementType=e,t.type=o,t.lanes=n,t}function br(e,t,a,o){return e=aa(7,e,o,t),e.lanes=a,e}function Ld(e,t,a){return e=aa(6,e,null,t),e.lanes=a,e}function kv(e){var t=aa(18,null,null,0);return t.stateNode=e,t}function Cd(e,t,a){return t=aa(4,e.children!==null?e.children:[],e.key,t),t.lanes=a,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var Eg=new WeakMap;function va(e,t){if(typeof e=="object"&&e!==null){var a=Eg.get(e);return a!==void 0?a:(t={value:e,source:t,stack:dg(t)},Eg.set(e,t),t)}return{value:e,source:t,stack:dg(t)}}var yn=[],vn=0,mu=null,rl=0,ha=[],ga=0,Xo=null,Ha=1,Fa="";function ro(e,t){yn[vn++]=rl,yn[vn++]=mu,mu=e,rl=t}function xv(e,t,a){ha[ga++]=Ha,ha[ga++]=Fa,ha[ga++]=Xo,Xo=e;var o=Ha;e=Fa;var r=32-sa(o)-1;o&=~(1<<r),a+=1;var n=32-sa(t)+r;if(30<n){var s=r-r%5;n=(o&(1<<s)-1).toString(32),o>>=s,r-=s,Ha=1<<32-sa(t)+r|a<<r|o,Fa=n+e}else Ha=1<<n|a<<r|o,Fa=e}function am(e){e.return!==null&&(ro(e,1),xv(e,1,0))}function om(e){for(;e===mu;)mu=yn[--vn],yn[vn]=null,rl=yn[--vn],yn[vn]=null;for(;e===Xo;)Xo=ha[--ga],ha[ga]=null,Fa=ha[--ga],ha[ga]=null,Ha=ha[--ga],ha[ga]=null}function Sv(e,t){ha[ga++]=Ha,ha[ga++]=Fa,ha[ga++]=Xo,Ha=t.id,Fa=t.overflow,Xo=e}var Ct=null,Me=null,ie=!1,No=null,ba=!1,uf=Error(A(519));function Qo(e){var t=Error(A(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw nl(va(t,e)),uf}function Og(e){var t=e.stateNode,a=e.type,o=e.memoizedProps;switch(t[Lt]=e,t[Vt]=o,a){case"dialog":ae("cancel",t),ae("close",t);break;case"iframe":case"object":case"embed":ae("load",t);break;case"video":case"audio":for(a=0;a<ul.length;a++)ae(ul[a],t);break;case"source":ae("error",t);break;case"img":case"image":case"link":ae("error",t),ae("load",t);break;case"details":ae("toggle",t);break;case"input":ae("invalid",t),Jy(t,o.value,o.defaultValue,o.checked,o.defaultChecked,o.type,o.name,!0);break;case"select":ae("invalid",t);break;case"textarea":ae("invalid",t),ev(t,o.value,o.defaultValue,o.children)}a=o.children,typeof a!="string"&&typeof a!="number"&&typeof a!="bigint"||t.textContent===""+a||o.suppressHydrationWarning===!0||rk(t.textContent,a)?(o.popover!=null&&(ae("beforetoggle",t),ae("toggle",t)),o.onScroll!=null&&ae("scroll",t),o.onScrollEnd!=null&&ae("scrollend",t),o.onClick!=null&&(t.onclick=lo),t=!0):t=!1,t||Qo(e,!0)}function Dg(e){for(Ct=e.return;Ct;)switch(Ct.tag){case 5:case 31:case 13:ba=!1;return;case 27:case 3:ba=!0;return;default:Ct=Ct.return}}function on(e){if(e!==Ct)return!1;if(!ie)return Dg(e),ie=!0,!1;var t=e.tag,a;if((a=t!==3&&t!==27)&&((a=t===5)&&(a=e.type,a=!(a!=="form"&&a!=="button")||Mf(e.type,e.memoizedProps)),a=!a),a&&Me&&Qo(e),Dg(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(A(317));Me=ky(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(A(317));Me=ky(e)}else t===27?(t=Me,Zo(e.type)?(e=Nf,Nf=null,Me=e):Me=t):Me=Ct?xa(e.stateNode.nextSibling):null;return!0}function Lr(){Me=Ct=null,ie=!1}function Id(){var e=No;return e!==null&&(Ft===null?Ft=e:Ft.push.apply(Ft,e),No=null),e}function nl(e){No===null?No=[e]:No.push(e)}var cf=ja(null),Dr=null,io=null;function To(e,t,a){Te(cf,t._currentValue),t._currentValue=a}function co(e){e._currentValue=cf.current,kt(cf)}function df(e,t,a){for(;e!==null;){var o=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,o!==null&&(o.childLanes|=t)):o!==null&&(o.childLanes&t)!==t&&(o.childLanes|=t),e===a)break;e=e.return}}function ff(e,t,a,o){var r=e.child;for(r!==null&&(r.return=e);r!==null;){var n=r.dependencies;if(n!==null){var s=r.child;n=n.firstContext;e:for(;n!==null;){var l=n;n=r;for(var i=0;i<t.length;i++)if(l.context===t[i]){n.lanes|=a,l=n.alternate,l!==null&&(l.lanes|=a),df(n.return,a,e),o||(s=null);break e}n=l.next}}else if(r.tag===18){if(s=r.return,s===null)throw Error(A(341));s.lanes|=a,n=s.alternate,n!==null&&(n.lanes|=a),df(s,a,e),s=null}else s=r.child;if(s!==null)s.return=r;else for(s=r;s!==null;){if(s===e){s=null;break}if(r=s.sibling,r!==null){r.return=s.return,s=r;break}s=s.return}r=s}}function zn(e,t,a,o){e=null;for(var r=t,n=!1;r!==null;){if(!n){if((r.flags&524288)!==0)n=!0;else if((r.flags&262144)!==0)break}if(r.tag===10){var s=r.alternate;if(s===null)throw Error(A(387));if(s=s.memoizedProps,s!==null){var l=r.type;ia(r.pendingProps.value,s.value)||(e!==null?e.push(l):e=[l])}}else if(r===su.current){if(s=r.alternate,s===null)throw Error(A(387));s.memoizedState.memoizedState!==r.memoizedState.memoizedState&&(e!==null?e.push(dl):e=[dl])}r=r.return}e!==null&&ff(t,e,a,o),t.flags|=262144}function pu(e){for(e=e.firstContext;e!==null;){if(!ia(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function Cr(e){Dr=e,io=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function It(e){return Lv(Dr,e)}function Bi(e,t){return Dr===null&&Cr(e),Lv(e,t)}function Lv(e,t){var a=t._currentValue;if(t={context:t,memoizedValue:a,next:null},io===null){if(e===null)throw Error(A(308));io=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else io=io.next=t;return a}var JC=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(a,o){e.push(o)}};this.abort=function(){t.aborted=!0,e.forEach(function(a){return a()})}},$C=it.unstable_scheduleCallback,eI=it.unstable_NormalPriority,tt={$$typeof:so,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function rm(){return{controller:new JC,data:new Map,refCount:0}}function kl(e){e.refCount--,e.refCount===0&&$C(eI,function(){e.controller.abort()})}var Vs=null,mf=0,En=0,Ln=null;function tI(e,t){if(Vs===null){var a=Vs=[];mf=0,En=Rm(),Ln={status:"pending",value:void 0,then:function(o){a.push(o)}}}return mf++,t.then(Pg,Pg),t}function Pg(){if(--mf===0&&Vs!==null){Ln!==null&&(Ln.status="fulfilled");var e=Vs;Vs=null,En=0,Ln=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function aI(e,t){var a=[],o={status:"pending",value:null,reason:null,then:function(r){a.push(r)}};return e.then(function(){o.status="fulfilled",o.value=t;for(var r=0;r<a.length;r++)(0,a[r])(t)},function(r){for(o.status="rejected",o.reason=r,r=0;r<a.length;r++)(0,a[r])(void 0)}),o}var Mg=j.S;j.S=function(e,t){qb=ra(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&tI(e,t),Mg!==null&&Mg(e,t)};var kr=ja(null);function nm(){var e=kr.current;return e!==null?e:Ae.pooledCache}function Ki(e,t){t===null?Te(kr,kr.current):Te(kr,t.pool)}function Cv(){var e=nm();return e===null?null:{parent:tt._currentValue,pool:e}}var Hn=Error(A(460)),sm=Error(A(474)),Hu=Error(A(542)),hu={then:function(){}};function Bg(e){return e=e.status,e==="fulfilled"||e==="rejected"}function Iv(e,t,a){switch(a=e[a],a===void 0?e.push(t):a!==t&&(t.then(lo,lo),t=a),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,qg(e),e;default:if(typeof t.status=="string")t.then(lo,lo);else{if(e=Ae,e!==null&&100<e.shellSuspendCounter)throw Error(A(482));e=t,e.status="pending",e.then(function(o){if(t.status==="pending"){var r=t;r.status="fulfilled",r.value=o}},function(o){if(t.status==="pending"){var r=t;r.status="rejected",r.reason=o}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,qg(e),e}throw xr=t,Hn}}function gr(e){try{var t=e._init;return t(e._payload)}catch(a){throw a!==null&&typeof a=="object"&&typeof a.then=="function"?(xr=a,Hn):a}}var xr=null;function _g(){if(xr===null)throw Error(A(459));var e=xr;return xr=null,e}function qg(e){if(e===Hn||e===Hu)throw Error(A(483))}var Cn=null,sl=0;function _i(e){var t=sl;return sl+=1,Cn===null&&(Cn=[]),Iv(Cn,e,t)}function Os(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function qi(e,t){throw t.$$typeof===FL?Error(A(525)):(e=Object.prototype.toString.call(t),Error(A(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function wv(e){function t(c,m){if(e){var g=c.deletions;g===null?(c.deletions=[m],c.flags|=16):g.push(m)}}function a(c,m){if(!e)return null;for(;m!==null;)t(c,m),m=m.sibling;return null}function o(c){for(var m=new Map;c!==null;)c.key!==null?m.set(c.key,c):m.set(c.index,c),c=c.sibling;return m}function r(c,m){return c=uo(c,m),c.index=0,c.sibling=null,c}function n(c,m,g){return c.index=g,e?(g=c.alternate,g!==null?(g=g.index,g<m?(c.flags|=67108866,m):g):(c.flags|=67108866,m)):(c.flags|=1048576,m)}function s(c){return e&&c.alternate===null&&(c.flags|=67108866),c}function l(c,m,g,k){return m===null||m.tag!==6?(m=Ld(g,c.mode,k),m.return=c,m):(m=r(m,g),m.return=c,m)}function i(c,m,g,k){var C=g.type;return C===ln?d(c,m,g.props.children,k,g.key):m!==null&&(m.elementType===C||typeof C=="object"&&C!==null&&C.$$typeof===wo&&gr(C)===m.type)?(m=r(m,g.props),Os(m,g),m.return=c,m):(m=Yi(g.type,g.key,g.props,null,c.mode,k),Os(m,g),m.return=c,m)}function u(c,m,g,k){return m===null||m.tag!==4||m.stateNode.containerInfo!==g.containerInfo||m.stateNode.implementation!==g.implementation?(m=Cd(g,c.mode,k),m.return=c,m):(m=r(m,g.children||[]),m.return=c,m)}function d(c,m,g,k,C){return m===null||m.tag!==7?(m=br(g,c.mode,k,C),m.return=c,m):(m=r(m,g),m.return=c,m)}function f(c,m,g){if(typeof m=="string"&&m!==""||typeof m=="number"||typeof m=="bigint")return m=Ld(""+m,c.mode,g),m.return=c,m;if(typeof m=="object"&&m!==null){switch(m.$$typeof){case Ai:return g=Yi(m.type,m.key,m.props,null,c.mode,g),Os(g,m),g.return=c,g;case _s:return m=Cd(m,c.mode,g),m.return=c,m;case wo:return m=gr(m),f(c,m,g)}if(qs(m)||Rs(m))return m=br(m,c.mode,g,null),m.return=c,m;if(typeof m.then=="function")return f(c,_i(m),g);if(m.$$typeof===so)return f(c,Bi(c,m),g);qi(c,m)}return null}function p(c,m,g,k){var C=m!==null?m.key:null;if(typeof g=="string"&&g!==""||typeof g=="number"||typeof g=="bigint")return C!==null?null:l(c,m,""+g,k);if(typeof g=="object"&&g!==null){switch(g.$$typeof){case Ai:return g.key===C?i(c,m,g,k):null;case _s:return g.key===C?u(c,m,g,k):null;case wo:return g=gr(g),p(c,m,g,k)}if(qs(g)||Rs(g))return C!==null?null:d(c,m,g,k,null);if(typeof g.then=="function")return p(c,m,_i(g),k);if(g.$$typeof===so)return p(c,m,Bi(c,g),k);qi(c,g)}return null}function h(c,m,g,k,C){if(typeof k=="string"&&k!==""||typeof k=="number"||typeof k=="bigint")return c=c.get(g)||null,l(m,c,""+k,C);if(typeof k=="object"&&k!==null){switch(k.$$typeof){case Ai:return c=c.get(k.key===null?g:k.key)||null,i(m,c,k,C);case _s:return c=c.get(k.key===null?g:k.key)||null,u(m,c,k,C);case wo:return k=gr(k),h(c,m,g,k,C)}if(qs(k)||Rs(k))return c=c.get(g)||null,d(m,c,k,C,null);if(typeof k.then=="function")return h(c,m,g,_i(k),C);if(k.$$typeof===so)return h(c,m,g,Bi(m,k),C);qi(m,k)}return null}function b(c,m,g,k){for(var C=null,w=null,S=m,I=m=0,O=null;S!==null&&I<g.length;I++){S.index>I?(O=S,S=null):O=S.sibling;var P=p(c,S,g[I],k);if(P===null){S===null&&(S=O);break}e&&S&&P.alternate===null&&t(c,S),m=n(P,m,I),w===null?C=P:w.sibling=P,w=P,S=O}if(I===g.length)return a(c,S),ie&&ro(c,I),C;if(S===null){for(;I<g.length;I++)S=f(c,g[I],k),S!==null&&(m=n(S,m,I),w===null?C=S:w.sibling=S,w=S);return ie&&ro(c,I),C}for(S=o(S);I<g.length;I++)O=h(S,c,I,g[I],k),O!==null&&(e&&O.alternate!==null&&S.delete(O.key===null?I:O.key),m=n(O,m,I),w===null?C=O:w.sibling=O,w=O);return e&&S.forEach(function(X){return t(c,X)}),ie&&ro(c,I),C}function y(c,m,g,k){if(g==null)throw Error(A(151));for(var C=null,w=null,S=m,I=m=0,O=null,P=g.next();S!==null&&!P.done;I++,P=g.next()){S.index>I?(O=S,S=null):O=S.sibling;var X=p(c,S,P.value,k);if(X===null){S===null&&(S=O);break}e&&S&&X.alternate===null&&t(c,S),m=n(X,m,I),w===null?C=X:w.sibling=X,w=X,S=O}if(P.done)return a(c,S),ie&&ro(c,I),C;if(S===null){for(;!P.done;I++,P=g.next())P=f(c,P.value,k),P!==null&&(m=n(P,m,I),w===null?C=P:w.sibling=P,w=P);return ie&&ro(c,I),C}for(S=o(S);!P.done;I++,P=g.next())P=h(S,c,I,P.value,k),P!==null&&(e&&P.alternate!==null&&S.delete(P.key===null?I:P.key),m=n(P,m,I),w===null?C=P:w.sibling=P,w=P);return e&&S.forEach(function(pe){return t(c,pe)}),ie&&ro(c,I),C}function x(c,m,g,k){if(typeof g=="object"&&g!==null&&g.type===ln&&g.key===null&&(g=g.props.children),typeof g=="object"&&g!==null){switch(g.$$typeof){case Ai:e:{for(var C=g.key;m!==null;){if(m.key===C){if(C=g.type,C===ln){if(m.tag===7){a(c,m.sibling),k=r(m,g.props.children),k.return=c,c=k;break e}}else if(m.elementType===C||typeof C=="object"&&C!==null&&C.$$typeof===wo&&gr(C)===m.type){a(c,m.sibling),k=r(m,g.props),Os(k,g),k.return=c,c=k;break e}a(c,m);break}else t(c,m);m=m.sibling}g.type===ln?(k=br(g.props.children,c.mode,k,g.key),k.return=c,c=k):(k=Yi(g.type,g.key,g.props,null,c.mode,k),Os(k,g),k.return=c,c=k)}return s(c);case _s:e:{for(C=g.key;m!==null;){if(m.key===C)if(m.tag===4&&m.stateNode.containerInfo===g.containerInfo&&m.stateNode.implementation===g.implementation){a(c,m.sibling),k=r(m,g.children||[]),k.return=c,c=k;break e}else{a(c,m);break}else t(c,m);m=m.sibling}k=Cd(g,c.mode,k),k.return=c,c=k}return s(c);case wo:return g=gr(g),x(c,m,g,k)}if(qs(g))return b(c,m,g,k);if(Rs(g)){if(C=Rs(g),typeof C!="function")throw Error(A(150));return g=C.call(g),y(c,m,g,k)}if(typeof g.then=="function")return x(c,m,_i(g),k);if(g.$$typeof===so)return x(c,m,Bi(c,g),k);qi(c,g)}return typeof g=="string"&&g!==""||typeof g=="number"||typeof g=="bigint"?(g=""+g,m!==null&&m.tag===6?(a(c,m.sibling),k=r(m,g),k.return=c,c=k):(a(c,m),k=Ld(g,c.mode,k),k.return=c,c=k),s(c)):a(c,m)}return function(c,m,g,k){try{sl=0;var C=x(c,m,g,k);return Cn=null,C}catch(S){if(S===Hn||S===Hu)throw S;var w=aa(29,S,null,c.mode);return w.lanes=k,w.return=c,w}finally{}}}var Ir=wv(!0),Av=wv(!1),Ao=!1;function lm(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function pf(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function Uo(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function zo(e,t,a){var o=e.updateQueue;if(o===null)return null;if(o=o.shared,(fe&2)!==0){var r=o.pending;return r===null?t.next=t:(t.next=r.next,r.next=t),o.pending=t,t=fu(e),vv(e,null,a),t}return zu(e,o,t,a),fu(e)}function js(e,t,a){if(t=t.updateQueue,t!==null&&(t=t.shared,(a&4194048)!==0)){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,jy(e,a)}}function wd(e,t){var a=e.updateQueue,o=e.alternate;if(o!==null&&(o=o.updateQueue,a===o)){var r=null,n=null;if(a=a.firstBaseUpdate,a!==null){do{var s={lane:a.lane,tag:a.tag,payload:a.payload,callback:null,next:null};n===null?r=n=s:n=n.next=s,a=a.next}while(a!==null);n===null?r=n=t:n=n.next=t}else r=n=t;a={baseState:o.baseState,firstBaseUpdate:r,lastBaseUpdate:n,shared:o.shared,callbacks:o.callbacks},e.updateQueue=a;return}e=a.lastBaseUpdate,e===null?a.firstBaseUpdate=t:e.next=t,a.lastBaseUpdate=t}var hf=!1;function Xs(){if(hf){var e=Ln;if(e!==null)throw e}}function Qs(e,t,a,o){hf=!1;var r=e.updateQueue;Ao=!1;var n=r.firstBaseUpdate,s=r.lastBaseUpdate,l=r.shared.pending;if(l!==null){r.shared.pending=null;var i=l,u=i.next;i.next=null,s===null?n=u:s.next=u,s=i;var d=e.alternate;d!==null&&(d=d.updateQueue,l=d.lastBaseUpdate,l!==s&&(l===null?d.firstBaseUpdate=u:l.next=u,d.lastBaseUpdate=i))}if(n!==null){var f=r.baseState;s=0,d=u=i=null,l=n;do{var p=l.lane&-536870913,h=p!==l.lane;if(h?(ne&p)===p:(o&p)===p){p!==0&&p===En&&(hf=!0),d!==null&&(d=d.next={lane:0,tag:l.tag,payload:l.payload,callback:null,next:null});e:{var b=e,y=l;p=t;var x=a;switch(y.tag){case 1:if(b=y.payload,typeof b=="function"){f=b.call(x,f,p);break e}f=b;break e;case 3:b.flags=b.flags&-65537|128;case 0:if(b=y.payload,p=typeof b=="function"?b.call(x,f,p):b,p==null)break e;f=Be({},f,p);break e;case 2:Ao=!0}}p=l.callback,p!==null&&(e.flags|=64,h&&(e.flags|=8192),h=r.callbacks,h===null?r.callbacks=[p]:h.push(p))}else h={lane:p,tag:l.tag,payload:l.payload,callback:l.callback,next:null},d===null?(u=d=h,i=f):d=d.next=h,s|=p;if(l=l.next,l===null){if(l=r.shared.pending,l===null)break;h=l,l=h.next,h.next=null,r.lastBaseUpdate=h,r.shared.pending=null}}while(!0);d===null&&(i=f),r.baseState=i,r.firstBaseUpdate=u,r.lastBaseUpdate=d,n===null&&(r.shared.lanes=0),Yo|=s,e.lanes=s,e.memoizedState=f}}function Tv(e,t){if(typeof e!="function")throw Error(A(191,e));e.call(t)}function Rv(e,t){var a=e.callbacks;if(a!==null)for(e.callbacks=null,e=0;e<a.length;e++)Tv(a[e],t)}var On=ja(null),gu=ja(0);function Ng(e,t){e=yo,Te(gu,e),Te(On,t),yo=e|t.baseLanes}function gf(){Te(gu,yo),Te(On,On.current)}function im(){yo=gu.current,kt(On),kt(gu)}var ua=ja(null),ka=null;function Ro(e){var t=e.alternate;Te(Ke,Ke.current&1),Te(ua,e),ka===null&&(t===null||On.current!==null||t.memoizedState!==null)&&(ka=e)}function yf(e){Te(Ke,Ke.current),Te(ua,e),ka===null&&(ka=e)}function Ev(e){e.tag===22?(Te(Ke,Ke.current),Te(ua,e),ka===null&&(ka=e)):Eo(e)}function Eo(){Te(Ke,Ke.current),Te(ua,ua.current)}function ta(e){kt(ua),ka===e&&(ka=null),kt(Ke)}var Ke=ja(0);function yu(e){for(var t=e;t!==null;){if(t.tag===13){var a=t.memoizedState;if(a!==null&&(a=a.dehydrated,a===null||_f(a)||qf(a)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var po=0,K=null,Se=null,$e=null,vu=!1,In=!1,wr=!1,bu=0,ll=0,wn=null,oI=0;function je(){throw Error(A(321))}function um(e,t){if(t===null)return!1;for(var a=0;a<t.length&&a<e.length;a++)if(!ia(e[a],t[a]))return!1;return!0}function cm(e,t,a,o,r,n){return po=n,K=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,j.H=e===null||e.memoizedState===null?lb:xm,wr=!1,n=a(o,r),wr=!1,In&&(n=Dv(t,a,o,r)),Ov(e),n}function Ov(e){j.H=il;var t=Se!==null&&Se.next!==null;if(po=0,$e=Se=K=null,vu=!1,ll=0,wn=null,t)throw Error(A(300));e===null||at||(e=e.dependencies,e!==null&&pu(e)&&(at=!0))}function Dv(e,t,a,o){K=e;var r=0;do{if(In&&(wn=null),ll=0,In=!1,25<=r)throw Error(A(301));if(r+=1,$e=Se=null,e.updateQueue!=null){var n=e.updateQueue;n.lastEffect=null,n.events=null,n.stores=null,n.memoCache!=null&&(n.memoCache.index=0)}j.H=ib,n=t(a,o)}while(In);return n}function rI(){var e=j.H,t=e.useState()[0];return t=typeof t.then=="function"?xl(t):t,e=e.useState()[0],(Se!==null?Se.memoizedState:null)!==e&&(K.flags|=1024),t}function dm(){var e=bu!==0;return bu=0,e}function fm(e,t,a){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~a}function mm(e){if(vu){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}vu=!1}po=0,$e=Se=K=null,In=!1,ll=bu=0,wn=null}function Bt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return $e===null?K.memoizedState=$e=e:$e=$e.next=e,$e}function Ze(){if(Se===null){var e=K.alternate;e=e!==null?e.memoizedState:null}else e=Se.next;var t=$e===null?K.memoizedState:$e.next;if(t!==null)$e=t,Se=e;else{if(e===null)throw K.alternate===null?Error(A(467)):Error(A(310));Se=e,e={memoizedState:Se.memoizedState,baseState:Se.baseState,baseQueue:Se.baseQueue,queue:Se.queue,next:null},$e===null?K.memoizedState=$e=e:$e=$e.next=e}return $e}function Fu(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function xl(e){var t=ll;return ll+=1,wn===null&&(wn=[]),e=Iv(wn,e,t),t=K,($e===null?t.memoizedState:$e.next)===null&&(t=t.alternate,j.H=t===null||t.memoizedState===null?lb:xm),e}function Gu(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return xl(e);if(e.$$typeof===so)return It(e)}throw Error(A(438,String(e)))}function pm(e){var t=null,a=K.updateQueue;if(a!==null&&(t=a.memoCache),t==null){var o=K.alternate;o!==null&&(o=o.updateQueue,o!==null&&(o=o.memoCache,o!=null&&(t={data:o.data.map(function(r){return r.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),a===null&&(a=Fu(),K.updateQueue=a),a.memoCache=t,a=t.data[t.index],a===void 0)for(a=t.data[t.index]=Array(e),o=0;o<e;o++)a[o]=GL;return t.index++,a}function ho(e,t){return typeof t=="function"?t(e):t}function Zi(e){var t=Ze();return hm(t,Se,e)}function hm(e,t,a){var o=e.queue;if(o===null)throw Error(A(311));o.lastRenderedReducer=a;var r=e.baseQueue,n=o.pending;if(n!==null){if(r!==null){var s=r.next;r.next=n.next,n.next=s}t.baseQueue=r=n,o.pending=null}if(n=e.baseState,r===null)e.memoizedState=n;else{t=r.next;var l=s=null,i=null,u=t,d=!1;do{var f=u.lane&-536870913;if(f!==u.lane?(ne&f)===f:(po&f)===f){var p=u.revertLane;if(p===0)i!==null&&(i=i.next={lane:0,revertLane:0,gesture:null,action:u.action,hasEagerState:u.hasEagerState,eagerState:u.eagerState,next:null}),f===En&&(d=!0);else if((po&p)===p){u=u.next,p===En&&(d=!0);continue}else f={lane:0,revertLane:u.revertLane,gesture:null,action:u.action,hasEagerState:u.hasEagerState,eagerState:u.eagerState,next:null},i===null?(l=i=f,s=n):i=i.next=f,K.lanes|=p,Yo|=p;f=u.action,wr&&a(n,f),n=u.hasEagerState?u.eagerState:a(n,f)}else p={lane:f,revertLane:u.revertLane,gesture:u.gesture,action:u.action,hasEagerState:u.hasEagerState,eagerState:u.eagerState,next:null},i===null?(l=i=p,s=n):i=i.next=p,K.lanes|=f,Yo|=f;u=u.next}while(u!==null&&u!==t);if(i===null?s=n:i.next=l,!ia(n,e.memoizedState)&&(at=!0,d&&(a=Ln,a!==null)))throw a;e.memoizedState=n,e.baseState=s,e.baseQueue=i,o.lastRenderedState=n}return r===null&&(o.lanes=0),[e.memoizedState,o.dispatch]}function Ad(e){var t=Ze(),a=t.queue;if(a===null)throw Error(A(311));a.lastRenderedReducer=e;var o=a.dispatch,r=a.pending,n=t.memoizedState;if(r!==null){a.pending=null;var s=r=r.next;do n=e(n,s.action),s=s.next;while(s!==r);ia(n,t.memoizedState)||(at=!0),t.memoizedState=n,t.baseQueue===null&&(t.baseState=n),a.lastRenderedState=n}return[n,o]}function Pv(e,t,a){var o=K,r=Ze(),n=ie;if(n){if(a===void 0)throw Error(A(407));a=a()}else a=t();var s=!ia((Se||r).memoizedState,a);if(s&&(r.memoizedState=a,at=!0),r=r.queue,gm(_v.bind(null,o,r,e),[e]),r.getSnapshot!==t||s||$e!==null&&$e.memoizedState.tag&1){if(o.flags|=2048,Dn(9,{destroy:void 0},Bv.bind(null,o,r,a,t),null),Ae===null)throw Error(A(349));n||(po&127)!==0||Mv(o,t,a)}return a}function Mv(e,t,a){e.flags|=16384,e={getSnapshot:t,value:a},t=K.updateQueue,t===null?(t=Fu(),K.updateQueue=t,t.stores=[e]):(a=t.stores,a===null?t.stores=[e]:a.push(e))}function Bv(e,t,a,o){t.value=a,t.getSnapshot=o,qv(t)&&Nv(e)}function _v(e,t,a){return a(function(){qv(t)&&Nv(e)})}function qv(e){var t=e.getSnapshot;e=e.value;try{var a=t();return!ia(e,a)}catch{return!0}}function Nv(e){var t=Or(e,2);t!==null&&Gt(t,e,2)}function vf(e){var t=Bt();if(typeof e=="function"){var a=e;if(e=a(),wr){Do(!0);try{a()}finally{Do(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:ho,lastRenderedState:e},t}function Uv(e,t,a,o){return e.baseState=a,hm(e,Se,typeof o=="function"?o:ho)}function nI(e,t,a,o,r){if(ju(e))throw Error(A(485));if(e=t.action,e!==null){var n={payload:r,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(s){n.listeners.push(s)}};j.T!==null?a(!0):n.isTransition=!1,o(n),a=t.pending,a===null?(n.next=t.pending=n,zv(t,n)):(n.next=a.next,t.pending=a.next=n)}}function zv(e,t){var a=t.action,o=t.payload,r=e.state;if(t.isTransition){var n=j.T,s={};j.T=s;try{var l=a(r,o),i=j.S;i!==null&&i(s,l),Ug(e,t,l)}catch(u){bf(e,t,u)}finally{n!==null&&s.types!==null&&(n.types=s.types),j.T=n}}else try{n=a(r,o),Ug(e,t,n)}catch(u){bf(e,t,u)}}function Ug(e,t,a){a!==null&&typeof a=="object"&&typeof a.then=="function"?a.then(function(o){zg(e,t,o)},function(o){return bf(e,t,o)}):zg(e,t,a)}function zg(e,t,a){t.status="fulfilled",t.value=a,Hv(t),e.state=a,t=e.pending,t!==null&&(a=t.next,a===t?e.pending=null:(a=a.next,t.next=a,zv(e,a)))}function bf(e,t,a){var o=e.pending;if(e.pending=null,o!==null){o=o.next;do t.status="rejected",t.reason=a,Hv(t),t=t.next;while(t!==o)}e.action=null}function Hv(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Fv(e,t){return t}function Hg(e,t){if(ie){var a=Ae.formState;if(a!==null){e:{var o=K;if(ie){if(Me){t:{for(var r=Me,n=ba;r.nodeType!==8;){if(!n){r=null;break t}if(r=xa(r.nextSibling),r===null){r=null;break t}}n=r.data,r=n==="F!"||n==="F"?r:null}if(r){Me=xa(r.nextSibling),o=r.data==="F!";break e}}Qo(o)}o=!1}o&&(t=a[0])}}return a=Bt(),a.memoizedState=a.baseState=t,o={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Fv,lastRenderedState:t},a.queue=o,a=rb.bind(null,K,o),o.dispatch=a,o=vf(!1),n=km.bind(null,K,!1,o.queue),o=Bt(),r={state:t,dispatch:null,action:e,pending:null},o.queue=r,a=nI.bind(null,K,r,n,a),r.dispatch=a,o.memoizedState=e,[t,a,!1]}function Fg(e){var t=Ze();return Gv(t,Se,e)}function Gv(e,t,a){if(t=hm(e,t,Fv)[0],e=Zi(ho)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var o=xl(t)}catch(s){throw s===Hn?Hu:s}else o=t;t=Ze();var r=t.queue,n=r.dispatch;return a!==t.memoizedState&&(K.flags|=2048,Dn(9,{destroy:void 0},sI.bind(null,r,a),null)),[o,n,e]}function sI(e,t){e.action=t}function Gg(e){var t=Ze(),a=Se;if(a!==null)return Gv(t,a,e);Ze(),t=t.memoizedState,a=Ze();var o=a.queue.dispatch;return a.memoizedState=e,[t,o,!1]}function Dn(e,t,a,o){return e={tag:e,create:a,deps:o,inst:t,next:null},t=K.updateQueue,t===null&&(t=Fu(),K.updateQueue=t),a=t.lastEffect,a===null?t.lastEffect=e.next=e:(o=a.next,a.next=e,e.next=o,t.lastEffect=e),e}function Vv(){return Ze().memoizedState}function Ji(e,t,a,o){var r=Bt();K.flags|=e,r.memoizedState=Dn(1|t,{destroy:void 0},a,o===void 0?null:o)}function Vu(e,t,a,o){var r=Ze();o=o===void 0?null:o;var n=r.memoizedState.inst;Se!==null&&o!==null&&um(o,Se.memoizedState.deps)?r.memoizedState=Dn(t,n,a,o):(K.flags|=e,r.memoizedState=Dn(1|t,n,a,o))}function Vg(e,t){Ji(8390656,8,e,t)}function gm(e,t){Vu(2048,8,e,t)}function lI(e){K.flags|=4;var t=K.updateQueue;if(t===null)t=Fu(),K.updateQueue=t,t.events=[e];else{var a=t.events;a===null?t.events=[e]:a.push(e)}}function jv(e){var t=Ze().memoizedState;return lI({ref:t,nextImpl:e}),function(){if((fe&2)!==0)throw Error(A(440));return t.impl.apply(void 0,arguments)}}function Xv(e,t){return Vu(4,2,e,t)}function Qv(e,t){return Vu(4,4,e,t)}function Wv(e,t){if(typeof t=="function"){e=e();var a=t(e);return function(){typeof a=="function"?a():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function Yv(e,t,a){a=a!=null?a.concat([e]):null,Vu(4,4,Wv.bind(null,t,e),a)}function ym(){}function Kv(e,t){var a=Ze();t=t===void 0?null:t;var o=a.memoizedState;return t!==null&&um(t,o[1])?o[0]:(a.memoizedState=[e,t],e)}function Zv(e,t){var a=Ze();t=t===void 0?null:t;var o=a.memoizedState;if(t!==null&&um(t,o[1]))return o[0];if(o=e(),wr){Do(!0);try{e()}finally{Do(!1)}}return a.memoizedState=[o,t],o}function vm(e,t,a){return a===void 0||(po&1073741824)!==0&&(ne&261930)===0?e.memoizedState=t:(e.memoizedState=a,e=Ub(),K.lanes|=e,Yo|=e,a)}function Jv(e,t,a,o){return ia(a,t)?a:On.current!==null?(e=vm(e,a,o),ia(e,t)||(at=!0),e):(po&42)===0||(po&1073741824)!==0&&(ne&261930)===0?(at=!0,e.memoizedState=a):(e=Ub(),K.lanes|=e,Yo|=e,t)}function $v(e,t,a,o,r){var n=me.p;me.p=n!==0&&8>n?n:8;var s=j.T,l={};j.T=l,km(e,!1,t,a);try{var i=r(),u=j.S;if(u!==null&&u(l,i),i!==null&&typeof i=="object"&&typeof i.then=="function"){var d=aI(i,o);Ws(e,t,d,la(e))}else Ws(e,t,o,la(e))}catch(f){Ws(e,t,{then:function(){},status:"rejected",reason:f},la())}finally{me.p=n,s!==null&&l.types!==null&&(s.types=l.types),j.T=s}}function iI(){}function kf(e,t,a,o){if(e.tag!==5)throw Error(A(476));var r=eb(e).queue;$v(e,r,t,vr,a===null?iI:function(){return tb(e),a(o)})}function eb(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:vr,baseState:vr,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:ho,lastRenderedState:vr},next:null};var a={};return t.next={memoizedState:a,baseState:a,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:ho,lastRenderedState:a},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function tb(e){var t=eb(e);t.next===null&&(t=e.alternate.memoizedState),Ws(e,t.next.queue,{},la())}function bm(){return It(dl)}function ab(){return Ze().memoizedState}function ob(){return Ze().memoizedState}function uI(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var a=la();e=Uo(a);var o=zo(t,e,a);o!==null&&(Gt(o,t,a),js(o,t,a)),t={cache:rm()},e.payload=t;return}t=t.return}}function cI(e,t,a){var o=la();a={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},ju(e)?nb(t,a):(a=em(e,t,a,o),a!==null&&(Gt(a,e,o),sb(a,t,o)))}function rb(e,t,a){var o=la();Ws(e,t,a,o)}function Ws(e,t,a,o){var r={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null};if(ju(e))nb(t,r);else{var n=e.alternate;if(e.lanes===0&&(n===null||n.lanes===0)&&(n=t.lastRenderedReducer,n!==null))try{var s=t.lastRenderedState,l=n(s,a);if(r.hasEagerState=!0,r.eagerState=l,ia(l,s))return zu(e,t,r,0),Ae===null&&Uu(),!1}catch{}finally{}if(a=em(e,t,r,o),a!==null)return Gt(a,e,o),sb(a,t,o),!0}return!1}function km(e,t,a,o){if(o={lane:2,revertLane:Rm(),gesture:null,action:o,hasEagerState:!1,eagerState:null,next:null},ju(e)){if(t)throw Error(A(479))}else t=em(e,a,o,2),t!==null&&Gt(t,e,2)}function ju(e){var t=e.alternate;return e===K||t!==null&&t===K}function nb(e,t){In=vu=!0;var a=e.pending;a===null?t.next=t:(t.next=a.next,a.next=t),e.pending=t}function sb(e,t,a){if((a&4194048)!==0){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,jy(e,a)}}var il={readContext:It,use:Gu,useCallback:je,useContext:je,useEffect:je,useImperativeHandle:je,useLayoutEffect:je,useInsertionEffect:je,useMemo:je,useReducer:je,useRef:je,useState:je,useDebugValue:je,useDeferredValue:je,useTransition:je,useSyncExternalStore:je,useId:je,useHostTransitionStatus:je,useFormState:je,useActionState:je,useOptimistic:je,useMemoCache:je,useCacheRefresh:je};il.useEffectEvent=je;var lb={readContext:It,use:Gu,useCallback:function(e,t){return Bt().memoizedState=[e,t===void 0?null:t],e},useContext:It,useEffect:Vg,useImperativeHandle:function(e,t,a){a=a!=null?a.concat([e]):null,Ji(4194308,4,Wv.bind(null,t,e),a)},useLayoutEffect:function(e,t){return Ji(4194308,4,e,t)},useInsertionEffect:function(e,t){Ji(4,2,e,t)},useMemo:function(e,t){var a=Bt();t=t===void 0?null:t;var o=e();if(wr){Do(!0);try{e()}finally{Do(!1)}}return a.memoizedState=[o,t],o},useReducer:function(e,t,a){var o=Bt();if(a!==void 0){var r=a(t);if(wr){Do(!0);try{a(t)}finally{Do(!1)}}}else r=t;return o.memoizedState=o.baseState=r,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:r},o.queue=e,e=e.dispatch=cI.bind(null,K,e),[o.memoizedState,e]},useRef:function(e){var t=Bt();return e={current:e},t.memoizedState=e},useState:function(e){e=vf(e);var t=e.queue,a=rb.bind(null,K,t);return t.dispatch=a,[e.memoizedState,a]},useDebugValue:ym,useDeferredValue:function(e,t){var a=Bt();return vm(a,e,t)},useTransition:function(){var e=vf(!1);return e=$v.bind(null,K,e.queue,!0,!1),Bt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,a){var o=K,r=Bt();if(ie){if(a===void 0)throw Error(A(407));a=a()}else{if(a=t(),Ae===null)throw Error(A(349));(ne&127)!==0||Mv(o,t,a)}r.memoizedState=a;var n={value:a,getSnapshot:t};return r.queue=n,Vg(_v.bind(null,o,n,e),[e]),o.flags|=2048,Dn(9,{destroy:void 0},Bv.bind(null,o,n,a,t),null),a},useId:function(){var e=Bt(),t=Ae.identifierPrefix;if(ie){var a=Fa,o=Ha;a=(o&~(1<<32-sa(o)-1)).toString(32)+a,t="_"+t+"R_"+a,a=bu++,0<a&&(t+="H"+a.toString(32)),t+="_"}else a=oI++,t="_"+t+"r_"+a.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:bm,useFormState:Hg,useActionState:Hg,useOptimistic:function(e){var t=Bt();t.memoizedState=t.baseState=e;var a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=a,t=km.bind(null,K,!0,a),a.dispatch=t,[e,t]},useMemoCache:pm,useCacheRefresh:function(){return Bt().memoizedState=uI.bind(null,K)},useEffectEvent:function(e){var t=Bt(),a={impl:e};return t.memoizedState=a,function(){if((fe&2)!==0)throw Error(A(440));return a.impl.apply(void 0,arguments)}}},xm={readContext:It,use:Gu,useCallback:Kv,useContext:It,useEffect:gm,useImperativeHandle:Yv,useInsertionEffect:Xv,useLayoutEffect:Qv,useMemo:Zv,useReducer:Zi,useRef:Vv,useState:function(){return Zi(ho)},useDebugValue:ym,useDeferredValue:function(e,t){var a=Ze();return Jv(a,Se.memoizedState,e,t)},useTransition:function(){var e=Zi(ho)[0],t=Ze().memoizedState;return[typeof e=="boolean"?e:xl(e),t]},useSyncExternalStore:Pv,useId:ab,useHostTransitionStatus:bm,useFormState:Fg,useActionState:Fg,useOptimistic:function(e,t){var a=Ze();return Uv(a,Se,e,t)},useMemoCache:pm,useCacheRefresh:ob};xm.useEffectEvent=jv;var ib={readContext:It,use:Gu,useCallback:Kv,useContext:It,useEffect:gm,useImperativeHandle:Yv,useInsertionEffect:Xv,useLayoutEffect:Qv,useMemo:Zv,useReducer:Ad,useRef:Vv,useState:function(){return Ad(ho)},useDebugValue:ym,useDeferredValue:function(e,t){var a=Ze();return Se===null?vm(a,e,t):Jv(a,Se.memoizedState,e,t)},useTransition:function(){var e=Ad(ho)[0],t=Ze().memoizedState;return[typeof e=="boolean"?e:xl(e),t]},useSyncExternalStore:Pv,useId:ab,useHostTransitionStatus:bm,useFormState:Gg,useActionState:Gg,useOptimistic:function(e,t){var a=Ze();return Se!==null?Uv(a,Se,e,t):(a.baseState=e,[e,a.queue.dispatch])},useMemoCache:pm,useCacheRefresh:ob};ib.useEffectEvent=jv;function Td(e,t,a,o){t=e.memoizedState,a=a(o,t),a=a==null?t:Be({},t,a),e.memoizedState=a,e.lanes===0&&(e.updateQueue.baseState=a)}var xf={enqueueSetState:function(e,t,a){e=e._reactInternals;var o=la(),r=Uo(o);r.payload=t,a!=null&&(r.callback=a),t=zo(e,r,o),t!==null&&(Gt(t,e,o),js(t,e,o))},enqueueReplaceState:function(e,t,a){e=e._reactInternals;var o=la(),r=Uo(o);r.tag=1,r.payload=t,a!=null&&(r.callback=a),t=zo(e,r,o),t!==null&&(Gt(t,e,o),js(t,e,o))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var a=la(),o=Uo(a);o.tag=2,t!=null&&(o.callback=t),t=zo(e,o,a),t!==null&&(Gt(t,e,a),js(t,e,a))}};function jg(e,t,a,o,r,n,s){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(o,n,s):t.prototype&&t.prototype.isPureReactComponent?!ol(a,o)||!ol(r,n):!0}function Xg(e,t,a,o){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(a,o),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(a,o),t.state!==e&&xf.enqueueReplaceState(t,t.state,null)}function Ar(e,t){var a=t;if("ref"in t){a={};for(var o in t)o!=="ref"&&(a[o]=t[o])}if(e=e.defaultProps){a===t&&(a=Be({},a));for(var r in e)a[r]===void 0&&(a[r]=e[r])}return a}function ub(e){du(e)}function cb(e){console.error(e)}function db(e){du(e)}function ku(e,t){try{var a=e.onUncaughtError;a(t.value,{componentStack:t.stack})}catch(o){setTimeout(function(){throw o})}}function Qg(e,t,a){try{var o=e.onCaughtError;o(a.value,{componentStack:a.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(r){setTimeout(function(){throw r})}}function Sf(e,t,a){return a=Uo(a),a.tag=3,a.payload={element:null},a.callback=function(){ku(e,t)},a}function fb(e){return e=Uo(e),e.tag=3,e}function mb(e,t,a,o){var r=a.type.getDerivedStateFromError;if(typeof r=="function"){var n=o.value;e.payload=function(){return r(n)},e.callback=function(){Qg(t,a,o)}}var s=a.stateNode;s!==null&&typeof s.componentDidCatch=="function"&&(e.callback=function(){Qg(t,a,o),typeof r!="function"&&(Ho===null?Ho=new Set([this]):Ho.add(this));var l=o.stack;this.componentDidCatch(o.value,{componentStack:l!==null?l:""})})}function dI(e,t,a,o,r){if(a.flags|=32768,o!==null&&typeof o=="object"&&typeof o.then=="function"){if(t=a.alternate,t!==null&&zn(t,a,r,!0),a=ua.current,a!==null){switch(a.tag){case 31:case 13:return ka===null?Iu():a.alternate===null&&Xe===0&&(Xe=3),a.flags&=-257,a.flags|=65536,a.lanes=r,o===hu?a.flags|=16384:(t=a.updateQueue,t===null?a.updateQueue=new Set([o]):t.add(o),Ud(e,o,r)),!1;case 22:return a.flags|=65536,o===hu?a.flags|=16384:(t=a.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([o])},a.updateQueue=t):(a=t.retryQueue,a===null?t.retryQueue=new Set([o]):a.add(o)),Ud(e,o,r)),!1}throw Error(A(435,a.tag))}return Ud(e,o,r),Iu(),!1}if(ie)return t=ua.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=r,o!==uf&&(e=Error(A(422),{cause:o}),nl(va(e,a)))):(o!==uf&&(t=Error(A(423),{cause:o}),nl(va(t,a))),e=e.current.alternate,e.flags|=65536,r&=-r,e.lanes|=r,o=va(o,a),r=Sf(e.stateNode,o,r),wd(e,r),Xe!==4&&(Xe=2)),!1;var n=Error(A(520),{cause:o});if(n=va(n,a),Zs===null?Zs=[n]:Zs.push(n),Xe!==4&&(Xe=2),t===null)return!0;o=va(o,a),a=t;do{switch(a.tag){case 3:return a.flags|=65536,e=r&-r,a.lanes|=e,e=Sf(a.stateNode,o,e),wd(a,e),!1;case 1:if(t=a.type,n=a.stateNode,(a.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||n!==null&&typeof n.componentDidCatch=="function"&&(Ho===null||!Ho.has(n))))return a.flags|=65536,r&=-r,a.lanes|=r,r=fb(r),mb(r,e,a,o),wd(a,r),!1}a=a.return}while(a!==null);return!1}var Sm=Error(A(461)),at=!1;function St(e,t,a,o){t.child=e===null?Av(t,null,a,o):Ir(t,e.child,a,o)}function Wg(e,t,a,o,r){a=a.render;var n=t.ref;if("ref"in o){var s={};for(var l in o)l!=="ref"&&(s[l]=o[l])}else s=o;return Cr(t),o=cm(e,t,a,s,n,r),l=dm(),e!==null&&!at?(fm(e,t,r),go(e,t,r)):(ie&&l&&am(t),t.flags|=1,St(e,t,o,r),t.child)}function Yg(e,t,a,o,r){if(e===null){var n=a.type;return typeof n=="function"&&!tm(n)&&n.defaultProps===void 0&&a.compare===null?(t.tag=15,t.type=n,pb(e,t,n,o,r)):(e=Yi(a.type,null,o,t,t.mode,r),e.ref=t.ref,e.return=t,t.child=e)}if(n=e.child,!Lm(e,r)){var s=n.memoizedProps;if(a=a.compare,a=a!==null?a:ol,a(s,o)&&e.ref===t.ref)return go(e,t,r)}return t.flags|=1,e=uo(n,o),e.ref=t.ref,e.return=t,t.child=e}function pb(e,t,a,o,r){if(e!==null){var n=e.memoizedProps;if(ol(n,o)&&e.ref===t.ref)if(at=!1,t.pendingProps=o=n,Lm(e,r))(e.flags&131072)!==0&&(at=!0);else return t.lanes=e.lanes,go(e,t,r)}return Lf(e,t,a,o,r)}function hb(e,t,a,o){var r=o.children,n=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),o.mode==="hidden"){if((t.flags&128)!==0){if(n=n!==null?n.baseLanes|a:a,e!==null){for(o=t.child=e.child,r=0;o!==null;)r=r|o.lanes|o.childLanes,o=o.sibling;o=r&~n}else o=0,t.child=null;return Kg(e,t,n,a,o)}if((a&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&Ki(t,n!==null?n.cachePool:null),n!==null?Ng(t,n):gf(),Ev(t);else return o=t.lanes=536870912,Kg(e,t,n!==null?n.baseLanes|a:a,a,o)}else n!==null?(Ki(t,n.cachePool),Ng(t,n),Eo(t),t.memoizedState=null):(e!==null&&Ki(t,null),gf(),Eo(t));return St(e,t,r,a),t.child}function Us(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function Kg(e,t,a,o,r){var n=nm();return n=n===null?null:{parent:tt._currentValue,pool:n},t.memoizedState={baseLanes:a,cachePool:n},e!==null&&Ki(t,null),gf(),Ev(t),e!==null&&zn(e,t,o,!0),t.childLanes=r,null}function $i(e,t){return t=xu({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function Zg(e,t,a){return Ir(t,e.child,null,a),e=$i(t,t.pendingProps),e.flags|=2,ta(t),t.memoizedState=null,e}function fI(e,t,a){var o=t.pendingProps,r=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(ie){if(o.mode==="hidden")return e=$i(t,o),t.lanes=536870912,Us(null,e);if(yf(t),(e=Me)?(e=lk(e,ba),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Xo!==null?{id:Ha,overflow:Fa}:null,retryLane:536870912,hydrationErrors:null},a=kv(e),a.return=t,t.child=a,Ct=t,Me=null)):e=null,e===null)throw Qo(t);return t.lanes=536870912,null}return $i(t,o)}var n=e.memoizedState;if(n!==null){var s=n.dehydrated;if(yf(t),r)if(t.flags&256)t.flags&=-257,t=Zg(e,t,a);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(A(558));else if(at||zn(e,t,a,!1),r=(a&e.childLanes)!==0,at||r){if(o=Ae,o!==null&&(s=Xy(o,a),s!==0&&s!==n.retryLane))throw n.retryLane=s,Or(e,s),Gt(o,e,s),Sm;Iu(),t=Zg(e,t,a)}else e=n.treeContext,Me=xa(s.nextSibling),Ct=t,ie=!0,No=null,ba=!1,e!==null&&Sv(t,e),t=$i(t,o),t.flags|=4096;return t}return e=uo(e.child,{mode:o.mode,children:o.children}),e.ref=t.ref,t.child=e,e.return=t,e}function eu(e,t){var a=t.ref;if(a===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof a!="function"&&typeof a!="object")throw Error(A(284));(e===null||e.ref!==a)&&(t.flags|=4194816)}}function Lf(e,t,a,o,r){return Cr(t),a=cm(e,t,a,o,void 0,r),o=dm(),e!==null&&!at?(fm(e,t,r),go(e,t,r)):(ie&&o&&am(t),t.flags|=1,St(e,t,a,r),t.child)}function Jg(e,t,a,o,r,n){return Cr(t),t.updateQueue=null,a=Dv(t,o,a,r),Ov(e),o=dm(),e!==null&&!at?(fm(e,t,n),go(e,t,n)):(ie&&o&&am(t),t.flags|=1,St(e,t,a,n),t.child)}function $g(e,t,a,o,r){if(Cr(t),t.stateNode===null){var n=gn,s=a.contextType;typeof s=="object"&&s!==null&&(n=It(s)),n=new a(o,n),t.memoizedState=n.state!==null&&n.state!==void 0?n.state:null,n.updater=xf,t.stateNode=n,n._reactInternals=t,n=t.stateNode,n.props=o,n.state=t.memoizedState,n.refs={},lm(t),s=a.contextType,n.context=typeof s=="object"&&s!==null?It(s):gn,n.state=t.memoizedState,s=a.getDerivedStateFromProps,typeof s=="function"&&(Td(t,a,s,o),n.state=t.memoizedState),typeof a.getDerivedStateFromProps=="function"||typeof n.getSnapshotBeforeUpdate=="function"||typeof n.UNSAFE_componentWillMount!="function"&&typeof n.componentWillMount!="function"||(s=n.state,typeof n.componentWillMount=="function"&&n.componentWillMount(),typeof n.UNSAFE_componentWillMount=="function"&&n.UNSAFE_componentWillMount(),s!==n.state&&xf.enqueueReplaceState(n,n.state,null),Qs(t,o,n,r),Xs(),n.state=t.memoizedState),typeof n.componentDidMount=="function"&&(t.flags|=4194308),o=!0}else if(e===null){n=t.stateNode;var l=t.memoizedProps,i=Ar(a,l);n.props=i;var u=n.context,d=a.contextType;s=gn,typeof d=="object"&&d!==null&&(s=It(d));var f=a.getDerivedStateFromProps;d=typeof f=="function"||typeof n.getSnapshotBeforeUpdate=="function",l=t.pendingProps!==l,d||typeof n.UNSAFE_componentWillReceiveProps!="function"&&typeof n.componentWillReceiveProps!="function"||(l||u!==s)&&Xg(t,n,o,s),Ao=!1;var p=t.memoizedState;n.state=p,Qs(t,o,n,r),Xs(),u=t.memoizedState,l||p!==u||Ao?(typeof f=="function"&&(Td(t,a,f,o),u=t.memoizedState),(i=Ao||jg(t,a,i,o,p,u,s))?(d||typeof n.UNSAFE_componentWillMount!="function"&&typeof n.componentWillMount!="function"||(typeof n.componentWillMount=="function"&&n.componentWillMount(),typeof n.UNSAFE_componentWillMount=="function"&&n.UNSAFE_componentWillMount()),typeof n.componentDidMount=="function"&&(t.flags|=4194308)):(typeof n.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=o,t.memoizedState=u),n.props=o,n.state=u,n.context=s,o=i):(typeof n.componentDidMount=="function"&&(t.flags|=4194308),o=!1)}else{n=t.stateNode,pf(e,t),s=t.memoizedProps,d=Ar(a,s),n.props=d,f=t.pendingProps,p=n.context,u=a.contextType,i=gn,typeof u=="object"&&u!==null&&(i=It(u)),l=a.getDerivedStateFromProps,(u=typeof l=="function"||typeof n.getSnapshotBeforeUpdate=="function")||typeof n.UNSAFE_componentWillReceiveProps!="function"&&typeof n.componentWillReceiveProps!="function"||(s!==f||p!==i)&&Xg(t,n,o,i),Ao=!1,p=t.memoizedState,n.state=p,Qs(t,o,n,r),Xs();var h=t.memoizedState;s!==f||p!==h||Ao||e!==null&&e.dependencies!==null&&pu(e.dependencies)?(typeof l=="function"&&(Td(t,a,l,o),h=t.memoizedState),(d=Ao||jg(t,a,d,o,p,h,i)||e!==null&&e.dependencies!==null&&pu(e.dependencies))?(u||typeof n.UNSAFE_componentWillUpdate!="function"&&typeof n.componentWillUpdate!="function"||(typeof n.componentWillUpdate=="function"&&n.componentWillUpdate(o,h,i),typeof n.UNSAFE_componentWillUpdate=="function"&&n.UNSAFE_componentWillUpdate(o,h,i)),typeof n.componentDidUpdate=="function"&&(t.flags|=4),typeof n.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof n.componentDidUpdate!="function"||s===e.memoizedProps&&p===e.memoizedState||(t.flags|=4),typeof n.getSnapshotBeforeUpdate!="function"||s===e.memoizedProps&&p===e.memoizedState||(t.flags|=1024),t.memoizedProps=o,t.memoizedState=h),n.props=o,n.state=h,n.context=i,o=d):(typeof n.componentDidUpdate!="function"||s===e.memoizedProps&&p===e.memoizedState||(t.flags|=4),typeof n.getSnapshotBeforeUpdate!="function"||s===e.memoizedProps&&p===e.memoizedState||(t.flags|=1024),o=!1)}return n=o,eu(e,t),o=(t.flags&128)!==0,n||o?(n=t.stateNode,a=o&&typeof a.getDerivedStateFromError!="function"?null:n.render(),t.flags|=1,e!==null&&o?(t.child=Ir(t,e.child,null,r),t.child=Ir(t,null,a,r)):St(e,t,a,r),t.memoizedState=n.state,e=t.child):e=go(e,t,r),e}function ey(e,t,a,o){return Lr(),t.flags|=256,St(e,t,a,o),t.child}var Rd={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Ed(e){return{baseLanes:e,cachePool:Cv()}}function Od(e,t,a){return e=e!==null?e.childLanes&~a:0,t&&(e|=oa),e}function gb(e,t,a){var o=t.pendingProps,r=!1,n=(t.flags&128)!==0,s;if((s=n)||(s=e!==null&&e.memoizedState===null?!1:(Ke.current&2)!==0),s&&(r=!0,t.flags&=-129),s=(t.flags&32)!==0,t.flags&=-33,e===null){if(ie){if(r?Ro(t):Eo(t),(e=Me)?(e=lk(e,ba),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Xo!==null?{id:Ha,overflow:Fa}:null,retryLane:536870912,hydrationErrors:null},a=kv(e),a.return=t,t.child=a,Ct=t,Me=null)):e=null,e===null)throw Qo(t);return qf(e)?t.lanes=32:t.lanes=536870912,null}var l=o.children;return o=o.fallback,r?(Eo(t),r=t.mode,l=xu({mode:"hidden",children:l},r),o=br(o,r,a,null),l.return=t,o.return=t,l.sibling=o,t.child=l,o=t.child,o.memoizedState=Ed(a),o.childLanes=Od(e,s,a),t.memoizedState=Rd,Us(null,o)):(Ro(t),Cf(t,l))}var i=e.memoizedState;if(i!==null&&(l=i.dehydrated,l!==null)){if(n)t.flags&256?(Ro(t),t.flags&=-257,t=Dd(e,t,a)):t.memoizedState!==null?(Eo(t),t.child=e.child,t.flags|=128,t=null):(Eo(t),l=o.fallback,r=t.mode,o=xu({mode:"visible",children:o.children},r),l=br(l,r,a,null),l.flags|=2,o.return=t,l.return=t,o.sibling=l,t.child=o,Ir(t,e.child,null,a),o=t.child,o.memoizedState=Ed(a),o.childLanes=Od(e,s,a),t.memoizedState=Rd,t=Us(null,o));else if(Ro(t),qf(l)){if(s=l.nextSibling&&l.nextSibling.dataset,s)var u=s.dgst;s=u,o=Error(A(419)),o.stack="",o.digest=s,nl({value:o,source:null,stack:null}),t=Dd(e,t,a)}else if(at||zn(e,t,a,!1),s=(a&e.childLanes)!==0,at||s){if(s=Ae,s!==null&&(o=Xy(s,a),o!==0&&o!==i.retryLane))throw i.retryLane=o,Or(e,o),Gt(s,e,o),Sm;_f(l)||Iu(),t=Dd(e,t,a)}else _f(l)?(t.flags|=192,t.child=e.child,t=null):(e=i.treeContext,Me=xa(l.nextSibling),Ct=t,ie=!0,No=null,ba=!1,e!==null&&Sv(t,e),t=Cf(t,o.children),t.flags|=4096);return t}return r?(Eo(t),l=o.fallback,r=t.mode,i=e.child,u=i.sibling,o=uo(i,{mode:"hidden",children:o.children}),o.subtreeFlags=i.subtreeFlags&65011712,u!==null?l=uo(u,l):(l=br(l,r,a,null),l.flags|=2),l.return=t,o.return=t,o.sibling=l,t.child=o,Us(null,o),o=t.child,l=e.child.memoizedState,l===null?l=Ed(a):(r=l.cachePool,r!==null?(i=tt._currentValue,r=r.parent!==i?{parent:i,pool:i}:r):r=Cv(),l={baseLanes:l.baseLanes|a,cachePool:r}),o.memoizedState=l,o.childLanes=Od(e,s,a),t.memoizedState=Rd,Us(e.child,o)):(Ro(t),a=e.child,e=a.sibling,a=uo(a,{mode:"visible",children:o.children}),a.return=t,a.sibling=null,e!==null&&(s=t.deletions,s===null?(t.deletions=[e],t.flags|=16):s.push(e)),t.child=a,t.memoizedState=null,a)}function Cf(e,t){return t=xu({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function xu(e,t){return e=aa(22,e,null,t),e.lanes=0,e}function Dd(e,t,a){return Ir(t,e.child,null,a),e=Cf(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function ty(e,t,a){e.lanes|=t;var o=e.alternate;o!==null&&(o.lanes|=t),df(e.return,t,a)}function Pd(e,t,a,o,r,n){var s=e.memoizedState;s===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:o,tail:a,tailMode:r,treeForkCount:n}:(s.isBackwards=t,s.rendering=null,s.renderingStartTime=0,s.last=o,s.tail=a,s.tailMode=r,s.treeForkCount=n)}function yb(e,t,a){var o=t.pendingProps,r=o.revealOrder,n=o.tail;o=o.children;var s=Ke.current,l=(s&2)!==0;if(l?(s=s&1|2,t.flags|=128):s&=1,Te(Ke,s),St(e,t,o,a),o=ie?rl:0,!l&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&ty(e,a,t);else if(e.tag===19)ty(e,a,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(r){case"forwards":for(a=t.child,r=null;a!==null;)e=a.alternate,e!==null&&yu(e)===null&&(r=a),a=a.sibling;a=r,a===null?(r=t.child,t.child=null):(r=a.sibling,a.sibling=null),Pd(t,!1,r,a,n,o);break;case"backwards":case"unstable_legacy-backwards":for(a=null,r=t.child,t.child=null;r!==null;){if(e=r.alternate,e!==null&&yu(e)===null){t.child=r;break}e=r.sibling,r.sibling=a,a=r,r=e}Pd(t,!0,a,null,n,o);break;case"together":Pd(t,!1,null,null,void 0,o);break;default:t.memoizedState=null}return t.child}function go(e,t,a){if(e!==null&&(t.dependencies=e.dependencies),Yo|=t.lanes,(a&t.childLanes)===0)if(e!==null){if(zn(e,t,a,!1),(a&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(A(153));if(t.child!==null){for(e=t.child,a=uo(e,e.pendingProps),t.child=a,a.return=t;e.sibling!==null;)e=e.sibling,a=a.sibling=uo(e,e.pendingProps),a.return=t;a.sibling=null}return t.child}function Lm(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&pu(e)))}function mI(e,t,a){switch(t.tag){case 3:lu(t,t.stateNode.containerInfo),To(t,tt,e.memoizedState.cache),Lr();break;case 27:case 5:Zd(t);break;case 4:lu(t,t.stateNode.containerInfo);break;case 10:To(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,yf(t),null;break;case 13:var o=t.memoizedState;if(o!==null)return o.dehydrated!==null?(Ro(t),t.flags|=128,null):(a&t.child.childLanes)!==0?gb(e,t,a):(Ro(t),e=go(e,t,a),e!==null?e.sibling:null);Ro(t);break;case 19:var r=(e.flags&128)!==0;if(o=(a&t.childLanes)!==0,o||(zn(e,t,a,!1),o=(a&t.childLanes)!==0),r){if(o)return yb(e,t,a);t.flags|=128}if(r=t.memoizedState,r!==null&&(r.rendering=null,r.tail=null,r.lastEffect=null),Te(Ke,Ke.current),o)break;return null;case 22:return t.lanes=0,hb(e,t,a,t.pendingProps);case 24:To(t,tt,e.memoizedState.cache)}return go(e,t,a)}function vb(e,t,a){if(e!==null)if(e.memoizedProps!==t.pendingProps)at=!0;else{if(!Lm(e,a)&&(t.flags&128)===0)return at=!1,mI(e,t,a);at=(e.flags&131072)!==0}else at=!1,ie&&(t.flags&1048576)!==0&&xv(t,rl,t.index);switch(t.lanes=0,t.tag){case 16:e:{var o=t.pendingProps;if(e=gr(t.elementType),t.type=e,typeof e=="function")tm(e)?(o=Ar(e,o),t.tag=1,t=$g(null,t,e,o,a)):(t.tag=0,t=Lf(null,t,e,o,a));else{if(e!=null){var r=e.$$typeof;if(r===Hf){t.tag=11,t=Wg(null,t,e,o,a);break e}else if(r===Ff){t.tag=14,t=Yg(null,t,e,o,a);break e}}throw t=Yd(e)||e,Error(A(306,t,""))}}return t;case 0:return Lf(e,t,t.type,t.pendingProps,a);case 1:return o=t.type,r=Ar(o,t.pendingProps),$g(e,t,o,r,a);case 3:e:{if(lu(t,t.stateNode.containerInfo),e===null)throw Error(A(387));o=t.pendingProps;var n=t.memoizedState;r=n.element,pf(e,t),Qs(t,o,null,a);var s=t.memoizedState;if(o=s.cache,To(t,tt,o),o!==n.cache&&ff(t,[tt],a,!0),Xs(),o=s.element,n.isDehydrated)if(n={element:o,isDehydrated:!1,cache:s.cache},t.updateQueue.baseState=n,t.memoizedState=n,t.flags&256){t=ey(e,t,o,a);break e}else if(o!==r){r=va(Error(A(424)),t),nl(r),t=ey(e,t,o,a);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(Me=xa(e.firstChild),Ct=t,ie=!0,No=null,ba=!0,a=Av(t,null,o,a),t.child=a;a;)a.flags=a.flags&-3|4096,a=a.sibling}else{if(Lr(),o===r){t=go(e,t,a);break e}St(e,t,o,a)}t=t.child}return t;case 26:return eu(e,t),e===null?(a=Ly(t.type,null,t.pendingProps,null))?t.memoizedState=a:ie||(a=t.type,e=t.pendingProps,o=Ru(qo.current).createElement(a),o[Lt]=t,o[Vt]=e,wt(o,a,e),bt(o),t.stateNode=o):t.memoizedState=Ly(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return Zd(t),e===null&&ie&&(o=t.stateNode=ik(t.type,t.pendingProps,qo.current),Ct=t,ba=!0,r=Me,Zo(t.type)?(Nf=r,Me=xa(o.firstChild)):Me=r),St(e,t,t.pendingProps.children,a),eu(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&ie&&((r=o=Me)&&(o=HI(o,t.type,t.pendingProps,ba),o!==null?(t.stateNode=o,Ct=t,Me=xa(o.firstChild),ba=!1,r=!0):r=!1),r||Qo(t)),Zd(t),r=t.type,n=t.pendingProps,s=e!==null?e.memoizedProps:null,o=n.children,Mf(r,n)?o=null:s!==null&&Mf(r,s)&&(t.flags|=32),t.memoizedState!==null&&(r=cm(e,t,rI,null,null,a),dl._currentValue=r),eu(e,t),St(e,t,o,a),t.child;case 6:return e===null&&ie&&((e=a=Me)&&(a=FI(a,t.pendingProps,ba),a!==null?(t.stateNode=a,Ct=t,Me=null,e=!0):e=!1),e||Qo(t)),null;case 13:return gb(e,t,a);case 4:return lu(t,t.stateNode.containerInfo),o=t.pendingProps,e===null?t.child=Ir(t,null,o,a):St(e,t,o,a),t.child;case 11:return Wg(e,t,t.type,t.pendingProps,a);case 7:return St(e,t,t.pendingProps,a),t.child;case 8:return St(e,t,t.pendingProps.children,a),t.child;case 12:return St(e,t,t.pendingProps.children,a),t.child;case 10:return o=t.pendingProps,To(t,t.type,o.value),St(e,t,o.children,a),t.child;case 9:return r=t.type._context,o=t.pendingProps.children,Cr(t),r=It(r),o=o(r),t.flags|=1,St(e,t,o,a),t.child;case 14:return Yg(e,t,t.type,t.pendingProps,a);case 15:return pb(e,t,t.type,t.pendingProps,a);case 19:return yb(e,t,a);case 31:return fI(e,t,a);case 22:return hb(e,t,a,t.pendingProps);case 24:return Cr(t),o=It(tt),e===null?(r=nm(),r===null&&(r=Ae,n=rm(),r.pooledCache=n,n.refCount++,n!==null&&(r.pooledCacheLanes|=a),r=n),t.memoizedState={parent:o,cache:r},lm(t),To(t,tt,r)):((e.lanes&a)!==0&&(pf(e,t),Qs(t,null,null,a),Xs()),r=e.memoizedState,n=t.memoizedState,r.parent!==o?(r={parent:o,cache:o},t.memoizedState=r,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=r),To(t,tt,o)):(o=n.cache,To(t,tt,o),o!==r.cache&&ff(t,[tt],a,!0))),St(e,t,t.pendingProps.children,a),t.child;case 29:throw t.pendingProps}throw Error(A(156,t.tag))}function eo(e){e.flags|=4}function Md(e,t,a,o,r){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(r&335544128)===r)if(e.stateNode.complete)e.flags|=8192;else if(Fb())e.flags|=8192;else throw xr=hu,sm}else e.flags&=-16777217}function ay(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!dk(t))if(Fb())e.flags|=8192;else throw xr=hu,sm}function Ni(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?Gy():536870912,e.lanes|=t,Pn|=t)}function Ds(e,t){if(!ie)switch(e.tailMode){case"hidden":t=e.tail;for(var a=null;t!==null;)t.alternate!==null&&(a=t),t=t.sibling;a===null?e.tail=null:a.sibling=null;break;case"collapsed":a=e.tail;for(var o=null;a!==null;)a.alternate!==null&&(o=a),a=a.sibling;o===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:o.sibling=null}}function Pe(e){var t=e.alternate!==null&&e.alternate.child===e.child,a=0,o=0;if(t)for(var r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags&65011712,o|=r.flags&65011712,r.return=e,r=r.sibling;else for(r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags,o|=r.flags,r.return=e,r=r.sibling;return e.subtreeFlags|=o,e.childLanes=a,t}function pI(e,t,a){var o=t.pendingProps;switch(om(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return Pe(t),null;case 1:return Pe(t),null;case 3:return a=t.stateNode,o=null,e!==null&&(o=e.memoizedState.cache),t.memoizedState.cache!==o&&(t.flags|=2048),co(tt),An(),a.pendingContext&&(a.context=a.pendingContext,a.pendingContext=null),(e===null||e.child===null)&&(on(t)?eo(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,Id())),Pe(t),null;case 26:var r=t.type,n=t.memoizedState;return e===null?(eo(t),n!==null?(Pe(t),ay(t,n)):(Pe(t),Md(t,r,null,o,a))):n?n!==e.memoizedState?(eo(t),Pe(t),ay(t,n)):(Pe(t),t.flags&=-16777217):(e=e.memoizedProps,e!==o&&eo(t),Pe(t),Md(t,r,e,o,a)),null;case 27:if(iu(t),a=qo.current,r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&eo(t);else{if(!o){if(t.stateNode===null)throw Error(A(166));return Pe(t),null}e=Va.current,on(t)?Og(t,e):(e=ik(r,o,a),t.stateNode=e,eo(t))}return Pe(t),null;case 5:if(iu(t),r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&eo(t);else{if(!o){if(t.stateNode===null)throw Error(A(166));return Pe(t),null}if(n=Va.current,on(t))Og(t,n);else{var s=Ru(qo.current);switch(n){case 1:n=s.createElementNS("http://www.w3.org/2000/svg",r);break;case 2:n=s.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;default:switch(r){case"svg":n=s.createElementNS("http://www.w3.org/2000/svg",r);break;case"math":n=s.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;case"script":n=s.createElement("div"),n.innerHTML="<script><\/script>",n=n.removeChild(n.firstChild);break;case"select":n=typeof o.is=="string"?s.createElement("select",{is:o.is}):s.createElement("select"),o.multiple?n.multiple=!0:o.size&&(n.size=o.size);break;default:n=typeof o.is=="string"?s.createElement(r,{is:o.is}):s.createElement(r)}}n[Lt]=t,n[Vt]=o;e:for(s=t.child;s!==null;){if(s.tag===5||s.tag===6)n.appendChild(s.stateNode);else if(s.tag!==4&&s.tag!==27&&s.child!==null){s.child.return=s,s=s.child;continue}if(s===t)break e;for(;s.sibling===null;){if(s.return===null||s.return===t)break e;s=s.return}s.sibling.return=s.return,s=s.sibling}t.stateNode=n;e:switch(wt(n,r,o),r){case"button":case"input":case"select":case"textarea":o=!!o.autoFocus;break e;case"img":o=!0;break e;default:o=!1}o&&eo(t)}}return Pe(t),Md(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,a),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==o&&eo(t);else{if(typeof o!="string"&&t.stateNode===null)throw Error(A(166));if(e=qo.current,on(t)){if(e=t.stateNode,a=t.memoizedProps,o=null,r=Ct,r!==null)switch(r.tag){case 27:case 5:o=r.memoizedProps}e[Lt]=t,e=!!(e.nodeValue===a||o!==null&&o.suppressHydrationWarning===!0||rk(e.nodeValue,a)),e||Qo(t,!0)}else e=Ru(e).createTextNode(o),e[Lt]=t,t.stateNode=e}return Pe(t),null;case 31:if(a=t.memoizedState,e===null||e.memoizedState!==null){if(o=on(t),a!==null){if(e===null){if(!o)throw Error(A(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(A(557));e[Lt]=t}else Lr(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Pe(t),e=!1}else a=Id(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=a),e=!0;if(!e)return t.flags&256?(ta(t),t):(ta(t),null);if((t.flags&128)!==0)throw Error(A(558))}return Pe(t),null;case 13:if(o=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(r=on(t),o!==null&&o.dehydrated!==null){if(e===null){if(!r)throw Error(A(318));if(r=t.memoizedState,r=r!==null?r.dehydrated:null,!r)throw Error(A(317));r[Lt]=t}else Lr(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Pe(t),r=!1}else r=Id(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=r),r=!0;if(!r)return t.flags&256?(ta(t),t):(ta(t),null)}return ta(t),(t.flags&128)!==0?(t.lanes=a,t):(a=o!==null,e=e!==null&&e.memoizedState!==null,a&&(o=t.child,r=null,o.alternate!==null&&o.alternate.memoizedState!==null&&o.alternate.memoizedState.cachePool!==null&&(r=o.alternate.memoizedState.cachePool.pool),n=null,o.memoizedState!==null&&o.memoizedState.cachePool!==null&&(n=o.memoizedState.cachePool.pool),n!==r&&(o.flags|=2048)),a!==e&&a&&(t.child.flags|=8192),Ni(t,t.updateQueue),Pe(t),null);case 4:return An(),e===null&&Em(t.stateNode.containerInfo),Pe(t),null;case 10:return co(t.type),Pe(t),null;case 19:if(kt(Ke),o=t.memoizedState,o===null)return Pe(t),null;if(r=(t.flags&128)!==0,n=o.rendering,n===null)if(r)Ds(o,!1);else{if(Xe!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(n=yu(e),n!==null){for(t.flags|=128,Ds(o,!1),e=n.updateQueue,t.updateQueue=e,Ni(t,e),t.subtreeFlags=0,e=a,a=t.child;a!==null;)bv(a,e),a=a.sibling;return Te(Ke,Ke.current&1|2),ie&&ro(t,o.treeForkCount),t.child}e=e.sibling}o.tail!==null&&ra()>Lu&&(t.flags|=128,r=!0,Ds(o,!1),t.lanes=4194304)}else{if(!r)if(e=yu(n),e!==null){if(t.flags|=128,r=!0,e=e.updateQueue,t.updateQueue=e,Ni(t,e),Ds(o,!0),o.tail===null&&o.tailMode==="hidden"&&!n.alternate&&!ie)return Pe(t),null}else 2*ra()-o.renderingStartTime>Lu&&a!==536870912&&(t.flags|=128,r=!0,Ds(o,!1),t.lanes=4194304);o.isBackwards?(n.sibling=t.child,t.child=n):(e=o.last,e!==null?e.sibling=n:t.child=n,o.last=n)}return o.tail!==null?(e=o.tail,o.rendering=e,o.tail=e.sibling,o.renderingStartTime=ra(),e.sibling=null,a=Ke.current,Te(Ke,r?a&1|2:a&1),ie&&ro(t,o.treeForkCount),e):(Pe(t),null);case 22:case 23:return ta(t),im(),o=t.memoizedState!==null,e!==null?e.memoizedState!==null!==o&&(t.flags|=8192):o&&(t.flags|=8192),o?(a&536870912)!==0&&(t.flags&128)===0&&(Pe(t),t.subtreeFlags&6&&(t.flags|=8192)):Pe(t),a=t.updateQueue,a!==null&&Ni(t,a.retryQueue),a=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),o=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(o=t.memoizedState.cachePool.pool),o!==a&&(t.flags|=2048),e!==null&&kt(kr),null;case 24:return a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),co(tt),Pe(t),null;case 25:return null;case 30:return null}throw Error(A(156,t.tag))}function hI(e,t){switch(om(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return co(tt),An(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return iu(t),null;case 31:if(t.memoizedState!==null){if(ta(t),t.alternate===null)throw Error(A(340));Lr()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(ta(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(A(340));Lr()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return kt(Ke),null;case 4:return An(),null;case 10:return co(t.type),null;case 22:case 23:return ta(t),im(),e!==null&&kt(kr),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return co(tt),null;case 25:return null;default:return null}}function bb(e,t){switch(om(t),t.tag){case 3:co(tt),An();break;case 26:case 27:case 5:iu(t);break;case 4:An();break;case 31:t.memoizedState!==null&&ta(t);break;case 13:ta(t);break;case 19:kt(Ke);break;case 10:co(t.type);break;case 22:case 23:ta(t),im(),e!==null&&kt(kr);break;case 24:co(tt)}}function Sl(e,t){try{var a=t.updateQueue,o=a!==null?a.lastEffect:null;if(o!==null){var r=o.next;a=r;do{if((a.tag&e)===e){o=void 0;var n=a.create,s=a.inst;o=n(),s.destroy=o}a=a.next}while(a!==r)}}catch(l){ke(t,t.return,l)}}function Wo(e,t,a){try{var o=t.updateQueue,r=o!==null?o.lastEffect:null;if(r!==null){var n=r.next;o=n;do{if((o.tag&e)===e){var s=o.inst,l=s.destroy;if(l!==void 0){s.destroy=void 0,r=t;var i=a,u=l;try{u()}catch(d){ke(r,i,d)}}}o=o.next}while(o!==n)}}catch(d){ke(t,t.return,d)}}function kb(e){var t=e.updateQueue;if(t!==null){var a=e.stateNode;try{Rv(t,a)}catch(o){ke(e,e.return,o)}}}function xb(e,t,a){a.props=Ar(e.type,e.memoizedProps),a.state=e.memoizedState;try{a.componentWillUnmount()}catch(o){ke(e,t,o)}}function Ys(e,t){try{var a=e.ref;if(a!==null){switch(e.tag){case 26:case 27:case 5:var o=e.stateNode;break;case 30:o=e.stateNode;break;default:o=e.stateNode}typeof a=="function"?e.refCleanup=a(o):a.current=o}}catch(r){ke(e,t,r)}}function Ga(e,t){var a=e.ref,o=e.refCleanup;if(a!==null)if(typeof o=="function")try{o()}catch(r){ke(e,t,r)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof a=="function")try{a(null)}catch(r){ke(e,t,r)}else a.current=null}function Sb(e){var t=e.type,a=e.memoizedProps,o=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":a.autoFocus&&o.focus();break e;case"img":a.src?o.src=a.src:a.srcSet&&(o.srcset=a.srcSet)}}catch(r){ke(e,e.return,r)}}function Bd(e,t,a){try{var o=e.stateNode;BI(o,e.type,a,t),o[Vt]=t}catch(r){ke(e,e.return,r)}}function Lb(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&Zo(e.type)||e.tag===4}function _d(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||Lb(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&Zo(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function If(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?(a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a).insertBefore(e,t):(t=a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a,t.appendChild(e),a=a._reactRootContainer,a!=null||t.onclick!==null||(t.onclick=lo));else if(o!==4&&(o===27&&Zo(e.type)&&(a=e.stateNode,t=null),e=e.child,e!==null))for(If(e,t,a),e=e.sibling;e!==null;)If(e,t,a),e=e.sibling}function Su(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?a.insertBefore(e,t):a.appendChild(e);else if(o!==4&&(o===27&&Zo(e.type)&&(a=e.stateNode),e=e.child,e!==null))for(Su(e,t,a),e=e.sibling;e!==null;)Su(e,t,a),e=e.sibling}function Cb(e){var t=e.stateNode,a=e.memoizedProps;try{for(var o=e.type,r=t.attributes;r.length;)t.removeAttributeNode(r[0]);wt(t,o,a),t[Lt]=e,t[Vt]=a}catch(n){ke(e,e.return,n)}}var no=!1,et=!1,qd=!1,oy=typeof WeakSet=="function"?WeakSet:Set,vt=null;function gI(e,t){if(e=e.containerInfo,Df=Pu,e=dv(e),Jf(e)){if("selectionStart"in e)var a={start:e.selectionStart,end:e.selectionEnd};else e:{a=(a=e.ownerDocument)&&a.defaultView||window;var o=a.getSelection&&a.getSelection();if(o&&o.rangeCount!==0){a=o.anchorNode;var r=o.anchorOffset,n=o.focusNode;o=o.focusOffset;try{a.nodeType,n.nodeType}catch{a=null;break e}var s=0,l=-1,i=-1,u=0,d=0,f=e,p=null;t:for(;;){for(var h;f!==a||r!==0&&f.nodeType!==3||(l=s+r),f!==n||o!==0&&f.nodeType!==3||(i=s+o),f.nodeType===3&&(s+=f.nodeValue.length),(h=f.firstChild)!==null;)p=f,f=h;for(;;){if(f===e)break t;if(p===a&&++u===r&&(l=s),p===n&&++d===o&&(i=s),(h=f.nextSibling)!==null)break;f=p,p=f.parentNode}f=h}a=l===-1||i===-1?null:{start:l,end:i}}else a=null}a=a||{start:0,end:0}}else a=null;for(Pf={focusedElem:e,selectionRange:a},Pu=!1,vt=t;vt!==null;)if(t=vt,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,vt=e;else for(;vt!==null;){switch(t=vt,n=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(a=0;a<e.length;a++)r=e[a],r.ref.impl=r.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&n!==null){e=void 0,a=t,r=n.memoizedProps,n=n.memoizedState,o=a.stateNode;try{var b=Ar(a.type,r);e=o.getSnapshotBeforeUpdate(b,n),o.__reactInternalSnapshotBeforeUpdate=e}catch(y){ke(a,a.return,y)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,a=e.nodeType,a===9)Bf(e);else if(a===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":Bf(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(A(163))}if(e=t.sibling,e!==null){e.return=t.return,vt=e;break}vt=t.return}}function Ib(e,t,a){var o=a.flags;switch(a.tag){case 0:case 11:case 15:ao(e,a),o&4&&Sl(5,a);break;case 1:if(ao(e,a),o&4)if(e=a.stateNode,t===null)try{e.componentDidMount()}catch(s){ke(a,a.return,s)}else{var r=Ar(a.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(r,t,e.__reactInternalSnapshotBeforeUpdate)}catch(s){ke(a,a.return,s)}}o&64&&kb(a),o&512&&Ys(a,a.return);break;case 3:if(ao(e,a),o&64&&(e=a.updateQueue,e!==null)){if(t=null,a.child!==null)switch(a.child.tag){case 27:case 5:t=a.child.stateNode;break;case 1:t=a.child.stateNode}try{Rv(e,t)}catch(s){ke(a,a.return,s)}}break;case 27:t===null&&o&4&&Cb(a);case 26:case 5:ao(e,a),t===null&&o&4&&Sb(a),o&512&&Ys(a,a.return);break;case 12:ao(e,a);break;case 31:ao(e,a),o&4&&Tb(e,a);break;case 13:ao(e,a),o&4&&Rb(e,a),o&64&&(e=a.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(a=II.bind(null,a),GI(e,a))));break;case 22:if(o=a.memoizedState!==null||no,!o){t=t!==null&&t.memoizedState!==null||et,r=no;var n=et;no=o,(et=t)&&!n?oo(e,a,(a.subtreeFlags&8772)!==0):ao(e,a),no=r,et=n}break;case 30:break;default:ao(e,a)}}function wb(e){var t=e.alternate;t!==null&&(e.alternate=null,wb(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&Xf(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var Ne=null,Ht=!1;function to(e,t,a){for(a=a.child;a!==null;)Ab(e,t,a),a=a.sibling}function Ab(e,t,a){if(na&&typeof na.onCommitFiberUnmount=="function")try{na.onCommitFiberUnmount(hl,a)}catch{}switch(a.tag){case 26:et||Ga(a,t),to(e,t,a),a.memoizedState?a.memoizedState.count--:a.stateNode&&(a=a.stateNode,a.parentNode.removeChild(a));break;case 27:et||Ga(a,t);var o=Ne,r=Ht;Zo(a.type)&&(Ne=a.stateNode,Ht=!1),to(e,t,a),$s(a.stateNode),Ne=o,Ht=r;break;case 5:et||Ga(a,t);case 6:if(o=Ne,r=Ht,Ne=null,to(e,t,a),Ne=o,Ht=r,Ne!==null)if(Ht)try{(Ne.nodeType===9?Ne.body:Ne.nodeName==="HTML"?Ne.ownerDocument.body:Ne).removeChild(a.stateNode)}catch(n){ke(a,t,n)}else try{Ne.removeChild(a.stateNode)}catch(n){ke(a,t,n)}break;case 18:Ne!==null&&(Ht?(e=Ne,vy(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,a.stateNode),qn(e)):vy(Ne,a.stateNode));break;case 4:o=Ne,r=Ht,Ne=a.stateNode.containerInfo,Ht=!0,to(e,t,a),Ne=o,Ht=r;break;case 0:case 11:case 14:case 15:Wo(2,a,t),et||Wo(4,a,t),to(e,t,a);break;case 1:et||(Ga(a,t),o=a.stateNode,typeof o.componentWillUnmount=="function"&&xb(a,t,o)),to(e,t,a);break;case 21:to(e,t,a);break;case 22:et=(o=et)||a.memoizedState!==null,to(e,t,a),et=o;break;default:to(e,t,a)}}function Tb(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{qn(e)}catch(a){ke(t,t.return,a)}}}function Rb(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{qn(e)}catch(a){ke(t,t.return,a)}}function yI(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new oy),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new oy),t;default:throw Error(A(435,e.tag))}}function Ui(e,t){var a=yI(e);t.forEach(function(o){if(!a.has(o)){a.add(o);var r=wI.bind(null,e,o);o.then(r,r)}})}function Ut(e,t){var a=t.deletions;if(a!==null)for(var o=0;o<a.length;o++){var r=a[o],n=e,s=t,l=s;e:for(;l!==null;){switch(l.tag){case 27:if(Zo(l.type)){Ne=l.stateNode,Ht=!1;break e}break;case 5:Ne=l.stateNode,Ht=!1;break e;case 3:case 4:Ne=l.stateNode.containerInfo,Ht=!0;break e}l=l.return}if(Ne===null)throw Error(A(160));Ab(n,s,r),Ne=null,Ht=!1,n=r.alternate,n!==null&&(n.return=null),r.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)Eb(t,e),t=t.sibling}var Ra=null;function Eb(e,t){var a=e.alternate,o=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:Ut(t,e),zt(e),o&4&&(Wo(3,e,e.return),Sl(3,e),Wo(5,e,e.return));break;case 1:Ut(t,e),zt(e),o&512&&(et||a===null||Ga(a,a.return)),o&64&&no&&(e=e.updateQueue,e!==null&&(o=e.callbacks,o!==null&&(a=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=a===null?o:a.concat(o))));break;case 26:var r=Ra;if(Ut(t,e),zt(e),o&512&&(et||a===null||Ga(a,a.return)),o&4){var n=a!==null?a.memoizedState:null;if(o=e.memoizedState,a===null)if(o===null)if(e.stateNode===null){e:{o=e.type,a=e.memoizedProps,r=r.ownerDocument||r;t:switch(o){case"title":n=r.getElementsByTagName("title")[0],(!n||n[vl]||n[Lt]||n.namespaceURI==="http://www.w3.org/2000/svg"||n.hasAttribute("itemprop"))&&(n=r.createElement(o),r.head.insertBefore(n,r.querySelector("head > title"))),wt(n,o,a),n[Lt]=e,bt(n),o=n;break e;case"link":var s=Iy("link","href",r).get(o+(a.href||""));if(s){for(var l=0;l<s.length;l++)if(n=s[l],n.getAttribute("href")===(a.href==null||a.href===""?null:a.href)&&n.getAttribute("rel")===(a.rel==null?null:a.rel)&&n.getAttribute("title")===(a.title==null?null:a.title)&&n.getAttribute("crossorigin")===(a.crossOrigin==null?null:a.crossOrigin)){s.splice(l,1);break t}}n=r.createElement(o),wt(n,o,a),r.head.appendChild(n);break;case"meta":if(s=Iy("meta","content",r).get(o+(a.content||""))){for(l=0;l<s.length;l++)if(n=s[l],n.getAttribute("content")===(a.content==null?null:""+a.content)&&n.getAttribute("name")===(a.name==null?null:a.name)&&n.getAttribute("property")===(a.property==null?null:a.property)&&n.getAttribute("http-equiv")===(a.httpEquiv==null?null:a.httpEquiv)&&n.getAttribute("charset")===(a.charSet==null?null:a.charSet)){s.splice(l,1);break t}}n=r.createElement(o),wt(n,o,a),r.head.appendChild(n);break;default:throw Error(A(468,o))}n[Lt]=e,bt(n),o=n}e.stateNode=o}else wy(r,e.type,e.stateNode);else e.stateNode=Cy(r,o,e.memoizedProps);else n!==o?(n===null?a.stateNode!==null&&(a=a.stateNode,a.parentNode.removeChild(a)):n.count--,o===null?wy(r,e.type,e.stateNode):Cy(r,o,e.memoizedProps)):o===null&&e.stateNode!==null&&Bd(e,e.memoizedProps,a.memoizedProps)}break;case 27:Ut(t,e),zt(e),o&512&&(et||a===null||Ga(a,a.return)),a!==null&&o&4&&Bd(e,e.memoizedProps,a.memoizedProps);break;case 5:if(Ut(t,e),zt(e),o&512&&(et||a===null||Ga(a,a.return)),e.flags&32){r=e.stateNode;try{Rn(r,"")}catch(b){ke(e,e.return,b)}}o&4&&e.stateNode!=null&&(r=e.memoizedProps,Bd(e,r,a!==null?a.memoizedProps:r)),o&1024&&(qd=!0);break;case 6:if(Ut(t,e),zt(e),o&4){if(e.stateNode===null)throw Error(A(162));o=e.memoizedProps,a=e.stateNode;try{a.nodeValue=o}catch(b){ke(e,e.return,b)}}break;case 3:if(ou=null,r=Ra,Ra=Eu(t.containerInfo),Ut(t,e),Ra=r,zt(e),o&4&&a!==null&&a.memoizedState.isDehydrated)try{qn(t.containerInfo)}catch(b){ke(e,e.return,b)}qd&&(qd=!1,Ob(e));break;case 4:o=Ra,Ra=Eu(e.stateNode.containerInfo),Ut(t,e),zt(e),Ra=o;break;case 12:Ut(t,e),zt(e);break;case 31:Ut(t,e),zt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Ui(e,o)));break;case 13:Ut(t,e),zt(e),e.child.flags&8192&&e.memoizedState!==null!=(a!==null&&a.memoizedState!==null)&&(Xu=ra()),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Ui(e,o)));break;case 22:r=e.memoizedState!==null;var i=a!==null&&a.memoizedState!==null,u=no,d=et;if(no=u||r,et=d||i,Ut(t,e),et=d,no=u,zt(e),o&8192)e:for(t=e.stateNode,t._visibility=r?t._visibility&-2:t._visibility|1,r&&(a===null||i||no||et||yr(e)),a=null,t=e;;){if(t.tag===5||t.tag===26){if(a===null){i=a=t;try{if(n=i.stateNode,r)s=n.style,typeof s.setProperty=="function"?s.setProperty("display","none","important"):s.display="none";else{l=i.stateNode;var f=i.memoizedProps.style,p=f!=null&&f.hasOwnProperty("display")?f.display:null;l.style.display=p==null||typeof p=="boolean"?"":(""+p).trim()}}catch(b){ke(i,i.return,b)}}}else if(t.tag===6){if(a===null){i=t;try{i.stateNode.nodeValue=r?"":i.memoizedProps}catch(b){ke(i,i.return,b)}}}else if(t.tag===18){if(a===null){i=t;try{var h=i.stateNode;r?by(h,!0):by(i.stateNode,!1)}catch(b){ke(i,i.return,b)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;a===t&&(a=null),t=t.return}a===t&&(a=null),t.sibling.return=t.return,t=t.sibling}o&4&&(o=e.updateQueue,o!==null&&(a=o.retryQueue,a!==null&&(o.retryQueue=null,Ui(e,a))));break;case 19:Ut(t,e),zt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Ui(e,o)));break;case 30:break;case 21:break;default:Ut(t,e),zt(e)}}function zt(e){var t=e.flags;if(t&2){try{for(var a,o=e.return;o!==null;){if(Lb(o)){a=o;break}o=o.return}if(a==null)throw Error(A(160));switch(a.tag){case 27:var r=a.stateNode,n=_d(e);Su(e,n,r);break;case 5:var s=a.stateNode;a.flags&32&&(Rn(s,""),a.flags&=-33);var l=_d(e);Su(e,l,s);break;case 3:case 4:var i=a.stateNode.containerInfo,u=_d(e);If(e,u,i);break;default:throw Error(A(161))}}catch(d){ke(e,e.return,d)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Ob(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Ob(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function ao(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)Ib(e,t.alternate,t),t=t.sibling}function yr(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:Wo(4,t,t.return),yr(t);break;case 1:Ga(t,t.return);var a=t.stateNode;typeof a.componentWillUnmount=="function"&&xb(t,t.return,a),yr(t);break;case 27:$s(t.stateNode);case 26:case 5:Ga(t,t.return),yr(t);break;case 22:t.memoizedState===null&&yr(t);break;case 30:yr(t);break;default:yr(t)}e=e.sibling}}function oo(e,t,a){for(a=a&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var o=t.alternate,r=e,n=t,s=n.flags;switch(n.tag){case 0:case 11:case 15:oo(r,n,a),Sl(4,n);break;case 1:if(oo(r,n,a),o=n,r=o.stateNode,typeof r.componentDidMount=="function")try{r.componentDidMount()}catch(u){ke(o,o.return,u)}if(o=n,r=o.updateQueue,r!==null){var l=o.stateNode;try{var i=r.shared.hiddenCallbacks;if(i!==null)for(r.shared.hiddenCallbacks=null,r=0;r<i.length;r++)Tv(i[r],l)}catch(u){ke(o,o.return,u)}}a&&s&64&&kb(n),Ys(n,n.return);break;case 27:Cb(n);case 26:case 5:oo(r,n,a),a&&o===null&&s&4&&Sb(n),Ys(n,n.return);break;case 12:oo(r,n,a);break;case 31:oo(r,n,a),a&&s&4&&Tb(r,n);break;case 13:oo(r,n,a),a&&s&4&&Rb(r,n);break;case 22:n.memoizedState===null&&oo(r,n,a),Ys(n,n.return);break;case 30:break;default:oo(r,n,a)}t=t.sibling}}function Cm(e,t){var a=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==a&&(e!=null&&e.refCount++,a!=null&&kl(a))}function Im(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&kl(e))}function Ta(e,t,a,o){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Db(e,t,a,o),t=t.sibling}function Db(e,t,a,o){var r=t.flags;switch(t.tag){case 0:case 11:case 15:Ta(e,t,a,o),r&2048&&Sl(9,t);break;case 1:Ta(e,t,a,o);break;case 3:Ta(e,t,a,o),r&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&kl(e)));break;case 12:if(r&2048){Ta(e,t,a,o),e=t.stateNode;try{var n=t.memoizedProps,s=n.id,l=n.onPostCommit;typeof l=="function"&&l(s,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(i){ke(t,t.return,i)}}else Ta(e,t,a,o);break;case 31:Ta(e,t,a,o);break;case 13:Ta(e,t,a,o);break;case 23:break;case 22:n=t.stateNode,s=t.alternate,t.memoizedState!==null?n._visibility&2?Ta(e,t,a,o):Ks(e,t):n._visibility&2?Ta(e,t,a,o):(n._visibility|=2,nn(e,t,a,o,(t.subtreeFlags&10256)!==0||!1)),r&2048&&Cm(s,t);break;case 24:Ta(e,t,a,o),r&2048&&Im(t.alternate,t);break;default:Ta(e,t,a,o)}}function nn(e,t,a,o,r){for(r=r&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var n=e,s=t,l=a,i=o,u=s.flags;switch(s.tag){case 0:case 11:case 15:nn(n,s,l,i,r),Sl(8,s);break;case 23:break;case 22:var d=s.stateNode;s.memoizedState!==null?d._visibility&2?nn(n,s,l,i,r):Ks(n,s):(d._visibility|=2,nn(n,s,l,i,r)),r&&u&2048&&Cm(s.alternate,s);break;case 24:nn(n,s,l,i,r),r&&u&2048&&Im(s.alternate,s);break;default:nn(n,s,l,i,r)}t=t.sibling}}function Ks(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var a=e,o=t,r=o.flags;switch(o.tag){case 22:Ks(a,o),r&2048&&Cm(o.alternate,o);break;case 24:Ks(a,o),r&2048&&Im(o.alternate,o);break;default:Ks(a,o)}t=t.sibling}}var zs=8192;function rn(e,t,a){if(e.subtreeFlags&zs)for(e=e.child;e!==null;)Pb(e,t,a),e=e.sibling}function Pb(e,t,a){switch(e.tag){case 26:rn(e,t,a),e.flags&zs&&e.memoizedState!==null&&tw(a,Ra,e.memoizedState,e.memoizedProps);break;case 5:rn(e,t,a);break;case 3:case 4:var o=Ra;Ra=Eu(e.stateNode.containerInfo),rn(e,t,a),Ra=o;break;case 22:e.memoizedState===null&&(o=e.alternate,o!==null&&o.memoizedState!==null?(o=zs,zs=16777216,rn(e,t,a),zs=o):rn(e,t,a));break;default:rn(e,t,a)}}function Mb(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function Ps(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];vt=o,_b(o,e)}Mb(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)Bb(e),e=e.sibling}function Bb(e){switch(e.tag){case 0:case 11:case 15:Ps(e),e.flags&2048&&Wo(9,e,e.return);break;case 3:Ps(e);break;case 12:Ps(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,tu(e)):Ps(e);break;default:Ps(e)}}function tu(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];vt=o,_b(o,e)}Mb(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:Wo(8,t,t.return),tu(t);break;case 22:a=t.stateNode,a._visibility&2&&(a._visibility&=-3,tu(t));break;default:tu(t)}e=e.sibling}}function _b(e,t){for(;vt!==null;){var a=vt;switch(a.tag){case 0:case 11:case 15:Wo(8,a,t);break;case 23:case 22:if(a.memoizedState!==null&&a.memoizedState.cachePool!==null){var o=a.memoizedState.cachePool.pool;o!=null&&o.refCount++}break;case 24:kl(a.memoizedState.cache)}if(o=a.child,o!==null)o.return=a,vt=o;else e:for(a=e;vt!==null;){o=vt;var r=o.sibling,n=o.return;if(wb(o),o===a){vt=null;break e}if(r!==null){r.return=n,vt=r;break e}vt=n}}}var vI={getCacheForType:function(e){var t=It(tt),a=t.data.get(e);return a===void 0&&(a=e(),t.data.set(e,a)),a},cacheSignal:function(){return It(tt).controller.signal}},bI=typeof WeakMap=="function"?WeakMap:Map,fe=0,Ae=null,oe=null,ne=0,be=0,ea=null,Mo=!1,Fn=!1,wm=!1,yo=0,Xe=0,Yo=0,Sr=0,Am=0,oa=0,Pn=0,Zs=null,Ft=null,wf=!1,Xu=0,qb=0,Lu=1/0,Cu=null,Ho=null,lt=0,Fo=null,Mn=null,fo=0,Af=0,Tf=null,Nb=null,Js=0,Rf=null;function la(){return(fe&2)!==0&&ne!==0?ne&-ne:j.T!==null?Rm():Qy()}function Ub(){if(oa===0)if((ne&536870912)===0||ie){var e=Ri;Ri<<=1,(Ri&3932160)===0&&(Ri=262144),oa=e}else oa=536870912;return e=ua.current,e!==null&&(e.flags|=32),oa}function Gt(e,t,a){(e===Ae&&(be===2||be===9)||e.cancelPendingCommit!==null)&&(Bn(e,0),Bo(e,ne,oa,!1)),yl(e,a),((fe&2)===0||e!==Ae)&&(e===Ae&&((fe&2)===0&&(Sr|=a),Xe===4&&Bo(e,ne,oa,!1)),Xa(e))}function zb(e,t,a){if((fe&6)!==0)throw Error(A(327));var o=!a&&(t&127)===0&&(t&e.expiredLanes)===0||gl(e,t),r=o?SI(e,t):Nd(e,t,!0),n=o;do{if(r===0){Fn&&!o&&Bo(e,t,0,!1);break}else{if(a=e.current.alternate,n&&!kI(a)){r=Nd(e,t,!1),n=!1;continue}if(r===2){if(n=t,e.errorRecoveryDisabledLanes&n)var s=0;else s=e.pendingLanes&-536870913,s=s!==0?s:s&536870912?536870912:0;if(s!==0){t=s;e:{var l=e;r=Zs;var i=l.current.memoizedState.isDehydrated;if(i&&(Bn(l,s).flags|=256),s=Nd(l,s,!1),s!==2){if(wm&&!i){l.errorRecoveryDisabledLanes|=n,Sr|=n,r=4;break e}n=Ft,Ft=r,n!==null&&(Ft===null?Ft=n:Ft.push.apply(Ft,n))}r=s}if(n=!1,r!==2)continue}}if(r===1){Bn(e,0),Bo(e,t,0,!0);break}e:{switch(o=e,n=r,n){case 0:case 1:throw Error(A(345));case 4:if((t&4194048)!==t)break;case 6:Bo(o,t,oa,!Mo);break e;case 2:Ft=null;break;case 3:case 5:break;default:throw Error(A(329))}if((t&62914560)===t&&(r=Xu+300-ra(),10<r)){if(Bo(o,t,oa,!Mo),Bu(o,0,!0)!==0)break e;fo=t,o.timeoutHandle=sk(ry.bind(null,o,a,Ft,Cu,wf,t,oa,Sr,Pn,Mo,n,"Throttled",-0,0),r);break e}ry(o,a,Ft,Cu,wf,t,oa,Sr,Pn,Mo,n,null,-0,0)}}break}while(!0);Xa(e)}function ry(e,t,a,o,r,n,s,l,i,u,d,f,p,h){if(e.timeoutHandle=-1,f=t.subtreeFlags,f&8192||(f&16785408)===16785408){f={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:lo},Pb(t,n,f);var b=(n&62914560)===n?Xu-ra():(n&4194048)===n?qb-ra():0;if(b=aw(f,b),b!==null){fo=n,e.cancelPendingCommit=b(sy.bind(null,e,t,n,a,o,r,s,l,i,d,f,null,p,h)),Bo(e,n,s,!u);return}}sy(e,t,n,a,o,r,s,l,i)}function kI(e){for(var t=e;;){var a=t.tag;if((a===0||a===11||a===15)&&t.flags&16384&&(a=t.updateQueue,a!==null&&(a=a.stores,a!==null)))for(var o=0;o<a.length;o++){var r=a[o],n=r.getSnapshot;r=r.value;try{if(!ia(n(),r))return!1}catch{return!1}}if(a=t.child,t.subtreeFlags&16384&&a!==null)a.return=t,t=a;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function Bo(e,t,a,o){t&=~Am,t&=~Sr,e.suspendedLanes|=t,e.pingedLanes&=~t,o&&(e.warmLanes|=t),o=e.expirationTimes;for(var r=t;0<r;){var n=31-sa(r),s=1<<n;o[n]=-1,r&=~s}a!==0&&Vy(e,a,t)}function Qu(){return(fe&6)===0?(Ll(0,!1),!1):!0}function Tm(){if(oe!==null){if(be===0)var e=oe.return;else e=oe,io=Dr=null,mm(e),Cn=null,sl=0,e=oe;for(;e!==null;)bb(e.alternate,e),e=e.return;oe=null}}function Bn(e,t){var a=e.timeoutHandle;a!==-1&&(e.timeoutHandle=-1,NI(a)),a=e.cancelPendingCommit,a!==null&&(e.cancelPendingCommit=null,a()),fo=0,Tm(),Ae=e,oe=a=uo(e.current,null),ne=t,be=0,ea=null,Mo=!1,Fn=gl(e,t),wm=!1,Pn=oa=Am=Sr=Yo=Xe=0,Ft=Zs=null,wf=!1,(t&8)!==0&&(t|=t&32);var o=e.entangledLanes;if(o!==0)for(e=e.entanglements,o&=t;0<o;){var r=31-sa(o),n=1<<r;t|=e[r],o&=~n}return yo=t,Uu(),a}function Hb(e,t){K=null,j.H=il,t===Hn||t===Hu?(t=_g(),be=3):t===sm?(t=_g(),be=4):be=t===Sm?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,ea=t,oe===null&&(Xe=1,ku(e,va(t,e.current)))}function Fb(){var e=ua.current;return e===null?!0:(ne&4194048)===ne?ka===null:(ne&62914560)===ne||(ne&536870912)!==0?e===ka:!1}function Gb(){var e=j.H;return j.H=il,e===null?il:e}function Vb(){var e=j.A;return j.A=vI,e}function Iu(){Xe=4,Mo||(ne&4194048)!==ne&&ua.current!==null||(Fn=!0),(Yo&134217727)===0&&(Sr&134217727)===0||Ae===null||Bo(Ae,ne,oa,!1)}function Nd(e,t,a){var o=fe;fe|=2;var r=Gb(),n=Vb();(Ae!==e||ne!==t)&&(Cu=null,Bn(e,t)),t=!1;var s=Xe;e:do try{if(be!==0&&oe!==null){var l=oe,i=ea;switch(be){case 8:Tm(),s=6;break e;case 3:case 2:case 9:case 6:ua.current===null&&(t=!0);var u=be;if(be=0,ea=null,bn(e,l,i,u),a&&Fn){s=0;break e}break;default:u=be,be=0,ea=null,bn(e,l,i,u)}}xI(),s=Xe;break}catch(d){Hb(e,d)}while(!0);return t&&e.shellSuspendCounter++,io=Dr=null,fe=o,j.H=r,j.A=n,oe===null&&(Ae=null,ne=0,Uu()),s}function xI(){for(;oe!==null;)jb(oe)}function SI(e,t){var a=fe;fe|=2;var o=Gb(),r=Vb();Ae!==e||ne!==t?(Cu=null,Lu=ra()+500,Bn(e,t)):Fn=gl(e,t);e:do try{if(be!==0&&oe!==null){t=oe;var n=ea;t:switch(be){case 1:be=0,ea=null,bn(e,t,n,1);break;case 2:case 9:if(Bg(n)){be=0,ea=null,ny(t);break}t=function(){be!==2&&be!==9||Ae!==e||(be=7),Xa(e)},n.then(t,t);break e;case 3:be=7;break e;case 4:be=5;break e;case 7:Bg(n)?(be=0,ea=null,ny(t)):(be=0,ea=null,bn(e,t,n,7));break;case 5:var s=null;switch(oe.tag){case 26:s=oe.memoizedState;case 5:case 27:var l=oe;if(s?dk(s):l.stateNode.complete){be=0,ea=null;var i=l.sibling;if(i!==null)oe=i;else{var u=l.return;u!==null?(oe=u,Wu(u)):oe=null}break t}}be=0,ea=null,bn(e,t,n,5);break;case 6:be=0,ea=null,bn(e,t,n,6);break;case 8:Tm(),Xe=6;break e;default:throw Error(A(462))}}LI();break}catch(d){Hb(e,d)}while(!0);return io=Dr=null,j.H=o,j.A=r,fe=a,oe!==null?0:(Ae=null,ne=0,Uu(),Xe)}function LI(){for(;oe!==null&&!XL();)jb(oe)}function jb(e){var t=vb(e.alternate,e,yo);e.memoizedProps=e.pendingProps,t===null?Wu(e):oe=t}function ny(e){var t=e,a=t.alternate;switch(t.tag){case 15:case 0:t=Jg(a,t,t.pendingProps,t.type,void 0,ne);break;case 11:t=Jg(a,t,t.pendingProps,t.type.render,t.ref,ne);break;case 5:mm(t);default:bb(a,t),t=oe=bv(t,yo),t=vb(a,t,yo)}e.memoizedProps=e.pendingProps,t===null?Wu(e):oe=t}function bn(e,t,a,o){io=Dr=null,mm(t),Cn=null,sl=0;var r=t.return;try{if(dI(e,r,t,a,ne)){Xe=1,ku(e,va(a,e.current)),oe=null;return}}catch(n){if(r!==null)throw oe=r,n;Xe=1,ku(e,va(a,e.current)),oe=null;return}t.flags&32768?(ie||o===1?e=!0:Fn||(ne&536870912)!==0?e=!1:(Mo=e=!0,(o===2||o===9||o===3||o===6)&&(o=ua.current,o!==null&&o.tag===13&&(o.flags|=16384))),Xb(t,e)):Wu(t)}function Wu(e){var t=e;do{if((t.flags&32768)!==0){Xb(t,Mo);return}e=t.return;var a=pI(t.alternate,t,yo);if(a!==null){oe=a;return}if(t=t.sibling,t!==null){oe=t;return}oe=t=e}while(t!==null);Xe===0&&(Xe=5)}function Xb(e,t){do{var a=hI(e.alternate,e);if(a!==null){a.flags&=32767,oe=a;return}if(a=e.return,a!==null&&(a.flags|=32768,a.subtreeFlags=0,a.deletions=null),!t&&(e=e.sibling,e!==null)){oe=e;return}oe=e=a}while(e!==null);Xe=6,oe=null}function sy(e,t,a,o,r,n,s,l,i){e.cancelPendingCommit=null;do Yu();while(lt!==0);if((fe&6)!==0)throw Error(A(327));if(t!==null){if(t===e.current)throw Error(A(177));if(n=t.lanes|t.childLanes,n|=$f,aC(e,a,n,s,l,i),e===Ae&&(oe=Ae=null,ne=0),Mn=t,Fo=e,fo=a,Af=n,Tf=r,Nb=o,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,AI(uu,function(){return Zb(),null})):(e.callbackNode=null,e.callbackPriority=0),o=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||o){o=j.T,j.T=null,r=me.p,me.p=2,s=fe,fe|=4;try{gI(e,t,a)}finally{fe=s,me.p=r,j.T=o}}lt=1,Qb(),Wb(),Yb()}}function Qb(){if(lt===1){lt=0;var e=Fo,t=Mn,a=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||a){a=j.T,j.T=null;var o=me.p;me.p=2;var r=fe;fe|=4;try{Eb(t,e);var n=Pf,s=dv(e.containerInfo),l=n.focusedElem,i=n.selectionRange;if(s!==l&&l&&l.ownerDocument&&cv(l.ownerDocument.documentElement,l)){if(i!==null&&Jf(l)){var u=i.start,d=i.end;if(d===void 0&&(d=u),"selectionStart"in l)l.selectionStart=u,l.selectionEnd=Math.min(d,l.value.length);else{var f=l.ownerDocument||document,p=f&&f.defaultView||window;if(p.getSelection){var h=p.getSelection(),b=l.textContent.length,y=Math.min(i.start,b),x=i.end===void 0?y:Math.min(i.end,b);!h.extend&&y>x&&(s=x,x=y,y=s);var c=Tg(l,y),m=Tg(l,x);if(c&&m&&(h.rangeCount!==1||h.anchorNode!==c.node||h.anchorOffset!==c.offset||h.focusNode!==m.node||h.focusOffset!==m.offset)){var g=f.createRange();g.setStart(c.node,c.offset),h.removeAllRanges(),y>x?(h.addRange(g),h.extend(m.node,m.offset)):(g.setEnd(m.node,m.offset),h.addRange(g))}}}}for(f=[],h=l;h=h.parentNode;)h.nodeType===1&&f.push({element:h,left:h.scrollLeft,top:h.scrollTop});for(typeof l.focus=="function"&&l.focus(),l=0;l<f.length;l++){var k=f[l];k.element.scrollLeft=k.left,k.element.scrollTop=k.top}}Pu=!!Df,Pf=Df=null}finally{fe=r,me.p=o,j.T=a}}e.current=t,lt=2}}function Wb(){if(lt===2){lt=0;var e=Fo,t=Mn,a=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||a){a=j.T,j.T=null;var o=me.p;me.p=2;var r=fe;fe|=4;try{Ib(e,t.alternate,t)}finally{fe=r,me.p=o,j.T=a}}lt=3}}function Yb(){if(lt===4||lt===3){lt=0,QL();var e=Fo,t=Mn,a=fo,o=Nb;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?lt=5:(lt=0,Mn=Fo=null,Kb(e,e.pendingLanes));var r=e.pendingLanes;if(r===0&&(Ho=null),jf(a),t=t.stateNode,na&&typeof na.onCommitFiberRoot=="function")try{na.onCommitFiberRoot(hl,t,void 0,(t.current.flags&128)===128)}catch{}if(o!==null){t=j.T,r=me.p,me.p=2,j.T=null;try{for(var n=e.onRecoverableError,s=0;s<o.length;s++){var l=o[s];n(l.value,{componentStack:l.stack})}}finally{j.T=t,me.p=r}}(fo&3)!==0&&Yu(),Xa(e),r=e.pendingLanes,(a&261930)!==0&&(r&42)!==0?e===Rf?Js++:(Js=0,Rf=e):Js=0,Ll(0,!1)}}function Kb(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,kl(t)))}function Yu(){return Qb(),Wb(),Yb(),Zb()}function Zb(){if(lt!==5)return!1;var e=Fo,t=Af;Af=0;var a=jf(fo),o=j.T,r=me.p;try{me.p=32>a?32:a,j.T=null,a=Tf,Tf=null;var n=Fo,s=fo;if(lt=0,Mn=Fo=null,fo=0,(fe&6)!==0)throw Error(A(331));var l=fe;if(fe|=4,Bb(n.current),Db(n,n.current,s,a),fe=l,Ll(0,!1),na&&typeof na.onPostCommitFiberRoot=="function")try{na.onPostCommitFiberRoot(hl,n)}catch{}return!0}finally{me.p=r,j.T=o,Kb(e,t)}}function ly(e,t,a){t=va(a,t),t=Sf(e.stateNode,t,2),e=zo(e,t,2),e!==null&&(yl(e,2),Xa(e))}function ke(e,t,a){if(e.tag===3)ly(e,e,a);else for(;t!==null;){if(t.tag===3){ly(t,e,a);break}else if(t.tag===1){var o=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof o.componentDidCatch=="function"&&(Ho===null||!Ho.has(o))){e=va(a,e),a=fb(2),o=zo(t,a,2),o!==null&&(mb(a,o,t,e),yl(o,2),Xa(o));break}}t=t.return}}function Ud(e,t,a){var o=e.pingCache;if(o===null){o=e.pingCache=new bI;var r=new Set;o.set(t,r)}else r=o.get(t),r===void 0&&(r=new Set,o.set(t,r));r.has(a)||(wm=!0,r.add(a),e=CI.bind(null,e,t,a),t.then(e,e))}function CI(e,t,a){var o=e.pingCache;o!==null&&o.delete(t),e.pingedLanes|=e.suspendedLanes&a,e.warmLanes&=~a,Ae===e&&(ne&a)===a&&(Xe===4||Xe===3&&(ne&62914560)===ne&&300>ra()-Xu?(fe&2)===0&&Bn(e,0):Am|=a,Pn===ne&&(Pn=0)),Xa(e)}function Jb(e,t){t===0&&(t=Gy()),e=Or(e,t),e!==null&&(yl(e,t),Xa(e))}function II(e){var t=e.memoizedState,a=0;t!==null&&(a=t.retryLane),Jb(e,a)}function wI(e,t){var a=0;switch(e.tag){case 31:case 13:var o=e.stateNode,r=e.memoizedState;r!==null&&(a=r.retryLane);break;case 19:o=e.stateNode;break;case 22:o=e.stateNode._retryCache;break;default:throw Error(A(314))}o!==null&&o.delete(t),Jb(e,a)}function AI(e,t){return Gf(e,t)}var wu=null,sn=null,Ef=!1,Au=!1,zd=!1,_o=0;function Xa(e){e!==sn&&e.next===null&&(sn===null?wu=sn=e:sn=sn.next=e),Au=!0,Ef||(Ef=!0,RI())}function Ll(e,t){if(!zd&&Au){zd=!0;do for(var a=!1,o=wu;o!==null;){if(!t)if(e!==0){var r=o.pendingLanes;if(r===0)var n=0;else{var s=o.suspendedLanes,l=o.pingedLanes;n=(1<<31-sa(42|e)+1)-1,n&=r&~(s&~l),n=n&201326741?n&201326741|1:n?n|2:0}n!==0&&(a=!0,iy(o,n))}else n=ne,n=Bu(o,o===Ae?n:0,o.cancelPendingCommit!==null||o.timeoutHandle!==-1),(n&3)===0||gl(o,n)||(a=!0,iy(o,n));o=o.next}while(a);zd=!1}}function TI(){$b()}function $b(){Au=Ef=!1;var e=0;_o!==0&&qI()&&(e=_o);for(var t=ra(),a=null,o=wu;o!==null;){var r=o.next,n=ek(o,t);n===0?(o.next=null,a===null?wu=r:a.next=r,r===null&&(sn=a)):(a=o,(e!==0||(n&3)!==0)&&(Au=!0)),o=r}lt!==0&&lt!==5||Ll(e,!1),_o!==0&&(_o=0)}function ek(e,t){for(var a=e.suspendedLanes,o=e.pingedLanes,r=e.expirationTimes,n=e.pendingLanes&-62914561;0<n;){var s=31-sa(n),l=1<<s,i=r[s];i===-1?((l&a)===0||(l&o)!==0)&&(r[s]=tC(l,t)):i<=t&&(e.expiredLanes|=l),n&=~l}if(t=Ae,a=ne,a=Bu(e,e===t?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o=e.callbackNode,a===0||e===t&&(be===2||be===9)||e.cancelPendingCommit!==null)return o!==null&&o!==null&&hd(o),e.callbackNode=null,e.callbackPriority=0;if((a&3)===0||gl(e,a)){if(t=a&-a,t===e.callbackPriority)return t;switch(o!==null&&hd(o),jf(a)){case 2:case 8:a=Hy;break;case 32:a=uu;break;case 268435456:a=Fy;break;default:a=uu}return o=tk.bind(null,e),a=Gf(a,o),e.callbackPriority=t,e.callbackNode=a,t}return o!==null&&o!==null&&hd(o),e.callbackPriority=2,e.callbackNode=null,2}function tk(e,t){if(lt!==0&&lt!==5)return e.callbackNode=null,e.callbackPriority=0,null;var a=e.callbackNode;if(Yu()&&e.callbackNode!==a)return null;var o=ne;return o=Bu(e,e===Ae?o:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o===0?null:(zb(e,o,t),ek(e,ra()),e.callbackNode!=null&&e.callbackNode===a?tk.bind(null,e):null)}function iy(e,t){if(Yu())return null;zb(e,t,!0)}function RI(){UI(function(){(fe&6)!==0?Gf(zy,TI):$b()})}function Rm(){if(_o===0){var e=En;e===0&&(e=Ti,Ti<<=1,(Ti&261888)===0&&(Ti=256)),_o=e}return _o}function uy(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:Xi(""+e)}function cy(e,t){var a=t.ownerDocument.createElement("input");return a.name=t.name,a.value=t.value,e.id&&a.setAttribute("form",e.id),t.parentNode.insertBefore(a,t),e=new FormData(e),a.parentNode.removeChild(a),e}function EI(e,t,a,o,r){if(t==="submit"&&a&&a.stateNode===r){var n=uy((r[Vt]||null).action),s=o.submitter;s&&(t=(t=s[Vt]||null)?uy(t.formAction):s.getAttribute("formAction"),t!==null&&(n=t,s=null));var l=new _u("action","action",null,o,r);e.push({event:l,listeners:[{instance:null,listener:function(){if(o.defaultPrevented){if(_o!==0){var i=s?cy(r,s):new FormData(r);kf(a,{pending:!0,data:i,method:r.method,action:n},null,i)}}else typeof n=="function"&&(l.preventDefault(),i=s?cy(r,s):new FormData(r),kf(a,{pending:!0,data:i,method:r.method,action:n},n,i))},currentTarget:r}]})}}for(zi=0;zi<lf.length;zi++)Hi=lf[zi],dy=Hi.toLowerCase(),fy=Hi[0].toUpperCase()+Hi.slice(1),Ea(dy,"on"+fy);var Hi,dy,fy,zi;Ea(mv,"onAnimationEnd");Ea(pv,"onAnimationIteration");Ea(hv,"onAnimationStart");Ea("dblclick","onDoubleClick");Ea("focusin","onFocus");Ea("focusout","onBlur");Ea(WC,"onTransitionRun");Ea(YC,"onTransitionStart");Ea(KC,"onTransitionCancel");Ea(gv,"onTransitionEnd");Tn("onMouseEnter",["mouseout","mouseover"]);Tn("onMouseLeave",["mouseout","mouseover"]);Tn("onPointerEnter",["pointerout","pointerover"]);Tn("onPointerLeave",["pointerout","pointerover"]);Tr("onChange","change click focusin focusout input keydown keyup selectionchange".split(" "));Tr("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" "));Tr("onBeforeInput",["compositionend","keypress","textInput","paste"]);Tr("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" "));Tr("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" "));Tr("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var ul="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),OI=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(ul));function ak(e,t){t=(t&4)!==0;for(var a=0;a<e.length;a++){var o=e[a],r=o.event;o=o.listeners;e:{var n=void 0;if(t)for(var s=o.length-1;0<=s;s--){var l=o[s],i=l.instance,u=l.currentTarget;if(l=l.listener,i!==n&&r.isPropagationStopped())break e;n=l,r.currentTarget=u;try{n(r)}catch(d){du(d)}r.currentTarget=null,n=i}else for(s=0;s<o.length;s++){if(l=o[s],i=l.instance,u=l.currentTarget,l=l.listener,i!==n&&r.isPropagationStopped())break e;n=l,r.currentTarget=u;try{n(r)}catch(d){du(d)}r.currentTarget=null,n=i}}}}function ae(e,t){var a=t[$d];a===void 0&&(a=t[$d]=new Set);var o=e+"__bubble";a.has(o)||(ok(t,e,2,!1),a.add(o))}function Hd(e,t,a){var o=0;t&&(o|=4),ok(a,e,o,t)}var Fi="_reactListening"+Math.random().toString(36).slice(2);function Em(e){if(!e[Fi]){e[Fi]=!0,Wy.forEach(function(a){a!=="selectionchange"&&(OI.has(a)||Hd(a,!1,e),Hd(a,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[Fi]||(t[Fi]=!0,Hd("selectionchange",!1,t))}}function ok(e,t,a,o){switch(gk(t)){case 2:var r=nw;break;case 8:r=sw;break;default:r=Mm}a=r.bind(null,t,a,e),r=void 0,!rf||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(r=!0),o?r!==void 0?e.addEventListener(t,a,{capture:!0,passive:r}):e.addEventListener(t,a,!0):r!==void 0?e.addEventListener(t,a,{passive:r}):e.addEventListener(t,a,!1)}function Fd(e,t,a,o,r){var n=o;if((t&1)===0&&(t&2)===0&&o!==null)e:for(;;){if(o===null)return;var s=o.tag;if(s===3||s===4){var l=o.stateNode.containerInfo;if(l===r)break;if(s===4)for(s=o.return;s!==null;){var i=s.tag;if((i===3||i===4)&&s.stateNode.containerInfo===r)return;s=s.return}for(;l!==null;){if(s=cn(l),s===null)return;if(i=s.tag,i===5||i===6||i===26||i===27){o=n=s;continue e}l=l.parentNode}}o=o.return}av(function(){var u=n,d=Wf(a),f=[];e:{var p=yv.get(e);if(p!==void 0){var h=_u,b=e;switch(e){case"keypress":if(Wi(a)===0)break e;case"keydown":case"keyup":h=wC;break;case"focusin":b="focus",h=kd;break;case"focusout":b="blur",h=kd;break;case"beforeblur":case"afterblur":h=kd;break;case"click":if(a.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":h=bg;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":h=pC;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":h=RC;break;case mv:case pv:case hv:h=yC;break;case gv:h=OC;break;case"scroll":case"scrollend":h=fC;break;case"wheel":h=PC;break;case"copy":case"cut":case"paste":h=bC;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":h=xg;break;case"toggle":case"beforetoggle":h=BC}var y=(t&4)!==0,x=!y&&(e==="scroll"||e==="scrollend"),c=y?p!==null?p+"Capture":null:p;y=[];for(var m=u,g;m!==null;){var k=m;if(g=k.stateNode,k=k.tag,k!==5&&k!==26&&k!==27||g===null||c===null||(k=tl(m,c),k!=null&&y.push(cl(m,k,g))),x)break;m=m.return}0<y.length&&(p=new h(p,b,null,a,d),f.push({event:p,listeners:y}))}}if((t&7)===0){e:{if(p=e==="mouseover"||e==="pointerover",h=e==="mouseout"||e==="pointerout",p&&a!==of&&(b=a.relatedTarget||a.fromElement)&&(cn(b)||b[Nn]))break e;if((h||p)&&(p=d.window===d?d:(p=d.ownerDocument)?p.defaultView||p.parentWindow:window,h?(b=a.relatedTarget||a.toElement,h=u,b=b?cn(b):null,b!==null&&(x=pl(b),y=b.tag,b!==x||y!==5&&y!==27&&y!==6)&&(b=null)):(h=null,b=u),h!==b)){if(y=bg,k="onMouseLeave",c="onMouseEnter",m="mouse",(e==="pointerout"||e==="pointerover")&&(y=xg,k="onPointerLeave",c="onPointerEnter",m="pointer"),x=h==null?p:Ns(h),g=b==null?p:Ns(b),p=new y(k,m+"leave",h,a,d),p.target=x,p.relatedTarget=g,k=null,cn(d)===u&&(y=new y(c,m+"enter",b,a,d),y.target=g,y.relatedTarget=x,k=y),x=k,h&&b)t:{for(y=DI,c=h,m=b,g=0,k=c;k;k=y(k))g++;k=0;for(var C=m;C;C=y(C))k++;for(;0<g-k;)c=y(c),g--;for(;0<k-g;)m=y(m),k--;for(;g--;){if(c===m||m!==null&&c===m.alternate){y=c;break t}c=y(c),m=y(m)}y=null}else y=null;h!==null&&my(f,p,h,y,!1),b!==null&&x!==null&&my(f,x,b,y,!0)}}e:{if(p=u?Ns(u):window,h=p.nodeName&&p.nodeName.toLowerCase(),h==="select"||h==="input"&&p.type==="file")var w=Ig;else if(Cg(p))if(iv)w=jC;else{w=GC;var S=FC}else h=p.nodeName,!h||h.toLowerCase()!=="input"||p.type!=="checkbox"&&p.type!=="radio"?u&&Qf(u.elementType)&&(w=Ig):w=VC;if(w&&(w=w(e,u))){lv(f,w,a,d);break e}S&&S(e,p,u),e==="focusout"&&u&&p.type==="number"&&u.memoizedProps.value!=null&&af(p,"number",p.value)}switch(S=u?Ns(u):window,e){case"focusin":(Cg(S)||S.contentEditable==="true")&&(mn=S,nf=u,Gs=null);break;case"focusout":Gs=nf=mn=null;break;case"mousedown":sf=!0;break;case"contextmenu":case"mouseup":case"dragend":sf=!1,Rg(f,a,d);break;case"selectionchange":if(QC)break;case"keydown":case"keyup":Rg(f,a,d)}var I;if(Zf)e:{switch(e){case"compositionstart":var O="onCompositionStart";break e;case"compositionend":O="onCompositionEnd";break e;case"compositionupdate":O="onCompositionUpdate";break e}O=void 0}else fn?nv(e,a)&&(O="onCompositionEnd"):e==="keydown"&&a.keyCode===229&&(O="onCompositionStart");O&&(rv&&a.locale!=="ko"&&(fn||O!=="onCompositionStart"?O==="onCompositionEnd"&&fn&&(I=ov()):(Po=d,Yf="value"in Po?Po.value:Po.textContent,fn=!0)),S=Tu(u,O),0<S.length&&(O=new kg(O,e,null,a,d),f.push({event:O,listeners:S}),I?O.data=I:(I=sv(a),I!==null&&(O.data=I)))),(I=qC?NC(e,a):UC(e,a))&&(O=Tu(u,"onBeforeInput"),0<O.length&&(S=new kg("onBeforeInput","beforeinput",null,a,d),f.push({event:S,listeners:O}),S.data=I)),EI(f,e,u,a,d)}ak(f,t)})}function cl(e,t,a){return{instance:e,listener:t,currentTarget:a}}function Tu(e,t){for(var a=t+"Capture",o=[];e!==null;){var r=e,n=r.stateNode;if(r=r.tag,r!==5&&r!==26&&r!==27||n===null||(r=tl(e,a),r!=null&&o.unshift(cl(e,r,n)),r=tl(e,t),r!=null&&o.push(cl(e,r,n))),e.tag===3)return o;e=e.return}return[]}function DI(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function my(e,t,a,o,r){for(var n=t._reactName,s=[];a!==null&&a!==o;){var l=a,i=l.alternate,u=l.stateNode;if(l=l.tag,i!==null&&i===o)break;l!==5&&l!==26&&l!==27||u===null||(i=u,r?(u=tl(a,n),u!=null&&s.unshift(cl(a,u,i))):r||(u=tl(a,n),u!=null&&s.push(cl(a,u,i)))),a=a.return}s.length!==0&&e.push({event:t,listeners:s})}var PI=/\r\n?/g,MI=/\u0000|\uFFFD/g;function py(e){return(typeof e=="string"?e:""+e).replace(PI,`
`).replace(MI,"")}function rk(e,t){return t=py(t),py(e)===t}function xe(e,t,a,o,r,n){switch(a){case"children":typeof o=="string"?t==="body"||t==="textarea"&&o===""||Rn(e,o):(typeof o=="number"||typeof o=="bigint")&&t!=="body"&&Rn(e,""+o);break;case"className":Oi(e,"class",o);break;case"tabIndex":Oi(e,"tabindex",o);break;case"dir":case"role":case"viewBox":case"width":case"height":Oi(e,a,o);break;case"style":tv(e,o,n);break;case"data":if(t!=="object"){Oi(e,"data",o);break}case"src":case"href":if(o===""&&(t!=="a"||a!=="href")){e.removeAttribute(a);break}if(o==null||typeof o=="function"||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=Xi(""+o),e.setAttribute(a,o);break;case"action":case"formAction":if(typeof o=="function"){e.setAttribute(a,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof n=="function"&&(a==="formAction"?(t!=="input"&&xe(e,t,"name",r.name,r,null),xe(e,t,"formEncType",r.formEncType,r,null),xe(e,t,"formMethod",r.formMethod,r,null),xe(e,t,"formTarget",r.formTarget,r,null)):(xe(e,t,"encType",r.encType,r,null),xe(e,t,"method",r.method,r,null),xe(e,t,"target",r.target,r,null)));if(o==null||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=Xi(""+o),e.setAttribute(a,o);break;case"onClick":o!=null&&(e.onclick=lo);break;case"onScroll":o!=null&&ae("scroll",e);break;case"onScrollEnd":o!=null&&ae("scrollend",e);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(A(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(A(60));e.innerHTML=a}}break;case"multiple":e.multiple=o&&typeof o!="function"&&typeof o!="symbol";break;case"muted":e.muted=o&&typeof o!="function"&&typeof o!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(o==null||typeof o=="function"||typeof o=="boolean"||typeof o=="symbol"){e.removeAttribute("xlink:href");break}a=Xi(""+o),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",a);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""+o):e.removeAttribute(a);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":o&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""):e.removeAttribute(a);break;case"capture":case"download":o===!0?e.setAttribute(a,""):o!==!1&&o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,o):e.removeAttribute(a);break;case"cols":case"rows":case"size":case"span":o!=null&&typeof o!="function"&&typeof o!="symbol"&&!isNaN(o)&&1<=o?e.setAttribute(a,o):e.removeAttribute(a);break;case"rowSpan":case"start":o==null||typeof o=="function"||typeof o=="symbol"||isNaN(o)?e.removeAttribute(a):e.setAttribute(a,o);break;case"popover":ae("beforetoggle",e),ae("toggle",e),ji(e,"popover",o);break;case"xlinkActuate":$a(e,"http://www.w3.org/1999/xlink","xlink:actuate",o);break;case"xlinkArcrole":$a(e,"http://www.w3.org/1999/xlink","xlink:arcrole",o);break;case"xlinkRole":$a(e,"http://www.w3.org/1999/xlink","xlink:role",o);break;case"xlinkShow":$a(e,"http://www.w3.org/1999/xlink","xlink:show",o);break;case"xlinkTitle":$a(e,"http://www.w3.org/1999/xlink","xlink:title",o);break;case"xlinkType":$a(e,"http://www.w3.org/1999/xlink","xlink:type",o);break;case"xmlBase":$a(e,"http://www.w3.org/XML/1998/namespace","xml:base",o);break;case"xmlLang":$a(e,"http://www.w3.org/XML/1998/namespace","xml:lang",o);break;case"xmlSpace":$a(e,"http://www.w3.org/XML/1998/namespace","xml:space",o);break;case"is":ji(e,"is",o);break;case"innerText":case"textContent":break;default:(!(2<a.length)||a[0]!=="o"&&a[0]!=="O"||a[1]!=="n"&&a[1]!=="N")&&(a=cC.get(a)||a,ji(e,a,o))}}function Of(e,t,a,o,r,n){switch(a){case"style":tv(e,o,n);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(A(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(A(60));e.innerHTML=a}}break;case"children":typeof o=="string"?Rn(e,o):(typeof o=="number"||typeof o=="bigint")&&Rn(e,""+o);break;case"onScroll":o!=null&&ae("scroll",e);break;case"onScrollEnd":o!=null&&ae("scrollend",e);break;case"onClick":o!=null&&(e.onclick=lo);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!Yy.hasOwnProperty(a))e:{if(a[0]==="o"&&a[1]==="n"&&(r=a.endsWith("Capture"),t=a.slice(2,r?a.length-7:void 0),n=e[Vt]||null,n=n!=null?n[a]:null,typeof n=="function"&&e.removeEventListener(t,n,r),typeof o=="function")){typeof n!="function"&&n!==null&&(a in e?e[a]=null:e.hasAttribute(a)&&e.removeAttribute(a)),e.addEventListener(t,o,r);break e}a in e?e[a]=o:o===!0?e.setAttribute(a,""):ji(e,a,o)}}}function wt(e,t,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":ae("error",e),ae("load",e);var o=!1,r=!1,n;for(n in a)if(a.hasOwnProperty(n)){var s=a[n];if(s!=null)switch(n){case"src":o=!0;break;case"srcSet":r=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(A(137,t));default:xe(e,t,n,s,a,null)}}r&&xe(e,t,"srcSet",a.srcSet,a,null),o&&xe(e,t,"src",a.src,a,null);return;case"input":ae("invalid",e);var l=n=s=r=null,i=null,u=null;for(o in a)if(a.hasOwnProperty(o)){var d=a[o];if(d!=null)switch(o){case"name":r=d;break;case"type":s=d;break;case"checked":i=d;break;case"defaultChecked":u=d;break;case"value":n=d;break;case"defaultValue":l=d;break;case"children":case"dangerouslySetInnerHTML":if(d!=null)throw Error(A(137,t));break;default:xe(e,t,o,d,a,null)}}Jy(e,n,l,i,u,s,r,!1);return;case"select":ae("invalid",e),o=s=n=null;for(r in a)if(a.hasOwnProperty(r)&&(l=a[r],l!=null))switch(r){case"value":n=l;break;case"defaultValue":s=l;break;case"multiple":o=l;default:xe(e,t,r,l,a,null)}t=n,a=s,e.multiple=!!o,t!=null?xn(e,!!o,t,!1):a!=null&&xn(e,!!o,a,!0);return;case"textarea":ae("invalid",e),n=r=o=null;for(s in a)if(a.hasOwnProperty(s)&&(l=a[s],l!=null))switch(s){case"value":o=l;break;case"defaultValue":r=l;break;case"children":n=l;break;case"dangerouslySetInnerHTML":if(l!=null)throw Error(A(91));break;default:xe(e,t,s,l,a,null)}ev(e,o,r,n);return;case"option":for(i in a)if(a.hasOwnProperty(i)&&(o=a[i],o!=null))switch(i){case"selected":e.selected=o&&typeof o!="function"&&typeof o!="symbol";break;default:xe(e,t,i,o,a,null)}return;case"dialog":ae("beforetoggle",e),ae("toggle",e),ae("cancel",e),ae("close",e);break;case"iframe":case"object":ae("load",e);break;case"video":case"audio":for(o=0;o<ul.length;o++)ae(ul[o],e);break;case"image":ae("error",e),ae("load",e);break;case"details":ae("toggle",e);break;case"embed":case"source":case"link":ae("error",e),ae("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(u in a)if(a.hasOwnProperty(u)&&(o=a[u],o!=null))switch(u){case"children":case"dangerouslySetInnerHTML":throw Error(A(137,t));default:xe(e,t,u,o,a,null)}return;default:if(Qf(t)){for(d in a)a.hasOwnProperty(d)&&(o=a[d],o!==void 0&&Of(e,t,d,o,a,void 0));return}}for(l in a)a.hasOwnProperty(l)&&(o=a[l],o!=null&&xe(e,t,l,o,a,null))}function BI(e,t,a,o){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var r=null,n=null,s=null,l=null,i=null,u=null,d=null;for(h in a){var f=a[h];if(a.hasOwnProperty(h)&&f!=null)switch(h){case"checked":break;case"value":break;case"defaultValue":i=f;default:o.hasOwnProperty(h)||xe(e,t,h,null,o,f)}}for(var p in o){var h=o[p];if(f=a[p],o.hasOwnProperty(p)&&(h!=null||f!=null))switch(p){case"type":n=h;break;case"name":r=h;break;case"checked":u=h;break;case"defaultChecked":d=h;break;case"value":s=h;break;case"defaultValue":l=h;break;case"children":case"dangerouslySetInnerHTML":if(h!=null)throw Error(A(137,t));break;default:h!==f&&xe(e,t,p,h,o,f)}}tf(e,s,l,i,u,d,n,r);return;case"select":h=s=l=p=null;for(n in a)if(i=a[n],a.hasOwnProperty(n)&&i!=null)switch(n){case"value":break;case"multiple":h=i;default:o.hasOwnProperty(n)||xe(e,t,n,null,o,i)}for(r in o)if(n=o[r],i=a[r],o.hasOwnProperty(r)&&(n!=null||i!=null))switch(r){case"value":p=n;break;case"defaultValue":l=n;break;case"multiple":s=n;default:n!==i&&xe(e,t,r,n,o,i)}t=l,a=s,o=h,p!=null?xn(e,!!a,p,!1):!!o!=!!a&&(t!=null?xn(e,!!a,t,!0):xn(e,!!a,a?[]:"",!1));return;case"textarea":h=p=null;for(l in a)if(r=a[l],a.hasOwnProperty(l)&&r!=null&&!o.hasOwnProperty(l))switch(l){case"value":break;case"children":break;default:xe(e,t,l,null,o,r)}for(s in o)if(r=o[s],n=a[s],o.hasOwnProperty(s)&&(r!=null||n!=null))switch(s){case"value":p=r;break;case"defaultValue":h=r;break;case"children":break;case"dangerouslySetInnerHTML":if(r!=null)throw Error(A(91));break;default:r!==n&&xe(e,t,s,r,o,n)}$y(e,p,h);return;case"option":for(var b in a)if(p=a[b],a.hasOwnProperty(b)&&p!=null&&!o.hasOwnProperty(b))switch(b){case"selected":e.selected=!1;break;default:xe(e,t,b,null,o,p)}for(i in o)if(p=o[i],h=a[i],o.hasOwnProperty(i)&&p!==h&&(p!=null||h!=null))switch(i){case"selected":e.selected=p&&typeof p!="function"&&typeof p!="symbol";break;default:xe(e,t,i,p,o,h)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var y in a)p=a[y],a.hasOwnProperty(y)&&p!=null&&!o.hasOwnProperty(y)&&xe(e,t,y,null,o,p);for(u in o)if(p=o[u],h=a[u],o.hasOwnProperty(u)&&p!==h&&(p!=null||h!=null))switch(u){case"children":case"dangerouslySetInnerHTML":if(p!=null)throw Error(A(137,t));break;default:xe(e,t,u,p,o,h)}return;default:if(Qf(t)){for(var x in a)p=a[x],a.hasOwnProperty(x)&&p!==void 0&&!o.hasOwnProperty(x)&&Of(e,t,x,void 0,o,p);for(d in o)p=o[d],h=a[d],!o.hasOwnProperty(d)||p===h||p===void 0&&h===void 0||Of(e,t,d,p,o,h);return}}for(var c in a)p=a[c],a.hasOwnProperty(c)&&p!=null&&!o.hasOwnProperty(c)&&xe(e,t,c,null,o,p);for(f in o)p=o[f],h=a[f],!o.hasOwnProperty(f)||p===h||p==null&&h==null||xe(e,t,f,p,o,h)}function hy(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function _I(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,a=performance.getEntriesByType("resource"),o=0;o<a.length;o++){var r=a[o],n=r.transferSize,s=r.initiatorType,l=r.duration;if(n&&l&&hy(s)){for(s=0,l=r.responseEnd,o+=1;o<a.length;o++){var i=a[o],u=i.startTime;if(u>l)break;var d=i.transferSize,f=i.initiatorType;d&&hy(f)&&(i=i.responseEnd,s+=d*(i<l?1:(l-u)/(i-u)))}if(--o,t+=8*(n+s)/(r.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var Df=null,Pf=null;function Ru(e){return e.nodeType===9?e:e.ownerDocument}function gy(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function nk(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Mf(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var Gd=null;function qI(){var e=window.event;return e&&e.type==="popstate"?e===Gd?!1:(Gd=e,!0):(Gd=null,!1)}var sk=typeof setTimeout=="function"?setTimeout:void 0,NI=typeof clearTimeout=="function"?clearTimeout:void 0,yy=typeof Promise=="function"?Promise:void 0,UI=typeof queueMicrotask=="function"?queueMicrotask:typeof yy<"u"?function(e){return yy.resolve(null).then(e).catch(zI)}:sk;function zI(e){setTimeout(function(){throw e})}function Zo(e){return e==="head"}function vy(e,t){var a=t,o=0;do{var r=a.nextSibling;if(e.removeChild(a),r&&r.nodeType===8)if(a=r.data,a==="/$"||a==="/&"){if(o===0){e.removeChild(r),qn(t);return}o--}else if(a==="$"||a==="$?"||a==="$~"||a==="$!"||a==="&")o++;else if(a==="html")$s(e.ownerDocument.documentElement);else if(a==="head"){a=e.ownerDocument.head,$s(a);for(var n=a.firstChild;n;){var s=n.nextSibling,l=n.nodeName;n[vl]||l==="SCRIPT"||l==="STYLE"||l==="LINK"&&n.rel.toLowerCase()==="stylesheet"||a.removeChild(n),n=s}}else a==="body"&&$s(e.ownerDocument.body);a=r}while(a);qn(t)}function by(e,t){var a=e;e=0;do{var o=a.nextSibling;if(a.nodeType===1?t?(a._stashedDisplay=a.style.display,a.style.display="none"):(a.style.display=a._stashedDisplay||"",a.getAttribute("style")===""&&a.removeAttribute("style")):a.nodeType===3&&(t?(a._stashedText=a.nodeValue,a.nodeValue=""):a.nodeValue=a._stashedText||""),o&&o.nodeType===8)if(a=o.data,a==="/$"){if(e===0)break;e--}else a!=="$"&&a!=="$?"&&a!=="$~"&&a!=="$!"||e++;a=o}while(a)}function Bf(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var a=t;switch(t=t.nextSibling,a.nodeName){case"HTML":case"HEAD":case"BODY":Bf(a),Xf(a);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(a.rel.toLowerCase()==="stylesheet")continue}e.removeChild(a)}}function HI(e,t,a,o){for(;e.nodeType===1;){var r=a;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!o&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(o){if(!e[vl])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(n=e.getAttribute("rel"),n==="stylesheet"&&e.hasAttribute("data-precedence"))break;if(n!==r.rel||e.getAttribute("href")!==(r.href==null||r.href===""?null:r.href)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin)||e.getAttribute("title")!==(r.title==null?null:r.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(n=e.getAttribute("src"),(n!==(r.src==null?null:r.src)||e.getAttribute("type")!==(r.type==null?null:r.type)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin))&&n&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var n=r.name==null?null:""+r.name;if(r.type==="hidden"&&e.getAttribute("name")===n)return e}else return e;if(e=xa(e.nextSibling),e===null)break}return null}function FI(e,t,a){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!a||(e=xa(e.nextSibling),e===null))return null;return e}function lk(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=xa(e.nextSibling),e===null))return null;return e}function _f(e){return e.data==="$?"||e.data==="$~"}function qf(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function GI(e,t){var a=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||a.readyState!=="loading")t();else{var o=function(){t(),a.removeEventListener("DOMContentLoaded",o)};a.addEventListener("DOMContentLoaded",o),e._reactRetry=o}}function xa(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var Nf=null;function ky(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="/$"||a==="/&"){if(t===0)return xa(e.nextSibling);t--}else a!=="$"&&a!=="$!"&&a!=="$?"&&a!=="$~"&&a!=="&"||t++}e=e.nextSibling}return null}function xy(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="$"||a==="$!"||a==="$?"||a==="$~"||a==="&"){if(t===0)return e;t--}else a!=="/$"&&a!=="/&"||t++}e=e.previousSibling}return null}function ik(e,t,a){switch(t=Ru(a),e){case"html":if(e=t.documentElement,!e)throw Error(A(452));return e;case"head":if(e=t.head,!e)throw Error(A(453));return e;case"body":if(e=t.body,!e)throw Error(A(454));return e;default:throw Error(A(451))}}function $s(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);Xf(e)}var Sa=new Map,Sy=new Set;function Eu(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var vo=me.d;me.d={f:VI,r:jI,D:XI,C:QI,L:WI,m:YI,X:ZI,S:KI,M:JI};function VI(){var e=vo.f(),t=Qu();return e||t}function jI(e){var t=Un(e);t!==null&&t.tag===5&&t.type==="form"?tb(t):vo.r(e)}var Gn=typeof document>"u"?null:document;function uk(e,t,a){var o=Gn;if(o&&typeof t=="string"&&t){var r=ya(t);r='link[rel="'+e+'"][href="'+r+'"]',typeof a=="string"&&(r+='[crossorigin="'+a+'"]'),Sy.has(r)||(Sy.add(r),e={rel:e,crossOrigin:a,href:t},o.querySelector(r)===null&&(t=o.createElement("link"),wt(t,"link",e),bt(t),o.head.appendChild(t)))}}function XI(e){vo.D(e),uk("dns-prefetch",e,null)}function QI(e,t){vo.C(e,t),uk("preconnect",e,t)}function WI(e,t,a){vo.L(e,t,a);var o=Gn;if(o&&e&&t){var r='link[rel="preload"][as="'+ya(t)+'"]';t==="image"&&a&&a.imageSrcSet?(r+='[imagesrcset="'+ya(a.imageSrcSet)+'"]',typeof a.imageSizes=="string"&&(r+='[imagesizes="'+ya(a.imageSizes)+'"]')):r+='[href="'+ya(e)+'"]';var n=r;switch(t){case"style":n=_n(e);break;case"script":n=Vn(e)}Sa.has(n)||(e=Be({rel:"preload",href:t==="image"&&a&&a.imageSrcSet?void 0:e,as:t},a),Sa.set(n,e),o.querySelector(r)!==null||t==="style"&&o.querySelector(Cl(n))||t==="script"&&o.querySelector(Il(n))||(t=o.createElement("link"),wt(t,"link",e),bt(t),o.head.appendChild(t)))}}function YI(e,t){vo.m(e,t);var a=Gn;if(a&&e){var o=t&&typeof t.as=="string"?t.as:"script",r='link[rel="modulepreload"][as="'+ya(o)+'"][href="'+ya(e)+'"]',n=r;switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":n=Vn(e)}if(!Sa.has(n)&&(e=Be({rel:"modulepreload",href:e},t),Sa.set(n,e),a.querySelector(r)===null)){switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(a.querySelector(Il(n)))return}o=a.createElement("link"),wt(o,"link",e),bt(o),a.head.appendChild(o)}}}function KI(e,t,a){vo.S(e,t,a);var o=Gn;if(o&&e){var r=kn(o).hoistableStyles,n=_n(e);t=t||"default";var s=r.get(n);if(!s){var l={loading:0,preload:null};if(s=o.querySelector(Cl(n)))l.loading=5;else{e=Be({rel:"stylesheet",href:e,"data-precedence":t},a),(a=Sa.get(n))&&Om(e,a);var i=s=o.createElement("link");bt(i),wt(i,"link",e),i._p=new Promise(function(u,d){i.onload=u,i.onerror=d}),i.addEventListener("load",function(){l.loading|=1}),i.addEventListener("error",function(){l.loading|=2}),l.loading|=4,au(s,t,o)}s={type:"stylesheet",instance:s,count:1,state:l},r.set(n,s)}}}function ZI(e,t){vo.X(e,t);var a=Gn;if(a&&e){var o=kn(a).hoistableScripts,r=Vn(e),n=o.get(r);n||(n=a.querySelector(Il(r)),n||(e=Be({src:e,async:!0},t),(t=Sa.get(r))&&Dm(e,t),n=a.createElement("script"),bt(n),wt(n,"link",e),a.head.appendChild(n)),n={type:"script",instance:n,count:1,state:null},o.set(r,n))}}function JI(e,t){vo.M(e,t);var a=Gn;if(a&&e){var o=kn(a).hoistableScripts,r=Vn(e),n=o.get(r);n||(n=a.querySelector(Il(r)),n||(e=Be({src:e,async:!0,type:"module"},t),(t=Sa.get(r))&&Dm(e,t),n=a.createElement("script"),bt(n),wt(n,"link",e),a.head.appendChild(n)),n={type:"script",instance:n,count:1,state:null},o.set(r,n))}}function Ly(e,t,a,o){var r=(r=qo.current)?Eu(r):null;if(!r)throw Error(A(446));switch(e){case"meta":case"title":return null;case"style":return typeof a.precedence=="string"&&typeof a.href=="string"?(t=_n(a.href),a=kn(r).hoistableStyles,o=a.get(t),o||(o={type:"style",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};case"link":if(a.rel==="stylesheet"&&typeof a.href=="string"&&typeof a.precedence=="string"){e=_n(a.href);var n=kn(r).hoistableStyles,s=n.get(e);if(s||(r=r.ownerDocument||r,s={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},n.set(e,s),(n=r.querySelector(Cl(e)))&&!n._p&&(s.instance=n,s.state.loading=5),Sa.has(e)||(a={rel:"preload",as:"style",href:a.href,crossOrigin:a.crossOrigin,integrity:a.integrity,media:a.media,hrefLang:a.hrefLang,referrerPolicy:a.referrerPolicy},Sa.set(e,a),n||$I(r,e,a,s.state))),t&&o===null)throw Error(A(528,""));return s}if(t&&o!==null)throw Error(A(529,""));return null;case"script":return t=a.async,a=a.src,typeof a=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=Vn(a),a=kn(r).hoistableScripts,o=a.get(t),o||(o={type:"script",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};default:throw Error(A(444,e))}}function _n(e){return'href="'+ya(e)+'"'}function Cl(e){return'link[rel="stylesheet"]['+e+"]"}function ck(e){return Be({},e,{"data-precedence":e.precedence,precedence:null})}function $I(e,t,a,o){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?o.loading=1:(t=e.createElement("link"),o.preload=t,t.addEventListener("load",function(){return o.loading|=1}),t.addEventListener("error",function(){return o.loading|=2}),wt(t,"link",a),bt(t),e.head.appendChild(t))}function Vn(e){return'[src="'+ya(e)+'"]'}function Il(e){return"script[async]"+e}function Cy(e,t,a){if(t.count++,t.instance===null)switch(t.type){case"style":var o=e.querySelector('style[data-href~="'+ya(a.href)+'"]');if(o)return t.instance=o,bt(o),o;var r=Be({},a,{"data-href":a.href,"data-precedence":a.precedence,href:null,precedence:null});return o=(e.ownerDocument||e).createElement("style"),bt(o),wt(o,"style",r),au(o,a.precedence,e),t.instance=o;case"stylesheet":r=_n(a.href);var n=e.querySelector(Cl(r));if(n)return t.state.loading|=4,t.instance=n,bt(n),n;o=ck(a),(r=Sa.get(r))&&Om(o,r),n=(e.ownerDocument||e).createElement("link"),bt(n);var s=n;return s._p=new Promise(function(l,i){s.onload=l,s.onerror=i}),wt(n,"link",o),t.state.loading|=4,au(n,a.precedence,e),t.instance=n;case"script":return n=Vn(a.src),(r=e.querySelector(Il(n)))?(t.instance=r,bt(r),r):(o=a,(r=Sa.get(n))&&(o=Be({},a),Dm(o,r)),e=e.ownerDocument||e,r=e.createElement("script"),bt(r),wt(r,"link",o),e.head.appendChild(r),t.instance=r);case"void":return null;default:throw Error(A(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(o=t.instance,t.state.loading|=4,au(o,a.precedence,e));return t.instance}function au(e,t,a){for(var o=a.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),r=o.length?o[o.length-1]:null,n=r,s=0;s<o.length;s++){var l=o[s];if(l.dataset.precedence===t)n=l;else if(n!==r)break}n?n.parentNode.insertBefore(e,n.nextSibling):(t=a.nodeType===9?a.head:a,t.insertBefore(e,t.firstChild))}function Om(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function Dm(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var ou=null;function Iy(e,t,a){if(ou===null){var o=new Map,r=ou=new Map;r.set(a,o)}else r=ou,o=r.get(a),o||(o=new Map,r.set(a,o));if(o.has(e))return o;for(o.set(e,null),a=a.getElementsByTagName(e),r=0;r<a.length;r++){var n=a[r];if(!(n[vl]||n[Lt]||e==="link"&&n.getAttribute("rel")==="stylesheet")&&n.namespaceURI!=="http://www.w3.org/2000/svg"){var s=n.getAttribute(t)||"";s=e+s;var l=o.get(s);l?l.push(n):o.set(s,[n])}}return o}function wy(e,t,a){e=e.ownerDocument||e,e.head.insertBefore(a,t==="title"?e.querySelector("head > title"):null)}function ew(e,t,a){if(a===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function dk(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function tw(e,t,a,o){if(a.type==="stylesheet"&&(typeof o.media!="string"||matchMedia(o.media).matches!==!1)&&(a.state.loading&4)===0){if(a.instance===null){var r=_n(o.href),n=t.querySelector(Cl(r));if(n){t=n._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Ou.bind(e),t.then(e,e)),a.state.loading|=4,a.instance=n,bt(n);return}n=t.ownerDocument||t,o=ck(o),(r=Sa.get(r))&&Om(o,r),n=n.createElement("link"),bt(n);var s=n;s._p=new Promise(function(l,i){s.onload=l,s.onerror=i}),wt(n,"link",o),a.instance=n}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(a,t),(t=a.state.preload)&&(a.state.loading&3)===0&&(e.count++,a=Ou.bind(e),t.addEventListener("load",a),t.addEventListener("error",a))}}var Vd=0;function aw(e,t){return e.stylesheets&&e.count===0&&ru(e,e.stylesheets),0<e.count||0<e.imgCount?function(a){var o=setTimeout(function(){if(e.stylesheets&&ru(e,e.stylesheets),e.unsuspend){var n=e.unsuspend;e.unsuspend=null,n()}},6e4+t);0<e.imgBytes&&Vd===0&&(Vd=62500*_I());var r=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&ru(e,e.stylesheets),e.unsuspend)){var n=e.unsuspend;e.unsuspend=null,n()}},(e.imgBytes>Vd?50:800)+t);return e.unsuspend=a,function(){e.unsuspend=null,clearTimeout(o),clearTimeout(r)}}:null}function Ou(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)ru(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Du=null;function ru(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Du=new Map,t.forEach(ow,e),Du=null,Ou.call(e))}function ow(e,t){if(!(t.state.loading&4)){var a=Du.get(e);if(a)var o=a.get(null);else{a=new Map,Du.set(e,a);for(var r=e.querySelectorAll("link[data-precedence],style[data-precedence]"),n=0;n<r.length;n++){var s=r[n];(s.nodeName==="LINK"||s.getAttribute("media")!=="not all")&&(a.set(s.dataset.precedence,s),o=s)}o&&a.set(null,o)}r=t.instance,s=r.getAttribute("data-precedence"),n=a.get(s)||o,n===o&&a.set(null,r),a.set(s,r),this.count++,o=Ou.bind(this),r.addEventListener("load",o),r.addEventListener("error",o),n?n.parentNode.insertBefore(r,n.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(r,e.firstChild)),t.state.loading|=4}}var dl={$$typeof:so,Provider:null,Consumer:null,_currentValue:vr,_currentValue2:vr,_threadCount:0};function rw(e,t,a,o,r,n,s,l,i){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=gd(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=gd(0),this.hiddenUpdates=gd(null),this.identifierPrefix=o,this.onUncaughtError=r,this.onCaughtError=n,this.onRecoverableError=s,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=i,this.incompleteTransitions=new Map}function fk(e,t,a,o,r,n,s,l,i,u,d,f){return e=new rw(e,t,a,s,i,u,d,f,l),t=1,n===!0&&(t|=24),n=aa(3,null,null,t),e.current=n,n.stateNode=e,t=rm(),t.refCount++,e.pooledCache=t,t.refCount++,n.memoizedState={element:o,isDehydrated:a,cache:t},lm(n),e}function mk(e){return e?(e=gn,e):gn}function pk(e,t,a,o,r,n){r=mk(r),o.context===null?o.context=r:o.pendingContext=r,o=Uo(t),o.payload={element:a},n=n===void 0?null:n,n!==null&&(o.callback=n),a=zo(e,o,t),a!==null&&(Gt(a,e,t),js(a,e,t))}function Ay(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var a=e.retryLane;e.retryLane=a!==0&&a<t?a:t}}function Pm(e,t){Ay(e,t),(e=e.alternate)&&Ay(e,t)}function hk(e){if(e.tag===13||e.tag===31){var t=Or(e,67108864);t!==null&&Gt(t,e,67108864),Pm(e,67108864)}}function Ty(e){if(e.tag===13||e.tag===31){var t=la();t=Vf(t);var a=Or(e,t);a!==null&&Gt(a,e,t),Pm(e,t)}}var Pu=!0;function nw(e,t,a,o){var r=j.T;j.T=null;var n=me.p;try{me.p=2,Mm(e,t,a,o)}finally{me.p=n,j.T=r}}function sw(e,t,a,o){var r=j.T;j.T=null;var n=me.p;try{me.p=8,Mm(e,t,a,o)}finally{me.p=n,j.T=r}}function Mm(e,t,a,o){if(Pu){var r=Uf(o);if(r===null)Fd(e,t,o,Mu,a),Ry(e,o);else if(iw(r,e,t,a,o))o.stopPropagation();else if(Ry(e,o),t&4&&-1<lw.indexOf(e)){for(;r!==null;){var n=Un(r);if(n!==null)switch(n.tag){case 3:if(n=n.stateNode,n.current.memoizedState.isDehydrated){var s=hr(n.pendingLanes);if(s!==0){var l=n;for(l.pendingLanes|=2,l.entangledLanes|=2;s;){var i=1<<31-sa(s);l.entanglements[1]|=i,s&=~i}Xa(n),(fe&6)===0&&(Lu=ra()+500,Ll(0,!1))}}break;case 31:case 13:l=Or(n,2),l!==null&&Gt(l,n,2),Qu(),Pm(n,2)}if(n=Uf(o),n===null&&Fd(e,t,o,Mu,a),n===r)break;r=n}r!==null&&o.stopPropagation()}else Fd(e,t,o,null,a)}}function Uf(e){return e=Wf(e),Bm(e)}var Mu=null;function Bm(e){if(Mu=null,e=cn(e),e!==null){var t=pl(e);if(t===null)e=null;else{var a=t.tag;if(a===13){if(e=By(t),e!==null)return e;e=null}else if(a===31){if(e=_y(t),e!==null)return e;e=null}else if(a===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Mu=e,null}function gk(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(WL()){case zy:return 2;case Hy:return 8;case uu:case YL:return 32;case Fy:return 268435456;default:return 32}default:return 32}}var zf=!1,Go=null,Vo=null,jo=null,fl=new Map,ml=new Map,Oo=[],lw="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function Ry(e,t){switch(e){case"focusin":case"focusout":Go=null;break;case"dragenter":case"dragleave":Vo=null;break;case"mouseover":case"mouseout":jo=null;break;case"pointerover":case"pointerout":fl.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":ml.delete(t.pointerId)}}function Ms(e,t,a,o,r,n){return e===null||e.nativeEvent!==n?(e={blockedOn:t,domEventName:a,eventSystemFlags:o,nativeEvent:n,targetContainers:[r]},t!==null&&(t=Un(t),t!==null&&hk(t)),e):(e.eventSystemFlags|=o,t=e.targetContainers,r!==null&&t.indexOf(r)===-1&&t.push(r),e)}function iw(e,t,a,o,r){switch(t){case"focusin":return Go=Ms(Go,e,t,a,o,r),!0;case"dragenter":return Vo=Ms(Vo,e,t,a,o,r),!0;case"mouseover":return jo=Ms(jo,e,t,a,o,r),!0;case"pointerover":var n=r.pointerId;return fl.set(n,Ms(fl.get(n)||null,e,t,a,o,r)),!0;case"gotpointercapture":return n=r.pointerId,ml.set(n,Ms(ml.get(n)||null,e,t,a,o,r)),!0}return!1}function yk(e){var t=cn(e.target);if(t!==null){var a=pl(t);if(a!==null){if(t=a.tag,t===13){if(t=By(a),t!==null){e.blockedOn=t,fg(e.priority,function(){Ty(a)});return}}else if(t===31){if(t=_y(a),t!==null){e.blockedOn=t,fg(e.priority,function(){Ty(a)});return}}else if(t===3&&a.stateNode.current.memoizedState.isDehydrated){e.blockedOn=a.tag===3?a.stateNode.containerInfo:null;return}}}e.blockedOn=null}function nu(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var a=Uf(e.nativeEvent);if(a===null){a=e.nativeEvent;var o=new a.constructor(a.type,a);of=o,a.target.dispatchEvent(o),of=null}else return t=Un(a),t!==null&&hk(t),e.blockedOn=a,!1;t.shift()}return!0}function Ey(e,t,a){nu(e)&&a.delete(t)}function uw(){zf=!1,Go!==null&&nu(Go)&&(Go=null),Vo!==null&&nu(Vo)&&(Vo=null),jo!==null&&nu(jo)&&(jo=null),fl.forEach(Ey),ml.forEach(Ey)}function Gi(e,t){e.blockedOn===t&&(e.blockedOn=null,zf||(zf=!0,it.unstable_scheduleCallback(it.unstable_NormalPriority,uw)))}var Vi=null;function Oy(e){Vi!==e&&(Vi=e,it.unstable_scheduleCallback(it.unstable_NormalPriority,function(){Vi===e&&(Vi=null);for(var t=0;t<e.length;t+=3){var a=e[t],o=e[t+1],r=e[t+2];if(typeof o!="function"){if(Bm(o||a)===null)continue;break}var n=Un(a);n!==null&&(e.splice(t,3),t-=3,kf(n,{pending:!0,data:r,method:a.method,action:o},o,r))}}))}function qn(e){function t(i){return Gi(i,e)}Go!==null&&Gi(Go,e),Vo!==null&&Gi(Vo,e),jo!==null&&Gi(jo,e),fl.forEach(t),ml.forEach(t);for(var a=0;a<Oo.length;a++){var o=Oo[a];o.blockedOn===e&&(o.blockedOn=null)}for(;0<Oo.length&&(a=Oo[0],a.blockedOn===null);)yk(a),a.blockedOn===null&&Oo.shift();if(a=(e.ownerDocument||e).$$reactFormReplay,a!=null)for(o=0;o<a.length;o+=3){var r=a[o],n=a[o+1],s=r[Vt]||null;if(typeof n=="function")s||Oy(a);else if(s){var l=null;if(n&&n.hasAttribute("formAction")){if(r=n,s=n[Vt]||null)l=s.formAction;else if(Bm(r)!==null)continue}else l=s.action;typeof l=="function"?a[o+1]=l:(a.splice(o,3),o-=3),Oy(a)}}}function vk(){function e(n){n.canIntercept&&n.info==="react-transition"&&n.intercept({handler:function(){return new Promise(function(s){return r=s})},focusReset:"manual",scroll:"manual"})}function t(){r!==null&&(r(),r=null),o||setTimeout(a,20)}function a(){if(!o&&!navigation.transition){var n=navigation.currentEntry;n&&n.url!=null&&navigation.navigate(n.url,{state:n.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var o=!1,r=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(a,100),function(){o=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),r!==null&&(r(),r=null)}}}function _m(e){this._internalRoot=e}Ku.prototype.render=_m.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(A(409));var a=t.current,o=la();pk(a,o,e,t,null,null)};Ku.prototype.unmount=_m.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;pk(e.current,2,null,e,null,null),Qu(),t[Nn]=null}};function Ku(e){this._internalRoot=e}Ku.prototype.unstable_scheduleHydration=function(e){if(e){var t=Qy();e={blockedOn:null,target:e,priority:t};for(var a=0;a<Oo.length&&t!==0&&t<Oo[a].priority;a++);Oo.splice(a,0,e),a===0&&yk(e)}};var Dy=Py.version;if(Dy!=="19.2.4")throw Error(A(527,Dy,"19.2.4"));me.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(A(188)):(e=Object.keys(e).join(","),Error(A(268,e)));return e=HL(t),e=e!==null?qy(e):null,e=e===null?null:e.stateNode,e};var cw={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:j,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Bs=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Bs.isDisabled&&Bs.supportsFiber))try{hl=Bs.inject(cw),na=Bs}catch{}var Bs;Zu.createRoot=function(e,t){if(!My(e))throw Error(A(299));var a=!1,o="",r=ub,n=cb,s=db;return t!=null&&(t.unstable_strictMode===!0&&(a=!0),t.identifierPrefix!==void 0&&(o=t.identifierPrefix),t.onUncaughtError!==void 0&&(r=t.onUncaughtError),t.onCaughtError!==void 0&&(n=t.onCaughtError),t.onRecoverableError!==void 0&&(s=t.onRecoverableError)),t=fk(e,1,!1,null,null,a,o,null,r,n,s,vk),e[Nn]=t.current,Em(e),new _m(t)};Zu.hydrateRoot=function(e,t,a){if(!My(e))throw Error(A(299));var o=!1,r="",n=ub,s=cb,l=db,i=null;return a!=null&&(a.unstable_strictMode===!0&&(o=!0),a.identifierPrefix!==void 0&&(r=a.identifierPrefix),a.onUncaughtError!==void 0&&(n=a.onUncaughtError),a.onCaughtError!==void 0&&(s=a.onCaughtError),a.onRecoverableError!==void 0&&(l=a.onRecoverableError),a.formState!==void 0&&(i=a.formState)),t=fk(e,1,!0,t,a??null,o,r,i,n,s,l,vk),t.context=mk(null),a=t.current,o=la(),o=Vf(o),r=Uo(o),r.callback=null,zo(a,r,o),a=o,t.current.lanes=a,yl(t,a),Xa(t),e[Nn]=t.current,Em(e),new Ku(t)};Zu.version="19.2.4"});var Sk=Ua((hE,xk)=>{"use strict";function kk(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(kk)}catch(e){console.error(e)}}kk(),xk.exports=bk()});var Ak=Ua(ec=>{"use strict";var dw=Symbol.for("react.transitional.element"),fw=Symbol.for("react.fragment");function wk(e,t,a){var o=null;if(a!==void 0&&(o=""+a),t.key!==void 0&&(o=""+t.key),"key"in t){a={};for(var r in t)r!=="key"&&(a[r]=t[r])}else a=t;return t=a.ref,{$$typeof:dw,type:e,key:o,ref:t!==void 0?t:null,props:a}}ec.Fragment=fw;ec.jsx=wk;ec.jsxs=wk});var ee=Ua((xE,Tk)=>{"use strict";Tk.exports=Ak()});var Je=R(Y(),1),lL=R(Sk(),1);var Ju=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var $u=R(Y(),1),qm=(0,$u.createContext)(null);function Jo(){let e=(0,$u.useContext)(qm);if(!e)throw new Error("\u672A\u53D6\u5F97\u706F\u5854\u76D8\u70B9\u8EAB\u4EFD");return e}var Lk=R(Y(),1),wl=(0,Lk.createContext)(null);var ot=R(Y(),1);var Ik=R(Y(),1);function Ck(e,t){if(typeof e=="function")return e(t);e!=null&&(e.current=t)}function Pr(...e){return t=>{let a=!1,o=e.map(r=>{let n=Ck(r,t);return!a&&typeof n=="function"&&(a=!0),n});if(a)return()=>{for(let r=0;r<o.length;r++){let n=o[r];typeof n=="function"?n():Ck(e[r],null)}}}}function Oa(...e){return Ik.useCallback(Pr(...e),e)}var tc=R(ee(),1),mw=Symbol.for("react.lazy"),ac=ot[" use ".trim().toString()];function pw(e){return typeof e=="object"&&e!==null&&"then"in e}function Rk(e){return e!=null&&typeof e=="object"&&"$$typeof"in e&&e.$$typeof===mw&&"_payload"in e&&pw(e._payload)}function hw(e){let t=gw(e),a=ot.forwardRef((o,r)=>{let{children:n,...s}=o;Rk(n)&&typeof ac=="function"&&(n=ac(n._payload));let l=ot.Children.toArray(n),i=l.find(vw);if(i){let u=i.props.children,d=l.map(f=>f===i?ot.Children.count(u)>1?ot.Children.only(null):ot.isValidElement(u)?u.props.children:null:f);return(0,tc.jsx)(t,{...s,ref:r,children:ot.isValidElement(u)?ot.cloneElement(u,void 0,d):null})}return(0,tc.jsx)(t,{...s,ref:r,children:n})});return a.displayName=`${e}.Slot`,a}var oc=hw("Slot");function gw(e){let t=ot.forwardRef((a,o)=>{let{children:r,...n}=a;if(Rk(r)&&typeof ac=="function"&&(r=ac(r._payload)),ot.isValidElement(r)){let s=kw(r),l=bw(n,r.props);return r.type!==ot.Fragment&&(l.ref=o?Pr(o,s):s),ot.cloneElement(r,l)}return ot.Children.count(r)>1?ot.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var yw=Symbol("radix.slottable");function vw(e){return ot.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===yw}function bw(e,t){let a={...t};for(let o in t){let r=e[o],n=t[o];/^on[A-Z]/.test(o)?r&&n?a[o]=(...l)=>{let i=n(...l);return r(...l),i}:r&&(a[o]=r):o==="style"?a[o]={...r,...n}:o==="className"&&(a[o]=[r,n].filter(Boolean).join(" "))}return{...e,...a}}function kw(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}function Ek(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=Ek(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Ok(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=Ek(e))&&(o&&(o+=" "),o+=t);return o}var Dk=e=>typeof e=="boolean"?`${e}`:e===0?"0":e,Pk=Ok,rc=(e,t)=>a=>{var o;if(t?.variants==null)return Pk(e,a?.class,a?.className);let{variants:r,defaultVariants:n}=t,s=Object.keys(r).map(u=>{let d=a?.[u],f=n?.[u];if(d===null)return null;let p=Dk(d)||Dk(f);return r[u][p]}),l=a&&Object.entries(a).reduce((u,d)=>{let[f,p]=d;return p===void 0||(u[f]=p),u},{}),i=t==null||(o=t.compoundVariants)===null||o===void 0?void 0:o.reduce((u,d)=>{let{class:f,className:p,...h}=d;return Object.entries(h).every(b=>{let[y,x]=b;return Array.isArray(x)?x.includes({...n,...l}[y]):{...n,...l}[y]===x})?[...u,f,p]:u},[]);return Pk(e,s,i,a?.class,a?.className)};function Mk(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=Mk(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Bk(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=Mk(e))&&(o&&(o+=" "),o+=t);return o}var xw=(e,t)=>{let a=new Array(e.length+t.length);for(let o=0;o<e.length;o++)a[o]=e[o];for(let o=0;o<t.length;o++)a[e.length+o]=t[o];return a},Sw=(e,t)=>({classGroupId:e,validator:t}),zk=(e=new Map,t=null,a)=>({nextPart:e,validators:t,classGroupId:a});var _k=[],Lw="arbitrary..",Cw=e=>{let t=ww(e),{conflictingClassGroups:a,conflictingClassGroupModifiers:o}=e;return{getClassGroupId:s=>{if(s.startsWith("[")&&s.endsWith("]"))return Iw(s);let l=s.split("-"),i=l[0]===""&&l.length>1?1:0;return Hk(l,i,t)},getConflictingClassGroupIds:(s,l)=>{if(l){let i=o[s],u=a[s];return i?u?xw(u,i):i:u||_k}return a[s]||_k}}},Hk=(e,t,a)=>{if(e.length-t===0)return a.classGroupId;let r=e[t],n=a.nextPart.get(r);if(n){let u=Hk(e,t+1,n);if(u)return u}let s=a.validators;if(s===null)return;let l=t===0?e.join("-"):e.slice(t).join("-"),i=s.length;for(let u=0;u<i;u++){let d=s[u];if(d.validator(l))return d.classGroupId}},Iw=e=>e.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let t=e.slice(1,-1),a=t.indexOf(":"),o=t.slice(0,a);return o?Lw+o:void 0})(),ww=e=>{let{theme:t,classGroups:a}=e;return Aw(a,t)},Aw=(e,t)=>{let a=zk();for(let o in e){let r=e[o];zm(r,a,o,t)}return a},zm=(e,t,a,o)=>{let r=e.length;for(let n=0;n<r;n++){let s=e[n];Tw(s,t,a,o)}},Tw=(e,t,a,o)=>{if(typeof e=="string"){Rw(e,t,a);return}if(typeof e=="function"){Ew(e,t,a,o);return}Ow(e,t,a,o)},Rw=(e,t,a)=>{let o=e===""?t:Fk(t,e);o.classGroupId=a},Ew=(e,t,a,o)=>{if(Dw(e)){zm(e(o),t,a,o);return}t.validators===null&&(t.validators=[]),t.validators.push(Sw(a,e))},Ow=(e,t,a,o)=>{let r=Object.entries(e),n=r.length;for(let s=0;s<n;s++){let[l,i]=r[s];zm(i,Fk(t,l),a,o)}},Fk=(e,t)=>{let a=e,o=t.split("-"),r=o.length;for(let n=0;n<r;n++){let s=o[n],l=a.nextPart.get(s);l||(l=zk(),a.nextPart.set(s,l)),a=l}return a},Dw=e=>"isThemeGetter"in e&&e.isThemeGetter===!0,Pw=e=>{if(e<1)return{get:()=>{},set:()=>{}};let t=0,a=Object.create(null),o=Object.create(null),r=(n,s)=>{a[n]=s,t++,t>e&&(t=0,o=a,a=Object.create(null))};return{get(n){let s=a[n];if(s!==void 0)return s;if((s=o[n])!==void 0)return r(n,s),s},set(n,s){n in a?a[n]=s:r(n,s)}}};var Mw=[],qk=(e,t,a,o,r)=>({modifiers:e,hasImportantModifier:t,baseClassName:a,maybePostfixModifierPosition:o,isExternal:r}),Bw=e=>{let{prefix:t,experimentalParseClassName:a}=e,o=r=>{let n=[],s=0,l=0,i=0,u,d=r.length;for(let y=0;y<d;y++){let x=r[y];if(s===0&&l===0){if(x===":"){n.push(r.slice(i,y)),i=y+1;continue}if(x==="/"){u=y;continue}}x==="["?s++:x==="]"?s--:x==="("?l++:x===")"&&l--}let f=n.length===0?r:r.slice(i),p=f,h=!1;f.endsWith("!")?(p=f.slice(0,-1),h=!0):f.startsWith("!")&&(p=f.slice(1),h=!0);let b=u&&u>i?u-i:void 0;return qk(n,h,p,b)};if(t){let r=t+":",n=o;o=s=>s.startsWith(r)?n(s.slice(r.length)):qk(Mw,!1,s,void 0,!0)}if(a){let r=o;o=n=>a({className:n,parseClassName:r})}return o},_w=e=>{let t=new Map;return e.orderSensitiveModifiers.forEach((a,o)=>{t.set(a,1e6+o)}),a=>{let o=[],r=[];for(let n=0;n<a.length;n++){let s=a[n],l=s[0]==="[",i=t.has(s);l||i?(r.length>0&&(r.sort(),o.push(...r),r=[]),o.push(s)):r.push(s)}return r.length>0&&(r.sort(),o.push(...r)),o}},qw=e=>({cache:Pw(e.cacheSize),parseClassName:Bw(e),sortModifiers:_w(e),...Cw(e)}),Nw=/\s+/,Uw=(e,t)=>{let{parseClassName:a,getClassGroupId:o,getConflictingClassGroupIds:r,sortModifiers:n}=t,s=[],l=e.trim().split(Nw),i="";for(let u=l.length-1;u>=0;u-=1){let d=l[u],{isExternal:f,modifiers:p,hasImportantModifier:h,baseClassName:b,maybePostfixModifierPosition:y}=a(d);if(f){i=d+(i.length>0?" "+i:i);continue}let x=!!y,c=o(x?b.substring(0,y):b);if(!c){if(!x){i=d+(i.length>0?" "+i:i);continue}if(c=o(b),!c){i=d+(i.length>0?" "+i:i);continue}x=!1}let m=p.length===0?"":p.length===1?p[0]:n(p).join(":"),g=h?m+"!":m,k=g+c;if(s.indexOf(k)>-1)continue;s.push(k);let C=r(c,x);for(let w=0;w<C.length;++w){let S=C[w];s.push(g+S)}i=d+(i.length>0?" "+i:i)}return i},zw=(...e)=>{let t=0,a,o,r="";for(;t<e.length;)(a=e[t++])&&(o=Gk(a))&&(r&&(r+=" "),r+=o);return r},Gk=e=>{if(typeof e=="string")return e;let t,a="";for(let o=0;o<e.length;o++)e[o]&&(t=Gk(e[o]))&&(a&&(a+=" "),a+=t);return a},Hw=(e,...t)=>{let a,o,r,n,s=i=>{let u=t.reduce((d,f)=>f(d),e());return a=qw(u),o=a.cache.get,r=a.cache.set,n=l,l(i)},l=i=>{let u=o(i);if(u)return u;let d=Uw(i,a);return r(i,d),d};return n=s,(...i)=>n(zw(...i))},Fw=[],ut=e=>{let t=a=>a[e]||Fw;return t.isThemeGetter=!0,t},Vk=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,jk=/^\((?:(\w[\w-]*):)?(.+)\)$/i,Gw=/^\d+\/\d+$/,Vw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,jw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Xw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,Qw=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,Ww=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,jn=e=>Gw.test(e),$=e=>!!e&&!Number.isNaN(Number(e)),$o=e=>!!e&&Number.isInteger(Number(e)),Nm=e=>e.endsWith("%")&&$(e.slice(0,-1)),bo=e=>Vw.test(e),Yw=()=>!0,Kw=e=>jw.test(e)&&!Xw.test(e),Xk=()=>!1,Zw=e=>Qw.test(e),Jw=e=>Ww.test(e),$w=e=>!B(e)&&!_(e),eA=e=>Xn(e,Yk,Xk),B=e=>Vk.test(e),Mr=e=>Xn(e,Kk,Kw),Um=e=>Xn(e,nA,$),Nk=e=>Xn(e,Qk,Xk),tA=e=>Xn(e,Wk,Jw),nc=e=>Xn(e,Zk,Zw),_=e=>jk.test(e),Al=e=>Qn(e,Kk),aA=e=>Qn(e,sA),Uk=e=>Qn(e,Qk),oA=e=>Qn(e,Yk),rA=e=>Qn(e,Wk),sc=e=>Qn(e,Zk,!0),Xn=(e,t,a)=>{let o=Vk.exec(e);return o?o[1]?t(o[1]):a(o[2]):!1},Qn=(e,t,a=!1)=>{let o=jk.exec(e);return o?o[1]?t(o[1]):a:!1},Qk=e=>e==="position"||e==="percentage",Wk=e=>e==="image"||e==="url",Yk=e=>e==="length"||e==="size"||e==="bg-size",Kk=e=>e==="length",nA=e=>e==="number",sA=e=>e==="family-name",Zk=e=>e==="shadow";var lA=()=>{let e=ut("color"),t=ut("font"),a=ut("text"),o=ut("font-weight"),r=ut("tracking"),n=ut("leading"),s=ut("breakpoint"),l=ut("container"),i=ut("spacing"),u=ut("radius"),d=ut("shadow"),f=ut("inset-shadow"),p=ut("text-shadow"),h=ut("drop-shadow"),b=ut("blur"),y=ut("perspective"),x=ut("aspect"),c=ut("ease"),m=ut("animate"),g=()=>["auto","avoid","all","avoid-page","page","left","right","column"],k=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],C=()=>[...k(),_,B],w=()=>["auto","hidden","clip","visible","scroll"],S=()=>["auto","contain","none"],I=()=>[_,B,i],O=()=>[jn,"full","auto",...I()],P=()=>[$o,"none","subgrid",_,B],X=()=>["auto",{span:["full",$o,_,B]},$o,_,B],pe=()=>[$o,"auto",_,B],z=()=>["auto","min","max","fr",_,B],M=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],G=()=>["start","end","center","stretch","center-safe","end-safe"],q=()=>["auto",...I()],he=()=>[jn,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...I()],F=()=>[e,_,B],Oe=()=>[...k(),Uk,Nk,{position:[_,B]}],le=()=>["no-repeat",{repeat:["","x","y","space","round"]}],ge=()=>["auto","cover","contain",oA,eA,{size:[_,B]}],te=()=>[Nm,Al,Mr],ye=()=>["","none","full",u,_,B],ze=()=>["",$,Al,Mr],We=()=>["solid","dashed","dotted","double"],Q=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],J=()=>[$,Nm,Uk,Nk],pt=()=>["","none",b,_,B],qt=()=>["none",$,_,B],Zt=()=>["none",$,_,B],ht=()=>[$,_,B],Fe=()=>[jn,"full",...I()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[bo],breakpoint:[bo],color:[Yw],container:[bo],"drop-shadow":[bo],ease:["in","out","in-out"],font:[$w],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[bo],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[bo],shadow:[bo],spacing:["px",$],text:[bo],"text-shadow":[bo],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",jn,B,_,x]}],container:["container"],columns:[{columns:[$,B,_,l]}],"break-after":[{"break-after":g()}],"break-before":[{"break-before":g()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:C()}],overflow:[{overflow:w()}],"overflow-x":[{"overflow-x":w()}],"overflow-y":[{"overflow-y":w()}],overscroll:[{overscroll:S()}],"overscroll-x":[{"overscroll-x":S()}],"overscroll-y":[{"overscroll-y":S()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:O()}],"inset-x":[{"inset-x":O()}],"inset-y":[{"inset-y":O()}],start:[{start:O()}],end:[{end:O()}],top:[{top:O()}],right:[{right:O()}],bottom:[{bottom:O()}],left:[{left:O()}],visibility:["visible","invisible","collapse"],z:[{z:[$o,"auto",_,B]}],basis:[{basis:[jn,"full","auto",l,...I()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[$,jn,"auto","initial","none",B]}],grow:[{grow:["",$,_,B]}],shrink:[{shrink:["",$,_,B]}],order:[{order:[$o,"first","last","none",_,B]}],"grid-cols":[{"grid-cols":P()}],"col-start-end":[{col:X()}],"col-start":[{"col-start":pe()}],"col-end":[{"col-end":pe()}],"grid-rows":[{"grid-rows":P()}],"row-start-end":[{row:X()}],"row-start":[{"row-start":pe()}],"row-end":[{"row-end":pe()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":z()}],"auto-rows":[{"auto-rows":z()}],gap:[{gap:I()}],"gap-x":[{"gap-x":I()}],"gap-y":[{"gap-y":I()}],"justify-content":[{justify:[...M(),"normal"]}],"justify-items":[{"justify-items":[...G(),"normal"]}],"justify-self":[{"justify-self":["auto",...G()]}],"align-content":[{content:["normal",...M()]}],"align-items":[{items:[...G(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...G(),{baseline:["","last"]}]}],"place-content":[{"place-content":M()}],"place-items":[{"place-items":[...G(),"baseline"]}],"place-self":[{"place-self":["auto",...G()]}],p:[{p:I()}],px:[{px:I()}],py:[{py:I()}],ps:[{ps:I()}],pe:[{pe:I()}],pt:[{pt:I()}],pr:[{pr:I()}],pb:[{pb:I()}],pl:[{pl:I()}],m:[{m:q()}],mx:[{mx:q()}],my:[{my:q()}],ms:[{ms:q()}],me:[{me:q()}],mt:[{mt:q()}],mr:[{mr:q()}],mb:[{mb:q()}],ml:[{ml:q()}],"space-x":[{"space-x":I()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":I()}],"space-y-reverse":["space-y-reverse"],size:[{size:he()}],w:[{w:[l,"screen",...he()]}],"min-w":[{"min-w":[l,"screen","none",...he()]}],"max-w":[{"max-w":[l,"screen","none","prose",{screen:[s]},...he()]}],h:[{h:["screen","lh",...he()]}],"min-h":[{"min-h":["screen","lh","none",...he()]}],"max-h":[{"max-h":["screen","lh",...he()]}],"font-size":[{text:["base",a,Al,Mr]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[o,_,Um]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",Nm,B]}],"font-family":[{font:[aA,B,t]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[r,_,B]}],"line-clamp":[{"line-clamp":[$,"none",_,Um]}],leading:[{leading:[n,...I()]}],"list-image":[{"list-image":["none",_,B]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",_,B]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:F()}],"text-color":[{text:F()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...We(),"wavy"]}],"text-decoration-thickness":[{decoration:[$,"from-font","auto",_,Mr]}],"text-decoration-color":[{decoration:F()}],"underline-offset":[{"underline-offset":[$,"auto",_,B]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:I()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",_,B]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",_,B]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:Oe()}],"bg-repeat":[{bg:le()}],"bg-size":[{bg:ge()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},$o,_,B],radial:["",_,B],conic:[$o,_,B]},rA,tA]}],"bg-color":[{bg:F()}],"gradient-from-pos":[{from:te()}],"gradient-via-pos":[{via:te()}],"gradient-to-pos":[{to:te()}],"gradient-from":[{from:F()}],"gradient-via":[{via:F()}],"gradient-to":[{to:F()}],rounded:[{rounded:ye()}],"rounded-s":[{"rounded-s":ye()}],"rounded-e":[{"rounded-e":ye()}],"rounded-t":[{"rounded-t":ye()}],"rounded-r":[{"rounded-r":ye()}],"rounded-b":[{"rounded-b":ye()}],"rounded-l":[{"rounded-l":ye()}],"rounded-ss":[{"rounded-ss":ye()}],"rounded-se":[{"rounded-se":ye()}],"rounded-ee":[{"rounded-ee":ye()}],"rounded-es":[{"rounded-es":ye()}],"rounded-tl":[{"rounded-tl":ye()}],"rounded-tr":[{"rounded-tr":ye()}],"rounded-br":[{"rounded-br":ye()}],"rounded-bl":[{"rounded-bl":ye()}],"border-w":[{border:ze()}],"border-w-x":[{"border-x":ze()}],"border-w-y":[{"border-y":ze()}],"border-w-s":[{"border-s":ze()}],"border-w-e":[{"border-e":ze()}],"border-w-t":[{"border-t":ze()}],"border-w-r":[{"border-r":ze()}],"border-w-b":[{"border-b":ze()}],"border-w-l":[{"border-l":ze()}],"divide-x":[{"divide-x":ze()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":ze()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...We(),"hidden","none"]}],"divide-style":[{divide:[...We(),"hidden","none"]}],"border-color":[{border:F()}],"border-color-x":[{"border-x":F()}],"border-color-y":[{"border-y":F()}],"border-color-s":[{"border-s":F()}],"border-color-e":[{"border-e":F()}],"border-color-t":[{"border-t":F()}],"border-color-r":[{"border-r":F()}],"border-color-b":[{"border-b":F()}],"border-color-l":[{"border-l":F()}],"divide-color":[{divide:F()}],"outline-style":[{outline:[...We(),"none","hidden"]}],"outline-offset":[{"outline-offset":[$,_,B]}],"outline-w":[{outline:["",$,Al,Mr]}],"outline-color":[{outline:F()}],shadow:[{shadow:["","none",d,sc,nc]}],"shadow-color":[{shadow:F()}],"inset-shadow":[{"inset-shadow":["none",f,sc,nc]}],"inset-shadow-color":[{"inset-shadow":F()}],"ring-w":[{ring:ze()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:F()}],"ring-offset-w":[{"ring-offset":[$,Mr]}],"ring-offset-color":[{"ring-offset":F()}],"inset-ring-w":[{"inset-ring":ze()}],"inset-ring-color":[{"inset-ring":F()}],"text-shadow":[{"text-shadow":["none",p,sc,nc]}],"text-shadow-color":[{"text-shadow":F()}],opacity:[{opacity:[$,_,B]}],"mix-blend":[{"mix-blend":[...Q(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":Q()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[$]}],"mask-image-linear-from-pos":[{"mask-linear-from":J()}],"mask-image-linear-to-pos":[{"mask-linear-to":J()}],"mask-image-linear-from-color":[{"mask-linear-from":F()}],"mask-image-linear-to-color":[{"mask-linear-to":F()}],"mask-image-t-from-pos":[{"mask-t-from":J()}],"mask-image-t-to-pos":[{"mask-t-to":J()}],"mask-image-t-from-color":[{"mask-t-from":F()}],"mask-image-t-to-color":[{"mask-t-to":F()}],"mask-image-r-from-pos":[{"mask-r-from":J()}],"mask-image-r-to-pos":[{"mask-r-to":J()}],"mask-image-r-from-color":[{"mask-r-from":F()}],"mask-image-r-to-color":[{"mask-r-to":F()}],"mask-image-b-from-pos":[{"mask-b-from":J()}],"mask-image-b-to-pos":[{"mask-b-to":J()}],"mask-image-b-from-color":[{"mask-b-from":F()}],"mask-image-b-to-color":[{"mask-b-to":F()}],"mask-image-l-from-pos":[{"mask-l-from":J()}],"mask-image-l-to-pos":[{"mask-l-to":J()}],"mask-image-l-from-color":[{"mask-l-from":F()}],"mask-image-l-to-color":[{"mask-l-to":F()}],"mask-image-x-from-pos":[{"mask-x-from":J()}],"mask-image-x-to-pos":[{"mask-x-to":J()}],"mask-image-x-from-color":[{"mask-x-from":F()}],"mask-image-x-to-color":[{"mask-x-to":F()}],"mask-image-y-from-pos":[{"mask-y-from":J()}],"mask-image-y-to-pos":[{"mask-y-to":J()}],"mask-image-y-from-color":[{"mask-y-from":F()}],"mask-image-y-to-color":[{"mask-y-to":F()}],"mask-image-radial":[{"mask-radial":[_,B]}],"mask-image-radial-from-pos":[{"mask-radial-from":J()}],"mask-image-radial-to-pos":[{"mask-radial-to":J()}],"mask-image-radial-from-color":[{"mask-radial-from":F()}],"mask-image-radial-to-color":[{"mask-radial-to":F()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":k()}],"mask-image-conic-pos":[{"mask-conic":[$]}],"mask-image-conic-from-pos":[{"mask-conic-from":J()}],"mask-image-conic-to-pos":[{"mask-conic-to":J()}],"mask-image-conic-from-color":[{"mask-conic-from":F()}],"mask-image-conic-to-color":[{"mask-conic-to":F()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:Oe()}],"mask-repeat":[{mask:le()}],"mask-size":[{mask:ge()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",_,B]}],filter:[{filter:["","none",_,B]}],blur:[{blur:pt()}],brightness:[{brightness:[$,_,B]}],contrast:[{contrast:[$,_,B]}],"drop-shadow":[{"drop-shadow":["","none",h,sc,nc]}],"drop-shadow-color":[{"drop-shadow":F()}],grayscale:[{grayscale:["",$,_,B]}],"hue-rotate":[{"hue-rotate":[$,_,B]}],invert:[{invert:["",$,_,B]}],saturate:[{saturate:[$,_,B]}],sepia:[{sepia:["",$,_,B]}],"backdrop-filter":[{"backdrop-filter":["","none",_,B]}],"backdrop-blur":[{"backdrop-blur":pt()}],"backdrop-brightness":[{"backdrop-brightness":[$,_,B]}],"backdrop-contrast":[{"backdrop-contrast":[$,_,B]}],"backdrop-grayscale":[{"backdrop-grayscale":["",$,_,B]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[$,_,B]}],"backdrop-invert":[{"backdrop-invert":["",$,_,B]}],"backdrop-opacity":[{"backdrop-opacity":[$,_,B]}],"backdrop-saturate":[{"backdrop-saturate":[$,_,B]}],"backdrop-sepia":[{"backdrop-sepia":["",$,_,B]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":I()}],"border-spacing-x":[{"border-spacing-x":I()}],"border-spacing-y":[{"border-spacing-y":I()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",_,B]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[$,"initial",_,B]}],ease:[{ease:["linear","initial",c,_,B]}],delay:[{delay:[$,_,B]}],animate:[{animate:["none",m,_,B]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[y,_,B]}],"perspective-origin":[{"perspective-origin":C()}],rotate:[{rotate:qt()}],"rotate-x":[{"rotate-x":qt()}],"rotate-y":[{"rotate-y":qt()}],"rotate-z":[{"rotate-z":qt()}],scale:[{scale:Zt()}],"scale-x":[{"scale-x":Zt()}],"scale-y":[{"scale-y":Zt()}],"scale-z":[{"scale-z":Zt()}],"scale-3d":["scale-3d"],skew:[{skew:ht()}],"skew-x":[{"skew-x":ht()}],"skew-y":[{"skew-y":ht()}],transform:[{transform:[_,B,"","none","gpu","cpu"]}],"transform-origin":[{origin:C()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Fe()}],"translate-x":[{"translate-x":Fe()}],"translate-y":[{"translate-y":Fe()}],"translate-z":[{"translate-z":Fe()}],"translate-none":["translate-none"],accent:[{accent:F()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:F()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",_,B]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":I()}],"scroll-mx":[{"scroll-mx":I()}],"scroll-my":[{"scroll-my":I()}],"scroll-ms":[{"scroll-ms":I()}],"scroll-me":[{"scroll-me":I()}],"scroll-mt":[{"scroll-mt":I()}],"scroll-mr":[{"scroll-mr":I()}],"scroll-mb":[{"scroll-mb":I()}],"scroll-ml":[{"scroll-ml":I()}],"scroll-p":[{"scroll-p":I()}],"scroll-px":[{"scroll-px":I()}],"scroll-py":[{"scroll-py":I()}],"scroll-ps":[{"scroll-ps":I()}],"scroll-pe":[{"scroll-pe":I()}],"scroll-pt":[{"scroll-pt":I()}],"scroll-pr":[{"scroll-pr":I()}],"scroll-pb":[{"scroll-pb":I()}],"scroll-pl":[{"scroll-pl":I()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",_,B]}],fill:[{fill:["none",...F()]}],"stroke-w":[{stroke:[$,Al,Mr,Um]}],stroke:[{stroke:["none",...F()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}};var Jk=Hw(lA);function rt(...e){return Jk(Bk(e))}var $k=R(ee(),1),iA=rc("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Z({className:e,variant:t,size:a,asChild:o=!1,...r}){return(0,$k.jsx)(o?oc:"button",{"data-slot":"button",className:rt(iA({variant:t,size:a,className:e})),...r})}var ex=R(ee(),1);function Da({className:e,type:t,...a}){return(0,ex.jsx)("input",{type:t,"data-slot":"input",className:rt("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",e),...a})}function Tl(e,t){return function(){return e.apply(t,arguments)}}var{toString:uA}=Object.prototype,{getPrototypeOf:Wn}=Object,{iterator:El,toStringTag:ox}=Symbol,ic=(({hasOwnProperty:e})=>(t,a)=>e.call(t,a))(Object.prototype),Rl=(e,t)=>{let a=e,o=[];for(;a!=null&&a!==Object.prototype;){if(o.indexOf(a)!==-1)return!1;if(o.push(a),ic(a,t))return!0;a=Wn(a)}return!1},cA=(e,t)=>e!=null&&Rl(e,t)?e[t]:void 0,Fm=(e=>t=>{let a=uA.call(t);return e[a]||(e[a]=a.slice(8,-1).toLowerCase())})(Object.create(null)),La=e=>(e=e.toLowerCase(),t=>Fm(t)===e),uc=e=>t=>typeof t===e,{isArray:_r}=Array,qr=uc("undefined");function Yn(e){return e!==null&&!qr(e)&&e.constructor!==null&&!qr(e.constructor)&&Xt(e.constructor.isBuffer)&&e.constructor.isBuffer(e)}var rx=La("ArrayBuffer");function dA(e){let t;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?t=ArrayBuffer.isView(e):t=e&&e.buffer&&rx(e.buffer),t}var fA=uc("string"),Xt=uc("function"),nx=uc("number"),Kn=e=>e!==null&&typeof e=="object",mA=e=>e===!0||e===!1,lc=e=>{if(!Kn(e))return!1;let t=Wn(e);return(t===null||t===Object.prototype||Wn(t)===null)&&!Rl(e,ox)&&!Rl(e,El)},pA=e=>{if(!Kn(e)||Yn(e))return!1;try{return Object.keys(e).length===0&&Object.getPrototypeOf(e)===Object.prototype}catch{return!1}},hA=La("Date"),gA=La("File"),yA=e=>!!(e&&typeof e.uri<"u"),vA=e=>e&&typeof e.getParts<"u",bA=La("Blob"),kA=La("FileList"),xA=La("Set"),SA=e=>Kn(e)&&Xt(e.pipe);function LA(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var tx=LA(),ax=typeof tx.FormData<"u"?tx.FormData:void 0,CA=e=>{if(!e)return!1;if(ax&&e instanceof ax)return!0;let t=Wn(e);if(!t||t===Object.prototype||!Xt(e.append))return!1;let a=Fm(e);return a==="formdata"||a==="object"&&Xt(e.toString)&&e.toString()==="[object FormData]"},IA=La("URLSearchParams"),[wA,AA,TA,RA]=["ReadableStream","Request","Response","Headers"].map(La),EA=e=>e.trim?e.trim():e.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Ol(e,t,{allOwnKeys:a=!1}={}){if(e===null||typeof e>"u")return;let o,r;if(typeof e!="object"&&(e=[e]),_r(e))for(o=0,r=e.length;o<r;o++)t.call(null,e[o],o,e);else{if(Yn(e))return;let n=a?Object.getOwnPropertyNames(e):Object.keys(e),s=n.length,l;for(o=0;o<s;o++)l=n[o],t.call(null,e[l],l,e)}}function sx(e,t){if(Yn(e))return null;t=t.toLowerCase();let a=Object.keys(e),o=a.length,r;for(;o-- >0;)if(r=a[o],t===r.toLowerCase())return r;return null}var Br=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,lx=e=>!qr(e)&&e!==Br;function Hm(...e){let{caseless:t,skipUndefined:a}=lx(this)&&this||{},o={},r=(n,s)=>{if(s==="__proto__"||s==="constructor"||s==="prototype")return;let l=t&&typeof s=="string"&&sx(o,s)||s,i=ic(o,l)?o[l]:void 0;lc(i)&&lc(n)?o[l]=Hm(i,n):lc(n)?o[l]=Hm({},n):_r(n)?o[l]=n.slice():(!a||!qr(n))&&(o[l]=n)};for(let n=0,s=e.length;n<s;n++){let l=e[n];if(!l||Yn(l)||(Ol(l,r),typeof l!="object"||_r(l)))continue;let i=Object.getOwnPropertySymbols(l);for(let u=0;u<i.length;u++){let d=i[u];FA.call(l,d)&&r(l[d],d)}}return o}var OA=(e,t,a,{allOwnKeys:o}={})=>(Ol(t,(r,n)=>{a&&Xt(r)?Object.defineProperty(e,n,{__proto__:null,value:Tl(r,a),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(e,n,{__proto__:null,value:r,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:o}),e),DA=e=>(e.charCodeAt(0)===65279&&(e=e.slice(1)),e),PA=(e,t,a,o)=>{e.prototype=Object.create(t.prototype,o),Object.defineProperty(e.prototype,"constructor",{__proto__:null,value:e,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(e,"super",{__proto__:null,value:t.prototype}),a&&Object.assign(e.prototype,a)},MA=(e,t,a,o)=>{let r,n,s,l={};if(t=t||{},e==null)return t;do{for(r=Object.getOwnPropertyNames(e),n=r.length;n-- >0;)s=r[n],(!o||o(s,e,t))&&!l[s]&&(t[s]=e[s],l[s]=!0);e=a!==!1&&Wn(e)}while(e&&(!a||a(e,t))&&e!==Object.prototype);return t},BA=(e,t,a)=>{e=String(e),(a===void 0||a>e.length)&&(a=e.length),a-=t.length;let o=e.indexOf(t,a);return o!==-1&&o===a},_A=e=>{if(!e)return null;if(_r(e))return e;let t=e.length;if(!nx(t))return null;let a=new Array(t);for(;t-- >0;)a[t]=e[t];return a},qA=(e=>t=>e&&t instanceof e)(typeof Uint8Array<"u"&&Wn(Uint8Array)),NA=(e,t)=>{let o=(e&&e[El]).call(e),r;for(;(r=o.next())&&!r.done;){let n=r.value;t.call(e,n[0],n[1])}},UA=(e,t)=>{let a,o=[];for(;(a=e.exec(t))!==null;)o.push(a);return o},zA=La("HTMLFormElement"),HA=e=>e.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(a,o,r){return o.toUpperCase()+r}),{propertyIsEnumerable:FA}=Object.prototype,GA=La("RegExp"),ix=(e,t)=>{let a=Object.getOwnPropertyDescriptors(e),o={};Ol(a,(r,n)=>{let s;(s=t(r,n,e))!==!1&&(o[n]=s||r)}),Object.defineProperties(e,o)},VA=e=>{ix(e,(t,a)=>{if(Xt(e)&&["arguments","caller","callee"].includes(a))return!1;let o=e[a];if(Xt(o)){if(t.enumerable=!1,"writable"in t){t.writable=!1;return}t.set||(t.set=()=>{throw Error("Can not rewrite read-only method '"+a+"'")})}})},jA=(e,t)=>{let a={},o=r=>{r.forEach(n=>{a[n]=!0})};return _r(e)?o(e):o(String(e).split(t)),a},XA=()=>{},QA=(e,t)=>e!=null&&Number.isFinite(e=+e)?e:t;function WA(e){return!!(e&&Xt(e.append)&&e[ox]==="FormData"&&e[El])}var YA=e=>{let t=new WeakSet,a=o=>{if(Kn(o)){if(t.has(o))return;if(Yn(o))return o;if(!("toJSON"in o)){t.add(o);let r;if(xA(o)){r=[];for(let n of o){let s=a(n);!qr(s)&&r.push(s)}}else r=_r(o)?[]:{},Ol(o,(n,s)=>{let l=a(n);!qr(l)&&(r[s]=l)});return t.delete(o),r}}return o};return a(e)},KA=La("AsyncFunction"),ZA=e=>e&&(Kn(e)||Xt(e))&&Xt(e.then)&&Xt(e.catch),ux=((e,t)=>e?setImmediate:t?((a,o)=>(Br.addEventListener("message",({source:r,data:n})=>{r===Br&&n===a&&o.length&&o.shift()()},!1),r=>{o.push(r),Br.postMessage(a,"*")}))(`axios@${Math.random()}`,[]):a=>setTimeout(a))(typeof setImmediate=="function",Xt(Br.postMessage)),JA=typeof queueMicrotask<"u"?queueMicrotask.bind(Br):typeof process<"u"&&process.nextTick||ux,cx=e=>e!=null&&Xt(e[El]),$A=e=>e!=null&&Rl(e,El)&&cx(e),v={isArray:_r,isArrayBuffer:rx,isBuffer:Yn,isFormData:CA,isArrayBufferView:dA,isString:fA,isNumber:nx,isBoolean:mA,isObject:Kn,isPlainObject:lc,isEmptyObject:pA,isReadableStream:wA,isRequest:AA,isResponse:TA,isHeaders:RA,isUndefined:qr,isDate:hA,isFile:gA,isReactNativeBlob:yA,isReactNative:vA,isBlob:bA,isRegExp:GA,isFunction:Xt,isStream:SA,isURLSearchParams:IA,isTypedArray:qA,isFileList:kA,forEach:Ol,merge:Hm,extend:OA,trim:EA,stripBOM:DA,inherits:PA,toFlatObject:MA,kindOf:Fm,kindOfTest:La,endsWith:BA,toArray:_A,forEachEntry:NA,matchAll:UA,isHTMLForm:zA,hasOwnProperty:ic,hasOwnProp:ic,hasOwnInPrototypeChain:Rl,getSafeProp:cA,reduceDescriptors:ix,freezeMethods:VA,toObjectSet:jA,toCamelCase:HA,noop:XA,toFiniteNumber:QA,findKey:sx,global:Br,isContextDefined:lx,isSpecCompliantForm:WA,toJSONObject:YA,isAsyncFn:KA,isThenable:ZA,setImmediate:ux,asap:JA,isIterable:cx,isSafeIterable:$A};var eT=v.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),dx=e=>{let t={},a,o,r;return e&&e.split(`
`).forEach(function(s){r=s.indexOf(":"),a=s.substring(0,r).trim().toLowerCase(),o=s.substring(r+1).trim();let l=v.hasOwnProp(t,a);!a||l&&v.hasOwnProp(eT,a)||(a==="set-cookie"?l?t[a].push(o):t[a]=[o]:t[a]=l?t[a]+", "+o:o)}),t};function tT(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}var aT=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),oT=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function Gm(e,t){return v.isArray(e)?e.map(a=>Gm(a,t)):tT(String(e).replace(t,""))}var fx=e=>Gm(e,aT),rT=e=>Gm(e,oT);function cc(e){let t=Object.create(null);return v.forEach(e.toJSON(),(a,o)=>{t[o]=rT(a)}),t}var mx=Symbol("internals");function Dl(e){return e&&String(e).trim().toLowerCase()}function dc(e){return e===!1||e==null?e:v.isArray(e)?e.map(dc):fx(String(e))}function nT(e){let t=Object.create(null),a=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,o;for(;o=a.exec(e);)t[o[1]]=o[2];return t}var sT=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function Vm(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}function lT(e){let t=e.length-1;if(t<1||e.charCodeAt(0)!==34||e.charCodeAt(t)!==34)return e;let a="";for(let o=1;o<t;o++){let r=e.charCodeAt(o);if(r===34||r===92&&(o+=1,o>=t))return e;a+=e[o]}return a}function iT(e){let t=Object.create(null),a=String(e),o=0,r=!1,n=!1;function s(l){let i=Vm(a.slice(o,l)),u=i.indexOf("=");if(u<1)return;let d=Vm(i.slice(0,u));if(!sT.test(d))return;let f=d.toLowerCase();if(f==="__proto__"||f==="constructor"||f==="prototype")return;let p=Vm(i.slice(u+1));t[f]=lT(p)}for(let l=0;l<a.length;l++){let i=a.charCodeAt(l);r?n?n=!1:i===92?n=!0:i===34&&(r=!1):i===34?r=!0:(i===44||i===59)&&(s(l),o=l+1)}return s(a.length),t}var uT=e=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(e.trim());function jm(e,t,a,o,r){if(v.isFunction(o))return o.call(this,t,a);if(r&&(t=a),!!v.isString(t)){if(v.isString(o))return t.indexOf(o)!==-1;if(v.isRegExp(o))return o.test(t)}}function cT(e){return e.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(t,a,o)=>a.toUpperCase()+o)}function dT(e,t){let a=v.toCamelCase(" "+t);["get","set","has"].forEach(o=>{Object.defineProperty(e,o+a,{__proto__:null,value:function(r,n,s){return this[o].call(this,t,r,n,s)},configurable:!0})})}var Zn=class{constructor(t){t&&this.set(t)}set(t,a,o){let r=this;function n(l,i,u){let d=Dl(i);if(!d)return;let f=v.findKey(r,d);(!f||r[f]===void 0||u===!0||u===void 0&&r[f]!==!1)&&(r[f||i]=dc(l))}let s=(l,i)=>v.forEach(l,(u,d)=>n(u,d,i));if(v.isPlainObject(t)||t instanceof this.constructor)s(t,a);else if(v.isString(t)&&(t=t.trim())&&!uT(t))s(dx(t),a);else if(v.isObject(t)&&v.isSafeIterable(t)){let l=Object.create(null),i,u;for(let d of t){if(!v.isArray(d))throw new TypeError("Object iterator must return a key-value pair");u=d[0],v.hasOwnProp(l,u)?(i=l[u],l[u]=v.isArray(i)?[...i,d[1]]:[i,d[1]]):l[u]=d[1]}s(l,a)}else t!=null&&n(a,t,o);return this}get(t,a){if(t=Dl(t),t){let o=v.findKey(this,t);if(o){let r=this[o];if(!a)return r;if(a===!0)return nT(r);if(v.isFunction(a))return a.call(this,r,o);if(v.isRegExp(a))return a.exec(r);throw new TypeError("parser must be boolean|regexp|function")}}}has(t,a){if(t=Dl(t),t){let o=v.findKey(this,t);return!!(o&&this[o]!==void 0&&(!a||jm(this,this[o],o,a)))}return!1}delete(t,a){let o=this,r=!1;function n(s){if(s=Dl(s),s){let l=v.findKey(o,s);l&&(!a||jm(o,o[l],l,a))&&(delete o[l],r=!0)}}return v.isArray(t)?t.forEach(n):n(t),r}clear(t){let a=Object.keys(this),o=a.length,r=!1;for(;o--;){let n=a[o];(!t||jm(this,this[n],n,t,!0))&&(delete this[n],r=!0)}return r}normalize(t){let a=this,o={};return v.forEach(this,(r,n)=>{let s=v.findKey(o,n);if(s){a[s]=dc(r),delete a[n];return}let l=t?cT(n):String(n).trim();l!==n&&delete a[n],a[l]=dc(r),o[l]=!0}),this}concat(...t){return this.constructor.concat(this,...t)}toJSON(t){let a=Object.create(null);return v.forEach(this,(o,r)=>{o!=null&&o!==!1&&(a[r]=t&&v.isArray(o)?o.join(", "):o)}),a}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([t,a])=>t+": "+a).join(`
`)}getSetCookie(){let t=this.get("set-cookie");return v.isArray(t)?t:t==null||t===!1?[]:[t]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(t){return t instanceof this?t:new this(t)}static parseParameters(t){return iT(t)}static concat(t,...a){let o=new this(t);return a.forEach(r=>o.set(r)),o}static accessor(t){let o=(this[mx]=this[mx]={accessors:{}}).accessors,r=this.prototype;function n(s){let l=Dl(s);o[l]||(dT(r,s),o[l]=!0)}return v.isArray(t)?t.forEach(n):n(t),this}};Zn.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);v.reduceDescriptors(Zn.prototype,({value:e},t)=>{let a=t[0].toUpperCase()+t.slice(1);return{get:()=>e,set(o){this[a]=o}}});v.freezeMethods(Zn);var Qe=Zn;var Pl="[REDACTED ****]";function fT(e){if(v.hasOwnProp(e,"toJSON"))return!0;let t=Object.getPrototypeOf(e);for(;t&&t!==Object.prototype;){if(v.hasOwnProp(t,"toJSON"))return!0;t=Object.getPrototypeOf(t)}return!1}function mT(e,t){let a=new Set(t.map(n=>String(n).toLowerCase())),o=[],r=n=>{if(n===null||typeof n!="object"||v.isBuffer(n))return n;if(o.indexOf(n)!==-1)return;n instanceof Qe&&(n=n.toJSON()),o.push(n);let s;if(v.isArray(n))s=[],n.forEach((l,i)=>{let u=r(l);v.isUndefined(u)||(s[i]=u)});else{if(!v.isPlainObject(n)&&fT(n))return o.pop(),n;s=Object.create(null);for(let[l,i]of Object.entries(n)){let u=a.has(l.toLowerCase())?Pl:r(i);v.isUndefined(u)||(s[l]=u)}}return o.pop(),s};return r(e)}function px(e){try{return String(e)}catch{return""}}function pT(e){return e.errors.map(a=>{try{return a&&a.message?px(a.message):px(a)}catch{return""}}).filter(Boolean).join("; ")||e.name||"AggregateError"}var At=class e extends Error{static from(t,a,o,r,n,s){let l=t.message;!l&&v.isArray(t.errors)&&t.errors.length&&(l=pT(t));let i=new e(l,a||t.code,o,r,n);return Object.defineProperty(i,"cause",{__proto__:null,value:t,writable:!0,enumerable:!1,configurable:!0}),i.name=t.name,t.status!=null&&i.status==null&&(i.status=t.status),s&&Object.assign(i,s),i}constructor(t,a,o,r,n){super(t),Object.defineProperty(this,"message",{__proto__:null,value:t,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,a&&(this.code=a),o&&(this.config=o),r&&(this.request=r),n&&(this.response=n,this.status=n.status)}toJSON(){let t=this.config,a=t&&v.hasOwnProp(t,"redact")?t.redact:void 0,o=v.isArray(a)&&a.length>0?mT(t,a):v.toJSONObject(t);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:o,code:this.code,status:this.status}}};At.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";At.ERR_BAD_OPTION="ERR_BAD_OPTION";At.ECONNABORTED="ECONNABORTED";At.ETIMEDOUT="ETIMEDOUT";At.ECONNREFUSED="ECONNREFUSED";At.ERR_NETWORK="ERR_NETWORK";At.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";At.ERR_DEPRECATED="ERR_DEPRECATED";At.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";At.ERR_BAD_REQUEST="ERR_BAD_REQUEST";At.ERR_CANCELED="ERR_CANCELED";At.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";At.ERR_INVALID_URL="ERR_INVALID_URL";At.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var D=At;var er=null;var Wm=100;function Qm(e){return v.isPlainObject(e)||v.isArray(e)}function hx(e){return v.endsWith(e,"[]")?e.slice(0,-2):e}function Xm(e,t,a){return e?e.concat(t).map(function(r,n){return r=hx(r),!a&&n?"["+r+"]":r}).join(a?".":""):t}function hT(e){return v.isArray(e)&&!e.some(Qm)}var gT=v.toFlatObject(v,{},null,function(t){return/^is[A-Z]/.test(t)});function yT(e,t,a){if(!v.isObject(e))throw new TypeError("target must be an object");t=t||new(er||FormData),a=v.toFlatObject(a,{metaTokens:!0,dots:!1,indexes:!1},!1,function(m,g){return!v.isUndefined(g[m])});let o=a.metaTokens,r=a.visitor||b,n=a.dots,s=a.indexes,l=a.Blob||typeof Blob<"u"&&Blob,i=a.maxDepth===void 0?Wm:a.maxDepth,u=l&&v.isSpecCompliantForm(t),d=[];if(!v.isFunction(r))throw new TypeError("visitor must be a function");function f(c){if(c===null)return"";if(v.isDate(c))return c.toISOString();if(v.isBoolean(c))return c.toString();if(!u&&v.isBlob(c))throw new D("Blob is not supported. Use a Buffer instead.");if(v.isArrayBuffer(c)||v.isTypedArray(c)){if(u&&typeof l=="function")return new l([c]);if(er&&er.isBufferAvailable())return er.from(c);throw new D("Blob is not supported. Use a Buffer instead.",D.ERR_NOT_SUPPORT)}return c}function p(c){if(c>i)throw new D("Object is too deeply nested ("+c+" levels). Max depth: "+i,D.ERR_FORM_DATA_DEPTH_EXCEEDED)}function h(c,m){if(i===1/0)return JSON.stringify(c);let g=[];return JSON.stringify(c,function(C,w){if(!v.isObject(w))return w;for(;g.length&&g[g.length-1]!==this;)g.pop();return g.push(w),p(m+g.length-1),w})}function b(c,m,g){let k=c;if(v.isReactNative(t)&&v.isReactNativeBlob(c))return t.append(Xm(g,m,n),f(c)),!1;if(c&&!g&&typeof c=="object"){if(v.endsWith(m,"{}"))m=o?m:m.slice(0,-2),c=h(c,1);else if(v.isArray(c)&&hT(c)||(v.isFileList(c)||v.endsWith(m,"[]"))&&(k=v.toArray(c)))return m=hx(m),k.forEach(function(w,S){!(v.isUndefined(w)||w===null)&&t.append(s===!0?Xm([m],S,n):s===null?m:m+"[]",f(w))}),!1}return Qm(c)?!0:(t.append(Xm(g,m,n),f(c)),!1)}let y=Object.assign(gT,{defaultVisitor:b,convertValue:f,isVisitable:Qm});function x(c,m,g=0){if(!v.isUndefined(c)){if(p(g),d.indexOf(c)!==-1)throw new Error("Circular reference detected in "+m.join("."));d.push(c),v.forEach(c,function(C,w){(!(v.isUndefined(C)||C===null)&&r.call(t,C,v.isString(w)?w.trim():w,m,y))===!0&&x(C,m?m.concat(w):[w],g+1)}),d.pop()}}if(!v.isObject(e))throw new TypeError("data must be an object");return x(e),t}var tr=yT;function gx(e){let t={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(e).replace(/[!'()~]|%20/g,function(o){return t[o]})}function yx(e,t){this._pairs=[],e&&tr(e,this,t)}var vx=yx.prototype;vx.append=function(t,a){this._pairs.push([t,a])};vx.toString=function(t){let a=t?o=>t.call(this,o,gx):gx;return this._pairs.map(function(r){return a(r[0])+"="+a(r[1])},"").join("&")};var fc=yx;function vT(e){return encodeURIComponent(e).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function Ml(e,t,a){if(!t)return e;e=e||"";let o=v.isFunction(a)?{serialize:a}:a,r=v.getSafeProp(o,"encode")||vT,n=v.getSafeProp(o,"serialize"),s;if(n?s=n(t,o):s=v.isURLSearchParams(t)?t.toString():new fc(t,o).toString(r),s){let l=e.indexOf("#");l!==-1&&(e=e.slice(0,l)),e+=(e.indexOf("?")===-1?"?":"&")+s}return e}var Ym=class{constructor(){this.handlers=[]}use(t,a,o){return this.handlers.push({fulfilled:t,rejected:a,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(t){this.handlers[t]&&(this.handlers[t]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(t){v.forEach(this.handlers,function(o){o!==null&&t(o)})}},Km=Ym;var Jn={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0};var bx=typeof URLSearchParams<"u"?URLSearchParams:fc;var kx=typeof FormData<"u"?FormData:null;var xx=typeof Blob<"u"?Blob:null;var Sx={isBrowser:!0,classes:{URLSearchParams:bx,FormData:kx,Blob:xx},protocols:["http","https","file","blob","url","data"]};var $m={};bL($m,{hasBrowserEnv:()=>Jm,hasStandardBrowserEnv:()=>bT,hasStandardBrowserWebWorkerEnv:()=>kT,navigator:()=>Zm,origin:()=>xT});var Jm=typeof window<"u"&&typeof document<"u",Zm=typeof navigator=="object"&&navigator||void 0,bT=Jm&&(!Zm||["ReactNative","NativeScript","NS"].indexOf(Zm.product)<0),kT=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",xT=Jm&&window.location.href||"http://localhost";var Ue={...$m,...Sx};function ep(e,t){return tr(e,new Ue.classes.URLSearchParams,{visitor:function(a,o,r,n){return Ue.isNode&&v.isBuffer(a)?(this.append(o,a.toString("base64")),!1):n.defaultVisitor.apply(this,arguments)},...t})}var Lx=Wm;function Cx(e){if(e>Lx)throw new D("FormData field is too deeply nested ("+e+" levels). Max depth: "+Lx,D.ERR_FORM_DATA_DEPTH_EXCEEDED)}function ST(e){let t=[],a=/[^.[\]]+|\[([^.[\]]*)]/g,o;for(;(o=a.exec(e))!==null;)Cx(t.length),t.push(o[0]==="[]"?"":o[1]||o[0]);return t}function LT(e){let t={},a=Object.keys(e),o,r=a.length,n;for(o=0;o<r;o++)n=a[o],t[n]=e[n];return t}function CT(e){function t(a,o,r,n){Cx(n);let s=a[n++];if(s==="__proto__")return!0;let l=Number.isFinite(+s),i=n>=a.length;return s=!s&&v.isArray(r)?r.length:s,i?(v.hasOwnProp(r,s)?r[s]=v.isArray(r[s])?r[s].concat(o):[r[s],o]:r[s]=o,!l):((!v.hasOwnProp(r,s)||!v.isObject(r[s]))&&(r[s]=[]),t(a,o,r[s],n)&&v.isArray(r[s])&&(r[s]=LT(r[s])),!l)}if(v.isFormData(e)&&v.isFunction(e.entries)){let a={};return v.forEachEntry(e,(o,r)=>{t(ST(o),r,a,0)}),a}return null}var mc=CT;var $n=(e,t)=>e!=null&&v.hasOwnProp(e,t)?e[t]:void 0;function IT(e,t,a){if(v.isString(e))try{return(t||JSON.parse)(e),v.trim(e)}catch(o){if(o.name!=="SyntaxError")throw o}return(a||JSON.stringify)(e)}var tp={transitional:Jn,adapter:["xhr","http","fetch"],transformRequest:[function(t,a){let o=a.getContentType()||"",r=o.indexOf("application/json")>-1,n=v.isObject(t);if(n&&v.isHTMLForm(t)&&(t=new FormData(t)),v.isFormData(t))return r?JSON.stringify(mc(t)):t;if(v.isArrayBuffer(t)||v.isBuffer(t)||v.isStream(t)||v.isFile(t)||v.isBlob(t)||v.isReadableStream(t))return t;if(v.isArrayBufferView(t))return t.buffer;if(v.isURLSearchParams(t))return a.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),t.toString();let l;if(n){let i=$n(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return ep(t,i).toString();if((l=v.isFileList(t))||o.indexOf("multipart/form-data")>-1){let u=$n(this,"env"),d=u&&u.FormData;return tr(l?{"files[]":t}:t,d&&new d,i)}}return n||r?(a.setContentType("application/json",!1),IT(t)):t}],transformResponse:[function(t){let a=$n(this,"transitional")||tp.transitional,o=a&&a.forcedJSONParsing,r=$n(this,"responseType"),n=r==="json";if(v.isResponse(t)||v.isReadableStream(t))return t;if(t&&v.isString(t)&&(o&&!r||n)){let l=!(a&&a.silentJSONParsing)&&n;try{return JSON.parse(t,$n(this,"parseReviver"))}catch(i){if(l)throw i.name==="SyntaxError"?D.from(i,D.ERR_BAD_RESPONSE,this,null,$n(this,"response")):i}}return t}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:Ue.classes.FormData,Blob:Ue.classes.Blob},validateStatus:function(t){return t>=200&&t<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};v.forEach(["delete","get","head","post","put","patch","query"],e=>{tp.headers[e]={}});var es=tp;function Bl(e,t){let a=this||es,o=t||a,r=Qe.from(o.headers),n=o.data;return v.forEach(e,function(l){n=l.call(a,n,r.normalize(),t?t.status:void 0)}),r.normalize(),n}function _l(e){return!!(e&&e.__CANCEL__)}var ap=class extends D{constructor(t,a,o){super(t??"canceled",D.ERR_CANCELED,a,o),this.name="CanceledError",this.__CANCEL__=!0}},Qa=ap;function ql(e,t,a){let o=a.config.validateStatus;!a.status||!o||o(a.status)?e(a):t(new D("Request failed with status code "+a.status,a.status>=400&&a.status<500?D.ERR_BAD_REQUEST:D.ERR_BAD_RESPONSE,a.config,a.request,a))}function op(e){let t=/^([-+\w]{1,25}):(?:\/\/)?/.exec(e);return t&&t[1]||""}function wT(e,t){e=e||10;let a=new Array(e),o=new Array(e),r=0,n=0,s;return t=t!==void 0?t:1e3,function(i){let u=Date.now(),d=o[n];s||(s=u),a[r]=i,o[r]=u;let f=n,p=0;for(;f!==r;)p+=a[f++],f=f%e;if(r=(r+1)%e,r===n&&(n=(n+1)%e),u-s<t)return;let h=d&&u-d;return h?Math.round(p*1e3/h):void 0}}var Ix=wT;function AT(e,t){let a=0,o=1e3/t,r,n,s=(u,d=Date.now())=>{a=d,r=null,n&&(clearTimeout(n),n=null),e(...u)};return[(...u)=>{let d=Date.now(),f=d-a;f>=o?s(u,d):(r=u,n||(n=setTimeout(()=>{n=null,s(r)},o-f)))},()=>r&&s(r)]}var wx=AT;var ts=(e,t,a=3)=>{let o=0,r=Ix(50,250);return wx(n=>{if(!n||typeof n.loaded!="number")return;let s=n.loaded,l=n.lengthComputable?n.total:void 0,i=Math.max(0,l!=null?Math.min(s,l):s),u=Math.max(0,i-o),d=r(u);o=Math.max(o,i);let f={loaded:i,total:l,progress:l?i/l:void 0,bytes:u,rate:d||void 0,estimated:d&&l?(l-i)/d:void 0,event:n,lengthComputable:l!=null,[t?"download":"upload"]:!0};e(f)},a)},rp=(e,t)=>{let a=e!=null;return[o=>t[0]({lengthComputable:a,total:e,loaded:o}),t[1]]},np=(e,t=v.asap)=>(...a)=>t(()=>e(...a));var Ax=Ue.hasStandardBrowserEnv?((e,t)=>a=>(a=new URL(a,Ue.origin),e.protocol===a.protocol&&e.host===a.host&&(t||e.port===a.port)))(new URL(Ue.origin),Ue.navigator&&/(msie|trident)/i.test(Ue.navigator.userAgent)):()=>!0;var Tx=Ue.hasStandardBrowserEnv?{write(e,t,a,o,r,n,s){if(typeof document>"u")return;let l=[`${e}=${encodeURIComponent(t)}`];v.isNumber(a)&&l.push(`expires=${new Date(a).toUTCString()}`),v.isString(o)&&l.push(`path=${o}`),v.isString(r)&&l.push(`domain=${r}`),n===!0&&l.push("secure"),v.isString(s)&&l.push(`SameSite=${s}`),document.cookie=l.join("; ")},read(e){if(typeof document>"u")return null;let t=document.cookie.split(";");for(let a=0;a<t.length;a++){let o=t[a].replace(/^\s+/,""),r=o.indexOf("=");if(r!==-1&&o.slice(0,r)===e)try{return decodeURIComponent(o.slice(r+1))}catch{return o.slice(r+1)}}return null},remove(e){this.write(e,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function sp(e){return typeof e!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(e)}function lp(e,t){if(!t)return e;let a=e.length;for(;a>0&&e.charCodeAt(a-1)===47;)a--;return e.slice(0,a)+"/"+t.replace(/^\/+/,"")}var TT=/^https?:(?!\/\/)/i,RT=/[\t\n\r]/g;function ET(e){let t=0;for(;t<e.length&&e.charCodeAt(t)<=32;)t++;return e.slice(t)}function OT(e){return ET(e).replace(RT,"")}function DT(e){return e&&e.replace(/(^|&)([^=&]*=)?[^&]+/g,(t,a,o="")=>`${a}${o}${Pl}`)}function PT(e){let t=e.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Pl}@`),a=t.indexOf("#"),r=(a===-1?t:t.slice(0,a)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Pl}`);return a===-1?r:`${r}#${DT(t.slice(a+1))}`}function Rx(e,t){if(typeof e=="string"){let a=OT(e);if(TT.test(a))throw new D(`Invalid URL ${JSON.stringify(PT(a))}: missing "//" after protocol`,D.ERR_INVALID_URL,t)}}function Nl(e,t,a,o){Rx(t,o);let r=!sp(t);return e&&(r||a===!1)?(Rx(e,o),lp(e,t)):t}var Ex=e=>e instanceof Qe?{...e}:e,MT=e=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(e).concat(Object.getOwnPropertySymbols(e).filter(t=>Object.getOwnPropertyDescriptor(e,t).enumerable)):Object.keys(e);function Pa(e,t){e=e||{},t=t||{};let a=Object.create(null);Object.defineProperty(a,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function o(d,f,p,h){return v.isPlainObject(d)&&v.isPlainObject(f)?v.merge.call({caseless:h},d,f):v.isPlainObject(f)?v.merge({},f):v.isArray(f)?f.slice():f}function r(d,f,p,h){if(v.isUndefined(f)){if(!v.isUndefined(d))return o(void 0,d,p,h)}else return o(d,f,p,h)}function n(d,f){if(!v.isUndefined(f))return o(void 0,f)}function s(d,f){if(v.isUndefined(f)){if(!v.isUndefined(d))return o(void 0,d)}else return o(void 0,f)}function l(d){let f=v.hasOwnProp(t,"transitional")?t.transitional:void 0;if(!v.isUndefined(f))if(v.isPlainObject(f)){if(v.hasOwnProp(f,d))return f[d]}else return;let p=v.hasOwnProp(e,"transitional")?e.transitional:void 0;if(v.isPlainObject(p)&&v.hasOwnProp(p,d))return p[d]}function i(d,f,p){if(v.hasOwnProp(t,p))return o(d,f);if(v.hasOwnProp(e,p))return o(void 0,d)}let u={url:n,method:n,data:n,baseURL:s,transformRequest:s,transformResponse:s,paramsSerializer:s,timeout:s,timeoutMessage:s,withCredentials:s,withXSRFToken:s,adapter:s,responseType:s,xsrfCookieName:s,xsrfHeaderName:s,onUploadProgress:s,onDownloadProgress:s,decompress:s,maxContentLength:s,maxBodyLength:s,beforeRedirect:s,transport:s,httpAgent:s,httpsAgent:s,cancelToken:s,socketPath:s,allowedSocketPaths:s,responseEncoding:s,validateStatus:i,headers:(d,f,p)=>r(Ex(d),Ex(f),p,!0)};return v.forEach(MT({...e,...t}),function(f){if(f==="__proto__"||f==="constructor"||f==="prototype")return;let p=v.hasOwnProp(u,f)?u[f]:r,h=v.hasOwnProp(e,f)?e[f]:void 0,b=v.hasOwnProp(t,f)?t[f]:void 0,y=p(h,b,f);v.isUndefined(y)&&p!==i||(a[f]=y)}),v.hasOwnProp(t,"validateStatus")&&v.isUndefined(t.validateStatus)&&l("validateStatusUndefinedResolves")===!1&&(v.hasOwnProp(e,"validateStatus")?a.validateStatus=o(void 0,e.validateStatus):delete a.validateStatus),a}var BT=["content-type","content-length"];function ip(e,t,a){if(a!=="content-only"){e.set(t);return}Object.entries(t||{}).forEach(([o,r])=>{BT.includes(o.toLowerCase())&&e.set(o,r)})}var _T=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16)));function qT(e){let t=Pa({},e),a=p=>v.hasOwnProp(t,p)?t[p]:void 0,o=a("data"),r=a("withXSRFToken"),n=a("xsrfHeaderName"),s=a("xsrfCookieName"),l=a("headers"),i=a("auth"),u=a("baseURL"),d=a("allowAbsoluteUrls"),f=a("url");if(t.headers=l=Qe.from(l),t.url=Ml(Nl(u,f,d,t),a("params"),a("paramsSerializer")),i){let p=v.getSafeProp(i,"username")||"",h=v.getSafeProp(i,"password")||"";try{l.set("Authorization","Basic "+btoa(p+":"+(h?_T(h):"")))}catch(b){throw D.from(b,D.ERR_BAD_OPTION_VALUE,e)}}if(v.isFormData(o)&&(Ue.hasStandardBrowserEnv||Ue.hasStandardBrowserWebWorkerEnv||v.isReactNative(o)?l.setContentType(void 0):v.isFunction(o.getHeaders)&&ip(l,o.getHeaders(),a("formDataHeaderPolicy"))),Ue.hasStandardBrowserEnv&&(v.isFunction(r)&&(r=r(t)),r===!0||r==null&&Ax(t.url))){let h=n&&s&&Tx.read(s);h&&l.set(n,h)}return t}var pc=qT;var NT=typeof XMLHttpRequest<"u",Ox=NT&&function(e){return new Promise(function(a,o){let r=pc(e),n=r.data,s=Qe.from(r.headers).normalize(),{responseType:l,onUploadProgress:i,onDownloadProgress:u}=r,d,f,p,h,b;function y(){h&&h(),b&&b(),r.cancelToken&&r.cancelToken.unsubscribe(d),r.signal&&r.signal.removeEventListener("abort",d)}let x=new XMLHttpRequest;x.open(r.method.toUpperCase(),r.url,!0),x.timeout=r.timeout;function c(){if(!x)return;let g=Qe.from("getAllResponseHeaders"in x&&x.getAllResponseHeaders()),C={data:!l||l==="text"||l==="json"?x.responseText:x.response,status:x.status,statusText:x.statusText,headers:g,config:e,request:x};ql(function(S){a(S),y()},function(S){o(S),y()},C),x=null}"onloadend"in x?x.onloadend=c:x.onreadystatechange=function(){!x||x.readyState!==4||x.status===0&&!(x.responseURL&&x.responseURL.startsWith("file:"))||setTimeout(c)},x.onabort=function(){x&&(o(new D("Request aborted",D.ECONNABORTED,e,x)),y(),x=null)},x.onerror=function(k){let C=k&&k.message?k.message:"Network Error",w=new D(C,D.ERR_NETWORK,e,x);w.event=k||null,o(w),y(),x=null},x.ontimeout=function(){let k=r.timeout?"timeout of "+r.timeout+"ms exceeded":"timeout exceeded",C=r.transitional||Jn;r.timeoutErrorMessage&&(k=r.timeoutErrorMessage),o(new D(k,C.clarifyTimeoutError?D.ETIMEDOUT:D.ECONNABORTED,e,x)),y(),x=null},n===void 0&&s.setContentType(null),"setRequestHeader"in x&&v.forEach(cc(s),function(k,C){x.setRequestHeader(C,k)}),v.isUndefined(r.withCredentials)||(x.withCredentials=!!r.withCredentials),l&&l!=="json"&&(x.responseType=r.responseType),u&&([p,b]=ts(u,!0),x.addEventListener("progress",p)),i&&x.upload&&([f,h]=ts(i),x.upload.addEventListener("progress",f),x.upload.addEventListener("loadend",h)),(r.cancelToken||r.signal)&&(d=g=>{x&&(o(!g||g.type?new Qa(null,e,x):g),x.abort(),y(),x=null)},r.cancelToken&&r.cancelToken.subscribe(d),r.signal&&(r.signal.aborted?d():r.signal.addEventListener("abort",d)));let m=op(r.url);if(m&&!Ue.protocols.includes(m)){o(new D("Unsupported protocol "+m+":",D.ERR_BAD_REQUEST,e)),y();return}x.send(n||null)})};var UT=(e,t)=>{if(e=e?e.filter(Boolean):[],!t&&!e.length)return;let a=new AbortController,o=!1,r=function(i){if(!o){o=!0,s();let u=i instanceof Error?i:this.reason;a.abort(u instanceof D?u:new Qa(u instanceof Error?u.message:u))}},n=t&&setTimeout(()=>{n=null,r(new D(`timeout of ${t}ms exceeded`,D.ETIMEDOUT))},t),s=()=>{e&&(n&&clearTimeout(n),n=null,e.forEach(i=>{i.unsubscribe?i.unsubscribe(r):i.removeEventListener("abort",r)}),e=null)};e.forEach(i=>{if(!o){if(i.aborted){r.call(i);return}i.addEventListener("abort",r,{once:!0})}});let{signal:l}=a;return l.unsubscribe=()=>v.asap(s),l},Dx=UT;var zT=function*(e,t){let a=e.byteLength;if(!t||a<t){yield e;return}let o=0,r;for(;o<a;)r=o+t,yield e.slice(o,r),o=r},HT=async function*(e,t){for await(let a of FT(e))yield*zT(a,t)},FT=async function*(e){if(e[Symbol.asyncIterator]){yield*e;return}let t=e.getReader();try{for(;;){let{done:a,value:o}=await t.read();if(a)break;yield o}}finally{await t.cancel()}},up=(e,t,a,o)=>{let r=HT(e,t),n=0,s,l=i=>{s||(s=!0,o&&o(i))};return new ReadableStream({async pull(i){try{let{done:u,value:d}=await r.next();if(u){l(),i.close();return}let f=d.byteLength;if(a){let p=n+=f;a(p)}i.enqueue(new Uint8Array(d))}catch(u){throw l(u),u}},cancel(i){return l(i),r.return()}},{highWaterMark:2})};var Px=e=>e>=48&&e<=57||e>=65&&e<=70||e>=97&&e<=102,Bx=(e,t,a)=>t+2<a&&Px(e.charCodeAt(t+1))&&Px(e.charCodeAt(t+2)),Mx=e=>e<=57?e-48:(e&223)-55,GT=e=>e>=65&&e<=90||e>=97&&e<=122||e>=48&&e<=57||e===43||e===47||e===45||e===95,VT=e=>e===9||e===10||e===12||e===13||e===32,jT=e=>{let t=Math.floor(e/4),a=e%4;return t*3+(a===2?1:a===3?2:0)},XT=e=>{let t=e.length,a=0;return t>0&&e.charCodeAt(t-1)===61&&(a++,t>1&&e.charCodeAt(t-2)===61&&a++),Math.floor((t-a)*3/4)},QT=e=>{let t=e.length,a=0,o=0,r=!1;for(let n=0;n<t;n++){let s=e.charCodeAt(n);if(s===37&&Bx(e,n,t)&&(s=Mx(e.charCodeAt(n+1))*16+Mx(e.charCodeAt(n+2)),n+=2),!VT(s)){if(s===61){o++;continue}if(!GT(s)||o>0){r=!0;continue}a++}}return r||o>2||o>0&&(a+o)%4!==0||a%4===1?XT(e):jT(a)},WT=(e,t)=>{if(!e||typeof e!="string"||!e.startsWith("data:"))return 0;let a=e.indexOf(",");if(a<0)return 0;let o=e.slice(5,a),r=e.slice(a+1);if(/;base64/i.test(o))return t(r);let s=0;for(let l=0,i=r.length;l<i;l++){let u=r.charCodeAt(l);if(u===37&&Bx(r,l,i))s+=1,l+=2;else if(u<128)s+=1;else if(u<2048)s+=2;else if(u>=55296&&u<=56319&&l+1<i){let d=r.charCodeAt(l+1);d>=56320&&d<=57343?(s+=4,l++):s+=3}else s+=3}return s};function cp(e){let t=typeof e=="string"?e.indexOf("#"):-1;return WT(t===-1?e:e.slice(0,t),QT)}var as="1.19.0";var _x=64*1024,{isFunction:hc}=v,YT=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16))),qx=e=>{if(!v.isString(e))return e;try{return decodeURIComponent(e)}catch{return e}},Nx=(e,...t)=>{try{return!!e(...t)}catch{return!1}},KT=e=>{let t=e.indexOf("://"),a=e;return t!==-1&&(a=a.slice(t+3)),a.includes("@")||a.includes(":")},ZT=e=>{let t=v.global!==void 0&&v.global!==null?v.global:globalThis,{ReadableStream:a,TextEncoder:o}=t;e=v.merge.call({skipUndefined:!0},{Request:t.Request,Response:t.Response},e);let{fetch:r,Request:n,Response:s}=e,l=r?hc(r):typeof fetch=="function",i=hc(n),u=hc(s);if(!l)return!1;let d=l&&hc(a),f=l&&(typeof o=="function"?(c=>m=>c.encode(m))(new o):async c=>new Uint8Array(await new n(c).arrayBuffer())),p=i&&d&&Nx(()=>{let c=!1,m=new n(Ue.origin,{body:new a,method:"POST",get duplex(){return c=!0,"half"}}),g=m.headers.has("Content-Type");return m.body!=null&&m.body.cancel(),c&&!g}),h=u&&d&&Nx(()=>v.isReadableStream(new s("").body)),b={stream:h&&(c=>c.body)};l&&["text","arrayBuffer","blob","formData","stream"].forEach(c=>{!b[c]&&(b[c]=(m,g)=>{let k=m&&m[c];if(k)return k.call(m);throw new D(`Response type '${c}' is not supported`,D.ERR_NOT_SUPPORT,g)})});let y=async c=>{if(c==null)return 0;if(v.isBlob(c))return c.size;if(v.isSpecCompliantForm(c))return(await new n(Ue.origin,{method:"POST",body:c}).arrayBuffer()).byteLength;if(v.isArrayBufferView(c)||v.isArrayBuffer(c))return c.byteLength;if(v.isURLSearchParams(c)&&(c=c+""),v.isString(c))return(await f(c)).byteLength},x=async(c,m)=>{let g=v.toFiniteNumber(c.getContentLength());return g??y(m)};return async c=>{let{url:m,method:g,data:k,signal:C,cancelToken:w,timeout:S,onDownloadProgress:I,onUploadProgress:O,responseType:P,headers:X,withCredentials:pe="same-origin",fetchOptions:z,maxContentLength:M,maxBodyLength:G}=pc(c),q=v.isNumber(M)&&M>-1,he=v.isNumber(G)&&G>-1,F=Q=>v.hasOwnProp(c,Q)?c[Q]:void 0,Oe=r||fetch;P=P?(P+"").toLowerCase():"text";let le=Dx([C,w&&w.toAbortSignal()],S),ge=null,te=le&&le.unsubscribe&&(()=>{le.unsubscribe()}),ye,ze=null,We=()=>new D("Request body larger than maxBodyLength limit",D.ERR_BAD_REQUEST,c,ge);try{let Q,J=F("auth");if(J){let H=v.getSafeProp(J,"username")||"",ue=v.getSafeProp(J,"password")||"";Q={username:H,password:ue}}if(KT(m)){let H=new URL(m,Ue.origin);if(!Q&&(H.username||H.password)){let ue=qx(H.username),Ge=qx(H.password);Q={username:ue,password:Ge}}(H.username||H.password)&&(H.username="",H.password="",m=H.href)}if(Q&&(X.delete("authorization"),X.set("Authorization","Basic "+btoa(YT((Q.username||"")+":"+(Q.password||""))))),q&&typeof m=="string"&&m.startsWith("data:")&&cp(m)>M)throw new D("maxContentLength size of "+M+" exceeded",D.ERR_BAD_RESPONSE,c,ge);if(he&&g!=="get"&&g!=="head"){let H=await y(k);if(typeof H=="number"&&isFinite(H)&&(ye=H,H>G))throw We()}let pt=he&&(v.isReadableStream(k)||v.isStream(k)),qt=(H,ue,Ge)=>up(H,_x,we=>{if(he&&we>G)throw ze=We();ue&&ue(we)},Ge);if(p&&g!=="get"&&g!=="head"&&(O||pt)){if(ye=ye??await x(X,k),ye!==0||pt){let H=new n(m,{method:"POST",body:k,duplex:"half"}),ue;if(v.isFormData(k)&&(ue=H.headers.get("content-type"))&&X.setContentType(ue),H.body){let[Ge,we]=O&&rp(ye,ts(np(O)))||[];k=qt(H.body,Ge,we)}}}else if(pt&&!i&&d&&g!=="get"&&g!=="head")k=qt(k);else if(pt&&i&&!p&&g!=="get"&&g!=="head")throw new D("Stream request bodies are not supported by the current fetch implementation",D.ERR_NOT_SUPPORT,c,ge);v.isString(pe)||(pe=pe?"include":"omit");let Zt=i&&"credentials"in n.prototype;if(v.isFormData(k)){let H=X.getContentType();H&&/^multipart\/form-data/i.test(H)&&!/boundary=/i.test(H)&&X.delete("content-type")}X.set("User-Agent","axios/"+as,!1);let ht={...z,signal:le,method:g.toUpperCase(),headers:cc(X.normalize()),body:k,duplex:"half",credentials:Zt?pe:void 0};ge=i&&new n(m,ht);let Fe=await(i?Oe(ge,z):Oe(m,ht)),Jt=Qe.from(Fe.headers);if(q){let H=v.toFiniteNumber(Jt.getContentLength());if(H!=null&&H>M)throw new D("maxContentLength size of "+M+" exceeded",D.ERR_BAD_RESPONSE,c,ge)}let Tt=h&&(P==="stream"||P==="response");if(h&&Fe.body&&(I||q||Tt&&te)){let H={};["status","statusText","headers"].forEach($t=>{H[$t]=Fe[$t]});let ue=v.toFiniteNumber(Jt.getContentLength()),[Ge,we]=I&&rp(ue,ts(np(I),!0))||[],Kr=0,xt=$t=>{if(q&&(Kr=$t,Kr>M))throw new D("maxContentLength size of "+M+" exceeded",D.ERR_BAD_RESPONSE,c,ge);Ge&&Ge($t)};Fe=new s(up(Fe.body,_x,xt,()=>{we&&we(),te&&te()}),H)}P=P||"text";let Ye=await b[v.findKey(b,P)||"text"](Fe,c);if(q&&!h&&!Tt){let H;if(Ye!=null&&(typeof Ye.byteLength=="number"?H=Ye.byteLength:typeof Ye.size=="number"?H=Ye.size:typeof Ye=="string"&&(H=typeof o=="function"?new o().encode(Ye).byteLength:Ye.length)),typeof H=="number"&&H>M)throw new D("maxContentLength size of "+M+" exceeded",D.ERR_BAD_RESPONSE,c,ge)}return!Tt&&te&&te(),await new Promise((H,ue)=>{ql(H,ue,{data:Ye,headers:Qe.from(Fe.headers),status:Fe.status,statusText:Fe.statusText,config:c,request:ge})})}catch(Q){if(te&&te(),le&&le.aborted&&le.reason instanceof D){let J=le.reason;throw J.config=c,ge&&(J.request=ge),Q!==J&&Object.defineProperty(J,"cause",{__proto__:null,value:Q,writable:!0,enumerable:!1,configurable:!0}),J}if(ze)throw ge&&!ze.request&&(ze.request=ge),ze;if(Q instanceof D)throw ge&&!Q.request&&(Q.request=ge),Q;if(Q&&Q.name==="TypeError"&&/Load failed|fetch/i.test(Q.message)){let J=new D("Network Error",D.ERR_NETWORK,c,ge,Q&&Q.response);throw Object.defineProperty(J,"cause",{__proto__:null,value:Q.cause||Q,writable:!0,enumerable:!1,configurable:!0}),J}throw D.from(Q,Q&&Q.code,c,ge,Q&&Q.response)}}},JT=new Map,dp=e=>{let t=e&&e.env||{},{fetch:a,Request:o,Response:r}=t,n=[o,r,a],s=n.length,l=s,i,u,d=JT;for(;l--;)i=n[l],u=d.get(i),u===void 0&&d.set(i,u=l?new Map:ZT(t)),d=u;return u},oD=dp();var fp={http:er,xhr:Ox,fetch:{get:dp}};v.forEach(fp,(e,t)=>{if(e){try{Object.defineProperty(e,"name",{__proto__:null,value:t})}catch{}Object.defineProperty(e,"adapterName",{__proto__:null,value:t})}});var Ux=e=>`- ${e}`,eR=e=>v.isFunction(e)||e===null||e===!1;function tR(e,t){e=v.isArray(e)?e:[e];let{length:a}=e,o,r,n={};for(let s=0;s<a;s++){o=e[s];let l;if(r=o,!eR(o)&&(r=fp[(l=String(o)).toLowerCase()],r===void 0))throw new D(`Unknown adapter '${l}'`);if(r&&(v.isFunction(r)||(r=r.get(t))))break;n[l||"#"+s]=r}if(!r){let s=Object.entries(n).map(([i,u])=>`adapter ${i} `+(u===!1?"is not supported by the environment":"is not available in the build")),l=a?s.length>1?`since :
`+s.map(Ux).join(`
`):" "+Ux(s[0]):"as no adapter specified";throw new D("There is no suitable adapter to dispatch the request "+l,D.ERR_NOT_SUPPORT)}return r}var gc={getAdapter:tR,adapters:fp};function mp(e){if(e.cancelToken&&e.cancelToken.throwIfRequested(),e.signal&&e.signal.aborted)throw new Qa(null,e)}function Ul(e){return mp(e),e.headers=Qe.from(e.headers),e.data=Bl.call(e,e.transformRequest),["post","put","patch"].indexOf(e.method)!==-1&&e.headers.setContentType("application/x-www-form-urlencoded",!1),gc.getAdapter(e.adapter||es.adapter,e)(e).then(function(o){mp(e),e.response=o;try{o.data=Bl.call(e,e.transformResponse,o)}finally{delete e.response}return o.headers=Qe.from(o.headers),o},function(o){if(!_l(o)&&(mp(e),o&&o.response)){e.response=o.response;try{o.response.data=Bl.call(e,e.transformResponse,o.response)}finally{delete e.response}o.response.headers=Qe.from(o.response.headers)}return Promise.reject(o)})}var yc={};["object","boolean","number","function","string","symbol"].forEach((e,t)=>{yc[e]=function(o){return typeof o===e||"a"+(t<1?"n ":" ")+e}});var zx={};yc.transitional=function(t,a,o){function r(n,s){return"[Axios v"+as+"] Transitional option '"+n+"'"+s+(o?". "+o:"")}return(n,s,l)=>{if(t===!1)throw new D(r(s," has been removed"+(a?" in "+a:"")),D.ERR_DEPRECATED);return a&&!zx[s]&&(zx[s]=!0,console.warn(r(s," has been deprecated since v"+a+" and will be removed in the near future"))),t?t(n,s,l):!0}};yc.spelling=function(t){return(a,o)=>(console.warn(`${o} is likely a misspelling of ${t}`),!0)};function aR(e,t,a){if(typeof e!="object"||e===null)throw new D("options must be an object",D.ERR_BAD_OPTION_VALUE);let o=Object.keys(e),r=o.length;for(;r-- >0;){let n=o[r],s=Object.prototype.hasOwnProperty.call(t,n)?t[n]:void 0;if(s){let l=e[n],i=l===void 0||s(l,n,e);if(i!==!0)throw new D("option "+n+" must be "+i,D.ERR_BAD_OPTION_VALUE);continue}if(a!==!0)throw new D("Unknown option "+n,D.ERR_BAD_OPTION)}}var zl={assertOptions:aR,validators:yc};var Ot=zl.validators,os=class{constructor(t){this.defaults=t||{},this.interceptors={request:new Km,response:new Km}}async request(t,a){try{return await this._request(t,a)}catch(o){if(o instanceof Error){let r={};Error.captureStackTrace?Error.captureStackTrace(r):r=new Error;let n=(()=>{if(!r.stack)return"";let s=r.stack.indexOf(`
`);return s===-1?"":r.stack.slice(s+1)})();try{if(!o.stack)o.stack=n;else if(n){let s=n.indexOf(`
`),l=s===-1?-1:n.indexOf(`
`,s+1),i=l===-1?"":n.slice(l+1);String(o.stack).endsWith(i)||(o.stack+=`
`+n)}}catch{}}throw o}}_request(t,a){typeof t=="string"?(a=a||{},a.url=t):a=t||{},a=Pa(this.defaults,a);let{transitional:o,paramsSerializer:r,headers:n}=a;o!==void 0&&zl.assertOptions(o,{silentJSONParsing:Ot.transitional(Ot.boolean),forcedJSONParsing:Ot.transitional(Ot.boolean),clarifyTimeoutError:Ot.transitional(Ot.boolean),legacyInterceptorReqResOrdering:Ot.transitional(Ot.boolean),advertiseZstdAcceptEncoding:Ot.transitional(Ot.boolean),validateStatusUndefinedResolves:Ot.transitional(Ot.boolean)},!1),r!=null&&(v.isFunction(r)?a.paramsSerializer={serialize:r}:zl.assertOptions(r,{encode:Ot.function,serialize:Ot.function},!0)),a.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?a.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:a.allowAbsoluteUrls=!0),zl.assertOptions(a,{baseUrl:Ot.spelling("baseURL"),withXsrfToken:Ot.spelling("withXSRFToken")},!0),a.method=(a.method||this.defaults.method||"get").toLowerCase();let s=n&&v.merge(n.common,n[a.method]);n&&v.forEach(["delete","get","head","post","put","patch","query","common"],b=>{delete n[b]}),a.headers=Qe.concat(s,n);let l=[],i=!0;this.interceptors.request.forEach(function(y){if(typeof y.runWhen=="function"&&y.runWhen(a)===!1)return;i=i&&y.synchronous;let x=a.transitional||Jn;x&&x.legacyInterceptorReqResOrdering?l.unshift(y.fulfilled,y.rejected):l.push(y.fulfilled,y.rejected)});let u=[];this.interceptors.response.forEach(function(y){u.push(y.fulfilled,y.rejected)});let d,f=0,p;if(!i){let b=[Ul.bind(this),void 0];for(b.unshift(...l),b.push(...u),p=b.length,d=Promise.resolve(a);f<p;)d=d.then(b[f++],b[f++]);return d}p=l.length;let h=a;for(;f<p;){let b=l[f++],y=l[f++];try{h=b?b(h):h}catch(x){if(!y){d=Promise.reject(x);break}try{let c=y.call(this,x);v.isThenable(c)&&(d=Promise.resolve(c).then(()=>Ul.call(this,h)))}catch(c){d=Promise.reject(c)}break}}if(!d)try{d=Ul.call(this,h)}catch(b){d=Promise.reject(b)}for(f=0,p=u.length;f<p;)d=d.then(u[f++],u[f++]);return d}getUri(t){t=Pa(this.defaults,t);let a=Nl(t.baseURL,t.url,t.allowAbsoluteUrls,t);return Ml(a,t.params,t.paramsSerializer)}};v.forEach(["delete","get","head","options"],function(t){os.prototype[t]=function(a,o){return this.request(Pa(o||{},{method:t,url:a,data:o&&v.hasOwnProp(o,"data")?o.data:void 0}))}});v.forEach(["post","put","patch","query"],function(t){function a(o){return function(n,s,l){return this.request(Pa(l||{},{method:t,headers:o?{"Content-Type":"multipart/form-data"}:{},url:n,data:s}))}}os.prototype[t]=a(),t!=="query"&&(os.prototype[t+"Form"]=a(!0))});var Hl=os;var pp=class e{constructor(t){if(typeof t!="function")throw new TypeError("executor must be a function.");let a;this.promise=new Promise(function(n){a=n});let o=this;this.promise.then(r=>{if(!o._listeners)return;let n=o._listeners.length;for(;n-- >0;)o._listeners[n](r);o._listeners=null}),this.promise.then=r=>{let n,s=new Promise(l=>{o.subscribe(l),n=l}).then(r);return s.cancel=function(){o.unsubscribe(n)},s},t(function(n,s,l){o.reason||(o.reason=new Qa(n,s,l),a(o.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(t){if(this.reason){t(this.reason);return}this._listeners?this._listeners.push(t):this._listeners=[t]}unsubscribe(t){if(!this._listeners)return;let a=this._listeners.indexOf(t);a!==-1&&this._listeners.splice(a,1)}toAbortSignal(){let t=new AbortController,a=o=>{t.abort(o)};return this.subscribe(a),t.signal.unsubscribe=()=>this.unsubscribe(a),t.signal}static source(){let t;return{token:new e(function(r){t=r}),cancel:t}}},Hx=pp;function hp(e){return function(a){return e.apply(null,a)}}function gp(e){return v.isObject(e)&&e.isAxiosError===!0}var yp={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(yp).forEach(([e,t])=>{yp[t]=e});var Fx=yp;function Gx(e){let t=new Hl(e),a=Tl(Hl.prototype.request,t);return v.extend(a,Hl.prototype,t,{allOwnKeys:!0}),v.extend(a,t,null,{allOwnKeys:!0}),a.create=function(r){return Gx(Pa(e,r))},a}var nt=Gx(es);nt.Axios=Hl;nt.CanceledError=Qa;nt.CancelToken=Hx;nt.isCancel=_l;nt.VERSION=as;nt.toFormData=tr;nt.AxiosError=D;nt.Cancel=nt.CanceledError;nt.all=function(t){return Promise.all(t)};nt.spread=hp;nt.isAxiosError=gp;nt.mergeConfig=Pa;nt.AxiosHeaders=Qe;nt.formToJSON=e=>mc(v.isHTMLForm(e)?new FormData(e):e);nt.getAdapter=gc.getAdapter;nt.HttpStatusCode=Fx;nt.default=nt;var vc=nt;var{Axios:eP,AxiosError:tP,CanceledError:aP,isCancel:oP,CancelToken:rP,VERSION:nP,all:sP,Cancel:lP,isAxiosError:iP,spread:uP,toFormData:cP,AxiosHeaders:dP,HttpStatusCode:fP,formToJSON:mP,getAdapter:pP,mergeConfig:hP,create:gP}=vc;var Ma=vc.create({baseURL:"/",withCredentials:!0,timeout:2e4});Ma.interceptors.request.use(e=>{let t=new URL(e.url??"",window.location.origin);if(t.origin!==window.location.origin||!t.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("\u76D8\u70B9\u63A5\u53E3\u5730\u5740\u65E0\u6548");return e});Ma.interceptors.response.use(e=>e,e=>((e?.response?.status===401||e?.response?.status===403&&e?.config?.method==="get")&&(String(e?.config?.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:e.response.status}))),Promise.reject(e)));function Ba(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let e=crypto.getRandomValues(new Uint8Array(16));e[6]=e[6]&15|64,e[8]=e[8]&63|128;let t=Array.from(e,a=>a.toString(16).padStart(2,"0")).join("");return[t.slice(0,8),t.slice(8,12),t.slice(12,16),t.slice(16,20),t.slice(20)].join("-")}var Vx=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C"],rs=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var Fl=["\u7535\u6C14","\u6696\u901A","\u5F31\u7535","\u6D88\u9632","EHS","\u571F\u5EFA"];function jx(e){let t=Array.isArray(e)?e:typeof e=="string"?e.split(/[、,，;；/]/u):[],a=o=>({\u5B89\u5168:"EHS",\u5B89\u5168\u4E0E\u73AF\u5883:"EHS",\u4F9B\u914D\u7535:"\u7535\u6C14"})[o]||o;return Fl.filter(o=>t.some(r=>typeof r=="string"&&a(r.trim().toUpperCase())===o))}function vp(e){return e==="building_admin"||e==="professional_engineer"?rs:e==="inventory_admin"||e==="purchase_applicant"?Vx:null}function Xx(e,t,a){let o=vp(e);return o?o.includes(t)?a===void 0?!0:Array.isArray(a)&&a.length>0&&a.length<=o.length&&a[0]===t&&new Set(a).size===a.length&&a.every(r=>o.includes(r)):!1:a===void 0&&t===null}var Zx=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],kp="/risk-inspection-dashboard/cross",oR=[{path:"/nantong-base",label:"\u57FA\u5730\u95E8\u6237",group:"platform"},{path:"/operations-architecture",label:"\u4E1A\u52A1\u67B6\u6784",group:"platform"},{path:"/today-focus-checklist",label:"\u4ECA\u65E5\u91CD\u70B9",group:"operations"},{path:"/today-operations-panorama",label:"\u4ECA\u65E5\u822A\u56FE",group:"operations"},{path:"/monthly-operations",label:"\u667A\u8231\u6708\u89C8",group:"operations"},{path:"/campus-operations-dashboard",label:"\u4E3B\u53D8\u8FD0\u884C",group:"operations"},{path:"/monthly-schedule",label:"\u6392\u73ED\u4E2D\u5FC3",group:"people"},{path:"/organization",label:"\u7EC4\u7EC7\u67B6\u6784",group:"people"},{path:"/training-certification-management",label:"\u57F9\u8BAD\u6301\u8BC1",group:"people"},{path:"/construction-management",label:"\u65BD\u5DE5\u7BA1\u7406",group:"safety"},{path:"/risk-inspection-dashboard",label:"\u98CE\u9669\u6392\u67E5",group:"safety"},{path:kp,label:"\u4EA4\u53C9\u4E92\u67E5\u4E92\u7EA0",group:"safety"},{path:"/quality-assessment",label:"\u8D28\u91CF\u8BC4\u4F30",group:"safety"},{path:"/monthly-alarm-overview",label:"\u6708\u5EA6\u544A\u8B66\u603B\u89C8",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"\u5B6A\u751F\u56FE\u8C31",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"\u8BBE\u5907\u751F\u547D\u5468\u671F",group:"equipment"},{path:"/equipment-ledger-management",label:"\u8BBE\u5907\u53F0\u8D26\u7BA1\u7406",group:"equipment"},{path:"/threshold-management",label:"\u9608\u503C\u7BA1\u7406",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"\u8BBE\u5907\u8F6E\u5DE1",group:"equipment"},{path:"/purchase-inventory-management",label:"\u91C7\u8D2D\u7BA1\u7406",group:"supply"},{path:"/inventory-management",label:"\u5E93\u5B58\u7BA1\u7406",group:"supply"},{path:"/operations-tools-management",label:"\u8FD0\u7EF4\u5DE5\u5177\u7BA1\u7406",group:"supply"},{path:"/contract-management",label:"\u5408\u540C\u7BA1\u7406",group:"supply"},{path:"/operations-kb",label:"\u8FD0\u7EF4\u77E5\u8BC6\u5E93",group:"knowledge"},{path:"/file-publication",label:"\u6587\u4EF6\u53D1\u5E03",group:"knowledge"},{path:"/meeting-management",label:"\u8BAE\u4E8B\u822A\u8FF9",group:"knowledge"},{path:"/system-monthly-report",label:"\u4F53\u7CFB\u6708\u62A5",group:"knowledge"},{path:"/ali-monthly-report",label:"\u6708\u5EA6\u62A5\u544A",group:"knowledge"},{path:"/mbti-assessment",label:"\u6027\u683C\u6D4B\u8BC4",group:"people"}],Gl="/exhaust-valve-map",bp=oR.map(e=>e.path),Qx=new Set([...bp,Gl]);function bc(e){return Array.isArray(e)&&e.length<=Qx.size&&e.every(t=>typeof t=="string"&&Qx.has(t))&&new Set(e).size===e.length}function rR(e){return String(e||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var nR="/purchase-inventory-management";function sR(e){return e==="/purchase-inventory-management/apply/new"}var lR=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),Wx=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),iR="/monthly-schedule",Jx=[iR,"/today-operations-panorama",kp],uR="/construction-management",ns="/contract-management",Yx="/inventory-management",Kx="/operations-tools-management";function $x(e,t){let a=rR(t);if(a===Gl||a.startsWith(Gl+"/"))return!1;if(e==="site_member")return Jx.some(n=>a===n||a.startsWith(`${n}/`))||$x("guest",t);if(e==="admin")return!0;if(e==="guest"&&a.startsWith("/monthly-schedule/")||e==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(n=>a===n||a.startsWith(`${n}/`))||a==="/system-configuration"||a.startsWith("/system-configuration/"))return!1;if(e==="professional_admin"||e==="professional_engineer")return Wx.has(a)||[...lR].some(n=>a===n||a.startsWith(`${n}/`));if(a===uR)return e!=="guest";let o=Wx.has(a),r=a===nR||sR(a);return e==="editor"?!(a===ns||a.startsWith(`${ns}/`)):e==="inventory_admin"?o||a===Yx||a===Kx:e==="building_admin"?o||a===Yx||a===Kx||a==="/equipment-ledger-management"||a==="/equipment-lifecycle-dashboard"||r||a==="/training-certification-management"||a==="/risk-inspection-dashboard"||a==="/quality-assessment"||a==="/monthly-alarm-overview":e==="purchase_admin"?o||r||a===ns||a.startsWith(`${ns}/`):e==="purchase_applicant"?o||r:e==="duty_editor"?o:e==="supply_chain_admin"?o||r||a===ns||a.startsWith(`${ns}/`):o}function xp(e,t){return e==="site_member"&&t?.site_member===void 0?[...new Set([...xp("guest",t),...Jx])]:e==="admin"?[...bp]:(t?.[e]??bp.filter(a=>$x(e,a))).filter(a=>a!==Gl)}var ss=["read","export","refresh"],Ca=["read","create","update","delete","export","refresh"],Cp=[{id:"knowledge",label:"\u8FD0\u7EF4\u77E5\u8BC6\u5E93",page:"/operations-kb",scoped:!1,actions:Ca},{id:"file_publication",label:"\u6587\u4EF6\u53D1\u5E03",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"\u6587\u4EF6\u53D1\u5E03 \xB7 \u591A\u7EF4\u8868\u8BB0\u5F55",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"\u8BAE\u4E8B\u822A\u8FF9",page:"/meeting-management",scoped:!1,actions:[...Ca,"notify"]},{id:"system_reports",label:"\u4F53\u7CFB\u6708\u62A5",page:"/system-monthly-report",scoped:!1,actions:[...Ca,"approve"]},{id:"monthly_reports",label:"\u6708\u5EA6\u62A5\u544A",page:"/ali-monthly-report",scoped:!1,actions:[...Ca,"notify"]},{id:"risk",label:"\u98CE\u9669\u6392\u67E5",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"\u8D28\u91CF\u8BC4\u4F30",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"\u6708\u5EA6\u544A\u8B66",page:"/monthly-alarm-overview",scoped:!0,actions:ss},{id:"equipment_ledger",label:"\u8BBE\u5907\u53F0\u8D26",page:"/equipment-ledger-management",scoped:!0,actions:[...ss,"update"]},{id:"equipment_lifecycle",label:"\u8BBE\u5907\u5168\u751F\u547D\u5468\u671F",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:ss},{id:"thresholds",label:"\u9608\u503C\u7BA1\u7406",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"\u5DE1\u68C0\u7BA1\u7406",page:"/equipment-patrol-dashboard",scoped:!0,actions:ss},{id:"exhaust_valves",label:"\u6392\u6C14\u9600\u5B9A\u4F4D",page:"/exhaust-valve-map",scoped:!0,actions:ss},{id:"purchase",label:"\u91C7\u8D2D\u7BA1\u7406",page:"/purchase-inventory-management",scoped:!0,actions:[...Ca,"approve","order","receive","notify"]},{id:"inventory",label:"\u5E93\u5B58\u4E0E\u51FA\u5165\u5E93",page:"/inventory-management",scoped:!0,actions:[...Ca,"borrow","confirm","notify"]},{id:"stocktake",label:"\u5E93\u5B58\u76D8\u70B9",page:"/inventory-management",scoped:!0,actions:[...Ca,"confirm"]},{id:"tools",label:"\u8FD0\u7EF4\u5DE5\u5177",page:"/operations-tools-management",scoped:!0,actions:ss},{id:"contracts",label:"\u5408\u540C\u7BA1\u7406",page:"/contract-management",scoped:!0,actions:[...Ca,"confirm","notify"]},{id:"base_portal",label:"\u57FA\u5730\u95E8\u6237",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"\u4E1A\u52A1\u67B6\u6784",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"\u91CD\u70B9\u4E8B\u9879\u4E0E\u65E5\u5386",page:"/today-focus-checklist",scoped:!1,actions:Ca},{id:"today_operations",label:"\u4ECA\u65E5\u822A\u56FE",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"\u544A\u8B66\u4EBA\u5DE5\u6838\u5BF9",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"\u667A\u8231\u6708\u89C8",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"\u4E3B\u53D8\u8FD0\u884C",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"\u6392\u73ED\u603B\u89C8",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"\u6392\u73ED\u4E0E\u4EBA\u5458\u8C03\u6574",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"\u4EBA\u5458\u6392\u73ED\u660E\u7EC6",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"\u975E\u503C\u73ED\u4EBA\u5458\u6392\u73ED",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"\u6392\u73ED\u6838\u67E5\u4E0E\u4FEE\u590D",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"\u8BF7\u4F11\u5047\u7533\u8BF7",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"\u52A0\u73ED\u7533\u8BF7",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"\u8003\u52E4\u4E0E\u5DE5\u65F6",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"\u4EBA\u5458\u5DE5\u65F6\u4E0E\u4F11\u5047\u5206\u6790",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"\u53D8\u66F4\u4E0E\u6F14\u7EC3\u8BB0\u5F55",page:"/monthly-schedule",scoped:!1,actions:Ca},{id:"change_requests",label:"\u53D8\u66F4\u7533\u8BF7",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"\u53D8\u66F4\u8BB0\u5F55\u9644\u4EF6",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"\u5F02\u5E38\u4E8B\u9879\u8DDF\u8FDB",page:"/monthly-schedule",scoped:!1,actions:Ca},{id:"organization",label:"\u7EC4\u7EC7\u4E0E\u4EBA\u5458\u8D44\u6599",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"\u7EC4\u7EC7\u4EBA\u5458\u8BE6\u7EC6\u6863\u6848",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"\u6392\u73ED\u4EBA\u5458\u8BE6\u7EC6\u8D44\u6599",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"\u57F9\u8BAD\u7BA1\u7406",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"\u6301\u8BC1\u7BA1\u7406",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"\u65BD\u5DE5\u9879\u76EE\u4E0E\u8DDF\u8FDB",page:"/construction-management",scoped:!1,actions:[...Ca,"confirm"]},{id:"personality",label:"\u6027\u683C\u6D4B\u8BC4",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"\u5B6A\u751F\u56FE\u8C31\u5165\u53E3",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function ar(e){return Cp.find(t=>t.id===e)}function Lp(e,t){return e===null||Array.isArray(e)&&e.length>0&&e.length<=t.length&&e.every(a=>typeof a=="string"&&t.includes(a))&&new Set(e).size===e.length}function kc(e){if(!Array.isArray(e)||e.length>100)return!1;let t=new Set;return e.every(a=>{if(!a||typeof a!="object"||Array.isArray(a)||Object.keys(a).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof a.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(a.id)||t.has(a.id)||!["allow","deny"].includes(a.effect))return!1;t.add(a.id);let o=Cp.find(r=>r.id===a.module);return!!o&&Array.isArray(a.actions)&&a.actions.length>0&&a.actions.length<=o.actions.length&&a.actions.every(r=>typeof r=="string"&&o.actions.includes(r))&&new Set(a.actions).size===a.actions.length&&Lp(a.buildings,rs)&&Lp(a.specialties,Fl)&&(o.scoped||a.buildings===null&&a.specialties===null)})}function or(e){let a=(Array.isArray(e)?e:typeof e=="string"?e.split(/[、,，;；/]/u):[]).map(o=>typeof o=="string"?o.trim().replace(/^([abcdeh])楼$/i,(r,n)=>`${n.toUpperCase()}\u697C`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110\u7AD9"):"");return a.length&&a.every(o=>rs.includes(o))?[...new Set(a)]:[]}function Nr(e){let t=jx(e),a=Array.isArray(e)?e:typeof e=="string"?e.split(/[、,，;；/]/u):[];return t.length&&t.length===a.length?t:[]}function ls(e,t){if(e.module!==t.module||!e.actions.includes(t.action))return!1;let a=or(t.building),o=Nr(t.specialty);return(e.buildings===null||a.length>0&&a.every(r=>e.buildings.includes(r)))&&(e.specialties===null||o.length>0&&o.every(r=>e.specialties.includes(r)))}function Ip(e,t){if(e.effect!=="deny"||e.module!==t.module||!e.actions.includes(t.action))return!1;let a=or(t.building),o=Nr(t.specialty);return(e.buildings===null||!a.length||a.some(r=>e.buildings.includes(r)))&&(e.specialties===null||!o.length||o.some(r=>e.specialties.includes(r)))}function Vl(e,t){if(e.role==="admin")return!0;if(t.module==="file_publication_table")return!1;if(t.module==="file_publication")return t.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(e.role);if(t.module==="organization_profile")return e.role==="editor";if(t.module==="personnel_time_insights")return!1;if(t.module==="personnel_profile")return["editor","duty_editor"].includes(e.role);if(t.module==="change_requests")return t.action==="create"&&e.role!=="site_member";if(t.module==="personality"&&t.action==="create")return e.role!=="site_member";if(t.module==="change_documents")return["editor","duty_editor"].includes(e.role);if(t.module==="change_management"&&t.action==="delete")return["editor","duty_editor"].includes(e.role);if(t.module==="personnel_schedule")return t.action==="read"?e.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(e.role);if(t.module==="non_duty_schedule")return e.role==="editor"||t.action==="read"&&e.role==="site_member";if(t.module==="schedule_diagnostics")return e.role==="editor";if(t.module==="attendance")return t.action==="read"?e.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(e.role);if(t.module==="schedule_assignments"&&t.action==="read")return["editor","duty_editor","site_member"].includes(e.role);let a=ar(t.module);if(!a)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(t.module))return t.action==="read"?xp(e.role).includes(a.page):t.action==="create"&&["leave_requests","overtime_requests"].includes(t.module)?!0:t.module==="construction"?e.role==="construction_admin"||e.role==="editor"&&t.action!=="delete":["editor","duty_editor"].includes(e.role)&&!["delete","approve"].includes(t.action);if(e.role==="professional_admin"||e.role==="professional_engineer"){if(!a.scoped)return!0;let r=Nr(t.specialty);if(!r.length||!r.every(s=>e.specialties?.includes(s)))return!1;if(e.role==="professional_admin")return!0;let n=or(t.building);return!!n.length&&n.every(s=>(e.buildings||[e.purchaseBuilding]).includes(s))}let o=["purchase","inventory","stocktake","contracts","tools"].includes(t.module);if(e.role==="editor")return t.module!=="contracts"&&(t.module==="purchase"&&t.action==="delete"||!["delete","approve","order"].includes(t.action));if(["purchase_admin","supply_chain_admin"].includes(e.role))return o;if(["building_admin","inventory_admin","purchase_applicant"].includes(e.role)){if(e.role==="purchase_applicant"&&["approve","notify","refresh"].includes(t.action))return!1;let r=e.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:e.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],n=or(t.building);return r.includes(t.module)&&!!n.length&&n.every(s=>(e.buildings||[e.purchaseBuilding]).includes(s))}return!1}function oS(e,t){return wp(e,t,!1)}function cR(e){let t=structuredClone({role:e.role,purchaseBuilding:e.purchaseBuilding,buildings:e.buildings,specialties:e.specialties,personalRules:e.personalRules,effectiveAuthorization:e.effectiveAuthorization,permissionContext:e.permissionContext}),a=(t.personalRules===void 0||kc(t.personalRules))&&(!t.effectiveAuthorization||Ap(t.effectiveAuthorization,t.role==="admin"));return o=>a?wp(t,o,!0):{allowed:!1,source:"none"}}function wp(e,t,a){let o=Cp.find(u=>u.id===t.module);if(!o||!o.actions.includes(t.action)||!a&&e.personalRules!==void 0&&!kc(e.personalRules))return{allowed:!1,source:"none"};if(t.module==="inventory"&&t.action==="borrow"){let u=e.effectiveAuthorization;if(u&&!a&&!Ap(u,e.role==="admin"))return{allowed:!1,source:"none"};let f=(u?[...u.overrides.rules,...u.baseline.rules,...(u.baseline.grantSnapshots||[]).flatMap(b=>[...b.baseline.rules,...b.overrides.rules,...(b.overrideLayers||[]).flatMap(y=>y.rules)])]:e.personalRules||[]).filter(b=>b.module==="inventory"&&b.actions.includes("borrow")),p=or(t.building),h=Nr(t.specialty);if(f.length&&p.length&&h.length&&p.length*h.length>1){let b=p.flatMap(y=>h.map(x=>wp(e,{...t,building:y,specialty:x},!0)));return b.find(y=>!y.allowed)||b[0]}f.some(b=>ls(b,t)||Ip(b,t))||(t={...t,action:"create"})}if(e.effectiveAuthorization)return dR(e,t,a);let r=e.personalRules||[],n=r.filter(u=>ls(u,t)),s=or(t.building),l=Nr(t.specialty);if(o.scoped&&r.some(u=>u.module===t.module&&u.actions.includes(t.action)&&(u.buildings!==null&&!s.length||u.specialties!==null&&!l.length)))return{allowed:!1,source:"none"};let i=o.scoped&&s.length&&l.length?s.flatMap(u=>l.map(d=>({...t,building:u,specialty:d}))):[t];return i.some(u=>r.some(d=>d.effect==="deny"&&ls(d,u)))?{allowed:!1,source:"deny"}:i.every(u=>Vl(e,u)||r.some(d=>d.effect==="allow"&&ls(d,u)))?{allowed:!0,source:n.some(u=>u.effect==="allow")||!Vl(e,t)?"allow":"role"}:{allowed:!1,source:"none"}}function dR(e,t,a=!1){let o=e.effectiveAuthorization,r=ar(t.module);if(!a&&!Ap(o,e.role==="admin"))return{allowed:!1,source:"none"};if(e.role==="admin")return{allowed:!0,source:"role"};let n=or(t.building),s=Nr(t.specialty),l=o.baseline.grantSnapshots||[],u=(r.scoped&&n.length&&s.length?n.flatMap(d=>s.map(f=>({...t,building:d,specialty:f}))):[t]).map(d=>{let f=tS(o.overrides,d,e,o.baseline);if(f)return f;let p=[aS(o.baseline,e,d),...l.map(h=>{let b={...e,purchaseBuilding:h.scope.building,buildings:h.scope.buildings,specialties:h.scope.specialties};for(let y of[...h.overrideLayers||[]].reverse().concat([h.overrides])){let x=tS(y,d,b,h.baseline);if(x)return x}return aS(h.baseline,b,d)})];return p.find(h=>h.allowed)||p.find(h=>h.source==="deny")||{allowed:!1,source:"none"}});return u.some(d=>!d.allowed)?{allowed:!1,source:u.some(d=>d.source==="deny")?"deny":"none"}:{allowed:!0,source:u.some(d=>d.source==="allow")?"allow":"role"}}function eS(e,t){return!!e&&kc(e.rules)&&bc(e.pages)&&(e.nativeRole===null||Zx.includes(e.nativeRole))&&(t||e.nativeRole!=="admin")}function Sp(e){return!!e&&kc(e.rules)&&bc(e.allowPages)&&bc(e.denyPages)}function Ap(e,t=!1){if(!e||!["follow","independent"].includes(e.mode)||!eS(e.baseline,t)||!Sp(e.overrides))return!1;let a=e.baseline.grantSnapshots;return a===void 0||Array.isArray(a)&&a.length<=8&&a.every(o=>!!o&&eS(o.baseline,t)&&!("grantSnapshots"in o.baseline)&&Sp(o.overrides)&&(o.overrideLayers===void 0||Array.isArray(o.overrideLayers)&&o.overrideLayers.length<=8&&o.overrideLayers.every(Sp))&&!!o.scope&&Xx(o.baseline.nativeRole||"guest",o.scope.building,o.scope.buildings)&&(o.scope.specialties===void 0||Lp(o.scope.specialties,Fl))&&(!["professional_admin","professional_engineer"].includes(o.baseline.nativeRole||"")||!!o.scope.specialties?.length))}function rS(e,t,a){let o=ar(a.module);return a.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(a.module)?e.nativeRole!==null&&Vl({...t,role:e.nativeRole},a):!o.scoped||a.module==="exhaust_valves"?!0:e.nativeRole===null?!1:nS(e,t,a)}function nS(e,t,a){if(e.nativeRole===null||!ar(a.module).scoped)return!0;let o=t.buildings||(t.purchaseBuilding?[t.purchaseBuilding]:[]),r=or(a.building),n=Nr(a.specialty);return(!vp(e.nativeRole)||r.length>0&&r.every(s=>o.includes(s)))&&(!["professional_admin","professional_engineer"].includes(e.nativeRole)||n.length>0&&n.every(s=>t.specialties?.includes(s)))}function tS(e,t,a,o){let r=ar(t.module).page,n=e.rules.filter(s=>ls(s,t));if(e.denyPages.includes(r)||e.rules.some(s=>Ip(s,t)))return{allowed:!1,source:"deny"};if(n.some(s=>s.effect==="allow"))return{allowed:!0,source:"allow"};if(t.action==="read"&&e.allowPages.includes(r)&&rS(o,a,t))return{allowed:!0,source:"allow"}}function aS(e,t,a){let o=e.rules.filter(n=>ls(n,a));if(e.rules.some(n=>Ip(n,a)))return{allowed:!1,source:"deny"};if(o.some(n=>n.effect==="allow")&&nS(e,t,a))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(a.module)){let n=e.nativeRole!==null&&Vl({...t,role:e.nativeRole},a);return{allowed:n,source:n?"role":"none"}}let r=a.action==="read"?e.pages.includes(ar(a.module).page)&&rS(e,t,a):e.nativeRole!==null&&Vl({...t,role:e.nativeRole,personalRules:[],effectiveAuthorization:void 0},a);return{allowed:r,source:r?"role":"none"}}function sS(e,t){return fR(cR(e),t)}function fR(e,t){return ar(t.module)?ar(t.module).scoped?rs.some(a=>Fl.some(o=>e({...t,building:a,specialty:o}).allowed)):e(t).allowed:!1}function Wa(e,t,a){return!e.effectiveAuthorization||e.stocktakeReadOnly&&t!=="read"&&t!=="export"?!1:a?oS(e,{module:"stocktake",action:t,building:a.building,specialty:a.specialty}).allowed:sS(e,{module:"stocktake",action:t})}function ko(e,t,a){return Wa(e,t)&&a.every(o=>Wa(e,t,o.inventory))}function xc(e,t){if(!t?.latestBulk)return!1;let a=t.latestBulk.recordIds;if(!a)return ko(e,"delete",t.lines);if(a.length!==t.latestBulk.count||new Set(a).size!==a.length)return!1;let o=a.map(r=>t.lines.find(n=>n.inventory.recordId===r));return o.every(r=>!!r)&&ko(e,"delete",o)}var U=R(Y(),1);var Lc=R(Y());var lS=e=>e.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),mR=e=>e.replace(/^([A-Z])|[\s-_]+(\w)/g,(t,a,o)=>o?o.toUpperCase():a.toLowerCase()),Tp=e=>{let t=mR(e);return t.charAt(0).toUpperCase()+t.slice(1)},Sc=(...e)=>e.filter((t,a,o)=>!!t&&t.trim()!==""&&o.indexOf(t)===a).join(" ").trim(),iS=e=>{for(let t in e)if(t.startsWith("aria-")||t==="role"||t==="title")return!0};var jl=R(Y());var uS={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"};var cS=(0,jl.forwardRef)(({color:e="currentColor",size:t=24,strokeWidth:a=2,absoluteStrokeWidth:o,className:r="",children:n,iconNode:s,...l},i)=>(0,jl.createElement)("svg",{ref:i,...uS,width:t,height:t,stroke:e,strokeWidth:o?Number(a)*24/Number(t):a,className:Sc("lucide",r),...!n&&!iS(l)&&{"aria-hidden":"true"},...l},[...s.map(([u,d])=>(0,jl.createElement)(u,d)),...Array.isArray(n)?n:[n]]));var Le=(e,t)=>{let a=(0,Lc.forwardRef)(({className:o,...r},n)=>(0,Lc.createElement)(cS,{ref:n,iconNode:t,className:Sc(`lucide-${lS(Tp(e))}`,`lucide-${e}`,o),...r}));return a.displayName=Tp(e),a};var pR=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],Xl=Le("arrow-left",pR);var hR=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],Ql=Le("camera",hR);var gR=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Ur=Le("chevron-left",gR);var yR=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],zr=Le("chevron-right",yR);var vR=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],rr=Le("clipboard-check",vR);var bR=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],Wl=Le("download",bR);var kR=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],Yl=Le("image-off",kR);var xR=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],Kl=Le("images",xR);var SR=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],Zl=Le("list-restart",SR);var LR=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],Qt=Le("loader-circle",LR);var CR=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],Jl=Le("refresh-cw",CR);var IR=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],$l=Le("rotate-cw",IR);var wR=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],ei=Le("search",wR);var AR=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],Hr=Le("x",AR);var Fr=R(Y(),1);var Gr=R(ee(),1),Rp=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",e),...t}));Rp.displayName="Card";var Ep=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("flex flex-col space-y-1.5 p-6",e),...t}));Ep.displayName="CardHeader";var TR=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("text-2xl font-semibold leading-none tracking-tight",e),...t}));TR.displayName="CardTitle";var RR=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("text-sm text-muted-foreground",e),...t}));RR.displayName="CardDescription";var ER=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("p-6 pt-0",e),...t}));ER.displayName="CardContent";var OR=Fr.forwardRef(({className:e,...t},a)=>(0,Gr.jsx)("div",{ref:a,className:rt("flex items-center p-6 pt-0",e),...t}));OR.displayName="CardFooter";var dS=R(ee(),1),DR=rc("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function Vr({className:e,variant:t,color:a,asChild:o=!1,...r}){return(0,dS.jsx)(o?oc:"span",{"data-slot":"badge",className:rt(DR({variant:t,color:a}),e),...r})}var nr=R(ee(),1);function fS({title:e,updatedAt:t,actions:a}){return(0,nr.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,nr.jsxs)("div",{className:"flex items-center gap-3",children:[(0,nr.jsx)(rr,{"aria-hidden":"true",className:"size-7"}),(0,nr.jsxs)("div",{children:[(0,nr.jsx)("h1",{className:"text-xl font-semibold",children:e}),(0,nr.jsxs)("p",{className:"text-xs text-blue-100",children:["\u6570\u636E\u66F4\u65B0\u65F6\u95F4\uFF1A",t]})]})]}),a]})}var is="/api/inventory-management/stocktake";function Op(e,t,a){let o=new URLSearchParams({...e,id:t,variant:a});return`${is}/photo?${o}`}async function mS(e,t,a,o,r){let n=new FormData;for(let[l,i]of Object.entries({...e,source:a,clientMutationId:o}))n.append(l,i);n.append("file",t);let{data:s}=await Ma({url:`${is}/photo`,method:"POST",data:n,timeout:9e4,signal:r});if(typeof s?.id!="string"||!s.id||s.source!==a||typeof s.uploadedAt!="string"||!Number.isFinite(Date.parse(s.uploadedAt))||typeof s.uploadedBy!="string"||!s.uploadedBy)throw new Error("\u672A\u53D6\u5F97\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5");return s}async function ti(e,t){return(await Ma({url:`${is}/${e}`,method:"GET",params:t,timeout:2e4})).data}async function us(e,t,a=2e4){return(await Ma({url:`${is}/${e}`,method:"POST",data:t,timeout:a})).data}async function pS(e){let t=await Ma({url:`${is}/people`,method:"GET",params:{query:e,limit:30},timeout:6e4});if(!Array.isArray(t.data))throw new Error("\u76D8\u70B9\u4EBA\u5458\u641C\u7D22\u8FD4\u56DE\u683C\u5F0F\u65E0\u6548");return t.data}var Dp=e=>ti("overview",{month:e});async function hS(e,t,a,o,r=!1){let{data:n}=await Ma.get(`${is}/pending-quantities`,{params:{month:e,building:t,scope:a,...r&&{refresh:"1"}},signal:o,timeout:3e4});if(!Array.isArray(n?.rows)||!Number.isSafeInteger(n.unavailable))throw new Error("\u53F0\u8D26\u6570\u636E\u6682\u672A\u8BFB\u5230");return n}var gS=(e,t,a)=>ti("export",{month:e,building:t,scope:a});async function ai(e,t,a="sample"){let o=await ti("sheet",{month:e,building:t,scope:a});if(o===""||o===null)return null;if(!o||typeof o!="object"||!Array.isArray(o.lines))throw new Error("\u76D8\u70B9\u6E05\u5355\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");if(o.month!==e||o.building!==t||(o.scope??"sample")!==a)throw new Error("\u8FD4\u56DE\u7684\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u3001\u697C\u680B\u6216\u76D8\u70B9\u7C7B\u578B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u91CD\u8BD5");return o.scope?o:{...o,scope:a}}var yS=e=>us("generate",e),vS=e=>ti("bulk-status",{id:e.id,month:e.month,building:e.building});async function Pp(e,t){let a=Date.now()+12e4;for(;;){if(t?.(e),e.status==="error")throw new Error(e.error||"\u6279\u91CF\u786E\u8BA4\u5931\u8D25\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u8BD5");if(e.status==="success"){let o=await ai(e.month,e.building,"review");if(!o)throw new Error("\u6279\u91CF\u786E\u8BA4\u7ED3\u679C\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u65B0\u67E5\u8BE2");return o}if(!["queued","running"].includes(e.status))throw new Error("\u6279\u91CF\u786E\u8BA4\u4EFB\u52A1\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38");if(Date.now()>=a)throw new Error("\u4EFB\u52A1\u4ECD\u5728\u540E\u53F0\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u67E5\u8BE2\u539F\u4EFB\u52A1\u7ED3\u679C");await new Promise(o=>setTimeout(o,2e3));try{e=await vS(e)}catch{throw new Error("\u4EFB\u52A1\u7ED3\u679C\u67E5\u8BE2\u5931\u8D25\uFF0C\u539F\u4EFB\u52A1\u7EE7\u7EED\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u65B0\u67E5\u8BE2")}}}async function bS(e,t){let a;try{a=await us("bulk-confirm",e)}catch(o){try{a=await vS({...e,id:e.clientMutationId})}catch{throw o}}return"lines"in a&&Array.isArray(a.lines)?a:Pp(a,t)}var kS=e=>us("bulk-undo",e),xS=(e,t,a)=>ti("sync-status",{month:e,building:t,scope:a}),SS=e=>us("retry-sync",e);async function LS(e,t){try{return await us(e,t,35e3)}catch(a){let o=a;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(o?.code||"")&&o?.name!=="TimeoutError"&&![502,503,504].includes(o?.response?.status||0))throw a;let r=await ai(t.month,t.building,t.scope).catch(()=>null),n=r?.lines.find(s=>s.inventory.recordId===t.recordId);if(r&&n?.version===t.expectedVersion+1&&n.sync?.clientMutationId===t.clientMutationId&&n.sync.version===n.version)return{line:n,sheetVersion:r.version};throw a}}var CS=e=>us("complete",e);function AS(e){return JSON.stringify([e.accountId||e.principalFingerprint||"",e.impersonation?.actorAccountId||"",e.authorizationVersion??null,e.role,e.purchaseBuilding,e.buildings||[],e.specialties||[],e.effectiveAuthorization||null,e.personalRules||[]])}var PR="inventory-stocktake-drafts:v1:";function MR(e){let t=2166136261;for(let a=0;a<e.length;a++)t=Math.imul(t^e.charCodeAt(a),16777619);return(t>>>0).toString(16)}function xo(e){return!!(e&&typeof e=="object"&&!Array.isArray(e))}function Mp(e){return!xo(e)||typeof e.quantity!="string"||e.quantity.length>100||typeof e.note!="string"||e.note.length>1e3||typeof e.dirty!="boolean"||e.baseVersion!==void 0&&(!Number.isSafeInteger(e.baseVersion)||e.baseVersion<0)||e.quantityUnit!==void 0&&typeof e.quantityUnit!="string"||e.person!==null&&(!xo(e.person)||typeof e.person.recordId!="string"||typeof e.person.openId!="string"||typeof e.person.name!="string")?!1:e.retry===null||xo(e.retry)&&typeof e.retry.signature=="string"&&xo(e.retry.request)&&typeof e.retry.request.clientMutationId=="string"&&!!e.retry.request.clientMutationId}function IS(e,t){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(e))return!1;if(!t.retry)return!0;try{let[a,o]=JSON.parse(t.retry.signature),{clientMutationId:r,...n}=t.retry.request;return["draft","confirm","refresh-line"].includes(a)&&JSON.stringify(o)===JSON.stringify(n)&&e===`${n.scope||"sample"}:${n.month}:${n.building}:${n.recordId}`}catch{return!1}}function wS(e,t){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(e)||!xo(t))return!1;if(t.retry!==null){if(!xo(t.retry)||!xo(t.retry.request)||typeof t.retry.signature!="string")return!1;let{clientMutationId:a,...o}=t.retry.request;if(typeof a!="string"||!a||!Number.isSafeInteger(o.expectedVersion)||!Array.isArray(o.lines)||!o.lines.length||o.scope!=="review"||e!==`bulk:review:${o.month}:${o.building}`||JSON.stringify(o)!==t.retry.signature)return!1}return t.accepted!==null&&(!xo(t.accepted)||typeof t.accepted.id!="string"||!t.accepted.id||e!==`bulk:review:${t.accepted.month}:${t.accepted.building}`||!["queued","running","success","error"].includes(t.accepted.status))?!1:!!(t.retry||t.accepted)}var ct=class extends Map{constructor(a,o){super();Za(this,"errors",new Map);Za(this,"blocked",new Map);Za(this,"tasks",new Map);Za(this,"owner");Za(this,"permission");Za(this,"prefix");Za(this,"storage");Za(this,"hasIdentity");this.hasIdentity=!!(a.accountId||a.principalFingerprint),this.owner=JSON.stringify([a.accountId||a.principalFingerprint||"",a.impersonation?.actorAccountId||""]),this.permission=JSON.stringify([a.authorizationVersion??null,a.role,a.purchaseBuilding,a.buildings||[],a.specialties||[],a.effectiveAuthorization||null,a.personalRules||[]]);let r=PR+encodeURIComponent(this.owner)+":";this.prefix=r+MR(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!a.accountId&&!a.principalFingerprint))try{for(let n=0;n<this.storage.length;n++){let s=this.storage.key(n);if(s?.startsWith(r))try{let l=JSON.parse(this.storage.getItem(s)||"null");if(!xo(l)||l.version!==1||l.owner!==this.owner||typeof l.key!="string")throw new Error("invalid");if(l.permission!==this.permission){this.blocked.set(l.key,[...this.blocked.get(l.key)||[],s]);continue}if(s!==this.prefix+encodeURIComponent(l.key))throw new Error("invalid");if(l.key.startsWith("bulk:")&&wS(l.key,l.value))this.tasks.set(l.key,l.value);else if(Mp(l.value)&&IS(l.key,l.value))super.set(l.key,l.value);else throw new Error("invalid")}catch{this.errors.set("*","\u76D8\u70B9\u6062\u590D\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\u540E\u7EE7\u7EED")}}}catch{this.errors.set("*","\u672C\u6D4F\u89C8\u5668\u6682\u4E0D\u80FD\u8BFB\u53D6\u76D8\u70B9\u8349\u7A3F\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u540E\u91CD\u8BD5")}}issue(a){return this.errors.get("*")||this.errors.get(a)||(this.blocked.has(a)?"\u8BE5\u6761\u76D8\u70B9\u6709\u6743\u9650\u53D8\u66F4\u524D\u7684\u672A\u5B8C\u6210\u8BF7\u6C42\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559":"")}recoveryBlocked(a){return this.errors.has("*")||this.blocked.has(a)}write(a,o){if(!this.recoveryBlocked(a))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let r=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:a,value:o});if(r.length>2e6)throw new Error("too large");let n=this.prefix+encodeURIComponent(a);if(this.storage.setItem(n,r),this.storage.getItem(n)!==r)throw new Error("readback");this.errors.delete(a)}catch{this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u672A\u80FD\u5B89\u5168\u4FDD\u5B58\u5230\u6D4F\u89C8\u5668\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u5E76\u91CD\u8BD5\uFF1B\u672C\u6B21\u4E0D\u4F1A\u63D0\u4EA4")}}set(a,o){return!Mp(o)||!IS(a,o)?(this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u683C\u5F0F\u65E0\u6548\uFF0C\u672A\u63D0\u4EA4"),this):(this.write(a,o),super.set(a,o),this)}delete(a){if(this.recoveryBlocked(a))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(a);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(a)}catch{return this.errors.set(a,"\u672C\u5730\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),!1}return super.delete(a)}canDiscardObsoleteDraft(a){let o=this.blocked.get(a);if(!o?.length||!this.storage||this.errors.has("*")||a.startsWith("bulk:"))return!1;try{return o.every(r=>{let n=JSON.parse(this.storage.getItem(r)||"null");return n?.owner===this.owner&&n.key===a&&Mp(n.value)&&n.value.retry===null})}catch{return!1}}discardObsoleteDraft(a){if(!this.canDiscardObsoleteDraft(a))return!1;try{for(let o of this.blocked.get(a)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(a),this.errors.delete(a),!0}catch{return!1}}clearConfirmed(a){try{for(let o of this.blocked.get(a)||[])this.storage?.removeItem(o);this.blocked.delete(a)}catch{this.errors.set(a,"\u5DF2\u786E\u8BA4\u7ED3\u679C\u7684\u65E7\u6062\u590D\u8BB0\u5F55\u6E05\u7406\u5931\u8D25\uFF0C\u8BF7\u5237\u65B0\u6838\u5BF9");return}this.delete(a)}saveTask(a,o){if(!wS(a,o)){this.errors.set(a,"\u539F\u6279\u91CF\u76D8\u70B9\u8BF7\u6C42\u683C\u5F0F\u65E0\u6CD5\u6838\u9A8C\uFF0C\u5DF2\u4FDD\u7559\u539F\u8BB0\u5F55");return}this.write(a,o),this.tasks.set(a,o)}readTask(a){return this.issue(a)?null:this.tasks.get(a)||null}deleteTask(a){this.delete(a),this.tasks.delete(a)}assertSaved(a){let o=this.issue(a);if(o)throw new Error(o);if(!this.storage)throw new Error("\u76D8\u70B9\u8BF7\u6C42\u65E0\u6CD5\u5B89\u5168\u4FDD\u5B58\uFF0C\u672C\u6B21\u672A\u63D0\u4EA4")}};function TS(e,t,a,o){return a||{signature:JSON.stringify([e,t]),request:{...t,clientMutationId:o()}}}function RS(e,t,a,o){if(a.status==="confirmed"){e instanceof ct?e.clearConfirmed(t):e.delete(t);return}let r=xi(a,o);r?e.set(t,{...o,baseVersion:a.version,quantityUnit:a.inventory.unit,dirty:r,retry:null}):e.delete(t)}function ES(e,t,a){return!a||e.get(t)?.retry||e instanceof ct&&e.recoveryBlocked(t)?!1:(e.delete(t),!e.has(t)&&!(e instanceof ct&&e.issue(t)))}var st=R(Y(),1);function BR(e){return e?.status==="error"&&e.error==="\u5386\u53F2\u56DE\u6267\u5F85\u6838\u5BF9\uFF0C\u672A\u52A0\u5165\u706F\u5854\u540C\u6B65\u961F\u5217"}function OS(e){return BR(e.sync)?"historical":e.sync?.version===e.version?e.sync.status:"pending"}var ca=R(Y(),1);var _a=R(ee(),1);function Cc({value:e,onChange:t,search:a,disabled:o,label:r}){let[n,s]=(0,ca.useState)(""),[l,i]=(0,ca.useState)([]),[u,d]=(0,ca.useState)("idle"),[f,p]=(0,ca.useState)(!1),[h,b]=(0,ca.useState)(0),y=(0,ca.useRef)(0),x=(0,ca.useId)();return(0,ca.useEffect)(()=>{e&&(s(""),p(!1))},[e]),(0,ca.useEffect)(()=>{let c=++y.current;if(!f||e||!n.trim()){d("idle");return}d("loading"),i([]);let m=window.setTimeout(()=>{a(n.trim()).then(g=>{y.current===c&&(i(g),d("ready"))}).catch(()=>{y.current===c&&d("error")})},180);return()=>{window.clearTimeout(m),y.current===c&&y.current++}},[n,f,e,a,h]),(0,_a.jsxs)("div",{className:"stocktake-person",onBlur:c=>{c.currentTarget.contains(c.relatedTarget)||p(!1)},children:[(0,_a.jsx)(Da,{"aria-label":r,role:"combobox","aria-expanded":f&&!e&&!!n.trim(),"aria-controls":x,"aria-autocomplete":"list",value:e?.name??n,disabled:o,placeholder:"\u59D3\u540D / \u5DE5\u53F7",autoComplete:"off",onFocus:()=>p(!0),onKeyDown:c=>{c.key==="Escape"&&p(!1)},onChange:c=>{y.current++,s(c.target.value),p(!0),t(null)}}),f&&!e&&n.trim()&&(0,_a.jsxs)("div",{id:x,className:"stocktake-person-results",role:"listbox","aria-label":"\u5728\u804C\u5458\u5DE5",children:[u==="loading"&&(0,_a.jsx)("p",{role:"status",children:"\u67E5\u627E\u4E2D\u2026"}),u==="error"&&(0,_a.jsx)("button",{type:"button",onClick:()=>b(c=>c+1),children:"\u641C\u7D22\u5931\u8D25\uFF0C\u91CD\u8BD5"}),u==="ready"&&(l.length?l.map(c=>(0,_a.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{y.current++,t(c),s(""),p(!1)},children:[(0,_a.jsx)("span",{children:c.name}),(0,_a.jsx)("small",{children:[c.employeeNo,c.building,c.position].filter(Boolean).join(" \xB7 ")})]},`${c.recordId}:${c.openId}`)):(0,_a.jsx)("p",{children:"\u65E0\u5339\u914D\u5728\u804C\u5458\u5DE5"}))]})]})}var Kt=R(Y(),1);var Yr=R(Y(),1),Y0=R(Ts(),1);var Re=R(Y(),1);var eB=!!(typeof window<"u"&&window.document&&window.document.createElement);function Ya(e,t,{checkForDefaultPrevented:a=!0}={}){return function(r){if(e?.(r),a===!1||!r.defaultPrevented)return t?.(r)}}var Ia=R(Y(),1),Bp=R(ee(),1);function DS(e,t){let a=Ia.createContext(t),o=n=>{let{children:s,...l}=n,i=Ia.useMemo(()=>l,Object.values(l));return(0,Bp.jsx)(a.Provider,{value:i,children:s})};o.displayName=e+"Provider";function r(n){let s=Ia.useContext(a);if(s)return s;if(t!==void 0)return t;throw new Error(`\`${n}\` must be used within \`${e}\``)}return[o,r]}function PS(e,t=[]){let a=[];function o(n,s){let l=Ia.createContext(s),i=a.length;a=[...a,s];let u=f=>{let{scope:p,children:h,...b}=f,y=p?.[e]?.[i]||l,x=Ia.useMemo(()=>b,Object.values(b));return(0,Bp.jsx)(y.Provider,{value:x,children:h})};u.displayName=n+"Provider";function d(f,p){let h=p?.[e]?.[i]||l,b=Ia.useContext(h);if(b)return b;if(s!==void 0)return s;throw new Error(`\`${f}\` must be used within \`${n}\``)}return[u,d]}let r=()=>{let n=a.map(s=>Ia.createContext(s));return function(l){let i=l?.[e]||n;return Ia.useMemo(()=>({[`__scope${e}`]:{...l,[e]:i}}),[l,i])}};return r.scopeName=e,[o,_R(r,...t)]}function _R(...e){let t=e[0];if(e.length===1)return t;let a=()=>{let o=e.map(r=>({useScope:r(),scopeName:r.scopeName}));return function(n){let s=o.reduce((l,{useScope:i,scopeName:u})=>{let f=i(n)[`__scope${u}`];return{...l,...f}},{});return Ia.useMemo(()=>({[`__scope${t.scopeName}`]:s}),[s])}};return a.scopeName=t.scopeName,a}var _p=R(Y(),1);var MS=R(Y(),1),So=globalThis?.document?MS.useLayoutEffect:()=>{};var qR=_p[" useId ".trim().toString()]||(()=>{}),NR=0;function Ic(e){let[t,a]=_p.useState(qR());return So(()=>{e||a(o=>o??String(NR++))},[e]),e||(t?`radix-${t}`:"")}var wa=R(Y(),1);var wc=R(Y(),1);var UR=wa[" useInsertionEffect ".trim().toString()]||So;function BS({prop:e,defaultProp:t,onChange:a=()=>{},caller:o}){let[r,n,s]=zR({defaultProp:t,onChange:a}),l=e!==void 0,i=l?e:r;{let d=wa.useRef(e!==void 0);wa.useEffect(()=>{let f=d.current;f!==l&&console.warn(`${o} is changing from ${f?"controlled":"uncontrolled"} to ${l?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),d.current=l},[l,o])}let u=wa.useCallback(d=>{if(l){let f=HR(d)?d(e):d;f!==e&&s.current?.(f)}else n(d)},[l,e,n,s]);return[i,u]}function zR({defaultProp:e,onChange:t}){let[a,o]=wa.useState(e),r=wa.useRef(a),n=wa.useRef(t);return UR(()=>{n.current=t},[t]),wa.useEffect(()=>{r.current!==a&&(n.current?.(a),r.current=a)},[a,r]),[a,o,n]}function HR(e){return typeof e=="function"}var lB=Symbol("RADIX:SYNC_STATE");var He=R(Y(),1);var qS=R(Y(),1),NS=R(Ts(),1);var dt=R(Y(),1);var Ac=R(ee(),1);function _S(e){let t=FR(e),a=dt.forwardRef((o,r)=>{let{children:n,...s}=o,l=dt.Children.toArray(n),i=l.find(VR);if(i){let u=i.props.children,d=l.map(f=>f===i?dt.Children.count(u)>1?dt.Children.only(null):dt.isValidElement(u)?u.props.children:null:f);return(0,Ac.jsx)(t,{...s,ref:r,children:dt.isValidElement(u)?dt.cloneElement(u,void 0,d):null})}return(0,Ac.jsx)(t,{...s,ref:r,children:n})});return a.displayName=`${e}.Slot`,a}function FR(e){let t=dt.forwardRef((a,o)=>{let{children:r,...n}=a;if(dt.isValidElement(r)){let s=XR(r),l=jR(n,r.props);return r.type!==dt.Fragment&&(l.ref=o?Pr(o,s):s),dt.cloneElement(r,l)}return dt.Children.count(r)>1?dt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var GR=Symbol("radix.slottable");function VR(e){return dt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===GR}function jR(e,t){let a={...t};for(let o in t){let r=e[o],n=t[o];/^on[A-Z]/.test(o)?r&&n?a[o]=(...l)=>{let i=n(...l);return r(...l),i}:r&&(a[o]=r):o==="style"?a[o]={...r,...n}:o==="className"&&(a[o]=[r,n].filter(Boolean).join(" "))}return{...e,...a}}function XR(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var US=R(ee(),1),QR=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],da=QR.reduce((e,t)=>{let a=_S(`Primitive.${t}`),o=qS.forwardRef((r,n)=>{let{asChild:s,...l}=r,i=s?a:t;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,US.jsx)(i,{...l,ref:n})});return o.displayName=`Primitive.${t}`,{...e,[t]:o}},{});function zS(e,t){e&&NS.flushSync(()=>e.dispatchEvent(t))}var cs=R(Y(),1);function sr(e){let t=cs.useRef(e);return cs.useEffect(()=>{t.current=e}),cs.useMemo(()=>(...a)=>t.current?.(...a),[])}var HS=R(Y(),1);function FS(e,t=globalThis?.document){let a=sr(e);HS.useEffect(()=>{let o=r=>{r.key==="Escape"&&a(r)};return t.addEventListener("keydown",o,{capture:!0}),()=>t.removeEventListener("keydown",o,{capture:!0})},[a,t])}var Np=R(ee(),1),WR="DismissableLayer",qp="dismissableLayer.update",YR="dismissableLayer.pointerDownOutside",KR="dismissableLayer.focusOutside",GS,jS=He.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Up=He.forwardRef((e,t)=>{let{disableOutsidePointerEvents:a=!1,onEscapeKeyDown:o,onPointerDownOutside:r,onFocusOutside:n,onInteractOutside:s,onDismiss:l,...i}=e,u=He.useContext(jS),[d,f]=He.useState(null),p=d?.ownerDocument??globalThis?.document,[,h]=He.useState({}),b=Oa(t,S=>f(S)),y=Array.from(u.layers),[x]=[...u.layersWithOutsidePointerEventsDisabled].slice(-1),c=y.indexOf(x),m=d?y.indexOf(d):-1,g=u.layersWithOutsidePointerEventsDisabled.size>0,k=m>=c,C=$R(S=>{let I=S.target,O=[...u.branches].some(P=>P.contains(I));!k||O||(r?.(S),s?.(S),S.defaultPrevented||l?.())},p),w=e1(S=>{let I=S.target;[...u.branches].some(P=>P.contains(I))||(n?.(S),s?.(S),S.defaultPrevented||l?.())},p);return FS(S=>{m===u.layers.size-1&&(o?.(S),!S.defaultPrevented&&l&&(S.preventDefault(),l()))},p),He.useEffect(()=>{if(d)return a&&(u.layersWithOutsidePointerEventsDisabled.size===0&&(GS=p.body.style.pointerEvents,p.body.style.pointerEvents="none"),u.layersWithOutsidePointerEventsDisabled.add(d)),u.layers.add(d),VS(),()=>{a&&u.layersWithOutsidePointerEventsDisabled.size===1&&(p.body.style.pointerEvents=GS)}},[d,p,a,u]),He.useEffect(()=>()=>{d&&(u.layers.delete(d),u.layersWithOutsidePointerEventsDisabled.delete(d),VS())},[d,u]),He.useEffect(()=>{let S=()=>h({});return document.addEventListener(qp,S),()=>document.removeEventListener(qp,S)},[]),(0,Np.jsx)(da.div,{...i,ref:b,style:{pointerEvents:g?k?"auto":"none":void 0,...e.style},onFocusCapture:Ya(e.onFocusCapture,w.onFocusCapture),onBlurCapture:Ya(e.onBlurCapture,w.onBlurCapture),onPointerDownCapture:Ya(e.onPointerDownCapture,C.onPointerDownCapture)})});Up.displayName=WR;var ZR="DismissableLayerBranch",JR=He.forwardRef((e,t)=>{let a=He.useContext(jS),o=He.useRef(null),r=Oa(t,o);return He.useEffect(()=>{let n=o.current;if(n)return a.branches.add(n),()=>{a.branches.delete(n)}},[a.branches]),(0,Np.jsx)(da.div,{...e,ref:r})});JR.displayName=ZR;function $R(e,t=globalThis?.document){let a=sr(e),o=He.useRef(!1),r=He.useRef(()=>{});return He.useEffect(()=>{let n=l=>{if(l.target&&!o.current){let u=function(){XS(YR,a,d,{discrete:!0})};var i=u;let d={originalEvent:l};l.pointerType==="touch"?(t.removeEventListener("click",r.current),r.current=u,t.addEventListener("click",r.current,{once:!0})):u()}else t.removeEventListener("click",r.current);o.current=!1},s=window.setTimeout(()=>{t.addEventListener("pointerdown",n)},0);return()=>{window.clearTimeout(s),t.removeEventListener("pointerdown",n),t.removeEventListener("click",r.current)}},[t,a]),{onPointerDownCapture:()=>o.current=!0}}function e1(e,t=globalThis?.document){let a=sr(e),o=He.useRef(!1);return He.useEffect(()=>{let r=n=>{n.target&&!o.current&&XS(KR,a,{originalEvent:n},{discrete:!1})};return t.addEventListener("focusin",r),()=>t.removeEventListener("focusin",r)},[t,a]),{onFocusCapture:()=>o.current=!0,onBlurCapture:()=>o.current=!1}}function VS(){let e=new CustomEvent(qp);document.dispatchEvent(e)}function XS(e,t,a,{discrete:o}){let r=a.originalEvent.target,n=new CustomEvent(e,{bubbles:!1,cancelable:!0,detail:a});t&&r.addEventListener(e,t,{once:!0}),o?zS(r,n):r.dispatchEvent(n)}var Aa=R(Y(),1);var ZS=R(ee(),1),zp="focusScope.autoFocusOnMount",Hp="focusScope.autoFocusOnUnmount",QS={bubbles:!1,cancelable:!0},t1="FocusScope",Fp=Aa.forwardRef((e,t)=>{let{loop:a=!1,trapped:o=!1,onMountAutoFocus:r,onUnmountAutoFocus:n,...s}=e,[l,i]=Aa.useState(null),u=sr(r),d=sr(n),f=Aa.useRef(null),p=Oa(t,y=>i(y)),h=Aa.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Aa.useEffect(()=>{if(o){let m=function(w){if(h.paused||!l)return;let S=w.target;l.contains(S)?f.current=S:lr(f.current,{select:!0})},g=function(w){if(h.paused||!l)return;let S=w.relatedTarget;S!==null&&(l.contains(S)||lr(f.current,{select:!0}))},k=function(w){if(document.activeElement===document.body)for(let I of w)I.removedNodes.length>0&&lr(l)};var y=m,x=g,c=k;document.addEventListener("focusin",m),document.addEventListener("focusout",g);let C=new MutationObserver(k);return l&&C.observe(l,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",m),document.removeEventListener("focusout",g),C.disconnect()}}},[o,l,h.paused]),Aa.useEffect(()=>{if(l){YS.add(h);let y=document.activeElement;if(!l.contains(y)){let c=new CustomEvent(zp,QS);l.addEventListener(zp,u),l.dispatchEvent(c),c.defaultPrevented||(a1(l1(JS(l)),{select:!0}),document.activeElement===y&&lr(l))}return()=>{l.removeEventListener(zp,u),setTimeout(()=>{let c=new CustomEvent(Hp,QS);l.addEventListener(Hp,d),l.dispatchEvent(c),c.defaultPrevented||lr(y??document.body,{select:!0}),l.removeEventListener(Hp,d),YS.remove(h)},0)}}},[l,u,d,h]);let b=Aa.useCallback(y=>{if(!a&&!o||h.paused)return;let x=y.key==="Tab"&&!y.altKey&&!y.ctrlKey&&!y.metaKey,c=document.activeElement;if(x&&c){let m=y.currentTarget,[g,k]=o1(m);g&&k?!y.shiftKey&&c===k?(y.preventDefault(),a&&lr(g,{select:!0})):y.shiftKey&&c===g&&(y.preventDefault(),a&&lr(k,{select:!0})):c===m&&y.preventDefault()}},[a,o,h.paused]);return(0,ZS.jsx)(da.div,{tabIndex:-1,...s,ref:p,onKeyDown:b})});Fp.displayName=t1;function a1(e,{select:t=!1}={}){let a=document.activeElement;for(let o of e)if(lr(o,{select:t}),document.activeElement!==a)return}function o1(e){let t=JS(e),a=WS(t,e),o=WS(t.reverse(),e);return[a,o]}function JS(e){let t=[],a=document.createTreeWalker(e,NodeFilter.SHOW_ELEMENT,{acceptNode:o=>{let r=o.tagName==="INPUT"&&o.type==="hidden";return o.disabled||o.hidden||r?NodeFilter.FILTER_SKIP:o.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;a.nextNode();)t.push(a.currentNode);return t}function WS(e,t){for(let a of e)if(!r1(a,{upTo:t}))return a}function r1(e,{upTo:t}){if(getComputedStyle(e).visibility==="hidden")return!0;for(;e;){if(t!==void 0&&e===t)return!1;if(getComputedStyle(e).display==="none")return!0;e=e.parentElement}return!1}function n1(e){return e instanceof HTMLInputElement&&"select"in e}function lr(e,{select:t=!1}={}){if(e&&e.focus){let a=document.activeElement;e.focus({preventScroll:!0}),e!==a&&n1(e)&&t&&e.select()}}var YS=s1();function s1(){let e=[];return{add(t){let a=e[0];t!==a&&a?.pause(),e=KS(e,t),e.unshift(t)},remove(t){e=KS(e,t),e[0]?.resume()}}}function KS(e,t){let a=[...e],o=a.indexOf(t);return o!==-1&&a.splice(o,1),a}function l1(e){return e.filter(t=>t.tagName!=="A")}var Tc=R(Y(),1),$S=R(Ts(),1);var e0=R(ee(),1),i1="Portal",Gp=Tc.forwardRef((e,t)=>{let{container:a,...o}=e,[r,n]=Tc.useState(!1);So(()=>n(!0),[]);let s=a||r&&globalThis?.document?.body;return s?$S.default.createPortal((0,e0.jsx)(da.div,{...o,ref:t}),s):null});Gp.displayName=i1;var Wt=R(Y(),1);var t0=R(Y(),1);function u1(e,t){return t0.useReducer((a,o)=>t[a][o]??a,e)}var oi=e=>{let{present:t,children:a}=e,o=c1(t),r=typeof a=="function"?a({present:o.isPresent}):Wt.Children.only(a),n=Oa(o.ref,d1(r));return typeof a=="function"||o.isPresent?Wt.cloneElement(r,{ref:n}):null};oi.displayName="Presence";function c1(e){let[t,a]=Wt.useState(),o=Wt.useRef(null),r=Wt.useRef(e),n=Wt.useRef("none"),s=e?"mounted":"unmounted",[l,i]=u1(s,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return Wt.useEffect(()=>{let u=Rc(o.current);n.current=l==="mounted"?u:"none"},[l]),So(()=>{let u=o.current,d=r.current;if(d!==e){let p=n.current,h=Rc(u);e?i("MOUNT"):h==="none"||u?.display==="none"?i("UNMOUNT"):i(d&&p!==h?"ANIMATION_OUT":"UNMOUNT"),r.current=e}},[e,i]),So(()=>{if(t){let u,d=t.ownerDocument.defaultView??window,f=h=>{let y=Rc(o.current).includes(CSS.escape(h.animationName));if(h.target===t&&y&&(i("ANIMATION_END"),!r.current)){let x=t.style.animationFillMode;t.style.animationFillMode="forwards",u=d.setTimeout(()=>{t.style.animationFillMode==="forwards"&&(t.style.animationFillMode=x)})}},p=h=>{h.target===t&&(n.current=Rc(o.current))};return t.addEventListener("animationstart",p),t.addEventListener("animationcancel",f),t.addEventListener("animationend",f),()=>{d.clearTimeout(u),t.removeEventListener("animationstart",p),t.removeEventListener("animationcancel",f),t.removeEventListener("animationend",f)}}else i("ANIMATION_END")},[t,i]),{isPresent:["mounted","unmountSuspended"].includes(l),ref:Wt.useCallback(u=>{o.current=u?getComputedStyle(u):null,a(u)},[])}}function Rc(e){return e?.animationName||"none"}function d1(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var o0=R(Y(),1),Vp=0;function r0(){o0.useEffect(()=>{let e=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",e[0]??a0()),document.body.insertAdjacentElement("beforeend",e[1]??a0()),Vp++,()=>{Vp===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(t=>t.remove()),Vp--}},[])}function a0(){let e=document.createElement("span");return e.setAttribute("data-radix-focus-guard",""),e.tabIndex=0,e.style.outline="none",e.style.opacity="0",e.style.position="fixed",e.style.pointerEvents="none",e}var Yt=function(){return Yt=Object.assign||function(t){for(var a,o=1,r=arguments.length;o<r;o++){a=arguments[o];for(var n in a)Object.prototype.hasOwnProperty.call(a,n)&&(t[n]=a[n])}return t},Yt.apply(this,arguments)};function Ec(e,t){var a={};for(var o in e)Object.prototype.hasOwnProperty.call(e,o)&&t.indexOf(o)<0&&(a[o]=e[o]);if(e!=null&&typeof Object.getOwnPropertySymbols=="function")for(var r=0,o=Object.getOwnPropertySymbols(e);r<o.length;r++)t.indexOf(o[r])<0&&Object.prototype.propertyIsEnumerable.call(e,o[r])&&(a[o[r]]=e[o[r]]);return a}function n0(e,t,a){if(a||arguments.length===2)for(var o=0,r=t.length,n;o<r;o++)(n||!(o in t))&&(n||(n=Array.prototype.slice.call(t,0,o)),n[o]=t[o]);return e.concat(n||Array.prototype.slice.call(t))}var Bc=R(Y());var Dt=R(Y());var jr="right-scroll-bar-position",Xr="width-before-scroll-bar",jp="with-scroll-bars-hidden",Xp="--removed-body-scroll-bar-size";function Oc(e,t){return typeof e=="function"?e(t):e&&(e.current=t),e}var s0=R(Y());function l0(e,t){var a=(0,s0.useState)(function(){return{value:e,callback:t,facade:{get current(){return a.value},set current(o){var r=a.value;r!==o&&(a.value=o,a.callback(o,r))}}}})[0];return a.callback=t,a.facade}var Dc=R(Y());var f1=typeof window<"u"?Dc.useLayoutEffect:Dc.useEffect,i0=new WeakMap;function Qp(e,t){var a=l0(t||null,function(o){return e.forEach(function(r){return Oc(r,o)})});return f1(function(){var o=i0.get(a);if(o){var r=new Set(o),n=new Set(e),s=a.current;r.forEach(function(l){n.has(l)||Oc(l,null)}),n.forEach(function(l){r.has(l)||Oc(l,s)})}i0.set(a,e)},[e]),a}function m1(e){return e}function p1(e,t){t===void 0&&(t=m1);var a=[],o=!1,r={read:function(){if(o)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return a.length?a[a.length-1]:e},useMedium:function(n){var s=t(n,o);return a.push(s),function(){a=a.filter(function(l){return l!==s})}},assignSyncMedium:function(n){for(o=!0;a.length;){var s=a;a=[],s.forEach(n)}a={push:function(l){return n(l)},filter:function(){return a}}},assignMedium:function(n){o=!0;var s=[];if(a.length){var l=a;a=[],l.forEach(n),s=a}var i=function(){var d=s;s=[],d.forEach(n)},u=function(){return Promise.resolve().then(i)};u(),a={push:function(d){s.push(d),u()},filter:function(d){return s=s.filter(d),a}}}};return r}function Wp(e){e===void 0&&(e={});var t=p1(null);return t.options=Yt({async:!0,ssr:!1},e),t}var u0=R(Y()),c0=function(e){var t=e.sideCar,a=Ec(e,["sideCar"]);if(!t)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var o=t.read();if(!o)throw new Error("Sidecar medium not found");return u0.createElement(o,Yt({},a))};c0.isSideCarExport=!0;function Yp(e,t){return e.useMedium(t),c0}var Pc=Wp();var Kp=function(){},ri=Dt.forwardRef(function(e,t){var a=Dt.useRef(null),o=Dt.useState({onScrollCapture:Kp,onWheelCapture:Kp,onTouchMoveCapture:Kp}),r=o[0],n=o[1],s=e.forwardProps,l=e.children,i=e.className,u=e.removeScrollBar,d=e.enabled,f=e.shards,p=e.sideCar,h=e.noRelative,b=e.noIsolation,y=e.inert,x=e.allowPinchZoom,c=e.as,m=c===void 0?"div":c,g=e.gapMode,k=Ec(e,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),C=p,w=Qp([a,t]),S=Yt(Yt({},k),r);return Dt.createElement(Dt.Fragment,null,d&&Dt.createElement(C,{sideCar:Pc,removeScrollBar:u,shards:f,noRelative:h,noIsolation:b,inert:y,setCallbacks:n,allowPinchZoom:!!x,lockRef:a,gapMode:g}),s?Dt.cloneElement(Dt.Children.only(l),Yt(Yt({},S),{ref:w})):Dt.createElement(m,Yt({},S,{className:i,ref:w}),l))});ri.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};ri.classNames={fullWidth:Xr,zeroRight:jr};var _e=R(Y());var fs=R(Y());var m0=R(Y());var d0;var f0=function(){if(d0)return d0;if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function h1(){if(!document)return null;var e=document.createElement("style");e.type="text/css";var t=f0();return t&&e.setAttribute("nonce",t),e}function g1(e,t){e.styleSheet?e.styleSheet.cssText=t:e.appendChild(document.createTextNode(t))}function y1(e){var t=document.head||document.getElementsByTagName("head")[0];t.appendChild(e)}var Zp=function(){var e=0,t=null;return{add:function(a){e==0&&(t=h1())&&(g1(t,a),y1(t)),e++},remove:function(){e--,!e&&t&&(t.parentNode&&t.parentNode.removeChild(t),t=null)}}};var Jp=function(){var e=Zp();return function(t,a){m0.useEffect(function(){return e.add(t),function(){e.remove()}},[t&&a])}};var ni=function(){var e=Jp(),t=function(a){var o=a.styles,r=a.dynamic;return e(o,r),null};return t};var v1={left:0,top:0,right:0,gap:0},$p=function(e){return parseInt(e||"",10)||0},b1=function(e){var t=window.getComputedStyle(document.body),a=t[e==="padding"?"paddingLeft":"marginLeft"],o=t[e==="padding"?"paddingTop":"marginTop"],r=t[e==="padding"?"paddingRight":"marginRight"];return[$p(a),$p(o),$p(r)]},eh=function(e){if(e===void 0&&(e="margin"),typeof window>"u")return v1;var t=b1(e),a=document.documentElement.clientWidth,o=window.innerWidth;return{left:t[0],top:t[1],right:t[2],gap:Math.max(0,o-a+t[2]-t[0])}};var k1=ni(),ds="data-scroll-locked",x1=function(e,t,a,o){var r=e.left,n=e.top,s=e.right,l=e.gap;return a===void 0&&(a="margin"),`
  .`.concat(jp,` {
   overflow: hidden `).concat(o,`;
   padding-right: `).concat(l,"px ").concat(o,`;
  }
  body[`).concat(ds,`] {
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
  
  .`).concat(jr,` {
    right: `).concat(l,"px ").concat(o,`;
  }
  
  .`).concat(Xr,` {
    margin-right: `).concat(l,"px ").concat(o,`;
  }
  
  .`).concat(jr," .").concat(jr,` {
    right: 0 `).concat(o,`;
  }
  
  .`).concat(Xr," .").concat(Xr,` {
    margin-right: 0 `).concat(o,`;
  }
  
  body[`).concat(ds,`] {
    `).concat(Xp,": ").concat(l,`px;
  }
`)},p0=function(){var e=parseInt(document.body.getAttribute(ds)||"0",10);return isFinite(e)?e:0},S1=function(){fs.useEffect(function(){return document.body.setAttribute(ds,(p0()+1).toString()),function(){var e=p0()-1;e<=0?document.body.removeAttribute(ds):document.body.setAttribute(ds,e.toString())}},[])},th=function(e){var t=e.noRelative,a=e.noImportant,o=e.gapMode,r=o===void 0?"margin":o;S1();var n=fs.useMemo(function(){return eh(r)},[r]);return fs.createElement(k1,{styles:x1(n,!t,r,a?"":"!important")})};var ah=!1;if(typeof window<"u")try{si=Object.defineProperty({},"passive",{get:function(){return ah=!0,!0}}),window.addEventListener("test",si,si),window.removeEventListener("test",si,si)}catch{ah=!1}var si,Qr=ah?{passive:!1}:!1;var L1=function(e){return e.tagName==="TEXTAREA"},h0=function(e,t){if(!(e instanceof Element))return!1;var a=window.getComputedStyle(e);return a[t]!=="hidden"&&!(a.overflowY===a.overflowX&&!L1(e)&&a[t]==="visible")},C1=function(e){return h0(e,"overflowY")},I1=function(e){return h0(e,"overflowX")},oh=function(e,t){var a=t.ownerDocument,o=t;do{typeof ShadowRoot<"u"&&o instanceof ShadowRoot&&(o=o.host);var r=g0(e,o);if(r){var n=y0(e,o),s=n[1],l=n[2];if(s>l)return!0}o=o.parentNode}while(o&&o!==a.body);return!1},w1=function(e){var t=e.scrollTop,a=e.scrollHeight,o=e.clientHeight;return[t,a,o]},A1=function(e){var t=e.scrollLeft,a=e.scrollWidth,o=e.clientWidth;return[t,a,o]},g0=function(e,t){return e==="v"?C1(t):I1(t)},y0=function(e,t){return e==="v"?w1(t):A1(t)},T1=function(e,t){return e==="h"&&t==="rtl"?-1:1},v0=function(e,t,a,o,r){var n=T1(e,window.getComputedStyle(t).direction),s=n*o,l=a.target,i=t.contains(l),u=!1,d=s>0,f=0,p=0;do{if(!l)break;var h=y0(e,l),b=h[0],y=h[1],x=h[2],c=y-x-n*b;(b||c)&&g0(e,l)&&(f+=c,p+=b);var m=l.parentNode;l=m&&m.nodeType===Node.DOCUMENT_FRAGMENT_NODE?m.host:m}while(!i&&l!==document.body||i&&(t.contains(l)||t===l));return(d&&(r&&Math.abs(f)<1||!r&&s>f)||!d&&(r&&Math.abs(p)<1||!r&&-s>p))&&(u=!0),u};var Mc=function(e){return"changedTouches"in e?[e.changedTouches[0].clientX,e.changedTouches[0].clientY]:[0,0]},b0=function(e){return[e.deltaX,e.deltaY]},k0=function(e){return e&&"current"in e?e.current:e},R1=function(e,t){return e[0]===t[0]&&e[1]===t[1]},E1=function(e){return`
  .block-interactivity-`.concat(e,` {pointer-events: none;}
  .allow-interactivity-`).concat(e,` {pointer-events: all;}
`)},O1=0,ms=[];function x0(e){var t=_e.useRef([]),a=_e.useRef([0,0]),o=_e.useRef(),r=_e.useState(O1++)[0],n=_e.useState(ni)[0],s=_e.useRef(e);_e.useEffect(function(){s.current=e},[e]),_e.useEffect(function(){if(e.inert){document.body.classList.add("block-interactivity-".concat(r));var y=n0([e.lockRef.current],(e.shards||[]).map(k0),!0).filter(Boolean);return y.forEach(function(x){return x.classList.add("allow-interactivity-".concat(r))}),function(){document.body.classList.remove("block-interactivity-".concat(r)),y.forEach(function(x){return x.classList.remove("allow-interactivity-".concat(r))})}}},[e.inert,e.lockRef.current,e.shards]);var l=_e.useCallback(function(y,x){if("touches"in y&&y.touches.length===2||y.type==="wheel"&&y.ctrlKey)return!s.current.allowPinchZoom;var c=Mc(y),m=a.current,g="deltaX"in y?y.deltaX:m[0]-c[0],k="deltaY"in y?y.deltaY:m[1]-c[1],C,w=y.target,S=Math.abs(g)>Math.abs(k)?"h":"v";if("touches"in y&&S==="h"&&w.type==="range")return!1;var I=window.getSelection(),O=I&&I.anchorNode,P=O?O===w||O.contains(w):!1;if(P)return!1;var X=oh(S,w);if(!X)return!0;if(X?C=S:(C=S==="v"?"h":"v",X=oh(S,w)),!X)return!1;if(!o.current&&"changedTouches"in y&&(g||k)&&(o.current=C),!C)return!0;var pe=o.current||C;return v0(pe,x,y,pe==="h"?g:k,!0)},[]),i=_e.useCallback(function(y){var x=y;if(!(!ms.length||ms[ms.length-1]!==n)){var c="deltaY"in x?b0(x):Mc(x),m=t.current.filter(function(C){return C.name===x.type&&(C.target===x.target||x.target===C.shadowParent)&&R1(C.delta,c)})[0];if(m&&m.should){x.cancelable&&x.preventDefault();return}if(!m){var g=(s.current.shards||[]).map(k0).filter(Boolean).filter(function(C){return C.contains(x.target)}),k=g.length>0?l(x,g[0]):!s.current.noIsolation;k&&x.cancelable&&x.preventDefault()}}},[]),u=_e.useCallback(function(y,x,c,m){var g={name:y,delta:x,target:c,should:m,shadowParent:D1(c)};t.current.push(g),setTimeout(function(){t.current=t.current.filter(function(k){return k!==g})},1)},[]),d=_e.useCallback(function(y){a.current=Mc(y),o.current=void 0},[]),f=_e.useCallback(function(y){u(y.type,b0(y),y.target,l(y,e.lockRef.current))},[]),p=_e.useCallback(function(y){u(y.type,Mc(y),y.target,l(y,e.lockRef.current))},[]);_e.useEffect(function(){return ms.push(n),e.setCallbacks({onScrollCapture:f,onWheelCapture:f,onTouchMoveCapture:p}),document.addEventListener("wheel",i,Qr),document.addEventListener("touchmove",i,Qr),document.addEventListener("touchstart",d,Qr),function(){ms=ms.filter(function(y){return y!==n}),document.removeEventListener("wheel",i,Qr),document.removeEventListener("touchmove",i,Qr),document.removeEventListener("touchstart",d,Qr)}},[]);var h=e.removeScrollBar,b=e.inert;return _e.createElement(_e.Fragment,null,b?_e.createElement(n,{styles:E1(r)}):null,h?_e.createElement(th,{noRelative:e.noRelative,gapMode:e.gapMode}):null)}function D1(e){for(var t=null;e!==null;)e instanceof ShadowRoot&&(t=e.host,e=e.host),e=e.parentNode;return t}var S0=Yp(Pc,x0);var L0=Bc.forwardRef(function(e,t){return Bc.createElement(ri,Yt({},e,{ref:t,sideCar:S0}))});L0.classNames=ri.classNames;var rh=L0;var P1=function(e){if(typeof document>"u")return null;var t=Array.isArray(e)?e[0]:e;return t.ownerDocument.body},ps=new WeakMap,_c=new WeakMap,qc={},nh=0,C0=function(e){return e&&(e.host||C0(e.parentNode))},M1=function(e,t){return t.map(function(a){if(e.contains(a))return a;var o=C0(a);return o&&e.contains(o)?o:(console.error("aria-hidden",a,"in not contained inside",e,". Doing nothing"),null)}).filter(function(a){return!!a})},B1=function(e,t,a,o){var r=M1(t,Array.isArray(e)?e:[e]);qc[a]||(qc[a]=new WeakMap);var n=qc[a],s=[],l=new Set,i=new Set(r),u=function(f){!f||l.has(f)||(l.add(f),u(f.parentNode))};r.forEach(u);var d=function(f){!f||i.has(f)||Array.prototype.forEach.call(f.children,function(p){if(l.has(p))d(p);else try{var h=p.getAttribute(o),b=h!==null&&h!=="false",y=(ps.get(p)||0)+1,x=(n.get(p)||0)+1;ps.set(p,y),n.set(p,x),s.push(p),y===1&&b&&_c.set(p,!0),x===1&&p.setAttribute(a,"true"),b||p.setAttribute(o,"true")}catch(c){console.error("aria-hidden: cannot operate on ",p,c)}})};return d(t),l.clear(),nh++,function(){s.forEach(function(f){var p=ps.get(f)-1,h=n.get(f)-1;ps.set(f,p),n.set(f,h),p||(_c.has(f)||f.removeAttribute(o),_c.delete(f)),h||f.removeAttribute(a)}),nh--,nh||(ps=new WeakMap,ps=new WeakMap,_c=new WeakMap,qc={})}},I0=function(e,t,a){a===void 0&&(a="data-aria-hidden");var o=Array.from(Array.isArray(e)?e:[e]),r=t||P1(e);return r?(o.push.apply(o,Array.from(r.querySelectorAll("[aria-live], script"))),B1(o,r,a,"aria-hidden")):function(){return null}};var ft=R(Y(),1);var Nc=R(ee(),1);function w0(e){let t=_1(e),a=ft.forwardRef((o,r)=>{let{children:n,...s}=o,l=ft.Children.toArray(n),i=l.find(N1);if(i){let u=i.props.children,d=l.map(f=>f===i?ft.Children.count(u)>1?ft.Children.only(null):ft.isValidElement(u)?u.props.children:null:f);return(0,Nc.jsx)(t,{...s,ref:r,children:ft.isValidElement(u)?ft.cloneElement(u,void 0,d):null})}return(0,Nc.jsx)(t,{...s,ref:r,children:n})});return a.displayName=`${e}.Slot`,a}function _1(e){let t=ft.forwardRef((a,o)=>{let{children:r,...n}=a;if(ft.isValidElement(r)){let s=z1(r),l=U1(n,r.props);return r.type!==ft.Fragment&&(l.ref=o?Pr(o,s):s),ft.cloneElement(r,l)}return ft.Children.count(r)>1?ft.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var q1=Symbol("radix.slottable");function N1(e){return ft.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===q1}function U1(e,t){let a={...t};for(let o in t){let r=e[o],n=t[o];/^on[A-Z]/.test(o)?r&&n?a[o]=(...l)=>{let i=n(...l);return r(...l),i}:r&&(a[o]=r):o==="style"?a[o]={...r,...n}:o==="className"&&(a[o]=[r,n].filter(Boolean).join(" "))}return{...e,...a}}function z1(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var Ce=R(ee(),1),zc="Dialog",[A0,rq]=PS(zc),[H1,qa]=A0(zc),T0=e=>{let{__scopeDialog:t,children:a,open:o,defaultOpen:r,onOpenChange:n,modal:s=!0}=e,l=Re.useRef(null),i=Re.useRef(null),[u,d]=BS({prop:o,defaultProp:r??!1,onChange:n,caller:zc});return(0,Ce.jsx)(H1,{scope:t,triggerRef:l,contentRef:i,contentId:Ic(),titleId:Ic(),descriptionId:Ic(),open:u,onOpenChange:d,onOpenToggle:Re.useCallback(()=>d(f=>!f),[d]),modal:s,children:a})};T0.displayName=zc;var R0="DialogTrigger",F1=Re.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=qa(R0,a),n=Oa(t,r.triggerRef);return(0,Ce.jsx)(da.button,{type:"button","aria-haspopup":"dialog","aria-expanded":r.open,"aria-controls":r.contentId,"data-state":ih(r.open),...o,ref:n,onClick:Ya(e.onClick,r.onOpenToggle)})});F1.displayName=R0;var sh="DialogPortal",[G1,E0]=A0(sh,{forceMount:void 0}),O0=e=>{let{__scopeDialog:t,forceMount:a,children:o,container:r}=e,n=qa(sh,t);return(0,Ce.jsx)(G1,{scope:t,forceMount:a,children:Re.Children.map(o,s=>(0,Ce.jsx)(oi,{present:a||n.open,children:(0,Ce.jsx)(Gp,{asChild:!0,container:r,children:s})}))})};O0.displayName=sh;var Uc="DialogOverlay",D0=Re.forwardRef((e,t)=>{let a=E0(Uc,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,n=qa(Uc,e.__scopeDialog);return n.modal?(0,Ce.jsx)(oi,{present:o||n.open,children:(0,Ce.jsx)(j1,{...r,ref:t})}):null});D0.displayName=Uc;var V1=w0("DialogOverlay.RemoveScroll"),j1=Re.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=qa(Uc,a);return(0,Ce.jsx)(rh,{as:V1,allowPinchZoom:!0,shards:[r.contentRef],children:(0,Ce.jsx)(da.div,{"data-state":ih(r.open),...o,ref:t,style:{pointerEvents:"auto",...o.style}})})}),Wr="DialogContent",P0=Re.forwardRef((e,t)=>{let a=E0(Wr,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,n=qa(Wr,e.__scopeDialog);return(0,Ce.jsx)(oi,{present:o||n.open,children:n.modal?(0,Ce.jsx)(X1,{...r,ref:t}):(0,Ce.jsx)(Q1,{...r,ref:t})})});P0.displayName=Wr;var X1=Re.forwardRef((e,t)=>{let a=qa(Wr,e.__scopeDialog),o=Re.useRef(null),r=Oa(t,a.contentRef,o);return Re.useEffect(()=>{let n=o.current;if(n)return I0(n)},[]),(0,Ce.jsx)(M0,{...e,ref:r,trapFocus:a.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:Ya(e.onCloseAutoFocus,n=>{n.preventDefault(),a.triggerRef.current?.focus()}),onPointerDownOutside:Ya(e.onPointerDownOutside,n=>{let s=n.detail.originalEvent,l=s.button===0&&s.ctrlKey===!0;(s.button===2||l)&&n.preventDefault()}),onFocusOutside:Ya(e.onFocusOutside,n=>n.preventDefault())})}),Q1=Re.forwardRef((e,t)=>{let a=qa(Wr,e.__scopeDialog),o=Re.useRef(!1),r=Re.useRef(!1);return(0,Ce.jsx)(M0,{...e,ref:t,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:n=>{e.onCloseAutoFocus?.(n),n.defaultPrevented||(o.current||a.triggerRef.current?.focus(),n.preventDefault()),o.current=!1,r.current=!1},onInteractOutside:n=>{e.onInteractOutside?.(n),n.defaultPrevented||(o.current=!0,n.detail.originalEvent.type==="pointerdown"&&(r.current=!0));let s=n.target;a.triggerRef.current?.contains(s)&&n.preventDefault(),n.detail.originalEvent.type==="focusin"&&r.current&&n.preventDefault()}})}),M0=Re.forwardRef((e,t)=>{let{__scopeDialog:a,trapFocus:o,onOpenAutoFocus:r,onCloseAutoFocus:n,...s}=e,l=qa(Wr,a),i=Re.useRef(null),u=Oa(t,i);return r0(),(0,Ce.jsxs)(Ce.Fragment,{children:[(0,Ce.jsx)(Fp,{asChild:!0,loop:!0,trapped:o,onMountAutoFocus:r,onUnmountAutoFocus:n,children:(0,Ce.jsx)(Up,{role:"dialog",id:l.contentId,"aria-describedby":l.descriptionId,"aria-labelledby":l.titleId,"data-state":ih(l.open),...s,ref:u,onDismiss:()=>l.onOpenChange(!1)})}),(0,Ce.jsxs)(Ce.Fragment,{children:[(0,Ce.jsx)(W1,{titleId:l.titleId}),(0,Ce.jsx)(K1,{contentRef:i,descriptionId:l.descriptionId})]})]})}),lh="DialogTitle",B0=Re.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=qa(lh,a);return(0,Ce.jsx)(da.h2,{id:r.titleId,...o,ref:t})});B0.displayName=lh;var _0="DialogDescription",q0=Re.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=qa(_0,a);return(0,Ce.jsx)(da.p,{id:r.descriptionId,...o,ref:t})});q0.displayName=_0;var N0="DialogClose",U0=Re.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=qa(N0,a);return(0,Ce.jsx)(da.button,{type:"button",...o,ref:t,onClick:Ya(e.onClick,()=>r.onOpenChange(!1))})});U0.displayName=N0;function ih(e){return e?"open":"closed"}var z0="DialogTitleWarning",[nq,H0]=DS(z0,{contentName:Wr,titleName:lh,docsSlug:"dialog"}),W1=({titleId:e})=>{let t=H0(z0),a=`\`${t.contentName}\` requires a \`${t.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${t.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${t.docsSlug}`;return Re.useEffect(()=>{e&&(document.getElementById(e)||console.error(a))},[a,e]),null},Y1="DialogDescriptionWarning",K1=({contentRef:e,descriptionId:t})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${H0(Y1).contentName}}.`;return Re.useEffect(()=>{let r=e.current?.getAttribute("aria-describedby");t&&r&&(document.getElementById(t)||console.warn(o))},[o,e,t]),null},F0=T0;var G0=O0,V0=D0,j0=P0,X0=B0,Q0=q0,W0=U0;var _t=R(ee(),1);function hs({...e}){return(0,_t.jsx)(F0,{"data-slot":"dialog",...e})}function J1({...e}){let t=Yr.useContext(wl);return t?(0,_t.jsx)(G0,{"data-slot":"dialog-portal",container:t,...e}):null}function $1({children:e}){let t=Yr.useContext(wl),[a,o]=Yr.useState(!1);return Yr.useEffect(()=>o(!0),[]),a&&t?(0,Y0.createPortal)(e,t):null}function eE({className:e,...t}){return(0,_t.jsx)(V0,{"data-slot":"dialog-overlay",className:rt("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",e),...t})}function gs({className:e,children:t,showCloseButton:a=!0,singleContainer:o=!1,...r}){return(0,_t.jsxs)(o?$1:J1,{"data-slot":"dialog-portal",children:[(0,_t.jsx)(eE,{}),(0,_t.jsxs)(j0,{"data-slot":"dialog-content",className:rt("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",e),...r,children:[t,a&&(0,_t.jsxs)(W0,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,_t.jsx)(Hr,{}),(0,_t.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function K0({className:e,...t}){return(0,_t.jsx)("div",{"data-slot":"dialog-header",className:rt("flex flex-col gap-2 text-center sm:text-left",e),...t})}function Hc({className:e,...t}){return(0,_t.jsx)("div",{"data-slot":"dialog-footer",className:rt("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",e),...t})}function ys({className:e,...t}){return(0,_t.jsx)(X0,{"data-slot":"dialog-title",className:rt("text-lg leading-none font-semibold",e),...t})}function vs({className:e,...t}){return(0,_t.jsx)(Q0,{"data-slot":"dialog-description",className:rt("text-muted-foreground text-sm",e),...t})}var se=R(ee(),1),uh="image/jpeg,image/png,image/webp",tE={camera:"\u62CD\u7167\u5165\u53E3",album:"\u76F8\u518C\u6216\u6587\u4EF6",paste:"\u526A\u8D34\u677F",drop:"\u62D6\u653E"};function aE(e){let t=e;return t?.response?.status===400&&t.response.data?.detail==="Bad Request"?"\u7167\u7247\u8BF7\u6C42\u683C\u5F0F\u672A\u88AB\u63A5\u6536\uFF0C\u8BF7\u91CD\u65B0\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||[502,504].includes(t?.response?.status||0)?"\u6682\u672A\u6536\u5230\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u70B9\u51FB\u91CD\u8BD5\u4E0A\u4F20\u3002":yt(e)}function $0({target:e,name:t,photos:a=[],canUpload:o,onBusy:r,onPhotoSaved:n,children:s}){let l=(0,Kt.useRef)(null),i=(0,Kt.useRef)(null),u=(0,Kt.useRef)(null),[d,f]=(0,Kt.useState)(!1),[p,h]=(0,Kt.useState)(!1),[b,y]=(0,Kt.useState)([]),[x,c]=(0,Kt.useState)(""),[m,g]=(0,Kt.useState)(""),[k,C]=(0,Kt.useState)(null),w=a.length>=6,S=w?`\u5DF2\u8FBE\u5230\u6BCF\u6761 ${6} \u5F20\u7167\u7247\u4E0A\u9650`:void 0,I=!o||d||w||b.length>0;(0,Kt.useEffect)(()=>()=>u.current?.abort(),[]);async function O(z){if(!o||u.current||!z.length)return;let M=new AbortController;u.current=M,f(!0),c(""),g(""),y([]),r(!0);let G=0;try{for(;G<z.length;G++){let q=z[G],he=await mS(e,q.file,q.source,q.id,M.signal);n(e,he)}g(`\u5DF2\u4FDD\u5B58 ${z.length} \u5F20`)}catch(q){M.signal.aborted||(y(z.slice(G)),c(`${z[G].file.name}\uFF1A${aE(q)}`))}finally{u.current=null,f(!1),r(!1)}}function P(z,M){if(!z.length||I||u.current)return;if(g(""),z.length+a.length>6){c(`\u6BCF\u6761\u8BB0\u5F55\u6700\u591A ${6} \u5F20\uFF0C\u8FD8\u53EF\u6DFB\u52A0 ${6-a.length} \u5F20\u3002`);return}let G=z.find(q=>!uh.split(",").includes(q.type)||!q.size||q.size>10485760);if(G){c(`${G.name}\uFF1A\u8BF7\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247\uFF0C\u6BCF\u5F20\u4E0D\u8D85\u8FC7 ${10485760/1024/1024} MB\u3002`);return}O(z.map(q=>({file:q,source:M,id:Ba()})))}function X(z){if(!z.currentTarget.contains(z.target))return;let M=Array.from(z.clipboardData.files),G=M.length?M:Array.from(z.clipboardData.items).filter(q=>q.kind==="file").map(q=>q.getAsFile()).filter(q=>q!==null);G.length&&!I&&(z.preventDefault(),P(G,"paste"))}function pe(z){z.dataTransfer.types.includes("Files")&&(z.preventDefault(),h(!1),z.currentTarget.contains(z.target)&&P(Array.from(z.dataTransfer.files),"drop"))}return(0,se.jsxs)("article",{className:`stocktake-row stocktake-photo-row${p?" is-dragging":""}`,"aria-label":`${t}\u76D8\u70B9`,tabIndex:o?0:void 0,onPaste:X,onDrop:pe,onDragOver:z=>{!z.dataTransfer.types.includes("Files")||!z.currentTarget.contains(z.target)||(z.preventDefault(),z.dataTransfer.dropEffect=I?"none":"copy",I||h(!0))},onDragLeave:z=>{(!(z.relatedTarget instanceof Node)||!z.currentTarget.contains(z.relatedTarget))&&h(!1)},children:[s(o&&(0,se.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247\u4E0A\u4F20`,title:S,children:[(0,se.jsx)("input",{ref:l,type:"file",hidden:!0,accept:uh,capture:"environment",disabled:I,"aria-label":`\u62CD\u6444${t}\u6838\u9A8C\u7167\u7247`,onChange:z=>{let M=Array.from(z.target.files||[]);z.target.value="",P(M,"camera")}}),(0,se.jsx)("input",{ref:i,type:"file",hidden:!0,accept:uh,multiple:!0,disabled:I,"aria-label":`\u9009\u62E9${t}\u6838\u9A8C\u7167\u7247`,onChange:z=>{let M=Array.from(z.target.files||[]);z.target.value="",P(M,"album")}}),b.length>0?(0,se.jsxs)(se.Fragment,{children:[(0,se.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u91CD\u8BD5\u4E0A\u4F20",title:"\u91CD\u8BD5\u4E0A\u4F20",onClick:()=>void O(b),children:(0,se.jsx)($l,{})}),(0,se.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u53D6\u6D88\u91CD\u8BD5",title:"\u53D6\u6D88\u91CD\u8BD5",onClick:()=>{y([]),c("")},children:(0,se.jsx)(Hr,{})})]}):(0,se.jsxs)(se.Fragment,{children:[(0,se.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u62CD\u7167","aria-description":S,title:S||"\u62CD\u6444\u6838\u9A8C\u7167\u7247",disabled:I,onClick:()=>l.current?.click(),children:d?(0,se.jsx)(Qt,{className:"animate-spin","aria-hidden":"true"}):(0,se.jsx)(Ql,{"aria-hidden":"true"})}),(0,se.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u9009\u62E9\u76F8\u518C","aria-description":S,title:S||"\u4ECE\u76F8\u518C\u6216\u6587\u4EF6\u9009\u62E9\u7167\u7247",disabled:I,onClick:()=>i.current?.click(),children:(0,se.jsx)(Kl,{"aria-hidden":"true"})})]}),(0,se.jsx)("span",{role:"status",className:"sr-only",children:d?"\u4FDD\u5B58\u7167\u7247\u4E2D":m})]}),a.length>0&&(0,se.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247`,children:a.map((z,M)=>(0,se.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`\u67E5\u770B${t}\u7B2C ${M+1} \u5F20\u6838\u9A8C\u7167\u7247`,onClick:()=>C(z),children:[(0,se.jsx)(J0,{url:Op(e,z.id,"thumbnail"),thumbnail:!0}),M===0&&a.length>1&&(0,se.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:a.length})]},z.id))})),x&&(0,se.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:x}),k&&(0,se.jsx)(hs,{open:!0,onOpenChange:z=>{z||C(null)},children:(0,se.jsxs)(gs,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,se.jsxs)(K0,{children:[(0,se.jsxs)(ys,{children:[t," \xB7 \u6838\u9A8C\u7167\u7247"]}),(0,se.jsxs)(vs,{children:[tE[k.source]," \xB7 ",k.uploadedBy," \xB7 \u767B\u8BB0\u4E8E ",new Date(k.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,se.jsx)(J0,{url:Op(e,k.id,"original")})]})})]})}function J0({url:e,thumbnail:t=!1}){let[a,o]=(0,Kt.useState)(!1);return a?t?(0,se.jsx)(Yl,{"aria-hidden":"true"}):(0,se.jsxs)("div",{className:"stocktake-evidence-status",children:["\u7167\u7247\u52A0\u8F7D\u5931\u8D25 ",(0,se.jsx)(Z,{variant:"outline",onClick:()=>o(!1),children:"\u91CD\u65B0\u52A0\u8F7D"})]}):(0,se.jsx)("img",{src:e,alt:t?"":"\u5E26\u6C34\u5370\u7684\u76D8\u70B9\u6838\u9A8C\u7167\u7247",loading:t?"lazy":void 0,decoding:"async",onError:()=>o(!0),className:t?"":"mx-auto max-h-[65dvh] max-w-full object-contain"})}var V=R(ee(),1),eL=(0,st.memo)(function({line:t,month:a,scope:o="sample",readOnly:r,syncState:n,syncWorkerEnabled:s,searchPeople:l,onSaved:i,onPhotoSaved:u,onBusy:d,drafts:f}){let p=n??OS(t),h=Jo(),b=Wa(h,"update",t.inventory),y=Wa(h,"confirm",t.inventory),x=`${o}:${a}:${t.inventory.building}:${t.inventory.recordId}`,c=(0,st.useId)(),m=t.status==="confirmed"||r||!b&&!y?void 0:f.get(x),g=t.inventory.unit,k=m&&!m.retry&&Eh(t,m)?{...m,baseVersion:t.version,quantityUnit:g,quantity:""}:m,[C,w]=(0,st.useState)(k?.quantity??(t.actualQuantity===null?"":String(t.actualQuantity))),[S,I]=(0,st.useState)(k?k.person:t.confirmer),[O,P]=(0,st.useState)(!1),[X,pe]=(0,st.useState)(k?.note??t.note),[,z]=(0,st.useState)(0),[M,G]=(0,st.useState)(k?.retry?"error":"ready"),[q,he]=(0,st.useState)(null),[F,Oe]=(0,st.useState)(k?.retry?"\u4E0A\u6B21\u4FDD\u5B58\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5\u3002":""),le=xi(t,{quantity:C,person:S,note:X}),ge=(0,st.useRef)(!1),te=(0,st.useRef)(k?.retry??null),[ye,ze]=(0,st.useState)(t.version);ye!==t.version&&(ze(t.version),!k&&!te.current&&(w(t.actualQuantity===null?"":String(t.actualQuantity)),I(t.confirmer),pe(t.note))),(0,st.useEffect)(()=>{if(r||!b&&!y)return;if(!le&&!te.current){f.delete(x);return}f.set(x,{baseVersion:k?.baseVersion??t.version,quantityUnit:te.current?k?.quantityUnit:g,quantity:C,person:S,note:X,dirty:le,retry:te.current});let ue=f instanceof ct?f.issue(x):"";ue&&(Oe(ue),G("error"))},[f,x,C,S,X,le,g,r,b,y]),(0,st.useEffect)(()=>{t.status==="confirmed"&&(w(String(t.actualQuantity)),I(t.confirmer),pe(t.note),f instanceof ct?f.clearConfirmed(x):f.delete(x))},[t.status,t.actualQuantity,t.confirmer,t.note,f,x]);let We=!!te.current,Q;try{Q=te.current?JSON.parse(te.current.signature)[0]:void 0}catch{}let J=f instanceof ct?f.issue(x):"",pt=o==="review"&&f instanceof ct&&!!f.readTask(`bulk:review:${a}:${t.inventory.building}`),qt=k?.baseVersion!==void 0&&k.baseVersion!==t.version&&!We,Zt=O||!!pt||r||!b&&!y||t.status==="confirmed"||M==="submitting"||f instanceof ct&&f.recoveryBlocked(x)||qt,ht=!r&&(b||y)&&!pt&&!We&&M!=="submitting"&&!(f instanceof ct&&f.recoveryBlocked(x)),Fe=!!pt||We||qt||!!J||r||!b&&!y||t.status==="confirmed"||M==="submitting",Jt=C.trim()&&Number.isFinite(Number(C))?Math.round((Number(C)-t.inventory.quantity)*1e3)/1e3:null,Tt=()=>{G("ready"),Oe("")};async function Ye(ue){if(ge.current||Zt||te.current&&Q!==ue)return;let Ge=!!te.current;if(ue==="confirm"?!y:!b)return;let we;try{if(we=te.current?te.current.request.actualQuantity:Dh(C),ue==="confirm"&&!te.current){if(we===null)throw new Error("\u8BF7\u586B\u5199\u5B9E\u9645\u6570\u91CF");if(!S)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");if(Jt!==0&&!X.trim())throw new Error("\u8BF7\u586B\u5199\u5DEE\u5F02\u8BF4\u660E")}}catch(xt){G("error"),Oe(yt(xt));return}let Kr={scope:o,month:a,building:t.inventory.building,recordId:t.inventory.recordId,expectedVersion:t.version,...ue==="confirm"?{expectedBookQuantity:t.inventory.quantity}:{},actualQuantity:we,confirmer:S,note:X};te.current=TS(ue,Kr,te.current,()=>Ba()),f.set(x,{quantityUnit:Ge?k?.quantityUnit:g,quantity:C,person:S,note:X,dirty:le,retry:te.current});try{f instanceof ct&&f.assertSaved(x)}catch(xt){Ge||(te.current=null,f.set(x,{baseVersion:t.version,quantityUnit:g,quantity:C,person:S,note:X,dirty:le,retry:null})),G("error"),Oe(yt(xt));return}ge.current=!0,G("submitting"),he(ue),Oe(""),d(t.inventory.recordId,!0);try{let xt=await LS(ue,te.current.request);te.current=null,RS(f,x,xt.line,{quantity:xt.line.inventory.unit===g?C:"",person:S,note:X}),i(xt.line,xt.sheetVersion);let $t=f instanceof ct?f.issue(x):"";Oe($t),G($t?"error":"success")}catch(xt){let $t=xt?.response?.status;!Ge&&$t&&[400,403,404,409,422].includes($t)&&(te.current=null,f.set(x,{baseVersion:t.version,quantityUnit:g,quantity:C,person:S,note:X,dirty:le,retry:null})),G("error"),Oe(yt(xt))}finally{ge.current=!1,he(null),d(t.inventory.recordId,!1)}}let H=(ue,Ge)=>(0,V.jsxs)(V.Fragment,{children:[(0,V.jsxs)("div",{className:"stocktake-item",children:[(0,V.jsx)("strong",{title:t.inventory.name,children:t.inventory.name}),(0,V.jsx)("small",{children:[t.inventory.sku,t.inventory.specification].filter(Boolean).join(" \xB7 ")}),(0,V.jsx)("span",{className:"stocktake-mobile-location",children:t.inventory.location}),Ge]}),(0,V.jsx)("span",{className:"stocktake-location",children:t.inventory.location||"\u2014"}),(0,V.jsx)("div",{className:"stocktake-reasons",children:t.reasons.map(we=>(0,V.jsx)(Vr,{variant:"outline",className:we==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:we==="random"?"\u62BD\u67E5":"\u53D8\u52A8"},we))}),(0,V.jsxs)("div",{className:"stocktake-number",children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u53F0\u8D26"}),t.inventory.quantity,(0,V.jsx)("small",{children:t.inventory.unit})]}),(0,V.jsxs)("div",{className:"stocktake-actual",children:[(0,V.jsxs)("label",{children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u5B9E\u76D8"}),t.quantityReviewRequired&&(0,V.jsxs)("small",{children:["\u5355\u4F4D\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u6309",g||"\u65B0\u5355\u4F4D","\u91CD\u65B0\u586B\u5199\u6570\u91CF"]}),(0,V.jsx)(Da,{"aria-label":`${t.inventory.name}\u5B9E\u9645\u6570\u91CF`,inputMode:"decimal",value:C,placeholder:"\u6570\u91CF",disabled:Fe,onChange:we=>{w(we.target.value),Tt()}})]}),ue]}),(0,V.jsxs)("div",{className:`stocktake-number ${Jt?"stocktake-difference":""}`,children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u5DEE\u5F02"}),Jt===null?"\u2014":Jt>0?`+${Jt}`:Jt]}),(0,V.jsxs)("div",{className:"stocktake-confirmer",children:[(0,V.jsx)("span",{className:"stocktake-mobile-label",children:"\u786E\u8BA4\u4EBA"}),t.status==="confirmed"?(0,V.jsxs)("span",{children:[t.confirmer?.name,(0,V.jsx)("small",{className:"stocktake-confirmed-time",children:t.confirmedAt?new Date(t.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,V.jsx)(Cc,{label:`${t.inventory.name}\u786E\u8BA4\u4EBA`,value:S,disabled:Fe,search:l,onChange:we=>{I(we),Tt()}})]}),(0,V.jsx)("div",{className:"stocktake-row-actions",children:t.status==="confirmed"?s&&p==="error"?(0,V.jsx)(Vr,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"\u5DF2\u786E\u8BA4 \xB7 \u7ED3\u679C\u5F85\u6838\u5BF9"}):s&&(p==="pending"||p==="syncing")?(0,V.jsx)(Vr,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"\u5DF2\u786E\u8BA4 \xB7 \u540E\u53F0\u540C\u6B65\u4E2D"}):(0,V.jsx)(Vr,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"\u5DF2\u786E\u8BA4"}):(0,V.jsxs)(V.Fragment,{children:[b&&(0,V.jsx)(Z,{size:"sm",variant:"ghost",disabled:Zt||!b||We&&Q!=="draft",onClick:()=>void Ye("draft"),children:M==="submitting"&&q==="draft"?"\u6682\u5B58\u4E2D":We&&Q==="draft"?"\u6838\u5BF9\u539F\u6682\u5B58":"\u6682\u5B58"}),y&&(0,V.jsx)(Z,{size:"sm",disabled:Zt||!y||We&&Q!=="confirm",onClick:()=>void Ye("confirm"),children:M==="submitting"&&q==="confirm"?"\u786E\u8BA4\u4E2D":We&&Q==="confirm"?"\u6838\u5BF9\u539F\u786E\u8BA4":"\u786E\u8BA4"})]})}),(X.length>0||Jt!==null&&Jt!==0)&&(0,V.jsxs)("label",{className:"stocktake-line-note",children:[(0,V.jsx)("span",{children:"\u5DEE\u5F02\u8BF4\u660E"}),(0,V.jsx)(Da,{"aria-label":`${t.inventory.name}\u5DEE\u5F02\u8BF4\u660E`,value:X,disabled:Fe,maxLength:1e3,onChange:we=>{pe(we.target.value),Tt()}})]}),pt&&(0,V.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"\u672C\u697C\u6279\u91CF\u8BF7\u6C42\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u6253\u5F00\u6279\u91CF\u786E\u8BA4\u67E5\u8BE2\u539F\u4EFB\u52A1\u3002"}),We&&Q==="refresh-line"&&(0,V.jsx)(Z,{size:"sm",variant:"outline",disabled:Zt||!b,onClick:()=>void Ye("refresh-line"),children:"\u6838\u5BF9\u539F\u53F0\u8D26\u5237\u65B0"}),J&&(0,V.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[J,f instanceof ct&&f.canDiscardObsoleteDraft(x)&&(0,V.jsx)(Z,{size:"sm",variant:"outline",disabled:r||!b&&!y||!!pt||We||M==="submitting",onClick:()=>{if(!(r||!b&&!y||pt||We||M==="submitting")){if(!f.discardObsoleteDraft(x)){Oe("\u65E7\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),G("error");return}w(t.actualQuantity===null?"":String(t.actualQuantity)),I(t.confirmer),pe(t.note),Oe(""),G("ready"),z(we=>we+1)}},children:"\u653E\u5F03\u65E7\u8349\u7A3F\uFF0C\u91CD\u65B0\u6838\u5BF9"})]}),qt&&(0,V.jsxs)("div",{role:"alert",children:["\u670D\u52A1\u5668\u76D8\u70B9\u6570\u636E\u5DF2\u66F4\u65B0\uFF0C\u539F\u8349\u7A3F\u5DF2\u4FDD\u7559\u3002",(0,V.jsx)(Z,{variant:"outline",size:"sm",disabled:!ht,onClick:()=>{if(!ES(f,x,ht)){Oe("\u539F\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),G("error");return}w(t.actualQuantity===null?"":String(t.actualQuantity)),I(t.confirmer),pe(t.note),Oe(""),G("ready")},children:"\u4F7F\u7528\u670D\u52A1\u5668\u6700\u65B0\u6570\u636E"})]}),(le||M==="error"||M==="success")&&t.status!=="confirmed"&&(0,V.jsx)("div",{className:"stocktake-line-feedback",role:M==="error"?"alert":"status",children:M==="error"?(0,V.jsxs)(V.Fragment,{children:[(0,V.jsx)("span",{children:F}),b&&!We&&F.includes("\u5E93\u5B58\u5DF2\u53D8\u5316")&&(0,V.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>void Ye("refresh-line"),children:"\u66F4\u65B0\u53F0\u8D26\u6570\u91CF"})]}):M==="success"&&!le?"\u8349\u7A3F\u5DF2\u4FDD\u5B58":le?"\u672A\u4FDD\u5B58":null})]});return(0,V.jsx)($0,{target:{month:a,building:t.inventory.building,recordId:t.inventory.recordId,scope:o},name:t.inventory.name,photos:t.photos,canUpload:!Fe&&b,onBusy:ue=>{P(ue),d(`photo:${x}:${c}`,ue)},onPhotoSaved:u,children:H})});var ir=R(ee(),1);function tL({month:e,onChange:t,label:a,disabled:o=!1}){let r=bi();return(0,ir.jsxs)("div",{role:"group","aria-label":`${a}\u5207\u6362`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,ir.jsx)(Z,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0A\u4E2A\u6708`,disabled:o||e<="2000-01",onClick:()=>t(Kc(e,-1)),children:(0,ir.jsx)(Ur,{})}),(0,ir.jsx)(Da,{"aria-label":a,type:"month",value:e,min:"2000-01",max:r,disabled:o,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:n=>{let s=n.target.value;s&&ki(s,r)===s&&t(s)}}),(0,ir.jsx)(Z,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0B\u4E2A\u6708`,disabled:o||e>=r,onClick:()=>t(Kc(e,1)),children:(0,ir.jsx)(zr,{})})]})}var Na=R(Y(),1);var Ee=R(ee(),1);function aL({open:e,onOpenChange:t,sheet:a,drafts:o,searchPeople:r,onSubmitting:n,onSaved:s,onAccepted:l}){let i=o instanceof ct?o:null,u=`bulk:review:${a.month}:${a.building}`,d=i?.readTask(u),f=d?.retry?.request,p=!d||!!(f&&f.month===a.month&&f.building===a.building&&f.scope==="review"&&typeof f.clientMutationId=="string"&&Array.isArray(f.lines)||!f&&d.accepted?.month===a.month&&d.accepted?.building===a.building&&typeof d.accepted?.id=="string"),[h,b]=(0,Na.useState)(p&&f?.confirmer||null),[y,x]=(0,Na.useState)("ready"),[c,m]=(0,Na.useState)(""),[g,k]=(0,Na.useState)([]),C=(0,Na.useRef)(!1),w=(0,Na.useRef)(p&&d?.accepted||null),S=(0,Na.useRef)(p&&d?.retry||null),I=a.lines.filter(M=>M.status==="draft"),O=ko(Jo(),"confirm",I);(0,Na.useEffect)(()=>{e&&(x("ready"),m(""),a.bulkTask&&["queued","running"].includes(a.bulkTask.status)?(w.current=a.bulkTask,b(a.bulkTask.confirmer||null),pe()):a.bulkTask?.confirmer&&b(a.bulkTask.confirmer))},[e]);let P=M=>`review:${a.month}:${a.building}:${M}`,X=M=>{let G=w.current?.status==="success"?w.current.failures??[]:M.latestBulk?.failures??[],q=S.current?.request.lines.map(he=>he.recordId)??I.map(he=>he.inventory.recordId);for(let he of wh(M.lines,q,G))o.delete(P(he));S.current=null,w.current=null,i?.deleteTask(u),s(M),k(G),x("success")};async function pe(){if(C.current)return;if(!p||i?.recoveryBlocked(u)){m(i?.issue(u)||"\u539F\u6279\u91CF\u8BF7\u6C42\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),x("error");return}let M=!!(S.current||w.current);m("");try{let G=le=>{w.current=le.status==="error"?null:le,i?.saveTask(u,{retry:S.current,accepted:w.current}),x("accepted"),l?.(le)};if(w.current){C.current=!0,x("accepted"),n(!0);let le=await Pp(w.current,G);X(le);return}if(!S.current&&I.some(le=>o.get(P(le.inventory.recordId))?.retry))throw new Error("\u8BF7\u5148\u6838\u5BF9\u539F\u5355\u6761\u76D8\u70B9\u8BF7\u6C42\uFF0C\u518D\u529E\u7406\u6279\u91CF\u786E\u8BA4");if(!O)throw new Error("\u5F53\u524D\u6743\u9650\u4E0D\u80FD\u786E\u8BA4\u6240\u9009\u76D8\u70B9\u6761\u76EE");if(!h)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");let q=S.current?.request.lines||Oh(a,o),he={scope:"review",month:a.month,building:a.building,expectedVersion:a.version,confirmer:h,lines:q},F=JSON.stringify(he);S.current||(S.current={signature:F,request:{...he,clientMutationId:Ba()}}),i?.saveTask(u,{retry:S.current,accepted:w.current}),i?.assertSaved(u),C.current=!0,x("submitting"),n(!0);let Oe=await bS(S.current.request,G);X(Oe)}catch(G){let q=G?.response?.status;S.current&&!M&&!w.current&&(!C.current||q&&[400,403,404,409,422].includes(q))&&(S.current=null,i?.deleteTask(u)),m(yt(G)),x("error")}finally{C.current=!1,n(!1)}}let z=M=>{y==="submitting"||y==="accepted"||(M&&(x("ready"),m("")),t(M))};return(0,Ee.jsx)(hs,{open:e,onOpenChange:z,children:(0,Ee.jsxs)(gs,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Ee.jsx)(ys,{children:y==="success"?g.length?"\u6838\u76D8\u90E8\u5206\u786E\u8BA4":"\u6838\u76D8\u5DF2\u786E\u8BA4":"\u4E00\u952E\u786E\u8BA4\u5E93\u5B58\u6838\u76D8"}),(0,Ee.jsx)(vs,{className:"sr-only",children:"\u786E\u8BA4\u5F53\u524D\u697C\u680B\u5168\u90E8\u5F85\u786E\u8BA4\u5E93\u5B58\u6761\u76EE"}),y==="success"?g.length?(0,Ee.jsxs)("div",{className:"space-y-2",children:[(0,Ee.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[a.building,"\u5E93\u5B58\u6838\u76D8\u90E8\u5206\u786E\u8BA4\uFF1A",g.length," \u9879\u672A\u786E\u8BA4\uFF0C\u4ECD\u4E3A\u8349\u7A3F\u53EF\u5355\u72EC\u91CD\u8BD5\uFF1B\u5DF2\u786E\u8BA4\u9879\u98DE\u4E66\u540C\u6B65\u4E2D"]}),(0,Ee.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:g.map(M=>(0,Ee.jsxs)("li",{children:[M.name,"\uFF1A",M.reason]},M.recordId))})]}):(0,Ee.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[a.building,"\u5E93\u5B58\u6838\u76D8\u5DF2\u786E\u8BA4\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"]}):(0,Ee.jsxs)(Ee.Fragment,{children:[(0,Ee.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Ee.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,Ee.jsxs)("strong",{children:[I.length," \u9879\u5F85\u786E\u8BA4"]})]}),(0,Ee.jsx)("p",{className:"text-sm text-slate-600",children:"\u786E\u8BA4\u672C\u697C\u5168\u90E8\u5F85\u786E\u8BA4\u6761\u76EE\uFF08\u542B\u5176\u4ED6\u5206\u9875\uFF09\u3002\u624B\u586B\u6570\u91CF\u4FDD\u7559\uFF0C\u7A7A\u767D\u6570\u91CF\u6309\u53F0\u8D26\u8865\u9F50\u3002"}),(0,Ee.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,Ee.jsx)("span",{children:"\u6279\u91CF\u786E\u8BA4\u4EBA"}),(0,Ee.jsx)(Cc,{label:"\u6279\u91CF\u786E\u8BA4\u4EBA",value:h,onChange:b,search:r,disabled:y==="submitting"||y==="accepted"||!!S.current})]}),y==="accepted"&&(0,Ee.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"\u8BF7\u6C42\u5DF2\u53D7\u7406\uFF0C\u6B63\u5728\u6838\u67E5\u4EBA\u5458\u548C\u5E93\u5B58\u2026"}),c&&(0,Ee.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:c})]}),(0,Ee.jsxs)(Hc,{children:[(0,Ee.jsx)(Z,{variant:"outline",disabled:y==="submitting"||y==="accepted",onClick:()=>z(!1),children:y==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),y!=="success"&&(0,Ee.jsx)(Z,{disabled:y==="submitting"||y==="accepted"||!w.current&&!O||!I.length&&!w.current&&!S.current,onClick:()=>void pe(),children:y==="accepted"?"\u5904\u7406\u4E2D\u2026":y==="submitting"?"\u6B63\u5728\u63D0\u4EA4\u2026":w.current?"\u67E5\u8BE2\u5904\u7406\u7ED3\u679C":S.current?"\u6838\u5BF9\u539F\u6279\u91CF\u8BF7\u6C42":"\u786E\u8BA4\u672C\u697C\u5168\u90E8\u6761\u76EE"})]})]})})}var ur=R(Y(),1);var mt=R(ee(),1);function oL({open:e,onOpenChange:t,sheet:a,onSubmitting:o,onSaved:r}){let n=xc(Jo(),a),[s,l]=(0,ur.useState)("ready"),[i,u]=(0,ur.useState)(""),d=(0,ur.useRef)(!1),f=(0,ur.useRef)(null);(0,ur.useEffect)(()=>{e&&(l("ready"),u(""))},[e]);let p=a.latestBulk;async function h(){if(!(!n||d.current||!p||p.status!=="confirmed")){d.current=!0,l("submitting"),u(""),o(!0);try{(!f.current||f.current.batchId!==p.id||f.current.expectedVersion!==a.version)&&(f.current={month:a.month,building:a.building,scope:"review",expectedVersion:a.version,batchId:p.id,clientMutationId:Ba()}),r(await kS(f.current)),f.current=null,l("success")}catch(b){u(yt(b)),l("error")}finally{d.current=!1,o(!1)}}}return(0,mt.jsx)(hs,{open:e,onOpenChange:b=>{d.current||t(b)},children:(0,mt.jsxs)(gs,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,mt.jsx)(ys,{children:s==="success"?"\u6279\u91CF\u786E\u8BA4\u5DF2\u64A4\u9500":"\u64A4\u9500\u6700\u8FD1\u4E00\u6B21\u6279\u91CF\u786E\u8BA4"}),(0,mt.jsx)(vs,{className:"sr-only",children:"\u6062\u590D\u672C\u6279\u6761\u76EE\u7684\u786E\u8BA4\u524D\u8349\u7A3F\uFF0C\u4FDD\u7559\u5176\u4ED6\u786E\u8BA4\u8BB0\u5F55"}),s==="success"?(0,mt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"\u5DF2\u6062\u590D\u5F85\u76D8\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"}):(0,mt.jsxs)(mt.Fragment,{children:[(0,mt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,mt.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,mt.jsxs)("strong",{children:[p?.count||0," \u9879"]})]}),(0,mt.jsxs)("p",{className:"text-sm text-slate-600",children:["\u786E\u8BA4\u4EBA\uFF1A",p?.confirmer.name," \xB7"," ",p?.confirmedAt?new Date(p.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"\u2014"]}),(0,mt.jsx)("p",{className:"text-sm text-slate-600",children:"\u6062\u590D\u8FD9\u6279\u6761\u76EE\u786E\u8BA4\u524D\u7684\u6570\u91CF\u3001\u786E\u8BA4\u4EBA\u548C\u5F85\u76D8\u72B6\u6001\u3002\u6B64\u524D\u9010\u9879\u786E\u8BA4\u7684\u8BB0\u5F55\u4FDD\u7559\u3002"}),i&&(0,mt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:i})]}),(0,mt.jsxs)(Hc,{children:[(0,mt.jsx)(Z,{variant:"outline",disabled:s==="submitting",onClick:()=>t(!1),children:s==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),s!=="success"&&(0,mt.jsx)(Z,{disabled:!n||s==="submitting"||p?.status!=="confirmed",onClick:()=>void h(),children:s==="submitting"?"\u6B63\u5728\u64A4\u9500\u2026":"\u64A4\u9500\u672C\u6279\u786E\u8BA4"})]})]})})}var T=R(ee(),1),rL=50,nL=bi;function ch({onBack:e,allowedBuildings:t=Ju,month:a,onMonthChange:o,scope:r,onScopeChange:n,initialBuilding:s,onBuildingChange:l,initialFilter:i,drafts:u,readOnlyReason:d}){let f=Jo(),p=f.stocktakeReadOnly===!0,h=Wa(f,"create"),b=s&&t.includes(s)?s:t[0],[y,x]=(0,U.useState)(null),[c,m]=(0,U.useState)(null),g=ko(f,"confirm",c?.lines||[]),k=ko(f,"update",c?.lines||[]),C=xc(f,c),[w,S]=(0,U.useState)("loading"),[I,O]=(0,U.useState)(""),[P,X]=(0,U.useState)(!1),[pe,z]=(0,U.useState)(null),M=(0,U.useRef)(!1),G=(0,U.useRef)(!0);(0,U.useEffect)(()=>(G.current=!0,()=>{G.current=!1}),[]);let[q,he]=(0,U.useState)(null),[F,Oe]=(0,U.useState)("idle"),[le,ge]=(0,U.useState)(""),[te,ye]=(0,U.useState)(!1),[ze,We]=(0,U.useState)(0),[Q,J]=(0,U.useState)(i&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(i)?i:"all"),[pt,qt]=(0,U.useState)(""),[Zt,ht]=(0,U.useState)(1),[Fe,Jt]=(0,U.useState)(new Set),Tt=(0,U.useRef)(0),Ye=(0,U.useRef)(!1),H=(0,U.useRef)(new Map),ue=(0,U.useRef)(new Map),Ge=(0,U.useRef)(new Map),we=(0,U.useRef)(new Map),[Kr,xt]=(0,U.useState)(!1),[$t,Fc]=(0,U.useState)(!1),[Gc,dh]=(0,U.useState)(null),[ii,bs]=(0,U.useState)(""),[fh,mh]=(0,U.useState)(!1),[iL,ui]=(0,U.useState)(0),[uL,Vc]=(0,U.useState)(0),jc=(0,U.useRef)(""),[ph,hh]=(0,U.useState)(),ci=(0,U.useRef)(0),Xc=(0,U.useRef)(!1),di=(0,U.useRef)(null),Rt=(0,U.useRef)(""),ce=`${r}:${a}:${b}`,Ve=Gc?.key===ce&&Gc.version===c?.version?Gc.status:null,cL=(0,U.useMemo)(()=>new Map(Ve?.lineStates?.map(L=>[L[0],L])),[Ve]),gh=Ve?Ve.pending+Ve.syncing+Ve.success+Ve.error:0,ks=vi(c),cr=JSON.stringify([f.accountId,ks,ce]),fi=!p&&!!c&&c.status==="open"&&c.month===a&&c.building===b&&c.scope===r&&a===nL()&&c.lines.some(L=>L.status==="draft"),dr=fi&&ph?.key===cr?ph:void 0,mi=(0,U.useMemo)(()=>{if(!c||!dr?.value?.rows.length)return c;let L=new Map(dr.value.rows.map(E=>[E.recordId,E]));return{...c,lines:c.lines.map(E=>{let N=L.get(E.inventory.recordId);return E.status==="draft"&&N&&N.stockFingerprint===E.stockFingerprint&&Number.isFinite(N.quantity)&&N.quantity>=0&&N.quantity!==E.inventory.quantity?{...E,inventory:{...E.inventory,quantity:N.quantity}}:E})}},[c,dr?.value]);Rt.current=ce,(0,U.useEffect)(()=>z(null),[ce]),(0,U.useEffect)(()=>{if(!fi)return;let L=new AbortController,E=!1;async function N(){if(E||L.signal.aborted||document.visibilityState==="hidden")return;E=!0;let de=jc.current===cr;jc.current="";try{let ve=await hS(a,b,r,L.signal,de);L.signal.aborted||hh({key:cr,value:ve,unavailable:!1})}catch{L.signal.aborted||hh(ve=>({key:cr,value:ve?.key===cr?ve.value:null,unavailable:!0}))}finally{E=!1}}N();let re=setInterval(()=>void N(),3e4);return document.addEventListener("visibilitychange",N),()=>{L.abort(),clearInterval(re),document.removeEventListener("visibilitychange",N)}},[fi,cr,uL,a,b,r]),(0,U.useEffect)(()=>{let L=!1,E,N=Date.now();if(bs(""),p||!c||c.month!==a||c.building!==b||c.scope!==r||a<"2026-10")return;let re=c.version;async function de(){try{let ve=await xS(a,b,r);if(L)return;dh({key:ce,version:re,status:ve}),bs("");let gt=Date.now()-N,Ka=ve.pending+ve.syncing>0;if(ve.workerEnabled!==!1&&(Ka||gt<12e4&&ve.error>0)){let yi=Ka&&Date.now()<ci.current?250:Ka&&gt<12e3?1200:gt<12e4?5e3:3e4;E=setTimeout(()=>void de(),yi)}}catch(ve){if(L)return;bs(yt(ve)),Date.now()-N<12e4&&(E=setTimeout(()=>void de(),5e3))}}return de(),()=>{L=!0,E&&clearTimeout(E)}},[a,b,r,c?.month,c?.building,c?.scope,c?.version,iL,p]);async function dL(){if(p||!k||!c||!Ve?.error||Ve.workerEnabled===!1||Xc.current)return;Xc.current=!0;let L=ce;di.current?.key!==L&&(di.current={key:L,id:Ba()}),mh(!0),bs("");try{let E=await SS({month:a,building:b,scope:r,clientMutationId:di.current.id});di.current=null,Rt.current===L&&(ci.current=Date.now()+3e3,dh({key:L,version:c.version,status:E}),ui(N=>N+1))}catch(E){Rt.current===L&&bs(yt(E))}finally{mh(!1),Xc.current=!1}}let pi=r==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8",Lo=a===nL(),Zr=(0,U.useCallback)(async(L=!1)=>{let E=++Tt.current;L&&(We(re=>re+1),ui(re=>re+1),Vc(re=>re+1)),O("");let N=`${r}:${a}:${b}`;if(!L&&H.current.get(N)){m(H.current.get(N)),x(ue.current.get(a)||null),he(ue.current.get(a)?.generation||null),S("ready");return}H.current.get(N)||(m(null),S("loading"));try{let[re,de]=await Promise.all([ai(a,b,r),Dp(a)]);if(E!==Tt.current)return;let ve=H.current.get(N),gt=Yc(re,ve);H.current.set(N,gt),ue.current.set(a,de),m(gt),x(de),he(de.generation||null),ye(!1),S("ready")}catch(re){E===Tt.current&&(O(yt(re)),S("error"))}},[a,b,r]);(0,U.useEffect)(()=>(Zr(),()=>{Tt.current++}),[Zr]),(0,U.useEffect)(()=>{ht(1),qt(""),J(i&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(i)?i:"all"),xt(!1),Fc(!1)},[r,a,b,i]),(0,U.useEffect)(()=>{ge(""),Oe("idle"),ye(!1)},[a]),(0,U.useEffect)(()=>{if(!q||q.month!==a||te||!(q.status==="queued"||q.status==="running"||q.status==="error"&&q.retryAt))return;let L=!1,E,N=Tt.current,re=Date.now()+12e4,de=async()=>{try{let ve=await Dp(a);if(L||N!==Tt.current)return;if(ue.current.set(a,ve),x(ve),ge(""),!H.current.get(ce)&&ve.buildings.some(Ka=>Ka.building===b&&(r==="review"?Ka.review?.status:Ka.status)!=="not_started")){let Ka=await ai(a,b,r);if(L||N!==Tt.current)return;let yi=Yc(Ka,H.current.get(ce));H.current.set(ce,yi),m(yi),S("ready")}he(ve.generation||null);let gt=ve.generation;if(!gt||!(gt.status==="queued"||gt.status==="running"||gt.status==="error"&&gt.retryAt))return;if(Date.now()>=re){ye(!0);return}E=setTimeout(()=>void de(),2e3)}catch(ve){!L&&N===Tt.current&&(ge(`\u751F\u6210\u72B6\u6001\u8BFB\u53D6\u5931\u8D25\uFF1A${yt(ve)}`),ye(!0))}};return E=setTimeout(()=>void de(),500),()=>{L=!0,clearTimeout(E)}},[q?.id,q?.status,q?.retryAt,a,b,ce,r,te,ze]);let yh=(0,U.useCallback)(L=>{let E=L.toLocaleLowerCase(),N=Ge.current.get(E);if(!N){N=pS(L),Ge.current.set(E,N);let re=N;re.finally(()=>{Ge.current.get(E)===re&&Ge.current.delete(E)}).catch(()=>{}),Ge.current.size>100&&Ge.current.delete(Ge.current.keys().next().value)}return N},[]),fL=(0,U.useCallback)((L,E)=>{let N=H.current.get(ce);if(!N||vi(N)!==ks)return;O(de=>de==="\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE"?"":de);let re={...N,version:Math.max(N.version,E),lines:N.lines.map(de=>de.inventory.recordId!==L.inventory.recordId||de.inventory.building!==L.inventory.building||de.inventory.specialty!==L.inventory.specialty?de:de.version>L.version?Wc(de,L):Wc(L,de))};H.current.set(ce,re),Rt.current===ce&&(L.status==="confirmed"&&(ci.current=Date.now()+3e3),L.status==="draft"&&N.lines.some(de=>de.inventory.recordId===L.inventory.recordId&&de.stockFingerprint!==L.stockFingerprint)&&Vc(de=>de+1),m(re))},[ce,ks]),mL=(0,U.useCallback)((L,E)=>{let N=`${L.scope}:${L.month}:${L.building}`,re=H.current.get(N);if(N!==ce||!re||vi(re)!==ks)return;let de={...re,lines:re.lines.map(ve=>ve.inventory.recordId===L.recordId&&!ve.photos?.some(gt=>gt.id===E.id)?{...ve,photos:[...ve.photos||[],E]}:ve)};H.current.set(N,de),Rt.current===N&&m(de)},[ce,ks]),pL=(0,U.useCallback)((L,E)=>Jt(N=>{let re=new Set(N);return E?re.add(L):re.delete(L),re}),[]),vh=(0,U.useMemo)(()=>({filter:Q,search:pt}),[Q,pt]),hi=(0,U.useDeferredValue)(vh),bh=hi!==vh,xs=(0,U.useMemo)(()=>Ph(mi?.lines||[],hi.filter,hi.search),[mi,hi]),Qc=Math.max(1,Math.ceil(xs.length/rL)),fr=Math.min(Zt,Qc),kh=(0,U.useMemo)(()=>Th(xs),[xs]),hL=(0,U.useMemo)(()=>Rh(kh,fr,rL),[kh,fr]),gi=c?.lines.filter(L=>L.status==="confirmed").length||0,xh=L=>{let E=we.current.get(L);return E||(E=Ba(),we.current.set(L,E)),E};async function gL(){if(!(!h||Ye.current||!Lo)){Ye.current=!0,Oe("submitting"),ge("");try{let L=await yS({month:a,clientMutationId:xh(`generate:${a}`)});if(we.current.delete(`generate:${a}`),Oe("idle"),Rt.current!==ce)return;he(L),ye(!1),(L.status==="success"||L.status==="error"&&!L.retryAt)&&await Zr(!0)}catch(L){if(Rt.current!==ce){Oe("idle");return}ge(`\u751F\u6210\u8BF7\u6C42\u672A\u786E\u8BA4\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u6216\u91CD\u8BD5\uFF1A${yt(L)}`),Oe("error")}finally{Ye.current=!1}}}async function yL(){if(!(!g||!c||Ye.current||Fe.size)){if(gi!==c.lines.length){J("pending"),ht(1),O("\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE");return}Ye.current=!0,S("submitting"),O("");try{let L=await CS({scope:r,month:a,building:b,expectedVersion:c.version,clientMutationId:xh(`finish:${ce}:${c.version}`)}),E={...c,...L};H.current.set(ce,E),Rt.current===ce&&(m(E),S("ready"))}catch(L){Rt.current===ce&&(O(yt(L)),S("error"))}finally{Ye.current=!1}}}let Nt=Fe.size>0||w==="submitting"||F==="submitting",Sh=ko(f,"export",c?.lines||[]),Lh=!!(c&&c.month===a&&c.building===b&&c.scope===r&&c.lines.length&&t.includes(b)&&ko(f,"read",c.lines)&&Sh);async function vL(){if(!Lh||!c||M.current||Nt||w==="loading")return;M.current=!0,X(!0),z(null);let L=ce;try{let[E,{downloadStocktakeExport:N}]=await Promise.all([gS(a,b,r),import("./chunks/inventory-stocktake.export-XWAC5CGJ.mjs")]);if(!G.current||Rt.current!==L)return;if(!E||E.month!==a||E.building!==b||E.scope!==r)throw new Error("\u5BFC\u51FA\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u6216\u697C\u680B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5");let re=N(E);z({error:!1,text:`\u5DF2\u751F\u6210 ${b}${pi}\u8868\u683C\uFF0C\u5171 ${re} \u6761\u8BB0\u5F55`})}catch(E){G.current&&Rt.current===L&&z({error:!0,text:`\u5BFC\u51FA\u5931\u8D25\uFF1A${yt(E)}`})}finally{M.current=!1,G.current&&X(!1)}}let Ss=q?.month===a&&(q.status==="queued"||q.status==="running"),Ls=q?.month===a?q.buildings.filter(L=>L.status==="error")||[]:[],Ch=mi?.lines.filter(L=>L.actualQuantity!==null&&L.actualQuantity!==L.inventory.quantity).length||0,Ih=c?[c.createdAt,c.completedAt||"",...c.lines.map(L=>L.updatedAt)].sort().at(-1):null;return(0,T.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,T.jsx)(fS,{title:pi,updatedAt:Ih?new Date(Ih).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"\u2014",actions:(0,T.jsxs)(Z,{"aria-label":"\u8FD4\u56DE\u706F\u5854\u5DE5\u4F5C\u53F0",variant:"outline",disabled:Nt,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:e,children:[(0,T.jsx)(Xl,{className:"h-4 w-4"}),"\u8FD4\u56DE\u5DE5\u4F5C\u53F0"]})}),(0,T.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[d==="unverified-ledger"&&(0,T.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"\u5386\u53F2\u76D8\u70B9\u53EA\u8BFB\uFF0C\u5C1A\u672A\u6838\u9A8C\u63A5\u7BA1"}),(0,T.jsxs)(Rp,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,T.jsxs)(Ep,{className:"stocktake-command border-b border-blue-100",children:[(0,T.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"\u76D8\u70B9\u9875\u9762",children:["sample","review"].map(L=>(0,T.jsx)(Z,{variant:r===L?"secondary":"ghost","aria-current":r===L?"page":void 0,disabled:Nt,onClick:()=>{L!==r&&(m(null),S("loading"),n(L))},children:L==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8"},L))}),(0,T.jsxs)("div",{className:"stocktake-title",children:[(0,T.jsxs)("div",{className:"stocktake-title-left",children:[(0,T.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,T.jsx)(rr,{className:"h-5 w-5 text-blue-600"}),pi,"\u6E05\u5355"]}),c?.status==="completed"&&(0,T.jsx)(Vr,{variant:"secondary",children:"\u5DF2\u5B8C\u6210"})]}),(0,T.jsxs)("div",{className:"stocktake-command-actions",children:[Sh&&(0,T.jsxs)(Z,{variant:"outline",size:"sm",disabled:!Lh||P||Nt||w==="loading",onClick:()=>void vL(),title:"\u5BFC\u51FA\u5F53\u524D\u697C\u680B\u5168\u90E8\u5DF2\u4FDD\u5B58\u8BB0\u5F55\uFF0C\u4E0D\u53D7\u7B5B\u9009\u548C\u5206\u9875\u5F71\u54CD",children:[P?(0,T.jsx)(Qt,{className:"h-4 w-4 animate-spin"}):(0,T.jsx)(Wl,{className:"h-4 w-4"}),P?"\u5BFC\u51FA\u4E2D\u2026":`\u5BFC\u51FA${b}\u5168\u90E8\u8BB0\u5F55`]}),(0,T.jsx)(tL,{label:"\u76D8\u70B9\u6708\u4EFD",month:a,disabled:Nt,onChange:L=>{o(L),ht(1),J("all")}}),(0,T.jsxs)(Z,{variant:"outline",size:"sm",disabled:Nt||w==="loading",onClick:()=>{ui(L=>L+1),fi&&(jc.current=cr,Vc(L=>L+1)),Zr(!0)},"aria-label":"\u5237\u65B0\u76D8\u70B9\u72B6\u6001",children:[(0,T.jsx)(Jl,{className:"h-4 w-4"}),"\u5237\u65B0"]}),Lo&&h&&(0,T.jsxs)(Z,{size:"sm",disabled:Nt||Ss||w==="loading",onClick:()=>void gL(),children:[(0,T.jsx)(Zl,{className:"h-4 w-4"}),F==="submitting"?"\u63D0\u4EA4\u4E2D\u2026":Ss?"\u751F\u6210\u4E2D":"\u751F\u6210\u672C\u6708\u6E05\u5355"]})]})]}),(0,T.jsx)("nav",{className:"stocktake-building-nav","aria-label":"\u76D8\u70B9\u697C\u680B",children:t.map(L=>{let E=H.current.get(`${r}:${a}:${L}`),N=y?.month===a?y.buildings.find(gt=>gt.building===L):null,re=r==="review"?N?.review:N,de=E?.lines.length??re?.total??0,ve=E?.lines.filter(gt=>gt.status==="confirmed").length??re?.confirmed??0;return(0,T.jsxs)(Z,{disabled:Nt,"aria-pressed":L===b,variant:"ghost",onClick:()=>{l(L),ht(1),J("all")},children:[L,(0,T.jsx)("span",{children:re?.status==="not_started"&&!E?"\u672A\u751F\u6210":`${ve}/${de}`})]},L)})})]}),(F==="submitting"||Ss||Ls.length>0||le||q?.month===a&&q.status==="success")&&(0,T.jsxs)("div",{className:`stocktake-generation ${Ls.length||le?"stocktake-generation-error":""}`,role:Ls.length||le?"alert":"status",children:[F==="submitting"?(0,T.jsxs)(T.Fragment,{children:[(0,T.jsx)(Qt,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u63D0\u4EA4\u751F\u6210\u4EFB\u52A1\u2026"]}):le?(0,T.jsx)("span",{children:le}):Ss?(0,T.jsxs)(T.Fragment,{children:[(0,T.jsx)(Qt,{className:`h-4 w-4 ${te?"":"animate-spin"}`}),(0,T.jsx)("span",{children:te?"\u540E\u53F0\u4ECD\u5728\u751F\u6210\uFF0C\u53EF\u79BB\u5F00\u9875\u9762":`\u6B63\u5728\u751F\u6210 \xB7 ${q?.buildings.filter(L=>L.status==="done").length||0}/${q?.buildings.length||0} \u680B`})]}):Ls.length?(0,T.jsxs)("span",{children:[Ah(Ls),q?.retryAt?" \xB7 \u5C06\u81EA\u52A8\u91CD\u8BD5":""]}):(0,T.jsx)("span",{children:"\u672C\u6708\u6E05\u5355\u5DF2\u751F\u6210"}),te&&(0,T.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>void Zr(!0),children:"\u67E5\u770B\u8FDB\u5EA6"})]}),pe&&(0,T.jsx)("div",{className:pe.error?"stocktake-error":"stocktake-generation",role:pe.error?"alert":"status",children:pe.text}),I&&(0,T.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,T.jsx)("span",{children:I}),(0,T.jsx)(Z,{size:"sm",variant:"outline",disabled:Nt,onClick:()=>void Zr(!0),children:"\u91CD\u65B0\u52A0\u8F7D"})]}),w==="loading"&&(0,T.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,T.jsx)(Qt,{className:"animate-spin"}),"\u52A0\u8F7D\u4E2D"]}),w!=="loading"&&!c&&w!=="error"&&(0,T.jsxs)("div",{className:"stocktake-empty",children:[(0,T.jsx)(rr,{className:"h-7 w-7 text-slate-300"}),(0,T.jsxs)("span",{children:[b," \xB7"," ",Ss?"\u6E05\u5355\u751F\u6210\u4E2D":Lo?"\u5C1A\u672A\u751F\u6210\u76D8\u70B9\u6E05\u5355":"\u672C\u6708\u6682\u65E0\u76D8\u70B9\u660E\u7EC6"]})]}),c&&c.scope===r&&c.month===a&&c.building===b&&(0,T.jsxs)("section",{"aria-busy":bh,className:"stocktake-list",children:[c.bulkTask&&(0,T.jsx)("div",{className:"stocktake-generation",role:c.bulkTask.status==="error"?"alert":"status",children:c.bulkTask.status==="error"?c.bulkTask.error:"\u6279\u91CF\u786E\u8BA4\u5904\u7406\u4E2D\uFF0C\u8349\u7A3F\u5DF2\u4FDD\u7559"}),!p&&(ii||gh>0)&&(0,T.jsxs)("div",{className:"stocktake-generation",role:ii||Ve?.error?"alert":"status",children:[(0,T.jsx)("span",{children:Ve?.workerEnabled===!1?"\u98DE\u4E66\u7ED3\u679C\u540C\u6B65\u672A\u542F\u7528":ii||(Ve?.error?`\u98DE\u4E66\u540C\u6B65\u5931\u8D25 ${Ve.error} \u9879 \xB7 ${Ve.message}`:Ve&&Ve.pending+Ve.syncing>0?`\u98DE\u4E66\u540C\u6B65\u4E2D \xB7 \u5DF2\u540C\u6B65 ${Ve.success}/${gh}`:"\u98DE\u4E66\u5DF2\u540C\u6B65")}),k&&Ve?.workerEnabled!==!1&&!!Ve?.error&&(0,T.jsx)(Z,{size:"sm",variant:"outline",disabled:fh||!k,onClick:()=>void dL(),children:fh?"\u63D0\u4EA4\u4E2D\u2026":"\u91CD\u8BD5\u540C\u6B65"}),ii&&!Ve?.error&&(0,T.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>ui(L=>L+1),children:"\u91CD\u65B0\u67E5\u8BE2\u540C\u6B65\u72B6\u6001"})]}),(0,T.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,T.jsxs)("div",{className:"stocktake-list-title",children:[b,pi,"\u6E05\u5355",(0,T.jsxs)("span",{className:"stocktake-progress",children:["\u5DF2\u76D8 ",(0,T.jsx)("b",{children:gi})," / ",c.lines.length]}),(0,T.jsxs)("span",{className:"stocktake-progress",children:["\u5F85\u76D8 ",(0,T.jsx)("b",{children:c.lines.length-gi})]}),(0,T.jsxs)("span",{className:`stocktake-progress ${Ch?"stocktake-difference":""}`,children:["\u5DEE\u5F02 ",(0,T.jsx)("b",{children:Ch})]}),bh&&(0,T.jsx)(Qt,{"aria-label":"\u7B5B\u9009\u4E2D",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,T.jsxs)("div",{className:"stocktake-toolbar",children:[(0,T.jsx)("div",{className:"stocktake-filter","aria-label":"\u76D8\u70B9\u72B6\u6001",children:[["all","\u5168\u90E8"],["pending","\u5F85\u76D8"],["confirmed","\u5DF2\u76D8"],["difference","\u5DEE\u5F02"],["surplus","\u76D8\u76C8"],["shortage","\u76D8\u4E8F"],["matched","\u4E00\u81F4"]].map(([L,E])=>(0,T.jsx)(Z,{size:"sm",variant:Q===L?"secondary":"ghost","aria-pressed":Q===L,onClick:()=>{J(L),ht(1)},children:E},L))}),r==="review"&&g&&Lo&&c.status==="open"&&(0,T.jsx)(Z,{size:"sm",disabled:Nt||gi===c.lines.length,onClick:()=>xt(!0),children:c.bulkTask&&["queued","running"].includes(c.bulkTask.status)?"\u67E5\u770B\u5904\u7406\u7ED3\u679C":"\u4E00\u952E\u786E\u8BA4"}),r==="review"&&C&&Lo&&c.latestBulk?.status==="confirmed"&&(0,T.jsx)(Z,{size:"sm",variant:"outline",disabled:Nt,onClick:()=>Fc(!0),children:"\u4E00\u952E\u64A4\u9500"}),(0,T.jsxs)("div",{className:"stocktake-search",children:[(0,T.jsx)(ei,{"aria-hidden":"true"}),(0,T.jsx)(Da,{"aria-label":"\u67E5\u627E\u76D8\u70B9\u6761\u76EE",placeholder:"\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u5E93\u4F4D",value:pt,onChange:L=>{qt(L.target.value),ht(1)}})]})]})]}),c.shortfall>0&&(0,T.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["\u968F\u673A\u5019\u9009\u4E0D\u8DB3 ",c.shortfall," \u9879\uFF0C\u8FD1\u671F\u5DF2\u76D8\u6761\u76EE\u672A\u91CD\u590D\u62BD\u53D6\u3002"]}),Lo&&c.status!=="completed"&&Wa(f,"update")&&(0,T.jsx)("p",{className:"stocktake-photo-hint",children:"\u53EF\u5C06\u7167\u7247\u62D6\u5230\u5BF9\u5E94\u8BB0\u5F55\uFF0C\u6216\u9009\u4E2D\u8BB0\u5F55\u540E\u6309 Ctrl+V \u7C98\u8D34\u3002"}),dr?.unavailable&&(0,T.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"\u53F0\u8D26\u6682\u672A\u66F4\u65B0\uFF0C\u663E\u793A\u6700\u8FD1\u53EF\u7528\u7684\u6570\u91CF\u3002"}),!dr?.unavailable&&!!dr?.value?.unavailable&&(0,T.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[dr.value.unavailable," \u9879\u6682\u672A\u53D6\u5F97\u53EF\u7528\u7684\u5269\u4F59\u5E93\u5B58\uFF0C\u8BF7\u6838\u5BF9\u5E93\u5B58\u6761\u76EE\u6216\u5355\u4F4D\u3002"]}),(0,T.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,T.jsx)("span",{children:"\u7269\u54C1 / \u7C7B\u522B\u53F7"}),(0,T.jsx)("span",{className:"stocktake-location",children:"\u5E93\u4F4D"}),(0,T.jsx)("span",{children:"\u6765\u6E90"}),(0,T.jsx)("span",{className:"stocktake-number",children:"\u53F0\u8D26\u6570\u91CF"}),(0,T.jsx)("span",{children:"\u5B9E\u76D8\u6570\u91CF"}),(0,T.jsx)("span",{className:"stocktake-number",children:"\u5DEE\u5F02"}),(0,T.jsx)("span",{children:"\u786E\u8BA4\u4EBA"}),(0,T.jsx)("span",{className:"stocktake-action-head",children:"\u64CD\u4F5C"})]}),hL.map(L=>(0,T.jsxs)("section",{"aria-label":`${L.name}\u76D8\u70B9\u5206\u7EC4`,children:[(0,T.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,T.jsx)("span",{children:L.name}),(0,T.jsxs)("small",{children:["\u5DF2\u76D8 ",L.confirmed," / ",L.total]})]}),L.lines.map(E=>{let N=cL.get(E.inventory.recordId);return(0,T.jsx)(eL,{line:E,scope:r,month:a,syncState:N?.[1]===E.version?N[2]:void 0,syncWorkerEnabled:Ve?.workerEnabled!==!1&&!p,readOnly:!Lo||c.status==="completed"||!!(c.bulkTask&&["queued","running"].includes(c.bulkTask.status))||w==="submitting",searchPeople:yh,onSaved:fL,onPhotoSaved:mL,onBusy:pL,drafts:u},`${r}:${c.month}:${c.building}:${E.inventory.recordId}:${E.inventory.unit}:${E.lastUndoneAt||""}`)})]},L.name)),!xs.length&&(0,T.jsx)("div",{className:"stocktake-empty",children:c.lines.length?"\u6682\u65E0\u5339\u914D\u6761\u76EE":"\u672C\u697C\u672C\u6708\u65E0\u5F85\u76D8\u6761\u76EE"}),(0,T.jsxs)("div",{className:"stocktake-footer",children:[(0,T.jsxs)("span",{children:["\u7B2C ",fr," / ",Qc," \u9875 \xB7 \u5171 ",xs.length," \u9879"]}),(0,T.jsxs)("div",{children:[(0,T.jsx)(Z,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0A\u4E00\u9875",disabled:fr<=1||Nt,onClick:()=>ht(fr-1),children:(0,T.jsx)(Ur,{})}),(0,T.jsx)(Z,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0B\u4E00\u9875",disabled:fr>=Qc||Nt,onClick:()=>ht(fr+1),children:(0,T.jsx)(zr,{})}),g&&(0,T.jsx)(Z,{disabled:!Lo||Nt||c.status==="completed",onClick:()=>void yL(),children:c.status==="completed"?"\u5DF2\u5B8C\u6210":w==="submitting"?"\u4FDD\u5B58\u4E2D\u2026":"\u5B8C\u6210\u672C\u697C\u76D8\u70B9"})]})]})]})]})]}),r==="review"&&c?.scope===r&&c.month===a&&c.building===b&&(0,T.jsx)(aL,{open:Kr,onOpenChange:xt,sheet:mi||c,drafts:u,searchPeople:yh,onSubmitting:L=>{Rt.current===ce&&S(L?"submitting":"ready")},onAccepted:L=>{let E={...c,bulkTask:L};H.current.set(ce,E),Rt.current===ce&&m(E)},onSaved:L=>{H.current.set(ce,L),Rt.current===ce&&(ci.current=Date.now()+3e3,m(L),O(""))}},ce),r==="review"&&c?.scope===r&&c.month===a&&c.building===b&&(0,T.jsx)(oL,{open:$t,onOpenChange:Fc,sheet:c,onSubmitting:L=>{Rt.current===ce&&S(L?"submitting":"ready")},onSaved:L=>{let E=new Set(c.lines.filter(N=>N.status==="confirmed").map(N=>N.inventory.recordId));L.lines.filter(N=>N.status==="draft"&&E.has(N.inventory.recordId)).forEach(N=>u.delete(`review:${a}:${b}:${N.inventory.recordId}`)),H.current.set(ce,L),Rt.current===ce&&(m(L),O(""))}},`undo:${ce}`)]})}var sL=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`;var Ie=R(ee(),1);function rE(e){let t=e?.principal;if(!t?.accountId||!t.role||!t.effectiveAuthorization||!Array.isArray(e.allowedBuildings)||e.allowedBuildings.some(s=>!Ju.includes(s)))throw new Error("\u706F\u5854\u672A\u8FD4\u56DE\u6709\u6548\u7684\u76D8\u70B9\u8D26\u53F7\u6216\u697C\u680B\u8303\u56F4");let a=[...new Set(e.allowedBuildings)];if(!Wa(t,"read"))throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u67E5\u770B\u6743\u9650");if(!a.length)throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u53EF\u76D8\u70B9\u7684\u697C\u680B");let{mode:o,readOnlyReason:r}=e;return{principal:{...t,stocktakeReadOnly:o!=="active"&&o!=="fixture"||r==="unverified-ledger"},allowedBuildings:a,mode:o,readOnlyReason:r,historyMissing:e.historyMissing===!0,historyRestoring:e.historyRestoring===!0,canImportHistory:o==="readonly"&&e.canImportHistory===!0}}function nE({canImport:e,reload:t}){let[a,o]=(0,Je.useState)(null),[r,n]=(0,Je.useState)(""),[s,l]=(0,Je.useState)(!1),i=(0,Je.useRef)(null);(0,Je.useEffect)(()=>()=>i.current?.abort(),[]);async function u(){if(!e||!a||i.current)return;let d=new AbortController;i.current=d,l(!0),n("");try{await Ma.post("/api/inventory-management/stocktake/history-snapshot",a,{headers:{"Content-Type":"application/octet-stream"},signal:d.signal,timeout:9e4}),d.signal.aborted||await t(!0)}catch(f){if(d.signal.aborted)return;let p=f?.response,h=p?.data?.message;n(typeof h=="string"&&h?h:"\u672A\u80FD\u786E\u8BA4\u4E0A\u4F20\u7ED3\u679C\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u540E\u91CD\u8BD5"),p?.status===403&&await t()}finally{i.current=null,d.signal.aborted||l(!1)}}return(0,Ie.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,Ie.jsx)("h2",{className:"font-semibold",children:"\u76D8\u70B9\u5386\u53F2\u5FEB\u7167\u5C1A\u672A\u5B89\u88C5"}),e?(0,Ie.jsxs)(Ie.Fragment,{children:[(0,Ie.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,Ie.jsx)("span",{children:"\u9009\u62E9\u672A\u7ECF\u538B\u7F29\u7684\u539F\u59CB JSON \u5FEB\u7167\uFF08\u539F\u540D inventory-stocktake-ledger.json\uFF09"}),(0,Ie.jsx)(Da,{type:"file",accept:".json,application/json",disabled:s,onChange:d=>{o(d.currentTarget.files?.[0]??null),n("")}})]}),(0,Ie.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u4EC5\u63A5\u53D7\u4E0E\u5168\u666F\u505C\u5199\u65F6\u6838\u9A8C\u7ED3\u679C\u4E00\u81F4\u7684\u5FEB\u7167\u3002"})]}):(0,Ie.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u7BA1\u7406\u5458\u5B89\u88C5\u540E\uFF0C\u8BF7\u5237\u65B0\u67E5\u770B\u76D8\u70B9\u8BB0\u5F55\u3002"}),r&&(0,Ie.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:r}),(0,Ie.jsxs)("div",{className:"flex flex-wrap gap-2",children:[e&&(0,Ie.jsx)(Z,{type:"button",size:"sm",disabled:!a||s,onClick:u,children:s?"\u6B63\u5728\u4E0A\u4F20\u2026":"\u4E0A\u4F20\u5386\u53F2\u5FEB\u7167"}),(0,Ie.jsx)(Z,{type:"button",size:"sm",variant:"outline",disabled:s,onClick:()=>void t(),children:"\u5237\u65B0\u72B6\u6001"})]})]})}function sE({options:e,session:t}){let[a,o]=(0,Je.useState)(e.readUrl);(0,Je.useEffect)(()=>{let y=()=>o(e.readUrl());return window.addEventListener("popstate",y),()=>window.removeEventListener("popstate",y)},[e]);let r=(0,Je.useMemo)(()=>new URL(a,window.location.origin),[a]),n=r.searchParams.get("scope"),s=n==="review"?"review":"sample",l=r.searchParams.get("month"),i=ki(l),u=r.searchParams.get("building"),d=u&&t.allowedBuildings.includes(u)?u:t.allowedBuildings[0],f=r.searchParams.get("filter"),[p]=(0,Je.useState)(()=>new ct(t.principal,t.principal.stocktakeReadOnly?null:void 0));(0,Je.useEffect)(()=>{function y(x){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...p.values()].some(c=>c.dirty)&&(x.preventDefault(),x.returnValue="")}return window.addEventListener("beforeunload",y),()=>window.removeEventListener("beforeunload",y)},[p]);function h(y,x=!1){let c=new URL(e.readUrl(),window.location.origin);c.searchParams.set("scope",s==="sample"?"focus":"review"),c.searchParams.set("month",i),c.searchParams.set("building",d),c.searchParams.delete("filter");for(let[m,g]of Object.entries(y))c.searchParams.set(m,g);e.navigate("/stocktake?"+c.searchParams.toString(),x),o(e.readUrl())}let b=u!==null&&!t.allowedBuildings.includes(u)?"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u67E5\u770B\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u697C\u680B":l!==null&&l!==i?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u6708\u4EFD\u65E0\u6548":n!==null&&!["sample","focus","review"].includes(n)?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u7C7B\u578B\u65E0\u6548":"";return b?(0,Ie.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,Ie.jsx)("p",{role:"alert",children:b}),(0,Ie.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>h({},!0),children:["\u6253\u5F00",i," \xB7 ",d,s==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8"]})]}):(0,Ie.jsx)(qm.Provider,{value:t.principal,children:(0,Ie.jsx)(ch,{month:i,scope:s,initialBuilding:d,initialFilter:f,allowedBuildings:t.allowedBuildings,drafts:p,onBack:e.onBack,readOnlyReason:t.readOnlyReason,onBuildingChange:y=>h({building:y}),onMonthChange:y=>h({month:y}),onScopeChange:y=>h({scope:y==="sample"?"focus":"review"})})})}function lE({options:e}){let[t,a]=(0,Je.useState)(null),[o,r]=(0,Je.useState)(""),n=(0,Je.useRef)(null),s=(0,Je.useCallback)(async(i=!1)=>{n.current?.abort();let u=new AbortController;n.current=u,i&&a(null);try{let{data:d}=await Ma.get("/api/inventory-management/stocktake/session",{signal:u.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(u.signal.aborted)return;let f=rE(d);a(f),r("")}catch(d){if(u.signal.aborted)return;a(null);let f=d?.response?.status;r(f===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":f===403?"\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u6743\u9650":d instanceof Error&&!f&&!("isAxiosError"in d)?d.message:"\u76D8\u70B9\u8EAB\u4EFD\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5")}},[]);if((0,Je.useEffect)(()=>{s(!0);let i=()=>{document.visibilityState!=="hidden"&&s()},u=d=>{n.current?.abort(),a(null),r(d.detail===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u8BFB\u53D6\u8BE5\u76D8\u70B9\u8303\u56F4")};return window.addEventListener("focus",i),window.addEventListener("pageshow",i),document.addEventListener("visibilitychange",i),window.addEventListener("lighthouse-stocktake-access",u),()=>{n.current?.abort(),window.removeEventListener("focus",i),window.removeEventListener("pageshow",i),document.removeEventListener("visibilitychange",i),window.removeEventListener("lighthouse-stocktake-access",u)}},[s]),(0,Je.useEffect)(()=>{if(!t?.historyRestoring)return;let i=window.setTimeout(()=>void s(),1200);return()=>window.clearTimeout(i)},[t,s]),!t)return(0,Ie.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:o?"alert":"status",children:[o||"\u6B63\u5728\u6838\u5BF9\u76D8\u70B9\u6743\u9650\u2026"," ",o&&(0,Ie.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void s(!0),children:"\u91CD\u65B0\u8BFB\u53D6"})]});let l=AS(t.principal)+JSON.stringify([t.allowedBuildings,t.principal.stocktakeReadOnly]);return t.historyRestoring?(0,Ie.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"\u6B63\u5728\u63A5\u5165\u5168\u666F\u76D8\u70B9\u5386\u53F2\u2026"}):t.historyMissing?(0,Ie.jsx)(nE,{canImport:t.canImportHistory===!0,reload:s},l+t.canImportHistory):(0,Ie.jsx)(sE,{options:e,session:t},l)}function EN(e,t){let a=document.createElement("style");a.textContent=sL;let o=document.createElement("div");o.className="lh-stocktake";let r=document.createElement("div");r.className="lh-stocktake",e.append(a,o),document.body.append(r);let n=(0,lL.createRoot)(o);return n.render((0,Ie.jsx)(wl.Provider,{value:r,children:(0,Ie.jsx)(lE,{options:t})})),()=>{n.unmount(),r.remove(),a.remove(),o.remove()}}export{EN as mountStocktake};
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
