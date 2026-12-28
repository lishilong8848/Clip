import{b as Xa,c as IL,d as M,e as no,f as Nh,g as Uh,h as qh,i as zh,j as Eu,k as fd,l as md,m as _h,n as Du,o as Hh,p as pd,q as Mu,r as Fh,s as Gh,t as Ou,u as Vh,v as jh,w as Xh,x as Qh,y as Wh,z as $e}from"./chunks/chunk-MAUTU5AG.mjs";var lg=Xa(te=>{"use strict";var kd=Symbol.for("react.transitional.element"),wL=Symbol.for("react.portal"),RL=Symbol.for("react.fragment"),AL=Symbol.for("react.strict_mode"),TL=Symbol.for("react.profiler"),EL=Symbol.for("react.consumer"),DL=Symbol.for("react.context"),ML=Symbol.for("react.forward_ref"),OL=Symbol.for("react.suspense"),BL=Symbol.for("react.memo"),$h=Symbol.for("react.lazy"),PL=Symbol.for("react.activity"),Yh=Symbol.iterator;function NL(e){return e===null||typeof e!="object"?null:(e=Yh&&e[Yh]||e["@@iterator"],typeof e=="function"?e:null)}var eg={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},tg=Object.assign,ag={};function kl(e,t,a){this.props=e,this.context=t,this.refs=ag,this.updater=a||eg}kl.prototype.isReactComponent={};kl.prototype.setState=function(e,t){if(typeof e!="object"&&typeof e!="function"&&e!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,e,t,"setState")};kl.prototype.forceUpdate=function(e){this.updater.enqueueForceUpdate(this,e,"forceUpdate")};function og(){}og.prototype=kl.prototype;function yd(e,t,a){this.props=e,this.context=t,this.refs=ag,this.updater=a||eg}var vd=yd.prototype=new og;vd.constructor=yd;tg(vd,kl.prototype);vd.isPureReactComponent=!0;var Kh=Array.isArray;function gd(){}var Oe={H:null,A:null,T:null,S:null},rg=Object.prototype.hasOwnProperty;function bd(e,t,a){var o=a.ref;return{$$typeof:kd,type:e,key:t,ref:o!==void 0?o:null,props:a}}function UL(e,t){return bd(e.type,t,e.props)}function xd(e){return typeof e=="object"&&e!==null&&e.$$typeof===kd}function qL(e){var t={"=":"=0",":":"=2"};return"$"+e.replace(/[=:]/g,function(a){return t[a]})}var Zh=/\/+/g;function hd(e,t){return typeof e=="object"&&e!==null&&e.key!=null?qL(""+e.key):t.toString(36)}function zL(e){switch(e.status){case"fulfilled":return e.value;case"rejected":throw e.reason;default:switch(typeof e.status=="string"?e.then(gd,gd):(e.status="pending",e.then(function(t){e.status==="pending"&&(e.status="fulfilled",e.value=t)},function(t){e.status==="pending"&&(e.status="rejected",e.reason=t)})),e.status){case"fulfilled":return e.value;case"rejected":throw e.reason}}throw e}function gl(e,t,a,o,r){var l=typeof e;(l==="undefined"||l==="boolean")&&(e=null);var n=!1;if(e===null)n=!0;else switch(l){case"bigint":case"string":case"number":n=!0;break;case"object":switch(e.$$typeof){case kd:case wL:n=!0;break;case $h:return n=e._init,gl(n(e._payload),t,a,o,r)}}if(n)return r=r(e),n=o===""?"."+hd(e,0):o,Kh(r)?(a="",n!=null&&(a=n.replace(Zh,"$&/")+"/"),gl(r,t,a,"",function(i){return i})):r!=null&&(xd(r)&&(r=UL(r,a+(r.key==null||e&&e.key===r.key?"":(""+r.key).replace(Zh,"$&/")+"/")+n)),t.push(r)),1;n=0;var s=o===""?".":o+":";if(Kh(e))for(var u=0;u<e.length;u++)o=e[u],l=s+hd(o,u),n+=gl(o,t,a,l,r);else if(u=NL(e),typeof u=="function")for(e=u.call(e),u=0;!(o=e.next()).done;)o=o.value,l=s+hd(o,u++),n+=gl(o,t,a,l,r);else if(l==="object"){if(typeof e.then=="function")return gl(zL(e),t,a,o,r);throw t=String(e),Error("Objects are not valid as a React child (found: "+(t==="[object Object]"?"object with keys {"+Object.keys(e).join(", ")+"}":t)+"). If you meant to render a collection of children, use an array instead.")}return n}function Bu(e,t,a){if(e==null)return e;var o=[],r=0;return gl(e,o,"","",function(l){return t.call(a,l,r++)}),o}function _L(e){if(e._status===-1){var t=e._result;t=t(),t.then(function(a){(e._status===0||e._status===-1)&&(e._status=1,e._result=a)},function(a){(e._status===0||e._status===-1)&&(e._status=2,e._result=a)}),e._status===-1&&(e._status=0,e._result=t)}if(e._status===1)return e._result.default;throw e._result}var Jh=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},HL={map:Bu,forEach:function(e,t,a){Bu(e,function(){t.apply(this,arguments)},a)},count:function(e){var t=0;return Bu(e,function(){t++}),t},toArray:function(e){return Bu(e,function(t){return t})||[]},only:function(e){if(!xd(e))throw Error("React.Children.only expected to receive a single React element child.");return e}};te.Activity=PL;te.Children=HL;te.Component=kl;te.Fragment=RL;te.Profiler=TL;te.PureComponent=yd;te.StrictMode=AL;te.Suspense=OL;te.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Oe;te.__COMPILER_RUNTIME={__proto__:null,c:function(e){return Oe.H.useMemoCache(e)}};te.cache=function(e){return function(){return e.apply(null,arguments)}};te.cacheSignal=function(){return null};te.cloneElement=function(e,t,a){if(e==null)throw Error("The argument must be a React element, but you passed "+e+".");var o=tg({},e.props),r=e.key;if(t!=null)for(l in t.key!==void 0&&(r=""+t.key),t)!rg.call(t,l)||l==="key"||l==="__self"||l==="__source"||l==="ref"&&t.ref===void 0||(o[l]=t[l]);var l=arguments.length-2;if(l===1)o.children=a;else if(1<l){for(var n=Array(l),s=0;s<l;s++)n[s]=arguments[s+2];o.children=n}return bd(e.type,r,o)};te.createContext=function(e){return e={$$typeof:DL,_currentValue:e,_currentValue2:e,_threadCount:0,Provider:null,Consumer:null},e.Provider=e,e.Consumer={$$typeof:EL,_context:e},e};te.createElement=function(e,t,a){var o,r={},l=null;if(t!=null)for(o in t.key!==void 0&&(l=""+t.key),t)rg.call(t,o)&&o!=="key"&&o!=="__self"&&o!=="__source"&&(r[o]=t[o]);var n=arguments.length-2;if(n===1)r.children=a;else if(1<n){for(var s=Array(n),u=0;u<n;u++)s[u]=arguments[u+2];r.children=s}if(e&&e.defaultProps)for(o in n=e.defaultProps,n)r[o]===void 0&&(r[o]=n[o]);return bd(e,l,r)};te.createRef=function(){return{current:null}};te.forwardRef=function(e){return{$$typeof:ML,render:e}};te.isValidElement=xd;te.lazy=function(e){return{$$typeof:$h,_payload:{_status:-1,_result:e},_init:_L}};te.memo=function(e,t){return{$$typeof:BL,type:e,compare:t===void 0?null:t}};te.startTransition=function(e){var t=Oe.T,a={};Oe.T=a;try{var o=e(),r=Oe.S;r!==null&&r(a,o),typeof o=="object"&&o!==null&&typeof o.then=="function"&&o.then(gd,Jh)}catch(l){Jh(l)}finally{t!==null&&a.types!==null&&(t.types=a.types),Oe.T=t}};te.unstable_useCacheRefresh=function(){return Oe.H.useCacheRefresh()};te.use=function(e){return Oe.H.use(e)};te.useActionState=function(e,t,a){return Oe.H.useActionState(e,t,a)};te.useCallback=function(e,t){return Oe.H.useCallback(e,t)};te.useContext=function(e){return Oe.H.useContext(e)};te.useDebugValue=function(){};te.useDeferredValue=function(e,t){return Oe.H.useDeferredValue(e,t)};te.useEffect=function(e,t){return Oe.H.useEffect(e,t)};te.useEffectEvent=function(e){return Oe.H.useEffectEvent(e)};te.useId=function(){return Oe.H.useId()};te.useImperativeHandle=function(e,t,a){return Oe.H.useImperativeHandle(e,t,a)};te.useInsertionEffect=function(e,t){return Oe.H.useInsertionEffect(e,t)};te.useLayoutEffect=function(e,t){return Oe.H.useLayoutEffect(e,t)};te.useMemo=function(e,t){return Oe.H.useMemo(e,t)};te.useOptimistic=function(e,t){return Oe.H.useOptimistic(e,t)};te.useReducer=function(e,t,a){return Oe.H.useReducer(e,t,a)};te.useRef=function(e){return Oe.H.useRef(e)};te.useState=function(e){return Oe.H.useState(e)};te.useSyncExternalStore=function(e,t,a){return Oe.H.useSyncExternalStore(e,t,a)};te.useTransition=function(){return Oe.H.useTransition()};te.version="19.2.4"});var ae=Xa((uT,ng)=>{"use strict";ng.exports=lg()});var gg=Xa(He=>{"use strict";function Id(e,t){var a=e.length;e.push(t);e:for(;0<a;){var o=a-1>>>1,r=e[o];if(0<Pu(r,t))e[o]=t,e[a]=r,a=o;else break e}}function Qa(e){return e.length===0?null:e[0]}function Uu(e){if(e.length===0)return null;var t=e[0],a=e.pop();if(a!==t){e[0]=a;e:for(var o=0,r=e.length,l=r>>>1;o<l;){var n=2*(o+1)-1,s=e[n],u=n+1,i=e[u];if(0>Pu(s,a))u<r&&0>Pu(i,s)?(e[o]=i,e[u]=a,o=u):(e[o]=s,e[n]=a,o=n);else if(u<r&&0>Pu(i,a))e[o]=i,e[u]=a,o=u;else break e}}return t}function Pu(e,t){var a=e.sortIndex-t.sortIndex;return a!==0?a:e.id-t.id}He.unstable_now=void 0;typeof performance=="object"&&typeof performance.now=="function"?(sg=performance,He.unstable_now=function(){return sg.now()}):(Sd=Date,ug=Sd.now(),He.unstable_now=function(){return Sd.now()-ug});var sg,Sd,ug,so=[],Oo=[],FL=1,va=null,Nt=3,wd=!1,Nn=!1,Un=!1,Rd=!1,dg=typeof setTimeout=="function"?setTimeout:null,fg=typeof clearTimeout=="function"?clearTimeout:null,ig=typeof setImmediate<"u"?setImmediate:null;function Nu(e){for(var t=Qa(Oo);t!==null;){if(t.callback===null)Uu(Oo);else if(t.startTime<=e)Uu(Oo),t.sortIndex=t.expirationTime,Id(so,t);else break;t=Qa(Oo)}}function Ad(e){if(Un=!1,Nu(e),!Nn)if(Qa(so)!==null)Nn=!0,vl||(vl=!0,yl());else{var t=Qa(Oo);t!==null&&Td(Ad,t.startTime-e)}}var vl=!1,qn=-1,mg=5,pg=-1;function hg(){return Rd?!0:!(He.unstable_now()-pg<mg)}function Ld(){if(Rd=!1,vl){var e=He.unstable_now();pg=e;var t=!0;try{e:{Nn=!1,Un&&(Un=!1,fg(qn),qn=-1),wd=!0;var a=Nt;try{t:{for(Nu(e),va=Qa(so);va!==null&&!(va.expirationTime>e&&hg());){var o=va.callback;if(typeof o=="function"){va.callback=null,Nt=va.priorityLevel;var r=o(va.expirationTime<=e);if(e=He.unstable_now(),typeof r=="function"){va.callback=r,Nu(e),t=!0;break t}va===Qa(so)&&Uu(so),Nu(e)}else Uu(so);va=Qa(so)}if(va!==null)t=!0;else{var l=Qa(Oo);l!==null&&Td(Ad,l.startTime-e),t=!1}}break e}finally{va=null,Nt=a,wd=!1}t=void 0}}finally{t?yl():vl=!1}}}var yl;typeof ig=="function"?yl=function(){ig(Ld)}:typeof MessageChannel<"u"?(Cd=new MessageChannel,cg=Cd.port2,Cd.port1.onmessage=Ld,yl=function(){cg.postMessage(null)}):yl=function(){dg(Ld,0)};var Cd,cg;function Td(e,t){qn=dg(function(){e(He.unstable_now())},t)}He.unstable_IdlePriority=5;He.unstable_ImmediatePriority=1;He.unstable_LowPriority=4;He.unstable_NormalPriority=3;He.unstable_Profiling=null;He.unstable_UserBlockingPriority=2;He.unstable_cancelCallback=function(e){e.callback=null};He.unstable_forceFrameRate=function(e){0>e||125<e?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):mg=0<e?Math.floor(1e3/e):5};He.unstable_getCurrentPriorityLevel=function(){return Nt};He.unstable_next=function(e){switch(Nt){case 1:case 2:case 3:var t=3;break;default:t=Nt}var a=Nt;Nt=t;try{return e()}finally{Nt=a}};He.unstable_requestPaint=function(){Rd=!0};He.unstable_runWithPriority=function(e,t){switch(e){case 1:case 2:case 3:case 4:case 5:break;default:e=3}var a=Nt;Nt=e;try{return t()}finally{Nt=a}};He.unstable_scheduleCallback=function(e,t,a){var o=He.unstable_now();switch(typeof a=="object"&&a!==null?(a=a.delay,a=typeof a=="number"&&0<a?o+a:o):a=o,e){case 1:var r=-1;break;case 2:r=250;break;case 5:r=1073741823;break;case 4:r=1e4;break;default:r=5e3}return r=a+r,e={id:FL++,callback:t,priorityLevel:e,startTime:a,expirationTime:r,sortIndex:-1},a>o?(e.sortIndex=a,Id(Oo,e),Qa(so)===null&&e===Qa(Oo)&&(Un?(fg(qn),qn=-1):Un=!0,Td(Ad,a-o))):(e.sortIndex=r,Id(so,e),Nn||wd||(Nn=!0,vl||(vl=!0,yl()))),e};He.unstable_shouldYield=hg;He.unstable_wrapCallback=function(e){var t=Nt;return function(){var a=Nt;Nt=t;try{return e.apply(this,arguments)}finally{Nt=a}}}});var yg=Xa((cT,kg)=>{"use strict";kg.exports=gg()});var bg=Xa(Gt=>{"use strict";var GL=ae();function vg(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Bo(){}var Ft={d:{f:Bo,r:function(){throw Error(vg(522))},D:Bo,C:Bo,L:Bo,m:Bo,X:Bo,S:Bo,M:Bo},p:0,findDOMNode:null},VL=Symbol.for("react.portal");function jL(e,t,a){var o=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:VL,key:o==null?null:""+o,children:e,containerInfo:t,implementation:a}}var zn=GL.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function qu(e,t){if(e==="font")return"";if(typeof t=="string")return t==="use-credentials"?t:""}Gt.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Ft;Gt.createPortal=function(e,t){var a=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!t||t.nodeType!==1&&t.nodeType!==9&&t.nodeType!==11)throw Error(vg(299));return jL(e,t,null,a)};Gt.flushSync=function(e){var t=zn.T,a=Ft.p;try{if(zn.T=null,Ft.p=2,e)return e()}finally{zn.T=t,Ft.p=a,Ft.d.f()}};Gt.preconnect=function(e,t){typeof e=="string"&&(t?(t=t.crossOrigin,t=typeof t=="string"?t==="use-credentials"?t:"":void 0):t=null,Ft.d.C(e,t))};Gt.prefetchDNS=function(e){typeof e=="string"&&Ft.d.D(e)};Gt.preinit=function(e,t){if(typeof e=="string"&&t&&typeof t.as=="string"){var a=t.as,o=qu(a,t.crossOrigin),r=typeof t.integrity=="string"?t.integrity:void 0,l=typeof t.fetchPriority=="string"?t.fetchPriority:void 0;a==="style"?Ft.d.S(e,typeof t.precedence=="string"?t.precedence:void 0,{crossOrigin:o,integrity:r,fetchPriority:l}):a==="script"&&Ft.d.X(e,{crossOrigin:o,integrity:r,fetchPriority:l,nonce:typeof t.nonce=="string"?t.nonce:void 0})}};Gt.preinitModule=function(e,t){if(typeof e=="string")if(typeof t=="object"&&t!==null){if(t.as==null||t.as==="script"){var a=qu(t.as,t.crossOrigin);Ft.d.M(e,{crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0})}}else t==null&&Ft.d.M(e)};Gt.preload=function(e,t){if(typeof e=="string"&&typeof t=="object"&&t!==null&&typeof t.as=="string"){var a=t.as,o=qu(a,t.crossOrigin);Ft.d.L(e,a,{crossOrigin:o,integrity:typeof t.integrity=="string"?t.integrity:void 0,nonce:typeof t.nonce=="string"?t.nonce:void 0,type:typeof t.type=="string"?t.type:void 0,fetchPriority:typeof t.fetchPriority=="string"?t.fetchPriority:void 0,referrerPolicy:typeof t.referrerPolicy=="string"?t.referrerPolicy:void 0,imageSrcSet:typeof t.imageSrcSet=="string"?t.imageSrcSet:void 0,imageSizes:typeof t.imageSizes=="string"?t.imageSizes:void 0,media:typeof t.media=="string"?t.media:void 0})}};Gt.preloadModule=function(e,t){if(typeof e=="string")if(t){var a=qu(t.as,t.crossOrigin);Ft.d.m(e,{as:typeof t.as=="string"&&t.as!=="script"?t.as:void 0,crossOrigin:a,integrity:typeof t.integrity=="string"?t.integrity:void 0})}else Ft.d.m(e)};Gt.requestFormReset=function(e){Ft.d.r(e)};Gt.unstable_batchedUpdates=function(e,t){return e(t)};Gt.useFormState=function(e,t,a){return zn.H.useFormState(e,t,a)};Gt.useFormStatus=function(){return zn.H.useHostTransitionStatus()};Gt.version="19.2.4"});var _n=Xa((fT,Sg)=>{"use strict";function xg(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(xg)}catch(e){console.error(e)}}xg(),Sg.exports=bg()});var Bb=Xa(ic=>{"use strict";var gt=yg(),Wk=ae(),XL=_n();function A(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var a=2;a<arguments.length;a++)t+="&args[]="+encodeURIComponent(arguments[a])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function Yk(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function ws(e){var t=e,a=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(a=t.return),e=t.return;while(e)}return t.tag===3?a:null}function Kk(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Zk(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function Lg(e){if(ws(e)!==e)throw Error(A(188))}function QL(e){var t=e.alternate;if(!t){if(t=ws(e),t===null)throw Error(A(188));return t!==e?null:e}for(var a=e,o=t;;){var r=a.return;if(r===null)break;var l=r.alternate;if(l===null){if(o=r.return,o!==null){a=o;continue}break}if(r.child===l.child){for(l=r.child;l;){if(l===a)return Lg(r),e;if(l===o)return Lg(r),t;l=l.sibling}throw Error(A(188))}if(a.return!==o.return)a=r,o=l;else{for(var n=!1,s=r.child;s;){if(s===a){n=!0,a=r,o=l;break}if(s===o){n=!0,o=r,a=l;break}s=s.sibling}if(!n){for(s=l.child;s;){if(s===a){n=!0,a=l,o=r;break}if(s===o){n=!0,o=l,a=r;break}s=s.sibling}if(!n)throw Error(A(189))}}if(a.alternate!==o)throw Error(A(190))}if(a.tag!==3)throw Error(A(188));return a.stateNode.current===a?e:t}function Jk(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=Jk(e),t!==null)return t;e=e.sibling}return null}var Ne=Object.assign,WL=Symbol.for("react.element"),zu=Symbol.for("react.transitional.element"),Wn=Symbol.for("react.portal"),Il=Symbol.for("react.fragment"),$k=Symbol.for("react.strict_mode"),cf=Symbol.for("react.profiler"),ey=Symbol.for("react.consumer"),go=Symbol.for("react.context"),lm=Symbol.for("react.forward_ref"),df=Symbol.for("react.suspense"),ff=Symbol.for("react.suspense_list"),nm=Symbol.for("react.memo"),Po=Symbol.for("react.lazy");Symbol.for("react.scope");var mf=Symbol.for("react.activity");Symbol.for("react.legacy_hidden");Symbol.for("react.tracing_marker");var YL=Symbol.for("react.memo_cache_sentinel");Symbol.for("react.view_transition");var Cg=Symbol.iterator;function Hn(e){return e===null||typeof e!="object"?null:(e=Cg&&e[Cg]||e["@@iterator"],typeof e=="function"?e:null)}var KL=Symbol.for("react.client.reference");function pf(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===KL?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case Il:return"Fragment";case cf:return"Profiler";case $k:return"StrictMode";case df:return"Suspense";case ff:return"SuspenseList";case mf:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case Wn:return"Portal";case go:return e.displayName||"Context";case ey:return(e._context.displayName||"Context")+".Consumer";case lm:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case nm:return t=e.displayName||null,t!==null?t:pf(e.type)||"Memo";case Po:t=e._payload,e=e._init;try{return pf(e(t))}catch{}}return null}var Yn=Array.isArray,K=Wk.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,ke=XL.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,Mr={pending:!1,data:null,method:null,action:null},hf=[],wl=-1;function Ja(e){return{current:e}}function Ct(e){0>wl||(e.current=hf[wl],hf[wl]=null,wl--)}function Ee(e,t){wl++,hf[wl]=e.current,e.current=t}var Za=Ja(null),fs=Ja(null),Xo=Ja(null),yi=Ja(null);function vi(e,t){switch(Ee(Xo,t),Ee(fs,e),Ee(Za,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?Dk(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=Dk(t),e=bb(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}Ct(Za),Ee(Za,e)}function Vl(){Ct(Za),Ct(fs),Ct(Xo)}function gf(e){e.memoizedState!==null&&Ee(yi,e);var t=Za.current,a=bb(t,e.type);t!==a&&(Ee(fs,e),Ee(Za,a))}function bi(e){fs.current===e&&(Ct(Za),Ct(fs)),yi.current===e&&(Ct(yi),Ls._currentValue=Mr)}var Ed,Ig;function Ar(e){if(Ed===void 0)try{throw Error()}catch(a){var t=a.stack.trim().match(/\n( *(at )?)/);Ed=t&&t[1]||"",Ig=-1<a.stack.indexOf(`
    at`)?" (<anonymous>)":-1<a.stack.indexOf("@")?"@unknown:0:0":""}return`
`+Ed+e+Ig}var Dd=!1;function Md(e,t){if(!e||Dd)return"";Dd=!0;var a=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var o={DetermineComponentFrameRoot:function(){try{if(t){var m=function(){throw Error()};if(Object.defineProperty(m.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(m,[])}catch(g){var f=g}Reflect.construct(e,[],m)}else{try{m.call()}catch(g){f=g}e.call(m.prototype)}}else{try{throw Error()}catch(g){f=g}(m=e())&&typeof m.catch=="function"&&m.catch(function(){})}}catch(g){if(g&&f&&typeof g.stack=="string")return[g.stack,f.stack]}return[null,null]}};o.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var r=Object.getOwnPropertyDescriptor(o.DetermineComponentFrameRoot,"name");r&&r.configurable&&Object.defineProperty(o.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var l=o.DetermineComponentFrameRoot(),n=l[0],s=l[1];if(n&&s){var u=n.split(`
`),i=s.split(`
`);for(r=o=0;o<u.length&&!u[o].includes("DetermineComponentFrameRoot");)o++;for(;r<i.length&&!i[r].includes("DetermineComponentFrameRoot");)r++;if(o===u.length||r===i.length)for(o=u.length-1,r=i.length-1;1<=o&&0<=r&&u[o]!==i[r];)r--;for(;1<=o&&0<=r;o--,r--)if(u[o]!==i[r]){if(o!==1||r!==1)do if(o--,r--,0>r||u[o]!==i[r]){var d=`
`+u[o].replace(" at new "," at ");return e.displayName&&d.includes("<anonymous>")&&(d=d.replace("<anonymous>",e.displayName)),d}while(1<=o&&0<=r);break}}}finally{Dd=!1,Error.prepareStackTrace=a}return(a=e?e.displayName||e.name:"")?Ar(a):""}function ZL(e,t){switch(e.tag){case 26:case 27:case 5:return Ar(e.type);case 16:return Ar("Lazy");case 13:return e.child!==t&&t!==null?Ar("Suspense Fallback"):Ar("Suspense");case 19:return Ar("SuspenseList");case 0:case 15:return Md(e.type,!1);case 11:return Md(e.type.render,!1);case 1:return Md(e.type,!0);case 31:return Ar("Activity");default:return""}}function wg(e){try{var t="",a=null;do t+=ZL(e,a),a=e,e=e.return;while(e);return t}catch(o){return`
Error generating stack: `+o.message+`
`+o.stack}}var kf=Object.prototype.hasOwnProperty,sm=gt.unstable_scheduleCallback,Od=gt.unstable_cancelCallback,JL=gt.unstable_shouldYield,$L=gt.unstable_requestPaint,da=gt.unstable_now,eC=gt.unstable_getCurrentPriorityLevel,ty=gt.unstable_ImmediatePriority,ay=gt.unstable_UserBlockingPriority,xi=gt.unstable_NormalPriority,tC=gt.unstable_LowPriority,oy=gt.unstable_IdlePriority,aC=gt.log,oC=gt.unstable_setDisableYieldValue,Rs=null,fa=null;function Ho(e){if(typeof aC=="function"&&oC(e),fa&&typeof fa.setStrictMode=="function")try{fa.setStrictMode(Rs,e)}catch{}}var ma=Math.clz32?Math.clz32:nC,rC=Math.log,lC=Math.LN2;function nC(e){return e>>>=0,e===0?32:31-(rC(e)/lC|0)|0}var _u=256,Hu=262144,Fu=4194304;function Tr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Qi(e,t,a){var o=e.pendingLanes;if(o===0)return 0;var r=0,l=e.suspendedLanes,n=e.pingedLanes;e=e.warmLanes;var s=o&134217727;return s!==0?(o=s&~l,o!==0?r=Tr(o):(n&=s,n!==0?r=Tr(n):a||(a=s&~e,a!==0&&(r=Tr(a))))):(s=o&~l,s!==0?r=Tr(s):n!==0?r=Tr(n):a||(a=o&~e,a!==0&&(r=Tr(a)))),r===0?0:t!==0&&t!==r&&(t&l)===0&&(l=r&-r,a=t&-t,l>=a||l===32&&(a&4194048)!==0)?t:r}function As(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function sC(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function ry(){var e=Fu;return Fu<<=1,(Fu&62914560)===0&&(Fu=4194304),e}function Bd(e){for(var t=[],a=0;31>a;a++)t.push(e);return t}function Ts(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function uC(e,t,a,o,r,l){var n=e.pendingLanes;e.pendingLanes=a,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=a,e.entangledLanes&=a,e.errorRecoveryDisabledLanes&=a,e.shellSuspendCounter=0;var s=e.entanglements,u=e.expirationTimes,i=e.hiddenUpdates;for(a=n&~a;0<a;){var d=31-ma(a),m=1<<d;s[d]=0,u[d]=-1;var f=i[d];if(f!==null)for(i[d]=null,d=0;d<f.length;d++){var g=f[d];g!==null&&(g.lane&=-536870913)}a&=~m}o!==0&&ly(e,o,0),l!==0&&r===0&&e.tag!==0&&(e.suspendedLanes|=l&~(n&~t))}function ly(e,t,a){e.pendingLanes|=t,e.suspendedLanes&=~t;var o=31-ma(t);e.entangledLanes|=t,e.entanglements[o]=e.entanglements[o]|1073741824|a&261930}function ny(e,t){var a=e.entangledLanes|=t;for(e=e.entanglements;a;){var o=31-ma(a),r=1<<o;r&t|e[o]&t&&(e[o]|=t),a&=~r}}function sy(e,t){var a=t&-t;return a=(a&42)!==0?1:um(a),(a&(e.suspendedLanes|t))!==0?0:a}function um(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function im(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function uy(){var e=ke.p;return e!==0?e:(e=window.event,e===void 0?32:Db(e.type))}function Rg(e,t){var a=ke.p;try{return ke.p=e,t()}finally{ke.p=a}}var lr=Math.random().toString(36).slice(2),At="__reactFiber$"+lr,$t="__reactProps$"+lr,tn="__reactContainer$"+lr,yf="__reactEvents$"+lr,iC="__reactListeners$"+lr,cC="__reactHandles$"+lr,Ag="__reactResources$"+lr,Es="__reactMarker$"+lr;function cm(e){delete e[At],delete e[$t],delete e[yf],delete e[iC],delete e[cC]}function Rl(e){var t=e[At];if(t)return t;for(var a=e.parentNode;a;){if(t=a[tn]||a[At]){if(a=t.alternate,t.child!==null||a!==null&&a.child!==null)for(e=Nk(e);e!==null;){if(a=e[At])return a;e=Nk(e)}return t}e=a,a=e.parentNode}return null}function an(e){if(e=e[At]||e[tn]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function Kn(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(A(33))}function Ul(e){var t=e[Ag];return t||(t=e[Ag]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function Lt(e){e[Es]=!0}var iy=new Set,cy={};function Fr(e,t){jl(e,t),jl(e+"Capture",t)}function jl(e,t){for(cy[e]=t,e=0;e<t.length;e++)iy.add(t[e])}var dC=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),Tg={},Eg={};function fC(e){return kf.call(Eg,e)?!0:kf.call(Tg,e)?!1:dC.test(e)?Eg[e]=!0:(Tg[e]=!0,!1)}function oi(e,t,a){if(fC(t))if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var o=t.toLowerCase().slice(0,5);if(o!=="data-"&&o!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+a)}}function Gu(e,t,a){if(a===null)e.removeAttribute(t);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+a)}}function uo(e,t,a,o){if(o===null)e.removeAttribute(a);else{switch(typeof o){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(a);return}e.setAttributeNS(t,a,""+o)}}function xa(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function dy(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function mC(e,t,a){var o=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof o<"u"&&typeof o.get=="function"&&typeof o.set=="function"){var r=o.get,l=o.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return r.call(this)},set:function(n){a=""+n,l.call(this,n)}}),Object.defineProperty(e,t,{enumerable:o.enumerable}),{getValue:function(){return a},setValue:function(n){a=""+n},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function vf(e){if(!e._valueTracker){var t=dy(e)?"checked":"value";e._valueTracker=mC(e,t,""+e[t])}}function fy(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var a=t.getValue(),o="";return e&&(o=dy(e)?e.checked?"true":"false":e.value),e=o,e!==a?(t.setValue(e),!0):!1}function Si(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var pC=/[\n"\\]/g;function Ca(e){return e.replace(pC,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function bf(e,t,a,o,r,l,n,s){e.name="",n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"?e.type=n:e.removeAttribute("type"),t!=null?n==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+xa(t)):e.value!==""+xa(t)&&(e.value=""+xa(t)):n!=="submit"&&n!=="reset"||e.removeAttribute("value"),t!=null?xf(e,n,xa(t)):a!=null?xf(e,n,xa(a)):o!=null&&e.removeAttribute("value"),r==null&&l!=null&&(e.defaultChecked=!!l),r!=null&&(e.checked=r&&typeof r!="function"&&typeof r!="symbol"),s!=null&&typeof s!="function"&&typeof s!="symbol"&&typeof s!="boolean"?e.name=""+xa(s):e.removeAttribute("name")}function my(e,t,a,o,r,l,n,s){if(l!=null&&typeof l!="function"&&typeof l!="symbol"&&typeof l!="boolean"&&(e.type=l),t!=null||a!=null){if(!(l!=="submit"&&l!=="reset"||t!=null)){vf(e);return}a=a!=null?""+xa(a):"",t=t!=null?""+xa(t):a,s||t===e.value||(e.value=t),e.defaultValue=t}o=o??r,o=typeof o!="function"&&typeof o!="symbol"&&!!o,e.checked=s?e.checked:!!o,e.defaultChecked=!!o,n!=null&&typeof n!="function"&&typeof n!="symbol"&&typeof n!="boolean"&&(e.name=n),vf(e)}function xf(e,t,a){t==="number"&&Si(e.ownerDocument)===e||e.defaultValue===""+a||(e.defaultValue=""+a)}function ql(e,t,a,o){if(e=e.options,t){t={};for(var r=0;r<a.length;r++)t["$"+a[r]]=!0;for(a=0;a<e.length;a++)r=t.hasOwnProperty("$"+e[a].value),e[a].selected!==r&&(e[a].selected=r),r&&o&&(e[a].defaultSelected=!0)}else{for(a=""+xa(a),t=null,r=0;r<e.length;r++){if(e[r].value===a){e[r].selected=!0,o&&(e[r].defaultSelected=!0);return}t!==null||e[r].disabled||(t=e[r])}t!==null&&(t.selected=!0)}}function py(e,t,a){if(t!=null&&(t=""+xa(t),t!==e.value&&(e.value=t),a==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=a!=null?""+xa(a):""}function hy(e,t,a,o){if(t==null){if(o!=null){if(a!=null)throw Error(A(92));if(Yn(o)){if(1<o.length)throw Error(A(93));o=o[0]}a=o}a==null&&(a=""),t=a}a=xa(t),e.defaultValue=a,o=e.textContent,o===a&&o!==""&&o!==null&&(e.value=o),vf(e)}function Xl(e,t){if(t){var a=e.firstChild;if(a&&a===e.lastChild&&a.nodeType===3){a.nodeValue=t;return}}e.textContent=t}var hC=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function Dg(e,t,a){var o=t.indexOf("--")===0;a==null||typeof a=="boolean"||a===""?o?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":o?e.setProperty(t,a):typeof a!="number"||a===0||hC.has(t)?t==="float"?e.cssFloat=a:e[t]=(""+a).trim():e[t]=a+"px"}function gy(e,t,a){if(t!=null&&typeof t!="object")throw Error(A(62));if(e=e.style,a!=null){for(var o in a)!a.hasOwnProperty(o)||t!=null&&t.hasOwnProperty(o)||(o.indexOf("--")===0?e.setProperty(o,""):o==="float"?e.cssFloat="":e[o]="");for(var r in t)o=t[r],t.hasOwnProperty(r)&&a[r]!==o&&Dg(e,r,o)}else for(var l in t)t.hasOwnProperty(l)&&Dg(e,l,t[l])}function dm(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var gC=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),kC=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function ri(e){return kC.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function ko(){}var Sf=null;function fm(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var Al=null,zl=null;function Mg(e){var t=an(e);if(t&&(e=t.stateNode)){var a=e[$t]||null;e:switch(e=t.stateNode,t.type){case"input":if(bf(e,a.value,a.defaultValue,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name),t=a.name,a.type==="radio"&&t!=null){for(a=e;a.parentNode;)a=a.parentNode;for(a=a.querySelectorAll('input[name="'+Ca(""+t)+'"][type="radio"]'),t=0;t<a.length;t++){var o=a[t];if(o!==e&&o.form===e.form){var r=o[$t]||null;if(!r)throw Error(A(90));bf(o,r.value,r.defaultValue,r.defaultValue,r.checked,r.defaultChecked,r.type,r.name)}}for(t=0;t<a.length;t++)o=a[t],o.form===e.form&&fy(o)}break e;case"textarea":py(e,a.value,a.defaultValue);break e;case"select":t=a.value,t!=null&&ql(e,!!a.multiple,t,!1)}}}var Pd=!1;function ky(e,t,a){if(Pd)return e(t,a);Pd=!0;try{var o=e(t);return o}finally{if(Pd=!1,(Al!==null||zl!==null)&&(lc(),Al&&(t=Al,e=zl,zl=Al=null,Mg(t),e)))for(t=0;t<e.length;t++)Mg(e[t])}}function ms(e,t){var a=e.stateNode;if(a===null)return null;var o=a[$t]||null;if(o===null)return null;a=o[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(o=!o.disabled)||(e=e.type,o=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!o;break e;default:e=!1}if(e)return null;if(a&&typeof a!="function")throw Error(A(231,t,typeof a));return a}var So=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),Lf=!1;if(So)try{bl={},Object.defineProperty(bl,"passive",{get:function(){Lf=!0}}),window.addEventListener("test",bl,bl),window.removeEventListener("test",bl,bl)}catch{Lf=!1}var bl,Fo=null,mm=null,li=null;function yy(){if(li)return li;var e,t=mm,a=t.length,o,r="value"in Fo?Fo.value:Fo.textContent,l=r.length;for(e=0;e<a&&t[e]===r[e];e++);var n=a-e;for(o=1;o<=n&&t[a-o]===r[l-o];o++);return li=r.slice(e,1<o?1-o:void 0)}function ni(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function Vu(){return!0}function Og(){return!1}function ea(e){function t(a,o,r,l,n){this._reactName=a,this._targetInst=r,this.type=o,this.nativeEvent=l,this.target=n,this.currentTarget=null;for(var s in e)e.hasOwnProperty(s)&&(a=e[s],this[s]=a?a(l):l[s]);return this.isDefaultPrevented=(l.defaultPrevented!=null?l.defaultPrevented:l.returnValue===!1)?Vu:Og,this.isPropagationStopped=Og,this}return Ne(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var a=this.nativeEvent;a&&(a.preventDefault?a.preventDefault():typeof a.returnValue!="unknown"&&(a.returnValue=!1),this.isDefaultPrevented=Vu)},stopPropagation:function(){var a=this.nativeEvent;a&&(a.stopPropagation?a.stopPropagation():typeof a.cancelBubble!="unknown"&&(a.cancelBubble=!0),this.isPropagationStopped=Vu)},persist:function(){},isPersistent:Vu}),t}var Gr={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Wi=ea(Gr),Ds=Ne({},Gr,{view:0,detail:0}),yC=ea(Ds),Nd,Ud,Fn,Yi=Ne({},Ds,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:pm,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Fn&&(Fn&&e.type==="mousemove"?(Nd=e.screenX-Fn.screenX,Ud=e.screenY-Fn.screenY):Ud=Nd=0,Fn=e),Nd)},movementY:function(e){return"movementY"in e?e.movementY:Ud}}),Bg=ea(Yi),vC=Ne({},Yi,{dataTransfer:0}),bC=ea(vC),xC=Ne({},Ds,{relatedTarget:0}),qd=ea(xC),SC=Ne({},Gr,{animationName:0,elapsedTime:0,pseudoElement:0}),LC=ea(SC),CC=Ne({},Gr,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),IC=ea(CC),wC=Ne({},Gr,{data:0}),Pg=ea(wC),RC={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},AC={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},TC={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function EC(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=TC[e])?!!t[e]:!1}function pm(){return EC}var DC=Ne({},Ds,{key:function(e){if(e.key){var t=RC[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=ni(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?AC[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:pm,charCode:function(e){return e.type==="keypress"?ni(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?ni(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),MC=ea(DC),OC=Ne({},Yi,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),Ng=ea(OC),BC=Ne({},Ds,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:pm}),PC=ea(BC),NC=Ne({},Gr,{propertyName:0,elapsedTime:0,pseudoElement:0}),UC=ea(NC),qC=Ne({},Yi,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),zC=ea(qC),_C=Ne({},Gr,{newState:0,oldState:0}),HC=ea(_C),FC=[9,13,27,32],hm=So&&"CompositionEvent"in window,$n=null;So&&"documentMode"in document&&($n=document.documentMode);var GC=So&&"TextEvent"in window&&!$n,vy=So&&(!hm||$n&&8<$n&&11>=$n),Ug=" ",qg=!1;function by(e,t){switch(e){case"keyup":return FC.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function xy(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var Tl=!1;function VC(e,t){switch(e){case"compositionend":return xy(t);case"keypress":return t.which!==32?null:(qg=!0,Ug);case"textInput":return e=t.data,e===Ug&&qg?null:e;default:return null}}function jC(e,t){if(Tl)return e==="compositionend"||!hm&&by(e,t)?(e=yy(),li=mm=Fo=null,Tl=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return vy&&t.locale!=="ko"?null:t.data;default:return null}}var XC={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function zg(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!XC[e.type]:t==="textarea"}function Sy(e,t,a,o){Al?zl?zl.push(o):zl=[o]:Al=o,t=_i(t,"onChange"),0<t.length&&(a=new Wi("onChange","change",null,a,o),e.push({event:a,listeners:t}))}var es=null,ps=null;function QC(e){kb(e,0)}function Ki(e){var t=Kn(e);if(fy(t))return e}function _g(e,t){if(e==="change")return t}var Ly=!1;So&&(So?(Xu="oninput"in document,Xu||(zd=document.createElement("div"),zd.setAttribute("oninput","return;"),Xu=typeof zd.oninput=="function"),ju=Xu):ju=!1,Ly=ju&&(!document.documentMode||9<document.documentMode));var ju,Xu,zd;function Hg(){es&&(es.detachEvent("onpropertychange",Cy),ps=es=null)}function Cy(e){if(e.propertyName==="value"&&Ki(ps)){var t=[];Sy(t,ps,e,fm(e)),ky(QC,t)}}function WC(e,t,a){e==="focusin"?(Hg(),es=t,ps=a,es.attachEvent("onpropertychange",Cy)):e==="focusout"&&Hg()}function YC(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Ki(ps)}function KC(e,t){if(e==="click")return Ki(t)}function ZC(e,t){if(e==="input"||e==="change")return Ki(t)}function JC(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var ha=typeof Object.is=="function"?Object.is:JC;function hs(e,t){if(ha(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var a=Object.keys(e),o=Object.keys(t);if(a.length!==o.length)return!1;for(o=0;o<a.length;o++){var r=a[o];if(!kf.call(t,r)||!ha(e[r],t[r]))return!1}return!0}function Fg(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function Gg(e,t){var a=Fg(e);e=0;for(var o;a;){if(a.nodeType===3){if(o=e+a.textContent.length,e<=t&&o>=t)return{node:a,offset:t-e};e=o}e:{for(;a;){if(a.nextSibling){a=a.nextSibling;break e}a=a.parentNode}a=void 0}a=Fg(a)}}function Iy(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?Iy(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function wy(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=Si(e.document);t instanceof e.HTMLIFrameElement;){try{var a=typeof t.contentWindow.location.href=="string"}catch{a=!1}if(a)e=t.contentWindow;else break;t=Si(e.document)}return t}function gm(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var $C=So&&"documentMode"in document&&11>=document.documentMode,El=null,Cf=null,ts=null,If=!1;function Vg(e,t,a){var o=a.window===a?a.document:a.nodeType===9?a:a.ownerDocument;If||El==null||El!==Si(o)||(o=El,"selectionStart"in o&&gm(o)?o={start:o.selectionStart,end:o.selectionEnd}:(o=(o.ownerDocument&&o.ownerDocument.defaultView||window).getSelection(),o={anchorNode:o.anchorNode,anchorOffset:o.anchorOffset,focusNode:o.focusNode,focusOffset:o.focusOffset}),ts&&hs(ts,o)||(ts=o,o=_i(Cf,"onSelect"),0<o.length&&(t=new Wi("onSelect","select",null,t,a),e.push({event:t,listeners:o}),t.target=El)))}function Rr(e,t){var a={};return a[e.toLowerCase()]=t.toLowerCase(),a["Webkit"+e]="webkit"+t,a["Moz"+e]="moz"+t,a}var Dl={animationend:Rr("Animation","AnimationEnd"),animationiteration:Rr("Animation","AnimationIteration"),animationstart:Rr("Animation","AnimationStart"),transitionrun:Rr("Transition","TransitionRun"),transitionstart:Rr("Transition","TransitionStart"),transitioncancel:Rr("Transition","TransitionCancel"),transitionend:Rr("Transition","TransitionEnd")},_d={},Ry={};So&&(Ry=document.createElement("div").style,"AnimationEvent"in window||(delete Dl.animationend.animation,delete Dl.animationiteration.animation,delete Dl.animationstart.animation),"TransitionEvent"in window||delete Dl.transitionend.transition);function Vr(e){if(_d[e])return _d[e];if(!Dl[e])return e;var t=Dl[e],a;for(a in t)if(t.hasOwnProperty(a)&&a in Ry)return _d[e]=t[a];return e}var Ay=Vr("animationend"),Ty=Vr("animationiteration"),Ey=Vr("animationstart"),eI=Vr("transitionrun"),tI=Vr("transitionstart"),aI=Vr("transitioncancel"),Dy=Vr("transitionend"),My=new Map,wf="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");wf.push("scrollEnd");function za(e,t){My.set(e,t),Fr(t,[e])}var Li=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},ba=[],Ml=0,km=0;function Zi(){for(var e=Ml,t=km=Ml=0;t<e;){var a=ba[t];ba[t++]=null;var o=ba[t];ba[t++]=null;var r=ba[t];ba[t++]=null;var l=ba[t];if(ba[t++]=null,o!==null&&r!==null){var n=o.pending;n===null?r.next=r:(r.next=n.next,n.next=r),o.pending=r}l!==0&&Oy(a,r,l)}}function Ji(e,t,a,o){ba[Ml++]=e,ba[Ml++]=t,ba[Ml++]=a,ba[Ml++]=o,km|=o,e.lanes|=o,e=e.alternate,e!==null&&(e.lanes|=o)}function ym(e,t,a,o){return Ji(e,t,a,o),Ci(e)}function jr(e,t){return Ji(e,null,null,t),Ci(e)}function Oy(e,t,a){e.lanes|=a;var o=e.alternate;o!==null&&(o.lanes|=a);for(var r=!1,l=e.return;l!==null;)l.childLanes|=a,o=l.alternate,o!==null&&(o.childLanes|=a),l.tag===22&&(e=l.stateNode,e===null||e._visibility&1||(r=!0)),e=l,l=l.return;return e.tag===3?(l=e.stateNode,r&&t!==null&&(r=31-ma(a),e=l.hiddenUpdates,o=e[r],o===null?e[r]=[t]:o.push(t),t.lane=a|536870912),l):null}function Ci(e){if(50<cs)throw cs=0,Qf=null,Error(A(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var Ol={};function oI(e,t,a,o){this.tag=e,this.key=a,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=o,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function ia(e,t,a,o){return new oI(e,t,a,o)}function vm(e){return e=e.prototype,!(!e||!e.isReactComponent)}function vo(e,t){var a=e.alternate;return a===null?(a=ia(e.tag,t,e.key,e.mode),a.elementType=e.elementType,a.type=e.type,a.stateNode=e.stateNode,a.alternate=e,e.alternate=a):(a.pendingProps=t,a.type=e.type,a.flags=0,a.subtreeFlags=0,a.deletions=null),a.flags=e.flags&65011712,a.childLanes=e.childLanes,a.lanes=e.lanes,a.child=e.child,a.memoizedProps=e.memoizedProps,a.memoizedState=e.memoizedState,a.updateQueue=e.updateQueue,t=e.dependencies,a.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},a.sibling=e.sibling,a.index=e.index,a.ref=e.ref,a.refCleanup=e.refCleanup,a}function By(e,t){e.flags&=65011714;var a=e.alternate;return a===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=a.childLanes,e.lanes=a.lanes,e.child=a.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=a.memoizedProps,e.memoizedState=a.memoizedState,e.updateQueue=a.updateQueue,e.type=a.type,t=a.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function si(e,t,a,o,r,l){var n=0;if(o=e,typeof e=="function")vm(e)&&(n=1);else if(typeof e=="string")n=nw(e,a,Za.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case mf:return e=ia(31,a,t,r),e.elementType=mf,e.lanes=l,e;case Il:return Or(a.children,r,l,t);case $k:n=8,r|=24;break;case cf:return e=ia(12,a,t,r|2),e.elementType=cf,e.lanes=l,e;case df:return e=ia(13,a,t,r),e.elementType=df,e.lanes=l,e;case ff:return e=ia(19,a,t,r),e.elementType=ff,e.lanes=l,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case go:n=10;break e;case ey:n=9;break e;case lm:n=11;break e;case nm:n=14;break e;case Po:n=16,o=null;break e}n=29,a=Error(A(130,e===null?"null":typeof e,"")),o=null}return t=ia(n,a,t,r),t.elementType=e,t.type=o,t.lanes=l,t}function Or(e,t,a,o){return e=ia(7,e,o,t),e.lanes=a,e}function Hd(e,t,a){return e=ia(6,e,null,t),e.lanes=a,e}function Py(e){var t=ia(18,null,null,0);return t.stateNode=e,t}function Fd(e,t,a){return t=ia(4,e.children!==null?e.children:[],e.key,t),t.lanes=a,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var jg=new WeakMap;function Ia(e,t){if(typeof e=="object"&&e!==null){var a=jg.get(e);return a!==void 0?a:(t={value:e,source:t,stack:wg(t)},jg.set(e,t),t)}return{value:e,source:t,stack:wg(t)}}var Bl=[],Pl=0,Ii=null,gs=0,Sa=[],La=0,tr=null,Wa=1,Ya="";function po(e,t){Bl[Pl++]=gs,Bl[Pl++]=Ii,Ii=e,gs=t}function Ny(e,t,a){Sa[La++]=Wa,Sa[La++]=Ya,Sa[La++]=tr,tr=e;var o=Wa;e=Ya;var r=32-ma(o)-1;o&=~(1<<r),a+=1;var l=32-ma(t)+r;if(30<l){var n=r-r%5;l=(o&(1<<n)-1).toString(32),o>>=n,r-=n,Wa=1<<32-ma(t)+r|a<<r|o,Ya=l+e}else Wa=1<<l|a<<r|o,Ya=e}function bm(e){e.return!==null&&(po(e,1),Ny(e,1,0))}function xm(e){for(;e===Ii;)Ii=Bl[--Pl],Bl[Pl]=null,gs=Bl[--Pl],Bl[Pl]=null;for(;e===tr;)tr=Sa[--La],Sa[La]=null,Ya=Sa[--La],Sa[La]=null,Wa=Sa[--La],Sa[La]=null}function Uy(e,t){Sa[La++]=Wa,Sa[La++]=Ya,Sa[La++]=tr,Wa=t.id,Ya=t.overflow,tr=e}var Tt=null,Pe=null,fe=!1,Qo=null,wa=!1,Rf=Error(A(519));function ar(e){var t=Error(A(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw ks(Ia(t,e)),Rf}function Xg(e){var t=e.stateNode,a=e.type,o=e.memoizedProps;switch(t[At]=e,t[$t]=o,a){case"dialog":se("cancel",t),se("close",t);break;case"iframe":case"object":case"embed":se("load",t);break;case"video":case"audio":for(a=0;a<xs.length;a++)se(xs[a],t);break;case"source":se("error",t);break;case"img":case"image":case"link":se("error",t),se("load",t);break;case"details":se("toggle",t);break;case"input":se("invalid",t),my(t,o.value,o.defaultValue,o.checked,o.defaultChecked,o.type,o.name,!0);break;case"select":se("invalid",t);break;case"textarea":se("invalid",t),hy(t,o.value,o.defaultValue,o.children)}a=o.children,typeof a!="string"&&typeof a!="number"&&typeof a!="bigint"||t.textContent===""+a||o.suppressHydrationWarning===!0||vb(t.textContent,a)?(o.popover!=null&&(se("beforetoggle",t),se("toggle",t)),o.onScroll!=null&&se("scroll",t),o.onScrollEnd!=null&&se("scrollend",t),o.onClick!=null&&(t.onclick=ko),t=!0):t=!1,t||ar(e,!0)}function Qg(e){for(Tt=e.return;Tt;)switch(Tt.tag){case 5:case 31:case 13:wa=!1;return;case 27:case 3:wa=!0;return;default:Tt=Tt.return}}function xl(e){if(e!==Tt)return!1;if(!fe)return Qg(e),fe=!0,!1;var t=e.tag,a;if((a=t!==3&&t!==27)&&((a=t===5)&&(a=e.type,a=!(a!=="form"&&a!=="button")||Jf(e.type,e.memoizedProps)),a=!a),a&&Pe&&ar(e),Qg(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(A(317));Pe=Pk(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(A(317));Pe=Pk(e)}else t===27?(t=Pe,nr(e.type)?(e=am,am=null,Pe=e):Pe=t):Pe=Tt?Aa(e.stateNode.nextSibling):null;return!0}function Ur(){Pe=Tt=null,fe=!1}function Gd(){var e=Qo;return e!==null&&(Zt===null?Zt=e:Zt.push.apply(Zt,e),Qo=null),e}function ks(e){Qo===null?Qo=[e]:Qo.push(e)}var Af=Ja(null),Xr=null,yo=null;function Uo(e,t,a){Ee(Af,t._currentValue),t._currentValue=a}function bo(e){e._currentValue=Af.current,Ct(Af)}function Tf(e,t,a){for(;e!==null;){var o=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,o!==null&&(o.childLanes|=t)):o!==null&&(o.childLanes&t)!==t&&(o.childLanes|=t),e===a)break;e=e.return}}function Ef(e,t,a,o){var r=e.child;for(r!==null&&(r.return=e);r!==null;){var l=r.dependencies;if(l!==null){var n=r.child;l=l.firstContext;e:for(;l!==null;){var s=l;l=r;for(var u=0;u<t.length;u++)if(s.context===t[u]){l.lanes|=a,s=l.alternate,s!==null&&(s.lanes|=a),Tf(l.return,a,e),o||(n=null);break e}l=s.next}}else if(r.tag===18){if(n=r.return,n===null)throw Error(A(341));n.lanes|=a,l=n.alternate,l!==null&&(l.lanes|=a),Tf(n,a,e),n=null}else n=r.child;if(n!==null)n.return=r;else for(n=r;n!==null;){if(n===e){n=null;break}if(r=n.sibling,r!==null){r.return=n.return,n=r;break}n=n.return}r=n}}function on(e,t,a,o){e=null;for(var r=t,l=!1;r!==null;){if(!l){if((r.flags&524288)!==0)l=!0;else if((r.flags&262144)!==0)break}if(r.tag===10){var n=r.alternate;if(n===null)throw Error(A(387));if(n=n.memoizedProps,n!==null){var s=r.type;ha(r.pendingProps.value,n.value)||(e!==null?e.push(s):e=[s])}}else if(r===yi.current){if(n=r.alternate,n===null)throw Error(A(387));n.memoizedState.memoizedState!==r.memoizedState.memoizedState&&(e!==null?e.push(Ls):e=[Ls])}r=r.return}e!==null&&Ef(t,e,a,o),t.flags|=262144}function wi(e){for(e=e.firstContext;e!==null;){if(!ha(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function qr(e){Xr=e,yo=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function Et(e){return qy(Xr,e)}function Qu(e,t){return Xr===null&&qr(e),qy(e,t)}function qy(e,t){var a=t._currentValue;if(t={context:t,memoizedValue:a,next:null},yo===null){if(e===null)throw Error(A(308));yo=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else yo=yo.next=t;return a}var rI=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(a,o){e.push(o)}};this.abort=function(){t.aborted=!0,e.forEach(function(a){return a()})}},lI=gt.unstable_scheduleCallback,nI=gt.unstable_NormalPriority,nt={$$typeof:go,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function Sm(){return{controller:new rI,data:new Map,refCount:0}}function Ms(e){e.refCount--,e.refCount===0&&lI(nI,function(){e.controller.abort()})}var as=null,Df=0,Ql=0,_l=null;function sI(e,t){if(as===null){var a=as=[];Df=0,Ql=Qm(),_l={status:"pending",value:void 0,then:function(o){a.push(o)}}}return Df++,t.then(Wg,Wg),t}function Wg(){if(--Df===0&&as!==null){_l!==null&&(_l.status="fulfilled");var e=as;as=null,Ql=0,_l=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function uI(e,t){var a=[],o={status:"pending",value:null,reason:null,then:function(r){a.push(r)}};return e.then(function(){o.status="fulfilled",o.value=t;for(var r=0;r<a.length;r++)(0,a[r])(t)},function(r){for(o.status="rejected",o.reason=r,r=0;r<a.length;r++)(0,a[r])(void 0)}),o}var Yg=K.S;K.S=function(e,t){Jv=da(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&sI(e,t),Yg!==null&&Yg(e,t)};var Br=Ja(null);function Lm(){var e=Br.current;return e!==null?e:Ae.pooledCache}function ui(e,t){t===null?Ee(Br,Br.current):Ee(Br,t.pool)}function zy(){var e=Lm();return e===null?null:{parent:nt._currentValue,pool:e}}var rn=Error(A(460)),Cm=Error(A(474)),$i=Error(A(542)),Ri={then:function(){}};function Kg(e){return e=e.status,e==="fulfilled"||e==="rejected"}function _y(e,t,a){switch(a=e[a],a===void 0?e.push(t):a!==t&&(t.then(ko,ko),t=a),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Jg(e),e;default:if(typeof t.status=="string")t.then(ko,ko);else{if(e=Ae,e!==null&&100<e.shellSuspendCounter)throw Error(A(482));e=t,e.status="pending",e.then(function(o){if(t.status==="pending"){var r=t;r.status="fulfilled",r.value=o}},function(o){if(t.status==="pending"){var r=t;r.status="rejected",r.reason=o}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Jg(e),e}throw Pr=t,rn}}function Er(e){try{var t=e._init;return t(e._payload)}catch(a){throw a!==null&&typeof a=="object"&&typeof a.then=="function"?(Pr=a,rn):a}}var Pr=null;function Zg(){if(Pr===null)throw Error(A(459));var e=Pr;return Pr=null,e}function Jg(e){if(e===rn||e===$i)throw Error(A(483))}var Hl=null,ys=0;function Wu(e){var t=ys;return ys+=1,Hl===null&&(Hl=[]),_y(Hl,e,t)}function Gn(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function Yu(e,t){throw t.$$typeof===WL?Error(A(525)):(e=Object.prototype.toString.call(t),Error(A(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function Hy(e){function t(c,p){if(e){var h=c.deletions;h===null?(c.deletions=[p],c.flags|=16):h.push(p)}}function a(c,p){if(!e)return null;for(;p!==null;)t(c,p),p=p.sibling;return null}function o(c){for(var p=new Map;c!==null;)c.key!==null?p.set(c.key,c):p.set(c.index,c),c=c.sibling;return p}function r(c,p){return c=vo(c,p),c.index=0,c.sibling=null,c}function l(c,p,h){return c.index=h,e?(h=c.alternate,h!==null?(h=h.index,h<p?(c.flags|=67108866,p):h):(c.flags|=67108866,p)):(c.flags|=1048576,p)}function n(c){return e&&c.alternate===null&&(c.flags|=67108866),c}function s(c,p,h,b){return p===null||p.tag!==6?(p=Hd(h,c.mode,b),p.return=c,p):(p=r(p,h),p.return=c,p)}function u(c,p,h,b){var y=h.type;return y===Il?d(c,p,h.props.children,b,h.key):p!==null&&(p.elementType===y||typeof y=="object"&&y!==null&&y.$$typeof===Po&&Er(y)===p.type)?(p=r(p,h.props),Gn(p,h),p.return=c,p):(p=si(h.type,h.key,h.props,null,c.mode,b),Gn(p,h),p.return=c,p)}function i(c,p,h,b){return p===null||p.tag!==4||p.stateNode.containerInfo!==h.containerInfo||p.stateNode.implementation!==h.implementation?(p=Fd(h,c.mode,b),p.return=c,p):(p=r(p,h.children||[]),p.return=c,p)}function d(c,p,h,b,y){return p===null||p.tag!==7?(p=Or(h,c.mode,b,y),p.return=c,p):(p=r(p,h),p.return=c,p)}function m(c,p,h){if(typeof p=="string"&&p!==""||typeof p=="number"||typeof p=="bigint")return p=Hd(""+p,c.mode,h),p.return=c,p;if(typeof p=="object"&&p!==null){switch(p.$$typeof){case zu:return h=si(p.type,p.key,p.props,null,c.mode,h),Gn(h,p),h.return=c,h;case Wn:return p=Fd(p,c.mode,h),p.return=c,p;case Po:return p=Er(p),m(c,p,h)}if(Yn(p)||Hn(p))return p=Or(p,c.mode,h,null),p.return=c,p;if(typeof p.then=="function")return m(c,Wu(p),h);if(p.$$typeof===go)return m(c,Qu(c,p),h);Yu(c,p)}return null}function f(c,p,h,b){var y=p!==null?p.key:null;if(typeof h=="string"&&h!==""||typeof h=="number"||typeof h=="bigint")return y!==null?null:s(c,p,""+h,b);if(typeof h=="object"&&h!==null){switch(h.$$typeof){case zu:return h.key===y?u(c,p,h,b):null;case Wn:return h.key===y?i(c,p,h,b):null;case Po:return h=Er(h),f(c,p,h,b)}if(Yn(h)||Hn(h))return y!==null?null:d(c,p,h,b,null);if(typeof h.then=="function")return f(c,p,Wu(h),b);if(h.$$typeof===go)return f(c,p,Qu(c,h),b);Yu(c,h)}return null}function g(c,p,h,b,y){if(typeof b=="string"&&b!==""||typeof b=="number"||typeof b=="bigint")return c=c.get(h)||null,s(p,c,""+b,y);if(typeof b=="object"&&b!==null){switch(b.$$typeof){case zu:return c=c.get(b.key===null?h:b.key)||null,u(p,c,b,y);case Wn:return c=c.get(b.key===null?h:b.key)||null,i(p,c,b,y);case Po:return b=Er(b),g(c,p,h,b,y)}if(Yn(b)||Hn(b))return c=c.get(h)||null,d(p,c,b,y,null);if(typeof b.then=="function")return g(c,p,h,Wu(b),y);if(b.$$typeof===go)return g(c,p,h,Qu(p,b),y);Yu(p,b)}return null}function L(c,p,h,b){for(var y=null,R=null,I=p,w=p=0,B=null;I!==null&&w<h.length;w++){I.index>w?(B=I,I=null):B=I.sibling;var O=f(c,I,h[w],b);if(O===null){I===null&&(I=B);break}e&&I&&O.alternate===null&&t(c,I),p=l(O,p,w),R===null?y=O:R.sibling=O,R=O,I=B}if(w===h.length)return a(c,I),fe&&po(c,w),y;if(I===null){for(;w<h.length;w++)I=m(c,h[w],b),I!==null&&(p=l(I,p,w),R===null?y=I:R.sibling=I,R=I);return fe&&po(c,w),y}for(I=o(I);w<h.length;w++)B=g(I,c,w,h[w],b),B!==null&&(e&&B.alternate!==null&&I.delete(B.key===null?w:B.key),p=l(B,p,w),R===null?y=B:R.sibling=B,R=B);return e&&I.forEach(function(_){return t(c,_)}),fe&&po(c,w),y}function k(c,p,h,b){if(h==null)throw Error(A(151));for(var y=null,R=null,I=p,w=p=0,B=null,O=h.next();I!==null&&!O.done;w++,O=h.next()){I.index>w?(B=I,I=null):B=I.sibling;var _=f(c,I,O.value,b);if(_===null){I===null&&(I=B);break}e&&I&&_.alternate===null&&t(c,I),p=l(_,p,w),R===null?y=_:R.sibling=_,R=_,I=B}if(O.done)return a(c,I),fe&&po(c,w),y;if(I===null){for(;!O.done;w++,O=h.next())O=m(c,O.value,b),O!==null&&(p=l(O,p,w),R===null?y=O:R.sibling=O,R=O);return fe&&po(c,w),y}for(I=o(I);!O.done;w++,O=h.next())O=g(I,c,w,O.value,b),O!==null&&(e&&O.alternate!==null&&I.delete(O.key===null?w:O.key),p=l(O,p,w),R===null?y=O:R.sibling=O,R=O);return e&&I.forEach(function(ee){return t(c,ee)}),fe&&po(c,w),y}function S(c,p,h,b){if(typeof h=="object"&&h!==null&&h.type===Il&&h.key===null&&(h=h.props.children),typeof h=="object"&&h!==null){switch(h.$$typeof){case zu:e:{for(var y=h.key;p!==null;){if(p.key===y){if(y=h.type,y===Il){if(p.tag===7){a(c,p.sibling),b=r(p,h.props.children),b.return=c,c=b;break e}}else if(p.elementType===y||typeof y=="object"&&y!==null&&y.$$typeof===Po&&Er(y)===p.type){a(c,p.sibling),b=r(p,h.props),Gn(b,h),b.return=c,c=b;break e}a(c,p);break}else t(c,p);p=p.sibling}h.type===Il?(b=Or(h.props.children,c.mode,b,h.key),b.return=c,c=b):(b=si(h.type,h.key,h.props,null,c.mode,b),Gn(b,h),b.return=c,c=b)}return n(c);case Wn:e:{for(y=h.key;p!==null;){if(p.key===y)if(p.tag===4&&p.stateNode.containerInfo===h.containerInfo&&p.stateNode.implementation===h.implementation){a(c,p.sibling),b=r(p,h.children||[]),b.return=c,c=b;break e}else{a(c,p);break}else t(c,p);p=p.sibling}b=Fd(h,c.mode,b),b.return=c,c=b}return n(c);case Po:return h=Er(h),S(c,p,h,b)}if(Yn(h))return L(c,p,h,b);if(Hn(h)){if(y=Hn(h),typeof y!="function")throw Error(A(150));return h=y.call(h),k(c,p,h,b)}if(typeof h.then=="function")return S(c,p,Wu(h),b);if(h.$$typeof===go)return S(c,p,Qu(c,h),b);Yu(c,h)}return typeof h=="string"&&h!==""||typeof h=="number"||typeof h=="bigint"?(h=""+h,p!==null&&p.tag===6?(a(c,p.sibling),b=r(p,h),b.return=c,c=b):(a(c,p),b=Hd(h,c.mode,b),b.return=c,c=b),n(c)):a(c,p)}return function(c,p,h,b){try{ys=0;var y=S(c,p,h,b);return Hl=null,y}catch(I){if(I===rn||I===$i)throw I;var R=ia(29,I,null,c.mode);return R.lanes=b,R.return=c,R}finally{}}}var zr=Hy(!0),Fy=Hy(!1),No=!1;function Im(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function Mf(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function Wo(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function Yo(e,t,a){var o=e.updateQueue;if(o===null)return null;if(o=o.shared,(ge&2)!==0){var r=o.pending;return r===null?t.next=t:(t.next=r.next,r.next=t),o.pending=t,t=Ci(e),Oy(e,null,a),t}return Ji(e,o,t,a),Ci(e)}function os(e,t,a){if(t=t.updateQueue,t!==null&&(t=t.shared,(a&4194048)!==0)){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,ny(e,a)}}function Vd(e,t){var a=e.updateQueue,o=e.alternate;if(o!==null&&(o=o.updateQueue,a===o)){var r=null,l=null;if(a=a.firstBaseUpdate,a!==null){do{var n={lane:a.lane,tag:a.tag,payload:a.payload,callback:null,next:null};l===null?r=l=n:l=l.next=n,a=a.next}while(a!==null);l===null?r=l=t:l=l.next=t}else r=l=t;a={baseState:o.baseState,firstBaseUpdate:r,lastBaseUpdate:l,shared:o.shared,callbacks:o.callbacks},e.updateQueue=a;return}e=a.lastBaseUpdate,e===null?a.firstBaseUpdate=t:e.next=t,a.lastBaseUpdate=t}var Of=!1;function rs(){if(Of){var e=_l;if(e!==null)throw e}}function ls(e,t,a,o){Of=!1;var r=e.updateQueue;No=!1;var l=r.firstBaseUpdate,n=r.lastBaseUpdate,s=r.shared.pending;if(s!==null){r.shared.pending=null;var u=s,i=u.next;u.next=null,n===null?l=i:n.next=i,n=u;var d=e.alternate;d!==null&&(d=d.updateQueue,s=d.lastBaseUpdate,s!==n&&(s===null?d.firstBaseUpdate=i:s.next=i,d.lastBaseUpdate=u))}if(l!==null){var m=r.baseState;n=0,d=i=u=null,s=l;do{var f=s.lane&-536870913,g=f!==s.lane;if(g?(ce&f)===f:(o&f)===f){f!==0&&f===Ql&&(Of=!0),d!==null&&(d=d.next={lane:0,tag:s.tag,payload:s.payload,callback:null,next:null});e:{var L=e,k=s;f=t;var S=a;switch(k.tag){case 1:if(L=k.payload,typeof L=="function"){m=L.call(S,m,f);break e}m=L;break e;case 3:L.flags=L.flags&-65537|128;case 0:if(L=k.payload,f=typeof L=="function"?L.call(S,m,f):L,f==null)break e;m=Ne({},m,f);break e;case 2:No=!0}}f=s.callback,f!==null&&(e.flags|=64,g&&(e.flags|=8192),g=r.callbacks,g===null?r.callbacks=[f]:g.push(f))}else g={lane:f,tag:s.tag,payload:s.payload,callback:s.callback,next:null},d===null?(i=d=g,u=m):d=d.next=g,n|=f;if(s=s.next,s===null){if(s=r.shared.pending,s===null)break;g=s,s=g.next,g.next=null,r.lastBaseUpdate=g,r.shared.pending=null}}while(!0);d===null&&(u=m),r.baseState=u,r.firstBaseUpdate=i,r.lastBaseUpdate=d,l===null&&(r.shared.lanes=0),rr|=n,e.lanes=n,e.memoizedState=m}}function Gy(e,t){if(typeof e!="function")throw Error(A(191,e));e.call(t)}function Vy(e,t){var a=e.callbacks;if(a!==null)for(e.callbacks=null,e=0;e<a.length;e++)Gy(a[e],t)}var Wl=Ja(null),Ai=Ja(0);function $g(e,t){e=wo,Ee(Ai,e),Ee(Wl,t),wo=e|t.baseLanes}function Bf(){Ee(Ai,wo),Ee(Wl,Wl.current)}function wm(){wo=Ai.current,Ct(Wl),Ct(Ai)}var ga=Ja(null),Ra=null;function qo(e){var t=e.alternate;Ee(et,et.current&1),Ee(ga,e),Ra===null&&(t===null||Wl.current!==null||t.memoizedState!==null)&&(Ra=e)}function Pf(e){Ee(et,et.current),Ee(ga,e),Ra===null&&(Ra=e)}function jy(e){e.tag===22?(Ee(et,et.current),Ee(ga,e),Ra===null&&(Ra=e)):zo(e)}function zo(){Ee(et,et.current),Ee(ga,ga.current)}function ua(e){Ct(ga),Ra===e&&(Ra=null),Ct(et)}var et=Ja(0);function Ti(e){for(var t=e;t!==null;){if(t.tag===13){var a=t.memoizedState;if(a!==null&&(a=a.dehydrated,a===null||em(a)||tm(a)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var Lo=0,re=null,Ce=null,rt=null,Ei=!1,Fl=!1,_r=!1,Di=0,vs=0,Gl=null,iI=0;function Ye(){throw Error(A(321))}function Rm(e,t){if(t===null)return!1;for(var a=0;a<t.length&&a<e.length;a++)if(!ha(e[a],t[a]))return!1;return!0}function Am(e,t,a,o,r,l){return Lo=l,re=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,K.H=e===null||e.memoizedState===null?Sv:zm,_r=!1,l=a(o,r),_r=!1,Fl&&(l=Qy(t,a,o,r)),Xy(e),l}function Xy(e){K.H=bs;var t=Ce!==null&&Ce.next!==null;if(Lo=0,rt=Ce=re=null,Ei=!1,vs=0,Gl=null,t)throw Error(A(300));e===null||st||(e=e.dependencies,e!==null&&wi(e)&&(st=!0))}function Qy(e,t,a,o){re=e;var r=0;do{if(Fl&&(Gl=null),vs=0,Fl=!1,25<=r)throw Error(A(301));if(r+=1,rt=Ce=null,e.updateQueue!=null){var l=e.updateQueue;l.lastEffect=null,l.events=null,l.stores=null,l.memoCache!=null&&(l.memoCache.index=0)}K.H=Lv,l=t(a,o)}while(Fl);return l}function cI(){var e=K.H,t=e.useState()[0];return t=typeof t.then=="function"?Os(t):t,e=e.useState()[0],(Ce!==null?Ce.memoizedState:null)!==e&&(re.flags|=1024),t}function Tm(){var e=Di!==0;return Di=0,e}function Em(e,t,a){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~a}function Dm(e){if(Ei){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}Ei=!1}Lo=0,rt=Ce=re=null,Fl=!1,vs=Di=0,Gl=null}function Vt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return rt===null?re.memoizedState=rt=e:rt=rt.next=e,rt}function tt(){if(Ce===null){var e=re.alternate;e=e!==null?e.memoizedState:null}else e=Ce.next;var t=rt===null?re.memoizedState:rt.next;if(t!==null)rt=t,Ce=e;else{if(e===null)throw re.alternate===null?Error(A(467)):Error(A(310));Ce=e,e={memoizedState:Ce.memoizedState,baseState:Ce.baseState,baseQueue:Ce.baseQueue,queue:Ce.queue,next:null},rt===null?re.memoizedState=rt=e:rt=rt.next=e}return rt}function ec(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function Os(e){var t=vs;return vs+=1,Gl===null&&(Gl=[]),e=_y(Gl,e,t),t=re,(rt===null?t.memoizedState:rt.next)===null&&(t=t.alternate,K.H=t===null||t.memoizedState===null?Sv:zm),e}function tc(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return Os(e);if(e.$$typeof===go)return Et(e)}throw Error(A(438,String(e)))}function Mm(e){var t=null,a=re.updateQueue;if(a!==null&&(t=a.memoCache),t==null){var o=re.alternate;o!==null&&(o=o.updateQueue,o!==null&&(o=o.memoCache,o!=null&&(t={data:o.data.map(function(r){return r.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),a===null&&(a=ec(),re.updateQueue=a),a.memoCache=t,a=t.data[t.index],a===void 0)for(a=t.data[t.index]=Array(e),o=0;o<e;o++)a[o]=YL;return t.index++,a}function Co(e,t){return typeof t=="function"?t(e):t}function ii(e){var t=tt();return Om(t,Ce,e)}function Om(e,t,a){var o=e.queue;if(o===null)throw Error(A(311));o.lastRenderedReducer=a;var r=e.baseQueue,l=o.pending;if(l!==null){if(r!==null){var n=r.next;r.next=l.next,l.next=n}t.baseQueue=r=l,o.pending=null}if(l=e.baseState,r===null)e.memoizedState=l;else{t=r.next;var s=n=null,u=null,i=t,d=!1;do{var m=i.lane&-536870913;if(m!==i.lane?(ce&m)===m:(Lo&m)===m){var f=i.revertLane;if(f===0)u!==null&&(u=u.next={lane:0,revertLane:0,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null}),m===Ql&&(d=!0);else if((Lo&f)===f){i=i.next,f===Ql&&(d=!0);continue}else m={lane:0,revertLane:i.revertLane,gesture:null,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=m,n=l):u=u.next=m,re.lanes|=f,rr|=f;m=i.action,_r&&a(l,m),l=i.hasEagerState?i.eagerState:a(l,m)}else f={lane:m,revertLane:i.revertLane,gesture:i.gesture,action:i.action,hasEagerState:i.hasEagerState,eagerState:i.eagerState,next:null},u===null?(s=u=f,n=l):u=u.next=f,re.lanes|=m,rr|=m;i=i.next}while(i!==null&&i!==t);if(u===null?n=l:u.next=s,!ha(l,e.memoizedState)&&(st=!0,d&&(a=_l,a!==null)))throw a;e.memoizedState=l,e.baseState=n,e.baseQueue=u,o.lastRenderedState=l}return r===null&&(o.lanes=0),[e.memoizedState,o.dispatch]}function jd(e){var t=tt(),a=t.queue;if(a===null)throw Error(A(311));a.lastRenderedReducer=e;var o=a.dispatch,r=a.pending,l=t.memoizedState;if(r!==null){a.pending=null;var n=r=r.next;do l=e(l,n.action),n=n.next;while(n!==r);ha(l,t.memoizedState)||(st=!0),t.memoizedState=l,t.baseQueue===null&&(t.baseState=l),a.lastRenderedState=l}return[l,o]}function Wy(e,t,a){var o=re,r=tt(),l=fe;if(l){if(a===void 0)throw Error(A(407));a=a()}else a=t();var n=!ha((Ce||r).memoizedState,a);if(n&&(r.memoizedState=a,st=!0),r=r.queue,Bm(Zy.bind(null,o,r,e),[e]),r.getSnapshot!==t||n||rt!==null&&rt.memoizedState.tag&1){if(o.flags|=2048,Yl(9,{destroy:void 0},Ky.bind(null,o,r,a,t),null),Ae===null)throw Error(A(349));l||(Lo&127)!==0||Yy(o,t,a)}return a}function Yy(e,t,a){e.flags|=16384,e={getSnapshot:t,value:a},t=re.updateQueue,t===null?(t=ec(),re.updateQueue=t,t.stores=[e]):(a=t.stores,a===null?t.stores=[e]:a.push(e))}function Ky(e,t,a,o){t.value=a,t.getSnapshot=o,Jy(t)&&$y(e)}function Zy(e,t,a){return a(function(){Jy(t)&&$y(e)})}function Jy(e){var t=e.getSnapshot;e=e.value;try{var a=t();return!ha(e,a)}catch{return!0}}function $y(e){var t=jr(e,2);t!==null&&Jt(t,e,2)}function Nf(e){var t=Vt();if(typeof e=="function"){var a=e;if(e=a(),_r){Ho(!0);try{a()}finally{Ho(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Co,lastRenderedState:e},t}function ev(e,t,a,o){return e.baseState=a,Om(e,Ce,typeof o=="function"?o:Co)}function dI(e,t,a,o,r){if(oc(e))throw Error(A(485));if(e=t.action,e!==null){var l={payload:r,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(n){l.listeners.push(n)}};K.T!==null?a(!0):l.isTransition=!1,o(l),a=t.pending,a===null?(l.next=t.pending=l,tv(t,l)):(l.next=a.next,t.pending=a.next=l)}}function tv(e,t){var a=t.action,o=t.payload,r=e.state;if(t.isTransition){var l=K.T,n={};K.T=n;try{var s=a(r,o),u=K.S;u!==null&&u(n,s),ek(e,t,s)}catch(i){Uf(e,t,i)}finally{l!==null&&n.types!==null&&(l.types=n.types),K.T=l}}else try{l=a(r,o),ek(e,t,l)}catch(i){Uf(e,t,i)}}function ek(e,t,a){a!==null&&typeof a=="object"&&typeof a.then=="function"?a.then(function(o){tk(e,t,o)},function(o){return Uf(e,t,o)}):tk(e,t,a)}function tk(e,t,a){t.status="fulfilled",t.value=a,av(t),e.state=a,t=e.pending,t!==null&&(a=t.next,a===t?e.pending=null:(a=a.next,t.next=a,tv(e,a)))}function Uf(e,t,a){var o=e.pending;if(e.pending=null,o!==null){o=o.next;do t.status="rejected",t.reason=a,av(t),t=t.next;while(t!==o)}e.action=null}function av(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function ov(e,t){return t}function ak(e,t){if(fe){var a=Ae.formState;if(a!==null){e:{var o=re;if(fe){if(Pe){t:{for(var r=Pe,l=wa;r.nodeType!==8;){if(!l){r=null;break t}if(r=Aa(r.nextSibling),r===null){r=null;break t}}l=r.data,r=l==="F!"||l==="F"?r:null}if(r){Pe=Aa(r.nextSibling),o=r.data==="F!";break e}}ar(o)}o=!1}o&&(t=a[0])}}return a=Vt(),a.memoizedState=a.baseState=t,o={pending:null,lanes:0,dispatch:null,lastRenderedReducer:ov,lastRenderedState:t},a.queue=o,a=vv.bind(null,re,o),o.dispatch=a,o=Nf(!1),l=qm.bind(null,re,!1,o.queue),o=Vt(),r={state:t,dispatch:null,action:e,pending:null},o.queue=r,a=dI.bind(null,re,r,l,a),r.dispatch=a,o.memoizedState=e,[t,a,!1]}function ok(e){var t=tt();return rv(t,Ce,e)}function rv(e,t,a){if(t=Om(e,t,ov)[0],e=ii(Co)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var o=Os(t)}catch(n){throw n===rn?$i:n}else o=t;t=tt();var r=t.queue,l=r.dispatch;return a!==t.memoizedState&&(re.flags|=2048,Yl(9,{destroy:void 0},fI.bind(null,r,a),null)),[o,l,e]}function fI(e,t){e.action=t}function rk(e){var t=tt(),a=Ce;if(a!==null)return rv(t,a,e);tt(),t=t.memoizedState,a=tt();var o=a.queue.dispatch;return a.memoizedState=e,[t,o,!1]}function Yl(e,t,a,o){return e={tag:e,create:a,deps:o,inst:t,next:null},t=re.updateQueue,t===null&&(t=ec(),re.updateQueue=t),a=t.lastEffect,a===null?t.lastEffect=e.next=e:(o=a.next,a.next=e,e.next=o,t.lastEffect=e),e}function lv(){return tt().memoizedState}function ci(e,t,a,o){var r=Vt();re.flags|=e,r.memoizedState=Yl(1|t,{destroy:void 0},a,o===void 0?null:o)}function ac(e,t,a,o){var r=tt();o=o===void 0?null:o;var l=r.memoizedState.inst;Ce!==null&&o!==null&&Rm(o,Ce.memoizedState.deps)?r.memoizedState=Yl(t,l,a,o):(re.flags|=e,r.memoizedState=Yl(1|t,l,a,o))}function lk(e,t){ci(8390656,8,e,t)}function Bm(e,t){ac(2048,8,e,t)}function mI(e){re.flags|=4;var t=re.updateQueue;if(t===null)t=ec(),re.updateQueue=t,t.events=[e];else{var a=t.events;a===null?t.events=[e]:a.push(e)}}function nv(e){var t=tt().memoizedState;return mI({ref:t,nextImpl:e}),function(){if((ge&2)!==0)throw Error(A(440));return t.impl.apply(void 0,arguments)}}function sv(e,t){return ac(4,2,e,t)}function uv(e,t){return ac(4,4,e,t)}function iv(e,t){if(typeof t=="function"){e=e();var a=t(e);return function(){typeof a=="function"?a():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function cv(e,t,a){a=a!=null?a.concat([e]):null,ac(4,4,iv.bind(null,t,e),a)}function Pm(){}function dv(e,t){var a=tt();t=t===void 0?null:t;var o=a.memoizedState;return t!==null&&Rm(t,o[1])?o[0]:(a.memoizedState=[e,t],e)}function fv(e,t){var a=tt();t=t===void 0?null:t;var o=a.memoizedState;if(t!==null&&Rm(t,o[1]))return o[0];if(o=e(),_r){Ho(!0);try{e()}finally{Ho(!1)}}return a.memoizedState=[o,t],o}function Nm(e,t,a){return a===void 0||(Lo&1073741824)!==0&&(ce&261930)===0?e.memoizedState=t:(e.memoizedState=a,e=eb(),re.lanes|=e,rr|=e,a)}function mv(e,t,a,o){return ha(a,t)?a:Wl.current!==null?(e=Nm(e,a,o),ha(e,t)||(st=!0),e):(Lo&42)===0||(Lo&1073741824)!==0&&(ce&261930)===0?(st=!0,e.memoizedState=a):(e=eb(),re.lanes|=e,rr|=e,t)}function pv(e,t,a,o,r){var l=ke.p;ke.p=l!==0&&8>l?l:8;var n=K.T,s={};K.T=s,qm(e,!1,t,a);try{var u=r(),i=K.S;if(i!==null&&i(s,u),u!==null&&typeof u=="object"&&typeof u.then=="function"){var d=uI(u,o);ns(e,t,d,pa(e))}else ns(e,t,o,pa(e))}catch(m){ns(e,t,{then:function(){},status:"rejected",reason:m},pa())}finally{ke.p=l,n!==null&&s.types!==null&&(n.types=s.types),K.T=n}}function pI(){}function qf(e,t,a,o){if(e.tag!==5)throw Error(A(476));var r=hv(e).queue;pv(e,r,t,Mr,a===null?pI:function(){return gv(e),a(o)})}function hv(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:Mr,baseState:Mr,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Co,lastRenderedState:Mr},next:null};var a={};return t.next={memoizedState:a,baseState:a,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Co,lastRenderedState:a},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function gv(e){var t=hv(e);t.next===null&&(t=e.alternate.memoizedState),ns(e,t.next.queue,{},pa())}function Um(){return Et(Ls)}function kv(){return tt().memoizedState}function yv(){return tt().memoizedState}function hI(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var a=pa();e=Wo(a);var o=Yo(t,e,a);o!==null&&(Jt(o,t,a),os(o,t,a)),t={cache:Sm()},e.payload=t;return}t=t.return}}function gI(e,t,a){var o=pa();a={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},oc(e)?bv(t,a):(a=ym(e,t,a,o),a!==null&&(Jt(a,e,o),xv(a,t,o)))}function vv(e,t,a){var o=pa();ns(e,t,a,o)}function ns(e,t,a,o){var r={lane:o,revertLane:0,gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null};if(oc(e))bv(t,r);else{var l=e.alternate;if(e.lanes===0&&(l===null||l.lanes===0)&&(l=t.lastRenderedReducer,l!==null))try{var n=t.lastRenderedState,s=l(n,a);if(r.hasEagerState=!0,r.eagerState=s,ha(s,n))return Ji(e,t,r,0),Ae===null&&Zi(),!1}catch{}finally{}if(a=ym(e,t,r,o),a!==null)return Jt(a,e,o),xv(a,t,o),!0}return!1}function qm(e,t,a,o){if(o={lane:2,revertLane:Qm(),gesture:null,action:o,hasEagerState:!1,eagerState:null,next:null},oc(e)){if(t)throw Error(A(479))}else t=ym(e,a,o,2),t!==null&&Jt(t,e,2)}function oc(e){var t=e.alternate;return e===re||t!==null&&t===re}function bv(e,t){Fl=Ei=!0;var a=e.pending;a===null?t.next=t:(t.next=a.next,a.next=t),e.pending=t}function xv(e,t,a){if((a&4194048)!==0){var o=t.lanes;o&=e.pendingLanes,a|=o,t.lanes=a,ny(e,a)}}var bs={readContext:Et,use:tc,useCallback:Ye,useContext:Ye,useEffect:Ye,useImperativeHandle:Ye,useLayoutEffect:Ye,useInsertionEffect:Ye,useMemo:Ye,useReducer:Ye,useRef:Ye,useState:Ye,useDebugValue:Ye,useDeferredValue:Ye,useTransition:Ye,useSyncExternalStore:Ye,useId:Ye,useHostTransitionStatus:Ye,useFormState:Ye,useActionState:Ye,useOptimistic:Ye,useMemoCache:Ye,useCacheRefresh:Ye};bs.useEffectEvent=Ye;var Sv={readContext:Et,use:tc,useCallback:function(e,t){return Vt().memoizedState=[e,t===void 0?null:t],e},useContext:Et,useEffect:lk,useImperativeHandle:function(e,t,a){a=a!=null?a.concat([e]):null,ci(4194308,4,iv.bind(null,t,e),a)},useLayoutEffect:function(e,t){return ci(4194308,4,e,t)},useInsertionEffect:function(e,t){ci(4,2,e,t)},useMemo:function(e,t){var a=Vt();t=t===void 0?null:t;var o=e();if(_r){Ho(!0);try{e()}finally{Ho(!1)}}return a.memoizedState=[o,t],o},useReducer:function(e,t,a){var o=Vt();if(a!==void 0){var r=a(t);if(_r){Ho(!0);try{a(t)}finally{Ho(!1)}}}else r=t;return o.memoizedState=o.baseState=r,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:r},o.queue=e,e=e.dispatch=gI.bind(null,re,e),[o.memoizedState,e]},useRef:function(e){var t=Vt();return e={current:e},t.memoizedState=e},useState:function(e){e=Nf(e);var t=e.queue,a=vv.bind(null,re,t);return t.dispatch=a,[e.memoizedState,a]},useDebugValue:Pm,useDeferredValue:function(e,t){var a=Vt();return Nm(a,e,t)},useTransition:function(){var e=Nf(!1);return e=pv.bind(null,re,e.queue,!0,!1),Vt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,a){var o=re,r=Vt();if(fe){if(a===void 0)throw Error(A(407));a=a()}else{if(a=t(),Ae===null)throw Error(A(349));(ce&127)!==0||Yy(o,t,a)}r.memoizedState=a;var l={value:a,getSnapshot:t};return r.queue=l,lk(Zy.bind(null,o,l,e),[e]),o.flags|=2048,Yl(9,{destroy:void 0},Ky.bind(null,o,l,a,t),null),a},useId:function(){var e=Vt(),t=Ae.identifierPrefix;if(fe){var a=Ya,o=Wa;a=(o&~(1<<32-ma(o)-1)).toString(32)+a,t="_"+t+"R_"+a,a=Di++,0<a&&(t+="H"+a.toString(32)),t+="_"}else a=iI++,t="_"+t+"r_"+a.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:Um,useFormState:ak,useActionState:ak,useOptimistic:function(e){var t=Vt();t.memoizedState=t.baseState=e;var a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=a,t=qm.bind(null,re,!0,a),a.dispatch=t,[e,t]},useMemoCache:Mm,useCacheRefresh:function(){return Vt().memoizedState=hI.bind(null,re)},useEffectEvent:function(e){var t=Vt(),a={impl:e};return t.memoizedState=a,function(){if((ge&2)!==0)throw Error(A(440));return a.impl.apply(void 0,arguments)}}},zm={readContext:Et,use:tc,useCallback:dv,useContext:Et,useEffect:Bm,useImperativeHandle:cv,useInsertionEffect:sv,useLayoutEffect:uv,useMemo:fv,useReducer:ii,useRef:lv,useState:function(){return ii(Co)},useDebugValue:Pm,useDeferredValue:function(e,t){var a=tt();return mv(a,Ce.memoizedState,e,t)},useTransition:function(){var e=ii(Co)[0],t=tt().memoizedState;return[typeof e=="boolean"?e:Os(e),t]},useSyncExternalStore:Wy,useId:kv,useHostTransitionStatus:Um,useFormState:ok,useActionState:ok,useOptimistic:function(e,t){var a=tt();return ev(a,Ce,e,t)},useMemoCache:Mm,useCacheRefresh:yv};zm.useEffectEvent=nv;var Lv={readContext:Et,use:tc,useCallback:dv,useContext:Et,useEffect:Bm,useImperativeHandle:cv,useInsertionEffect:sv,useLayoutEffect:uv,useMemo:fv,useReducer:jd,useRef:lv,useState:function(){return jd(Co)},useDebugValue:Pm,useDeferredValue:function(e,t){var a=tt();return Ce===null?Nm(a,e,t):mv(a,Ce.memoizedState,e,t)},useTransition:function(){var e=jd(Co)[0],t=tt().memoizedState;return[typeof e=="boolean"?e:Os(e),t]},useSyncExternalStore:Wy,useId:kv,useHostTransitionStatus:Um,useFormState:rk,useActionState:rk,useOptimistic:function(e,t){var a=tt();return Ce!==null?ev(a,Ce,e,t):(a.baseState=e,[e,a.queue.dispatch])},useMemoCache:Mm,useCacheRefresh:yv};Lv.useEffectEvent=nv;function Xd(e,t,a,o){t=e.memoizedState,a=a(o,t),a=a==null?t:Ne({},t,a),e.memoizedState=a,e.lanes===0&&(e.updateQueue.baseState=a)}var zf={enqueueSetState:function(e,t,a){e=e._reactInternals;var o=pa(),r=Wo(o);r.payload=t,a!=null&&(r.callback=a),t=Yo(e,r,o),t!==null&&(Jt(t,e,o),os(t,e,o))},enqueueReplaceState:function(e,t,a){e=e._reactInternals;var o=pa(),r=Wo(o);r.tag=1,r.payload=t,a!=null&&(r.callback=a),t=Yo(e,r,o),t!==null&&(Jt(t,e,o),os(t,e,o))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var a=pa(),o=Wo(a);o.tag=2,t!=null&&(o.callback=t),t=Yo(e,o,a),t!==null&&(Jt(t,e,a),os(t,e,a))}};function nk(e,t,a,o,r,l,n){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(o,l,n):t.prototype&&t.prototype.isPureReactComponent?!hs(a,o)||!hs(r,l):!0}function sk(e,t,a,o){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(a,o),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(a,o),t.state!==e&&zf.enqueueReplaceState(t,t.state,null)}function Hr(e,t){var a=t;if("ref"in t){a={};for(var o in t)o!=="ref"&&(a[o]=t[o])}if(e=e.defaultProps){a===t&&(a=Ne({},a));for(var r in e)a[r]===void 0&&(a[r]=e[r])}return a}function Cv(e){Li(e)}function Iv(e){console.error(e)}function wv(e){Li(e)}function Mi(e,t){try{var a=e.onUncaughtError;a(t.value,{componentStack:t.stack})}catch(o){setTimeout(function(){throw o})}}function uk(e,t,a){try{var o=e.onCaughtError;o(a.value,{componentStack:a.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(r){setTimeout(function(){throw r})}}function _f(e,t,a){return a=Wo(a),a.tag=3,a.payload={element:null},a.callback=function(){Mi(e,t)},a}function Rv(e){return e=Wo(e),e.tag=3,e}function Av(e,t,a,o){var r=a.type.getDerivedStateFromError;if(typeof r=="function"){var l=o.value;e.payload=function(){return r(l)},e.callback=function(){uk(t,a,o)}}var n=a.stateNode;n!==null&&typeof n.componentDidCatch=="function"&&(e.callback=function(){uk(t,a,o),typeof r!="function"&&(Ko===null?Ko=new Set([this]):Ko.add(this));var s=o.stack;this.componentDidCatch(o.value,{componentStack:s!==null?s:""})})}function kI(e,t,a,o,r){if(a.flags|=32768,o!==null&&typeof o=="object"&&typeof o.then=="function"){if(t=a.alternate,t!==null&&on(t,a,r,!0),a=ga.current,a!==null){switch(a.tag){case 31:case 13:return Ra===null?Ui():a.alternate===null&&Ke===0&&(Ke=3),a.flags&=-257,a.flags|=65536,a.lanes=r,o===Ri?a.flags|=16384:(t=a.updateQueue,t===null?a.updateQueue=new Set([o]):t.add(o),of(e,o,r)),!1;case 22:return a.flags|=65536,o===Ri?a.flags|=16384:(t=a.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([o])},a.updateQueue=t):(a=t.retryQueue,a===null?t.retryQueue=new Set([o]):a.add(o)),of(e,o,r)),!1}throw Error(A(435,a.tag))}return of(e,o,r),Ui(),!1}if(fe)return t=ga.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=r,o!==Rf&&(e=Error(A(422),{cause:o}),ks(Ia(e,a)))):(o!==Rf&&(t=Error(A(423),{cause:o}),ks(Ia(t,a))),e=e.current.alternate,e.flags|=65536,r&=-r,e.lanes|=r,o=Ia(o,a),r=_f(e.stateNode,o,r),Vd(e,r),Ke!==4&&(Ke=2)),!1;var l=Error(A(520),{cause:o});if(l=Ia(l,a),is===null?is=[l]:is.push(l),Ke!==4&&(Ke=2),t===null)return!0;o=Ia(o,a),a=t;do{switch(a.tag){case 3:return a.flags|=65536,e=r&-r,a.lanes|=e,e=_f(a.stateNode,o,e),Vd(a,e),!1;case 1:if(t=a.type,l=a.stateNode,(a.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||l!==null&&typeof l.componentDidCatch=="function"&&(Ko===null||!Ko.has(l))))return a.flags|=65536,r&=-r,a.lanes|=r,r=Rv(r),Av(r,e,a,o),Vd(a,r),!1}a=a.return}while(a!==null);return!1}var _m=Error(A(461)),st=!1;function Rt(e,t,a,o){t.child=e===null?Fy(t,null,a,o):zr(t,e.child,a,o)}function ik(e,t,a,o,r){a=a.render;var l=t.ref;if("ref"in o){var n={};for(var s in o)s!=="ref"&&(n[s]=o[s])}else n=o;return qr(t),o=Am(e,t,a,n,l,r),s=Tm(),e!==null&&!st?(Em(e,t,r),Io(e,t,r)):(fe&&s&&bm(t),t.flags|=1,Rt(e,t,o,r),t.child)}function ck(e,t,a,o,r){if(e===null){var l=a.type;return typeof l=="function"&&!vm(l)&&l.defaultProps===void 0&&a.compare===null?(t.tag=15,t.type=l,Tv(e,t,l,o,r)):(e=si(a.type,null,o,t,t.mode,r),e.ref=t.ref,e.return=t,t.child=e)}if(l=e.child,!Hm(e,r)){var n=l.memoizedProps;if(a=a.compare,a=a!==null?a:hs,a(n,o)&&e.ref===t.ref)return Io(e,t,r)}return t.flags|=1,e=vo(l,o),e.ref=t.ref,e.return=t,t.child=e}function Tv(e,t,a,o,r){if(e!==null){var l=e.memoizedProps;if(hs(l,o)&&e.ref===t.ref)if(st=!1,t.pendingProps=o=l,Hm(e,r))(e.flags&131072)!==0&&(st=!0);else return t.lanes=e.lanes,Io(e,t,r)}return Hf(e,t,a,o,r)}function Ev(e,t,a,o){var r=o.children,l=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),o.mode==="hidden"){if((t.flags&128)!==0){if(l=l!==null?l.baseLanes|a:a,e!==null){for(o=t.child=e.child,r=0;o!==null;)r=r|o.lanes|o.childLanes,o=o.sibling;o=r&~l}else o=0,t.child=null;return dk(e,t,l,a,o)}if((a&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&ui(t,l!==null?l.cachePool:null),l!==null?$g(t,l):Bf(),jy(t);else return o=t.lanes=536870912,dk(e,t,l!==null?l.baseLanes|a:a,a,o)}else l!==null?(ui(t,l.cachePool),$g(t,l),zo(t),t.memoizedState=null):(e!==null&&ui(t,null),Bf(),zo(t));return Rt(e,t,r,a),t.child}function Zn(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function dk(e,t,a,o,r){var l=Lm();return l=l===null?null:{parent:nt._currentValue,pool:l},t.memoizedState={baseLanes:a,cachePool:l},e!==null&&ui(t,null),Bf(),jy(t),e!==null&&on(e,t,o,!0),t.childLanes=r,null}function di(e,t){return t=Oi({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function fk(e,t,a){return zr(t,e.child,null,a),e=di(t,t.pendingProps),e.flags|=2,ua(t),t.memoizedState=null,e}function yI(e,t,a){var o=t.pendingProps,r=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(fe){if(o.mode==="hidden")return e=di(t,o),t.lanes=536870912,Zn(null,e);if(Pf(t),(e=Pe)?(e=Sb(e,wa),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:tr!==null?{id:Wa,overflow:Ya}:null,retryLane:536870912,hydrationErrors:null},a=Py(e),a.return=t,t.child=a,Tt=t,Pe=null)):e=null,e===null)throw ar(t);return t.lanes=536870912,null}return di(t,o)}var l=e.memoizedState;if(l!==null){var n=l.dehydrated;if(Pf(t),r)if(t.flags&256)t.flags&=-257,t=fk(e,t,a);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(A(558));else if(st||on(e,t,a,!1),r=(a&e.childLanes)!==0,st||r){if(o=Ae,o!==null&&(n=sy(o,a),n!==0&&n!==l.retryLane))throw l.retryLane=n,jr(e,n),Jt(o,e,n),_m;Ui(),t=fk(e,t,a)}else e=l.treeContext,Pe=Aa(n.nextSibling),Tt=t,fe=!0,Qo=null,wa=!1,e!==null&&Uy(t,e),t=di(t,o),t.flags|=4096;return t}return e=vo(e.child,{mode:o.mode,children:o.children}),e.ref=t.ref,t.child=e,e.return=t,e}function fi(e,t){var a=t.ref;if(a===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof a!="function"&&typeof a!="object")throw Error(A(284));(e===null||e.ref!==a)&&(t.flags|=4194816)}}function Hf(e,t,a,o,r){return qr(t),a=Am(e,t,a,o,void 0,r),o=Tm(),e!==null&&!st?(Em(e,t,r),Io(e,t,r)):(fe&&o&&bm(t),t.flags|=1,Rt(e,t,a,r),t.child)}function mk(e,t,a,o,r,l){return qr(t),t.updateQueue=null,a=Qy(t,o,a,r),Xy(e),o=Tm(),e!==null&&!st?(Em(e,t,l),Io(e,t,l)):(fe&&o&&bm(t),t.flags|=1,Rt(e,t,a,l),t.child)}function pk(e,t,a,o,r){if(qr(t),t.stateNode===null){var l=Ol,n=a.contextType;typeof n=="object"&&n!==null&&(l=Et(n)),l=new a(o,l),t.memoizedState=l.state!==null&&l.state!==void 0?l.state:null,l.updater=zf,t.stateNode=l,l._reactInternals=t,l=t.stateNode,l.props=o,l.state=t.memoizedState,l.refs={},Im(t),n=a.contextType,l.context=typeof n=="object"&&n!==null?Et(n):Ol,l.state=t.memoizedState,n=a.getDerivedStateFromProps,typeof n=="function"&&(Xd(t,a,n,o),l.state=t.memoizedState),typeof a.getDerivedStateFromProps=="function"||typeof l.getSnapshotBeforeUpdate=="function"||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(n=l.state,typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount(),n!==l.state&&zf.enqueueReplaceState(l,l.state,null),ls(t,o,l,r),rs(),l.state=t.memoizedState),typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!0}else if(e===null){l=t.stateNode;var s=t.memoizedProps,u=Hr(a,s);l.props=u;var i=l.context,d=a.contextType;n=Ol,typeof d=="object"&&d!==null&&(n=Et(d));var m=a.getDerivedStateFromProps;d=typeof m=="function"||typeof l.getSnapshotBeforeUpdate=="function",s=t.pendingProps!==s,d||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(s||i!==n)&&sk(t,l,o,n),No=!1;var f=t.memoizedState;l.state=f,ls(t,o,l,r),rs(),i=t.memoizedState,s||f!==i||No?(typeof m=="function"&&(Xd(t,a,m,o),i=t.memoizedState),(u=No||nk(t,a,u,o,f,i,n))?(d||typeof l.UNSAFE_componentWillMount!="function"&&typeof l.componentWillMount!="function"||(typeof l.componentWillMount=="function"&&l.componentWillMount(),typeof l.UNSAFE_componentWillMount=="function"&&l.UNSAFE_componentWillMount()),typeof l.componentDidMount=="function"&&(t.flags|=4194308)):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=o,t.memoizedState=i),l.props=o,l.state=i,l.context=n,o=u):(typeof l.componentDidMount=="function"&&(t.flags|=4194308),o=!1)}else{l=t.stateNode,Mf(e,t),n=t.memoizedProps,d=Hr(a,n),l.props=d,m=t.pendingProps,f=l.context,i=a.contextType,u=Ol,typeof i=="object"&&i!==null&&(u=Et(i)),s=a.getDerivedStateFromProps,(i=typeof s=="function"||typeof l.getSnapshotBeforeUpdate=="function")||typeof l.UNSAFE_componentWillReceiveProps!="function"&&typeof l.componentWillReceiveProps!="function"||(n!==m||f!==u)&&sk(t,l,o,u),No=!1,f=t.memoizedState,l.state=f,ls(t,o,l,r),rs();var g=t.memoizedState;n!==m||f!==g||No||e!==null&&e.dependencies!==null&&wi(e.dependencies)?(typeof s=="function"&&(Xd(t,a,s,o),g=t.memoizedState),(d=No||nk(t,a,d,o,f,g,u)||e!==null&&e.dependencies!==null&&wi(e.dependencies))?(i||typeof l.UNSAFE_componentWillUpdate!="function"&&typeof l.componentWillUpdate!="function"||(typeof l.componentWillUpdate=="function"&&l.componentWillUpdate(o,g,u),typeof l.UNSAFE_componentWillUpdate=="function"&&l.UNSAFE_componentWillUpdate(o,g,u)),typeof l.componentDidUpdate=="function"&&(t.flags|=4),typeof l.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=1024),t.memoizedProps=o,t.memoizedState=g),l.props=o,l.state=g,l.context=u,o=d):(typeof l.componentDidUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=4),typeof l.getSnapshotBeforeUpdate!="function"||n===e.memoizedProps&&f===e.memoizedState||(t.flags|=1024),o=!1)}return l=o,fi(e,t),o=(t.flags&128)!==0,l||o?(l=t.stateNode,a=o&&typeof a.getDerivedStateFromError!="function"?null:l.render(),t.flags|=1,e!==null&&o?(t.child=zr(t,e.child,null,r),t.child=zr(t,null,a,r)):Rt(e,t,a,r),t.memoizedState=l.state,e=t.child):e=Io(e,t,r),e}function hk(e,t,a,o){return Ur(),t.flags|=256,Rt(e,t,a,o),t.child}var Qd={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Wd(e){return{baseLanes:e,cachePool:zy()}}function Yd(e,t,a){return e=e!==null?e.childLanes&~a:0,t&&(e|=ca),e}function Dv(e,t,a){var o=t.pendingProps,r=!1,l=(t.flags&128)!==0,n;if((n=l)||(n=e!==null&&e.memoizedState===null?!1:(et.current&2)!==0),n&&(r=!0,t.flags&=-129),n=(t.flags&32)!==0,t.flags&=-33,e===null){if(fe){if(r?qo(t):zo(t),(e=Pe)?(e=Sb(e,wa),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:tr!==null?{id:Wa,overflow:Ya}:null,retryLane:536870912,hydrationErrors:null},a=Py(e),a.return=t,t.child=a,Tt=t,Pe=null)):e=null,e===null)throw ar(t);return tm(e)?t.lanes=32:t.lanes=536870912,null}var s=o.children;return o=o.fallback,r?(zo(t),r=t.mode,s=Oi({mode:"hidden",children:s},r),o=Or(o,r,a,null),s.return=t,o.return=t,s.sibling=o,t.child=s,o=t.child,o.memoizedState=Wd(a),o.childLanes=Yd(e,n,a),t.memoizedState=Qd,Zn(null,o)):(qo(t),Ff(t,s))}var u=e.memoizedState;if(u!==null&&(s=u.dehydrated,s!==null)){if(l)t.flags&256?(qo(t),t.flags&=-257,t=Kd(e,t,a)):t.memoizedState!==null?(zo(t),t.child=e.child,t.flags|=128,t=null):(zo(t),s=o.fallback,r=t.mode,o=Oi({mode:"visible",children:o.children},r),s=Or(s,r,a,null),s.flags|=2,o.return=t,s.return=t,o.sibling=s,t.child=o,zr(t,e.child,null,a),o=t.child,o.memoizedState=Wd(a),o.childLanes=Yd(e,n,a),t.memoizedState=Qd,t=Zn(null,o));else if(qo(t),tm(s)){if(n=s.nextSibling&&s.nextSibling.dataset,n)var i=n.dgst;n=i,o=Error(A(419)),o.stack="",o.digest=n,ks({value:o,source:null,stack:null}),t=Kd(e,t,a)}else if(st||on(e,t,a,!1),n=(a&e.childLanes)!==0,st||n){if(n=Ae,n!==null&&(o=sy(n,a),o!==0&&o!==u.retryLane))throw u.retryLane=o,jr(e,o),Jt(n,e,o),_m;em(s)||Ui(),t=Kd(e,t,a)}else em(s)?(t.flags|=192,t.child=e.child,t=null):(e=u.treeContext,Pe=Aa(s.nextSibling),Tt=t,fe=!0,Qo=null,wa=!1,e!==null&&Uy(t,e),t=Ff(t,o.children),t.flags|=4096);return t}return r?(zo(t),s=o.fallback,r=t.mode,u=e.child,i=u.sibling,o=vo(u,{mode:"hidden",children:o.children}),o.subtreeFlags=u.subtreeFlags&65011712,i!==null?s=vo(i,s):(s=Or(s,r,a,null),s.flags|=2),s.return=t,o.return=t,o.sibling=s,t.child=o,Zn(null,o),o=t.child,s=e.child.memoizedState,s===null?s=Wd(a):(r=s.cachePool,r!==null?(u=nt._currentValue,r=r.parent!==u?{parent:u,pool:u}:r):r=zy(),s={baseLanes:s.baseLanes|a,cachePool:r}),o.memoizedState=s,o.childLanes=Yd(e,n,a),t.memoizedState=Qd,Zn(e.child,o)):(qo(t),a=e.child,e=a.sibling,a=vo(a,{mode:"visible",children:o.children}),a.return=t,a.sibling=null,e!==null&&(n=t.deletions,n===null?(t.deletions=[e],t.flags|=16):n.push(e)),t.child=a,t.memoizedState=null,a)}function Ff(e,t){return t=Oi({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function Oi(e,t){return e=ia(22,e,null,t),e.lanes=0,e}function Kd(e,t,a){return zr(t,e.child,null,a),e=Ff(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function gk(e,t,a){e.lanes|=t;var o=e.alternate;o!==null&&(o.lanes|=t),Tf(e.return,t,a)}function Zd(e,t,a,o,r,l){var n=e.memoizedState;n===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:o,tail:a,tailMode:r,treeForkCount:l}:(n.isBackwards=t,n.rendering=null,n.renderingStartTime=0,n.last=o,n.tail=a,n.tailMode=r,n.treeForkCount=l)}function Mv(e,t,a){var o=t.pendingProps,r=o.revealOrder,l=o.tail;o=o.children;var n=et.current,s=(n&2)!==0;if(s?(n=n&1|2,t.flags|=128):n&=1,Ee(et,n),Rt(e,t,o,a),o=fe?gs:0,!s&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&gk(e,a,t);else if(e.tag===19)gk(e,a,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(r){case"forwards":for(a=t.child,r=null;a!==null;)e=a.alternate,e!==null&&Ti(e)===null&&(r=a),a=a.sibling;a=r,a===null?(r=t.child,t.child=null):(r=a.sibling,a.sibling=null),Zd(t,!1,r,a,l,o);break;case"backwards":case"unstable_legacy-backwards":for(a=null,r=t.child,t.child=null;r!==null;){if(e=r.alternate,e!==null&&Ti(e)===null){t.child=r;break}e=r.sibling,r.sibling=a,a=r,r=e}Zd(t,!0,a,null,l,o);break;case"together":Zd(t,!1,null,null,void 0,o);break;default:t.memoizedState=null}return t.child}function Io(e,t,a){if(e!==null&&(t.dependencies=e.dependencies),rr|=t.lanes,(a&t.childLanes)===0)if(e!==null){if(on(e,t,a,!1),(a&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(A(153));if(t.child!==null){for(e=t.child,a=vo(e,e.pendingProps),t.child=a,a.return=t;e.sibling!==null;)e=e.sibling,a=a.sibling=vo(e,e.pendingProps),a.return=t;a.sibling=null}return t.child}function Hm(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&wi(e)))}function vI(e,t,a){switch(t.tag){case 3:vi(t,t.stateNode.containerInfo),Uo(t,nt,e.memoizedState.cache),Ur();break;case 27:case 5:gf(t);break;case 4:vi(t,t.stateNode.containerInfo);break;case 10:Uo(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,Pf(t),null;break;case 13:var o=t.memoizedState;if(o!==null)return o.dehydrated!==null?(qo(t),t.flags|=128,null):(a&t.child.childLanes)!==0?Dv(e,t,a):(qo(t),e=Io(e,t,a),e!==null?e.sibling:null);qo(t);break;case 19:var r=(e.flags&128)!==0;if(o=(a&t.childLanes)!==0,o||(on(e,t,a,!1),o=(a&t.childLanes)!==0),r){if(o)return Mv(e,t,a);t.flags|=128}if(r=t.memoizedState,r!==null&&(r.rendering=null,r.tail=null,r.lastEffect=null),Ee(et,et.current),o)break;return null;case 22:return t.lanes=0,Ev(e,t,a,t.pendingProps);case 24:Uo(t,nt,e.memoizedState.cache)}return Io(e,t,a)}function Ov(e,t,a){if(e!==null)if(e.memoizedProps!==t.pendingProps)st=!0;else{if(!Hm(e,a)&&(t.flags&128)===0)return st=!1,vI(e,t,a);st=(e.flags&131072)!==0}else st=!1,fe&&(t.flags&1048576)!==0&&Ny(t,gs,t.index);switch(t.lanes=0,t.tag){case 16:e:{var o=t.pendingProps;if(e=Er(t.elementType),t.type=e,typeof e=="function")vm(e)?(o=Hr(e,o),t.tag=1,t=pk(null,t,e,o,a)):(t.tag=0,t=Hf(null,t,e,o,a));else{if(e!=null){var r=e.$$typeof;if(r===lm){t.tag=11,t=ik(null,t,e,o,a);break e}else if(r===nm){t.tag=14,t=ck(null,t,e,o,a);break e}}throw t=pf(e)||e,Error(A(306,t,""))}}return t;case 0:return Hf(e,t,t.type,t.pendingProps,a);case 1:return o=t.type,r=Hr(o,t.pendingProps),pk(e,t,o,r,a);case 3:e:{if(vi(t,t.stateNode.containerInfo),e===null)throw Error(A(387));o=t.pendingProps;var l=t.memoizedState;r=l.element,Mf(e,t),ls(t,o,null,a);var n=t.memoizedState;if(o=n.cache,Uo(t,nt,o),o!==l.cache&&Ef(t,[nt],a,!0),rs(),o=n.element,l.isDehydrated)if(l={element:o,isDehydrated:!1,cache:n.cache},t.updateQueue.baseState=l,t.memoizedState=l,t.flags&256){t=hk(e,t,o,a);break e}else if(o!==r){r=Ia(Error(A(424)),t),ks(r),t=hk(e,t,o,a);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(Pe=Aa(e.firstChild),Tt=t,fe=!0,Qo=null,wa=!0,a=Fy(t,null,o,a),t.child=a;a;)a.flags=a.flags&-3|4096,a=a.sibling}else{if(Ur(),o===r){t=Io(e,t,a);break e}Rt(e,t,o,a)}t=t.child}return t;case 26:return fi(e,t),e===null?(a=qk(t.type,null,t.pendingProps,null))?t.memoizedState=a:fe||(a=t.type,e=t.pendingProps,o=Hi(Xo.current).createElement(a),o[At]=t,o[$t]=e,Dt(o,a,e),Lt(o),t.stateNode=o):t.memoizedState=qk(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return gf(t),e===null&&fe&&(o=t.stateNode=Lb(t.type,t.pendingProps,Xo.current),Tt=t,wa=!0,r=Pe,nr(t.type)?(am=r,Pe=Aa(o.firstChild)):Pe=r),Rt(e,t,t.pendingProps.children,a),fi(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&fe&&((r=o=Pe)&&(o=QI(o,t.type,t.pendingProps,wa),o!==null?(t.stateNode=o,Tt=t,Pe=Aa(o.firstChild),wa=!1,r=!0):r=!1),r||ar(t)),gf(t),r=t.type,l=t.pendingProps,n=e!==null?e.memoizedProps:null,o=l.children,Jf(r,l)?o=null:n!==null&&Jf(r,n)&&(t.flags|=32),t.memoizedState!==null&&(r=Am(e,t,cI,null,null,a),Ls._currentValue=r),fi(e,t),Rt(e,t,o,a),t.child;case 6:return e===null&&fe&&((e=a=Pe)&&(a=WI(a,t.pendingProps,wa),a!==null?(t.stateNode=a,Tt=t,Pe=null,e=!0):e=!1),e||ar(t)),null;case 13:return Dv(e,t,a);case 4:return vi(t,t.stateNode.containerInfo),o=t.pendingProps,e===null?t.child=zr(t,null,o,a):Rt(e,t,o,a),t.child;case 11:return ik(e,t,t.type,t.pendingProps,a);case 7:return Rt(e,t,t.pendingProps,a),t.child;case 8:return Rt(e,t,t.pendingProps.children,a),t.child;case 12:return Rt(e,t,t.pendingProps.children,a),t.child;case 10:return o=t.pendingProps,Uo(t,t.type,o.value),Rt(e,t,o.children,a),t.child;case 9:return r=t.type._context,o=t.pendingProps.children,qr(t),r=Et(r),o=o(r),t.flags|=1,Rt(e,t,o,a),t.child;case 14:return ck(e,t,t.type,t.pendingProps,a);case 15:return Tv(e,t,t.type,t.pendingProps,a);case 19:return Mv(e,t,a);case 31:return yI(e,t,a);case 22:return Ev(e,t,a,t.pendingProps);case 24:return qr(t),o=Et(nt),e===null?(r=Lm(),r===null&&(r=Ae,l=Sm(),r.pooledCache=l,l.refCount++,l!==null&&(r.pooledCacheLanes|=a),r=l),t.memoizedState={parent:o,cache:r},Im(t),Uo(t,nt,r)):((e.lanes&a)!==0&&(Mf(e,t),ls(t,null,null,a),rs()),r=e.memoizedState,l=t.memoizedState,r.parent!==o?(r={parent:o,cache:o},t.memoizedState=r,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=r),Uo(t,nt,o)):(o=l.cache,Uo(t,nt,o),o!==r.cache&&Ef(t,[nt],a,!0))),Rt(e,t,t.pendingProps.children,a),t.child;case 29:throw t.pendingProps}throw Error(A(156,t.tag))}function io(e){e.flags|=4}function Jd(e,t,a,o,r){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(r&335544128)===r)if(e.stateNode.complete)e.flags|=8192;else if(ob())e.flags|=8192;else throw Pr=Ri,Cm}else e.flags&=-16777217}function kk(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!wb(t))if(ob())e.flags|=8192;else throw Pr=Ri,Cm}function Ku(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?ry():536870912,e.lanes|=t,Kl|=t)}function Vn(e,t){if(!fe)switch(e.tailMode){case"hidden":t=e.tail;for(var a=null;t!==null;)t.alternate!==null&&(a=t),t=t.sibling;a===null?e.tail=null:a.sibling=null;break;case"collapsed":a=e.tail;for(var o=null;a!==null;)a.alternate!==null&&(o=a),a=a.sibling;o===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:o.sibling=null}}function Be(e){var t=e.alternate!==null&&e.alternate.child===e.child,a=0,o=0;if(t)for(var r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags&65011712,o|=r.flags&65011712,r.return=e,r=r.sibling;else for(r=e.child;r!==null;)a|=r.lanes|r.childLanes,o|=r.subtreeFlags,o|=r.flags,r.return=e,r=r.sibling;return e.subtreeFlags|=o,e.childLanes=a,t}function bI(e,t,a){var o=t.pendingProps;switch(xm(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return Be(t),null;case 1:return Be(t),null;case 3:return a=t.stateNode,o=null,e!==null&&(o=e.memoizedState.cache),t.memoizedState.cache!==o&&(t.flags|=2048),bo(nt),Vl(),a.pendingContext&&(a.context=a.pendingContext,a.pendingContext=null),(e===null||e.child===null)&&(xl(t)?io(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,Gd())),Be(t),null;case 26:var r=t.type,l=t.memoizedState;return e===null?(io(t),l!==null?(Be(t),kk(t,l)):(Be(t),Jd(t,r,null,o,a))):l?l!==e.memoizedState?(io(t),Be(t),kk(t,l)):(Be(t),t.flags&=-16777217):(e=e.memoizedProps,e!==o&&io(t),Be(t),Jd(t,r,e,o,a)),null;case 27:if(bi(t),a=Xo.current,r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&io(t);else{if(!o){if(t.stateNode===null)throw Error(A(166));return Be(t),null}e=Za.current,xl(t)?Xg(t,e):(e=Lb(r,o,a),t.stateNode=e,io(t))}return Be(t),null;case 5:if(bi(t),r=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==o&&io(t);else{if(!o){if(t.stateNode===null)throw Error(A(166));return Be(t),null}if(l=Za.current,xl(t))Xg(t,l);else{var n=Hi(Xo.current);switch(l){case 1:l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case 2:l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;default:switch(r){case"svg":l=n.createElementNS("http://www.w3.org/2000/svg",r);break;case"math":l=n.createElementNS("http://www.w3.org/1998/Math/MathML",r);break;case"script":l=n.createElement("div"),l.innerHTML="<script><\/script>",l=l.removeChild(l.firstChild);break;case"select":l=typeof o.is=="string"?n.createElement("select",{is:o.is}):n.createElement("select"),o.multiple?l.multiple=!0:o.size&&(l.size=o.size);break;default:l=typeof o.is=="string"?n.createElement(r,{is:o.is}):n.createElement(r)}}l[At]=t,l[$t]=o;e:for(n=t.child;n!==null;){if(n.tag===5||n.tag===6)l.appendChild(n.stateNode);else if(n.tag!==4&&n.tag!==27&&n.child!==null){n.child.return=n,n=n.child;continue}if(n===t)break e;for(;n.sibling===null;){if(n.return===null||n.return===t)break e;n=n.return}n.sibling.return=n.return,n=n.sibling}t.stateNode=l;e:switch(Dt(l,r,o),r){case"button":case"input":case"select":case"textarea":o=!!o.autoFocus;break e;case"img":o=!0;break e;default:o=!1}o&&io(t)}}return Be(t),Jd(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,a),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==o&&io(t);else{if(typeof o!="string"&&t.stateNode===null)throw Error(A(166));if(e=Xo.current,xl(t)){if(e=t.stateNode,a=t.memoizedProps,o=null,r=Tt,r!==null)switch(r.tag){case 27:case 5:o=r.memoizedProps}e[At]=t,e=!!(e.nodeValue===a||o!==null&&o.suppressHydrationWarning===!0||vb(e.nodeValue,a)),e||ar(t,!0)}else e=Hi(e).createTextNode(o),e[At]=t,t.stateNode=e}return Be(t),null;case 31:if(a=t.memoizedState,e===null||e.memoizedState!==null){if(o=xl(t),a!==null){if(e===null){if(!o)throw Error(A(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(A(557));e[At]=t}else Ur(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Be(t),e=!1}else a=Gd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=a),e=!0;if(!e)return t.flags&256?(ua(t),t):(ua(t),null);if((t.flags&128)!==0)throw Error(A(558))}return Be(t),null;case 13:if(o=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(r=xl(t),o!==null&&o.dehydrated!==null){if(e===null){if(!r)throw Error(A(318));if(r=t.memoizedState,r=r!==null?r.dehydrated:null,!r)throw Error(A(317));r[At]=t}else Ur(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;Be(t),r=!1}else r=Gd(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=r),r=!0;if(!r)return t.flags&256?(ua(t),t):(ua(t),null)}return ua(t),(t.flags&128)!==0?(t.lanes=a,t):(a=o!==null,e=e!==null&&e.memoizedState!==null,a&&(o=t.child,r=null,o.alternate!==null&&o.alternate.memoizedState!==null&&o.alternate.memoizedState.cachePool!==null&&(r=o.alternate.memoizedState.cachePool.pool),l=null,o.memoizedState!==null&&o.memoizedState.cachePool!==null&&(l=o.memoizedState.cachePool.pool),l!==r&&(o.flags|=2048)),a!==e&&a&&(t.child.flags|=8192),Ku(t,t.updateQueue),Be(t),null);case 4:return Vl(),e===null&&Wm(t.stateNode.containerInfo),Be(t),null;case 10:return bo(t.type),Be(t),null;case 19:if(Ct(et),o=t.memoizedState,o===null)return Be(t),null;if(r=(t.flags&128)!==0,l=o.rendering,l===null)if(r)Vn(o,!1);else{if(Ke!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(l=Ti(e),l!==null){for(t.flags|=128,Vn(o,!1),e=l.updateQueue,t.updateQueue=e,Ku(t,e),t.subtreeFlags=0,e=a,a=t.child;a!==null;)By(a,e),a=a.sibling;return Ee(et,et.current&1|2),fe&&po(t,o.treeForkCount),t.child}e=e.sibling}o.tail!==null&&da()>Pi&&(t.flags|=128,r=!0,Vn(o,!1),t.lanes=4194304)}else{if(!r)if(e=Ti(l),e!==null){if(t.flags|=128,r=!0,e=e.updateQueue,t.updateQueue=e,Ku(t,e),Vn(o,!0),o.tail===null&&o.tailMode==="hidden"&&!l.alternate&&!fe)return Be(t),null}else 2*da()-o.renderingStartTime>Pi&&a!==536870912&&(t.flags|=128,r=!0,Vn(o,!1),t.lanes=4194304);o.isBackwards?(l.sibling=t.child,t.child=l):(e=o.last,e!==null?e.sibling=l:t.child=l,o.last=l)}return o.tail!==null?(e=o.tail,o.rendering=e,o.tail=e.sibling,o.renderingStartTime=da(),e.sibling=null,a=et.current,Ee(et,r?a&1|2:a&1),fe&&po(t,o.treeForkCount),e):(Be(t),null);case 22:case 23:return ua(t),wm(),o=t.memoizedState!==null,e!==null?e.memoizedState!==null!==o&&(t.flags|=8192):o&&(t.flags|=8192),o?(a&536870912)!==0&&(t.flags&128)===0&&(Be(t),t.subtreeFlags&6&&(t.flags|=8192)):Be(t),a=t.updateQueue,a!==null&&Ku(t,a.retryQueue),a=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),o=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(o=t.memoizedState.cachePool.pool),o!==a&&(t.flags|=2048),e!==null&&Ct(Br),null;case 24:return a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),bo(nt),Be(t),null;case 25:return null;case 30:return null}throw Error(A(156,t.tag))}function xI(e,t){switch(xm(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return bo(nt),Vl(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return bi(t),null;case 31:if(t.memoizedState!==null){if(ua(t),t.alternate===null)throw Error(A(340));Ur()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(ua(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(A(340));Ur()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return Ct(et),null;case 4:return Vl(),null;case 10:return bo(t.type),null;case 22:case 23:return ua(t),wm(),e!==null&&Ct(Br),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return bo(nt),null;case 25:return null;default:return null}}function Bv(e,t){switch(xm(t),t.tag){case 3:bo(nt),Vl();break;case 26:case 27:case 5:bi(t);break;case 4:Vl();break;case 31:t.memoizedState!==null&&ua(t);break;case 13:ua(t);break;case 19:Ct(et);break;case 10:bo(t.type);break;case 22:case 23:ua(t),wm(),e!==null&&Ct(Br);break;case 24:bo(nt)}}function Bs(e,t){try{var a=t.updateQueue,o=a!==null?a.lastEffect:null;if(o!==null){var r=o.next;a=r;do{if((a.tag&e)===e){o=void 0;var l=a.create,n=a.inst;o=l(),n.destroy=o}a=a.next}while(a!==r)}}catch(s){Se(t,t.return,s)}}function or(e,t,a){try{var o=t.updateQueue,r=o!==null?o.lastEffect:null;if(r!==null){var l=r.next;o=l;do{if((o.tag&e)===e){var n=o.inst,s=n.destroy;if(s!==void 0){n.destroy=void 0,r=t;var u=a,i=s;try{i()}catch(d){Se(r,u,d)}}}o=o.next}while(o!==l)}}catch(d){Se(t,t.return,d)}}function Pv(e){var t=e.updateQueue;if(t!==null){var a=e.stateNode;try{Vy(t,a)}catch(o){Se(e,e.return,o)}}}function Nv(e,t,a){a.props=Hr(e.type,e.memoizedProps),a.state=e.memoizedState;try{a.componentWillUnmount()}catch(o){Se(e,t,o)}}function ss(e,t){try{var a=e.ref;if(a!==null){switch(e.tag){case 26:case 27:case 5:var o=e.stateNode;break;case 30:o=e.stateNode;break;default:o=e.stateNode}typeof a=="function"?e.refCleanup=a(o):a.current=o}}catch(r){Se(e,t,r)}}function Ka(e,t){var a=e.ref,o=e.refCleanup;if(a!==null)if(typeof o=="function")try{o()}catch(r){Se(e,t,r)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof a=="function")try{a(null)}catch(r){Se(e,t,r)}else a.current=null}function Uv(e){var t=e.type,a=e.memoizedProps,o=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":a.autoFocus&&o.focus();break e;case"img":a.src?o.src=a.src:a.srcSet&&(o.srcset=a.srcSet)}}catch(r){Se(e,e.return,r)}}function $d(e,t,a){try{var o=e.stateNode;HI(o,e.type,a,t),o[$t]=t}catch(r){Se(e,e.return,r)}}function qv(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&nr(e.type)||e.tag===4}function ef(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||qv(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&nr(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function Gf(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?(a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a).insertBefore(e,t):(t=a.nodeType===9?a.body:a.nodeName==="HTML"?a.ownerDocument.body:a,t.appendChild(e),a=a._reactRootContainer,a!=null||t.onclick!==null||(t.onclick=ko));else if(o!==4&&(o===27&&nr(e.type)&&(a=e.stateNode,t=null),e=e.child,e!==null))for(Gf(e,t,a),e=e.sibling;e!==null;)Gf(e,t,a),e=e.sibling}function Bi(e,t,a){var o=e.tag;if(o===5||o===6)e=e.stateNode,t?a.insertBefore(e,t):a.appendChild(e);else if(o!==4&&(o===27&&nr(e.type)&&(a=e.stateNode),e=e.child,e!==null))for(Bi(e,t,a),e=e.sibling;e!==null;)Bi(e,t,a),e=e.sibling}function zv(e){var t=e.stateNode,a=e.memoizedProps;try{for(var o=e.type,r=t.attributes;r.length;)t.removeAttributeNode(r[0]);Dt(t,o,a),t[At]=e,t[$t]=a}catch(l){Se(e,e.return,l)}}var ho=!1,lt=!1,tf=!1,yk=typeof WeakSet=="function"?WeakSet:Set,St=null;function SI(e,t){if(e=e.containerInfo,Kf=ji,e=wy(e),gm(e)){if("selectionStart"in e)var a={start:e.selectionStart,end:e.selectionEnd};else e:{a=(a=e.ownerDocument)&&a.defaultView||window;var o=a.getSelection&&a.getSelection();if(o&&o.rangeCount!==0){a=o.anchorNode;var r=o.anchorOffset,l=o.focusNode;o=o.focusOffset;try{a.nodeType,l.nodeType}catch{a=null;break e}var n=0,s=-1,u=-1,i=0,d=0,m=e,f=null;t:for(;;){for(var g;m!==a||r!==0&&m.nodeType!==3||(s=n+r),m!==l||o!==0&&m.nodeType!==3||(u=n+o),m.nodeType===3&&(n+=m.nodeValue.length),(g=m.firstChild)!==null;)f=m,m=g;for(;;){if(m===e)break t;if(f===a&&++i===r&&(s=n),f===l&&++d===o&&(u=n),(g=m.nextSibling)!==null)break;m=f,f=m.parentNode}m=g}a=s===-1||u===-1?null:{start:s,end:u}}else a=null}a=a||{start:0,end:0}}else a=null;for(Zf={focusedElem:e,selectionRange:a},ji=!1,St=t;St!==null;)if(t=St,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,St=e;else for(;St!==null;){switch(t=St,l=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(a=0;a<e.length;a++)r=e[a],r.ref.impl=r.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&l!==null){e=void 0,a=t,r=l.memoizedProps,l=l.memoizedState,o=a.stateNode;try{var L=Hr(a.type,r);e=o.getSnapshotBeforeUpdate(L,l),o.__reactInternalSnapshotBeforeUpdate=e}catch(k){Se(a,a.return,k)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,a=e.nodeType,a===9)$f(e);else if(a===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":$f(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(A(163))}if(e=t.sibling,e!==null){e.return=t.return,St=e;break}St=t.return}}function _v(e,t,a){var o=a.flags;switch(a.tag){case 0:case 11:case 15:fo(e,a),o&4&&Bs(5,a);break;case 1:if(fo(e,a),o&4)if(e=a.stateNode,t===null)try{e.componentDidMount()}catch(n){Se(a,a.return,n)}else{var r=Hr(a.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(r,t,e.__reactInternalSnapshotBeforeUpdate)}catch(n){Se(a,a.return,n)}}o&64&&Pv(a),o&512&&ss(a,a.return);break;case 3:if(fo(e,a),o&64&&(e=a.updateQueue,e!==null)){if(t=null,a.child!==null)switch(a.child.tag){case 27:case 5:t=a.child.stateNode;break;case 1:t=a.child.stateNode}try{Vy(e,t)}catch(n){Se(a,a.return,n)}}break;case 27:t===null&&o&4&&zv(a);case 26:case 5:fo(e,a),t===null&&o&4&&Uv(a),o&512&&ss(a,a.return);break;case 12:fo(e,a);break;case 31:fo(e,a),o&4&&Gv(e,a);break;case 13:fo(e,a),o&4&&Vv(e,a),o&64&&(e=a.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(a=DI.bind(null,a),YI(e,a))));break;case 22:if(o=a.memoizedState!==null||ho,!o){t=t!==null&&t.memoizedState!==null||lt,r=ho;var l=lt;ho=o,(lt=t)&&!l?mo(e,a,(a.subtreeFlags&8772)!==0):fo(e,a),ho=r,lt=l}break;case 30:break;default:fo(e,a)}}function Hv(e){var t=e.alternate;t!==null&&(e.alternate=null,Hv(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&cm(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var Fe=null,Kt=!1;function co(e,t,a){for(a=a.child;a!==null;)Fv(e,t,a),a=a.sibling}function Fv(e,t,a){if(fa&&typeof fa.onCommitFiberUnmount=="function")try{fa.onCommitFiberUnmount(Rs,a)}catch{}switch(a.tag){case 26:lt||Ka(a,t),co(e,t,a),a.memoizedState?a.memoizedState.count--:a.stateNode&&(a=a.stateNode,a.parentNode.removeChild(a));break;case 27:lt||Ka(a,t);var o=Fe,r=Kt;nr(a.type)&&(Fe=a.stateNode,Kt=!1),co(e,t,a),ds(a.stateNode),Fe=o,Kt=r;break;case 5:lt||Ka(a,t);case 6:if(o=Fe,r=Kt,Fe=null,co(e,t,a),Fe=o,Kt=r,Fe!==null)if(Kt)try{(Fe.nodeType===9?Fe.body:Fe.nodeName==="HTML"?Fe.ownerDocument.body:Fe).removeChild(a.stateNode)}catch(l){Se(a,t,l)}else try{Fe.removeChild(a.stateNode)}catch(l){Se(a,t,l)}break;case 18:Fe!==null&&(Kt?(e=Fe,Ok(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,a.stateNode),en(e)):Ok(Fe,a.stateNode));break;case 4:o=Fe,r=Kt,Fe=a.stateNode.containerInfo,Kt=!0,co(e,t,a),Fe=o,Kt=r;break;case 0:case 11:case 14:case 15:or(2,a,t),lt||or(4,a,t),co(e,t,a);break;case 1:lt||(Ka(a,t),o=a.stateNode,typeof o.componentWillUnmount=="function"&&Nv(a,t,o)),co(e,t,a);break;case 21:co(e,t,a);break;case 22:lt=(o=lt)||a.memoizedState!==null,co(e,t,a),lt=o;break;default:co(e,t,a)}}function Gv(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{en(e)}catch(a){Se(t,t.return,a)}}}function Vv(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{en(e)}catch(a){Se(t,t.return,a)}}function LI(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new yk),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new yk),t;default:throw Error(A(435,e.tag))}}function Zu(e,t){var a=LI(e);t.forEach(function(o){if(!a.has(o)){a.add(o);var r=MI.bind(null,e,o);o.then(r,r)}})}function Wt(e,t){var a=t.deletions;if(a!==null)for(var o=0;o<a.length;o++){var r=a[o],l=e,n=t,s=n;e:for(;s!==null;){switch(s.tag){case 27:if(nr(s.type)){Fe=s.stateNode,Kt=!1;break e}break;case 5:Fe=s.stateNode,Kt=!1;break e;case 3:case 4:Fe=s.stateNode.containerInfo,Kt=!0;break e}s=s.return}if(Fe===null)throw Error(A(160));Fv(l,n,r),Fe=null,Kt=!1,l=r.alternate,l!==null&&(l.return=null),r.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)jv(t,e),t=t.sibling}var qa=null;function jv(e,t){var a=e.alternate,o=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:Wt(t,e),Yt(e),o&4&&(or(3,e,e.return),Bs(3,e),or(5,e,e.return));break;case 1:Wt(t,e),Yt(e),o&512&&(lt||a===null||Ka(a,a.return)),o&64&&ho&&(e=e.updateQueue,e!==null&&(o=e.callbacks,o!==null&&(a=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=a===null?o:a.concat(o))));break;case 26:var r=qa;if(Wt(t,e),Yt(e),o&512&&(lt||a===null||Ka(a,a.return)),o&4){var l=a!==null?a.memoizedState:null;if(o=e.memoizedState,a===null)if(o===null)if(e.stateNode===null){e:{o=e.type,a=e.memoizedProps,r=r.ownerDocument||r;t:switch(o){case"title":l=r.getElementsByTagName("title")[0],(!l||l[Es]||l[At]||l.namespaceURI==="http://www.w3.org/2000/svg"||l.hasAttribute("itemprop"))&&(l=r.createElement(o),r.head.insertBefore(l,r.querySelector("head > title"))),Dt(l,o,a),l[At]=e,Lt(l),o=l;break e;case"link":var n=_k("link","href",r).get(o+(a.href||""));if(n){for(var s=0;s<n.length;s++)if(l=n[s],l.getAttribute("href")===(a.href==null||a.href===""?null:a.href)&&l.getAttribute("rel")===(a.rel==null?null:a.rel)&&l.getAttribute("title")===(a.title==null?null:a.title)&&l.getAttribute("crossorigin")===(a.crossOrigin==null?null:a.crossOrigin)){n.splice(s,1);break t}}l=r.createElement(o),Dt(l,o,a),r.head.appendChild(l);break;case"meta":if(n=_k("meta","content",r).get(o+(a.content||""))){for(s=0;s<n.length;s++)if(l=n[s],l.getAttribute("content")===(a.content==null?null:""+a.content)&&l.getAttribute("name")===(a.name==null?null:a.name)&&l.getAttribute("property")===(a.property==null?null:a.property)&&l.getAttribute("http-equiv")===(a.httpEquiv==null?null:a.httpEquiv)&&l.getAttribute("charset")===(a.charSet==null?null:a.charSet)){n.splice(s,1);break t}}l=r.createElement(o),Dt(l,o,a),r.head.appendChild(l);break;default:throw Error(A(468,o))}l[At]=e,Lt(l),o=l}e.stateNode=o}else Hk(r,e.type,e.stateNode);else e.stateNode=zk(r,o,e.memoizedProps);else l!==o?(l===null?a.stateNode!==null&&(a=a.stateNode,a.parentNode.removeChild(a)):l.count--,o===null?Hk(r,e.type,e.stateNode):zk(r,o,e.memoizedProps)):o===null&&e.stateNode!==null&&$d(e,e.memoizedProps,a.memoizedProps)}break;case 27:Wt(t,e),Yt(e),o&512&&(lt||a===null||Ka(a,a.return)),a!==null&&o&4&&$d(e,e.memoizedProps,a.memoizedProps);break;case 5:if(Wt(t,e),Yt(e),o&512&&(lt||a===null||Ka(a,a.return)),e.flags&32){r=e.stateNode;try{Xl(r,"")}catch(L){Se(e,e.return,L)}}o&4&&e.stateNode!=null&&(r=e.memoizedProps,$d(e,r,a!==null?a.memoizedProps:r)),o&1024&&(tf=!0);break;case 6:if(Wt(t,e),Yt(e),o&4){if(e.stateNode===null)throw Error(A(162));o=e.memoizedProps,a=e.stateNode;try{a.nodeValue=o}catch(L){Se(e,e.return,L)}}break;case 3:if(hi=null,r=qa,qa=Fi(t.containerInfo),Wt(t,e),qa=r,Yt(e),o&4&&a!==null&&a.memoizedState.isDehydrated)try{en(t.containerInfo)}catch(L){Se(e,e.return,L)}tf&&(tf=!1,Xv(e));break;case 4:o=qa,qa=Fi(e.stateNode.containerInfo),Wt(t,e),Yt(e),qa=o;break;case 12:Wt(t,e),Yt(e);break;case 31:Wt(t,e),Yt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Zu(e,o)));break;case 13:Wt(t,e),Yt(e),e.child.flags&8192&&e.memoizedState!==null!=(a!==null&&a.memoizedState!==null)&&(rc=da()),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Zu(e,o)));break;case 22:r=e.memoizedState!==null;var u=a!==null&&a.memoizedState!==null,i=ho,d=lt;if(ho=i||r,lt=d||u,Wt(t,e),lt=d,ho=i,Yt(e),o&8192)e:for(t=e.stateNode,t._visibility=r?t._visibility&-2:t._visibility|1,r&&(a===null||u||ho||lt||Dr(e)),a=null,t=e;;){if(t.tag===5||t.tag===26){if(a===null){u=a=t;try{if(l=u.stateNode,r)n=l.style,typeof n.setProperty=="function"?n.setProperty("display","none","important"):n.display="none";else{s=u.stateNode;var m=u.memoizedProps.style,f=m!=null&&m.hasOwnProperty("display")?m.display:null;s.style.display=f==null||typeof f=="boolean"?"":(""+f).trim()}}catch(L){Se(u,u.return,L)}}}else if(t.tag===6){if(a===null){u=t;try{u.stateNode.nodeValue=r?"":u.memoizedProps}catch(L){Se(u,u.return,L)}}}else if(t.tag===18){if(a===null){u=t;try{var g=u.stateNode;r?Bk(g,!0):Bk(u.stateNode,!1)}catch(L){Se(u,u.return,L)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;a===t&&(a=null),t=t.return}a===t&&(a=null),t.sibling.return=t.return,t=t.sibling}o&4&&(o=e.updateQueue,o!==null&&(a=o.retryQueue,a!==null&&(o.retryQueue=null,Zu(e,a))));break;case 19:Wt(t,e),Yt(e),o&4&&(o=e.updateQueue,o!==null&&(e.updateQueue=null,Zu(e,o)));break;case 30:break;case 21:break;default:Wt(t,e),Yt(e)}}function Yt(e){var t=e.flags;if(t&2){try{for(var a,o=e.return;o!==null;){if(qv(o)){a=o;break}o=o.return}if(a==null)throw Error(A(160));switch(a.tag){case 27:var r=a.stateNode,l=ef(e);Bi(e,l,r);break;case 5:var n=a.stateNode;a.flags&32&&(Xl(n,""),a.flags&=-33);var s=ef(e);Bi(e,s,n);break;case 3:case 4:var u=a.stateNode.containerInfo,i=ef(e);Gf(e,i,u);break;default:throw Error(A(161))}}catch(d){Se(e,e.return,d)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Xv(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Xv(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function fo(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)_v(e,t.alternate,t),t=t.sibling}function Dr(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:or(4,t,t.return),Dr(t);break;case 1:Ka(t,t.return);var a=t.stateNode;typeof a.componentWillUnmount=="function"&&Nv(t,t.return,a),Dr(t);break;case 27:ds(t.stateNode);case 26:case 5:Ka(t,t.return),Dr(t);break;case 22:t.memoizedState===null&&Dr(t);break;case 30:Dr(t);break;default:Dr(t)}e=e.sibling}}function mo(e,t,a){for(a=a&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var o=t.alternate,r=e,l=t,n=l.flags;switch(l.tag){case 0:case 11:case 15:mo(r,l,a),Bs(4,l);break;case 1:if(mo(r,l,a),o=l,r=o.stateNode,typeof r.componentDidMount=="function")try{r.componentDidMount()}catch(i){Se(o,o.return,i)}if(o=l,r=o.updateQueue,r!==null){var s=o.stateNode;try{var u=r.shared.hiddenCallbacks;if(u!==null)for(r.shared.hiddenCallbacks=null,r=0;r<u.length;r++)Gy(u[r],s)}catch(i){Se(o,o.return,i)}}a&&n&64&&Pv(l),ss(l,l.return);break;case 27:zv(l);case 26:case 5:mo(r,l,a),a&&o===null&&n&4&&Uv(l),ss(l,l.return);break;case 12:mo(r,l,a);break;case 31:mo(r,l,a),a&&n&4&&Gv(r,l);break;case 13:mo(r,l,a),a&&n&4&&Vv(r,l);break;case 22:l.memoizedState===null&&mo(r,l,a),ss(l,l.return);break;case 30:break;default:mo(r,l,a)}t=t.sibling}}function Fm(e,t){var a=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(a=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==a&&(e!=null&&e.refCount++,a!=null&&Ms(a))}function Gm(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ms(e))}function Ua(e,t,a,o){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Qv(e,t,a,o),t=t.sibling}function Qv(e,t,a,o){var r=t.flags;switch(t.tag){case 0:case 11:case 15:Ua(e,t,a,o),r&2048&&Bs(9,t);break;case 1:Ua(e,t,a,o);break;case 3:Ua(e,t,a,o),r&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ms(e)));break;case 12:if(r&2048){Ua(e,t,a,o),e=t.stateNode;try{var l=t.memoizedProps,n=l.id,s=l.onPostCommit;typeof s=="function"&&s(n,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(u){Se(t,t.return,u)}}else Ua(e,t,a,o);break;case 31:Ua(e,t,a,o);break;case 13:Ua(e,t,a,o);break;case 23:break;case 22:l=t.stateNode,n=t.alternate,t.memoizedState!==null?l._visibility&2?Ua(e,t,a,o):us(e,t):l._visibility&2?Ua(e,t,a,o):(l._visibility|=2,Ll(e,t,a,o,(t.subtreeFlags&10256)!==0||!1)),r&2048&&Fm(n,t);break;case 24:Ua(e,t,a,o),r&2048&&Gm(t.alternate,t);break;default:Ua(e,t,a,o)}}function Ll(e,t,a,o,r){for(r=r&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var l=e,n=t,s=a,u=o,i=n.flags;switch(n.tag){case 0:case 11:case 15:Ll(l,n,s,u,r),Bs(8,n);break;case 23:break;case 22:var d=n.stateNode;n.memoizedState!==null?d._visibility&2?Ll(l,n,s,u,r):us(l,n):(d._visibility|=2,Ll(l,n,s,u,r)),r&&i&2048&&Fm(n.alternate,n);break;case 24:Ll(l,n,s,u,r),r&&i&2048&&Gm(n.alternate,n);break;default:Ll(l,n,s,u,r)}t=t.sibling}}function us(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var a=e,o=t,r=o.flags;switch(o.tag){case 22:us(a,o),r&2048&&Fm(o.alternate,o);break;case 24:us(a,o),r&2048&&Gm(o.alternate,o);break;default:us(a,o)}t=t.sibling}}var Jn=8192;function Sl(e,t,a){if(e.subtreeFlags&Jn)for(e=e.child;e!==null;)Wv(e,t,a),e=e.sibling}function Wv(e,t,a){switch(e.tag){case 26:Sl(e,t,a),e.flags&Jn&&e.memoizedState!==null&&sw(a,qa,e.memoizedState,e.memoizedProps);break;case 5:Sl(e,t,a);break;case 3:case 4:var o=qa;qa=Fi(e.stateNode.containerInfo),Sl(e,t,a),qa=o;break;case 22:e.memoizedState===null&&(o=e.alternate,o!==null&&o.memoizedState!==null?(o=Jn,Jn=16777216,Sl(e,t,a),Jn=o):Sl(e,t,a));break;default:Sl(e,t,a)}}function Yv(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function jn(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];St=o,Zv(o,e)}Yv(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)Kv(e),e=e.sibling}function Kv(e){switch(e.tag){case 0:case 11:case 15:jn(e),e.flags&2048&&or(9,e,e.return);break;case 3:jn(e);break;case 12:jn(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,mi(e)):jn(e);break;default:jn(e)}}function mi(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var a=0;a<t.length;a++){var o=t[a];St=o,Zv(o,e)}Yv(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:or(8,t,t.return),mi(t);break;case 22:a=t.stateNode,a._visibility&2&&(a._visibility&=-3,mi(t));break;default:mi(t)}e=e.sibling}}function Zv(e,t){for(;St!==null;){var a=St;switch(a.tag){case 0:case 11:case 15:or(8,a,t);break;case 23:case 22:if(a.memoizedState!==null&&a.memoizedState.cachePool!==null){var o=a.memoizedState.cachePool.pool;o!=null&&o.refCount++}break;case 24:Ms(a.memoizedState.cache)}if(o=a.child,o!==null)o.return=a,St=o;else e:for(a=e;St!==null;){o=St;var r=o.sibling,l=o.return;if(Hv(o),o===a){St=null;break e}if(r!==null){r.return=l,St=r;break e}St=l}}}var CI={getCacheForType:function(e){var t=Et(nt),a=t.data.get(e);return a===void 0&&(a=e(),t.data.set(e,a)),a},cacheSignal:function(){return Et(nt).controller.signal}},II=typeof WeakMap=="function"?WeakMap:Map,ge=0,Ae=null,ue=null,ce=0,xe=0,sa=null,Go=!1,ln=!1,Vm=!1,wo=0,Ke=0,rr=0,Nr=0,jm=0,ca=0,Kl=0,is=null,Zt=null,Vf=!1,rc=0,Jv=0,Pi=1/0,Ni=null,Ko=null,ht=0,Zo=null,Zl=null,xo=0,jf=0,Xf=null,$v=null,cs=0,Qf=null;function pa(){return(ge&2)!==0&&ce!==0?ce&-ce:K.T!==null?Qm():uy()}function eb(){if(ca===0)if((ce&536870912)===0||fe){var e=Hu;Hu<<=1,(Hu&3932160)===0&&(Hu=262144),ca=e}else ca=536870912;return e=ga.current,e!==null&&(e.flags|=32),ca}function Jt(e,t,a){(e===Ae&&(xe===2||xe===9)||e.cancelPendingCommit!==null)&&(Jl(e,0),Vo(e,ce,ca,!1)),Ts(e,a),((ge&2)===0||e!==Ae)&&(e===Ae&&((ge&2)===0&&(Nr|=a),Ke===4&&Vo(e,ce,ca,!1)),$a(e))}function tb(e,t,a){if((ge&6)!==0)throw Error(A(327));var o=!a&&(t&127)===0&&(t&e.expiredLanes)===0||As(e,t),r=o?AI(e,t):af(e,t,!0),l=o;do{if(r===0){ln&&!o&&Vo(e,t,0,!1);break}else{if(a=e.current.alternate,l&&!wI(a)){r=af(e,t,!1),l=!1;continue}if(r===2){if(l=t,e.errorRecoveryDisabledLanes&l)var n=0;else n=e.pendingLanes&-536870913,n=n!==0?n:n&536870912?536870912:0;if(n!==0){t=n;e:{var s=e;r=is;var u=s.current.memoizedState.isDehydrated;if(u&&(Jl(s,n).flags|=256),n=af(s,n,!1),n!==2){if(Vm&&!u){s.errorRecoveryDisabledLanes|=l,Nr|=l,r=4;break e}l=Zt,Zt=r,l!==null&&(Zt===null?Zt=l:Zt.push.apply(Zt,l))}r=n}if(l=!1,r!==2)continue}}if(r===1){Jl(e,0),Vo(e,t,0,!0);break}e:{switch(o=e,l=r,l){case 0:case 1:throw Error(A(345));case 4:if((t&4194048)!==t)break;case 6:Vo(o,t,ca,!Go);break e;case 2:Zt=null;break;case 3:case 5:break;default:throw Error(A(329))}if((t&62914560)===t&&(r=rc+300-da(),10<r)){if(Vo(o,t,ca,!Go),Qi(o,0,!0)!==0)break e;xo=t,o.timeoutHandle=xb(vk.bind(null,o,a,Zt,Ni,Vf,t,ca,Nr,Kl,Go,l,"Throttled",-0,0),r);break e}vk(o,a,Zt,Ni,Vf,t,ca,Nr,Kl,Go,l,null,-0,0)}}break}while(!0);$a(e)}function vk(e,t,a,o,r,l,n,s,u,i,d,m,f,g){if(e.timeoutHandle=-1,m=t.subtreeFlags,m&8192||(m&16785408)===16785408){m={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:ko},Wv(t,l,m);var L=(l&62914560)===l?rc-da():(l&4194048)===l?Jv-da():0;if(L=uw(m,L),L!==null){xo=l,e.cancelPendingCommit=L(xk.bind(null,e,t,l,a,o,r,n,s,u,d,m,null,f,g)),Vo(e,l,n,!i);return}}xk(e,t,l,a,o,r,n,s,u)}function wI(e){for(var t=e;;){var a=t.tag;if((a===0||a===11||a===15)&&t.flags&16384&&(a=t.updateQueue,a!==null&&(a=a.stores,a!==null)))for(var o=0;o<a.length;o++){var r=a[o],l=r.getSnapshot;r=r.value;try{if(!ha(l(),r))return!1}catch{return!1}}if(a=t.child,t.subtreeFlags&16384&&a!==null)a.return=t,t=a;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function Vo(e,t,a,o){t&=~jm,t&=~Nr,e.suspendedLanes|=t,e.pingedLanes&=~t,o&&(e.warmLanes|=t),o=e.expirationTimes;for(var r=t;0<r;){var l=31-ma(r),n=1<<l;o[l]=-1,r&=~n}a!==0&&ly(e,a,t)}function lc(){return(ge&6)===0?(Ps(0,!1),!1):!0}function Xm(){if(ue!==null){if(xe===0)var e=ue.return;else e=ue,yo=Xr=null,Dm(e),Hl=null,ys=0,e=ue;for(;e!==null;)Bv(e.alternate,e),e=e.return;ue=null}}function Jl(e,t){var a=e.timeoutHandle;a!==-1&&(e.timeoutHandle=-1,VI(a)),a=e.cancelPendingCommit,a!==null&&(e.cancelPendingCommit=null,a()),xo=0,Xm(),Ae=e,ue=a=vo(e.current,null),ce=t,xe=0,sa=null,Go=!1,ln=As(e,t),Vm=!1,Kl=ca=jm=Nr=rr=Ke=0,Zt=is=null,Vf=!1,(t&8)!==0&&(t|=t&32);var o=e.entangledLanes;if(o!==0)for(e=e.entanglements,o&=t;0<o;){var r=31-ma(o),l=1<<r;t|=e[r],o&=~l}return wo=t,Zi(),a}function ab(e,t){re=null,K.H=bs,t===rn||t===$i?(t=Zg(),xe=3):t===Cm?(t=Zg(),xe=4):xe=t===_m?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,sa=t,ue===null&&(Ke=1,Mi(e,Ia(t,e.current)))}function ob(){var e=ga.current;return e===null?!0:(ce&4194048)===ce?Ra===null:(ce&62914560)===ce||(ce&536870912)!==0?e===Ra:!1}function rb(){var e=K.H;return K.H=bs,e===null?bs:e}function lb(){var e=K.A;return K.A=CI,e}function Ui(){Ke=4,Go||(ce&4194048)!==ce&&ga.current!==null||(ln=!0),(rr&134217727)===0&&(Nr&134217727)===0||Ae===null||Vo(Ae,ce,ca,!1)}function af(e,t,a){var o=ge;ge|=2;var r=rb(),l=lb();(Ae!==e||ce!==t)&&(Ni=null,Jl(e,t)),t=!1;var n=Ke;e:do try{if(xe!==0&&ue!==null){var s=ue,u=sa;switch(xe){case 8:Xm(),n=6;break e;case 3:case 2:case 9:case 6:ga.current===null&&(t=!0);var i=xe;if(xe=0,sa=null,Nl(e,s,u,i),a&&ln){n=0;break e}break;default:i=xe,xe=0,sa=null,Nl(e,s,u,i)}}RI(),n=Ke;break}catch(d){ab(e,d)}while(!0);return t&&e.shellSuspendCounter++,yo=Xr=null,ge=o,K.H=r,K.A=l,ue===null&&(Ae=null,ce=0,Zi()),n}function RI(){for(;ue!==null;)nb(ue)}function AI(e,t){var a=ge;ge|=2;var o=rb(),r=lb();Ae!==e||ce!==t?(Ni=null,Pi=da()+500,Jl(e,t)):ln=As(e,t);e:do try{if(xe!==0&&ue!==null){t=ue;var l=sa;t:switch(xe){case 1:xe=0,sa=null,Nl(e,t,l,1);break;case 2:case 9:if(Kg(l)){xe=0,sa=null,bk(t);break}t=function(){xe!==2&&xe!==9||Ae!==e||(xe=7),$a(e)},l.then(t,t);break e;case 3:xe=7;break e;case 4:xe=5;break e;case 7:Kg(l)?(xe=0,sa=null,bk(t)):(xe=0,sa=null,Nl(e,t,l,7));break;case 5:var n=null;switch(ue.tag){case 26:n=ue.memoizedState;case 5:case 27:var s=ue;if(n?wb(n):s.stateNode.complete){xe=0,sa=null;var u=s.sibling;if(u!==null)ue=u;else{var i=s.return;i!==null?(ue=i,nc(i)):ue=null}break t}}xe=0,sa=null,Nl(e,t,l,5);break;case 6:xe=0,sa=null,Nl(e,t,l,6);break;case 8:Xm(),Ke=6;break e;default:throw Error(A(462))}}TI();break}catch(d){ab(e,d)}while(!0);return yo=Xr=null,K.H=o,K.A=r,ge=a,ue!==null?0:(Ae=null,ce=0,Zi(),Ke)}function TI(){for(;ue!==null&&!JL();)nb(ue)}function nb(e){var t=Ov(e.alternate,e,wo);e.memoizedProps=e.pendingProps,t===null?nc(e):ue=t}function bk(e){var t=e,a=t.alternate;switch(t.tag){case 15:case 0:t=mk(a,t,t.pendingProps,t.type,void 0,ce);break;case 11:t=mk(a,t,t.pendingProps,t.type.render,t.ref,ce);break;case 5:Dm(t);default:Bv(a,t),t=ue=By(t,wo),t=Ov(a,t,wo)}e.memoizedProps=e.pendingProps,t===null?nc(e):ue=t}function Nl(e,t,a,o){yo=Xr=null,Dm(t),Hl=null,ys=0;var r=t.return;try{if(kI(e,r,t,a,ce)){Ke=1,Mi(e,Ia(a,e.current)),ue=null;return}}catch(l){if(r!==null)throw ue=r,l;Ke=1,Mi(e,Ia(a,e.current)),ue=null;return}t.flags&32768?(fe||o===1?e=!0:ln||(ce&536870912)!==0?e=!1:(Go=e=!0,(o===2||o===9||o===3||o===6)&&(o=ga.current,o!==null&&o.tag===13&&(o.flags|=16384))),sb(t,e)):nc(t)}function nc(e){var t=e;do{if((t.flags&32768)!==0){sb(t,Go);return}e=t.return;var a=bI(t.alternate,t,wo);if(a!==null){ue=a;return}if(t=t.sibling,t!==null){ue=t;return}ue=t=e}while(t!==null);Ke===0&&(Ke=5)}function sb(e,t){do{var a=xI(e.alternate,e);if(a!==null){a.flags&=32767,ue=a;return}if(a=e.return,a!==null&&(a.flags|=32768,a.subtreeFlags=0,a.deletions=null),!t&&(e=e.sibling,e!==null)){ue=e;return}ue=e=a}while(e!==null);Ke=6,ue=null}function xk(e,t,a,o,r,l,n,s,u){e.cancelPendingCommit=null;do sc();while(ht!==0);if((ge&6)!==0)throw Error(A(327));if(t!==null){if(t===e.current)throw Error(A(177));if(l=t.lanes|t.childLanes,l|=km,uC(e,a,l,n,s,u),e===Ae&&(ue=Ae=null,ce=0),Zl=t,Zo=e,xo=a,jf=l,Xf=r,$v=o,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,OI(xi,function(){return fb(),null})):(e.callbackNode=null,e.callbackPriority=0),o=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||o){o=K.T,K.T=null,r=ke.p,ke.p=2,n=ge,ge|=4;try{SI(e,t,a)}finally{ge=n,ke.p=r,K.T=o}}ht=1,ub(),ib(),cb()}}function ub(){if(ht===1){ht=0;var e=Zo,t=Zl,a=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||a){a=K.T,K.T=null;var o=ke.p;ke.p=2;var r=ge;ge|=4;try{jv(t,e);var l=Zf,n=wy(e.containerInfo),s=l.focusedElem,u=l.selectionRange;if(n!==s&&s&&s.ownerDocument&&Iy(s.ownerDocument.documentElement,s)){if(u!==null&&gm(s)){var i=u.start,d=u.end;if(d===void 0&&(d=i),"selectionStart"in s)s.selectionStart=i,s.selectionEnd=Math.min(d,s.value.length);else{var m=s.ownerDocument||document,f=m&&m.defaultView||window;if(f.getSelection){var g=f.getSelection(),L=s.textContent.length,k=Math.min(u.start,L),S=u.end===void 0?k:Math.min(u.end,L);!g.extend&&k>S&&(n=S,S=k,k=n);var c=Gg(s,k),p=Gg(s,S);if(c&&p&&(g.rangeCount!==1||g.anchorNode!==c.node||g.anchorOffset!==c.offset||g.focusNode!==p.node||g.focusOffset!==p.offset)){var h=m.createRange();h.setStart(c.node,c.offset),g.removeAllRanges(),k>S?(g.addRange(h),g.extend(p.node,p.offset)):(h.setEnd(p.node,p.offset),g.addRange(h))}}}}for(m=[],g=s;g=g.parentNode;)g.nodeType===1&&m.push({element:g,left:g.scrollLeft,top:g.scrollTop});for(typeof s.focus=="function"&&s.focus(),s=0;s<m.length;s++){var b=m[s];b.element.scrollLeft=b.left,b.element.scrollTop=b.top}}ji=!!Kf,Zf=Kf=null}finally{ge=r,ke.p=o,K.T=a}}e.current=t,ht=2}}function ib(){if(ht===2){ht=0;var e=Zo,t=Zl,a=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||a){a=K.T,K.T=null;var o=ke.p;ke.p=2;var r=ge;ge|=4;try{_v(e,t.alternate,t)}finally{ge=r,ke.p=o,K.T=a}}ht=3}}function cb(){if(ht===4||ht===3){ht=0,$L();var e=Zo,t=Zl,a=xo,o=$v;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?ht=5:(ht=0,Zl=Zo=null,db(e,e.pendingLanes));var r=e.pendingLanes;if(r===0&&(Ko=null),im(a),t=t.stateNode,fa&&typeof fa.onCommitFiberRoot=="function")try{fa.onCommitFiberRoot(Rs,t,void 0,(t.current.flags&128)===128)}catch{}if(o!==null){t=K.T,r=ke.p,ke.p=2,K.T=null;try{for(var l=e.onRecoverableError,n=0;n<o.length;n++){var s=o[n];l(s.value,{componentStack:s.stack})}}finally{K.T=t,ke.p=r}}(xo&3)!==0&&sc(),$a(e),r=e.pendingLanes,(a&261930)!==0&&(r&42)!==0?e===Qf?cs++:(cs=0,Qf=e):cs=0,Ps(0,!1)}}function db(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,Ms(t)))}function sc(){return ub(),ib(),cb(),fb()}function fb(){if(ht!==5)return!1;var e=Zo,t=jf;jf=0;var a=im(xo),o=K.T,r=ke.p;try{ke.p=32>a?32:a,K.T=null,a=Xf,Xf=null;var l=Zo,n=xo;if(ht=0,Zl=Zo=null,xo=0,(ge&6)!==0)throw Error(A(331));var s=ge;if(ge|=4,Kv(l.current),Qv(l,l.current,n,a),ge=s,Ps(0,!1),fa&&typeof fa.onPostCommitFiberRoot=="function")try{fa.onPostCommitFiberRoot(Rs,l)}catch{}return!0}finally{ke.p=r,K.T=o,db(e,t)}}function Sk(e,t,a){t=Ia(a,t),t=_f(e.stateNode,t,2),e=Yo(e,t,2),e!==null&&(Ts(e,2),$a(e))}function Se(e,t,a){if(e.tag===3)Sk(e,e,a);else for(;t!==null;){if(t.tag===3){Sk(t,e,a);break}else if(t.tag===1){var o=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof o.componentDidCatch=="function"&&(Ko===null||!Ko.has(o))){e=Ia(a,e),a=Rv(2),o=Yo(t,a,2),o!==null&&(Av(a,o,t,e),Ts(o,2),$a(o));break}}t=t.return}}function of(e,t,a){var o=e.pingCache;if(o===null){o=e.pingCache=new II;var r=new Set;o.set(t,r)}else r=o.get(t),r===void 0&&(r=new Set,o.set(t,r));r.has(a)||(Vm=!0,r.add(a),e=EI.bind(null,e,t,a),t.then(e,e))}function EI(e,t,a){var o=e.pingCache;o!==null&&o.delete(t),e.pingedLanes|=e.suspendedLanes&a,e.warmLanes&=~a,Ae===e&&(ce&a)===a&&(Ke===4||Ke===3&&(ce&62914560)===ce&&300>da()-rc?(ge&2)===0&&Jl(e,0):jm|=a,Kl===ce&&(Kl=0)),$a(e)}function mb(e,t){t===0&&(t=ry()),e=jr(e,t),e!==null&&(Ts(e,t),$a(e))}function DI(e){var t=e.memoizedState,a=0;t!==null&&(a=t.retryLane),mb(e,a)}function MI(e,t){var a=0;switch(e.tag){case 31:case 13:var o=e.stateNode,r=e.memoizedState;r!==null&&(a=r.retryLane);break;case 19:o=e.stateNode;break;case 22:o=e.stateNode._retryCache;break;default:throw Error(A(314))}o!==null&&o.delete(t),mb(e,a)}function OI(e,t){return sm(e,t)}var qi=null,Cl=null,Wf=!1,zi=!1,rf=!1,jo=0;function $a(e){e!==Cl&&e.next===null&&(Cl===null?qi=Cl=e:Cl=Cl.next=e),zi=!0,Wf||(Wf=!0,PI())}function Ps(e,t){if(!rf&&zi){rf=!0;do for(var a=!1,o=qi;o!==null;){if(!t)if(e!==0){var r=o.pendingLanes;if(r===0)var l=0;else{var n=o.suspendedLanes,s=o.pingedLanes;l=(1<<31-ma(42|e)+1)-1,l&=r&~(n&~s),l=l&201326741?l&201326741|1:l?l|2:0}l!==0&&(a=!0,Lk(o,l))}else l=ce,l=Qi(o,o===Ae?l:0,o.cancelPendingCommit!==null||o.timeoutHandle!==-1),(l&3)===0||As(o,l)||(a=!0,Lk(o,l));o=o.next}while(a);rf=!1}}function BI(){pb()}function pb(){zi=Wf=!1;var e=0;jo!==0&&GI()&&(e=jo);for(var t=da(),a=null,o=qi;o!==null;){var r=o.next,l=hb(o,t);l===0?(o.next=null,a===null?qi=r:a.next=r,r===null&&(Cl=a)):(a=o,(e!==0||(l&3)!==0)&&(zi=!0)),o=r}ht!==0&&ht!==5||Ps(e,!1),jo!==0&&(jo=0)}function hb(e,t){for(var a=e.suspendedLanes,o=e.pingedLanes,r=e.expirationTimes,l=e.pendingLanes&-62914561;0<l;){var n=31-ma(l),s=1<<n,u=r[n];u===-1?((s&a)===0||(s&o)!==0)&&(r[n]=sC(s,t)):u<=t&&(e.expiredLanes|=s),l&=~s}if(t=Ae,a=ce,a=Qi(e,e===t?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o=e.callbackNode,a===0||e===t&&(xe===2||xe===9)||e.cancelPendingCommit!==null)return o!==null&&o!==null&&Od(o),e.callbackNode=null,e.callbackPriority=0;if((a&3)===0||As(e,a)){if(t=a&-a,t===e.callbackPriority)return t;switch(o!==null&&Od(o),im(a)){case 2:case 8:a=ay;break;case 32:a=xi;break;case 268435456:a=oy;break;default:a=xi}return o=gb.bind(null,e),a=sm(a,o),e.callbackPriority=t,e.callbackNode=a,t}return o!==null&&o!==null&&Od(o),e.callbackPriority=2,e.callbackNode=null,2}function gb(e,t){if(ht!==0&&ht!==5)return e.callbackNode=null,e.callbackPriority=0,null;var a=e.callbackNode;if(sc()&&e.callbackNode!==a)return null;var o=ce;return o=Qi(e,e===Ae?o:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),o===0?null:(tb(e,o,t),hb(e,da()),e.callbackNode!=null&&e.callbackNode===a?gb.bind(null,e):null)}function Lk(e,t){if(sc())return null;tb(e,t,!0)}function PI(){jI(function(){(ge&6)!==0?sm(ty,BI):pb()})}function Qm(){if(jo===0){var e=Ql;e===0&&(e=_u,_u<<=1,(_u&261888)===0&&(_u=256)),jo=e}return jo}function Ck(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:ri(""+e)}function Ik(e,t){var a=t.ownerDocument.createElement("input");return a.name=t.name,a.value=t.value,e.id&&a.setAttribute("form",e.id),t.parentNode.insertBefore(a,t),e=new FormData(e),a.parentNode.removeChild(a),e}function NI(e,t,a,o,r){if(t==="submit"&&a&&a.stateNode===r){var l=Ck((r[$t]||null).action),n=o.submitter;n&&(t=(t=n[$t]||null)?Ck(t.formAction):n.getAttribute("formAction"),t!==null&&(l=t,n=null));var s=new Wi("action","action",null,o,r);e.push({event:s,listeners:[{instance:null,listener:function(){if(o.defaultPrevented){if(jo!==0){var u=n?Ik(r,n):new FormData(r);qf(a,{pending:!0,data:u,method:r.method,action:l},null,u)}}else typeof l=="function"&&(s.preventDefault(),u=n?Ik(r,n):new FormData(r),qf(a,{pending:!0,data:u,method:r.method,action:l},l,u))},currentTarget:r}]})}}for(Ju=0;Ju<wf.length;Ju++)$u=wf[Ju],wk=$u.toLowerCase(),Rk=$u[0].toUpperCase()+$u.slice(1),za(wk,"on"+Rk);var $u,wk,Rk,Ju;za(Ay,"onAnimationEnd");za(Ty,"onAnimationIteration");za(Ey,"onAnimationStart");za("dblclick","onDoubleClick");za("focusin","onFocus");za("focusout","onBlur");za(eI,"onTransitionRun");za(tI,"onTransitionStart");za(aI,"onTransitionCancel");za(Dy,"onTransitionEnd");jl("onMouseEnter",["mouseout","mouseover"]);jl("onMouseLeave",["mouseout","mouseover"]);jl("onPointerEnter",["pointerout","pointerover"]);jl("onPointerLeave",["pointerout","pointerover"]);Fr("onChange","change click focusin focusout input keydown keyup selectionchange".split(" "));Fr("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" "));Fr("onBeforeInput",["compositionend","keypress","textInput","paste"]);Fr("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" "));Fr("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" "));Fr("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var xs="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),UI=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(xs));function kb(e,t){t=(t&4)!==0;for(var a=0;a<e.length;a++){var o=e[a],r=o.event;o=o.listeners;e:{var l=void 0;if(t)for(var n=o.length-1;0<=n;n--){var s=o[n],u=s.instance,i=s.currentTarget;if(s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(d){Li(d)}r.currentTarget=null,l=u}else for(n=0;n<o.length;n++){if(s=o[n],u=s.instance,i=s.currentTarget,s=s.listener,u!==l&&r.isPropagationStopped())break e;l=s,r.currentTarget=i;try{l(r)}catch(d){Li(d)}r.currentTarget=null,l=u}}}}function se(e,t){var a=t[yf];a===void 0&&(a=t[yf]=new Set);var o=e+"__bubble";a.has(o)||(yb(t,e,2,!1),a.add(o))}function lf(e,t,a){var o=0;t&&(o|=4),yb(a,e,o,t)}var ei="_reactListening"+Math.random().toString(36).slice(2);function Wm(e){if(!e[ei]){e[ei]=!0,iy.forEach(function(a){a!=="selectionchange"&&(UI.has(a)||lf(a,!1,e),lf(a,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[ei]||(t[ei]=!0,lf("selectionchange",!1,t))}}function yb(e,t,a,o){switch(Db(t)){case 2:var r=dw;break;case 8:r=fw;break;default:r=Jm}a=r.bind(null,t,a,e),r=void 0,!Lf||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(r=!0),o?r!==void 0?e.addEventListener(t,a,{capture:!0,passive:r}):e.addEventListener(t,a,!0):r!==void 0?e.addEventListener(t,a,{passive:r}):e.addEventListener(t,a,!1)}function nf(e,t,a,o,r){var l=o;if((t&1)===0&&(t&2)===0&&o!==null)e:for(;;){if(o===null)return;var n=o.tag;if(n===3||n===4){var s=o.stateNode.containerInfo;if(s===r)break;if(n===4)for(n=o.return;n!==null;){var u=n.tag;if((u===3||u===4)&&n.stateNode.containerInfo===r)return;n=n.return}for(;s!==null;){if(n=Rl(s),n===null)return;if(u=n.tag,u===5||u===6||u===26||u===27){o=l=n;continue e}s=s.parentNode}}o=o.return}ky(function(){var i=l,d=fm(a),m=[];e:{var f=My.get(e);if(f!==void 0){var g=Wi,L=e;switch(e){case"keypress":if(ni(a)===0)break e;case"keydown":case"keyup":g=MC;break;case"focusin":L="focus",g=qd;break;case"focusout":L="blur",g=qd;break;case"beforeblur":case"afterblur":g=qd;break;case"click":if(a.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":g=Bg;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":g=bC;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":g=PC;break;case Ay:case Ty:case Ey:g=LC;break;case Dy:g=UC;break;case"scroll":case"scrollend":g=yC;break;case"wheel":g=zC;break;case"copy":case"cut":case"paste":g=IC;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":g=Ng;break;case"toggle":case"beforetoggle":g=HC}var k=(t&4)!==0,S=!k&&(e==="scroll"||e==="scrollend"),c=k?f!==null?f+"Capture":null:f;k=[];for(var p=i,h;p!==null;){var b=p;if(h=b.stateNode,b=b.tag,b!==5&&b!==26&&b!==27||h===null||c===null||(b=ms(p,c),b!=null&&k.push(Ss(p,b,h))),S)break;p=p.return}0<k.length&&(f=new g(f,L,null,a,d),m.push({event:f,listeners:k}))}}if((t&7)===0){e:{if(f=e==="mouseover"||e==="pointerover",g=e==="mouseout"||e==="pointerout",f&&a!==Sf&&(L=a.relatedTarget||a.fromElement)&&(Rl(L)||L[tn]))break e;if((g||f)&&(f=d.window===d?d:(f=d.ownerDocument)?f.defaultView||f.parentWindow:window,g?(L=a.relatedTarget||a.toElement,g=i,L=L?Rl(L):null,L!==null&&(S=ws(L),k=L.tag,L!==S||k!==5&&k!==27&&k!==6)&&(L=null)):(g=null,L=i),g!==L)){if(k=Bg,b="onMouseLeave",c="onMouseEnter",p="mouse",(e==="pointerout"||e==="pointerover")&&(k=Ng,b="onPointerLeave",c="onPointerEnter",p="pointer"),S=g==null?f:Kn(g),h=L==null?f:Kn(L),f=new k(b,p+"leave",g,a,d),f.target=S,f.relatedTarget=h,b=null,Rl(d)===i&&(k=new k(c,p+"enter",L,a,d),k.target=h,k.relatedTarget=S,b=k),S=b,g&&L)t:{for(k=qI,c=g,p=L,h=0,b=c;b;b=k(b))h++;b=0;for(var y=p;y;y=k(y))b++;for(;0<h-b;)c=k(c),h--;for(;0<b-h;)p=k(p),b--;for(;h--;){if(c===p||p!==null&&c===p.alternate){k=c;break t}c=k(c),p=k(p)}k=null}else k=null;g!==null&&Ak(m,f,g,k,!1),L!==null&&S!==null&&Ak(m,S,L,k,!0)}}e:{if(f=i?Kn(i):window,g=f.nodeName&&f.nodeName.toLowerCase(),g==="select"||g==="input"&&f.type==="file")var R=_g;else if(zg(f))if(Ly)R=ZC;else{R=YC;var I=WC}else g=f.nodeName,!g||g.toLowerCase()!=="input"||f.type!=="checkbox"&&f.type!=="radio"?i&&dm(i.elementType)&&(R=_g):R=KC;if(R&&(R=R(e,i))){Sy(m,R,a,d);break e}I&&I(e,f,i),e==="focusout"&&i&&f.type==="number"&&i.memoizedProps.value!=null&&xf(f,"number",f.value)}switch(I=i?Kn(i):window,e){case"focusin":(zg(I)||I.contentEditable==="true")&&(El=I,Cf=i,ts=null);break;case"focusout":ts=Cf=El=null;break;case"mousedown":If=!0;break;case"contextmenu":case"mouseup":case"dragend":If=!1,Vg(m,a,d);break;case"selectionchange":if($C)break;case"keydown":case"keyup":Vg(m,a,d)}var w;if(hm)e:{switch(e){case"compositionstart":var B="onCompositionStart";break e;case"compositionend":B="onCompositionEnd";break e;case"compositionupdate":B="onCompositionUpdate";break e}B=void 0}else Tl?by(e,a)&&(B="onCompositionEnd"):e==="keydown"&&a.keyCode===229&&(B="onCompositionStart");B&&(vy&&a.locale!=="ko"&&(Tl||B!=="onCompositionStart"?B==="onCompositionEnd"&&Tl&&(w=yy()):(Fo=d,mm="value"in Fo?Fo.value:Fo.textContent,Tl=!0)),I=_i(i,B),0<I.length&&(B=new Pg(B,e,null,a,d),m.push({event:B,listeners:I}),w?B.data=w:(w=xy(a),w!==null&&(B.data=w)))),(w=GC?VC(e,a):jC(e,a))&&(B=_i(i,"onBeforeInput"),0<B.length&&(I=new Pg("onBeforeInput","beforeinput",null,a,d),m.push({event:I,listeners:B}),I.data=w)),NI(m,e,i,a,d)}kb(m,t)})}function Ss(e,t,a){return{instance:e,listener:t,currentTarget:a}}function _i(e,t){for(var a=t+"Capture",o=[];e!==null;){var r=e,l=r.stateNode;if(r=r.tag,r!==5&&r!==26&&r!==27||l===null||(r=ms(e,a),r!=null&&o.unshift(Ss(e,r,l)),r=ms(e,t),r!=null&&o.push(Ss(e,r,l))),e.tag===3)return o;e=e.return}return[]}function qI(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function Ak(e,t,a,o,r){for(var l=t._reactName,n=[];a!==null&&a!==o;){var s=a,u=s.alternate,i=s.stateNode;if(s=s.tag,u!==null&&u===o)break;s!==5&&s!==26&&s!==27||i===null||(u=i,r?(i=ms(a,l),i!=null&&n.unshift(Ss(a,i,u))):r||(i=ms(a,l),i!=null&&n.push(Ss(a,i,u)))),a=a.return}n.length!==0&&e.push({event:t,listeners:n})}var zI=/\r\n?/g,_I=/\u0000|\uFFFD/g;function Tk(e){return(typeof e=="string"?e:""+e).replace(zI,`
`).replace(_I,"")}function vb(e,t){return t=Tk(t),Tk(e)===t}function Le(e,t,a,o,r,l){switch(a){case"children":typeof o=="string"?t==="body"||t==="textarea"&&o===""||Xl(e,o):(typeof o=="number"||typeof o=="bigint")&&t!=="body"&&Xl(e,""+o);break;case"className":Gu(e,"class",o);break;case"tabIndex":Gu(e,"tabindex",o);break;case"dir":case"role":case"viewBox":case"width":case"height":Gu(e,a,o);break;case"style":gy(e,o,l);break;case"data":if(t!=="object"){Gu(e,"data",o);break}case"src":case"href":if(o===""&&(t!=="a"||a!=="href")){e.removeAttribute(a);break}if(o==null||typeof o=="function"||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=ri(""+o),e.setAttribute(a,o);break;case"action":case"formAction":if(typeof o=="function"){e.setAttribute(a,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof l=="function"&&(a==="formAction"?(t!=="input"&&Le(e,t,"name",r.name,r,null),Le(e,t,"formEncType",r.formEncType,r,null),Le(e,t,"formMethod",r.formMethod,r,null),Le(e,t,"formTarget",r.formTarget,r,null)):(Le(e,t,"encType",r.encType,r,null),Le(e,t,"method",r.method,r,null),Le(e,t,"target",r.target,r,null)));if(o==null||typeof o=="symbol"||typeof o=="boolean"){e.removeAttribute(a);break}o=ri(""+o),e.setAttribute(a,o);break;case"onClick":o!=null&&(e.onclick=ko);break;case"onScroll":o!=null&&se("scroll",e);break;case"onScrollEnd":o!=null&&se("scrollend",e);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(A(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(A(60));e.innerHTML=a}}break;case"multiple":e.multiple=o&&typeof o!="function"&&typeof o!="symbol";break;case"muted":e.muted=o&&typeof o!="function"&&typeof o!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(o==null||typeof o=="function"||typeof o=="boolean"||typeof o=="symbol"){e.removeAttribute("xlink:href");break}a=ri(""+o),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",a);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""+o):e.removeAttribute(a);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":o&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,""):e.removeAttribute(a);break;case"capture":case"download":o===!0?e.setAttribute(a,""):o!==!1&&o!=null&&typeof o!="function"&&typeof o!="symbol"?e.setAttribute(a,o):e.removeAttribute(a);break;case"cols":case"rows":case"size":case"span":o!=null&&typeof o!="function"&&typeof o!="symbol"&&!isNaN(o)&&1<=o?e.setAttribute(a,o):e.removeAttribute(a);break;case"rowSpan":case"start":o==null||typeof o=="function"||typeof o=="symbol"||isNaN(o)?e.removeAttribute(a):e.setAttribute(a,o);break;case"popover":se("beforetoggle",e),se("toggle",e),oi(e,"popover",o);break;case"xlinkActuate":uo(e,"http://www.w3.org/1999/xlink","xlink:actuate",o);break;case"xlinkArcrole":uo(e,"http://www.w3.org/1999/xlink","xlink:arcrole",o);break;case"xlinkRole":uo(e,"http://www.w3.org/1999/xlink","xlink:role",o);break;case"xlinkShow":uo(e,"http://www.w3.org/1999/xlink","xlink:show",o);break;case"xlinkTitle":uo(e,"http://www.w3.org/1999/xlink","xlink:title",o);break;case"xlinkType":uo(e,"http://www.w3.org/1999/xlink","xlink:type",o);break;case"xmlBase":uo(e,"http://www.w3.org/XML/1998/namespace","xml:base",o);break;case"xmlLang":uo(e,"http://www.w3.org/XML/1998/namespace","xml:lang",o);break;case"xmlSpace":uo(e,"http://www.w3.org/XML/1998/namespace","xml:space",o);break;case"is":oi(e,"is",o);break;case"innerText":case"textContent":break;default:(!(2<a.length)||a[0]!=="o"&&a[0]!=="O"||a[1]!=="n"&&a[1]!=="N")&&(a=gC.get(a)||a,oi(e,a,o))}}function Yf(e,t,a,o,r,l){switch(a){case"style":gy(e,o,l);break;case"dangerouslySetInnerHTML":if(o!=null){if(typeof o!="object"||!("__html"in o))throw Error(A(61));if(a=o.__html,a!=null){if(r.children!=null)throw Error(A(60));e.innerHTML=a}}break;case"children":typeof o=="string"?Xl(e,o):(typeof o=="number"||typeof o=="bigint")&&Xl(e,""+o);break;case"onScroll":o!=null&&se("scroll",e);break;case"onScrollEnd":o!=null&&se("scrollend",e);break;case"onClick":o!=null&&(e.onclick=ko);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!cy.hasOwnProperty(a))e:{if(a[0]==="o"&&a[1]==="n"&&(r=a.endsWith("Capture"),t=a.slice(2,r?a.length-7:void 0),l=e[$t]||null,l=l!=null?l[a]:null,typeof l=="function"&&e.removeEventListener(t,l,r),typeof o=="function")){typeof l!="function"&&l!==null&&(a in e?e[a]=null:e.hasAttribute(a)&&e.removeAttribute(a)),e.addEventListener(t,o,r);break e}a in e?e[a]=o:o===!0?e.setAttribute(a,""):oi(e,a,o)}}}function Dt(e,t,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":se("error",e),se("load",e);var o=!1,r=!1,l;for(l in a)if(a.hasOwnProperty(l)){var n=a[l];if(n!=null)switch(l){case"src":o=!0;break;case"srcSet":r=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(A(137,t));default:Le(e,t,l,n,a,null)}}r&&Le(e,t,"srcSet",a.srcSet,a,null),o&&Le(e,t,"src",a.src,a,null);return;case"input":se("invalid",e);var s=l=n=r=null,u=null,i=null;for(o in a)if(a.hasOwnProperty(o)){var d=a[o];if(d!=null)switch(o){case"name":r=d;break;case"type":n=d;break;case"checked":u=d;break;case"defaultChecked":i=d;break;case"value":l=d;break;case"defaultValue":s=d;break;case"children":case"dangerouslySetInnerHTML":if(d!=null)throw Error(A(137,t));break;default:Le(e,t,o,d,a,null)}}my(e,l,s,u,i,n,r,!1);return;case"select":se("invalid",e),o=n=l=null;for(r in a)if(a.hasOwnProperty(r)&&(s=a[r],s!=null))switch(r){case"value":l=s;break;case"defaultValue":n=s;break;case"multiple":o=s;default:Le(e,t,r,s,a,null)}t=l,a=n,e.multiple=!!o,t!=null?ql(e,!!o,t,!1):a!=null&&ql(e,!!o,a,!0);return;case"textarea":se("invalid",e),l=r=o=null;for(n in a)if(a.hasOwnProperty(n)&&(s=a[n],s!=null))switch(n){case"value":o=s;break;case"defaultValue":r=s;break;case"children":l=s;break;case"dangerouslySetInnerHTML":if(s!=null)throw Error(A(91));break;default:Le(e,t,n,s,a,null)}hy(e,o,r,l);return;case"option":for(u in a)if(a.hasOwnProperty(u)&&(o=a[u],o!=null))switch(u){case"selected":e.selected=o&&typeof o!="function"&&typeof o!="symbol";break;default:Le(e,t,u,o,a,null)}return;case"dialog":se("beforetoggle",e),se("toggle",e),se("cancel",e),se("close",e);break;case"iframe":case"object":se("load",e);break;case"video":case"audio":for(o=0;o<xs.length;o++)se(xs[o],e);break;case"image":se("error",e),se("load",e);break;case"details":se("toggle",e);break;case"embed":case"source":case"link":se("error",e),se("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(i in a)if(a.hasOwnProperty(i)&&(o=a[i],o!=null))switch(i){case"children":case"dangerouslySetInnerHTML":throw Error(A(137,t));default:Le(e,t,i,o,a,null)}return;default:if(dm(t)){for(d in a)a.hasOwnProperty(d)&&(o=a[d],o!==void 0&&Yf(e,t,d,o,a,void 0));return}}for(s in a)a.hasOwnProperty(s)&&(o=a[s],o!=null&&Le(e,t,s,o,a,null))}function HI(e,t,a,o){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var r=null,l=null,n=null,s=null,u=null,i=null,d=null;for(g in a){var m=a[g];if(a.hasOwnProperty(g)&&m!=null)switch(g){case"checked":break;case"value":break;case"defaultValue":u=m;default:o.hasOwnProperty(g)||Le(e,t,g,null,o,m)}}for(var f in o){var g=o[f];if(m=a[f],o.hasOwnProperty(f)&&(g!=null||m!=null))switch(f){case"type":l=g;break;case"name":r=g;break;case"checked":i=g;break;case"defaultChecked":d=g;break;case"value":n=g;break;case"defaultValue":s=g;break;case"children":case"dangerouslySetInnerHTML":if(g!=null)throw Error(A(137,t));break;default:g!==m&&Le(e,t,f,g,o,m)}}bf(e,n,s,u,i,d,l,r);return;case"select":g=n=s=f=null;for(l in a)if(u=a[l],a.hasOwnProperty(l)&&u!=null)switch(l){case"value":break;case"multiple":g=u;default:o.hasOwnProperty(l)||Le(e,t,l,null,o,u)}for(r in o)if(l=o[r],u=a[r],o.hasOwnProperty(r)&&(l!=null||u!=null))switch(r){case"value":f=l;break;case"defaultValue":s=l;break;case"multiple":n=l;default:l!==u&&Le(e,t,r,l,o,u)}t=s,a=n,o=g,f!=null?ql(e,!!a,f,!1):!!o!=!!a&&(t!=null?ql(e,!!a,t,!0):ql(e,!!a,a?[]:"",!1));return;case"textarea":g=f=null;for(s in a)if(r=a[s],a.hasOwnProperty(s)&&r!=null&&!o.hasOwnProperty(s))switch(s){case"value":break;case"children":break;default:Le(e,t,s,null,o,r)}for(n in o)if(r=o[n],l=a[n],o.hasOwnProperty(n)&&(r!=null||l!=null))switch(n){case"value":f=r;break;case"defaultValue":g=r;break;case"children":break;case"dangerouslySetInnerHTML":if(r!=null)throw Error(A(91));break;default:r!==l&&Le(e,t,n,r,o,l)}py(e,f,g);return;case"option":for(var L in a)if(f=a[L],a.hasOwnProperty(L)&&f!=null&&!o.hasOwnProperty(L))switch(L){case"selected":e.selected=!1;break;default:Le(e,t,L,null,o,f)}for(u in o)if(f=o[u],g=a[u],o.hasOwnProperty(u)&&f!==g&&(f!=null||g!=null))switch(u){case"selected":e.selected=f&&typeof f!="function"&&typeof f!="symbol";break;default:Le(e,t,u,f,o,g)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var k in a)f=a[k],a.hasOwnProperty(k)&&f!=null&&!o.hasOwnProperty(k)&&Le(e,t,k,null,o,f);for(i in o)if(f=o[i],g=a[i],o.hasOwnProperty(i)&&f!==g&&(f!=null||g!=null))switch(i){case"children":case"dangerouslySetInnerHTML":if(f!=null)throw Error(A(137,t));break;default:Le(e,t,i,f,o,g)}return;default:if(dm(t)){for(var S in a)f=a[S],a.hasOwnProperty(S)&&f!==void 0&&!o.hasOwnProperty(S)&&Yf(e,t,S,void 0,o,f);for(d in o)f=o[d],g=a[d],!o.hasOwnProperty(d)||f===g||f===void 0&&g===void 0||Yf(e,t,d,f,o,g);return}}for(var c in a)f=a[c],a.hasOwnProperty(c)&&f!=null&&!o.hasOwnProperty(c)&&Le(e,t,c,null,o,f);for(m in o)f=o[m],g=a[m],!o.hasOwnProperty(m)||f===g||f==null&&g==null||Le(e,t,m,f,o,g)}function Ek(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function FI(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,a=performance.getEntriesByType("resource"),o=0;o<a.length;o++){var r=a[o],l=r.transferSize,n=r.initiatorType,s=r.duration;if(l&&s&&Ek(n)){for(n=0,s=r.responseEnd,o+=1;o<a.length;o++){var u=a[o],i=u.startTime;if(i>s)break;var d=u.transferSize,m=u.initiatorType;d&&Ek(m)&&(u=u.responseEnd,n+=d*(u<s?1:(s-i)/(u-i)))}if(--o,t+=8*(l+n)/(r.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var Kf=null,Zf=null;function Hi(e){return e.nodeType===9?e:e.ownerDocument}function Dk(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function bb(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Jf(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var sf=null;function GI(){var e=window.event;return e&&e.type==="popstate"?e===sf?!1:(sf=e,!0):(sf=null,!1)}var xb=typeof setTimeout=="function"?setTimeout:void 0,VI=typeof clearTimeout=="function"?clearTimeout:void 0,Mk=typeof Promise=="function"?Promise:void 0,jI=typeof queueMicrotask=="function"?queueMicrotask:typeof Mk<"u"?function(e){return Mk.resolve(null).then(e).catch(XI)}:xb;function XI(e){setTimeout(function(){throw e})}function nr(e){return e==="head"}function Ok(e,t){var a=t,o=0;do{var r=a.nextSibling;if(e.removeChild(a),r&&r.nodeType===8)if(a=r.data,a==="/$"||a==="/&"){if(o===0){e.removeChild(r),en(t);return}o--}else if(a==="$"||a==="$?"||a==="$~"||a==="$!"||a==="&")o++;else if(a==="html")ds(e.ownerDocument.documentElement);else if(a==="head"){a=e.ownerDocument.head,ds(a);for(var l=a.firstChild;l;){var n=l.nextSibling,s=l.nodeName;l[Es]||s==="SCRIPT"||s==="STYLE"||s==="LINK"&&l.rel.toLowerCase()==="stylesheet"||a.removeChild(l),l=n}}else a==="body"&&ds(e.ownerDocument.body);a=r}while(a);en(t)}function Bk(e,t){var a=e;e=0;do{var o=a.nextSibling;if(a.nodeType===1?t?(a._stashedDisplay=a.style.display,a.style.display="none"):(a.style.display=a._stashedDisplay||"",a.getAttribute("style")===""&&a.removeAttribute("style")):a.nodeType===3&&(t?(a._stashedText=a.nodeValue,a.nodeValue=""):a.nodeValue=a._stashedText||""),o&&o.nodeType===8)if(a=o.data,a==="/$"){if(e===0)break;e--}else a!=="$"&&a!=="$?"&&a!=="$~"&&a!=="$!"||e++;a=o}while(a)}function $f(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var a=t;switch(t=t.nextSibling,a.nodeName){case"HTML":case"HEAD":case"BODY":$f(a),cm(a);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(a.rel.toLowerCase()==="stylesheet")continue}e.removeChild(a)}}function QI(e,t,a,o){for(;e.nodeType===1;){var r=a;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!o&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(o){if(!e[Es])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(l=e.getAttribute("rel"),l==="stylesheet"&&e.hasAttribute("data-precedence"))break;if(l!==r.rel||e.getAttribute("href")!==(r.href==null||r.href===""?null:r.href)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin)||e.getAttribute("title")!==(r.title==null?null:r.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(l=e.getAttribute("src"),(l!==(r.src==null?null:r.src)||e.getAttribute("type")!==(r.type==null?null:r.type)||e.getAttribute("crossorigin")!==(r.crossOrigin==null?null:r.crossOrigin))&&l&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var l=r.name==null?null:""+r.name;if(r.type==="hidden"&&e.getAttribute("name")===l)return e}else return e;if(e=Aa(e.nextSibling),e===null)break}return null}function WI(e,t,a){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!a||(e=Aa(e.nextSibling),e===null))return null;return e}function Sb(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Aa(e.nextSibling),e===null))return null;return e}function em(e){return e.data==="$?"||e.data==="$~"}function tm(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function YI(e,t){var a=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||a.readyState!=="loading")t();else{var o=function(){t(),a.removeEventListener("DOMContentLoaded",o)};a.addEventListener("DOMContentLoaded",o),e._reactRetry=o}}function Aa(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var am=null;function Pk(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="/$"||a==="/&"){if(t===0)return Aa(e.nextSibling);t--}else a!=="$"&&a!=="$!"&&a!=="$?"&&a!=="$~"&&a!=="&"||t++}e=e.nextSibling}return null}function Nk(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var a=e.data;if(a==="$"||a==="$!"||a==="$?"||a==="$~"||a==="&"){if(t===0)return e;t--}else a!=="/$"&&a!=="/&"||t++}e=e.previousSibling}return null}function Lb(e,t,a){switch(t=Hi(a),e){case"html":if(e=t.documentElement,!e)throw Error(A(452));return e;case"head":if(e=t.head,!e)throw Error(A(453));return e;case"body":if(e=t.body,!e)throw Error(A(454));return e;default:throw Error(A(451))}}function ds(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);cm(e)}var Ta=new Map,Uk=new Set;function Fi(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var Ro=ke.d;ke.d={f:KI,r:ZI,D:JI,C:$I,L:ew,m:tw,X:ow,S:aw,M:rw};function KI(){var e=Ro.f(),t=lc();return e||t}function ZI(e){var t=an(e);t!==null&&t.tag===5&&t.type==="form"?gv(t):Ro.r(e)}var nn=typeof document>"u"?null:document;function Cb(e,t,a){var o=nn;if(o&&typeof t=="string"&&t){var r=Ca(t);r='link[rel="'+e+'"][href="'+r+'"]',typeof a=="string"&&(r+='[crossorigin="'+a+'"]'),Uk.has(r)||(Uk.add(r),e={rel:e,crossOrigin:a,href:t},o.querySelector(r)===null&&(t=o.createElement("link"),Dt(t,"link",e),Lt(t),o.head.appendChild(t)))}}function JI(e){Ro.D(e),Cb("dns-prefetch",e,null)}function $I(e,t){Ro.C(e,t),Cb("preconnect",e,t)}function ew(e,t,a){Ro.L(e,t,a);var o=nn;if(o&&e&&t){var r='link[rel="preload"][as="'+Ca(t)+'"]';t==="image"&&a&&a.imageSrcSet?(r+='[imagesrcset="'+Ca(a.imageSrcSet)+'"]',typeof a.imageSizes=="string"&&(r+='[imagesizes="'+Ca(a.imageSizes)+'"]')):r+='[href="'+Ca(e)+'"]';var l=r;switch(t){case"style":l=$l(e);break;case"script":l=sn(e)}Ta.has(l)||(e=Ne({rel:"preload",href:t==="image"&&a&&a.imageSrcSet?void 0:e,as:t},a),Ta.set(l,e),o.querySelector(r)!==null||t==="style"&&o.querySelector(Ns(l))||t==="script"&&o.querySelector(Us(l))||(t=o.createElement("link"),Dt(t,"link",e),Lt(t),o.head.appendChild(t)))}}function tw(e,t){Ro.m(e,t);var a=nn;if(a&&e){var o=t&&typeof t.as=="string"?t.as:"script",r='link[rel="modulepreload"][as="'+Ca(o)+'"][href="'+Ca(e)+'"]',l=r;switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":l=sn(e)}if(!Ta.has(l)&&(e=Ne({rel:"modulepreload",href:e},t),Ta.set(l,e),a.querySelector(r)===null)){switch(o){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(a.querySelector(Us(l)))return}o=a.createElement("link"),Dt(o,"link",e),Lt(o),a.head.appendChild(o)}}}function aw(e,t,a){Ro.S(e,t,a);var o=nn;if(o&&e){var r=Ul(o).hoistableStyles,l=$l(e);t=t||"default";var n=r.get(l);if(!n){var s={loading:0,preload:null};if(n=o.querySelector(Ns(l)))s.loading=5;else{e=Ne({rel:"stylesheet",href:e,"data-precedence":t},a),(a=Ta.get(l))&&Ym(e,a);var u=n=o.createElement("link");Lt(u),Dt(u,"link",e),u._p=new Promise(function(i,d){u.onload=i,u.onerror=d}),u.addEventListener("load",function(){s.loading|=1}),u.addEventListener("error",function(){s.loading|=2}),s.loading|=4,pi(n,t,o)}n={type:"stylesheet",instance:n,count:1,state:s},r.set(l,n)}}}function ow(e,t){Ro.X(e,t);var a=nn;if(a&&e){var o=Ul(a).hoistableScripts,r=sn(e),l=o.get(r);l||(l=a.querySelector(Us(r)),l||(e=Ne({src:e,async:!0},t),(t=Ta.get(r))&&Km(e,t),l=a.createElement("script"),Lt(l),Dt(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function rw(e,t){Ro.M(e,t);var a=nn;if(a&&e){var o=Ul(a).hoistableScripts,r=sn(e),l=o.get(r);l||(l=a.querySelector(Us(r)),l||(e=Ne({src:e,async:!0,type:"module"},t),(t=Ta.get(r))&&Km(e,t),l=a.createElement("script"),Lt(l),Dt(l,"link",e),a.head.appendChild(l)),l={type:"script",instance:l,count:1,state:null},o.set(r,l))}}function qk(e,t,a,o){var r=(r=Xo.current)?Fi(r):null;if(!r)throw Error(A(446));switch(e){case"meta":case"title":return null;case"style":return typeof a.precedence=="string"&&typeof a.href=="string"?(t=$l(a.href),a=Ul(r).hoistableStyles,o=a.get(t),o||(o={type:"style",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};case"link":if(a.rel==="stylesheet"&&typeof a.href=="string"&&typeof a.precedence=="string"){e=$l(a.href);var l=Ul(r).hoistableStyles,n=l.get(e);if(n||(r=r.ownerDocument||r,n={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},l.set(e,n),(l=r.querySelector(Ns(e)))&&!l._p&&(n.instance=l,n.state.loading=5),Ta.has(e)||(a={rel:"preload",as:"style",href:a.href,crossOrigin:a.crossOrigin,integrity:a.integrity,media:a.media,hrefLang:a.hrefLang,referrerPolicy:a.referrerPolicy},Ta.set(e,a),l||lw(r,e,a,n.state))),t&&o===null)throw Error(A(528,""));return n}if(t&&o!==null)throw Error(A(529,""));return null;case"script":return t=a.async,a=a.src,typeof a=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=sn(a),a=Ul(r).hoistableScripts,o=a.get(t),o||(o={type:"script",instance:null,count:0,state:null},a.set(t,o)),o):{type:"void",instance:null,count:0,state:null};default:throw Error(A(444,e))}}function $l(e){return'href="'+Ca(e)+'"'}function Ns(e){return'link[rel="stylesheet"]['+e+"]"}function Ib(e){return Ne({},e,{"data-precedence":e.precedence,precedence:null})}function lw(e,t,a,o){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?o.loading=1:(t=e.createElement("link"),o.preload=t,t.addEventListener("load",function(){return o.loading|=1}),t.addEventListener("error",function(){return o.loading|=2}),Dt(t,"link",a),Lt(t),e.head.appendChild(t))}function sn(e){return'[src="'+Ca(e)+'"]'}function Us(e){return"script[async]"+e}function zk(e,t,a){if(t.count++,t.instance===null)switch(t.type){case"style":var o=e.querySelector('style[data-href~="'+Ca(a.href)+'"]');if(o)return t.instance=o,Lt(o),o;var r=Ne({},a,{"data-href":a.href,"data-precedence":a.precedence,href:null,precedence:null});return o=(e.ownerDocument||e).createElement("style"),Lt(o),Dt(o,"style",r),pi(o,a.precedence,e),t.instance=o;case"stylesheet":r=$l(a.href);var l=e.querySelector(Ns(r));if(l)return t.state.loading|=4,t.instance=l,Lt(l),l;o=Ib(a),(r=Ta.get(r))&&Ym(o,r),l=(e.ownerDocument||e).createElement("link"),Lt(l);var n=l;return n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Dt(l,"link",o),t.state.loading|=4,pi(l,a.precedence,e),t.instance=l;case"script":return l=sn(a.src),(r=e.querySelector(Us(l)))?(t.instance=r,Lt(r),r):(o=a,(r=Ta.get(l))&&(o=Ne({},a),Km(o,r)),e=e.ownerDocument||e,r=e.createElement("script"),Lt(r),Dt(r,"link",o),e.head.appendChild(r),t.instance=r);case"void":return null;default:throw Error(A(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(o=t.instance,t.state.loading|=4,pi(o,a.precedence,e));return t.instance}function pi(e,t,a){for(var o=a.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),r=o.length?o[o.length-1]:null,l=r,n=0;n<o.length;n++){var s=o[n];if(s.dataset.precedence===t)l=s;else if(l!==r)break}l?l.parentNode.insertBefore(e,l.nextSibling):(t=a.nodeType===9?a.head:a,t.insertBefore(e,t.firstChild))}function Ym(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function Km(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var hi=null;function _k(e,t,a){if(hi===null){var o=new Map,r=hi=new Map;r.set(a,o)}else r=hi,o=r.get(a),o||(o=new Map,r.set(a,o));if(o.has(e))return o;for(o.set(e,null),a=a.getElementsByTagName(e),r=0;r<a.length;r++){var l=a[r];if(!(l[Es]||l[At]||e==="link"&&l.getAttribute("rel")==="stylesheet")&&l.namespaceURI!=="http://www.w3.org/2000/svg"){var n=l.getAttribute(t)||"";n=e+n;var s=o.get(n);s?s.push(l):o.set(n,[l])}}return o}function Hk(e,t,a){e=e.ownerDocument||e,e.head.insertBefore(a,t==="title"?e.querySelector("head > title"):null)}function nw(e,t,a){if(a===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function wb(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function sw(e,t,a,o){if(a.type==="stylesheet"&&(typeof o.media!="string"||matchMedia(o.media).matches!==!1)&&(a.state.loading&4)===0){if(a.instance===null){var r=$l(o.href),l=t.querySelector(Ns(r));if(l){t=l._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Gi.bind(e),t.then(e,e)),a.state.loading|=4,a.instance=l,Lt(l);return}l=t.ownerDocument||t,o=Ib(o),(r=Ta.get(r))&&Ym(o,r),l=l.createElement("link"),Lt(l);var n=l;n._p=new Promise(function(s,u){n.onload=s,n.onerror=u}),Dt(l,"link",o),a.instance=l}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(a,t),(t=a.state.preload)&&(a.state.loading&3)===0&&(e.count++,a=Gi.bind(e),t.addEventListener("load",a),t.addEventListener("error",a))}}var uf=0;function uw(e,t){return e.stylesheets&&e.count===0&&gi(e,e.stylesheets),0<e.count||0<e.imgCount?function(a){var o=setTimeout(function(){if(e.stylesheets&&gi(e,e.stylesheets),e.unsuspend){var l=e.unsuspend;e.unsuspend=null,l()}},6e4+t);0<e.imgBytes&&uf===0&&(uf=62500*FI());var r=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&gi(e,e.stylesheets),e.unsuspend)){var l=e.unsuspend;e.unsuspend=null,l()}},(e.imgBytes>uf?50:800)+t);return e.unsuspend=a,function(){e.unsuspend=null,clearTimeout(o),clearTimeout(r)}}:null}function Gi(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)gi(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Vi=null;function gi(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Vi=new Map,t.forEach(iw,e),Vi=null,Gi.call(e))}function iw(e,t){if(!(t.state.loading&4)){var a=Vi.get(e);if(a)var o=a.get(null);else{a=new Map,Vi.set(e,a);for(var r=e.querySelectorAll("link[data-precedence],style[data-precedence]"),l=0;l<r.length;l++){var n=r[l];(n.nodeName==="LINK"||n.getAttribute("media")!=="not all")&&(a.set(n.dataset.precedence,n),o=n)}o&&a.set(null,o)}r=t.instance,n=r.getAttribute("data-precedence"),l=a.get(n)||o,l===o&&a.set(null,r),a.set(n,r),this.count++,o=Gi.bind(this),r.addEventListener("load",o),r.addEventListener("error",o),l?l.parentNode.insertBefore(r,l.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(r,e.firstChild)),t.state.loading|=4}}var Ls={$$typeof:go,Provider:null,Consumer:null,_currentValue:Mr,_currentValue2:Mr,_threadCount:0};function cw(e,t,a,o,r,l,n,s,u){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=Bd(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=Bd(0),this.hiddenUpdates=Bd(null),this.identifierPrefix=o,this.onUncaughtError=r,this.onCaughtError=l,this.onRecoverableError=n,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=u,this.incompleteTransitions=new Map}function Rb(e,t,a,o,r,l,n,s,u,i,d,m){return e=new cw(e,t,a,n,u,i,d,m,s),t=1,l===!0&&(t|=24),l=ia(3,null,null,t),e.current=l,l.stateNode=e,t=Sm(),t.refCount++,e.pooledCache=t,t.refCount++,l.memoizedState={element:o,isDehydrated:a,cache:t},Im(l),e}function Ab(e){return e?(e=Ol,e):Ol}function Tb(e,t,a,o,r,l){r=Ab(r),o.context===null?o.context=r:o.pendingContext=r,o=Wo(t),o.payload={element:a},l=l===void 0?null:l,l!==null&&(o.callback=l),a=Yo(e,o,t),a!==null&&(Jt(a,e,t),os(a,e,t))}function Fk(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var a=e.retryLane;e.retryLane=a!==0&&a<t?a:t}}function Zm(e,t){Fk(e,t),(e=e.alternate)&&Fk(e,t)}function Eb(e){if(e.tag===13||e.tag===31){var t=jr(e,67108864);t!==null&&Jt(t,e,67108864),Zm(e,67108864)}}function Gk(e){if(e.tag===13||e.tag===31){var t=pa();t=um(t);var a=jr(e,t);a!==null&&Jt(a,e,t),Zm(e,t)}}var ji=!0;function dw(e,t,a,o){var r=K.T;K.T=null;var l=ke.p;try{ke.p=2,Jm(e,t,a,o)}finally{ke.p=l,K.T=r}}function fw(e,t,a,o){var r=K.T;K.T=null;var l=ke.p;try{ke.p=8,Jm(e,t,a,o)}finally{ke.p=l,K.T=r}}function Jm(e,t,a,o){if(ji){var r=om(o);if(r===null)nf(e,t,o,Xi,a),Vk(e,o);else if(pw(r,e,t,a,o))o.stopPropagation();else if(Vk(e,o),t&4&&-1<mw.indexOf(e)){for(;r!==null;){var l=an(r);if(l!==null)switch(l.tag){case 3:if(l=l.stateNode,l.current.memoizedState.isDehydrated){var n=Tr(l.pendingLanes);if(n!==0){var s=l;for(s.pendingLanes|=2,s.entangledLanes|=2;n;){var u=1<<31-ma(n);s.entanglements[1]|=u,n&=~u}$a(l),(ge&6)===0&&(Pi=da()+500,Ps(0,!1))}}break;case 31:case 13:s=jr(l,2),s!==null&&Jt(s,l,2),lc(),Zm(l,2)}if(l=om(o),l===null&&nf(e,t,o,Xi,a),l===r)break;r=l}r!==null&&o.stopPropagation()}else nf(e,t,o,null,a)}}function om(e){return e=fm(e),$m(e)}var Xi=null;function $m(e){if(Xi=null,e=Rl(e),e!==null){var t=ws(e);if(t===null)e=null;else{var a=t.tag;if(a===13){if(e=Kk(t),e!==null)return e;e=null}else if(a===31){if(e=Zk(t),e!==null)return e;e=null}else if(a===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Xi=e,null}function Db(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(eC()){case ty:return 2;case ay:return 8;case xi:case tC:return 32;case oy:return 268435456;default:return 32}default:return 32}}var rm=!1,Jo=null,$o=null,er=null,Cs=new Map,Is=new Map,_o=[],mw="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function Vk(e,t){switch(e){case"focusin":case"focusout":Jo=null;break;case"dragenter":case"dragleave":$o=null;break;case"mouseover":case"mouseout":er=null;break;case"pointerover":case"pointerout":Cs.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":Is.delete(t.pointerId)}}function Xn(e,t,a,o,r,l){return e===null||e.nativeEvent!==l?(e={blockedOn:t,domEventName:a,eventSystemFlags:o,nativeEvent:l,targetContainers:[r]},t!==null&&(t=an(t),t!==null&&Eb(t)),e):(e.eventSystemFlags|=o,t=e.targetContainers,r!==null&&t.indexOf(r)===-1&&t.push(r),e)}function pw(e,t,a,o,r){switch(t){case"focusin":return Jo=Xn(Jo,e,t,a,o,r),!0;case"dragenter":return $o=Xn($o,e,t,a,o,r),!0;case"mouseover":return er=Xn(er,e,t,a,o,r),!0;case"pointerover":var l=r.pointerId;return Cs.set(l,Xn(Cs.get(l)||null,e,t,a,o,r)),!0;case"gotpointercapture":return l=r.pointerId,Is.set(l,Xn(Is.get(l)||null,e,t,a,o,r)),!0}return!1}function Mb(e){var t=Rl(e.target);if(t!==null){var a=ws(t);if(a!==null){if(t=a.tag,t===13){if(t=Kk(a),t!==null){e.blockedOn=t,Rg(e.priority,function(){Gk(a)});return}}else if(t===31){if(t=Zk(a),t!==null){e.blockedOn=t,Rg(e.priority,function(){Gk(a)});return}}else if(t===3&&a.stateNode.current.memoizedState.isDehydrated){e.blockedOn=a.tag===3?a.stateNode.containerInfo:null;return}}}e.blockedOn=null}function ki(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var a=om(e.nativeEvent);if(a===null){a=e.nativeEvent;var o=new a.constructor(a.type,a);Sf=o,a.target.dispatchEvent(o),Sf=null}else return t=an(a),t!==null&&Eb(t),e.blockedOn=a,!1;t.shift()}return!0}function jk(e,t,a){ki(e)&&a.delete(t)}function hw(){rm=!1,Jo!==null&&ki(Jo)&&(Jo=null),$o!==null&&ki($o)&&($o=null),er!==null&&ki(er)&&(er=null),Cs.forEach(jk),Is.forEach(jk)}function ti(e,t){e.blockedOn===t&&(e.blockedOn=null,rm||(rm=!0,gt.unstable_scheduleCallback(gt.unstable_NormalPriority,hw)))}var ai=null;function Xk(e){ai!==e&&(ai=e,gt.unstable_scheduleCallback(gt.unstable_NormalPriority,function(){ai===e&&(ai=null);for(var t=0;t<e.length;t+=3){var a=e[t],o=e[t+1],r=e[t+2];if(typeof o!="function"){if($m(o||a)===null)continue;break}var l=an(a);l!==null&&(e.splice(t,3),t-=3,qf(l,{pending:!0,data:r,method:a.method,action:o},o,r))}}))}function en(e){function t(u){return ti(u,e)}Jo!==null&&ti(Jo,e),$o!==null&&ti($o,e),er!==null&&ti(er,e),Cs.forEach(t),Is.forEach(t);for(var a=0;a<_o.length;a++){var o=_o[a];o.blockedOn===e&&(o.blockedOn=null)}for(;0<_o.length&&(a=_o[0],a.blockedOn===null);)Mb(a),a.blockedOn===null&&_o.shift();if(a=(e.ownerDocument||e).$$reactFormReplay,a!=null)for(o=0;o<a.length;o+=3){var r=a[o],l=a[o+1],n=r[$t]||null;if(typeof l=="function")n||Xk(a);else if(n){var s=null;if(l&&l.hasAttribute("formAction")){if(r=l,n=l[$t]||null)s=n.formAction;else if($m(r)!==null)continue}else s=n.action;typeof s=="function"?a[o+1]=s:(a.splice(o,3),o-=3),Xk(a)}}}function Ob(){function e(l){l.canIntercept&&l.info==="react-transition"&&l.intercept({handler:function(){return new Promise(function(n){return r=n})},focusReset:"manual",scroll:"manual"})}function t(){r!==null&&(r(),r=null),o||setTimeout(a,20)}function a(){if(!o&&!navigation.transition){var l=navigation.currentEntry;l&&l.url!=null&&navigation.navigate(l.url,{state:l.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var o=!1,r=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(a,100),function(){o=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),r!==null&&(r(),r=null)}}}function ep(e){this._internalRoot=e}uc.prototype.render=ep.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(A(409));var a=t.current,o=pa();Tb(a,o,e,t,null,null)};uc.prototype.unmount=ep.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;Tb(e.current,2,null,e,null,null),lc(),t[tn]=null}};function uc(e){this._internalRoot=e}uc.prototype.unstable_scheduleHydration=function(e){if(e){var t=uy();e={blockedOn:null,target:e,priority:t};for(var a=0;a<_o.length&&t!==0&&t<_o[a].priority;a++);_o.splice(a,0,e),a===0&&Mb(e)}};var Qk=Wk.version;if(Qk!=="19.2.4")throw Error(A(527,Qk,"19.2.4"));ke.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(A(188)):(e=Object.keys(e).join(","),Error(A(268,e)));return e=QL(t),e=e!==null?Jk(e):null,e=e===null?null:e.stateNode,e};var gw={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:K,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Qn=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Qn.isDisabled&&Qn.supportsFiber))try{Rs=Qn.inject(gw),fa=Qn}catch{}var Qn;ic.createRoot=function(e,t){if(!Yk(e))throw Error(A(299));var a=!1,o="",r=Cv,l=Iv,n=wv;return t!=null&&(t.unstable_strictMode===!0&&(a=!0),t.identifierPrefix!==void 0&&(o=t.identifierPrefix),t.onUncaughtError!==void 0&&(r=t.onUncaughtError),t.onCaughtError!==void 0&&(l=t.onCaughtError),t.onRecoverableError!==void 0&&(n=t.onRecoverableError)),t=Rb(e,1,!1,null,null,a,o,null,r,l,n,Ob),e[tn]=t.current,Wm(e),new ep(t)};ic.hydrateRoot=function(e,t,a){if(!Yk(e))throw Error(A(299));var o=!1,r="",l=Cv,n=Iv,s=wv,u=null;return a!=null&&(a.unstable_strictMode===!0&&(o=!0),a.identifierPrefix!==void 0&&(r=a.identifierPrefix),a.onUncaughtError!==void 0&&(l=a.onUncaughtError),a.onCaughtError!==void 0&&(n=a.onCaughtError),a.onRecoverableError!==void 0&&(s=a.onRecoverableError),a.formState!==void 0&&(u=a.formState)),t=Rb(e,1,!0,t,a??null,o,r,u,l,n,s,Ob),t.context=Ab(null),a=t.current,o=pa(),o=um(o),r=Wo(o),r.callback=null,Yo(a,r,o),a=o,t.current.lanes=a,Ts(t,a),$a(t),e[tn]=t.current,Wm(e),new uc(t)};ic.version="19.2.4"});var Ub=Xa((pT,Nb)=>{"use strict";function Pb(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(Pb)}catch(e){console.error(e)}}Pb(),Nb.exports=Bb()});var Fb=Xa(fc=>{"use strict";var kw=Symbol.for("react.transitional.element"),yw=Symbol.for("react.fragment");function Hb(e,t,a){var o=null;if(a!==void 0&&(o=""+a),t.key!==void 0&&(o=""+t.key),"key"in t){a={};for(var r in t)r!=="key"&&(a[r]=t[r])}else a=t;return t=a.ref,{$$typeof:kw,type:e,key:o,ref:t!==void 0?t:null,props:a}}fc.Fragment=yw;fc.jsx=Hb;fc.jsxs=Hb});var ne=Xa((bT,Gb)=>{"use strict";Gb.exports=Fb()});var ot=M(ae(),1),lL=M(Ub(),1);var cc=["A\u697C","B\u697C","C\u697C","D\u697C","E\u697C","H\u697C","110\u7AD9"];var dc=M(ae(),1),qs=(0,dc.createContext)(null);function sr(){let e=(0,dc.useContext)(qs);if(!e)throw new Error("\u672A\u53D6\u5F97\u706F\u5854\u76D8\u70B9\u8EAB\u4EFD");return e}var qb=M(ae(),1),zs=(0,qb.createContext)(null);var ut=M(ae(),1);var _b=M(ae(),1);function zb(e,t){if(typeof e=="function")return e(t);e!=null&&(e.current=t)}function Qr(...e){return t=>{let a=!1,o=e.map(r=>{let l=zb(r,t);return!a&&typeof l=="function"&&(a=!0),l});if(a)return()=>{for(let r=0;r<o.length;r++){let l=o[r];typeof l=="function"?l():zb(e[r],null)}}}}function _a(...e){return _b.useCallback(Qr(...e),e)}var mc=M(ne(),1),vw=Symbol.for("react.lazy"),pc=ut[" use ".trim().toString()];function bw(e){return typeof e=="object"&&e!==null&&"then"in e}function Vb(e){return e!=null&&typeof e=="object"&&"$$typeof"in e&&e.$$typeof===vw&&"_payload"in e&&bw(e._payload)}function xw(e){let t=Sw(e),a=ut.forwardRef((o,r)=>{let{children:l,...n}=o;Vb(l)&&typeof pc=="function"&&(l=pc(l._payload));let s=ut.Children.toArray(l),u=s.find(Cw);if(u){let i=u.props.children,d=s.map(m=>m===u?ut.Children.count(i)>1?ut.Children.only(null):ut.isValidElement(i)?i.props.children:null:m);return(0,mc.jsx)(t,{...n,ref:r,children:ut.isValidElement(i)?ut.cloneElement(i,void 0,d):null})}return(0,mc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}var hc=xw("Slot");function Sw(e){let t=ut.forwardRef((a,o)=>{let{children:r,...l}=a;if(Vb(r)&&typeof pc=="function"&&(r=pc(r._payload)),ut.isValidElement(r)){let n=ww(r),s=Iw(l,r.props);return r.type!==ut.Fragment&&(s.ref=o?Qr(o,n):n),ut.cloneElement(r,s)}return ut.Children.count(r)>1?ut.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var Lw=Symbol("radix.slottable");function Cw(e){return ut.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===Lw}function Iw(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function ww(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}function jb(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=jb(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Xb(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=jb(e))&&(o&&(o+=" "),o+=t);return o}var Qb=e=>typeof e=="boolean"?`${e}`:e===0?"0":e,Wb=Xb,gc=(e,t)=>a=>{var o;if(t?.variants==null)return Wb(e,a?.class,a?.className);let{variants:r,defaultVariants:l}=t,n=Object.keys(r).map(i=>{let d=a?.[i],m=l?.[i];if(d===null)return null;let f=Qb(d)||Qb(m);return r[i][f]}),s=a&&Object.entries(a).reduce((i,d)=>{let[m,f]=d;return f===void 0||(i[m]=f),i},{}),u=t==null||(o=t.compoundVariants)===null||o===void 0?void 0:o.reduce((i,d)=>{let{class:m,className:f,...g}=d;return Object.entries(g).every(L=>{let[k,S]=L;return Array.isArray(S)?S.includes({...l,...s}[k]):{...l,...s}[k]===S})?[...i,m,f]:i},[]);return Wb(e,n,u,a?.class,a?.className)};function Yb(e){var t,a,o="";if(typeof e=="string"||typeof e=="number")o+=e;else if(typeof e=="object")if(Array.isArray(e)){var r=e.length;for(t=0;t<r;t++)e[t]&&(a=Yb(e[t]))&&(o&&(o+=" "),o+=a)}else for(a in e)e[a]&&(o&&(o+=" "),o+=a);return o}function Kb(){for(var e,t,a=0,o="",r=arguments.length;a<r;a++)(e=arguments[a])&&(t=Yb(e))&&(o&&(o+=" "),o+=t);return o}var Rw=(e,t)=>{let a=new Array(e.length+t.length);for(let o=0;o<e.length;o++)a[o]=e[o];for(let o=0;o<t.length;o++)a[e.length+o]=t[o];return a},Aw=(e,t)=>({classGroupId:e,validator:t}),tx=(e=new Map,t=null,a)=>({nextPart:e,validators:t,classGroupId:a});var Zb=[],Tw="arbitrary..",Ew=e=>{let t=Mw(e),{conflictingClassGroups:a,conflictingClassGroupModifiers:o}=e;return{getClassGroupId:n=>{if(n.startsWith("[")&&n.endsWith("]"))return Dw(n);let s=n.split("-"),u=s[0]===""&&s.length>1?1:0;return ax(s,u,t)},getConflictingClassGroupIds:(n,s)=>{if(s){let u=o[n],i=a[n];return u?i?Rw(i,u):u:i||Zb}return a[n]||Zb}}},ax=(e,t,a)=>{if(e.length-t===0)return a.classGroupId;let r=e[t],l=a.nextPart.get(r);if(l){let i=ax(e,t+1,l);if(i)return i}let n=a.validators;if(n===null)return;let s=t===0?e.join("-"):e.slice(t).join("-"),u=n.length;for(let i=0;i<u;i++){let d=n[i];if(d.validator(s))return d.classGroupId}},Dw=e=>e.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let t=e.slice(1,-1),a=t.indexOf(":"),o=t.slice(0,a);return o?Tw+o:void 0})(),Mw=e=>{let{theme:t,classGroups:a}=e;return Ow(a,t)},Ow=(e,t)=>{let a=tx();for(let o in e){let r=e[o];op(r,a,o,t)}return a},op=(e,t,a,o)=>{let r=e.length;for(let l=0;l<r;l++){let n=e[l];Bw(n,t,a,o)}},Bw=(e,t,a,o)=>{if(typeof e=="string"){Pw(e,t,a);return}if(typeof e=="function"){Nw(e,t,a,o);return}Uw(e,t,a,o)},Pw=(e,t,a)=>{let o=e===""?t:ox(t,e);o.classGroupId=a},Nw=(e,t,a,o)=>{if(qw(e)){op(e(o),t,a,o);return}t.validators===null&&(t.validators=[]),t.validators.push(Aw(a,e))},Uw=(e,t,a,o)=>{let r=Object.entries(e),l=r.length;for(let n=0;n<l;n++){let[s,u]=r[n];op(u,ox(t,s),a,o)}},ox=(e,t)=>{let a=e,o=t.split("-"),r=o.length;for(let l=0;l<r;l++){let n=o[l],s=a.nextPart.get(n);s||(s=tx(),a.nextPart.set(n,s)),a=s}return a},qw=e=>"isThemeGetter"in e&&e.isThemeGetter===!0,zw=e=>{if(e<1)return{get:()=>{},set:()=>{}};let t=0,a=Object.create(null),o=Object.create(null),r=(l,n)=>{a[l]=n,t++,t>e&&(t=0,o=a,a=Object.create(null))};return{get(l){let n=a[l];if(n!==void 0)return n;if((n=o[l])!==void 0)return r(l,n),n},set(l,n){l in a?a[l]=n:r(l,n)}}};var _w=[],Jb=(e,t,a,o,r)=>({modifiers:e,hasImportantModifier:t,baseClassName:a,maybePostfixModifierPosition:o,isExternal:r}),Hw=e=>{let{prefix:t,experimentalParseClassName:a}=e,o=r=>{let l=[],n=0,s=0,u=0,i,d=r.length;for(let k=0;k<d;k++){let S=r[k];if(n===0&&s===0){if(S===":"){l.push(r.slice(u,k)),u=k+1;continue}if(S==="/"){i=k;continue}}S==="["?n++:S==="]"?n--:S==="("?s++:S===")"&&s--}let m=l.length===0?r:r.slice(u),f=m,g=!1;m.endsWith("!")?(f=m.slice(0,-1),g=!0):m.startsWith("!")&&(f=m.slice(1),g=!0);let L=i&&i>u?i-u:void 0;return Jb(l,g,f,L)};if(t){let r=t+":",l=o;o=n=>n.startsWith(r)?l(n.slice(r.length)):Jb(_w,!1,n,void 0,!0)}if(a){let r=o;o=l=>a({className:l,parseClassName:r})}return o},Fw=e=>{let t=new Map;return e.orderSensitiveModifiers.forEach((a,o)=>{t.set(a,1e6+o)}),a=>{let o=[],r=[];for(let l=0;l<a.length;l++){let n=a[l],s=n[0]==="[",u=t.has(n);s||u?(r.length>0&&(r.sort(),o.push(...r),r=[]),o.push(n)):r.push(n)}return r.length>0&&(r.sort(),o.push(...r)),o}},Gw=e=>({cache:zw(e.cacheSize),parseClassName:Hw(e),sortModifiers:Fw(e),...Ew(e)}),Vw=/\s+/,jw=(e,t)=>{let{parseClassName:a,getClassGroupId:o,getConflictingClassGroupIds:r,sortModifiers:l}=t,n=[],s=e.trim().split(Vw),u="";for(let i=s.length-1;i>=0;i-=1){let d=s[i],{isExternal:m,modifiers:f,hasImportantModifier:g,baseClassName:L,maybePostfixModifierPosition:k}=a(d);if(m){u=d+(u.length>0?" "+u:u);continue}let S=!!k,c=o(S?L.substring(0,k):L);if(!c){if(!S){u=d+(u.length>0?" "+u:u);continue}if(c=o(L),!c){u=d+(u.length>0?" "+u:u);continue}S=!1}let p=f.length===0?"":f.length===1?f[0]:l(f).join(":"),h=g?p+"!":p,b=h+c;if(n.indexOf(b)>-1)continue;n.push(b);let y=r(c,S);for(let R=0;R<y.length;++R){let I=y[R];n.push(h+I)}u=d+(u.length>0?" "+u:u)}return u},Xw=(...e)=>{let t=0,a,o,r="";for(;t<e.length;)(a=e[t++])&&(o=rx(a))&&(r&&(r+=" "),r+=o);return r},rx=e=>{if(typeof e=="string")return e;let t,a="";for(let o=0;o<e.length;o++)e[o]&&(t=rx(e[o]))&&(a&&(a+=" "),a+=t);return a},Qw=(e,...t)=>{let a,o,r,l,n=u=>{let i=t.reduce((d,m)=>m(d),e());return a=Gw(i),o=a.cache.get,r=a.cache.set,l=s,s(u)},s=u=>{let i=o(u);if(i)return i;let d=jw(u,a);return r(u,d),d};return l=n,(...u)=>l(Xw(...u))},Ww=[],kt=e=>{let t=a=>a[e]||Ww;return t.isThemeGetter=!0,t},lx=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,nx=/^\((?:(\w[\w-]*):)?(.+)\)$/i,Yw=/^\d+\/\d+$/,Kw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,Zw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Jw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,$w=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,e1=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,un=e=>Yw.test(e),le=e=>!!e&&!Number.isNaN(Number(e)),ur=e=>!!e&&Number.isInteger(Number(e)),tp=e=>e.endsWith("%")&&le(e.slice(0,-1)),Ao=e=>Kw.test(e),t1=()=>!0,a1=e=>Zw.test(e)&&!Jw.test(e),sx=()=>!1,o1=e=>$w.test(e),r1=e=>e1.test(e),l1=e=>!U(e)&&!q(e),n1=e=>cn(e,cx,sx),U=e=>lx.test(e),Wr=e=>cn(e,dx,a1),ap=e=>cn(e,d1,le),$b=e=>cn(e,ux,sx),s1=e=>cn(e,ix,r1),kc=e=>cn(e,fx,o1),q=e=>nx.test(e),_s=e=>dn(e,dx),u1=e=>dn(e,f1),ex=e=>dn(e,ux),i1=e=>dn(e,cx),c1=e=>dn(e,ix),yc=e=>dn(e,fx,!0),cn=(e,t,a)=>{let o=lx.exec(e);return o?o[1]?t(o[1]):a(o[2]):!1},dn=(e,t,a=!1)=>{let o=nx.exec(e);return o?o[1]?t(o[1]):a:!1},ux=e=>e==="position"||e==="percentage",ix=e=>e==="image"||e==="url",cx=e=>e==="length"||e==="size"||e==="bg-size",dx=e=>e==="length",d1=e=>e==="number",f1=e=>e==="family-name",fx=e=>e==="shadow";var m1=()=>{let e=kt("color"),t=kt("font"),a=kt("text"),o=kt("font-weight"),r=kt("tracking"),l=kt("leading"),n=kt("breakpoint"),s=kt("container"),u=kt("spacing"),i=kt("radius"),d=kt("shadow"),m=kt("inset-shadow"),f=kt("text-shadow"),g=kt("drop-shadow"),L=kt("blur"),k=kt("perspective"),S=kt("aspect"),c=kt("ease"),p=kt("animate"),h=()=>["auto","avoid","all","avoid-page","page","left","right","column"],b=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],y=()=>[...b(),q,U],R=()=>["auto","hidden","clip","visible","scroll"],I=()=>["auto","contain","none"],w=()=>[q,U,u],B=()=>[un,"full","auto",...w()],O=()=>[ur,"none","subgrid",q,U],_=()=>["auto",{span:["full",ur,q,U]},ur,q,U],ee=()=>[ur,"auto",q,U],z=()=>["auto","min","max","fr",q,U],$=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],J=()=>["start","end","center","stretch","center-safe","end-safe"],X=()=>["auto",...w()],qe=()=>[un,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...w()],H=()=>[e,q,U],_t=()=>[...b(),ex,$b,{position:[q,U]}],pe=()=>["no-repeat",{repeat:["","x","y","space","round"]}],j=()=>["auto","cover","contain",i1,n1,{size:[q,U]}],Ve=()=>[tp,_s,Wr],Y=()=>["","none","full",i,q,U],ye=()=>["",le,_s,Wr],he=()=>["solid","dashed","dotted","double"],F=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],V=()=>[le,tp,ex,$b],ze=()=>["","none",L,q,U],ft=()=>["none",le,q,U],Ht=()=>["none",le,q,U],mt=()=>[le,q,U],Re=()=>[un,"full",...w()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[Ao],breakpoint:[Ao],color:[t1],container:[Ao],"drop-shadow":[Ao],ease:["in","out","in-out"],font:[l1],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[Ao],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[Ao],shadow:[Ao],spacing:["px",le],text:[Ao],"text-shadow":[Ao],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",un,U,q,S]}],container:["container"],columns:[{columns:[le,U,q,s]}],"break-after":[{"break-after":h()}],"break-before":[{"break-before":h()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:y()}],overflow:[{overflow:R()}],"overflow-x":[{"overflow-x":R()}],"overflow-y":[{"overflow-y":R()}],overscroll:[{overscroll:I()}],"overscroll-x":[{"overscroll-x":I()}],"overscroll-y":[{"overscroll-y":I()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:B()}],"inset-x":[{"inset-x":B()}],"inset-y":[{"inset-y":B()}],start:[{start:B()}],end:[{end:B()}],top:[{top:B()}],right:[{right:B()}],bottom:[{bottom:B()}],left:[{left:B()}],visibility:["visible","invisible","collapse"],z:[{z:[ur,"auto",q,U]}],basis:[{basis:[un,"full","auto",s,...w()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[le,un,"auto","initial","none",U]}],grow:[{grow:["",le,q,U]}],shrink:[{shrink:["",le,q,U]}],order:[{order:[ur,"first","last","none",q,U]}],"grid-cols":[{"grid-cols":O()}],"col-start-end":[{col:_()}],"col-start":[{"col-start":ee()}],"col-end":[{"col-end":ee()}],"grid-rows":[{"grid-rows":O()}],"row-start-end":[{row:_()}],"row-start":[{"row-start":ee()}],"row-end":[{"row-end":ee()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":z()}],"auto-rows":[{"auto-rows":z()}],gap:[{gap:w()}],"gap-x":[{"gap-x":w()}],"gap-y":[{"gap-y":w()}],"justify-content":[{justify:[...$(),"normal"]}],"justify-items":[{"justify-items":[...J(),"normal"]}],"justify-self":[{"justify-self":["auto",...J()]}],"align-content":[{content:["normal",...$()]}],"align-items":[{items:[...J(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...J(),{baseline:["","last"]}]}],"place-content":[{"place-content":$()}],"place-items":[{"place-items":[...J(),"baseline"]}],"place-self":[{"place-self":["auto",...J()]}],p:[{p:w()}],px:[{px:w()}],py:[{py:w()}],ps:[{ps:w()}],pe:[{pe:w()}],pt:[{pt:w()}],pr:[{pr:w()}],pb:[{pb:w()}],pl:[{pl:w()}],m:[{m:X()}],mx:[{mx:X()}],my:[{my:X()}],ms:[{ms:X()}],me:[{me:X()}],mt:[{mt:X()}],mr:[{mr:X()}],mb:[{mb:X()}],ml:[{ml:X()}],"space-x":[{"space-x":w()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":w()}],"space-y-reverse":["space-y-reverse"],size:[{size:qe()}],w:[{w:[s,"screen",...qe()]}],"min-w":[{"min-w":[s,"screen","none",...qe()]}],"max-w":[{"max-w":[s,"screen","none","prose",{screen:[n]},...qe()]}],h:[{h:["screen","lh",...qe()]}],"min-h":[{"min-h":["screen","lh","none",...qe()]}],"max-h":[{"max-h":["screen","lh",...qe()]}],"font-size":[{text:["base",a,_s,Wr]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[o,q,ap]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",tp,U]}],"font-family":[{font:[u1,U,t]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[r,q,U]}],"line-clamp":[{"line-clamp":[le,"none",q,ap]}],leading:[{leading:[l,...w()]}],"list-image":[{"list-image":["none",q,U]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",q,U]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:H()}],"text-color":[{text:H()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...he(),"wavy"]}],"text-decoration-thickness":[{decoration:[le,"from-font","auto",q,Wr]}],"text-decoration-color":[{decoration:H()}],"underline-offset":[{"underline-offset":[le,"auto",q,U]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:w()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",q,U]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",q,U]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:_t()}],"bg-repeat":[{bg:pe()}],"bg-size":[{bg:j()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},ur,q,U],radial:["",q,U],conic:[ur,q,U]},c1,s1]}],"bg-color":[{bg:H()}],"gradient-from-pos":[{from:Ve()}],"gradient-via-pos":[{via:Ve()}],"gradient-to-pos":[{to:Ve()}],"gradient-from":[{from:H()}],"gradient-via":[{via:H()}],"gradient-to":[{to:H()}],rounded:[{rounded:Y()}],"rounded-s":[{"rounded-s":Y()}],"rounded-e":[{"rounded-e":Y()}],"rounded-t":[{"rounded-t":Y()}],"rounded-r":[{"rounded-r":Y()}],"rounded-b":[{"rounded-b":Y()}],"rounded-l":[{"rounded-l":Y()}],"rounded-ss":[{"rounded-ss":Y()}],"rounded-se":[{"rounded-se":Y()}],"rounded-ee":[{"rounded-ee":Y()}],"rounded-es":[{"rounded-es":Y()}],"rounded-tl":[{"rounded-tl":Y()}],"rounded-tr":[{"rounded-tr":Y()}],"rounded-br":[{"rounded-br":Y()}],"rounded-bl":[{"rounded-bl":Y()}],"border-w":[{border:ye()}],"border-w-x":[{"border-x":ye()}],"border-w-y":[{"border-y":ye()}],"border-w-s":[{"border-s":ye()}],"border-w-e":[{"border-e":ye()}],"border-w-t":[{"border-t":ye()}],"border-w-r":[{"border-r":ye()}],"border-w-b":[{"border-b":ye()}],"border-w-l":[{"border-l":ye()}],"divide-x":[{"divide-x":ye()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":ye()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...he(),"hidden","none"]}],"divide-style":[{divide:[...he(),"hidden","none"]}],"border-color":[{border:H()}],"border-color-x":[{"border-x":H()}],"border-color-y":[{"border-y":H()}],"border-color-s":[{"border-s":H()}],"border-color-e":[{"border-e":H()}],"border-color-t":[{"border-t":H()}],"border-color-r":[{"border-r":H()}],"border-color-b":[{"border-b":H()}],"border-color-l":[{"border-l":H()}],"divide-color":[{divide:H()}],"outline-style":[{outline:[...he(),"none","hidden"]}],"outline-offset":[{"outline-offset":[le,q,U]}],"outline-w":[{outline:["",le,_s,Wr]}],"outline-color":[{outline:H()}],shadow:[{shadow:["","none",d,yc,kc]}],"shadow-color":[{shadow:H()}],"inset-shadow":[{"inset-shadow":["none",m,yc,kc]}],"inset-shadow-color":[{"inset-shadow":H()}],"ring-w":[{ring:ye()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:H()}],"ring-offset-w":[{"ring-offset":[le,Wr]}],"ring-offset-color":[{"ring-offset":H()}],"inset-ring-w":[{"inset-ring":ye()}],"inset-ring-color":[{"inset-ring":H()}],"text-shadow":[{"text-shadow":["none",f,yc,kc]}],"text-shadow-color":[{"text-shadow":H()}],opacity:[{opacity:[le,q,U]}],"mix-blend":[{"mix-blend":[...F(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":F()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[le]}],"mask-image-linear-from-pos":[{"mask-linear-from":V()}],"mask-image-linear-to-pos":[{"mask-linear-to":V()}],"mask-image-linear-from-color":[{"mask-linear-from":H()}],"mask-image-linear-to-color":[{"mask-linear-to":H()}],"mask-image-t-from-pos":[{"mask-t-from":V()}],"mask-image-t-to-pos":[{"mask-t-to":V()}],"mask-image-t-from-color":[{"mask-t-from":H()}],"mask-image-t-to-color":[{"mask-t-to":H()}],"mask-image-r-from-pos":[{"mask-r-from":V()}],"mask-image-r-to-pos":[{"mask-r-to":V()}],"mask-image-r-from-color":[{"mask-r-from":H()}],"mask-image-r-to-color":[{"mask-r-to":H()}],"mask-image-b-from-pos":[{"mask-b-from":V()}],"mask-image-b-to-pos":[{"mask-b-to":V()}],"mask-image-b-from-color":[{"mask-b-from":H()}],"mask-image-b-to-color":[{"mask-b-to":H()}],"mask-image-l-from-pos":[{"mask-l-from":V()}],"mask-image-l-to-pos":[{"mask-l-to":V()}],"mask-image-l-from-color":[{"mask-l-from":H()}],"mask-image-l-to-color":[{"mask-l-to":H()}],"mask-image-x-from-pos":[{"mask-x-from":V()}],"mask-image-x-to-pos":[{"mask-x-to":V()}],"mask-image-x-from-color":[{"mask-x-from":H()}],"mask-image-x-to-color":[{"mask-x-to":H()}],"mask-image-y-from-pos":[{"mask-y-from":V()}],"mask-image-y-to-pos":[{"mask-y-to":V()}],"mask-image-y-from-color":[{"mask-y-from":H()}],"mask-image-y-to-color":[{"mask-y-to":H()}],"mask-image-radial":[{"mask-radial":[q,U]}],"mask-image-radial-from-pos":[{"mask-radial-from":V()}],"mask-image-radial-to-pos":[{"mask-radial-to":V()}],"mask-image-radial-from-color":[{"mask-radial-from":H()}],"mask-image-radial-to-color":[{"mask-radial-to":H()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":b()}],"mask-image-conic-pos":[{"mask-conic":[le]}],"mask-image-conic-from-pos":[{"mask-conic-from":V()}],"mask-image-conic-to-pos":[{"mask-conic-to":V()}],"mask-image-conic-from-color":[{"mask-conic-from":H()}],"mask-image-conic-to-color":[{"mask-conic-to":H()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:_t()}],"mask-repeat":[{mask:pe()}],"mask-size":[{mask:j()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",q,U]}],filter:[{filter:["","none",q,U]}],blur:[{blur:ze()}],brightness:[{brightness:[le,q,U]}],contrast:[{contrast:[le,q,U]}],"drop-shadow":[{"drop-shadow":["","none",g,yc,kc]}],"drop-shadow-color":[{"drop-shadow":H()}],grayscale:[{grayscale:["",le,q,U]}],"hue-rotate":[{"hue-rotate":[le,q,U]}],invert:[{invert:["",le,q,U]}],saturate:[{saturate:[le,q,U]}],sepia:[{sepia:["",le,q,U]}],"backdrop-filter":[{"backdrop-filter":["","none",q,U]}],"backdrop-blur":[{"backdrop-blur":ze()}],"backdrop-brightness":[{"backdrop-brightness":[le,q,U]}],"backdrop-contrast":[{"backdrop-contrast":[le,q,U]}],"backdrop-grayscale":[{"backdrop-grayscale":["",le,q,U]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[le,q,U]}],"backdrop-invert":[{"backdrop-invert":["",le,q,U]}],"backdrop-opacity":[{"backdrop-opacity":[le,q,U]}],"backdrop-saturate":[{"backdrop-saturate":[le,q,U]}],"backdrop-sepia":[{"backdrop-sepia":["",le,q,U]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":w()}],"border-spacing-x":[{"border-spacing-x":w()}],"border-spacing-y":[{"border-spacing-y":w()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",q,U]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[le,"initial",q,U]}],ease:[{ease:["linear","initial",c,q,U]}],delay:[{delay:[le,q,U]}],animate:[{animate:["none",p,q,U]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[k,q,U]}],"perspective-origin":[{"perspective-origin":y()}],rotate:[{rotate:ft()}],"rotate-x":[{"rotate-x":ft()}],"rotate-y":[{"rotate-y":ft()}],"rotate-z":[{"rotate-z":ft()}],scale:[{scale:Ht()}],"scale-x":[{"scale-x":Ht()}],"scale-y":[{"scale-y":Ht()}],"scale-z":[{"scale-z":Ht()}],"scale-3d":["scale-3d"],skew:[{skew:mt()}],"skew-x":[{"skew-x":mt()}],"skew-y":[{"skew-y":mt()}],transform:[{transform:[q,U,"","none","gpu","cpu"]}],"transform-origin":[{origin:y()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Re()}],"translate-x":[{"translate-x":Re()}],"translate-y":[{"translate-y":Re()}],"translate-z":[{"translate-z":Re()}],"translate-none":["translate-none"],accent:[{accent:H()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:H()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",q,U]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":w()}],"scroll-mx":[{"scroll-mx":w()}],"scroll-my":[{"scroll-my":w()}],"scroll-ms":[{"scroll-ms":w()}],"scroll-me":[{"scroll-me":w()}],"scroll-mt":[{"scroll-mt":w()}],"scroll-mr":[{"scroll-mr":w()}],"scroll-mb":[{"scroll-mb":w()}],"scroll-ml":[{"scroll-ml":w()}],"scroll-p":[{"scroll-p":w()}],"scroll-px":[{"scroll-px":w()}],"scroll-py":[{"scroll-py":w()}],"scroll-ps":[{"scroll-ps":w()}],"scroll-pe":[{"scroll-pe":w()}],"scroll-pt":[{"scroll-pt":w()}],"scroll-pr":[{"scroll-pr":w()}],"scroll-pb":[{"scroll-pb":w()}],"scroll-pl":[{"scroll-pl":w()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",q,U]}],fill:[{fill:["none",...H()]}],"stroke-w":[{stroke:[le,_s,Wr,ap]}],stroke:[{stroke:["none",...H()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}};var mx=Qw(m1);function it(...e){return mx(Kb(e))}var px=M(ne(),1),p1=gc("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Z({className:e,variant:t,size:a,asChild:o=!1,...r}){return(0,px.jsx)(o?hc:"button",{"data-slot":"button",className:it(p1({variant:t,size:a,className:e})),...r})}var hx=M(ne(),1);function Ha({className:e,type:t,...a}){return(0,hx.jsx)("input",{type:t,"data-slot":"input",className:it("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",e),...a})}function Hs(e,t){return function(){return e.apply(t,arguments)}}var{toString:h1}=Object.prototype,{getPrototypeOf:fn}=Object,{iterator:Gs,toStringTag:yx}=Symbol,bc=(({hasOwnProperty:e})=>(t,a)=>e.call(t,a))(Object.prototype),Fs=(e,t)=>{let a=e,o=[];for(;a!=null&&a!==Object.prototype;){if(o.indexOf(a)!==-1)return!1;if(o.push(a),bc(a,t))return!0;a=fn(a)}return!1},g1=(e,t)=>e!=null&&Fs(e,t)?e[t]:void 0,lp=(e=>t=>{let a=h1.call(t);return e[a]||(e[a]=a.slice(8,-1).toLowerCase())})(Object.create(null)),Ea=e=>(e=e.toLowerCase(),t=>lp(t)===e),xc=e=>t=>typeof t===e,{isArray:Kr}=Array,Zr=xc("undefined");function mn(e){return e!==null&&!Zr(e)&&e.constructor!==null&&!Zr(e.constructor)&&ta(e.constructor.isBuffer)&&e.constructor.isBuffer(e)}var vx=Ea("ArrayBuffer");function k1(e){let t;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?t=ArrayBuffer.isView(e):t=e&&e.buffer&&vx(e.buffer),t}var y1=xc("string"),ta=xc("function"),bx=xc("number"),pn=e=>e!==null&&typeof e=="object",v1=e=>e===!0||e===!1,vc=e=>{if(!pn(e))return!1;let t=fn(e);return(t===null||t===Object.prototype||fn(t)===null)&&!Fs(e,yx)&&!Fs(e,Gs)},b1=e=>{if(!pn(e)||mn(e))return!1;try{return Object.keys(e).length===0&&Object.getPrototypeOf(e)===Object.prototype}catch{return!1}},x1=Ea("Date"),S1=Ea("File"),L1=e=>!!(e&&typeof e.uri<"u"),C1=e=>e&&typeof e.getParts<"u",I1=Ea("Blob"),w1=Ea("FileList"),R1=Ea("Set"),A1=e=>pn(e)&&ta(e.pipe);function T1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var gx=T1(),kx=typeof gx.FormData<"u"?gx.FormData:void 0,E1=e=>{if(!e)return!1;if(kx&&e instanceof kx)return!0;let t=fn(e);if(!t||t===Object.prototype||!ta(e.append))return!1;let a=lp(e);return a==="formdata"||a==="object"&&ta(e.toString)&&e.toString()==="[object FormData]"},D1=Ea("URLSearchParams"),[M1,O1,B1,P1]=["ReadableStream","Request","Response","Headers"].map(Ea),N1=e=>e.trim?e.trim():e.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Vs(e,t,{allOwnKeys:a=!1}={}){if(e===null||typeof e>"u")return;let o,r;if(typeof e!="object"&&(e=[e]),Kr(e))for(o=0,r=e.length;o<r;o++)t.call(null,e[o],o,e);else{if(mn(e))return;let l=a?Object.getOwnPropertyNames(e):Object.keys(e),n=l.length,s;for(o=0;o<n;o++)s=l[o],t.call(null,e[s],s,e)}}function xx(e,t){if(mn(e))return null;t=t.toLowerCase();let a=Object.keys(e),o=a.length,r;for(;o-- >0;)if(r=a[o],t===r.toLowerCase())return r;return null}var Yr=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,Sx=e=>!Zr(e)&&e!==Yr;function rp(...e){let{caseless:t,skipUndefined:a}=Sx(this)&&this||{},o={},r=(l,n)=>{if(n==="__proto__"||n==="constructor"||n==="prototype")return;let s=t&&typeof n=="string"&&xx(o,n)||n,u=bc(o,s)?o[s]:void 0;vc(u)&&vc(l)?o[s]=rp(u,l):vc(l)?o[s]=rp({},l):Kr(l)?o[s]=l.slice():(!a||!Zr(l))&&(o[s]=l)};for(let l=0,n=e.length;l<n;l++){let s=e[l];if(!s||mn(s)||(Vs(s,r),typeof s!="object"||Kr(s)))continue;let u=Object.getOwnPropertySymbols(s);for(let i=0;i<u.length;i++){let d=u[i];W1.call(s,d)&&r(s[d],d)}}return o}var U1=(e,t,a,{allOwnKeys:o}={})=>(Vs(t,(r,l)=>{a&&ta(r)?Object.defineProperty(e,l,{__proto__:null,value:Hs(r,a),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(e,l,{__proto__:null,value:r,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:o}),e),q1=e=>(e.charCodeAt(0)===65279&&(e=e.slice(1)),e),z1=(e,t,a,o)=>{e.prototype=Object.create(t.prototype,o),Object.defineProperty(e.prototype,"constructor",{__proto__:null,value:e,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(e,"super",{__proto__:null,value:t.prototype}),a&&Object.assign(e.prototype,a)},_1=(e,t,a,o)=>{let r,l,n,s={};if(t=t||{},e==null)return t;do{for(r=Object.getOwnPropertyNames(e),l=r.length;l-- >0;)n=r[l],(!o||o(n,e,t))&&!s[n]&&(t[n]=e[n],s[n]=!0);e=a!==!1&&fn(e)}while(e&&(!a||a(e,t))&&e!==Object.prototype);return t},H1=(e,t,a)=>{e=String(e),(a===void 0||a>e.length)&&(a=e.length),a-=t.length;let o=e.indexOf(t,a);return o!==-1&&o===a},F1=e=>{if(!e)return null;if(Kr(e))return e;let t=e.length;if(!bx(t))return null;let a=new Array(t);for(;t-- >0;)a[t]=e[t];return a},G1=(e=>t=>e&&t instanceof e)(typeof Uint8Array<"u"&&fn(Uint8Array)),V1=(e,t)=>{let o=(e&&e[Gs]).call(e),r;for(;(r=o.next())&&!r.done;){let l=r.value;t.call(e,l[0],l[1])}},j1=(e,t)=>{let a,o=[];for(;(a=e.exec(t))!==null;)o.push(a);return o},X1=Ea("HTMLFormElement"),Q1=e=>e.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(a,o,r){return o.toUpperCase()+r}),{propertyIsEnumerable:W1}=Object.prototype,Y1=Ea("RegExp"),Lx=(e,t)=>{let a=Object.getOwnPropertyDescriptors(e),o={};Vs(a,(r,l)=>{let n;(n=t(r,l,e))!==!1&&(o[l]=n||r)}),Object.defineProperties(e,o)},K1=e=>{Lx(e,(t,a)=>{if(ta(e)&&["arguments","caller","callee"].includes(a))return!1;let o=e[a];if(ta(o)){if(t.enumerable=!1,"writable"in t){t.writable=!1;return}t.set||(t.set=()=>{throw Error("Can not rewrite read-only method '"+a+"'")})}})},Z1=(e,t)=>{let a={},o=r=>{r.forEach(l=>{a[l]=!0})};return Kr(e)?o(e):o(String(e).split(t)),a},J1=()=>{},$1=(e,t)=>e!=null&&Number.isFinite(e=+e)?e:t;function eR(e){return!!(e&&ta(e.append)&&e[yx]==="FormData"&&e[Gs])}var tR=e=>{let t=new WeakSet,a=o=>{if(pn(o)){if(t.has(o))return;if(mn(o))return o;if(!("toJSON"in o)){t.add(o);let r;if(R1(o)){r=[];for(let l of o){let n=a(l);!Zr(n)&&r.push(n)}}else r=Kr(o)?[]:{},Vs(o,(l,n)=>{let s=a(l);!Zr(s)&&(r[n]=s)});return t.delete(o),r}}return o};return a(e)},aR=Ea("AsyncFunction"),oR=e=>e&&(pn(e)||ta(e))&&ta(e.then)&&ta(e.catch),Cx=((e,t)=>e?setImmediate:t?((a,o)=>(Yr.addEventListener("message",({source:r,data:l})=>{r===Yr&&l===a&&o.length&&o.shift()()},!1),r=>{o.push(r),Yr.postMessage(a,"*")}))(`axios@${Math.random()}`,[]):a=>setTimeout(a))(typeof setImmediate=="function",ta(Yr.postMessage)),rR=typeof queueMicrotask<"u"?queueMicrotask.bind(Yr):typeof process<"u"&&process.nextTick||Cx,Ix=e=>e!=null&&ta(e[Gs]),lR=e=>e!=null&&Fs(e,Gs)&&Ix(e),v={isArray:Kr,isArrayBuffer:vx,isBuffer:mn,isFormData:E1,isArrayBufferView:k1,isString:y1,isNumber:bx,isBoolean:v1,isObject:pn,isPlainObject:vc,isEmptyObject:b1,isReadableStream:M1,isRequest:O1,isResponse:B1,isHeaders:P1,isUndefined:Zr,isDate:x1,isFile:S1,isReactNativeBlob:L1,isReactNative:C1,isBlob:I1,isRegExp:Y1,isFunction:ta,isStream:A1,isURLSearchParams:D1,isTypedArray:G1,isFileList:w1,forEach:Vs,merge:rp,extend:U1,trim:N1,stripBOM:q1,inherits:z1,toFlatObject:_1,kindOf:lp,kindOfTest:Ea,endsWith:H1,toArray:F1,forEachEntry:V1,matchAll:j1,isHTMLForm:X1,hasOwnProperty:bc,hasOwnProp:bc,hasOwnInPrototypeChain:Fs,getSafeProp:g1,reduceDescriptors:Lx,freezeMethods:K1,toObjectSet:Z1,toCamelCase:Q1,noop:J1,toFiniteNumber:$1,findKey:xx,global:Yr,isContextDefined:Sx,isSpecCompliantForm:eR,toJSONObject:tR,isAsyncFn:aR,isThenable:oR,setImmediate:Cx,asap:rR,isIterable:Ix,isSafeIterable:lR};var nR=v.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),wx=e=>{let t={},a,o,r;return e&&e.split(`
`).forEach(function(n){r=n.indexOf(":"),a=n.substring(0,r).trim().toLowerCase(),o=n.substring(r+1).trim();let s=v.hasOwnProp(t,a);!a||s&&v.hasOwnProp(nR,a)||(a==="set-cookie"?s?t[a].push(o):t[a]=[o]:t[a]=s?t[a]+", "+o:o)}),t};function sR(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}var uR=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),iR=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function np(e,t){return v.isArray(e)?e.map(a=>np(a,t)):sR(String(e).replace(t,""))}var Rx=e=>np(e,uR),cR=e=>np(e,iR);function Sc(e){let t=Object.create(null);return v.forEach(e.toJSON(),(a,o)=>{t[o]=cR(a)}),t}var Ax=Symbol("internals");function js(e){return e&&String(e).trim().toLowerCase()}function Lc(e){return e===!1||e==null?e:v.isArray(e)?e.map(Lc):Rx(String(e))}function dR(e){let t=Object.create(null),a=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,o;for(;o=a.exec(e);)t[o[1]]=o[2];return t}var fR=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function sp(e){let t=0,a=e.length;for(;t<a;){let o=e.charCodeAt(t);if(o!==9&&o!==32)break;t+=1}for(;a>t;){let o=e.charCodeAt(a-1);if(o!==9&&o!==32)break;a-=1}return t===0&&a===e.length?e:e.slice(t,a)}function mR(e){let t=e.length-1;if(t<1||e.charCodeAt(0)!==34||e.charCodeAt(t)!==34)return e;let a="";for(let o=1;o<t;o++){let r=e.charCodeAt(o);if(r===34||r===92&&(o+=1,o>=t))return e;a+=e[o]}return a}function pR(e){let t=Object.create(null),a=String(e),o=0,r=!1,l=!1;function n(s){let u=sp(a.slice(o,s)),i=u.indexOf("=");if(i<1)return;let d=sp(u.slice(0,i));if(!fR.test(d))return;let m=d.toLowerCase();if(m==="__proto__"||m==="constructor"||m==="prototype")return;let f=sp(u.slice(i+1));t[m]=mR(f)}for(let s=0;s<a.length;s++){let u=a.charCodeAt(s);r?l?l=!1:u===92?l=!0:u===34&&(r=!1):u===34?r=!0:(u===44||u===59)&&(n(s),o=s+1)}return n(a.length),t}var hR=e=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(e.trim());function up(e,t,a,o,r){if(v.isFunction(o))return o.call(this,t,a);if(r&&(t=a),!!v.isString(t)){if(v.isString(o))return t.indexOf(o)!==-1;if(v.isRegExp(o))return o.test(t)}}function gR(e){return e.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(t,a,o)=>a.toUpperCase()+o)}function kR(e,t){let a=v.toCamelCase(" "+t);["get","set","has"].forEach(o=>{Object.defineProperty(e,o+a,{__proto__:null,value:function(r,l,n){return this[o].call(this,t,r,l,n)},configurable:!0})})}var hn=class{constructor(t){t&&this.set(t)}set(t,a,o){let r=this;function l(s,u,i){let d=js(u);if(!d)return;let m=v.findKey(r,d);(!m||r[m]===void 0||i===!0||i===void 0&&r[m]!==!1)&&(r[m||u]=Lc(s))}let n=(s,u)=>v.forEach(s,(i,d)=>l(i,d,u));if(v.isPlainObject(t)||t instanceof this.constructor)n(t,a);else if(v.isString(t)&&(t=t.trim())&&!hR(t))n(wx(t),a);else if(v.isObject(t)&&v.isSafeIterable(t)){let s=Object.create(null),u,i;for(let d of t){if(!v.isArray(d))throw new TypeError("Object iterator must return a key-value pair");i=d[0],v.hasOwnProp(s,i)?(u=s[i],s[i]=v.isArray(u)?[...u,d[1]]:[u,d[1]]):s[i]=d[1]}n(s,a)}else t!=null&&l(a,t,o);return this}get(t,a){if(t=js(t),t){let o=v.findKey(this,t);if(o){let r=this[o];if(!a)return r;if(a===!0)return dR(r);if(v.isFunction(a))return a.call(this,r,o);if(v.isRegExp(a))return a.exec(r);throw new TypeError("parser must be boolean|regexp|function")}}}has(t,a){if(t=js(t),t){let o=v.findKey(this,t);return!!(o&&this[o]!==void 0&&(!a||up(this,this[o],o,a)))}return!1}delete(t,a){let o=this,r=!1;function l(n){if(n=js(n),n){let s=v.findKey(o,n);s&&(!a||up(o,o[s],s,a))&&(delete o[s],r=!0)}}return v.isArray(t)?t.forEach(l):l(t),r}clear(t){let a=Object.keys(this),o=a.length,r=!1;for(;o--;){let l=a[o];(!t||up(this,this[l],l,t,!0))&&(delete this[l],r=!0)}return r}normalize(t){let a=this,o={};return v.forEach(this,(r,l)=>{let n=v.findKey(o,l);if(n){a[n]=Lc(r),delete a[l];return}let s=t?gR(l):String(l).trim();s!==l&&delete a[l],a[s]=Lc(r),o[s]=!0}),this}concat(...t){return this.constructor.concat(this,...t)}toJSON(t){let a=Object.create(null);return v.forEach(this,(o,r)=>{o!=null&&o!==!1&&(a[r]=t&&v.isArray(o)?o.join(", "):o)}),a}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([t,a])=>t+": "+a).join(`
`)}getSetCookie(){let t=this.get("set-cookie");return v.isArray(t)?t:t==null||t===!1?[]:[t]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(t){return t instanceof this?t:new this(t)}static parseParameters(t){return pR(t)}static concat(t,...a){let o=new this(t);return a.forEach(r=>o.set(r)),o}static accessor(t){let o=(this[Ax]=this[Ax]={accessors:{}}).accessors,r=this.prototype;function l(n){let s=js(n);o[s]||(kR(r,n),o[s]=!0)}return v.isArray(t)?t.forEach(l):l(t),this}};hn.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);v.reduceDescriptors(hn.prototype,({value:e},t)=>{let a=t[0].toUpperCase()+t.slice(1);return{get:()=>e,set(o){this[a]=o}}});v.freezeMethods(hn);var Ze=hn;var Xs="[REDACTED ****]";function yR(e){if(v.hasOwnProp(e,"toJSON"))return!0;let t=Object.getPrototypeOf(e);for(;t&&t!==Object.prototype;){if(v.hasOwnProp(t,"toJSON"))return!0;t=Object.getPrototypeOf(t)}return!1}function vR(e,t){let a=new Set(t.map(l=>String(l).toLowerCase())),o=[],r=l=>{if(l===null||typeof l!="object"||v.isBuffer(l))return l;if(o.indexOf(l)!==-1)return;l instanceof Ze&&(l=l.toJSON()),o.push(l);let n;if(v.isArray(l))n=[],l.forEach((s,u)=>{let i=r(s);v.isUndefined(i)||(n[u]=i)});else{if(!v.isPlainObject(l)&&yR(l))return o.pop(),l;n=Object.create(null);for(let[s,u]of Object.entries(l)){let i=a.has(s.toLowerCase())?Xs:r(u);v.isUndefined(i)||(n[s]=i)}}return o.pop(),n};return r(e)}function Tx(e){try{return String(e)}catch{return""}}function bR(e){return e.errors.map(a=>{try{return a&&a.message?Tx(a.message):Tx(a)}catch{return""}}).filter(Boolean).join("; ")||e.name||"AggregateError"}var Mt=class e extends Error{static from(t,a,o,r,l,n){let s=t.message;!s&&v.isArray(t.errors)&&t.errors.length&&(s=bR(t));let u=new e(s,a||t.code,o,r,l);return Object.defineProperty(u,"cause",{__proto__:null,value:t,writable:!0,enumerable:!1,configurable:!0}),u.name=t.name,t.status!=null&&u.status==null&&(u.status=t.status),n&&Object.assign(u,n),u}constructor(t,a,o,r,l){super(t),Object.defineProperty(this,"message",{__proto__:null,value:t,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,a&&(this.code=a),o&&(this.config=o),r&&(this.request=r),l&&(this.response=l,this.status=l.status)}toJSON(){let t=this.config,a=t&&v.hasOwnProp(t,"redact")?t.redact:void 0,o=v.isArray(a)&&a.length>0?vR(t,a):v.toJSONObject(t);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:o,code:this.code,status:this.status}}};Mt.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";Mt.ERR_BAD_OPTION="ERR_BAD_OPTION";Mt.ECONNABORTED="ECONNABORTED";Mt.ETIMEDOUT="ETIMEDOUT";Mt.ECONNREFUSED="ECONNREFUSED";Mt.ERR_NETWORK="ERR_NETWORK";Mt.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";Mt.ERR_DEPRECATED="ERR_DEPRECATED";Mt.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";Mt.ERR_BAD_REQUEST="ERR_BAD_REQUEST";Mt.ERR_CANCELED="ERR_CANCELED";Mt.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";Mt.ERR_INVALID_URL="ERR_INVALID_URL";Mt.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var P=Mt;var ir=null;var dp=100;function cp(e){return v.isPlainObject(e)||v.isArray(e)}function Ex(e){return v.endsWith(e,"[]")?e.slice(0,-2):e}function ip(e,t,a){return e?e.concat(t).map(function(r,l){return r=Ex(r),!a&&l?"["+r+"]":r}).join(a?".":""):t}function xR(e){return v.isArray(e)&&!e.some(cp)}var SR=v.toFlatObject(v,{},null,function(t){return/^is[A-Z]/.test(t)});function LR(e,t,a){if(!v.isObject(e))throw new TypeError("target must be an object");t=t||new(ir||FormData),a=v.toFlatObject(a,{metaTokens:!0,dots:!1,indexes:!1},!1,function(p,h){return!v.isUndefined(h[p])});let o=a.metaTokens,r=a.visitor||L,l=a.dots,n=a.indexes,s=a.Blob||typeof Blob<"u"&&Blob,u=a.maxDepth===void 0?dp:a.maxDepth,i=s&&v.isSpecCompliantForm(t),d=[];if(!v.isFunction(r))throw new TypeError("visitor must be a function");function m(c){if(c===null)return"";if(v.isDate(c))return c.toISOString();if(v.isBoolean(c))return c.toString();if(!i&&v.isBlob(c))throw new P("Blob is not supported. Use a Buffer instead.");if(v.isArrayBuffer(c)||v.isTypedArray(c)){if(i&&typeof s=="function")return new s([c]);if(ir&&ir.isBufferAvailable())return ir.from(c);throw new P("Blob is not supported. Use a Buffer instead.",P.ERR_NOT_SUPPORT)}return c}function f(c){if(c>u)throw new P("Object is too deeply nested ("+c+" levels). Max depth: "+u,P.ERR_FORM_DATA_DEPTH_EXCEEDED)}function g(c,p){if(u===1/0)return JSON.stringify(c);let h=[];return JSON.stringify(c,function(y,R){if(!v.isObject(R))return R;for(;h.length&&h[h.length-1]!==this;)h.pop();return h.push(R),f(p+h.length-1),R})}function L(c,p,h){let b=c;if(v.isReactNative(t)&&v.isReactNativeBlob(c))return t.append(ip(h,p,l),m(c)),!1;if(c&&!h&&typeof c=="object"){if(v.endsWith(p,"{}"))p=o?p:p.slice(0,-2),c=g(c,1);else if(v.isArray(c)&&xR(c)||(v.isFileList(c)||v.endsWith(p,"[]"))&&(b=v.toArray(c)))return p=Ex(p),b.forEach(function(R,I){!(v.isUndefined(R)||R===null)&&t.append(n===!0?ip([p],I,l):n===null?p:p+"[]",m(R))}),!1}return cp(c)?!0:(t.append(ip(h,p,l),m(c)),!1)}let k=Object.assign(SR,{defaultVisitor:L,convertValue:m,isVisitable:cp});function S(c,p,h=0){if(!v.isUndefined(c)){if(f(h),d.indexOf(c)!==-1)throw new Error("Circular reference detected in "+p.join("."));d.push(c),v.forEach(c,function(y,R){(!(v.isUndefined(y)||y===null)&&r.call(t,y,v.isString(R)?R.trim():R,p,k))===!0&&S(y,p?p.concat(R):[R],h+1)}),d.pop()}}if(!v.isObject(e))throw new TypeError("data must be an object");return S(e),t}var cr=LR;function Dx(e){let t={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(e).replace(/[!'()~]|%20/g,function(o){return t[o]})}function Mx(e,t){this._pairs=[],e&&cr(e,this,t)}var Ox=Mx.prototype;Ox.append=function(t,a){this._pairs.push([t,a])};Ox.toString=function(t){let a=t?o=>t.call(this,o,Dx):Dx;return this._pairs.map(function(r){return a(r[0])+"="+a(r[1])},"").join("&")};var Cc=Mx;function CR(e){return encodeURIComponent(e).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function Qs(e,t,a){if(!t)return e;e=e||"";let o=v.isFunction(a)?{serialize:a}:a,r=v.getSafeProp(o,"encode")||CR,l=v.getSafeProp(o,"serialize"),n;if(l?n=l(t,o):n=v.isURLSearchParams(t)?t.toString():new Cc(t,o).toString(r),n){let s=e.indexOf("#");s!==-1&&(e=e.slice(0,s)),e+=(e.indexOf("?")===-1?"?":"&")+n}return e}var fp=class{constructor(){this.handlers=[]}use(t,a,o){return this.handlers.push({fulfilled:t,rejected:a,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(t){this.handlers[t]&&(this.handlers[t]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(t){v.forEach(this.handlers,function(o){o!==null&&t(o)})}},mp=fp;var gn={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0};var Bx=typeof URLSearchParams<"u"?URLSearchParams:Cc;var Px=typeof FormData<"u"?FormData:null;var Nx=typeof Blob<"u"?Blob:null;var Ux={isBrowser:!0,classes:{URLSearchParams:Bx,FormData:Px,Blob:Nx},protocols:["http","https","file","blob","url","data"]};var gp={};IL(gp,{hasBrowserEnv:()=>hp,hasStandardBrowserEnv:()=>IR,hasStandardBrowserWebWorkerEnv:()=>wR,navigator:()=>pp,origin:()=>RR});var hp=typeof window<"u"&&typeof document<"u",pp=typeof navigator=="object"&&navigator||void 0,IR=hp&&(!pp||["ReactNative","NativeScript","NS"].indexOf(pp.product)<0),wR=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",RR=hp&&window.location.href||"http://localhost";var Ge={...gp,...Ux};function kp(e,t){return cr(e,new Ge.classes.URLSearchParams,{visitor:function(a,o,r,l){return Ge.isNode&&v.isBuffer(a)?(this.append(o,a.toString("base64")),!1):l.defaultVisitor.apply(this,arguments)},...t})}var qx=dp;function zx(e){if(e>qx)throw new P("FormData field is too deeply nested ("+e+" levels). Max depth: "+qx,P.ERR_FORM_DATA_DEPTH_EXCEEDED)}function AR(e){let t=[],a=/[^.[\]]+|\[([^.[\]]*)]/g,o;for(;(o=a.exec(e))!==null;)zx(t.length),t.push(o[0]==="[]"?"":o[1]||o[0]);return t}function TR(e){let t={},a=Object.keys(e),o,r=a.length,l;for(o=0;o<r;o++)l=a[o],t[l]=e[l];return t}function ER(e){function t(a,o,r,l){zx(l);let n=a[l++];if(n==="__proto__")return!0;let s=Number.isFinite(+n),u=l>=a.length;return n=!n&&v.isArray(r)?r.length:n,u?(v.hasOwnProp(r,n)?r[n]=v.isArray(r[n])?r[n].concat(o):[r[n],o]:r[n]=o,!s):((!v.hasOwnProp(r,n)||!v.isObject(r[n]))&&(r[n]=[]),t(a,o,r[n],l)&&v.isArray(r[n])&&(r[n]=TR(r[n])),!s)}if(v.isFormData(e)&&v.isFunction(e.entries)){let a={};return v.forEachEntry(e,(o,r)=>{t(AR(o),r,a,0)}),a}return null}var Ic=ER;var kn=(e,t)=>e!=null&&v.hasOwnProp(e,t)?e[t]:void 0;function DR(e,t,a){if(v.isString(e))try{return(t||JSON.parse)(e),v.trim(e)}catch(o){if(o.name!=="SyntaxError")throw o}return(a||JSON.stringify)(e)}var yp={transitional:gn,adapter:["xhr","http","fetch"],transformRequest:[function(t,a){let o=a.getContentType()||"",r=o.indexOf("application/json")>-1,l=v.isObject(t);if(l&&v.isHTMLForm(t)&&(t=new FormData(t)),v.isFormData(t))return r?JSON.stringify(Ic(t)):t;if(v.isArrayBuffer(t)||v.isBuffer(t)||v.isStream(t)||v.isFile(t)||v.isBlob(t)||v.isReadableStream(t))return t;if(v.isArrayBufferView(t))return t.buffer;if(v.isURLSearchParams(t))return a.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),t.toString();let s;if(l){let u=kn(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return kp(t,u).toString();if((s=v.isFileList(t))||o.indexOf("multipart/form-data")>-1){let i=kn(this,"env"),d=i&&i.FormData;return cr(s?{"files[]":t}:t,d&&new d,u)}}return l||r?(a.setContentType("application/json",!1),DR(t)):t}],transformResponse:[function(t){let a=kn(this,"transitional")||yp.transitional,o=a&&a.forcedJSONParsing,r=kn(this,"responseType"),l=r==="json";if(v.isResponse(t)||v.isReadableStream(t))return t;if(t&&v.isString(t)&&(o&&!r||l)){let s=!(a&&a.silentJSONParsing)&&l;try{return JSON.parse(t,kn(this,"parseReviver"))}catch(u){if(s)throw u.name==="SyntaxError"?P.from(u,P.ERR_BAD_RESPONSE,this,null,kn(this,"response")):u}}return t}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:Ge.classes.FormData,Blob:Ge.classes.Blob},validateStatus:function(t){return t>=200&&t<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};v.forEach(["delete","get","head","post","put","patch","query"],e=>{yp.headers[e]={}});var yn=yp;function Ws(e,t){let a=this||yn,o=t||a,r=Ze.from(o.headers),l=o.data;return v.forEach(e,function(s){l=s.call(a,l,r.normalize(),t?t.status:void 0)}),r.normalize(),l}function Ys(e){return!!(e&&e.__CANCEL__)}var vp=class extends P{constructor(t,a,o){super(t??"canceled",P.ERR_CANCELED,a,o),this.name="CanceledError",this.__CANCEL__=!0}},eo=vp;function Ks(e,t,a){let o=a.config.validateStatus;!a.status||!o||o(a.status)?e(a):t(new P("Request failed with status code "+a.status,a.status>=400&&a.status<500?P.ERR_BAD_REQUEST:P.ERR_BAD_RESPONSE,a.config,a.request,a))}function bp(e){let t=/^([-+\w]{1,25}):(?:\/\/)?/.exec(e);return t&&t[1]||""}function MR(e,t){e=e||10;let a=new Array(e),o=new Array(e),r=0,l=0,n;return t=t!==void 0?t:1e3,function(u){let i=Date.now(),d=o[l];n||(n=i),a[r]=u,o[r]=i;let m=l,f=0;for(;m!==r;)f+=a[m++],m=m%e;if(r=(r+1)%e,r===l&&(l=(l+1)%e),i-n<t)return;let g=d&&i-d;return g?Math.round(f*1e3/g):void 0}}var _x=MR;function OR(e,t){let a=0,o=1e3/t,r,l,n=(i,d=Date.now())=>{a=d,r=null,l&&(clearTimeout(l),l=null),e(...i)};return[(...i)=>{let d=Date.now(),m=d-a;m>=o?n(i,d):(r=i,l||(l=setTimeout(()=>{l=null,n(r)},o-m)))},()=>r&&n(r)]}var Hx=OR;var vn=(e,t,a=3)=>{let o=0,r=_x(50,250);return Hx(l=>{if(!l||typeof l.loaded!="number")return;let n=l.loaded,s=l.lengthComputable?l.total:void 0,u=Math.max(0,s!=null?Math.min(n,s):n),i=Math.max(0,u-o),d=r(i);o=Math.max(o,u);let m={loaded:u,total:s,progress:s?u/s:void 0,bytes:i,rate:d||void 0,estimated:d&&s?(s-u)/d:void 0,event:l,lengthComputable:s!=null,[t?"download":"upload"]:!0};e(m)},a)},xp=(e,t)=>{let a=e!=null;return[o=>t[0]({lengthComputable:a,total:e,loaded:o}),t[1]]},Sp=(e,t=v.asap)=>(...a)=>t(()=>e(...a));var Fx=Ge.hasStandardBrowserEnv?((e,t)=>a=>(a=new URL(a,Ge.origin),e.protocol===a.protocol&&e.host===a.host&&(t||e.port===a.port)))(new URL(Ge.origin),Ge.navigator&&/(msie|trident)/i.test(Ge.navigator.userAgent)):()=>!0;var Gx=Ge.hasStandardBrowserEnv?{write(e,t,a,o,r,l,n){if(typeof document>"u")return;let s=[`${e}=${encodeURIComponent(t)}`];v.isNumber(a)&&s.push(`expires=${new Date(a).toUTCString()}`),v.isString(o)&&s.push(`path=${o}`),v.isString(r)&&s.push(`domain=${r}`),l===!0&&s.push("secure"),v.isString(n)&&s.push(`SameSite=${n}`),document.cookie=s.join("; ")},read(e){if(typeof document>"u")return null;let t=document.cookie.split(";");for(let a=0;a<t.length;a++){let o=t[a].replace(/^\s+/,""),r=o.indexOf("=");if(r!==-1&&o.slice(0,r)===e)try{return decodeURIComponent(o.slice(r+1))}catch{return o.slice(r+1)}}return null},remove(e){this.write(e,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function Lp(e){return typeof e!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(e)}function Cp(e,t){if(!t)return e;let a=e.length;for(;a>0&&e.charCodeAt(a-1)===47;)a--;return e.slice(0,a)+"/"+t.replace(/^\/+/,"")}var BR=/^https?:(?!\/\/)/i,PR=/[\t\n\r]/g;function NR(e){let t=0;for(;t<e.length&&e.charCodeAt(t)<=32;)t++;return e.slice(t)}function UR(e){return NR(e).replace(PR,"")}function qR(e){return e&&e.replace(/(^|&)([^=&]*=)?[^&]+/g,(t,a,o="")=>`${a}${o}${Xs}`)}function zR(e){let t=e.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Xs}@`),a=t.indexOf("#"),r=(a===-1?t:t.slice(0,a)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Xs}`);return a===-1?r:`${r}#${qR(t.slice(a+1))}`}function Vx(e,t){if(typeof e=="string"){let a=UR(e);if(BR.test(a))throw new P(`Invalid URL ${JSON.stringify(zR(a))}: missing "//" after protocol`,P.ERR_INVALID_URL,t)}}function Zs(e,t,a,o){Vx(t,o);let r=!Lp(t);return e&&(r||a===!1)?(Vx(e,o),Cp(e,t)):t}var jx=e=>e instanceof Ze?{...e}:e,_R=e=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(e).concat(Object.getOwnPropertySymbols(e).filter(t=>Object.getOwnPropertyDescriptor(e,t).enumerable)):Object.keys(e);function Fa(e,t){e=e||{},t=t||{};let a=Object.create(null);Object.defineProperty(a,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function o(d,m,f,g){return v.isPlainObject(d)&&v.isPlainObject(m)?v.merge.call({caseless:g},d,m):v.isPlainObject(m)?v.merge({},m):v.isArray(m)?m.slice():m}function r(d,m,f,g){if(v.isUndefined(m)){if(!v.isUndefined(d))return o(void 0,d,f,g)}else return o(d,m,f,g)}function l(d,m){if(!v.isUndefined(m))return o(void 0,m)}function n(d,m){if(v.isUndefined(m)){if(!v.isUndefined(d))return o(void 0,d)}else return o(void 0,m)}function s(d){let m=v.hasOwnProp(t,"transitional")?t.transitional:void 0;if(!v.isUndefined(m))if(v.isPlainObject(m)){if(v.hasOwnProp(m,d))return m[d]}else return;let f=v.hasOwnProp(e,"transitional")?e.transitional:void 0;if(v.isPlainObject(f)&&v.hasOwnProp(f,d))return f[d]}function u(d,m,f){if(v.hasOwnProp(t,f))return o(d,m);if(v.hasOwnProp(e,f))return o(void 0,d)}let i={url:l,method:l,data:l,baseURL:n,transformRequest:n,transformResponse:n,paramsSerializer:n,timeout:n,timeoutMessage:n,withCredentials:n,withXSRFToken:n,adapter:n,responseType:n,xsrfCookieName:n,xsrfHeaderName:n,onUploadProgress:n,onDownloadProgress:n,decompress:n,maxContentLength:n,maxBodyLength:n,beforeRedirect:n,transport:n,httpAgent:n,httpsAgent:n,cancelToken:n,socketPath:n,allowedSocketPaths:n,responseEncoding:n,validateStatus:u,headers:(d,m,f)=>r(jx(d),jx(m),f,!0)};return v.forEach(_R({...e,...t}),function(m){if(m==="__proto__"||m==="constructor"||m==="prototype")return;let f=v.hasOwnProp(i,m)?i[m]:r,g=v.hasOwnProp(e,m)?e[m]:void 0,L=v.hasOwnProp(t,m)?t[m]:void 0,k=f(g,L,m);v.isUndefined(k)&&f!==u||(a[m]=k)}),v.hasOwnProp(t,"validateStatus")&&v.isUndefined(t.validateStatus)&&s("validateStatusUndefinedResolves")===!1&&(v.hasOwnProp(e,"validateStatus")?a.validateStatus=o(void 0,e.validateStatus):delete a.validateStatus),a}var HR=["content-type","content-length"];function Ip(e,t,a){if(a!=="content-only"){e.set(t);return}Object.entries(t||{}).forEach(([o,r])=>{HR.includes(o.toLowerCase())&&e.set(o,r)})}var FR=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16)));function GR(e){let t=Fa({},e),a=f=>v.hasOwnProp(t,f)?t[f]:void 0,o=a("data"),r=a("withXSRFToken"),l=a("xsrfHeaderName"),n=a("xsrfCookieName"),s=a("headers"),u=a("auth"),i=a("baseURL"),d=a("allowAbsoluteUrls"),m=a("url");if(t.headers=s=Ze.from(s),t.url=Qs(Zs(i,m,d,t),a("params"),a("paramsSerializer")),u){let f=v.getSafeProp(u,"username")||"",g=v.getSafeProp(u,"password")||"";try{s.set("Authorization","Basic "+btoa(f+":"+(g?FR(g):"")))}catch(L){throw P.from(L,P.ERR_BAD_OPTION_VALUE,e)}}if(v.isFormData(o)&&(Ge.hasStandardBrowserEnv||Ge.hasStandardBrowserWebWorkerEnv||v.isReactNative(o)?s.setContentType(void 0):v.isFunction(o.getHeaders)&&Ip(s,o.getHeaders(),a("formDataHeaderPolicy"))),Ge.hasStandardBrowserEnv&&(v.isFunction(r)&&(r=r(t)),r===!0||r==null&&Fx(t.url))){let g=l&&n&&Gx.read(n);g&&s.set(l,g)}return t}var wc=GR;var VR=typeof XMLHttpRequest<"u",Xx=VR&&function(e){return new Promise(function(a,o){let r=wc(e),l=r.data,n=Ze.from(r.headers).normalize(),{responseType:s,onUploadProgress:u,onDownloadProgress:i}=r,d,m,f,g,L;function k(){g&&g(),L&&L(),r.cancelToken&&r.cancelToken.unsubscribe(d),r.signal&&r.signal.removeEventListener("abort",d)}let S=new XMLHttpRequest;S.open(r.method.toUpperCase(),r.url,!0),S.timeout=r.timeout;function c(){if(!S)return;let h=Ze.from("getAllResponseHeaders"in S&&S.getAllResponseHeaders()),y={data:!s||s==="text"||s==="json"?S.responseText:S.response,status:S.status,statusText:S.statusText,headers:h,config:e,request:S};Ks(function(I){a(I),k()},function(I){o(I),k()},y),S=null}"onloadend"in S?S.onloadend=c:S.onreadystatechange=function(){!S||S.readyState!==4||S.status===0&&!(S.responseURL&&S.responseURL.startsWith("file:"))||setTimeout(c)},S.onabort=function(){S&&(o(new P("Request aborted",P.ECONNABORTED,e,S)),k(),S=null)},S.onerror=function(b){let y=b&&b.message?b.message:"Network Error",R=new P(y,P.ERR_NETWORK,e,S);R.event=b||null,o(R),k(),S=null},S.ontimeout=function(){let b=r.timeout?"timeout of "+r.timeout+"ms exceeded":"timeout exceeded",y=r.transitional||gn;r.timeoutErrorMessage&&(b=r.timeoutErrorMessage),o(new P(b,y.clarifyTimeoutError?P.ETIMEDOUT:P.ECONNABORTED,e,S)),k(),S=null},l===void 0&&n.setContentType(null),"setRequestHeader"in S&&v.forEach(Sc(n),function(b,y){S.setRequestHeader(y,b)}),v.isUndefined(r.withCredentials)||(S.withCredentials=!!r.withCredentials),s&&s!=="json"&&(S.responseType=r.responseType),i&&([f,L]=vn(i,!0),S.addEventListener("progress",f)),u&&S.upload&&([m,g]=vn(u),S.upload.addEventListener("progress",m),S.upload.addEventListener("loadend",g)),(r.cancelToken||r.signal)&&(d=h=>{S&&(o(!h||h.type?new eo(null,e,S):h),S.abort(),k(),S=null)},r.cancelToken&&r.cancelToken.subscribe(d),r.signal&&(r.signal.aborted?d():r.signal.addEventListener("abort",d)));let p=bp(r.url);if(p&&!Ge.protocols.includes(p)){o(new P("Unsupported protocol "+p+":",P.ERR_BAD_REQUEST,e)),k();return}S.send(l||null)})};var jR=(e,t)=>{if(e=e?e.filter(Boolean):[],!t&&!e.length)return;let a=new AbortController,o=!1,r=function(u){if(!o){o=!0,n();let i=u instanceof Error?u:this.reason;a.abort(i instanceof P?i:new eo(i instanceof Error?i.message:i))}},l=t&&setTimeout(()=>{l=null,r(new P(`timeout of ${t}ms exceeded`,P.ETIMEDOUT))},t),n=()=>{e&&(l&&clearTimeout(l),l=null,e.forEach(u=>{u.unsubscribe?u.unsubscribe(r):u.removeEventListener("abort",r)}),e=null)};e.forEach(u=>{if(!o){if(u.aborted){r.call(u);return}u.addEventListener("abort",r,{once:!0})}});let{signal:s}=a;return s.unsubscribe=()=>v.asap(n),s},Qx=jR;var XR=function*(e,t){let a=e.byteLength;if(!t||a<t){yield e;return}let o=0,r;for(;o<a;)r=o+t,yield e.slice(o,r),o=r},QR=async function*(e,t){for await(let a of WR(e))yield*XR(a,t)},WR=async function*(e){if(e[Symbol.asyncIterator]){yield*e;return}let t=e.getReader();try{for(;;){let{done:a,value:o}=await t.read();if(a)break;yield o}}finally{await t.cancel()}},wp=(e,t,a,o)=>{let r=QR(e,t),l=0,n,s=u=>{n||(n=!0,o&&o(u))};return new ReadableStream({async pull(u){try{let{done:i,value:d}=await r.next();if(i){s(),u.close();return}let m=d.byteLength;if(a){let f=l+=m;a(f)}u.enqueue(new Uint8Array(d))}catch(i){throw s(i),i}},cancel(u){return s(u),r.return()}},{highWaterMark:2})};var Wx=e=>e>=48&&e<=57||e>=65&&e<=70||e>=97&&e<=102,Kx=(e,t,a)=>t+2<a&&Wx(e.charCodeAt(t+1))&&Wx(e.charCodeAt(t+2)),Yx=e=>e<=57?e-48:(e&223)-55,YR=e=>e>=65&&e<=90||e>=97&&e<=122||e>=48&&e<=57||e===43||e===47||e===45||e===95,KR=e=>e===9||e===10||e===12||e===13||e===32,ZR=e=>{let t=Math.floor(e/4),a=e%4;return t*3+(a===2?1:a===3?2:0)},JR=e=>{let t=e.length,a=0;return t>0&&e.charCodeAt(t-1)===61&&(a++,t>1&&e.charCodeAt(t-2)===61&&a++),Math.floor((t-a)*3/4)},$R=e=>{let t=e.length,a=0,o=0,r=!1;for(let l=0;l<t;l++){let n=e.charCodeAt(l);if(n===37&&Kx(e,l,t)&&(n=Yx(e.charCodeAt(l+1))*16+Yx(e.charCodeAt(l+2)),l+=2),!KR(n)){if(n===61){o++;continue}if(!YR(n)||o>0){r=!0;continue}a++}}return r||o>2||o>0&&(a+o)%4!==0||a%4===1?JR(e):ZR(a)},eA=(e,t)=>{if(!e||typeof e!="string"||!e.startsWith("data:"))return 0;let a=e.indexOf(",");if(a<0)return 0;let o=e.slice(5,a),r=e.slice(a+1);if(/;base64/i.test(o))return t(r);let n=0;for(let s=0,u=r.length;s<u;s++){let i=r.charCodeAt(s);if(i===37&&Kx(r,s,u))n+=1,s+=2;else if(i<128)n+=1;else if(i<2048)n+=2;else if(i>=55296&&i<=56319&&s+1<u){let d=r.charCodeAt(s+1);d>=56320&&d<=57343?(n+=4,s++):n+=3}else n+=3}return n};function Rp(e){let t=typeof e=="string"?e.indexOf("#"):-1;return eA(t===-1?e:e.slice(0,t),$R)}var bn="1.19.0";var Zx=64*1024,{isFunction:Rc}=v,tA=e=>encodeURIComponent(e).replace(/%([0-9A-F]{2})/gi,(t,a)=>String.fromCharCode(parseInt(a,16))),Jx=e=>{if(!v.isString(e))return e;try{return decodeURIComponent(e)}catch{return e}},$x=(e,...t)=>{try{return!!e(...t)}catch{return!1}},aA=e=>{let t=e.indexOf("://"),a=e;return t!==-1&&(a=a.slice(t+3)),a.includes("@")||a.includes(":")},oA=e=>{let t=v.global!==void 0&&v.global!==null?v.global:globalThis,{ReadableStream:a,TextEncoder:o}=t;e=v.merge.call({skipUndefined:!0},{Request:t.Request,Response:t.Response},e);let{fetch:r,Request:l,Response:n}=e,s=r?Rc(r):typeof fetch=="function",u=Rc(l),i=Rc(n);if(!s)return!1;let d=s&&Rc(a),m=s&&(typeof o=="function"?(c=>p=>c.encode(p))(new o):async c=>new Uint8Array(await new l(c).arrayBuffer())),f=u&&d&&$x(()=>{let c=!1,p=new l(Ge.origin,{body:new a,method:"POST",get duplex(){return c=!0,"half"}}),h=p.headers.has("Content-Type");return p.body!=null&&p.body.cancel(),c&&!h}),g=i&&d&&$x(()=>v.isReadableStream(new n("").body)),L={stream:g&&(c=>c.body)};s&&["text","arrayBuffer","blob","formData","stream"].forEach(c=>{!L[c]&&(L[c]=(p,h)=>{let b=p&&p[c];if(b)return b.call(p);throw new P(`Response type '${c}' is not supported`,P.ERR_NOT_SUPPORT,h)})});let k=async c=>{if(c==null)return 0;if(v.isBlob(c))return c.size;if(v.isSpecCompliantForm(c))return(await new l(Ge.origin,{method:"POST",body:c}).arrayBuffer()).byteLength;if(v.isArrayBufferView(c)||v.isArrayBuffer(c))return c.byteLength;if(v.isURLSearchParams(c)&&(c=c+""),v.isString(c))return(await m(c)).byteLength},S=async(c,p)=>{let h=v.toFiniteNumber(c.getContentLength());return h??k(p)};return async c=>{let{url:p,method:h,data:b,signal:y,cancelToken:R,timeout:I,onDownloadProgress:w,onUploadProgress:B,responseType:O,headers:_,withCredentials:ee="same-origin",fetchOptions:z,maxContentLength:$,maxBodyLength:J}=wc(c),X=v.isNumber($)&&$>-1,qe=v.isNumber(J)&&J>-1,H=F=>v.hasOwnProp(c,F)?c[F]:void 0,_t=r||fetch;O=O?(O+"").toLowerCase():"text";let pe=Qx([y,R&&R.toAbortSignal()],I),j=null,Ve=pe&&pe.unsubscribe&&(()=>{pe.unsubscribe()}),Y,ye=null,he=()=>new P("Request body larger than maxBodyLength limit",P.ERR_BAD_REQUEST,c,j);try{let F,V=H("auth");if(V){let G=v.getSafeProp(V,"username")||"",xt=v.getSafeProp(V,"password")||"";F={username:G,password:xt}}if(aA(p)){let G=new URL(p,Ge.origin);if(!F&&(G.username||G.password)){let xt=Jx(G.username),Te=Jx(G.password);F={username:xt,password:Te}}(G.username||G.password)&&(G.username="",G.password="",p=G.href)}if(F&&(_.delete("authorization"),_.set("Authorization","Basic "+btoa(tA((F.username||"")+":"+(F.password||""))))),X&&typeof p=="string"&&p.startsWith("data:")&&Rp(p)>$)throw new P("maxContentLength size of "+$+" exceeded",P.ERR_BAD_RESPONSE,c,j);if(qe&&h!=="get"&&h!=="head"){let G=await k(b);if(typeof G=="number"&&isFinite(G)&&(Y=G,G>J))throw he()}let ze=qe&&(v.isReadableStream(b)||v.isStream(b)),ft=(G,xt,Te)=>wp(G,Zx,Xe=>{if(qe&&Xe>J)throw ye=he();xt&&xt(Xe)},Te);if(f&&h!=="get"&&h!=="head"&&(B||ze)){if(Y=Y??await S(_,b),Y!==0||ze){let G=new l(p,{method:"POST",body:b,duplex:"half"}),xt;if(v.isFormData(b)&&(xt=G.headers.get("content-type"))&&_.setContentType(xt),G.body){let[Te,Xe]=B&&xp(Y,vn(Sp(B)))||[];b=ft(G.body,Te,Xe)}}}else if(ze&&!u&&d&&h!=="get"&&h!=="head")b=ft(b);else if(ze&&u&&!f&&h!=="get"&&h!=="head")throw new P("Stream request bodies are not supported by the current fetch implementation",P.ERR_NOT_SUPPORT,c,j);v.isString(ee)||(ee=ee?"include":"omit");let Ht=u&&"credentials"in l.prototype;if(v.isFormData(b)){let G=_.getContentType();G&&/^multipart\/form-data/i.test(G)&&!/boundary=/i.test(G)&&_.delete("content-type")}_.set("User-Agent","axios/"+bn,!1);let mt={...z,signal:pe,method:h.toUpperCase(),headers:Sc(_.normalize()),body:b,duplex:"half",credentials:Ht?ee:void 0};j=u&&new l(p,mt);let Re=await(u?_t(j,z):_t(p,mt)),Qt=Ze.from(Re.headers);if(X){let G=v.toFiniteNumber(Qt.getContentLength());if(G!=null&&G>$)throw new P("maxContentLength size of "+$+" exceeded",P.ERR_BAD_RESPONSE,c,j)}let pt=g&&(O==="stream"||O==="response");if(g&&Re.body&&(w||X||pt&&Ve)){let G={};["status","statusText","headers"].forEach(_e=>{G[_e]=Re[_e]});let xt=v.toFiniteNumber(Qt.getContentLength()),[Te,Xe]=w&&xp(xt,vn(Sp(w),!0))||[],Me=0,Je=_e=>{if(X&&(Me=_e,Me>$))throw new P("maxContentLength size of "+$+" exceeded",P.ERR_BAD_RESPONSE,c,j);Te&&Te(_e)};Re=new n(wp(Re.body,Zx,Je,()=>{Xe&&Xe(),Ve&&Ve()}),G)}O=O||"text";let de=await L[v.findKey(L,O)||"text"](Re,c);if(X&&!g&&!pt){let G;if(de!=null&&(typeof de.byteLength=="number"?G=de.byteLength:typeof de.size=="number"?G=de.size:typeof de=="string"&&(G=typeof o=="function"?new o().encode(de).byteLength:de.length)),typeof G=="number"&&G>$)throw new P("maxContentLength size of "+$+" exceeded",P.ERR_BAD_RESPONSE,c,j)}return!pt&&Ve&&Ve(),await new Promise((G,xt)=>{Ks(G,xt,{data:de,headers:Ze.from(Re.headers),status:Re.status,statusText:Re.statusText,config:c,request:j})})}catch(F){if(Ve&&Ve(),pe&&pe.aborted&&pe.reason instanceof P){let V=pe.reason;throw V.config=c,j&&(V.request=j),F!==V&&Object.defineProperty(V,"cause",{__proto__:null,value:F,writable:!0,enumerable:!1,configurable:!0}),V}if(ye)throw j&&!ye.request&&(ye.request=j),ye;if(F instanceof P)throw j&&!F.request&&(F.request=j),F;if(F&&F.name==="TypeError"&&/Load failed|fetch/i.test(F.message)){let V=new P("Network Error",P.ERR_NETWORK,c,j,F&&F.response);throw Object.defineProperty(V,"cause",{__proto__:null,value:F.cause||F,writable:!0,enumerable:!1,configurable:!0}),V}throw P.from(F,F&&F.code,c,j,F&&F.response)}}},rA=new Map,Ap=e=>{let t=e&&e.env||{},{fetch:a,Request:o,Response:r}=t,l=[o,r,a],n=l.length,s=n,u,i,d=rA;for(;s--;)u=l[s],i=d.get(u),i===void 0&&d.set(u,i=s?new Map:oA(t)),d=i;return i},aM=Ap();var Tp={http:ir,xhr:Xx,fetch:{get:Ap}};v.forEach(Tp,(e,t)=>{if(e){try{Object.defineProperty(e,"name",{__proto__:null,value:t})}catch{}Object.defineProperty(e,"adapterName",{__proto__:null,value:t})}});var eS=e=>`- ${e}`,nA=e=>v.isFunction(e)||e===null||e===!1;function sA(e,t){e=v.isArray(e)?e:[e];let{length:a}=e,o,r,l={};for(let n=0;n<a;n++){o=e[n];let s;if(r=o,!nA(o)&&(r=Tp[(s=String(o)).toLowerCase()],r===void 0))throw new P(`Unknown adapter '${s}'`);if(r&&(v.isFunction(r)||(r=r.get(t))))break;l[s||"#"+n]=r}if(!r){let n=Object.entries(l).map(([u,i])=>`adapter ${u} `+(i===!1?"is not supported by the environment":"is not available in the build")),s=a?n.length>1?`since :
`+n.map(eS).join(`
`):" "+eS(n[0]):"as no adapter specified";throw new P("There is no suitable adapter to dispatch the request "+s,P.ERR_NOT_SUPPORT)}return r}var Ac={getAdapter:sA,adapters:Tp};function Ep(e){if(e.cancelToken&&e.cancelToken.throwIfRequested(),e.signal&&e.signal.aborted)throw new eo(null,e)}function Js(e){return Ep(e),e.headers=Ze.from(e.headers),e.data=Ws.call(e,e.transformRequest),["post","put","patch"].indexOf(e.method)!==-1&&e.headers.setContentType("application/x-www-form-urlencoded",!1),Ac.getAdapter(e.adapter||yn.adapter,e)(e).then(function(o){Ep(e),e.response=o;try{o.data=Ws.call(e,e.transformResponse,o)}finally{delete e.response}return o.headers=Ze.from(o.headers),o},function(o){if(!Ys(o)&&(Ep(e),o&&o.response)){e.response=o.response;try{o.response.data=Ws.call(e,e.transformResponse,o.response)}finally{delete e.response}o.response.headers=Ze.from(o.response.headers)}return Promise.reject(o)})}var Tc={};["object","boolean","number","function","string","symbol"].forEach((e,t)=>{Tc[e]=function(o){return typeof o===e||"a"+(t<1?"n ":" ")+e}});var tS={};Tc.transitional=function(t,a,o){function r(l,n){return"[Axios v"+bn+"] Transitional option '"+l+"'"+n+(o?". "+o:"")}return(l,n,s)=>{if(t===!1)throw new P(r(n," has been removed"+(a?" in "+a:"")),P.ERR_DEPRECATED);return a&&!tS[n]&&(tS[n]=!0,console.warn(r(n," has been deprecated since v"+a+" and will be removed in the near future"))),t?t(l,n,s):!0}};Tc.spelling=function(t){return(a,o)=>(console.warn(`${o} is likely a misspelling of ${t}`),!0)};function uA(e,t,a){if(typeof e!="object"||e===null)throw new P("options must be an object",P.ERR_BAD_OPTION_VALUE);let o=Object.keys(e),r=o.length;for(;r-- >0;){let l=o[r],n=Object.prototype.hasOwnProperty.call(t,l)?t[l]:void 0;if(n){let s=e[l],u=s===void 0||n(s,l,e);if(u!==!0)throw new P("option "+l+" must be "+u,P.ERR_BAD_OPTION_VALUE);continue}if(a!==!0)throw new P("Unknown option "+l,P.ERR_BAD_OPTION)}}var $s={assertOptions:uA,validators:Tc};var Ut=$s.validators,xn=class{constructor(t){this.defaults=t||{},this.interceptors={request:new mp,response:new mp}}async request(t,a){try{return await this._request(t,a)}catch(o){if(o instanceof Error){let r={};Error.captureStackTrace?Error.captureStackTrace(r):r=new Error;let l=(()=>{if(!r.stack)return"";let n=r.stack.indexOf(`
`);return n===-1?"":r.stack.slice(n+1)})();try{if(!o.stack)o.stack=l;else if(l){let n=l.indexOf(`
`),s=n===-1?-1:l.indexOf(`
`,n+1),u=s===-1?"":l.slice(s+1);String(o.stack).endsWith(u)||(o.stack+=`
`+l)}}catch{}}throw o}}_request(t,a){typeof t=="string"?(a=a||{},a.url=t):a=t||{},a=Fa(this.defaults,a);let{transitional:o,paramsSerializer:r,headers:l}=a;o!==void 0&&$s.assertOptions(o,{silentJSONParsing:Ut.transitional(Ut.boolean),forcedJSONParsing:Ut.transitional(Ut.boolean),clarifyTimeoutError:Ut.transitional(Ut.boolean),legacyInterceptorReqResOrdering:Ut.transitional(Ut.boolean),advertiseZstdAcceptEncoding:Ut.transitional(Ut.boolean),validateStatusUndefinedResolves:Ut.transitional(Ut.boolean)},!1),r!=null&&(v.isFunction(r)?a.paramsSerializer={serialize:r}:$s.assertOptions(r,{encode:Ut.function,serialize:Ut.function},!0)),a.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?a.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:a.allowAbsoluteUrls=!0),$s.assertOptions(a,{baseUrl:Ut.spelling("baseURL"),withXsrfToken:Ut.spelling("withXSRFToken")},!0),a.method=(a.method||this.defaults.method||"get").toLowerCase();let n=l&&v.merge(l.common,l[a.method]);l&&v.forEach(["delete","get","head","post","put","patch","query","common"],L=>{delete l[L]}),a.headers=Ze.concat(n,l);let s=[],u=!0;this.interceptors.request.forEach(function(k){if(typeof k.runWhen=="function"&&k.runWhen(a)===!1)return;u=u&&k.synchronous;let S=a.transitional||gn;S&&S.legacyInterceptorReqResOrdering?s.unshift(k.fulfilled,k.rejected):s.push(k.fulfilled,k.rejected)});let i=[];this.interceptors.response.forEach(function(k){i.push(k.fulfilled,k.rejected)});let d,m=0,f;if(!u){let L=[Js.bind(this),void 0];for(L.unshift(...s),L.push(...i),f=L.length,d=Promise.resolve(a);m<f;)d=d.then(L[m++],L[m++]);return d}f=s.length;let g=a;for(;m<f;){let L=s[m++],k=s[m++];try{g=L?L(g):g}catch(S){if(!k){d=Promise.reject(S);break}try{let c=k.call(this,S);v.isThenable(c)&&(d=Promise.resolve(c).then(()=>Js.call(this,g)))}catch(c){d=Promise.reject(c)}break}}if(!d)try{d=Js.call(this,g)}catch(L){d=Promise.reject(L)}for(m=0,f=i.length;m<f;)d=d.then(i[m++],i[m++]);return d}getUri(t){t=Fa(this.defaults,t);let a=Zs(t.baseURL,t.url,t.allowAbsoluteUrls,t);return Qs(a,t.params,t.paramsSerializer)}};v.forEach(["delete","get","head","options"],function(t){xn.prototype[t]=function(a,o){return this.request(Fa(o||{},{method:t,url:a,data:o&&v.hasOwnProp(o,"data")?o.data:void 0}))}});v.forEach(["post","put","patch","query"],function(t){function a(o){return function(l,n,s){return this.request(Fa(s||{},{method:t,headers:o?{"Content-Type":"multipart/form-data"}:{},url:l,data:n}))}}xn.prototype[t]=a(),t!=="query"&&(xn.prototype[t+"Form"]=a(!0))});var eu=xn;var Dp=class e{constructor(t){if(typeof t!="function")throw new TypeError("executor must be a function.");let a;this.promise=new Promise(function(l){a=l});let o=this;this.promise.then(r=>{if(!o._listeners)return;let l=o._listeners.length;for(;l-- >0;)o._listeners[l](r);o._listeners=null}),this.promise.then=r=>{let l,n=new Promise(s=>{o.subscribe(s),l=s}).then(r);return n.cancel=function(){o.unsubscribe(l)},n},t(function(l,n,s){o.reason||(o.reason=new eo(l,n,s),a(o.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(t){if(this.reason){t(this.reason);return}this._listeners?this._listeners.push(t):this._listeners=[t]}unsubscribe(t){if(!this._listeners)return;let a=this._listeners.indexOf(t);a!==-1&&this._listeners.splice(a,1)}toAbortSignal(){let t=new AbortController,a=o=>{t.abort(o)};return this.subscribe(a),t.signal.unsubscribe=()=>this.unsubscribe(a),t.signal}static source(){let t;return{token:new e(function(r){t=r}),cancel:t}}},aS=Dp;function Mp(e){return function(a){return e.apply(null,a)}}function Op(e){return v.isObject(e)&&e.isAxiosError===!0}var Bp={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(Bp).forEach(([e,t])=>{Bp[t]=e});var oS=Bp;function rS(e){let t=new eu(e),a=Hs(eu.prototype.request,t);return v.extend(a,eu.prototype,t,{allOwnKeys:!0}),v.extend(a,t,null,{allOwnKeys:!0}),a.create=function(r){return rS(Fa(e,r))},a}var ct=rS(yn);ct.Axios=eu;ct.CanceledError=eo;ct.CancelToken=aS;ct.isCancel=Ys;ct.VERSION=bn;ct.toFormData=cr;ct.AxiosError=P;ct.Cancel=ct.CanceledError;ct.all=function(t){return Promise.all(t)};ct.spread=Mp;ct.isAxiosError=Op;ct.mergeConfig=Fa;ct.AxiosHeaders=Ze;ct.formToJSON=e=>Ic(v.isHTMLForm(e)?new FormData(e):e);ct.getAdapter=Ac.getAdapter;ct.HttpStatusCode=oS;ct.default=ct;var Ec=ct;var{Axios:$M,AxiosError:eO,CanceledError:tO,isCancel:aO,CancelToken:oO,VERSION:rO,all:lO,Cancel:nO,isAxiosError:sO,spread:uO,toFormData:iO,AxiosHeaders:cO,HttpStatusCode:dO,formToJSON:fO,getAdapter:mO,mergeConfig:pO,create:hO}=Ec;var jt=Ec.create({baseURL:"/",withCredentials:!0,timeout:2e4});jt.interceptors.request.use(e=>{let t=new URL(e.url??"",window.location.origin);if(t.origin!==window.location.origin||!t.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("\u76D8\u70B9\u63A5\u53E3\u5730\u5740\u65E0\u6548");return e});jt.interceptors.response.use(e=>e,e=>((e?.response?.status===401||e?.response?.status===403&&e?.config?.method==="get")&&(String(e?.config?.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:e.response.status}))),Promise.reject(e)));function Da(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let e=crypto.getRandomValues(new Uint8Array(16));e[6]=e[6]&15|64,e[8]=e[8]&63|128;let t=Array.from(e,a=>a.toString(16).padStart(2,"0")).join("");return[t.slice(0,8),t.slice(8,12),t.slice(12,16),t.slice(16,20),t.slice(20)].join("-")}function to(e,t,a){return!e.effectiveAuthorization||e.stocktakeReadOnly&&t!=="read"&&t!=="export"?!1:a?Uh(e,{module:"stocktake",action:t,building:a.building,specialty:a.specialty}).allowed:qh(e,{module:"stocktake",action:t})}function To(e,t,a){return to(e,t)&&a.every(o=>to(e,t,o.inventory))}function Dc(e,t){if(!t?.latestBulk)return!1;let a=t.latestBulk.recordIds;if(!a)return To(e,"delete",t.lines);if(a.length!==t.latestBulk.count||new Set(a).size!==a.length)return!1;let o=a.map(r=>t.lines.find(l=>l.inventory.recordId===r));return o.every(r=>!!r)&&To(e,"delete",o)}var D=M(ae(),1);var Oc=M(ae());var lS=e=>e.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),iA=e=>e.replace(/^([A-Z])|[\s-_]+(\w)/g,(t,a,o)=>o?o.toUpperCase():a.toLowerCase()),Pp=e=>{let t=iA(e);return t.charAt(0).toUpperCase()+t.slice(1)},Mc=(...e)=>e.filter((t,a,o)=>!!t&&t.trim()!==""&&o.indexOf(t)===a).join(" ").trim(),nS=e=>{for(let t in e)if(t.startsWith("aria-")||t==="role"||t==="title")return!0};var tu=M(ae());var sS={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"};var uS=(0,tu.forwardRef)(({color:e="currentColor",size:t=24,strokeWidth:a=2,absoluteStrokeWidth:o,className:r="",children:l,iconNode:n,...s},u)=>(0,tu.createElement)("svg",{ref:u,...sS,width:t,height:t,stroke:e,strokeWidth:o?Number(a)*24/Number(t):a,className:Mc("lucide",r),...!l&&!nS(s)&&{"aria-hidden":"true"},...s},[...n.map(([i,d])=>(0,tu.createElement)(i,d)),...Array.isArray(l)?l:[l]]));var ve=(e,t)=>{let a=(0,Oc.forwardRef)(({className:o,...r},l)=>(0,Oc.createElement)(uS,{ref:l,iconNode:t,className:Mc(`lucide-${lS(Pp(e))}`,`lucide-${e}`,o),...r}));return a.displayName=Pp(e),a};var cA=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],au=ve("arrow-left",cA);var dA=[["path",{d:"M10.268 21a2 2 0 0 0 3.464 0",key:"vwvbt9"}],["path",{d:"M22 8c0-2.3-.8-4.3-2-6",key:"5bb3ad"}],["path",{d:"M3.262 15.326A1 1 0 0 0 4 17h16a1 1 0 0 0 .74-1.673C19.41 13.956 18 12.499 18 8A6 6 0 0 0 6 8c0 4.499-1.411 5.956-2.738 7.326",key:"11g9vi"}],["path",{d:"M4 2C2.8 3.7 2 5.7 2 8",key:"tap9e0"}]],ou=ve("bell-ring",dA);var fA=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],ru=ve("camera",fA);var mA=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Jr=ve("chevron-left",mA);var pA=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],$r=ve("chevron-right",pA);var hA=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],dr=ve("clipboard-check",hA);var gA=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],lu=ve("download",gA);var kA=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],nu=ve("image-off",kA);var yA=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],su=ve("images",yA);var vA=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],uu=ve("list-restart",vA);var bA=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],qt=ve("loader-circle",bA);var xA=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],iu=ve("refresh-cw",xA);var SA=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],cu=ve("rotate-cw",SA);var LA=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],du=ve("search",LA);var CA=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],el=ve("x",CA);var tl=M(ae(),1);var al=M(ne(),1),Np=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:it("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",e),...t}));Np.displayName="Card";var Up=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:it("flex flex-col space-y-1.5 p-6",e),...t}));Up.displayName="CardHeader";var IA=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:it("text-2xl font-semibold leading-none tracking-tight",e),...t}));IA.displayName="CardTitle";var wA=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:it("text-sm text-muted-foreground",e),...t}));wA.displayName="CardDescription";var RA=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:it("p-6 pt-0",e),...t}));RA.displayName="CardContent";var AA=tl.forwardRef(({className:e,...t},a)=>(0,al.jsx)("div",{ref:a,className:it("flex items-center p-6 pt-0",e),...t}));AA.displayName="CardFooter";var iS=M(ne(),1),TA=gc("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function ol({className:e,variant:t,color:a,asChild:o=!1,...r}){return(0,iS.jsx)(o?hc:"span",{"data-slot":"badge",className:it(TA({variant:t,color:a}),e),...r})}var ul=M(ae(),1),R0=M(_n(),1);var De=M(ae(),1);var RB=!!(typeof window<"u"&&window.document&&window.document.createElement);function ao(e,t,{checkForDefaultPrevented:a=!0}={}){return function(r){if(e?.(r),a===!1||!r.defaultPrevented)return t?.(r)}}var Ma=M(ae(),1),qp=M(ne(),1);function cS(e,t){let a=Ma.createContext(t),o=l=>{let{children:n,...s}=l,u=Ma.useMemo(()=>s,Object.values(s));return(0,qp.jsx)(a.Provider,{value:u,children:n})};o.displayName=e+"Provider";function r(l){let n=Ma.useContext(a);if(n)return n;if(t!==void 0)return t;throw new Error(`\`${l}\` must be used within \`${e}\``)}return[o,r]}function dS(e,t=[]){let a=[];function o(l,n){let s=Ma.createContext(n),u=a.length;a=[...a,n];let i=m=>{let{scope:f,children:g,...L}=m,k=f?.[e]?.[u]||s,S=Ma.useMemo(()=>L,Object.values(L));return(0,qp.jsx)(k.Provider,{value:S,children:g})};i.displayName=l+"Provider";function d(m,f){let g=f?.[e]?.[u]||s,L=Ma.useContext(g);if(L)return L;if(n!==void 0)return n;throw new Error(`\`${m}\` must be used within \`${l}\``)}return[i,d]}let r=()=>{let l=a.map(n=>Ma.createContext(n));return function(s){let u=s?.[e]||l;return Ma.useMemo(()=>({[`__scope${e}`]:{...s,[e]:u}}),[s,u])}};return r.scopeName=e,[o,EA(r,...t)]}function EA(...e){let t=e[0];if(e.length===1)return t;let a=()=>{let o=e.map(r=>({useScope:r(),scopeName:r.scopeName}));return function(l){let n=o.reduce((s,{useScope:u,scopeName:i})=>{let m=u(l)[`__scope${i}`];return{...s,...m}},{});return Ma.useMemo(()=>({[`__scope${t.scopeName}`]:n}),[n])}};return a.scopeName=t.scopeName,a}var zp=M(ae(),1);var fS=M(ae(),1),Eo=globalThis?.document?fS.useLayoutEffect:()=>{};var DA=zp[" useId ".trim().toString()]||(()=>{}),MA=0;function Bc(e){let[t,a]=zp.useState(DA());return Eo(()=>{e||a(o=>o??String(MA++))},[e]),e||(t?`radix-${t}`:"")}var Oa=M(ae(),1);var Pc=M(ae(),1);var OA=Oa[" useInsertionEffect ".trim().toString()]||Eo;function mS({prop:e,defaultProp:t,onChange:a=()=>{},caller:o}){let[r,l,n]=BA({defaultProp:t,onChange:a}),s=e!==void 0,u=s?e:r;{let d=Oa.useRef(e!==void 0);Oa.useEffect(()=>{let m=d.current;m!==s&&console.warn(`${o} is changing from ${m?"controlled":"uncontrolled"} to ${s?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),d.current=s},[s,o])}let i=Oa.useCallback(d=>{if(s){let m=PA(d)?d(e):d;m!==e&&n.current?.(m)}else l(d)},[s,e,l,n]);return[u,i]}function BA({defaultProp:e,onChange:t}){let[a,o]=Oa.useState(e),r=Oa.useRef(a),l=Oa.useRef(t);return OA(()=>{l.current=t},[t]),Oa.useEffect(()=>{r.current!==a&&(l.current?.(a),r.current=a)},[a,r]),[a,o,l]}function PA(e){return typeof e=="function"}var BB=Symbol("RADIX:SYNC_STATE");var je=M(ae(),1);var hS=M(ae(),1),gS=M(_n(),1);var yt=M(ae(),1);var Nc=M(ne(),1);function pS(e){let t=NA(e),a=yt.forwardRef((o,r)=>{let{children:l,...n}=o,s=yt.Children.toArray(l),u=s.find(qA);if(u){let i=u.props.children,d=s.map(m=>m===u?yt.Children.count(i)>1?yt.Children.only(null):yt.isValidElement(i)?i.props.children:null:m);return(0,Nc.jsx)(t,{...n,ref:r,children:yt.isValidElement(i)?yt.cloneElement(i,void 0,d):null})}return(0,Nc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function NA(e){let t=yt.forwardRef((a,o)=>{let{children:r,...l}=a;if(yt.isValidElement(r)){let n=_A(r),s=zA(l,r.props);return r.type!==yt.Fragment&&(s.ref=o?Qr(o,n):n),yt.cloneElement(r,s)}return yt.Children.count(r)>1?yt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var UA=Symbol("radix.slottable");function qA(e){return yt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===UA}function zA(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function _A(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var kS=M(ne(),1),HA=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],ka=HA.reduce((e,t)=>{let a=pS(`Primitive.${t}`),o=hS.forwardRef((r,l)=>{let{asChild:n,...s}=r,u=n?a:t;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,kS.jsx)(u,{...s,ref:l})});return o.displayName=`Primitive.${t}`,{...e,[t]:o}},{});function yS(e,t){e&&gS.flushSync(()=>e.dispatchEvent(t))}var Sn=M(ae(),1);function fr(e){let t=Sn.useRef(e);return Sn.useEffect(()=>{t.current=e}),Sn.useMemo(()=>(...a)=>t.current?.(...a),[])}var vS=M(ae(),1);function bS(e,t=globalThis?.document){let a=fr(e);vS.useEffect(()=>{let o=r=>{r.key==="Escape"&&a(r)};return t.addEventListener("keydown",o,{capture:!0}),()=>t.removeEventListener("keydown",o,{capture:!0})},[a,t])}var Hp=M(ne(),1),FA="DismissableLayer",_p="dismissableLayer.update",GA="dismissableLayer.pointerDownOutside",VA="dismissableLayer.focusOutside",xS,LS=je.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Fp=je.forwardRef((e,t)=>{let{disableOutsidePointerEvents:a=!1,onEscapeKeyDown:o,onPointerDownOutside:r,onFocusOutside:l,onInteractOutside:n,onDismiss:s,...u}=e,i=je.useContext(LS),[d,m]=je.useState(null),f=d?.ownerDocument??globalThis?.document,[,g]=je.useState({}),L=_a(t,I=>m(I)),k=Array.from(i.layers),[S]=[...i.layersWithOutsidePointerEventsDisabled].slice(-1),c=k.indexOf(S),p=d?k.indexOf(d):-1,h=i.layersWithOutsidePointerEventsDisabled.size>0,b=p>=c,y=QA(I=>{let w=I.target,B=[...i.branches].some(O=>O.contains(w));!b||B||(r?.(I),n?.(I),I.defaultPrevented||s?.())},f),R=WA(I=>{let w=I.target;[...i.branches].some(O=>O.contains(w))||(l?.(I),n?.(I),I.defaultPrevented||s?.())},f);return bS(I=>{p===i.layers.size-1&&(o?.(I),!I.defaultPrevented&&s&&(I.preventDefault(),s()))},f),je.useEffect(()=>{if(d)return a&&(i.layersWithOutsidePointerEventsDisabled.size===0&&(xS=f.body.style.pointerEvents,f.body.style.pointerEvents="none"),i.layersWithOutsidePointerEventsDisabled.add(d)),i.layers.add(d),SS(),()=>{a&&i.layersWithOutsidePointerEventsDisabled.size===1&&(f.body.style.pointerEvents=xS)}},[d,f,a,i]),je.useEffect(()=>()=>{d&&(i.layers.delete(d),i.layersWithOutsidePointerEventsDisabled.delete(d),SS())},[d,i]),je.useEffect(()=>{let I=()=>g({});return document.addEventListener(_p,I),()=>document.removeEventListener(_p,I)},[]),(0,Hp.jsx)(ka.div,{...u,ref:L,style:{pointerEvents:h?b?"auto":"none":void 0,...e.style},onFocusCapture:ao(e.onFocusCapture,R.onFocusCapture),onBlurCapture:ao(e.onBlurCapture,R.onBlurCapture),onPointerDownCapture:ao(e.onPointerDownCapture,y.onPointerDownCapture)})});Fp.displayName=FA;var jA="DismissableLayerBranch",XA=je.forwardRef((e,t)=>{let a=je.useContext(LS),o=je.useRef(null),r=_a(t,o);return je.useEffect(()=>{let l=o.current;if(l)return a.branches.add(l),()=>{a.branches.delete(l)}},[a.branches]),(0,Hp.jsx)(ka.div,{...e,ref:r})});XA.displayName=jA;function QA(e,t=globalThis?.document){let a=fr(e),o=je.useRef(!1),r=je.useRef(()=>{});return je.useEffect(()=>{let l=s=>{if(s.target&&!o.current){let i=function(){CS(GA,a,d,{discrete:!0})};var u=i;let d={originalEvent:s};s.pointerType==="touch"?(t.removeEventListener("click",r.current),r.current=i,t.addEventListener("click",r.current,{once:!0})):i()}else t.removeEventListener("click",r.current);o.current=!1},n=window.setTimeout(()=>{t.addEventListener("pointerdown",l)},0);return()=>{window.clearTimeout(n),t.removeEventListener("pointerdown",l),t.removeEventListener("click",r.current)}},[t,a]),{onPointerDownCapture:()=>o.current=!0}}function WA(e,t=globalThis?.document){let a=fr(e),o=je.useRef(!1);return je.useEffect(()=>{let r=l=>{l.target&&!o.current&&CS(VA,a,{originalEvent:l},{discrete:!1})};return t.addEventListener("focusin",r),()=>t.removeEventListener("focusin",r)},[t,a]),{onFocusCapture:()=>o.current=!0,onBlurCapture:()=>o.current=!1}}function SS(){let e=new CustomEvent(_p);document.dispatchEvent(e)}function CS(e,t,a,{discrete:o}){let r=a.originalEvent.target,l=new CustomEvent(e,{bubbles:!1,cancelable:!0,detail:a});t&&r.addEventListener(e,t,{once:!0}),o?yS(r,l):r.dispatchEvent(l)}var Ba=M(ae(),1);var TS=M(ne(),1),Gp="focusScope.autoFocusOnMount",Vp="focusScope.autoFocusOnUnmount",IS={bubbles:!1,cancelable:!0},YA="FocusScope",jp=Ba.forwardRef((e,t)=>{let{loop:a=!1,trapped:o=!1,onMountAutoFocus:r,onUnmountAutoFocus:l,...n}=e,[s,u]=Ba.useState(null),i=fr(r),d=fr(l),m=Ba.useRef(null),f=_a(t,k=>u(k)),g=Ba.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Ba.useEffect(()=>{if(o){let p=function(R){if(g.paused||!s)return;let I=R.target;s.contains(I)?m.current=I:mr(m.current,{select:!0})},h=function(R){if(g.paused||!s)return;let I=R.relatedTarget;I!==null&&(s.contains(I)||mr(m.current,{select:!0}))},b=function(R){if(document.activeElement===document.body)for(let w of R)w.removedNodes.length>0&&mr(s)};var k=p,S=h,c=b;document.addEventListener("focusin",p),document.addEventListener("focusout",h);let y=new MutationObserver(b);return s&&y.observe(s,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",p),document.removeEventListener("focusout",h),y.disconnect()}}},[o,s,g.paused]),Ba.useEffect(()=>{if(s){RS.add(g);let k=document.activeElement;if(!s.contains(k)){let c=new CustomEvent(Gp,IS);s.addEventListener(Gp,i),s.dispatchEvent(c),c.defaultPrevented||(KA(t2(ES(s)),{select:!0}),document.activeElement===k&&mr(s))}return()=>{s.removeEventListener(Gp,i),setTimeout(()=>{let c=new CustomEvent(Vp,IS);s.addEventListener(Vp,d),s.dispatchEvent(c),c.defaultPrevented||mr(k??document.body,{select:!0}),s.removeEventListener(Vp,d),RS.remove(g)},0)}}},[s,i,d,g]);let L=Ba.useCallback(k=>{if(!a&&!o||g.paused)return;let S=k.key==="Tab"&&!k.altKey&&!k.ctrlKey&&!k.metaKey,c=document.activeElement;if(S&&c){let p=k.currentTarget,[h,b]=ZA(p);h&&b?!k.shiftKey&&c===b?(k.preventDefault(),a&&mr(h,{select:!0})):k.shiftKey&&c===h&&(k.preventDefault(),a&&mr(b,{select:!0})):c===p&&k.preventDefault()}},[a,o,g.paused]);return(0,TS.jsx)(ka.div,{tabIndex:-1,...n,ref:f,onKeyDown:L})});jp.displayName=YA;function KA(e,{select:t=!1}={}){let a=document.activeElement;for(let o of e)if(mr(o,{select:t}),document.activeElement!==a)return}function ZA(e){let t=ES(e),a=wS(t,e),o=wS(t.reverse(),e);return[a,o]}function ES(e){let t=[],a=document.createTreeWalker(e,NodeFilter.SHOW_ELEMENT,{acceptNode:o=>{let r=o.tagName==="INPUT"&&o.type==="hidden";return o.disabled||o.hidden||r?NodeFilter.FILTER_SKIP:o.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;a.nextNode();)t.push(a.currentNode);return t}function wS(e,t){for(let a of e)if(!JA(a,{upTo:t}))return a}function JA(e,{upTo:t}){if(getComputedStyle(e).visibility==="hidden")return!0;for(;e;){if(t!==void 0&&e===t)return!1;if(getComputedStyle(e).display==="none")return!0;e=e.parentElement}return!1}function $A(e){return e instanceof HTMLInputElement&&"select"in e}function mr(e,{select:t=!1}={}){if(e&&e.focus){let a=document.activeElement;e.focus({preventScroll:!0}),e!==a&&$A(e)&&t&&e.select()}}var RS=e2();function e2(){let e=[];return{add(t){let a=e[0];t!==a&&a?.pause(),e=AS(e,t),e.unshift(t)},remove(t){e=AS(e,t),e[0]?.resume()}}}function AS(e,t){let a=[...e],o=a.indexOf(t);return o!==-1&&a.splice(o,1),a}function t2(e){return e.filter(t=>t.tagName!=="A")}var Uc=M(ae(),1),DS=M(_n(),1);var MS=M(ne(),1),a2="Portal",Xp=Uc.forwardRef((e,t)=>{let{container:a,...o}=e,[r,l]=Uc.useState(!1);Eo(()=>l(!0),[]);let n=a||r&&globalThis?.document?.body;return n?DS.default.createPortal((0,MS.jsx)(ka.div,{...o,ref:t}),n):null});Xp.displayName=a2;var aa=M(ae(),1);var OS=M(ae(),1);function o2(e,t){return OS.useReducer((a,o)=>t[a][o]??a,e)}var fu=e=>{let{present:t,children:a}=e,o=r2(t),r=typeof a=="function"?a({present:o.isPresent}):aa.Children.only(a),l=_a(o.ref,l2(r));return typeof a=="function"||o.isPresent?aa.cloneElement(r,{ref:l}):null};fu.displayName="Presence";function r2(e){let[t,a]=aa.useState(),o=aa.useRef(null),r=aa.useRef(e),l=aa.useRef("none"),n=e?"mounted":"unmounted",[s,u]=o2(n,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return aa.useEffect(()=>{let i=qc(o.current);l.current=s==="mounted"?i:"none"},[s]),Eo(()=>{let i=o.current,d=r.current;if(d!==e){let f=l.current,g=qc(i);e?u("MOUNT"):g==="none"||i?.display==="none"?u("UNMOUNT"):u(d&&f!==g?"ANIMATION_OUT":"UNMOUNT"),r.current=e}},[e,u]),Eo(()=>{if(t){let i,d=t.ownerDocument.defaultView??window,m=g=>{let k=qc(o.current).includes(CSS.escape(g.animationName));if(g.target===t&&k&&(u("ANIMATION_END"),!r.current)){let S=t.style.animationFillMode;t.style.animationFillMode="forwards",i=d.setTimeout(()=>{t.style.animationFillMode==="forwards"&&(t.style.animationFillMode=S)})}},f=g=>{g.target===t&&(l.current=qc(o.current))};return t.addEventListener("animationstart",f),t.addEventListener("animationcancel",m),t.addEventListener("animationend",m),()=>{d.clearTimeout(i),t.removeEventListener("animationstart",f),t.removeEventListener("animationcancel",m),t.removeEventListener("animationend",m)}}else u("ANIMATION_END")},[t,u]),{isPresent:["mounted","unmountSuspended"].includes(s),ref:aa.useCallback(i=>{o.current=i?getComputedStyle(i):null,a(i)},[])}}function qc(e){return e?.animationName||"none"}function l2(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var PS=M(ae(),1),Qp=0;function NS(){PS.useEffect(()=>{let e=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",e[0]??BS()),document.body.insertAdjacentElement("beforeend",e[1]??BS()),Qp++,()=>{Qp===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(t=>t.remove()),Qp--}},[])}function BS(){let e=document.createElement("span");return e.setAttribute("data-radix-focus-guard",""),e.tabIndex=0,e.style.outline="none",e.style.opacity="0",e.style.position="fixed",e.style.pointerEvents="none",e}var oa=function(){return oa=Object.assign||function(t){for(var a,o=1,r=arguments.length;o<r;o++){a=arguments[o];for(var l in a)Object.prototype.hasOwnProperty.call(a,l)&&(t[l]=a[l])}return t},oa.apply(this,arguments)};function zc(e,t){var a={};for(var o in e)Object.prototype.hasOwnProperty.call(e,o)&&t.indexOf(o)<0&&(a[o]=e[o]);if(e!=null&&typeof Object.getOwnPropertySymbols=="function")for(var r=0,o=Object.getOwnPropertySymbols(e);r<o.length;r++)t.indexOf(o[r])<0&&Object.prototype.propertyIsEnumerable.call(e,o[r])&&(a[o[r]]=e[o[r]]);return a}function US(e,t,a){if(a||arguments.length===2)for(var o=0,r=t.length,l;o<r;o++)(l||!(o in t))&&(l||(l=Array.prototype.slice.call(t,0,o)),l[o]=t[o]);return e.concat(l||Array.prototype.slice.call(t))}var Vc=M(ae());var zt=M(ae());var rl="right-scroll-bar-position",ll="width-before-scroll-bar",Wp="with-scroll-bars-hidden",Yp="--removed-body-scroll-bar-size";function _c(e,t){return typeof e=="function"?e(t):e&&(e.current=t),e}var qS=M(ae());function zS(e,t){var a=(0,qS.useState)(function(){return{value:e,callback:t,facade:{get current(){return a.value},set current(o){var r=a.value;r!==o&&(a.value=o,a.callback(o,r))}}}})[0];return a.callback=t,a.facade}var Hc=M(ae());var n2=typeof window<"u"?Hc.useLayoutEffect:Hc.useEffect,_S=new WeakMap;function Kp(e,t){var a=zS(t||null,function(o){return e.forEach(function(r){return _c(r,o)})});return n2(function(){var o=_S.get(a);if(o){var r=new Set(o),l=new Set(e),n=a.current;r.forEach(function(s){l.has(s)||_c(s,null)}),l.forEach(function(s){r.has(s)||_c(s,n)})}_S.set(a,e)},[e]),a}function s2(e){return e}function u2(e,t){t===void 0&&(t=s2);var a=[],o=!1,r={read:function(){if(o)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return a.length?a[a.length-1]:e},useMedium:function(l){var n=t(l,o);return a.push(n),function(){a=a.filter(function(s){return s!==n})}},assignSyncMedium:function(l){for(o=!0;a.length;){var n=a;a=[],n.forEach(l)}a={push:function(s){return l(s)},filter:function(){return a}}},assignMedium:function(l){o=!0;var n=[];if(a.length){var s=a;a=[],s.forEach(l),n=a}var u=function(){var d=n;n=[],d.forEach(l)},i=function(){return Promise.resolve().then(u)};i(),a={push:function(d){n.push(d),i()},filter:function(d){return n=n.filter(d),a}}}};return r}function Zp(e){e===void 0&&(e={});var t=u2(null);return t.options=oa({async:!0,ssr:!1},e),t}var HS=M(ae()),FS=function(e){var t=e.sideCar,a=zc(e,["sideCar"]);if(!t)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var o=t.read();if(!o)throw new Error("Sidecar medium not found");return HS.createElement(o,oa({},a))};FS.isSideCarExport=!0;function Jp(e,t){return e.useMedium(t),FS}var Fc=Zp();var $p=function(){},mu=zt.forwardRef(function(e,t){var a=zt.useRef(null),o=zt.useState({onScrollCapture:$p,onWheelCapture:$p,onTouchMoveCapture:$p}),r=o[0],l=o[1],n=e.forwardProps,s=e.children,u=e.className,i=e.removeScrollBar,d=e.enabled,m=e.shards,f=e.sideCar,g=e.noRelative,L=e.noIsolation,k=e.inert,S=e.allowPinchZoom,c=e.as,p=c===void 0?"div":c,h=e.gapMode,b=zc(e,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),y=f,R=Kp([a,t]),I=oa(oa({},b),r);return zt.createElement(zt.Fragment,null,d&&zt.createElement(y,{sideCar:Fc,removeScrollBar:i,shards:m,noRelative:g,noIsolation:L,inert:k,setCallbacks:l,allowPinchZoom:!!S,lockRef:a,gapMode:h}),n?zt.cloneElement(zt.Children.only(s),oa(oa({},I),{ref:R})):zt.createElement(p,oa({},I,{className:u,ref:R}),s))});mu.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};mu.classNames={fullWidth:ll,zeroRight:rl};var Ue=M(ae());var Cn=M(ae());var jS=M(ae());var GS;var VS=function(){if(GS)return GS;if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function i2(){if(!document)return null;var e=document.createElement("style");e.type="text/css";var t=VS();return t&&e.setAttribute("nonce",t),e}function c2(e,t){e.styleSheet?e.styleSheet.cssText=t:e.appendChild(document.createTextNode(t))}function d2(e){var t=document.head||document.getElementsByTagName("head")[0];t.appendChild(e)}var eh=function(){var e=0,t=null;return{add:function(a){e==0&&(t=i2())&&(c2(t,a),d2(t)),e++},remove:function(){e--,!e&&t&&(t.parentNode&&t.parentNode.removeChild(t),t=null)}}};var th=function(){var e=eh();return function(t,a){jS.useEffect(function(){return e.add(t),function(){e.remove()}},[t&&a])}};var pu=function(){var e=th(),t=function(a){var o=a.styles,r=a.dynamic;return e(o,r),null};return t};var f2={left:0,top:0,right:0,gap:0},ah=function(e){return parseInt(e||"",10)||0},m2=function(e){var t=window.getComputedStyle(document.body),a=t[e==="padding"?"paddingLeft":"marginLeft"],o=t[e==="padding"?"paddingTop":"marginTop"],r=t[e==="padding"?"paddingRight":"marginRight"];return[ah(a),ah(o),ah(r)]},oh=function(e){if(e===void 0&&(e="margin"),typeof window>"u")return f2;var t=m2(e),a=document.documentElement.clientWidth,o=window.innerWidth;return{left:t[0],top:t[1],right:t[2],gap:Math.max(0,o-a+t[2]-t[0])}};var p2=pu(),Ln="data-scroll-locked",h2=function(e,t,a,o){var r=e.left,l=e.top,n=e.right,s=e.gap;return a===void 0&&(a="margin"),`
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
  
  body[`).concat(Ln,`] {
    `).concat(Yp,": ").concat(s,`px;
  }
`)},XS=function(){var e=parseInt(document.body.getAttribute(Ln)||"0",10);return isFinite(e)?e:0},g2=function(){Cn.useEffect(function(){return document.body.setAttribute(Ln,(XS()+1).toString()),function(){var e=XS()-1;e<=0?document.body.removeAttribute(Ln):document.body.setAttribute(Ln,e.toString())}},[])},rh=function(e){var t=e.noRelative,a=e.noImportant,o=e.gapMode,r=o===void 0?"margin":o;g2();var l=Cn.useMemo(function(){return oh(r)},[r]);return Cn.createElement(p2,{styles:h2(l,!t,r,a?"":"!important")})};var lh=!1;if(typeof window<"u")try{hu=Object.defineProperty({},"passive",{get:function(){return lh=!0,!0}}),window.addEventListener("test",hu,hu),window.removeEventListener("test",hu,hu)}catch{lh=!1}var hu,nl=lh?{passive:!1}:!1;var k2=function(e){return e.tagName==="TEXTAREA"},QS=function(e,t){if(!(e instanceof Element))return!1;var a=window.getComputedStyle(e);return a[t]!=="hidden"&&!(a.overflowY===a.overflowX&&!k2(e)&&a[t]==="visible")},y2=function(e){return QS(e,"overflowY")},v2=function(e){return QS(e,"overflowX")},nh=function(e,t){var a=t.ownerDocument,o=t;do{typeof ShadowRoot<"u"&&o instanceof ShadowRoot&&(o=o.host);var r=WS(e,o);if(r){var l=YS(e,o),n=l[1],s=l[2];if(n>s)return!0}o=o.parentNode}while(o&&o!==a.body);return!1},b2=function(e){var t=e.scrollTop,a=e.scrollHeight,o=e.clientHeight;return[t,a,o]},x2=function(e){var t=e.scrollLeft,a=e.scrollWidth,o=e.clientWidth;return[t,a,o]},WS=function(e,t){return e==="v"?y2(t):v2(t)},YS=function(e,t){return e==="v"?b2(t):x2(t)},S2=function(e,t){return e==="h"&&t==="rtl"?-1:1},KS=function(e,t,a,o,r){var l=S2(e,window.getComputedStyle(t).direction),n=l*o,s=a.target,u=t.contains(s),i=!1,d=n>0,m=0,f=0;do{if(!s)break;var g=YS(e,s),L=g[0],k=g[1],S=g[2],c=k-S-l*L;(L||c)&&WS(e,s)&&(m+=c,f+=L);var p=s.parentNode;s=p&&p.nodeType===Node.DOCUMENT_FRAGMENT_NODE?p.host:p}while(!u&&s!==document.body||u&&(t.contains(s)||t===s));return(d&&(r&&Math.abs(m)<1||!r&&n>m)||!d&&(r&&Math.abs(f)<1||!r&&-n>f))&&(i=!0),i};var Gc=function(e){return"changedTouches"in e?[e.changedTouches[0].clientX,e.changedTouches[0].clientY]:[0,0]},ZS=function(e){return[e.deltaX,e.deltaY]},JS=function(e){return e&&"current"in e?e.current:e},L2=function(e,t){return e[0]===t[0]&&e[1]===t[1]},C2=function(e){return`
  .block-interactivity-`.concat(e,` {pointer-events: none;}
  .allow-interactivity-`).concat(e,` {pointer-events: all;}
`)},I2=0,In=[];function $S(e){var t=Ue.useRef([]),a=Ue.useRef([0,0]),o=Ue.useRef(),r=Ue.useState(I2++)[0],l=Ue.useState(pu)[0],n=Ue.useRef(e);Ue.useEffect(function(){n.current=e},[e]),Ue.useEffect(function(){if(e.inert){document.body.classList.add("block-interactivity-".concat(r));var k=US([e.lockRef.current],(e.shards||[]).map(JS),!0).filter(Boolean);return k.forEach(function(S){return S.classList.add("allow-interactivity-".concat(r))}),function(){document.body.classList.remove("block-interactivity-".concat(r)),k.forEach(function(S){return S.classList.remove("allow-interactivity-".concat(r))})}}},[e.inert,e.lockRef.current,e.shards]);var s=Ue.useCallback(function(k,S){if("touches"in k&&k.touches.length===2||k.type==="wheel"&&k.ctrlKey)return!n.current.allowPinchZoom;var c=Gc(k),p=a.current,h="deltaX"in k?k.deltaX:p[0]-c[0],b="deltaY"in k?k.deltaY:p[1]-c[1],y,R=k.target,I=Math.abs(h)>Math.abs(b)?"h":"v";if("touches"in k&&I==="h"&&R.type==="range")return!1;var w=window.getSelection(),B=w&&w.anchorNode,O=B?B===R||B.contains(R):!1;if(O)return!1;var _=nh(I,R);if(!_)return!0;if(_?y=I:(y=I==="v"?"h":"v",_=nh(I,R)),!_)return!1;if(!o.current&&"changedTouches"in k&&(h||b)&&(o.current=y),!y)return!0;var ee=o.current||y;return KS(ee,S,k,ee==="h"?h:b,!0)},[]),u=Ue.useCallback(function(k){var S=k;if(!(!In.length||In[In.length-1]!==l)){var c="deltaY"in S?ZS(S):Gc(S),p=t.current.filter(function(y){return y.name===S.type&&(y.target===S.target||S.target===y.shadowParent)&&L2(y.delta,c)})[0];if(p&&p.should){S.cancelable&&S.preventDefault();return}if(!p){var h=(n.current.shards||[]).map(JS).filter(Boolean).filter(function(y){return y.contains(S.target)}),b=h.length>0?s(S,h[0]):!n.current.noIsolation;b&&S.cancelable&&S.preventDefault()}}},[]),i=Ue.useCallback(function(k,S,c,p){var h={name:k,delta:S,target:c,should:p,shadowParent:w2(c)};t.current.push(h),setTimeout(function(){t.current=t.current.filter(function(b){return b!==h})},1)},[]),d=Ue.useCallback(function(k){a.current=Gc(k),o.current=void 0},[]),m=Ue.useCallback(function(k){i(k.type,ZS(k),k.target,s(k,e.lockRef.current))},[]),f=Ue.useCallback(function(k){i(k.type,Gc(k),k.target,s(k,e.lockRef.current))},[]);Ue.useEffect(function(){return In.push(l),e.setCallbacks({onScrollCapture:m,onWheelCapture:m,onTouchMoveCapture:f}),document.addEventListener("wheel",u,nl),document.addEventListener("touchmove",u,nl),document.addEventListener("touchstart",d,nl),function(){In=In.filter(function(k){return k!==l}),document.removeEventListener("wheel",u,nl),document.removeEventListener("touchmove",u,nl),document.removeEventListener("touchstart",d,nl)}},[]);var g=e.removeScrollBar,L=e.inert;return Ue.createElement(Ue.Fragment,null,L?Ue.createElement(l,{styles:C2(r)}):null,g?Ue.createElement(rh,{noRelative:e.noRelative,gapMode:e.gapMode}):null)}function w2(e){for(var t=null;e!==null;)e instanceof ShadowRoot&&(t=e.host,e=e.host),e=e.parentNode;return t}var e0=Jp(Fc,$S);var t0=Vc.forwardRef(function(e,t){return Vc.createElement(mu,oa({},e,{ref:t,sideCar:e0}))});t0.classNames=mu.classNames;var sh=t0;var R2=function(e){if(typeof document>"u")return null;var t=Array.isArray(e)?e[0]:e;return t.ownerDocument.body},wn=new WeakMap,jc=new WeakMap,Xc={},uh=0,a0=function(e){return e&&(e.host||a0(e.parentNode))},A2=function(e,t){return t.map(function(a){if(e.contains(a))return a;var o=a0(a);return o&&e.contains(o)?o:(console.error("aria-hidden",a,"in not contained inside",e,". Doing nothing"),null)}).filter(function(a){return!!a})},T2=function(e,t,a,o){var r=A2(t,Array.isArray(e)?e:[e]);Xc[a]||(Xc[a]=new WeakMap);var l=Xc[a],n=[],s=new Set,u=new Set(r),i=function(m){!m||s.has(m)||(s.add(m),i(m.parentNode))};r.forEach(i);var d=function(m){!m||u.has(m)||Array.prototype.forEach.call(m.children,function(f){if(s.has(f))d(f);else try{var g=f.getAttribute(o),L=g!==null&&g!=="false",k=(wn.get(f)||0)+1,S=(l.get(f)||0)+1;wn.set(f,k),l.set(f,S),n.push(f),k===1&&L&&jc.set(f,!0),S===1&&f.setAttribute(a,"true"),L||f.setAttribute(o,"true")}catch(c){console.error("aria-hidden: cannot operate on ",f,c)}})};return d(t),s.clear(),uh++,function(){n.forEach(function(m){var f=wn.get(m)-1,g=l.get(m)-1;wn.set(m,f),l.set(m,g),f||(jc.has(m)||m.removeAttribute(o),jc.delete(m)),g||m.removeAttribute(a)}),uh--,uh||(wn=new WeakMap,wn=new WeakMap,jc=new WeakMap,Xc={})}},o0=function(e,t,a){a===void 0&&(a="data-aria-hidden");var o=Array.from(Array.isArray(e)?e:[e]),r=t||R2(e);return r?(o.push.apply(o,Array.from(r.querySelectorAll("[aria-live], script"))),T2(o,r,a,"aria-hidden")):function(){return null}};var vt=M(ae(),1);var Qc=M(ne(),1);function r0(e){let t=E2(e),a=vt.forwardRef((o,r)=>{let{children:l,...n}=o,s=vt.Children.toArray(l),u=s.find(M2);if(u){let i=u.props.children,d=s.map(m=>m===u?vt.Children.count(i)>1?vt.Children.only(null):vt.isValidElement(i)?i.props.children:null:m);return(0,Qc.jsx)(t,{...n,ref:r,children:vt.isValidElement(i)?vt.cloneElement(i,void 0,d):null})}return(0,Qc.jsx)(t,{...n,ref:r,children:l})});return a.displayName=`${e}.Slot`,a}function E2(e){let t=vt.forwardRef((a,o)=>{let{children:r,...l}=a;if(vt.isValidElement(r)){let n=B2(r),s=O2(l,r.props);return r.type!==vt.Fragment&&(s.ref=o?Qr(o,n):n),vt.cloneElement(r,s)}return vt.Children.count(r)>1?vt.Children.only(null):null});return t.displayName=`${e}.SlotClone`,t}var D2=Symbol("radix.slottable");function M2(e){return vt.isValidElement(e)&&typeof e.type=="function"&&"__radixId"in e.type&&e.type.__radixId===D2}function O2(e,t){let a={...t};for(let o in t){let r=e[o],l=t[o];/^on[A-Z]/.test(o)?r&&l?a[o]=(...s)=>{let u=l(...s);return r(...s),u}:r&&(a[o]=r):o==="style"?a[o]={...r,...l}:o==="className"&&(a[o]=[r,l].filter(Boolean).join(" "))}return{...e,...a}}function B2(e){let t=Object.getOwnPropertyDescriptor(e.props,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning;return a?e.ref:(t=Object.getOwnPropertyDescriptor(e,"ref")?.get,a=t&&"isReactWarning"in t&&t.isReactWarning,a?e.props.ref:e.props.ref||e.ref)}var Ie=M(ne(),1),Yc="Dialog",[l0,DN]=dS(Yc),[P2,Ga]=l0(Yc),n0=e=>{let{__scopeDialog:t,children:a,open:o,defaultOpen:r,onOpenChange:l,modal:n=!0}=e,s=De.useRef(null),u=De.useRef(null),[i,d]=mS({prop:o,defaultProp:r??!1,onChange:l,caller:Yc});return(0,Ie.jsx)(P2,{scope:t,triggerRef:s,contentRef:u,contentId:Bc(),titleId:Bc(),descriptionId:Bc(),open:i,onOpenChange:d,onOpenToggle:De.useCallback(()=>d(m=>!m),[d]),modal:n,children:a})};n0.displayName=Yc;var s0="DialogTrigger",N2=De.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Ga(s0,a),l=_a(t,r.triggerRef);return(0,Ie.jsx)(ka.button,{type:"button","aria-haspopup":"dialog","aria-expanded":r.open,"aria-controls":r.contentId,"data-state":dh(r.open),...o,ref:l,onClick:ao(e.onClick,r.onOpenToggle)})});N2.displayName=s0;var ih="DialogPortal",[U2,u0]=l0(ih,{forceMount:void 0}),i0=e=>{let{__scopeDialog:t,forceMount:a,children:o,container:r}=e,l=Ga(ih,t);return(0,Ie.jsx)(U2,{scope:t,forceMount:a,children:De.Children.map(o,n=>(0,Ie.jsx)(fu,{present:a||l.open,children:(0,Ie.jsx)(Xp,{asChild:!0,container:r,children:n})}))})};i0.displayName=ih;var Wc="DialogOverlay",c0=De.forwardRef((e,t)=>{let a=u0(Wc,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=Ga(Wc,e.__scopeDialog);return l.modal?(0,Ie.jsx)(fu,{present:o||l.open,children:(0,Ie.jsx)(z2,{...r,ref:t})}):null});c0.displayName=Wc;var q2=r0("DialogOverlay.RemoveScroll"),z2=De.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Ga(Wc,a);return(0,Ie.jsx)(sh,{as:q2,allowPinchZoom:!0,shards:[r.contentRef],children:(0,Ie.jsx)(ka.div,{"data-state":dh(r.open),...o,ref:t,style:{pointerEvents:"auto",...o.style}})})}),sl="DialogContent",d0=De.forwardRef((e,t)=>{let a=u0(sl,e.__scopeDialog),{forceMount:o=a.forceMount,...r}=e,l=Ga(sl,e.__scopeDialog);return(0,Ie.jsx)(fu,{present:o||l.open,children:l.modal?(0,Ie.jsx)(_2,{...r,ref:t}):(0,Ie.jsx)(H2,{...r,ref:t})})});d0.displayName=sl;var _2=De.forwardRef((e,t)=>{let a=Ga(sl,e.__scopeDialog),o=De.useRef(null),r=_a(t,a.contentRef,o);return De.useEffect(()=>{let l=o.current;if(l)return o0(l)},[]),(0,Ie.jsx)(f0,{...e,ref:r,trapFocus:a.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:ao(e.onCloseAutoFocus,l=>{l.preventDefault(),a.triggerRef.current?.focus()}),onPointerDownOutside:ao(e.onPointerDownOutside,l=>{let n=l.detail.originalEvent,s=n.button===0&&n.ctrlKey===!0;(n.button===2||s)&&l.preventDefault()}),onFocusOutside:ao(e.onFocusOutside,l=>l.preventDefault())})}),H2=De.forwardRef((e,t)=>{let a=Ga(sl,e.__scopeDialog),o=De.useRef(!1),r=De.useRef(!1);return(0,Ie.jsx)(f0,{...e,ref:t,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:l=>{e.onCloseAutoFocus?.(l),l.defaultPrevented||(o.current||a.triggerRef.current?.focus(),l.preventDefault()),o.current=!1,r.current=!1},onInteractOutside:l=>{e.onInteractOutside?.(l),l.defaultPrevented||(o.current=!0,l.detail.originalEvent.type==="pointerdown"&&(r.current=!0));let n=l.target;a.triggerRef.current?.contains(n)&&l.preventDefault(),l.detail.originalEvent.type==="focusin"&&r.current&&l.preventDefault()}})}),f0=De.forwardRef((e,t)=>{let{__scopeDialog:a,trapFocus:o,onOpenAutoFocus:r,onCloseAutoFocus:l,...n}=e,s=Ga(sl,a),u=De.useRef(null),i=_a(t,u);return NS(),(0,Ie.jsxs)(Ie.Fragment,{children:[(0,Ie.jsx)(jp,{asChild:!0,loop:!0,trapped:o,onMountAutoFocus:r,onUnmountAutoFocus:l,children:(0,Ie.jsx)(Fp,{role:"dialog",id:s.contentId,"aria-describedby":s.descriptionId,"aria-labelledby":s.titleId,"data-state":dh(s.open),...n,ref:i,onDismiss:()=>s.onOpenChange(!1)})}),(0,Ie.jsxs)(Ie.Fragment,{children:[(0,Ie.jsx)(F2,{titleId:s.titleId}),(0,Ie.jsx)(V2,{contentRef:u,descriptionId:s.descriptionId})]})]})}),ch="DialogTitle",m0=De.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Ga(ch,a);return(0,Ie.jsx)(ka.h2,{id:r.titleId,...o,ref:t})});m0.displayName=ch;var p0="DialogDescription",h0=De.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Ga(p0,a);return(0,Ie.jsx)(ka.p,{id:r.descriptionId,...o,ref:t})});h0.displayName=p0;var g0="DialogClose",k0=De.forwardRef((e,t)=>{let{__scopeDialog:a,...o}=e,r=Ga(g0,a);return(0,Ie.jsx)(ka.button,{type:"button",...o,ref:t,onClick:ao(e.onClick,()=>r.onOpenChange(!1))})});k0.displayName=g0;function dh(e){return e?"open":"closed"}var y0="DialogTitleWarning",[MN,v0]=cS(y0,{contentName:sl,titleName:ch,docsSlug:"dialog"}),F2=({titleId:e})=>{let t=v0(y0),a=`\`${t.contentName}\` requires a \`${t.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${t.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${t.docsSlug}`;return De.useEffect(()=>{e&&(document.getElementById(e)||console.error(a))},[a,e]),null},G2="DialogDescriptionWarning",V2=({contentRef:e,descriptionId:t})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${v0(G2).contentName}}.`;return De.useEffect(()=>{let r=e.current?.getAttribute("aria-describedby");t&&r&&(document.getElementById(t)||console.warn(o))},[o,e,t]),null},b0=n0;var x0=i0,S0=c0,L0=d0,C0=m0,I0=h0,w0=k0;var Xt=M(ne(),1);function pr({...e}){return(0,Xt.jsx)(b0,{"data-slot":"dialog",...e})}function X2({...e}){let t=ul.useContext(zs);return t?(0,Xt.jsx)(x0,{"data-slot":"dialog-portal",container:t,...e}):null}function Q2({children:e}){let t=ul.useContext(zs),[a,o]=ul.useState(!1);return ul.useEffect(()=>o(!0),[]),a&&t?(0,R0.createPortal)(e,t):null}function W2({className:e,...t}){return(0,Xt.jsx)(S0,{"data-slot":"dialog-overlay",className:it("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",e),...t})}function hr({className:e,children:t,showCloseButton:a=!0,singleContainer:o=!1,...r}){return(0,Xt.jsxs)(o?Q2:X2,{"data-slot":"dialog-portal",children:[(0,Xt.jsx)(W2,{}),(0,Xt.jsxs)(L0,{"data-slot":"dialog-content",className:it("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",e),...r,children:[t,a&&(0,Xt.jsxs)(w0,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Xt.jsx)(el,{}),(0,Xt.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function A0({className:e,...t}){return(0,Xt.jsx)("div",{"data-slot":"dialog-header",className:it("flex flex-col gap-2 text-center sm:text-left",e),...t})}function Rn({className:e,...t}){return(0,Xt.jsx)("div",{"data-slot":"dialog-footer",className:it("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",e),...t})}function gr({className:e,...t}){return(0,Xt.jsx)(C0,{"data-slot":"dialog-title",className:it("text-lg leading-none font-semibold",e),...t})}function kr({className:e,...t}){return(0,Xt.jsx)(I0,{"data-slot":"dialog-description",className:it("text-muted-foreground text-sm",e),...t})}var yr=M(ne(),1);function T0({title:e,updatedAt:t,actions:a}){return(0,yr.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,yr.jsxs)("div",{className:"flex items-center gap-3",children:[(0,yr.jsx)(dr,{"aria-hidden":"true",className:"size-7"}),(0,yr.jsxs)("div",{children:[(0,yr.jsx)("h1",{className:"text-xl font-semibold",children:e}),(0,yr.jsxs)("p",{className:"text-xs text-blue-100",children:["\u6570\u636E\u66F4\u65B0\u65F6\u95F4\uFF1A",t]})]})]}),a]})}var An="/api/inventory-management/stocktake";function fh(e,t,a){let o=new URLSearchParams({...e,id:t,variant:a,browse:"1"});return`${An}/photo?${o}`}async function E0(e,t,a,o,r){let l=new FormData;for(let[s,u]of Object.entries({...e,source:a,clientMutationId:o}))l.append(s,u);l.append("file",t);let{data:n}=await jt({url:`${An}/photo`,method:"POST",data:l,timeout:9e4,signal:r});if(typeof n?.id!="string"||!n.id||n.source!==a||typeof n.uploadedAt!="string"||!Number.isFinite(Date.parse(n.uploadedAt))||typeof n.uploadedBy!="string"||!n.uploadedBy)throw new Error("\u672A\u53D6\u5F97\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5");return n}async function gu(e,t){return(await jt({url:`${An}/${e}`,method:"GET",params:t,timeout:2e4})).data}async function il(e,t,a=2e4){return(await jt({url:`${An}/${e}`,method:"POST",data:t,timeout:a})).data}async function D0(e){let t=await jt({url:`${An}/people`,method:"GET",params:{query:e,limit:30},timeout:6e4});if(!Array.isArray(t.data))throw new Error("\u76D8\u70B9\u4EBA\u5458\u641C\u7D22\u8FD4\u56DE\u683C\u5F0F\u65E0\u6548");return t.data}var ku=e=>gu("overview",{month:e,browse:"1"});async function M0(e,t,a,o,r=!1){let{data:l}=await jt.get(`${An}/pending-quantities`,{params:{month:e,building:t,scope:a,browse:"1",...r&&{refresh:"1"}},signal:o,timeout:3e4});if(!Array.isArray(l?.rows)||!Number.isSafeInteger(l.unavailable))throw new Error("\u53F0\u8D26\u6570\u636E\u6682\u672A\u8BFB\u5230");return l}var O0=(e,t,a)=>gu("export",{month:e,building:t,scope:a});async function yu(e,t,a="sample"){let o=await gu("sheet",{browse:"1",month:e,building:t,scope:a});if(o===""||o===null)return null;if(!o||typeof o!="object"||!Array.isArray(o.lines))throw new Error("\u76D8\u70B9\u6E05\u5355\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");if(o.month!==e||o.building!==t||(o.scope??"sample")!==a)throw new Error("\u8FD4\u56DE\u7684\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u3001\u697C\u680B\u6216\u76D8\u70B9\u7C7B\u578B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u91CD\u8BD5");return o.scope?o:{...o,scope:a}}var B0=e=>il("generate",e);function P0(e){let t=e;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||t?.name==="TimeoutError"}async function N0(e){let t=await il("notify",e),a=["sent","completed","missing","pending","review","unavailable"];if(!Array.isArray(t?.results)||t.results.some(o=>!o||typeof o.building!="string"||!a.includes(o.status)||!Number.isSafeInteger(o.sent)||o.sent<0))throw new Error("\u901A\u77E5\u7ED3\u679C\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38\uFF0C\u8BF7\u91CD\u8BD5");return t}var Kc=e=>gu("bulk-status",{id:e.id,month:e.month,building:e.building});async function mh(e,t){let a=Date.now()+12e4;for(;;){if(t?.(e),e.status==="error")throw new Error(e.error||"\u6279\u91CF\u786E\u8BA4\u5931\u8D25\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u8BD5");if(e.status==="success"){let o=await yu(e.month,e.building,"review");if(!o)throw new Error("\u6279\u91CF\u786E\u8BA4\u7ED3\u679C\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u65B0\u67E5\u8BE2");return o}if(!["queued","running"].includes(e.status))throw new Error("\u6279\u91CF\u786E\u8BA4\u4EFB\u52A1\u8FD4\u56DE\u683C\u5F0F\u5F02\u5E38");if(Date.now()>=a)throw new Error("\u4EFB\u52A1\u4ECD\u5728\u540E\u53F0\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u67E5\u8BE2\u539F\u4EFB\u52A1\u7ED3\u679C");await new Promise(o=>setTimeout(o,2e3));try{e=await Kc(e)}catch{throw new Error("\u4EFB\u52A1\u7ED3\u679C\u67E5\u8BE2\u5931\u8D25\uFF0C\u539F\u4EFB\u52A1\u7EE7\u7EED\u5904\u7406\uFF0C\u8BF7\u4FDD\u7559\u8349\u7A3F\u5E76\u91CD\u65B0\u67E5\u8BE2")}}}async function U0(e,t){let a;try{a=await il("bulk-confirm",e)}catch(o){try{a=await Kc({...e,id:e.clientMutationId})}catch{throw o}}return"lines"in a&&Array.isArray(a.lines)?a:mh(a,t)}var q0=e=>il("bulk-undo",e),z0=(e,t,a)=>gu("sync-status",{month:e,building:t,scope:a}),_0=e=>il("retry-sync",e);async function H0(e,t){try{return await il(e,t,35e3)}catch(a){let o=a;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(o?.code||"")&&o?.name!=="TimeoutError"&&![502,503,504].includes(o?.response?.status||0))throw a;let r=await yu(t.month,t.building,t.scope).catch(()=>null),l=r?.lines.find(n=>n.inventory.recordId===t.recordId);if(r&&l?.version===t.expectedVersion+1&&l.sync?.clientMutationId===t.clientMutationId&&l.sync.version===l.version)return{line:l,sheetVersion:r.version};throw a}}var F0=e=>il("complete",e);function j0(e){return JSON.stringify([e.accountId||e.principalFingerprint||"",e.impersonation?.actorAccountId||"",e.authorizationVersion??null,e.role,e.purchaseBuilding,e.buildings||[],e.specialties||[],e.effectiveAuthorization||null,e.personalRules||[]])}var Y2="inventory-stocktake-drafts:v1:";function K2(e){let t=2166136261;for(let a=0;a<e.length;a++)t=Math.imul(t^e.charCodeAt(a),16777619);return(t>>>0).toString(16)}function Do(e){return!!(e&&typeof e=="object"&&!Array.isArray(e))}function ph(e){return!Do(e)||typeof e.quantity!="string"||e.quantity.length>100||typeof e.note!="string"||e.note.length>1e3||typeof e.dirty!="boolean"||e.baseVersion!==void 0&&(!Number.isSafeInteger(e.baseVersion)||e.baseVersion<0)||e.quantityUnit!==void 0&&typeof e.quantityUnit!="string"||e.person!==null&&(!Do(e.person)||typeof e.person.recordId!="string"||typeof e.person.openId!="string"||typeof e.person.name!="string")?!1:e.retry===null||Do(e.retry)&&typeof e.retry.signature=="string"&&Do(e.retry.request)&&typeof e.retry.request.clientMutationId=="string"&&!!e.retry.request.clientMutationId}function G0(e,t){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(e))return!1;if(!t.retry)return!0;try{let[a,o]=JSON.parse(t.retry.signature),{clientMutationId:r,...l}=t.retry.request;return["draft","confirm","refresh-line"].includes(a)&&JSON.stringify(o)===JSON.stringify(l)&&e===`${l.scope||"sample"}:${l.month}:${l.building}:${l.recordId}`}catch{return!1}}function V0(e,t){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(e)||!Do(t))return!1;if(t.retry!==null){if(!Do(t.retry)||!Do(t.retry.request)||typeof t.retry.signature!="string")return!1;let{clientMutationId:a,...o}=t.retry.request;if(typeof a!="string"||!a||!Number.isSafeInteger(o.expectedVersion)||!Array.isArray(o.lines)||!o.lines.length||o.scope!=="review"||e!==`bulk:review:${o.month}:${o.building}`||JSON.stringify(o)!==t.retry.signature)return!1}return t.accepted!==null&&(!Do(t.accepted)||typeof t.accepted.id!="string"||!t.accepted.id||e!==`bulk:review:${t.accepted.month}:${t.accepted.building}`||!["queued","running","success","error"].includes(t.accepted.status))?!1:!!(t.retry||t.accepted)}var at=class extends Map{constructor(a,o){super();no(this,"errors",new Map);no(this,"blocked",new Map);no(this,"tasks",new Map);no(this,"owner");no(this,"permission");no(this,"prefix");no(this,"storage");no(this,"hasIdentity");this.hasIdentity=!!(a.accountId||a.principalFingerprint),this.owner=JSON.stringify([a.accountId||a.principalFingerprint||"",a.impersonation?.actorAccountId||""]),this.permission=JSON.stringify([a.authorizationVersion??null,a.role,a.purchaseBuilding,a.buildings||[],a.specialties||[],a.effectiveAuthorization||null,a.personalRules||[]]);let r=Y2+encodeURIComponent(this.owner)+":";this.prefix=r+K2(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!a.accountId&&!a.principalFingerprint))try{for(let l=0;l<this.storage.length;l++){let n=this.storage.key(l);if(n?.startsWith(r))try{let s=JSON.parse(this.storage.getItem(n)||"null");if(!Do(s)||s.version!==1||s.owner!==this.owner||typeof s.key!="string")throw new Error("invalid");if(s.permission!==this.permission){this.blocked.set(s.key,[...this.blocked.get(s.key)||[],n]);continue}if(n!==this.prefix+encodeURIComponent(s.key))throw new Error("invalid");if(s.key.startsWith("bulk:")&&V0(s.key,s.value))this.tasks.set(s.key,s.value);else if(ph(s.value)&&G0(s.key,s.value))super.set(s.key,s.value);else throw new Error("invalid")}catch{this.errors.set("*","\u76D8\u70B9\u6062\u590D\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\u540E\u7EE7\u7EED")}}}catch{this.errors.set("*","\u672C\u6D4F\u89C8\u5668\u6682\u4E0D\u80FD\u8BFB\u53D6\u76D8\u70B9\u8349\u7A3F\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u540E\u91CD\u8BD5")}}issue(a){return this.errors.get("*")||this.errors.get(a)||(this.blocked.has(a)?"\u8BE5\u6761\u76D8\u70B9\u6709\u6743\u9650\u53D8\u66F4\u524D\u7684\u672A\u5B8C\u6210\u8BF7\u6C42\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\u6838\u5BF9\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559":"")}recoveryBlocked(a){return this.errors.has("*")||this.blocked.has(a)}write(a,o){if(!this.recoveryBlocked(a))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let r=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:a,value:o});if(r.length>2e6)throw new Error("too large");let l=this.prefix+encodeURIComponent(a);if(this.storage.setItem(l,r),this.storage.getItem(l)!==r)throw new Error("readback");this.errors.delete(a)}catch{this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u672A\u80FD\u5B89\u5168\u4FDD\u5B58\u5230\u6D4F\u89C8\u5668\uFF0C\u8BF7\u4FDD\u7559\u9875\u9762\u5E76\u91CD\u8BD5\uFF1B\u672C\u6B21\u4E0D\u4F1A\u63D0\u4EA4")}}set(a,o){return!ph(o)||!G0(a,o)?(this.errors.set(a,"\u76D8\u70B9\u8349\u7A3F\u683C\u5F0F\u65E0\u6548\uFF0C\u672A\u63D0\u4EA4"),this):(this.write(a,o),super.set(a,o),this)}delete(a){if(this.recoveryBlocked(a))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(a);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(a)}catch{return this.errors.set(a,"\u672C\u5730\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),!1}return super.delete(a)}canDiscardObsoleteDraft(a){let o=this.blocked.get(a);if(!o?.length||!this.storage||this.errors.has("*")||a.startsWith("bulk:"))return!1;try{return o.every(r=>{let l=JSON.parse(this.storage.getItem(r)||"null");return l?.owner===this.owner&&l.key===a&&ph(l.value)&&l.value.retry===null})}catch{return!1}}discardObsoleteDraft(a){if(!this.canDiscardObsoleteDraft(a))return!1;try{for(let o of this.blocked.get(a)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(a),this.errors.delete(a),!0}catch{return!1}}clearConfirmed(a){try{for(let o of this.blocked.get(a)||[])this.storage?.removeItem(o);this.blocked.delete(a)}catch{this.errors.set(a,"\u5DF2\u786E\u8BA4\u7ED3\u679C\u7684\u65E7\u6062\u590D\u8BB0\u5F55\u6E05\u7406\u5931\u8D25\uFF0C\u8BF7\u5237\u65B0\u6838\u5BF9");return}this.delete(a)}saveTask(a,o){if(!V0(a,o)){this.errors.set(a,"\u539F\u6279\u91CF\u76D8\u70B9\u8BF7\u6C42\u683C\u5F0F\u65E0\u6CD5\u6838\u9A8C\uFF0C\u5DF2\u4FDD\u7559\u539F\u8BB0\u5F55");return}this.write(a,o),this.tasks.set(a,o)}readTask(a){return this.issue(a)?null:this.tasks.get(a)||null}deleteTask(a){this.delete(a),this.tasks.delete(a)}assertSaved(a){let o=this.issue(a);if(o)throw new Error(o);if(!this.storage)throw new Error("\u76D8\u70B9\u8BF7\u6C42\u65E0\u6CD5\u5B89\u5168\u4FDD\u5B58\uFF0C\u672C\u6B21\u672A\u63D0\u4EA4")}};function X0(e,t,a,o){return a||{signature:JSON.stringify([e,t]),request:{...t,clientMutationId:o()}}}function Q0(e,t,a,o){if(a.status==="confirmed"){e instanceof at?e.clearConfirmed(t):e.delete(t);return}let r=Ou(a,o);r?e.set(t,{...o,baseVersion:a.version,quantityUnit:a.inventory.unit,dirty:r,retry:null}):e.delete(t)}function W0(e,t,a){return!a||e.get(t)?.retry||e instanceof at&&e.recoveryBlocked(t)?!1:(e.delete(t),!e.has(t)&&!(e instanceof at&&e.issue(t)))}var dt=M(ae(),1);function Z2(e){return e?.status==="error"&&e.error==="\u5386\u53F2\u56DE\u6267\u5F85\u6838\u5BF9\uFF0C\u672A\u52A0\u5165\u706F\u5854\u540C\u6B65\u961F\u5217"}function Y0(e){return Z2(e.sync)?"historical":e.sync?.version===e.version?e.sync.status:"pending"}var ya=M(ae(),1);var Va=M(ne(),1);function Zc({value:e,onChange:t,search:a,disabled:o,label:r}){let[l,n]=(0,ya.useState)(""),[s,u]=(0,ya.useState)([]),[i,d]=(0,ya.useState)("idle"),[m,f]=(0,ya.useState)(!1),[g,L]=(0,ya.useState)(0),k=(0,ya.useRef)(0),S=(0,ya.useId)();return(0,ya.useEffect)(()=>{e&&(n(""),f(!1))},[e]),(0,ya.useEffect)(()=>{let c=++k.current;if(!m||e||!l.trim()){d("idle");return}d("loading"),u([]);let p=window.setTimeout(()=>{a(l.trim()).then(h=>{k.current===c&&(u(h),d("ready"))}).catch(()=>{k.current===c&&d("error")})},180);return()=>{window.clearTimeout(p),k.current===c&&k.current++}},[l,m,e,a,g]),(0,Va.jsxs)("div",{className:"stocktake-person",onBlur:c=>{c.currentTarget.contains(c.relatedTarget)||f(!1)},children:[(0,Va.jsx)(Ha,{"aria-label":r,role:"combobox","aria-expanded":m&&!e&&!!l.trim(),"aria-controls":S,"aria-autocomplete":"list",value:e?.name??l,disabled:o,placeholder:"\u59D3\u540D / \u5DE5\u53F7",autoComplete:"off",onFocus:()=>f(!0),onKeyDown:c=>{c.key==="Escape"&&f(!1)},onChange:c=>{k.current++,n(c.target.value),f(!0),t(null)}}),m&&!e&&l.trim()&&(0,Va.jsxs)("div",{id:S,className:"stocktake-person-results",role:"listbox","aria-label":"\u5728\u804C\u5458\u5DE5",children:[i==="loading"&&(0,Va.jsx)("p",{role:"status",children:"\u67E5\u627E\u4E2D\u2026"}),i==="error"&&(0,Va.jsx)("button",{type:"button",onClick:()=>L(c=>c+1),children:"\u641C\u7D22\u5931\u8D25\uFF0C\u91CD\u8BD5"}),i==="ready"&&(s.length?s.map(c=>(0,Va.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{k.current++,t(c),n(""),f(!1)},children:[(0,Va.jsx)("span",{children:c.name}),(0,Va.jsx)("small",{children:[c.employeeNo,c.building,c.position].filter(Boolean).join(" \xB7 ")})]},`${c.recordId}:${c.openId}`)):(0,Va.jsx)("p",{children:"\u65E0\u5339\u914D\u5728\u804C\u5458\u5DE5"}))]})]})}var It=M(ae(),1);var ie=M(ne(),1),hh="image/jpeg,image/png,image/webp",J2={camera:"\u62CD\u7167\u5165\u53E3",album:"\u76F8\u518C\u6216\u6587\u4EF6",paste:"\u526A\u8D34\u677F",drop:"\u62D6\u653E"};function $2(e){let t=e;return t?.response?.status===400&&t.response.data?.detail==="Bad Request"?"\u7167\u7247\u8BF7\u6C42\u683C\u5F0F\u672A\u88AB\u63A5\u6536\uFF0C\u8BF7\u91CD\u65B0\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes(t?.code||"")||[502,504].includes(t?.response?.status||0)?"\u6682\u672A\u6536\u5230\u7167\u7247\u4FDD\u5B58\u56DE\u6267\uFF0C\u53EF\u70B9\u51FB\u91CD\u8BD5\u4E0A\u4F20\u3002":$e(e)}function J0({target:e,name:t,photos:a=[],canUpload:o,onBusy:r,onPhotoSaved:l,children:n}){let s=(0,It.useRef)(null),u=(0,It.useRef)(null),i=(0,It.useRef)(null),[d,m]=(0,It.useState)(!1),[f,g]=(0,It.useState)(!1),[L,k]=(0,It.useState)([]),[S,c]=(0,It.useState)(""),[p,h]=(0,It.useState)(""),[b,y]=(0,It.useState)(null),R=a.length>=6,I=R?`\u5DF2\u8FBE\u5230\u6BCF\u6761 ${6} \u5F20\u7167\u7247\u4E0A\u9650`:void 0,w=!o||d||R||L.length>0;(0,It.useEffect)(()=>()=>i.current?.abort(),[]);async function B(z){if(!o||i.current||!z.length)return;let $=new AbortController;i.current=$,m(!0),c(""),h(""),k([]),r(!0);let J=0;try{for(;J<z.length;J++){let X=z[J],qe=await E0(e,X.file,X.source,X.id,$.signal);l(e,qe)}h(`\u5DF2\u4FDD\u5B58 ${z.length} \u5F20`)}catch(X){$.signal.aborted||(k(z.slice(J)),c(`${z[J].file.name}\uFF1A${$2(X)}`))}finally{i.current=null,m(!1),r(!1)}}function O(z,$){if(!z.length||w||i.current)return;if(h(""),z.length+a.length>6){c(`\u6BCF\u6761\u8BB0\u5F55\u6700\u591A ${6} \u5F20\uFF0C\u8FD8\u53EF\u6DFB\u52A0 ${6-a.length} \u5F20\u3002`);return}let J=z.find(X=>!hh.split(",").includes(X.type)||!X.size||X.size>10485760);if(J){c(`${J.name}\uFF1A\u8BF7\u9009\u62E9 JPEG\u3001PNG \u6216 WebP \u56FE\u7247\uFF0C\u6BCF\u5F20\u4E0D\u8D85\u8FC7 ${10485760/1024/1024} MB\u3002`);return}B(z.map(X=>({file:X,source:$,id:Da()})))}function _(z){if(!z.currentTarget.contains(z.target))return;let $=Array.from(z.clipboardData.files),J=$.length?$:Array.from(z.clipboardData.items).filter(X=>X.kind==="file").map(X=>X.getAsFile()).filter(X=>X!==null);J.length&&!w&&(z.preventDefault(),O(J,"paste"))}function ee(z){z.dataTransfer.types.includes("Files")&&(z.preventDefault(),g(!1),z.currentTarget.contains(z.target)&&O(Array.from(z.dataTransfer.files),"drop"))}return(0,ie.jsxs)("article",{className:`stocktake-row stocktake-photo-row${f?" is-dragging":""}`,"aria-label":`${t}\u76D8\u70B9`,tabIndex:o?0:void 0,onPaste:_,onDrop:ee,onDragOver:z=>{!z.dataTransfer.types.includes("Files")||!z.currentTarget.contains(z.target)||(z.preventDefault(),z.dataTransfer.dropEffect=w?"none":"copy",w||g(!0))},onDragLeave:z=>{(!(z.relatedTarget instanceof Node)||!z.currentTarget.contains(z.relatedTarget))&&g(!1)},children:[n(o&&(0,ie.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247\u4E0A\u4F20`,title:I,children:[(0,ie.jsx)("input",{ref:s,type:"file",hidden:!0,accept:hh,capture:"environment",disabled:w,"aria-label":`\u62CD\u6444${t}\u6838\u9A8C\u7167\u7247`,onChange:z=>{let $=Array.from(z.target.files||[]);z.target.value="",O($,"camera")}}),(0,ie.jsx)("input",{ref:u,type:"file",hidden:!0,accept:hh,multiple:!0,disabled:w,"aria-label":`\u9009\u62E9${t}\u6838\u9A8C\u7167\u7247`,onChange:z=>{let $=Array.from(z.target.files||[]);z.target.value="",O($,"album")}}),L.length>0?(0,ie.jsxs)(ie.Fragment,{children:[(0,ie.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u91CD\u8BD5\u4E0A\u4F20",title:"\u91CD\u8BD5\u4E0A\u4F20",onClick:()=>void B(L),children:(0,ie.jsx)(cu,{})}),(0,ie.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u53D6\u6D88\u91CD\u8BD5",title:"\u53D6\u6D88\u91CD\u8BD5",onClick:()=>{k([]),c("")},children:(0,ie.jsx)(el,{})})]}):(0,ie.jsxs)(ie.Fragment,{children:[(0,ie.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"\u62CD\u7167","aria-description":I,title:I||"\u62CD\u6444\u6838\u9A8C\u7167\u7247",disabled:w,onClick:()=>s.current?.click(),children:d?(0,ie.jsx)(qt,{className:"animate-spin","aria-hidden":"true"}):(0,ie.jsx)(ru,{"aria-hidden":"true"})}),(0,ie.jsx)(Z,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"\u9009\u62E9\u76F8\u518C","aria-description":I,title:I||"\u4ECE\u76F8\u518C\u6216\u6587\u4EF6\u9009\u62E9\u7167\u7247",disabled:w,onClick:()=>u.current?.click(),children:(0,ie.jsx)(su,{"aria-hidden":"true"})})]}),(0,ie.jsx)("span",{role:"status",className:"sr-only",children:d?"\u4FDD\u5B58\u7167\u7247\u4E2D":p})]}),a.length>0&&(0,ie.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${t}\u6838\u9A8C\u7167\u7247`,children:a.map((z,$)=>(0,ie.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`\u67E5\u770B${t}\u7B2C ${$+1} \u5F20\u6838\u9A8C\u7167\u7247`,onClick:()=>y(z),children:[(0,ie.jsx)(Z0,{url:fh(e,z.id,"thumbnail"),thumbnail:!0}),$===0&&a.length>1&&(0,ie.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:a.length})]},z.id))})),S&&(0,ie.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:S}),b&&(0,ie.jsx)(pr,{open:!0,onOpenChange:z=>{z||y(null)},children:(0,ie.jsxs)(hr,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,ie.jsxs)(A0,{children:[(0,ie.jsxs)(gr,{children:[t," \xB7 \u6838\u9A8C\u7167\u7247"]}),(0,ie.jsxs)(kr,{children:[J2[b.source]," \xB7 ",b.uploadedBy," \xB7 \u767B\u8BB0\u4E8E ",new Date(b.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,ie.jsx)(Z0,{url:fh(e,b.id,"original")})]})})]})}function Z0({url:e,thumbnail:t=!1}){let a=(0,It.useContext)(qs)?.stocktakeImpersonating,[o,r]=(0,It.useState)(!1),[l,n]=(0,It.useState)();if((0,It.useEffect)(()=>{if(!a||o)return;let u=new AbortController,i="";return jt.get(e,{responseType:"blob",signal:u.signal}).then(({data:d})=>{u.signal.aborted||(i=URL.createObjectURL(d),n({url:e,src:i}))}).catch(()=>{u.signal.aborted||r(!0)}),()=>{u.abort(),i&&URL.revokeObjectURL(i)}},[o,a,e]),o)return t?(0,ie.jsx)(nu,{"aria-hidden":"true"}):(0,ie.jsxs)("div",{className:"stocktake-evidence-status",children:["\u7167\u7247\u52A0\u8F7D\u5931\u8D25 ",(0,ie.jsx)(Z,{variant:"outline",onClick:()=>{n(void 0),r(!1)},children:"\u91CD\u65B0\u52A0\u8F7D"})]});let s=a?l?.url===e?l.src:"":e;return s?(0,ie.jsx)("img",{src:s,alt:t?"":"\u5E26\u6C34\u5370\u7684\u76D8\u70B9\u6838\u9A8C\u7167\u7247",loading:t?"lazy":void 0,decoding:"async",onError:()=>r(!0),className:t?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,ie.jsx)(qt,{className:"animate-spin","aria-label":"\u6B63\u5728\u8BFB\u53D6\u7167\u7247"})}var W=M(ne(),1),$0=(0,dt.memo)(function({line:t,inventoryIssue:a,month:o,scope:r="sample",readOnly:l,syncState:n,syncWorkerEnabled:s,searchPeople:u,onSaved:i,onPhotoSaved:d,onBusy:m,drafts:f}){let g=n??Y0(t),L=sr(),k=to(L,"update",t.inventory),S=to(L,"confirm",t.inventory),c=`${r}:${o}:${t.inventory.building}:${t.inventory.recordId}`,p=(0,dt.useId)(),h=t.status==="confirmed"||l||!k&&!S?void 0:f.get(c),b=t.inventory.unit,y=h&&!h.retry&&Vh(t,h)?{...h,baseVersion:t.version,quantityUnit:b,quantity:""}:h,[R,I]=(0,dt.useState)(y?.quantity??(t.actualQuantity===null?"":String(t.actualQuantity))),[w,B]=(0,dt.useState)(y?y.person:t.confirmer),[O,_]=(0,dt.useState)(!1),[ee,z]=(0,dt.useState)(y?.note??t.note),[,$]=(0,dt.useState)(0),[J,X]=(0,dt.useState)(y?.retry?"error":"ready"),[qe,H]=(0,dt.useState)(null),[_t,pe]=(0,dt.useState)(y?.retry?"\u4E0A\u6B21\u4FDD\u5B58\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u4F7F\u7528\u539F\u8BF7\u6C42\u91CD\u8BD5\u3002":""),j=Ou(t,{quantity:R,person:w,note:ee}),Ve=(0,dt.useRef)(!1),Y=(0,dt.useRef)(y?.retry??null),[ye,he]=(0,dt.useState)(t.version);ye!==t.version&&(he(t.version),!y&&!Y.current&&(I(t.actualQuantity===null?"":String(t.actualQuantity)),B(t.confirmer),z(t.note))),(0,dt.useEffect)(()=>{if(l||!k&&!S)return;if(!j&&!Y.current){f.delete(c);return}f.set(c,{baseVersion:y?.baseVersion??t.version,quantityUnit:Y.current?y?.quantityUnit:b,quantity:R,person:w,note:ee,dirty:j,retry:Y.current});let Te=f instanceof at?f.issue(c):"";Te&&(pe(Te),X("error"))},[f,c,R,w,ee,j,b,l,k,S]),(0,dt.useEffect)(()=>{t.status==="confirmed"&&(I(String(t.actualQuantity)),B(t.confirmer),z(t.note),f instanceof at?f.clearConfirmed(c):f.delete(c))},[t.status,t.actualQuantity,t.confirmer,t.note,f,c]);let F=!!Y.current,V;try{V=Y.current?JSON.parse(Y.current.signature)[0]:void 0}catch{}let ze=f instanceof at?f.issue(c):"",ft=r==="review"&&f instanceof at&&!!f.readTask(`bulk:review:${o}:${t.inventory.building}`),Ht=y?.baseVersion!==void 0&&y.baseVersion!==t.version&&!F,mt=O||!!ft||l||!k&&!S||t.status==="confirmed"||J==="submitting"||f instanceof at&&f.recoveryBlocked(c)||Ht,Re=!l&&(k||S)&&!ft&&!F&&J!=="submitting"&&!(f instanceof at&&f.recoveryBlocked(c)),Qt=!!ft||F||Ht||!!ze||l||!k&&!S||t.status==="confirmed"||J==="submitting",pt=R.trim()&&Number.isFinite(Number(R))?Math.round((Number(R)-t.inventory.quantity)*1e3)/1e3:null,de=()=>{X("ready"),pe("")};async function G(Te){if(Ve.current||mt||Y.current&&V!==Te)return;let Xe=!!Y.current;if(Te==="confirm"?!S:!k)return;let Me;try{if(Me=Y.current?Y.current.request.actualQuantity:Xh(R),Te==="confirm"&&!Y.current){if(Me===null)throw new Error("\u8BF7\u586B\u5199\u5B9E\u9645\u6570\u91CF");if(!w)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");if(pt!==0&&!ee.trim())throw new Error("\u8BF7\u586B\u5199\u5DEE\u5F02\u8BF4\u660E")}}catch(_e){X("error"),pe($e(_e));return}let Je={scope:r,month:o,building:t.inventory.building,recordId:t.inventory.recordId,expectedVersion:t.version,...Te==="confirm"?{expectedBookQuantity:t.inventory.quantity}:{},actualQuantity:Me,confirmer:w,note:ee};Y.current=X0(Te,Je,Y.current,()=>Da()),f.set(c,{quantityUnit:Xe?y?.quantityUnit:b,quantity:R,person:w,note:ee,dirty:j,retry:Y.current});try{f instanceof at&&f.assertSaved(c)}catch(_e){Xe||(Y.current=null,f.set(c,{baseVersion:t.version,quantityUnit:b,quantity:R,person:w,note:ee,dirty:j,retry:null})),X("error"),pe($e(_e));return}Ve.current=!0,X("submitting"),H(Te),pe(""),m(t.inventory.recordId,!0);try{let _e=await H0(Te,Y.current.request);Y.current=null,Q0(f,c,_e.line,{quantity:_e.line.inventory.unit===b?R:"",person:w,note:ee}),i(_e.line,_e.sheetVersion);let ra=f instanceof at?f.issue(c):"";pe(ra),X(ra?"error":"success")}catch(_e){let ra=_e?.response?.status;!Xe&&ra&&[400,403,404,409,422].includes(ra)&&(Y.current=null,f.set(c,{baseVersion:t.version,quantityUnit:b,quantity:R,person:w,note:ee,dirty:j,retry:null})),X("error"),pe($e(_e))}finally{Ve.current=!1,H(null),m(t.inventory.recordId,!1)}}let xt=(Te,Xe)=>(0,W.jsxs)(W.Fragment,{children:[(0,W.jsxs)("div",{className:"stocktake-item",children:[(0,W.jsx)("strong",{title:t.inventory.name,children:t.inventory.name}),(0,W.jsx)("small",{children:[t.inventory.sku,t.inventory.specification,t.inventory.specialty||"\u672A\u586B\u4E13\u4E1A"].filter(Boolean).join(" \xB7 ")}),(0,W.jsx)("span",{className:"stocktake-mobile-location",children:t.inventory.location}),Xe]}),(0,W.jsx)("span",{className:"stocktake-location",children:t.inventory.location||"\u2014"}),(0,W.jsx)("div",{className:"stocktake-reasons",children:t.reasons.map(Me=>(0,W.jsx)(ol,{variant:"outline",className:Me==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:Me==="random"?"\u62BD\u67E5":"\u53D8\u52A8"},Me))}),(0,W.jsxs)("div",{className:"stocktake-number",children:[(0,W.jsx)("span",{className:"stocktake-mobile-label",children:"\u53F0\u8D26"}),a?(0,W.jsx)("small",{title:"\u8BF7\u6838\u5BF9\u5E93\u5B58\u53F0\u8D26",children:a}):t.inventory.quantity,(0,W.jsx)("small",{children:t.inventory.unit})]}),(0,W.jsxs)("div",{className:"stocktake-actual",children:[(0,W.jsxs)("label",{children:[(0,W.jsx)("span",{className:"stocktake-mobile-label",children:"\u5B9E\u76D8"}),t.quantityReviewRequired&&(0,W.jsxs)("small",{children:["\u5355\u4F4D\u5DF2\u53D8\u66F4\uFF0C\u8BF7\u6309",b||"\u65B0\u5355\u4F4D","\u91CD\u65B0\u586B\u5199\u6570\u91CF"]}),(0,W.jsx)(Ha,{"aria-label":`${t.inventory.name}\u5B9E\u9645\u6570\u91CF`,inputMode:"decimal",value:R,placeholder:"\u6570\u91CF",disabled:Qt,onChange:Me=>{I(Me.target.value),de()}})]}),Te]}),(0,W.jsxs)("div",{className:`stocktake-number ${pt?"stocktake-difference":""}`,children:[(0,W.jsx)("span",{className:"stocktake-mobile-label",children:"\u5DEE\u5F02"}),pt===null?"\u2014":pt>0?`+${pt}`:pt]}),(0,W.jsxs)("div",{className:"stocktake-confirmer",children:[(0,W.jsx)("span",{className:"stocktake-mobile-label",children:"\u786E\u8BA4\u4EBA"}),t.status==="confirmed"?(0,W.jsxs)("span",{children:[t.confirmer?.name,(0,W.jsx)("small",{className:"stocktake-confirmed-time",children:t.confirmedAt?new Date(t.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,W.jsx)(Zc,{label:`${t.inventory.name}\u786E\u8BA4\u4EBA`,value:w,disabled:Qt,search:u,onChange:Me=>{B(Me),de()}})]}),(0,W.jsx)("div",{className:"stocktake-row-actions",children:t.status==="confirmed"?s&&g==="error"?(0,W.jsx)(ol,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"\u5DF2\u786E\u8BA4 \xB7 \u7ED3\u679C\u5F85\u6838\u5BF9"}):s&&(g==="pending"||g==="syncing")?(0,W.jsx)(ol,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"\u5DF2\u786E\u8BA4 \xB7 \u540E\u53F0\u540C\u6B65\u4E2D"}):(0,W.jsx)(ol,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"\u5DF2\u786E\u8BA4"}):(0,W.jsxs)(W.Fragment,{children:[k&&(0,W.jsx)(Z,{size:"sm",variant:"ghost",disabled:mt||!k||F&&V!=="draft",onClick:()=>void G("draft"),children:J==="submitting"&&qe==="draft"?"\u6682\u5B58\u4E2D":F&&V==="draft"?"\u6838\u5BF9\u539F\u6682\u5B58":"\u6682\u5B58"}),S&&(0,W.jsx)(Z,{size:"sm",disabled:mt||!S||F&&V!=="confirm",onClick:()=>void G("confirm"),children:J==="submitting"&&qe==="confirm"?"\u786E\u8BA4\u4E2D":F&&V==="confirm"?"\u6838\u5BF9\u539F\u786E\u8BA4":"\u786E\u8BA4"})]})}),(ee.length>0||pt!==null&&pt!==0)&&(0,W.jsxs)("label",{className:"stocktake-line-note",children:[(0,W.jsx)("span",{children:"\u5DEE\u5F02\u8BF4\u660E"}),(0,W.jsx)(Ha,{"aria-label":`${t.inventory.name}\u5DEE\u5F02\u8BF4\u660E`,value:ee,disabled:Qt,maxLength:1e3,onChange:Me=>{z(Me.target.value),de()}})]}),ft&&(0,W.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"\u672C\u697C\u6279\u91CF\u8BF7\u6C42\u7ED3\u679C\u5F85\u6838\u5BF9\uFF0C\u8BF7\u6253\u5F00\u6279\u91CF\u786E\u8BA4\u67E5\u8BE2\u539F\u4EFB\u52A1\u3002"}),F&&V==="refresh-line"&&(0,W.jsx)(Z,{size:"sm",variant:"outline",disabled:mt||!k,onClick:()=>void G("refresh-line"),children:"\u6838\u5BF9\u539F\u53F0\u8D26\u5237\u65B0"}),ze&&(0,W.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[ze,f instanceof at&&f.canDiscardObsoleteDraft(c)&&(0,W.jsx)(Z,{size:"sm",variant:"outline",disabled:l||!k&&!S||!!ft||F||J==="submitting",onClick:()=>{if(!(l||!k&&!S||ft||F||J==="submitting")){if(!f.discardObsoleteDraft(c)){pe("\u65E7\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),X("error");return}I(t.actualQuantity===null?"":String(t.actualQuantity)),B(t.confirmer),z(t.note),pe(""),X("ready"),$(Me=>Me+1)}},children:"\u653E\u5F03\u65E7\u8349\u7A3F\uFF0C\u91CD\u65B0\u6838\u5BF9"})]}),Ht&&(0,W.jsxs)("div",{role:"alert",children:["\u670D\u52A1\u5668\u76D8\u70B9\u6570\u636E\u5DF2\u66F4\u65B0\uFF0C\u539F\u8349\u7A3F\u5DF2\u4FDD\u7559\u3002",(0,W.jsx)(Z,{variant:"outline",size:"sm",disabled:!Re,onClick:()=>{if(!W0(f,c,Re)){pe("\u539F\u8349\u7A3F\u672A\u80FD\u6E05\u7406\uFF0C\u5185\u5BB9\u5DF2\u4FDD\u7559\uFF0C\u8BF7\u91CD\u8BD5"),X("error");return}I(t.actualQuantity===null?"":String(t.actualQuantity)),B(t.confirmer),z(t.note),pe(""),X("ready")},children:"\u4F7F\u7528\u670D\u52A1\u5668\u6700\u65B0\u6570\u636E"})]}),(j||J==="error"||J==="success")&&t.status!=="confirmed"&&(0,W.jsx)("div",{className:"stocktake-line-feedback",role:J==="error"?"alert":"status",children:J==="error"?(0,W.jsxs)(W.Fragment,{children:[(0,W.jsx)("span",{children:_t}),k&&!F&&_t.includes("\u5E93\u5B58\u5DF2\u53D8\u5316")&&(0,W.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>void G("refresh-line"),children:"\u66F4\u65B0\u53F0\u8D26\u6570\u91CF"})]}):J==="success"&&!j?"\u8349\u7A3F\u5DF2\u4FDD\u5B58":j?"\u672A\u4FDD\u5B58":null})]});return(0,W.jsx)(J0,{target:{month:o,building:t.inventory.building,recordId:t.inventory.recordId,scope:r},name:t.inventory.name,photos:t.photos,canUpload:!Qt&&k,onBusy:Te=>{_(Te),m(`photo:${c}:${p}`,Te)},onPhotoSaved:d,children:xt})});var vr=M(ne(),1);function eL({month:e,onChange:t,label:a,disabled:o=!1}){let r=Du();return(0,vr.jsxs)("div",{role:"group","aria-label":`${a}\u5207\u6362`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,vr.jsx)(Z,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0A\u4E2A\u6708`,disabled:o||e<="2000-01",onClick:()=>t(pd(e,-1)),children:(0,vr.jsx)(Jr,{})}),(0,vr.jsx)(Ha,{"aria-label":a,type:"month",value:e,min:"2000-01",max:r,disabled:o,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:l=>{let n=l.target.value;n&&Mu(n,r)===n&&t(n)}}),(0,vr.jsx)(Z,{variant:"ghost",size:"icon-sm","aria-label":`${a}\u4E0B\u4E2A\u6708`,disabled:o||e>=r,onClick:()=>t(pd(e,1)),children:(0,vr.jsx)($r,{})})]})}var Pa=M(ae(),1);var be=M(ne(),1);function tL({open:e,onOpenChange:t,sheet:a,pending:o,currentMatches:r,profession:l,search:n,drafts:s,searchPeople:u,onSubmitting:i,onSaved:d,onAccepted:m}){let f=s instanceof at?s:null,g=`bulk:review:${a.month}:${a.building}`,L=f?.readTask(g),k=L?.retry?.request,S=!L||!!(k&&k.month===a.month&&k.building===a.building&&k.scope==="review"&&typeof k.clientMutationId=="string"&&Array.isArray(k.lines)||!k&&L.accepted?.month===a.month&&L.accepted?.building===a.building&&typeof L.accepted?.id=="string"),[c,p]=(0,Pa.useState)(S&&k?.confirmer||null),[h,b]=(0,Pa.useState)("ready"),[y,R]=(0,Pa.useState)(""),[I,w]=(0,Pa.useState)([]),B=(0,Pa.useRef)(!1),O=(0,Pa.useRef)(S&&L?.accepted||null),_=(0,Pa.useRef)(S&&L?.retry||null),[ee,z]=(0,Pa.useState)(0),$=_.current?.request,J=!!($||O.current),X=$?.lines.length??O.current?.count??o.length,qe=sr(),H=qe.specialties||[],_t=To(qe,"confirm",o),pe=l==="unassigned"?"\u672A\u586B\u4E13\u4E1A":l==="all"||l==="own"?H.join("\u3001")||"\u5168\u90E8\u4E13\u4E1A":l;(0,Pa.useEffect)(()=>{e&&(b("ready"),R(""),a.bulkTask&&["queued","running"].includes(a.bulkTask.status)?(O.current=a.bulkTask,p(a.bulkTask.confirmer||null),Y()):a.bulkTask?.confirmer&&p(a.bulkTask.confirmer))},[e]);let j=he=>`review:${a.month}:${a.building}:${he}`,Ve=he=>{let F=O.current?.status==="success"?O.current.failures??[]:he.latestBulk?.failures??[],V=_.current?.request.lines.map(ze=>ze.recordId)??he.latestBulk?.recordIds??[];z(O.current?.confirmedCount??V.length-F.length);for(let ze of _h(he.lines,V,F))s.delete(j(ze));_.current=null,O.current=null,f?.deleteTask(g),d(he),w(F),b("success")};async function Y(){if(B.current)return;if(!S||f?.recoveryBlocked(g)){R(f?.issue(g)||"\u539F\u6279\u91CF\u8BF7\u6C42\u8BB0\u5F55\u65E0\u6CD5\u6838\u9A8C\uFF0C\u8BF7\u8054\u7CFB\u7BA1\u7406\u5458\uFF1B\u539F\u8BB0\u5F55\u5DF2\u4FDD\u7559"),b("error");return}let he=!!(_.current||O.current);R("");try{let F=de=>{O.current=de.status==="error"?null:de,f?.saveTask(g,{retry:_.current,accepted:O.current}),b("accepted"),m?.(de)},V=_.current?.request,ze=V?.lines??o.map(de=>({recordId:de.inventory.recordId,expectedVersion:de.version})),ft=new Map(r.map(de=>[de.inventory.recordId,de.version])),Ht=ze.length===ft.size&&ze.every(de=>ft.get(de.recordId)===de.expectedVersion);if(V&&!O.current&&!Ht){B.current=!0,b("accepted"),i(!0);let de=await Kc({...V,id:V.clientMutationId});if(de.status==="error")throw new Error("\u539F\u6279\u6B21\u672A\u5B8C\u6210\uFF0C\u8BF7\u6062\u590D\u539F\u7B5B\u9009\u8303\u56F4\u540E\u91CD\u8BD5\u3002");O.current=de}if(O.current){B.current=!0,b("accepted"),i(!0);let de=await mh(O.current,F);Ve(de);return}if(!Ht||!o.length)throw new Error("\u7B5B\u9009\u7ED3\u679C\u5DF2\u53D8\u5316\uFF0C\u8BF7\u5173\u95ED\u540E\u91CD\u65B0\u6838\u5BF9\u3002");if(!_.current&&o.some(de=>s.get(j(de.inventory.recordId))?.retry))throw new Error("\u8BF7\u5148\u6838\u5BF9\u539F\u5355\u6761\u76D8\u70B9\u8BF7\u6C42\uFF0C\u518D\u529E\u7406\u6279\u91CF\u786E\u8BA4");if(!_t)throw new Error("\u5F53\u524D\u6743\u9650\u4E0D\u80FD\u786E\u8BA4\u6240\u9009\u76D8\u70B9\u6761\u76EE");if(!c)throw new Error("\u8BF7\u4ECE\u5728\u804C\u5458\u5DE5\u4E2D\u9009\u62E9\u786E\u8BA4\u4EBA");let mt=_.current?.request.lines||jh({...a,lines:o},s),Re={scope:"review",month:a.month,building:a.building,expectedVersion:a.version,confirmer:c,lines:mt},Qt=JSON.stringify(Re);_.current||(_.current={signature:Qt,request:{...Re,clientMutationId:Da()}}),f?.saveTask(g,{retry:_.current,accepted:O.current}),f?.assertSaved(g),B.current=!0,b("submitting"),i(!0);let pt=await U0(_.current.request,F);Ve(pt)}catch(F){let V=F?.response?.status;_.current&&!he&&!O.current&&(!B.current||V&&[400,403,404,409,422].includes(V))&&(_.current=null,f?.deleteTask(g)),R($e(F)),b("error")}finally{B.current=!1,i(!1)}}let ye=he=>{h==="submitting"||h==="accepted"||(he&&(b("ready"),R("")),t(he))};return(0,be.jsx)(pr,{open:e,onOpenChange:ye,children:(0,be.jsxs)(hr,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,be.jsx)(gr,{children:h==="success"?I.length?"\u6838\u76D8\u90E8\u5206\u786E\u8BA4":"\u6838\u76D8\u5DF2\u786E\u8BA4":"\u4E00\u952E\u786E\u8BA4\u5E93\u5B58\u6838\u76D8"}),(0,be.jsx)(kr,{className:"sr-only",children:J?"\u6838\u5BF9\u4E0A\u6B21\u6279\u91CF\u786E\u8BA4\u7684\u7ED3\u679C":"\u786E\u8BA4\u5F53\u524D\u7B5B\u9009\u8303\u56F4\u5185\u6240\u6709\u5206\u9875\u7684\u5F85\u76D8\u6761\u76EE"}),h==="success"?I.length?(0,be.jsxs)("div",{className:"space-y-2",children:[(0,be.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[a.building,"\u672C\u6B21\u5DF2\u786E\u8BA4 ",ee," \u9879\uFF0C",I.length," \u9879\u672A\u786E\u8BA4\uFF0C\u5DF2\u4FDD\u7559\u8349\u7A3F\u4F9B\u91CD\u8BD5\u3002"]}),(0,be.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:I.map(he=>(0,be.jsxs)("li",{children:[he.name,"\uFF1A",he.reason]},he.recordId))})]}):(0,be.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[a.building,"\u5E93\u5B58\u6838\u76D8\u5DF2\u786E\u8BA4 ",ee," \u9879\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"]}):(0,be.jsxs)(be.Fragment,{children:[(0,be.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,be.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,be.jsx)("strong",{children:J?`\u539F\u6279\u6B21 ${X} \u9879`:`${X} \u9879\u5F85\u786E\u8BA4`})]}),J?(0,be.jsx)("p",{className:"text-sm text-slate-600",children:"\u6B63\u5728\u6838\u5BF9\u539F\u6279\u6B21\u3002\u7B5B\u9009\u8303\u56F4\u53D8\u5316\u540E\u53EA\u67E5\u8BE2\u539F\u7ED3\u679C\uFF0C\u4E0D\u63D0\u4EA4\u65B0\u8BB0\u5F55\u3002"}):(0,be.jsxs)("div",{className:"space-y-1 text-sm text-slate-600",children:[(0,be.jsxs)("p",{className:"break-all",children:[pe,n&&` \xB7 \u641C\u7D22\u201C${n}\u201D`]}),(0,be.jsx)("p",{children:"\u4EC5\u786E\u8BA4\u5F53\u524D\u7B5B\u9009\u547D\u4E2D\u7684\u53EF\u529E\u7406\u5F85\u76D8\u9879\uFF0C\u5305\u542B\u5176\u4ED6\u5206\u9875\u3002\u5DF2\u76D8\u548C\u7B5B\u9009\u5916\u7684\u8BB0\u5F55\u4FDD\u6301\u4E0D\u53D8\u3002"}),(0,be.jsx)("p",{children:"\u4FDD\u7559\u624B\u586B\u6570\u91CF\uFF0C\u7A7A\u767D\u6570\u91CF\u6309\u53F0\u8D26\u8865\u9F50\u3002"})]}),(0,be.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,be.jsx)("span",{children:"\u6279\u91CF\u786E\u8BA4\u4EBA"}),(0,be.jsx)(Zc,{label:"\u6279\u91CF\u786E\u8BA4\u4EBA",value:c,onChange:p,search:u,disabled:h==="submitting"||h==="accepted"||!!_.current})]}),h==="accepted"&&(0,be.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"\u8BF7\u6C42\u5DF2\u53D7\u7406\uFF0C\u6B63\u5728\u6838\u67E5\u4EBA\u5458\u548C\u5E93\u5B58\u2026"}),y&&(0,be.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:y})]}),(0,be.jsxs)(Rn,{children:[(0,be.jsx)(Z,{variant:"outline",disabled:h==="submitting"||h==="accepted",onClick:()=>ye(!1),children:h==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),h!=="success"&&(0,be.jsx)(Z,{disabled:h==="submitting"||h==="accepted"||!J&&!_t||!o.length&&!O.current&&!_.current,onClick:()=>void Y(),children:h==="accepted"?"\u5904\u7406\u4E2D\u2026":h==="submitting"?"\u6B63\u5728\u63D0\u4EA4\u2026":O.current?"\u67E5\u8BE2\u5904\u7406\u7ED3\u679C":_.current?"\u6838\u5BF9\u539F\u6279\u91CF\u8BF7\u6C42":`\u786E\u8BA4\u8FD9 ${X} \u9879`})]})]})})}var br=M(ae(),1);var bt=M(ne(),1);function aL({open:e,onOpenChange:t,sheet:a,onSubmitting:o,onSaved:r}){let l=Dc(sr(),a),[n,s]=(0,br.useState)("ready"),[u,i]=(0,br.useState)(""),d=(0,br.useRef)(!1),m=(0,br.useRef)(null);(0,br.useEffect)(()=>{e&&(s("ready"),i(""))},[e]);let f=a.latestBulk;async function g(){if(!(!l||d.current||!f||f.status!=="confirmed")){d.current=!0,s("submitting"),i(""),o(!0);try{(!m.current||m.current.batchId!==f.id||m.current.expectedVersion!==a.version)&&(m.current={month:a.month,building:a.building,scope:"review",expectedVersion:a.version,batchId:f.id,clientMutationId:Da()}),r(await q0(m.current)),m.current=null,s("success")}catch(L){i($e(L)),s("error")}finally{d.current=!1,o(!1)}}}return(0,bt.jsx)(pr,{open:e,onOpenChange:L=>{d.current||t(L)},children:(0,bt.jsxs)(hr,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,bt.jsx)(gr,{children:n==="success"?"\u6279\u91CF\u786E\u8BA4\u5DF2\u64A4\u9500":"\u64A4\u9500\u6700\u8FD1\u4E00\u6B21\u6279\u91CF\u786E\u8BA4"}),(0,bt.jsx)(kr,{className:"sr-only",children:"\u6062\u590D\u672C\u6279\u6761\u76EE\u7684\u786E\u8BA4\u524D\u8349\u7A3F\uFF0C\u4FDD\u7559\u5176\u4ED6\u786E\u8BA4\u8BB0\u5F55"}),n==="success"?(0,bt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"\u5DF2\u6062\u590D\u5F85\u76D8\uFF0C\u98DE\u4E66\u540C\u6B65\u4E2D"}):(0,bt.jsxs)(bt.Fragment,{children:[(0,bt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,bt.jsxs)("span",{children:[a.month," \xB7 ",a.building]}),(0,bt.jsxs)("strong",{children:[f?.count||0," \u9879"]})]}),(0,bt.jsxs)("p",{className:"text-sm text-slate-600",children:["\u786E\u8BA4\u4EBA\uFF1A",f?.confirmer.name," \xB7"," ",f?.confirmedAt?new Date(f.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"\u2014"]}),(0,bt.jsx)("p",{className:"text-sm text-slate-600",children:"\u6062\u590D\u8FD9\u6279\u6761\u76EE\u786E\u8BA4\u524D\u7684\u6570\u91CF\u3001\u786E\u8BA4\u4EBA\u548C\u5F85\u76D8\u72B6\u6001\u3002\u6B64\u524D\u9010\u9879\u786E\u8BA4\u7684\u8BB0\u5F55\u4FDD\u7559\u3002"}),u&&(0,bt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:u})]}),(0,bt.jsxs)(Rn,{children:[(0,bt.jsx)(Z,{variant:"outline",disabled:n==="submitting",onClick:()=>t(!1),children:n==="success"?"\u5173\u95ED":"\u53D6\u6D88"}),n!=="success"&&(0,bt.jsx)(Z,{disabled:!l||n==="submitting"||f?.status!=="confirmed",onClick:()=>void g(),children:n==="submitting"?"\u6B63\u5728\u64A4\u9500\u2026":"\u64A4\u9500\u672C\u6279\u786E\u8BA4"})]})]})})}var C=M(ne(),1),oL=50,eT={sent:"\u5DF2\u53D1\u9001\u901A\u77E5",completed:"\u5DF2\u5B8C\u6210\uFF0C\u672A\u53D1\u9001",missing:"\u672A\u751F\u6210\uFF0C\u672A\u53D1\u9001",pending:"\u53D1\u9001\u7ED3\u679C\u5F85\u786E\u8BA4\uFF0C\u8BF7\u52FF\u91CD\u590D\u53D1\u9001",review:"\u56DE\u6267\u5F85\u6838\u5BF9\uFF0C\u8BF7\u52FF\u91CD\u590D\u53D1\u9001",unavailable:"\u672A\u80FD\u53D1\u9001\uFF0C\u8BF7\u6838\u5BF9\u8D23\u4EFB\u4EBA\u548C\u901A\u77E5\u914D\u7F6E"},tT=e=>`${eT[e.status]}${e.sent>0?` \xB7 \u5DF2\u901A\u77E5\u5E93\u623F\u8D23\u4EFB\u4EBA ${e.sent} \u4EBA`:""}`,Jc=Du;function gh({onBack:e,allowedBuildings:t=cc,month:a,onMonthChange:o,scope:r,onScopeChange:l,initialBuilding:n,onBuildingChange:s,initialFilter:u,drafts:i,readOnlyReason:d}){let m=sr(),f=m.specialties||[],[g,L]=(0,D.useState)(()=>f.length?"own":"all"),k=(0,D.useCallback)(x=>zh(x,g,m.specialties||[]),[g,m.specialties]),S=m.stocktakeReadOnly===!0,c=to(m,"create"),p=n&&t.includes(n)?n:t[0],[h,b]=(0,D.useState)(null),[y,R]=(0,D.useState)(null),I=!!y&&(y.lines.length>0?y.lines.every(x=>k(x.inventory.specialty)):!f.length&&g==="all"),w=To(m,"confirm",y?.lines||[]),B=To(m,"update",y?.lines||[]),O=Dc(m,y),[_,ee]=(0,D.useState)("loading"),[z,$]=(0,D.useState)(""),[J,X]=(0,D.useState)(!1),[qe,H]=(0,D.useState)(null),_t=(0,D.useRef)(!1),pe=(0,D.useRef)(!0);(0,D.useEffect)(()=>(pe.current=!0,()=>{pe.current=!1}),[]);let[j,Ve]=(0,D.useState)(null),[Y,ye]=(0,D.useState)("idle"),[he,F]=(0,D.useState)(""),[V,ze]=(0,D.useState)(!1),[ft,Ht]=(0,D.useState)(0),[mt,Re]=(0,D.useState)(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),[Qt,pt]=(0,D.useState)(""),[de,G]=(0,D.useState)(1),[xt,Te]=(0,D.useState)(new Set),Xe=(0,D.useRef)(0),Me=(0,D.useRef)(!1),Je=(0,D.useRef)(new Map),_e=(0,D.useRef)(new Map),ra=(0,D.useRef)(new Map),$c=(0,D.useRef)(new Map),[kh,ed]=(0,D.useState)(null),[nL,td]=(0,D.useState)(!1),[ad,yh]=(0,D.useState)(null),[bu,Tn]=(0,D.useState)(""),[vh,bh]=(0,D.useState)(!1),[sL,xu]=(0,D.useState)(0),[uL,od]=(0,D.useState)(0),rd=(0,D.useRef)(""),[xh,Sh]=(0,D.useState)(),Su=(0,D.useRef)(0),ld=(0,D.useRef)(!1),Lu=(0,D.useRef)(null),Ot=(0,D.useRef)(""),me=`${r}:${a}:${p}`,[En,nd]=(0,D.useState)(!1),[ja,Lh]=(0,D.useState)(a),[cl,Dn]=(0,D.useState)([]),[Bt,xr]=(0,D.useState)("ready"),[Cu,oo]=(0,D.useState)(""),[Ch,dl]=(0,D.useState)(null),Sr=(0,D.useRef)(!1),fl=(0,D.useRef)(!0),ro=(0,D.useRef)(null),ml=(x,T)=>JSON.stringify([x,[...T].sort()]),[iL,Iu]=(0,D.useState)("");(0,D.useEffect)(()=>(fl.current=!0,()=>{fl.current=!1}),[]);let pl=En&&h?.month===ja&&iL===ja,Ih=(0,D.useMemo)(()=>t.map(x=>{let T=pl?h?.buildings.find(Q=>Q.building===x):void 0,E=T?.review,N=pl?!T||T.status==="not_started"||!E||E.status==="not_started"?"missing":E.status==="completed"&&T.status==="completed"?"completed":"open":void 0;return{building:x,status:N,disabled:N!=="open",progress:T&&E&&N==="open"?`\u62BD\u76D8 ${T.confirmed}/${T.total} \xB7 \u6838\u76D8 ${E.confirmed}/${E.total}`:void 0}}),[t,pl,h,ja]),hl=Ih.filter(x=>!x.disabled);(0,D.useEffect)(()=>{if(En&&Bt==="done"||!En||Sr.current)return;let x=!1;return Lh(a),Iu(""),xr("ready"),oo(""),dl(null),Dn([]),ku(a).then(T=>{x||(_e.current.set(a,T),b(T),Iu(a))}).catch(T=>{x||oo(`\u76D8\u70B9\u8303\u56F4\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5\uFF1A${$e(T)}`)}),()=>{x=!0}},[En,a]);let Qe=ad?.key===me&&ad.version===y?.version?ad.status:null,cL=(0,D.useMemo)(()=>new Map(Qe?.lineStates?.map(x=>[x[0],x])),[Qe]),wh=Qe?Qe.pending+Qe.syncing+Qe.success+Qe.error:0,Mn=Eu(y),Lr=JSON.stringify([m.accountId,Mn,me]),wu=!S&&!!y&&(y.browseStatus||y.status)==="open"&&y.month===a&&y.building===p&&y.scope===r&&a===Jc()&&(y.lines.some(x=>x.status==="draft")||!!y.browseLines?.some(x=>x.status==="draft")),lo=wu&&xh?.key===Lr?xh:void 0,Cr=(0,D.useMemo)(()=>{if(!y||!lo?.value?.rows.length)return y;let x=new Map(lo.value.rows.map(E=>[E.recordId,E])),T=E=>{let N=x.get(E.inventory.recordId);return E.status==="draft"&&N&&N.stockFingerprint===E.stockFingerprint&&Number.isFinite(N.quantity)&&N.quantity>=0&&N.quantity!==E.inventory.quantity?{...E,inventory:{...E.inventory,quantity:N.quantity}}:E};return{...y,lines:y.lines.map(T),browseLines:y.browseLines?.map(T)}},[y,lo?.value]);Ot.current=me,(0,D.useEffect)(()=>H(null),[me]),(0,D.useEffect)(()=>{if(!wu)return;let x=new AbortController,T=!1;async function E(){if(T||x.signal.aborted||document.visibilityState==="hidden")return;T=!0;let Q=rd.current===Lr;rd.current="";try{let oe=await M0(a,p,r,x.signal,Q);if(!x.signal.aborted&&oe.sheetVersion&&oe.sheetVersion!==y?.version){await Ir(!0);return}x.signal.aborted||Sh({key:Lr,value:oe,unavailable:!1})}catch{x.signal.aborted||Sh(oe=>({key:Lr,value:oe?.key===Lr?oe.value:null,unavailable:!0}))}finally{T=!1}}E();let N=setInterval(()=>void E(),3e4);return document.addEventListener("visibilitychange",E),()=>{x.abort(),clearInterval(N),document.removeEventListener("visibilitychange",E)}},[wu,Lr,uL,a,p,r,y?.version]),(0,D.useEffect)(()=>{let x=!1,T,E=Date.now();if(Tn(""),S||!y||y.month!==a||y.building!==p||y.scope!==r||a<"2026-10")return;let N=y.version;async function Q(){try{let oe=await z0(a,p,r);if(x)return;yh({key:me,version:N,status:oe}),Tn("");let We=Date.now()-E,Na=oe.pending+oe.syncing>0;if(oe.workerEnabled!==!1&&(Na||We<12e4&&oe.error>0)){let Pt=Na&&Date.now()<Su.current?250:Na&&We<12e3?1200:We<12e4?5e3:3e4;T=setTimeout(()=>void Q(),Pt)}}catch(oe){if(x)return;Tn($e(oe)),Date.now()-E<12e4&&(T=setTimeout(()=>void Q(),5e3))}}return Q(),()=>{x=!0,T&&clearTimeout(T)}},[a,p,r,y?.month,y?.building,y?.scope,y?.version,sL,S]);async function dL(){if(S||!B||!y||!Qe?.error||Qe.workerEnabled===!1||ld.current)return;ld.current=!0;let x=me;Lu.current?.key!==x&&(Lu.current={key:x,id:Da()}),bh(!0),Tn("");try{let T=await _0({month:a,building:p,scope:r,clientMutationId:Lu.current.id});Lu.current=null,Ot.current===x&&(Su.current=Date.now()+3e3,yh({key:x,version:y.version,status:T}),xu(E=>E+1))}catch(T){Ot.current===x&&Tn($e(T))}finally{bh(!1),ld.current=!1}}let Ru=r==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8",la=a===Jc(),Ir=(0,D.useCallback)(async(x=!1)=>{let T=++Xe.current;x&&(Ht(N=>N+1),xu(N=>N+1),od(N=>N+1)),$("");let E=`${r}:${a}:${p}`;if(!x&&Je.current.get(E)){R(Je.current.get(E)),b(_e.current.get(a)||null),Ve(_e.current.get(a)?.generation||null),ee("ready");return}Je.current.get(E)||(R(null),ee("loading"));try{let[N,Q]=await Promise.all([yu(a,p,r),ku(a)]);if(T!==Xe.current)return;let oe=Je.current.get(E),We=md(N,oe);Je.current.set(E,We),_e.current.set(a,Q),R(We),b(Q),Ve(Q.generation||null),ze(!1),ee("ready")}catch(N){T===Xe.current&&($($e(N)),ee("error"))}},[a,p,r]);(0,D.useEffect)(()=>(Ir(),()=>{Xe.current++}),[Ir]),(0,D.useEffect)(()=>{G(1),pt(""),Re(u&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(u)?u:"all"),ed(null),td(!1)},[r,a,p,u]),(0,D.useEffect)(()=>{F(""),ye("idle"),ze(!1)},[a]),(0,D.useEffect)(()=>{if(!j||j.month!==a||V||!(j.status==="queued"||j.status==="running"||j.status==="error"&&j.retryAt))return;let x=!1,T,E=Xe.current,N=Date.now()+12e4,Q=async()=>{try{let oe=await ku(a);if(x||E!==Xe.current)return;if(_e.current.set(a,oe),b(oe),F(""),!Je.current.get(me)&&oe.buildings.some(Na=>Na.building===p&&(r==="review"?Na.review?.status:Na.status)!=="not_started")){let Na=await yu(a,p,r);if(x||E!==Xe.current)return;let Pt=md(Na,Je.current.get(me));Je.current.set(me,Pt),R(Pt),ee("ready")}Ve(oe.generation||null);let We=oe.generation;if(!We||!(We.status==="queued"||We.status==="running"||We.status==="error"&&We.retryAt))return;if(Date.now()>=N){ze(!0);return}T=setTimeout(()=>void Q(),2e3)}catch(oe){!x&&E===Xe.current&&(F(`\u751F\u6210\u72B6\u6001\u8BFB\u53D6\u5931\u8D25\uFF1A${$e(oe)}`),ze(!0))}};return T=setTimeout(()=>void Q(),500),()=>{x=!0,clearTimeout(T)}},[j?.id,j?.status,j?.retryAt,a,p,me,r,V,ft]);let Rh=(0,D.useCallback)(x=>{let T=x.toLocaleLowerCase(),E=ra.current.get(T);if(!E){E=D0(x),ra.current.set(T,E);let N=E;N.finally(()=>{ra.current.get(T)===N&&ra.current.delete(T)}).catch(()=>{}),ra.current.size>100&&ra.current.delete(ra.current.keys().next().value)}return E},[]),fL=(0,D.useCallback)((x,T)=>{let E=Je.current.get(me);if(!E||Eu(E)!==Mn)return;$(Q=>Q==="\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE"?"":Q);let N={...E,version:Math.max(E.version,T),lines:E.lines.map(Q=>Q.inventory.recordId!==x.inventory.recordId||Q.inventory.building!==x.inventory.building||Q.inventory.specialty!==x.inventory.specialty?Q:Q.version>x.version?fd(Q,x):fd(x,Q))};Je.current.set(me,N),Ot.current===me&&(x.status==="confirmed"&&(Su.current=Date.now()+3e3),x.status==="draft"&&E.lines.some(Q=>Q.inventory.recordId===x.inventory.recordId&&Q.stockFingerprint!==x.stockFingerprint)&&od(Q=>Q+1),R(N))},[me,Mn]),mL=(0,D.useCallback)((x,T)=>{let E=`${x.scope}:${x.month}:${x.building}`,N=Je.current.get(E);if(E!==me||!N||Eu(N)!==Mn)return;let Q={...N,lines:N.lines.map(oe=>oe.inventory.recordId===x.recordId&&!oe.photos?.some(We=>We.id===T.id)?{...oe,photos:[...oe.photos||[],T]}:oe)};Je.current.set(E,Q),Ot.current===E&&R(Q)},[me,Mn]),pL=(0,D.useCallback)((x,T)=>Te(E=>{let N=new Set(E);return T?N.add(x):N.delete(x),N}),[]),Ah=(0,D.useMemo)(()=>({filter:mt,search:Qt}),[mt,Qt]),On=(0,D.useDeferredValue)(Ah),Au=On!==Ah,na=(0,D.useMemo)(()=>[...Cr?.lines||[],...Cr?.browseLines||[]].filter(x=>k(x.inventory.specialty)),[Cr,k]),sd=(0,D.useMemo)(()=>na.filter(x=>x.status==="confirmed").length,[na]),Th=(0,D.useMemo)(()=>na.filter(Qh).length,[na]),Mo=(0,D.useMemo)(()=>Wh(na,On.filter,On.search),[na,On]),Tu=(0,D.useMemo)(()=>{if(r!=="review"||!Cr)return[];let x=new Set(Mo);return Cr.lines.filter(T=>T.status==="draft"&&x.has(T))},[r,Cr,Mo]),ud=r==="review"&&(y?.bulkTask?.status==="queued"||y?.bulkTask?.status==="running"||i instanceof at&&!!i.readTask(`bulk:${me}`)),hL=(0,D.useMemo)(()=>{let x=y?.latestBulk?.recordIds;if(I||!x?.length)return I;let T=new Set(na.map(E=>E.inventory.recordId));return x.every(E=>T.has(E))},[I,y?.latestBulk,na]),id=Math.max(1,Math.ceil(Mo.length/oL)),wr=Math.min(de,id),Eh=(0,D.useMemo)(()=>Fh(Mo),[Mo]),gL=(0,D.useMemo)(()=>Gh(Eh,wr,oL),[Eh,wr]),kL=y?.lines.filter(x=>x.status==="confirmed").length||0,Dh=x=>{let T=$c.current.get(x);return T||(T=Da(),$c.current.set(x,T)),T};async function yL(){if(!(!c||Me.current||!la)){Me.current=!0,ye("submitting"),F("");try{let x=await B0({month:a,clientMutationId:Dh(`generate:${a}`)});if($c.current.delete(`generate:${a}`),ye("idle"),Ot.current!==me)return;Ve(x),ze(!1),(x.status==="success"||x.status==="error"&&!x.retryAt)&&await Ir(!0)}catch(x){if(Ot.current!==me){ye("idle");return}F(`\u751F\u6210\u8BF7\u6C42\u672A\u786E\u8BA4\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u6216\u91CD\u8BD5\uFF1A${$e(x)}`),ye("error")}finally{Me.current=!1}}}function vL(x,T){if(Sr.current||ja!==a||!la||!c||Bt==="done")return;let E=T?[...new Set([...cl,x])].filter(Q=>hl.some(oe=>oe.building===Q)):cl.filter(Q=>Q!==x),N=t.filter(Q=>E.includes(Q));Dn(N),ro.current&&ml(ja,ro.current.buildings)!==ml(a,N)&&(xr("ready"),oo(""),dl(null))}async function bL(){if(!la||!c||a!==Jc()||Sr.current||Bt==="submitting"||Bt==="done"||!pl||!h||h.month!==a)return;let x=t.filter(Q=>cl.includes(Q)&&hl.some(oe=>oe.building===Q));if(!x.length)return;let T=ml(a,x),E=ro.current,N=E&&ml(E.month,E.buildings)===T?E:{month:a,buildings:x,clientMutationId:Da()};ro.current=N,Sr.current=!0,xr("submitting"),oo(""),dl(null);try{let Q=await N0(N),oe=new Map(Q.results.map(We=>[We.building,We]));if(oe.size!==Q.results.length||x.some(We=>!oe.has(We)))throw new Error("\u8FD4\u56DE\u7684\u697C\u680B\u4E0E\u672C\u6B21\u9009\u62E9\u4E0D\u4E00\u81F4");if(!fl.current)return;ro.current=null,dl(Q.results),Dn([]),xr("done")}catch(Q){if(!fl.current)return;let oe=P0(Q);oo(oe?"\u8BF7\u6C42\u8D85\u65F6\uFF0C\u53D1\u9001\u7ED3\u679C\u672A\u786E\u8BA4\u3002\u5BF9\u76F8\u540C\u697C\u680B\u91CD\u8BD5\u4F1A\u6CBF\u7528\u672C\u6B21\u8BF7\u6C42\u7F16\u53F7\u3002":`\u53D1\u9001\u7ED3\u679C\u672A\u786E\u8BA4\u6216\u8BF7\u6C42\u5931\u8D25\uFF1A${$e(Q)}`),xr("error")}finally{Sr.current=!1}}let xL=!!hl.length&&hl.every(x=>cl.includes(x.building)),cd=t.filter(x=>cl.includes(x)),Mh=!!ro.current&&ml(ro.current.month,ro.current.buildings)!==ml(a,cd),SL=la&&c&&a===Jc()&&pl&&h?.month===a&&cd.length>0;async function LL(){if(!(!w||!y||Me.current||xt.size)){if(kL!==y.lines.length){Re("pending"),pt(""),G(1),$("\u4ECD\u6709\u672A\u786E\u8BA4\u6761\u76EE");return}Me.current=!0,ee("submitting"),$("");try{let x=await F0({scope:r,month:a,building:p,expectedVersion:y.version,clientMutationId:Dh(`finish:${me}:${y.version}`)}),T={...y,...x};Je.current.set(me,T),Ot.current===me&&(R(T),ee("ready"))}catch(x){Ot.current===me&&($($e(x)),ee("error"))}finally{Me.current=!1}}}let wt=xt.size>0||_==="submitting"||Y==="submitting",Oh=To(m,"export",y?.lines||[]),Bh=!!(y&&y.month===a&&y.building===p&&y.scope===r&&y.lines.length&&t.includes(p)&&To(m,"read",y.lines)&&Oh);async function CL(){if(!Bh||!y||_t.current||wt||_==="loading")return;_t.current=!0,X(!0),H(null);let x=me;try{let[T,{downloadStocktakeExport:E}]=await Promise.all([O0(a,p,r),import("./chunks/inventory-stocktake.export-KYKNKRCN.mjs")]);if(!pe.current||Ot.current!==x)return;if(!T||T.month!==a||T.building!==p||T.scope!==r)throw new Error("\u5BFC\u51FA\u6E05\u5355\u4E0E\u6240\u9009\u6708\u4EFD\u6216\u697C\u680B\u4E0D\u4E00\u81F4\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5");let N=E(T);H({error:!1,text:`\u5DF2\u751F\u6210 ${p}${Ru}\u8868\u683C\uFF0C\u5171 ${N} \u6761\u8BB0\u5F55`})}catch(T){pe.current&&Ot.current===x&&H({error:!0,text:`\u5BFC\u51FA\u5931\u8D25\uFF1A${$e(T)}`})}finally{_t.current=!1,pe.current&&X(!1)}}let Bn=j?.month===a&&(j.status==="queued"||j.status==="running"),Pn=j?.month===a?j.buildings.filter(x=>x.status==="error")||[]:[],Ph=(0,D.useMemo)(()=>{if(!y)return null;let x=y.createdAt;y.completedAt&&y.completedAt>x&&(x=y.completedAt);for(let T of[y.lines,y.browseLines??[]])for(let E of T)E.updatedAt>x&&(x=E.updatedAt);return x},[y]);return(0,C.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,C.jsx)(T0,{title:Ru,updatedAt:Ph?new Date(Ph).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"\u2014",actions:(0,C.jsxs)(Z,{"aria-label":"\u8FD4\u56DE\u706F\u5854\u5DE5\u4F5C\u53F0",variant:"outline",disabled:wt,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:e,children:[(0,C.jsx)(au,{className:"h-4 w-4"}),"\u8FD4\u56DE\u5DE5\u4F5C\u53F0"]})}),(0,C.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[m.stocktakeImpersonating&&(0,C.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"\u4EE3\u767B\u5F55 \xB7 \u53EA\u8BFB"}),d==="unverified-ledger"&&(0,C.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"\u5386\u53F2\u76D8\u70B9\u53EA\u8BFB\uFF0C\u5C1A\u672A\u6838\u9A8C\u63A5\u7BA1"}),(0,C.jsxs)(Np,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,C.jsxs)(Up,{className:"stocktake-command border-b border-blue-100",children:[(0,C.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"\u76D8\u70B9\u9875\u9762",children:["sample","review"].map(x=>(0,C.jsx)(Z,{variant:r===x?"secondary":"ghost","aria-current":r===x?"page":void 0,disabled:wt,onClick:()=>{x!==r&&(R(null),ee("loading"),l(x))},children:x==="sample"?"\u91CD\u70B9\u62BD\u76D8":"\u5E93\u5B58\u6838\u76D8"},x))}),(0,C.jsxs)("div",{className:"stocktake-title",children:[(0,C.jsxs)("div",{className:"stocktake-title-left",children:[(0,C.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,C.jsx)(dr,{className:"h-5 w-5 text-blue-600"}),Ru,"\u6E05\u5355"]}),!!na.length&&sd===na.length&&(0,C.jsx)(ol,{variant:"secondary",children:"\u5DF2\u5B8C\u6210"})]}),(0,C.jsxs)("div",{className:"stocktake-command-actions",children:[(0,C.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["\u4E13\u4E1A",(0,C.jsxs)("select",{"aria-label":"\u76D8\u70B9\u4E13\u4E1A",value:g,disabled:wt,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:x=>{L(x.target.value),G(1)},children:[!!f.length&&(0,C.jsxs)("option",{value:"own",children:["\u672C\u4E13\u4E1A\uFF08",f.join("\u3001"),"\uFF09\u53CA\u672A\u586B\u4E13\u4E1A"]}),(0,C.jsx)("option",{value:"all",children:"\u5168\u90E8\u4E13\u4E1A"}),Nh.map(x=>(0,C.jsx)("option",{value:x,children:x},x)),(0,C.jsx)("option",{value:"unassigned",children:"\u672A\u586B\u4E13\u4E1A"})]})]}),Oh&&(0,C.jsxs)(Z,{variant:"outline",size:"sm",disabled:!Bh||J||wt||_==="loading",onClick:()=>void CL(),title:"\u5BFC\u51FA\u5F53\u524D\u697C\u680B\u6709\u5BFC\u51FA\u6743\u9650\u7684\u5168\u90E8\u8BB0\u5F55",children:[J?(0,C.jsx)(qt,{className:"h-4 w-4 animate-spin"}):(0,C.jsx)(lu,{className:"h-4 w-4"}),J?"\u5BFC\u51FA\u4E2D\u2026":`\u5BFC\u51FA${p}${f.length?"\u672C\u4E13\u4E1A":"\u5168\u90E8"}\u8BB0\u5F55`]}),(0,C.jsx)(eL,{label:"\u76D8\u70B9\u6708\u4EFD",month:a,disabled:wt,onChange:x=>{o(x),G(1),Re("all")}}),(0,C.jsxs)(Z,{variant:"outline",size:"sm",disabled:wt||_==="loading",onClick:()=>{xu(x=>x+1),wu&&(rd.current=Lr,od(x=>x+1)),Ir(!0)},"aria-label":"\u5237\u65B0\u76D8\u70B9\u72B6\u6001",children:[(0,C.jsx)(iu,{className:"h-4 w-4"}),"\u5237\u65B0"]}),la&&c&&(0,C.jsxs)(Z,{size:"sm",disabled:wt||Bn||_==="loading",onClick:()=>void yL(),children:[(0,C.jsx)(uu,{className:"h-4 w-4"}),Y==="submitting"?"\u63D0\u4EA4\u4E2D\u2026":Bn?"\u751F\u6210\u4E2D":"\u751F\u6210\u672C\u6708\u6E05\u5355"]}),la&&c&&(0,C.jsxs)(Z,{size:"sm",variant:"outline",disabled:wt||_==="loading",onClick:()=>{Lh(a),Dn([]),xr("ready"),oo(""),dl(null),nd(!0)},children:[(0,C.jsx)(ou,{className:"h-4 w-4"}),"\u53D1\u9001\u76D8\u70B9\u901A\u77E5"]})]})]}),(0,C.jsx)("nav",{className:"stocktake-building-nav","aria-label":"\u76D8\u70B9\u697C\u680B",children:t.map(x=>{let T=Je.current.get(`${r}:${a}:${x}`),E=h?.month===a?h.buildings.find(Pt=>Pt.building===x):null,N=r==="review"?E?.review:E,Q=T&&[...T.lines,...T.browseLines||[]].filter(Pt=>k(Pt.inventory.specialty)),oe=N?.professionCounts?.filter(Pt=>k(Pt.specialty)),We=Q?.length??oe?.reduce((Pt,dd)=>Pt+dd.total,0)??(g==="all"?N?.total:void 0),Na=Q?.filter(Pt=>Pt.status==="confirmed").length??oe?.reduce((Pt,dd)=>Pt+dd.confirmed,0)??N?.confirmed??0;return(0,C.jsxs)(Z,{disabled:wt,"aria-pressed":x===p,variant:"ghost",onClick:()=>{s(x),G(1),Re("all")},children:[x,(0,C.jsx)("span",{children:N?.status==="not_started"&&!T?"\u672A\u751F\u6210":We===void 0?"\u2014":`${Na}/${We}`})]},x)})})]}),(Y==="submitting"||Bn||Pn.length>0||he||j?.month===a&&j.status==="success")&&(0,C.jsxs)("div",{className:`stocktake-generation ${Pn.length||he?"stocktake-generation-error":""}`,role:Pn.length||he?"alert":"status",children:[Y==="submitting"?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(qt,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u63D0\u4EA4\u751F\u6210\u4EFB\u52A1\u2026"]}):he?(0,C.jsx)("span",{children:he}):Bn?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(qt,{className:`h-4 w-4 ${V?"":"animate-spin"}`}),(0,C.jsx)("span",{children:V?"\u540E\u53F0\u4ECD\u5728\u751F\u6210\uFF0C\u53EF\u79BB\u5F00\u9875\u9762":`\u6B63\u5728\u751F\u6210 \xB7 ${j?.buildings.filter(x=>x.status==="done").length||0}/${j?.buildings.length||0} \u680B`})]}):Pn.length?(0,C.jsxs)("span",{children:[Hh(Pn),j?.retryAt?" \xB7 \u5C06\u81EA\u52A8\u91CD\u8BD5":""]}):(0,C.jsx)("span",{children:"\u672C\u6708\u6E05\u5355\u5DF2\u751F\u6210"}),V&&(0,C.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>void Ir(!0),children:"\u67E5\u770B\u8FDB\u5EA6"})]}),qe&&(0,C.jsx)("div",{className:qe.error?"stocktake-error":"stocktake-generation",role:qe.error?"alert":"status",children:qe.text}),z&&(0,C.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,C.jsx)("span",{children:z}),(0,C.jsx)(Z,{size:"sm",variant:"outline",disabled:wt,onClick:()=>void Ir(!0),children:"\u91CD\u65B0\u52A0\u8F7D"})]}),_==="loading"&&(0,C.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,C.jsx)(qt,{className:"animate-spin"}),"\u52A0\u8F7D\u4E2D"]}),_!=="loading"&&!y&&_!=="error"&&(0,C.jsxs)("div",{className:"stocktake-empty",children:[(0,C.jsx)(dr,{className:"h-7 w-7 text-slate-300"}),(0,C.jsxs)("span",{children:[p," \xB7"," ",Bn?"\u6E05\u5355\u751F\u6210\u4E2D":la?"\u5C1A\u672A\u751F\u6210\u76D8\u70B9\u6E05\u5355":"\u672C\u6708\u6682\u65E0\u76D8\u70B9\u660E\u7EC6"]})]}),y&&y.scope===r&&y.month===a&&y.building===p&&(0,C.jsxs)("section",{"aria-busy":Au,className:"stocktake-list",children:[y.bulkTask&&(0,C.jsx)("div",{className:"stocktake-generation",role:y.bulkTask.status==="error"?"alert":"status",children:y.bulkTask.status==="error"?y.bulkTask.error:"\u6279\u91CF\u786E\u8BA4\u5904\u7406\u4E2D\uFF0C\u8349\u7A3F\u5DF2\u4FDD\u7559"}),!S&&(bu||wh>0)&&(0,C.jsxs)("div",{className:"stocktake-generation",role:bu||Qe?.error?"alert":"status",children:[(0,C.jsx)("span",{children:Qe?.workerEnabled===!1?"\u98DE\u4E66\u7ED3\u679C\u540C\u6B65\u672A\u542F\u7528":bu||(Qe?.error?`\u98DE\u4E66\u540C\u6B65\u5931\u8D25 ${Qe.error} \u9879 \xB7 ${Qe.message}`:Qe&&Qe.pending+Qe.syncing>0?`\u98DE\u4E66\u540C\u6B65\u4E2D \xB7 \u5DF2\u540C\u6B65 ${Qe.success}/${wh}`:"\u98DE\u4E66\u5DF2\u540C\u6B65")}),B&&Qe?.workerEnabled!==!1&&!!Qe?.error&&(0,C.jsx)(Z,{size:"sm",variant:"outline",disabled:vh||!B,onClick:()=>void dL(),children:vh?"\u63D0\u4EA4\u4E2D\u2026":"\u91CD\u8BD5\u540C\u6B65"}),bu&&!Qe?.error&&(0,C.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>xu(x=>x+1),children:"\u91CD\u65B0\u67E5\u8BE2\u540C\u6B65\u72B6\u6001"})]}),(0,C.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,C.jsxs)("div",{className:"stocktake-list-title",children:[p,Ru,"\u6E05\u5355",(0,C.jsxs)("span",{className:"stocktake-progress",children:["\u5DF2\u76D8 ",(0,C.jsx)("b",{children:sd})," / ",na.length]}),(0,C.jsxs)("span",{className:"stocktake-progress",children:["\u5F85\u76D8 ",(0,C.jsx)("b",{children:na.length-sd})]}),(0,C.jsxs)("span",{className:`stocktake-progress ${Th?"stocktake-difference":""}`,children:["\u5DEE\u5F02 ",(0,C.jsx)("b",{children:Th})]}),Au&&(0,C.jsx)(qt,{"aria-label":"\u7B5B\u9009\u4E2D",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,C.jsxs)("div",{className:"stocktake-toolbar",children:[(0,C.jsx)("div",{className:"stocktake-filter","aria-label":"\u76D8\u70B9\u72B6\u6001",children:[["all","\u5168\u90E8"],["pending","\u5F85\u76D8"],["confirmed","\u5DF2\u76D8"],["difference","\u5DEE\u5F02"],["surplus","\u76D8\u76C8"],["shortage","\u76D8\u4E8F"],["matched","\u4E00\u81F4"]].map(([x,T])=>(0,C.jsx)(Z,{size:"sm",variant:mt===x?"secondary":"ghost","aria-pressed":mt===x,onClick:()=>{Re(x),G(1)},children:T},x))}),r==="review"&&w&&la&&(ud||y.status==="open"&&(I||Tu.length>0))&&(0,C.jsx)(Z,{size:"sm",disabled:wt||_==="loading"||Au||!ud&&!Tu.length,onClick:()=>ed(Tu),children:ud?"\u67E5\u770B\u5904\u7406\u7ED3\u679C":f.length?"\u4E00\u952E\u786E\u8BA4\u672C\u4E13\u4E1A":"\u4E00\u952E\u786E\u8BA4"}),r==="review"&&O&&hL&&la&&y.latestBulk?.status==="confirmed"&&(0,C.jsx)(Z,{size:"sm",variant:"outline",disabled:wt,onClick:()=>td(!0),children:"\u4E00\u952E\u64A4\u9500"}),(0,C.jsxs)("div",{className:"stocktake-search",children:[(0,C.jsx)(du,{"aria-hidden":"true"}),(0,C.jsx)(Ha,{"aria-label":"\u67E5\u627E\u76D8\u70B9\u6761\u76EE",placeholder:"\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u5E93\u4F4D\u7B49",title:"\u53EF\u6309\u540D\u79F0\u3001\u7C7B\u522B\u53F7\u3001\u89C4\u683C\u3001\u54C1\u724C\u3001\u5E93\u4F4D\u3001\u4E13\u4E1A\u3001\u786E\u8BA4\u4EBA\u6216\u5DE5\u53F7\u7EC4\u5408\u641C\u7D22\uFF0C\u5173\u952E\u8BCD\u7528\u7A7A\u683C\u5206\u9694",value:Qt,onChange:x=>{pt(x.target.value),G(1)}})]})]}),(mt!=="all"||Qt.trim())&&(0,C.jsxs)("div",{className:"stocktake-filter-summary",children:[(0,C.jsx)("span",{role:"status",children:Au?"\u7B5B\u9009\u4E2D\u2026":`\u7B5B\u9009\u7ED3\u679C ${Mo.length} / ${na.length} \u9879`}),(0,C.jsx)(Z,{size:"sm",variant:"ghost",onClick:()=>{pt(""),Re("all"),G(1)},children:"\u6E05\u9664\u641C\u7D22\u548C\u72B6\u6001\u7B5B\u9009"})]})]}),y.shortfall>0&&(0,C.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["\u968F\u673A\u5019\u9009\u4E0D\u8DB3 ",y.shortfall," \u9879\uFF0C\u8FD1\u671F\u5DF2\u76D8\u6761\u76EE\u672A\u91CD\u590D\u62BD\u53D6\u3002"]}),la&&y.status!=="completed"&&to(m,"update")&&(0,C.jsx)("p",{className:"stocktake-photo-hint",children:"\u53EF\u5C06\u7167\u7247\u62D6\u5230\u5BF9\u5E94\u8BB0\u5F55\uFF0C\u6216\u9009\u4E2D\u8BB0\u5F55\u540E\u6309 Ctrl+V \u7C98\u8D34\u3002"}),lo?.unavailable&&(0,C.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"\u53F0\u8D26\u6682\u672A\u66F4\u65B0\uFF0C\u663E\u793A\u6700\u8FD1\u53EF\u7528\u7684\u6570\u91CF\u3002"}),!lo?.unavailable&&!!lo?.value?.unavailable&&(0,C.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[lo.value.unavailable," \u9879\u5F85\u6838\u5BF9",Object.entries(lo.value.reasons||{}).map(([x,T])=>` \xB7 ${x} ${T} \u9879`)]}),(0,C.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,C.jsx)("span",{children:"\u7269\u54C1 / \u7C7B\u522B\u53F7"}),(0,C.jsx)("span",{className:"stocktake-location",children:"\u5E93\u4F4D"}),(0,C.jsx)("span",{children:"\u6765\u6E90"}),(0,C.jsx)("span",{className:"stocktake-number",children:"\u53F0\u8D26\u6570\u91CF"}),(0,C.jsx)("span",{children:"\u5B9E\u76D8\u6570\u91CF"}),(0,C.jsx)("span",{className:"stocktake-number",children:"\u5DEE\u5F02"}),(0,C.jsx)("span",{children:"\u786E\u8BA4\u4EBA"}),(0,C.jsx)("span",{className:"stocktake-action-head",children:"\u64CD\u4F5C"})]}),gL.map(x=>(0,C.jsxs)("section",{"aria-label":`${x.name}\u76D8\u70B9\u5206\u7EC4`,children:[(0,C.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,C.jsx)("span",{children:x.name}),(0,C.jsxs)("small",{children:["\u5DF2\u76D8 ",x.confirmed," / ",x.total]})]}),x.lines.map(T=>{let E=cL.get(T.inventory.recordId);return(0,C.jsx)($0,{line:T,inventoryIssue:T.status==="draft"?lo?.value?.issues?.[T.inventory.recordId]:void 0,scope:r,month:a,syncState:E?.[1]===T.version?E[2]:void 0,syncWorkerEnabled:Qe?.workerEnabled!==!1&&!S,readOnly:!la||y.status==="completed"||!!(y.bulkTask&&["queued","running"].includes(y.bulkTask.status))||_==="submitting",searchPeople:Rh,onSaved:fL,onPhotoSaved:mL,onBusy:pL,drafts:i},`${r}:${y.month}:${y.building}:${T.inventory.recordId}:${T.inventory.unit}:${T.lastUndoneAt||""}`)})]},x.name)),!Mo.length&&(0,C.jsx)("div",{className:"stocktake-empty",children:y.lines.length||y.browseLines?.length?"\u5F53\u524D\u7B5B\u9009\u4E0B\u6CA1\u6709\u5339\u914D\u6761\u76EE":"\u672C\u697C\u672C\u6708\u65E0\u76D8\u70B9\u6761\u76EE"}),(0,C.jsxs)("div",{className:"stocktake-footer",children:[(0,C.jsxs)("span",{children:["\u7B2C ",wr," / ",id," \u9875 \xB7 \u5171 ",Mo.length," \u9879"]}),(0,C.jsxs)("div",{children:[(0,C.jsx)(Z,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0A\u4E00\u9875",disabled:wr<=1||wt,onClick:()=>G(wr-1),children:(0,C.jsx)(Jr,{})}),(0,C.jsx)(Z,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"\u4E0B\u4E00\u9875",disabled:wr>=id||wt,onClick:()=>G(wr+1),children:(0,C.jsx)($r,{})}),w&&I&&(0,C.jsx)(Z,{disabled:!la||wt||y.status==="completed",onClick:()=>void LL(),children:y.status==="completed"?"\u5DF2\u5B8C\u6210":_==="submitting"?"\u4FDD\u5B58\u4E2D\u2026":f.length?"\u5B8C\u6210\u672C\u4E13\u4E1A\u76D8\u70B9":"\u5B8C\u6210\u672C\u697C\u76D8\u70B9"})]})]})]})]})]}),r==="review"&&y?.scope===r&&y.month===a&&y.building===p&&(0,C.jsx)(tL,{open:kh!==null,onOpenChange:x=>{x||ed(null)},sheet:Cr||y,pending:kh??[],currentMatches:Tu,profession:g,search:On.search.trim(),drafts:i,searchPeople:Rh,onSubmitting:x=>{Ot.current===me&&ee(x?"submitting":"ready")},onAccepted:x=>{let T={...y,bulkTask:x};Je.current.set(me,T),Ot.current===me&&R(T)},onSaved:x=>{let T={...x,browseLines:x.browseLines??y.browseLines,browseStatus:x.browseStatus??y.browseStatus};Je.current.set(me,T),Ot.current===me&&(Su.current=Date.now()+3e3,R(T),$(""))}},me),En&&la&&c&&(0,C.jsx)(pr,{open:!0,onOpenChange:x=>{!x&&!Sr.current&&nd(!1)},children:(0,C.jsxs)(hr,{className:"max-h-[90dvh] max-w-[min(32rem,calc(100vw-2rem))] overflow-y-auto border-blue-100 bg-white",children:[(0,C.jsx)(gr,{className:"break-words",children:"\u53D1\u9001\u76D8\u70B9\u901A\u77E5"}),(0,C.jsxs)(kr,{className:"text-sm text-slate-600",children:["\u9009\u62E9 ",ja," \u7684\u5DF2\u6388\u6743\u697C\u680B\uFF0C\u5411\u6240\u9009\u697C\u680B\u7684",(0,C.jsx)("strong",{children:"\u5E93\u623F\u8D23\u4EFB\u4EBA"}),"\u53D1\u9001\u76D8\u70B9\u901A\u77E5\u3002"]}),pl?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsxs)("div",{className:"flex flex-wrap items-center justify-between gap-2 text-sm",children:[(0,C.jsxs)("label",{className:"flex items-center gap-2",children:[(0,C.jsx)("input",{type:"checkbox",checked:xL,disabled:!hl.length||Bt==="submitting"||Bt==="done",onChange:x=>{if(Sr.current||Bt==="done")return;let T=x.target.checked?hl.map(N=>N.building):[],E=t.filter(N=>T.includes(N));Dn(E),Mh&&(xr("ready"),oo(""),dl(null))}}),"\u5168\u9009\u53EF\u901A\u77E5\u697C\u680B"]}),(0,C.jsxs)("span",{role:"status",children:["\u5DF2\u9009 ",cd.length," \u680B"]})]}),(0,C.jsx)("div",{className:"max-h-[min(18rem,40vh)] overflow-y-auto rounded-lg border border-blue-100",children:Ih.map(x=>{let T=x.status==="open"?"\u672A\u5B8C\u6210":x.status==="completed"?"\u4E24\u9879\u5747\u5DF2\u5B8C\u6210":x.status==="missing"?"\u5C1A\u672A\u751F\u6210\u5B8C\u6574\u6E05\u5355":"\u6B63\u5728\u8BFB\u53D6\u76D8\u70B9\u72B6\u6001";return(0,C.jsxs)("div",{className:"flex min-h-11 items-center gap-3 border-b border-blue-50 px-3 py-2 last:border-0",children:[(0,C.jsx)("input",{type:"checkbox","aria-label":`\u9009\u62E9${x.building}`,checked:cl.includes(x.building),disabled:x.disabled||Bt==="submitting"||Bt==="done",onChange:E=>vL(x.building,E.target.checked)}),(0,C.jsxs)("span",{className:"min-w-0 flex-1 break-words text-sm",children:[(0,C.jsx)("strong",{className:"mr-2",children:x.building}),(0,C.jsxs)("span",{className:"text-slate-600",children:[T,x.progress?` \xB7 ${x.progress}`:""]})]})]},x.building)})}),Bt==="done"&&Ch&&(0,C.jsxs)("div",{role:"status",className:"rounded-lg border border-blue-100 bg-blue-50/50 p-3 text-sm",children:[(0,C.jsx)("p",{className:"mb-2 font-medium",children:"\u672C\u6B21\u5B9E\u9645\u53D1\u9001\u7ED3\u679C\uFF08\u6309\u697C\u680B\uFF09"}),(0,C.jsx)("ul",{className:"space-y-1",children:Ch.map(x=>(0,C.jsxs)("li",{className:"break-words",children:[(0,C.jsx)("strong",{children:x.building}),"\uFF1A",tT(x)]},x.building))})]}),Cu&&(0,C.jsx)("p",{role:"alert",className:"break-words text-sm text-red-600",children:Cu})]}):(0,C.jsx)("div",{role:"status",className:"flex flex-wrap items-center gap-2 rounded-lg bg-slate-50 p-3 text-sm",children:Cu?(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)("span",{role:"alert",className:"break-words",children:Cu}),(0,C.jsx)(Z,{size:"sm",variant:"outline",onClick:()=>{if(h?.month!==ja)return;oo(""),Iu("");let x=ja;ku(x).then(T=>{!fl.current||ja!==x||(_e.current.set(x,T),b(T),Iu(x))}).catch(T=>{fl.current&&ja===x&&oo(`\u76D8\u70B9\u8303\u56F4\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5\uFF1A${$e(T)}`)})},children:"\u91CD\u8BD5\u8BFB\u53D6"})]}):(0,C.jsxs)(C.Fragment,{children:[(0,C.jsx)(qt,{className:"h-4 w-4 animate-spin"}),"\u6B63\u5728\u8BFB\u53D6\u697C\u680B\u76D8\u70B9\u8303\u56F4\u2026"]})}),(0,C.jsxs)(Rn,{className:"flex flex-wrap gap-2",children:[(0,C.jsx)(Z,{variant:"outline",disabled:Bt==="submitting",onClick:()=>nd(!1),children:Bt==="done"?"\u5173\u95ED":"\u53D6\u6D88"}),Bt!=="done"&&(0,C.jsx)(Z,{disabled:!SL||Bt==="submitting"||wt,onClick:()=>void bL(),children:Bt==="submitting"?"\u53D1\u9001\u4E2D\u2026":Bt==="error"&&ro.current&&!Mh?"\u4F7F\u7528\u76F8\u540C\u697C\u680B\u91CD\u8BD5":"\u53D1\u9001\u901A\u77E5"})]})]})}),r==="review"&&y?.scope===r&&y.month===a&&y.building===p&&(0,C.jsx)(aL,{open:nL,onOpenChange:td,sheet:y,onSubmitting:x=>{Ot.current===me&&ee(x?"submitting":"ready")},onSaved:x=>{let T={...x,browseLines:x.browseLines??y.browseLines,browseStatus:x.browseStatus??y.browseStatus},E=new Set(y.lines.filter(N=>N.status==="confirmed").map(N=>N.inventory.recordId));T.lines.filter(N=>N.status==="draft"&&E.has(N.inventory.recordId)).forEach(N=>i.delete(`review:${a}:${p}:${N.inventory.recordId}`)),Je.current.set(me,T),Ot.current===me&&(R(T),$(""))}},`undo:${me}`)]})}var rL=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`;var we=M(ne(),1);function oT(e,t){let a=e?.principal;if(!a?.accountId||!a.role||!a.effectiveAuthorization||!Array.isArray(e.allowedBuildings)||e.allowedBuildings.some(s=>!cc.includes(s)))throw new Error("\u706F\u5854\u672A\u8FD4\u56DE\u6709\u6548\u7684\u76D8\u70B9\u8D26\u53F7\u6216\u697C\u680B\u8303\u56F4");let o=[...new Set(e.allowedBuildings)];if(!to(a,"read"))throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u67E5\u770B\u6743\u9650");if(!o.length)throw new Error("\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u53EF\u76D8\u70B9\u7684\u697C\u680B");let{mode:r,readOnlyReason:l}=e;return{principal:{...a,stocktakeReadOnly:t||r!=="active"&&r!=="fixture"||l==="unverified-ledger",stocktakeImpersonating:t},allowedBuildings:o,mode:r,readOnlyReason:l,historyMissing:e.historyMissing===!0,historyRestoring:e.historyRestoring===!0,canImportHistory:r==="readonly"&&e.canImportHistory===!0}}function rT({canImport:e,reload:t}){let[a,o]=(0,ot.useState)(null),[r,l]=(0,ot.useState)(""),[n,s]=(0,ot.useState)(!1),u=(0,ot.useRef)(null);(0,ot.useEffect)(()=>()=>u.current?.abort(),[]);async function i(){if(!e||!a||u.current)return;let d=new AbortController;u.current=d,s(!0),l("");try{await jt.post("/api/inventory-management/stocktake/history-snapshot",a,{headers:{"Content-Type":"application/octet-stream"},signal:d.signal,timeout:9e4}),d.signal.aborted||await t(!0)}catch(m){if(d.signal.aborted)return;let f=m?.response,g=f?.data?.message;l(typeof g=="string"&&g?g:"\u672A\u80FD\u786E\u8BA4\u4E0A\u4F20\u7ED3\u679C\uFF0C\u8BF7\u5237\u65B0\u72B6\u6001\u540E\u91CD\u8BD5"),f?.status===403&&await t()}finally{u.current=null,d.signal.aborted||s(!1)}}return(0,we.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,we.jsx)("h2",{className:"font-semibold",children:"\u76D8\u70B9\u5386\u53F2\u5FEB\u7167\u5C1A\u672A\u5B89\u88C5"}),e?(0,we.jsxs)(we.Fragment,{children:[(0,we.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,we.jsx)("span",{children:"\u9009\u62E9\u672A\u7ECF\u538B\u7F29\u7684\u539F\u59CB JSON \u5FEB\u7167\uFF08\u539F\u540D inventory-stocktake-ledger.json\uFF09"}),(0,we.jsx)(Ha,{type:"file",accept:".json,application/json",disabled:n,onChange:d=>{o(d.currentTarget.files?.[0]??null),l("")}})]}),(0,we.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u4EC5\u63A5\u53D7\u4E0E\u5168\u666F\u505C\u5199\u65F6\u6838\u9A8C\u7ED3\u679C\u4E00\u81F4\u7684\u5FEB\u7167\u3002"})]}):(0,we.jsx)("p",{className:"text-sm text-muted-foreground",children:"\u7BA1\u7406\u5458\u5B89\u88C5\u540E\uFF0C\u8BF7\u5237\u65B0\u67E5\u770B\u76D8\u70B9\u8BB0\u5F55\u3002"}),r&&(0,we.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:r}),(0,we.jsxs)("div",{className:"flex flex-wrap gap-2",children:[e&&(0,we.jsx)(Z,{type:"button",size:"sm",disabled:!a||n,onClick:i,children:n?"\u6B63\u5728\u4E0A\u4F20\u2026":"\u4E0A\u4F20\u5386\u53F2\u5FEB\u7167"}),(0,we.jsx)(Z,{type:"button",size:"sm",variant:"outline",disabled:n,onClick:()=>void t(),children:"\u5237\u65B0\u72B6\u6001"})]})]})}function lT({options:e,session:t}){let[a,o]=(0,ot.useState)(e.readUrl);(0,ot.useEffect)(()=>{let k=()=>o(e.readUrl());return window.addEventListener("popstate",k),()=>window.removeEventListener("popstate",k)},[e]);let r=(0,ot.useMemo)(()=>new URL(a,window.location.origin),[a]),l=r.searchParams.get("scope"),n=l==="review"?"review":"sample",s=r.searchParams.get("month"),u=Mu(s),i=r.searchParams.get("building"),d=i&&t.allowedBuildings.includes(i)?i:t.allowedBuildings[0],m=r.searchParams.get("filter"),[f]=(0,ot.useState)(()=>new at(t.principal,t.principal.stocktakeReadOnly?null:void 0));(0,ot.useEffect)(()=>{function k(S){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...f.values()].some(c=>c.dirty)&&(S.preventDefault(),S.returnValue="")}return window.addEventListener("beforeunload",k),()=>window.removeEventListener("beforeunload",k)},[f]);function g(k,S=!1){let c=new URL(e.readUrl(),window.location.origin);c.searchParams.set("scope",n==="sample"?"focus":"review"),c.searchParams.set("month",u),c.searchParams.set("building",d),c.searchParams.delete("filter");for(let[p,h]of Object.entries(k))c.searchParams.set(p,h);e.navigate("/stocktake?"+c.searchParams.toString(),S),o(e.readUrl())}let L=i!==null&&!t.allowedBuildings.includes(i)?"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u67E5\u770B\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u697C\u680B":s!==null&&s!==u?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u6708\u4EFD\u65E0\u6548":l!==null&&!["sample","focus","review"].includes(l)?"\u94FE\u63A5\u6307\u5B9A\u7684\u76D8\u70B9\u7C7B\u578B\u65E0\u6548":"";return L?(0,we.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,we.jsx)("p",{role:"alert",children:L}),(0,we.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>g({},!0),children:["\u6253\u5F00",u," \xB7 ",d,n==="review"?"\u5E93\u5B58\u6838\u76D8":"\u91CD\u70B9\u62BD\u76D8"]})]}):(0,we.jsx)(qs.Provider,{value:t.principal,children:(0,we.jsx)(gh,{month:u,scope:n,initialBuilding:d,initialFilter:m,allowedBuildings:t.allowedBuildings,drafts:f,onBack:e.onBack,readOnlyReason:t.readOnlyReason,onBuildingChange:k=>g({building:k}),onMonthChange:k=>g({month:k}),onScopeChange:k=>g({scope:k==="sample"?"focus":"review"})})})}function nT({options:e}){let t=!!e.impersonationId,[a,o]=(0,ot.useState)(null),[r,l]=(0,ot.useState)(""),n=(0,ot.useRef)(null),s=(0,ot.useCallback)(async(i=!1)=>{n.current?.abort();let d=new AbortController;n.current=d,i&&o(null);try{let{data:m}=await jt.get("/api/inventory-management/stocktake/session",{signal:d.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(d.signal.aborted)return;let f=oT(m,t);o(f),l("")}catch(m){if(d.signal.aborted)return;o(null);let f=m?.response?.status;l(f===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":f===403?"\u5F53\u524D\u8D26\u53F7\u6CA1\u6709\u5E93\u5B58\u76D8\u70B9\u6743\u9650":f===409?"\u9875\u9762\u767B\u5F55\u8EAB\u4EFD\u5DF2\u53D8\u5316\uFF0C\u8BF7\u5237\u65B0\u540E\u91CD\u8BD5":m instanceof Error&&!f&&!("isAxiosError"in m)?m.message:"\u76D8\u70B9\u8EAB\u4EFD\u8BFB\u53D6\u5931\u8D25\uFF0C\u8BF7\u91CD\u8BD5")}},[t]);if((0,ot.useEffect)(()=>{s(!0);let i=()=>{document.visibilityState!=="hidden"&&s()},d=m=>{n.current?.abort(),o(null),l(m.detail===401?"\u8BF7\u5148\u767B\u5F55\u706F\u5854":"\u5F53\u524D\u8D26\u53F7\u65E0\u6743\u8BFB\u53D6\u8BE5\u76D8\u70B9\u8303\u56F4")};return window.addEventListener("focus",i),window.addEventListener("pageshow",i),document.addEventListener("visibilitychange",i),window.addEventListener("lighthouse-stocktake-access",d),()=>{n.current?.abort(),window.removeEventListener("focus",i),window.removeEventListener("pageshow",i),document.removeEventListener("visibilitychange",i),window.removeEventListener("lighthouse-stocktake-access",d)}},[s]),(0,ot.useEffect)(()=>{if(!a?.historyRestoring)return;let i=window.setTimeout(()=>void s(),1200);return()=>window.clearTimeout(i)},[a,s]),!a)return(0,we.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:r?"alert":"status",children:[r||"\u6B63\u5728\u6838\u5BF9\u76D8\u70B9\u6743\u9650\u2026"," ",r&&(0,we.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void s(!0),children:"\u91CD\u65B0\u8BFB\u53D6"})]});let u=j0(a.principal)+JSON.stringify([a.allowedBuildings,a.principal.stocktakeReadOnly]);return a.historyRestoring?(0,we.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"\u6B63\u5728\u63A5\u5165\u5168\u666F\u76D8\u70B9\u5386\u53F2\u2026"}):a.historyMissing?(0,we.jsx)(rT,{canImport:a.canImportHistory===!0,reload:s},u+a.canImportHistory):(0,we.jsx)(lT,{options:e,session:a},u)}function kq(e,t){let a=document.createElement("style");a.textContent=rL;let o=document.createElement("div");o.className="lh-stocktake";let r=document.createElement("div");r.className="lh-stocktake",e.append(a,o),document.body.append(r);let l=jt.interceptors.request.use(s=>(s.headers.set("X-Clipflow-Impersonation",t.impersonationId||""),s)),n=(0,lL.createRoot)(o);return n.render((0,we.jsx)(zs.Provider,{value:r,children:(0,we.jsx)(nT,{options:t})})),()=>{n.unmount(),jt.interceptors.request.eject(l),r.remove(),a.remove(),o.remove()}}export{kq as mountStocktake};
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
