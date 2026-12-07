const __vite__mapDeps=(i,m=__vite__mapDeps,d=(m.f||(m.f=["part-v2-DJ5IcY9J.js","part-v2-DiTOc_xa.js","res-v2-BkaS2vqV.css"])))=>i.map(i=>d[i]);
import{bn as pk}from"./part-v2-DiTOc_xa.js";var hk=Object.create,Xs=Object.defineProperty,mk=Object.getOwnPropertyDescriptor,gk=Object.getOwnPropertyNames,vk=Object.getPrototypeOf,bk=Object.prototype.hasOwnProperty,yk=(r,l,o)=>l in r?Xs(r,l,{enumerable:!0,configurable:!0,writable:!0,value:o}):r[l]=o,GE=(r=>typeof require<"u"?require:typeof Proxy<"u"?new Proxy(r,{get:(l,o)=>(typeof require<"u"?require:l)[o]}):r)(function(r){if(typeof require<"u")return require.apply(this,arguments);throw Error('Dynamic require of "'+r+'" is not supported')}),en=(r,l)=>()=>(l||r((l={exports:{}}).exports,l),l.exports),kk=(r,l)=>{for(var o in l)Xs(r,o,{get:l[o],enumerable:!0})},wk=(r,l,o,s)=>{if(l&&typeof l=="object"||typeof l=="function")for(let c of gk(l))!bk.call(r,c)&&c!==o&&Xs(r,c,{get:()=>l[c],enumerable:!(s=mk(l,c))||s.enumerable});return r},oe=(r,l,o)=>(o=r!=null?hk(vk(r)):{},wk(l||!r||!r.__esModule?Xs(o,"default",{value:r,enumerable:!0}):o,r)),oa=(r,l,o)=>yk(r,typeof l!="symbol"?l+"":l,o);function xk(r){var c;let l=r.trim().replace(/\s+/g," ");if(!l)return"未配置库房";let o=l.split(/\s*[·|｜]\s*/)[0];if(o!==l)return o;let s=l.match(/^(.+?(?:储藏间|储存间|储藏室|值班室|强电间|弱电间|空调间|冷冻站|配电间|仓库|总库|库房))[-\s]*\d+(?:F|层)?[-\s]\d+(?:F|层)?$/i);return s?s[1]:((c=l.match(/^([A-Z]-\d+)-\d+-\d+$/i))==null?void 0:c[1])||l}function ai(r){return r&&JSON.stringify([r.scope||"sample",r.month,r.building,r.seed,r.createdAt])}function Us(r,l){var c,d;if(!((c=l==null?void 0:l.photos)!=null&&c.length)||l.inventory.recordId!==r.inventory.recordId||l.inventory.building!==r.inventory.building||l.inventory.specialty!==r.inventory.specialty)return r;let o=new Set((d=r.photos)==null?void 0:d.map(f=>f.id)),s=l.photos.filter(f=>!o.has(f.id));return s.length?{...r,photos:[...r.photos||[],...s]}:r}function lg(r,l){if(!r||!l||ai(r)!==ai(l))return r;let o=new Map(l.lines.map(d=>[d.inventory.recordId,d])),s=l.version>r.version&&l.lines.length===r.lines.length&&r.lines.every(d=>{let f=o.get(d.inventory.recordId);return f&&f.inventory.building===d.inventory.building&&f.inventory.specialty===d.inventory.specialty}),c=r.lines.map(d=>{let f=o.get(d.inventory.recordId);return f&&s&&f.version>=d.version?Us(f,d):Us(d,f)});return{...s?l:r,lines:c}}function Ek(r,l,o){let s=new Set(o.map(d=>d.recordId)),c=new Set(r.filter(d=>d.status==="confirmed").map(d=>d.inventory.recordId));return l.filter(d=>c.has(d)&&!s.has(d))}var Xd=()=>new Date(Date.now()+8*36e5).toISOString().slice(0,7);function Ck(r){let l=new Map;for(let o of r){let s=l.get(o.error)||[];s.push(o.building),l.set(o.error,s)}return[...l].map(([o,s])=>`${s.join("、")}：${o}`).join("；")}function og(r,l){let[o,s]=r.split("-").map(Number);return new Date(Date.UTC(o,s-1+l,1)).toISOString().slice(0,7)}function p0(r,l=Xd()){return r&&/^20\d{2}-(0[1-9]|1[0-2])$/.test(r)&&r<=l?r:l}function Sk(r){return xk(r)}var Fk=new Intl.Collator("zh-CN",{numeric:!0});function Dk(r){let l=new Map;for(let s of r){let c=Sk(s.inventory.location),d=l.get(c)||[];d.push(s),l.set(c,d)}let o=Fk.compare;return[...l].sort(([s],[c])=>o(s,c)).map(([s,c])=>({name:s,total:c.length,confirmed:c.filter(d=>d.status==="confirmed").length,lines:c.sort((d,f)=>o(d.inventory.location,f.inventory.location)||o(d.inventory.sku,f.inventory.sku)||o(d.inventory.recordId,f.inventory.recordId))}))}function Ak(r,l,o){let s=0,c=(l-1)*o,d=c+o;return r.flatMap(f=>{let h=Math.max(0,c-s),v=Math.min(f.lines.length,d-s);return s+=f.lines.length,v>h?[{...f,lines:f.lines.slice(h,v)}]:[]})}function h0(r,l){var o,s,c,d;return l.quantity.trim()!==(r.actualQuantity===null?"":String(r.actualQuantity))||((o=l.person)==null?void 0:o.recordId)!==((s=r.confirmer)==null?void 0:s.recordId)||((c=l.person)==null?void 0:c.openId)!==((d=r.confirmer)==null?void 0:d.openId)||l.note!==r.note}function Id(r,l){return l.quantityUnit===void 0?!!r.quantityReviewRequired:l.quantityUnit!==r.inventory.unit}function Bk(r,l){return r.lines.filter(o=>o.status==="draft").map(o=>{let s=l.get(`review:${r.month}:${r.building}:${o.inventory.recordId}`);if(s&&!Id(o,s)&&s.baseVersion!==void 0&&s.baseVersion!==o.version)throw new Error(`${o.inventory.name}：草稿版本已变化，请先核对该条记录`);let c=s&&!Id(o,s)?m0(s.quantity)??o.actualQuantity:o.actualQuantity,d=(s==null?void 0:s.note)??o.note;if(c!==null&&Math.abs(c-o.inventory.quantity)>1e-6&&!d.trim())throw new Error(`${o.inventory.name}：请填写差异说明`);return{recordId:o.inventory.recordId,expectedVersion:o.version,expectedBookQuantity:o.inventory.quantity,actualQuantity:c,confirmer:s?s.person:o.confirmer,note:d}})}function m0(r){if(!r.trim())return null;if(!/^\d+(\.\d{1,3})?$/.test(r.trim())||Number(r)>1e12)throw new Error("实际数量须为非负数，最多三位小数");return Number(r)}function Nk(r,l,o){let s=o.trim().toLocaleLowerCase();return r.filter(c=>{var d;if(l==="pending"&&c.status!=="draft"||l==="confirmed"&&c.status!=="confirmed")return!1;if(["surplus","shortage","matched"].includes(l)){if(c.status!=="confirmed"||c.actualQuantity===null)return!1;let f=c.actualQuantity-c.inventory.quantity;if(l==="surplus"&&f<=1e-6||l==="shortage"&&f>=-1e-6||l==="matched"&&Math.abs(f)>1e-6)return!1}return l==="difference"&&(c.actualQuantity===null||Math.abs(c.actualQuantity-c.inventory.quantity)<1e-6)?!1:!s||[c.inventory.name,c.inventory.sku,c.inventory.location,c.inventory.specification,(d=c.confirmer)==null?void 0:d.name].join(" ").toLocaleLowerCase().includes(s)})}function yr(r){var c,d,f,h,v;let l=r||{},o=(d=(c=l.response)==null?void 0:c.data)==null?void 0:d.message;if(typeof o=="string")return o;if(Array.isArray(o))return o.join("；");let s=(h=(f=l.response)==null?void 0:f.data)==null?void 0:h.detail;return typeof s=="string"&&s!=="Bad Request"?s:((v=l.response)==null?void 0:v.status)===400?"盘点请求格式未被接收，请刷新清单后重试":["ECONNABORTED","ETIMEDOUT"].includes(l.code||"")||l.name==="TimeoutError"?"请求超时，保存结果待确认，请保留草稿并重试":l.message||"未能确认保存结果，请保留草稿并重试"}var _k=en(r=>{var l=Symbol.for("react.transitional.element"),o=Symbol.for("react.portal"),s=Symbol.for("react.fragment"),c=Symbol.for("react.strict_mode"),d=Symbol.for("react.profiler"),f=Symbol.for("react.consumer"),h=Symbol.for("react.context"),v=Symbol.for("react.forward_ref"),b=Symbol.for("react.suspense"),m=Symbol.for("react.memo"),w=Symbol.for("react.lazy"),k=Symbol.for("react.activity"),A=Symbol.iterator;function O(C){return C===null||typeof C!="object"?null:(C=A&&C[A]||C["@@iterator"],typeof C=="function"?C:null)}var x={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},V=Object.assign,y={};function z(C,T,$){this.props=C,this.context=T,this.refs=y,this.updater=$||x}z.prototype.isReactComponent={},z.prototype.setState=function(C,T){if(typeof C!="object"&&typeof C!="function"&&C!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,C,T,"setState")},z.prototype.forceUpdate=function(C){this.updater.enqueueForceUpdate(this,C,"forceUpdate")};function M(){}M.prototype=z.prototype;function W(C,T,$){this.props=C,this.context=T,this.refs=y,this.updater=$||x}var le=W.prototype=new M;le.constructor=W,V(le,z.prototype),le.isPureReactComponent=!0;var ee=Array.isArray;function J(){}var Q={H:null,A:null,T:null,S:null},ge=Object.prototype.hasOwnProperty;function be(C,T,$){var Z=$.ref;return{$$typeof:l,type:C,key:T,ref:Z!==void 0?Z:null,props:$}}function _e(C,T){return be(C.type,T,C.props)}function Re(C){return typeof C=="object"&&C!==null&&C.$$typeof===l}function G(C){var T={"=":"=0",":":"=2"};return"$"+C.replace(/[=:]/g,function($){return T[$]})}var pe=/\/+/g;function xe(C,T){return typeof C=="object"&&C!==null&&C.key!=null?G(""+C.key):T.toString(36)}function R(C){switch(C.status){case"fulfilled":return C.value;case"rejected":throw C.reason;default:switch(typeof C.status=="string"?C.then(J,J):(C.status="pending",C.then(function(T){C.status==="pending"&&(C.status="fulfilled",C.value=T)},function(T){C.status==="pending"&&(C.status="rejected",C.reason=T)})),C.status){case"fulfilled":return C.value;case"rejected":throw C.reason}}throw C}function q(C,T,$,Z,X){var Y=typeof C;(Y==="undefined"||Y==="boolean")&&(C=null);var Se=!1;if(C===null)Se=!0;else switch(Y){case"bigint":case"string":case"number":Se=!0;break;case"object":switch(C.$$typeof){case l:case o:Se=!0;break;case w:return Se=C._init,q(Se(C._payload),T,$,Z,X)}}if(Se)return X=X(C),Se=Z===""?"."+xe(C,0):Z,ee(X)?($="",Se!=null&&($=Se.replace(pe,"$&/")+"/"),q(X,T,$,"",function(tt){return tt})):X!=null&&(Re(X)&&(X=_e(X,$+(X.key==null||C&&C.key===X.key?"":(""+X.key).replace(pe,"$&/")+"/")+Se)),T.push(X)),1;Se=0;var He=Z===""?".":Z+":";if(ee(C))for(var Me=0;Me<C.length;Me++)Z=C[Me],Y=He+xe(Z,Me),Se+=q(Z,T,$,Y,X);else if(Me=O(C),typeof Me=="function")for(C=Me.call(C),Me=0;!(Z=C.next()).done;)Z=Z.value,Y=He+xe(Z,Me++),Se+=q(Z,T,$,Y,X);else if(Y==="object"){if(typeof C.then=="function")return q(R(C),T,$,Z,X);throw T=String(C),Error("Objects are not valid as a React child (found: "+(T==="[object Object]"?"object with keys {"+Object.keys(C).join(", ")+"}":T)+"). If you meant to render a collection of children, use an array instead.")}return Se}function B(C,T,$){if(C==null)return C;var Z=[],X=0;return q(C,Z,"","",function(Y){return T.call($,Y,X++)}),Z}function fe(C){if(C._status===-1){var T=C._result;T=T(),T.then(function($){(C._status===0||C._status===-1)&&(C._status=1,C._result=$)},function($){(C._status===0||C._status===-1)&&(C._status=2,C._result=$)}),C._status===-1&&(C._status=0,C._result=T)}if(C._status===1)return C._result.default;throw C._result}var ve=typeof reportError=="function"?reportError:function(C){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var T=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof C=="object"&&C!==null&&typeof C.message=="string"?String(C.message):String(C),error:C});if(!window.dispatchEvent(T))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",C);return}console.error(C)},ae={map:B,forEach:function(C,T,$){B(C,function(){T.apply(this,arguments)},$)},count:function(C){var T=0;return B(C,function(){T++}),T},toArray:function(C){return B(C,function(T){return T})||[]},only:function(C){if(!Re(C))throw Error("React.Children.only expected to receive a single React element child.");return C}};r.Activity=k,r.Children=ae,r.Component=z,r.Fragment=s,r.Profiler=d,r.PureComponent=W,r.StrictMode=c,r.Suspense=b,r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Q,r.__COMPILER_RUNTIME={__proto__:null,c:function(C){return Q.H.useMemoCache(C)}},r.cache=function(C){return function(){return C.apply(null,arguments)}},r.cacheSignal=function(){return null},r.cloneElement=function(C,T,$){if(C==null)throw Error("The argument must be a React element, but you passed "+C+".");var Z=V({},C.props),X=C.key;if(T!=null)for(Y in T.key!==void 0&&(X=""+T.key),T)!ge.call(T,Y)||Y==="key"||Y==="__self"||Y==="__source"||Y==="ref"&&T.ref===void 0||(Z[Y]=T[Y]);var Y=arguments.length-2;if(Y===1)Z.children=$;else if(1<Y){for(var Se=Array(Y),He=0;He<Y;He++)Se[He]=arguments[He+2];Z.children=Se}return be(C.type,X,Z)},r.createContext=function(C){return C={$$typeof:h,_currentValue:C,_currentValue2:C,_threadCount:0,Provider:null,Consumer:null},C.Provider=C,C.Consumer={$$typeof:f,_context:C},C},r.createElement=function(C,T,$){var Z,X={},Y=null;if(T!=null)for(Z in T.key!==void 0&&(Y=""+T.key),T)ge.call(T,Z)&&Z!=="key"&&Z!=="__self"&&Z!=="__source"&&(X[Z]=T[Z]);var Se=arguments.length-2;if(Se===1)X.children=$;else if(1<Se){for(var He=Array(Se),Me=0;Me<Se;Me++)He[Me]=arguments[Me+2];X.children=He}if(C&&C.defaultProps)for(Z in Se=C.defaultProps,Se)X[Z]===void 0&&(X[Z]=Se[Z]);return be(C,Y,X)},r.createRef=function(){return{current:null}},r.forwardRef=function(C){return{$$typeof:v,render:C}},r.isValidElement=Re,r.lazy=function(C){return{$$typeof:w,_payload:{_status:-1,_result:C},_init:fe}},r.memo=function(C,T){return{$$typeof:m,type:C,compare:T===void 0?null:T}},r.startTransition=function(C){var T=Q.T,$={};Q.T=$;try{var Z=C(),X=Q.S;X!==null&&X($,Z),typeof Z=="object"&&Z!==null&&typeof Z.then=="function"&&Z.then(J,ve)}catch(Y){ve(Y)}finally{T!==null&&$.types!==null&&(T.types=$.types),Q.T=T}},r.unstable_useCacheRefresh=function(){return Q.H.useCacheRefresh()},r.use=function(C){return Q.H.use(C)},r.useActionState=function(C,T,$){return Q.H.useActionState(C,T,$)},r.useCallback=function(C,T){return Q.H.useCallback(C,T)},r.useContext=function(C){return Q.H.useContext(C)},r.useDebugValue=function(){},r.useDeferredValue=function(C,T){return Q.H.useDeferredValue(C,T)},r.useEffect=function(C,T){return Q.H.useEffect(C,T)},r.useEffectEvent=function(C){return Q.H.useEffectEvent(C)},r.useId=function(){return Q.H.useId()},r.useImperativeHandle=function(C,T,$){return Q.H.useImperativeHandle(C,T,$)},r.useInsertionEffect=function(C,T){return Q.H.useInsertionEffect(C,T)},r.useLayoutEffect=function(C,T){return Q.H.useLayoutEffect(C,T)},r.useMemo=function(C,T){return Q.H.useMemo(C,T)},r.useOptimistic=function(C,T){return Q.H.useOptimistic(C,T)},r.useReducer=function(C,T,$){return Q.H.useReducer(C,T,$)},r.useRef=function(C){return Q.H.useRef(C)},r.useState=function(C){return Q.H.useState(C)},r.useSyncExternalStore=function(C,T,$){return Q.H.useSyncExternalStore(C,T,$)},r.useTransition=function(){return Q.H.useTransition()},r.version="19.2.4"}),Ae=en((r,l)=>{l.exports=_k()}),Rk=en(r=>{function l(R,q){var B=R.length;R.push(q);e:for(;0<B;){var fe=B-1>>>1,ve=R[fe];if(0<c(ve,q))R[fe]=q,R[B]=ve,B=fe;else break e}}function o(R){return R.length===0?null:R[0]}function s(R){if(R.length===0)return null;var q=R[0],B=R.pop();if(B!==q){R[0]=B;e:for(var fe=0,ve=R.length,ae=ve>>>1;fe<ae;){var C=2*(fe+1)-1,T=R[C],$=C+1,Z=R[$];if(0>c(T,B))$<ve&&0>c(Z,T)?(R[fe]=Z,R[$]=B,fe=$):(R[fe]=T,R[C]=B,fe=C);else if($<ve&&0>c(Z,B))R[fe]=Z,R[$]=B,fe=$;else break e}}return q}function c(R,q){var B=R.sortIndex-q.sortIndex;return B!==0?B:R.id-q.id}r.unstable_now=void 0,typeof performance=="object"&&typeof performance.now=="function"?(d=performance,r.unstable_now=function(){return d.now()}):(f=Date,h=f.now(),r.unstable_now=function(){return f.now()-h});var d,f,h,v=[],b=[],m=1,w=null,k=3,A=!1,O=!1,x=!1,V=!1,y=typeof setTimeout=="function"?setTimeout:null,z=typeof clearTimeout=="function"?clearTimeout:null,M=typeof setImmediate<"u"?setImmediate:null;function W(R){for(var q=o(b);q!==null;){if(q.callback===null)s(b);else if(q.startTime<=R)s(b),q.sortIndex=q.expirationTime,l(v,q);else break;q=o(b)}}function le(R){if(x=!1,W(R),!O)if(o(v)!==null)O=!0,ee||(ee=!0,Re());else{var q=o(b);q!==null&&xe(le,q.startTime-R)}}var ee=!1,J=-1,Q=5,ge=-1;function be(){return V?!0:!(r.unstable_now()-ge<Q)}function _e(){if(V=!1,ee){var R=r.unstable_now();ge=R;var q=!0;try{e:{O=!1,x&&(x=!1,z(J),J=-1),A=!0;var B=k;try{t:{for(W(R),w=o(v);w!==null&&!(w.expirationTime>R&&be());){var fe=w.callback;if(typeof fe=="function"){w.callback=null,k=w.priorityLevel;var ve=fe(w.expirationTime<=R);if(R=r.unstable_now(),typeof ve=="function"){w.callback=ve,W(R),q=!0;break t}w===o(v)&&s(v),W(R)}else s(v);w=o(v)}if(w!==null)q=!0;else{var ae=o(b);ae!==null&&xe(le,ae.startTime-R),q=!1}}break e}finally{w=null,k=B,A=!1}q=void 0}}finally{q?Re():ee=!1}}}var Re;typeof M=="function"?Re=function(){M(_e)}:typeof MessageChannel<"u"?(G=new MessageChannel,pe=G.port2,G.port1.onmessage=_e,Re=function(){pe.postMessage(null)}):Re=function(){y(_e,0)};var G,pe;function xe(R,q){J=y(function(){R(r.unstable_now())},q)}r.unstable_IdlePriority=5,r.unstable_ImmediatePriority=1,r.unstable_LowPriority=4,r.unstable_NormalPriority=3,r.unstable_Profiling=null,r.unstable_UserBlockingPriority=2,r.unstable_cancelCallback=function(R){R.callback=null},r.unstable_forceFrameRate=function(R){0>R||125<R?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):Q=0<R?Math.floor(1e3/R):5},r.unstable_getCurrentPriorityLevel=function(){return k},r.unstable_next=function(R){switch(k){case 1:case 2:case 3:var q=3;break;default:q=k}var B=k;k=q;try{return R()}finally{k=B}},r.unstable_requestPaint=function(){V=!0},r.unstable_runWithPriority=function(R,q){switch(R){case 1:case 2:case 3:case 4:case 5:break;default:R=3}var B=k;k=R;try{return q()}finally{k=B}},r.unstable_scheduleCallback=function(R,q,B){var fe=r.unstable_now();switch(typeof B=="object"&&B!==null?(B=B.delay,B=typeof B=="number"&&0<B?fe+B:fe):B=fe,R){case 1:var ve=-1;break;case 2:ve=250;break;case 5:ve=1073741823;break;case 4:ve=1e4;break;default:ve=5e3}return ve=B+ve,R={id:m++,callback:q,priorityLevel:R,startTime:B,expirationTime:ve,sortIndex:-1},B>fe?(R.sortIndex=B,l(b,R),o(v)===null&&R===o(b)&&(x?(z(J),J=-1):x=!0,xe(le,B-fe))):(R.sortIndex=ve,l(v,R),O||A||(O=!0,ee||(ee=!0,Re()))),R},r.unstable_shouldYield=be,r.unstable_wrapCallback=function(R){var q=k;return function(){var B=k;k=q;try{return R.apply(this,arguments)}finally{k=B}}}}),jk=en((r,l)=>{l.exports=Rk()}),Ok=en(r=>{var l=Ae();function o(b){var m="https://react.dev/errors/"+b;if(1<arguments.length){m+="?args[]="+encodeURIComponent(arguments[1]);for(var w=2;w<arguments.length;w++)m+="&args[]="+encodeURIComponent(arguments[w])}return"Minified React error #"+b+"; visit "+m+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function s(){}var c={d:{f:s,r:function(){throw Error(o(522))},D:s,C:s,L:s,m:s,X:s,S:s,M:s},p:0,findDOMNode:null},d=Symbol.for("react.portal");function f(b,m,w){var k=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:d,key:k==null?null:""+k,children:b,containerInfo:m,implementation:w}}var h=l.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function v(b,m){if(b==="font")return"";if(typeof m=="string")return m==="use-credentials"?m:""}r.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=c,r.createPortal=function(b,m){var w=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!m||m.nodeType!==1&&m.nodeType!==9&&m.nodeType!==11)throw Error(o(299));return f(b,m,null,w)},r.flushSync=function(b){var m=h.T,w=c.p;try{if(h.T=null,c.p=2,b)return b()}finally{h.T=m,c.p=w,c.d.f()}},r.preconnect=function(b,m){typeof b=="string"&&(m?(m=m.crossOrigin,m=typeof m=="string"?m==="use-credentials"?m:"":void 0):m=null,c.d.C(b,m))},r.prefetchDNS=function(b){typeof b=="string"&&c.d.D(b)},r.preinit=function(b,m){if(typeof b=="string"&&m&&typeof m.as=="string"){var w=m.as,k=v(w,m.crossOrigin),A=typeof m.integrity=="string"?m.integrity:void 0,O=typeof m.fetchPriority=="string"?m.fetchPriority:void 0;w==="style"?c.d.S(b,typeof m.precedence=="string"?m.precedence:void 0,{crossOrigin:k,integrity:A,fetchPriority:O}):w==="script"&&c.d.X(b,{crossOrigin:k,integrity:A,fetchPriority:O,nonce:typeof m.nonce=="string"?m.nonce:void 0})}},r.preinitModule=function(b,m){if(typeof b=="string")if(typeof m=="object"&&m!==null){if(m.as==null||m.as==="script"){var w=v(m.as,m.crossOrigin);c.d.M(b,{crossOrigin:w,integrity:typeof m.integrity=="string"?m.integrity:void 0,nonce:typeof m.nonce=="string"?m.nonce:void 0})}}else m==null&&c.d.M(b)},r.preload=function(b,m){if(typeof b=="string"&&typeof m=="object"&&m!==null&&typeof m.as=="string"){var w=m.as,k=v(w,m.crossOrigin);c.d.L(b,w,{crossOrigin:k,integrity:typeof m.integrity=="string"?m.integrity:void 0,nonce:typeof m.nonce=="string"?m.nonce:void 0,type:typeof m.type=="string"?m.type:void 0,fetchPriority:typeof m.fetchPriority=="string"?m.fetchPriority:void 0,referrerPolicy:typeof m.referrerPolicy=="string"?m.referrerPolicy:void 0,imageSrcSet:typeof m.imageSrcSet=="string"?m.imageSrcSet:void 0,imageSizes:typeof m.imageSizes=="string"?m.imageSizes:void 0,media:typeof m.media=="string"?m.media:void 0})}},r.preloadModule=function(b,m){if(typeof b=="string")if(m){var w=v(m.as,m.crossOrigin);c.d.m(b,{as:typeof m.as=="string"&&m.as!=="script"?m.as:void 0,crossOrigin:w,integrity:typeof m.integrity=="string"?m.integrity:void 0})}else c.d.m(b)},r.requestFormReset=function(b){c.d.r(b)},r.unstable_batchedUpdates=function(b,m){return b(m)},r.useFormState=function(b,m,w){return h.H.useFormState(b,m,w)},r.useFormStatus=function(){return h.H.useHostTransitionStatus()},r.version="19.2.4"}),Ys=en((r,l)=>{function o(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(o)}catch(s){console.error(s)}}o(),l.exports=Ok()}),Tk=en(r=>{var l=jk(),o=Ae(),s=Ys();function c(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var n=2;n<arguments.length;n++)t+="&args[]="+encodeURIComponent(arguments[n])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function d(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function f(e){var t=e,n=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(n=t.return),e=t.return;while(e)}return t.tag===3?n:null}function h(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function v(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function b(e){if(f(e)!==e)throw Error(c(188))}function m(e){var t=e.alternate;if(!t){if(t=f(e),t===null)throw Error(c(188));return t!==e?null:e}for(var n=e,a=t;;){var i=n.return;if(i===null)break;var u=i.alternate;if(u===null){if(a=i.return,a!==null){n=a;continue}break}if(i.child===u.child){for(u=i.child;u;){if(u===n)return b(i),e;if(u===a)return b(i),t;u=u.sibling}throw Error(c(188))}if(n.return!==a.return)n=i,a=u;else{for(var p=!1,g=i.child;g;){if(g===n){p=!0,n=i,a=u;break}if(g===a){p=!0,a=i,n=u;break}g=g.sibling}if(!p){for(g=u.child;g;){if(g===n){p=!0,n=u,a=i;break}if(g===a){p=!0,a=u,n=i;break}g=g.sibling}if(!p)throw Error(c(189))}}if(n.alternate!==a)throw Error(c(190))}if(n.tag!==3)throw Error(c(188));return n.stateNode.current===n?e:t}function w(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=w(e),t!==null)return t;e=e.sibling}return null}var k=Object.assign,A=Symbol.for("react.element"),O=Symbol.for("react.transitional.element"),x=Symbol.for("react.portal"),V=Symbol.for("react.fragment"),y=Symbol.for("react.strict_mode"),z=Symbol.for("react.profiler"),M=Symbol.for("react.consumer"),W=Symbol.for("react.context"),le=Symbol.for("react.forward_ref"),ee=Symbol.for("react.suspense"),J=Symbol.for("react.suspense_list"),Q=Symbol.for("react.memo"),ge=Symbol.for("react.lazy"),be=Symbol.for("react.activity"),_e=Symbol.for("react.memo_cache_sentinel"),Re=Symbol.iterator;function G(e){return e===null||typeof e!="object"?null:(e=Re&&e[Re]||e["@@iterator"],typeof e=="function"?e:null)}var pe=Symbol.for("react.client.reference");function xe(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===pe?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case V:return"Fragment";case z:return"Profiler";case y:return"StrictMode";case ee:return"Suspense";case J:return"SuspenseList";case be:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case x:return"Portal";case W:return e.displayName||"Context";case M:return(e._context.displayName||"Context")+".Consumer";case le:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case Q:return t=e.displayName||null,t!==null?t:xe(e.type)||"Memo";case ge:t=e._payload,e=e._init;try{return xe(e(t))}catch{}}return null}var R=Array.isArray,q=o.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,B=s.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,fe={pending:!1,data:null,method:null,action:null},ve=[],ae=-1;function C(e){return{current:e}}function T(e){0>ae||(e.current=ve[ae],ve[ae]=null,ae--)}function $(e,t){ae++,ve[ae]=e.current,e.current=t}var Z=C(null),X=C(null),Y=C(null),Se=C(null);function He(e,t){switch($(Y,t),$(X,e),$(Z,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?Am(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=Am(t),e=Bm(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}T(Z),$(Z,e)}function Me(){T(Z),T(X),T(Y)}function tt(e){e.memoizedState!==null&&$(Se,e);var t=Z.current,n=Bm(t,e.type);t!==n&&($(X,e),$(Z,n))}function Ve(e){X.current===e&&(T(Z),T(X)),Se.current===e&&(T(Se),Ko._currentValue=fe)}var xr,yt;function rt(e){if(xr===void 0)try{throw Error()}catch(n){var t=n.stack.trim().match(/\n( *(at )?)/);xr=t&&t[1]||"",yt=-1<n.stack.indexOf(`
    at`)?" (<anonymous>)":-1<n.stack.indexOf("@")?"@unknown:0:0":""}return`
`+xr+e+yt}var te=!1;function Ge(e,t){if(!e||te)return"";te=!0;var n=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var a={DetermineComponentFrameRoot:function(){try{if(t){var H=function(){throw Error()};if(Object.defineProperty(H.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(H,[])}catch(P){var j=P}Reflect.construct(e,[],H)}else{try{H.call()}catch(P){j=P}e.call(H.prototype)}}else{try{throw Error()}catch(P){j=P}(H=e())&&typeof H.catch=="function"&&H.catch(function(){})}}catch(P){if(P&&j&&typeof P.stack=="string")return[P.stack,j.stack]}return[null,null]}};a.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var i=Object.getOwnPropertyDescriptor(a.DetermineComponentFrameRoot,"name");i&&i.configurable&&Object.defineProperty(a.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var u=a.DetermineComponentFrameRoot(),p=u[0],g=u[1];if(p&&g){var E=p.split(`
`),_=g.split(`
`);for(i=a=0;a<E.length&&!E[a].includes("DetermineComponentFrameRoot");)a++;for(;i<_.length&&!_[i].includes("DetermineComponentFrameRoot");)i++;if(a===E.length||i===_.length)for(a=E.length-1,i=_.length-1;1<=a&&0<=i&&E[a]!==_[i];)i--;for(;1<=a&&0<=i;a--,i--)if(E[a]!==_[i]){if(a!==1||i!==1)do if(a--,i--,0>i||E[a]!==_[i]){var I=`
`+E[a].replace(" at new "," at ");return e.displayName&&I.includes("<anonymous>")&&(I=I.replace("<anonymous>",e.displayName)),I}while(1<=a&&0<=i);break}}}finally{te=!1,Error.prepareStackTrace=n}return(n=e?e.displayName||e.name:"")?rt(n):""}function nt(e,t){switch(e.tag){case 26:case 27:case 5:return rt(e.type);case 16:return rt("Lazy");case 13:return e.child!==t&&t!==null?rt("Suspense Fallback"):rt("Suspense");case 19:return rt("SuspenseList");case 0:case 15:return Ge(e.type,!1);case 11:return Ge(e.type.render,!1);case 1:return Ge(e.type,!0);case 31:return rt("Activity");default:return""}}function Je(e){try{var t="",n=null;do t+=nt(e,n),n=e,e=e.return;while(e);return t}catch(a){return`
Error generating stack: `+a.message+`
`+a.stack}}var jr=Object.prototype.hasOwnProperty,ut=l.unstable_scheduleCallback,Pt=l.unstable_cancelCallback,to=l.unstable_shouldYield,ma=l.unstable_requestPaint,qt=l.unstable_now,Qa=l.unstable_getCurrentPriorityLevel,_n=l.unstable_ImmediatePriority,ro=l.unstable_UserBlockingPriority,ga=l.unstable_NormalPriority,du=l.unstable_LowPriority,va=l.unstable_IdlePriority,fu=l.log,no=l.unstable_setDisableYieldValue,tn=null,Rt=null;function Or(e){if(typeof fu=="function"&&no(e),Rt&&typeof Rt.setStrictMode=="function")try{Rt.setStrictMode(tn,e)}catch{}}var jt=Math.clz32?Math.clz32:Ot,ao=Math.log,Ka=Math.LN2;function Ot(e){return e>>>=0,e===0?32:31-(ao(e)/Ka|0)|0}var je=256,Fe=262144,Ga=4194304;function Vr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Wr(e,t,n){var a=e.pendingLanes;if(a===0)return 0;var i=0,u=e.suspendedLanes,p=e.pingedLanes;e=e.warmLanes;var g=a&134217727;return g!==0?(a=g&~u,a!==0?i=Vr(a):(p&=g,p!==0?i=Vr(p):n||(n=g&~e,n!==0&&(i=Vr(n))))):(g=a&~u,g!==0?i=Vr(g):p!==0?i=Vr(p):n||(n=a&~e,n!==0&&(i=Vr(n)))),i===0?0:t!==0&&t!==i&&(t&u)===0&&(u=i&-i,n=t&-t,u>=n||u===32&&(n&4194048)!==0)?t:i}function cr(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function Ja(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function kt(){var e=Ga;return Ga<<=1,(Ga&62914560)===0&&(Ga=4194304),e}function Er(e){for(var t=[],n=0;31>n;n++)t.push(e);return t}function ba(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function Xa(e,t,n,a,i,u){var p=e.pendingLanes;e.pendingLanes=n,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=n,e.entangledLanes&=n,e.errorRecoveryDisabledLanes&=n,e.shellSuspendCounter=0;var g=e.entanglements,E=e.expirationTimes,_=e.hiddenUpdates;for(n=p&~n;0<n;){var I=31-jt(n),H=1<<I;g[I]=0,E[I]=-1;var j=_[I];if(j!==null)for(_[I]=null,I=0;I<j.length;I++){var P=j[I];P!==null&&(P.lane&=-536870913)}n&=~H}a!==0&&Tr(e,a,0),u!==0&&i===0&&e.tag!==0&&(e.suspendedLanes|=u&~(p&~t))}function Tr(e,t,n){e.pendingLanes|=t,e.suspendedLanes&=~t;var a=31-jt(t);e.entangledLanes|=t,e.entanglements[a]=e.entanglements[a]|1073741824|n&261930}function rn(e,t){var n=e.entangledLanes|=t;for(e=e.entanglements;n;){var a=31-jt(n),i=1<<a;i&t|e[a]&t&&(e[a]|=t),n&=~i}}function lo(e,t){var n=t&-t;return n=(n&42)!==0?1:oo(n),(n&(e.suspendedLanes|t))!==0?0:n}function oo(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function io(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function pi(){var e=B.p;return e!==0?e:(e=window.event,e===void 0?32:Ym(e.type))}function so(e,t){var n=B.p;try{return B.p=e,t()}finally{B.p=n}}var dr=Math.random().toString(36).slice(2),wt="__reactFiber$"+dr,xt="__reactProps$"+dr,Qr="__reactContainer$"+dr,Pr="__reactEvents$"+dr,hi="__reactListeners$"+dr,pu="__reactHandles$"+dr,ya="__reactResources$"+dr,Rn="__reactMarker$"+dr;function uo(e){delete e[wt],delete e[xt],delete e[Pr],delete e[hi],delete e[pu]}function jn(e){var t=e[wt];if(t)return t;for(var n=e.parentNode;n;){if(t=n[Qr]||n[wt]){if(n=t.alternate,t.child!==null||n!==null&&n.child!==null)for(e=Pm(e);e!==null;){if(n=e[wt])return n;e=Pm(e)}return t}e=n,n=e.parentNode}return null}function ht(e){if(e=e[wt]||e[Qr]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function On(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(c(33))}function nn(e){var t=e[ya];return t||(t=e[ya]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function Et(e){e[Rn]=!0}var Tn=new Set,Pn={};function Kr(e,t){an(e,t),an(e+"Capture",t)}function an(e,t){for(Pn[e]=t,e=0;e<t.length;e++)Tn.add(t[e])}var mi=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),co={},L={};function ne(e){return jr.call(L,e)?!0:jr.call(co,e)?!1:mi.test(e)?L[e]=!0:(co[e]=!0,!1)}function re(e,t,n){if(ne(t))if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var a=t.toLowerCase().slice(0,5);if(a!=="data-"&&a!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+n)}}function ke(e,t,n){if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+n)}}function we(e,t,n,a){if(a===null)e.removeAttribute(n);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(n);return}e.setAttributeNS(t,n,""+a)}}function Ee(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function mt(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function Ht(e,t,n){var a=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof a<"u"&&typeof a.get=="function"&&typeof a.set=="function"){var i=a.get,u=a.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return i.call(this)},set:function(p){n=""+p,u.call(this,p)}}),Object.defineProperty(e,t,{enumerable:a.enumerable}),{getValue:function(){return n},setValue:function(p){n=""+p},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function zr(e){if(!e._valueTracker){var t=mt(e)?"checked":"value";e._valueTracker=Ht(e,t,""+e[t])}}function kf(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var n=t.getValue(),a="";return e&&(a=mt(e)?e.checked?"true":"false":e.value),e=a,e!==n?(t.setValue(e),!0):!1}function gi(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var ub=/[\n"\\]/g;function Lr(e){return e.replace(ub,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function hu(e,t,n,a,i,u,p,g){e.name="",p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"?e.type=p:e.removeAttribute("type"),t!=null?p==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+Ee(t)):e.value!==""+Ee(t)&&(e.value=""+Ee(t)):p!=="submit"&&p!=="reset"||e.removeAttribute("value"),t!=null?mu(e,p,Ee(t)):n!=null?mu(e,p,Ee(n)):a!=null&&e.removeAttribute("value"),i==null&&u!=null&&(e.defaultChecked=!!u),i!=null&&(e.checked=i&&typeof i!="function"&&typeof i!="symbol"),g!=null&&typeof g!="function"&&typeof g!="symbol"&&typeof g!="boolean"?e.name=""+Ee(g):e.removeAttribute("name")}function wf(e,t,n,a,i,u,p,g){if(u!=null&&typeof u!="function"&&typeof u!="symbol"&&typeof u!="boolean"&&(e.type=u),t!=null||n!=null){if(!(u!=="submit"&&u!=="reset"||t!=null)){zr(e);return}n=n!=null?""+Ee(n):"",t=t!=null?""+Ee(t):n,g||t===e.value||(e.value=t),e.defaultValue=t}a=a??i,a=typeof a!="function"&&typeof a!="symbol"&&!!a,e.checked=g?e.checked:!!a,e.defaultChecked=!!a,p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"&&(e.name=p),zr(e)}function mu(e,t,n){t==="number"&&gi(e.ownerDocument)===e||e.defaultValue===""+n||(e.defaultValue=""+n)}function Ya(e,t,n,a){if(e=e.options,t){t={};for(var i=0;i<n.length;i++)t["$"+n[i]]=!0;for(n=0;n<e.length;n++)i=t.hasOwnProperty("$"+e[n].value),e[n].selected!==i&&(e[n].selected=i),i&&a&&(e[n].defaultSelected=!0)}else{for(n=""+Ee(n),t=null,i=0;i<e.length;i++){if(e[i].value===n){e[i].selected=!0,a&&(e[i].defaultSelected=!0);return}t!==null||e[i].disabled||(t=e[i])}t!==null&&(t.selected=!0)}}function xf(e,t,n){if(t!=null&&(t=""+Ee(t),t!==e.value&&(e.value=t),n==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=n!=null?""+Ee(n):""}function Ef(e,t,n,a){if(t==null){if(a!=null){if(n!=null)throw Error(c(92));if(R(a)){if(1<a.length)throw Error(c(93));a=a[0]}n=a}n==null&&(n=""),t=n}n=Ee(t),e.defaultValue=n,a=e.textContent,a===n&&a!==""&&a!==null&&(e.value=a),zr(e)}function Za(e,t){if(t){var n=e.firstChild;if(n&&n===e.lastChild&&n.nodeType===3){n.nodeValue=t;return}}e.textContent=t}var cb=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function Cf(e,t,n){var a=t.indexOf("--")===0;n==null||typeof n=="boolean"||n===""?a?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":a?e.setProperty(t,n):typeof n!="number"||n===0||cb.has(t)?t==="float"?e.cssFloat=n:e[t]=(""+n).trim():e[t]=n+"px"}function Sf(e,t,n){if(t!=null&&typeof t!="object")throw Error(c(62));if(e=e.style,n!=null){for(var a in n)!n.hasOwnProperty(a)||t!=null&&t.hasOwnProperty(a)||(a.indexOf("--")===0?e.setProperty(a,""):a==="float"?e.cssFloat="":e[a]="");for(var i in t)a=t[i],t.hasOwnProperty(i)&&n[i]!==a&&Cf(e,i,a)}else for(var u in t)t.hasOwnProperty(u)&&Cf(e,u,t[u])}function gu(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var db=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),fb=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function vi(e){return fb.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function ln(){}var vu=null;function bu(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var el=null,tl=null;function Ff(e){var t=ht(e);if(t&&(e=t.stateNode)){var n=e[xt]||null;e:switch(e=t.stateNode,t.type){case"input":if(hu(e,n.value,n.defaultValue,n.defaultValue,n.checked,n.defaultChecked,n.type,n.name),t=n.name,n.type==="radio"&&t!=null){for(n=e;n.parentNode;)n=n.parentNode;for(n=n.querySelectorAll('input[name="'+Lr(""+t)+'"][type="radio"]'),t=0;t<n.length;t++){var a=n[t];if(a!==e&&a.form===e.form){var i=a[xt]||null;if(!i)throw Error(c(90));hu(a,i.value,i.defaultValue,i.defaultValue,i.checked,i.defaultChecked,i.type,i.name)}}for(t=0;t<n.length;t++)a=n[t],a.form===e.form&&kf(a)}break e;case"textarea":xf(e,n.value,n.defaultValue);break e;case"select":t=n.value,t!=null&&Ya(e,!!n.multiple,t,!1)}}}var yu=!1;function Df(e,t,n){if(yu)return e(t,n);yu=!0;try{var a=e(t);return a}finally{if(yu=!1,(el!==null||tl!==null)&&(ls(),el&&(t=el,e=tl,tl=el=null,Ff(t),e)))for(t=0;t<e.length;t++)Ff(e[t])}}function fo(e,t){var n=e.stateNode;if(n===null)return null;var a=n[xt]||null;if(a===null)return null;n=a[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(a=!a.disabled)||(e=e.type,a=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!a;break e;default:e=!1}if(e)return null;if(n&&typeof n!="function")throw Error(c(231,t,typeof n));return n}var on=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),ku=!1;if(on)try{rl={},Object.defineProperty(rl,"passive",{get:function(){ku=!0}}),window.addEventListener("test",rl,rl),window.removeEventListener("test",rl,rl)}catch{ku=!1}var rl,zn=null,wu=null,bi=null;function Af(){if(bi)return bi;var e,t=wu,n=t.length,a,i="value"in zn?zn.value:zn.textContent,u=i.length;for(e=0;e<n&&t[e]===i[e];e++);var p=n-e;for(a=1;a<=p&&t[n-a]===i[u-a];a++);return bi=i.slice(e,1<a?1-a:void 0)}function yi(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function ki(){return!0}function Bf(){return!1}function Zt(e){function t(n,a,i,u,p){this._reactName=n,this._targetInst=i,this.type=a,this.nativeEvent=u,this.target=p,this.currentTarget=null;for(var g in e)e.hasOwnProperty(g)&&(n=e[g],this[g]=n?n(u):u[g]);return this.isDefaultPrevented=(u.defaultPrevented!=null?u.defaultPrevented:u.returnValue===!1)?ki:Bf,this.isPropagationStopped=Bf,this}return k(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var n=this.nativeEvent;n&&(n.preventDefault?n.preventDefault():typeof n.returnValue!="unknown"&&(n.returnValue=!1),this.isDefaultPrevented=ki)},stopPropagation:function(){var n=this.nativeEvent;n&&(n.stopPropagation?n.stopPropagation():typeof n.cancelBubble!="unknown"&&(n.cancelBubble=!0),this.isPropagationStopped=ki)},persist:function(){},isPersistent:ki}),t}var ka={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},wi=Zt(ka),po=k({},ka,{view:0,detail:0}),pb=Zt(po),xu,Eu,ho,xi=k({},po,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:Su,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==ho&&(ho&&e.type==="mousemove"?(xu=e.screenX-ho.screenX,Eu=e.screenY-ho.screenY):Eu=xu=0,ho=e),xu)},movementY:function(e){return"movementY"in e?e.movementY:Eu}}),Nf=Zt(xi),hb=k({},xi,{dataTransfer:0}),mb=Zt(hb),gb=k({},po,{relatedTarget:0}),Cu=Zt(gb),vb=k({},ka,{animationName:0,elapsedTime:0,pseudoElement:0}),bb=Zt(vb),yb=k({},ka,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),kb=Zt(yb),wb=k({},ka,{data:0}),_f=Zt(wb),xb={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},Eb={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},Cb={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function Sb(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=Cb[e])?!!t[e]:!1}function Su(){return Sb}var Fb=k({},po,{key:function(e){if(e.key){var t=xb[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=yi(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?Eb[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:Su,charCode:function(e){return e.type==="keypress"?yi(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?yi(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),Db=Zt(Fb),Ab=k({},xi,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),Rf=Zt(Ab),Bb=k({},po,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:Su}),Nb=Zt(Bb),_b=k({},ka,{propertyName:0,elapsedTime:0,pseudoElement:0}),Rb=Zt(_b),jb=k({},xi,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),Ob=Zt(jb),Tb=k({},ka,{newState:0,oldState:0}),Pb=Zt(Tb),zb=[9,13,27,32],Fu=on&&"CompositionEvent"in window,mo=null;on&&"documentMode"in document&&(mo=document.documentMode);var Lb=on&&"TextEvent"in window&&!mo,jf=on&&(!Fu||mo&&8<mo&&11>=mo),Of=" ",Tf=!1;function Pf(e,t){switch(e){case"keyup":return zb.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function zf(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var nl=!1;function Ib(e,t){switch(e){case"compositionend":return zf(t);case"keypress":return t.which!==32?null:(Tf=!0,Of);case"textInput":return e=t.data,e===Of&&Tf?null:e;default:return null}}function Mb(e,t){if(nl)return e==="compositionend"||!Fu&&Pf(e,t)?(e=Af(),bi=wu=zn=null,nl=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return jf&&t.locale!=="ko"?null:t.data;default:return null}}var $b={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function Lf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!$b[e.type]:t==="textarea"}function If(e,t,n,a){el?tl?tl.push(a):tl=[a]:el=a,t=hs(t,"onChange"),0<t.length&&(n=new wi("onChange","change",null,n,a),e.push({event:n,listeners:t}))}var go=null,vo=null;function Ub(e){xm(e,0)}function Ei(e){var t=On(e);if(kf(t))return e}function Mf(e,t){if(e==="change")return t}var $f=!1;on&&(on?(Ci="oninput"in document,Ci||(Au=document.createElement("div"),Au.setAttribute("oninput","return;"),Ci=typeof Au.oninput=="function"),Du=Ci):Du=!1,$f=Du&&(!document.documentMode||9<document.documentMode));var Du,Ci,Au;function Uf(){go&&(go.detachEvent("onpropertychange",qf),vo=go=null)}function qf(e){if(e.propertyName==="value"&&Ei(vo)){var t=[];If(t,vo,e,bu(e)),Df(Ub,t)}}function qb(e,t,n){e==="focusin"?(Uf(),go=t,vo=n,go.attachEvent("onpropertychange",qf)):e==="focusout"&&Uf()}function Hb(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Ei(vo)}function Vb(e,t){if(e==="click")return Ei(t)}function Wb(e,t){if(e==="input"||e==="change")return Ei(t)}function Qb(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var fr=typeof Object.is=="function"?Object.is:Qb;function bo(e,t){if(fr(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var n=Object.keys(e),a=Object.keys(t);if(n.length!==a.length)return!1;for(a=0;a<n.length;a++){var i=n[a];if(!jr.call(t,i)||!fr(e[i],t[i]))return!1}return!0}function Hf(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function Vf(e,t){var n=Hf(e);e=0;for(var a;n;){if(n.nodeType===3){if(a=e+n.textContent.length,e<=t&&a>=t)return{node:n,offset:t-e};e=a}e:{for(;n;){if(n.nextSibling){n=n.nextSibling;break e}n=n.parentNode}n=void 0}n=Hf(n)}}function Wf(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?Wf(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function Qf(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=gi(e.document);t instanceof e.HTMLIFrameElement;){try{var n=typeof t.contentWindow.location.href=="string"}catch{n=!1}if(n)e=t.contentWindow;else break;t=gi(e.document)}return t}function Bu(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var Kb=on&&"documentMode"in document&&11>=document.documentMode,al=null,Nu=null,yo=null,_u=!1;function Kf(e,t,n){var a=n.window===n?n.document:n.nodeType===9?n:n.ownerDocument;_u||al==null||al!==gi(a)||(a=al,"selectionStart"in a&&Bu(a)?a={start:a.selectionStart,end:a.selectionEnd}:(a=(a.ownerDocument&&a.ownerDocument.defaultView||window).getSelection(),a={anchorNode:a.anchorNode,anchorOffset:a.anchorOffset,focusNode:a.focusNode,focusOffset:a.focusOffset}),yo&&bo(yo,a)||(yo=a,a=hs(Nu,"onSelect"),0<a.length&&(t=new wi("onSelect","select",null,t,n),e.push({event:t,listeners:a}),t.target=al)))}function wa(e,t){var n={};return n[e.toLowerCase()]=t.toLowerCase(),n["Webkit"+e]="webkit"+t,n["Moz"+e]="moz"+t,n}var ll={animationend:wa("Animation","AnimationEnd"),animationiteration:wa("Animation","AnimationIteration"),animationstart:wa("Animation","AnimationStart"),transitionrun:wa("Transition","TransitionRun"),transitionstart:wa("Transition","TransitionStart"),transitioncancel:wa("Transition","TransitionCancel"),transitionend:wa("Transition","TransitionEnd")},Ru={},Gf={};on&&(Gf=document.createElement("div").style,"AnimationEvent"in window||(delete ll.animationend.animation,delete ll.animationiteration.animation,delete ll.animationstart.animation),"TransitionEvent"in window||delete ll.transitionend.transition);function xa(e){if(Ru[e])return Ru[e];if(!ll[e])return e;var t=ll[e],n;for(n in t)if(t.hasOwnProperty(n)&&n in Gf)return Ru[e]=t[n];return e}var Jf=xa("animationend"),Xf=xa("animationiteration"),Yf=xa("animationstart"),Gb=xa("transitionrun"),Jb=xa("transitionstart"),Xb=xa("transitioncancel"),Zf=xa("transitionend"),ep=new Map,ju="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");ju.push("scrollEnd");function Ir(e,t){ep.set(e,t),Kr(t,[e])}var Si=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},Cr=[],ol=0,Ou=0;function Fi(){for(var e=ol,t=Ou=ol=0;t<e;){var n=Cr[t];Cr[t++]=null;var a=Cr[t];Cr[t++]=null;var i=Cr[t];Cr[t++]=null;var u=Cr[t];if(Cr[t++]=null,a!==null&&i!==null){var p=a.pending;p===null?i.next=i:(i.next=p.next,p.next=i),a.pending=i}u!==0&&tp(n,i,u)}}function Di(e,t,n,a){Cr[ol++]=e,Cr[ol++]=t,Cr[ol++]=n,Cr[ol++]=a,Ou|=a,e.lanes|=a,e=e.alternate,e!==null&&(e.lanes|=a)}function Tu(e,t,n,a){return Di(e,t,n,a),Ai(e)}function Ea(e,t){return Di(e,null,null,t),Ai(e)}function tp(e,t,n){e.lanes|=n;var a=e.alternate;a!==null&&(a.lanes|=n);for(var i=!1,u=e.return;u!==null;)u.childLanes|=n,a=u.alternate,a!==null&&(a.childLanes|=n),u.tag===22&&(e=u.stateNode,e===null||e._visibility&1||(i=!0)),e=u,u=u.return;return e.tag===3?(u=e.stateNode,i&&t!==null&&(i=31-jt(n),e=u.hiddenUpdates,a=e[i],a===null?e[i]=[t]:a.push(t),t.lane=n|536870912),u):null}function Ai(e){if(50<$o)throw $o=0,Hc=null,Error(c(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var il={};function Yb(e,t,n,a){this.tag=e,this.key=n,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=a,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function pr(e,t,n,a){return new Yb(e,t,n,a)}function Pu(e){return e=e.prototype,!(!e||!e.isReactComponent)}function sn(e,t){var n=e.alternate;return n===null?(n=pr(e.tag,t,e.key,e.mode),n.elementType=e.elementType,n.type=e.type,n.stateNode=e.stateNode,n.alternate=e,e.alternate=n):(n.pendingProps=t,n.type=e.type,n.flags=0,n.subtreeFlags=0,n.deletions=null),n.flags=e.flags&65011712,n.childLanes=e.childLanes,n.lanes=e.lanes,n.child=e.child,n.memoizedProps=e.memoizedProps,n.memoizedState=e.memoizedState,n.updateQueue=e.updateQueue,t=e.dependencies,n.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},n.sibling=e.sibling,n.index=e.index,n.ref=e.ref,n.refCleanup=e.refCleanup,n}function rp(e,t){e.flags&=65011714;var n=e.alternate;return n===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=n.childLanes,e.lanes=n.lanes,e.child=n.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=n.memoizedProps,e.memoizedState=n.memoizedState,e.updateQueue=n.updateQueue,e.type=n.type,t=n.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function Bi(e,t,n,a,i,u){var p=0;if(a=e,typeof e=="function")Pu(e)&&(p=1);else if(typeof e=="string")p=tk(e,n,Z.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case be:return e=pr(31,n,t,i),e.elementType=be,e.lanes=u,e;case V:return Ca(n.children,i,u,t);case y:p=8,i|=24;break;case z:return e=pr(12,n,t,i|2),e.elementType=z,e.lanes=u,e;case ee:return e=pr(13,n,t,i),e.elementType=ee,e.lanes=u,e;case J:return e=pr(19,n,t,i),e.elementType=J,e.lanes=u,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case W:p=10;break e;case M:p=9;break e;case le:p=11;break e;case Q:p=14;break e;case ge:p=16,a=null;break e}p=29,n=Error(c(130,e===null?"null":typeof e,"")),a=null}return t=pr(p,n,t,i),t.elementType=e,t.type=a,t.lanes=u,t}function Ca(e,t,n,a){return e=pr(7,e,a,t),e.lanes=n,e}function zu(e,t,n){return e=pr(6,e,null,t),e.lanes=n,e}function np(e){var t=pr(18,null,null,0);return t.stateNode=e,t}function Lu(e,t,n){return t=pr(4,e.children!==null?e.children:[],e.key,t),t.lanes=n,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var ap=new WeakMap;function Sr(e,t){if(typeof e=="object"&&e!==null){var n=ap.get(e);return n!==void 0?n:(t={value:e,source:t,stack:Je(t)},ap.set(e,t),t)}return{value:e,source:t,stack:Je(t)}}var sl=[],ul=0,Ni=null,ko=0,Fr=[],Dr=0,Ln=null,Gr=1,Jr="";function un(e,t){sl[ul++]=ko,sl[ul++]=Ni,Ni=e,ko=t}function lp(e,t,n){Fr[Dr++]=Gr,Fr[Dr++]=Jr,Fr[Dr++]=Ln,Ln=e;var a=Gr;e=Jr;var i=32-jt(a)-1;a&=~(1<<i),n+=1;var u=32-jt(t)+i;if(30<u){var p=i-i%5;u=(a&(1<<p)-1).toString(32),a>>=p,i-=p,Gr=1<<32-jt(t)+i|n<<i|a,Jr=u+e}else Gr=1<<u|n<<i|a,Jr=e}function Iu(e){e.return!==null&&(un(e,1),lp(e,1,0))}function Mu(e){for(;e===Ni;)Ni=sl[--ul],sl[ul]=null,ko=sl[--ul],sl[ul]=null;for(;e===Ln;)Ln=Fr[--Dr],Fr[Dr]=null,Jr=Fr[--Dr],Fr[Dr]=null,Gr=Fr[--Dr],Fr[Dr]=null}function op(e,t){Fr[Dr++]=Gr,Fr[Dr++]=Jr,Fr[Dr++]=Ln,Gr=t.id,Jr=t.overflow,Ln=e}var zt=null,at=null,Le=!1,In=null,Ar=!1,$u=Error(c(519));function Mn(e){var t=Error(c(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw wo(Sr(t,e)),$u}function ip(e){var t=e.stateNode,n=e.type,a=e.memoizedProps;switch(t[wt]=e,t[xt]=a,n){case"dialog":Te("cancel",t),Te("close",t);break;case"iframe":case"object":case"embed":Te("load",t);break;case"video":case"audio":for(n=0;n<qo.length;n++)Te(qo[n],t);break;case"source":Te("error",t);break;case"img":case"image":case"link":Te("error",t),Te("load",t);break;case"details":Te("toggle",t);break;case"input":Te("invalid",t),wf(t,a.value,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name,!0);break;case"select":Te("invalid",t);break;case"textarea":Te("invalid",t),Ef(t,a.value,a.defaultValue,a.children)}n=a.children,typeof n!="string"&&typeof n!="number"&&typeof n!="bigint"||t.textContent===""+n||a.suppressHydrationWarning===!0||Fm(t.textContent,n)?(a.popover!=null&&(Te("beforetoggle",t),Te("toggle",t)),a.onScroll!=null&&Te("scroll",t),a.onScrollEnd!=null&&Te("scrollend",t),a.onClick!=null&&(t.onclick=ln),t=!0):t=!1,t||Mn(e,!0)}function sp(e){for(zt=e.return;zt;)switch(zt.tag){case 5:case 31:case 13:Ar=!1;return;case 27:case 3:Ar=!0;return;default:zt=zt.return}}function cl(e){if(e!==zt)return!1;if(!Le)return sp(e),Le=!0,!1;var t=e.tag,n;if((n=t!==3&&t!==27)&&((n=t===5)&&(n=e.type,n=!(n!=="form"&&n!=="button")||nd(e.type,e.memoizedProps)),n=!n),n&&at&&Mn(e),sp(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(c(317));at=Tm(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(c(317));at=Tm(e)}else t===27?(t=at,ea(e.type)?(e=sd,sd=null,at=e):at=t):at=zt?Br(e.stateNode.nextSibling):null;return!0}function Sa(){at=zt=null,Le=!1}function Uu(){var e=In;return e!==null&&(nr===null?nr=e:nr.push.apply(nr,e),In=null),e}function wo(e){In===null?In=[e]:In.push(e)}var qu=C(null),Fa=null,cn=null;function $n(e,t,n){$(qu,t._currentValue),t._currentValue=n}function dn(e){e._currentValue=qu.current,T(qu)}function Hu(e,t,n){for(;e!==null;){var a=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,a!==null&&(a.childLanes|=t)):a!==null&&(a.childLanes&t)!==t&&(a.childLanes|=t),e===n)break;e=e.return}}function Vu(e,t,n,a){var i=e.child;for(i!==null&&(i.return=e);i!==null;){var u=i.dependencies;if(u!==null){var p=i.child;u=u.firstContext;e:for(;u!==null;){var g=u;u=i;for(var E=0;E<t.length;E++)if(g.context===t[E]){u.lanes|=n,g=u.alternate,g!==null&&(g.lanes|=n),Hu(u.return,n,e),a||(p=null);break e}u=g.next}}else if(i.tag===18){if(p=i.return,p===null)throw Error(c(341));p.lanes|=n,u=p.alternate,u!==null&&(u.lanes|=n),Hu(p,n,e),p=null}else p=i.child;if(p!==null)p.return=i;else for(p=i;p!==null;){if(p===e){p=null;break}if(i=p.sibling,i!==null){i.return=p.return,p=i;break}p=p.return}i=p}}function dl(e,t,n,a){e=null;for(var i=t,u=!1;i!==null;){if(!u){if((i.flags&524288)!==0)u=!0;else if((i.flags&262144)!==0)break}if(i.tag===10){var p=i.alternate;if(p===null)throw Error(c(387));if(p=p.memoizedProps,p!==null){var g=i.type;fr(i.pendingProps.value,p.value)||(e!==null?e.push(g):e=[g])}}else if(i===Se.current){if(p=i.alternate,p===null)throw Error(c(387));p.memoizedState.memoizedState!==i.memoizedState.memoizedState&&(e!==null?e.push(Ko):e=[Ko])}i=i.return}e!==null&&Vu(t,e,n,a),t.flags|=262144}function _i(e){for(e=e.firstContext;e!==null;){if(!fr(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function Da(e){Fa=e,cn=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function Lt(e){return up(Fa,e)}function Ri(e,t){return Fa===null&&Da(e),up(e,t)}function up(e,t){var n=t._currentValue;if(t={context:t,memoizedValue:n,next:null},cn===null){if(e===null)throw Error(c(308));cn=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else cn=cn.next=t;return n}var Zb=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(n,a){e.push(a)}};this.abort=function(){t.aborted=!0,e.forEach(function(n){return n()})}},ey=l.unstable_scheduleCallback,ty=l.unstable_NormalPriority,Ct={$$typeof:W,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function Wu(){return{controller:new Zb,data:new Map,refCount:0}}function xo(e){e.refCount--,e.refCount===0&&ey(ty,function(){e.controller.abort()})}var Eo=null,Qu=0,fl=0,pl=null;function ry(e,t){if(Eo===null){var n=Eo=[];Qu=0,fl=Jc(),pl={status:"pending",value:void 0,then:function(a){n.push(a)}}}return Qu++,t.then(cp,cp),t}function cp(){if(--Qu===0&&Eo!==null){pl!==null&&(pl.status="fulfilled");var e=Eo;Eo=null,fl=0,pl=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function ny(e,t){var n=[],a={status:"pending",value:null,reason:null,then:function(i){n.push(i)}};return e.then(function(){a.status="fulfilled",a.value=t;for(var i=0;i<n.length;i++)(0,n[i])(t)},function(i){for(a.status="rejected",a.reason=i,i=0;i<n.length;i++)(0,n[i])(void 0)}),a}var dp=q.S;q.S=function(e,t){Kh=qt(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&ry(e,t),dp!==null&&dp(e,t)};var Aa=C(null);function Ku(){var e=Aa.current;return e!==null?e:et.pooledCache}function ji(e,t){t===null?$(Aa,Aa.current):$(Aa,t.pool)}function fp(){var e=Ku();return e===null?null:{parent:Ct._currentValue,pool:e}}var hl=Error(c(460)),Gu=Error(c(474)),Oi=Error(c(542)),Ti={then:function(){}};function pp(e){return e=e.status,e==="fulfilled"||e==="rejected"}function hp(e,t,n){switch(n=e[n],n===void 0?e.push(t):n!==t&&(t.then(ln,ln),t=n),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,gp(e),e;default:if(typeof t.status=="string")t.then(ln,ln);else{if(e=et,e!==null&&100<e.shellSuspendCounter)throw Error(c(482));e=t,e.status="pending",e.then(function(a){if(t.status==="pending"){var i=t;i.status="fulfilled",i.value=a}},function(a){if(t.status==="pending"){var i=t;i.status="rejected",i.reason=a}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,gp(e),e}throw Na=t,hl}}function Ba(e){try{var t=e._init;return t(e._payload)}catch(n){throw n!==null&&typeof n=="object"&&typeof n.then=="function"?(Na=n,hl):n}}var Na=null;function mp(){if(Na===null)throw Error(c(459));var e=Na;return Na=null,e}function gp(e){if(e===hl||e===Oi)throw Error(c(483))}var ml=null,Co=0;function Pi(e){var t=Co;return Co+=1,ml===null&&(ml=[]),hp(ml,e,t)}function So(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function zi(e,t){throw t.$$typeof===A?Error(c(525)):(e=Object.prototype.toString.call(t),Error(c(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function vp(e){function t(D,S){if(e){var N=D.deletions;N===null?(D.deletions=[S],D.flags|=16):N.push(S)}}function n(D,S){if(!e)return null;for(;S!==null;)t(D,S),S=S.sibling;return null}function a(D){for(var S=new Map;D!==null;)D.key!==null?S.set(D.key,D):S.set(D.index,D),D=D.sibling;return S}function i(D,S){return D=sn(D,S),D.index=0,D.sibling=null,D}function u(D,S,N){return D.index=N,e?(N=D.alternate,N!==null?(N=N.index,N<S?(D.flags|=67108866,S):N):(D.flags|=67108866,S)):(D.flags|=1048576,S)}function p(D){return e&&D.alternate===null&&(D.flags|=67108866),D}function g(D,S,N,U){return S===null||S.tag!==6?(S=zu(N,D.mode,U),S.return=D,S):(S=i(S,N),S.return=D,S)}function E(D,S,N,U){var me=N.type;return me===V?I(D,S,N.props.children,U,N.key):S!==null&&(S.elementType===me||typeof me=="object"&&me!==null&&me.$$typeof===ge&&Ba(me)===S.type)?(S=i(S,N.props),So(S,N),S.return=D,S):(S=Bi(N.type,N.key,N.props,null,D.mode,U),So(S,N),S.return=D,S)}function _(D,S,N,U){return S===null||S.tag!==4||S.stateNode.containerInfo!==N.containerInfo||S.stateNode.implementation!==N.implementation?(S=Lu(N,D.mode,U),S.return=D,S):(S=i(S,N.children||[]),S.return=D,S)}function I(D,S,N,U,me){return S===null||S.tag!==7?(S=Ca(N,D.mode,U,me),S.return=D,S):(S=i(S,N),S.return=D,S)}function H(D,S,N){if(typeof S=="string"&&S!==""||typeof S=="number"||typeof S=="bigint")return S=zu(""+S,D.mode,N),S.return=D,S;if(typeof S=="object"&&S!==null){switch(S.$$typeof){case O:return N=Bi(S.type,S.key,S.props,null,D.mode,N),So(N,S),N.return=D,N;case x:return S=Lu(S,D.mode,N),S.return=D,S;case ge:return S=Ba(S),H(D,S,N)}if(R(S)||G(S))return S=Ca(S,D.mode,N,null),S.return=D,S;if(typeof S.then=="function")return H(D,Pi(S),N);if(S.$$typeof===W)return H(D,Ri(D,S),N);zi(D,S)}return null}function j(D,S,N,U){var me=S!==null?S.key:null;if(typeof N=="string"&&N!==""||typeof N=="number"||typeof N=="bigint")return me!==null?null:g(D,S,""+N,U);if(typeof N=="object"&&N!==null){switch(N.$$typeof){case O:return N.key===me?E(D,S,N,U):null;case x:return N.key===me?_(D,S,N,U):null;case ge:return N=Ba(N),j(D,S,N,U)}if(R(N)||G(N))return me!==null?null:I(D,S,N,U,null);if(typeof N.then=="function")return j(D,S,Pi(N),U);if(N.$$typeof===W)return j(D,S,Ri(D,N),U);zi(D,N)}return null}function P(D,S,N,U,me){if(typeof U=="string"&&U!==""||typeof U=="number"||typeof U=="bigint")return D=D.get(N)||null,g(S,D,""+U,me);if(typeof U=="object"&&U!==null){switch(U.$$typeof){case O:return D=D.get(U.key===null?N:U.key)||null,E(S,D,U,me);case x:return D=D.get(U.key===null?N:U.key)||null,_(S,D,U,me);case ge:return U=Ba(U),P(D,S,N,U,me)}if(R(U)||G(U))return D=D.get(N)||null,I(S,D,U,me,null);if(typeof U.then=="function")return P(D,S,N,Pi(U),me);if(U.$$typeof===W)return P(D,S,N,Ri(S,U),me);zi(S,U)}return null}function ie(D,S,N,U){for(var me=null,Ue=null,ce=S,Be=S=0,ze=null;ce!==null&&Be<N.length;Be++){ce.index>Be?(ze=ce,ce=null):ze=ce.sibling;var qe=j(D,ce,N[Be],U);if(qe===null){ce===null&&(ce=ze);break}e&&ce&&qe.alternate===null&&t(D,ce),S=u(qe,S,Be),Ue===null?me=qe:Ue.sibling=qe,Ue=qe,ce=ze}if(Be===N.length)return n(D,ce),Le&&un(D,Be),me;if(ce===null){for(;Be<N.length;Be++)ce=H(D,N[Be],U),ce!==null&&(S=u(ce,S,Be),Ue===null?me=ce:Ue.sibling=ce,Ue=ce);return Le&&un(D,Be),me}for(ce=a(ce);Be<N.length;Be++)ze=P(ce,D,Be,N[Be],U),ze!==null&&(e&&ze.alternate!==null&&ce.delete(ze.key===null?Be:ze.key),S=u(ze,S,Be),Ue===null?me=ze:Ue.sibling=ze,Ue=ze);return e&&ce.forEach(function(la){return t(D,la)}),Le&&un(D,Be),me}function ye(D,S,N,U){if(N==null)throw Error(c(151));for(var me=null,Ue=null,ce=S,Be=S=0,ze=null,qe=N.next();ce!==null&&!qe.done;Be++,qe=N.next()){ce.index>Be?(ze=ce,ce=null):ze=ce.sibling;var la=j(D,ce,qe.value,U);if(la===null){ce===null&&(ce=ze);break}e&&ce&&la.alternate===null&&t(D,ce),S=u(la,S,Be),Ue===null?me=la:Ue.sibling=la,Ue=la,ce=ze}if(qe.done)return n(D,ce),Le&&un(D,Be),me;if(ce===null){for(;!qe.done;Be++,qe=N.next())qe=H(D,qe.value,U),qe!==null&&(S=u(qe,S,Be),Ue===null?me=qe:Ue.sibling=qe,Ue=qe);return Le&&un(D,Be),me}for(ce=a(ce);!qe.done;Be++,qe=N.next())qe=P(ce,D,Be,qe.value,U),qe!==null&&(e&&qe.alternate!==null&&ce.delete(qe.key===null?Be:qe.key),S=u(qe,S,Be),Ue===null?me=qe:Ue.sibling=qe,Ue=qe);return e&&ce.forEach(function(fk){return t(D,fk)}),Le&&un(D,Be),me}function Ze(D,S,N,U){if(typeof N=="object"&&N!==null&&N.type===V&&N.key===null&&(N=N.props.children),typeof N=="object"&&N!==null){switch(N.$$typeof){case O:e:{for(var me=N.key;S!==null;){if(S.key===me){if(me=N.type,me===V){if(S.tag===7){n(D,S.sibling),U=i(S,N.props.children),U.return=D,D=U;break e}}else if(S.elementType===me||typeof me=="object"&&me!==null&&me.$$typeof===ge&&Ba(me)===S.type){n(D,S.sibling),U=i(S,N.props),So(U,N),U.return=D,D=U;break e}n(D,S);break}else t(D,S);S=S.sibling}N.type===V?(U=Ca(N.props.children,D.mode,U,N.key),U.return=D,D=U):(U=Bi(N.type,N.key,N.props,null,D.mode,U),So(U,N),U.return=D,D=U)}return p(D);case x:e:{for(me=N.key;S!==null;){if(S.key===me)if(S.tag===4&&S.stateNode.containerInfo===N.containerInfo&&S.stateNode.implementation===N.implementation){n(D,S.sibling),U=i(S,N.children||[]),U.return=D,D=U;break e}else{n(D,S);break}else t(D,S);S=S.sibling}U=Lu(N,D.mode,U),U.return=D,D=U}return p(D);case ge:return N=Ba(N),Ze(D,S,N,U)}if(R(N))return ie(D,S,N,U);if(G(N)){if(me=G(N),typeof me!="function")throw Error(c(150));return N=me.call(N),ye(D,S,N,U)}if(typeof N.then=="function")return Ze(D,S,Pi(N),U);if(N.$$typeof===W)return Ze(D,S,Ri(D,N),U);zi(D,N)}return typeof N=="string"&&N!==""||typeof N=="number"||typeof N=="bigint"?(N=""+N,S!==null&&S.tag===6?(n(D,S.sibling),U=i(S,N),U.return=D,D=U):(n(D,S),U=zu(N,D.mode,U),U.return=D,D=U),p(D)):n(D,S)}return function(D,S,N,U){try{Co=0;var me=Ze(D,S,N,U);return ml=null,me}catch(ce){if(ce===hl||ce===Oi)throw ce;var Ue=pr(29,ce,null,D.mode);return Ue.lanes=U,Ue.return=D,Ue}finally{}}}var _a=vp(!0),bp=vp(!1),Un=!1;function Ju(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function Xu(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function qn(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function Hn(e,t,n){var a=e.updateQueue;if(a===null)return null;if(a=a.shared,(We&2)!==0){var i=a.pending;return i===null?t.next=t:(t.next=i.next,i.next=t),a.pending=t,t=Ai(e),tp(e,null,n),t}return Di(e,a,t,n),Ai(e)}function Fo(e,t,n){if(t=t.updateQueue,t!==null&&(t=t.shared,(n&4194048)!==0)){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,rn(e,n)}}function Yu(e,t){var n=e.updateQueue,a=e.alternate;if(a!==null&&(a=a.updateQueue,n===a)){var i=null,u=null;if(n=n.firstBaseUpdate,n!==null){do{var p={lane:n.lane,tag:n.tag,payload:n.payload,callback:null,next:null};u===null?i=u=p:u=u.next=p,n=n.next}while(n!==null);u===null?i=u=t:u=u.next=t}else i=u=t;n={baseState:a.baseState,firstBaseUpdate:i,lastBaseUpdate:u,shared:a.shared,callbacks:a.callbacks},e.updateQueue=n;return}e=n.lastBaseUpdate,e===null?n.firstBaseUpdate=t:e.next=t,n.lastBaseUpdate=t}var Zu=!1;function Do(){if(Zu){var e=pl;if(e!==null)throw e}}function Ao(e,t,n,a){Zu=!1;var i=e.updateQueue;Un=!1;var u=i.firstBaseUpdate,p=i.lastBaseUpdate,g=i.shared.pending;if(g!==null){i.shared.pending=null;var E=g,_=E.next;E.next=null,p===null?u=_:p.next=_,p=E;var I=e.alternate;I!==null&&(I=I.updateQueue,g=I.lastBaseUpdate,g!==p&&(g===null?I.firstBaseUpdate=_:g.next=_,I.lastBaseUpdate=E))}if(u!==null){var H=i.baseState;p=0,I=_=E=null,g=u;do{var j=g.lane&-536870913,P=j!==g.lane;if(P?(Pe&j)===j:(a&j)===j){j!==0&&j===fl&&(Zu=!0),I!==null&&(I=I.next={lane:0,tag:g.tag,payload:g.payload,callback:null,next:null});e:{var ie=e,ye=g;j=t;var Ze=n;switch(ye.tag){case 1:if(ie=ye.payload,typeof ie=="function"){H=ie.call(Ze,H,j);break e}H=ie;break e;case 3:ie.flags=ie.flags&-65537|128;case 0:if(ie=ye.payload,j=typeof ie=="function"?ie.call(Ze,H,j):ie,j==null)break e;H=k({},H,j);break e;case 2:Un=!0}}j=g.callback,j!==null&&(e.flags|=64,P&&(e.flags|=8192),P=i.callbacks,P===null?i.callbacks=[j]:P.push(j))}else P={lane:j,tag:g.tag,payload:g.payload,callback:g.callback,next:null},I===null?(_=I=P,E=H):I=I.next=P,p|=j;if(g=g.next,g===null){if(g=i.shared.pending,g===null)break;P=g,g=P.next,P.next=null,i.lastBaseUpdate=P,i.shared.pending=null}}while(!0);I===null&&(E=H),i.baseState=E,i.firstBaseUpdate=_,i.lastBaseUpdate=I,u===null&&(i.shared.lanes=0),Gn|=p,e.lanes=p,e.memoizedState=H}}function yp(e,t){if(typeof e!="function")throw Error(c(191,e));e.call(t)}function kp(e,t){var n=e.callbacks;if(n!==null)for(e.callbacks=null,e=0;e<n.length;e++)yp(n[e],t)}var gl=C(null),Li=C(0);function wp(e,t){e=kn,$(Li,e),$(gl,t),kn=e|t.baseLanes}function ec(){$(Li,kn),$(gl,gl.current)}function tc(){kn=Li.current,T(gl),T(Li)}var hr=C(null),Mr=null;function Vn(e){var t=e.alternate;$(gt,gt.current&1),$(hr,e),Mr===null&&(t===null||gl.current!==null||t.memoizedState!==null)&&(Mr=e)}function rc(e){$(gt,gt.current),$(hr,e),Mr===null&&(Mr=e)}function xp(e){e.tag===22?($(gt,gt.current),$(hr,e),Mr===null&&(Mr=e)):Wn()}function Wn(){$(gt,gt.current),$(hr,hr.current)}function mr(e){T(hr),Mr===e&&(Mr=null),T(gt)}var gt=C(0);function Ii(e){for(var t=e;t!==null;){if(t.tag===13){var n=t.memoizedState;if(n!==null&&(n=n.dehydrated,n===null||od(n)||id(n)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var fn=0,De=null,Xe=null,St=null,Mi=!1,vl=!1,Ra=!1,$i=0,Bo=0,bl=null,ay=0;function ft(){throw Error(c(321))}function nc(e,t){if(t===null)return!1;for(var n=0;n<t.length&&n<e.length;n++)if(!fr(e[n],t[n]))return!1;return!0}function ac(e,t,n,a,i,u){return fn=u,De=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,q.H=e===null||e.memoizedState===null?lh:yc,Ra=!1,u=n(a,i),Ra=!1,vl&&(u=Cp(t,n,a,i)),Ep(e),u}function Ep(e){q.H=Ro;var t=Xe!==null&&Xe.next!==null;if(fn=0,St=Xe=De=null,Mi=!1,Bo=0,bl=null,t)throw Error(c(300));e===null||Ft||(e=e.dependencies,e!==null&&_i(e)&&(Ft=!0))}function Cp(e,t,n,a){De=e;var i=0;do{if(vl&&(bl=null),Bo=0,vl=!1,25<=i)throw Error(c(301));if(i+=1,St=Xe=null,e.updateQueue!=null){var u=e.updateQueue;u.lastEffect=null,u.events=null,u.stores=null,u.memoCache!=null&&(u.memoCache.index=0)}q.H=oh,u=t(n,a)}while(vl);return u}function ly(){var e=q.H,t=e.useState()[0];return t=typeof t.then=="function"?No(t):t,e=e.useState()[0],(Xe!==null?Xe.memoizedState:null)!==e&&(De.flags|=1024),t}function lc(){var e=$i!==0;return $i=0,e}function oc(e,t,n){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~n}function ic(e){if(Mi){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}Mi=!1}fn=0,St=Xe=De=null,vl=!1,Bo=$i=0,bl=null}function Kt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return St===null?De.memoizedState=St=e:St=St.next=e,St}function vt(){if(Xe===null){var e=De.alternate;e=e!==null?e.memoizedState:null}else e=Xe.next;var t=St===null?De.memoizedState:St.next;if(t!==null)St=t,Xe=e;else{if(e===null)throw De.alternate===null?Error(c(467)):Error(c(310));Xe=e,e={memoizedState:Xe.memoizedState,baseState:Xe.baseState,baseQueue:Xe.baseQueue,queue:Xe.queue,next:null},St===null?De.memoizedState=St=e:St=St.next=e}return St}function Ui(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function No(e){var t=Bo;return Bo+=1,bl===null&&(bl=[]),e=hp(bl,e,t),t=De,(St===null?t.memoizedState:St.next)===null&&(t=t.alternate,q.H=t===null||t.memoizedState===null?lh:yc),e}function qi(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return No(e);if(e.$$typeof===W)return Lt(e)}throw Error(c(438,String(e)))}function sc(e){var t=null,n=De.updateQueue;if(n!==null&&(t=n.memoCache),t==null){var a=De.alternate;a!==null&&(a=a.updateQueue,a!==null&&(a=a.memoCache,a!=null&&(t={data:a.data.map(function(i){return i.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),n===null&&(n=Ui(),De.updateQueue=n),n.memoCache=t,n=t.data[t.index],n===void 0)for(n=t.data[t.index]=Array(e),a=0;a<e;a++)n[a]=_e;return t.index++,n}function pn(e,t){return typeof t=="function"?t(e):t}function Hi(e){var t=vt();return uc(t,Xe,e)}function uc(e,t,n){var a=e.queue;if(a===null)throw Error(c(311));a.lastRenderedReducer=n;var i=e.baseQueue,u=a.pending;if(u!==null){if(i!==null){var p=i.next;i.next=u.next,u.next=p}t.baseQueue=i=u,a.pending=null}if(u=e.baseState,i===null)e.memoizedState=u;else{t=i.next;var g=p=null,E=null,_=t,I=!1;do{var H=_.lane&-536870913;if(H!==_.lane?(Pe&H)===H:(fn&H)===H){var j=_.revertLane;if(j===0)E!==null&&(E=E.next={lane:0,revertLane:0,gesture:null,action:_.action,hasEagerState:_.hasEagerState,eagerState:_.eagerState,next:null}),H===fl&&(I=!0);else if((fn&j)===j){_=_.next,j===fl&&(I=!0);continue}else H={lane:0,revertLane:_.revertLane,gesture:null,action:_.action,hasEagerState:_.hasEagerState,eagerState:_.eagerState,next:null},E===null?(g=E=H,p=u):E=E.next=H,De.lanes|=j,Gn|=j;H=_.action,Ra&&n(u,H),u=_.hasEagerState?_.eagerState:n(u,H)}else j={lane:H,revertLane:_.revertLane,gesture:_.gesture,action:_.action,hasEagerState:_.hasEagerState,eagerState:_.eagerState,next:null},E===null?(g=E=j,p=u):E=E.next=j,De.lanes|=H,Gn|=H;_=_.next}while(_!==null&&_!==t);if(E===null?p=u:E.next=g,!fr(u,e.memoizedState)&&(Ft=!0,I&&(n=pl,n!==null)))throw n;e.memoizedState=u,e.baseState=p,e.baseQueue=E,a.lastRenderedState=u}return i===null&&(a.lanes=0),[e.memoizedState,a.dispatch]}function cc(e){var t=vt(),n=t.queue;if(n===null)throw Error(c(311));n.lastRenderedReducer=e;var a=n.dispatch,i=n.pending,u=t.memoizedState;if(i!==null){n.pending=null;var p=i=i.next;do u=e(u,p.action),p=p.next;while(p!==i);fr(u,t.memoizedState)||(Ft=!0),t.memoizedState=u,t.baseQueue===null&&(t.baseState=u),n.lastRenderedState=u}return[u,a]}function Sp(e,t,n){var a=De,i=vt(),u=Le;if(u){if(n===void 0)throw Error(c(407));n=n()}else n=t();var p=!fr((Xe||i).memoizedState,n);if(p&&(i.memoizedState=n,Ft=!0),i=i.queue,pc(Ap.bind(null,a,i,e),[e]),i.getSnapshot!==t||p||St!==null&&St.memoizedState.tag&1){if(a.flags|=2048,yl(9,{destroy:void 0},Dp.bind(null,a,i,n,t),null),et===null)throw Error(c(349));u||(fn&127)!==0||Fp(a,t,n)}return n}function Fp(e,t,n){e.flags|=16384,e={getSnapshot:t,value:n},t=De.updateQueue,t===null?(t=Ui(),De.updateQueue=t,t.stores=[e]):(n=t.stores,n===null?t.stores=[e]:n.push(e))}function Dp(e,t,n,a){t.value=n,t.getSnapshot=a,Bp(t)&&Np(e)}function Ap(e,t,n){return n(function(){Bp(t)&&Np(e)})}function Bp(e){var t=e.getSnapshot;e=e.value;try{var n=t();return!fr(e,n)}catch{return!0}}function Np(e){var t=Ea(e,2);t!==null&&ar(t,e,2)}function dc(e){var t=Kt();if(typeof e=="function"){var n=e;if(e=n(),Ra){Or(!0);try{n()}finally{Or(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:pn,lastRenderedState:e},t}function _p(e,t,n,a){return e.baseState=n,uc(e,Xe,typeof a=="function"?a:pn)}function oy(e,t,n,a,i){if(Qi(e))throw Error(c(485));if(e=t.action,e!==null){var u={payload:i,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(p){u.listeners.push(p)}};q.T!==null?n(!0):u.isTransition=!1,a(u),n=t.pending,n===null?(u.next=t.pending=u,Rp(t,u)):(u.next=n.next,t.pending=n.next=u)}}function Rp(e,t){var n=t.action,a=t.payload,i=e.state;if(t.isTransition){var u=q.T,p={};q.T=p;try{var g=n(i,a),E=q.S;E!==null&&E(p,g),jp(e,t,g)}catch(_){fc(e,t,_)}finally{u!==null&&p.types!==null&&(u.types=p.types),q.T=u}}else try{u=n(i,a),jp(e,t,u)}catch(_){fc(e,t,_)}}function jp(e,t,n){n!==null&&typeof n=="object"&&typeof n.then=="function"?n.then(function(a){Op(e,t,a)},function(a){return fc(e,t,a)}):Op(e,t,n)}function Op(e,t,n){t.status="fulfilled",t.value=n,Tp(t),e.state=n,t=e.pending,t!==null&&(n=t.next,n===t?e.pending=null:(n=n.next,t.next=n,Rp(e,n)))}function fc(e,t,n){var a=e.pending;if(e.pending=null,a!==null){a=a.next;do t.status="rejected",t.reason=n,Tp(t),t=t.next;while(t!==a)}e.action=null}function Tp(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Pp(e,t){return t}function zp(e,t){if(Le){var n=et.formState;if(n!==null){e:{var a=De;if(Le){if(at){t:{for(var i=at,u=Ar;i.nodeType!==8;){if(!u){i=null;break t}if(i=Br(i.nextSibling),i===null){i=null;break t}}u=i.data,i=u==="F!"||u==="F"?i:null}if(i){at=Br(i.nextSibling),a=i.data==="F!";break e}}Mn(a)}a=!1}a&&(t=n[0])}}return n=Kt(),n.memoizedState=n.baseState=t,a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Pp,lastRenderedState:t},n.queue=a,n=rh.bind(null,De,a),a.dispatch=n,a=dc(!1),u=bc.bind(null,De,!1,a.queue),a=Kt(),i={state:t,dispatch:null,action:e,pending:null},a.queue=i,n=oy.bind(null,De,i,u,n),i.dispatch=n,a.memoizedState=e,[t,n,!1]}function Lp(e){var t=vt();return Ip(t,Xe,e)}function Ip(e,t,n){if(t=uc(e,t,Pp)[0],e=Hi(pn)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var a=No(t)}catch(p){throw p===hl?Oi:p}else a=t;t=vt();var i=t.queue,u=i.dispatch;return n!==t.memoizedState&&(De.flags|=2048,yl(9,{destroy:void 0},iy.bind(null,i,n),null)),[a,u,e]}function iy(e,t){e.action=t}function Mp(e){var t=vt(),n=Xe;if(n!==null)return Ip(t,n,e);vt(),t=t.memoizedState,n=vt();var a=n.queue.dispatch;return n.memoizedState=e,[t,a,!1]}function yl(e,t,n,a){return e={tag:e,create:n,deps:a,inst:t,next:null},t=De.updateQueue,t===null&&(t=Ui(),De.updateQueue=t),n=t.lastEffect,n===null?t.lastEffect=e.next=e:(a=n.next,n.next=e,e.next=a,t.lastEffect=e),e}function $p(){return vt().memoizedState}function Vi(e,t,n,a){var i=Kt();De.flags|=e,i.memoizedState=yl(1|t,{destroy:void 0},n,a===void 0?null:a)}function Wi(e,t,n,a){var i=vt();a=a===void 0?null:a;var u=i.memoizedState.inst;Xe!==null&&a!==null&&nc(a,Xe.memoizedState.deps)?i.memoizedState=yl(t,u,n,a):(De.flags|=e,i.memoizedState=yl(1|t,u,n,a))}function Up(e,t){Vi(8390656,8,e,t)}function pc(e,t){Wi(2048,8,e,t)}function sy(e){De.flags|=4;var t=De.updateQueue;if(t===null)t=Ui(),De.updateQueue=t,t.events=[e];else{var n=t.events;n===null?t.events=[e]:n.push(e)}}function qp(e){var t=vt().memoizedState;return sy({ref:t,nextImpl:e}),function(){if((We&2)!==0)throw Error(c(440));return t.impl.apply(void 0,arguments)}}function Hp(e,t){return Wi(4,2,e,t)}function Vp(e,t){return Wi(4,4,e,t)}function Wp(e,t){if(typeof t=="function"){e=e();var n=t(e);return function(){typeof n=="function"?n():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function Qp(e,t,n){n=n!=null?n.concat([e]):null,Wi(4,4,Wp.bind(null,t,e),n)}function hc(){}function Kp(e,t){var n=vt();t=t===void 0?null:t;var a=n.memoizedState;return t!==null&&nc(t,a[1])?a[0]:(n.memoizedState=[e,t],e)}function Gp(e,t){var n=vt();t=t===void 0?null:t;var a=n.memoizedState;if(t!==null&&nc(t,a[1]))return a[0];if(a=e(),Ra){Or(!0);try{e()}finally{Or(!1)}}return n.memoizedState=[a,t],a}function mc(e,t,n){return n===void 0||(fn&1073741824)!==0&&(Pe&261930)===0?e.memoizedState=t:(e.memoizedState=n,e=Jh(),De.lanes|=e,Gn|=e,n)}function Jp(e,t,n,a){return fr(n,t)?n:gl.current!==null?(e=mc(e,n,a),fr(e,t)||(Ft=!0),e):(fn&42)===0||(fn&1073741824)!==0&&(Pe&261930)===0?(Ft=!0,e.memoizedState=n):(e=Jh(),De.lanes|=e,Gn|=e,t)}function Xp(e,t,n,a,i){var u=B.p;B.p=u!==0&&8>u?u:8;var p=q.T,g={};q.T=g,bc(e,!1,t,n);try{var E=i(),_=q.S;if(_!==null&&_(g,E),E!==null&&typeof E=="object"&&typeof E.then=="function"){var I=ny(E,a);_o(e,t,I,br(e))}else _o(e,t,a,br(e))}catch(H){_o(e,t,{then:function(){},status:"rejected",reason:H},br())}finally{B.p=u,p!==null&&g.types!==null&&(p.types=g.types),q.T=p}}function uy(){}function gc(e,t,n,a){if(e.tag!==5)throw Error(c(476));var i=Yp(e).queue;Xp(e,i,t,fe,n===null?uy:function(){return Zp(e),n(a)})}function Yp(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:fe,baseState:fe,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:pn,lastRenderedState:fe},next:null};var n={};return t.next={memoizedState:n,baseState:n,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:pn,lastRenderedState:n},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function Zp(e){var t=Yp(e);t.next===null&&(t=e.alternate.memoizedState),_o(e,t.next.queue,{},br())}function vc(){return Lt(Ko)}function eh(){return vt().memoizedState}function th(){return vt().memoizedState}function cy(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var n=br();e=qn(n);var a=Hn(t,e,n);a!==null&&(ar(a,t,n),Fo(a,t,n)),t={cache:Wu()},e.payload=t;return}t=t.return}}function dy(e,t,n){var a=br();n={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null},Qi(e)?nh(t,n):(n=Tu(e,t,n,a),n!==null&&(ar(n,e,a),ah(n,t,a)))}function rh(e,t,n){var a=br();_o(e,t,n,a)}function _o(e,t,n,a){var i={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null};if(Qi(e))nh(t,i);else{var u=e.alternate;if(e.lanes===0&&(u===null||u.lanes===0)&&(u=t.lastRenderedReducer,u!==null))try{var p=t.lastRenderedState,g=u(p,n);if(i.hasEagerState=!0,i.eagerState=g,fr(g,p))return Di(e,t,i,0),et===null&&Fi(),!1}catch{}finally{}if(n=Tu(e,t,i,a),n!==null)return ar(n,e,a),ah(n,t,a),!0}return!1}function bc(e,t,n,a){if(a={lane:2,revertLane:Jc(),gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},Qi(e)){if(t)throw Error(c(479))}else t=Tu(e,n,a,2),t!==null&&ar(t,e,2)}function Qi(e){var t=e.alternate;return e===De||t!==null&&t===De}function nh(e,t){vl=Mi=!0;var n=e.pending;n===null?t.next=t:(t.next=n.next,n.next=t),e.pending=t}function ah(e,t,n){if((n&4194048)!==0){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,rn(e,n)}}var Ro={readContext:Lt,use:qi,useCallback:ft,useContext:ft,useEffect:ft,useImperativeHandle:ft,useLayoutEffect:ft,useInsertionEffect:ft,useMemo:ft,useReducer:ft,useRef:ft,useState:ft,useDebugValue:ft,useDeferredValue:ft,useTransition:ft,useSyncExternalStore:ft,useId:ft,useHostTransitionStatus:ft,useFormState:ft,useActionState:ft,useOptimistic:ft,useMemoCache:ft,useCacheRefresh:ft};Ro.useEffectEvent=ft;var lh={readContext:Lt,use:qi,useCallback:function(e,t){return Kt().memoizedState=[e,t===void 0?null:t],e},useContext:Lt,useEffect:Up,useImperativeHandle:function(e,t,n){n=n!=null?n.concat([e]):null,Vi(4194308,4,Wp.bind(null,t,e),n)},useLayoutEffect:function(e,t){return Vi(4194308,4,e,t)},useInsertionEffect:function(e,t){Vi(4,2,e,t)},useMemo:function(e,t){var n=Kt();t=t===void 0?null:t;var a=e();if(Ra){Or(!0);try{e()}finally{Or(!1)}}return n.memoizedState=[a,t],a},useReducer:function(e,t,n){var a=Kt();if(n!==void 0){var i=n(t);if(Ra){Or(!0);try{n(t)}finally{Or(!1)}}}else i=t;return a.memoizedState=a.baseState=i,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:i},a.queue=e,e=e.dispatch=dy.bind(null,De,e),[a.memoizedState,e]},useRef:function(e){var t=Kt();return e={current:e},t.memoizedState=e},useState:function(e){e=dc(e);var t=e.queue,n=rh.bind(null,De,t);return t.dispatch=n,[e.memoizedState,n]},useDebugValue:hc,useDeferredValue:function(e,t){var n=Kt();return mc(n,e,t)},useTransition:function(){var e=dc(!1);return e=Xp.bind(null,De,e.queue,!0,!1),Kt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,n){var a=De,i=Kt();if(Le){if(n===void 0)throw Error(c(407));n=n()}else{if(n=t(),et===null)throw Error(c(349));(Pe&127)!==0||Fp(a,t,n)}i.memoizedState=n;var u={value:n,getSnapshot:t};return i.queue=u,Up(Ap.bind(null,a,u,e),[e]),a.flags|=2048,yl(9,{destroy:void 0},Dp.bind(null,a,u,n,t),null),n},useId:function(){var e=Kt(),t=et.identifierPrefix;if(Le){var n=Jr,a=Gr;n=(a&~(1<<32-jt(a)-1)).toString(32)+n,t="_"+t+"R_"+n,n=$i++,0<n&&(t+="H"+n.toString(32)),t+="_"}else n=ay++,t="_"+t+"r_"+n.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:vc,useFormState:zp,useActionState:zp,useOptimistic:function(e){var t=Kt();t.memoizedState=t.baseState=e;var n={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=n,t=bc.bind(null,De,!0,n),n.dispatch=t,[e,t]},useMemoCache:sc,useCacheRefresh:function(){return Kt().memoizedState=cy.bind(null,De)},useEffectEvent:function(e){var t=Kt(),n={impl:e};return t.memoizedState=n,function(){if((We&2)!==0)throw Error(c(440));return n.impl.apply(void 0,arguments)}}},yc={readContext:Lt,use:qi,useCallback:Kp,useContext:Lt,useEffect:pc,useImperativeHandle:Qp,useInsertionEffect:Hp,useLayoutEffect:Vp,useMemo:Gp,useReducer:Hi,useRef:$p,useState:function(){return Hi(pn)},useDebugValue:hc,useDeferredValue:function(e,t){var n=vt();return Jp(n,Xe.memoizedState,e,t)},useTransition:function(){var e=Hi(pn)[0],t=vt().memoizedState;return[typeof e=="boolean"?e:No(e),t]},useSyncExternalStore:Sp,useId:eh,useHostTransitionStatus:vc,useFormState:Lp,useActionState:Lp,useOptimistic:function(e,t){var n=vt();return _p(n,Xe,e,t)},useMemoCache:sc,useCacheRefresh:th};yc.useEffectEvent=qp;var oh={readContext:Lt,use:qi,useCallback:Kp,useContext:Lt,useEffect:pc,useImperativeHandle:Qp,useInsertionEffect:Hp,useLayoutEffect:Vp,useMemo:Gp,useReducer:cc,useRef:$p,useState:function(){return cc(pn)},useDebugValue:hc,useDeferredValue:function(e,t){var n=vt();return Xe===null?mc(n,e,t):Jp(n,Xe.memoizedState,e,t)},useTransition:function(){var e=cc(pn)[0],t=vt().memoizedState;return[typeof e=="boolean"?e:No(e),t]},useSyncExternalStore:Sp,useId:eh,useHostTransitionStatus:vc,useFormState:Mp,useActionState:Mp,useOptimistic:function(e,t){var n=vt();return Xe!==null?_p(n,Xe,e,t):(n.baseState=e,[e,n.queue.dispatch])},useMemoCache:sc,useCacheRefresh:th};oh.useEffectEvent=qp;function kc(e,t,n,a){t=e.memoizedState,n=n(a,t),n=n==null?t:k({},t,n),e.memoizedState=n,e.lanes===0&&(e.updateQueue.baseState=n)}var wc={enqueueSetState:function(e,t,n){e=e._reactInternals;var a=br(),i=qn(a);i.payload=t,n!=null&&(i.callback=n),t=Hn(e,i,a),t!==null&&(ar(t,e,a),Fo(t,e,a))},enqueueReplaceState:function(e,t,n){e=e._reactInternals;var a=br(),i=qn(a);i.tag=1,i.payload=t,n!=null&&(i.callback=n),t=Hn(e,i,a),t!==null&&(ar(t,e,a),Fo(t,e,a))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var n=br(),a=qn(n);a.tag=2,t!=null&&(a.callback=t),t=Hn(e,a,n),t!==null&&(ar(t,e,n),Fo(t,e,n))}};function ih(e,t,n,a,i,u,p){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(a,u,p):t.prototype&&t.prototype.isPureReactComponent?!bo(n,a)||!bo(i,u):!0}function sh(e,t,n,a){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(n,a),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(n,a),t.state!==e&&wc.enqueueReplaceState(t,t.state,null)}function ja(e,t){var n=t;if("ref"in t){n={};for(var a in t)a!=="ref"&&(n[a]=t[a])}if(e=e.defaultProps){n===t&&(n=k({},n));for(var i in e)n[i]===void 0&&(n[i]=e[i])}return n}function uh(e){Si(e)}function ch(e){console.error(e)}function dh(e){Si(e)}function Ki(e,t){try{var n=e.onUncaughtError;n(t.value,{componentStack:t.stack})}catch(a){setTimeout(function(){throw a})}}function fh(e,t,n){try{var a=e.onCaughtError;a(n.value,{componentStack:n.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(i){setTimeout(function(){throw i})}}function xc(e,t,n){return n=qn(n),n.tag=3,n.payload={element:null},n.callback=function(){Ki(e,t)},n}function ph(e){return e=qn(e),e.tag=3,e}function hh(e,t,n,a){var i=n.type.getDerivedStateFromError;if(typeof i=="function"){var u=a.value;e.payload=function(){return i(u)},e.callback=function(){fh(t,n,a)}}var p=n.stateNode;p!==null&&typeof p.componentDidCatch=="function"&&(e.callback=function(){fh(t,n,a),typeof i!="function"&&(Jn===null?Jn=new Set([this]):Jn.add(this));var g=a.stack;this.componentDidCatch(a.value,{componentStack:g!==null?g:""})})}function fy(e,t,n,a,i){if(n.flags|=32768,a!==null&&typeof a=="object"&&typeof a.then=="function"){if(t=n.alternate,t!==null&&dl(t,n,i,!0),n=hr.current,n!==null){switch(n.tag){case 31:case 13:return Mr===null?os():n.alternate===null&&pt===0&&(pt=3),n.flags&=-257,n.flags|=65536,n.lanes=i,a===Ti?n.flags|=16384:(t=n.updateQueue,t===null?n.updateQueue=new Set([a]):t.add(a),Qc(e,a,i)),!1;case 22:return n.flags|=65536,a===Ti?n.flags|=16384:(t=n.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([a])},n.updateQueue=t):(n=t.retryQueue,n===null?t.retryQueue=new Set([a]):n.add(a)),Qc(e,a,i)),!1}throw Error(c(435,n.tag))}return Qc(e,a,i),os(),!1}if(Le)return t=hr.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=i,a!==$u&&(e=Error(c(422),{cause:a}),wo(Sr(e,n)))):(a!==$u&&(t=Error(c(423),{cause:a}),wo(Sr(t,n))),e=e.current.alternate,e.flags|=65536,i&=-i,e.lanes|=i,a=Sr(a,n),i=xc(e.stateNode,a,i),Yu(e,i),pt!==4&&(pt=2)),!1;var u=Error(c(520),{cause:a});if(u=Sr(u,n),Mo===null?Mo=[u]:Mo.push(u),pt!==4&&(pt=2),t===null)return!0;a=Sr(a,n),n=t;do{switch(n.tag){case 3:return n.flags|=65536,e=i&-i,n.lanes|=e,e=xc(n.stateNode,a,e),Yu(n,e),!1;case 1:if(t=n.type,u=n.stateNode,(n.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||u!==null&&typeof u.componentDidCatch=="function"&&(Jn===null||!Jn.has(u))))return n.flags|=65536,i&=-i,n.lanes|=i,i=ph(i),hh(i,e,n,a),Yu(n,i),!1}n=n.return}while(n!==null);return!1}var Ec=Error(c(461)),Ft=!1;function It(e,t,n,a){t.child=e===null?bp(t,null,n,a):_a(t,e.child,n,a)}function mh(e,t,n,a,i){n=n.render;var u=t.ref;if("ref"in a){var p={};for(var g in a)g!=="ref"&&(p[g]=a[g])}else p=a;return Da(t),a=ac(e,t,n,p,u,i),g=lc(),e!==null&&!Ft?(oc(e,t,i),hn(e,t,i)):(Le&&g&&Iu(t),t.flags|=1,It(e,t,a,i),t.child)}function gh(e,t,n,a,i){if(e===null){var u=n.type;return typeof u=="function"&&!Pu(u)&&u.defaultProps===void 0&&n.compare===null?(t.tag=15,t.type=u,vh(e,t,u,a,i)):(e=Bi(n.type,null,a,t,t.mode,i),e.ref=t.ref,e.return=t,t.child=e)}if(u=e.child,!_c(e,i)){var p=u.memoizedProps;if(n=n.compare,n=n!==null?n:bo,n(p,a)&&e.ref===t.ref)return hn(e,t,i)}return t.flags|=1,e=sn(u,a),e.ref=t.ref,e.return=t,t.child=e}function vh(e,t,n,a,i){if(e!==null){var u=e.memoizedProps;if(bo(u,a)&&e.ref===t.ref)if(Ft=!1,t.pendingProps=a=u,_c(e,i))(e.flags&131072)!==0&&(Ft=!0);else return t.lanes=e.lanes,hn(e,t,i)}return Cc(e,t,n,a,i)}function bh(e,t,n,a){var i=a.children,u=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),a.mode==="hidden"){if((t.flags&128)!==0){if(u=u!==null?u.baseLanes|n:n,e!==null){for(a=t.child=e.child,i=0;a!==null;)i=i|a.lanes|a.childLanes,a=a.sibling;a=i&~u}else a=0,t.child=null;return yh(e,t,u,n,a)}if((n&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&ji(t,u!==null?u.cachePool:null),u!==null?wp(t,u):ec(),xp(t);else return a=t.lanes=536870912,yh(e,t,u!==null?u.baseLanes|n:n,n,a)}else u!==null?(ji(t,u.cachePool),wp(t,u),Wn(),t.memoizedState=null):(e!==null&&ji(t,null),ec(),Wn());return It(e,t,i,n),t.child}function jo(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function yh(e,t,n,a,i){var u=Ku();return u=u===null?null:{parent:Ct._currentValue,pool:u},t.memoizedState={baseLanes:n,cachePool:u},e!==null&&ji(t,null),ec(),xp(t),e!==null&&dl(e,t,a,!0),t.childLanes=i,null}function Gi(e,t){return t=Xi({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function kh(e,t,n){return _a(t,e.child,null,n),e=Gi(t,t.pendingProps),e.flags|=2,mr(t),t.memoizedState=null,e}function py(e,t,n){var a=t.pendingProps,i=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(Le){if(a.mode==="hidden")return e=Gi(t,a),t.lanes=536870912,jo(null,e);if(rc(t),(e=at)?(e=Om(e,Ar),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Ln!==null?{id:Gr,overflow:Jr}:null,retryLane:536870912,hydrationErrors:null},n=np(e),n.return=t,t.child=n,zt=t,at=null)):e=null,e===null)throw Mn(t);return t.lanes=536870912,null}return Gi(t,a)}var u=e.memoizedState;if(u!==null){var p=u.dehydrated;if(rc(t),i)if(t.flags&256)t.flags&=-257,t=kh(e,t,n);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(c(558));else if(Ft||dl(e,t,n,!1),i=(n&e.childLanes)!==0,Ft||i){if(a=et,a!==null&&(p=lo(a,n),p!==0&&p!==u.retryLane))throw u.retryLane=p,Ea(e,p),ar(a,e,p),Ec;os(),t=kh(e,t,n)}else e=u.treeContext,at=Br(p.nextSibling),zt=t,Le=!0,In=null,Ar=!1,e!==null&&op(t,e),t=Gi(t,a),t.flags|=4096;return t}return e=sn(e.child,{mode:a.mode,children:a.children}),e.ref=t.ref,t.child=e,e.return=t,e}function Ji(e,t){var n=t.ref;if(n===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof n!="function"&&typeof n!="object")throw Error(c(284));(e===null||e.ref!==n)&&(t.flags|=4194816)}}function Cc(e,t,n,a,i){return Da(t),n=ac(e,t,n,a,void 0,i),a=lc(),e!==null&&!Ft?(oc(e,t,i),hn(e,t,i)):(Le&&a&&Iu(t),t.flags|=1,It(e,t,n,i),t.child)}function wh(e,t,n,a,i,u){return Da(t),t.updateQueue=null,n=Cp(t,a,n,i),Ep(e),a=lc(),e!==null&&!Ft?(oc(e,t,u),hn(e,t,u)):(Le&&a&&Iu(t),t.flags|=1,It(e,t,n,u),t.child)}function xh(e,t,n,a,i){if(Da(t),t.stateNode===null){var u=il,p=n.contextType;typeof p=="object"&&p!==null&&(u=Lt(p)),u=new n(a,u),t.memoizedState=u.state!==null&&u.state!==void 0?u.state:null,u.updater=wc,t.stateNode=u,u._reactInternals=t,u=t.stateNode,u.props=a,u.state=t.memoizedState,u.refs={},Ju(t),p=n.contextType,u.context=typeof p=="object"&&p!==null?Lt(p):il,u.state=t.memoizedState,p=n.getDerivedStateFromProps,typeof p=="function"&&(kc(t,n,p,a),u.state=t.memoizedState),typeof n.getDerivedStateFromProps=="function"||typeof u.getSnapshotBeforeUpdate=="function"||typeof u.UNSAFE_componentWillMount!="function"&&typeof u.componentWillMount!="function"||(p=u.state,typeof u.componentWillMount=="function"&&u.componentWillMount(),typeof u.UNSAFE_componentWillMount=="function"&&u.UNSAFE_componentWillMount(),p!==u.state&&wc.enqueueReplaceState(u,u.state,null),Ao(t,a,u,i),Do(),u.state=t.memoizedState),typeof u.componentDidMount=="function"&&(t.flags|=4194308),a=!0}else if(e===null){u=t.stateNode;var g=t.memoizedProps,E=ja(n,g);u.props=E;var _=u.context,I=n.contextType;p=il,typeof I=="object"&&I!==null&&(p=Lt(I));var H=n.getDerivedStateFromProps;I=typeof H=="function"||typeof u.getSnapshotBeforeUpdate=="function",g=t.pendingProps!==g,I||typeof u.UNSAFE_componentWillReceiveProps!="function"&&typeof u.componentWillReceiveProps!="function"||(g||_!==p)&&sh(t,u,a,p),Un=!1;var j=t.memoizedState;u.state=j,Ao(t,a,u,i),Do(),_=t.memoizedState,g||j!==_||Un?(typeof H=="function"&&(kc(t,n,H,a),_=t.memoizedState),(E=Un||ih(t,n,E,a,j,_,p))?(I||typeof u.UNSAFE_componentWillMount!="function"&&typeof u.componentWillMount!="function"||(typeof u.componentWillMount=="function"&&u.componentWillMount(),typeof u.UNSAFE_componentWillMount=="function"&&u.UNSAFE_componentWillMount()),typeof u.componentDidMount=="function"&&(t.flags|=4194308)):(typeof u.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=a,t.memoizedState=_),u.props=a,u.state=_,u.context=p,a=E):(typeof u.componentDidMount=="function"&&(t.flags|=4194308),a=!1)}else{u=t.stateNode,Xu(e,t),p=t.memoizedProps,I=ja(n,p),u.props=I,H=t.pendingProps,j=u.context,_=n.contextType,E=il,typeof _=="object"&&_!==null&&(E=Lt(_)),g=n.getDerivedStateFromProps,(_=typeof g=="function"||typeof u.getSnapshotBeforeUpdate=="function")||typeof u.UNSAFE_componentWillReceiveProps!="function"&&typeof u.componentWillReceiveProps!="function"||(p!==H||j!==E)&&sh(t,u,a,E),Un=!1,j=t.memoizedState,u.state=j,Ao(t,a,u,i),Do();var P=t.memoizedState;p!==H||j!==P||Un||e!==null&&e.dependencies!==null&&_i(e.dependencies)?(typeof g=="function"&&(kc(t,n,g,a),P=t.memoizedState),(I=Un||ih(t,n,I,a,j,P,E)||e!==null&&e.dependencies!==null&&_i(e.dependencies))?(_||typeof u.UNSAFE_componentWillUpdate!="function"&&typeof u.componentWillUpdate!="function"||(typeof u.componentWillUpdate=="function"&&u.componentWillUpdate(a,P,E),typeof u.UNSAFE_componentWillUpdate=="function"&&u.UNSAFE_componentWillUpdate(a,P,E)),typeof u.componentDidUpdate=="function"&&(t.flags|=4),typeof u.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof u.componentDidUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=4),typeof u.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=1024),t.memoizedProps=a,t.memoizedState=P),u.props=a,u.state=P,u.context=E,a=I):(typeof u.componentDidUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=4),typeof u.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=1024),a=!1)}return u=a,Ji(e,t),a=(t.flags&128)!==0,u||a?(u=t.stateNode,n=a&&typeof n.getDerivedStateFromError!="function"?null:u.render(),t.flags|=1,e!==null&&a?(t.child=_a(t,e.child,null,i),t.child=_a(t,null,n,i)):It(e,t,n,i),t.memoizedState=u.state,e=t.child):e=hn(e,t,i),e}function Eh(e,t,n,a){return Sa(),t.flags|=256,It(e,t,n,a),t.child}var Sc={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Fc(e){return{baseLanes:e,cachePool:fp()}}function Dc(e,t,n){return e=e!==null?e.childLanes&~n:0,t&&(e|=vr),e}function Ch(e,t,n){var a=t.pendingProps,i=!1,u=(t.flags&128)!==0,p;if((p=u)||(p=e!==null&&e.memoizedState===null?!1:(gt.current&2)!==0),p&&(i=!0,t.flags&=-129),p=(t.flags&32)!==0,t.flags&=-33,e===null){if(Le){if(i?Vn(t):Wn(),(e=at)?(e=Om(e,Ar),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Ln!==null?{id:Gr,overflow:Jr}:null,retryLane:536870912,hydrationErrors:null},n=np(e),n.return=t,t.child=n,zt=t,at=null)):e=null,e===null)throw Mn(t);return id(e)?t.lanes=32:t.lanes=536870912,null}var g=a.children;return a=a.fallback,i?(Wn(),i=t.mode,g=Xi({mode:"hidden",children:g},i),a=Ca(a,i,n,null),g.return=t,a.return=t,g.sibling=a,t.child=g,a=t.child,a.memoizedState=Fc(n),a.childLanes=Dc(e,p,n),t.memoizedState=Sc,jo(null,a)):(Vn(t),Ac(t,g))}var E=e.memoizedState;if(E!==null&&(g=E.dehydrated,g!==null)){if(u)t.flags&256?(Vn(t),t.flags&=-257,t=Bc(e,t,n)):t.memoizedState!==null?(Wn(),t.child=e.child,t.flags|=128,t=null):(Wn(),g=a.fallback,i=t.mode,a=Xi({mode:"visible",children:a.children},i),g=Ca(g,i,n,null),g.flags|=2,a.return=t,g.return=t,a.sibling=g,t.child=a,_a(t,e.child,null,n),a=t.child,a.memoizedState=Fc(n),a.childLanes=Dc(e,p,n),t.memoizedState=Sc,t=jo(null,a));else if(Vn(t),id(g)){if(p=g.nextSibling&&g.nextSibling.dataset,p)var _=p.dgst;p=_,a=Error(c(419)),a.stack="",a.digest=p,wo({value:a,source:null,stack:null}),t=Bc(e,t,n)}else if(Ft||dl(e,t,n,!1),p=(n&e.childLanes)!==0,Ft||p){if(p=et,p!==null&&(a=lo(p,n),a!==0&&a!==E.retryLane))throw E.retryLane=a,Ea(e,a),ar(p,e,a),Ec;od(g)||os(),t=Bc(e,t,n)}else od(g)?(t.flags|=192,t.child=e.child,t=null):(e=E.treeContext,at=Br(g.nextSibling),zt=t,Le=!0,In=null,Ar=!1,e!==null&&op(t,e),t=Ac(t,a.children),t.flags|=4096);return t}return i?(Wn(),g=a.fallback,i=t.mode,E=e.child,_=E.sibling,a=sn(E,{mode:"hidden",children:a.children}),a.subtreeFlags=E.subtreeFlags&65011712,_!==null?g=sn(_,g):(g=Ca(g,i,n,null),g.flags|=2),g.return=t,a.return=t,a.sibling=g,t.child=a,jo(null,a),a=t.child,g=e.child.memoizedState,g===null?g=Fc(n):(i=g.cachePool,i!==null?(E=Ct._currentValue,i=i.parent!==E?{parent:E,pool:E}:i):i=fp(),g={baseLanes:g.baseLanes|n,cachePool:i}),a.memoizedState=g,a.childLanes=Dc(e,p,n),t.memoizedState=Sc,jo(e.child,a)):(Vn(t),n=e.child,e=n.sibling,n=sn(n,{mode:"visible",children:a.children}),n.return=t,n.sibling=null,e!==null&&(p=t.deletions,p===null?(t.deletions=[e],t.flags|=16):p.push(e)),t.child=n,t.memoizedState=null,n)}function Ac(e,t){return t=Xi({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function Xi(e,t){return e=pr(22,e,null,t),e.lanes=0,e}function Bc(e,t,n){return _a(t,e.child,null,n),e=Ac(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function Sh(e,t,n){e.lanes|=t;var a=e.alternate;a!==null&&(a.lanes|=t),Hu(e.return,t,n)}function Nc(e,t,n,a,i,u){var p=e.memoizedState;p===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:a,tail:n,tailMode:i,treeForkCount:u}:(p.isBackwards=t,p.rendering=null,p.renderingStartTime=0,p.last=a,p.tail=n,p.tailMode=i,p.treeForkCount=u)}function Fh(e,t,n){var a=t.pendingProps,i=a.revealOrder,u=a.tail;a=a.children;var p=gt.current,g=(p&2)!==0;if(g?(p=p&1|2,t.flags|=128):p&=1,$(gt,p),It(e,t,a,n),a=Le?ko:0,!g&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&Sh(e,n,t);else if(e.tag===19)Sh(e,n,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(i){case"forwards":for(n=t.child,i=null;n!==null;)e=n.alternate,e!==null&&Ii(e)===null&&(i=n),n=n.sibling;n=i,n===null?(i=t.child,t.child=null):(i=n.sibling,n.sibling=null),Nc(t,!1,i,n,u,a);break;case"backwards":case"unstable_legacy-backwards":for(n=null,i=t.child,t.child=null;i!==null;){if(e=i.alternate,e!==null&&Ii(e)===null){t.child=i;break}e=i.sibling,i.sibling=n,n=i,i=e}Nc(t,!0,n,null,u,a);break;case"together":Nc(t,!1,null,null,void 0,a);break;default:t.memoizedState=null}return t.child}function hn(e,t,n){if(e!==null&&(t.dependencies=e.dependencies),Gn|=t.lanes,(n&t.childLanes)===0)if(e!==null){if(dl(e,t,n,!1),(n&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(c(153));if(t.child!==null){for(e=t.child,n=sn(e,e.pendingProps),t.child=n,n.return=t;e.sibling!==null;)e=e.sibling,n=n.sibling=sn(e,e.pendingProps),n.return=t;n.sibling=null}return t.child}function _c(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&_i(e)))}function hy(e,t,n){switch(t.tag){case 3:He(t,t.stateNode.containerInfo),$n(t,Ct,e.memoizedState.cache),Sa();break;case 27:case 5:tt(t);break;case 4:He(t,t.stateNode.containerInfo);break;case 10:$n(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,rc(t),null;break;case 13:var a=t.memoizedState;if(a!==null)return a.dehydrated!==null?(Vn(t),t.flags|=128,null):(n&t.child.childLanes)!==0?Ch(e,t,n):(Vn(t),e=hn(e,t,n),e!==null?e.sibling:null);Vn(t);break;case 19:var i=(e.flags&128)!==0;if(a=(n&t.childLanes)!==0,a||(dl(e,t,n,!1),a=(n&t.childLanes)!==0),i){if(a)return Fh(e,t,n);t.flags|=128}if(i=t.memoizedState,i!==null&&(i.rendering=null,i.tail=null,i.lastEffect=null),$(gt,gt.current),a)break;return null;case 22:return t.lanes=0,bh(e,t,n,t.pendingProps);case 24:$n(t,Ct,e.memoizedState.cache)}return hn(e,t,n)}function Dh(e,t,n){if(e!==null)if(e.memoizedProps!==t.pendingProps)Ft=!0;else{if(!_c(e,n)&&(t.flags&128)===0)return Ft=!1,hy(e,t,n);Ft=(e.flags&131072)!==0}else Ft=!1,Le&&(t.flags&1048576)!==0&&lp(t,ko,t.index);switch(t.lanes=0,t.tag){case 16:e:{var a=t.pendingProps;if(e=Ba(t.elementType),t.type=e,typeof e=="function")Pu(e)?(a=ja(e,a),t.tag=1,t=xh(null,t,e,a,n)):(t.tag=0,t=Cc(null,t,e,a,n));else{if(e!=null){var i=e.$$typeof;if(i===le){t.tag=11,t=mh(null,t,e,a,n);break e}else if(i===Q){t.tag=14,t=gh(null,t,e,a,n);break e}}throw t=xe(e)||e,Error(c(306,t,""))}}return t;case 0:return Cc(e,t,t.type,t.pendingProps,n);case 1:return a=t.type,i=ja(a,t.pendingProps),xh(e,t,a,i,n);case 3:e:{if(He(t,t.stateNode.containerInfo),e===null)throw Error(c(387));a=t.pendingProps;var u=t.memoizedState;i=u.element,Xu(e,t),Ao(t,a,null,n);var p=t.memoizedState;if(a=p.cache,$n(t,Ct,a),a!==u.cache&&Vu(t,[Ct],n,!0),Do(),a=p.element,u.isDehydrated)if(u={element:a,isDehydrated:!1,cache:p.cache},t.updateQueue.baseState=u,t.memoizedState=u,t.flags&256){t=Eh(e,t,a,n);break e}else if(a!==i){i=Sr(Error(c(424)),t),wo(i),t=Eh(e,t,a,n);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(at=Br(e.firstChild),zt=t,Le=!0,In=null,Ar=!0,n=bp(t,null,a,n),t.child=n;n;)n.flags=n.flags&-3|4096,n=n.sibling}else{if(Sa(),a===i){t=hn(e,t,n);break e}It(e,t,a,n)}t=t.child}return t;case 26:return Ji(e,t),e===null?(n=Mm(t.type,null,t.pendingProps,null))?t.memoizedState=n:Le||(n=t.type,e=t.pendingProps,a=ms(Y.current).createElement(n),a[wt]=t,a[xt]=e,Mt(a,n,e),Et(a),t.stateNode=a):t.memoizedState=Mm(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return tt(t),e===null&&Le&&(a=t.stateNode=zm(t.type,t.pendingProps,Y.current),zt=t,Ar=!0,i=at,ea(t.type)?(sd=i,at=Br(a.firstChild)):at=i),It(e,t,t.pendingProps.children,n),Ji(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&Le&&((i=a=at)&&(a=Uy(a,t.type,t.pendingProps,Ar),a!==null?(t.stateNode=a,zt=t,at=Br(a.firstChild),Ar=!1,i=!0):i=!1),i||Mn(t)),tt(t),i=t.type,u=t.pendingProps,p=e!==null?e.memoizedProps:null,a=u.children,nd(i,u)?a=null:p!==null&&nd(i,p)&&(t.flags|=32),t.memoizedState!==null&&(i=ac(e,t,ly,null,null,n),Ko._currentValue=i),Ji(e,t),It(e,t,a,n),t.child;case 6:return e===null&&Le&&((e=n=at)&&(n=qy(n,t.pendingProps,Ar),n!==null?(t.stateNode=n,zt=t,at=null,e=!0):e=!1),e||Mn(t)),null;case 13:return Ch(e,t,n);case 4:return He(t,t.stateNode.containerInfo),a=t.pendingProps,e===null?t.child=_a(t,null,a,n):It(e,t,a,n),t.child;case 11:return mh(e,t,t.type,t.pendingProps,n);case 7:return It(e,t,t.pendingProps,n),t.child;case 8:return It(e,t,t.pendingProps.children,n),t.child;case 12:return It(e,t,t.pendingProps.children,n),t.child;case 10:return a=t.pendingProps,$n(t,t.type,a.value),It(e,t,a.children,n),t.child;case 9:return i=t.type._context,a=t.pendingProps.children,Da(t),i=Lt(i),a=a(i),t.flags|=1,It(e,t,a,n),t.child;case 14:return gh(e,t,t.type,t.pendingProps,n);case 15:return vh(e,t,t.type,t.pendingProps,n);case 19:return Fh(e,t,n);case 31:return py(e,t,n);case 22:return bh(e,t,n,t.pendingProps);case 24:return Da(t),a=Lt(Ct),e===null?(i=Ku(),i===null&&(i=et,u=Wu(),i.pooledCache=u,u.refCount++,u!==null&&(i.pooledCacheLanes|=n),i=u),t.memoizedState={parent:a,cache:i},Ju(t),$n(t,Ct,i)):((e.lanes&n)!==0&&(Xu(e,t),Ao(t,null,null,n),Do()),i=e.memoizedState,u=t.memoizedState,i.parent!==a?(i={parent:a,cache:a},t.memoizedState=i,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=i),$n(t,Ct,a)):(a=u.cache,$n(t,Ct,a),a!==i.cache&&Vu(t,[Ct],n,!0))),It(e,t,t.pendingProps.children,n),t.child;case 29:throw t.pendingProps}throw Error(c(156,t.tag))}function mn(e){e.flags|=4}function Rc(e,t,n,a,i){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(i&335544128)===i)if(e.stateNode.complete)e.flags|=8192;else if(em())e.flags|=8192;else throw Na=Ti,Gu}else e.flags&=-16777217}function Ah(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!Vm(t))if(em())e.flags|=8192;else throw Na=Ti,Gu}function Yi(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?kt():536870912,e.lanes|=t,El|=t)}function Oo(e,t){if(!Le)switch(e.tailMode){case"hidden":t=e.tail;for(var n=null;t!==null;)t.alternate!==null&&(n=t),t=t.sibling;n===null?e.tail=null:n.sibling=null;break;case"collapsed":n=e.tail;for(var a=null;n!==null;)n.alternate!==null&&(a=n),n=n.sibling;a===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:a.sibling=null}}function lt(e){var t=e.alternate!==null&&e.alternate.child===e.child,n=0,a=0;if(t)for(var i=e.child;i!==null;)n|=i.lanes|i.childLanes,a|=i.subtreeFlags&65011712,a|=i.flags&65011712,i.return=e,i=i.sibling;else for(i=e.child;i!==null;)n|=i.lanes|i.childLanes,a|=i.subtreeFlags,a|=i.flags,i.return=e,i=i.sibling;return e.subtreeFlags|=a,e.childLanes=n,t}function my(e,t,n){var a=t.pendingProps;switch(Mu(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return lt(t),null;case 1:return lt(t),null;case 3:return n=t.stateNode,a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),dn(Ct),Me(),n.pendingContext&&(n.context=n.pendingContext,n.pendingContext=null),(e===null||e.child===null)&&(cl(t)?mn(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,Uu())),lt(t),null;case 26:var i=t.type,u=t.memoizedState;return e===null?(mn(t),u!==null?(lt(t),Ah(t,u)):(lt(t),Rc(t,i,null,a,n))):u?u!==e.memoizedState?(mn(t),lt(t),Ah(t,u)):(lt(t),t.flags&=-16777217):(e=e.memoizedProps,e!==a&&mn(t),lt(t),Rc(t,i,e,a,n)),null;case 27:if(Ve(t),n=Y.current,i=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&mn(t);else{if(!a){if(t.stateNode===null)throw Error(c(166));return lt(t),null}e=Z.current,cl(t)?ip(t):(e=zm(i,a,n),t.stateNode=e,mn(t))}return lt(t),null;case 5:if(Ve(t),i=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&mn(t);else{if(!a){if(t.stateNode===null)throw Error(c(166));return lt(t),null}if(u=Z.current,cl(t))ip(t);else{var p=ms(Y.current);switch(u){case 1:u=p.createElementNS("http://www.w3.org/2000/svg",i);break;case 2:u=p.createElementNS("http://www.w3.org/1998/Math/MathML",i);break;default:switch(i){case"svg":u=p.createElementNS("http://www.w3.org/2000/svg",i);break;case"math":u=p.createElementNS("http://www.w3.org/1998/Math/MathML",i);break;case"script":u=p.createElement("div"),u.innerHTML="<script><\/script>",u=u.removeChild(u.firstChild);break;case"select":u=typeof a.is=="string"?p.createElement("select",{is:a.is}):p.createElement("select"),a.multiple?u.multiple=!0:a.size&&(u.size=a.size);break;default:u=typeof a.is=="string"?p.createElement(i,{is:a.is}):p.createElement(i)}}u[wt]=t,u[xt]=a;e:for(p=t.child;p!==null;){if(p.tag===5||p.tag===6)u.appendChild(p.stateNode);else if(p.tag!==4&&p.tag!==27&&p.child!==null){p.child.return=p,p=p.child;continue}if(p===t)break e;for(;p.sibling===null;){if(p.return===null||p.return===t)break e;p=p.return}p.sibling.return=p.return,p=p.sibling}t.stateNode=u;e:switch(Mt(u,i,a),i){case"button":case"input":case"select":case"textarea":a=!!a.autoFocus;break e;case"img":a=!0;break e;default:a=!1}a&&mn(t)}}return lt(t),Rc(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,n),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==a&&mn(t);else{if(typeof a!="string"&&t.stateNode===null)throw Error(c(166));if(e=Y.current,cl(t)){if(e=t.stateNode,n=t.memoizedProps,a=null,i=zt,i!==null)switch(i.tag){case 27:case 5:a=i.memoizedProps}e[wt]=t,e=!!(e.nodeValue===n||a!==null&&a.suppressHydrationWarning===!0||Fm(e.nodeValue,n)),e||Mn(t,!0)}else e=ms(e).createTextNode(a),e[wt]=t,t.stateNode=e}return lt(t),null;case 31:if(n=t.memoizedState,e===null||e.memoizedState!==null){if(a=cl(t),n!==null){if(e===null){if(!a)throw Error(c(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(c(557));e[wt]=t}else Sa(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;lt(t),e=!1}else n=Uu(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=n),e=!0;if(!e)return t.flags&256?(mr(t),t):(mr(t),null);if((t.flags&128)!==0)throw Error(c(558))}return lt(t),null;case 13:if(a=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(i=cl(t),a!==null&&a.dehydrated!==null){if(e===null){if(!i)throw Error(c(318));if(i=t.memoizedState,i=i!==null?i.dehydrated:null,!i)throw Error(c(317));i[wt]=t}else Sa(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;lt(t),i=!1}else i=Uu(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=i),i=!0;if(!i)return t.flags&256?(mr(t),t):(mr(t),null)}return mr(t),(t.flags&128)!==0?(t.lanes=n,t):(n=a!==null,e=e!==null&&e.memoizedState!==null,n&&(a=t.child,i=null,a.alternate!==null&&a.alternate.memoizedState!==null&&a.alternate.memoizedState.cachePool!==null&&(i=a.alternate.memoizedState.cachePool.pool),u=null,a.memoizedState!==null&&a.memoizedState.cachePool!==null&&(u=a.memoizedState.cachePool.pool),u!==i&&(a.flags|=2048)),n!==e&&n&&(t.child.flags|=8192),Yi(t,t.updateQueue),lt(t),null);case 4:return Me(),e===null&&Yc(t.stateNode.containerInfo),lt(t),null;case 10:return dn(t.type),lt(t),null;case 19:if(T(gt),a=t.memoizedState,a===null)return lt(t),null;if(i=(t.flags&128)!==0,u=a.rendering,u===null)if(i)Oo(a,!1);else{if(pt!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(u=Ii(e),u!==null){for(t.flags|=128,Oo(a,!1),e=u.updateQueue,t.updateQueue=e,Yi(t,e),t.subtreeFlags=0,e=n,n=t.child;n!==null;)rp(n,e),n=n.sibling;return $(gt,gt.current&1|2),Le&&un(t,a.treeForkCount),t.child}e=e.sibling}a.tail!==null&&qt()>ns&&(t.flags|=128,i=!0,Oo(a,!1),t.lanes=4194304)}else{if(!i)if(e=Ii(u),e!==null){if(t.flags|=128,i=!0,e=e.updateQueue,t.updateQueue=e,Yi(t,e),Oo(a,!0),a.tail===null&&a.tailMode==="hidden"&&!u.alternate&&!Le)return lt(t),null}else 2*qt()-a.renderingStartTime>ns&&n!==536870912&&(t.flags|=128,i=!0,Oo(a,!1),t.lanes=4194304);a.isBackwards?(u.sibling=t.child,t.child=u):(e=a.last,e!==null?e.sibling=u:t.child=u,a.last=u)}return a.tail!==null?(e=a.tail,a.rendering=e,a.tail=e.sibling,a.renderingStartTime=qt(),e.sibling=null,n=gt.current,$(gt,i?n&1|2:n&1),Le&&un(t,a.treeForkCount),e):(lt(t),null);case 22:case 23:return mr(t),tc(),a=t.memoizedState!==null,e!==null?e.memoizedState!==null!==a&&(t.flags|=8192):a&&(t.flags|=8192),a?(n&536870912)!==0&&(t.flags&128)===0&&(lt(t),t.subtreeFlags&6&&(t.flags|=8192)):lt(t),n=t.updateQueue,n!==null&&Yi(t,n.retryQueue),n=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),a=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(a=t.memoizedState.cachePool.pool),a!==n&&(t.flags|=2048),e!==null&&T(Aa),null;case 24:return n=null,e!==null&&(n=e.memoizedState.cache),t.memoizedState.cache!==n&&(t.flags|=2048),dn(Ct),lt(t),null;case 25:return null;case 30:return null}throw Error(c(156,t.tag))}function gy(e,t){switch(Mu(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return dn(Ct),Me(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return Ve(t),null;case 31:if(t.memoizedState!==null){if(mr(t),t.alternate===null)throw Error(c(340));Sa()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(mr(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(c(340));Sa()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return T(gt),null;case 4:return Me(),null;case 10:return dn(t.type),null;case 22:case 23:return mr(t),tc(),e!==null&&T(Aa),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return dn(Ct),null;case 25:return null;default:return null}}function Bh(e,t){switch(Mu(t),t.tag){case 3:dn(Ct),Me();break;case 26:case 27:case 5:Ve(t);break;case 4:Me();break;case 31:t.memoizedState!==null&&mr(t);break;case 13:mr(t);break;case 19:T(gt);break;case 10:dn(t.type);break;case 22:case 23:mr(t),tc(),e!==null&&T(Aa);break;case 24:dn(Ct)}}function To(e,t){try{var n=t.updateQueue,a=n!==null?n.lastEffect:null;if(a!==null){var i=a.next;n=i;do{if((n.tag&e)===e){a=void 0;var u=n.create,p=n.inst;a=u(),p.destroy=a}n=n.next}while(n!==i)}}catch(g){Ke(t,t.return,g)}}function Qn(e,t,n){try{var a=t.updateQueue,i=a!==null?a.lastEffect:null;if(i!==null){var u=i.next;a=u;do{if((a.tag&e)===e){var p=a.inst,g=p.destroy;if(g!==void 0){p.destroy=void 0,i=t;var E=n,_=g;try{_()}catch(I){Ke(i,E,I)}}}a=a.next}while(a!==u)}}catch(I){Ke(t,t.return,I)}}function Nh(e){var t=e.updateQueue;if(t!==null){var n=e.stateNode;try{kp(t,n)}catch(a){Ke(e,e.return,a)}}}function _h(e,t,n){n.props=ja(e.type,e.memoizedProps),n.state=e.memoizedState;try{n.componentWillUnmount()}catch(a){Ke(e,t,a)}}function Po(e,t){try{var n=e.ref;if(n!==null){switch(e.tag){case 26:case 27:case 5:var a=e.stateNode;break;case 30:a=e.stateNode;break;default:a=e.stateNode}typeof n=="function"?e.refCleanup=n(a):n.current=a}}catch(i){Ke(e,t,i)}}function Xr(e,t){var n=e.ref,a=e.refCleanup;if(n!==null)if(typeof a=="function")try{a()}catch(i){Ke(e,t,i)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof n=="function")try{n(null)}catch(i){Ke(e,t,i)}else n.current=null}function Rh(e){var t=e.type,n=e.memoizedProps,a=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":n.autoFocus&&a.focus();break e;case"img":n.src?a.src=n.src:n.srcSet&&(a.srcset=n.srcSet)}}catch(i){Ke(e,e.return,i)}}function jc(e,t,n){try{var a=e.stateNode;Py(a,e.type,n,t),a[xt]=t}catch(i){Ke(e,e.return,i)}}function jh(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&ea(e.type)||e.tag===4}function Oc(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||jh(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&ea(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function Tc(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?(n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n).insertBefore(e,t):(t=n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n,t.appendChild(e),n=n._reactRootContainer,n!=null||t.onclick!==null||(t.onclick=ln));else if(a!==4&&(a===27&&ea(e.type)&&(n=e.stateNode,t=null),e=e.child,e!==null))for(Tc(e,t,n),e=e.sibling;e!==null;)Tc(e,t,n),e=e.sibling}function Zi(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?n.insertBefore(e,t):n.appendChild(e);else if(a!==4&&(a===27&&ea(e.type)&&(n=e.stateNode),e=e.child,e!==null))for(Zi(e,t,n),e=e.sibling;e!==null;)Zi(e,t,n),e=e.sibling}function Oh(e){var t=e.stateNode,n=e.memoizedProps;try{for(var a=e.type,i=t.attributes;i.length;)t.removeAttributeNode(i[0]);Mt(t,a,n),t[wt]=e,t[xt]=n}catch(u){Ke(e,e.return,u)}}var gn=!1,Dt=!1,Pc=!1,Th=typeof WeakSet=="function"?WeakSet:Set,Tt=null;function vy(e,t){if(e=e.containerInfo,td=xs,e=Qf(e),Bu(e)){if("selectionStart"in e)var n={start:e.selectionStart,end:e.selectionEnd};else e:{n=(n=e.ownerDocument)&&n.defaultView||window;var a=n.getSelection&&n.getSelection();if(a&&a.rangeCount!==0){n=a.anchorNode;var i=a.anchorOffset,u=a.focusNode;a=a.focusOffset;try{n.nodeType,u.nodeType}catch{n=null;break e}var p=0,g=-1,E=-1,_=0,I=0,H=e,j=null;t:for(;;){for(var P;H!==n||i!==0&&H.nodeType!==3||(g=p+i),H!==u||a!==0&&H.nodeType!==3||(E=p+a),H.nodeType===3&&(p+=H.nodeValue.length),(P=H.firstChild)!==null;)j=H,H=P;for(;;){if(H===e)break t;if(j===n&&++_===i&&(g=p),j===u&&++I===a&&(E=p),(P=H.nextSibling)!==null)break;H=j,j=H.parentNode}H=P}n=g===-1||E===-1?null:{start:g,end:E}}else n=null}n=n||{start:0,end:0}}else n=null;for(rd={focusedElem:e,selectionRange:n},xs=!1,Tt=t;Tt!==null;)if(t=Tt,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,Tt=e;else for(;Tt!==null;){switch(t=Tt,u=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(n=0;n<e.length;n++)i=e[n],i.ref.impl=i.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&u!==null){e=void 0,n=t,i=u.memoizedProps,u=u.memoizedState,a=n.stateNode;try{var ie=ja(n.type,i);e=a.getSnapshotBeforeUpdate(ie,u),a.__reactInternalSnapshotBeforeUpdate=e}catch(ye){Ke(n,n.return,ye)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,n=e.nodeType,n===9)ld(e);else if(n===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":ld(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(c(163))}if(e=t.sibling,e!==null){e.return=t.return,Tt=e;break}Tt=t.return}}function Ph(e,t,n){var a=n.flags;switch(n.tag){case 0:case 11:case 15:bn(e,n),a&4&&To(5,n);break;case 1:if(bn(e,n),a&4)if(e=n.stateNode,t===null)try{e.componentDidMount()}catch(p){Ke(n,n.return,p)}else{var i=ja(n.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(i,t,e.__reactInternalSnapshotBeforeUpdate)}catch(p){Ke(n,n.return,p)}}a&64&&Nh(n),a&512&&Po(n,n.return);break;case 3:if(bn(e,n),a&64&&(e=n.updateQueue,e!==null)){if(t=null,n.child!==null)switch(n.child.tag){case 27:case 5:t=n.child.stateNode;break;case 1:t=n.child.stateNode}try{kp(e,t)}catch(p){Ke(n,n.return,p)}}break;case 27:t===null&&a&4&&Oh(n);case 26:case 5:bn(e,n),t===null&&a&4&&Rh(n),a&512&&Po(n,n.return);break;case 12:bn(e,n);break;case 31:bn(e,n),a&4&&Ih(e,n);break;case 13:bn(e,n),a&4&&Mh(e,n),a&64&&(e=n.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(n=Fy.bind(null,n),Hy(e,n))));break;case 22:if(a=n.memoizedState!==null||gn,!a){t=t!==null&&t.memoizedState!==null||Dt,i=gn;var u=Dt;gn=a,(Dt=t)&&!u?yn(e,n,(n.subtreeFlags&8772)!==0):bn(e,n),gn=i,Dt=u}break;case 30:break;default:bn(e,n)}}function zh(e){var t=e.alternate;t!==null&&(e.alternate=null,zh(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&uo(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var st=null,er=!1;function vn(e,t,n){for(n=n.child;n!==null;)Lh(e,t,n),n=n.sibling}function Lh(e,t,n){if(Rt&&typeof Rt.onCommitFiberUnmount=="function")try{Rt.onCommitFiberUnmount(tn,n)}catch{}switch(n.tag){case 26:Dt||Xr(n,t),vn(e,t,n),n.memoizedState?n.memoizedState.count--:n.stateNode&&(n=n.stateNode,n.parentNode.removeChild(n));break;case 27:Dt||Xr(n,t);var a=st,i=er;ea(n.type)&&(st=n.stateNode,er=!1),vn(e,t,n),Vo(n.stateNode),st=a,er=i;break;case 5:Dt||Xr(n,t);case 6:if(a=st,i=er,st=null,vn(e,t,n),st=a,er=i,st!==null)if(er)try{(st.nodeType===9?st.body:st.nodeName==="HTML"?st.ownerDocument.body:st).removeChild(n.stateNode)}catch(u){Ke(n,t,u)}else try{st.removeChild(n.stateNode)}catch(u){Ke(n,t,u)}break;case 18:st!==null&&(er?(e=st,Rm(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,n.stateNode),_l(e)):Rm(st,n.stateNode));break;case 4:a=st,i=er,st=n.stateNode.containerInfo,er=!0,vn(e,t,n),st=a,er=i;break;case 0:case 11:case 14:case 15:Qn(2,n,t),Dt||Qn(4,n,t),vn(e,t,n);break;case 1:Dt||(Xr(n,t),a=n.stateNode,typeof a.componentWillUnmount=="function"&&_h(n,t,a)),vn(e,t,n);break;case 21:vn(e,t,n);break;case 22:Dt=(a=Dt)||n.memoizedState!==null,vn(e,t,n),Dt=a;break;default:vn(e,t,n)}}function Ih(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{_l(e)}catch(n){Ke(t,t.return,n)}}}function Mh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{_l(e)}catch(n){Ke(t,t.return,n)}}function by(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Th),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Th),t;default:throw Error(c(435,e.tag))}}function es(e,t){var n=by(e);t.forEach(function(a){if(!n.has(a)){n.add(a);var i=Dy.bind(null,e,a);a.then(i,i)}})}function tr(e,t){var n=t.deletions;if(n!==null)for(var a=0;a<n.length;a++){var i=n[a],u=e,p=t,g=p;e:for(;g!==null;){switch(g.tag){case 27:if(ea(g.type)){st=g.stateNode,er=!1;break e}break;case 5:st=g.stateNode,er=!1;break e;case 3:case 4:st=g.stateNode.containerInfo,er=!0;break e}g=g.return}if(st===null)throw Error(c(160));Lh(u,p,i),st=null,er=!1,u=i.alternate,u!==null&&(u.return=null),i.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)$h(t,e),t=t.sibling}var $r=null;function $h(e,t){var n=e.alternate,a=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:tr(t,e),rr(e),a&4&&(Qn(3,e,e.return),To(3,e),Qn(5,e,e.return));break;case 1:tr(t,e),rr(e),a&512&&(Dt||n===null||Xr(n,n.return)),a&64&&gn&&(e=e.updateQueue,e!==null&&(a=e.callbacks,a!==null&&(n=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=n===null?a:n.concat(a))));break;case 26:var i=$r;if(tr(t,e),rr(e),a&512&&(Dt||n===null||Xr(n,n.return)),a&4){var u=n!==null?n.memoizedState:null;if(a=e.memoizedState,n===null)if(a===null)if(e.stateNode===null){e:{a=e.type,n=e.memoizedProps,i=i.ownerDocument||i;t:switch(a){case"title":u=i.getElementsByTagName("title")[0],(!u||u[Rn]||u[wt]||u.namespaceURI==="http://www.w3.org/2000/svg"||u.hasAttribute("itemprop"))&&(u=i.createElement(a),i.head.insertBefore(u,i.querySelector("head > title"))),Mt(u,a,n),u[wt]=e,Et(u),a=u;break e;case"link":var p=qm("link","href",i).get(a+(n.href||""));if(p){for(var g=0;g<p.length;g++)if(u=p[g],u.getAttribute("href")===(n.href==null||n.href===""?null:n.href)&&u.getAttribute("rel")===(n.rel==null?null:n.rel)&&u.getAttribute("title")===(n.title==null?null:n.title)&&u.getAttribute("crossorigin")===(n.crossOrigin==null?null:n.crossOrigin)){p.splice(g,1);break t}}u=i.createElement(a),Mt(u,a,n),i.head.appendChild(u);break;case"meta":if(p=qm("meta","content",i).get(a+(n.content||""))){for(g=0;g<p.length;g++)if(u=p[g],u.getAttribute("content")===(n.content==null?null:""+n.content)&&u.getAttribute("name")===(n.name==null?null:n.name)&&u.getAttribute("property")===(n.property==null?null:n.property)&&u.getAttribute("http-equiv")===(n.httpEquiv==null?null:n.httpEquiv)&&u.getAttribute("charset")===(n.charSet==null?null:n.charSet)){p.splice(g,1);break t}}u=i.createElement(a),Mt(u,a,n),i.head.appendChild(u);break;default:throw Error(c(468,a))}u[wt]=e,Et(u),a=u}e.stateNode=a}else Hm(i,e.type,e.stateNode);else e.stateNode=Um(i,a,e.memoizedProps);else u!==a?(u===null?n.stateNode!==null&&(n=n.stateNode,n.parentNode.removeChild(n)):u.count--,a===null?Hm(i,e.type,e.stateNode):Um(i,a,e.memoizedProps)):a===null&&e.stateNode!==null&&jc(e,e.memoizedProps,n.memoizedProps)}break;case 27:tr(t,e),rr(e),a&512&&(Dt||n===null||Xr(n,n.return)),n!==null&&a&4&&jc(e,e.memoizedProps,n.memoizedProps);break;case 5:if(tr(t,e),rr(e),a&512&&(Dt||n===null||Xr(n,n.return)),e.flags&32){i=e.stateNode;try{Za(i,"")}catch(ie){Ke(e,e.return,ie)}}a&4&&e.stateNode!=null&&(i=e.memoizedProps,jc(e,i,n!==null?n.memoizedProps:i)),a&1024&&(Pc=!0);break;case 6:if(tr(t,e),rr(e),a&4){if(e.stateNode===null)throw Error(c(162));a=e.memoizedProps,n=e.stateNode;try{n.nodeValue=a}catch(ie){Ke(e,e.return,ie)}}break;case 3:if(bs=null,i=$r,$r=gs(t.containerInfo),tr(t,e),$r=i,rr(e),a&4&&n!==null&&n.memoizedState.isDehydrated)try{_l(t.containerInfo)}catch(ie){Ke(e,e.return,ie)}Pc&&(Pc=!1,Uh(e));break;case 4:a=$r,$r=gs(e.stateNode.containerInfo),tr(t,e),rr(e),$r=a;break;case 12:tr(t,e),rr(e);break;case 31:tr(t,e),rr(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,es(e,a)));break;case 13:tr(t,e),rr(e),e.child.flags&8192&&e.memoizedState!==null!=(n!==null&&n.memoizedState!==null)&&(rs=qt()),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,es(e,a)));break;case 22:i=e.memoizedState!==null;var E=n!==null&&n.memoizedState!==null,_=gn,I=Dt;if(gn=_||i,Dt=I||E,tr(t,e),Dt=I,gn=_,rr(e),a&8192)e:for(t=e.stateNode,t._visibility=i?t._visibility&-2:t._visibility|1,i&&(n===null||E||gn||Dt||Oa(e)),n=null,t=e;;){if(t.tag===5||t.tag===26){if(n===null){E=n=t;try{if(u=E.stateNode,i)p=u.style,typeof p.setProperty=="function"?p.setProperty("display","none","important"):p.display="none";else{g=E.stateNode;var H=E.memoizedProps.style,j=H!=null&&H.hasOwnProperty("display")?H.display:null;g.style.display=j==null||typeof j=="boolean"?"":(""+j).trim()}}catch(ie){Ke(E,E.return,ie)}}}else if(t.tag===6){if(n===null){E=t;try{E.stateNode.nodeValue=i?"":E.memoizedProps}catch(ie){Ke(E,E.return,ie)}}}else if(t.tag===18){if(n===null){E=t;try{var P=E.stateNode;i?jm(P,!0):jm(E.stateNode,!1)}catch(ie){Ke(E,E.return,ie)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;n===t&&(n=null),t=t.return}n===t&&(n=null),t.sibling.return=t.return,t=t.sibling}a&4&&(a=e.updateQueue,a!==null&&(n=a.retryQueue,n!==null&&(a.retryQueue=null,es(e,n))));break;case 19:tr(t,e),rr(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,es(e,a)));break;case 30:break;case 21:break;default:tr(t,e),rr(e)}}function rr(e){var t=e.flags;if(t&2){try{for(var n,a=e.return;a!==null;){if(jh(a)){n=a;break}a=a.return}if(n==null)throw Error(c(160));switch(n.tag){case 27:var i=n.stateNode,u=Oc(e);Zi(e,u,i);break;case 5:var p=n.stateNode;n.flags&32&&(Za(p,""),n.flags&=-33);var g=Oc(e);Zi(e,g,p);break;case 3:case 4:var E=n.stateNode.containerInfo,_=Oc(e);Tc(e,_,E);break;default:throw Error(c(161))}}catch(I){Ke(e,e.return,I)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Uh(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Uh(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function bn(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)Ph(e,t.alternate,t),t=t.sibling}function Oa(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:Qn(4,t,t.return),Oa(t);break;case 1:Xr(t,t.return);var n=t.stateNode;typeof n.componentWillUnmount=="function"&&_h(t,t.return,n),Oa(t);break;case 27:Vo(t.stateNode);case 26:case 5:Xr(t,t.return),Oa(t);break;case 22:t.memoizedState===null&&Oa(t);break;case 30:Oa(t);break;default:Oa(t)}e=e.sibling}}function yn(e,t,n){for(n=n&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var a=t.alternate,i=e,u=t,p=u.flags;switch(u.tag){case 0:case 11:case 15:yn(i,u,n),To(4,u);break;case 1:if(yn(i,u,n),a=u,i=a.stateNode,typeof i.componentDidMount=="function")try{i.componentDidMount()}catch(_){Ke(a,a.return,_)}if(a=u,i=a.updateQueue,i!==null){var g=a.stateNode;try{var E=i.shared.hiddenCallbacks;if(E!==null)for(i.shared.hiddenCallbacks=null,i=0;i<E.length;i++)yp(E[i],g)}catch(_){Ke(a,a.return,_)}}n&&p&64&&Nh(u),Po(u,u.return);break;case 27:Oh(u);case 26:case 5:yn(i,u,n),n&&a===null&&p&4&&Rh(u),Po(u,u.return);break;case 12:yn(i,u,n);break;case 31:yn(i,u,n),n&&p&4&&Ih(i,u);break;case 13:yn(i,u,n),n&&p&4&&Mh(i,u);break;case 22:u.memoizedState===null&&yn(i,u,n),Po(u,u.return);break;case 30:break;default:yn(i,u,n)}t=t.sibling}}function zc(e,t){var n=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==n&&(e!=null&&e.refCount++,n!=null&&xo(n))}function Lc(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&xo(e))}function Ur(e,t,n,a){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)qh(e,t,n,a),t=t.sibling}function qh(e,t,n,a){var i=t.flags;switch(t.tag){case 0:case 11:case 15:Ur(e,t,n,a),i&2048&&To(9,t);break;case 1:Ur(e,t,n,a);break;case 3:Ur(e,t,n,a),i&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&xo(e)));break;case 12:if(i&2048){Ur(e,t,n,a),e=t.stateNode;try{var u=t.memoizedProps,p=u.id,g=u.onPostCommit;typeof g=="function"&&g(p,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(E){Ke(t,t.return,E)}}else Ur(e,t,n,a);break;case 31:Ur(e,t,n,a);break;case 13:Ur(e,t,n,a);break;case 23:break;case 22:u=t.stateNode,p=t.alternate,t.memoizedState!==null?u._visibility&2?Ur(e,t,n,a):zo(e,t):u._visibility&2?Ur(e,t,n,a):(u._visibility|=2,kl(e,t,n,a,(t.subtreeFlags&10256)!==0||!1)),i&2048&&zc(p,t);break;case 24:Ur(e,t,n,a),i&2048&&Lc(t.alternate,t);break;default:Ur(e,t,n,a)}}function kl(e,t,n,a,i){for(i=i&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var u=e,p=t,g=n,E=a,_=p.flags;switch(p.tag){case 0:case 11:case 15:kl(u,p,g,E,i),To(8,p);break;case 23:break;case 22:var I=p.stateNode;p.memoizedState!==null?I._visibility&2?kl(u,p,g,E,i):zo(u,p):(I._visibility|=2,kl(u,p,g,E,i)),i&&_&2048&&zc(p.alternate,p);break;case 24:kl(u,p,g,E,i),i&&_&2048&&Lc(p.alternate,p);break;default:kl(u,p,g,E,i)}t=t.sibling}}function zo(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var n=e,a=t,i=a.flags;switch(a.tag){case 22:zo(n,a),i&2048&&zc(a.alternate,a);break;case 24:zo(n,a),i&2048&&Lc(a.alternate,a);break;default:zo(n,a)}t=t.sibling}}var Lo=8192;function wl(e,t,n){if(e.subtreeFlags&Lo)for(e=e.child;e!==null;)Hh(e,t,n),e=e.sibling}function Hh(e,t,n){switch(e.tag){case 26:wl(e,t,n),e.flags&Lo&&e.memoizedState!==null&&rk(n,$r,e.memoizedState,e.memoizedProps);break;case 5:wl(e,t,n);break;case 3:case 4:var a=$r;$r=gs(e.stateNode.containerInfo),wl(e,t,n),$r=a;break;case 22:e.memoizedState===null&&(a=e.alternate,a!==null&&a.memoizedState!==null?(a=Lo,Lo=16777216,wl(e,t,n),Lo=a):wl(e,t,n));break;default:wl(e,t,n)}}function Vh(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function Io(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Tt=a,Qh(a,e)}Vh(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)Wh(e),e=e.sibling}function Wh(e){switch(e.tag){case 0:case 11:case 15:Io(e),e.flags&2048&&Qn(9,e,e.return);break;case 3:Io(e);break;case 12:Io(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,ts(e)):Io(e);break;default:Io(e)}}function ts(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Tt=a,Qh(a,e)}Vh(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:Qn(8,t,t.return),ts(t);break;case 22:n=t.stateNode,n._visibility&2&&(n._visibility&=-3,ts(t));break;default:ts(t)}e=e.sibling}}function Qh(e,t){for(;Tt!==null;){var n=Tt;switch(n.tag){case 0:case 11:case 15:Qn(8,n,t);break;case 23:case 22:if(n.memoizedState!==null&&n.memoizedState.cachePool!==null){var a=n.memoizedState.cachePool.pool;a!=null&&a.refCount++}break;case 24:xo(n.memoizedState.cache)}if(a=n.child,a!==null)a.return=n,Tt=a;else e:for(n=e;Tt!==null;){a=Tt;var i=a.sibling,u=a.return;if(zh(a),a===n){Tt=null;break e}if(i!==null){i.return=u,Tt=i;break e}Tt=u}}}var yy={getCacheForType:function(e){var t=Lt(Ct),n=t.data.get(e);return n===void 0&&(n=e(),t.data.set(e,n)),n},cacheSignal:function(){return Lt(Ct).controller.signal}},ky=typeof WeakMap=="function"?WeakMap:Map,We=0,et=null,Oe=null,Pe=0,Qe=0,gr=null,Kn=!1,xl=!1,Ic=!1,kn=0,pt=0,Gn=0,Ta=0,Mc=0,vr=0,El=0,Mo=null,nr=null,$c=!1,rs=0,Kh=0,ns=1/0,as=null,Jn=null,Bt=0,Xn=null,Cl=null,wn=0,Uc=0,qc=null,Gh=null,$o=0,Hc=null;function br(){return(We&2)!==0&&Pe!==0?Pe&-Pe:q.T!==null?Jc():pi()}function Jh(){if(vr===0)if((Pe&536870912)===0||Le){var e=Fe;Fe<<=1,(Fe&3932160)===0&&(Fe=262144),vr=e}else vr=536870912;return e=hr.current,e!==null&&(e.flags|=32),vr}function ar(e,t,n){(e===et&&(Qe===2||Qe===9)||e.cancelPendingCommit!==null)&&(Sl(e,0),Yn(e,Pe,vr,!1)),ba(e,n),((We&2)===0||e!==et)&&(e===et&&((We&2)===0&&(Ta|=n),pt===4&&Yn(e,Pe,vr,!1)),Yr(e))}function Xh(e,t,n){if((We&6)!==0)throw Error(c(327));var a=!n&&(t&127)===0&&(t&e.expiredLanes)===0||cr(e,t),i=a?Ey(e,t):Wc(e,t,!0),u=a;do{if(i===0){xl&&!a&&Yn(e,t,0,!1);break}else{if(n=e.current.alternate,u&&!wy(n)){i=Wc(e,t,!1),u=!1;continue}if(i===2){if(u=t,e.errorRecoveryDisabledLanes&u)var p=0;else p=e.pendingLanes&-536870913,p=p!==0?p:p&536870912?536870912:0;if(p!==0){t=p;e:{var g=e;i=Mo;var E=g.current.memoizedState.isDehydrated;if(E&&(Sl(g,p).flags|=256),p=Wc(g,p,!1),p!==2){if(Ic&&!E){g.errorRecoveryDisabledLanes|=u,Ta|=u,i=4;break e}u=nr,nr=i,u!==null&&(nr===null?nr=u:nr.push.apply(nr,u))}i=p}if(u=!1,i!==2)continue}}if(i===1){Sl(e,0),Yn(e,t,0,!0);break}e:{switch(a=e,u=i,u){case 0:case 1:throw Error(c(345));case 4:if((t&4194048)!==t)break;case 6:Yn(a,t,vr,!Kn);break e;case 2:nr=null;break;case 3:case 5:break;default:throw Error(c(329))}if((t&62914560)===t&&(i=rs+300-qt(),10<i)){if(Yn(a,t,vr,!Kn),Wr(a,0,!0)!==0)break e;wn=t,a.timeoutHandle=Nm(Yh.bind(null,a,n,nr,as,$c,t,vr,Ta,El,Kn,u,"Throttled",-0,0),i);break e}Yh(a,n,nr,as,$c,t,vr,Ta,El,Kn,u,null,-0,0)}}break}while(!0);Yr(e)}function Yh(e,t,n,a,i,u,p,g,E,_,I,H,j,P){if(e.timeoutHandle=-1,H=t.subtreeFlags,H&8192||(H&16785408)===16785408){H={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:ln},Hh(t,u,H);var ie=(u&62914560)===u?rs-qt():(u&4194048)===u?Kh-qt():0;if(ie=nk(H,ie),ie!==null){wn=u,e.cancelPendingCommit=ie(om.bind(null,e,t,u,n,a,i,p,g,E,I,H,null,j,P)),Yn(e,u,p,!_);return}}om(e,t,u,n,a,i,p,g,E)}function wy(e){for(var t=e;;){var n=t.tag;if((n===0||n===11||n===15)&&t.flags&16384&&(n=t.updateQueue,n!==null&&(n=n.stores,n!==null)))for(var a=0;a<n.length;a++){var i=n[a],u=i.getSnapshot;i=i.value;try{if(!fr(u(),i))return!1}catch{return!1}}if(n=t.child,t.subtreeFlags&16384&&n!==null)n.return=t,t=n;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function Yn(e,t,n,a){t&=~Mc,t&=~Ta,e.suspendedLanes|=t,e.pingedLanes&=~t,a&&(e.warmLanes|=t),a=e.expirationTimes;for(var i=t;0<i;){var u=31-jt(i),p=1<<u;a[u]=-1,i&=~p}n!==0&&Tr(e,n,t)}function ls(){return(We&6)===0?(Uo(0),!1):!0}function Vc(){if(Oe!==null){if(Qe===0)var e=Oe.return;else e=Oe,cn=Fa=null,ic(e),ml=null,Co=0,e=Oe;for(;e!==null;)Bh(e.alternate,e),e=e.return;Oe=null}}function Sl(e,t){var n=e.timeoutHandle;n!==-1&&(e.timeoutHandle=-1,Iy(n)),n=e.cancelPendingCommit,n!==null&&(e.cancelPendingCommit=null,n()),wn=0,Vc(),et=e,Oe=n=sn(e.current,null),Pe=t,Qe=0,gr=null,Kn=!1,xl=cr(e,t),Ic=!1,El=vr=Mc=Ta=Gn=pt=0,nr=Mo=null,$c=!1,(t&8)!==0&&(t|=t&32);var a=e.entangledLanes;if(a!==0)for(e=e.entanglements,a&=t;0<a;){var i=31-jt(a),u=1<<i;t|=e[i],a&=~u}return kn=t,Fi(),n}function Zh(e,t){De=null,q.H=Ro,t===hl||t===Oi?(t=mp(),Qe=3):t===Gu?(t=mp(),Qe=4):Qe=t===Ec?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,gr=t,Oe===null&&(pt=1,Ki(e,Sr(t,e.current)))}function em(){var e=hr.current;return e===null?!0:(Pe&4194048)===Pe?Mr===null:(Pe&62914560)===Pe||(Pe&536870912)!==0?e===Mr:!1}function tm(){var e=q.H;return q.H=Ro,e===null?Ro:e}function rm(){var e=q.A;return q.A=yy,e}function os(){pt=4,Kn||(Pe&4194048)!==Pe&&hr.current!==null||(xl=!0),(Gn&134217727)===0&&(Ta&134217727)===0||et===null||Yn(et,Pe,vr,!1)}function Wc(e,t,n){var a=We;We|=2;var i=tm(),u=rm();(et!==e||Pe!==t)&&(as=null,Sl(e,t)),t=!1;var p=pt;e:do try{if(Qe!==0&&Oe!==null){var g=Oe,E=gr;switch(Qe){case 8:Vc(),p=6;break e;case 3:case 2:case 9:case 6:hr.current===null&&(t=!0);var _=Qe;if(Qe=0,gr=null,Fl(e,g,E,_),n&&xl){p=0;break e}break;default:_=Qe,Qe=0,gr=null,Fl(e,g,E,_)}}xy(),p=pt;break}catch(I){Zh(e,I)}while(!0);return t&&e.shellSuspendCounter++,cn=Fa=null,We=a,q.H=i,q.A=u,Oe===null&&(et=null,Pe=0,Fi()),p}function xy(){for(;Oe!==null;)nm(Oe)}function Ey(e,t){var n=We;We|=2;var a=tm(),i=rm();et!==e||Pe!==t?(as=null,ns=qt()+500,Sl(e,t)):xl=cr(e,t);e:do try{if(Qe!==0&&Oe!==null){t=Oe;var u=gr;t:switch(Qe){case 1:Qe=0,gr=null,Fl(e,t,u,1);break;case 2:case 9:if(pp(u)){Qe=0,gr=null,am(t);break}t=function(){Qe!==2&&Qe!==9||et!==e||(Qe=7),Yr(e)},u.then(t,t);break e;case 3:Qe=7;break e;case 4:Qe=5;break e;case 7:pp(u)?(Qe=0,gr=null,am(t)):(Qe=0,gr=null,Fl(e,t,u,7));break;case 5:var p=null;switch(Oe.tag){case 26:p=Oe.memoizedState;case 5:case 27:var g=Oe;if(p?Vm(p):g.stateNode.complete){Qe=0,gr=null;var E=g.sibling;if(E!==null)Oe=E;else{var _=g.return;_!==null?(Oe=_,is(_)):Oe=null}break t}}Qe=0,gr=null,Fl(e,t,u,5);break;case 6:Qe=0,gr=null,Fl(e,t,u,6);break;case 8:Vc(),pt=6;break e;default:throw Error(c(462))}}Cy();break}catch(I){Zh(e,I)}while(!0);return cn=Fa=null,q.H=a,q.A=i,We=n,Oe!==null?0:(et=null,Pe=0,Fi(),pt)}function Cy(){for(;Oe!==null&&!to();)nm(Oe)}function nm(e){var t=Dh(e.alternate,e,kn);e.memoizedProps=e.pendingProps,t===null?is(e):Oe=t}function am(e){var t=e,n=t.alternate;switch(t.tag){case 15:case 0:t=wh(n,t,t.pendingProps,t.type,void 0,Pe);break;case 11:t=wh(n,t,t.pendingProps,t.type.render,t.ref,Pe);break;case 5:ic(t);default:Bh(n,t),t=Oe=rp(t,kn),t=Dh(n,t,kn)}e.memoizedProps=e.pendingProps,t===null?is(e):Oe=t}function Fl(e,t,n,a){cn=Fa=null,ic(t),ml=null,Co=0;var i=t.return;try{if(fy(e,i,t,n,Pe)){pt=1,Ki(e,Sr(n,e.current)),Oe=null;return}}catch(u){if(i!==null)throw Oe=i,u;pt=1,Ki(e,Sr(n,e.current)),Oe=null;return}t.flags&32768?(Le||a===1?e=!0:xl||(Pe&536870912)!==0?e=!1:(Kn=e=!0,(a===2||a===9||a===3||a===6)&&(a=hr.current,a!==null&&a.tag===13&&(a.flags|=16384))),lm(t,e)):is(t)}function is(e){var t=e;do{if((t.flags&32768)!==0){lm(t,Kn);return}e=t.return;var n=my(t.alternate,t,kn);if(n!==null){Oe=n;return}if(t=t.sibling,t!==null){Oe=t;return}Oe=t=e}while(t!==null);pt===0&&(pt=5)}function lm(e,t){do{var n=gy(e.alternate,e);if(n!==null){n.flags&=32767,Oe=n;return}if(n=e.return,n!==null&&(n.flags|=32768,n.subtreeFlags=0,n.deletions=null),!t&&(e=e.sibling,e!==null)){Oe=e;return}Oe=e=n}while(e!==null);pt=6,Oe=null}function om(e,t,n,a,i,u,p,g,E){e.cancelPendingCommit=null;do ss();while(Bt!==0);if((We&6)!==0)throw Error(c(327));if(t!==null){if(t===e.current)throw Error(c(177));if(u=t.lanes|t.childLanes,u|=Ou,Xa(e,n,u,p,g,E),e===et&&(Oe=et=null,Pe=0),Cl=t,Xn=e,wn=n,Uc=u,qc=i,Gh=a,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,Ay(ga,function(){return dm(),null})):(e.callbackNode=null,e.callbackPriority=0),a=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||a){a=q.T,q.T=null,i=B.p,B.p=2,p=We,We|=4;try{vy(e,t,n)}finally{We=p,B.p=i,q.T=a}}Bt=1,im(),sm(),um()}}function im(){if(Bt===1){Bt=0;var e=Xn,t=Cl,n=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||n){n=q.T,q.T=null;var a=B.p;B.p=2;var i=We;We|=4;try{$h(t,e);var u=rd,p=Qf(e.containerInfo),g=u.focusedElem,E=u.selectionRange;if(p!==g&&g&&g.ownerDocument&&Wf(g.ownerDocument.documentElement,g)){if(E!==null&&Bu(g)){var _=E.start,I=E.end;if(I===void 0&&(I=_),"selectionStart"in g)g.selectionStart=_,g.selectionEnd=Math.min(I,g.value.length);else{var H=g.ownerDocument||document,j=H&&H.defaultView||window;if(j.getSelection){var P=j.getSelection(),ie=g.textContent.length,ye=Math.min(E.start,ie),Ze=E.end===void 0?ye:Math.min(E.end,ie);!P.extend&&ye>Ze&&(p=Ze,Ze=ye,ye=p);var D=Vf(g,ye),S=Vf(g,Ze);if(D&&S&&(P.rangeCount!==1||P.anchorNode!==D.node||P.anchorOffset!==D.offset||P.focusNode!==S.node||P.focusOffset!==S.offset)){var N=H.createRange();N.setStart(D.node,D.offset),P.removeAllRanges(),ye>Ze?(P.addRange(N),P.extend(S.node,S.offset)):(N.setEnd(S.node,S.offset),P.addRange(N))}}}}for(H=[],P=g;P=P.parentNode;)P.nodeType===1&&H.push({element:P,left:P.scrollLeft,top:P.scrollTop});for(typeof g.focus=="function"&&g.focus(),g=0;g<H.length;g++){var U=H[g];U.element.scrollLeft=U.left,U.element.scrollTop=U.top}}xs=!!td,rd=td=null}finally{We=i,B.p=a,q.T=n}}e.current=t,Bt=2}}function sm(){if(Bt===2){Bt=0;var e=Xn,t=Cl,n=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||n){n=q.T,q.T=null;var a=B.p;B.p=2;var i=We;We|=4;try{Ph(e,t.alternate,t)}finally{We=i,B.p=a,q.T=n}}Bt=3}}function um(){if(Bt===4||Bt===3){Bt=0,ma();var e=Xn,t=Cl,n=wn,a=Gh;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?Bt=5:(Bt=0,Cl=Xn=null,cm(e,e.pendingLanes));var i=e.pendingLanes;if(i===0&&(Jn=null),io(n),t=t.stateNode,Rt&&typeof Rt.onCommitFiberRoot=="function")try{Rt.onCommitFiberRoot(tn,t,void 0,(t.current.flags&128)===128)}catch{}if(a!==null){t=q.T,i=B.p,B.p=2,q.T=null;try{for(var u=e.onRecoverableError,p=0;p<a.length;p++){var g=a[p];u(g.value,{componentStack:g.stack})}}finally{q.T=t,B.p=i}}(wn&3)!==0&&ss(),Yr(e),i=e.pendingLanes,(n&261930)!==0&&(i&42)!==0?e===Hc?$o++:($o=0,Hc=e):$o=0,Uo(0)}}function cm(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,xo(t)))}function ss(){return im(),sm(),um(),dm()}function dm(){if(Bt!==5)return!1;var e=Xn,t=Uc;Uc=0;var n=io(wn),a=q.T,i=B.p;try{B.p=32>n?32:n,q.T=null,n=qc,qc=null;var u=Xn,p=wn;if(Bt=0,Cl=Xn=null,wn=0,(We&6)!==0)throw Error(c(331));var g=We;if(We|=4,Wh(u.current),qh(u,u.current,p,n),We=g,Uo(0,!1),Rt&&typeof Rt.onPostCommitFiberRoot=="function")try{Rt.onPostCommitFiberRoot(tn,u)}catch{}return!0}finally{B.p=i,q.T=a,cm(e,t)}}function fm(e,t,n){t=Sr(n,t),t=xc(e.stateNode,t,2),e=Hn(e,t,2),e!==null&&(ba(e,2),Yr(e))}function Ke(e,t,n){if(e.tag===3)fm(e,e,n);else for(;t!==null;){if(t.tag===3){fm(t,e,n);break}else if(t.tag===1){var a=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof a.componentDidCatch=="function"&&(Jn===null||!Jn.has(a))){e=Sr(n,e),n=ph(2),a=Hn(t,n,2),a!==null&&(hh(n,a,t,e),ba(a,2),Yr(a));break}}t=t.return}}function Qc(e,t,n){var a=e.pingCache;if(a===null){a=e.pingCache=new ky;var i=new Set;a.set(t,i)}else i=a.get(t),i===void 0&&(i=new Set,a.set(t,i));i.has(n)||(Ic=!0,i.add(n),e=Sy.bind(null,e,t,n),t.then(e,e))}function Sy(e,t,n){var a=e.pingCache;a!==null&&a.delete(t),e.pingedLanes|=e.suspendedLanes&n,e.warmLanes&=~n,et===e&&(Pe&n)===n&&(pt===4||pt===3&&(Pe&62914560)===Pe&&300>qt()-rs?(We&2)===0&&Sl(e,0):Mc|=n,El===Pe&&(El=0)),Yr(e)}function pm(e,t){t===0&&(t=kt()),e=Ea(e,t),e!==null&&(ba(e,t),Yr(e))}function Fy(e){var t=e.memoizedState,n=0;t!==null&&(n=t.retryLane),pm(e,n)}function Dy(e,t){var n=0;switch(e.tag){case 31:case 13:var a=e.stateNode,i=e.memoizedState;i!==null&&(n=i.retryLane);break;case 19:a=e.stateNode;break;case 22:a=e.stateNode._retryCache;break;default:throw Error(c(314))}a!==null&&a.delete(t),pm(e,n)}function Ay(e,t){return ut(e,t)}var us=null,Dl=null,Kc=!1,cs=!1,Gc=!1,Zn=0;function Yr(e){e!==Dl&&e.next===null&&(Dl===null?us=Dl=e:Dl=Dl.next=e),cs=!0,Kc||(Kc=!0,Ny())}function Uo(e,t){if(!Gc&&cs){Gc=!0;do for(var n=!1,a=us;a!==null;){if(e!==0){var i=a.pendingLanes;if(i===0)var u=0;else{var p=a.suspendedLanes,g=a.pingedLanes;u=(1<<31-jt(42|e)+1)-1,u&=i&~(p&~g),u=u&201326741?u&201326741|1:u?u|2:0}u!==0&&(n=!0,vm(a,u))}else u=Pe,u=Wr(a,a===et?u:0,a.cancelPendingCommit!==null||a.timeoutHandle!==-1),(u&3)===0||cr(a,u)||(n=!0,vm(a,u));a=a.next}while(n);Gc=!1}}function By(){hm()}function hm(){cs=Kc=!1;var e=0;Zn!==0&&Ly()&&(e=Zn);for(var t=qt(),n=null,a=us;a!==null;){var i=a.next,u=mm(a,t);u===0?(a.next=null,n===null?us=i:n.next=i,i===null&&(Dl=n)):(n=a,(e!==0||(u&3)!==0)&&(cs=!0)),a=i}Bt!==0&&Bt!==5||Uo(e),Zn!==0&&(Zn=0)}function mm(e,t){for(var n=e.suspendedLanes,a=e.pingedLanes,i=e.expirationTimes,u=e.pendingLanes&-62914561;0<u;){var p=31-jt(u),g=1<<p,E=i[p];E===-1?((g&n)===0||(g&a)!==0)&&(i[p]=Ja(g,t)):E<=t&&(e.expiredLanes|=g),u&=~g}if(t=et,n=Pe,n=Wr(e,e===t?n:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a=e.callbackNode,n===0||e===t&&(Qe===2||Qe===9)||e.cancelPendingCommit!==null)return a!==null&&a!==null&&Pt(a),e.callbackNode=null,e.callbackPriority=0;if((n&3)===0||cr(e,n)){if(t=n&-n,t===e.callbackPriority)return t;switch(a!==null&&Pt(a),io(n)){case 2:case 8:n=ro;break;case 32:n=ga;break;case 268435456:n=va;break;default:n=ga}return a=gm.bind(null,e),n=ut(n,a),e.callbackPriority=t,e.callbackNode=n,t}return a!==null&&a!==null&&Pt(a),e.callbackPriority=2,e.callbackNode=null,2}function gm(e,t){if(Bt!==0&&Bt!==5)return e.callbackNode=null,e.callbackPriority=0,null;var n=e.callbackNode;if(ss()&&e.callbackNode!==n)return null;var a=Pe;return a=Wr(e,e===et?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a===0?null:(Xh(e,a,t),mm(e,qt()),e.callbackNode!=null&&e.callbackNode===n?gm.bind(null,e):null)}function vm(e,t){if(ss())return null;Xh(e,t,!0)}function Ny(){My(function(){(We&6)!==0?ut(_n,By):hm()})}function Jc(){if(Zn===0){var e=fl;e===0&&(e=je,je<<=1,(je&261888)===0&&(je=256)),Zn=e}return Zn}function bm(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:vi(""+e)}function ym(e,t){var n=t.ownerDocument.createElement("input");return n.name=t.name,n.value=t.value,e.id&&n.setAttribute("form",e.id),t.parentNode.insertBefore(n,t),e=new FormData(e),n.parentNode.removeChild(n),e}function _y(e,t,n,a,i){if(t==="submit"&&n&&n.stateNode===i){var u=bm((i[xt]||null).action),p=a.submitter;p&&(t=(t=p[xt]||null)?bm(t.formAction):p.getAttribute("formAction"),t!==null&&(u=t,p=null));var g=new wi("action","action",null,a,i);e.push({event:g,listeners:[{instance:null,listener:function(){if(a.defaultPrevented){if(Zn!==0){var E=p?ym(i,p):new FormData(i);gc(n,{pending:!0,data:E,method:i.method,action:u},null,E)}}else typeof u=="function"&&(g.preventDefault(),E=p?ym(i,p):new FormData(i),gc(n,{pending:!0,data:E,method:i.method,action:u},u,E))},currentTarget:i}]})}}for(fs=0;fs<ju.length;fs++)ds=ju[fs],km=ds.toLowerCase(),wm=ds[0].toUpperCase()+ds.slice(1),Ir(km,"on"+wm);var ds,km,wm,fs;Ir(Jf,"onAnimationEnd"),Ir(Xf,"onAnimationIteration"),Ir(Yf,"onAnimationStart"),Ir("dblclick","onDoubleClick"),Ir("focusin","onFocus"),Ir("focusout","onBlur"),Ir(Gb,"onTransitionRun"),Ir(Jb,"onTransitionStart"),Ir(Xb,"onTransitionCancel"),Ir(Zf,"onTransitionEnd"),an("onMouseEnter",["mouseout","mouseover"]),an("onMouseLeave",["mouseout","mouseover"]),an("onPointerEnter",["pointerout","pointerover"]),an("onPointerLeave",["pointerout","pointerover"]),Kr("onChange","change click focusin focusout input keydown keyup selectionchange".split(" ")),Kr("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")),Kr("onBeforeInput",["compositionend","keypress","textInput","paste"]),Kr("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" ")),Kr("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" ")),Kr("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var qo="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),Ry=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(qo));function xm(e,t){t=(t&4)!==0;for(var n=0;n<e.length;n++){var a=e[n],i=a.event;a=a.listeners;e:{var u=void 0;if(t)for(var p=a.length-1;0<=p;p--){var g=a[p],E=g.instance,_=g.currentTarget;if(g=g.listener,E!==u&&i.isPropagationStopped())break e;u=g,i.currentTarget=_;try{u(i)}catch(I){Si(I)}i.currentTarget=null,u=E}else for(p=0;p<a.length;p++){if(g=a[p],E=g.instance,_=g.currentTarget,g=g.listener,E!==u&&i.isPropagationStopped())break e;u=g,i.currentTarget=_;try{u(i)}catch(I){Si(I)}i.currentTarget=null,u=E}}}}function Te(e,t){var n=t[Pr];n===void 0&&(n=t[Pr]=new Set);var a=e+"__bubble";n.has(a)||(Em(t,e,2,!1),n.add(a))}function Xc(e,t,n){var a=0;t&&(a|=4),Em(n,e,a,t)}var ps="_reactListening"+Math.random().toString(36).slice(2);function Yc(e){if(!e[ps]){e[ps]=!0,Tn.forEach(function(n){n!=="selectionchange"&&(Ry.has(n)||Xc(n,!1,e),Xc(n,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[ps]||(t[ps]=!0,Xc("selectionchange",!1,t))}}function Em(e,t,n,a){switch(Ym(t)){case 2:var i=ok;break;case 8:i=ik;break;default:i=pd}n=i.bind(null,t,n,e),i=void 0,!ku||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(i=!0),a?i!==void 0?e.addEventListener(t,n,{capture:!0,passive:i}):e.addEventListener(t,n,!0):i!==void 0?e.addEventListener(t,n,{passive:i}):e.addEventListener(t,n,!1)}function Zc(e,t,n,a,i){var u=a;if((t&1)===0&&(t&2)===0&&a!==null)e:for(;;){if(a===null)return;var p=a.tag;if(p===3||p===4){var g=a.stateNode.containerInfo;if(g===i)break;if(p===4)for(p=a.return;p!==null;){var E=p.tag;if((E===3||E===4)&&p.stateNode.containerInfo===i)return;p=p.return}for(;g!==null;){if(p=jn(g),p===null)return;if(E=p.tag,E===5||E===6||E===26||E===27){a=u=p;continue e}g=g.parentNode}}a=a.return}Df(function(){var _=u,I=bu(n),H=[];e:{var j=ep.get(e);if(j!==void 0){var P=wi,ie=e;switch(e){case"keypress":if(yi(n)===0)break e;case"keydown":case"keyup":P=Db;break;case"focusin":ie="focus",P=Cu;break;case"focusout":ie="blur",P=Cu;break;case"beforeblur":case"afterblur":P=Cu;break;case"click":if(n.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":P=Nf;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":P=mb;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":P=Nb;break;case Jf:case Xf:case Yf:P=bb;break;case Zf:P=Rb;break;case"scroll":case"scrollend":P=pb;break;case"wheel":P=Ob;break;case"copy":case"cut":case"paste":P=kb;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":P=Rf;break;case"toggle":case"beforetoggle":P=Pb}var ye=(t&4)!==0,Ze=!ye&&(e==="scroll"||e==="scrollend"),D=ye?j!==null?j+"Capture":null:j;ye=[];for(var S=_,N;S!==null;){var U=S;if(N=U.stateNode,U=U.tag,U!==5&&U!==26&&U!==27||N===null||D===null||(U=fo(S,D),U!=null&&ye.push(Ho(S,U,N))),Ze)break;S=S.return}0<ye.length&&(j=new P(j,ie,null,n,I),H.push({event:j,listeners:ye}))}}if((t&7)===0){e:{if(j=e==="mouseover"||e==="pointerover",P=e==="mouseout"||e==="pointerout",j&&n!==vu&&(ie=n.relatedTarget||n.fromElement)&&(jn(ie)||ie[Qr]))break e;if((P||j)&&(j=I.window===I?I:(j=I.ownerDocument)?j.defaultView||j.parentWindow:window,P?(ie=n.relatedTarget||n.toElement,P=_,ie=ie?jn(ie):null,ie!==null&&(Ze=f(ie),ye=ie.tag,ie!==Ze||ye!==5&&ye!==27&&ye!==6)&&(ie=null)):(P=null,ie=_),P!==ie)){if(ye=Nf,U="onMouseLeave",D="onMouseEnter",S="mouse",(e==="pointerout"||e==="pointerover")&&(ye=Rf,U="onPointerLeave",D="onPointerEnter",S="pointer"),Ze=P==null?j:On(P),N=ie==null?j:On(ie),j=new ye(U,S+"leave",P,n,I),j.target=Ze,j.relatedTarget=N,U=null,jn(I)===_&&(ye=new ye(D,S+"enter",ie,n,I),ye.target=N,ye.relatedTarget=Ze,U=ye),Ze=U,P&&ie)t:{for(ye=jy,D=P,S=ie,N=0,U=D;U;U=ye(U))N++;U=0;for(var me=S;me;me=ye(me))U++;for(;0<N-U;)D=ye(D),N--;for(;0<U-N;)S=ye(S),U--;for(;N--;){if(D===S||S!==null&&D===S.alternate){ye=D;break t}D=ye(D),S=ye(S)}ye=null}else ye=null;P!==null&&Cm(H,j,P,ye,!1),ie!==null&&Ze!==null&&Cm(H,Ze,ie,ye,!0)}}e:{if(j=_?On(_):window,P=j.nodeName&&j.nodeName.toLowerCase(),P==="select"||P==="input"&&j.type==="file")var Ue=Mf;else if(Lf(j))if($f)Ue=Wb;else{Ue=Hb;var ce=qb}else P=j.nodeName,!P||P.toLowerCase()!=="input"||j.type!=="checkbox"&&j.type!=="radio"?_&&gu(_.elementType)&&(Ue=Mf):Ue=Vb;if(Ue&&(Ue=Ue(e,_))){If(H,Ue,n,I);break e}ce&&ce(e,j,_),e==="focusout"&&_&&j.type==="number"&&_.memoizedProps.value!=null&&mu(j,"number",j.value)}switch(ce=_?On(_):window,e){case"focusin":(Lf(ce)||ce.contentEditable==="true")&&(al=ce,Nu=_,yo=null);break;case"focusout":yo=Nu=al=null;break;case"mousedown":_u=!0;break;case"contextmenu":case"mouseup":case"dragend":_u=!1,Kf(H,n,I);break;case"selectionchange":if(Kb)break;case"keydown":case"keyup":Kf(H,n,I)}var Be;if(Fu)e:{switch(e){case"compositionstart":var ze="onCompositionStart";break e;case"compositionend":ze="onCompositionEnd";break e;case"compositionupdate":ze="onCompositionUpdate";break e}ze=void 0}else nl?Pf(e,n)&&(ze="onCompositionEnd"):e==="keydown"&&n.keyCode===229&&(ze="onCompositionStart");ze&&(jf&&n.locale!=="ko"&&(nl||ze!=="onCompositionStart"?ze==="onCompositionEnd"&&nl&&(Be=Af()):(zn=I,wu="value"in zn?zn.value:zn.textContent,nl=!0)),ce=hs(_,ze),0<ce.length&&(ze=new _f(ze,e,null,n,I),H.push({event:ze,listeners:ce}),Be?ze.data=Be:(Be=zf(n),Be!==null&&(ze.data=Be)))),(Be=Lb?Ib(e,n):Mb(e,n))&&(ze=hs(_,"onBeforeInput"),0<ze.length&&(ce=new _f("onBeforeInput","beforeinput",null,n,I),H.push({event:ce,listeners:ze}),ce.data=Be)),_y(H,e,_,n,I)}xm(H,t)})}function Ho(e,t,n){return{instance:e,listener:t,currentTarget:n}}function hs(e,t){for(var n=t+"Capture",a=[];e!==null;){var i=e,u=i.stateNode;if(i=i.tag,i!==5&&i!==26&&i!==27||u===null||(i=fo(e,n),i!=null&&a.unshift(Ho(e,i,u)),i=fo(e,t),i!=null&&a.push(Ho(e,i,u))),e.tag===3)return a;e=e.return}return[]}function jy(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function Cm(e,t,n,a,i){for(var u=t._reactName,p=[];n!==null&&n!==a;){var g=n,E=g.alternate,_=g.stateNode;if(g=g.tag,E!==null&&E===a)break;g!==5&&g!==26&&g!==27||_===null||(E=_,i?(_=fo(n,u),_!=null&&p.unshift(Ho(n,_,E))):i||(_=fo(n,u),_!=null&&p.push(Ho(n,_,E)))),n=n.return}p.length!==0&&e.push({event:t,listeners:p})}var Oy=/\r\n?/g,Ty=/\u0000|\uFFFD/g;function Sm(e){return(typeof e=="string"?e:""+e).replace(Oy,`
`).replace(Ty,"")}function Fm(e,t){return t=Sm(t),Sm(e)===t}function Ye(e,t,n,a,i,u){switch(n){case"children":typeof a=="string"?t==="body"||t==="textarea"&&a===""||Za(e,a):(typeof a=="number"||typeof a=="bigint")&&t!=="body"&&Za(e,""+a);break;case"className":ke(e,"class",a);break;case"tabIndex":ke(e,"tabindex",a);break;case"dir":case"role":case"viewBox":case"width":case"height":ke(e,n,a);break;case"style":Sf(e,a,u);break;case"data":if(t!=="object"){ke(e,"data",a);break}case"src":case"href":if(a===""&&(t!=="a"||n!=="href")){e.removeAttribute(n);break}if(a==null||typeof a=="function"||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=vi(""+a),e.setAttribute(n,a);break;case"action":case"formAction":if(typeof a=="function"){e.setAttribute(n,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof u=="function"&&(n==="formAction"?(t!=="input"&&Ye(e,t,"name",i.name,i,null),Ye(e,t,"formEncType",i.formEncType,i,null),Ye(e,t,"formMethod",i.formMethod,i,null),Ye(e,t,"formTarget",i.formTarget,i,null)):(Ye(e,t,"encType",i.encType,i,null),Ye(e,t,"method",i.method,i,null),Ye(e,t,"target",i.target,i,null)));if(a==null||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=vi(""+a),e.setAttribute(n,a);break;case"onClick":a!=null&&(e.onclick=ln);break;case"onScroll":a!=null&&Te("scroll",e);break;case"onScrollEnd":a!=null&&Te("scrollend",e);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(c(61));if(n=a.__html,n!=null){if(i.children!=null)throw Error(c(60));e.innerHTML=n}}break;case"multiple":e.multiple=a&&typeof a!="function"&&typeof a!="symbol";break;case"muted":e.muted=a&&typeof a!="function"&&typeof a!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(a==null||typeof a=="function"||typeof a=="boolean"||typeof a=="symbol"){e.removeAttribute("xlink:href");break}n=vi(""+a),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",n);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""+a):e.removeAttribute(n);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":a&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""):e.removeAttribute(n);break;case"capture":case"download":a===!0?e.setAttribute(n,""):a!==!1&&a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,a):e.removeAttribute(n);break;case"cols":case"rows":case"size":case"span":a!=null&&typeof a!="function"&&typeof a!="symbol"&&!isNaN(a)&&1<=a?e.setAttribute(n,a):e.removeAttribute(n);break;case"rowSpan":case"start":a==null||typeof a=="function"||typeof a=="symbol"||isNaN(a)?e.removeAttribute(n):e.setAttribute(n,a);break;case"popover":Te("beforetoggle",e),Te("toggle",e),re(e,"popover",a);break;case"xlinkActuate":we(e,"http://www.w3.org/1999/xlink","xlink:actuate",a);break;case"xlinkArcrole":we(e,"http://www.w3.org/1999/xlink","xlink:arcrole",a);break;case"xlinkRole":we(e,"http://www.w3.org/1999/xlink","xlink:role",a);break;case"xlinkShow":we(e,"http://www.w3.org/1999/xlink","xlink:show",a);break;case"xlinkTitle":we(e,"http://www.w3.org/1999/xlink","xlink:title",a);break;case"xlinkType":we(e,"http://www.w3.org/1999/xlink","xlink:type",a);break;case"xmlBase":we(e,"http://www.w3.org/XML/1998/namespace","xml:base",a);break;case"xmlLang":we(e,"http://www.w3.org/XML/1998/namespace","xml:lang",a);break;case"xmlSpace":we(e,"http://www.w3.org/XML/1998/namespace","xml:space",a);break;case"is":re(e,"is",a);break;case"innerText":case"textContent":break;default:(!(2<n.length)||n[0]!=="o"&&n[0]!=="O"||n[1]!=="n"&&n[1]!=="N")&&(n=db.get(n)||n,re(e,n,a))}}function ed(e,t,n,a,i,u){switch(n){case"style":Sf(e,a,u);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(c(61));if(n=a.__html,n!=null){if(i.children!=null)throw Error(c(60));e.innerHTML=n}}break;case"children":typeof a=="string"?Za(e,a):(typeof a=="number"||typeof a=="bigint")&&Za(e,""+a);break;case"onScroll":a!=null&&Te("scroll",e);break;case"onScrollEnd":a!=null&&Te("scrollend",e);break;case"onClick":a!=null&&(e.onclick=ln);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!Pn.hasOwnProperty(n))e:{if(n[0]==="o"&&n[1]==="n"&&(i=n.endsWith("Capture"),t=n.slice(2,i?n.length-7:void 0),u=e[xt]||null,u=u!=null?u[n]:null,typeof u=="function"&&e.removeEventListener(t,u,i),typeof a=="function")){typeof u!="function"&&u!==null&&(n in e?e[n]=null:e.hasAttribute(n)&&e.removeAttribute(n)),e.addEventListener(t,a,i);break e}n in e?e[n]=a:a===!0?e.setAttribute(n,""):re(e,n,a)}}}function Mt(e,t,n){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":Te("error",e),Te("load",e);var a=!1,i=!1,u;for(u in n)if(n.hasOwnProperty(u)){var p=n[u];if(p!=null)switch(u){case"src":a=!0;break;case"srcSet":i=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(c(137,t));default:Ye(e,t,u,p,n,null)}}i&&Ye(e,t,"srcSet",n.srcSet,n,null),a&&Ye(e,t,"src",n.src,n,null);return;case"input":Te("invalid",e);var g=u=p=i=null,E=null,_=null;for(a in n)if(n.hasOwnProperty(a)){var I=n[a];if(I!=null)switch(a){case"name":i=I;break;case"type":p=I;break;case"checked":E=I;break;case"defaultChecked":_=I;break;case"value":u=I;break;case"defaultValue":g=I;break;case"children":case"dangerouslySetInnerHTML":if(I!=null)throw Error(c(137,t));break;default:Ye(e,t,a,I,n,null)}}wf(e,u,g,E,_,p,i,!1);return;case"select":Te("invalid",e),a=p=u=null;for(i in n)if(n.hasOwnProperty(i)&&(g=n[i],g!=null))switch(i){case"value":u=g;break;case"defaultValue":p=g;break;case"multiple":a=g;default:Ye(e,t,i,g,n,null)}t=u,n=p,e.multiple=!!a,t!=null?Ya(e,!!a,t,!1):n!=null&&Ya(e,!!a,n,!0);return;case"textarea":Te("invalid",e),u=i=a=null;for(p in n)if(n.hasOwnProperty(p)&&(g=n[p],g!=null))switch(p){case"value":a=g;break;case"defaultValue":i=g;break;case"children":u=g;break;case"dangerouslySetInnerHTML":if(g!=null)throw Error(c(91));break;default:Ye(e,t,p,g,n,null)}Ef(e,a,i,u);return;case"option":for(E in n)if(n.hasOwnProperty(E)&&(a=n[E],a!=null))switch(E){case"selected":e.selected=a&&typeof a!="function"&&typeof a!="symbol";break;default:Ye(e,t,E,a,n,null)}return;case"dialog":Te("beforetoggle",e),Te("toggle",e),Te("cancel",e),Te("close",e);break;case"iframe":case"object":Te("load",e);break;case"video":case"audio":for(a=0;a<qo.length;a++)Te(qo[a],e);break;case"image":Te("error",e),Te("load",e);break;case"details":Te("toggle",e);break;case"embed":case"source":case"link":Te("error",e),Te("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(_ in n)if(n.hasOwnProperty(_)&&(a=n[_],a!=null))switch(_){case"children":case"dangerouslySetInnerHTML":throw Error(c(137,t));default:Ye(e,t,_,a,n,null)}return;default:if(gu(t)){for(I in n)n.hasOwnProperty(I)&&(a=n[I],a!==void 0&&ed(e,t,I,a,n,void 0));return}}for(g in n)n.hasOwnProperty(g)&&(a=n[g],a!=null&&Ye(e,t,g,a,n,null))}function Py(e,t,n,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var i=null,u=null,p=null,g=null,E=null,_=null,I=null;for(P in n){var H=n[P];if(n.hasOwnProperty(P)&&H!=null)switch(P){case"checked":break;case"value":break;case"defaultValue":E=H;default:a.hasOwnProperty(P)||Ye(e,t,P,null,a,H)}}for(var j in a){var P=a[j];if(H=n[j],a.hasOwnProperty(j)&&(P!=null||H!=null))switch(j){case"type":u=P;break;case"name":i=P;break;case"checked":_=P;break;case"defaultChecked":I=P;break;case"value":p=P;break;case"defaultValue":g=P;break;case"children":case"dangerouslySetInnerHTML":if(P!=null)throw Error(c(137,t));break;default:P!==H&&Ye(e,t,j,P,a,H)}}hu(e,p,g,E,_,I,u,i);return;case"select":P=p=g=j=null;for(u in n)if(E=n[u],n.hasOwnProperty(u)&&E!=null)switch(u){case"value":break;case"multiple":P=E;default:a.hasOwnProperty(u)||Ye(e,t,u,null,a,E)}for(i in a)if(u=a[i],E=n[i],a.hasOwnProperty(i)&&(u!=null||E!=null))switch(i){case"value":j=u;break;case"defaultValue":g=u;break;case"multiple":p=u;default:u!==E&&Ye(e,t,i,u,a,E)}t=g,n=p,a=P,j!=null?Ya(e,!!n,j,!1):!!a!=!!n&&(t!=null?Ya(e,!!n,t,!0):Ya(e,!!n,n?[]:"",!1));return;case"textarea":P=j=null;for(g in n)if(i=n[g],n.hasOwnProperty(g)&&i!=null&&!a.hasOwnProperty(g))switch(g){case"value":break;case"children":break;default:Ye(e,t,g,null,a,i)}for(p in a)if(i=a[p],u=n[p],a.hasOwnProperty(p)&&(i!=null||u!=null))switch(p){case"value":j=i;break;case"defaultValue":P=i;break;case"children":break;case"dangerouslySetInnerHTML":if(i!=null)throw Error(c(91));break;default:i!==u&&Ye(e,t,p,i,a,u)}xf(e,j,P);return;case"option":for(var ie in n)if(j=n[ie],n.hasOwnProperty(ie)&&j!=null&&!a.hasOwnProperty(ie))switch(ie){case"selected":e.selected=!1;break;default:Ye(e,t,ie,null,a,j)}for(E in a)if(j=a[E],P=n[E],a.hasOwnProperty(E)&&j!==P&&(j!=null||P!=null))switch(E){case"selected":e.selected=j&&typeof j!="function"&&typeof j!="symbol";break;default:Ye(e,t,E,j,a,P)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var ye in n)j=n[ye],n.hasOwnProperty(ye)&&j!=null&&!a.hasOwnProperty(ye)&&Ye(e,t,ye,null,a,j);for(_ in a)if(j=a[_],P=n[_],a.hasOwnProperty(_)&&j!==P&&(j!=null||P!=null))switch(_){case"children":case"dangerouslySetInnerHTML":if(j!=null)throw Error(c(137,t));break;default:Ye(e,t,_,j,a,P)}return;default:if(gu(t)){for(var Ze in n)j=n[Ze],n.hasOwnProperty(Ze)&&j!==void 0&&!a.hasOwnProperty(Ze)&&ed(e,t,Ze,void 0,a,j);for(I in a)j=a[I],P=n[I],!a.hasOwnProperty(I)||j===P||j===void 0&&P===void 0||ed(e,t,I,j,a,P);return}}for(var D in n)j=n[D],n.hasOwnProperty(D)&&j!=null&&!a.hasOwnProperty(D)&&Ye(e,t,D,null,a,j);for(H in a)j=a[H],P=n[H],!a.hasOwnProperty(H)||j===P||j==null&&P==null||Ye(e,t,H,j,a,P)}function Dm(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function zy(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,n=performance.getEntriesByType("resource"),a=0;a<n.length;a++){var i=n[a],u=i.transferSize,p=i.initiatorType,g=i.duration;if(u&&g&&Dm(p)){for(p=0,g=i.responseEnd,a+=1;a<n.length;a++){var E=n[a],_=E.startTime;if(_>g)break;var I=E.transferSize,H=E.initiatorType;I&&Dm(H)&&(E=E.responseEnd,p+=I*(E<g?1:(g-_)/(E-_)))}if(--a,t+=8*(u+p)/(i.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var td=null,rd=null;function ms(e){return e.nodeType===9?e:e.ownerDocument}function Am(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Bm(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function nd(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var ad=null;function Ly(){var e=window.event;return e&&e.type==="popstate"?e===ad?!1:(ad=e,!0):(ad=null,!1)}var Nm=typeof setTimeout=="function"?setTimeout:void 0,Iy=typeof clearTimeout=="function"?clearTimeout:void 0,_m=typeof Promise=="function"?Promise:void 0,My=typeof queueMicrotask=="function"?queueMicrotask:typeof _m<"u"?function(e){return _m.resolve(null).then(e).catch($y)}:Nm;function $y(e){setTimeout(function(){throw e})}function ea(e){return e==="head"}function Rm(e,t){var n=t,a=0;do{var i=n.nextSibling;if(e.removeChild(n),i&&i.nodeType===8)if(n=i.data,n==="/$"||n==="/&"){if(a===0){e.removeChild(i),_l(t);return}a--}else if(n==="$"||n==="$?"||n==="$~"||n==="$!"||n==="&")a++;else if(n==="html")Vo(e.ownerDocument.documentElement);else if(n==="head"){n=e.ownerDocument.head,Vo(n);for(var u=n.firstChild;u;){var p=u.nextSibling,g=u.nodeName;u[Rn]||g==="SCRIPT"||g==="STYLE"||g==="LINK"&&u.rel.toLowerCase()==="stylesheet"||n.removeChild(u),u=p}}else n==="body"&&Vo(e.ownerDocument.body);n=i}while(n);_l(t)}function jm(e,t){var n=e;e=0;do{var a=n.nextSibling;if(n.nodeType===1?t?(n._stashedDisplay=n.style.display,n.style.display="none"):(n.style.display=n._stashedDisplay||"",n.getAttribute("style")===""&&n.removeAttribute("style")):n.nodeType===3&&(t?(n._stashedText=n.nodeValue,n.nodeValue=""):n.nodeValue=n._stashedText||""),a&&a.nodeType===8)if(n=a.data,n==="/$"){if(e===0)break;e--}else n!=="$"&&n!=="$?"&&n!=="$~"&&n!=="$!"||e++;n=a}while(n)}function ld(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var n=t;switch(t=t.nextSibling,n.nodeName){case"HTML":case"HEAD":case"BODY":ld(n),uo(n);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(n.rel.toLowerCase()==="stylesheet")continue}e.removeChild(n)}}function Uy(e,t,n,a){for(;e.nodeType===1;){var i=n;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!a&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(a){if(!e[Rn])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(u=e.getAttribute("rel"),u==="stylesheet"&&e.hasAttribute("data-precedence")||u!==i.rel||e.getAttribute("href")!==(i.href==null||i.href===""?null:i.href)||e.getAttribute("crossorigin")!==(i.crossOrigin==null?null:i.crossOrigin)||e.getAttribute("title")!==(i.title==null?null:i.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(u=e.getAttribute("src"),(u!==(i.src==null?null:i.src)||e.getAttribute("type")!==(i.type==null?null:i.type)||e.getAttribute("crossorigin")!==(i.crossOrigin==null?null:i.crossOrigin))&&u&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var u=i.name==null?null:""+i.name;if(i.type==="hidden"&&e.getAttribute("name")===u)return e}else return e;if(e=Br(e.nextSibling),e===null)break}return null}function qy(e,t,n){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!n||(e=Br(e.nextSibling),e===null))return null;return e}function Om(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Br(e.nextSibling),e===null))return null;return e}function od(e){return e.data==="$?"||e.data==="$~"}function id(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function Hy(e,t){var n=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||n.readyState!=="loading")t();else{var a=function(){t(),n.removeEventListener("DOMContentLoaded",a)};n.addEventListener("DOMContentLoaded",a),e._reactRetry=a}}function Br(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var sd=null;function Tm(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="/$"||n==="/&"){if(t===0)return Br(e.nextSibling);t--}else n!=="$"&&n!=="$!"&&n!=="$?"&&n!=="$~"&&n!=="&"||t++}e=e.nextSibling}return null}function Pm(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="$"||n==="$!"||n==="$?"||n==="$~"||n==="&"){if(t===0)return e;t--}else n!=="/$"&&n!=="/&"||t++}e=e.previousSibling}return null}function zm(e,t,n){switch(t=ms(n),e){case"html":if(e=t.documentElement,!e)throw Error(c(452));return e;case"head":if(e=t.head,!e)throw Error(c(453));return e;case"body":if(e=t.body,!e)throw Error(c(454));return e;default:throw Error(c(451))}}function Vo(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);uo(e)}var Nr=new Map,Lm=new Set;function gs(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var xn=B.d;B.d={f:Vy,r:Wy,D:Qy,C:Ky,L:Gy,m:Jy,X:Yy,S:Xy,M:Zy};function Vy(){var e=xn.f(),t=ls();return e||t}function Wy(e){var t=ht(e);t!==null&&t.tag===5&&t.type==="form"?Zp(t):xn.r(e)}var Al=typeof document>"u"?null:document;function Im(e,t,n){var a=Al;if(a&&typeof t=="string"&&t){var i=Lr(t);i='link[rel="'+e+'"][href="'+i+'"]',typeof n=="string"&&(i+='[crossorigin="'+n+'"]'),Lm.has(i)||(Lm.add(i),e={rel:e,crossOrigin:n,href:t},a.querySelector(i)===null&&(t=a.createElement("link"),Mt(t,"link",e),Et(t),a.head.appendChild(t)))}}function Qy(e){xn.D(e),Im("dns-prefetch",e,null)}function Ky(e,t){xn.C(e,t),Im("preconnect",e,t)}function Gy(e,t,n){xn.L(e,t,n);var a=Al;if(a&&e&&t){var i='link[rel="preload"][as="'+Lr(t)+'"]';t==="image"&&n&&n.imageSrcSet?(i+='[imagesrcset="'+Lr(n.imageSrcSet)+'"]',typeof n.imageSizes=="string"&&(i+='[imagesizes="'+Lr(n.imageSizes)+'"]')):i+='[href="'+Lr(e)+'"]';var u=i;switch(t){case"style":u=Bl(e);break;case"script":u=Nl(e)}Nr.has(u)||(e=k({rel:"preload",href:t==="image"&&n&&n.imageSrcSet?void 0:e,as:t},n),Nr.set(u,e),a.querySelector(i)!==null||t==="style"&&a.querySelector(Wo(u))||t==="script"&&a.querySelector(Qo(u))||(t=a.createElement("link"),Mt(t,"link",e),Et(t),a.head.appendChild(t)))}}function Jy(e,t){xn.m(e,t);var n=Al;if(n&&e){var a=t&&typeof t.as=="string"?t.as:"script",i='link[rel="modulepreload"][as="'+Lr(a)+'"][href="'+Lr(e)+'"]',u=i;switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":u=Nl(e)}if(!Nr.has(u)&&(e=k({rel:"modulepreload",href:e},t),Nr.set(u,e),n.querySelector(i)===null)){switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(n.querySelector(Qo(u)))return}a=n.createElement("link"),Mt(a,"link",e),Et(a),n.head.appendChild(a)}}}function Xy(e,t,n){xn.S(e,t,n);var a=Al;if(a&&e){var i=nn(a).hoistableStyles,u=Bl(e);t=t||"default";var p=i.get(u);if(!p){var g={loading:0,preload:null};if(p=a.querySelector(Wo(u)))g.loading=5;else{e=k({rel:"stylesheet",href:e,"data-precedence":t},n),(n=Nr.get(u))&&ud(e,n);var E=p=a.createElement("link");Et(E),Mt(E,"link",e),E._p=new Promise(function(_,I){E.onload=_,E.onerror=I}),E.addEventListener("load",function(){g.loading|=1}),E.addEventListener("error",function(){g.loading|=2}),g.loading|=4,vs(p,t,a)}p={type:"stylesheet",instance:p,count:1,state:g},i.set(u,p)}}}function Yy(e,t){xn.X(e,t);var n=Al;if(n&&e){var a=nn(n).hoistableScripts,i=Nl(e),u=a.get(i);u||(u=n.querySelector(Qo(i)),u||(e=k({src:e,async:!0},t),(t=Nr.get(i))&&cd(e,t),u=n.createElement("script"),Et(u),Mt(u,"link",e),n.head.appendChild(u)),u={type:"script",instance:u,count:1,state:null},a.set(i,u))}}function Zy(e,t){xn.M(e,t);var n=Al;if(n&&e){var a=nn(n).hoistableScripts,i=Nl(e),u=a.get(i);u||(u=n.querySelector(Qo(i)),u||(e=k({src:e,async:!0,type:"module"},t),(t=Nr.get(i))&&cd(e,t),u=n.createElement("script"),Et(u),Mt(u,"link",e),n.head.appendChild(u)),u={type:"script",instance:u,count:1,state:null},a.set(i,u))}}function Mm(e,t,n,a){var i=(i=Y.current)?gs(i):null;if(!i)throw Error(c(446));switch(e){case"meta":case"title":return null;case"style":return typeof n.precedence=="string"&&typeof n.href=="string"?(t=Bl(n.href),n=nn(i).hoistableStyles,a=n.get(t),a||(a={type:"style",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};case"link":if(n.rel==="stylesheet"&&typeof n.href=="string"&&typeof n.precedence=="string"){e=Bl(n.href);var u=nn(i).hoistableStyles,p=u.get(e);if(p||(i=i.ownerDocument||i,p={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},u.set(e,p),(u=i.querySelector(Wo(e)))&&!u._p&&(p.instance=u,p.state.loading=5),Nr.has(e)||(n={rel:"preload",as:"style",href:n.href,crossOrigin:n.crossOrigin,integrity:n.integrity,media:n.media,hrefLang:n.hrefLang,referrerPolicy:n.referrerPolicy},Nr.set(e,n),u||ek(i,e,n,p.state))),t&&a===null)throw Error(c(528,""));return p}if(t&&a!==null)throw Error(c(529,""));return null;case"script":return t=n.async,n=n.src,typeof n=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=Nl(n),n=nn(i).hoistableScripts,a=n.get(t),a||(a={type:"script",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};default:throw Error(c(444,e))}}function Bl(e){return'href="'+Lr(e)+'"'}function Wo(e){return'link[rel="stylesheet"]['+e+"]"}function $m(e){return k({},e,{"data-precedence":e.precedence,precedence:null})}function ek(e,t,n,a){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?a.loading=1:(t=e.createElement("link"),a.preload=t,t.addEventListener("load",function(){return a.loading|=1}),t.addEventListener("error",function(){return a.loading|=2}),Mt(t,"link",n),Et(t),e.head.appendChild(t))}function Nl(e){return'[src="'+Lr(e)+'"]'}function Qo(e){return"script[async]"+e}function Um(e,t,n){if(t.count++,t.instance===null)switch(t.type){case"style":var a=e.querySelector('style[data-href~="'+Lr(n.href)+'"]');if(a)return t.instance=a,Et(a),a;var i=k({},n,{"data-href":n.href,"data-precedence":n.precedence,href:null,precedence:null});return a=(e.ownerDocument||e).createElement("style"),Et(a),Mt(a,"style",i),vs(a,n.precedence,e),t.instance=a;case"stylesheet":i=Bl(n.href);var u=e.querySelector(Wo(i));if(u)return t.state.loading|=4,t.instance=u,Et(u),u;a=$m(n),(i=Nr.get(i))&&ud(a,i),u=(e.ownerDocument||e).createElement("link"),Et(u);var p=u;return p._p=new Promise(function(g,E){p.onload=g,p.onerror=E}),Mt(u,"link",a),t.state.loading|=4,vs(u,n.precedence,e),t.instance=u;case"script":return u=Nl(n.src),(i=e.querySelector(Qo(u)))?(t.instance=i,Et(i),i):(a=n,(i=Nr.get(u))&&(a=k({},n),cd(a,i)),e=e.ownerDocument||e,i=e.createElement("script"),Et(i),Mt(i,"link",a),e.head.appendChild(i),t.instance=i);case"void":return null;default:throw Error(c(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(a=t.instance,t.state.loading|=4,vs(a,n.precedence,e));return t.instance}function vs(e,t,n){for(var a=n.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),i=a.length?a[a.length-1]:null,u=i,p=0;p<a.length;p++){var g=a[p];if(g.dataset.precedence===t)u=g;else if(u!==i)break}u?u.parentNode.insertBefore(e,u.nextSibling):(t=n.nodeType===9?n.head:n,t.insertBefore(e,t.firstChild))}function ud(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function cd(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var bs=null;function qm(e,t,n){if(bs===null){var a=new Map,i=bs=new Map;i.set(n,a)}else i=bs,a=i.get(n),a||(a=new Map,i.set(n,a));if(a.has(e))return a;for(a.set(e,null),n=n.getElementsByTagName(e),i=0;i<n.length;i++){var u=n[i];if(!(u[Rn]||u[wt]||e==="link"&&u.getAttribute("rel")==="stylesheet")&&u.namespaceURI!=="http://www.w3.org/2000/svg"){var p=u.getAttribute(t)||"";p=e+p;var g=a.get(p);g?g.push(u):a.set(p,[u])}}return a}function Hm(e,t,n){e=e.ownerDocument||e,e.head.insertBefore(n,t==="title"?e.querySelector("head > title"):null)}function tk(e,t,n){if(n===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function Vm(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function rk(e,t,n,a){if(n.type==="stylesheet"&&(typeof a.media!="string"||matchMedia(a.media).matches!==!1)&&(n.state.loading&4)===0){if(n.instance===null){var i=Bl(a.href),u=t.querySelector(Wo(i));if(u){t=u._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=ys.bind(e),t.then(e,e)),n.state.loading|=4,n.instance=u,Et(u);return}u=t.ownerDocument||t,a=$m(a),(i=Nr.get(i))&&ud(a,i),u=u.createElement("link"),Et(u);var p=u;p._p=new Promise(function(g,E){p.onload=g,p.onerror=E}),Mt(u,"link",a),n.instance=u}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(n,t),(t=n.state.preload)&&(n.state.loading&3)===0&&(e.count++,n=ys.bind(e),t.addEventListener("load",n),t.addEventListener("error",n))}}var dd=0;function nk(e,t){return e.stylesheets&&e.count===0&&ws(e,e.stylesheets),0<e.count||0<e.imgCount?function(n){var a=setTimeout(function(){if(e.stylesheets&&ws(e,e.stylesheets),e.unsuspend){var u=e.unsuspend;e.unsuspend=null,u()}},6e4+t);0<e.imgBytes&&dd===0&&(dd=62500*zy());var i=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&ws(e,e.stylesheets),e.unsuspend)){var u=e.unsuspend;e.unsuspend=null,u()}},(e.imgBytes>dd?50:800)+t);return e.unsuspend=n,function(){e.unsuspend=null,clearTimeout(a),clearTimeout(i)}}:null}function ys(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)ws(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var ks=null;function ws(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,ks=new Map,t.forEach(ak,e),ks=null,ys.call(e))}function ak(e,t){if(!(t.state.loading&4)){var n=ks.get(e);if(n)var a=n.get(null);else{n=new Map,ks.set(e,n);for(var i=e.querySelectorAll("link[data-precedence],style[data-precedence]"),u=0;u<i.length;u++){var p=i[u];(p.nodeName==="LINK"||p.getAttribute("media")!=="not all")&&(n.set(p.dataset.precedence,p),a=p)}a&&n.set(null,a)}i=t.instance,p=i.getAttribute("data-precedence"),u=n.get(p)||a,u===a&&n.set(null,i),n.set(p,i),this.count++,a=ys.bind(this),i.addEventListener("load",a),i.addEventListener("error",a),u?u.parentNode.insertBefore(i,u.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(i,e.firstChild)),t.state.loading|=4}}var Ko={$$typeof:W,Provider:null,Consumer:null,_currentValue:fe,_currentValue2:fe,_threadCount:0};function lk(e,t,n,a,i,u,p,g,E){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=Er(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=Er(0),this.hiddenUpdates=Er(null),this.identifierPrefix=a,this.onUncaughtError=i,this.onCaughtError=u,this.onRecoverableError=p,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=E,this.incompleteTransitions=new Map}function Wm(e,t,n,a,i,u,p,g,E,_,I,H){return e=new lk(e,t,n,p,E,_,I,H,g),t=1,u===!0&&(t|=24),u=pr(3,null,null,t),e.current=u,u.stateNode=e,t=Wu(),t.refCount++,e.pooledCache=t,t.refCount++,u.memoizedState={element:a,isDehydrated:n,cache:t},Ju(u),e}function Qm(e){return e?(e=il,e):il}function Km(e,t,n,a,i,u){i=Qm(i),a.context===null?a.context=i:a.pendingContext=i,a=qn(t),a.payload={element:n},u=u===void 0?null:u,u!==null&&(a.callback=u),n=Hn(e,a,t),n!==null&&(ar(n,e,t),Fo(n,e,t))}function Gm(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var n=e.retryLane;e.retryLane=n!==0&&n<t?n:t}}function fd(e,t){Gm(e,t),(e=e.alternate)&&Gm(e,t)}function Jm(e){if(e.tag===13||e.tag===31){var t=Ea(e,67108864);t!==null&&ar(t,e,67108864),fd(e,67108864)}}function Xm(e){if(e.tag===13||e.tag===31){var t=br();t=oo(t);var n=Ea(e,t);n!==null&&ar(n,e,t),fd(e,t)}}var xs=!0;function ok(e,t,n,a){var i=q.T;q.T=null;var u=B.p;try{B.p=2,pd(e,t,n,a)}finally{B.p=u,q.T=i}}function ik(e,t,n,a){var i=q.T;q.T=null;var u=B.p;try{B.p=8,pd(e,t,n,a)}finally{B.p=u,q.T=i}}function pd(e,t,n,a){if(xs){var i=hd(a);if(i===null)Zc(e,t,a,Es,n),Zm(e,a);else if(uk(i,e,t,n,a))a.stopPropagation();else if(Zm(e,a),t&4&&-1<sk.indexOf(e)){for(;i!==null;){var u=ht(i);if(u!==null)switch(u.tag){case 3:if(u=u.stateNode,u.current.memoizedState.isDehydrated){var p=Vr(u.pendingLanes);if(p!==0){var g=u;for(g.pendingLanes|=2,g.entangledLanes|=2;p;){var E=1<<31-jt(p);g.entanglements[1]|=E,p&=~E}Yr(u),(We&6)===0&&(ns=qt()+500,Uo(0))}}break;case 31:case 13:g=Ea(u,2),g!==null&&ar(g,u,2),ls(),fd(u,2)}if(u=hd(a),u===null&&Zc(e,t,a,Es,n),u===i)break;i=u}i!==null&&a.stopPropagation()}else Zc(e,t,a,null,n)}}function hd(e){return e=bu(e),md(e)}var Es=null;function md(e){if(Es=null,e=jn(e),e!==null){var t=f(e);if(t===null)e=null;else{var n=t.tag;if(n===13){if(e=h(t),e!==null)return e;e=null}else if(n===31){if(e=v(t),e!==null)return e;e=null}else if(n===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Es=e,null}function Ym(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(Qa()){case _n:return 2;case ro:return 8;case ga:case du:return 32;case va:return 268435456;default:return 32}default:return 32}}var gd=!1,ta=null,ra=null,na=null,Go=new Map,Jo=new Map,aa=[],sk="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function Zm(e,t){switch(e){case"focusin":case"focusout":ta=null;break;case"dragenter":case"dragleave":ra=null;break;case"mouseover":case"mouseout":na=null;break;case"pointerover":case"pointerout":Go.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":Jo.delete(t.pointerId)}}function Xo(e,t,n,a,i,u){return e===null||e.nativeEvent!==u?(e={blockedOn:t,domEventName:n,eventSystemFlags:a,nativeEvent:u,targetContainers:[i]},t!==null&&(t=ht(t),t!==null&&Jm(t)),e):(e.eventSystemFlags|=a,t=e.targetContainers,i!==null&&t.indexOf(i)===-1&&t.push(i),e)}function uk(e,t,n,a,i){switch(t){case"focusin":return ta=Xo(ta,e,t,n,a,i),!0;case"dragenter":return ra=Xo(ra,e,t,n,a,i),!0;case"mouseover":return na=Xo(na,e,t,n,a,i),!0;case"pointerover":var u=i.pointerId;return Go.set(u,Xo(Go.get(u)||null,e,t,n,a,i)),!0;case"gotpointercapture":return u=i.pointerId,Jo.set(u,Xo(Jo.get(u)||null,e,t,n,a,i)),!0}return!1}function eg(e){var t=jn(e.target);if(t!==null){var n=f(t);if(n!==null){if(t=n.tag,t===13){if(t=h(n),t!==null){e.blockedOn=t,so(e.priority,function(){Xm(n)});return}}else if(t===31){if(t=v(n),t!==null){e.blockedOn=t,so(e.priority,function(){Xm(n)});return}}else if(t===3&&n.stateNode.current.memoizedState.isDehydrated){e.blockedOn=n.tag===3?n.stateNode.containerInfo:null;return}}}e.blockedOn=null}function Cs(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var n=hd(e.nativeEvent);if(n===null){n=e.nativeEvent;var a=new n.constructor(n.type,n);vu=a,n.target.dispatchEvent(a),vu=null}else return t=ht(n),t!==null&&Jm(t),e.blockedOn=n,!1;t.shift()}return!0}function tg(e,t,n){Cs(e)&&n.delete(t)}function ck(){gd=!1,ta!==null&&Cs(ta)&&(ta=null),ra!==null&&Cs(ra)&&(ra=null),na!==null&&Cs(na)&&(na=null),Go.forEach(tg),Jo.forEach(tg)}function Ss(e,t){e.blockedOn===t&&(e.blockedOn=null,gd||(gd=!0,l.unstable_scheduleCallback(l.unstable_NormalPriority,ck)))}var Fs=null;function rg(e){Fs!==e&&(Fs=e,l.unstable_scheduleCallback(l.unstable_NormalPriority,function(){Fs===e&&(Fs=null);for(var t=0;t<e.length;t+=3){var n=e[t],a=e[t+1],i=e[t+2];if(typeof a!="function"){if(md(a||n)===null)continue;break}var u=ht(n);u!==null&&(e.splice(t,3),t-=3,gc(u,{pending:!0,data:i,method:n.method,action:a},a,i))}}))}function _l(e){function t(E){return Ss(E,e)}ta!==null&&Ss(ta,e),ra!==null&&Ss(ra,e),na!==null&&Ss(na,e),Go.forEach(t),Jo.forEach(t);for(var n=0;n<aa.length;n++){var a=aa[n];a.blockedOn===e&&(a.blockedOn=null)}for(;0<aa.length&&(n=aa[0],n.blockedOn===null);)eg(n),n.blockedOn===null&&aa.shift();if(n=(e.ownerDocument||e).$$reactFormReplay,n!=null)for(a=0;a<n.length;a+=3){var i=n[a],u=n[a+1],p=i[xt]||null;if(typeof u=="function")p||rg(n);else if(p){var g=null;if(u&&u.hasAttribute("formAction")){if(i=u,p=u[xt]||null)g=p.formAction;else if(md(i)!==null)continue}else g=p.action;typeof g=="function"?n[a+1]=g:(n.splice(a,3),a-=3),rg(n)}}}function ng(){function e(u){u.canIntercept&&u.info==="react-transition"&&u.intercept({handler:function(){return new Promise(function(p){return i=p})},focusReset:"manual",scroll:"manual"})}function t(){i!==null&&(i(),i=null),a||setTimeout(n,20)}function n(){if(!a&&!navigation.transition){var u=navigation.currentEntry;u&&u.url!=null&&navigation.navigate(u.url,{state:u.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var a=!1,i=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(n,100),function(){a=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),i!==null&&(i(),i=null)}}}function vd(e){this._internalRoot=e}Ds.prototype.render=vd.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(c(409));var n=t.current,a=br();Km(n,a,e,t,null,null)},Ds.prototype.unmount=vd.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;Km(e.current,2,null,e,null,null),ls(),t[Qr]=null}};function Ds(e){this._internalRoot=e}Ds.prototype.unstable_scheduleHydration=function(e){if(e){var t=pi();e={blockedOn:null,target:e,priority:t};for(var n=0;n<aa.length&&t!==0&&t<aa[n].priority;n++);aa.splice(n,0,e),n===0&&eg(e)}};var ag=o.version;if(ag!=="19.2.4")throw Error(c(527,ag,"19.2.4"));B.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(c(188)):(e=Object.keys(e).join(","),Error(c(268,e)));return e=m(t),e=e!==null?w(e):null,e=e===null?null:e.stateNode,e};var dk={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:q,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Yo=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Yo.isDisabled&&Yo.supportsFiber))try{tn=Yo.inject(dk),Rt=Yo}catch{}var Yo;r.createRoot=function(e,t){if(!d(e))throw Error(c(299));var n=!1,a="",i=uh,u=ch,p=dh;return t!=null&&(t.unstable_strictMode===!0&&(n=!0),t.identifierPrefix!==void 0&&(a=t.identifierPrefix),t.onUncaughtError!==void 0&&(i=t.onUncaughtError),t.onCaughtError!==void 0&&(u=t.onCaughtError),t.onRecoverableError!==void 0&&(p=t.onRecoverableError)),t=Wm(e,1,!1,null,null,n,a,null,i,u,p,ng),e[Qr]=t.current,Yc(e),new vd(t)},r.hydrateRoot=function(e,t,n){if(!d(e))throw Error(c(299));var a=!1,i="",u=uh,p=ch,g=dh,E=null;return n!=null&&(n.unstable_strictMode===!0&&(a=!0),n.identifierPrefix!==void 0&&(i=n.identifierPrefix),n.onUncaughtError!==void 0&&(u=n.onUncaughtError),n.onCaughtError!==void 0&&(p=n.onCaughtError),n.onRecoverableError!==void 0&&(g=n.onRecoverableError),n.formState!==void 0&&(E=n.formState)),t=Wm(e,1,!0,t,n??null,a,i,E,u,p,g,ng),t.context=Qm(null),n=t.current,a=br(),a=oo(a),i=qn(a),i.callback=null,Hn(n,i,a),n=a,t.current.lanes=n,ba(t,n),Yr(t),e[Qr]=t.current,Yc(e),new Ds(t)},r.version="19.2.4"}),Pk=en((r,l)=>{function o(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(o)}catch(s){console.error(s)}}o(),l.exports=Tk()}),zk=en(r=>{var l=Symbol.for("react.transitional.element"),o=Symbol.for("react.fragment");function s(c,d,f){var h=null;if(f!==void 0&&(h=""+f),d.key!==void 0&&(h=""+d.key),"key"in d){f={};for(var v in d)v!=="key"&&(f[v]=d[v])}else f=d;return d=f.ref,{$$typeof:l,type:c,key:h,ref:d!==void 0?d:null,props:f}}r.Fragment=o,r.jsx=s,r.jsxs=s}),dt=en((r,l)=>{l.exports=zk()}),Qt=oe(Ae(),1),Lk=oe(Pk(),1),g0=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],v0=oe(Ae(),1),b0=(0,v0.createContext)(null);function Zs(){let r=(0,v0.useContext)(b0);if(!r)throw new Error("未取得灯塔盘点身份");return r}var Ik=oe(Ae(),1),Yd=(0,Ik.createContext)(null),Jt=oe(Ae(),1),Mk=oe(Ae(),1);function ig(r,l){if(typeof r=="function")return r(l);r!=null&&(r.current=l)}function eu(...r){return l=>{let o=!1,s=r.map(c=>{let d=ig(c,l);return!o&&typeof d=="function"&&(o=!0),d});if(o)return()=>{for(let c=0;c<s.length;c++){let d=s[c];typeof d=="function"?d():ig(r[c],null)}}}}function Wa(...r){return Mk.useCallback(eu(...r),r)}var sg=oe(dt(),1),$k=Symbol.for("react.lazy"),qs=Jt[" use ".trim().toString()];function Uk(r){return typeof r=="object"&&r!==null&&"then"in r}function y0(r){return r!=null&&typeof r=="object"&&"$$typeof"in r&&r.$$typeof===$k&&"_payload"in r&&Uk(r._payload)}function qk(r){let l=Hk(r),o=Jt.forwardRef((s,c)=>{let{children:d,...f}=s;y0(d)&&typeof qs=="function"&&(d=qs(d._payload));let h=Jt.Children.toArray(d),v=h.find(Wk);if(v){let b=v.props.children,m=h.map(w=>w===v?Jt.Children.count(b)>1?Jt.Children.only(null):Jt.isValidElement(b)?b.props.children:null:w);return(0,sg.jsx)(l,{...f,ref:c,children:Jt.isValidElement(b)?Jt.cloneElement(b,void 0,m):null})}return(0,sg.jsx)(l,{...f,ref:c,children:d})});return o.displayName=`${r}.Slot`,o}var k0=qk("Slot");function Hk(r){let l=Jt.forwardRef((o,s)=>{let{children:c,...d}=o;if(y0(c)&&typeof qs=="function"&&(c=qs(c._payload)),Jt.isValidElement(c)){let f=Kk(c),h=Qk(d,c.props);return c.type!==Jt.Fragment&&(h.ref=s?eu(s,f):f),Jt.cloneElement(c,h)}return Jt.Children.count(c)>1?Jt.Children.only(null):null});return l.displayName=`${r}.SlotClone`,l}var Vk=Symbol("radix.slottable");function Wk(r){return Jt.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===Vk}function Qk(r,l){let o={...l};for(let s in l){let c=r[s],d=l[s];/^on[A-Z]/.test(s)?c&&d?o[s]=(...f)=>{let h=d(...f);return c(...f),h}:c&&(o[s]=c):s==="style"?o[s]={...c,...d}:s==="className"&&(o[s]=[c,d].filter(Boolean).join(" "))}return{...r,...o}}function Kk(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}function w0(r){var l,o,s="";if(typeof r=="string"||typeof r=="number")s+=r;else if(typeof r=="object")if(Array.isArray(r)){var c=r.length;for(l=0;l<c;l++)r[l]&&(o=w0(r[l]))&&(s&&(s+=" "),s+=o)}else for(o in r)r[o]&&(s&&(s+=" "),s+=o);return s}function Gk(){for(var r,l,o=0,s="",c=arguments.length;o<c;o++)(r=arguments[o])&&(l=w0(r))&&(s&&(s+=" "),s+=l);return s}var ug=r=>typeof r=="boolean"?`${r}`:r===0?"0":r,cg=Gk,x0=(r,l)=>o=>{var s;if((l==null?void 0:l.variants)==null)return cg(r,o==null?void 0:o.class,o==null?void 0:o.className);let{variants:c,defaultVariants:d}=l,f=Object.keys(c).map(b=>{let m=o==null?void 0:o[b],w=d==null?void 0:d[b];if(m===null)return null;let k=ug(m)||ug(w);return c[b][k]}),h=o&&Object.entries(o).reduce((b,m)=>{let[w,k]=m;return k===void 0||(b[w]=k),b},{}),v=l==null||(s=l.compoundVariants)===null||s===void 0?void 0:s.reduce((b,m)=>{let{class:w,className:k,...A}=m;return Object.entries(A).every(O=>{let[x,V]=O;return Array.isArray(V)?V.includes({...d,...h}[x]):{...d,...h}[x]===V})?[...b,w,k]:b},[]);return cg(r,f,v,o==null?void 0:o.class,o==null?void 0:o.className)};function E0(r){var l,o,s="";if(typeof r=="string"||typeof r=="number")s+=r;else if(typeof r=="object")if(Array.isArray(r)){var c=r.length;for(l=0;l<c;l++)r[l]&&(o=E0(r[l]))&&(s&&(s+=" "),s+=o)}else for(o in r)r[o]&&(s&&(s+=" "),s+=o);return s}function Jk(){for(var r,l,o=0,s="",c=arguments.length;o<c;o++)(r=arguments[o])&&(l=E0(r))&&(s&&(s+=" "),s+=l);return s}var Xk=(r,l)=>{let o=new Array(r.length+l.length);for(let s=0;s<r.length;s++)o[s]=r[s];for(let s=0;s<l.length;s++)o[r.length+s]=l[s];return o},Yk=(r,l)=>({classGroupId:r,validator:l}),C0=(r=new Map,l=null,o)=>({nextPart:r,validators:l,classGroupId:o}),dg=[],Zk="arbitrary..",ew=r=>{let l=rw(r),{conflictingClassGroups:o,conflictingClassGroupModifiers:s}=r;return{getClassGroupId:c=>{if(c.startsWith("[")&&c.endsWith("]"))return tw(c);let d=c.split("-"),f=d[0]===""&&d.length>1?1:0;return S0(d,f,l)},getConflictingClassGroupIds:(c,d)=>{if(d){let f=s[c],h=o[c];return f?h?Xk(h,f):f:h||dg}return o[c]||dg}}},S0=(r,l,o)=>{if(r.length-l===0)return o.classGroupId;let s=r[l],c=o.nextPart.get(s);if(c){let v=S0(r,l+1,c);if(v)return v}let d=o.validators;if(d===null)return;let f=l===0?r.join("-"):r.slice(l).join("-"),h=d.length;for(let v=0;v<h;v++){let b=d[v];if(b.validator(f))return b.classGroupId}},tw=r=>r.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let l=r.slice(1,-1),o=l.indexOf(":"),s=l.slice(0,o);return s?Zk+s:void 0})(),rw=r=>{let{theme:l,classGroups:o}=r;return nw(o,l)},nw=(r,l)=>{let o=C0();for(let s in r){let c=r[s];Zd(c,o,s,l)}return o},Zd=(r,l,o,s)=>{let c=r.length;for(let d=0;d<c;d++){let f=r[d];aw(f,l,o,s)}},aw=(r,l,o,s)=>{if(typeof r=="string"){lw(r,l,o);return}if(typeof r=="function"){ow(r,l,o,s);return}iw(r,l,o,s)},lw=(r,l,o)=>{let s=r===""?l:F0(l,r);s.classGroupId=o},ow=(r,l,o,s)=>{if(sw(r)){Zd(r(s),l,o,s);return}l.validators===null&&(l.validators=[]),l.validators.push(Yk(o,r))},iw=(r,l,o,s)=>{let c=Object.entries(r),d=c.length;for(let f=0;f<d;f++){let[h,v]=c[f];Zd(v,F0(l,h),o,s)}},F0=(r,l)=>{let o=r,s=l.split("-"),c=s.length;for(let d=0;d<c;d++){let f=s[d],h=o.nextPart.get(f);h||(h=C0(),o.nextPart.set(f,h)),o=h}return o},sw=r=>"isThemeGetter"in r&&r.isThemeGetter===!0,uw=r=>{if(r<1)return{get:()=>{},set:()=>{}};let l=0,o=Object.create(null),s=Object.create(null),c=(d,f)=>{o[d]=f,l++,l>r&&(l=0,s=o,o=Object.create(null))};return{get(d){let f=o[d];if(f!==void 0)return f;if((f=s[d])!==void 0)return c(d,f),f},set(d,f){d in o?o[d]=f:c(d,f)}}},cw=[],fg=(r,l,o,s,c)=>({modifiers:r,hasImportantModifier:l,baseClassName:o,maybePostfixModifierPosition:s,isExternal:c}),dw=r=>{let{prefix:l,experimentalParseClassName:o}=r,s=c=>{let d=[],f=0,h=0,v=0,b,m=c.length;for(let x=0;x<m;x++){let V=c[x];if(f===0&&h===0){if(V===":"){d.push(c.slice(v,x)),v=x+1;continue}if(V==="/"){b=x;continue}}V==="["?f++:V==="]"?f--:V==="("?h++:V===")"&&h--}let w=d.length===0?c:c.slice(v),k=w,A=!1;w.endsWith("!")?(k=w.slice(0,-1),A=!0):w.startsWith("!")&&(k=w.slice(1),A=!0);let O=b&&b>v?b-v:void 0;return fg(d,A,k,O)};if(l){let c=l+":",d=s;s=f=>f.startsWith(c)?d(f.slice(c.length)):fg(cw,!1,f,void 0,!0)}if(o){let c=s;s=d=>o({className:d,parseClassName:c})}return s},fw=r=>{let l=new Map;return r.orderSensitiveModifiers.forEach((o,s)=>{l.set(o,1e6+s)}),o=>{let s=[],c=[];for(let d=0;d<o.length;d++){let f=o[d],h=f[0]==="[",v=l.has(f);h||v?(c.length>0&&(c.sort(),s.push(...c),c=[]),s.push(f)):c.push(f)}return c.length>0&&(c.sort(),s.push(...c)),s}},pw=r=>({cache:uw(r.cacheSize),parseClassName:dw(r),sortModifiers:fw(r),...ew(r)}),hw=/\s+/,mw=(r,l)=>{let{parseClassName:o,getClassGroupId:s,getConflictingClassGroupIds:c,sortModifiers:d}=l,f=[],h=r.trim().split(hw),v="";for(let b=h.length-1;b>=0;b-=1){let m=h[b],{isExternal:w,modifiers:k,hasImportantModifier:A,baseClassName:O,maybePostfixModifierPosition:x}=o(m);if(w){v=m+(v.length>0?" "+v:v);continue}let V=!!x,y=s(V?O.substring(0,x):O);if(!y){if(!V){v=m+(v.length>0?" "+v:v);continue}if(y=s(O),!y){v=m+(v.length>0?" "+v:v);continue}V=!1}let z=k.length===0?"":k.length===1?k[0]:d(k).join(":"),M=A?z+"!":z,W=M+y;if(f.indexOf(W)>-1)continue;f.push(W);let le=c(y,V);for(let ee=0;ee<le.length;++ee){let J=le[ee];f.push(M+J)}v=m+(v.length>0?" "+v:v)}return v},gw=(...r)=>{let l=0,o,s,c="";for(;l<r.length;)(o=r[l++])&&(s=D0(o))&&(c&&(c+=" "),c+=s);return c},D0=r=>{if(typeof r=="string")return r;let l,o="";for(let s=0;s<r.length;s++)r[s]&&(l=D0(r[s]))&&(o&&(o+=" "),o+=l);return o},vw=(r,...l)=>{let o,s,c,d,f=v=>{let b=l.reduce((m,w)=>w(m),r());return o=pw(b),s=o.cache.get,c=o.cache.set,d=h,h(v)},h=v=>{let b=s(v);if(b)return b;let m=mw(v,o);return c(v,m),m};return d=f,(...v)=>d(gw(...v))},bw=[],Nt=r=>{let l=o=>o[r]||bw;return l.isThemeGetter=!0,l},A0=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,B0=/^\((?:(\w[\w-]*):)?(.+)\)$/i,yw=/^\d+\/\d+$/,kw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,ww=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,xw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,Ew=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,Cw=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,Rl=r=>yw.test(r),Ne=r=>!!r&&!Number.isNaN(Number(r)),ia=r=>!!r&&Number.isInteger(Number(r)),bd=r=>r.endsWith("%")&&Ne(r.slice(0,-1)),En=r=>kw.test(r),Sw=()=>!0,Fw=r=>ww.test(r)&&!xw.test(r),N0=()=>!1,Dw=r=>Ew.test(r),Aw=r=>Cw.test(r),Bw=r=>!se(r)&&!ue(r),Nw=r=>Ql(r,j0,N0),se=r=>A0.test(r),Pa=r=>Ql(r,O0,Fw),yd=r=>Ql(r,Tw,Ne),pg=r=>Ql(r,_0,N0),_w=r=>Ql(r,R0,Aw),As=r=>Ql(r,T0,Dw),ue=r=>B0.test(r),Zo=r=>Kl(r,O0),Rw=r=>Kl(r,Pw),hg=r=>Kl(r,_0),jw=r=>Kl(r,j0),Ow=r=>Kl(r,R0),Bs=r=>Kl(r,T0,!0),Ql=(r,l,o)=>{let s=A0.exec(r);return s?s[1]?l(s[1]):o(s[2]):!1},Kl=(r,l,o=!1)=>{let s=B0.exec(r);return s?s[1]?l(s[1]):o:!1},_0=r=>r==="position"||r==="percentage",R0=r=>r==="image"||r==="url",j0=r=>r==="length"||r==="size"||r==="bg-size",O0=r=>r==="length",Tw=r=>r==="number",Pw=r=>r==="family-name",T0=r=>r==="shadow",zw=()=>{let r=Nt("color"),l=Nt("font"),o=Nt("text"),s=Nt("font-weight"),c=Nt("tracking"),d=Nt("leading"),f=Nt("breakpoint"),h=Nt("container"),v=Nt("spacing"),b=Nt("radius"),m=Nt("shadow"),w=Nt("inset-shadow"),k=Nt("text-shadow"),A=Nt("drop-shadow"),O=Nt("blur"),x=Nt("perspective"),V=Nt("aspect"),y=Nt("ease"),z=Nt("animate"),M=()=>["auto","avoid","all","avoid-page","page","left","right","column"],W=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],le=()=>[...W(),ue,se],ee=()=>["auto","hidden","clip","visible","scroll"],J=()=>["auto","contain","none"],Q=()=>[ue,se,v],ge=()=>[Rl,"full","auto",...Q()],be=()=>[ia,"none","subgrid",ue,se],_e=()=>["auto",{span:["full",ia,ue,se]},ia,ue,se],Re=()=>[ia,"auto",ue,se],G=()=>["auto","min","max","fr",ue,se],pe=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],xe=()=>["start","end","center","stretch","center-safe","end-safe"],R=()=>["auto",...Q()],q=()=>[Rl,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...Q()],B=()=>[r,ue,se],fe=()=>[...W(),hg,pg,{position:[ue,se]}],ve=()=>["no-repeat",{repeat:["","x","y","space","round"]}],ae=()=>["auto","cover","contain",jw,Nw,{size:[ue,se]}],C=()=>[bd,Zo,Pa],T=()=>["","none","full",b,ue,se],$=()=>["",Ne,Zo,Pa],Z=()=>["solid","dashed","dotted","double"],X=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],Y=()=>[Ne,bd,hg,pg],Se=()=>["","none",O,ue,se],He=()=>["none",Ne,ue,se],Me=()=>["none",Ne,ue,se],tt=()=>[Ne,ue,se],Ve=()=>[Rl,"full",...Q()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[En],breakpoint:[En],color:[Sw],container:[En],"drop-shadow":[En],ease:["in","out","in-out"],font:[Bw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[En],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[En],shadow:[En],spacing:["px",Ne],text:[En],"text-shadow":[En],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",Rl,se,ue,V]}],container:["container"],columns:[{columns:[Ne,se,ue,h]}],"break-after":[{"break-after":M()}],"break-before":[{"break-before":M()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:le()}],overflow:[{overflow:ee()}],"overflow-x":[{"overflow-x":ee()}],"overflow-y":[{"overflow-y":ee()}],overscroll:[{overscroll:J()}],"overscroll-x":[{"overscroll-x":J()}],"overscroll-y":[{"overscroll-y":J()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:ge()}],"inset-x":[{"inset-x":ge()}],"inset-y":[{"inset-y":ge()}],start:[{start:ge()}],end:[{end:ge()}],top:[{top:ge()}],right:[{right:ge()}],bottom:[{bottom:ge()}],left:[{left:ge()}],visibility:["visible","invisible","collapse"],z:[{z:[ia,"auto",ue,se]}],basis:[{basis:[Rl,"full","auto",h,...Q()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[Ne,Rl,"auto","initial","none",se]}],grow:[{grow:["",Ne,ue,se]}],shrink:[{shrink:["",Ne,ue,se]}],order:[{order:[ia,"first","last","none",ue,se]}],"grid-cols":[{"grid-cols":be()}],"col-start-end":[{col:_e()}],"col-start":[{"col-start":Re()}],"col-end":[{"col-end":Re()}],"grid-rows":[{"grid-rows":be()}],"row-start-end":[{row:_e()}],"row-start":[{"row-start":Re()}],"row-end":[{"row-end":Re()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":G()}],"auto-rows":[{"auto-rows":G()}],gap:[{gap:Q()}],"gap-x":[{"gap-x":Q()}],"gap-y":[{"gap-y":Q()}],"justify-content":[{justify:[...pe(),"normal"]}],"justify-items":[{"justify-items":[...xe(),"normal"]}],"justify-self":[{"justify-self":["auto",...xe()]}],"align-content":[{content:["normal",...pe()]}],"align-items":[{items:[...xe(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...xe(),{baseline:["","last"]}]}],"place-content":[{"place-content":pe()}],"place-items":[{"place-items":[...xe(),"baseline"]}],"place-self":[{"place-self":["auto",...xe()]}],p:[{p:Q()}],px:[{px:Q()}],py:[{py:Q()}],ps:[{ps:Q()}],pe:[{pe:Q()}],pt:[{pt:Q()}],pr:[{pr:Q()}],pb:[{pb:Q()}],pl:[{pl:Q()}],m:[{m:R()}],mx:[{mx:R()}],my:[{my:R()}],ms:[{ms:R()}],me:[{me:R()}],mt:[{mt:R()}],mr:[{mr:R()}],mb:[{mb:R()}],ml:[{ml:R()}],"space-x":[{"space-x":Q()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":Q()}],"space-y-reverse":["space-y-reverse"],size:[{size:q()}],w:[{w:[h,"screen",...q()]}],"min-w":[{"min-w":[h,"screen","none",...q()]}],"max-w":[{"max-w":[h,"screen","none","prose",{screen:[f]},...q()]}],h:[{h:["screen","lh",...q()]}],"min-h":[{"min-h":["screen","lh","none",...q()]}],"max-h":[{"max-h":["screen","lh",...q()]}],"font-size":[{text:["base",o,Zo,Pa]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[s,ue,yd]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",bd,se]}],"font-family":[{font:[Rw,se,l]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[c,ue,se]}],"line-clamp":[{"line-clamp":[Ne,"none",ue,yd]}],leading:[{leading:[d,...Q()]}],"list-image":[{"list-image":["none",ue,se]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",ue,se]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:B()}],"text-color":[{text:B()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...Z(),"wavy"]}],"text-decoration-thickness":[{decoration:[Ne,"from-font","auto",ue,Pa]}],"text-decoration-color":[{decoration:B()}],"underline-offset":[{"underline-offset":[Ne,"auto",ue,se]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:Q()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",ue,se]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",ue,se]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:fe()}],"bg-repeat":[{bg:ve()}],"bg-size":[{bg:ae()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},ia,ue,se],radial:["",ue,se],conic:[ia,ue,se]},Ow,_w]}],"bg-color":[{bg:B()}],"gradient-from-pos":[{from:C()}],"gradient-via-pos":[{via:C()}],"gradient-to-pos":[{to:C()}],"gradient-from":[{from:B()}],"gradient-via":[{via:B()}],"gradient-to":[{to:B()}],rounded:[{rounded:T()}],"rounded-s":[{"rounded-s":T()}],"rounded-e":[{"rounded-e":T()}],"rounded-t":[{"rounded-t":T()}],"rounded-r":[{"rounded-r":T()}],"rounded-b":[{"rounded-b":T()}],"rounded-l":[{"rounded-l":T()}],"rounded-ss":[{"rounded-ss":T()}],"rounded-se":[{"rounded-se":T()}],"rounded-ee":[{"rounded-ee":T()}],"rounded-es":[{"rounded-es":T()}],"rounded-tl":[{"rounded-tl":T()}],"rounded-tr":[{"rounded-tr":T()}],"rounded-br":[{"rounded-br":T()}],"rounded-bl":[{"rounded-bl":T()}],"border-w":[{border:$()}],"border-w-x":[{"border-x":$()}],"border-w-y":[{"border-y":$()}],"border-w-s":[{"border-s":$()}],"border-w-e":[{"border-e":$()}],"border-w-t":[{"border-t":$()}],"border-w-r":[{"border-r":$()}],"border-w-b":[{"border-b":$()}],"border-w-l":[{"border-l":$()}],"divide-x":[{"divide-x":$()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":$()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...Z(),"hidden","none"]}],"divide-style":[{divide:[...Z(),"hidden","none"]}],"border-color":[{border:B()}],"border-color-x":[{"border-x":B()}],"border-color-y":[{"border-y":B()}],"border-color-s":[{"border-s":B()}],"border-color-e":[{"border-e":B()}],"border-color-t":[{"border-t":B()}],"border-color-r":[{"border-r":B()}],"border-color-b":[{"border-b":B()}],"border-color-l":[{"border-l":B()}],"divide-color":[{divide:B()}],"outline-style":[{outline:[...Z(),"none","hidden"]}],"outline-offset":[{"outline-offset":[Ne,ue,se]}],"outline-w":[{outline:["",Ne,Zo,Pa]}],"outline-color":[{outline:B()}],shadow:[{shadow:["","none",m,Bs,As]}],"shadow-color":[{shadow:B()}],"inset-shadow":[{"inset-shadow":["none",w,Bs,As]}],"inset-shadow-color":[{"inset-shadow":B()}],"ring-w":[{ring:$()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:B()}],"ring-offset-w":[{"ring-offset":[Ne,Pa]}],"ring-offset-color":[{"ring-offset":B()}],"inset-ring-w":[{"inset-ring":$()}],"inset-ring-color":[{"inset-ring":B()}],"text-shadow":[{"text-shadow":["none",k,Bs,As]}],"text-shadow-color":[{"text-shadow":B()}],opacity:[{opacity:[Ne,ue,se]}],"mix-blend":[{"mix-blend":[...X(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":X()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[Ne]}],"mask-image-linear-from-pos":[{"mask-linear-from":Y()}],"mask-image-linear-to-pos":[{"mask-linear-to":Y()}],"mask-image-linear-from-color":[{"mask-linear-from":B()}],"mask-image-linear-to-color":[{"mask-linear-to":B()}],"mask-image-t-from-pos":[{"mask-t-from":Y()}],"mask-image-t-to-pos":[{"mask-t-to":Y()}],"mask-image-t-from-color":[{"mask-t-from":B()}],"mask-image-t-to-color":[{"mask-t-to":B()}],"mask-image-r-from-pos":[{"mask-r-from":Y()}],"mask-image-r-to-pos":[{"mask-r-to":Y()}],"mask-image-r-from-color":[{"mask-r-from":B()}],"mask-image-r-to-color":[{"mask-r-to":B()}],"mask-image-b-from-pos":[{"mask-b-from":Y()}],"mask-image-b-to-pos":[{"mask-b-to":Y()}],"mask-image-b-from-color":[{"mask-b-from":B()}],"mask-image-b-to-color":[{"mask-b-to":B()}],"mask-image-l-from-pos":[{"mask-l-from":Y()}],"mask-image-l-to-pos":[{"mask-l-to":Y()}],"mask-image-l-from-color":[{"mask-l-from":B()}],"mask-image-l-to-color":[{"mask-l-to":B()}],"mask-image-x-from-pos":[{"mask-x-from":Y()}],"mask-image-x-to-pos":[{"mask-x-to":Y()}],"mask-image-x-from-color":[{"mask-x-from":B()}],"mask-image-x-to-color":[{"mask-x-to":B()}],"mask-image-y-from-pos":[{"mask-y-from":Y()}],"mask-image-y-to-pos":[{"mask-y-to":Y()}],"mask-image-y-from-color":[{"mask-y-from":B()}],"mask-image-y-to-color":[{"mask-y-to":B()}],"mask-image-radial":[{"mask-radial":[ue,se]}],"mask-image-radial-from-pos":[{"mask-radial-from":Y()}],"mask-image-radial-to-pos":[{"mask-radial-to":Y()}],"mask-image-radial-from-color":[{"mask-radial-from":B()}],"mask-image-radial-to-color":[{"mask-radial-to":B()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":W()}],"mask-image-conic-pos":[{"mask-conic":[Ne]}],"mask-image-conic-from-pos":[{"mask-conic-from":Y()}],"mask-image-conic-to-pos":[{"mask-conic-to":Y()}],"mask-image-conic-from-color":[{"mask-conic-from":B()}],"mask-image-conic-to-color":[{"mask-conic-to":B()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:fe()}],"mask-repeat":[{mask:ve()}],"mask-size":[{mask:ae()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",ue,se]}],filter:[{filter:["","none",ue,se]}],blur:[{blur:Se()}],brightness:[{brightness:[Ne,ue,se]}],contrast:[{contrast:[Ne,ue,se]}],"drop-shadow":[{"drop-shadow":["","none",A,Bs,As]}],"drop-shadow-color":[{"drop-shadow":B()}],grayscale:[{grayscale:["",Ne,ue,se]}],"hue-rotate":[{"hue-rotate":[Ne,ue,se]}],invert:[{invert:["",Ne,ue,se]}],saturate:[{saturate:[Ne,ue,se]}],sepia:[{sepia:["",Ne,ue,se]}],"backdrop-filter":[{"backdrop-filter":["","none",ue,se]}],"backdrop-blur":[{"backdrop-blur":Se()}],"backdrop-brightness":[{"backdrop-brightness":[Ne,ue,se]}],"backdrop-contrast":[{"backdrop-contrast":[Ne,ue,se]}],"backdrop-grayscale":[{"backdrop-grayscale":["",Ne,ue,se]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[Ne,ue,se]}],"backdrop-invert":[{"backdrop-invert":["",Ne,ue,se]}],"backdrop-opacity":[{"backdrop-opacity":[Ne,ue,se]}],"backdrop-saturate":[{"backdrop-saturate":[Ne,ue,se]}],"backdrop-sepia":[{"backdrop-sepia":["",Ne,ue,se]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":Q()}],"border-spacing-x":[{"border-spacing-x":Q()}],"border-spacing-y":[{"border-spacing-y":Q()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",ue,se]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[Ne,"initial",ue,se]}],ease:[{ease:["linear","initial",y,ue,se]}],delay:[{delay:[Ne,ue,se]}],animate:[{animate:["none",z,ue,se]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[x,ue,se]}],"perspective-origin":[{"perspective-origin":le()}],rotate:[{rotate:He()}],"rotate-x":[{"rotate-x":He()}],"rotate-y":[{"rotate-y":He()}],"rotate-z":[{"rotate-z":He()}],scale:[{scale:Me()}],"scale-x":[{"scale-x":Me()}],"scale-y":[{"scale-y":Me()}],"scale-z":[{"scale-z":Me()}],"scale-3d":["scale-3d"],skew:[{skew:tt()}],"skew-x":[{"skew-x":tt()}],"skew-y":[{"skew-y":tt()}],transform:[{transform:[ue,se,"","none","gpu","cpu"]}],"transform-origin":[{origin:le()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Ve()}],"translate-x":[{"translate-x":Ve()}],"translate-y":[{"translate-y":Ve()}],"translate-z":[{"translate-z":Ve()}],"translate-none":["translate-none"],accent:[{accent:B()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:B()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",ue,se]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":Q()}],"scroll-mx":[{"scroll-mx":Q()}],"scroll-my":[{"scroll-my":Q()}],"scroll-ms":[{"scroll-ms":Q()}],"scroll-me":[{"scroll-me":Q()}],"scroll-mt":[{"scroll-mt":Q()}],"scroll-mr":[{"scroll-mr":Q()}],"scroll-mb":[{"scroll-mb":Q()}],"scroll-ml":[{"scroll-ml":Q()}],"scroll-p":[{"scroll-p":Q()}],"scroll-px":[{"scroll-px":Q()}],"scroll-py":[{"scroll-py":Q()}],"scroll-ps":[{"scroll-ps":Q()}],"scroll-pe":[{"scroll-pe":Q()}],"scroll-pt":[{"scroll-pt":Q()}],"scroll-pr":[{"scroll-pr":Q()}],"scroll-pb":[{"scroll-pb":Q()}],"scroll-pl":[{"scroll-pl":Q()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",ue,se]}],fill:[{fill:["none",...B()]}],"stroke-w":[{stroke:[Ne,Zo,Pa,yd]}],stroke:[{stroke:["none",...B()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}},Lw=vw(zw);function Xt(...r){return Lw(Jk(r))}var Iw=oe(dt(),1),Mw=x0("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Ie({className:r,variant:l,size:o,asChild:s=!1,...c}){return(0,Iw.jsx)(s?k0:"button",{"data-slot":"button",className:Xt(Mw({variant:l,size:o,className:r})),...c})}var $w=oe(dt(),1);function Hl({className:r,type:l,...o}){return(0,$w.jsx)("input",{type:l,"data-slot":"input",className:Xt("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",r),...o})}function P0(r,l){return function(){return r.apply(l,arguments)}}var{toString:Uw}=Object.prototype,{getPrototypeOf:Vl}=Object,{iterator:ui,toStringTag:z0}=Symbol,Hs=(({hasOwnProperty:r})=>(l,o)=>r.call(l,o))(Object.prototype),li=(r,l)=>{let o=r,s=[];for(;o!=null&&o!==Object.prototype;){if(s.indexOf(o)!==-1)return!1;if(s.push(o),Hs(o,l))return!0;o=Vl(o)}return!1},qw=(r,l)=>r!=null&&li(r,l)?r[l]:void 0,ef=(r=>l=>{let o=Uw.call(l);return r[o]||(r[o]=o.slice(8,-1).toLowerCase())})(Object.create(null)),Rr=r=>(r=r.toLowerCase(),l=>ef(l)===r),tu=r=>l=>typeof l===r,{isArray:Ma}=Array,$a=tu("undefined");function Gl(r){return r!==null&&!$a(r)&&r.constructor!==null&&!$a(r.constructor)&&sr(r.constructor.isBuffer)&&r.constructor.isBuffer(r)}var L0=Rr("ArrayBuffer");function Hw(r){let l;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?l=ArrayBuffer.isView(r):l=r&&r.buffer&&L0(r.buffer),l}var Vw=tu("string"),sr=tu("function"),I0=tu("number"),Jl=r=>r!==null&&typeof r=="object",Ww=r=>r===!0||r===!1,Ts=r=>{if(!Jl(r))return!1;let l=Vl(r);return(l===null||l===Object.prototype||Vl(l)===null)&&!li(r,z0)&&!li(r,ui)},Qw=r=>{if(!Jl(r)||Gl(r))return!1;try{return Object.keys(r).length===0&&Object.getPrototypeOf(r)===Object.prototype}catch{return!1}},Kw=Rr("Date"),Gw=Rr("File"),Jw=r=>!!(r&&typeof r.uri<"u"),Xw=r=>r&&typeof r.getParts<"u",Yw=Rr("Blob"),Zw=Rr("FileList"),e1=Rr("Set"),t1=r=>Jl(r)&&sr(r.pipe);function r1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var mg=r1(),gg=typeof mg.FormData<"u"?mg.FormData:void 0,n1=r=>{if(!r)return!1;if(gg&&r instanceof gg)return!0;let l=Vl(r);if(!l||l===Object.prototype||!sr(r.append))return!1;let o=ef(r);return o==="formdata"||o==="object"&&sr(r.toString)&&r.toString()==="[object FormData]"},a1=Rr("URLSearchParams"),[l1,o1,i1,s1]=["ReadableStream","Request","Response","Headers"].map(Rr),u1=r=>r.trim?r.trim():r.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function ci(r,l,{allOwnKeys:o=!1}={}){if(r===null||typeof r>"u")return;let s,c;if(typeof r!="object"&&(r=[r]),Ma(r))for(s=0,c=r.length;s<c;s++)l.call(null,r[s],s,r);else{if(Gl(r))return;let d=o?Object.getOwnPropertyNames(r):Object.keys(r),f=d.length,h;for(s=0;s<f;s++)h=d[s],l.call(null,r[h],h,r)}}function M0(r,l){if(Gl(r))return null;l=l.toLowerCase();let o=Object.keys(r),s=o.length,c;for(;s-- >0;)if(c=o[s],l===c.toLowerCase())return c;return null}var La=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,$0=r=>!$a(r)&&r!==La;function Md(...r){let{caseless:l,skipUndefined:o}=$0(this)&&this||{},s={},c=(d,f)=>{if(f==="__proto__"||f==="constructor"||f==="prototype")return;let h=l&&typeof f=="string"&&M0(s,f)||f,v=Hs(s,h)?s[h]:void 0;Ts(v)&&Ts(d)?s[h]=Md(v,d):Ts(d)?s[h]=Md({},d):Ma(d)?s[h]=d.slice():(!o||!$a(d))&&(s[h]=d)};for(let d=0,f=r.length;d<f;d++){let h=r[d];if(!h||Gl(h)||(ci(h,c),typeof h!="object"||Ma(h)))continue;let v=Object.getOwnPropertySymbols(h);for(let b=0;b<v.length;b++){let m=v[b];w1.call(h,m)&&c(h[m],m)}}return s}var c1=(r,l,o,{allOwnKeys:s}={})=>(ci(l,(c,d)=>{o&&sr(c)?Object.defineProperty(r,d,{__proto__:null,value:P0(c,o),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(r,d,{__proto__:null,value:c,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:s}),r),d1=r=>(r.charCodeAt(0)===65279&&(r=r.slice(1)),r),f1=(r,l,o,s)=>{r.prototype=Object.create(l.prototype,s),Object.defineProperty(r.prototype,"constructor",{__proto__:null,value:r,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(r,"super",{__proto__:null,value:l.prototype}),o&&Object.assign(r.prototype,o)},p1=(r,l,o,s)=>{let c,d,f,h={};if(l=l||{},r==null)return l;do{for(c=Object.getOwnPropertyNames(r),d=c.length;d-- >0;)f=c[d],(!s||s(f,r,l))&&!h[f]&&(l[f]=r[f],h[f]=!0);r=o!==!1&&Vl(r)}while(r&&(!o||o(r,l))&&r!==Object.prototype);return l},h1=(r,l,o)=>{r=String(r),(o===void 0||o>r.length)&&(o=r.length),o-=l.length;let s=r.indexOf(l,o);return s!==-1&&s===o},m1=r=>{if(!r)return null;if(Ma(r))return r;let l=r.length;if(!I0(l))return null;let o=new Array(l);for(;l-- >0;)o[l]=r[l];return o},g1=(r=>l=>r&&l instanceof r)(typeof Uint8Array<"u"&&Vl(Uint8Array)),v1=(r,l)=>{let o=(r&&r[ui]).call(r),s;for(;(s=o.next())&&!s.done;){let c=s.value;l.call(r,c[0],c[1])}},b1=(r,l)=>{let o,s=[];for(;(o=r.exec(l))!==null;)s.push(o);return s},y1=Rr("HTMLFormElement"),k1=r=>r.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(l,o,s){return o.toUpperCase()+s}),{propertyIsEnumerable:w1}=Object.prototype,x1=Rr("RegExp"),U0=(r,l)=>{let o=Object.getOwnPropertyDescriptors(r),s={};ci(o,(c,d)=>{let f;(f=l(c,d,r))!==!1&&(s[d]=f||c)}),Object.defineProperties(r,s)},E1=r=>{U0(r,(l,o)=>{if(sr(r)&&["arguments","caller","callee"].includes(o))return!1;let s=r[o];if(sr(s)){if(l.enumerable=!1,"writable"in l){l.writable=!1;return}l.set||(l.set=()=>{throw Error("Can not rewrite read-only method '"+o+"'")})}})},C1=(r,l)=>{let o={},s=c=>{c.forEach(d=>{o[d]=!0})};return Ma(r)?s(r):s(String(r).split(l)),o},S1=()=>{},F1=(r,l)=>r!=null&&Number.isFinite(r=+r)?r:l;function D1(r){return!!(r&&sr(r.append)&&r[z0]==="FormData"&&r[ui])}var A1=r=>{let l=new WeakSet,o=s=>{if(Jl(s)){if(l.has(s))return;if(Gl(s))return s;if(!("toJSON"in s)){l.add(s);let c;if(e1(s)){c=[];for(let d of s){let f=o(d);!$a(f)&&c.push(f)}}else c=Ma(s)?[]:{},ci(s,(d,f)=>{let h=o(d);!$a(h)&&(c[f]=h)});return l.delete(s),c}}return s};return o(r)},B1=Rr("AsyncFunction"),N1=r=>r&&(Jl(r)||sr(r))&&sr(r.then)&&sr(r.catch),q0=((r,l)=>r?setImmediate:l?((o,s)=>(La.addEventListener("message",({source:c,data:d})=>{c===La&&d===o&&s.length&&s.shift()()},!1),c=>{s.push(c),La.postMessage(o,"*")}))(`axios@${Math.random()}`,[]):o=>setTimeout(o))(typeof setImmediate=="function",sr(La.postMessage)),_1=typeof queueMicrotask<"u"?queueMicrotask.bind(La):typeof process<"u"&&process.nextTick||q0,H0=r=>r!=null&&sr(r[ui]),R1=r=>r!=null&&li(r,ui)&&H0(r),F={isArray:Ma,isArrayBuffer:L0,isBuffer:Gl,isFormData:n1,isArrayBufferView:Hw,isString:Vw,isNumber:I0,isBoolean:Ww,isObject:Jl,isPlainObject:Ts,isEmptyObject:Qw,isReadableStream:l1,isRequest:o1,isResponse:i1,isHeaders:s1,isUndefined:$a,isDate:Kw,isFile:Gw,isReactNativeBlob:Jw,isReactNative:Xw,isBlob:Yw,isRegExp:x1,isFunction:sr,isStream:t1,isURLSearchParams:a1,isTypedArray:g1,isFileList:Zw,forEach:ci,merge:Md,extend:c1,trim:u1,stripBOM:d1,inherits:f1,toFlatObject:p1,kindOf:ef,kindOfTest:Rr,endsWith:h1,toArray:m1,forEachEntry:v1,matchAll:b1,isHTMLForm:y1,hasOwnProperty:Hs,hasOwnProp:Hs,hasOwnInPrototypeChain:li,getSafeProp:qw,reduceDescriptors:U0,freezeMethods:E1,toObjectSet:C1,toCamelCase:k1,noop:S1,toFiniteNumber:F1,findKey:M0,global:La,isContextDefined:$0,isSpecCompliantForm:D1,toJSONObject:A1,isAsyncFn:B1,isThenable:N1,setImmediate:q0,asap:_1,isIterable:H0,isSafeIterable:R1},j1=F.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),O1=r=>{let l={},o,s,c;return r&&r.split(`
`).forEach(function(d){c=d.indexOf(":"),o=d.substring(0,c).trim().toLowerCase(),s=d.substring(c+1).trim();let f=F.hasOwnProp(l,o);!o||f&&F.hasOwnProp(j1,o)||(o==="set-cookie"?f?l[o].push(s):l[o]=[s]:l[o]=f?l[o]+", "+s:s)}),l};function T1(r){let l=0,o=r.length;for(;l<o;){let s=r.charCodeAt(l);if(s!==9&&s!==32)break;l+=1}for(;o>l;){let s=r.charCodeAt(o-1);if(s!==9&&s!==32)break;o-=1}return l===0&&o===r.length?r:r.slice(l,o)}var P1=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),z1=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function tf(r,l){return F.isArray(r)?r.map(o=>tf(o,l)):T1(String(r).replace(l,""))}var L1=r=>tf(r,P1),I1=r=>tf(r,z1);function V0(r){let l=Object.create(null);return F.forEach(r.toJSON(),(o,s)=>{l[s]=I1(o)}),l}var vg=Symbol("internals");function ei(r){return r&&String(r).trim().toLowerCase()}function Ps(r){return r===!1||r==null?r:F.isArray(r)?r.map(Ps):L1(String(r))}function M1(r){let l=Object.create(null),o=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,s;for(;s=o.exec(r);)l[s[1]]=s[2];return l}var $1=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function kd(r){let l=0,o=r.length;for(;l<o;){let s=r.charCodeAt(l);if(s!==9&&s!==32)break;l+=1}for(;o>l;){let s=r.charCodeAt(o-1);if(s!==9&&s!==32)break;o-=1}return l===0&&o===r.length?r:r.slice(l,o)}function U1(r){let l=r.length-1;if(l<1||r.charCodeAt(0)!==34||r.charCodeAt(l)!==34)return r;let o="";for(let s=1;s<l;s++){let c=r.charCodeAt(s);if(c===34||c===92&&(s+=1,s>=l))return r;o+=r[s]}return o}function q1(r){let l=Object.create(null),o=String(r),s=0,c=!1,d=!1;function f(h){let v=kd(o.slice(s,h)),b=v.indexOf("=");if(b<1)return;let m=kd(v.slice(0,b));if(!$1.test(m))return;let w=m.toLowerCase();if(w==="__proto__"||w==="constructor"||w==="prototype")return;let k=kd(v.slice(b+1));l[w]=U1(k)}for(let h=0;h<o.length;h++){let v=o.charCodeAt(h);c?d?d=!1:v===92?d=!0:v===34&&(c=!1):v===34?c=!0:(v===44||v===59)&&(f(h),s=h+1)}return f(o.length),l}var H1=r=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(r.trim());function wd(r,l,o,s,c){if(F.isFunction(s))return s.call(this,l,o);if(c&&(l=o),!!F.isString(l)){if(F.isString(s))return l.indexOf(s)!==-1;if(F.isRegExp(s))return s.test(l)}}function V1(r){return r.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(l,o,s)=>o.toUpperCase()+s)}function W1(r,l){let o=F.toCamelCase(" "+l);["get","set","has"].forEach(s=>{Object.defineProperty(r,s+o,{__proto__:null,value:function(c,d,f){return this[s].call(this,l,c,d,f)},configurable:!0})})}var ru=class{constructor(r){r&&this.set(r)}set(r,l,o){let s=this;function c(f,h,v){let b=ei(h);if(!b)return;let m=F.findKey(s,b);(!m||s[m]===void 0||v===!0||v===void 0&&s[m]!==!1)&&(s[m||h]=Ps(f))}let d=(f,h)=>F.forEach(f,(v,b)=>c(v,b,h));if(F.isPlainObject(r)||r instanceof this.constructor)d(r,l);else if(F.isString(r)&&(r=r.trim())&&!H1(r))d(O1(r),l);else if(F.isObject(r)&&F.isSafeIterable(r)){let f=Object.create(null),h,v;for(let b of r){if(!F.isArray(b))throw new TypeError("Object iterator must return a key-value pair");v=b[0],F.hasOwnProp(f,v)?(h=f[v],f[v]=F.isArray(h)?[...h,b[1]]:[h,b[1]]):f[v]=b[1]}d(f,l)}else r!=null&&c(l,r,o);return this}get(r,l){if(r=ei(r),r){let o=F.findKey(this,r);if(o){let s=this[o];if(!l)return s;if(l===!0)return M1(s);if(F.isFunction(l))return l.call(this,s,o);if(F.isRegExp(l))return l.exec(s);throw new TypeError("parser must be boolean|regexp|function")}}}has(r,l){if(r=ei(r),r){let o=F.findKey(this,r);return!!(o&&this[o]!==void 0&&(!l||wd(this,this[o],o,l)))}return!1}delete(r,l){let o=this,s=!1;function c(d){if(d=ei(d),d){let f=F.findKey(o,d);f&&(!l||wd(o,o[f],f,l))&&(delete o[f],s=!0)}}return F.isArray(r)?r.forEach(c):c(r),s}clear(r){let l=Object.keys(this),o=l.length,s=!1;for(;o--;){let c=l[o];(!r||wd(this,this[c],c,r,!0))&&(delete this[c],s=!0)}return s}normalize(r){let l=this,o={};return F.forEach(this,(s,c)=>{let d=F.findKey(o,c);if(d){l[d]=Ps(s),delete l[c];return}let f=r?V1(c):String(c).trim();f!==c&&delete l[c],l[f]=Ps(s),o[f]=!0}),this}concat(...r){return this.constructor.concat(this,...r)}toJSON(r){let l=Object.create(null);return F.forEach(this,(o,s)=>{o!=null&&o!==!1&&(l[s]=r&&F.isArray(o)?o.join(", "):o)}),l}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([r,l])=>r+": "+l).join(`
`)}getSetCookie(){let r=this.get("set-cookie");return F.isArray(r)?r:r==null||r===!1?[]:[r]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(r){return r instanceof this?r:new this(r)}static parseParameters(r){return q1(r)}static concat(r,...l){let o=new this(r);return l.forEach(s=>o.set(s)),o}static accessor(r){let l=(this[vg]=this[vg]={accessors:{}}).accessors,o=this.prototype;function s(c){let d=ei(c);l[d]||(W1(o,c),l[d]=!0)}return F.isArray(r)?r.forEach(s):s(r),this}};ru.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);F.reduceDescriptors(ru.prototype,({value:r},l)=>{let o=l[0].toUpperCase()+l.slice(1);return{get:()=>r,set(s){this[o]=s}}});F.freezeMethods(ru);var wr=ru,Vs="[REDACTED ****]";function Q1(r){if(F.hasOwnProp(r,"toJSON"))return!0;let l=Object.getPrototypeOf(r);for(;l&&l!==Object.prototype;){if(F.hasOwnProp(l,"toJSON"))return!0;l=Object.getPrototypeOf(l)}return!1}function K1(r,l){let o=new Set(l.map(d=>String(d).toLowerCase())),s=[],c=d=>{if(d===null||typeof d!="object"||F.isBuffer(d))return d;if(s.indexOf(d)!==-1)return;d instanceof wr&&(d=d.toJSON()),s.push(d);let f;if(F.isArray(d))f=[],d.forEach((h,v)=>{let b=c(h);F.isUndefined(b)||(f[v]=b)});else{if(!F.isPlainObject(d)&&Q1(d))return s.pop(),d;f=Object.create(null);for(let[h,v]of Object.entries(d)){let b=o.has(h.toLowerCase())?Vs:c(v);F.isUndefined(b)||(f[h]=b)}}return s.pop(),f};return c(r)}function bg(r){try{return String(r)}catch{return""}}function G1(r){return r.errors.map(l=>{try{return l&&l.message?bg(l.message):bg(l)}catch{return""}}).filter(Boolean).join("; ")||r.name||"AggregateError"}var Yt=class W0 extends Error{static from(l,o,s,c,d,f){let h=l.message;!h&&F.isArray(l.errors)&&l.errors.length&&(h=G1(l));let v=new W0(h,o||l.code,s,c,d);return Object.defineProperty(v,"cause",{__proto__:null,value:l,writable:!0,enumerable:!1,configurable:!0}),v.name=l.name,l.status!=null&&v.status==null&&(v.status=l.status),f&&Object.assign(v,f),v}constructor(l,o,s,c,d){super(l),Object.defineProperty(this,"message",{__proto__:null,value:l,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,o&&(this.code=o),s&&(this.config=s),c&&(this.request=c),d&&(this.response=d,this.status=d.status)}toJSON(){let l=this.config,o=l&&F.hasOwnProp(l,"redact")?l.redact:void 0,s=F.isArray(o)&&o.length>0?K1(l,o):F.toJSONObject(l);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:s,code:this.code,status:this.status}}};Yt.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";Yt.ERR_BAD_OPTION="ERR_BAD_OPTION";Yt.ECONNABORTED="ECONNABORTED";Yt.ETIMEDOUT="ETIMEDOUT";Yt.ECONNREFUSED="ECONNREFUSED";Yt.ERR_NETWORK="ERR_NETWORK";Yt.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";Yt.ERR_DEPRECATED="ERR_DEPRECATED";Yt.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";Yt.ERR_BAD_REQUEST="ERR_BAD_REQUEST";Yt.ERR_CANCELED="ERR_CANCELED";Yt.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";Yt.ERR_INVALID_URL="ERR_INVALID_URL";Yt.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var de=Yt,J1=null,Q0=100;function $d(r){return F.isPlainObject(r)||F.isArray(r)}function K0(r){return F.endsWith(r,"[]")?r.slice(0,-2):r}function xd(r,l,o){return r?r.concat(l).map(function(s,c){return s=K0(s),!o&&c?"["+s+"]":s}).join(o?".":""):l}function X1(r){return F.isArray(r)&&!r.some($d)}var Y1=F.toFlatObject(F,{},null,function(r){return/^is[A-Z]/.test(r)});function Z1(r,l,o){if(!F.isObject(r))throw new TypeError("target must be an object");l=l||new FormData,o=F.toFlatObject(o,{metaTokens:!0,dots:!1,indexes:!1},!1,function(y,z){return!F.isUndefined(z[y])});let s=o.metaTokens,c=o.visitor||O,d=o.dots,f=o.indexes,h=o.Blob||typeof Blob<"u"&&Blob,v=o.maxDepth===void 0?Q0:o.maxDepth,b=h&&F.isSpecCompliantForm(l),m=[];if(!F.isFunction(c))throw new TypeError("visitor must be a function");function w(y){if(y===null)return"";if(F.isDate(y))return y.toISOString();if(F.isBoolean(y))return y.toString();if(!b&&F.isBlob(y))throw new de("Blob is not supported. Use a Buffer instead.");if(F.isArrayBuffer(y)||F.isTypedArray(y)){if(b&&typeof h=="function")return new h([y]);throw new de("Blob is not supported. Use a Buffer instead.",de.ERR_NOT_SUPPORT)}return y}function k(y){if(y>v)throw new de("Object is too deeply nested ("+y+" levels). Max depth: "+v,de.ERR_FORM_DATA_DEPTH_EXCEEDED)}function A(y,z){if(v===1/0)return JSON.stringify(y);let M=[];return JSON.stringify(y,function(W,le){if(!F.isObject(le))return le;for(;M.length&&M[M.length-1]!==this;)M.pop();return M.push(le),k(z+M.length-1),le})}function O(y,z,M){let W=y;if(F.isReactNative(l)&&F.isReactNativeBlob(y))return l.append(xd(M,z,d),w(y)),!1;if(y&&!M&&typeof y=="object"){if(F.endsWith(z,"{}"))z=s?z:z.slice(0,-2),y=A(y,1);else if(F.isArray(y)&&X1(y)||(F.isFileList(y)||F.endsWith(z,"[]"))&&(W=F.toArray(y)))return z=K0(z),W.forEach(function(le,ee){!(F.isUndefined(le)||le===null)&&l.append(f===!0?xd([z],ee,d):f===null?z:z+"[]",w(le))}),!1}return $d(y)?!0:(l.append(xd(M,z,d),w(y)),!1)}let x=Object.assign(Y1,{defaultVisitor:O,convertValue:w,isVisitable:$d});function V(y,z,M=0){if(!F.isUndefined(y)){if(k(M),m.indexOf(y)!==-1)throw new Error("Circular reference detected in "+z.join("."));m.push(y),F.forEach(y,function(W,le){(!(F.isUndefined(W)||W===null)&&c.call(l,W,F.isString(le)?le.trim():le,z,x))===!0&&V(W,z?z.concat(le):[le],M+1)}),m.pop()}}if(!F.isObject(r))throw new TypeError("data must be an object");return V(r),l}var nu=Z1;function yg(r){let l={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(r).replace(/[!'()~]|%20/g,function(o){return l[o]})}function G0(r,l){this._pairs=[],r&&nu(r,this,l)}var J0=G0.prototype;J0.append=function(r,l){this._pairs.push([r,l])};J0.toString=function(r){let l=r?o=>r.call(this,o,yg):yg;return this._pairs.map(function(o){return l(o[0])+"="+l(o[1])},"").join("&")};var X0=G0;function e5(r){return encodeURIComponent(r).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function Y0(r,l,o){if(!l)return r;r=r||"";let s=F.isFunction(o)?{serialize:o}:o,c=F.getSafeProp(s,"encode")||e5,d=F.getSafeProp(s,"serialize"),f;if(d?f=d(l,s):f=F.isURLSearchParams(l)?l.toString():new X0(l,s).toString(c),f){let h=r.indexOf("#");h!==-1&&(r=r.slice(0,h)),r+=(r.indexOf("?")===-1?"?":"&")+f}return r}var t5=class{constructor(){this.handlers=[]}use(r,l,o){return this.handlers.push({fulfilled:r,rejected:l,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(r){this.handlers[r]&&(this.handlers[r]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(r){F.forEach(this.handlers,function(l){l!==null&&r(l)})}},kg=t5,rf={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0},r5=typeof URLSearchParams<"u"?URLSearchParams:X0,n5=typeof FormData<"u"?FormData:null,a5=typeof Blob<"u"?Blob:null,l5={isBrowser:!0,classes:{URLSearchParams:r5,FormData:n5,Blob:a5},protocols:["http","https","file","blob","url","data"]},Z0={};kk(Z0,{hasBrowserEnv:()=>nf,hasStandardBrowserEnv:()=>o5,hasStandardBrowserWebWorkerEnv:()=>i5,navigator:()=>Ud,origin:()=>s5});var nf=typeof window<"u"&&typeof document<"u",Ud=typeof navigator=="object"&&navigator||void 0,o5=nf&&(!Ud||["ReactNative","NativeScript","NS"].indexOf(Ud.product)<0),i5=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",s5=nf&&window.location.href||"http://localhost",Ut={...Z0,...l5};function u5(r,l){return nu(r,new Ut.classes.URLSearchParams,{visitor:function(o,s,c,d){return Ut.isNode&&F.isBuffer(o)?(this.append(s,o.toString("base64")),!1):d.defaultVisitor.apply(this,arguments)},...l})}var wg=Q0;function ev(r){if(r>wg)throw new de("FormData field is too deeply nested ("+r+" levels). Max depth: "+wg,de.ERR_FORM_DATA_DEPTH_EXCEEDED)}function c5(r){let l=[],o=/[^.[\]]+|\[([^.[\]]*)]/g,s;for(;(s=o.exec(r))!==null;)ev(l.length),l.push(s[0]==="[]"?"":s[1]||s[0]);return l}function d5(r){let l={},o=Object.keys(r),s,c=o.length,d;for(s=0;s<c;s++)d=o[s],l[d]=r[d];return l}function f5(r){function l(o,s,c,d){ev(d);let f=o[d++];if(f==="__proto__")return!0;let h=Number.isFinite(+f),v=d>=o.length;return f=!f&&F.isArray(c)?c.length:f,v?(F.hasOwnProp(c,f)?c[f]=F.isArray(c[f])?c[f].concat(s):[c[f],s]:c[f]=s,!h):((!F.hasOwnProp(c,f)||!F.isObject(c[f]))&&(c[f]=[]),l(o,s,c[f],d)&&F.isArray(c[f])&&(c[f]=d5(c[f])),!h)}if(F.isFormData(r)&&F.isFunction(r.entries)){let o={};return F.forEachEntry(r,(s,c)=>{l(c5(s),c,o,0)}),o}return null}var tv=f5,jl=(r,l)=>r!=null&&F.hasOwnProp(r,l)?r[l]:void 0;function p5(r,l,o){if(F.isString(r))try{return(l||JSON.parse)(r),F.trim(r)}catch(s){if(s.name!=="SyntaxError")throw s}return(o||JSON.stringify)(r)}var af={transitional:rf,adapter:["xhr","http","fetch"],transformRequest:[function(r,l){let o=l.getContentType()||"",s=o.indexOf("application/json")>-1,c=F.isObject(r);if(c&&F.isHTMLForm(r)&&(r=new FormData(r)),F.isFormData(r))return s?JSON.stringify(tv(r)):r;if(F.isArrayBuffer(r)||F.isBuffer(r)||F.isStream(r)||F.isFile(r)||F.isBlob(r)||F.isReadableStream(r))return r;if(F.isArrayBufferView(r))return r.buffer;if(F.isURLSearchParams(r))return l.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),r.toString();let d;if(c){let f=jl(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return u5(r,f).toString();if((d=F.isFileList(r))||o.indexOf("multipart/form-data")>-1){let h=jl(this,"env"),v=h&&h.FormData;return nu(d?{"files[]":r}:r,v&&new v,f)}}return c||s?(l.setContentType("application/json",!1),p5(r)):r}],transformResponse:[function(r){let l=jl(this,"transitional")||af.transitional,o=l&&l.forcedJSONParsing,s=jl(this,"responseType"),c=s==="json";if(F.isResponse(r)||F.isReadableStream(r))return r;if(r&&F.isString(r)&&(o&&!s||c)){let d=!(l&&l.silentJSONParsing)&&c;try{return JSON.parse(r,jl(this,"parseReviver"))}catch(f){if(d)throw f.name==="SyntaxError"?de.from(f,de.ERR_BAD_RESPONSE,this,null,jl(this,"response")):f}}return r}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:Ut.classes.FormData,Blob:Ut.classes.Blob},validateStatus:function(r){return r>=200&&r<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};F.forEach(["delete","get","head","post","put","patch","query"],r=>{af.headers[r]={}});var lf=af;function Ed(r,l){let o=this||lf,s=l||o,c=wr.from(s.headers),d=s.data;return F.forEach(r,function(f){d=f.call(o,d,c.normalize(),l?l.status:void 0)}),c.normalize(),d}function rv(r){return!!(r&&r.__CANCEL__)}var h5=class extends de{constructor(r,l,o){super(r??"canceled",de.ERR_CANCELED,l,o),this.name="CanceledError",this.__CANCEL__=!0}},di=h5;function nv(r,l,o){let s=o.config.validateStatus;!o.status||!s||s(o.status)?r(o):l(new de("Request failed with status code "+o.status,o.status>=400&&o.status<500?de.ERR_BAD_REQUEST:de.ERR_BAD_RESPONSE,o.config,o.request,o))}function m5(r){let l=/^([-+\w]{1,25}):(?:\/\/)?/.exec(r);return l&&l[1]||""}function g5(r,l){r=r||10;let o=new Array(r),s=new Array(r),c=0,d=0,f;return l=l!==void 0?l:1e3,function(h){let v=Date.now(),b=s[d];f||(f=v),o[c]=h,s[c]=v;let m=d,w=0;for(;m!==c;)w+=o[m++],m=m%r;if(c=(c+1)%r,c===d&&(d=(d+1)%r),v-f<l)return;let k=b&&v-b;return k?Math.round(w*1e3/k):void 0}}var v5=g5;function b5(r,l){let o=0,s=1e3/l,c,d,f=(h,v=Date.now())=>{o=v,c=null,d&&(clearTimeout(d),d=null),r(...h)};return[(...h)=>{let v=Date.now(),b=v-o;b>=s?f(h,v):(c=h,d||(d=setTimeout(()=>{d=null,f(c)},s-b)))},()=>c&&f(c)]}var y5=b5,Ws=(r,l,o=3)=>{let s=0,c=v5(50,250);return y5(d=>{if(!d||typeof d.loaded!="number")return;let f=d.loaded,h=d.lengthComputable?d.total:void 0,v=Math.max(0,h!=null?Math.min(f,h):f),b=Math.max(0,v-s),m=c(b);s=Math.max(s,v);let w={loaded:v,total:h,progress:h?v/h:void 0,bytes:b,rate:m||void 0,estimated:m&&h?(h-v)/m:void 0,event:d,lengthComputable:h!=null,[l?"download":"upload"]:!0};r(w)},o)},xg=(r,l)=>{let o=r!=null;return[s=>l[0]({lengthComputable:o,total:r,loaded:s}),l[1]]},Eg=(r,l=F.asap)=>(...o)=>l(()=>r(...o)),k5=Ut.hasStandardBrowserEnv?((r,l)=>o=>(o=new URL(o,Ut.origin),r.protocol===o.protocol&&r.host===o.host&&(l||r.port===o.port)))(new URL(Ut.origin),Ut.navigator&&/(msie|trident)/i.test(Ut.navigator.userAgent)):()=>!0,w5=Ut.hasStandardBrowserEnv?{write(r,l,o,s,c,d,f){if(typeof document>"u")return;let h=[`${r}=${encodeURIComponent(l)}`];F.isNumber(o)&&h.push(`expires=${new Date(o).toUTCString()}`),F.isString(s)&&h.push(`path=${s}`),F.isString(c)&&h.push(`domain=${c}`),d===!0&&h.push("secure"),F.isString(f)&&h.push(`SameSite=${f}`),document.cookie=h.join("; ")},read(r){if(typeof document>"u")return null;let l=document.cookie.split(";");for(let o=0;o<l.length;o++){let s=l[o].replace(/^\s+/,""),c=s.indexOf("=");if(c!==-1&&s.slice(0,c)===r)try{return decodeURIComponent(s.slice(c+1))}catch{return s.slice(c+1)}}return null},remove(r){this.write(r,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function x5(r){return typeof r!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(r)}function E5(r,l){if(!l)return r;let o=r.length;for(;o>0&&r.charCodeAt(o-1)===47;)o--;return r.slice(0,o)+"/"+l.replace(/^\/+/,"")}var C5=/^https?:(?!\/\/)/i,S5=/[\t\n\r]/g;function F5(r){let l=0;for(;l<r.length&&r.charCodeAt(l)<=32;)l++;return r.slice(l)}function D5(r){return F5(r).replace(S5,"")}function A5(r){return r&&r.replace(/(^|&)([^=&]*=)?[^&]+/g,(l,o,s="")=>`${o}${s}${Vs}`)}function B5(r){let l=r.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Vs}@`),o=l.indexOf("#"),s=(o===-1?l:l.slice(0,o)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Vs}`);return o===-1?s:`${s}#${A5(l.slice(o+1))}`}function Cg(r,l){if(typeof r=="string"){let o=D5(r);if(C5.test(o))throw new de(`Invalid URL ${JSON.stringify(B5(o))}: missing "//" after protocol`,de.ERR_INVALID_URL,l)}}function av(r,l,o,s){Cg(l,s);let c=!x5(l);return r&&(c||o===!1)?(Cg(r,s),E5(r,l)):l}var Sg=r=>r instanceof wr?{...r}:r,N5=r=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(r).concat(Object.getOwnPropertySymbols(r).filter(l=>Object.getOwnPropertyDescriptor(r,l).enumerable)):Object.keys(r);function Ua(r,l){r=r||{},l=l||{};let o=Object.create(null);Object.defineProperty(o,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function s(m,w,k,A){return F.isPlainObject(m)&&F.isPlainObject(w)?F.merge.call({caseless:A},m,w):F.isPlainObject(w)?F.merge({},w):F.isArray(w)?w.slice():w}function c(m,w,k,A){if(F.isUndefined(w)){if(!F.isUndefined(m))return s(void 0,m,k,A)}else return s(m,w,k,A)}function d(m,w){if(!F.isUndefined(w))return s(void 0,w)}function f(m,w){if(F.isUndefined(w)){if(!F.isUndefined(m))return s(void 0,m)}else return s(void 0,w)}function h(m){let w=F.hasOwnProp(l,"transitional")?l.transitional:void 0;if(!F.isUndefined(w))if(F.isPlainObject(w)){if(F.hasOwnProp(w,m))return w[m]}else return;let k=F.hasOwnProp(r,"transitional")?r.transitional:void 0;if(F.isPlainObject(k)&&F.hasOwnProp(k,m))return k[m]}function v(m,w,k){if(F.hasOwnProp(l,k))return s(m,w);if(F.hasOwnProp(r,k))return s(void 0,m)}let b={url:d,method:d,data:d,baseURL:f,transformRequest:f,transformResponse:f,paramsSerializer:f,timeout:f,timeoutMessage:f,withCredentials:f,withXSRFToken:f,adapter:f,responseType:f,xsrfCookieName:f,xsrfHeaderName:f,onUploadProgress:f,onDownloadProgress:f,decompress:f,maxContentLength:f,maxBodyLength:f,beforeRedirect:f,transport:f,httpAgent:f,httpsAgent:f,cancelToken:f,socketPath:f,allowedSocketPaths:f,responseEncoding:f,validateStatus:v,headers:(m,w,k)=>c(Sg(m),Sg(w),k,!0)};return F.forEach(N5({...r,...l}),function(m){if(m==="__proto__"||m==="constructor"||m==="prototype")return;let w=F.hasOwnProp(b,m)?b[m]:c,k=F.hasOwnProp(r,m)?r[m]:void 0,A=F.hasOwnProp(l,m)?l[m]:void 0,O=w(k,A,m);F.isUndefined(O)&&w!==v||(o[m]=O)}),F.hasOwnProp(l,"validateStatus")&&F.isUndefined(l.validateStatus)&&h("validateStatusUndefinedResolves")===!1&&(F.hasOwnProp(r,"validateStatus")?o.validateStatus=s(void 0,r.validateStatus):delete o.validateStatus),o}var _5=["content-type","content-length"];function R5(r,l,o){if(o!=="content-only"){r.set(l);return}Object.entries(l||{}).forEach(([s,c])=>{_5.includes(s.toLowerCase())&&r.set(s,c)})}var j5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(l,o)=>String.fromCharCode(parseInt(o,16)));function O5(r){let l=Ua({},r),o=k=>F.hasOwnProp(l,k)?l[k]:void 0,s=o("data"),c=o("withXSRFToken"),d=o("xsrfHeaderName"),f=o("xsrfCookieName"),h=o("headers"),v=o("auth"),b=o("baseURL"),m=o("allowAbsoluteUrls"),w=o("url");if(l.headers=h=wr.from(h),l.url=Y0(av(b,w,m,l),o("params"),o("paramsSerializer")),v){let k=F.getSafeProp(v,"username")||"",A=F.getSafeProp(v,"password")||"";try{h.set("Authorization","Basic "+btoa(k+":"+(A?j5(A):"")))}catch(O){throw de.from(O,de.ERR_BAD_OPTION_VALUE,r)}}if(F.isFormData(s)&&(Ut.hasStandardBrowserEnv||Ut.hasStandardBrowserWebWorkerEnv||F.isReactNative(s)?h.setContentType(void 0):F.isFunction(s.getHeaders)&&R5(h,s.getHeaders(),o("formDataHeaderPolicy"))),Ut.hasStandardBrowserEnv&&(F.isFunction(c)&&(c=c(l)),c===!0||c==null&&k5(l.url))){let k=d&&f&&w5.read(f);k&&h.set(d,k)}return l}var lv=O5,T5=typeof XMLHttpRequest<"u",P5=T5&&function(r){return new Promise(function(l,o){let s=lv(r),c=s.data,d=wr.from(s.headers).normalize(),{responseType:f,onUploadProgress:h,onDownloadProgress:v}=s,b,m,w,k,A;function O(){k&&k(),A&&A(),s.cancelToken&&s.cancelToken.unsubscribe(b),s.signal&&s.signal.removeEventListener("abort",b)}let x=new XMLHttpRequest;x.open(s.method.toUpperCase(),s.url,!0),x.timeout=s.timeout;function V(){if(!x)return;let z=wr.from("getAllResponseHeaders"in x&&x.getAllResponseHeaders()),M={data:!f||f==="text"||f==="json"?x.responseText:x.response,status:x.status,statusText:x.statusText,headers:z,config:r,request:x};nv(function(W){l(W),O()},function(W){o(W),O()},M),x=null}"onloadend"in x?x.onloadend=V:x.onreadystatechange=function(){!x||x.readyState!==4||x.status===0&&!(x.responseURL&&x.responseURL.startsWith("file:"))||setTimeout(V)},x.onabort=function(){x&&(o(new de("Request aborted",de.ECONNABORTED,r,x)),O(),x=null)},x.onerror=function(z){let M=z&&z.message?z.message:"Network Error",W=new de(M,de.ERR_NETWORK,r,x);W.event=z||null,o(W),O(),x=null},x.ontimeout=function(){let z=s.timeout?"timeout of "+s.timeout+"ms exceeded":"timeout exceeded",M=s.transitional||rf;s.timeoutErrorMessage&&(z=s.timeoutErrorMessage),o(new de(z,M.clarifyTimeoutError?de.ETIMEDOUT:de.ECONNABORTED,r,x)),O(),x=null},c===void 0&&d.setContentType(null),"setRequestHeader"in x&&F.forEach(V0(d),function(z,M){x.setRequestHeader(M,z)}),F.isUndefined(s.withCredentials)||(x.withCredentials=!!s.withCredentials),f&&f!=="json"&&(x.responseType=s.responseType),v&&([w,A]=Ws(v,!0),x.addEventListener("progress",w)),h&&x.upload&&([m,k]=Ws(h),x.upload.addEventListener("progress",m),x.upload.addEventListener("loadend",k)),(s.cancelToken||s.signal)&&(b=z=>{x&&(o(!z||z.type?new di(null,r,x):z),x.abort(),O(),x=null)},s.cancelToken&&s.cancelToken.subscribe(b),s.signal&&(s.signal.aborted?b():s.signal.addEventListener("abort",b)));let y=m5(s.url);if(y&&!Ut.protocols.includes(y)){o(new de("Unsupported protocol "+y+":",de.ERR_BAD_REQUEST,r)),O();return}x.send(c||null)})},z5=(r,l)=>{if(r=r?r.filter(Boolean):[],!l&&!r.length)return;let o=new AbortController,s=!1,c=function(v){if(!s){s=!0,f();let b=v instanceof Error?v:this.reason;o.abort(b instanceof de?b:new di(b instanceof Error?b.message:b))}},d=l&&setTimeout(()=>{d=null,c(new de(`timeout of ${l}ms exceeded`,de.ETIMEDOUT))},l),f=()=>{r&&(d&&clearTimeout(d),d=null,r.forEach(v=>{v.unsubscribe?v.unsubscribe(c):v.removeEventListener("abort",c)}),r=null)};r.forEach(v=>{if(!s){if(v.aborted){c.call(v);return}v.addEventListener("abort",c,{once:!0})}});let{signal:h}=o;return h.unsubscribe=()=>F.asap(f),h},L5=z5,I5=function*(r,l){let o=r.byteLength;if(o<l){yield r;return}let s=0,c;for(;s<o;)c=s+l,yield r.slice(s,c),s=c},M5=async function*(r,l){for await(let o of $5(r))yield*I5(o,l)},$5=async function*(r){if(r[Symbol.asyncIterator]){yield*r;return}let l=r.getReader();try{for(;;){let{done:o,value:s}=await l.read();if(o)break;yield s}}finally{await l.cancel()}},Fg=(r,l,o,s)=>{let c=M5(r,l),d=0,f,h=v=>{f||(f=!0,s&&s(v))};return new ReadableStream({async pull(v){try{let{done:b,value:m}=await c.next();if(b){h(),v.close();return}let w=m.byteLength;if(o){let k=d+=w;o(k)}v.enqueue(new Uint8Array(m))}catch(b){throw h(b),b}},cancel(v){return h(v),c.return()}},{highWaterMark:2})},Dg=r=>r>=48&&r<=57||r>=65&&r<=70||r>=97&&r<=102,ov=(r,l,o)=>l+2<o&&Dg(r.charCodeAt(l+1))&&Dg(r.charCodeAt(l+2)),Ag=r=>r<=57?r-48:(r&223)-55,U5=r=>r>=65&&r<=90||r>=97&&r<=122||r>=48&&r<=57||r===43||r===47||r===45||r===95,q5=r=>r===9||r===10||r===12||r===13||r===32,H5=r=>{let l=Math.floor(r/4),o=r%4;return l*3+(o===2?1:o===3?2:0)},V5=r=>{let l=r.length,o=0;return l>0&&r.charCodeAt(l-1)===61&&(o++,l>1&&r.charCodeAt(l-2)===61&&o++),Math.floor((l-o)*3/4)},W5=r=>{let l=r.length,o=0,s=0,c=!1;for(let d=0;d<l;d++){let f=r.charCodeAt(d);if(f===37&&ov(r,d,l)&&(f=Ag(r.charCodeAt(d+1))*16+Ag(r.charCodeAt(d+2)),d+=2),!q5(f)){if(f===61){s++;continue}if(!U5(f)||s>0){c=!0;continue}o++}}return c||s>2||s>0&&(o+s)%4!==0||o%4===1?V5(r):H5(o)},Q5=(r,l)=>{if(!r||typeof r!="string"||!r.startsWith("data:"))return 0;let o=r.indexOf(",");if(o<0)return 0;let s=r.slice(5,o),c=r.slice(o+1);if(/;base64/i.test(s))return l(c);let d=0;for(let f=0,h=c.length;f<h;f++){let v=c.charCodeAt(f);if(v===37&&ov(c,f,h))d+=1,f+=2;else if(v<128)d+=1;else if(v<2048)d+=2;else if(v>=55296&&v<=56319&&f+1<h){let b=c.charCodeAt(f+1);b>=56320&&b<=57343?(d+=4,f++):d+=3}else d+=3}return d};function K5(r){let l=typeof r=="string"?r.indexOf("#"):-1;return Q5(l===-1?r:r.slice(0,l),W5)}var of="1.19.0",Bg=64*1024,{isFunction:Ns}=F,G5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(l,o)=>String.fromCharCode(parseInt(o,16))),Ng=r=>{if(!F.isString(r))return r;try{return decodeURIComponent(r)}catch{return r}},_g=(r,...l)=>{try{return!!r(...l)}catch{return!1}},J5=r=>{let l=r.indexOf("://"),o=r;return l!==-1&&(o=o.slice(l+3)),o.includes("@")||o.includes(":")},X5=r=>{let l=F.global!==void 0&&F.global!==null?F.global:globalThis,{ReadableStream:o,TextEncoder:s}=l;r=F.merge.call({skipUndefined:!0},{Request:l.Request,Response:l.Response},r);let{fetch:c,Request:d,Response:f}=r,h=c?Ns(c):typeof fetch=="function",v=Ns(d),b=Ns(f);if(!h)return!1;let m=h&&Ns(o),w=h&&(typeof s=="function"?(y=>z=>y.encode(z))(new s):async y=>new Uint8Array(await new d(y).arrayBuffer())),k=v&&m&&_g(()=>{let y=!1,z=new d(Ut.origin,{body:new o,method:"POST",get duplex(){return y=!0,"half"}}),M=z.headers.has("Content-Type");return z.body!=null&&z.body.cancel(),y&&!M}),A=b&&m&&_g(()=>F.isReadableStream(new f("").body)),O={stream:A&&(y=>y.body)};h&&["text","arrayBuffer","blob","formData","stream"].forEach(y=>{!O[y]&&(O[y]=(z,M)=>{let W=z&&z[y];if(W)return W.call(z);throw new de(`Response type '${y}' is not supported`,de.ERR_NOT_SUPPORT,M)})});let x=async y=>{if(y==null)return 0;if(F.isBlob(y))return y.size;if(F.isSpecCompliantForm(y))return(await new d(Ut.origin,{method:"POST",body:y}).arrayBuffer()).byteLength;if(F.isArrayBufferView(y)||F.isArrayBuffer(y))return y.byteLength;if(F.isURLSearchParams(y)&&(y=y+""),F.isString(y))return(await w(y)).byteLength},V=async(y,z)=>F.toFiniteNumber(y.getContentLength())??x(z);return async y=>{let{url:z,method:M,data:W,signal:le,cancelToken:ee,timeout:J,onDownloadProgress:Q,onUploadProgress:ge,responseType:be,headers:_e,withCredentials:Re="same-origin",fetchOptions:G,maxContentLength:pe,maxBodyLength:xe}=lv(y),R=F.isNumber(pe)&&pe>-1,q=F.isNumber(xe)&&xe>-1,B=X=>F.hasOwnProp(y,X)?y[X]:void 0,fe=c||fetch;be=be?(be+"").toLowerCase():"text";let ve=L5([le,ee&&ee.toAbortSignal()],J),ae=null,C=ve&&ve.unsubscribe&&(()=>{ve.unsubscribe()}),T,$=null,Z=()=>new de("Request body larger than maxBodyLength limit",de.ERR_BAD_REQUEST,y,ae);try{let X,Y=B("auth");if(Y){let te=F.getSafeProp(Y,"username")||"",Ge=F.getSafeProp(Y,"password")||"";X={username:te,password:Ge}}if(J5(z)){let te=new URL(z,Ut.origin);if(!X&&(te.username||te.password)){let Ge=Ng(te.username),nt=Ng(te.password);X={username:Ge,password:nt}}(te.username||te.password)&&(te.username="",te.password="",z=te.href)}if(X&&(_e.delete("authorization"),_e.set("Authorization","Basic "+btoa(G5((X.username||"")+":"+(X.password||""))))),R&&typeof z=="string"&&z.startsWith("data:")&&K5(z)>pe)throw new de("maxContentLength size of "+pe+" exceeded",de.ERR_BAD_RESPONSE,y,ae);if(q&&M!=="get"&&M!=="head"){let te=await x(W);if(typeof te=="number"&&isFinite(te)&&(T=te,te>xe))throw Z()}let Se=q&&(F.isReadableStream(W)||F.isStream(W)),He=(te,Ge,nt)=>Fg(te,Bg,Je=>{if(q&&Je>xe)throw $=Z();Ge&&Ge(Je)},nt);if(k&&M!=="get"&&M!=="head"&&(ge||Se)){if(T=T??await V(_e,W),T!==0||Se){let te=new d(z,{method:"POST",body:W,duplex:"half"}),Ge;if(F.isFormData(W)&&(Ge=te.headers.get("content-type"))&&_e.setContentType(Ge),te.body){let[nt,Je]=ge&&xg(T,Ws(Eg(ge)))||[];W=He(te.body,nt,Je)}}}else if(Se&&!v&&m&&M!=="get"&&M!=="head")W=He(W);else if(Se&&v&&!k&&M!=="get"&&M!=="head")throw new de("Stream request bodies are not supported by the current fetch implementation",de.ERR_NOT_SUPPORT,y,ae);F.isString(Re)||(Re=Re?"include":"omit");let Me=v&&"credentials"in d.prototype;if(F.isFormData(W)){let te=_e.getContentType();te&&/^multipart\/form-data/i.test(te)&&!/boundary=/i.test(te)&&_e.delete("content-type")}_e.set("User-Agent","axios/"+of,!1);let tt={...G,signal:ve,method:M.toUpperCase(),headers:V0(_e.normalize()),body:W,duplex:"half",credentials:Me?Re:void 0};ae=v&&new d(z,tt);let Ve=await(v?fe(ae,G):fe(z,tt)),xr=wr.from(Ve.headers);if(R){let te=F.toFiniteNumber(xr.getContentLength());if(te!=null&&te>pe)throw new de("maxContentLength size of "+pe+" exceeded",de.ERR_BAD_RESPONSE,y,ae)}let yt=A&&(be==="stream"||be==="response");if(A&&Ve.body&&(Q||R||yt&&C)){let te={};["status","statusText","headers"].forEach(Pt=>{te[Pt]=Ve[Pt]});let Ge=F.toFiniteNumber(xr.getContentLength()),[nt,Je]=Q&&xg(Ge,Ws(Eg(Q),!0))||[],jr=0,ut=Pt=>{if(R&&(jr=Pt,jr>pe))throw new de("maxContentLength size of "+pe+" exceeded",de.ERR_BAD_RESPONSE,y,ae);nt&&nt(Pt)};Ve=new f(Fg(Ve.body,Bg,ut,()=>{Je&&Je(),C&&C()}),te)}be=be||"text";let rt=await O[F.findKey(O,be)||"text"](Ve,y);if(R&&!A&&!yt){let te;if(rt!=null&&(typeof rt.byteLength=="number"?te=rt.byteLength:typeof rt.size=="number"?te=rt.size:typeof rt=="string"&&(te=typeof s=="function"?new s().encode(rt).byteLength:rt.length)),typeof te=="number"&&te>pe)throw new de("maxContentLength size of "+pe+" exceeded",de.ERR_BAD_RESPONSE,y,ae)}return!yt&&C&&C(),await new Promise((te,Ge)=>{nv(te,Ge,{data:rt,headers:wr.from(Ve.headers),status:Ve.status,statusText:Ve.statusText,config:y,request:ae})})}catch(X){if(C&&C(),ve&&ve.aborted&&ve.reason instanceof de){let Y=ve.reason;throw Y.config=y,ae&&(Y.request=ae),X!==Y&&Object.defineProperty(Y,"cause",{__proto__:null,value:X,writable:!0,enumerable:!1,configurable:!0}),Y}if($)throw ae&&!$.request&&($.request=ae),$;if(X instanceof de)throw ae&&!X.request&&(X.request=ae),X;if(X&&X.name==="TypeError"&&/Load failed|fetch/i.test(X.message)){let Y=new de("Network Error",de.ERR_NETWORK,y,ae,X&&X.response);throw Object.defineProperty(Y,"cause",{__proto__:null,value:X.cause||X,writable:!0,enumerable:!1,configurable:!0}),Y}throw de.from(X,X&&X.code,y,ae,X&&X.response)}}},Y5=new Map,iv=r=>{let l=r&&r.env||{},{fetch:o,Request:s,Response:c}=l,d=[s,c,o],f=d.length,h=f,v,b,m=Y5;for(;h--;)v=d[h],b=m.get(v),b===void 0&&m.set(v,b=h?new Map:X5(l)),m=b;return b};iv();var sf={http:J1,xhr:P5,fetch:{get:iv}};F.forEach(sf,(r,l)=>{if(r){try{Object.defineProperty(r,"name",{__proto__:null,value:l})}catch{}Object.defineProperty(r,"adapterName",{__proto__:null,value:l})}});var Rg=r=>`- ${r}`,Z5=r=>F.isFunction(r)||r===null||r===!1;function ex(r,l){r=F.isArray(r)?r:[r];let{length:o}=r,s,c,d={};for(let f=0;f<o;f++){s=r[f];let h;if(c=s,!Z5(s)&&(c=sf[(h=String(s)).toLowerCase()],c===void 0))throw new de(`Unknown adapter '${h}'`);if(c&&(F.isFunction(c)||(c=c.get(l))))break;d[h||"#"+f]=c}if(!c){let f=Object.entries(d).map(([v,b])=>`adapter ${v} `+(b===!1?"is not supported by the environment":"is not available in the build")),h=o?f.length>1?`since :
`+f.map(Rg).join(`
`):" "+Rg(f[0]):"as no adapter specified";throw new de("There is no suitable adapter to dispatch the request "+h,de.ERR_NOT_SUPPORT)}return c}var sv={getAdapter:ex,adapters:sf};function Cd(r){if(r.cancelToken&&r.cancelToken.throwIfRequested(),r.signal&&r.signal.aborted)throw new di(null,r)}function Sd(r){return Cd(r),r.headers=wr.from(r.headers),r.data=Ed.call(r,r.transformRequest),["post","put","patch"].indexOf(r.method)!==-1&&r.headers.setContentType("application/x-www-form-urlencoded",!1),sv.getAdapter(r.adapter||lf.adapter,r)(r).then(function(l){Cd(r),r.response=l;try{l.data=Ed.call(r,r.transformResponse,l)}finally{delete r.response}return l.headers=wr.from(l.headers),l},function(l){if(!rv(l)&&(Cd(r),l&&l.response)){r.response=l.response;try{l.response.data=Ed.call(r,r.transformResponse,l.response)}finally{delete r.response}l.response.headers=wr.from(l.response.headers)}return Promise.reject(l)})}var au={};["object","boolean","number","function","string","symbol"].forEach((r,l)=>{au[r]=function(o){return typeof o===r||"a"+(l<1?"n ":" ")+r}});var jg={};au.transitional=function(r,l,o){function s(c,d){return"[Axios v"+of+"] Transitional option '"+c+"'"+d+(o?". "+o:"")}return(c,d,f)=>{if(r===!1)throw new de(s(d," has been removed"+(l?" in "+l:"")),de.ERR_DEPRECATED);return l&&!jg[d]&&(jg[d]=!0,console.warn(s(d," has been deprecated since v"+l+" and will be removed in the near future"))),r?r(c,d,f):!0}};au.spelling=function(r){return(l,o)=>(console.warn(`${o} is likely a misspelling of ${r}`),!0)};function tx(r,l,o){if(typeof r!="object"||r===null)throw new de("options must be an object",de.ERR_BAD_OPTION_VALUE);let s=Object.keys(r),c=s.length;for(;c-- >0;){let d=s[c],f=Object.prototype.hasOwnProperty.call(l,d)?l[d]:void 0;if(f){let h=r[d],v=h===void 0||f(h,d,r);if(v!==!0)throw new de("option "+d+" must be "+v,de.ERR_BAD_OPTION_VALUE);continue}if(o!==!0)throw new de("Unknown option "+d,de.ERR_BAD_OPTION)}}var zs={assertOptions:tx,validators:au},Vt=zs.validators,Qs=class{constructor(r){this.defaults=r||{},this.interceptors={request:new kg,response:new kg}}async request(r,l){try{return await this._request(r,l)}catch(o){if(o instanceof Error){let s={};Error.captureStackTrace?Error.captureStackTrace(s):s=new Error;let c=(()=>{if(!s.stack)return"";let d=s.stack.indexOf(`
`);return d===-1?"":s.stack.slice(d+1)})();try{if(!o.stack)o.stack=c;else if(c){let d=c.indexOf(`
`),f=d===-1?-1:c.indexOf(`
`,d+1),h=f===-1?"":c.slice(f+1);String(o.stack).endsWith(h)||(o.stack+=`
`+c)}}catch{}}throw o}}_request(r,l){typeof r=="string"?(l=l||{},l.url=r):l=r||{},l=Ua(this.defaults,l);let{transitional:o,paramsSerializer:s,headers:c}=l;o!==void 0&&zs.assertOptions(o,{silentJSONParsing:Vt.transitional(Vt.boolean),forcedJSONParsing:Vt.transitional(Vt.boolean),clarifyTimeoutError:Vt.transitional(Vt.boolean),legacyInterceptorReqResOrdering:Vt.transitional(Vt.boolean),advertiseZstdAcceptEncoding:Vt.transitional(Vt.boolean),validateStatusUndefinedResolves:Vt.transitional(Vt.boolean)},!1),s!=null&&(F.isFunction(s)?l.paramsSerializer={serialize:s}:zs.assertOptions(s,{encode:Vt.function,serialize:Vt.function},!0)),l.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?l.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:l.allowAbsoluteUrls=!0),zs.assertOptions(l,{baseUrl:Vt.spelling("baseURL"),withXsrfToken:Vt.spelling("withXSRFToken")},!0),l.method=(l.method||this.defaults.method||"get").toLowerCase();let d=c&&F.merge(c.common,c[l.method]);c&&F.forEach(["delete","get","head","post","put","patch","query","common"],A=>{delete c[A]}),l.headers=wr.concat(d,c);let f=[],h=!0;this.interceptors.request.forEach(function(A){if(typeof A.runWhen=="function"&&A.runWhen(l)===!1)return;h=h&&A.synchronous;let O=l.transitional||rf;O&&O.legacyInterceptorReqResOrdering?f.unshift(A.fulfilled,A.rejected):f.push(A.fulfilled,A.rejected)});let v=[];this.interceptors.response.forEach(function(A){v.push(A.fulfilled,A.rejected)});let b,m=0,w;if(!h){let A=[Sd.bind(this),void 0];for(A.unshift(...f),A.push(...v),w=A.length,b=Promise.resolve(l);m<w;)b=b.then(A[m++],A[m++]);return b}w=f.length;let k=l;for(;m<w;){let A=f[m++],O=f[m++];try{k=A?A(k):k}catch(x){if(!O){b=Promise.reject(x);break}try{let V=O.call(this,x);F.isThenable(V)&&(b=Promise.resolve(V).then(()=>Sd.call(this,k)))}catch(V){b=Promise.reject(V)}break}}if(!b)try{b=Sd.call(this,k)}catch(A){b=Promise.reject(A)}for(m=0,w=v.length;m<w;)b=b.then(v[m++],v[m++]);return b}getUri(r){r=Ua(this.defaults,r);let l=av(r.baseURL,r.url,r.allowAbsoluteUrls,r);return Y0(l,r.params,r.paramsSerializer)}};F.forEach(["delete","get","head","options"],function(r){Qs.prototype[r]=function(l,o){return this.request(Ua(o||{},{method:r,url:l,data:o&&F.hasOwnProp(o,"data")?o.data:void 0}))}});F.forEach(["post","put","patch","query"],function(r){function l(o){return function(s,c,d){return this.request(Ua(d||{},{method:r,headers:o?{"Content-Type":"multipart/form-data"}:{},url:s,data:c}))}}Qs.prototype[r]=l(),r!=="query"&&(Qs.prototype[r+"Form"]=l(!0))});var Ls=Qs,rx=class uv{constructor(l){if(typeof l!="function")throw new TypeError("executor must be a function.");let o;this.promise=new Promise(function(c){o=c});let s=this;this.promise.then(c=>{if(!s._listeners)return;let d=s._listeners.length;for(;d-- >0;)s._listeners[d](c);s._listeners=null}),this.promise.then=c=>{let d,f=new Promise(h=>{s.subscribe(h),d=h}).then(c);return f.cancel=function(){s.unsubscribe(d)},f},l(function(c,d,f){s.reason||(s.reason=new di(c,d,f),o(s.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(l){if(this.reason){l(this.reason);return}this._listeners?this._listeners.push(l):this._listeners=[l]}unsubscribe(l){if(!this._listeners)return;let o=this._listeners.indexOf(l);o!==-1&&this._listeners.splice(o,1)}toAbortSignal(){let l=new AbortController,o=s=>{l.abort(s)};return this.subscribe(o),l.signal.unsubscribe=()=>this.unsubscribe(o),l.signal}static source(){let l;return{token:new uv(function(o){l=o}),cancel:l}}},nx=rx;function ax(r){return function(l){return r.apply(null,l)}}function lx(r){return F.isObject(r)&&r.isAxiosError===!0}var qd={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(qd).forEach(([r,l])=>{qd[l]=r});var ox=qd;function cv(r){let l=new Ls(r),o=P0(Ls.prototype.request,l);return F.extend(o,Ls.prototype,l,{allOwnKeys:!0}),F.extend(o,l,null,{allOwnKeys:!0}),o.create=function(s){return cv(Ua(r,s))},o}var At=cv(lf);At.Axios=Ls;At.CanceledError=di;At.CancelToken=nx;At.isCancel=rv;At.VERSION=of;At.toFormData=nu;At.AxiosError=de;At.Cancel=At.CanceledError;At.all=function(r){return Promise.all(r)};At.spread=ax;At.isAxiosError=lx;At.mergeConfig=Ua;At.AxiosHeaders=wr;At.formToJSON=r=>tv(F.isHTMLForm(r)?new FormData(r):r);At.getAdapter=sv.getAdapter;At.HttpStatusCode=ox;At.default=At;var dv=At,{Axios:JE,AxiosError:XE,CanceledError:YE,isCancel:ZE,CancelToken:e7,VERSION:t7,all:r7,Cancel:n7,isAxiosError:a7,spread:l7,toFormData:o7,AxiosHeaders:i7,HttpStatusCode:s7,formToJSON:u7,getAdapter:c7,mergeConfig:d7,create:f7}=dv,Bn=dv.create({baseURL:"/",withCredentials:!0,timeout:2e4});Bn.interceptors.request.use(r=>{let l=new URL(r.url??"",window.location.origin);if(l.origin!==window.location.origin||!l.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("盘点接口地址无效");return r});Bn.interceptors.response.use(r=>r,r=>{var l,o,s,c;return(((l=r==null?void 0:r.response)==null?void 0:l.status)===401||((o=r==null?void 0:r.response)==null?void 0:o.status)===403&&((s=r==null?void 0:r.config)==null?void 0:s.method)==="get")&&(String((c=r==null?void 0:r.config)==null?void 0:c.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:r.response.status}))),Promise.reject(r)});function Wl(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let r=crypto.getRandomValues(new Uint8Array(16));r[6]=r[6]&15|64,r[8]=r[8]&63|128;let l=Array.from(r,o=>o.toString(16).padStart(2,"0")).join("");return[l.slice(0,8),l.slice(8,12),l.slice(12,16),l.slice(16,20),l.slice(20)].join("-")}var ix=["A楼","B楼","C楼","D楼","E楼","H楼"],lu=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],ou=["电气","暖通","弱电","消防","EHS","土建"];function sx(r){let l=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[],o=s=>({安全:"EHS",安全与环境:"EHS",供配电:"电气"})[s]||s;return ou.filter(s=>l.some(c=>typeof c=="string"&&o(c.trim().toUpperCase())===s))}function fv(r){return r==="building_admin"||r==="professional_engineer"?lu:r==="inventory_admin"||r==="purchase_applicant"?ix:null}function ux(r,l,o){let s=fv(r);return s?s.includes(l)?o===void 0?!0:Array.isArray(o)&&o.length>0&&o.length<=s.length&&o[0]===l&&new Set(o).size===o.length&&o.every(c=>s.includes(c)):!1:o===void 0&&l===null}var cx=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],pv="/risk-inspection-dashboard/cross",dx=[{path:"/nantong-base",label:"基地门户",group:"platform"},{path:"/operations-architecture",label:"业务架构",group:"platform"},{path:"/today-focus-checklist",label:"今日重点",group:"operations"},{path:"/today-operations-panorama",label:"今日航图",group:"operations"},{path:"/monthly-operations",label:"智舱月览",group:"operations"},{path:"/campus-operations-dashboard",label:"主变运行",group:"operations"},{path:"/monthly-schedule",label:"排班中心",group:"people"},{path:"/organization",label:"组织架构",group:"people"},{path:"/training-certification-management",label:"培训持证",group:"people"},{path:"/construction-management",label:"施工管理",group:"safety"},{path:"/risk-inspection-dashboard",label:"风险排查",group:"safety"},{path:pv,label:"交叉互查互纠",group:"safety"},{path:"/quality-assessment",label:"质量评估",group:"safety"},{path:"/monthly-alarm-overview",label:"月度告警总览",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"孪生图谱",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"设备生命周期",group:"equipment"},{path:"/equipment-ledger-management",label:"设备台账管理",group:"equipment"},{path:"/threshold-management",label:"阈值管理",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"设备轮巡",group:"equipment"},{path:"/purchase-inventory-management",label:"采购管理",group:"supply"},{path:"/inventory-management",label:"库存管理",group:"supply"},{path:"/operations-tools-management",label:"运维工具管理",group:"supply"},{path:"/contract-management",label:"合同管理",group:"supply"},{path:"/operations-kb",label:"运维知识库",group:"knowledge"},{path:"/file-publication",label:"文件发布",group:"knowledge"},{path:"/meeting-management",label:"议事航迹",group:"knowledge"},{path:"/system-monthly-report",label:"体系月报",group:"knowledge"},{path:"/ali-monthly-report",label:"月度报告",group:"knowledge"},{path:"/mbti-assessment",label:"性格测评",group:"people"}],Ks="/exhaust-valve-map",Hd=dx.map(r=>r.path),Og=new Set([...Hd,Ks]);function Vd(r){return Array.isArray(r)&&r.length<=Og.size&&r.every(l=>typeof l=="string"&&Og.has(l))&&new Set(r).size===r.length}function fx(r){return String(r||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var px="/purchase-inventory-management";function hx(r){return r==="/purchase-inventory-management/apply/new"}var mx=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),Tg=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),gx="/monthly-schedule",hv=[gx,"/today-operations-panorama",pv],vx="/construction-management",Ol="/contract-management",Pg="/inventory-management",zg="/operations-tools-management";function mv(r,l){let o=fx(l);if(o===Ks||o.startsWith(Ks+"/"))return!1;if(r==="site_member")return hv.some(d=>o===d||o.startsWith(`${d}/`))||mv("guest",l);if(r==="admin")return!0;if(r==="guest"&&o.startsWith("/monthly-schedule/")||r==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(d=>o===d||o.startsWith(`${d}/`))||o==="/system-configuration"||o.startsWith("/system-configuration/"))return!1;if(r==="professional_admin"||r==="professional_engineer")return Tg.has(o)||[...mx].some(d=>o===d||o.startsWith(`${d}/`));if(o===vx)return r!=="guest";let s=Tg.has(o),c=o===px||hx(o);return r==="editor"?!(o===Ol||o.startsWith(`${Ol}/`)):r==="inventory_admin"?s||o===Pg||o===zg:r==="building_admin"?s||o===Pg||o===zg||o==="/equipment-ledger-management"||o==="/equipment-lifecycle-dashboard"||c||o==="/training-certification-management"||o==="/risk-inspection-dashboard"||o==="/quality-assessment"||o==="/monthly-alarm-overview":r==="purchase_admin"?s||c||o===Ol||o.startsWith(`${Ol}/`):r==="purchase_applicant"?s||c:r==="duty_editor"?s:r==="supply_chain_admin"?s||c||o===Ol||o.startsWith(`${Ol}/`):s}function gv(r,l){return r==="site_member"&&(l==null?void 0:l.site_member)===void 0?[...new Set([...gv("guest",l),...hv])]:r==="admin"?[...Hd]:((l==null?void 0:l[r])??Hd.filter(o=>mv(r,o))).filter(o=>o!==Ks)}var Tl=["read","export","refresh"],_r=["read","create","update","delete","export","refresh"],uf=[{id:"knowledge",label:"运维知识库",page:"/operations-kb",scoped:!1,actions:_r},{id:"file_publication",label:"文件发布",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"文件发布 · 多维表记录",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"议事航迹",page:"/meeting-management",scoped:!1,actions:[..._r,"notify"]},{id:"system_reports",label:"体系月报",page:"/system-monthly-report",scoped:!1,actions:[..._r,"approve"]},{id:"monthly_reports",label:"月度报告",page:"/ali-monthly-report",scoped:!1,actions:[..._r,"notify"]},{id:"risk",label:"风险排查",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"质量评估",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"月度告警",page:"/monthly-alarm-overview",scoped:!0,actions:Tl},{id:"equipment_ledger",label:"设备台账",page:"/equipment-ledger-management",scoped:!0,actions:[...Tl,"update"]},{id:"equipment_lifecycle",label:"设备全生命周期",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:Tl},{id:"thresholds",label:"阈值管理",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"巡检管理",page:"/equipment-patrol-dashboard",scoped:!0,actions:Tl},{id:"exhaust_valves",label:"排气阀定位",page:"/exhaust-valve-map",scoped:!0,actions:Tl},{id:"purchase",label:"采购管理",page:"/purchase-inventory-management",scoped:!0,actions:[..._r,"approve","order","receive","notify"]},{id:"inventory",label:"库存与出入库",page:"/inventory-management",scoped:!0,actions:[..._r,"borrow","confirm","notify"]},{id:"stocktake",label:"库存盘点",page:"/inventory-management",scoped:!0,actions:[..._r,"confirm"]},{id:"tools",label:"运维工具",page:"/operations-tools-management",scoped:!0,actions:Tl},{id:"contracts",label:"合同管理",page:"/contract-management",scoped:!0,actions:[..._r,"confirm","notify"]},{id:"base_portal",label:"基地门户",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"业务架构",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"重点事项与日历",page:"/today-focus-checklist",scoped:!1,actions:_r},{id:"today_operations",label:"今日航图",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"告警人工核对",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"智舱月览",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"主变运行",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"排班总览",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"排班与人员调整",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"人员排班明细",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"非值班人员排班",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"排班核查与修复",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"请休假申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"加班申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"考勤与工时",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"人员工时与休假分析",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"变更与演练记录",page:"/monthly-schedule",scoped:!1,actions:_r},{id:"change_requests",label:"变更申请",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"变更记录附件",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"异常事项跟进",page:"/monthly-schedule",scoped:!1,actions:_r},{id:"organization",label:"组织与人员资料",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"组织人员详细档案",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"排班人员详细资料",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"培训管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"持证管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"施工项目与跟进",page:"/construction-management",scoped:!1,actions:[..._r,"confirm"]},{id:"personality",label:"性格测评",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"孪生图谱入口",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function pa(r){return uf.find(l=>l.id===r)}function Wd(r,l){return r===null||Array.isArray(r)&&r.length>0&&r.length<=l.length&&r.every(o=>typeof o=="string"&&l.includes(o))&&new Set(r).size===r.length}function iu(r){if(!Array.isArray(r)||r.length>100)return!1;let l=new Set;return r.every(o=>{if(!o||typeof o!="object"||Array.isArray(o)||Object.keys(o).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof o.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(o.id)||l.has(o.id)||!["allow","deny"].includes(o.effect))return!1;l.add(o.id);let s=uf.find(c=>c.id===o.module);return!!s&&Array.isArray(o.actions)&&o.actions.length>0&&o.actions.length<=s.actions.length&&o.actions.every(c=>typeof c=="string"&&s.actions.includes(c))&&new Set(o.actions).size===o.actions.length&&Wd(o.buildings,lu)&&Wd(o.specialties,ou)&&(s.scoped||o.buildings===null&&o.specialties===null)})}function ha(r){let l=(Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[]).map(o=>typeof o=="string"?o.trim().replace(/^([abcdeh])楼$/i,(s,c)=>`${c.toUpperCase()}楼`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110站"):"");return l.length&&l.every(o=>lu.includes(o))?[...new Set(l)]:[]}function qa(r){let l=sx(r),o=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[];return l.length&&l.length===o.length?l:[]}function Ul(r,l){if(r.module!==l.module||!r.actions.includes(l.action))return!1;let o=ha(l.building),s=qa(l.specialty);return(r.buildings===null||o.length>0&&o.every(c=>r.buildings.includes(c)))&&(r.specialties===null||s.length>0&&s.every(c=>r.specialties.includes(c)))}function cf(r,l){if(r.effect!=="deny"||r.module!==l.module||!r.actions.includes(l.action))return!1;let o=ha(l.building),s=qa(l.specialty);return(r.buildings===null||!o.length||o.some(c=>r.buildings.includes(c)))&&(r.specialties===null||!s.length||s.some(c=>r.specialties.includes(c)))}function oi(r,l){if(r.role==="admin")return!0;if(l.module==="file_publication_table")return!1;if(l.module==="file_publication")return l.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(r.role);if(l.module==="organization_profile")return r.role==="editor";if(l.module==="personnel_time_insights")return!1;if(l.module==="personnel_profile")return["editor","duty_editor"].includes(r.role);if(l.module==="change_requests")return l.action==="create"&&r.role!=="site_member";if(l.module==="personality"&&l.action==="create")return r.role!=="site_member";if(l.module==="change_documents")return["editor","duty_editor"].includes(r.role);if(l.module==="change_management"&&l.action==="delete")return["editor","duty_editor"].includes(r.role);if(l.module==="personnel_schedule")return l.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(l.module==="non_duty_schedule")return r.role==="editor"||l.action==="read"&&r.role==="site_member";if(l.module==="schedule_diagnostics")return r.role==="editor";if(l.module==="attendance")return l.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(l.module==="schedule_assignments"&&l.action==="read")return["editor","duty_editor","site_member"].includes(r.role);let o=pa(l.module);if(!o)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(l.module))return l.action==="read"?gv(r.role).includes(o.page):l.action==="create"&&["leave_requests","overtime_requests"].includes(l.module)?!0:l.module==="construction"?r.role==="construction_admin"||r.role==="editor"&&l.action!=="delete":["editor","duty_editor"].includes(r.role)&&!["delete","approve"].includes(l.action);if(r.role==="professional_admin"||r.role==="professional_engineer"){if(!o.scoped)return!0;let c=qa(l.specialty);if(!c.length||!c.every(f=>{var h;return(h=r.specialties)==null?void 0:h.includes(f)}))return!1;if(r.role==="professional_admin")return!0;let d=ha(l.building);return!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}let s=["purchase","inventory","stocktake","contracts","tools"].includes(l.module);if(r.role==="editor")return l.module!=="contracts"&&(l.module==="purchase"&&l.action==="delete"||!["delete","approve","order"].includes(l.action));if(["purchase_admin","supply_chain_admin"].includes(r.role))return s;if(["building_admin","inventory_admin","purchase_applicant"].includes(r.role)){if(r.role==="purchase_applicant"&&["approve","notify","refresh"].includes(l.action))return!1;let c=r.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:r.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],d=ha(l.building);return c.includes(l.module)&&!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}return!1}function bx(r,l){return df(r,l,!1)}function yx(r){let l=structuredClone({role:r.role,purchaseBuilding:r.purchaseBuilding,buildings:r.buildings,specialties:r.specialties,personalRules:r.personalRules,effectiveAuthorization:r.effectiveAuthorization,permissionContext:r.permissionContext}),o=(l.personalRules===void 0||iu(l.personalRules))&&(!l.effectiveAuthorization||ff(l.effectiveAuthorization,l.role==="admin"));return s=>o?df(l,s,!0):{allowed:!1,source:"none"}}function df(r,l,o){let s=uf.find(b=>b.id===l.module);if(!s||!s.actions.includes(l.action)||!o&&r.personalRules!==void 0&&!iu(r.personalRules))return{allowed:!1,source:"none"};if(l.module==="inventory"&&l.action==="borrow"){let b=r.effectiveAuthorization;if(b&&!o&&!ff(b,r.role==="admin"))return{allowed:!1,source:"none"};let m=(b?[...b.overrides.rules,...b.baseline.rules,...(b.baseline.grantSnapshots||[]).flatMap(A=>[...A.baseline.rules,...A.overrides.rules,...(A.overrideLayers||[]).flatMap(O=>O.rules)])]:r.personalRules||[]).filter(A=>A.module==="inventory"&&A.actions.includes("borrow")),w=ha(l.building),k=qa(l.specialty);if(m.length&&w.length&&k.length&&w.length*k.length>1){let A=w.flatMap(O=>k.map(x=>df(r,{...l,building:O,specialty:x},!0)));return A.find(O=>!O.allowed)||A[0]}m.some(A=>Ul(A,l)||cf(A,l))||(l={...l,action:"create"})}if(r.effectiveAuthorization)return kx(r,l,o);let c=r.personalRules||[],d=c.filter(b=>Ul(b,l)),f=ha(l.building),h=qa(l.specialty);if(s.scoped&&c.some(b=>b.module===l.module&&b.actions.includes(l.action)&&(b.buildings!==null&&!f.length||b.specialties!==null&&!h.length)))return{allowed:!1,source:"none"};let v=s.scoped&&f.length&&h.length?f.flatMap(b=>h.map(m=>({...l,building:b,specialty:m}))):[l];return v.some(b=>c.some(m=>m.effect==="deny"&&Ul(m,b)))?{allowed:!1,source:"deny"}:v.every(b=>oi(r,b)||c.some(m=>m.effect==="allow"&&Ul(m,b)))?{allowed:!0,source:d.some(b=>b.effect==="allow")||!oi(r,l)?"allow":"role"}:{allowed:!1,source:"none"}}function kx(r,l,o=!1){let s=r.effectiveAuthorization,c=pa(l.module);if(!o&&!ff(s,r.role==="admin"))return{allowed:!1,source:"none"};if(r.role==="admin")return{allowed:!0,source:"role"};let d=ha(l.building),f=qa(l.specialty),h=s.baseline.grantSnapshots||[],v=(c.scoped&&d.length&&f.length?d.flatMap(b=>f.map(m=>({...l,building:b,specialty:m}))):[l]).map(b=>{let m=Ig(s.overrides,b,r,s.baseline);if(m)return m;let w=[Mg(s.baseline,r,b),...h.map(k=>{let A={...r,purchaseBuilding:k.scope.building,buildings:k.scope.buildings,specialties:k.scope.specialties};for(let O of[...k.overrideLayers||[]].reverse().concat([k.overrides])){let x=Ig(O,b,A,k.baseline);if(x)return x}return Mg(k.baseline,A,b)})];return w.find(k=>k.allowed)||w.find(k=>k.source==="deny")||{allowed:!1,source:"none"}});return v.some(b=>!b.allowed)?{allowed:!1,source:v.some(b=>b.source==="deny")?"deny":"none"}:{allowed:!0,source:v.some(b=>b.source==="allow")?"allow":"role"}}function Lg(r,l){return!!r&&iu(r.rules)&&Vd(r.pages)&&(r.nativeRole===null||cx.includes(r.nativeRole))&&(l||r.nativeRole!=="admin")}function Fd(r){return!!r&&iu(r.rules)&&Vd(r.allowPages)&&Vd(r.denyPages)}function ff(r,l=!1){if(!r||!["follow","independent"].includes(r.mode)||!Lg(r.baseline,l)||!Fd(r.overrides))return!1;let o=r.baseline.grantSnapshots;return o===void 0||Array.isArray(o)&&o.length<=8&&o.every(s=>{var c;return!!s&&Lg(s.baseline,l)&&!("grantSnapshots"in s.baseline)&&Fd(s.overrides)&&(s.overrideLayers===void 0||Array.isArray(s.overrideLayers)&&s.overrideLayers.length<=8&&s.overrideLayers.every(Fd))&&!!s.scope&&ux(s.baseline.nativeRole||"guest",s.scope.building,s.scope.buildings)&&(s.scope.specialties===void 0||Wd(s.scope.specialties,ou))&&(!["professional_admin","professional_engineer"].includes(s.baseline.nativeRole||"")||!!((c=s.scope.specialties)!=null&&c.length))})}function vv(r,l,o){let s=pa(o.module);return o.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(o.module)?r.nativeRole!==null&&oi({...l,role:r.nativeRole},o):!s.scoped||o.module==="exhaust_valves"?!0:r.nativeRole===null?!1:bv(r,l,o)}function bv(r,l,o){if(r.nativeRole===null||!pa(o.module).scoped)return!0;let s=l.buildings||(l.purchaseBuilding?[l.purchaseBuilding]:[]),c=ha(o.building),d=qa(o.specialty);return(!fv(r.nativeRole)||c.length>0&&c.every(f=>s.includes(f)))&&(!["professional_admin","professional_engineer"].includes(r.nativeRole)||d.length>0&&d.every(f=>{var h;return(h=l.specialties)==null?void 0:h.includes(f)}))}function Ig(r,l,o,s){let c=pa(l.module).page,d=r.rules.filter(f=>Ul(f,l));if(r.denyPages.includes(c)||r.rules.some(f=>cf(f,l)))return{allowed:!1,source:"deny"};if(d.some(f=>f.effect==="allow"))return{allowed:!0,source:"allow"};if(l.action==="read"&&r.allowPages.includes(c)&&vv(s,o,l))return{allowed:!0,source:"allow"}}function Mg(r,l,o){let s=r.rules.filter(d=>Ul(d,o));if(r.rules.some(d=>cf(d,o)))return{allowed:!1,source:"deny"};if(s.some(d=>d.effect==="allow")&&bv(r,l,o))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(o.module)){let d=r.nativeRole!==null&&oi({...l,role:r.nativeRole},o);return{allowed:d,source:d?"role":"none"}}let c=o.action==="read"?r.pages.includes(pa(o.module).page)&&vv(r,l,o):r.nativeRole!==null&&oi({...l,role:r.nativeRole},o);return{allowed:c,source:c?"role":"none"}}function wx(r,l){return xx(yx(r),l)}function xx(r,l){return pa(l.module)?pa(l.module).scoped?lu.some(o=>ou.some(s=>r({...l,building:o,specialty:s}).allowed)):r(l).allowed:!1}function Ha(r,l,o){return!r.effectiveAuthorization||r.stocktakeReadOnly&&l!=="read"&&l!=="export"?!1:o?bx(r,{module:"stocktake",action:l,building:o.building,specialty:o.specialty}).allowed:wx(r,{module:"stocktake",action:l})}function Ia(r,l,o){return Ha(r,l)&&o.every(s=>Ha(r,l,s.inventory))}function yv(r,l){if(!(l!=null&&l.latestBulk))return!1;let o=l.latestBulk.recordIds;if(!o)return Ia(r,"delete",l.lines);if(o.length!==l.latestBulk.count||new Set(o).size!==o.length)return!1;let s=o.map(c=>l.lines.find(d=>d.inventory.recordId===c));return s.every(c=>!!c)&&Ia(r,"delete",s)}var he=oe(Ae(),1),$g=oe(Ae()),Ex=r=>r.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),Cx=r=>r.replace(/^([A-Z])|[\s-_]+(\w)/g,(l,o,s)=>s?s.toUpperCase():o.toLowerCase()),Ug=r=>{let l=Cx(r);return l.charAt(0).toUpperCase()+l.slice(1)},kv=(...r)=>r.filter((l,o,s)=>!!l&&l.trim()!==""&&s.indexOf(l)===o).join(" ").trim(),Sx=r=>{for(let l in r)if(l.startsWith("aria-")||l==="role"||l==="title")return!0},Dd=oe(Ae()),Fx={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"},Dx=(0,Dd.forwardRef)(({color:r="currentColor",size:l=24,strokeWidth:o=2,absoluteStrokeWidth:s,className:c="",children:d,iconNode:f,...h},v)=>(0,Dd.createElement)("svg",{ref:v,...Fx,width:l,height:l,stroke:r,strokeWidth:s?Number(o)*24/Number(l):o,className:kv("lucide",c),...!d&&!Sx(h)&&{"aria-hidden":"true"},...h},[...f.map(([b,m])=>(0,Dd.createElement)(b,m)),...Array.isArray(d)?d:[d]])),ur=(r,l)=>{let o=(0,$g.forwardRef)(({className:s,...c},d)=>(0,$g.createElement)(Dx,{ref:d,iconNode:l,className:kv(`lucide-${Ex(Ug(r))}`,`lucide-${r}`,s),...c}));return o.displayName=Ug(r),o},Ax=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],Bx=ur("arrow-left",Ax),Nx=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],_x=ur("camera",Nx),Rx=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],wv=ur("chevron-left",Rx),jx=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],xv=ur("chevron-right",jx),Ox=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],Qd=ur("clipboard-check",Ox),Tx=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],Px=ur("download",Tx),zx=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],Lx=ur("image-off",zx),Ix=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],Mx=ur("images",Ix),$x=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],Ux=ur("list-restart",$x),qx=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],$l=ur("loader-circle",qx),Hx=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],Vx=ur("refresh-cw",Hx),Wx=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],Qx=ur("rotate-cw",Wx),Kx=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Gx=ur("search",Kx),Jx=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],Ev=ur("x",Jx),Xl=oe(Ae(),1),Yl=oe(dt(),1),Cv=Xl.forwardRef(({className:r,...l},o)=>(0,Yl.jsx)("div",{ref:o,className:Xt("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",r),...l}));Cv.displayName="Card";var Sv=Xl.forwardRef(({className:r,...l},o)=>(0,Yl.jsx)("div",{ref:o,className:Xt("flex flex-col space-y-1.5 p-6",r),...l}));Sv.displayName="CardHeader";var Xx=Xl.forwardRef(({className:r,...l},o)=>(0,Yl.jsx)("div",{ref:o,className:Xt("text-2xl font-semibold leading-none tracking-tight",r),...l}));Xx.displayName="CardTitle";var Yx=Xl.forwardRef(({className:r,...l},o)=>(0,Yl.jsx)("div",{ref:o,className:Xt("text-sm text-muted-foreground",r),...l}));Yx.displayName="CardDescription";var Zx=Xl.forwardRef(({className:r,...l},o)=>(0,Yl.jsx)("div",{ref:o,className:Xt("p-6 pt-0",r),...l}));Zx.displayName="CardContent";var e2=Xl.forwardRef(({className:r,...l},o)=>(0,Yl.jsx)("div",{ref:o,className:Xt("flex items-center p-6 pt-0",r),...l}));e2.displayName="CardFooter";var t2=oe(dt(),1),r2=x0("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function ni({className:r,variant:l,color:o,asChild:s=!1,...c}){return(0,t2.jsx)(s?k0:"span",{"data-slot":"badge",className:Xt(r2({variant:l,color:o}),r),...c})}var Pl=oe(dt(),1);function n2({title:r,updatedAt:l,actions:o}){return(0,Pl.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,Pl.jsxs)("div",{className:"flex items-center gap-3",children:[(0,Pl.jsx)(Qd,{"aria-hidden":"true",className:"size-7"}),(0,Pl.jsxs)("div",{children:[(0,Pl.jsx)("h1",{className:"text-xl font-semibold",children:r}),(0,Pl.jsxs)("p",{className:"text-xs text-blue-100",children:["数据更新时间：",l]})]})]}),o]})}var Zl="/api/inventory-management/stocktake";function qg(r,l,o){let s=new URLSearchParams({...r,id:l,variant:o});return`${Zl}/photo?${s}`}async function a2(r,l,o,s,c){let d=new FormData;for(let[h,v]of Object.entries({...r,source:o,clientMutationId:s}))d.append(h,v);d.append("file",l);let{data:f}=await Bn({url:`${Zl}/photo`,method:"POST",data:d,timeout:9e4,signal:c});if(typeof(f==null?void 0:f.id)!="string"||!f.id||f.source!==o||typeof f.uploadedAt!="string"||!Number.isFinite(Date.parse(f.uploadedAt))||typeof f.uploadedBy!="string"||!f.uploadedBy)throw new Error("未取得照片保存回执，可使用原请求重试");return f}async function fi(r,l){return(await Bn({url:`${Zl}/${r}`,method:"GET",params:l,timeout:2e4})).data}async function eo(r,l,o=2e4){return(await Bn({url:`${Zl}/${r}`,method:"POST",data:l,timeout:o})).data}async function l2(r){let l=await Bn({url:`${Zl}/people`,method:"GET",params:{query:r,limit:30},timeout:6e4});if(!Array.isArray(l.data))throw new Error("盘点人员搜索返回格式无效");return l.data}var Hg=r=>fi("overview",{month:r});async function o2(r,l,o,s,c=!1){let{data:d}=await Bn.get(`${Zl}/pending-quantities`,{params:{month:r,building:l,scope:o,...c&&{refresh:"1"}},signal:s,timeout:3e4});if(!Array.isArray(d==null?void 0:d.rows)||!Number.isSafeInteger(d.unavailable))throw new Error("台账数据暂未读到");return d}var i2=(r,l,o)=>fi("export",{month:r,building:l,scope:o});async function Gs(r,l,o="sample"){let s=await fi("sheet",{month:r,building:l,scope:o});if(s===""||s===null)return null;if(!s||typeof s!="object"||!Array.isArray(s.lines))throw new Error("盘点清单返回格式异常，请重试");if(s.month!==r||s.building!==l||(s.scope??"sample")!==o)throw new Error("返回的清单与所选月份、楼栋或盘点类型不一致，请刷新重试");return s.scope?s:{...s,scope:o}}var s2=r=>eo("generate",r),Fv=r=>fi("bulk-status",{id:r.id,month:r.month,building:r.building});async function Dv(r,l){let o=Date.now()+12e4;for(;;){if(l==null||l(r),r.status==="error")throw new Error(r.error||"批量确认失败，请保留草稿并重试");if(r.status==="success"){let s=await Gs(r.month,r.building,"review");if(!s)throw new Error("批量确认结果读取失败，请重新查询");return s}if(!["queued","running"].includes(r.status))throw new Error("批量确认任务返回格式异常");if(Date.now()>=o)throw new Error("任务仍在后台处理，请保留草稿并查询原任务结果");await new Promise(s=>setTimeout(s,2e3));try{r=await Fv(r)}catch{throw new Error("任务结果查询失败，原任务继续处理，请保留草稿并重新查询")}}}async function u2(r,l){let o;try{o=await eo("bulk-confirm",r)}catch(s){try{o=await Fv({...r,id:r.clientMutationId})}catch{throw s}}return"lines"in o&&Array.isArray(o.lines)?o:Dv(o,l)}var c2=r=>eo("bulk-undo",r),d2=(r,l,o)=>fi("sync-status",{month:r,building:l,scope:o}),f2=r=>eo("retry-sync",r);async function p2(r,l){var o,s;try{return await eo(r,l,35e3)}catch(c){let d=c;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((d==null?void 0:d.code)||"")&&(d==null?void 0:d.name)!=="TimeoutError"&&![502,503,504].includes(((o=d==null?void 0:d.response)==null?void 0:o.status)||0))throw c;let f=await Gs(l.month,l.building,l.scope).catch(()=>null),h=f==null?void 0:f.lines.find(v=>v.inventory.recordId===l.recordId);if(f&&(h==null?void 0:h.version)===l.expectedVersion+1&&((s=h.sync)==null?void 0:s.clientMutationId)===l.clientMutationId&&h.sync.version===h.version)return{line:h,sheetVersion:f.version};throw c}}var h2=r=>eo("complete",r);function m2(r){var l;return JSON.stringify([r.accountId||r.principalFingerprint||"",((l=r.impersonation)==null?void 0:l.actorAccountId)||"",r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]])}var g2="inventory-stocktake-drafts:v1:";function v2(r){let l=2166136261;for(let o=0;o<r.length;o++)l=Math.imul(l^r.charCodeAt(o),16777619);return(l>>>0).toString(16)}function An(r){return!!(r&&typeof r=="object"&&!Array.isArray(r))}function Ad(r){return!An(r)||typeof r.quantity!="string"||r.quantity.length>100||typeof r.note!="string"||r.note.length>1e3||typeof r.dirty!="boolean"||r.baseVersion!==void 0&&(!Number.isSafeInteger(r.baseVersion)||r.baseVersion<0)||r.quantityUnit!==void 0&&typeof r.quantityUnit!="string"||r.person!==null&&(!An(r.person)||typeof r.person.recordId!="string"||typeof r.person.openId!="string"||typeof r.person.name!="string")?!1:r.retry===null||An(r.retry)&&typeof r.retry.signature=="string"&&An(r.retry.request)&&typeof r.retry.request.clientMutationId=="string"&&!!r.retry.request.clientMutationId}function Vg(r,l){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(r))return!1;if(!l.retry)return!0;try{let[o,s]=JSON.parse(l.retry.signature),{clientMutationId:c,...d}=l.retry.request;return["draft","confirm","refresh-line"].includes(o)&&JSON.stringify(s)===JSON.stringify(d)&&r===`${d.scope||"sample"}:${d.month}:${d.building}:${d.recordId}`}catch{return!1}}function Wg(r,l){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(r)||!An(l))return!1;if(l.retry!==null){if(!An(l.retry)||!An(l.retry.request)||typeof l.retry.signature!="string")return!1;let{clientMutationId:o,...s}=l.retry.request;if(typeof o!="string"||!o||!Number.isSafeInteger(s.expectedVersion)||!Array.isArray(s.lines)||!s.lines.length||s.scope!=="review"||r!==`bulk:review:${s.month}:${s.building}`||JSON.stringify(s)!==l.retry.signature)return!1}return l.accepted!==null&&(!An(l.accepted)||typeof l.accepted.id!="string"||!l.accepted.id||r!==`bulk:review:${l.accepted.month}:${l.accepted.building}`||!["queued","running","success","error"].includes(l.accepted.status))?!1:!!(l.retry||l.accepted)}var lr=class extends Map{constructor(r,l){var s;super(),oa(this,"errors",new Map),oa(this,"blocked",new Map),oa(this,"tasks",new Map),oa(this,"owner"),oa(this,"permission"),oa(this,"prefix"),oa(this,"storage"),oa(this,"hasIdentity"),this.hasIdentity=!!(r.accountId||r.principalFingerprint),this.owner=JSON.stringify([r.accountId||r.principalFingerprint||"",((s=r.impersonation)==null?void 0:s.actorAccountId)||""]),this.permission=JSON.stringify([r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]]);let o=g2+encodeURIComponent(this.owner)+":";this.prefix=o+v2(this.permission)+":";try{this.storage=l===void 0?window.sessionStorage:l}catch{this.storage=null}if(!(!this.storage||!r.accountId&&!r.principalFingerprint))try{for(let c=0;c<this.storage.length;c++){let d=this.storage.key(c);if(d!=null&&d.startsWith(o))try{let f=JSON.parse(this.storage.getItem(d)||"null");if(!An(f)||f.version!==1||f.owner!==this.owner||typeof f.key!="string")throw new Error("invalid");if(f.permission!==this.permission){this.blocked.set(f.key,[...this.blocked.get(f.key)||[],d]);continue}if(d!==this.prefix+encodeURIComponent(f.key))throw new Error("invalid");if(f.key.startsWith("bulk:")&&Wg(f.key,f.value))this.tasks.set(f.key,f.value);else if(Ad(f.value)&&Vg(f.key,f.value))super.set(f.key,f.value);else throw new Error("invalid")}catch{this.errors.set("*","盘点恢复记录无法核验，原记录已保留，请联系管理员核对后继续")}}}catch{this.errors.set("*","本浏览器暂不能读取盘点草稿，请保留页面后重试")}}issue(r){return this.errors.get("*")||this.errors.get(r)||(this.blocked.has(r)?"该条盘点有权限变更前的未完成请求，请联系管理员核对；原记录已保留":"")}recoveryBlocked(r){return this.errors.has("*")||this.blocked.has(r)}write(r,l){if(!this.recoveryBlocked(r))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let o=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:r,value:l});if(o.length>2e6)throw new Error("too large");let s=this.prefix+encodeURIComponent(r);if(this.storage.setItem(s,o),this.storage.getItem(s)!==o)throw new Error("readback");this.errors.delete(r)}catch{this.errors.set(r,"盘点草稿未能安全保存到浏览器，请保留页面并重试；本次不会提交")}}set(r,l){return!Ad(l)||!Vg(r,l)?(this.errors.set(r,"盘点草稿格式无效，未提交"),this):(this.write(r,l),super.set(r,l),this)}delete(r){if(this.recoveryBlocked(r))return!1;try{if(!this.storage)throw new Error("storage unavailable");let l=this.prefix+encodeURIComponent(r);if(this.storage.removeItem(l),this.storage.getItem(l)!==null)throw new Error("remove readback failed");this.errors.delete(r)}catch{return this.errors.set(r,"本地草稿未能清理，原内容已保留，请重试"),!1}return super.delete(r)}canDiscardObsoleteDraft(r){let l=this.blocked.get(r);if(!(l!=null&&l.length)||!this.storage||this.errors.has("*")||r.startsWith("bulk:"))return!1;try{return l.every(o=>{let s=JSON.parse(this.storage.getItem(o)||"null");return(s==null?void 0:s.owner)===this.owner&&s.key===r&&Ad(s.value)&&s.value.retry===null})}catch{return!1}}discardObsoleteDraft(r){if(!this.canDiscardObsoleteDraft(r))return!1;try{for(let l of this.blocked.get(r)||[])if(this.storage.removeItem(l),this.storage.getItem(l)!==null)return!1;return this.blocked.delete(r),this.errors.delete(r),!0}catch{return!1}}clearConfirmed(r){var l;try{for(let o of this.blocked.get(r)||[])(l=this.storage)==null||l.removeItem(o);this.blocked.delete(r)}catch{this.errors.set(r,"已确认结果的旧恢复记录清理失败，请刷新核对");return}this.delete(r)}saveTask(r,l){if(!Wg(r,l)){this.errors.set(r,"原批量盘点请求格式无法核验，已保留原记录");return}this.write(r,l),this.tasks.set(r,l)}readTask(r){return this.issue(r)?null:this.tasks.get(r)||null}deleteTask(r){this.delete(r),this.tasks.delete(r)}assertSaved(r){let l=this.issue(r);if(l)throw new Error(l);if(!this.storage)throw new Error("盘点请求无法安全保存，本次未提交")}};function b2(r,l,o,s){return o||{signature:JSON.stringify([r,l]),request:{...l,clientMutationId:s()}}}function y2(r,l,o,s){if(o.status==="confirmed"){r instanceof lr?r.clearConfirmed(l):r.delete(l);return}let c=h0(o,s);c?r.set(l,{...s,baseVersion:o.version,quantityUnit:o.inventory.unit,dirty:c,retry:null}):r.delete(l)}function k2(r,l,o){var s;return!o||(s=r.get(l))!=null&&s.retry||r instanceof lr&&r.recoveryBlocked(l)?!1:(r.delete(l),!r.has(l)&&!(r instanceof lr&&r.issue(l)))}var Gt=oe(Ae(),1);function w2(r){return(r==null?void 0:r.status)==="error"&&r.error==="历史回执待核对，未加入灯塔同步队列"}function x2(r){var l;return w2(r.sync)?"historical":((l=r.sync)==null?void 0:l.version)===r.version?r.sync.status:"pending"}var Cn=oe(Ae(),1),Sn=oe(dt(),1);function Av({value:r,onChange:l,search:o,disabled:s,label:c}){let[d,f]=(0,Cn.useState)(""),[h,v]=(0,Cn.useState)([]),[b,m]=(0,Cn.useState)("idle"),[w,k]=(0,Cn.useState)(!1),[A,O]=(0,Cn.useState)(0),x=(0,Cn.useRef)(0),V=(0,Cn.useId)();return(0,Cn.useEffect)(()=>{r&&(f(""),k(!1))},[r]),(0,Cn.useEffect)(()=>{let y=++x.current;if(!w||r||!d.trim()){m("idle");return}m("loading"),v([]);let z=window.setTimeout(()=>{o(d.trim()).then(M=>{x.current===y&&(v(M),m("ready"))}).catch(()=>{x.current===y&&m("error")})},180);return()=>{window.clearTimeout(z),x.current===y&&x.current++}},[d,w,r,o,A]),(0,Sn.jsxs)("div",{className:"stocktake-person",onBlur:y=>{y.currentTarget.contains(y.relatedTarget)||k(!1)},children:[(0,Sn.jsx)(Hl,{"aria-label":c,role:"combobox","aria-expanded":w&&!r&&!!d.trim(),"aria-controls":V,"aria-autocomplete":"list",value:(r==null?void 0:r.name)??d,disabled:s,placeholder:"姓名 / 工号",autoComplete:"off",onFocus:()=>k(!0),onKeyDown:y=>{y.key==="Escape"&&k(!1)},onChange:y=>{x.current++,f(y.target.value),k(!0),l(null)}}),w&&!r&&d.trim()&&(0,Sn.jsxs)("div",{id:V,className:"stocktake-person-results",role:"listbox","aria-label":"在职员工",children:[b==="loading"&&(0,Sn.jsx)("p",{role:"status",children:"查找中…"}),b==="error"&&(0,Sn.jsx)("button",{type:"button",onClick:()=>O(y=>y+1),children:"搜索失败，重试"}),b==="ready"&&(h.length?h.map(y=>(0,Sn.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{x.current++,l(y),f(""),k(!1)},children:[(0,Sn.jsx)("span",{children:y.name}),(0,Sn.jsx)("small",{children:[y.employeeNo,y.building,y.position].filter(Boolean).join(" · ")})]},`${y.recordId}:${y.openId}`)):(0,Sn.jsx)("p",{children:"无匹配在职员工"}))]})]})}var qr=oe(Ae(),1),Is=oe(Ae(),1),E2=oe(Ys(),1),bt=oe(Ae(),1);function fa(r,l,{checkForDefaultPrevented:o=!0}={}){return function(s){if(r==null||r(s),o===!1||!s.defaultPrevented)return l==null?void 0:l(s)}}var Dn=oe(Ae(),1),Bv=oe(dt(),1);function C2(r,l){let o=Dn.createContext(l),s=d=>{let{children:f,...h}=d,v=Dn.useMemo(()=>h,Object.values(h));return(0,Bv.jsx)(o.Provider,{value:v,children:f})};s.displayName=r+"Provider";function c(d){let f=Dn.useContext(o);if(f)return f;if(l!==void 0)return l;throw new Error(`\`${d}\` must be used within \`${r}\``)}return[s,c]}function S2(r,l=[]){let o=[];function s(d,f){let h=Dn.createContext(f),v=o.length;o=[...o,f];let b=w=>{var y;let{scope:k,children:A,...O}=w,x=((y=k==null?void 0:k[r])==null?void 0:y[v])||h,V=Dn.useMemo(()=>O,Object.values(O));return(0,Bv.jsx)(x.Provider,{value:V,children:A})};b.displayName=d+"Provider";function m(w,k){var x;let A=((x=k==null?void 0:k[r])==null?void 0:x[v])||h,O=Dn.useContext(A);if(O)return O;if(f!==void 0)return f;throw new Error(`\`${w}\` must be used within \`${d}\``)}return[b,m]}let c=()=>{let d=o.map(f=>Dn.createContext(f));return function(f){let h=(f==null?void 0:f[r])||d;return Dn.useMemo(()=>({[`__scope${r}`]:{...f,[r]:h}}),[f,h])}};return c.scopeName=r,[s,F2(c,...l)]}function F2(...r){let l=r[0];if(r.length===1)return l;let o=()=>{let s=r.map(c=>({useScope:c(),scopeName:c.scopeName}));return function(c){let d=s.reduce((f,{useScope:h,scopeName:v})=>{let b=h(c)[`__scope${v}`];return{...f,...b}},{});return Dn.useMemo(()=>({[`__scope${l.scopeName}`]:d}),[d])}};return o.scopeName=l.scopeName,o}var Nv=oe(Ae(),1),D2=oe(Ae(),1),ii=globalThis!=null&&globalThis.document?D2.useLayoutEffect:()=>{},A2=Nv[" useId ".trim().toString()]||(()=>{}),B2=0;function Bd(r){let[l,o]=Nv.useState(A2());return ii(()=>{o(s=>s??String(B2++))},[r]),r||(l?`radix-${l}`:"")}var da=oe(Ae(),1);oe(Ae(),1);var N2=da[" useInsertionEffect ".trim().toString()]||ii;function _2({prop:r,defaultProp:l,onChange:o=()=>{},caller:s}){let[c,d,f]=R2({defaultProp:l,onChange:o}),h=r!==void 0,v=h?r:c;{let m=da.useRef(r!==void 0);da.useEffect(()=>{let w=m.current;w!==h&&console.warn(`${s} is changing from ${w?"controlled":"uncontrolled"} to ${h?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),m.current=h},[h,s])}let b=da.useCallback(m=>{var w;if(h){let k=j2(m)?m(r):m;k!==r&&((w=f.current)==null||w.call(f,k))}else d(m)},[h,r,d,f]);return[v,b]}function R2({defaultProp:r,onChange:l}){let[o,s]=da.useState(r),c=da.useRef(o),d=da.useRef(l);return N2(()=>{d.current=l},[l]),da.useEffect(()=>{var f;c.current!==o&&((f=d.current)==null||f.call(d,o),c.current=o)},[o,c]),[o,s,d]}function j2(r){return typeof r=="function"}var $t=oe(Ae(),1),O2=oe(Ae(),1),T2=oe(Ys(),1),or=oe(Ae(),1),Qg=oe(dt(),1);function P2(r){let l=z2(r),o=or.forwardRef((s,c)=>{let{children:d,...f}=s,h=or.Children.toArray(d),v=h.find(I2);if(v){let b=v.props.children,m=h.map(w=>w===v?or.Children.count(b)>1?or.Children.only(null):or.isValidElement(b)?b.props.children:null:w);return(0,Qg.jsx)(l,{...f,ref:c,children:or.isValidElement(b)?or.cloneElement(b,void 0,m):null})}return(0,Qg.jsx)(l,{...f,ref:c,children:d})});return o.displayName=`${r}.Slot`,o}function z2(r){let l=or.forwardRef((o,s)=>{let{children:c,...d}=o;if(or.isValidElement(c)){let f=$2(c),h=M2(d,c.props);return c.type!==or.Fragment&&(h.ref=s?eu(s,f):f),or.cloneElement(c,h)}return or.Children.count(c)>1?or.Children.only(null):null});return l.displayName=`${r}.SlotClone`,l}var L2=Symbol("radix.slottable");function I2(r){return or.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===L2}function M2(r,l){let o={...l};for(let s in l){let c=r[s],d=l[s];/^on[A-Z]/.test(s)?c&&d?o[s]=(...f)=>{let h=d(...f);return c(...f),h}:c&&(o[s]=c):s==="style"?o[s]={...c,...d}:s==="className"&&(o[s]=[c,d].filter(Boolean).join(" "))}return{...r,...o}}function $2(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}var U2=oe(dt(),1),q2=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],Nn=q2.reduce((r,l)=>{let o=P2(`Primitive.${l}`),s=O2.forwardRef((c,d)=>{let{asChild:f,...h}=c,v=f?o:l;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,U2.jsx)(v,{...h,ref:d})});return s.displayName=`Primitive.${l}`,{...r,[l]:s}},{});function H2(r,l){r&&T2.flushSync(()=>r.dispatchEvent(l))}var Nd=oe(Ae(),1);function si(r){let l=Nd.useRef(r);return Nd.useEffect(()=>{l.current=r}),Nd.useMemo(()=>(...o)=>{var s;return(s=l.current)==null?void 0:s.call(l,...o)},[])}var V2=oe(Ae(),1);function W2(r,l=globalThis==null?void 0:globalThis.document){let o=si(r);V2.useEffect(()=>{let s=c=>{c.key==="Escape"&&o(c)};return l.addEventListener("keydown",s,{capture:!0}),()=>l.removeEventListener("keydown",s,{capture:!0})},[o,l])}var _v=oe(dt(),1),Q2="DismissableLayer",Kd="dismissableLayer.update",K2="dismissableLayer.pointerDownOutside",G2="dismissableLayer.focusOutside",Kg,Rv=$t.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),jv=$t.forwardRef((r,l)=>{let{disableOutsidePointerEvents:o=!1,onEscapeKeyDown:s,onPointerDownOutside:c,onFocusOutside:d,onInteractOutside:f,onDismiss:h,...v}=r,b=$t.useContext(Rv),[m,w]=$t.useState(null),k=(m==null?void 0:m.ownerDocument)??(globalThis==null?void 0:globalThis.document),[,A]=$t.useState({}),O=Wa(l,J=>w(J)),x=Array.from(b.layers),[V]=[...b.layersWithOutsidePointerEventsDisabled].slice(-1),y=x.indexOf(V),z=m?x.indexOf(m):-1,M=b.layersWithOutsidePointerEventsDisabled.size>0,W=z>=y,le=Y2(J=>{let Q=J.target,ge=[...b.branches].some(be=>be.contains(Q));!W||ge||(c==null||c(J),f==null||f(J),J.defaultPrevented||(h==null||h()))},k),ee=Z2(J=>{let Q=J.target;[...b.branches].some(ge=>ge.contains(Q))||(d==null||d(J),f==null||f(J),J.defaultPrevented||(h==null||h()))},k);return W2(J=>{z===b.layers.size-1&&(s==null||s(J),!J.defaultPrevented&&h&&(J.preventDefault(),h()))},k),$t.useEffect(()=>{if(m)return o&&(b.layersWithOutsidePointerEventsDisabled.size===0&&(Kg=k.body.style.pointerEvents,k.body.style.pointerEvents="none"),b.layersWithOutsidePointerEventsDisabled.add(m)),b.layers.add(m),Gg(),()=>{o&&b.layersWithOutsidePointerEventsDisabled.size===1&&(k.body.style.pointerEvents=Kg)}},[m,k,o,b]),$t.useEffect(()=>()=>{m&&(b.layers.delete(m),b.layersWithOutsidePointerEventsDisabled.delete(m),Gg())},[m,b]),$t.useEffect(()=>{let J=()=>A({});return document.addEventListener(Kd,J),()=>document.removeEventListener(Kd,J)},[]),(0,_v.jsx)(Nn.div,{...v,ref:O,style:{pointerEvents:M?W?"auto":"none":void 0,...r.style},onFocusCapture:fa(r.onFocusCapture,ee.onFocusCapture),onBlurCapture:fa(r.onBlurCapture,ee.onBlurCapture),onPointerDownCapture:fa(r.onPointerDownCapture,le.onPointerDownCapture)})});jv.displayName=Q2;var J2="DismissableLayerBranch",X2=$t.forwardRef((r,l)=>{let o=$t.useContext(Rv),s=$t.useRef(null),c=Wa(l,s);return $t.useEffect(()=>{let d=s.current;if(d)return o.branches.add(d),()=>{o.branches.delete(d)}},[o.branches]),(0,_v.jsx)(Nn.div,{...r,ref:c})});X2.displayName=J2;function Y2(r,l=globalThis==null?void 0:globalThis.document){let o=si(r),s=$t.useRef(!1),c=$t.useRef(()=>{});return $t.useEffect(()=>{let d=h=>{if(h.target&&!s.current){let v=function(){Ov(K2,o,b,{discrete:!0})},b={originalEvent:h};h.pointerType==="touch"?(l.removeEventListener("click",c.current),c.current=v,l.addEventListener("click",c.current,{once:!0})):v()}else l.removeEventListener("click",c.current);s.current=!1},f=window.setTimeout(()=>{l.addEventListener("pointerdown",d)},0);return()=>{window.clearTimeout(f),l.removeEventListener("pointerdown",d),l.removeEventListener("click",c.current)}},[l,o]),{onPointerDownCapture:()=>s.current=!0}}function Z2(r,l=globalThis==null?void 0:globalThis.document){let o=si(r),s=$t.useRef(!1);return $t.useEffect(()=>{let c=d=>{d.target&&!s.current&&Ov(G2,o,{originalEvent:d},{discrete:!1})};return l.addEventListener("focusin",c),()=>l.removeEventListener("focusin",c)},[l,o]),{onFocusCapture:()=>s.current=!0,onBlurCapture:()=>s.current=!1}}function Gg(){let r=new CustomEvent(Kd);document.dispatchEvent(r)}function Ov(r,l,o,{discrete:s}){let c=o.originalEvent.target,d=new CustomEvent(r,{bubbles:!1,cancelable:!0,detail:o});l&&c.addEventListener(r,l,{once:!0}),s?H2(c,d):c.dispatchEvent(d)}var za=oe(Ae(),1),e6=oe(dt(),1),_d="focusScope.autoFocusOnMount",Rd="focusScope.autoFocusOnUnmount",Jg={bubbles:!1,cancelable:!0},t6="FocusScope",Tv=za.forwardRef((r,l)=>{let{loop:o=!1,trapped:s=!1,onMountAutoFocus:c,onUnmountAutoFocus:d,...f}=r,[h,v]=za.useState(null),b=si(c),m=si(d),w=za.useRef(null),k=Wa(l,x=>v(x)),A=za.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;za.useEffect(()=>{if(s){let x=function(M){if(A.paused||!h)return;let W=M.target;h.contains(W)?w.current=W:ua(w.current,{select:!0})},V=function(M){if(A.paused||!h)return;let W=M.relatedTarget;W!==null&&(h.contains(W)||ua(w.current,{select:!0}))},y=function(M){if(document.activeElement===document.body)for(let W of M)W.removedNodes.length>0&&ua(h)};document.addEventListener("focusin",x),document.addEventListener("focusout",V);let z=new MutationObserver(y);return h&&z.observe(h,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",x),document.removeEventListener("focusout",V),z.disconnect()}}},[s,h,A.paused]),za.useEffect(()=>{if(h){Yg.add(A);let x=document.activeElement;if(!h.contains(x)){let V=new CustomEvent(_d,Jg);h.addEventListener(_d,b),h.dispatchEvent(V),V.defaultPrevented||(r6(i6(Pv(h)),{select:!0}),document.activeElement===x&&ua(h))}return()=>{h.removeEventListener(_d,b),setTimeout(()=>{let V=new CustomEvent(Rd,Jg);h.addEventListener(Rd,m),h.dispatchEvent(V),V.defaultPrevented||ua(x??document.body,{select:!0}),h.removeEventListener(Rd,m),Yg.remove(A)},0)}}},[h,b,m,A]);let O=za.useCallback(x=>{if(!o&&!s||A.paused)return;let V=x.key==="Tab"&&!x.altKey&&!x.ctrlKey&&!x.metaKey,y=document.activeElement;if(V&&y){let z=x.currentTarget,[M,W]=n6(z);M&&W?!x.shiftKey&&y===W?(x.preventDefault(),o&&ua(M,{select:!0})):x.shiftKey&&y===M&&(x.preventDefault(),o&&ua(W,{select:!0})):y===z&&x.preventDefault()}},[o,s,A.paused]);return(0,e6.jsx)(Nn.div,{tabIndex:-1,...f,ref:k,onKeyDown:O})});Tv.displayName=t6;function r6(r,{select:l=!1}={}){let o=document.activeElement;for(let s of r)if(ua(s,{select:l}),document.activeElement!==o)return}function n6(r){let l=Pv(r),o=Xg(l,r),s=Xg(l.reverse(),r);return[o,s]}function Pv(r){let l=[],o=document.createTreeWalker(r,NodeFilter.SHOW_ELEMENT,{acceptNode:s=>{let c=s.tagName==="INPUT"&&s.type==="hidden";return s.disabled||s.hidden||c?NodeFilter.FILTER_SKIP:s.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;o.nextNode();)l.push(o.currentNode);return l}function Xg(r,l){for(let o of r)if(!a6(o,{upTo:l}))return o}function a6(r,{upTo:l}){if(getComputedStyle(r).visibility==="hidden")return!0;for(;r;){if(l!==void 0&&r===l)return!1;if(getComputedStyle(r).display==="none")return!0;r=r.parentElement}return!1}function l6(r){return r instanceof HTMLInputElement&&"select"in r}function ua(r,{select:l=!1}={}){if(r&&r.focus){let o=document.activeElement;r.focus({preventScroll:!0}),r!==o&&l6(r)&&l&&r.select()}}var Yg=o6();function o6(){let r=[];return{add(l){let o=r[0];l!==o&&(o==null||o.pause()),r=Zg(r,l),r.unshift(l)},remove(l){var o;r=Zg(r,l),(o=r[0])==null||o.resume()}}}function Zg(r,l){let o=[...r],s=o.indexOf(l);return s!==-1&&o.splice(s,1),o}function i6(r){return r.filter(l=>l.tagName!=="A")}var e0=oe(Ae(),1),s6=oe(Ys(),1),u6=oe(dt(),1),c6="Portal",zv=e0.forwardRef((r,l)=>{var h;let{container:o,...s}=r,[c,d]=e0.useState(!1);ii(()=>d(!0),[]);let f=o||c&&((h=globalThis==null?void 0:globalThis.document)==null?void 0:h.body);return f?s6.default.createPortal((0,u6.jsx)(Nn.div,{...s,ref:l}),f):null});zv.displayName=c6;var ca=oe(Ae(),1),d6=oe(Ae(),1);function f6(r,l){return d6.useReducer((o,s)=>l[o][s]??o,r)}var su=r=>{let{present:l,children:o}=r,s=p6(l),c=typeof o=="function"?o({present:s.isPresent}):ca.Children.only(o),d=Wa(s.ref,h6(c));return typeof o=="function"||s.isPresent?ca.cloneElement(c,{ref:d}):null};su.displayName="Presence";function p6(r){let[l,o]=ca.useState(),s=ca.useRef(null),c=ca.useRef(r),d=ca.useRef("none"),f=r?"mounted":"unmounted",[h,v]=f6(f,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return ca.useEffect(()=>{let b=_s(s.current);d.current=h==="mounted"?b:"none"},[h]),ii(()=>{let b=s.current,m=c.current;if(m!==r){let w=d.current,k=_s(b);r?v("MOUNT"):k==="none"||(b==null?void 0:b.display)==="none"?v("UNMOUNT"):v(m&&w!==k?"ANIMATION_OUT":"UNMOUNT"),c.current=r}},[r,v]),ii(()=>{if(l){let b,m=l.ownerDocument.defaultView??window,w=A=>{let O=_s(s.current).includes(CSS.escape(A.animationName));if(A.target===l&&O&&(v("ANIMATION_END"),!c.current)){let x=l.style.animationFillMode;l.style.animationFillMode="forwards",b=m.setTimeout(()=>{l.style.animationFillMode==="forwards"&&(l.style.animationFillMode=x)})}},k=A=>{A.target===l&&(d.current=_s(s.current))};return l.addEventListener("animationstart",k),l.addEventListener("animationcancel",w),l.addEventListener("animationend",w),()=>{m.clearTimeout(b),l.removeEventListener("animationstart",k),l.removeEventListener("animationcancel",w),l.removeEventListener("animationend",w)}}else v("ANIMATION_END")},[l,v]),{isPresent:["mounted","unmountSuspended"].includes(h),ref:ca.useCallback(b=>{s.current=b?getComputedStyle(b):null,o(b)},[])}}function _s(r){return(r==null?void 0:r.animationName)||"none"}function h6(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}var m6=oe(Ae(),1),jd=0;function g6(){m6.useEffect(()=>{let r=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",r[0]??t0()),document.body.insertAdjacentElement("beforeend",r[1]??t0()),jd++,()=>{jd===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(l=>l.remove()),jd--}},[])}function t0(){let r=document.createElement("span");return r.setAttribute("data-radix-focus-guard",""),r.tabIndex=0,r.style.outline="none",r.style.opacity="0",r.style.position="fixed",r.style.pointerEvents="none",r}var Zr=function(){return Zr=Object.assign||function(r){for(var l,o=1,s=arguments.length;o<s;o++){l=arguments[o];for(var c in l)Object.prototype.hasOwnProperty.call(l,c)&&(r[c]=l[c])}return r},Zr.apply(this,arguments)};function Lv(r,l){var o={};for(var s in r)Object.prototype.hasOwnProperty.call(r,s)&&l.indexOf(s)<0&&(o[s]=r[s]);if(r!=null&&typeof Object.getOwnPropertySymbols=="function")for(var c=0,s=Object.getOwnPropertySymbols(r);c<s.length;c++)l.indexOf(s[c])<0&&Object.prototype.propertyIsEnumerable.call(r,s[c])&&(o[s[c]]=r[s[c]]);return o}function v6(r,l,o){for(var s=0,c=l.length,d;s<c;s++)(d||!(s in l))&&(d||(d=Array.prototype.slice.call(l,0,s)),d[s]=l[s]);return r.concat(d||Array.prototype.slice.call(l))}var r0=oe(Ae()),Fn=oe(Ae()),Ms="right-scroll-bar-position",$s="width-before-scroll-bar",b6="with-scroll-bars-hidden",y6="--removed-body-scroll-bar-size";function Od(r,l){return typeof r=="function"?r(l):r&&(r.current=l),r}var k6=oe(Ae());function w6(r,l){var o=(0,k6.useState)(function(){return{value:r,callback:l,facade:{get current(){return o.value},set current(s){var c=o.value;c!==s&&(o.value=s,o.callback(s,c))}}}})[0];return o.callback=l,o.facade}var n0=oe(Ae()),x6=typeof window<"u"?n0.useLayoutEffect:n0.useEffect,a0=new WeakMap;function E6(r,l){var o=w6(null,function(s){return r.forEach(function(c){return Od(c,s)})});return x6(function(){var s=a0.get(o);if(s){var c=new Set(s),d=new Set(r),f=o.current;c.forEach(function(h){d.has(h)||Od(h,null)}),d.forEach(function(h){c.has(h)||Od(h,f)})}a0.set(o,r)},[r]),o}function C6(r){return r}function S6(r,l){l===void 0&&(l=C6);var o=[],s=!1,c={read:function(){if(s)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return o.length?o[o.length-1]:r},useMedium:function(d){var f=l(d,s);return o.push(f),function(){o=o.filter(function(h){return h!==f})}},assignSyncMedium:function(d){for(s=!0;o.length;){var f=o;o=[],f.forEach(d)}o={push:function(h){return d(h)},filter:function(){return o}}},assignMedium:function(d){s=!0;var f=[];if(o.length){var h=o;o=[],h.forEach(d),f=o}var v=function(){var m=f;f=[],m.forEach(d)},b=function(){return Promise.resolve().then(v)};b(),o={push:function(m){f.push(m),b()},filter:function(m){return f=f.filter(m),o}}}};return c}function F6(r){r===void 0&&(r={});var l=S6(null);return l.options=Zr({async:!0,ssr:!1},r),l}var D6=oe(Ae()),Iv=function(r){var l=r.sideCar,o=Lv(r,["sideCar"]);if(!l)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var s=l.read();if(!s)throw new Error("Sidecar medium not found");return D6.createElement(s,Zr({},o))};Iv.isSideCarExport=!0;function A6(r,l){return r.useMedium(l),Iv}var Mv=F6(),Td=function(){},uu=Fn.forwardRef(function(r,l){var o=Fn.useRef(null),s=Fn.useState({onScrollCapture:Td,onWheelCapture:Td,onTouchMoveCapture:Td}),c=s[0],d=s[1],f=r.forwardProps,h=r.children,v=r.className,b=r.removeScrollBar,m=r.enabled,w=r.shards,k=r.sideCar,A=r.noRelative,O=r.noIsolation,x=r.inert,V=r.allowPinchZoom,y=r.as,z=y===void 0?"div":y,M=r.gapMode,W=Lv(r,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),le=k,ee=E6([o,l]),J=Zr(Zr({},W),c);return Fn.createElement(Fn.Fragment,null,m&&Fn.createElement(le,{sideCar:Mv,removeScrollBar:b,shards:w,noRelative:A,noIsolation:O,inert:x,setCallbacks:d,allowPinchZoom:!!V,lockRef:o,gapMode:M}),f?Fn.cloneElement(Fn.Children.only(h),Zr(Zr({},J),{ref:ee})):Fn.createElement(z,Zr({},J,{className:v,ref:ee}),h))});uu.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};uu.classNames={fullWidth:$s,zeroRight:Ms};var _t=oe(Ae()),Gd=oe(Ae()),B6=oe(Ae()),N6=function(){if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function _6(){if(!document)return null;var r=document.createElement("style");r.type="text/css";var l=N6();return l&&r.setAttribute("nonce",l),r}function R6(r,l){r.styleSheet?r.styleSheet.cssText=l:r.appendChild(document.createTextNode(l))}function j6(r){var l=document.head||document.getElementsByTagName("head")[0];l.appendChild(r)}var O6=function(){var r=0,l=null;return{add:function(o){r==0&&(l=_6())&&(R6(l,o),j6(l)),r++},remove:function(){r--,!r&&l&&(l.parentNode&&l.parentNode.removeChild(l),l=null)}}},T6=function(){var r=O6();return function(l,o){B6.useEffect(function(){return r.add(l),function(){r.remove()}},[l&&o])}},$v=function(){var r=T6(),l=function(o){var s=o.styles,c=o.dynamic;return r(s,c),null};return l},P6={left:0,top:0,right:0,gap:0},Pd=function(r){return parseInt(r||"",10)||0},z6=function(r){var l=window.getComputedStyle(document.body),o=l[r==="padding"?"paddingLeft":"marginLeft"],s=l[r==="padding"?"paddingTop":"marginTop"],c=l[r==="padding"?"paddingRight":"marginRight"];return[Pd(o),Pd(s),Pd(c)]},L6=function(r){if(r===void 0&&(r="margin"),typeof window>"u")return P6;var l=z6(r),o=document.documentElement.clientWidth,s=window.innerWidth;return{left:l[0],top:l[1],right:l[2],gap:Math.max(0,s-o+l[2]-l[0])}},I6=$v(),ql="data-scroll-locked",M6=function(r,l,o,s){var c=r.left,d=r.top,f=r.right,h=r.gap;return o===void 0&&(o="margin"),`
  .`.concat(b6,` {
   overflow: hidden `).concat(s,`;
   padding-right: `).concat(h,"px ").concat(s,`;
  }
  body[`).concat(ql,`] {
    overflow: hidden `).concat(s,`;
    overscroll-behavior: contain;
    `).concat([l&&"position: relative ".concat(s,";"),o==="margin"&&`
    padding-left: `.concat(c,`px;
    padding-top: `).concat(d,`px;
    padding-right: `).concat(f,`px;
    margin-left:0;
    margin-top:0;
    margin-right: `).concat(h,"px ").concat(s,`;
    `),o==="padding"&&"padding-right: ".concat(h,"px ").concat(s,";")].filter(Boolean).join(""),`
  }
  
  .`).concat(Ms,` {
    right: `).concat(h,"px ").concat(s,`;
  }
  
  .`).concat($s,` {
    margin-right: `).concat(h,"px ").concat(s,`;
  }
  
  .`).concat(Ms," .").concat(Ms,` {
    right: 0 `).concat(s,`;
  }
  
  .`).concat($s," .").concat($s,` {
    margin-right: 0 `).concat(s,`;
  }
  
  body[`).concat(ql,`] {
    `).concat(y6,": ").concat(h,`px;
  }
`)},l0=function(){var r=parseInt(document.body.getAttribute(ql)||"0",10);return isFinite(r)?r:0},$6=function(){Gd.useEffect(function(){return document.body.setAttribute(ql,(l0()+1).toString()),function(){var r=l0()-1;r<=0?document.body.removeAttribute(ql):document.body.setAttribute(ql,r.toString())}},[])},U6=function(r){var l=r.noRelative,o=r.noImportant,s=r.gapMode,c=s===void 0?"margin":s;$6();var d=Gd.useMemo(function(){return L6(c)},[c]);return Gd.createElement(I6,{styles:M6(d,!l,c,o?"":"!important")})},Jd=!1;if(typeof window<"u")try{ti=Object.defineProperty({},"passive",{get:function(){return Jd=!0,!0}}),window.addEventListener("test",ti,ti),window.removeEventListener("test",ti,ti)}catch{Jd=!1}var ti,zl=Jd?{passive:!1}:!1,q6=function(r){return r.tagName==="TEXTAREA"},Uv=function(r,l){if(!(r instanceof Element))return!1;var o=window.getComputedStyle(r);return o[l]!=="hidden"&&!(o.overflowY===o.overflowX&&!q6(r)&&o[l]==="visible")},H6=function(r){return Uv(r,"overflowY")},V6=function(r){return Uv(r,"overflowX")},o0=function(r,l){var o=l.ownerDocument,s=l;do{typeof ShadowRoot<"u"&&s instanceof ShadowRoot&&(s=s.host);var c=qv(r,s);if(c){var d=Hv(r,s),f=d[1],h=d[2];if(f>h)return!0}s=s.parentNode}while(s&&s!==o.body);return!1},W6=function(r){var l=r.scrollTop,o=r.scrollHeight,s=r.clientHeight;return[l,o,s]},Q6=function(r){var l=r.scrollLeft,o=r.scrollWidth,s=r.clientWidth;return[l,o,s]},qv=function(r,l){return r==="v"?H6(l):V6(l)},Hv=function(r,l){return r==="v"?W6(l):Q6(l)},K6=function(r,l){return r==="h"&&l==="rtl"?-1:1},G6=function(r,l,o,s,c){var d=K6(r,window.getComputedStyle(l).direction),f=d*s,h=o.target,v=l.contains(h),b=!1,m=f>0,w=0,k=0;do{if(!h)break;var A=Hv(r,h),O=A[0],x=A[1],V=A[2],y=x-V-d*O;(O||y)&&qv(r,h)&&(w+=y,k+=O);var z=h.parentNode;h=z&&z.nodeType===Node.DOCUMENT_FRAGMENT_NODE?z.host:z}while(!v&&h!==document.body||v&&(l.contains(h)||l===h));return(m&&Math.abs(w)<1||!m&&Math.abs(k)<1)&&(b=!0),b},Rs=function(r){return"changedTouches"in r?[r.changedTouches[0].clientX,r.changedTouches[0].clientY]:[0,0]},i0=function(r){return[r.deltaX,r.deltaY]},s0=function(r){return r&&"current"in r?r.current:r},J6=function(r,l){return r[0]===l[0]&&r[1]===l[1]},X6=function(r){return`
  .block-interactivity-`.concat(r,` {pointer-events: none;}
  .allow-interactivity-`).concat(r,` {pointer-events: all;}
`)},Y6=0,Ll=[];function Z6(r){var l=_t.useRef([]),o=_t.useRef([0,0]),s=_t.useRef(),c=_t.useState(Y6++)[0],d=_t.useState($v)[0],f=_t.useRef(r);_t.useEffect(function(){f.current=r},[r]),_t.useEffect(function(){if(r.inert){document.body.classList.add("block-interactivity-".concat(c));var x=v6([r.lockRef.current],(r.shards||[]).map(s0)).filter(Boolean);return x.forEach(function(V){return V.classList.add("allow-interactivity-".concat(c))}),function(){document.body.classList.remove("block-interactivity-".concat(c)),x.forEach(function(V){return V.classList.remove("allow-interactivity-".concat(c))})}}},[r.inert,r.lockRef.current,r.shards]);var h=_t.useCallback(function(x,V){if("touches"in x&&x.touches.length===2||x.type==="wheel"&&x.ctrlKey)return!f.current.allowPinchZoom;var y=Rs(x),z=o.current,M="deltaX"in x?x.deltaX:z[0]-y[0],W="deltaY"in x?x.deltaY:z[1]-y[1],le,ee=x.target,J=Math.abs(M)>Math.abs(W)?"h":"v";if("touches"in x&&J==="h"&&ee.type==="range")return!1;var Q=window.getSelection(),ge=Q&&Q.anchorNode,be=ge?ge===ee||ge.contains(ee):!1;if(be)return!1;var _e=o0(J,ee);if(!_e)return!0;if(_e?le=J:(le=J==="v"?"h":"v",_e=o0(J,ee)),!_e)return!1;if(!s.current&&"changedTouches"in x&&(M||W)&&(s.current=le),!le)return!0;var Re=s.current||le;return G6(Re,V,x,Re==="h"?M:W)},[]),v=_t.useCallback(function(x){var V=x;if(!(!Ll.length||Ll[Ll.length-1]!==d)){var y="deltaY"in V?i0(V):Rs(V),z=l.current.filter(function(le){return le.name===V.type&&(le.target===V.target||V.target===le.shadowParent)&&J6(le.delta,y)})[0];if(z&&z.should){V.cancelable&&V.preventDefault();return}if(!z){var M=(f.current.shards||[]).map(s0).filter(Boolean).filter(function(le){return le.contains(V.target)}),W=M.length>0?h(V,M[0]):!f.current.noIsolation;W&&V.cancelable&&V.preventDefault()}}},[]),b=_t.useCallback(function(x,V,y,z){var M={name:x,delta:V,target:y,should:z,shadowParent:eE(y)};l.current.push(M),setTimeout(function(){l.current=l.current.filter(function(W){return W!==M})},1)},[]),m=_t.useCallback(function(x){o.current=Rs(x),s.current=void 0},[]),w=_t.useCallback(function(x){b(x.type,i0(x),x.target,h(x,r.lockRef.current))},[]),k=_t.useCallback(function(x){b(x.type,Rs(x),x.target,h(x,r.lockRef.current))},[]);_t.useEffect(function(){return Ll.push(d),r.setCallbacks({onScrollCapture:w,onWheelCapture:w,onTouchMoveCapture:k}),document.addEventListener("wheel",v,zl),document.addEventListener("touchmove",v,zl),document.addEventListener("touchstart",m,zl),function(){Ll=Ll.filter(function(x){return x!==d}),document.removeEventListener("wheel",v,zl),document.removeEventListener("touchmove",v,zl),document.removeEventListener("touchstart",m,zl)}},[]);var A=r.removeScrollBar,O=r.inert;return _t.createElement(_t.Fragment,null,O?_t.createElement(d,{styles:X6(c)}):null,A?_t.createElement(U6,{noRelative:r.noRelative,gapMode:r.gapMode}):null)}function eE(r){for(var l=null;r!==null;)r instanceof ShadowRoot&&(l=r.host,r=r.host),r=r.parentNode;return l}var tE=A6(Mv,Z6),Vv=r0.forwardRef(function(r,l){return r0.createElement(uu,Zr({},r,{ref:l,sideCar:tE}))});Vv.classNames=uu.classNames;var rE=Vv,nE=function(r){if(typeof document>"u")return null;var l=Array.isArray(r)?r[0]:r;return l.ownerDocument.body},Il=new WeakMap,js=new WeakMap,Os={},zd=0,Wv=function(r){return r&&(r.host||Wv(r.parentNode))},aE=function(r,l){return l.map(function(o){if(r.contains(o))return o;var s=Wv(o);return s&&r.contains(s)?s:(console.error("aria-hidden",o,"in not contained inside",r,". Doing nothing"),null)}).filter(function(o){return!!o})},lE=function(r,l,o,s){var c=aE(l,Array.isArray(r)?r:[r]);Os[o]||(Os[o]=new WeakMap);var d=Os[o],f=[],h=new Set,v=new Set(c),b=function(w){!w||h.has(w)||(h.add(w),b(w.parentNode))};c.forEach(b);var m=function(w){!w||v.has(w)||Array.prototype.forEach.call(w.children,function(k){if(h.has(k))m(k);else try{var A=k.getAttribute(s),O=A!==null&&A!=="false",x=(Il.get(k)||0)+1,V=(d.get(k)||0)+1;Il.set(k,x),d.set(k,V),f.push(k),x===1&&O&&js.set(k,!0),V===1&&k.setAttribute(o,"true"),O||k.setAttribute(s,"true")}catch(y){console.error("aria-hidden: cannot operate on ",k,y)}})};return m(l),h.clear(),zd++,function(){f.forEach(function(w){var k=Il.get(w)-1,A=d.get(w)-1;Il.set(w,k),d.set(w,A),k||(js.has(w)||w.removeAttribute(s),js.delete(w)),A||w.removeAttribute(o)}),zd--,zd||(Il=new WeakMap,Il=new WeakMap,js=new WeakMap,Os={})}},oE=function(r,l,o){o===void 0&&(o="data-aria-hidden");var s=Array.from(Array.isArray(r)?r:[r]),c=l||nE(r);return c?(s.push.apply(s,Array.from(c.querySelectorAll("[aria-live], script"))),lE(s,c,o,"aria-hidden")):function(){return null}},ir=oe(Ae(),1),u0=oe(dt(),1);function iE(r){let l=sE(r),o=ir.forwardRef((s,c)=>{let{children:d,...f}=s,h=ir.Children.toArray(d),v=h.find(cE);if(v){let b=v.props.children,m=h.map(w=>w===v?ir.Children.count(b)>1?ir.Children.only(null):ir.isValidElement(b)?b.props.children:null:w);return(0,u0.jsx)(l,{...f,ref:c,children:ir.isValidElement(b)?ir.cloneElement(b,void 0,m):null})}return(0,u0.jsx)(l,{...f,ref:c,children:d})});return o.displayName=`${r}.Slot`,o}function sE(r){let l=ir.forwardRef((o,s)=>{let{children:c,...d}=o;if(ir.isValidElement(c)){let f=fE(c),h=dE(d,c.props);return c.type!==ir.Fragment&&(h.ref=s?eu(s,f):f),ir.cloneElement(c,h)}return ir.Children.count(c)>1?ir.Children.only(null):null});return l.displayName=`${r}.SlotClone`,l}var uE=Symbol("radix.slottable");function cE(r){return ir.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===uE}function dE(r,l){let o={...l};for(let s in l){let c=r[s],d=l[s];/^on[A-Z]/.test(s)?c&&d?o[s]=(...f)=>{let h=d(...f);return c(...f),h}:c&&(o[s]=c):s==="style"?o[s]={...c,...d}:s==="className"&&(o[s]=[c,d].filter(Boolean).join(" "))}return{...r,...o}}function fE(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}var it=oe(dt(),1),cu="Dialog",[Qv]=S2(cu),[pE,Hr]=Qv(cu),Kv=r=>{let{__scopeDialog:l,children:o,open:s,defaultOpen:c,onOpenChange:d,modal:f=!0}=r,h=bt.useRef(null),v=bt.useRef(null),[b,m]=_2({prop:s,defaultProp:c??!1,onChange:d,caller:cu});return(0,it.jsx)(pE,{scope:l,triggerRef:h,contentRef:v,contentId:Bd(),titleId:Bd(),descriptionId:Bd(),open:b,onOpenChange:m,onOpenToggle:bt.useCallback(()=>m(w=>!w),[m]),modal:f,children:o})};Kv.displayName=cu;var Gv="DialogTrigger",hE=bt.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=Hr(Gv,o),d=Wa(l,c.triggerRef);return(0,it.jsx)(Nn.button,{type:"button","aria-haspopup":"dialog","aria-expanded":c.open,"aria-controls":c.contentId,"data-state":mf(c.open),...s,ref:d,onClick:fa(r.onClick,c.onOpenToggle)})});hE.displayName=Gv;var pf="DialogPortal",[mE,Jv]=Qv(pf,{forceMount:void 0}),Xv=r=>{let{__scopeDialog:l,forceMount:o,children:s,container:c}=r,d=Hr(pf,l);return(0,it.jsx)(mE,{scope:l,forceMount:o,children:bt.Children.map(s,f=>(0,it.jsx)(su,{present:o||d.open,children:(0,it.jsx)(zv,{asChild:!0,container:c,children:f})}))})};Xv.displayName=pf;var Js="DialogOverlay",Yv=bt.forwardRef((r,l)=>{let o=Jv(Js,r.__scopeDialog),{forceMount:s=o.forceMount,...c}=r,d=Hr(Js,r.__scopeDialog);return d.modal?(0,it.jsx)(su,{present:s||d.open,children:(0,it.jsx)(vE,{...c,ref:l})}):null});Yv.displayName=Js;var gE=iE("DialogOverlay.RemoveScroll"),vE=bt.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=Hr(Js,o);return(0,it.jsx)(rE,{as:gE,allowPinchZoom:!0,shards:[c.contentRef],children:(0,it.jsx)(Nn.div,{"data-state":mf(c.open),...s,ref:l,style:{pointerEvents:"auto",...s.style}})})}),Va="DialogContent",Zv=bt.forwardRef((r,l)=>{let o=Jv(Va,r.__scopeDialog),{forceMount:s=o.forceMount,...c}=r,d=Hr(Va,r.__scopeDialog);return(0,it.jsx)(su,{present:s||d.open,children:d.modal?(0,it.jsx)(bE,{...c,ref:l}):(0,it.jsx)(yE,{...c,ref:l})})});Zv.displayName=Va;var bE=bt.forwardRef((r,l)=>{let o=Hr(Va,r.__scopeDialog),s=bt.useRef(null),c=Wa(l,o.contentRef,s);return bt.useEffect(()=>{let d=s.current;if(d)return oE(d)},[]),(0,it.jsx)(eb,{...r,ref:c,trapFocus:o.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:fa(r.onCloseAutoFocus,d=>{var f;d.preventDefault(),(f=o.triggerRef.current)==null||f.focus()}),onPointerDownOutside:fa(r.onPointerDownOutside,d=>{let f=d.detail.originalEvent,h=f.button===0&&f.ctrlKey===!0;(f.button===2||h)&&d.preventDefault()}),onFocusOutside:fa(r.onFocusOutside,d=>d.preventDefault())})}),yE=bt.forwardRef((r,l)=>{let o=Hr(Va,r.__scopeDialog),s=bt.useRef(!1),c=bt.useRef(!1);return(0,it.jsx)(eb,{...r,ref:l,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:d=>{var f,h;(f=r.onCloseAutoFocus)==null||f.call(r,d),d.defaultPrevented||(s.current||((h=o.triggerRef.current)==null||h.focus()),d.preventDefault()),s.current=!1,c.current=!1},onInteractOutside:d=>{var h,v;(h=r.onInteractOutside)==null||h.call(r,d),d.defaultPrevented||(s.current=!0,d.detail.originalEvent.type==="pointerdown"&&(c.current=!0));let f=d.target;(v=o.triggerRef.current)!=null&&v.contains(f)&&d.preventDefault(),d.detail.originalEvent.type==="focusin"&&c.current&&d.preventDefault()}})}),eb=bt.forwardRef((r,l)=>{let{__scopeDialog:o,trapFocus:s,onOpenAutoFocus:c,onCloseAutoFocus:d,...f}=r,h=Hr(Va,o),v=bt.useRef(null),b=Wa(l,v);return g6(),(0,it.jsxs)(it.Fragment,{children:[(0,it.jsx)(Tv,{asChild:!0,loop:!0,trapped:s,onMountAutoFocus:c,onUnmountAutoFocus:d,children:(0,it.jsx)(jv,{role:"dialog",id:h.contentId,"aria-describedby":h.descriptionId,"aria-labelledby":h.titleId,"data-state":mf(h.open),...f,ref:b,onDismiss:()=>h.onOpenChange(!1)})}),(0,it.jsxs)(it.Fragment,{children:[(0,it.jsx)(kE,{titleId:h.titleId}),(0,it.jsx)(xE,{contentRef:v,descriptionId:h.descriptionId})]})]})}),hf="DialogTitle",tb=bt.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=Hr(hf,o);return(0,it.jsx)(Nn.h2,{id:c.titleId,...s,ref:l})});tb.displayName=hf;var rb="DialogDescription",nb=bt.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=Hr(rb,o);return(0,it.jsx)(Nn.p,{id:c.descriptionId,...s,ref:l})});nb.displayName=rb;var ab="DialogClose",lb=bt.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=Hr(ab,o);return(0,it.jsx)(Nn.button,{type:"button",...s,ref:l,onClick:fa(r.onClick,()=>c.onOpenChange(!1))})});lb.displayName=ab;function mf(r){return r?"open":"closed"}var ob="DialogTitleWarning",[p7,ib]=C2(ob,{contentName:Va,titleName:hf,docsSlug:"dialog"}),kE=({titleId:r})=>{let l=ib(ob),o=`\`${l.contentName}\` requires a \`${l.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${l.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${l.docsSlug}`;return bt.useEffect(()=>{r&&(document.getElementById(r)||console.error(o))},[o,r]),null},wE="DialogDescriptionWarning",xE=({contentRef:r,descriptionId:l})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${ib(wE).contentName}}.`;return bt.useEffect(()=>{var c;let s=(c=r.current)==null?void 0:c.getAttribute("aria-describedby");l&&s&&(document.getElementById(l)||console.warn(o))},[o,r,l]),null},EE=Kv,CE=Xv,SE=Yv,FE=Zv,DE=tb,AE=nb,BE=lb,kr=oe(dt(),1);function gf({...r}){return(0,kr.jsx)(EE,{"data-slot":"dialog",...r})}function NE({...r}){let l=Is.useContext(Yd);return l?(0,kr.jsx)(CE,{"data-slot":"dialog-portal",container:l,...r}):null}function _E({children:r}){let l=Is.useContext(Yd),[o,s]=Is.useState(!1);return Is.useEffect(()=>s(!0),[]),o&&l?(0,E2.createPortal)(r,l):null}function RE({className:r,...l}){return(0,kr.jsx)(SE,{"data-slot":"dialog-overlay",className:Xt("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",r),...l})}function vf({className:r,children:l,showCloseButton:o=!0,singleContainer:s=!1,...c}){return(0,kr.jsxs)(s?_E:NE,{"data-slot":"dialog-portal",children:[(0,kr.jsx)(RE,{}),(0,kr.jsxs)(FE,{"data-slot":"dialog-content",className:Xt("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",r),...c,children:[l,o&&(0,kr.jsxs)(BE,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,kr.jsx)(Ev,{}),(0,kr.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function jE({className:r,...l}){return(0,kr.jsx)("div",{"data-slot":"dialog-header",className:Xt("flex flex-col gap-2 text-center sm:text-left",r),...l})}function sb({className:r,...l}){return(0,kr.jsx)("div",{"data-slot":"dialog-footer",className:Xt("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",r),...l})}function bf({className:r,...l}){return(0,kr.jsx)(DE,{"data-slot":"dialog-title",className:Xt("text-lg leading-none font-semibold",r),...l})}function yf({className:r,...l}){return(0,kr.jsx)(AE,{"data-slot":"dialog-description",className:Xt("text-muted-foreground text-sm",r),...l})}var $e=oe(dt(),1),Ld="image/jpeg,image/png,image/webp",OE={camera:"拍照入口",album:"相册或文件",paste:"剪贴板",drop:"拖放"};function TE(r){var o,s,c;let l=r;return((o=l==null?void 0:l.response)==null?void 0:o.status)===400&&((s=l.response.data)==null?void 0:s.detail)==="Bad Request"?"照片请求格式未被接收，请重新选择 JPEG、PNG 或 WebP 图片":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((l==null?void 0:l.code)||"")||[502,504].includes(((c=l==null?void 0:l.response)==null?void 0:c.status)||0)?"暂未收到照片保存回执，可点击重试上传。":yr(r)}function PE({target:r,name:l,photos:o=[],canUpload:s,onBusy:c,onPhotoSaved:d,children:f}){let h=(0,qr.useRef)(null),v=(0,qr.useRef)(null),b=(0,qr.useRef)(null),[m,w]=(0,qr.useState)(!1),[k,A]=(0,qr.useState)(!1),[O,x]=(0,qr.useState)([]),[V,y]=(0,qr.useState)(""),[z,M]=(0,qr.useState)(""),[W,le]=(0,qr.useState)(null),ee=o.length>=6,J=ee?"已达到每条 6 张照片上限":void 0,Q=!s||m||ee||O.length>0;(0,qr.useEffect)(()=>()=>{var G;return(G=b.current)==null?void 0:G.abort()},[]);async function ge(G){if(!s||b.current||!G.length)return;let pe=new AbortController;b.current=pe,w(!0),y(""),M(""),x([]),c(!0);let xe=0;try{for(;xe<G.length;xe++){let R=G[xe],q=await a2(r,R.file,R.source,R.id,pe.signal);d(r,q)}M(`已保存 ${G.length} 张`)}catch(R){pe.signal.aborted||(x(G.slice(xe)),y(`${G[xe].file.name}：${TE(R)}`))}finally{b.current=null,w(!1),c(!1)}}function be(G,pe){if(!G.length||Q||b.current)return;if(M(""),G.length+o.length>6){y(`每条记录最多 6 张，还可添加 ${6-o.length} 张。`);return}let xe=G.find(R=>!Ld.split(",").includes(R.type)||!R.size||R.size>10485760);if(xe){y(`${xe.name}：请选择 JPEG、PNG 或 WebP 图片，每张不超过 ${10485760/1024/1024} MB。`);return}ge(G.map(R=>({file:R,source:pe,id:Wl()})))}function _e(G){if(!G.currentTarget.contains(G.target))return;let pe=Array.from(G.clipboardData.files),xe=pe.length?pe:Array.from(G.clipboardData.items).filter(R=>R.kind==="file").map(R=>R.getAsFile()).filter(R=>R!==null);xe.length&&!Q&&(G.preventDefault(),be(xe,"paste"))}function Re(G){G.dataTransfer.types.includes("Files")&&(G.preventDefault(),A(!1),G.currentTarget.contains(G.target)&&be(Array.from(G.dataTransfer.files),"drop"))}return(0,$e.jsxs)("article",{className:`stocktake-row stocktake-photo-row${k?" is-dragging":""}`,"aria-label":`${l}盘点`,tabIndex:s?0:void 0,onPaste:_e,onDrop:Re,onDragOver:G=>{!G.dataTransfer.types.includes("Files")||!G.currentTarget.contains(G.target)||(G.preventDefault(),G.dataTransfer.dropEffect=Q?"none":"copy",Q||A(!0))},onDragLeave:G=>{(!(G.relatedTarget instanceof Node)||!G.currentTarget.contains(G.relatedTarget))&&A(!1)},children:[f(s&&(0,$e.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${l}核验照片上传`,title:J,children:[(0,$e.jsx)("input",{ref:h,type:"file",hidden:!0,accept:Ld,capture:"environment",disabled:Q,"aria-label":`拍摄${l}核验照片`,onChange:G=>{let pe=Array.from(G.target.files||[]);G.target.value="",be(pe,"camera")}}),(0,$e.jsx)("input",{ref:v,type:"file",hidden:!0,accept:Ld,multiple:!0,disabled:Q,"aria-label":`选择${l}核验照片`,onChange:G=>{let pe=Array.from(G.target.files||[]);G.target.value="",be(pe,"album")}}),O.length>0?(0,$e.jsxs)($e.Fragment,{children:[(0,$e.jsx)(Ie,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"重试上传",title:"重试上传",onClick:()=>void ge(O),children:(0,$e.jsx)(Qx,{})}),(0,$e.jsx)(Ie,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"取消重试",title:"取消重试",onClick:()=>{x([]),y("")},children:(0,$e.jsx)(Ev,{})})]}):(0,$e.jsxs)($e.Fragment,{children:[(0,$e.jsx)(Ie,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"拍照","aria-description":J,title:J||"拍摄核验照片",disabled:Q,onClick:()=>{var G;return(G=h.current)==null?void 0:G.click()},children:m?(0,$e.jsx)($l,{className:"animate-spin","aria-hidden":"true"}):(0,$e.jsx)(_x,{"aria-hidden":"true"})}),(0,$e.jsx)(Ie,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"选择相册","aria-description":J,title:J||"从相册或文件选择照片",disabled:Q,onClick:()=>{var G;return(G=v.current)==null?void 0:G.click()},children:(0,$e.jsx)(Mx,{"aria-hidden":"true"})})]}),(0,$e.jsx)("span",{role:"status",className:"sr-only",children:m?"保存照片中":z})]}),o.length>0&&(0,$e.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${l}核验照片`,children:o.map((G,pe)=>(0,$e.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`查看${l}第 ${pe+1} 张核验照片`,onClick:()=>le(G),children:[(0,$e.jsx)(c0,{url:qg(r,G.id,"thumbnail"),thumbnail:!0}),pe===0&&o.length>1&&(0,$e.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:o.length})]},G.id))})),V&&(0,$e.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:V}),W&&(0,$e.jsx)(gf,{open:!0,onOpenChange:G=>{G||le(null)},children:(0,$e.jsxs)(vf,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,$e.jsxs)(jE,{children:[(0,$e.jsxs)(bf,{children:[l," · 核验照片"]}),(0,$e.jsxs)(yf,{children:[OE[W.source]," · ",W.uploadedBy," · 登记于 ",new Date(W.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,$e.jsx)(c0,{url:qg(r,W.id,"original")})]})})]})}function c0({url:r,thumbnail:l=!1}){let[o,s]=(0,qr.useState)(!1);return o?l?(0,$e.jsx)(Lx,{"aria-hidden":"true"}):(0,$e.jsxs)("div",{className:"stocktake-evidence-status",children:["照片加载失败 ",(0,$e.jsx)(Ie,{variant:"outline",onClick:()=>s(!1),children:"重新加载"})]}):(0,$e.jsx)("img",{src:r,alt:l?"":"带水印的盘点核验照片",loading:l?"lazy":void 0,decoding:"async",onError:()=>s(!0),className:l?"":"mx-auto max-h-[65dvh] max-w-full object-contain"})}var Ce=oe(dt(),1),zE=(0,Gt.memo)(function({line:r,month:l,scope:o="sample",readOnly:s,syncState:c,syncWorkerEnabled:d,searchPeople:f,onSaved:h,onPhotoSaved:v,onBusy:b,drafts:m}){let w=c??x2(r),k=Zs(),A=Ha(k,"update",r.inventory),O=Ha(k,"confirm",r.inventory),x=`${o}:${l}:${r.inventory.building}:${r.inventory.recordId}`,V=(0,Gt.useId)(),y=r.status==="confirmed"||s||!A&&!O?void 0:m.get(x),z=r.inventory.unit,M=y&&!y.retry&&Id(r,y)?{...y,baseVersion:r.version,quantityUnit:z,quantity:""}:y,[W,le]=(0,Gt.useState)((M==null?void 0:M.quantity)??(r.actualQuantity===null?"":String(r.actualQuantity))),[ee,J]=(0,Gt.useState)(M?M.person:r.confirmer),[Q,ge]=(0,Gt.useState)(!1),[be,_e]=(0,Gt.useState)((M==null?void 0:M.note)??r.note),[,Re]=(0,Gt.useState)(0),[G,pe]=(0,Gt.useState)(M!=null&&M.retry?"error":"ready"),[xe,R]=(0,Gt.useState)(null),[q,B]=(0,Gt.useState)(M!=null&&M.retry?"上次保存结果待核对，请使用原请求重试。":""),fe=h0(r,{quantity:W,person:ee,note:be}),ve=(0,Gt.useRef)(!1),ae=(0,Gt.useRef)((M==null?void 0:M.retry)??null),[C,T]=(0,Gt.useState)(r.version);C!==r.version&&(T(r.version),!M&&!ae.current&&(le(r.actualQuantity===null?"":String(r.actualQuantity)),J(r.confirmer),_e(r.note))),(0,Gt.useEffect)(()=>{if(s||!A&&!O)return;if(!fe&&!ae.current){m.delete(x);return}m.set(x,{baseVersion:(M==null?void 0:M.baseVersion)??r.version,quantityUnit:ae.current?M==null?void 0:M.quantityUnit:z,quantity:W,person:ee,note:be,dirty:fe,retry:ae.current});let te=m instanceof lr?m.issue(x):"";te&&(B(te),pe("error"))},[m,x,W,ee,be,fe,z,s,A,O]),(0,Gt.useEffect)(()=>{r.status==="confirmed"&&(le(String(r.actualQuantity)),J(r.confirmer),_e(r.note),m instanceof lr?m.clearConfirmed(x):m.delete(x))},[r.status,r.actualQuantity,r.confirmer,r.note,m,x]);let $=!!ae.current,Z;try{Z=ae.current?JSON.parse(ae.current.signature)[0]:void 0}catch{}let X=m instanceof lr?m.issue(x):"",Y=o==="review"&&m instanceof lr&&!!m.readTask(`bulk:review:${l}:${r.inventory.building}`),Se=(M==null?void 0:M.baseVersion)!==void 0&&M.baseVersion!==r.version&&!$,He=Q||!!Y||s||!A&&!O||r.status==="confirmed"||G==="submitting"||m instanceof lr&&m.recoveryBlocked(x)||Se,Me=!s&&(A||O)&&!Y&&!$&&G!=="submitting"&&!(m instanceof lr&&m.recoveryBlocked(x)),tt=!!Y||$||Se||!!X||s||!A&&!O||r.status==="confirmed"||G==="submitting",Ve=W.trim()&&Number.isFinite(Number(W))?Math.round((Number(W)-r.inventory.quantity)*1e3)/1e3:null,xr=()=>{pe("ready"),B("")};async function yt(te){var jr;if(ve.current||He||ae.current&&Z!==te)return;let Ge=!!ae.current;if(te==="confirm"?!O:!A)return;let nt;try{if(nt=ae.current?ae.current.request.actualQuantity:m0(W),te==="confirm"&&!ae.current){if(nt===null)throw new Error("请填写实际数量");if(!ee)throw new Error("请从在职员工中选择确认人");if(Ve!==0&&!be.trim())throw new Error("请填写差异说明")}}catch(ut){pe("error"),B(yr(ut));return}let Je={scope:o,month:l,building:r.inventory.building,recordId:r.inventory.recordId,expectedVersion:r.version,...te==="confirm"?{expectedBookQuantity:r.inventory.quantity}:{},actualQuantity:nt,confirmer:ee,note:be};ae.current=b2(te,Je,ae.current,()=>Wl()),m.set(x,{quantityUnit:Ge?M==null?void 0:M.quantityUnit:z,quantity:W,person:ee,note:be,dirty:fe,retry:ae.current});try{m instanceof lr&&m.assertSaved(x)}catch(ut){Ge||(ae.current=null,m.set(x,{baseVersion:r.version,quantityUnit:z,quantity:W,person:ee,note:be,dirty:fe,retry:null})),pe("error"),B(yr(ut));return}ve.current=!0,pe("submitting"),R(te),B(""),b(r.inventory.recordId,!0);try{let ut=await p2(te,ae.current.request);ae.current=null,y2(m,x,ut.line,{quantity:ut.line.inventory.unit===z?W:"",person:ee,note:be}),h(ut.line,ut.sheetVersion);let Pt=m instanceof lr?m.issue(x):"";B(Pt),pe(Pt?"error":"success")}catch(ut){let Pt=(jr=ut==null?void 0:ut.response)==null?void 0:jr.status;!Ge&&Pt&&[400,403,404,409,422].includes(Pt)&&(ae.current=null,m.set(x,{baseVersion:r.version,quantityUnit:z,quantity:W,person:ee,note:be,dirty:fe,retry:null})),pe("error"),B(yr(ut))}finally{ve.current=!1,R(null),b(r.inventory.recordId,!1)}}let rt=(te,Ge)=>{var nt;return(0,Ce.jsxs)(Ce.Fragment,{children:[(0,Ce.jsxs)("div",{className:"stocktake-item",children:[(0,Ce.jsx)("strong",{title:r.inventory.name,children:r.inventory.name}),(0,Ce.jsx)("small",{children:[r.inventory.sku,r.inventory.specification].filter(Boolean).join(" · ")}),(0,Ce.jsx)("span",{className:"stocktake-mobile-location",children:r.inventory.location}),Ge]}),(0,Ce.jsx)("span",{className:"stocktake-location",children:r.inventory.location||"—"}),(0,Ce.jsx)("div",{className:"stocktake-reasons",children:r.reasons.map(Je=>(0,Ce.jsx)(ni,{variant:"outline",className:Je==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:Je==="random"?"抽查":"变动"},Je))}),(0,Ce.jsxs)("div",{className:"stocktake-number",children:[(0,Ce.jsx)("span",{className:"stocktake-mobile-label",children:"台账"}),r.inventory.quantity,(0,Ce.jsx)("small",{children:r.inventory.unit})]}),(0,Ce.jsxs)("div",{className:"stocktake-actual",children:[(0,Ce.jsxs)("label",{children:[(0,Ce.jsx)("span",{className:"stocktake-mobile-label",children:"实盘"}),r.quantityReviewRequired&&(0,Ce.jsxs)("small",{children:["单位已变更，请按",z||"新单位","重新填写数量"]}),(0,Ce.jsx)(Hl,{"aria-label":`${r.inventory.name}实际数量`,inputMode:"decimal",value:W,placeholder:"数量",disabled:tt,onChange:Je=>{le(Je.target.value),xr()}})]}),te]}),(0,Ce.jsxs)("div",{className:`stocktake-number ${Ve?"stocktake-difference":""}`,children:[(0,Ce.jsx)("span",{className:"stocktake-mobile-label",children:"差异"}),Ve===null?"—":Ve>0?`+${Ve}`:Ve]}),(0,Ce.jsxs)("div",{className:"stocktake-confirmer",children:[(0,Ce.jsx)("span",{className:"stocktake-mobile-label",children:"确认人"}),r.status==="confirmed"?(0,Ce.jsxs)("span",{children:[(nt=r.confirmer)==null?void 0:nt.name,(0,Ce.jsx)("small",{className:"stocktake-confirmed-time",children:r.confirmedAt?new Date(r.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,Ce.jsx)(Av,{label:`${r.inventory.name}确认人`,value:ee,disabled:tt,search:f,onChange:Je=>{J(Je),xr()}})]}),(0,Ce.jsx)("div",{className:"stocktake-row-actions",children:r.status==="confirmed"?d&&w==="error"?(0,Ce.jsx)(ni,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"已确认 · 结果待核对"}):d&&(w==="pending"||w==="syncing")?(0,Ce.jsx)(ni,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"已确认 · 后台同步中"}):(0,Ce.jsx)(ni,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"已确认"}):(0,Ce.jsxs)(Ce.Fragment,{children:[A&&(0,Ce.jsx)(Ie,{size:"sm",variant:"ghost",disabled:He||!A||$&&Z!=="draft",onClick:()=>void yt("draft"),children:G==="submitting"&&xe==="draft"?"暂存中":$&&Z==="draft"?"核对原暂存":"暂存"}),O&&(0,Ce.jsx)(Ie,{size:"sm",disabled:He||!O||$&&Z!=="confirm",onClick:()=>void yt("confirm"),children:G==="submitting"&&xe==="confirm"?"确认中":$&&Z==="confirm"?"核对原确认":"确认"})]})}),(be.length>0||Ve!==null&&Ve!==0)&&(0,Ce.jsxs)("label",{className:"stocktake-line-note",children:[(0,Ce.jsx)("span",{children:"差异说明"}),(0,Ce.jsx)(Hl,{"aria-label":`${r.inventory.name}差异说明`,value:be,disabled:tt,maxLength:1e3,onChange:Je=>{_e(Je.target.value),xr()}})]}),Y&&(0,Ce.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"本楼批量请求结果待核对，请打开批量确认查询原任务。"}),$&&Z==="refresh-line"&&(0,Ce.jsx)(Ie,{size:"sm",variant:"outline",disabled:He||!A,onClick:()=>void yt("refresh-line"),children:"核对原台账刷新"}),X&&(0,Ce.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[X,m instanceof lr&&m.canDiscardObsoleteDraft(x)&&(0,Ce.jsx)(Ie,{size:"sm",variant:"outline",disabled:s||!A&&!O||!!Y||$||G==="submitting",onClick:()=>{if(!(s||!A&&!O||Y||$||G==="submitting")){if(!m.discardObsoleteDraft(x)){B("旧草稿未能清理，原记录已保留"),pe("error");return}le(r.actualQuantity===null?"":String(r.actualQuantity)),J(r.confirmer),_e(r.note),B(""),pe("ready"),Re(Je=>Je+1)}},children:"放弃旧草稿，重新核对"})]}),Se&&(0,Ce.jsxs)("div",{role:"alert",children:["服务器盘点数据已更新，原草稿已保留。",(0,Ce.jsx)(Ie,{variant:"outline",size:"sm",disabled:!Me,onClick:()=>{if(!k2(m,x,Me)){B("原草稿未能清理，内容已保留，请重试"),pe("error");return}le(r.actualQuantity===null?"":String(r.actualQuantity)),J(r.confirmer),_e(r.note),B(""),pe("ready")},children:"使用服务器最新数据"})]}),(fe||G==="error"||G==="success")&&r.status!=="confirmed"&&(0,Ce.jsx)("div",{className:"stocktake-line-feedback",role:G==="error"?"alert":"status",children:G==="error"?(0,Ce.jsxs)(Ce.Fragment,{children:[(0,Ce.jsx)("span",{children:q}),A&&!$&&q.includes("库存已变化")&&(0,Ce.jsx)(Ie,{size:"sm",variant:"outline",onClick:()=>void yt("refresh-line"),children:"更新台账数量"})]}):G==="success"&&!fe?"草稿已保存":fe?"未保存":null})]})};return(0,Ce.jsx)(PE,{target:{month:l,building:r.inventory.building,recordId:r.inventory.recordId,scope:o},name:r.inventory.name,photos:r.photos,canUpload:!tt&&A,onBusy:te=>{ge(te),b(`photo:${x}:${V}`,te)},onPhotoSaved:v,children:rt})}),Ml=oe(dt(),1);function LE({month:r,onChange:l,label:o,disabled:s=!1}){let c=Xd();return(0,Ml.jsxs)("div",{role:"group","aria-label":`${o}切换`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,Ml.jsx)(Ie,{variant:"ghost",size:"icon-sm","aria-label":`${o}上个月`,disabled:s||r<="2000-01",onClick:()=>l(og(r,-1)),children:(0,Ml.jsx)(wv,{})}),(0,Ml.jsx)(Hl,{"aria-label":o,type:"month",value:r,min:"2000-01",max:c,disabled:s,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:d=>{let f=d.target.value;f&&p0(f,c)===f&&l(f)}}),(0,Ml.jsx)(Ie,{variant:"ghost",size:"icon-sm","aria-label":`${o}下个月`,disabled:s||r>=c,onClick:()=>l(og(r,1)),children:(0,Ml.jsx)(xv,{})})]})}var sa=oe(Ae(),1),ct=oe(dt(),1);function IE({open:r,onOpenChange:l,sheet:o,drafts:s,searchPeople:c,onSubmitting:d,onSaved:f,onAccepted:h}){var pe,xe,R,q;let v=s instanceof lr?s:null,b=`bulk:review:${o.month}:${o.building}`,m=v==null?void 0:v.readTask(b),w=(pe=m==null?void 0:m.retry)==null?void 0:pe.request,k=!m||!!(w&&w.month===o.month&&w.building===o.building&&w.scope==="review"&&typeof w.clientMutationId=="string"&&Array.isArray(w.lines)||!w&&((xe=m.accepted)==null?void 0:xe.month)===o.month&&((R=m.accepted)==null?void 0:R.building)===o.building&&typeof((q=m.accepted)==null?void 0:q.id)=="string"),[A,O]=(0,sa.useState)(k&&(w==null?void 0:w.confirmer)||null),[x,V]=(0,sa.useState)("ready"),[y,z]=(0,sa.useState)(""),[M,W]=(0,sa.useState)([]),le=(0,sa.useRef)(!1),ee=(0,sa.useRef)(k&&(m==null?void 0:m.accepted)||null),J=(0,sa.useRef)(k&&(m==null?void 0:m.retry)||null),Q=o.lines.filter(B=>B.status==="draft"),ge=Ia(Zs(),"confirm",Q);(0,sa.useEffect)(()=>{var B;r&&(V("ready"),z(""),o.bulkTask&&["queued","running"].includes(o.bulkTask.status)?(ee.current=o.bulkTask,O(o.bulkTask.confirmer||null),Re()):(B=o.bulkTask)!=null&&B.confirmer&&O(o.bulkTask.confirmer))},[r]);let be=B=>`review:${o.month}:${o.building}:${B}`,_e=B=>{var ae,C,T;let fe=((ae=ee.current)==null?void 0:ae.status)==="success"?ee.current.failures??[]:((C=B.latestBulk)==null?void 0:C.failures)??[],ve=((T=J.current)==null?void 0:T.request.lines.map($=>$.recordId))??Q.map($=>$.inventory.recordId);for(let $ of Ek(B.lines,ve,fe))s.delete(be($));J.current=null,ee.current=null,v==null||v.deleteTask(b),f(B),W(fe),V("success")};async function Re(){var fe,ve;if(le.current)return;if(!k||v!=null&&v.recoveryBlocked(b)){z((v==null?void 0:v.issue(b))||"原批量请求记录无法核验，请联系管理员；原记录已保留"),V("error");return}let B=!!(J.current||ee.current);z("");try{let ae=X=>{ee.current=X.status==="error"?null:X,v==null||v.saveTask(b,{retry:J.current,accepted:ee.current}),V("accepted"),h==null||h(X)};if(ee.current){le.current=!0,V("accepted"),d(!0);let X=await Dv(ee.current,ae);_e(X);return}if(!J.current&&Q.some(X=>{var Y;return(Y=s.get(be(X.inventory.recordId)))==null?void 0:Y.retry}))throw new Error("请先核对原单条盘点请求，再办理批量确认");if(!ge)throw new Error("当前权限不能确认所选盘点条目");if(!A)throw new Error("请从在职员工中选择确认人");let C=((fe=J.current)==null?void 0:fe.request.lines)||Bk(o,s),T={scope:"review",month:o.month,building:o.building,expectedVersion:o.version,confirmer:A,lines:C},$=JSON.stringify(T);J.current||(J.current={signature:$,request:{...T,clientMutationId:Wl()}}),v==null||v.saveTask(b,{retry:J.current,accepted:ee.current}),v==null||v.assertSaved(b),le.current=!0,V("submitting"),d(!0);let Z=await u2(J.current.request,ae);_e(Z)}catch(ae){let C=(ve=ae==null?void 0:ae.response)==null?void 0:ve.status;J.current&&!B&&!ee.current&&(!le.current||C&&[400,403,404,409,422].includes(C))&&(J.current=null,v==null||v.deleteTask(b)),z(yr(ae)),V("error")}finally{le.current=!1,d(!1)}}let G=B=>{x==="submitting"||x==="accepted"||(B&&(V("ready"),z("")),l(B))};return(0,ct.jsx)(gf,{open:r,onOpenChange:G,children:(0,ct.jsxs)(vf,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,ct.jsx)(bf,{children:x==="success"?M.length?"核盘部分确认":"核盘已确认":"一键确认库存核盘"}),(0,ct.jsx)(yf,{className:"sr-only",children:"确认当前楼栋全部待确认库存条目"}),x==="success"?M.length?(0,ct.jsxs)("div",{className:"space-y-2",children:[(0,ct.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[o.building,"库存核盘部分确认：",M.length," 项未确认，仍为草稿可单独重试；已确认项飞书同步中"]}),(0,ct.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:M.map(B=>(0,ct.jsxs)("li",{children:[B.name,"：",B.reason]},B.recordId))})]}):(0,ct.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[o.building,"库存核盘已确认，飞书同步中"]}):(0,ct.jsxs)(ct.Fragment,{children:[(0,ct.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,ct.jsxs)("span",{children:[o.month," · ",o.building]}),(0,ct.jsxs)("strong",{children:[Q.length," 项待确认"]})]}),(0,ct.jsx)("p",{className:"text-sm text-slate-600",children:"确认本楼全部待确认条目（含其他分页）。手填数量保留，空白数量按台账补齐。"}),(0,ct.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,ct.jsx)("span",{children:"批量确认人"}),(0,ct.jsx)(Av,{label:"批量确认人",value:A,onChange:O,search:c,disabled:x==="submitting"||x==="accepted"||!!J.current})]}),x==="accepted"&&(0,ct.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"请求已受理，正在核查人员和库存…"}),y&&(0,ct.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:y})]}),(0,ct.jsxs)(sb,{children:[(0,ct.jsx)(Ie,{variant:"outline",disabled:x==="submitting"||x==="accepted",onClick:()=>G(!1),children:x==="success"?"关闭":"取消"}),x!=="success"&&(0,ct.jsx)(Ie,{disabled:x==="submitting"||x==="accepted"||!ee.current&&!ge||!Q.length&&!ee.current&&!J.current,onClick:()=>void Re(),children:x==="accepted"?"处理中…":x==="submitting"?"正在提交…":ee.current?"查询处理结果":J.current?"核对原批量请求":"确认本楼全部条目"})]})]})})}var ri=oe(Ae(),1),Wt=oe(dt(),1);function ME({open:r,onOpenChange:l,sheet:o,onSubmitting:s,onSaved:c}){let d=yv(Zs(),o),[f,h]=(0,ri.useState)("ready"),[v,b]=(0,ri.useState)(""),m=(0,ri.useRef)(!1),w=(0,ri.useRef)(null);(0,ri.useEffect)(()=>{r&&(h("ready"),b(""))},[r]);let k=o.latestBulk;async function A(){if(!(!d||m.current||!k||k.status!=="confirmed")){m.current=!0,h("submitting"),b(""),s(!0);try{(!w.current||w.current.batchId!==k.id||w.current.expectedVersion!==o.version)&&(w.current={month:o.month,building:o.building,scope:"review",expectedVersion:o.version,batchId:k.id,clientMutationId:Wl()}),c(await c2(w.current)),w.current=null,h("success")}catch(O){b(yr(O)),h("error")}finally{m.current=!1,s(!1)}}}return(0,Wt.jsx)(gf,{open:r,onOpenChange:O=>{m.current||l(O)},children:(0,Wt.jsxs)(vf,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Wt.jsx)(bf,{children:f==="success"?"批量确认已撤销":"撤销最近一次批量确认"}),(0,Wt.jsx)(yf,{className:"sr-only",children:"恢复本批条目的确认前草稿，保留其他确认记录"}),f==="success"?(0,Wt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"已恢复待盘，飞书同步中"}):(0,Wt.jsxs)(Wt.Fragment,{children:[(0,Wt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Wt.jsxs)("span",{children:[o.month," · ",o.building]}),(0,Wt.jsxs)("strong",{children:[(k==null?void 0:k.count)||0," 项"]})]}),(0,Wt.jsxs)("p",{className:"text-sm text-slate-600",children:["确认人：",k==null?void 0:k.confirmer.name," ·"," ",k!=null&&k.confirmedAt?new Date(k.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"—"]}),(0,Wt.jsx)("p",{className:"text-sm text-slate-600",children:"恢复这批条目确认前的数量、确认人和待盘状态。此前逐项确认的记录保留。"}),v&&(0,Wt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:v})]}),(0,Wt.jsxs)(sb,{children:[(0,Wt.jsx)(Ie,{variant:"outline",disabled:f==="submitting",onClick:()=>l(!1),children:f==="success"?"关闭":"取消"}),f!=="success"&&(0,Wt.jsx)(Ie,{disabled:!d||f==="submitting"||(k==null?void 0:k.status)!=="confirmed",onClick:()=>void A(),children:f==="submitting"?"正在撤销…":"撤销本批确认"})]})]})})}var K=oe(dt(),1),d0=50,f0=Xd;function $E({onBack:r,allowedBuildings:l=g0,month:o,onMonthChange:s,scope:c,onScopeChange:d,initialBuilding:f,onBuildingChange:h,initialFilter:v,drafts:b,readOnlyReason:m}){var mi,co;let w=Zs(),k=w.stocktakeReadOnly===!0,A=Ha(w,"create"),O=f&&l.includes(f)?f:l[0],[x,V]=(0,he.useState)(null),[y,z]=(0,he.useState)(null),M=Ia(w,"confirm",(y==null?void 0:y.lines)||[]),W=Ia(w,"update",(y==null?void 0:y.lines)||[]),le=yv(w,y),[ee,J]=(0,he.useState)("loading"),[Q,ge]=(0,he.useState)(""),[be,_e]=(0,he.useState)(!1),[Re,G]=(0,he.useState)(null),pe=(0,he.useRef)(!1),xe=(0,he.useRef)(!0);(0,he.useEffect)(()=>(xe.current=!0,()=>{xe.current=!1}),[]);let[R,q]=(0,he.useState)(null),[B,fe]=(0,he.useState)("idle"),[ve,ae]=(0,he.useState)(""),[C,T]=(0,he.useState)(!1),[$,Z]=(0,he.useState)(0),[X,Y]=(0,he.useState)(v&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(v)?v:"all"),[Se,He]=(0,he.useState)(""),[Me,tt]=(0,he.useState)(1),[Ve,xr]=(0,he.useState)(new Set),yt=(0,he.useRef)(0),rt=(0,he.useRef)(!1),te=(0,he.useRef)(new Map),Ge=(0,he.useRef)(new Map),nt=(0,he.useRef)(new Map),Je=(0,he.useRef)(new Map),[jr,ut]=(0,he.useState)(!1),[Pt,to]=(0,he.useState)(!1),[ma,qt]=(0,he.useState)(null),[Qa,_n]=(0,he.useState)(""),[ro,ga]=(0,he.useState)(!1),[du,va]=(0,he.useState)(0),[fu,no]=(0,he.useState)(0),tn=(0,he.useRef)(""),[Rt,Or]=(0,he.useState)(),jt=(0,he.useRef)(0),ao=(0,he.useRef)(!1),Ka=(0,he.useRef)(null),Ot=(0,he.useRef)(""),je=`${c}:${o}:${O}`,Fe=(ma==null?void 0:ma.key)===je&&ma.version===(y==null?void 0:y.version)?ma.status:null,Ga=(0,he.useMemo)(()=>{var L;return new Map((L=Fe==null?void 0:Fe.lineStates)==null?void 0:L.map(ne=>[ne[0],ne]))},[Fe]),Vr=Fe?Fe.pending+Fe.syncing+Fe.success+Fe.error:0,Wr=ai(y),cr=JSON.stringify([w.accountId,Wr,je]),Ja=!k&&!!y&&y.status==="open"&&y.month===o&&y.building===O&&y.scope===c&&o===f0()&&y.lines.some(L=>L.status==="draft"),kt=Ja&&(Rt==null?void 0:Rt.key)===cr?Rt:void 0,Er=(0,he.useMemo)(()=>{var ne;if(!y||!((ne=kt==null?void 0:kt.value)!=null&&ne.rows.length))return y;let L=new Map(kt.value.rows.map(re=>[re.recordId,re]));return{...y,lines:y.lines.map(re=>{let ke=L.get(re.inventory.recordId);return re.status==="draft"&&ke&&ke.stockFingerprint===re.stockFingerprint&&Number.isFinite(ke.quantity)&&ke.quantity>=0&&ke.quantity!==re.inventory.quantity?{...re,inventory:{...re.inventory,quantity:ke.quantity}}:re})}},[y,kt==null?void 0:kt.value]);Ot.current=je,(0,he.useEffect)(()=>G(null),[je]),(0,he.useEffect)(()=>{if(!Ja)return;let L=new AbortController,ne=!1;async function re(){if(ne||L.signal.aborted||document.visibilityState==="hidden")return;ne=!0;let we=tn.current===cr;tn.current="";try{let Ee=await o2(o,O,c,L.signal,we);L.signal.aborted||Or({key:cr,value:Ee,unavailable:!1})}catch{L.signal.aborted||Or(Ee=>({key:cr,value:(Ee==null?void 0:Ee.key)===cr?Ee.value:null,unavailable:!0}))}finally{ne=!1}}re();let ke=setInterval(()=>void re(),3e4);return document.addEventListener("visibilitychange",re),()=>{L.abort(),clearInterval(ke),document.removeEventListener("visibilitychange",re)}},[Ja,cr,fu,o,O,c]),(0,he.useEffect)(()=>{let L=!1,ne,re=Date.now();if(_n(""),k||!y||y.month!==o||y.building!==O||y.scope!==c||o<"2026-10")return;let ke=y.version;async function we(){try{let Ee=await d2(o,O,c);if(L)return;qt({key:je,version:ke,status:Ee}),_n("");let mt=Date.now()-re,Ht=Ee.pending+Ee.syncing>0;if(Ee.workerEnabled!==!1&&(Ht||mt<12e4&&Ee.error>0)){let zr=Ht&&Date.now()<jt.current?250:Ht&&mt<12e3?1200:mt<12e4?5e3:3e4;ne=setTimeout(()=>void we(),zr)}}catch(Ee){if(L)return;_n(yr(Ee)),Date.now()-re<12e4&&(ne=setTimeout(()=>void we(),5e3))}}return we(),()=>{L=!0,ne&&clearTimeout(ne)}},[o,O,c,y==null?void 0:y.month,y==null?void 0:y.building,y==null?void 0:y.scope,y==null?void 0:y.version,du,k]);async function ba(){var ne;if(k||!W||!y||!(Fe!=null&&Fe.error)||Fe.workerEnabled===!1||ao.current)return;ao.current=!0;let L=je;((ne=Ka.current)==null?void 0:ne.key)!==L&&(Ka.current={key:L,id:Wl()}),ga(!0),_n("");try{let re=await f2({month:o,building:O,scope:c,clientMutationId:Ka.current.id});Ka.current=null,Ot.current===L&&(jt.current=Date.now()+3e3,qt({key:L,version:y.version,status:re}),va(ke=>ke+1))}catch(re){Ot.current===L&&_n(yr(re))}finally{ga(!1),ao.current=!1}}let Xa=c==="review"?"库存核盘":"重点抽盘",Tr=o===f0(),rn=(0,he.useCallback)(async(L=!1)=>{var ke;let ne=++yt.current;L&&(Z(we=>we+1),va(we=>we+1),no(we=>we+1)),ge("");let re=`${c}:${o}:${O}`;if(!L&&te.current.get(re)){z(te.current.get(re)),V(Ge.current.get(o)||null),q(((ke=Ge.current.get(o))==null?void 0:ke.generation)||null),J("ready");return}te.current.get(re)||(z(null),J("loading"));try{let[we,Ee]=await Promise.all([Gs(o,O,c),Hg(o)]);if(ne!==yt.current)return;let mt=te.current.get(re),Ht=lg(we,mt);te.current.set(re,Ht),Ge.current.set(o,Ee),z(Ht),V(Ee),q(Ee.generation||null),T(!1),J("ready")}catch(we){ne===yt.current&&(ge(yr(we)),J("error"))}},[o,O,c]);(0,he.useEffect)(()=>(rn(),()=>{yt.current++}),[rn]),(0,he.useEffect)(()=>{tt(1),He(""),Y(v&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(v)?v:"all"),ut(!1),to(!1)},[c,o,O,v]),(0,he.useEffect)(()=>{ae(""),fe("idle"),T(!1)},[o]),(0,he.useEffect)(()=>{if(!R||R.month!==o||C||!(R.status==="queued"||R.status==="running"||R.status==="error"&&R.retryAt))return;let L=!1,ne,re=yt.current,ke=Date.now()+12e4,we=async()=>{try{let Ee=await Hg(o);if(L||re!==yt.current)return;if(Ge.current.set(o,Ee),V(Ee),ae(""),!te.current.get(je)&&Ee.buildings.some(Ht=>{var zr;return Ht.building===O&&(c==="review"?(zr=Ht.review)==null?void 0:zr.status:Ht.status)!=="not_started"})){let Ht=await Gs(o,O,c);if(L||re!==yt.current)return;let zr=lg(Ht,te.current.get(je));te.current.set(je,zr),z(zr),J("ready")}q(Ee.generation||null);let mt=Ee.generation;if(!mt||!(mt.status==="queued"||mt.status==="running"||mt.status==="error"&&mt.retryAt))return;if(Date.now()>=ke){T(!0);return}ne=setTimeout(()=>void we(),2e3)}catch(Ee){!L&&re===yt.current&&(ae(`生成状态读取失败：${yr(Ee)}`),T(!0))}};return ne=setTimeout(()=>void we(),500),()=>{L=!0,clearTimeout(ne)}},[R==null?void 0:R.id,R==null?void 0:R.status,R==null?void 0:R.retryAt,o,O,je,c,C,$]);let lo=(0,he.useCallback)(L=>{let ne=L.toLocaleLowerCase(),re=nt.current.get(ne);if(!re){re=l2(L),nt.current.set(ne,re);let ke=re;ke.finally(()=>{nt.current.get(ne)===ke&&nt.current.delete(ne)}).catch(()=>{}),nt.current.size>100&&nt.current.delete(nt.current.keys().next().value)}return re},[]),oo=(0,he.useCallback)((L,ne)=>{let re=te.current.get(je);if(!re||ai(re)!==Wr)return;ge(we=>we==="仍有未确认条目"?"":we);let ke={...re,version:Math.max(re.version,ne),lines:re.lines.map(we=>we.inventory.recordId!==L.inventory.recordId||we.inventory.building!==L.inventory.building||we.inventory.specialty!==L.inventory.specialty?we:we.version>L.version?Us(we,L):Us(L,we))};te.current.set(je,ke),Ot.current===je&&(L.status==="confirmed"&&(jt.current=Date.now()+3e3),L.status==="draft"&&re.lines.some(we=>we.inventory.recordId===L.inventory.recordId&&we.stockFingerprint!==L.stockFingerprint)&&no(we=>we+1),z(ke))},[je,Wr]),io=(0,he.useCallback)((L,ne)=>{let re=`${L.scope}:${L.month}:${L.building}`,ke=te.current.get(re);if(re!==je||!ke||ai(ke)!==Wr)return;let we={...ke,lines:ke.lines.map(Ee=>{var mt;return Ee.inventory.recordId===L.recordId&&!((mt=Ee.photos)!=null&&mt.some(Ht=>Ht.id===ne.id))?{...Ee,photos:[...Ee.photos||[],ne]}:Ee})};te.current.set(re,we),Ot.current===re&&z(we)},[je,Wr]),pi=(0,he.useCallback)((L,ne)=>xr(re=>{let ke=new Set(re);return ne?ke.add(L):ke.delete(L),ke}),[]),so=(0,he.useMemo)(()=>({filter:X,search:Se}),[X,Se]),dr=(0,he.useDeferredValue)(so),wt=dr!==so,xt=(0,he.useMemo)(()=>Nk((Er==null?void 0:Er.lines)||[],dr.filter,dr.search),[Er,dr]),Qr=Math.max(1,Math.ceil(xt.length/d0)),Pr=Math.min(Me,Qr),hi=(0,he.useMemo)(()=>Dk(xt),[xt]),pu=(0,he.useMemo)(()=>Ak(hi,Pr,d0),[hi,Pr]),ya=(y==null?void 0:y.lines.filter(L=>L.status==="confirmed").length)||0,Rn=L=>{let ne=Je.current.get(L);return ne||(ne=Wl(),Je.current.set(L,ne)),ne};async function uo(){if(!(!A||rt.current||!Tr)){rt.current=!0,fe("submitting"),ae("");try{let L=await s2({month:o,clientMutationId:Rn(`generate:${o}`)});if(Je.current.delete(`generate:${o}`),fe("idle"),Ot.current!==je)return;q(L),T(!1),(L.status==="success"||L.status==="error"&&!L.retryAt)&&await rn(!0)}catch(L){if(Ot.current!==je){fe("idle");return}ae(`生成请求未确认，请刷新状态或重试：${yr(L)}`),fe("error")}finally{rt.current=!1}}}async function jn(){if(!(!M||!y||rt.current||Ve.size)){if(ya!==y.lines.length){Y("pending"),tt(1),ge("仍有未确认条目");return}rt.current=!0,J("submitting"),ge("");try{let L=await h2({scope:c,month:o,building:O,expectedVersion:y.version,clientMutationId:Rn(`finish:${je}:${y.version}`)}),ne={...y,...L};te.current.set(je,ne),Ot.current===je&&(z(ne),J("ready"))}catch(L){Ot.current===je&&(ge(yr(L)),J("error"))}finally{rt.current=!1}}}let ht=Ve.size>0||ee==="submitting"||B==="submitting",On=Ia(w,"export",(y==null?void 0:y.lines)||[]),nn=!!(y&&y.month===o&&y.building===O&&y.scope===c&&y.lines.length&&l.includes(O)&&Ia(w,"read",y.lines)&&On);async function Et(){if(!nn||!y||pe.current||ht||ee==="loading")return;pe.current=!0,_e(!0),G(null);let L=je;try{let[ne,{downloadStocktakeExport:re}]=await Promise.all([i2(o,O,c),pk(()=>import("./part-v2-DJ5IcY9J.js"),__vite__mapDeps([0,1,2]))]);if(!xe.current||Ot.current!==L)return;if(!ne||ne.month!==o||ne.building!==O||ne.scope!==c)throw new Error("导出清单与所选月份或楼栋不一致，请刷新后重试");let ke=re(ne);G({error:!1,text:`已生成 ${O}${Xa}表格，共 ${ke} 条记录`})}catch(ne){xe.current&&Ot.current===L&&G({error:!0,text:`导出失败：${yr(ne)}`})}finally{pe.current=!1,xe.current&&_e(!1)}}let Tn=(R==null?void 0:R.month)===o&&(R.status==="queued"||R.status==="running"),Pn=(R==null?void 0:R.month)===o?R.buildings.filter(L=>L.status==="error")||[]:[],Kr=(Er==null?void 0:Er.lines.filter(L=>L.actualQuantity!==null&&L.actualQuantity!==L.inventory.quantity).length)||0,an=y?[y.createdAt,y.completedAt||"",...y.lines.map(L=>L.updatedAt)].sort().at(-1):null;return(0,K.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,K.jsx)(n2,{title:Xa,updatedAt:an?new Date(an).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"—",actions:(0,K.jsxs)(Ie,{"aria-label":"返回灯塔工作台",variant:"outline",disabled:ht,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:r,children:[(0,K.jsx)(Bx,{className:"h-4 w-4"}),"返回工作台"]})}),(0,K.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[m==="unverified-ledger"&&(0,K.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"历史盘点只读，尚未核验接管"}),(0,K.jsxs)(Cv,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,K.jsxs)(Sv,{className:"stocktake-command border-b border-blue-100",children:[(0,K.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"盘点页面",children:["sample","review"].map(L=>(0,K.jsx)(Ie,{variant:c===L?"secondary":"ghost","aria-current":c===L?"page":void 0,disabled:ht,onClick:()=>{L!==c&&(z(null),J("loading"),d(L))},children:L==="sample"?"重点抽盘":"库存核盘"},L))}),(0,K.jsxs)("div",{className:"stocktake-title",children:[(0,K.jsxs)("div",{className:"stocktake-title-left",children:[(0,K.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,K.jsx)(Qd,{className:"h-5 w-5 text-blue-600"}),Xa,"清单"]}),(y==null?void 0:y.status)==="completed"&&(0,K.jsx)(ni,{variant:"secondary",children:"已完成"})]}),(0,K.jsxs)("div",{className:"stocktake-command-actions",children:[On&&(0,K.jsxs)(Ie,{variant:"outline",size:"sm",disabled:!nn||be||ht||ee==="loading",onClick:()=>void Et(),title:"导出当前楼栋全部已保存记录，不受筛选和分页影响",children:[be?(0,K.jsx)($l,{className:"h-4 w-4 animate-spin"}):(0,K.jsx)(Px,{className:"h-4 w-4"}),be?"导出中…":`导出${O}全部记录`]}),(0,K.jsx)(LE,{label:"盘点月份",month:o,disabled:ht,onChange:L=>{s(L),tt(1),Y("all")}}),(0,K.jsxs)(Ie,{variant:"outline",size:"sm",disabled:ht||ee==="loading",onClick:()=>{va(L=>L+1),Ja&&(tn.current=cr,no(L=>L+1)),rn(!0)},"aria-label":"刷新盘点状态",children:[(0,K.jsx)(Vx,{className:"h-4 w-4"}),"刷新"]}),Tr&&A&&(0,K.jsxs)(Ie,{size:"sm",disabled:ht||Tn||ee==="loading",onClick:()=>void uo(),children:[(0,K.jsx)(Ux,{className:"h-4 w-4"}),B==="submitting"?"提交中…":Tn?"生成中":"生成本月清单"]})]})]}),(0,K.jsx)("nav",{className:"stocktake-building-nav","aria-label":"盘点楼栋",children:l.map(L=>{let ne=te.current.get(`${c}:${o}:${L}`),re=(x==null?void 0:x.month)===o?x.buildings.find(mt=>mt.building===L):null,ke=c==="review"?re==null?void 0:re.review:re,we=(ne==null?void 0:ne.lines.length)??(ke==null?void 0:ke.total)??0,Ee=(ne==null?void 0:ne.lines.filter(mt=>mt.status==="confirmed").length)??(ke==null?void 0:ke.confirmed)??0;return(0,K.jsxs)(Ie,{disabled:ht,"aria-pressed":L===O,variant:"ghost",onClick:()=>{h(L),tt(1),Y("all")},children:[L,(0,K.jsx)("span",{children:(ke==null?void 0:ke.status)==="not_started"&&!ne?"未生成":`${Ee}/${we}`})]},L)})})]}),(B==="submitting"||Tn||Pn.length>0||ve||(R==null?void 0:R.month)===o&&R.status==="success")&&(0,K.jsxs)("div",{className:`stocktake-generation ${Pn.length||ve?"stocktake-generation-error":""}`,role:Pn.length||ve?"alert":"status",children:[B==="submitting"?(0,K.jsxs)(K.Fragment,{children:[(0,K.jsx)($l,{className:"h-4 w-4 animate-spin"}),"正在提交生成任务…"]}):ve?(0,K.jsx)("span",{children:ve}):Tn?(0,K.jsxs)(K.Fragment,{children:[(0,K.jsx)($l,{className:`h-4 w-4 ${C?"":"animate-spin"}`}),(0,K.jsx)("span",{children:C?"后台仍在生成，可离开页面":`正在生成 · ${(R==null?void 0:R.buildings.filter(L=>L.status==="done").length)||0}/${(R==null?void 0:R.buildings.length)||0} 栋`})]}):Pn.length?(0,K.jsxs)("span",{children:[Ck(Pn),R!=null&&R.retryAt?" · 将自动重试":""]}):(0,K.jsx)("span",{children:"本月清单已生成"}),C&&(0,K.jsx)(Ie,{size:"sm",variant:"outline",onClick:()=>void rn(!0),children:"查看进度"})]}),Re&&(0,K.jsx)("div",{className:Re.error?"stocktake-error":"stocktake-generation",role:Re.error?"alert":"status",children:Re.text}),Q&&(0,K.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,K.jsx)("span",{children:Q}),(0,K.jsx)(Ie,{size:"sm",variant:"outline",disabled:ht,onClick:()=>void rn(!0),children:"重新加载"})]}),ee==="loading"&&(0,K.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,K.jsx)($l,{className:"animate-spin"}),"加载中"]}),ee!=="loading"&&!y&&ee!=="error"&&(0,K.jsxs)("div",{className:"stocktake-empty",children:[(0,K.jsx)(Qd,{className:"h-7 w-7 text-slate-300"}),(0,K.jsxs)("span",{children:[O," ·"," ",Tn?"清单生成中":Tr?"尚未生成盘点清单":"本月暂无盘点明细"]})]}),y&&y.scope===c&&y.month===o&&y.building===O&&(0,K.jsxs)("section",{"aria-busy":wt,className:"stocktake-list",children:[y.bulkTask&&(0,K.jsx)("div",{className:"stocktake-generation",role:y.bulkTask.status==="error"?"alert":"status",children:y.bulkTask.status==="error"?y.bulkTask.error:"批量确认处理中，草稿已保留"}),!k&&(Qa||Vr>0)&&(0,K.jsxs)("div",{className:"stocktake-generation",role:Qa||Fe!=null&&Fe.error?"alert":"status",children:[(0,K.jsx)("span",{children:(Fe==null?void 0:Fe.workerEnabled)===!1?"飞书结果同步未启用":Qa||(Fe!=null&&Fe.error?`飞书同步失败 ${Fe.error} 项 · ${Fe.message}`:Fe&&Fe.pending+Fe.syncing>0?`飞书同步中 · 已同步 ${Fe.success}/${Vr}`:"飞书已同步")}),W&&(Fe==null?void 0:Fe.workerEnabled)!==!1&&!!(Fe!=null&&Fe.error)&&(0,K.jsx)(Ie,{size:"sm",variant:"outline",disabled:ro||!W,onClick:()=>void ba(),children:ro?"提交中…":"重试同步"}),Qa&&!(Fe!=null&&Fe.error)&&(0,K.jsx)(Ie,{size:"sm",variant:"outline",onClick:()=>va(L=>L+1),children:"重新查询同步状态"})]}),(0,K.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,K.jsxs)("div",{className:"stocktake-list-title",children:[O,Xa,"清单",(0,K.jsxs)("span",{className:"stocktake-progress",children:["已盘 ",(0,K.jsx)("b",{children:ya})," / ",y.lines.length]}),(0,K.jsxs)("span",{className:"stocktake-progress",children:["待盘 ",(0,K.jsx)("b",{children:y.lines.length-ya})]}),(0,K.jsxs)("span",{className:`stocktake-progress ${Kr?"stocktake-difference":""}`,children:["差异 ",(0,K.jsx)("b",{children:Kr})]}),wt&&(0,K.jsx)($l,{"aria-label":"筛选中",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,K.jsxs)("div",{className:"stocktake-toolbar",children:[(0,K.jsx)("div",{className:"stocktake-filter","aria-label":"盘点状态",children:[["all","全部"],["pending","待盘"],["confirmed","已盘"],["difference","差异"],["surplus","盘盈"],["shortage","盘亏"],["matched","一致"]].map(([L,ne])=>(0,K.jsx)(Ie,{size:"sm",variant:X===L?"secondary":"ghost","aria-pressed":X===L,onClick:()=>{Y(L),tt(1)},children:ne},L))}),c==="review"&&M&&Tr&&y.status==="open"&&(0,K.jsx)(Ie,{size:"sm",disabled:ht||ya===y.lines.length,onClick:()=>ut(!0),children:y.bulkTask&&["queued","running"].includes(y.bulkTask.status)?"查看处理结果":"一键确认"}),c==="review"&&le&&Tr&&((mi=y.latestBulk)==null?void 0:mi.status)==="confirmed"&&(0,K.jsx)(Ie,{size:"sm",variant:"outline",disabled:ht,onClick:()=>to(!0),children:"一键撤销"}),(0,K.jsxs)("div",{className:"stocktake-search",children:[(0,K.jsx)(Gx,{"aria-hidden":"true"}),(0,K.jsx)(Hl,{"aria-label":"查找盘点条目",placeholder:"名称、类别号、库位",value:Se,onChange:L=>{He(L.target.value),tt(1)}})]})]})]}),y.shortfall>0&&(0,K.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["随机候选不足 ",y.shortfall," 项，近期已盘条目未重复抽取。"]}),Tr&&y.status!=="completed"&&Ha(w,"update")&&(0,K.jsx)("p",{className:"stocktake-photo-hint",children:"可将照片拖到对应记录，或选中记录后按 Ctrl+V 粘贴。"}),(kt==null?void 0:kt.unavailable)&&(0,K.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"台账暂未更新，显示最近可用的数量。"}),!(kt!=null&&kt.unavailable)&&!!((co=kt==null?void 0:kt.value)!=null&&co.unavailable)&&(0,K.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[kt.value.unavailable," 项暂未取得可用的剩余库存，请核对库存条目或单位。"]}),(0,K.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,K.jsx)("span",{children:"物品 / 类别号"}),(0,K.jsx)("span",{className:"stocktake-location",children:"库位"}),(0,K.jsx)("span",{children:"来源"}),(0,K.jsx)("span",{className:"stocktake-number",children:"台账数量"}),(0,K.jsx)("span",{children:"实盘数量"}),(0,K.jsx)("span",{className:"stocktake-number",children:"差异"}),(0,K.jsx)("span",{children:"确认人"}),(0,K.jsx)("span",{className:"stocktake-action-head",children:"操作"})]}),pu.map(L=>(0,K.jsxs)("section",{"aria-label":`${L.name}盘点分组`,children:[(0,K.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,K.jsx)("span",{children:L.name}),(0,K.jsxs)("small",{children:["已盘 ",L.confirmed," / ",L.total]})]}),L.lines.map(ne=>{let re=Ga.get(ne.inventory.recordId);return(0,K.jsx)(zE,{line:ne,scope:c,month:o,syncState:(re==null?void 0:re[1])===ne.version?re[2]:void 0,syncWorkerEnabled:(Fe==null?void 0:Fe.workerEnabled)!==!1&&!k,readOnly:!Tr||y.status==="completed"||!!(y.bulkTask&&["queued","running"].includes(y.bulkTask.status))||ee==="submitting",searchPeople:lo,onSaved:oo,onPhotoSaved:io,onBusy:pi,drafts:b},`${c}:${y.month}:${y.building}:${ne.inventory.recordId}:${ne.inventory.unit}:${ne.lastUndoneAt||""}`)})]},L.name)),!xt.length&&(0,K.jsx)("div",{className:"stocktake-empty",children:y.lines.length?"暂无匹配条目":"本楼本月无待盘条目"}),(0,K.jsxs)("div",{className:"stocktake-footer",children:[(0,K.jsxs)("span",{children:["第 ",Pr," / ",Qr," 页 · 共 ",xt.length," 项"]}),(0,K.jsxs)("div",{children:[(0,K.jsx)(Ie,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"上一页",disabled:Pr<=1||ht,onClick:()=>tt(Pr-1),children:(0,K.jsx)(wv,{})}),(0,K.jsx)(Ie,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"下一页",disabled:Pr>=Qr||ht,onClick:()=>tt(Pr+1),children:(0,K.jsx)(xv,{})}),M&&(0,K.jsx)(Ie,{disabled:!Tr||ht||y.status==="completed",onClick:()=>void jn(),children:y.status==="completed"?"已完成":ee==="submitting"?"保存中…":"完成本楼盘点"})]})]})]})]})]}),c==="review"&&(y==null?void 0:y.scope)===c&&y.month===o&&y.building===O&&(0,K.jsx)(IE,{open:jr,onOpenChange:ut,sheet:Er||y,drafts:b,searchPeople:lo,onSubmitting:L=>{Ot.current===je&&J(L?"submitting":"ready")},onAccepted:L=>{let ne={...y,bulkTask:L};te.current.set(je,ne),Ot.current===je&&z(ne)},onSaved:L=>{te.current.set(je,L),Ot.current===je&&(jt.current=Date.now()+3e3,z(L),ge(""))}},je),c==="review"&&(y==null?void 0:y.scope)===c&&y.month===o&&y.building===O&&(0,K.jsx)(ME,{open:Pt,onOpenChange:to,sheet:y,onSubmitting:L=>{Ot.current===je&&J(L?"submitting":"ready")},onSaved:L=>{let ne=new Set(y.lines.filter(re=>re.status==="confirmed").map(re=>re.inventory.recordId));L.lines.filter(re=>re.status==="draft"&&ne.has(re.inventory.recordId)).forEach(re=>b.delete(`review:${o}:${O}:${re.inventory.recordId}`)),te.current.set(je,L),Ot.current===je&&(z(L),ge(""))}},`undo:${je}`)]})}var UE=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`,ot=oe(dt(),1);function qE(r){let l=r==null?void 0:r.principal;if(!(l!=null&&l.accountId)||!l.role||!l.effectiveAuthorization||!Array.isArray(r.allowedBuildings)||r.allowedBuildings.some(d=>!g0.includes(d)))throw new Error("灯塔未返回有效的盘点账号或楼栋范围");let o=[...new Set(r.allowedBuildings)];if(!Ha(l,"read"))throw new Error("当前账号没有库存盘点查看权限");if(!o.length)throw new Error("当前账号没有可盘点的楼栋");let{mode:s,readOnlyReason:c}=r;return{principal:{...l,stocktakeReadOnly:s!=="active"&&s!=="fixture"||c==="unverified-ledger"},allowedBuildings:o,mode:s,readOnlyReason:c,historyMissing:r.historyMissing===!0,historyRestoring:r.historyRestoring===!0,canImportHistory:s==="readonly"&&r.canImportHistory===!0}}function HE({canImport:r,reload:l}){let[o,s]=(0,Qt.useState)(null),[c,d]=(0,Qt.useState)(""),[f,h]=(0,Qt.useState)(!1),v=(0,Qt.useRef)(null);(0,Qt.useEffect)(()=>()=>{var m;return(m=v.current)==null?void 0:m.abort()},[]);async function b(){var w;if(!r||!o||v.current)return;let m=new AbortController;v.current=m,h(!0),d("");try{await Bn.post("/api/inventory-management/stocktake/history-snapshot",o,{headers:{"Content-Type":"application/octet-stream"},signal:m.signal,timeout:9e4}),m.signal.aborted||await l(!0)}catch(k){if(m.signal.aborted)return;let A=k==null?void 0:k.response,O=(w=A==null?void 0:A.data)==null?void 0:w.message;d(typeof O=="string"&&O?O:"未能确认上传结果，请刷新状态后重试"),(A==null?void 0:A.status)===403&&await l()}finally{v.current=null,m.signal.aborted||h(!1)}}return(0,ot.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,ot.jsx)("h2",{className:"font-semibold",children:"盘点历史快照尚未安装"}),r?(0,ot.jsxs)(ot.Fragment,{children:[(0,ot.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,ot.jsx)("span",{children:"选择未经压缩的原始 JSON 快照（原名 inventory-stocktake-ledger.json）"}),(0,ot.jsx)(Hl,{type:"file",accept:".json,application/json",disabled:f,onChange:m=>{var w;s(((w=m.currentTarget.files)==null?void 0:w[0])??null),d("")}})]}),(0,ot.jsx)("p",{className:"text-sm text-muted-foreground",children:"仅接受与全景停写时核验结果一致的快照。"})]}):(0,ot.jsx)("p",{className:"text-sm text-muted-foreground",children:"管理员安装后，请刷新查看盘点记录。"}),c&&(0,ot.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:c}),(0,ot.jsxs)("div",{className:"flex flex-wrap gap-2",children:[r&&(0,ot.jsx)(Ie,{type:"button",size:"sm",disabled:!o||f,onClick:b,children:f?"正在上传…":"上传历史快照"}),(0,ot.jsx)(Ie,{type:"button",size:"sm",variant:"outline",disabled:f,onClick:()=>void l(),children:"刷新状态"})]})]})}function VE({options:r,session:l}){let[o,s]=(0,Qt.useState)(r.readUrl);(0,Qt.useEffect)(()=>{let x=()=>s(r.readUrl());return window.addEventListener("popstate",x),()=>window.removeEventListener("popstate",x)},[r]);let c=(0,Qt.useMemo)(()=>new URL(o,window.location.origin),[o]),d=c.searchParams.get("scope"),f=d==="review"?"review":"sample",h=c.searchParams.get("month"),v=p0(h),b=c.searchParams.get("building"),m=b&&l.allowedBuildings.includes(b)?b:l.allowedBuildings[0],w=c.searchParams.get("filter"),[k]=(0,Qt.useState)(()=>new lr(l.principal,l.principal.stocktakeReadOnly?null:void 0));(0,Qt.useEffect)(()=>{function x(V){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...k.values()].some(y=>y.dirty)&&(V.preventDefault(),V.returnValue="")}return window.addEventListener("beforeunload",x),()=>window.removeEventListener("beforeunload",x)},[k]);function A(x,V=!1){let y=new URL(r.readUrl(),window.location.origin);y.searchParams.set("scope",f==="sample"?"focus":"review"),y.searchParams.set("month",v),y.searchParams.set("building",m),y.searchParams.delete("filter");for(let[z,M]of Object.entries(x))y.searchParams.set(z,M);r.navigate("/stocktake?"+y.searchParams.toString(),V),s(r.readUrl())}let O=b!==null&&!l.allowedBuildings.includes(b)?"当前账号无权查看链接指定的盘点楼栋":h!==null&&h!==v?"链接指定的盘点月份无效":d!==null&&!["sample","focus","review"].includes(d)?"链接指定的盘点类型无效":"";return O?(0,ot.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,ot.jsx)("p",{role:"alert",children:O}),(0,ot.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>A({},!0),children:["打开",v," · ",m,f==="review"?"库存核盘":"重点抽盘"]})]}):(0,ot.jsx)(b0.Provider,{value:l.principal,children:(0,ot.jsx)($E,{month:v,scope:f,initialBuilding:m,initialFilter:w,allowedBuildings:l.allowedBuildings,drafts:k,onBack:r.onBack,readOnlyReason:l.readOnlyReason,onBuildingChange:x=>A({building:x}),onMonthChange:x=>A({month:x}),onScopeChange:x=>A({scope:x==="sample"?"focus":"review"})})})}function WE({options:r}){let[l,o]=(0,Qt.useState)(null),[s,c]=(0,Qt.useState)(""),d=(0,Qt.useRef)(null),f=(0,Qt.useCallback)(async(v=!1)=>{var m,w;(m=d.current)==null||m.abort();let b=new AbortController;d.current=b,v&&o(null);try{let{data:k}=await Bn.get("/api/inventory-management/stocktake/session",{signal:b.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(b.signal.aborted)return;let A=qE(k);o(A),c("")}catch(k){if(b.signal.aborted)return;o(null);let A=(w=k==null?void 0:k.response)==null?void 0:w.status;c(A===401?"请先登录灯塔":A===403?"当前账号没有库存盘点权限":k instanceof Error&&!A&&!("isAxiosError"in k)?k.message:"盘点身份读取失败，请重试")}},[]);if((0,Qt.useEffect)(()=>{f(!0);let v=()=>{document.visibilityState!=="hidden"&&f()},b=m=>{var w;(w=d.current)==null||w.abort(),o(null),c(m.detail===401?"请先登录灯塔":"当前账号无权读取该盘点范围")};return window.addEventListener("focus",v),window.addEventListener("pageshow",v),document.addEventListener("visibilitychange",v),window.addEventListener("lighthouse-stocktake-access",b),()=>{var m;(m=d.current)==null||m.abort(),window.removeEventListener("focus",v),window.removeEventListener("pageshow",v),document.removeEventListener("visibilitychange",v),window.removeEventListener("lighthouse-stocktake-access",b)}},[f]),(0,Qt.useEffect)(()=>{if(!(l!=null&&l.historyRestoring))return;let v=window.setTimeout(()=>void f(),1200);return()=>window.clearTimeout(v)},[l,f]),!l)return(0,ot.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:s?"alert":"status",children:[s||"正在核对盘点权限…"," ",s&&(0,ot.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void f(!0),children:"重新读取"})]});let h=m2(l.principal)+JSON.stringify([l.allowedBuildings,l.principal.stocktakeReadOnly]);return l.historyRestoring?(0,ot.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"正在接入全景盘点历史…"}):l.historyMissing?(0,ot.jsx)(HE,{canImport:l.canImportHistory===!0,reload:f},h+l.canImportHistory):(0,ot.jsx)(VE,{options:r,session:l},h)}function QE(r,l){let o=document.createElement("style");o.textContent=UE;let s=document.createElement("div");s.className="lh-stocktake";let c=document.createElement("div");c.className="lh-stocktake",r.append(o,s),document.body.append(c);let d=(0,Lk.createRoot)(s);return d.render((0,ot.jsx)(Yd.Provider,{value:c,children:(0,ot.jsx)(WE,{options:l})})),()=>{d.unmount(),c.remove(),o.remove(),s.remove()}}/*! Bundled license information:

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
*/const h7=Object.freeze(Object.defineProperty({__proto__:null,mountStocktake:QE},Symbol.toStringTag,{value:"Module"}));export{oe as B,GE as L,Dk as T,en as q,h7 as s};
