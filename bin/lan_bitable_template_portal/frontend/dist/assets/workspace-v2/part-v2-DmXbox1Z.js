const __vite__mapDeps=(i,m=__vite__mapDeps,d=(m.f||(m.f=["part-v2-BZl4-BL9.js","part-v2-BqT4wi2k.js","res-v2-k8oX2rtX.css"])))=>i.map(i=>d[i]);
import{bn as fk}from"./part-v2-BqT4wi2k.js";var pk=Object.create,Hs=Object.defineProperty,hk=Object.getOwnPropertyDescriptor,mk=Object.getOwnPropertyNames,gk=Object.getPrototypeOf,vk=Object.prototype.hasOwnProperty,bk=(r,l,o)=>l in r?Hs(r,l,{enumerable:!0,configurable:!0,writable:!0,value:o}):r[l]=o,VE=(r=>typeof require<"u"?require:typeof Proxy<"u"?new Proxy(r,{get:(l,o)=>(typeof require<"u"?require:l)[o]}):r)(function(r){if(typeof require<"u")return require.apply(this,arguments);throw Error('Dynamic require of "'+r+'" is not supported')}),Wr=(r,l)=>()=>(l||r((l={exports:{}}).exports,l),l.exports),yk=(r,l)=>{for(var o in l)Hs(r,o,{get:l[o],enumerable:!0})},kk=(r,l,o,s)=>{if(l&&typeof l=="object"||typeof l=="function")for(let c of mk(l))!vk.call(r,c)&&c!==o&&Hs(r,c,{get:()=>l[c],enumerable:!(s=hk(l,c))||s.enumerable});return r},ne=(r,l,o)=>(o=r!=null?pk(gk(r)):{},kk(l||!r||!r.__esModule?Hs(o,"default",{value:r,enumerable:!0}):o,r)),Jn=(r,l,o)=>bk(r,typeof l!="symbol"?l+"":l,o);function wk(r){var c;let l=r.trim().replace(/\s+/g," ");if(!l)return"未配置库房";let o=l.split(/\s*[·|｜]\s*/)[0];if(o!==l)return o;let s=l.match(/^(.+?(?:储藏间|储存间|储藏室|值班室|强电间|弱电间|空调间|冷冻站|配电间|仓库|总库|库房))[-\s]*\d+(?:F|层)?[-\s]\d+(?:F|层)?$/i);return s?s[1]:((c=l.match(/^([A-Z]-\d+)-\d+-\d+$/i))==null?void 0:c[1])||l}function Ko(r){return r&&JSON.stringify([r.scope||"sample",r.month,r.building,r.seed,r.createdAt])}function zs(r,l){var c,d;if(!((c=l==null?void 0:l.photos)!=null&&c.length)||l.inventory.recordId!==r.inventory.recordId||l.inventory.building!==r.inventory.building||l.inventory.specialty!==r.inventory.specialty)return r;let o=new Set((d=r.photos)==null?void 0:d.map(f=>f.id)),s=l.photos.filter(f=>!o.has(f.id));return s.length?{...r,photos:[...r.photos||[],...s]}:r}function rg(r,l){if(!r||!l||Ko(r)!==Ko(l))return r;let o=new Map(l.lines.map(d=>[d.inventory.recordId,d])),s=l.version>r.version&&l.lines.length===r.lines.length&&r.lines.every(d=>{let f=o.get(d.inventory.recordId);return f&&f.inventory.building===d.inventory.building&&f.inventory.specialty===d.inventory.specialty});if(r.scope==="review")return s?l:r;let c=r.lines.map(d=>{let f=o.get(d.inventory.recordId);return f&&s&&f.version>=d.version?zs(f,d):zs(d,f)});return{...s?l:r,lines:c}}function xk(r,l,o){let s=new Set(o.map(d=>d.recordId)),c=new Set(r.filter(d=>d.status==="confirmed").map(d=>d.inventory.recordId));return l.filter(d=>c.has(d)&&!s.has(d))}var Hd=()=>new Date(Date.now()+8*36e5).toISOString().slice(0,7);function Ek(r){let l=new Map;for(let o of r){let s=l.get(o.error)||[];s.push(o.building),l.set(o.error,s)}return[...l].map(([o,s])=>`${s.join("、")}：${o}`).join("；")}function ng(r,l){let[o,s]=r.split("-").map(Number);return new Date(Date.UTC(o,s-1+l,1)).toISOString().slice(0,7)}function u0(r,l=Hd()){return r&&/^20\d{2}-(0[1-9]|1[0-2])$/.test(r)&&r<=l?r:l}function Ck(r){return wk(r)}var Sk=new Intl.Collator("zh-CN",{numeric:!0});function Fk(r){let l=new Map;for(let s of r){let c=Ck(s.inventory.location),d=l.get(c)||[];d.push(s),l.set(c,d)}let o=Sk.compare;return[...l].sort(([s],[c])=>o(s,c)).map(([s,c])=>({name:s,total:c.length,confirmed:c.filter(d=>d.status==="confirmed").length,lines:c.sort((d,f)=>o(d.inventory.location,f.inventory.location)||o(d.inventory.sku,f.inventory.sku)||o(d.inventory.recordId,f.inventory.recordId))}))}function Dk(r,l,o){let s=0,c=(l-1)*o,d=c+o;return r.flatMap(f=>{let h=Math.max(0,c-s),b=Math.min(f.lines.length,d-s);return s+=f.lines.length,b>h?[{...f,lines:f.lines.slice(h,b)}]:[]})}function c0(r,l){var o,s,c,d;return l.quantity.trim()!==(r.actualQuantity===null?"":String(r.actualQuantity))||((o=l.person)==null?void 0:o.recordId)!==((s=r.confirmer)==null?void 0:s.recordId)||((c=l.person)==null?void 0:c.openId)!==((d=r.confirmer)==null?void 0:d.openId)||l.note!==r.note}function Od(r,l){return l.quantityUnit===void 0?!!r.quantityReviewRequired:l.quantityUnit!==r.inventory.unit}function Ak(r,l){return r.lines.filter(o=>o.status==="draft").map(o=>{let s=l.get(`review:${r.month}:${r.building}:${o.inventory.recordId}`);if(s&&!Od(o,s)&&s.baseVersion!==void 0&&s.baseVersion!==o.version)throw new Error(`${o.inventory.name}：草稿版本已变化，请先核对该条记录`);let c=s&&!Od(o,s)?d0(s.quantity)??o.actualQuantity:o.actualQuantity,d=(s==null?void 0:s.note)??o.note;if(c!==null&&Math.abs(c-o.inventory.quantity)>1e-6&&!d.trim())throw new Error(`${o.inventory.name}：请填写差异说明`);return{recordId:o.inventory.recordId,expectedVersion:o.version,actualQuantity:c,confirmer:s?s.person:o.confirmer,note:d}})}function d0(r){if(!r.trim())return null;if(!/^\d+(\.\d{1,3})?$/.test(r.trim())||Number(r)>1e12)throw new Error("实际数量须为非负数，最多三位小数");return Number(r)}function Bk(r,l,o){let s=o.trim().toLocaleLowerCase();return r.filter(c=>{var d;if(l==="pending"&&c.status!=="draft"||l==="confirmed"&&c.status!=="confirmed")return!1;if(["surplus","shortage","matched"].includes(l)){if(c.status!=="confirmed"||c.actualQuantity===null)return!1;let f=c.actualQuantity-c.inventory.quantity;if(l==="surplus"&&f<=1e-6||l==="shortage"&&f>=-1e-6||l==="matched"&&Math.abs(f)>1e-6)return!1}return l==="difference"&&(c.actualQuantity===null||Math.abs(c.actualQuantity-c.inventory.quantity)<1e-6)?!1:!s||[c.inventory.name,c.inventory.sku,c.inventory.location,c.inventory.specification,(d=c.confirmer)==null?void 0:d.name].join(" ").toLocaleLowerCase().includes(s)})}function hr(r){var s,c;let l=r||{},o=(c=(s=l.response)==null?void 0:s.data)==null?void 0:c.message;return typeof o=="string"?o:Array.isArray(o)?o.join("；"):["ECONNABORTED","ETIMEDOUT"].includes(l.code||"")||l.name==="TimeoutError"?"请求超时，保存结果待确认，请保留草稿并重试":l.message||"未能确认保存结果，请保留草稿并重试"}var _k=Wr(r=>{var l=Symbol.for("react.transitional.element"),o=Symbol.for("react.portal"),s=Symbol.for("react.fragment"),c=Symbol.for("react.strict_mode"),d=Symbol.for("react.profiler"),f=Symbol.for("react.consumer"),h=Symbol.for("react.context"),b=Symbol.for("react.forward_ref"),m=Symbol.for("react.suspense"),v=Symbol.for("react.memo"),w=Symbol.for("react.lazy"),k=Symbol.for("react.activity"),A=Symbol.iterator;function P(x){return x===null||typeof x!="object"?null:(x=A&&x[A]||x["@@iterator"],typeof x=="function"?x:null)}var C={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},T=Object.assign,y={};function L(x,j,q){this.props=x,this.context=j,this.refs=y,this.updater=q||C}L.prototype.isReactComponent={},L.prototype.setState=function(x,j){if(typeof x!="object"&&typeof x!="function"&&x!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,x,j,"setState")},L.prototype.forceUpdate=function(x){this.updater.enqueueForceUpdate(this,x,"forceUpdate")};function V(){}V.prototype=L.prototype;function K(x,j,q){this.props=x,this.context=j,this.refs=y,this.updater=q||C}var ae=K.prototype=new V;ae.constructor=K,T(ae,L.prototype),ae.isPureReactComponent=!0;var te=Array.isArray;function G(){}var H={H:null,A:null,T:null,S:null},he=Object.prototype.hasOwnProperty;function me(x,j,q){var ee=q.ref;return{$$typeof:l,type:x,key:j,ref:ee!==void 0?ee:null,props:q}}function Ce(x,j){return me(x.type,j,x.props)}function Be(x){return typeof x=="object"&&x!==null&&x.$$typeof===l}function Y(x){var j={"=":"=0",":":"=2"};return"$"+x.replace(/[=:]/g,function(q){return j[q]})}var ke=/\/+/g;function fe(x,j){return typeof x=="object"&&x!==null&&x.key!=null?Y(""+x.key):j.toString(36)}function _(x){switch(x.status){case"fulfilled":return x.value;case"rejected":throw x.reason;default:switch(typeof x.status=="string"?x.then(G,G):(x.status="pending",x.then(function(j){x.status==="pending"&&(x.status="fulfilled",x.value=j)},function(j){x.status==="pending"&&(x.status="rejected",x.reason=j)})),x.status){case"fulfilled":return x.value;case"rejected":throw x.reason}}throw x}function M(x,j,q,ee,J){var Z=typeof x;(Z==="undefined"||Z==="boolean")&&(x=null);var xe=!1;if(x===null)xe=!0;else switch(Z){case"bigint":case"string":case"number":xe=!0;break;case"object":switch(x.$$typeof){case l:case o:xe=!0;break;case w:return xe=x._init,M(xe(x._payload),j,q,ee,J)}}if(xe)return J=J(x),xe=ee===""?"."+fe(x,0):ee,te(J)?(q="",xe!=null&&(q=xe.replace(ke,"$&/")+"/"),M(J,j,q,"",function(tt){return tt})):J!=null&&(Be(J)&&(J=Ce(J,q+(J.key==null||x&&x.key===J.key?"":(""+J.key).replace(ke,"$&/")+"/")+xe)),j.push(J)),1;xe=0;var ze=ee===""?".":ee+":";if(te(x))for(var Ie=0;Ie<x.length;Ie++)ee=x[Ie],Z=ze+fe(ee,Ie),xe+=M(ee,j,q,Z,J);else if(Ie=P(x),typeof Ie=="function")for(x=Ie.call(x),Ie=0;!(ee=x.next()).done;)ee=ee.value,Z=ze+fe(ee,Ie++),xe+=M(ee,j,q,Z,J);else if(Z==="object"){if(typeof x.then=="function")return M(_(x),j,q,ee,J);throw j=String(x),Error("Objects are not valid as a React child (found: "+(j==="[object Object]"?"object with keys {"+Object.keys(x).join(", ")+"}":j)+"). If you meant to render a collection of children, use an array instead.")}return xe}function B(x,j,q){if(x==null)return x;var ee=[],J=0;return M(x,ee,"","",function(Z){return j.call(q,Z,J++)}),ee}function ge(x){if(x._status===-1){var j=x._result;j=j(),j.then(function(q){(x._status===0||x._status===-1)&&(x._status=1,x._result=q)},function(q){(x._status===0||x._status===-1)&&(x._status=2,x._result=q)}),x._status===-1&&(x._status=0,x._result=j)}if(x._status===1)return x._result.default;throw x._result}var ve=typeof reportError=="function"?reportError:function(x){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var j=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof x=="object"&&x!==null&&typeof x.message=="string"?String(x.message):String(x),error:x});if(!window.dispatchEvent(j))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",x);return}console.error(x)},se={map:B,forEach:function(x,j,q){B(x,function(){j.apply(this,arguments)},q)},count:function(x){var j=0;return B(x,function(){j++}),j},toArray:function(x){return B(x,function(j){return j})||[]},only:function(x){if(!Be(x))throw Error("React.Children.only expected to receive a single React element child.");return x}};r.Activity=k,r.Children=se,r.Component=L,r.Fragment=s,r.Profiler=d,r.PureComponent=K,r.StrictMode=c,r.Suspense=m,r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=H,r.__COMPILER_RUNTIME={__proto__:null,c:function(x){return H.H.useMemoCache(x)}},r.cache=function(x){return function(){return x.apply(null,arguments)}},r.cacheSignal=function(){return null},r.cloneElement=function(x,j,q){if(x==null)throw Error("The argument must be a React element, but you passed "+x+".");var ee=T({},x.props),J=x.key;if(j!=null)for(Z in j.key!==void 0&&(J=""+j.key),j)!he.call(j,Z)||Z==="key"||Z==="__self"||Z==="__source"||Z==="ref"&&j.ref===void 0||(ee[Z]=j[Z]);var Z=arguments.length-2;if(Z===1)ee.children=q;else if(1<Z){for(var xe=Array(Z),ze=0;ze<Z;ze++)xe[ze]=arguments[ze+2];ee.children=xe}return me(x.type,J,ee)},r.createContext=function(x){return x={$$typeof:h,_currentValue:x,_currentValue2:x,_threadCount:0,Provider:null,Consumer:null},x.Provider=x,x.Consumer={$$typeof:f,_context:x},x},r.createElement=function(x,j,q){var ee,J={},Z=null;if(j!=null)for(ee in j.key!==void 0&&(Z=""+j.key),j)he.call(j,ee)&&ee!=="key"&&ee!=="__self"&&ee!=="__source"&&(J[ee]=j[ee]);var xe=arguments.length-2;if(xe===1)J.children=q;else if(1<xe){for(var ze=Array(xe),Ie=0;Ie<xe;Ie++)ze[Ie]=arguments[Ie+2];J.children=ze}if(x&&x.defaultProps)for(ee in xe=x.defaultProps,xe)J[ee]===void 0&&(J[ee]=xe[ee]);return me(x,Z,J)},r.createRef=function(){return{current:null}},r.forwardRef=function(x){return{$$typeof:b,render:x}},r.isValidElement=Be,r.lazy=function(x){return{$$typeof:w,_payload:{_status:-1,_result:x},_init:ge}},r.memo=function(x,j){return{$$typeof:v,type:x,compare:j===void 0?null:j}},r.startTransition=function(x){var j=H.T,q={};H.T=q;try{var ee=x(),J=H.S;J!==null&&J(q,ee),typeof ee=="object"&&ee!==null&&typeof ee.then=="function"&&ee.then(G,ve)}catch(Z){ve(Z)}finally{j!==null&&q.types!==null&&(j.types=q.types),H.T=j}},r.unstable_useCacheRefresh=function(){return H.H.useCacheRefresh()},r.use=function(x){return H.H.use(x)},r.useActionState=function(x,j,q){return H.H.useActionState(x,j,q)},r.useCallback=function(x,j){return H.H.useCallback(x,j)},r.useContext=function(x){return H.H.useContext(x)},r.useDebugValue=function(){},r.useDeferredValue=function(x,j){return H.H.useDeferredValue(x,j)},r.useEffect=function(x,j){return H.H.useEffect(x,j)},r.useEffectEvent=function(x){return H.H.useEffectEvent(x)},r.useId=function(){return H.H.useId()},r.useImperativeHandle=function(x,j,q){return H.H.useImperativeHandle(x,j,q)},r.useInsertionEffect=function(x,j){return H.H.useInsertionEffect(x,j)},r.useLayoutEffect=function(x,j){return H.H.useLayoutEffect(x,j)},r.useMemo=function(x,j){return H.H.useMemo(x,j)},r.useOptimistic=function(x,j){return H.H.useOptimistic(x,j)},r.useReducer=function(x,j,q){return H.H.useReducer(x,j,q)},r.useRef=function(x){return H.H.useRef(x)},r.useState=function(x){return H.H.useState(x)},r.useSyncExternalStore=function(x,j,q){return H.H.useSyncExternalStore(x,j,q)},r.useTransition=function(){return H.H.useTransition()},r.version="19.2.4"}),Fe=Wr((r,l)=>{l.exports=_k()}),Nk=Wr(r=>{function l(_,M){var B=_.length;_.push(M);e:for(;0<B;){var ge=B-1>>>1,ve=_[ge];if(0<c(ve,M))_[ge]=M,_[B]=ve,B=ge;else break e}}function o(_){return _.length===0?null:_[0]}function s(_){if(_.length===0)return null;var M=_[0],B=_.pop();if(B!==M){_[0]=B;e:for(var ge=0,ve=_.length,se=ve>>>1;ge<se;){var x=2*(ge+1)-1,j=_[x],q=x+1,ee=_[q];if(0>c(j,B))q<ve&&0>c(ee,j)?(_[ge]=ee,_[q]=B,ge=q):(_[ge]=j,_[x]=B,ge=x);else if(q<ve&&0>c(ee,B))_[ge]=ee,_[q]=B,ge=q;else break e}}return M}function c(_,M){var B=_.sortIndex-M.sortIndex;return B!==0?B:_.id-M.id}r.unstable_now=void 0,typeof performance=="object"&&typeof performance.now=="function"?(d=performance,r.unstable_now=function(){return d.now()}):(f=Date,h=f.now(),r.unstable_now=function(){return f.now()-h});var d,f,h,b=[],m=[],v=1,w=null,k=3,A=!1,P=!1,C=!1,T=!1,y=typeof setTimeout=="function"?setTimeout:null,L=typeof clearTimeout=="function"?clearTimeout:null,V=typeof setImmediate<"u"?setImmediate:null;function K(_){for(var M=o(m);M!==null;){if(M.callback===null)s(m);else if(M.startTime<=_)s(m),M.sortIndex=M.expirationTime,l(b,M);else break;M=o(m)}}function ae(_){if(C=!1,K(_),!P)if(o(b)!==null)P=!0,te||(te=!0,Be());else{var M=o(m);M!==null&&fe(ae,M.startTime-_)}}var te=!1,G=-1,H=5,he=-1;function me(){return T?!0:!(r.unstable_now()-he<H)}function Ce(){if(T=!1,te){var _=r.unstable_now();he=_;var M=!0;try{e:{P=!1,C&&(C=!1,L(G),G=-1),A=!0;var B=k;try{t:{for(K(_),w=o(b);w!==null&&!(w.expirationTime>_&&me());){var ge=w.callback;if(typeof ge=="function"){w.callback=null,k=w.priorityLevel;var ve=ge(w.expirationTime<=_);if(_=r.unstable_now(),typeof ve=="function"){w.callback=ve,K(_),M=!0;break t}w===o(b)&&s(b),K(_)}else s(b);w=o(b)}if(w!==null)M=!0;else{var se=o(m);se!==null&&fe(ae,se.startTime-_),M=!1}}break e}finally{w=null,k=B,A=!1}M=void 0}}finally{M?Be():te=!1}}}var Be;typeof V=="function"?Be=function(){V(Ce)}:typeof MessageChannel<"u"?(Y=new MessageChannel,ke=Y.port2,Y.port1.onmessage=Ce,Be=function(){ke.postMessage(null)}):Be=function(){y(Ce,0)};var Y,ke;function fe(_,M){G=y(function(){_(r.unstable_now())},M)}r.unstable_IdlePriority=5,r.unstable_ImmediatePriority=1,r.unstable_LowPriority=4,r.unstable_NormalPriority=3,r.unstable_Profiling=null,r.unstable_UserBlockingPriority=2,r.unstable_cancelCallback=function(_){_.callback=null},r.unstable_forceFrameRate=function(_){0>_||125<_?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):H=0<_?Math.floor(1e3/_):5},r.unstable_getCurrentPriorityLevel=function(){return k},r.unstable_next=function(_){switch(k){case 1:case 2:case 3:var M=3;break;default:M=k}var B=k;k=M;try{return _()}finally{k=B}},r.unstable_requestPaint=function(){T=!0},r.unstable_runWithPriority=function(_,M){switch(_){case 1:case 2:case 3:case 4:case 5:break;default:_=3}var B=k;k=_;try{return M()}finally{k=B}},r.unstable_scheduleCallback=function(_,M,B){var ge=r.unstable_now();switch(typeof B=="object"&&B!==null?(B=B.delay,B=typeof B=="number"&&0<B?ge+B:ge):B=ge,_){case 1:var ve=-1;break;case 2:ve=250;break;case 5:ve=1073741823;break;case 4:ve=1e4;break;default:ve=5e3}return ve=B+ve,_={id:v++,callback:M,priorityLevel:_,startTime:B,expirationTime:ve,sortIndex:-1},B>ge?(_.sortIndex=B,l(m,_),o(b)===null&&_===o(m)&&(C?(L(G),G=-1):C=!0,fe(ae,B-ge))):(_.sortIndex=ve,l(b,_),P||A||(P=!0,te||(te=!0,Be()))),_},r.unstable_shouldYield=me,r.unstable_wrapCallback=function(_){var M=k;return function(){var B=k;k=M;try{return _.apply(this,arguments)}finally{k=B}}}}),Rk=Wr((r,l)=>{l.exports=Nk()}),Ok=Wr(r=>{var l=Fe();function o(m){var v="https://react.dev/errors/"+m;if(1<arguments.length){v+="?args[]="+encodeURIComponent(arguments[1]);for(var w=2;w<arguments.length;w++)v+="&args[]="+encodeURIComponent(arguments[w])}return"Minified React error #"+m+"; visit "+v+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function s(){}var c={d:{f:s,r:function(){throw Error(o(522))},D:s,C:s,L:s,m:s,X:s,S:s,M:s},p:0,findDOMNode:null},d=Symbol.for("react.portal");function f(m,v,w){var k=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:d,key:k==null?null:""+k,children:m,containerInfo:v,implementation:w}}var h=l.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function b(m,v){if(m==="font")return"";if(typeof v=="string")return v==="use-credentials"?v:""}r.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=c,r.createPortal=function(m,v){var w=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!v||v.nodeType!==1&&v.nodeType!==9&&v.nodeType!==11)throw Error(o(299));return f(m,v,null,w)},r.flushSync=function(m){var v=h.T,w=c.p;try{if(h.T=null,c.p=2,m)return m()}finally{h.T=v,c.p=w,c.d.f()}},r.preconnect=function(m,v){typeof m=="string"&&(v?(v=v.crossOrigin,v=typeof v=="string"?v==="use-credentials"?v:"":void 0):v=null,c.d.C(m,v))},r.prefetchDNS=function(m){typeof m=="string"&&c.d.D(m)},r.preinit=function(m,v){if(typeof m=="string"&&v&&typeof v.as=="string"){var w=v.as,k=b(w,v.crossOrigin),A=typeof v.integrity=="string"?v.integrity:void 0,P=typeof v.fetchPriority=="string"?v.fetchPriority:void 0;w==="style"?c.d.S(m,typeof v.precedence=="string"?v.precedence:void 0,{crossOrigin:k,integrity:A,fetchPriority:P}):w==="script"&&c.d.X(m,{crossOrigin:k,integrity:A,fetchPriority:P,nonce:typeof v.nonce=="string"?v.nonce:void 0})}},r.preinitModule=function(m,v){if(typeof m=="string")if(typeof v=="object"&&v!==null){if(v.as==null||v.as==="script"){var w=b(v.as,v.crossOrigin);c.d.M(m,{crossOrigin:w,integrity:typeof v.integrity=="string"?v.integrity:void 0,nonce:typeof v.nonce=="string"?v.nonce:void 0})}}else v==null&&c.d.M(m)},r.preload=function(m,v){if(typeof m=="string"&&typeof v=="object"&&v!==null&&typeof v.as=="string"){var w=v.as,k=b(w,v.crossOrigin);c.d.L(m,w,{crossOrigin:k,integrity:typeof v.integrity=="string"?v.integrity:void 0,nonce:typeof v.nonce=="string"?v.nonce:void 0,type:typeof v.type=="string"?v.type:void 0,fetchPriority:typeof v.fetchPriority=="string"?v.fetchPriority:void 0,referrerPolicy:typeof v.referrerPolicy=="string"?v.referrerPolicy:void 0,imageSrcSet:typeof v.imageSrcSet=="string"?v.imageSrcSet:void 0,imageSizes:typeof v.imageSizes=="string"?v.imageSizes:void 0,media:typeof v.media=="string"?v.media:void 0})}},r.preloadModule=function(m,v){if(typeof m=="string")if(v){var w=b(v.as,v.crossOrigin);c.d.m(m,{as:typeof v.as=="string"&&v.as!=="script"?v.as:void 0,crossOrigin:w,integrity:typeof v.integrity=="string"?v.integrity:void 0})}else c.d.m(m)},r.requestFormReset=function(m){c.d.r(m)},r.unstable_batchedUpdates=function(m,v){return m(v)},r.useFormState=function(m,v,w){return h.H.useFormState(m,v,w)},r.useFormStatus=function(){return h.H.useHostTransitionStatus()},r.version="19.2.4"}),Vs=Wr((r,l)=>{function o(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(o)}catch(s){console.error(s)}}o(),l.exports=Ok()}),jk=Wr(r=>{var l=Rk(),o=Fe(),s=Vs();function c(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var n=2;n<arguments.length;n++)t+="&args[]="+encodeURIComponent(arguments[n])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function d(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function f(e){var t=e,n=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(n=t.return),e=t.return;while(e)}return t.tag===3?n:null}function h(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function b(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function m(e){if(f(e)!==e)throw Error(c(188))}function v(e){var t=e.alternate;if(!t){if(t=f(e),t===null)throw Error(c(188));return t!==e?null:e}for(var n=e,a=t;;){var i=n.return;if(i===null)break;var u=i.alternate;if(u===null){if(a=i.return,a!==null){n=a;continue}break}if(i.child===u.child){for(u=i.child;u;){if(u===n)return m(i),e;if(u===a)return m(i),t;u=u.sibling}throw Error(c(188))}if(n.return!==a.return)n=i,a=u;else{for(var p=!1,g=i.child;g;){if(g===n){p=!0,n=i,a=u;break}if(g===a){p=!0,a=i,n=u;break}g=g.sibling}if(!p){for(g=u.child;g;){if(g===n){p=!0,n=u,a=i;break}if(g===a){p=!0,a=u,n=i;break}g=g.sibling}if(!p)throw Error(c(189))}}if(n.alternate!==a)throw Error(c(190))}if(n.tag!==3)throw Error(c(188));return n.stateNode.current===n?e:t}function w(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=w(e),t!==null)return t;e=e.sibling}return null}var k=Object.assign,A=Symbol.for("react.element"),P=Symbol.for("react.transitional.element"),C=Symbol.for("react.portal"),T=Symbol.for("react.fragment"),y=Symbol.for("react.strict_mode"),L=Symbol.for("react.profiler"),V=Symbol.for("react.consumer"),K=Symbol.for("react.context"),ae=Symbol.for("react.forward_ref"),te=Symbol.for("react.suspense"),G=Symbol.for("react.suspense_list"),H=Symbol.for("react.memo"),he=Symbol.for("react.lazy"),me=Symbol.for("react.activity"),Ce=Symbol.for("react.memo_cache_sentinel"),Be=Symbol.iterator;function Y(e){return e===null||typeof e!="object"?null:(e=Be&&e[Be]||e["@@iterator"],typeof e=="function"?e:null)}var ke=Symbol.for("react.client.reference");function fe(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===ke?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case T:return"Fragment";case L:return"Profiler";case y:return"StrictMode";case te:return"Suspense";case G:return"SuspenseList";case me:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case C:return"Portal";case K:return e.displayName||"Context";case V:return(e._context.displayName||"Context")+".Consumer";case ae:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case H:return t=e.displayName||null,t!==null?t:fe(e.type)||"Memo";case he:t=e._payload,e=e._init;try{return fe(e(t))}catch{}}return null}var _=Array.isArray,M=o.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,B=s.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,ge={pending:!1,data:null,method:null,action:null},ve=[],se=-1;function x(e){return{current:e}}function j(e){0>se||(e.current=ve[se],ve[se]=null,se--)}function q(e,t){se++,ve[se]=e.current,e.current=t}var ee=x(null),J=x(null),Z=x(null),xe=x(null);function ze(e,t){switch(q(Z,t),q(J,e),q(ee,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?Sm(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=Sm(t),e=Fm(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}j(ee),q(ee,e)}function Ie(){j(ee),j(J),j(Z)}function tt(e){e.memoizedState!==null&&q(xe,e);var t=ee.current,n=Fm(t,e.type);t!==n&&(q(J,e),q(ee,n))}function rt(e){J.current===e&&(j(ee),j(J)),xe.current===e&&(j(xe),Lo._currentValue=ge)}var st,ft;function He(e){if(st===void 0)try{throw Error()}catch(n){var t=n.stack.trim().match(/\n( *(at )?)/);st=t&&t[1]||"",ft=-1<n.stack.indexOf(`
    at`)?" (<anonymous>)":-1<n.stack.indexOf("@")?"@unknown:0:0":""}return`
`+st+e+ft}var X=!1;function nt(e,t){if(!e||X)return"";X=!0;var n=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var a={DetermineComponentFrameRoot:function(){try{if(t){var W=function(){throw Error()};if(Object.defineProperty(W.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(W,[])}catch(z){var O=z}Reflect.construct(e,[],W)}else{try{W.call()}catch(z){O=z}e.call(W.prototype)}}else{try{throw Error()}catch(z){O=z}(W=e())&&typeof W.catch=="function"&&W.catch(function(){})}}catch(z){if(z&&O&&typeof z.stack=="string")return[z.stack,O.stack]}return[null,null]}};a.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var i=Object.getOwnPropertyDescriptor(a.DetermineComponentFrameRoot,"name");i&&i.configurable&&Object.defineProperty(a.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var u=a.DetermineComponentFrameRoot(),p=u[0],g=u[1];if(p&&g){var E=p.split(`
`),R=g.split(`
`);for(i=a=0;a<E.length&&!E[a].includes("DetermineComponentFrameRoot");)a++;for(;i<R.length&&!R[i].includes("DetermineComponentFrameRoot");)i++;if(a===E.length||i===R.length)for(a=E.length-1,i=R.length-1;1<=a&&0<=i&&E[a]!==R[i];)i--;for(;1<=a&&0<=i;a--,i--)if(E[a]!==R[i]){if(a!==1||i!==1)do if(a--,i--,0>i||E[a]!==R[i]){var I=`
`+E[a].replace(" at new "," at ");return e.displayName&&I.includes("<anonymous>")&&(I=I.replace("<anonymous>",e.displayName)),I}while(1<=a&&0<=i);break}}}finally{X=!1,Error.prepareStackTrace=n}return(n=e?e.displayName||e.name:"")?He(n):""}function $e(e,t){switch(e.tag){case 26:case 27:case 5:return He(e.type);case 16:return He("Lazy");case 13:return e.child!==t&&t!==null?He("Suspense Fallback"):He("Suspense");case 19:return He("SuspenseList");case 0:case 15:return nt(e.type,!1);case 11:return nt(e.type.render,!1);case 1:return nt(e.type,!0);case 31:return He("Activity");default:return""}}function yt(e){try{var t="",n=null;do t+=$e(e,n),n=e,e=e.return;while(e);return t}catch(a){return`
Error generating stack: `+a.message+`
`+a.stack}}var En=Object.prototype.hasOwnProperty,Hr=l.unstable_scheduleCallback,Ar=l.unstable_cancelCallback,Kl=l.unstable_shouldYield,Qe=l.unstable_requestPaint,Rt=l.unstable_now,Pa=l.unstable_getCurrentPriorityLevel,Cn=l.unstable_ImmediatePriority,Gl=l.unstable_UserBlockingPriority,oa=l.unstable_NormalPriority,lu=l.unstable_LowPriority,La=l.unstable_IdlePriority,Jl=l.log,Ia=l.unstable_setDisableYieldValue,pt=null,Bt=null;function _e(e){if(typeof Jl=="function"&&Ia(e),Bt&&typeof Bt.setStrictMode=="function")try{Bt.setStrictMode(pt,e)}catch{}}var _t=Math.clz32?Math.clz32:Lr,ou=Math.log,Ma=Math.LN2;function Lr(e){return e>>>=0,e===0?32:31-(ou(e)/Ma|0)|0}var Br=256,ia=262144,Ua=4194304;function Vr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function $a(e,t,n){var a=e.pendingLanes;if(a===0)return 0;var i=0,u=e.suspendedLanes,p=e.pingedLanes;e=e.warmLanes;var g=a&134217727;return g!==0?(a=g&~u,a!==0?i=Vr(a):(p&=g,p!==0?i=Vr(p):n||(n=g&~e,n!==0&&(i=Vr(n))))):(g=a&~u,g!==0?i=Vr(g):p!==0?i=Vr(p):n||(n=a&~e,n!==0&&(i=Vr(n)))),i===0?0:t!==0&&t!==i&&(t&u)===0&&(u=i&-i,n=t&-t,u>=n||u===32&&(n&4194048)!==0)?t:i}function Sn(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function qa(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function Yl(){var e=Ua;return Ua<<=1,(Ua&62914560)===0&&(Ua=4194304),e}function Qr(e){for(var t=[],n=0;31>n;n++)t.push(e);return t}function Kr(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function Gr(e,t,n,a,i,u){var p=e.pendingLanes;e.pendingLanes=n,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=n,e.entangledLanes&=n,e.errorRecoveryDisabledLanes&=n,e.shellSuspendCounter=0;var g=e.entanglements,E=e.expirationTimes,R=e.hiddenUpdates;for(n=p&~n;0<n;){var I=31-_t(n),W=1<<I;g[I]=0,E[I]=-1;var O=R[I];if(O!==null)for(R[I]=null,I=0;I<O.length;I++){var z=O[I];z!==null&&(z.lane&=-536870913)}n&=~W}a!==0&&Zl(e,a,0),u!==0&&i===0&&e.tag!==0&&(e.suspendedLanes|=u&~(p&~t))}function Zl(e,t,n){e.pendingLanes|=t,e.suspendedLanes&=~t;var a=31-_t(t);e.entangledLanes|=t,e.entanglements[a]=e.entanglements[a]|1073741824|n&261930}function ai(e,t){var n=e.entangledLanes|=t;for(e=e.entanglements;n;){var a=31-_t(n),i=1<<a;i&t|e[a]&t&&(e[a]|=t),n&=~i}}function sa(e,t){var n=t&-t;return n=(n&42)!==0?1:Wa(n),(n&(e.suspendedLanes|t))!==0?0:n}function Wa(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function Xl(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function li(){var e=B.p;return e!==0?e:(e=window.event,e===void 0?32:Gm(e.type))}function Ot(e,t){var n=B.p;try{return B.p=e,t()}finally{B.p=n}}var _r=Math.random().toString(36).slice(2),kt="__reactFiber$"+_r,Mt="__reactProps$"+_r,vr="__reactContainer$"+_r,Jr="__reactEvents$"+_r,oi="__reactListeners$"+_r,ii="__reactHandles$"+_r,eo="__reactResources$"+_r,$="__reactMarker$"+_r;function re(e){delete e[kt],delete e[Mt],delete e[Jr],delete e[oi],delete e[ii]}function ue(e){var t=e[kt];if(t)return t;for(var n=e.parentNode;n;){if(t=n[vr]||n[kt]){if(n=t.alternate,t.child!==null||n!==null&&n.child!==null)for(e=Om(e);e!==null;){if(n=e[kt])return n;e=Om(e)}return t}e=n,n=e.parentNode}return null}function Ee(e){if(e=e[kt]||e[vr]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function De(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(c(33))}function Ke(e){var t=e[eo];return t||(t=e[eo]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function Ue(e){e[$]=!0}var or=new Set,Fn={};function ua(e,t){Ha(e,t),Ha(e+"Capture",t)}function Ha(e,t){for(Fn[e]=t,e=0;e<t.length;e++)or.add(t[e])}var lb=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),hf={},mf={};function ob(e){return En.call(mf,e)?!0:En.call(hf,e)?!1:lb.test(e)?mf[e]=!0:(hf[e]=!0,!1)}function si(e,t,n){if(ob(t))if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var a=t.toLowerCase().slice(0,5);if(a!=="data-"&&a!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+n)}}function ui(e,t,n){if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+n)}}function Yr(e,t,n,a){if(a===null)e.removeAttribute(n);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(n);return}e.setAttributeNS(t,n,""+a)}}function br(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function gf(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function ib(e,t,n){var a=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof a<"u"&&typeof a.get=="function"&&typeof a.set=="function"){var i=a.get,u=a.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return i.call(this)},set:function(p){n=""+p,u.call(this,p)}}),Object.defineProperty(e,t,{enumerable:a.enumerable}),{getValue:function(){return n},setValue:function(p){n=""+p},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function iu(e){if(!e._valueTracker){var t=gf(e)?"checked":"value";e._valueTracker=ib(e,t,""+e[t])}}function vf(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var n=t.getValue(),a="";return e&&(a=gf(e)?e.checked?"true":"false":e.value),e=a,e!==n?(t.setValue(e),!0):!1}function ci(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var sb=/[\n"\\]/g;function Nr(e){return e.replace(sb,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function su(e,t,n,a,i,u,p,g){e.name="",p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"?e.type=p:e.removeAttribute("type"),t!=null?p==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+br(t)):e.value!==""+br(t)&&(e.value=""+br(t)):p!=="submit"&&p!=="reset"||e.removeAttribute("value"),t!=null?uu(e,p,br(t)):n!=null?uu(e,p,br(n)):a!=null&&e.removeAttribute("value"),i==null&&u!=null&&(e.defaultChecked=!!u),i!=null&&(e.checked=i&&typeof i!="function"&&typeof i!="symbol"),g!=null&&typeof g!="function"&&typeof g!="symbol"&&typeof g!="boolean"?e.name=""+br(g):e.removeAttribute("name")}function bf(e,t,n,a,i,u,p,g){if(u!=null&&typeof u!="function"&&typeof u!="symbol"&&typeof u!="boolean"&&(e.type=u),t!=null||n!=null){if(!(u!=="submit"&&u!=="reset"||t!=null)){iu(e);return}n=n!=null?""+br(n):"",t=t!=null?""+br(t):n,g||t===e.value||(e.value=t),e.defaultValue=t}a=a??i,a=typeof a!="function"&&typeof a!="symbol"&&!!a,e.checked=g?e.checked:!!a,e.defaultChecked=!!a,p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"&&(e.name=p),iu(e)}function uu(e,t,n){t==="number"&&ci(e.ownerDocument)===e||e.defaultValue===""+n||(e.defaultValue=""+n)}function Va(e,t,n,a){if(e=e.options,t){t={};for(var i=0;i<n.length;i++)t["$"+n[i]]=!0;for(n=0;n<e.length;n++)i=t.hasOwnProperty("$"+e[n].value),e[n].selected!==i&&(e[n].selected=i),i&&a&&(e[n].defaultSelected=!0)}else{for(n=""+br(n),t=null,i=0;i<e.length;i++){if(e[i].value===n){e[i].selected=!0,a&&(e[i].defaultSelected=!0);return}t!==null||e[i].disabled||(t=e[i])}t!==null&&(t.selected=!0)}}function yf(e,t,n){if(t!=null&&(t=""+br(t),t!==e.value&&(e.value=t),n==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=n!=null?""+br(n):""}function kf(e,t,n,a){if(t==null){if(a!=null){if(n!=null)throw Error(c(92));if(_(a)){if(1<a.length)throw Error(c(93));a=a[0]}n=a}n==null&&(n=""),t=n}n=br(t),e.defaultValue=n,a=e.textContent,a===n&&a!==""&&a!==null&&(e.value=a),iu(e)}function Qa(e,t){if(t){var n=e.firstChild;if(n&&n===e.lastChild&&n.nodeType===3){n.nodeValue=t;return}}e.textContent=t}var ub=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function wf(e,t,n){var a=t.indexOf("--")===0;n==null||typeof n=="boolean"||n===""?a?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":a?e.setProperty(t,n):typeof n!="number"||n===0||ub.has(t)?t==="float"?e.cssFloat=n:e[t]=(""+n).trim():e[t]=n+"px"}function xf(e,t,n){if(t!=null&&typeof t!="object")throw Error(c(62));if(e=e.style,n!=null){for(var a in n)!n.hasOwnProperty(a)||t!=null&&t.hasOwnProperty(a)||(a.indexOf("--")===0?e.setProperty(a,""):a==="float"?e.cssFloat="":e[a]="");for(var i in t)a=t[i],t.hasOwnProperty(i)&&n[i]!==a&&wf(e,i,a)}else for(var u in t)t.hasOwnProperty(u)&&wf(e,u,t[u])}function cu(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var cb=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),db=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function di(e){return db.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function Zr(){}var du=null;function fu(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var Ka=null,Ga=null;function Ef(e){var t=Ee(e);if(t&&(e=t.stateNode)){var n=e[Mt]||null;e:switch(e=t.stateNode,t.type){case"input":if(su(e,n.value,n.defaultValue,n.defaultValue,n.checked,n.defaultChecked,n.type,n.name),t=n.name,n.type==="radio"&&t!=null){for(n=e;n.parentNode;)n=n.parentNode;for(n=n.querySelectorAll('input[name="'+Nr(""+t)+'"][type="radio"]'),t=0;t<n.length;t++){var a=n[t];if(a!==e&&a.form===e.form){var i=a[Mt]||null;if(!i)throw Error(c(90));su(a,i.value,i.defaultValue,i.defaultValue,i.checked,i.defaultChecked,i.type,i.name)}}for(t=0;t<n.length;t++)a=n[t],a.form===e.form&&vf(a)}break e;case"textarea":yf(e,n.value,n.defaultValue);break e;case"select":t=n.value,t!=null&&Va(e,!!n.multiple,t,!1)}}}var pu=!1;function Cf(e,t,n){if(pu)return e(t,n);pu=!0;try{var a=e(t);return a}finally{if(pu=!1,(Ka!==null||Ga!==null)&&(Xi(),Ka&&(t=Ka,e=Ga,Ga=Ka=null,Ef(t),e)))for(t=0;t<e.length;t++)Ef(e[t])}}function to(e,t){var n=e.stateNode;if(n===null)return null;var a=n[Mt]||null;if(a===null)return null;n=a[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(a=!a.disabled)||(e=e.type,a=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!a;break e;default:e=!1}if(e)return null;if(n&&typeof n!="function")throw Error(c(231,t,typeof n));return n}var Xr=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),hu=!1;if(Xr)try{Ja={},Object.defineProperty(Ja,"passive",{get:function(){hu=!0}}),window.addEventListener("test",Ja,Ja),window.removeEventListener("test",Ja,Ja)}catch{hu=!1}var Ja,Dn=null,mu=null,fi=null;function Sf(){if(fi)return fi;var e,t=mu,n=t.length,a,i="value"in Dn?Dn.value:Dn.textContent,u=i.length;for(e=0;e<n&&t[e]===i[e];e++);var p=n-e;for(a=1;a<=p&&t[n-a]===i[u-a];a++);return fi=i.slice(e,1<a?1-a:void 0)}function pi(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function hi(){return!0}function Ff(){return!1}function Kt(e){function t(n,a,i,u,p){this._reactName=n,this._targetInst=i,this.type=a,this.nativeEvent=u,this.target=p,this.currentTarget=null;for(var g in e)e.hasOwnProperty(g)&&(n=e[g],this[g]=n?n(u):u[g]);return this.isDefaultPrevented=(u.defaultPrevented!=null?u.defaultPrevented:u.returnValue===!1)?hi:Ff,this.isPropagationStopped=Ff,this}return k(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var n=this.nativeEvent;n&&(n.preventDefault?n.preventDefault():typeof n.returnValue!="unknown"&&(n.returnValue=!1),this.isDefaultPrevented=hi)},stopPropagation:function(){var n=this.nativeEvent;n&&(n.stopPropagation?n.stopPropagation():typeof n.cancelBubble!="unknown"&&(n.cancelBubble=!0),this.isPropagationStopped=hi)},persist:function(){},isPersistent:hi}),t}var ca={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},mi=Kt(ca),ro=k({},ca,{view:0,detail:0}),fb=Kt(ro),gu,vu,no,gi=k({},ro,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:yu,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==no&&(no&&e.type==="mousemove"?(gu=e.screenX-no.screenX,vu=e.screenY-no.screenY):vu=gu=0,no=e),gu)},movementY:function(e){return"movementY"in e?e.movementY:vu}}),Df=Kt(gi),pb=k({},gi,{dataTransfer:0}),hb=Kt(pb),mb=k({},ro,{relatedTarget:0}),bu=Kt(mb),gb=k({},ca,{animationName:0,elapsedTime:0,pseudoElement:0}),vb=Kt(gb),bb=k({},ca,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),yb=Kt(bb),kb=k({},ca,{data:0}),Af=Kt(kb),wb={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},xb={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},Eb={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function Cb(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=Eb[e])?!!t[e]:!1}function yu(){return Cb}var Sb=k({},ro,{key:function(e){if(e.key){var t=wb[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=pi(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?xb[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:yu,charCode:function(e){return e.type==="keypress"?pi(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?pi(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),Fb=Kt(Sb),Db=k({},gi,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),Bf=Kt(Db),Ab=k({},ro,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:yu}),Bb=Kt(Ab),_b=k({},ca,{propertyName:0,elapsedTime:0,pseudoElement:0}),Nb=Kt(_b),Rb=k({},gi,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),Ob=Kt(Rb),jb=k({},ca,{newState:0,oldState:0}),Tb=Kt(jb),zb=[9,13,27,32],ku=Xr&&"CompositionEvent"in window,ao=null;Xr&&"documentMode"in document&&(ao=document.documentMode);var Pb=Xr&&"TextEvent"in window&&!ao,_f=Xr&&(!ku||ao&&8<ao&&11>=ao),Nf=" ",Rf=!1;function Of(e,t){switch(e){case"keyup":return zb.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function jf(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var Ya=!1;function Lb(e,t){switch(e){case"compositionend":return jf(t);case"keypress":return t.which!==32?null:(Rf=!0,Nf);case"textInput":return e=t.data,e===Nf&&Rf?null:e;default:return null}}function Ib(e,t){if(Ya)return e==="compositionend"||!ku&&Of(e,t)?(e=Sf(),fi=mu=Dn=null,Ya=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return _f&&t.locale!=="ko"?null:t.data;default:return null}}var Mb={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function Tf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!Mb[e.type]:t==="textarea"}function zf(e,t,n,a){Ka?Ga?Ga.push(a):Ga=[a]:Ka=a,t=ss(t,"onChange"),0<t.length&&(n=new mi("onChange","change",null,n,a),e.push({event:n,listeners:t}))}var lo=null,oo=null;function Ub(e){ym(e,0)}function vi(e){var t=De(e);if(vf(t))return e}function Pf(e,t){if(e==="change")return t}var Lf=!1;Xr&&(Xr?(bi="oninput"in document,bi||(xu=document.createElement("div"),xu.setAttribute("oninput","return;"),bi=typeof xu.oninput=="function"),wu=bi):wu=!1,Lf=wu&&(!document.documentMode||9<document.documentMode));var wu,bi,xu;function If(){lo&&(lo.detachEvent("onpropertychange",Mf),oo=lo=null)}function Mf(e){if(e.propertyName==="value"&&vi(oo)){var t=[];zf(t,oo,e,fu(e)),Cf(Ub,t)}}function $b(e,t,n){e==="focusin"?(If(),lo=t,oo=n,lo.attachEvent("onpropertychange",Mf)):e==="focusout"&&If()}function qb(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return vi(oo)}function Wb(e,t){if(e==="click")return vi(t)}function Hb(e,t){if(e==="input"||e==="change")return vi(t)}function Vb(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var ir=typeof Object.is=="function"?Object.is:Vb;function io(e,t){if(ir(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var n=Object.keys(e),a=Object.keys(t);if(n.length!==a.length)return!1;for(a=0;a<n.length;a++){var i=n[a];if(!En.call(t,i)||!ir(e[i],t[i]))return!1}return!0}function Uf(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function $f(e,t){var n=Uf(e);e=0;for(var a;n;){if(n.nodeType===3){if(a=e+n.textContent.length,e<=t&&a>=t)return{node:n,offset:t-e};e=a}e:{for(;n;){if(n.nextSibling){n=n.nextSibling;break e}n=n.parentNode}n=void 0}n=Uf(n)}}function qf(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?qf(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function Wf(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=ci(e.document);t instanceof e.HTMLIFrameElement;){try{var n=typeof t.contentWindow.location.href=="string"}catch{n=!1}if(n)e=t.contentWindow;else break;t=ci(e.document)}return t}function Eu(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var Qb=Xr&&"documentMode"in document&&11>=document.documentMode,Za=null,Cu=null,so=null,Su=!1;function Hf(e,t,n){var a=n.window===n?n.document:n.nodeType===9?n:n.ownerDocument;Su||Za==null||Za!==ci(a)||(a=Za,"selectionStart"in a&&Eu(a)?a={start:a.selectionStart,end:a.selectionEnd}:(a=(a.ownerDocument&&a.ownerDocument.defaultView||window).getSelection(),a={anchorNode:a.anchorNode,anchorOffset:a.anchorOffset,focusNode:a.focusNode,focusOffset:a.focusOffset}),so&&io(so,a)||(so=a,a=ss(Cu,"onSelect"),0<a.length&&(t=new mi("onSelect","select",null,t,n),e.push({event:t,listeners:a}),t.target=Za)))}function da(e,t){var n={};return n[e.toLowerCase()]=t.toLowerCase(),n["Webkit"+e]="webkit"+t,n["Moz"+e]="moz"+t,n}var Xa={animationend:da("Animation","AnimationEnd"),animationiteration:da("Animation","AnimationIteration"),animationstart:da("Animation","AnimationStart"),transitionrun:da("Transition","TransitionRun"),transitionstart:da("Transition","TransitionStart"),transitioncancel:da("Transition","TransitionCancel"),transitionend:da("Transition","TransitionEnd")},Fu={},Vf={};Xr&&(Vf=document.createElement("div").style,"AnimationEvent"in window||(delete Xa.animationend.animation,delete Xa.animationiteration.animation,delete Xa.animationstart.animation),"TransitionEvent"in window||delete Xa.transitionend.transition);function fa(e){if(Fu[e])return Fu[e];if(!Xa[e])return e;var t=Xa[e],n;for(n in t)if(t.hasOwnProperty(n)&&n in Vf)return Fu[e]=t[n];return e}var Qf=fa("animationend"),Kf=fa("animationiteration"),Gf=fa("animationstart"),Kb=fa("transitionrun"),Gb=fa("transitionstart"),Jb=fa("transitioncancel"),Jf=fa("transitionend"),Yf=new Map,Du="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");Du.push("scrollEnd");function Rr(e,t){Yf.set(e,t),ua(t,[e])}var yi=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},yr=[],el=0,Au=0;function ki(){for(var e=el,t=Au=el=0;t<e;){var n=yr[t];yr[t++]=null;var a=yr[t];yr[t++]=null;var i=yr[t];yr[t++]=null;var u=yr[t];if(yr[t++]=null,a!==null&&i!==null){var p=a.pending;p===null?i.next=i:(i.next=p.next,p.next=i),a.pending=i}u!==0&&Zf(n,i,u)}}function wi(e,t,n,a){yr[el++]=e,yr[el++]=t,yr[el++]=n,yr[el++]=a,Au|=a,e.lanes|=a,e=e.alternate,e!==null&&(e.lanes|=a)}function Bu(e,t,n,a){return wi(e,t,n,a),xi(e)}function pa(e,t){return wi(e,null,null,t),xi(e)}function Zf(e,t,n){e.lanes|=n;var a=e.alternate;a!==null&&(a.lanes|=n);for(var i=!1,u=e.return;u!==null;)u.childLanes|=n,a=u.alternate,a!==null&&(a.childLanes|=n),u.tag===22&&(e=u.stateNode,e===null||e._visibility&1||(i=!0)),e=u,u=u.return;return e.tag===3?(u=e.stateNode,i&&t!==null&&(i=31-_t(n),e=u.hiddenUpdates,a=e[i],a===null?e[i]=[t]:a.push(t),t.lane=n|536870912),u):null}function xi(e){if(50<No)throw No=0,Lc=null,Error(c(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var tl={};function Yb(e,t,n,a){this.tag=e,this.key=n,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=a,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function sr(e,t,n,a){return new Yb(e,t,n,a)}function _u(e){return e=e.prototype,!(!e||!e.isReactComponent)}function en(e,t){var n=e.alternate;return n===null?(n=sr(e.tag,t,e.key,e.mode),n.elementType=e.elementType,n.type=e.type,n.stateNode=e.stateNode,n.alternate=e,e.alternate=n):(n.pendingProps=t,n.type=e.type,n.flags=0,n.subtreeFlags=0,n.deletions=null),n.flags=e.flags&65011712,n.childLanes=e.childLanes,n.lanes=e.lanes,n.child=e.child,n.memoizedProps=e.memoizedProps,n.memoizedState=e.memoizedState,n.updateQueue=e.updateQueue,t=e.dependencies,n.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},n.sibling=e.sibling,n.index=e.index,n.ref=e.ref,n.refCleanup=e.refCleanup,n}function Xf(e,t){e.flags&=65011714;var n=e.alternate;return n===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=n.childLanes,e.lanes=n.lanes,e.child=n.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=n.memoizedProps,e.memoizedState=n.memoizedState,e.updateQueue=n.updateQueue,e.type=n.type,t=n.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function Ei(e,t,n,a,i,u){var p=0;if(a=e,typeof e=="function")_u(e)&&(p=1);else if(typeof e=="string")p=ek(e,n,ee.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case me:return e=sr(31,n,t,i),e.elementType=me,e.lanes=u,e;case T:return ha(n.children,i,u,t);case y:p=8,i|=24;break;case L:return e=sr(12,n,t,i|2),e.elementType=L,e.lanes=u,e;case te:return e=sr(13,n,t,i),e.elementType=te,e.lanes=u,e;case G:return e=sr(19,n,t,i),e.elementType=G,e.lanes=u,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case K:p=10;break e;case V:p=9;break e;case ae:p=11;break e;case H:p=14;break e;case he:p=16,a=null;break e}p=29,n=Error(c(130,e===null?"null":typeof e,"")),a=null}return t=sr(p,n,t,i),t.elementType=e,t.type=a,t.lanes=u,t}function ha(e,t,n,a){return e=sr(7,e,a,t),e.lanes=n,e}function Nu(e,t,n){return e=sr(6,e,null,t),e.lanes=n,e}function ep(e){var t=sr(18,null,null,0);return t.stateNode=e,t}function Ru(e,t,n){return t=sr(4,e.children!==null?e.children:[],e.key,t),t.lanes=n,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var tp=new WeakMap;function kr(e,t){if(typeof e=="object"&&e!==null){var n=tp.get(e);return n!==void 0?n:(t={value:e,source:t,stack:yt(t)},tp.set(e,t),t)}return{value:e,source:t,stack:yt(t)}}var rl=[],nl=0,Ci=null,uo=0,wr=[],xr=0,An=null,Ir=1,Mr="";function tn(e,t){rl[nl++]=uo,rl[nl++]=Ci,Ci=e,uo=t}function rp(e,t,n){wr[xr++]=Ir,wr[xr++]=Mr,wr[xr++]=An,An=e;var a=Ir;e=Mr;var i=32-_t(a)-1;a&=~(1<<i),n+=1;var u=32-_t(t)+i;if(30<u){var p=i-i%5;u=(a&(1<<p)-1).toString(32),a>>=p,i-=p,Ir=1<<32-_t(t)+i|n<<i|a,Mr=u+e}else Ir=1<<u|n<<i|a,Mr=e}function Ou(e){e.return!==null&&(tn(e,1),rp(e,1,0))}function ju(e){for(;e===Ci;)Ci=rl[--nl],rl[nl]=null,uo=rl[--nl],rl[nl]=null;for(;e===An;)An=wr[--xr],wr[xr]=null,Mr=wr[--xr],wr[xr]=null,Ir=wr[--xr],wr[xr]=null}function np(e,t){wr[xr++]=Ir,wr[xr++]=Mr,wr[xr++]=An,Ir=t.id,Mr=t.overflow,An=e}var jt=null,at=null,Pe=!1,Bn=null,Er=!1,Tu=Error(c(519));function _n(e){var t=Error(c(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw co(kr(t,e)),Tu}function ap(e){var t=e.stateNode,n=e.type,a=e.memoizedProps;switch(t[kt]=e,t[Mt]=a,n){case"dialog":Oe("cancel",t),Oe("close",t);break;case"iframe":case"object":case"embed":Oe("load",t);break;case"video":case"audio":for(n=0;n<Oo.length;n++)Oe(Oo[n],t);break;case"source":Oe("error",t);break;case"img":case"image":case"link":Oe("error",t),Oe("load",t);break;case"details":Oe("toggle",t);break;case"input":Oe("invalid",t),bf(t,a.value,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name,!0);break;case"select":Oe("invalid",t);break;case"textarea":Oe("invalid",t),kf(t,a.value,a.defaultValue,a.children)}n=a.children,typeof n!="string"&&typeof n!="number"&&typeof n!="bigint"||t.textContent===""+n||a.suppressHydrationWarning===!0||Em(t.textContent,n)?(a.popover!=null&&(Oe("beforetoggle",t),Oe("toggle",t)),a.onScroll!=null&&Oe("scroll",t),a.onScrollEnd!=null&&Oe("scrollend",t),a.onClick!=null&&(t.onclick=Zr),t=!0):t=!1,t||_n(e,!0)}function lp(e){for(jt=e.return;jt;)switch(jt.tag){case 5:case 31:case 13:Er=!1;return;case 27:case 3:Er=!0;return;default:jt=jt.return}}function al(e){if(e!==jt)return!1;if(!Pe)return lp(e),Pe=!0,!1;var t=e.tag,n;if((n=t!==3&&t!==27)&&((n=t===5)&&(n=e.type,n=!(n!=="form"&&n!=="button")||Yc(e.type,e.memoizedProps)),n=!n),n&&at&&_n(e),lp(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(c(317));at=Rm(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(c(317));at=Rm(e)}else t===27?(t=at,Wn(e.type)?(e=rd,rd=null,at=e):at=t):at=jt?Cr(e.stateNode.nextSibling):null;return!0}function ma(){at=jt=null,Pe=!1}function zu(){var e=Bn;return e!==null&&(Zt===null?Zt=e:Zt.push.apply(Zt,e),Bn=null),e}function co(e){Bn===null?Bn=[e]:Bn.push(e)}var Pu=x(null),ga=null,rn=null;function Nn(e,t,n){q(Pu,t._currentValue),t._currentValue=n}function nn(e){e._currentValue=Pu.current,j(Pu)}function Lu(e,t,n){for(;e!==null;){var a=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,a!==null&&(a.childLanes|=t)):a!==null&&(a.childLanes&t)!==t&&(a.childLanes|=t),e===n)break;e=e.return}}function Iu(e,t,n,a){var i=e.child;for(i!==null&&(i.return=e);i!==null;){var u=i.dependencies;if(u!==null){var p=i.child;u=u.firstContext;e:for(;u!==null;){var g=u;u=i;for(var E=0;E<t.length;E++)if(g.context===t[E]){u.lanes|=n,g=u.alternate,g!==null&&(g.lanes|=n),Lu(u.return,n,e),a||(p=null);break e}u=g.next}}else if(i.tag===18){if(p=i.return,p===null)throw Error(c(341));p.lanes|=n,u=p.alternate,u!==null&&(u.lanes|=n),Lu(p,n,e),p=null}else p=i.child;if(p!==null)p.return=i;else for(p=i;p!==null;){if(p===e){p=null;break}if(i=p.sibling,i!==null){i.return=p.return,p=i;break}p=p.return}i=p}}function ll(e,t,n,a){e=null;for(var i=t,u=!1;i!==null;){if(!u){if((i.flags&524288)!==0)u=!0;else if((i.flags&262144)!==0)break}if(i.tag===10){var p=i.alternate;if(p===null)throw Error(c(387));if(p=p.memoizedProps,p!==null){var g=i.type;ir(i.pendingProps.value,p.value)||(e!==null?e.push(g):e=[g])}}else if(i===xe.current){if(p=i.alternate,p===null)throw Error(c(387));p.memoizedState.memoizedState!==i.memoizedState.memoizedState&&(e!==null?e.push(Lo):e=[Lo])}i=i.return}e!==null&&Iu(t,e,n,a),t.flags|=262144}function Si(e){for(e=e.firstContext;e!==null;){if(!ir(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function va(e){ga=e,rn=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function Tt(e){return op(ga,e)}function Fi(e,t){return ga===null&&va(e),op(e,t)}function op(e,t){var n=t._currentValue;if(t={context:t,memoizedValue:n,next:null},rn===null){if(e===null)throw Error(c(308));rn=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else rn=rn.next=t;return n}var Zb=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(n,a){e.push(a)}};this.abort=function(){t.aborted=!0,e.forEach(function(n){return n()})}},Xb=l.unstable_scheduleCallback,ey=l.unstable_NormalPriority,wt={$$typeof:K,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function Mu(){return{controller:new Zb,data:new Map,refCount:0}}function fo(e){e.refCount--,e.refCount===0&&Xb(ey,function(){e.controller.abort()})}var po=null,Uu=0,ol=0,il=null;function ty(e,t){if(po===null){var n=po=[];Uu=0,ol=Wc(),il={status:"pending",value:void 0,then:function(a){n.push(a)}}}return Uu++,t.then(ip,ip),t}function ip(){if(--Uu===0&&po!==null){il!==null&&(il.status="fulfilled");var e=po;po=null,ol=0,il=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function ry(e,t){var n=[],a={status:"pending",value:null,reason:null,then:function(i){n.push(i)}};return e.then(function(){a.status="fulfilled",a.value=t;for(var i=0;i<n.length;i++)(0,n[i])(t)},function(i){for(a.status="rejected",a.reason=i,i=0;i<n.length;i++)(0,n[i])(void 0)}),a}var sp=M.S;M.S=function(e,t){Hh=Rt(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&ty(e,t),sp!==null&&sp(e,t)};var ba=x(null);function $u(){var e=ba.current;return e!==null?e:et.pooledCache}function Di(e,t){t===null?q(ba,ba.current):q(ba,t.pool)}function up(){var e=$u();return e===null?null:{parent:wt._currentValue,pool:e}}var sl=Error(c(460)),qu=Error(c(474)),Ai=Error(c(542)),Bi={then:function(){}};function cp(e){return e=e.status,e==="fulfilled"||e==="rejected"}function dp(e,t,n){switch(n=e[n],n===void 0?e.push(t):n!==t&&(t.then(Zr,Zr),t=n),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,pp(e),e;default:if(typeof t.status=="string")t.then(Zr,Zr);else{if(e=et,e!==null&&100<e.shellSuspendCounter)throw Error(c(482));e=t,e.status="pending",e.then(function(a){if(t.status==="pending"){var i=t;i.status="fulfilled",i.value=a}},function(a){if(t.status==="pending"){var i=t;i.status="rejected",i.reason=a}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,pp(e),e}throw ka=t,sl}}function ya(e){try{var t=e._init;return t(e._payload)}catch(n){throw n!==null&&typeof n=="object"&&typeof n.then=="function"?(ka=n,sl):n}}var ka=null;function fp(){if(ka===null)throw Error(c(459));var e=ka;return ka=null,e}function pp(e){if(e===sl||e===Ai)throw Error(c(483))}var ul=null,ho=0;function _i(e){var t=ho;return ho+=1,ul===null&&(ul=[]),dp(ul,e,t)}function mo(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function Ni(e,t){throw t.$$typeof===A?Error(c(525)):(e=Object.prototype.toString.call(t),Error(c(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function hp(e){function t(D,S){if(e){var N=D.deletions;N===null?(D.deletions=[S],D.flags|=16):N.push(S)}}function n(D,S){if(!e)return null;for(;S!==null;)t(D,S),S=S.sibling;return null}function a(D){for(var S=new Map;D!==null;)D.key!==null?S.set(D.key,D):S.set(D.index,D),D=D.sibling;return S}function i(D,S){return D=en(D,S),D.index=0,D.sibling=null,D}function u(D,S,N){return D.index=N,e?(N=D.alternate,N!==null?(N=N.index,N<S?(D.flags|=67108866,S):N):(D.flags|=67108866,S)):(D.flags|=1048576,S)}function p(D){return e&&D.alternate===null&&(D.flags|=67108866),D}function g(D,S,N,U){return S===null||S.tag!==6?(S=Nu(N,D.mode,U),S.return=D,S):(S=i(S,N),S.return=D,S)}function E(D,S,N,U){var pe=N.type;return pe===T?I(D,S,N.props.children,U,N.key):S!==null&&(S.elementType===pe||typeof pe=="object"&&pe!==null&&pe.$$typeof===he&&ya(pe)===S.type)?(S=i(S,N.props),mo(S,N),S.return=D,S):(S=Ei(N.type,N.key,N.props,null,D.mode,U),mo(S,N),S.return=D,S)}function R(D,S,N,U){return S===null||S.tag!==4||S.stateNode.containerInfo!==N.containerInfo||S.stateNode.implementation!==N.implementation?(S=Ru(N,D.mode,U),S.return=D,S):(S=i(S,N.children||[]),S.return=D,S)}function I(D,S,N,U,pe){return S===null||S.tag!==7?(S=ha(N,D.mode,U,pe),S.return=D,S):(S=i(S,N),S.return=D,S)}function W(D,S,N){if(typeof S=="string"&&S!==""||typeof S=="number"||typeof S=="bigint")return S=Nu(""+S,D.mode,N),S.return=D,S;if(typeof S=="object"&&S!==null){switch(S.$$typeof){case P:return N=Ei(S.type,S.key,S.props,null,D.mode,N),mo(N,S),N.return=D,N;case C:return S=Ru(S,D.mode,N),S.return=D,S;case he:return S=ya(S),W(D,S,N)}if(_(S)||Y(S))return S=ha(S,D.mode,N,null),S.return=D,S;if(typeof S.then=="function")return W(D,_i(S),N);if(S.$$typeof===K)return W(D,Fi(D,S),N);Ni(D,S)}return null}function O(D,S,N,U){var pe=S!==null?S.key:null;if(typeof N=="string"&&N!==""||typeof N=="number"||typeof N=="bigint")return pe!==null?null:g(D,S,""+N,U);if(typeof N=="object"&&N!==null){switch(N.$$typeof){case P:return N.key===pe?E(D,S,N,U):null;case C:return N.key===pe?R(D,S,N,U):null;case he:return N=ya(N),O(D,S,N,U)}if(_(N)||Y(N))return pe!==null?null:I(D,S,N,U,null);if(typeof N.then=="function")return O(D,S,_i(N),U);if(N.$$typeof===K)return O(D,S,Fi(D,N),U);Ni(D,N)}return null}function z(D,S,N,U,pe){if(typeof U=="string"&&U!==""||typeof U=="number"||typeof U=="bigint")return D=D.get(N)||null,g(S,D,""+U,pe);if(typeof U=="object"&&U!==null){switch(U.$$typeof){case P:return D=D.get(U.key===null?N:U.key)||null,E(S,D,U,pe);case C:return D=D.get(U.key===null?N:U.key)||null,R(S,D,U,pe);case he:return U=ya(U),z(D,S,N,U,pe)}if(_(U)||Y(U))return D=D.get(N)||null,I(S,D,U,pe,null);if(typeof U.then=="function")return z(D,S,N,_i(U),pe);if(U.$$typeof===K)return z(D,S,N,Fi(S,U),pe);Ni(S,U)}return null}function le(D,S,N,U){for(var pe=null,qe=null,ce=S,Ae=S=0,Te=null;ce!==null&&Ae<N.length;Ae++){ce.index>Ae?(Te=ce,ce=null):Te=ce.sibling;var We=O(D,ce,N[Ae],U);if(We===null){ce===null&&(ce=Te);break}e&&ce&&We.alternate===null&&t(D,ce),S=u(We,S,Ae),qe===null?pe=We:qe.sibling=We,qe=We,ce=Te}if(Ae===N.length)return n(D,ce),Pe&&tn(D,Ae),pe;if(ce===null){for(;Ae<N.length;Ae++)ce=W(D,N[Ae],U),ce!==null&&(S=u(ce,S,Ae),qe===null?pe=ce:qe.sibling=ce,qe=ce);return Pe&&tn(D,Ae),pe}for(ce=a(ce);Ae<N.length;Ae++)Te=z(ce,D,Ae,N[Ae],U),Te!==null&&(e&&Te.alternate!==null&&ce.delete(Te.key===null?Ae:Te.key),S=u(Te,S,Ae),qe===null?pe=Te:qe.sibling=Te,qe=Te);return e&&ce.forEach(function(Gn){return t(D,Gn)}),Pe&&tn(D,Ae),pe}function be(D,S,N,U){if(N==null)throw Error(c(151));for(var pe=null,qe=null,ce=S,Ae=S=0,Te=null,We=N.next();ce!==null&&!We.done;Ae++,We=N.next()){ce.index>Ae?(Te=ce,ce=null):Te=ce.sibling;var Gn=O(D,ce,We.value,U);if(Gn===null){ce===null&&(ce=Te);break}e&&ce&&Gn.alternate===null&&t(D,ce),S=u(Gn,S,Ae),qe===null?pe=Gn:qe.sibling=Gn,qe=Gn,ce=Te}if(We.done)return n(D,ce),Pe&&tn(D,Ae),pe;if(ce===null){for(;!We.done;Ae++,We=N.next())We=W(D,We.value,U),We!==null&&(S=u(We,S,Ae),qe===null?pe=We:qe.sibling=We,qe=We);return Pe&&tn(D,Ae),pe}for(ce=a(ce);!We.done;Ae++,We=N.next())We=z(ce,D,Ae,We.value,U),We!==null&&(e&&We.alternate!==null&&ce.delete(We.key===null?Ae:We.key),S=u(We,S,Ae),qe===null?pe=We:qe.sibling=We,qe=We);return e&&ce.forEach(function(dk){return t(D,dk)}),Pe&&tn(D,Ae),pe}function Xe(D,S,N,U){if(typeof N=="object"&&N!==null&&N.type===T&&N.key===null&&(N=N.props.children),typeof N=="object"&&N!==null){switch(N.$$typeof){case P:e:{for(var pe=N.key;S!==null;){if(S.key===pe){if(pe=N.type,pe===T){if(S.tag===7){n(D,S.sibling),U=i(S,N.props.children),U.return=D,D=U;break e}}else if(S.elementType===pe||typeof pe=="object"&&pe!==null&&pe.$$typeof===he&&ya(pe)===S.type){n(D,S.sibling),U=i(S,N.props),mo(U,N),U.return=D,D=U;break e}n(D,S);break}else t(D,S);S=S.sibling}N.type===T?(U=ha(N.props.children,D.mode,U,N.key),U.return=D,D=U):(U=Ei(N.type,N.key,N.props,null,D.mode,U),mo(U,N),U.return=D,D=U)}return p(D);case C:e:{for(pe=N.key;S!==null;){if(S.key===pe)if(S.tag===4&&S.stateNode.containerInfo===N.containerInfo&&S.stateNode.implementation===N.implementation){n(D,S.sibling),U=i(S,N.children||[]),U.return=D,D=U;break e}else{n(D,S);break}else t(D,S);S=S.sibling}U=Ru(N,D.mode,U),U.return=D,D=U}return p(D);case he:return N=ya(N),Xe(D,S,N,U)}if(_(N))return le(D,S,N,U);if(Y(N)){if(pe=Y(N),typeof pe!="function")throw Error(c(150));return N=pe.call(N),be(D,S,N,U)}if(typeof N.then=="function")return Xe(D,S,_i(N),U);if(N.$$typeof===K)return Xe(D,S,Fi(D,N),U);Ni(D,N)}return typeof N=="string"&&N!==""||typeof N=="number"||typeof N=="bigint"?(N=""+N,S!==null&&S.tag===6?(n(D,S.sibling),U=i(S,N),U.return=D,D=U):(n(D,S),U=Nu(N,D.mode,U),U.return=D,D=U),p(D)):n(D,S)}return function(D,S,N,U){try{ho=0;var pe=Xe(D,S,N,U);return ul=null,pe}catch(ce){if(ce===sl||ce===Ai)throw ce;var qe=sr(29,ce,null,D.mode);return qe.lanes=U,qe.return=D,qe}finally{}}}var wa=hp(!0),mp=hp(!1),Rn=!1;function Wu(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function Hu(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function On(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function jn(e,t,n){var a=e.updateQueue;if(a===null)return null;if(a=a.shared,(Ve&2)!==0){var i=a.pending;return i===null?t.next=t:(t.next=i.next,i.next=t),a.pending=t,t=xi(e),Zf(e,null,n),t}return wi(e,a,t,n),xi(e)}function go(e,t,n){if(t=t.updateQueue,t!==null&&(t=t.shared,(n&4194048)!==0)){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,ai(e,n)}}function Vu(e,t){var n=e.updateQueue,a=e.alternate;if(a!==null&&(a=a.updateQueue,n===a)){var i=null,u=null;if(n=n.firstBaseUpdate,n!==null){do{var p={lane:n.lane,tag:n.tag,payload:n.payload,callback:null,next:null};u===null?i=u=p:u=u.next=p,n=n.next}while(n!==null);u===null?i=u=t:u=u.next=t}else i=u=t;n={baseState:a.baseState,firstBaseUpdate:i,lastBaseUpdate:u,shared:a.shared,callbacks:a.callbacks},e.updateQueue=n;return}e=n.lastBaseUpdate,e===null?n.firstBaseUpdate=t:e.next=t,n.lastBaseUpdate=t}var Qu=!1;function vo(){if(Qu){var e=il;if(e!==null)throw e}}function bo(e,t,n,a){Qu=!1;var i=e.updateQueue;Rn=!1;var u=i.firstBaseUpdate,p=i.lastBaseUpdate,g=i.shared.pending;if(g!==null){i.shared.pending=null;var E=g,R=E.next;E.next=null,p===null?u=R:p.next=R,p=E;var I=e.alternate;I!==null&&(I=I.updateQueue,g=I.lastBaseUpdate,g!==p&&(g===null?I.firstBaseUpdate=R:g.next=R,I.lastBaseUpdate=E))}if(u!==null){var W=i.baseState;p=0,I=R=E=null,g=u;do{var O=g.lane&-536870913,z=O!==g.lane;if(z?(je&O)===O:(a&O)===O){O!==0&&O===ol&&(Qu=!0),I!==null&&(I=I.next={lane:0,tag:g.tag,payload:g.payload,callback:null,next:null});e:{var le=e,be=g;O=t;var Xe=n;switch(be.tag){case 1:if(le=be.payload,typeof le=="function"){W=le.call(Xe,W,O);break e}W=le;break e;case 3:le.flags=le.flags&-65537|128;case 0:if(le=be.payload,O=typeof le=="function"?le.call(Xe,W,O):le,O==null)break e;W=k({},W,O);break e;case 2:Rn=!0}}O=g.callback,O!==null&&(e.flags|=64,z&&(e.flags|=8192),z=i.callbacks,z===null?i.callbacks=[O]:z.push(O))}else z={lane:O,tag:g.tag,payload:g.payload,callback:g.callback,next:null},I===null?(R=I=z,E=W):I=I.next=z,p|=O;if(g=g.next,g===null){if(g=i.shared.pending,g===null)break;z=g,g=z.next,z.next=null,i.lastBaseUpdate=z,i.shared.pending=null}}while(!0);I===null&&(E=W),i.baseState=E,i.firstBaseUpdate=R,i.lastBaseUpdate=I,u===null&&(i.shared.lanes=0),In|=p,e.lanes=p,e.memoizedState=W}}function gp(e,t){if(typeof e!="function")throw Error(c(191,e));e.call(t)}function vp(e,t){var n=e.callbacks;if(n!==null)for(e.callbacks=null,e=0;e<n.length;e++)gp(n[e],t)}var cl=x(null),Ri=x(0);function bp(e,t){e=pn,q(Ri,e),q(cl,t),pn=e|t.baseLanes}function Ku(){q(Ri,pn),q(cl,cl.current)}function Gu(){pn=Ri.current,j(cl),j(Ri)}var ur=x(null),Or=null;function Tn(e){var t=e.alternate;q(gt,gt.current&1),q(ur,e),Or===null&&(t===null||cl.current!==null||t.memoizedState!==null)&&(Or=e)}function Ju(e){q(gt,gt.current),q(ur,e),Or===null&&(Or=e)}function yp(e){e.tag===22?(q(gt,gt.current),q(ur,e),Or===null&&(Or=e)):zn()}function zn(){q(gt,gt.current),q(ur,ur.current)}function cr(e){j(ur),Or===e&&(Or=null),j(gt)}var gt=x(0);function Oi(e){for(var t=e;t!==null;){if(t.tag===13){var n=t.memoizedState;if(n!==null&&(n=n.dehydrated,n===null||ed(n)||td(n)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var an=0,Se=null,Ye=null,xt=null,ji=!1,dl=!1,xa=!1,Ti=0,yo=0,fl=null,ny=0;function ht(){throw Error(c(321))}function Yu(e,t){if(t===null)return!1;for(var n=0;n<t.length&&n<e.length;n++)if(!ir(e[n],t[n]))return!1;return!0}function Zu(e,t,n,a,i,u){return an=u,Se=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,M.H=e===null||e.memoizedState===null?rh:pc,xa=!1,u=n(a,i),xa=!1,dl&&(u=wp(t,n,a,i)),kp(e),u}function kp(e){M.H=xo;var t=Ye!==null&&Ye.next!==null;if(an=0,xt=Ye=Se=null,ji=!1,yo=0,fl=null,t)throw Error(c(300));e===null||Et||(e=e.dependencies,e!==null&&Si(e)&&(Et=!0))}function wp(e,t,n,a){Se=e;var i=0;do{if(dl&&(fl=null),yo=0,dl=!1,25<=i)throw Error(c(301));if(i+=1,xt=Ye=null,e.updateQueue!=null){var u=e.updateQueue;u.lastEffect=null,u.events=null,u.stores=null,u.memoCache!=null&&(u.memoCache.index=0)}M.H=nh,u=t(n,a)}while(dl);return u}function ay(){var e=M.H,t=e.useState()[0];return t=typeof t.then=="function"?ko(t):t,e=e.useState()[0],(Ye!==null?Ye.memoizedState:null)!==e&&(Se.flags|=1024),t}function Xu(){var e=Ti!==0;return Ti=0,e}function ec(e,t,n){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~n}function tc(e){if(ji){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}ji=!1}an=0,xt=Ye=Se=null,dl=!1,yo=Ti=0,fl=null}function Wt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return xt===null?Se.memoizedState=xt=e:xt=xt.next=e,xt}function vt(){if(Ye===null){var e=Se.alternate;e=e!==null?e.memoizedState:null}else e=Ye.next;var t=xt===null?Se.memoizedState:xt.next;if(t!==null)xt=t,Ye=e;else{if(e===null)throw Se.alternate===null?Error(c(467)):Error(c(310));Ye=e,e={memoizedState:Ye.memoizedState,baseState:Ye.baseState,baseQueue:Ye.baseQueue,queue:Ye.queue,next:null},xt===null?Se.memoizedState=xt=e:xt=xt.next=e}return xt}function zi(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function ko(e){var t=yo;return yo+=1,fl===null&&(fl=[]),e=dp(fl,e,t),t=Se,(xt===null?t.memoizedState:xt.next)===null&&(t=t.alternate,M.H=t===null||t.memoizedState===null?rh:pc),e}function Pi(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return ko(e);if(e.$$typeof===K)return Tt(e)}throw Error(c(438,String(e)))}function rc(e){var t=null,n=Se.updateQueue;if(n!==null&&(t=n.memoCache),t==null){var a=Se.alternate;a!==null&&(a=a.updateQueue,a!==null&&(a=a.memoCache,a!=null&&(t={data:a.data.map(function(i){return i.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),n===null&&(n=zi(),Se.updateQueue=n),n.memoCache=t,n=t.data[t.index],n===void 0)for(n=t.data[t.index]=Array(e),a=0;a<e;a++)n[a]=Ce;return t.index++,n}function ln(e,t){return typeof t=="function"?t(e):t}function Li(e){var t=vt();return nc(t,Ye,e)}function nc(e,t,n){var a=e.queue;if(a===null)throw Error(c(311));a.lastRenderedReducer=n;var i=e.baseQueue,u=a.pending;if(u!==null){if(i!==null){var p=i.next;i.next=u.next,u.next=p}t.baseQueue=i=u,a.pending=null}if(u=e.baseState,i===null)e.memoizedState=u;else{t=i.next;var g=p=null,E=null,R=t,I=!1;do{var W=R.lane&-536870913;if(W!==R.lane?(je&W)===W:(an&W)===W){var O=R.revertLane;if(O===0)E!==null&&(E=E.next={lane:0,revertLane:0,gesture:null,action:R.action,hasEagerState:R.hasEagerState,eagerState:R.eagerState,next:null}),W===ol&&(I=!0);else if((an&O)===O){R=R.next,O===ol&&(I=!0);continue}else W={lane:0,revertLane:R.revertLane,gesture:null,action:R.action,hasEagerState:R.hasEagerState,eagerState:R.eagerState,next:null},E===null?(g=E=W,p=u):E=E.next=W,Se.lanes|=O,In|=O;W=R.action,xa&&n(u,W),u=R.hasEagerState?R.eagerState:n(u,W)}else O={lane:W,revertLane:R.revertLane,gesture:R.gesture,action:R.action,hasEagerState:R.hasEagerState,eagerState:R.eagerState,next:null},E===null?(g=E=O,p=u):E=E.next=O,Se.lanes|=W,In|=W;R=R.next}while(R!==null&&R!==t);if(E===null?p=u:E.next=g,!ir(u,e.memoizedState)&&(Et=!0,I&&(n=il,n!==null)))throw n;e.memoizedState=u,e.baseState=p,e.baseQueue=E,a.lastRenderedState=u}return i===null&&(a.lanes=0),[e.memoizedState,a.dispatch]}function ac(e){var t=vt(),n=t.queue;if(n===null)throw Error(c(311));n.lastRenderedReducer=e;var a=n.dispatch,i=n.pending,u=t.memoizedState;if(i!==null){n.pending=null;var p=i=i.next;do u=e(u,p.action),p=p.next;while(p!==i);ir(u,t.memoizedState)||(Et=!0),t.memoizedState=u,t.baseQueue===null&&(t.baseState=u),n.lastRenderedState=u}return[u,a]}function xp(e,t,n){var a=Se,i=vt(),u=Pe;if(u){if(n===void 0)throw Error(c(407));n=n()}else n=t();var p=!ir((Ye||i).memoizedState,n);if(p&&(i.memoizedState=n,Et=!0),i=i.queue,ic(Sp.bind(null,a,i,e),[e]),i.getSnapshot!==t||p||xt!==null&&xt.memoizedState.tag&1){if(a.flags|=2048,pl(9,{destroy:void 0},Cp.bind(null,a,i,n,t),null),et===null)throw Error(c(349));u||(an&127)!==0||Ep(a,t,n)}return n}function Ep(e,t,n){e.flags|=16384,e={getSnapshot:t,value:n},t=Se.updateQueue,t===null?(t=zi(),Se.updateQueue=t,t.stores=[e]):(n=t.stores,n===null?t.stores=[e]:n.push(e))}function Cp(e,t,n,a){t.value=n,t.getSnapshot=a,Fp(t)&&Dp(e)}function Sp(e,t,n){return n(function(){Fp(t)&&Dp(e)})}function Fp(e){var t=e.getSnapshot;e=e.value;try{var n=t();return!ir(e,n)}catch{return!0}}function Dp(e){var t=pa(e,2);t!==null&&Xt(t,e,2)}function lc(e){var t=Wt();if(typeof e=="function"){var n=e;if(e=n(),xa){_e(!0);try{n()}finally{_e(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:ln,lastRenderedState:e},t}function Ap(e,t,n,a){return e.baseState=n,nc(e,Ye,typeof a=="function"?a:ln)}function ly(e,t,n,a,i){if(Ui(e))throw Error(c(485));if(e=t.action,e!==null){var u={payload:i,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(p){u.listeners.push(p)}};M.T!==null?n(!0):u.isTransition=!1,a(u),n=t.pending,n===null?(u.next=t.pending=u,Bp(t,u)):(u.next=n.next,t.pending=n.next=u)}}function Bp(e,t){var n=t.action,a=t.payload,i=e.state;if(t.isTransition){var u=M.T,p={};M.T=p;try{var g=n(i,a),E=M.S;E!==null&&E(p,g),_p(e,t,g)}catch(R){oc(e,t,R)}finally{u!==null&&p.types!==null&&(u.types=p.types),M.T=u}}else try{u=n(i,a),_p(e,t,u)}catch(R){oc(e,t,R)}}function _p(e,t,n){n!==null&&typeof n=="object"&&typeof n.then=="function"?n.then(function(a){Np(e,t,a)},function(a){return oc(e,t,a)}):Np(e,t,n)}function Np(e,t,n){t.status="fulfilled",t.value=n,Rp(t),e.state=n,t=e.pending,t!==null&&(n=t.next,n===t?e.pending=null:(n=n.next,t.next=n,Bp(e,n)))}function oc(e,t,n){var a=e.pending;if(e.pending=null,a!==null){a=a.next;do t.status="rejected",t.reason=n,Rp(t),t=t.next;while(t!==a)}e.action=null}function Rp(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Op(e,t){return t}function jp(e,t){if(Pe){var n=et.formState;if(n!==null){e:{var a=Se;if(Pe){if(at){t:{for(var i=at,u=Er;i.nodeType!==8;){if(!u){i=null;break t}if(i=Cr(i.nextSibling),i===null){i=null;break t}}u=i.data,i=u==="F!"||u==="F"?i:null}if(i){at=Cr(i.nextSibling),a=i.data==="F!";break e}}_n(a)}a=!1}a&&(t=n[0])}}return n=Wt(),n.memoizedState=n.baseState=t,a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Op,lastRenderedState:t},n.queue=a,n=Xp.bind(null,Se,a),a.dispatch=n,a=lc(!1),u=fc.bind(null,Se,!1,a.queue),a=Wt(),i={state:t,dispatch:null,action:e,pending:null},a.queue=i,n=ly.bind(null,Se,i,u,n),i.dispatch=n,a.memoizedState=e,[t,n,!1]}function Tp(e){var t=vt();return zp(t,Ye,e)}function zp(e,t,n){if(t=nc(e,t,Op)[0],e=Li(ln)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var a=ko(t)}catch(p){throw p===sl?Ai:p}else a=t;t=vt();var i=t.queue,u=i.dispatch;return n!==t.memoizedState&&(Se.flags|=2048,pl(9,{destroy:void 0},oy.bind(null,i,n),null)),[a,u,e]}function oy(e,t){e.action=t}function Pp(e){var t=vt(),n=Ye;if(n!==null)return zp(t,n,e);vt(),t=t.memoizedState,n=vt();var a=n.queue.dispatch;return n.memoizedState=e,[t,a,!1]}function pl(e,t,n,a){return e={tag:e,create:n,deps:a,inst:t,next:null},t=Se.updateQueue,t===null&&(t=zi(),Se.updateQueue=t),n=t.lastEffect,n===null?t.lastEffect=e.next=e:(a=n.next,n.next=e,e.next=a,t.lastEffect=e),e}function Lp(){return vt().memoizedState}function Ii(e,t,n,a){var i=Wt();Se.flags|=e,i.memoizedState=pl(1|t,{destroy:void 0},n,a===void 0?null:a)}function Mi(e,t,n,a){var i=vt();a=a===void 0?null:a;var u=i.memoizedState.inst;Ye!==null&&a!==null&&Yu(a,Ye.memoizedState.deps)?i.memoizedState=pl(t,u,n,a):(Se.flags|=e,i.memoizedState=pl(1|t,u,n,a))}function Ip(e,t){Ii(8390656,8,e,t)}function ic(e,t){Mi(2048,8,e,t)}function iy(e){Se.flags|=4;var t=Se.updateQueue;if(t===null)t=zi(),Se.updateQueue=t,t.events=[e];else{var n=t.events;n===null?t.events=[e]:n.push(e)}}function Mp(e){var t=vt().memoizedState;return iy({ref:t,nextImpl:e}),function(){if((Ve&2)!==0)throw Error(c(440));return t.impl.apply(void 0,arguments)}}function Up(e,t){return Mi(4,2,e,t)}function $p(e,t){return Mi(4,4,e,t)}function qp(e,t){if(typeof t=="function"){e=e();var n=t(e);return function(){typeof n=="function"?n():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function Wp(e,t,n){n=n!=null?n.concat([e]):null,Mi(4,4,qp.bind(null,t,e),n)}function sc(){}function Hp(e,t){var n=vt();t=t===void 0?null:t;var a=n.memoizedState;return t!==null&&Yu(t,a[1])?a[0]:(n.memoizedState=[e,t],e)}function Vp(e,t){var n=vt();t=t===void 0?null:t;var a=n.memoizedState;if(t!==null&&Yu(t,a[1]))return a[0];if(a=e(),xa){_e(!0);try{e()}finally{_e(!1)}}return n.memoizedState=[a,t],a}function uc(e,t,n){return n===void 0||(an&1073741824)!==0&&(je&261930)===0?e.memoizedState=t:(e.memoizedState=n,e=Qh(),Se.lanes|=e,In|=e,n)}function Qp(e,t,n,a){return ir(n,t)?n:cl.current!==null?(e=uc(e,n,a),ir(e,t)||(Et=!0),e):(an&42)===0||(an&1073741824)!==0&&(je&261930)===0?(Et=!0,e.memoizedState=n):(e=Qh(),Se.lanes|=e,In|=e,t)}function Kp(e,t,n,a,i){var u=B.p;B.p=u!==0&&8>u?u:8;var p=M.T,g={};M.T=g,fc(e,!1,t,n);try{var E=i(),R=M.S;if(R!==null&&R(g,E),E!==null&&typeof E=="object"&&typeof E.then=="function"){var I=ry(E,a);wo(e,t,I,pr(e))}else wo(e,t,a,pr(e))}catch(W){wo(e,t,{then:function(){},status:"rejected",reason:W},pr())}finally{B.p=u,p!==null&&g.types!==null&&(p.types=g.types),M.T=p}}function sy(){}function cc(e,t,n,a){if(e.tag!==5)throw Error(c(476));var i=Gp(e).queue;Kp(e,i,t,ge,n===null?sy:function(){return Jp(e),n(a)})}function Gp(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:ge,baseState:ge,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:ln,lastRenderedState:ge},next:null};var n={};return t.next={memoizedState:n,baseState:n,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:ln,lastRenderedState:n},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function Jp(e){var t=Gp(e);t.next===null&&(t=e.alternate.memoizedState),wo(e,t.next.queue,{},pr())}function dc(){return Tt(Lo)}function Yp(){return vt().memoizedState}function Zp(){return vt().memoizedState}function uy(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var n=pr();e=On(n);var a=jn(t,e,n);a!==null&&(Xt(a,t,n),go(a,t,n)),t={cache:Mu()},e.payload=t;return}t=t.return}}function cy(e,t,n){var a=pr();n={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null},Ui(e)?eh(t,n):(n=Bu(e,t,n,a),n!==null&&(Xt(n,e,a),th(n,t,a)))}function Xp(e,t,n){var a=pr();wo(e,t,n,a)}function wo(e,t,n,a){var i={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null};if(Ui(e))eh(t,i);else{var u=e.alternate;if(e.lanes===0&&(u===null||u.lanes===0)&&(u=t.lastRenderedReducer,u!==null))try{var p=t.lastRenderedState,g=u(p,n);if(i.hasEagerState=!0,i.eagerState=g,ir(g,p))return wi(e,t,i,0),et===null&&ki(),!1}catch{}finally{}if(n=Bu(e,t,i,a),n!==null)return Xt(n,e,a),th(n,t,a),!0}return!1}function fc(e,t,n,a){if(a={lane:2,revertLane:Wc(),gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},Ui(e)){if(t)throw Error(c(479))}else t=Bu(e,n,a,2),t!==null&&Xt(t,e,2)}function Ui(e){var t=e.alternate;return e===Se||t!==null&&t===Se}function eh(e,t){dl=ji=!0;var n=e.pending;n===null?t.next=t:(t.next=n.next,n.next=t),e.pending=t}function th(e,t,n){if((n&4194048)!==0){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,ai(e,n)}}var xo={readContext:Tt,use:Pi,useCallback:ht,useContext:ht,useEffect:ht,useImperativeHandle:ht,useLayoutEffect:ht,useInsertionEffect:ht,useMemo:ht,useReducer:ht,useRef:ht,useState:ht,useDebugValue:ht,useDeferredValue:ht,useTransition:ht,useSyncExternalStore:ht,useId:ht,useHostTransitionStatus:ht,useFormState:ht,useActionState:ht,useOptimistic:ht,useMemoCache:ht,useCacheRefresh:ht};xo.useEffectEvent=ht;var rh={readContext:Tt,use:Pi,useCallback:function(e,t){return Wt().memoizedState=[e,t===void 0?null:t],e},useContext:Tt,useEffect:Ip,useImperativeHandle:function(e,t,n){n=n!=null?n.concat([e]):null,Ii(4194308,4,qp.bind(null,t,e),n)},useLayoutEffect:function(e,t){return Ii(4194308,4,e,t)},useInsertionEffect:function(e,t){Ii(4,2,e,t)},useMemo:function(e,t){var n=Wt();t=t===void 0?null:t;var a=e();if(xa){_e(!0);try{e()}finally{_e(!1)}}return n.memoizedState=[a,t],a},useReducer:function(e,t,n){var a=Wt();if(n!==void 0){var i=n(t);if(xa){_e(!0);try{n(t)}finally{_e(!1)}}}else i=t;return a.memoizedState=a.baseState=i,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:i},a.queue=e,e=e.dispatch=cy.bind(null,Se,e),[a.memoizedState,e]},useRef:function(e){var t=Wt();return e={current:e},t.memoizedState=e},useState:function(e){e=lc(e);var t=e.queue,n=Xp.bind(null,Se,t);return t.dispatch=n,[e.memoizedState,n]},useDebugValue:sc,useDeferredValue:function(e,t){var n=Wt();return uc(n,e,t)},useTransition:function(){var e=lc(!1);return e=Kp.bind(null,Se,e.queue,!0,!1),Wt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,n){var a=Se,i=Wt();if(Pe){if(n===void 0)throw Error(c(407));n=n()}else{if(n=t(),et===null)throw Error(c(349));(je&127)!==0||Ep(a,t,n)}i.memoizedState=n;var u={value:n,getSnapshot:t};return i.queue=u,Ip(Sp.bind(null,a,u,e),[e]),a.flags|=2048,pl(9,{destroy:void 0},Cp.bind(null,a,u,n,t),null),n},useId:function(){var e=Wt(),t=et.identifierPrefix;if(Pe){var n=Mr,a=Ir;n=(a&~(1<<32-_t(a)-1)).toString(32)+n,t="_"+t+"R_"+n,n=Ti++,0<n&&(t+="H"+n.toString(32)),t+="_"}else n=ny++,t="_"+t+"r_"+n.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:dc,useFormState:jp,useActionState:jp,useOptimistic:function(e){var t=Wt();t.memoizedState=t.baseState=e;var n={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=n,t=fc.bind(null,Se,!0,n),n.dispatch=t,[e,t]},useMemoCache:rc,useCacheRefresh:function(){return Wt().memoizedState=uy.bind(null,Se)},useEffectEvent:function(e){var t=Wt(),n={impl:e};return t.memoizedState=n,function(){if((Ve&2)!==0)throw Error(c(440));return n.impl.apply(void 0,arguments)}}},pc={readContext:Tt,use:Pi,useCallback:Hp,useContext:Tt,useEffect:ic,useImperativeHandle:Wp,useInsertionEffect:Up,useLayoutEffect:$p,useMemo:Vp,useReducer:Li,useRef:Lp,useState:function(){return Li(ln)},useDebugValue:sc,useDeferredValue:function(e,t){var n=vt();return Qp(n,Ye.memoizedState,e,t)},useTransition:function(){var e=Li(ln)[0],t=vt().memoizedState;return[typeof e=="boolean"?e:ko(e),t]},useSyncExternalStore:xp,useId:Yp,useHostTransitionStatus:dc,useFormState:Tp,useActionState:Tp,useOptimistic:function(e,t){var n=vt();return Ap(n,Ye,e,t)},useMemoCache:rc,useCacheRefresh:Zp};pc.useEffectEvent=Mp;var nh={readContext:Tt,use:Pi,useCallback:Hp,useContext:Tt,useEffect:ic,useImperativeHandle:Wp,useInsertionEffect:Up,useLayoutEffect:$p,useMemo:Vp,useReducer:ac,useRef:Lp,useState:function(){return ac(ln)},useDebugValue:sc,useDeferredValue:function(e,t){var n=vt();return Ye===null?uc(n,e,t):Qp(n,Ye.memoizedState,e,t)},useTransition:function(){var e=ac(ln)[0],t=vt().memoizedState;return[typeof e=="boolean"?e:ko(e),t]},useSyncExternalStore:xp,useId:Yp,useHostTransitionStatus:dc,useFormState:Pp,useActionState:Pp,useOptimistic:function(e,t){var n=vt();return Ye!==null?Ap(n,Ye,e,t):(n.baseState=e,[e,n.queue.dispatch])},useMemoCache:rc,useCacheRefresh:Zp};nh.useEffectEvent=Mp;function hc(e,t,n,a){t=e.memoizedState,n=n(a,t),n=n==null?t:k({},t,n),e.memoizedState=n,e.lanes===0&&(e.updateQueue.baseState=n)}var mc={enqueueSetState:function(e,t,n){e=e._reactInternals;var a=pr(),i=On(a);i.payload=t,n!=null&&(i.callback=n),t=jn(e,i,a),t!==null&&(Xt(t,e,a),go(t,e,a))},enqueueReplaceState:function(e,t,n){e=e._reactInternals;var a=pr(),i=On(a);i.tag=1,i.payload=t,n!=null&&(i.callback=n),t=jn(e,i,a),t!==null&&(Xt(t,e,a),go(t,e,a))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var n=pr(),a=On(n);a.tag=2,t!=null&&(a.callback=t),t=jn(e,a,n),t!==null&&(Xt(t,e,n),go(t,e,n))}};function ah(e,t,n,a,i,u,p){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(a,u,p):t.prototype&&t.prototype.isPureReactComponent?!io(n,a)||!io(i,u):!0}function lh(e,t,n,a){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(n,a),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(n,a),t.state!==e&&mc.enqueueReplaceState(t,t.state,null)}function Ea(e,t){var n=t;if("ref"in t){n={};for(var a in t)a!=="ref"&&(n[a]=t[a])}if(e=e.defaultProps){n===t&&(n=k({},n));for(var i in e)n[i]===void 0&&(n[i]=e[i])}return n}function oh(e){yi(e)}function ih(e){console.error(e)}function sh(e){yi(e)}function $i(e,t){try{var n=e.onUncaughtError;n(t.value,{componentStack:t.stack})}catch(a){setTimeout(function(){throw a})}}function uh(e,t,n){try{var a=e.onCaughtError;a(n.value,{componentStack:n.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(i){setTimeout(function(){throw i})}}function gc(e,t,n){return n=On(n),n.tag=3,n.payload={element:null},n.callback=function(){$i(e,t)},n}function ch(e){return e=On(e),e.tag=3,e}function dh(e,t,n,a){var i=n.type.getDerivedStateFromError;if(typeof i=="function"){var u=a.value;e.payload=function(){return i(u)},e.callback=function(){uh(t,n,a)}}var p=n.stateNode;p!==null&&typeof p.componentDidCatch=="function"&&(e.callback=function(){uh(t,n,a),typeof i!="function"&&(Mn===null?Mn=new Set([this]):Mn.add(this));var g=a.stack;this.componentDidCatch(a.value,{componentStack:g!==null?g:""})})}function dy(e,t,n,a,i){if(n.flags|=32768,a!==null&&typeof a=="object"&&typeof a.then=="function"){if(t=n.alternate,t!==null&&ll(t,n,i,!0),n=ur.current,n!==null){switch(n.tag){case 31:case 13:return Or===null?es():n.alternate===null&&mt===0&&(mt=3),n.flags&=-257,n.flags|=65536,n.lanes=i,a===Bi?n.flags|=16384:(t=n.updateQueue,t===null?n.updateQueue=new Set([a]):t.add(a),Uc(e,a,i)),!1;case 22:return n.flags|=65536,a===Bi?n.flags|=16384:(t=n.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([a])},n.updateQueue=t):(n=t.retryQueue,n===null?t.retryQueue=new Set([a]):n.add(a)),Uc(e,a,i)),!1}throw Error(c(435,n.tag))}return Uc(e,a,i),es(),!1}if(Pe)return t=ur.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=i,a!==Tu&&(e=Error(c(422),{cause:a}),co(kr(e,n)))):(a!==Tu&&(t=Error(c(423),{cause:a}),co(kr(t,n))),e=e.current.alternate,e.flags|=65536,i&=-i,e.lanes|=i,a=kr(a,n),i=gc(e.stateNode,a,i),Vu(e,i),mt!==4&&(mt=2)),!1;var u=Error(c(520),{cause:a});if(u=kr(u,n),_o===null?_o=[u]:_o.push(u),mt!==4&&(mt=2),t===null)return!0;a=kr(a,n),n=t;do{switch(n.tag){case 3:return n.flags|=65536,e=i&-i,n.lanes|=e,e=gc(n.stateNode,a,e),Vu(n,e),!1;case 1:if(t=n.type,u=n.stateNode,(n.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||u!==null&&typeof u.componentDidCatch=="function"&&(Mn===null||!Mn.has(u))))return n.flags|=65536,i&=-i,n.lanes|=i,i=ch(i),dh(i,e,n,a),Vu(n,i),!1}n=n.return}while(n!==null);return!1}var vc=Error(c(461)),Et=!1;function zt(e,t,n,a){t.child=e===null?mp(t,null,n,a):wa(t,e.child,n,a)}function fh(e,t,n,a,i){n=n.render;var u=t.ref;if("ref"in a){var p={};for(var g in a)g!=="ref"&&(p[g]=a[g])}else p=a;return va(t),a=Zu(e,t,n,p,u,i),g=Xu(),e!==null&&!Et?(ec(e,t,i),on(e,t,i)):(Pe&&g&&Ou(t),t.flags|=1,zt(e,t,a,i),t.child)}function ph(e,t,n,a,i){if(e===null){var u=n.type;return typeof u=="function"&&!_u(u)&&u.defaultProps===void 0&&n.compare===null?(t.tag=15,t.type=u,hh(e,t,u,a,i)):(e=Ei(n.type,null,a,t,t.mode,i),e.ref=t.ref,e.return=t,t.child=e)}if(u=e.child,!Sc(e,i)){var p=u.memoizedProps;if(n=n.compare,n=n!==null?n:io,n(p,a)&&e.ref===t.ref)return on(e,t,i)}return t.flags|=1,e=en(u,a),e.ref=t.ref,e.return=t,t.child=e}function hh(e,t,n,a,i){if(e!==null){var u=e.memoizedProps;if(io(u,a)&&e.ref===t.ref)if(Et=!1,t.pendingProps=a=u,Sc(e,i))(e.flags&131072)!==0&&(Et=!0);else return t.lanes=e.lanes,on(e,t,i)}return bc(e,t,n,a,i)}function mh(e,t,n,a){var i=a.children,u=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),a.mode==="hidden"){if((t.flags&128)!==0){if(u=u!==null?u.baseLanes|n:n,e!==null){for(a=t.child=e.child,i=0;a!==null;)i=i|a.lanes|a.childLanes,a=a.sibling;a=i&~u}else a=0,t.child=null;return gh(e,t,u,n,a)}if((n&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&Di(t,u!==null?u.cachePool:null),u!==null?bp(t,u):Ku(),yp(t);else return a=t.lanes=536870912,gh(e,t,u!==null?u.baseLanes|n:n,n,a)}else u!==null?(Di(t,u.cachePool),bp(t,u),zn(),t.memoizedState=null):(e!==null&&Di(t,null),Ku(),zn());return zt(e,t,i,n),t.child}function Eo(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function gh(e,t,n,a,i){var u=$u();return u=u===null?null:{parent:wt._currentValue,pool:u},t.memoizedState={baseLanes:n,cachePool:u},e!==null&&Di(t,null),Ku(),yp(t),e!==null&&ll(e,t,a,!0),t.childLanes=i,null}function qi(e,t){return t=Hi({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function vh(e,t,n){return wa(t,e.child,null,n),e=qi(t,t.pendingProps),e.flags|=2,cr(t),t.memoizedState=null,e}function fy(e,t,n){var a=t.pendingProps,i=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(Pe){if(a.mode==="hidden")return e=qi(t,a),t.lanes=536870912,Eo(null,e);if(Ju(t),(e=at)?(e=Nm(e,Er),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:An!==null?{id:Ir,overflow:Mr}:null,retryLane:536870912,hydrationErrors:null},n=ep(e),n.return=t,t.child=n,jt=t,at=null)):e=null,e===null)throw _n(t);return t.lanes=536870912,null}return qi(t,a)}var u=e.memoizedState;if(u!==null){var p=u.dehydrated;if(Ju(t),i)if(t.flags&256)t.flags&=-257,t=vh(e,t,n);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(c(558));else if(Et||ll(e,t,n,!1),i=(n&e.childLanes)!==0,Et||i){if(a=et,a!==null&&(p=sa(a,n),p!==0&&p!==u.retryLane))throw u.retryLane=p,pa(e,p),Xt(a,e,p),vc;es(),t=vh(e,t,n)}else e=u.treeContext,at=Cr(p.nextSibling),jt=t,Pe=!0,Bn=null,Er=!1,e!==null&&np(t,e),t=qi(t,a),t.flags|=4096;return t}return e=en(e.child,{mode:a.mode,children:a.children}),e.ref=t.ref,t.child=e,e.return=t,e}function Wi(e,t){var n=t.ref;if(n===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof n!="function"&&typeof n!="object")throw Error(c(284));(e===null||e.ref!==n)&&(t.flags|=4194816)}}function bc(e,t,n,a,i){return va(t),n=Zu(e,t,n,a,void 0,i),a=Xu(),e!==null&&!Et?(ec(e,t,i),on(e,t,i)):(Pe&&a&&Ou(t),t.flags|=1,zt(e,t,n,i),t.child)}function bh(e,t,n,a,i,u){return va(t),t.updateQueue=null,n=wp(t,a,n,i),kp(e),a=Xu(),e!==null&&!Et?(ec(e,t,u),on(e,t,u)):(Pe&&a&&Ou(t),t.flags|=1,zt(e,t,n,u),t.child)}function yh(e,t,n,a,i){if(va(t),t.stateNode===null){var u=tl,p=n.contextType;typeof p=="object"&&p!==null&&(u=Tt(p)),u=new n(a,u),t.memoizedState=u.state!==null&&u.state!==void 0?u.state:null,u.updater=mc,t.stateNode=u,u._reactInternals=t,u=t.stateNode,u.props=a,u.state=t.memoizedState,u.refs={},Wu(t),p=n.contextType,u.context=typeof p=="object"&&p!==null?Tt(p):tl,u.state=t.memoizedState,p=n.getDerivedStateFromProps,typeof p=="function"&&(hc(t,n,p,a),u.state=t.memoizedState),typeof n.getDerivedStateFromProps=="function"||typeof u.getSnapshotBeforeUpdate=="function"||typeof u.UNSAFE_componentWillMount!="function"&&typeof u.componentWillMount!="function"||(p=u.state,typeof u.componentWillMount=="function"&&u.componentWillMount(),typeof u.UNSAFE_componentWillMount=="function"&&u.UNSAFE_componentWillMount(),p!==u.state&&mc.enqueueReplaceState(u,u.state,null),bo(t,a,u,i),vo(),u.state=t.memoizedState),typeof u.componentDidMount=="function"&&(t.flags|=4194308),a=!0}else if(e===null){u=t.stateNode;var g=t.memoizedProps,E=Ea(n,g);u.props=E;var R=u.context,I=n.contextType;p=tl,typeof I=="object"&&I!==null&&(p=Tt(I));var W=n.getDerivedStateFromProps;I=typeof W=="function"||typeof u.getSnapshotBeforeUpdate=="function",g=t.pendingProps!==g,I||typeof u.UNSAFE_componentWillReceiveProps!="function"&&typeof u.componentWillReceiveProps!="function"||(g||R!==p)&&lh(t,u,a,p),Rn=!1;var O=t.memoizedState;u.state=O,bo(t,a,u,i),vo(),R=t.memoizedState,g||O!==R||Rn?(typeof W=="function"&&(hc(t,n,W,a),R=t.memoizedState),(E=Rn||ah(t,n,E,a,O,R,p))?(I||typeof u.UNSAFE_componentWillMount!="function"&&typeof u.componentWillMount!="function"||(typeof u.componentWillMount=="function"&&u.componentWillMount(),typeof u.UNSAFE_componentWillMount=="function"&&u.UNSAFE_componentWillMount()),typeof u.componentDidMount=="function"&&(t.flags|=4194308)):(typeof u.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=a,t.memoizedState=R),u.props=a,u.state=R,u.context=p,a=E):(typeof u.componentDidMount=="function"&&(t.flags|=4194308),a=!1)}else{u=t.stateNode,Hu(e,t),p=t.memoizedProps,I=Ea(n,p),u.props=I,W=t.pendingProps,O=u.context,R=n.contextType,E=tl,typeof R=="object"&&R!==null&&(E=Tt(R)),g=n.getDerivedStateFromProps,(R=typeof g=="function"||typeof u.getSnapshotBeforeUpdate=="function")||typeof u.UNSAFE_componentWillReceiveProps!="function"&&typeof u.componentWillReceiveProps!="function"||(p!==W||O!==E)&&lh(t,u,a,E),Rn=!1,O=t.memoizedState,u.state=O,bo(t,a,u,i),vo();var z=t.memoizedState;p!==W||O!==z||Rn||e!==null&&e.dependencies!==null&&Si(e.dependencies)?(typeof g=="function"&&(hc(t,n,g,a),z=t.memoizedState),(I=Rn||ah(t,n,I,a,O,z,E)||e!==null&&e.dependencies!==null&&Si(e.dependencies))?(R||typeof u.UNSAFE_componentWillUpdate!="function"&&typeof u.componentWillUpdate!="function"||(typeof u.componentWillUpdate=="function"&&u.componentWillUpdate(a,z,E),typeof u.UNSAFE_componentWillUpdate=="function"&&u.UNSAFE_componentWillUpdate(a,z,E)),typeof u.componentDidUpdate=="function"&&(t.flags|=4),typeof u.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof u.componentDidUpdate!="function"||p===e.memoizedProps&&O===e.memoizedState||(t.flags|=4),typeof u.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&O===e.memoizedState||(t.flags|=1024),t.memoizedProps=a,t.memoizedState=z),u.props=a,u.state=z,u.context=E,a=I):(typeof u.componentDidUpdate!="function"||p===e.memoizedProps&&O===e.memoizedState||(t.flags|=4),typeof u.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&O===e.memoizedState||(t.flags|=1024),a=!1)}return u=a,Wi(e,t),a=(t.flags&128)!==0,u||a?(u=t.stateNode,n=a&&typeof n.getDerivedStateFromError!="function"?null:u.render(),t.flags|=1,e!==null&&a?(t.child=wa(t,e.child,null,i),t.child=wa(t,null,n,i)):zt(e,t,n,i),t.memoizedState=u.state,e=t.child):e=on(e,t,i),e}function kh(e,t,n,a){return ma(),t.flags|=256,zt(e,t,n,a),t.child}var yc={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function kc(e){return{baseLanes:e,cachePool:up()}}function wc(e,t,n){return e=e!==null?e.childLanes&~n:0,t&&(e|=fr),e}function wh(e,t,n){var a=t.pendingProps,i=!1,u=(t.flags&128)!==0,p;if((p=u)||(p=e!==null&&e.memoizedState===null?!1:(gt.current&2)!==0),p&&(i=!0,t.flags&=-129),p=(t.flags&32)!==0,t.flags&=-33,e===null){if(Pe){if(i?Tn(t):zn(),(e=at)?(e=Nm(e,Er),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:An!==null?{id:Ir,overflow:Mr}:null,retryLane:536870912,hydrationErrors:null},n=ep(e),n.return=t,t.child=n,jt=t,at=null)):e=null,e===null)throw _n(t);return td(e)?t.lanes=32:t.lanes=536870912,null}var g=a.children;return a=a.fallback,i?(zn(),i=t.mode,g=Hi({mode:"hidden",children:g},i),a=ha(a,i,n,null),g.return=t,a.return=t,g.sibling=a,t.child=g,a=t.child,a.memoizedState=kc(n),a.childLanes=wc(e,p,n),t.memoizedState=yc,Eo(null,a)):(Tn(t),xc(t,g))}var E=e.memoizedState;if(E!==null&&(g=E.dehydrated,g!==null)){if(u)t.flags&256?(Tn(t),t.flags&=-257,t=Ec(e,t,n)):t.memoizedState!==null?(zn(),t.child=e.child,t.flags|=128,t=null):(zn(),g=a.fallback,i=t.mode,a=Hi({mode:"visible",children:a.children},i),g=ha(g,i,n,null),g.flags|=2,a.return=t,g.return=t,a.sibling=g,t.child=a,wa(t,e.child,null,n),a=t.child,a.memoizedState=kc(n),a.childLanes=wc(e,p,n),t.memoizedState=yc,t=Eo(null,a));else if(Tn(t),td(g)){if(p=g.nextSibling&&g.nextSibling.dataset,p)var R=p.dgst;p=R,a=Error(c(419)),a.stack="",a.digest=p,co({value:a,source:null,stack:null}),t=Ec(e,t,n)}else if(Et||ll(e,t,n,!1),p=(n&e.childLanes)!==0,Et||p){if(p=et,p!==null&&(a=sa(p,n),a!==0&&a!==E.retryLane))throw E.retryLane=a,pa(e,a),Xt(p,e,a),vc;ed(g)||es(),t=Ec(e,t,n)}else ed(g)?(t.flags|=192,t.child=e.child,t=null):(e=E.treeContext,at=Cr(g.nextSibling),jt=t,Pe=!0,Bn=null,Er=!1,e!==null&&np(t,e),t=xc(t,a.children),t.flags|=4096);return t}return i?(zn(),g=a.fallback,i=t.mode,E=e.child,R=E.sibling,a=en(E,{mode:"hidden",children:a.children}),a.subtreeFlags=E.subtreeFlags&65011712,R!==null?g=en(R,g):(g=ha(g,i,n,null),g.flags|=2),g.return=t,a.return=t,a.sibling=g,t.child=a,Eo(null,a),a=t.child,g=e.child.memoizedState,g===null?g=kc(n):(i=g.cachePool,i!==null?(E=wt._currentValue,i=i.parent!==E?{parent:E,pool:E}:i):i=up(),g={baseLanes:g.baseLanes|n,cachePool:i}),a.memoizedState=g,a.childLanes=wc(e,p,n),t.memoizedState=yc,Eo(e.child,a)):(Tn(t),n=e.child,e=n.sibling,n=en(n,{mode:"visible",children:a.children}),n.return=t,n.sibling=null,e!==null&&(p=t.deletions,p===null?(t.deletions=[e],t.flags|=16):p.push(e)),t.child=n,t.memoizedState=null,n)}function xc(e,t){return t=Hi({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function Hi(e,t){return e=sr(22,e,null,t),e.lanes=0,e}function Ec(e,t,n){return wa(t,e.child,null,n),e=xc(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function xh(e,t,n){e.lanes|=t;var a=e.alternate;a!==null&&(a.lanes|=t),Lu(e.return,t,n)}function Cc(e,t,n,a,i,u){var p=e.memoizedState;p===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:a,tail:n,tailMode:i,treeForkCount:u}:(p.isBackwards=t,p.rendering=null,p.renderingStartTime=0,p.last=a,p.tail=n,p.tailMode=i,p.treeForkCount=u)}function Eh(e,t,n){var a=t.pendingProps,i=a.revealOrder,u=a.tail;a=a.children;var p=gt.current,g=(p&2)!==0;if(g?(p=p&1|2,t.flags|=128):p&=1,q(gt,p),zt(e,t,a,n),a=Pe?uo:0,!g&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&xh(e,n,t);else if(e.tag===19)xh(e,n,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(i){case"forwards":for(n=t.child,i=null;n!==null;)e=n.alternate,e!==null&&Oi(e)===null&&(i=n),n=n.sibling;n=i,n===null?(i=t.child,t.child=null):(i=n.sibling,n.sibling=null),Cc(t,!1,i,n,u,a);break;case"backwards":case"unstable_legacy-backwards":for(n=null,i=t.child,t.child=null;i!==null;){if(e=i.alternate,e!==null&&Oi(e)===null){t.child=i;break}e=i.sibling,i.sibling=n,n=i,i=e}Cc(t,!0,n,null,u,a);break;case"together":Cc(t,!1,null,null,void 0,a);break;default:t.memoizedState=null}return t.child}function on(e,t,n){if(e!==null&&(t.dependencies=e.dependencies),In|=t.lanes,(n&t.childLanes)===0)if(e!==null){if(ll(e,t,n,!1),(n&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(c(153));if(t.child!==null){for(e=t.child,n=en(e,e.pendingProps),t.child=n,n.return=t;e.sibling!==null;)e=e.sibling,n=n.sibling=en(e,e.pendingProps),n.return=t;n.sibling=null}return t.child}function Sc(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&Si(e)))}function py(e,t,n){switch(t.tag){case 3:ze(t,t.stateNode.containerInfo),Nn(t,wt,e.memoizedState.cache),ma();break;case 27:case 5:tt(t);break;case 4:ze(t,t.stateNode.containerInfo);break;case 10:Nn(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,Ju(t),null;break;case 13:var a=t.memoizedState;if(a!==null)return a.dehydrated!==null?(Tn(t),t.flags|=128,null):(n&t.child.childLanes)!==0?wh(e,t,n):(Tn(t),e=on(e,t,n),e!==null?e.sibling:null);Tn(t);break;case 19:var i=(e.flags&128)!==0;if(a=(n&t.childLanes)!==0,a||(ll(e,t,n,!1),a=(n&t.childLanes)!==0),i){if(a)return Eh(e,t,n);t.flags|=128}if(i=t.memoizedState,i!==null&&(i.rendering=null,i.tail=null,i.lastEffect=null),q(gt,gt.current),a)break;return null;case 22:return t.lanes=0,mh(e,t,n,t.pendingProps);case 24:Nn(t,wt,e.memoizedState.cache)}return on(e,t,n)}function Ch(e,t,n){if(e!==null)if(e.memoizedProps!==t.pendingProps)Et=!0;else{if(!Sc(e,n)&&(t.flags&128)===0)return Et=!1,py(e,t,n);Et=(e.flags&131072)!==0}else Et=!1,Pe&&(t.flags&1048576)!==0&&rp(t,uo,t.index);switch(t.lanes=0,t.tag){case 16:e:{var a=t.pendingProps;if(e=ya(t.elementType),t.type=e,typeof e=="function")_u(e)?(a=Ea(e,a),t.tag=1,t=yh(null,t,e,a,n)):(t.tag=0,t=bc(null,t,e,a,n));else{if(e!=null){var i=e.$$typeof;if(i===ae){t.tag=11,t=fh(null,t,e,a,n);break e}else if(i===H){t.tag=14,t=ph(null,t,e,a,n);break e}}throw t=fe(e)||e,Error(c(306,t,""))}}return t;case 0:return bc(e,t,t.type,t.pendingProps,n);case 1:return a=t.type,i=Ea(a,t.pendingProps),yh(e,t,a,i,n);case 3:e:{if(ze(t,t.stateNode.containerInfo),e===null)throw Error(c(387));a=t.pendingProps;var u=t.memoizedState;i=u.element,Hu(e,t),bo(t,a,null,n);var p=t.memoizedState;if(a=p.cache,Nn(t,wt,a),a!==u.cache&&Iu(t,[wt],n,!0),vo(),a=p.element,u.isDehydrated)if(u={element:a,isDehydrated:!1,cache:p.cache},t.updateQueue.baseState=u,t.memoizedState=u,t.flags&256){t=kh(e,t,a,n);break e}else if(a!==i){i=kr(Error(c(424)),t),co(i),t=kh(e,t,a,n);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(at=Cr(e.firstChild),jt=t,Pe=!0,Bn=null,Er=!0,n=mp(t,null,a,n),t.child=n;n;)n.flags=n.flags&-3|4096,n=n.sibling}else{if(ma(),a===i){t=on(e,t,n);break e}zt(e,t,a,n)}t=t.child}return t;case 26:return Wi(e,t),e===null?(n=Pm(t.type,null,t.pendingProps,null))?t.memoizedState=n:Pe||(n=t.type,e=t.pendingProps,a=us(Z.current).createElement(n),a[kt]=t,a[Mt]=e,Pt(a,n,e),Ue(a),t.stateNode=a):t.memoizedState=Pm(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return tt(t),e===null&&Pe&&(a=t.stateNode=jm(t.type,t.pendingProps,Z.current),jt=t,Er=!0,i=at,Wn(t.type)?(rd=i,at=Cr(a.firstChild)):at=i),zt(e,t,t.pendingProps.children,n),Wi(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&Pe&&((i=a=at)&&(a=Uy(a,t.type,t.pendingProps,Er),a!==null?(t.stateNode=a,jt=t,at=Cr(a.firstChild),Er=!1,i=!0):i=!1),i||_n(t)),tt(t),i=t.type,u=t.pendingProps,p=e!==null?e.memoizedProps:null,a=u.children,Yc(i,u)?a=null:p!==null&&Yc(i,p)&&(t.flags|=32),t.memoizedState!==null&&(i=Zu(e,t,ay,null,null,n),Lo._currentValue=i),Wi(e,t),zt(e,t,a,n),t.child;case 6:return e===null&&Pe&&((e=n=at)&&(n=$y(n,t.pendingProps,Er),n!==null?(t.stateNode=n,jt=t,at=null,e=!0):e=!1),e||_n(t)),null;case 13:return wh(e,t,n);case 4:return ze(t,t.stateNode.containerInfo),a=t.pendingProps,e===null?t.child=wa(t,null,a,n):zt(e,t,a,n),t.child;case 11:return fh(e,t,t.type,t.pendingProps,n);case 7:return zt(e,t,t.pendingProps,n),t.child;case 8:return zt(e,t,t.pendingProps.children,n),t.child;case 12:return zt(e,t,t.pendingProps.children,n),t.child;case 10:return a=t.pendingProps,Nn(t,t.type,a.value),zt(e,t,a.children,n),t.child;case 9:return i=t.type._context,a=t.pendingProps.children,va(t),i=Tt(i),a=a(i),t.flags|=1,zt(e,t,a,n),t.child;case 14:return ph(e,t,t.type,t.pendingProps,n);case 15:return hh(e,t,t.type,t.pendingProps,n);case 19:return Eh(e,t,n);case 31:return fy(e,t,n);case 22:return mh(e,t,n,t.pendingProps);case 24:return va(t),a=Tt(wt),e===null?(i=$u(),i===null&&(i=et,u=Mu(),i.pooledCache=u,u.refCount++,u!==null&&(i.pooledCacheLanes|=n),i=u),t.memoizedState={parent:a,cache:i},Wu(t),Nn(t,wt,i)):((e.lanes&n)!==0&&(Hu(e,t),bo(t,null,null,n),vo()),i=e.memoizedState,u=t.memoizedState,i.parent!==a?(i={parent:a,cache:a},t.memoizedState=i,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=i),Nn(t,wt,a)):(a=u.cache,Nn(t,wt,a),a!==i.cache&&Iu(t,[wt],n,!0))),zt(e,t,t.pendingProps.children,n),t.child;case 29:throw t.pendingProps}throw Error(c(156,t.tag))}function sn(e){e.flags|=4}function Fc(e,t,n,a,i){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(i&335544128)===i)if(e.stateNode.complete)e.flags|=8192;else if(Yh())e.flags|=8192;else throw ka=Bi,qu}else e.flags&=-16777217}function Sh(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!$m(t))if(Yh())e.flags|=8192;else throw ka=Bi,qu}function Vi(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?Yl():536870912,e.lanes|=t,vl|=t)}function Co(e,t){if(!Pe)switch(e.tailMode){case"hidden":t=e.tail;for(var n=null;t!==null;)t.alternate!==null&&(n=t),t=t.sibling;n===null?e.tail=null:n.sibling=null;break;case"collapsed":n=e.tail;for(var a=null;n!==null;)n.alternate!==null&&(a=n),n=n.sibling;a===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:a.sibling=null}}function lt(e){var t=e.alternate!==null&&e.alternate.child===e.child,n=0,a=0;if(t)for(var i=e.child;i!==null;)n|=i.lanes|i.childLanes,a|=i.subtreeFlags&65011712,a|=i.flags&65011712,i.return=e,i=i.sibling;else for(i=e.child;i!==null;)n|=i.lanes|i.childLanes,a|=i.subtreeFlags,a|=i.flags,i.return=e,i=i.sibling;return e.subtreeFlags|=a,e.childLanes=n,t}function hy(e,t,n){var a=t.pendingProps;switch(ju(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return lt(t),null;case 1:return lt(t),null;case 3:return n=t.stateNode,a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),nn(wt),Ie(),n.pendingContext&&(n.context=n.pendingContext,n.pendingContext=null),(e===null||e.child===null)&&(al(t)?sn(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,zu())),lt(t),null;case 26:var i=t.type,u=t.memoizedState;return e===null?(sn(t),u!==null?(lt(t),Sh(t,u)):(lt(t),Fc(t,i,null,a,n))):u?u!==e.memoizedState?(sn(t),lt(t),Sh(t,u)):(lt(t),t.flags&=-16777217):(e=e.memoizedProps,e!==a&&sn(t),lt(t),Fc(t,i,e,a,n)),null;case 27:if(rt(t),n=Z.current,i=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&sn(t);else{if(!a){if(t.stateNode===null)throw Error(c(166));return lt(t),null}e=ee.current,al(t)?ap(t):(e=jm(i,a,n),t.stateNode=e,sn(t))}return lt(t),null;case 5:if(rt(t),i=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&sn(t);else{if(!a){if(t.stateNode===null)throw Error(c(166));return lt(t),null}if(u=ee.current,al(t))ap(t);else{var p=us(Z.current);switch(u){case 1:u=p.createElementNS("http://www.w3.org/2000/svg",i);break;case 2:u=p.createElementNS("http://www.w3.org/1998/Math/MathML",i);break;default:switch(i){case"svg":u=p.createElementNS("http://www.w3.org/2000/svg",i);break;case"math":u=p.createElementNS("http://www.w3.org/1998/Math/MathML",i);break;case"script":u=p.createElement("div"),u.innerHTML="<script><\/script>",u=u.removeChild(u.firstChild);break;case"select":u=typeof a.is=="string"?p.createElement("select",{is:a.is}):p.createElement("select"),a.multiple?u.multiple=!0:a.size&&(u.size=a.size);break;default:u=typeof a.is=="string"?p.createElement(i,{is:a.is}):p.createElement(i)}}u[kt]=t,u[Mt]=a;e:for(p=t.child;p!==null;){if(p.tag===5||p.tag===6)u.appendChild(p.stateNode);else if(p.tag!==4&&p.tag!==27&&p.child!==null){p.child.return=p,p=p.child;continue}if(p===t)break e;for(;p.sibling===null;){if(p.return===null||p.return===t)break e;p=p.return}p.sibling.return=p.return,p=p.sibling}t.stateNode=u;e:switch(Pt(u,i,a),i){case"button":case"input":case"select":case"textarea":a=!!a.autoFocus;break e;case"img":a=!0;break e;default:a=!1}a&&sn(t)}}return lt(t),Fc(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,n),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==a&&sn(t);else{if(typeof a!="string"&&t.stateNode===null)throw Error(c(166));if(e=Z.current,al(t)){if(e=t.stateNode,n=t.memoizedProps,a=null,i=jt,i!==null)switch(i.tag){case 27:case 5:a=i.memoizedProps}e[kt]=t,e=!!(e.nodeValue===n||a!==null&&a.suppressHydrationWarning===!0||Em(e.nodeValue,n)),e||_n(t,!0)}else e=us(e).createTextNode(a),e[kt]=t,t.stateNode=e}return lt(t),null;case 31:if(n=t.memoizedState,e===null||e.memoizedState!==null){if(a=al(t),n!==null){if(e===null){if(!a)throw Error(c(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(c(557));e[kt]=t}else ma(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;lt(t),e=!1}else n=zu(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=n),e=!0;if(!e)return t.flags&256?(cr(t),t):(cr(t),null);if((t.flags&128)!==0)throw Error(c(558))}return lt(t),null;case 13:if(a=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(i=al(t),a!==null&&a.dehydrated!==null){if(e===null){if(!i)throw Error(c(318));if(i=t.memoizedState,i=i!==null?i.dehydrated:null,!i)throw Error(c(317));i[kt]=t}else ma(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;lt(t),i=!1}else i=zu(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=i),i=!0;if(!i)return t.flags&256?(cr(t),t):(cr(t),null)}return cr(t),(t.flags&128)!==0?(t.lanes=n,t):(n=a!==null,e=e!==null&&e.memoizedState!==null,n&&(a=t.child,i=null,a.alternate!==null&&a.alternate.memoizedState!==null&&a.alternate.memoizedState.cachePool!==null&&(i=a.alternate.memoizedState.cachePool.pool),u=null,a.memoizedState!==null&&a.memoizedState.cachePool!==null&&(u=a.memoizedState.cachePool.pool),u!==i&&(a.flags|=2048)),n!==e&&n&&(t.child.flags|=8192),Vi(t,t.updateQueue),lt(t),null);case 4:return Ie(),e===null&&Vc(t.stateNode.containerInfo),lt(t),null;case 10:return nn(t.type),lt(t),null;case 19:if(j(gt),a=t.memoizedState,a===null)return lt(t),null;if(i=(t.flags&128)!==0,u=a.rendering,u===null)if(i)Co(a,!1);else{if(mt!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(u=Oi(e),u!==null){for(t.flags|=128,Co(a,!1),e=u.updateQueue,t.updateQueue=e,Vi(t,e),t.subtreeFlags=0,e=n,n=t.child;n!==null;)Xf(n,e),n=n.sibling;return q(gt,gt.current&1|2),Pe&&tn(t,a.treeForkCount),t.child}e=e.sibling}a.tail!==null&&Rt()>Yi&&(t.flags|=128,i=!0,Co(a,!1),t.lanes=4194304)}else{if(!i)if(e=Oi(u),e!==null){if(t.flags|=128,i=!0,e=e.updateQueue,t.updateQueue=e,Vi(t,e),Co(a,!0),a.tail===null&&a.tailMode==="hidden"&&!u.alternate&&!Pe)return lt(t),null}else 2*Rt()-a.renderingStartTime>Yi&&n!==536870912&&(t.flags|=128,i=!0,Co(a,!1),t.lanes=4194304);a.isBackwards?(u.sibling=t.child,t.child=u):(e=a.last,e!==null?e.sibling=u:t.child=u,a.last=u)}return a.tail!==null?(e=a.tail,a.rendering=e,a.tail=e.sibling,a.renderingStartTime=Rt(),e.sibling=null,n=gt.current,q(gt,i?n&1|2:n&1),Pe&&tn(t,a.treeForkCount),e):(lt(t),null);case 22:case 23:return cr(t),Gu(),a=t.memoizedState!==null,e!==null?e.memoizedState!==null!==a&&(t.flags|=8192):a&&(t.flags|=8192),a?(n&536870912)!==0&&(t.flags&128)===0&&(lt(t),t.subtreeFlags&6&&(t.flags|=8192)):lt(t),n=t.updateQueue,n!==null&&Vi(t,n.retryQueue),n=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),a=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(a=t.memoizedState.cachePool.pool),a!==n&&(t.flags|=2048),e!==null&&j(ba),null;case 24:return n=null,e!==null&&(n=e.memoizedState.cache),t.memoizedState.cache!==n&&(t.flags|=2048),nn(wt),lt(t),null;case 25:return null;case 30:return null}throw Error(c(156,t.tag))}function my(e,t){switch(ju(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return nn(wt),Ie(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return rt(t),null;case 31:if(t.memoizedState!==null){if(cr(t),t.alternate===null)throw Error(c(340));ma()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(cr(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(c(340));ma()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return j(gt),null;case 4:return Ie(),null;case 10:return nn(t.type),null;case 22:case 23:return cr(t),Gu(),e!==null&&j(ba),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return nn(wt),null;case 25:return null;default:return null}}function Fh(e,t){switch(ju(t),t.tag){case 3:nn(wt),Ie();break;case 26:case 27:case 5:rt(t);break;case 4:Ie();break;case 31:t.memoizedState!==null&&cr(t);break;case 13:cr(t);break;case 19:j(gt);break;case 10:nn(t.type);break;case 22:case 23:cr(t),Gu(),e!==null&&j(ba);break;case 24:nn(wt)}}function So(e,t){try{var n=t.updateQueue,a=n!==null?n.lastEffect:null;if(a!==null){var i=a.next;n=i;do{if((n.tag&e)===e){a=void 0;var u=n.create,p=n.inst;a=u(),p.destroy=a}n=n.next}while(n!==i)}}catch(g){Je(t,t.return,g)}}function Pn(e,t,n){try{var a=t.updateQueue,i=a!==null?a.lastEffect:null;if(i!==null){var u=i.next;a=u;do{if((a.tag&e)===e){var p=a.inst,g=p.destroy;if(g!==void 0){p.destroy=void 0,i=t;var E=n,R=g;try{R()}catch(I){Je(i,E,I)}}}a=a.next}while(a!==u)}}catch(I){Je(t,t.return,I)}}function Dh(e){var t=e.updateQueue;if(t!==null){var n=e.stateNode;try{vp(t,n)}catch(a){Je(e,e.return,a)}}}function Ah(e,t,n){n.props=Ea(e.type,e.memoizedProps),n.state=e.memoizedState;try{n.componentWillUnmount()}catch(a){Je(e,t,a)}}function Fo(e,t){try{var n=e.ref;if(n!==null){switch(e.tag){case 26:case 27:case 5:var a=e.stateNode;break;case 30:a=e.stateNode;break;default:a=e.stateNode}typeof n=="function"?e.refCleanup=n(a):n.current=a}}catch(i){Je(e,t,i)}}function Ur(e,t){var n=e.ref,a=e.refCleanup;if(n!==null)if(typeof a=="function")try{a()}catch(i){Je(e,t,i)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof n=="function")try{n(null)}catch(i){Je(e,t,i)}else n.current=null}function Bh(e){var t=e.type,n=e.memoizedProps,a=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":n.autoFocus&&a.focus();break e;case"img":n.src?a.src=n.src:n.srcSet&&(a.srcset=n.srcSet)}}catch(i){Je(e,e.return,i)}}function Dc(e,t,n){try{var a=e.stateNode;Ty(a,e.type,n,t),a[Mt]=t}catch(i){Je(e,e.return,i)}}function _h(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&Wn(e.type)||e.tag===4}function Ac(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||_h(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&Wn(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function Bc(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?(n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n).insertBefore(e,t):(t=n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n,t.appendChild(e),n=n._reactRootContainer,n!=null||t.onclick!==null||(t.onclick=Zr));else if(a!==4&&(a===27&&Wn(e.type)&&(n=e.stateNode,t=null),e=e.child,e!==null))for(Bc(e,t,n),e=e.sibling;e!==null;)Bc(e,t,n),e=e.sibling}function Qi(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?n.insertBefore(e,t):n.appendChild(e);else if(a!==4&&(a===27&&Wn(e.type)&&(n=e.stateNode),e=e.child,e!==null))for(Qi(e,t,n),e=e.sibling;e!==null;)Qi(e,t,n),e=e.sibling}function Nh(e){var t=e.stateNode,n=e.memoizedProps;try{for(var a=e.type,i=t.attributes;i.length;)t.removeAttributeNode(i[0]);Pt(t,a,n),t[kt]=e,t[Mt]=n}catch(u){Je(e,e.return,u)}}var un=!1,Ct=!1,_c=!1,Rh=typeof WeakSet=="function"?WeakSet:Set,Nt=null;function gy(e,t){if(e=e.containerInfo,Gc=gs,e=Wf(e),Eu(e)){if("selectionStart"in e)var n={start:e.selectionStart,end:e.selectionEnd};else e:{n=(n=e.ownerDocument)&&n.defaultView||window;var a=n.getSelection&&n.getSelection();if(a&&a.rangeCount!==0){n=a.anchorNode;var i=a.anchorOffset,u=a.focusNode;a=a.focusOffset;try{n.nodeType,u.nodeType}catch{n=null;break e}var p=0,g=-1,E=-1,R=0,I=0,W=e,O=null;t:for(;;){for(var z;W!==n||i!==0&&W.nodeType!==3||(g=p+i),W!==u||a!==0&&W.nodeType!==3||(E=p+a),W.nodeType===3&&(p+=W.nodeValue.length),(z=W.firstChild)!==null;)O=W,W=z;for(;;){if(W===e)break t;if(O===n&&++R===i&&(g=p),O===u&&++I===a&&(E=p),(z=W.nextSibling)!==null)break;W=O,O=W.parentNode}W=z}n=g===-1||E===-1?null:{start:g,end:E}}else n=null}n=n||{start:0,end:0}}else n=null;for(Jc={focusedElem:e,selectionRange:n},gs=!1,Nt=t;Nt!==null;)if(t=Nt,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,Nt=e;else for(;Nt!==null;){switch(t=Nt,u=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(n=0;n<e.length;n++)i=e[n],i.ref.impl=i.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&u!==null){e=void 0,n=t,i=u.memoizedProps,u=u.memoizedState,a=n.stateNode;try{var le=Ea(n.type,i);e=a.getSnapshotBeforeUpdate(le,u),a.__reactInternalSnapshotBeforeUpdate=e}catch(be){Je(n,n.return,be)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,n=e.nodeType,n===9)Xc(e);else if(n===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":Xc(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(c(163))}if(e=t.sibling,e!==null){e.return=t.return,Nt=e;break}Nt=t.return}}function Oh(e,t,n){var a=n.flags;switch(n.tag){case 0:case 11:case 15:dn(e,n),a&4&&So(5,n);break;case 1:if(dn(e,n),a&4)if(e=n.stateNode,t===null)try{e.componentDidMount()}catch(p){Je(n,n.return,p)}else{var i=Ea(n.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(i,t,e.__reactInternalSnapshotBeforeUpdate)}catch(p){Je(n,n.return,p)}}a&64&&Dh(n),a&512&&Fo(n,n.return);break;case 3:if(dn(e,n),a&64&&(e=n.updateQueue,e!==null)){if(t=null,n.child!==null)switch(n.child.tag){case 27:case 5:t=n.child.stateNode;break;case 1:t=n.child.stateNode}try{vp(e,t)}catch(p){Je(n,n.return,p)}}break;case 27:t===null&&a&4&&Nh(n);case 26:case 5:dn(e,n),t===null&&a&4&&Bh(n),a&512&&Fo(n,n.return);break;case 12:dn(e,n);break;case 31:dn(e,n),a&4&&zh(e,n);break;case 13:dn(e,n),a&4&&Ph(e,n),a&64&&(e=n.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(n=Sy.bind(null,n),qy(e,n))));break;case 22:if(a=n.memoizedState!==null||un,!a){t=t!==null&&t.memoizedState!==null||Ct,i=un;var u=Ct;un=a,(Ct=t)&&!u?fn(e,n,(n.subtreeFlags&8772)!==0):dn(e,n),un=i,Ct=u}break;case 30:break;default:dn(e,n)}}function jh(e){var t=e.alternate;t!==null&&(e.alternate=null,jh(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&re(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var ut=null,Gt=!1;function cn(e,t,n){for(n=n.child;n!==null;)Th(e,t,n),n=n.sibling}function Th(e,t,n){if(Bt&&typeof Bt.onCommitFiberUnmount=="function")try{Bt.onCommitFiberUnmount(pt,n)}catch{}switch(n.tag){case 26:Ct||Ur(n,t),cn(e,t,n),n.memoizedState?n.memoizedState.count--:n.stateNode&&(n=n.stateNode,n.parentNode.removeChild(n));break;case 27:Ct||Ur(n,t);var a=ut,i=Gt;Wn(n.type)&&(ut=n.stateNode,Gt=!1),cn(e,t,n),To(n.stateNode),ut=a,Gt=i;break;case 5:Ct||Ur(n,t);case 6:if(a=ut,i=Gt,ut=null,cn(e,t,n),ut=a,Gt=i,ut!==null)if(Gt)try{(ut.nodeType===9?ut.body:ut.nodeName==="HTML"?ut.ownerDocument.body:ut).removeChild(n.stateNode)}catch(u){Je(n,t,u)}else try{ut.removeChild(n.stateNode)}catch(u){Je(n,t,u)}break;case 18:ut!==null&&(Gt?(e=ut,Bm(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,n.stateNode),Sl(e)):Bm(ut,n.stateNode));break;case 4:a=ut,i=Gt,ut=n.stateNode.containerInfo,Gt=!0,cn(e,t,n),ut=a,Gt=i;break;case 0:case 11:case 14:case 15:Pn(2,n,t),Ct||Pn(4,n,t),cn(e,t,n);break;case 1:Ct||(Ur(n,t),a=n.stateNode,typeof a.componentWillUnmount=="function"&&Ah(n,t,a)),cn(e,t,n);break;case 21:cn(e,t,n);break;case 22:Ct=(a=Ct)||n.memoizedState!==null,cn(e,t,n),Ct=a;break;default:cn(e,t,n)}}function zh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{Sl(e)}catch(n){Je(t,t.return,n)}}}function Ph(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{Sl(e)}catch(n){Je(t,t.return,n)}}function vy(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Rh),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Rh),t;default:throw Error(c(435,e.tag))}}function Ki(e,t){var n=vy(e);t.forEach(function(a){if(!n.has(a)){n.add(a);var i=Fy.bind(null,e,a);a.then(i,i)}})}function Jt(e,t){var n=t.deletions;if(n!==null)for(var a=0;a<n.length;a++){var i=n[a],u=e,p=t,g=p;e:for(;g!==null;){switch(g.tag){case 27:if(Wn(g.type)){ut=g.stateNode,Gt=!1;break e}break;case 5:ut=g.stateNode,Gt=!1;break e;case 3:case 4:ut=g.stateNode.containerInfo,Gt=!0;break e}g=g.return}if(ut===null)throw Error(c(160));Th(u,p,i),ut=null,Gt=!1,u=i.alternate,u!==null&&(u.return=null),i.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)Lh(t,e),t=t.sibling}var jr=null;function Lh(e,t){var n=e.alternate,a=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:Jt(t,e),Yt(e),a&4&&(Pn(3,e,e.return),So(3,e),Pn(5,e,e.return));break;case 1:Jt(t,e),Yt(e),a&512&&(Ct||n===null||Ur(n,n.return)),a&64&&un&&(e=e.updateQueue,e!==null&&(a=e.callbacks,a!==null&&(n=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=n===null?a:n.concat(a))));break;case 26:var i=jr;if(Jt(t,e),Yt(e),a&512&&(Ct||n===null||Ur(n,n.return)),a&4){var u=n!==null?n.memoizedState:null;if(a=e.memoizedState,n===null)if(a===null)if(e.stateNode===null){e:{a=e.type,n=e.memoizedProps,i=i.ownerDocument||i;t:switch(a){case"title":u=i.getElementsByTagName("title")[0],(!u||u[$]||u[kt]||u.namespaceURI==="http://www.w3.org/2000/svg"||u.hasAttribute("itemprop"))&&(u=i.createElement(a),i.head.insertBefore(u,i.querySelector("head > title"))),Pt(u,a,n),u[kt]=e,Ue(u),a=u;break e;case"link":var p=Mm("link","href",i).get(a+(n.href||""));if(p){for(var g=0;g<p.length;g++)if(u=p[g],u.getAttribute("href")===(n.href==null||n.href===""?null:n.href)&&u.getAttribute("rel")===(n.rel==null?null:n.rel)&&u.getAttribute("title")===(n.title==null?null:n.title)&&u.getAttribute("crossorigin")===(n.crossOrigin==null?null:n.crossOrigin)){p.splice(g,1);break t}}u=i.createElement(a),Pt(u,a,n),i.head.appendChild(u);break;case"meta":if(p=Mm("meta","content",i).get(a+(n.content||""))){for(g=0;g<p.length;g++)if(u=p[g],u.getAttribute("content")===(n.content==null?null:""+n.content)&&u.getAttribute("name")===(n.name==null?null:n.name)&&u.getAttribute("property")===(n.property==null?null:n.property)&&u.getAttribute("http-equiv")===(n.httpEquiv==null?null:n.httpEquiv)&&u.getAttribute("charset")===(n.charSet==null?null:n.charSet)){p.splice(g,1);break t}}u=i.createElement(a),Pt(u,a,n),i.head.appendChild(u);break;default:throw Error(c(468,a))}u[kt]=e,Ue(u),a=u}e.stateNode=a}else Um(i,e.type,e.stateNode);else e.stateNode=Im(i,a,e.memoizedProps);else u!==a?(u===null?n.stateNode!==null&&(n=n.stateNode,n.parentNode.removeChild(n)):u.count--,a===null?Um(i,e.type,e.stateNode):Im(i,a,e.memoizedProps)):a===null&&e.stateNode!==null&&Dc(e,e.memoizedProps,n.memoizedProps)}break;case 27:Jt(t,e),Yt(e),a&512&&(Ct||n===null||Ur(n,n.return)),n!==null&&a&4&&Dc(e,e.memoizedProps,n.memoizedProps);break;case 5:if(Jt(t,e),Yt(e),a&512&&(Ct||n===null||Ur(n,n.return)),e.flags&32){i=e.stateNode;try{Qa(i,"")}catch(le){Je(e,e.return,le)}}a&4&&e.stateNode!=null&&(i=e.memoizedProps,Dc(e,i,n!==null?n.memoizedProps:i)),a&1024&&(_c=!0);break;case 6:if(Jt(t,e),Yt(e),a&4){if(e.stateNode===null)throw Error(c(162));a=e.memoizedProps,n=e.stateNode;try{n.nodeValue=a}catch(le){Je(e,e.return,le)}}break;case 3:if(fs=null,i=jr,jr=cs(t.containerInfo),Jt(t,e),jr=i,Yt(e),a&4&&n!==null&&n.memoizedState.isDehydrated)try{Sl(t.containerInfo)}catch(le){Je(e,e.return,le)}_c&&(_c=!1,Ih(e));break;case 4:a=jr,jr=cs(e.stateNode.containerInfo),Jt(t,e),Yt(e),jr=a;break;case 12:Jt(t,e),Yt(e);break;case 31:Jt(t,e),Yt(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Ki(e,a)));break;case 13:Jt(t,e),Yt(e),e.child.flags&8192&&e.memoizedState!==null!=(n!==null&&n.memoizedState!==null)&&(Ji=Rt()),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Ki(e,a)));break;case 22:i=e.memoizedState!==null;var E=n!==null&&n.memoizedState!==null,R=un,I=Ct;if(un=R||i,Ct=I||E,Jt(t,e),Ct=I,un=R,Yt(e),a&8192)e:for(t=e.stateNode,t._visibility=i?t._visibility&-2:t._visibility|1,i&&(n===null||E||un||Ct||Ca(e)),n=null,t=e;;){if(t.tag===5||t.tag===26){if(n===null){E=n=t;try{if(u=E.stateNode,i)p=u.style,typeof p.setProperty=="function"?p.setProperty("display","none","important"):p.display="none";else{g=E.stateNode;var W=E.memoizedProps.style,O=W!=null&&W.hasOwnProperty("display")?W.display:null;g.style.display=O==null||typeof O=="boolean"?"":(""+O).trim()}}catch(le){Je(E,E.return,le)}}}else if(t.tag===6){if(n===null){E=t;try{E.stateNode.nodeValue=i?"":E.memoizedProps}catch(le){Je(E,E.return,le)}}}else if(t.tag===18){if(n===null){E=t;try{var z=E.stateNode;i?_m(z,!0):_m(E.stateNode,!1)}catch(le){Je(E,E.return,le)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;n===t&&(n=null),t=t.return}n===t&&(n=null),t.sibling.return=t.return,t=t.sibling}a&4&&(a=e.updateQueue,a!==null&&(n=a.retryQueue,n!==null&&(a.retryQueue=null,Ki(e,n))));break;case 19:Jt(t,e),Yt(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Ki(e,a)));break;case 30:break;case 21:break;default:Jt(t,e),Yt(e)}}function Yt(e){var t=e.flags;if(t&2){try{for(var n,a=e.return;a!==null;){if(_h(a)){n=a;break}a=a.return}if(n==null)throw Error(c(160));switch(n.tag){case 27:var i=n.stateNode,u=Ac(e);Qi(e,u,i);break;case 5:var p=n.stateNode;n.flags&32&&(Qa(p,""),n.flags&=-33);var g=Ac(e);Qi(e,g,p);break;case 3:case 4:var E=n.stateNode.containerInfo,R=Ac(e);Bc(e,R,E);break;default:throw Error(c(161))}}catch(I){Je(e,e.return,I)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Ih(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Ih(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function dn(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)Oh(e,t.alternate,t),t=t.sibling}function Ca(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:Pn(4,t,t.return),Ca(t);break;case 1:Ur(t,t.return);var n=t.stateNode;typeof n.componentWillUnmount=="function"&&Ah(t,t.return,n),Ca(t);break;case 27:To(t.stateNode);case 26:case 5:Ur(t,t.return),Ca(t);break;case 22:t.memoizedState===null&&Ca(t);break;case 30:Ca(t);break;default:Ca(t)}e=e.sibling}}function fn(e,t,n){for(n=n&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var a=t.alternate,i=e,u=t,p=u.flags;switch(u.tag){case 0:case 11:case 15:fn(i,u,n),So(4,u);break;case 1:if(fn(i,u,n),a=u,i=a.stateNode,typeof i.componentDidMount=="function")try{i.componentDidMount()}catch(R){Je(a,a.return,R)}if(a=u,i=a.updateQueue,i!==null){var g=a.stateNode;try{var E=i.shared.hiddenCallbacks;if(E!==null)for(i.shared.hiddenCallbacks=null,i=0;i<E.length;i++)gp(E[i],g)}catch(R){Je(a,a.return,R)}}n&&p&64&&Dh(u),Fo(u,u.return);break;case 27:Nh(u);case 26:case 5:fn(i,u,n),n&&a===null&&p&4&&Bh(u),Fo(u,u.return);break;case 12:fn(i,u,n);break;case 31:fn(i,u,n),n&&p&4&&zh(i,u);break;case 13:fn(i,u,n),n&&p&4&&Ph(i,u);break;case 22:u.memoizedState===null&&fn(i,u,n),Fo(u,u.return);break;case 30:break;default:fn(i,u,n)}t=t.sibling}}function Nc(e,t){var n=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==n&&(e!=null&&e.refCount++,n!=null&&fo(n))}function Rc(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&fo(e))}function Tr(e,t,n,a){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Mh(e,t,n,a),t=t.sibling}function Mh(e,t,n,a){var i=t.flags;switch(t.tag){case 0:case 11:case 15:Tr(e,t,n,a),i&2048&&So(9,t);break;case 1:Tr(e,t,n,a);break;case 3:Tr(e,t,n,a),i&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&fo(e)));break;case 12:if(i&2048){Tr(e,t,n,a),e=t.stateNode;try{var u=t.memoizedProps,p=u.id,g=u.onPostCommit;typeof g=="function"&&g(p,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(E){Je(t,t.return,E)}}else Tr(e,t,n,a);break;case 31:Tr(e,t,n,a);break;case 13:Tr(e,t,n,a);break;case 23:break;case 22:u=t.stateNode,p=t.alternate,t.memoizedState!==null?u._visibility&2?Tr(e,t,n,a):Do(e,t):u._visibility&2?Tr(e,t,n,a):(u._visibility|=2,hl(e,t,n,a,(t.subtreeFlags&10256)!==0||!1)),i&2048&&Nc(p,t);break;case 24:Tr(e,t,n,a),i&2048&&Rc(t.alternate,t);break;default:Tr(e,t,n,a)}}function hl(e,t,n,a,i){for(i=i&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var u=e,p=t,g=n,E=a,R=p.flags;switch(p.tag){case 0:case 11:case 15:hl(u,p,g,E,i),So(8,p);break;case 23:break;case 22:var I=p.stateNode;p.memoizedState!==null?I._visibility&2?hl(u,p,g,E,i):Do(u,p):(I._visibility|=2,hl(u,p,g,E,i)),i&&R&2048&&Nc(p.alternate,p);break;case 24:hl(u,p,g,E,i),i&&R&2048&&Rc(p.alternate,p);break;default:hl(u,p,g,E,i)}t=t.sibling}}function Do(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var n=e,a=t,i=a.flags;switch(a.tag){case 22:Do(n,a),i&2048&&Nc(a.alternate,a);break;case 24:Do(n,a),i&2048&&Rc(a.alternate,a);break;default:Do(n,a)}t=t.sibling}}var Ao=8192;function ml(e,t,n){if(e.subtreeFlags&Ao)for(e=e.child;e!==null;)Uh(e,t,n),e=e.sibling}function Uh(e,t,n){switch(e.tag){case 26:ml(e,t,n),e.flags&Ao&&e.memoizedState!==null&&tk(n,jr,e.memoizedState,e.memoizedProps);break;case 5:ml(e,t,n);break;case 3:case 4:var a=jr;jr=cs(e.stateNode.containerInfo),ml(e,t,n),jr=a;break;case 22:e.memoizedState===null&&(a=e.alternate,a!==null&&a.memoizedState!==null?(a=Ao,Ao=16777216,ml(e,t,n),Ao=a):ml(e,t,n));break;default:ml(e,t,n)}}function $h(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function Bo(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Nt=a,Wh(a,e)}$h(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)qh(e),e=e.sibling}function qh(e){switch(e.tag){case 0:case 11:case 15:Bo(e),e.flags&2048&&Pn(9,e,e.return);break;case 3:Bo(e);break;case 12:Bo(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,Gi(e)):Bo(e);break;default:Bo(e)}}function Gi(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Nt=a,Wh(a,e)}$h(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:Pn(8,t,t.return),Gi(t);break;case 22:n=t.stateNode,n._visibility&2&&(n._visibility&=-3,Gi(t));break;default:Gi(t)}e=e.sibling}}function Wh(e,t){for(;Nt!==null;){var n=Nt;switch(n.tag){case 0:case 11:case 15:Pn(8,n,t);break;case 23:case 22:if(n.memoizedState!==null&&n.memoizedState.cachePool!==null){var a=n.memoizedState.cachePool.pool;a!=null&&a.refCount++}break;case 24:fo(n.memoizedState.cache)}if(a=n.child,a!==null)a.return=n,Nt=a;else e:for(n=e;Nt!==null;){a=Nt;var i=a.sibling,u=a.return;if(jh(a),a===n){Nt=null;break e}if(i!==null){i.return=u,Nt=i;break e}Nt=u}}}var by={getCacheForType:function(e){var t=Tt(wt),n=t.data.get(e);return n===void 0&&(n=e(),t.data.set(e,n)),n},cacheSignal:function(){return Tt(wt).controller.signal}},yy=typeof WeakMap=="function"?WeakMap:Map,Ve=0,et=null,Re=null,je=0,Ge=0,dr=null,Ln=!1,gl=!1,Oc=!1,pn=0,mt=0,In=0,Sa=0,jc=0,fr=0,vl=0,_o=null,Zt=null,Tc=!1,Ji=0,Hh=0,Yi=1/0,Zi=null,Mn=null,Ft=0,Un=null,bl=null,hn=0,zc=0,Pc=null,Vh=null,No=0,Lc=null;function pr(){return(Ve&2)!==0&&je!==0?je&-je:M.T!==null?Wc():li()}function Qh(){if(fr===0)if((je&536870912)===0||Pe){var e=ia;ia<<=1,(ia&3932160)===0&&(ia=262144),fr=e}else fr=536870912;return e=ur.current,e!==null&&(e.flags|=32),fr}function Xt(e,t,n){(e===et&&(Ge===2||Ge===9)||e.cancelPendingCommit!==null)&&(yl(e,0),$n(e,je,fr,!1)),Kr(e,n),((Ve&2)===0||e!==et)&&(e===et&&((Ve&2)===0&&(Sa|=n),mt===4&&$n(e,je,fr,!1)),$r(e))}function Kh(e,t,n){if((Ve&6)!==0)throw Error(c(327));var a=!n&&(t&127)===0&&(t&e.expiredLanes)===0||Sn(e,t),i=a?xy(e,t):Mc(e,t,!0),u=a;do{if(i===0){gl&&!a&&$n(e,t,0,!1);break}else{if(n=e.current.alternate,u&&!ky(n)){i=Mc(e,t,!1),u=!1;continue}if(i===2){if(u=t,e.errorRecoveryDisabledLanes&u)var p=0;else p=e.pendingLanes&-536870913,p=p!==0?p:p&536870912?536870912:0;if(p!==0){t=p;e:{var g=e;i=_o;var E=g.current.memoizedState.isDehydrated;if(E&&(yl(g,p).flags|=256),p=Mc(g,p,!1),p!==2){if(Oc&&!E){g.errorRecoveryDisabledLanes|=u,Sa|=u,i=4;break e}u=Zt,Zt=i,u!==null&&(Zt===null?Zt=u:Zt.push.apply(Zt,u))}i=p}if(u=!1,i!==2)continue}}if(i===1){yl(e,0),$n(e,t,0,!0);break}e:{switch(a=e,u=i,u){case 0:case 1:throw Error(c(345));case 4:if((t&4194048)!==t)break;case 6:$n(a,t,fr,!Ln);break e;case 2:Zt=null;break;case 3:case 5:break;default:throw Error(c(329))}if((t&62914560)===t&&(i=Ji+300-Rt(),10<i)){if($n(a,t,fr,!Ln),$a(a,0,!0)!==0)break e;hn=t,a.timeoutHandle=Dm(Gh.bind(null,a,n,Zt,Zi,Tc,t,fr,Sa,vl,Ln,u,"Throttled",-0,0),i);break e}Gh(a,n,Zt,Zi,Tc,t,fr,Sa,vl,Ln,u,null,-0,0)}}break}while(!0);$r(e)}function Gh(e,t,n,a,i,u,p,g,E,R,I,W,O,z){if(e.timeoutHandle=-1,W=t.subtreeFlags,W&8192||(W&16785408)===16785408){W={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:Zr},Uh(t,u,W);var le=(u&62914560)===u?Ji-Rt():(u&4194048)===u?Hh-Rt():0;if(le=rk(W,le),le!==null){hn=u,e.cancelPendingCommit=le(nm.bind(null,e,t,u,n,a,i,p,g,E,I,W,null,O,z)),$n(e,u,p,!R);return}}nm(e,t,u,n,a,i,p,g,E)}function ky(e){for(var t=e;;){var n=t.tag;if((n===0||n===11||n===15)&&t.flags&16384&&(n=t.updateQueue,n!==null&&(n=n.stores,n!==null)))for(var a=0;a<n.length;a++){var i=n[a],u=i.getSnapshot;i=i.value;try{if(!ir(u(),i))return!1}catch{return!1}}if(n=t.child,t.subtreeFlags&16384&&n!==null)n.return=t,t=n;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function $n(e,t,n,a){t&=~jc,t&=~Sa,e.suspendedLanes|=t,e.pingedLanes&=~t,a&&(e.warmLanes|=t),a=e.expirationTimes;for(var i=t;0<i;){var u=31-_t(i),p=1<<u;a[u]=-1,i&=~p}n!==0&&Zl(e,n,t)}function Xi(){return(Ve&6)===0?(Ro(0),!1):!0}function Ic(){if(Re!==null){if(Ge===0)var e=Re.return;else e=Re,rn=ga=null,tc(e),ul=null,ho=0,e=Re;for(;e!==null;)Fh(e.alternate,e),e=e.return;Re=null}}function yl(e,t){var n=e.timeoutHandle;n!==-1&&(e.timeoutHandle=-1,Ly(n)),n=e.cancelPendingCommit,n!==null&&(e.cancelPendingCommit=null,n()),hn=0,Ic(),et=e,Re=n=en(e.current,null),je=t,Ge=0,dr=null,Ln=!1,gl=Sn(e,t),Oc=!1,vl=fr=jc=Sa=In=mt=0,Zt=_o=null,Tc=!1,(t&8)!==0&&(t|=t&32);var a=e.entangledLanes;if(a!==0)for(e=e.entanglements,a&=t;0<a;){var i=31-_t(a),u=1<<i;t|=e[i],a&=~u}return pn=t,ki(),n}function Jh(e,t){Se=null,M.H=xo,t===sl||t===Ai?(t=fp(),Ge=3):t===qu?(t=fp(),Ge=4):Ge=t===vc?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,dr=t,Re===null&&(mt=1,$i(e,kr(t,e.current)))}function Yh(){var e=ur.current;return e===null?!0:(je&4194048)===je?Or===null:(je&62914560)===je||(je&536870912)!==0?e===Or:!1}function Zh(){var e=M.H;return M.H=xo,e===null?xo:e}function Xh(){var e=M.A;return M.A=by,e}function es(){mt=4,Ln||(je&4194048)!==je&&ur.current!==null||(gl=!0),(In&134217727)===0&&(Sa&134217727)===0||et===null||$n(et,je,fr,!1)}function Mc(e,t,n){var a=Ve;Ve|=2;var i=Zh(),u=Xh();(et!==e||je!==t)&&(Zi=null,yl(e,t)),t=!1;var p=mt;e:do try{if(Ge!==0&&Re!==null){var g=Re,E=dr;switch(Ge){case 8:Ic(),p=6;break e;case 3:case 2:case 9:case 6:ur.current===null&&(t=!0);var R=Ge;if(Ge=0,dr=null,kl(e,g,E,R),n&&gl){p=0;break e}break;default:R=Ge,Ge=0,dr=null,kl(e,g,E,R)}}wy(),p=mt;break}catch(I){Jh(e,I)}while(!0);return t&&e.shellSuspendCounter++,rn=ga=null,Ve=a,M.H=i,M.A=u,Re===null&&(et=null,je=0,ki()),p}function wy(){for(;Re!==null;)em(Re)}function xy(e,t){var n=Ve;Ve|=2;var a=Zh(),i=Xh();et!==e||je!==t?(Zi=null,Yi=Rt()+500,yl(e,t)):gl=Sn(e,t);e:do try{if(Ge!==0&&Re!==null){t=Re;var u=dr;t:switch(Ge){case 1:Ge=0,dr=null,kl(e,t,u,1);break;case 2:case 9:if(cp(u)){Ge=0,dr=null,tm(t);break}t=function(){Ge!==2&&Ge!==9||et!==e||(Ge=7),$r(e)},u.then(t,t);break e;case 3:Ge=7;break e;case 4:Ge=5;break e;case 7:cp(u)?(Ge=0,dr=null,tm(t)):(Ge=0,dr=null,kl(e,t,u,7));break;case 5:var p=null;switch(Re.tag){case 26:p=Re.memoizedState;case 5:case 27:var g=Re;if(p?$m(p):g.stateNode.complete){Ge=0,dr=null;var E=g.sibling;if(E!==null)Re=E;else{var R=g.return;R!==null?(Re=R,ts(R)):Re=null}break t}}Ge=0,dr=null,kl(e,t,u,5);break;case 6:Ge=0,dr=null,kl(e,t,u,6);break;case 8:Ic(),mt=6;break e;default:throw Error(c(462))}}Ey();break}catch(I){Jh(e,I)}while(!0);return rn=ga=null,M.H=a,M.A=i,Ve=n,Re!==null?0:(et=null,je=0,ki(),mt)}function Ey(){for(;Re!==null&&!Kl();)em(Re)}function em(e){var t=Ch(e.alternate,e,pn);e.memoizedProps=e.pendingProps,t===null?ts(e):Re=t}function tm(e){var t=e,n=t.alternate;switch(t.tag){case 15:case 0:t=bh(n,t,t.pendingProps,t.type,void 0,je);break;case 11:t=bh(n,t,t.pendingProps,t.type.render,t.ref,je);break;case 5:tc(t);default:Fh(n,t),t=Re=Xf(t,pn),t=Ch(n,t,pn)}e.memoizedProps=e.pendingProps,t===null?ts(e):Re=t}function kl(e,t,n,a){rn=ga=null,tc(t),ul=null,ho=0;var i=t.return;try{if(dy(e,i,t,n,je)){mt=1,$i(e,kr(n,e.current)),Re=null;return}}catch(u){if(i!==null)throw Re=i,u;mt=1,$i(e,kr(n,e.current)),Re=null;return}t.flags&32768?(Pe||a===1?e=!0:gl||(je&536870912)!==0?e=!1:(Ln=e=!0,(a===2||a===9||a===3||a===6)&&(a=ur.current,a!==null&&a.tag===13&&(a.flags|=16384))),rm(t,e)):ts(t)}function ts(e){var t=e;do{if((t.flags&32768)!==0){rm(t,Ln);return}e=t.return;var n=hy(t.alternate,t,pn);if(n!==null){Re=n;return}if(t=t.sibling,t!==null){Re=t;return}Re=t=e}while(t!==null);mt===0&&(mt=5)}function rm(e,t){do{var n=my(e.alternate,e);if(n!==null){n.flags&=32767,Re=n;return}if(n=e.return,n!==null&&(n.flags|=32768,n.subtreeFlags=0,n.deletions=null),!t&&(e=e.sibling,e!==null)){Re=e;return}Re=e=n}while(e!==null);mt=6,Re=null}function nm(e,t,n,a,i,u,p,g,E){e.cancelPendingCommit=null;do rs();while(Ft!==0);if((Ve&6)!==0)throw Error(c(327));if(t!==null){if(t===e.current)throw Error(c(177));if(u=t.lanes|t.childLanes,u|=Au,Gr(e,n,u,p,g,E),e===et&&(Re=et=null,je=0),bl=t,Un=e,hn=n,zc=u,Pc=i,Vh=a,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,Dy(oa,function(){return sm(),null})):(e.callbackNode=null,e.callbackPriority=0),a=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||a){a=M.T,M.T=null,i=B.p,B.p=2,p=Ve,Ve|=4;try{gy(e,t,n)}finally{Ve=p,B.p=i,M.T=a}}Ft=1,am(),lm(),om()}}function am(){if(Ft===1){Ft=0;var e=Un,t=bl,n=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||n){n=M.T,M.T=null;var a=B.p;B.p=2;var i=Ve;Ve|=4;try{Lh(t,e);var u=Jc,p=Wf(e.containerInfo),g=u.focusedElem,E=u.selectionRange;if(p!==g&&g&&g.ownerDocument&&qf(g.ownerDocument.documentElement,g)){if(E!==null&&Eu(g)){var R=E.start,I=E.end;if(I===void 0&&(I=R),"selectionStart"in g)g.selectionStart=R,g.selectionEnd=Math.min(I,g.value.length);else{var W=g.ownerDocument||document,O=W&&W.defaultView||window;if(O.getSelection){var z=O.getSelection(),le=g.textContent.length,be=Math.min(E.start,le),Xe=E.end===void 0?be:Math.min(E.end,le);!z.extend&&be>Xe&&(p=Xe,Xe=be,be=p);var D=$f(g,be),S=$f(g,Xe);if(D&&S&&(z.rangeCount!==1||z.anchorNode!==D.node||z.anchorOffset!==D.offset||z.focusNode!==S.node||z.focusOffset!==S.offset)){var N=W.createRange();N.setStart(D.node,D.offset),z.removeAllRanges(),be>Xe?(z.addRange(N),z.extend(S.node,S.offset)):(N.setEnd(S.node,S.offset),z.addRange(N))}}}}for(W=[],z=g;z=z.parentNode;)z.nodeType===1&&W.push({element:z,left:z.scrollLeft,top:z.scrollTop});for(typeof g.focus=="function"&&g.focus(),g=0;g<W.length;g++){var U=W[g];U.element.scrollLeft=U.left,U.element.scrollTop=U.top}}gs=!!Gc,Jc=Gc=null}finally{Ve=i,B.p=a,M.T=n}}e.current=t,Ft=2}}function lm(){if(Ft===2){Ft=0;var e=Un,t=bl,n=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||n){n=M.T,M.T=null;var a=B.p;B.p=2;var i=Ve;Ve|=4;try{Oh(e,t.alternate,t)}finally{Ve=i,B.p=a,M.T=n}}Ft=3}}function om(){if(Ft===4||Ft===3){Ft=0,Qe();var e=Un,t=bl,n=hn,a=Vh;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?Ft=5:(Ft=0,bl=Un=null,im(e,e.pendingLanes));var i=e.pendingLanes;if(i===0&&(Mn=null),Xl(n),t=t.stateNode,Bt&&typeof Bt.onCommitFiberRoot=="function")try{Bt.onCommitFiberRoot(pt,t,void 0,(t.current.flags&128)===128)}catch{}if(a!==null){t=M.T,i=B.p,B.p=2,M.T=null;try{for(var u=e.onRecoverableError,p=0;p<a.length;p++){var g=a[p];u(g.value,{componentStack:g.stack})}}finally{M.T=t,B.p=i}}(hn&3)!==0&&rs(),$r(e),i=e.pendingLanes,(n&261930)!==0&&(i&42)!==0?e===Lc?No++:(No=0,Lc=e):No=0,Ro(0)}}function im(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,fo(t)))}function rs(){return am(),lm(),om(),sm()}function sm(){if(Ft!==5)return!1;var e=Un,t=zc;zc=0;var n=Xl(hn),a=M.T,i=B.p;try{B.p=32>n?32:n,M.T=null,n=Pc,Pc=null;var u=Un,p=hn;if(Ft=0,bl=Un=null,hn=0,(Ve&6)!==0)throw Error(c(331));var g=Ve;if(Ve|=4,qh(u.current),Mh(u,u.current,p,n),Ve=g,Ro(0,!1),Bt&&typeof Bt.onPostCommitFiberRoot=="function")try{Bt.onPostCommitFiberRoot(pt,u)}catch{}return!0}finally{B.p=i,M.T=a,im(e,t)}}function um(e,t,n){t=kr(n,t),t=gc(e.stateNode,t,2),e=jn(e,t,2),e!==null&&(Kr(e,2),$r(e))}function Je(e,t,n){if(e.tag===3)um(e,e,n);else for(;t!==null;){if(t.tag===3){um(t,e,n);break}else if(t.tag===1){var a=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof a.componentDidCatch=="function"&&(Mn===null||!Mn.has(a))){e=kr(n,e),n=ch(2),a=jn(t,n,2),a!==null&&(dh(n,a,t,e),Kr(a,2),$r(a));break}}t=t.return}}function Uc(e,t,n){var a=e.pingCache;if(a===null){a=e.pingCache=new yy;var i=new Set;a.set(t,i)}else i=a.get(t),i===void 0&&(i=new Set,a.set(t,i));i.has(n)||(Oc=!0,i.add(n),e=Cy.bind(null,e,t,n),t.then(e,e))}function Cy(e,t,n){var a=e.pingCache;a!==null&&a.delete(t),e.pingedLanes|=e.suspendedLanes&n,e.warmLanes&=~n,et===e&&(je&n)===n&&(mt===4||mt===3&&(je&62914560)===je&&300>Rt()-Ji?(Ve&2)===0&&yl(e,0):jc|=n,vl===je&&(vl=0)),$r(e)}function cm(e,t){t===0&&(t=Yl()),e=pa(e,t),e!==null&&(Kr(e,t),$r(e))}function Sy(e){var t=e.memoizedState,n=0;t!==null&&(n=t.retryLane),cm(e,n)}function Fy(e,t){var n=0;switch(e.tag){case 31:case 13:var a=e.stateNode,i=e.memoizedState;i!==null&&(n=i.retryLane);break;case 19:a=e.stateNode;break;case 22:a=e.stateNode._retryCache;break;default:throw Error(c(314))}a!==null&&a.delete(t),cm(e,n)}function Dy(e,t){return Hr(e,t)}var ns=null,wl=null,$c=!1,as=!1,qc=!1,qn=0;function $r(e){e!==wl&&e.next===null&&(wl===null?ns=wl=e:wl=wl.next=e),as=!0,$c||($c=!0,By())}function Ro(e,t){if(!qc&&as){qc=!0;do for(var n=!1,a=ns;a!==null;){if(e!==0){var i=a.pendingLanes;if(i===0)var u=0;else{var p=a.suspendedLanes,g=a.pingedLanes;u=(1<<31-_t(42|e)+1)-1,u&=i&~(p&~g),u=u&201326741?u&201326741|1:u?u|2:0}u!==0&&(n=!0,hm(a,u))}else u=je,u=$a(a,a===et?u:0,a.cancelPendingCommit!==null||a.timeoutHandle!==-1),(u&3)===0||Sn(a,u)||(n=!0,hm(a,u));a=a.next}while(n);qc=!1}}function Ay(){dm()}function dm(){as=$c=!1;var e=0;qn!==0&&Py()&&(e=qn);for(var t=Rt(),n=null,a=ns;a!==null;){var i=a.next,u=fm(a,t);u===0?(a.next=null,n===null?ns=i:n.next=i,i===null&&(wl=n)):(n=a,(e!==0||(u&3)!==0)&&(as=!0)),a=i}Ft!==0&&Ft!==5||Ro(e),qn!==0&&(qn=0)}function fm(e,t){for(var n=e.suspendedLanes,a=e.pingedLanes,i=e.expirationTimes,u=e.pendingLanes&-62914561;0<u;){var p=31-_t(u),g=1<<p,E=i[p];E===-1?((g&n)===0||(g&a)!==0)&&(i[p]=qa(g,t)):E<=t&&(e.expiredLanes|=g),u&=~g}if(t=et,n=je,n=$a(e,e===t?n:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a=e.callbackNode,n===0||e===t&&(Ge===2||Ge===9)||e.cancelPendingCommit!==null)return a!==null&&a!==null&&Ar(a),e.callbackNode=null,e.callbackPriority=0;if((n&3)===0||Sn(e,n)){if(t=n&-n,t===e.callbackPriority)return t;switch(a!==null&&Ar(a),Xl(n)){case 2:case 8:n=Gl;break;case 32:n=oa;break;case 268435456:n=La;break;default:n=oa}return a=pm.bind(null,e),n=Hr(n,a),e.callbackPriority=t,e.callbackNode=n,t}return a!==null&&a!==null&&Ar(a),e.callbackPriority=2,e.callbackNode=null,2}function pm(e,t){if(Ft!==0&&Ft!==5)return e.callbackNode=null,e.callbackPriority=0,null;var n=e.callbackNode;if(rs()&&e.callbackNode!==n)return null;var a=je;return a=$a(e,e===et?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a===0?null:(Kh(e,a,t),fm(e,Rt()),e.callbackNode!=null&&e.callbackNode===n?pm.bind(null,e):null)}function hm(e,t){if(rs())return null;Kh(e,t,!0)}function By(){Iy(function(){(Ve&6)!==0?Hr(Cn,Ay):dm()})}function Wc(){if(qn===0){var e=ol;e===0&&(e=Br,Br<<=1,(Br&261888)===0&&(Br=256)),qn=e}return qn}function mm(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:di(""+e)}function gm(e,t){var n=t.ownerDocument.createElement("input");return n.name=t.name,n.value=t.value,e.id&&n.setAttribute("form",e.id),t.parentNode.insertBefore(n,t),e=new FormData(e),n.parentNode.removeChild(n),e}function _y(e,t,n,a,i){if(t==="submit"&&n&&n.stateNode===i){var u=mm((i[Mt]||null).action),p=a.submitter;p&&(t=(t=p[Mt]||null)?mm(t.formAction):p.getAttribute("formAction"),t!==null&&(u=t,p=null));var g=new mi("action","action",null,a,i);e.push({event:g,listeners:[{instance:null,listener:function(){if(a.defaultPrevented){if(qn!==0){var E=p?gm(i,p):new FormData(i);cc(n,{pending:!0,data:E,method:i.method,action:u},null,E)}}else typeof u=="function"&&(g.preventDefault(),E=p?gm(i,p):new FormData(i),cc(n,{pending:!0,data:E,method:i.method,action:u},u,E))},currentTarget:i}]})}}for(os=0;os<Du.length;os++)ls=Du[os],vm=ls.toLowerCase(),bm=ls[0].toUpperCase()+ls.slice(1),Rr(vm,"on"+bm);var ls,vm,bm,os;Rr(Qf,"onAnimationEnd"),Rr(Kf,"onAnimationIteration"),Rr(Gf,"onAnimationStart"),Rr("dblclick","onDoubleClick"),Rr("focusin","onFocus"),Rr("focusout","onBlur"),Rr(Kb,"onTransitionRun"),Rr(Gb,"onTransitionStart"),Rr(Jb,"onTransitionCancel"),Rr(Jf,"onTransitionEnd"),Ha("onMouseEnter",["mouseout","mouseover"]),Ha("onMouseLeave",["mouseout","mouseover"]),Ha("onPointerEnter",["pointerout","pointerover"]),Ha("onPointerLeave",["pointerout","pointerover"]),ua("onChange","change click focusin focusout input keydown keyup selectionchange".split(" ")),ua("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")),ua("onBeforeInput",["compositionend","keypress","textInput","paste"]),ua("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" ")),ua("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" ")),ua("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var Oo="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),Ny=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(Oo));function ym(e,t){t=(t&4)!==0;for(var n=0;n<e.length;n++){var a=e[n],i=a.event;a=a.listeners;e:{var u=void 0;if(t)for(var p=a.length-1;0<=p;p--){var g=a[p],E=g.instance,R=g.currentTarget;if(g=g.listener,E!==u&&i.isPropagationStopped())break e;u=g,i.currentTarget=R;try{u(i)}catch(I){yi(I)}i.currentTarget=null,u=E}else for(p=0;p<a.length;p++){if(g=a[p],E=g.instance,R=g.currentTarget,g=g.listener,E!==u&&i.isPropagationStopped())break e;u=g,i.currentTarget=R;try{u(i)}catch(I){yi(I)}i.currentTarget=null,u=E}}}}function Oe(e,t){var n=t[Jr];n===void 0&&(n=t[Jr]=new Set);var a=e+"__bubble";n.has(a)||(km(t,e,2,!1),n.add(a))}function Hc(e,t,n){var a=0;t&&(a|=4),km(n,e,a,t)}var is="_reactListening"+Math.random().toString(36).slice(2);function Vc(e){if(!e[is]){e[is]=!0,or.forEach(function(n){n!=="selectionchange"&&(Ny.has(n)||Hc(n,!1,e),Hc(n,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[is]||(t[is]=!0,Hc("selectionchange",!1,t))}}function km(e,t,n,a){switch(Gm(t)){case 2:var i=lk;break;case 8:i=ok;break;default:i=id}n=i.bind(null,t,n,e),i=void 0,!hu||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(i=!0),a?i!==void 0?e.addEventListener(t,n,{capture:!0,passive:i}):e.addEventListener(t,n,!0):i!==void 0?e.addEventListener(t,n,{passive:i}):e.addEventListener(t,n,!1)}function Qc(e,t,n,a,i){var u=a;if((t&1)===0&&(t&2)===0&&a!==null)e:for(;;){if(a===null)return;var p=a.tag;if(p===3||p===4){var g=a.stateNode.containerInfo;if(g===i)break;if(p===4)for(p=a.return;p!==null;){var E=p.tag;if((E===3||E===4)&&p.stateNode.containerInfo===i)return;p=p.return}for(;g!==null;){if(p=ue(g),p===null)return;if(E=p.tag,E===5||E===6||E===26||E===27){a=u=p;continue e}g=g.parentNode}}a=a.return}Cf(function(){var R=u,I=fu(n),W=[];e:{var O=Yf.get(e);if(O!==void 0){var z=mi,le=e;switch(e){case"keypress":if(pi(n)===0)break e;case"keydown":case"keyup":z=Fb;break;case"focusin":le="focus",z=bu;break;case"focusout":le="blur",z=bu;break;case"beforeblur":case"afterblur":z=bu;break;case"click":if(n.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":z=Df;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":z=hb;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":z=Bb;break;case Qf:case Kf:case Gf:z=vb;break;case Jf:z=Nb;break;case"scroll":case"scrollend":z=fb;break;case"wheel":z=Ob;break;case"copy":case"cut":case"paste":z=yb;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":z=Bf;break;case"toggle":case"beforetoggle":z=Tb}var be=(t&4)!==0,Xe=!be&&(e==="scroll"||e==="scrollend"),D=be?O!==null?O+"Capture":null:O;be=[];for(var S=R,N;S!==null;){var U=S;if(N=U.stateNode,U=U.tag,U!==5&&U!==26&&U!==27||N===null||D===null||(U=to(S,D),U!=null&&be.push(jo(S,U,N))),Xe)break;S=S.return}0<be.length&&(O=new z(O,le,null,n,I),W.push({event:O,listeners:be}))}}if((t&7)===0){e:{if(O=e==="mouseover"||e==="pointerover",z=e==="mouseout"||e==="pointerout",O&&n!==du&&(le=n.relatedTarget||n.fromElement)&&(ue(le)||le[vr]))break e;if((z||O)&&(O=I.window===I?I:(O=I.ownerDocument)?O.defaultView||O.parentWindow:window,z?(le=n.relatedTarget||n.toElement,z=R,le=le?ue(le):null,le!==null&&(Xe=f(le),be=le.tag,le!==Xe||be!==5&&be!==27&&be!==6)&&(le=null)):(z=null,le=R),z!==le)){if(be=Df,U="onMouseLeave",D="onMouseEnter",S="mouse",(e==="pointerout"||e==="pointerover")&&(be=Bf,U="onPointerLeave",D="onPointerEnter",S="pointer"),Xe=z==null?O:De(z),N=le==null?O:De(le),O=new be(U,S+"leave",z,n,I),O.target=Xe,O.relatedTarget=N,U=null,ue(I)===R&&(be=new be(D,S+"enter",le,n,I),be.target=N,be.relatedTarget=Xe,U=be),Xe=U,z&&le)t:{for(be=Ry,D=z,S=le,N=0,U=D;U;U=be(U))N++;U=0;for(var pe=S;pe;pe=be(pe))U++;for(;0<N-U;)D=be(D),N--;for(;0<U-N;)S=be(S),U--;for(;N--;){if(D===S||S!==null&&D===S.alternate){be=D;break t}D=be(D),S=be(S)}be=null}else be=null;z!==null&&wm(W,O,z,be,!1),le!==null&&Xe!==null&&wm(W,Xe,le,be,!0)}}e:{if(O=R?De(R):window,z=O.nodeName&&O.nodeName.toLowerCase(),z==="select"||z==="input"&&O.type==="file")var qe=Pf;else if(Tf(O))if(Lf)qe=Hb;else{qe=qb;var ce=$b}else z=O.nodeName,!z||z.toLowerCase()!=="input"||O.type!=="checkbox"&&O.type!=="radio"?R&&cu(R.elementType)&&(qe=Pf):qe=Wb;if(qe&&(qe=qe(e,R))){zf(W,qe,n,I);break e}ce&&ce(e,O,R),e==="focusout"&&R&&O.type==="number"&&R.memoizedProps.value!=null&&uu(O,"number",O.value)}switch(ce=R?De(R):window,e){case"focusin":(Tf(ce)||ce.contentEditable==="true")&&(Za=ce,Cu=R,so=null);break;case"focusout":so=Cu=Za=null;break;case"mousedown":Su=!0;break;case"contextmenu":case"mouseup":case"dragend":Su=!1,Hf(W,n,I);break;case"selectionchange":if(Qb)break;case"keydown":case"keyup":Hf(W,n,I)}var Ae;if(ku)e:{switch(e){case"compositionstart":var Te="onCompositionStart";break e;case"compositionend":Te="onCompositionEnd";break e;case"compositionupdate":Te="onCompositionUpdate";break e}Te=void 0}else Ya?Of(e,n)&&(Te="onCompositionEnd"):e==="keydown"&&n.keyCode===229&&(Te="onCompositionStart");Te&&(_f&&n.locale!=="ko"&&(Ya||Te!=="onCompositionStart"?Te==="onCompositionEnd"&&Ya&&(Ae=Sf()):(Dn=I,mu="value"in Dn?Dn.value:Dn.textContent,Ya=!0)),ce=ss(R,Te),0<ce.length&&(Te=new Af(Te,e,null,n,I),W.push({event:Te,listeners:ce}),Ae?Te.data=Ae:(Ae=jf(n),Ae!==null&&(Te.data=Ae)))),(Ae=Pb?Lb(e,n):Ib(e,n))&&(Te=ss(R,"onBeforeInput"),0<Te.length&&(ce=new Af("onBeforeInput","beforeinput",null,n,I),W.push({event:ce,listeners:Te}),ce.data=Ae)),_y(W,e,R,n,I)}ym(W,t)})}function jo(e,t,n){return{instance:e,listener:t,currentTarget:n}}function ss(e,t){for(var n=t+"Capture",a=[];e!==null;){var i=e,u=i.stateNode;if(i=i.tag,i!==5&&i!==26&&i!==27||u===null||(i=to(e,n),i!=null&&a.unshift(jo(e,i,u)),i=to(e,t),i!=null&&a.push(jo(e,i,u))),e.tag===3)return a;e=e.return}return[]}function Ry(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function wm(e,t,n,a,i){for(var u=t._reactName,p=[];n!==null&&n!==a;){var g=n,E=g.alternate,R=g.stateNode;if(g=g.tag,E!==null&&E===a)break;g!==5&&g!==26&&g!==27||R===null||(E=R,i?(R=to(n,u),R!=null&&p.unshift(jo(n,R,E))):i||(R=to(n,u),R!=null&&p.push(jo(n,R,E)))),n=n.return}p.length!==0&&e.push({event:t,listeners:p})}var Oy=/\r\n?/g,jy=/\u0000|\uFFFD/g;function xm(e){return(typeof e=="string"?e:""+e).replace(Oy,`
`).replace(jy,"")}function Em(e,t){return t=xm(t),xm(e)===t}function Ze(e,t,n,a,i,u){switch(n){case"children":typeof a=="string"?t==="body"||t==="textarea"&&a===""||Qa(e,a):(typeof a=="number"||typeof a=="bigint")&&t!=="body"&&Qa(e,""+a);break;case"className":ui(e,"class",a);break;case"tabIndex":ui(e,"tabindex",a);break;case"dir":case"role":case"viewBox":case"width":case"height":ui(e,n,a);break;case"style":xf(e,a,u);break;case"data":if(t!=="object"){ui(e,"data",a);break}case"src":case"href":if(a===""&&(t!=="a"||n!=="href")){e.removeAttribute(n);break}if(a==null||typeof a=="function"||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=di(""+a),e.setAttribute(n,a);break;case"action":case"formAction":if(typeof a=="function"){e.setAttribute(n,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof u=="function"&&(n==="formAction"?(t!=="input"&&Ze(e,t,"name",i.name,i,null),Ze(e,t,"formEncType",i.formEncType,i,null),Ze(e,t,"formMethod",i.formMethod,i,null),Ze(e,t,"formTarget",i.formTarget,i,null)):(Ze(e,t,"encType",i.encType,i,null),Ze(e,t,"method",i.method,i,null),Ze(e,t,"target",i.target,i,null)));if(a==null||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=di(""+a),e.setAttribute(n,a);break;case"onClick":a!=null&&(e.onclick=Zr);break;case"onScroll":a!=null&&Oe("scroll",e);break;case"onScrollEnd":a!=null&&Oe("scrollend",e);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(c(61));if(n=a.__html,n!=null){if(i.children!=null)throw Error(c(60));e.innerHTML=n}}break;case"multiple":e.multiple=a&&typeof a!="function"&&typeof a!="symbol";break;case"muted":e.muted=a&&typeof a!="function"&&typeof a!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(a==null||typeof a=="function"||typeof a=="boolean"||typeof a=="symbol"){e.removeAttribute("xlink:href");break}n=di(""+a),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",n);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""+a):e.removeAttribute(n);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":a&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""):e.removeAttribute(n);break;case"capture":case"download":a===!0?e.setAttribute(n,""):a!==!1&&a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,a):e.removeAttribute(n);break;case"cols":case"rows":case"size":case"span":a!=null&&typeof a!="function"&&typeof a!="symbol"&&!isNaN(a)&&1<=a?e.setAttribute(n,a):e.removeAttribute(n);break;case"rowSpan":case"start":a==null||typeof a=="function"||typeof a=="symbol"||isNaN(a)?e.removeAttribute(n):e.setAttribute(n,a);break;case"popover":Oe("beforetoggle",e),Oe("toggle",e),si(e,"popover",a);break;case"xlinkActuate":Yr(e,"http://www.w3.org/1999/xlink","xlink:actuate",a);break;case"xlinkArcrole":Yr(e,"http://www.w3.org/1999/xlink","xlink:arcrole",a);break;case"xlinkRole":Yr(e,"http://www.w3.org/1999/xlink","xlink:role",a);break;case"xlinkShow":Yr(e,"http://www.w3.org/1999/xlink","xlink:show",a);break;case"xlinkTitle":Yr(e,"http://www.w3.org/1999/xlink","xlink:title",a);break;case"xlinkType":Yr(e,"http://www.w3.org/1999/xlink","xlink:type",a);break;case"xmlBase":Yr(e,"http://www.w3.org/XML/1998/namespace","xml:base",a);break;case"xmlLang":Yr(e,"http://www.w3.org/XML/1998/namespace","xml:lang",a);break;case"xmlSpace":Yr(e,"http://www.w3.org/XML/1998/namespace","xml:space",a);break;case"is":si(e,"is",a);break;case"innerText":case"textContent":break;default:(!(2<n.length)||n[0]!=="o"&&n[0]!=="O"||n[1]!=="n"&&n[1]!=="N")&&(n=cb.get(n)||n,si(e,n,a))}}function Kc(e,t,n,a,i,u){switch(n){case"style":xf(e,a,u);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(c(61));if(n=a.__html,n!=null){if(i.children!=null)throw Error(c(60));e.innerHTML=n}}break;case"children":typeof a=="string"?Qa(e,a):(typeof a=="number"||typeof a=="bigint")&&Qa(e,""+a);break;case"onScroll":a!=null&&Oe("scroll",e);break;case"onScrollEnd":a!=null&&Oe("scrollend",e);break;case"onClick":a!=null&&(e.onclick=Zr);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!Fn.hasOwnProperty(n))e:{if(n[0]==="o"&&n[1]==="n"&&(i=n.endsWith("Capture"),t=n.slice(2,i?n.length-7:void 0),u=e[Mt]||null,u=u!=null?u[n]:null,typeof u=="function"&&e.removeEventListener(t,u,i),typeof a=="function")){typeof u!="function"&&u!==null&&(n in e?e[n]=null:e.hasAttribute(n)&&e.removeAttribute(n)),e.addEventListener(t,a,i);break e}n in e?e[n]=a:a===!0?e.setAttribute(n,""):si(e,n,a)}}}function Pt(e,t,n){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":Oe("error",e),Oe("load",e);var a=!1,i=!1,u;for(u in n)if(n.hasOwnProperty(u)){var p=n[u];if(p!=null)switch(u){case"src":a=!0;break;case"srcSet":i=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(c(137,t));default:Ze(e,t,u,p,n,null)}}i&&Ze(e,t,"srcSet",n.srcSet,n,null),a&&Ze(e,t,"src",n.src,n,null);return;case"input":Oe("invalid",e);var g=u=p=i=null,E=null,R=null;for(a in n)if(n.hasOwnProperty(a)){var I=n[a];if(I!=null)switch(a){case"name":i=I;break;case"type":p=I;break;case"checked":E=I;break;case"defaultChecked":R=I;break;case"value":u=I;break;case"defaultValue":g=I;break;case"children":case"dangerouslySetInnerHTML":if(I!=null)throw Error(c(137,t));break;default:Ze(e,t,a,I,n,null)}}bf(e,u,g,E,R,p,i,!1);return;case"select":Oe("invalid",e),a=p=u=null;for(i in n)if(n.hasOwnProperty(i)&&(g=n[i],g!=null))switch(i){case"value":u=g;break;case"defaultValue":p=g;break;case"multiple":a=g;default:Ze(e,t,i,g,n,null)}t=u,n=p,e.multiple=!!a,t!=null?Va(e,!!a,t,!1):n!=null&&Va(e,!!a,n,!0);return;case"textarea":Oe("invalid",e),u=i=a=null;for(p in n)if(n.hasOwnProperty(p)&&(g=n[p],g!=null))switch(p){case"value":a=g;break;case"defaultValue":i=g;break;case"children":u=g;break;case"dangerouslySetInnerHTML":if(g!=null)throw Error(c(91));break;default:Ze(e,t,p,g,n,null)}kf(e,a,i,u);return;case"option":for(E in n)if(n.hasOwnProperty(E)&&(a=n[E],a!=null))switch(E){case"selected":e.selected=a&&typeof a!="function"&&typeof a!="symbol";break;default:Ze(e,t,E,a,n,null)}return;case"dialog":Oe("beforetoggle",e),Oe("toggle",e),Oe("cancel",e),Oe("close",e);break;case"iframe":case"object":Oe("load",e);break;case"video":case"audio":for(a=0;a<Oo.length;a++)Oe(Oo[a],e);break;case"image":Oe("error",e),Oe("load",e);break;case"details":Oe("toggle",e);break;case"embed":case"source":case"link":Oe("error",e),Oe("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(R in n)if(n.hasOwnProperty(R)&&(a=n[R],a!=null))switch(R){case"children":case"dangerouslySetInnerHTML":throw Error(c(137,t));default:Ze(e,t,R,a,n,null)}return;default:if(cu(t)){for(I in n)n.hasOwnProperty(I)&&(a=n[I],a!==void 0&&Kc(e,t,I,a,n,void 0));return}}for(g in n)n.hasOwnProperty(g)&&(a=n[g],a!=null&&Ze(e,t,g,a,n,null))}function Ty(e,t,n,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var i=null,u=null,p=null,g=null,E=null,R=null,I=null;for(z in n){var W=n[z];if(n.hasOwnProperty(z)&&W!=null)switch(z){case"checked":break;case"value":break;case"defaultValue":E=W;default:a.hasOwnProperty(z)||Ze(e,t,z,null,a,W)}}for(var O in a){var z=a[O];if(W=n[O],a.hasOwnProperty(O)&&(z!=null||W!=null))switch(O){case"type":u=z;break;case"name":i=z;break;case"checked":R=z;break;case"defaultChecked":I=z;break;case"value":p=z;break;case"defaultValue":g=z;break;case"children":case"dangerouslySetInnerHTML":if(z!=null)throw Error(c(137,t));break;default:z!==W&&Ze(e,t,O,z,a,W)}}su(e,p,g,E,R,I,u,i);return;case"select":z=p=g=O=null;for(u in n)if(E=n[u],n.hasOwnProperty(u)&&E!=null)switch(u){case"value":break;case"multiple":z=E;default:a.hasOwnProperty(u)||Ze(e,t,u,null,a,E)}for(i in a)if(u=a[i],E=n[i],a.hasOwnProperty(i)&&(u!=null||E!=null))switch(i){case"value":O=u;break;case"defaultValue":g=u;break;case"multiple":p=u;default:u!==E&&Ze(e,t,i,u,a,E)}t=g,n=p,a=z,O!=null?Va(e,!!n,O,!1):!!a!=!!n&&(t!=null?Va(e,!!n,t,!0):Va(e,!!n,n?[]:"",!1));return;case"textarea":z=O=null;for(g in n)if(i=n[g],n.hasOwnProperty(g)&&i!=null&&!a.hasOwnProperty(g))switch(g){case"value":break;case"children":break;default:Ze(e,t,g,null,a,i)}for(p in a)if(i=a[p],u=n[p],a.hasOwnProperty(p)&&(i!=null||u!=null))switch(p){case"value":O=i;break;case"defaultValue":z=i;break;case"children":break;case"dangerouslySetInnerHTML":if(i!=null)throw Error(c(91));break;default:i!==u&&Ze(e,t,p,i,a,u)}yf(e,O,z);return;case"option":for(var le in n)if(O=n[le],n.hasOwnProperty(le)&&O!=null&&!a.hasOwnProperty(le))switch(le){case"selected":e.selected=!1;break;default:Ze(e,t,le,null,a,O)}for(E in a)if(O=a[E],z=n[E],a.hasOwnProperty(E)&&O!==z&&(O!=null||z!=null))switch(E){case"selected":e.selected=O&&typeof O!="function"&&typeof O!="symbol";break;default:Ze(e,t,E,O,a,z)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var be in n)O=n[be],n.hasOwnProperty(be)&&O!=null&&!a.hasOwnProperty(be)&&Ze(e,t,be,null,a,O);for(R in a)if(O=a[R],z=n[R],a.hasOwnProperty(R)&&O!==z&&(O!=null||z!=null))switch(R){case"children":case"dangerouslySetInnerHTML":if(O!=null)throw Error(c(137,t));break;default:Ze(e,t,R,O,a,z)}return;default:if(cu(t)){for(var Xe in n)O=n[Xe],n.hasOwnProperty(Xe)&&O!==void 0&&!a.hasOwnProperty(Xe)&&Kc(e,t,Xe,void 0,a,O);for(I in a)O=a[I],z=n[I],!a.hasOwnProperty(I)||O===z||O===void 0&&z===void 0||Kc(e,t,I,O,a,z);return}}for(var D in n)O=n[D],n.hasOwnProperty(D)&&O!=null&&!a.hasOwnProperty(D)&&Ze(e,t,D,null,a,O);for(W in a)O=a[W],z=n[W],!a.hasOwnProperty(W)||O===z||O==null&&z==null||Ze(e,t,W,O,a,z)}function Cm(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function zy(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,n=performance.getEntriesByType("resource"),a=0;a<n.length;a++){var i=n[a],u=i.transferSize,p=i.initiatorType,g=i.duration;if(u&&g&&Cm(p)){for(p=0,g=i.responseEnd,a+=1;a<n.length;a++){var E=n[a],R=E.startTime;if(R>g)break;var I=E.transferSize,W=E.initiatorType;I&&Cm(W)&&(E=E.responseEnd,p+=I*(E<g?1:(g-R)/(E-R)))}if(--a,t+=8*(u+p)/(i.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var Gc=null,Jc=null;function us(e){return e.nodeType===9?e:e.ownerDocument}function Sm(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Fm(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Yc(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var Zc=null;function Py(){var e=window.event;return e&&e.type==="popstate"?e===Zc?!1:(Zc=e,!0):(Zc=null,!1)}var Dm=typeof setTimeout=="function"?setTimeout:void 0,Ly=typeof clearTimeout=="function"?clearTimeout:void 0,Am=typeof Promise=="function"?Promise:void 0,Iy=typeof queueMicrotask=="function"?queueMicrotask:typeof Am<"u"?function(e){return Am.resolve(null).then(e).catch(My)}:Dm;function My(e){setTimeout(function(){throw e})}function Wn(e){return e==="head"}function Bm(e,t){var n=t,a=0;do{var i=n.nextSibling;if(e.removeChild(n),i&&i.nodeType===8)if(n=i.data,n==="/$"||n==="/&"){if(a===0){e.removeChild(i),Sl(t);return}a--}else if(n==="$"||n==="$?"||n==="$~"||n==="$!"||n==="&")a++;else if(n==="html")To(e.ownerDocument.documentElement);else if(n==="head"){n=e.ownerDocument.head,To(n);for(var u=n.firstChild;u;){var p=u.nextSibling,g=u.nodeName;u[$]||g==="SCRIPT"||g==="STYLE"||g==="LINK"&&u.rel.toLowerCase()==="stylesheet"||n.removeChild(u),u=p}}else n==="body"&&To(e.ownerDocument.body);n=i}while(n);Sl(t)}function _m(e,t){var n=e;e=0;do{var a=n.nextSibling;if(n.nodeType===1?t?(n._stashedDisplay=n.style.display,n.style.display="none"):(n.style.display=n._stashedDisplay||"",n.getAttribute("style")===""&&n.removeAttribute("style")):n.nodeType===3&&(t?(n._stashedText=n.nodeValue,n.nodeValue=""):n.nodeValue=n._stashedText||""),a&&a.nodeType===8)if(n=a.data,n==="/$"){if(e===0)break;e--}else n!=="$"&&n!=="$?"&&n!=="$~"&&n!=="$!"||e++;n=a}while(n)}function Xc(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var n=t;switch(t=t.nextSibling,n.nodeName){case"HTML":case"HEAD":case"BODY":Xc(n),re(n);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(n.rel.toLowerCase()==="stylesheet")continue}e.removeChild(n)}}function Uy(e,t,n,a){for(;e.nodeType===1;){var i=n;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!a&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(a){if(!e[$])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(u=e.getAttribute("rel"),u==="stylesheet"&&e.hasAttribute("data-precedence")||u!==i.rel||e.getAttribute("href")!==(i.href==null||i.href===""?null:i.href)||e.getAttribute("crossorigin")!==(i.crossOrigin==null?null:i.crossOrigin)||e.getAttribute("title")!==(i.title==null?null:i.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(u=e.getAttribute("src"),(u!==(i.src==null?null:i.src)||e.getAttribute("type")!==(i.type==null?null:i.type)||e.getAttribute("crossorigin")!==(i.crossOrigin==null?null:i.crossOrigin))&&u&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var u=i.name==null?null:""+i.name;if(i.type==="hidden"&&e.getAttribute("name")===u)return e}else return e;if(e=Cr(e.nextSibling),e===null)break}return null}function $y(e,t,n){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!n||(e=Cr(e.nextSibling),e===null))return null;return e}function Nm(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Cr(e.nextSibling),e===null))return null;return e}function ed(e){return e.data==="$?"||e.data==="$~"}function td(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function qy(e,t){var n=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||n.readyState!=="loading")t();else{var a=function(){t(),n.removeEventListener("DOMContentLoaded",a)};n.addEventListener("DOMContentLoaded",a),e._reactRetry=a}}function Cr(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var rd=null;function Rm(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="/$"||n==="/&"){if(t===0)return Cr(e.nextSibling);t--}else n!=="$"&&n!=="$!"&&n!=="$?"&&n!=="$~"&&n!=="&"||t++}e=e.nextSibling}return null}function Om(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="$"||n==="$!"||n==="$?"||n==="$~"||n==="&"){if(t===0)return e;t--}else n!=="/$"&&n!=="/&"||t++}e=e.previousSibling}return null}function jm(e,t,n){switch(t=us(n),e){case"html":if(e=t.documentElement,!e)throw Error(c(452));return e;case"head":if(e=t.head,!e)throw Error(c(453));return e;case"body":if(e=t.body,!e)throw Error(c(454));return e;default:throw Error(c(451))}}function To(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);re(e)}var Sr=new Map,Tm=new Set;function cs(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var mn=B.d;B.d={f:Wy,r:Hy,D:Vy,C:Qy,L:Ky,m:Gy,X:Yy,S:Jy,M:Zy};function Wy(){var e=mn.f(),t=Xi();return e||t}function Hy(e){var t=Ee(e);t!==null&&t.tag===5&&t.type==="form"?Jp(t):mn.r(e)}var xl=typeof document>"u"?null:document;function zm(e,t,n){var a=xl;if(a&&typeof t=="string"&&t){var i=Nr(t);i='link[rel="'+e+'"][href="'+i+'"]',typeof n=="string"&&(i+='[crossorigin="'+n+'"]'),Tm.has(i)||(Tm.add(i),e={rel:e,crossOrigin:n,href:t},a.querySelector(i)===null&&(t=a.createElement("link"),Pt(t,"link",e),Ue(t),a.head.appendChild(t)))}}function Vy(e){mn.D(e),zm("dns-prefetch",e,null)}function Qy(e,t){mn.C(e,t),zm("preconnect",e,t)}function Ky(e,t,n){mn.L(e,t,n);var a=xl;if(a&&e&&t){var i='link[rel="preload"][as="'+Nr(t)+'"]';t==="image"&&n&&n.imageSrcSet?(i+='[imagesrcset="'+Nr(n.imageSrcSet)+'"]',typeof n.imageSizes=="string"&&(i+='[imagesizes="'+Nr(n.imageSizes)+'"]')):i+='[href="'+Nr(e)+'"]';var u=i;switch(t){case"style":u=El(e);break;case"script":u=Cl(e)}Sr.has(u)||(e=k({rel:"preload",href:t==="image"&&n&&n.imageSrcSet?void 0:e,as:t},n),Sr.set(u,e),a.querySelector(i)!==null||t==="style"&&a.querySelector(zo(u))||t==="script"&&a.querySelector(Po(u))||(t=a.createElement("link"),Pt(t,"link",e),Ue(t),a.head.appendChild(t)))}}function Gy(e,t){mn.m(e,t);var n=xl;if(n&&e){var a=t&&typeof t.as=="string"?t.as:"script",i='link[rel="modulepreload"][as="'+Nr(a)+'"][href="'+Nr(e)+'"]',u=i;switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":u=Cl(e)}if(!Sr.has(u)&&(e=k({rel:"modulepreload",href:e},t),Sr.set(u,e),n.querySelector(i)===null)){switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(n.querySelector(Po(u)))return}a=n.createElement("link"),Pt(a,"link",e),Ue(a),n.head.appendChild(a)}}}function Jy(e,t,n){mn.S(e,t,n);var a=xl;if(a&&e){var i=Ke(a).hoistableStyles,u=El(e);t=t||"default";var p=i.get(u);if(!p){var g={loading:0,preload:null};if(p=a.querySelector(zo(u)))g.loading=5;else{e=k({rel:"stylesheet",href:e,"data-precedence":t},n),(n=Sr.get(u))&&nd(e,n);var E=p=a.createElement("link");Ue(E),Pt(E,"link",e),E._p=new Promise(function(R,I){E.onload=R,E.onerror=I}),E.addEventListener("load",function(){g.loading|=1}),E.addEventListener("error",function(){g.loading|=2}),g.loading|=4,ds(p,t,a)}p={type:"stylesheet",instance:p,count:1,state:g},i.set(u,p)}}}function Yy(e,t){mn.X(e,t);var n=xl;if(n&&e){var a=Ke(n).hoistableScripts,i=Cl(e),u=a.get(i);u||(u=n.querySelector(Po(i)),u||(e=k({src:e,async:!0},t),(t=Sr.get(i))&&ad(e,t),u=n.createElement("script"),Ue(u),Pt(u,"link",e),n.head.appendChild(u)),u={type:"script",instance:u,count:1,state:null},a.set(i,u))}}function Zy(e,t){mn.M(e,t);var n=xl;if(n&&e){var a=Ke(n).hoistableScripts,i=Cl(e),u=a.get(i);u||(u=n.querySelector(Po(i)),u||(e=k({src:e,async:!0,type:"module"},t),(t=Sr.get(i))&&ad(e,t),u=n.createElement("script"),Ue(u),Pt(u,"link",e),n.head.appendChild(u)),u={type:"script",instance:u,count:1,state:null},a.set(i,u))}}function Pm(e,t,n,a){var i=(i=Z.current)?cs(i):null;if(!i)throw Error(c(446));switch(e){case"meta":case"title":return null;case"style":return typeof n.precedence=="string"&&typeof n.href=="string"?(t=El(n.href),n=Ke(i).hoistableStyles,a=n.get(t),a||(a={type:"style",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};case"link":if(n.rel==="stylesheet"&&typeof n.href=="string"&&typeof n.precedence=="string"){e=El(n.href);var u=Ke(i).hoistableStyles,p=u.get(e);if(p||(i=i.ownerDocument||i,p={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},u.set(e,p),(u=i.querySelector(zo(e)))&&!u._p&&(p.instance=u,p.state.loading=5),Sr.has(e)||(n={rel:"preload",as:"style",href:n.href,crossOrigin:n.crossOrigin,integrity:n.integrity,media:n.media,hrefLang:n.hrefLang,referrerPolicy:n.referrerPolicy},Sr.set(e,n),u||Xy(i,e,n,p.state))),t&&a===null)throw Error(c(528,""));return p}if(t&&a!==null)throw Error(c(529,""));return null;case"script":return t=n.async,n=n.src,typeof n=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=Cl(n),n=Ke(i).hoistableScripts,a=n.get(t),a||(a={type:"script",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};default:throw Error(c(444,e))}}function El(e){return'href="'+Nr(e)+'"'}function zo(e){return'link[rel="stylesheet"]['+e+"]"}function Lm(e){return k({},e,{"data-precedence":e.precedence,precedence:null})}function Xy(e,t,n,a){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?a.loading=1:(t=e.createElement("link"),a.preload=t,t.addEventListener("load",function(){return a.loading|=1}),t.addEventListener("error",function(){return a.loading|=2}),Pt(t,"link",n),Ue(t),e.head.appendChild(t))}function Cl(e){return'[src="'+Nr(e)+'"]'}function Po(e){return"script[async]"+e}function Im(e,t,n){if(t.count++,t.instance===null)switch(t.type){case"style":var a=e.querySelector('style[data-href~="'+Nr(n.href)+'"]');if(a)return t.instance=a,Ue(a),a;var i=k({},n,{"data-href":n.href,"data-precedence":n.precedence,href:null,precedence:null});return a=(e.ownerDocument||e).createElement("style"),Ue(a),Pt(a,"style",i),ds(a,n.precedence,e),t.instance=a;case"stylesheet":i=El(n.href);var u=e.querySelector(zo(i));if(u)return t.state.loading|=4,t.instance=u,Ue(u),u;a=Lm(n),(i=Sr.get(i))&&nd(a,i),u=(e.ownerDocument||e).createElement("link"),Ue(u);var p=u;return p._p=new Promise(function(g,E){p.onload=g,p.onerror=E}),Pt(u,"link",a),t.state.loading|=4,ds(u,n.precedence,e),t.instance=u;case"script":return u=Cl(n.src),(i=e.querySelector(Po(u)))?(t.instance=i,Ue(i),i):(a=n,(i=Sr.get(u))&&(a=k({},n),ad(a,i)),e=e.ownerDocument||e,i=e.createElement("script"),Ue(i),Pt(i,"link",a),e.head.appendChild(i),t.instance=i);case"void":return null;default:throw Error(c(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(a=t.instance,t.state.loading|=4,ds(a,n.precedence,e));return t.instance}function ds(e,t,n){for(var a=n.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),i=a.length?a[a.length-1]:null,u=i,p=0;p<a.length;p++){var g=a[p];if(g.dataset.precedence===t)u=g;else if(u!==i)break}u?u.parentNode.insertBefore(e,u.nextSibling):(t=n.nodeType===9?n.head:n,t.insertBefore(e,t.firstChild))}function nd(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function ad(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var fs=null;function Mm(e,t,n){if(fs===null){var a=new Map,i=fs=new Map;i.set(n,a)}else i=fs,a=i.get(n),a||(a=new Map,i.set(n,a));if(a.has(e))return a;for(a.set(e,null),n=n.getElementsByTagName(e),i=0;i<n.length;i++){var u=n[i];if(!(u[$]||u[kt]||e==="link"&&u.getAttribute("rel")==="stylesheet")&&u.namespaceURI!=="http://www.w3.org/2000/svg"){var p=u.getAttribute(t)||"";p=e+p;var g=a.get(p);g?g.push(u):a.set(p,[u])}}return a}function Um(e,t,n){e=e.ownerDocument||e,e.head.insertBefore(n,t==="title"?e.querySelector("head > title"):null)}function ek(e,t,n){if(n===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function $m(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function tk(e,t,n,a){if(n.type==="stylesheet"&&(typeof a.media!="string"||matchMedia(a.media).matches!==!1)&&(n.state.loading&4)===0){if(n.instance===null){var i=El(a.href),u=t.querySelector(zo(i));if(u){t=u._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=ps.bind(e),t.then(e,e)),n.state.loading|=4,n.instance=u,Ue(u);return}u=t.ownerDocument||t,a=Lm(a),(i=Sr.get(i))&&nd(a,i),u=u.createElement("link"),Ue(u);var p=u;p._p=new Promise(function(g,E){p.onload=g,p.onerror=E}),Pt(u,"link",a),n.instance=u}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(n,t),(t=n.state.preload)&&(n.state.loading&3)===0&&(e.count++,n=ps.bind(e),t.addEventListener("load",n),t.addEventListener("error",n))}}var ld=0;function rk(e,t){return e.stylesheets&&e.count===0&&ms(e,e.stylesheets),0<e.count||0<e.imgCount?function(n){var a=setTimeout(function(){if(e.stylesheets&&ms(e,e.stylesheets),e.unsuspend){var u=e.unsuspend;e.unsuspend=null,u()}},6e4+t);0<e.imgBytes&&ld===0&&(ld=62500*zy());var i=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&ms(e,e.stylesheets),e.unsuspend)){var u=e.unsuspend;e.unsuspend=null,u()}},(e.imgBytes>ld?50:800)+t);return e.unsuspend=n,function(){e.unsuspend=null,clearTimeout(a),clearTimeout(i)}}:null}function ps(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)ms(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var hs=null;function ms(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,hs=new Map,t.forEach(nk,e),hs=null,ps.call(e))}function nk(e,t){if(!(t.state.loading&4)){var n=hs.get(e);if(n)var a=n.get(null);else{n=new Map,hs.set(e,n);for(var i=e.querySelectorAll("link[data-precedence],style[data-precedence]"),u=0;u<i.length;u++){var p=i[u];(p.nodeName==="LINK"||p.getAttribute("media")!=="not all")&&(n.set(p.dataset.precedence,p),a=p)}a&&n.set(null,a)}i=t.instance,p=i.getAttribute("data-precedence"),u=n.get(p)||a,u===a&&n.set(null,i),n.set(p,i),this.count++,a=ps.bind(this),i.addEventListener("load",a),i.addEventListener("error",a),u?u.parentNode.insertBefore(i,u.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(i,e.firstChild)),t.state.loading|=4}}var Lo={$$typeof:K,Provider:null,Consumer:null,_currentValue:ge,_currentValue2:ge,_threadCount:0};function ak(e,t,n,a,i,u,p,g,E){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=Qr(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=Qr(0),this.hiddenUpdates=Qr(null),this.identifierPrefix=a,this.onUncaughtError=i,this.onCaughtError=u,this.onRecoverableError=p,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=E,this.incompleteTransitions=new Map}function qm(e,t,n,a,i,u,p,g,E,R,I,W){return e=new ak(e,t,n,p,E,R,I,W,g),t=1,u===!0&&(t|=24),u=sr(3,null,null,t),e.current=u,u.stateNode=e,t=Mu(),t.refCount++,e.pooledCache=t,t.refCount++,u.memoizedState={element:a,isDehydrated:n,cache:t},Wu(u),e}function Wm(e){return e?(e=tl,e):tl}function Hm(e,t,n,a,i,u){i=Wm(i),a.context===null?a.context=i:a.pendingContext=i,a=On(t),a.payload={element:n},u=u===void 0?null:u,u!==null&&(a.callback=u),n=jn(e,a,t),n!==null&&(Xt(n,e,t),go(n,e,t))}function Vm(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var n=e.retryLane;e.retryLane=n!==0&&n<t?n:t}}function od(e,t){Vm(e,t),(e=e.alternate)&&Vm(e,t)}function Qm(e){if(e.tag===13||e.tag===31){var t=pa(e,67108864);t!==null&&Xt(t,e,67108864),od(e,67108864)}}function Km(e){if(e.tag===13||e.tag===31){var t=pr();t=Wa(t);var n=pa(e,t);n!==null&&Xt(n,e,t),od(e,t)}}var gs=!0;function lk(e,t,n,a){var i=M.T;M.T=null;var u=B.p;try{B.p=2,id(e,t,n,a)}finally{B.p=u,M.T=i}}function ok(e,t,n,a){var i=M.T;M.T=null;var u=B.p;try{B.p=8,id(e,t,n,a)}finally{B.p=u,M.T=i}}function id(e,t,n,a){if(gs){var i=sd(a);if(i===null)Qc(e,t,a,vs,n),Jm(e,a);else if(sk(i,e,t,n,a))a.stopPropagation();else if(Jm(e,a),t&4&&-1<ik.indexOf(e)){for(;i!==null;){var u=Ee(i);if(u!==null)switch(u.tag){case 3:if(u=u.stateNode,u.current.memoizedState.isDehydrated){var p=Vr(u.pendingLanes);if(p!==0){var g=u;for(g.pendingLanes|=2,g.entangledLanes|=2;p;){var E=1<<31-_t(p);g.entanglements[1]|=E,p&=~E}$r(u),(Ve&6)===0&&(Yi=Rt()+500,Ro(0))}}break;case 31:case 13:g=pa(u,2),g!==null&&Xt(g,u,2),Xi(),od(u,2)}if(u=sd(a),u===null&&Qc(e,t,a,vs,n),u===i)break;i=u}i!==null&&a.stopPropagation()}else Qc(e,t,a,null,n)}}function sd(e){return e=fu(e),ud(e)}var vs=null;function ud(e){if(vs=null,e=ue(e),e!==null){var t=f(e);if(t===null)e=null;else{var n=t.tag;if(n===13){if(e=h(t),e!==null)return e;e=null}else if(n===31){if(e=b(t),e!==null)return e;e=null}else if(n===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return vs=e,null}function Gm(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(Pa()){case Cn:return 2;case Gl:return 8;case oa:case lu:return 32;case La:return 268435456;default:return 32}default:return 32}}var cd=!1,Hn=null,Vn=null,Qn=null,Io=new Map,Mo=new Map,Kn=[],ik="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function Jm(e,t){switch(e){case"focusin":case"focusout":Hn=null;break;case"dragenter":case"dragleave":Vn=null;break;case"mouseover":case"mouseout":Qn=null;break;case"pointerover":case"pointerout":Io.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":Mo.delete(t.pointerId)}}function Uo(e,t,n,a,i,u){return e===null||e.nativeEvent!==u?(e={blockedOn:t,domEventName:n,eventSystemFlags:a,nativeEvent:u,targetContainers:[i]},t!==null&&(t=Ee(t),t!==null&&Qm(t)),e):(e.eventSystemFlags|=a,t=e.targetContainers,i!==null&&t.indexOf(i)===-1&&t.push(i),e)}function sk(e,t,n,a,i){switch(t){case"focusin":return Hn=Uo(Hn,e,t,n,a,i),!0;case"dragenter":return Vn=Uo(Vn,e,t,n,a,i),!0;case"mouseover":return Qn=Uo(Qn,e,t,n,a,i),!0;case"pointerover":var u=i.pointerId;return Io.set(u,Uo(Io.get(u)||null,e,t,n,a,i)),!0;case"gotpointercapture":return u=i.pointerId,Mo.set(u,Uo(Mo.get(u)||null,e,t,n,a,i)),!0}return!1}function Ym(e){var t=ue(e.target);if(t!==null){var n=f(t);if(n!==null){if(t=n.tag,t===13){if(t=h(n),t!==null){e.blockedOn=t,Ot(e.priority,function(){Km(n)});return}}else if(t===31){if(t=b(n),t!==null){e.blockedOn=t,Ot(e.priority,function(){Km(n)});return}}else if(t===3&&n.stateNode.current.memoizedState.isDehydrated){e.blockedOn=n.tag===3?n.stateNode.containerInfo:null;return}}}e.blockedOn=null}function bs(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var n=sd(e.nativeEvent);if(n===null){n=e.nativeEvent;var a=new n.constructor(n.type,n);du=a,n.target.dispatchEvent(a),du=null}else return t=Ee(n),t!==null&&Qm(t),e.blockedOn=n,!1;t.shift()}return!0}function Zm(e,t,n){bs(e)&&n.delete(t)}function uk(){cd=!1,Hn!==null&&bs(Hn)&&(Hn=null),Vn!==null&&bs(Vn)&&(Vn=null),Qn!==null&&bs(Qn)&&(Qn=null),Io.forEach(Zm),Mo.forEach(Zm)}function ys(e,t){e.blockedOn===t&&(e.blockedOn=null,cd||(cd=!0,l.unstable_scheduleCallback(l.unstable_NormalPriority,uk)))}var ks=null;function Xm(e){ks!==e&&(ks=e,l.unstable_scheduleCallback(l.unstable_NormalPriority,function(){ks===e&&(ks=null);for(var t=0;t<e.length;t+=3){var n=e[t],a=e[t+1],i=e[t+2];if(typeof a!="function"){if(ud(a||n)===null)continue;break}var u=Ee(n);u!==null&&(e.splice(t,3),t-=3,cc(u,{pending:!0,data:i,method:n.method,action:a},a,i))}}))}function Sl(e){function t(E){return ys(E,e)}Hn!==null&&ys(Hn,e),Vn!==null&&ys(Vn,e),Qn!==null&&ys(Qn,e),Io.forEach(t),Mo.forEach(t);for(var n=0;n<Kn.length;n++){var a=Kn[n];a.blockedOn===e&&(a.blockedOn=null)}for(;0<Kn.length&&(n=Kn[0],n.blockedOn===null);)Ym(n),n.blockedOn===null&&Kn.shift();if(n=(e.ownerDocument||e).$$reactFormReplay,n!=null)for(a=0;a<n.length;a+=3){var i=n[a],u=n[a+1],p=i[Mt]||null;if(typeof u=="function")p||Xm(n);else if(p){var g=null;if(u&&u.hasAttribute("formAction")){if(i=u,p=u[Mt]||null)g=p.formAction;else if(ud(i)!==null)continue}else g=p.action;typeof g=="function"?n[a+1]=g:(n.splice(a,3),a-=3),Xm(n)}}}function eg(){function e(u){u.canIntercept&&u.info==="react-transition"&&u.intercept({handler:function(){return new Promise(function(p){return i=p})},focusReset:"manual",scroll:"manual"})}function t(){i!==null&&(i(),i=null),a||setTimeout(n,20)}function n(){if(!a&&!navigation.transition){var u=navigation.currentEntry;u&&u.url!=null&&navigation.navigate(u.url,{state:u.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var a=!1,i=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(n,100),function(){a=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),i!==null&&(i(),i=null)}}}function dd(e){this._internalRoot=e}ws.prototype.render=dd.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(c(409));var n=t.current,a=pr();Hm(n,a,e,t,null,null)},ws.prototype.unmount=dd.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;Hm(e.current,2,null,e,null,null),Xi(),t[vr]=null}};function ws(e){this._internalRoot=e}ws.prototype.unstable_scheduleHydration=function(e){if(e){var t=li();e={blockedOn:null,target:e,priority:t};for(var n=0;n<Kn.length&&t!==0&&t<Kn[n].priority;n++);Kn.splice(n,0,e),n===0&&Ym(e)}};var tg=o.version;if(tg!=="19.2.4")throw Error(c(527,tg,"19.2.4"));B.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(c(188)):(e=Object.keys(e).join(","),Error(c(268,e)));return e=v(t),e=e!==null?w(e):null,e=e===null?null:e.stateNode,e};var ck={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:M,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&($o=__REACT_DEVTOOLS_GLOBAL_HOOK__,!$o.isDisabled&&$o.supportsFiber))try{pt=$o.inject(ck),Bt=$o}catch{}var $o;r.createRoot=function(e,t){if(!d(e))throw Error(c(299));var n=!1,a="",i=oh,u=ih,p=sh;return t!=null&&(t.unstable_strictMode===!0&&(n=!0),t.identifierPrefix!==void 0&&(a=t.identifierPrefix),t.onUncaughtError!==void 0&&(i=t.onUncaughtError),t.onCaughtError!==void 0&&(u=t.onCaughtError),t.onRecoverableError!==void 0&&(p=t.onRecoverableError)),t=qm(e,1,!1,null,null,n,a,null,i,u,p,eg),e[vr]=t.current,Vc(e),new dd(t)},r.hydrateRoot=function(e,t,n){if(!d(e))throw Error(c(299));var a=!1,i="",u=oh,p=ih,g=sh,E=null;return n!=null&&(n.unstable_strictMode===!0&&(a=!0),n.identifierPrefix!==void 0&&(i=n.identifierPrefix),n.onUncaughtError!==void 0&&(u=n.onUncaughtError),n.onCaughtError!==void 0&&(p=n.onCaughtError),n.onRecoverableError!==void 0&&(g=n.onRecoverableError),n.formState!==void 0&&(E=n.formState)),t=qm(e,1,!0,t,n??null,a,i,E,u,p,g,eg),t.context=Wm(null),n=t.current,a=pr(),a=Wa(a),i=On(a),i.callback=null,jn(n,i,a),n=a,t.current.lanes=n,Kr(t,n),$r(t),e[vr]=t.current,Vc(e),new ws(t)},r.version="19.2.4"}),Tk=Wr((r,l)=>{function o(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(o)}catch(s){console.error(s)}}o(),l.exports=jk()}),zk=Wr(r=>{var l=Symbol.for("react.transitional.element"),o=Symbol.for("react.fragment");function s(c,d,f){var h=null;if(f!==void 0&&(h=""+f),d.key!==void 0&&(h=""+d.key),"key"in d){f={};for(var b in d)b!=="key"&&(f[b]=d[b])}else f=d;return d=f.ref,{$$typeof:l,type:c,key:h,ref:d!==void 0?d:null,props:f}}r.Fragment=o,r.jsx=s,r.jsxs=s}),dt=Wr((r,l)=>{l.exports=zk()}),qt=ne(Fe(),1),Pk=ne(Tk(),1),f0=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],p0=ne(Fe(),1),h0=(0,p0.createContext)(null);function Qs(){let r=(0,p0.useContext)(h0);if(!r)throw new Error("未取得灯塔盘点身份");return r}var Lk=ne(Fe(),1),Vd=(0,Lk.createContext)(null),Ht=ne(Fe(),1),Ik=ne(Fe(),1);function ag(r,l){if(typeof r=="function")return r(l);r!=null&&(r.current=l)}function Ks(...r){return l=>{let o=!1,s=r.map(c=>{let d=ag(c,l);return!o&&typeof d=="function"&&(o=!0),d});if(o)return()=>{for(let c=0;c<s.length;c++){let d=s[c];typeof d=="function"?d():ag(r[c],null)}}}}function za(...r){return Ik.useCallback(Ks(...r),r)}var lg=ne(dt(),1),Mk=Symbol.for("react.lazy"),Ps=Ht[" use ".trim().toString()];function Uk(r){return typeof r=="object"&&r!==null&&"then"in r}function m0(r){return r!=null&&typeof r=="object"&&"$$typeof"in r&&r.$$typeof===Mk&&"_payload"in r&&Uk(r._payload)}function $k(r){let l=qk(r),o=Ht.forwardRef((s,c)=>{let{children:d,...f}=s;m0(d)&&typeof Ps=="function"&&(d=Ps(d._payload));let h=Ht.Children.toArray(d),b=h.find(Hk);if(b){let m=b.props.children,v=h.map(w=>w===b?Ht.Children.count(m)>1?Ht.Children.only(null):Ht.isValidElement(m)?m.props.children:null:w);return(0,lg.jsx)(l,{...f,ref:c,children:Ht.isValidElement(m)?Ht.cloneElement(m,void 0,v):null})}return(0,lg.jsx)(l,{...f,ref:c,children:d})});return o.displayName=`${r}.Slot`,o}var g0=$k("Slot");function qk(r){let l=Ht.forwardRef((o,s)=>{let{children:c,...d}=o;if(m0(c)&&typeof Ps=="function"&&(c=Ps(c._payload)),Ht.isValidElement(c)){let f=Qk(c),h=Vk(d,c.props);return c.type!==Ht.Fragment&&(h.ref=s?Ks(s,f):f),Ht.cloneElement(c,h)}return Ht.Children.count(c)>1?Ht.Children.only(null):null});return l.displayName=`${r}.SlotClone`,l}var Wk=Symbol("radix.slottable");function Hk(r){return Ht.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===Wk}function Vk(r,l){let o={...l};for(let s in l){let c=r[s],d=l[s];/^on[A-Z]/.test(s)?c&&d?o[s]=(...f)=>{let h=d(...f);return c(...f),h}:c&&(o[s]=c):s==="style"?o[s]={...c,...d}:s==="className"&&(o[s]=[c,d].filter(Boolean).join(" "))}return{...r,...o}}function Qk(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}function v0(r){var l,o,s="";if(typeof r=="string"||typeof r=="number")s+=r;else if(typeof r=="object")if(Array.isArray(r)){var c=r.length;for(l=0;l<c;l++)r[l]&&(o=v0(r[l]))&&(s&&(s+=" "),s+=o)}else for(o in r)r[o]&&(s&&(s+=" "),s+=o);return s}function Kk(){for(var r,l,o=0,s="",c=arguments.length;o<c;o++)(r=arguments[o])&&(l=v0(r))&&(s&&(s+=" "),s+=l);return s}var og=r=>typeof r=="boolean"?`${r}`:r===0?"0":r,ig=Kk,b0=(r,l)=>o=>{var s;if((l==null?void 0:l.variants)==null)return ig(r,o==null?void 0:o.class,o==null?void 0:o.className);let{variants:c,defaultVariants:d}=l,f=Object.keys(c).map(m=>{let v=o==null?void 0:o[m],w=d==null?void 0:d[m];if(v===null)return null;let k=og(v)||og(w);return c[m][k]}),h=o&&Object.entries(o).reduce((m,v)=>{let[w,k]=v;return k===void 0||(m[w]=k),m},{}),b=l==null||(s=l.compoundVariants)===null||s===void 0?void 0:s.reduce((m,v)=>{let{class:w,className:k,...A}=v;return Object.entries(A).every(P=>{let[C,T]=P;return Array.isArray(T)?T.includes({...d,...h}[C]):{...d,...h}[C]===T})?[...m,w,k]:m},[]);return ig(r,f,b,o==null?void 0:o.class,o==null?void 0:o.className)};function y0(r){var l,o,s="";if(typeof r=="string"||typeof r=="number")s+=r;else if(typeof r=="object")if(Array.isArray(r)){var c=r.length;for(l=0;l<c;l++)r[l]&&(o=y0(r[l]))&&(s&&(s+=" "),s+=o)}else for(o in r)r[o]&&(s&&(s+=" "),s+=o);return s}function Gk(){for(var r,l,o=0,s="",c=arguments.length;o<c;o++)(r=arguments[o])&&(l=y0(r))&&(s&&(s+=" "),s+=l);return s}var Jk=(r,l)=>{let o=new Array(r.length+l.length);for(let s=0;s<r.length;s++)o[s]=r[s];for(let s=0;s<l.length;s++)o[r.length+s]=l[s];return o},Yk=(r,l)=>({classGroupId:r,validator:l}),k0=(r=new Map,l=null,o)=>({nextPart:r,validators:l,classGroupId:o}),sg=[],Zk="arbitrary..",Xk=r=>{let l=tw(r),{conflictingClassGroups:o,conflictingClassGroupModifiers:s}=r;return{getClassGroupId:c=>{if(c.startsWith("[")&&c.endsWith("]"))return ew(c);let d=c.split("-"),f=d[0]===""&&d.length>1?1:0;return w0(d,f,l)},getConflictingClassGroupIds:(c,d)=>{if(d){let f=s[c],h=o[c];return f?h?Jk(h,f):f:h||sg}return o[c]||sg}}},w0=(r,l,o)=>{if(r.length-l===0)return o.classGroupId;let s=r[l],c=o.nextPart.get(s);if(c){let b=w0(r,l+1,c);if(b)return b}let d=o.validators;if(d===null)return;let f=l===0?r.join("-"):r.slice(l).join("-"),h=d.length;for(let b=0;b<h;b++){let m=d[b];if(m.validator(f))return m.classGroupId}},ew=r=>r.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let l=r.slice(1,-1),o=l.indexOf(":"),s=l.slice(0,o);return s?Zk+s:void 0})(),tw=r=>{let{theme:l,classGroups:o}=r;return rw(o,l)},rw=(r,l)=>{let o=k0();for(let s in r){let c=r[s];Qd(c,o,s,l)}return o},Qd=(r,l,o,s)=>{let c=r.length;for(let d=0;d<c;d++){let f=r[d];nw(f,l,o,s)}},nw=(r,l,o,s)=>{if(typeof r=="string"){aw(r,l,o);return}if(typeof r=="function"){lw(r,l,o,s);return}ow(r,l,o,s)},aw=(r,l,o)=>{let s=r===""?l:x0(l,r);s.classGroupId=o},lw=(r,l,o,s)=>{if(iw(r)){Qd(r(s),l,o,s);return}l.validators===null&&(l.validators=[]),l.validators.push(Yk(o,r))},ow=(r,l,o,s)=>{let c=Object.entries(r),d=c.length;for(let f=0;f<d;f++){let[h,b]=c[f];Qd(b,x0(l,h),o,s)}},x0=(r,l)=>{let o=r,s=l.split("-"),c=s.length;for(let d=0;d<c;d++){let f=s[d],h=o.nextPart.get(f);h||(h=k0(),o.nextPart.set(f,h)),o=h}return o},iw=r=>"isThemeGetter"in r&&r.isThemeGetter===!0,sw=r=>{if(r<1)return{get:()=>{},set:()=>{}};let l=0,o=Object.create(null),s=Object.create(null),c=(d,f)=>{o[d]=f,l++,l>r&&(l=0,s=o,o=Object.create(null))};return{get(d){let f=o[d];if(f!==void 0)return f;if((f=s[d])!==void 0)return c(d,f),f},set(d,f){d in o?o[d]=f:c(d,f)}}},uw=[],ug=(r,l,o,s,c)=>({modifiers:r,hasImportantModifier:l,baseClassName:o,maybePostfixModifierPosition:s,isExternal:c}),cw=r=>{let{prefix:l,experimentalParseClassName:o}=r,s=c=>{let d=[],f=0,h=0,b=0,m,v=c.length;for(let C=0;C<v;C++){let T=c[C];if(f===0&&h===0){if(T===":"){d.push(c.slice(b,C)),b=C+1;continue}if(T==="/"){m=C;continue}}T==="["?f++:T==="]"?f--:T==="("?h++:T===")"&&h--}let w=d.length===0?c:c.slice(b),k=w,A=!1;w.endsWith("!")?(k=w.slice(0,-1),A=!0):w.startsWith("!")&&(k=w.slice(1),A=!0);let P=m&&m>b?m-b:void 0;return ug(d,A,k,P)};if(l){let c=l+":",d=s;s=f=>f.startsWith(c)?d(f.slice(c.length)):ug(uw,!1,f,void 0,!0)}if(o){let c=s;s=d=>o({className:d,parseClassName:c})}return s},dw=r=>{let l=new Map;return r.orderSensitiveModifiers.forEach((o,s)=>{l.set(o,1e6+s)}),o=>{let s=[],c=[];for(let d=0;d<o.length;d++){let f=o[d],h=f[0]==="[",b=l.has(f);h||b?(c.length>0&&(c.sort(),s.push(...c),c=[]),s.push(f)):c.push(f)}return c.length>0&&(c.sort(),s.push(...c)),s}},fw=r=>({cache:sw(r.cacheSize),parseClassName:cw(r),sortModifiers:dw(r),...Xk(r)}),pw=/\s+/,hw=(r,l)=>{let{parseClassName:o,getClassGroupId:s,getConflictingClassGroupIds:c,sortModifiers:d}=l,f=[],h=r.trim().split(pw),b="";for(let m=h.length-1;m>=0;m-=1){let v=h[m],{isExternal:w,modifiers:k,hasImportantModifier:A,baseClassName:P,maybePostfixModifierPosition:C}=o(v);if(w){b=v+(b.length>0?" "+b:b);continue}let T=!!C,y=s(T?P.substring(0,C):P);if(!y){if(!T){b=v+(b.length>0?" "+b:b);continue}if(y=s(P),!y){b=v+(b.length>0?" "+b:b);continue}T=!1}let L=k.length===0?"":k.length===1?k[0]:d(k).join(":"),V=A?L+"!":L,K=V+y;if(f.indexOf(K)>-1)continue;f.push(K);let ae=c(y,T);for(let te=0;te<ae.length;++te){let G=ae[te];f.push(V+G)}b=v+(b.length>0?" "+b:b)}return b},mw=(...r)=>{let l=0,o,s,c="";for(;l<r.length;)(o=r[l++])&&(s=E0(o))&&(c&&(c+=" "),c+=s);return c},E0=r=>{if(typeof r=="string")return r;let l,o="";for(let s=0;s<r.length;s++)r[s]&&(l=E0(r[s]))&&(o&&(o+=" "),o+=l);return o},gw=(r,...l)=>{let o,s,c,d,f=b=>{let m=l.reduce((v,w)=>w(v),r());return o=fw(m),s=o.cache.get,c=o.cache.set,d=h,h(b)},h=b=>{let m=s(b);if(m)return m;let v=hw(b,o);return c(b,v),v};return d=f,(...b)=>d(mw(...b))},vw=[],Dt=r=>{let l=o=>o[r]||vw;return l.isThemeGetter=!0,l},C0=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,S0=/^\((?:(\w[\w-]*):)?(.+)\)$/i,bw=/^\d+\/\d+$/,yw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,kw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,ww=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,xw=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,Ew=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,Fl=r=>bw.test(r),Ne=r=>!!r&&!Number.isNaN(Number(r)),Yn=r=>!!r&&Number.isInteger(Number(r)),fd=r=>r.endsWith("%")&&Ne(r.slice(0,-1)),gn=r=>yw.test(r),Cw=()=>!0,Sw=r=>kw.test(r)&&!ww.test(r),F0=()=>!1,Fw=r=>xw.test(r),Dw=r=>Ew.test(r),Aw=r=>!oe(r)&&!ie(r),Bw=r=>Ul(r,B0,F0),oe=r=>C0.test(r),Fa=r=>Ul(r,_0,Sw),pd=r=>Ul(r,jw,Ne),cg=r=>Ul(r,D0,F0),_w=r=>Ul(r,A0,Dw),xs=r=>Ul(r,N0,Fw),ie=r=>S0.test(r),qo=r=>$l(r,_0),Nw=r=>$l(r,Tw),dg=r=>$l(r,D0),Rw=r=>$l(r,B0),Ow=r=>$l(r,A0),Es=r=>$l(r,N0,!0),Ul=(r,l,o)=>{let s=C0.exec(r);return s?s[1]?l(s[1]):o(s[2]):!1},$l=(r,l,o=!1)=>{let s=S0.exec(r);return s?s[1]?l(s[1]):o:!1},D0=r=>r==="position"||r==="percentage",A0=r=>r==="image"||r==="url",B0=r=>r==="length"||r==="size"||r==="bg-size",_0=r=>r==="length",jw=r=>r==="number",Tw=r=>r==="family-name",N0=r=>r==="shadow",zw=()=>{let r=Dt("color"),l=Dt("font"),o=Dt("text"),s=Dt("font-weight"),c=Dt("tracking"),d=Dt("leading"),f=Dt("breakpoint"),h=Dt("container"),b=Dt("spacing"),m=Dt("radius"),v=Dt("shadow"),w=Dt("inset-shadow"),k=Dt("text-shadow"),A=Dt("drop-shadow"),P=Dt("blur"),C=Dt("perspective"),T=Dt("aspect"),y=Dt("ease"),L=Dt("animate"),V=()=>["auto","avoid","all","avoid-page","page","left","right","column"],K=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],ae=()=>[...K(),ie,oe],te=()=>["auto","hidden","clip","visible","scroll"],G=()=>["auto","contain","none"],H=()=>[ie,oe,b],he=()=>[Fl,"full","auto",...H()],me=()=>[Yn,"none","subgrid",ie,oe],Ce=()=>["auto",{span:["full",Yn,ie,oe]},Yn,ie,oe],Be=()=>[Yn,"auto",ie,oe],Y=()=>["auto","min","max","fr",ie,oe],ke=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],fe=()=>["start","end","center","stretch","center-safe","end-safe"],_=()=>["auto",...H()],M=()=>[Fl,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...H()],B=()=>[r,ie,oe],ge=()=>[...K(),dg,cg,{position:[ie,oe]}],ve=()=>["no-repeat",{repeat:["","x","y","space","round"]}],se=()=>["auto","cover","contain",Rw,Bw,{size:[ie,oe]}],x=()=>[fd,qo,Fa],j=()=>["","none","full",m,ie,oe],q=()=>["",Ne,qo,Fa],ee=()=>["solid","dashed","dotted","double"],J=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],Z=()=>[Ne,fd,dg,cg],xe=()=>["","none",P,ie,oe],ze=()=>["none",Ne,ie,oe],Ie=()=>["none",Ne,ie,oe],tt=()=>[Ne,ie,oe],rt=()=>[Fl,"full",...H()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[gn],breakpoint:[gn],color:[Cw],container:[gn],"drop-shadow":[gn],ease:["in","out","in-out"],font:[Aw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[gn],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[gn],shadow:[gn],spacing:["px",Ne],text:[gn],"text-shadow":[gn],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",Fl,oe,ie,T]}],container:["container"],columns:[{columns:[Ne,oe,ie,h]}],"break-after":[{"break-after":V()}],"break-before":[{"break-before":V()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:ae()}],overflow:[{overflow:te()}],"overflow-x":[{"overflow-x":te()}],"overflow-y":[{"overflow-y":te()}],overscroll:[{overscroll:G()}],"overscroll-x":[{"overscroll-x":G()}],"overscroll-y":[{"overscroll-y":G()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:he()}],"inset-x":[{"inset-x":he()}],"inset-y":[{"inset-y":he()}],start:[{start:he()}],end:[{end:he()}],top:[{top:he()}],right:[{right:he()}],bottom:[{bottom:he()}],left:[{left:he()}],visibility:["visible","invisible","collapse"],z:[{z:[Yn,"auto",ie,oe]}],basis:[{basis:[Fl,"full","auto",h,...H()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[Ne,Fl,"auto","initial","none",oe]}],grow:[{grow:["",Ne,ie,oe]}],shrink:[{shrink:["",Ne,ie,oe]}],order:[{order:[Yn,"first","last","none",ie,oe]}],"grid-cols":[{"grid-cols":me()}],"col-start-end":[{col:Ce()}],"col-start":[{"col-start":Be()}],"col-end":[{"col-end":Be()}],"grid-rows":[{"grid-rows":me()}],"row-start-end":[{row:Ce()}],"row-start":[{"row-start":Be()}],"row-end":[{"row-end":Be()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":Y()}],"auto-rows":[{"auto-rows":Y()}],gap:[{gap:H()}],"gap-x":[{"gap-x":H()}],"gap-y":[{"gap-y":H()}],"justify-content":[{justify:[...ke(),"normal"]}],"justify-items":[{"justify-items":[...fe(),"normal"]}],"justify-self":[{"justify-self":["auto",...fe()]}],"align-content":[{content:["normal",...ke()]}],"align-items":[{items:[...fe(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...fe(),{baseline:["","last"]}]}],"place-content":[{"place-content":ke()}],"place-items":[{"place-items":[...fe(),"baseline"]}],"place-self":[{"place-self":["auto",...fe()]}],p:[{p:H()}],px:[{px:H()}],py:[{py:H()}],ps:[{ps:H()}],pe:[{pe:H()}],pt:[{pt:H()}],pr:[{pr:H()}],pb:[{pb:H()}],pl:[{pl:H()}],m:[{m:_()}],mx:[{mx:_()}],my:[{my:_()}],ms:[{ms:_()}],me:[{me:_()}],mt:[{mt:_()}],mr:[{mr:_()}],mb:[{mb:_()}],ml:[{ml:_()}],"space-x":[{"space-x":H()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":H()}],"space-y-reverse":["space-y-reverse"],size:[{size:M()}],w:[{w:[h,"screen",...M()]}],"min-w":[{"min-w":[h,"screen","none",...M()]}],"max-w":[{"max-w":[h,"screen","none","prose",{screen:[f]},...M()]}],h:[{h:["screen","lh",...M()]}],"min-h":[{"min-h":["screen","lh","none",...M()]}],"max-h":[{"max-h":["screen","lh",...M()]}],"font-size":[{text:["base",o,qo,Fa]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[s,ie,pd]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",fd,oe]}],"font-family":[{font:[Nw,oe,l]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[c,ie,oe]}],"line-clamp":[{"line-clamp":[Ne,"none",ie,pd]}],leading:[{leading:[d,...H()]}],"list-image":[{"list-image":["none",ie,oe]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",ie,oe]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:B()}],"text-color":[{text:B()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...ee(),"wavy"]}],"text-decoration-thickness":[{decoration:[Ne,"from-font","auto",ie,Fa]}],"text-decoration-color":[{decoration:B()}],"underline-offset":[{"underline-offset":[Ne,"auto",ie,oe]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:H()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",ie,oe]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",ie,oe]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:ge()}],"bg-repeat":[{bg:ve()}],"bg-size":[{bg:se()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},Yn,ie,oe],radial:["",ie,oe],conic:[Yn,ie,oe]},Ow,_w]}],"bg-color":[{bg:B()}],"gradient-from-pos":[{from:x()}],"gradient-via-pos":[{via:x()}],"gradient-to-pos":[{to:x()}],"gradient-from":[{from:B()}],"gradient-via":[{via:B()}],"gradient-to":[{to:B()}],rounded:[{rounded:j()}],"rounded-s":[{"rounded-s":j()}],"rounded-e":[{"rounded-e":j()}],"rounded-t":[{"rounded-t":j()}],"rounded-r":[{"rounded-r":j()}],"rounded-b":[{"rounded-b":j()}],"rounded-l":[{"rounded-l":j()}],"rounded-ss":[{"rounded-ss":j()}],"rounded-se":[{"rounded-se":j()}],"rounded-ee":[{"rounded-ee":j()}],"rounded-es":[{"rounded-es":j()}],"rounded-tl":[{"rounded-tl":j()}],"rounded-tr":[{"rounded-tr":j()}],"rounded-br":[{"rounded-br":j()}],"rounded-bl":[{"rounded-bl":j()}],"border-w":[{border:q()}],"border-w-x":[{"border-x":q()}],"border-w-y":[{"border-y":q()}],"border-w-s":[{"border-s":q()}],"border-w-e":[{"border-e":q()}],"border-w-t":[{"border-t":q()}],"border-w-r":[{"border-r":q()}],"border-w-b":[{"border-b":q()}],"border-w-l":[{"border-l":q()}],"divide-x":[{"divide-x":q()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":q()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...ee(),"hidden","none"]}],"divide-style":[{divide:[...ee(),"hidden","none"]}],"border-color":[{border:B()}],"border-color-x":[{"border-x":B()}],"border-color-y":[{"border-y":B()}],"border-color-s":[{"border-s":B()}],"border-color-e":[{"border-e":B()}],"border-color-t":[{"border-t":B()}],"border-color-r":[{"border-r":B()}],"border-color-b":[{"border-b":B()}],"border-color-l":[{"border-l":B()}],"divide-color":[{divide:B()}],"outline-style":[{outline:[...ee(),"none","hidden"]}],"outline-offset":[{"outline-offset":[Ne,ie,oe]}],"outline-w":[{outline:["",Ne,qo,Fa]}],"outline-color":[{outline:B()}],shadow:[{shadow:["","none",v,Es,xs]}],"shadow-color":[{shadow:B()}],"inset-shadow":[{"inset-shadow":["none",w,Es,xs]}],"inset-shadow-color":[{"inset-shadow":B()}],"ring-w":[{ring:q()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:B()}],"ring-offset-w":[{"ring-offset":[Ne,Fa]}],"ring-offset-color":[{"ring-offset":B()}],"inset-ring-w":[{"inset-ring":q()}],"inset-ring-color":[{"inset-ring":B()}],"text-shadow":[{"text-shadow":["none",k,Es,xs]}],"text-shadow-color":[{"text-shadow":B()}],opacity:[{opacity:[Ne,ie,oe]}],"mix-blend":[{"mix-blend":[...J(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":J()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[Ne]}],"mask-image-linear-from-pos":[{"mask-linear-from":Z()}],"mask-image-linear-to-pos":[{"mask-linear-to":Z()}],"mask-image-linear-from-color":[{"mask-linear-from":B()}],"mask-image-linear-to-color":[{"mask-linear-to":B()}],"mask-image-t-from-pos":[{"mask-t-from":Z()}],"mask-image-t-to-pos":[{"mask-t-to":Z()}],"mask-image-t-from-color":[{"mask-t-from":B()}],"mask-image-t-to-color":[{"mask-t-to":B()}],"mask-image-r-from-pos":[{"mask-r-from":Z()}],"mask-image-r-to-pos":[{"mask-r-to":Z()}],"mask-image-r-from-color":[{"mask-r-from":B()}],"mask-image-r-to-color":[{"mask-r-to":B()}],"mask-image-b-from-pos":[{"mask-b-from":Z()}],"mask-image-b-to-pos":[{"mask-b-to":Z()}],"mask-image-b-from-color":[{"mask-b-from":B()}],"mask-image-b-to-color":[{"mask-b-to":B()}],"mask-image-l-from-pos":[{"mask-l-from":Z()}],"mask-image-l-to-pos":[{"mask-l-to":Z()}],"mask-image-l-from-color":[{"mask-l-from":B()}],"mask-image-l-to-color":[{"mask-l-to":B()}],"mask-image-x-from-pos":[{"mask-x-from":Z()}],"mask-image-x-to-pos":[{"mask-x-to":Z()}],"mask-image-x-from-color":[{"mask-x-from":B()}],"mask-image-x-to-color":[{"mask-x-to":B()}],"mask-image-y-from-pos":[{"mask-y-from":Z()}],"mask-image-y-to-pos":[{"mask-y-to":Z()}],"mask-image-y-from-color":[{"mask-y-from":B()}],"mask-image-y-to-color":[{"mask-y-to":B()}],"mask-image-radial":[{"mask-radial":[ie,oe]}],"mask-image-radial-from-pos":[{"mask-radial-from":Z()}],"mask-image-radial-to-pos":[{"mask-radial-to":Z()}],"mask-image-radial-from-color":[{"mask-radial-from":B()}],"mask-image-radial-to-color":[{"mask-radial-to":B()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":K()}],"mask-image-conic-pos":[{"mask-conic":[Ne]}],"mask-image-conic-from-pos":[{"mask-conic-from":Z()}],"mask-image-conic-to-pos":[{"mask-conic-to":Z()}],"mask-image-conic-from-color":[{"mask-conic-from":B()}],"mask-image-conic-to-color":[{"mask-conic-to":B()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:ge()}],"mask-repeat":[{mask:ve()}],"mask-size":[{mask:se()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",ie,oe]}],filter:[{filter:["","none",ie,oe]}],blur:[{blur:xe()}],brightness:[{brightness:[Ne,ie,oe]}],contrast:[{contrast:[Ne,ie,oe]}],"drop-shadow":[{"drop-shadow":["","none",A,Es,xs]}],"drop-shadow-color":[{"drop-shadow":B()}],grayscale:[{grayscale:["",Ne,ie,oe]}],"hue-rotate":[{"hue-rotate":[Ne,ie,oe]}],invert:[{invert:["",Ne,ie,oe]}],saturate:[{saturate:[Ne,ie,oe]}],sepia:[{sepia:["",Ne,ie,oe]}],"backdrop-filter":[{"backdrop-filter":["","none",ie,oe]}],"backdrop-blur":[{"backdrop-blur":xe()}],"backdrop-brightness":[{"backdrop-brightness":[Ne,ie,oe]}],"backdrop-contrast":[{"backdrop-contrast":[Ne,ie,oe]}],"backdrop-grayscale":[{"backdrop-grayscale":["",Ne,ie,oe]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[Ne,ie,oe]}],"backdrop-invert":[{"backdrop-invert":["",Ne,ie,oe]}],"backdrop-opacity":[{"backdrop-opacity":[Ne,ie,oe]}],"backdrop-saturate":[{"backdrop-saturate":[Ne,ie,oe]}],"backdrop-sepia":[{"backdrop-sepia":["",Ne,ie,oe]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":H()}],"border-spacing-x":[{"border-spacing-x":H()}],"border-spacing-y":[{"border-spacing-y":H()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",ie,oe]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[Ne,"initial",ie,oe]}],ease:[{ease:["linear","initial",y,ie,oe]}],delay:[{delay:[Ne,ie,oe]}],animate:[{animate:["none",L,ie,oe]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[C,ie,oe]}],"perspective-origin":[{"perspective-origin":ae()}],rotate:[{rotate:ze()}],"rotate-x":[{"rotate-x":ze()}],"rotate-y":[{"rotate-y":ze()}],"rotate-z":[{"rotate-z":ze()}],scale:[{scale:Ie()}],"scale-x":[{"scale-x":Ie()}],"scale-y":[{"scale-y":Ie()}],"scale-z":[{"scale-z":Ie()}],"scale-3d":["scale-3d"],skew:[{skew:tt()}],"skew-x":[{"skew-x":tt()}],"skew-y":[{"skew-y":tt()}],transform:[{transform:[ie,oe,"","none","gpu","cpu"]}],"transform-origin":[{origin:ae()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:rt()}],"translate-x":[{"translate-x":rt()}],"translate-y":[{"translate-y":rt()}],"translate-z":[{"translate-z":rt()}],"translate-none":["translate-none"],accent:[{accent:B()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:B()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",ie,oe]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":H()}],"scroll-mx":[{"scroll-mx":H()}],"scroll-my":[{"scroll-my":H()}],"scroll-ms":[{"scroll-ms":H()}],"scroll-me":[{"scroll-me":H()}],"scroll-mt":[{"scroll-mt":H()}],"scroll-mr":[{"scroll-mr":H()}],"scroll-mb":[{"scroll-mb":H()}],"scroll-ml":[{"scroll-ml":H()}],"scroll-p":[{"scroll-p":H()}],"scroll-px":[{"scroll-px":H()}],"scroll-py":[{"scroll-py":H()}],"scroll-ps":[{"scroll-ps":H()}],"scroll-pe":[{"scroll-pe":H()}],"scroll-pt":[{"scroll-pt":H()}],"scroll-pr":[{"scroll-pr":H()}],"scroll-pb":[{"scroll-pb":H()}],"scroll-pl":[{"scroll-pl":H()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",ie,oe]}],fill:[{fill:["none",...B()]}],"stroke-w":[{stroke:[Ne,qo,Fa,pd]}],stroke:[{stroke:["none",...B()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}},Pw=gw(zw);function Vt(...r){return Pw(Gk(r))}var Lw=ne(dt(),1),Iw=b0("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Me({className:r,variant:l,size:o,asChild:s=!1,...c}){return(0,Lw.jsx)(s?g0:"button",{"data-slot":"button",className:Vt(Iw({variant:l,size:o,className:r})),...c})}var Mw=ne(dt(),1);function Ll({className:r,type:l,...o}){return(0,Mw.jsx)("input",{type:l,"data-slot":"input",className:Vt("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",r),...o})}function R0(r,l){return function(){return r.apply(l,arguments)}}var{toString:Uw}=Object.prototype,{getPrototypeOf:Il}=Object,{iterator:Xo,toStringTag:O0}=Symbol,Ls=(({hasOwnProperty:r})=>(l,o)=>r.call(l,o))(Object.prototype),Go=(r,l)=>{let o=r,s=[];for(;o!=null&&o!==Object.prototype;){if(s.indexOf(o)!==-1)return!1;if(s.push(o),Ls(o,l))return!0;o=Il(o)}return!1},$w=(r,l)=>r!=null&&Go(r,l)?r[l]:void 0,Kd=(r=>l=>{let o=Uw.call(l);return r[o]||(r[o]=o.slice(8,-1).toLowerCase())})(Object.create(null)),Dr=r=>(r=r.toLowerCase(),l=>Kd(l)===r),Gs=r=>l=>typeof l===r,{isArray:_a}=Array,Na=Gs("undefined");function ql(r){return r!==null&&!Na(r)&&r.constructor!==null&&!Na(r.constructor)&&ar(r.constructor.isBuffer)&&r.constructor.isBuffer(r)}var j0=Dr("ArrayBuffer");function qw(r){let l;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?l=ArrayBuffer.isView(r):l=r&&r.buffer&&j0(r.buffer),l}var Ww=Gs("string"),ar=Gs("function"),T0=Gs("number"),Wl=r=>r!==null&&typeof r=="object",Hw=r=>r===!0||r===!1,Bs=r=>{if(!Wl(r))return!1;let l=Il(r);return(l===null||l===Object.prototype||Il(l)===null)&&!Go(r,O0)&&!Go(r,Xo)},Vw=r=>{if(!Wl(r)||ql(r))return!1;try{return Object.keys(r).length===0&&Object.getPrototypeOf(r)===Object.prototype}catch{return!1}},Qw=Dr("Date"),Kw=Dr("File"),Gw=r=>!!(r&&typeof r.uri<"u"),Jw=r=>r&&typeof r.getParts<"u",Yw=Dr("Blob"),Zw=Dr("FileList"),Xw=Dr("Set"),e1=r=>Wl(r)&&ar(r.pipe);function t1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var fg=t1(),pg=typeof fg.FormData<"u"?fg.FormData:void 0,r1=r=>{if(!r)return!1;if(pg&&r instanceof pg)return!0;let l=Il(r);if(!l||l===Object.prototype||!ar(r.append))return!1;let o=Kd(r);return o==="formdata"||o==="object"&&ar(r.toString)&&r.toString()==="[object FormData]"},n1=Dr("URLSearchParams"),[a1,l1,o1,i1]=["ReadableStream","Request","Response","Headers"].map(Dr),s1=r=>r.trim?r.trim():r.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function ei(r,l,{allOwnKeys:o=!1}={}){if(r===null||typeof r>"u")return;let s,c;if(typeof r!="object"&&(r=[r]),_a(r))for(s=0,c=r.length;s<c;s++)l.call(null,r[s],s,r);else{if(ql(r))return;let d=o?Object.getOwnPropertyNames(r):Object.keys(r),f=d.length,h;for(s=0;s<f;s++)h=d[s],l.call(null,r[h],h,r)}}function z0(r,l){if(ql(r))return null;l=l.toLowerCase();let o=Object.keys(r),s=o.length,c;for(;s-- >0;)if(c=o[s],l===c.toLowerCase())return c;return null}var Aa=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,P0=r=>!Na(r)&&r!==Aa;function jd(...r){let{caseless:l,skipUndefined:o}=P0(this)&&this||{},s={},c=(d,f)=>{if(f==="__proto__"||f==="constructor"||f==="prototype")return;let h=l&&typeof f=="string"&&z0(s,f)||f,b=Ls(s,h)?s[h]:void 0;Bs(b)&&Bs(d)?s[h]=jd(b,d):Bs(d)?s[h]=jd({},d):_a(d)?s[h]=d.slice():(!o||!Na(d))&&(s[h]=d)};for(let d=0,f=r.length;d<f;d++){let h=r[d];if(!h||ql(h)||(ei(h,c),typeof h!="object"||_a(h)))continue;let b=Object.getOwnPropertySymbols(h);for(let m=0;m<b.length;m++){let v=b[m];k1.call(h,v)&&c(h[v],v)}}return s}var u1=(r,l,o,{allOwnKeys:s}={})=>(ei(l,(c,d)=>{o&&ar(c)?Object.defineProperty(r,d,{__proto__:null,value:R0(c,o),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(r,d,{__proto__:null,value:c,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:s}),r),c1=r=>(r.charCodeAt(0)===65279&&(r=r.slice(1)),r),d1=(r,l,o,s)=>{r.prototype=Object.create(l.prototype,s),Object.defineProperty(r.prototype,"constructor",{__proto__:null,value:r,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(r,"super",{__proto__:null,value:l.prototype}),o&&Object.assign(r.prototype,o)},f1=(r,l,o,s)=>{let c,d,f,h={};if(l=l||{},r==null)return l;do{for(c=Object.getOwnPropertyNames(r),d=c.length;d-- >0;)f=c[d],(!s||s(f,r,l))&&!h[f]&&(l[f]=r[f],h[f]=!0);r=o!==!1&&Il(r)}while(r&&(!o||o(r,l))&&r!==Object.prototype);return l},p1=(r,l,o)=>{r=String(r),(o===void 0||o>r.length)&&(o=r.length),o-=l.length;let s=r.indexOf(l,o);return s!==-1&&s===o},h1=r=>{if(!r)return null;if(_a(r))return r;let l=r.length;if(!T0(l))return null;let o=new Array(l);for(;l-- >0;)o[l]=r[l];return o},m1=(r=>l=>r&&l instanceof r)(typeof Uint8Array<"u"&&Il(Uint8Array)),g1=(r,l)=>{let o=(r&&r[Xo]).call(r),s;for(;(s=o.next())&&!s.done;){let c=s.value;l.call(r,c[0],c[1])}},v1=(r,l)=>{let o,s=[];for(;(o=r.exec(l))!==null;)s.push(o);return s},b1=Dr("HTMLFormElement"),y1=r=>r.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(l,o,s){return o.toUpperCase()+s}),{propertyIsEnumerable:k1}=Object.prototype,w1=Dr("RegExp"),L0=(r,l)=>{let o=Object.getOwnPropertyDescriptors(r),s={};ei(o,(c,d)=>{let f;(f=l(c,d,r))!==!1&&(s[d]=f||c)}),Object.defineProperties(r,s)},x1=r=>{L0(r,(l,o)=>{if(ar(r)&&["arguments","caller","callee"].includes(o))return!1;let s=r[o];if(ar(s)){if(l.enumerable=!1,"writable"in l){l.writable=!1;return}l.set||(l.set=()=>{throw Error("Can not rewrite read-only method '"+o+"'")})}})},E1=(r,l)=>{let o={},s=c=>{c.forEach(d=>{o[d]=!0})};return _a(r)?s(r):s(String(r).split(l)),o},C1=()=>{},S1=(r,l)=>r!=null&&Number.isFinite(r=+r)?r:l;function F1(r){return!!(r&&ar(r.append)&&r[O0]==="FormData"&&r[Xo])}var D1=r=>{let l=new WeakSet,o=s=>{if(Wl(s)){if(l.has(s))return;if(ql(s))return s;if(!("toJSON"in s)){l.add(s);let c;if(Xw(s)){c=[];for(let d of s){let f=o(d);!Na(f)&&c.push(f)}}else c=_a(s)?[]:{},ei(s,(d,f)=>{let h=o(d);!Na(h)&&(c[f]=h)});return l.delete(s),c}}return s};return o(r)},A1=Dr("AsyncFunction"),B1=r=>r&&(Wl(r)||ar(r))&&ar(r.then)&&ar(r.catch),I0=((r,l)=>r?setImmediate:l?((o,s)=>(Aa.addEventListener("message",({source:c,data:d})=>{c===Aa&&d===o&&s.length&&s.shift()()},!1),c=>{s.push(c),Aa.postMessage(o,"*")}))(`axios@${Math.random()}`,[]):o=>setTimeout(o))(typeof setImmediate=="function",ar(Aa.postMessage)),_1=typeof queueMicrotask<"u"?queueMicrotask.bind(Aa):typeof process<"u"&&process.nextTick||I0,M0=r=>r!=null&&ar(r[Xo]),N1=r=>r!=null&&Go(r,Xo)&&M0(r),F={isArray:_a,isArrayBuffer:j0,isBuffer:ql,isFormData:r1,isArrayBufferView:qw,isString:Ww,isNumber:T0,isBoolean:Hw,isObject:Wl,isPlainObject:Bs,isEmptyObject:Vw,isReadableStream:a1,isRequest:l1,isResponse:o1,isHeaders:i1,isUndefined:Na,isDate:Qw,isFile:Kw,isReactNativeBlob:Gw,isReactNative:Jw,isBlob:Yw,isRegExp:w1,isFunction:ar,isStream:e1,isURLSearchParams:n1,isTypedArray:m1,isFileList:Zw,forEach:ei,merge:jd,extend:u1,trim:s1,stripBOM:c1,inherits:d1,toFlatObject:f1,kindOf:Kd,kindOfTest:Dr,endsWith:p1,toArray:h1,forEachEntry:g1,matchAll:v1,isHTMLForm:b1,hasOwnProperty:Ls,hasOwnProp:Ls,hasOwnInPrototypeChain:Go,getSafeProp:$w,reduceDescriptors:L0,freezeMethods:x1,toObjectSet:E1,toCamelCase:y1,noop:C1,toFiniteNumber:S1,findKey:z0,global:Aa,isContextDefined:P0,isSpecCompliantForm:F1,toJSONObject:D1,isAsyncFn:A1,isThenable:B1,setImmediate:I0,asap:_1,isIterable:M0,isSafeIterable:N1},R1=F.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),O1=r=>{let l={},o,s,c;return r&&r.split(`
`).forEach(function(d){c=d.indexOf(":"),o=d.substring(0,c).trim().toLowerCase(),s=d.substring(c+1).trim();let f=F.hasOwnProp(l,o);!o||f&&F.hasOwnProp(R1,o)||(o==="set-cookie"?f?l[o].push(s):l[o]=[s]:l[o]=f?l[o]+", "+s:s)}),l};function j1(r){let l=0,o=r.length;for(;l<o;){let s=r.charCodeAt(l);if(s!==9&&s!==32)break;l+=1}for(;o>l;){let s=r.charCodeAt(o-1);if(s!==9&&s!==32)break;o-=1}return l===0&&o===r.length?r:r.slice(l,o)}var T1=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),z1=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function Gd(r,l){return F.isArray(r)?r.map(o=>Gd(o,l)):j1(String(r).replace(l,""))}var P1=r=>Gd(r,T1),L1=r=>Gd(r,z1);function U0(r){let l=Object.create(null);return F.forEach(r.toJSON(),(o,s)=>{l[s]=L1(o)}),l}var hg=Symbol("internals");function Wo(r){return r&&String(r).trim().toLowerCase()}function _s(r){return r===!1||r==null?r:F.isArray(r)?r.map(_s):P1(String(r))}function I1(r){let l=Object.create(null),o=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,s;for(;s=o.exec(r);)l[s[1]]=s[2];return l}var M1=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function hd(r){let l=0,o=r.length;for(;l<o;){let s=r.charCodeAt(l);if(s!==9&&s!==32)break;l+=1}for(;o>l;){let s=r.charCodeAt(o-1);if(s!==9&&s!==32)break;o-=1}return l===0&&o===r.length?r:r.slice(l,o)}function U1(r){let l=r.length-1;if(l<1||r.charCodeAt(0)!==34||r.charCodeAt(l)!==34)return r;let o="";for(let s=1;s<l;s++){let c=r.charCodeAt(s);if(c===34||c===92&&(s+=1,s>=l))return r;o+=r[s]}return o}function $1(r){let l=Object.create(null),o=String(r),s=0,c=!1,d=!1;function f(h){let b=hd(o.slice(s,h)),m=b.indexOf("=");if(m<1)return;let v=hd(b.slice(0,m));if(!M1.test(v))return;let w=v.toLowerCase();if(w==="__proto__"||w==="constructor"||w==="prototype")return;let k=hd(b.slice(m+1));l[w]=U1(k)}for(let h=0;h<o.length;h++){let b=o.charCodeAt(h);c?d?d=!1:b===92?d=!0:b===34&&(c=!1):b===34?c=!0:(b===44||b===59)&&(f(h),s=h+1)}return f(o.length),l}var q1=r=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(r.trim());function md(r,l,o,s,c){if(F.isFunction(s))return s.call(this,l,o);if(c&&(l=o),!!F.isString(l)){if(F.isString(s))return l.indexOf(s)!==-1;if(F.isRegExp(s))return s.test(l)}}function W1(r){return r.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(l,o,s)=>o.toUpperCase()+s)}function H1(r,l){let o=F.toCamelCase(" "+l);["get","set","has"].forEach(s=>{Object.defineProperty(r,s+o,{__proto__:null,value:function(c,d,f){return this[s].call(this,l,c,d,f)},configurable:!0})})}var Js=class{constructor(r){r&&this.set(r)}set(r,l,o){let s=this;function c(f,h,b){let m=Wo(h);if(!m)return;let v=F.findKey(s,m);(!v||s[v]===void 0||b===!0||b===void 0&&s[v]!==!1)&&(s[v||h]=_s(f))}let d=(f,h)=>F.forEach(f,(b,m)=>c(b,m,h));if(F.isPlainObject(r)||r instanceof this.constructor)d(r,l);else if(F.isString(r)&&(r=r.trim())&&!q1(r))d(O1(r),l);else if(F.isObject(r)&&F.isSafeIterable(r)){let f=Object.create(null),h,b;for(let m of r){if(!F.isArray(m))throw new TypeError("Object iterator must return a key-value pair");b=m[0],F.hasOwnProp(f,b)?(h=f[b],f[b]=F.isArray(h)?[...h,m[1]]:[h,m[1]]):f[b]=m[1]}d(f,l)}else r!=null&&c(l,r,o);return this}get(r,l){if(r=Wo(r),r){let o=F.findKey(this,r);if(o){let s=this[o];if(!l)return s;if(l===!0)return I1(s);if(F.isFunction(l))return l.call(this,s,o);if(F.isRegExp(l))return l.exec(s);throw new TypeError("parser must be boolean|regexp|function")}}}has(r,l){if(r=Wo(r),r){let o=F.findKey(this,r);return!!(o&&this[o]!==void 0&&(!l||md(this,this[o],o,l)))}return!1}delete(r,l){let o=this,s=!1;function c(d){if(d=Wo(d),d){let f=F.findKey(o,d);f&&(!l||md(o,o[f],f,l))&&(delete o[f],s=!0)}}return F.isArray(r)?r.forEach(c):c(r),s}clear(r){let l=Object.keys(this),o=l.length,s=!1;for(;o--;){let c=l[o];(!r||md(this,this[c],c,r,!0))&&(delete this[c],s=!0)}return s}normalize(r){let l=this,o={};return F.forEach(this,(s,c)=>{let d=F.findKey(o,c);if(d){l[d]=_s(s),delete l[c];return}let f=r?W1(c):String(c).trim();f!==c&&delete l[c],l[f]=_s(s),o[f]=!0}),this}concat(...r){return this.constructor.concat(this,...r)}toJSON(r){let l=Object.create(null);return F.forEach(this,(o,s)=>{o!=null&&o!==!1&&(l[s]=r&&F.isArray(o)?o.join(", "):o)}),l}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([r,l])=>r+": "+l).join(`
`)}getSetCookie(){let r=this.get("set-cookie");return F.isArray(r)?r:r==null||r===!1?[]:[r]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(r){return r instanceof this?r:new this(r)}static parseParameters(r){return $1(r)}static concat(r,...l){let o=new this(r);return l.forEach(s=>o.set(s)),o}static accessor(r){let l=(this[hg]=this[hg]={accessors:{}}).accessors,o=this.prototype;function s(c){let d=Wo(c);l[d]||(H1(o,c),l[d]=!0)}return F.isArray(r)?r.forEach(s):s(r),this}};Js.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);F.reduceDescriptors(Js.prototype,({value:r},l)=>{let o=l[0].toUpperCase()+l.slice(1);return{get:()=>r,set(s){this[o]=s}}});F.freezeMethods(Js);var gr=Js,Is="[REDACTED ****]";function V1(r){if(F.hasOwnProp(r,"toJSON"))return!0;let l=Object.getPrototypeOf(r);for(;l&&l!==Object.prototype;){if(F.hasOwnProp(l,"toJSON"))return!0;l=Object.getPrototypeOf(l)}return!1}function Q1(r,l){let o=new Set(l.map(d=>String(d).toLowerCase())),s=[],c=d=>{if(d===null||typeof d!="object"||F.isBuffer(d))return d;if(s.indexOf(d)!==-1)return;d instanceof gr&&(d=d.toJSON()),s.push(d);let f;if(F.isArray(d))f=[],d.forEach((h,b)=>{let m=c(h);F.isUndefined(m)||(f[b]=m)});else{if(!F.isPlainObject(d)&&V1(d))return s.pop(),d;f=Object.create(null);for(let[h,b]of Object.entries(d)){let m=o.has(h.toLowerCase())?Is:c(b);F.isUndefined(m)||(f[h]=m)}}return s.pop(),f};return c(r)}function mg(r){try{return String(r)}catch{return""}}function K1(r){return r.errors.map(l=>{try{return l&&l.message?mg(l.message):mg(l)}catch{return""}}).filter(Boolean).join("; ")||r.name||"AggregateError"}var Qt=class $0 extends Error{static from(l,o,s,c,d,f){let h=l.message;!h&&F.isArray(l.errors)&&l.errors.length&&(h=K1(l));let b=new $0(h,o||l.code,s,c,d);return Object.defineProperty(b,"cause",{__proto__:null,value:l,writable:!0,enumerable:!1,configurable:!0}),b.name=l.name,l.status!=null&&b.status==null&&(b.status=l.status),f&&Object.assign(b,f),b}constructor(l,o,s,c,d){super(l),Object.defineProperty(this,"message",{__proto__:null,value:l,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,o&&(this.code=o),s&&(this.config=s),c&&(this.request=c),d&&(this.response=d,this.status=d.status)}toJSON(){let l=this.config,o=l&&F.hasOwnProp(l,"redact")?l.redact:void 0,s=F.isArray(o)&&o.length>0?Q1(l,o):F.toJSONObject(l);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:s,code:this.code,status:this.status}}};Qt.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";Qt.ERR_BAD_OPTION="ERR_BAD_OPTION";Qt.ECONNABORTED="ECONNABORTED";Qt.ETIMEDOUT="ETIMEDOUT";Qt.ECONNREFUSED="ECONNREFUSED";Qt.ERR_NETWORK="ERR_NETWORK";Qt.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";Qt.ERR_DEPRECATED="ERR_DEPRECATED";Qt.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";Qt.ERR_BAD_REQUEST="ERR_BAD_REQUEST";Qt.ERR_CANCELED="ERR_CANCELED";Qt.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";Qt.ERR_INVALID_URL="ERR_INVALID_URL";Qt.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var de=Qt,G1=null,q0=100;function Td(r){return F.isPlainObject(r)||F.isArray(r)}function W0(r){return F.endsWith(r,"[]")?r.slice(0,-2):r}function gd(r,l,o){return r?r.concat(l).map(function(s,c){return s=W0(s),!o&&c?"["+s+"]":s}).join(o?".":""):l}function J1(r){return F.isArray(r)&&!r.some(Td)}var Y1=F.toFlatObject(F,{},null,function(r){return/^is[A-Z]/.test(r)});function Z1(r,l,o){if(!F.isObject(r))throw new TypeError("target must be an object");l=l||new FormData,o=F.toFlatObject(o,{metaTokens:!0,dots:!1,indexes:!1},!1,function(y,L){return!F.isUndefined(L[y])});let s=o.metaTokens,c=o.visitor||P,d=o.dots,f=o.indexes,h=o.Blob||typeof Blob<"u"&&Blob,b=o.maxDepth===void 0?q0:o.maxDepth,m=h&&F.isSpecCompliantForm(l),v=[];if(!F.isFunction(c))throw new TypeError("visitor must be a function");function w(y){if(y===null)return"";if(F.isDate(y))return y.toISOString();if(F.isBoolean(y))return y.toString();if(!m&&F.isBlob(y))throw new de("Blob is not supported. Use a Buffer instead.");if(F.isArrayBuffer(y)||F.isTypedArray(y)){if(m&&typeof h=="function")return new h([y]);throw new de("Blob is not supported. Use a Buffer instead.",de.ERR_NOT_SUPPORT)}return y}function k(y){if(y>b)throw new de("Object is too deeply nested ("+y+" levels). Max depth: "+b,de.ERR_FORM_DATA_DEPTH_EXCEEDED)}function A(y,L){if(b===1/0)return JSON.stringify(y);let V=[];return JSON.stringify(y,function(K,ae){if(!F.isObject(ae))return ae;for(;V.length&&V[V.length-1]!==this;)V.pop();return V.push(ae),k(L+V.length-1),ae})}function P(y,L,V){let K=y;if(F.isReactNative(l)&&F.isReactNativeBlob(y))return l.append(gd(V,L,d),w(y)),!1;if(y&&!V&&typeof y=="object"){if(F.endsWith(L,"{}"))L=s?L:L.slice(0,-2),y=A(y,1);else if(F.isArray(y)&&J1(y)||(F.isFileList(y)||F.endsWith(L,"[]"))&&(K=F.toArray(y)))return L=W0(L),K.forEach(function(ae,te){!(F.isUndefined(ae)||ae===null)&&l.append(f===!0?gd([L],te,d):f===null?L:L+"[]",w(ae))}),!1}return Td(y)?!0:(l.append(gd(V,L,d),w(y)),!1)}let C=Object.assign(Y1,{defaultVisitor:P,convertValue:w,isVisitable:Td});function T(y,L,V=0){if(!F.isUndefined(y)){if(k(V),v.indexOf(y)!==-1)throw new Error("Circular reference detected in "+L.join("."));v.push(y),F.forEach(y,function(K,ae){(!(F.isUndefined(K)||K===null)&&c.call(l,K,F.isString(ae)?ae.trim():ae,L,C))===!0&&T(K,L?L.concat(ae):[ae],V+1)}),v.pop()}}if(!F.isObject(r))throw new TypeError("data must be an object");return T(r),l}var Ys=Z1;function gg(r){let l={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(r).replace(/[!'()~]|%20/g,function(o){return l[o]})}function H0(r,l){this._pairs=[],r&&Ys(r,this,l)}var V0=H0.prototype;V0.append=function(r,l){this._pairs.push([r,l])};V0.toString=function(r){let l=r?o=>r.call(this,o,gg):gg;return this._pairs.map(function(o){return l(o[0])+"="+l(o[1])},"").join("&")};var Q0=H0;function X1(r){return encodeURIComponent(r).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function K0(r,l,o){if(!l)return r;r=r||"";let s=F.isFunction(o)?{serialize:o}:o,c=F.getSafeProp(s,"encode")||X1,d=F.getSafeProp(s,"serialize"),f;if(d?f=d(l,s):f=F.isURLSearchParams(l)?l.toString():new Q0(l,s).toString(c),f){let h=r.indexOf("#");h!==-1&&(r=r.slice(0,h)),r+=(r.indexOf("?")===-1?"?":"&")+f}return r}var e5=class{constructor(){this.handlers=[]}use(r,l,o){return this.handlers.push({fulfilled:r,rejected:l,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(r){this.handlers[r]&&(this.handlers[r]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(r){F.forEach(this.handlers,function(l){l!==null&&r(l)})}},vg=e5,Jd={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0},t5=typeof URLSearchParams<"u"?URLSearchParams:Q0,r5=typeof FormData<"u"?FormData:null,n5=typeof Blob<"u"?Blob:null,a5={isBrowser:!0,classes:{URLSearchParams:t5,FormData:r5,Blob:n5},protocols:["http","https","file","blob","url","data"]},G0={};yk(G0,{hasBrowserEnv:()=>Yd,hasStandardBrowserEnv:()=>l5,hasStandardBrowserWebWorkerEnv:()=>o5,navigator:()=>zd,origin:()=>i5});var Yd=typeof window<"u"&&typeof document<"u",zd=typeof navigator=="object"&&navigator||void 0,l5=Yd&&(!zd||["ReactNative","NativeScript","NS"].indexOf(zd.product)<0),o5=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",i5=Yd&&window.location.href||"http://localhost",It={...G0,...a5};function s5(r,l){return Ys(r,new It.classes.URLSearchParams,{visitor:function(o,s,c,d){return It.isNode&&F.isBuffer(o)?(this.append(s,o.toString("base64")),!1):d.defaultVisitor.apply(this,arguments)},...l})}var bg=q0;function J0(r){if(r>bg)throw new de("FormData field is too deeply nested ("+r+" levels). Max depth: "+bg,de.ERR_FORM_DATA_DEPTH_EXCEEDED)}function u5(r){let l=[],o=/[^.[\]]+|\[([^.[\]]*)]/g,s;for(;(s=o.exec(r))!==null;)J0(l.length),l.push(s[0]==="[]"?"":s[1]||s[0]);return l}function c5(r){let l={},o=Object.keys(r),s,c=o.length,d;for(s=0;s<c;s++)d=o[s],l[d]=r[d];return l}function d5(r){function l(o,s,c,d){J0(d);let f=o[d++];if(f==="__proto__")return!0;let h=Number.isFinite(+f),b=d>=o.length;return f=!f&&F.isArray(c)?c.length:f,b?(F.hasOwnProp(c,f)?c[f]=F.isArray(c[f])?c[f].concat(s):[c[f],s]:c[f]=s,!h):((!F.hasOwnProp(c,f)||!F.isObject(c[f]))&&(c[f]=[]),l(o,s,c[f],d)&&F.isArray(c[f])&&(c[f]=c5(c[f])),!h)}if(F.isFormData(r)&&F.isFunction(r.entries)){let o={};return F.forEachEntry(r,(s,c)=>{l(u5(s),c,o,0)}),o}return null}var Y0=d5,Dl=(r,l)=>r!=null&&F.hasOwnProp(r,l)?r[l]:void 0;function f5(r,l,o){if(F.isString(r))try{return(l||JSON.parse)(r),F.trim(r)}catch(s){if(s.name!=="SyntaxError")throw s}return(o||JSON.stringify)(r)}var Zd={transitional:Jd,adapter:["xhr","http","fetch"],transformRequest:[function(r,l){let o=l.getContentType()||"",s=o.indexOf("application/json")>-1,c=F.isObject(r);if(c&&F.isHTMLForm(r)&&(r=new FormData(r)),F.isFormData(r))return s?JSON.stringify(Y0(r)):r;if(F.isArrayBuffer(r)||F.isBuffer(r)||F.isStream(r)||F.isFile(r)||F.isBlob(r)||F.isReadableStream(r))return r;if(F.isArrayBufferView(r))return r.buffer;if(F.isURLSearchParams(r))return l.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),r.toString();let d;if(c){let f=Dl(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return s5(r,f).toString();if((d=F.isFileList(r))||o.indexOf("multipart/form-data")>-1){let h=Dl(this,"env"),b=h&&h.FormData;return Ys(d?{"files[]":r}:r,b&&new b,f)}}return c||s?(l.setContentType("application/json",!1),f5(r)):r}],transformResponse:[function(r){let l=Dl(this,"transitional")||Zd.transitional,o=l&&l.forcedJSONParsing,s=Dl(this,"responseType"),c=s==="json";if(F.isResponse(r)||F.isReadableStream(r))return r;if(r&&F.isString(r)&&(o&&!s||c)){let d=!(l&&l.silentJSONParsing)&&c;try{return JSON.parse(r,Dl(this,"parseReviver"))}catch(f){if(d)throw f.name==="SyntaxError"?de.from(f,de.ERR_BAD_RESPONSE,this,null,Dl(this,"response")):f}}return r}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:It.classes.FormData,Blob:It.classes.Blob},validateStatus:function(r){return r>=200&&r<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};F.forEach(["delete","get","head","post","put","patch","query"],r=>{Zd.headers[r]={}});var Xd=Zd;function vd(r,l){let o=this||Xd,s=l||o,c=gr.from(s.headers),d=s.data;return F.forEach(r,function(f){d=f.call(o,d,c.normalize(),l?l.status:void 0)}),c.normalize(),d}function Z0(r){return!!(r&&r.__CANCEL__)}var p5=class extends de{constructor(r,l,o){super(r??"canceled",de.ERR_CANCELED,l,o),this.name="CanceledError",this.__CANCEL__=!0}},ti=p5;function X0(r,l,o){let s=o.config.validateStatus;!o.status||!s||s(o.status)?r(o):l(new de("Request failed with status code "+o.status,o.status>=400&&o.status<500?de.ERR_BAD_REQUEST:de.ERR_BAD_RESPONSE,o.config,o.request,o))}function h5(r){let l=/^([-+\w]{1,25}):(?:\/\/)?/.exec(r);return l&&l[1]||""}function m5(r,l){r=r||10;let o=new Array(r),s=new Array(r),c=0,d=0,f;return l=l!==void 0?l:1e3,function(h){let b=Date.now(),m=s[d];f||(f=b),o[c]=h,s[c]=b;let v=d,w=0;for(;v!==c;)w+=o[v++],v=v%r;if(c=(c+1)%r,c===d&&(d=(d+1)%r),b-f<l)return;let k=m&&b-m;return k?Math.round(w*1e3/k):void 0}}var g5=m5;function v5(r,l){let o=0,s=1e3/l,c,d,f=(h,b=Date.now())=>{o=b,c=null,d&&(clearTimeout(d),d=null),r(...h)};return[(...h)=>{let b=Date.now(),m=b-o;m>=s?f(h,b):(c=h,d||(d=setTimeout(()=>{d=null,f(c)},s-m)))},()=>c&&f(c)]}var b5=v5,Ms=(r,l,o=3)=>{let s=0,c=g5(50,250);return b5(d=>{if(!d||typeof d.loaded!="number")return;let f=d.loaded,h=d.lengthComputable?d.total:void 0,b=Math.max(0,h!=null?Math.min(f,h):f),m=Math.max(0,b-s),v=c(m);s=Math.max(s,b);let w={loaded:b,total:h,progress:h?b/h:void 0,bytes:m,rate:v||void 0,estimated:v&&h?(h-b)/v:void 0,event:d,lengthComputable:h!=null,[l?"download":"upload"]:!0};r(w)},o)},yg=(r,l)=>{let o=r!=null;return[s=>l[0]({lengthComputable:o,total:r,loaded:s}),l[1]]},kg=(r,l=F.asap)=>(...o)=>l(()=>r(...o)),y5=It.hasStandardBrowserEnv?((r,l)=>o=>(o=new URL(o,It.origin),r.protocol===o.protocol&&r.host===o.host&&(l||r.port===o.port)))(new URL(It.origin),It.navigator&&/(msie|trident)/i.test(It.navigator.userAgent)):()=>!0,k5=It.hasStandardBrowserEnv?{write(r,l,o,s,c,d,f){if(typeof document>"u")return;let h=[`${r}=${encodeURIComponent(l)}`];F.isNumber(o)&&h.push(`expires=${new Date(o).toUTCString()}`),F.isString(s)&&h.push(`path=${s}`),F.isString(c)&&h.push(`domain=${c}`),d===!0&&h.push("secure"),F.isString(f)&&h.push(`SameSite=${f}`),document.cookie=h.join("; ")},read(r){if(typeof document>"u")return null;let l=document.cookie.split(";");for(let o=0;o<l.length;o++){let s=l[o].replace(/^\s+/,""),c=s.indexOf("=");if(c!==-1&&s.slice(0,c)===r)try{return decodeURIComponent(s.slice(c+1))}catch{return s.slice(c+1)}}return null},remove(r){this.write(r,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function w5(r){return typeof r!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(r)}function x5(r,l){if(!l)return r;let o=r.length;for(;o>0&&r.charCodeAt(o-1)===47;)o--;return r.slice(0,o)+"/"+l.replace(/^\/+/,"")}var E5=/^https?:(?!\/\/)/i,C5=/[\t\n\r]/g;function S5(r){let l=0;for(;l<r.length&&r.charCodeAt(l)<=32;)l++;return r.slice(l)}function F5(r){return S5(r).replace(C5,"")}function D5(r){return r&&r.replace(/(^|&)([^=&]*=)?[^&]+/g,(l,o,s="")=>`${o}${s}${Is}`)}function A5(r){let l=r.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Is}@`),o=l.indexOf("#"),s=(o===-1?l:l.slice(0,o)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Is}`);return o===-1?s:`${s}#${D5(l.slice(o+1))}`}function wg(r,l){if(typeof r=="string"){let o=F5(r);if(E5.test(o))throw new de(`Invalid URL ${JSON.stringify(A5(o))}: missing "//" after protocol`,de.ERR_INVALID_URL,l)}}function ev(r,l,o,s){wg(l,s);let c=!w5(l);return r&&(c||o===!1)?(wg(r,s),x5(r,l)):l}var xg=r=>r instanceof gr?{...r}:r,B5=r=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(r).concat(Object.getOwnPropertySymbols(r).filter(l=>Object.getOwnPropertyDescriptor(r,l).enumerable)):Object.keys(r);function Ra(r,l){r=r||{},l=l||{};let o=Object.create(null);Object.defineProperty(o,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function s(v,w,k,A){return F.isPlainObject(v)&&F.isPlainObject(w)?F.merge.call({caseless:A},v,w):F.isPlainObject(w)?F.merge({},w):F.isArray(w)?w.slice():w}function c(v,w,k,A){if(F.isUndefined(w)){if(!F.isUndefined(v))return s(void 0,v,k,A)}else return s(v,w,k,A)}function d(v,w){if(!F.isUndefined(w))return s(void 0,w)}function f(v,w){if(F.isUndefined(w)){if(!F.isUndefined(v))return s(void 0,v)}else return s(void 0,w)}function h(v){let w=F.hasOwnProp(l,"transitional")?l.transitional:void 0;if(!F.isUndefined(w))if(F.isPlainObject(w)){if(F.hasOwnProp(w,v))return w[v]}else return;let k=F.hasOwnProp(r,"transitional")?r.transitional:void 0;if(F.isPlainObject(k)&&F.hasOwnProp(k,v))return k[v]}function b(v,w,k){if(F.hasOwnProp(l,k))return s(v,w);if(F.hasOwnProp(r,k))return s(void 0,v)}let m={url:d,method:d,data:d,baseURL:f,transformRequest:f,transformResponse:f,paramsSerializer:f,timeout:f,timeoutMessage:f,withCredentials:f,withXSRFToken:f,adapter:f,responseType:f,xsrfCookieName:f,xsrfHeaderName:f,onUploadProgress:f,onDownloadProgress:f,decompress:f,maxContentLength:f,maxBodyLength:f,beforeRedirect:f,transport:f,httpAgent:f,httpsAgent:f,cancelToken:f,socketPath:f,allowedSocketPaths:f,responseEncoding:f,validateStatus:b,headers:(v,w,k)=>c(xg(v),xg(w),k,!0)};return F.forEach(B5({...r,...l}),function(v){if(v==="__proto__"||v==="constructor"||v==="prototype")return;let w=F.hasOwnProp(m,v)?m[v]:c,k=F.hasOwnProp(r,v)?r[v]:void 0,A=F.hasOwnProp(l,v)?l[v]:void 0,P=w(k,A,v);F.isUndefined(P)&&w!==b||(o[v]=P)}),F.hasOwnProp(l,"validateStatus")&&F.isUndefined(l.validateStatus)&&h("validateStatusUndefinedResolves")===!1&&(F.hasOwnProp(r,"validateStatus")?o.validateStatus=s(void 0,r.validateStatus):delete o.validateStatus),o}var _5=["content-type","content-length"];function N5(r,l,o){if(o!=="content-only"){r.set(l);return}Object.entries(l||{}).forEach(([s,c])=>{_5.includes(s.toLowerCase())&&r.set(s,c)})}var R5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(l,o)=>String.fromCharCode(parseInt(o,16)));function O5(r){let l=Ra({},r),o=k=>F.hasOwnProp(l,k)?l[k]:void 0,s=o("data"),c=o("withXSRFToken"),d=o("xsrfHeaderName"),f=o("xsrfCookieName"),h=o("headers"),b=o("auth"),m=o("baseURL"),v=o("allowAbsoluteUrls"),w=o("url");if(l.headers=h=gr.from(h),l.url=K0(ev(m,w,v,l),o("params"),o("paramsSerializer")),b){let k=F.getSafeProp(b,"username")||"",A=F.getSafeProp(b,"password")||"";try{h.set("Authorization","Basic "+btoa(k+":"+(A?R5(A):"")))}catch(P){throw de.from(P,de.ERR_BAD_OPTION_VALUE,r)}}if(F.isFormData(s)&&(It.hasStandardBrowserEnv||It.hasStandardBrowserWebWorkerEnv||F.isReactNative(s)?h.setContentType(void 0):F.isFunction(s.getHeaders)&&N5(h,s.getHeaders(),o("formDataHeaderPolicy"))),It.hasStandardBrowserEnv&&(F.isFunction(c)&&(c=c(l)),c===!0||c==null&&y5(l.url))){let k=d&&f&&k5.read(f);k&&h.set(d,k)}return l}var tv=O5,j5=typeof XMLHttpRequest<"u",T5=j5&&function(r){return new Promise(function(l,o){let s=tv(r),c=s.data,d=gr.from(s.headers).normalize(),{responseType:f,onUploadProgress:h,onDownloadProgress:b}=s,m,v,w,k,A;function P(){k&&k(),A&&A(),s.cancelToken&&s.cancelToken.unsubscribe(m),s.signal&&s.signal.removeEventListener("abort",m)}let C=new XMLHttpRequest;C.open(s.method.toUpperCase(),s.url,!0),C.timeout=s.timeout;function T(){if(!C)return;let L=gr.from("getAllResponseHeaders"in C&&C.getAllResponseHeaders()),V={data:!f||f==="text"||f==="json"?C.responseText:C.response,status:C.status,statusText:C.statusText,headers:L,config:r,request:C};X0(function(K){l(K),P()},function(K){o(K),P()},V),C=null}"onloadend"in C?C.onloadend=T:C.onreadystatechange=function(){!C||C.readyState!==4||C.status===0&&!(C.responseURL&&C.responseURL.startsWith("file:"))||setTimeout(T)},C.onabort=function(){C&&(o(new de("Request aborted",de.ECONNABORTED,r,C)),P(),C=null)},C.onerror=function(L){let V=L&&L.message?L.message:"Network Error",K=new de(V,de.ERR_NETWORK,r,C);K.event=L||null,o(K),P(),C=null},C.ontimeout=function(){let L=s.timeout?"timeout of "+s.timeout+"ms exceeded":"timeout exceeded",V=s.transitional||Jd;s.timeoutErrorMessage&&(L=s.timeoutErrorMessage),o(new de(L,V.clarifyTimeoutError?de.ETIMEDOUT:de.ECONNABORTED,r,C)),P(),C=null},c===void 0&&d.setContentType(null),"setRequestHeader"in C&&F.forEach(U0(d),function(L,V){C.setRequestHeader(V,L)}),F.isUndefined(s.withCredentials)||(C.withCredentials=!!s.withCredentials),f&&f!=="json"&&(C.responseType=s.responseType),b&&([w,A]=Ms(b,!0),C.addEventListener("progress",w)),h&&C.upload&&([v,k]=Ms(h),C.upload.addEventListener("progress",v),C.upload.addEventListener("loadend",k)),(s.cancelToken||s.signal)&&(m=L=>{C&&(o(!L||L.type?new ti(null,r,C):L),C.abort(),P(),C=null)},s.cancelToken&&s.cancelToken.subscribe(m),s.signal&&(s.signal.aborted?m():s.signal.addEventListener("abort",m)));let y=h5(s.url);if(y&&!It.protocols.includes(y)){o(new de("Unsupported protocol "+y+":",de.ERR_BAD_REQUEST,r)),P();return}C.send(c||null)})},z5=(r,l)=>{if(r=r?r.filter(Boolean):[],!l&&!r.length)return;let o=new AbortController,s=!1,c=function(b){if(!s){s=!0,f();let m=b instanceof Error?b:this.reason;o.abort(m instanceof de?m:new ti(m instanceof Error?m.message:m))}},d=l&&setTimeout(()=>{d=null,c(new de(`timeout of ${l}ms exceeded`,de.ETIMEDOUT))},l),f=()=>{r&&(d&&clearTimeout(d),d=null,r.forEach(b=>{b.unsubscribe?b.unsubscribe(c):b.removeEventListener("abort",c)}),r=null)};r.forEach(b=>{if(!s){if(b.aborted){c.call(b);return}b.addEventListener("abort",c,{once:!0})}});let{signal:h}=o;return h.unsubscribe=()=>F.asap(f),h},P5=z5,L5=function*(r,l){let o=r.byteLength;if(o<l){yield r;return}let s=0,c;for(;s<o;)c=s+l,yield r.slice(s,c),s=c},I5=async function*(r,l){for await(let o of M5(r))yield*L5(o,l)},M5=async function*(r){if(r[Symbol.asyncIterator]){yield*r;return}let l=r.getReader();try{for(;;){let{done:o,value:s}=await l.read();if(o)break;yield s}}finally{await l.cancel()}},Eg=(r,l,o,s)=>{let c=I5(r,l),d=0,f,h=b=>{f||(f=!0,s&&s(b))};return new ReadableStream({async pull(b){try{let{done:m,value:v}=await c.next();if(m){h(),b.close();return}let w=v.byteLength;if(o){let k=d+=w;o(k)}b.enqueue(new Uint8Array(v))}catch(m){throw h(m),m}},cancel(b){return h(b),c.return()}},{highWaterMark:2})},Cg=r=>r>=48&&r<=57||r>=65&&r<=70||r>=97&&r<=102,rv=(r,l,o)=>l+2<o&&Cg(r.charCodeAt(l+1))&&Cg(r.charCodeAt(l+2)),Sg=r=>r<=57?r-48:(r&223)-55,U5=r=>r>=65&&r<=90||r>=97&&r<=122||r>=48&&r<=57||r===43||r===47||r===45||r===95,$5=r=>r===9||r===10||r===12||r===13||r===32,q5=r=>{let l=Math.floor(r/4),o=r%4;return l*3+(o===2?1:o===3?2:0)},W5=r=>{let l=r.length,o=0;return l>0&&r.charCodeAt(l-1)===61&&(o++,l>1&&r.charCodeAt(l-2)===61&&o++),Math.floor((l-o)*3/4)},H5=r=>{let l=r.length,o=0,s=0,c=!1;for(let d=0;d<l;d++){let f=r.charCodeAt(d);if(f===37&&rv(r,d,l)&&(f=Sg(r.charCodeAt(d+1))*16+Sg(r.charCodeAt(d+2)),d+=2),!$5(f)){if(f===61){s++;continue}if(!U5(f)||s>0){c=!0;continue}o++}}return c||s>2||s>0&&(o+s)%4!==0||o%4===1?W5(r):q5(o)},V5=(r,l)=>{if(!r||typeof r!="string"||!r.startsWith("data:"))return 0;let o=r.indexOf(",");if(o<0)return 0;let s=r.slice(5,o),c=r.slice(o+1);if(/;base64/i.test(s))return l(c);let d=0;for(let f=0,h=c.length;f<h;f++){let b=c.charCodeAt(f);if(b===37&&rv(c,f,h))d+=1,f+=2;else if(b<128)d+=1;else if(b<2048)d+=2;else if(b>=55296&&b<=56319&&f+1<h){let m=c.charCodeAt(f+1);m>=56320&&m<=57343?(d+=4,f++):d+=3}else d+=3}return d};function Q5(r){let l=typeof r=="string"?r.indexOf("#"):-1;return V5(l===-1?r:r.slice(0,l),H5)}var ef="1.19.0",Fg=64*1024,{isFunction:Cs}=F,K5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(l,o)=>String.fromCharCode(parseInt(o,16))),Dg=r=>{if(!F.isString(r))return r;try{return decodeURIComponent(r)}catch{return r}},Ag=(r,...l)=>{try{return!!r(...l)}catch{return!1}},G5=r=>{let l=r.indexOf("://"),o=r;return l!==-1&&(o=o.slice(l+3)),o.includes("@")||o.includes(":")},J5=r=>{let l=F.global!==void 0&&F.global!==null?F.global:globalThis,{ReadableStream:o,TextEncoder:s}=l;r=F.merge.call({skipUndefined:!0},{Request:l.Request,Response:l.Response},r);let{fetch:c,Request:d,Response:f}=r,h=c?Cs(c):typeof fetch=="function",b=Cs(d),m=Cs(f);if(!h)return!1;let v=h&&Cs(o),w=h&&(typeof s=="function"?(y=>L=>y.encode(L))(new s):async y=>new Uint8Array(await new d(y).arrayBuffer())),k=b&&v&&Ag(()=>{let y=!1,L=new d(It.origin,{body:new o,method:"POST",get duplex(){return y=!0,"half"}}),V=L.headers.has("Content-Type");return L.body!=null&&L.body.cancel(),y&&!V}),A=m&&v&&Ag(()=>F.isReadableStream(new f("").body)),P={stream:A&&(y=>y.body)};h&&["text","arrayBuffer","blob","formData","stream"].forEach(y=>{!P[y]&&(P[y]=(L,V)=>{let K=L&&L[y];if(K)return K.call(L);throw new de(`Response type '${y}' is not supported`,de.ERR_NOT_SUPPORT,V)})});let C=async y=>{if(y==null)return 0;if(F.isBlob(y))return y.size;if(F.isSpecCompliantForm(y))return(await new d(It.origin,{method:"POST",body:y}).arrayBuffer()).byteLength;if(F.isArrayBufferView(y)||F.isArrayBuffer(y))return y.byteLength;if(F.isURLSearchParams(y)&&(y=y+""),F.isString(y))return(await w(y)).byteLength},T=async(y,L)=>F.toFiniteNumber(y.getContentLength())??C(L);return async y=>{let{url:L,method:V,data:K,signal:ae,cancelToken:te,timeout:G,onDownloadProgress:H,onUploadProgress:he,responseType:me,headers:Ce,withCredentials:Be="same-origin",fetchOptions:Y,maxContentLength:ke,maxBodyLength:fe}=tv(y),_=F.isNumber(ke)&&ke>-1,M=F.isNumber(fe)&&fe>-1,B=J=>F.hasOwnProp(y,J)?y[J]:void 0,ge=c||fetch;me=me?(me+"").toLowerCase():"text";let ve=P5([ae,te&&te.toAbortSignal()],G),se=null,x=ve&&ve.unsubscribe&&(()=>{ve.unsubscribe()}),j,q=null,ee=()=>new de("Request body larger than maxBodyLength limit",de.ERR_BAD_REQUEST,y,se);try{let J,Z=B("auth");if(Z){let X=F.getSafeProp(Z,"username")||"",nt=F.getSafeProp(Z,"password")||"";J={username:X,password:nt}}if(G5(L)){let X=new URL(L,It.origin);if(!J&&(X.username||X.password)){let nt=Dg(X.username),$e=Dg(X.password);J={username:nt,password:$e}}(X.username||X.password)&&(X.username="",X.password="",L=X.href)}if(J&&(Ce.delete("authorization"),Ce.set("Authorization","Basic "+btoa(K5((J.username||"")+":"+(J.password||""))))),_&&typeof L=="string"&&L.startsWith("data:")&&Q5(L)>ke)throw new de("maxContentLength size of "+ke+" exceeded",de.ERR_BAD_RESPONSE,y,se);if(M&&V!=="get"&&V!=="head"){let X=await C(K);if(typeof X=="number"&&isFinite(X)&&(j=X,X>fe))throw ee()}let xe=M&&(F.isReadableStream(K)||F.isStream(K)),ze=(X,nt,$e)=>Eg(X,Fg,yt=>{if(M&&yt>fe)throw q=ee();nt&&nt(yt)},$e);if(k&&V!=="get"&&V!=="head"&&(he||xe)){if(j=j??await T(Ce,K),j!==0||xe){let X=new d(L,{method:"POST",body:K,duplex:"half"}),nt;if(F.isFormData(K)&&(nt=X.headers.get("content-type"))&&Ce.setContentType(nt),X.body){let[$e,yt]=he&&yg(j,Ms(kg(he)))||[];K=ze(X.body,$e,yt)}}}else if(xe&&!b&&v&&V!=="get"&&V!=="head")K=ze(K);else if(xe&&b&&!k&&V!=="get"&&V!=="head")throw new de("Stream request bodies are not supported by the current fetch implementation",de.ERR_NOT_SUPPORT,y,se);F.isString(Be)||(Be=Be?"include":"omit");let Ie=b&&"credentials"in d.prototype;if(F.isFormData(K)){let X=Ce.getContentType();X&&/^multipart\/form-data/i.test(X)&&!/boundary=/i.test(X)&&Ce.delete("content-type")}Ce.set("User-Agent","axios/"+ef,!1);let tt={...Y,signal:ve,method:V.toUpperCase(),headers:U0(Ce.normalize()),body:K,duplex:"half",credentials:Ie?Be:void 0};se=b&&new d(L,tt);let rt=await(b?ge(se,Y):ge(L,tt)),st=gr.from(rt.headers);if(_){let X=F.toFiniteNumber(st.getContentLength());if(X!=null&&X>ke)throw new de("maxContentLength size of "+ke+" exceeded",de.ERR_BAD_RESPONSE,y,se)}let ft=A&&(me==="stream"||me==="response");if(A&&rt.body&&(H||_||ft&&x)){let X={};["status","statusText","headers"].forEach(Ar=>{X[Ar]=rt[Ar]});let nt=F.toFiniteNumber(st.getContentLength()),[$e,yt]=H&&yg(nt,Ms(kg(H),!0))||[],En=0,Hr=Ar=>{if(_&&(En=Ar,En>ke))throw new de("maxContentLength size of "+ke+" exceeded",de.ERR_BAD_RESPONSE,y,se);$e&&$e(Ar)};rt=new f(Eg(rt.body,Fg,Hr,()=>{yt&&yt(),x&&x()}),X)}me=me||"text";let He=await P[F.findKey(P,me)||"text"](rt,y);if(_&&!A&&!ft){let X;if(He!=null&&(typeof He.byteLength=="number"?X=He.byteLength:typeof He.size=="number"?X=He.size:typeof He=="string"&&(X=typeof s=="function"?new s().encode(He).byteLength:He.length)),typeof X=="number"&&X>ke)throw new de("maxContentLength size of "+ke+" exceeded",de.ERR_BAD_RESPONSE,y,se)}return!ft&&x&&x(),await new Promise((X,nt)=>{X0(X,nt,{data:He,headers:gr.from(rt.headers),status:rt.status,statusText:rt.statusText,config:y,request:se})})}catch(J){if(x&&x(),ve&&ve.aborted&&ve.reason instanceof de){let Z=ve.reason;throw Z.config=y,se&&(Z.request=se),J!==Z&&Object.defineProperty(Z,"cause",{__proto__:null,value:J,writable:!0,enumerable:!1,configurable:!0}),Z}if(q)throw se&&!q.request&&(q.request=se),q;if(J instanceof de)throw se&&!J.request&&(J.request=se),J;if(J&&J.name==="TypeError"&&/Load failed|fetch/i.test(J.message)){let Z=new de("Network Error",de.ERR_NETWORK,y,se,J&&J.response);throw Object.defineProperty(Z,"cause",{__proto__:null,value:J.cause||J,writable:!0,enumerable:!1,configurable:!0}),Z}throw de.from(J,J&&J.code,y,se,J&&J.response)}}},Y5=new Map,nv=r=>{let l=r&&r.env||{},{fetch:o,Request:s,Response:c}=l,d=[s,c,o],f=d.length,h=f,b,m,v=Y5;for(;h--;)b=d[h],m=v.get(b),m===void 0&&v.set(b,m=h?new Map:J5(l)),v=m;return m};nv();var tf={http:G1,xhr:T5,fetch:{get:nv}};F.forEach(tf,(r,l)=>{if(r){try{Object.defineProperty(r,"name",{__proto__:null,value:l})}catch{}Object.defineProperty(r,"adapterName",{__proto__:null,value:l})}});var Bg=r=>`- ${r}`,Z5=r=>F.isFunction(r)||r===null||r===!1;function X5(r,l){r=F.isArray(r)?r:[r];let{length:o}=r,s,c,d={};for(let f=0;f<o;f++){s=r[f];let h;if(c=s,!Z5(s)&&(c=tf[(h=String(s)).toLowerCase()],c===void 0))throw new de(`Unknown adapter '${h}'`);if(c&&(F.isFunction(c)||(c=c.get(l))))break;d[h||"#"+f]=c}if(!c){let f=Object.entries(d).map(([b,m])=>`adapter ${b} `+(m===!1?"is not supported by the environment":"is not available in the build")),h=o?f.length>1?`since :
`+f.map(Bg).join(`
`):" "+Bg(f[0]):"as no adapter specified";throw new de("There is no suitable adapter to dispatch the request "+h,de.ERR_NOT_SUPPORT)}return c}var av={getAdapter:X5,adapters:tf};function bd(r){if(r.cancelToken&&r.cancelToken.throwIfRequested(),r.signal&&r.signal.aborted)throw new ti(null,r)}function yd(r){return bd(r),r.headers=gr.from(r.headers),r.data=vd.call(r,r.transformRequest),["post","put","patch"].indexOf(r.method)!==-1&&r.headers.setContentType("application/x-www-form-urlencoded",!1),av.getAdapter(r.adapter||Xd.adapter,r)(r).then(function(l){bd(r),r.response=l;try{l.data=vd.call(r,r.transformResponse,l)}finally{delete r.response}return l.headers=gr.from(l.headers),l},function(l){if(!Z0(l)&&(bd(r),l&&l.response)){r.response=l.response;try{l.response.data=vd.call(r,r.transformResponse,l.response)}finally{delete r.response}l.response.headers=gr.from(l.response.headers)}return Promise.reject(l)})}var Zs={};["object","boolean","number","function","string","symbol"].forEach((r,l)=>{Zs[r]=function(o){return typeof o===r||"a"+(l<1?"n ":" ")+r}});var _g={};Zs.transitional=function(r,l,o){function s(c,d){return"[Axios v"+ef+"] Transitional option '"+c+"'"+d+(o?". "+o:"")}return(c,d,f)=>{if(r===!1)throw new de(s(d," has been removed"+(l?" in "+l:"")),de.ERR_DEPRECATED);return l&&!_g[d]&&(_g[d]=!0,console.warn(s(d," has been deprecated since v"+l+" and will be removed in the near future"))),r?r(c,d,f):!0}};Zs.spelling=function(r){return(l,o)=>(console.warn(`${o} is likely a misspelling of ${r}`),!0)};function ex(r,l,o){if(typeof r!="object"||r===null)throw new de("options must be an object",de.ERR_BAD_OPTION_VALUE);let s=Object.keys(r),c=s.length;for(;c-- >0;){let d=s[c],f=Object.prototype.hasOwnProperty.call(l,d)?l[d]:void 0;if(f){let h=r[d],b=h===void 0||f(h,d,r);if(b!==!0)throw new de("option "+d+" must be "+b,de.ERR_BAD_OPTION_VALUE);continue}if(o!==!0)throw new de("Unknown option "+d,de.ERR_BAD_OPTION)}}var Ns={assertOptions:ex,validators:Zs},Ut=Ns.validators,Us=class{constructor(r){this.defaults=r||{},this.interceptors={request:new vg,response:new vg}}async request(r,l){try{return await this._request(r,l)}catch(o){if(o instanceof Error){let s={};Error.captureStackTrace?Error.captureStackTrace(s):s=new Error;let c=(()=>{if(!s.stack)return"";let d=s.stack.indexOf(`
`);return d===-1?"":s.stack.slice(d+1)})();try{if(!o.stack)o.stack=c;else if(c){let d=c.indexOf(`
`),f=d===-1?-1:c.indexOf(`
`,d+1),h=f===-1?"":c.slice(f+1);String(o.stack).endsWith(h)||(o.stack+=`
`+c)}}catch{}}throw o}}_request(r,l){typeof r=="string"?(l=l||{},l.url=r):l=r||{},l=Ra(this.defaults,l);let{transitional:o,paramsSerializer:s,headers:c}=l;o!==void 0&&Ns.assertOptions(o,{silentJSONParsing:Ut.transitional(Ut.boolean),forcedJSONParsing:Ut.transitional(Ut.boolean),clarifyTimeoutError:Ut.transitional(Ut.boolean),legacyInterceptorReqResOrdering:Ut.transitional(Ut.boolean),advertiseZstdAcceptEncoding:Ut.transitional(Ut.boolean),validateStatusUndefinedResolves:Ut.transitional(Ut.boolean)},!1),s!=null&&(F.isFunction(s)?l.paramsSerializer={serialize:s}:Ns.assertOptions(s,{encode:Ut.function,serialize:Ut.function},!0)),l.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?l.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:l.allowAbsoluteUrls=!0),Ns.assertOptions(l,{baseUrl:Ut.spelling("baseURL"),withXsrfToken:Ut.spelling("withXSRFToken")},!0),l.method=(l.method||this.defaults.method||"get").toLowerCase();let d=c&&F.merge(c.common,c[l.method]);c&&F.forEach(["delete","get","head","post","put","patch","query","common"],A=>{delete c[A]}),l.headers=gr.concat(d,c);let f=[],h=!0;this.interceptors.request.forEach(function(A){if(typeof A.runWhen=="function"&&A.runWhen(l)===!1)return;h=h&&A.synchronous;let P=l.transitional||Jd;P&&P.legacyInterceptorReqResOrdering?f.unshift(A.fulfilled,A.rejected):f.push(A.fulfilled,A.rejected)});let b=[];this.interceptors.response.forEach(function(A){b.push(A.fulfilled,A.rejected)});let m,v=0,w;if(!h){let A=[yd.bind(this),void 0];for(A.unshift(...f),A.push(...b),w=A.length,m=Promise.resolve(l);v<w;)m=m.then(A[v++],A[v++]);return m}w=f.length;let k=l;for(;v<w;){let A=f[v++],P=f[v++];try{k=A?A(k):k}catch(C){if(!P){m=Promise.reject(C);break}try{let T=P.call(this,C);F.isThenable(T)&&(m=Promise.resolve(T).then(()=>yd.call(this,k)))}catch(T){m=Promise.reject(T)}break}}if(!m)try{m=yd.call(this,k)}catch(A){m=Promise.reject(A)}for(v=0,w=b.length;v<w;)m=m.then(b[v++],b[v++]);return m}getUri(r){r=Ra(this.defaults,r);let l=ev(r.baseURL,r.url,r.allowAbsoluteUrls,r);return K0(l,r.params,r.paramsSerializer)}};F.forEach(["delete","get","head","options"],function(r){Us.prototype[r]=function(l,o){return this.request(Ra(o||{},{method:r,url:l,data:o&&F.hasOwnProp(o,"data")?o.data:void 0}))}});F.forEach(["post","put","patch","query"],function(r){function l(o){return function(s,c,d){return this.request(Ra(d||{},{method:r,headers:o?{"Content-Type":"multipart/form-data"}:{},url:s,data:c}))}}Us.prototype[r]=l(),r!=="query"&&(Us.prototype[r+"Form"]=l(!0))});var Rs=Us,tx=class lv{constructor(l){if(typeof l!="function")throw new TypeError("executor must be a function.");let o;this.promise=new Promise(function(c){o=c});let s=this;this.promise.then(c=>{if(!s._listeners)return;let d=s._listeners.length;for(;d-- >0;)s._listeners[d](c);s._listeners=null}),this.promise.then=c=>{let d,f=new Promise(h=>{s.subscribe(h),d=h}).then(c);return f.cancel=function(){s.unsubscribe(d)},f},l(function(c,d,f){s.reason||(s.reason=new ti(c,d,f),o(s.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(l){if(this.reason){l(this.reason);return}this._listeners?this._listeners.push(l):this._listeners=[l]}unsubscribe(l){if(!this._listeners)return;let o=this._listeners.indexOf(l);o!==-1&&this._listeners.splice(o,1)}toAbortSignal(){let l=new AbortController,o=s=>{l.abort(s)};return this.subscribe(o),l.signal.unsubscribe=()=>this.unsubscribe(o),l.signal}static source(){let l;return{token:new lv(function(o){l=o}),cancel:l}}},rx=tx;function nx(r){return function(l){return r.apply(null,l)}}function ax(r){return F.isObject(r)&&r.isAxiosError===!0}var Pd={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(Pd).forEach(([r,l])=>{Pd[l]=r});var lx=Pd;function ov(r){let l=new Rs(r),o=R0(Rs.prototype.request,l);return F.extend(o,Rs.prototype,l,{allOwnKeys:!0}),F.extend(o,l,null,{allOwnKeys:!0}),o.create=function(s){return ov(Ra(r,s))},o}var St=ov(Xd);St.Axios=Rs;St.CanceledError=ti;St.CancelToken=rx;St.isCancel=Z0;St.VERSION=ef;St.toFormData=Ys;St.AxiosError=de;St.Cancel=St.CanceledError;St.all=function(r){return Promise.all(r)};St.spread=nx;St.isAxiosError=ax;St.mergeConfig=Ra;St.AxiosHeaders=gr;St.formToJSON=r=>Y0(F.isHTMLForm(r)?new FormData(r):r);St.getAdapter=av.getAdapter;St.HttpStatusCode=lx;St.default=St;var iv=St,{Axios:QE,AxiosError:KE,CanceledError:GE,isCancel:JE,CancelToken:YE,VERSION:ZE,all:XE,Cancel:e7,isAxiosError:t7,spread:r7,toFormData:n7,AxiosHeaders:a7,HttpStatusCode:l7,formToJSON:o7,getAdapter:i7,mergeConfig:s7,create:u7}=iv,la=iv.create({baseURL:"/",withCredentials:!0,timeout:2e4});la.interceptors.request.use(r=>{let l=new URL(r.url??"",window.location.origin);if(l.origin!==window.location.origin||!l.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("盘点接口地址无效");return r});la.interceptors.response.use(r=>r,r=>{var l,o,s,c;return(((l=r==null?void 0:r.response)==null?void 0:l.status)===401||((o=r==null?void 0:r.response)==null?void 0:o.status)===403&&((s=r==null?void 0:r.config)==null?void 0:s.method)==="get")&&(String((c=r==null?void 0:r.config)==null?void 0:c.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:r.response.status}))),Promise.reject(r)});function Ml(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let r=crypto.getRandomValues(new Uint8Array(16));r[6]=r[6]&15|64,r[8]=r[8]&63|128;let l=Array.from(r,o=>o.toString(16).padStart(2,"0")).join("");return[l.slice(0,8),l.slice(8,12),l.slice(12,16),l.slice(16,20),l.slice(20)].join("-")}var ox=["A楼","B楼","C楼","D楼","E楼","H楼"],Xs=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],eu=["电气","暖通","弱电","消防","EHS","土建"];function ix(r){let l=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[],o=s=>({安全:"EHS",安全与环境:"EHS",供配电:"电气"})[s]||s;return eu.filter(s=>l.some(c=>typeof c=="string"&&o(c.trim().toUpperCase())===s))}function sv(r){return r==="building_admin"||r==="professional_engineer"?Xs:r==="inventory_admin"||r==="purchase_applicant"?ox:null}function sx(r,l,o){let s=sv(r);return s?s.includes(l)?o===void 0?!0:Array.isArray(o)&&o.length>0&&o.length<=s.length&&o[0]===l&&new Set(o).size===o.length&&o.every(c=>s.includes(c)):!1:o===void 0&&l===null}var ux=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],uv="/risk-inspection-dashboard/cross",cx=[{path:"/nantong-base",label:"基地门户",group:"platform"},{path:"/operations-architecture",label:"业务架构",group:"platform"},{path:"/today-focus-checklist",label:"今日重点",group:"operations"},{path:"/today-operations-panorama",label:"今日航图",group:"operations"},{path:"/monthly-operations",label:"智舱月览",group:"operations"},{path:"/campus-operations-dashboard",label:"主变运行",group:"operations"},{path:"/monthly-schedule",label:"排班中心",group:"people"},{path:"/organization",label:"组织架构",group:"people"},{path:"/training-certification-management",label:"培训持证",group:"people"},{path:"/construction-management",label:"施工管理",group:"safety"},{path:"/risk-inspection-dashboard",label:"风险排查",group:"safety"},{path:uv,label:"交叉互查互纠",group:"safety"},{path:"/quality-assessment",label:"质量评估",group:"safety"},{path:"/monthly-alarm-overview",label:"月度告警总览",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"孪生图谱",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"设备生命周期",group:"equipment"},{path:"/equipment-ledger-management",label:"设备台账管理",group:"equipment"},{path:"/threshold-management",label:"阈值管理",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"设备轮巡",group:"equipment"},{path:"/purchase-inventory-management",label:"采购管理",group:"supply"},{path:"/inventory-management",label:"库存管理",group:"supply"},{path:"/operations-tools-management",label:"运维工具管理",group:"supply"},{path:"/contract-management",label:"合同管理",group:"supply"},{path:"/operations-kb",label:"运维知识库",group:"knowledge"},{path:"/file-publication",label:"文件发布",group:"knowledge"},{path:"/meeting-management",label:"议事航迹",group:"knowledge"},{path:"/system-monthly-report",label:"体系月报",group:"knowledge"},{path:"/ali-monthly-report",label:"月度报告",group:"knowledge"},{path:"/mbti-assessment",label:"性格测评",group:"people"}],$s="/exhaust-valve-map",Ld=cx.map(r=>r.path),Ng=new Set([...Ld,$s]);function Id(r){return Array.isArray(r)&&r.length<=Ng.size&&r.every(l=>typeof l=="string"&&Ng.has(l))&&new Set(r).size===r.length}function dx(r){return String(r||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var fx="/purchase-inventory-management";function px(r){return r==="/purchase-inventory-management/apply/new"}var hx=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),Rg=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),mx="/monthly-schedule",cv=[mx,"/today-operations-panorama",uv],gx="/construction-management",Al="/contract-management",Og="/inventory-management",jg="/operations-tools-management";function dv(r,l){let o=dx(l);if(o===$s||o.startsWith($s+"/"))return!1;if(r==="site_member")return cv.some(d=>o===d||o.startsWith(`${d}/`))||dv("guest",l);if(r==="admin")return!0;if(r==="guest"&&o.startsWith("/monthly-schedule/")||r==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(d=>o===d||o.startsWith(`${d}/`))||o==="/system-configuration"||o.startsWith("/system-configuration/"))return!1;if(r==="professional_admin"||r==="professional_engineer")return Rg.has(o)||[...hx].some(d=>o===d||o.startsWith(`${d}/`));if(o===gx)return r!=="guest";let s=Rg.has(o),c=o===fx||px(o);return r==="editor"?!(o===Al||o.startsWith(`${Al}/`)):r==="inventory_admin"?s||o===Og||o===jg:r==="building_admin"?s||o===Og||o===jg||o==="/equipment-ledger-management"||o==="/equipment-lifecycle-dashboard"||c||o==="/training-certification-management"||o==="/risk-inspection-dashboard"||o==="/quality-assessment"||o==="/monthly-alarm-overview":r==="purchase_admin"?s||c||o===Al||o.startsWith(`${Al}/`):r==="purchase_applicant"?s||c:r==="duty_editor"?s:r==="supply_chain_admin"?s||c||o===Al||o.startsWith(`${Al}/`):s}function fv(r,l){return r==="site_member"&&(l==null?void 0:l.site_member)===void 0?[...new Set([...fv("guest",l),...cv])]:r==="admin"?[...Ld]:((l==null?void 0:l[r])??Ld.filter(o=>dv(r,o))).filter(o=>o!==$s)}var Bl=["read","export","refresh"],Fr=["read","create","update","delete","export","refresh"],rf=[{id:"knowledge",label:"运维知识库",page:"/operations-kb",scoped:!1,actions:Fr},{id:"file_publication",label:"文件发布",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"文件发布 · 多维表记录",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"议事航迹",page:"/meeting-management",scoped:!1,actions:[...Fr,"notify"]},{id:"system_reports",label:"体系月报",page:"/system-monthly-report",scoped:!1,actions:[...Fr,"approve"]},{id:"monthly_reports",label:"月度报告",page:"/ali-monthly-report",scoped:!1,actions:[...Fr,"notify"]},{id:"risk",label:"风险排查",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"质量评估",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"月度告警",page:"/monthly-alarm-overview",scoped:!0,actions:Bl},{id:"equipment_ledger",label:"设备台账",page:"/equipment-ledger-management",scoped:!0,actions:[...Bl,"update"]},{id:"equipment_lifecycle",label:"设备全生命周期",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:Bl},{id:"thresholds",label:"阈值管理",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"巡检管理",page:"/equipment-patrol-dashboard",scoped:!0,actions:Bl},{id:"exhaust_valves",label:"排气阀定位",page:"/exhaust-valve-map",scoped:!0,actions:Bl},{id:"purchase",label:"采购管理",page:"/purchase-inventory-management",scoped:!0,actions:[...Fr,"approve","order","receive","notify"]},{id:"inventory",label:"库存与出入库",page:"/inventory-management",scoped:!0,actions:[...Fr,"borrow","confirm","notify"]},{id:"stocktake",label:"库存盘点",page:"/inventory-management",scoped:!0,actions:[...Fr,"confirm"]},{id:"tools",label:"运维工具",page:"/operations-tools-management",scoped:!0,actions:Bl},{id:"contracts",label:"合同管理",page:"/contract-management",scoped:!0,actions:[...Fr,"confirm","notify"]},{id:"base_portal",label:"基地门户",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"业务架构",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"重点事项与日历",page:"/today-focus-checklist",scoped:!1,actions:Fr},{id:"today_operations",label:"今日航图",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"告警人工核对",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"智舱月览",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"主变运行",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"排班总览",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"排班与人员调整",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"人员排班明细",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"非值班人员排班",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"排班核查与修复",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"请休假申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"加班申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"考勤与工时",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"人员工时与休假分析",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"变更与演练记录",page:"/monthly-schedule",scoped:!1,actions:Fr},{id:"change_requests",label:"变更申请",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"变更记录附件",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"异常事项跟进",page:"/monthly-schedule",scoped:!1,actions:Fr},{id:"organization",label:"组织与人员资料",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"组织人员详细档案",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"排班人员详细资料",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"培训管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"持证管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"施工项目与跟进",page:"/construction-management",scoped:!1,actions:[...Fr,"confirm"]},{id:"personality",label:"性格测评",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"孪生图谱入口",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function na(r){return rf.find(l=>l.id===r)}function Md(r,l){return r===null||Array.isArray(r)&&r.length>0&&r.length<=l.length&&r.every(o=>typeof o=="string"&&l.includes(o))&&new Set(r).size===r.length}function tu(r){if(!Array.isArray(r)||r.length>100)return!1;let l=new Set;return r.every(o=>{if(!o||typeof o!="object"||Array.isArray(o)||Object.keys(o).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof o.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(o.id)||l.has(o.id)||!["allow","deny"].includes(o.effect))return!1;l.add(o.id);let s=rf.find(c=>c.id===o.module);return!!s&&Array.isArray(o.actions)&&o.actions.length>0&&o.actions.length<=s.actions.length&&o.actions.every(c=>typeof c=="string"&&s.actions.includes(c))&&new Set(o.actions).size===o.actions.length&&Md(o.buildings,Xs)&&Md(o.specialties,eu)&&(s.scoped||o.buildings===null&&o.specialties===null)})}function aa(r){let l=(Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[]).map(o=>typeof o=="string"?o.trim().replace(/^([abcdeh])楼$/i,(s,c)=>`${c.toUpperCase()}楼`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110站"):"");return l.length&&l.every(o=>Xs.includes(o))?[...new Set(l)]:[]}function Oa(r){let l=ix(r),o=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[];return l.length&&l.length===o.length?l:[]}function zl(r,l){if(r.module!==l.module||!r.actions.includes(l.action))return!1;let o=aa(l.building),s=Oa(l.specialty);return(r.buildings===null||o.length>0&&o.every(c=>r.buildings.includes(c)))&&(r.specialties===null||s.length>0&&s.every(c=>r.specialties.includes(c)))}function nf(r,l){if(r.effect!=="deny"||r.module!==l.module||!r.actions.includes(l.action))return!1;let o=aa(l.building),s=Oa(l.specialty);return(r.buildings===null||!o.length||o.some(c=>r.buildings.includes(c)))&&(r.specialties===null||!s.length||s.some(c=>r.specialties.includes(c)))}function Jo(r,l){if(r.role==="admin")return!0;if(l.module==="file_publication_table")return!1;if(l.module==="file_publication")return l.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(r.role);if(l.module==="organization_profile")return r.role==="editor";if(l.module==="personnel_time_insights")return!1;if(l.module==="personnel_profile")return["editor","duty_editor"].includes(r.role);if(l.module==="change_requests")return l.action==="create"&&r.role!=="site_member";if(l.module==="personality"&&l.action==="create")return r.role!=="site_member";if(l.module==="change_documents")return["editor","duty_editor"].includes(r.role);if(l.module==="change_management"&&l.action==="delete")return["editor","duty_editor"].includes(r.role);if(l.module==="personnel_schedule")return l.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(l.module==="non_duty_schedule")return r.role==="editor"||l.action==="read"&&r.role==="site_member";if(l.module==="schedule_diagnostics")return r.role==="editor";if(l.module==="attendance")return l.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(l.module==="schedule_assignments"&&l.action==="read")return["editor","duty_editor","site_member"].includes(r.role);let o=na(l.module);if(!o)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(l.module))return l.action==="read"?fv(r.role).includes(o.page):l.action==="create"&&["leave_requests","overtime_requests"].includes(l.module)?!0:l.module==="construction"?r.role==="construction_admin"||r.role==="editor"&&l.action!=="delete":["editor","duty_editor"].includes(r.role)&&!["delete","approve"].includes(l.action);if(r.role==="professional_admin"||r.role==="professional_engineer"){if(!o.scoped)return!0;let c=Oa(l.specialty);if(!c.length||!c.every(f=>{var h;return(h=r.specialties)==null?void 0:h.includes(f)}))return!1;if(r.role==="professional_admin")return!0;let d=aa(l.building);return!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}let s=["purchase","inventory","stocktake","contracts","tools"].includes(l.module);if(r.role==="editor")return l.module!=="contracts"&&(l.module==="purchase"&&l.action==="delete"||!["delete","approve","order"].includes(l.action));if(["purchase_admin","supply_chain_admin"].includes(r.role))return s;if(["building_admin","inventory_admin","purchase_applicant"].includes(r.role)){if(r.role==="purchase_applicant"&&["approve","notify","refresh"].includes(l.action))return!1;let c=r.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:r.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],d=aa(l.building);return c.includes(l.module)&&!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}return!1}function vx(r,l){return af(r,l,!1)}function bx(r){let l=structuredClone({role:r.role,purchaseBuilding:r.purchaseBuilding,buildings:r.buildings,specialties:r.specialties,personalRules:r.personalRules,effectiveAuthorization:r.effectiveAuthorization,permissionContext:r.permissionContext}),o=(l.personalRules===void 0||tu(l.personalRules))&&(!l.effectiveAuthorization||lf(l.effectiveAuthorization,l.role==="admin"));return s=>o?af(l,s,!0):{allowed:!1,source:"none"}}function af(r,l,o){let s=rf.find(m=>m.id===l.module);if(!s||!s.actions.includes(l.action)||!o&&r.personalRules!==void 0&&!tu(r.personalRules))return{allowed:!1,source:"none"};if(l.module==="inventory"&&l.action==="borrow"){let m=r.effectiveAuthorization;if(m&&!o&&!lf(m,r.role==="admin"))return{allowed:!1,source:"none"};let v=(m?[...m.overrides.rules,...m.baseline.rules,...(m.baseline.grantSnapshots||[]).flatMap(A=>[...A.baseline.rules,...A.overrides.rules,...(A.overrideLayers||[]).flatMap(P=>P.rules)])]:r.personalRules||[]).filter(A=>A.module==="inventory"&&A.actions.includes("borrow")),w=aa(l.building),k=Oa(l.specialty);if(v.length&&w.length&&k.length&&w.length*k.length>1){let A=w.flatMap(P=>k.map(C=>af(r,{...l,building:P,specialty:C},!0)));return A.find(P=>!P.allowed)||A[0]}v.some(A=>zl(A,l)||nf(A,l))||(l={...l,action:"create"})}if(r.effectiveAuthorization)return yx(r,l,o);let c=r.personalRules||[],d=c.filter(m=>zl(m,l)),f=aa(l.building),h=Oa(l.specialty);if(s.scoped&&c.some(m=>m.module===l.module&&m.actions.includes(l.action)&&(m.buildings!==null&&!f.length||m.specialties!==null&&!h.length)))return{allowed:!1,source:"none"};let b=s.scoped&&f.length&&h.length?f.flatMap(m=>h.map(v=>({...l,building:m,specialty:v}))):[l];return b.some(m=>c.some(v=>v.effect==="deny"&&zl(v,m)))?{allowed:!1,source:"deny"}:b.every(m=>Jo(r,m)||c.some(v=>v.effect==="allow"&&zl(v,m)))?{allowed:!0,source:d.some(m=>m.effect==="allow")||!Jo(r,l)?"allow":"role"}:{allowed:!1,source:"none"}}function yx(r,l,o=!1){let s=r.effectiveAuthorization,c=na(l.module);if(!o&&!lf(s,r.role==="admin"))return{allowed:!1,source:"none"};if(r.role==="admin")return{allowed:!0,source:"role"};let d=aa(l.building),f=Oa(l.specialty),h=s.baseline.grantSnapshots||[],b=(c.scoped&&d.length&&f.length?d.flatMap(m=>f.map(v=>({...l,building:m,specialty:v}))):[l]).map(m=>{let v=zg(s.overrides,m,r,s.baseline);if(v)return v;let w=[Pg(s.baseline,r,m),...h.map(k=>{let A={...r,purchaseBuilding:k.scope.building,buildings:k.scope.buildings,specialties:k.scope.specialties};for(let P of[...k.overrideLayers||[]].reverse().concat([k.overrides])){let C=zg(P,m,A,k.baseline);if(C)return C}return Pg(k.baseline,A,m)})];return w.find(k=>k.allowed)||w.find(k=>k.source==="deny")||{allowed:!1,source:"none"}});return b.some(m=>!m.allowed)?{allowed:!1,source:b.some(m=>m.source==="deny")?"deny":"none"}:{allowed:!0,source:b.some(m=>m.source==="allow")?"allow":"role"}}function Tg(r,l){return!!r&&tu(r.rules)&&Id(r.pages)&&(r.nativeRole===null||ux.includes(r.nativeRole))&&(l||r.nativeRole!=="admin")}function kd(r){return!!r&&tu(r.rules)&&Id(r.allowPages)&&Id(r.denyPages)}function lf(r,l=!1){if(!r||!["follow","independent"].includes(r.mode)||!Tg(r.baseline,l)||!kd(r.overrides))return!1;let o=r.baseline.grantSnapshots;return o===void 0||Array.isArray(o)&&o.length<=8&&o.every(s=>{var c;return!!s&&Tg(s.baseline,l)&&!("grantSnapshots"in s.baseline)&&kd(s.overrides)&&(s.overrideLayers===void 0||Array.isArray(s.overrideLayers)&&s.overrideLayers.length<=8&&s.overrideLayers.every(kd))&&!!s.scope&&sx(s.baseline.nativeRole||"guest",s.scope.building,s.scope.buildings)&&(s.scope.specialties===void 0||Md(s.scope.specialties,eu))&&(!["professional_admin","professional_engineer"].includes(s.baseline.nativeRole||"")||!!((c=s.scope.specialties)!=null&&c.length))})}function pv(r,l,o){let s=na(o.module);return o.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(o.module)?r.nativeRole!==null&&Jo({...l,role:r.nativeRole},o):!s.scoped||o.module==="exhaust_valves"?!0:r.nativeRole===null?!1:hv(r,l,o)}function hv(r,l,o){if(r.nativeRole===null||!na(o.module).scoped)return!0;let s=l.buildings||(l.purchaseBuilding?[l.purchaseBuilding]:[]),c=aa(o.building),d=Oa(o.specialty);return(!sv(r.nativeRole)||c.length>0&&c.every(f=>s.includes(f)))&&(!["professional_admin","professional_engineer"].includes(r.nativeRole)||d.length>0&&d.every(f=>{var h;return(h=l.specialties)==null?void 0:h.includes(f)}))}function zg(r,l,o,s){let c=na(l.module).page,d=r.rules.filter(f=>zl(f,l));if(r.denyPages.includes(c)||r.rules.some(f=>nf(f,l)))return{allowed:!1,source:"deny"};if(d.some(f=>f.effect==="allow"))return{allowed:!0,source:"allow"};if(l.action==="read"&&r.allowPages.includes(c)&&pv(s,o,l))return{allowed:!0,source:"allow"}}function Pg(r,l,o){let s=r.rules.filter(d=>zl(d,o));if(r.rules.some(d=>nf(d,o)))return{allowed:!1,source:"deny"};if(s.some(d=>d.effect==="allow")&&hv(r,l,o))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(o.module)){let d=r.nativeRole!==null&&Jo({...l,role:r.nativeRole},o);return{allowed:d,source:d?"role":"none"}}let c=o.action==="read"?r.pages.includes(na(o.module).page)&&pv(r,l,o):r.nativeRole!==null&&Jo({...l,role:r.nativeRole},o);return{allowed:c,source:c?"role":"none"}}function kx(r,l){return wx(bx(r),l)}function wx(r,l){return na(l.module)?na(l.module).scoped?Xs.some(o=>eu.some(s=>r({...l,building:o,specialty:s}).allowed)):r(l).allowed:!1}function ja(r,l,o){return!r.effectiveAuthorization||r.stocktakeReadOnly&&l!=="read"&&l!=="export"?!1:o?vx(r,{module:"stocktake",action:l,building:o.building,specialty:o.specialty}).allowed:kx(r,{module:"stocktake",action:l})}function Ba(r,l,o){return ja(r,l)&&o.every(s=>ja(r,l,s.inventory))}function mv(r,l){if(!(l!=null&&l.latestBulk))return!1;let o=l.latestBulk.recordIds;if(!o)return Ba(r,"delete",l.lines);if(o.length!==l.latestBulk.count||new Set(o).size!==o.length)return!1;let s=o.map(c=>l.lines.find(d=>d.inventory.recordId===c));return s.every(c=>!!c)&&Ba(r,"delete",s)}var ye=ne(Fe(),1),Lg=ne(Fe()),xx=r=>r.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),Ex=r=>r.replace(/^([A-Z])|[\s-_]+(\w)/g,(l,o,s)=>s?s.toUpperCase():o.toLowerCase()),Ig=r=>{let l=Ex(r);return l.charAt(0).toUpperCase()+l.slice(1)},gv=(...r)=>r.filter((l,o,s)=>!!l&&l.trim()!==""&&s.indexOf(l)===o).join(" ").trim(),Cx=r=>{for(let l in r)if(l.startsWith("aria-")||l==="role"||l==="title")return!0},wd=ne(Fe()),Sx={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"},Fx=(0,wd.forwardRef)(({color:r="currentColor",size:l=24,strokeWidth:o=2,absoluteStrokeWidth:s,className:c="",children:d,iconNode:f,...h},b)=>(0,wd.createElement)("svg",{ref:b,...Sx,width:l,height:l,stroke:r,strokeWidth:s?Number(o)*24/Number(l):o,className:gv("lucide",c),...!d&&!Cx(h)&&{"aria-hidden":"true"},...h},[...f.map(([m,v])=>(0,wd.createElement)(m,v)),...Array.isArray(d)?d:[d]])),lr=(r,l)=>{let o=(0,Lg.forwardRef)(({className:s,...c},d)=>(0,Lg.createElement)(Fx,{ref:d,iconNode:l,className:gv(`lucide-${xx(Ig(r))}`,`lucide-${r}`,s),...c}));return o.displayName=Ig(r),o},Dx=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],Ax=lr("arrow-left",Dx),Bx=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],_x=lr("camera",Bx),Nx=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],vv=lr("chevron-left",Nx),Rx=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],bv=lr("chevron-right",Rx),Ox=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],Ud=lr("clipboard-check",Ox),jx=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],Tx=lr("download",jx),zx=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],Px=lr("image-off",zx),Lx=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],Ix=lr("images",Lx),Mx=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],Ux=lr("list-restart",Mx),$x=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],Tl=lr("loader-circle",$x),qx=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],Wx=lr("refresh-cw",qx),Hx=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],Vx=lr("rotate-cw",Hx),Qx=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Kx=lr("search",Qx),Gx=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],yv=lr("x",Gx),Hl=ne(Fe(),1),Vl=ne(dt(),1),kv=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Vt("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",r),...l}));kv.displayName="Card";var wv=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Vt("flex flex-col space-y-1.5 p-6",r),...l}));wv.displayName="CardHeader";var Jx=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Vt("text-2xl font-semibold leading-none tracking-tight",r),...l}));Jx.displayName="CardTitle";var Yx=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Vt("text-sm text-muted-foreground",r),...l}));Yx.displayName="CardDescription";var Zx=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Vt("p-6 pt-0",r),...l}));Zx.displayName="CardContent";var Xx=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Vt("flex items-center p-6 pt-0",r),...l}));Xx.displayName="CardFooter";var e2=ne(dt(),1),t2=b0("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function Qo({className:r,variant:l,color:o,asChild:s=!1,...c}){return(0,e2.jsx)(s?g0:"span",{"data-slot":"badge",className:Vt(t2({variant:l,color:o}),r),...c})}var _l=ne(dt(),1);function r2({title:r,updatedAt:l,actions:o}){return(0,_l.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,_l.jsxs)("div",{className:"flex items-center gap-3",children:[(0,_l.jsx)(Ud,{"aria-hidden":"true",className:"size-7"}),(0,_l.jsxs)("div",{children:[(0,_l.jsx)("h1",{className:"text-xl font-semibold",children:r}),(0,_l.jsxs)("p",{className:"text-xs text-blue-100",children:["数据更新时间：",l]})]})]}),o]})}var ri="/api/inventory-management/stocktake";function Mg(r,l,o){let s=new URLSearchParams({...r,id:l,variant:o});return`${ri}/photo?${s}`}async function n2(r,l,o,s,c){let d=new FormData;for(let[h,b]of Object.entries({...r,source:o,clientMutationId:s}))d.append(h,b);d.append("file",l);let{data:f}=await la({url:`${ri}/photo`,method:"POST",data:d,timeout:9e4,signal:c});if(typeof(f==null?void 0:f.id)!="string"||!f.id||f.source!==o||typeof f.uploadedAt!="string"||!Number.isFinite(Date.parse(f.uploadedAt))||typeof f.uploadedBy!="string"||!f.uploadedBy)throw new Error("未取得照片保存回执，可使用原请求重试");return f}async function ni(r,l){return(await la({url:`${ri}/${r}`,method:"GET",params:l,timeout:2e4})).data}async function Ql(r,l,o=2e4){return(await la({url:`${ri}/${r}`,method:"POST",data:l,timeout:o})).data}async function a2(r){let l=await la({url:`${ri}/people`,method:"GET",params:{query:r,limit:30},timeout:6e4});if(!Array.isArray(l.data))throw new Error("盘点人员搜索返回格式无效");return l.data}var Ug=r=>ni("overview",{month:r}),l2=(r,l,o)=>ni("export",{month:r,building:l,scope:o});async function qs(r,l,o="sample"){let s=await ni("sheet",{month:r,building:l,scope:o});if(s===""||s===null)return null;if(!s||typeof s!="object"||!Array.isArray(s.lines))throw new Error("盘点清单返回格式异常，请重试");if(s.month!==r||s.building!==l||(s.scope??"sample")!==o)throw new Error("返回的清单与所选月份、楼栋或盘点类型不一致，请刷新重试");return s.scope?s:{...s,scope:o}}var o2=r=>Ql("generate",r),xv=r=>ni("bulk-status",{id:r.id,month:r.month,building:r.building});async function Ev(r,l){let o=Date.now()+12e4;for(;;){if(l==null||l(r),r.status==="error")throw new Error(r.error||"批量确认失败，请保留草稿并重试");if(r.status==="success"){let s=await qs(r.month,r.building,"review");if(!s)throw new Error("批量确认结果读取失败，请重新查询");return s}if(!["queued","running"].includes(r.status))throw new Error("批量确认任务返回格式异常");if(Date.now()>=o)throw new Error("任务仍在后台处理，请保留草稿并查询原任务结果");await new Promise(s=>setTimeout(s,2e3));try{r=await xv(r)}catch{throw new Error("任务结果查询失败，原任务继续处理，请保留草稿并重新查询")}}}async function i2(r,l){let o;try{o=await Ql("bulk-confirm",r)}catch(s){try{o=await xv({...r,id:r.clientMutationId})}catch{throw s}}return"lines"in o&&Array.isArray(o.lines)?o:Ev(o,l)}var s2=r=>Ql("bulk-undo",r),u2=(r,l,o)=>ni("sync-status",{month:r,building:l,scope:o}),c2=r=>Ql("retry-sync",r);async function d2(r,l){var o,s;try{return await Ql(r,l,35e3)}catch(c){let d=c;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((d==null?void 0:d.code)||"")&&(d==null?void 0:d.name)!=="TimeoutError"&&![502,503,504].includes(((o=d==null?void 0:d.response)==null?void 0:o.status)||0))throw c;let f=await qs(l.month,l.building,l.scope).catch(()=>null),h=f==null?void 0:f.lines.find(b=>b.inventory.recordId===l.recordId);if(f&&(h==null?void 0:h.version)===l.expectedVersion+1&&((s=h.sync)==null?void 0:s.clientMutationId)===l.clientMutationId&&h.sync.version===h.version)return{line:h,sheetVersion:f.version};throw c}}var f2=r=>Ql("complete",r);function p2(r){var l;return JSON.stringify([r.accountId||r.principalFingerprint||"",((l=r.impersonation)==null?void 0:l.actorAccountId)||"",r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]])}var h2="inventory-stocktake-drafts:v1:";function m2(r){let l=2166136261;for(let o=0;o<r.length;o++)l=Math.imul(l^r.charCodeAt(o),16777619);return(l>>>0).toString(16)}function wn(r){return!!(r&&typeof r=="object"&&!Array.isArray(r))}function xd(r){return!wn(r)||typeof r.quantity!="string"||r.quantity.length>100||typeof r.note!="string"||r.note.length>1e3||typeof r.dirty!="boolean"||r.baseVersion!==void 0&&(!Number.isSafeInteger(r.baseVersion)||r.baseVersion<0)||r.quantityUnit!==void 0&&typeof r.quantityUnit!="string"||r.person!==null&&(!wn(r.person)||typeof r.person.recordId!="string"||typeof r.person.openId!="string"||typeof r.person.name!="string")?!1:r.retry===null||wn(r.retry)&&typeof r.retry.signature=="string"&&wn(r.retry.request)&&typeof r.retry.request.clientMutationId=="string"&&!!r.retry.request.clientMutationId}function $g(r,l){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(r))return!1;if(!l.retry)return!0;try{let[o,s]=JSON.parse(l.retry.signature),{clientMutationId:c,...d}=l.retry.request;return["draft","confirm","refresh-line"].includes(o)&&JSON.stringify(s)===JSON.stringify(d)&&r===`${d.scope||"sample"}:${d.month}:${d.building}:${d.recordId}`}catch{return!1}}function qg(r,l){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(r)||!wn(l))return!1;if(l.retry!==null){if(!wn(l.retry)||!wn(l.retry.request)||typeof l.retry.signature!="string")return!1;let{clientMutationId:o,...s}=l.retry.request;if(typeof o!="string"||!o||!Number.isSafeInteger(s.expectedVersion)||!Array.isArray(s.lines)||!s.lines.length||s.scope!=="review"||r!==`bulk:review:${s.month}:${s.building}`||JSON.stringify(s)!==l.retry.signature)return!1}return l.accepted!==null&&(!wn(l.accepted)||typeof l.accepted.id!="string"||!l.accepted.id||r!==`bulk:review:${l.accepted.month}:${l.accepted.building}`||!["queued","running","success","error"].includes(l.accepted.status))?!1:!!(l.retry||l.accepted)}var tr=class extends Map{constructor(r,l){var s;super(),Jn(this,"errors",new Map),Jn(this,"blocked",new Map),Jn(this,"tasks",new Map),Jn(this,"owner"),Jn(this,"permission"),Jn(this,"prefix"),Jn(this,"storage"),Jn(this,"hasIdentity"),this.hasIdentity=!!(r.accountId||r.principalFingerprint),this.owner=JSON.stringify([r.accountId||r.principalFingerprint||"",((s=r.impersonation)==null?void 0:s.actorAccountId)||""]),this.permission=JSON.stringify([r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]]);let o=h2+encodeURIComponent(this.owner)+":";this.prefix=o+m2(this.permission)+":";try{this.storage=l===void 0?window.sessionStorage:l}catch{this.storage=null}if(!(!this.storage||!r.accountId&&!r.principalFingerprint))try{for(let c=0;c<this.storage.length;c++){let d=this.storage.key(c);if(d!=null&&d.startsWith(o))try{let f=JSON.parse(this.storage.getItem(d)||"null");if(!wn(f)||f.version!==1||f.owner!==this.owner||typeof f.key!="string")throw new Error("invalid");if(f.permission!==this.permission){this.blocked.set(f.key,[...this.blocked.get(f.key)||[],d]);continue}if(d!==this.prefix+encodeURIComponent(f.key))throw new Error("invalid");if(f.key.startsWith("bulk:")&&qg(f.key,f.value))this.tasks.set(f.key,f.value);else if(xd(f.value)&&$g(f.key,f.value))super.set(f.key,f.value);else throw new Error("invalid")}catch{this.errors.set("*","盘点恢复记录无法核验，原记录已保留，请联系管理员核对后继续")}}}catch{this.errors.set("*","本浏览器暂不能读取盘点草稿，请保留页面后重试")}}issue(r){return this.errors.get("*")||this.errors.get(r)||(this.blocked.has(r)?"该条盘点有权限变更前的未完成请求，请联系管理员核对；原记录已保留":"")}recoveryBlocked(r){return this.errors.has("*")||this.blocked.has(r)}write(r,l){if(!this.recoveryBlocked(r))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let o=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:r,value:l});if(o.length>2e6)throw new Error("too large");let s=this.prefix+encodeURIComponent(r);if(this.storage.setItem(s,o),this.storage.getItem(s)!==o)throw new Error("readback");this.errors.delete(r)}catch{this.errors.set(r,"盘点草稿未能安全保存到浏览器，请保留页面并重试；本次不会提交")}}set(r,l){return!xd(l)||!$g(r,l)?(this.errors.set(r,"盘点草稿格式无效，未提交"),this):(this.write(r,l),super.set(r,l),this)}delete(r){if(this.recoveryBlocked(r))return!1;try{if(!this.storage)throw new Error("storage unavailable");let l=this.prefix+encodeURIComponent(r);if(this.storage.removeItem(l),this.storage.getItem(l)!==null)throw new Error("remove readback failed");this.errors.delete(r)}catch{return this.errors.set(r,"本地草稿未能清理，原内容已保留，请重试"),!1}return super.delete(r)}canDiscardObsoleteDraft(r){let l=this.blocked.get(r);if(!(l!=null&&l.length)||!this.storage||this.errors.has("*")||r.startsWith("bulk:"))return!1;try{return l.every(o=>{let s=JSON.parse(this.storage.getItem(o)||"null");return(s==null?void 0:s.owner)===this.owner&&s.key===r&&xd(s.value)&&s.value.retry===null})}catch{return!1}}discardObsoleteDraft(r){if(!this.canDiscardObsoleteDraft(r))return!1;try{for(let l of this.blocked.get(r)||[])if(this.storage.removeItem(l),this.storage.getItem(l)!==null)return!1;return this.blocked.delete(r),this.errors.delete(r),!0}catch{return!1}}clearConfirmed(r){var l;try{for(let o of this.blocked.get(r)||[])(l=this.storage)==null||l.removeItem(o);this.blocked.delete(r)}catch{this.errors.set(r,"已确认结果的旧恢复记录清理失败，请刷新核对");return}this.delete(r)}saveTask(r,l){if(!qg(r,l)){this.errors.set(r,"原批量盘点请求格式无法核验，已保留原记录");return}this.write(r,l),this.tasks.set(r,l)}readTask(r){return this.issue(r)?null:this.tasks.get(r)||null}deleteTask(r){this.delete(r),this.tasks.delete(r)}assertSaved(r){let l=this.issue(r);if(l)throw new Error(l);if(!this.storage)throw new Error("盘点请求无法安全保存，本次未提交")}};function g2(r,l,o,s){return o||{signature:JSON.stringify([r,l]),request:{...l,clientMutationId:s()}}}function v2(r,l,o,s){if(o.status==="confirmed"){r instanceof tr?r.clearConfirmed(l):r.delete(l);return}let c=c0(o,s);c?r.set(l,{...s,baseVersion:o.version,quantityUnit:o.inventory.unit,dirty:c,retry:null}):r.delete(l)}function b2(r,l,o){var s;return!o||(s=r.get(l))!=null&&s.retry||r instanceof tr&&r.recoveryBlocked(l)?!1:(r.delete(l),!r.has(l)&&!(r instanceof tr&&r.issue(l)))}var er=ne(Fe(),1),vn=ne(Fe(),1),bn=ne(dt(),1);function Cv({value:r,onChange:l,search:o,disabled:s,label:c}){let[d,f]=(0,vn.useState)(""),[h,b]=(0,vn.useState)([]),[m,v]=(0,vn.useState)("idle"),[w,k]=(0,vn.useState)(!1),[A,P]=(0,vn.useState)(0),C=(0,vn.useRef)(0),T=(0,vn.useId)();return(0,vn.useEffect)(()=>{r&&(f(""),k(!1))},[r]),(0,vn.useEffect)(()=>{let y=++C.current;if(!w||r||!d.trim()){v("idle");return}v("loading"),b([]);let L=window.setTimeout(()=>{o(d.trim()).then(V=>{C.current===y&&(b(V),v("ready"))}).catch(()=>{C.current===y&&v("error")})},180);return()=>{window.clearTimeout(L),C.current===y&&C.current++}},[d,w,r,o,A]),(0,bn.jsxs)("div",{className:"stocktake-person",onBlur:y=>{y.currentTarget.contains(y.relatedTarget)||k(!1)},children:[(0,bn.jsx)(Ll,{"aria-label":c,role:"combobox","aria-expanded":w&&!r&&!!d.trim(),"aria-controls":T,"aria-autocomplete":"list",value:(r==null?void 0:r.name)??d,disabled:s,placeholder:"姓名 / 工号",autoComplete:"off",onFocus:()=>k(!0),onKeyDown:y=>{y.key==="Escape"&&k(!1)},onChange:y=>{C.current++,f(y.target.value),k(!0),l(null)}}),w&&!r&&d.trim()&&(0,bn.jsxs)("div",{id:T,className:"stocktake-person-results",role:"listbox","aria-label":"在职员工",children:[m==="loading"&&(0,bn.jsx)("p",{role:"status",children:"查找中…"}),m==="error"&&(0,bn.jsx)("button",{type:"button",onClick:()=>P(y=>y+1),children:"搜索失败，重试"}),m==="ready"&&(h.length?h.map(y=>(0,bn.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{C.current++,l(y),f(""),k(!1)},children:[(0,bn.jsx)("span",{children:y.name}),(0,bn.jsx)("small",{children:[y.employeeNo,y.building,y.position].filter(Boolean).join(" · ")})]},`${y.recordId}:${y.openId}`)):(0,bn.jsx)("p",{children:"无匹配在职员工"}))]})]})}var zr=ne(Fe(),1),Os=ne(Fe(),1),y2=ne(Vs(),1),bt=ne(Fe(),1);function ra(r,l,{checkForDefaultPrevented:o=!0}={}){return function(s){if(r==null||r(s),o===!1||!s.defaultPrevented)return l==null?void 0:l(s)}}var kn=ne(Fe(),1),Sv=ne(dt(),1);function k2(r,l){let o=kn.createContext(l),s=d=>{let{children:f,...h}=d,b=kn.useMemo(()=>h,Object.values(h));return(0,Sv.jsx)(o.Provider,{value:b,children:f})};s.displayName=r+"Provider";function c(d){let f=kn.useContext(o);if(f)return f;if(l!==void 0)return l;throw new Error(`\`${d}\` must be used within \`${r}\``)}return[s,c]}function w2(r,l=[]){let o=[];function s(d,f){let h=kn.createContext(f),b=o.length;o=[...o,f];let m=w=>{var y;let{scope:k,children:A,...P}=w,C=((y=k==null?void 0:k[r])==null?void 0:y[b])||h,T=kn.useMemo(()=>P,Object.values(P));return(0,Sv.jsx)(C.Provider,{value:T,children:A})};m.displayName=d+"Provider";function v(w,k){var C;let A=((C=k==null?void 0:k[r])==null?void 0:C[b])||h,P=kn.useContext(A);if(P)return P;if(f!==void 0)return f;throw new Error(`\`${w}\` must be used within \`${d}\``)}return[m,v]}let c=()=>{let d=o.map(f=>kn.createContext(f));return function(f){let h=(f==null?void 0:f[r])||d;return kn.useMemo(()=>({[`__scope${r}`]:{...f,[r]:h}}),[f,h])}};return c.scopeName=r,[s,x2(c,...l)]}function x2(...r){let l=r[0];if(r.length===1)return l;let o=()=>{let s=r.map(c=>({useScope:c(),scopeName:c.scopeName}));return function(c){let d=s.reduce((f,{useScope:h,scopeName:b})=>{let m=h(c)[`__scope${b}`];return{...f,...m}},{});return kn.useMemo(()=>({[`__scope${l.scopeName}`]:d}),[d])}};return o.scopeName=l.scopeName,o}var Fv=ne(Fe(),1),E2=ne(Fe(),1),Yo=globalThis!=null&&globalThis.document?E2.useLayoutEffect:()=>{},C2=Fv[" useId ".trim().toString()]||(()=>{}),S2=0;function Ed(r){let[l,o]=Fv.useState(C2());return Yo(()=>{o(s=>s??String(S2++))},[r]),r||(l?`radix-${l}`:"")}var ta=ne(Fe(),1);ne(Fe(),1);var F2=ta[" useInsertionEffect ".trim().toString()]||Yo;function D2({prop:r,defaultProp:l,onChange:o=()=>{},caller:s}){let[c,d,f]=A2({defaultProp:l,onChange:o}),h=r!==void 0,b=h?r:c;{let v=ta.useRef(r!==void 0);ta.useEffect(()=>{let w=v.current;w!==h&&console.warn(`${s} is changing from ${w?"controlled":"uncontrolled"} to ${h?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),v.current=h},[h,s])}let m=ta.useCallback(v=>{var w;if(h){let k=B2(v)?v(r):v;k!==r&&((w=f.current)==null||w.call(f,k))}else d(v)},[h,r,d,f]);return[b,m]}function A2({defaultProp:r,onChange:l}){let[o,s]=ta.useState(r),c=ta.useRef(o),d=ta.useRef(l);return F2(()=>{d.current=l},[l]),ta.useEffect(()=>{var f;c.current!==o&&((f=d.current)==null||f.call(d,o),c.current=o)},[o,c]),[o,s,d]}function B2(r){return typeof r=="function"}var Lt=ne(Fe(),1),_2=ne(Fe(),1),N2=ne(Vs(),1),rr=ne(Fe(),1),Wg=ne(dt(),1);function R2(r){let l=O2(r),o=rr.forwardRef((s,c)=>{let{children:d,...f}=s,h=rr.Children.toArray(d),b=h.find(T2);if(b){let m=b.props.children,v=h.map(w=>w===b?rr.Children.count(m)>1?rr.Children.only(null):rr.isValidElement(m)?m.props.children:null:w);return(0,Wg.jsx)(l,{...f,ref:c,children:rr.isValidElement(m)?rr.cloneElement(m,void 0,v):null})}return(0,Wg.jsx)(l,{...f,ref:c,children:d})});return o.displayName=`${r}.Slot`,o}function O2(r){let l=rr.forwardRef((o,s)=>{let{children:c,...d}=o;if(rr.isValidElement(c)){let f=P2(c),h=z2(d,c.props);return c.type!==rr.Fragment&&(h.ref=s?Ks(s,f):f),rr.cloneElement(c,h)}return rr.Children.count(c)>1?rr.Children.only(null):null});return l.displayName=`${r}.SlotClone`,l}var j2=Symbol("radix.slottable");function T2(r){return rr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===j2}function z2(r,l){let o={...l};for(let s in l){let c=r[s],d=l[s];/^on[A-Z]/.test(s)?c&&d?o[s]=(...f)=>{let h=d(...f);return c(...f),h}:c&&(o[s]=c):s==="style"?o[s]={...c,...d}:s==="className"&&(o[s]=[c,d].filter(Boolean).join(" "))}return{...r,...o}}function P2(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}var L2=ne(dt(),1),I2=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],xn=I2.reduce((r,l)=>{let o=R2(`Primitive.${l}`),s=_2.forwardRef((c,d)=>{let{asChild:f,...h}=c,b=f?o:l;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,L2.jsx)(b,{...h,ref:d})});return s.displayName=`Primitive.${l}`,{...r,[l]:s}},{});function M2(r,l){r&&N2.flushSync(()=>r.dispatchEvent(l))}var Cd=ne(Fe(),1);function Zo(r){let l=Cd.useRef(r);return Cd.useEffect(()=>{l.current=r}),Cd.useMemo(()=>(...o)=>{var s;return(s=l.current)==null?void 0:s.call(l,...o)},[])}var U2=ne(Fe(),1);function $2(r,l=globalThis==null?void 0:globalThis.document){let o=Zo(r);U2.useEffect(()=>{let s=c=>{c.key==="Escape"&&o(c)};return l.addEventListener("keydown",s,{capture:!0}),()=>l.removeEventListener("keydown",s,{capture:!0})},[o,l])}var Dv=ne(dt(),1),q2="DismissableLayer",$d="dismissableLayer.update",W2="dismissableLayer.pointerDownOutside",H2="dismissableLayer.focusOutside",Hg,Av=Lt.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Bv=Lt.forwardRef((r,l)=>{let{disableOutsidePointerEvents:o=!1,onEscapeKeyDown:s,onPointerDownOutside:c,onFocusOutside:d,onInteractOutside:f,onDismiss:h,...b}=r,m=Lt.useContext(Av),[v,w]=Lt.useState(null),k=(v==null?void 0:v.ownerDocument)??(globalThis==null?void 0:globalThis.document),[,A]=Lt.useState({}),P=za(l,G=>w(G)),C=Array.from(m.layers),[T]=[...m.layersWithOutsidePointerEventsDisabled].slice(-1),y=C.indexOf(T),L=v?C.indexOf(v):-1,V=m.layersWithOutsidePointerEventsDisabled.size>0,K=L>=y,ae=K2(G=>{let H=G.target,he=[...m.branches].some(me=>me.contains(H));!K||he||(c==null||c(G),f==null||f(G),G.defaultPrevented||(h==null||h()))},k),te=G2(G=>{let H=G.target;[...m.branches].some(he=>he.contains(H))||(d==null||d(G),f==null||f(G),G.defaultPrevented||(h==null||h()))},k);return $2(G=>{L===m.layers.size-1&&(s==null||s(G),!G.defaultPrevented&&h&&(G.preventDefault(),h()))},k),Lt.useEffect(()=>{if(v)return o&&(m.layersWithOutsidePointerEventsDisabled.size===0&&(Hg=k.body.style.pointerEvents,k.body.style.pointerEvents="none"),m.layersWithOutsidePointerEventsDisabled.add(v)),m.layers.add(v),Vg(),()=>{o&&m.layersWithOutsidePointerEventsDisabled.size===1&&(k.body.style.pointerEvents=Hg)}},[v,k,o,m]),Lt.useEffect(()=>()=>{v&&(m.layers.delete(v),m.layersWithOutsidePointerEventsDisabled.delete(v),Vg())},[v,m]),Lt.useEffect(()=>{let G=()=>A({});return document.addEventListener($d,G),()=>document.removeEventListener($d,G)},[]),(0,Dv.jsx)(xn.div,{...b,ref:P,style:{pointerEvents:V?K?"auto":"none":void 0,...r.style},onFocusCapture:ra(r.onFocusCapture,te.onFocusCapture),onBlurCapture:ra(r.onBlurCapture,te.onBlurCapture),onPointerDownCapture:ra(r.onPointerDownCapture,ae.onPointerDownCapture)})});Bv.displayName=q2;var V2="DismissableLayerBranch",Q2=Lt.forwardRef((r,l)=>{let o=Lt.useContext(Av),s=Lt.useRef(null),c=za(l,s);return Lt.useEffect(()=>{let d=s.current;if(d)return o.branches.add(d),()=>{o.branches.delete(d)}},[o.branches]),(0,Dv.jsx)(xn.div,{...r,ref:c})});Q2.displayName=V2;function K2(r,l=globalThis==null?void 0:globalThis.document){let o=Zo(r),s=Lt.useRef(!1),c=Lt.useRef(()=>{});return Lt.useEffect(()=>{let d=h=>{if(h.target&&!s.current){let b=function(){_v(W2,o,m,{discrete:!0})},m={originalEvent:h};h.pointerType==="touch"?(l.removeEventListener("click",c.current),c.current=b,l.addEventListener("click",c.current,{once:!0})):b()}else l.removeEventListener("click",c.current);s.current=!1},f=window.setTimeout(()=>{l.addEventListener("pointerdown",d)},0);return()=>{window.clearTimeout(f),l.removeEventListener("pointerdown",d),l.removeEventListener("click",c.current)}},[l,o]),{onPointerDownCapture:()=>s.current=!0}}function G2(r,l=globalThis==null?void 0:globalThis.document){let o=Zo(r),s=Lt.useRef(!1);return Lt.useEffect(()=>{let c=d=>{d.target&&!s.current&&_v(H2,o,{originalEvent:d},{discrete:!1})};return l.addEventListener("focusin",c),()=>l.removeEventListener("focusin",c)},[l,o]),{onFocusCapture:()=>s.current=!0,onBlurCapture:()=>s.current=!1}}function Vg(){let r=new CustomEvent($d);document.dispatchEvent(r)}function _v(r,l,o,{discrete:s}){let c=o.originalEvent.target,d=new CustomEvent(r,{bubbles:!1,cancelable:!0,detail:o});l&&c.addEventListener(r,l,{once:!0}),s?M2(c,d):c.dispatchEvent(d)}var Da=ne(Fe(),1),J2=ne(dt(),1),Sd="focusScope.autoFocusOnMount",Fd="focusScope.autoFocusOnUnmount",Qg={bubbles:!1,cancelable:!0},Y2="FocusScope",Nv=Da.forwardRef((r,l)=>{let{loop:o=!1,trapped:s=!1,onMountAutoFocus:c,onUnmountAutoFocus:d,...f}=r,[h,b]=Da.useState(null),m=Zo(c),v=Zo(d),w=Da.useRef(null),k=za(l,C=>b(C)),A=Da.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Da.useEffect(()=>{if(s){let C=function(V){if(A.paused||!h)return;let K=V.target;h.contains(K)?w.current=K:Xn(w.current,{select:!0})},T=function(V){if(A.paused||!h)return;let K=V.relatedTarget;K!==null&&(h.contains(K)||Xn(w.current,{select:!0}))},y=function(V){if(document.activeElement===document.body)for(let K of V)K.removedNodes.length>0&&Xn(h)};document.addEventListener("focusin",C),document.addEventListener("focusout",T);let L=new MutationObserver(y);return h&&L.observe(h,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",C),document.removeEventListener("focusout",T),L.disconnect()}}},[s,h,A.paused]),Da.useEffect(()=>{if(h){Gg.add(A);let C=document.activeElement;if(!h.contains(C)){let T=new CustomEvent(Sd,Qg);h.addEventListener(Sd,m),h.dispatchEvent(T),T.defaultPrevented||(Z2(n6(Rv(h)),{select:!0}),document.activeElement===C&&Xn(h))}return()=>{h.removeEventListener(Sd,m),setTimeout(()=>{let T=new CustomEvent(Fd,Qg);h.addEventListener(Fd,v),h.dispatchEvent(T),T.defaultPrevented||Xn(C??document.body,{select:!0}),h.removeEventListener(Fd,v),Gg.remove(A)},0)}}},[h,m,v,A]);let P=Da.useCallback(C=>{if(!o&&!s||A.paused)return;let T=C.key==="Tab"&&!C.altKey&&!C.ctrlKey&&!C.metaKey,y=document.activeElement;if(T&&y){let L=C.currentTarget,[V,K]=X2(L);V&&K?!C.shiftKey&&y===K?(C.preventDefault(),o&&Xn(V,{select:!0})):C.shiftKey&&y===V&&(C.preventDefault(),o&&Xn(K,{select:!0})):y===L&&C.preventDefault()}},[o,s,A.paused]);return(0,J2.jsx)(xn.div,{tabIndex:-1,...f,ref:k,onKeyDown:P})});Nv.displayName=Y2;function Z2(r,{select:l=!1}={}){let o=document.activeElement;for(let s of r)if(Xn(s,{select:l}),document.activeElement!==o)return}function X2(r){let l=Rv(r),o=Kg(l,r),s=Kg(l.reverse(),r);return[o,s]}function Rv(r){let l=[],o=document.createTreeWalker(r,NodeFilter.SHOW_ELEMENT,{acceptNode:s=>{let c=s.tagName==="INPUT"&&s.type==="hidden";return s.disabled||s.hidden||c?NodeFilter.FILTER_SKIP:s.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;o.nextNode();)l.push(o.currentNode);return l}function Kg(r,l){for(let o of r)if(!e6(o,{upTo:l}))return o}function e6(r,{upTo:l}){if(getComputedStyle(r).visibility==="hidden")return!0;for(;r;){if(l!==void 0&&r===l)return!1;if(getComputedStyle(r).display==="none")return!0;r=r.parentElement}return!1}function t6(r){return r instanceof HTMLInputElement&&"select"in r}function Xn(r,{select:l=!1}={}){if(r&&r.focus){let o=document.activeElement;r.focus({preventScroll:!0}),r!==o&&t6(r)&&l&&r.select()}}var Gg=r6();function r6(){let r=[];return{add(l){let o=r[0];l!==o&&(o==null||o.pause()),r=Jg(r,l),r.unshift(l)},remove(l){var o;r=Jg(r,l),(o=r[0])==null||o.resume()}}}function Jg(r,l){let o=[...r],s=o.indexOf(l);return s!==-1&&o.splice(s,1),o}function n6(r){return r.filter(l=>l.tagName!=="A")}var Yg=ne(Fe(),1),a6=ne(Vs(),1),l6=ne(dt(),1),o6="Portal",Ov=Yg.forwardRef((r,l)=>{var h;let{container:o,...s}=r,[c,d]=Yg.useState(!1);Yo(()=>d(!0),[]);let f=o||c&&((h=globalThis==null?void 0:globalThis.document)==null?void 0:h.body);return f?a6.default.createPortal((0,l6.jsx)(xn.div,{...s,ref:l}),f):null});Ov.displayName=o6;var ea=ne(Fe(),1),i6=ne(Fe(),1);function s6(r,l){return i6.useReducer((o,s)=>l[o][s]??o,r)}var ru=r=>{let{present:l,children:o}=r,s=u6(l),c=typeof o=="function"?o({present:s.isPresent}):ea.Children.only(o),d=za(s.ref,c6(c));return typeof o=="function"||s.isPresent?ea.cloneElement(c,{ref:d}):null};ru.displayName="Presence";function u6(r){let[l,o]=ea.useState(),s=ea.useRef(null),c=ea.useRef(r),d=ea.useRef("none"),f=r?"mounted":"unmounted",[h,b]=s6(f,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return ea.useEffect(()=>{let m=Ss(s.current);d.current=h==="mounted"?m:"none"},[h]),Yo(()=>{let m=s.current,v=c.current;if(v!==r){let w=d.current,k=Ss(m);r?b("MOUNT"):k==="none"||(m==null?void 0:m.display)==="none"?b("UNMOUNT"):b(v&&w!==k?"ANIMATION_OUT":"UNMOUNT"),c.current=r}},[r,b]),Yo(()=>{if(l){let m,v=l.ownerDocument.defaultView??window,w=A=>{let P=Ss(s.current).includes(CSS.escape(A.animationName));if(A.target===l&&P&&(b("ANIMATION_END"),!c.current)){let C=l.style.animationFillMode;l.style.animationFillMode="forwards",m=v.setTimeout(()=>{l.style.animationFillMode==="forwards"&&(l.style.animationFillMode=C)})}},k=A=>{A.target===l&&(d.current=Ss(s.current))};return l.addEventListener("animationstart",k),l.addEventListener("animationcancel",w),l.addEventListener("animationend",w),()=>{v.clearTimeout(m),l.removeEventListener("animationstart",k),l.removeEventListener("animationcancel",w),l.removeEventListener("animationend",w)}}else b("ANIMATION_END")},[l,b]),{isPresent:["mounted","unmountSuspended"].includes(h),ref:ea.useCallback(m=>{s.current=m?getComputedStyle(m):null,o(m)},[])}}function Ss(r){return(r==null?void 0:r.animationName)||"none"}function c6(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}var d6=ne(Fe(),1),Dd=0;function f6(){d6.useEffect(()=>{let r=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",r[0]??Zg()),document.body.insertAdjacentElement("beforeend",r[1]??Zg()),Dd++,()=>{Dd===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(l=>l.remove()),Dd--}},[])}function Zg(){let r=document.createElement("span");return r.setAttribute("data-radix-focus-guard",""),r.tabIndex=0,r.style.outline="none",r.style.opacity="0",r.style.position="fixed",r.style.pointerEvents="none",r}var qr=function(){return qr=Object.assign||function(r){for(var l,o=1,s=arguments.length;o<s;o++){l=arguments[o];for(var c in l)Object.prototype.hasOwnProperty.call(l,c)&&(r[c]=l[c])}return r},qr.apply(this,arguments)};function jv(r,l){var o={};for(var s in r)Object.prototype.hasOwnProperty.call(r,s)&&l.indexOf(s)<0&&(o[s]=r[s]);if(r!=null&&typeof Object.getOwnPropertySymbols=="function")for(var c=0,s=Object.getOwnPropertySymbols(r);c<s.length;c++)l.indexOf(s[c])<0&&Object.prototype.propertyIsEnumerable.call(r,s[c])&&(o[s[c]]=r[s[c]]);return o}function p6(r,l,o){for(var s=0,c=l.length,d;s<c;s++)(d||!(s in l))&&(d||(d=Array.prototype.slice.call(l,0,s)),d[s]=l[s]);return r.concat(d||Array.prototype.slice.call(l))}var Xg=ne(Fe()),yn=ne(Fe()),js="right-scroll-bar-position",Ts="width-before-scroll-bar",h6="with-scroll-bars-hidden",m6="--removed-body-scroll-bar-size";function Ad(r,l){return typeof r=="function"?r(l):r&&(r.current=l),r}var g6=ne(Fe());function v6(r,l){var o=(0,g6.useState)(function(){return{value:r,callback:l,facade:{get current(){return o.value},set current(s){var c=o.value;c!==s&&(o.value=s,o.callback(s,c))}}}})[0];return o.callback=l,o.facade}var e0=ne(Fe()),b6=typeof window<"u"?e0.useLayoutEffect:e0.useEffect,t0=new WeakMap;function y6(r,l){var o=v6(null,function(s){return r.forEach(function(c){return Ad(c,s)})});return b6(function(){var s=t0.get(o);if(s){var c=new Set(s),d=new Set(r),f=o.current;c.forEach(function(h){d.has(h)||Ad(h,null)}),d.forEach(function(h){c.has(h)||Ad(h,f)})}t0.set(o,r)},[r]),o}function k6(r){return r}function w6(r,l){l===void 0&&(l=k6);var o=[],s=!1,c={read:function(){if(s)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return o.length?o[o.length-1]:r},useMedium:function(d){var f=l(d,s);return o.push(f),function(){o=o.filter(function(h){return h!==f})}},assignSyncMedium:function(d){for(s=!0;o.length;){var f=o;o=[],f.forEach(d)}o={push:function(h){return d(h)},filter:function(){return o}}},assignMedium:function(d){s=!0;var f=[];if(o.length){var h=o;o=[],h.forEach(d),f=o}var b=function(){var v=f;f=[],v.forEach(d)},m=function(){return Promise.resolve().then(b)};m(),o={push:function(v){f.push(v),m()},filter:function(v){return f=f.filter(v),o}}}};return c}function x6(r){r===void 0&&(r={});var l=w6(null);return l.options=qr({async:!0,ssr:!1},r),l}var E6=ne(Fe()),Tv=function(r){var l=r.sideCar,o=jv(r,["sideCar"]);if(!l)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var s=l.read();if(!s)throw new Error("Sidecar medium not found");return E6.createElement(s,qr({},o))};Tv.isSideCarExport=!0;function C6(r,l){return r.useMedium(l),Tv}var zv=x6(),Bd=function(){},nu=yn.forwardRef(function(r,l){var o=yn.useRef(null),s=yn.useState({onScrollCapture:Bd,onWheelCapture:Bd,onTouchMoveCapture:Bd}),c=s[0],d=s[1],f=r.forwardProps,h=r.children,b=r.className,m=r.removeScrollBar,v=r.enabled,w=r.shards,k=r.sideCar,A=r.noRelative,P=r.noIsolation,C=r.inert,T=r.allowPinchZoom,y=r.as,L=y===void 0?"div":y,V=r.gapMode,K=jv(r,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),ae=k,te=y6([o,l]),G=qr(qr({},K),c);return yn.createElement(yn.Fragment,null,v&&yn.createElement(ae,{sideCar:zv,removeScrollBar:m,shards:w,noRelative:A,noIsolation:P,inert:C,setCallbacks:d,allowPinchZoom:!!T,lockRef:o,gapMode:V}),f?yn.cloneElement(yn.Children.only(h),qr(qr({},G),{ref:te})):yn.createElement(L,qr({},G,{className:b,ref:te}),h))});nu.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};nu.classNames={fullWidth:Ts,zeroRight:js};var At=ne(Fe()),qd=ne(Fe()),S6=ne(Fe()),F6=function(){if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function D6(){if(!document)return null;var r=document.createElement("style");r.type="text/css";var l=F6();return l&&r.setAttribute("nonce",l),r}function A6(r,l){r.styleSheet?r.styleSheet.cssText=l:r.appendChild(document.createTextNode(l))}function B6(r){var l=document.head||document.getElementsByTagName("head")[0];l.appendChild(r)}var _6=function(){var r=0,l=null;return{add:function(o){r==0&&(l=D6())&&(A6(l,o),B6(l)),r++},remove:function(){r--,!r&&l&&(l.parentNode&&l.parentNode.removeChild(l),l=null)}}},N6=function(){var r=_6();return function(l,o){S6.useEffect(function(){return r.add(l),function(){r.remove()}},[l&&o])}},Pv=function(){var r=N6(),l=function(o){var s=o.styles,c=o.dynamic;return r(s,c),null};return l},R6={left:0,top:0,right:0,gap:0},_d=function(r){return parseInt(r||"",10)||0},O6=function(r){var l=window.getComputedStyle(document.body),o=l[r==="padding"?"paddingLeft":"marginLeft"],s=l[r==="padding"?"paddingTop":"marginTop"],c=l[r==="padding"?"paddingRight":"marginRight"];return[_d(o),_d(s),_d(c)]},j6=function(r){if(r===void 0&&(r="margin"),typeof window>"u")return R6;var l=O6(r),o=document.documentElement.clientWidth,s=window.innerWidth;return{left:l[0],top:l[1],right:l[2],gap:Math.max(0,s-o+l[2]-l[0])}},T6=Pv(),Pl="data-scroll-locked",z6=function(r,l,o,s){var c=r.left,d=r.top,f=r.right,h=r.gap;return o===void 0&&(o="margin"),`
  .`.concat(h6,` {
   overflow: hidden `).concat(s,`;
   padding-right: `).concat(h,"px ").concat(s,`;
  }
  body[`).concat(Pl,`] {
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
  
  .`).concat(js,` {
    right: `).concat(h,"px ").concat(s,`;
  }
  
  .`).concat(Ts,` {
    margin-right: `).concat(h,"px ").concat(s,`;
  }
  
  .`).concat(js," .").concat(js,` {
    right: 0 `).concat(s,`;
  }
  
  .`).concat(Ts," .").concat(Ts,` {
    margin-right: 0 `).concat(s,`;
  }
  
  body[`).concat(Pl,`] {
    `).concat(m6,": ").concat(h,`px;
  }
`)},r0=function(){var r=parseInt(document.body.getAttribute(Pl)||"0",10);return isFinite(r)?r:0},P6=function(){qd.useEffect(function(){return document.body.setAttribute(Pl,(r0()+1).toString()),function(){var r=r0()-1;r<=0?document.body.removeAttribute(Pl):document.body.setAttribute(Pl,r.toString())}},[])},L6=function(r){var l=r.noRelative,o=r.noImportant,s=r.gapMode,c=s===void 0?"margin":s;P6();var d=qd.useMemo(function(){return j6(c)},[c]);return qd.createElement(T6,{styles:z6(d,!l,c,o?"":"!important")})},Wd=!1;if(typeof window<"u")try{Ho=Object.defineProperty({},"passive",{get:function(){return Wd=!0,!0}}),window.addEventListener("test",Ho,Ho),window.removeEventListener("test",Ho,Ho)}catch{Wd=!1}var Ho,Nl=Wd?{passive:!1}:!1,I6=function(r){return r.tagName==="TEXTAREA"},Lv=function(r,l){if(!(r instanceof Element))return!1;var o=window.getComputedStyle(r);return o[l]!=="hidden"&&!(o.overflowY===o.overflowX&&!I6(r)&&o[l]==="visible")},M6=function(r){return Lv(r,"overflowY")},U6=function(r){return Lv(r,"overflowX")},n0=function(r,l){var o=l.ownerDocument,s=l;do{typeof ShadowRoot<"u"&&s instanceof ShadowRoot&&(s=s.host);var c=Iv(r,s);if(c){var d=Mv(r,s),f=d[1],h=d[2];if(f>h)return!0}s=s.parentNode}while(s&&s!==o.body);return!1},$6=function(r){var l=r.scrollTop,o=r.scrollHeight,s=r.clientHeight;return[l,o,s]},q6=function(r){var l=r.scrollLeft,o=r.scrollWidth,s=r.clientWidth;return[l,o,s]},Iv=function(r,l){return r==="v"?M6(l):U6(l)},Mv=function(r,l){return r==="v"?$6(l):q6(l)},W6=function(r,l){return r==="h"&&l==="rtl"?-1:1},H6=function(r,l,o,s,c){var d=W6(r,window.getComputedStyle(l).direction),f=d*s,h=o.target,b=l.contains(h),m=!1,v=f>0,w=0,k=0;do{if(!h)break;var A=Mv(r,h),P=A[0],C=A[1],T=A[2],y=C-T-d*P;(P||y)&&Iv(r,h)&&(w+=y,k+=P);var L=h.parentNode;h=L&&L.nodeType===Node.DOCUMENT_FRAGMENT_NODE?L.host:L}while(!b&&h!==document.body||b&&(l.contains(h)||l===h));return(v&&Math.abs(w)<1||!v&&Math.abs(k)<1)&&(m=!0),m},Fs=function(r){return"changedTouches"in r?[r.changedTouches[0].clientX,r.changedTouches[0].clientY]:[0,0]},a0=function(r){return[r.deltaX,r.deltaY]},l0=function(r){return r&&"current"in r?r.current:r},V6=function(r,l){return r[0]===l[0]&&r[1]===l[1]},Q6=function(r){return`
  .block-interactivity-`.concat(r,` {pointer-events: none;}
  .allow-interactivity-`).concat(r,` {pointer-events: all;}
`)},K6=0,Rl=[];function G6(r){var l=At.useRef([]),o=At.useRef([0,0]),s=At.useRef(),c=At.useState(K6++)[0],d=At.useState(Pv)[0],f=At.useRef(r);At.useEffect(function(){f.current=r},[r]),At.useEffect(function(){if(r.inert){document.body.classList.add("block-interactivity-".concat(c));var C=p6([r.lockRef.current],(r.shards||[]).map(l0)).filter(Boolean);return C.forEach(function(T){return T.classList.add("allow-interactivity-".concat(c))}),function(){document.body.classList.remove("block-interactivity-".concat(c)),C.forEach(function(T){return T.classList.remove("allow-interactivity-".concat(c))})}}},[r.inert,r.lockRef.current,r.shards]);var h=At.useCallback(function(C,T){if("touches"in C&&C.touches.length===2||C.type==="wheel"&&C.ctrlKey)return!f.current.allowPinchZoom;var y=Fs(C),L=o.current,V="deltaX"in C?C.deltaX:L[0]-y[0],K="deltaY"in C?C.deltaY:L[1]-y[1],ae,te=C.target,G=Math.abs(V)>Math.abs(K)?"h":"v";if("touches"in C&&G==="h"&&te.type==="range")return!1;var H=window.getSelection(),he=H&&H.anchorNode,me=he?he===te||he.contains(te):!1;if(me)return!1;var Ce=n0(G,te);if(!Ce)return!0;if(Ce?ae=G:(ae=G==="v"?"h":"v",Ce=n0(G,te)),!Ce)return!1;if(!s.current&&"changedTouches"in C&&(V||K)&&(s.current=ae),!ae)return!0;var Be=s.current||ae;return H6(Be,T,C,Be==="h"?V:K)},[]),b=At.useCallback(function(C){var T=C;if(!(!Rl.length||Rl[Rl.length-1]!==d)){var y="deltaY"in T?a0(T):Fs(T),L=l.current.filter(function(ae){return ae.name===T.type&&(ae.target===T.target||T.target===ae.shadowParent)&&V6(ae.delta,y)})[0];if(L&&L.should){T.cancelable&&T.preventDefault();return}if(!L){var V=(f.current.shards||[]).map(l0).filter(Boolean).filter(function(ae){return ae.contains(T.target)}),K=V.length>0?h(T,V[0]):!f.current.noIsolation;K&&T.cancelable&&T.preventDefault()}}},[]),m=At.useCallback(function(C,T,y,L){var V={name:C,delta:T,target:y,should:L,shadowParent:J6(y)};l.current.push(V),setTimeout(function(){l.current=l.current.filter(function(K){return K!==V})},1)},[]),v=At.useCallback(function(C){o.current=Fs(C),s.current=void 0},[]),w=At.useCallback(function(C){m(C.type,a0(C),C.target,h(C,r.lockRef.current))},[]),k=At.useCallback(function(C){m(C.type,Fs(C),C.target,h(C,r.lockRef.current))},[]);At.useEffect(function(){return Rl.push(d),r.setCallbacks({onScrollCapture:w,onWheelCapture:w,onTouchMoveCapture:k}),document.addEventListener("wheel",b,Nl),document.addEventListener("touchmove",b,Nl),document.addEventListener("touchstart",v,Nl),function(){Rl=Rl.filter(function(C){return C!==d}),document.removeEventListener("wheel",b,Nl),document.removeEventListener("touchmove",b,Nl),document.removeEventListener("touchstart",v,Nl)}},[]);var A=r.removeScrollBar,P=r.inert;return At.createElement(At.Fragment,null,P?At.createElement(d,{styles:Q6(c)}):null,A?At.createElement(L6,{noRelative:r.noRelative,gapMode:r.gapMode}):null)}function J6(r){for(var l=null;r!==null;)r instanceof ShadowRoot&&(l=r.host,r=r.host),r=r.parentNode;return l}var Y6=C6(zv,G6),Uv=Xg.forwardRef(function(r,l){return Xg.createElement(nu,qr({},r,{ref:l,sideCar:Y6}))});Uv.classNames=nu.classNames;var Z6=Uv,X6=function(r){if(typeof document>"u")return null;var l=Array.isArray(r)?r[0]:r;return l.ownerDocument.body},Ol=new WeakMap,Ds=new WeakMap,As={},Nd=0,$v=function(r){return r&&(r.host||$v(r.parentNode))},eE=function(r,l){return l.map(function(o){if(r.contains(o))return o;var s=$v(o);return s&&r.contains(s)?s:(console.error("aria-hidden",o,"in not contained inside",r,". Doing nothing"),null)}).filter(function(o){return!!o})},tE=function(r,l,o,s){var c=eE(l,Array.isArray(r)?r:[r]);As[o]||(As[o]=new WeakMap);var d=As[o],f=[],h=new Set,b=new Set(c),m=function(w){!w||h.has(w)||(h.add(w),m(w.parentNode))};c.forEach(m);var v=function(w){!w||b.has(w)||Array.prototype.forEach.call(w.children,function(k){if(h.has(k))v(k);else try{var A=k.getAttribute(s),P=A!==null&&A!=="false",C=(Ol.get(k)||0)+1,T=(d.get(k)||0)+1;Ol.set(k,C),d.set(k,T),f.push(k),C===1&&P&&Ds.set(k,!0),T===1&&k.setAttribute(o,"true"),P||k.setAttribute(s,"true")}catch(y){console.error("aria-hidden: cannot operate on ",k,y)}})};return v(l),h.clear(),Nd++,function(){f.forEach(function(w){var k=Ol.get(w)-1,A=d.get(w)-1;Ol.set(w,k),d.set(w,A),k||(Ds.has(w)||w.removeAttribute(s),Ds.delete(w)),A||w.removeAttribute(o)}),Nd--,Nd||(Ol=new WeakMap,Ol=new WeakMap,Ds=new WeakMap,As={})}},rE=function(r,l,o){o===void 0&&(o="data-aria-hidden");var s=Array.from(Array.isArray(r)?r:[r]),c=l||X6(r);return c?(s.push.apply(s,Array.from(c.querySelectorAll("[aria-live], script"))),tE(s,c,o,"aria-hidden")):function(){return null}},nr=ne(Fe(),1),o0=ne(dt(),1);function nE(r){let l=aE(r),o=nr.forwardRef((s,c)=>{let{children:d,...f}=s,h=nr.Children.toArray(d),b=h.find(oE);if(b){let m=b.props.children,v=h.map(w=>w===b?nr.Children.count(m)>1?nr.Children.only(null):nr.isValidElement(m)?m.props.children:null:w);return(0,o0.jsx)(l,{...f,ref:c,children:nr.isValidElement(m)?nr.cloneElement(m,void 0,v):null})}return(0,o0.jsx)(l,{...f,ref:c,children:d})});return o.displayName=`${r}.Slot`,o}function aE(r){let l=nr.forwardRef((o,s)=>{let{children:c,...d}=o;if(nr.isValidElement(c)){let f=sE(c),h=iE(d,c.props);return c.type!==nr.Fragment&&(h.ref=s?Ks(s,f):f),nr.cloneElement(c,h)}return nr.Children.count(c)>1?nr.Children.only(null):null});return l.displayName=`${r}.SlotClone`,l}var lE=Symbol("radix.slottable");function oE(r){return nr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===lE}function iE(r,l){let o={...l};for(let s in l){let c=r[s],d=l[s];/^on[A-Z]/.test(s)?c&&d?o[s]=(...f)=>{let h=d(...f);return c(...f),h}:c&&(o[s]=c):s==="style"?o[s]={...c,...d}:s==="className"&&(o[s]=[c,d].filter(Boolean).join(" "))}return{...r,...o}}function sE(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}var it=ne(dt(),1),au="Dialog",[qv]=w2(au),[uE,Pr]=qv(au),Wv=r=>{let{__scopeDialog:l,children:o,open:s,defaultOpen:c,onOpenChange:d,modal:f=!0}=r,h=bt.useRef(null),b=bt.useRef(null),[m,v]=D2({prop:s,defaultProp:c??!1,onChange:d,caller:au});return(0,it.jsx)(uE,{scope:l,triggerRef:h,contentRef:b,contentId:Ed(),titleId:Ed(),descriptionId:Ed(),open:m,onOpenChange:v,onOpenToggle:bt.useCallback(()=>v(w=>!w),[v]),modal:f,children:o})};Wv.displayName=au;var Hv="DialogTrigger",cE=bt.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=Pr(Hv,o),d=za(l,c.triggerRef);return(0,it.jsx)(xn.button,{type:"button","aria-haspopup":"dialog","aria-expanded":c.open,"aria-controls":c.contentId,"data-state":uf(c.open),...s,ref:d,onClick:ra(r.onClick,c.onOpenToggle)})});cE.displayName=Hv;var of="DialogPortal",[dE,Vv]=qv(of,{forceMount:void 0}),Qv=r=>{let{__scopeDialog:l,forceMount:o,children:s,container:c}=r,d=Pr(of,l);return(0,it.jsx)(dE,{scope:l,forceMount:o,children:bt.Children.map(s,f=>(0,it.jsx)(ru,{present:o||d.open,children:(0,it.jsx)(Ov,{asChild:!0,container:c,children:f})}))})};Qv.displayName=of;var Ws="DialogOverlay",Kv=bt.forwardRef((r,l)=>{let o=Vv(Ws,r.__scopeDialog),{forceMount:s=o.forceMount,...c}=r,d=Pr(Ws,r.__scopeDialog);return d.modal?(0,it.jsx)(ru,{present:s||d.open,children:(0,it.jsx)(pE,{...c,ref:l})}):null});Kv.displayName=Ws;var fE=nE("DialogOverlay.RemoveScroll"),pE=bt.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=Pr(Ws,o);return(0,it.jsx)(Z6,{as:fE,allowPinchZoom:!0,shards:[c.contentRef],children:(0,it.jsx)(xn.div,{"data-state":uf(c.open),...s,ref:l,style:{pointerEvents:"auto",...s.style}})})}),Ta="DialogContent",Gv=bt.forwardRef((r,l)=>{let o=Vv(Ta,r.__scopeDialog),{forceMount:s=o.forceMount,...c}=r,d=Pr(Ta,r.__scopeDialog);return(0,it.jsx)(ru,{present:s||d.open,children:d.modal?(0,it.jsx)(hE,{...c,ref:l}):(0,it.jsx)(mE,{...c,ref:l})})});Gv.displayName=Ta;var hE=bt.forwardRef((r,l)=>{let o=Pr(Ta,r.__scopeDialog),s=bt.useRef(null),c=za(l,o.contentRef,s);return bt.useEffect(()=>{let d=s.current;if(d)return rE(d)},[]),(0,it.jsx)(Jv,{...r,ref:c,trapFocus:o.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:ra(r.onCloseAutoFocus,d=>{var f;d.preventDefault(),(f=o.triggerRef.current)==null||f.focus()}),onPointerDownOutside:ra(r.onPointerDownOutside,d=>{let f=d.detail.originalEvent,h=f.button===0&&f.ctrlKey===!0;(f.button===2||h)&&d.preventDefault()}),onFocusOutside:ra(r.onFocusOutside,d=>d.preventDefault())})}),mE=bt.forwardRef((r,l)=>{let o=Pr(Ta,r.__scopeDialog),s=bt.useRef(!1),c=bt.useRef(!1);return(0,it.jsx)(Jv,{...r,ref:l,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:d=>{var f,h;(f=r.onCloseAutoFocus)==null||f.call(r,d),d.defaultPrevented||(s.current||((h=o.triggerRef.current)==null||h.focus()),d.preventDefault()),s.current=!1,c.current=!1},onInteractOutside:d=>{var h,b;(h=r.onInteractOutside)==null||h.call(r,d),d.defaultPrevented||(s.current=!0,d.detail.originalEvent.type==="pointerdown"&&(c.current=!0));let f=d.target;(b=o.triggerRef.current)!=null&&b.contains(f)&&d.preventDefault(),d.detail.originalEvent.type==="focusin"&&c.current&&d.preventDefault()}})}),Jv=bt.forwardRef((r,l)=>{let{__scopeDialog:o,trapFocus:s,onOpenAutoFocus:c,onCloseAutoFocus:d,...f}=r,h=Pr(Ta,o),b=bt.useRef(null),m=za(l,b);return f6(),(0,it.jsxs)(it.Fragment,{children:[(0,it.jsx)(Nv,{asChild:!0,loop:!0,trapped:s,onMountAutoFocus:c,onUnmountAutoFocus:d,children:(0,it.jsx)(Bv,{role:"dialog",id:h.contentId,"aria-describedby":h.descriptionId,"aria-labelledby":h.titleId,"data-state":uf(h.open),...f,ref:m,onDismiss:()=>h.onOpenChange(!1)})}),(0,it.jsxs)(it.Fragment,{children:[(0,it.jsx)(gE,{titleId:h.titleId}),(0,it.jsx)(bE,{contentRef:b,descriptionId:h.descriptionId})]})]})}),sf="DialogTitle",Yv=bt.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=Pr(sf,o);return(0,it.jsx)(xn.h2,{id:c.titleId,...s,ref:l})});Yv.displayName=sf;var Zv="DialogDescription",Xv=bt.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=Pr(Zv,o);return(0,it.jsx)(xn.p,{id:c.descriptionId,...s,ref:l})});Xv.displayName=Zv;var eb="DialogClose",tb=bt.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=Pr(eb,o);return(0,it.jsx)(xn.button,{type:"button",...s,ref:l,onClick:ra(r.onClick,()=>c.onOpenChange(!1))})});tb.displayName=eb;function uf(r){return r?"open":"closed"}var rb="DialogTitleWarning",[c7,nb]=k2(rb,{contentName:Ta,titleName:sf,docsSlug:"dialog"}),gE=({titleId:r})=>{let l=nb(rb),o=`\`${l.contentName}\` requires a \`${l.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${l.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${l.docsSlug}`;return bt.useEffect(()=>{r&&(document.getElementById(r)||console.error(o))},[o,r]),null},vE="DialogDescriptionWarning",bE=({contentRef:r,descriptionId:l})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${nb(vE).contentName}}.`;return bt.useEffect(()=>{var c;let s=(c=r.current)==null?void 0:c.getAttribute("aria-describedby");l&&s&&(document.getElementById(l)||console.warn(o))},[o,r,l]),null},yE=Wv,kE=Qv,wE=Kv,xE=Gv,EE=Yv,CE=Xv,SE=tb,mr=ne(dt(),1);function cf({...r}){return(0,mr.jsx)(yE,{"data-slot":"dialog",...r})}function FE({...r}){let l=Os.useContext(Vd);return l?(0,mr.jsx)(kE,{"data-slot":"dialog-portal",container:l,...r}):null}function DE({children:r}){let l=Os.useContext(Vd),[o,s]=Os.useState(!1);return Os.useEffect(()=>s(!0),[]),o&&l?(0,y2.createPortal)(r,l):null}function AE({className:r,...l}){return(0,mr.jsx)(wE,{"data-slot":"dialog-overlay",className:Vt("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",r),...l})}function df({className:r,children:l,showCloseButton:o=!0,singleContainer:s=!1,...c}){return(0,mr.jsxs)(s?DE:FE,{"data-slot":"dialog-portal",children:[(0,mr.jsx)(AE,{}),(0,mr.jsxs)(xE,{"data-slot":"dialog-content",className:Vt("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",r),...c,children:[l,o&&(0,mr.jsxs)(SE,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,mr.jsx)(yv,{}),(0,mr.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function BE({className:r,...l}){return(0,mr.jsx)("div",{"data-slot":"dialog-header",className:Vt("flex flex-col gap-2 text-center sm:text-left",r),...l})}function ab({className:r,...l}){return(0,mr.jsx)("div",{"data-slot":"dialog-footer",className:Vt("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",r),...l})}function ff({className:r,...l}){return(0,mr.jsx)(EE,{"data-slot":"dialog-title",className:Vt("text-lg leading-none font-semibold",r),...l})}function pf({className:r,...l}){return(0,mr.jsx)(CE,{"data-slot":"dialog-description",className:Vt("text-muted-foreground text-sm",r),...l})}var Le=ne(dt(),1),Rd="image/jpeg,image/png,image/webp",_E={camera:"拍照入口",album:"相册或文件",paste:"剪贴板",drop:"拖放"};function NE(r){var o;let l=r;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((l==null?void 0:l.code)||"")||[502,504].includes(((o=l==null?void 0:l.response)==null?void 0:o.status)||0)?"暂未收到照片保存回执，可点击重试上传。":hr(r)}function RE({target:r,name:l,photos:o=[],canUpload:s,onBusy:c,onPhotoSaved:d,children:f}){let h=(0,zr.useRef)(null),b=(0,zr.useRef)(null),m=(0,zr.useRef)(null),[v,w]=(0,zr.useState)(!1),[k,A]=(0,zr.useState)(!1),[P,C]=(0,zr.useState)([]),[T,y]=(0,zr.useState)(""),[L,V]=(0,zr.useState)(""),[K,ae]=(0,zr.useState)(null),te=o.length>=6,G=te?"已达到每条 6 张照片上限":void 0,H=!s||v||te||P.length>0;(0,zr.useEffect)(()=>()=>{var Y;return(Y=m.current)==null?void 0:Y.abort()},[]);async function he(Y){if(!s||m.current||!Y.length)return;let ke=new AbortController;m.current=ke,w(!0),y(""),V(""),C([]),c(!0);let fe=0;try{for(;fe<Y.length;fe++){let _=Y[fe],M=await n2(r,_.file,_.source,_.id,ke.signal);d(r,M)}V(`已保存 ${Y.length} 张`)}catch(_){ke.signal.aborted||(C(Y.slice(fe)),y(`${Y[fe].file.name}：${NE(_)}`))}finally{m.current=null,w(!1),c(!1)}}function me(Y,ke){if(!Y.length||H||m.current)return;if(V(""),Y.length+o.length>6){y(`每条记录最多 6 张，还可添加 ${6-o.length} 张。`);return}let fe=Y.find(_=>!Rd.split(",").includes(_.type)||!_.size||_.size>10485760);if(fe){y(`${fe.name}：请选择 JPEG、PNG 或 WebP 图片，每张不超过 ${10485760/1024/1024} MB。`);return}he(Y.map(_=>({file:_,source:ke,id:Ml()})))}function Ce(Y){if(!Y.currentTarget.contains(Y.target))return;let ke=Array.from(Y.clipboardData.files),fe=ke.length?ke:Array.from(Y.clipboardData.items).filter(_=>_.kind==="file").map(_=>_.getAsFile()).filter(_=>_!==null);fe.length&&!H&&(Y.preventDefault(),me(fe,"paste"))}function Be(Y){Y.dataTransfer.types.includes("Files")&&(Y.preventDefault(),A(!1),Y.currentTarget.contains(Y.target)&&me(Array.from(Y.dataTransfer.files),"drop"))}return(0,Le.jsxs)("article",{className:`stocktake-row stocktake-photo-row${k?" is-dragging":""}`,"aria-label":`${l}盘点`,tabIndex:s?0:void 0,onPaste:Ce,onDrop:Be,onDragOver:Y=>{!Y.dataTransfer.types.includes("Files")||!Y.currentTarget.contains(Y.target)||(Y.preventDefault(),Y.dataTransfer.dropEffect=H?"none":"copy",H||A(!0))},onDragLeave:Y=>{(!(Y.relatedTarget instanceof Node)||!Y.currentTarget.contains(Y.relatedTarget))&&A(!1)},children:[f((0,Le.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${l}核验照片`,title:G,children:[o.length>0&&(0,Le.jsx)("div",{className:"stocktake-evidence-strip",children:o.map((Y,ke)=>(0,Le.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`查看${l}第 ${ke+1} 张核验照片`,onClick:()=>ae(Y),children:[(0,Le.jsx)(i0,{url:Mg(r,Y.id,"thumbnail"),thumbnail:!0}),ke===0&&o.length>1&&(0,Le.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:o.length})]},Y.id))}),s&&(0,Le.jsxs)(Le.Fragment,{children:[(0,Le.jsx)("input",{ref:h,type:"file",hidden:!0,accept:Rd,capture:"environment",disabled:H,"aria-label":`拍摄${l}核验照片`,onChange:Y=>{let ke=Array.from(Y.target.files||[]);Y.target.value="",me(ke,"camera")}}),(0,Le.jsx)("input",{ref:b,type:"file",hidden:!0,accept:Rd,multiple:!0,disabled:H,"aria-label":`选择${l}核验照片`,onChange:Y=>{let ke=Array.from(Y.target.files||[]);Y.target.value="",me(ke,"album")}}),P.length>0?(0,Le.jsxs)(Le.Fragment,{children:[(0,Le.jsx)(Me,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"重试上传",title:"重试上传",onClick:()=>void he(P),children:(0,Le.jsx)(Vx,{})}),(0,Le.jsx)(Me,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"取消重试",title:"取消重试",onClick:()=>{C([]),y("")},children:(0,Le.jsx)(yv,{})})]}):(0,Le.jsxs)(Le.Fragment,{children:[(0,Le.jsx)(Me,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"拍照","aria-description":G,title:G||"拍摄核验照片",disabled:H,onClick:()=>{var Y;return(Y=h.current)==null?void 0:Y.click()},children:v?(0,Le.jsx)(Tl,{className:"animate-spin","aria-hidden":"true"}):(0,Le.jsx)(_x,{"aria-hidden":"true"})}),(0,Le.jsx)(Me,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"选照片","aria-description":G,title:G||"从相册或文件选择照片",disabled:H,onClick:()=>{var Y;return(Y=b.current)==null?void 0:Y.click()},children:(0,Le.jsx)(Ix,{"aria-hidden":"true"})})]})]}),(0,Le.jsx)("span",{role:"status",className:"sr-only",children:v?"保存照片中":L})]})),T&&(0,Le.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:T}),K&&(0,Le.jsx)(cf,{open:!0,onOpenChange:Y=>{Y||ae(null)},children:(0,Le.jsxs)(df,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,Le.jsxs)(BE,{children:[(0,Le.jsxs)(ff,{children:[l," · 核验照片"]}),(0,Le.jsxs)(pf,{children:[_E[K.source]," · ",K.uploadedBy," · 登记于 ",new Date(K.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,Le.jsx)(i0,{url:Mg(r,K.id,"original")})]})})]})}function i0({url:r,thumbnail:l=!1}){let[o,s]=(0,zr.useState)(!1);return o?l?(0,Le.jsx)(Px,{"aria-hidden":"true"}):(0,Le.jsxs)("div",{className:"stocktake-evidence-status",children:["照片加载失败 ",(0,Le.jsx)(Me,{variant:"outline",onClick:()=>s(!1),children:"重新加载"})]}):(0,Le.jsx)("img",{src:r,alt:l?"":"带水印的抽盘核验照片",loading:l?"lazy":void 0,decoding:"async",onError:()=>s(!0),className:l?"":"mx-auto max-h-[65dvh] max-w-full object-contain"})}var we=ne(dt(),1),OE=(0,er.memo)(function({line:r,month:l,scope:o="sample",readOnly:s,syncWorkerEnabled:c,searchPeople:d,onSaved:f,onPhotoSaved:h,onBusy:b,drafts:m}){let v=Qs(),w=ja(v,"update",r.inventory),k=ja(v,"confirm",r.inventory),A=`${o}:${l}:${r.inventory.building}:${r.inventory.recordId}`,P=r.status==="confirmed"||s||!w&&!k?void 0:m.get(A),C=r.inventory.unit,T=P&&!P.retry&&Od(r,P)?{...P,baseVersion:r.version,quantityUnit:C,quantity:""}:P,[y,L]=(0,er.useState)((T==null?void 0:T.quantity)??(r.actualQuantity===null?"":String(r.actualQuantity))),[V,K]=(0,er.useState)(T?T.person:r.confirmer),[ae,te]=(0,er.useState)(!1),[G,H]=(0,er.useState)((T==null?void 0:T.note)??r.note),[,he]=(0,er.useState)(0),[me,Ce]=(0,er.useState)(T!=null&&T.retry?"error":"ready"),[Be,Y]=(0,er.useState)(null),[ke,fe]=(0,er.useState)(T!=null&&T.retry?"上次保存结果待核对，请使用原请求重试。":""),_=c0(r,{quantity:y,person:V,note:G}),M=(0,er.useRef)(!1),B=(0,er.useRef)((T==null?void 0:T.retry)??null),[ge,ve]=(0,er.useState)(r.version);ge!==r.version&&(ve(r.version),!T&&!B.current&&(L(r.actualQuantity===null?"":String(r.actualQuantity)),K(r.confirmer),H(r.note))),(0,er.useEffect)(()=>{if(s||!w&&!k)return;if(!_&&!B.current){m.delete(A);return}m.set(A,{baseVersion:(T==null?void 0:T.baseVersion)??r.version,quantityUnit:B.current?T==null?void 0:T.quantityUnit:C,quantity:y,person:V,note:G,dirty:_,retry:B.current});let st=m instanceof tr?m.issue(A):"";st&&(fe(st),Ce("error"))},[m,A,y,V,G,_,C,s,w,k]),(0,er.useEffect)(()=>{r.status==="confirmed"&&(L(String(r.actualQuantity)),K(r.confirmer),H(r.note),m instanceof tr?m.clearConfirmed(A):m.delete(A))},[r.status,r.actualQuantity,r.confirmer,r.note,m,A]);let se=!!B.current,x;try{x=B.current?JSON.parse(B.current.signature)[0]:void 0}catch{}let j=m instanceof tr?m.issue(A):"",q=o==="review"&&m instanceof tr&&!!m.readTask(`bulk:review:${l}:${r.inventory.building}`),ee=(T==null?void 0:T.baseVersion)!==void 0&&T.baseVersion!==r.version&&!se,J=ae||!!q||s||!w&&!k||r.status==="confirmed"||me==="submitting"||m instanceof tr&&m.recoveryBlocked(A)||ee,Z=!s&&(w||k)&&!q&&!se&&me!=="submitting"&&!(m instanceof tr&&m.recoveryBlocked(A)),xe=!!q||se||ee||!!j||s||!w&&!k||r.status==="confirmed"||me==="submitting",ze=y.trim()&&Number.isFinite(Number(y))?Math.round((Number(y)-r.inventory.quantity)*1e3)/1e3:null,Ie=()=>{Ce("ready"),fe("")};async function tt(st){var nt;if(M.current||J||B.current&&x!==st)return;let ft=!!B.current;if(st==="confirm"?!k:!w)return;let He;try{if(He=B.current?B.current.request.actualQuantity:d0(y),st==="confirm"&&!B.current){if(He===null)throw new Error("请填写实际数量");if(!V)throw new Error("请从在职员工中选择确认人");if(ze!==0&&!G.trim())throw new Error("请填写差异说明")}}catch($e){Ce("error"),fe(hr($e));return}let X={scope:o,month:l,building:r.inventory.building,recordId:r.inventory.recordId,expectedVersion:r.version,actualQuantity:He,confirmer:V,note:G};B.current=g2(st,X,B.current,()=>Ml()),m.set(A,{quantityUnit:ft?T==null?void 0:T.quantityUnit:C,quantity:y,person:V,note:G,dirty:_,retry:B.current});try{m instanceof tr&&m.assertSaved(A)}catch($e){ft||(B.current=null,m.set(A,{baseVersion:r.version,quantityUnit:C,quantity:y,person:V,note:G,dirty:_,retry:null})),Ce("error"),fe(hr($e));return}M.current=!0,Ce("submitting"),Y(st),fe(""),b(r.inventory.recordId,!0);try{let $e=await d2(st,B.current.request);B.current=null,v2(m,A,$e.line,{quantity:$e.line.inventory.unit===C?y:"",person:V,note:G}),f($e.line,$e.sheetVersion);let yt=m instanceof tr?m.issue(A):"";fe(yt),Ce(yt?"error":"success")}catch($e){let yt=(nt=$e==null?void 0:$e.response)==null?void 0:nt.status;!ft&&yt&&[400,403,404,409,422].includes(yt)&&(B.current=null,m.set(A,{baseVersion:r.version,quantityUnit:C,quantity:y,person:V,note:G,dirty:_,retry:null})),Ce("error"),fe(hr($e))}finally{M.current=!1,Y(null),b(r.inventory.recordId,!1)}}let rt=st=>{var ft,He;return(0,we.jsxs)(we.Fragment,{children:[(0,we.jsxs)("div",{className:"stocktake-item",children:[(0,we.jsxs)("div",{className:st?"stocktake-item-top":void 0,children:[(0,we.jsx)("strong",{title:r.inventory.name,children:r.inventory.name}),st]}),(0,we.jsx)("small",{children:[r.inventory.sku,r.inventory.specification].filter(Boolean).join(" · ")}),(0,we.jsx)("span",{className:"stocktake-mobile-location",children:r.inventory.location})]}),(0,we.jsx)("span",{className:"stocktake-location",children:r.inventory.location||"—"}),(0,we.jsx)("div",{className:"stocktake-reasons",children:r.reasons.map(X=>(0,we.jsx)(Qo,{variant:"outline",className:X==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:X==="random"?"抽查":"变动"},X))}),(0,we.jsxs)("div",{className:"stocktake-number",children:[(0,we.jsx)("span",{className:"stocktake-mobile-label",children:"台账"}),r.inventory.quantity,(0,we.jsx)("small",{children:r.inventory.unit})]}),(0,we.jsxs)("label",{children:[(0,we.jsx)("span",{className:"stocktake-mobile-label",children:"实盘"}),r.quantityReviewRequired&&(0,we.jsxs)("small",{children:["单位已变更，请按",C||"新单位","重新填写数量"]}),(0,we.jsx)(Ll,{"aria-label":`${r.inventory.name}实际数量`,inputMode:"decimal",value:y,placeholder:"数量",disabled:xe,onChange:X=>{L(X.target.value),Ie()}})]}),(0,we.jsxs)("div",{className:`stocktake-number ${ze?"stocktake-difference":""}`,children:[(0,we.jsx)("span",{className:"stocktake-mobile-label",children:"差异"}),ze===null?"—":ze>0?`+${ze}`:ze]}),(0,we.jsxs)("div",{className:"stocktake-confirmer",children:[(0,we.jsx)("span",{className:"stocktake-mobile-label",children:"确认人"}),r.status==="confirmed"?(0,we.jsxs)("span",{children:[(ft=r.confirmer)==null?void 0:ft.name,(0,we.jsx)("small",{className:"stocktake-confirmed-time",children:r.confirmedAt?new Date(r.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,we.jsx)(Cv,{label:`${r.inventory.name}确认人`,value:V,disabled:xe,search:d,onChange:X=>{K(X),Ie()}})]}),(0,we.jsx)("div",{className:"stocktake-row-actions",children:r.status==="confirmed"?c&&((He=r.sync)==null?void 0:He.status)==="error"?(0,we.jsx)(Qo,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"已确认 · 结果待核对"}):c&&r.sync&&r.sync.status!=="success"?(0,we.jsx)(Qo,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"已确认 · 后台同步中"}):(0,we.jsx)(Qo,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"已确认"}):(0,we.jsxs)(we.Fragment,{children:[w&&(0,we.jsx)(Me,{size:"sm",variant:"ghost",disabled:J||!w||se&&x!=="draft",onClick:()=>void tt("draft"),children:me==="submitting"&&Be==="draft"?"暂存中":se&&x==="draft"?"核对原暂存":"暂存"}),k&&(0,we.jsx)(Me,{size:"sm",disabled:J||!k||se&&x!=="confirm",onClick:()=>void tt("confirm"),children:me==="submitting"&&Be==="confirm"?"确认中":se&&x==="confirm"?"核对原确认":"确认"})]})}),(G.length>0||ze!==null&&ze!==0)&&(0,we.jsxs)("label",{className:"stocktake-line-note",children:[(0,we.jsx)("span",{children:"差异说明"}),(0,we.jsx)(Ll,{"aria-label":`${r.inventory.name}差异说明`,value:G,disabled:xe,maxLength:1e3,onChange:X=>{H(X.target.value),Ie()}})]}),q&&(0,we.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"本楼批量请求结果待核对，请打开批量确认查询原任务。"}),se&&x==="refresh-line"&&(0,we.jsx)(Me,{size:"sm",variant:"outline",disabled:J||!w,onClick:()=>void tt("refresh-line"),children:"核对原台账刷新"}),j&&(0,we.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[j,m instanceof tr&&m.canDiscardObsoleteDraft(A)&&(0,we.jsx)(Me,{size:"sm",variant:"outline",disabled:s||!w&&!k||!!q||se||me==="submitting",onClick:()=>{if(!(s||!w&&!k||q||se||me==="submitting")){if(!m.discardObsoleteDraft(A)){fe("旧草稿未能清理，原记录已保留"),Ce("error");return}L(r.actualQuantity===null?"":String(r.actualQuantity)),K(r.confirmer),H(r.note),fe(""),Ce("ready"),he(X=>X+1)}},children:"放弃旧草稿，重新核对"})]}),ee&&(0,we.jsxs)("div",{role:"alert",children:["服务器盘点数据已更新，原草稿已保留。",(0,we.jsx)(Me,{variant:"outline",size:"sm",disabled:!Z,onClick:()=>{if(!b2(m,A,Z)){fe("原草稿未能清理，内容已保留，请重试"),Ce("error");return}L(r.actualQuantity===null?"":String(r.actualQuantity)),K(r.confirmer),H(r.note),fe(""),Ce("ready")},children:"使用服务器最新数据"})]}),(_||me==="error"||me==="success")&&r.status!=="confirmed"&&(0,we.jsx)("div",{className:"stocktake-line-feedback",role:me==="error"?"alert":"status",children:me==="error"?(0,we.jsxs)(we.Fragment,{children:[(0,we.jsx)("span",{children:ke}),w&&!se&&ke.includes("库存已变化")&&(0,we.jsx)(Me,{size:"sm",variant:"outline",onClick:()=>void tt("refresh-line"),children:"更新台账数量"})]}):me==="success"&&!_?"草稿已保存":_?"未保存":null})]})};return o==="sample"?(0,we.jsx)(RE,{target:{month:l,building:r.inventory.building,recordId:r.inventory.recordId},name:r.inventory.name,photos:r.photos,canUpload:!xe&&w,onBusy:st=>{te(st),b(`photo:${A}`,st)},onPhotoSaved:h,children:rt}):(0,we.jsx)("article",{className:"stocktake-row","aria-label":`${r.inventory.name}盘点`,children:rt()})}),jl=ne(dt(),1);function jE({month:r,onChange:l,label:o,disabled:s=!1}){let c=Hd();return(0,jl.jsxs)("div",{role:"group","aria-label":`${o}切换`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,jl.jsx)(Me,{variant:"ghost",size:"icon-sm","aria-label":`${o}上个月`,disabled:s||r<="2000-01",onClick:()=>l(ng(r,-1)),children:(0,jl.jsx)(vv,{})}),(0,jl.jsx)(Ll,{"aria-label":o,type:"month",value:r,min:"2000-01",max:c,disabled:s,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:d=>{let f=d.target.value;f&&u0(f,c)===f&&l(f)}}),(0,jl.jsx)(Me,{variant:"ghost",size:"icon-sm","aria-label":`${o}下个月`,disabled:s||r>=c,onClick:()=>l(ng(r,1)),children:(0,jl.jsx)(bv,{})})]})}var Zn=ne(Fe(),1),ct=ne(dt(),1);function TE({open:r,onOpenChange:l,sheet:o,drafts:s,searchPeople:c,onSubmitting:d,onSaved:f,onAccepted:h}){var ke,fe,_,M;let b=s instanceof tr?s:null,m=`bulk:review:${o.month}:${o.building}`,v=b==null?void 0:b.readTask(m),w=(ke=v==null?void 0:v.retry)==null?void 0:ke.request,k=!v||!!(w&&w.month===o.month&&w.building===o.building&&w.scope==="review"&&typeof w.clientMutationId=="string"&&Array.isArray(w.lines)||!w&&((fe=v.accepted)==null?void 0:fe.month)===o.month&&((_=v.accepted)==null?void 0:_.building)===o.building&&typeof((M=v.accepted)==null?void 0:M.id)=="string"),[A,P]=(0,Zn.useState)(k&&(w==null?void 0:w.confirmer)||null),[C,T]=(0,Zn.useState)("ready"),[y,L]=(0,Zn.useState)(""),[V,K]=(0,Zn.useState)([]),ae=(0,Zn.useRef)(!1),te=(0,Zn.useRef)(k&&(v==null?void 0:v.accepted)||null),G=(0,Zn.useRef)(k&&(v==null?void 0:v.retry)||null),H=o.lines.filter(B=>B.status==="draft"),he=Ba(Qs(),"confirm",H);(0,Zn.useEffect)(()=>{var B;r&&(T("ready"),L(""),o.bulkTask&&["queued","running"].includes(o.bulkTask.status)?(te.current=o.bulkTask,P(o.bulkTask.confirmer||null),Be()):(B=o.bulkTask)!=null&&B.confirmer&&P(o.bulkTask.confirmer))},[r]);let me=B=>`review:${o.month}:${o.building}:${B}`,Ce=B=>{var se,x,j;let ge=((se=te.current)==null?void 0:se.status)==="success"?te.current.failures??[]:((x=B.latestBulk)==null?void 0:x.failures)??[],ve=((j=G.current)==null?void 0:j.request.lines.map(q=>q.recordId))??H.map(q=>q.inventory.recordId);for(let q of xk(B.lines,ve,ge))s.delete(me(q));G.current=null,te.current=null,b==null||b.deleteTask(m),f(B),K(ge),T("success")};async function Be(){var ge,ve;if(ae.current)return;if(!k||b!=null&&b.recoveryBlocked(m)){L((b==null?void 0:b.issue(m))||"原批量请求记录无法核验，请联系管理员；原记录已保留"),T("error");return}let B=!!(G.current||te.current);L("");try{let se=J=>{te.current=J.status==="error"?null:J,b==null||b.saveTask(m,{retry:G.current,accepted:te.current}),T("accepted"),h==null||h(J)};if(te.current){ae.current=!0,T("accepted"),d(!0);let J=await Ev(te.current,se);Ce(J);return}if(!G.current&&H.some(J=>{var Z;return(Z=s.get(me(J.inventory.recordId)))==null?void 0:Z.retry}))throw new Error("请先核对原单条盘点请求，再办理批量确认");if(!he)throw new Error("当前权限不能确认所选盘点条目");if(!A)throw new Error("请从在职员工中选择确认人");let x=((ge=G.current)==null?void 0:ge.request.lines)||Ak(o,s),j={scope:"review",month:o.month,building:o.building,expectedVersion:o.version,confirmer:A,lines:x},q=JSON.stringify(j);G.current||(G.current={signature:q,request:{...j,clientMutationId:Ml()}}),b==null||b.saveTask(m,{retry:G.current,accepted:te.current}),b==null||b.assertSaved(m),ae.current=!0,T("submitting"),d(!0);let ee=await i2(G.current.request,se);Ce(ee)}catch(se){let x=(ve=se==null?void 0:se.response)==null?void 0:ve.status;G.current&&!B&&!te.current&&(!ae.current||x&&[400,403,404,409,422].includes(x))&&(G.current=null,b==null||b.deleteTask(m)),L(hr(se)),T("error")}finally{ae.current=!1,d(!1)}}let Y=B=>{C==="submitting"||C==="accepted"||(B&&(T("ready"),L("")),l(B))};return(0,ct.jsx)(cf,{open:r,onOpenChange:Y,children:(0,ct.jsxs)(df,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,ct.jsx)(ff,{children:C==="success"?V.length?"核盘部分确认":"核盘已确认":"一键确认库存核盘"}),(0,ct.jsx)(pf,{className:"sr-only",children:"确认当前楼栋全部待确认库存条目"}),C==="success"?V.length?(0,ct.jsxs)("div",{className:"space-y-2",children:[(0,ct.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[o.building,"库存核盘部分确认：",V.length," 项未确认，仍为草稿可单独重试；已确认项飞书同步中"]}),(0,ct.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:V.map(B=>(0,ct.jsxs)("li",{children:[B.name,"：",B.reason]},B.recordId))})]}):(0,ct.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[o.building,"库存核盘已确认，飞书同步中"]}):(0,ct.jsxs)(ct.Fragment,{children:[(0,ct.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,ct.jsxs)("span",{children:[o.month," · ",o.building]}),(0,ct.jsxs)("strong",{children:[H.length," 项待确认"]})]}),(0,ct.jsx)("p",{className:"text-sm text-slate-600",children:"确认本楼全部待确认条目（含其他分页）。手填数量保留，空白数量按台账补齐。"}),(0,ct.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,ct.jsx)("span",{children:"批量确认人"}),(0,ct.jsx)(Cv,{label:"批量确认人",value:A,onChange:P,search:c,disabled:C==="submitting"||C==="accepted"||!!G.current})]}),C==="accepted"&&(0,ct.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"请求已受理，正在核查人员和库存…"}),y&&(0,ct.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:y})]}),(0,ct.jsxs)(ab,{children:[(0,ct.jsx)(Me,{variant:"outline",disabled:C==="submitting"||C==="accepted",onClick:()=>Y(!1),children:C==="success"?"关闭":"取消"}),C!=="success"&&(0,ct.jsx)(Me,{disabled:C==="submitting"||C==="accepted"||!te.current&&!he||!H.length&&!te.current&&!G.current,onClick:()=>void Be(),children:C==="accepted"?"处理中…":C==="submitting"?"正在提交…":te.current?"查询处理结果":G.current?"核对原批量请求":"确认本楼全部条目"})]})]})})}var Vo=ne(Fe(),1),$t=ne(dt(),1);function zE({open:r,onOpenChange:l,sheet:o,onSubmitting:s,onSaved:c}){let d=mv(Qs(),o),[f,h]=(0,Vo.useState)("ready"),[b,m]=(0,Vo.useState)(""),v=(0,Vo.useRef)(!1),w=(0,Vo.useRef)(null);(0,Vo.useEffect)(()=>{r&&(h("ready"),m(""))},[r]);let k=o.latestBulk;async function A(){if(!(!d||v.current||!k||k.status!=="confirmed")){v.current=!0,h("submitting"),m(""),s(!0);try{(!w.current||w.current.batchId!==k.id||w.current.expectedVersion!==o.version)&&(w.current={month:o.month,building:o.building,scope:"review",expectedVersion:o.version,batchId:k.id,clientMutationId:Ml()}),c(await s2(w.current)),w.current=null,h("success")}catch(P){m(hr(P)),h("error")}finally{v.current=!1,s(!1)}}}return(0,$t.jsx)(cf,{open:r,onOpenChange:P=>{v.current||l(P)},children:(0,$t.jsxs)(df,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,$t.jsx)(ff,{children:f==="success"?"批量确认已撤销":"撤销最近一次批量确认"}),(0,$t.jsx)(pf,{className:"sr-only",children:"恢复本批条目的确认前草稿，保留其他确认记录"}),f==="success"?(0,$t.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"已恢复待盘，飞书同步中"}):(0,$t.jsxs)($t.Fragment,{children:[(0,$t.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,$t.jsxs)("span",{children:[o.month," · ",o.building]}),(0,$t.jsxs)("strong",{children:[(k==null?void 0:k.count)||0," 项"]})]}),(0,$t.jsxs)("p",{className:"text-sm text-slate-600",children:["确认人：",k==null?void 0:k.confirmer.name," ·"," ",k!=null&&k.confirmedAt?new Date(k.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"—"]}),(0,$t.jsx)("p",{className:"text-sm text-slate-600",children:"恢复这批条目确认前的数量、确认人和待盘状态。此前逐项确认的记录保留。"}),b&&(0,$t.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:b})]}),(0,$t.jsxs)(ab,{children:[(0,$t.jsx)(Me,{variant:"outline",disabled:f==="submitting",onClick:()=>l(!1),children:f==="success"?"关闭":"取消"}),f!=="success"&&(0,$t.jsx)(Me,{disabled:!d||f==="submitting"||(k==null?void 0:k.status)!=="confirmed",onClick:()=>void A(),children:f==="submitting"?"正在撤销…":"撤销本批确认"})]})]})})}var Q=ne(dt(),1),s0=50,PE=Hd;function LE({onBack:r,allowedBuildings:l=f0,month:o,onMonthChange:s,scope:c,onScopeChange:d,initialBuilding:f,onBuildingChange:h,initialFilter:b,drafts:m,readOnlyReason:v}){var eo;let w=Qs(),k=w.stocktakeReadOnly===!0,A=ja(w,"create"),P=f&&l.includes(f)?f:l[0],[C,T]=(0,ye.useState)(null),[y,L]=(0,ye.useState)(null),V=Ba(w,"confirm",(y==null?void 0:y.lines)||[]),K=Ba(w,"update",(y==null?void 0:y.lines)||[]),ae=mv(w,y),[te,G]=(0,ye.useState)("loading"),[H,he]=(0,ye.useState)(""),[me,Ce]=(0,ye.useState)(!1),[Be,Y]=(0,ye.useState)(null),ke=(0,ye.useRef)(!1),fe=(0,ye.useRef)(!0);(0,ye.useEffect)(()=>(fe.current=!0,()=>{fe.current=!1}),[]);let[_,M]=(0,ye.useState)(null),[B,ge]=(0,ye.useState)("idle"),[ve,se]=(0,ye.useState)(""),[x,j]=(0,ye.useState)(!1),[q,ee]=(0,ye.useState)(0),[J,Z]=(0,ye.useState)(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),[xe,ze]=(0,ye.useState)(""),[Ie,tt]=(0,ye.useState)(1),[rt,st]=(0,ye.useState)(new Set),ft=(0,ye.useRef)(0),He=(0,ye.useRef)(!1),X=(0,ye.useRef)(new Map),nt=(0,ye.useRef)(new Map),$e=(0,ye.useRef)(new Map),yt=(0,ye.useRef)(new Map),[En,Hr]=(0,ye.useState)(!1),[Ar,Kl]=(0,ye.useState)(!1),[Qe,Rt]=(0,ye.useState)(null),[Pa,Cn]=(0,ye.useState)(""),[Gl,oa]=(0,ye.useState)(!1),[lu,La]=(0,ye.useState)(0),Jl=(0,ye.useRef)(!1),Ia=(0,ye.useRef)(null),pt=(0,ye.useRef)(""),Bt=(0,ye.useMemo)(()=>{var re;if(!k||!y)return null;let $={success:0,error:0,unconfirmed:0};for(let ue of y.lines){let Ee=((re=ue.sync)==null?void 0:re.version)===ue.version?ue.sync.status:void 0;Ee==="error"||Ee==="success"?$[Ee]++:$.unconfirmed++}return $},[k,y]),_e=`${c}:${o}:${P}`,_t=Ko(y);pt.current=_e,(0,ye.useEffect)(()=>Y(null),[_e]),(0,ye.useEffect)(()=>{let $=!1,re,ue=Date.now()+12e4;if(Rt(null),Cn(""),k||!y||y.month!==o||y.building!==P||y.scope!==c||o<"2026-10")return;async function Ee(){try{let De=await u2(o,P,c);if($)return;Rt(De),Cn("");let Ke=Date.now()<ue;De.workerEnabled!==!1&&(De.pending+De.syncing>0||Ke&&De.error>0)&&(re=setTimeout(()=>void Ee(),Ke?5e3:3e4))}catch(De){$||Cn(hr(De))}}return Ee(),()=>{$=!0,re&&clearTimeout(re)}},[o,P,c,y==null?void 0:y.month,y==null?void 0:y.building,y==null?void 0:y.scope,y==null?void 0:y.version,lu,k]);async function ou(){var re;if(k||!K||(Qe==null?void 0:Qe.workerEnabled)===!1||Jl.current)return;Jl.current=!0;let $=_e;((re=Ia.current)==null?void 0:re.key)!==$&&(Ia.current={key:$,id:Ml()}),oa(!0),Cn("");try{let ue=await c2({month:o,building:P,scope:c,clientMutationId:Ia.current.id});Ia.current=null,pt.current===$&&(Rt(ue),La(Ee=>Ee+1))}catch(ue){pt.current===$&&Cn(hr(ue))}finally{oa(!1),Jl.current=!1}}let Ma=c==="review"?"库存核盘":"重点抽盘",Lr=o===PE(),Br=(0,ye.useCallback)(async($=!1)=>{var Ee;let re=++ft.current;$&&(ee(De=>De+1),La(De=>De+1)),he("");let ue=`${c}:${o}:${P}`;if(!$&&X.current.get(ue)){L(X.current.get(ue)),T(nt.current.get(o)||null),M(((Ee=nt.current.get(o))==null?void 0:Ee.generation)||null),G("ready");return}X.current.get(ue)||(L(null),G("loading"));try{let[De,Ke]=await Promise.all([qs(o,P,c),Ug(o)]);if(re!==ft.current)return;let Ue=X.current.get(ue),or=rg(De,Ue);X.current.set(ue,or),nt.current.set(o,Ke),L(or),T(Ke),M(Ke.generation||null),j(!1),G("ready")}catch(De){re===ft.current&&(he(hr(De)),G("error"))}},[o,P,c]);(0,ye.useEffect)(()=>(Br(),()=>{ft.current++}),[Br]),(0,ye.useEffect)(()=>{tt(1),ze(""),Z(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),Hr(!1),Kl(!1)},[c,o,P,b]),(0,ye.useEffect)(()=>{se(""),ge("idle"),j(!1)},[o]),(0,ye.useEffect)(()=>{if(!_||_.month!==o||x||!(_.status==="queued"||_.status==="running"||_.status==="error"&&_.retryAt))return;let $=!1,re,ue=ft.current,Ee=Date.now()+12e4,De=async()=>{try{let Ke=await Ug(o);if($||ue!==ft.current)return;if(nt.current.set(o,Ke),T(Ke),se(""),!X.current.get(_e)&&Ke.buildings.some(or=>{var Fn;return or.building===P&&(c==="review"?(Fn=or.review)==null?void 0:Fn.status:or.status)!=="not_started"})){let or=await qs(o,P,c);if($||ue!==ft.current)return;let Fn=rg(or,X.current.get(_e));X.current.set(_e,Fn),L(Fn),G("ready")}M(Ke.generation||null);let Ue=Ke.generation;if(!Ue||!(Ue.status==="queued"||Ue.status==="running"||Ue.status==="error"&&Ue.retryAt))return;if(Date.now()>=Ee){j(!0);return}re=setTimeout(()=>void De(),2e3)}catch(Ke){!$&&ue===ft.current&&(se(`生成状态读取失败：${hr(Ke)}`),j(!0))}};return re=setTimeout(()=>void De(),500),()=>{$=!0,clearTimeout(re)}},[_==null?void 0:_.id,_==null?void 0:_.status,_==null?void 0:_.retryAt,o,P,_e,c,x,q]);let ia=(0,ye.useCallback)($=>{let re=$.toLocaleLowerCase(),ue=$e.current.get(re);if(!ue){ue=a2($),$e.current.set(re,ue);let Ee=ue;Ee.finally(()=>{$e.current.get(re)===Ee&&$e.current.delete(re)}).catch(()=>{}),$e.current.size>100&&$e.current.delete($e.current.keys().next().value)}return ue},[]),Ua=(0,ye.useCallback)(($,re)=>{let ue=X.current.get(_e);if(!ue||Ko(ue)!==_t)return;he(De=>De==="仍有未确认条目"?"":De);let Ee={...ue,version:Math.max(ue.version,re),lines:ue.lines.map(De=>De.inventory.recordId!==$.inventory.recordId||De.inventory.building!==$.inventory.building||De.inventory.specialty!==$.inventory.specialty?De:De.version>$.version?c==="sample"?zs(De,$):De:c==="sample"?zs($,De):$)};X.current.set(_e,Ee),pt.current===_e&&L(Ee)},[_e,_t,c]),Vr=(0,ye.useCallback)(($,re)=>{let ue=`sample:${$.month}:${$.building}`,Ee=X.current.get(ue);if(ue!==_e||!Ee||Ko(Ee)!==_t)return;let De={...Ee,lines:Ee.lines.map(Ke=>{var Ue;return Ke.inventory.recordId===$.recordId&&!((Ue=Ke.photos)!=null&&Ue.some(or=>or.id===re.id))?{...Ke,photos:[...Ke.photos||[],re]}:Ke})};X.current.set(ue,De),pt.current===ue&&L(De)},[_e,_t]),$a=(0,ye.useCallback)(($,re)=>st(ue=>{let Ee=new Set(ue);return re?Ee.add($):Ee.delete($),Ee}),[]),Sn=(0,ye.useMemo)(()=>({filter:J,search:xe}),[J,xe]),qa=(0,ye.useDeferredValue)(Sn),Yl=qa!==Sn,Qr=(0,ye.useMemo)(()=>Bk((y==null?void 0:y.lines)||[],qa.filter,qa.search),[y,qa]),Kr=Math.max(1,Math.ceil(Qr.length/s0)),Gr=Math.min(Ie,Kr),Zl=(0,ye.useMemo)(()=>Fk(Qr),[Qr]),ai=(0,ye.useMemo)(()=>Dk(Zl,Gr,s0),[Zl,Gr]),sa=(y==null?void 0:y.lines.filter($=>$.status==="confirmed").length)||0,Wa=$=>{let re=yt.current.get($);return re||(re=Ml(),yt.current.set($,re)),re};async function Xl(){if(!(!A||He.current||!Lr)){He.current=!0,ge("submitting"),se("");try{let $=await o2({month:o,clientMutationId:Wa(`generate:${o}`)});if(yt.current.delete(`generate:${o}`),ge("idle"),pt.current!==_e)return;M($),j(!1),($.status==="success"||$.status==="error"&&!$.retryAt)&&await Br(!0)}catch($){if(pt.current!==_e){ge("idle");return}se(`生成请求未确认，请刷新状态或重试：${hr($)}`),ge("error")}finally{He.current=!1}}}async function li(){if(!(!V||!y||He.current||rt.size)){if(sa!==y.lines.length){Z("pending"),tt(1),he("仍有未确认条目");return}He.current=!0,G("submitting"),he("");try{let $=await f2({scope:c,month:o,building:P,expectedVersion:y.version,clientMutationId:Wa(`finish:${_e}:${y.version}`)}),re={...y,...$};X.current.set(_e,re),pt.current===_e&&(L(re),G("ready"))}catch($){pt.current===_e&&(he(hr($)),G("error"))}finally{He.current=!1}}}let Ot=rt.size>0||te==="submitting"||B==="submitting",_r=Ba(w,"export",(y==null?void 0:y.lines)||[]),kt=!!(y&&y.month===o&&y.building===P&&y.scope===c&&y.lines.length&&l.includes(P)&&Ba(w,"read",y.lines)&&_r);async function Mt(){if(!kt||!y||ke.current||Ot||te==="loading")return;ke.current=!0,Ce(!0),Y(null);let $=_e;try{let[re,{downloadStocktakeExport:ue}]=await Promise.all([l2(o,P,c),fk(()=>import("./part-v2-BZl4-BL9.js"),__vite__mapDeps([0,1,2]))]);if(!fe.current||pt.current!==$)return;if(!re||re.month!==o||re.building!==P||re.scope!==c)throw new Error("导出清单与所选月份或楼栋不一致，请刷新后重试");let Ee=ue(re);Y({error:!1,text:`已生成 ${P}${Ma}表格，共 ${Ee} 条记录`})}catch(re){fe.current&&pt.current===$&&Y({error:!0,text:`导出失败：${hr(re)}`})}finally{ke.current=!1,fe.current&&Ce(!1)}}let vr=(_==null?void 0:_.month)===o&&(_.status==="queued"||_.status==="running"),Jr=(_==null?void 0:_.month)===o?_.buildings.filter($=>$.status==="error")||[]:[],oi=(y==null?void 0:y.lines.filter($=>$.actualQuantity!==null&&$.actualQuantity!==$.inventory.quantity).length)||0,ii=y?[y.createdAt,y.completedAt||"",...y.lines.map($=>$.updatedAt)].sort().at(-1):null;return(0,Q.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,Q.jsx)(r2,{title:Ma,updatedAt:ii?new Date(ii).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"—",actions:(0,Q.jsxs)(Me,{"aria-label":"返回灯塔工作台",variant:"outline",disabled:Ot,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:r,children:[(0,Q.jsx)(Ax,{className:"h-4 w-4"}),"返回工作台"]})}),(0,Q.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[v==="unverified-ledger"&&(0,Q.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"历史盘点只读，尚未核验接管"}),(0,Q.jsxs)(kv,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,Q.jsxs)(wv,{className:"stocktake-command border-b border-blue-100",children:[(0,Q.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"盘点页面",children:["sample","review"].map($=>(0,Q.jsx)(Me,{variant:c===$?"secondary":"ghost","aria-current":c===$?"page":void 0,disabled:Ot,onClick:()=>{$!==c&&(L(null),G("loading"),d($))},children:$==="sample"?"重点抽盘":"库存核盘"},$))}),(0,Q.jsxs)("div",{className:"stocktake-title",children:[(0,Q.jsxs)("div",{className:"stocktake-title-left",children:[(0,Q.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,Q.jsx)(Ud,{className:"h-5 w-5 text-blue-600"}),Ma,"清单"]}),(y==null?void 0:y.status)==="completed"&&(0,Q.jsx)(Qo,{variant:"secondary",children:"已完成"})]}),(0,Q.jsxs)("div",{className:"stocktake-command-actions",children:[_r&&(0,Q.jsxs)(Me,{variant:"outline",size:"sm",disabled:!kt||me||Ot||te==="loading",onClick:()=>void Mt(),title:"导出当前楼栋全部已保存记录，不受筛选和分页影响",children:[me?(0,Q.jsx)(Tl,{className:"h-4 w-4 animate-spin"}):(0,Q.jsx)(Tx,{className:"h-4 w-4"}),me?"导出中…":`导出${P}全部记录`]}),(0,Q.jsx)(jE,{label:"盘点月份",month:o,disabled:Ot,onChange:$=>{s($),tt(1),Z("all")}}),(0,Q.jsxs)(Me,{variant:"outline",size:"sm",disabled:Ot||te==="loading",onClick:()=>{La($=>$+1),Br(!0)},"aria-label":"刷新盘点状态",children:[(0,Q.jsx)(Wx,{className:"h-4 w-4"}),"刷新"]}),Lr&&A&&(0,Q.jsxs)(Me,{size:"sm",disabled:Ot||vr||te==="loading",onClick:()=>void Xl(),children:[(0,Q.jsx)(Ux,{className:"h-4 w-4"}),B==="submitting"?"提交中…":vr?"生成中":"生成本月清单"]})]})]}),(0,Q.jsx)("nav",{className:"stocktake-building-nav","aria-label":"盘点楼栋",children:l.map($=>{let re=X.current.get(`${c}:${o}:${$}`),ue=(C==null?void 0:C.month)===o?C.buildings.find(Ue=>Ue.building===$):null,Ee=c==="review"?ue==null?void 0:ue.review:ue,De=(re==null?void 0:re.lines.length)??(Ee==null?void 0:Ee.total)??0,Ke=(re==null?void 0:re.lines.filter(Ue=>Ue.status==="confirmed").length)??(Ee==null?void 0:Ee.confirmed)??0;return(0,Q.jsxs)(Me,{disabled:Ot,"aria-pressed":$===P,variant:"ghost",onClick:()=>{h($),tt(1),Z("all")},children:[$,(0,Q.jsx)("span",{children:(Ee==null?void 0:Ee.status)==="not_started"&&!re?"未生成":`${Ke}/${De}`})]},$)})})]}),(B==="submitting"||vr||Jr.length>0||ve||(_==null?void 0:_.month)===o&&_.status==="success")&&(0,Q.jsxs)("div",{className:`stocktake-generation ${Jr.length||ve?"stocktake-generation-error":""}`,role:Jr.length||ve?"alert":"status",children:[B==="submitting"?(0,Q.jsxs)(Q.Fragment,{children:[(0,Q.jsx)(Tl,{className:"h-4 w-4 animate-spin"}),"正在提交生成任务…"]}):ve?(0,Q.jsx)("span",{children:ve}):vr?(0,Q.jsxs)(Q.Fragment,{children:[(0,Q.jsx)(Tl,{className:`h-4 w-4 ${x?"":"animate-spin"}`}),(0,Q.jsx)("span",{children:x?"后台仍在生成，可离开页面":`正在生成 · ${(_==null?void 0:_.buildings.filter($=>$.status==="done").length)||0}/${(_==null?void 0:_.buildings.length)||0} 栋`})]}):Jr.length?(0,Q.jsxs)("span",{children:[Ek(Jr),_!=null&&_.retryAt?" · 将自动重试":""]}):(0,Q.jsx)("span",{children:"本月清单已生成"}),x&&(0,Q.jsx)(Me,{size:"sm",variant:"outline",onClick:()=>void Br(!0),children:"查看进度"})]}),Be&&(0,Q.jsx)("div",{className:Be.error?"stocktake-error":"stocktake-generation",role:Be.error?"alert":"status",children:Be.text}),H&&(0,Q.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,Q.jsx)("span",{children:H}),(0,Q.jsx)(Me,{size:"sm",variant:"outline",disabled:Ot,onClick:()=>void Br(!0),children:"重新加载"})]}),te==="loading"&&(0,Q.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,Q.jsx)(Tl,{className:"animate-spin"}),"加载中"]}),te!=="loading"&&!y&&te!=="error"&&(0,Q.jsxs)("div",{className:"stocktake-empty",children:[(0,Q.jsx)(Ud,{className:"h-7 w-7 text-slate-300"}),(0,Q.jsxs)("span",{children:[P," ·"," ",vr?"清单生成中":Lr?"尚未生成盘点清单":"本月暂无盘点明细"]})]}),y&&y.scope===c&&y.month===o&&y.building===P&&(0,Q.jsxs)("section",{"aria-busy":Yl,className:"stocktake-list",children:[y.bulkTask&&(0,Q.jsx)("div",{className:"stocktake-generation",role:y.bulkTask.status==="error"?"alert":"status",children:y.bulkTask.status==="error"?y.bulkTask.error:"批量确认处理中，草稿已保留"}),Bt&&(0,Q.jsxs)("details",{className:"stocktake-generation",children:[(0,Q.jsx)("summary",{children:"只读快照 · 查看历史同步回执"}),(0,Q.jsxs)("p",{children:["快照保存时，飞书同步成功 ",Bt.success," 项，失败 ",Bt.error," 项，其余 ",Bt.unconfirmed," 项待核对。"]})]}),!k&&(Qe||Pa)&&(0,Q.jsxs)("div",{className:"stocktake-generation",role:Pa||Qe!=null&&Qe.error?"alert":"status",children:[(0,Q.jsx)("span",{children:(Qe==null?void 0:Qe.workerEnabled)===!1?"飞书结果同步未启用":Pa||(Qe!=null&&Qe.error?`飞书同步失败 ${Qe.error} 项 · ${Qe.message}`:Qe&&Qe.pending+Qe.syncing>0?`飞书同步中 · 已同步 ${Qe.success}/${y.lines.length}`:"飞书已同步")}),K&&(Qe==null?void 0:Qe.workerEnabled)!==!1&&(Pa||!!(Qe!=null&&Qe.error))&&(0,Q.jsx)(Me,{size:"sm",variant:"outline",disabled:Gl||!K,onClick:()=>void ou(),children:Gl?"提交中…":"重试同步"})]}),(0,Q.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,Q.jsxs)("div",{className:"stocktake-list-title",children:[P,Ma,"清单",(0,Q.jsxs)("span",{className:"stocktake-progress",children:["已盘 ",(0,Q.jsx)("b",{children:sa})," / ",y.lines.length]}),(0,Q.jsxs)("span",{className:"stocktake-progress",children:["待盘 ",(0,Q.jsx)("b",{children:y.lines.length-sa})]}),(0,Q.jsxs)("span",{className:`stocktake-progress ${oi?"stocktake-difference":""}`,children:["差异 ",(0,Q.jsx)("b",{children:oi})]}),Yl&&(0,Q.jsx)(Tl,{"aria-label":"筛选中",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,Q.jsxs)("div",{className:"stocktake-toolbar",children:[(0,Q.jsx)("div",{className:"stocktake-filter","aria-label":"盘点状态",children:[["all","全部"],["pending","待盘"],["confirmed","已盘"],["difference","差异"],["surplus","盘盈"],["shortage","盘亏"],["matched","一致"]].map(([$,re])=>(0,Q.jsx)(Me,{size:"sm",variant:J===$?"secondary":"ghost","aria-pressed":J===$,onClick:()=>{Z($),tt(1)},children:re},$))}),c==="review"&&V&&Lr&&y.status==="open"&&(0,Q.jsx)(Me,{size:"sm",disabled:Ot||sa===y.lines.length,onClick:()=>Hr(!0),children:y.bulkTask&&["queued","running"].includes(y.bulkTask.status)?"查看处理结果":"一键确认"}),c==="review"&&ae&&Lr&&((eo=y.latestBulk)==null?void 0:eo.status)==="confirmed"&&(0,Q.jsx)(Me,{size:"sm",variant:"outline",disabled:Ot,onClick:()=>Kl(!0),children:"一键撤销"}),(0,Q.jsxs)("div",{className:"stocktake-search",children:[(0,Q.jsx)(Kx,{"aria-hidden":"true"}),(0,Q.jsx)(Ll,{"aria-label":"查找盘点条目",placeholder:"名称、类别号、库位",value:xe,onChange:$=>{ze($.target.value),tt(1)}})]})]})]}),y.shortfall>0&&(0,Q.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["随机候选不足 ",y.shortfall," 项，近期已盘条目未重复抽取。"]}),c==="sample"&&Lr&&y.status!=="completed"&&ja(w,"update")&&(0,Q.jsx)("p",{className:"stocktake-photo-hint",children:"可将照片拖到对应记录，或选中记录后按 Ctrl+V 粘贴。"}),(0,Q.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,Q.jsx)("span",{children:"物品 / 类别号"}),(0,Q.jsx)("span",{className:"stocktake-location",children:"库位"}),(0,Q.jsx)("span",{children:"来源"}),(0,Q.jsx)("span",{className:"stocktake-number",children:"台账数量"}),(0,Q.jsx)("span",{children:"实盘数量"}),(0,Q.jsx)("span",{className:"stocktake-number",children:"差异"}),(0,Q.jsx)("span",{children:"确认人"}),(0,Q.jsx)("span",{className:"stocktake-action-head",children:"操作"})]}),ai.map($=>(0,Q.jsxs)("section",{"aria-label":`${$.name}盘点分组`,children:[(0,Q.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,Q.jsx)("span",{children:$.name}),(0,Q.jsxs)("small",{children:["已盘 ",$.confirmed," / ",$.total]})]}),$.lines.map(re=>(0,Q.jsx)(OE,{line:re,scope:c,month:o,syncWorkerEnabled:(Qe==null?void 0:Qe.workerEnabled)!==!1&&!k,readOnly:!Lr||y.status==="completed"||!!(y.bulkTask&&["queued","running"].includes(y.bulkTask.status))||te==="submitting",searchPeople:ia,onSaved:Ua,onPhotoSaved:Vr,onBusy:$a,drafts:m},`${c}:${y.month}:${y.building}:${re.inventory.recordId}:${re.inventory.unit}:${re.lastUndoneAt||""}`))]},$.name)),!Qr.length&&(0,Q.jsx)("div",{className:"stocktake-empty",children:y.lines.length?"暂无匹配条目":"本楼本月无待盘条目"}),(0,Q.jsxs)("div",{className:"stocktake-footer",children:[(0,Q.jsxs)("span",{children:["第 ",Gr," / ",Kr," 页 · 共 ",Qr.length," 项"]}),(0,Q.jsxs)("div",{children:[(0,Q.jsx)(Me,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"上一页",disabled:Gr<=1||Ot,onClick:()=>tt(Gr-1),children:(0,Q.jsx)(vv,{})}),(0,Q.jsx)(Me,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"下一页",disabled:Gr>=Kr||Ot,onClick:()=>tt(Gr+1),children:(0,Q.jsx)(bv,{})}),V&&(0,Q.jsx)(Me,{disabled:!Lr||Ot||y.status==="completed",onClick:()=>void li(),children:y.status==="completed"?"已完成":te==="submitting"?"保存中…":"完成本楼盘点"})]})]})]})]})]}),c==="review"&&(y==null?void 0:y.scope)===c&&y.month===o&&y.building===P&&(0,Q.jsx)(TE,{open:En,onOpenChange:Hr,sheet:y,drafts:m,searchPeople:ia,onSubmitting:$=>{pt.current===_e&&G($?"submitting":"ready")},onAccepted:$=>{let re={...y,bulkTask:$};X.current.set(_e,re),pt.current===_e&&L(re)},onSaved:$=>{X.current.set(_e,$),pt.current===_e&&(L($),he(""))}},_e),c==="review"&&(y==null?void 0:y.scope)===c&&y.month===o&&y.building===P&&(0,Q.jsx)(zE,{open:Ar,onOpenChange:Kl,sheet:y,onSubmitting:$=>{pt.current===_e&&G($?"submitting":"ready")},onSaved:$=>{let re=new Set(y.lines.filter(ue=>ue.status==="confirmed").map(ue=>ue.inventory.recordId));$.lines.filter(ue=>ue.status==="draft"&&re.has(ue.inventory.recordId)).forEach(ue=>m.delete(`review:${o}:${P}:${ue.inventory.recordId}`)),X.current.set(_e,$),pt.current===_e&&(L($),he(""))}},`undo:${_e}`)]})}var IE=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`,ot=ne(dt(),1);function ME(r){let l=r==null?void 0:r.principal;if(!(l!=null&&l.accountId)||!l.role||!l.effectiveAuthorization||!Array.isArray(r.allowedBuildings)||r.allowedBuildings.some(d=>!f0.includes(d)))throw new Error("灯塔未返回有效的盘点账号或楼栋范围");let o=[...new Set(r.allowedBuildings)];if(!ja(l,"read"))throw new Error("当前账号没有库存盘点查看权限");if(!o.length)throw new Error("当前账号没有可盘点的楼栋");let{mode:s,readOnlyReason:c}=r;return{principal:{...l,stocktakeReadOnly:s!=="active"&&s!=="fixture"||c==="unverified-ledger"},allowedBuildings:o,mode:s,readOnlyReason:c,historyMissing:r.historyMissing===!0,historyRestoring:r.historyRestoring===!0,canImportHistory:s==="readonly"&&r.canImportHistory===!0}}function UE({canImport:r,reload:l}){let[o,s]=(0,qt.useState)(null),[c,d]=(0,qt.useState)(""),[f,h]=(0,qt.useState)(!1),b=(0,qt.useRef)(null);(0,qt.useEffect)(()=>()=>{var v;return(v=b.current)==null?void 0:v.abort()},[]);async function m(){var w;if(!r||!o||b.current)return;let v=new AbortController;b.current=v,h(!0),d("");try{await la.post("/api/inventory-management/stocktake/history-snapshot",o,{headers:{"Content-Type":"application/octet-stream"},signal:v.signal,timeout:9e4}),v.signal.aborted||await l(!0)}catch(k){if(v.signal.aborted)return;let A=k==null?void 0:k.response,P=(w=A==null?void 0:A.data)==null?void 0:w.message;d(typeof P=="string"&&P?P:"未能确认上传结果，请刷新状态后重试"),(A==null?void 0:A.status)===403&&await l()}finally{b.current=null,v.signal.aborted||h(!1)}}return(0,ot.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,ot.jsx)("h2",{className:"font-semibold",children:"盘点历史快照尚未安装"}),r?(0,ot.jsxs)(ot.Fragment,{children:[(0,ot.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,ot.jsx)("span",{children:"选择未经压缩的原始 JSON 快照（原名 inventory-stocktake-ledger.json）"}),(0,ot.jsx)(Ll,{type:"file",accept:".json,application/json",disabled:f,onChange:v=>{var w;s(((w=v.currentTarget.files)==null?void 0:w[0])??null),d("")}})]}),(0,ot.jsx)("p",{className:"text-sm text-muted-foreground",children:"仅接受与全景停写时核验结果一致的快照。"})]}):(0,ot.jsx)("p",{className:"text-sm text-muted-foreground",children:"管理员安装后，请刷新查看盘点记录。"}),c&&(0,ot.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:c}),(0,ot.jsxs)("div",{className:"flex flex-wrap gap-2",children:[r&&(0,ot.jsx)(Me,{type:"button",size:"sm",disabled:!o||f,onClick:m,children:f?"正在上传…":"上传历史快照"}),(0,ot.jsx)(Me,{type:"button",size:"sm",variant:"outline",disabled:f,onClick:()=>void l(),children:"刷新状态"})]})]})}function $E({options:r,session:l}){let[o,s]=(0,qt.useState)(r.readUrl);(0,qt.useEffect)(()=>{let C=()=>s(r.readUrl());return window.addEventListener("popstate",C),()=>window.removeEventListener("popstate",C)},[r]);let c=(0,qt.useMemo)(()=>new URL(o,window.location.origin),[o]),d=c.searchParams.get("scope"),f=d==="review"?"review":"sample",h=c.searchParams.get("month"),b=u0(h),m=c.searchParams.get("building"),v=m&&l.allowedBuildings.includes(m)?m:l.allowedBuildings[0],w=c.searchParams.get("filter"),[k]=(0,qt.useState)(()=>new tr(l.principal,l.principal.stocktakeReadOnly?null:void 0));(0,qt.useEffect)(()=>{function C(T){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...k.values()].some(y=>y.dirty)&&(T.preventDefault(),T.returnValue="")}return window.addEventListener("beforeunload",C),()=>window.removeEventListener("beforeunload",C)},[k]);function A(C,T=!1){let y=new URL(r.readUrl(),window.location.origin);y.searchParams.set("scope",f==="sample"?"focus":"review"),y.searchParams.set("month",b),y.searchParams.set("building",v),y.searchParams.delete("filter");for(let[L,V]of Object.entries(C))y.searchParams.set(L,V);r.navigate("/stocktake?"+y.searchParams.toString(),T),s(r.readUrl())}let P=m!==null&&!l.allowedBuildings.includes(m)?"当前账号无权查看链接指定的盘点楼栋":h!==null&&h!==b?"链接指定的盘点月份无效":d!==null&&!["sample","focus","review"].includes(d)?"链接指定的盘点类型无效":"";return P?(0,ot.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,ot.jsx)("p",{role:"alert",children:P}),(0,ot.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>A({},!0),children:["打开",b," · ",v,f==="review"?"库存核盘":"重点抽盘"]})]}):(0,ot.jsx)(h0.Provider,{value:l.principal,children:(0,ot.jsx)(LE,{month:b,scope:f,initialBuilding:v,initialFilter:w,allowedBuildings:l.allowedBuildings,drafts:k,onBack:r.onBack,readOnlyReason:l.readOnlyReason,onBuildingChange:C=>A({building:C}),onMonthChange:C=>A({month:C}),onScopeChange:C=>A({scope:C==="sample"?"focus":"review"})})})}function qE({options:r}){let[l,o]=(0,qt.useState)(null),[s,c]=(0,qt.useState)(""),d=(0,qt.useRef)(null),f=(0,qt.useCallback)(async(b=!1)=>{var v,w;(v=d.current)==null||v.abort();let m=new AbortController;d.current=m,b&&o(null);try{let{data:k}=await la.get("/api/inventory-management/stocktake/session",{signal:m.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(m.signal.aborted)return;let A=ME(k);o(A),c("")}catch(k){if(m.signal.aborted)return;o(null);let A=(w=k==null?void 0:k.response)==null?void 0:w.status;c(A===401?"请先登录灯塔":A===403?"当前账号没有库存盘点权限":k instanceof Error&&!A&&!("isAxiosError"in k)?k.message:"盘点身份读取失败，请重试")}},[]);if((0,qt.useEffect)(()=>{f(!0);let b=()=>{document.visibilityState!=="hidden"&&f()},m=v=>{var w;(w=d.current)==null||w.abort(),o(null),c(v.detail===401?"请先登录灯塔":"当前账号无权读取该盘点范围")};return window.addEventListener("focus",b),window.addEventListener("pageshow",b),document.addEventListener("visibilitychange",b),window.addEventListener("lighthouse-stocktake-access",m),()=>{var v;(v=d.current)==null||v.abort(),window.removeEventListener("focus",b),window.removeEventListener("pageshow",b),document.removeEventListener("visibilitychange",b),window.removeEventListener("lighthouse-stocktake-access",m)}},[f]),(0,qt.useEffect)(()=>{if(!(l!=null&&l.historyRestoring))return;let b=window.setTimeout(()=>void f(),1200);return()=>window.clearTimeout(b)},[l,f]),!l)return(0,ot.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:s?"alert":"status",children:[s||"正在核对盘点权限…"," ",s&&(0,ot.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void f(!0),children:"重新读取"})]});let h=p2(l.principal)+JSON.stringify([l.allowedBuildings,l.principal.stocktakeReadOnly]);return l.historyRestoring?(0,ot.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"正在接入全景盘点历史…"}):l.historyMissing?(0,ot.jsx)(UE,{canImport:l.canImportHistory===!0,reload:f},h+l.canImportHistory):(0,ot.jsx)($E,{options:r,session:l},h)}function WE(r,l){let o=document.createElement("style");o.textContent=IE;let s=document.createElement("div");s.className="lh-stocktake";let c=document.createElement("div");c.className="lh-stocktake",r.append(o,s),document.body.append(c);let d=(0,Pk.createRoot)(s);return d.render((0,ot.jsx)(Vd.Provider,{value:c,children:(0,ot.jsx)(qE,{options:l})})),()=>{d.unmount(),c.remove(),o.remove(),s.remove()}}/*! Bundled license information:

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
*/const d7=Object.freeze(Object.defineProperty({__proto__:null,mountStocktake:WE},Symbol.toStringTag,{value:"Module"}));export{ne as D,VE as L,Fk as T,Wr as q,d7 as s};
