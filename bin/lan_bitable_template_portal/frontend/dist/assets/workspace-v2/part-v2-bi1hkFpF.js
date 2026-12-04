const __vite__mapDeps=(i,m=__vite__mapDeps,d=(m.f||(m.f=["part-v2-CiKSl8tf.js","part-v2-CP9mVLah.js","res-v2-5ga4E8uR.css"])))=>i.map(i=>d[i]);
import{br as fk}from"./part-v2-CP9mVLah.js";var pk=Object.create,Hs=Object.defineProperty,hk=Object.getOwnPropertyDescriptor,mk=Object.getOwnPropertyNames,gk=Object.getPrototypeOf,vk=Object.prototype.hasOwnProperty,bk=(r,l,o)=>l in r?Hs(r,l,{enumerable:!0,configurable:!0,writable:!0,value:o}):r[l]=o,WE=(r=>typeof require<"u"?require:typeof Proxy<"u"?new Proxy(r,{get:(l,o)=>(typeof require<"u"?require:l)[o]}):r)(function(r){if(typeof require<"u")return require.apply(this,arguments);throw Error('Dynamic require of "'+r+'" is not supported')}),Kr=(r,l)=>()=>(l||r((l={exports:{}}).exports,l),l.exports),yk=(r,l)=>{for(var o in l)Hs(r,o,{get:l[o],enumerable:!0})},kk=(r,l,o,s)=>{if(l&&typeof l=="object"||typeof l=="function")for(let c of mk(l))!vk.call(r,c)&&c!==o&&Hs(r,c,{get:()=>l[c],enumerable:!(s=hk(l,c))||s.enumerable});return r},ne=(r,l,o)=>(o=r!=null?pk(gk(r)):{},kk(l||!r||!r.__esModule?Hs(o,"default",{value:r,enumerable:!0}):o,r)),Qn=(r,l,o)=>bk(r,typeof l!="symbol"?l+"":l,o);function wk(r){var c;let l=r.trim().replace(/\s+/g," ");if(!l)return"未配置库房";let o=l.split(/\s*[·|｜]\s*/)[0];if(o!==l)return o;let s=l.match(/^(.+?(?:储藏间|储存间|储藏室|值班室|强电间|弱电间|空调间|冷冻站|配电间|仓库|总库|库房))[-\s]*\d+(?:F|层)?[-\s]\d+(?:F|层)?$/i);return s?s[1]:((c=l.match(/^([A-Z]-\d+)-\d+-\d+$/i))==null?void 0:c[1])||l}function Ko(r){return r&&JSON.stringify([r.scope||"sample",r.month,r.building,r.seed,r.createdAt])}function Ts(r,l){var c,d;if(!((c=l==null?void 0:l.photos)!=null&&c.length)||l.inventory.recordId!==r.inventory.recordId||l.inventory.building!==r.inventory.building||l.inventory.specialty!==r.inventory.specialty)return r;let o=new Set((d=r.photos)==null?void 0:d.map(f=>f.id)),s=l.photos.filter(f=>!o.has(f.id));return s.length?{...r,photos:[...r.photos||[],...s]}:r}function rg(r,l){if(!r||!l||Ko(r)!==Ko(l))return r;let o=new Map(l.lines.map(d=>[d.inventory.recordId,d])),s=l.version>r.version&&l.lines.length===r.lines.length&&r.lines.every(d=>{let f=o.get(d.inventory.recordId);return f&&f.inventory.building===d.inventory.building&&f.inventory.specialty===d.inventory.specialty});if(r.scope==="review")return s?l:r;let c=r.lines.map(d=>{let f=o.get(d.inventory.recordId);return f&&s&&f.version>=d.version?Ts(f,d):Ts(d,f)});return{...s?l:r,lines:c}}function xk(r,l,o){let s=new Set(o.map(d=>d.recordId)),c=new Set(r.filter(d=>d.status==="confirmed").map(d=>d.inventory.recordId));return l.filter(d=>c.has(d)&&!s.has(d))}var qd=()=>new Date(Date.now()+8*36e5).toISOString().slice(0,7);function Ek(r){let l=new Map;for(let o of r){let s=l.get(o.error)||[];s.push(o.building),l.set(o.error,s)}return[...l].map(([o,s])=>`${s.join("、")}：${o}`).join("；")}function ng(r,l){let[o,s]=r.split("-").map(Number);return new Date(Date.UTC(o,s-1+l,1)).toISOString().slice(0,7)}function u0(r,l=qd()){return r&&/^20\d{2}-(0[1-9]|1[0-2])$/.test(r)&&r<=l?r:l}function Ck(r){return wk(r)}var Sk=new Intl.Collator("zh-CN",{numeric:!0});function Fk(r){let l=new Map;for(let s of r){let c=Ck(s.inventory.location),d=l.get(c)||[];d.push(s),l.set(c,d)}let o=Sk.compare;return[...l].sort(([s],[c])=>o(s,c)).map(([s,c])=>({name:s,total:c.length,confirmed:c.filter(d=>d.status==="confirmed").length,lines:c.sort((d,f)=>o(d.inventory.location,f.inventory.location)||o(d.inventory.sku,f.inventory.sku)||o(d.inventory.recordId,f.inventory.recordId))}))}function Dk(r,l,o){let s=0,c=(l-1)*o,d=c+o;return r.flatMap(f=>{let h=Math.max(0,c-s),m=Math.min(f.lines.length,d-s);return s+=f.lines.length,m>h?[{...f,lines:f.lines.slice(h,m)}]:[]})}function c0(r,l){var o,s,c,d;return l.quantity.trim()!==(r.actualQuantity===null?"":String(r.actualQuantity))||((o=l.person)==null?void 0:o.recordId)!==((s=r.confirmer)==null?void 0:s.recordId)||((c=l.person)==null?void 0:c.openId)!==((d=r.confirmer)==null?void 0:d.openId)||l.note!==r.note}function Nd(r,l){return l.quantityUnit===void 0?!!r.quantityReviewRequired:l.quantityUnit!==r.inventory.unit}function Ak(r,l){return r.lines.filter(o=>o.status==="draft").map(o=>{let s=l.get(`review:${r.month}:${r.building}:${o.inventory.recordId}`);if(s&&!Nd(o,s)&&s.baseVersion!==void 0&&s.baseVersion!==o.version)throw new Error(`${o.inventory.name}：草稿版本已变化，请先核对该条记录`);let c=s&&!Nd(o,s)?d0(s.quantity)??o.actualQuantity:o.actualQuantity,d=(s==null?void 0:s.note)??o.note;if(c!==null&&Math.abs(c-o.inventory.quantity)>1e-6&&!d.trim())throw new Error(`${o.inventory.name}：请填写差异说明`);return{recordId:o.inventory.recordId,expectedVersion:o.version,actualQuantity:c,confirmer:s?s.person:o.confirmer,note:d}})}function d0(r){if(!r.trim())return null;if(!/^\d+(\.\d{1,3})?$/.test(r.trim())||Number(r)>1e12)throw new Error("实际数量须为非负数，最多三位小数");return Number(r)}function Bk(r,l,o){let s=o.trim().toLocaleLowerCase();return r.filter(c=>{var d;if(l==="pending"&&c.status!=="draft"||l==="confirmed"&&c.status!=="confirmed")return!1;if(["surplus","shortage","matched"].includes(l)){if(c.status!=="confirmed"||c.actualQuantity===null)return!1;let f=c.actualQuantity-c.inventory.quantity;if(l==="surplus"&&f<=1e-6||l==="shortage"&&f>=-1e-6||l==="matched"&&Math.abs(f)>1e-6)return!1}return l==="difference"&&(c.actualQuantity===null||Math.abs(c.actualQuantity-c.inventory.quantity)<1e-6)?!1:!s||[c.inventory.name,c.inventory.sku,c.inventory.location,c.inventory.specification,(d=c.confirmer)==null?void 0:d.name].join(" ").toLocaleLowerCase().includes(s)})}function mr(r){var s,c;let l=r||{},o=(c=(s=l.response)==null?void 0:s.data)==null?void 0:c.message;return typeof o=="string"?o:Array.isArray(o)?o.join("；"):["ECONNABORTED","ETIMEDOUT"].includes(l.code||"")||l.name==="TimeoutError"?"请求超时，保存结果待确认，请保留草稿并重试":l.message||"未能确认保存结果，请保留草稿并重试"}var _k=Kr(r=>{var l=Symbol.for("react.transitional.element"),o=Symbol.for("react.portal"),s=Symbol.for("react.fragment"),c=Symbol.for("react.strict_mode"),d=Symbol.for("react.profiler"),f=Symbol.for("react.consumer"),h=Symbol.for("react.context"),m=Symbol.for("react.forward_ref"),b=Symbol.for("react.suspense"),v=Symbol.for("react.memo"),k=Symbol.for("react.lazy"),y=Symbol.for("react.activity"),A=Symbol.iterator;function $(E){return E===null||typeof E!="object"?null:(E=A&&E[A]||E["@@iterator"],typeof E=="function"?E:null)}var w={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},C=Object.assign,D={};function P(E,O,H){this.props=E,this.context=O,this.refs=D,this.updater=H||w}P.prototype.isReactComponent={},P.prototype.setState=function(E,O){if(typeof E!="object"&&typeof E!="function"&&E!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,E,O,"setState")},P.prototype.forceUpdate=function(E){this.updater.enqueueForceUpdate(this,E,"forceUpdate")};function W(){}W.prototype=P.prototype;function Q(E,O,H){this.props=E,this.context=O,this.refs=D,this.updater=H||w}var re=Q.prototype=new W;re.constructor=Q,C(re,P.prototype),re.isPureReactComponent=!0;var Z=Array.isArray;function ee(){}var q={H:null,A:null,T:null,S:null},de=Object.prototype.hasOwnProperty;function ke(E,O,H){var te=H.ref;return{$$typeof:l,type:E,key:O,ref:te!==void 0?te:null,props:H}}function je(E,O){return ke(E.type,O,E.props)}function Be(E){return typeof E=="object"&&E!==null&&E.$$typeof===l}function J(E){var O={"=":"=0",":":"=2"};return"$"+E.replace(/[=:]/g,function(H){return O[H]})}var fe=/\/+/g;function G(E,O){return typeof E=="object"&&E!==null&&E.key!=null?J(""+E.key):O.toString(36)}function I(E){switch(E.status){case"fulfilled":return E.value;case"rejected":throw E.reason;default:switch(typeof E.status=="string"?E.then(ee,ee):(E.status="pending",E.then(function(O){E.status==="pending"&&(E.status="fulfilled",E.value=O)},function(O){E.status==="pending"&&(E.status="rejected",E.reason=O)})),E.status){case"fulfilled":return E.value;case"rejected":throw E.reason}}throw E}function z(E,O,H,te,X){var Y=typeof E;(Y==="undefined"||Y==="boolean")&&(E=null);var be=!1;if(E===null)be=!0;else switch(Y){case"bigint":case"string":case"number":be=!0;break;case"object":switch(E.$$typeof){case l:case o:be=!0;break;case k:return be=E._init,z(be(E._payload),O,H,te,X)}}if(be)return X=X(E),be=te===""?"."+G(E,0):te,Z(X)?(H="",be!=null&&(H=be.replace(fe,"$&/")+"/"),z(X,O,H,"",function(Dt){return Dt})):X!=null&&(Be(X)&&(X=je(X,H+(X.key==null||E&&E.key===X.key?"":(""+X.key).replace(fe,"$&/")+"/")+be)),O.push(X)),1;be=0;var We=te===""?".":te+":";if(Z(E))for(var Ce=0;Ce<E.length;Ce++)te=E[Ce],Y=We+G(te,Ce),be+=z(te,O,H,Y,X);else if(Ce=$(E),typeof Ce=="function")for(E=Ce.call(E),Ce=0;!(te=E.next()).done;)te=te.value,Y=We+G(te,Ce++),be+=z(te,O,H,Y,X);else if(Y==="object"){if(typeof E.then=="function")return z(I(E),O,H,te,X);throw O=String(E),Error("Objects are not valid as a React child (found: "+(O==="[object Object]"?"object with keys {"+Object.keys(E).join(", ")+"}":O)+"). If you meant to render a collection of children, use an array instead.")}return be}function R(E,O,H){if(E==null)return E;var te=[],X=0;return z(E,te,"","",function(Y){return O.call(H,Y,X++)}),te}function ve(E){if(E._status===-1){var O=E._result;O=O(),O.then(function(H){(E._status===0||E._status===-1)&&(E._status=1,E._result=H)},function(H){(E._status===0||E._status===-1)&&(E._status=2,E._result=H)}),E._status===-1&&(E._status=0,E._result=O)}if(E._status===1)return E._result.default;throw E._result}var ce=typeof reportError=="function"?reportError:function(E){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var O=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof E=="object"&&E!==null&&typeof E.message=="string"?String(E.message):String(E),error:E});if(!window.dispatchEvent(O))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",E);return}console.error(E)},pe={map:R,forEach:function(E,O,H){R(E,function(){O.apply(this,arguments)},H)},count:function(E){var O=0;return R(E,function(){O++}),O},toArray:function(E){return R(E,function(O){return O})||[]},only:function(E){if(!Be(E))throw Error("React.Children.only expected to receive a single React element child.");return E}};r.Activity=y,r.Children=pe,r.Component=P,r.Fragment=s,r.Profiler=d,r.PureComponent=Q,r.StrictMode=c,r.Suspense=b,r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=q,r.__COMPILER_RUNTIME={__proto__:null,c:function(E){return q.H.useMemoCache(E)}},r.cache=function(E){return function(){return E.apply(null,arguments)}},r.cacheSignal=function(){return null},r.cloneElement=function(E,O,H){if(E==null)throw Error("The argument must be a React element, but you passed "+E+".");var te=C({},E.props),X=E.key;if(O!=null)for(Y in O.key!==void 0&&(X=""+O.key),O)!de.call(O,Y)||Y==="key"||Y==="__self"||Y==="__source"||Y==="ref"&&O.ref===void 0||(te[Y]=O[Y]);var Y=arguments.length-2;if(Y===1)te.children=H;else if(1<Y){for(var be=Array(Y),We=0;We<Y;We++)be[We]=arguments[We+2];te.children=be}return ke(E.type,X,te)},r.createContext=function(E){return E={$$typeof:h,_currentValue:E,_currentValue2:E,_threadCount:0,Provider:null,Consumer:null},E.Provider=E,E.Consumer={$$typeof:f,_context:E},E},r.createElement=function(E,O,H){var te,X={},Y=null;if(O!=null)for(te in O.key!==void 0&&(Y=""+O.key),O)de.call(O,te)&&te!=="key"&&te!=="__self"&&te!=="__source"&&(X[te]=O[te]);var be=arguments.length-2;if(be===1)X.children=H;else if(1<be){for(var We=Array(be),Ce=0;Ce<be;Ce++)We[Ce]=arguments[Ce+2];X.children=We}if(E&&E.defaultProps)for(te in be=E.defaultProps,be)X[te]===void 0&&(X[te]=be[te]);return ke(E,Y,X)},r.createRef=function(){return{current:null}},r.forwardRef=function(E){return{$$typeof:m,render:E}},r.isValidElement=Be,r.lazy=function(E){return{$$typeof:k,_payload:{_status:-1,_result:E},_init:ve}},r.memo=function(E,O){return{$$typeof:v,type:E,compare:O===void 0?null:O}},r.startTransition=function(E){var O=q.T,H={};q.T=H;try{var te=E(),X=q.S;X!==null&&X(H,te),typeof te=="object"&&te!==null&&typeof te.then=="function"&&te.then(ee,ce)}catch(Y){ce(Y)}finally{O!==null&&H.types!==null&&(O.types=H.types),q.T=O}},r.unstable_useCacheRefresh=function(){return q.H.useCacheRefresh()},r.use=function(E){return q.H.use(E)},r.useActionState=function(E,O,H){return q.H.useActionState(E,O,H)},r.useCallback=function(E,O){return q.H.useCallback(E,O)},r.useContext=function(E){return q.H.useContext(E)},r.useDebugValue=function(){},r.useDeferredValue=function(E,O){return q.H.useDeferredValue(E,O)},r.useEffect=function(E,O){return q.H.useEffect(E,O)},r.useEffectEvent=function(E){return q.H.useEffectEvent(E)},r.useId=function(){return q.H.useId()},r.useImperativeHandle=function(E,O,H){return q.H.useImperativeHandle(E,O,H)},r.useInsertionEffect=function(E,O){return q.H.useInsertionEffect(E,O)},r.useLayoutEffect=function(E,O){return q.H.useLayoutEffect(E,O)},r.useMemo=function(E,O){return q.H.useMemo(E,O)},r.useOptimistic=function(E,O){return q.H.useOptimistic(E,O)},r.useReducer=function(E,O,H){return q.H.useReducer(E,O,H)},r.useRef=function(E){return q.H.useRef(E)},r.useState=function(E){return q.H.useState(E)},r.useSyncExternalStore=function(E,O,H){return q.H.useSyncExternalStore(E,O,H)},r.useTransition=function(){return q.H.useTransition()},r.version="19.2.4"}),Fe=Kr((r,l)=>{l.exports=_k()}),Nk=Kr(r=>{function l(I,z){var R=I.length;I.push(z);e:for(;0<R;){var ve=R-1>>>1,ce=I[ve];if(0<c(ce,z))I[ve]=z,I[R]=ce,R=ve;else break e}}function o(I){return I.length===0?null:I[0]}function s(I){if(I.length===0)return null;var z=I[0],R=I.pop();if(R!==z){I[0]=R;e:for(var ve=0,ce=I.length,pe=ce>>>1;ve<pe;){var E=2*(ve+1)-1,O=I[E],H=E+1,te=I[H];if(0>c(O,R))H<ce&&0>c(te,O)?(I[ve]=te,I[H]=R,ve=H):(I[ve]=O,I[E]=R,ve=E);else if(H<ce&&0>c(te,R))I[ve]=te,I[H]=R,ve=H;else break e}}return z}function c(I,z){var R=I.sortIndex-z.sortIndex;return R!==0?R:I.id-z.id}r.unstable_now=void 0,typeof performance=="object"&&typeof performance.now=="function"?(d=performance,r.unstable_now=function(){return d.now()}):(f=Date,h=f.now(),r.unstable_now=function(){return f.now()-h});var d,f,h,m=[],b=[],v=1,k=null,y=3,A=!1,$=!1,w=!1,C=!1,D=typeof setTimeout=="function"?setTimeout:null,P=typeof clearTimeout=="function"?clearTimeout:null,W=typeof setImmediate<"u"?setImmediate:null;function Q(I){for(var z=o(b);z!==null;){if(z.callback===null)s(b);else if(z.startTime<=I)s(b),z.sortIndex=z.expirationTime,l(m,z);else break;z=o(b)}}function re(I){if(w=!1,Q(I),!$)if(o(m)!==null)$=!0,Z||(Z=!0,Be());else{var z=o(b);z!==null&&G(re,z.startTime-I)}}var Z=!1,ee=-1,q=5,de=-1;function ke(){return C?!0:!(r.unstable_now()-de<q)}function je(){if(C=!1,Z){var I=r.unstable_now();de=I;var z=!0;try{e:{$=!1,w&&(w=!1,P(ee),ee=-1),A=!0;var R=y;try{t:{for(Q(I),k=o(m);k!==null&&!(k.expirationTime>I&&ke());){var ve=k.callback;if(typeof ve=="function"){k.callback=null,y=k.priorityLevel;var ce=ve(k.expirationTime<=I);if(I=r.unstable_now(),typeof ce=="function"){k.callback=ce,Q(I),z=!0;break t}k===o(m)&&s(m),Q(I)}else s(m);k=o(m)}if(k!==null)z=!0;else{var pe=o(b);pe!==null&&G(re,pe.startTime-I),z=!1}}break e}finally{k=null,y=R,A=!1}z=void 0}}finally{z?Be():Z=!1}}}var Be;typeof W=="function"?Be=function(){W(je)}:typeof MessageChannel<"u"?(J=new MessageChannel,fe=J.port2,J.port1.onmessage=je,Be=function(){fe.postMessage(null)}):Be=function(){D(je,0)};var J,fe;function G(I,z){ee=D(function(){I(r.unstable_now())},z)}r.unstable_IdlePriority=5,r.unstable_ImmediatePriority=1,r.unstable_LowPriority=4,r.unstable_NormalPriority=3,r.unstable_Profiling=null,r.unstable_UserBlockingPriority=2,r.unstable_cancelCallback=function(I){I.callback=null},r.unstable_forceFrameRate=function(I){0>I||125<I?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):q=0<I?Math.floor(1e3/I):5},r.unstable_getCurrentPriorityLevel=function(){return y},r.unstable_next=function(I){switch(y){case 1:case 2:case 3:var z=3;break;default:z=y}var R=y;y=z;try{return I()}finally{y=R}},r.unstable_requestPaint=function(){C=!0},r.unstable_runWithPriority=function(I,z){switch(I){case 1:case 2:case 3:case 4:case 5:break;default:I=3}var R=y;y=I;try{return z()}finally{y=R}},r.unstable_scheduleCallback=function(I,z,R){var ve=r.unstable_now();switch(typeof R=="object"&&R!==null?(R=R.delay,R=typeof R=="number"&&0<R?ve+R:ve):R=ve,I){case 1:var ce=-1;break;case 2:ce=250;break;case 5:ce=1073741823;break;case 4:ce=1e4;break;default:ce=5e3}return ce=R+ce,I={id:v++,callback:z,priorityLevel:I,startTime:R,expirationTime:ce,sortIndex:-1},R>ve?(I.sortIndex=R,l(b,I),o(m)===null&&I===o(b)&&(w?(P(ee),ee=-1):w=!0,G(re,R-ve))):(I.sortIndex=ce,l(m,I),$||A||($=!0,Z||(Z=!0,Be()))),I},r.unstable_shouldYield=ke,r.unstable_wrapCallback=function(I){var z=y;return function(){var R=y;y=z;try{return I.apply(this,arguments)}finally{y=R}}}}),Rk=Kr((r,l)=>{l.exports=Nk()}),jk=Kr(r=>{var l=Fe();function o(b){var v="https://react.dev/errors/"+b;if(1<arguments.length){v+="?args[]="+encodeURIComponent(arguments[1]);for(var k=2;k<arguments.length;k++)v+="&args[]="+encodeURIComponent(arguments[k])}return"Minified React error #"+b+"; visit "+v+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function s(){}var c={d:{f:s,r:function(){throw Error(o(522))},D:s,C:s,L:s,m:s,X:s,S:s,M:s},p:0,findDOMNode:null},d=Symbol.for("react.portal");function f(b,v,k){var y=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:d,key:y==null?null:""+y,children:b,containerInfo:v,implementation:k}}var h=l.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function m(b,v){if(b==="font")return"";if(typeof v=="string")return v==="use-credentials"?v:""}r.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=c,r.createPortal=function(b,v){var k=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!v||v.nodeType!==1&&v.nodeType!==9&&v.nodeType!==11)throw Error(o(299));return f(b,v,null,k)},r.flushSync=function(b){var v=h.T,k=c.p;try{if(h.T=null,c.p=2,b)return b()}finally{h.T=v,c.p=k,c.d.f()}},r.preconnect=function(b,v){typeof b=="string"&&(v?(v=v.crossOrigin,v=typeof v=="string"?v==="use-credentials"?v:"":void 0):v=null,c.d.C(b,v))},r.prefetchDNS=function(b){typeof b=="string"&&c.d.D(b)},r.preinit=function(b,v){if(typeof b=="string"&&v&&typeof v.as=="string"){var k=v.as,y=m(k,v.crossOrigin),A=typeof v.integrity=="string"?v.integrity:void 0,$=typeof v.fetchPriority=="string"?v.fetchPriority:void 0;k==="style"?c.d.S(b,typeof v.precedence=="string"?v.precedence:void 0,{crossOrigin:y,integrity:A,fetchPriority:$}):k==="script"&&c.d.X(b,{crossOrigin:y,integrity:A,fetchPriority:$,nonce:typeof v.nonce=="string"?v.nonce:void 0})}},r.preinitModule=function(b,v){if(typeof b=="string")if(typeof v=="object"&&v!==null){if(v.as==null||v.as==="script"){var k=m(v.as,v.crossOrigin);c.d.M(b,{crossOrigin:k,integrity:typeof v.integrity=="string"?v.integrity:void 0,nonce:typeof v.nonce=="string"?v.nonce:void 0})}}else v==null&&c.d.M(b)},r.preload=function(b,v){if(typeof b=="string"&&typeof v=="object"&&v!==null&&typeof v.as=="string"){var k=v.as,y=m(k,v.crossOrigin);c.d.L(b,k,{crossOrigin:y,integrity:typeof v.integrity=="string"?v.integrity:void 0,nonce:typeof v.nonce=="string"?v.nonce:void 0,type:typeof v.type=="string"?v.type:void 0,fetchPriority:typeof v.fetchPriority=="string"?v.fetchPriority:void 0,referrerPolicy:typeof v.referrerPolicy=="string"?v.referrerPolicy:void 0,imageSrcSet:typeof v.imageSrcSet=="string"?v.imageSrcSet:void 0,imageSizes:typeof v.imageSizes=="string"?v.imageSizes:void 0,media:typeof v.media=="string"?v.media:void 0})}},r.preloadModule=function(b,v){if(typeof b=="string")if(v){var k=m(v.as,v.crossOrigin);c.d.m(b,{as:typeof v.as=="string"&&v.as!=="script"?v.as:void 0,crossOrigin:k,integrity:typeof v.integrity=="string"?v.integrity:void 0})}else c.d.m(b)},r.requestFormReset=function(b){c.d.r(b)},r.unstable_batchedUpdates=function(b,v){return b(v)},r.useFormState=function(b,v,k){return h.H.useFormState(b,v,k)},r.useFormStatus=function(){return h.H.useHostTransitionStatus()},r.version="19.2.4"}),Vs=Kr((r,l)=>{function o(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(o)}catch(s){console.error(s)}}o(),l.exports=jk()}),Ok=Kr(r=>{var l=Rk(),o=Fe(),s=Vs();function c(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var n=2;n<arguments.length;n++)t+="&args[]="+encodeURIComponent(arguments[n])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function d(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function f(e){var t=e,n=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(n=t.return),e=t.return;while(e)}return t.tag===3?n:null}function h(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function m(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function b(e){if(f(e)!==e)throw Error(c(188))}function v(e){var t=e.alternate;if(!t){if(t=f(e),t===null)throw Error(c(188));return t!==e?null:e}for(var n=e,a=t;;){var i=n.return;if(i===null)break;var u=i.alternate;if(u===null){if(a=i.return,a!==null){n=a;continue}break}if(i.child===u.child){for(u=i.child;u;){if(u===n)return b(i),e;if(u===a)return b(i),t;u=u.sibling}throw Error(c(188))}if(n.return!==a.return)n=i,a=u;else{for(var p=!1,g=i.child;g;){if(g===n){p=!0,n=i,a=u;break}if(g===a){p=!0,a=i,n=u;break}g=g.sibling}if(!p){for(g=u.child;g;){if(g===n){p=!0,n=u,a=i;break}if(g===a){p=!0,a=u,n=i;break}g=g.sibling}if(!p)throw Error(c(189))}}if(n.alternate!==a)throw Error(c(190))}if(n.tag!==3)throw Error(c(188));return n.stateNode.current===n?e:t}function k(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=k(e),t!==null)return t;e=e.sibling}return null}var y=Object.assign,A=Symbol.for("react.element"),$=Symbol.for("react.transitional.element"),w=Symbol.for("react.portal"),C=Symbol.for("react.fragment"),D=Symbol.for("react.strict_mode"),P=Symbol.for("react.profiler"),W=Symbol.for("react.consumer"),Q=Symbol.for("react.context"),re=Symbol.for("react.forward_ref"),Z=Symbol.for("react.suspense"),ee=Symbol.for("react.suspense_list"),q=Symbol.for("react.memo"),de=Symbol.for("react.lazy"),ke=Symbol.for("react.activity"),je=Symbol.for("react.memo_cache_sentinel"),Be=Symbol.iterator;function J(e){return e===null||typeof e!="object"?null:(e=Be&&e[Be]||e["@@iterator"],typeof e=="function"?e:null)}var fe=Symbol.for("react.client.reference");function G(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===fe?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case C:return"Fragment";case P:return"Profiler";case D:return"StrictMode";case Z:return"Suspense";case ee:return"SuspenseList";case ke:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case w:return"Portal";case Q:return e.displayName||"Context";case W:return(e._context.displayName||"Context")+".Consumer";case re:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case q:return t=e.displayName||null,t!==null?t:G(e.type)||"Memo";case de:t=e._payload,e=e._init;try{return G(e(t))}catch{}}return null}var I=Array.isArray,z=o.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,R=s.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,ve={pending:!1,data:null,method:null,action:null},ce=[],pe=-1;function E(e){return{current:e}}function O(e){0>pe||(e.current=ce[pe],ce[pe]=null,pe--)}function H(e,t){pe++,ce[pe]=e.current,e.current=t}var te=E(null),X=E(null),Y=E(null),be=E(null);function We(e,t){switch(H(Y,t),H(X,e),H(te,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?Sm(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=Sm(t),e=Fm(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}O(te),H(te,e)}function Ce(){O(te),O(X),O(Y)}function Dt(e){e.memoizedState!==null&&H(be,e);var t=te.current,n=Fm(t,e.type);t!==n&&(H(X,e),H(te,n))}function Oe(e){X.current===e&&(O(te),O(X)),be.current===e&&(O(be),Po._currentValue=ve)}var ut,mt;function we(e){if(ut===void 0)try{throw Error()}catch(n){var t=n.stack.trim().match(/\n( *(at )?)/);ut=t&&t[1]||"",mt=-1<n.stack.indexOf(`
    at`)?" (<anonymous>)":-1<n.stack.indexOf("@")?"@unknown:0:0":""}return`
`+ut+e+mt}var ge=!1;function _e(e,t){if(!e||ge)return"";ge=!0;var n=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var a={DetermineComponentFrameRoot:function(){try{if(t){var U=function(){throw Error()};if(Object.defineProperty(U.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(U,[])}catch(T){var j=T}Reflect.construct(e,[],U)}else{try{U.call()}catch(T){j=T}e.call(U.prototype)}}else{try{throw Error()}catch(T){j=T}(U=e())&&typeof U.catch=="function"&&U.catch(function(){})}}catch(T){if(T&&j&&typeof T.stack=="string")return[T.stack,j.stack]}return[null,null]}};a.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var i=Object.getOwnPropertyDescriptor(a.DetermineComponentFrameRoot,"name");i&&i.configurable&&Object.defineProperty(a.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var u=a.DetermineComponentFrameRoot(),p=u[0],g=u[1];if(p&&g){var x=p.split(`
`),N=g.split(`
`);for(i=a=0;a<x.length&&!x[a].includes("DetermineComponentFrameRoot");)a++;for(;i<N.length&&!N[i].includes("DetermineComponentFrameRoot");)i++;if(a===x.length||i===N.length)for(a=x.length-1,i=N.length-1;1<=a&&0<=i&&x[a]!==N[i];)i--;for(;1<=a&&0<=i;a--,i--)if(x[a]!==N[i]){if(a!==1||i!==1)do if(a--,i--,0>i||x[a]!==N[i]){var L=`
`+x[a].replace(" at new "," at ");return e.displayName&&L.includes("<anonymous>")&&(L=L.replace("<anonymous>",e.displayName)),L}while(1<=a&&0<=i);break}}}finally{ge=!1,Error.prepareStackTrace=n}return(n=e?e.displayName||e.name:"")?we(n):""}function gt(e,t){switch(e.tag){case 26:case 27:case 5:return we(e.type);case 16:return we("Lazy");case 13:return e.child!==t&&t!==null?we("Suspense Fallback"):we("Suspense");case 19:return we("SuspenseList");case 0:case 15:return _e(e.type,!1);case 11:return _e(e.type.render,!1);case 1:return _e(e.type,!0);case 31:return we("Activity");default:return""}}function br(e){try{var t="",n=null;do t+=gt(e,n),n=e,e=e.return;while(e);return t}catch(a){return`
Error generating stack: `+a.message+`
`+a.stack}}var Pr=Object.prototype.hasOwnProperty,aa=l.unstable_scheduleCallback,ir=l.unstable_cancelCallback,At=l.unstable_shouldYield,Kl=l.unstable_requestPaint,Bt=l.unstable_now,la=l.unstable_getCurrentPriorityLevel,Ql=l.unstable_ImmediatePriority,Gl=l.unstable_UserBlockingPriority,za=l.unstable_NormalPriority,ni=l.unstable_LowPriority,Pa=l.unstable_IdlePriority,La=l.log,_t=l.unstable_setDisableYieldValue,Pe=null,Nt=null;function Lr(e){if(typeof La=="function"&&_t(e),Nt&&typeof Nt.setStrictMode=="function")try{Nt.setStrictMode(Pe,e)}catch{}}var Rt=Math.clz32?Math.clz32:ai,Ir=Math.log,xn=Math.LN2;function ai(e){return e>>>=0,e===0?32:31-(Ir(e)/xn|0)|0}var Ia=256,Ma=262144,$a=4194304;function Mr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Qr(e,t,n){var a=e.pendingLanes;if(a===0)return 0;var i=0,u=e.suspendedLanes,p=e.pingedLanes;e=e.warmLanes;var g=a&134217727;return g!==0?(a=g&~u,a!==0?i=Mr(a):(p&=g,p!==0?i=Mr(p):n||(n=g&~e,n!==0&&(i=Mr(n))))):(g=a&~u,g!==0?i=Mr(g):p!==0?i=Mr(p):n||(n=a&~e,n!==0&&(i=Mr(n)))),i===0?0:t!==0&&t!==i&&(t&u)===0&&(u=i&-i,n=t&-t,u>=n||u===32&&(n&4194048)!==0)?t:i}function En(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function oa(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function Ua(){var e=$a;return $a<<=1,($a&62914560)===0&&($a=4194304),e}function Br(e){for(var t=[],n=0;31>n;n++)t.push(e);return t}function Cn(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function au(e,t,n,a,i,u){var p=e.pendingLanes;e.pendingLanes=n,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=n,e.entangledLanes&=n,e.errorRecoveryDisabledLanes&=n,e.shellSuspendCounter=0;var g=e.entanglements,x=e.expirationTimes,N=e.hiddenUpdates;for(n=p&~n;0<n;){var L=31-Rt(n),U=1<<L;g[L]=0,x[L]=-1;var j=N[L];if(j!==null)for(N[L]=null,L=0;L<j.length;L++){var T=j[L];T!==null&&(T.lane&=-536870913)}n&=~U}a!==0&&ia(e,a,0),u!==0&&i===0&&e.tag!==0&&(e.suspendedLanes|=u&~(p&~t))}function ia(e,t,n){e.pendingLanes|=t,e.suspendedLanes&=~t;var a=31-Rt(t);e.entangledLanes|=t,e.entanglements[a]=e.entanglements[a]|1073741824|n&261930}function Xl(e,t){var n=e.entangledLanes|=t;for(e=e.entanglements;n;){var a=31-Rt(n),i=1<<a;i&t|e[a]&t&&(e[a]|=t),n&=~i}}function li(e,t){var n=t&-t;return n=(n&42)!==0?1:Jl(n),(n&(e.suspendedLanes|t))!==0?0:n}function Jl(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function jt(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function Yl(){var e=R.p;return e!==0?e:(e=window.event,e===void 0?32:Gm(e.type))}function Zl(e,t){var n=R.p;try{return R.p=e,t()}finally{R.p=n}}var $r=Math.random().toString(36).slice(2),ot="__reactFiber$"+$r,vt="__reactProps$"+$r,Gr="__reactContainer$"+$r,qa="__reactEvents$"+$r,oi="__reactListeners$"+$r,V="__reactHandles$"+$r,le="__reactResources$"+$r,he="__reactMarker$"+$r;function Ae(e){delete e[ot],delete e[vt],delete e[qa],delete e[oi],delete e[V]}function Ne(e){var t=e[ot];if(t)return t;for(var n=e.parentNode;n;){if(t=n[Gr]||n[ot]){if(n=t.alternate,t.child!==null||n!==null&&n.child!==null)for(e=jm(e);e!==null;){if(n=e[ot])return n;e=jm(e)}return t}e=n,n=e.parentNode}return null}function Ze(e){if(e=e[ot]||e[Gr]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function bt(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(c(33))}function Tt(e){var t=e[le];return t||(t=e[le]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function at(e){e[he]=!0}var ff=new Set,pf={};function sa(e,t){Ha(e,t),Ha(e+"Capture",t)}function Ha(e,t){for(pf[e]=t,e=0;e<t.length;e++)ff.add(t[e])}var lb=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),hf={},mf={};function ob(e){return Pr.call(mf,e)?!0:Pr.call(hf,e)?!1:lb.test(e)?mf[e]=!0:(hf[e]=!0,!1)}function ii(e,t,n){if(ob(t))if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var a=t.toLowerCase().slice(0,5);if(a!=="data-"&&a!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+n)}}function si(e,t,n){if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+n)}}function Xr(e,t,n,a){if(a===null)e.removeAttribute(n);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(n);return}e.setAttributeNS(t,n,""+a)}}function yr(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function gf(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function ib(e,t,n){var a=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof a<"u"&&typeof a.get=="function"&&typeof a.set=="function"){var i=a.get,u=a.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return i.call(this)},set:function(p){n=""+p,u.call(this,p)}}),Object.defineProperty(e,t,{enumerable:a.enumerable}),{getValue:function(){return n},setValue:function(p){n=""+p},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function lu(e){if(!e._valueTracker){var t=gf(e)?"checked":"value";e._valueTracker=ib(e,t,""+e[t])}}function vf(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var n=t.getValue(),a="";return e&&(a=gf(e)?e.checked?"true":"false":e.value),e=a,e!==n?(t.setValue(e),!0):!1}function ui(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var sb=/[\n"\\]/g;function _r(e){return e.replace(sb,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function ou(e,t,n,a,i,u,p,g){e.name="",p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"?e.type=p:e.removeAttribute("type"),t!=null?p==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+yr(t)):e.value!==""+yr(t)&&(e.value=""+yr(t)):p!=="submit"&&p!=="reset"||e.removeAttribute("value"),t!=null?iu(e,p,yr(t)):n!=null?iu(e,p,yr(n)):a!=null&&e.removeAttribute("value"),i==null&&u!=null&&(e.defaultChecked=!!u),i!=null&&(e.checked=i&&typeof i!="function"&&typeof i!="symbol"),g!=null&&typeof g!="function"&&typeof g!="symbol"&&typeof g!="boolean"?e.name=""+yr(g):e.removeAttribute("name")}function bf(e,t,n,a,i,u,p,g){if(u!=null&&typeof u!="function"&&typeof u!="symbol"&&typeof u!="boolean"&&(e.type=u),t!=null||n!=null){if(!(u!=="submit"&&u!=="reset"||t!=null)){lu(e);return}n=n!=null?""+yr(n):"",t=t!=null?""+yr(t):n,g||t===e.value||(e.value=t),e.defaultValue=t}a=a??i,a=typeof a!="function"&&typeof a!="symbol"&&!!a,e.checked=g?e.checked:!!a,e.defaultChecked=!!a,p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"&&(e.name=p),lu(e)}function iu(e,t,n){t==="number"&&ui(e.ownerDocument)===e||e.defaultValue===""+n||(e.defaultValue=""+n)}function Va(e,t,n,a){if(e=e.options,t){t={};for(var i=0;i<n.length;i++)t["$"+n[i]]=!0;for(n=0;n<e.length;n++)i=t.hasOwnProperty("$"+e[n].value),e[n].selected!==i&&(e[n].selected=i),i&&a&&(e[n].defaultSelected=!0)}else{for(n=""+yr(n),t=null,i=0;i<e.length;i++){if(e[i].value===n){e[i].selected=!0,a&&(e[i].defaultSelected=!0);return}t!==null||e[i].disabled||(t=e[i])}t!==null&&(t.selected=!0)}}function yf(e,t,n){if(t!=null&&(t=""+yr(t),t!==e.value&&(e.value=t),n==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=n!=null?""+yr(n):""}function kf(e,t,n,a){if(t==null){if(a!=null){if(n!=null)throw Error(c(92));if(I(a)){if(1<a.length)throw Error(c(93));a=a[0]}n=a}n==null&&(n=""),t=n}n=yr(t),e.defaultValue=n,a=e.textContent,a===n&&a!==""&&a!==null&&(e.value=a),lu(e)}function Wa(e,t){if(t){var n=e.firstChild;if(n&&n===e.lastChild&&n.nodeType===3){n.nodeValue=t;return}}e.textContent=t}var ub=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function wf(e,t,n){var a=t.indexOf("--")===0;n==null||typeof n=="boolean"||n===""?a?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":a?e.setProperty(t,n):typeof n!="number"||n===0||ub.has(t)?t==="float"?e.cssFloat=n:e[t]=(""+n).trim():e[t]=n+"px"}function xf(e,t,n){if(t!=null&&typeof t!="object")throw Error(c(62));if(e=e.style,n!=null){for(var a in n)!n.hasOwnProperty(a)||t!=null&&t.hasOwnProperty(a)||(a.indexOf("--")===0?e.setProperty(a,""):a==="float"?e.cssFloat="":e[a]="");for(var i in t)a=t[i],t.hasOwnProperty(i)&&n[i]!==a&&wf(e,i,a)}else for(var u in t)t.hasOwnProperty(u)&&wf(e,u,t[u])}function su(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var cb=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),db=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function ci(e){return db.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function Jr(){}var uu=null;function cu(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var Ka=null,Qa=null;function Ef(e){var t=Ze(e);if(t&&(e=t.stateNode)){var n=e[vt]||null;e:switch(e=t.stateNode,t.type){case"input":if(ou(e,n.value,n.defaultValue,n.defaultValue,n.checked,n.defaultChecked,n.type,n.name),t=n.name,n.type==="radio"&&t!=null){for(n=e;n.parentNode;)n=n.parentNode;for(n=n.querySelectorAll('input[name="'+_r(""+t)+'"][type="radio"]'),t=0;t<n.length;t++){var a=n[t];if(a!==e&&a.form===e.form){var i=a[vt]||null;if(!i)throw Error(c(90));ou(a,i.value,i.defaultValue,i.defaultValue,i.checked,i.defaultChecked,i.type,i.name)}}for(t=0;t<n.length;t++)a=n[t],a.form===e.form&&vf(a)}break e;case"textarea":yf(e,n.value,n.defaultValue);break e;case"select":t=n.value,t!=null&&Va(e,!!n.multiple,t,!1)}}}var du=!1;function Cf(e,t,n){if(du)return e(t,n);du=!0;try{var a=e(t);return a}finally{if(du=!1,(Ka!==null||Qa!==null)&&(Yi(),Ka&&(t=Ka,e=Qa,Qa=Ka=null,Ef(t),e)))for(t=0;t<e.length;t++)Ef(e[t])}}function eo(e,t){var n=e.stateNode;if(n===null)return null;var a=n[vt]||null;if(a===null)return null;n=a[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(a=!a.disabled)||(e=e.type,a=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!a;break e;default:e=!1}if(e)return null;if(n&&typeof n!="function")throw Error(c(231,t,typeof n));return n}var Yr=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),fu=!1;if(Yr)try{Ga={},Object.defineProperty(Ga,"passive",{get:function(){fu=!0}}),window.addEventListener("test",Ga,Ga),window.removeEventListener("test",Ga,Ga)}catch{fu=!1}var Ga,Sn=null,pu=null,di=null;function Sf(){if(di)return di;var e,t=pu,n=t.length,a,i="value"in Sn?Sn.value:Sn.textContent,u=i.length;for(e=0;e<n&&t[e]===i[e];e++);var p=n-e;for(a=1;a<=p&&t[n-a]===i[u-a];a++);return di=i.slice(e,1<a?1-a:void 0)}function fi(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function pi(){return!0}function Ff(){return!1}function Gt(e){function t(n,a,i,u,p){this._reactName=n,this._targetInst=i,this.type=a,this.nativeEvent=u,this.target=p,this.currentTarget=null;for(var g in e)e.hasOwnProperty(g)&&(n=e[g],this[g]=n?n(u):u[g]);return this.isDefaultPrevented=(u.defaultPrevented!=null?u.defaultPrevented:u.returnValue===!1)?pi:Ff,this.isPropagationStopped=Ff,this}return y(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var n=this.nativeEvent;n&&(n.preventDefault?n.preventDefault():typeof n.returnValue!="unknown"&&(n.returnValue=!1),this.isDefaultPrevented=pi)},stopPropagation:function(){var n=this.nativeEvent;n&&(n.stopPropagation?n.stopPropagation():typeof n.cancelBubble!="unknown"&&(n.cancelBubble=!0),this.isPropagationStopped=pi)},persist:function(){},isPersistent:pi}),t}var ua={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},hi=Gt(ua),to=y({},ua,{view:0,detail:0}),fb=Gt(to),hu,mu,ro,mi=y({},to,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:vu,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==ro&&(ro&&e.type==="mousemove"?(hu=e.screenX-ro.screenX,mu=e.screenY-ro.screenY):mu=hu=0,ro=e),hu)},movementY:function(e){return"movementY"in e?e.movementY:mu}}),Df=Gt(mi),pb=y({},mi,{dataTransfer:0}),hb=Gt(pb),mb=y({},to,{relatedTarget:0}),gu=Gt(mb),gb=y({},ua,{animationName:0,elapsedTime:0,pseudoElement:0}),vb=Gt(gb),bb=y({},ua,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),yb=Gt(bb),kb=y({},ua,{data:0}),Af=Gt(kb),wb={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},xb={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},Eb={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function Cb(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=Eb[e])?!!t[e]:!1}function vu(){return Cb}var Sb=y({},to,{key:function(e){if(e.key){var t=wb[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=fi(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?xb[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:vu,charCode:function(e){return e.type==="keypress"?fi(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?fi(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),Fb=Gt(Sb),Db=y({},mi,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),Bf=Gt(Db),Ab=y({},to,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:vu}),Bb=Gt(Ab),_b=y({},ua,{propertyName:0,elapsedTime:0,pseudoElement:0}),Nb=Gt(_b),Rb=y({},mi,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),jb=Gt(Rb),Ob=y({},ua,{newState:0,oldState:0}),Tb=Gt(Ob),zb=[9,13,27,32],bu=Yr&&"CompositionEvent"in window,no=null;Yr&&"documentMode"in document&&(no=document.documentMode);var Pb=Yr&&"TextEvent"in window&&!no,_f=Yr&&(!bu||no&&8<no&&11>=no),Nf=" ",Rf=!1;function jf(e,t){switch(e){case"keyup":return zb.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Of(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var Xa=!1;function Lb(e,t){switch(e){case"compositionend":return Of(t);case"keypress":return t.which!==32?null:(Rf=!0,Nf);case"textInput":return e=t.data,e===Nf&&Rf?null:e;default:return null}}function Ib(e,t){if(Xa)return e==="compositionend"||!bu&&jf(e,t)?(e=Sf(),di=pu=Sn=null,Xa=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return _f&&t.locale!=="ko"?null:t.data;default:return null}}var Mb={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function Tf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!Mb[e.type]:t==="textarea"}function zf(e,t,n,a){Ka?Qa?Qa.push(a):Qa=[a]:Ka=a,t=is(t,"onChange"),0<t.length&&(n=new hi("onChange","change",null,n,a),e.push({event:n,listeners:t}))}var ao=null,lo=null;function $b(e){ym(e,0)}function gi(e){var t=bt(e);if(vf(t))return e}function Pf(e,t){if(e==="change")return t}var Lf=!1;Yr&&(Yr?(vi="oninput"in document,vi||(ku=document.createElement("div"),ku.setAttribute("oninput","return;"),vi=typeof ku.oninput=="function"),yu=vi):yu=!1,Lf=yu&&(!document.documentMode||9<document.documentMode));var yu,vi,ku;function If(){ao&&(ao.detachEvent("onpropertychange",Mf),lo=ao=null)}function Mf(e){if(e.propertyName==="value"&&gi(lo)){var t=[];zf(t,lo,e,cu(e)),Cf($b,t)}}function Ub(e,t,n){e==="focusin"?(If(),ao=t,lo=n,ao.attachEvent("onpropertychange",Mf)):e==="focusout"&&If()}function qb(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return gi(lo)}function Hb(e,t){if(e==="click")return gi(t)}function Vb(e,t){if(e==="input"||e==="change")return gi(t)}function Wb(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var sr=typeof Object.is=="function"?Object.is:Wb;function oo(e,t){if(sr(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var n=Object.keys(e),a=Object.keys(t);if(n.length!==a.length)return!1;for(a=0;a<n.length;a++){var i=n[a];if(!Pr.call(t,i)||!sr(e[i],t[i]))return!1}return!0}function $f(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function Uf(e,t){var n=$f(e);e=0;for(var a;n;){if(n.nodeType===3){if(a=e+n.textContent.length,e<=t&&a>=t)return{node:n,offset:t-e};e=a}e:{for(;n;){if(n.nextSibling){n=n.nextSibling;break e}n=n.parentNode}n=void 0}n=$f(n)}}function qf(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?qf(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function Hf(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=ui(e.document);t instanceof e.HTMLIFrameElement;){try{var n=typeof t.contentWindow.location.href=="string"}catch{n=!1}if(n)e=t.contentWindow;else break;t=ui(e.document)}return t}function wu(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var Kb=Yr&&"documentMode"in document&&11>=document.documentMode,Ja=null,xu=null,io=null,Eu=!1;function Vf(e,t,n){var a=n.window===n?n.document:n.nodeType===9?n:n.ownerDocument;Eu||Ja==null||Ja!==ui(a)||(a=Ja,"selectionStart"in a&&wu(a)?a={start:a.selectionStart,end:a.selectionEnd}:(a=(a.ownerDocument&&a.ownerDocument.defaultView||window).getSelection(),a={anchorNode:a.anchorNode,anchorOffset:a.anchorOffset,focusNode:a.focusNode,focusOffset:a.focusOffset}),io&&oo(io,a)||(io=a,a=is(xu,"onSelect"),0<a.length&&(t=new hi("onSelect","select",null,t,n),e.push({event:t,listeners:a}),t.target=Ja)))}function ca(e,t){var n={};return n[e.toLowerCase()]=t.toLowerCase(),n["Webkit"+e]="webkit"+t,n["Moz"+e]="moz"+t,n}var Ya={animationend:ca("Animation","AnimationEnd"),animationiteration:ca("Animation","AnimationIteration"),animationstart:ca("Animation","AnimationStart"),transitionrun:ca("Transition","TransitionRun"),transitionstart:ca("Transition","TransitionStart"),transitioncancel:ca("Transition","TransitionCancel"),transitionend:ca("Transition","TransitionEnd")},Cu={},Wf={};Yr&&(Wf=document.createElement("div").style,"AnimationEvent"in window||(delete Ya.animationend.animation,delete Ya.animationiteration.animation,delete Ya.animationstart.animation),"TransitionEvent"in window||delete Ya.transitionend.transition);function da(e){if(Cu[e])return Cu[e];if(!Ya[e])return e;var t=Ya[e],n;for(n in t)if(t.hasOwnProperty(n)&&n in Wf)return Cu[e]=t[n];return e}var Kf=da("animationend"),Qf=da("animationiteration"),Gf=da("animationstart"),Qb=da("transitionrun"),Gb=da("transitionstart"),Xb=da("transitioncancel"),Xf=da("transitionend"),Jf=new Map,Su="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");Su.push("scrollEnd");function Nr(e,t){Jf.set(e,t),sa(t,[e])}var bi=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},kr=[],Za=0,Fu=0;function yi(){for(var e=Za,t=Fu=Za=0;t<e;){var n=kr[t];kr[t++]=null;var a=kr[t];kr[t++]=null;var i=kr[t];kr[t++]=null;var u=kr[t];if(kr[t++]=null,a!==null&&i!==null){var p=a.pending;p===null?i.next=i:(i.next=p.next,p.next=i),a.pending=i}u!==0&&Yf(n,i,u)}}function ki(e,t,n,a){kr[Za++]=e,kr[Za++]=t,kr[Za++]=n,kr[Za++]=a,Fu|=a,e.lanes|=a,e=e.alternate,e!==null&&(e.lanes|=a)}function Du(e,t,n,a){return ki(e,t,n,a),wi(e)}function fa(e,t){return ki(e,null,null,t),wi(e)}function Yf(e,t,n){e.lanes|=n;var a=e.alternate;a!==null&&(a.lanes|=n);for(var i=!1,u=e.return;u!==null;)u.childLanes|=n,a=u.alternate,a!==null&&(a.childLanes|=n),u.tag===22&&(e=u.stateNode,e===null||e._visibility&1||(i=!0)),e=u,u=u.return;return e.tag===3?(u=e.stateNode,i&&t!==null&&(i=31-Rt(n),e=u.hiddenUpdates,a=e[i],a===null?e[i]=[t]:a.push(t),t.lane=n|536870912),u):null}function wi(e){if(50<_o)throw _o=0,zc=null,Error(c(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var el={};function Jb(e,t,n,a){this.tag=e,this.key=n,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=a,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function ur(e,t,n,a){return new Jb(e,t,n,a)}function Au(e){return e=e.prototype,!(!e||!e.isReactComponent)}function Zr(e,t){var n=e.alternate;return n===null?(n=ur(e.tag,t,e.key,e.mode),n.elementType=e.elementType,n.type=e.type,n.stateNode=e.stateNode,n.alternate=e,e.alternate=n):(n.pendingProps=t,n.type=e.type,n.flags=0,n.subtreeFlags=0,n.deletions=null),n.flags=e.flags&65011712,n.childLanes=e.childLanes,n.lanes=e.lanes,n.child=e.child,n.memoizedProps=e.memoizedProps,n.memoizedState=e.memoizedState,n.updateQueue=e.updateQueue,t=e.dependencies,n.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},n.sibling=e.sibling,n.index=e.index,n.ref=e.ref,n.refCleanup=e.refCleanup,n}function Zf(e,t){e.flags&=65011714;var n=e.alternate;return n===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=n.childLanes,e.lanes=n.lanes,e.child=n.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=n.memoizedProps,e.memoizedState=n.memoizedState,e.updateQueue=n.updateQueue,e.type=n.type,t=n.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function xi(e,t,n,a,i,u){var p=0;if(a=e,typeof e=="function")Au(e)&&(p=1);else if(typeof e=="string")p=ek(e,n,te.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case ke:return e=ur(31,n,t,i),e.elementType=ke,e.lanes=u,e;case C:return pa(n.children,i,u,t);case D:p=8,i|=24;break;case P:return e=ur(12,n,t,i|2),e.elementType=P,e.lanes=u,e;case Z:return e=ur(13,n,t,i),e.elementType=Z,e.lanes=u,e;case ee:return e=ur(19,n,t,i),e.elementType=ee,e.lanes=u,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case Q:p=10;break e;case W:p=9;break e;case re:p=11;break e;case q:p=14;break e;case de:p=16,a=null;break e}p=29,n=Error(c(130,e===null?"null":typeof e,"")),a=null}return t=ur(p,n,t,i),t.elementType=e,t.type=a,t.lanes=u,t}function pa(e,t,n,a){return e=ur(7,e,a,t),e.lanes=n,e}function Bu(e,t,n){return e=ur(6,e,null,t),e.lanes=n,e}function ep(e){var t=ur(18,null,null,0);return t.stateNode=e,t}function _u(e,t,n){return t=ur(4,e.children!==null?e.children:[],e.key,t),t.lanes=n,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var tp=new WeakMap;function wr(e,t){if(typeof e=="object"&&e!==null){var n=tp.get(e);return n!==void 0?n:(t={value:e,source:t,stack:br(t)},tp.set(e,t),t)}return{value:e,source:t,stack:br(t)}}var tl=[],rl=0,Ei=null,so=0,xr=[],Er=0,Fn=null,Ur=1,qr="";function en(e,t){tl[rl++]=so,tl[rl++]=Ei,Ei=e,so=t}function rp(e,t,n){xr[Er++]=Ur,xr[Er++]=qr,xr[Er++]=Fn,Fn=e;var a=Ur;e=qr;var i=32-Rt(a)-1;a&=~(1<<i),n+=1;var u=32-Rt(t)+i;if(30<u){var p=i-i%5;u=(a&(1<<p)-1).toString(32),a>>=p,i-=p,Ur=1<<32-Rt(t)+i|n<<i|a,qr=u+e}else Ur=1<<u|n<<i|a,qr=e}function Nu(e){e.return!==null&&(en(e,1),rp(e,1,0))}function Ru(e){for(;e===Ei;)Ei=tl[--rl],tl[rl]=null,so=tl[--rl],tl[rl]=null;for(;e===Fn;)Fn=xr[--Er],xr[Er]=null,qr=xr[--Er],xr[Er]=null,Ur=xr[--Er],xr[Er]=null}function np(e,t){xr[Er++]=Ur,xr[Er++]=qr,xr[Er++]=Fn,Ur=t.id,qr=t.overflow,Fn=e}var zt=null,et=null,Me=!1,Dn=null,Cr=!1,ju=Error(c(519));function An(e){var t=Error(c(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw uo(wr(t,e)),ju}function ap(e){var t=e.stateNode,n=e.type,a=e.memoizedProps;switch(t[ot]=e,t[vt]=a,n){case"dialog":ze("cancel",t),ze("close",t);break;case"iframe":case"object":case"embed":ze("load",t);break;case"video":case"audio":for(n=0;n<Ro.length;n++)ze(Ro[n],t);break;case"source":ze("error",t);break;case"img":case"image":case"link":ze("error",t),ze("load",t);break;case"details":ze("toggle",t);break;case"input":ze("invalid",t),bf(t,a.value,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name,!0);break;case"select":ze("invalid",t);break;case"textarea":ze("invalid",t),kf(t,a.value,a.defaultValue,a.children)}n=a.children,typeof n!="string"&&typeof n!="number"&&typeof n!="bigint"||t.textContent===""+n||a.suppressHydrationWarning===!0||Em(t.textContent,n)?(a.popover!=null&&(ze("beforetoggle",t),ze("toggle",t)),a.onScroll!=null&&ze("scroll",t),a.onScrollEnd!=null&&ze("scrollend",t),a.onClick!=null&&(t.onclick=Jr),t=!0):t=!1,t||An(e,!0)}function lp(e){for(zt=e.return;zt;)switch(zt.tag){case 5:case 31:case 13:Cr=!1;return;case 27:case 3:Cr=!0;return;default:zt=zt.return}}function nl(e){if(e!==zt)return!1;if(!Me)return lp(e),Me=!0,!1;var t=e.tag,n;if((n=t!==3&&t!==27)&&((n=t===5)&&(n=e.type,n=!(n!=="form"&&n!=="button")||Gc(e.type,e.memoizedProps)),n=!n),n&&et&&An(e),lp(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(c(317));et=Rm(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(c(317));et=Rm(e)}else t===27?(t=et,Un(e.type)?(e=ed,ed=null,et=e):et=t):et=zt?Sr(e.stateNode.nextSibling):null;return!0}function ha(){et=zt=null,Me=!1}function Ou(){var e=Dn;return e!==null&&(Zt===null?Zt=e:Zt.push.apply(Zt,e),Dn=null),e}function uo(e){Dn===null?Dn=[e]:Dn.push(e)}var Tu=E(null),ma=null,tn=null;function Bn(e,t,n){H(Tu,t._currentValue),t._currentValue=n}function rn(e){e._currentValue=Tu.current,O(Tu)}function zu(e,t,n){for(;e!==null;){var a=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,a!==null&&(a.childLanes|=t)):a!==null&&(a.childLanes&t)!==t&&(a.childLanes|=t),e===n)break;e=e.return}}function Pu(e,t,n,a){var i=e.child;for(i!==null&&(i.return=e);i!==null;){var u=i.dependencies;if(u!==null){var p=i.child;u=u.firstContext;e:for(;u!==null;){var g=u;u=i;for(var x=0;x<t.length;x++)if(g.context===t[x]){u.lanes|=n,g=u.alternate,g!==null&&(g.lanes|=n),zu(u.return,n,e),a||(p=null);break e}u=g.next}}else if(i.tag===18){if(p=i.return,p===null)throw Error(c(341));p.lanes|=n,u=p.alternate,u!==null&&(u.lanes|=n),zu(p,n,e),p=null}else p=i.child;if(p!==null)p.return=i;else for(p=i;p!==null;){if(p===e){p=null;break}if(i=p.sibling,i!==null){i.return=p.return,p=i;break}p=p.return}i=p}}function al(e,t,n,a){e=null;for(var i=t,u=!1;i!==null;){if(!u){if((i.flags&524288)!==0)u=!0;else if((i.flags&262144)!==0)break}if(i.tag===10){var p=i.alternate;if(p===null)throw Error(c(387));if(p=p.memoizedProps,p!==null){var g=i.type;sr(i.pendingProps.value,p.value)||(e!==null?e.push(g):e=[g])}}else if(i===be.current){if(p=i.alternate,p===null)throw Error(c(387));p.memoizedState.memoizedState!==i.memoizedState.memoizedState&&(e!==null?e.push(Po):e=[Po])}i=i.return}e!==null&&Pu(t,e,n,a),t.flags|=262144}function Ci(e){for(e=e.firstContext;e!==null;){if(!sr(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function ga(e){ma=e,tn=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function Pt(e){return op(ma,e)}function Si(e,t){return ma===null&&ga(e),op(e,t)}function op(e,t){var n=t._currentValue;if(t={context:t,memoizedValue:n,next:null},tn===null){if(e===null)throw Error(c(308));tn=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else tn=tn.next=t;return n}var Yb=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(n,a){e.push(a)}};this.abort=function(){t.aborted=!0,e.forEach(function(n){return n()})}},Zb=l.unstable_scheduleCallback,ey=l.unstable_NormalPriority,yt={$$typeof:Q,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function Lu(){return{controller:new Yb,data:new Map,refCount:0}}function co(e){e.refCount--,e.refCount===0&&Zb(ey,function(){e.controller.abort()})}var fo=null,Iu=0,ll=0,ol=null;function ty(e,t){if(fo===null){var n=fo=[];Iu=0,ll=Uc(),ol={status:"pending",value:void 0,then:function(a){n.push(a)}}}return Iu++,t.then(ip,ip),t}function ip(){if(--Iu===0&&fo!==null){ol!==null&&(ol.status="fulfilled");var e=fo;fo=null,ll=0,ol=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function ry(e,t){var n=[],a={status:"pending",value:null,reason:null,then:function(i){n.push(i)}};return e.then(function(){a.status="fulfilled",a.value=t;for(var i=0;i<n.length;i++)(0,n[i])(t)},function(i){for(a.status="rejected",a.reason=i,i=0;i<n.length;i++)(0,n[i])(void 0)}),a}var sp=z.S;z.S=function(e,t){Vh=Bt(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&ty(e,t),sp!==null&&sp(e,t)};var va=E(null);function Mu(){var e=va.current;return e!==null?e:Ye.pooledCache}function Fi(e,t){t===null?H(va,va.current):H(va,t.pool)}function up(){var e=Mu();return e===null?null:{parent:yt._currentValue,pool:e}}var il=Error(c(460)),$u=Error(c(474)),Di=Error(c(542)),Ai={then:function(){}};function cp(e){return e=e.status,e==="fulfilled"||e==="rejected"}function dp(e,t,n){switch(n=e[n],n===void 0?e.push(t):n!==t&&(t.then(Jr,Jr),t=n),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,pp(e),e;default:if(typeof t.status=="string")t.then(Jr,Jr);else{if(e=Ye,e!==null&&100<e.shellSuspendCounter)throw Error(c(482));e=t,e.status="pending",e.then(function(a){if(t.status==="pending"){var i=t;i.status="fulfilled",i.value=a}},function(a){if(t.status==="pending"){var i=t;i.status="rejected",i.reason=a}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,pp(e),e}throw ya=t,il}}function ba(e){try{var t=e._init;return t(e._payload)}catch(n){throw n!==null&&typeof n=="object"&&typeof n.then=="function"?(ya=n,il):n}}var ya=null;function fp(){if(ya===null)throw Error(c(459));var e=ya;return ya=null,e}function pp(e){if(e===il||e===Di)throw Error(c(483))}var sl=null,po=0;function Bi(e){var t=po;return po+=1,sl===null&&(sl=[]),dp(sl,e,t)}function ho(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function _i(e,t){throw t.$$typeof===A?Error(c(525)):(e=Object.prototype.toString.call(t),Error(c(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function hp(e){function t(B,S){if(e){var _=B.deletions;_===null?(B.deletions=[S],B.flags|=16):_.push(S)}}function n(B,S){if(!e)return null;for(;S!==null;)t(B,S),S=S.sibling;return null}function a(B){for(var S=new Map;B!==null;)B.key!==null?S.set(B.key,B):S.set(B.index,B),B=B.sibling;return S}function i(B,S){return B=Zr(B,S),B.index=0,B.sibling=null,B}function u(B,S,_){return B.index=_,e?(_=B.alternate,_!==null?(_=_.index,_<S?(B.flags|=67108866,S):_):(B.flags|=67108866,S)):(B.flags|=1048576,S)}function p(B){return e&&B.alternate===null&&(B.flags|=67108866),B}function g(B,S,_,M){return S===null||S.tag!==6?(S=Bu(_,B.mode,M),S.return=B,S):(S=i(S,_),S.return=B,S)}function x(B,S,_,M){var me=_.type;return me===C?L(B,S,_.props.children,M,_.key):S!==null&&(S.elementType===me||typeof me=="object"&&me!==null&&me.$$typeof===de&&ba(me)===S.type)?(S=i(S,_.props),ho(S,_),S.return=B,S):(S=xi(_.type,_.key,_.props,null,B.mode,M),ho(S,_),S.return=B,S)}function N(B,S,_,M){return S===null||S.tag!==4||S.stateNode.containerInfo!==_.containerInfo||S.stateNode.implementation!==_.implementation?(S=_u(_,B.mode,M),S.return=B,S):(S=i(S,_.children||[]),S.return=B,S)}function L(B,S,_,M,me){return S===null||S.tag!==7?(S=pa(_,B.mode,M,me),S.return=B,S):(S=i(S,_),S.return=B,S)}function U(B,S,_){if(typeof S=="string"&&S!==""||typeof S=="number"||typeof S=="bigint")return S=Bu(""+S,B.mode,_),S.return=B,S;if(typeof S=="object"&&S!==null){switch(S.$$typeof){case $:return _=xi(S.type,S.key,S.props,null,B.mode,_),ho(_,S),_.return=B,_;case w:return S=_u(S,B.mode,_),S.return=B,S;case de:return S=ba(S),U(B,S,_)}if(I(S)||J(S))return S=pa(S,B.mode,_,null),S.return=B,S;if(typeof S.then=="function")return U(B,Bi(S),_);if(S.$$typeof===Q)return U(B,Si(B,S),_);_i(B,S)}return null}function j(B,S,_,M){var me=S!==null?S.key:null;if(typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint")return me!==null?null:g(B,S,""+_,M);if(typeof _=="object"&&_!==null){switch(_.$$typeof){case $:return _.key===me?x(B,S,_,M):null;case w:return _.key===me?N(B,S,_,M):null;case de:return _=ba(_),j(B,S,_,M)}if(I(_)||J(_))return me!==null?null:L(B,S,_,M,null);if(typeof _.then=="function")return j(B,S,Bi(_),M);if(_.$$typeof===Q)return j(B,S,Si(B,_),M);_i(B,_)}return null}function T(B,S,_,M,me){if(typeof M=="string"&&M!==""||typeof M=="number"||typeof M=="bigint")return B=B.get(_)||null,g(S,B,""+M,me);if(typeof M=="object"&&M!==null){switch(M.$$typeof){case $:return B=B.get(M.key===null?_:M.key)||null,x(S,B,M,me);case w:return B=B.get(M.key===null?_:M.key)||null,N(S,B,M,me);case de:return M=ba(M),T(B,S,_,M,me)}if(I(M)||J(M))return B=B.get(_)||null,L(S,B,M,me,null);if(typeof M.then=="function")return T(B,S,_,Bi(M),me);if(M.$$typeof===Q)return T(B,S,_,Si(S,M),me);_i(S,M)}return null}function ae(B,S,_,M){for(var me=null,qe=null,se=S,De=S=0,Ie=null;se!==null&&De<_.length;De++){se.index>De?(Ie=se,se=null):Ie=se.sibling;var He=j(B,se,_[De],M);if(He===null){se===null&&(se=Ie);break}e&&se&&He.alternate===null&&t(B,se),S=u(He,S,De),qe===null?me=He:qe.sibling=He,qe=He,se=Ie}if(De===_.length)return n(B,se),Me&&en(B,De),me;if(se===null){for(;De<_.length;De++)se=U(B,_[De],M),se!==null&&(S=u(se,S,De),qe===null?me=se:qe.sibling=se,qe=se);return Me&&en(B,De),me}for(se=a(se);De<_.length;De++)Ie=T(se,B,De,_[De],M),Ie!==null&&(e&&Ie.alternate!==null&&se.delete(Ie.key===null?De:Ie.key),S=u(Ie,S,De),qe===null?me=Ie:qe.sibling=Ie,qe=Ie);return e&&se.forEach(function(Kn){return t(B,Kn)}),Me&&en(B,De),me}function ye(B,S,_,M){if(_==null)throw Error(c(151));for(var me=null,qe=null,se=S,De=S=0,Ie=null,He=_.next();se!==null&&!He.done;De++,He=_.next()){se.index>De?(Ie=se,se=null):Ie=se.sibling;var Kn=j(B,se,He.value,M);if(Kn===null){se===null&&(se=Ie);break}e&&se&&Kn.alternate===null&&t(B,se),S=u(Kn,S,De),qe===null?me=Kn:qe.sibling=Kn,qe=Kn,se=Ie}if(He.done)return n(B,se),Me&&en(B,De),me;if(se===null){for(;!He.done;De++,He=_.next())He=U(B,He.value,M),He!==null&&(S=u(He,S,De),qe===null?me=He:qe.sibling=He,qe=He);return Me&&en(B,De),me}for(se=a(se);!He.done;De++,He=_.next())He=T(se,B,De,He.value,M),He!==null&&(e&&He.alternate!==null&&se.delete(He.key===null?De:He.key),S=u(He,S,De),qe===null?me=He:qe.sibling=He,qe=He);return e&&se.forEach(function(dk){return t(B,dk)}),Me&&en(B,De),me}function Je(B,S,_,M){if(typeof _=="object"&&_!==null&&_.type===C&&_.key===null&&(_=_.props.children),typeof _=="object"&&_!==null){switch(_.$$typeof){case $:e:{for(var me=_.key;S!==null;){if(S.key===me){if(me=_.type,me===C){if(S.tag===7){n(B,S.sibling),M=i(S,_.props.children),M.return=B,B=M;break e}}else if(S.elementType===me||typeof me=="object"&&me!==null&&me.$$typeof===de&&ba(me)===S.type){n(B,S.sibling),M=i(S,_.props),ho(M,_),M.return=B,B=M;break e}n(B,S);break}else t(B,S);S=S.sibling}_.type===C?(M=pa(_.props.children,B.mode,M,_.key),M.return=B,B=M):(M=xi(_.type,_.key,_.props,null,B.mode,M),ho(M,_),M.return=B,B=M)}return p(B);case w:e:{for(me=_.key;S!==null;){if(S.key===me)if(S.tag===4&&S.stateNode.containerInfo===_.containerInfo&&S.stateNode.implementation===_.implementation){n(B,S.sibling),M=i(S,_.children||[]),M.return=B,B=M;break e}else{n(B,S);break}else t(B,S);S=S.sibling}M=_u(_,B.mode,M),M.return=B,B=M}return p(B);case de:return _=ba(_),Je(B,S,_,M)}if(I(_))return ae(B,S,_,M);if(J(_)){if(me=J(_),typeof me!="function")throw Error(c(150));return _=me.call(_),ye(B,S,_,M)}if(typeof _.then=="function")return Je(B,S,Bi(_),M);if(_.$$typeof===Q)return Je(B,S,Si(B,_),M);_i(B,_)}return typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint"?(_=""+_,S!==null&&S.tag===6?(n(B,S.sibling),M=i(S,_),M.return=B,B=M):(n(B,S),M=Bu(_,B.mode,M),M.return=B,B=M),p(B)):n(B,S)}return function(B,S,_,M){try{po=0;var me=Je(B,S,_,M);return sl=null,me}catch(se){if(se===il||se===Di)throw se;var qe=ur(29,se,null,B.mode);return qe.lanes=M,qe.return=B,qe}finally{}}}var ka=hp(!0),mp=hp(!1),_n=!1;function Uu(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function qu(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function Nn(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function Rn(e,t,n){var a=e.updateQueue;if(a===null)return null;if(a=a.shared,(Ve&2)!==0){var i=a.pending;return i===null?t.next=t:(t.next=i.next,i.next=t),a.pending=t,t=wi(e),Yf(e,null,n),t}return ki(e,a,t,n),wi(e)}function mo(e,t,n){if(t=t.updateQueue,t!==null&&(t=t.shared,(n&4194048)!==0)){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,Xl(e,n)}}function Hu(e,t){var n=e.updateQueue,a=e.alternate;if(a!==null&&(a=a.updateQueue,n===a)){var i=null,u=null;if(n=n.firstBaseUpdate,n!==null){do{var p={lane:n.lane,tag:n.tag,payload:n.payload,callback:null,next:null};u===null?i=u=p:u=u.next=p,n=n.next}while(n!==null);u===null?i=u=t:u=u.next=t}else i=u=t;n={baseState:a.baseState,firstBaseUpdate:i,lastBaseUpdate:u,shared:a.shared,callbacks:a.callbacks},e.updateQueue=n;return}e=n.lastBaseUpdate,e===null?n.firstBaseUpdate=t:e.next=t,n.lastBaseUpdate=t}var Vu=!1;function go(){if(Vu){var e=ol;if(e!==null)throw e}}function vo(e,t,n,a){Vu=!1;var i=e.updateQueue;_n=!1;var u=i.firstBaseUpdate,p=i.lastBaseUpdate,g=i.shared.pending;if(g!==null){i.shared.pending=null;var x=g,N=x.next;x.next=null,p===null?u=N:p.next=N,p=x;var L=e.alternate;L!==null&&(L=L.updateQueue,g=L.lastBaseUpdate,g!==p&&(g===null?L.firstBaseUpdate=N:g.next=N,L.lastBaseUpdate=x))}if(u!==null){var U=i.baseState;p=0,L=N=x=null,g=u;do{var j=g.lane&-536870913,T=j!==g.lane;if(T?(Le&j)===j:(a&j)===j){j!==0&&j===ll&&(Vu=!0),L!==null&&(L=L.next={lane:0,tag:g.tag,payload:g.payload,callback:null,next:null});e:{var ae=e,ye=g;j=t;var Je=n;switch(ye.tag){case 1:if(ae=ye.payload,typeof ae=="function"){U=ae.call(Je,U,j);break e}U=ae;break e;case 3:ae.flags=ae.flags&-65537|128;case 0:if(ae=ye.payload,j=typeof ae=="function"?ae.call(Je,U,j):ae,j==null)break e;U=y({},U,j);break e;case 2:_n=!0}}j=g.callback,j!==null&&(e.flags|=64,T&&(e.flags|=8192),T=i.callbacks,T===null?i.callbacks=[j]:T.push(j))}else T={lane:j,tag:g.tag,payload:g.payload,callback:g.callback,next:null},L===null?(N=L=T,x=U):L=L.next=T,p|=j;if(g=g.next,g===null){if(g=i.shared.pending,g===null)break;T=g,g=T.next,T.next=null,i.lastBaseUpdate=T,i.shared.pending=null}}while(!0);L===null&&(x=U),i.baseState=x,i.firstBaseUpdate=N,i.lastBaseUpdate=L,u===null&&(i.shared.lanes=0),Pn|=p,e.lanes=p,e.memoizedState=U}}function gp(e,t){if(typeof e!="function")throw Error(c(191,e));e.call(t)}function vp(e,t){var n=e.callbacks;if(n!==null)for(e.callbacks=null,e=0;e<n.length;e++)gp(n[e],t)}var ul=E(null),Ni=E(0);function bp(e,t){e=fn,H(Ni,e),H(ul,t),fn=e|t.baseLanes}function Wu(){H(Ni,fn),H(ul,ul.current)}function Ku(){fn=Ni.current,O(ul),O(Ni)}var cr=E(null),Rr=null;function jn(e){var t=e.alternate;H(ft,ft.current&1),H(cr,e),Rr===null&&(t===null||ul.current!==null||t.memoizedState!==null)&&(Rr=e)}function Qu(e){H(ft,ft.current),H(cr,e),Rr===null&&(Rr=e)}function yp(e){e.tag===22?(H(ft,ft.current),H(cr,e),Rr===null&&(Rr=e)):On()}function On(){H(ft,ft.current),H(cr,cr.current)}function dr(e){O(cr),Rr===e&&(Rr=null),O(ft)}var ft=E(0);function Ri(e){for(var t=e;t!==null;){if(t.tag===13){var n=t.memoizedState;if(n!==null&&(n=n.dehydrated,n===null||Yc(n)||Zc(n)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var nn=0,Se=null,Ge=null,kt=null,ji=!1,cl=!1,wa=!1,Oi=0,bo=0,dl=null,ny=0;function ct(){throw Error(c(321))}function Gu(e,t){if(t===null)return!1;for(var n=0;n<t.length&&n<e.length;n++)if(!sr(e[n],t[n]))return!1;return!0}function Xu(e,t,n,a,i,u){return nn=u,Se=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,z.H=e===null||e.memoizedState===null?rh:dc,wa=!1,u=n(a,i),wa=!1,cl&&(u=wp(t,n,a,i)),kp(e),u}function kp(e){z.H=wo;var t=Ge!==null&&Ge.next!==null;if(nn=0,kt=Ge=Se=null,ji=!1,bo=0,dl=null,t)throw Error(c(300));e===null||wt||(e=e.dependencies,e!==null&&Ci(e)&&(wt=!0))}function wp(e,t,n,a){Se=e;var i=0;do{if(cl&&(dl=null),bo=0,cl=!1,25<=i)throw Error(c(301));if(i+=1,kt=Ge=null,e.updateQueue!=null){var u=e.updateQueue;u.lastEffect=null,u.events=null,u.stores=null,u.memoCache!=null&&(u.memoCache.index=0)}z.H=nh,u=t(n,a)}while(cl);return u}function ay(){var e=z.H,t=e.useState()[0];return t=typeof t.then=="function"?yo(t):t,e=e.useState()[0],(Ge!==null?Ge.memoizedState:null)!==e&&(Se.flags|=1024),t}function Ju(){var e=Oi!==0;return Oi=0,e}function Yu(e,t,n){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~n}function Zu(e){if(ji){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}ji=!1}nn=0,kt=Ge=Se=null,cl=!1,bo=Oi=0,dl=null}function Vt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return kt===null?Se.memoizedState=kt=e:kt=kt.next=e,kt}function pt(){if(Ge===null){var e=Se.alternate;e=e!==null?e.memoizedState:null}else e=Ge.next;var t=kt===null?Se.memoizedState:kt.next;if(t!==null)kt=t,Ge=e;else{if(e===null)throw Se.alternate===null?Error(c(467)):Error(c(310));Ge=e,e={memoizedState:Ge.memoizedState,baseState:Ge.baseState,baseQueue:Ge.baseQueue,queue:Ge.queue,next:null},kt===null?Se.memoizedState=kt=e:kt=kt.next=e}return kt}function Ti(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function yo(e){var t=bo;return bo+=1,dl===null&&(dl=[]),e=dp(dl,e,t),t=Se,(kt===null?t.memoizedState:kt.next)===null&&(t=t.alternate,z.H=t===null||t.memoizedState===null?rh:dc),e}function zi(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return yo(e);if(e.$$typeof===Q)return Pt(e)}throw Error(c(438,String(e)))}function ec(e){var t=null,n=Se.updateQueue;if(n!==null&&(t=n.memoCache),t==null){var a=Se.alternate;a!==null&&(a=a.updateQueue,a!==null&&(a=a.memoCache,a!=null&&(t={data:a.data.map(function(i){return i.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),n===null&&(n=Ti(),Se.updateQueue=n),n.memoCache=t,n=t.data[t.index],n===void 0)for(n=t.data[t.index]=Array(e),a=0;a<e;a++)n[a]=je;return t.index++,n}function an(e,t){return typeof t=="function"?t(e):t}function Pi(e){var t=pt();return tc(t,Ge,e)}function tc(e,t,n){var a=e.queue;if(a===null)throw Error(c(311));a.lastRenderedReducer=n;var i=e.baseQueue,u=a.pending;if(u!==null){if(i!==null){var p=i.next;i.next=u.next,u.next=p}t.baseQueue=i=u,a.pending=null}if(u=e.baseState,i===null)e.memoizedState=u;else{t=i.next;var g=p=null,x=null,N=t,L=!1;do{var U=N.lane&-536870913;if(U!==N.lane?(Le&U)===U:(nn&U)===U){var j=N.revertLane;if(j===0)x!==null&&(x=x.next={lane:0,revertLane:0,gesture:null,action:N.action,hasEagerState:N.hasEagerState,eagerState:N.eagerState,next:null}),U===ll&&(L=!0);else if((nn&j)===j){N=N.next,j===ll&&(L=!0);continue}else U={lane:0,revertLane:N.revertLane,gesture:null,action:N.action,hasEagerState:N.hasEagerState,eagerState:N.eagerState,next:null},x===null?(g=x=U,p=u):x=x.next=U,Se.lanes|=j,Pn|=j;U=N.action,wa&&n(u,U),u=N.hasEagerState?N.eagerState:n(u,U)}else j={lane:U,revertLane:N.revertLane,gesture:N.gesture,action:N.action,hasEagerState:N.hasEagerState,eagerState:N.eagerState,next:null},x===null?(g=x=j,p=u):x=x.next=j,Se.lanes|=U,Pn|=U;N=N.next}while(N!==null&&N!==t);if(x===null?p=u:x.next=g,!sr(u,e.memoizedState)&&(wt=!0,L&&(n=ol,n!==null)))throw n;e.memoizedState=u,e.baseState=p,e.baseQueue=x,a.lastRenderedState=u}return i===null&&(a.lanes=0),[e.memoizedState,a.dispatch]}function rc(e){var t=pt(),n=t.queue;if(n===null)throw Error(c(311));n.lastRenderedReducer=e;var a=n.dispatch,i=n.pending,u=t.memoizedState;if(i!==null){n.pending=null;var p=i=i.next;do u=e(u,p.action),p=p.next;while(p!==i);sr(u,t.memoizedState)||(wt=!0),t.memoizedState=u,t.baseQueue===null&&(t.baseState=u),n.lastRenderedState=u}return[u,a]}function xp(e,t,n){var a=Se,i=pt(),u=Me;if(u){if(n===void 0)throw Error(c(407));n=n()}else n=t();var p=!sr((Ge||i).memoizedState,n);if(p&&(i.memoizedState=n,wt=!0),i=i.queue,lc(Sp.bind(null,a,i,e),[e]),i.getSnapshot!==t||p||kt!==null&&kt.memoizedState.tag&1){if(a.flags|=2048,fl(9,{destroy:void 0},Cp.bind(null,a,i,n,t),null),Ye===null)throw Error(c(349));u||(nn&127)!==0||Ep(a,t,n)}return n}function Ep(e,t,n){e.flags|=16384,e={getSnapshot:t,value:n},t=Se.updateQueue,t===null?(t=Ti(),Se.updateQueue=t,t.stores=[e]):(n=t.stores,n===null?t.stores=[e]:n.push(e))}function Cp(e,t,n,a){t.value=n,t.getSnapshot=a,Fp(t)&&Dp(e)}function Sp(e,t,n){return n(function(){Fp(t)&&Dp(e)})}function Fp(e){var t=e.getSnapshot;e=e.value;try{var n=t();return!sr(e,n)}catch{return!0}}function Dp(e){var t=fa(e,2);t!==null&&er(t,e,2)}function nc(e){var t=Vt();if(typeof e=="function"){var n=e;if(e=n(),wa){Lr(!0);try{n()}finally{Lr(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:an,lastRenderedState:e},t}function Ap(e,t,n,a){return e.baseState=n,tc(e,Ge,typeof a=="function"?a:an)}function ly(e,t,n,a,i){if(Mi(e))throw Error(c(485));if(e=t.action,e!==null){var u={payload:i,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(p){u.listeners.push(p)}};z.T!==null?n(!0):u.isTransition=!1,a(u),n=t.pending,n===null?(u.next=t.pending=u,Bp(t,u)):(u.next=n.next,t.pending=n.next=u)}}function Bp(e,t){var n=t.action,a=t.payload,i=e.state;if(t.isTransition){var u=z.T,p={};z.T=p;try{var g=n(i,a),x=z.S;x!==null&&x(p,g),_p(e,t,g)}catch(N){ac(e,t,N)}finally{u!==null&&p.types!==null&&(u.types=p.types),z.T=u}}else try{u=n(i,a),_p(e,t,u)}catch(N){ac(e,t,N)}}function _p(e,t,n){n!==null&&typeof n=="object"&&typeof n.then=="function"?n.then(function(a){Np(e,t,a)},function(a){return ac(e,t,a)}):Np(e,t,n)}function Np(e,t,n){t.status="fulfilled",t.value=n,Rp(t),e.state=n,t=e.pending,t!==null&&(n=t.next,n===t?e.pending=null:(n=n.next,t.next=n,Bp(e,n)))}function ac(e,t,n){var a=e.pending;if(e.pending=null,a!==null){a=a.next;do t.status="rejected",t.reason=n,Rp(t),t=t.next;while(t!==a)}e.action=null}function Rp(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function jp(e,t){return t}function Op(e,t){if(Me){var n=Ye.formState;if(n!==null){e:{var a=Se;if(Me){if(et){t:{for(var i=et,u=Cr;i.nodeType!==8;){if(!u){i=null;break t}if(i=Sr(i.nextSibling),i===null){i=null;break t}}u=i.data,i=u==="F!"||u==="F"?i:null}if(i){et=Sr(i.nextSibling),a=i.data==="F!";break e}}An(a)}a=!1}a&&(t=n[0])}}return n=Vt(),n.memoizedState=n.baseState=t,a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:jp,lastRenderedState:t},n.queue=a,n=Zp.bind(null,Se,a),a.dispatch=n,a=nc(!1),u=cc.bind(null,Se,!1,a.queue),a=Vt(),i={state:t,dispatch:null,action:e,pending:null},a.queue=i,n=ly.bind(null,Se,i,u,n),i.dispatch=n,a.memoizedState=e,[t,n,!1]}function Tp(e){var t=pt();return zp(t,Ge,e)}function zp(e,t,n){if(t=tc(e,t,jp)[0],e=Pi(an)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var a=yo(t)}catch(p){throw p===il?Di:p}else a=t;t=pt();var i=t.queue,u=i.dispatch;return n!==t.memoizedState&&(Se.flags|=2048,fl(9,{destroy:void 0},oy.bind(null,i,n),null)),[a,u,e]}function oy(e,t){e.action=t}function Pp(e){var t=pt(),n=Ge;if(n!==null)return zp(t,n,e);pt(),t=t.memoizedState,n=pt();var a=n.queue.dispatch;return n.memoizedState=e,[t,a,!1]}function fl(e,t,n,a){return e={tag:e,create:n,deps:a,inst:t,next:null},t=Se.updateQueue,t===null&&(t=Ti(),Se.updateQueue=t),n=t.lastEffect,n===null?t.lastEffect=e.next=e:(a=n.next,n.next=e,e.next=a,t.lastEffect=e),e}function Lp(){return pt().memoizedState}function Li(e,t,n,a){var i=Vt();Se.flags|=e,i.memoizedState=fl(1|t,{destroy:void 0},n,a===void 0?null:a)}function Ii(e,t,n,a){var i=pt();a=a===void 0?null:a;var u=i.memoizedState.inst;Ge!==null&&a!==null&&Gu(a,Ge.memoizedState.deps)?i.memoizedState=fl(t,u,n,a):(Se.flags|=e,i.memoizedState=fl(1|t,u,n,a))}function Ip(e,t){Li(8390656,8,e,t)}function lc(e,t){Ii(2048,8,e,t)}function iy(e){Se.flags|=4;var t=Se.updateQueue;if(t===null)t=Ti(),Se.updateQueue=t,t.events=[e];else{var n=t.events;n===null?t.events=[e]:n.push(e)}}function Mp(e){var t=pt().memoizedState;return iy({ref:t,nextImpl:e}),function(){if((Ve&2)!==0)throw Error(c(440));return t.impl.apply(void 0,arguments)}}function $p(e,t){return Ii(4,2,e,t)}function Up(e,t){return Ii(4,4,e,t)}function qp(e,t){if(typeof t=="function"){e=e();var n=t(e);return function(){typeof n=="function"?n():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function Hp(e,t,n){n=n!=null?n.concat([e]):null,Ii(4,4,qp.bind(null,t,e),n)}function oc(){}function Vp(e,t){var n=pt();t=t===void 0?null:t;var a=n.memoizedState;return t!==null&&Gu(t,a[1])?a[0]:(n.memoizedState=[e,t],e)}function Wp(e,t){var n=pt();t=t===void 0?null:t;var a=n.memoizedState;if(t!==null&&Gu(t,a[1]))return a[0];if(a=e(),wa){Lr(!0);try{e()}finally{Lr(!1)}}return n.memoizedState=[a,t],a}function ic(e,t,n){return n===void 0||(nn&1073741824)!==0&&(Le&261930)===0?e.memoizedState=t:(e.memoizedState=n,e=Kh(),Se.lanes|=e,Pn|=e,n)}function Kp(e,t,n,a){return sr(n,t)?n:ul.current!==null?(e=ic(e,n,a),sr(e,t)||(wt=!0),e):(nn&42)===0||(nn&1073741824)!==0&&(Le&261930)===0?(wt=!0,e.memoizedState=n):(e=Kh(),Se.lanes|=e,Pn|=e,t)}function Qp(e,t,n,a,i){var u=R.p;R.p=u!==0&&8>u?u:8;var p=z.T,g={};z.T=g,cc(e,!1,t,n);try{var x=i(),N=z.S;if(N!==null&&N(g,x),x!==null&&typeof x=="object"&&typeof x.then=="function"){var L=ry(x,a);ko(e,t,L,hr(e))}else ko(e,t,a,hr(e))}catch(U){ko(e,t,{then:function(){},status:"rejected",reason:U},hr())}finally{R.p=u,p!==null&&g.types!==null&&(p.types=g.types),z.T=p}}function sy(){}function sc(e,t,n,a){if(e.tag!==5)throw Error(c(476));var i=Gp(e).queue;Qp(e,i,t,ve,n===null?sy:function(){return Xp(e),n(a)})}function Gp(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:ve,baseState:ve,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:an,lastRenderedState:ve},next:null};var n={};return t.next={memoizedState:n,baseState:n,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:an,lastRenderedState:n},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function Xp(e){var t=Gp(e);t.next===null&&(t=e.alternate.memoizedState),ko(e,t.next.queue,{},hr())}function uc(){return Pt(Po)}function Jp(){return pt().memoizedState}function Yp(){return pt().memoizedState}function uy(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var n=hr();e=Nn(n);var a=Rn(t,e,n);a!==null&&(er(a,t,n),mo(a,t,n)),t={cache:Lu()},e.payload=t;return}t=t.return}}function cy(e,t,n){var a=hr();n={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null},Mi(e)?eh(t,n):(n=Du(e,t,n,a),n!==null&&(er(n,e,a),th(n,t,a)))}function Zp(e,t,n){var a=hr();ko(e,t,n,a)}function ko(e,t,n,a){var i={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null};if(Mi(e))eh(t,i);else{var u=e.alternate;if(e.lanes===0&&(u===null||u.lanes===0)&&(u=t.lastRenderedReducer,u!==null))try{var p=t.lastRenderedState,g=u(p,n);if(i.hasEagerState=!0,i.eagerState=g,sr(g,p))return ki(e,t,i,0),Ye===null&&yi(),!1}catch{}finally{}if(n=Du(e,t,i,a),n!==null)return er(n,e,a),th(n,t,a),!0}return!1}function cc(e,t,n,a){if(a={lane:2,revertLane:Uc(),gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},Mi(e)){if(t)throw Error(c(479))}else t=Du(e,n,a,2),t!==null&&er(t,e,2)}function Mi(e){var t=e.alternate;return e===Se||t!==null&&t===Se}function eh(e,t){cl=ji=!0;var n=e.pending;n===null?t.next=t:(t.next=n.next,n.next=t),e.pending=t}function th(e,t,n){if((n&4194048)!==0){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,Xl(e,n)}}var wo={readContext:Pt,use:zi,useCallback:ct,useContext:ct,useEffect:ct,useImperativeHandle:ct,useLayoutEffect:ct,useInsertionEffect:ct,useMemo:ct,useReducer:ct,useRef:ct,useState:ct,useDebugValue:ct,useDeferredValue:ct,useTransition:ct,useSyncExternalStore:ct,useId:ct,useHostTransitionStatus:ct,useFormState:ct,useActionState:ct,useOptimistic:ct,useMemoCache:ct,useCacheRefresh:ct};wo.useEffectEvent=ct;var rh={readContext:Pt,use:zi,useCallback:function(e,t){return Vt().memoizedState=[e,t===void 0?null:t],e},useContext:Pt,useEffect:Ip,useImperativeHandle:function(e,t,n){n=n!=null?n.concat([e]):null,Li(4194308,4,qp.bind(null,t,e),n)},useLayoutEffect:function(e,t){return Li(4194308,4,e,t)},useInsertionEffect:function(e,t){Li(4,2,e,t)},useMemo:function(e,t){var n=Vt();t=t===void 0?null:t;var a=e();if(wa){Lr(!0);try{e()}finally{Lr(!1)}}return n.memoizedState=[a,t],a},useReducer:function(e,t,n){var a=Vt();if(n!==void 0){var i=n(t);if(wa){Lr(!0);try{n(t)}finally{Lr(!1)}}}else i=t;return a.memoizedState=a.baseState=i,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:i},a.queue=e,e=e.dispatch=cy.bind(null,Se,e),[a.memoizedState,e]},useRef:function(e){var t=Vt();return e={current:e},t.memoizedState=e},useState:function(e){e=nc(e);var t=e.queue,n=Zp.bind(null,Se,t);return t.dispatch=n,[e.memoizedState,n]},useDebugValue:oc,useDeferredValue:function(e,t){var n=Vt();return ic(n,e,t)},useTransition:function(){var e=nc(!1);return e=Qp.bind(null,Se,e.queue,!0,!1),Vt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,n){var a=Se,i=Vt();if(Me){if(n===void 0)throw Error(c(407));n=n()}else{if(n=t(),Ye===null)throw Error(c(349));(Le&127)!==0||Ep(a,t,n)}i.memoizedState=n;var u={value:n,getSnapshot:t};return i.queue=u,Ip(Sp.bind(null,a,u,e),[e]),a.flags|=2048,fl(9,{destroy:void 0},Cp.bind(null,a,u,n,t),null),n},useId:function(){var e=Vt(),t=Ye.identifierPrefix;if(Me){var n=qr,a=Ur;n=(a&~(1<<32-Rt(a)-1)).toString(32)+n,t="_"+t+"R_"+n,n=Oi++,0<n&&(t+="H"+n.toString(32)),t+="_"}else n=ny++,t="_"+t+"r_"+n.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:uc,useFormState:Op,useActionState:Op,useOptimistic:function(e){var t=Vt();t.memoizedState=t.baseState=e;var n={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=n,t=cc.bind(null,Se,!0,n),n.dispatch=t,[e,t]},useMemoCache:ec,useCacheRefresh:function(){return Vt().memoizedState=uy.bind(null,Se)},useEffectEvent:function(e){var t=Vt(),n={impl:e};return t.memoizedState=n,function(){if((Ve&2)!==0)throw Error(c(440));return n.impl.apply(void 0,arguments)}}},dc={readContext:Pt,use:zi,useCallback:Vp,useContext:Pt,useEffect:lc,useImperativeHandle:Hp,useInsertionEffect:$p,useLayoutEffect:Up,useMemo:Wp,useReducer:Pi,useRef:Lp,useState:function(){return Pi(an)},useDebugValue:oc,useDeferredValue:function(e,t){var n=pt();return Kp(n,Ge.memoizedState,e,t)},useTransition:function(){var e=Pi(an)[0],t=pt().memoizedState;return[typeof e=="boolean"?e:yo(e),t]},useSyncExternalStore:xp,useId:Jp,useHostTransitionStatus:uc,useFormState:Tp,useActionState:Tp,useOptimistic:function(e,t){var n=pt();return Ap(n,Ge,e,t)},useMemoCache:ec,useCacheRefresh:Yp};dc.useEffectEvent=Mp;var nh={readContext:Pt,use:zi,useCallback:Vp,useContext:Pt,useEffect:lc,useImperativeHandle:Hp,useInsertionEffect:$p,useLayoutEffect:Up,useMemo:Wp,useReducer:rc,useRef:Lp,useState:function(){return rc(an)},useDebugValue:oc,useDeferredValue:function(e,t){var n=pt();return Ge===null?ic(n,e,t):Kp(n,Ge.memoizedState,e,t)},useTransition:function(){var e=rc(an)[0],t=pt().memoizedState;return[typeof e=="boolean"?e:yo(e),t]},useSyncExternalStore:xp,useId:Jp,useHostTransitionStatus:uc,useFormState:Pp,useActionState:Pp,useOptimistic:function(e,t){var n=pt();return Ge!==null?Ap(n,Ge,e,t):(n.baseState=e,[e,n.queue.dispatch])},useMemoCache:ec,useCacheRefresh:Yp};nh.useEffectEvent=Mp;function fc(e,t,n,a){t=e.memoizedState,n=n(a,t),n=n==null?t:y({},t,n),e.memoizedState=n,e.lanes===0&&(e.updateQueue.baseState=n)}var pc={enqueueSetState:function(e,t,n){e=e._reactInternals;var a=hr(),i=Nn(a);i.payload=t,n!=null&&(i.callback=n),t=Rn(e,i,a),t!==null&&(er(t,e,a),mo(t,e,a))},enqueueReplaceState:function(e,t,n){e=e._reactInternals;var a=hr(),i=Nn(a);i.tag=1,i.payload=t,n!=null&&(i.callback=n),t=Rn(e,i,a),t!==null&&(er(t,e,a),mo(t,e,a))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var n=hr(),a=Nn(n);a.tag=2,t!=null&&(a.callback=t),t=Rn(e,a,n),t!==null&&(er(t,e,n),mo(t,e,n))}};function ah(e,t,n,a,i,u,p){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(a,u,p):t.prototype&&t.prototype.isPureReactComponent?!oo(n,a)||!oo(i,u):!0}function lh(e,t,n,a){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(n,a),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(n,a),t.state!==e&&pc.enqueueReplaceState(t,t.state,null)}function xa(e,t){var n=t;if("ref"in t){n={};for(var a in t)a!=="ref"&&(n[a]=t[a])}if(e=e.defaultProps){n===t&&(n=y({},n));for(var i in e)n[i]===void 0&&(n[i]=e[i])}return n}function oh(e){bi(e)}function ih(e){console.error(e)}function sh(e){bi(e)}function $i(e,t){try{var n=e.onUncaughtError;n(t.value,{componentStack:t.stack})}catch(a){setTimeout(function(){throw a})}}function uh(e,t,n){try{var a=e.onCaughtError;a(n.value,{componentStack:n.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(i){setTimeout(function(){throw i})}}function hc(e,t,n){return n=Nn(n),n.tag=3,n.payload={element:null},n.callback=function(){$i(e,t)},n}function ch(e){return e=Nn(e),e.tag=3,e}function dh(e,t,n,a){var i=n.type.getDerivedStateFromError;if(typeof i=="function"){var u=a.value;e.payload=function(){return i(u)},e.callback=function(){uh(t,n,a)}}var p=n.stateNode;p!==null&&typeof p.componentDidCatch=="function"&&(e.callback=function(){uh(t,n,a),typeof i!="function"&&(Ln===null?Ln=new Set([this]):Ln.add(this));var g=a.stack;this.componentDidCatch(a.value,{componentStack:g!==null?g:""})})}function dy(e,t,n,a,i){if(n.flags|=32768,a!==null&&typeof a=="object"&&typeof a.then=="function"){if(t=n.alternate,t!==null&&al(t,n,i,!0),n=cr.current,n!==null){switch(n.tag){case 31:case 13:return Rr===null?Zi():n.alternate===null&&dt===0&&(dt=3),n.flags&=-257,n.flags|=65536,n.lanes=i,a===Ai?n.flags|=16384:(t=n.updateQueue,t===null?n.updateQueue=new Set([a]):t.add(a),Ic(e,a,i)),!1;case 22:return n.flags|=65536,a===Ai?n.flags|=16384:(t=n.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([a])},n.updateQueue=t):(n=t.retryQueue,n===null?t.retryQueue=new Set([a]):n.add(a)),Ic(e,a,i)),!1}throw Error(c(435,n.tag))}return Ic(e,a,i),Zi(),!1}if(Me)return t=cr.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=i,a!==ju&&(e=Error(c(422),{cause:a}),uo(wr(e,n)))):(a!==ju&&(t=Error(c(423),{cause:a}),uo(wr(t,n))),e=e.current.alternate,e.flags|=65536,i&=-i,e.lanes|=i,a=wr(a,n),i=hc(e.stateNode,a,i),Hu(e,i),dt!==4&&(dt=2)),!1;var u=Error(c(520),{cause:a});if(u=wr(u,n),Bo===null?Bo=[u]:Bo.push(u),dt!==4&&(dt=2),t===null)return!0;a=wr(a,n),n=t;do{switch(n.tag){case 3:return n.flags|=65536,e=i&-i,n.lanes|=e,e=hc(n.stateNode,a,e),Hu(n,e),!1;case 1:if(t=n.type,u=n.stateNode,(n.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||u!==null&&typeof u.componentDidCatch=="function"&&(Ln===null||!Ln.has(u))))return n.flags|=65536,i&=-i,n.lanes|=i,i=ch(i),dh(i,e,n,a),Hu(n,i),!1}n=n.return}while(n!==null);return!1}var mc=Error(c(461)),wt=!1;function Lt(e,t,n,a){t.child=e===null?mp(t,null,n,a):ka(t,e.child,n,a)}function fh(e,t,n,a,i){n=n.render;var u=t.ref;if("ref"in a){var p={};for(var g in a)g!=="ref"&&(p[g]=a[g])}else p=a;return ga(t),a=Xu(e,t,n,p,u,i),g=Ju(),e!==null&&!wt?(Yu(e,t,i),ln(e,t,i)):(Me&&g&&Nu(t),t.flags|=1,Lt(e,t,a,i),t.child)}function ph(e,t,n,a,i){if(e===null){var u=n.type;return typeof u=="function"&&!Au(u)&&u.defaultProps===void 0&&n.compare===null?(t.tag=15,t.type=u,hh(e,t,u,a,i)):(e=xi(n.type,null,a,t,t.mode,i),e.ref=t.ref,e.return=t,t.child=e)}if(u=e.child,!Ec(e,i)){var p=u.memoizedProps;if(n=n.compare,n=n!==null?n:oo,n(p,a)&&e.ref===t.ref)return ln(e,t,i)}return t.flags|=1,e=Zr(u,a),e.ref=t.ref,e.return=t,t.child=e}function hh(e,t,n,a,i){if(e!==null){var u=e.memoizedProps;if(oo(u,a)&&e.ref===t.ref)if(wt=!1,t.pendingProps=a=u,Ec(e,i))(e.flags&131072)!==0&&(wt=!0);else return t.lanes=e.lanes,ln(e,t,i)}return gc(e,t,n,a,i)}function mh(e,t,n,a){var i=a.children,u=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),a.mode==="hidden"){if((t.flags&128)!==0){if(u=u!==null?u.baseLanes|n:n,e!==null){for(a=t.child=e.child,i=0;a!==null;)i=i|a.lanes|a.childLanes,a=a.sibling;a=i&~u}else a=0,t.child=null;return gh(e,t,u,n,a)}if((n&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&Fi(t,u!==null?u.cachePool:null),u!==null?bp(t,u):Wu(),yp(t);else return a=t.lanes=536870912,gh(e,t,u!==null?u.baseLanes|n:n,n,a)}else u!==null?(Fi(t,u.cachePool),bp(t,u),On(),t.memoizedState=null):(e!==null&&Fi(t,null),Wu(),On());return Lt(e,t,i,n),t.child}function xo(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function gh(e,t,n,a,i){var u=Mu();return u=u===null?null:{parent:yt._currentValue,pool:u},t.memoizedState={baseLanes:n,cachePool:u},e!==null&&Fi(t,null),Wu(),yp(t),e!==null&&al(e,t,a,!0),t.childLanes=i,null}function Ui(e,t){return t=Hi({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function vh(e,t,n){return ka(t,e.child,null,n),e=Ui(t,t.pendingProps),e.flags|=2,dr(t),t.memoizedState=null,e}function fy(e,t,n){var a=t.pendingProps,i=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(Me){if(a.mode==="hidden")return e=Ui(t,a),t.lanes=536870912,xo(null,e);if(Qu(t),(e=et)?(e=Nm(e,Cr),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Fn!==null?{id:Ur,overflow:qr}:null,retryLane:536870912,hydrationErrors:null},n=ep(e),n.return=t,t.child=n,zt=t,et=null)):e=null,e===null)throw An(t);return t.lanes=536870912,null}return Ui(t,a)}var u=e.memoizedState;if(u!==null){var p=u.dehydrated;if(Qu(t),i)if(t.flags&256)t.flags&=-257,t=vh(e,t,n);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(c(558));else if(wt||al(e,t,n,!1),i=(n&e.childLanes)!==0,wt||i){if(a=Ye,a!==null&&(p=li(a,n),p!==0&&p!==u.retryLane))throw u.retryLane=p,fa(e,p),er(a,e,p),mc;Zi(),t=vh(e,t,n)}else e=u.treeContext,et=Sr(p.nextSibling),zt=t,Me=!0,Dn=null,Cr=!1,e!==null&&np(t,e),t=Ui(t,a),t.flags|=4096;return t}return e=Zr(e.child,{mode:a.mode,children:a.children}),e.ref=t.ref,t.child=e,e.return=t,e}function qi(e,t){var n=t.ref;if(n===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof n!="function"&&typeof n!="object")throw Error(c(284));(e===null||e.ref!==n)&&(t.flags|=4194816)}}function gc(e,t,n,a,i){return ga(t),n=Xu(e,t,n,a,void 0,i),a=Ju(),e!==null&&!wt?(Yu(e,t,i),ln(e,t,i)):(Me&&a&&Nu(t),t.flags|=1,Lt(e,t,n,i),t.child)}function bh(e,t,n,a,i,u){return ga(t),t.updateQueue=null,n=wp(t,a,n,i),kp(e),a=Ju(),e!==null&&!wt?(Yu(e,t,u),ln(e,t,u)):(Me&&a&&Nu(t),t.flags|=1,Lt(e,t,n,u),t.child)}function yh(e,t,n,a,i){if(ga(t),t.stateNode===null){var u=el,p=n.contextType;typeof p=="object"&&p!==null&&(u=Pt(p)),u=new n(a,u),t.memoizedState=u.state!==null&&u.state!==void 0?u.state:null,u.updater=pc,t.stateNode=u,u._reactInternals=t,u=t.stateNode,u.props=a,u.state=t.memoizedState,u.refs={},Uu(t),p=n.contextType,u.context=typeof p=="object"&&p!==null?Pt(p):el,u.state=t.memoizedState,p=n.getDerivedStateFromProps,typeof p=="function"&&(fc(t,n,p,a),u.state=t.memoizedState),typeof n.getDerivedStateFromProps=="function"||typeof u.getSnapshotBeforeUpdate=="function"||typeof u.UNSAFE_componentWillMount!="function"&&typeof u.componentWillMount!="function"||(p=u.state,typeof u.componentWillMount=="function"&&u.componentWillMount(),typeof u.UNSAFE_componentWillMount=="function"&&u.UNSAFE_componentWillMount(),p!==u.state&&pc.enqueueReplaceState(u,u.state,null),vo(t,a,u,i),go(),u.state=t.memoizedState),typeof u.componentDidMount=="function"&&(t.flags|=4194308),a=!0}else if(e===null){u=t.stateNode;var g=t.memoizedProps,x=xa(n,g);u.props=x;var N=u.context,L=n.contextType;p=el,typeof L=="object"&&L!==null&&(p=Pt(L));var U=n.getDerivedStateFromProps;L=typeof U=="function"||typeof u.getSnapshotBeforeUpdate=="function",g=t.pendingProps!==g,L||typeof u.UNSAFE_componentWillReceiveProps!="function"&&typeof u.componentWillReceiveProps!="function"||(g||N!==p)&&lh(t,u,a,p),_n=!1;var j=t.memoizedState;u.state=j,vo(t,a,u,i),go(),N=t.memoizedState,g||j!==N||_n?(typeof U=="function"&&(fc(t,n,U,a),N=t.memoizedState),(x=_n||ah(t,n,x,a,j,N,p))?(L||typeof u.UNSAFE_componentWillMount!="function"&&typeof u.componentWillMount!="function"||(typeof u.componentWillMount=="function"&&u.componentWillMount(),typeof u.UNSAFE_componentWillMount=="function"&&u.UNSAFE_componentWillMount()),typeof u.componentDidMount=="function"&&(t.flags|=4194308)):(typeof u.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=a,t.memoizedState=N),u.props=a,u.state=N,u.context=p,a=x):(typeof u.componentDidMount=="function"&&(t.flags|=4194308),a=!1)}else{u=t.stateNode,qu(e,t),p=t.memoizedProps,L=xa(n,p),u.props=L,U=t.pendingProps,j=u.context,N=n.contextType,x=el,typeof N=="object"&&N!==null&&(x=Pt(N)),g=n.getDerivedStateFromProps,(N=typeof g=="function"||typeof u.getSnapshotBeforeUpdate=="function")||typeof u.UNSAFE_componentWillReceiveProps!="function"&&typeof u.componentWillReceiveProps!="function"||(p!==U||j!==x)&&lh(t,u,a,x),_n=!1,j=t.memoizedState,u.state=j,vo(t,a,u,i),go();var T=t.memoizedState;p!==U||j!==T||_n||e!==null&&e.dependencies!==null&&Ci(e.dependencies)?(typeof g=="function"&&(fc(t,n,g,a),T=t.memoizedState),(L=_n||ah(t,n,L,a,j,T,x)||e!==null&&e.dependencies!==null&&Ci(e.dependencies))?(N||typeof u.UNSAFE_componentWillUpdate!="function"&&typeof u.componentWillUpdate!="function"||(typeof u.componentWillUpdate=="function"&&u.componentWillUpdate(a,T,x),typeof u.UNSAFE_componentWillUpdate=="function"&&u.UNSAFE_componentWillUpdate(a,T,x)),typeof u.componentDidUpdate=="function"&&(t.flags|=4),typeof u.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof u.componentDidUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=4),typeof u.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=1024),t.memoizedProps=a,t.memoizedState=T),u.props=a,u.state=T,u.context=x,a=L):(typeof u.componentDidUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=4),typeof u.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=1024),a=!1)}return u=a,qi(e,t),a=(t.flags&128)!==0,u||a?(u=t.stateNode,n=a&&typeof n.getDerivedStateFromError!="function"?null:u.render(),t.flags|=1,e!==null&&a?(t.child=ka(t,e.child,null,i),t.child=ka(t,null,n,i)):Lt(e,t,n,i),t.memoizedState=u.state,e=t.child):e=ln(e,t,i),e}function kh(e,t,n,a){return ha(),t.flags|=256,Lt(e,t,n,a),t.child}var vc={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function bc(e){return{baseLanes:e,cachePool:up()}}function yc(e,t,n){return e=e!==null?e.childLanes&~n:0,t&&(e|=pr),e}function wh(e,t,n){var a=t.pendingProps,i=!1,u=(t.flags&128)!==0,p;if((p=u)||(p=e!==null&&e.memoizedState===null?!1:(ft.current&2)!==0),p&&(i=!0,t.flags&=-129),p=(t.flags&32)!==0,t.flags&=-33,e===null){if(Me){if(i?jn(t):On(),(e=et)?(e=Nm(e,Cr),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Fn!==null?{id:Ur,overflow:qr}:null,retryLane:536870912,hydrationErrors:null},n=ep(e),n.return=t,t.child=n,zt=t,et=null)):e=null,e===null)throw An(t);return Zc(e)?t.lanes=32:t.lanes=536870912,null}var g=a.children;return a=a.fallback,i?(On(),i=t.mode,g=Hi({mode:"hidden",children:g},i),a=pa(a,i,n,null),g.return=t,a.return=t,g.sibling=a,t.child=g,a=t.child,a.memoizedState=bc(n),a.childLanes=yc(e,p,n),t.memoizedState=vc,xo(null,a)):(jn(t),kc(t,g))}var x=e.memoizedState;if(x!==null&&(g=x.dehydrated,g!==null)){if(u)t.flags&256?(jn(t),t.flags&=-257,t=wc(e,t,n)):t.memoizedState!==null?(On(),t.child=e.child,t.flags|=128,t=null):(On(),g=a.fallback,i=t.mode,a=Hi({mode:"visible",children:a.children},i),g=pa(g,i,n,null),g.flags|=2,a.return=t,g.return=t,a.sibling=g,t.child=a,ka(t,e.child,null,n),a=t.child,a.memoizedState=bc(n),a.childLanes=yc(e,p,n),t.memoizedState=vc,t=xo(null,a));else if(jn(t),Zc(g)){if(p=g.nextSibling&&g.nextSibling.dataset,p)var N=p.dgst;p=N,a=Error(c(419)),a.stack="",a.digest=p,uo({value:a,source:null,stack:null}),t=wc(e,t,n)}else if(wt||al(e,t,n,!1),p=(n&e.childLanes)!==0,wt||p){if(p=Ye,p!==null&&(a=li(p,n),a!==0&&a!==x.retryLane))throw x.retryLane=a,fa(e,a),er(p,e,a),mc;Yc(g)||Zi(),t=wc(e,t,n)}else Yc(g)?(t.flags|=192,t.child=e.child,t=null):(e=x.treeContext,et=Sr(g.nextSibling),zt=t,Me=!0,Dn=null,Cr=!1,e!==null&&np(t,e),t=kc(t,a.children),t.flags|=4096);return t}return i?(On(),g=a.fallback,i=t.mode,x=e.child,N=x.sibling,a=Zr(x,{mode:"hidden",children:a.children}),a.subtreeFlags=x.subtreeFlags&65011712,N!==null?g=Zr(N,g):(g=pa(g,i,n,null),g.flags|=2),g.return=t,a.return=t,a.sibling=g,t.child=a,xo(null,a),a=t.child,g=e.child.memoizedState,g===null?g=bc(n):(i=g.cachePool,i!==null?(x=yt._currentValue,i=i.parent!==x?{parent:x,pool:x}:i):i=up(),g={baseLanes:g.baseLanes|n,cachePool:i}),a.memoizedState=g,a.childLanes=yc(e,p,n),t.memoizedState=vc,xo(e.child,a)):(jn(t),n=e.child,e=n.sibling,n=Zr(n,{mode:"visible",children:a.children}),n.return=t,n.sibling=null,e!==null&&(p=t.deletions,p===null?(t.deletions=[e],t.flags|=16):p.push(e)),t.child=n,t.memoizedState=null,n)}function kc(e,t){return t=Hi({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function Hi(e,t){return e=ur(22,e,null,t),e.lanes=0,e}function wc(e,t,n){return ka(t,e.child,null,n),e=kc(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function xh(e,t,n){e.lanes|=t;var a=e.alternate;a!==null&&(a.lanes|=t),zu(e.return,t,n)}function xc(e,t,n,a,i,u){var p=e.memoizedState;p===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:a,tail:n,tailMode:i,treeForkCount:u}:(p.isBackwards=t,p.rendering=null,p.renderingStartTime=0,p.last=a,p.tail=n,p.tailMode=i,p.treeForkCount=u)}function Eh(e,t,n){var a=t.pendingProps,i=a.revealOrder,u=a.tail;a=a.children;var p=ft.current,g=(p&2)!==0;if(g?(p=p&1|2,t.flags|=128):p&=1,H(ft,p),Lt(e,t,a,n),a=Me?so:0,!g&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&xh(e,n,t);else if(e.tag===19)xh(e,n,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(i){case"forwards":for(n=t.child,i=null;n!==null;)e=n.alternate,e!==null&&Ri(e)===null&&(i=n),n=n.sibling;n=i,n===null?(i=t.child,t.child=null):(i=n.sibling,n.sibling=null),xc(t,!1,i,n,u,a);break;case"backwards":case"unstable_legacy-backwards":for(n=null,i=t.child,t.child=null;i!==null;){if(e=i.alternate,e!==null&&Ri(e)===null){t.child=i;break}e=i.sibling,i.sibling=n,n=i,i=e}xc(t,!0,n,null,u,a);break;case"together":xc(t,!1,null,null,void 0,a);break;default:t.memoizedState=null}return t.child}function ln(e,t,n){if(e!==null&&(t.dependencies=e.dependencies),Pn|=t.lanes,(n&t.childLanes)===0)if(e!==null){if(al(e,t,n,!1),(n&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(c(153));if(t.child!==null){for(e=t.child,n=Zr(e,e.pendingProps),t.child=n,n.return=t;e.sibling!==null;)e=e.sibling,n=n.sibling=Zr(e,e.pendingProps),n.return=t;n.sibling=null}return t.child}function Ec(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&Ci(e)))}function py(e,t,n){switch(t.tag){case 3:We(t,t.stateNode.containerInfo),Bn(t,yt,e.memoizedState.cache),ha();break;case 27:case 5:Dt(t);break;case 4:We(t,t.stateNode.containerInfo);break;case 10:Bn(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,Qu(t),null;break;case 13:var a=t.memoizedState;if(a!==null)return a.dehydrated!==null?(jn(t),t.flags|=128,null):(n&t.child.childLanes)!==0?wh(e,t,n):(jn(t),e=ln(e,t,n),e!==null?e.sibling:null);jn(t);break;case 19:var i=(e.flags&128)!==0;if(a=(n&t.childLanes)!==0,a||(al(e,t,n,!1),a=(n&t.childLanes)!==0),i){if(a)return Eh(e,t,n);t.flags|=128}if(i=t.memoizedState,i!==null&&(i.rendering=null,i.tail=null,i.lastEffect=null),H(ft,ft.current),a)break;return null;case 22:return t.lanes=0,mh(e,t,n,t.pendingProps);case 24:Bn(t,yt,e.memoizedState.cache)}return ln(e,t,n)}function Ch(e,t,n){if(e!==null)if(e.memoizedProps!==t.pendingProps)wt=!0;else{if(!Ec(e,n)&&(t.flags&128)===0)return wt=!1,py(e,t,n);wt=(e.flags&131072)!==0}else wt=!1,Me&&(t.flags&1048576)!==0&&rp(t,so,t.index);switch(t.lanes=0,t.tag){case 16:e:{var a=t.pendingProps;if(e=ba(t.elementType),t.type=e,typeof e=="function")Au(e)?(a=xa(e,a),t.tag=1,t=yh(null,t,e,a,n)):(t.tag=0,t=gc(null,t,e,a,n));else{if(e!=null){var i=e.$$typeof;if(i===re){t.tag=11,t=fh(null,t,e,a,n);break e}else if(i===q){t.tag=14,t=ph(null,t,e,a,n);break e}}throw t=G(e)||e,Error(c(306,t,""))}}return t;case 0:return gc(e,t,t.type,t.pendingProps,n);case 1:return a=t.type,i=xa(a,t.pendingProps),yh(e,t,a,i,n);case 3:e:{if(We(t,t.stateNode.containerInfo),e===null)throw Error(c(387));a=t.pendingProps;var u=t.memoizedState;i=u.element,qu(e,t),vo(t,a,null,n);var p=t.memoizedState;if(a=p.cache,Bn(t,yt,a),a!==u.cache&&Pu(t,[yt],n,!0),go(),a=p.element,u.isDehydrated)if(u={element:a,isDehydrated:!1,cache:p.cache},t.updateQueue.baseState=u,t.memoizedState=u,t.flags&256){t=kh(e,t,a,n);break e}else if(a!==i){i=wr(Error(c(424)),t),uo(i),t=kh(e,t,a,n);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(et=Sr(e.firstChild),zt=t,Me=!0,Dn=null,Cr=!0,n=mp(t,null,a,n),t.child=n;n;)n.flags=n.flags&-3|4096,n=n.sibling}else{if(ha(),a===i){t=ln(e,t,n);break e}Lt(e,t,a,n)}t=t.child}return t;case 26:return qi(e,t),e===null?(n=Pm(t.type,null,t.pendingProps,null))?t.memoizedState=n:Me||(n=t.type,e=t.pendingProps,a=ss(Y.current).createElement(n),a[ot]=t,a[vt]=e,It(a,n,e),at(a),t.stateNode=a):t.memoizedState=Pm(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return Dt(t),e===null&&Me&&(a=t.stateNode=Om(t.type,t.pendingProps,Y.current),zt=t,Cr=!0,i=et,Un(t.type)?(ed=i,et=Sr(a.firstChild)):et=i),Lt(e,t,t.pendingProps.children,n),qi(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&Me&&((i=a=et)&&(a=$y(a,t.type,t.pendingProps,Cr),a!==null?(t.stateNode=a,zt=t,et=Sr(a.firstChild),Cr=!1,i=!0):i=!1),i||An(t)),Dt(t),i=t.type,u=t.pendingProps,p=e!==null?e.memoizedProps:null,a=u.children,Gc(i,u)?a=null:p!==null&&Gc(i,p)&&(t.flags|=32),t.memoizedState!==null&&(i=Xu(e,t,ay,null,null,n),Po._currentValue=i),qi(e,t),Lt(e,t,a,n),t.child;case 6:return e===null&&Me&&((e=n=et)&&(n=Uy(n,t.pendingProps,Cr),n!==null?(t.stateNode=n,zt=t,et=null,e=!0):e=!1),e||An(t)),null;case 13:return wh(e,t,n);case 4:return We(t,t.stateNode.containerInfo),a=t.pendingProps,e===null?t.child=ka(t,null,a,n):Lt(e,t,a,n),t.child;case 11:return fh(e,t,t.type,t.pendingProps,n);case 7:return Lt(e,t,t.pendingProps,n),t.child;case 8:return Lt(e,t,t.pendingProps.children,n),t.child;case 12:return Lt(e,t,t.pendingProps.children,n),t.child;case 10:return a=t.pendingProps,Bn(t,t.type,a.value),Lt(e,t,a.children,n),t.child;case 9:return i=t.type._context,a=t.pendingProps.children,ga(t),i=Pt(i),a=a(i),t.flags|=1,Lt(e,t,a,n),t.child;case 14:return ph(e,t,t.type,t.pendingProps,n);case 15:return hh(e,t,t.type,t.pendingProps,n);case 19:return Eh(e,t,n);case 31:return fy(e,t,n);case 22:return mh(e,t,n,t.pendingProps);case 24:return ga(t),a=Pt(yt),e===null?(i=Mu(),i===null&&(i=Ye,u=Lu(),i.pooledCache=u,u.refCount++,u!==null&&(i.pooledCacheLanes|=n),i=u),t.memoizedState={parent:a,cache:i},Uu(t),Bn(t,yt,i)):((e.lanes&n)!==0&&(qu(e,t),vo(t,null,null,n),go()),i=e.memoizedState,u=t.memoizedState,i.parent!==a?(i={parent:a,cache:a},t.memoizedState=i,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=i),Bn(t,yt,a)):(a=u.cache,Bn(t,yt,a),a!==i.cache&&Pu(t,[yt],n,!0))),Lt(e,t,t.pendingProps.children,n),t.child;case 29:throw t.pendingProps}throw Error(c(156,t.tag))}function on(e){e.flags|=4}function Cc(e,t,n,a,i){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(i&335544128)===i)if(e.stateNode.complete)e.flags|=8192;else if(Jh())e.flags|=8192;else throw ya=Ai,$u}else e.flags&=-16777217}function Sh(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!Um(t))if(Jh())e.flags|=8192;else throw ya=Ai,$u}function Vi(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?Ua():536870912,e.lanes|=t,gl|=t)}function Eo(e,t){if(!Me)switch(e.tailMode){case"hidden":t=e.tail;for(var n=null;t!==null;)t.alternate!==null&&(n=t),t=t.sibling;n===null?e.tail=null:n.sibling=null;break;case"collapsed":n=e.tail;for(var a=null;n!==null;)n.alternate!==null&&(a=n),n=n.sibling;a===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:a.sibling=null}}function tt(e){var t=e.alternate!==null&&e.alternate.child===e.child,n=0,a=0;if(t)for(var i=e.child;i!==null;)n|=i.lanes|i.childLanes,a|=i.subtreeFlags&65011712,a|=i.flags&65011712,i.return=e,i=i.sibling;else for(i=e.child;i!==null;)n|=i.lanes|i.childLanes,a|=i.subtreeFlags,a|=i.flags,i.return=e,i=i.sibling;return e.subtreeFlags|=a,e.childLanes=n,t}function hy(e,t,n){var a=t.pendingProps;switch(Ru(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return tt(t),null;case 1:return tt(t),null;case 3:return n=t.stateNode,a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),rn(yt),Ce(),n.pendingContext&&(n.context=n.pendingContext,n.pendingContext=null),(e===null||e.child===null)&&(nl(t)?on(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,Ou())),tt(t),null;case 26:var i=t.type,u=t.memoizedState;return e===null?(on(t),u!==null?(tt(t),Sh(t,u)):(tt(t),Cc(t,i,null,a,n))):u?u!==e.memoizedState?(on(t),tt(t),Sh(t,u)):(tt(t),t.flags&=-16777217):(e=e.memoizedProps,e!==a&&on(t),tt(t),Cc(t,i,e,a,n)),null;case 27:if(Oe(t),n=Y.current,i=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&on(t);else{if(!a){if(t.stateNode===null)throw Error(c(166));return tt(t),null}e=te.current,nl(t)?ap(t):(e=Om(i,a,n),t.stateNode=e,on(t))}return tt(t),null;case 5:if(Oe(t),i=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&on(t);else{if(!a){if(t.stateNode===null)throw Error(c(166));return tt(t),null}if(u=te.current,nl(t))ap(t);else{var p=ss(Y.current);switch(u){case 1:u=p.createElementNS("http://www.w3.org/2000/svg",i);break;case 2:u=p.createElementNS("http://www.w3.org/1998/Math/MathML",i);break;default:switch(i){case"svg":u=p.createElementNS("http://www.w3.org/2000/svg",i);break;case"math":u=p.createElementNS("http://www.w3.org/1998/Math/MathML",i);break;case"script":u=p.createElement("div"),u.innerHTML="<script><\/script>",u=u.removeChild(u.firstChild);break;case"select":u=typeof a.is=="string"?p.createElement("select",{is:a.is}):p.createElement("select"),a.multiple?u.multiple=!0:a.size&&(u.size=a.size);break;default:u=typeof a.is=="string"?p.createElement(i,{is:a.is}):p.createElement(i)}}u[ot]=t,u[vt]=a;e:for(p=t.child;p!==null;){if(p.tag===5||p.tag===6)u.appendChild(p.stateNode);else if(p.tag!==4&&p.tag!==27&&p.child!==null){p.child.return=p,p=p.child;continue}if(p===t)break e;for(;p.sibling===null;){if(p.return===null||p.return===t)break e;p=p.return}p.sibling.return=p.return,p=p.sibling}t.stateNode=u;e:switch(It(u,i,a),i){case"button":case"input":case"select":case"textarea":a=!!a.autoFocus;break e;case"img":a=!0;break e;default:a=!1}a&&on(t)}}return tt(t),Cc(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,n),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==a&&on(t);else{if(typeof a!="string"&&t.stateNode===null)throw Error(c(166));if(e=Y.current,nl(t)){if(e=t.stateNode,n=t.memoizedProps,a=null,i=zt,i!==null)switch(i.tag){case 27:case 5:a=i.memoizedProps}e[ot]=t,e=!!(e.nodeValue===n||a!==null&&a.suppressHydrationWarning===!0||Em(e.nodeValue,n)),e||An(t,!0)}else e=ss(e).createTextNode(a),e[ot]=t,t.stateNode=e}return tt(t),null;case 31:if(n=t.memoizedState,e===null||e.memoizedState!==null){if(a=nl(t),n!==null){if(e===null){if(!a)throw Error(c(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(c(557));e[ot]=t}else ha(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;tt(t),e=!1}else n=Ou(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=n),e=!0;if(!e)return t.flags&256?(dr(t),t):(dr(t),null);if((t.flags&128)!==0)throw Error(c(558))}return tt(t),null;case 13:if(a=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(i=nl(t),a!==null&&a.dehydrated!==null){if(e===null){if(!i)throw Error(c(318));if(i=t.memoizedState,i=i!==null?i.dehydrated:null,!i)throw Error(c(317));i[ot]=t}else ha(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;tt(t),i=!1}else i=Ou(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=i),i=!0;if(!i)return t.flags&256?(dr(t),t):(dr(t),null)}return dr(t),(t.flags&128)!==0?(t.lanes=n,t):(n=a!==null,e=e!==null&&e.memoizedState!==null,n&&(a=t.child,i=null,a.alternate!==null&&a.alternate.memoizedState!==null&&a.alternate.memoizedState.cachePool!==null&&(i=a.alternate.memoizedState.cachePool.pool),u=null,a.memoizedState!==null&&a.memoizedState.cachePool!==null&&(u=a.memoizedState.cachePool.pool),u!==i&&(a.flags|=2048)),n!==e&&n&&(t.child.flags|=8192),Vi(t,t.updateQueue),tt(t),null);case 4:return Ce(),e===null&&Hc(t.stateNode.containerInfo),tt(t),null;case 10:return rn(t.type),tt(t),null;case 19:if(O(ft),a=t.memoizedState,a===null)return tt(t),null;if(i=(t.flags&128)!==0,u=a.rendering,u===null)if(i)Eo(a,!1);else{if(dt!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(u=Ri(e),u!==null){for(t.flags|=128,Eo(a,!1),e=u.updateQueue,t.updateQueue=e,Vi(t,e),t.subtreeFlags=0,e=n,n=t.child;n!==null;)Zf(n,e),n=n.sibling;return H(ft,ft.current&1|2),Me&&en(t,a.treeForkCount),t.child}e=e.sibling}a.tail!==null&&Bt()>Xi&&(t.flags|=128,i=!0,Eo(a,!1),t.lanes=4194304)}else{if(!i)if(e=Ri(u),e!==null){if(t.flags|=128,i=!0,e=e.updateQueue,t.updateQueue=e,Vi(t,e),Eo(a,!0),a.tail===null&&a.tailMode==="hidden"&&!u.alternate&&!Me)return tt(t),null}else 2*Bt()-a.renderingStartTime>Xi&&n!==536870912&&(t.flags|=128,i=!0,Eo(a,!1),t.lanes=4194304);a.isBackwards?(u.sibling=t.child,t.child=u):(e=a.last,e!==null?e.sibling=u:t.child=u,a.last=u)}return a.tail!==null?(e=a.tail,a.rendering=e,a.tail=e.sibling,a.renderingStartTime=Bt(),e.sibling=null,n=ft.current,H(ft,i?n&1|2:n&1),Me&&en(t,a.treeForkCount),e):(tt(t),null);case 22:case 23:return dr(t),Ku(),a=t.memoizedState!==null,e!==null?e.memoizedState!==null!==a&&(t.flags|=8192):a&&(t.flags|=8192),a?(n&536870912)!==0&&(t.flags&128)===0&&(tt(t),t.subtreeFlags&6&&(t.flags|=8192)):tt(t),n=t.updateQueue,n!==null&&Vi(t,n.retryQueue),n=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),a=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(a=t.memoizedState.cachePool.pool),a!==n&&(t.flags|=2048),e!==null&&O(va),null;case 24:return n=null,e!==null&&(n=e.memoizedState.cache),t.memoizedState.cache!==n&&(t.flags|=2048),rn(yt),tt(t),null;case 25:return null;case 30:return null}throw Error(c(156,t.tag))}function my(e,t){switch(Ru(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return rn(yt),Ce(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return Oe(t),null;case 31:if(t.memoizedState!==null){if(dr(t),t.alternate===null)throw Error(c(340));ha()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(dr(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(c(340));ha()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return O(ft),null;case 4:return Ce(),null;case 10:return rn(t.type),null;case 22:case 23:return dr(t),Ku(),e!==null&&O(va),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return rn(yt),null;case 25:return null;default:return null}}function Fh(e,t){switch(Ru(t),t.tag){case 3:rn(yt),Ce();break;case 26:case 27:case 5:Oe(t);break;case 4:Ce();break;case 31:t.memoizedState!==null&&dr(t);break;case 13:dr(t);break;case 19:O(ft);break;case 10:rn(t.type);break;case 22:case 23:dr(t),Ku(),e!==null&&O(va);break;case 24:rn(yt)}}function Co(e,t){try{var n=t.updateQueue,a=n!==null?n.lastEffect:null;if(a!==null){var i=a.next;n=i;do{if((n.tag&e)===e){a=void 0;var u=n.create,p=n.inst;a=u(),p.destroy=a}n=n.next}while(n!==i)}}catch(g){Qe(t,t.return,g)}}function Tn(e,t,n){try{var a=t.updateQueue,i=a!==null?a.lastEffect:null;if(i!==null){var u=i.next;a=u;do{if((a.tag&e)===e){var p=a.inst,g=p.destroy;if(g!==void 0){p.destroy=void 0,i=t;var x=n,N=g;try{N()}catch(L){Qe(i,x,L)}}}a=a.next}while(a!==u)}}catch(L){Qe(t,t.return,L)}}function Dh(e){var t=e.updateQueue;if(t!==null){var n=e.stateNode;try{vp(t,n)}catch(a){Qe(e,e.return,a)}}}function Ah(e,t,n){n.props=xa(e.type,e.memoizedProps),n.state=e.memoizedState;try{n.componentWillUnmount()}catch(a){Qe(e,t,a)}}function So(e,t){try{var n=e.ref;if(n!==null){switch(e.tag){case 26:case 27:case 5:var a=e.stateNode;break;case 30:a=e.stateNode;break;default:a=e.stateNode}typeof n=="function"?e.refCleanup=n(a):n.current=a}}catch(i){Qe(e,t,i)}}function Hr(e,t){var n=e.ref,a=e.refCleanup;if(n!==null)if(typeof a=="function")try{a()}catch(i){Qe(e,t,i)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof n=="function")try{n(null)}catch(i){Qe(e,t,i)}else n.current=null}function Bh(e){var t=e.type,n=e.memoizedProps,a=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":n.autoFocus&&a.focus();break e;case"img":n.src?a.src=n.src:n.srcSet&&(a.srcset=n.srcSet)}}catch(i){Qe(e,e.return,i)}}function Sc(e,t,n){try{var a=e.stateNode;Ty(a,e.type,n,t),a[vt]=t}catch(i){Qe(e,e.return,i)}}function _h(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&Un(e.type)||e.tag===4}function Fc(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||_h(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&Un(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function Dc(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?(n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n).insertBefore(e,t):(t=n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n,t.appendChild(e),n=n._reactRootContainer,n!=null||t.onclick!==null||(t.onclick=Jr));else if(a!==4&&(a===27&&Un(e.type)&&(n=e.stateNode,t=null),e=e.child,e!==null))for(Dc(e,t,n),e=e.sibling;e!==null;)Dc(e,t,n),e=e.sibling}function Wi(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?n.insertBefore(e,t):n.appendChild(e);else if(a!==4&&(a===27&&Un(e.type)&&(n=e.stateNode),e=e.child,e!==null))for(Wi(e,t,n),e=e.sibling;e!==null;)Wi(e,t,n),e=e.sibling}function Nh(e){var t=e.stateNode,n=e.memoizedProps;try{for(var a=e.type,i=t.attributes;i.length;)t.removeAttributeNode(i[0]);It(t,a,n),t[ot]=e,t[vt]=n}catch(u){Qe(e,e.return,u)}}var sn=!1,xt=!1,Ac=!1,Rh=typeof WeakSet=="function"?WeakSet:Set,Ot=null;function gy(e,t){if(e=e.containerInfo,Kc=ms,e=Hf(e),wu(e)){if("selectionStart"in e)var n={start:e.selectionStart,end:e.selectionEnd};else e:{n=(n=e.ownerDocument)&&n.defaultView||window;var a=n.getSelection&&n.getSelection();if(a&&a.rangeCount!==0){n=a.anchorNode;var i=a.anchorOffset,u=a.focusNode;a=a.focusOffset;try{n.nodeType,u.nodeType}catch{n=null;break e}var p=0,g=-1,x=-1,N=0,L=0,U=e,j=null;t:for(;;){for(var T;U!==n||i!==0&&U.nodeType!==3||(g=p+i),U!==u||a!==0&&U.nodeType!==3||(x=p+a),U.nodeType===3&&(p+=U.nodeValue.length),(T=U.firstChild)!==null;)j=U,U=T;for(;;){if(U===e)break t;if(j===n&&++N===i&&(g=p),j===u&&++L===a&&(x=p),(T=U.nextSibling)!==null)break;U=j,j=U.parentNode}U=T}n=g===-1||x===-1?null:{start:g,end:x}}else n=null}n=n||{start:0,end:0}}else n=null;for(Qc={focusedElem:e,selectionRange:n},ms=!1,Ot=t;Ot!==null;)if(t=Ot,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,Ot=e;else for(;Ot!==null;){switch(t=Ot,u=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(n=0;n<e.length;n++)i=e[n],i.ref.impl=i.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&u!==null){e=void 0,n=t,i=u.memoizedProps,u=u.memoizedState,a=n.stateNode;try{var ae=xa(n.type,i);e=a.getSnapshotBeforeUpdate(ae,u),a.__reactInternalSnapshotBeforeUpdate=e}catch(ye){Qe(n,n.return,ye)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,n=e.nodeType,n===9)Jc(e);else if(n===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":Jc(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(c(163))}if(e=t.sibling,e!==null){e.return=t.return,Ot=e;break}Ot=t.return}}function jh(e,t,n){var a=n.flags;switch(n.tag){case 0:case 11:case 15:cn(e,n),a&4&&Co(5,n);break;case 1:if(cn(e,n),a&4)if(e=n.stateNode,t===null)try{e.componentDidMount()}catch(p){Qe(n,n.return,p)}else{var i=xa(n.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(i,t,e.__reactInternalSnapshotBeforeUpdate)}catch(p){Qe(n,n.return,p)}}a&64&&Dh(n),a&512&&So(n,n.return);break;case 3:if(cn(e,n),a&64&&(e=n.updateQueue,e!==null)){if(t=null,n.child!==null)switch(n.child.tag){case 27:case 5:t=n.child.stateNode;break;case 1:t=n.child.stateNode}try{vp(e,t)}catch(p){Qe(n,n.return,p)}}break;case 27:t===null&&a&4&&Nh(n);case 26:case 5:cn(e,n),t===null&&a&4&&Bh(n),a&512&&So(n,n.return);break;case 12:cn(e,n);break;case 31:cn(e,n),a&4&&zh(e,n);break;case 13:cn(e,n),a&4&&Ph(e,n),a&64&&(e=n.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(n=Sy.bind(null,n),qy(e,n))));break;case 22:if(a=n.memoizedState!==null||sn,!a){t=t!==null&&t.memoizedState!==null||xt,i=sn;var u=xt;sn=a,(xt=t)&&!u?dn(e,n,(n.subtreeFlags&8772)!==0):cn(e,n),sn=i,xt=u}break;case 30:break;default:cn(e,n)}}function Oh(e){var t=e.alternate;t!==null&&(e.alternate=null,Oh(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&Ae(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var lt=null,Xt=!1;function un(e,t,n){for(n=n.child;n!==null;)Th(e,t,n),n=n.sibling}function Th(e,t,n){if(Nt&&typeof Nt.onCommitFiberUnmount=="function")try{Nt.onCommitFiberUnmount(Pe,n)}catch{}switch(n.tag){case 26:xt||Hr(n,t),un(e,t,n),n.memoizedState?n.memoizedState.count--:n.stateNode&&(n=n.stateNode,n.parentNode.removeChild(n));break;case 27:xt||Hr(n,t);var a=lt,i=Xt;Un(n.type)&&(lt=n.stateNode,Xt=!1),un(e,t,n),Oo(n.stateNode),lt=a,Xt=i;break;case 5:xt||Hr(n,t);case 6:if(a=lt,i=Xt,lt=null,un(e,t,n),lt=a,Xt=i,lt!==null)if(Xt)try{(lt.nodeType===9?lt.body:lt.nodeName==="HTML"?lt.ownerDocument.body:lt).removeChild(n.stateNode)}catch(u){Qe(n,t,u)}else try{lt.removeChild(n.stateNode)}catch(u){Qe(n,t,u)}break;case 18:lt!==null&&(Xt?(e=lt,Bm(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,n.stateNode),Cl(e)):Bm(lt,n.stateNode));break;case 4:a=lt,i=Xt,lt=n.stateNode.containerInfo,Xt=!0,un(e,t,n),lt=a,Xt=i;break;case 0:case 11:case 14:case 15:Tn(2,n,t),xt||Tn(4,n,t),un(e,t,n);break;case 1:xt||(Hr(n,t),a=n.stateNode,typeof a.componentWillUnmount=="function"&&Ah(n,t,a)),un(e,t,n);break;case 21:un(e,t,n);break;case 22:xt=(a=xt)||n.memoizedState!==null,un(e,t,n),xt=a;break;default:un(e,t,n)}}function zh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{Cl(e)}catch(n){Qe(t,t.return,n)}}}function Ph(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{Cl(e)}catch(n){Qe(t,t.return,n)}}function vy(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Rh),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Rh),t;default:throw Error(c(435,e.tag))}}function Ki(e,t){var n=vy(e);t.forEach(function(a){if(!n.has(a)){n.add(a);var i=Fy.bind(null,e,a);a.then(i,i)}})}function Jt(e,t){var n=t.deletions;if(n!==null)for(var a=0;a<n.length;a++){var i=n[a],u=e,p=t,g=p;e:for(;g!==null;){switch(g.tag){case 27:if(Un(g.type)){lt=g.stateNode,Xt=!1;break e}break;case 5:lt=g.stateNode,Xt=!1;break e;case 3:case 4:lt=g.stateNode.containerInfo,Xt=!0;break e}g=g.return}if(lt===null)throw Error(c(160));Th(u,p,i),lt=null,Xt=!1,u=i.alternate,u!==null&&(u.return=null),i.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)Lh(t,e),t=t.sibling}var jr=null;function Lh(e,t){var n=e.alternate,a=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:Jt(t,e),Yt(e),a&4&&(Tn(3,e,e.return),Co(3,e),Tn(5,e,e.return));break;case 1:Jt(t,e),Yt(e),a&512&&(xt||n===null||Hr(n,n.return)),a&64&&sn&&(e=e.updateQueue,e!==null&&(a=e.callbacks,a!==null&&(n=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=n===null?a:n.concat(a))));break;case 26:var i=jr;if(Jt(t,e),Yt(e),a&512&&(xt||n===null||Hr(n,n.return)),a&4){var u=n!==null?n.memoizedState:null;if(a=e.memoizedState,n===null)if(a===null)if(e.stateNode===null){e:{a=e.type,n=e.memoizedProps,i=i.ownerDocument||i;t:switch(a){case"title":u=i.getElementsByTagName("title")[0],(!u||u[he]||u[ot]||u.namespaceURI==="http://www.w3.org/2000/svg"||u.hasAttribute("itemprop"))&&(u=i.createElement(a),i.head.insertBefore(u,i.querySelector("head > title"))),It(u,a,n),u[ot]=e,at(u),a=u;break e;case"link":var p=Mm("link","href",i).get(a+(n.href||""));if(p){for(var g=0;g<p.length;g++)if(u=p[g],u.getAttribute("href")===(n.href==null||n.href===""?null:n.href)&&u.getAttribute("rel")===(n.rel==null?null:n.rel)&&u.getAttribute("title")===(n.title==null?null:n.title)&&u.getAttribute("crossorigin")===(n.crossOrigin==null?null:n.crossOrigin)){p.splice(g,1);break t}}u=i.createElement(a),It(u,a,n),i.head.appendChild(u);break;case"meta":if(p=Mm("meta","content",i).get(a+(n.content||""))){for(g=0;g<p.length;g++)if(u=p[g],u.getAttribute("content")===(n.content==null?null:""+n.content)&&u.getAttribute("name")===(n.name==null?null:n.name)&&u.getAttribute("property")===(n.property==null?null:n.property)&&u.getAttribute("http-equiv")===(n.httpEquiv==null?null:n.httpEquiv)&&u.getAttribute("charset")===(n.charSet==null?null:n.charSet)){p.splice(g,1);break t}}u=i.createElement(a),It(u,a,n),i.head.appendChild(u);break;default:throw Error(c(468,a))}u[ot]=e,at(u),a=u}e.stateNode=a}else $m(i,e.type,e.stateNode);else e.stateNode=Im(i,a,e.memoizedProps);else u!==a?(u===null?n.stateNode!==null&&(n=n.stateNode,n.parentNode.removeChild(n)):u.count--,a===null?$m(i,e.type,e.stateNode):Im(i,a,e.memoizedProps)):a===null&&e.stateNode!==null&&Sc(e,e.memoizedProps,n.memoizedProps)}break;case 27:Jt(t,e),Yt(e),a&512&&(xt||n===null||Hr(n,n.return)),n!==null&&a&4&&Sc(e,e.memoizedProps,n.memoizedProps);break;case 5:if(Jt(t,e),Yt(e),a&512&&(xt||n===null||Hr(n,n.return)),e.flags&32){i=e.stateNode;try{Wa(i,"")}catch(ae){Qe(e,e.return,ae)}}a&4&&e.stateNode!=null&&(i=e.memoizedProps,Sc(e,i,n!==null?n.memoizedProps:i)),a&1024&&(Ac=!0);break;case 6:if(Jt(t,e),Yt(e),a&4){if(e.stateNode===null)throw Error(c(162));a=e.memoizedProps,n=e.stateNode;try{n.nodeValue=a}catch(ae){Qe(e,e.return,ae)}}break;case 3:if(ds=null,i=jr,jr=us(t.containerInfo),Jt(t,e),jr=i,Yt(e),a&4&&n!==null&&n.memoizedState.isDehydrated)try{Cl(t.containerInfo)}catch(ae){Qe(e,e.return,ae)}Ac&&(Ac=!1,Ih(e));break;case 4:a=jr,jr=us(e.stateNode.containerInfo),Jt(t,e),Yt(e),jr=a;break;case 12:Jt(t,e),Yt(e);break;case 31:Jt(t,e),Yt(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Ki(e,a)));break;case 13:Jt(t,e),Yt(e),e.child.flags&8192&&e.memoizedState!==null!=(n!==null&&n.memoizedState!==null)&&(Gi=Bt()),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Ki(e,a)));break;case 22:i=e.memoizedState!==null;var x=n!==null&&n.memoizedState!==null,N=sn,L=xt;if(sn=N||i,xt=L||x,Jt(t,e),xt=L,sn=N,Yt(e),a&8192)e:for(t=e.stateNode,t._visibility=i?t._visibility&-2:t._visibility|1,i&&(n===null||x||sn||xt||Ea(e)),n=null,t=e;;){if(t.tag===5||t.tag===26){if(n===null){x=n=t;try{if(u=x.stateNode,i)p=u.style,typeof p.setProperty=="function"?p.setProperty("display","none","important"):p.display="none";else{g=x.stateNode;var U=x.memoizedProps.style,j=U!=null&&U.hasOwnProperty("display")?U.display:null;g.style.display=j==null||typeof j=="boolean"?"":(""+j).trim()}}catch(ae){Qe(x,x.return,ae)}}}else if(t.tag===6){if(n===null){x=t;try{x.stateNode.nodeValue=i?"":x.memoizedProps}catch(ae){Qe(x,x.return,ae)}}}else if(t.tag===18){if(n===null){x=t;try{var T=x.stateNode;i?_m(T,!0):_m(x.stateNode,!1)}catch(ae){Qe(x,x.return,ae)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;n===t&&(n=null),t=t.return}n===t&&(n=null),t.sibling.return=t.return,t=t.sibling}a&4&&(a=e.updateQueue,a!==null&&(n=a.retryQueue,n!==null&&(a.retryQueue=null,Ki(e,n))));break;case 19:Jt(t,e),Yt(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Ki(e,a)));break;case 30:break;case 21:break;default:Jt(t,e),Yt(e)}}function Yt(e){var t=e.flags;if(t&2){try{for(var n,a=e.return;a!==null;){if(_h(a)){n=a;break}a=a.return}if(n==null)throw Error(c(160));switch(n.tag){case 27:var i=n.stateNode,u=Fc(e);Wi(e,u,i);break;case 5:var p=n.stateNode;n.flags&32&&(Wa(p,""),n.flags&=-33);var g=Fc(e);Wi(e,g,p);break;case 3:case 4:var x=n.stateNode.containerInfo,N=Fc(e);Dc(e,N,x);break;default:throw Error(c(161))}}catch(L){Qe(e,e.return,L)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Ih(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Ih(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function cn(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)jh(e,t.alternate,t),t=t.sibling}function Ea(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:Tn(4,t,t.return),Ea(t);break;case 1:Hr(t,t.return);var n=t.stateNode;typeof n.componentWillUnmount=="function"&&Ah(t,t.return,n),Ea(t);break;case 27:Oo(t.stateNode);case 26:case 5:Hr(t,t.return),Ea(t);break;case 22:t.memoizedState===null&&Ea(t);break;case 30:Ea(t);break;default:Ea(t)}e=e.sibling}}function dn(e,t,n){for(n=n&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var a=t.alternate,i=e,u=t,p=u.flags;switch(u.tag){case 0:case 11:case 15:dn(i,u,n),Co(4,u);break;case 1:if(dn(i,u,n),a=u,i=a.stateNode,typeof i.componentDidMount=="function")try{i.componentDidMount()}catch(N){Qe(a,a.return,N)}if(a=u,i=a.updateQueue,i!==null){var g=a.stateNode;try{var x=i.shared.hiddenCallbacks;if(x!==null)for(i.shared.hiddenCallbacks=null,i=0;i<x.length;i++)gp(x[i],g)}catch(N){Qe(a,a.return,N)}}n&&p&64&&Dh(u),So(u,u.return);break;case 27:Nh(u);case 26:case 5:dn(i,u,n),n&&a===null&&p&4&&Bh(u),So(u,u.return);break;case 12:dn(i,u,n);break;case 31:dn(i,u,n),n&&p&4&&zh(i,u);break;case 13:dn(i,u,n),n&&p&4&&Ph(i,u);break;case 22:u.memoizedState===null&&dn(i,u,n),So(u,u.return);break;case 30:break;default:dn(i,u,n)}t=t.sibling}}function Bc(e,t){var n=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==n&&(e!=null&&e.refCount++,n!=null&&co(n))}function _c(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&co(e))}function Or(e,t,n,a){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Mh(e,t,n,a),t=t.sibling}function Mh(e,t,n,a){var i=t.flags;switch(t.tag){case 0:case 11:case 15:Or(e,t,n,a),i&2048&&Co(9,t);break;case 1:Or(e,t,n,a);break;case 3:Or(e,t,n,a),i&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&co(e)));break;case 12:if(i&2048){Or(e,t,n,a),e=t.stateNode;try{var u=t.memoizedProps,p=u.id,g=u.onPostCommit;typeof g=="function"&&g(p,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(x){Qe(t,t.return,x)}}else Or(e,t,n,a);break;case 31:Or(e,t,n,a);break;case 13:Or(e,t,n,a);break;case 23:break;case 22:u=t.stateNode,p=t.alternate,t.memoizedState!==null?u._visibility&2?Or(e,t,n,a):Fo(e,t):u._visibility&2?Or(e,t,n,a):(u._visibility|=2,pl(e,t,n,a,(t.subtreeFlags&10256)!==0||!1)),i&2048&&Bc(p,t);break;case 24:Or(e,t,n,a),i&2048&&_c(t.alternate,t);break;default:Or(e,t,n,a)}}function pl(e,t,n,a,i){for(i=i&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var u=e,p=t,g=n,x=a,N=p.flags;switch(p.tag){case 0:case 11:case 15:pl(u,p,g,x,i),Co(8,p);break;case 23:break;case 22:var L=p.stateNode;p.memoizedState!==null?L._visibility&2?pl(u,p,g,x,i):Fo(u,p):(L._visibility|=2,pl(u,p,g,x,i)),i&&N&2048&&Bc(p.alternate,p);break;case 24:pl(u,p,g,x,i),i&&N&2048&&_c(p.alternate,p);break;default:pl(u,p,g,x,i)}t=t.sibling}}function Fo(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var n=e,a=t,i=a.flags;switch(a.tag){case 22:Fo(n,a),i&2048&&Bc(a.alternate,a);break;case 24:Fo(n,a),i&2048&&_c(a.alternate,a);break;default:Fo(n,a)}t=t.sibling}}var Do=8192;function hl(e,t,n){if(e.subtreeFlags&Do)for(e=e.child;e!==null;)$h(e,t,n),e=e.sibling}function $h(e,t,n){switch(e.tag){case 26:hl(e,t,n),e.flags&Do&&e.memoizedState!==null&&tk(n,jr,e.memoizedState,e.memoizedProps);break;case 5:hl(e,t,n);break;case 3:case 4:var a=jr;jr=us(e.stateNode.containerInfo),hl(e,t,n),jr=a;break;case 22:e.memoizedState===null&&(a=e.alternate,a!==null&&a.memoizedState!==null?(a=Do,Do=16777216,hl(e,t,n),Do=a):hl(e,t,n));break;default:hl(e,t,n)}}function Uh(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function Ao(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Ot=a,Hh(a,e)}Uh(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)qh(e),e=e.sibling}function qh(e){switch(e.tag){case 0:case 11:case 15:Ao(e),e.flags&2048&&Tn(9,e,e.return);break;case 3:Ao(e);break;case 12:Ao(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,Qi(e)):Ao(e);break;default:Ao(e)}}function Qi(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Ot=a,Hh(a,e)}Uh(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:Tn(8,t,t.return),Qi(t);break;case 22:n=t.stateNode,n._visibility&2&&(n._visibility&=-3,Qi(t));break;default:Qi(t)}e=e.sibling}}function Hh(e,t){for(;Ot!==null;){var n=Ot;switch(n.tag){case 0:case 11:case 15:Tn(8,n,t);break;case 23:case 22:if(n.memoizedState!==null&&n.memoizedState.cachePool!==null){var a=n.memoizedState.cachePool.pool;a!=null&&a.refCount++}break;case 24:co(n.memoizedState.cache)}if(a=n.child,a!==null)a.return=n,Ot=a;else e:for(n=e;Ot!==null;){a=Ot;var i=a.sibling,u=a.return;if(Oh(a),a===n){Ot=null;break e}if(i!==null){i.return=u,Ot=i;break e}Ot=u}}}var by={getCacheForType:function(e){var t=Pt(yt),n=t.data.get(e);return n===void 0&&(n=e(),t.data.set(e,n)),n},cacheSignal:function(){return Pt(yt).controller.signal}},yy=typeof WeakMap=="function"?WeakMap:Map,Ve=0,Ye=null,Te=null,Le=0,Ke=0,fr=null,zn=!1,ml=!1,Nc=!1,fn=0,dt=0,Pn=0,Ca=0,Rc=0,pr=0,gl=0,Bo=null,Zt=null,jc=!1,Gi=0,Vh=0,Xi=1/0,Ji=null,Ln=null,Ct=0,In=null,vl=null,pn=0,Oc=0,Tc=null,Wh=null,_o=0,zc=null;function hr(){return(Ve&2)!==0&&Le!==0?Le&-Le:z.T!==null?Uc():Yl()}function Kh(){if(pr===0)if((Le&536870912)===0||Me){var e=Ma;Ma<<=1,(Ma&3932160)===0&&(Ma=262144),pr=e}else pr=536870912;return e=cr.current,e!==null&&(e.flags|=32),pr}function er(e,t,n){(e===Ye&&(Ke===2||Ke===9)||e.cancelPendingCommit!==null)&&(bl(e,0),Mn(e,Le,pr,!1)),Cn(e,n),((Ve&2)===0||e!==Ye)&&(e===Ye&&((Ve&2)===0&&(Ca|=n),dt===4&&Mn(e,Le,pr,!1)),Vr(e))}function Qh(e,t,n){if((Ve&6)!==0)throw Error(c(327));var a=!n&&(t&127)===0&&(t&e.expiredLanes)===0||En(e,t),i=a?xy(e,t):Lc(e,t,!0),u=a;do{if(i===0){ml&&!a&&Mn(e,t,0,!1);break}else{if(n=e.current.alternate,u&&!ky(n)){i=Lc(e,t,!1),u=!1;continue}if(i===2){if(u=t,e.errorRecoveryDisabledLanes&u)var p=0;else p=e.pendingLanes&-536870913,p=p!==0?p:p&536870912?536870912:0;if(p!==0){t=p;e:{var g=e;i=Bo;var x=g.current.memoizedState.isDehydrated;if(x&&(bl(g,p).flags|=256),p=Lc(g,p,!1),p!==2){if(Nc&&!x){g.errorRecoveryDisabledLanes|=u,Ca|=u,i=4;break e}u=Zt,Zt=i,u!==null&&(Zt===null?Zt=u:Zt.push.apply(Zt,u))}i=p}if(u=!1,i!==2)continue}}if(i===1){bl(e,0),Mn(e,t,0,!0);break}e:{switch(a=e,u=i,u){case 0:case 1:throw Error(c(345));case 4:if((t&4194048)!==t)break;case 6:Mn(a,t,pr,!zn);break e;case 2:Zt=null;break;case 3:case 5:break;default:throw Error(c(329))}if((t&62914560)===t&&(i=Gi+300-Bt(),10<i)){if(Mn(a,t,pr,!zn),Qr(a,0,!0)!==0)break e;pn=t,a.timeoutHandle=Dm(Gh.bind(null,a,n,Zt,Ji,jc,t,pr,Ca,gl,zn,u,"Throttled",-0,0),i);break e}Gh(a,n,Zt,Ji,jc,t,pr,Ca,gl,zn,u,null,-0,0)}}break}while(!0);Vr(e)}function Gh(e,t,n,a,i,u,p,g,x,N,L,U,j,T){if(e.timeoutHandle=-1,U=t.subtreeFlags,U&8192||(U&16785408)===16785408){U={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:Jr},$h(t,u,U);var ae=(u&62914560)===u?Gi-Bt():(u&4194048)===u?Vh-Bt():0;if(ae=rk(U,ae),ae!==null){pn=u,e.cancelPendingCommit=ae(nm.bind(null,e,t,u,n,a,i,p,g,x,L,U,null,j,T)),Mn(e,u,p,!N);return}}nm(e,t,u,n,a,i,p,g,x)}function ky(e){for(var t=e;;){var n=t.tag;if((n===0||n===11||n===15)&&t.flags&16384&&(n=t.updateQueue,n!==null&&(n=n.stores,n!==null)))for(var a=0;a<n.length;a++){var i=n[a],u=i.getSnapshot;i=i.value;try{if(!sr(u(),i))return!1}catch{return!1}}if(n=t.child,t.subtreeFlags&16384&&n!==null)n.return=t,t=n;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function Mn(e,t,n,a){t&=~Rc,t&=~Ca,e.suspendedLanes|=t,e.pingedLanes&=~t,a&&(e.warmLanes|=t),a=e.expirationTimes;for(var i=t;0<i;){var u=31-Rt(i),p=1<<u;a[u]=-1,i&=~p}n!==0&&ia(e,n,t)}function Yi(){return(Ve&6)===0?(No(0),!1):!0}function Pc(){if(Te!==null){if(Ke===0)var e=Te.return;else e=Te,tn=ma=null,Zu(e),sl=null,po=0,e=Te;for(;e!==null;)Fh(e.alternate,e),e=e.return;Te=null}}function bl(e,t){var n=e.timeoutHandle;n!==-1&&(e.timeoutHandle=-1,Ly(n)),n=e.cancelPendingCommit,n!==null&&(e.cancelPendingCommit=null,n()),pn=0,Pc(),Ye=e,Te=n=Zr(e.current,null),Le=t,Ke=0,fr=null,zn=!1,ml=En(e,t),Nc=!1,gl=pr=Rc=Ca=Pn=dt=0,Zt=Bo=null,jc=!1,(t&8)!==0&&(t|=t&32);var a=e.entangledLanes;if(a!==0)for(e=e.entanglements,a&=t;0<a;){var i=31-Rt(a),u=1<<i;t|=e[i],a&=~u}return fn=t,yi(),n}function Xh(e,t){Se=null,z.H=wo,t===il||t===Di?(t=fp(),Ke=3):t===$u?(t=fp(),Ke=4):Ke=t===mc?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,fr=t,Te===null&&(dt=1,$i(e,wr(t,e.current)))}function Jh(){var e=cr.current;return e===null?!0:(Le&4194048)===Le?Rr===null:(Le&62914560)===Le||(Le&536870912)!==0?e===Rr:!1}function Yh(){var e=z.H;return z.H=wo,e===null?wo:e}function Zh(){var e=z.A;return z.A=by,e}function Zi(){dt=4,zn||(Le&4194048)!==Le&&cr.current!==null||(ml=!0),(Pn&134217727)===0&&(Ca&134217727)===0||Ye===null||Mn(Ye,Le,pr,!1)}function Lc(e,t,n){var a=Ve;Ve|=2;var i=Yh(),u=Zh();(Ye!==e||Le!==t)&&(Ji=null,bl(e,t)),t=!1;var p=dt;e:do try{if(Ke!==0&&Te!==null){var g=Te,x=fr;switch(Ke){case 8:Pc(),p=6;break e;case 3:case 2:case 9:case 6:cr.current===null&&(t=!0);var N=Ke;if(Ke=0,fr=null,yl(e,g,x,N),n&&ml){p=0;break e}break;default:N=Ke,Ke=0,fr=null,yl(e,g,x,N)}}wy(),p=dt;break}catch(L){Xh(e,L)}while(!0);return t&&e.shellSuspendCounter++,tn=ma=null,Ve=a,z.H=i,z.A=u,Te===null&&(Ye=null,Le=0,yi()),p}function wy(){for(;Te!==null;)em(Te)}function xy(e,t){var n=Ve;Ve|=2;var a=Yh(),i=Zh();Ye!==e||Le!==t?(Ji=null,Xi=Bt()+500,bl(e,t)):ml=En(e,t);e:do try{if(Ke!==0&&Te!==null){t=Te;var u=fr;t:switch(Ke){case 1:Ke=0,fr=null,yl(e,t,u,1);break;case 2:case 9:if(cp(u)){Ke=0,fr=null,tm(t);break}t=function(){Ke!==2&&Ke!==9||Ye!==e||(Ke=7),Vr(e)},u.then(t,t);break e;case 3:Ke=7;break e;case 4:Ke=5;break e;case 7:cp(u)?(Ke=0,fr=null,tm(t)):(Ke=0,fr=null,yl(e,t,u,7));break;case 5:var p=null;switch(Te.tag){case 26:p=Te.memoizedState;case 5:case 27:var g=Te;if(p?Um(p):g.stateNode.complete){Ke=0,fr=null;var x=g.sibling;if(x!==null)Te=x;else{var N=g.return;N!==null?(Te=N,es(N)):Te=null}break t}}Ke=0,fr=null,yl(e,t,u,5);break;case 6:Ke=0,fr=null,yl(e,t,u,6);break;case 8:Pc(),dt=6;break e;default:throw Error(c(462))}}Ey();break}catch(L){Xh(e,L)}while(!0);return tn=ma=null,z.H=a,z.A=i,Ve=n,Te!==null?0:(Ye=null,Le=0,yi(),dt)}function Ey(){for(;Te!==null&&!At();)em(Te)}function em(e){var t=Ch(e.alternate,e,fn);e.memoizedProps=e.pendingProps,t===null?es(e):Te=t}function tm(e){var t=e,n=t.alternate;switch(t.tag){case 15:case 0:t=bh(n,t,t.pendingProps,t.type,void 0,Le);break;case 11:t=bh(n,t,t.pendingProps,t.type.render,t.ref,Le);break;case 5:Zu(t);default:Fh(n,t),t=Te=Zf(t,fn),t=Ch(n,t,fn)}e.memoizedProps=e.pendingProps,t===null?es(e):Te=t}function yl(e,t,n,a){tn=ma=null,Zu(t),sl=null,po=0;var i=t.return;try{if(dy(e,i,t,n,Le)){dt=1,$i(e,wr(n,e.current)),Te=null;return}}catch(u){if(i!==null)throw Te=i,u;dt=1,$i(e,wr(n,e.current)),Te=null;return}t.flags&32768?(Me||a===1?e=!0:ml||(Le&536870912)!==0?e=!1:(zn=e=!0,(a===2||a===9||a===3||a===6)&&(a=cr.current,a!==null&&a.tag===13&&(a.flags|=16384))),rm(t,e)):es(t)}function es(e){var t=e;do{if((t.flags&32768)!==0){rm(t,zn);return}e=t.return;var n=hy(t.alternate,t,fn);if(n!==null){Te=n;return}if(t=t.sibling,t!==null){Te=t;return}Te=t=e}while(t!==null);dt===0&&(dt=5)}function rm(e,t){do{var n=my(e.alternate,e);if(n!==null){n.flags&=32767,Te=n;return}if(n=e.return,n!==null&&(n.flags|=32768,n.subtreeFlags=0,n.deletions=null),!t&&(e=e.sibling,e!==null)){Te=e;return}Te=e=n}while(e!==null);dt=6,Te=null}function nm(e,t,n,a,i,u,p,g,x){e.cancelPendingCommit=null;do ts();while(Ct!==0);if((Ve&6)!==0)throw Error(c(327));if(t!==null){if(t===e.current)throw Error(c(177));if(u=t.lanes|t.childLanes,u|=Fu,au(e,n,u,p,g,x),e===Ye&&(Te=Ye=null,Le=0),vl=t,In=e,pn=n,Oc=u,Tc=i,Wh=a,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,Dy(za,function(){return sm(),null})):(e.callbackNode=null,e.callbackPriority=0),a=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||a){a=z.T,z.T=null,i=R.p,R.p=2,p=Ve,Ve|=4;try{gy(e,t,n)}finally{Ve=p,R.p=i,z.T=a}}Ct=1,am(),lm(),om()}}function am(){if(Ct===1){Ct=0;var e=In,t=vl,n=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||n){n=z.T,z.T=null;var a=R.p;R.p=2;var i=Ve;Ve|=4;try{Lh(t,e);var u=Qc,p=Hf(e.containerInfo),g=u.focusedElem,x=u.selectionRange;if(p!==g&&g&&g.ownerDocument&&qf(g.ownerDocument.documentElement,g)){if(x!==null&&wu(g)){var N=x.start,L=x.end;if(L===void 0&&(L=N),"selectionStart"in g)g.selectionStart=N,g.selectionEnd=Math.min(L,g.value.length);else{var U=g.ownerDocument||document,j=U&&U.defaultView||window;if(j.getSelection){var T=j.getSelection(),ae=g.textContent.length,ye=Math.min(x.start,ae),Je=x.end===void 0?ye:Math.min(x.end,ae);!T.extend&&ye>Je&&(p=Je,Je=ye,ye=p);var B=Uf(g,ye),S=Uf(g,Je);if(B&&S&&(T.rangeCount!==1||T.anchorNode!==B.node||T.anchorOffset!==B.offset||T.focusNode!==S.node||T.focusOffset!==S.offset)){var _=U.createRange();_.setStart(B.node,B.offset),T.removeAllRanges(),ye>Je?(T.addRange(_),T.extend(S.node,S.offset)):(_.setEnd(S.node,S.offset),T.addRange(_))}}}}for(U=[],T=g;T=T.parentNode;)T.nodeType===1&&U.push({element:T,left:T.scrollLeft,top:T.scrollTop});for(typeof g.focus=="function"&&g.focus(),g=0;g<U.length;g++){var M=U[g];M.element.scrollLeft=M.left,M.element.scrollTop=M.top}}ms=!!Kc,Qc=Kc=null}finally{Ve=i,R.p=a,z.T=n}}e.current=t,Ct=2}}function lm(){if(Ct===2){Ct=0;var e=In,t=vl,n=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||n){n=z.T,z.T=null;var a=R.p;R.p=2;var i=Ve;Ve|=4;try{jh(e,t.alternate,t)}finally{Ve=i,R.p=a,z.T=n}}Ct=3}}function om(){if(Ct===4||Ct===3){Ct=0,Kl();var e=In,t=vl,n=pn,a=Wh;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?Ct=5:(Ct=0,vl=In=null,im(e,e.pendingLanes));var i=e.pendingLanes;if(i===0&&(Ln=null),jt(n),t=t.stateNode,Nt&&typeof Nt.onCommitFiberRoot=="function")try{Nt.onCommitFiberRoot(Pe,t,void 0,(t.current.flags&128)===128)}catch{}if(a!==null){t=z.T,i=R.p,R.p=2,z.T=null;try{for(var u=e.onRecoverableError,p=0;p<a.length;p++){var g=a[p];u(g.value,{componentStack:g.stack})}}finally{z.T=t,R.p=i}}(pn&3)!==0&&ts(),Vr(e),i=e.pendingLanes,(n&261930)!==0&&(i&42)!==0?e===zc?_o++:(_o=0,zc=e):_o=0,No(0)}}function im(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,co(t)))}function ts(){return am(),lm(),om(),sm()}function sm(){if(Ct!==5)return!1;var e=In,t=Oc;Oc=0;var n=jt(pn),a=z.T,i=R.p;try{R.p=32>n?32:n,z.T=null,n=Tc,Tc=null;var u=In,p=pn;if(Ct=0,vl=In=null,pn=0,(Ve&6)!==0)throw Error(c(331));var g=Ve;if(Ve|=4,qh(u.current),Mh(u,u.current,p,n),Ve=g,No(0,!1),Nt&&typeof Nt.onPostCommitFiberRoot=="function")try{Nt.onPostCommitFiberRoot(Pe,u)}catch{}return!0}finally{R.p=i,z.T=a,im(e,t)}}function um(e,t,n){t=wr(n,t),t=hc(e.stateNode,t,2),e=Rn(e,t,2),e!==null&&(Cn(e,2),Vr(e))}function Qe(e,t,n){if(e.tag===3)um(e,e,n);else for(;t!==null;){if(t.tag===3){um(t,e,n);break}else if(t.tag===1){var a=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof a.componentDidCatch=="function"&&(Ln===null||!Ln.has(a))){e=wr(n,e),n=ch(2),a=Rn(t,n,2),a!==null&&(dh(n,a,t,e),Cn(a,2),Vr(a));break}}t=t.return}}function Ic(e,t,n){var a=e.pingCache;if(a===null){a=e.pingCache=new yy;var i=new Set;a.set(t,i)}else i=a.get(t),i===void 0&&(i=new Set,a.set(t,i));i.has(n)||(Nc=!0,i.add(n),e=Cy.bind(null,e,t,n),t.then(e,e))}function Cy(e,t,n){var a=e.pingCache;a!==null&&a.delete(t),e.pingedLanes|=e.suspendedLanes&n,e.warmLanes&=~n,Ye===e&&(Le&n)===n&&(dt===4||dt===3&&(Le&62914560)===Le&&300>Bt()-Gi?(Ve&2)===0&&bl(e,0):Rc|=n,gl===Le&&(gl=0)),Vr(e)}function cm(e,t){t===0&&(t=Ua()),e=fa(e,t),e!==null&&(Cn(e,t),Vr(e))}function Sy(e){var t=e.memoizedState,n=0;t!==null&&(n=t.retryLane),cm(e,n)}function Fy(e,t){var n=0;switch(e.tag){case 31:case 13:var a=e.stateNode,i=e.memoizedState;i!==null&&(n=i.retryLane);break;case 19:a=e.stateNode;break;case 22:a=e.stateNode._retryCache;break;default:throw Error(c(314))}a!==null&&a.delete(t),cm(e,n)}function Dy(e,t){return aa(e,t)}var rs=null,kl=null,Mc=!1,ns=!1,$c=!1,$n=0;function Vr(e){e!==kl&&e.next===null&&(kl===null?rs=kl=e:kl=kl.next=e),ns=!0,Mc||(Mc=!0,By())}function No(e,t){if(!$c&&ns){$c=!0;do for(var n=!1,a=rs;a!==null;){if(e!==0){var i=a.pendingLanes;if(i===0)var u=0;else{var p=a.suspendedLanes,g=a.pingedLanes;u=(1<<31-Rt(42|e)+1)-1,u&=i&~(p&~g),u=u&201326741?u&201326741|1:u?u|2:0}u!==0&&(n=!0,hm(a,u))}else u=Le,u=Qr(a,a===Ye?u:0,a.cancelPendingCommit!==null||a.timeoutHandle!==-1),(u&3)===0||En(a,u)||(n=!0,hm(a,u));a=a.next}while(n);$c=!1}}function Ay(){dm()}function dm(){ns=Mc=!1;var e=0;$n!==0&&Py()&&(e=$n);for(var t=Bt(),n=null,a=rs;a!==null;){var i=a.next,u=fm(a,t);u===0?(a.next=null,n===null?rs=i:n.next=i,i===null&&(kl=n)):(n=a,(e!==0||(u&3)!==0)&&(ns=!0)),a=i}Ct!==0&&Ct!==5||No(e),$n!==0&&($n=0)}function fm(e,t){for(var n=e.suspendedLanes,a=e.pingedLanes,i=e.expirationTimes,u=e.pendingLanes&-62914561;0<u;){var p=31-Rt(u),g=1<<p,x=i[p];x===-1?((g&n)===0||(g&a)!==0)&&(i[p]=oa(g,t)):x<=t&&(e.expiredLanes|=g),u&=~g}if(t=Ye,n=Le,n=Qr(e,e===t?n:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a=e.callbackNode,n===0||e===t&&(Ke===2||Ke===9)||e.cancelPendingCommit!==null)return a!==null&&a!==null&&ir(a),e.callbackNode=null,e.callbackPriority=0;if((n&3)===0||En(e,n)){if(t=n&-n,t===e.callbackPriority)return t;switch(a!==null&&ir(a),jt(n)){case 2:case 8:n=Gl;break;case 32:n=za;break;case 268435456:n=Pa;break;default:n=za}return a=pm.bind(null,e),n=aa(n,a),e.callbackPriority=t,e.callbackNode=n,t}return a!==null&&a!==null&&ir(a),e.callbackPriority=2,e.callbackNode=null,2}function pm(e,t){if(Ct!==0&&Ct!==5)return e.callbackNode=null,e.callbackPriority=0,null;var n=e.callbackNode;if(ts()&&e.callbackNode!==n)return null;var a=Le;return a=Qr(e,e===Ye?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a===0?null:(Qh(e,a,t),fm(e,Bt()),e.callbackNode!=null&&e.callbackNode===n?pm.bind(null,e):null)}function hm(e,t){if(ts())return null;Qh(e,t,!0)}function By(){Iy(function(){(Ve&6)!==0?aa(Ql,Ay):dm()})}function Uc(){if($n===0){var e=ll;e===0&&(e=Ia,Ia<<=1,(Ia&261888)===0&&(Ia=256)),$n=e}return $n}function mm(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:ci(""+e)}function gm(e,t){var n=t.ownerDocument.createElement("input");return n.name=t.name,n.value=t.value,e.id&&n.setAttribute("form",e.id),t.parentNode.insertBefore(n,t),e=new FormData(e),n.parentNode.removeChild(n),e}function _y(e,t,n,a,i){if(t==="submit"&&n&&n.stateNode===i){var u=mm((i[vt]||null).action),p=a.submitter;p&&(t=(t=p[vt]||null)?mm(t.formAction):p.getAttribute("formAction"),t!==null&&(u=t,p=null));var g=new hi("action","action",null,a,i);e.push({event:g,listeners:[{instance:null,listener:function(){if(a.defaultPrevented){if($n!==0){var x=p?gm(i,p):new FormData(i);sc(n,{pending:!0,data:x,method:i.method,action:u},null,x)}}else typeof u=="function"&&(g.preventDefault(),x=p?gm(i,p):new FormData(i),sc(n,{pending:!0,data:x,method:i.method,action:u},u,x))},currentTarget:i}]})}}for(ls=0;ls<Su.length;ls++)as=Su[ls],vm=as.toLowerCase(),bm=as[0].toUpperCase()+as.slice(1),Nr(vm,"on"+bm);var as,vm,bm,ls;Nr(Kf,"onAnimationEnd"),Nr(Qf,"onAnimationIteration"),Nr(Gf,"onAnimationStart"),Nr("dblclick","onDoubleClick"),Nr("focusin","onFocus"),Nr("focusout","onBlur"),Nr(Qb,"onTransitionRun"),Nr(Gb,"onTransitionStart"),Nr(Xb,"onTransitionCancel"),Nr(Xf,"onTransitionEnd"),Ha("onMouseEnter",["mouseout","mouseover"]),Ha("onMouseLeave",["mouseout","mouseover"]),Ha("onPointerEnter",["pointerout","pointerover"]),Ha("onPointerLeave",["pointerout","pointerover"]),sa("onChange","change click focusin focusout input keydown keyup selectionchange".split(" ")),sa("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")),sa("onBeforeInput",["compositionend","keypress","textInput","paste"]),sa("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" ")),sa("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" ")),sa("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var Ro="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),Ny=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(Ro));function ym(e,t){t=(t&4)!==0;for(var n=0;n<e.length;n++){var a=e[n],i=a.event;a=a.listeners;e:{var u=void 0;if(t)for(var p=a.length-1;0<=p;p--){var g=a[p],x=g.instance,N=g.currentTarget;if(g=g.listener,x!==u&&i.isPropagationStopped())break e;u=g,i.currentTarget=N;try{u(i)}catch(L){bi(L)}i.currentTarget=null,u=x}else for(p=0;p<a.length;p++){if(g=a[p],x=g.instance,N=g.currentTarget,g=g.listener,x!==u&&i.isPropagationStopped())break e;u=g,i.currentTarget=N;try{u(i)}catch(L){bi(L)}i.currentTarget=null,u=x}}}}function ze(e,t){var n=t[qa];n===void 0&&(n=t[qa]=new Set);var a=e+"__bubble";n.has(a)||(km(t,e,2,!1),n.add(a))}function qc(e,t,n){var a=0;t&&(a|=4),km(n,e,a,t)}var os="_reactListening"+Math.random().toString(36).slice(2);function Hc(e){if(!e[os]){e[os]=!0,ff.forEach(function(n){n!=="selectionchange"&&(Ny.has(n)||qc(n,!1,e),qc(n,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[os]||(t[os]=!0,qc("selectionchange",!1,t))}}function km(e,t,n,a){switch(Gm(t)){case 2:var i=lk;break;case 8:i=ok;break;default:i=ld}n=i.bind(null,t,n,e),i=void 0,!fu||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(i=!0),a?i!==void 0?e.addEventListener(t,n,{capture:!0,passive:i}):e.addEventListener(t,n,!0):i!==void 0?e.addEventListener(t,n,{passive:i}):e.addEventListener(t,n,!1)}function Vc(e,t,n,a,i){var u=a;if((t&1)===0&&(t&2)===0&&a!==null)e:for(;;){if(a===null)return;var p=a.tag;if(p===3||p===4){var g=a.stateNode.containerInfo;if(g===i)break;if(p===4)for(p=a.return;p!==null;){var x=p.tag;if((x===3||x===4)&&p.stateNode.containerInfo===i)return;p=p.return}for(;g!==null;){if(p=Ne(g),p===null)return;if(x=p.tag,x===5||x===6||x===26||x===27){a=u=p;continue e}g=g.parentNode}}a=a.return}Cf(function(){var N=u,L=cu(n),U=[];e:{var j=Jf.get(e);if(j!==void 0){var T=hi,ae=e;switch(e){case"keypress":if(fi(n)===0)break e;case"keydown":case"keyup":T=Fb;break;case"focusin":ae="focus",T=gu;break;case"focusout":ae="blur",T=gu;break;case"beforeblur":case"afterblur":T=gu;break;case"click":if(n.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":T=Df;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":T=hb;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":T=Bb;break;case Kf:case Qf:case Gf:T=vb;break;case Xf:T=Nb;break;case"scroll":case"scrollend":T=fb;break;case"wheel":T=jb;break;case"copy":case"cut":case"paste":T=yb;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":T=Bf;break;case"toggle":case"beforetoggle":T=Tb}var ye=(t&4)!==0,Je=!ye&&(e==="scroll"||e==="scrollend"),B=ye?j!==null?j+"Capture":null:j;ye=[];for(var S=N,_;S!==null;){var M=S;if(_=M.stateNode,M=M.tag,M!==5&&M!==26&&M!==27||_===null||B===null||(M=eo(S,B),M!=null&&ye.push(jo(S,M,_))),Je)break;S=S.return}0<ye.length&&(j=new T(j,ae,null,n,L),U.push({event:j,listeners:ye}))}}if((t&7)===0){e:{if(j=e==="mouseover"||e==="pointerover",T=e==="mouseout"||e==="pointerout",j&&n!==uu&&(ae=n.relatedTarget||n.fromElement)&&(Ne(ae)||ae[Gr]))break e;if((T||j)&&(j=L.window===L?L:(j=L.ownerDocument)?j.defaultView||j.parentWindow:window,T?(ae=n.relatedTarget||n.toElement,T=N,ae=ae?Ne(ae):null,ae!==null&&(Je=f(ae),ye=ae.tag,ae!==Je||ye!==5&&ye!==27&&ye!==6)&&(ae=null)):(T=null,ae=N),T!==ae)){if(ye=Df,M="onMouseLeave",B="onMouseEnter",S="mouse",(e==="pointerout"||e==="pointerover")&&(ye=Bf,M="onPointerLeave",B="onPointerEnter",S="pointer"),Je=T==null?j:bt(T),_=ae==null?j:bt(ae),j=new ye(M,S+"leave",T,n,L),j.target=Je,j.relatedTarget=_,M=null,Ne(L)===N&&(ye=new ye(B,S+"enter",ae,n,L),ye.target=_,ye.relatedTarget=Je,M=ye),Je=M,T&&ae)t:{for(ye=Ry,B=T,S=ae,_=0,M=B;M;M=ye(M))_++;M=0;for(var me=S;me;me=ye(me))M++;for(;0<_-M;)B=ye(B),_--;for(;0<M-_;)S=ye(S),M--;for(;_--;){if(B===S||S!==null&&B===S.alternate){ye=B;break t}B=ye(B),S=ye(S)}ye=null}else ye=null;T!==null&&wm(U,j,T,ye,!1),ae!==null&&Je!==null&&wm(U,Je,ae,ye,!0)}}e:{if(j=N?bt(N):window,T=j.nodeName&&j.nodeName.toLowerCase(),T==="select"||T==="input"&&j.type==="file")var qe=Pf;else if(Tf(j))if(Lf)qe=Vb;else{qe=qb;var se=Ub}else T=j.nodeName,!T||T.toLowerCase()!=="input"||j.type!=="checkbox"&&j.type!=="radio"?N&&su(N.elementType)&&(qe=Pf):qe=Hb;if(qe&&(qe=qe(e,N))){zf(U,qe,n,L);break e}se&&se(e,j,N),e==="focusout"&&N&&j.type==="number"&&N.memoizedProps.value!=null&&iu(j,"number",j.value)}switch(se=N?bt(N):window,e){case"focusin":(Tf(se)||se.contentEditable==="true")&&(Ja=se,xu=N,io=null);break;case"focusout":io=xu=Ja=null;break;case"mousedown":Eu=!0;break;case"contextmenu":case"mouseup":case"dragend":Eu=!1,Vf(U,n,L);break;case"selectionchange":if(Kb)break;case"keydown":case"keyup":Vf(U,n,L)}var De;if(bu)e:{switch(e){case"compositionstart":var Ie="onCompositionStart";break e;case"compositionend":Ie="onCompositionEnd";break e;case"compositionupdate":Ie="onCompositionUpdate";break e}Ie=void 0}else Xa?jf(e,n)&&(Ie="onCompositionEnd"):e==="keydown"&&n.keyCode===229&&(Ie="onCompositionStart");Ie&&(_f&&n.locale!=="ko"&&(Xa||Ie!=="onCompositionStart"?Ie==="onCompositionEnd"&&Xa&&(De=Sf()):(Sn=L,pu="value"in Sn?Sn.value:Sn.textContent,Xa=!0)),se=is(N,Ie),0<se.length&&(Ie=new Af(Ie,e,null,n,L),U.push({event:Ie,listeners:se}),De?Ie.data=De:(De=Of(n),De!==null&&(Ie.data=De)))),(De=Pb?Lb(e,n):Ib(e,n))&&(Ie=is(N,"onBeforeInput"),0<Ie.length&&(se=new Af("onBeforeInput","beforeinput",null,n,L),U.push({event:se,listeners:Ie}),se.data=De)),_y(U,e,N,n,L)}ym(U,t)})}function jo(e,t,n){return{instance:e,listener:t,currentTarget:n}}function is(e,t){for(var n=t+"Capture",a=[];e!==null;){var i=e,u=i.stateNode;if(i=i.tag,i!==5&&i!==26&&i!==27||u===null||(i=eo(e,n),i!=null&&a.unshift(jo(e,i,u)),i=eo(e,t),i!=null&&a.push(jo(e,i,u))),e.tag===3)return a;e=e.return}return[]}function Ry(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function wm(e,t,n,a,i){for(var u=t._reactName,p=[];n!==null&&n!==a;){var g=n,x=g.alternate,N=g.stateNode;if(g=g.tag,x!==null&&x===a)break;g!==5&&g!==26&&g!==27||N===null||(x=N,i?(N=eo(n,u),N!=null&&p.unshift(jo(n,N,x))):i||(N=eo(n,u),N!=null&&p.push(jo(n,N,x)))),n=n.return}p.length!==0&&e.push({event:t,listeners:p})}var jy=/\r\n?/g,Oy=/\u0000|\uFFFD/g;function xm(e){return(typeof e=="string"?e:""+e).replace(jy,`
`).replace(Oy,"")}function Em(e,t){return t=xm(t),xm(e)===t}function Xe(e,t,n,a,i,u){switch(n){case"children":typeof a=="string"?t==="body"||t==="textarea"&&a===""||Wa(e,a):(typeof a=="number"||typeof a=="bigint")&&t!=="body"&&Wa(e,""+a);break;case"className":si(e,"class",a);break;case"tabIndex":si(e,"tabindex",a);break;case"dir":case"role":case"viewBox":case"width":case"height":si(e,n,a);break;case"style":xf(e,a,u);break;case"data":if(t!=="object"){si(e,"data",a);break}case"src":case"href":if(a===""&&(t!=="a"||n!=="href")){e.removeAttribute(n);break}if(a==null||typeof a=="function"||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=ci(""+a),e.setAttribute(n,a);break;case"action":case"formAction":if(typeof a=="function"){e.setAttribute(n,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof u=="function"&&(n==="formAction"?(t!=="input"&&Xe(e,t,"name",i.name,i,null),Xe(e,t,"formEncType",i.formEncType,i,null),Xe(e,t,"formMethod",i.formMethod,i,null),Xe(e,t,"formTarget",i.formTarget,i,null)):(Xe(e,t,"encType",i.encType,i,null),Xe(e,t,"method",i.method,i,null),Xe(e,t,"target",i.target,i,null)));if(a==null||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=ci(""+a),e.setAttribute(n,a);break;case"onClick":a!=null&&(e.onclick=Jr);break;case"onScroll":a!=null&&ze("scroll",e);break;case"onScrollEnd":a!=null&&ze("scrollend",e);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(c(61));if(n=a.__html,n!=null){if(i.children!=null)throw Error(c(60));e.innerHTML=n}}break;case"multiple":e.multiple=a&&typeof a!="function"&&typeof a!="symbol";break;case"muted":e.muted=a&&typeof a!="function"&&typeof a!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(a==null||typeof a=="function"||typeof a=="boolean"||typeof a=="symbol"){e.removeAttribute("xlink:href");break}n=ci(""+a),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",n);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""+a):e.removeAttribute(n);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":a&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""):e.removeAttribute(n);break;case"capture":case"download":a===!0?e.setAttribute(n,""):a!==!1&&a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,a):e.removeAttribute(n);break;case"cols":case"rows":case"size":case"span":a!=null&&typeof a!="function"&&typeof a!="symbol"&&!isNaN(a)&&1<=a?e.setAttribute(n,a):e.removeAttribute(n);break;case"rowSpan":case"start":a==null||typeof a=="function"||typeof a=="symbol"||isNaN(a)?e.removeAttribute(n):e.setAttribute(n,a);break;case"popover":ze("beforetoggle",e),ze("toggle",e),ii(e,"popover",a);break;case"xlinkActuate":Xr(e,"http://www.w3.org/1999/xlink","xlink:actuate",a);break;case"xlinkArcrole":Xr(e,"http://www.w3.org/1999/xlink","xlink:arcrole",a);break;case"xlinkRole":Xr(e,"http://www.w3.org/1999/xlink","xlink:role",a);break;case"xlinkShow":Xr(e,"http://www.w3.org/1999/xlink","xlink:show",a);break;case"xlinkTitle":Xr(e,"http://www.w3.org/1999/xlink","xlink:title",a);break;case"xlinkType":Xr(e,"http://www.w3.org/1999/xlink","xlink:type",a);break;case"xmlBase":Xr(e,"http://www.w3.org/XML/1998/namespace","xml:base",a);break;case"xmlLang":Xr(e,"http://www.w3.org/XML/1998/namespace","xml:lang",a);break;case"xmlSpace":Xr(e,"http://www.w3.org/XML/1998/namespace","xml:space",a);break;case"is":ii(e,"is",a);break;case"innerText":case"textContent":break;default:(!(2<n.length)||n[0]!=="o"&&n[0]!=="O"||n[1]!=="n"&&n[1]!=="N")&&(n=cb.get(n)||n,ii(e,n,a))}}function Wc(e,t,n,a,i,u){switch(n){case"style":xf(e,a,u);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(c(61));if(n=a.__html,n!=null){if(i.children!=null)throw Error(c(60));e.innerHTML=n}}break;case"children":typeof a=="string"?Wa(e,a):(typeof a=="number"||typeof a=="bigint")&&Wa(e,""+a);break;case"onScroll":a!=null&&ze("scroll",e);break;case"onScrollEnd":a!=null&&ze("scrollend",e);break;case"onClick":a!=null&&(e.onclick=Jr);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!pf.hasOwnProperty(n))e:{if(n[0]==="o"&&n[1]==="n"&&(i=n.endsWith("Capture"),t=n.slice(2,i?n.length-7:void 0),u=e[vt]||null,u=u!=null?u[n]:null,typeof u=="function"&&e.removeEventListener(t,u,i),typeof a=="function")){typeof u!="function"&&u!==null&&(n in e?e[n]=null:e.hasAttribute(n)&&e.removeAttribute(n)),e.addEventListener(t,a,i);break e}n in e?e[n]=a:a===!0?e.setAttribute(n,""):ii(e,n,a)}}}function It(e,t,n){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":ze("error",e),ze("load",e);var a=!1,i=!1,u;for(u in n)if(n.hasOwnProperty(u)){var p=n[u];if(p!=null)switch(u){case"src":a=!0;break;case"srcSet":i=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(c(137,t));default:Xe(e,t,u,p,n,null)}}i&&Xe(e,t,"srcSet",n.srcSet,n,null),a&&Xe(e,t,"src",n.src,n,null);return;case"input":ze("invalid",e);var g=u=p=i=null,x=null,N=null;for(a in n)if(n.hasOwnProperty(a)){var L=n[a];if(L!=null)switch(a){case"name":i=L;break;case"type":p=L;break;case"checked":x=L;break;case"defaultChecked":N=L;break;case"value":u=L;break;case"defaultValue":g=L;break;case"children":case"dangerouslySetInnerHTML":if(L!=null)throw Error(c(137,t));break;default:Xe(e,t,a,L,n,null)}}bf(e,u,g,x,N,p,i,!1);return;case"select":ze("invalid",e),a=p=u=null;for(i in n)if(n.hasOwnProperty(i)&&(g=n[i],g!=null))switch(i){case"value":u=g;break;case"defaultValue":p=g;break;case"multiple":a=g;default:Xe(e,t,i,g,n,null)}t=u,n=p,e.multiple=!!a,t!=null?Va(e,!!a,t,!1):n!=null&&Va(e,!!a,n,!0);return;case"textarea":ze("invalid",e),u=i=a=null;for(p in n)if(n.hasOwnProperty(p)&&(g=n[p],g!=null))switch(p){case"value":a=g;break;case"defaultValue":i=g;break;case"children":u=g;break;case"dangerouslySetInnerHTML":if(g!=null)throw Error(c(91));break;default:Xe(e,t,p,g,n,null)}kf(e,a,i,u);return;case"option":for(x in n)if(n.hasOwnProperty(x)&&(a=n[x],a!=null))switch(x){case"selected":e.selected=a&&typeof a!="function"&&typeof a!="symbol";break;default:Xe(e,t,x,a,n,null)}return;case"dialog":ze("beforetoggle",e),ze("toggle",e),ze("cancel",e),ze("close",e);break;case"iframe":case"object":ze("load",e);break;case"video":case"audio":for(a=0;a<Ro.length;a++)ze(Ro[a],e);break;case"image":ze("error",e),ze("load",e);break;case"details":ze("toggle",e);break;case"embed":case"source":case"link":ze("error",e),ze("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(N in n)if(n.hasOwnProperty(N)&&(a=n[N],a!=null))switch(N){case"children":case"dangerouslySetInnerHTML":throw Error(c(137,t));default:Xe(e,t,N,a,n,null)}return;default:if(su(t)){for(L in n)n.hasOwnProperty(L)&&(a=n[L],a!==void 0&&Wc(e,t,L,a,n,void 0));return}}for(g in n)n.hasOwnProperty(g)&&(a=n[g],a!=null&&Xe(e,t,g,a,n,null))}function Ty(e,t,n,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var i=null,u=null,p=null,g=null,x=null,N=null,L=null;for(T in n){var U=n[T];if(n.hasOwnProperty(T)&&U!=null)switch(T){case"checked":break;case"value":break;case"defaultValue":x=U;default:a.hasOwnProperty(T)||Xe(e,t,T,null,a,U)}}for(var j in a){var T=a[j];if(U=n[j],a.hasOwnProperty(j)&&(T!=null||U!=null))switch(j){case"type":u=T;break;case"name":i=T;break;case"checked":N=T;break;case"defaultChecked":L=T;break;case"value":p=T;break;case"defaultValue":g=T;break;case"children":case"dangerouslySetInnerHTML":if(T!=null)throw Error(c(137,t));break;default:T!==U&&Xe(e,t,j,T,a,U)}}ou(e,p,g,x,N,L,u,i);return;case"select":T=p=g=j=null;for(u in n)if(x=n[u],n.hasOwnProperty(u)&&x!=null)switch(u){case"value":break;case"multiple":T=x;default:a.hasOwnProperty(u)||Xe(e,t,u,null,a,x)}for(i in a)if(u=a[i],x=n[i],a.hasOwnProperty(i)&&(u!=null||x!=null))switch(i){case"value":j=u;break;case"defaultValue":g=u;break;case"multiple":p=u;default:u!==x&&Xe(e,t,i,u,a,x)}t=g,n=p,a=T,j!=null?Va(e,!!n,j,!1):!!a!=!!n&&(t!=null?Va(e,!!n,t,!0):Va(e,!!n,n?[]:"",!1));return;case"textarea":T=j=null;for(g in n)if(i=n[g],n.hasOwnProperty(g)&&i!=null&&!a.hasOwnProperty(g))switch(g){case"value":break;case"children":break;default:Xe(e,t,g,null,a,i)}for(p in a)if(i=a[p],u=n[p],a.hasOwnProperty(p)&&(i!=null||u!=null))switch(p){case"value":j=i;break;case"defaultValue":T=i;break;case"children":break;case"dangerouslySetInnerHTML":if(i!=null)throw Error(c(91));break;default:i!==u&&Xe(e,t,p,i,a,u)}yf(e,j,T);return;case"option":for(var ae in n)if(j=n[ae],n.hasOwnProperty(ae)&&j!=null&&!a.hasOwnProperty(ae))switch(ae){case"selected":e.selected=!1;break;default:Xe(e,t,ae,null,a,j)}for(x in a)if(j=a[x],T=n[x],a.hasOwnProperty(x)&&j!==T&&(j!=null||T!=null))switch(x){case"selected":e.selected=j&&typeof j!="function"&&typeof j!="symbol";break;default:Xe(e,t,x,j,a,T)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var ye in n)j=n[ye],n.hasOwnProperty(ye)&&j!=null&&!a.hasOwnProperty(ye)&&Xe(e,t,ye,null,a,j);for(N in a)if(j=a[N],T=n[N],a.hasOwnProperty(N)&&j!==T&&(j!=null||T!=null))switch(N){case"children":case"dangerouslySetInnerHTML":if(j!=null)throw Error(c(137,t));break;default:Xe(e,t,N,j,a,T)}return;default:if(su(t)){for(var Je in n)j=n[Je],n.hasOwnProperty(Je)&&j!==void 0&&!a.hasOwnProperty(Je)&&Wc(e,t,Je,void 0,a,j);for(L in a)j=a[L],T=n[L],!a.hasOwnProperty(L)||j===T||j===void 0&&T===void 0||Wc(e,t,L,j,a,T);return}}for(var B in n)j=n[B],n.hasOwnProperty(B)&&j!=null&&!a.hasOwnProperty(B)&&Xe(e,t,B,null,a,j);for(U in a)j=a[U],T=n[U],!a.hasOwnProperty(U)||j===T||j==null&&T==null||Xe(e,t,U,j,a,T)}function Cm(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function zy(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,n=performance.getEntriesByType("resource"),a=0;a<n.length;a++){var i=n[a],u=i.transferSize,p=i.initiatorType,g=i.duration;if(u&&g&&Cm(p)){for(p=0,g=i.responseEnd,a+=1;a<n.length;a++){var x=n[a],N=x.startTime;if(N>g)break;var L=x.transferSize,U=x.initiatorType;L&&Cm(U)&&(x=x.responseEnd,p+=L*(x<g?1:(g-N)/(x-N)))}if(--a,t+=8*(u+p)/(i.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var Kc=null,Qc=null;function ss(e){return e.nodeType===9?e:e.ownerDocument}function Sm(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Fm(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Gc(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var Xc=null;function Py(){var e=window.event;return e&&e.type==="popstate"?e===Xc?!1:(Xc=e,!0):(Xc=null,!1)}var Dm=typeof setTimeout=="function"?setTimeout:void 0,Ly=typeof clearTimeout=="function"?clearTimeout:void 0,Am=typeof Promise=="function"?Promise:void 0,Iy=typeof queueMicrotask=="function"?queueMicrotask:typeof Am<"u"?function(e){return Am.resolve(null).then(e).catch(My)}:Dm;function My(e){setTimeout(function(){throw e})}function Un(e){return e==="head"}function Bm(e,t){var n=t,a=0;do{var i=n.nextSibling;if(e.removeChild(n),i&&i.nodeType===8)if(n=i.data,n==="/$"||n==="/&"){if(a===0){e.removeChild(i),Cl(t);return}a--}else if(n==="$"||n==="$?"||n==="$~"||n==="$!"||n==="&")a++;else if(n==="html")Oo(e.ownerDocument.documentElement);else if(n==="head"){n=e.ownerDocument.head,Oo(n);for(var u=n.firstChild;u;){var p=u.nextSibling,g=u.nodeName;u[he]||g==="SCRIPT"||g==="STYLE"||g==="LINK"&&u.rel.toLowerCase()==="stylesheet"||n.removeChild(u),u=p}}else n==="body"&&Oo(e.ownerDocument.body);n=i}while(n);Cl(t)}function _m(e,t){var n=e;e=0;do{var a=n.nextSibling;if(n.nodeType===1?t?(n._stashedDisplay=n.style.display,n.style.display="none"):(n.style.display=n._stashedDisplay||"",n.getAttribute("style")===""&&n.removeAttribute("style")):n.nodeType===3&&(t?(n._stashedText=n.nodeValue,n.nodeValue=""):n.nodeValue=n._stashedText||""),a&&a.nodeType===8)if(n=a.data,n==="/$"){if(e===0)break;e--}else n!=="$"&&n!=="$?"&&n!=="$~"&&n!=="$!"||e++;n=a}while(n)}function Jc(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var n=t;switch(t=t.nextSibling,n.nodeName){case"HTML":case"HEAD":case"BODY":Jc(n),Ae(n);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(n.rel.toLowerCase()==="stylesheet")continue}e.removeChild(n)}}function $y(e,t,n,a){for(;e.nodeType===1;){var i=n;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!a&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(a){if(!e[he])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(u=e.getAttribute("rel"),u==="stylesheet"&&e.hasAttribute("data-precedence")||u!==i.rel||e.getAttribute("href")!==(i.href==null||i.href===""?null:i.href)||e.getAttribute("crossorigin")!==(i.crossOrigin==null?null:i.crossOrigin)||e.getAttribute("title")!==(i.title==null?null:i.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(u=e.getAttribute("src"),(u!==(i.src==null?null:i.src)||e.getAttribute("type")!==(i.type==null?null:i.type)||e.getAttribute("crossorigin")!==(i.crossOrigin==null?null:i.crossOrigin))&&u&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var u=i.name==null?null:""+i.name;if(i.type==="hidden"&&e.getAttribute("name")===u)return e}else return e;if(e=Sr(e.nextSibling),e===null)break}return null}function Uy(e,t,n){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!n||(e=Sr(e.nextSibling),e===null))return null;return e}function Nm(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Sr(e.nextSibling),e===null))return null;return e}function Yc(e){return e.data==="$?"||e.data==="$~"}function Zc(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function qy(e,t){var n=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||n.readyState!=="loading")t();else{var a=function(){t(),n.removeEventListener("DOMContentLoaded",a)};n.addEventListener("DOMContentLoaded",a),e._reactRetry=a}}function Sr(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var ed=null;function Rm(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="/$"||n==="/&"){if(t===0)return Sr(e.nextSibling);t--}else n!=="$"&&n!=="$!"&&n!=="$?"&&n!=="$~"&&n!=="&"||t++}e=e.nextSibling}return null}function jm(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="$"||n==="$!"||n==="$?"||n==="$~"||n==="&"){if(t===0)return e;t--}else n!=="/$"&&n!=="/&"||t++}e=e.previousSibling}return null}function Om(e,t,n){switch(t=ss(n),e){case"html":if(e=t.documentElement,!e)throw Error(c(452));return e;case"head":if(e=t.head,!e)throw Error(c(453));return e;case"body":if(e=t.body,!e)throw Error(c(454));return e;default:throw Error(c(451))}}function Oo(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);Ae(e)}var Fr=new Map,Tm=new Set;function us(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var hn=R.d;R.d={f:Hy,r:Vy,D:Wy,C:Ky,L:Qy,m:Gy,X:Jy,S:Xy,M:Yy};function Hy(){var e=hn.f(),t=Yi();return e||t}function Vy(e){var t=Ze(e);t!==null&&t.tag===5&&t.type==="form"?Xp(t):hn.r(e)}var wl=typeof document>"u"?null:document;function zm(e,t,n){var a=wl;if(a&&typeof t=="string"&&t){var i=_r(t);i='link[rel="'+e+'"][href="'+i+'"]',typeof n=="string"&&(i+='[crossorigin="'+n+'"]'),Tm.has(i)||(Tm.add(i),e={rel:e,crossOrigin:n,href:t},a.querySelector(i)===null&&(t=a.createElement("link"),It(t,"link",e),at(t),a.head.appendChild(t)))}}function Wy(e){hn.D(e),zm("dns-prefetch",e,null)}function Ky(e,t){hn.C(e,t),zm("preconnect",e,t)}function Qy(e,t,n){hn.L(e,t,n);var a=wl;if(a&&e&&t){var i='link[rel="preload"][as="'+_r(t)+'"]';t==="image"&&n&&n.imageSrcSet?(i+='[imagesrcset="'+_r(n.imageSrcSet)+'"]',typeof n.imageSizes=="string"&&(i+='[imagesizes="'+_r(n.imageSizes)+'"]')):i+='[href="'+_r(e)+'"]';var u=i;switch(t){case"style":u=xl(e);break;case"script":u=El(e)}Fr.has(u)||(e=y({rel:"preload",href:t==="image"&&n&&n.imageSrcSet?void 0:e,as:t},n),Fr.set(u,e),a.querySelector(i)!==null||t==="style"&&a.querySelector(To(u))||t==="script"&&a.querySelector(zo(u))||(t=a.createElement("link"),It(t,"link",e),at(t),a.head.appendChild(t)))}}function Gy(e,t){hn.m(e,t);var n=wl;if(n&&e){var a=t&&typeof t.as=="string"?t.as:"script",i='link[rel="modulepreload"][as="'+_r(a)+'"][href="'+_r(e)+'"]',u=i;switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":u=El(e)}if(!Fr.has(u)&&(e=y({rel:"modulepreload",href:e},t),Fr.set(u,e),n.querySelector(i)===null)){switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(n.querySelector(zo(u)))return}a=n.createElement("link"),It(a,"link",e),at(a),n.head.appendChild(a)}}}function Xy(e,t,n){hn.S(e,t,n);var a=wl;if(a&&e){var i=Tt(a).hoistableStyles,u=xl(e);t=t||"default";var p=i.get(u);if(!p){var g={loading:0,preload:null};if(p=a.querySelector(To(u)))g.loading=5;else{e=y({rel:"stylesheet",href:e,"data-precedence":t},n),(n=Fr.get(u))&&td(e,n);var x=p=a.createElement("link");at(x),It(x,"link",e),x._p=new Promise(function(N,L){x.onload=N,x.onerror=L}),x.addEventListener("load",function(){g.loading|=1}),x.addEventListener("error",function(){g.loading|=2}),g.loading|=4,cs(p,t,a)}p={type:"stylesheet",instance:p,count:1,state:g},i.set(u,p)}}}function Jy(e,t){hn.X(e,t);var n=wl;if(n&&e){var a=Tt(n).hoistableScripts,i=El(e),u=a.get(i);u||(u=n.querySelector(zo(i)),u||(e=y({src:e,async:!0},t),(t=Fr.get(i))&&rd(e,t),u=n.createElement("script"),at(u),It(u,"link",e),n.head.appendChild(u)),u={type:"script",instance:u,count:1,state:null},a.set(i,u))}}function Yy(e,t){hn.M(e,t);var n=wl;if(n&&e){var a=Tt(n).hoistableScripts,i=El(e),u=a.get(i);u||(u=n.querySelector(zo(i)),u||(e=y({src:e,async:!0,type:"module"},t),(t=Fr.get(i))&&rd(e,t),u=n.createElement("script"),at(u),It(u,"link",e),n.head.appendChild(u)),u={type:"script",instance:u,count:1,state:null},a.set(i,u))}}function Pm(e,t,n,a){var i=(i=Y.current)?us(i):null;if(!i)throw Error(c(446));switch(e){case"meta":case"title":return null;case"style":return typeof n.precedence=="string"&&typeof n.href=="string"?(t=xl(n.href),n=Tt(i).hoistableStyles,a=n.get(t),a||(a={type:"style",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};case"link":if(n.rel==="stylesheet"&&typeof n.href=="string"&&typeof n.precedence=="string"){e=xl(n.href);var u=Tt(i).hoistableStyles,p=u.get(e);if(p||(i=i.ownerDocument||i,p={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},u.set(e,p),(u=i.querySelector(To(e)))&&!u._p&&(p.instance=u,p.state.loading=5),Fr.has(e)||(n={rel:"preload",as:"style",href:n.href,crossOrigin:n.crossOrigin,integrity:n.integrity,media:n.media,hrefLang:n.hrefLang,referrerPolicy:n.referrerPolicy},Fr.set(e,n),u||Zy(i,e,n,p.state))),t&&a===null)throw Error(c(528,""));return p}if(t&&a!==null)throw Error(c(529,""));return null;case"script":return t=n.async,n=n.src,typeof n=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=El(n),n=Tt(i).hoistableScripts,a=n.get(t),a||(a={type:"script",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};default:throw Error(c(444,e))}}function xl(e){return'href="'+_r(e)+'"'}function To(e){return'link[rel="stylesheet"]['+e+"]"}function Lm(e){return y({},e,{"data-precedence":e.precedence,precedence:null})}function Zy(e,t,n,a){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?a.loading=1:(t=e.createElement("link"),a.preload=t,t.addEventListener("load",function(){return a.loading|=1}),t.addEventListener("error",function(){return a.loading|=2}),It(t,"link",n),at(t),e.head.appendChild(t))}function El(e){return'[src="'+_r(e)+'"]'}function zo(e){return"script[async]"+e}function Im(e,t,n){if(t.count++,t.instance===null)switch(t.type){case"style":var a=e.querySelector('style[data-href~="'+_r(n.href)+'"]');if(a)return t.instance=a,at(a),a;var i=y({},n,{"data-href":n.href,"data-precedence":n.precedence,href:null,precedence:null});return a=(e.ownerDocument||e).createElement("style"),at(a),It(a,"style",i),cs(a,n.precedence,e),t.instance=a;case"stylesheet":i=xl(n.href);var u=e.querySelector(To(i));if(u)return t.state.loading|=4,t.instance=u,at(u),u;a=Lm(n),(i=Fr.get(i))&&td(a,i),u=(e.ownerDocument||e).createElement("link"),at(u);var p=u;return p._p=new Promise(function(g,x){p.onload=g,p.onerror=x}),It(u,"link",a),t.state.loading|=4,cs(u,n.precedence,e),t.instance=u;case"script":return u=El(n.src),(i=e.querySelector(zo(u)))?(t.instance=i,at(i),i):(a=n,(i=Fr.get(u))&&(a=y({},n),rd(a,i)),e=e.ownerDocument||e,i=e.createElement("script"),at(i),It(i,"link",a),e.head.appendChild(i),t.instance=i);case"void":return null;default:throw Error(c(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(a=t.instance,t.state.loading|=4,cs(a,n.precedence,e));return t.instance}function cs(e,t,n){for(var a=n.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),i=a.length?a[a.length-1]:null,u=i,p=0;p<a.length;p++){var g=a[p];if(g.dataset.precedence===t)u=g;else if(u!==i)break}u?u.parentNode.insertBefore(e,u.nextSibling):(t=n.nodeType===9?n.head:n,t.insertBefore(e,t.firstChild))}function td(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function rd(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var ds=null;function Mm(e,t,n){if(ds===null){var a=new Map,i=ds=new Map;i.set(n,a)}else i=ds,a=i.get(n),a||(a=new Map,i.set(n,a));if(a.has(e))return a;for(a.set(e,null),n=n.getElementsByTagName(e),i=0;i<n.length;i++){var u=n[i];if(!(u[he]||u[ot]||e==="link"&&u.getAttribute("rel")==="stylesheet")&&u.namespaceURI!=="http://www.w3.org/2000/svg"){var p=u.getAttribute(t)||"";p=e+p;var g=a.get(p);g?g.push(u):a.set(p,[u])}}return a}function $m(e,t,n){e=e.ownerDocument||e,e.head.insertBefore(n,t==="title"?e.querySelector("head > title"):null)}function ek(e,t,n){if(n===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function Um(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function tk(e,t,n,a){if(n.type==="stylesheet"&&(typeof a.media!="string"||matchMedia(a.media).matches!==!1)&&(n.state.loading&4)===0){if(n.instance===null){var i=xl(a.href),u=t.querySelector(To(i));if(u){t=u._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=fs.bind(e),t.then(e,e)),n.state.loading|=4,n.instance=u,at(u);return}u=t.ownerDocument||t,a=Lm(a),(i=Fr.get(i))&&td(a,i),u=u.createElement("link"),at(u);var p=u;p._p=new Promise(function(g,x){p.onload=g,p.onerror=x}),It(u,"link",a),n.instance=u}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(n,t),(t=n.state.preload)&&(n.state.loading&3)===0&&(e.count++,n=fs.bind(e),t.addEventListener("load",n),t.addEventListener("error",n))}}var nd=0;function rk(e,t){return e.stylesheets&&e.count===0&&hs(e,e.stylesheets),0<e.count||0<e.imgCount?function(n){var a=setTimeout(function(){if(e.stylesheets&&hs(e,e.stylesheets),e.unsuspend){var u=e.unsuspend;e.unsuspend=null,u()}},6e4+t);0<e.imgBytes&&nd===0&&(nd=62500*zy());var i=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&hs(e,e.stylesheets),e.unsuspend)){var u=e.unsuspend;e.unsuspend=null,u()}},(e.imgBytes>nd?50:800)+t);return e.unsuspend=n,function(){e.unsuspend=null,clearTimeout(a),clearTimeout(i)}}:null}function fs(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)hs(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var ps=null;function hs(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,ps=new Map,t.forEach(nk,e),ps=null,fs.call(e))}function nk(e,t){if(!(t.state.loading&4)){var n=ps.get(e);if(n)var a=n.get(null);else{n=new Map,ps.set(e,n);for(var i=e.querySelectorAll("link[data-precedence],style[data-precedence]"),u=0;u<i.length;u++){var p=i[u];(p.nodeName==="LINK"||p.getAttribute("media")!=="not all")&&(n.set(p.dataset.precedence,p),a=p)}a&&n.set(null,a)}i=t.instance,p=i.getAttribute("data-precedence"),u=n.get(p)||a,u===a&&n.set(null,i),n.set(p,i),this.count++,a=fs.bind(this),i.addEventListener("load",a),i.addEventListener("error",a),u?u.parentNode.insertBefore(i,u.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(i,e.firstChild)),t.state.loading|=4}}var Po={$$typeof:Q,Provider:null,Consumer:null,_currentValue:ve,_currentValue2:ve,_threadCount:0};function ak(e,t,n,a,i,u,p,g,x){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=Br(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=Br(0),this.hiddenUpdates=Br(null),this.identifierPrefix=a,this.onUncaughtError=i,this.onCaughtError=u,this.onRecoverableError=p,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=x,this.incompleteTransitions=new Map}function qm(e,t,n,a,i,u,p,g,x,N,L,U){return e=new ak(e,t,n,p,x,N,L,U,g),t=1,u===!0&&(t|=24),u=ur(3,null,null,t),e.current=u,u.stateNode=e,t=Lu(),t.refCount++,e.pooledCache=t,t.refCount++,u.memoizedState={element:a,isDehydrated:n,cache:t},Uu(u),e}function Hm(e){return e?(e=el,e):el}function Vm(e,t,n,a,i,u){i=Hm(i),a.context===null?a.context=i:a.pendingContext=i,a=Nn(t),a.payload={element:n},u=u===void 0?null:u,u!==null&&(a.callback=u),n=Rn(e,a,t),n!==null&&(er(n,e,t),mo(n,e,t))}function Wm(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var n=e.retryLane;e.retryLane=n!==0&&n<t?n:t}}function ad(e,t){Wm(e,t),(e=e.alternate)&&Wm(e,t)}function Km(e){if(e.tag===13||e.tag===31){var t=fa(e,67108864);t!==null&&er(t,e,67108864),ad(e,67108864)}}function Qm(e){if(e.tag===13||e.tag===31){var t=hr();t=Jl(t);var n=fa(e,t);n!==null&&er(n,e,t),ad(e,t)}}var ms=!0;function lk(e,t,n,a){var i=z.T;z.T=null;var u=R.p;try{R.p=2,ld(e,t,n,a)}finally{R.p=u,z.T=i}}function ok(e,t,n,a){var i=z.T;z.T=null;var u=R.p;try{R.p=8,ld(e,t,n,a)}finally{R.p=u,z.T=i}}function ld(e,t,n,a){if(ms){var i=od(a);if(i===null)Vc(e,t,a,gs,n),Xm(e,a);else if(sk(i,e,t,n,a))a.stopPropagation();else if(Xm(e,a),t&4&&-1<ik.indexOf(e)){for(;i!==null;){var u=Ze(i);if(u!==null)switch(u.tag){case 3:if(u=u.stateNode,u.current.memoizedState.isDehydrated){var p=Mr(u.pendingLanes);if(p!==0){var g=u;for(g.pendingLanes|=2,g.entangledLanes|=2;p;){var x=1<<31-Rt(p);g.entanglements[1]|=x,p&=~x}Vr(u),(Ve&6)===0&&(Xi=Bt()+500,No(0))}}break;case 31:case 13:g=fa(u,2),g!==null&&er(g,u,2),Yi(),ad(u,2)}if(u=od(a),u===null&&Vc(e,t,a,gs,n),u===i)break;i=u}i!==null&&a.stopPropagation()}else Vc(e,t,a,null,n)}}function od(e){return e=cu(e),id(e)}var gs=null;function id(e){if(gs=null,e=Ne(e),e!==null){var t=f(e);if(t===null)e=null;else{var n=t.tag;if(n===13){if(e=h(t),e!==null)return e;e=null}else if(n===31){if(e=m(t),e!==null)return e;e=null}else if(n===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return gs=e,null}function Gm(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(la()){case Ql:return 2;case Gl:return 8;case za:case ni:return 32;case Pa:return 268435456;default:return 32}default:return 32}}var sd=!1,qn=null,Hn=null,Vn=null,Lo=new Map,Io=new Map,Wn=[],ik="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function Xm(e,t){switch(e){case"focusin":case"focusout":qn=null;break;case"dragenter":case"dragleave":Hn=null;break;case"mouseover":case"mouseout":Vn=null;break;case"pointerover":case"pointerout":Lo.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":Io.delete(t.pointerId)}}function Mo(e,t,n,a,i,u){return e===null||e.nativeEvent!==u?(e={blockedOn:t,domEventName:n,eventSystemFlags:a,nativeEvent:u,targetContainers:[i]},t!==null&&(t=Ze(t),t!==null&&Km(t)),e):(e.eventSystemFlags|=a,t=e.targetContainers,i!==null&&t.indexOf(i)===-1&&t.push(i),e)}function sk(e,t,n,a,i){switch(t){case"focusin":return qn=Mo(qn,e,t,n,a,i),!0;case"dragenter":return Hn=Mo(Hn,e,t,n,a,i),!0;case"mouseover":return Vn=Mo(Vn,e,t,n,a,i),!0;case"pointerover":var u=i.pointerId;return Lo.set(u,Mo(Lo.get(u)||null,e,t,n,a,i)),!0;case"gotpointercapture":return u=i.pointerId,Io.set(u,Mo(Io.get(u)||null,e,t,n,a,i)),!0}return!1}function Jm(e){var t=Ne(e.target);if(t!==null){var n=f(t);if(n!==null){if(t=n.tag,t===13){if(t=h(n),t!==null){e.blockedOn=t,Zl(e.priority,function(){Qm(n)});return}}else if(t===31){if(t=m(n),t!==null){e.blockedOn=t,Zl(e.priority,function(){Qm(n)});return}}else if(t===3&&n.stateNode.current.memoizedState.isDehydrated){e.blockedOn=n.tag===3?n.stateNode.containerInfo:null;return}}}e.blockedOn=null}function vs(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var n=od(e.nativeEvent);if(n===null){n=e.nativeEvent;var a=new n.constructor(n.type,n);uu=a,n.target.dispatchEvent(a),uu=null}else return t=Ze(n),t!==null&&Km(t),e.blockedOn=n,!1;t.shift()}return!0}function Ym(e,t,n){vs(e)&&n.delete(t)}function uk(){sd=!1,qn!==null&&vs(qn)&&(qn=null),Hn!==null&&vs(Hn)&&(Hn=null),Vn!==null&&vs(Vn)&&(Vn=null),Lo.forEach(Ym),Io.forEach(Ym)}function bs(e,t){e.blockedOn===t&&(e.blockedOn=null,sd||(sd=!0,l.unstable_scheduleCallback(l.unstable_NormalPriority,uk)))}var ys=null;function Zm(e){ys!==e&&(ys=e,l.unstable_scheduleCallback(l.unstable_NormalPriority,function(){ys===e&&(ys=null);for(var t=0;t<e.length;t+=3){var n=e[t],a=e[t+1],i=e[t+2];if(typeof a!="function"){if(id(a||n)===null)continue;break}var u=Ze(n);u!==null&&(e.splice(t,3),t-=3,sc(u,{pending:!0,data:i,method:n.method,action:a},a,i))}}))}function Cl(e){function t(x){return bs(x,e)}qn!==null&&bs(qn,e),Hn!==null&&bs(Hn,e),Vn!==null&&bs(Vn,e),Lo.forEach(t),Io.forEach(t);for(var n=0;n<Wn.length;n++){var a=Wn[n];a.blockedOn===e&&(a.blockedOn=null)}for(;0<Wn.length&&(n=Wn[0],n.blockedOn===null);)Jm(n),n.blockedOn===null&&Wn.shift();if(n=(e.ownerDocument||e).$$reactFormReplay,n!=null)for(a=0;a<n.length;a+=3){var i=n[a],u=n[a+1],p=i[vt]||null;if(typeof u=="function")p||Zm(n);else if(p){var g=null;if(u&&u.hasAttribute("formAction")){if(i=u,p=u[vt]||null)g=p.formAction;else if(id(i)!==null)continue}else g=p.action;typeof g=="function"?n[a+1]=g:(n.splice(a,3),a-=3),Zm(n)}}}function eg(){function e(u){u.canIntercept&&u.info==="react-transition"&&u.intercept({handler:function(){return new Promise(function(p){return i=p})},focusReset:"manual",scroll:"manual"})}function t(){i!==null&&(i(),i=null),a||setTimeout(n,20)}function n(){if(!a&&!navigation.transition){var u=navigation.currentEntry;u&&u.url!=null&&navigation.navigate(u.url,{state:u.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var a=!1,i=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(n,100),function(){a=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),i!==null&&(i(),i=null)}}}function ud(e){this._internalRoot=e}ks.prototype.render=ud.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(c(409));var n=t.current,a=hr();Vm(n,a,e,t,null,null)},ks.prototype.unmount=ud.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;Vm(e.current,2,null,e,null,null),Yi(),t[Gr]=null}};function ks(e){this._internalRoot=e}ks.prototype.unstable_scheduleHydration=function(e){if(e){var t=Yl();e={blockedOn:null,target:e,priority:t};for(var n=0;n<Wn.length&&t!==0&&t<Wn[n].priority;n++);Wn.splice(n,0,e),n===0&&Jm(e)}};var tg=o.version;if(tg!=="19.2.4")throw Error(c(527,tg,"19.2.4"));R.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(c(188)):(e=Object.keys(e).join(","),Error(c(268,e)));return e=v(t),e=e!==null?k(e):null,e=e===null?null:e.stateNode,e};var ck={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:z,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&($o=__REACT_DEVTOOLS_GLOBAL_HOOK__,!$o.isDisabled&&$o.supportsFiber))try{Pe=$o.inject(ck),Nt=$o}catch{}var $o;r.createRoot=function(e,t){if(!d(e))throw Error(c(299));var n=!1,a="",i=oh,u=ih,p=sh;return t!=null&&(t.unstable_strictMode===!0&&(n=!0),t.identifierPrefix!==void 0&&(a=t.identifierPrefix),t.onUncaughtError!==void 0&&(i=t.onUncaughtError),t.onCaughtError!==void 0&&(u=t.onCaughtError),t.onRecoverableError!==void 0&&(p=t.onRecoverableError)),t=qm(e,1,!1,null,null,n,a,null,i,u,p,eg),e[Gr]=t.current,Hc(e),new ud(t)},r.hydrateRoot=function(e,t,n){if(!d(e))throw Error(c(299));var a=!1,i="",u=oh,p=ih,g=sh,x=null;return n!=null&&(n.unstable_strictMode===!0&&(a=!0),n.identifierPrefix!==void 0&&(i=n.identifierPrefix),n.onUncaughtError!==void 0&&(u=n.onUncaughtError),n.onCaughtError!==void 0&&(p=n.onCaughtError),n.onRecoverableError!==void 0&&(g=n.onRecoverableError),n.formState!==void 0&&(x=n.formState)),t=qm(e,1,!0,t,n??null,a,i,x,u,p,g,eg),t.context=Hm(null),n=t.current,a=hr(),a=Jl(a),i=Nn(a),i.callback=null,Rn(n,i,a),n=a,t.current.lanes=n,Cn(t,n),Vr(t),e[Gr]=t.current,Hc(e),new ks(t)},r.version="19.2.4"}),Tk=Kr((r,l)=>{function o(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(o)}catch(s){console.error(s)}}o(),l.exports=Ok()}),zk=Kr(r=>{var l=Symbol.for("react.transitional.element"),o=Symbol.for("react.fragment");function s(c,d,f){var h=null;if(f!==void 0&&(h=""+f),d.key!==void 0&&(h=""+d.key),"key"in d){f={};for(var m in d)m!=="key"&&(f[m]=d[m])}else f=d;return d=f.ref,{$$typeof:l,type:c,key:h,ref:d!==void 0?d:null,props:f}}r.Fragment=o,r.jsx=s,r.jsxs=s}),st=Kr((r,l)=>{l.exports=zk()}),Ht=ne(Fe(),1),Pk=ne(Tk(),1),f0=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],p0=ne(Fe(),1),h0=(0,p0.createContext)(null);function Ws(){let r=(0,p0.useContext)(h0);if(!r)throw new Error("未取得灯塔盘点身份");return r}var Lk=ne(Fe(),1),Hd=(0,Lk.createContext)(null),Wt=ne(Fe(),1),Ik=ne(Fe(),1);function ag(r,l){if(typeof r=="function")return r(l);r!=null&&(r.current=l)}function Ks(...r){return l=>{let o=!1,s=r.map(c=>{let d=ag(c,l);return!o&&typeof d=="function"&&(o=!0),d});if(o)return()=>{for(let c=0;c<s.length;c++){let d=s[c];typeof d=="function"?d():ag(r[c],null)}}}}function Ta(...r){return Ik.useCallback(Ks(...r),r)}var lg=ne(st(),1),Mk=Symbol.for("react.lazy"),zs=Wt[" use ".trim().toString()];function $k(r){return typeof r=="object"&&r!==null&&"then"in r}function m0(r){return r!=null&&typeof r=="object"&&"$$typeof"in r&&r.$$typeof===Mk&&"_payload"in r&&$k(r._payload)}function Uk(r){let l=qk(r),o=Wt.forwardRef((s,c)=>{let{children:d,...f}=s;m0(d)&&typeof zs=="function"&&(d=zs(d._payload));let h=Wt.Children.toArray(d),m=h.find(Vk);if(m){let b=m.props.children,v=h.map(k=>k===m?Wt.Children.count(b)>1?Wt.Children.only(null):Wt.isValidElement(b)?b.props.children:null:k);return(0,lg.jsx)(l,{...f,ref:c,children:Wt.isValidElement(b)?Wt.cloneElement(b,void 0,v):null})}return(0,lg.jsx)(l,{...f,ref:c,children:d})});return o.displayName=`${r}.Slot`,o}var g0=Uk("Slot");function qk(r){let l=Wt.forwardRef((o,s)=>{let{children:c,...d}=o;if(m0(c)&&typeof zs=="function"&&(c=zs(c._payload)),Wt.isValidElement(c)){let f=Kk(c),h=Wk(d,c.props);return c.type!==Wt.Fragment&&(h.ref=s?Ks(s,f):f),Wt.cloneElement(c,h)}return Wt.Children.count(c)>1?Wt.Children.only(null):null});return l.displayName=`${r}.SlotClone`,l}var Hk=Symbol("radix.slottable");function Vk(r){return Wt.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===Hk}function Wk(r,l){let o={...l};for(let s in l){let c=r[s],d=l[s];/^on[A-Z]/.test(s)?c&&d?o[s]=(...f)=>{let h=d(...f);return c(...f),h}:c&&(o[s]=c):s==="style"?o[s]={...c,...d}:s==="className"&&(o[s]=[c,d].filter(Boolean).join(" "))}return{...r,...o}}function Kk(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}function v0(r){var l,o,s="";if(typeof r=="string"||typeof r=="number")s+=r;else if(typeof r=="object")if(Array.isArray(r)){var c=r.length;for(l=0;l<c;l++)r[l]&&(o=v0(r[l]))&&(s&&(s+=" "),s+=o)}else for(o in r)r[o]&&(s&&(s+=" "),s+=o);return s}function Qk(){for(var r,l,o=0,s="",c=arguments.length;o<c;o++)(r=arguments[o])&&(l=v0(r))&&(s&&(s+=" "),s+=l);return s}var og=r=>typeof r=="boolean"?`${r}`:r===0?"0":r,ig=Qk,b0=(r,l)=>o=>{var s;if((l==null?void 0:l.variants)==null)return ig(r,o==null?void 0:o.class,o==null?void 0:o.className);let{variants:c,defaultVariants:d}=l,f=Object.keys(c).map(b=>{let v=o==null?void 0:o[b],k=d==null?void 0:d[b];if(v===null)return null;let y=og(v)||og(k);return c[b][y]}),h=o&&Object.entries(o).reduce((b,v)=>{let[k,y]=v;return y===void 0||(b[k]=y),b},{}),m=l==null||(s=l.compoundVariants)===null||s===void 0?void 0:s.reduce((b,v)=>{let{class:k,className:y,...A}=v;return Object.entries(A).every($=>{let[w,C]=$;return Array.isArray(C)?C.includes({...d,...h}[w]):{...d,...h}[w]===C})?[...b,k,y]:b},[]);return ig(r,f,m,o==null?void 0:o.class,o==null?void 0:o.className)};function y0(r){var l,o,s="";if(typeof r=="string"||typeof r=="number")s+=r;else if(typeof r=="object")if(Array.isArray(r)){var c=r.length;for(l=0;l<c;l++)r[l]&&(o=y0(r[l]))&&(s&&(s+=" "),s+=o)}else for(o in r)r[o]&&(s&&(s+=" "),s+=o);return s}function Gk(){for(var r,l,o=0,s="",c=arguments.length;o<c;o++)(r=arguments[o])&&(l=y0(r))&&(s&&(s+=" "),s+=l);return s}var Xk=(r,l)=>{let o=new Array(r.length+l.length);for(let s=0;s<r.length;s++)o[s]=r[s];for(let s=0;s<l.length;s++)o[r.length+s]=l[s];return o},Jk=(r,l)=>({classGroupId:r,validator:l}),k0=(r=new Map,l=null,o)=>({nextPart:r,validators:l,classGroupId:o}),sg=[],Yk="arbitrary..",Zk=r=>{let l=tw(r),{conflictingClassGroups:o,conflictingClassGroupModifiers:s}=r;return{getClassGroupId:c=>{if(c.startsWith("[")&&c.endsWith("]"))return ew(c);let d=c.split("-"),f=d[0]===""&&d.length>1?1:0;return w0(d,f,l)},getConflictingClassGroupIds:(c,d)=>{if(d){let f=s[c],h=o[c];return f?h?Xk(h,f):f:h||sg}return o[c]||sg}}},w0=(r,l,o)=>{if(r.length-l===0)return o.classGroupId;let s=r[l],c=o.nextPart.get(s);if(c){let m=w0(r,l+1,c);if(m)return m}let d=o.validators;if(d===null)return;let f=l===0?r.join("-"):r.slice(l).join("-"),h=d.length;for(let m=0;m<h;m++){let b=d[m];if(b.validator(f))return b.classGroupId}},ew=r=>r.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let l=r.slice(1,-1),o=l.indexOf(":"),s=l.slice(0,o);return s?Yk+s:void 0})(),tw=r=>{let{theme:l,classGroups:o}=r;return rw(o,l)},rw=(r,l)=>{let o=k0();for(let s in r){let c=r[s];Vd(c,o,s,l)}return o},Vd=(r,l,o,s)=>{let c=r.length;for(let d=0;d<c;d++){let f=r[d];nw(f,l,o,s)}},nw=(r,l,o,s)=>{if(typeof r=="string"){aw(r,l,o);return}if(typeof r=="function"){lw(r,l,o,s);return}ow(r,l,o,s)},aw=(r,l,o)=>{let s=r===""?l:x0(l,r);s.classGroupId=o},lw=(r,l,o,s)=>{if(iw(r)){Vd(r(s),l,o,s);return}l.validators===null&&(l.validators=[]),l.validators.push(Jk(o,r))},ow=(r,l,o,s)=>{let c=Object.entries(r),d=c.length;for(let f=0;f<d;f++){let[h,m]=c[f];Vd(m,x0(l,h),o,s)}},x0=(r,l)=>{let o=r,s=l.split("-"),c=s.length;for(let d=0;d<c;d++){let f=s[d],h=o.nextPart.get(f);h||(h=k0(),o.nextPart.set(f,h)),o=h}return o},iw=r=>"isThemeGetter"in r&&r.isThemeGetter===!0,sw=r=>{if(r<1)return{get:()=>{},set:()=>{}};let l=0,o=Object.create(null),s=Object.create(null),c=(d,f)=>{o[d]=f,l++,l>r&&(l=0,s=o,o=Object.create(null))};return{get(d){let f=o[d];if(f!==void 0)return f;if((f=s[d])!==void 0)return c(d,f),f},set(d,f){d in o?o[d]=f:c(d,f)}}},uw=[],ug=(r,l,o,s,c)=>({modifiers:r,hasImportantModifier:l,baseClassName:o,maybePostfixModifierPosition:s,isExternal:c}),cw=r=>{let{prefix:l,experimentalParseClassName:o}=r,s=c=>{let d=[],f=0,h=0,m=0,b,v=c.length;for(let w=0;w<v;w++){let C=c[w];if(f===0&&h===0){if(C===":"){d.push(c.slice(m,w)),m=w+1;continue}if(C==="/"){b=w;continue}}C==="["?f++:C==="]"?f--:C==="("?h++:C===")"&&h--}let k=d.length===0?c:c.slice(m),y=k,A=!1;k.endsWith("!")?(y=k.slice(0,-1),A=!0):k.startsWith("!")&&(y=k.slice(1),A=!0);let $=b&&b>m?b-m:void 0;return ug(d,A,y,$)};if(l){let c=l+":",d=s;s=f=>f.startsWith(c)?d(f.slice(c.length)):ug(uw,!1,f,void 0,!0)}if(o){let c=s;s=d=>o({className:d,parseClassName:c})}return s},dw=r=>{let l=new Map;return r.orderSensitiveModifiers.forEach((o,s)=>{l.set(o,1e6+s)}),o=>{let s=[],c=[];for(let d=0;d<o.length;d++){let f=o[d],h=f[0]==="[",m=l.has(f);h||m?(c.length>0&&(c.sort(),s.push(...c),c=[]),s.push(f)):c.push(f)}return c.length>0&&(c.sort(),s.push(...c)),s}},fw=r=>({cache:sw(r.cacheSize),parseClassName:cw(r),sortModifiers:dw(r),...Zk(r)}),pw=/\s+/,hw=(r,l)=>{let{parseClassName:o,getClassGroupId:s,getConflictingClassGroupIds:c,sortModifiers:d}=l,f=[],h=r.trim().split(pw),m="";for(let b=h.length-1;b>=0;b-=1){let v=h[b],{isExternal:k,modifiers:y,hasImportantModifier:A,baseClassName:$,maybePostfixModifierPosition:w}=o(v);if(k){m=v+(m.length>0?" "+m:m);continue}let C=!!w,D=s(C?$.substring(0,w):$);if(!D){if(!C){m=v+(m.length>0?" "+m:m);continue}if(D=s($),!D){m=v+(m.length>0?" "+m:m);continue}C=!1}let P=y.length===0?"":y.length===1?y[0]:d(y).join(":"),W=A?P+"!":P,Q=W+D;if(f.indexOf(Q)>-1)continue;f.push(Q);let re=c(D,C);for(let Z=0;Z<re.length;++Z){let ee=re[Z];f.push(W+ee)}m=v+(m.length>0?" "+m:m)}return m},mw=(...r)=>{let l=0,o,s,c="";for(;l<r.length;)(o=r[l++])&&(s=E0(o))&&(c&&(c+=" "),c+=s);return c},E0=r=>{if(typeof r=="string")return r;let l,o="";for(let s=0;s<r.length;s++)r[s]&&(l=E0(r[s]))&&(o&&(o+=" "),o+=l);return o},gw=(r,...l)=>{let o,s,c,d,f=m=>{let b=l.reduce((v,k)=>k(v),r());return o=fw(b),s=o.cache.get,c=o.cache.set,d=h,h(m)},h=m=>{let b=s(m);if(b)return b;let v=hw(m,o);return c(m,v),v};return d=f,(...m)=>d(mw(...m))},vw=[],St=r=>{let l=o=>o[r]||vw;return l.isThemeGetter=!0,l},C0=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,S0=/^\((?:(\w[\w-]*):)?(.+)\)$/i,bw=/^\d+\/\d+$/,yw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,kw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,ww=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,xw=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,Ew=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,Sl=r=>bw.test(r),Re=r=>!!r&&!Number.isNaN(Number(r)),Gn=r=>!!r&&Number.isInteger(Number(r)),cd=r=>r.endsWith("%")&&Re(r.slice(0,-1)),mn=r=>yw.test(r),Cw=()=>!0,Sw=r=>kw.test(r)&&!ww.test(r),F0=()=>!1,Fw=r=>xw.test(r),Dw=r=>Ew.test(r),Aw=r=>!oe(r)&&!ie(r),Bw=r=>Ml(r,B0,F0),oe=r=>C0.test(r),Sa=r=>Ml(r,_0,Sw),dd=r=>Ml(r,Ow,Re),cg=r=>Ml(r,D0,F0),_w=r=>Ml(r,A0,Dw),ws=r=>Ml(r,N0,Fw),ie=r=>S0.test(r),Uo=r=>$l(r,_0),Nw=r=>$l(r,Tw),dg=r=>$l(r,D0),Rw=r=>$l(r,B0),jw=r=>$l(r,A0),xs=r=>$l(r,N0,!0),Ml=(r,l,o)=>{let s=C0.exec(r);return s?s[1]?l(s[1]):o(s[2]):!1},$l=(r,l,o=!1)=>{let s=S0.exec(r);return s?s[1]?l(s[1]):o:!1},D0=r=>r==="position"||r==="percentage",A0=r=>r==="image"||r==="url",B0=r=>r==="length"||r==="size"||r==="bg-size",_0=r=>r==="length",Ow=r=>r==="number",Tw=r=>r==="family-name",N0=r=>r==="shadow",zw=()=>{let r=St("color"),l=St("font"),o=St("text"),s=St("font-weight"),c=St("tracking"),d=St("leading"),f=St("breakpoint"),h=St("container"),m=St("spacing"),b=St("radius"),v=St("shadow"),k=St("inset-shadow"),y=St("text-shadow"),A=St("drop-shadow"),$=St("blur"),w=St("perspective"),C=St("aspect"),D=St("ease"),P=St("animate"),W=()=>["auto","avoid","all","avoid-page","page","left","right","column"],Q=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],re=()=>[...Q(),ie,oe],Z=()=>["auto","hidden","clip","visible","scroll"],ee=()=>["auto","contain","none"],q=()=>[ie,oe,m],de=()=>[Sl,"full","auto",...q()],ke=()=>[Gn,"none","subgrid",ie,oe],je=()=>["auto",{span:["full",Gn,ie,oe]},Gn,ie,oe],Be=()=>[Gn,"auto",ie,oe],J=()=>["auto","min","max","fr",ie,oe],fe=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],G=()=>["start","end","center","stretch","center-safe","end-safe"],I=()=>["auto",...q()],z=()=>[Sl,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...q()],R=()=>[r,ie,oe],ve=()=>[...Q(),dg,cg,{position:[ie,oe]}],ce=()=>["no-repeat",{repeat:["","x","y","space","round"]}],pe=()=>["auto","cover","contain",Rw,Bw,{size:[ie,oe]}],E=()=>[cd,Uo,Sa],O=()=>["","none","full",b,ie,oe],H=()=>["",Re,Uo,Sa],te=()=>["solid","dashed","dotted","double"],X=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],Y=()=>[Re,cd,dg,cg],be=()=>["","none",$,ie,oe],We=()=>["none",Re,ie,oe],Ce=()=>["none",Re,ie,oe],Dt=()=>[Re,ie,oe],Oe=()=>[Sl,"full",...q()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[mn],breakpoint:[mn],color:[Cw],container:[mn],"drop-shadow":[mn],ease:["in","out","in-out"],font:[Aw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[mn],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[mn],shadow:[mn],spacing:["px",Re],text:[mn],"text-shadow":[mn],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",Sl,oe,ie,C]}],container:["container"],columns:[{columns:[Re,oe,ie,h]}],"break-after":[{"break-after":W()}],"break-before":[{"break-before":W()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:re()}],overflow:[{overflow:Z()}],"overflow-x":[{"overflow-x":Z()}],"overflow-y":[{"overflow-y":Z()}],overscroll:[{overscroll:ee()}],"overscroll-x":[{"overscroll-x":ee()}],"overscroll-y":[{"overscroll-y":ee()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:de()}],"inset-x":[{"inset-x":de()}],"inset-y":[{"inset-y":de()}],start:[{start:de()}],end:[{end:de()}],top:[{top:de()}],right:[{right:de()}],bottom:[{bottom:de()}],left:[{left:de()}],visibility:["visible","invisible","collapse"],z:[{z:[Gn,"auto",ie,oe]}],basis:[{basis:[Sl,"full","auto",h,...q()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[Re,Sl,"auto","initial","none",oe]}],grow:[{grow:["",Re,ie,oe]}],shrink:[{shrink:["",Re,ie,oe]}],order:[{order:[Gn,"first","last","none",ie,oe]}],"grid-cols":[{"grid-cols":ke()}],"col-start-end":[{col:je()}],"col-start":[{"col-start":Be()}],"col-end":[{"col-end":Be()}],"grid-rows":[{"grid-rows":ke()}],"row-start-end":[{row:je()}],"row-start":[{"row-start":Be()}],"row-end":[{"row-end":Be()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":J()}],"auto-rows":[{"auto-rows":J()}],gap:[{gap:q()}],"gap-x":[{"gap-x":q()}],"gap-y":[{"gap-y":q()}],"justify-content":[{justify:[...fe(),"normal"]}],"justify-items":[{"justify-items":[...G(),"normal"]}],"justify-self":[{"justify-self":["auto",...G()]}],"align-content":[{content:["normal",...fe()]}],"align-items":[{items:[...G(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...G(),{baseline:["","last"]}]}],"place-content":[{"place-content":fe()}],"place-items":[{"place-items":[...G(),"baseline"]}],"place-self":[{"place-self":["auto",...G()]}],p:[{p:q()}],px:[{px:q()}],py:[{py:q()}],ps:[{ps:q()}],pe:[{pe:q()}],pt:[{pt:q()}],pr:[{pr:q()}],pb:[{pb:q()}],pl:[{pl:q()}],m:[{m:I()}],mx:[{mx:I()}],my:[{my:I()}],ms:[{ms:I()}],me:[{me:I()}],mt:[{mt:I()}],mr:[{mr:I()}],mb:[{mb:I()}],ml:[{ml:I()}],"space-x":[{"space-x":q()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":q()}],"space-y-reverse":["space-y-reverse"],size:[{size:z()}],w:[{w:[h,"screen",...z()]}],"min-w":[{"min-w":[h,"screen","none",...z()]}],"max-w":[{"max-w":[h,"screen","none","prose",{screen:[f]},...z()]}],h:[{h:["screen","lh",...z()]}],"min-h":[{"min-h":["screen","lh","none",...z()]}],"max-h":[{"max-h":["screen","lh",...z()]}],"font-size":[{text:["base",o,Uo,Sa]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[s,ie,dd]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",cd,oe]}],"font-family":[{font:[Nw,oe,l]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[c,ie,oe]}],"line-clamp":[{"line-clamp":[Re,"none",ie,dd]}],leading:[{leading:[d,...q()]}],"list-image":[{"list-image":["none",ie,oe]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",ie,oe]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:R()}],"text-color":[{text:R()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...te(),"wavy"]}],"text-decoration-thickness":[{decoration:[Re,"from-font","auto",ie,Sa]}],"text-decoration-color":[{decoration:R()}],"underline-offset":[{"underline-offset":[Re,"auto",ie,oe]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:q()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",ie,oe]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",ie,oe]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:ve()}],"bg-repeat":[{bg:ce()}],"bg-size":[{bg:pe()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},Gn,ie,oe],radial:["",ie,oe],conic:[Gn,ie,oe]},jw,_w]}],"bg-color":[{bg:R()}],"gradient-from-pos":[{from:E()}],"gradient-via-pos":[{via:E()}],"gradient-to-pos":[{to:E()}],"gradient-from":[{from:R()}],"gradient-via":[{via:R()}],"gradient-to":[{to:R()}],rounded:[{rounded:O()}],"rounded-s":[{"rounded-s":O()}],"rounded-e":[{"rounded-e":O()}],"rounded-t":[{"rounded-t":O()}],"rounded-r":[{"rounded-r":O()}],"rounded-b":[{"rounded-b":O()}],"rounded-l":[{"rounded-l":O()}],"rounded-ss":[{"rounded-ss":O()}],"rounded-se":[{"rounded-se":O()}],"rounded-ee":[{"rounded-ee":O()}],"rounded-es":[{"rounded-es":O()}],"rounded-tl":[{"rounded-tl":O()}],"rounded-tr":[{"rounded-tr":O()}],"rounded-br":[{"rounded-br":O()}],"rounded-bl":[{"rounded-bl":O()}],"border-w":[{border:H()}],"border-w-x":[{"border-x":H()}],"border-w-y":[{"border-y":H()}],"border-w-s":[{"border-s":H()}],"border-w-e":[{"border-e":H()}],"border-w-t":[{"border-t":H()}],"border-w-r":[{"border-r":H()}],"border-w-b":[{"border-b":H()}],"border-w-l":[{"border-l":H()}],"divide-x":[{"divide-x":H()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":H()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...te(),"hidden","none"]}],"divide-style":[{divide:[...te(),"hidden","none"]}],"border-color":[{border:R()}],"border-color-x":[{"border-x":R()}],"border-color-y":[{"border-y":R()}],"border-color-s":[{"border-s":R()}],"border-color-e":[{"border-e":R()}],"border-color-t":[{"border-t":R()}],"border-color-r":[{"border-r":R()}],"border-color-b":[{"border-b":R()}],"border-color-l":[{"border-l":R()}],"divide-color":[{divide:R()}],"outline-style":[{outline:[...te(),"none","hidden"]}],"outline-offset":[{"outline-offset":[Re,ie,oe]}],"outline-w":[{outline:["",Re,Uo,Sa]}],"outline-color":[{outline:R()}],shadow:[{shadow:["","none",v,xs,ws]}],"shadow-color":[{shadow:R()}],"inset-shadow":[{"inset-shadow":["none",k,xs,ws]}],"inset-shadow-color":[{"inset-shadow":R()}],"ring-w":[{ring:H()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:R()}],"ring-offset-w":[{"ring-offset":[Re,Sa]}],"ring-offset-color":[{"ring-offset":R()}],"inset-ring-w":[{"inset-ring":H()}],"inset-ring-color":[{"inset-ring":R()}],"text-shadow":[{"text-shadow":["none",y,xs,ws]}],"text-shadow-color":[{"text-shadow":R()}],opacity:[{opacity:[Re,ie,oe]}],"mix-blend":[{"mix-blend":[...X(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":X()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[Re]}],"mask-image-linear-from-pos":[{"mask-linear-from":Y()}],"mask-image-linear-to-pos":[{"mask-linear-to":Y()}],"mask-image-linear-from-color":[{"mask-linear-from":R()}],"mask-image-linear-to-color":[{"mask-linear-to":R()}],"mask-image-t-from-pos":[{"mask-t-from":Y()}],"mask-image-t-to-pos":[{"mask-t-to":Y()}],"mask-image-t-from-color":[{"mask-t-from":R()}],"mask-image-t-to-color":[{"mask-t-to":R()}],"mask-image-r-from-pos":[{"mask-r-from":Y()}],"mask-image-r-to-pos":[{"mask-r-to":Y()}],"mask-image-r-from-color":[{"mask-r-from":R()}],"mask-image-r-to-color":[{"mask-r-to":R()}],"mask-image-b-from-pos":[{"mask-b-from":Y()}],"mask-image-b-to-pos":[{"mask-b-to":Y()}],"mask-image-b-from-color":[{"mask-b-from":R()}],"mask-image-b-to-color":[{"mask-b-to":R()}],"mask-image-l-from-pos":[{"mask-l-from":Y()}],"mask-image-l-to-pos":[{"mask-l-to":Y()}],"mask-image-l-from-color":[{"mask-l-from":R()}],"mask-image-l-to-color":[{"mask-l-to":R()}],"mask-image-x-from-pos":[{"mask-x-from":Y()}],"mask-image-x-to-pos":[{"mask-x-to":Y()}],"mask-image-x-from-color":[{"mask-x-from":R()}],"mask-image-x-to-color":[{"mask-x-to":R()}],"mask-image-y-from-pos":[{"mask-y-from":Y()}],"mask-image-y-to-pos":[{"mask-y-to":Y()}],"mask-image-y-from-color":[{"mask-y-from":R()}],"mask-image-y-to-color":[{"mask-y-to":R()}],"mask-image-radial":[{"mask-radial":[ie,oe]}],"mask-image-radial-from-pos":[{"mask-radial-from":Y()}],"mask-image-radial-to-pos":[{"mask-radial-to":Y()}],"mask-image-radial-from-color":[{"mask-radial-from":R()}],"mask-image-radial-to-color":[{"mask-radial-to":R()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":Q()}],"mask-image-conic-pos":[{"mask-conic":[Re]}],"mask-image-conic-from-pos":[{"mask-conic-from":Y()}],"mask-image-conic-to-pos":[{"mask-conic-to":Y()}],"mask-image-conic-from-color":[{"mask-conic-from":R()}],"mask-image-conic-to-color":[{"mask-conic-to":R()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:ve()}],"mask-repeat":[{mask:ce()}],"mask-size":[{mask:pe()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",ie,oe]}],filter:[{filter:["","none",ie,oe]}],blur:[{blur:be()}],brightness:[{brightness:[Re,ie,oe]}],contrast:[{contrast:[Re,ie,oe]}],"drop-shadow":[{"drop-shadow":["","none",A,xs,ws]}],"drop-shadow-color":[{"drop-shadow":R()}],grayscale:[{grayscale:["",Re,ie,oe]}],"hue-rotate":[{"hue-rotate":[Re,ie,oe]}],invert:[{invert:["",Re,ie,oe]}],saturate:[{saturate:[Re,ie,oe]}],sepia:[{sepia:["",Re,ie,oe]}],"backdrop-filter":[{"backdrop-filter":["","none",ie,oe]}],"backdrop-blur":[{"backdrop-blur":be()}],"backdrop-brightness":[{"backdrop-brightness":[Re,ie,oe]}],"backdrop-contrast":[{"backdrop-contrast":[Re,ie,oe]}],"backdrop-grayscale":[{"backdrop-grayscale":["",Re,ie,oe]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[Re,ie,oe]}],"backdrop-invert":[{"backdrop-invert":["",Re,ie,oe]}],"backdrop-opacity":[{"backdrop-opacity":[Re,ie,oe]}],"backdrop-saturate":[{"backdrop-saturate":[Re,ie,oe]}],"backdrop-sepia":[{"backdrop-sepia":["",Re,ie,oe]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":q()}],"border-spacing-x":[{"border-spacing-x":q()}],"border-spacing-y":[{"border-spacing-y":q()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",ie,oe]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[Re,"initial",ie,oe]}],ease:[{ease:["linear","initial",D,ie,oe]}],delay:[{delay:[Re,ie,oe]}],animate:[{animate:["none",P,ie,oe]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[w,ie,oe]}],"perspective-origin":[{"perspective-origin":re()}],rotate:[{rotate:We()}],"rotate-x":[{"rotate-x":We()}],"rotate-y":[{"rotate-y":We()}],"rotate-z":[{"rotate-z":We()}],scale:[{scale:Ce()}],"scale-x":[{"scale-x":Ce()}],"scale-y":[{"scale-y":Ce()}],"scale-z":[{"scale-z":Ce()}],"scale-3d":["scale-3d"],skew:[{skew:Dt()}],"skew-x":[{"skew-x":Dt()}],"skew-y":[{"skew-y":Dt()}],transform:[{transform:[ie,oe,"","none","gpu","cpu"]}],"transform-origin":[{origin:re()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Oe()}],"translate-x":[{"translate-x":Oe()}],"translate-y":[{"translate-y":Oe()}],"translate-z":[{"translate-z":Oe()}],"translate-none":["translate-none"],accent:[{accent:R()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:R()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",ie,oe]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":q()}],"scroll-mx":[{"scroll-mx":q()}],"scroll-my":[{"scroll-my":q()}],"scroll-ms":[{"scroll-ms":q()}],"scroll-me":[{"scroll-me":q()}],"scroll-mt":[{"scroll-mt":q()}],"scroll-mr":[{"scroll-mr":q()}],"scroll-mb":[{"scroll-mb":q()}],"scroll-ml":[{"scroll-ml":q()}],"scroll-p":[{"scroll-p":q()}],"scroll-px":[{"scroll-px":q()}],"scroll-py":[{"scroll-py":q()}],"scroll-ps":[{"scroll-ps":q()}],"scroll-pe":[{"scroll-pe":q()}],"scroll-pt":[{"scroll-pt":q()}],"scroll-pr":[{"scroll-pr":q()}],"scroll-pb":[{"scroll-pb":q()}],"scroll-pl":[{"scroll-pl":q()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",ie,oe]}],fill:[{fill:["none",...R()]}],"stroke-w":[{stroke:[Re,Uo,Sa,dd]}],stroke:[{stroke:["none",...R()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}},Pw=gw(zw);function Kt(...r){return Pw(Gk(r))}var Lw=ne(st(),1),Iw=b0("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Ue({className:r,variant:l,size:o,asChild:s=!1,...c}){return(0,Lw.jsx)(s?g0:"button",{"data-slot":"button",className:Kt(Iw({variant:l,size:o,className:r})),...c})}var Mw=ne(st(),1);function Pl({className:r,type:l,...o}){return(0,Mw.jsx)("input",{type:l,"data-slot":"input",className:Kt("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",r),...o})}function R0(r,l){return function(){return r.apply(l,arguments)}}var{toString:$w}=Object.prototype,{getPrototypeOf:Ll}=Object,{iterator:Yo,toStringTag:j0}=Symbol,Ps=(({hasOwnProperty:r})=>(l,o)=>r.call(l,o))(Object.prototype),Qo=(r,l)=>{let o=r,s=[];for(;o!=null&&o!==Object.prototype;){if(s.indexOf(o)!==-1)return!1;if(s.push(o),Ps(o,l))return!0;o=Ll(o)}return!1},Uw=(r,l)=>r!=null&&Qo(r,l)?r[l]:void 0,Wd=(r=>l=>{let o=$w.call(l);return r[o]||(r[o]=o.slice(8,-1).toLowerCase())})(Object.create(null)),Ar=r=>(r=r.toLowerCase(),l=>Wd(l)===r),Qs=r=>l=>typeof l===r,{isArray:Ba}=Array,_a=Qs("undefined");function Ul(r){return r!==null&&!_a(r)&&r.constructor!==null&&!_a(r.constructor)&&lr(r.constructor.isBuffer)&&r.constructor.isBuffer(r)}var O0=Ar("ArrayBuffer");function qw(r){let l;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?l=ArrayBuffer.isView(r):l=r&&r.buffer&&O0(r.buffer),l}var Hw=Qs("string"),lr=Qs("function"),T0=Qs("number"),ql=r=>r!==null&&typeof r=="object",Vw=r=>r===!0||r===!1,As=r=>{if(!ql(r))return!1;let l=Ll(r);return(l===null||l===Object.prototype||Ll(l)===null)&&!Qo(r,j0)&&!Qo(r,Yo)},Ww=r=>{if(!ql(r)||Ul(r))return!1;try{return Object.keys(r).length===0&&Object.getPrototypeOf(r)===Object.prototype}catch{return!1}},Kw=Ar("Date"),Qw=Ar("File"),Gw=r=>!!(r&&typeof r.uri<"u"),Xw=r=>r&&typeof r.getParts<"u",Jw=Ar("Blob"),Yw=Ar("FileList"),Zw=Ar("Set"),e1=r=>ql(r)&&lr(r.pipe);function t1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var fg=t1(),pg=typeof fg.FormData<"u"?fg.FormData:void 0,r1=r=>{if(!r)return!1;if(pg&&r instanceof pg)return!0;let l=Ll(r);if(!l||l===Object.prototype||!lr(r.append))return!1;let o=Wd(r);return o==="formdata"||o==="object"&&lr(r.toString)&&r.toString()==="[object FormData]"},n1=Ar("URLSearchParams"),[a1,l1,o1,i1]=["ReadableStream","Request","Response","Headers"].map(Ar),s1=r=>r.trim?r.trim():r.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Zo(r,l,{allOwnKeys:o=!1}={}){if(r===null||typeof r>"u")return;let s,c;if(typeof r!="object"&&(r=[r]),Ba(r))for(s=0,c=r.length;s<c;s++)l.call(null,r[s],s,r);else{if(Ul(r))return;let d=o?Object.getOwnPropertyNames(r):Object.keys(r),f=d.length,h;for(s=0;s<f;s++)h=d[s],l.call(null,r[h],h,r)}}function z0(r,l){if(Ul(r))return null;l=l.toLowerCase();let o=Object.keys(r),s=o.length,c;for(;s-- >0;)if(c=o[s],l===c.toLowerCase())return c;return null}var Da=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,P0=r=>!_a(r)&&r!==Da;function Rd(...r){let{caseless:l,skipUndefined:o}=P0(this)&&this||{},s={},c=(d,f)=>{if(f==="__proto__"||f==="constructor"||f==="prototype")return;let h=l&&typeof f=="string"&&z0(s,f)||f,m=Ps(s,h)?s[h]:void 0;As(m)&&As(d)?s[h]=Rd(m,d):As(d)?s[h]=Rd({},d):Ba(d)?s[h]=d.slice():(!o||!_a(d))&&(s[h]=d)};for(let d=0,f=r.length;d<f;d++){let h=r[d];if(!h||Ul(h)||(Zo(h,c),typeof h!="object"||Ba(h)))continue;let m=Object.getOwnPropertySymbols(h);for(let b=0;b<m.length;b++){let v=m[b];k1.call(h,v)&&c(h[v],v)}}return s}var u1=(r,l,o,{allOwnKeys:s}={})=>(Zo(l,(c,d)=>{o&&lr(c)?Object.defineProperty(r,d,{__proto__:null,value:R0(c,o),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(r,d,{__proto__:null,value:c,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:s}),r),c1=r=>(r.charCodeAt(0)===65279&&(r=r.slice(1)),r),d1=(r,l,o,s)=>{r.prototype=Object.create(l.prototype,s),Object.defineProperty(r.prototype,"constructor",{__proto__:null,value:r,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(r,"super",{__proto__:null,value:l.prototype}),o&&Object.assign(r.prototype,o)},f1=(r,l,o,s)=>{let c,d,f,h={};if(l=l||{},r==null)return l;do{for(c=Object.getOwnPropertyNames(r),d=c.length;d-- >0;)f=c[d],(!s||s(f,r,l))&&!h[f]&&(l[f]=r[f],h[f]=!0);r=o!==!1&&Ll(r)}while(r&&(!o||o(r,l))&&r!==Object.prototype);return l},p1=(r,l,o)=>{r=String(r),(o===void 0||o>r.length)&&(o=r.length),o-=l.length;let s=r.indexOf(l,o);return s!==-1&&s===o},h1=r=>{if(!r)return null;if(Ba(r))return r;let l=r.length;if(!T0(l))return null;let o=new Array(l);for(;l-- >0;)o[l]=r[l];return o},m1=(r=>l=>r&&l instanceof r)(typeof Uint8Array<"u"&&Ll(Uint8Array)),g1=(r,l)=>{let o=(r&&r[Yo]).call(r),s;for(;(s=o.next())&&!s.done;){let c=s.value;l.call(r,c[0],c[1])}},v1=(r,l)=>{let o,s=[];for(;(o=r.exec(l))!==null;)s.push(o);return s},b1=Ar("HTMLFormElement"),y1=r=>r.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(l,o,s){return o.toUpperCase()+s}),{propertyIsEnumerable:k1}=Object.prototype,w1=Ar("RegExp"),L0=(r,l)=>{let o=Object.getOwnPropertyDescriptors(r),s={};Zo(o,(c,d)=>{let f;(f=l(c,d,r))!==!1&&(s[d]=f||c)}),Object.defineProperties(r,s)},x1=r=>{L0(r,(l,o)=>{if(lr(r)&&["arguments","caller","callee"].includes(o))return!1;let s=r[o];if(lr(s)){if(l.enumerable=!1,"writable"in l){l.writable=!1;return}l.set||(l.set=()=>{throw Error("Can not rewrite read-only method '"+o+"'")})}})},E1=(r,l)=>{let o={},s=c=>{c.forEach(d=>{o[d]=!0})};return Ba(r)?s(r):s(String(r).split(l)),o},C1=()=>{},S1=(r,l)=>r!=null&&Number.isFinite(r=+r)?r:l;function F1(r){return!!(r&&lr(r.append)&&r[j0]==="FormData"&&r[Yo])}var D1=r=>{let l=new WeakSet,o=s=>{if(ql(s)){if(l.has(s))return;if(Ul(s))return s;if(!("toJSON"in s)){l.add(s);let c;if(Zw(s)){c=[];for(let d of s){let f=o(d);!_a(f)&&c.push(f)}}else c=Ba(s)?[]:{},Zo(s,(d,f)=>{let h=o(d);!_a(h)&&(c[f]=h)});return l.delete(s),c}}return s};return o(r)},A1=Ar("AsyncFunction"),B1=r=>r&&(ql(r)||lr(r))&&lr(r.then)&&lr(r.catch),I0=((r,l)=>r?setImmediate:l?((o,s)=>(Da.addEventListener("message",({source:c,data:d})=>{c===Da&&d===o&&s.length&&s.shift()()},!1),c=>{s.push(c),Da.postMessage(o,"*")}))(`axios@${Math.random()}`,[]):o=>setTimeout(o))(typeof setImmediate=="function",lr(Da.postMessage)),_1=typeof queueMicrotask<"u"?queueMicrotask.bind(Da):typeof process<"u"&&process.nextTick||I0,M0=r=>r!=null&&lr(r[Yo]),N1=r=>r!=null&&Qo(r,Yo)&&M0(r),F={isArray:Ba,isArrayBuffer:O0,isBuffer:Ul,isFormData:r1,isArrayBufferView:qw,isString:Hw,isNumber:T0,isBoolean:Vw,isObject:ql,isPlainObject:As,isEmptyObject:Ww,isReadableStream:a1,isRequest:l1,isResponse:o1,isHeaders:i1,isUndefined:_a,isDate:Kw,isFile:Qw,isReactNativeBlob:Gw,isReactNative:Xw,isBlob:Jw,isRegExp:w1,isFunction:lr,isStream:e1,isURLSearchParams:n1,isTypedArray:m1,isFileList:Yw,forEach:Zo,merge:Rd,extend:u1,trim:s1,stripBOM:c1,inherits:d1,toFlatObject:f1,kindOf:Wd,kindOfTest:Ar,endsWith:p1,toArray:h1,forEachEntry:g1,matchAll:v1,isHTMLForm:b1,hasOwnProperty:Ps,hasOwnProp:Ps,hasOwnInPrototypeChain:Qo,getSafeProp:Uw,reduceDescriptors:L0,freezeMethods:x1,toObjectSet:E1,toCamelCase:y1,noop:C1,toFiniteNumber:S1,findKey:z0,global:Da,isContextDefined:P0,isSpecCompliantForm:F1,toJSONObject:D1,isAsyncFn:A1,isThenable:B1,setImmediate:I0,asap:_1,isIterable:M0,isSafeIterable:N1},R1=F.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),j1=r=>{let l={},o,s,c;return r&&r.split(`
`).forEach(function(d){c=d.indexOf(":"),o=d.substring(0,c).trim().toLowerCase(),s=d.substring(c+1).trim();let f=F.hasOwnProp(l,o);!o||f&&F.hasOwnProp(R1,o)||(o==="set-cookie"?f?l[o].push(s):l[o]=[s]:l[o]=f?l[o]+", "+s:s)}),l};function O1(r){let l=0,o=r.length;for(;l<o;){let s=r.charCodeAt(l);if(s!==9&&s!==32)break;l+=1}for(;o>l;){let s=r.charCodeAt(o-1);if(s!==9&&s!==32)break;o-=1}return l===0&&o===r.length?r:r.slice(l,o)}var T1=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),z1=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function Kd(r,l){return F.isArray(r)?r.map(o=>Kd(o,l)):O1(String(r).replace(l,""))}var P1=r=>Kd(r,T1),L1=r=>Kd(r,z1);function $0(r){let l=Object.create(null);return F.forEach(r.toJSON(),(o,s)=>{l[s]=L1(o)}),l}var hg=Symbol("internals");function qo(r){return r&&String(r).trim().toLowerCase()}function Bs(r){return r===!1||r==null?r:F.isArray(r)?r.map(Bs):P1(String(r))}function I1(r){let l=Object.create(null),o=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,s;for(;s=o.exec(r);)l[s[1]]=s[2];return l}var M1=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function fd(r){let l=0,o=r.length;for(;l<o;){let s=r.charCodeAt(l);if(s!==9&&s!==32)break;l+=1}for(;o>l;){let s=r.charCodeAt(o-1);if(s!==9&&s!==32)break;o-=1}return l===0&&o===r.length?r:r.slice(l,o)}function $1(r){let l=r.length-1;if(l<1||r.charCodeAt(0)!==34||r.charCodeAt(l)!==34)return r;let o="";for(let s=1;s<l;s++){let c=r.charCodeAt(s);if(c===34||c===92&&(s+=1,s>=l))return r;o+=r[s]}return o}function U1(r){let l=Object.create(null),o=String(r),s=0,c=!1,d=!1;function f(h){let m=fd(o.slice(s,h)),b=m.indexOf("=");if(b<1)return;let v=fd(m.slice(0,b));if(!M1.test(v))return;let k=v.toLowerCase();if(k==="__proto__"||k==="constructor"||k==="prototype")return;let y=fd(m.slice(b+1));l[k]=$1(y)}for(let h=0;h<o.length;h++){let m=o.charCodeAt(h);c?d?d=!1:m===92?d=!0:m===34&&(c=!1):m===34?c=!0:(m===44||m===59)&&(f(h),s=h+1)}return f(o.length),l}var q1=r=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(r.trim());function pd(r,l,o,s,c){if(F.isFunction(s))return s.call(this,l,o);if(c&&(l=o),!!F.isString(l)){if(F.isString(s))return l.indexOf(s)!==-1;if(F.isRegExp(s))return s.test(l)}}function H1(r){return r.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(l,o,s)=>o.toUpperCase()+s)}function V1(r,l){let o=F.toCamelCase(" "+l);["get","set","has"].forEach(s=>{Object.defineProperty(r,s+o,{__proto__:null,value:function(c,d,f){return this[s].call(this,l,c,d,f)},configurable:!0})})}var Gs=class{constructor(r){r&&this.set(r)}set(r,l,o){let s=this;function c(f,h,m){let b=qo(h);if(!b)return;let v=F.findKey(s,b);(!v||s[v]===void 0||m===!0||m===void 0&&s[v]!==!1)&&(s[v||h]=Bs(f))}let d=(f,h)=>F.forEach(f,(m,b)=>c(m,b,h));if(F.isPlainObject(r)||r instanceof this.constructor)d(r,l);else if(F.isString(r)&&(r=r.trim())&&!q1(r))d(j1(r),l);else if(F.isObject(r)&&F.isSafeIterable(r)){let f=Object.create(null),h,m;for(let b of r){if(!F.isArray(b))throw new TypeError("Object iterator must return a key-value pair");m=b[0],F.hasOwnProp(f,m)?(h=f[m],f[m]=F.isArray(h)?[...h,b[1]]:[h,b[1]]):f[m]=b[1]}d(f,l)}else r!=null&&c(l,r,o);return this}get(r,l){if(r=qo(r),r){let o=F.findKey(this,r);if(o){let s=this[o];if(!l)return s;if(l===!0)return I1(s);if(F.isFunction(l))return l.call(this,s,o);if(F.isRegExp(l))return l.exec(s);throw new TypeError("parser must be boolean|regexp|function")}}}has(r,l){if(r=qo(r),r){let o=F.findKey(this,r);return!!(o&&this[o]!==void 0&&(!l||pd(this,this[o],o,l)))}return!1}delete(r,l){let o=this,s=!1;function c(d){if(d=qo(d),d){let f=F.findKey(o,d);f&&(!l||pd(o,o[f],f,l))&&(delete o[f],s=!0)}}return F.isArray(r)?r.forEach(c):c(r),s}clear(r){let l=Object.keys(this),o=l.length,s=!1;for(;o--;){let c=l[o];(!r||pd(this,this[c],c,r,!0))&&(delete this[c],s=!0)}return s}normalize(r){let l=this,o={};return F.forEach(this,(s,c)=>{let d=F.findKey(o,c);if(d){l[d]=Bs(s),delete l[c];return}let f=r?H1(c):String(c).trim();f!==c&&delete l[c],l[f]=Bs(s),o[f]=!0}),this}concat(...r){return this.constructor.concat(this,...r)}toJSON(r){let l=Object.create(null);return F.forEach(this,(o,s)=>{o!=null&&o!==!1&&(l[s]=r&&F.isArray(o)?o.join(", "):o)}),l}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([r,l])=>r+": "+l).join(`
`)}getSetCookie(){let r=this.get("set-cookie");return F.isArray(r)?r:r==null||r===!1?[]:[r]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(r){return r instanceof this?r:new this(r)}static parseParameters(r){return U1(r)}static concat(r,...l){let o=new this(r);return l.forEach(s=>o.set(s)),o}static accessor(r){let l=(this[hg]=this[hg]={accessors:{}}).accessors,o=this.prototype;function s(c){let d=qo(c);l[d]||(V1(o,c),l[d]=!0)}return F.isArray(r)?r.forEach(s):s(r),this}};Gs.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);F.reduceDescriptors(Gs.prototype,({value:r},l)=>{let o=l[0].toUpperCase()+l.slice(1);return{get:()=>r,set(s){this[o]=s}}});F.freezeMethods(Gs);var vr=Gs,Ls="[REDACTED ****]";function W1(r){if(F.hasOwnProp(r,"toJSON"))return!0;let l=Object.getPrototypeOf(r);for(;l&&l!==Object.prototype;){if(F.hasOwnProp(l,"toJSON"))return!0;l=Object.getPrototypeOf(l)}return!1}function K1(r,l){let o=new Set(l.map(d=>String(d).toLowerCase())),s=[],c=d=>{if(d===null||typeof d!="object"||F.isBuffer(d))return d;if(s.indexOf(d)!==-1)return;d instanceof vr&&(d=d.toJSON()),s.push(d);let f;if(F.isArray(d))f=[],d.forEach((h,m)=>{let b=c(h);F.isUndefined(b)||(f[m]=b)});else{if(!F.isPlainObject(d)&&W1(d))return s.pop(),d;f=Object.create(null);for(let[h,m]of Object.entries(d)){let b=o.has(h.toLowerCase())?Ls:c(m);F.isUndefined(b)||(f[h]=b)}}return s.pop(),f};return c(r)}function mg(r){try{return String(r)}catch{return""}}function Q1(r){return r.errors.map(l=>{try{return l&&l.message?mg(l.message):mg(l)}catch{return""}}).filter(Boolean).join("; ")||r.name||"AggregateError"}var Qt=class U0 extends Error{static from(l,o,s,c,d,f){let h=l.message;!h&&F.isArray(l.errors)&&l.errors.length&&(h=Q1(l));let m=new U0(h,o||l.code,s,c,d);return Object.defineProperty(m,"cause",{__proto__:null,value:l,writable:!0,enumerable:!1,configurable:!0}),m.name=l.name,l.status!=null&&m.status==null&&(m.status=l.status),f&&Object.assign(m,f),m}constructor(l,o,s,c,d){super(l),Object.defineProperty(this,"message",{__proto__:null,value:l,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,o&&(this.code=o),s&&(this.config=s),c&&(this.request=c),d&&(this.response=d,this.status=d.status)}toJSON(){let l=this.config,o=l&&F.hasOwnProp(l,"redact")?l.redact:void 0,s=F.isArray(o)&&o.length>0?K1(l,o):F.toJSONObject(l);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:s,code:this.code,status:this.status}}};Qt.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";Qt.ERR_BAD_OPTION="ERR_BAD_OPTION";Qt.ECONNABORTED="ECONNABORTED";Qt.ETIMEDOUT="ETIMEDOUT";Qt.ECONNREFUSED="ECONNREFUSED";Qt.ERR_NETWORK="ERR_NETWORK";Qt.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";Qt.ERR_DEPRECATED="ERR_DEPRECATED";Qt.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";Qt.ERR_BAD_REQUEST="ERR_BAD_REQUEST";Qt.ERR_CANCELED="ERR_CANCELED";Qt.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";Qt.ERR_INVALID_URL="ERR_INVALID_URL";Qt.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var ue=Qt,G1=null,q0=100;function jd(r){return F.isPlainObject(r)||F.isArray(r)}function H0(r){return F.endsWith(r,"[]")?r.slice(0,-2):r}function hd(r,l,o){return r?r.concat(l).map(function(s,c){return s=H0(s),!o&&c?"["+s+"]":s}).join(o?".":""):l}function X1(r){return F.isArray(r)&&!r.some(jd)}var J1=F.toFlatObject(F,{},null,function(r){return/^is[A-Z]/.test(r)});function Y1(r,l,o){if(!F.isObject(r))throw new TypeError("target must be an object");l=l||new FormData,o=F.toFlatObject(o,{metaTokens:!0,dots:!1,indexes:!1},!1,function(D,P){return!F.isUndefined(P[D])});let s=o.metaTokens,c=o.visitor||$,d=o.dots,f=o.indexes,h=o.Blob||typeof Blob<"u"&&Blob,m=o.maxDepth===void 0?q0:o.maxDepth,b=h&&F.isSpecCompliantForm(l),v=[];if(!F.isFunction(c))throw new TypeError("visitor must be a function");function k(D){if(D===null)return"";if(F.isDate(D))return D.toISOString();if(F.isBoolean(D))return D.toString();if(!b&&F.isBlob(D))throw new ue("Blob is not supported. Use a Buffer instead.");if(F.isArrayBuffer(D)||F.isTypedArray(D)){if(b&&typeof h=="function")return new h([D]);throw new ue("Blob is not supported. Use a Buffer instead.",ue.ERR_NOT_SUPPORT)}return D}function y(D){if(D>m)throw new ue("Object is too deeply nested ("+D+" levels). Max depth: "+m,ue.ERR_FORM_DATA_DEPTH_EXCEEDED)}function A(D,P){if(m===1/0)return JSON.stringify(D);let W=[];return JSON.stringify(D,function(Q,re){if(!F.isObject(re))return re;for(;W.length&&W[W.length-1]!==this;)W.pop();return W.push(re),y(P+W.length-1),re})}function $(D,P,W){let Q=D;if(F.isReactNative(l)&&F.isReactNativeBlob(D))return l.append(hd(W,P,d),k(D)),!1;if(D&&!W&&typeof D=="object"){if(F.endsWith(P,"{}"))P=s?P:P.slice(0,-2),D=A(D,1);else if(F.isArray(D)&&X1(D)||(F.isFileList(D)||F.endsWith(P,"[]"))&&(Q=F.toArray(D)))return P=H0(P),Q.forEach(function(re,Z){!(F.isUndefined(re)||re===null)&&l.append(f===!0?hd([P],Z,d):f===null?P:P+"[]",k(re))}),!1}return jd(D)?!0:(l.append(hd(W,P,d),k(D)),!1)}let w=Object.assign(J1,{defaultVisitor:$,convertValue:k,isVisitable:jd});function C(D,P,W=0){if(!F.isUndefined(D)){if(y(W),v.indexOf(D)!==-1)throw new Error("Circular reference detected in "+P.join("."));v.push(D),F.forEach(D,function(Q,re){(!(F.isUndefined(Q)||Q===null)&&c.call(l,Q,F.isString(re)?re.trim():re,P,w))===!0&&C(Q,P?P.concat(re):[re],W+1)}),v.pop()}}if(!F.isObject(r))throw new TypeError("data must be an object");return C(r),l}var Xs=Y1;function gg(r){let l={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(r).replace(/[!'()~]|%20/g,function(o){return l[o]})}function V0(r,l){this._pairs=[],r&&Xs(r,this,l)}var W0=V0.prototype;W0.append=function(r,l){this._pairs.push([r,l])};W0.toString=function(r){let l=r?o=>r.call(this,o,gg):gg;return this._pairs.map(function(o){return l(o[0])+"="+l(o[1])},"").join("&")};var K0=V0;function Z1(r){return encodeURIComponent(r).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function Q0(r,l,o){if(!l)return r;r=r||"";let s=F.isFunction(o)?{serialize:o}:o,c=F.getSafeProp(s,"encode")||Z1,d=F.getSafeProp(s,"serialize"),f;if(d?f=d(l,s):f=F.isURLSearchParams(l)?l.toString():new K0(l,s).toString(c),f){let h=r.indexOf("#");h!==-1&&(r=r.slice(0,h)),r+=(r.indexOf("?")===-1?"?":"&")+f}return r}var e5=class{constructor(){this.handlers=[]}use(r,l,o){return this.handlers.push({fulfilled:r,rejected:l,synchronous:o?o.synchronous:!1,runWhen:o?o.runWhen:null}),this.handlers.length-1}eject(r){this.handlers[r]&&(this.handlers[r]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(r){F.forEach(this.handlers,function(l){l!==null&&r(l)})}},vg=e5,Qd={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0},t5=typeof URLSearchParams<"u"?URLSearchParams:K0,r5=typeof FormData<"u"?FormData:null,n5=typeof Blob<"u"?Blob:null,a5={isBrowser:!0,classes:{URLSearchParams:t5,FormData:r5,Blob:n5},protocols:["http","https","file","blob","url","data"]},G0={};yk(G0,{hasBrowserEnv:()=>Gd,hasStandardBrowserEnv:()=>l5,hasStandardBrowserWebWorkerEnv:()=>o5,navigator:()=>Od,origin:()=>i5});var Gd=typeof window<"u"&&typeof document<"u",Od=typeof navigator=="object"&&navigator||void 0,l5=Gd&&(!Od||["ReactNative","NativeScript","NS"].indexOf(Od.product)<0),o5=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",i5=Gd&&window.location.href||"http://localhost",$t={...G0,...a5};function s5(r,l){return Xs(r,new $t.classes.URLSearchParams,{visitor:function(o,s,c,d){return $t.isNode&&F.isBuffer(o)?(this.append(s,o.toString("base64")),!1):d.defaultVisitor.apply(this,arguments)},...l})}var bg=q0;function X0(r){if(r>bg)throw new ue("FormData field is too deeply nested ("+r+" levels). Max depth: "+bg,ue.ERR_FORM_DATA_DEPTH_EXCEEDED)}function u5(r){let l=[],o=/[^.[\]]+|\[([^.[\]]*)]/g,s;for(;(s=o.exec(r))!==null;)X0(l.length),l.push(s[0]==="[]"?"":s[1]||s[0]);return l}function c5(r){let l={},o=Object.keys(r),s,c=o.length,d;for(s=0;s<c;s++)d=o[s],l[d]=r[d];return l}function d5(r){function l(o,s,c,d){X0(d);let f=o[d++];if(f==="__proto__")return!0;let h=Number.isFinite(+f),m=d>=o.length;return f=!f&&F.isArray(c)?c.length:f,m?(F.hasOwnProp(c,f)?c[f]=F.isArray(c[f])?c[f].concat(s):[c[f],s]:c[f]=s,!h):((!F.hasOwnProp(c,f)||!F.isObject(c[f]))&&(c[f]=[]),l(o,s,c[f],d)&&F.isArray(c[f])&&(c[f]=c5(c[f])),!h)}if(F.isFormData(r)&&F.isFunction(r.entries)){let o={};return F.forEachEntry(r,(s,c)=>{l(u5(s),c,o,0)}),o}return null}var J0=d5,Fl=(r,l)=>r!=null&&F.hasOwnProp(r,l)?r[l]:void 0;function f5(r,l,o){if(F.isString(r))try{return(l||JSON.parse)(r),F.trim(r)}catch(s){if(s.name!=="SyntaxError")throw s}return(o||JSON.stringify)(r)}var Xd={transitional:Qd,adapter:["xhr","http","fetch"],transformRequest:[function(r,l){let o=l.getContentType()||"",s=o.indexOf("application/json")>-1,c=F.isObject(r);if(c&&F.isHTMLForm(r)&&(r=new FormData(r)),F.isFormData(r))return s?JSON.stringify(J0(r)):r;if(F.isArrayBuffer(r)||F.isBuffer(r)||F.isStream(r)||F.isFile(r)||F.isBlob(r)||F.isReadableStream(r))return r;if(F.isArrayBufferView(r))return r.buffer;if(F.isURLSearchParams(r))return l.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),r.toString();let d;if(c){let f=Fl(this,"formSerializer");if(o.indexOf("application/x-www-form-urlencoded")>-1)return s5(r,f).toString();if((d=F.isFileList(r))||o.indexOf("multipart/form-data")>-1){let h=Fl(this,"env"),m=h&&h.FormData;return Xs(d?{"files[]":r}:r,m&&new m,f)}}return c||s?(l.setContentType("application/json",!1),f5(r)):r}],transformResponse:[function(r){let l=Fl(this,"transitional")||Xd.transitional,o=l&&l.forcedJSONParsing,s=Fl(this,"responseType"),c=s==="json";if(F.isResponse(r)||F.isReadableStream(r))return r;if(r&&F.isString(r)&&(o&&!s||c)){let d=!(l&&l.silentJSONParsing)&&c;try{return JSON.parse(r,Fl(this,"parseReviver"))}catch(f){if(d)throw f.name==="SyntaxError"?ue.from(f,ue.ERR_BAD_RESPONSE,this,null,Fl(this,"response")):f}}return r}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:$t.classes.FormData,Blob:$t.classes.Blob},validateStatus:function(r){return r>=200&&r<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};F.forEach(["delete","get","head","post","put","patch","query"],r=>{Xd.headers[r]={}});var Jd=Xd;function md(r,l){let o=this||Jd,s=l||o,c=vr.from(s.headers),d=s.data;return F.forEach(r,function(f){d=f.call(o,d,c.normalize(),l?l.status:void 0)}),c.normalize(),d}function Y0(r){return!!(r&&r.__CANCEL__)}var p5=class extends ue{constructor(r,l,o){super(r??"canceled",ue.ERR_CANCELED,l,o),this.name="CanceledError",this.__CANCEL__=!0}},ei=p5;function Z0(r,l,o){let s=o.config.validateStatus;!o.status||!s||s(o.status)?r(o):l(new ue("Request failed with status code "+o.status,o.status>=400&&o.status<500?ue.ERR_BAD_REQUEST:ue.ERR_BAD_RESPONSE,o.config,o.request,o))}function h5(r){let l=/^([-+\w]{1,25}):(?:\/\/)?/.exec(r);return l&&l[1]||""}function m5(r,l){r=r||10;let o=new Array(r),s=new Array(r),c=0,d=0,f;return l=l!==void 0?l:1e3,function(h){let m=Date.now(),b=s[d];f||(f=m),o[c]=h,s[c]=m;let v=d,k=0;for(;v!==c;)k+=o[v++],v=v%r;if(c=(c+1)%r,c===d&&(d=(d+1)%r),m-f<l)return;let y=b&&m-b;return y?Math.round(k*1e3/y):void 0}}var g5=m5;function v5(r,l){let o=0,s=1e3/l,c,d,f=(h,m=Date.now())=>{o=m,c=null,d&&(clearTimeout(d),d=null),r(...h)};return[(...h)=>{let m=Date.now(),b=m-o;b>=s?f(h,m):(c=h,d||(d=setTimeout(()=>{d=null,f(c)},s-b)))},()=>c&&f(c)]}var b5=v5,Is=(r,l,o=3)=>{let s=0,c=g5(50,250);return b5(d=>{if(!d||typeof d.loaded!="number")return;let f=d.loaded,h=d.lengthComputable?d.total:void 0,m=Math.max(0,h!=null?Math.min(f,h):f),b=Math.max(0,m-s),v=c(b);s=Math.max(s,m);let k={loaded:m,total:h,progress:h?m/h:void 0,bytes:b,rate:v||void 0,estimated:v&&h?(h-m)/v:void 0,event:d,lengthComputable:h!=null,[l?"download":"upload"]:!0};r(k)},o)},yg=(r,l)=>{let o=r!=null;return[s=>l[0]({lengthComputable:o,total:r,loaded:s}),l[1]]},kg=(r,l=F.asap)=>(...o)=>l(()=>r(...o)),y5=$t.hasStandardBrowserEnv?((r,l)=>o=>(o=new URL(o,$t.origin),r.protocol===o.protocol&&r.host===o.host&&(l||r.port===o.port)))(new URL($t.origin),$t.navigator&&/(msie|trident)/i.test($t.navigator.userAgent)):()=>!0,k5=$t.hasStandardBrowserEnv?{write(r,l,o,s,c,d,f){if(typeof document>"u")return;let h=[`${r}=${encodeURIComponent(l)}`];F.isNumber(o)&&h.push(`expires=${new Date(o).toUTCString()}`),F.isString(s)&&h.push(`path=${s}`),F.isString(c)&&h.push(`domain=${c}`),d===!0&&h.push("secure"),F.isString(f)&&h.push(`SameSite=${f}`),document.cookie=h.join("; ")},read(r){if(typeof document>"u")return null;let l=document.cookie.split(";");for(let o=0;o<l.length;o++){let s=l[o].replace(/^\s+/,""),c=s.indexOf("=");if(c!==-1&&s.slice(0,c)===r)try{return decodeURIComponent(s.slice(c+1))}catch{return s.slice(c+1)}}return null},remove(r){this.write(r,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function w5(r){return typeof r!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(r)}function x5(r,l){if(!l)return r;let o=r.length;for(;o>0&&r.charCodeAt(o-1)===47;)o--;return r.slice(0,o)+"/"+l.replace(/^\/+/,"")}var E5=/^https?:(?!\/\/)/i,C5=/[\t\n\r]/g;function S5(r){let l=0;for(;l<r.length&&r.charCodeAt(l)<=32;)l++;return r.slice(l)}function F5(r){return S5(r).replace(C5,"")}function D5(r){return r&&r.replace(/(^|&)([^=&]*=)?[^&]+/g,(l,o,s="")=>`${o}${s}${Ls}`)}function A5(r){let l=r.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${Ls}@`),o=l.indexOf("#"),s=(o===-1?l:l.slice(0,o)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${Ls}`);return o===-1?s:`${s}#${D5(l.slice(o+1))}`}function wg(r,l){if(typeof r=="string"){let o=F5(r);if(E5.test(o))throw new ue(`Invalid URL ${JSON.stringify(A5(o))}: missing "//" after protocol`,ue.ERR_INVALID_URL,l)}}function ev(r,l,o,s){wg(l,s);let c=!w5(l);return r&&(c||o===!1)?(wg(r,s),x5(r,l)):l}var xg=r=>r instanceof vr?{...r}:r,B5=r=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(r).concat(Object.getOwnPropertySymbols(r).filter(l=>Object.getOwnPropertyDescriptor(r,l).enumerable)):Object.keys(r);function Na(r,l){r=r||{},l=l||{};let o=Object.create(null);Object.defineProperty(o,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function s(v,k,y,A){return F.isPlainObject(v)&&F.isPlainObject(k)?F.merge.call({caseless:A},v,k):F.isPlainObject(k)?F.merge({},k):F.isArray(k)?k.slice():k}function c(v,k,y,A){if(F.isUndefined(k)){if(!F.isUndefined(v))return s(void 0,v,y,A)}else return s(v,k,y,A)}function d(v,k){if(!F.isUndefined(k))return s(void 0,k)}function f(v,k){if(F.isUndefined(k)){if(!F.isUndefined(v))return s(void 0,v)}else return s(void 0,k)}function h(v){let k=F.hasOwnProp(l,"transitional")?l.transitional:void 0;if(!F.isUndefined(k))if(F.isPlainObject(k)){if(F.hasOwnProp(k,v))return k[v]}else return;let y=F.hasOwnProp(r,"transitional")?r.transitional:void 0;if(F.isPlainObject(y)&&F.hasOwnProp(y,v))return y[v]}function m(v,k,y){if(F.hasOwnProp(l,y))return s(v,k);if(F.hasOwnProp(r,y))return s(void 0,v)}let b={url:d,method:d,data:d,baseURL:f,transformRequest:f,transformResponse:f,paramsSerializer:f,timeout:f,timeoutMessage:f,withCredentials:f,withXSRFToken:f,adapter:f,responseType:f,xsrfCookieName:f,xsrfHeaderName:f,onUploadProgress:f,onDownloadProgress:f,decompress:f,maxContentLength:f,maxBodyLength:f,beforeRedirect:f,transport:f,httpAgent:f,httpsAgent:f,cancelToken:f,socketPath:f,allowedSocketPaths:f,responseEncoding:f,validateStatus:m,headers:(v,k,y)=>c(xg(v),xg(k),y,!0)};return F.forEach(B5({...r,...l}),function(v){if(v==="__proto__"||v==="constructor"||v==="prototype")return;let k=F.hasOwnProp(b,v)?b[v]:c,y=F.hasOwnProp(r,v)?r[v]:void 0,A=F.hasOwnProp(l,v)?l[v]:void 0,$=k(y,A,v);F.isUndefined($)&&k!==m||(o[v]=$)}),F.hasOwnProp(l,"validateStatus")&&F.isUndefined(l.validateStatus)&&h("validateStatusUndefinedResolves")===!1&&(F.hasOwnProp(r,"validateStatus")?o.validateStatus=s(void 0,r.validateStatus):delete o.validateStatus),o}var _5=["content-type","content-length"];function N5(r,l,o){if(o!=="content-only"){r.set(l);return}Object.entries(l||{}).forEach(([s,c])=>{_5.includes(s.toLowerCase())&&r.set(s,c)})}var R5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(l,o)=>String.fromCharCode(parseInt(o,16)));function j5(r){let l=Na({},r),o=y=>F.hasOwnProp(l,y)?l[y]:void 0,s=o("data"),c=o("withXSRFToken"),d=o("xsrfHeaderName"),f=o("xsrfCookieName"),h=o("headers"),m=o("auth"),b=o("baseURL"),v=o("allowAbsoluteUrls"),k=o("url");if(l.headers=h=vr.from(h),l.url=Q0(ev(b,k,v,l),o("params"),o("paramsSerializer")),m){let y=F.getSafeProp(m,"username")||"",A=F.getSafeProp(m,"password")||"";try{h.set("Authorization","Basic "+btoa(y+":"+(A?R5(A):"")))}catch($){throw ue.from($,ue.ERR_BAD_OPTION_VALUE,r)}}if(F.isFormData(s)&&($t.hasStandardBrowserEnv||$t.hasStandardBrowserWebWorkerEnv||F.isReactNative(s)?h.setContentType(void 0):F.isFunction(s.getHeaders)&&N5(h,s.getHeaders(),o("formDataHeaderPolicy"))),$t.hasStandardBrowserEnv&&(F.isFunction(c)&&(c=c(l)),c===!0||c==null&&y5(l.url))){let y=d&&f&&k5.read(f);y&&h.set(d,y)}return l}var tv=j5,O5=typeof XMLHttpRequest<"u",T5=O5&&function(r){return new Promise(function(l,o){let s=tv(r),c=s.data,d=vr.from(s.headers).normalize(),{responseType:f,onUploadProgress:h,onDownloadProgress:m}=s,b,v,k,y,A;function $(){y&&y(),A&&A(),s.cancelToken&&s.cancelToken.unsubscribe(b),s.signal&&s.signal.removeEventListener("abort",b)}let w=new XMLHttpRequest;w.open(s.method.toUpperCase(),s.url,!0),w.timeout=s.timeout;function C(){if(!w)return;let P=vr.from("getAllResponseHeaders"in w&&w.getAllResponseHeaders()),W={data:!f||f==="text"||f==="json"?w.responseText:w.response,status:w.status,statusText:w.statusText,headers:P,config:r,request:w};Z0(function(Q){l(Q),$()},function(Q){o(Q),$()},W),w=null}"onloadend"in w?w.onloadend=C:w.onreadystatechange=function(){!w||w.readyState!==4||w.status===0&&!(w.responseURL&&w.responseURL.startsWith("file:"))||setTimeout(C)},w.onabort=function(){w&&(o(new ue("Request aborted",ue.ECONNABORTED,r,w)),$(),w=null)},w.onerror=function(P){let W=P&&P.message?P.message:"Network Error",Q=new ue(W,ue.ERR_NETWORK,r,w);Q.event=P||null,o(Q),$(),w=null},w.ontimeout=function(){let P=s.timeout?"timeout of "+s.timeout+"ms exceeded":"timeout exceeded",W=s.transitional||Qd;s.timeoutErrorMessage&&(P=s.timeoutErrorMessage),o(new ue(P,W.clarifyTimeoutError?ue.ETIMEDOUT:ue.ECONNABORTED,r,w)),$(),w=null},c===void 0&&d.setContentType(null),"setRequestHeader"in w&&F.forEach($0(d),function(P,W){w.setRequestHeader(W,P)}),F.isUndefined(s.withCredentials)||(w.withCredentials=!!s.withCredentials),f&&f!=="json"&&(w.responseType=s.responseType),m&&([k,A]=Is(m,!0),w.addEventListener("progress",k)),h&&w.upload&&([v,y]=Is(h),w.upload.addEventListener("progress",v),w.upload.addEventListener("loadend",y)),(s.cancelToken||s.signal)&&(b=P=>{w&&(o(!P||P.type?new ei(null,r,w):P),w.abort(),$(),w=null)},s.cancelToken&&s.cancelToken.subscribe(b),s.signal&&(s.signal.aborted?b():s.signal.addEventListener("abort",b)));let D=h5(s.url);if(D&&!$t.protocols.includes(D)){o(new ue("Unsupported protocol "+D+":",ue.ERR_BAD_REQUEST,r)),$();return}w.send(c||null)})},z5=(r,l)=>{if(r=r?r.filter(Boolean):[],!l&&!r.length)return;let o=new AbortController,s=!1,c=function(m){if(!s){s=!0,f();let b=m instanceof Error?m:this.reason;o.abort(b instanceof ue?b:new ei(b instanceof Error?b.message:b))}},d=l&&setTimeout(()=>{d=null,c(new ue(`timeout of ${l}ms exceeded`,ue.ETIMEDOUT))},l),f=()=>{r&&(d&&clearTimeout(d),d=null,r.forEach(m=>{m.unsubscribe?m.unsubscribe(c):m.removeEventListener("abort",c)}),r=null)};r.forEach(m=>{if(!s){if(m.aborted){c.call(m);return}m.addEventListener("abort",c,{once:!0})}});let{signal:h}=o;return h.unsubscribe=()=>F.asap(f),h},P5=z5,L5=function*(r,l){let o=r.byteLength;if(o<l){yield r;return}let s=0,c;for(;s<o;)c=s+l,yield r.slice(s,c),s=c},I5=async function*(r,l){for await(let o of M5(r))yield*L5(o,l)},M5=async function*(r){if(r[Symbol.asyncIterator]){yield*r;return}let l=r.getReader();try{for(;;){let{done:o,value:s}=await l.read();if(o)break;yield s}}finally{await l.cancel()}},Eg=(r,l,o,s)=>{let c=I5(r,l),d=0,f,h=m=>{f||(f=!0,s&&s(m))};return new ReadableStream({async pull(m){try{let{done:b,value:v}=await c.next();if(b){h(),m.close();return}let k=v.byteLength;if(o){let y=d+=k;o(y)}m.enqueue(new Uint8Array(v))}catch(b){throw h(b),b}},cancel(m){return h(m),c.return()}},{highWaterMark:2})},Cg=r=>r>=48&&r<=57||r>=65&&r<=70||r>=97&&r<=102,rv=(r,l,o)=>l+2<o&&Cg(r.charCodeAt(l+1))&&Cg(r.charCodeAt(l+2)),Sg=r=>r<=57?r-48:(r&223)-55,$5=r=>r>=65&&r<=90||r>=97&&r<=122||r>=48&&r<=57||r===43||r===47||r===45||r===95,U5=r=>r===9||r===10||r===12||r===13||r===32,q5=r=>{let l=Math.floor(r/4),o=r%4;return l*3+(o===2?1:o===3?2:0)},H5=r=>{let l=r.length,o=0;return l>0&&r.charCodeAt(l-1)===61&&(o++,l>1&&r.charCodeAt(l-2)===61&&o++),Math.floor((l-o)*3/4)},V5=r=>{let l=r.length,o=0,s=0,c=!1;for(let d=0;d<l;d++){let f=r.charCodeAt(d);if(f===37&&rv(r,d,l)&&(f=Sg(r.charCodeAt(d+1))*16+Sg(r.charCodeAt(d+2)),d+=2),!U5(f)){if(f===61){s++;continue}if(!$5(f)||s>0){c=!0;continue}o++}}return c||s>2||s>0&&(o+s)%4!==0||o%4===1?H5(r):q5(o)},W5=(r,l)=>{if(!r||typeof r!="string"||!r.startsWith("data:"))return 0;let o=r.indexOf(",");if(o<0)return 0;let s=r.slice(5,o),c=r.slice(o+1);if(/;base64/i.test(s))return l(c);let d=0;for(let f=0,h=c.length;f<h;f++){let m=c.charCodeAt(f);if(m===37&&rv(c,f,h))d+=1,f+=2;else if(m<128)d+=1;else if(m<2048)d+=2;else if(m>=55296&&m<=56319&&f+1<h){let b=c.charCodeAt(f+1);b>=56320&&b<=57343?(d+=4,f++):d+=3}else d+=3}return d};function K5(r){let l=typeof r=="string"?r.indexOf("#"):-1;return W5(l===-1?r:r.slice(0,l),V5)}var Yd="1.19.0",Fg=64*1024,{isFunction:Es}=F,Q5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(l,o)=>String.fromCharCode(parseInt(o,16))),Dg=r=>{if(!F.isString(r))return r;try{return decodeURIComponent(r)}catch{return r}},Ag=(r,...l)=>{try{return!!r(...l)}catch{return!1}},G5=r=>{let l=r.indexOf("://"),o=r;return l!==-1&&(o=o.slice(l+3)),o.includes("@")||o.includes(":")},X5=r=>{let l=F.global!==void 0&&F.global!==null?F.global:globalThis,{ReadableStream:o,TextEncoder:s}=l;r=F.merge.call({skipUndefined:!0},{Request:l.Request,Response:l.Response},r);let{fetch:c,Request:d,Response:f}=r,h=c?Es(c):typeof fetch=="function",m=Es(d),b=Es(f);if(!h)return!1;let v=h&&Es(o),k=h&&(typeof s=="function"?(D=>P=>D.encode(P))(new s):async D=>new Uint8Array(await new d(D).arrayBuffer())),y=m&&v&&Ag(()=>{let D=!1,P=new d($t.origin,{body:new o,method:"POST",get duplex(){return D=!0,"half"}}),W=P.headers.has("Content-Type");return P.body!=null&&P.body.cancel(),D&&!W}),A=b&&v&&Ag(()=>F.isReadableStream(new f("").body)),$={stream:A&&(D=>D.body)};h&&["text","arrayBuffer","blob","formData","stream"].forEach(D=>{!$[D]&&($[D]=(P,W)=>{let Q=P&&P[D];if(Q)return Q.call(P);throw new ue(`Response type '${D}' is not supported`,ue.ERR_NOT_SUPPORT,W)})});let w=async D=>{if(D==null)return 0;if(F.isBlob(D))return D.size;if(F.isSpecCompliantForm(D))return(await new d($t.origin,{method:"POST",body:D}).arrayBuffer()).byteLength;if(F.isArrayBufferView(D)||F.isArrayBuffer(D))return D.byteLength;if(F.isURLSearchParams(D)&&(D=D+""),F.isString(D))return(await k(D)).byteLength},C=async(D,P)=>F.toFiniteNumber(D.getContentLength())??w(P);return async D=>{let{url:P,method:W,data:Q,signal:re,cancelToken:Z,timeout:ee,onDownloadProgress:q,onUploadProgress:de,responseType:ke,headers:je,withCredentials:Be="same-origin",fetchOptions:J,maxContentLength:fe,maxBodyLength:G}=tv(D),I=F.isNumber(fe)&&fe>-1,z=F.isNumber(G)&&G>-1,R=X=>F.hasOwnProp(D,X)?D[X]:void 0,ve=c||fetch;ke=ke?(ke+"").toLowerCase():"text";let ce=P5([re,Z&&Z.toAbortSignal()],ee),pe=null,E=ce&&ce.unsubscribe&&(()=>{ce.unsubscribe()}),O,H=null,te=()=>new ue("Request body larger than maxBodyLength limit",ue.ERR_BAD_REQUEST,D,pe);try{let X,Y=R("auth");if(Y){let ge=F.getSafeProp(Y,"username")||"",_e=F.getSafeProp(Y,"password")||"";X={username:ge,password:_e}}if(G5(P)){let ge=new URL(P,$t.origin);if(!X&&(ge.username||ge.password)){let _e=Dg(ge.username),gt=Dg(ge.password);X={username:_e,password:gt}}(ge.username||ge.password)&&(ge.username="",ge.password="",P=ge.href)}if(X&&(je.delete("authorization"),je.set("Authorization","Basic "+btoa(Q5((X.username||"")+":"+(X.password||""))))),I&&typeof P=="string"&&P.startsWith("data:")&&K5(P)>fe)throw new ue("maxContentLength size of "+fe+" exceeded",ue.ERR_BAD_RESPONSE,D,pe);if(z&&W!=="get"&&W!=="head"){let ge=await w(Q);if(typeof ge=="number"&&isFinite(ge)&&(O=ge,ge>G))throw te()}let be=z&&(F.isReadableStream(Q)||F.isStream(Q)),We=(ge,_e,gt)=>Eg(ge,Fg,br=>{if(z&&br>G)throw H=te();_e&&_e(br)},gt);if(y&&W!=="get"&&W!=="head"&&(de||be)){if(O=O??await C(je,Q),O!==0||be){let ge=new d(P,{method:"POST",body:Q,duplex:"half"}),_e;if(F.isFormData(Q)&&(_e=ge.headers.get("content-type"))&&je.setContentType(_e),ge.body){let[gt,br]=de&&yg(O,Is(kg(de)))||[];Q=We(ge.body,gt,br)}}}else if(be&&!m&&v&&W!=="get"&&W!=="head")Q=We(Q);else if(be&&m&&!y&&W!=="get"&&W!=="head")throw new ue("Stream request bodies are not supported by the current fetch implementation",ue.ERR_NOT_SUPPORT,D,pe);F.isString(Be)||(Be=Be?"include":"omit");let Ce=m&&"credentials"in d.prototype;if(F.isFormData(Q)){let ge=je.getContentType();ge&&/^multipart\/form-data/i.test(ge)&&!/boundary=/i.test(ge)&&je.delete("content-type")}je.set("User-Agent","axios/"+Yd,!1);let Dt={...J,signal:ce,method:W.toUpperCase(),headers:$0(je.normalize()),body:Q,duplex:"half",credentials:Ce?Be:void 0};pe=m&&new d(P,Dt);let Oe=await(m?ve(pe,J):ve(P,Dt)),ut=vr.from(Oe.headers);if(I){let ge=F.toFiniteNumber(ut.getContentLength());if(ge!=null&&ge>fe)throw new ue("maxContentLength size of "+fe+" exceeded",ue.ERR_BAD_RESPONSE,D,pe)}let mt=A&&(ke==="stream"||ke==="response");if(A&&Oe.body&&(q||I||mt&&E)){let ge={};["status","statusText","headers"].forEach(ir=>{ge[ir]=Oe[ir]});let _e=F.toFiniteNumber(ut.getContentLength()),[gt,br]=q&&yg(_e,Is(kg(q),!0))||[],Pr=0,aa=ir=>{if(I&&(Pr=ir,Pr>fe))throw new ue("maxContentLength size of "+fe+" exceeded",ue.ERR_BAD_RESPONSE,D,pe);gt&&gt(ir)};Oe=new f(Eg(Oe.body,Fg,aa,()=>{br&&br(),E&&E()}),ge)}ke=ke||"text";let we=await $[F.findKey($,ke)||"text"](Oe,D);if(I&&!A&&!mt){let ge;if(we!=null&&(typeof we.byteLength=="number"?ge=we.byteLength:typeof we.size=="number"?ge=we.size:typeof we=="string"&&(ge=typeof s=="function"?new s().encode(we).byteLength:we.length)),typeof ge=="number"&&ge>fe)throw new ue("maxContentLength size of "+fe+" exceeded",ue.ERR_BAD_RESPONSE,D,pe)}return!mt&&E&&E(),await new Promise((ge,_e)=>{Z0(ge,_e,{data:we,headers:vr.from(Oe.headers),status:Oe.status,statusText:Oe.statusText,config:D,request:pe})})}catch(X){if(E&&E(),ce&&ce.aborted&&ce.reason instanceof ue){let Y=ce.reason;throw Y.config=D,pe&&(Y.request=pe),X!==Y&&Object.defineProperty(Y,"cause",{__proto__:null,value:X,writable:!0,enumerable:!1,configurable:!0}),Y}if(H)throw pe&&!H.request&&(H.request=pe),H;if(X instanceof ue)throw pe&&!X.request&&(X.request=pe),X;if(X&&X.name==="TypeError"&&/Load failed|fetch/i.test(X.message)){let Y=new ue("Network Error",ue.ERR_NETWORK,D,pe,X&&X.response);throw Object.defineProperty(Y,"cause",{__proto__:null,value:X.cause||X,writable:!0,enumerable:!1,configurable:!0}),Y}throw ue.from(X,X&&X.code,D,pe,X&&X.response)}}},J5=new Map,nv=r=>{let l=r&&r.env||{},{fetch:o,Request:s,Response:c}=l,d=[s,c,o],f=d.length,h=f,m,b,v=J5;for(;h--;)m=d[h],b=v.get(m),b===void 0&&v.set(m,b=h?new Map:X5(l)),v=b;return b};nv();var Zd={http:G1,xhr:T5,fetch:{get:nv}};F.forEach(Zd,(r,l)=>{if(r){try{Object.defineProperty(r,"name",{__proto__:null,value:l})}catch{}Object.defineProperty(r,"adapterName",{__proto__:null,value:l})}});var Bg=r=>`- ${r}`,Y5=r=>F.isFunction(r)||r===null||r===!1;function Z5(r,l){r=F.isArray(r)?r:[r];let{length:o}=r,s,c,d={};for(let f=0;f<o;f++){s=r[f];let h;if(c=s,!Y5(s)&&(c=Zd[(h=String(s)).toLowerCase()],c===void 0))throw new ue(`Unknown adapter '${h}'`);if(c&&(F.isFunction(c)||(c=c.get(l))))break;d[h||"#"+f]=c}if(!c){let f=Object.entries(d).map(([m,b])=>`adapter ${m} `+(b===!1?"is not supported by the environment":"is not available in the build")),h=o?f.length>1?`since :
`+f.map(Bg).join(`
`):" "+Bg(f[0]):"as no adapter specified";throw new ue("There is no suitable adapter to dispatch the request "+h,ue.ERR_NOT_SUPPORT)}return c}var av={getAdapter:Z5,adapters:Zd};function gd(r){if(r.cancelToken&&r.cancelToken.throwIfRequested(),r.signal&&r.signal.aborted)throw new ei(null,r)}function vd(r){return gd(r),r.headers=vr.from(r.headers),r.data=md.call(r,r.transformRequest),["post","put","patch"].indexOf(r.method)!==-1&&r.headers.setContentType("application/x-www-form-urlencoded",!1),av.getAdapter(r.adapter||Jd.adapter,r)(r).then(function(l){gd(r),r.response=l;try{l.data=md.call(r,r.transformResponse,l)}finally{delete r.response}return l.headers=vr.from(l.headers),l},function(l){if(!Y0(l)&&(gd(r),l&&l.response)){r.response=l.response;try{l.response.data=md.call(r,r.transformResponse,l.response)}finally{delete r.response}l.response.headers=vr.from(l.response.headers)}return Promise.reject(l)})}var Js={};["object","boolean","number","function","string","symbol"].forEach((r,l)=>{Js[r]=function(o){return typeof o===r||"a"+(l<1?"n ":" ")+r}});var _g={};Js.transitional=function(r,l,o){function s(c,d){return"[Axios v"+Yd+"] Transitional option '"+c+"'"+d+(o?". "+o:"")}return(c,d,f)=>{if(r===!1)throw new ue(s(d," has been removed"+(l?" in "+l:"")),ue.ERR_DEPRECATED);return l&&!_g[d]&&(_g[d]=!0,console.warn(s(d," has been deprecated since v"+l+" and will be removed in the near future"))),r?r(c,d,f):!0}};Js.spelling=function(r){return(l,o)=>(console.warn(`${o} is likely a misspelling of ${r}`),!0)};function ex(r,l,o){if(typeof r!="object"||r===null)throw new ue("options must be an object",ue.ERR_BAD_OPTION_VALUE);let s=Object.keys(r),c=s.length;for(;c-- >0;){let d=s[c],f=Object.prototype.hasOwnProperty.call(l,d)?l[d]:void 0;if(f){let h=r[d],m=h===void 0||f(h,d,r);if(m!==!0)throw new ue("option "+d+" must be "+m,ue.ERR_BAD_OPTION_VALUE);continue}if(o!==!0)throw new ue("Unknown option "+d,ue.ERR_BAD_OPTION)}}var _s={assertOptions:ex,validators:Js},Ut=_s.validators,Ms=class{constructor(r){this.defaults=r||{},this.interceptors={request:new vg,response:new vg}}async request(r,l){try{return await this._request(r,l)}catch(o){if(o instanceof Error){let s={};Error.captureStackTrace?Error.captureStackTrace(s):s=new Error;let c=(()=>{if(!s.stack)return"";let d=s.stack.indexOf(`
`);return d===-1?"":s.stack.slice(d+1)})();try{if(!o.stack)o.stack=c;else if(c){let d=c.indexOf(`
`),f=d===-1?-1:c.indexOf(`
`,d+1),h=f===-1?"":c.slice(f+1);String(o.stack).endsWith(h)||(o.stack+=`
`+c)}}catch{}}throw o}}_request(r,l){typeof r=="string"?(l=l||{},l.url=r):l=r||{},l=Na(this.defaults,l);let{transitional:o,paramsSerializer:s,headers:c}=l;o!==void 0&&_s.assertOptions(o,{silentJSONParsing:Ut.transitional(Ut.boolean),forcedJSONParsing:Ut.transitional(Ut.boolean),clarifyTimeoutError:Ut.transitional(Ut.boolean),legacyInterceptorReqResOrdering:Ut.transitional(Ut.boolean),advertiseZstdAcceptEncoding:Ut.transitional(Ut.boolean),validateStatusUndefinedResolves:Ut.transitional(Ut.boolean)},!1),s!=null&&(F.isFunction(s)?l.paramsSerializer={serialize:s}:_s.assertOptions(s,{encode:Ut.function,serialize:Ut.function},!0)),l.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?l.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:l.allowAbsoluteUrls=!0),_s.assertOptions(l,{baseUrl:Ut.spelling("baseURL"),withXsrfToken:Ut.spelling("withXSRFToken")},!0),l.method=(l.method||this.defaults.method||"get").toLowerCase();let d=c&&F.merge(c.common,c[l.method]);c&&F.forEach(["delete","get","head","post","put","patch","query","common"],A=>{delete c[A]}),l.headers=vr.concat(d,c);let f=[],h=!0;this.interceptors.request.forEach(function(A){if(typeof A.runWhen=="function"&&A.runWhen(l)===!1)return;h=h&&A.synchronous;let $=l.transitional||Qd;$&&$.legacyInterceptorReqResOrdering?f.unshift(A.fulfilled,A.rejected):f.push(A.fulfilled,A.rejected)});let m=[];this.interceptors.response.forEach(function(A){m.push(A.fulfilled,A.rejected)});let b,v=0,k;if(!h){let A=[vd.bind(this),void 0];for(A.unshift(...f),A.push(...m),k=A.length,b=Promise.resolve(l);v<k;)b=b.then(A[v++],A[v++]);return b}k=f.length;let y=l;for(;v<k;){let A=f[v++],$=f[v++];try{y=A?A(y):y}catch(w){if(!$){b=Promise.reject(w);break}try{let C=$.call(this,w);F.isThenable(C)&&(b=Promise.resolve(C).then(()=>vd.call(this,y)))}catch(C){b=Promise.reject(C)}break}}if(!b)try{b=vd.call(this,y)}catch(A){b=Promise.reject(A)}for(v=0,k=m.length;v<k;)b=b.then(m[v++],m[v++]);return b}getUri(r){r=Na(this.defaults,r);let l=ev(r.baseURL,r.url,r.allowAbsoluteUrls,r);return Q0(l,r.params,r.paramsSerializer)}};F.forEach(["delete","get","head","options"],function(r){Ms.prototype[r]=function(l,o){return this.request(Na(o||{},{method:r,url:l,data:o&&F.hasOwnProp(o,"data")?o.data:void 0}))}});F.forEach(["post","put","patch","query"],function(r){function l(o){return function(s,c,d){return this.request(Na(d||{},{method:r,headers:o?{"Content-Type":"multipart/form-data"}:{},url:s,data:c}))}}Ms.prototype[r]=l(),r!=="query"&&(Ms.prototype[r+"Form"]=l(!0))});var Ns=Ms,tx=class lv{constructor(l){if(typeof l!="function")throw new TypeError("executor must be a function.");let o;this.promise=new Promise(function(c){o=c});let s=this;this.promise.then(c=>{if(!s._listeners)return;let d=s._listeners.length;for(;d-- >0;)s._listeners[d](c);s._listeners=null}),this.promise.then=c=>{let d,f=new Promise(h=>{s.subscribe(h),d=h}).then(c);return f.cancel=function(){s.unsubscribe(d)},f},l(function(c,d,f){s.reason||(s.reason=new ei(c,d,f),o(s.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(l){if(this.reason){l(this.reason);return}this._listeners?this._listeners.push(l):this._listeners=[l]}unsubscribe(l){if(!this._listeners)return;let o=this._listeners.indexOf(l);o!==-1&&this._listeners.splice(o,1)}toAbortSignal(){let l=new AbortController,o=s=>{l.abort(s)};return this.subscribe(o),l.signal.unsubscribe=()=>this.unsubscribe(o),l.signal}static source(){let l;return{token:new lv(function(o){l=o}),cancel:l}}},rx=tx;function nx(r){return function(l){return r.apply(null,l)}}function ax(r){return F.isObject(r)&&r.isAxiosError===!0}var Td={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(Td).forEach(([r,l])=>{Td[l]=r});var lx=Td;function ov(r){let l=new Ns(r),o=R0(Ns.prototype.request,l);return F.extend(o,Ns.prototype,l,{allOwnKeys:!0}),F.extend(o,l,null,{allOwnKeys:!0}),o.create=function(s){return ov(Na(r,s))},o}var Et=ov(Jd);Et.Axios=Ns;Et.CanceledError=ei;Et.CancelToken=rx;Et.isCancel=Y0;Et.VERSION=Yd;Et.toFormData=Xs;Et.AxiosError=ue;Et.Cancel=Et.CanceledError;Et.all=function(r){return Promise.all(r)};Et.spread=nx;Et.isAxiosError=ax;Et.mergeConfig=Na;Et.AxiosHeaders=vr;Et.formToJSON=r=>J0(F.isHTMLForm(r)?new FormData(r):r);Et.getAdapter=av.getAdapter;Et.HttpStatusCode=lx;Et.default=Et;var iv=Et,{Axios:KE,AxiosError:QE,CanceledError:GE,isCancel:XE,CancelToken:JE,VERSION:YE,all:ZE,Cancel:e7,isAxiosError:t7,spread:r7,toFormData:n7,AxiosHeaders:a7,HttpStatusCode:l7,formToJSON:o7,getAdapter:i7,mergeConfig:s7,create:u7}=iv,na=iv.create({baseURL:"/",withCredentials:!0,timeout:2e4});na.interceptors.request.use(r=>{let l=new URL(r.url??"",window.location.origin);if(l.origin!==window.location.origin||!l.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("盘点接口地址无效");return r});na.interceptors.response.use(r=>r,r=>{var l,o,s,c;return(((l=r==null?void 0:r.response)==null?void 0:l.status)===401||((o=r==null?void 0:r.response)==null?void 0:o.status)===403&&((s=r==null?void 0:r.config)==null?void 0:s.method)==="get")&&(String((c=r==null?void 0:r.config)==null?void 0:c.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:r.response.status}))),Promise.reject(r)});function Il(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let r=crypto.getRandomValues(new Uint8Array(16));r[6]=r[6]&15|64,r[8]=r[8]&63|128;let l=Array.from(r,o=>o.toString(16).padStart(2,"0")).join("");return[l.slice(0,8),l.slice(8,12),l.slice(12,16),l.slice(16,20),l.slice(20)].join("-")}var ox=["A楼","B楼","C楼","D楼","E楼","H楼"],Ys=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],Zs=["电气","暖通","弱电","消防","EHS","土建"];function ix(r){let l=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[],o=s=>({安全:"EHS",安全与环境:"EHS",供配电:"电气"})[s]||s;return Zs.filter(s=>l.some(c=>typeof c=="string"&&o(c.trim().toUpperCase())===s))}function sv(r){return r==="building_admin"||r==="professional_engineer"?Ys:r==="inventory_admin"||r==="purchase_applicant"?ox:null}function sx(r,l,o){let s=sv(r);return s?s.includes(l)?o===void 0?!0:Array.isArray(o)&&o.length>0&&o.length<=s.length&&o[0]===l&&new Set(o).size===o.length&&o.every(c=>s.includes(c)):!1:o===void 0&&l===null}var ux=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],uv="/risk-inspection-dashboard/cross",cx=[{path:"/nantong-base",label:"基地门户",group:"platform"},{path:"/operations-architecture",label:"业务架构",group:"platform"},{path:"/today-focus-checklist",label:"今日重点",group:"operations"},{path:"/today-operations-panorama",label:"今日航图",group:"operations"},{path:"/monthly-operations",label:"智舱月览",group:"operations"},{path:"/campus-operations-dashboard",label:"主变运行",group:"operations"},{path:"/monthly-schedule",label:"排班中心",group:"people"},{path:"/organization",label:"组织架构",group:"people"},{path:"/training-certification-management",label:"培训持证",group:"people"},{path:"/construction-management",label:"施工管理",group:"safety"},{path:"/risk-inspection-dashboard",label:"风险排查",group:"safety"},{path:uv,label:"交叉互查互纠",group:"safety"},{path:"/quality-assessment",label:"质量评估",group:"safety"},{path:"/monthly-alarm-overview",label:"月度告警总览",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"孪生图谱",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"设备生命周期",group:"equipment"},{path:"/equipment-ledger-management",label:"设备台账管理",group:"equipment"},{path:"/threshold-management",label:"阈值管理",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"设备轮巡",group:"equipment"},{path:"/purchase-inventory-management",label:"采购管理",group:"supply"},{path:"/inventory-management",label:"库存管理",group:"supply"},{path:"/operations-tools-management",label:"运维工具管理",group:"supply"},{path:"/contract-management",label:"合同管理",group:"supply"},{path:"/operations-kb",label:"运维知识库",group:"knowledge"},{path:"/file-publication",label:"文件发布",group:"knowledge"},{path:"/meeting-management",label:"议事航迹",group:"knowledge"},{path:"/system-monthly-report",label:"体系月报",group:"knowledge"},{path:"/ali-monthly-report",label:"月度报告",group:"knowledge"},{path:"/mbti-assessment",label:"性格测评",group:"people"}],$s="/exhaust-valve-map",zd=cx.map(r=>r.path),Ng=new Set([...zd,$s]);function Pd(r){return Array.isArray(r)&&r.length<=Ng.size&&r.every(l=>typeof l=="string"&&Ng.has(l))&&new Set(r).size===r.length}function dx(r){return String(r||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var fx="/purchase-inventory-management";function px(r){return r==="/purchase-inventory-management/apply/new"}var hx=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),Rg=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),mx="/monthly-schedule",cv=[mx,"/today-operations-panorama",uv],gx="/construction-management",Dl="/contract-management",jg="/inventory-management",Og="/operations-tools-management";function dv(r,l){let o=dx(l);if(o===$s||o.startsWith($s+"/"))return!1;if(r==="site_member")return cv.some(d=>o===d||o.startsWith(`${d}/`))||dv("guest",l);if(r==="admin")return!0;if(r==="guest"&&o.startsWith("/monthly-schedule/")||r==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(d=>o===d||o.startsWith(`${d}/`))||o==="/system-configuration"||o.startsWith("/system-configuration/"))return!1;if(r==="professional_admin"||r==="professional_engineer")return Rg.has(o)||[...hx].some(d=>o===d||o.startsWith(`${d}/`));if(o===gx)return r!=="guest";let s=Rg.has(o),c=o===fx||px(o);return r==="editor"?!(o===Dl||o.startsWith(`${Dl}/`)):r==="inventory_admin"?s||o===jg||o===Og:r==="building_admin"?s||o===jg||o===Og||o==="/equipment-ledger-management"||o==="/equipment-lifecycle-dashboard"||c||o==="/training-certification-management"||o==="/risk-inspection-dashboard"||o==="/quality-assessment"||o==="/monthly-alarm-overview":r==="purchase_admin"?s||c||o===Dl||o.startsWith(`${Dl}/`):r==="purchase_applicant"?s||c:r==="duty_editor"?s:r==="supply_chain_admin"?s||c||o===Dl||o.startsWith(`${Dl}/`):s}function fv(r,l){return r==="site_member"&&(l==null?void 0:l.site_member)===void 0?[...new Set([...fv("guest",l),...cv])]:r==="admin"?[...zd]:((l==null?void 0:l[r])??zd.filter(o=>dv(r,o))).filter(o=>o!==$s)}var Al=["read","export","refresh"],Dr=["read","create","update","delete","export","refresh"],ef=[{id:"knowledge",label:"运维知识库",page:"/operations-kb",scoped:!1,actions:Dr},{id:"file_publication",label:"文件发布",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"文件发布 · 多维表记录",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"议事航迹",page:"/meeting-management",scoped:!1,actions:[...Dr,"notify"]},{id:"system_reports",label:"体系月报",page:"/system-monthly-report",scoped:!1,actions:[...Dr,"approve"]},{id:"monthly_reports",label:"月度报告",page:"/ali-monthly-report",scoped:!1,actions:[...Dr,"notify"]},{id:"risk",label:"风险排查",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"质量评估",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"月度告警",page:"/monthly-alarm-overview",scoped:!0,actions:Al},{id:"equipment_ledger",label:"设备台账",page:"/equipment-ledger-management",scoped:!0,actions:[...Al,"update"]},{id:"equipment_lifecycle",label:"设备全生命周期",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:Al},{id:"thresholds",label:"阈值管理",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"巡检管理",page:"/equipment-patrol-dashboard",scoped:!0,actions:Al},{id:"exhaust_valves",label:"排气阀定位",page:"/exhaust-valve-map",scoped:!0,actions:Al},{id:"purchase",label:"采购管理",page:"/purchase-inventory-management",scoped:!0,actions:[...Dr,"approve","order","receive","notify"]},{id:"inventory",label:"库存与出入库",page:"/inventory-management",scoped:!0,actions:[...Dr,"borrow","confirm","notify"]},{id:"stocktake",label:"库存盘点",page:"/inventory-management",scoped:!0,actions:[...Dr,"confirm"]},{id:"tools",label:"运维工具",page:"/operations-tools-management",scoped:!0,actions:Al},{id:"contracts",label:"合同管理",page:"/contract-management",scoped:!0,actions:[...Dr,"confirm","notify"]},{id:"base_portal",label:"基地门户",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"业务架构",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"重点事项与日历",page:"/today-focus-checklist",scoped:!1,actions:Dr},{id:"today_operations",label:"今日航图",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"告警人工核对",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"智舱月览",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"主变运行",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"排班总览",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"排班与人员调整",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"人员排班明细",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"非值班人员排班",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"排班核查与修复",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"请休假申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"加班申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"考勤与工时",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"人员工时与休假分析",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"变更与演练记录",page:"/monthly-schedule",scoped:!1,actions:Dr},{id:"change_requests",label:"变更申请",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"变更记录附件",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"异常事项跟进",page:"/monthly-schedule",scoped:!1,actions:Dr},{id:"organization",label:"组织与人员资料",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"组织人员详细档案",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"排班人员详细资料",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"培训管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"持证管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"施工项目与跟进",page:"/construction-management",scoped:!1,actions:[...Dr,"confirm"]},{id:"personality",label:"性格测评",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"孪生图谱入口",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function ta(r){return ef.find(l=>l.id===r)}function Ld(r,l){return r===null||Array.isArray(r)&&r.length>0&&r.length<=l.length&&r.every(o=>typeof o=="string"&&l.includes(o))&&new Set(r).size===r.length}function eu(r){if(!Array.isArray(r)||r.length>100)return!1;let l=new Set;return r.every(o=>{if(!o||typeof o!="object"||Array.isArray(o)||Object.keys(o).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof o.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(o.id)||l.has(o.id)||!["allow","deny"].includes(o.effect))return!1;l.add(o.id);let s=ef.find(c=>c.id===o.module);return!!s&&Array.isArray(o.actions)&&o.actions.length>0&&o.actions.length<=s.actions.length&&o.actions.every(c=>typeof c=="string"&&s.actions.includes(c))&&new Set(o.actions).size===o.actions.length&&Ld(o.buildings,Ys)&&Ld(o.specialties,Zs)&&(s.scoped||o.buildings===null&&o.specialties===null)})}function ra(r){let l=(Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[]).map(o=>typeof o=="string"?o.trim().replace(/^([abcdeh])楼$/i,(s,c)=>`${c.toUpperCase()}楼`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110站"):"");return l.length&&l.every(o=>Ys.includes(o))?[...new Set(l)]:[]}function Ra(r){let l=ix(r),o=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[];return l.length&&l.length===o.length?l:[]}function Tl(r,l){if(r.module!==l.module||!r.actions.includes(l.action))return!1;let o=ra(l.building),s=Ra(l.specialty);return(r.buildings===null||o.length>0&&o.every(c=>r.buildings.includes(c)))&&(r.specialties===null||s.length>0&&s.every(c=>r.specialties.includes(c)))}function tf(r,l){if(r.effect!=="deny"||r.module!==l.module||!r.actions.includes(l.action))return!1;let o=ra(l.building),s=Ra(l.specialty);return(r.buildings===null||!o.length||o.some(c=>r.buildings.includes(c)))&&(r.specialties===null||!s.length||s.some(c=>r.specialties.includes(c)))}function Go(r,l){if(r.role==="admin")return!0;if(l.module==="file_publication_table")return!1;if(l.module==="file_publication")return l.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(r.role);if(l.module==="organization_profile")return r.role==="editor";if(l.module==="personnel_time_insights")return!1;if(l.module==="personnel_profile")return["editor","duty_editor"].includes(r.role);if(l.module==="change_requests")return l.action==="create"&&r.role!=="site_member";if(l.module==="personality"&&l.action==="create")return r.role!=="site_member";if(l.module==="change_documents")return["editor","duty_editor"].includes(r.role);if(l.module==="change_management"&&l.action==="delete")return["editor","duty_editor"].includes(r.role);if(l.module==="personnel_schedule")return l.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(l.module==="non_duty_schedule")return r.role==="editor"||l.action==="read"&&r.role==="site_member";if(l.module==="schedule_diagnostics")return r.role==="editor";if(l.module==="attendance")return l.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(l.module==="schedule_assignments"&&l.action==="read")return["editor","duty_editor","site_member"].includes(r.role);let o=ta(l.module);if(!o)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(l.module))return l.action==="read"?fv(r.role).includes(o.page):l.action==="create"&&["leave_requests","overtime_requests"].includes(l.module)?!0:l.module==="construction"?r.role==="construction_admin"||r.role==="editor"&&l.action!=="delete":["editor","duty_editor"].includes(r.role)&&!["delete","approve"].includes(l.action);if(r.role==="professional_admin"||r.role==="professional_engineer"){if(!o.scoped)return!0;let c=Ra(l.specialty);if(!c.length||!c.every(f=>{var h;return(h=r.specialties)==null?void 0:h.includes(f)}))return!1;if(r.role==="professional_admin")return!0;let d=ra(l.building);return!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}let s=["purchase","inventory","stocktake","contracts","tools"].includes(l.module);if(r.role==="editor")return l.module!=="contracts"&&(l.module==="purchase"&&l.action==="delete"||!["delete","approve","order"].includes(l.action));if(["purchase_admin","supply_chain_admin"].includes(r.role))return s;if(["building_admin","inventory_admin","purchase_applicant"].includes(r.role)){if(r.role==="purchase_applicant"&&["approve","notify","refresh"].includes(l.action))return!1;let c=r.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:r.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],d=ra(l.building);return c.includes(l.module)&&!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}return!1}function vx(r,l){return rf(r,l,!1)}function bx(r){let l=structuredClone({role:r.role,purchaseBuilding:r.purchaseBuilding,buildings:r.buildings,specialties:r.specialties,personalRules:r.personalRules,effectiveAuthorization:r.effectiveAuthorization,permissionContext:r.permissionContext}),o=(l.personalRules===void 0||eu(l.personalRules))&&(!l.effectiveAuthorization||nf(l.effectiveAuthorization,l.role==="admin"));return s=>o?rf(l,s,!0):{allowed:!1,source:"none"}}function rf(r,l,o){let s=ef.find(b=>b.id===l.module);if(!s||!s.actions.includes(l.action)||!o&&r.personalRules!==void 0&&!eu(r.personalRules))return{allowed:!1,source:"none"};if(l.module==="inventory"&&l.action==="borrow"){let b=r.effectiveAuthorization;if(b&&!o&&!nf(b,r.role==="admin"))return{allowed:!1,source:"none"};let v=(b?[...b.overrides.rules,...b.baseline.rules,...(b.baseline.grantSnapshots||[]).flatMap(A=>[...A.baseline.rules,...A.overrides.rules,...(A.overrideLayers||[]).flatMap($=>$.rules)])]:r.personalRules||[]).filter(A=>A.module==="inventory"&&A.actions.includes("borrow")),k=ra(l.building),y=Ra(l.specialty);if(v.length&&k.length&&y.length&&k.length*y.length>1){let A=k.flatMap($=>y.map(w=>rf(r,{...l,building:$,specialty:w},!0)));return A.find($=>!$.allowed)||A[0]}v.some(A=>Tl(A,l)||tf(A,l))||(l={...l,action:"create"})}if(r.effectiveAuthorization)return yx(r,l,o);let c=r.personalRules||[],d=c.filter(b=>Tl(b,l)),f=ra(l.building),h=Ra(l.specialty);if(s.scoped&&c.some(b=>b.module===l.module&&b.actions.includes(l.action)&&(b.buildings!==null&&!f.length||b.specialties!==null&&!h.length)))return{allowed:!1,source:"none"};let m=s.scoped&&f.length&&h.length?f.flatMap(b=>h.map(v=>({...l,building:b,specialty:v}))):[l];return m.some(b=>c.some(v=>v.effect==="deny"&&Tl(v,b)))?{allowed:!1,source:"deny"}:m.every(b=>Go(r,b)||c.some(v=>v.effect==="allow"&&Tl(v,b)))?{allowed:!0,source:d.some(b=>b.effect==="allow")||!Go(r,l)?"allow":"role"}:{allowed:!1,source:"none"}}function yx(r,l,o=!1){let s=r.effectiveAuthorization,c=ta(l.module);if(!o&&!nf(s,r.role==="admin"))return{allowed:!1,source:"none"};if(r.role==="admin")return{allowed:!0,source:"role"};let d=ra(l.building),f=Ra(l.specialty),h=s.baseline.grantSnapshots||[],m=(c.scoped&&d.length&&f.length?d.flatMap(b=>f.map(v=>({...l,building:b,specialty:v}))):[l]).map(b=>{let v=zg(s.overrides,b,r,s.baseline);if(v)return v;let k=[Pg(s.baseline,r,b),...h.map(y=>{let A={...r,purchaseBuilding:y.scope.building,buildings:y.scope.buildings,specialties:y.scope.specialties};for(let $ of[...y.overrideLayers||[]].reverse().concat([y.overrides])){let w=zg($,b,A,y.baseline);if(w)return w}return Pg(y.baseline,A,b)})];return k.find(y=>y.allowed)||k.find(y=>y.source==="deny")||{allowed:!1,source:"none"}});return m.some(b=>!b.allowed)?{allowed:!1,source:m.some(b=>b.source==="deny")?"deny":"none"}:{allowed:!0,source:m.some(b=>b.source==="allow")?"allow":"role"}}function Tg(r,l){return!!r&&eu(r.rules)&&Pd(r.pages)&&(r.nativeRole===null||ux.includes(r.nativeRole))&&(l||r.nativeRole!=="admin")}function bd(r){return!!r&&eu(r.rules)&&Pd(r.allowPages)&&Pd(r.denyPages)}function nf(r,l=!1){if(!r||!["follow","independent"].includes(r.mode)||!Tg(r.baseline,l)||!bd(r.overrides))return!1;let o=r.baseline.grantSnapshots;return o===void 0||Array.isArray(o)&&o.length<=8&&o.every(s=>{var c;return!!s&&Tg(s.baseline,l)&&!("grantSnapshots"in s.baseline)&&bd(s.overrides)&&(s.overrideLayers===void 0||Array.isArray(s.overrideLayers)&&s.overrideLayers.length<=8&&s.overrideLayers.every(bd))&&!!s.scope&&sx(s.baseline.nativeRole||"guest",s.scope.building,s.scope.buildings)&&(s.scope.specialties===void 0||Ld(s.scope.specialties,Zs))&&(!["professional_admin","professional_engineer"].includes(s.baseline.nativeRole||"")||!!((c=s.scope.specialties)!=null&&c.length))})}function pv(r,l,o){let s=ta(o.module);return o.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(o.module)?r.nativeRole!==null&&Go({...l,role:r.nativeRole},o):!s.scoped||o.module==="exhaust_valves"?!0:r.nativeRole===null?!1:hv(r,l,o)}function hv(r,l,o){if(r.nativeRole===null||!ta(o.module).scoped)return!0;let s=l.buildings||(l.purchaseBuilding?[l.purchaseBuilding]:[]),c=ra(o.building),d=Ra(o.specialty);return(!sv(r.nativeRole)||c.length>0&&c.every(f=>s.includes(f)))&&(!["professional_admin","professional_engineer"].includes(r.nativeRole)||d.length>0&&d.every(f=>{var h;return(h=l.specialties)==null?void 0:h.includes(f)}))}function zg(r,l,o,s){let c=ta(l.module).page,d=r.rules.filter(f=>Tl(f,l));if(r.denyPages.includes(c)||r.rules.some(f=>tf(f,l)))return{allowed:!1,source:"deny"};if(d.some(f=>f.effect==="allow"))return{allowed:!0,source:"allow"};if(l.action==="read"&&r.allowPages.includes(c)&&pv(s,o,l))return{allowed:!0,source:"allow"}}function Pg(r,l,o){let s=r.rules.filter(d=>Tl(d,o));if(r.rules.some(d=>tf(d,o)))return{allowed:!1,source:"deny"};if(s.some(d=>d.effect==="allow")&&hv(r,l,o))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(o.module)){let d=r.nativeRole!==null&&Go({...l,role:r.nativeRole},o);return{allowed:d,source:d?"role":"none"}}let c=o.action==="read"?r.pages.includes(ta(o.module).page)&&pv(r,l,o):r.nativeRole!==null&&Go({...l,role:r.nativeRole},o);return{allowed:c,source:c?"role":"none"}}function kx(r,l){return wx(bx(r),l)}function wx(r,l){return ta(l.module)?ta(l.module).scoped?Ys.some(o=>Zs.some(s=>r({...l,building:o,specialty:s}).allowed)):r(l).allowed:!1}function ja(r,l,o){return!r.effectiveAuthorization||r.stocktakeReadOnly&&l!=="read"&&l!=="export"?!1:o?vx(r,{module:"stocktake",action:l,building:o.building,specialty:o.specialty}).allowed:kx(r,{module:"stocktake",action:l})}function Aa(r,l,o){return ja(r,l)&&o.every(s=>ja(r,l,s.inventory))}function mv(r,l){if(!(l!=null&&l.latestBulk))return!1;let o=l.latestBulk.recordIds;if(!o)return Aa(r,"delete",l.lines);if(o.length!==l.latestBulk.count||new Set(o).size!==o.length)return!1;let s=o.map(c=>l.lines.find(d=>d.inventory.recordId===c));return s.every(c=>!!c)&&Aa(r,"delete",s)}var xe=ne(Fe(),1),Lg=ne(Fe()),xx=r=>r.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),Ex=r=>r.replace(/^([A-Z])|[\s-_]+(\w)/g,(l,o,s)=>s?s.toUpperCase():o.toLowerCase()),Ig=r=>{let l=Ex(r);return l.charAt(0).toUpperCase()+l.slice(1)},gv=(...r)=>r.filter((l,o,s)=>!!l&&l.trim()!==""&&s.indexOf(l)===o).join(" ").trim(),Cx=r=>{for(let l in r)if(l.startsWith("aria-")||l==="role"||l==="title")return!0},yd=ne(Fe()),Sx={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"},Fx=(0,yd.forwardRef)(({color:r="currentColor",size:l=24,strokeWidth:o=2,absoluteStrokeWidth:s,className:c="",children:d,iconNode:f,...h},m)=>(0,yd.createElement)("svg",{ref:m,...Sx,width:l,height:l,stroke:r,strokeWidth:s?Number(o)*24/Number(l):o,className:gv("lucide",c),...!d&&!Cx(h)&&{"aria-hidden":"true"},...h},[...f.map(([b,v])=>(0,yd.createElement)(b,v)),...Array.isArray(d)?d:[d]])),or=(r,l)=>{let o=(0,Lg.forwardRef)(({className:s,...c},d)=>(0,Lg.createElement)(Fx,{ref:d,iconNode:l,className:gv(`lucide-${xx(Ig(r))}`,`lucide-${r}`,s),...c}));return o.displayName=Ig(r),o},Dx=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],Ax=or("arrow-left",Dx),Bx=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],_x=or("camera",Bx),Nx=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],vv=or("chevron-left",Nx),Rx=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],bv=or("chevron-right",Rx),jx=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],Id=or("clipboard-check",jx),Ox=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],Tx=or("download",Ox),zx=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],Px=or("image-off",zx),Lx=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],Ix=or("images",Lx),Mx=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],$x=or("list-restart",Mx),Ux=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],Ol=or("loader-circle",Ux),qx=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],Hx=or("refresh-cw",qx),Vx=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],Wx=or("rotate-cw",Vx),Kx=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Qx=or("search",Kx),Gx=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],yv=or("x",Gx),Hl=ne(Fe(),1),Vl=ne(st(),1),kv=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Kt("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",r),...l}));kv.displayName="Card";var wv=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Kt("flex flex-col space-y-1.5 p-6",r),...l}));wv.displayName="CardHeader";var Xx=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Kt("text-2xl font-semibold leading-none tracking-tight",r),...l}));Xx.displayName="CardTitle";var Jx=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Kt("text-sm text-muted-foreground",r),...l}));Jx.displayName="CardDescription";var Yx=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Kt("p-6 pt-0",r),...l}));Yx.displayName="CardContent";var Zx=Hl.forwardRef(({className:r,...l},o)=>(0,Vl.jsx)("div",{ref:o,className:Kt("flex items-center p-6 pt-0",r),...l}));Zx.displayName="CardFooter";var e2=ne(st(),1),t2=b0("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function Wo({className:r,variant:l,color:o,asChild:s=!1,...c}){return(0,e2.jsx)(s?g0:"span",{"data-slot":"badge",className:Kt(t2({variant:l,color:o}),r),...c})}var Bl=ne(st(),1);function r2({title:r,updatedAt:l,actions:o}){return(0,Bl.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,Bl.jsxs)("div",{className:"flex items-center gap-3",children:[(0,Bl.jsx)(Id,{"aria-hidden":"true",className:"size-7"}),(0,Bl.jsxs)("div",{children:[(0,Bl.jsx)("h1",{className:"text-xl font-semibold",children:r}),(0,Bl.jsxs)("p",{className:"text-xs text-blue-100",children:["数据更新时间：",l]})]})]}),o]})}var ti="/api/inventory-management/stocktake";function Mg(r,l,o){let s=new URLSearchParams({...r,id:l,variant:o});return`${ti}/photo?${s}`}async function n2(r,l,o,s,c){let d=new FormData;for(let[h,m]of Object.entries({...r,source:o,clientMutationId:s}))d.append(h,m);d.append("file",l);let{data:f}=await na({url:`${ti}/photo`,method:"POST",data:d,timeout:9e4,signal:c});if(typeof(f==null?void 0:f.id)!="string"||!f.id||f.source!==o||typeof f.uploadedAt!="string"||!Number.isFinite(Date.parse(f.uploadedAt))||typeof f.uploadedBy!="string"||!f.uploadedBy)throw new Error("未取得照片保存回执，可使用原请求重试");return f}async function ri(r,l){return(await na({url:`${ti}/${r}`,method:"GET",params:l,timeout:2e4})).data}async function Wl(r,l,o=2e4){return(await na({url:`${ti}/${r}`,method:"POST",data:l,timeout:o})).data}async function a2(r){let l=await na({url:`${ti}/people`,method:"GET",params:{query:r,limit:30},timeout:6e4});if(!Array.isArray(l.data))throw new Error("盘点人员搜索返回格式无效");return l.data}var $g=r=>ri("overview",{month:r}),l2=(r,l,o)=>ri("export",{month:r,building:l,scope:o});async function Us(r,l,o="sample"){let s=await ri("sheet",{month:r,building:l,scope:o});if(s===""||s===null)return null;if(!s||typeof s!="object"||!Array.isArray(s.lines))throw new Error("盘点清单返回格式异常，请重试");if(s.month!==r||s.building!==l||(s.scope??"sample")!==o)throw new Error("返回的清单与所选月份、楼栋或盘点类型不一致，请刷新重试");return s.scope?s:{...s,scope:o}}var o2=r=>Wl("generate",r),xv=r=>ri("bulk-status",{id:r.id,month:r.month,building:r.building});async function Ev(r,l){let o=Date.now()+12e4;for(;;){if(l==null||l(r),r.status==="error")throw new Error(r.error||"批量确认失败，请保留草稿并重试");if(r.status==="success"){let s=await Us(r.month,r.building,"review");if(!s)throw new Error("批量确认结果读取失败，请重新查询");return s}if(!["queued","running"].includes(r.status))throw new Error("批量确认任务返回格式异常");if(Date.now()>=o)throw new Error("任务仍在后台处理，请保留草稿并查询原任务结果");await new Promise(s=>setTimeout(s,2e3));try{r=await xv(r)}catch{throw new Error("任务结果查询失败，原任务继续处理，请保留草稿并重新查询")}}}async function i2(r,l){let o;try{o=await Wl("bulk-confirm",r)}catch(s){try{o=await xv({...r,id:r.clientMutationId})}catch{throw s}}return"lines"in o&&Array.isArray(o.lines)?o:Ev(o,l)}var s2=r=>Wl("bulk-undo",r),u2=(r,l,o)=>ri("sync-status",{month:r,building:l,scope:o}),c2=r=>Wl("retry-sync",r);async function d2(r,l){var o,s;try{return await Wl(r,l,35e3)}catch(c){let d=c;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((d==null?void 0:d.code)||"")&&(d==null?void 0:d.name)!=="TimeoutError"&&![502,503,504].includes(((o=d==null?void 0:d.response)==null?void 0:o.status)||0))throw c;let f=await Us(l.month,l.building,l.scope).catch(()=>null),h=f==null?void 0:f.lines.find(m=>m.inventory.recordId===l.recordId);if(f&&(h==null?void 0:h.version)===l.expectedVersion+1&&((s=h.sync)==null?void 0:s.clientMutationId)===l.clientMutationId&&h.sync.version===h.version)return{line:h,sheetVersion:f.version};throw c}}var f2=r=>Wl("complete",r);function p2(r){var l;return JSON.stringify([r.accountId||r.principalFingerprint||"",((l=r.impersonation)==null?void 0:l.actorAccountId)||"",r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]])}var h2="inventory-stocktake-drafts:v1:";function m2(r){let l=2166136261;for(let o=0;o<r.length;o++)l=Math.imul(l^r.charCodeAt(o),16777619);return(l>>>0).toString(16)}function kn(r){return!!(r&&typeof r=="object"&&!Array.isArray(r))}function kd(r){return!kn(r)||typeof r.quantity!="string"||r.quantity.length>100||typeof r.note!="string"||r.note.length>1e3||typeof r.dirty!="boolean"||r.baseVersion!==void 0&&(!Number.isSafeInteger(r.baseVersion)||r.baseVersion<0)||r.quantityUnit!==void 0&&typeof r.quantityUnit!="string"||r.person!==null&&(!kn(r.person)||typeof r.person.recordId!="string"||typeof r.person.openId!="string"||typeof r.person.name!="string")?!1:r.retry===null||kn(r.retry)&&typeof r.retry.signature=="string"&&kn(r.retry.request)&&typeof r.retry.request.clientMutationId=="string"&&!!r.retry.request.clientMutationId}function Ug(r,l){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(r))return!1;if(!l.retry)return!0;try{let[o,s]=JSON.parse(l.retry.signature),{clientMutationId:c,...d}=l.retry.request;return["draft","confirm","refresh-line"].includes(o)&&JSON.stringify(s)===JSON.stringify(d)&&r===`${d.scope||"sample"}:${d.month}:${d.building}:${d.recordId}`}catch{return!1}}function qg(r,l){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(r)||!kn(l))return!1;if(l.retry!==null){if(!kn(l.retry)||!kn(l.retry.request)||typeof l.retry.signature!="string")return!1;let{clientMutationId:o,...s}=l.retry.request;if(typeof o!="string"||!o||!Number.isSafeInteger(s.expectedVersion)||!Array.isArray(s.lines)||!s.lines.length||s.scope!=="review"||r!==`bulk:review:${s.month}:${s.building}`||JSON.stringify(s)!==l.retry.signature)return!1}return l.accepted!==null&&(!kn(l.accepted)||typeof l.accepted.id!="string"||!l.accepted.id||r!==`bulk:review:${l.accepted.month}:${l.accepted.building}`||!["queued","running","success","error"].includes(l.accepted.status))?!1:!!(l.retry||l.accepted)}var rr=class extends Map{constructor(r,l){var s;super(),Qn(this,"errors",new Map),Qn(this,"blocked",new Map),Qn(this,"tasks",new Map),Qn(this,"owner"),Qn(this,"permission"),Qn(this,"prefix"),Qn(this,"storage"),Qn(this,"hasIdentity"),this.hasIdentity=!!(r.accountId||r.principalFingerprint),this.owner=JSON.stringify([r.accountId||r.principalFingerprint||"",((s=r.impersonation)==null?void 0:s.actorAccountId)||""]),this.permission=JSON.stringify([r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]]);let o=h2+encodeURIComponent(this.owner)+":";this.prefix=o+m2(this.permission)+":";try{this.storage=l===void 0?window.sessionStorage:l}catch{this.storage=null}if(!(!this.storage||!r.accountId&&!r.principalFingerprint))try{for(let c=0;c<this.storage.length;c++){let d=this.storage.key(c);if(d!=null&&d.startsWith(o))try{let f=JSON.parse(this.storage.getItem(d)||"null");if(!kn(f)||f.version!==1||f.owner!==this.owner||typeof f.key!="string")throw new Error("invalid");if(f.permission!==this.permission){this.blocked.set(f.key,[...this.blocked.get(f.key)||[],d]);continue}if(d!==this.prefix+encodeURIComponent(f.key))throw new Error("invalid");if(f.key.startsWith("bulk:")&&qg(f.key,f.value))this.tasks.set(f.key,f.value);else if(kd(f.value)&&Ug(f.key,f.value))super.set(f.key,f.value);else throw new Error("invalid")}catch{this.errors.set("*","盘点恢复记录无法核验，原记录已保留，请联系管理员核对后继续")}}}catch{this.errors.set("*","本浏览器暂不能读取盘点草稿，请保留页面后重试")}}issue(r){return this.errors.get("*")||this.errors.get(r)||(this.blocked.has(r)?"该条盘点有权限变更前的未完成请求，请联系管理员核对；原记录已保留":"")}recoveryBlocked(r){return this.errors.has("*")||this.blocked.has(r)}write(r,l){if(!this.recoveryBlocked(r))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let o=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:r,value:l});if(o.length>2e6)throw new Error("too large");let s=this.prefix+encodeURIComponent(r);if(this.storage.setItem(s,o),this.storage.getItem(s)!==o)throw new Error("readback");this.errors.delete(r)}catch{this.errors.set(r,"盘点草稿未能安全保存到浏览器，请保留页面并重试；本次不会提交")}}set(r,l){return!kd(l)||!Ug(r,l)?(this.errors.set(r,"盘点草稿格式无效，未提交"),this):(this.write(r,l),super.set(r,l),this)}delete(r){if(this.recoveryBlocked(r))return!1;try{if(!this.storage)throw new Error("storage unavailable");let l=this.prefix+encodeURIComponent(r);if(this.storage.removeItem(l),this.storage.getItem(l)!==null)throw new Error("remove readback failed");this.errors.delete(r)}catch{return this.errors.set(r,"本地草稿未能清理，原内容已保留，请重试"),!1}return super.delete(r)}canDiscardObsoleteDraft(r){let l=this.blocked.get(r);if(!(l!=null&&l.length)||!this.storage||this.errors.has("*")||r.startsWith("bulk:"))return!1;try{return l.every(o=>{let s=JSON.parse(this.storage.getItem(o)||"null");return(s==null?void 0:s.owner)===this.owner&&s.key===r&&kd(s.value)&&s.value.retry===null})}catch{return!1}}discardObsoleteDraft(r){if(!this.canDiscardObsoleteDraft(r))return!1;try{for(let l of this.blocked.get(r)||[])if(this.storage.removeItem(l),this.storage.getItem(l)!==null)return!1;return this.blocked.delete(r),this.errors.delete(r),!0}catch{return!1}}clearConfirmed(r){var l;try{for(let o of this.blocked.get(r)||[])(l=this.storage)==null||l.removeItem(o);this.blocked.delete(r)}catch{this.errors.set(r,"已确认结果的旧恢复记录清理失败，请刷新核对");return}this.delete(r)}saveTask(r,l){if(!qg(r,l)){this.errors.set(r,"原批量盘点请求格式无法核验，已保留原记录");return}this.write(r,l),this.tasks.set(r,l)}readTask(r){return this.issue(r)?null:this.tasks.get(r)||null}deleteTask(r){this.delete(r),this.tasks.delete(r)}assertSaved(r){let l=this.issue(r);if(l)throw new Error(l);if(!this.storage)throw new Error("盘点请求无法安全保存，本次未提交")}};function g2(r,l,o,s){return o||{signature:JSON.stringify([r,l]),request:{...l,clientMutationId:s()}}}function v2(r,l,o,s){if(o.status==="confirmed"){r instanceof rr?r.clearConfirmed(l):r.delete(l);return}let c=c0(o,s);c?r.set(l,{...s,baseVersion:o.version,quantityUnit:o.inventory.unit,dirty:c,retry:null}):r.delete(l)}function b2(r,l,o){var s;return!o||(s=r.get(l))!=null&&s.retry||r instanceof rr&&r.recoveryBlocked(l)?!1:(r.delete(l),!r.has(l)&&!(r instanceof rr&&r.issue(l)))}var tr=ne(Fe(),1),gn=ne(Fe(),1),vn=ne(st(),1);function Cv({value:r,onChange:l,search:o,disabled:s,label:c}){let[d,f]=(0,gn.useState)(""),[h,m]=(0,gn.useState)([]),[b,v]=(0,gn.useState)("idle"),[k,y]=(0,gn.useState)(!1),[A,$]=(0,gn.useState)(0),w=(0,gn.useRef)(0),C=(0,gn.useId)();return(0,gn.useEffect)(()=>{r&&(f(""),y(!1))},[r]),(0,gn.useEffect)(()=>{let D=++w.current;if(!k||r||!d.trim()){v("idle");return}v("loading"),m([]);let P=window.setTimeout(()=>{o(d.trim()).then(W=>{w.current===D&&(m(W),v("ready"))}).catch(()=>{w.current===D&&v("error")})},180);return()=>{window.clearTimeout(P),w.current===D&&w.current++}},[d,k,r,o,A]),(0,vn.jsxs)("div",{className:"stocktake-person",onBlur:D=>{D.currentTarget.contains(D.relatedTarget)||y(!1)},children:[(0,vn.jsx)(Pl,{"aria-label":c,role:"combobox","aria-expanded":k&&!r&&!!d.trim(),"aria-controls":C,"aria-autocomplete":"list",value:(r==null?void 0:r.name)??d,disabled:s,placeholder:"姓名 / 工号",autoComplete:"off",onFocus:()=>y(!0),onKeyDown:D=>{D.key==="Escape"&&y(!1)},onChange:D=>{w.current++,f(D.target.value),y(!0),l(null)}}),k&&!r&&d.trim()&&(0,vn.jsxs)("div",{id:C,className:"stocktake-person-results",role:"listbox","aria-label":"在职员工",children:[b==="loading"&&(0,vn.jsx)("p",{role:"status",children:"查找中…"}),b==="error"&&(0,vn.jsx)("button",{type:"button",onClick:()=>$(D=>D+1),children:"搜索失败，重试"}),b==="ready"&&(h.length?h.map(D=>(0,vn.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{w.current++,l(D),f(""),y(!1)},children:[(0,vn.jsx)("span",{children:D.name}),(0,vn.jsx)("small",{children:[D.employeeNo,D.building,D.position].filter(Boolean).join(" · ")})]},`${D.recordId}:${D.openId}`)):(0,vn.jsx)("p",{children:"无匹配在职员工"}))]})]})}var Tr=ne(Fe(),1),Rs=ne(Fe(),1),y2=ne(Vs(),1),ht=ne(Fe(),1);function ea(r,l,{checkForDefaultPrevented:o=!0}={}){return function(s){if(r==null||r(s),o===!1||!s.defaultPrevented)return l==null?void 0:l(s)}}var yn=ne(Fe(),1),Sv=ne(st(),1);function k2(r,l){let o=yn.createContext(l),s=d=>{let{children:f,...h}=d,m=yn.useMemo(()=>h,Object.values(h));return(0,Sv.jsx)(o.Provider,{value:m,children:f})};s.displayName=r+"Provider";function c(d){let f=yn.useContext(o);if(f)return f;if(l!==void 0)return l;throw new Error(`\`${d}\` must be used within \`${r}\``)}return[s,c]}function w2(r,l=[]){let o=[];function s(d,f){let h=yn.createContext(f),m=o.length;o=[...o,f];let b=k=>{var D;let{scope:y,children:A,...$}=k,w=((D=y==null?void 0:y[r])==null?void 0:D[m])||h,C=yn.useMemo(()=>$,Object.values($));return(0,Sv.jsx)(w.Provider,{value:C,children:A})};b.displayName=d+"Provider";function v(k,y){var w;let A=((w=y==null?void 0:y[r])==null?void 0:w[m])||h,$=yn.useContext(A);if($)return $;if(f!==void 0)return f;throw new Error(`\`${k}\` must be used within \`${d}\``)}return[b,v]}let c=()=>{let d=o.map(f=>yn.createContext(f));return function(f){let h=(f==null?void 0:f[r])||d;return yn.useMemo(()=>({[`__scope${r}`]:{...f,[r]:h}}),[f,h])}};return c.scopeName=r,[s,x2(c,...l)]}function x2(...r){let l=r[0];if(r.length===1)return l;let o=()=>{let s=r.map(c=>({useScope:c(),scopeName:c.scopeName}));return function(c){let d=s.reduce((f,{useScope:h,scopeName:m})=>{let b=h(c)[`__scope${m}`];return{...f,...b}},{});return yn.useMemo(()=>({[`__scope${l.scopeName}`]:d}),[d])}};return o.scopeName=l.scopeName,o}var Fv=ne(Fe(),1),E2=ne(Fe(),1),Xo=globalThis!=null&&globalThis.document?E2.useLayoutEffect:()=>{},C2=Fv[" useId ".trim().toString()]||(()=>{}),S2=0;function wd(r){let[l,o]=Fv.useState(C2());return Xo(()=>{o(s=>s??String(S2++))},[r]),r||(l?`radix-${l}`:"")}var Zn=ne(Fe(),1);ne(Fe(),1);var F2=Zn[" useInsertionEffect ".trim().toString()]||Xo;function D2({prop:r,defaultProp:l,onChange:o=()=>{},caller:s}){let[c,d,f]=A2({defaultProp:l,onChange:o}),h=r!==void 0,m=h?r:c;{let v=Zn.useRef(r!==void 0);Zn.useEffect(()=>{let k=v.current;k!==h&&console.warn(`${s} is changing from ${k?"controlled":"uncontrolled"} to ${h?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),v.current=h},[h,s])}let b=Zn.useCallback(v=>{var k;if(h){let y=B2(v)?v(r):v;y!==r&&((k=f.current)==null||k.call(f,y))}else d(v)},[h,r,d,f]);return[m,b]}function A2({defaultProp:r,onChange:l}){let[o,s]=Zn.useState(r),c=Zn.useRef(o),d=Zn.useRef(l);return F2(()=>{d.current=l},[l]),Zn.useEffect(()=>{var f;c.current!==o&&((f=d.current)==null||f.call(d,o),c.current=o)},[o,c]),[o,s,d]}function B2(r){return typeof r=="function"}var Mt=ne(Fe(),1),_2=ne(Fe(),1),N2=ne(Vs(),1),nr=ne(Fe(),1),Hg=ne(st(),1);function R2(r){let l=j2(r),o=nr.forwardRef((s,c)=>{let{children:d,...f}=s,h=nr.Children.toArray(d),m=h.find(T2);if(m){let b=m.props.children,v=h.map(k=>k===m?nr.Children.count(b)>1?nr.Children.only(null):nr.isValidElement(b)?b.props.children:null:k);return(0,Hg.jsx)(l,{...f,ref:c,children:nr.isValidElement(b)?nr.cloneElement(b,void 0,v):null})}return(0,Hg.jsx)(l,{...f,ref:c,children:d})});return o.displayName=`${r}.Slot`,o}function j2(r){let l=nr.forwardRef((o,s)=>{let{children:c,...d}=o;if(nr.isValidElement(c)){let f=P2(c),h=z2(d,c.props);return c.type!==nr.Fragment&&(h.ref=s?Ks(s,f):f),nr.cloneElement(c,h)}return nr.Children.count(c)>1?nr.Children.only(null):null});return l.displayName=`${r}.SlotClone`,l}var O2=Symbol("radix.slottable");function T2(r){return nr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===O2}function z2(r,l){let o={...l};for(let s in l){let c=r[s],d=l[s];/^on[A-Z]/.test(s)?c&&d?o[s]=(...f)=>{let h=d(...f);return c(...f),h}:c&&(o[s]=c):s==="style"?o[s]={...c,...d}:s==="className"&&(o[s]=[c,d].filter(Boolean).join(" "))}return{...r,...o}}function P2(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}var L2=ne(st(),1),I2=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],wn=I2.reduce((r,l)=>{let o=R2(`Primitive.${l}`),s=_2.forwardRef((c,d)=>{let{asChild:f,...h}=c,m=f?o:l;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,L2.jsx)(m,{...h,ref:d})});return s.displayName=`Primitive.${l}`,{...r,[l]:s}},{});function M2(r,l){r&&N2.flushSync(()=>r.dispatchEvent(l))}var xd=ne(Fe(),1);function Jo(r){let l=xd.useRef(r);return xd.useEffect(()=>{l.current=r}),xd.useMemo(()=>(...o)=>{var s;return(s=l.current)==null?void 0:s.call(l,...o)},[])}var $2=ne(Fe(),1);function U2(r,l=globalThis==null?void 0:globalThis.document){let o=Jo(r);$2.useEffect(()=>{let s=c=>{c.key==="Escape"&&o(c)};return l.addEventListener("keydown",s,{capture:!0}),()=>l.removeEventListener("keydown",s,{capture:!0})},[o,l])}var Dv=ne(st(),1),q2="DismissableLayer",Md="dismissableLayer.update",H2="dismissableLayer.pointerDownOutside",V2="dismissableLayer.focusOutside",Vg,Av=Mt.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Bv=Mt.forwardRef((r,l)=>{let{disableOutsidePointerEvents:o=!1,onEscapeKeyDown:s,onPointerDownOutside:c,onFocusOutside:d,onInteractOutside:f,onDismiss:h,...m}=r,b=Mt.useContext(Av),[v,k]=Mt.useState(null),y=(v==null?void 0:v.ownerDocument)??(globalThis==null?void 0:globalThis.document),[,A]=Mt.useState({}),$=Ta(l,ee=>k(ee)),w=Array.from(b.layers),[C]=[...b.layersWithOutsidePointerEventsDisabled].slice(-1),D=w.indexOf(C),P=v?w.indexOf(v):-1,W=b.layersWithOutsidePointerEventsDisabled.size>0,Q=P>=D,re=Q2(ee=>{let q=ee.target,de=[...b.branches].some(ke=>ke.contains(q));!Q||de||(c==null||c(ee),f==null||f(ee),ee.defaultPrevented||(h==null||h()))},y),Z=G2(ee=>{let q=ee.target;[...b.branches].some(de=>de.contains(q))||(d==null||d(ee),f==null||f(ee),ee.defaultPrevented||(h==null||h()))},y);return U2(ee=>{P===b.layers.size-1&&(s==null||s(ee),!ee.defaultPrevented&&h&&(ee.preventDefault(),h()))},y),Mt.useEffect(()=>{if(v)return o&&(b.layersWithOutsidePointerEventsDisabled.size===0&&(Vg=y.body.style.pointerEvents,y.body.style.pointerEvents="none"),b.layersWithOutsidePointerEventsDisabled.add(v)),b.layers.add(v),Wg(),()=>{o&&b.layersWithOutsidePointerEventsDisabled.size===1&&(y.body.style.pointerEvents=Vg)}},[v,y,o,b]),Mt.useEffect(()=>()=>{v&&(b.layers.delete(v),b.layersWithOutsidePointerEventsDisabled.delete(v),Wg())},[v,b]),Mt.useEffect(()=>{let ee=()=>A({});return document.addEventListener(Md,ee),()=>document.removeEventListener(Md,ee)},[]),(0,Dv.jsx)(wn.div,{...m,ref:$,style:{pointerEvents:W?Q?"auto":"none":void 0,...r.style},onFocusCapture:ea(r.onFocusCapture,Z.onFocusCapture),onBlurCapture:ea(r.onBlurCapture,Z.onBlurCapture),onPointerDownCapture:ea(r.onPointerDownCapture,re.onPointerDownCapture)})});Bv.displayName=q2;var W2="DismissableLayerBranch",K2=Mt.forwardRef((r,l)=>{let o=Mt.useContext(Av),s=Mt.useRef(null),c=Ta(l,s);return Mt.useEffect(()=>{let d=s.current;if(d)return o.branches.add(d),()=>{o.branches.delete(d)}},[o.branches]),(0,Dv.jsx)(wn.div,{...r,ref:c})});K2.displayName=W2;function Q2(r,l=globalThis==null?void 0:globalThis.document){let o=Jo(r),s=Mt.useRef(!1),c=Mt.useRef(()=>{});return Mt.useEffect(()=>{let d=h=>{if(h.target&&!s.current){let m=function(){_v(H2,o,b,{discrete:!0})},b={originalEvent:h};h.pointerType==="touch"?(l.removeEventListener("click",c.current),c.current=m,l.addEventListener("click",c.current,{once:!0})):m()}else l.removeEventListener("click",c.current);s.current=!1},f=window.setTimeout(()=>{l.addEventListener("pointerdown",d)},0);return()=>{window.clearTimeout(f),l.removeEventListener("pointerdown",d),l.removeEventListener("click",c.current)}},[l,o]),{onPointerDownCapture:()=>s.current=!0}}function G2(r,l=globalThis==null?void 0:globalThis.document){let o=Jo(r),s=Mt.useRef(!1);return Mt.useEffect(()=>{let c=d=>{d.target&&!s.current&&_v(V2,o,{originalEvent:d},{discrete:!1})};return l.addEventListener("focusin",c),()=>l.removeEventListener("focusin",c)},[l,o]),{onFocusCapture:()=>s.current=!0,onBlurCapture:()=>s.current=!1}}function Wg(){let r=new CustomEvent(Md);document.dispatchEvent(r)}function _v(r,l,o,{discrete:s}){let c=o.originalEvent.target,d=new CustomEvent(r,{bubbles:!1,cancelable:!0,detail:o});l&&c.addEventListener(r,l,{once:!0}),s?M2(c,d):c.dispatchEvent(d)}var Fa=ne(Fe(),1),X2=ne(st(),1),Ed="focusScope.autoFocusOnMount",Cd="focusScope.autoFocusOnUnmount",Kg={bubbles:!1,cancelable:!0},J2="FocusScope",Nv=Fa.forwardRef((r,l)=>{let{loop:o=!1,trapped:s=!1,onMountAutoFocus:c,onUnmountAutoFocus:d,...f}=r,[h,m]=Fa.useState(null),b=Jo(c),v=Jo(d),k=Fa.useRef(null),y=Ta(l,w=>m(w)),A=Fa.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Fa.useEffect(()=>{if(s){let w=function(W){if(A.paused||!h)return;let Q=W.target;h.contains(Q)?k.current=Q:Jn(k.current,{select:!0})},C=function(W){if(A.paused||!h)return;let Q=W.relatedTarget;Q!==null&&(h.contains(Q)||Jn(k.current,{select:!0}))},D=function(W){if(document.activeElement===document.body)for(let Q of W)Q.removedNodes.length>0&&Jn(h)};document.addEventListener("focusin",w),document.addEventListener("focusout",C);let P=new MutationObserver(D);return h&&P.observe(h,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",w),document.removeEventListener("focusout",C),P.disconnect()}}},[s,h,A.paused]),Fa.useEffect(()=>{if(h){Gg.add(A);let w=document.activeElement;if(!h.contains(w)){let C=new CustomEvent(Ed,Kg);h.addEventListener(Ed,b),h.dispatchEvent(C),C.defaultPrevented||(Y2(n6(Rv(h)),{select:!0}),document.activeElement===w&&Jn(h))}return()=>{h.removeEventListener(Ed,b),setTimeout(()=>{let C=new CustomEvent(Cd,Kg);h.addEventListener(Cd,v),h.dispatchEvent(C),C.defaultPrevented||Jn(w??document.body,{select:!0}),h.removeEventListener(Cd,v),Gg.remove(A)},0)}}},[h,b,v,A]);let $=Fa.useCallback(w=>{if(!o&&!s||A.paused)return;let C=w.key==="Tab"&&!w.altKey&&!w.ctrlKey&&!w.metaKey,D=document.activeElement;if(C&&D){let P=w.currentTarget,[W,Q]=Z2(P);W&&Q?!w.shiftKey&&D===Q?(w.preventDefault(),o&&Jn(W,{select:!0})):w.shiftKey&&D===W&&(w.preventDefault(),o&&Jn(Q,{select:!0})):D===P&&w.preventDefault()}},[o,s,A.paused]);return(0,X2.jsx)(wn.div,{tabIndex:-1,...f,ref:y,onKeyDown:$})});Nv.displayName=J2;function Y2(r,{select:l=!1}={}){let o=document.activeElement;for(let s of r)if(Jn(s,{select:l}),document.activeElement!==o)return}function Z2(r){let l=Rv(r),o=Qg(l,r),s=Qg(l.reverse(),r);return[o,s]}function Rv(r){let l=[],o=document.createTreeWalker(r,NodeFilter.SHOW_ELEMENT,{acceptNode:s=>{let c=s.tagName==="INPUT"&&s.type==="hidden";return s.disabled||s.hidden||c?NodeFilter.FILTER_SKIP:s.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;o.nextNode();)l.push(o.currentNode);return l}function Qg(r,l){for(let o of r)if(!e6(o,{upTo:l}))return o}function e6(r,{upTo:l}){if(getComputedStyle(r).visibility==="hidden")return!0;for(;r;){if(l!==void 0&&r===l)return!1;if(getComputedStyle(r).display==="none")return!0;r=r.parentElement}return!1}function t6(r){return r instanceof HTMLInputElement&&"select"in r}function Jn(r,{select:l=!1}={}){if(r&&r.focus){let o=document.activeElement;r.focus({preventScroll:!0}),r!==o&&t6(r)&&l&&r.select()}}var Gg=r6();function r6(){let r=[];return{add(l){let o=r[0];l!==o&&(o==null||o.pause()),r=Xg(r,l),r.unshift(l)},remove(l){var o;r=Xg(r,l),(o=r[0])==null||o.resume()}}}function Xg(r,l){let o=[...r],s=o.indexOf(l);return s!==-1&&o.splice(s,1),o}function n6(r){return r.filter(l=>l.tagName!=="A")}var Jg=ne(Fe(),1),a6=ne(Vs(),1),l6=ne(st(),1),o6="Portal",jv=Jg.forwardRef((r,l)=>{var h;let{container:o,...s}=r,[c,d]=Jg.useState(!1);Xo(()=>d(!0),[]);let f=o||c&&((h=globalThis==null?void 0:globalThis.document)==null?void 0:h.body);return f?a6.default.createPortal((0,l6.jsx)(wn.div,{...s,ref:l}),f):null});jv.displayName=o6;var Yn=ne(Fe(),1),i6=ne(Fe(),1);function s6(r,l){return i6.useReducer((o,s)=>l[o][s]??o,r)}var tu=r=>{let{present:l,children:o}=r,s=u6(l),c=typeof o=="function"?o({present:s.isPresent}):Yn.Children.only(o),d=Ta(s.ref,c6(c));return typeof o=="function"||s.isPresent?Yn.cloneElement(c,{ref:d}):null};tu.displayName="Presence";function u6(r){let[l,o]=Yn.useState(),s=Yn.useRef(null),c=Yn.useRef(r),d=Yn.useRef("none"),f=r?"mounted":"unmounted",[h,m]=s6(f,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return Yn.useEffect(()=>{let b=Cs(s.current);d.current=h==="mounted"?b:"none"},[h]),Xo(()=>{let b=s.current,v=c.current;if(v!==r){let k=d.current,y=Cs(b);r?m("MOUNT"):y==="none"||(b==null?void 0:b.display)==="none"?m("UNMOUNT"):m(v&&k!==y?"ANIMATION_OUT":"UNMOUNT"),c.current=r}},[r,m]),Xo(()=>{if(l){let b,v=l.ownerDocument.defaultView??window,k=A=>{let $=Cs(s.current).includes(CSS.escape(A.animationName));if(A.target===l&&$&&(m("ANIMATION_END"),!c.current)){let w=l.style.animationFillMode;l.style.animationFillMode="forwards",b=v.setTimeout(()=>{l.style.animationFillMode==="forwards"&&(l.style.animationFillMode=w)})}},y=A=>{A.target===l&&(d.current=Cs(s.current))};return l.addEventListener("animationstart",y),l.addEventListener("animationcancel",k),l.addEventListener("animationend",k),()=>{v.clearTimeout(b),l.removeEventListener("animationstart",y),l.removeEventListener("animationcancel",k),l.removeEventListener("animationend",k)}}else m("ANIMATION_END")},[l,m]),{isPresent:["mounted","unmountSuspended"].includes(h),ref:Yn.useCallback(b=>{s.current=b?getComputedStyle(b):null,o(b)},[])}}function Cs(r){return(r==null?void 0:r.animationName)||"none"}function c6(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}var d6=ne(Fe(),1),Sd=0;function f6(){d6.useEffect(()=>{let r=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",r[0]??Yg()),document.body.insertAdjacentElement("beforeend",r[1]??Yg()),Sd++,()=>{Sd===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(l=>l.remove()),Sd--}},[])}function Yg(){let r=document.createElement("span");return r.setAttribute("data-radix-focus-guard",""),r.tabIndex=0,r.style.outline="none",r.style.opacity="0",r.style.position="fixed",r.style.pointerEvents="none",r}var Wr=function(){return Wr=Object.assign||function(r){for(var l,o=1,s=arguments.length;o<s;o++){l=arguments[o];for(var c in l)Object.prototype.hasOwnProperty.call(l,c)&&(r[c]=l[c])}return r},Wr.apply(this,arguments)};function Ov(r,l){var o={};for(var s in r)Object.prototype.hasOwnProperty.call(r,s)&&l.indexOf(s)<0&&(o[s]=r[s]);if(r!=null&&typeof Object.getOwnPropertySymbols=="function")for(var c=0,s=Object.getOwnPropertySymbols(r);c<s.length;c++)l.indexOf(s[c])<0&&Object.prototype.propertyIsEnumerable.call(r,s[c])&&(o[s[c]]=r[s[c]]);return o}function p6(r,l,o){for(var s=0,c=l.length,d;s<c;s++)(d||!(s in l))&&(d||(d=Array.prototype.slice.call(l,0,s)),d[s]=l[s]);return r.concat(d||Array.prototype.slice.call(l))}var Zg=ne(Fe()),bn=ne(Fe()),js="right-scroll-bar-position",Os="width-before-scroll-bar",h6="with-scroll-bars-hidden",m6="--removed-body-scroll-bar-size";function Fd(r,l){return typeof r=="function"?r(l):r&&(r.current=l),r}var g6=ne(Fe());function v6(r,l){var o=(0,g6.useState)(function(){return{value:r,callback:l,facade:{get current(){return o.value},set current(s){var c=o.value;c!==s&&(o.value=s,o.callback(s,c))}}}})[0];return o.callback=l,o.facade}var e0=ne(Fe()),b6=typeof window<"u"?e0.useLayoutEffect:e0.useEffect,t0=new WeakMap;function y6(r,l){var o=v6(null,function(s){return r.forEach(function(c){return Fd(c,s)})});return b6(function(){var s=t0.get(o);if(s){var c=new Set(s),d=new Set(r),f=o.current;c.forEach(function(h){d.has(h)||Fd(h,null)}),d.forEach(function(h){c.has(h)||Fd(h,f)})}t0.set(o,r)},[r]),o}function k6(r){return r}function w6(r,l){l===void 0&&(l=k6);var o=[],s=!1,c={read:function(){if(s)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return o.length?o[o.length-1]:r},useMedium:function(d){var f=l(d,s);return o.push(f),function(){o=o.filter(function(h){return h!==f})}},assignSyncMedium:function(d){for(s=!0;o.length;){var f=o;o=[],f.forEach(d)}o={push:function(h){return d(h)},filter:function(){return o}}},assignMedium:function(d){s=!0;var f=[];if(o.length){var h=o;o=[],h.forEach(d),f=o}var m=function(){var v=f;f=[],v.forEach(d)},b=function(){return Promise.resolve().then(m)};b(),o={push:function(v){f.push(v),b()},filter:function(v){return f=f.filter(v),o}}}};return c}function x6(r){r===void 0&&(r={});var l=w6(null);return l.options=Wr({async:!0,ssr:!1},r),l}var E6=ne(Fe()),Tv=function(r){var l=r.sideCar,o=Ov(r,["sideCar"]);if(!l)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var s=l.read();if(!s)throw new Error("Sidecar medium not found");return E6.createElement(s,Wr({},o))};Tv.isSideCarExport=!0;function C6(r,l){return r.useMedium(l),Tv}var zv=x6(),Dd=function(){},ru=bn.forwardRef(function(r,l){var o=bn.useRef(null),s=bn.useState({onScrollCapture:Dd,onWheelCapture:Dd,onTouchMoveCapture:Dd}),c=s[0],d=s[1],f=r.forwardProps,h=r.children,m=r.className,b=r.removeScrollBar,v=r.enabled,k=r.shards,y=r.sideCar,A=r.noRelative,$=r.noIsolation,w=r.inert,C=r.allowPinchZoom,D=r.as,P=D===void 0?"div":D,W=r.gapMode,Q=Ov(r,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),re=y,Z=y6([o,l]),ee=Wr(Wr({},Q),c);return bn.createElement(bn.Fragment,null,v&&bn.createElement(re,{sideCar:zv,removeScrollBar:b,shards:k,noRelative:A,noIsolation:$,inert:w,setCallbacks:d,allowPinchZoom:!!C,lockRef:o,gapMode:W}),f?bn.cloneElement(bn.Children.only(h),Wr(Wr({},ee),{ref:Z})):bn.createElement(P,Wr({},ee,{className:m,ref:Z}),h))});ru.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};ru.classNames={fullWidth:Os,zeroRight:js};var Ft=ne(Fe()),$d=ne(Fe()),S6=ne(Fe()),F6=function(){if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function D6(){if(!document)return null;var r=document.createElement("style");r.type="text/css";var l=F6();return l&&r.setAttribute("nonce",l),r}function A6(r,l){r.styleSheet?r.styleSheet.cssText=l:r.appendChild(document.createTextNode(l))}function B6(r){var l=document.head||document.getElementsByTagName("head")[0];l.appendChild(r)}var _6=function(){var r=0,l=null;return{add:function(o){r==0&&(l=D6())&&(A6(l,o),B6(l)),r++},remove:function(){r--,!r&&l&&(l.parentNode&&l.parentNode.removeChild(l),l=null)}}},N6=function(){var r=_6();return function(l,o){S6.useEffect(function(){return r.add(l),function(){r.remove()}},[l&&o])}},Pv=function(){var r=N6(),l=function(o){var s=o.styles,c=o.dynamic;return r(s,c),null};return l},R6={left:0,top:0,right:0,gap:0},Ad=function(r){return parseInt(r||"",10)||0},j6=function(r){var l=window.getComputedStyle(document.body),o=l[r==="padding"?"paddingLeft":"marginLeft"],s=l[r==="padding"?"paddingTop":"marginTop"],c=l[r==="padding"?"paddingRight":"marginRight"];return[Ad(o),Ad(s),Ad(c)]},O6=function(r){if(r===void 0&&(r="margin"),typeof window>"u")return R6;var l=j6(r),o=document.documentElement.clientWidth,s=window.innerWidth;return{left:l[0],top:l[1],right:l[2],gap:Math.max(0,s-o+l[2]-l[0])}},T6=Pv(),zl="data-scroll-locked",z6=function(r,l,o,s){var c=r.left,d=r.top,f=r.right,h=r.gap;return o===void 0&&(o="margin"),`
  .`.concat(h6,` {
   overflow: hidden `).concat(s,`;
   padding-right: `).concat(h,"px ").concat(s,`;
  }
  body[`).concat(zl,`] {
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
  
  .`).concat(Os,` {
    margin-right: `).concat(h,"px ").concat(s,`;
  }
  
  .`).concat(js," .").concat(js,` {
    right: 0 `).concat(s,`;
  }
  
  .`).concat(Os," .").concat(Os,` {
    margin-right: 0 `).concat(s,`;
  }
  
  body[`).concat(zl,`] {
    `).concat(m6,": ").concat(h,`px;
  }
`)},r0=function(){var r=parseInt(document.body.getAttribute(zl)||"0",10);return isFinite(r)?r:0},P6=function(){$d.useEffect(function(){return document.body.setAttribute(zl,(r0()+1).toString()),function(){var r=r0()-1;r<=0?document.body.removeAttribute(zl):document.body.setAttribute(zl,r.toString())}},[])},L6=function(r){var l=r.noRelative,o=r.noImportant,s=r.gapMode,c=s===void 0?"margin":s;P6();var d=$d.useMemo(function(){return O6(c)},[c]);return $d.createElement(T6,{styles:z6(d,!l,c,o?"":"!important")})},Ud=!1;if(typeof window<"u")try{Ho=Object.defineProperty({},"passive",{get:function(){return Ud=!0,!0}}),window.addEventListener("test",Ho,Ho),window.removeEventListener("test",Ho,Ho)}catch{Ud=!1}var Ho,_l=Ud?{passive:!1}:!1,I6=function(r){return r.tagName==="TEXTAREA"},Lv=function(r,l){if(!(r instanceof Element))return!1;var o=window.getComputedStyle(r);return o[l]!=="hidden"&&!(o.overflowY===o.overflowX&&!I6(r)&&o[l]==="visible")},M6=function(r){return Lv(r,"overflowY")},$6=function(r){return Lv(r,"overflowX")},n0=function(r,l){var o=l.ownerDocument,s=l;do{typeof ShadowRoot<"u"&&s instanceof ShadowRoot&&(s=s.host);var c=Iv(r,s);if(c){var d=Mv(r,s),f=d[1],h=d[2];if(f>h)return!0}s=s.parentNode}while(s&&s!==o.body);return!1},U6=function(r){var l=r.scrollTop,o=r.scrollHeight,s=r.clientHeight;return[l,o,s]},q6=function(r){var l=r.scrollLeft,o=r.scrollWidth,s=r.clientWidth;return[l,o,s]},Iv=function(r,l){return r==="v"?M6(l):$6(l)},Mv=function(r,l){return r==="v"?U6(l):q6(l)},H6=function(r,l){return r==="h"&&l==="rtl"?-1:1},V6=function(r,l,o,s,c){var d=H6(r,window.getComputedStyle(l).direction),f=d*s,h=o.target,m=l.contains(h),b=!1,v=f>0,k=0,y=0;do{if(!h)break;var A=Mv(r,h),$=A[0],w=A[1],C=A[2],D=w-C-d*$;($||D)&&Iv(r,h)&&(k+=D,y+=$);var P=h.parentNode;h=P&&P.nodeType===Node.DOCUMENT_FRAGMENT_NODE?P.host:P}while(!m&&h!==document.body||m&&(l.contains(h)||l===h));return(v&&Math.abs(k)<1||!v&&Math.abs(y)<1)&&(b=!0),b},Ss=function(r){return"changedTouches"in r?[r.changedTouches[0].clientX,r.changedTouches[0].clientY]:[0,0]},a0=function(r){return[r.deltaX,r.deltaY]},l0=function(r){return r&&"current"in r?r.current:r},W6=function(r,l){return r[0]===l[0]&&r[1]===l[1]},K6=function(r){return`
  .block-interactivity-`.concat(r,` {pointer-events: none;}
  .allow-interactivity-`).concat(r,` {pointer-events: all;}
`)},Q6=0,Nl=[];function G6(r){var l=Ft.useRef([]),o=Ft.useRef([0,0]),s=Ft.useRef(),c=Ft.useState(Q6++)[0],d=Ft.useState(Pv)[0],f=Ft.useRef(r);Ft.useEffect(function(){f.current=r},[r]),Ft.useEffect(function(){if(r.inert){document.body.classList.add("block-interactivity-".concat(c));var w=p6([r.lockRef.current],(r.shards||[]).map(l0)).filter(Boolean);return w.forEach(function(C){return C.classList.add("allow-interactivity-".concat(c))}),function(){document.body.classList.remove("block-interactivity-".concat(c)),w.forEach(function(C){return C.classList.remove("allow-interactivity-".concat(c))})}}},[r.inert,r.lockRef.current,r.shards]);var h=Ft.useCallback(function(w,C){if("touches"in w&&w.touches.length===2||w.type==="wheel"&&w.ctrlKey)return!f.current.allowPinchZoom;var D=Ss(w),P=o.current,W="deltaX"in w?w.deltaX:P[0]-D[0],Q="deltaY"in w?w.deltaY:P[1]-D[1],re,Z=w.target,ee=Math.abs(W)>Math.abs(Q)?"h":"v";if("touches"in w&&ee==="h"&&Z.type==="range")return!1;var q=window.getSelection(),de=q&&q.anchorNode,ke=de?de===Z||de.contains(Z):!1;if(ke)return!1;var je=n0(ee,Z);if(!je)return!0;if(je?re=ee:(re=ee==="v"?"h":"v",je=n0(ee,Z)),!je)return!1;if(!s.current&&"changedTouches"in w&&(W||Q)&&(s.current=re),!re)return!0;var Be=s.current||re;return V6(Be,C,w,Be==="h"?W:Q)},[]),m=Ft.useCallback(function(w){var C=w;if(!(!Nl.length||Nl[Nl.length-1]!==d)){var D="deltaY"in C?a0(C):Ss(C),P=l.current.filter(function(re){return re.name===C.type&&(re.target===C.target||C.target===re.shadowParent)&&W6(re.delta,D)})[0];if(P&&P.should){C.cancelable&&C.preventDefault();return}if(!P){var W=(f.current.shards||[]).map(l0).filter(Boolean).filter(function(re){return re.contains(C.target)}),Q=W.length>0?h(C,W[0]):!f.current.noIsolation;Q&&C.cancelable&&C.preventDefault()}}},[]),b=Ft.useCallback(function(w,C,D,P){var W={name:w,delta:C,target:D,should:P,shadowParent:X6(D)};l.current.push(W),setTimeout(function(){l.current=l.current.filter(function(Q){return Q!==W})},1)},[]),v=Ft.useCallback(function(w){o.current=Ss(w),s.current=void 0},[]),k=Ft.useCallback(function(w){b(w.type,a0(w),w.target,h(w,r.lockRef.current))},[]),y=Ft.useCallback(function(w){b(w.type,Ss(w),w.target,h(w,r.lockRef.current))},[]);Ft.useEffect(function(){return Nl.push(d),r.setCallbacks({onScrollCapture:k,onWheelCapture:k,onTouchMoveCapture:y}),document.addEventListener("wheel",m,_l),document.addEventListener("touchmove",m,_l),document.addEventListener("touchstart",v,_l),function(){Nl=Nl.filter(function(w){return w!==d}),document.removeEventListener("wheel",m,_l),document.removeEventListener("touchmove",m,_l),document.removeEventListener("touchstart",v,_l)}},[]);var A=r.removeScrollBar,$=r.inert;return Ft.createElement(Ft.Fragment,null,$?Ft.createElement(d,{styles:K6(c)}):null,A?Ft.createElement(L6,{noRelative:r.noRelative,gapMode:r.gapMode}):null)}function X6(r){for(var l=null;r!==null;)r instanceof ShadowRoot&&(l=r.host,r=r.host),r=r.parentNode;return l}var J6=C6(zv,G6),$v=Zg.forwardRef(function(r,l){return Zg.createElement(ru,Wr({},r,{ref:l,sideCar:J6}))});$v.classNames=ru.classNames;var Y6=$v,Z6=function(r){if(typeof document>"u")return null;var l=Array.isArray(r)?r[0]:r;return l.ownerDocument.body},Rl=new WeakMap,Fs=new WeakMap,Ds={},Bd=0,Uv=function(r){return r&&(r.host||Uv(r.parentNode))},eE=function(r,l){return l.map(function(o){if(r.contains(o))return o;var s=Uv(o);return s&&r.contains(s)?s:(console.error("aria-hidden",o,"in not contained inside",r,". Doing nothing"),null)}).filter(function(o){return!!o})},tE=function(r,l,o,s){var c=eE(l,Array.isArray(r)?r:[r]);Ds[o]||(Ds[o]=new WeakMap);var d=Ds[o],f=[],h=new Set,m=new Set(c),b=function(k){!k||h.has(k)||(h.add(k),b(k.parentNode))};c.forEach(b);var v=function(k){!k||m.has(k)||Array.prototype.forEach.call(k.children,function(y){if(h.has(y))v(y);else try{var A=y.getAttribute(s),$=A!==null&&A!=="false",w=(Rl.get(y)||0)+1,C=(d.get(y)||0)+1;Rl.set(y,w),d.set(y,C),f.push(y),w===1&&$&&Fs.set(y,!0),C===1&&y.setAttribute(o,"true"),$||y.setAttribute(s,"true")}catch(D){console.error("aria-hidden: cannot operate on ",y,D)}})};return v(l),h.clear(),Bd++,function(){f.forEach(function(k){var y=Rl.get(k)-1,A=d.get(k)-1;Rl.set(k,y),d.set(k,A),y||(Fs.has(k)||k.removeAttribute(s),Fs.delete(k)),A||k.removeAttribute(o)}),Bd--,Bd||(Rl=new WeakMap,Rl=new WeakMap,Fs=new WeakMap,Ds={})}},rE=function(r,l,o){o===void 0&&(o="data-aria-hidden");var s=Array.from(Array.isArray(r)?r:[r]),c=l||Z6(r);return c?(s.push.apply(s,Array.from(c.querySelectorAll("[aria-live], script"))),tE(s,c,o,"aria-hidden")):function(){return null}},ar=ne(Fe(),1),o0=ne(st(),1);function nE(r){let l=aE(r),o=ar.forwardRef((s,c)=>{let{children:d,...f}=s,h=ar.Children.toArray(d),m=h.find(oE);if(m){let b=m.props.children,v=h.map(k=>k===m?ar.Children.count(b)>1?ar.Children.only(null):ar.isValidElement(b)?b.props.children:null:k);return(0,o0.jsx)(l,{...f,ref:c,children:ar.isValidElement(b)?ar.cloneElement(b,void 0,v):null})}return(0,o0.jsx)(l,{...f,ref:c,children:d})});return o.displayName=`${r}.Slot`,o}function aE(r){let l=ar.forwardRef((o,s)=>{let{children:c,...d}=o;if(ar.isValidElement(c)){let f=sE(c),h=iE(d,c.props);return c.type!==ar.Fragment&&(h.ref=s?Ks(s,f):f),ar.cloneElement(c,h)}return ar.Children.count(c)>1?ar.Children.only(null):null});return l.displayName=`${r}.SlotClone`,l}var lE=Symbol("radix.slottable");function oE(r){return ar.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===lE}function iE(r,l){let o={...l};for(let s in l){let c=r[s],d=l[s];/^on[A-Z]/.test(s)?c&&d?o[s]=(...f)=>{let h=d(...f);return c(...f),h}:c&&(o[s]=c):s==="style"?o[s]={...c,...d}:s==="className"&&(o[s]=[c,d].filter(Boolean).join(" "))}return{...r,...o}}function sE(r){var s,c;let l=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,o=l&&"isReactWarning"in l&&l.isReactWarning;return o?r.ref:(l=(c=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:c.get,o=l&&"isReactWarning"in l&&l.isReactWarning,o?r.props.ref:r.props.ref||r.ref)}var nt=ne(st(),1),nu="Dialog",[qv]=w2(nu),[uE,zr]=qv(nu),Hv=r=>{let{__scopeDialog:l,children:o,open:s,defaultOpen:c,onOpenChange:d,modal:f=!0}=r,h=ht.useRef(null),m=ht.useRef(null),[b,v]=D2({prop:s,defaultProp:c??!1,onChange:d,caller:nu});return(0,nt.jsx)(uE,{scope:l,triggerRef:h,contentRef:m,contentId:wd(),titleId:wd(),descriptionId:wd(),open:b,onOpenChange:v,onOpenToggle:ht.useCallback(()=>v(k=>!k),[v]),modal:f,children:o})};Hv.displayName=nu;var Vv="DialogTrigger",cE=ht.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=zr(Vv,o),d=Ta(l,c.triggerRef);return(0,nt.jsx)(wn.button,{type:"button","aria-haspopup":"dialog","aria-expanded":c.open,"aria-controls":c.contentId,"data-state":of(c.open),...s,ref:d,onClick:ea(r.onClick,c.onOpenToggle)})});cE.displayName=Vv;var af="DialogPortal",[dE,Wv]=qv(af,{forceMount:void 0}),Kv=r=>{let{__scopeDialog:l,forceMount:o,children:s,container:c}=r,d=zr(af,l);return(0,nt.jsx)(dE,{scope:l,forceMount:o,children:ht.Children.map(s,f=>(0,nt.jsx)(tu,{present:o||d.open,children:(0,nt.jsx)(jv,{asChild:!0,container:c,children:f})}))})};Kv.displayName=af;var qs="DialogOverlay",Qv=ht.forwardRef((r,l)=>{let o=Wv(qs,r.__scopeDialog),{forceMount:s=o.forceMount,...c}=r,d=zr(qs,r.__scopeDialog);return d.modal?(0,nt.jsx)(tu,{present:s||d.open,children:(0,nt.jsx)(pE,{...c,ref:l})}):null});Qv.displayName=qs;var fE=nE("DialogOverlay.RemoveScroll"),pE=ht.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=zr(qs,o);return(0,nt.jsx)(Y6,{as:fE,allowPinchZoom:!0,shards:[c.contentRef],children:(0,nt.jsx)(wn.div,{"data-state":of(c.open),...s,ref:l,style:{pointerEvents:"auto",...s.style}})})}),Oa="DialogContent",Gv=ht.forwardRef((r,l)=>{let o=Wv(Oa,r.__scopeDialog),{forceMount:s=o.forceMount,...c}=r,d=zr(Oa,r.__scopeDialog);return(0,nt.jsx)(tu,{present:s||d.open,children:d.modal?(0,nt.jsx)(hE,{...c,ref:l}):(0,nt.jsx)(mE,{...c,ref:l})})});Gv.displayName=Oa;var hE=ht.forwardRef((r,l)=>{let o=zr(Oa,r.__scopeDialog),s=ht.useRef(null),c=Ta(l,o.contentRef,s);return ht.useEffect(()=>{let d=s.current;if(d)return rE(d)},[]),(0,nt.jsx)(Xv,{...r,ref:c,trapFocus:o.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:ea(r.onCloseAutoFocus,d=>{var f;d.preventDefault(),(f=o.triggerRef.current)==null||f.focus()}),onPointerDownOutside:ea(r.onPointerDownOutside,d=>{let f=d.detail.originalEvent,h=f.button===0&&f.ctrlKey===!0;(f.button===2||h)&&d.preventDefault()}),onFocusOutside:ea(r.onFocusOutside,d=>d.preventDefault())})}),mE=ht.forwardRef((r,l)=>{let o=zr(Oa,r.__scopeDialog),s=ht.useRef(!1),c=ht.useRef(!1);return(0,nt.jsx)(Xv,{...r,ref:l,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:d=>{var f,h;(f=r.onCloseAutoFocus)==null||f.call(r,d),d.defaultPrevented||(s.current||((h=o.triggerRef.current)==null||h.focus()),d.preventDefault()),s.current=!1,c.current=!1},onInteractOutside:d=>{var h,m;(h=r.onInteractOutside)==null||h.call(r,d),d.defaultPrevented||(s.current=!0,d.detail.originalEvent.type==="pointerdown"&&(c.current=!0));let f=d.target;(m=o.triggerRef.current)!=null&&m.contains(f)&&d.preventDefault(),d.detail.originalEvent.type==="focusin"&&c.current&&d.preventDefault()}})}),Xv=ht.forwardRef((r,l)=>{let{__scopeDialog:o,trapFocus:s,onOpenAutoFocus:c,onCloseAutoFocus:d,...f}=r,h=zr(Oa,o),m=ht.useRef(null),b=Ta(l,m);return f6(),(0,nt.jsxs)(nt.Fragment,{children:[(0,nt.jsx)(Nv,{asChild:!0,loop:!0,trapped:s,onMountAutoFocus:c,onUnmountAutoFocus:d,children:(0,nt.jsx)(Bv,{role:"dialog",id:h.contentId,"aria-describedby":h.descriptionId,"aria-labelledby":h.titleId,"data-state":of(h.open),...f,ref:b,onDismiss:()=>h.onOpenChange(!1)})}),(0,nt.jsxs)(nt.Fragment,{children:[(0,nt.jsx)(gE,{titleId:h.titleId}),(0,nt.jsx)(bE,{contentRef:m,descriptionId:h.descriptionId})]})]})}),lf="DialogTitle",Jv=ht.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=zr(lf,o);return(0,nt.jsx)(wn.h2,{id:c.titleId,...s,ref:l})});Jv.displayName=lf;var Yv="DialogDescription",Zv=ht.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=zr(Yv,o);return(0,nt.jsx)(wn.p,{id:c.descriptionId,...s,ref:l})});Zv.displayName=Yv;var eb="DialogClose",tb=ht.forwardRef((r,l)=>{let{__scopeDialog:o,...s}=r,c=zr(eb,o);return(0,nt.jsx)(wn.button,{type:"button",...s,ref:l,onClick:ea(r.onClick,()=>c.onOpenChange(!1))})});tb.displayName=eb;function of(r){return r?"open":"closed"}var rb="DialogTitleWarning",[c7,nb]=k2(rb,{contentName:Oa,titleName:lf,docsSlug:"dialog"}),gE=({titleId:r})=>{let l=nb(rb),o=`\`${l.contentName}\` requires a \`${l.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${l.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${l.docsSlug}`;return ht.useEffect(()=>{r&&(document.getElementById(r)||console.error(o))},[o,r]),null},vE="DialogDescriptionWarning",bE=({contentRef:r,descriptionId:l})=>{let o=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${nb(vE).contentName}}.`;return ht.useEffect(()=>{var c;let s=(c=r.current)==null?void 0:c.getAttribute("aria-describedby");l&&s&&(document.getElementById(l)||console.warn(o))},[o,r,l]),null},yE=Hv,kE=Kv,wE=Qv,xE=Gv,EE=Jv,CE=Zv,SE=tb,gr=ne(st(),1);function sf({...r}){return(0,gr.jsx)(yE,{"data-slot":"dialog",...r})}function FE({...r}){let l=Rs.useContext(Hd);return l?(0,gr.jsx)(kE,{"data-slot":"dialog-portal",container:l,...r}):null}function DE({children:r}){let l=Rs.useContext(Hd),[o,s]=Rs.useState(!1);return Rs.useEffect(()=>s(!0),[]),o&&l?(0,y2.createPortal)(r,l):null}function AE({className:r,...l}){return(0,gr.jsx)(wE,{"data-slot":"dialog-overlay",className:Kt("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",r),...l})}function uf({className:r,children:l,showCloseButton:o=!0,singleContainer:s=!1,...c}){return(0,gr.jsxs)(s?DE:FE,{"data-slot":"dialog-portal",children:[(0,gr.jsx)(AE,{}),(0,gr.jsxs)(xE,{"data-slot":"dialog-content",className:Kt("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",r),...c,children:[l,o&&(0,gr.jsxs)(SE,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,gr.jsx)(yv,{}),(0,gr.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function BE({className:r,...l}){return(0,gr.jsx)("div",{"data-slot":"dialog-header",className:Kt("flex flex-col gap-2 text-center sm:text-left",r),...l})}function ab({className:r,...l}){return(0,gr.jsx)("div",{"data-slot":"dialog-footer",className:Kt("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",r),...l})}function cf({className:r,...l}){return(0,gr.jsx)(EE,{"data-slot":"dialog-title",className:Kt("text-lg leading-none font-semibold",r),...l})}function df({className:r,...l}){return(0,gr.jsx)(CE,{"data-slot":"dialog-description",className:Kt("text-muted-foreground text-sm",r),...l})}var $e=ne(st(),1),_d="image/jpeg,image/png,image/webp",_E={camera:"拍照入口",album:"相册或文件",paste:"剪贴板",drop:"拖放"};function NE(r){var o;let l=r;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((l==null?void 0:l.code)||"")||[502,504].includes(((o=l==null?void 0:l.response)==null?void 0:o.status)||0)?"暂未收到照片保存回执，可点击重试上传。":mr(r)}function RE({target:r,name:l,photos:o=[],canUpload:s,onBusy:c,onPhotoSaved:d,children:f}){let h=(0,Tr.useRef)(null),m=(0,Tr.useRef)(null),b=(0,Tr.useRef)(null),[v,k]=(0,Tr.useState)(!1),[y,A]=(0,Tr.useState)(!1),[$,w]=(0,Tr.useState)([]),[C,D]=(0,Tr.useState)(""),[P,W]=(0,Tr.useState)(""),[Q,re]=(0,Tr.useState)(null),Z=o.length>=6,ee=Z?"已达到每条 6 张照片上限":void 0,q=!s||v||Z||$.length>0;(0,Tr.useEffect)(()=>()=>{var J;return(J=b.current)==null?void 0:J.abort()},[]);async function de(J){if(!s||b.current||!J.length)return;let fe=new AbortController;b.current=fe,k(!0),D(""),W(""),w([]),c(!0);let G=0;try{for(;G<J.length;G++){let I=J[G],z=await n2(r,I.file,I.source,I.id,fe.signal);d(r,z)}W(`已保存 ${J.length} 张`)}catch(I){fe.signal.aborted||(w(J.slice(G)),D(`${J[G].file.name}：${NE(I)}`))}finally{b.current=null,k(!1),c(!1)}}function ke(J,fe){if(!J.length||q||b.current)return;if(W(""),J.length+o.length>6){D(`每条记录最多 6 张，还可添加 ${6-o.length} 张。`);return}let G=J.find(I=>!_d.split(",").includes(I.type)||!I.size||I.size>10485760);if(G){D(`${G.name}：请选择 JPEG、PNG 或 WebP 图片，每张不超过 ${10485760/1024/1024} MB。`);return}de(J.map(I=>({file:I,source:fe,id:Il()})))}function je(J){if(!J.currentTarget.contains(J.target))return;let fe=Array.from(J.clipboardData.files),G=fe.length?fe:Array.from(J.clipboardData.items).filter(I=>I.kind==="file").map(I=>I.getAsFile()).filter(I=>I!==null);G.length&&!q&&(J.preventDefault(),ke(G,"paste"))}function Be(J){J.dataTransfer.types.includes("Files")&&(J.preventDefault(),A(!1),J.currentTarget.contains(J.target)&&ke(Array.from(J.dataTransfer.files),"drop"))}return(0,$e.jsxs)("article",{className:`stocktake-row stocktake-photo-row${y?" is-dragging":""}`,"aria-label":`${l}盘点`,tabIndex:s?0:void 0,onPaste:je,onDrop:Be,onDragOver:J=>{!J.dataTransfer.types.includes("Files")||!J.currentTarget.contains(J.target)||(J.preventDefault(),J.dataTransfer.dropEffect=q?"none":"copy",q||A(!0))},onDragLeave:J=>{(!(J.relatedTarget instanceof Node)||!J.currentTarget.contains(J.relatedTarget))&&A(!1)},children:[f((0,$e.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${l}核验照片`,title:ee,children:[o.length>0&&(0,$e.jsx)("div",{className:"stocktake-evidence-strip",children:o.map((J,fe)=>(0,$e.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`查看${l}第 ${fe+1} 张核验照片`,onClick:()=>re(J),children:[(0,$e.jsx)(i0,{url:Mg(r,J.id,"thumbnail"),thumbnail:!0}),fe===0&&o.length>1&&(0,$e.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:o.length})]},J.id))}),s&&(0,$e.jsxs)($e.Fragment,{children:[(0,$e.jsx)("input",{ref:h,type:"file",hidden:!0,accept:_d,capture:"environment",disabled:q,"aria-label":`拍摄${l}核验照片`,onChange:J=>{let fe=Array.from(J.target.files||[]);J.target.value="",ke(fe,"camera")}}),(0,$e.jsx)("input",{ref:m,type:"file",hidden:!0,accept:_d,multiple:!0,disabled:q,"aria-label":`选择${l}核验照片`,onChange:J=>{let fe=Array.from(J.target.files||[]);J.target.value="",ke(fe,"album")}}),$.length>0?(0,$e.jsxs)($e.Fragment,{children:[(0,$e.jsx)(Ue,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"重试上传",title:"重试上传",onClick:()=>void de($),children:(0,$e.jsx)(Wx,{})}),(0,$e.jsx)(Ue,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"取消重试",title:"取消重试",onClick:()=>{w([]),D("")},children:(0,$e.jsx)(yv,{})})]}):(0,$e.jsxs)($e.Fragment,{children:[(0,$e.jsx)(Ue,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"拍照","aria-description":ee,title:ee||"拍摄核验照片",disabled:q,onClick:()=>{var J;return(J=h.current)==null?void 0:J.click()},children:v?(0,$e.jsx)(Ol,{className:"animate-spin","aria-hidden":"true"}):(0,$e.jsx)(_x,{"aria-hidden":"true"})}),(0,$e.jsx)(Ue,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"选照片","aria-description":ee,title:ee||"从相册或文件选择照片",disabled:q,onClick:()=>{var J;return(J=m.current)==null?void 0:J.click()},children:(0,$e.jsx)(Ix,{"aria-hidden":"true"})})]})]}),(0,$e.jsx)("span",{role:"status",className:"sr-only",children:v?"保存照片中":P})]})),C&&(0,$e.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:C}),Q&&(0,$e.jsx)(sf,{open:!0,onOpenChange:J=>{J||re(null)},children:(0,$e.jsxs)(uf,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,$e.jsxs)(BE,{children:[(0,$e.jsxs)(cf,{children:[l," · 核验照片"]}),(0,$e.jsxs)(df,{children:[_E[Q.source]," · ",Q.uploadedBy," · 登记于 ",new Date(Q.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,$e.jsx)(i0,{url:Mg(r,Q.id,"original")})]})})]})}function i0({url:r,thumbnail:l=!1}){let[o,s]=(0,Tr.useState)(!1);return o?l?(0,$e.jsx)(Px,{"aria-hidden":"true"}):(0,$e.jsxs)("div",{className:"stocktake-evidence-status",children:["照片加载失败 ",(0,$e.jsx)(Ue,{variant:"outline",onClick:()=>s(!1),children:"重新加载"})]}):(0,$e.jsx)("img",{src:r,alt:l?"":"带水印的抽盘核验照片",loading:l?"lazy":void 0,decoding:"async",onError:()=>s(!0),className:l?"":"mx-auto max-h-[65dvh] max-w-full object-contain"})}var Ee=ne(st(),1),jE=(0,tr.memo)(function({line:r,month:l,scope:o="sample",readOnly:s,searchPeople:c,onSaved:d,onPhotoSaved:f,onBusy:h,drafts:m}){let b=Ws(),v=ja(b,"update",r.inventory),k=ja(b,"confirm",r.inventory),y=`${o}:${l}:${r.inventory.building}:${r.inventory.recordId}`,A=r.status==="confirmed"||s||!v&&!k?void 0:m.get(y),$=r.inventory.unit,w=A&&!A.retry&&Nd(r,A)?{...A,baseVersion:r.version,quantityUnit:$,quantity:""}:A,[C,D]=(0,tr.useState)((w==null?void 0:w.quantity)??(r.actualQuantity===null?"":String(r.actualQuantity))),[P,W]=(0,tr.useState)(w?w.person:r.confirmer),[Q,re]=(0,tr.useState)(!1),[Z,ee]=(0,tr.useState)((w==null?void 0:w.note)??r.note),[,q]=(0,tr.useState)(0),[de,ke]=(0,tr.useState)(w!=null&&w.retry?"error":"ready"),[je,Be]=(0,tr.useState)(null),[J,fe]=(0,tr.useState)(w!=null&&w.retry?"上次保存结果待核对，请使用原请求重试。":""),G=c0(r,{quantity:C,person:P,note:Z}),I=(0,tr.useRef)(!1),z=(0,tr.useRef)((w==null?void 0:w.retry)??null),[R,ve]=(0,tr.useState)(r.version);R!==r.version&&(ve(r.version),!w&&!z.current&&(D(r.actualQuantity===null?"":String(r.actualQuantity)),W(r.confirmer),ee(r.note))),(0,tr.useEffect)(()=>{if(s||!v&&!k)return;if(!G&&!z.current){m.delete(y);return}m.set(y,{baseVersion:(w==null?void 0:w.baseVersion)??r.version,quantityUnit:z.current?w==null?void 0:w.quantityUnit:$,quantity:C,person:P,note:Z,dirty:G,retry:z.current});let Oe=m instanceof rr?m.issue(y):"";Oe&&(fe(Oe),ke("error"))},[m,y,C,P,Z,G,$,s,v,k]),(0,tr.useEffect)(()=>{r.status==="confirmed"&&(D(String(r.actualQuantity)),W(r.confirmer),ee(r.note),m instanceof rr?m.clearConfirmed(y):m.delete(y))},[r.status,r.actualQuantity,r.confirmer,r.note,m,y]);let ce=!!z.current,pe;try{pe=z.current?JSON.parse(z.current.signature)[0]:void 0}catch{}let E=m instanceof rr?m.issue(y):"",O=o==="review"&&m instanceof rr&&!!m.readTask(`bulk:review:${l}:${r.inventory.building}`),H=(w==null?void 0:w.baseVersion)!==void 0&&w.baseVersion!==r.version&&!ce,te=Q||!!O||s||!v&&!k||r.status==="confirmed"||de==="submitting"||m instanceof rr&&m.recoveryBlocked(y)||H,X=!s&&(v||k)&&!O&&!ce&&de!=="submitting"&&!(m instanceof rr&&m.recoveryBlocked(y)),Y=!!O||ce||H||!!E||s||!v&&!k||r.status==="confirmed"||de==="submitting",be=C.trim()&&Number.isFinite(Number(C))?Math.round((Number(C)-r.inventory.quantity)*1e3)/1e3:null,We=()=>{ke("ready"),fe("")};async function Ce(Oe){var ge;if(I.current||te||z.current&&pe!==Oe)return;let ut=!!z.current;if(Oe==="confirm"?!k:!v)return;let mt;try{if(mt=z.current?z.current.request.actualQuantity:d0(C),Oe==="confirm"&&!z.current){if(mt===null)throw new Error("请填写实际数量");if(!P)throw new Error("请从在职员工中选择确认人");if(be!==0&&!Z.trim())throw new Error("请填写差异说明")}}catch(_e){ke("error"),fe(mr(_e));return}let we={scope:o,month:l,building:r.inventory.building,recordId:r.inventory.recordId,expectedVersion:r.version,actualQuantity:mt,confirmer:P,note:Z};z.current=g2(Oe,we,z.current,()=>Il()),m.set(y,{quantityUnit:ut?w==null?void 0:w.quantityUnit:$,quantity:C,person:P,note:Z,dirty:G,retry:z.current});try{m instanceof rr&&m.assertSaved(y)}catch(_e){ut||(z.current=null,m.set(y,{baseVersion:r.version,quantityUnit:$,quantity:C,person:P,note:Z,dirty:G,retry:null})),ke("error"),fe(mr(_e));return}I.current=!0,ke("submitting"),Be(Oe),fe(""),h(r.inventory.recordId,!0);try{let _e=await d2(Oe,z.current.request);z.current=null,v2(m,y,_e.line,{quantity:_e.line.inventory.unit===$?C:"",person:P,note:Z}),d(_e.line,_e.sheetVersion);let gt=m instanceof rr?m.issue(y):"";fe(gt),ke(gt?"error":"success")}catch(_e){let gt=(ge=_e==null?void 0:_e.response)==null?void 0:ge.status;!ut&&gt&&[400,403,404,409,422].includes(gt)&&(z.current=null,m.set(y,{baseVersion:r.version,quantityUnit:$,quantity:C,person:P,note:Z,dirty:G,retry:null})),ke("error"),fe(mr(_e))}finally{I.current=!1,Be(null),h(r.inventory.recordId,!1)}}let Dt=Oe=>{var ut,mt;return(0,Ee.jsxs)(Ee.Fragment,{children:[(0,Ee.jsxs)("div",{className:"stocktake-item",children:[(0,Ee.jsxs)("div",{className:Oe?"stocktake-item-top":void 0,children:[(0,Ee.jsx)("strong",{title:r.inventory.name,children:r.inventory.name}),Oe]}),(0,Ee.jsx)("small",{children:[r.inventory.sku,r.inventory.specification].filter(Boolean).join(" · ")}),(0,Ee.jsx)("span",{className:"stocktake-mobile-location",children:r.inventory.location})]}),(0,Ee.jsx)("span",{className:"stocktake-location",children:r.inventory.location||"—"}),(0,Ee.jsx)("div",{className:"stocktake-reasons",children:r.reasons.map(we=>(0,Ee.jsx)(Wo,{variant:"outline",className:we==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:we==="random"?"抽查":"变动"},we))}),(0,Ee.jsxs)("div",{className:"stocktake-number",children:[(0,Ee.jsx)("span",{className:"stocktake-mobile-label",children:"台账"}),r.inventory.quantity,(0,Ee.jsx)("small",{children:r.inventory.unit})]}),(0,Ee.jsxs)("label",{children:[(0,Ee.jsx)("span",{className:"stocktake-mobile-label",children:"实盘"}),r.quantityReviewRequired&&(0,Ee.jsxs)("small",{children:["单位已变更，请按",$||"新单位","重新填写数量"]}),(0,Ee.jsx)(Pl,{"aria-label":`${r.inventory.name}实际数量`,inputMode:"decimal",value:C,placeholder:"数量",disabled:Y,onChange:we=>{D(we.target.value),We()}})]}),(0,Ee.jsxs)("div",{className:`stocktake-number ${be?"stocktake-difference":""}`,children:[(0,Ee.jsx)("span",{className:"stocktake-mobile-label",children:"差异"}),be===null?"—":be>0?`+${be}`:be]}),(0,Ee.jsxs)("div",{className:"stocktake-confirmer",children:[(0,Ee.jsx)("span",{className:"stocktake-mobile-label",children:"确认人"}),r.status==="confirmed"?(0,Ee.jsxs)("span",{children:[(ut=r.confirmer)==null?void 0:ut.name,(0,Ee.jsx)("small",{className:"stocktake-confirmed-time",children:r.confirmedAt?new Date(r.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,Ee.jsx)(Cv,{label:`${r.inventory.name}确认人`,value:P,disabled:Y,search:c,onChange:we=>{W(we),We()}})]}),(0,Ee.jsx)("div",{className:"stocktake-row-actions",children:r.status==="confirmed"?((mt=r.sync)==null?void 0:mt.status)==="error"?(0,Ee.jsx)(Wo,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"已确认 · 结果待核对"}):r.sync&&r.sync.status!=="success"?(0,Ee.jsx)(Wo,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"已确认 · 后台同步中"}):(0,Ee.jsx)(Wo,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"已确认"}):(0,Ee.jsxs)(Ee.Fragment,{children:[v&&(0,Ee.jsx)(Ue,{size:"sm",variant:"ghost",disabled:te||!v||ce&&pe!=="draft",onClick:()=>void Ce("draft"),children:de==="submitting"&&je==="draft"?"暂存中":ce&&pe==="draft"?"核对原暂存":"暂存"}),k&&(0,Ee.jsx)(Ue,{size:"sm",disabled:te||!k||ce&&pe!=="confirm",onClick:()=>void Ce("confirm"),children:de==="submitting"&&je==="confirm"?"确认中":ce&&pe==="confirm"?"核对原确认":"确认"})]})}),(Z.length>0||be!==null&&be!==0)&&(0,Ee.jsxs)("label",{className:"stocktake-line-note",children:[(0,Ee.jsx)("span",{children:"差异说明"}),(0,Ee.jsx)(Pl,{"aria-label":`${r.inventory.name}差异说明`,value:Z,disabled:Y,maxLength:1e3,onChange:we=>{ee(we.target.value),We()}})]}),O&&(0,Ee.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"本楼批量请求结果待核对，请打开批量确认查询原任务。"}),ce&&pe==="refresh-line"&&(0,Ee.jsx)(Ue,{size:"sm",variant:"outline",disabled:te||!v,onClick:()=>void Ce("refresh-line"),children:"核对原台账刷新"}),E&&(0,Ee.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[E,m instanceof rr&&m.canDiscardObsoleteDraft(y)&&(0,Ee.jsx)(Ue,{size:"sm",variant:"outline",disabled:s||!v&&!k||!!O||ce||de==="submitting",onClick:()=>{if(!(s||!v&&!k||O||ce||de==="submitting")){if(!m.discardObsoleteDraft(y)){fe("旧草稿未能清理，原记录已保留"),ke("error");return}D(r.actualQuantity===null?"":String(r.actualQuantity)),W(r.confirmer),ee(r.note),fe(""),ke("ready"),q(we=>we+1)}},children:"放弃旧草稿，重新核对"})]}),H&&(0,Ee.jsxs)("div",{role:"alert",children:["服务器盘点数据已更新，原草稿已保留。",(0,Ee.jsx)(Ue,{variant:"outline",size:"sm",disabled:!X,onClick:()=>{if(!b2(m,y,X)){fe("原草稿未能清理，内容已保留，请重试"),ke("error");return}D(r.actualQuantity===null?"":String(r.actualQuantity)),W(r.confirmer),ee(r.note),fe(""),ke("ready")},children:"使用服务器最新数据"})]}),(G||de==="error"||de==="success")&&r.status!=="confirmed"&&(0,Ee.jsx)("div",{className:"stocktake-line-feedback",role:de==="error"?"alert":"status",children:de==="error"?(0,Ee.jsxs)(Ee.Fragment,{children:[(0,Ee.jsx)("span",{children:J}),v&&!ce&&J.includes("库存已变化")&&(0,Ee.jsx)(Ue,{size:"sm",variant:"outline",onClick:()=>void Ce("refresh-line"),children:"更新台账数量"})]}):de==="success"&&!G?"草稿已保存":G?"未保存":null})]})};return o==="sample"?(0,Ee.jsx)(RE,{target:{month:l,building:r.inventory.building,recordId:r.inventory.recordId},name:r.inventory.name,photos:r.photos,canUpload:!Y&&v,onBusy:Oe=>{re(Oe),h(`photo:${y}`,Oe)},onPhotoSaved:f,children:Dt}):(0,Ee.jsx)("article",{className:"stocktake-row","aria-label":`${r.inventory.name}盘点`,children:Dt()})}),jl=ne(st(),1);function OE({month:r,onChange:l,label:o,disabled:s=!1}){let c=qd();return(0,jl.jsxs)("div",{role:"group","aria-label":`${o}切换`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,jl.jsx)(Ue,{variant:"ghost",size:"icon-sm","aria-label":`${o}上个月`,disabled:s||r<="2000-01",onClick:()=>l(ng(r,-1)),children:(0,jl.jsx)(vv,{})}),(0,jl.jsx)(Pl,{"aria-label":o,type:"month",value:r,min:"2000-01",max:c,disabled:s,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:d=>{let f=d.target.value;f&&u0(f,c)===f&&l(f)}}),(0,jl.jsx)(Ue,{variant:"ghost",size:"icon-sm","aria-label":`${o}下个月`,disabled:s||r>=c,onClick:()=>l(ng(r,1)),children:(0,jl.jsx)(bv,{})})]})}var Xn=ne(Fe(),1),it=ne(st(),1);function TE({open:r,onOpenChange:l,sheet:o,drafts:s,searchPeople:c,onSubmitting:d,onSaved:f,onAccepted:h}){var fe,G,I,z;let m=s instanceof rr?s:null,b=`bulk:review:${o.month}:${o.building}`,v=m==null?void 0:m.readTask(b),k=(fe=v==null?void 0:v.retry)==null?void 0:fe.request,y=!v||!!(k&&k.month===o.month&&k.building===o.building&&k.scope==="review"&&typeof k.clientMutationId=="string"&&Array.isArray(k.lines)||!k&&((G=v.accepted)==null?void 0:G.month)===o.month&&((I=v.accepted)==null?void 0:I.building)===o.building&&typeof((z=v.accepted)==null?void 0:z.id)=="string"),[A,$]=(0,Xn.useState)(y&&(k==null?void 0:k.confirmer)||null),[w,C]=(0,Xn.useState)("ready"),[D,P]=(0,Xn.useState)(""),[W,Q]=(0,Xn.useState)([]),re=(0,Xn.useRef)(!1),Z=(0,Xn.useRef)(y&&(v==null?void 0:v.accepted)||null),ee=(0,Xn.useRef)(y&&(v==null?void 0:v.retry)||null),q=o.lines.filter(R=>R.status==="draft"),de=Aa(Ws(),"confirm",q);(0,Xn.useEffect)(()=>{var R;r&&(C("ready"),P(""),o.bulkTask&&["queued","running"].includes(o.bulkTask.status)?(Z.current=o.bulkTask,$(o.bulkTask.confirmer||null),Be()):(R=o.bulkTask)!=null&&R.confirmer&&$(o.bulkTask.confirmer))},[r]);let ke=R=>`review:${o.month}:${o.building}:${R}`,je=R=>{var pe,E,O;let ve=((pe=Z.current)==null?void 0:pe.status)==="success"?Z.current.failures??[]:((E=R.latestBulk)==null?void 0:E.failures)??[],ce=((O=ee.current)==null?void 0:O.request.lines.map(H=>H.recordId))??q.map(H=>H.inventory.recordId);for(let H of xk(R.lines,ce,ve))s.delete(ke(H));ee.current=null,Z.current=null,m==null||m.deleteTask(b),f(R),Q(ve),C("success")};async function Be(){var ve,ce;if(re.current)return;if(!y||m!=null&&m.recoveryBlocked(b)){P((m==null?void 0:m.issue(b))||"原批量请求记录无法核验，请联系管理员；原记录已保留"),C("error");return}let R=!!(ee.current||Z.current);P("");try{let pe=X=>{Z.current=X.status==="error"?null:X,m==null||m.saveTask(b,{retry:ee.current,accepted:Z.current}),C("accepted"),h==null||h(X)};if(Z.current){re.current=!0,C("accepted"),d(!0);let X=await Ev(Z.current,pe);je(X);return}if(!ee.current&&q.some(X=>{var Y;return(Y=s.get(ke(X.inventory.recordId)))==null?void 0:Y.retry}))throw new Error("请先核对原单条盘点请求，再办理批量确认");if(!de)throw new Error("当前权限不能确认所选盘点条目");if(!A)throw new Error("请从在职员工中选择确认人");let E=((ve=ee.current)==null?void 0:ve.request.lines)||Ak(o,s),O={scope:"review",month:o.month,building:o.building,expectedVersion:o.version,confirmer:A,lines:E},H=JSON.stringify(O);ee.current||(ee.current={signature:H,request:{...O,clientMutationId:Il()}}),m==null||m.saveTask(b,{retry:ee.current,accepted:Z.current}),m==null||m.assertSaved(b),re.current=!0,C("submitting"),d(!0);let te=await i2(ee.current.request,pe);je(te)}catch(pe){let E=(ce=pe==null?void 0:pe.response)==null?void 0:ce.status;ee.current&&!R&&!Z.current&&(!re.current||E&&[400,403,404,409,422].includes(E))&&(ee.current=null,m==null||m.deleteTask(b)),P(mr(pe)),C("error")}finally{re.current=!1,d(!1)}}let J=R=>{w==="submitting"||w==="accepted"||(R&&(C("ready"),P("")),l(R))};return(0,it.jsx)(sf,{open:r,onOpenChange:J,children:(0,it.jsxs)(uf,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,it.jsx)(cf,{children:w==="success"?W.length?"核盘部分确认":"核盘已确认":"一键确认库存核盘"}),(0,it.jsx)(df,{className:"sr-only",children:"确认当前楼栋全部待确认库存条目"}),w==="success"?W.length?(0,it.jsxs)("div",{className:"space-y-2",children:[(0,it.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[o.building,"库存核盘部分确认：",W.length," 项未确认，仍为草稿可单独重试；已确认项飞书同步中"]}),(0,it.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:W.map(R=>(0,it.jsxs)("li",{children:[R.name,"：",R.reason]},R.recordId))})]}):(0,it.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[o.building,"库存核盘已确认，飞书同步中"]}):(0,it.jsxs)(it.Fragment,{children:[(0,it.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,it.jsxs)("span",{children:[o.month," · ",o.building]}),(0,it.jsxs)("strong",{children:[q.length," 项待确认"]})]}),(0,it.jsx)("p",{className:"text-sm text-slate-600",children:"确认本楼全部待确认条目（含其他分页）。手填数量保留，空白数量按台账补齐。"}),(0,it.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,it.jsx)("span",{children:"批量确认人"}),(0,it.jsx)(Cv,{label:"批量确认人",value:A,onChange:$,search:c,disabled:w==="submitting"||w==="accepted"||!!ee.current})]}),w==="accepted"&&(0,it.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"请求已受理，正在核查人员和库存…"}),D&&(0,it.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:D})]}),(0,it.jsxs)(ab,{children:[(0,it.jsx)(Ue,{variant:"outline",disabled:w==="submitting"||w==="accepted",onClick:()=>J(!1),children:w==="success"?"关闭":"取消"}),w!=="success"&&(0,it.jsx)(Ue,{disabled:w==="submitting"||w==="accepted"||!Z.current&&!de||!q.length&&!Z.current&&!ee.current,onClick:()=>void Be(),children:w==="accepted"?"处理中…":w==="submitting"?"正在提交…":Z.current?"查询处理结果":ee.current?"核对原批量请求":"确认本楼全部条目"})]})]})})}var Vo=ne(Fe(),1),qt=ne(st(),1);function zE({open:r,onOpenChange:l,sheet:o,onSubmitting:s,onSaved:c}){let d=mv(Ws(),o),[f,h]=(0,Vo.useState)("ready"),[m,b]=(0,Vo.useState)(""),v=(0,Vo.useRef)(!1),k=(0,Vo.useRef)(null);(0,Vo.useEffect)(()=>{r&&(h("ready"),b(""))},[r]);let y=o.latestBulk;async function A(){if(!(!d||v.current||!y||y.status!=="confirmed")){v.current=!0,h("submitting"),b(""),s(!0);try{(!k.current||k.current.batchId!==y.id||k.current.expectedVersion!==o.version)&&(k.current={month:o.month,building:o.building,scope:"review",expectedVersion:o.version,batchId:y.id,clientMutationId:Il()}),c(await s2(k.current)),k.current=null,h("success")}catch($){b(mr($)),h("error")}finally{v.current=!1,s(!1)}}}return(0,qt.jsx)(sf,{open:r,onOpenChange:$=>{v.current||l($)},children:(0,qt.jsxs)(uf,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,qt.jsx)(cf,{children:f==="success"?"批量确认已撤销":"撤销最近一次批量确认"}),(0,qt.jsx)(df,{className:"sr-only",children:"恢复本批条目的确认前草稿，保留其他确认记录"}),f==="success"?(0,qt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"已恢复待盘，飞书同步中"}):(0,qt.jsxs)(qt.Fragment,{children:[(0,qt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,qt.jsxs)("span",{children:[o.month," · ",o.building]}),(0,qt.jsxs)("strong",{children:[(y==null?void 0:y.count)||0," 项"]})]}),(0,qt.jsxs)("p",{className:"text-sm text-slate-600",children:["确认人：",y==null?void 0:y.confirmer.name," ·"," ",y!=null&&y.confirmedAt?new Date(y.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"—"]}),(0,qt.jsx)("p",{className:"text-sm text-slate-600",children:"恢复这批条目确认前的数量、确认人和待盘状态。此前逐项确认的记录保留。"}),m&&(0,qt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:m})]}),(0,qt.jsxs)(ab,{children:[(0,qt.jsx)(Ue,{variant:"outline",disabled:f==="submitting",onClick:()=>l(!1),children:f==="success"?"关闭":"取消"}),f!=="success"&&(0,qt.jsx)(Ue,{disabled:!d||f==="submitting"||(y==null?void 0:y.status)!=="confirmed",onClick:()=>void A(),children:f==="submitting"?"正在撤销…":"撤销本批确认"})]})]})})}var K=ne(st(),1),s0=50,PE=qd;function LE({onBack:r,allowedBuildings:l=f0,month:o,onMonthChange:s,scope:c,onScopeChange:d,initialBuilding:f,onBuildingChange:h,initialFilter:m,drafts:b,readOnlyReason:v}){var oi;let k=Ws(),y=ja(k,"create"),A=f&&l.includes(f)?f:l[0],[$,w]=(0,xe.useState)(null),[C,D]=(0,xe.useState)(null),P=Aa(k,"confirm",(C==null?void 0:C.lines)||[]),W=Aa(k,"update",(C==null?void 0:C.lines)||[]),Q=mv(k,C),[re,Z]=(0,xe.useState)("loading"),[ee,q]=(0,xe.useState)(""),[de,ke]=(0,xe.useState)(!1),[je,Be]=(0,xe.useState)(null),J=(0,xe.useRef)(!1),fe=(0,xe.useRef)(!0);(0,xe.useEffect)(()=>(fe.current=!0,()=>{fe.current=!1}),[]);let[G,I]=(0,xe.useState)(null),[z,R]=(0,xe.useState)("idle"),[ve,ce]=(0,xe.useState)(""),[pe,E]=(0,xe.useState)(!1),[O,H]=(0,xe.useState)(0),[te,X]=(0,xe.useState)(m&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(m)?m:"all"),[Y,be]=(0,xe.useState)(""),[We,Ce]=(0,xe.useState)(1),[Dt,Oe]=(0,xe.useState)(new Set),ut=(0,xe.useRef)(0),mt=(0,xe.useRef)(!1),we=(0,xe.useRef)(new Map),ge=(0,xe.useRef)(new Map),_e=(0,xe.useRef)(new Map),gt=(0,xe.useRef)(new Map),[br,Pr]=(0,xe.useState)(!1),[aa,ir]=(0,xe.useState)(!1),[At,Kl]=(0,xe.useState)(null),[Bt,la]=(0,xe.useState)(""),[Ql,Gl]=(0,xe.useState)(!1),[za,ni]=(0,xe.useState)(0),Pa=(0,xe.useRef)(!1),La=(0,xe.useRef)(null),_t=(0,xe.useRef)(""),Pe=`${c}:${o}:${A}`,Nt=Ko(C);_t.current=Pe,(0,xe.useEffect)(()=>Be(null),[Pe]),(0,xe.useEffect)(()=>{let V=!1,le,he=Date.now()+12e4;if(Kl(null),la(""),!C||C.month!==o||C.building!==A||C.scope!==c||o<"2026-10")return;async function Ae(){try{let Ne=await u2(o,A,c);if(V)return;Kl(Ne),la(""),(Ne.pending+Ne.syncing>0||Ne.error>0)&&Date.now()<he&&(le=setTimeout(()=>void Ae(),5e3))}catch(Ne){V||la(mr(Ne))}}return Ae(),()=>{V=!0,le&&clearTimeout(le)}},[o,A,c,C==null?void 0:C.version,za]);async function Lr(){var le;if(!W||Pa.current)return;Pa.current=!0;let V=Pe;((le=La.current)==null?void 0:le.key)!==V&&(La.current={key:V,id:Il()}),Gl(!0),la("");try{let he=await c2({month:o,building:A,scope:c,clientMutationId:La.current.id});La.current=null,_t.current===V&&(Kl(he),ni(Ae=>Ae+1))}catch(he){_t.current===V&&la(mr(he))}finally{Gl(!1),Pa.current=!1}}let Rt=c==="review"?"库存核盘":"重点抽盘",Ir=o===PE(),xn=(0,xe.useCallback)(async(V=!1)=>{var Ae;let le=++ut.current;V&&H(Ne=>Ne+1),q("");let he=`${c}:${o}:${A}`;if(!V&&we.current.get(he)){D(we.current.get(he)),w(ge.current.get(o)||null),I(((Ae=ge.current.get(o))==null?void 0:Ae.generation)||null),Z("ready");return}we.current.get(he)||(D(null),Z("loading"));try{let[Ne,Ze]=await Promise.all([Us(o,A,c),$g(o)]);if(le!==ut.current)return;let bt=we.current.get(he),Tt=rg(Ne,bt);we.current.set(he,Tt),ge.current.set(o,Ze),D(Tt),w(Ze),I(Ze.generation||null),E(!1),Z("ready")}catch(Ne){le===ut.current&&(q(mr(Ne)),Z("error"))}},[o,A,c]);(0,xe.useEffect)(()=>(xn(),()=>{ut.current++}),[xn]),(0,xe.useEffect)(()=>{Ce(1),be(""),X(m&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(m)?m:"all"),Pr(!1),ir(!1)},[c,o,A,m]),(0,xe.useEffect)(()=>{ce(""),R("idle"),E(!1)},[o]),(0,xe.useEffect)(()=>{if(!G||G.month!==o||pe||!(G.status==="queued"||G.status==="running"||G.status==="error"&&G.retryAt))return;let V=!1,le,he=ut.current,Ae=Date.now()+12e4,Ne=async()=>{try{let Ze=await $g(o);if(V||he!==ut.current)return;if(ge.current.set(o,Ze),w(Ze),ce(""),!we.current.get(Pe)&&Ze.buildings.some(Tt=>{var at;return Tt.building===A&&(c==="review"?(at=Tt.review)==null?void 0:at.status:Tt.status)!=="not_started"})){let Tt=await Us(o,A,c);if(V||he!==ut.current)return;let at=rg(Tt,we.current.get(Pe));we.current.set(Pe,at),D(at),Z("ready")}I(Ze.generation||null);let bt=Ze.generation;if(!bt||!(bt.status==="queued"||bt.status==="running"||bt.status==="error"&&bt.retryAt))return;if(Date.now()>=Ae){E(!0);return}le=setTimeout(()=>void Ne(),2e3)}catch(Ze){!V&&he===ut.current&&(ce(`生成状态读取失败：${mr(Ze)}`),E(!0))}};return le=setTimeout(()=>void Ne(),500),()=>{V=!0,clearTimeout(le)}},[G==null?void 0:G.id,G==null?void 0:G.status,G==null?void 0:G.retryAt,o,A,Pe,c,pe,O]);let ai=(0,xe.useCallback)(V=>{let le=V.toLocaleLowerCase(),he=_e.current.get(le);if(!he){he=a2(V),_e.current.set(le,he);let Ae=he;Ae.finally(()=>{_e.current.get(le)===Ae&&_e.current.delete(le)}).catch(()=>{}),_e.current.size>100&&_e.current.delete(_e.current.keys().next().value)}return he},[]),Ia=(0,xe.useCallback)((V,le)=>{let he=we.current.get(Pe);if(!he||Ko(he)!==Nt)return;q(Ne=>Ne==="仍有未确认条目"?"":Ne);let Ae={...he,version:Math.max(he.version,le),lines:he.lines.map(Ne=>Ne.inventory.recordId!==V.inventory.recordId||Ne.inventory.building!==V.inventory.building||Ne.inventory.specialty!==V.inventory.specialty?Ne:Ne.version>V.version?c==="sample"?Ts(Ne,V):Ne:c==="sample"?Ts(V,Ne):V)};we.current.set(Pe,Ae),_t.current===Pe&&D(Ae)},[Pe,Nt,c]),Ma=(0,xe.useCallback)((V,le)=>{let he=`sample:${V.month}:${V.building}`,Ae=we.current.get(he);if(he!==Pe||!Ae||Ko(Ae)!==Nt)return;let Ne={...Ae,lines:Ae.lines.map(Ze=>{var bt;return Ze.inventory.recordId===V.recordId&&!((bt=Ze.photos)!=null&&bt.some(Tt=>Tt.id===le.id))?{...Ze,photos:[...Ze.photos||[],le]}:Ze})};we.current.set(he,Ne),_t.current===he&&D(Ne)},[Pe,Nt]),$a=(0,xe.useCallback)((V,le)=>Oe(he=>{let Ae=new Set(he);return le?Ae.add(V):Ae.delete(V),Ae}),[]),Mr=(0,xe.useMemo)(()=>({filter:te,search:Y}),[te,Y]),Qr=(0,xe.useDeferredValue)(Mr),En=Qr!==Mr,oa=(0,xe.useMemo)(()=>Bk((C==null?void 0:C.lines)||[],Qr.filter,Qr.search),[C,Qr]),Ua=Math.max(1,Math.ceil(oa.length/s0)),Br=Math.min(We,Ua),Cn=(0,xe.useMemo)(()=>Fk(oa),[oa]),au=(0,xe.useMemo)(()=>Dk(Cn,Br,s0),[Cn,Br]),ia=(C==null?void 0:C.lines.filter(V=>V.status==="confirmed").length)||0,Xl=V=>{let le=gt.current.get(V);return le||(le=Il(),gt.current.set(V,le)),le};async function li(){if(!(!y||mt.current||!Ir)){mt.current=!0,R("submitting"),ce("");try{let V=await o2({month:o,clientMutationId:Xl(`generate:${o}`)});if(gt.current.delete(`generate:${o}`),R("idle"),_t.current!==Pe)return;I(V),E(!1),(V.status==="success"||V.status==="error"&&!V.retryAt)&&await xn(!0)}catch(V){if(_t.current!==Pe){R("idle");return}ce(`生成请求未确认，请刷新状态或重试：${mr(V)}`),R("error")}finally{mt.current=!1}}}async function Jl(){if(!(!P||!C||mt.current||Dt.size)){if(ia!==C.lines.length){X("pending"),Ce(1),q("仍有未确认条目");return}mt.current=!0,Z("submitting"),q("");try{let V=await f2({scope:c,month:o,building:A,expectedVersion:C.version,clientMutationId:Xl(`finish:${Pe}:${C.version}`)}),le={...C,...V};we.current.set(Pe,le),_t.current===Pe&&(D(le),Z("ready"))}catch(V){_t.current===Pe&&(q(mr(V)),Z("error"))}finally{mt.current=!1}}}let jt=Dt.size>0||re==="submitting"||z==="submitting",Yl=Aa(k,"export",(C==null?void 0:C.lines)||[]),Zl=!!(C&&C.month===o&&C.building===A&&C.scope===c&&C.lines.length&&l.includes(A)&&Aa(k,"read",C.lines)&&Yl);async function $r(){if(!Zl||!C||J.current||jt||re==="loading")return;J.current=!0,ke(!0),Be(null);let V=Pe;try{let[le,{downloadStocktakeExport:he}]=await Promise.all([l2(o,A,c),fk(()=>import("./part-v2-CiKSl8tf.js"),__vite__mapDeps([0,1,2]))]);if(!fe.current||_t.current!==V)return;if(!le||le.month!==o||le.building!==A||le.scope!==c)throw new Error("导出清单与所选月份或楼栋不一致，请刷新后重试");let Ae=he(le);Be({error:!1,text:`已生成 ${A}${Rt}表格，共 ${Ae} 条记录`})}catch(le){fe.current&&_t.current===V&&Be({error:!0,text:`导出失败：${mr(le)}`})}finally{J.current=!1,fe.current&&ke(!1)}}let ot=(G==null?void 0:G.month)===o&&(G.status==="queued"||G.status==="running"),vt=(G==null?void 0:G.month)===o?G.buildings.filter(V=>V.status==="error")||[]:[],Gr=(C==null?void 0:C.lines.filter(V=>V.actualQuantity!==null&&V.actualQuantity!==V.inventory.quantity).length)||0,qa=C?[C.createdAt,C.completedAt||"",...C.lines.map(V=>V.updatedAt)].sort().at(-1):null;return(0,K.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,K.jsx)(r2,{title:Rt,updatedAt:qa?new Date(qa).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"—",actions:(0,K.jsxs)(Ue,{"aria-label":"返回灯塔工作台",variant:"outline",disabled:jt,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:r,children:[(0,K.jsx)(Ax,{className:"h-4 w-4"}),"返回工作台"]})}),(0,K.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[v==="unverified-ledger"&&(0,K.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"历史盘点只读，尚未核验接管"}),(0,K.jsxs)(kv,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,K.jsxs)(wv,{className:"stocktake-command border-b border-blue-100",children:[(0,K.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"盘点页面",children:["sample","review"].map(V=>(0,K.jsx)(Ue,{variant:c===V?"secondary":"ghost","aria-current":c===V?"page":void 0,disabled:jt,onClick:()=>{V!==c&&(D(null),Z("loading"),d(V))},children:V==="sample"?"重点抽盘":"库存核盘"},V))}),(0,K.jsxs)("div",{className:"stocktake-title",children:[(0,K.jsxs)("div",{className:"stocktake-title-left",children:[(0,K.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,K.jsx)(Id,{className:"h-5 w-5 text-blue-600"}),Rt,"清单"]}),(C==null?void 0:C.status)==="completed"&&(0,K.jsx)(Wo,{variant:"secondary",children:"已完成"})]}),(0,K.jsxs)("div",{className:"stocktake-command-actions",children:[Yl&&(0,K.jsxs)(Ue,{variant:"outline",size:"sm",disabled:!Zl||de||jt||re==="loading",onClick:()=>void $r(),title:"导出当前楼栋全部已保存记录，不受筛选和分页影响",children:[de?(0,K.jsx)(Ol,{className:"h-4 w-4 animate-spin"}):(0,K.jsx)(Tx,{className:"h-4 w-4"}),de?"导出中…":`导出${A}全部记录`]}),(0,K.jsx)(OE,{label:"盘点月份",month:o,disabled:jt,onChange:V=>{s(V),Ce(1),X("all")}}),(0,K.jsxs)(Ue,{variant:"outline",size:"sm",disabled:jt||re==="loading",onClick:()=>{ni(V=>V+1),xn(!0)},"aria-label":"刷新盘点状态",children:[(0,K.jsx)(Hx,{className:"h-4 w-4"}),"刷新"]}),Ir&&y&&(0,K.jsxs)(Ue,{size:"sm",disabled:jt||ot||re==="loading",onClick:()=>void li(),children:[(0,K.jsx)($x,{className:"h-4 w-4"}),z==="submitting"?"提交中…":ot?"生成中":"生成本月清单"]})]})]}),(0,K.jsx)("nav",{className:"stocktake-building-nav","aria-label":"盘点楼栋",children:l.map(V=>{let le=we.current.get(`${c}:${o}:${V}`),he=($==null?void 0:$.month)===o?$.buildings.find(bt=>bt.building===V):null,Ae=c==="review"?he==null?void 0:he.review:he,Ne=(le==null?void 0:le.lines.length)??(Ae==null?void 0:Ae.total)??0,Ze=(le==null?void 0:le.lines.filter(bt=>bt.status==="confirmed").length)??(Ae==null?void 0:Ae.confirmed)??0;return(0,K.jsxs)(Ue,{disabled:jt,"aria-pressed":V===A,variant:"ghost",onClick:()=>{h(V),Ce(1),X("all")},children:[V,(0,K.jsx)("span",{children:(Ae==null?void 0:Ae.status)==="not_started"&&!le?"未生成":`${Ze}/${Ne}`})]},V)})})]}),(z==="submitting"||ot||vt.length>0||ve||(G==null?void 0:G.month)===o&&G.status==="success")&&(0,K.jsxs)("div",{className:`stocktake-generation ${vt.length||ve?"stocktake-generation-error":""}`,role:vt.length||ve?"alert":"status",children:[z==="submitting"?(0,K.jsxs)(K.Fragment,{children:[(0,K.jsx)(Ol,{className:"h-4 w-4 animate-spin"}),"正在提交生成任务…"]}):ve?(0,K.jsx)("span",{children:ve}):ot?(0,K.jsxs)(K.Fragment,{children:[(0,K.jsx)(Ol,{className:`h-4 w-4 ${pe?"":"animate-spin"}`}),(0,K.jsx)("span",{children:pe?"后台仍在生成，可离开页面":`正在生成 · ${(G==null?void 0:G.buildings.filter(V=>V.status==="done").length)||0}/${(G==null?void 0:G.buildings.length)||0} 栋`})]}):vt.length?(0,K.jsxs)("span",{children:[Ek(vt),G!=null&&G.retryAt?" · 将自动重试":""]}):(0,K.jsx)("span",{children:"本月清单已生成"}),pe&&(0,K.jsx)(Ue,{size:"sm",variant:"outline",onClick:()=>void xn(!0),children:"查看进度"})]}),je&&(0,K.jsx)("div",{className:je.error?"stocktake-error":"stocktake-generation",role:je.error?"alert":"status",children:je.text}),ee&&(0,K.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,K.jsx)("span",{children:ee}),(0,K.jsx)(Ue,{size:"sm",variant:"outline",disabled:jt,onClick:()=>void xn(!0),children:"重新加载"})]}),re==="loading"&&(0,K.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,K.jsx)(Ol,{className:"animate-spin"}),"加载中"]}),re!=="loading"&&!C&&re!=="error"&&(0,K.jsxs)("div",{className:"stocktake-empty",children:[(0,K.jsx)(Id,{className:"h-7 w-7 text-slate-300"}),(0,K.jsxs)("span",{children:[A," ·"," ",ot?"清单生成中":Ir?"尚未生成盘点清单":"本月暂无盘点明细"]})]}),C&&C.scope===c&&C.month===o&&C.building===A&&(0,K.jsxs)("section",{"aria-busy":En,className:"stocktake-list",children:[C.bulkTask&&(0,K.jsx)("div",{className:"stocktake-generation",role:C.bulkTask.status==="error"?"alert":"status",children:C.bulkTask.status==="error"?C.bulkTask.error:"批量确认处理中，草稿已保留"}),(At||Bt)&&(0,K.jsxs)("div",{className:"stocktake-generation",role:Bt||At!=null&&At.error?"alert":"status",children:[(0,K.jsx)("span",{children:Bt||(At!=null&&At.error?`飞书同步失败 ${At.error} 项 · ${At.message}`:At&&At.pending+At.syncing>0?`飞书同步中 · 已同步 ${At.success}/${C.lines.length}`:"飞书已同步")}),W&&(Bt||!!(At!=null&&At.error))&&(0,K.jsx)(Ue,{size:"sm",variant:"outline",disabled:Ql||!W,onClick:()=>void Lr(),children:Ql?"提交中…":"重试同步"})]}),(0,K.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,K.jsxs)("div",{className:"stocktake-list-title",children:[A,Rt,"清单",(0,K.jsxs)("span",{className:"stocktake-progress",children:["已盘 ",(0,K.jsx)("b",{children:ia})," / ",C.lines.length]}),(0,K.jsxs)("span",{className:"stocktake-progress",children:["待盘 ",(0,K.jsx)("b",{children:C.lines.length-ia})]}),(0,K.jsxs)("span",{className:`stocktake-progress ${Gr?"stocktake-difference":""}`,children:["差异 ",(0,K.jsx)("b",{children:Gr})]}),En&&(0,K.jsx)(Ol,{"aria-label":"筛选中",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,K.jsxs)("div",{className:"stocktake-toolbar",children:[(0,K.jsx)("div",{className:"stocktake-filter","aria-label":"盘点状态",children:[["all","全部"],["pending","待盘"],["confirmed","已盘"],["difference","差异"],["surplus","盘盈"],["shortage","盘亏"],["matched","一致"]].map(([V,le])=>(0,K.jsx)(Ue,{size:"sm",variant:te===V?"secondary":"ghost","aria-pressed":te===V,onClick:()=>{X(V),Ce(1)},children:le},V))}),c==="review"&&P&&Ir&&C.status==="open"&&(0,K.jsx)(Ue,{size:"sm",disabled:jt||ia===C.lines.length,onClick:()=>Pr(!0),children:C.bulkTask&&["queued","running"].includes(C.bulkTask.status)?"查看处理结果":"一键确认"}),c==="review"&&Q&&Ir&&((oi=C.latestBulk)==null?void 0:oi.status)==="confirmed"&&(0,K.jsx)(Ue,{size:"sm",variant:"outline",disabled:jt,onClick:()=>ir(!0),children:"一键撤销"}),(0,K.jsxs)("div",{className:"stocktake-search",children:[(0,K.jsx)(Qx,{"aria-hidden":"true"}),(0,K.jsx)(Pl,{"aria-label":"查找盘点条目",placeholder:"名称、类别号、库位",value:Y,onChange:V=>{be(V.target.value),Ce(1)}})]})]})]}),C.shortfall>0&&(0,K.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["随机候选不足 ",C.shortfall," 项，近期已盘条目未重复抽取。"]}),c==="sample"&&Ir&&C.status!=="completed"&&ja(k,"update")&&(0,K.jsx)("p",{className:"stocktake-photo-hint",children:"可将照片拖到对应记录，或选中记录后按 Ctrl+V 粘贴。"}),(0,K.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,K.jsx)("span",{children:"物品 / 类别号"}),(0,K.jsx)("span",{className:"stocktake-location",children:"库位"}),(0,K.jsx)("span",{children:"来源"}),(0,K.jsx)("span",{className:"stocktake-number",children:"台账数量"}),(0,K.jsx)("span",{children:"实盘数量"}),(0,K.jsx)("span",{className:"stocktake-number",children:"差异"}),(0,K.jsx)("span",{children:"确认人"}),(0,K.jsx)("span",{className:"stocktake-action-head",children:"操作"})]}),au.map(V=>(0,K.jsxs)("section",{"aria-label":`${V.name}盘点分组`,children:[(0,K.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,K.jsx)("span",{children:V.name}),(0,K.jsxs)("small",{children:["已盘 ",V.confirmed," / ",V.total]})]}),V.lines.map(le=>(0,K.jsx)(jE,{line:le,scope:c,month:o,readOnly:!Ir||C.status==="completed"||!!(C.bulkTask&&["queued","running"].includes(C.bulkTask.status))||re==="submitting",searchPeople:ai,onSaved:Ia,onPhotoSaved:Ma,onBusy:$a,drafts:b},`${c}:${C.month}:${C.building}:${le.inventory.recordId}:${le.inventory.unit}:${le.lastUndoneAt||""}`))]},V.name)),!oa.length&&(0,K.jsx)("div",{className:"stocktake-empty",children:C.lines.length?"暂无匹配条目":"本楼本月无待盘条目"}),(0,K.jsxs)("div",{className:"stocktake-footer",children:[(0,K.jsxs)("span",{children:["第 ",Br," / ",Ua," 页 · 共 ",oa.length," 项"]}),(0,K.jsxs)("div",{children:[(0,K.jsx)(Ue,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"上一页",disabled:Br<=1||jt,onClick:()=>Ce(Br-1),children:(0,K.jsx)(vv,{})}),(0,K.jsx)(Ue,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"下一页",disabled:Br>=Ua||jt,onClick:()=>Ce(Br+1),children:(0,K.jsx)(bv,{})}),P&&(0,K.jsx)(Ue,{disabled:!Ir||jt||C.status==="completed",onClick:()=>void Jl(),children:C.status==="completed"?"已完成":re==="submitting"?"保存中…":"完成本楼盘点"})]})]})]})]})]}),c==="review"&&(C==null?void 0:C.scope)===c&&C.month===o&&C.building===A&&(0,K.jsx)(TE,{open:br,onOpenChange:Pr,sheet:C,drafts:b,searchPeople:ai,onSubmitting:V=>{_t.current===Pe&&Z(V?"submitting":"ready")},onAccepted:V=>{let le={...C,bulkTask:V};we.current.set(Pe,le),_t.current===Pe&&D(le)},onSaved:V=>{we.current.set(Pe,V),_t.current===Pe&&(D(V),q(""))}},Pe),c==="review"&&(C==null?void 0:C.scope)===c&&C.month===o&&C.building===A&&(0,K.jsx)(zE,{open:aa,onOpenChange:ir,sheet:C,onSubmitting:V=>{_t.current===Pe&&Z(V?"submitting":"ready")},onSaved:V=>{let le=new Set(C.lines.filter(he=>he.status==="confirmed").map(he=>he.inventory.recordId));V.lines.filter(he=>he.status==="draft"&&le.has(he.inventory.recordId)).forEach(he=>b.delete(`review:${o}:${A}:${he.inventory.recordId}`)),we.current.set(Pe,V),_t.current===Pe&&(D(V),q(""))}},`undo:${Pe}`)]})}var IE=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`,rt=ne(st(),1);function ME(r){let l=r==null?void 0:r.principal;if(!(l!=null&&l.accountId)||!l.role||!l.effectiveAuthorization||!Array.isArray(r.allowedBuildings)||r.allowedBuildings.some(d=>!f0.includes(d)))throw new Error("灯塔未返回有效的盘点账号或楼栋范围");let o=[...new Set(r.allowedBuildings)];if(!ja(l,"read"))throw new Error("当前账号没有库存盘点查看权限");if(!o.length)throw new Error("当前账号没有可盘点的楼栋");let{mode:s,readOnlyReason:c}=r;return{principal:{...l,stocktakeReadOnly:s!=="active"&&s!=="fixture"||c==="unverified-ledger"},allowedBuildings:o,mode:s,readOnlyReason:c,historyMissing:r.historyMissing===!0,historyRestoring:r.historyRestoring===!0,canImportHistory:s==="readonly"&&r.canImportHistory===!0}}function $E({canImport:r,reload:l}){let[o,s]=(0,Ht.useState)(null),[c,d]=(0,Ht.useState)(""),[f,h]=(0,Ht.useState)(!1),m=(0,Ht.useRef)(null);(0,Ht.useEffect)(()=>()=>{var v;return(v=m.current)==null?void 0:v.abort()},[]);async function b(){var k;if(!r||!o||m.current)return;let v=new AbortController;m.current=v,h(!0),d("");try{await na.post("/api/inventory-management/stocktake/history-snapshot",o,{headers:{"Content-Type":"application/octet-stream"},signal:v.signal,timeout:9e4}),v.signal.aborted||await l(!0)}catch(y){if(v.signal.aborted)return;let A=y==null?void 0:y.response,$=(k=A==null?void 0:A.data)==null?void 0:k.message;d(typeof $=="string"&&$?$:"未能确认上传结果，请刷新状态后重试"),(A==null?void 0:A.status)===403&&await l()}finally{m.current=null,v.signal.aborted||h(!1)}}return(0,rt.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,rt.jsx)("h2",{className:"font-semibold",children:"盘点历史快照尚未安装"}),r?(0,rt.jsxs)(rt.Fragment,{children:[(0,rt.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,rt.jsx)("span",{children:"选择未经压缩的原始 JSON 快照（原名 inventory-stocktake-ledger.json）"}),(0,rt.jsx)(Pl,{type:"file",accept:".json,application/json",disabled:f,onChange:v=>{var k;s(((k=v.currentTarget.files)==null?void 0:k[0])??null),d("")}})]}),(0,rt.jsx)("p",{className:"text-sm text-muted-foreground",children:"仅接受与全景停写时核验结果一致的快照。"})]}):(0,rt.jsx)("p",{className:"text-sm text-muted-foreground",children:"管理员安装后，请刷新查看盘点记录。"}),c&&(0,rt.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:c}),(0,rt.jsxs)("div",{className:"flex flex-wrap gap-2",children:[r&&(0,rt.jsx)(Ue,{type:"button",size:"sm",disabled:!o||f,onClick:b,children:f?"正在上传…":"上传历史快照"}),(0,rt.jsx)(Ue,{type:"button",size:"sm",variant:"outline",disabled:f,onClick:()=>void l(),children:"刷新状态"})]})]})}function UE({options:r,session:l}){let[o,s]=(0,Ht.useState)(r.readUrl);(0,Ht.useEffect)(()=>{let w=()=>s(r.readUrl());return window.addEventListener("popstate",w),()=>window.removeEventListener("popstate",w)},[r]);let c=(0,Ht.useMemo)(()=>new URL(o,window.location.origin),[o]),d=c.searchParams.get("scope"),f=d==="review"?"review":"sample",h=c.searchParams.get("month"),m=u0(h),b=c.searchParams.get("building"),v=b&&l.allowedBuildings.includes(b)?b:l.allowedBuildings[0],k=c.searchParams.get("filter"),[y]=(0,Ht.useState)(()=>new rr(l.principal,l.principal.stocktakeReadOnly?null:void 0));(0,Ht.useEffect)(()=>{function w(C){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...y.values()].some(D=>D.dirty)&&(C.preventDefault(),C.returnValue="")}return window.addEventListener("beforeunload",w),()=>window.removeEventListener("beforeunload",w)},[y]);function A(w,C=!1){let D=new URL(r.readUrl(),window.location.origin);D.searchParams.set("scope",f==="sample"?"focus":"review"),D.searchParams.set("month",m),D.searchParams.set("building",v),D.searchParams.delete("filter");for(let[P,W]of Object.entries(w))D.searchParams.set(P,W);r.navigate("/stocktake?"+D.searchParams.toString(),C),s(r.readUrl())}let $=b!==null&&!l.allowedBuildings.includes(b)?"当前账号无权查看链接指定的盘点楼栋":h!==null&&h!==m?"链接指定的盘点月份无效":d!==null&&!["sample","focus","review"].includes(d)?"链接指定的盘点类型无效":"";return $?(0,rt.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,rt.jsx)("p",{role:"alert",children:$}),(0,rt.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>A({},!0),children:["打开",m," · ",v,f==="review"?"库存核盘":"重点抽盘"]})]}):(0,rt.jsx)(h0.Provider,{value:l.principal,children:(0,rt.jsx)(LE,{month:m,scope:f,initialBuilding:v,initialFilter:k,allowedBuildings:l.allowedBuildings,drafts:y,onBack:r.onBack,readOnlyReason:l.readOnlyReason,onBuildingChange:w=>A({building:w}),onMonthChange:w=>A({month:w}),onScopeChange:w=>A({scope:w==="sample"?"focus":"review"})})})}function qE({options:r}){let[l,o]=(0,Ht.useState)(null),[s,c]=(0,Ht.useState)(""),d=(0,Ht.useRef)(null),f=(0,Ht.useCallback)(async(m=!1)=>{var v,k;(v=d.current)==null||v.abort();let b=new AbortController;d.current=b,m&&o(null);try{let{data:y}=await na.get("/api/inventory-management/stocktake/session",{signal:b.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(b.signal.aborted)return;let A=ME(y);o(A),c("")}catch(y){if(b.signal.aborted)return;o(null);let A=(k=y==null?void 0:y.response)==null?void 0:k.status;c(A===401?"请先登录灯塔":A===403?"当前账号没有库存盘点权限":y instanceof Error&&!A&&!("isAxiosError"in y)?y.message:"盘点身份读取失败，请重试")}},[]);if((0,Ht.useEffect)(()=>{f(!0);let m=()=>{document.visibilityState!=="hidden"&&f()},b=v=>{var k;(k=d.current)==null||k.abort(),o(null),c(v.detail===401?"请先登录灯塔":"当前账号无权读取该盘点范围")};return window.addEventListener("focus",m),window.addEventListener("pageshow",m),document.addEventListener("visibilitychange",m),window.addEventListener("lighthouse-stocktake-access",b),()=>{var v;(v=d.current)==null||v.abort(),window.removeEventListener("focus",m),window.removeEventListener("pageshow",m),document.removeEventListener("visibilitychange",m),window.removeEventListener("lighthouse-stocktake-access",b)}},[f]),(0,Ht.useEffect)(()=>{if(!(l!=null&&l.historyRestoring))return;let m=window.setTimeout(()=>void f(),1200);return()=>window.clearTimeout(m)},[l,f]),!l)return(0,rt.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:s?"alert":"status",children:[s||"正在核对盘点权限…"," ",s&&(0,rt.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void f(!0),children:"重新读取"})]});let h=p2(l.principal)+JSON.stringify([l.allowedBuildings,l.principal.stocktakeReadOnly]);return l.historyRestoring?(0,rt.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"正在接入全景盘点历史…"}):l.historyMissing?(0,rt.jsx)($E,{canImport:l.canImportHistory===!0,reload:f},h+l.canImportHistory):(0,rt.jsx)(UE,{options:r,session:l},h)}function HE(r,l){let o=document.createElement("style");o.textContent=IE;let s=document.createElement("div");s.className="lh-stocktake";let c=document.createElement("div");c.className="lh-stocktake",r.append(o,s),document.body.append(c);let d=(0,Pk.createRoot)(s);return d.render((0,rt.jsx)(Hd.Provider,{value:c,children:(0,rt.jsx)(qE,{options:l})})),()=>{d.unmount(),c.remove(),o.remove(),s.remove()}}/*! Bundled license information:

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
*/const d7=Object.freeze(Object.defineProperty({__proto__:null,mountStocktake:HE},Symbol.toStringTag,{value:"Module"}));export{ne as D,WE as L,Fk as T,Kr as q,d7 as s};
